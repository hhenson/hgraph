"""Pin issue #80: the polars_frames compatibility switch.

When enabled (feature flag ``polars_frames`` — ``HGRAPH_POLARS_FRAMES=true``
or the hgraph_features config file), outbound Frame/Series values surface as
``polars.DataFrame``/``polars.Series`` instead of ``pyarrow.Table``/``Array``.
Inbound polars is accepted regardless of the switch (anything exposing
``__arrow_c_stream__`` converts on ingest). Arrow remains the canonical
runtime substrate; the switch is a Python-boundary veneer only.
"""

import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pytest

import _hgraph
from hgraph import (COMPOUND_SCALAR, DEFAULT, MIN_ST, OUT, CompoundScalar,
                    Frame, Series, TS, compute_node, graph, len_, operator,
                    pass_through, to_data_frame)
from hgraph.test import eval_node

polars = pytest.importorskip("polars")


@dataclass(frozen=True)
class PriceRow(CompoundScalar):
    instrument: str
    value: float


@pytest.fixture
def polars_frames():
    previous = _hgraph.polars_frames()
    _hgraph.set_polars_frames(True)
    try:
        yield
    finally:
        _hgraph.set_polars_frames(previous)


def _price_table():
    return pa.table({"instrument": ["A", "B"], "value": [101.5, 7.25]})


def test_repository_config_enables_polars_compatibility():
    environment = os.environ.copy()
    environment.pop("HGRAPH_POLARS_FRAMES", None)
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import _hgraph; import hgraph; assert _hgraph.polars_frames() is True",
        ],
        cwd=Path(__file__).resolve().parents[2],
        env=environment,
        check=True,
        timeout=30,
    )


def test_frames_surface_as_polars_dataframes(polars_frames):
    result = eval_node(
        pass_through,
        [_price_table()],
        resolution_dict={"tsd": TS[Frame[PriceRow]]},
    )[0]
    assert isinstance(result, polars.DataFrame)
    assert result.equals(polars.DataFrame(
        {"instrument": ["A", "B"], "value": [101.5, 7.25]}))


def test_len_frame_counts_rows(polars_frames):
    assert eval_node(
        len_,
        [_price_table()],
        resolution_dict={"ts": TS[Frame[PriceRow]]},
    ) == [2]


def test_polars_dataframes_accepted_inbound_and_round_trip(polars_frames):
    # Inbound polars always converts (arrow C stream); with the switch on
    # the same object shape comes back out.
    frame = polars.DataFrame({"instrument": ["A"], "value": [1.5]})
    result = eval_node(
        pass_through,
        [frame],
        resolution_dict={"tsd": TS[Frame[PriceRow]]},
    )[0]
    assert isinstance(result, polars.DataFrame)
    assert result.equals(frame)


@pytest.mark.parametrize("frame", [
    _price_table(),
    polars.DataFrame({"instrument": ["A"], "value": [1.5]}),
    polars.DataFrame({"instrument": [], "value": []}),
])
def test_generic_frame_input_resolves_from_sample_schema(polars_frames, frame):
    @graph
    def generic_input(ts: TS[Frame[COMPOUND_SCALAR]]) \
            -> TS[Frame[COMPOUND_SCALAR]]:
        return pass_through(ts)

    result = eval_node(generic_input, [frame])[0]
    assert isinstance(result, polars.DataFrame)
    assert result.columns == ["instrument", "value"]


def test_output_selected_operator_replays_its_declared_frame_input(polars_frames):
    import inspect

    @dataclass(frozen=True)
    class LabelRow(CompoundScalar):
        label: str

    @operator
    def summarize(frame: "TS[Frame[PriceRow]]") -> DEFAULT[OUT]: ...

    @compute_node(overloads=summarize)
    def count_prices(
        frame: TS[Frame[PriceRow]],
        tp: type[TS[int]] = DEFAULT[OUT],
    ) -> TS[int]:
        return frame.value.height

    @compute_node(overloads=summarize)
    def join_labels(
        frame: TS[Frame[LabelRow]],
        tp: type[TS[str]] = DEFAULT[OUT],
    ) -> TS[str]:
        return ",".join(frame.value["label"])

    assert inspect.signature(summarize[TS[int]]).parameters["frame"].annotation == TS[Frame[PriceRow]]
    frame = polars.DataFrame({"instrument": ["A"], "value": [1.5]})
    assert eval_node(summarize[TS[int]], frame=[frame]) == [1]


def test_series_surface_as_polars_series(polars_frames):
    result = eval_node(
        pass_through,
        [pa.array([1.0, 2.5])],
        resolution_dict={"tsd": TS[Series[float]]},
    )[0]
    assert isinstance(result, polars.Series)
    assert result.to_list() == [1.0, 2.5]


@pytest.mark.parametrize("use_polars", [False, True])
def test_datetime_series_from_an_engine_frame_is_naive(use_polars):
    @dataclass(frozen=True)
    class Row(CompoundScalar):
        date: datetime
        value: float

    seen = []

    @compute_node
    def is_after_start(dates: TS[Series[datetime]]) -> TS[bool]:
        seen.extend(dates.value.to_pylist() if isinstance(dates.value, pa.Array)
                    else dates.value.to_list())
        return seen[-1] >= MIN_ST

    @graph
    def column(ts: TS[float]) -> TS[Series[datetime]]:
        return to_data_frame[TS[Frame[Row]]](ts, dt_col="date", value_col="value")["date"]

    @graph
    def consumed(ts: TS[float]) -> TS[bool]:
        return is_after_start(column(ts))

    previous = _hgraph.polars_frames()
    _hgraph.set_polars_frames(use_polars)
    try:
        output = eval_node(column, [1.0])[0]
        assert eval_node(consumed, [1.0]) == [True]
    finally:
        _hgraph.set_polars_frames(previous)

    assert isinstance(output, polars.Series if use_polars else pa.Array)
    assert (output.to_list() if use_polars else output.to_pylist()) == [MIN_ST]
    assert seen == [MIN_ST]


def test_datetime_series_returns_to_an_engine_frame_through_python():
    from hgraph.adaptors.data_frame import with_columns

    @dataclass(frozen=True)
    class Row(CompoundScalar):
        date: datetime
        value: float

    @compute_node
    def through_python(dates: TS[Series[datetime]]) -> TS[Series[datetime]]:
        return dates.value

    @graph
    def rewritten(ts: TS[float]) -> TS[Row]:
        frame = to_data_frame[TS[Frame[Row]]](ts, dt_col="date", value_col="value")
        return with_columns(frame, _tp_out=Row, date=through_python(frame["date"]))[0]

    previous = _hgraph.polars_frames()
    _hgraph.set_polars_frames(False)
    try:
        assert eval_node(rewritten, [1.0]) == [Row(date=MIN_ST, value=1.0)]
    finally:
        _hgraph.set_polars_frames(previous)


def test_shipped_frame_consumers_survive_the_switch(polars_frames):
    # Shipped python nodes keep their pyarrow internals: inputs normalize
    # through as_arrow_table, so a polars-surfaced frame still filters with
    # a pyarrow.compute expression (review finding on issue #80).
    import pyarrow.compute as pc
    from hgraph import TSB, TS_SCHEMA  # noqa: F401  (adaptor import needs hgraph loaded)
    from hgraph.adaptors.data_frame import filter_exp

    from hgraph import graph

    @graph
    def filtered(ts: TS[Frame[PriceRow]]) -> TS[Frame[PriceRow]]:
        return filter_exp(ts, pc.field("value") > 10.0)

    result = eval_node(filtered, [_price_table()])[0]
    assert isinstance(result, polars.DataFrame)
    assert result["instrument"].to_list() == ["A"]


def test_strip_presents_engine_columns_naive_even_in_zoned_frames():
    # A frame carrying ZonedDateTime values (a STRUCT column + the
    # hgraph.tzdb.version marker) still presents its top-level engine
    # timestamp columns naive; the zoned struct's nested timestamp and the
    # tzdb marker are untouched, and the temporal marker drops (v1 form).
    from datetime import datetime, timezone

    from hgraph._frame import _strip_utc_timestamps

    zoned_type = pa.struct([
        pa.field("instant", pa.timestamp("us", tz="UTC")),
        pa.field("zone", pa.string()),
        pa.field("offset_seconds", pa.int32()),
    ])
    when = datetime(2026, 7, 27, 12, 0, tzinfo=timezone.utc)
    table = pa.table(
        {
            "__date_time__": pa.array([when], pa.timestamp("us", tz="UTC")),
            "value": pa.array(
                [{"instant": when, "zone": "Europe/London", "offset_seconds": 3600}],
                zoned_type,
            ),
        },
    ).replace_schema_metadata({
        b"hgraph.temporal.version": b"2",
        b"hgraph.tzdb.version": b"2026a",
    })

    stripped = _strip_utc_timestamps(table)
    assert stripped.schema.field("__date_time__").type == pa.timestamp("us")
    assert stripped.schema.field("value").type == zoned_type
    metadata = stripped.schema.metadata
    assert b"hgraph.temporal.version" not in metadata
    assert metadata[b"hgraph.tzdb.version"] == b"2026a"


def test_zone_id_column_reads_from_a_polars_frame(polars_frames):
    from hgraph import TSD, ZoneId, group_by

    @dataclass(frozen=True)
    class Row(CompoundScalar):
        k: int
        z: ZoneId

    @graph
    def grouped(ts: TS[Frame[Row]]) -> TSD[int, TS[Frame[Row]]]:
        return group_by(ts, "k")

    zones = ["Europe/London", "America/New_York", "UTC"]
    result = eval_node(grouped, [polars.DataFrame({"k": [1, 2, 3], "z": zones})])[0]
    assert {key: frame["z"].to_list() for key, frame in result.items()} == {
        key: [zone] for key, zone in enumerate(zones, start=1)
    }


def test_enabled_without_polars_raises_clearly(polars_frames):
    saved = {name: module for name, module in sys.modules.items()
             if name == "polars" or name.startswith("polars.")}
    for name in saved:
        sys.modules[name] = None
    try:
        with pytest.raises(Exception, match="polars is not installed"):
            eval_node(
                pass_through,
                [_price_table()],
                resolution_dict={"tsd": TS[Frame[PriceRow]]},
            )
    finally:
        sys.modules.update(saved)
