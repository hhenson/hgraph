import logging
from dataclasses import dataclass
from datetime import timedelta
from types import SimpleNamespace

import pyarrow as pa
from frozendict import frozendict

from hgraph import (
    SCALAR, CompoundScalar, Frame, GlobalState, MIN_ST, MIN_TD, TS, TSB,
    TSD, graph, set_as_of,
)
from hgraph.adaptors.delta import delta_adaptor_raw, delta_tsd_publisher
from hgraph.adaptors.delta.delta_tsd_publisher import tsd_to_frame_batched
from hgraph.test import eval_node


@dataclass(kw_only=True, frozen=True)
class _Row(CompoundScalar):
    symbol: str
    value: float


@dataclass(kw_only=True, frozen=True)
class _Key(CompoundScalar):
    venue: str
    identifier: int


def _expected(rows, as_of):
    return pa.Table.from_pylist([
        {
            "__date__": timestamp.date(),
            "__timestamp__": timestamp,
            "__is_deleted__": False,
            "key": key,
            "symbol": symbol,
            "value": value,
        }
        for timestamp, key, symbol, value in rows
    ])


def _inputs():
    return [
        frozendict({"a": _Row(symbol="one", value=-100.0)}),
        frozendict({"b": _Row(symbol="two", value=200.0)}),
        frozendict({"a": _Row(symbol="one", value=-101.0)}),
        frozendict({"c": _Row(symbol="three", value=300.0)}),
    ]


def test_tsd_to_frame_batches_scalar_values():
    @graph
    def app(tsd: TSD[str, TS[_Row]]) -> TS[Frame]:
        return tsd_to_frame_batched[SCALAR:str](
            tsd, max_rows=2, flush_period=timedelta(milliseconds=1))

    as_of = MIN_ST + 10 * MIN_TD
    with GlobalState():
        set_as_of(as_of)
        out = eval_node(
            app, _inputs(),
            __end_time__=MIN_ST + timedelta(milliseconds=10), __elide__=True)

    assert out[0].equals(_expected([
        (MIN_ST, "a", "one", -100.0),
        (MIN_ST + MIN_TD, "b", "two", 200.0),
    ], as_of))
    assert out[1].equals(_expected([
        (MIN_ST + 2 * MIN_TD, "a", "one", -101.0),
        (MIN_ST + 3 * MIN_TD, "c", "three", 300.0),
    ], as_of))


def test_tsd_to_frame_batches_bundle_values():
    @graph
    def app(tsd: TSD[str, TSB[_Row]]) -> TS[Frame]:
        return tsd_to_frame_batched(
            tsd, max_rows=2, flush_period=timedelta(milliseconds=1))

    as_of = MIN_ST + 10 * MIN_TD
    with GlobalState():
        set_as_of(as_of)
        out = eval_node(
            app, _inputs()[:2],
            __end_time__=MIN_ST + timedelta(milliseconds=10), __elide__=True)

    assert out[-1].equals(_expected([
        (MIN_ST, "a", "one", -100.0),
        (MIN_ST + MIN_TD, "b", "two", 200.0),
    ], as_of))


def test_tsd_to_frame_stringifies_compound_keys():
    key = _Key(venue="X", identifier=1)

    @graph
    def app(tsd: TSD[_Key, TS[_Row]]) -> TS[Frame]:
        return tsd_to_frame_batched(
            tsd, max_rows=1, flush_period=timedelta(milliseconds=1))

    out = eval_node(
        app, [frozendict({key: _Row(symbol="one", value=1.0)})],
        __end_time__=MIN_ST + timedelta(milliseconds=2), __elide__=True)

    # Display spelling may evolve, but persisted keys retain the publisher's
    # original structural compatibility encoding.
    assert out[0]["key"].to_pylist() == ["{venue: X, identifier: 1}"]


def test_tsd_to_frame_batched_reports_the_rows_dropped_at_stop(caplog):
    @graph
    def app(tsd: TSD[str, TS[_Row]]) -> TS[Frame]:
        return tsd_to_frame_batched(tsd, max_rows=100)

    with caplog.at_level(logging.ERROR):
        eval_node(app, _inputs()[:2], __end_time__=MIN_ST + timedelta(milliseconds=10))

    assert "2 unwritten rows dropped at stop" in caplog.text


def test_tsd_batching_appends_to_one_list_across_ticks():
    state = SimpleNamespace()
    delta_tsd_publisher._batch_table_start(_state=state)
    held = state.table
    max_rows = SimpleNamespace(value=3, modified=False)
    flush = SimpleNamespace(modified=False)

    def tick(row):
        table = SimpleNamespace(value=(row,), modified=True)
        return delta_tsd_publisher._batch_table.fn(
            table, max_rows, flush, _state=state)

    assert tick("first") is None
    assert tick("second") is None
    # A new container on every tick copies every row held so far.
    assert state.table is held
    assert tick("third") == ("first", "second", "third")


def test_a_batch_keeps_the_destination_of_its_first_row():
    class Destination:
        def __init__(self):
            self.written = []

        def write(self, mode, schema_mode, keys, partition, data):
            self.written.extend(data["key"].to_pylist())

    offered = []

    def destination():
        offered.append(Destination())
        return offered[-1]

    state = SimpleNamespace()
    delta_tsd_publisher._batch_table_start(_state=state)

    def tick(key):
        table = SimpleNamespace(value=((MIN_ST, MIN_ST, False, key),), modified=True)
        return delta_tsd_publisher._batch_table.fn(
            table, SimpleNamespace(value=3, modified=False),
            SimpleNamespace(modified=False), destination=destination, _state=state)

    assert tick(1) is None
    assert tick(2) is None
    assert len(tick(3)) == 3  # published through the writer
    assert tick(4) is None
    assert tick(5) is None
    delta_tsd_publisher._batch_table_stop(
        table_name="history", schema_names=(), destination=destination, _state=state)

    # One destination for each batch, and none asked for at stop.
    assert [bound.written for bound in offered] == [[], [4, 5]]


def test_a_destination_is_resolved_when_it_is_taken():
    destination = delta_adaptor_raw._WaitingBatchDestination("efs://mnt/lake/", "history")
    assert destination.table_path == "mnt/lake/history"
