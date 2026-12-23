"""The data_frame adaptor exposes the upstream hgraph module-level surface.

Upstream user code imports these names both from the package root and from
the private module paths (upstream's own ``_lift`` does the latter), so both
import styles are pinned here alongside light behavioural checks of the
parity delegates.
"""

from dataclasses import dataclass
from datetime import datetime
import inspect

import pyarrow as pa
import pytest
from frozendict import frozendict as fd

from hgraph import TS, TSB, TSD, CompoundScalar, Frame, TimeSeriesSchema, graph
from hgraph.test import eval_node

# Exact curated package contract from upstream hgraph after hgraph#368, plus
# hg_cpp's documented Arrow-native source extension.
PUBLIC_SURFACE = (
    "join",
    "filter_frame",
    "filter_cs",
    "filter_exp",
    "filter_exp_seq",
    "group_by",
    "ungroup",
    "sorted_",
    "concat",
    "with_columns",
    "DATA_FRAME_RECORD_REPLAY",
    "set_data_frame_record_path",
    "set_data_frame_overrides",
    "replay_data_frame",
    "WriteMode",
    "DataFrameStorage",
    "BaseDataFrameStorage",
    "FileBasedDataFrameStorage",
    "MemoryDataFrameStorage",
    "DataFrameSource",
    "DataStore",
    "DATA_FRAME_SOURCE",
    "DataConnectionStore",
    "SqlDataFrameSource",
    "PolarsDataFrameSource",
    "ArrowDataFrameSource",
    "tsb_from_data_source",
    "tsd_k_a_from_data_source",
    "ts_of_matrix_from_data_source",
    "tsd_k_v_from_data_source",
    "tsd_k_b_from_data_source",
    "tsd_k_tsd_from_data_source",
    "ts_of_array_from_data_source",
    "tsl_from_data_source",
    "schema_from_frame",
)


def test_package_root_has_exact_curated_surface():
    import hgraph.adaptors.data_frame as df

    assert tuple(df.__all__) == PUBLIC_SURFACE
    assert not hasattr(df, "group_by_single")
    assert not hasattr(df, "record_to_data_frame")
    assert not hasattr(df, "SIZE_1")


def test_private_module_paths_match_upstream_import_sites():
    # Upstream's _lift imports from the private module path; user code copies
    # it. The backend sentinel is core (it selects the backend); the durable
    # recording state moved to hgraph-persistence at RFC 0025 checkpoint 5 and
    # resolves through the same private path when it is installed.
    from hgraph.adaptors.data_frame._data_frame_record_replay import (  # noqa: F401
        DATA_FRAME_RECORD_REPLAY,
    )

    assert DATA_FRAME_RECORD_REPLAY == ":data_frame:__data_frame_record_replay__"

    pytest.importorskip("hgraph_persistence")
    from hgraph.adaptors.data_frame._data_frame_record_replay import (  # noqa: F401
        DATA_FRAME_RECORD_OVERRIDES,
        DATA_FRAME_RECORD_REPLAY_PATH,
        MemoryDataFrameStorage,
        get_data_frame_record_overrides,
        set_data_frame_overrides,
        set_data_frame_record_path,
    )

    assert DATA_FRAME_RECORD_REPLAY_PATH == ":data_frame:__path__"
    assert DATA_FRAME_RECORD_OVERRIDES == ":data_frame:__overrides__"


def test_native_operator_callables_expose_user_signatures():
    from hgraph.adaptors import data_frame as df

    expected = {
        "join": "(lhs, rhs, on, how='inner', suffix='_right')",
        "group_by": "(ts, by)",
        "ungroup": "(ts)",
        "sorted_": "(ts, by, descending=False)",
        "concat": "(ts1, ts2)",
        # The released ``with_columns[Row](ts, **columns)`` spelling names the
        # projected row through the public signature's DEFAULT variable
        # (RFC 0033). The variable rides the RETURN annotation, as the released
        # signature spells it: carried as a ``_tp_out`` parameter it sat in the
        # public signature between ``ts`` and ``**columns`` (issue #817).
        "with_columns": "(ts: TS[Frame['ROW']], **columns: TSB[TS_SCHEMA]) -> DEFAULT[~ROW_1]",
    }
    assert {
        name: str(inspect.signature(getattr(df, name))) for name in expected
    } == expected


@dataclass(frozen=True)
class Row(CompoundScalar):
    k: str
    v: int


def test_group_by_public_delegate():
    from hgraph.adaptors.data_frame import group_by

    @graph
    def g(ts: TS[Frame[Row]]) -> TSD[str, TS[Frame[Row]]]:
        return group_by(ts, "k")

    frame = pa.table({"k": ["a", "a", "b"], "v": [1, 2, 3]})
    (out,) = eval_node(g, ts=[frame])
    assert set(out.keys()) == {"a", "b"}
    assert out["a"].column("v").to_pylist() == [1, 2]


@dataclass(frozen=True)
class Value(CompoundScalar):
    v: int


class FrameBundle(TimeSeriesSchema):
    frame: TS[Frame[Value]]


def test_ungroup_with_key_public_dispatch():
    from hgraph.adaptors.data_frame import ungroup

    @graph
    def g(ts: TSD[str, TS[Frame[Value]]]) -> TS[Frame[Row]]:
        return ungroup[TS[Frame[Row]]](ts, "k")

    (out,) = eval_node(
        g,
        ts=[fd({"a": pa.table({"v": [1]}), "b": pa.table({"v": [2]})})],
    )
    assert sorted(zip(out.column("k").to_pylist(), out.column("v").to_pylist())) == [
        ("a", 1),
        ("b", 2),
    ]


def test_ungroup_dereferences_projected_tsd_bundle_fields():
    from hgraph.adaptors.data_frame import ungroup

    @graph
    def g(ts: TSD[str, TSB[FrameBundle]]) -> TS[Frame[Row]]:
        return ungroup[TS[Frame[Row]]](ts.frame, "k")

    (out,) = eval_node(
        g,
        ts=[
            fd(
                {
                    "a": {"frame": pa.table({"v": [1]})},
                    "b": {"frame": pa.table({"v": [2]})},
                }
            )
        ],
    )
    assert sorted(zip(out.column("k").to_pylist(), out.column("v").to_pylist())) == [
        ("a", 1),
        ("b", 2),
    ]


def test_ungroup_from_items_public_dispatch():
    from hgraph.adaptors.data_frame import ungroup

    @graph
    def g(ts: TSD[str, TS[Row]]) -> TS[Frame[Row]]:
        return ungroup(ts)

    (out,) = eval_node(g, ts=[fd({"a": Row(k="a", v=1), "b": Row(k="b", v=2)})])
    assert sorted(out.column("v").to_pylist()) == [1, 2]


def test_concat_public_delegate():
    from hgraph.adaptors.data_frame import concat

    @graph
    def g(ts1: TS[Frame[Row]], ts2: TS[Frame[Row]]) -> TS[Frame[Row]]:
        return concat(ts1, ts2)

    a = pa.table({"k": ["a"], "v": [1]})
    b = pa.table({"k": ["b"], "v": [2]})
    (out,) = eval_node(g, ts1=[a], ts2=[b])
    assert out.column("v").to_pylist() == [1, 2]


def _same_rows(kind):
    """The rows of ``Row`` in another Arrow layout (hgraph#2363)."""
    table = pa.table({"k": ["b"], "v": [2]})
    return {
        "large_string": lambda: table.set_column(0, "k", pa.array(["b"], pa.large_string())),
        "int32": lambda: table.set_column(1, "v", pa.array([2], pa.int32())),
        "column order": lambda: table.select(["v", "k"]),
        "extra column": lambda: table.append_column("z", pa.array([0])),
        "polars": lambda: pytest.importorskip("polars").DataFrame({"k": ["b"], "v": [2]}),
    }[kind]()


@pytest.mark.parametrize("kind", ["large_string", "int32", "column order", "extra column", "polars"])
def test_concat_and_ungroup_join_frames_of_one_row_schema(kind):
    from hgraph.adaptors.data_frame import concat, ungroup

    @graph
    def joined(ts1: TS[Frame[Row]], ts2: TS[Frame[Row]]) -> TS[Frame[Row]]:
        return concat(ts1, ts2)

    @graph
    def plain(ts: TSD[str, TS[Frame[Row]]]) -> TS[Frame[Row]]:
        return ungroup(ts)

    first = pa.table({"k": ["a"], "v": [1]})
    second = _same_rows(kind)
    expected = pa.table({"k": ["a", "b"], "v": [1, 2]})
    (out,) = eval_node(joined, ts1=[first], ts2=[second])
    assert out.equals(expected)
    (out,) = eval_node(plain, ts=[fd({"x": first, "y": second})])
    assert out.equals(expected)


def _rows_then_nothing(nothing_left):
    from hgraph import REMOVE

    rows = pa.table({"k": ["a", "b"], "v": [1, 2]})
    empty = rows.slice(0, 0)
    return rows, empty, [fd({"p": rows}), fd({"p": REMOVE if nothing_left == "last key removed" else empty})]


@pytest.mark.parametrize("nothing_left", ["last key removed", "every frame empty"])
def test_ungroup_with_nothing_left_is_a_frame_with_no_rows(nothing_left):
    """hgraph#2523: it was a frame with no table, which ``to_table`` refuses."""
    from hgraph.adaptors.data_frame import ungroup

    @graph
    def plain(ts: TSD[str, TS[Frame[Row]]]) -> TS[Frame[Row]]:
        return ungroup(ts)

    rows, empty, ticks = _rows_then_nothing(nothing_left)
    first, last = eval_node(plain, ts=ticks)
    assert first.equals(rows)
    assert last.equals(empty)


@pytest.mark.integration
@pytest.mark.parametrize("nothing_left", ["last key removed", "every frame empty"])
def test_ungroup_with_nothing_left_is_a_table_with_no_rows(nothing_left):
    from hgraph import to_table
    from hgraph.adaptors.data_frame import ungroup

    @graph
    def table(ts: TSD[str, TS[Frame[Row]]]) -> TS[tuple[tuple[datetime, datetime, str, int], ...]]:
        return to_table(ungroup(ts))

    _, _, ticks = _rows_then_nothing(nothing_left)
    first, last = eval_node(table, ts=ticks)
    assert [row[2:] for row in first] == [("a", 1), ("b", 2)]
    assert last == ()


def test_ungroup_reads_the_one_column_tuple_key_that_group_by_makes():
    """hgraph#2365: ``by="k"`` worked, and ``by=("k",)`` raised."""
    from hgraph.adaptors.data_frame import group_by, ungroup

    @graph
    def g(ts: TS[Frame[Row]]) -> TS[Frame]:
        return ungroup(group_by(ts, by=("k",)), key_col=("key",))

    (out,) = eval_node(g, ts=[pa.table({"k": ["a", "a"], "v": [1, 2]})])
    assert pa.table(out).to_pylist() == [{"k": "a", "v": 1, "key": "a"}, {"k": "a", "v": 2, "key": "a"}]


def test_with_columns_public_delegate():
    from hgraph.adaptors.data_frame import with_columns

    @graph
    def g(ts: TS[Frame[Row]], v: TS[int]) -> TS[Frame[Row]]:
        return with_columns(ts, v=v)

    frame = pa.table({"k": ["a", "b"], "v": [1, 2]})
    (out,) = eval_node(g, ts=[frame], v=[9])
    assert out.column("v").to_pylist() == [9, 9]


@dataclass(frozen=True)
class ProjectedRow(CompoundScalar):
    k: str
    c: int


def test_with_columns_does_not_expose_the_resolver_parameter():
    """``_tp_out`` is an internal resolver name and must not be public.

    Carried as a parameter it sat between ``ts`` and ``**columns``, showing in
    ``help()`` and every generated signature (issue #817). The released
    signature carries the DEFAULT variable on the return annotation, which is
    also how the identical ``to_json``/``from_json`` leak was removed here.
    """
    from hgraph.adaptors.data_frame import with_columns

    assert "_tp_out" not in inspect.signature(with_columns).parameters


def test_with_columns_call_shapes_project_the_declared_row():
    """Both released spellings keep working, and produce the right columns.

    Asserting the OUTPUT COLUMNS matters: a wrong overload here returns the
    unprojected frame through a correctly typed port, which no wiring check
    would catch.
    """
    from hgraph.adaptors.data_frame import with_columns

    frame = pa.table({"k": ["a", "b"], "v": [1, 2]})

    @graph
    def keeps_row(ts: TS[Frame[Row]], v: TS[int]) -> TS[Frame[Row]]:
        return with_columns(ts, v=v)

    @graph
    def projects_by_subscript(ts: TS[Frame[Row]], c: TS[int]) -> TS[Frame[ProjectedRow]]:
        return with_columns[ProjectedRow](ts, c=c)

    (kept,) = eval_node(keeps_row, ts=[frame], v=[9])
    assert kept.column_names == ["k", "v"]
    assert kept.column("v").to_pylist() == [9, 9]

    (projected,) = eval_node(projects_by_subscript, ts=[frame], c=[7])
    assert projected.column_names == ["k", "c"]
    assert projected.column("c").to_pylist() == [7, 7]


def test_with_columns_rejects_a_positional_resolver_argument():
    """The released signature has no second positional parameter to bind.

    Removing ``_tp_out`` from the public signature was not enough on its own:
    the overload still declared it positional-or-keyword, so
    ``with_columns(ts, SomeRow, c=c)`` quietly projected instead of raising.
    The carrier is keyword-only, so the public signature and the overload agree.
    """
    from hgraph.adaptors.data_frame import with_columns

    @graph
    def positional(ts: TS[Frame[Row]], c: TS[int]) -> TS[Frame[ProjectedRow]]:
        return with_columns(ts, ProjectedRow, c=c)

    frame = pa.table({"k": ["a"], "v": [1]})
    with pytest.raises(Exception, match="with_columns"):
        eval_node(positional, ts=[frame], c=[7])


def test_with_columns_keeps_the_keyword_resolver_spelling():
    """``_tp_out=`` is this runtime's own spelling and stays supported."""
    from hgraph.adaptors.data_frame import with_columns

    @graph
    def keyword(ts: TS[Frame[Row]], c: TS[int]) -> TS[Frame[ProjectedRow]]:
        return with_columns(ts, _tp_out=ProjectedRow, c=c)

    frame = pa.table({"k": ["a"], "v": [1]})
    (out,) = eval_node(keyword, ts=[frame], c=[7])
    assert out.column_names == ["k", "c"]
    assert out.column("c").to_pylist() == [7]
