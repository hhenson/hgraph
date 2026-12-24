from dataclasses import dataclass
from datetime import date, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from frozendict import frozendict

from hgraph import (
    MIN_ST,
    TS,
    TSD,
    CompoundScalar,
    Frame,
    Series,
    combine,
    compound_scalar,
    const,
    filter_,
    from_data_frame,
    graph,
)
from hgraph._frame import as_arrow_table
from hgraph.adaptors.data_frame import (
    concat,
    filter_cs,
    filter_exp,
    filter_exp_seq,
    filter_frame,
    join,
    sorted_,
    ungroup,
    with_columns,
)
from hgraph.adaptors.data_frame._data_frame_operators import filter_exp_ts
from hgraph.test import eval_node


@dataclass(frozen=True)
class AB(CompoundScalar):
    a: int
    b: int


@dataclass(frozen=True)
class StringViewRow(CompoundScalar):
    name: str
    rank: int


@dataclass(frozen=True)
class TimestampedRow(CompoundScalar):
    timestamp: datetime
    value: int


def test_join():
    left = pa.table({"a": [1, 2], "b": [10, 20]})
    right = pa.table({"a": [2, 3], "b": [200, 300]})
    out = compound_scalar(a=int, b=int, b_right=int)

    @graph
    def app(lhs: TS[Frame[AB]], rhs: TS[Frame[AB]]) -> TS[Frame[out]]:
        return join(lhs, rhs, on="a", how="left")

    assert eval_node(app, [left], [right])[0].equals(
        pa.table({"a": [2, 1], "b": [20, 10], "b_right": [200, None]})
    )


@pytest.mark.parametrize(
    "how, expected",
    [
        ("inner", [(3, "r", 30, 300)]),
        ("left", [(1, "p", 10, None), (3, "r", 30, 300)]),
        ("right", [(2, "q", None, 200), (3, "r", 30, 300)]),
        ("full", [(1, "p", 10, None), (2, "q", None, 200), (3, "r", 30, 300)]),
        ("outer", [(1, "p", 10, None), (2, "q", None, 200), (3, "r", 30, 300)]),
    ],
)
def test_join_keeps_both_key_columns_of_every_row(how, expected):
    # The keys are neither first nor in the same order in the two frames.
    left = pa.table({"x": [10, 30], "k1": [1, 3], "k2": ["p", "r"]})
    right = pa.table({"k2": ["q", "r"], "y": [200, 300], "k1": [2, 3]})
    lhs_row = compound_scalar(x=int, k1=int, k2=str)
    rhs_row = compound_scalar(k2=str, y=int, k1=int)
    out = compound_scalar(x=int, k1=int, k2=str, y=int)

    @graph
    def app(lhs: TS[Frame[lhs_row]], rhs: TS[Frame[rhs_row]]) -> TS[Frame[out]]:
        return join(lhs, rhs, on=("k1", "k2"), how=how)

    result = eval_node(app, [left], [right])[0]
    assert result.schema == pa.schema({"x": pa.int64(), "k1": pa.int64(), "k2": pa.string(), "y": pa.int64()})
    assert sorted((r["k1"], r["k2"], r["x"], r["y"]) for r in result.to_pylist()) == expected


@pytest.mark.parametrize("how", ["right", "full"])
def test_join_keeps_a_null_key_and_a_column_named_like_a_suffixed_key(how):
    left = pa.table({"a": [1, 3], "a_right": [10, 30]})
    right = pa.table({"a": [None, 2, 3], "y": [0, 200, 300]}, schema=pa.schema({"a": pa.int64(), "y": pa.int64()}))
    lhs_row = compound_scalar(a=int, a_right=int)
    rhs_row = compound_scalar(a=int, y=int)
    out = compound_scalar(a=int, a_right=int, y=int)

    @graph
    def app(lhs: TS[Frame[lhs_row]], rhs: TS[Frame[rhs_row]]) -> TS[Frame[out]]:
        return join(lhs, rhs, on="a", how=how)

    result = eval_node(app, [left], [right])[0]
    assert result.column_names == ["a", "a_right", "y"]
    rows = {tuple(r.values()) for r in result.to_pylist()}
    only_left = {(1, 10, None)} if how == "full" else set()
    assert rows == {(None, None, 0), (2, None, 200), (3, 30, 300)} | only_left


def test_join_semi_and_anti():
    left = pa.table({"a": [1, 2], "b": [10, 20]})
    right = pa.table({"a": [2, 3], "b": [200, 300]})

    @graph
    def semi(lhs: TS[Frame[AB]], rhs: TS[Frame[AB]]) -> TS[Frame[AB]]:
        return join(lhs, rhs, on="a", how="semi")

    @graph
    def anti(lhs: TS[Frame[AB]], rhs: TS[Frame[AB]]) -> TS[Frame[AB]]:
        return join(lhs, rhs, on="a", how="anti")

    assert eval_node(semi, [left], [right])[0].equals(left.slice(1, 1))
    assert eval_node(anti, [left], [right])[0].equals(left.slice(0, 1))


def test_filter_variants():
    table = pa.table({"a": [1, 2, 3], "b": [10, 20, 30]})

    predicate = compound_scalar(a=int, b=int)
    sparse_condition = predicate(a=2)
    assert sparse_condition.b is None
    assert eval_node(
        filter_cs,
        [table],
        sparse_condition,
        resolution_dict={"ts": TS[Frame[predicate]]},
    )[0].equals(
        table.slice(1, 1)
    )
    assert eval_node(filter_exp, [table], pc.field("a") > 1, resolution_dict={"ts": TS[Frame[AB]]})[0].equals(
        table.slice(1)
    )
    assert eval_node(
        filter_exp_ts,
        [table],
        [pc.field("b") < 30],
        resolution_dict={"ts": TS[Frame[AB]]},
    )[0].equals(table.slice(0, 2))
    assert eval_node(
        filter_exp_seq,
        [table],
        (pc.field("a") > 1, pc.field("b") < 30),
        resolution_dict={"ts": TS[Frame[AB]]},
    )[0].equals(table.slice(1, 1))

    @graph
    def filter_kwargs(ts: TS[Frame[AB]], a: TS[int]) -> TS[Frame[AB]]:
        return filter_frame(ts, a=a)

    assert eval_node(filter_kwargs, [table], [3])[0].equals(table.slice(2, 1))


def test_arrow_expression_operator_and_filter_overload():
    table = pa.table({"a": [1, 2, 3], "b": [10, 20, 30]})

    @graph
    def app(ts: TS[Frame[AB]], expression: TS[pc.Expression], threshold: TS[int]) -> TS[Frame[AB]]:
        return filter_((expression > threshold) & (const(pc.field("b")) < 30), ts)

    result = eval_node(app, [table], [pc.field("a")], [1])
    assert result[0].equals(table.slice(1, 1))


def test_polars_expression_operator_and_filter_overload():
    pl = pytest.importorskip("polars")
    table = pa.table({
        "timestamp": [
            datetime(2025, 10, 1),
            datetime(2025, 10, 2),
            datetime(2025, 10, 3),
        ],
        "value": [10, 20, 30],
    })

    @graph
    def app(
        ts: TS[Frame[TimestampedRow]], business_date: TS[date]
    ) -> TS[Frame[TimestampedRow]]:
        condition = const(pl.col("timestamp")) > business_date - timedelta(days=2)
        return filter_(condition, ts)

    result = eval_node(app, [table], [date(2025, 10, 3)])[0]
    assert as_arrow_table(result).equals(table.slice(1))


def test_polars_expression_operators_compose_dynamic_expressions():
    pl = pytest.importorskip("polars")
    table = pa.table({"a": [1, 2, 3], "b": [10, 20, 30]})

    @graph
    def app(
        ts: TS[Frame[AB]], offset: TS[int], ceiling: TS[int]
    ) -> TS[Frame[AB]]:
        above_floor = const(pl.col("a")) + offset > 2
        below_ceiling = ceiling - const(pl.col("b")) > 5
        return filter_(above_floor & below_ceiling, ts)

    result = eval_node(app, [table], [1], [35])[0]
    assert as_arrow_table(result).equals(table.slice(1, 1))


def test_sorted_and_concat():
    first = pa.table({"a": [2, 1], "b": [20, 10]})
    second = pa.table({"a": [3], "b": [30]})

    assert eval_node(sorted_, [first], by="a", resolution_dict={"ts": TS[Frame[AB]]})[0].equals(
        pa.table({"a": [1, 2], "b": [10, 20]})
    )
    assert eval_node(
        concat,
        [first],
        [second],
        resolution_dict={"ts1": TS[Frame[AB]], "ts2": TS[Frame[AB]]},
    )[0].equals(pa.concat_tables([first, second]))


def test_sorted_preserves_and_orders_string_view_columns():
    table = pa.table(
        {
            "name": pa.array(["b", "a", "c"], type=pa.string_view()),
            "rank": [2, 1, 0],
        }
    )

    by_rank = eval_node(
        sorted_, [table], by="rank",
        resolution_dict={"ts": TS[Frame[StringViewRow]]},
    )[0]
    assert by_rank.equals(
        pa.table(
            {
                "name": pa.array(["c", "a", "b"], type=pa.string_view()),
                "rank": [0, 1, 2],
            }
        )
    )
    assert by_rank.schema.field("name").type == pa.string_view()

    by_name = eval_node(
        sorted_, [table], by="name",
        resolution_dict={"ts": TS[Frame[StringViewRow]]},
    )[0]
    assert by_name.equals(
        pa.table(
            {
                "name": pa.array(["a", "b", "c"], type=pa.string_view()),
                "rank": [1, 2, 0],
            }
        )
    )
    assert by_name.schema.field("name").type == pa.string_view()


def test_ungroup_default_and_with_keys():
    one = pa.table({"b": [10, 20]})
    two = pa.table({"b": [30]})
    row = compound_scalar(b=int)
    keyed_row = compound_scalar(b=int, parent=str, child=str)

    @graph
    def plain(ts: TSD[str, TS[Frame[row]]]) -> TS[Frame[row]]:
        return ungroup(ts)

    @graph
    def keyed(ts: TSD[tuple[str, str], TS[Frame[row]]]) -> TS[Frame[keyed_row]]:
        return ungroup(ts, ("parent", "child"), keyed_row)

    @graph
    def keyed_inferred(ts: TSD[tuple[str, str], TS[Frame[row]]]) -> TS[Frame[keyed_row]]:
        return ungroup(ts, ("parent", "child"))

    assert eval_node(plain, [frozendict(one=one, two=two)])[0].equals(pa.concat_tables([one, two]))
    assert eval_node(keyed, [frozendict({("p", "x"): one, ("q", "y"): two})])[0].equals(
        pa.table({"b": [10, 20, 30], "parent": ["p", "p", "q"], "child": ["x", "x", "y"]})
    )
    assert eval_node(keyed_inferred, [frozendict({("p", "x"): one, ("q", "y"): two})])[0].equals(
        pa.table({"b": [10, 20, 30], "parent": ["p", "p", "q"], "child": ["x", "x", "y"]})
    )


def test_ungroup_compound_scalar_items():
    @graph
    def app(ts: TSD[str, TS[AB]]) -> TS[Frame[AB]]:
        return ungroup(ts)

    result = eval_node(app, [frozendict(x=AB(1, 10), y=AB(2, 20))])[0]
    assert result.equals(pa.table({"a": [1, 2], "b": [10, 20]}))


def test_with_columns_replace_and_project():
    table = pa.table({"a": [1, 2], "b": [10, 20]})
    projected = compound_scalar(a=int, c=int)

    @graph
    def replace(ts: TS[Frame[AB]], b: TS[int]) -> TS[Frame[AB]]:
        return with_columns(ts, b=b)

    @graph
    def project(ts: TS[Frame[AB]], c: TS[int]) -> TS[Frame[projected]]:
        return with_columns[projected](ts, c=c)

    assert eval_node(replace, [table], [99])[0].equals(pa.table({"a": [1, 2], "b": [99, 99]}))
    assert eval_node(project, [table], [7])[0].equals(pa.table({"a": [1, 2], "c": [7, 7]}))


def test_with_columns_accepts_a_typed_series_column():
    table = pa.table({"a": [1, 2], "b": [10, 20]})
    projected = compound_scalar(a=int, c=int)

    @graph
    def app(ts: TS[Frame[AB]], c: TS[Series[int]]) -> TS[Frame[projected]]:
        return with_columns(ts, _tp_out=projected, c=c)

    assert eval_node(app, [table], [pa.array([7, 8])])[0].equals(
        pa.table({"a": [1, 2], "c": [7, 8]})
    )


@dataclass(frozen=True)
class _ColumnsRow(CompoundScalar):
    k: str
    v: int


@dataclass(frozen=True)
class _ColumnsProjected(CompoundScalar):
    k: str
    c: int


@dataclass(frozen=True)
class _ColumnsTpOut(CompoundScalar):
    k: str
    _tp_out: int


def test_with_columns_keeps_projects_and_accepts_a_column_named_tp_out():
    """Issue #833: released hgraph's with_columns_default and
    with_columns_typed are an exclusive pair. Each case asserts the output
    COLUMNS, not only that the call wires: the prototype that broke the
    projecting forms still wired."""
    from hgraph.adaptors.data_frame import with_columns

    frame = pa.table({"k": ["a", "b"], "v": [1, 2]})

    @graph
    def keep(ts: TS[Frame[_ColumnsRow]], v: TS[int]) -> TS[Frame[_ColumnsRow]]:
        return with_columns(ts, v=v)

    @graph
    def project(ts: TS[Frame[_ColumnsRow]], c: TS[int]) -> TS[Frame[_ColumnsProjected]]:
        return with_columns[_ColumnsProjected](ts, c=c)

    @graph
    def project_by_keyword(ts: TS[Frame[_ColumnsRow]], c: TS[int]) -> TS[Frame[_ColumnsProjected]]:
        return with_columns(ts, _tp_out=_ColumnsProjected, c=c)

    @graph
    def named_tp_out(ts: TS[Frame[_ColumnsTpOut]], x: TS[int]) -> TS[Frame[_ColumnsTpOut]]:
        return with_columns(ts, _tp_out=x)

    [kept] = eval_node(keep, [frame], [9])
    assert kept.column_names == ["k", "v"] and kept.to_pylist()[0] == {"k": "a", "v": 9}
    for graph_fn in (project, project_by_keyword):
        [projected] = eval_node(graph_fn, [frame], [7])
        assert projected.column_names == ["k", "c"] and projected.to_pylist()[0] == {"k": "a", "c": 7}
    [named] = eval_node(named_tp_out, [pa.table({"k": ["a"], "_tp_out": [1]})], [5])
    assert named.column_names == ["k", "_tp_out"] and named.to_pylist() == [{"k": "a", "_tp_out": 5}]


@pytest.mark.parametrize(
    ("numbers", "names", "expected"),
    [
        ((1,), ("x", "y", "z"), [(1, "x"), (None, "y"), (None, "z")]),
        ((1, 2, 3), ("x",), [(1, "x"), (2, None), (3, None)]),
        (None, ("x", "y"), [(None, "x"), (None, "y")]),
        ((1,), None, [(1, None)]),
    ],
)
def test_combine_keeps_every_row_of_the_longest_column(numbers, names, expected):
    """hgraph#2365: the first column set the length, and the others were cut or padded to it."""

    @dataclass(frozen=True)
    class Columns(CompoundScalar):
        number: int
        text: str

    @graph
    def g(number: TS[tuple[int, ...]], text: TS[tuple[str, ...]]) -> TS[Frame[Columns]]:
        return combine[TS[Frame[Columns]]](number=number, text=text)

    [frame] = eval_node(g, number=[numbers], text=[names])
    rows = as_arrow_table(frame).to_pylist()
    assert [(row["number"], row["text"]) for row in rows] == expected


def test_keyed_from_data_frame_needs_a_value_column():
    """hgraph#2501: the key column was read as the value too."""

    @graph
    def g() -> TSD[str, TS[str]]:
        return from_data_frame[TSD[str, TS[str]]](pa.table({"date": [MIN_ST], "value": ["A"]}), key_col="value")

    with pytest.raises(Exception, match="the frame has no value column"):
        eval_node(g)
