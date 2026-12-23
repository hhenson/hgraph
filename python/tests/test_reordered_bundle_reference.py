"""A bundle whose fields are in another order than declared, read through a
``REF`` (hgraph#2556, runtime spec WIR-15): each case gives the result of the
bundle in the declared order."""

import itertools

import pytest

from hgraph import (
    REF,
    TS,
    TSB,
    TSD,
    TSL,
    Size,
    TimeSeriesReference,
    TimeSeriesSchema,
    compute_node,
    graph,
    race,
    switch_,
    ts_schema,
)
from hgraph.test import eval_node


class AB(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


class Outer(TimeSeriesSchema):
    f: TSB[AB]


class OuterOfRef(TimeSeriesSchema):
    f: REF[TSB[AB]]


class Deep(TimeSeriesSchema):
    o: TSB[Outer]
    y: TS[int]


class WithList(TimeSeriesSchema):
    f: TSL[TSB[AB], Size[1]]


class WithDict(TimeSeriesSchema):
    f: TSD[int, TSB[AB]]


DECLARED = TSB[AB]
REORDERED = TSB[ts_schema(b=TS[int], a=TS[int])]


def through_ref(tp):
    @compute_node
    def forward(ts: REF[tp]) -> REF[tp]:
        return ts.value

    return forward


def source(tp):
    @compute_node
    def make(a: TS[int], b: TS[int]) -> tp:
        return {"a": a.value, "b": b.value}

    return make


SOURCES = {
    "node": source(REORDERED),
    "ref": lambda a, b: through_ref(REORDERED)(source(REORDERED)(a, b)),
    "from_ts": lambda a, b: REORDERED.from_ts(a=a, b=b),
    "ref_from_ts": lambda a, b: through_ref(REORDERED)(REORDERED.from_ts(a=a, b=b)),
}


def outer(ts):
    return TSB[Outer].from_ts(f=ts)


@graph
def in_outer(ts: DECLARED) -> TSB[Outer]:
    return outer(ts)


@compute_node
def one(a: TS[int]) -> TS[int]:
    return 1


SHAPES = {
    "bundle": (TSB[Outer], lambda ts, a: through_ref(TSB[Outer])(outer(ts)), lambda v: {"f": v}),
    "two references": (
        TSB[Outer],
        lambda ts, a: through_ref(TSB[Outer])(through_ref(TSB[Outer])(outer(ts))),
        lambda v: {"f": v},
    ),
    "field": (DECLARED, lambda ts, a: through_ref(TSB[Outer])(outer(ts)).f, lambda v: v),
    "declared REF": (
        TSB[Outer],
        lambda ts, a: through_ref(TSB[OuterOfRef])(TSB[OuterOfRef].from_ts(f=ts)),
        lambda v: {"f": v},
    ),
    "leaf": (TS[int], lambda ts, a: through_ref(TSB[Outer])(outer(ts)).f.a, lambda v: v["a"]),
    "deep": (
        TSB[Deep],
        lambda ts, a: through_ref(TSB[Deep])(TSB[Deep].from_ts(o=outer(ts), y=a)),
        lambda v: {"o": {"f": v}, "y": v["a"]},
    ),
    "list": (
        TSB[WithList],
        lambda ts, a: through_ref(TSB[WithList])(TSB[WithList].from_ts(f=TSL.from_ts(ts))),
        lambda v: {"f": (v,)},
    ),
    "graph": (TSB[Outer], lambda ts, a: through_ref(TSB[Outer])(in_outer(ts)), lambda v: {"f": v}),
    "race": (TSB[Outer], lambda ts, a: race(outer(ts), outer(ts)), lambda v: {"f": v}),
    "switch_": (TSB[Outer], lambda ts, a: switch_(one(a), {1: in_outer}, ts), lambda v: {"f": v}),
}


def reader(tp):
    @compute_node
    def read(ts: tp) -> TS[str]:
        return str(ts.value)

    return read


@pytest.mark.parametrize(
    ["shape", "supplied"],
    # Wiring refuses an assembled bundle in another order for a REF.
    [pair for pair in itertools.product(SHAPES, SOURCES) if pair != ("declared REF", "from_ts")],
)
def test_fields_pair_by_name(shape, supplied):
    tp, build, expected = SHAPES[shape]

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[str]:
        return reader(tp)(build(SOURCES[supplied](a, b), a))

    actual = eval_node(g, [1, 3], [2, None])
    assert actual == [str(expected({"a": 1, "b": 2})), str(expected({"a": 3, "b": 2}))]


@pytest.mark.parametrize("supplied", [DECLARED, REORDERED], ids=["declared", "reordered"])
def test_dictionary_of_bundles(supplied):
    @compute_node
    def make(a: TS[int], b: TS[int]) -> TSD[int, supplied]:
        return {a.value: {"a": a.value, "b": b.value}}

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[str]:
        return reader(TSB[WithDict])(through_ref(TSB[WithDict])(TSB[WithDict].from_ts(f=make(a, b))))

    first, second = {1: {"a": 1, "b": 2}}, {3: {"a": 3, "b": 2}}
    assert eval_node(g, [1, 3], [2, None]) == [str({"f": first}), str({"f": first | second})]


@pytest.mark.parametrize("supplied", [DECLARED, REORDERED], ids=["declared", "reordered"])
def test_moved_and_withdrawn_reference(supplied):
    """The supplied reference moves to another bundle, is withdrawn and returns."""

    @compute_node
    def pick(k: TS[int], x: REF[supplied], y: REF[supplied]) -> REF[supplied]:
        return {1: x.value, 2: y.value}.get(k.value, TimeSeriesReference.make())

    @compute_node(valid=())
    def read(ts: TSB[Outer], tick: TS[int]) -> TS[object]:
        return ts.value if ts.valid else "invalid"

    @graph
    def g(a: TS[int], b: TS[int], k: TS[int], tick: TS[int]) -> TS[object]:
        make = source(supplied)
        return read(through_ref(TSB[Outer])(outer(pick(k, make(a, b), make(b, a)))), tick)

    assert eval_node(g, [1, None, None, None, 5], [2], [1, 2, 0, 1, None], [0, 1, 2, 3, 4]) == [
        {"f": {"a": 1, "b": 2}},
        {"f": {"a": 2, "b": 1}},
        "invalid",
        {"f": {"a": 1, "b": 2}},
        {"f": {"a": 5, "b": 2}},
    ]
