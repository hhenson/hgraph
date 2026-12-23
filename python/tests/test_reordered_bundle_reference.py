"""A bundle whose fields are in another order than declared, read through a
``REF`` (hgraph#2556, runtime spec WIR-15): each case gives the result of the
bundle in the declared order. Wiring assembles the reference in the first half,
a Python node returns it in the second (hgraph#2557)."""

import itertools

import pytest

from hgraph import (
    REF,
    REMOVE,
    TS,
    TSB,
    TSD,
    TSL,
    Size,
    TimeSeriesReference,
    TimeSeriesSchema,
    compute_node,
    graph,
    map_,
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


# A Python node that returns the reference it was given, as another type.


def returned_as(supplied, declared):
    @compute_node
    def other(ts: REF[supplied]) -> REF[declared]:
        return ts.value

    return other


def returned_in_dict(supplied):
    @compute_node
    def other(ts: REF[supplied]) -> TSD[int, REF[DECLARED]]:
        return {1: ts.value}

    return other


def returned_in_list(supplied):
    @compute_node
    def other(ts: REF[supplied]) -> TSL[REF[DECLARED], Size[1]]:
        return {0: ts.value}

    return other


def returned_in_bundle(supplied):
    @compute_node
    def other(ts: REF[supplied]) -> TSB[OuterOfRef]:
        return {"f": ts.value}

    return other


def make_outer(supplied):
    @compute_node
    def make(a: TS[int], b: TS[int]) -> TSB[ts_schema(f=supplied)]:
        return {"f": {"a": a.value, "b": b.value}}

    return make


def make_dict(supplied):
    @compute_node
    def make(a: TS[int], b: TS[int]) -> TSD[int, supplied]:
        return {1: {"a": a.value, "b": b.value}}

    return make


def in_switch(supplied, a, b):
    @graph
    def branch(ts: supplied) -> DECLARED:
        return returned_as(supplied, DECLARED)(ts)

    return switch_(one(a), {1: branch}, source(supplied)(a, b))


RETURNED = {
    "node": (DECLARED, lambda s, a, b: returned_as(s, DECLARED)(source(s)(a, b)), lambda v: v),
    "from_ts": (DECLARED, lambda s, a, b: returned_as(s, DECLARED)(s.from_ts(a=a, b=b)), lambda v: v),
    "leaf": (TS[int], lambda s, a, b: returned_as(s, DECLARED)(source(s)(a, b)).a, lambda v: v["a"]),
    "returned twice": (
        DECLARED,
        lambda s, a, b: through_ref(DECLARED)(returned_as(s, DECLARED)(source(s)(a, b))),
        lambda v: v,
    ),
    "nested": (
        TSB[Outer],
        lambda s, a, b: returned_as(TSB[ts_schema(f=s)], TSB[Outer])(make_outer(s)(a, b)),
        lambda v: {"f": v},
    ),
    "nested from_ts": (
        TSB[Outer],
        lambda s, a, b: returned_as(TSB[ts_schema(f=s)], TSB[Outer])(
            TSB[ts_schema(f=s)].from_ts(f=source(s)(a, b))
        ),
        lambda v: {"f": v},
    ),
    "declared REF": (
        TSB[Outer],
        lambda s, a, b: returned_as(TSB[ts_schema(f=s)], TSB[OuterOfRef])(make_outer(s)(a, b)),
        lambda v: {"f": v},
    ),
    "list": (
        TSL[DECLARED, Size[1]],
        lambda s, a, b: returned_as(TSL[s, Size[1]], TSL[DECLARED, Size[1]])(TSL.from_ts(source(s)(a, b))),
        lambda v: (v,),
    ),
    "dictionary": (
        TSD[int, DECLARED],
        lambda s, a, b: returned_as(TSD[int, s], TSD[int, DECLARED])(make_dict(s)(a, b)),
        lambda v: {1: v},
    ),
    "in a dictionary": (
        TSD[int, DECLARED],
        lambda s, a, b: returned_in_dict(s)(source(s)(a, b)),
        lambda v: {1: v},
    ),
    "in a list": (
        TSL[DECLARED, Size[1]],
        lambda s, a, b: returned_in_list(s)(source(s)(a, b)),
        lambda v: (v,),
    ),
    "in a bundle": (
        TSB[Outer],
        lambda s, a, b: returned_in_bundle(s)(source(s)(a, b)),
        lambda v: {"f": v},
    ),
    "map_": (
        TSD[int, DECLARED],
        lambda s, a, b: map_(returned_as(s, DECLARED), make_dict(s)(a, b)),
        lambda v: {1: v},
    ),
    "switch_": (DECLARED, in_switch, lambda v: v),
}


@pytest.mark.parametrize("supplied", [DECLARED, REORDERED], ids=["declared", "reordered"])
@pytest.mark.parametrize("shape", RETURNED)
def test_returned_reference_pairs_fields_by_name(shape, supplied):
    tp, build, expected = RETURNED[shape]

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[str]:
        return reader(tp)(build(supplied, a, b))

    assert eval_node(g, [1, 3], [2, None]) == [str(expected({"a": 1, "b": 2})), str(expected({"a": 3, "b": 2}))]


@compute_node(valid=())
def state(ts: DECLARED, tick: TS[int]) -> TS[str]:
    return f"{ts.value} {sorted(ts.modified_keys())}" if ts.valid else "invalid"


@pytest.mark.parametrize("supplied", [DECLARED, REORDERED], ids=["declared", "reordered"])
def test_returned_reference_moves_and_is_withdrawn(supplied):
    @compute_node
    def pick(k: TS[int], x: REF[supplied], y: REF[supplied]) -> REF[DECLARED]:
        return {1: x.value, 2: y.value}.get(k.value, TimeSeriesReference.make())

    @graph
    def g(a: TS[int], b: TS[int], k: TS[int], tick: TS[int]) -> TS[str]:
        make = source(supplied)
        return state(pick(k, make(a, b), make(b, a)), tick)

    assert eval_node(g, [1, None, None, None, 5], [2], [1, 2, 0, 1, None], [0, 1, 2, 3, 4]) == [
        "{'a': 1, 'b': 2} ['a', 'b']",
        "{'a': 2, 'b': 1} ['a', 'b']",
        "invalid",
        "{'a': 1, 'b': 2} ['a', 'b']",
        "{'a': 5, 'b': 2} ['a', 'b']",
    ]


@pytest.mark.parametrize("supplied", [DECLARED, REORDERED], ids=["declared", "reordered"])
def test_returned_reference_expires_with_its_element(supplied):
    """The element is removed and made again; the reader follows both."""

    @compute_node
    def make(k: TS[int], a: TS[int]) -> TSD[int, supplied]:
        return {1: {"a": a.value, "b": a.value + 1} if k.value else REMOVE}

    @graph
    def g(k: TS[int], a: TS[int], tick: TS[int]) -> TS[str]:
        return state(returned_as(supplied, DECLARED)(make(k, a)[1]), tick)

    assert eval_node(g, [1, 0, None, 1, None], [10, None, None, 20, 30], [0, 1, 2, 3, 4]) == [
        "{'a': 10, 'b': 11} ['a', 'b']",
        "invalid",
        "invalid",
        "{'a': 20, 'b': 21} ['a', 'b']",
        "{'a': 30, 'b': 31} ['a', 'b']",
    ]


@pytest.mark.parametrize(
    ["supplied", "value"],
    [
        (TSB[ts_schema(x=TS[int], y=TS[int])], {"x": 1, "y": 2}),
        (TSB[ts_schema(b=TS[int], a=TS[int], c=TS[int])], {"a": 1, "b": 2, "c": 3}),
        (TSB[ts_schema(b=TS[str], a=TS[int])], {"a": 1, "b": "2"}),
    ],
    ids=["other names", "one field more", "other type"],
)
def test_returned_reference_that_cannot_be_paired_is_refused(supplied, value):
    @compute_node
    def make(a: TS[int]) -> supplied:
        return value

    @graph
    def g(a: TS[int]) -> TS[str]:
        return reader(DECLARED)(returned_as(supplied, DECLARED)(make(a)))

    with pytest.raises(Exception, match="requires dereference-compatible schemas"):
        eval_node(g, [1])
