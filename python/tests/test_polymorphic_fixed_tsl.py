from dataclasses import dataclass

import pytest

from hgraph import (
    REMOVE,
    TS,
    TSD,
    TSL,
    TSS,
    CompoundScalar,
    Size,
    compute_node,
    const,
    feedback,
    graph,
    merge,
)
from hgraph.test import eval_node


def test_fixed_tsl_realizes_polymorphic_tsd_value_storage():
    @dataclass(frozen=True)
    class Request(CompoundScalar, abstract=True):
        symbol: str

    @dataclass(frozen=True)
    class Add(Request):
        quantity: int

    @dataclass(frozen=True)
    class Remove(Request):
        reason: str

    @graph
    def app(
        lhs: TSD[str, TS[Request]], rhs: TSD[str, TS[Request]]
    ) -> TSD[str, TS[Request]]:
        return merge(lhs, rhs, disjoint=True)

    add = Add(symbol="ADD", quantity=2)
    remove = Remove(symbol="REMOVE", reason="expired")
    assert eval_node(app, [{"add": add}], [{"remove": remove}]) == [
        {"add": add, "remove": remove}
    ]


def test_disjoint_merge_adapts_a_derived_tsd_input_to_the_base_element_type():
    @dataclass(frozen=True)
    class Request(CompoundScalar, abstract=True):
        symbol: str

    @dataclass(frozen=True)
    class Add(Request):
        quantity: int

    @dataclass(frozen=True)
    class Remove(Request):
        reason: str

    @graph
    def app(
        lhs: TSD[str, TS[Request]], rhs: TSD[str, TS[Remove]]
    ) -> TSD[str, TS[Request]]:
        return merge(lhs, rhs, disjoint=True)

    add = Add(symbol="ADD", quantity=2)
    remove = Remove(symbol="REMOVE", reason="expired")
    amended = Remove(symbol="REMOVE", reason="cancelled")
    assert eval_node(
        app,
        [{"add": add}, None, None],
        [{"remove": remove}, {"remove": amended}, {"remove": REMOVE}],
    ) == [
        {"add": add, "remove": remove},
        {"remove": amended},
        {"remove": REMOVE},
    ]


def _types():
    @dataclass(frozen=True)
    class Base(CompoundScalar):
        id: int

    @dataclass(frozen=True)
    class A(Base):
        p: str = "p"
        r: str = "r"

    return Base, A


@pytest.mark.parametrize("derived", [False, True])
def test_fixed_list_of_dicts_holds_a_polymorphic_value(derived):
    Base, A = _types()
    cls = A if derived else Base

    @compute_node
    def f(ts: TS[int]) -> TSL[TSD[str, TS[Base]], Size[2]]:
        return {0: {"a": cls(id=ts.value)}}

    assert eval_node(f, [1, 2]) == [{0: {"a": cls(id=1)}}, {0: {"a": cls(id=2)}}]


def test_fixed_list_of_sets_holds_a_polymorphic_value():
    Base, A = _types()

    @compute_node
    def f(ts: TS[int]) -> TSL[TSS[Base], Size[2]]:
        return {0: {A(id=ts.value)}}

    assert eval_node(f, [1, 2]) == [{0: {A(id=1)}}, {0: {A(id=2)}}]


@pytest.mark.parametrize("wiring_value", ["feedback", "const"])
def test_a_wiring_time_value_does_not_fix_the_list_plan(wiring_value):
    Base, A = _types()
    PAIR = TSL[TS[Base], Size[2]]

    @compute_node
    def prod(ts: TS[int]) -> PAIR:
        return {0: A(id=ts.value), 1: A(id=ts.value + 10)}

    if wiring_value == "feedback":
        @graph
        def g(ts: TS[int]) -> PAIR:
            fb = feedback(PAIR, {0: Base(id=1)})
            fb(prod(ts))
            return fb()

        expected = [{0: Base(id=1)}, {0: A(id=1), 1: A(id=11)}, {0: A(id=2), 1: A(id=12)}]
        inputs = [1, 2]
    else:
        @graph
        def g(ts: TS[int]) -> TSL[PAIR, Size[2]]:
            return TSL.from_ts(const({0: Base(id=1), 1: Base(id=2)}, PAIR), prod(ts))

        expected = [{0: {0: Base(id=1), 1: Base(id=2)}, 1: {0: A(id=1), 1: A(id=11)}}]
        inputs = [1]

    assert eval_node(g, inputs) == expected


@pytest.mark.parametrize("first_use", ["output", "input"])
@pytest.mark.parametrize("keyed", [False, True])
def test_a_later_graph_captures_its_own_alternatives(first_use, keyed):
    Base, A = _types()
    PAIR = TSL[TS[Base], Size[2]]
    OUT = TSD[str, PAIR] if keyed else PAIR
    wrap = (lambda v: {"k": v}) if keyed else (lambda v: v)

    def producer(cls):
        @compute_node
        def f(ts: TS[int]) -> OUT:
            return wrap({0: cls(id=ts.value)})
        return f

    @compute_node
    def name(ts: OUT) -> TS[str]:
        item = ts["k"][0] if keyed else ts[0]
        return type(item.value).__name__

    if first_use == "output":
        assert eval_node(producer(A), [1]) == [wrap({0: A(id=1)})]
    else:
        assert eval_node(name, [wrap({0: A(id=1)})]) == ["A"]

    @dataclass(frozen=True)
    class B(Base):
        q: str = "q"

    make_b = producer(B)

    @graph
    def g(ts: TS[int]) -> TS[str]:
        return name(make_b(ts))

    assert eval_node(make_b, [1]) == [wrap({0: B(id=1)})]
    assert eval_node(g, [1]) == ["B"]


def test_nested_shapes_hold_a_polymorphic_value():
    Base, A = _types()

    @compute_node
    def keyed(ts: TS[int]) -> TSD[str, TSL[TSD[str, TS[Base]], Size[2]]]:
        return {"k": {0: {"a": A(id=ts.value)}}}

    # The factory resolves this element itself, not through the endpoint.
    @compute_node
    def growing(ts: TS[int]) -> TSL[TSL[TSD[str, TS[Base]], Size[2]], Size[-1]]:
        return {0: {1: {"a": A(id=ts.value)}}}

    @compute_node
    def nested(ts: TS[int]) -> TSL[TSL[TS[Base], Size[2]], Size[2]]:
        return {1: {0: A(id=ts.value)}}

    assert eval_node(keyed, [1, 2]) == [{"k": {0: {"a": A(id=1)}}}, {"k": {0: {"a": A(id=2)}}}]
    assert eval_node(growing, [1, 2]) == [{0: {1: {"a": A(id=1)}}}, {0: {1: {"a": A(id=2)}}}]
    assert eval_node(nested, [1, 2]) == [{1: {0: A(id=1)}}, {1: {0: A(id=2)}}]
