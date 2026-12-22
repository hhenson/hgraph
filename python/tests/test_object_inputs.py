"""A ``TS[object]`` input accepts any payload, by value or by reference (#2471).

``tsd[key]`` and a pass-through ``switch_`` branch travel as references. That
is how the value arrives, not what it is, so the payload widens as it does for
a direct source.
"""
from dataclasses import dataclass

import pytest

from hgraph import (CompoundScalar, IncorrectTypeBinding, REF, TS, TSD, TSS,
                    compute_node, graph, sink_node, switch_)
from hgraph.test import eval_node


@compute_node
def show(x: TS[object]) -> TS[str]:
    return repr(x.value)


@dataclass(frozen=True)
class ObjectPayload(CompoundScalar):
    a: int


@pytest.mark.parametrize("tp, values", [
    (float, (1.5, 2.5)), (str, ("p", "q")), (object, (1, "q")),
    (ObjectPayload, (ObjectPayload(1), ObjectPayload(2)))])
def test_object_input_follows_a_dictionary_element(tp, values):
    @graph
    def g(d: TSD[str, TS[tp]]) -> TS[str]:
        return show(d["a"])

    assert eval_node(g, [{"a": value} for value in values]) == [repr(v) for v in values]


def test_object_input_follows_a_key_that_changes():
    @graph
    def g(d: TSD[str, TS[int]], key: TS[str]) -> TS[str]:
        return show(d[key])

    assert eval_node(g, [{"a": 1, "b": 2}, {"b": 3}, {"a": 5}, {"b": 4}],
                     ["a", "b", None, None]) == ["1", "3", None, "4"]


def test_object_input_follows_a_pass_through_switch_branch():
    @graph
    def g(k: TS[str], x: TS[int]) -> TS[str]:
        return show(switch_(k, {"a": lambda v: v}, x))

    assert eval_node(g, ["a"], [1, 2, 3]) == ["1", "2", "3"]


def test_object_input_of_a_sink_node_follows_an_explicit_reference_output():
    seen = []

    @compute_node
    def as_ref(x: REF[TS[int]]) -> REF[TS[int]]:
        return x.value

    @sink_node
    def record(x: TS[object]):
        seen.append(x.value)

    @graph
    def g(x: TS[int]):
        record(as_ref(x))

    eval_node(g, [1, 2])
    assert seen == [1, 2]


@pytest.mark.parametrize("element, value", [(TSS[int], {1}), (TSD[str, TS[int]], {"b": 1})])
def test_object_input_refuses_a_reference_to_another_shape(element, value):
    @graph
    def g(d: TSD[str, element]) -> TS[str]:
        return show(d["a"])

    with pytest.raises(IncorrectTypeBinding, match=r"show: 'x' expects TS\[object\]"):
        eval_node(g, [{"a": value}])


def test_object_member_of_a_union_follows_a_reference():
    @compute_node
    def n(x: TSS[int] | TS[object]) -> TS[str]:
        return repr(x.value)

    @graph
    def g(d: TSD[str, TS[float]]) -> TS[str]:
        return n(d["a"])

    assert eval_node(g, [{"a": 1.5}, {"a": 2.5}]) == ["1.5", "2.5"]
