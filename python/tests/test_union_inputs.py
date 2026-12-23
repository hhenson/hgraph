"""A union input such as ``TS[int] | TS[str]`` is a time-series input (#2401).

It is validated, lifted and dereferenced like every other input, so a source
that travels as a reference delivers its values and not the reference.
"""
from dataclasses import dataclass
from typing import Optional, Union

import pytest

from hgraph import (AUTO_RESOLVE, SCALAR, CompoundScalar, IncorrectTypeBinding, KEYABLE_SCALAR, REF,
                    TIME_SERIES_TYPE, TS, TSD, TSS, TSW, WindowSize,
                    compute_node, const, graph, map_, operator, sink_node, switch_,
                    to_window)
from hgraph.test import eval_node


@compute_node
def show(x: TS[int] | TS[str]) -> TS[str]:
    return f"{type(x.value).__name__}:{x.value}"


@dataclass(frozen=True)
class UnionBase(CompoundScalar):
    a: int


@dataclass(frozen=True)
class UnionDerived(UnionBase):
    b: int


def test_union_input_follows_a_dictionary_element():
    @graph
    def g(d: TSD[str, TS[int]]) -> TS[str]:
        return show(d["a"])

    assert eval_node(g, [{"a": 1}, {"a": 2}]) == ["int:1", "int:2"]


def test_union_input_follows_a_pass_through_switch_branch():
    @graph
    def g(k: TS[str], x: TS[int]) -> TS[str]:
        return show(switch_(k, {"a": lambda v: v}, x))

    assert eval_node(g, ["a"], [1, 2, 3]) == ["int:1", "int:2", "int:3"]


def test_union_input_follows_an_explicit_reference_output():
    @compute_node
    def as_ref(x: REF[TS[str]]) -> REF[TS[str]]:
        return x.value

    @graph
    def g(x: TS[str]) -> TS[str]:
        return show(as_ref(x))

    assert eval_node(g, ["p", "q"]) == ["str:p", "str:q"]


def test_union_input_of_a_sink_node_and_a_keyword_only_input():
    seen = []

    @sink_node
    def record(*, x: Union[TS[int], TS[str]]):
        seen.append(x.value)

    @graph
    def g(d: TSD[str, TS[int]]):
        record(x=d["a"])

    eval_node(g, [{"a": 1}, {"a": 2}])
    assert seen == [1, 2]


@pytest.mark.parametrize("annotation", [
    Optional[TS[int]], TS[int] | TS[str] | None, TS[int] | int])
def test_union_with_a_member_that_is_no_time_series_follows_a_reference(annotation):
    @compute_node
    def n(t: TS[bool], x: annotation = None) -> TS[str]:
        return "absent" if x is None else str(x.value)

    @graph
    def wired(t: TS[bool], d: TSD[str, TS[int]]) -> TS[str]:
        return n(t, d["a"])

    @graph
    def unwired(t: TS[bool]) -> TS[str]:
        return n(t)

    assert eval_node(wired, [True], [{"a": 1}, {"a": 2}]) == ["1", "2"]
    assert eval_node(unwired, [True]) == ["absent"]


def test_union_of_references_observes_the_reference():
    @compute_node
    def n(x: REF[TS[int]] | REF[TS[str]]) -> TS[bool]:
        return x.value.is_valid

    @graph
    def g(d: TSD[str, TS[int]]) -> TS[bool]:
        return n(d["a"])

    # One designation, whatever its target ticks.
    assert eval_node(g, [{"a": 1}, {"a": 2}]) == [True, None]


def test_union_input_accepts_a_subclass_port():
    @compute_node
    def n(x: TS[int] | TS[UnionBase]) -> TS[str]:
        return type(x.value).__name__

    @graph
    def g(x: TS[UnionDerived]) -> TS[str]:
        return n(x)

    @graph
    def by_reference(d: TSD[str, TS[UnionDerived]]) -> TS[str]:
        return n(d["a"])

    assert eval_node(g, [UnionDerived(1, 2), UnionDerived(2, 3)]) == ["UnionDerived"] * 2
    assert eval_node(by_reference, [{"a": UnionDerived(1, 2)}, {"a": UnionDerived(2, 3)}]) == \
        ["UnionDerived"] * 2


def test_union_input_refuses_a_port_no_member_accepts():
    @graph
    def g(x: TS[float]) -> TS[str]:
        return show(x)

    with pytest.raises(IncorrectTypeBinding, match=r"show: 'x' expects one of .*TS\[float\]"):
        eval_node(g, [1.5])


def test_union_input_lifts_a_plain_value():
    @graph
    def g() -> TS[str]:
        return show(3)

    @graph
    def refused() -> TS[str]:
        return show(1.5)

    assert eval_node(g) == ["int:3"]
    with pytest.raises(IncorrectTypeBinding, match="show: 'x' expects one of"):
        eval_node(refused)


def test_policies_and_stop_name_a_union_input():
    stopped = []

    @compute_node(valid=("x",))
    def n(x: TS[int] | TS[str], y: TS[int]) -> TS[str]:
        return f"{x.value}"

    @n.stop
    def n_stop(x: TS[int] | TS[str]):
        stopped.append(x.value)

    @graph
    def g(x: TS[int], y: TS[int]) -> TS[str]:
        return n(x, y)

    assert eval_node(g, [1, 2], [None, None]) == ["1", "2"]
    assert stopped == [2]
    assert show.signature.time_series_args == {"x"}


def test_generic_member_binds_the_output():
    @compute_node
    def keys(x: TSD[KEYABLE_SCALAR, TS[int]] | TSS[KEYABLE_SCALAR]) -> TSS[KEYABLE_SCALAR]:
        return set(x.value)

    @graph
    def g(d: TSD[str, TSS[int]]) -> TSS[int]:
        return keys(d["a"])

    assert eval_node(g, [{"a": {1}}, {"a": {2}}]) == [{1}, {2}]


def test_a_refused_member_leaves_no_type_variable_bound():
    # The first member binds KEYABLE_SCALAR to str before its value fails.
    @compute_node
    def first(x: TSD[KEYABLE_SCALAR, TS[int]] | TSD[str, TS[KEYABLE_SCALAR]]) -> TS[KEYABLE_SCALAR]:
        return next(iter(x.values())).value

    @graph
    def g(x: TSD[str, TS[float]]) -> TS[float]:
        return first(x)

    assert eval_node(g, [{"a": 1.5}]) == [1.5]


def test_window_member_is_chosen_by_element_type():
    from hgraph._wiring._node import _union_member_shape
    import _hgraph

    ints = TSW[int, WindowSize[3], WindowSize[2]]
    floats = TSW[float, WindowSize[3], WindowSize[2]]
    port = TSW[float, WindowSize[3], WindowSize[1]].handle
    assert _union_member_shape((ints, floats), port, _hgraph.ResolutionScope()) == floats.handle

    @compute_node
    def n(x: ints | floats) -> TS[float]:
        return float(sum(x.value))

    @graph
    def g(x: TS[float]) -> TS[float]:
        return n(to_window(x, 3, 1))

    assert eval_node(g, [1.0, 2.0]) == [1.0, 3.0]


def test_union_input_through_overload_map_and_graph_parameters():
    @operator
    def describe(x: TIME_SERIES_TYPE) -> TS[str]: ...

    @compute_node(overloads=describe)
    def describe_union(x: TS[int] | TS[str]) -> TS[str]:
        return str(x.value)

    @graph
    def overload(d: TSD[str, TS[int]]) -> TS[str]:
        return describe(d["a"])

    @graph
    def mapped(d: TSD[str, TS[int]]) -> TSD[str, TS[str]]:
        return map_(show, d)

    @graph
    def inner(x: TS[int] | TS[str]) -> TS[str]:
        return show(x)

    @graph
    def nested(d: TSD[str, TS[int]]) -> TS[str]:
        return inner(d["a"])

    ticks = [{"a": 1}, {"a": 2}]
    assert eval_node(overload, ticks) == ["1", "2"]
    assert eval_node(mapped, ticks) == [{"a": "int:1"}, {"a": "int:2"}]
    assert eval_node(nested, ticks) == ["int:1", "int:2"]


def test_scalar_union_stays_a_scalar_parameter():
    @compute_node
    def n(t: TS[int], y: int | str = 3) -> TS[str]:
        return f"{t.value}{y}"

    @graph
    def g(t: TS[int]) -> TS[str]:
        return n(t, "z")

    assert eval_node(g, [1]) == ["1z"]


@pytest.mark.parametrize("given, value", [(TS[int], 1), (TSS[int], {1})])
def test_auto_resolve_reads_the_union_member_a_graph_input_takes(given, value):
    """The type argument comes from the member that matched (#2502)."""
    @graph
    def name(x: TS[SCALAR] | TSS[SCALAR], tp: type[SCALAR] = AUTO_RESOLVE) -> TS[str]:
        return const(tp.__name__)

    @graph
    def direct(x: given) -> TS[str]:
        return name(x)

    @graph
    def by_reference(d: TSD[str, given]) -> TS[str]:
        return name(d["a"])

    assert eval_node(direct, [value]) == ["int"]
    assert eval_node(by_reference, [{"a": value}]) == ["int"]


def test_auto_resolve_reads_a_reference_member_of_a_graph_union():
    @graph
    def name(x: REF[TS[SCALAR]] | TSS[SCALAR], tp: type[SCALAR] = AUTO_RESOLVE) -> TS[str]:
        return const(tp.__name__)

    @graph
    def g(x: TS[int]) -> TS[str]:
        return name(x)

    assert eval_node(g, [1]) == ["int"]


def test_auto_resolve_binds_a_variable_beside_an_object():
    """``object`` takes the ``str``, and ``K`` is still found (#2502)."""
    @graph
    def name(x: TS[tuple[object, SCALAR]], tp: type[SCALAR] = AUTO_RESOLVE) -> TS[str]:
        return const(tp.__name__)

    @graph
    def g(x: TS[tuple[str, int]]) -> TS[str]:
        return name(x)

    assert eval_node(g, [("a", 1)]) == ["int"]


def test_auto_resolve_does_not_accept_a_port_no_union_member_takes():
    @graph
    def name(x: TS[SCALAR] | TSS[SCALAR], tp: type[SCALAR] = AUTO_RESOLVE) -> TS[str]:
        return const(tp.__name__)

    @graph
    def g(x: TSD[str, TS[int]]) -> TS[str]:
        return name(x)

    with pytest.raises(Exception, match="could not resolve 'tp'|expects one of"):
        eval_node(g, [{"a": 1}])
