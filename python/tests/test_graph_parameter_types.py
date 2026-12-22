"""A graph parameter is held to its declared type, as a node input is (#2472).

The body of a graph is wired, not run, so a port of the wrong type passed
straight through it, and only a node in the body that declared the type itself
noticed.
"""
from dataclasses import dataclass

import numpy as np
import pytest

from hgraph import (Array, CompoundScalar, IncorrectTypeBinding,
                    KEYABLE_SCALAR, REF, SCALAR, SIGNAL, SIZE, Size,
                    TIME_SERIES_TYPE, TS, TSB, TSD, TSL, TSS, TSW, TS_SCHEMA,
                    TimeSeriesSchema, WINDOW_SIZE, WINDOW_SIZE_MIN, WindowSize,
                    WiringError, component,
                    compute_node, const, graph, map_, switch_, to_window)
from hgraph.test import eval_node


@compute_node
def show(x: TIME_SERIES_TYPE) -> TS[str]:
    # The text of an array names its element type on some platforms only.
    return (str if isinstance(x.value, np.ndarray) else repr)(x.value)


@graph
def takes_int(x: TS[int]) -> TS[str]:
    return show(x)


@dataclass(frozen=True)
class ParameterBase(CompoundScalar):
    a: int


@dataclass(frozen=True)
class ParameterDerived(ParameterBase):
    b: int


class ValuePair(TimeSeriesSchema):
    left: TS[int]
    right: TS[int]


class SamePair(TimeSeriesSchema):
    left: TS[int]
    right: TS[int]


class ReferencePair(TimeSeriesSchema):
    left: REF[TS[int]]
    right: REF[TS[int]]


class FloatReferencePair(TimeSeriesSchema):
    left: REF[TS[float]]
    right: REF[TS[int]]


def _call(declared, supplied, value):
    @graph
    def inner(x: declared) -> TS[str]:
        return show(x)

    @graph
    def g(x: supplied) -> TS[str]:
        return inner(x)

    return eval_node(g, [value])


@pytest.mark.parametrize("declared, supplied, value", [
    (TS[int], TS[float], 1.5),
    (TS[float], TS[int], 1),
    (TS[int], TS[bool], True),
    (TS[int], TS[object], 1),
    (TS[int], TSS[int], {1}),
    (TS[int] | TS[str], TS[float], 1.5),
    (TS[ParameterDerived], TS[ParameterBase], ParameterBase(1)),
    (TSD[str, TS[int]], TSD[str, TS[float]], {"a": 1.5}),
    (TSL[TS[int], Size[2]], TSL[TS[int], Size[3]], (1, 2, 3)),
    (TSB[ValuePair], TSB[SamePair], {"left": 1, "right": 2}),
    (REF[TS[int]], TS[float], 1.5),
    (TS[SCALAR], TSS[int], {1}),
    (TS[tuple[object, int]], TS[tuple[str, str]], ("a", "b")),
    (TS[tuple[object, int]], TS[tuple[str, int, int]], ("a", 1, 2)),
    (TS[dict[KEYABLE_SCALAR, object]], TS[tuple[int, ...]], (1,)),
    (TS[Array[object, Size[2]]], TS[tuple[int, str, int]], (1, "a", 2)),
    (TS[Array[object, Size[2]]], TS[Array[int, Size[3]]], np.array([1, 2, 3])),
    (REF[TS[object]] | TSS[int], TSS[str], {"a"}),
], ids=str)
def test_graph_parameter_refuses_another_type(declared, supplied, value):
    with pytest.raises(IncorrectTypeBinding, match="inner: 'x' expects"):
        _call(declared, supplied, value)


@pytest.mark.parametrize("declared, supplied, value, expected", [
    (TS[object], TS[int], 1, "1"),
    (TS[int] | TS[str], TS[int], 1, "1"),
    (TS[tuple[int, ...]], TS[tuple[int, int]], (1, 2), "(1, 2)"),
    (TS[ParameterBase], TS[ParameterDerived], ParameterDerived(1, 2),
     "ParameterDerived(a=1, b=2)"),
    (REF[TS[int]], TS[int], 1, "1"),
    (TS[SCALAR], TS[int], 1, "1"),
    # ``object`` is any type at its own place only, at any depth.
    (TS[tuple[object, int]], TS[tuple[str, int]], ("a", 1), "('a', 1)"),
    (TS[tuple[KEYABLE_SCALAR, object]], TS[tuple[str, int]], ("a", 1), "('a', 1)"),
    (TS[dict[KEYABLE_SCALAR, object]], TS[dict[str, int]], {"a": 1}, "{'a': 1}"),
    (TS[dict[str, tuple[object, int]]], TS[dict[str, tuple[str, int]]],
     {"a": ("b", 1)}, "{'a': ('b', 1)}"),
    (TS[Array[object, Size[2]]], TS[Array[int, Size[2]]], np.array([1, 2]), "[1 2]"),
    # A bundle of any schema is open, but reads values, not references.
    (TSD[object, TSB[TS_SCHEMA]], TSD[str, TSB[ValuePair]],
     {"a": {"left": 1, "right": 2}}, "{'a': {'left': 1, 'right': 2}}"),
    # A ``REF`` in a union is held to the rule of a ``REF`` parameter.
    (REF[TS[object]] | TSS[int], TS[int], 1, "1"),
    (REF[TS[object]] | TSS[int], TSS[int], {1}, "{1}"),
], ids=str)
def test_graph_parameter_accepts_what_a_node_input_does(declared, supplied, value, expected):
    assert _call(declared, supplied, value) == [expected]


@pytest.mark.parametrize("declared", [
    TSW[object, WINDOW_SIZE, WINDOW_SIZE_MIN],
    TSW[int, WINDOW_SIZE, WINDOW_SIZE_MIN] | TS[str],
], ids=str)
def test_graph_parameter_takes_a_window_of_any_size(declared):
    @graph
    def inner(x: declared) -> TS[str]:
        return show(x)

    @graph
    def g(x: TS[int]) -> TS[str]:
        return inner(to_window(x, 3, 1))

    assert eval_node(g, [1]) == ["[1]"]


def test_a_union_with_a_window_refuses_a_window_of_another_type():
    @graph
    def inner(x: TSW[int, WINDOW_SIZE, WINDOW_SIZE_MIN] | TS[str]) -> TS[str]:
        return show(x)

    @graph
    def g(x: TS[float]) -> TS[str]:
        return inner(to_window(x, 3, 1))

    with pytest.raises(IncorrectTypeBinding, match="inner: 'x' expects one of"):
        eval_node(g, [1.5])


def test_graph_parameter_checks_a_source_that_travels_as_a_reference():
    @graph
    def refused(d: TSD[str, TS[float]]) -> TS[str]:
        return takes_int(d["a"])

    @graph
    def accepted(d: TSD[str, TS[int]]) -> TS[str]:
        return takes_int(d["a"])

    with pytest.raises(IncorrectTypeBinding, match=r"takes_int: 'x' expects TS\[int\]"):
        eval_node(refused, [{"a": 1.5}])
    assert eval_node(accepted, [{"a": 1}, {"a": 2}]) == ["1", "2"]


def test_type_variable_binds_across_graph_parameters():
    @graph
    def pair(x: TS[SCALAR], y: TS[SCALAR]) -> TS[str]:
        return show(y)

    @graph
    def refused(x: TS[int], y: TS[str]) -> TS[str]:
        return pair(x, y)

    @graph
    def accepted(d: TSD[str, TS[int]], y: TS[int]) -> TS[str]:
        return pair(d["a"], y)

    with pytest.raises(IncorrectTypeBinding, match="pair: 'y' expects"):
        eval_node(refused, [1], ["a"])
    assert eval_node(accepted, [{"a": 1}], [2]) == ["2"]


def test_variadic_graph_parameter_is_checked_as_one_list():
    @graph
    def variadic(*x: TSL[TS[int], SIZE]) -> TS[str]:
        return show(x)

    @graph
    def refused(x: TS[float]) -> TS[str]:
        return variadic(x, x)

    @graph
    def accepted(x: TS[int]) -> TS[str]:
        return variadic(x, x)

    with pytest.raises(IncorrectTypeBinding, match="variadic: 'x' expects"):
        eval_node(refused, [1.5])
    assert eval_node(accepted, [1]) == ["(1, 1)"]


def test_component_and_switch_branch_parameters_are_checked():
    @component
    def boundary(x: TS[int]) -> TS[str]:
        return show(x)

    @graph
    def through_component(x: TS[float]) -> TS[str]:
        return boundary(x)

    @graph
    def through_switch(k: TS[str], x: TS[float]) -> TS[str]:
        return switch_(k, {"a": takes_int}, x)

    with pytest.raises(IncorrectTypeBinding, match="boundary: 'x' expects"):
        eval_node(through_component, [1.5])
    with pytest.raises(WiringError, match="takes_int: 'x' expects"):
        eval_node(through_switch, ["a"], [1.5])


def test_signal_parameter_accepts_any_port():
    @graph
    def signalled(x: SIGNAL) -> TS[str]:
        return const("wired")

    @graph
    def g(x: TS[float]) -> TS[str]:
        return signalled(x)

    assert eval_node(g, [1.5]) == ["wired"]


@compute_node
def pair_node(x: TSB[ValuePair]) -> TS[str]:
    return f"{x.left.value},{x.right.value}"


@graph
def pair_graph(x: TSB[ValuePair]) -> TS[str]:
    return pair_node(x)


@graph
def pair_left(x: TSB[ValuePair]) -> TS[int]:
    return x.left


@compute_node
def make_pair(left: REF[TS[int]], right: REF[TS[int]]) -> TSB[ReferencePair]:
    return {"left": left.value, "right": right.value}


def test_bundle_of_references_from_a_mapped_dictionary_is_accepted():
    @graph
    def make(left: TS[int], right: TS[int]) -> TSB[ReferencePair]:
        return make_pair(left, right)

    @graph
    def g(left: TSD[str, TS[int]], right: TSD[str, TS[int]]) -> TS[str]:
        return pair_node(map_(make, left, right)["a"])

    @graph
    def field(left: TSD[str, TS[int]], right: TSD[str, TS[int]]) -> TS[int]:
        return pair_left(map_(make, left, right)["a"])

    ticks = [{"a": 1}, {"a": 2}], [{"a": 5}]
    assert eval_node(g, *ticks) == ["1,5", "2,5"]
    assert eval_node(field, *ticks) == [1, 2]


@pytest.mark.parametrize("target", [pair_node, pair_graph], ids=["node", "graph"])
def test_bundle_of_references_is_taken_for_the_bundle_of_their_values(target):
    @graph
    def accepted(d: TSD[str, TS[int]]) -> TS[str]:
        return target(TSB[ReferencePair].from_ts(left=d["a"], right=d["b"]))

    @graph
    def refused(d: TSD[str, TS[int]], e: TSD[str, TS[float]]) -> TS[str]:
        return target(TSB[FloatReferencePair].from_ts(left=e["a"], right=d["b"]))

    assert eval_node(accepted, [{"a": 1, "b": 2}, {"a": 3}]) == ["1,2", "3,2"]
    with pytest.raises(IncorrectTypeBinding, match="'x' expects"):
        eval_node(refused, [{"b": 2}], [{"a": 1.5}])


@compute_node
def pass_reference(x: REF[TIME_SERIES_TYPE]) -> REF[TIME_SERIES_TYPE]:
    return x.value


@pytest.mark.parametrize("by_reference", [False, True], ids=["direct", "reference"])
@pytest.mark.parametrize("declared, source, value, expected", [
    (REF[TS[object]], lambda x: x, 1, "1"),
    (REF[TS[SCALAR]], lambda x: x, 1, "1"),
    (REF[TSW[int, WindowSize[3], WindowSize[2]]], lambda x: to_window(x, 3, 1), 1, "[1]"),
], ids=["object", "variable", "window"])
def test_reference_parameter_of_a_graph_accepts_what_its_target_does(
        declared, source, value, expected, by_reference):
    @compute_node
    def read(x: TIME_SERIES_TYPE) -> TS[str]:
        return repr(x.value.tolist() if hasattr(x.value, "tolist") else x.value)

    @graph
    def inner(x: declared) -> TS[str]:
        return read(x)

    @graph
    def g(x: TS[int]) -> TS[str]:
        port = source(x)
        return inner(pass_reference(port) if by_reference else port)

    assert eval_node(g, [value]) == [expected]


@pytest.mark.parametrize("declared, supplied, value", [
    (REF[TS[object]], TSS[int], {1}),
    (TSD[str, REF[TS[int]]], TSD[str, TS[float]], {"a": 1.5}),
    (REF[TSB[ValuePair]], TSB[SamePair], {"left": 1, "right": 2}),
], ids=str)
def test_reference_parameter_of_a_graph_refuses_another_type(declared, supplied, value):
    with pytest.raises(IncorrectTypeBinding, match="inner: 'x' expects"):
        _call(declared, supplied, value)


def test_reference_parameter_binds_type_variables_across_a_graph():
    @graph
    def pair(x: REF[TS[SCALAR]], y: TS[SCALAR]) -> TS[str]:
        return show(y)

    @graph
    def g(x: TS[int], y: TS[str]) -> TS[str]:
        return pair(x, y)

    with pytest.raises(IncorrectTypeBinding, match="pair: 'y' expects"):
        eval_node(g, [1], ["a"])
