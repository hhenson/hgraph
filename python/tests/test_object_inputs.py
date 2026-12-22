"""An input declared with ``object`` accepts any type there, by value or by
reference (#2471), and below the outer type or on a mapped node too (#2476).

``tsd[key]`` and a pass-through ``switch_`` branch travel as references. That
is how the value arrives, not what it is, so the payload widens as it does for
a direct source.
"""
from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
import pytest

from hgraph import (Array, CompoundScalar, IncorrectTypeBinding, K, REF, REMOVE, Removed,
                    SCALAR, SIZE, Size, TIME_SERIES_TYPE, TS, TSB, TSD, TSL, TSS,
                    TSW, TimeSeriesSchema, WindowSize, WiringError,
                    compute_node, graph, map_, mesh_, sink_node, switch_,
                    to_window)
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


# --- object below the outer type (#2476) ---------------------------------

def _plain(value):
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    return value


def _reader(declared):
    @compute_node
    def read(x: declared) -> TS[str]:
        value = x.value
        return repr(value.tolist() if hasattr(value, "tolist") else _plain(value))

    return read


def _direct(declared, supplied):
    read = _reader(declared)

    @graph
    def g(x: supplied) -> TS[str]:
        return read(x)

    return g, lambda value: value


def _by_reference(declared, supplied):
    read = _reader(declared)

    @compute_node
    def as_ref(x: REF[supplied]) -> REF[supplied]:
        return x.value

    @graph
    def g(x: supplied) -> TS[str]:
        return read(as_ref(x))

    return g, lambda value: value


def _graph_parameter(declared, supplied):
    read = _reader(declared)

    @graph
    def inner(x: declared) -> TS[str]:
        return read(x)

    @graph
    def g(x: supplied) -> TS[str]:
        return inner(x)

    return g, lambda value: value


def _graph_parameter_only(declared, supplied):
    read = _reader(TIME_SERIES_TYPE)

    @graph
    def inner(x: declared) -> TS[str]:
        return read(x)

    @graph
    def g(x: supplied) -> TS[str]:
        return inner(x)

    return g, lambda value: value


def _graph_output(declared, supplied):
    read = _reader(declared)

    @graph
    def inner(x: supplied) -> declared:
        return x

    @graph
    def g(x: supplied) -> TS[str]:
        return read(inner(x))

    return g, lambda value: value


def _mapped(declared, supplied):
    read = _reader(declared)

    @graph
    def g(x: TSD[str, supplied]) -> TSD[str, TS[str]]:
        return map_(read, x)

    return g, lambda value: {"k": value}


def _mapped_graph(declared, supplied):
    read = _reader(declared)

    @graph
    def body(x: declared) -> TS[str]:
        return read(x)

    @graph
    def g(x: TSD[str, supplied]) -> TSD[str, TS[str]]:
        return map_(body, x)

    return g, lambda value: {"k": value}


ROUTES = [_direct, _by_reference, _graph_parameter, _graph_output, _mapped, _mapped_graph]

ACCEPTED = [
    (TSD[str, TS[object]], TSD[str, TS[int]], {"a": 1}, "{'a': 1}"),
    (TSD[str, TSD[str, TS[object]]], TSD[str, TSD[str, TS[int]]], {"a": {"z": 1}},
     "{'a': {'z': 1}}"),
    (TSD[object, TS[int]], TSD[str, TS[int]], {"a": 1}, "{'a': 1}"),
    (TSD[K, TS[object]], TSD[str, TS[int]], {"a": 1}, "{'a': 1}"),
    (TSL[TS[object], Size[2]], TSL[TS[int], Size[2]], {0: 1}, "(1, None)"),
    (TSL[TS[object], SIZE], TSL[TS[int], Size[2]], {0: 1}, "(1, None)"),
    (TS[tuple[object, ...]], TS[tuple[int, ...]], (1, 2), "(1, 2)"),
    (TS[tuple[object, ...]], TS[tuple[int, str]], (1, "a"), "(1, 'a')"),
    (TS[Mapping[str, object]], TS[Mapping[str, int]], {"a": 1}, "{'a': 1}"),
    (TS[Mapping[K, object]], TS[Mapping[str, int]], {"a": 1}, "{'a': 1}"),
    (TS[tuple[object, int]], TS[tuple[str, int]], ("a", 1), "('a', 1)"),
    (TS[tuple[K, object]], TS[tuple[str, int]], ("a", 1), "('a', 1)"),
    (TSD[K, TS[tuple[object, int]]], TSD[str, TS[tuple[str, int]]], {"a": ("b", 1)},
     "{'a': ('b', 1)}"),
]

REFUSED = [
    (TSD[str, TS[object]], TSD[int, TS[int]], {1: 1}),
    (TSD[str, TS[object]], TSD[str, TSS[int]], {"a": {1}}),
    (TSD[K, TS[object]], TSD[str, TSS[int]], {"a": {1}}),
    (TSD[str, TS[int]], TSD[str, TS[object]], {"a": 1}),
    (TSL[TS[object], Size[2]], TSL[TS[int], Size[3]], {0: 1}),
    (TS[tuple[int, ...]], TS[tuple[str, ...]], ("a",)),
    (TS[tuple[object, int]], TS[tuple[str, str]], ("a", "b")),
]


@pytest.mark.parametrize("route", ROUTES, ids=lambda route: route.__name__[1:])
@pytest.mark.parametrize("declared, supplied, value, expected", ACCEPTED, ids=str)
def test_object_accepts_any_type_at_any_depth(route, declared, supplied, value, expected):
    g, ticked = route(declared, supplied)
    assert eval_node(g, [ticked(value)]) == [ticked(expected)]


@pytest.mark.parametrize("route", ROUTES, ids=lambda route: route.__name__[1:])
@pytest.mark.parametrize("declared, supplied, value", REFUSED, ids=str)
def test_object_below_the_outer_type_keeps_the_rest_of_the_declaration(
        route, declared, supplied, value):
    g, ticked = route(declared, supplied)
    with pytest.raises(WiringError):
        eval_node(g, [ticked(value)])


@pytest.mark.parametrize("route", ROUTES, ids=lambda route: route.__name__[1:])
@pytest.mark.parametrize("supplied, value", [
    (TS[Array[int, Size[2]]], np.array([1, 2])),
    (TSD[str, TS[Array[int, Size[2]]]], {"a": np.array([1, 2])}),
], ids=str)
def test_a_tuple_of_objects_is_not_an_array(route, supplied, value):
    # The two share a value kind, but a tuple input reads tuples.
    declared = TS[tuple[object, ...]]
    if value.__class__ is dict:
        declared = TSD[K, declared]
    g, ticked = route(declared, supplied)
    with pytest.raises(WiringError):
        eval_node(g, [ticked(value)])


def test_set_of_objects_takes_a_set_of_integers():
    @compute_node
    def read(x: TSS[object]) -> TS[str]:
        return f"{sorted(x.value)},{sorted(x.added())},{sorted(x.removed())}"

    @graph
    def g(x: TSS[int]) -> TS[str]:
        return read(x)

    assert eval_node(g, [{1}, {2, Removed(1)}]) == ["[1],[1],[]", "[2],[2],[1]"]


@pytest.mark.parametrize("declared, supplied, value", [
    (REF[TS[object]], TS[int], 1),
    (TSD[str, REF[TS[object]]], TSD[str, TS[int]], {"a": 1}),
    (TSD[object, REF[TS[int]]], TSD[str, TS[int]], {"a": 1}),
    (TSD[object, TSD[K, REF[TS[int]]]], TSD[str, TSD[str, TS[int]]], {"a": {"b": 1}}),
], ids=str)
@pytest.mark.parametrize("route", [_direct, _mapped], ids=lambda route: route.__name__[1:])
def test_an_input_that_observes_references_is_not_widened(route, declared, supplied, value):
    # An output cannot bind a reference to another type than its own, so
    # accepting one here would only fail once the graph runs.
    g, ticked = route(declared, supplied)
    with pytest.raises(WiringError):
        eval_node(g, [ticked(value)])


@pytest.mark.parametrize("declared", [
    REF[TSD[str, TS[object]]], TSD[str, REF[TS[object]]], TSD[K, REF[TS[object]]],
], ids=str)
def test_graph_parameter_passes_references_to_objects_on(declared):
    # A graph hands nothing on under its declared type but to a node, which is
    # held to its own declaration.
    g, _ = _graph_parameter_only(declared, TSD[str, TS[int]])
    assert eval_node(g, [{"a": 1}]) == ["{'a': 1}"]


def test_dictionary_of_objects_reports_removed_keys():
    @compute_node
    def read(x: TSD[str, TS[object]]) -> TS[str]:
        return f"{sorted(x.keys())},{sorted(x.removed_keys())}"

    @graph
    def g(x: TSD[str, TS[int]]) -> TS[str]:
        return read(x)

    assert eval_node(g, [{"a": 1, "b": 1}, {"a": REMOVE}]) == ["['a', 'b'],[]", "['b'],['a']"]


def test_every_object_of_a_node_resolves_on_its_own():
    @compute_node
    def read(x: TSD[str, TS[object]], y: TS[SCALAR], z: TSD[K, TS[object]]) -> TS[str]:
        return repr((_plain(x.value), y.value, _plain(z.value)))

    @graph
    def g(x: TSD[str, TS[int]], y: TS[str], z: TSD[int, TS[float]]) -> TS[str]:
        return read(x, y, z)

    assert eval_node(g, [{"a": 1}], ["s"], [{1: 1.5}]) == ["({'a': 1}, 's', {1: 1.5})"]


def test_type_variable_beside_an_object_still_binds_across_inputs():
    @compute_node
    def read(x: TSD[K, TS[object]], y: TS[K]) -> TS[str]:
        return repr(y.value)

    @graph
    def g(x: TSD[str, TS[int]], y: TS[int]) -> TS[str]:
        return read(x, y)

    with pytest.raises(IncorrectTypeBinding, match="read: 'y' expects"):
        eval_node(g, [{"a": 1}], [1])


def test_mapped_objects_of_different_types_with_key_and_broadcast():
    @compute_node
    def read(key: TS[object], x: TS[object], y: TS[object], z: TS[object]) -> TS[str]:
        return repr((key.value, x.value, y.value, z.value))

    @graph
    def g(x: TSD[str, TS[int]], y: TSD[str, TS[str]], z: TS[float]) -> TSD[str, TS[str]]:
        return map_(read, x, y, z)

    assert eval_node(g, [{"a": 1}], [{"a": "s"}], [1.5]) == [{"a": "('a', 1, 's', 1.5)"}]


def test_mapped_object_result_and_other_native_callers():
    @compute_node
    def same(x: TS[object]) -> TS[object]:
        return x.value

    @graph
    def mapped(x: TSD[str, TS[int]]) -> TSD[str, TS[object]]:
        return map_(same, x)

    @graph
    def meshed(x: TSD[str, TS[int]]) -> TSD[str, TS[str]]:
        return mesh_(show, x)

    @graph
    def switched(key: TS[str], x: TSD[str, TS[int]]) -> TS[str]:
        return switch_(key, {"a": _reader(TSD[str, TS[object]])}, x)

    assert eval_node(mapped, [{"a": 1}]) == [{"a": 1}]
    assert eval_node(meshed, [{"a": 1}]) == [{"a": "1"}]
    assert eval_node(switched, ["a"], [{"a": 1}]) == ["{'a': 1}"]


def test_windows_inside_a_dictionary_take_the_sizes_of_their_producer():
    read = _reader(TSW[int, WindowSize[3], WindowSize[2]])

    def windows(element):
        @graph
        def g(x: TSD[str, TS[element]]) -> TSD[str, TS[str]]:
            return map_(read, map_(lambda v: to_window(v, 3, 1), x))

        return g

    assert eval_node(windows(int), [{"a": 1}]) == [{"a": "[1]"}]
    with pytest.raises(WiringError):
        eval_node(windows(float), [{"a": 1.5}])


class Payload:
    pass


class SpecialPayload(Payload):
    pass


def _through_a_reference(declared, element, value):
    @compute_node
    def read(x: declared) -> TS[str]:
        return type(x.value).__name__

    @graph
    def g(d: TSD[str, element]) -> TS[str]:
        return read(d["a"])

    return eval_node(g, [{"a": value}])


@pytest.mark.parametrize("element, value", [
    (TS[Payload], Payload()),
    (TS[SpecialPayload], SpecialPayload()),
    (TS[object], Payload()),
], ids=str)
def test_a_python_class_takes_its_own_values_through_a_reference(element, value):
    assert _through_a_reference(TS[Payload], element, value) == [type(value).__name__]


def test_a_python_class_refuses_another_type_through_a_reference():
    with pytest.raises(IncorrectTypeBinding, match=r"read: 'x' expects TS\[Payload\]"):
        _through_a_reference(TS[Payload], TS[int], 1)


class NamedPair(TimeSeriesSchema):
    left: TS[int]
    right: TS[int]


class OtherPair(TimeSeriesSchema):
    left: TS[int]
    right: TS[int]


def test_a_named_bundle_keeps_its_name_through_a_reference():
    value = {"left": 1, "right": 2}
    assert _through_a_reference(TSB[NamedPair], TSB[NamedPair], value) == ["dict"]
    with pytest.raises(IncorrectTypeBinding, match="read: 'x' expects TSB"):
        _through_a_reference(TSB[NamedPair], TSB[OtherPair], value)
