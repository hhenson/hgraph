"""A window input is compared by its element type, not by its size (#2477)."""
from dataclasses import dataclass

import pytest

from hgraph import (CompoundScalar, IncorrectTypeBinding, REF, TIME_SERIES_TYPE,
                    TS, TSD, TSW, WINDOW_SIZE, WINDOW_SIZE_MIN, WindowSize,
                    WiringError, compute_node, graph, map_, to_window)
from hgraph.test import eval_node


@dataclass(frozen=True)
class WindowBase(CompoundScalar):
    a: int


@dataclass(frozen=True)
class WindowDerived(WindowBase):
    b: int


class Payload:
    """A class hgraph knows nothing of."""


@compute_node
def as_reference(x: REF[TIME_SERIES_TYPE]) -> REF[TIME_SERIES_TYPE]:
    return x.value


def _reader(element):
    @compute_node
    def read(x: TSW[element, WindowSize[3], WindowSize[2]]) -> TS[str]:
        return repr([v.item() if hasattr(v, "item") else v for v in x.value])

    return read


def _graph_reader(element):
    read = _reader(element)

    @graph
    def inner(x: TSW[element, WindowSize[3], WindowSize[2]]) -> TS[str]:
        return read(x)

    return inner


def _run(target, supplied, values, *, size=3, minimum=1, by_reference=False):
    @graph
    def g(x: TS[supplied]) -> TS[str]:
        window = to_window(x, size, minimum)
        return target(as_reference(window) if by_reference else window)

    return eval_node(g, values)


REFUSED = [
    (int, float, 1.5),
    (float, int, 1),
    (int, bool, True),
    (int, object, 1),
    (WindowDerived, WindowBase, WindowBase(1)),
]


@pytest.mark.parametrize("by_reference", [False, True], ids=["direct", "reference"])
@pytest.mark.parametrize("target", [_reader, _graph_reader], ids=["node", "graph"])
@pytest.mark.parametrize("declared, supplied, value", REFUSED, ids=str)
def test_window_of_another_element_type_is_refused(declared, supplied, value, target, by_reference):
    with pytest.raises(IncorrectTypeBinding, match="'x' expects TSW"):
        _run(target(declared), supplied, [value], by_reference=by_reference)


@pytest.mark.parametrize("target", [_reader, _graph_reader], ids=["node", "graph"])
def test_window_of_a_python_class_refuses_a_reference_to_another_type(target):
    # As for a ``TS`` of such a class, only a direct source is taken unchecked.
    with pytest.raises(IncorrectTypeBinding, match="'x' expects TSW"):
        _run(target(Payload), int, [1], by_reference=True)


@pytest.mark.parametrize("by_reference", [False, True], ids=["direct", "reference"])
@pytest.mark.parametrize("declared, supplied, values, expected", [
    (int, int, [1, 2], ["[1]", "[1, 2]"]),
    (object, int, [1, 2], ["[1]", "[1, 2]"]),
    (tuple[int, ...], tuple[int, int], [(1, 2)], ["[(1, 2)]"]),
    (WindowBase, WindowDerived, [WindowDerived(1, 2)], ["[WindowDerived(a=1, b=2)]"]),
], ids=str)
def test_window_whose_element_is_accepted_ticks(declared, supplied, values, expected, by_reference):
    assert _run(_reader(declared), supplied, values, by_reference=by_reference) == expected


@pytest.mark.parametrize("by_reference", [False, True], ids=["direct", "reference"])
@pytest.mark.parametrize("size, minimum", [(3, 1), (3, 3), (5, 1)])
def test_window_size_is_the_producers(size, minimum, by_reference):
    @compute_node
    def read(x: TSW[int, WindowSize[3], WindowSize[2]]) -> TS[str]:
        return f"{len(x.value)},{x.all_valid}"

    ticks = range(1, 6)
    assert _run(read, int, list(ticks), size=size, minimum=minimum,
                by_reference=by_reference) == [
        f"{min(n, size)},{n >= minimum}" for n in ticks]


def test_window_from_a_mapped_dictionary_is_checked_by_its_element():
    def windows(element, target):
        @graph
        def g(d: TSD[str, TS[element]]) -> TS[str]:
            return target(map_(lambda v: to_window(v, 3, 1), d)["a"])

        return g

    assert eval_node(windows(int, _reader(int)), [{"a": 1}, {"a": 2}]) == ["[1]", "[1, 2]"]
    with pytest.raises(IncorrectTypeBinding, match="'x' expects TSW"):
        eval_node(windows(float, _reader(int)), [{"a": 1.5}])


def test_union_member_window_is_checked_by_its_element():
    @compute_node
    def read(x: TSW[int, WindowSize[3], WindowSize[2]] | TS[int]) -> TS[str]:
        return repr(x.value)

    with pytest.raises(IncorrectTypeBinding, match="expects one of"):
        _run(read, float, [1.5])


def test_union_member_reference_to_a_window_stays_a_reference():
    @compute_node
    def read(x: REF[TSW[int, WINDOW_SIZE, WINDOW_SIZE_MIN]] | TS[str]) -> TS[bool]:
        return x.value.is_valid

    @graph
    def g(x: TS[int]) -> TS[bool]:
        return read(as_reference(to_window(x, 3, 1)))

    @graph
    def other(x: TS[float]) -> TS[bool]:
        return read(as_reference(to_window(x, 3, 1)))

    assert eval_node(g, [1]) == [True]
    with pytest.raises(IncorrectTypeBinding, match="expects one of"):
        eval_node(other, [1.5])


def test_graph_result_window_is_checked_by_its_element():
    @graph
    def wrong(x: TS[float]) -> TSW[int, WindowSize[3], WindowSize[1]]:
        return to_window(x, 3, 1)

    @graph
    def g(x: TS[float]) -> TS[str]:
        return _reader(float)(wrong(x))

    with pytest.raises(WiringError, match="declares its output as"):
        eval_node(g, [1.5])
