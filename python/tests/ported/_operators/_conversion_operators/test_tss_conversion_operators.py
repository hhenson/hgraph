from dataclasses import dataclass
from typing import Mapping, Tuple, Set

import pytest

from hgraph import CompoundScalar, graph, TS, TSD, TSS, convert, Removed, collect, emit, combine, len_
from hgraph.test import eval_node




def test_convert_ts_to_tss():
    @graph
    def g(a: TS[int]) -> TSS[int]:
        return convert[TSS](a)

    assert eval_node(g, [1, 2, 3]) == [{1}, {2, Removed(1)}, {3, Removed(2)}]

    @graph
    def g(a: TS[int]) -> TSS[int]:
        return convert[TSS[int]](a)

    assert eval_node(g, [1, 2, 3]) == [{1}, {2, Removed(1)}, {3, Removed(2)}]


def test_convert_tuple_to_tss():
    @graph
    def g(a: TS[Tuple[int, ...]]) -> TSS[int]:
        return convert[TSS](a)

    assert eval_node(g, [None, (1,), (1, 2), (3,)]) == [None, {1}, {2}, {3, Removed(2), Removed(1)}]


def test_convert_derived_tuple_to_base_tss():
    @dataclass(frozen=True)
    class Instrument(CompoundScalar, namespace="tests.convert_tuple_to_tss", abstract=True):
        symbol: str

    @dataclass(frozen=True)
    class Future(Instrument):
        expiry: int

    @graph
    def g(a: TS[Tuple[Future, ...]]) -> TSS[Instrument]:
        return convert[TSS[Instrument]](a)

    first = Future(symbol="A", expiry=1)
    second = Future(symbol="B", expiry=2)
    assert eval_node(g, [(first,), (second,)]) == [
        {first},
        {second, Removed(first)},
    ]


def test_convert_set_to_tss():
    @graph
    def g(a: TS[Set[int]]) -> TSS[int]:
        return convert[TSS](a)

    assert eval_node(g, [None, {1}, {1, 2}, {3}]) == [None, {1}, {2}, {3, Removed(2), Removed(1)}]


def test_combine_tsl():
    @graph
    def g(a: TS[int], b: TS[int]) -> TSS[int]:
        return combine[TSS](a, b)

    assert eval_node(g, [None, 1, None], [None, None, 2, 1]) == [None, {1}, {2}, {Removed(2)}]


def test_collect_tss_from_ts():
    @graph
    def g(a: TS[int], b: TS[bool]) -> TSS[int]:
        return collect[TSS](a, reset=b)

    assert eval_node(g, [1, 2, 3], [None, None, True]) == [{1}, {2}, {3, Removed(2), Removed(1)}]


def test_collect_tss_from_tuples():
    @graph
    def g(a: TS[Tuple[int, ...]], b: TS[bool]) -> TSS[int]:
        return collect[TSS](a, reset=b)

    assert eval_node(g, [(1,), (2,), (3, 4)], [None, None, True]) == [
        {1},
        {2},
        {3, 4, Removed(2), Removed(1)},
    ]


def test_collect_tss_from_sets():
    @graph
    def g(a: TS[Set[int]], b: TS[bool]) -> TSS[int]:
        return collect[TSS](a, reset=b)

    assert eval_node(
        g,
        [
            {
                1,
            },
            {
                2,
            },
            {3, 4},
        ],
        [None, None, True],
        #__trace_wiring__=True,
    ) == [{1}, {2}, {3, 4, Removed(2), Removed(1)}]


def test_collect_tss_from_tss():
    @graph
    def g(a: TSS[int], b: TS[bool]) -> TSS[int]:
        return collect[TSS](a, reset=b)

    assert eval_node(
        g,
        [
            {
                1,
            },
            {
                2,
            },
            {3, 4},
        ],
        [None, None, True],
        #__trace_wiring__=True,
    ) == [{1}, {2}, {3, 4, Removed(2), Removed(1)}]


def test_emit_tss():
    @graph
    def g(m: TSS[int]) -> TS[int]:
        return emit(m)

    assert eval_node(g, [{1, 2, 3}, None, {4}]) == [1, 2, 3, 4]

    @graph
    def typed(m: TSS[int]) -> TS[int]:
        return emit[TS[int]](m)

    assert eval_node(typed, [{1, 2, 3}, None, {4}]) == [1, 2, 3, 4]


@pytest.mark.parametrize(("source", "target", "empty", "value"), [
    (TS[frozenset[int]], TSS[int], frozenset(), frozenset({1})),
    (TS[tuple[int, ...]], TSS[int], (), (1,)),
    (TS[Mapping[str, int]], TSD[str, TS[int]], {}, {"a": 1}),
    (TS[tuple[int, ...]], TSD[int, TS[int]], (), (1,)),
])
def test_convert_empty_first_value_is_an_empty_collection(source, target, empty, value):
    @graph
    def g(ts: source) -> TS[int]:
        return len_(convert[target](ts))

    assert eval_node(g, [empty, empty, value]) == [0, None, 1]


def test_convert_empty_first_pair_is_an_empty_dictionary():
    @graph
    def g(keys: TS[tuple[str, ...]], values: TS[tuple[int, ...]]) -> TS[int]:
        return len_(convert[TSD[str, TS[int]]](keys, values))

    assert eval_node(g, [(), None, ("a",)], [(), None, (1,)]) == [0, None, 1]
    assert eval_node(g, [("a",), None], [None, (1,)]) == [None, 1]
