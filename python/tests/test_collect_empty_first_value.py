"""An empty first value makes the output of ``collect`` a valid, empty TSS or TSD (hgraph#2439)."""

from typing import Mapping

import pytest

from hgraph import TS, TSD, TSS, collect, graph, len_
from hgraph.test import eval_node


@pytest.mark.parametrize(("source", "target", "empty", "value"), [
    (TS[frozenset[int]], TSS, frozenset(), frozenset({1})),
    (TS[tuple[int, ...]], TSS, (), (1,)),
    (TSS[int], TSS, set(), {1}),
    (TS[Mapping[str, int]], TSD, {}, {"a": 1}),
    (TSD[str, TS[int]], TSD, {}, {"a": 1}),
])
def test_collect_publishes_an_empty_first_value_once(source, target, empty, value):
    @graph
    def g(ts: source, reset: TS[bool]) -> TS[int]:
        return len_(collect[target](ts, reset=reset))

    # A reset before the first value publishes nothing.
    assert eval_node(g, [None, empty, empty, value], [True, None, True, None]) == [None, 0, None, 1]


def test_collect_publishes_an_empty_first_pair_once():
    @graph
    def g(keys: TS[tuple[str, ...]], values: TS[tuple[int, ...]], reset: TS[bool]) -> TS[int]:
        return len_(collect[TSD](keys, values, reset=reset))

    # One side alone is not a pair.
    assert eval_node(g, [(), None, None, ("a",)], [None, (), None, (1,)], [None, None, True, None]) == [
        None, 0, None, 1
    ]


def test_collect_publishes_an_empty_dictionary_when_every_first_key_is_excluded():
    @graph
    def g(ts: TSD[str, TS[int]], exclude: TSS[str]) -> TS[int]:
        return len_(collect[TSD](ts, exclude=exclude))

    assert eval_node(g, [None, {"a": 1}, {"b": 2}], [{"a"}, None, None]) == [None, 0, 1]
