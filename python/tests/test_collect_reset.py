"""A ``reset`` on its own clears ``collect[TSD]`` (hgraph#2351)."""

from typing import Mapping, Tuple

from hgraph import REMOVE, TS, TSD, collect, graph
from hgraph.test import eval_node


def test_reset_alone_clears_a_paired_collect():
    @graph
    def g(k: TS[Tuple[str, ...]], v: TS[Tuple[int, ...]], reset: TS[bool]) -> TSD[str, TS[int]]:
        return collect[TSD](k, v, reset=reset)

    assert eval_node(g, [("a",), ("b",), None], [(1,), (2,), None], [None, None, True]) == [
        {"a": 1},
        {"b": 2},
        {"a": REMOVE, "b": REMOVE},
    ]


def test_reset_alone_clears_a_mapping_collect():
    @graph
    def g(m: TS[Mapping[str, int]], reset: TS[bool]) -> TSD[str, TS[int]]:
        return collect[TSD](m, reset=reset)

    assert eval_node(g, [{"a": 1}, None, {"b": 2}, {"c": 3}, None], [None, True, None, None, True]) == [
        {"a": 1},
        {"a": REMOVE},
        {"b": 2},
        {"c": 3},
        {"b": REMOVE, "c": REMOVE},
    ]
