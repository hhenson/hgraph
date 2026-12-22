"""``collect[TSD]`` and ``rekey`` copy whole entries (hgraph#2369)."""

import pytest

from hgraph import TS, TSD, collect, filter_, graph, map_, rekey
from hgraph.test import eval_node


@graph
def _positive(value: TS[int]) -> TS[int]:
    return filter_(value > 0, value)


@graph
def _inner(entry: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
    return map_(_positive, entry)


def _copy(entries, keys, operator):
    return collect[TSD](entries) if operator == "collect" else rekey(entries, keys)


@pytest.mark.parametrize("operator, key", [("collect", "x"), ("rekey", "y")])
def test_nested_dictionary_with_an_unset_key(operator, key):
    @graph
    def g(ts: TSD[str, TSD[int, TS[int]]], keys: TSD[str, TS[str]]) -> TSD[str, TSD[int, TS[int]]]:
        # The nested map_ holds key 8 before its child has published.
        return _copy(map_(_inner, ts), keys, operator)

    assert eval_node(g, [{"x": {7: 1}}, {"x": {7: 2, 8: -1}}, {"x": {7: 3, 8: 5}}], [{"x": "y"}]) == [
        {key: {7: 1}},
        {key: {7: 2}},
        {key: {7: 3, 8: 5}},
    ]
