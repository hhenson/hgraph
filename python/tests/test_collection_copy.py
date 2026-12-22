"""``collect[TSD]`` and ``rekey`` copy whole entries (hgraph#2325, #2369)."""

import pytest

from hgraph import REMOVE, TS, TSB, TSD, TSL, Size, TimeSeriesSchema, collect, compute_node, filter_, graph, map_, rekey
from hgraph.test import eval_node


class Row(TimeSeriesSchema):
    a: TS[int]
    d: TSD[str, TS[int]]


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


@pytest.mark.parametrize("operator, key", [("collect", "x"), ("rekey", "y")])
def test_bundle_with_a_dictionary_field(operator, key):
    @compute_node
    def rows(ts: TS[int]) -> TSD[str, TSB[Row]]:
        return {"x": {"a": ts.value, "d": {"k": ts.value}}}

    @graph
    def g(ts: TS[int], keys: TSD[str, TS[str]]) -> TSD[str, TSB[Row]]:
        return _copy(rows(ts), keys, operator)

    assert eval_node(g, [1, 2], [{"x": "y"}]) == [
        {key: {"a": 1, "d": {"k": 1}}},
        {key: {"a": 2, "d": {"k": 2}}},
    ]


@pytest.mark.parametrize("operator, key", [("collect", "x"), ("rekey", "y")])
def test_growing_list_with_a_gap(operator, key):
    @compute_node
    def rows(ts: TS[int]) -> TSD[str, TSL[TS[int], Size[-1]]]:
        return {"x": {0: ts.value, 2: 3}}

    @graph
    def g(ts: TS[int], keys: TSD[str, TS[str]]) -> TSD[str, TSL[TS[int], Size[-1]]]:
        return _copy(rows(ts), keys, operator)

    assert eval_node(g, [1, 2], [{"x": "y"}]) == [{key: {0: 1, 2: 3}}, {key: {0: 2, 2: 3}}]


def test_collect_keeps_a_list_position_that_its_source_no_longer_has():
    @compute_node
    def rows(ts: TS[int]) -> TSD[str, TSL[TS[int], Size[-1]]]:
        # The entry is removed at 2 and comes back at 3 without position 1.
        return {1: {"x": {0: 1, 1: 1, 2: 1}}, 2: {"x": REMOVE}, 3: {"x": {0: 3, 2: 3}}}[ts.value]

    @compute_node
    def values(ts: TSD[str, TSL[TS[int], Size[-1]]]) -> TS[tuple[int, ...]]:
        return tuple(child.value for child in ts["x"].values())

    @graph
    def g(ts: TS[int]) -> TS[tuple[int, ...]]:
        return values(collect[TSD](rows(ts)))

    assert eval_node(g, [1, 2, 3]) == [(1, 1, 1), None, (3, 1, 3)]
