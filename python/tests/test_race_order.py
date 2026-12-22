"""hgraph#2343: a race follows the candidate that became valid first of those
still valid, also when the others became valid while it was winning."""

import pytest

from hgraph import (
    REF,
    REMOVE,
    TS,
    TSB,
    TSD,
    TimeSeriesSchema,
    compute_node,
    graph,
    race,
    reduce_tsd_of_bundles_with_race,
    reduce_tsd_with_race,
)
from hgraph.test import eval_node


class Pair(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


@compute_node(valid=())
def _refs(drop: TS[int], a: REF[TS[int]], b: REF[TS[int]], c: REF[TS[int]]) -> TSD[int, REF[TS[int]]]:
    """References which do not tick when their targets do."""
    if drop.valid and drop.modified:
        return {drop.value: REMOVE}
    return {1: a.value, 2: b.value, 3: c.value}


@compute_node(valid=())
def _pair_refs(
    drop: TS[int], a: REF[TSB[Pair]], b: REF[TSB[Pair]], c: REF[TSB[Pair]]
) -> TSD[int, REF[TSB[Pair]]]:
    if drop.valid and drop.modified:
        return {drop.value: REMOVE}
    return {1: a.value, 2: b.value, 3: c.value}


@compute_node
def _zero_is_invalid(ts: TS[int], _output=None) -> TS[int]:
    if ts.value == 0:
        _output.invalidate()
        return None
    return ts.value


@compute_node(valid=())
def _pick(second: TS[bool], x: REF[TS[int]], y: REF[TS[int]]) -> REF[TS[int]]:
    return y.value if second.valid and second.value else x.value


@graph
def _keyed(a: TS[int], b: TS[int], c: TS[int], drop: TS[int]) -> TS[int]:
    return reduce_tsd_with_race(tsd=_refs(drop, *(_zero_is_invalid(ts) for ts in (a, b, c))))


@pytest.mark.parametrize(
    ("a", "b", "c", "expected"),
    [
        ([10, None, None, None], [None, None, 20, None], [None, 30, None, None], [10, None, None, 30]),
        ([10, 11, 12, None], [None, None, 20, None], [None, 30, None, None], [10, 11, 12, 30]),
        ([10, None, None, None], [None, 20, None, None], [None, None, 30, None], [10, None, None, 20]),
    ],
    ids=["higher key first", "higher key first, winner ticks", "lower key first"],
)
def test_a_removed_winner_gives_way_to_the_key_valid_first(a, b, c, expected):
    assert eval_node(_keyed, a, b, c, [None, None, None, 1]) == expected

    @graph
    def bundles(a: TSB[Pair], b: TSB[Pair], c: TSB[Pair], drop: TS[int]) -> TSB[Pair]:
        return reduce_tsd_of_bundles_with_race(tsd=_pair_refs(drop, a, b, c))

    def pairs(values):
        return [None if value is None else {"a": value, "b": -value} for value in values]

    assert eval_node(bundles, pairs(a), pairs(b), pairs(c), [None, None, None, 1]) == pairs(expected)


def test_each_bundle_field_has_its_own_order():
    @graph
    def g(a: TSB[Pair], b: TSB[Pair], c: TSB[Pair], drop: TS[int]) -> TSB[Pair]:
        return reduce_tsd_of_bundles_with_race(tsd=_pair_refs(drop, a, b, c))

    assert eval_node(
        g,
        [{"a": 10, "b": 11}, None, None, None],
        [None, {"b": 21}, {"a": 20}, None],
        [None, {"a": 30}, {"b": 31}, None],
        [None, None, None, 1],
    ) == [{"a": 10, "b": 11}, None, None, {"a": 30, "b": 21}]


@pytest.mark.parametrize("keyed", [True, False])
def test_an_invalidated_winner_gives_way_to_the_candidate_valid_first(keyed):
    @graph
    def arguments(a: TS[int], b: TS[int], c: TS[int], drop: TS[int]) -> TS[int]:
        return race(*(_zero_is_invalid(ts) for ts in (a, b, c)))

    g = _keyed if keyed else arguments
    assert eval_node(g, [10, None, None, 0], [None, None, 20, None], [None, 30, None, None], [None]) == [
        10, None, None, 30]
    # The third candidate loses its place while it is invalid.
    assert eval_node(
        g, [10, None, None, None, None, 0], [None, None, None, 20, None, None], [None, 30, 0, None, 31, None], [None]
    ) == [10, None, None, None, None, 20]


@pytest.mark.parametrize("keyed", [True, False])
def test_a_candidate_keeps_its_place_when_its_reference_moves(keyed):
    @graph
    def g(a: TS[int], b: TS[int], c: TS[int], c2: TS[int], second: TS[bool]) -> TS[int]:
        moving = _pick(second, c, c2)
        if keyed:
            return reduce_tsd_with_race(tsd=_refs(_nothing_dropped(a), _zero_is_invalid(a), b, moving))
        return race(_zero_is_invalid(a), b, moving)

    @compute_node
    def _nothing_dropped(ts: TS[int]) -> TS[int]:
        return None

    assert eval_node(
        g,
        [10, None, None, None, 0],
        [None, None, 20, None, None],
        [None, 30, None, None, None],
        [None, 31, None, None, None],
        [None, None, None, True, None],
    ) == [10, None, None, None, 31]
