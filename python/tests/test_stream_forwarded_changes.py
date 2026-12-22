from datetime import timedelta

import pytest

import hgraph as hg
from hgraph.test import eval_node

FORWARDING = {
    "drop-duration": (lambda ts, reset: hg.drop(ts, timedelta(microseconds=1)), 2),
    "slice": (lambda ts, reset: hg.slice_(ts, 1, -1, 1), 1),
    "step": (lambda ts, reset: hg.step(ts, 1), 0),
    "take-reset": (lambda ts, reset: hg.take(ts, reset, 10), 0),
}


@pytest.mark.parametrize("name", FORWARDING)
@pytest.mark.parametrize("shape", [hg.TSD[int, hg.TS[int]], hg.TSL[hg.TS[int], hg.Size[3]]], ids=["TSD", "TSL"])
def test_consecutive_forwarded_ticks_only_tick_the_changed_child(name, shape):
    operator, first = FORWARDING[name]

    @hg.compute_node
    def ticked(ts: shape) -> hg.TS[tuple[int, ...]]:
        return tuple(sorted(key for key, _ in ts.modified_items()))

    @hg.graph
    def run(ts: shape, reset: hg.TS[bool]) -> hg.TS[tuple[int, ...]]:
        return ticked(operator(ts, reset))

    rows = eval_node(run, [{0: 0, 1: 1, 2: 2}, {0: 10}, {1: 11}, {2: 12}, {0: 13}], [])
    # The first forwarded tick carries the whole state; each later one its change.
    changed = [(0, 1, 2), (0,), (1,), (2,), (0,)]
    assert rows == [None] * first + [(0, 1, 2)] + changed[first + 1:]


@pytest.mark.parametrize("operator, expected", [
    (lambda ts, reset: hg.drop(ts, timedelta(microseconds=2)), [None, None, None, {0: 10, 2: 12}, {0: 10, 2: 13}]),
    (lambda ts, reset: hg.slice_(ts, 0, -1, 3), [{0: 0, 1: 1}, None, None, {0: 10, 2: 12}, None]),
    (lambda ts, reset: hg.step(ts, 3), [{0: 0, 1: 1}, None, None, {0: 10, 2: 12}, None]),
    (lambda ts, reset: hg.take(ts, reset, 1), [{0: 0, 1: 1}, None, None, {0: 10, 2: 12}, None]),
], ids=["drop-duration", "slice", "step", "take-reset"])
def test_changes_during_skipped_ticks_are_in_the_next_forwarded_one(operator, expected):
    book = hg.TSD[int, hg.TS[int]]

    @hg.compute_node
    def held(ts: book) -> hg.TS[object]:
        return dict(ts.value)

    @hg.graph
    def run(ts: book, reset: hg.TS[bool]) -> hg.TS[object]:
        return held(operator(ts, reset))

    ticks = [{0: 0, 1: 1}, {0: 10}, {1: hg.REMOVE}, {2: 12}, {2: 13}]
    assert eval_node(run, ticks, [None, None, None, True]) == expected
