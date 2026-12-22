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


SET = hg.TSS[int]
SETS = hg.TSD[int, SET]
R = hg.REMOVE


def _held(shape, operator, k, d, reset=(None,)):
    """The value ``operator(d[k])`` holds after each tick."""

    @hg.compute_node
    def held(ts: shape) -> hg.TS[object]:
        value = ts.value
        return {key: set(inner) for key, inner in value.items()} if shape is SETS else set(value)

    @hg.graph
    def run(k: hg.TS[int], d: hg.TSD[int, shape], reset: hg.TS[bool]) -> hg.TS[object]:
        return held(operator(d[k], reset))

    return eval_node(run, k, d, list(reset))


@pytest.mark.parametrize("name", FORWARDING)
def test_another_source_takes_the_place_of_the_old_one(name):
    operator, _ = FORWARDING[name]
    start = 3  # every operator forwards by then
    k = [0] + [None] * start + [1]

    sets = _held(SET, operator, k, [{0: {1}, 1: {2, 3}}, {0: {2}}, {0: {4}}, {0: {5}}, None, {1: {6}}])
    assert sets[start:] == [{1, 2, 4, 5}, {2, 3}, {2, 3, 6}]

    nested = _held(SETS, operator, k, [
        {0: {7: {1}}, 1: {7: {2, 3}}}, {0: {7: {2}}}, {0: {8: {4}}}, {0: {7: {5}}}, None, {1: {7: {6}}}])
    assert nested[start:] == [{7: {1, 2, 5}, 8: {4}}, {7: {2, 3}}, {7: {2, 3, 6}}]


@pytest.mark.parametrize("name", FORWARDING)
def test_a_source_that_comes_back_takes_the_place_of_the_lost_one(name):
    operator, _ = FORWARDING[name]
    sets = _held(SET, operator, [0], [
        {0: {1}}, {0: {2}}, {0: {4}}, {0: {5}}, {0: R}, None, {0: {2, 3}}, {0: {6}}])
    assert sets[3] == {1, 2, 4, 5}
    assert sets[6:] == [{2, 3}, {2, 3, 6}]

    nested = _held(SETS, operator, [0], [
        {0: {7: {1}}}, {0: {7: {2}}}, {0: {8: {4}}}, {0: {7: {5}}}, {0: R}, None, {0: {7: {2, 3}}}, {0: {7: {6}}}])
    assert nested[3] == {7: {1, 2, 5}, 8: {4}}
    assert nested[6:] == [{7: {2, 3}}, {7: {2, 3, 6}}]


@pytest.mark.parametrize("name", [name for name in FORWARDING if name != "slice"])
def test_an_inner_source_that_comes_back_takes_the_place_of_the_lost_one(name):
    operator, _ = FORWARDING[name]

    @hg.compute_node
    def held(ts: SETS) -> hg.TS[object]:
        return {key: set(inner) for key, inner in ts.value.items()}

    @hg.graph
    def run(d: hg.TSD[int, SET], other: hg.TSD[int, SET]) -> hg.TS[object]:
        picked = hg.map_(lambda key, other: other[hg.const(0)], hg.pass_through(other), __keys__=hg.keys_(d))
        return held(operator(picked, hg.nothing(hg.TS[bool])))

    out = eval_node(run, [{7: {0}}], [
        {0: {1}}, {0: {2}}, {0: {4}}, {0: {5}}, {0: R}, None, {0: {2, 3}}, {0: {6}}])
    assert out[3] == {7: {1, 2, 4, 5}}
    assert out[6:] == [{7: {2, 3}}, {7: {2, 3, 6}}]


@pytest.mark.parametrize("name", FORWARDING)
def test_an_output_that_was_invalid_for_a_while_starts_again(name):
    operator, _ = FORWARDING[name]

    @hg.compute_node
    def source(ts: hg.TS[object], _output: hg.TSS_OUT[int] = None) -> SET:
        if ts.value == "lose":
            _output.invalidate()
            return None
        return hg.set_delta(added=ts.value, removed=set(), tp=int)

    @hg.compute_node
    def held(ts: SET) -> hg.TS[object]:
        return set(ts.value)

    @hg.graph
    def run(ts: hg.TS[object], reset: hg.TS[bool]) -> hg.TS[object]:
        return held(operator(source(ts), reset))

    out = eval_node(run, [{1}, {2}, {4}, {5}, "lose", None, {2, 3}, {6}], [None])
    assert out[3] == {1, 2, 4, 5}
    assert out[6:] == [{2, 3}, {2, 3, 6}]
