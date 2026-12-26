"""A ``switch_`` key that loses its value (hgraph#2464).

The branch stops and the result is withdrawn; the next value starts a fresh
branch, even when it is the value the key had. Released hgraph keeps the branch.
"""

import pytest

from hgraph import STATE, TS, TS_OUT, compute_node, graph, sink_node, switch_
from hgraph.test import eval_node


@compute_node
def selector(key: TS[int], _output: TS_OUT[int] = None) -> TS[int]:
    if key.value < 0:
        _output.invalidate()
        return None
    return key.value


@compute_node(active=("clock",), valid=("clock",))
def read(clock: TS[int], value: TS[int]) -> TS[int]:
    return value.value if value.valid else -1


@compute_node(valid=())
def woken(value: TS[int]) -> TS[bool]:
    return value.modified


@compute_node
def count(value: TS[int], _state: STATE = None) -> TS[int]:
    _state.count = getattr(_state, "count", 0) + 1
    return _state.count


PASS_THROUGH = {1: lambda bid, ask: bid, 2: lambda bid, ask: ask}
COUNT = {1: lambda bid, ask: count(bid), 2: lambda bid, ask: count(ask)}


@pytest.mark.parametrize(
    ("branches", "returning", "expected"),
    [
        (PASS_THROUGH, 1, [7, -1, -1, 8]),
        (PASS_THROUGH, 2, [7, -1, -1, 9]),
        (COUNT, 1, [1, -1, -1, 1]),
        (COUNT, 2, [1, -1, -1, 1]),
    ],
)
def test_a_lost_key_stops_the_branch_and_withdraws_the_result(branches, returning, expected):
    @graph
    def clocked(key: TS[int], bid: TS[int], ask: TS[int], clock: TS[int]) -> TS[int]:
        return read(clock, switch_(selector(key), branches, bid, ask))

    @graph
    def listening(key: TS[int], bid: TS[int], ask: TS[int]) -> TS[bool]:
        return woken(switch_(selector(key), branches, bid, ask))

    keys, bids, asks = [1, -1, None, returning], [7, None, 8, None], [9, None, None, None]
    assert eval_node(clocked, keys, bids, asks, [1, 2, 3, 4]) == expected
    assert eval_node(listening, keys, bids, asks) == [True, False, None, True]


def test_a_sink_branch_starts_fresh_when_the_key_returns():
    seen = []

    @sink_node
    def record(value: TS[int], _state: STATE = None):
        _state.count = getattr(_state, "count", 0) + 1
        seen.append(_state.count)

    @graph
    def g(key: TS[int], value: TS[int]):
        switch_(selector(key), {1: lambda value: record(value)}, value)

    eval_node(g, [1, -1, None, 1], [7, None, 8, None])
    assert seen == [1, 1]


def test_a_key_that_ticks_unchanged_keeps_the_branch():
    @graph
    def g(key: TS[int], bid: TS[int], ask: TS[int]) -> TS[int]:
        return switch_(selector(key), COUNT, bid, ask)

    assert eval_node(g, [1, 1, None, 1], [7, None, 8, None], [9, None, None, None]) == [1, None, 2, None]
