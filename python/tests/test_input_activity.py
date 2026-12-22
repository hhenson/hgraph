"""Instance-level input activity (theme-A ruling 2026-08-01): make_active /
make_passive / active must exist and work on runtime input views; the
annotation-class ABC surface is deliberately not replicated."""

import pytest

from hgraph import TS, TSL, Size, WiringError, compute_node, graph, passive, sink_node
from hgraph.test import eval_node

_states: list[bool] = []


@compute_node
def toggle(trigger: TS[int], data: TS[int]) -> TS[int]:
    _states.append(data.active)
    if trigger.value % 2 == 0:
        data.make_passive()
    else:
        data.make_active()
    return trigger.value


def test_active_state_tracks_make_active_passive():
    _states.clear()

    @graph
    def g(trigger: TS[int], data: TS[int]) -> TS[int]:
        return toggle(trigger, data)

    # trigger drives; data stays quiet so only activity state changes.
    assert eval_node(g, [2, 3, 4], [0, None, None]) == [2, 3, 4]
    # initially active; passivated by the first tick; reactivated by the second.
    assert _states == [True, False, True]


@compute_node
def _add(a: TS[int], b: TS[int]) -> TS[int]:
    return a.value + b.value


def test_a_passive_usage_does_not_schedule_a_python_compute_node():
    """hgraph#2340: the second tick is on the passive input only."""
    @graph
    def g(a: TS[int], b: TS[int]) -> TS[int]:
        return _add(a, passive(b))

    assert eval_node(g, [1, None, 2], [10, 20, None]) == [11, None, 22]


def test_a_passive_usage_keeps_the_declared_validity_rule():
    @compute_node(valid=("a",))
    def optional_b(a: TS[int], b: TS[int]) -> TS[int]:
        return a.value + (b.value if b.valid else 0)

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[int]:
        return optional_b(a, passive(b))

    assert eval_node(g, [1, None, 2], [None, 20, None]) == [1, None, 22]


def test_a_passive_usage_does_not_schedule_a_python_sink_node():
    seen = []

    @sink_node
    def record(a: TS[int], b: TS[int]):
        seen.append((a.value, b.value))

    @graph
    def g(a: TS[int], b: TS[int]):
        record(a, passive(b))

    eval_node(g, [1, None, 2], [10, 20, None])
    assert seen == [(1, 10), (2, 20)]


@pytest.mark.parametrize("passive_first", [True, False])
def test_passive_and_active_usages_of_one_python_node_stay_separate(passive_first):
    @graph
    def g(a: TS[int], b: TS[int]) -> TSL[TS[int], Size[2]]:
        if passive_first:
            gated = _add(a, passive(b))
            total = _add(a, b)
        else:
            total = _add(a, b)
            gated = _add(a, passive(b))
        return TSL.from_ts(gated, total)

    assert eval_node(g, [1, None], [10, 20]) == [{0: 11, 1: 11}, {1: 21}]


def test_passive_on_every_input_of_a_python_node_raises():
    @graph
    def g(a: TS[int], b: TS[int]) -> TS[int]:
        return _add(passive(a), passive(b))

    with pytest.raises(WiringError, match="passive would deactivate every input"):
        eval_node(g, [1], [10])
