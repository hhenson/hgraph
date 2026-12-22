"""Duration ``lag``: no value is lost and arrival order is kept.

Owner rule, 2026-12-22 (hgl-compiler#2233, O8): when the period shrinks, waiting
values take the new period, and those already due come out one in each cycle
until it has caught up.
"""

from datetime import timedelta

import pytest

import hgraph as hg

T = hg.MIN_TD


@hg.graph
def _lag(ts: hg.TS[int], period: hg.TS[timedelta]) -> hg.TS[int]:
    return hg.lag(ts, period)


def _at(*events):
    """A dense series from ``(tick, value)`` pairs."""
    out = [None] * (events[-1][0] + 1)
    for tick, value in events:
        out[tick] = value
    return out


@pytest.mark.parametrize(
    "values, periods, expected",
    [
        pytest.param([(0, 1), (1, 2)], [(0, 10), (1, 2)], [(2, 1), (3, 2)], id="owner-example"),
        pytest.param([(0, 1)], [(0, 10), (4, 6)], [(6, 1)], id="shrinks-without-a-new-value"),
        pytest.param([(0, 1)], [(0, 10), (4, 4)], [(4, 1)], id="due-in-the-cycle-of-the-change"),
        pytest.param([(0, 1), (1, 2), (2, 3)], [(0, 10), (5, 1)], [(5, 1), (6, 2), (7, 3)], id="several-overdue"),
        pytest.param([(0, 1), (1, 2), (2, 3), (6, 4), (7, 5)], [(0, 10), (5, 1)],
                     [(5, 1), (6, 2), (7, 3), (8, 4), (9, 5)], id="values-arrive-while-it-catches-up"),
        pytest.param([(0, 1), (1, 2), (2, 3), (12, 4)], [(0, 10), (5, 1)],
                     [(5, 1), (6, 2), (7, 3), (13, 4)], id="caught-up"),
        pytest.param([(0, 1), (4, 2)], [(0, 10), (5, 3)], [(5, 1), (7, 2)], id="overdue-then-on-time"),
        pytest.param([(0, 1), (1, 2), (2, 3)], [(0, 10), (3, 8), (5, 2)], [(5, 1), (6, 2), (7, 3)], id="shrinks-twice"),
        pytest.param([(0, 1), (1, 2)], [(2, 2)], [(2, 1), (3, 2)], id="values-before-the-first-period"),
    ],
)
def test_no_value_is_lost_when_the_period_shrinks(values, periods, expected):
    periods = [(tick, period * T) for tick, period in periods]
    assert hg.eval_node(_lag, _at(*values), _at(*periods)) == _at(*expected)


@pytest.mark.parametrize(
    "values, periods, expected",
    [
        pytest.param([(0, 1), (1, 2)], [(0, 2), (1, 10)], [(10, 1), (11, 2)], id="waiting-values-take-it"),
        pytest.param([(0, 1), (4, 2)], [(0, 2), (3, 5)], [(2, 1), (9, 2)], id="nothing-waiting"),
        pytest.param([(0, 1), (1, 2), (2, 3)], [(0, 10), (5, 1), (6, 8)], [(5, 1), (9, 2), (10, 3)],
                     id="grows-while-it-catches-up"),
    ],
)
def test_no_value_is_lost_when_the_period_grows(values, periods, expected):
    periods = [(tick, period * T) for tick, period in periods]
    assert hg.eval_node(_lag, _at(*values), _at(*periods)) == _at(*expected)


def test_values_still_waiting_come_out_after_both_inputs_have_ended():
    assert hg.eval_node(_lag, [1, 2, 3, 4], _at((0, 9 * T), (3, 6 * T))) == _at((6, 1), (7, 2), (8, 3), (9, 4))


@pytest.mark.parametrize("end, expected", [(6, [1]), (7, [1, 2]), (8, [1, 2, 3])])
def test_the_end_of_the_run_stops_the_release_and_flushes_nothing(end, expected):
    # The cycle at the end time is not run.
    out = hg.eval_node(_lag, [1, 2, 3], _at((0, 10 * T), (5, T)), __end_time__=hg.MIN_ST + end * T)
    assert out == [None] * 5 + expected


def test_each_set_change_is_seen():
    @hg.graph
    def g(ts: hg.TSS[int], period: hg.TS[timedelta]) -> hg.TSS[int]:
        return hg.lag(ts, period)

    out = hg.eval_node(g, [{1}, {hg.Removed(1)}], [10 * T, 2 * T])
    assert out == [None, None, {1}, {hg.Removed(1)}]


def test_each_dictionary_change_is_seen():
    @hg.graph
    def g(ts: hg.TSD[str, hg.TS[int]], period: hg.TS[timedelta]) -> hg.TSD[str, hg.TS[int]]:
        return hg.lag(ts, period)

    out = hg.eval_node(g, [{"a": 1}, {"a": 2, "b": 3}, {"a": hg.REMOVE}], _at((0, 10 * T), (4, T)))
    assert out == _at((4, {"a": 1}), (5, {"a": 2, "b": 3}), (6, {"a": hg.REMOVE}))


def test_a_period_that_is_not_positive_is_refused():
    with pytest.raises(Exception, match="period must be positive"):
        hg.eval_node(_lag, [1], _at((0, 5 * T), (2, timedelta(0))))


def test_a_change_due_after_the_last_time_waits_for_a_shorter_period():
    # Its arrival plus this period is past what 64-bit microseconds can hold.
    longest = timedelta(microseconds=2**63 - 1)
    assert hg.eval_node(_lag, [1], [10 * T, longest], __elide__=True) is None
    assert hg.eval_node(_lag, [1, 2], _at((0, 10 * T), (1, longest), (5, 2 * T))) == _at((5, 1), (6, 2))


@pytest.mark.integration
def test_a_constant_period_on_the_wall_clock_loses_nothing_in_a_late_graph():
    # The graph starts far in the wall clock's past, so one alarm finds all
    # three values due. The graph stops itself on the third value.
    seen = []

    @hg.sink_node
    def collect(ts: hg.TS[int], api: hg.EvaluationEngineApi = None):
        seen.append(ts.value)
        if ts.value == 3:
            api.request_engine_stop()

    @hg.graph
    def g(ts: hg.TS[int]):
        collect(hg.lag(ts, timedelta(milliseconds=1), on_wall_clock=True))

    hg.eval_node(g, [1, 2, 3], __run_mode__=hg.EvaluationMode.REAL_TIME, __start_time__=hg.MIN_ST)
    assert seen == [1, 2, 3]
