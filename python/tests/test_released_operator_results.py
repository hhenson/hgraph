"""Results of released hgraph 0.5.41 that this runtime once gave differently.

The expected values were produced by 0.5.41 unless a test says otherwise. The
C++ cases are in ``tests/cpp/test_std_operators.cpp``.
"""

from datetime import timedelta

import pytest

from hgraph import (
    MIN_TD,
    REMOVE,
    TS,
    TSD,
    TSL,
    DivideByZero,
    Size,
    collect,
    combine,
    divmod_,
    graph,
    step,
    str_,
    switch_,
    take,
    window,
)
from hgraph.test import eval_node


@pytest.mark.parametrize(
    "period, minimum, expected",
    [
        (3, {}, [None, None, 3, 3, 3]),
        (3, {"min_window_period": 0}, [1, 2, 3, 3, 3]),
        (3, {"min_window_period": 2}, [None, 2, 3, 3, 3]),
        (3 * MIN_TD, {}, [None, None, None, 4, 4]),
        (3 * MIN_TD, {"min_window_period": timedelta(0)}, [1, 2, 3, 4, 4]),
        (3 * MIN_TD, {"min_window_period": MIN_TD}, [None, 2, 3, 4, 4]),
    ],
)
def test_window_waits_for_the_full_period_only_when_no_minimum_is_given(period, minimum, expected):
    @graph
    def g(ts: TS[int]) -> TS[tuple[int, ...]]:
        return window(ts, period, **minimum).buffer

    result = eval_node(g, [1, 2, 3, 4, 5])
    assert [None if buffer is None else len(buffer) for buffer in result] == expected


@pytest.mark.parametrize("policy", list(DivideByZero))
def test_divmod_takes_a_divide_by_zero_policy(policy):
    def divide(tp):
        @graph
        def g(lhs: TS[tp], rhs: TS[tp]) -> TSL[TS[tp], Size[2]]:
            return divmod_(lhs, rhs, divide_by_zero=policy)

        return lambda: eval_node(g, [tp(1), tp(7)], [tp(0), tp(2)])

    if policy is DivideByZero.NONE:
        assert divide(int)() == [None, {0: 3, 1: 1}]
    else:
        with pytest.raises(Exception, match="(?i)zero"):
            divide(int)()
    if policy is DivideByZero.ERROR:
        with pytest.raises(Exception, match="(?i)zero"):
            divide(float)()
    else:
        assert divide(float)() == [None, {0: 3.0, 1: 1.0}]


@pytest.mark.parametrize("days", [200_000_000, -200_000_000, 2**62])
def test_combine_raises_for_a_duration_out_of_range(days):
    # Released hgraph holds longer durations: parity_matrix.rst.
    @graph
    def g(days: TS[int]) -> TS[timedelta]:
        return combine[TS[timedelta]](days=days)

    assert eval_node(g, [106_751_991]) == [timedelta(days=106_751_991)]
    with pytest.raises(Exception, match="(?i)range|overflow"):
        eval_node(g, [days])


@pytest.mark.parametrize("operator", [step, take])
@pytest.mark.parametrize("value", [2.9, 2.0, -0.0, float("nan"), float("inf"), 1e300])
def test_an_integer_argument_refuses_a_float(operator, value):
    @graph
    def g(ts: TS[int]) -> TS[int]:
        return operator(ts, value)

    with pytest.raises(Exception):
        eval_node(g, [1, 2, 3])


def test_an_integer_argument_takes_an_integer():
    @graph
    def g(ts: TS[int]) -> TS[int]:
        return step(ts, 2)

    assert eval_node(g, [1, 2, 3, 4, 5]) == [1, None, 3, None, 5]


@pytest.mark.parametrize("size, expected", [(1, "(1,)"), (2, "(1, 2)")])
def test_str_of_a_fixed_list_is_a_python_tuple(size, expected):
    @graph
    def g(ts: TSL[TS[int], Size[size]]) -> TS[str]:
        return str_(ts)

    assert eval_node(g, [tuple(range(1, size + 1))]) == [expected]


def test_collect_reads_what_changed_in_a_dictionary():
    """The changed keys, and every key of a dictionary it is re-pointed to."""

    @graph
    def g(pick: TS[bool], a: TSD[str, TS[int]], b: TSD[str, TS[int]], reset: TS[bool]) -> TSD[str, TS[int]]:
        chosen = switch_(pick, {True: lambda a, b: a, False: lambda a, b: b}, a, b)
        return collect[TSD](chosen, reset=reset)

    assert eval_node(
        g,
        [True, None, None, False, None, None],
        [{"a": 1, "b": 2}, {"a": 3}, {"b": REMOVE}, None, {"a": 9}, None],
        [{"c": 5, "d": 6}, None, None, None, {"d": 7}, {"c": 8}],
        [None, None, None, None, None, True],
    ) == [{"a": 1, "b": 2}, {"a": 3}, None, {"c": 5, "d": 6}, {"d": 7},
          {"a": REMOVE, "b": REMOVE, "d": REMOVE, "c": 8}]
