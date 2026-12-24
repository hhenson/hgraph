from datetime import datetime, timedelta, time
import pytest

from hgraph import (
    TIME_SERIES_TYPE,
    TS,
    graph,
    compute_node,
    REF,
    MIN_ST,
    MIN_TD,
    valid,
    last_modified_time,
    last_modified_wall_clock_time,
    modified,
    TimeSeriesReference,
    evaluation_time_in_range,
    CmpResult,
    const,
    TSD,
    if_,
)
from hgraph.test import eval_node


def test_valid():
    assert eval_node(valid[TIME_SERIES_TYPE: TS[int]], [None, 1]) == [False, True]


def test_modified():
    @graph
    def g(ts: TS[int]) -> TS[bool]:
        return modified(ts)

    assert eval_node(g, [None, 1, None, None, 2, None]) == [False, True, False, None, True, False]


def test_valid_1():
    @compute_node
    def make_ref(a: REF[TS[int]], b: REF[TS[int]], i: TS[int]) -> REF[TS[int]]:
        return [a.value, b.value, TimeSeriesReference.make()][i.value]

    @graph
    def g(a: TS[int], b: TS[int], i: TS[int]) -> TS[bool]:
        return valid[TIME_SERIES_TYPE: TS[int]](make_ref(a, b, i))

    assert eval_node(g, a=[None, None, None, None, 1], b=[None, None, 1, None, None], i=[2, 1, None, 0, None, 2]) == [
        False,
        None,
        True,
        False,
        True,
        False,
    ]


def test_tsd_validity():
    @graph
    def g() -> TS[bool]:
        tsd = const[TSD[int, TS[int]]]({1: 1}, delay=MIN_TD*1)
        return valid(tsd)

    assert eval_node(g) == [False, True]


def test_tsd_validity_rebind():
    @graph
    def g(ts: TS[bool]) -> TS[bool]:
        tsd = if_(ts, const[TSD[int, TS[int]]]({1: 1}, delay=MIN_TD*1)).true
        return valid(tsd)

    assert eval_node(g, [True, None, False, True]) == [False, True, None, None]


def test_last_modified_time():
    @graph
    def g(a: TS[int]) -> TS[datetime]:
        return last_modified_time(a)

    assert eval_node(g, [1, None, 2]) == [MIN_ST, None, MIN_ST + 2 * MIN_TD]


def test_last_modified_wall_clock_time():
    @graph
    def g(a: TS[int]) -> TS[datetime]:
        return last_modified_wall_clock_time(a)

    result = eval_node(g, [1, None, 2])
    assert isinstance(result[0], datetime)
    assert result[1] is None
    assert isinstance(result[2], datetime)


def test_engine_time_in_range():
    assert eval_node(evaluation_time_in_range, [MIN_ST + MIN_TD], [MIN_ST + 2 * MIN_TD]) == [CmpResult.LT, CmpResult.EQ, None,
                                                                                             CmpResult.GT]
    assert eval_node(evaluation_time_in_range,
                     [(MIN_ST + timedelta(days=1)).date()],
                     [(MIN_ST + timedelta(days=1)).date()], __elide__=True) == [CmpResult.LT, CmpResult.EQ,
                                                                                  CmpResult.GT]

    assert eval_node(evaluation_time_in_range,
                     [time(10)], [time(11)],
                     __end_time__=MIN_ST + timedelta(days=2),
                     __elide__=True
                     ) == [CmpResult.LT, CmpResult.EQ]*2 + [CmpResult.LT]

    assert eval_node(evaluation_time_in_range,
                     [time(11)], [time(10)],
                     __end_time__=MIN_ST + timedelta(days=2),
                     __elide__=True
                     ) == [CmpResult.EQ, CmpResult.LT] * 2 + [CmpResult.EQ]


@pytest.mark.parametrize(
    ("start", "expected"),
    [
        (time(1, 59, 59, 999999), [CmpResult.EQ]),
        (time(2), [CmpResult.EQ, CmpResult.LT]),
        (time(2, 0, 0, 1), [CmpResult.LT]),
        (time(21, 59, 59, 999999), [CmpResult.LT, CmpResult.EQ]),
    ],
)
def test_daily_range_across_midnight_includes_its_end(start, expected):
    start_time = datetime.combine(MIN_ST.date() + timedelta(days=1), start)
    assert eval_node(
        evaluation_time_in_range,
        [time(22)],
        [time(2)],
        __start_time__=start_time,
        __end_time__=start_time + 2 * MIN_TD,
        __elide__=True,
    ) == expected
