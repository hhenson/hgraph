from datetime import date, datetime, time, timedelta

import pytest

from hgraph import DivideByZero, sub_, add_, WiringError, mul_, div_, floordiv_, lt_, graph, TS, SCALAR
from hgraph.test import eval_node

import pytest


@pytest.mark.parametrize(
    ["op", "d1", "d2", "expected"],
    [
        [sub_, date(2020, 1, 2), date(2020, 1, 1), timedelta(days=1)],
        [sub_, datetime(2020, 1, 2), datetime(2020, 1, 1), timedelta(days=1)],
        [sub_, date(2020, 1, 2), timedelta(days=1), date(2020, 1, 1)],
        [sub_, datetime(2020, 1, 2), timedelta(days=1), datetime(2020, 1, 1)],
        [sub_, date(2020, 1, 2), timedelta(hours=23), date(2020, 1, 2)],
        [sub_, date(2020, 1, 2), timedelta(microseconds=-1), date(2020, 1, 3)],
        [add_, date(2020, 1, 2), timedelta(days=1), date(2020, 1, 3)],
        [add_, datetime(2020, 1, 2), timedelta(days=1), datetime(2020, 1, 3)],
        [add_, date(2020, 1, 2), timedelta(hours=23), date(2020, 1, 2)],
        [add_, date(2020, 1, 2), timedelta(microseconds=-1), date(2020, 1, 1)],
        [add_, timedelta(hours=1), timedelta(seconds=1), timedelta(seconds=3601)],
    ],
)
def test_add_sub_date_datetime(op, d1, d2, expected):
    assert eval_node(op, d1, d2) == [expected]


def test_add_dates_attempt():
    with pytest.raises(WiringError):   # ported: message differs (C++ overload rejection)
        eval_node(add_, date(2024, 1, 1), date(2024, 1, 2))


def test_add_datetimes_attempt():
    with pytest.raises(WiringError):   # ported: message differs (C++ overload rejection)
        eval_node(add_, datetime(2024, 1, 1), datetime(2024, 1, 2))


def test_mul_timedelta_number():
    assert eval_node(mul_, timedelta(seconds=3), 4) == [timedelta(seconds=12)]


@pytest.mark.parametrize("number", [4, 4.0])
def test_mul_number_timedelta(number):
    assert eval_node(mul_, number, timedelta(seconds=3)) == [timedelta(seconds=12)]


def test_div_timedelta_number():
    assert eval_node(div_, timedelta(seconds=4), 2) == [timedelta(seconds=2)]


@pytest.mark.parametrize(
    "lhs,rhs,expected",
    [
        (timedelta(seconds=7), timedelta(seconds=3), 2),
        (timedelta(seconds=-7), timedelta(seconds=3), -3),
        (timedelta(seconds=7), timedelta(seconds=-3), -3),
    ],
)
def test_floordiv_timedeltas(lhs, rhs, expected):
    assert eval_node(floordiv_, lhs, rhs) == [expected]


@pytest.mark.parametrize("lhs", [timedelta(seconds=1), timedelta(0)])
def test_div_timedeltas_by_zero(lhs):
    with pytest.raises(Exception, match="division by zero"):
        eval_node(div_, lhs, timedelta(0))
    assert eval_node(div_, lhs, timedelta(0), DivideByZero.ZERO) == [0.0]


def test_lt_timedelta():
    assert eval_node(lt_, timedelta(seconds=5), timedelta(minutes=1)) == [True]


@pytest.mark.parametrize(
    "attr,expected",
    (
        ("year", 2024),
        ("month", 11),
        ("day", 1),
        ("weekday", 4),
        ("isoformat", "2024-11-01"),
        ("isoweekday", 5),
    ),
)
def test_date_operators(attr, expected):
    @graph
    def g(d: TS[date]) -> TS[SCALAR]:
        return getattr(d, attr)

    assert eval_node(g, date(2024, 11, 1)) == [expected]


def test_datetime_datepart_retains_datetime_type_and_truncates_to_midnight():
    @graph
    def g(value: TS[datetime]) -> TS[datetime]:
        return value.datepart

    value = datetime(2024, 11, 1, 15, 42, 17, 123456)
    assert eval_node(g, value) == [datetime(2024, 11, 1)]


def test_datetime_date_and_time_accessors_return_native_temporal_values():
    @graph
    def g(value: TS[datetime]) -> TS[date]:
        return value.date

    @graph
    def h(value: TS[datetime]) -> TS[time]:
        return value.time

    value = datetime(2024, 11, 1, 15, 42, 17, 123456)
    assert eval_node(g, value) == [date(2024, 11, 1)]
    assert eval_node(h, value) == [time(15, 42, 17, 123456)]
