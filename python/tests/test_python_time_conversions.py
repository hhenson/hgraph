"""A float is a ``timedelta`` in seconds and a ``date`` is that day's midnight."""
from datetime import date, datetime, timedelta
from random import Random

import pytest

import hgraph as hg
from hgraph import TS, eval_node

DAY = date(2024, 1, 1)
MIDNIGHT = datetime(2024, 1, 1)


@hg.graph
def _durations(ts: TS[timedelta]) -> TS[timedelta]:
    return ts


@hg.graph
def _instants(ts: TS[datetime]) -> TS[datetime]:
    return ts


def _assert_rounds_as_python(seconds):
    expected = [timedelta(seconds=value) for value in seconds]
    actual = eval_node(_durations, seconds)
    assert [row for row in zip(seconds, actual, expected) if row[1] != row[2]] == []


def test_float_seconds_round_to_the_nearest_microsecond():
    _assert_rounds_as_python([value / 1000 for value in range(1, 10_000)])


def test_float_seconds_round_ties_to_even():
    # Each is an exact multiple of 2**-7 s, or 7812.5 us.
    ties = [sign * odd / 128 for odd in range(1, 256, 2) for sign in (1, -1)]
    assert timedelta(seconds=1 / 128) == timedelta(microseconds=7812)
    assert timedelta(seconds=3 / 128) == timedelta(microseconds=23438)
    _assert_rounds_as_python(ties)


def test_float_seconds_match_python_over_a_wide_range():
    random = Random(2278)
    _assert_rounds_as_python(
        [0.0, -0.0, 5e-7, -5e-7, 1.5e-6, 0.9999995, -0.9999995]
        + [random.uniform(-1, 1) * 10 ** random.randint(-7, 12) for _ in range(5_000)]
    )


def test_a_date_is_midnight_on_a_datetime_input(capfd):
    actual = eval_node(_instants, [DAY, datetime(2024, 1, 1, 12)])
    assert actual == [MIDNIGHT, datetime(2024, 1, 1, 12)]
    assert capfd.readouterr().err == ""


def test_a_date_is_a_run_start_time(capfd):
    @hg.graph
    def g() -> TS[int]:
        return hg.const(1)

    config = hg.GraphConfiguration(start_time=DAY, end_time=date(2024, 1, 2))
    assert hg.evaluate_graph(g, config) == [(MIDNIGHT, 1)]
    assert "Exception ignored" not in capfd.readouterr().err


def test_a_date_is_a_generator_time(capfd):
    @hg.generator
    def ticks() -> TS[int]:
        yield DAY, 1
        yield date(2024, 1, 2), 2

    @hg.graph
    def g() -> TS[int]:
        return ticks()

    config = hg.GraphConfiguration(start_time=MIDNIGHT, end_time=datetime(2024, 1, 3))
    assert hg.evaluate_graph(g, config) == [(MIDNIGHT, 1), (datetime(2024, 1, 2), 2)]
    assert "Exception ignored" not in capfd.readouterr().err


def test_an_untyped_date_stays_a_date():
    @hg.graph
    def g() -> TS[date]:
        return hg.const(DAY)

    assert eval_node(g) == [DAY]


def test_a_date_does_not_match_a_datetime_operand():
    with pytest.raises(hg.WiringError):

        @hg.graph
        def g(ts: TS[date]) -> TS[datetime]:
            return _instants(ts)

        eval_node(g, [DAY])
