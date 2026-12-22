"""A native datetime or date outside years 1 to 9999 raises, not wraps (#2282, #2367)."""

from datetime import date, datetime, timedelta

import pytest

import hgraph as hg
from hgraph.test import eval_node

START = datetime(2026, 1, 1)
MICROSECOND = timedelta(microseconds=1)


@hg.graph
def add(ts: hg.TS[datetime], delta: hg.TS[timedelta]) -> hg.TS[datetime]:
    return ts + delta


@hg.graph
def date_from_json(ts: hg.TS[str]) -> hg.TS[date]:
    return hg.from_json[hg.TS[date]](ts)


@hg.graph
def date_from_parts(year: hg.TS[int], month: hg.TS[int], day: hg.TS[int]) -> hg.TS[date]:
    return hg.combine[hg.TS[date]](year=year, month=month, day=day)


@pytest.mark.parametrize("value", [datetime.min, datetime.max])
def test_the_first_and_last_datetime_are_unchanged(value):
    assert eval_node(add, [value], [timedelta(0)]) == [value]


@pytest.mark.parametrize(
    "start, delta",
    [
        (datetime.min, -MICROSECOND),
        (datetime.max, MICROSECOND),
        (START, timedelta(days=3_000_000)),
        # 23,936,532 days is 65,536 years: a 16-bit year wraps back to 2026.
        (START, timedelta(days=23_936_532)),
        (START, timedelta(days=-23_936_532)),
        (START, timedelta(days=24_000_000)),
    ],
)
def test_a_datetime_python_cannot_hold_raises(start, delta):
    with pytest.raises(OverflowError, match="0001-01-01 through 9999-12-31"):
        eval_node(add, [start], [delta])


def test_a_json_date_in_year_zero_raises():
    assert eval_node(date_from_json, ['"0001-01-01"']) == [date.min]
    with pytest.raises(Exception, match="0001-01-01 through 9999-12-31"):
        eval_node(date_from_json, ['"0000-12-31"'])


@pytest.mark.parametrize("value", [date.min, date(2024, 2, 29), date.max])
def test_combine_gives_the_date(value):
    assert eval_node(date_from_parts, [value.year], [value.month], [value.day]) == [value]


@pytest.mark.parametrize(
    "parts",
    # The last three are ordinary dates once the year, month or day wraps (#2367).
    [(2024, 2, 31), (2024, 0, 1), (0, 1, 1), (100_000, 1, 1), (67_562, 1, 1), (2024, 257, 1), (2024, 2, 257)],
)
def test_combine_raises_when_there_is_no_such_date(parts):
    with pytest.raises(Exception, match="is not a date"):
        eval_node(date_from_parts, *([part] for part in parts))
