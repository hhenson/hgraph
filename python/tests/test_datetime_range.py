"""A native datetime or date outside years 1 to 9999 raises in Python, not wraps (#2282)."""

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
