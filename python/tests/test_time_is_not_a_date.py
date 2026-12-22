"""A Python time on a date or datetime input is refused, not read as 1 January 1970 (#2429)."""

from datetime import date, datetime, time

import pytest

import hgraph as hg
from hgraph.test import eval_node


@hg.graph
def date_identity(ts: hg.TS[date]) -> hg.TS[date]:
    return ts


@hg.graph
def datetime_identity(ts: hg.TS[datetime]) -> hg.TS[datetime]:
    return ts


@pytest.mark.parametrize("identity", [date_identity, datetime_identity])
@pytest.mark.parametrize("value", [time(0), time(5), time(23, 59, 59, 999999)])
def test_a_time_is_refused(identity, value):
    with pytest.raises((RuntimeError, TypeError)):
        eval_node(identity, [value])


def test_dates_and_datetimes_are_unchanged():
    assert eval_node(date_identity, [date(2026, 1, 2)]) == [date(2026, 1, 2)]
    assert eval_node(datetime_identity, [datetime(2026, 1, 2, 5)]) == [datetime(2026, 1, 2, 5)]
