"""A Python duration outside 64-bit microseconds is refused, not wrapped (#2277)."""

from datetime import timedelta

import pytest

import hgraph as hg
from hgraph.test import eval_node

LARGEST = timedelta(microseconds=2**63 - 1)
SMALLEST = timedelta(microseconds=-(2**63))
MICROSECOND = timedelta(microseconds=1)


@hg.graph
def identity(ts: hg.TS[timedelta]) -> hg.TS[timedelta]:
    return ts


@pytest.mark.parametrize(
    "value", [LARGEST, SMALLEST, timedelta(days=106751991), timedelta(days=-106751991), timedelta(0), -MICROSECOND]
)
def test_a_timedelta_that_fits_is_unchanged(value):
    assert eval_node(identity, [value]) == [value]


@pytest.mark.parametrize(
    "value",
    [
        timedelta.max,
        timedelta.min,
        LARGEST + MICROSECOND,
        SMALLEST - MICROSECOND,
        timedelta(days=106751992),
        float("nan"),
        float("inf"),
        float("-inf"),
        1e30,
        2**63 / 1e6,
    ],
)
def test_a_duration_that_does_not_fit_is_refused(value):
    with pytest.raises((RuntimeError, TypeError)):
        eval_node(identity, [value])


class _Fields(timedelta):
    """A timedelta that reports fields Python would have normalised."""

    def __new__(cls, days, seconds, microseconds):
        self = super().__new__(cls)
        self.fields = days, seconds, microseconds
        return self

    days = property(lambda self: self.fields[0])
    seconds = property(lambda self: self.fields[1])
    microseconds = property(lambda self: self.fields[2])


@pytest.mark.parametrize("fields, expected", [
    ((0, 1, -1), timedelta(microseconds=999_999)),
    ((0, -1, 1), timedelta(microseconds=-999_999)),
    ((0, 0, -1), -MICROSECOND),
    ((1, -86_400, 0), timedelta(0)),
    ((0, 0, 2_000_001), timedelta(seconds=2, microseconds=1)),
    # The whole seconds alone do not fit; with the microseconds they do.
    ((106_751_991, 14_455, -300_000), timedelta(days=106_751_991, seconds=14_454, microseconds=700_000)),
])
def test_fields_of_mixed_sign_are_added_up(fields, expected):
    assert eval_node(identity, [_Fields(*fields)]) == [expected]


def test_a_timedelta_scalar_that_does_not_fit_is_refused():
    with pytest.raises(TypeError, match="invalid Python timedelta value"):
        eval_node(hg.throttle, [1], timedelta.max)
