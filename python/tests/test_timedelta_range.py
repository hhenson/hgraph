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


def test_a_timedelta_scalar_that_does_not_fit_is_refused():
    with pytest.raises(TypeError, match="invalid Python timedelta value"):
        eval_node(hg.throttle, [1], timedelta.max)
