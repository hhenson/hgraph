"""An extra wake of a generator must not publish its pending value early.

``SCHEDULER`` and ``NODE`` arguments share the generator node's scheduler, so
they can wake it before the value it has yielded is due (reference,
authoring_api.rst, ``generator``).
"""
import hgraph as hg
import pytest

US = hg.MIN_TD


def _run(source):
    """The ticks of ``source`` as ``{offset in microseconds: value}``."""
    rows = hg.eval_node(source) or []
    return {offset: value for offset, value in enumerate(rows) if value is not None}


@pytest.mark.parametrize("tag", [None, "extra"])
def test_a_wake_booked_before_the_first_yield_does_not_publish_early(tag):
    resumed = []

    @hg.generator
    def ticks(scheduler: hg.SCHEDULER = None, clock: hg.CLOCK = None) -> hg.TS[int]:
        scheduler.schedule(3 * US, tag)
        yield 11 * US, 1
        resumed.append(clock.evaluation_time)
        yield 2 * US, 2

    assert _run(ticks) == {11: 1, 13: 2}
    assert resumed == [hg.MIN_ST + 11 * US]


def test_a_wake_booked_between_yields_does_not_publish_early():
    @hg.generator
    def ticks(scheduler: hg.SCHEDULER = None, clock: hg.CLOCK = None) -> hg.TS[int]:
        yield 1 * US, 1
        # An absolute time: a delay would count from the start until hgraph#2327.
        scheduler.schedule(clock.evaluation_time + 2 * US)
        yield 6 * US, 2
        yield clock.evaluation_time + 6 * US, 3

    assert _run(ticks) == {1: 1, 7: 2, 13: 3}


def test_a_wake_at_the_due_time_publishes_once():
    @hg.generator
    def ticks(scheduler: hg.SCHEDULER = None) -> hg.TS[int]:
        scheduler.schedule(4 * US)
        yield 4 * US, 1
        yield 4 * US, 2

    assert _run(ticks) == {4: 1, 8: 2}


def test_a_wake_after_the_last_value_publishes_nothing():
    @hg.generator
    def ticks(scheduler: hg.SCHEDULER = None) -> hg.TS[int]:
        scheduler.schedule(5 * US)
        yield 2 * US, 1

    assert _run(ticks) == {2: 1}


def test_node_notify_before_the_first_yield_does_not_publish_early():
    @hg.generator
    def ticks(node: hg.NODE = None) -> hg.TS[int]:
        node.notify_next_cycle()
        yield 5 * US, 1

    assert _run(ticks) == {5: 1}
