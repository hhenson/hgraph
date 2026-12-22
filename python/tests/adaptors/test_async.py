import pytest

from hgraph import REMOVE_IF_EXISTS
from hgraph.adaptors._async import KeyedAsyncState


@pytest.mark.parametrize("attached_late", [False, True])
def test_replies_and_removals_are_sent_in_order_under_the_lock(attached_late):
    state = KeyedAsyncState()
    # A send outside the lock lets a removal overtake the reply it removes.
    sent = []

    def sender(delta):
        sent.append((delta, state.lock.locked()))

    if not attached_late:
        state.attach(sender)
    generation = state.begin(1)
    state.publish(1, generation, "reply")
    state.cancel(1)
    state.publish(1, generation, "late")
    if attached_late:
        state.attach(sender)
    assert sent == [({1: "reply"}, True), ({1: REMOVE_IF_EXISTS}, True)]


def test_cancel_before_the_first_reply_sends_nothing():
    state = KeyedAsyncState()
    sent = []
    state.attach(sent.append)
    generation = state.begin(1)
    state.cancel(1)
    state.publish(1, generation, "late")
    state.cancel(2)
    assert sent == []


def test_a_cancelled_key_is_forgotten_and_its_generation_is_not_reused():
    state = KeyedAsyncState()
    sent = []
    state.attach(sent.append)
    first = state.begin(1)
    state.cancel(1)
    assert not state.generations
    second = state.begin(1)
    state.publish(1, first, "late")
    state.publish(1, second, "reply")
    assert sent == [{1: "reply"}]
