"""TS-18, REF-WITHDRAWAL: a SIGNAL offered a REF observes the alternative output.

The SIGNAL stays bound to the output a REF designates and is modified exactly
when that output is, a re-point's sample included. When the output stops
showing a value (the REF is empty or invalid, or it moves to an output that
has not published) the SIGNAL reads invalid and unmodified with no delta, and
its node wakes once. A dictionary *follower* of the same output reads the
withdrawal as a modification and reports the removals; the SIGNAL does not.
"""
import pytest

from hgraph import (REF, SIGNAL, TS, TSD, TSL, Size, TimeSeriesReference, compute_node, const,
                    graph, switch_)
from hgraph.test import eval_node

Book = TSD[int, TS[int]]

_CHOICE = [0, None, 1, None, 2, None, 0, 2]
_A = [{1: 10}, {1: 11}, None, None, None, None, None, None]
_B = [{5: 50}, None, None, {5: 51}, None, None, None, None]
# (valid, modified, delta): the first selection, a tick of the selected output,
# a re-point sampling a valid output, a tick of the new output, a withdrawal
# (one wake, nothing to read), a quiet cycle, a recovery and a second withdrawal.
_SIGNAL = [(True, True, {"removed": set(), "modified": {1: 10}}),
           (True, True, {"removed": set(), "modified": {1: 11}}),
           (True, True, {"removed": {1}, "modified": {5: 50}}),
           (True, True, {"removed": set(), "modified": {5: 51}}),
           (False, False, None), None,
           (True, True, {"removed": set(), "modified": {1: 11}}),
           (False, False, None)]
# The follower reports the removals of the withdrawn output.
_FOLLOWER = [(True, True, ()), (True, True, ()), (True, True, (1,)), (True, True, ()),
             (False, True, (5,)), None, (True, True, ()), (False, True, (1,))]


@compute_node(active=("choice",), valid=("choice",))
def _choose(choice: TS[int], a: REF[Book], b: REF[Book]) -> REF[Book]:
    if choice.value == 0:
        return a.value
    if choice.value == 1:
        return b.value
    return TimeSeriesReference.make()


@compute_node(valid=())
def _observe_signal(value: SIGNAL) -> TS[object]:
    return value.valid, value.modified, value.delta_value


@compute_node(valid=())
def _observe_book(value: Book) -> TS[object]:
    return value.valid, value.modified, tuple(sorted(value.removed_keys()))


@graph
def _signal_parameter(book: Book) -> TS[object]:
    return _observe_signal(book)


@graph
def _signal_branch(book: Book) -> TS[object]:
    return _observe_signal(book)


@graph
def _unused_branch(book: Book) -> TS[object]:
    return _observe_signal(book)


def _routes(choose):
    @graph
    def direct(choice: TS[int], a: Book, b: Book) -> TS[object]:
        return _observe_signal(choose(choice, a, b))

    @graph
    def parameter(choice: TS[int], a: Book, b: Book) -> TS[object]:
        return _signal_parameter(choose(choice, a, b))

    @graph
    def nested(choice: TS[int], a: Book, b: Book) -> TS[object]:
        return switch_(const(True), {True: _signal_branch, False: _unused_branch},
                       choose(choice, a, b))

    return {"direct": direct, "parameter": parameter, "nested": nested}


_ROUTES = _routes(_choose)


@pytest.mark.parametrize("route", list(_ROUTES))
def test_signal_on_a_dictionary_reference_reads_the_withdrawal_as_unmodified(route):
    assert eval_node(_ROUTES[route], _CHOICE, _A, _B) == _SIGNAL


def test_dictionary_follower_reports_the_withdrawal_the_signal_does_not():
    @graph
    def app(choice: TS[int], a: Book, b: Book) -> TS[object]:
        return _observe_book(_choose(choice, a, b))

    assert eval_node(app, _CHOICE, _A, _B) == _FOLLOWER


@pytest.mark.parametrize("route", list(_ROUTES))
@pytest.mark.parametrize("withdrawal", ["empty", "unpublished"])
def test_every_withdrawal_wakes_once_and_stays_silent_until_recovery(route, withdrawal):
    # 0 designates A; ``withdrawal`` is an empty reference (2) or a move to a
    # dictionary that never publishes (1); repeating it is silent; 0 recovers.
    action = 2 if withdrawal == "empty" else 1
    choice = [0, None, action, action, None, 0, action]
    a = [{1: 10}, None, None, None, None, None, None]
    b = [None] * 7
    first = (True, True, {"removed": set(), "modified": {1: 10}})
    assert eval_node(_ROUTES[route], choice, a, b) == [
        first, None, (False, False, None), None, None, first, (False, False, None)]


@compute_node(valid=())
def _observe_list(value: TSL[TS[int], Size[1]]) -> TS[object]:
    return value.valid, value.modified


@compute_node(valid=())
def _observe_list_signal(value: SIGNAL) -> TS[object]:
    return value.valid, value.modified


@compute_node(active=("choice",), valid=("choice",))
def _designate_child(choice: TS[int], a: REF[TS[int]]) -> TSL[REF[TS[int]], Size[1]]:
    return {0: a.value if choice.value == 0 else TimeSeriesReference.make()}


@pytest.mark.parametrize("observe", [_observe_list, _observe_list_signal], ids=["follower", "signal"])
def test_peered_list_of_references_keeps_its_children_observed(observe):
    # The SIGNAL of a peered list with REF children follows the designated
    # children, as the ordinary list reader does: a target tick after the
    # designation wakes it, and an empty designation reads like the reader's.
    @graph
    def app(choice: TS[int], a: TS[int]) -> TS[object]:
        return observe(_designate_child(choice, a))

    reader = eval_node(_list_reference_app(_observe_list), [0, None, None, 1], [1, None, 2, 3])
    assert reader[2] is not None, "a target tick after the designation wakes the reader"
    assert eval_node(app, [0, None, None, 1], [1, None, 2, 3]) == reader


def _list_reference_app(observe):
    @graph
    def app(choice: TS[int], a: TS[int]) -> TS[object]:
        return observe(_designate_child(choice, a))

    return app
