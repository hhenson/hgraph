"""TS-18, REF-WITHDRAWAL: a SIGNAL offered a REF observes the alternative output.

The SIGNAL stays bound to the output a REF designates and is modified exactly
when that output is, a re-point's sample included. When the REF is withdrawn
the output shows no value: the SIGNAL reads invalid and unmodified with no
delta, and its node wakes once. A dictionary *follower* of the same output
reads the withdrawal as a modification, because it reports the removals; the
SIGNAL does not.
"""
from hgraph import (REF, SIGNAL, TS, TSD, TimeSeriesReference, compute_node, const, graph,
                    switch_)
from hgraph.test import eval_node

Book = TSD[int, TS[int]]

_CHOICE = [0, None, 1, None, 2, None, 0, 2]
_A = [{1: 10}, {1: 11}, None, None, None, None, None, None]
_B = [{5: 50}, None, None, {5: 51}, None, None, None, None]
# (valid, modified): the first selection, a tick of the selected output, a
# re-point sampling a valid output, a tick of the new output, a withdrawal
# (one wake, nothing to read), a quiet cycle, a recovery and a second withdrawal.
_SIGNAL = [(True, True), (True, True), (True, True), (True, True),
           (False, False), None, (True, True), (False, False)]
_FOLLOWER = [(True, True), (True, True), (True, True), (True, True),
             (False, True), None, (True, True), (False, True)]


@compute_node(active=("choice",), valid=("choice",))
def _choose(choice: TS[int], a: REF[Book], b: REF[Book]) -> REF[Book]:
    if choice.value == 0:
        return a.value
    if choice.value == 1:
        return b.value
    return TimeSeriesReference.make()


@compute_node(valid=())
def _observe_signal(value: SIGNAL) -> TS[tuple[bool, bool]]:
    return value.valid, value.modified


@compute_node(valid=())
def _observe_book(value: Book) -> TS[tuple[bool, bool]]:
    return value.valid, value.modified


@graph
def _signal_parameter(book: Book) -> TS[tuple[bool, bool]]:
    return _observe_signal(book)


@graph
def _signal_branch(book: Book) -> TS[tuple[bool, bool]]:
    return _observe_signal(book)


@graph
def _unused_branch(book: Book) -> TS[tuple[bool, bool]]:
    return _observe_signal(book)


def test_signal_on_a_dictionary_reference_reads_the_withdrawal_as_unmodified():
    @graph
    def app(choice: TS[int], a: Book, b: Book) -> TS[tuple[bool, bool]]:
        return _observe_signal(_choose(choice, a, b))

    assert eval_node(app, _CHOICE, _A, _B) == _SIGNAL


def test_signal_through_a_dictionary_graph_parameter_matches_the_direct_binding():
    @graph
    def app(choice: TS[int], a: Book, b: Book) -> TS[tuple[bool, bool]]:
        return _signal_parameter(_choose(choice, a, b))

    assert eval_node(app, _CHOICE, _A, _B) == _SIGNAL


def test_signal_through_a_nested_graph_parameter_matches_the_direct_binding():
    @graph
    def app(choice: TS[int], a: Book, b: Book) -> TS[tuple[bool, bool]]:
        return switch_(const(True), {True: _signal_branch, False: _unused_branch},
                       _choose(choice, a, b))

    assert eval_node(app, _CHOICE, _A, _B) == _SIGNAL


def test_dictionary_follower_reports_the_withdrawal_the_signal_does_not():
    @graph
    def app(choice: TS[int], a: Book, b: Book) -> TS[tuple[bool, bool]]:
        return _observe_book(_choose(choice, a, b))

    assert eval_node(app, _CHOICE, _A, _B) == _FOLLOWER
