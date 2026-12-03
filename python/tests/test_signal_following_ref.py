"""TS-18, REF-WITHDRAWAL: a SIGNAL offered a REF observes the alternative output.

The SIGNAL stays bound to the output a REF designates and is modified exactly
when that output is, a re-point's sample included. When the output stops
showing a value (the REF is empty or invalid, or it moves to an output that
has not published) the SIGNAL reads invalid and unmodified with no delta, and
its node wakes once. A dictionary *follower* of the same output reads the
withdrawal as a modification and reports the removals; the SIGNAL does not.
"""
import pytest

from hgraph import (REF, SIGNAL, TS, TSD, TSL, TSS, TSW, TS_OUT, Null, Size, TimeSeriesReference, compute_node, const,
                    graph, map_, pass_through, switch_)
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


_KEYED = [TSD[int, TS[int]], TSS[int]]
_KEYED_IDS = ["dictionary", "set"]


def _keyed_apps(schema):
    """SIGNAL observers of a REF selecting between two owning keyed outputs."""

    @compute_node
    def owner(action: TS[int], _output: TS_OUT[schema] = None) -> schema:
        # A negative action invalidates the owner in place.
        if action.value < 0:
            _output.invalidate()
            return None
        return {action.value} if schema == TSS[int] else {action.value: 7}

    @compute_node(active=("choice",), valid=("choice",))
    def choose(choice: TS[int], a: REF[schema], b: REF[schema]) -> REF[schema]:
        return a.value if choice.value == 0 else b.value

    @compute_node(valid=())
    def observe(value: SIGNAL) -> TS[object]:
        # The delta is reported by presence: a modified reading has one.
        return value.valid, value.modified, value.delta_value is not None

    @graph
    def parameter(book: schema) -> TS[object]:
        return observe(book)

    @graph
    def branch(book: schema) -> TS[object]:
        return observe(book)

    @graph
    def unused(book: schema) -> TS[object]:
        return observe(book)

    @graph
    def direct(choice: TS[int], a: TS[int], b: TS[int]) -> TS[object]:
        return observe(choose(choice, owner(a), owner(b)))

    @graph
    def through_parameter(choice: TS[int], a: TS[int], b: TS[int]) -> TS[object]:
        return parameter(choose(choice, owner(a), owner(b)))

    @graph
    def through_switch(choice: TS[int], a: TS[int], b: TS[int]) -> TS[object]:
        return switch_(const(True), {True: branch, False: unused}, choose(choice, owner(a), owner(b)))

    return {"direct": direct, "parameter": through_parameter, "nested": through_switch}


@pytest.mark.parametrize("route", ["direct", "parameter", "nested"])
@pytest.mark.parametrize("schema", _KEYED, ids=_KEYED_IDS)
def test_signal_reads_the_invalidation_of_a_selected_keyed_owner_as_unmodified(schema, route):
    # TS-7: the owner invalidates in place; the SIGNAL is the output it
    # observes, so it reads invalid and unmodified (once), and recovers.
    app = _keyed_apps(schema)[route]
    assert eval_node(app, [0, None, None, None, None], [1, None, -1, -1, 2], [5]) == [
        (True, True, True), None, (False, False, False), None, (True, True, True)]


@pytest.mark.parametrize("route", ["direct", "parameter", "nested"])
@pytest.mark.parametrize("schema", _KEYED, ids=_KEYED_IDS)
def test_signal_moved_onto_a_concurrently_invalidated_keyed_owner_reads_unmodified(schema, route):
    # A is valid and selected; B invalidates in the cycle the selection moves
    # to it. B shows no value, so the SIGNAL reads invalid and unmodified and
    # does not report A's removals.
    app = _keyed_apps(schema)[route]
    assert eval_node(app, [0, 1, None, 0], [1, None, None, None], [5, -1]) == [
        (True, True, True), (False, False, False), None, (True, True, True)]


_SAMPLED_CASES = [
    (TS[int], [42, None]),
    (TS[int | None], [Null, None]),
    (TSD[int, TS[int]], [{1: 7}, None]),
    (TSS[int], [{1}, None]),
    (TSW[int, Size[2]], [10, None]),
]
_SAMPLED_IDS = ["scalar", "null", "dictionary", "set", "window"]


def _sampled_observers(schema):
    def canonical(item):
        # Key order and the container type are not part of what is compared.
        if isinstance(item, dict):
            return tuple(sorted((key, canonical(value)) for key, value in item.items()))
        if isinstance(item, (set, frozenset)):
            return tuple(sorted(item))
        return item.tolist() if hasattr(item, "tolist") else item

    @compute_node(valid=())
    def observe(value: SIGNAL) -> TS[object]:
        return value.valid, value.modified, repr(canonical(value.delta_value)), repr(canonical(value.value))

    @graph
    def first(value: schema) -> TS[object]:
        return observe(value)

    @graph
    def second(value: schema) -> TS[object]:
        return observe(value)

    @compute_node
    def publish(value: REF[schema]) -> REF[schema]:
        return value.value

    return observe, first, second, publish


@pytest.mark.parametrize("schema,values", _SAMPLED_CASES, ids=_SAMPLED_IDS)
@pytest.mark.parametrize("bind", ["switch", "reload", "map"])
def test_signal_keeps_the_delta_of_a_sampled_bind_through_a_reference(schema, values, bind):
    # A new switch_ branch, a reload and a new map_ key bind the SIGNAL to an
    # output that is valid and idle: it reads modified with the output's
    # current value as its delta, through a REF exactly as without one.
    _, first, second, publish = _sampled_observers(schema)

    @graph
    def per_key(key: TS[int], value: schema) -> TS[object]:
        return first(value)

    def app_for(through_reference):
        if bind == "map":
            @graph
            def app(keys: TSS[int], source: schema) -> TSD[int, TS[object]]:
                value = publish(source) if through_reference else source
                return map_(per_key, __keys__=keys, value=pass_through(value))
        else:
            @graph
            def app(key: TS[int], source: schema) -> TS[object]:
                value = publish(source) if through_reference else source
                return switch_(key, {0: first, 1: second}, value, reload_on_ticked=bind == "reload")

        return app

    inputs = {"switch": [0, 1], "reload": [0, 0], "map": [{1}, {2}]}[bind]
    plain = eval_node(app_for(False), inputs, values)
    referenced = eval_node(app_for(True), inputs, values)
    # Only the sampled cycle is compared: the first publication reaches a
    # REF-fed SIGNAL in the alternative output's own delta form.
    if bind == "map":
        sampled, expected = referenced[1][2], plain[1][2]
    else:
        sampled, expected = referenced[1], plain[1]
    assert sampled == expected
    assert sampled[:2] == (True, True) and sampled[2] != "None"


Refs = TSD[int, REF[TS[int]]]


@compute_node(valid=("child",))
def _refs(child: REF[TS[int]]) -> Refs:
    return {1: child.value}


@compute_node(active=("choice",), valid=("choice",))
def _publish_refs(choice: TS[int], refs: REF[Refs]) -> REF[Refs]:
    return refs.value if choice.value else TimeSeriesReference.make()


@compute_node(valid=())
def _observe_refs_signal(value: SIGNAL) -> TS[object]:
    return value.valid, value.modified, value.delta_value is not None


@graph
def _refs_parameter(refs: Refs) -> TS[object]:
    return _observe_refs_signal(refs)


@pytest.mark.parametrize("through_parameter", [False, True], ids=["direct", "parameter"])
def test_signal_on_a_reference_to_a_dictionary_of_references_follows_children_and_withdrawal(through_parameter):
    @graph
    def app(choice: TS[int], child: TS[int]) -> TS[object]:
        published = _publish_refs(choice, _refs(child))
        return _refs_parameter(published) if through_parameter else _observe_refs_signal(published)

    # Designate, tick the designated child, withdraw (one wake), stay silent,
    # tick the child while withdrawn (no wake), and recover.
    assert eval_node(app, [1, None, 0, None, None, 1], [7, 8, None, None, 9, None]) == [
        (True, True, True), (True, True, True), (False, False, False), None, None,
        (True, True, True)]
