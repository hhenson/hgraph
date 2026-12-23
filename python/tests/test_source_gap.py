"""A set or dictionary that loses its source and gets another one (hgraph#2451, hgraph#2461)."""
import pytest

import hgraph as hg
from hgraph.nodes import keys_where_true, where_true
from hgraph.test import eval_node


@hg.compute_node(valid=())
def members(ts: hg.TSS[int]) -> hg.TS[object]:
    return tuple(sorted(ts.value))


@hg.compute_node(valid=())
def bool_keys(ts: hg.TSD[int, hg.TS[bool]]) -> hg.TS[object]:
    return tuple(sorted(ts.keys()))


def last(graph, *series):
    return [value for value in eval_node(graph, [0], *series) if value is not None][-1]


def gap(first, second):
    """Key 0 goes, and comes back with other contents."""
    return [{0: first}, None, {0: hg.REMOVE}, None, {0: second}]


@pytest.mark.parametrize(("first", "second", "expected"), [
    ({1: True, 2: True}, {2: True, 3: True}, (2, 3)),
    ({1: True, 2: True}, {2: False, 3: True}, (3,)),
    ({1: True, 2: True}, {}, ()),
])
def test_boolean_filters_drop_the_old_source_s_keys(first, second, expected):
    @hg.graph
    def key_set(k: hg.TS[int], d: hg.TSD[int, hg.TSD[int, hg.TS[bool]]]) -> hg.TS[object]:
        return members(keys_where_true[int](d[k]))

    @hg.graph
    def dictionary(k: hg.TS[int], d: hg.TSD[int, hg.TSD[int, hg.TS[bool]]]) -> hg.TS[object]:
        return bool_keys(where_true[int](d[k]))

    assert last(key_set, gap(first, second)) == expected
    assert last(dictionary, gap(first, second)) == expected


def test_boolean_filters_accept_a_generic_key():
    @hg.graph
    def g(d: hg.TSD[str, hg.TS[bool]]) -> hg.TSS[str]:
        return hg.union(keys_where_true(d), where_true(d).key_set)

    assert eval_node(g, [{"a": True, "b": False}, {"a": False, "b": True}]) == [
        {"a"}, {"b", hg.Removed("a")}]


@pytest.mark.parametrize(("op", "first", "second", "scalars", "expected"), [
    # The one member the move removes is the scalar, which keeps it (hgraph#2524).
    (lambda s, x: s + x, {9}, {3}, [5, 9], (3, 5, 9)),
    (lambda s, x: s + x, {8, 9}, {3}, [5, 9], (3, 5, 9)),
    (lambda s, x: s + x, {8}, {3}, [5, 9], (3, 5, 9)),
    (lambda s, x: s - x, {9}, {3}, [5, 9], (3,)),
])
def test_a_direct_move_keeps_the_members_of_earlier_scalars(op, first, second, scalars, expected):
    @hg.graph
    def g(k: hg.TS[int], d: hg.TSD[int, hg.TSS[int]], x: hg.TS[int]) -> hg.TS[object]:
        return members(op(d[k], x))

    assert eval_node(g, [1, None, 2], [{1: first, 2: second}], scalars)[-1] == expected


SET, DICT, FLAGS = hg.TSS[int], hg.TSD[int, hg.TS[int]], hg.TSD[int, hg.TS[bool]]
_SETS = [{0: {1, 2}}, None, {0: hg.REMOVE}, None, {0: {2, 3}}]
_DICTS = [{0: {1: 1, 2: 2}}, None, {0: hg.REMOVE}, None, {0: {2: 2, 3: 3}}]
_FLAGS = [{0: {1: True, 2: True}}, None, {0: hg.REMOVE}, None, {0: {2: True, 3: True}}]


def held(shape, op, source, other=None, other_type=hg.TS[int]):
    """What ``op(d[0])`` holds after each cycle in which it ticks. d[0] goes in cycle 2."""

    @hg.compute_node
    def content(ts: hg.TIME_SERIES_TYPE) -> hg.TS[object]:
        return ts.value

    @hg.graph
    def alone(k: hg.TS[int], d: hg.TSD[int, shape]) -> hg.TS[object]:
        return content(op(d[k]))

    @hg.graph
    def paired(k: hg.TS[int], d: hg.TSD[int, shape], x: other_type) -> hg.TS[object]:
        return content(op(d[k], x))

    out = eval_node(alone, [0], source) if other is None else eval_node(paired, [0], source, other)
    return {cycle: value for cycle, value in enumerate(out) if value is not None}


@pytest.mark.parametrize(("shape", "op", "source", "expected"), [
    (SET, hg.dedup, _SETS, {0: {1, 2}, 2: set(), 4: {2, 3}}),
    (SET, lambda x: x + hg.const(9), _SETS, {0: {1, 2, 9}, 2: {9}, 4: {2, 3, 9}}),
    (SET, lambda x: x - hg.const(2), _SETS, {0: {1}, 2: set(), 4: {3}}),
    (FLAGS, lambda x: keys_where_true(x), _FLAGS, {0: {1, 2}, 2: set(), 4: {2, 3}}),
    (FLAGS, lambda x: where_true(x), _FLAGS,
     {0: {1: True, 2: True}, 2: {}, 4: {2: True, 3: True}}),
], ids=["dedup", "set-plus-item", "set-minus-item", "keys_where_true", "where_true"])
def test_members_go_with_their_source(shape, op, source, expected):
    """The values and cycles are those of released hgraph 0.5.41 (hgraph#2461)."""
    assert held(shape, op, source) == expected


@pytest.mark.parametrize("op", [lambda x, y: hg.difference(y, x), lambda x, y: y - x], ids=["difference", "minus"])
def test_a_dictionary_difference_takes_a_lost_operand_as_empty(op):
    """As released hgraph 0.5.41, also for a key that lhs sets meanwhile (hgraph#2461)."""
    everything = {1: 1, 2: 2, 3: 3}
    assert held(DICT, op, _DICTS, [everything], DICT) == {0: {3: 3}, 2: everything, 4: {1: 1}}
    assert held(DICT, op, _DICTS, [everything, None, None, {1: 9, 5: 5}], DICT) == {
        0: {3: 3}, 2: everything, 3: {1: 9, 2: 2, 3: 3, 5: 5}, 4: {1: 9, 5: 5}}


def test_a_dictionary_difference_empties_when_its_first_operand_goes():
    assert held(DICT, lambda x, y: x - y, _DICTS, [{2: 0}], DICT) == {0: {1: 1}, 2: {}, 4: {3: 3}}


@pytest.mark.parametrize(("shape", "source", "first", "empty"), [
    (SET, _SETS, {1, 2}, set()), (DICT, _DICTS, {1: 1, 2: 2}, {})], ids=["set", "dict"])
@pytest.mark.parametrize(("quiet", "open_"), [(1, True), (2, False), (4, False)])
def test_take_by_time_is_frozen_once_the_span_is_over(shape, source, first, empty, quiet, open_):
    """The span ends without a tick, so the loss is the first thing the node sees after it (hgraph#2608)."""
    series = [source[0]] + [None] * quiet + [{0: hg.REMOVE}, None, source[4]]

    actual = held(shape, lambda x: hg.take(x, 2 * hg.MIN_TD), series)

    assert actual == ({0: first, quiet + 1: empty} if open_ else {0: first})


def test_a_dictionary_difference_still_waits_for_both_operands_once():
    @hg.graph
    def g(x: DICT, y: DICT) -> DICT:
        return x - y

    assert eval_node(g, [{1: 1, 2: 2}, None, None], [None, None, {2: 0}]) == [None, None, {1: 1}]


@pytest.mark.parametrize(("op", "scalars", "expected"), [
    # 0.5.41 keeps the earlier 8 in cycle 4: accepted, see hgraph#2451.
    (lambda s, x: s + x, [8, None, None, 9], {0: {1, 2, 8}, 2: {8}, 3: {8, 9}, 4: {2, 3, 9}}),
    (lambda s, x: s - x, [1, None, None, 3], {0: {2}, 2: set(), 4: {2}}),
    # Only the item runs the node here, so the loss shows at its next tick.
    (lambda s, x: hg.passive(s) + x, [8, None, None, 9, 9], {0: {1, 2, 8}, 3: {8, 9}, 4: {2, 3, 8, 9}}),
    (lambda s, x: hg.passive(s) - x, [1, None, None, 3, 3], {0: {2}, 3: set(), 4: {2}}),
], ids=["plus", "minus", "passive-plus", "passive-minus"])
def test_an_item_that_changes_while_the_set_has_no_source(op, scalars, expected):
    assert held(SET, op, _SETS, scalars) == expected


def test_a_set_plus_an_item_waits_for_a_first_source():
    assert held(SET, lambda s, x: s + x, _SETS, [None, None, None, 8]) == {4: {2, 3, 8}}
