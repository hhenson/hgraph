"""A boolean dictionary that loses its source and gets another one (hgraph#2451)."""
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
