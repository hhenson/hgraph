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


class Held(hg.TimeSeriesSchema):
    s: hg.TSS[int]
    d: DICT
    v: hg.TS[int]


class Outer(hg.TimeSeriesSchema):
    inner: hg.TSB[Held]
    w: hg.TS[int]


HELD, OUTER = hg.TSB[Held], hg.TSB[Outer]
PAIR, GROWING = hg.TSL[SET, hg.Size[2]], hg.TSL[SET, hg.Size[-1]]
_FIRST, _NEXT = {"s": {1, 2}, "d": {1: 1, 2: 2}, "v": 7}, {"s": {2, 3}, "d": {3: 3}}
_FULL, _EMPTY, _LAST = ((1, 2), (1, 2), 7), ((), (), 7), ((2, 3), (3,), 7)


@hg.compute_node(valid=())
def held_state(ts: HELD) -> hg.TS[object]:
    return (tuple(sorted(ts.s.value)) if ts.s.valid else None, tuple(sorted(ts.d.keys())) if ts.d.valid else None,
            ts.v.value if ts.v.valid else None)


@hg.compute_node(valid=())
def outer_state(ts: OUTER) -> hg.TS[object]:
    return (tuple(sorted(ts.inner.s.value)), tuple(sorted(ts.inner.d.keys())), ts.inner.v.value)


def list_state(shape):
    @hg.compute_node(valid=())
    def state(ts: shape) -> hg.TS[object]:
        return tuple(tuple(sorted(child.value)) for child in ts.values())

    return state


def loop(shape):
    def through(x):
        back = hg.feedback(shape)
        back(x)
        return back()

    return through


# The second number is how many cycles the operator runs behind its input.
FORWARDING = {
    "pass_through_node": (lambda shape: hg.pass_through_node, 0),
    "filter_": (lambda shape: lambda x: hg.filter_(hg.const(True), x), 0),
    "throttle": (lambda shape: lambda x: hg.throttle(x, hg.const(hg.MIN_TD)), 0),
    "gate": (lambda shape: lambda x: hg.gate(hg.const(True), x), 0),
    "take": (lambda shape: lambda x: hg.take(x, 100), 0),
    "freeze": (lambda shape: lambda x: hg.freeze(hg.const(False), x), 0),
    "lag": (lambda shape: lambda x: hg.lag(x, hg.MIN_TD), 1),
    "feedback": (loop, 1),
}


@pytest.mark.parametrize("name", FORWARDING)
@pytest.mark.parametrize(("shape", "state", "first", "second", "expected"), [
    (HELD, held_state, _FIRST, _NEXT, (_FULL, _EMPTY, _LAST)),
    (OUTER, outer_state, {"inner": _FIRST, "w": 1}, {"inner": _NEXT}, (_FULL, _EMPTY, _LAST)),
    (PAIR, list_state(PAIR), {0: {1, 2}, 1: {7}}, {0: {2, 3}}, (((1, 2), (7,)), ((), ()), ((2, 3), ()))),
    (GROWING, list_state(GROWING), {0: {1, 2}, 1: {7}}, {0: {2, 3}, 1: {8}},
     (((1, 2), (7,)), ((), ()), ((2, 3), (8,)))),
], ids=["bundle", "nested-bundle", "list", "growing-list"])
def test_members_in_a_bundle_or_list_go_with_its_source(name, shape, state, first, second, expected):
    """Values and cycles of released hgraph 0.5.41, which has no growing list (hgraph#2490)."""
    make, behind = FORWARDING[name]
    op = make(shape)

    @hg.graph
    def g(k: hg.TS[int], d: hg.TSD[int, shape]) -> hg.TS[object]:
        return state(op(d[k]))

    out = eval_node(g, [0], gap(first, second) + [None])
    assert {i: v for i, v in enumerate(out) if v is not None} == {
        cycle + behind: value for cycle, value in zip((0, 2, 4), expected)}


@pytest.mark.parametrize("name", FORWARDING)
def test_a_lost_bundle_inside_a_valid_one_gives_up_its_members(name):
    make, behind = FORWARDING[name]
    op = make(OUTER)

    @hg.graph
    def g(k: hg.TS[int], d: hg.TSD[int, HELD], w: hg.TS[int]) -> hg.TS[object]:
        return outer_state(op(OUTER.from_ts(inner=d[k], w=w)))

    out = eval_node(g, [0], gap(_FIRST, _NEXT) + [None], [1])
    assert {i: v for i, v in enumerate(out) if v is not None} == {
        cycle + behind: value for cycle, value in zip((0, 2, 4), (_FULL, _EMPTY, _LAST))}


def test_a_filter_that_opens_after_the_loss_empties_a_bundle():
    @hg.graph
    def g(k: hg.TS[int], d: hg.TSD[int, HELD], on: hg.TS[bool]) -> hg.TS[object]:
        return held_state(hg.filter_(on, d[k]))

    assert eval_node(g, [0], gap(_FIRST, _NEXT), [True, False, None, True, None]) == [_FULL, None, None, _EMPTY, _LAST]


@hg.compute_node
def pick(first: hg.TS[bool], a: hg.REF[hg.TIME_SERIES_TYPE], b: hg.REF[hg.TIME_SERIES_TYPE]) -> hg.REF[hg.TIME_SERIES_TYPE]:
    return a.value if first.value else b.value


@hg.compute_node
def nth(ts: hg.TS[int], count: hg.STATE = None) -> hg.TS[int]:
    count.n = getattr(count, "n", 0) + 1
    return ts.value * 100 + count.n


@hg.compute_node
def without_three(ts: SET) -> SET:
    if 3 not in ts.value:
        return ts.delta_value


@hg.graph
def open_filter(ts: SET) -> SET:
    return hg.filter_(hg.const(True), ts)


@hg.graph
def copies(ts: hg.TSD[int, SET]) -> hg.TSD[int, SET]:
    return hg.map_(hg.pass_through_node, ts)


INTS, SETS = hg.TSD[int, hg.TS[int]], hg.TSD[int, SET]


@pytest.mark.parametrize(("shape", "child", "first", "second", "expected"), [
    (SETS, hg.pass_through_node, {8: {1, 2}, 9: {4}}, {8: {2, 3}}, {8: {2, 3}}),
    (SETS, hg.pass_through_node, {9: {4}, 8: {1, 2}}, {8: {2, 3}, 9: {5}}, {8: {2, 3}, 9: {5}}),
    (SETS, hg.pass_through_node, {8: {1, 2}, 9: {4}}, {8: set()}, {8: set()}),
    (SETS, open_filter, {8: {1, 2}, 9: {4}}, {8: {2, 3}}, {8: {2, 3}}),
    (SETS, without_three, {8: {1, 2}, 9: {4}}, {8: {2, 3}}, {8: {1, 2}}),
    (hg.TSD[int, DICT], hg.pass_through_node, {8: {1: 1, 2: 2}, 9: {4: 4}}, {8: {2: 2, 3: 3}}, {8: {2: 2, 3: 3}}),
    (hg.TSD[int, SETS], copies, {7: {8: {1, 2}, 9: {4}}}, {7: {8: {2, 3}}}, {7: {8: {2, 3}}}),
    (INTS, nth, {8: 1, 9: 4}, {8: 2}, {8: 202}),
    (INTS, nth, {9: 4, 8: 1}, {8: 2, 9: 5}, {8: 202, 9: 502}),
], ids=["key-goes", "keys-swap-slots", "to-empty", "filter", "quiet-child", "dictionary", "two-levels", "state",
        "state-swapped"])
def test_a_mapped_key_in_both_sources_keeps_its_child(shape, child, first, second, expected):
    """The values are those of released hgraph 0.5.41 (hgraph#2483)."""
    @hg.sink_node
    def show(ts: shape):
        seen.append(ts.value)

    @hg.graph
    def g(select: hg.TS[bool], a: shape, b: shape):
        show(hg.map_(child, pick(select, a, b)))

    seen = []
    eval_node(g, [True, None, False], [first], [second])
    assert seen[-1] == expected


@pytest.mark.parametrize("first", [{1: 1, 2: 2, 3: 3}, {2: 2, 1: 1}], ids=["key-goes", "keys-swap-slots"])
def test_a_kept_child_follows_the_new_source_when_another_one_raises(first):
    @hg.compute_node
    def twice(x: hg.TS[int]) -> hg.TS[int]:
        if x.value < 0:
            raise ValueError("negative")
        return x.value * 2

    @hg.graph
    def body(select: hg.TS[bool], a: INTS, b: INTS) -> INTS:
        return hg.map_(twice, pick(select, a, b))

    @hg.graph
    def g(select: hg.TS[bool], a: INTS, b: INTS) -> hg.TSB[hg.TryExceptResult[INTS]]:
        return hg.try_except(body, select, a, b)

    # Key 1 raises in the move. Key 2 then ticks in the new source, and in the old one.
    out = eval_node(g, [True, False], [first, None, None, {2: 3}], [{1: -1, 2: 20}, None, {2: 21}])
    assert "exception" in out[1]
    assert out[2:] == [{"out": {2: 42}}, None]
