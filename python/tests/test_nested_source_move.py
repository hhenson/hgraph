"""What an inner set or dictionary reports when the outer dictionary moves to
another source (TS-14, TS-15, hgraph_spec#195; hgraph#2462)."""

import json
from datetime import datetime

import pytest

import hgraph as h
from hgraph import (
    MIN_TD,
    REF,
    REMOVE,
    TS,
    TSB,
    TSD,
    TSL,
    TSS,
    Size,
    TimeSeriesSchema,
    compute_node,
    const,
    feedback,
    graph,
    map_,
    sink_node,
)
from hgraph.test import eval_node

SET = TSD[int, TSS[int]]
DICT = TSD[int, TSD[int, TS[int]]]
DEEP = TSD[int, TSD[int, TSS[int]]]


class Item(TimeSeriesSchema):
    members: TSS[int]
    count: TS[int]


BUNDLE = TSD[int, TSB[Item]]
LIST = TSD[int, TSL[TSS[int], Size[2]]]
GROWING = TSD[int, TSL[TS[int], Size[-1]]]
GROWING_SETS = TSD[int, TSL[TSS[int], Size[-1]]]

# The first source's value, the second's, and what a copy shows after the move.
# Equal values at an inner key show that a kept child is not lost.
MOVES = {
    "set": (SET, {7: {1, 2}}, {7: {2, 3}}, {7: {2, 3}}),
    "dictionary": (DICT, {7: {1: 10, 2: 20}}, {7: {2: 20, 3: 30}}, {7: {2: 20, 3: 30}}),
    "bundle": (
        BUNDLE,
        {7: {"members": {1, 2}, "count": 2}},
        {7: {"members": {2, 3}, "count": 3}},
        {7: {"members": {2, 3}, "count": 3}},
    ),
    "list": (LIST, {7: ({1, 2}, {5})}, {7: ({2, 3}, {5, 6})}, {7: ({2, 3}, {5, 6})}),
    "two levels": (DEEP, {7: {8: {1, 2}, 9: {4}}}, {7: {8: {2, 3}}}, {7: {8: {2, 3}}}),
    "shorter list": (GROWING, {7: (10, 20)}, {7: (30,)}, {7: (30,)}),
    "longer list": (GROWING, {7: (10,)}, {7: (10, 20)}, {7: (10, 20)}),
}

# A later change of the second source, for a lag that waits for the next tick.
LATER = {
    "set": {7: {4}},
    "dictionary": {7: {2: 21}},
    "bundle": {7: {"count": 4}},
    "list": {7: {1: {7}}},
    "two levels": {7: {8: {4}}},
    "shorter list": {7: {0: 31}},
    "longer list": {7: {0: 11}},
}


def _pick(tp):
    @compute_node
    def pick(first: TS[bool], a: REF[tp], b: REF[tp]) -> REF[tp]:
        return a.value if first.value else b.value

    return pick


def _python_copy(tp):
    @compute_node
    def python_copy(ts: tp) -> tp:
        return ts.delta_value

    return python_copy


def _feedback(tp):
    @graph
    def through_feedback(ts: tp) -> tp:
        fb = feedback(tp)
        fb(ts)
        return fb()

    return through_feedback


NODES = {
    "pass_through_node": lambda tp: h.pass_through_node,
    "lag by time": lambda tp: lambda ts: h.lag(ts, MIN_TD),
    "lag by ticks": lambda tp: lambda ts: h.lag(ts, 1),
    "gate": lambda tp: lambda ts: h.gate(const(True), ts),
    "filter_": lambda tp: lambda ts: h.filter_(const(True), ts),
    "throttle": lambda tp: lambda ts: h.throttle(ts, const(MIN_TD)),
    "take": lambda tp: lambda ts: h.take(ts, 100),
    "drop": lambda tp: lambda ts: h.drop(ts, 1),
    "feedback": _feedback,
    "python": _python_copy,
    "dedup": lambda tp: h.dedup,
}


def _plain(value):
    if isinstance(value, (set, frozenset)):
        return set(value)
    if hasattr(value, "items"):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, tuple):
        return tuple(_plain(v) for v in value)
    return value


def _last_value(tp, node, first, second, *, selector=(True, None, False), ticks_a=None, ticks_b=None):
    seen = []

    @sink_node
    def show(ts: tp):
        seen.append(_plain(ts.value))

    @graph
    def g(first: TS[bool], a: tp, b: tp):
        show(node(_pick(tp)(first, a, b)))

    eval_node(g, list(selector), ticks_a or [first], ticks_b or [second])
    return seen[-1]


# ``dedup`` has no overload for a growing list.
@pytest.mark.parametrize(
    "shape, node",
    [(shape, node) for shape in MOVES for node in NODES if (node, MOVES[shape][0]) != ("dedup", GROWING)],
)
def test_a_copy_follows_the_move(node, shape):
    tp, first, second, expected = MOVES[shape]
    if node == "drop":
        # ``drop`` leaves out the first tick, so it starts at the second.
        first_ticks = [first, first]
        assert _last_value(tp, NODES[node](tp), first, second, ticks_a=first_ticks) == expected
    elif node == "lag by ticks":
        # The move leaves on the tick after it.
        later = [second, None, None, LATER[shape]]
        assert _last_value(tp, NODES[node](tp), first, second, ticks_b=later) == expected
    else:
        assert _last_value(tp, NODES[node](tp), first, second) == expected


@pytest.mark.parametrize("shape", ["set", "dictionary"])
@pytest.mark.parametrize("operator", ["union", "symmetric_difference"])
def test_dictionary_set_operators_follow_the_move(operator, shape):
    tp, first, second, expected = MOVES[shape]
    other = {9: {9}} if shape == "set" else {9: {9: 9}}
    result = _last_value(tp, lambda ts: getattr(h, operator)(ts, const(other, tp)), first, second)
    assert result == {**expected, **other}


@pytest.mark.parametrize("shape", ["set", "dictionary"])
def test_dictionary_difference_and_intersection_follow_the_move(shape):
    tp, first, second, expected = MOVES[shape]
    absent = {9: {9}} if shape == "set" else {9: {9: 9}}
    assert _last_value(tp, lambda ts: h.difference(ts, const(absent, tp)), first, second) == expected
    assert _last_value(tp, lambda ts: h.intersection(ts, const(first, tp)), first, second) == expected


def test_make_tsd_follows_the_move():
    outer = TSD[int, SET]
    seen = []

    @sink_node
    def show(ts: outer):
        seen.append(_plain(ts.value))

    @graph
    def g(first: TS[bool], a: SET, b: SET):
        show(h.make_tsd(const(5), _pick(SET)(first, a, b)))

    eval_node(g, [True, None, False], [{7: {1, 2}}], [{7: {2, 3}}])
    assert seen[-1] == {5: {7: {2, 3}}}


def _reads(tp, read, a, b, selector=(True, None, False), make=None):
    """What ``read`` returns each time ``ts`` ticks."""
    seen = []

    @sink_node(valid=())
    def look(ts: tp):
        seen.append(read(ts))

    @graph
    def g(first: TS[bool], a: tp, b: tp):
        look(_pick(tp)(first, a, make(b) if make else b))

    eval_node(g, list(selector), a, b)
    return seen


def _set_change(ts):
    return set(ts.added()), set(ts.removed())


def test_inner_set_change():
    seen = _reads(SET, lambda ts: _set_change(ts[7]), [{7: {1, 2}}], [{7: {2, 3}}])
    assert seen == [({1, 2}, set()), ({3}, {1})]


def test_inner_set_delta_value():
    seen = _reads(SET, lambda ts: (ts[7].delta_value, ts.delta_value[7]), [{7: {1, 2}}], [{7: {2, 3}}])
    for delta in seen[-1]:
        assert (set(delta.added), set(delta.removed)) == ({3}, {1})


def test_inner_dictionary_change():
    def read(ts):
        inner = ts[7]
        return (
            set(inner.added_keys()),
            set(inner.removed_keys()),
            set(inner.modified_keys()),
            {k: v.value for k, v in inner.removed_items()},
            dict(inner.delta_value),
        )

    seen = _reads(DICT, read, [{7: {1: 10, 2: 20}}], [{7: {2: 20, 3: 30}}])
    assert seen[-1] == ({3}, {1}, {2, 3}, {1: 10}, {2: 20, 3: 30, 1: h.REMOVE})


@pytest.mark.parametrize(
    "tp, first, second, inner",
    [
        (BUNDLE, {7: {"members": {1, 2}, "count": 2}}, {7: {"members": {2, 3}, "count": 3}}, lambda ts: ts[7].members),
        (LIST, {7: ({1, 2}, {5})}, {7: ({2, 3}, {5})}, lambda ts: ts[7][0]),
        (DEEP, {7: {8: {1, 2}}}, {7: {8: {2, 3}}}, lambda ts: ts[7][8]),
    ],
    ids=["bundle", "list", "two levels"],
)
def test_change_below_a_key(tp, first, second, inner):
    assert _reads(tp, lambda ts: _set_change(inner(ts)), [first], [second])[-1] == ({3}, {1})


def test_a_key_only_the_new_source_has():
    seen = _reads(SET, lambda ts: {k: _set_change(v) for k, v in ts.items()}, [{7: {1}}], [{7: {1}, 8: {1, 2}}])
    assert seen[-1] == {7: (set(), set()), 8: ({1, 2}, set())}


def test_a_key_only_the_old_source_has():
    seen = _reads(SET, lambda ts: (dict(ts.delta_value), set(ts.removed_keys())), [{7: {1}, 8: {4}}], [{7: {1}}])
    delta, removed = seen[-1]
    assert removed == {8}
    assert delta[8] is h.REMOVE


def test_the_same_members_on_both_sides():
    seen = _reads(SET, lambda ts: (set(ts.modified_keys()), _set_change(ts[7])), [{7: {1, 2}}], [{7: {1, 2}}])
    assert seen[-1] == ({7}, (set(), set()))


def test_the_old_source_changes_in_the_cycle_of_the_move():
    # The input showed {1, 2}. It never showed 4, and it did show 1.
    old = [{7: {1, 2}}, None, {7: {4, h.Removed(1)}}]
    assert _reads(SET, lambda ts: _set_change(ts[7]), old, [{7: {2, 3}}])[-1] == ({3}, {1})


def test_the_old_source_drops_the_key_in_the_cycle_of_the_move():
    old = [{7: {1, 2}}, None, {7: h.REMOVE}]
    assert _reads(SET, lambda ts: _set_change(ts[7]), old, [{7: {2, 3}}])[-1] == ({3}, {1})


def test_the_new_source_changes_in_the_cycle_of_the_move():
    # Its own removal of 9 is no news: the input never showed 9.
    new = [{7: {2, 9}}, None, {7: {3, h.Removed(9)}}]
    assert _reads(SET, lambda ts: _set_change(ts[7]), [{7: {1, 2}}], new)[-1] == ({3}, {1})


def test_moving_back_and_an_ordinary_tick_after_the_move():
    seen = _reads(
        SET,
        lambda ts: _set_change(ts[7]),
        [{7: {1, 2}}],
        [{7: {2, 3}}, None, None, {7: {4}}],
        selector=(True, None, False, None, True),
    )
    assert seen == [({1, 2}, set()), ({3}, {1}), ({4}, set()), ({1}, {3, 4})]


def _never(value):
    @compute_node
    def silent(ts: value) -> value:
        return None

    @graph
    def all_silent(ts: TSD[int, value]) -> TSD[int, value]:
        return map_(silent, ts)

    return all_silent


def _no_value_reads(inner):
    def read(ts):
        child = inner(ts)
        return child.valid, child.modified, _set_change(child), list(ts.modified_keys()), ts.delta_value

    return read


# The key stays and the new source's child there has no value: the three rows of
# hgraph_spec#195, comment 114821.
def test_a_set_without_a_value_reports_its_members_removed():
    read = _no_value_reads(lambda ts: ts[7])
    valid, modified, change, keys, outer = _reads(SET, read, [{7: {1, 2}}], [{7: {2}}], make=_never(TSS[int]))[-1]
    assert (valid, modified, change, keys) == (False, True, (set(), {1, 2}), [7])
    assert set(outer[7].removed) == {1, 2}


def test_a_dictionary_without_a_value_reports_its_keys_removed():
    def read(ts):
        child = ts[7]
        return child.valid, child.modified, set(child.removed_keys()), ts.delta_value

    result = _reads(DICT, read, [{7: {1: 10, 2: 20}}], [{7: {2: 20}}], make=_never(TSD[int, TS[int]]))[-1]
    assert result == (False, True, {1, 2}, {7: {1: REMOVE, 2: REMOVE}})


@pytest.mark.parametrize(
    "tp, first, second, inner, carried",
    [
        (BUNDLE, {7: {"members": {1, 2}, "count": 2}}, {7: {"count": 5}},
         lambda ts: ts[7].members, lambda delta: (delta["members"], delta["count"])),
        (LIST, {7: ({1, 2}, {5})}, {7: {1: {5}}}, lambda ts: ts[7][0], lambda delta: (delta[0], 5)),
    ],
    ids=["bundle", "list"],
)
def test_a_parent_with_a_value_carries_the_removals(tp, first, second, inner, carried):
    valid, modified, change, keys, outer = _reads(tp, _no_value_reads(inner), [first], [second])[-1]
    assert (valid, modified, change, keys) == (False, True, (set(), {1, 2}), [7])
    members, other = carried(outer[7])
    assert (set(members.removed), other) == ({1, 2}, 5)


@pytest.mark.parametrize(
    "tp, value, first, second, inner",
    [
        (BUNDLE, TSB[Item], {7: {"members": {1, 2}, "count": 2}}, {7: {"count": 1}}, lambda ts: ts[7].members),
        (LIST, TSL[TSS[int], Size[2]], {7: ({1, 2}, {5})}, {7: ({2}, {5})}, lambda ts: ts[7][0]),
    ],
    ids=["bundle", "list"],
)
def test_a_parent_without_a_value_reports_nothing(tp, value, first, second, inner):
    make = _never(value)
    valid, modified, change, keys, outer = _reads(tp, _no_value_reads(inner), [first], [second], make=make)[-1]
    assert (valid, modified, change, keys, outer) == (False, False, (set(), set()), [], {})
    parent = _reads(tp, lambda ts: (ts[7].valid, ts[7].modified, ts[7].delta_value), [first], [second], make=make)[-1]
    assert parent == (False, False, None)


@pytest.mark.parametrize(
    "tp, value, first, second, expected",
    [
        (SET, TSS[int], {7: {1, 2}}, {7: {2}}, {7: set()}),
        (BUNDLE, None, {7: {"members": {1, 2}, "count": 2}}, {7: {"count": 5}}, {7: {"members": set(), "count": 5}}),
        (BUNDLE, TSB[Item], {7: {"members": {1, 2}, "count": 2}}, {7: {"count": 1}},
         {7: {"members": {1, 2}, "count": 2}}),
    ],
    ids=["set", "set in a bundle", "whole bundle"],
)
def test_what_a_copy_keeps_when_the_new_source_has_no_value(tp, value, first, second, expected):
    seen = []

    @sink_node
    def show(ts: tp):
        seen.append(_plain(ts.value))

    @graph
    def g(first: TS[bool], a: tp, b: tp):
        show(h.pass_through_node(_pick(tp)(first, a, _never(value)(b) if value else b)))

    eval_node(g, [True, None, False], [first], [second])
    assert seen[-1] == expected


@pytest.mark.parametrize(
    "tp, first, second, expected",
    [
        (SET, {7: {1, 2}}, {7: {2, 3}}, {"7": {"added": [3], "removed": [1]}}),
        (DICT, {7: {1: 10, 2: 20}}, {7: {2: 20, 3: 30}}, {"7": {"1": None, "2": 20, "3": 30}}),
    ],
    ids=["set", "dictionary"],
)
def test_to_json_delta(tp, first, second, expected):
    @graph
    def g(first: TS[bool], a: tp, b: tp) -> TS[str]:
        return h.to_json(_pick(tp)(first, a, b), delta=True)

    assert json.loads(eval_node(g, [True, None, False], [first], [second])[-1]) == expected


def test_to_json_delta_through_a_list():
    @graph
    def g(first: TS[bool], a: LIST, b: LIST) -> TS[str]:
        return h.to_json(_pick(LIST)(first, a, b), delta=True)

    result = eval_node(g, [True, None, False], [{7: ({1, 2}, {5})}], [{7: ({2, 3}, {5})}])[-1]
    assert "1" in result.split('"removed"', 1)[1]


@pytest.mark.parametrize(
    "tp, first, second, expected",
    [
        (GROWING, {7: (10, 20)}, {7: (30,)}, {7: (30,)}),
        (GROWING, {7: (10,)}, {7: (30, 40)}, {7: (30, 40)}),
        (GROWING, {7: (10, 20)}, {7: ()}, {7: ()}),
        (GROWING_SETS, {7: ({1, 2}, {5})}, {7: ({2, 3},)}, {7: ({2, 3},)}),
        (TSD[int, GROWING], {5: {7: (10, 20)}}, {5: {7: (30,)}}, {5: {7: (30,)}}),
        (SET, {7: {1}, 8: {1, 2}}, {8: {1, 2}, 7: {1, 2}}, {7: {1, 2}, 8: {1, 2}}),
    ],
    ids=["shorter", "longer", "empty", "sets", "two levels", "keys in the other order"],
)
def test_json_delta_round_trip(tp, first, second, expected):
    held = []

    @sink_node
    def show(ts: tp):
        held.append(_plain(ts.value))

    @graph
    def g(first: TS[bool], a: tp, b: tp):
        show(h.from_json[tp](h.to_json(_pick(tp)(first, a, b), delta=True)))

    eval_node(g, [True, None, False], [first], [second])
    assert held == [first, expected]


@compute_node
def _set_list(edits: TS[tuple[tuple[int, frozenset[int]], ...]], size: TS[int], _output=None) -> GROWING_SETS:
    """Adds members by position under key 7, and gives the list its size."""
    child = _output.get_or_create(7)
    if size.modified:
        child.resize(size.value)
    if edits.modified:
        for position, members in edits.value:
            for member in members:
                child[position].add(member)


@pytest.mark.parametrize(
    "first, resized, second, change, expected",
    [
        ([{1, 2}], 0, ({2, 3},), [({3}, {1})], {7: ({2, 3},)}),
        ([{1, 2}, {4, 5}], 1, ({2, 3}, {5, 6}), [({3}, {1}), ({6}, {4})], {7: ({2, 3}, {5, 6})}),
        # The input never showed the position the old list grows.
        ([{1, 2}], 2, ({2, 3}, {5, 6}), [({3}, {1}), ({5, 6}, set())], {7: ({2, 3}, {5, 6})}),
    ],
    ids=["to nothing", "to a shorter list", "to a longer list"],
)
def test_the_old_growing_list_resizes_in_the_cycle_of_the_move(first, resized, second, change, expected):
    seen, held = [], []

    @sink_node
    def look(ts: GROWING_SETS):
        seen.append([_set_change(child) for child in ts[7].values()])

    @sink_node
    def show(ts: GROWING_SETS):
        held.append(_plain(ts.value))

    @graph
    def g(first: TS[bool], edits: TS[tuple[tuple[int, frozenset[int]], ...]], size: TS[int], b: GROWING_SETS):
        moved = _pick(GROWING_SETS)(first, _set_list(edits, size), b)
        look(moved)
        show(h.from_json[GROWING_SETS](h.to_json(moved, delta=True)))

    edits = tuple((position, frozenset(members)) for position, members in enumerate(first))
    eval_node(g, [True, None, False], [edits], [len(first), None, resized], [{7: second}])
    assert seen[-1] == change
    assert held[-1] == expected


def test_inner_sets_whose_keys_come_in_the_other_order():
    # Slots follow the order the keys arrive in: 7, 8 in one and 8, 7 in the other.
    seen = _reads(SET, lambda ts: {k: _set_change(v) for k, v in ts.items()},
                  [{7: {1}}, {8: {1, 2}}], [{8: {1, 2}}, {7: {1, 2}}], selector=(True, None, None, False))
    assert seen[-1] == {7: ({2}, set()), 8: (set(), set())}


def test_recorded_change():
    @graph
    def g(first: TS[bool], a: SET, b: SET) -> SET:
        return _pick(SET)(first, a, b)

    delta = eval_node(g, [True, None, False], [{7: {1, 2}}], [{7: {2, 3}}])[-1][7]
    assert (set(delta.added), set(delta.removed)) == ({3}, {1})


def test_to_table_removal_row():
    @graph
    def g(first: TS[bool], a: DICT, b: DICT) -> TS[tuple[tuple[datetime, datetime, bool, int, bool, int, int], ...]]:
        return h.to_table(_pick(DICT)(first, a, b))

    rows = eval_node(g, [True, None, False], [{7: {1: 10, 2: 20}}], [{7: {2: 20, 3: 30}}])[-1]
    assert sorted(row[2:] for row in rows if not row[4]) == [(False, 7, False, 2, 20), (False, 7, False, 3, 30)]
    assert [row[2:6] for row in rows if row[4]] == [(False, 7, True, 1)]


class Tagged(TimeSeriesSchema):
    members: TSS[int]
    prices: TSD[int, TS[int]]
    count: TS[int]


class TaggedScalar(TimeSeriesSchema):
    """As ``Tagged``, and its values are read as a ``CompoundScalar``."""

    members: TSS[int]
    prices: TSD[int, TS[int]]
    count: TS[int]


TaggedScalar.__scalar_type__ = TaggedScalar.to_scalar_schema()
FIELDS = ("members", "prices", "count")


def _read_delta(value):
    """A delta as plain sets and dictionaries, whichever class carries it."""
    if hasattr(value, "added") and hasattr(value, "removed"):
        return {"added": set(value.added), "removed": set(value.removed)}
    if hasattr(value, "members"):
        return {name: _read_delta(getattr(value, name)) for name in FIELDS}
    return {k: _read_delta(v) for k, v in value.items()} if hasattr(value, "items") else value


def _bundle_reads(schema, projected, selector):
    """The bundle's delta and its children's own, each time it ticks."""
    seen = []

    @sink_node(valid=())
    def look(ts: TSB[schema]):
        delta = ts.delta_value
        seen.append((type(delta), _read_delta(delta), {name: _read_delta(ts[name].delta_value) for name in FIELDS}))

    @graph
    def g(first: TS[bool], a: TSB[schema], b: TSB[schema]):
        if projected:
            # Each field has its own link, and the bundle no output of its own.
            parts = {name: _pick(schema.__annotations__[name])(first, a[name], b[name]) for name in FIELDS}
            look(TSB[schema].from_ts(**parts))
        else:
            look(_pick(TSB[schema])(first, a, b))

    eval_node(
        g,
        selector,
        [{"members": {1, 2}, "prices": {1: 10}, "count": 2}],
        [{"members": {3, 4}, "prices": {3: 30}, "count": 3}],
    )
    return seen


@pytest.mark.parametrize("schema", [Tagged, TaggedScalar], ids=["bundle", "CompoundScalar"])
@pytest.mark.parametrize("projected", [False, True], ids=["one link", "projected"])
def test_a_moved_bundle_reads_as_a_first_sample_with_removals(schema, projected):
    """hgraph#2620: both reads go through the endpoint's own operations. The
    sources share no member, so a move adds what a first sample does."""
    [(first_type, first, first_children)] = _bundle_reads(schema, projected, [False])
    (_, (moved_type, moved, moved_children)) = _bundle_reads(schema, projected, [True, None, False])

    assert moved_type is first_type
    assert first == first_children == {"members": {"added": {3, 4}, "removed": set()}, "prices": {3: 30}, "count": 3}
    assert moved == moved_children == {
        "members": {"added": {3, 4}, "removed": {1, 2}},
        "prices": {3: 30, 1: h.REMOVE},
        "count": 3,
    }
