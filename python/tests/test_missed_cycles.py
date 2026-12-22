"""A node that did not run while an input changed reads that input's current
value, not only the changes of the cycle in which it runs again (hgraph#2505,
hgraph#2512). A union never mixes its operands' collections (hgraph#2513)."""

import pytest
from frozendict import frozendict as fd

from hgraph import (
    REMOVE,
    TS,
    TSB,
    TSD,
    TSS,
    Removed,
    TimeSeriesSchema,
    combine,
    compute_node,
    graph,
    merge,
    partition,
    passive,
    rekey,
    union,
)
from hgraph.test import eval_node

_OPERATORS = {
    "union": (lambda a, b: a | b, lambda a, b: a | b),
    "merge": (lambda a, b: merge(a, b), lambda a, b: a | b),
    "intersection": (lambda a, b: a & b, lambda a, b: a & b),
    "difference": (lambda a, b: a - b, lambda a, b: a - b),
    "symmetric_difference": (lambda a, b: a ^ b, lambda a, b: a ^ b),
}


def _apply(held, delta):
    held = set(held)
    for item in delta or ():
        if isinstance(item, Removed):
            held.discard(item.item)
        else:
            held.add(item)
    return held


@compute_node(active=("trigger",), valid=("ts",))
def _held(ts: TSS[int], trigger: TSS[int]) -> TS[frozenset[int]]:
    return frozenset(ts.value)


@pytest.mark.parametrize("passive_first", [False, True], ids=["passive_rhs", "passive_lhs"])
@pytest.mark.parametrize("name", list(_OPERATORS))
@pytest.mark.parametrize(
    "active, quiet",
    [
        # The example of the issue: an addition that schedules no evaluation.
        ([{1}, None, {3}], [{2}, {4}, None]),
        # A member the active side holds is added and stays.
        ([{1, 5}, None, {3}], [{2}, {1}, None]),
        # Removals: of a shared member, and of one that only this side holds.
        ([{1, 5}, None, {3}], [{1, 2}, {Removed(1), Removed(2)}, None]),
        # An unseen change, then an unrelated one on both sides in one cycle.
        ([{1, 5}, None, {3}], [{2, 5}, {4, 1, Removed(5)}, {8}]),
        # Several unseen cycles; then nothing unseen; then unseen again.
        (
            [{1, 5}, None, None, {3}, {6}, None, {Removed(3)}],
            [{2, 5}, {4}, {Removed(4), 1}, None, None, {Removed(2), 6}, {7}],
        ),
    ],
)
def test_a_set_operator_sees_what_a_passive_input_did_meanwhile(name, passive_first, active, quiet):
    op, expected_op = _OPERATORS[name]

    @graph
    def g(a: TSS[int], b: TSS[int]) -> TS[frozenset[int]]:
        return _held(op(passive(b), a) if passive_first else op(a, passive(b)), a)

    expected, a, b = [], set(), set()
    for a_delta, b_delta in zip(active, quiet):
        a, b = _apply(a, a_delta), _apply(b, b_delta)
        expected.append(None if a_delta is None else expected_op(b, a) if passive_first else expected_op(a, b))
    assert eval_node(g, active, quiet) == expected


class _Fields(TimeSeriesSchema):
    m: TSS[int]


def test_merge_of_bundles_sees_what_a_passive_set_field_did_meanwhile():
    @graph
    def g(a: TSB[_Fields], b: TSB[_Fields]) -> TSB[_Fields]:
        return merge(a, passive(b))

    assert eval_node(g, [{"m": {1}}, None, {"m": {3}}], [{"m": {2}}, {"m": {4}}, None]) == [
        {"m": {1, 2}},
        None,
        {"m": {3, 4}},
    ]


@pytest.mark.parametrize("many", [False, True], ids=["one_key", "key_set"])
@pytest.mark.parametrize(
    "ts, keys, expected",
    [
        # The source leaves unseen, then its mapping leaves or changes.
        ([{"a": REMOVE}, None], [None, {"a": REMOVE}], {"x": REMOVE}),
        ([{"a": REMOVE}, None], [None, {"a": "z"}], {"x": REMOVE}),
        # It is back in the cycle in which its mapping changes.
        ([{"a": REMOVE}, {"a": 5}], [None, {"a": "z"}], {"x": REMOVE, "z": 5}),
        # Another source took the target in the same cycle: it stays.
        ([{"a": REMOVE}, None], [None, {"a": "z", "b": "x"}], {"y": REMOVE, "x": 2}),
    ],
)
def test_rekey_drops_the_target_of_a_source_that_left_a_passive_input(many, ts, keys, expected):
    key_type = TSS[str] if many else TS[str]

    def mapping(delta):
        if delta is None or not many:
            return delta
        previous = {"a": "x", "b": "y"}
        return {
            k: v if v is REMOVE else {v} if previous[k] == v or first else {v, Removed(previous[k])}
            for k, v in delta.items()
        }

    @graph
    def g(ts: TSD[str, TS[int]], keys: TSD[str, key_type]) -> TSD[str, TS[int]]:
        return rekey(passive(ts), keys)

    first = True
    initial = mapping({"a": "x", "b": "y"})
    first = False
    assert eval_node(g, [{"a": 1, "b": 2}, *ts], [initial, *map(mapping, keys)]) == [{"x": 1, "y": 2}, None, expected]


def test_rekey_and_partition_copy_what_a_passive_child_did_meanwhile():
    ts = [{"a": {1, 2}, "b": {2}}, {"a": {4, Removed(1)}}, {"a": {5}}]
    keys = [{"a": "x", "b": "y"}, None, {"b": "w"}]

    @graph
    def rekeyed(ts: TSD[str, TSS[int]], keys: TSD[str, TS[str]]) -> TSD[str, TSS[int]]:
        return rekey(passive(ts), keys)

    assert eval_node(rekeyed, ts, keys)[-1] == {"x": {4, 5, Removed(1)}, "w": {2}, "y": REMOVE}

    @graph
    def rekeyed_many(ts: TSD[str, TSS[int]], keys: TSD[str, TSS[str]]) -> TSD[str, TSS[int]]:
        return rekey(passive(ts), keys)

    many = [{"a": {"x"}, "b": {"y"}}, None, {"b": {"w", Removed("y")}}]
    assert eval_node(rekeyed_many, ts, many)[-1] == {"x": {4, 5, Removed(1)}, "w": {2}, "y": REMOVE}

    @graph
    def partitioned(ts: TSD[str, TSS[int]], keys: TSD[str, TS[str]]) -> TSD[str, TSD[str, TSS[int]]]:
        return partition(passive(ts), keys)

    assert eval_node(partitioned, ts, keys)[-1] == {
        "x": {"a": {4, 5, Removed(1)}},
        "w": {"b": {2}},
        "y": {"b": REMOVE},
    }


def test_rekey_forwards_equal_ticks_of_a_passive_child():
    """A child that caught up still forwards what ticks, equal or not (OP-4)."""

    @graph
    def g(ts: TSD[str, TSD[str, TS[int]]], keys: TSD[str, TS[str]]) -> TSD[str, TSD[str, TS[int]]]:
        return rekey(passive(ts), keys)

    ts = [{"a": {"p": 1, "q": 1, "r": 1}, "b": {}}, {"a": {"q": 2}}, {"a": {"p": 1}}]
    assert eval_node(g, ts, [{"a": "x", "b": "y"}, None, {"b": "w"}])[-1] == {
        "x": {"p": 1, "q": 2},
        "w": {},
        "y": REMOVE,
    }


class _Pair(TimeSeriesSchema):
    a: TSS[int]
    b: TSS[int]


def test_strict_combine_sees_what_a_passive_field_did_meanwhile():
    @graph
    def g(a: TSS[int], b: TSS[int]) -> TSB[_Pair]:
        return combine[TSB[_Pair]](a=a, b=passive(b), __strict__=True)

    assert eval_node(g, [{1}, None, {3}, {9}], [{2, 7}, {4, Removed(7)}, {5}, {6}]) == [
        {"a": {1}, "b": {2, 7}},
        None,
        {"a": {3}, "b": {4, 5, Removed(7)}},
        {"a": {9}, "b": {6}},
    ]


def test_strict_combine_catches_up_after_a_field_had_no_value():
    """It publishes nothing while a field has no value, so a change of the
    other field in that time belongs to the next result."""

    @graph
    def g(d: TSD[str, TSS[int]], b: TSS[int]) -> TSB[_Pair]:
        return combine[TSB[_Pair]](a=d["k"], b=b, __strict__=True)

    d = [{"k": {1}}, {"k": REMOVE}, None, {"k": {7}}, None]
    assert eval_node(g, d, [{2}, None, {4}, None, {5}]) == [
        {"a": {1}, "b": {2}},
        None,
        None,
        {"a": {7, Removed(1)}, "b": {4}},
        {"b": {5}},
    ]


_DICT_A = [{"a": 1, "c": 1}, None, {"q": 3}]
_DICT_B = [{"b": 2, "c": 9}, {"d": 4, "a": 5, "c": REMOVE}, None]


@pytest.mark.parametrize(
    "op, passive_rhs, passive_lhs",
    [
        # Each column: the first and the last result of ``op(a, passive(b))``,
        # and of ``op(passive(b), a)``.
        (
            lambda x, y: x | y,
            [{"a": 1, "b": 2, "c": 1}, {"a": 5, "d": 4, "q": 3}],
            [{"a": 1, "b": 2, "c": 9}, {"a": 5, "c": 1, "d": 4, "q": 3}],
        ),
        (lambda x, y: x & y, [{"c": 1}, {"a": 1, "c": REMOVE}], [{"c": 9}, {"a": 5, "c": REMOVE}]),
        (lambda x, y: x - y, [{"a": 1}, {"c": 1, "q": 3, "a": REMOVE}], [{"b": 2}, {"d": 4}]),
        (
            lambda x, y: x ^ y,
            [{"a": 1, "b": 2}, {"c": 1, "d": 4, "q": 3, "a": REMOVE}],
            [{"a": 1, "b": 2}, {"c": 1, "d": 4, "q": 3, "a": REMOVE}],
        ),
    ],
    ids=["union", "intersection", "difference", "symmetric_difference"],
)
def test_a_dictionary_operator_sees_what_a_passive_input_did_meanwhile(op, passive_rhs, passive_lhs):
    @graph
    def rhs(a: TSD[str, TS[int]], b: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return op(a, passive(b))

    @graph
    def lhs(a: TSD[str, TS[int]], b: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return op(passive(b), a)

    assert eval_node(rhs, _DICT_A, _DICT_B) == [passive_rhs[0], None, passive_rhs[1]]
    assert eval_node(lhs, _DICT_A, _DICT_B) == [passive_lhs[0], None, passive_lhs[1]]


def test_a_dictionary_union_of_three_sees_what_the_passive_ones_did_meanwhile():
    @graph
    def g(a: TSD[str, TS[int]], b: TSD[str, TS[int]], c: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return union(a, passive(b), passive(c))

    b, c = [{"b": 1}, {"b": REMOVE, "x": 2}, None], [{"c": 1}, {"y": 3}, None]
    assert eval_node(g, [{"a": 1}, None, {"a": 2}], b, c)[-1] == {"a": 2, "b": REMOVE, "x": 2, "y": 3}


def test_a_dictionary_union_takes_over_a_whole_collection_child():
    """The example of hgraph#2513, then the way back."""

    @graph
    def g(a: TSD[str, TSS[int]], b: TSD[str, TSS[int]]) -> TSD[str, TSS[int]]:
        return a | b

    assert eval_node(g, [{"k": {1}}, None, None, {"k": {5}}], [{"k": {2}}, {"k": {3}}, {"k": {4}}, None]) == [
        {"k": {1}},
        {"k": {2, 3, Removed(1)}},
        {"k": {4}},
        {"k": {1, 5, Removed(2), Removed(3), Removed(4)}},
    ]


def test_a_set_adjusted_by_a_scalar_sees_what_the_passive_set_did_meanwhile():
    @graph
    def add(s: TSS[int], x: TS[int]) -> TSS[int]:
        return passive(s) + x

    @graph
    def sub(s: TSS[int], x: TS[int]) -> TSS[int]:
        return passive(s) - x

    assert eval_node(add, [{1}, {2}, None], [7, None, 8]) == [{1, 7}, None, {2, 8}]
    assert eval_node(sub, [{1, 7}, {2}, None], [7, None, 1]) == [{1}, None, {2, Removed(1)}]


@pytest.mark.parametrize("many", [False, True], ids=["one_key", "key_set"])
def test_rekey_follows_keys_that_join_or_leave_a_passive_input(many):
    key_type = TSS[str] if many else TS[str]

    @graph
    def of_ts(ts: TSD[str, TS[int]], keys: TSD[str, key_type]) -> TSD[str, TS[int]]:
        return rekey(passive(ts), keys)

    @graph
    def of_keys(ts: TSD[str, TS[int]], keys: TSD[str, key_type]) -> TSD[str, TS[int]]:
        return rekey(ts, passive(keys))

    def to(new, old=None):
        return new if not many else {new} if old is None else {new, Removed(old)}

    ts = [{"a": 1, "b": 2}, {"a": REMOVE, "c": 3}, None]
    keys = [{"a": to("x"), "b": to("y"), "c": to("z")}, None, {"d": to("w")}]
    assert eval_node(of_ts, ts, keys) == [{"x": 1, "y": 2}, None, {"x": REMOVE, "z": 3}]

    ts = [{"a": 1, "b": 2, "c": 3}, None, {"b": 4}]
    keys = [{"a": to("x"), "b": to("y")}, {"a": REMOVE, "b": to("v", "y"), "c": to("z")}, None]
    assert eval_node(of_keys, ts, keys) == [{"x": 1, "y": 2}, None, {"x": REMOVE, "y": REMOVE, "v": 4, "z": 3}]


def test_partition_follows_keys_that_join_or_leave_a_passive_input():
    @graph
    def of_ts(ts: TSD[str, TS[int]], keys: TSD[str, TS[str]]) -> TSD[str, TSD[str, TS[int]]]:
        return partition(passive(ts), keys)

    @graph
    def of_keys(ts: TSD[str, TS[int]], keys: TSD[str, TS[str]]) -> TSD[str, TSD[str, TS[int]]]:
        return partition(ts, passive(keys))

    ts = [{"a": 1, "b": 2}, {"a": REMOVE, "c": 3}, None]
    keys = [{"a": "x", "b": "y", "c": "x"}, None, {"d": "w"}]
    assert eval_node(of_ts, ts, keys)[-1] == {"x": {"a": REMOVE, "c": 3}}

    ts = [{"a": 1, "b": 2, "c": 3}, None, {"b": 4}]
    keys = [{"a": "x", "b": "y"}, {"a": REMOVE, "b": "x", "c": "z"}, None]
    assert eval_node(of_keys, ts, keys)[-1] == {"x": {"a": REMOVE, "b": 4}, "y": {"b": REMOVE}, "z": {"c": 3}}
