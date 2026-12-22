from dataclasses import dataclass
from enum import Enum, IntEnum, StrEnum

import pytest

from hgraph import (
    graph,
    TS,
    all_,
    any_,
    TSB,
    TimeSeriesSchema,
    Size,
    TSL,
    SIZE,
    merge,
    REF,
    const,
    BoolResult,
    if_,
    route_by_index,
    race,
    if_true,
    if_then_else,
    nothing,
    compute_node,
    TSD,
    map_,
    REMOVE,
    combine,
    switch_,
    filter_,
    CmpResult,
    if_cmp,
    reduce_tsd_with_race,
    reduce_tsd_of_bundles_with_race,
    TimeSeriesReference,
    CompoundScalar, DEFAULT,
    SIGNAL,
    TSS,
    Removed,
    convert,
    stop_engine,
)
from hgraph.test import eval_node


class PlainChoice(Enum):
    FIRST = 1
    SECOND = 2


class IntegerChoice(IntEnum):
    FIRST = 1
    SECOND = 2


class StringChoice(StrEnum):
    FIRST = "first"
    SECOND = "second"


def test_stop_engine_completes_the_current_cycle():
    @graph
    def app(signal: SIGNAL) -> SIGNAL:
        stop_engine(signal)
        return signal

    assert eval_node(app, [True, True, True]) == [True, None, None]



def test_all_false():
    @graph
    def app() -> TS[bool]:
        return all_(const(True), const(False), const(True))

    assert eval_node(app) == [False]


def test_all_true():
    @graph
    def app() -> TS[bool]:
        return all_(const(True), const(True), const(True))

    assert eval_node(app) == [True]


def test_all_invalid():
    @graph
    def app() -> TS[bool]:
        invalid = if_(True, True).false
        return all_(const(True), const(True), const(True), invalid)

    assert eval_node(app) == [False]

def test_all_tsd():
    @graph
    def app(ts: TSD[int, TS[bool]]) -> TS[bool]:
        return all_(ts)

    assert eval_node(app, [{}, {1: False}, {2: True}, {1: True}, {2: False}, {2: True}, {2: False}, {2: REMOVE}, {1: REMOVE}]) == [True, False, False, True, False, True, False, True, True]


def test_any_false():
    @graph
    def app() -> TS[bool]:
        return any_(const(False), const(False), const(False))

    assert eval_node(app) == [False]


def test_any_true():
    @graph
    def app() -> TS[bool]:
        return any_(const(True), const(False), const(True))

    assert eval_node(app) == [True]


def test_any_invalid():
    @graph
    def app() -> TS[bool]:
        invalid = if_(True, True).false
        return any_(const(True), invalid, const(True), const(True))

    assert eval_node(app) == [True]

def test_any_tsd():
    @graph
    def app(ts: TSD[int, TS[bool]]) -> TS[bool]:
        return any_(ts)

    assert eval_node(app, [{}, {1: False}, {2: False}, {1: True}, {2: False}, {2: True}, {2: False}, {2: REMOVE}, {1: REMOVE}]) == [False, False, False, True, True, True, True, True, False]


def test_if_then_else():
    expected = [None, 2, 6, 3, None]

    assert eval_node(if_then_else, [None, True, False, True, True], [1, 2, 3], [4, 5, 6]) == expected


def test_if_then_else_nested():
    @graph
    def g(b: TS[bool]) -> TS[str]:
        m1 = const("m1")
        m2 = const("m2")
        return if_then_else(const(False), m1, if_then_else(b, m2, m1))

    assert eval_node(g, [False, True]) == ["m1", "m2"]


@pytest.mark.parametrize(
    "choice_type",
    [
        PlainChoice,
        IntegerChoice,
        StringChoice,
    ],
)
def test_if_then_else_lifts_enum_literals_without_losing_nominal_type(choice_type):
    @graph
    def app(condition: TS[bool]) -> TS[choice_type]:
        return if_then_else(condition, choice_type.FIRST, choice_type.SECOND)

    result = eval_node(app, [True, False, True])
    assert result == [
        choice_type.FIRST,
        choice_type.SECOND,
        choice_type.FIRST,
    ]
    assert all(type(value) is choice_type for value in result)


def test_if_cmp():
    lt = [1, 2, 3, 4, 5]
    eq = [10, 20, 30, 40, 50]
    gt = [100, 200, 300, 400, None]
    cmp = [None, CmpResult.LT, CmpResult.EQ, CmpResult.GT, CmpResult.GT]
    exp = [None, 2, 30, 400, None]
    assert eval_node(if_cmp, cmp, lt, eq, gt) == exp


@pytest.mark.parametrize(
    "condition,tick_once_only,expected",
    [
        ([True, False, True], False, [True, None, True]),
        ([True, False, True], True, [True, None, None]),
    ],
)
def test_if_true(condition, tick_once_only, expected):
    assert eval_node(if_true, condition, tick_once_only) == expected


def test_if_():
    @graph
    def g(condition: TS[bool], ts: TS[str]) -> TSB[BoolResult[TS[str]]]:
        return if_(condition, ts)

    from frozendict import frozendict as fd

    assert eval_node(g, [True, False, True], ["a", "b", "c"]) == [
        fd({"true": "a"}),
        fd({"false": "b"}),
        fd({"true": "c"}),
    ]


def test_route_by_index():
    @graph
    def g(index: TS[int], ts: TS[str]) -> TSL[TS[str], Size[4]]:
        return route_by_index[SIZE : Size[4]](index, ts)

    assert eval_node(g, [1, 2, 0, 4], ["1", "2", "2", "2"]) == [{1: "1"}, {2: "2"}, {0: "2"}, None]


def test_route_by_index_records_the_emptied_arm_through_the_whole_tsl():
    """A container delta must carry a child whose reference emptied.

    ``route_by_index`` itself was never wrong: recorded on its own, the arm
    routed away from reports its removals. What dropped them was the TSL's
    delta capture, which read the invalid child as "no news" and skipped it,
    so the whole-TSL recording published nothing for that arm (issue #815).
    """

    @graph
    def whole(index: TS[int], ts: TSD[str, TS[int]]) -> TSL[TSD[str, TS[int]], Size[2]]:
        return route_by_index[SIZE : Size[2]](index, ts)

    @graph
    def arm_only(index: TS[int], ts: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return route_by_index[SIZE : Size[2]](index, ts)[0]

    inputs = ([0, 1], [{"a": 1}, {"b": 2}])

    # The arm on its own always agreed with released hgraph.
    assert eval_node(arm_only, *inputs) == [{"a": 1}, {"a": REMOVE}]
    # The whole TSL must report the same removal for arm 0.
    assert eval_node(whole, *inputs) == [
        {0: {"a": 1}},
        {0: {"a": REMOVE}, 1: {"a": 1, "b": 2}},
    ]


def test_if_records_the_emptied_arm_through_the_whole_bundle():
    """The same hole on the TSB path, which looked clean only because the
    existing coverage records one arm at a time."""

    class _Arms(TimeSeriesSchema):
        true: TSD[str, TS[int]]
        false: TSD[str, TS[int]]

    @graph
    def whole(condition: TS[bool], ts: TSD[str, TS[int]]) -> TSB[_Arms]:
        routed = if_(condition, ts)
        return combine[TSB[_Arms]](true=routed.true, false=routed.false)

    result = eval_node(whole, [True, False], [{"a": 1}, {"b": 2}])
    assert result[1]["true"] == {"a": REMOVE}
    assert result[1]["false"] == {"a": 1, "b": 2}


def test_merge():
    assert eval_node(
        merge,
        [None, 2, None, None, 6],
        [1, None, 4, None, None],
        [None, 3, 5, None, None],
        resolution_dict={"tsl": TSL[TS[int], Size[3]]},
    ) == [1, 2, 4, None, 6]


def test_merge_does_not_reemit_when_a_removal_leaves_the_value_unchanged():
    """A removal that re-selects the same value is not news (issue #823).

    ``merge`` over TSDs is ``map_(merge, *tsl)`` in both runtimes, so a removed
    key falls through to the per-key merge's fallback branch. Released
    ``merge_ts_scalar`` guards that branch with ``out != _output.value``; we did
    not, so removing a key whose value the fallback already held re-emitted it.
    The no-change-means-no-tick ruling (roadmap.rst, 2026-07-17) says an
    unchanged merged value must not tick.
    """

    @graph
    def g(lhs: TSD[str, TS[int]], rhs: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return merge(lhs, rhs)

    # "a" is removed from the leftmost input while the fallback holds the same
    # value -- nothing changed, so nothing ticks. "b" differs in the fallback,
    # which keeps the test honest: it proves the guard elides rather than
    # suppressing the fallback outright.
    assert eval_node(
        g,
        [{"a": 1, "b": 2}, None, {"a": REMOVE, "b": REMOVE}],
        [{"a": 1, "b": 20}, None, None],
    ) == [{"a": 1, "b": 2}, None, {"b": 20}]


@compute_node
def _members(s: TSS[int]) -> TS[tuple[int, ...]]:
    return tuple(sorted(s.value))


@pytest.mark.parametrize(
    ["x", "y", "expected"],
    [
        # Both hold 1: it leaves with its last holder.
        [[{1, 2}, {Removed(1)}, None], [{1, 3}, None, {Removed(1)}], [(1, 2, 3), None, (2, 3)]],
        [[{1}, {2}], [{5}, {6}], [(1, 5), (1, 2, 5, 6)]],
        # 1 moves from one source to the other in one cycle.
        [[{1}, {Removed(1)}], [{5}, {1}], [(1, 5), None]],
        # y becomes valid late.
        [[{1, 2}, None, None], [None, {2, 3}, {Removed(2)}], [(1, 2), (1, 2, 3), None]],
        [[{1}, None], [None, set()], [(1,), None]],
    ],
)
def test_merge_sets_publishes_the_union(x, y, expected):
    """A member leaves only when no source holds it, as released 0.5.42 (issue #2449)."""

    @graph
    def g(x: TSS[int], y: TSS[int]) -> TS[tuple[int, ...]]:
        return _members(merge(x, y))

    assert eval_node(g, x, y) == expected


def test_merge_sets_is_empty_when_the_only_valid_source_goes_away():
    @graph
    def g(on: TS[bool], x: TSS[int], y: TSS[int]) -> TS[tuple[int, ...]]:
        source = switch_(on, {True: lambda s: s, False: lambda s: nothing(TSS[int])}, x)
        return _members(merge(source, y))

    assert eval_node(g, [True, False], [{1, 2}, None], [None, None]) == [(1, 2), ()]


def test_switching_between_sets_without_merge():
    """The two replacements the 0.9.38 release notes give for a graph that used
    ``merge`` to switch from one set to another (issue #2449)."""

    @graph
    def selected(use_backup: TS[bool], primary: TSS[int], backup: TSS[int]) -> TS[tuple[int, ...]]:
        return _members(if_then_else(use_backup, backup, primary))

    @graph
    def latest(primary: TSS[int], backup: TSS[int]) -> TS[tuple[int, ...]]:
        whole_set = merge(convert[TS[frozenset[int]]](primary), convert[TS[frozenset[int]]](backup))
        return _members(convert[TSS[int]](whole_set))

    primary = [{1, 2}, None, {Removed(1)}, None, {5}]
    backup = [None, {3}, None, {4}, None]
    assert eval_node(selected, [False, True, None, None, False], primary, backup) == [
        (1, 2), (3,), None, (3, 4), (2, 5),
    ]
    assert eval_node(latest, primary, backup) == [(1, 2), (3,), (2,), (3, 4), (2, 5)]


def test_merge_compound_scalars():
    @dataclass
    class SimpleCS(CompoundScalar):
        p1: str
        p2: str

    @dataclass
    class LessSimpleCS(CompoundScalar):
        p3: SimpleCS
        p4: int

    @graph
    def g(orig: TS[LessSimpleCS], delta: TS[LessSimpleCS]) -> TS[LessSimpleCS]:
        return combine(orig, delta)

    initial = LessSimpleCS(p3=SimpleCS(p1="a", p2="b"), p4=1)
    second = LessSimpleCS(p3=SimpleCS(p1="a", p2="c"), p4=1)

    assert eval_node(
        g,
        [initial],
        [None, LessSimpleCS(p3=SimpleCS(p1=None, p2="c"), p4=None)],
        # __trace_wiring__=True,
    ) == [initial, second]


def test_race_scalars():
    @graph
    def app(tsl: TSL[TS[int], Size[3]]) -> REF[TS[int]]:
        return race(*tsl)

    assert eval_node(app, [{1: 100}, {0: 200, 2: 300}, {1: 300, 2: 500}, {0: 600}]) == [100, None, 300, None]


def test_race_scalars_invalid():
    @graph
    def app(ts: TS[int]) -> REF[TS[int]]:
        return race(ts, nothing[TS[int]]())

    assert eval_node(app, [None, 1, None]) == [None, 1, None]


def test_race_tsls():
    @graph
    def app(invalidate: TS[bool]) -> TS[int]:
        v11 = if_(invalidate, const(11)).false
        v12 = if_(invalidate, const(12)).false
        tsl1 = TSL.from_ts(v11, v12)
        v21 = const(21)
        v22 = const(22)
        tsl2 = TSL.from_ts(v21, v22)
        return race(tsl1, tsl2)[0]

    assert eval_node(app, [False, True]) == [11, 21]


def test_race_tsbs():
    class S(TimeSeriesSchema):
        a: TS[int]
        b: TS[int]

    @graph
    def app(invalidate: TS[bool]) -> TSB[S]:
        v11 = if_(invalidate, const(11)).false
        v12 = if_(invalidate, const(12)).false
        tsb1 = TSB[S].from_ts(a=v11, b=v12)
        tsb2 = TSB[S].from_ts(a=21, b=22)
        return race(tsb1, tsb2)

    assert eval_node(app, [False, True]) == [{"a": 11, "b": 12}, {"a": 21, "b": 22}]


def test_race_tsd():
    @compute_node
    def make_ref(ts: TS[int], ref: REF[TS[int]], ref2: REF[TS[int]]) -> REF[TS[int]]:
        match ts.value:
            case 0:
                return TimeSeriesReference.make()
            case -1:
                return ref2.value
            case _:
                return ref.value

    @graph
    def g(tsd: TSD[int, TS[int]], ts: TS[int]) -> REF[TS[int]]:
        refs = map_(make_ref, tsd, tsd, switch_(ts, {-1: lambda: const(-1), DEFAULT: lambda: nothing[TS[int]]()}))
        return reduce_tsd_with_race(tsd=refs)

    assert eval_node(g, [
        {1: 0, 2: -1},
        {2: 0},
        {1: 1},
        {2: 2, 3: 3},
        None,
        {1: REMOVE},
        {2: 0}
    ], [0, None, None, None, -1]) == [
        None,
        None,
        1,
        None,
        None,
        2,
        3
    ]


def test_race_tsd_of_bundles_all_free_bundles():
    class S(TimeSeriesSchema):
        a: TS[int]
        b: TS[int]

    @compute_node
    def make_ref(ts: TS[int], ref: REF[TS[int]]) -> REF[TS[int]]:
        return ref.value if ts.value != 0 else TimeSeriesReference.make()

    @graph
    def g(a: TSD[int, TS[int]], b: TSD[int, TS[int]]) -> REF[TSB[S]]:
        refs = map_(lambda a, b: combine[TSB[S]](a=make_ref(a, a), b=make_ref(b, b)), a, b)
        return reduce_tsd_of_bundles_with_race(tsd=refs)

    assert eval_node(
        g,
        a=[None, {1: 0, 2: 0}, {2: 2}, {2: 2, 3: 3}, {1: REMOVE}, {2: 0}],
        b=[None, {1: 0, 2: 0}, {1: 1}, {2: 2,}, {1: REMOVE}, {2: 0}],
    ) == [None, None, {"a": 2, "b": 1}, {"a": 2}, {"b": 2}, {"a": 3}]
    # NOTE: The original test:
    # a=[None, {1: 0, 2: 0}, {2: 2}, {2: 2, 3: 3}, {1: REMOVE}, {2: 0}]
    # b=[None, {1: 0, 2: 0}, {1: 1}, {2: 2, 3: 3}, {1: REMOVE}, {2: 0}],
    #     ) == [None, None, {"a": 2, "b": 1}, {"a": 2}, {"b": 2}, {"a": 3, "b": 3}]
    # has non-determinism under C++ as order of dictionaries is not guaranteed. So simplified the test to make it
    # deterministic.


def test_race_tsd_of_one_field_bundles():
    """hgraph#2344: one field is still a bundle."""
    class S(TimeSeriesSchema):
        a: TS[int]

    @graph
    def g(ts: TSD[int, TS[int]]) -> TSB[S]:
        return reduce_tsd_of_bundles_with_race(tsd=map_(lambda v: combine[TSB[S]](a=v), ts))

    assert eval_node(g, [{1: 5, 2: 6}, {1: 7}, {1: REMOVE}, {2: 8}]) == [{"a": 5}, {"a": 7}, {"a": 6}, {"a": 8}]


def test_race_tsd_of_bundles_switch_bundle_types():
    class S(TimeSeriesSchema):
        a: TS[int]
        b: TS[int]

    class SC(S):
        free: TS[bool]
        cond: TS[bool]

    @compute_node
    def make_ref(ts: TS[int], ref: REF[TS[int]]) -> REF[TS[int]]:
        return ref.value if ts.value != 0 else TimeSeriesReference.make()

    @graph
    def make_bundle(ts: TSB[SC]) -> TSB[S]:
        return switch_(
            ts.free,
            {
                False: lambda a, b, cond: filter_(cond, combine[TSB[S]](a=a, b=b)),  # normal bundle
                True: lambda a, b, cond: combine[TSB[S]](a=make_ref(a, a), b=make_ref(b, b)),  # free bundle
            },
            reload_on_ticked=True,
            a=ts.a,
            b=ts.b,
            cond=ts.cond,
        )

    @graph
    def g(ts: TSD[int, TSB[SC]]) -> REF[TSB[S]]:
        refs = map_(make_bundle, ts)
        return reduce_tsd_of_bundles_with_race(tsd=refs)

    assert eval_node(
        g,
        ts=[
            {1: {"free": False}, 2: {"free": True}}, # 1
            {1: {"a": 0, "cond": False}}, # 2
            {1: {"a": 0, "cond": True}}, # 3
            {2: {"a": 2, "b": 1}}, # 4
            {1: {"a": 1, "b": 2}}, # 5
            {1: {"free": False, "cond": False}},  # 6, reset the switch
            {1: {"a": 3, "b": 3, "cond": True}},  # 7, rebuild the bundle
            {2: REMOVE}, # 8
            {2: {"a": 0, "b": 0}}, # 9
        ],
    ) == [
        None, # 1, cond has not ticked so no valid items anywhere
        None, # 2
        {"a": 0}, # 3, now there are valid a in 1
        {"b": 1}, # 4, b is forwarded from 2
        {"a": 1}, # 5, a in 1 ticked
        {"a": 2}, # 6, the bundle at 1 is reset, cond is False, so it is all invalid, a is now forwarded from 2
        None, # 7, a and b are forwarded from 2 so items in 1 lost the race
        {"a": 3, "b": 3}, # 8, 2 is gone, so items from 1 are forwarded now
        None, # 9, 2 comes back but the race is lost
    ]
