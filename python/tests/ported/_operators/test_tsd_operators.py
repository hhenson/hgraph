from dataclasses import dataclass
from typing import Set, Tuple

import pytest
from frozendict import frozendict
from frozendict import frozendict as fd

from hgraph import (
    K_1,
    MIN_TD,
    OUT,
    REF,
    REMOVE,
    SCALAR,
    TIME_SERIES_TYPE,
    TS,
    TSB,
    TSD,
    TSL,
    TSS,
    K,
    CompoundScalar,
    Removed,
    Size,
    TimeSeriesSchema,
    add_,
    collapse_keys,
    collect,
    combine,
    contains_,
    compute_node,
    const,
    default,
    default_path,
    eq_,
    filter_,
    flip,
    flip_keys,
    getitem_,
    graph,
    is_empty,
    keys_,
    len_,
    map_,
    max_,
    merge,
    min_,
    not_,
    nothing,
    partition,
    reference_service,
    register_service,
    rekey,
    sample,
    schedule,
    service_impl,
    set_delta,
    str_,
    sub_,
    sum_,
    uncollapse_keys,
    unpartition,
    values_,
    if_then_else,
)
# deviation: upstream imports filter_by from hgraph._operators._stream; here the
# root package exports it (private hgraph._* paths are internal-only).
from hgraph import filter_by
from hgraph.nodes import (extract_tsd, flatten_tsd, keys_where_true, make_tsd,
                          make_tsd_scalar, where_true)
from hgraph.test import eval_node

import pytest
pytestmark = pytest.mark.smoke


def test_make_tsd():
    assert eval_node(make_tsd, ["a", "b", "a"], [1, 2, 3]) == [{"a": 1}, {"b": 2}, {"a": 3}]


def test_make_tsd_scalar():
    @graph
    def g(ts: TS[int]) -> TSD[str, TS[int]]:
        return make_tsd_scalar("key", ts)

    assert eval_node(g, [1, 2]) == [{"key": 1}, {"key": 2}]


def test_make_tsd_scalar_remove_key():
    @graph
    def g(ts: TS[int], remove: TS[bool]) -> TSD[str, TS[int]]:
        return make_tsd_scalar("key", ts, remove)

    assert eval_node(g, [1, 2, 3], [False, True, False]) == [
        {"key": 1},
        {"key": REMOVE},
        {"key": 3},
    ]


def test_make_tsd_scalar_explicit_ts_type():
    @graph
    def g(ts: TS[int]) -> TSD[str, TS[int]]:
        return make_tsd_scalar("key", ts, ts_type=TS[int])

    assert eval_node(g, [1, 2]) == [{"key": 1}, {"key": 2}]


def d(d):
    return frozendict(d)


def test_flatten_expand_tsd():
    @graph
    def flatten_expand_test(ts: TS[frozendict[str, int]]) -> TS[frozendict[str, int]]:
        tsd = extract_tsd[TIME_SERIES_TYPE : TS[int]](ts)
        return flatten_tsd[SCALAR:int](tsd)

    assert eval_node(flatten_expand_test, [{"a": 1}, {"b": 2}, {"a": 3}]) == [{"a": 1}, {"b": 2}, {"a": 3}]


def test_is_empty():
    @graph
    def is_empty_test(tsd: TSD[int, TS[int]]) -> TS[bool]:
        return is_empty(tsd)

    assert eval_node(is_empty_test, [None, {1: 1}, {2: 2}, {1: REMOVE}, {2: REMOVE}]) == [True, False, None, None, True]


def test_not():
    @graph
    def is_empty_test(tsd: TSD[int, TS[int]]) -> TS[bool]:
        return not_(tsd)

    assert eval_node(is_empty_test, [None, {1: 1}, {2: 2}, {1: REMOVE}, {2: REMOVE}]) == [True, False, None, None, True]


def test_sub_tsds():
    assert eval_node(
        sub_, [{0: 1, 3: 2}], [{0: 2, 1: 3}], resolution_dict={"lhs": TSD[int, TS[int]], "rhs": TSD[int, TS[int]]}
    ) == [frozendict({3: 2})]


def test_sub_tsds_2():
    @graph
    def app(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return tsd1 - tsd2

    assert eval_node(app, [{1: 1}, {2: 2}], [{2: 3}, {3: 2}]) == [frozendict({1: 1}), None]


def test_sub_tsds_empty_result_is_valid():
    @graph
    def difference_size(lhs: TSD[int, TS[int]], rhs: TSD[int, TS[int]]) -> TS[int]:
        return len_((lhs - rhs).key_set)

    assert eval_node(difference_size, [{1: 1}], [{1: 2}]) == [0]


def test_tsd_get_item():
    assert eval_node(
        getitem_,
        [{1: 2, 2: -2}, {1: 3}, {1: 4}, {1: REMOVE}],
        [None, 1, None, None, 2],
        resolution_dict={"ts": TSD[int, TS[int]], "key": TS[int]},
    ) == [None, 3, 4, None, -2]


def test_tsd_get_item_follows_late_valid_mapped_slot():
    @graph
    def g(keys: TSS[int], values: TSD[int, TS[int]]) -> TS[int]:
        mapped = map_(lambda value: value, values, __keys__=keys)
        return mapped[1]

    assert eval_node(g, [{1}, None], [None, {1: 42}]) == [None, 42]


def test_map_explicit_key_does_not_publish_uninitialized_collection():
    @graph
    def g(keys: TSS[str], values: TSD[str, TSS[int]]) -> TSD[str, TSS[int]]:
        return map_(lambda value: value, values, __keys__=keys)

    assert eval_node(g, [{"a"}, None], [None, {"a": {1}}]) == [
        frozendict(),
        {"a": {1}},
    ]


def test_unbound_mapped_collection_is_silent_through_feature_operators():
    @graph
    def contains_g(keys: TSS[str], values: TSD[str, TSS[int]]) -> TS[bool]:
        mapped = map_(lambda value: value, values, __keys__=keys)
        return contains_(mapped["a"], 1)

    @graph
    def is_empty_g(keys: TSS[str], values: TSD[str, TSS[int]]) -> TS[bool]:
        mapped = map_(lambda value: value, values, __keys__=keys)
        return is_empty(mapped["a"])

    @graph
    def not_g(keys: TSS[str], values: TSD[str, TSS[int]]) -> TS[bool]:
        mapped = map_(lambda value: value, values, __keys__=keys)
        return not_(mapped["a"])

    inputs = ([{"a"}, None], [None, {"a": {1}}])
    assert eval_node(contains_g, *inputs) == [None, True]
    assert eval_node(is_empty_g, *inputs) == [None, False]
    assert eval_node(not_g, *inputs) == [None, False]


def test_unbound_collection_projected_from_mapped_bundle_is_silent():
    class BundleWithSet(TimeSeriesSchema):
        values: TSS[int]

    @graph
    def materialize(values: TSS[int]) -> TSB[BundleWithSet]:
        return TSB[BundleWithSet].from_ts(values=values)

    @graph
    def g(keys: TSS[str], values: TSD[str, TSS[int]]) -> TS[bool]:
        mapped = map_(materialize, values, __keys__=keys)
        return contains_(mapped["a"].values, 1)

    assert eval_node(g, [{"a"}, None], [None, {"a": {1}}]) == [None, True]


def test_map_late_explicit_key_samples_structured_element():
    class BundleWithSet(TimeSeriesSchema):
        values: TSS[int]

    @graph
    def materialize(values: TSS[int]) -> TSB[BundleWithSet]:
        return TSB[BundleWithSet].from_ts(values=values)

    @graph
    def g(values: TSD[str, TSS[int]], keys: TSS[str]) -> TSD[str, TSB[BundleWithSet]]:
        return map_(materialize, values, __keys__=keys)

    assert eval_node(g, [{"a": {1, 2}}, None], [None, {"a"}]) == [
        None,
        {"a": {"values": {1, 2}}},
    ]


def test_tsd_get_items():
    assert eval_node(
        getitem_,
        [{1: 1, 2: 2}, {1: 3}, {1: 4}, {1: REMOVE, 2: 5}, {3: 6}],
        [None, {1}, {2, 5}, {Removed(2)}, None],
        resolution_dict={"ts": TSD[int, TS[int]], "key": TSS[int]},
    ) == [None, {1: 3}, {2: 2, 1: 4}, {2: REMOVE, 1: REMOVE}, None]


def test_tsd_get_items_refs():
    @graph
    def g(ts: TSD[int, TS[int]], keys: TSS[int]) -> TSD[int, TS[int]]:
        return getitem_(map_(lambda x: x, ts), keys)

    assert eval_node(
        g,
        [{1: 1, 2: 2}, {1: 3}, {1: 4}, {1: REMOVE, 2: 5}, {3: 6}],
        [None, {1}, {2}, {Removed(2)}, None],
    ) == [None, {1: 3}, {2: 2, 1: 4}, {2: REMOVE, 1: REMOVE}, None]


@dataclass(frozen=True)
class CompoundKey(CompoundScalar):
    key: str
    group: str


@dataclass(frozen=True)
class DerivedCompoundKey(CompoundKey):
    detail: str


class SelectedBundle(TimeSeriesSchema):
    symbol: TS[str]
    value: TS[float]


@dataclass(frozen=True)
class SelectedCompoundValue(CompoundScalar):
    symbol: str
    value: float


@pytest.mark.parametrize("key", [1, CompoundKey(key="one", group="a")])
def test_tsd_get_bundle_items_records_dereferenced_values(key):
    key_type = type(key)

    @graph
    def g(ts: TSD[key_type, TSB[SelectedBundle]]) -> TSD[key_type, TSB[SelectedBundle]]:
        return ts[ts.key_set]

    value = {key: {"symbol": "TEST", "value": 1.0}}
    assert eval_node(g, [value]) == [value]


def test_tsd_get_lifted_compound_bundle_items_records_dereferenced_values():
    @graph
    def g(
        ts: TSD[CompoundKey, TSB[SelectedCompoundValue]],
    ) -> TSD[CompoundKey, TSB[SelectedCompoundValue]]:
        return ts[ts.key_set]

    key = CompoundKey(key="one", group="a")
    value = {key: {"symbol": "TEST", "value": 1.0}}
    assert eval_node(g, [value]) == [value]


def test_tsd_get_items_after_merge_with_compound_keys():
    @graph
    def g(
        left: TSD[CompoundKey, TS[SelectedCompoundValue]],
        right: TSD[CompoundKey, TS[SelectedCompoundValue]],
    ) -> TSD[CompoundKey, TS[SelectedCompoundValue]]:
        merged = merge(left, right)
        return merged[merged.key_set]

    key = CompoundKey(key="one", group="a")
    value = {key: SelectedCompoundValue(symbol="TEST", value=1.0)}
    assert eval_node(g, [value], [None]) == [value]


def test_filter_selected_tsd_with_polymorphic_compound_keys():
    key = CompoundKey(key="one", group="a")
    value = {key: SelectedCompoundValue(symbol="TEST", value=1.0)}

    @compute_node
    def source(trigger: TS[bool]) -> TSD[CompoundKey, TS[SelectedCompoundValue]]:
        return value if trigger.value else {}

    @graph
    def select(
        ts: TSD[CompoundKey, TS[SelectedCompoundValue]],
    ) -> TSD[CompoundKey, TS[SelectedCompoundValue]]:
        return ts[ts.key_set]

    @graph
    def g(
        condition: TS[bool],
    ) -> TSD[CompoundKey, TS[SelectedCompoundValue]]:
        merged = merge(source(condition), source(condition))
        selected = select(merged)
        return filter_(condition, selected)

    assert eval_node(g, [True]) == [value]


@pytest.mark.parametrize(
    "key",
    [
        CompoundKey(key="one", group="a"),
        DerivedCompoundKey(key="one", group="a", detail="derived"),
    ],
)
def test_default_tsd_with_polymorphic_compound_keys(key):
    value = {key: SelectedCompoundValue(symbol="TEST", value=1.0)}

    @compute_node
    def source(trigger: TS[bool]) -> TSD[CompoundKey, TS[SelectedCompoundValue]]:
        return value if trigger.value else {}

    @graph
    def g(trigger: TS[bool]) -> TSD[CompoundKey, TS[SelectedCompoundValue]]:
        return default(
            nothing[TSD[CompoundKey, TS[SelectedCompoundValue]]](),
            source(trigger),
        )

    assert eval_node(g, [True]) == [value]


def test_default_adapts_non_empty_tsd_to_unpartition_reference_leaves():
    @graph
    def g(
        primary: TSD[str, TSD[int, TS[int]]],
        fallback: TSD[int, TS[int]],
    ) -> TSD[int, TS[int]]:
        return default(unpartition(primary), fallback)

    assert eval_node(
        g,
        [None, None],
        [{7: 70}, {7: 71, 8: 80}],
    ) == [{7: 70}, {7: 71, 8: 80}]


def test_tsd_get_items_change_tsd():
    @graph
    def g(c: TS[bool], ts1: TSD[int, TS[int]], ts2: TSD[int, TS[int]], keys: TSS[int]) -> TSD[int, TS[int]]:
        ts = if_then_else(c, ts1, ts2)
        return getitem_(ts, keys)

    assert eval_node(
        g,
        [True, None, False, True, None],
        [{1: 1, 2: 2}, {1: 3}, {1: 4}, {1: REMOVE, 2: 5}, {3: 6}],
        [{1: 1, 2: 2}, {1: 3}, {1: 4}, {1: REMOVE, 2: 5}, {3: 6}],
        [None, {1}, {2}, {Removed(2)}, None],
    ) == [None, {1: 3}, {2: 2, 1: 4}, {2: REMOVE, 1: REMOVE}, None]


class TestBundle(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


def test_tsd_get_bundle_item():
    @graph
    def g(ts: TSD[int, TSB[TestBundle]]) -> TSD[int, TS[int]]:
        return ts.a

    assert eval_node(g, [{1: dict(a=1, b=2), 2: dict(a=3, b=4)}]) == [{1: 1, 2: 3}]


def test_tsd_get_compound_scalar_item():
    @graph
    def g(ts: TSD[int, TS[SelectedCompoundValue]]) -> TSD[int, TS[float]]:
        return ts.value

    assert eval_node(
        g,
        [
            {
                1: SelectedCompoundValue(symbol="A", value=1.0),
                2: SelectedCompoundValue(symbol="B", value=2.0),
            },
            {1: SelectedCompoundValue(symbol="A2", value=1.0)},
            {2: REMOVE},
        ],
    ) == [{1: 1.0, 2: 2.0}, {1: 1.0}, {2: REMOVE}]


def test_tsd_get_bundle_item_2():
    @graph
    def g(ts: TSD[int, TSD[int, TSB[TestBundle]]]) -> TSD[int, TSD[int, TS[int]]]:
        return ts.a

    assert eval_node(g, [{1: {2: {"a": 3, "b": 4}}, 2: {3: {"a": 4, "b": 5}}}]) == [{1: {2: 3}, 2: {3: 4}}]


def test_tsd_get_bundle_item_3():
    @graph
    def g(ts: TSD[int, TSD[int, TSD[int, TSB[TestBundle]]]]) -> TSD[int, TSD[int, TSD[int, TS[int]]]]:
        return ts.a

    assert eval_node(g, [{1: {2: {3: {"a": 3, "b": 4}}}, 2: {3: {4: {"a": 4, "b": 5}}}}]) == [{1: {2: {3: 3}}, 2: {3: {4: 4}}}]


def test_ref_tsd_key_set():
    @compute_node
    def to_ref(tsd: REF[TSD[str, TS[int]]]) -> REF[TSD[str, TS[int]]]:
        return tsd.value

    @graph
    def main() -> TSS[str]:
        c = const[TSD[str, TS[int]]](frozendict(a=1, b=2))
        r = to_ref(c)
        return r.key_set

    assert eval_node(main) == [frozenset(["a", "b"])]


def test_rekey():
    @graph
    def g(ts: TSD[int, TS[int]], new_keys: TSD[int, TS[str]]) -> TSD[str, TS[int]]:
        return rekey(ts, new_keys)

    fd = frozendict
    assert eval_node(g, [None, {1: 1, 3: 3}, {2: 2}, None, {2: REMOVE}], [{1: "a", 2: "b"}, None, None, {1: "c"}]) == [
        None,
        fd({"a": 1}),
        fd({"b": 2}),
        fd({"c": 1, "a": REMOVE}),
        fd({"b": REMOVE}),
    ]


def test_rekey_tsd_set():
    @graph
    def g(ts: TSD[int, TS[int]], new_keys: TSD[int, TSS[str]]) -> TSD[str, TS[int]]:
        return rekey(ts, new_keys)

    fd = frozendict
    assert eval_node(
        g,
        [None, {1: 1, 3: 3}, {2: 2}, None, {2: REMOVE}, None],  # TSD
        [{1: {"a"}, 2: {"b"}}, None, None, {1: set_delta(added={"c", "d"}, removed={"a"}, tp=str)}, None, {1: REMOVE}],
    ) == [  # key mappings
        None,
        fd({"a": 1}),
        fd({"b": 2}),
        fd({"c": 1, "d": 1, "a": REMOVE}),
        fd({"b": REMOVE}),
        fd({"c": REMOVE, "d": REMOVE}),
    ]  # expected results


def test_flip():
    @graph
    def g(ts: TSD[int, TS[str]]) -> TSD[str, TS[int]]:
        return flip(ts)

    fd = frozendict
    assert eval_node(g, [{1: "a", 2: "b"}, {1: "c"}, {2: REMOVE}]) == [
        fd({"a": 1, "b": 2}),
        fd({"c": 1, "a": REMOVE}),
        fd({"b": REMOVE}),
    ]


@pytest.mark.parametrize(
    ("change", "delta", "value"),
    [
        ({1: "y", 2: "x"}, {"x": 20, "y": 10}, {"x": 20, "y": 10}),
        ({1: "y", 2: "z"}, {"x": REMOVE, "y": 10, "z": 20}, {"y": 10, "z": 20}),
    ],
    ids=["swap", "shift"],
)
@pytest.mark.parametrize("set_valued", [False, True])
def test_rekey_swap_and_shift_keep_every_live_entry(set_valued, change, delta, value):
    """A key one source leaves may be the key another takes (hgraph#2345)."""
    first = {1: "x", 2: "y"}
    if set_valued:
        change = {k: set_delta(added={new}, removed={first[k]}, tp=str) for k, new in change.items()}
        first = {k: {target} for k, target in first.items()}

    @compute_node
    def whole(ts: TSD[str, TS[int]]) -> TS[frozendict[str, int]]:
        return frozendict(ts.value)

    @graph
    def g(ts: TSD[int, TS[int]], new_keys: TSD[int, TSS[str] if set_valued else TS[str]]) -> TSD[str, TS[int]]:
        return rekey(ts, new_keys)

    @graph
    def h(
        ts: TSD[int, TS[int]], new_keys: TSD[int, TSS[str] if set_valued else TS[str]]
    ) -> TS[frozendict[str, int]]:
        return whole(rekey(ts, new_keys))

    inputs = [{1: 10, 2: 20}, None], [first, change]
    before = fd({"x": 10, "y": 20})
    assert eval_node(g, *inputs) == [before, fd(delta)]
    assert eval_node(h, *inputs) == [before, fd(value)]


@pytest.mark.parametrize(
    ("change", "fourth", "expected"),
    [
        ("y", None, [None, {"y": 12}]),
        (REMOVE, None, [None, None]),
        ("y", {1: 11}, [{"y": 11}, {"y": 12}]),
    ],
    ids=["changed", "removed", "changed-on-return"],
)
@pytest.mark.parametrize("set_valued", [False, True])
def test_rekey_mapping_of_an_absent_source_keeps_the_new_owner(set_valued, change, fourth, expected):
    """A source outside ``ts`` keeps its mapping but not its target (hgraph#2460)."""

    @graph
    def g(ts: TSD[int, TS[int]], new_keys: TSD[int, TSS[str] if set_valued else TS[str]]) -> TSD[str, TS[int]]:
        return rekey(ts, new_keys)

    target = {"x"} if set_valued else "x"
    if set_valued and change is not REMOVE:
        change = set_delta(added={change}, removed={"x"}, tp=str)

    assert eval_node(
        g,
        [{1: 10}, {1: REMOVE}, {2: 20}, fourth, {1: 12}],
        [{1: target}, None, {2: target}, {1: change}, None],
    ) == [{"x": 10}, {"x": REMOVE}, {"x": 20}, *expected]


@pytest.mark.parametrize(
    ("change", "delta", "value"),
    [
        ({1: "b", 2: "a"}, {"a": 2, "b": 1}, {"a": 2, "b": 1}),
        ({1: "b", 2: "c"}, {"a": REMOVE, "b": 1, "c": 2}, {"b": 1, "c": 2}),
    ],
    ids=["swap", "shift"],
)
def test_flip_swap_and_shift_keep_every_live_entry(change, delta, value):
    """A value one key leaves may be the value another takes (hgraph#2345)."""

    @compute_node
    def whole(ts: TSD[str, TS[int]]) -> TS[frozendict[str, int]]:
        return frozendict(ts.value)

    @graph
    def g(ts: TSD[int, TS[str]]) -> TSD[str, TS[int]]:
        return flip(ts)

    @graph
    def h(ts: TSD[int, TS[str]]) -> TS[frozendict[str, int]]:
        return whole(flip(ts))

    inputs = [{1: "a", 2: "b"}, change]
    before = fd({"a": 1, "b": 2})
    assert eval_node(g, inputs) == [before, fd(delta)]
    assert eval_node(h, inputs) == [before, fd(value)]


def test_flip_tsd_non_unique():
    @graph
    def g(ts: TSD[int, TS[str]]) -> TSD[str, TSS[int]]:
        return flip(ts, unique=False)

    assert eval_node(g, [{1: "a", 2: "b"}, {1: "c", 2: "b"}, {1: "c", 4: "c"}, {1: REMOVE, 4: REMOVE}]) == [
        {"a": {1}, "b": {2}},
        {"c": {1}, "a": REMOVE},
        {"c": {4}},
        {"c": REMOVE},
    ]


def test_flip_keys():
    @graph
    def g(ts: TSD[int, TSD[str, TS[int]]]) -> TSD[str, TSD[int, TS[int]]]:
        return flip_keys(ts)

    fd = frozendict
    assert eval_node(g, [{1: {"a": 5, "d": 4}, 2: {"b": 6}}, {1: {"c": 5, "a": REMOVE}}, {2: REMOVE}]) == [
        fd({"a": fd({1: 5}), "d": fd({1: 4}), "b": fd({2: 6})}),
        fd({"c": fd({1: 5}), "a": REMOVE}),
        fd({"b": REMOVE}),
    ]


def test_collapse_keys_tsd():
    @graph
    def g(ts: TSD[int, TSD[str, TS[int]]]) -> TSD[Tuple[int, str], TS[int]]:
        return collapse_keys(ts)

    fd = frozendict
    assert eval_node(g, [{1: {"a": 5}, 2: {"b": 6}}, {1: {"c": 5, "a": REMOVE}}, {2: REMOVE}]) == [
        fd({(1, "a"): 5, (2, "b"): 6}),
        fd({(1, "c"): 5, (1, "a"): REMOVE}),
        fd({(2, "b"): REMOVE}),
    ]


def test_collapse_more_keys_tsd():
    @graph
    def g(ts: TSD[int, TSD[str, TSD[bool, TS[int]]]]) -> TSD[Tuple[int, str, bool], TS[int]]:
        return collapse_keys(ts)

    fd = frozendict
    assert eval_node(
        g,
        [
            {1: {"a": {True: 5}}, 2: {"b": {False: 6}}}, 
            {1: {"c": {True: 5}, "a": REMOVE}}, 
            {2: REMOVE},
            None,
        ],
    ) == [
        fd({(1, "a", True): 5, (2, "b", False): 6}),
        fd({(1, "c", True): 5, (1, "a", True): REMOVE}),
        fd({(2, "b", False): REMOVE}),
        None
    ]


def test_uncollapse_keys_tsd():
    @graph
    def g(ts: TSD[Tuple[int, str], TS[int]]) -> TSD[int, TSD[str, TS[int]]]:
        return uncollapse_keys(ts)

    fd = frozendict
    assert eval_node(g, [{(1, "a"): 5, (2, "b"): 6}, {(1, "c"): 5, (1, "a"): REMOVE}, {(2, "b"): REMOVE}]) == [
        fd({1: fd({"a": 5}), 2: fd({"b": 6})}),
        fd({1: fd({"c": 5, "a": REMOVE})}),
        fd({2: REMOVE}),
    ]


def test_uncollapse_keys_tsd_keep_empty():
    @graph
    def g(ts: TSD[Tuple[int, str], TS[int]]) -> TSD[int, TSD[str, TS[int]]]:
        return uncollapse_keys(ts, remove_empty=False)

    assert eval_node(g, [{(1, "a"): 5, (2, "b"): 6}, {(1, "c"): 5, (1, "a"): REMOVE}, {(2, "b"): REMOVE}]) == [
        {1: {"a": 5}, 2: {"b": 6}},
        {1: {"c": 5, "a": REMOVE}},
        {2: {"b": REMOVE}},
    ]


def test_uncollapse_more_keys_tsd():
    @graph
    def g(ts: TSD[Tuple[int, str, bool], TS[int]]) -> TSD[int, TSD[str, TSD[bool, TS[int]]]]:
        return uncollapse_keys(ts)

    assert eval_node(
        g,
        [
            {(1, "a", True): 5, (2, "b", False): 6, (2, "b", True): 7},
            {(2, "b", False): REMOVE},
            {(1, "a", False): 5, (1, "a", True): REMOVE},
            {(2, "c", True): 6},
            {(2, "b", True): REMOVE},
            {(2, "c", True): REMOVE},
        ],
    ) == [
        {1: {"a": {True: 5}}, 2: {"b": {False: 6, True: 7}}},
        {2: {"b": {False: REMOVE}}},
        {1: {"a": {True: REMOVE, False: 5}}},
        {2: {"c": {True: 6}}},
        {2: {"b": REMOVE}},
        {2: REMOVE},
    ]


def test_uncollapse_more_keys_tsd_keep_empty():
    @graph
    def g(ts: TSD[Tuple[int, str, bool], TS[int]]) -> TSD[int, TSD[str, TSD[bool, TS[int]]]]:
        return uncollapse_keys(ts, remove_empty=False)

    assert eval_node(
        g,
        [
            {(1, "a", True): 5, (2, "b", False): 6, (2, "b", True): 7},
            {(2, "b", False): REMOVE},
            {(1, "a", False): 5, (1, "a", True): REMOVE},
            {(2, "c", True): 6},
            {(2, "b", True): REMOVE},
            {(2, "c", True): REMOVE},
        ],
    ) == [
        {1: {"a": {True: 5}}, 2: {"b": {False: 6, True: 7}}},
        {2: {"b": {False: REMOVE}}},
        {1: {"a": {True: REMOVE, False: 5}}},
        {2: {"c": {True: 6}}},
        {2: {"b": {True: REMOVE}}},
        {2: {"c": {True: REMOVE}}},
    ]


def test_merge_tsd():
    @graph
    def g(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return merge(tsd1, tsd2)

    assert eval_node(
        g, tsd1=[{1: 1, 2: 2}, None, {1: REMOVE}, {}], tsd2=[{1: 5, 3: 6}, {3: 8, 2: 4}, {}, {1: REMOVE}]
    ) == [fd({1: 1, 2: 2, 3: 6}), fd({2: 4, 3: 8}), fd({1: 5}), fd({1: REMOVE})]


def test_merge_tsd_disjoint():
    @graph
    def g(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return merge(tsd1, tsd2, disjoint=True)

    assert eval_node(
        g, tsd1=[{1: 1, 2: 2}, {2: 4}, {1: REMOVE}, {}], tsd2=[{1: 5, 3: 6}, {1: 5, 3: 8}, {}, {1: REMOVE}]
    ) == [fd({1: 1, 2: 2, 3: 6}), fd({2: 4, 3: 8}), fd({1: 5}), fd({1: REMOVE})]


def test_collect_materializes_disjoint_merge_references():
    @graph
    def g(lhs: TSD[int, TS[int]], rhs: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return collect[TSD](merge(lhs, rhs, disjoint=True))

    assert eval_node(
        g,
        lhs=[{1: 1}, {1: 2}],
        rhs=[{2: 3}, {2: 4}],
    ) == [fd({1: 1, 2: 3}), fd({1: 2, 2: 4})]


def test_merge_nested_tsd():
    assert eval_node(
        merge,
        tsl=[
            ({1: {1: 1}, 2: {2: 2}}, {1: {1: 5}, 3: {3: 6}}),
            ({2: {2: 4}}, {3: {3: 8}}),
            ({1: REMOVE, 2: {2: REMOVE}}, {}),
            ({}, {1: REMOVE}),
        ],
        resolution_dict={"tsl": TSL[TSD[int, TSD[int, TS[int]]], Size[2]]},
    ) == [
        fd({1: fd({1: 1}), 2: fd({2: 2}), 3: fd({3: 6})}),
        fd({2: fd({2: 4}), 3: fd({3: 8})}),
        fd({1: fd({1: 5}), 2: fd({2: REMOVE})}),
        fd({1: REMOVE}),
    ]


def test_tsd_partition():
    @graph
    def g(ts: TSD[int, TS[int]], partitions: TSD[int, TS[str]]) -> TSD[str, TSD[int, TS[int]]]:
        return partition[K:int, K_1:str, TIME_SERIES_TYPE : TS[int]](ts, partitions)

    assert eval_node(
        g,
        [{1: 1, 2: 2, 3: 3}, {1: 4, 2: 5, 3: 6}, {1: REMOVE}],
        [{1: "odd"}, {2: "even", 3: "odd"}, None, {2: REMOVE}, {3: "prime"}],
    ) == [
        {"odd": {1: 1}},
        {"odd": {1: 4, 3: 6}, "even": {2: 5}},
        {"odd": {1: REMOVE}},
        {"even": {2: REMOVE}},
        {"prime": {3: 6}, "odd": {3: REMOVE}},
    ]


def test_partition_with_reduce():
    @dataclass(frozen=True)
    class MockKey(CompoundScalar):
        a: str = None
        b: str = None
        c: str = None

    @graph
    def g(tsd: TSD[MockKey, TS[float]]) -> TSD[MockKey, TS[float]]:
        partitioned = partition(tsd, map_(lambda key: combine[TS[MockKey]](a=key.a, b=key.b), __keys__=tsd.key_set))
        return map_(lambda x: x.reduce(add_), partitioned)

    key1 = MockKey(a="a", b="b", c="c")
    key2 = MockKey(a="a", b="b", c="d")
    results = eval_node(g, [{key1: 20.0, key2: 100.0}, {key2: REMOVE}], __elide__=True)
    for result in results:
        for key in result:
            assert key is not None


def test_partition_receives_mapped_key_when_child_becomes_valid_late():
    @graph
    def late(value: TS[float]) -> TS[float]:
        return sample(schedule(MIN_TD, max_ticks=1), value)

    @graph
    def g(ts: TSD[str, TS[float]]) -> TSD[str, TS[float]]:
        delayed = map_(late, ts)
        partitions = map_(lambda key: key, __keys__=delayed.key_set, __key_arg__="key")
        return map_(lambda bucket: bucket.reduce(add_), partition(delayed, partitions))

    assert eval_node(
        g,
        [{"a": 1.0}, {"b": 2.0}, None, None, None],
        __elide__=True,
    ) == [{"a": 1.0}, {"b": 2.0}]


def test_tsd_unpartition():
    @graph
    def g(tsd: TSD[str, TSD[int, TS[int]]]) -> TSD[int, TS[int]]:
        return unpartition(tsd)

    assert eval_node(
        g,
        [
            {"odd": {1: 1}},
            {"odd": {1: 4, 3: 6}, "even": {2: 5}},
            {"odd": {1: REMOVE}},
            {"even": {2: REMOVE}},
            {"prime": {3: 6}, "odd": {3: REMOVE}},
        ],
    ) == [{1: 1}, {1: 4, 3: 6, 2: 5}, {1: REMOVE}, {2: REMOVE}, {3: 6}]


def test_tsd_unpartition_with_structured_values():
    @graph
    def g(tsd: TSD[str, TSD[str, TSD[int, TS[int]]]]) -> TSD[str, TSD[int, TS[int]]]:
        return unpartition(tsd)

    assert eval_node(
        g,
        [
            {"outer": {"inner": {1: 2}}},
            {"outer": {"inner": {2: 3}}},
            {"outer": REMOVE},
        ],
    ) == [
        {"inner": {1: 2}},
        {"inner": {2: 3}},
        {"inner": REMOVE},
    ]


def test_sub_tsds_initial_lhs_valid_before_rhs():
    @graph
    def app(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return tsd1 - tsd2

    assert eval_node(app, [{1: 1}, {2: 2}], [None, {3: 2}]) == [None, {1: 1, 2: 2}]


def test_bit_or_tsds():
    @graph
    def app(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return tsd1 | tsd2

    assert eval_node(app, [{1: 1}, {2: 2}], [{2: 3}, {3: 2}]) == [frozendict({1: 1, 2: 3}), frozendict({2: 2, 3: 2})]


def test_bit_and_tsds():
    @graph
    def app(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return tsd1 & tsd2

    assert eval_node(app, [{1: 1}, {2: 2}], [{2: 3}, {3: 2}]) == [{}, frozendict({2: 2})]


def test_bit_xor_tsds():
    @graph
    def app(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return tsd1 ^ tsd2

    assert eval_node(app, [{1: 1}, {2: 2}], [{2: 3}, {3: 2}]) == [
        frozendict({1: 1, 2: 3}),
        frozendict({3: 2, 2: REMOVE}),
    ]


def test_eq_tsds():
    @graph
    def app(tsd1: TSD[int, TS[int]], tsd2: TSD[int, TS[int]]) -> TS[bool]:
        return tsd1 == tsd2

    assert eval_node(app, [{1: 1}, {2: 2}], [{2: 2}, {1: 1}]) == [False, True]


def test_eq_tsds_with_epsilon():
    @graph
    def app(tsd1: TSD[int, TS[float]], tsd2: TSD[int, TS[float]], epsilon: TS[float]) -> TS[bool]:
        return eq_(tsd1, tsd2, epsilon=epsilon)

    assert eval_node(app, [{1: 1.00001}, {2: 2.0}], [{2: 2.00001}, {1: 1.00002}], [0.0001, None, 0.000001]) == [
        False,
        True,
        False,
    ]


@pytest.mark.parametrize(["tp", "expected", "values"], [[TSD[int, TS[int]], [0, 1, 0], [{}, {0: 1}, {0: REMOVE}]]])
def test_len_tsd(tp, expected, values):
    assert eval_node(len_, values, resolution_dict={"ts": tp}) == expected


def test_min_tsd_unary():
    @graph
    def app(tsd: TSD[int, TS[float]]) -> TS[float]:
        return min_(tsd)

    assert eval_node(app, [{3: 2.0}]) == [2.0]


def test_max_tsd_unary():
    @graph
    def app(tsd: TSD[int, TS[int]]) -> TS[int]:
        return max_(tsd)

    assert eval_node(app, [{3: 2, 100: -100}]) == [2]


def test_sum_tsd_unary():
    @graph
    def app(tsd: TSD[int, TS[int]]) -> TS[int]:
        from hgraph import log_

        log_("TSD {}", tsd)
        return sum_(tsd)

    assert eval_node(app, [None, frozendict({}), {3: 2, 1: 100}]) == [None, 0, 102]


def test_str_tsd():
    @graph
    def app(tsd: TSD[int, TS[int]]) -> TS[str]:
        return str_(tsd)

    assert eval_node(app, [{3: 2}]) == ["{3: 2}"]


def test_keys_as_tss():
    @graph
    def g(tsd: TSD[int, TS[int]]) -> TSS[int]:
        return keys_(tsd)

    assert eval_node(g, [{1: 1, 2: 2, 3: 3}, {1: REMOVE}]) == [{1, 2, 3}, {Removed(1)}]


def test_keys_as_set():
    @graph
    def g(tsd: TSD[int, TS[int]]) -> TS[Set[int]]:
        return keys_[OUT : TS[Set[int]]](tsd)

    assert eval_node(g, [{1: 1, 2: 2, 3: 3}, {1: REMOVE}]) == [{1, 2, 3}, {2, 3}]


@reference_service
def example_service(path: str = default_path) -> TSD[str, TS[float]]: ...


@service_impl(interfaces=[example_service])
def example_service_1() -> TSD[str, TS[float]]:
    return const(fd({"a": 1.0}), tp=TSD[str, TS[float]], delay=MIN_TD)


@service_impl(interfaces=[example_service])
def example_service_2() -> TSD[str, TS[float]]:
    return const(fd({"a": 2.0}), tp=TSD[str, TS[float]], delay=MIN_TD * 2)


@service_impl(interfaces=[example_service])
def example_service_3() -> TSD[str, TS[float]]:
    return merge(example_service("1"), example_service("2"))


# @pytest.mark.xfail(strict=True, reason="Failure to untangle reference for map")
def test_merge_references_map_failure():
    @graph
    def g() -> TSD[str, TS[float]]:
        register_service("1", example_service_1)
        register_service("2", example_service_2)
        register_service(default_path, example_service_3)
        out = map_(lambda x: x + 1.0, example_service())
        return out

    assert eval_node(g) == [None, fd({"a": 2.0}), fd({"a": 3.0})]


def test_combine_tsl_tsl_to_tsd():
    @graph
    def g(keys: TSL[TS[str], Size[2]], values: TSL[TS[float], Size[2]], strict: bool) -> TSD[str, TS[float]]:
        from hgraph import combine

        return combine[TSD](keys, values, __strict__=strict)

    assert eval_node(g, [("a", None), ("b", None)], [(1.0, None)], False) == [fd(a=1.0), fd(a=REMOVE, b=1.0)]
    assert eval_node(g, [("a", None), (None, "b")], [(1.0, None), (None, 2.0)], True) == [None, fd(a=1.0, b=2.0)]

    @graph
    def default_strict(
        keys: TSL[TS[str], Size[2]], values: TSL[TS[float], Size[2]]
    ) -> TSD[str, TS[float]]:
        from hgraph import combine

        return combine[TSD](keys, values)

    assert eval_node(
        default_strict,
        [("a", None), (None, "b")],
        [(1.0, None), (None, 2.0)],
    ) == [None, fd(a=1.0, b=2.0)]


def test_combine_tuple_tsl_to_tsd():
    @graph
    def g(keys: tuple[str, ...], ts1: TS[float], ts2: TS[float], strict: bool) -> TSD[str, TS[float]]:
        from hgraph import combine

        return combine[TSD](keys, ts1, ts2, __strict__=strict)

    assert eval_node(g, ("a", "b"), [1.0, None], [None, 2.0], strict=False) == [fd(a=1.0), fd(b=2.0)]


def test_combine_tuple_tuple_to_tsd():
    @graph
    def g(keys: TS[tuple[str, ...]], ts: TS[tuple[float, ...]]) -> TSD[str, TS[float]]:
        from hgraph import combine

        return combine[TSD](keys, ts)

    assert eval_node(g, [("a", "b")], [(1.0, 2.0)]) == [fd(a=1.0, b=2.0)]


def test_tsd_values_as_tss():
    @graph
    def g(tsd: TSD[int, TS[int]]) -> TSS[int]:
        return values_(tsd)

    actual = eval_node(g, [{1: 4, 2: 5, 3: 6}, {1: REMOVE}])
    assert actual == [
        set_delta(added={4, 5, 6}, removed=set(), tp=int),
        set_delta(added=set(), removed={4}, tp=int),
    ]


def test_keys_where_true():
    assert eval_node(
        keys_where_true[K:int], [{1: True, 2: False, 3: True}, {1: False, 2: True, 3: False}, {2: REMOVE}]
    ) == [{1, 3}, {Removed(1), 2, Removed(3)}, {Removed(2)}]


def test_where_true():
    assert eval_node(
        where_true[K:int], [{1: True, 2: False, 3: True}, {1: False, 2: True, 3: False}, {2: REMOVE}]
    ) == [{1: True, 3: True}, {1: REMOVE, 2: True, 3: REMOVE}, {2: REMOVE}]


def test_filter_by_tsd():
    @graph
    def g(values: TSD[str, TS[int]], c: TS[int]) -> TSD[str, TS[int]]:
        return filter_by(values, lambda x, c_: x > c, c_=c)

    assert eval_node(
        g,
        [{"1": 1, "2": 2, "3": 3}, None, {"1": REMOVE}],
        [2, 0],
    ) == [{"3": 3}, {"1": 1, "2": 2}, {"1": REMOVE}]


def test_getitem_missing_changing_and_recovered_key():
    @graph
    def lookup(ts: TSD[int, TS[int]], key: TS[int]) -> TS[int]:
        return ts[key]

    assert eval_node(
        lookup,
        [{2: 20}, {3: 30}, {1: 10}, {1: 11}, {1: REMOVE}, {1: 12}, {4: 40}, {5: 50}],
        [1, None, None, None, None, None, 5, None],
    ) == [None, None, 10, 11, None, 12, None, 50]
