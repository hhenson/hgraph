"""Non-identity reduce ``zero`` semantics (documented upstream deviation).

``reduce`` assumes ``zero`` is the identity of the combiner. When it is not,
released hgraph's node-tree implementation applies ``zero`` a
capacity-history-dependent number of times: freed and padding tree leaves are
re-bound to ``zero``, so the result depends on how large the internal tree
previously grew (e.g. an emptied TSD publishes ``2*zero`` or ``4*zero``
depending on the prior key count). Upstream's own suite only ever exercises
identity zeros, so that behaviour is an implementation artifact, not a
contract.

hg_cpp instead applies ``zero`` deterministically:

- no live values  -> the result is ``zero``
- one live value  -> the result is ``func(value, zero)``
- two or more     -> ``zero`` is not an operand

When ``zero`` is OMITTED the two implementations differ only on empty input:
released hgraph always applies an inferred identity zero (an empty TSD ticks
``0`` for int add), while hg_cpp never infers one — with no live values the
output is INVALID: it never becomes valid if the collection never ticks, and
it is invalidated (not merely left un-ticked) when the collection empties.
For any non-empty input both produce identical results.

With an identity ``zero`` the implementations agree once the same values are
valid. During mapped phantom-slot startup, hg_cpp reduces the currently-valid
subset (which can be empty and therefore publishes the explicit zero), while
released hgraph may wait; that accepted #95 timing deviation is documented in
``nested_graphs.rst``. These tests pin the hg_cpp behaviour for both arities.
See issue #44 and the documented reduce deviations in
``docs/source/developer_guide/parity_matrix.rst``.
"""

import pytest

import hgraph as hg
from hgraph import TS, TSD, TSL, TSS, Size, graph
from hgraph.test import eval_node


def _map_reduce(increment: int, zero: int):
    @graph
    def map_reduce(values: TSD[str, TS[int]]) -> TS[int]:
        mapped = hg.map_(lambda value: value + increment, values)
        return hg.reduce(lambda lhs, rhs: lhs + rhs, mapped, zero)

    return map_reduce


def test_issue_44_singleton_then_empty():
    # The issue #44 minimized recipe. Released hgraph publishes [-8, -6]
    # (empty == 2*zero, from a capacity-2 tree); hg_cpp publishes zero itself.
    out = eval_node(_map_reduce(increment=-3, zero=-3), [{"a": -2}, {"a": hg.REMOVE}])
    assert out == [-8, -3]


def test_three_live_values_do_not_include_zero():
    # Released hgraph pads the capacity-4 tree with one zero leaf (result 3);
    # hg_cpp folds only the live values.
    out = eval_node(_map_reduce(increment=0, zero=-3), [{"a": 1, "b": 2, "c": 3}])
    assert out == [6]


def test_emptied_result_is_zero_regardless_of_history():
    # Released hgraph publishes 4*zero (-12) here because the tree grew to
    # four leaves; hg_cpp's empty result is always exactly zero.
    out = eval_node(
        _map_reduce(increment=0, zero=-3),
        [
            {"a": 1, "b": 2, "c": 3, "d": 4},
            {"a": hg.REMOVE, "b": hg.REMOVE, "c": hg.REMOVE, "d": hg.REMOVE},
        ],
    )
    assert out == [10, -3]


def test_never_ticking_tsd_publishes_zero():
    # Issue #46 family: a TSD that never becomes valid still publishes zero
    # once. Released hgraph publishes 2*zero (both leaves of its initial
    # capacity-2 tree are bound to zero).
    out = eval_node(_map_reduce(increment=3, zero=-2), [None, None, None])
    assert out == [-2, None, None]


def test_final_list_removals_and_zero_publications_remain_distinct():
    list_type = hg.TSL[TS[int], hg.Size[-1]]

    @graph
    def total(values: list_type, zero: TS[int]) -> TS[int]:
        return hg.reduce(hg.add_, values, zero)

    @graph
    def without_zero(values: list_type) -> TS[int]:
        return hg.reduce(hg.add_, values)

    edits = [{0: 3, 1: 4}, {0: hg.REMOVE, 1: hg.REMOVE}, {0: hg.REMOVE}, None, {0: 8}, None]
    assert eval_node(total, edits, [0, 5, None, 5, None, 5]) == [7, 5, None, 5, 13, 13]
    assert eval_node(total, edits, [0, None, None, 5, None, 5]) == [7, 0, None, 5, 13, 13]
    assert eval_node(without_zero, edits) == [7, None, None, None, 8, None]


@pytest.mark.parametrize(("zero_kind", "zeros", "publications"), [
    ("constant", [None] * 7, [7, 5, None, None, None, 13, None]),
    ("dynamic", [0, None, None, 5, 5, None, 5], [7, 0, None, 5, 5, 13, 13]),
    ("dynamic", [None, None, None, 5, 5, None, None], [7, None, None, 5, 5, 13, None]),
    ("dynamic", [None] * 7, [7, None, None, None, None, None, None]),
    ("omitted", [None] * 7, [7, None, None, None, None, 8, None]),
])
def test_withdrawing_the_list_restores_the_initial_zero(zero_kind, zeros, publications):
    list_type = hg.TSL[TS[int], hg.Size[-1]]
    observations = []

    @hg.compute_node
    def list_owner(step: TS[int], _output: list_type = None) -> list_type:
        if step.value == 0:
            return (3, 4)
        if step.value in (1, 2):
            _output.invalidate()
        if step.value == 5:
            return {0: 8}

    @hg.compute_node
    def cold_owner(step: TS[int]) -> list_type:
        if step.value == 5:
            return {0: 8}

    @hg.compute_node(active=("step",), valid=("step",))
    def inspect(step: TS[int], result: TS[int], cold: TS[int]) -> TS[int]:
        observations.append(tuple((ts.valid, ts.modified, ts.value if ts.valid else None)
                                  for ts in (result, cold)))
        return step.value

    @graph
    def total(step: TS[int], zero: TS[int]) -> TS[int]:
        zero_args = () if zero_kind == "omitted" else (5 if zero_kind == "constant" else zero,)
        warm = hg.reduce(hg.add_, list_owner(step), *zero_args)
        cold = hg.reduce(hg.add_, cold_owner(step), *zero_args)
        return inspect(step, warm, cold)

    eval_node(total, list(range(7)), zeros)
    assert [value if valid and modified else None for (valid, modified, value), _ in observations] == publications
    # At withdrawal the warm result can change to the already-held cold value.
    warm, cold = observations[1]
    assert (warm[0], warm[2]) == (cold[0], cold[2])
    assert all(warm == cold for warm, cold in observations[2:])


def test_identity_zero_matches_upstream():
    # With the combiner's identity, both implementations agree on every tick.
    out = eval_node(
        _map_reduce(increment=0, zero=0),
        [{"a": 1, "b": 2, "c": 3}, {"a": hg.REMOVE, "b": hg.REMOVE, "c": hg.REMOVE}],
    )
    assert out == [6, 0]


def test_explicit_zero_tracks_valid_values_through_forwarded_mesh_slots():
    @graph
    def double(value: TS[int]) -> TS[int]:
        return value * 2

    @graph
    def negate(value: TS[int]) -> TS[int]:
        return value * -1

    @graph
    def switched_child(key: TS[str], selector: TS[str]) -> TS[int]:
        return hg.switch_(
            selector,
            {"double": double, "negate": negate},
            hg.len_(key),
        )

    @graph
    def mesh_reduce(keys: TSS[str], selector: TS[str]) -> TS[int]:
        meshed = hg.mesh_(
            switched_child,
            selector,
            __keys__=keys,
            __key_arg__="key",
        )
        return hg.reduce(lambda lhs, rhs: lhs + rhs, meshed, 0)

    # A live mesh slot whose forwarded switch target is still invalid is not a
    # live reduction value. The explicit zero therefore publishes first; the
    # child joins once selected and removing its key returns to zero.
    out = eval_node(
        mesh_reduce,
        [
            hg.set_delta(added={"k"}, tp=str),
            None,
            None,
            hg.set_delta(removed={"k"}, tp=str),
        ],
        [None, "double", "negate", None],
    )
    assert out == [0, 2, -1, 0]


def test_reduce_mapped_bundle_collection_projection_dereferences_key_set_source():
    class NestedBundle(hg.TimeSeriesSchema):
        values: TSD[str, TS[int]]

    @graph
    def wrap(values: TSD[str, TS[int]]) -> hg.TSB[NestedBundle]:
        return hg.combine[hg.TSB[NestedBundle]](values=values)

    @graph
    def reduce_projected(
        values: TSD[str, TSD[str, TS[int]]],
    ) -> TSD[str, TS[int]]:
        projected = hg.map_(wrap, values).values
        return projected.reduce(
            lambda lhs, rhs: hg.map_(lambda x, y: x + y, lhs, rhs)
        )

    # The projected values are REF[TSD]. Two outer keys instantiate the
    # combiner, whose inner map binds each operand's key-set projection.
    assert eval_node(
        reduce_projected,
        [{"a": {"x": 1}, "b": {"x": 2}}],
        __elide__=True,
    ) == [{"x": 3}]


def _map_reduce_no_zero(increment: int):
    @graph
    def map_reduce(values: TSD[str, TS[int]]) -> TS[int]:
        mapped = hg.map_(lambda value: value + increment, values)
        return hg.reduce(lambda lhs, rhs: lhs + rhs, mapped)

    return map_reduce


def test_omitted_zero_never_ticking_tsd_stays_invalid():
    # Documented deviation (empty input only): released hgraph infers an
    # identity zero and ticks 0 immediately; hg_cpp never infers a zero, so
    # with no live values the output remains invalid and never ticks.
    out = eval_node(_map_reduce_no_zero(increment=3), [None, None, None])
    assert out is None


def test_omitted_zero_emptied_tsd_becomes_invalid():
    # Documented deviation (empty input only): on emptying, released hgraph
    # ticks the inferred zero (0); hg_cpp invalidates the output instead (no
    # tick appears in the trace, and the value is gone, not retained).
    out = eval_node(
        _map_reduce_no_zero(increment=0),
        [{"a": 1}, {"b": 2}, {"a": hg.REMOVE, "b": hg.REMOVE}],
    )
    assert out == [1, 3, None]

    # Pin the invalidation itself, not just the missing tick.
    @hg.compute_node(valid=("trigger",), active=("trigger",))
    def probe(trigger: TS[int], value: TS[int]) -> TS[str]:
        return f"valid={value.valid}" + (
            f" value={value.value}" if value.valid else ""
        )

    @graph
    def probed(values: TSD[str, TS[int]], trigger: TS[int]) -> TS[str]:
        reduced = hg.reduce(lambda lhs, rhs: lhs + rhs, values)
        return probe(trigger, reduced)

    out = eval_node(
        probed,
        [{"a": 1}, {"b": 2}, {"a": hg.REMOVE, "b": hg.REMOVE}, None],
        [1, 2, 3, 4],
    )
    assert out == [
        "valid=True value=1",
        "valid=True value=3",
        "valid=False",
        "valid=False",
    ]


def test_omitted_zero_matches_upstream_while_values_are_live():
    # Outside the empty case the omitted-zero arity matches released hgraph
    # exactly: live values fold with no zero operand.
    out = eval_node(
        _map_reduce_no_zero(increment=0),
        [{"a": 1, "b": 2, "c": 3}, {"a": 5}, {"c": hg.REMOVE}],
    )
    assert out == [6, 10, 7]


@hg.generator
def _ordered_delayed_source() -> hg.TS[int]:
    yield 5 * hg.MIN_TD, 42
    yield 3 * hg.MIN_TD, 43


@hg.graph
def _ordered_delayed_combiner(lhs: hg.TS[int], rhs: hg.TS[int]) -> hg.TS[int]:
    return _ordered_delayed_source()


@hg.graph
def _ordered_delayed_reduce(values: hg.TSD[int, hg.TS[int]], zero: hg.TS[int]) -> hg.TS[int]:
    return hg.reduce(_ordered_delayed_combiner, values, zero, is_associative=False)


def test_ordered_reduce_retains_delayed_source_schedules():
    assert eval_node(_ordered_delayed_reduce, [{0: 1}] + [None] * 9, [0] + [None] * 9) == [
        None, None, None, None, None, 42, None, None, 43, None
    ]


def test_ordered_reduce_samples_a_dictionary_first_selected_after_publication():
    book = TSD[int, TS[int]]

    @hg.compute_node
    def decimal_fold(accumulator: TS[int], member: TS[int]) -> TS[int]:
        assert member.modified
        assert member.delta_value == member.value
        return 10 * accumulator.value + member.value

    @graph
    def fold(left: book, right: book, choose_right: TS[bool], zero: TS[int]) -> TS[int]:
        return hg.reduce(decimal_fold, hg.if_then_else(choose_right, right, left), zero, is_associative=False)

    assert eval_node(fold, [{0: 1, 1: 2}], [{0: 10, 1: 20}], [None, False, True], [None, 100]) == [
        None, 10012, 10120,
    ]


def test_ordered_reduce_retarget_keeps_a_deduplicated_output_quiet():
    book = TSD[int, TS[int]]

    @graph
    def combine(accumulator: TS[int], member: TS[int]) -> TS[int]:
        return hg.dedup(10 * accumulator + member)

    @graph
    def fold(left: book, right: book, choose_right: TS[bool], zero: TS[int]) -> TS[int]:
        return hg.reduce(combine, hg.if_then_else(choose_right, right, left), zero, is_associative=False)

    assert eval_node(fold, [{0: 1, 1: 2}], [{0: 1, 1: 2}, None, {1: 3}], [False, True], [100]) == [
        10012, None, 10013,
    ]


@pytest.mark.parametrize("is_associative", [False, True], ids=["ordered", "associative"])
def test_reduce_publishes_a_re_pointed_bundle_zero_on_an_empty_collection(is_associative):
    """hgraph#1928: the associative form decided from the zero's root handle, which a
    bundle zero behind a reference keeps while its fields follow the reference."""

    class Seed(hg.TimeSeriesSchema):
        a: TS[int]
        b: TS[int]

    seed = hg.TSB[Seed]
    book = TSD[int, seed]

    @graph
    def pick_left(accumulator: seed, member: seed) -> seed:
        return accumulator

    @graph
    def fold(values: book, left: seed, right: seed, choose_right: TS[bool]) -> seed:
        return hg.reduce(
            pick_left, values, hg.if_then_else(choose_right, right, left), is_associative=is_associative
        )

    assert eval_node(
        fold,
        [{}],
        [{"a": 10, "b": 20}, {"a": 11}],
        [{"a": 30, "b": 40}],
        [False, True, False],
    ) == [{"a": 10, "b": 20}, {"a": 30, "b": 40}, {"a": 11, "b": 20}]


@pytest.mark.parametrize("members", [{}, {0: 1}])
def test_ordered_reduce_retarget_samples_each_quiet_field_of_a_passed_through_zero(members):
    class Seed(hg.TimeSeriesSchema):
        a: TS[int]
        b: TS[int]

    book = TSD[int, TS[int]]
    seed = hg.TSB[Seed]

    @graph
    def pass_zero(accumulator: seed, member: TS[int]) -> seed:
        return accumulator

    @graph
    def fold(left: book, right: book, choose_right: TS[bool], zero: seed) -> seed:
        return hg.reduce(pass_zero, hg.if_then_else(choose_right, right, left), zero, is_associative=False)

    assert eval_node(fold, [members], [members], [False, True], [{"a": 10, "b": 20}, {"a": 11}]) == [
        {"a": 10, "b": 20}, {"a": 11, "b": 20},
    ]


@pytest.mark.parametrize("members", [{}, {0: 1}])
def test_ordered_reduce_forwards_dictionary_zero_removals(members):
    book = TSD[int, TS[int]]

    @hg.compute_node(valid=("choice",), active=("choice",))
    def select(choice: TS[int], left: hg.REF[book], right: hg.REF[book]) -> hg.REF[book]:
        return (left.value, right.value, hg.TimeSeriesReference.make())[choice.value]

    @graph
    def pass_zero(accumulator: book, member: TS[int]) -> book:
        return accumulator

    @graph
    def fold(values: book, choice: TS[int], left: book, right: book) -> book:
        return hg.reduce(pass_zero, values, select(choice, left, right), is_associative=False, output_type=book)

    assert eval_node(fold, [members], [0, 1, 2, 0], [{1: 10, 2: 20}], [{2: 200, 3: 300}]) == [
        {1: 10, 2: 20}, {1: hg.REMOVE, 2: 200, 3: 300}, {2: hg.REMOVE, 3: hg.REMOVE}, {1: 10, 2: 20},
    ]


def test_ordered_reduce_exposes_scalar_clear_through_a_reference_zero():
    class Seed(hg.TimeSeriesSchema):
        a: TS[int]
        b: TS[int]

    book = TSD[int, TS[int]]
    seed = hg.TSB[Seed]

    @hg.compute_node
    def source(step: TS[int], _output: hg.TS_OUT[seed] = None) -> seed:
        if step.value == 0:
            return {"a": 10, "b": 20}
        _output["a" if step.value == 1 else "b"].invalidate()

    @hg.compute_node
    def select(zero: hg.REF[seed]) -> hg.REF[seed]:
        return zero.value

    @graph
    def pass_zero(accumulator: seed, member: TS[int]) -> seed:
        return accumulator

    @hg.compute_node(valid=("step",), active=("step",))
    def observe(step: TS[int], zero: seed) -> TS[tuple[bool, bool, bool]]:
        child = zero["a" if step.value < 2 else "b"]
        return child.valid, child.modified, child.invalidated

    @graph
    def fold(values: book, step: TS[int]) -> TS[tuple[bool, bool, bool]]:
        zero = hg.reduce(pass_zero, values, select(source(step)), is_associative=False, output_type=seed)
        return observe(step, zero)

    assert eval_node(fold, [{0: 1}], [0, 1, 2]) == [
        (True, True, False), (False, False, True), (False, False, True),
    ]


@pytest.mark.parametrize("choice", [1, 2], ids=["retarget", "withdraw"])
@pytest.mark.parametrize("member, delta", [({9: 90}, {1: hg.REMOVE, 2: hg.REMOVE, 9: 90}),
                                          ({2: 200}, {1: hg.REMOVE, 2: 200})])
def test_ordered_reduce_compares_first_member_to_previously_published_zero(choice, member, delta):
    book = TSD[int, TS[int]]
    shelf = TSD[int, book]

    @hg.compute_node(valid=("choice",), active=("choice",))
    def select(choice: TS[int], left: hg.REF[book], right: hg.REF[book]) -> hg.REF[book]:
        return (left.value, right.value, hg.TimeSeriesReference.make())[choice.value]

    @graph
    def take_member(accumulator: book, member: book) -> book:
        return member

    @graph
    def fold(values: shelf, choice: TS[int], left: book, right: book) -> book:
        zero = select(choice, left, right)
        return hg.reduce(take_member, values, zero, is_associative=False, output_type=book)

    assert eval_node(fold, [{}, {0: member}], [0, choice], [{1: 10, 2: 20}], [{3: 300}]) == [
        {1: 10, 2: 20}, delta,
    ]


@pytest.mark.parametrize("binding", ["plain", "reference", "reduce"])
@pytest.mark.parametrize("members", [{}, {0: 1}])
def test_fixed_list_final_clear_exposes_its_removed_position_on_every_binding(binding, members):
    book = TSD[int, TS[int]]
    fixed = hg.TSL[TS[int], hg.Size[2]]

    @hg.compute_node
    def source(step: TS[int], _output: hg.TS_OUT[fixed] = None) -> fixed:
        if step.value == 0:
            return (10, 20)
        if step.value in (1, 2):
            _output[step.value - 1].invalidate()

    @hg.compute_node
    def select(zero: hg.REF[fixed]) -> hg.REF[fixed]:
        return zero.value

    @graph
    def pass_zero(accumulator: fixed, member: TS[int]) -> fixed:
        return accumulator

    @hg.compute_node(valid=("step",), active=("step",))
    def observe(step: TS[int], zero: fixed) -> TS[int]:
        expected_valid = step.value < 2
        assert zero.valid is expected_valid
        assert zero.modified is expected_valid
        assert list(zero.removed_keys()) == ([step.value - 1] if step.value in (1, 2) else [])
        if step.value == 0:
            assert zero.delta_value == {0: 10, 1: 20}
        elif step.value == 1:
            assert zero.delta_value == {0: hg.REMOVE}
        else:
            assert zero.delta_value is None
        return step.value

    @graph
    def fold(values: book, step: TS[int]) -> fixed:
        return hg.reduce(pass_zero, values, select(source(step)), is_associative=False, output_type=fixed)

    @graph
    def selected(values: book, step: TS[int]) -> fixed:
        if binding == "plain":
            return source(step)
        if binding == "reference":
            return select(source(step))
        return fold(values, step)

    @graph
    def read(values: book, step: TS[int]) -> TS[int]:
        return observe(step, selected(values, step))

    assert eval_node(read, [members], [0, 1, 2, 3]) == [0, 1, 2, 3]
    if binding == "reduce":
        assert eval_node(fold, [members], [0, 1, 2, 3]) == [{0: 10, 1: 20}, {0: hg.REMOVE}, None, None]


def test_ordered_reduce_resolves_selected_reference_zero():
    @hg.compute_node
    def select_zero(
        select_right: TS[bool], left: hg.REF[TS[int]], right: hg.REF[TS[int]]
    ) -> hg.REF[TS[int]]:
        return (right if select_right.value else left).value

    @graph
    def ordered_reduce(
        values: TSD[int, TS[int]], left: TS[int], right: TS[int], select_right: TS[bool]
    ) -> TS[int]:
        zero = select_zero(select_right, left, right)
        return hg.reduce(hg.add_, values, zero, is_associative=False)

    assert eval_node(
        ordered_reduce,
        [{0: 1, 1: 2}, None],
        [100, None],
        [1_000, None],
        [False, True],
    ) == [103, 1_003]


@hg.compute_node
def _select_reference_zero(
    select_right: TS[bool], left: hg.REF[TS[int]], right: hg.REF[TS[int]]
) -> hg.REF[TS[int]]:
    return (right if select_right.value else left).value


def test_ordered_fixed_tsl_reduce_resolves_selected_reference_zero():
    @graph
    def ordered_reduce(
        values: TSL[TS[int], Size[2]], left: TS[int], right: TS[int], select_right: TS[bool]
    ) -> TS[int]:
        zero = _select_reference_zero(select_right, left, right)
        return hg.reduce(hg.add_, values, zero, is_associative=False)

    assert eval_node(
        ordered_reduce,
        [(1, 2), (3, 4)],
        [100, None],
        [1_000, None],
        [False, True],
    ) == [3, 7]


def test_ordered_dynamic_tsl_reduce_resolves_selected_reference_zero():
    @graph
    def ordered_reduce(
        values: TSL[TS[int], Size[-1]], left: TS[int], right: TS[int], select_right: TS[bool]
    ) -> TS[int]:
        zero = _select_reference_zero(select_right, left, right)
        return hg.reduce(hg.add_, values, zero, is_associative=False)

    assert eval_node(
        ordered_reduce,
        [(1, 2), (3, 4)],
        [100, None],
        [1_000, None],
        [False, True],
    ) == [103, 1_007]


# R4-F1: the output follows the combiner's own endpoint. A combiner that returns
# a conditional or a switch publishes an endpoint that moves later, inside the
# link, and the reduce must carry that move (forwarding_chains.rst, T2).


@graph
def _conditional_fold(values: TSD[int, TS[int]], zero: TS[int]) -> TS[int]:
    @graph
    def pick(accumulator: TS[int], member: TS[int]) -> TS[int]:
        return hg.if_then_else(member > 0, accumulator, member)

    return hg.reduce(pick, values, zero, is_associative=False)


def test_ordered_reduce_follows_a_conditional_combiner_retarget():
    assert eval_node(_conditional_fold, [{0: 1}, {0: -5}, {0: 7}, {0: -6}], [100, None, None, None]) == [
        100, -5, 100, -6
    ]


@graph
def _switch_fold(values: TSD[int, TS[int]], zero: TS[int]) -> TS[int]:
    @graph
    def pick(accumulator: TS[int], member: TS[int]) -> TS[int]:
        return hg.switch_(
            member > 0,
            {True: lambda a, m: a, False: lambda a, m: m},
            accumulator,
            member,
        )

    return hg.reduce(pick, values, zero, is_associative=False)


def test_ordered_reduce_follows_a_switching_combiner_retarget():
    assert eval_node(_switch_fold, [{0: 1}, {0: -5}, {0: 7}, {0: -6}], [100, None, None, None]) == [
        100, -5, 100, -6
    ]


@graph
def _nested_conditional_fold(values: TSD[int, TS[int]], zero: TS[int]) -> TS[int]:
    @graph
    def pick(accumulator: TS[int], member: TS[int]) -> TS[int]:
        return hg.if_then_else(member > 0, accumulator, member)

    @graph
    def outer(accumulator: TS[int], member: TS[int]) -> TS[int]:
        return pick(accumulator, member)

    return hg.reduce(outer, values, zero, is_associative=False)


def test_ordered_reduce_follows_a_nested_conditional_retarget():
    assert eval_node(_nested_conditional_fold, [{0: 1, 1: 2}, {1: -3}, {1: 4}], [100, None, None]) == [
        100, -3, 100
    ]


def test_ordered_reduce_follows_a_combiner_through_shrink_and_flip():
    members = [{0: 1, 1: -2}, {1: hg.REMOVE}, {0: -9}, {0: 9}]
    assert eval_node(_conditional_fold, members, [100, None, None, None]) == [-2, 100, -9, 100]


# hgraph#1934: a withdrawn window or dynamic list wakes its consumer once and
# reads invalid and unmodified with no delta (TS-2, TS-7, TS-32), directly and
# through an ordered reduce zero.


@hg.compute_node
def _select_reference(
    select: TS[int], left: hg.REF[hg.TSW[int, 3, 1]], right: hg.REF[hg.TSW[int, 3, 1]]
) -> hg.REF[hg.TSW[int, 3, 1]]:
    if select.value == 0:
        return left.value
    if select.value == 1:
        return right.value
    return hg.TimeSeriesReference.make()


@hg.compute_node(valid=())
def _read_window(window: hg.TSW[int, 3, 1]) -> TS[str]:
    return f"{'valid' if window.valid else 'invalid'}:{'mod' if window.modified else 'unmod'}"


def test_withdrawn_window_reads_invalid_and_unmodified():
    @graph
    def direct(select: TS[int], left: hg.TSW[int, 3, 1], right: hg.TSW[int, 3, 1]) -> TS[str]:
        return _read_window(_select_reference(select, left, right))

    assert eval_node(direct, [0, 2, None, 0], [1, None, None, None], [10, None, None, None]) == [
        "valid:mod", "invalid:unmod", None, "valid:mod"
    ]

    @graph
    def reduced(
        values: TSD[int, TS[int]], select: TS[int], left: hg.TSW[int, 3, 1], right: hg.TSW[int, 3, 1]
    ) -> TS[str]:
        zero = _select_reference(select, left, right)
        return _read_window(hg.reduce(lambda a, m: a, values, zero, is_associative=False))

    for members in ([{}] + [None] * 3, [{0: 1}] + [None] * 3):
        assert eval_node(
            reduced, members, [0, 2, None, 0], [1, None, None, None], [10, None, None, None]
        ) == ["valid:mod", "invalid:unmod", None, "valid:mod"]


# R4-F2: a zero designation that moves between outputs that have not published
# must detach the output from the old target (TS-17, REF-WITHDRAWAL).


def test_ordered_reduce_detaches_from_an_unpublished_zero_target():
    @hg.compute_node
    def select_zero(
        select: TS[int], left: hg.REF[TS[int]], right: hg.REF[TS[int]]
    ) -> hg.REF[TS[int]]:
        if select.value == 0:
            return left.value
        if select.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @graph
    def fold(values: TSD[int, TS[int]], select: TS[int], left: TS[int], right: TS[int]) -> TS[int]:
        return hg.reduce(lambda a, m: a, values, select_zero(select, left, right), is_associative=False)

    for members in ([{}] + [None] * 5, [{0: 1}] + [None] * 5):
        assert eval_node(
            fold,
            members,
            [0, 1, None, 2, None, None],
            [None, None, 7, None, None, None],
            [None, None, None, 8, 9, None],
        ) is None

    @graph
    def chained(
        values: TSD[int, TS[int]], inner: TS[int], outer: TS[int], left: TS[int], right: TS[int], other: TS[int]
    ) -> TS[int]:
        # The designation passes through two references (T3: every hop).
        zero = select_zero(outer, select_zero(inner, left, right), other)
        return hg.reduce(lambda a, m: a, values, zero, is_associative=False)

    for members in ([{}] + [None] * 5, [{0: 1}] + [None] * 5):
        assert eval_node(
            chained,
            members,
            [0, 1, None, 2, None, None],
            [0] * 6,
            [None, None, 7, None, None, None],
            [None, None, None, 8, 9, None],
            [None] * 6,
        ) is None


# r4 round 6 (hgraph#1927 at 6151b66ae). A re-pointed collection samples the
# zero as it is now; it does not replay the transition of an earlier cycle.


def test_ordered_reduce_collection_repoint_does_not_replay_an_earlier_zero_removal():
    book = TSD[int, TS[int]]

    @graph
    def fold(
        coll_a: book, coll_b: book, choose_b: TS[bool], zero_l: book, zero_r: book, choose_zero_r: TS[bool]
    ) -> book:
        return hg.reduce(
            lambda a, m: a,
            hg.if_then_else(choose_b, coll_b, coll_a),
            hg.if_then_else(choose_zero_r, zero_r, zero_l),
            is_associative=False,
            output_type=book,
        )

    assert eval_node(
        fold,
        [{}], [{}], [False, None, True],
        [{1: 10, 2: 20}], [{2: 200, 3: 300}], [False, True, None],
    ) == [{1: 10, 2: 20}, {1: hg.REMOVE, 2: 200, 3: 300}, {2: 200, 3: 300}]


def test_ordered_reduce_collection_repoint_does_not_replay_an_earlier_set_zero_change():
    @graph
    def fold(
        coll_a: TSD[int, TS[int]], coll_b: TSD[int, TS[int]], choose_b: TS[bool],
        zero_l: TSS[int], zero_r: TSS[int], choose_zero_r: TS[bool],
    ) -> TSS[int]:
        return hg.reduce(
            lambda a, m: a,
            hg.if_then_else(choose_b, coll_b, coll_a),
            hg.if_then_else(choose_zero_r, zero_r, zero_l),
            is_associative=False,
            output_type=TSS[int],
        )

    assert eval_node(
        fold,
        [{}], [{}], [False, None, True],
        [{1, 2}], [{2, 3}], [False, True, None],
    ) == [{1, 2}, {hg.Removed(1), 3}, {2, 3}]


# A combiner that returns its member shows the member's own endpoint (T2). The
# member here is the output of a conditional, which moves inside its link.


def test_ordered_reduce_returning_a_member_follows_the_members_endpoint():
    @graph
    def fold(items: TSD[int, TS[int]], zero: TS[int]) -> TS[int]:
        clamped = hg.map_(lambda item: hg.if_then_else(item > 0, item, hg.const(-1)), items)
        return hg.reduce(lambda a, m: m, clamped, zero, is_associative=False)

    assert eval_node(fold, [{0: 5}, {0: -3}, {0: 8}], [100, None, None]) == [5, -1, 8]


def test_ordered_reduce_returning_a_member_follows_a_reference_member_as_it_moves():
    @hg.compute_node
    def references(
        choice: TS[int], a: hg.REF[TS[int]], b: hg.REF[TS[int]]
    ) -> TSD[int, hg.REF[TS[int]]]:
        return {0: (hg.TimeSeriesReference.make(), a.value, b.value)[choice.value]}

    @graph
    def fold(choice: TS[int], a: TS[int], b: TS[int], zero: TS[int]) -> TS[int]:
        return hg.reduce(lambda acc, m: m, references(choice, a, b), zero, is_associative=False)

    assert eval_node(fold, [0, 1, 2], [10], [20], [100]) == [None, 10, 20]


# A nested reduce is a zero whose endpoint moves. When it moves between outputs
# that have not published, the outer reduce must leave the old one (TS-17).


def test_ordered_reduce_follows_a_nested_reduce_zero_between_unpublished_outputs():
    @graph
    def fold(
        keys: TSS[int], outer_values: TSD[int, TS[int]], left: TS[int], unpublished: TS[int]
    ) -> TS[int]:
        members = hg.map_(lambda value: value, hg.pass_through(unpublished), __keys__=keys)
        inner = hg.reduce(lambda a, m: m, members, left, is_associative=False)
        return hg.reduce(lambda a, m: a, outer_values, inner, is_associative=False)

    for members in ([{}] + [None] * 3, [{0: 1}] + [None] * 3):
        # The inner reduce moves from ``left`` to ``unpublished`` at cycle 1;
        # ``left`` then publishes, which is no longer the zero's.
        assert eval_node(
            fold, [set(), {0}, None, None], members, [None, None, 999, None], [None, None, None, 7]
        ) == [None, None, None, 7]


@pytest.mark.parametrize("watch", ["inner", "outer"])
@pytest.mark.parametrize("members", [{}, {0: 1}])
def test_a_quiet_tail_move_wakes_no_consumer(watch, members):
    # Moving between outputs that have not published is not a modification
    # (TS-17, TS-18): an active consumer that needs no valid input still must not
    # run for it, at cycle 0 or at the move.
    @hg.compute_node(valid=())
    def woke(value: hg.SIGNAL) -> TS[str]:
        return "woke"

    @graph
    def fold(keys: TSS[int], outer_values: TSD[int, TS[int]], left: TS[int], unpublished: TS[int]) -> TS[str]:
        mapped = hg.map_(lambda value: value, hg.pass_through(unpublished), __keys__=keys)
        inner = hg.reduce(lambda a, m: m, mapped, left, is_associative=False)
        outer = hg.reduce(lambda a, m: a, outer_values, inner, is_associative=False)
        return woke(inner if watch == "inner" else outer)

    assert eval_node(
        fold, [set(), {0}, None, None], [members] + [None] * 3, [None, None, 999, None], [None, None, None, 7]
    ) == [None, None, None, "woke"]


def test_ordered_reduce_follows_a_nested_dictionary_reduce_zero_between_unpublished_outputs():
    book = TSD[int, TS[int]]

    @graph
    def fold(keys: TSS[int], outer_values: book, left: book, unpublished: book) -> book:
        members = hg.map_(lambda value: value, hg.pass_through(unpublished), __keys__=keys)
        inner = hg.reduce(lambda a, m: m, members, left, is_associative=False, output_type=book)
        return hg.reduce(lambda a, m: a, outer_values, inner, is_associative=False, output_type=book)

    assert eval_node(
        fold, [set(), {0}, None, None], [{}] + [None] * 3, [None, None, {1: 999}, None],
        [None, None, None, {1: 7}],
    ) == [None, None, None, {1: 7}]


# hgraph#1929: associative reduce with dictionary union must sample freshly
# created combiners when a withdrawn REF selects a previously published
# dictionary with live inner dictionaries.


def test_associative_reduce_dict_union_samples_first_live_tick_after_ref_withdrawal():
    inner = TSD[int, TS[int]]
    outer = TSD[int, inner]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_outer(
        choice: TS[int], left: hg.REF[outer], right: hg.REF[outer]
    ) -> hg.REF[outer]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @graph
    def union_selected(
        choice: TS[int], left: outer, right: outer, zero: inner
    ) -> inner:
        return hg.reduce(lambda lhs, rhs: hg.union(lhs, rhs), select_outer(choice, left, right), zero)

    @graph
    def bit_or_selected(
        choice: TS[int], left: outer, right: outer, zero: inner
    ) -> inner:
        return hg.reduce(hg.bit_or, select_outer(choice, left, right), zero)

    inputs = (
        [2, 0, None, 2, None, 0, None],
        [
            {0: {1: 1}, 1: {3: 3}},
            None,
            {0: {1: 11, 2: 2}},
            None,
            {1: {3: 33, 4: 4}},
            None,
            {1: {3: hg.REMOVE}},
        ],
        [{0: {10: 10}, 1: {20: 20}}] + [None] * 6,
        [{}] + [None] * 6,
    )
    expected = [
        {},
        {1: 1, 3: 3},
        {1: 11, 2: 2},
        {1: hg.REMOVE, 2: hg.REMOVE, 3: hg.REMOVE},
        None,
        {1: 11, 2: 2, 3: 33, 4: 4},
        {3: hg.REMOVE},
    ]
    assert eval_node(union_selected, *inputs) == expected
    assert eval_node(bit_or_selected, *inputs) == expected


def test_associative_reduce_omitted_zero_empty_keyed_withdraws_to_invalid():
    inner_dict = TSD[int, TS[int]]
    outer_dict = TSD[int, inner_dict]
    outer_set = TSD[int, TSS[int]]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_dict(choice: TS[int], target: hg.REF[outer_dict]) -> hg.REF[outer_dict]:
        return target.value if choice.value == 0 else hg.TimeSeriesReference.make()

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_set(choice: TS[int], target: hg.REF[outer_set]) -> hg.REF[outer_set]:
        return target.value if choice.value == 0 else hg.TimeSeriesReference.make()

    @hg.compute_node(active=("step",), valid=("step",))
    def probe_dict(step: TS[int], result: inner_dict) -> TS[str]:
        return f"{'valid' if result.valid else 'invalid'}:{'mod' if result.modified else 'unmod'}:{len(result.value) if result.valid else 0}"

    @hg.compute_node(active=("step",), valid=("step",))
    def probe_set(step: TS[int], result: TSS[int]) -> TS[str]:
        return f"{'valid' if result.valid else 'invalid'}:{'mod' if result.modified else 'unmod'}:{len(result.value) if result.valid else 0}"

    @graph
    def reduce_dict_no_zero(choice: TS[int], target: outer_dict) -> inner_dict:
        return hg.reduce(hg.bit_or, select_dict(choice, target))

    @graph
    def observe_dict_no_zero(step: TS[int], choice: TS[int], target: outer_dict) -> TS[str]:
        return probe_dict(step, hg.reduce(hg.bit_or, select_dict(choice, target)))

    @graph
    def reduce_set_no_zero(choice: TS[int], target: outer_set) -> TSS[int]:
        return hg.reduce(hg.bit_or, select_set(choice, target))

    @graph
    def observe_set_no_zero(step: TS[int], choice: TS[int], target: outer_set) -> TS[str]:
        return probe_set(step, hg.reduce(hg.bit_or, select_set(choice, target)))

    choices = [0, 2, None, 0]
    steps = [0, 1, 2, 3]
    expected_obs = ["valid:mod:0", "invalid:mod:0", "invalid:unmod:0", "valid:mod:0"]

    assert eval_node(observe_dict_no_zero, steps, choices, [{0: {}, 1: {}}]) == expected_obs
    assert eval_node(reduce_dict_no_zero, choices, [{0: {}, 1: {}}]) == [{}, None, None, {}]
    assert eval_node(reduce_dict_no_zero, choices, [{0: {1: 1}, 1: {3: 3}}]) == [
        {1: 1, 3: 3},
        {1: hg.REMOVE, 3: hg.REMOVE},
        None,
        {1: 1, 3: 3},
    ]

    assert eval_node(observe_set_no_zero, steps, choices, [{0: set(), 1: set()}]) == expected_obs
    assert eval_node(reduce_set_no_zero, choices, [{0: set(), 1: set()}]) == [set(), None, None, set()]
    assert eval_node(reduce_set_no_zero, choices, [{0: {1}, 1: {3}}]) == [
        {1, 3},
        {hg.Removed(1), hg.Removed(3)},
        None,
        {1, 3},
    ]


def test_associative_reduce_reselection_preserves_valid_empty_nested_dict_children():
    leaf = TSD[int, TS[int]]
    nested = TSD[int, leaf]
    outer = TSD[int, nested]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_outer(choice: TS[int], target: hg.REF[outer]) -> hg.REF[outer]:
        return target.value if choice.value == 0 else hg.TimeSeriesReference.make()

    @hg.compute_node(active=("step",), valid=("step",))
    def probe_children(step: TS[int], result: nested) -> TS[str]:
        if not result.valid:
            return "invalid"
        parts = [f"valid:{'mod' if result.modified else 'unmod'}"]
        for key in (7, 8):
            if key in result:
                child = result[key]
                parts.append(f"{key}={'valid' if child.valid else 'invalid'}:{len(child.value) if child.valid else 0}")
        return "|".join(parts)

    @graph
    def reduce_nested(choice: TS[int], target: outer, zero: nested) -> nested:
        return hg.reduce(hg.bit_or, select_outer(choice, target), zero)

    @graph
    def observe_nested(step: TS[int], choice: TS[int], target: outer, zero: nested) -> TS[str]:
        return probe_children(step, hg.reduce(hg.bit_or, select_outer(choice, target), zero))

    choices = [0, 2, 0, None]
    steps = [0, 1, 2, 3]
    target = [{0: {7: {}}, 1: {8: {}}}, None, None, {0: {7: {1: 10}}}]
    zero = [{}] + [None] * 3

    assert eval_node(observe_nested, steps, choices, target, zero) == [
        "valid:mod|7=valid:0|8=valid:0",
        "valid:mod",
        "valid:mod|7=valid:0|8=valid:0",
        "valid:mod|7=valid:1|8=valid:0",
    ]
    assert eval_node(reduce_nested, choices, target, zero) == [
        {7: {}, 8: {}},
        {7: hg.REMOVE, 8: hg.REMOVE},
        {7: {}, 8: {}},
        {7: {1: 10}},
    ]


# hgraph#1986: keyed (TSD/TSS) associative reduce must follow a zero
# designation that moves quietly between unpublished outputs (R4-F2, TS-17,
# REF-WITHDRAWAL), both before and after the keyed publication snapshot activates.


@pytest.mark.parametrize("keep_right", [False, True], ids=["pass_left", "pass_right"])
@pytest.mark.parametrize("live_outer", [False, True], ids=["empty", "live"])
def test_associative_keyed_tsd_reduce_follows_quiet_zero_designation_moves(keep_right, live_outer):
    book = TSD[int, TS[int]]
    shelf = TSD[int, book]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_zero(choice: TS[int], left: hg.REF[book], right: hg.REF[book]) -> hg.REF[book]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @graph
    def combiner(lhs: book, rhs: book) -> book:
        return rhs if keep_right else lhs

    @graph
    def reduced(values: shelf, choice: TS[int], left: book, right: book) -> book:
        return hg.reduce(combiner, values, select_zero(choice, left, right), is_associative=True)

    outer = [{0: {1: 1}}] if live_outer else [{}]
    shows_element = live_outer and not keep_right

    # Sequence A: quiet move between unpublished targets, then withdraw.
    res_a = eval_node(
        reduced,
        outer + [None] * 5,
        [0, 1, None, 2, None, None],
        [None, None, {7: 7}, None, None, None],
        [None, None, None, {8: 8}, {9: 9}, None],
    )
    assert res_a == ([{1: 1}] + [None] * 5 if shows_element else None)

    # Sequence B: first target published, then move away to unpublished, withdraw, return.
    res_b = eval_node(
        reduced,
        outer + [None] * 3,
        [0, 1, 2, 0],
        [{5: 5}, None, {6: 6}, None],
        [None, None, {8: 8}, None],
    )
    assert res_b == (
        [{1: 1}, None, None, None]
        if shows_element
        else [{5: 5}, {5: hg.REMOVE}, None, {5: 5, 6: 6}]
    )

    # Sequence C (stay): move to unpublished target and stay; withdrawn target must not leak,
    # and the retained target publishes when it ticks.
    res_stay = eval_node(
        reduced,
        outer + [None] * 4,
        [0, 1, None, None, None],
        [None, None, {7: 7}, {8: 8}, None],
        [None, None, None, None, None],
    )
    assert res_stay == ([{1: 1}] + [None] * 4 if shows_element else None)

    res_stay_pub = eval_node(
        reduced,
        outer + [None] * 3,
        [0, 1, None, None],
        [None, None, {7: 7}, None],
        [None, None, None, {9: 9}],
    )
    assert res_stay_pub == (
        [{1: 1}, None, None, None]
        if shows_element
        else [None, None, None, {9: 9}]
    )


@pytest.mark.parametrize("keep_right", [False, True], ids=["pass_left", "pass_right"])
@pytest.mark.parametrize("live_outer", [False, True], ids=["empty", "live"])
def test_associative_keyed_tss_reduce_follows_quiet_zero_designation_moves(keep_right, live_outer):
    set_t = TSS[int]
    shelf = TSD[int, set_t]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_zero(choice: TS[int], left: hg.REF[set_t], right: hg.REF[set_t]) -> hg.REF[set_t]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @graph
    def combiner(lhs: set_t, rhs: set_t) -> set_t:
        return rhs if keep_right else lhs

    @graph
    def reduced(values: shelf, choice: TS[int], left: set_t, right: set_t) -> set_t:
        return hg.reduce(combiner, values, select_zero(choice, left, right), is_associative=True)

    outer = [{0: {1}}] if live_outer else [{}]
    shows_element = live_outer and not keep_right

    res_a = eval_node(
        reduced,
        outer + [None] * 5,
        [0, 1, None, 2, None, None],
        [None, None, {7}, None, None, None],
        [None, None, None, {8}, {9}, None],
    )
    assert res_a == ([{1}] + [None] * 5 if shows_element else None)

    res_b = eval_node(
        reduced,
        outer + [None] * 3,
        [0, 1, 2, 0],
        [{5}, None, {6}, None],
        [None, None, {8}, None],
    )
    assert res_b == (
        [{1}, None, None, None]
        if shows_element
        else [{5}, {hg.Removed(5)}, None, {5, 6}]
    )

    res_stay = eval_node(
        reduced,
        outer + [None] * 4,
        [0, 1, None, None, None],
        [None, None, {7}, {8}, None],
        [None, None, None, None, None],
    )
    assert res_stay == ([{1}] + [None] * 4 if shows_element else None)

    res_stay_pub = eval_node(
        reduced,
        outer + [None] * 3,
        [0, 1, None, None],
        [None, None, {7}, None],
        [None, None, None, {9}],
    )
    assert res_stay_pub == (
        [{1}, None, None, None]
        if shows_element
        else [None, None, None, {9}]
    )


def test_associative_keyed_reduce_post_snapshot_quiet_zero_move():
    book = TSD[int, TS[int]]
    shelf = TSD[int, book]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_zero(choice: TS[int], left: hg.REF[book], right: hg.REF[book]) -> hg.REF[book]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @graph
    def reduced(values: shelf, choice: TS[int], left: book, right: book) -> book:
        return hg.reduce(hg.bit_or, values, select_zero(choice, left, right), is_associative=True)

    assert eval_node(
        reduced,
        [{0: {1: 1}, 1: {2: 2}}, {0: hg.REMOVE, 1: hg.REMOVE}, None, {}, None],
        [0, None, 1, None, None],
        [None, None, None, {7: 7}, None],
        [None, None, None, None, {9: 9}],
    ) == [{1: 1, 2: 2}, {1: hg.REMOVE, 2: hg.REMOVE}, None, None, {9: 9}]


def test_associative_keyed_reduce_same_cycle_zero_erase_move_and_member_arrival():
    book = TSD[int, TS[int]]
    shelf = TSD[int, book]
    set_t = TSS[int]
    set_shelf = TSD[int, set_t]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_book(choice: TS[int], left: hg.REF[book], right: hg.REF[book]) -> hg.REF[book]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_set(choice: TS[int], left: hg.REF[set_t], right: hg.REF[set_t]) -> hg.REF[set_t]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @graph
    def pass_left_book(lhs: book, rhs: book) -> book:
        return lhs

    @graph
    def pass_left_set(lhs: set_t, rhs: set_t) -> set_t:
        return lhs

    @graph
    def reduce_book(values: shelf, choice: TS[int], left: book, right: book) -> book:
        return hg.reduce(pass_left_book, values, select_book(choice, left, right), is_associative=True)

    @graph
    def reduce_set(values: set_shelf, choice: TS[int], left: set_t, right: set_t) -> set_t:
        return hg.reduce(pass_left_set, values, select_set(choice, left, right), is_associative=True)

    tsd_out = eval_node(
        reduce_book,
        [{}, {0: {9: 90}}],
        [0, 1],
        [{1: 10, 2: 20}, {2: hg.REMOVE}],
        [{3: 300}, None],
    )
    assert tsd_out == [{1: 10, 2: 20}, {1: hg.REMOVE, 2: hg.REMOVE, 9: 90}]
    tsd_state = {}
    for delta in tsd_out:
        for k, v in delta.items():
            if v is hg.REMOVE:
                tsd_state.pop(k, None)
            else:
                tsd_state[k] = v
    assert tsd_state == {9: 90}

    tss_out = eval_node(
        reduce_set,
        [{}, {0: {9}}],
        [0, 1],
        [{1, 2}, {hg.Removed(2)}],
        [{3}, None],
    )
    assert tss_out == [{1, 2}, {hg.Removed(1), hg.Removed(2), 9}]
    tss_state = set()
    for delta in tss_out:
        for item in delta:
            if isinstance(item, hg.Removed):
                tss_state.discard(item.item)
            else:
                tss_state.add(item)
    assert tss_state == {9}



