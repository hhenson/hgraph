"""A REF reader observes designations. A value reader follows the selected route."""

import pytest

import hgraph as hg


@hg.compute_node(active=("command",), valid=("command",))
def select(command: hg.TS[str], a: hg.REF[hg.TS[int]], b: hg.REF[hg.TS[int]],
           _output: hg.TS_OUT[hg.REF[hg.TS[int]]] = None) -> hg.REF[hg.TS[int]]:
    if command.value == "clear":
        _output.invalidate()
    elif command.value == "empty":
        return hg.TimeSeriesReference.make()
    elif command.value == "write both":
        _output.value = a.value
        _output.value = b.value
    else:
        return a.value if command.value == "a" else b.value


@hg.compute_node(valid=())
def read(value: hg.TS[int]) -> hg.TS[str]:
    if value.valid:
        return str(value.value)
    assert not value.modified
    assert value.last_modified_time == hg.MIN_DT
    return "invalid"


@hg.graph
def follow(command: hg.TS[str], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[str]:
    return read(select(command, a, b))


@pytest.mark.parametrize("withdraw", ["empty", "clear", "b"])
def test_losing_the_selected_value_wakes_once_and_detaches_the_old_target(withdraw):
    # b has never published. Once the input loses a, a's next tick stays silent.
    assert hg.eval_node(follow, ["a", withdraw, withdraw, None, "a"], [7, None, None, 8], []) == [
        "7", "invalid", None, None, "8",
    ]


def test_passive_follower_reads_withdrawal_only_when_the_clock_wakes_it():
    @hg.compute_node(active=("clock",), valid=("clock",))
    def inspect(clock: hg.TS[int], value: hg.TS[int]) -> hg.TS[str]:
        if value.valid:
            return str(value.value)
        assert not value.modified
        assert value.last_modified_time == hg.MIN_DT
        return "invalid"

    @hg.graph
    def sampled(clock: hg.TS[int], command: hg.TS[str], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[str]:
        return inspect(clock, select(command, a, b))

    # The first clear coincides with a probe. The second clear has no probe.
    assert hg.eval_node(sampled, [1, 1, 1, None, 1], ["a", "clear", "a", "clear"], [7], []) == [
        "7", "invalid", "7", None, "invalid",
    ]


def test_two_writes_leave_readers_on_the_final_target():
    assert hg.eval_node(follow, ["write both"], [1, 2, None], [10, None, 11]) == ["10", None, "11"]


Pair = hg.TSL[hg.TS[int], hg.Size[2]]
Positions = hg.TSL[hg.REF[hg.TS[int]], hg.Size[2]]


@hg.compute_node(valid=("right",))
def select_first(right: hg.TS[bool], a: hg.REF[hg.TS[int]], b: hg.REF[hg.TS[int]],
                 sibling: hg.REF[hg.TS[int]]) -> Positions:
    return {0: b.value if right.value else a.value, 1: sibling.value}


def test_a_position_moved_to_an_unpublished_output_leaves_the_list_delta():
    @hg.sink_node
    def observe(items: hg.TSL[hg.TS[int], hg.Size[2]]):
        observations.append(dict(items.delta_value))

    @hg.graph
    def run(right: hg.TS[bool], a: hg.TS[int], b: hg.TS[int], sibling: hg.TS[int]) -> hg.TS[str]:
        items = select_first(right, a, b, sibling)
        observe(items)
        return hg.to_json(items, delta=True)

    observations = []
    assert hg.eval_node(run, [False, True, None], [1], [None, None, 3], [5, 6, None]) == [
        '{"removed": [], "modified": {"0": 1, "1": 5}}',
        '{"removed": [], "modified": {"1": 6}}',
        '{"removed": [], "modified": {"0": 3}}',
    ]
    assert observations == [{0: 1, 1: 5}, {1: 6}, {0: 3}]


def test_withdrawing_the_last_child_clears_the_assembled_list_observations():
    @hg.compute_node(active=("clock",), valid=("clock",))
    def inspect(clock: hg.TS[int], items: Pair) -> hg.TS[str]:
        if items.valid:
            return str(items[0].value)
        assert not items.modified
        assert items.last_modified_time == hg.MIN_DT
        assert items.delta_value is None
        return "invalid"

    @hg.graph
    def observe(clock: hg.TS[int], command: hg.TS[str], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[str]:
        item = select(command, a, b)
        return inspect(clock, Positions.from_ts(item, item))

    assert hg.eval_node(observe, [1, 1, 1, 1], ["a", "clear", None, "a"], [7], []) == [
        "7", "invalid", "invalid", "7",
    ]


@hg.compute_node
def pair(value: hg.TS[int]) -> Pair:
    return value.value, -value.value


@hg.compute_node(active=("right",), valid=("right",))
def select_pair(right: hg.TS[bool], a: hg.REF[Pair], b: hg.REF[Pair]) -> hg.REF[Pair]:
    return b.value if right.value else a.value


@hg.compute_node(active=("index",), valid=("index",))
def select_position(index: hg.TS[int], items: Positions) -> hg.REF[hg.TS[int]]:
    return items[index.value].value


def test_saved_position_follows_the_list_after_the_selecting_node_goes_quiet():
    @hg.graph
    def routed(index: hg.TS[int], right: hg.TS[bool], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[str]:
        return read(select_position(index, select_pair(right, pair(a), pair(b))))

    # Select position 1 once. The route follows the new list and ignores the old list.
    assert hg.eval_node(routed, [1], [True, None, False], [3, None, None, None, 4],
                        [10, None, None, 11]) == ["-10", None, "-3", None, "-4"]


@hg.compute_node
def count_designations(item: hg.REF[hg.TS[int]], _state: hg.STATE = None) -> hg.TS[int]:
    _state.count = getattr(_state, "count", 0) + 1
    return _state.count


@hg.graph
def count_first(items: Pair) -> hg.TS[int]:
    return count_designations(items[0])


@pytest.mark.parametrize("through_parameter", [False, True], ids=["direct", "graph-parameter"])
def test_position_reference_observes_repointing_and_ignores_value_ticks(through_parameter):
    @hg.graph
    def changes(right: hg.TS[bool], a: hg.TS[int], b: hg.TS[int]) -> hg.TS[int]:
        items = select_pair(right, pair(a), pair(b))
        return count_first(items) if through_parameter else count_designations(items[0])

    assert hg.eval_node(changes, [True, None, False, False], [3, 4, None, 5], [10, 11]) == [
        1, None, 2, None,
    ]


class SeedPair(hg.TimeSeriesSchema):
    a: hg.TS[int]
    b: hg.TS[int]


def test_two_distinct_consumers_activating_tsb_field_on_shared_ref_and_reduce():
    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_seed(
        choice: hg.TS[int],
        left: hg.REF[hg.TSB[SeedPair]],
        right: hg.REF[hg.TSB[SeedPair]],
    ) -> hg.REF[hg.TSB[SeedPair]]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @hg.compute_node(active=("arm",), valid=())
    def consumer_plus_one(arm: hg.TS[bool], seed: hg.TSB[SeedPair]) -> hg.TS[int]:
        if arm.modified:
            seed.a.make_active()
        if seed.a.valid:
            return seed.a.value + 1

    @hg.compute_node(active=("arm",), valid=())
    def consumer_plus_two(arm: hg.TS[bool], seed: hg.TSB[SeedPair]) -> hg.TS[int]:
        if arm.modified:
            seed.a.make_active()
        if seed.a.valid:
            return seed.a.value + 2

    @hg.graph
    def shared_ref(
        choice: hg.TS[int], left: hg.TSB[SeedPair], right: hg.TSB[SeedPair]
    ) -> hg.TS[int]:
        arm = hg.const(True)
        ref = select_seed(choice, left, right)
        return consumer_plus_one(arm, ref) + consumer_plus_two(arm, ref)

    left = [{"a": 10, "b": 20}, {"a": 15}]
    right = [{"a": 30, "b": 40}]
    assert hg.eval_node(shared_ref, [0, None, 1], left, right) == [23, 33, 63]

    @hg.graph
    def pass_acc(acc: hg.TSB[SeedPair], member: hg.TS[int]) -> hg.TSB[SeedPair]:
        return acc

    @hg.graph
    def shared_ordered_reduce(
        book: hg.TSD[int, hg.TS[int]], zero: hg.TSB[SeedPair]
    ) -> hg.TS[int]:
        arm = hg.const(True)
        res = hg.reduce(pass_acc, book, zero, is_associative=False, output_type=hg.TSB[SeedPair])
        return consumer_plus_one(arm, res) + consumer_plus_two(arm, res)

    zero = [{"a": 10, "b": 20}, {"a": 15}, {"a": 25}]
    assert hg.eval_node(shared_ordered_reduce, [{}], zero) == [23, 33, 53]


def test_ref_tsd_of_fixed_tsl_retarget_and_withdrawal():
    DictOfPair = hg.TSD[int, Pair]

    @hg.compute_node(active=("choice",), valid=("choice",))
    def select_dict(
        choice: hg.TS[int], left: hg.REF[DictOfPair], right: hg.REF[DictOfPair]
    ) -> hg.REF[DictOfPair]:
        if choice.value == 0:
            return left.value
        if choice.value == 1:
            return right.value
        return hg.TimeSeriesReference.make()

    @hg.graph
    def pass_acc(acc: DictOfPair, member: hg.TS[int]) -> DictOfPair:
        return acc

    @hg.graph
    def direct(choice: hg.TS[int], left: DictOfPair, right: DictOfPair) -> DictOfPair:
        return select_dict(choice, left, right)

    @hg.graph
    def via_reduce(
        book: hg.TSD[int, hg.TS[int]], choice: hg.TS[int], left: DictOfPair, right: DictOfPair
    ) -> DictOfPair:
        return hg.reduce(
            pass_acc, book, select_dict(choice, left, right), is_associative=False, output_type=DictOfPair
        )

    left = [{1: {0: 10, 1: 20}, 2: {0: 30, 1: 40}}]
    right = [{3: {0: 300, 1: 301}}]
    expected = [
        {1: {0: 10, 1: 20}, 2: {0: 30, 1: 40}},
        {1: hg.REMOVE, 2: hg.REMOVE, 3: {0: 300, 1: 301}},
        {3: hg.REMOVE},
        {1: {0: 10, 1: 20}, 2: {0: 30, 1: 40}},
    ]
    assert hg.eval_node(direct, [0, 1, 2, 0], left, right) == expected
    assert hg.eval_node(via_reduce, [{}], [0, 1, 2, 0], left, right) == expected
    assert hg.eval_node(via_reduce, [{0: 1}], [0, 1, 2, 0], left, right) == expected


@hg.compute_node(active=("step",), valid=("step",))
def saved_designates(item: hg.REF[hg.TS[int]], step: hg.TS[int], _state: hg.STATE = None) -> hg.TS[bool]:
    if step.value == 0:
        _state.saved = item.value
    return not _state.saved.is_empty


@hg.graph
def saved_key_designates(items: hg.TSD[int, hg.TS[int]], step: hg.TS[int]) -> hg.TS[bool]:
    return saved_designates(items[1], step)


@pytest.mark.parametrize(
    "items, expected",
    [
        # Key 1 removed at 1 and never written again: empty from 2 (TS-23).
        ([{1: 10}, {1: hg.REMOVE}, None, None], [True, True, False, False]),
        # Key 1 returns at 2: the saved reference is not retargeted.
        ([{1: 10}, {1: hg.REMOVE}, {1: 12}, None], [True, True, False, False]),
    ],
    ids=["no-later-write", "key-returns"],
)
def test_saved_reference_to_a_removed_key_reads_empty_from_the_next_cycle(items, expected):
    # hgraph#2126: expiry is observable at the cycle boundary, not on the
    # dictionary's next write.
    assert hg.eval_node(saved_key_designates, items, [0, 1, 2, 3]) == expected
