import _hgraph

from hgraph import (
    REF,
    TS,
    TSB,
    TSD,
    TSS,
    TimeSeriesSchema,
    combine,
    compute_node,
    graph,
    last_modified_date,
    last_modified_time,
    last_modified_wall_clock_time,
    sample,
    try_except,
    switch_,
    wire,
)
from hgraph._wiring._core import _unwrap
from hgraph._wiring._graph import _as_wired
from hgraph.test import eval_node


class Reply(TimeSeriesSchema):
    status: TS[int]
    value: TS[float]


@graph
def make_reply(
    value: TS[float], repository: TSD[str, TSB[Reply]]
) -> TSB[Reply]:
    return combine[TSB[Reply]](status=1, value=value)


@graph
def forwarding_reply(
    value: TS[float], repository: TSD[str, TSB[Reply]]
) -> TSB[Reply]:
    return try_except(make_reply, value, repository).out


@graph
def referenced_reply(
    value: TS[float], repository: TSD[str, TSB[Reply]]
) -> TSB[Reply]:
    return repository["existing"]


@graph
def ref_switch(
    use_reference: TS[bool],
    value: TS[float],
    repository: TSD[str, TSB[Reply]],
) -> TSB[Reply]:
    cases = _hgraph.switch_cases(
        {False: _as_wired(forwarding_reply), True: _as_wired(referenced_reply)},
        key_type=_unwrap(use_reference).ts_type,
    )
    return wire(
        "switch_",
        use_reference,
        cases,
        value,
        repository,
        __output_type__=REF[TSB[Reply]],
    )


def test_ref_switch_preserves_forwarding_value_terminal():
    assert eval_node(
        ref_switch,
        [False],
        [2.5],
        [{"existing": {"status": 0, "value": 1.0}}],
    ) == [{"status": 1, "value": 2.5}]


@compute_node(active=("clock",), valid=("clock",))
def clocked_value(clock: TS[int], value: TS[int]) -> TS[tuple[bool, bool, int]]:
    return value.valid, value.modified, value.value if value.valid else 0


def test_switch_output_follows_a_silent_branch_withdrawal_and_recovery():
    @compute_node
    def echo(value: TS[int]) -> TS[int]:
        return value.value

    @compute_node
    def sometimes(value: TS[int], _output: TS[int] = None) -> TS[int]:
        if value.value < 0:
            _output.invalidate()
        elif value.value > 7:
            return value.value

    @graph
    def run(key: TS[int], value: TS[int], clock: TS[int]) -> TS[tuple[bool, bool, int]]:
        return clocked_value(clock, switch_(key, {1: echo, 2: sometimes}, value))

    keys = [1, None, 2, None, None, None, None, 1, 2, None, 1]
    values = [7, None, None, 9, -1, None, 13, 7, None, None, None]
    clock = list(range(len(keys)))
    assert eval_node(run, keys, values, clock) == [
        (True, True, 7), (True, False, 7), (False, False, 0), (True, True, 9),
        (False, False, 0), (False, False, 0), (True, True, 13), (True, True, 7),
        (False, False, 0), (False, False, 0), (True, True, 7),
    ]

    for timestamp in (last_modified_time, last_modified_date, last_modified_wall_clock_time):
        @graph
        def sampled(key: TS[int], value: TS[int], clock: TS[int]) -> TS[int]:
            selected = switch_(key, {1: echo, 2: sometimes}, value)
            return sample(timestamp(selected), clock)

        assert eval_node(sampled, keys, values, clock) == [
            0, None, None, 3, None, None, 6, 7, None, None, 10
        ]


def test_sampling_a_switch_that_returns_an_input_keeps_that_upstream_reference():
    @compute_node(active=("save",), valid=("save",))
    def sample_ref(save: TS[bool], value: REF[TS[int]]) -> REF[TS[int]]:
        return value.value

    @compute_node(active=("clock",), valid=("clock",))
    def read(clock: TS[int], live: TS[int], saved: TS[int]) -> TS[tuple[int, int]]:
        return live.value, saved.value

    @graph
    def run(key: TS[bool], a: TS[int], b: TS[int], save: TS[bool], clock: TS[int]) -> TS[tuple[int, int]]:
        selected = switch_(key, {False: lambda a, b: a, True: lambda a, b: b}, a, b)
        return read(clock, selected, sample_ref(save, selected))

    assert eval_node(run, [False, True, None, None, False], [7, None, 8], [4, None, None, 5],
                     [True], list(range(5))) == [(7, 7), (4, 7), (4, 8), (5, 8), (8, 8)]


def test_switch_window_dict_delta_replay_survives_silent_selection():
    from hgraph import (
        GlobalState,
        IN_MEMORY,
        TSW,
        WindowSize,
        record,
        replay,
        set_record_replay_config,
    )

    book_type = TSD[int, TSW[int, WindowSize[2], WindowSize[1]]]

    @compute_node
    def write_branch(entry_key: TS[int], value: TS[int], offset: int = 0) -> book_type:
        if entry_key.value >= 0 and value.value >= 0:
            return {entry_key.value: value.value + offset}

    @compute_node(active=("clock",), valid=("clock",))
    def snapshot_dict(clock: TS[int], live: book_type) -> TS[object]:
        if not live.valid:
            return "invalid tick" if live.modified else "invalid held"
        return {k: tuple(v.value) for k, v in live.items()}

    @graph
    def record_graph(branch: TS[int], entry_key: TS[int], value: TS[int], clock: TS[int]) -> TS[object]:
        live = switch_(
            branch,
            {
                1: lambda ek, v: write_branch(ek, v, offset=0),
                2: lambda ek, v: write_branch(ek, v, offset=100),
            },
            entry_key,
            value,
        )
        record(live, "rows", recordable_id="switched_book")
        return snapshot_dict(clock, live)

    @graph
    def replay_graph(clock: TS[int]) -> TS[object]:
        replayed = replay("rows", book_type, recordable_id="switched_book")
        return snapshot_dict(clock, replayed)

    @graph
    def sampled_graph(branch: TS[int], entry_key: TS[int], value: TS[int], clock: TS[int]) -> TS[object]:
        live = switch_(
            branch,
            {
                1: lambda ek, v: write_branch(ek, v, offset=0),
                2: lambda ek, v: write_branch(ek, v, offset=100),
            },
            entry_key,
            value,
        )
        return snapshot_dict(clock, sample(clock, live))

    branches = [1, None, None, 2, None, None]
    entry_keys = [1, 2, 1, -1, 1, 2]
    values = [1, 20, 2, -1, 4, 5]
    clock = list(range(6))
    expected_live = [
        {1: (1,)},
        {1: (1,), 2: (20,)},
        {1: (1, 2), 2: (20,)},
        "invalid held",
        {1: (104,)},
        {1: (104,), 2: (105,)},
    ]

    with GlobalState():
        set_record_replay_config(IN_MEMORY)
        assert eval_node(record_graph, branches, entry_keys, values, clock) == expected_live
        replayed = eval_node(replay_graph, clock)
        assert replayed[0] == expected_live[0]
        assert replayed[1] == expected_live[1]
        assert replayed[2] == expected_live[2]
        assert replayed[4] == expected_live[4]
        assert replayed[5] == expected_live[5]

    sampled = eval_node(sampled_graph, branches, entry_keys, values, clock)
    assert sampled == [
        {1: (1,)},
        {1: (1,), 2: (20,)},
        {1: (1, 2), 2: (20,)},
        {1: (1, 2), 2: (20,)},
        {1: (104,)},
        {1: (104,), 2: (105,)},
    ]


def test_switch_plain_set_delta_replay_survives_silent_selection():
    from hgraph import GlobalState, IN_MEMORY, set_delta, record, replay, set_record_replay_config

    @compute_node
    def write_set(cmd: TS[int], _output: TSS[int] = None) -> TSS[int]:
        c = cmd.value
        if c < 0:
            return None
        if c == 0:
            return set_delta(added=(), removed=tuple(_output.value) if _output.valid else (), tp=int)
        if c < 100:
            return set_delta(added=(c,), removed=(), tp=int)
        base = c - 200
        return set_delta(added=(base, base + 1), removed=(), tp=int)

    @compute_node(valid=("clock",))
    def snapshot_set(clock: TS[int], s: TSS[int]) -> TS[object]:
        if not s.valid:
            return "invalid tick" if s.modified else "invalid held"
        return tuple(sorted(s.value))

    @graph
    def record_graph(branch: TS[int], cmd: TS[int], clock: TS[int]) -> TS[object]:
        live = switch_(branch, {1: write_set, 2: write_set, 3: write_set}, cmd)
        record(live, "members", recordable_id="switched_set")
        return snapshot_set(clock, live)

    @graph
    def replay_graph(clock: TS[int]) -> TS[object]:
        replayed = replay("members", TSS[int], recordable_id="switched_set")
        return snapshot_set(clock, replayed)

    @graph
    def sampled_graph(branch: TS[int], cmd: TS[int], clock: TS[int]) -> TS[object]:
        live = switch_(branch, {1: write_set, 2: write_set, 3: write_set}, cmd)
        return snapshot_set(clock, sample(clock, live))

    branches = [1, None, 2, None, 3, None]
    cmds = [1, 2, -1, 203, -1, 0]
    clock = list(range(6))
    expected_live = [
        (1,),
        (1, 2),
        "invalid held",
        (3, 4),
        "invalid held",
        (),
    ]

    with GlobalState():
        set_record_replay_config(IN_MEMORY)
        assert eval_node(record_graph, branches, cmds, clock) == expected_live
        replayed = eval_node(replay_graph, clock)
        assert replayed[0] == expected_live[0]
        assert replayed[1] == expected_live[1]
        assert replayed[3] == expected_live[3]
        assert replayed[5] == expected_live[5]

    sampled = eval_node(sampled_graph, branches, cmds, clock)
    assert sampled == [
        (1,),
        (1, 2),
        (1, 2),
        (3, 4),
        (3, 4),
        (),
    ]


def test_switch_set_dict_delta_replay_survives_silent_selection():
    from hgraph import GlobalState, IN_MEMORY, set_delta, record, replay, set_record_replay_config

    book_type = TSD[int, TSS[int]]

    @compute_node
    def write_branch(entry_key: TS[int], cmd: TS[int]) -> book_type:
        k = entry_key.value
        c = cmd.value
        if k < 0:
            return None
        if c == 0:
            return {k: set_delta(added=(), removed=(), tp=int)}
        if c < 100:
            return {k: set_delta(added=(c,), removed=(), tp=int)}
        base = c - 200
        return {k: set_delta(added=(base, base + 1), removed=(), tp=int)}

    @compute_node(valid=("clock",))
    def snapshot_dict(clock: TS[int], book: book_type) -> TS[object]:
        if not book.valid:
            return "invalid tick" if book.modified else "invalid held"
        return {k: tuple(sorted(v.value)) for k, v in book.items()}

    @graph
    def record_graph(branch: TS[int], entry_key: TS[int], cmd: TS[int], clock: TS[int]) -> TS[object]:
        live = switch_(branch, {1: write_branch, 2: write_branch}, entry_key, cmd)
        record(live, "sets", recordable_id="switched_set_book")
        return snapshot_dict(clock, live)

    @graph
    def replay_graph(clock: TS[int]) -> TS[object]:
        replayed = replay("sets", book_type, recordable_id="switched_set_book")
        return snapshot_dict(clock, replayed)

    @graph
    def sampled_graph(branch: TS[int], entry_key: TS[int], cmd: TS[int], clock: TS[int]) -> TS[object]:
        live = switch_(branch, {1: write_branch, 2: write_branch}, entry_key, cmd)
        return snapshot_dict(clock, sample(clock, live))

    branches = [1, None, None, 2, None, None]
    entry_keys = [1, 2, 1, -1, 1, 2]
    cmds = [1, 20, 2, -1, 203, 5]
    clock = list(range(6))
    expected_live = [
        {1: (1,)},
        {1: (1,), 2: (20,)},
        {1: (1, 2), 2: (20,)},
        "invalid held",
        {1: (3, 4)},
        {1: (3, 4), 2: (5,)},
    ]

    with GlobalState():
        set_record_replay_config(IN_MEMORY)
        assert eval_node(record_graph, branches, entry_keys, cmds, clock) == expected_live
        replayed = eval_node(replay_graph, clock)
        assert replayed[0] == expected_live[0]
        assert replayed[1] == expected_live[1]
        assert replayed[2] == expected_live[2]
        assert replayed[4] == expected_live[4]
        assert replayed[5] == expected_live[5]

    sampled = eval_node(sampled_graph, branches, entry_keys, cmds, clock)
    assert sampled == [
        {1: (1,)},
        {1: (1,), 2: (20,)},
        {1: (1, 2), 2: (20,)},
        {1: (1, 2), 2: (20,)},
        {1: (3, 4)},
        {1: (3, 4), 2: (5,)},
    ]
