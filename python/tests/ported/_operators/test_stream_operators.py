from copyreg import remove_extension
from datetime import timedelta, datetime
from typing import Tuple

import numpy as np
import pyarrow as pa
import pytest
from frozendict import frozendict as fd

from hgraph import (
    TS,
    MIN_TD,
    TS_OUT,
    const,
    graph,
    if_,
    lift,
    map_,
    combine,
    schedule,
    SIGNAL,
    until_true,
    freeze,
    feedback,
    sample,
    lag,
    dedup,
    filter_,
    TSL,
    Size,
    throttle,
    take,
    drop,
    WindowResult,
    window,
    WiringError,
    MIN_ST,
    TSB,
    gate,
    NodeException,
    batch,
    step,
    slice_,
    TSD,
    REMOVE,
    MIN_DT,
    Removed,
    TSS,
    to_window,
    SCALAR,
    compute_node,
    TSW,
    WindowSize,
    Array,
    ts_schema,
    WINDOW_SIZE, WINDOW_SIZE_MIN, set_delta, Frame,
    NodeError, exception_time_series,
)
from hgraph.stream import combine_status_messages
from hgraph.stream.stream import register_status_message_pattern
from hgraph.nodes import pass_through_node
from hgraph.test import eval_node, EvaluationTrace, wiring_context


import pytest
pytestmark = pytest.mark.smoke


def test_until_true_passivates_after_predicate_true():
    calls = []

    def should_stop(value: int) -> bool:
        calls.append(value)
        return value >= 3

    assert eval_node(until_true, should_stop, [1, 2, 3, 4, 5]) == [False, False, True, None, None]
    assert calls == [1, 2, 3]


def test_until_true_stops_ticking_but_remains_true_while_source_keeps_ticking():
    calls = []
    schema = ts_schema(f=TS[bool], g_tick=TS[bool], g_value=TS[bool])

    def until_seen_true(value: bool) -> bool:
        calls.append(value)
        return value

    @graph
    def h(f: TS[bool]) -> TSB[schema]:
        g = until_true(until_seen_true, f)
        return combine[TSB[schema]](f=f, g_tick=g, g_value=sample(f, g))

    assert eval_node(h, [False, True, None, False, True, False]) == [
        fd(f=False, g_tick=False, g_value=False),
        fd(f=True, g_tick=True, g_value=True),
        None,
        fd(f=False, g_value=True),
        fd(f=True, g_value=True),
        fd(f=False, g_value=True),
    ]
    assert calls == [False, True]


def test_freeze_passes_through_until_predicate_true():
    calls = []

    def should_freeze(value: int) -> bool:
        calls.append(value)
        return value >= 3

    @graph
    def g(ts: TS[int]) -> TS[int]:
        return freeze(should_freeze, ts)

    assert eval_node(g, [1, None, 2, 3, 4]) == [1, None, 2, 3, None]
    assert calls == [1, 2, 3]


def test_freeze_when_predicate_true_on_first_tick():
    calls = []

    def should_freeze(value: int) -> bool:
        calls.append(value)
        return value >= 1

    @graph
    def g(ts: TS[int]) -> TS[int]:
        return freeze(should_freeze, ts)

    assert eval_node(g, [1, 2, 3]) == [1, None, None]
    assert calls == [1]


def test_freeze_passes_through_when_predicate_never_true():
    calls = []

    def should_freeze(value: int) -> bool:
        calls.append(value)
        return False

    @graph
    def g(ts: TS[int]) -> TS[int]:
        return freeze(lift(should_freeze)(ts), ts)

    assert eval_node(g, [1, None, 2, 3]) == [1, None, 2, 3]
    assert calls == [1, 2, 3]


def test_freeze_does_not_passivate_upstream_value_node():
    upstream_calls = []
    schema = ts_schema(frozen=TS[int], frozen_value=TS[int], live=TS[int])

    @compute_node
    def track(ts: TS[int]) -> TS[int]:
        upstream_calls.append(ts.value)
        return ts.value

    @graph
    def g(ts: TS[int]) -> TSB[schema]:
        tracked = track(ts)
        frozen = freeze(lambda value: value >= 3, tracked)
        return combine[TSB[schema]](frozen=frozen, frozen_value=sample(tracked, frozen), live=tracked)

    assert eval_node(g, [1, 2, 3, 4, 5]) == [
        fd(frozen=1, frozen_value=1, live=1),
        fd(frozen=2, frozen_value=2, live=2),
        fd(frozen=3, frozen_value=3, live=3),
        fd(frozen_value=3, live=4),
        fd(frozen_value=3, live=5),
    ]
    assert upstream_calls == [1, 2, 3, 4, 5]


def test_sample():
    @graph
    def g(signal: SIGNAL, ts: TS[int]) -> TS[int]:
        return sample(signal, ts)

    assert eval_node(g, [None, True, None, True], [1, 2, 3, 4, 5], resolution_dict={"signal": TS[bool]}) == [
        None,
        2,
        None,
        4,
        None,
    ]


def test_sample_retains_an_invalid_dictionary_child_and_a_valid_null():
    from typing import Optional
    from hgraph import Null

    book_type = TSD[str, TS[Optional[int]]]

    @compute_node
    def book(step: TS[int], _output: TSD = None) -> book_type:
        match step.value:
            case 0:
                _output.get_or_create("q")
                return {"z": 42, "nullable": Null}
            case 1 | 3:
                return {"q": step.value}
            case 2:
                _output["q"].invalidate()
            case 4:
                del _output["q"]
            case 5:
                return {"q": Null}

    @compute_node(active=("clock",), valid=("clock",))
    def read(clock: TS[int], values: book_type) -> TS[object]:
        return {key: child.value if child.valid else "invalid" for key, child in values.items()}

    @graph
    def run(step: TS[int], trigger: TS[int], clock: TS[int]) -> TS[object]:
        return read(clock, sample(trigger, book(step)))

    rows = eval_node(run, [0, 1, None, 2, None, 3, None, 4, None, 5, None],
                     [0, None, 2, None, 4, None, 6, None, 8, None, 10], list(range(11)))
    assert [row.get("q", "absent") for row in rows] == [
        "invalid", "invalid", 1, 1, "invalid", "invalid", 3, 3, "absent", "absent", None,
    ]
    assert all(row["z"] == 42 and row["nullable"] is None for row in rows)


def test_sample_preserves_invalid_keys_and_sample_times_for_window_children():
    from hgraph import TSW, WindowSize

    book_type = TSD[str, TSW[int, WindowSize[3], WindowSize[1]]]

    @compute_node
    def book(step: TS[int], _output: TSD = None) -> book_type:
        match step.value:
            case 0:
                _output.get_or_create("q")
                return {"z": 42}
            case 1 | 3:
                return {"q": step.value * 7}
            case 2:
                _output["q"].invalidate()

    @compute_node(active=("clock",), valid=("clock",))
    def compare(clock: TS[int], live: book_type, sampled: book_type) -> TS[bool]:
        def snapshot(values):
            return {key: (tuple(child.value), tuple(child.value_times)) if child.valid else None
                    for key, child in values.items()}

        return snapshot(live) == snapshot(sampled)

    @graph
    def run(step: TS[int], tick: TS[int], clock: TS[int]) -> TS[bool]:
        live = book(step)
        return compare(clock, live, sample(tick, live))

    assert eval_node(run, [0, 1, 2, None, 3], list(range(5)), list(range(5))) == [True] * 5


@pytest.mark.parametrize("shape", ["bundle", "fixed_list", "growing_list"])
def test_sample_holds_field_validity_until_the_next_signal(shape):
    from hgraph import TimeSeriesSchema

    class Pair(TimeSeriesSchema):
        bid: TS[int]
        ask: TS[int]

    if shape == "bundle":
        result_type, bid, ask = TSB[Pair], "bid", "ask"
    else:
        result_type = TSL[TS[int], Size[2] if shape == "fixed_list" else Size[-1]]
        bid, ask = 0, 1

    @compute_node
    def prices(action: TS[int], _output: result_type = None) -> result_type:
        match action.value:
            case 0:
                return {bid: 7, ask: 42}
            case 1:
                return {ask: 43}
            case 2:
                _output[bid].invalidate()
            case 3:
                return {bid: 11}

    @compute_node(active=("clock",), valid=("clock",))
    def read(clock: TS[int], value: result_type) -> TS[object]:
        return value[bid].value if value[bid].valid else None, value[ask].value

    @graph
    def run(action: TS[int], tick: TS[int], clock: TS[int]) -> TS[object]:
        return read(clock, sample(tick, prices(action)))

    rows = eval_node(run, [0, 1, 2, None, None, 3, None],
                     [0, 1, None, 3, 4, None, 6], list(range(7)))
    assert rows == [(7, 42), (7, 43), (7, 43), (None, 43), (None, 43), (None, 43), (11, 43)]


def test_sample_withdraws_collection_field_without_retiming_neighbor_window():
    from hgraph import TimeSeriesSchema

    class Mixed(TimeSeriesSchema):
        keys: TSS[int]
        prices: TSW[int, WindowSize[2], WindowSize[1]]

    @compute_node
    def source(action: TS[int], _output: TSB[Mixed] = None) -> TSB[Mixed]:
        match action.value:
            case 0:
                return {"keys": frozenset({7}), "prices": 42}
            case 1:
                _output["keys"].invalidate()
            case 2:
                return {"keys": frozenset({11})}

    @compute_node(active=("clock",), valid=("clock",))
    def read(clock: TS[int], value: TSB[Mixed]) -> TS[object]:
        keys = value["keys"]
        return tuple(sorted(keys.value)) if keys.valid else None, tuple(map(str, value.prices.value_times))

    @graph
    def run(action: TS[int], clock: TS[int]) -> TS[object]:
        return read(clock, sample(clock, source(action)))

    rows = eval_node(run, [0, 1, None, 2], list(range(4)))
    assert [keys for keys, _ in rows] == [(7,), None, None, (11,)]
    assert all(times == rows[0][1] and len(times) == 1 for _, times in rows)


def test_sample_accepts_anonymous_structural_signal():
    @graph
    def g(left: TS[int], right: TS[int], value: TS[str]) -> TS[str]:
        return sample(combine(left=left, right=right), value)

    assert eval_node(g, [1, 2, None], [10, None, 11], ["a", "b", "c"]) == ["a", "b", "c"]


def test_sample_observes_the_selected_reference_branch():
    @graph
    def g(ts: TS[int]) -> TS[int]:
        zero, _ = if_(ts == 0, ts)
        return sample(zero, 1)

    # TS-18: a non-REF input dereferences; the empty designation is not a tick.
    assert eval_node(g, [3, 2, 1, 0]) == [None, None, None, 1]


def test_sample_observes_selected_payload_through_declared_scalar_alias():
    @graph
    def on_payload(value: TS[int]) -> TS[int]:
        return sample(value, 1)

    @graph
    def g(ts: TS[int]) -> TS[int]:
        zero, _ = if_(ts == 0, ts)
        return on_payload(zero)

    assert eval_node(g, [3, 2, 1, 0]) == [None, None, None, 1]


def test_lag_tick():
    @graph
    def g(ts: TS[int], delay: int) -> TS[int]:
        return lag(ts, delay)

    assert eval_node(g, [1, 2, 3, 4, 5], 2) == [None, None, 1, 2, 3]


def test_lag_proxy():
    @graph
    def g(ts: TS[int], delay: int, proxy: TS[bool]) -> TS[int]:
        return lag(ts, delay, proxy)

    assert eval_node(g, [1, 2, 3, 4, 5], 2, [True, None, True, True, True]) == [None, None, None, 2, 3]


def test_lag_proxy_tsd():
    @graph
    def g(ts: TSD[str, TS[int]], delay: int, proxy: TS[bool]) -> TSD[str, TS[int]]:
        return lag(ts, delay, proxy)

    EvaluationTrace.set_use_logger(False)
    EvaluationTrace.set_print_all_values(True)
    result = eval_node(
        g,
        [fd(a=1), fd(a=2), fd(a=3), fd(a=4), fd(a=REMOVE)],
        2,
        [True, None, True, True, True, True, True],
        #__trace__=False,
    )
    assert result == [
        fd(),
        None,
        None,
        fd(a=2),
        fd(a=3),
        fd(a=4),
        fd(a=REMOVE),
    ]


def test_tss_proxy_lag():
    @graph
    def g(ts: TSS[int], delay: int, proxy: TS[bool]) -> TSS[int]:
        return lag(ts, delay, proxy)

    result = eval_node(
        g,
        [
            set_delta(added=frozenset({1, 3}), removed=frozenset(), tp=int),
            set_delta(added=frozenset({2}), removed=frozenset({3}), tp=int),
            set_delta(added=frozenset({4, 5}), removed=frozenset({1}), tp=int),
            set_delta(added=frozenset({6}), removed=frozenset({4}), tp=int),
            set_delta(added=frozenset(), removed=frozenset({5}), tp=int),
        ],
        2,
        [True, None, True, True, True, None, None, True],
    )
    assert result == [
        None,
        None,
        None,
        set_delta(added=frozenset({1, 2}), removed=frozenset(), tp=int),
        set_delta(added=frozenset({4, 5}), removed=frozenset({1}), tp=int),
        None,
        None,
        set_delta(added=frozenset({6}), removed=frozenset({4}), tp=int),
    ]


def test_lag_proxy_tsb():
    s = ts_schema(a=TS[int], b=TS[float])

    @graph
    def g(ts: TSB[s], delay: int, proxy: TS[bool]) -> TSB[s]:
        return lag(ts, delay, proxy)

    result = eval_node(
        g, [fd(a=1, b=1.0), fd(a=2, b=2.0), fd(a=3), fd(a=4), fd(a=5)], 2, [True, None, True, True, True]
    )
    assert result == [
        None,
        None,
        None,
        fd(a=2, b=2.0),
        fd(a=3),
    ]


def test_lag_proxy_tsl():
    @graph
    def g(ts: TSL[TS[int], Size[2]], delay: int, proxy: TS[bool]) -> TSL[TS[int], Size[2]]:
        return lag(ts, delay, proxy)

    result = eval_node(g, [(1, 2), (2, 3), (3, 4), (4, 5), None], 2, [True, None, True, True, True])
    assert result == [
        None,
        None,
        None,
        {0: 2, 1: 3},
        {0: 3, 1: 4},
    ]


def test_lag_tick_tss():
    @graph
    def g(ts: TSS[int], delay: int) -> TSS[int]:
        return lag(ts, delay)

    assert eval_node(g, [{1}, {2}, {Removed(1)}, {4}, {Removed(4)}], 2) == [None, None, {1}, {2}, {Removed(1)}]


def test_lag_tick_tsd():
    @graph
    def g(ts: TSD[int, TS[int]], delay: int) -> TSD[int, TS[int]]:
        return lag(ts, delay)

    assert eval_node(g, [{1: 1}, {2: 2, 1: 2}, None, {1: REMOVE}, {4: 1}, {4: REMOVE}], 2) == [
        None,
        None,
        None,
        {1: 1},
        {2: 2, 1: 2},
        {1: REMOVE},
    ]


def test_lag_timedelta():
    @graph
    def g(ts: TS[int], delay: timedelta) -> TS[int]:
        return lag(ts, delay)

    assert eval_node(g, [1, 2, 3, 4, 5], MIN_TD * 2) == [None, None, 1, 2, 3, 4, 5]


def test_lag_timedelta_ts():
    @graph
    def g(ts: TS[int], delay: TS[timedelta]) -> TS[int]:
        return lag(ts, delay)

    assert eval_node(g, [1, 2, 3, 4, 5], [MIN_TD * 2]) == [None, None, 1, 2, 3, 4, 5]


def test_lag_wall_clock_option_uses_graph_time_in_simulation():
    @graph
    def g(ts: TS[int]) -> TS[int]:
        return lag(ts, MIN_TD, on_wall_clock=True)

    assert eval_node(g, [1]) == [None, 1]


def test_schedule():
    @graph
    def g(delay: timedelta, initial_delay: bool = True, max_ticks: int = 1) -> TS[bool]:
        return schedule(delay, initial_delay, max_ticks)

    # TODO - test the times that the signals tick at
    assert eval_node(g, delay=MIN_TD, max_ticks=4, initial_delay=False) == [True, True, True, True]

    # The generator node seems to tick out None for the time every engine cycle where there is no generator value
    assert eval_node(g, delay=MIN_TD, max_ticks=4, initial_delay=True) == [None, True, True, True, True]

    assert eval_node(g, delay=MIN_TD, max_ticks=1, initial_delay=False) == [True]


def test_schedule_wall_clock_options_wire():
    @graph
    def scalar_delay() -> TS[bool]:
        return schedule(timedelta(milliseconds=1), use_wall_clock=True)

    @graph
    def ts_delay(delay: TS[timedelta]) -> TS[bool]:
        return schedule(delay, use_wall_clock=True)

    @graph
    def ts_delay_with_start(delay: TS[timedelta], start: TS[datetime]) -> TS[bool]:
        return schedule(delay, start=start, use_wall_clock=True)

    with wiring_context():
        scalar_delay()
        ts_delay(const(timedelta(milliseconds=1)))
        ts_delay_with_start(const(timedelta(milliseconds=1)), const(MIN_ST))


def test_schedule_wall_clock_option_uses_graph_time_in_simulation():
    @graph
    def g() -> TS[bool]:
        return schedule(MIN_TD, max_ticks=2, use_wall_clock=True)

    @graph
    def g_with_start(delay: TS[timedelta], start: TS[datetime]) -> TS[bool]:
        return schedule(delay, start=start, max_ticks=1, use_wall_clock=True)

    assert eval_node(g) == [None, True, True]
    assert eval_node(g_with_start, [MIN_TD], [MIN_ST]) == [None, True]


def test_schedule_ts():
    @graph
    def g(delay: TS[timedelta], initial_delay: bool = True, max_ticks: int = 1) -> TS[bool]:
        return schedule(delay, initial_delay=initial_delay, max_ticks=max_ticks)

    assert eval_node(g, delay=MIN_TD * 2, max_ticks=2, initial_delay=False) == [True, None, True]

    assert eval_node(g, delay=[MIN_TD, None, None, MIN_TD * 2], max_ticks=4, initial_delay=True) == [
        None,
        True,
        True,
        None,
        None,
        True,
        None,
        True,
    ]

    assert eval_node(g, delay=MIN_TD, max_ticks=1, initial_delay=False) == [True]


def test_schedule_ts_with_start():
    @graph
    def g(delay: TS[timedelta], start: TS[datetime], initial_delay: bool = True, max_ticks: int = 1) -> TS[bool]:
        return schedule(delay, start=start, initial_delay=initial_delay, max_ticks=max_ticks)

    assert eval_node(g, delay=MIN_TD * 2, start=MIN_ST + MIN_TD * 3, max_ticks=2, initial_delay=False) == [
        True,
        None,
        None,
        True,
    ]

    assert eval_node(
        g, delay=[MIN_TD, None, None, MIN_TD * 2], start=MIN_DT + MIN_TD * 2, max_ticks=4, initial_delay=True
    ) == [
               None,
               None,
               True,
               None,
               None,
               True,
               None,
               True,
               None,
               True,
           ]


@pytest.mark.parametrize("with_start", [False, True])
@pytest.mark.parametrize(
    "delays",
    [[MIN_TD * 0], [MIN_TD * -5], [MIN_TD * 5, None, MIN_TD * 0]],
    ids=["zero", "negative", "zero-with-a-pending-alarm"],
)
def test_schedule_rejects_a_delay_that_is_not_positive(delays, with_start):
    @compute_node
    def message(error: TS[NodeError]) -> TS[str]:
        return error.value.error_msg

    @graph
    def g(delay: TS[timedelta], start: TS[datetime]) -> TS[str]:
        ticks = schedule(delay, start=start, max_ticks=3) if with_start else schedule(delay, max_ticks=3)
        return message(exception_time_series(ticks))

    # One error, at the bad tick: it also replaces the pending alarm (#2292).
    assert eval_node(g, delays, [MIN_ST]) == [None] * (len(delays) - 1) + ["delay must be positive"]


@pytest.mark.parametrize(
    ("starts", "expected"),
    [
        ([0], [5, 10, 15, 20]),
        ([0, None, -1], [5, 10, 15, 20]),
        ([0, None, None, None, None, -1], [5, 10, 15, 20]),
        ([0, None, 2], [7, 12, 17, 22]),
        ([0, None, -1, None, None, None, 6], [5, 11, 16, 21, 26]),
    ],
)
def test_schedule_start_withdrawal(starts, expected):
    @compute_node
    def start_at(offset: TS[int], _output: TS_OUT[datetime] = None) -> TS[datetime]:
        if offset.value < 0:
            _output.invalidate()
        else:
            return MIN_ST + MIN_TD * offset.value

    @graph
    def clock(offset: TS[int]) -> TS[bool]:
        return schedule(const(MIN_TD * 5), start=start_at(offset), max_ticks=4)

    assert [i for i, tick in enumerate(eval_node(clock, starts)) if tick] == expected


@pytest.mark.parametrize(
    ("delays", "with_start", "expected"),
    [
        ([5, None, 10], False, [12, 22, 32, 42, 52, 62]),
        ([10, None, 5], False, [7, 12, 17, 22, 27, 32]),
        ([5, 7, 10], False, [12, 22, 32, 42, 52, 62]),
        ([5, None, 10], True, [10, 20, 30, 40, 50, 60]),
        # The change lands on the cycle the alarm is due.
        ([5, None, None, None, None, 10], False, [15, 25, 35, 45, 55, 65]),
    ],
)
def test_schedule_new_delay_replaces_the_pending_alarm(delays, with_start, expected):
    @graph
    def clock(delay: TS[timedelta], start: TS[datetime]) -> TS[bool]:
        return schedule(delay, start=start, max_ticks=6) if with_start else schedule(delay, max_ticks=6)

    delays = [None if delay is None else MIN_TD * delay for delay in delays]
    assert [i for i, tick in enumerate(eval_node(clock, delays, [MIN_ST])) if tick] == expected


def test_drop_dups():
    @graph
    def g_int(ts: TS[int]) -> TS[int]:
        return dedup(ts)

    @graph
    def g_float(ts: TS[float], abs_tol: float) -> TS[float]:
        return dedup(ts, abs_tol=abs_tol)

    assert eval_node(g_int, [1, 2, 2, 3, 3, 3, 4, 4, 4, 4]) == [1, 2, None, 3, None, None, 4, None, None, None]

    assert eval_node(g_float, [1.0, 2.0, 2.0, 3.0, 3.0 + 1e-15, 3.0, 4.0, 4.0, 4.0, 4.0, 4.00001], abs_tol=1e-15) == [
        1.0,
        2.0,
        None,
        3.0,
        None,
        None,
        4.0,
        None,
        None,
        None,
        4.00001,
    ]


def test_drop_dups_tsd():
    @graph
    def g(ts: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return dedup(ts)

    assert eval_node(g, [{1: 1, 2: 2}, {1: 1, 2: 3}, {1: REMOVE, 2: 3}]) == [{1: 1, 2: 2}, {2: 3}, {1: REMOVE}]


def test_drop_dups_tsl():
    @graph
    def g(ts: TSL[TS[int], Size[2]]) -> TSL[TS[int], Size[2]]:
        return dedup(ts)

    assert eval_node(g, [{0: 1}, {0: 1, 1: 2}, None, {0: 1, 1: 3}]) == [{0: 1}, {1: 2}, None, {1: 3}]


def test_drop_dups_tsb():
    schema = ts_schema(a=TS[int], b=TS[str])

    @graph
    def g(ts: TSB[schema]) -> TSB[schema]:
        return dedup(ts)

    assert eval_node(
        g,
        [
            fd(a=1, b="x"),
            fd(a=1, b="y"),
            fd(a=2, b="y"),
            fd(a=2, b="y"),
        ],
    ) == [
        fd(a=1, b="x"),
        fd(b="y"),
        fd(a=2),
        None,
    ]


def test_filter_int():
    @graph
    def g(condition: TS[bool], ts: TS[int]) -> TS[int]:
        return filter_(condition, ts)

    assert eval_node(g, [True, False, False, True, True, None], [1, 2, 3, None, None, 4]) == [1, None, None, 3, None, 4]


def test_filter_tsd():
    @graph
    def g(condition: TS[bool], ts: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return filter_(condition, ts)

    assert eval_node(g, [True, False, None, True], [{1: 1}, {2: 2, 1: 2}, {1: REMOVE}, {3: 3}, None, {0: 5}]) == [
        {1: 1},
        None,
        None,
        {3: 3, 2: 2, 1: REMOVE},
        None,
        {0: 5},
    ]


def test_filter_tss():
    @graph
    def g(condition: TS[bool], ts: TSS[int]) -> TSS[int]:
        return filter_(condition, ts)

    assert eval_node(g, [True, False, None, True], [{1}, {2, Removed(1)}, None, {3}, {4}]) == [
        {1},
        None,
        None,
        {3, 2, Removed(1)},
        {4},
    ]


def test_filter_tsd():
    @graph
    def g(condition: TS[bool], ts: TSD[int, TS[int]]) -> TSD[int, TS[int]]:
        return filter_(condition, ts)

    assert eval_node(g, [True, False, None, True], [{1: 1}, {2: 2, 1: 2, 4: 2}, {1: REMOVE}, {3: 3, 2: REMOVE}, None, {0: 5}]) == [
        {1: 1},
        None,
        None,
        {3: 3, 1: REMOVE, 4: 2},
        None,
        {0: 5},
    ]


def test_filter_str_tsd():
    @graph
    def g(condition: TS[bool], ts: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        ts1 = map_(lambda x: if_(x % 2 == 0, x).true, ts)
        return filter_(condition, ts1)

    assert eval_node(g, [True, False, None, True],
                     [
                         {"1": 2, "2": 3, "3": 4, "4": 5, "5": 6, "6": 7, "7": 8, "8": 9, "9": 10},
                         None,
                         {"1": 2, "2": REMOVE, "3": REMOVE, "4": REMOVE, "5": 6, "6": REMOVE, "7": 8, "8": REMOVE, "9": 10},
                         {"1": 1},
                         None,
                         {"1": REMOVE}
                         ]) == [
        {"1": 2, "3": 4, "5": 6, "7": 8, "9": 10},
        None,
        None,
        # Reopen reconciles the COMPLETE live state, so 5/7/9 come back even
        # though they did not change while the filter was shut (issue #812).
        # Released hgraph traces {"5": 6, "7": 8, "9": 10, "3": REMOVE} here.
        # The extra "1": REMOVE is the single deviation the parity matrix
        # still records: upstream never removes a key that has gone invalid,
        # and its own test marks that omission as needing re-thinking.
        {"1": REMOVE, "3": REMOVE, "5": 6, "7": 8, "9": 10},
        None,
        None,
    ]


def test_filter_tss():
    @graph
    def g(condition: TS[bool], ts: TSS[int]) -> TSS[int]:
        return filter_(condition, ts)

    assert eval_node(g, [True, False, None, True], [{1}, {2, Removed(1)}, None, {3}, {4}]) == [
        {1},
        None,
        None,
        {3, 2, Removed(1)},
        {4},
    ]


def test_filter_tsl():
    @graph
    def g(condition: TS[bool], ts: TSL[TS[int], Size[2]]) -> TSL[TS[int], Size[2]]:
        return filter_(condition, ts)

    assert eval_node(g, [True, False, None, True], [(1, 1), (2, 2), {1: 3}, None, {0: 5}]) == [
        {0: 1, 1: 1},
        None,
        None,
        {0: 2, 1: 3},
        {0: 5},
    ]


def test_throttle_falsey_int():
    @graph
    def g(ts: TS[int], period: timedelta) -> TS[int]:
        return throttle(ts, period)

    assert eval_node(g, [1, 1, 2, 3, 0, 2, 1], 2 * MIN_TD, __end_time__=MIN_ST + 10 * MIN_TD) == [
        1,
        None,
        2,
        None,
        0,
        None,
        1,
    ]


def test_throttle_falsey_str():
    @graph
    def g(ts: TS[str], period: timedelta) -> TS[str]:
        return throttle(ts, period)

    assert eval_node(
        g, ["1", "1", "2", "3", "", "2", "1"], 2 * MIN_TD,
        __end_time__=MIN_ST + 10 * MIN_TD,
    ) == ["1", None, "2", None, "", None, "1"]


def test_throttle_arrow_frame():
    @graph
    def g(ts: TS[Frame], period: timedelta) -> TS[Frame]:
        return throttle(ts, period)

    frames = [pa.table({"value": [value]}) for value in (1, 1, 2, 3, 5, 2, 1)]
    result = eval_node(
        g, frames, 2 * MIN_TD, __end_time__=MIN_ST + 10 * MIN_TD,
    )
    for actual, expected in zip(
        result, [frames[0], None, frames[2], None, frames[4], None, frames[6]],
    ):
        assert actual is None if expected is None else actual.equals(expected)


def test_throttle_tsd():
    @graph
    def g(ts: TSD[int, TS[int]], period: timedelta) -> TSD[int, TS[int]]:
        return throttle(ts, period)

    assert eval_node(
        g,
        [None, {1: 1}, {2: 2}, {1: 2}, None, {2: REMOVE}, {1: REMOVE}, {1: 1}],
        3 * MIN_TD,
        __end_time__=MIN_ST + 10 * MIN_TD,
    ) == [None, {1: 1}, None, None, {1: 2, 2: 2}, None, None, {2: REMOVE, 1: 1}]


def test_throttle_tss():
    @graph
    def g(ts: TSS[int], period: timedelta) -> TSS[int]:
        return throttle(ts, period)

    inputs = [
        None,
        set_delta(added={1, 2}, removed=set(), tp=int),
        set_delta(added={3}, removed=set(), tp=int),
        set_delta(added=set(), removed={2}, tp=int),
        None,
        set_delta(added={5}, removed={1}, tp=int),
        None,
        set_delta(added={1}, removed=set(), tp=int),
        set_delta(added={6}, removed=set(), tp=int),
        None,
        set_delta(added=set(), removed={6}, tp=int),
    ]
    expected = [
        None,
        set_delta(added={1, 2}, removed=set(), tp=int),
        None,
        None,
        set_delta(added={3}, removed={2}, tp=int),
        None,
        None,
        set_delta(added={5}, removed=set(), tp=int),
        None,
        None,
        None,
    ]
    assert eval_node(g, inputs, 3 * MIN_TD, __end_time__=MIN_ST + 12 * MIN_TD) == expected


@pytest.mark.parametrize(
    ("ticks", "released"),
    [
        ([{1, 2}, {Removed(1)}, {1}, {Removed(1)}], {Removed(1)}),
        ([{1, 2}, {Removed(1)}, {1}, {3, Removed(1)}], {3, Removed(1)}),
        ([{2}, {1}, {Removed(1)}, {1}], {1}),
        ([{1, 2}, {Removed(1)}, {1}], None),
    ],
    ids=["remove-add-remove", "with-another-change", "add-remove-add", "remove-add"],
)
def test_throttle_tss_keeps_the_last_opposing_change(ticks, released):
    """The last change to an element in a window wins (hgraph#2290)."""

    @graph
    def g(ts: TSS[int]) -> TSS[int]:
        return throttle(ts, 5 * MIN_TD)

    result = eval_node(g, ticks + [None] * 8)
    assert result[0] == ticks[0]
    assert [(i, v) for i, v in enumerate(result) if i and v is not None] == ([(5, released)] if released else [])


@pytest.mark.parametrize(
    ("ticks", "members"),
    [
        ([{0: {1, 2}}, {0: {Removed(1)}}], [2]),
        ([{0: {2}}, {0: {1}}, {0: {Removed(1)}}], [2]),
        ([{0: {1, 2}}], None),
    ],
    ids=["removed-after-return", "added-and-removed-after-return", "unchanged"],
)
def test_throttle_tss_source_returns_inside_the_window(ticks, members):
    """A source that returns lists every member as added, also the published ones (hgraph#2290)."""

    @compute_node
    def content(ts: TSS[int]) -> TS[tuple[int, ...]]:
        return tuple(sorted(ts.value))

    @graph
    def g(key: TS[int], d: TSD[int, TSS[int]]) -> TS[tuple[int, ...]]:
        return content(throttle(d[key], 6 * MIN_TD))

    result = eval_node(g, [0], [{0: {1, 2}}, {0: REMOVE}, *ticks] + [None] * 8)
    assert [v for v in result if v is not None] == [(1, 2)] + ([tuple(members)] if members else [])


def test_throttle_tsd_delay_first():
    @graph
    def g(ts: TSD[int, TS[int]], period: timedelta) -> TSD[int, TS[int]]:
        return throttle(ts, period, delay_first_tick=True)

    assert eval_node(
        g,
        [None, {1: 1}, {2: 2}, {1: 2}, None, {2: REMOVE}, {1: REMOVE}, {1: 1}],
        3 * MIN_TD,
        __end_time__=MIN_ST + 10 * MIN_TD,
    ) == [None, None, None, None, {1: 2, 2: 2}, None, None, {2: REMOVE, 1: 1}]


def test_throttle_wall_clock_option_wires():
    @graph
    def g(ts: TS[int], period: timedelta) -> TS[int]:
        return throttle(ts, period, use_wall_clock=True)

    with wiring_context():
        g(const(1), timedelta(milliseconds=1))


def test_take():
    @graph
    def g(ts: TS[int], count: int) -> TS[int]:
        return take(ts, count)

    assert eval_node(g, [1, 2, 3, 4, 5], 3) == [1, 2, 3, None, None]
    assert eval_node(take, [1, 2, 3]) == [1, None, None]


def test_take_w_reset():
    @graph
    def g(ts: TS[int], reset: TS[bool], count: int) -> TS[int]:
        return take(ts, reset, count)

    assert eval_node(g, [1, 2, 3, 4, 5, 6, 7], [None, None, None, True], 2) == [1, 2, None, 4, 5, None, None]

    @graph
    def default_count(ts: TS[int], reset: TS[bool]) -> TS[int]:
        return take(ts, reset)

    assert eval_node(default_count, [1, 2, 3, 4], [None, None, True]) == [1, None, 3, None]


def test_drop():
    @graph
    def g(ts: TS[int], count: int) -> TS[int]:
        return drop(ts, count)

    assert eval_node(drop, [1, 2, 3, 4, 5], 3) == [None, None, None, 4, 5]
    assert eval_node(drop, [1, 2, 3]) == [None, 2, 3]


def test_drop_timedelta():
    @graph
    def g(ts: TS[int], period: timedelta) -> TS[int]:
        return drop(ts, period)

    # Using period=2*MIN_TD should drop the first three ticks (0,1,2) and pass from the 4th
    assert eval_node(g, [1, 2, 3, 4, 5], 2 * MIN_TD) == [None, None, None, 4, 5]


def test_drop_timedelta_publishes_the_held_value_when_the_window_expires():
    """The gate opens on a schedule, not on the next input tick.

    A sparse series whose last tick falls inside the window stayed suppressed
    until it ticked again, so the value it held when the window expired was
    never published (issue #810 item 7.1). Released hgraph emits it at the
    boundary cycle, which is the same reopen rule ``filter_`` follows: when a
    gate opens, the current value is news.
    """

    @graph
    def g(ts: TS[int], period: timedelta) -> TS[int]:
        return drop(ts, period)

    # Nothing ticks at cycle 7, where the window expires, but 3 is still the
    # current value and must be published there.
    assert eval_node(g, [1, 2, 3, None, None, None, None, 8], 5 * MIN_TD) == [
        None, None, None, None, None, None, 3, 8,
    ]
    # A single tick followed by silence is the same case with nothing after it.
    assert eval_node(g, [7, None, None, None, None], 3 * MIN_TD) == [
        None, None, None, None, 7,
    ]
    # A dense series is unchanged: the boundary cycle has a tick of its own.
    assert eval_node(g, [1, 2, 3, 4, 5, 6], 3 * MIN_TD) == [
        None, None, None, None, 5, 6,
    ]


def test_window_cyclic_buffer():
    @graph
    def g(ts: TS[int], period: int) -> TSB[WindowResult]:
        return window(ts, period)

    expected = [
        None,
        None,
        {"buffer": (1, 2, 3), "index": (MIN_ST, MIN_ST + MIN_TD, MIN_ST + 2 * MIN_TD)},
        {"buffer": (2, 3, 4), "index": (MIN_ST + MIN_TD, MIN_ST + 2 * MIN_TD, MIN_ST + 3 * MIN_TD)},
        {"buffer": (3, 4, 5), "index": (MIN_ST + 2 * MIN_TD, MIN_ST + 3 * MIN_TD, MIN_ST + 4 * MIN_TD)},
    ]

    assert eval_node(g, [1, 2, 3, 4, 5], 3) == expected


def test_window_cyclic_buffer_with_min_window_period():
    @graph
    def g(ts: TS[int], period: int, min_window_period: int) -> TSB[WindowResult]:
        return window(ts, period, min_window_period)

    expected = [
        {"buffer": (1,), "index": (MIN_ST,)},
        {
            "buffer": (
                1,
                2,
            ),
            "index": (
                MIN_ST,
                MIN_ST + MIN_TD,
            ),
        },
        {"buffer": (1, 2, 3), "index": (MIN_ST, MIN_ST + MIN_TD, MIN_ST + 2 * MIN_TD)},
        {"buffer": (2, 3, 4), "index": (MIN_ST + MIN_TD, MIN_ST + 2 * MIN_TD, MIN_ST + 3 * MIN_TD)},
        {"buffer": (3, 4, 5), "index": (MIN_ST + 2 * MIN_TD, MIN_ST + 3 * MIN_TD, MIN_ST + 4 * MIN_TD)},
    ]

    assert eval_node(g, [1, 2, 3, 4, 5], 3, 1) == expected


def test_window_timedelta():
    @graph
    def g(ts: TS[int], period: timedelta, min_window_period: timedelta) -> TSB[WindowResult]:
        return window(ts, period, min_window_period)

    expected = [
        None,
        {
            "buffer": (
                1,
                2,
            ),
            "index": (
                MIN_ST,
                MIN_ST + MIN_TD,
            ),
        },
        {"buffer": (1, 2, 3), "index": (MIN_ST, MIN_ST + MIN_TD, MIN_ST + 2 * MIN_TD)},
        {"buffer": (2, 3, 4), "index": (MIN_ST + MIN_TD, MIN_ST + 2 * MIN_TD, MIN_ST + 3 * MIN_TD)},
        {"buffer": (3, 4, 5), "index": (MIN_ST + 2 * MIN_TD, MIN_ST + 3 * MIN_TD, MIN_ST + 4 * MIN_TD)},
    ]

    assert eval_node(g, [1, 2, 3, 4, 5], MIN_TD * 2, MIN_TD) == expected


@pytest.mark.parametrize("period", [-1, timedelta(microseconds=-1)])
def test_window_rejects_a_negative_period(period):
    @graph
    def g(ts: TS[int]) -> TSB[WindowResult]:
        return window(ts, period)

    with pytest.raises(WiringError, match="window: period must not be negative"):
        eval_node(g, [1, 2])


def test_batch_with_a_negative_buffer_length_has_no_room():
    @graph
    def g(condition: TS[bool], ts: TS[int]) -> TS[tuple[int, ...]]:
        return batch(condition, ts, MIN_TD, buffer_length=-1)

    with pytest.raises(Exception, match="batch buffer length exceeded"):
        eval_node(g, [False], [1])


def test_to_window_removed_int():
    @compute_node
    def h(ts: TSW[int, WINDOW_SIZE, WINDOW_SIZE_MIN]) -> TS[int]:
        if ts.has_removed_value:
            return int(ts.removed_value)

    @graph
    def g(ts: TS[int]) -> TS[int]:
        tsw = to_window(ts, 3, 3)
        return h(tsw)

    assert eval_node(g, [1, 2, 3, 4, 5]) == [None, None, None, 1, 2]


def test_to_window_validity_and_absent_removed_value():
    @compute_node
    def inspect(ts: TSW[int, WindowSize[3], WindowSize[2]]) -> TS[tuple[bool, bool, object]]:
        return ts.valid, ts.all_valid, ts.removed_value

    @graph
    def g(ts: TS[int]) -> TS[tuple[bool, bool, object]]:
        return inspect(to_window(ts, 3, 2))

    assert eval_node(g, [1, 2, 3, 4]) == [
        (True, False, None),
        (True, True, None),
        (True, True, None),
        (True, True, 1),
    ]


def test_to_window_delta():
    result = eval_node(to_window[SCALAR:int], [1, 2, 3, 4, 5], 3)
    assert result == [1, 2, 3, 4, 5]
    assert type(result[0]) is int


def test_to_window_delta_min_period():
    result = eval_node(to_window[SCALAR:int], [1, 2, 3, 4, 5], 3, 2)
    assert result == [1, 2, 3, 4, 5]


def test_to_window_delta_td():
    result = eval_node(to_window[SCALAR:int], [1, 2, 3, 4, 5], MIN_TD * 2)
    assert result == [1, 2, 3, 4, 5, None, None, None]


def test_to_window_value():
    @compute_node
    def _as_value(ts: TSW[int, WindowSize[3]]) -> TS[Array[int, Size[3]]]:
        return ts.value

    @graph
    def g(ts: TS[int]) -> TS[Array[int, Size[3]]]:
        return _as_value(to_window(ts, 3))

    result = eval_node(g, [1, 2, 3, 4, 5])
    expected = [
        np.array((1,)),
        np.array((1, 2)),
        np.array((1, 2, 3)),
        np.array((2, 3, 4)),
        np.array((3, 4, 5)),
    ]
    assert all(np.array_equal(a, b) for a, b in zip(result, expected))


def test_to_window_value_min_size():
    @compute_node
    def _as_value(ts: TSW[int, WindowSize[3], WindowSize[2]]) -> TS[Array[int]]:
        return ts.value

    @graph
    def g(ts: TS[int]) -> TS[Array[int]]:
        return _as_value(to_window(ts, 3, 2))

    result = eval_node(g, [1, 2, 3, 4, 5])
    expected = [
        np.array((1,)),
        np.array((1, 2)),
        np.array((1, 2, 3)),
        np.array((2, 3, 4)),
        np.array((3, 4, 5)),
    ]
    assert all(np.array_equal(a, b) for a, b in zip(result, expected))


def test_to_window_value_td():
    @compute_node
    def _as_value(ts: TSW[int, WindowSize[MIN_TD * 2]]) -> TS[Array[int, Size[-1]]]:
        return ts.value

    @graph
    def g(ts: TS[int]) -> TS[Array[int, Size[-1]]]:
        return _as_value(to_window(ts, MIN_TD * 2))

    result = eval_node(g, [1, 2, 3, 4, 5])
    expected = [
        np.array((1,)),
        np.array((1, 2)),
        np.array((1, 2, 3)),
        np.array((2, 3, 4)),
        np.array((3, 4, 5)),
    ]
    assert all(np.array_equal(a, b) for a, b in zip(result, expected))


def test_gate():
    @graph
    def g(condition: TS[bool], ts: TS[int]) -> TS[int]:
        return gate(condition, ts)

    assert eval_node(g, [False, True], [1, 2, None, None, 3, 4]) == [None, 1, 2, None, 3, 4]


def test_gate_with_negative_buffer_length():
    @graph
    def g(condition: TS[bool], ts: TS[int]) -> TS[int]:
        return gate(condition, ts, -1)

    assert eval_node(g, [False, True], [1, 2, None, None, 3, 4]) == [None, 2, None, None, 3, 4]


def test_gate_with_buffer_overflow():
    @graph
    def g(condition: TS[bool], ts: TS[int], buffer_length: int) -> TS[int]:
        return gate(condition, ts, buffer_length)

    with pytest.raises(NodeException):
        assert eval_node(g, [False], [1, 2], 1) == [1, 2]


_LOST_SOURCE_OPERATORS = {
    "throttle": (lambda x: throttle(x, const(MIN_TD)), 0),
    "gate": (lambda x: gate(const(True), x), 0),
    "take": (lambda x: take(x, 100), 0),
    "take-duration": (lambda x: take(x, timedelta(seconds=1)), 0),
    "take-reset": (lambda x: take(x, const(True, delay=20 * MIN_TD), 100), 0),
    "drop": (lambda x: drop(x, 0), 0),
    "pass_through_node": (lambda x: pass_through_node(x), 0),
    "filter_": (lambda x: filter_(const(True), x), 0),
    "freeze": (lambda x: freeze(const(False), x), 0),
    "step": (lambda x: step(x, 1), 0),
    "slice_": (lambda x: slice_(x, 0, 100, 1), 0),
    "dedup": (lambda x: dedup(x), 0),
    "lag-duration": (lambda x: lag(x, MIN_TD), 1),
    "lag-duration-ts": (lambda x: lag(x, const(MIN_TD)), 1),
    "lag-proxy": (lambda x: lag(x, 1, proxy=schedule(MIN_TD, initial_delay=False)), 1),
}


_lost_source_shapes = pytest.mark.parametrize(
    ("tp", "first", "second", "more", "last"),
    [
        (TSS[int], {1, 2}, {2, 3}, {4}, {2, 3, 4}),
        (TSD[int, TS[int]], {1: 1, 2: 2}, {2: 2, 3: 3}, {4: 4}, {2: 2, 3: 3, 4: 4}),
        (TSD[int, TSS[int]], {7: {1, 2}, 8: {1}}, {7: {2, 3}}, {7: {4}}, {7: {2, 3, 4}}),
    ],
    ids=["set", "dict", "dict-of-sets"],
)


def _check_lost_source(op, late, tp, first, second, more, last):
    """A set or dictionary source that goes takes its members along (hgraph#2466).

    The next source lists its members as added and removes none. The values and
    cycles are those of released hgraph 0.5.41.
    """

    @compute_node
    def content(ts: tp) -> TS[object]:
        return ts.value

    @graph
    def g(key: TS[int], d: TSD[int, tp]) -> TS[object]:
        return content(op(d[key]))

    result = eval_node(
        g, [0], [{0: first}, None, None, {0: REMOVE}, None, None, {0: second}, None, None, {0: more}, None, None],
        __end_time__=MIN_ST + 11 * MIN_TD,
    )
    seen = [(i - late, v) for i, v in enumerate(result) if v is not None]
    assert seen == [(0, first), (3, type(first)()), (6, second), (9, last)]


@_lost_source_shapes
@pytest.mark.parametrize("name", _LOST_SOURCE_OPERATORS)
def test_members_of_a_lost_source_leave_the_output(name, tp, first, second, more, last):
    op, late = _LOST_SOURCE_OPERATORS[name]
    _check_lost_source(op, late, tp, first, second, more, last)


@_lost_source_shapes
def test_members_of_a_lost_source_leave_a_feedback(tp, first, second, more, last):
    def through_feedback(ts):
        loop = feedback(tp)
        loop(ts)
        return loop()

    _check_lost_source(through_feedback, 1, tp, first, second, more, last)


@pytest.mark.parametrize(
    ("op", "expected"),
    [
        (lambda x: lag(x, 1), [(3, {1, 2}), (6, set()), (9, {2, 3})]),
        (lambda x: take(x, 2), [(0, {1, 2}), (3, set())]),
        (lambda x: take(x, 3), [(0, {1, 2}), (3, set()), (6, {2, 3})]),
        (lambda x: drop(x, 1), [(6, {2, 3}), (9, {2, 3, 4})]),
        (lambda x: drop(x, 2), [(6, {2, 3}), (9, {2, 3, 4})]),
        (lambda x: drop(x, 3), [(9, {2, 3, 4})]),
        (lambda x: step(x, 2), [(0, {1, 2}), (6, {2, 3})]),
        (lambda x: slice_(x, 0, 2, 1), [(0, {1, 2}), (3, set())]),
    ],
    ids=["lag-1", "take-2", "take-3", "drop-1", "drop-2", "drop-3", "step-2", "slice-0-2"],
)
def test_a_lost_source_counts_as_one_tick(op, expected):
    """Counting operators count the loss, as in released hgraph 0.5.41 (hgraph#2466)."""

    @compute_node
    def content(ts: TSS[int]) -> TS[object]:
        return ts.value

    @graph
    def g(key: TS[int], d: TSD[int, TSS[int]]) -> TS[object]:
        return content(op(d[key]))

    result = eval_node(
        g, [0], [{0: {1, 2}}, None, None, {0: REMOVE}, None, None, {0: {2, 3}}, None, None, {0: {4}}, None, None]
    )
    assert [(i, v) for i, v in enumerate(result) if v is not None] == expected


@pytest.mark.parametrize(
    ("at", "expected"),
    [(2, [(0, {1, 2})]), (3, [(0, {1, 2}), (3, set())]), (6, [(0, {1, 2}), (3, set()), (6, {2, 3})])],
    ids=["before-the-loss", "with-the-loss", "with-the-next-source"],
)
def test_freeze_around_a_lost_source(at, expected):
    """The frozen set is the one released hgraph 0.5.41 keeps (hgraph#2466)."""

    @compute_node
    def content(ts: TSS[int]) -> TS[object]:
        return ts.value

    @graph
    def g(key: TS[int], d: TSD[int, TSS[int]], stop: TS[bool]) -> TS[object]:
        return content(freeze(stop, d[key]))

    result = eval_node(
        g, [0], [{0: {1, 2}}, None, None, {0: REMOVE}, None, None, {0: {2, 3}}, None, {0: {4}}],
        [False] + [None] * (at - 1) + [True],
    )
    assert [(i, v) for i, v in enumerate(result) if v is not None] == expected


@_lost_source_shapes
def test_a_filter_that_reopens_without_a_source_is_empty(tp, first, second, more, last):
    """The source goes at cycle 3, while the filter is shut (hgraph#2466)."""

    @compute_node
    def content(ts: tp) -> TS[object]:
        return ts.value

    @graph
    def g(key: TS[int], d: TSD[int, tp], condition: TS[bool]) -> TS[object]:
        return content(filter_(condition, d[key]))

    result = eval_node(
        g, [0], [{0: first}, None, None, {0: REMOVE}, None, None, {0: second}, None, None, {0: more}],
        [True, None, False, None, True],
    )
    seen = [(i, v) for i, v in enumerate(result) if v is not None]
    assert seen == [(0, first), (4, type(first)()), (6, second), (9, last)]


def test_take_with_reset_empties_what_it_took_from_a_lost_source():
    """Members that left while take was passive go too (hgraph#2466)."""

    @compute_node
    def content(ts: TSS[int]) -> TS[object]:
        return ts.value

    @graph
    def g(key: TS[int], d: TSD[int, TSS[int]], reset: TS[bool]) -> TS[object]:
        return content(take(d[key], reset, 1))

    # 1 leaves while the node is passive, so the lost source reports only 2.
    result = eval_node(g, [0], [{0: {1, 2}}, {0: {Removed(1)}}, None, {0: REMOVE}], [None, None, True])
    assert [v for v in result if v is not None] == [{1, 2}, set()]


def test_batch():
    @graph
    def g(condition: TS[bool], ts: TS[int], delay: timedelta) -> TS[Tuple[int, ...]]:
        return batch(condition, ts, delay)

    assert eval_node(g, [False, True], [1, 2, 3, 4], MIN_TD) == [None, (1, 2), None, (3, 4)]
    assert eval_node(g, [False, True], [1, 2, 3, 4, 5], 2 * MIN_TD) == [None, (1, 2), None, None, (3, 4, 5)]


def test_batch_with_buffer_overflow():
    @graph
    def g(condition: TS[bool], ts: TS[int], delay: timedelta, buffer_length: int) -> TS[Tuple[int, ...]]:
        return batch(condition, ts, delay, buffer_length)

    with pytest.raises(NodeException):
        assert eval_node(g, [False], [1, 2], MIN_TD, 1) == [1, 2]


def test_batch_wall_clock_option_wires():
    @graph
    def g(condition: TS[bool], ts: TS[int]) -> TS[Tuple[int, ...]]:
        return batch(condition, ts, timedelta(milliseconds=1), use_wall_clock=True)

    with wiring_context():
        g(const(True), const(1))


def test_step():
    @graph
    def g(ts: TS[int], step_size: int) -> TS[int]:
        return step(ts, step_size)

    assert eval_node(g, [1, 2, 3, 4, 5, 6, 7, 8], 2) == [1, None, 3, None, 5, None, 7, None]


def test_slice_():
    @graph
    def g(ts: TS[int], start: int, stop: int, step_size: int) -> TS[int]:
        return slice_(ts, start, stop, step_size)

    assert eval_node(g, [0, 1, 2, 3, 4, 5, 6, 7, 8], 0, 4, 1) == [0, 1, 2, 3, None, None, None, None, None]
    assert eval_node(g, [0, 1, 2, 3, 4, 5, 6, 7, 8], 2, 6, 2) == [None, None, 2, None, 4, None, None, None, None]
    assert eval_node(g, [0, 1, 2, 3, 4, 5, 6, 7, 8], 2, -1, 2) == [None, None, 2, None, 4, None, 6, None, 8]
    assert eval_node(g, [0, 1, 2, 3, 4, 5, 6, 7, 8], -1, -1, 2) == None
    assert eval_node(g, [0, 1, 2, 3, 4, 5, 6, 7, 8], 2, 0, 2) == None


@pytest.mark.parametrize(
    "messages,new_message,expected",
    [
        (
                "Using a for b; Using stale price for x1; Using something else for y; No price for a1 for a week",
                "Using stale price for x2",
                "No price for a1 for a week; Using a for b; Using something else for y; Using stale price for x1, x2",
        ),
        (
                "Using a for b; Using stale price for x1; Using something else for y; No price for a1 for a week",
                "No price for a2 for a week",
                "No price for a1, a2 for a week; Using a for b; Using something else for y; Using stale price for x1",
        ),
        (
                (
                        "Using stale price for x1; No price for a1 for a week; In UnitConversionPricingModel (in lot and USD):"
                        " No price yet for def"
                ),
                "In UnitConversionPricingModel (in lot and USD): No price yet for abc",
                (
                        "In UnitConversionPricingModel (in lot and USD): No price yet for abc, def; No price for a1 for a week;"
                        " Using stale price for x1"
                ),
        ),
        (
                (
                        "Using stale price for x1; No price for a1 for a week; In UnitConversionPricingModel (in lot and USD):"
                        " No price yet for def"
                ),
                "Using different one; Using another different one",
                (
                        "In UnitConversionPricingModel (in lot and USD): No price yet for def; No price for a1 for a week;"
                        " Using another different one; Using different one; Using stale price for x1"
                ),
        ),
        ("Using stale price for x1, x2", "Using stale price for x3, x1", "Using stale price for x1, x2, x3"),
    ],
)
def test_combine_status_messages(messages, new_message, expected):
    register_status_message_pattern(r"Using stale price for (\w+)")
    register_status_message_pattern(r"No price for (\w+) for a week")
    register_status_message_pattern(r"In UnitConversionPricingModel (in lot and USD): No price yet for (\w+)")
    result = eval_node(combine_status_messages, [messages], [new_message], __elide__=True)
    assert result[-1] == expected
