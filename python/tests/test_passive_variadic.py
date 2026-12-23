"""passive() on one argument of a variadic call covers that argument only."""

import pytest

from hgraph import (
    REF,
    SIGNAL,
    TS,
    TSL,
    Size,
    all_,
    compute_node,
    const,
    format_,
    graph,
    if_then_else,
    merge,
    passive,
)
from hgraph.test import eval_node

PAIR = TSL[TS[int], Size[2]]


@compute_node
def _total(*ts: TSL[TS[int], Size[2]]) -> TS[int]:
    return sum(t.value for t in ts.valid_values())


def _graph(call, tp=int, out=int):
    @graph
    def g(a: TS[tp], b: TS[tp]) -> TS[out]:
        return call(a, b)

    return g


def test_a_passive_argument_does_not_schedule_a_native_node():
    a, b = [1, None, 2], [10, 20, None]
    assert eval_node(_graph(lambda a, b: merge(a, passive(b))), a, b) == [1, None, 2]
    assert eval_node(_graph(lambda a, b: merge(passive(a), b)), a, b) == [1, 20, None]
    assert eval_node(_graph(lambda a, b: format_("{} {}", a, passive(b)), out=str), a, b) == ["1 10", None, "2 20"]
    assert eval_node(
        _graph(lambda a, b: all_(a, passive(b)), bool, bool), [True, None, True], [True, False, None]
    ) == [True, None, False]


def test_a_passive_argument_does_not_schedule_a_python_node():
    assert eval_node(_graph(lambda a, b: _total(a, passive(b))), [1, None, 2], [10, 20, None]) == [11, None, 22]


@pytest.mark.parametrize("passive_first", [True, False])
@pytest.mark.parametrize("call", [lambda a, b: format_("{} {}", a, b), lambda a, b: format_("{}", _total(a, b))],
                         ids=["native", "python"])
def test_passive_and_active_calls_stay_separate(call, passive_first):
    @graph
    def g(a: TS[int], b: TS[int]) -> TSL[TS[str], Size[2]]:
        calls = [lambda: call(a, passive(b)), lambda: call(a, b)]
        results = [f() for f in (calls if passive_first else reversed(calls))]
        return TSL.from_ts(*(results if passive_first else reversed(results)))

    ticks = eval_node(g, [1, None], [10, 20])
    assert sorted(ticks[0]) == [0, 1] and sorted(ticks[1]) == [1]


@pytest.mark.parametrize("call", [merge, _total], ids=["native", "python"])
def test_passive_on_every_argument_raises(call):
    with pytest.raises(Exception, match="passive would deactivate every input"):
        eval_node(_graph(lambda a, b: call(passive(a), passive(b))), [1], [10])


@compute_node
def _refer(ts: REF[PAIR]) -> REF[PAIR]:
    return ts.value


@compute_node
def _refer_first(ts: REF[TSL[PAIR, Size[2]]]) -> REF[PAIR]:
    return ts.value[0]


@pytest.mark.parametrize("call", [
    _refer,
    lambda ts: if_then_else(const(True), ts, ts),
    lambda ts: _refer_first(TSL.from_ts(ts, ts)),
], ids=["python", "native", "nested"])
def test_a_reference_input_gets_a_passive_member_that_ticks_alone(call):
    """The reference is assembled for its reader: the tag must not hold a
    member back from it (hgraph#2524)."""
    @graph
    def g(a: TS[int], b: TS[int]) -> PAIR:
        return call(TSL.from_ts(a, passive(b)))

    assert eval_node(g, [None, 1, None], [10, None, 20]) == [{1: 10}, {0: 1}, {1: 20}]


def test_a_signal_input_is_not_scheduled_by_a_passive_member():
    @compute_node
    def fired(s: SIGNAL) -> TS[bool]:
        return True

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[bool]:
        return fired(TSL.from_ts(a, passive(b)))

    assert eval_node(g, [1, None, 2], [10, 20, None]) == [True, None, True]
