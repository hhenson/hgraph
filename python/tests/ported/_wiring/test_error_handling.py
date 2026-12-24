import pytest

from hgraph import (MIN_ST, MIN_TD, REMOVE, SCHEDULER, BoolResult, EvaluationClock, NodeError,
                    Removed, TSD, TS, TSB, TSS, TimeSeriesSchema,
                    TryExceptResult, TryExceptTsdMapResult, compute_node, exception_time_series,
                    combine, format_, graph, if_, map_, sink_node, switch_, try_except)
from hgraph.test import eval_node


def test_mapped_python_child_errors_are_keyed_and_erased_with_the_child():
    @compute_node
    def divide(lhs: TS[int], rhs: TS[int]) -> TS[int]:
        if rhs.value == 0:
            raise RuntimeError("division by zero")
        return lhs.value // rhs.value

    @graph
    def error_messages(lhs: TSD[int, TS[int]], rhs: TSD[int, TS[int]]) -> TSD[int, TS[str]]:
        values = map_(divide, lhs, rhs)
        return map_(lambda error: error.error_msg, exception_time_series(values))

    result = eval_node(
        error_messages,
        lhs=[{0: 10}, {1: 9}, {2: 8}, {1: REMOVE}],
        rhs=[{0: 2}, {1: 0}, {2: 4}, {1: REMOVE}],
    )

    assert result[0] is None
    assert result[1].keys() == {1}
    assert "division by zero" in result[1][1]
    assert result[2] is None
    assert result[3] == {1: REMOVE}


def test_captured_map_child_failure_preserves_a_later_alarm():
    callbacks = []

    @compute_node
    def fail_on_alarm(value: TS[int], _scheduler: SCHEDULER = None) -> TS[int]:
        if _scheduler.is_scheduled_now:
            raise RuntimeError("alarm failure")
        _scheduler.schedule(3 * MIN_TD)
        return value.value

    @compute_node
    def later_alarm(trigger: TS[int], _scheduler: SCHEDULER = None,
                    _clock: EvaluationClock = None) -> TS[int]:
        if trigger.modified:
            _scheduler.schedule(5 * MIN_TD)
        else:
            assert _scheduler.is_scheduled_now
        offset = (_clock.evaluation_time - MIN_ST) // MIN_TD
        callbacks.append(offset)
        return offset

    @graph
    def child(value: TS[int]) -> TS[int]:
        return later_alarm(fail_on_alarm(value))

    class MappedAlarmResult(TimeSeriesSchema):
        out: TSD[int, TS[int]]
        errors: TSD[int, TS[NodeError]]

    @graph
    def protected(value: TSD[int, TS[int]]) -> TSB[MappedAlarmResult]:
        mapped = map_(child, value)
        return combine[TSB[MappedAlarmResult]](out=mapped, errors=exception_time_series(mapped))

    result = eval_node(protected, [{17: 42}])

    assert callbacks == [0, 5]
    assert len(result) == 6
    assert result[3]["errors"].keys() == {17}
    assert "alarm failure" in result[3]["errors"][17].error_msg
    assert result[5]["out"] == {17: 5}


def test_try_except_wraps_python_value_graph():
    @compute_node
    def divide(lhs: TS[int], rhs: TS[int]) -> TS[int]:
        if rhs.value == 0:
            raise RuntimeError("division by zero")
        return lhs.value // rhs.value

    @graph
    def risky(lhs: TS[int], rhs: TS[int]) -> TS[int]:
        return divide(lhs, rhs)

    @graph
    def protected(lhs: TS[int], rhs: TS[int]) -> TSB[TryExceptResult[TS[int]]]:
        return try_except(
            risky,
            lhs=lhs,
            rhs=rhs,
            __trace_back_depth__=2,
            __capture_values__=True,
        )

    result = eval_node(protected, lhs=[10, 9, 8], rhs=[2, 0, 4])

    assert result[0] == {"out": 5}
    assert result[1].keys() == {"exception"}
    assert isinstance(result[1]["exception"], NodeError)
    assert "division by zero" in result[1]["exception"].error_msg
    assert result[1]["exception"].additional_context is None
    # issue #247: the back trace names the USER function (upstream parity)
    assert "divide" in result[1]["exception"].activation_back_trace
    assert "*args*: value={'_0': 9, '_1': 0}" in result[1]["exception"].activation_back_trace
    assert result[2] == {"out": 2}


def test_try_except_preserves_composed_structural_graph_output():
    class Pair(TimeSeriesSchema):
        value: TS[int]
        offset: TS[int]

    @graph
    def pair(value: TS[int]) -> TSB[Pair]:
        return combine[TSB[Pair]](value=value, offset=value + 1)

    @graph
    def protected(value: TS[int]):
        return try_except(pair, value)

    assert eval_node(protected, [1, 2]) == [
        {"out": {"value": 1, "offset": 2}},
        {"out": {"value": 2, "offset": 3}},
    ]


def test_try_except_follows_structural_output_across_child_switch_branches():
    class Pair(TimeSeriesSchema):
        value: TS[int]
        offset: TS[int]

    @graph
    def pending(value: TS[str]) -> TSB[Pair]:
        del value
        return combine[TSB[Pair]](value=-1, offset=-2)

    @graph
    def ready(value: TS[str]) -> TSB[Pair]:
        return combine[TSB[Pair]](value=5, offset=6)

    @graph
    def selected(value: TS[str]) -> TSB[Pair]:
        return switch_(
            value,
            {"pending": pending, "ready": ready},
            value,
        )

    @graph
    def protected(value: TS[str]) -> TSB[Pair]:
        return try_except(selected, value).out

    assert eval_node(protected, ["pending", "ready"]) == [
        {"value": -1, "offset": -2},
        {"value": 5, "offset": 6},
    ]


def test_try_except_uses_native_error_output_for_python_compute_node():
    @compute_node
    def divide(lhs: TS[int], rhs: TS[int]) -> TS[int]:
        if rhs.value == 0:
            raise RuntimeError("division by zero")
        return lhs.value // rhs.value

    @graph
    def protected(lhs: TS[int], rhs: TS[int]) -> TSB[TryExceptResult[TS[int]]]:
        return try_except(
            divide,
            lhs,
            rhs,
            __trace_back_depth__=2,
            __capture_values__=True,
        )

    result = eval_node(protected, lhs=[10, 9, 8], rhs=[2, 0, 4])

    assert result[0] == {"out": 5}
    assert "division by zero" in result[1]["exception"].error_msg
    # issue #247: the back trace names the USER function (upstream parity)
    assert "divide" in result[1]["exception"].activation_back_trace
    assert "*args*: value={'_0': 9, '_1': 0}" in result[1]["exception"].activation_back_trace
    assert result[2] == {"out": 2}


def test_try_except_wraps_python_sink_graph():
    @sink_node
    def reject_negative(value: TS[int]):
        if value.value < 0:
            raise RuntimeError("negative value")

    @graph
    def protected(value: TS[int]) -> TS[NodeError]:
        return try_except(reject_negative, value)

    result = eval_node(protected, value=[1, -1, 2])

    assert result[0] is None
    assert isinstance(result[1], NodeError)
    assert "negative value" in result[1].error_msg
    assert result[2] is None


def test_try_except_preserves_keyed_map_errors():
    @compute_node
    def divide(lhs: TS[int], rhs: TS[int]) -> TS[int]:
        if rhs.value == 0:
            raise RuntimeError("division by zero")
        return lhs.value // rhs.value

    @graph
    def protected(
        lhs: TSD[int, TS[int]], rhs: TSD[int, TS[int]]
    ) -> TSB[TryExceptTsdMapResult[int, TSD[int, TS[int]]]]:
        return try_except(
            map_,
            divide,
            lhs,
            rhs,
            __trace_back_depth__=2,
            __capture_values__=True,
        )

    result = eval_node(
        protected,
        lhs=[{0: 10}, {1: 9}, {2: 8}, {1: REMOVE}],
        rhs=[{0: 2}, {1: 0}, {2: 4}, {1: REMOVE}],
    )

    assert result[0]["out"] == {0: 5}
    # No error yet: the exception field has no news, so it is absent from the
    # bundle delta, as in released hgraph (TS-24, issue #835).
    assert "exception" not in result[0]
    assert "division by zero" in result[1]["exception"][1].error_msg
    # issue #247: the back trace names the USER function (upstream parity)
    assert "divide" in result[1]["exception"][1].activation_back_trace
    assert "value={'_0': 9, '_1': 0}" in result[1]["exception"][1].activation_back_trace
    assert result[1]["out"] == {}
    assert result[2]["out"] == {2: 2}
    assert "exception" not in result[2]
    assert result[3]["exception"] == {1: REMOVE}
    assert result[3]["out"] == {}


def test_try_except_forwards_boundary_tsd_key_set():
    @graph
    def key_set_of(d: TSD[str, TS[int]]) -> TSS[str]:
        return d.key_set

    @graph
    def protected(d: TSD[str, TS[int]]):
        return try_except(key_set_of, d)

    assert eval_node(
        protected,
        [{"a": 1, "b": 2}, {"a": 10}, {"b": REMOVE, "c": 3}, {"a": REMOVE, "c": REMOVE}],
    ) == [
        {"out": {"a", "b"}},
        None,
        {"out": {Removed("b"), "c"}},
        {"out": {Removed("a"), Removed("c")}},
    ]

    @graph
    def protected_ref(d: TSD[str, TS[int]], clear: TS[bool]) -> TSS[str]:
        selected = if_(clear, d).false
        return try_except(key_set_of, selected).out

    assert eval_node(
        protected_ref,
        [{"a": 1}, {"b": 2}, None],
        [False, True, False],
    ) == [
        {"a"},
        {Removed("a")},
        {"a", "b"},
    ]

    @sink_node
    def reject_negative(x: TS[int]):
        if x.value < 0:
            raise RuntimeError("negative trigger")

    @graph
    def key_set_with_error(d: TSD[str, TS[int]], x: TS[int]) -> TSS[str]:
        reject_negative(x)
        return d.key_set

    @graph
    def protected_with_error(d: TSD[str, TS[int]], x: TS[int]):
        return try_except(key_set_with_error, d, x)

    result = eval_node(
        protected_with_error,
        [{"a": 1}, {"b": 2}, {"a": REMOVE}],
        [1, -1, 2],
    )
    assert result[0] == {"out": {"a"}}
    assert result[1]["out"] == {"b"}
    assert "negative trigger" in result[1]["exception"].error_msg
    assert result[2] == {"out": {Removed("a")}}


@pytest.mark.parametrize(("output", "value", "one", "result"), [
    (TS[int], 1, 1, 2), (TS[float], 1.5, 1.0, 2.5), (TS[str], "a", "b", "ab"),
], ids=["int", "float", "str"])
def test_result_schemas_serve_several_output_types_in_one_process(output, value, one, result):
    """The second output type raised "already registered with a different schema" (hgraph#2490)."""
    @graph
    def plus(ts: output) -> output:
        return ts + one

    @graph
    def protected(ts: output) -> TSB[TryExceptResult[output]]:
        return try_except(plus, ts)

    @graph
    def protected_map(ts: TSD[int, output]) -> TSB[TryExceptTsdMapResult[int, TSD[int, output]]]:
        return try_except(map_, plus, ts)

    @graph
    def split(condition: TS[bool], ts: output) -> TSB[BoolResult[output]]:
        return if_(condition, ts)

    @compute_node
    def node(ts: output) -> TSB[TryExceptResult[output]]:
        return {"out": ts.value}

    @graph
    def text(ts: output) -> TS[str]:
        return format_("{}", node(ts))

    assert eval_node(protected, [value]) == [{"out": result}]
    assert eval_node(protected_map, [{7: value}])[-1]["out"] == {7: result}
    assert "true" in eval_node(split, [True], [value])[-1]
    # The argument is part of the registered name, not of the text form.
    assert eval_node(text, [value])[0].startswith("TryExceptResult(")
