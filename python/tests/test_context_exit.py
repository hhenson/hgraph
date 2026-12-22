"""What a context manager's ``__exit__`` receives when the node inside it
fails (hgraph#2331)."""
import sys

import pytest

from hgraph import CONTEXT, REQUIRED, TS, TSL, NodeError, Size, compute_node, const
from hgraph import exception_time_series, graph, sink_node
from hgraph.test import eval_node


class Recorder:
    """Records its exits in ``log``; ``enter``/``leave`` raise when given."""

    def __init__(self, name, log, *, returns=None, enter=None, leave=None):
        self.name, self.log = name, log
        self.returns, self.enter, self.leave = returns, enter, leave

    def __enter__(self):
        if self.enter is not None:
            raise self.enter
        return self

    def __exit__(self, exc_type, exc, tb):
        assert exc_type is (None if exc is None else type(exc))
        assert sys.exc_info()[1] is exc
        self.log.append((self.name, exc, tb))
        if self.leave is not None:
            raise self.leave
        return self.returns


@compute_node
def one(ts: TS[int], outer: CONTEXT[TS[Recorder]] = REQUIRED["outer"]) -> TS[int]:
    if ts.value < 0:
        raise ValueError("boom")
    return ts.value


@compute_node
def two(
    ts: TS[int],
    outer: CONTEXT[TS[Recorder]] = REQUIRED["outer"],
    inner: CONTEXT[TS[Recorder]] = REQUIRED["inner"],
) -> TS[int]:
    if ts.value < 0:
        raise ValueError("boom")
    return ts.value


def run_one(context, values, node=one):
    @graph
    def app(ts: TS[int]) -> TS[int]:
        with const(context, tp=TS[Recorder]) as outer:
            return node(ts)

    return eval_node(app, values)


def run_two(first, second, values):
    @graph
    def app(ts: TS[int]) -> TS[int]:
        with const(first, tp=TS[Recorder]) as outer, const(second, tp=TS[Recorder]) as inner:
            return two(ts)

    return eval_node(app, values)


def run_captured(context, values, node=one):
    @graph
    def app(ts: TS[int]) -> TSL[TS[str], Size[2]]:
        with const(context, tp=TS[Recorder]) as outer:
            out = node(ts)
            return TSL.from_ts(text(out), message(exception_time_series(out)))

    return eval_node(app, values)


@compute_node
def text(ts: TS[int]) -> TS[str]:
    return str(ts.value)


@compute_node
def message(error: TS[NodeError]) -> TS[str]:
    return error.value.error_msg


def exits(log):
    return [(name, None if exc is None else repr(exc)) for name, exc, _ in log]


def test_success_exits_with_none_in_reverse_order():
    log = []
    assert run_two(Recorder("outer", log), Recorder("inner", log), [1]) == [1]
    assert log == [("inner", None, None), ("outer", None, None)]


def test_a_raising_body_reaches_exit_with_its_traceback():
    log = []
    with pytest.raises(RuntimeError, match="boom") as failure:
        run_one(Recorder("outer", log), [-1])
    assert exits(log) == [("outer", "ValueError('boom')")]
    _, exc, tb = log[0]
    assert failure.value.__cause__ is exc
    assert tb.tb_frame.f_code.co_name == "one"


def test_a_raising_body_reaches_every_context():
    log = []
    with pytest.raises(RuntimeError, match="boom"):
        run_two(Recorder("outer", log), Recorder("inner", log), [-1])
    assert exits(log) == [("inner", "ValueError('boom')"), ("outer", "ValueError('boom')")]


def test_a_raising_sink_reaches_exit():
    log = []

    @sink_node
    def sink(ts: TS[int], outer: CONTEXT[TS[Recorder]] = REQUIRED["outer"]):
        raise ValueError("boom")

    @graph
    def app(ts: TS[int]):
        with const(Recorder("outer", log), tp=TS[Recorder]) as outer:
            sink(ts)

    with pytest.raises(RuntimeError, match="boom"):
        eval_node(app, [1])
    assert exits(log) == [("outer", "ValueError('boom')")]


def test_a_true_return_does_not_suppress_the_error():
    log = []
    with pytest.raises(RuntimeError, match="boom"):
        run_two(Recorder("outer", log), Recorder("inner", log, returns=True), [-1, 2])
    assert exits(log) == [("inner", "ValueError('boom')"), ("outer", "ValueError('boom')")]


@pytest.mark.parametrize("returns", [None, True])
def test_a_captured_error_reaches_exit_and_still_publishes(returns):
    log = []
    result = run_captured(Recorder("outer", log, returns=returns), [-1, 2])
    assert exits(log) == [("outer", "ValueError('boom')"), ("outer", None)]
    assert set(result[0]) == {1} and "boom" in result[0][1]
    assert result[1] == {0: "2"}


def test_an_error_from_exit_replaces_the_one_in_flight():
    log = []
    with pytest.raises(RuntimeError, match="exit failed") as failure:
        run_two(Recorder("outer", log), Recorder("inner", log, leave=KeyError("exit failed")), [-1])
    assert exits(log) == [("inner", "ValueError('boom')"), ("outer", "KeyError('exit failed')")]
    assert repr(failure.value.__cause__.__context__) == "ValueError('boom')"


def test_an_error_from_exit_after_success_reaches_the_outer_context():
    log = []
    with pytest.raises(RuntimeError, match="exit failed"):
        run_two(Recorder("outer", log), Recorder("inner", log, leave=KeyError("exit failed")), [1])
    assert exits(log) == [("inner", None), ("outer", "KeyError('exit failed')")]


def test_an_error_from_enter_reaches_the_contexts_already_entered():
    log = []
    with pytest.raises(RuntimeError, match="enter failed"):
        run_two(Recorder("outer", log), Recorder("inner", log, enter=KeyError("enter failed")), [1])
    assert exits(log) == [("outer", "KeyError('enter failed')")]


@pytest.mark.parametrize("capture", [False, True])
def test_a_result_the_output_refuses_reaches_exit(capture):
    log = []

    @compute_node
    def bad(ts: TS[int], outer: CONTEXT[TS[Recorder]] = REQUIRED["outer"]) -> TS[int]:
        return "not an int"

    if capture:
        result = run_captured(Recorder("outer", log), [1], bad)
        assert set(result[0]) == {1}
    else:
        with pytest.raises(RuntimeError):
            run_one(Recorder("outer", log), [1], bad)
    (_, exc, _), = log
    assert isinstance(exc, Exception)
