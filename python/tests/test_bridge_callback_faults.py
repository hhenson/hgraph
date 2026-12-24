"""Six faults at the edges of the Python bridge (hgraph#2333)."""

import gc
import logging
import subprocess
import sys
import textwrap
import weakref
from datetime import timedelta

import pytest

import hgraph as hg
from hgraph import MIN_ST, TS, graph
from hgraph.test import eval_node


def test_the_logger_takes_an_exception_as_exc_info(caplog):
    @hg.compute_node
    def caught(ts: TS[int], logger: hg.LOGGER = None) -> TS[int]:
        try:
            raise ValueError("held error")
        except ValueError as error:
            held = error
        logger.error("caught", exc_info=held)   # no longer the active exception
        return ts.value

    with caplog.at_level(logging.ERROR, logger="hgraph"):
        eval_node(caught, [1])

    text, = [record.getMessage() for record in caplog.records if "caught" in record.getMessage()]
    assert "Traceback (most recent call last)" in text
    assert "ValueError: held error" in text


def test_a_registry_reset_keeps_the_temporal_scalars():
    # A subprocess: a reset invalidates every type the session already built.
    script = textwrap.dedent("""
        import datetime
        import _hgraph
        import hgraph as hg
        from hgraph.test import eval_node

        NAMES = ["CivilDateTime", "Tenor", "Period", "ZoneId", "ZonedDateTime", "ZonedTime", "InstantRange",
                 "CivilDateRange", "InstantRangeSet", "CivilDateRangeSet", "MonthEndPolicy", "AmbiguousTimePolicy",
                 "NonexistentTimePolicy", "Boundary"]

        def types():
            return {name: repr(_hgraph.ts(hg._types._value_type(getattr(_hgraph, name)))) for name in NAMES}

        def equal():
            value = _hgraph.CivilDateTime(datetime.date(2024, 1, 2), 3)

            @hg.graph
            def g(ts: hg.TS[_hgraph.CivilDateTime]) -> hg.TS[bool]:
                return ts == value

            return eval_node(g, [value])

        before = types(), equal()
        _hgraph.reset_registries()
        assert (types(), equal()) == before
        print("ok")
    """)
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().endswith("ok")


def test_node_hooks_take_keyword_only_parameters():
    calls = []

    @hg.compute_node
    def compute(ts: TS[int], label: str, state: hg.STATE = None) -> TS[int]:
        return ts.value + state.offset

    @compute.start
    def compute_start(*, label: str, state: hg.STATE = None):
        state.offset = 10
        calls.append(("compute start", label))

    @compute.stop
    def compute_stop(ts: TS[int], *, label: str, state: hg.STATE = None, _output: hg.TS_OUT[int] = None):
        calls.append(("compute stop", label, ts.value, state.offset, _output.value))

    @hg.sink_node
    def sink(ts: TS[int], label: str):
        pass

    @sink.start
    def sink_start(label: str, *, state: hg.STATE = None):
        state.seen = label

    @sink.stop
    def sink_stop(*, state: hg.STATE = None):
        calls.append(("sink stop", state.seen))

    @hg.generator
    def source(label: str, state: hg.STATE = None) -> TS[int]:
        state.label = label
        yield MIN_ST, 1

    @source.stop
    def source_stop(*, label: str, state: hg.STATE = None):
        calls.append(("generator stop", label, state.label))

    @graph
    def g() -> TS[int]:
        out = compute(source("s"), "c")
        sink(out, "k")
        return out

    assert eval_node(g) == [11]
    assert sorted(calls) == [("compute start", "c"), ("compute stop", "c", 1, 10, 11),
                             ("generator stop", "s", "s"), ("sink stop", "k")]


def test_recordable_state_hooks_take_keyword_only_parameters():
    calls = []

    class Total(hg.TimeSeriesSchema):
        total: TS[int]

    @hg.compute_node
    def accumulate(ts: TS[int], start: int, state: hg.RECORDABLE_STATE[Total] = None) -> TS[int]:
        state.total.value = state.total.value + ts.value
        return state.total.value

    @accumulate.start
    def accumulate_start(*, start: int, state: hg.RECORDABLE_STATE[Total] = None):
        state.total.value = start

    @accumulate.stop
    def accumulate_stop(*, start: int, state: hg.RECORDABLE_STATE[Total] = None):
        calls.append((start, state.total.value))

    @graph
    def g(ts: TS[int]) -> TS[int]:
        return accumulate(ts, 5)

    assert eval_node(g, [1, 2]) == [6, 8]
    assert calls == [(5, 8)]


class Held:
    """A node's state, which can be watched for release."""

    created = []

    def __init__(self):
        Held.created.append(weakref.ref(self))


def _failing_compute(ts):
    @hg.compute_node
    def node(ts: TS[int], state: hg.STATE[Held] = None) -> TS[int]:
        return ts.value

    @node.start
    def start(state: hg.STATE[Held] = None):
        raise ValueError("start failed on purpose")

    hg.null_sink(node(ts))


def _failing_sink(ts):
    @hg.sink_node
    def node(ts: TS[int], state: hg.STATE[Held] = None):
        pass

    @node.start
    def start(state: hg.STATE[Held] = None):
        raise ValueError("start failed on purpose")

    node(ts)


def _failing_generator(ts):
    @hg.generator
    def node(state: hg.STATE[Held] = None) -> TS[int]:
        raise ValueError("start failed on purpose")
        yield

    hg.null_sink(node())


def _failing_push_queue(ts):
    @hg.push_queue(TS[int])
    def node(sender, state: hg.STATE[Held] = None):
        raise ValueError("start failed on purpose")

    hg.null_sink(node())


@pytest.mark.parametrize(
    "wire", [_failing_compute, _failing_sink, _failing_generator, _failing_push_queue],
    ids=["compute", "sink", "generator", "push_queue"])
def test_a_failed_start_releases_the_nodes_state(wire):
    @graph
    def g():
        wire(hg.const(1))

    Held.created.clear()
    with pytest.raises(RuntimeError, match="start failed on purpose"):
        hg.evaluate_graph(g, hg.GraphConfiguration(
            run_mode=hg.EvaluationMode.REAL_TIME, end_time=timedelta(seconds=1)))
    gc.collect()
    assert len(Held.created) == 1
    assert Held.created[0]() is None


def test_a_call_that_fails_before_it_is_entered_keeps_its_error_text():
    @hg.compute_node
    def node(ts: TS[int]) -> TS[int]:
        return ts.value

    @node.start
    def start():
        pass

    @graph
    def g(ts: TS[int]) -> TS[int]:
        out = node(ts)
        # The hook's signature is replaced after wiring read it, so the call
        # itself fails: no frame is entered, and the error has no traceback.
        start.__code__ = (lambda required: None).__code__
        return out

    with pytest.raises(RuntimeError) as raised:
        eval_node(g, [1])
    assert "TypeError: " in str(raised.value)
    assert "missing 1 required positional argument: 'required'" in str(raised.value)
    assert isinstance(raised.value.__cause__, TypeError)


@pytest.mark.parametrize("sink", ["print_", "debug_print"])
def test_a_printed_line_keeps_text_after_a_nul(sink, capsys):
    @graph
    def g(ts: TS[str]):
        if sink == "print_":
            hg.print_("{}", ts)
        else:
            hg.debug_print("t", ts)

    eval_node(g, ["a\0b", "c"])
    prefix = "" if sink == "print_" else "t: "
    lines = [line for line in capsys.readouterr().out.split("\n") if "[hgraph]" not in line]
    assert lines == [f"{prefix}a\0b", f"{prefix}c", ""]
