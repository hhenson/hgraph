import datetime
import os
import subprocess
import sys
import textwrap
import threading

import pytest

import hgraph as hg
from hgraph import REMOVE, REMOVE_IF_EXISTS, TS, TSB, TSD, TSS, TSW, TimeSeriesSchema, WindowSize, graph


def _run(g, seconds=0.5):
    end = datetime.datetime.now(datetime.UTC).replace(tzinfo=None) + datetime.timedelta(
        seconds=seconds)
    hg.run_graph(g, end_time=end, run_mode=hg.EvaluationMode.REAL_TIME)


def test_burst_push_queue_delivers_pending_scalars_as_one_tuple():
    observed = []

    @hg.push_queue(TS[tuple[int, ...]], burst=True, max_pending=3)
    def source(sender):
        assert sender(1) is True
        assert sender(2) is True
        assert sender(3) is True

    @hg.sink_node
    def collect(value: TS[tuple[int, ...]]) -> None:
        observed.append(value.value)

    @graph
    def app() -> None:
        collect(source())

    _run(app)
    assert observed == [(1, 2, 3)]


def test_bounded_burst_python_sender_releases_gil_while_waiting_for_dequeue():
    observed = []
    workers = []
    completed = threading.Event()

    @hg.push_queue(TS[tuple[int, ...]], burst=True, max_pending=1)
    def source(sender):
        sender(1)

        def send_second():
            sender(2)
            completed.set()

        worker = threading.Thread(target=send_second)
        workers.append(worker)
        worker.start()

    @hg.sink_node
    def collect(value: TS[tuple[int, ...]]) -> None:
        observed.append(value.value)

    @graph
    def app() -> None:
        collect(source())

    _run(app)
    for worker in workers:
        worker.join(timeout=1.0)

    assert completed.is_set()
    assert observed == [(1,), (2,)]


def test_python_sender_returns_false_after_graph_stop():
    retained = []

    @hg.push_queue(TS[int])
    def source(sender):
        retained.append(sender)

    @graph
    def app() -> None:
        hg.null_sink(source())

    _run(app, seconds=0.1)
    assert len(retained) == 1
    assert retained[0](1) is False


def test_push_queue_stop_hook_shares_state_and_joins_worker():
    started = threading.Event()
    finished = threading.Event()
    lifecycle = []

    @hg.push_queue(TS[int])
    def source(sender, label: str, state: hg.STATE = None):
        stop_requested = threading.Event()
        state.stop_requested = stop_requested

        def run():
            started.set()
            stop_requested.wait()
            finished.set()

        state.worker = threading.Thread(target=run)
        state.worker.start()
        lifecycle.append(("start", label))

    @source.stop
    def stop_source(label: str, state: hg.STATE = None):
        state.stop_requested.set()
        state.worker.join(timeout=1.0)
        lifecycle.append(("stop", label))

    @graph
    def app() -> None:
        hg.null_sink(source("worker"))

    _run(app, seconds=0.1)

    assert started.is_set()
    assert finished.is_set()
    assert lifecycle == [("start", "worker"), ("stop", "worker")]


def test_push_queue_rejects_incompatible_policy_options():
    with pytest.raises(TypeError, match="mutually exclusive"):
        @hg.push_queue(TS[int], conflate=True, burst=True)
        def conflated_burst(sender):
            pass

    with pytest.raises(TypeError, match="not supported with conflate"):
        @hg.push_queue(TS[int], conflate=True, max_pending=1)
        def bounded_conflated(sender):
            pass

    with pytest.raises(ValueError, match="greater than zero"):
        @hg.push_queue(TS[int], max_pending=0)
        def zero_capacity(sender):
            pass

    with pytest.raises(TypeError, match="positive integer"):
        @hg.push_queue(TS[int], max_pending=True)
        def boolean_capacity(sender):
            pass

    @hg.push_queue(TS[int], burst=True)
    def invalid_burst(sender):
        pass

    @graph
    def invalid_app() -> None:
        invalid_burst()

    with pytest.raises(ValueError, match=r"TS\[tuple\[SCALAR, \.\.\.\]\]"):
        _run(invalid_app, seconds=0.1)


class Book(TimeSeriesSchema):
    d: TSD[str, TS[int]]


def _conflated(tp, *batches, ticks=None):
    """Send each batch within one cycle: the sink sends the next one it is due."""
    seen, senders, todo = [], [], list(batches)
    ticks = ticks or len(batches)

    def send_next():
        for value in todo.pop(0):
            assert senders[0](value) is True

    @hg.push_queue(tp, conflate=True)
    def source(sender):
        senders.append(sender)
        send_next()

    @hg.sink_node
    def collect(ts: tp, api: hg.EvaluationEngineApi = None):
        seen.append(ts.value)
        if todo:
            send_next()
        elif len(seen) >= ticks:
            api.request_engine_stop()

    @graph
    def app():
        collect(source())

    _run(app, seconds=5)
    return seen


@pytest.mark.parametrize("tp, first, second, expected", [
    (TSD[str, TS[int]], {"a": 1}, {"b": 2}, {"a": 1, "b": 2}),
    (TSS[int], {1}, {2}, {1, 2}),
    (TSB[Book], {"d": {"a": 1}}, {"d": {"b": 2}}, {"d": {"a": 1, "b": 2}}),
    (TSD[str, TSD[str, TS[int]]], {"x": {"a": 1}}, {"x": {"b": 2}}, {"x": {"a": 1, "b": 2}}),
    (TSD[str, TS[int]], {"a": 1, "b": 2}, {"a": REMOVE}, {"b": 2}),
    (TSD[str, TS[int]], {"a": 1, "b": 2}, {"a": REMOVE_IF_EXISTS}, {"b": 2}),
])
def test_conflated_push_queue_keeps_what_it_has_emitted(tp, first, second, expected):
    seen = _conflated(tp, [first], [second])
    assert len(seen) == 2
    assert seen[-1] == expected


def test_conflated_push_queue_reports_a_strict_removal_of_an_absent_key():
    with pytest.raises(Exception, match="REMOVE: key not present in TSD"):
        _conflated(TSD[str, TS[int]], [{"a": 1}], [{"b": REMOVE}])


def test_conflated_window_keeps_every_sample():
    window = TSW[int, WindowSize[3], WindowSize[1]]
    seen = _conflated(window, [1], [2, 3], ticks=3)
    assert [list(value) for value in seen] == [[1], [1, 2], [1, 2, 3]]


_PYTHON_PAYLOAD_GRAPH = textwrap.dedent("""
    import datetime, sys, threading, traceback
    from dataclasses import dataclass
    import hgraph as hg
    from hgraph import TS, graph

    @dataclass(frozen=True)
    class Plain:
        v: int

    class Opaque:
        def __init__(self, v):
            self.v = v

    case, payload = sys.argv[1:]
    tp, make = {"dataclass": (TS[Plain], Plain), "object": (TS[object], Opaque)}[payload]
    options, ticks = {"running": ({"conflate": True}, 2000), "stopping": ({"max_pending": 1}, 20)}[case]
    workers, errors, delivered = [], [], 0

    @hg.push_queue(tp, **options)
    def source(sender):
        def produce():
            i = 0
            try:
                while sender(make(i)):
                    i += 1
            except BaseException:
                errors.append(traceback.format_exc())
        for _ in range(4):
            workers.append(threading.Thread(target=produce, daemon=True))
            workers[-1].start()

    @hg.sink_node
    def sink(ts: tp, api: hg.EvaluationEngineApi = None):
        global delivered
        assert type(ts.value) is type(make(0))
        delivered += 1
        if delivered >= ticks:
            api.request_engine_stop()

    @graph
    def app():
        sink(source())

    end = datetime.datetime.now(datetime.UTC).replace(tzinfo=None) + datetime.timedelta(seconds=60)
    hg.run_graph(app, end_time=end, run_mode=hg.EvaluationMode.REAL_TIME)
    for worker in workers:
        worker.join()
    if errors:
        sys.exit("a producer failed:\\n" + errors[0])
    if delivered < ticks:
        sys.exit(f"the graph delivered {delivered} of {ticks} ticks")
    print("finished")
""")


@pytest.mark.integration
@pytest.mark.parametrize("payload", ["dataclass", "object"])
@pytest.mark.parametrize("case", ["running", "stopping"])
def test_python_owned_payload_does_not_hang_the_process(case, payload):
    # A subprocess, because the hang keeps the GIL and no in-process check could report it.
    # The limit is only reached by a hang: the graph ends once it has delivered its
    # ticks, or after a minute, which the child reports as a failure.
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    result = subprocess.run([sys.executable, "-c", _PYTHON_PAYLOAD_GRAPH, case, payload],
                            capture_output=True, text=True, env=env, timeout=120)
    assert result.returncode == 0, result.stderr
    assert "finished" in result.stdout
