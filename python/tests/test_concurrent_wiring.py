"""Top-level wiring is serialised across threads, whichever entry point runs it."""
import threading

import pytest

import hgraph as hg
from hgraph import AUTO_RESOLVE, SCALAR, TS, const, evaluate_graph, graph
from hgraph.arrow import arrow, eval_
from hgraph.test import eval_node
from hgraph._wiring._core import _wiring_lock, _wiring_stack


def _on_another_thread(fn):
    outcome = []

    def run():
        try:
            outcome.append((fn(), None))
        except BaseException as error:  # reported on the calling thread
            outcome.append((None, error))

    thread = threading.Thread(target=run)
    thread.start()
    thread.join()
    value, error = outcome[0]
    if error is not None:
        raise error
    return value


def _another_thread_may_wire():
    def probe():
        free = _wiring_lock.acquire(blocking=False)
        if free:
            _wiring_lock.release()
        return free

    return _on_another_thread(probe)


@pytest.mark.parametrize("entry_point", ["eval_node", "arrow"])
def test_wiring_excludes_other_threads_until_the_run_starts(entry_point):
    seen = {}

    @hg.compute_node
    def observe(ts: TS[int]) -> TS[int]:
        seen["running"] = (_another_thread_may_wire(), len(_wiring_stack))
        return ts.value

    @graph
    def g(ts: TS[int]) -> TS[int]:
        seen["wiring"] = _another_thread_may_wire()
        return observe(ts)

    if entry_point == "eval_node":
        assert eval_node(g, [1]) == [1]
    else:
        assert eval_([1]) | arrow(g) == [1]

    assert seen == {"wiring": False, "running": (True, 0)}


def test_failed_eval_node_leaves_wiring_available():
    @graph
    def fails(ts: TS[int]) -> TS[int]:
        raise ValueError("while wiring")

    with pytest.raises(ValueError, match="while wiring"):
        eval_node(fails, [1])

    assert _another_thread_may_wire()
    assert not _wiring_stack


def test_graph_started_by_a_running_eval_node_wires_its_own_services():
    @hg.reference_service
    def shared_value(path: str = None) -> TS[SCALAR]: ...

    @hg.service_impl(interfaces=shared_value)
    def shared_value_impl(tp: type[SCALAR] = AUTO_RESOLVE) -> TS[SCALAR]:
        return const(tp(42), TS[tp])

    @graph
    def inner() -> TS[int]:
        hg.register_service("shared", shared_value_impl)
        return shared_value[SCALAR:int]("shared")

    @hg.compute_node
    def start(ts: TS[int]) -> TS[int]:
        ticks = _on_another_thread(
            lambda: evaluate_graph(inner, hg.GraphConfiguration()))
        return ticks[0][1]

    @graph
    def outer(ts: TS[int]) -> TS[int]:
        return start(ts)

    assert eval_node(outer, [1]) == [42]
