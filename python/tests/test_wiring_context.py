import threading

import pytest

from hgraph import TS, compute_node, const
from hgraph.test import use_wiring, wiring_context
from hgraph._wiring._core import _wiring_lock, _wiring_stack


def test_wiring_context_builds_without_executing():
    calls = []

    @compute_node
    def record_call(ts: TS[int]) -> TS[int]:
        calls.append(ts.value)
        return ts.value

    with wiring_context():
        record_call(const(1))

    assert calls == []


def _another_thread_may_wire():
    outcome = []

    def probe():
        free = _wiring_lock.acquire(blocking=False)
        if free:
            _wiring_lock.release()
        outcome.append(free)

    thread = threading.Thread(target=probe)
    thread.start()
    thread.join()
    return outcome[0]


@pytest.mark.parametrize(
    "context", [wiring_context, lambda: use_wiring(object())],
    ids=["wiring_context", "use_wiring"])
def test_wiring_context_excludes_wiring_on_other_threads(context):
    # The stack is process-wide: a node wired by another thread meanwhile
    # would land in this context's wiring, which never runs (#2421).
    with context():
        assert not _another_thread_may_wire()
    assert _another_thread_may_wire()

    with pytest.raises(ValueError, match="while wiring"):
        with context():
            raise ValueError("while wiring")
    assert _another_thread_may_wire()
    assert not _wiring_stack
