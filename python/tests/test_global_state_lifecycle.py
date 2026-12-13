"""The GlobalState thread-local lives only inside its scope.

It is a compatibility surface. Nothing may install it lazily: an accessor that
did made its own side effect the lifecycle, so the state outlived every wiring
that used it and was still there at interpreter exit, where its native handles
were destroyed against freed metadata (issue #505).
"""
import pytest

import hgraph as hg
from hgraph import TS, pass_through
from hgraph._wiring import _state
from hgraph.test import eval_node


def _thread_local_has_state():
    return getattr(_state._global_state_local, "state", None) is not None


def test_instance_raises_without_a_scope():
    assert not _thread_local_has_state()
    with pytest.raises(RuntimeError, match="no active GlobalState"):
        hg.GlobalState.instance()


def test_the_error_points_at_the_injectable():
    with pytest.raises(RuntimeError) as info:
        hg.GlobalState.instance()
    message = str(info.value)
    assert "injectable" in message
    assert "GlobalState = None" in message


def test_wiring_does_not_leave_the_thread_local_behind():
    assert not _thread_local_has_state()
    assert eval_node(pass_through, [1], resolution_dict={"ts": TS[int]}) == [1]
    assert not _thread_local_has_state(), (
        "the runner's scope guard must remove the state it opened"
    )


def test_a_caller_scope_survives_the_run_and_is_removed_at_exit():
    assert not _thread_local_has_state()
    with hg.GlobalState() as state:
        state["marker"] = 1
        assert eval_node(pass_through, [1], resolution_dict={"ts": TS[int]}) == [1]
        # The runner defers to the caller's scope rather than opening its own,
        # so values written before the run are still readable after it.
        assert hg.GlobalState.instance()["marker"] == 1
    assert not _thread_local_has_state()


def test_a_failed_wiring_still_removes_the_scope():
    assert not _thread_local_has_state()

    @hg.graph
    def broken(ts: TS[int]) -> TS[int]:
        raise ValueError("boom")

    with pytest.raises(Exception):
        eval_node(broken, [1])
    assert not _thread_local_has_state(), (
        "the guard must close on the error path too"
    )


def test_a_failed_runner_setup_still_removes_the_scope():
    """The guard opens before the run's own try, so setup must be guarded too.

    ``graph_logger.setLevel`` rejects a bad level, and that happens after the
    scope is entered. Leaking it there would hand the next run a contaminated
    state -- the very thing this change removes.
    """
    import logging
    from hgraph._wiring._runner import GraphConfiguration, evaluate_graph
    from hgraph._wiring._state import (
        _GRAPH_LOGGER_FORMATTER_KEY,
        _GRAPH_LOGGER_KEY,
    )

    @hg.graph
    def g(ts: TS[int]) -> TS[int]:
        return ts

    assert not _thread_local_has_state()
    with pytest.raises(Exception):
        evaluate_graph(g, GraphConfiguration(default_log_level=object()), [1])
    assert not _thread_local_has_state(), (
        "a failure during runner setup must still close the scope"
    )

    # hgraph#2046: inside a caller-owned GlobalState, a failed logger setup
    # must restore both logger and formatter entries and preserve whether each
    # key was originally present.
    existing_logger = logging.getLogger("hgraph.test.existing_logger")
    run_logger = logging.getLogger("hgraph.test.failed_setup_logger")
    existing_formatter = lambda level, msg, *args: msg
    run_formatter = lambda level, msg, *args: f"run:{msg}"

    # Pre-existing logger and formatter: preserved whether the failing config
    # omits logger_formatter (popping the key) or supplies one (overwriting it).
    with hg.GlobalState() as state:
        state[_GRAPH_LOGGER_KEY] = existing_logger
        state[_GRAPH_LOGGER_FORMATTER_KEY] = existing_formatter
        for formatter in (None, run_formatter):
            with pytest.raises(TypeError):
                evaluate_graph(
                    g,
                    GraphConfiguration(
                        graph_logger=run_logger,
                        default_log_level=object(),
                        logger_formatter=formatter,
                    ),
                    [1],
                )
            assert hg.GlobalState.instance() is state
            assert _GRAPH_LOGGER_KEY in state
            assert state[_GRAPH_LOGGER_KEY] is existing_logger
            assert _GRAPH_LOGGER_FORMATTER_KEY in state
            assert state[_GRAPH_LOGGER_FORMATTER_KEY] is existing_formatter
    assert not _thread_local_has_state()

    # Absent entries stay absent after setup failure, whether or not the
    # failing config supplied a formatter.
    with hg.GlobalState() as state:
        for formatter in (None, run_formatter):
            with pytest.raises(TypeError):
                evaluate_graph(
                    g,
                    GraphConfiguration(
                        graph_logger=run_logger,
                        default_log_level=object(),
                        logger_formatter=formatter,
                    ),
                    [1],
                )
            assert hg.GlobalState.instance() is state
            assert _GRAPH_LOGGER_KEY not in state
            assert _GRAPH_LOGGER_FORMATTER_KEY not in state
    assert not _thread_local_has_state()

    # Mixed presence: only logger pre-existing, formatter absent.
    with hg.GlobalState() as state:
        state[_GRAPH_LOGGER_KEY] = existing_logger
        with pytest.raises(TypeError):
            evaluate_graph(
                g,
                GraphConfiguration(
                    graph_logger=run_logger,
                    default_log_level=object(),
                    logger_formatter=run_formatter,
                ),
                [1],
            )
        assert _GRAPH_LOGGER_KEY in state
        assert state[_GRAPH_LOGGER_KEY] is existing_logger
        assert _GRAPH_LOGGER_FORMATTER_KEY not in state
    assert not _thread_local_has_state()

    # Mixed presence: logger absent, only formatter pre-existing.
    with hg.GlobalState() as state:
        state[_GRAPH_LOGGER_FORMATTER_KEY] = existing_formatter
        with pytest.raises(TypeError):
            evaluate_graph(
                g,
                GraphConfiguration(
                    graph_logger=run_logger,
                    default_log_level=object(),
                    logger_formatter=None,
                ),
                [1],
            )
        assert _GRAPH_LOGGER_KEY not in state
        assert _GRAPH_LOGGER_FORMATTER_KEY in state
        assert state[_GRAPH_LOGGER_FORMATTER_KEY] is existing_formatter
    assert not _thread_local_has_state()
