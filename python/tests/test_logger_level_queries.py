"""The two read-only level queries on the LOGGER facade.

``if logger.isEnabledFor(DEBUG):`` around an expensive message is the standard
guard, and it raised ``AttributeError`` inside a node until issue #810 item 3.4
was settled. ``getEffectiveLevel`` answers on the same scale.

Deliberately still absent: ``setLevel``, because a node reconfiguring the run's
logging is not something to enable from inside the graph; and the deprecated
``warn``/``fatal`` aliases.
"""
import logging

import pytest

import hgraph as hg
from hgraph import LOGGER, TS, graph, sink_node
from hgraph.test import eval_node


@pytest.fixture
def hgraph_logger_restored():
    """Restore the process-wide ``hgraph`` logger around a test."""
    logger = logging.getLogger("hgraph")
    handlers = list(logger.handlers)
    level = logger.level
    yield logger
    logger.handlers = handlers
    logger.setLevel(level)


@sink_node
def _record_level_queries(ts: TS[int], logger: LOGGER = None):
    logger.info("debug=%s info=%s critical=%s effective=%s",
                logger.isEnabledFor(logging.DEBUG),
                logger.isEnabledFor(logging.INFO),
                logger.isEnabledFor(logging.CRITICAL),
                logger.getEffectiveLevel())


def test_is_enabled_for_answers_against_the_run_logger(caplog):
    @graph
    def g(ts: TS[int]) -> None:
        _record_level_queries(ts)

    with caplog.at_level(logging.INFO, logger="hgraph"):
        eval_node(g, [1])

    messages = [r.getMessage() for r in caplog.records if "effective=" in r.getMessage()]
    assert messages, "the guard query produced no record"
    # The query answers against the DESTINATION logger, which caplog has put at
    # INFO -- so DEBUG reports disabled, and that is the point: a record the
    # destination would discard must not be reported as wanted.
    assert "debug=False" in messages[0]
    assert "info=True" in messages[0]
    assert "critical=True" in messages[0]
    assert "effective=20" in messages[0]


def test_get_effective_level_uses_the_python_scale():
    """The value must be comparable with logging.DEBUG and friends."""
    seen = []

    @sink_node
    def capture(ts: TS[int], logger: LOGGER = None):
        seen.append(logger.getEffectiveLevel())

    @graph
    def g(ts: TS[int]) -> None:
        capture(ts)

    eval_node(g, [1])
    assert seen, "no level was captured"
    assert seen[0] in (
        logging.NOTSET, logging.DEBUG, logging.INFO,
        logging.WARNING, logging.ERROR, logging.CRITICAL, 60,
    ), f"{seen[0]} is not a standard Python logging level"


def test_exception_declares_exc_info():
    """``exc_info`` was honoured but absorbed into ``**kwargs``, so it was
    invisible to help(), IDEs and the surface audit (#810 item 3.4).

    It stays an object rather than a bool because logging accepts the
    ``(type, value, tb)`` tuple and an exception instance beside ``True``.

    Read through the audit's own ``_documented_signature`` -- ``inspect``
    cannot introspect a nanobind method, so the audit parses the declaration
    line out of ``__doc__``. Asserting on the same source is what makes this
    test track the finding rather than approximate it.
    """
    from tools.parity.surface import _documented_signature

    parameters = _documented_signature(LOGGER.exception)
    assert parameters is not None, "exception's doc line did not parse"
    exc_info = next(p for p in parameters if p["name"] == "exc_info")
    assert exc_info["kind"] == "KEYWORD_ONLY"
    assert exc_info["default"] == "True"


@sink_node
def _log_caught_exception(ts: TS[int], exc_info: bool, logger: LOGGER = None):
    try:
        raise ValueError("boom")
    except ValueError:
        logger.exception("caught", exc_info=exc_info)


@pytest.mark.parametrize("exc_info, traceback_expected", [(True, True), (False, False)])
def test_exception_honours_exc_info(caplog, exc_info, traceback_expected):
    """Declaring the parameter must not change what it does."""

    @graph
    def g(ts: TS[int]):
        _log_caught_exception(ts, exc_info)

    with caplog.at_level(logging.ERROR, logger="hgraph"):
        eval_node(g, [1])

    text = caplog.text
    assert "caught" in text
    assert ("ValueError: boom" in text) is traceback_expected


def test_setlevel_and_deprecated_aliases_stay_absent():
    """Pinned so a later 'completeness' change has to argue with a test.

    ``warn`` and ``fatal`` are deprecated in Python's own logging, and
    ``setLevel`` would let a node reconfigure the run it is part of.
    """
    for name in ("warn", "fatal", "setLevel"):
        assert not hasattr(LOGGER, name), f"LOGGER unexpectedly exposes {name}"
    for name in ("debug", "info", "warning", "error", "critical", "exception",
                 "log", "isEnabledFor", "getEffectiveLevel"):
        assert hasattr(LOGGER, name), f"LOGGER is missing {name}"


def test_is_enabled_for_respects_a_higher_destination_level(hgraph_logger_restored):
    """The guard must ask the DESTINATION, not the run logger.

    A run started at NOTSET puts the native logger at trace, so a query
    answered from it reports everything enabled. But the records go to a
    ``logging.Logger``, and if the application configured WARNING there the
    record is discarded — so the guard would wave through exactly the expensive
    message it exists to prevent (issue #810 item 3.4, second review).
    """
    seen = []

    @sink_node
    def capture(ts: TS[int], logger: LOGGER = None):
        seen.append((logger.isEnabledFor(logging.DEBUG),
                     logger.isEnabledFor(logging.ERROR),
                     logger.getEffectiveLevel()))

    @graph
    def g(ts: TS[int]) -> None:
        capture(ts)

    # The destination is the "hgraph" logger: make_python_run_logger resolves
    # it when the run supplies none, which is what eval_node does.
    hgraph_logger_restored.setLevel(logging.WARNING)
    eval_node(g, [1])

    assert seen, "no query was captured"
    debug_enabled, error_enabled, effective = seen[0]
    assert not debug_enabled, "DEBUG is discarded by the destination and must report disabled"
    assert error_enabled, "ERROR clears WARNING and must report enabled"
    assert effective == logging.WARNING


def test_the_default_logger_is_made_again_after_each_reset():
    """On macOS the second one failed: "logger with name 'hgraph' already exists"."""
    import _hgraph
    import pyarrow as pa

    @hg.graph
    def add_one(value: hg.TS[int]) -> hg.TS[int]:
        return value + 1

    frame = pa.table({"date": [hg.MIN_ST], "value": [1]})
    for _ in range(3):
        _hgraph.reset_logger()
        # A lowered graph logs to the default logger, not to one of Python.
        assert hg.lower(add_one)(frame)["value"].to_pylist() == [2]
