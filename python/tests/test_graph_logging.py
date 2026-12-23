"""``log_`` must actually produce output.

The operator exists to emit, and a ``logging.Logger`` with no handler emits
nothing below WARNING, so a missing handler makes it a silent no-op rather than
a failure. Released hgraph attaches a stdout handler from its own
``GraphConfiguration`` default, which is what these tests pin.
"""
import gc
import logging
import sys
import weakref

import pytest
from frozendict import frozendict

import hgraph as hg
from hgraph.test import eval_node

from hgraph._wiring._runner import _default_graph_logger


@pytest.fixture
def hgraph_logger_restored():
    """Restore the process-wide ``hgraph`` logger around a test."""
    logger = logging.getLogger("hgraph")
    handlers = list(logger.handlers)
    level = logger.level
    yield logger
    logger.handlers = handlers
    logger.setLevel(level)


@pytest.fixture
def root_logger_restored():
    """Restore the root logger's handlers around a test."""
    root = logging.getLogger()
    handlers = list(root.handlers)
    yield root
    root.handlers = handlers


def test_default_logger_gains_a_stdout_handler(hgraph_logger_restored, root_logger_restored):
    logger = hgraph_logger_restored
    logger.handlers = []
    logger.setLevel(logging.NOTSET)
    root_logger_restored.handlers = []

    resolved = _default_graph_logger()

    assert resolved is logger
    assert [h for h in logger.handlers
            if isinstance(h, logging.StreamHandler) and h.stream is sys.stdout]
    # A bare logger inherits the root's WARNING and would drop log_'s INFO.
    assert logger.level == logging.DEBUG


def test_default_logger_defers_to_a_handler_on_the_root(
    hgraph_logger_restored, root_logger_restored
):
    """An application that configured logging through the root already has a
    destination for these records.

    Adding one here would emit every record twice, once to stdout and once to
    the application's own handler, and leak graph records into a destination it
    did not choose for them. This is stricter than released hgraph, which tests
    ``logger.handlers`` and would duplicate.
    """
    logger = hgraph_logger_restored
    logger.handlers = []
    logger.setLevel(logging.CRITICAL)
    root_logger_restored.handlers = [logging.NullHandler()]

    _default_graph_logger()

    assert logger.handlers == []
    # Its level is the application's choice too.
    assert logger.level == logging.CRITICAL


def test_default_logger_does_not_displace_an_existing_handler(hgraph_logger_restored):
    logger = hgraph_logger_restored
    existing = logging.NullHandler()
    logger.handlers = [existing]
    logger.setLevel(logging.CRITICAL)

    _default_graph_logger()

    # An application that configured its own logging keeps it, level included.
    assert logger.handlers == [existing]
    assert logger.level == logging.CRITICAL


def test_log_emits_a_record_per_tick(caplog):
    @hg.graph
    def g(ts: hg.TS[int]) -> None:
        hg.log_("v={}", ts)

    with caplog.at_level(logging.INFO, logger="hgraph"):
        eval_node(g, [1, 2, 3])

    messages = [r.getMessage() for r in caplog.records if r.name.startswith("hgraph")]
    assert [m for m in messages if m.endswith("v=1")]
    assert [m for m in messages if m.endswith("v=2")]
    assert [m for m in messages if m.endswith("v=3")]


def test_log_record_carries_the_engine_time(caplog):
    # Released hgraph logs "[%s] %s" % (last_modified_time, value): the tick a
    # record belongs to is part of the record, not of the handler's format.
    @hg.graph
    def g(ts: hg.TS[int]) -> None:
        hg.log_("v={}", ts)

    with caplog.at_level(logging.INFO, logger="hgraph"):
        eval_node(g, [1])

    messages = [r.getMessage() for r in caplog.records if r.getMessage().endswith("v=1")]
    assert messages, "log_ produced no record"
    assert messages[0].startswith("[1970-01-01 00:00:00.000001] ")


def test_log_respects_its_level(caplog):
    @hg.graph
    def g(ts: hg.TS[int]) -> None:
        hg.log_("quiet={}", ts, level=logging.DEBUG)

    with caplog.at_level(logging.INFO, logger="hgraph"):
        eval_node(g, [1])

    assert not [r for r in caplog.records if "quiet" in r.getMessage()]


@pytest.mark.parametrize(
    "message, value, expected",
    [
        ("Value: %s", (1, 2), "Value: (1, 2)"),
        ("Value: %s", (1,), "Value: (1,)"),
        ("Value: %s", (), "Value: ()"),
        ("Value: %s", [1, 2], "Value: [1, 2]"),
        ("Value: %s", "ab", "Value: ab"),
        ("Value: %s", {}, "Value: {}"),
        ("Value: %s", {"a": 1}, "Value: {'a': 1}"),
        ("Value: %(name)s", {"name": 7}, "Value: 7"),
        ("Value: %(name)s", frozendict(name=7), "Value: 7"),
    ],
)
def test_injected_logger_formats_one_argument_as_logging_does(caplog, message, value, expected):
    record = logging.LogRecord("hgraph", logging.INFO, "", 0, message, (value,), None)
    assert record.getMessage() == expected

    @hg.compute_node
    def f(ts: hg.TS[int], logger: hg.LOGGER = None) -> hg.TS[bool]:
        logger.info(message, value)
        return True

    with caplog.at_level(logging.INFO, logger="hgraph"):
        assert eval_node(f, [1]) == [True]

    assert [r for r in caplog.records if r.getMessage().endswith(expected)]


def test_injected_logger_formats_a_ticked_tuple(caplog):
    @hg.compute_node
    def f(ts: hg.TS[tuple[int, ...]], logger: hg.LOGGER = None) -> hg.TS[bool]:
        logger.info("Value: %s", ts.value)
        return True

    with caplog.at_level(logging.INFO, logger="hgraph"):
        assert eval_node(f, [(1, 2)]) == [True]

    assert [r for r in caplog.records if r.getMessage().endswith("Value: (1, 2)")]


def _log_then_return(message, *args):
    @hg.compute_node
    def noisy(ts: hg.TS[int], logger: hg.LOGGER = None) -> hg.TS[int]:
        logger.info(message, *args)
        logger.info("after %s", ts.value)
        return ts.value

    return eval_node(noisy, [1, 2])


class _NoText:
    def __str__(self):
        raise ValueError("no text")


@pytest.mark.parametrize(
    "message, args, error",
    [
        ("plain", (5,), "TypeError: not all arguments converted"),
        ("plain", ([1, 2],), "TypeError: not all arguments converted"),
        ("plain", ({},), "TypeError: not all arguments converted"),
        ("%s and %s", (1,), "TypeError: not enough arguments"),
        ("%d", ("x",), "TypeError: %d format"),
        ("%(name)s", ({"other": 1},), "KeyError: 'name'"),
        ("%s", (_NoText(),), "ValueError: no text"),
    ],
)
def test_a_log_call_that_does_not_fit_is_reported_and_the_run_goes_on(caplog, capsys, message, args, error):
    # As logging does: the error goes to stderr and the record is dropped (#2469).
    with caplog.at_level(logging.INFO, logger="hgraph"):
        assert _log_then_return(message, *args) == [1, 2]

    report = capsys.readouterr().err
    assert report.count("--- Logging error ---") == 2
    assert report.count(error) == 2
    assert report.count(f"Message: {message!r}") == 2
    assert "in noisy" in report

    # Of the four calls only the two good ones leave a record.
    logged = [r.getMessage() for r in caplog.records if "noisy" in r.name]
    assert len(logged) == 2
    assert logged[0].endswith("after 1") and logged[1].endswith("after 2")


def test_a_bad_log_call_is_silent_when_logging_errors_are_off(caplog, capsys, monkeypatch):
    monkeypatch.setattr(logging, "raiseExceptions", False)
    with caplog.at_level(logging.INFO, logger="hgraph"):
        assert _log_then_return("plain", 5) == [1, 2]
    assert "Logging error" not in capsys.readouterr().err


def test_a_bad_log_call_below_the_destination_level_is_not_reported(caplog, capsys):
    with caplog.at_level(logging.WARNING, logger="hgraph"):
        assert _log_then_return("plain", 5) == [1, 2]
    assert "Logging error" not in capsys.readouterr().err


def test_a_recursion_error_in_a_log_argument_still_fails_the_run(caplog):
    class Deep:
        def __str__(self):
            raise RecursionError("deep")

    with caplog.at_level(logging.INFO, logger="hgraph"), pytest.raises(Exception, match="deep"):
        _log_then_return("%s", Deep())


class _TextOnTheSecondCall:
    def __init__(self):
        self.calls = 0

    def __str__(self):
        self.calls += 1
        if self.calls == 1:
            raise ValueError("first call")
        return "ok"

    def __repr__(self):
        return "operand"


@pytest.mark.parametrize("raise_exceptions", [True, False])
def test_a_bad_log_argument_is_formatted_once(caplog, capsys, monkeypatch, raise_exceptions):
    """The report repeats the first error, not the formatting (#2502)."""
    monkeypatch.setattr(logging, "raiseExceptions", raise_exceptions)
    operand = _TextOnTheSecondCall()

    @hg.compute_node
    def noisy(ts: hg.TS[int], logger: hg.LOGGER = None) -> hg.TS[int]:
        logger.info("%s", operand)
        return ts.value

    with caplog.at_level(logging.INFO, logger="hgraph"):
        assert eval_node(noisy, [1]) == [1]

    assert operand.calls == 1
    report = capsys.readouterr().err
    assert report.count("ValueError: first call") == int(raise_exceptions)
    assert "ok" not in report.split()


def test_a_reported_log_error_is_not_kept(capsys):
    class Failing:
        def __str__(self):
            raise ValueError("no text")

    operand = Failing()
    kept = weakref.ref(operand)

    @hg.compute_node
    def noisy(ts: hg.TS[int], logger: hg.LOGGER = None) -> hg.TS[int]:
        nonlocal operand
        logger.error("%s", operand)
        operand = None
        return ts.value

    assert eval_node(noisy, [1]) == [1]
    assert "ValueError: no text" in capsys.readouterr().err
    gc.collect()
    assert kept() is None
