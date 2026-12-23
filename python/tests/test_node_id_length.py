"""The suite's own collection refuses test node IDs that Windows cannot run."""

from pathlib import Path

import pytest

pytest_plugins = ["pytester"]


@pytest.fixture
def collect(pytester):
    pytester.makeconftest(
        Path(__file__).with_name("conftest.py").read_text(encoding="utf-8"))
    pytester.makepyfile("""
        import pytest

        @pytest.mark.parametrize("value", ["x" * 1000])
        def test_long(value):
            pass
    """)
    return lambda *args: pytester.runpytest_inprocess("--collect-only", "-q", *args)


@pytest.mark.parametrize("selection", [(), ("-k", "nothing")], ids=["all", "deselected"])
def test_a_long_node_id_fails_collection(collect, selection):
    result = collect(*selection)
    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(
        ["*longer than 1000 characters (pytest ini option max_node_id_length)*"])


def test_the_limit_is_an_ini_option(collect):
    assert collect("-o", "max_node_id_length=2000").ret == pytest.ExitCode.OK


@pytest.mark.parametrize("value", ["0", "many"])
def test_a_limit_that_is_not_a_positive_integer_is_refused(collect, value):
    result = collect("-o", f"max_node_id_length={value}")
    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(["*max_node_id_length must be a positive integer*"])
