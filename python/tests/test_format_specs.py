"""format_, print_, log_ and assert_ take Python's format specs (hgraph#2291).

Expected texts come from ``str.format`` itself, which is what released hgraph
0.5.41 calls. tests/cpp/test_format_string.cpp is the native twin.
"""

import datetime
import logging

import pytest

import hgraph as hg
from hgraph.test import eval_node

FLOAT_SPECS = [
    "", ".2f", ">8.3f", "<8.1f", "^9.1f", "*^9.1f", "+.1f", " .1f", "08.2f", ".0f", "#.0f", ",.2f", "_.2f",
    "010,", "e", ".0e", "#.0e", ".3E", "g", ".3g", "#.3g", ".10G", ".3", ".4", ".0", "#", ",", ">20", "%",
    ".1%", ",.3%", "z.1f", "F", "=+10.1f", "x=10", "é>12.1f", ".30f",
]
INT_SPECS = [
    "", "d", "5", "<5", "^5", "05d", "+d", " d", ",", "_", "010,", "09,", "08,", "x", "#x", "X", "#X", "o", "#o",
    "b", "#b", "_b", "#_x", "#012_x", ".2f", "e", "g", ".1%", "z.1f", "*=8d", "<05", "0=10,", ",.1f",
]
STR_SPECS = ["", "s", "5", ">5", "^6", "*^7", ".2", "5.1", "05", "é^7", ".0"]
FLOATS = [0.0, -0.0, 1.0, -1.5, 1.23456, 0.0001, 0.00001, 123456.789, 1e15, 1e16, 1e22, 2.5, -0.001,
          5e-324, 1.7976931348623157e308, float("inf"), float("-inf"), float("nan")]
INTS = [0, 1, -1, 42, 1234, 12345, 1234567, -98765432, 2**63 - 1, -(2**63)]
STRS = ["", "a", "abc", "naïve", "日本語テキスト"]
DATE_SPECS = ["%Y-%m-%d", "%d/%m/%y", "%a %A %b %B", "%j %U %W %u %w", "%G-%V", "%c", "%x %X", "%C %D %e %F",
              "%H:%M:%S.%f", "%I %p %R %T", "[%z%Z]", "100%%", "text"]
DATES = [datetime.date(2024, 1, 1), datetime.date(2023, 12, 31), datetime.date(2021, 1, 3), datetime.date(2020, 2, 29)]
DATETIMES = [datetime.datetime(2024, 1, 1), datetime.datetime(2024, 12, 30, 12, 5, 6, 789),
             datetime.datetime(1999, 7, 4, 23, 59, 59, 999999)]
TIMES = [datetime.time(0, 0), datetime.time(13, 2, 3, 40)]


@pytest.mark.parametrize("tp, values, specs", [
    (float, FLOATS, FLOAT_SPECS),
    (int, INTS, INT_SPECS),
    (bool, [True, False], INT_SPECS),
    (str, STRS, STR_SPECS),
    (datetime.date, DATES, DATE_SPECS),
    (datetime.datetime, DATETIMES, DATE_SPECS),
    (datetime.time, TIMES, DATE_SPECS),
], ids=["float", "int", "bool", "str", "date", "datetime", "time"])
def test_every_supported_spec_is_pythons(tp, values, specs):
    fmt = "\n".join("{0:%s}" % spec for spec in specs)

    @hg.graph
    def g(ts: hg.TS[tp]) -> hg.TS[str]:
        return hg.format_(fmt, ts)

    actual = eval_node(g, values)
    for value, text in zip(values, actual, strict=True):
        expected = fmt.format(value)
        assert dict(zip(specs, text.split("\n"), strict=True)) == dict(zip(specs, expected.split("\n"), strict=True)), value


@pytest.mark.parametrize("value, field", [
    ("a", "{:.2f}"), ("a", "{:+}"), ("a", "{:=5}"), ("a", "{:,}"), ("a", "{:#}"), ("a", "{:z}"),
    (1, "{:s}"), (1, "{:.2}"), (1, "{:,x}"), (1, "{:_c}"), (1, "{:+c}"), (1, "{:zd}"), (1, "{:,,}"), (1, "{:.d}"),
    (1.5, "{:d}"), (1.5, "{:x}"), (1.5, "{:s}"), (1.5, "{:.f}"),
    (datetime.timedelta(1), "{:>5}"), (b"a", "{:>5}"), ((1, 2), "{:>5}"),
    (1, "{0} {}"), (1, "{} {0}"), (1, "{"), (1, "}"), (1, "{x}"), (1, "{1}"), (1, "{!x}"),
])
def test_what_python_refuses_is_refused_at_wiring(value, field):
    with pytest.raises(Exception):
        field.format(value)

    tp = tuple[int, ...] if isinstance(value, tuple) else type(value)

    @hg.graph
    def g(ts: hg.TS[tp]) -> hg.TS[str]:
        return hg.format_(field, ts)

    # The input never ticks, so only wiring can refuse the format.
    with pytest.raises(Exception, match="format string"):
        eval_node(g, [None])


def test_fields_conversions_and_braces():
    @hg.graph
    def g(a: hg.TS[str], b: hg.TS[float]) -> hg.TS[str]:
        return hg.format_("{1:.1f}{0} {{x}} {0!r:>5} {0!s} {c:.0f} {c!a}", a, b, c=b)

    expected = "{1:.1f}{0} {{x}} {0!r:>5} {0!s} {c:.0f} {c!a}".format("é", 2.5, c=2.5)
    assert eval_node(g, ["é"], [2.5]) == [expected]


def test_documented_examples(capsys, caplog):
    @hg.graph
    def fmt(symbol: hg.TS[str], price: hg.TS[float]) -> hg.TS[str]:
        return hg.format_("{symbol}: {price:.2f}", symbol=symbol, price=price)

    @hg.graph
    def out(symbol: hg.TS[str], price: hg.TS[float]):
        hg.print_("{}: {:.2f}", symbol, price)
        hg.print_("{{x}} {}", price)
        hg.log_("price={:.2f}", price, level=logging.INFO)

    assert eval_node(fmt, ["A"], [1.23456]) == ["A: 1.23"]
    with caplog.at_level(logging.INFO, logger="hgraph"):
        eval_node(out, ["A"], [1.23456])
    assert {"A: 1.23", "{x} 1.23456"} <= set(capsys.readouterr().out.splitlines())
    assert any(record.getMessage().endswith("price=1.23") for record in caplog.records)


def test_assert_message_with_a_format_spec():
    @hg.graph
    def g(ok: hg.TS[bool], price: hg.TS[float]):
        hg.assert_(ok, "bad {:.2f}", price)

    with pytest.raises(hg.NodeException, match=r"bad 1\.23"):
        eval_node(g, [False], [1.23456])


@pytest.mark.parametrize("sink", ["print_", "log_", "assert_"])
def test_a_bad_constant_format_fails_at_wiring(sink):
    @hg.graph
    def g(ok: hg.TS[bool], name: hg.TS[str]):
        if sink == "assert_":
            hg.assert_(ok, "bad {:.2f}", name)
        else:
            getattr(hg, sink)("bad {:.2f}", name)

    with pytest.raises(Exception, match=r"\{:\.2f\}"):
        eval_node(g, [None], [None])


def test_a_missing_value_prints_none_when_not_strict():
    @hg.graph
    def g(a: hg.TS[int], b: hg.TS[float]) -> hg.TS[str]:
        return hg.format_("{} {:.2f}", a, b, __strict__=False)

    assert eval_node(g, [1, None], [None, 2.0]) == ["1 None", "1 2.00"]


@pytest.mark.parametrize("text", ["it's", 'a "b"', "tab\tline\n", "back\\slash", "é\u200b"])
def test_repr_and_ascii_of_text_are_pythons(text):
    @hg.graph
    def g(ts: hg.TS[str]) -> hg.TS[str]:
        return hg.format_("{0!r}|{0!a}|{0!r:>12}", ts)

    assert eval_node(g, [text]) == ["{0!r}|{0!a}|{0!r:>12}".format(text)]


def test_a_spec_on_an_object_applies_to_what_it_holds():
    @hg.graph
    def g(ts: hg.TS[object]) -> hg.TS[str]:
        return hg.format_("{:>8.2}", ts)

    assert eval_node(g, [1.234, "abc"]) == ["{:>8.2}".format(1.234), "{:>8.2}".format("abc")]


def test_a_constant_argument_takes_a_spec():
    @hg.graph
    def g(ts: hg.TS[int]) -> hg.TS[str]:
        return hg.format_("{:.1f} {:03d}", 1.25, ts)

    assert eval_node(g, [7]) == ["1.2 007"]


def test_specs_inside_a_nested_graph():
    @hg.graph
    def item(ts: hg.TS[float]) -> hg.TS[str]:
        return hg.format_("{:.1f}", ts)

    @hg.graph
    def g(tsd: hg.TSD[str, hg.TS[float]]) -> hg.TSD[str, hg.TS[str]]:
        return hg.map_(item, tsd)

    assert eval_node(g, [{"a": 1.26, "b": 2.0}]) == [{"a": "1.3", "b": "2.0"}]


@pytest.mark.parametrize("sink", ["format_", "print_", "log_"])
def test_a_bad_format_that_ticks_names_its_field(sink):
    @hg.graph
    def g(fmt: hg.TS[str], name: hg.TS[str]):
        out = getattr(hg, sink)(fmt, name)
        if sink == "format_":
            hg.null_sink(out)

    with pytest.raises(hg.NodeException, match=r"\{:\.2f\}"):
        eval_node(g, ["{:.2f}"], ["a"])


def test_print_with_no_arguments_writes_the_text_as_it_is(capsys):
    @hg.graph
    def g(ts: hg.TS[bool]):
        hg.print_("{{x}} {:.2f} {")

    eval_node(g, [True])
    assert "{{x}} {:.2f} {" in capsys.readouterr().out.splitlines()


def test_assert_with_no_arguments_raises_the_text_as_it_is():
    @hg.graph
    def g(ok: hg.TS[bool]):
        hg.assert_(ok, "bad {:.2f} {{x}}")

    with pytest.raises(hg.NodeException, match=r"bad \{:\.2f\} \{\{x\}\}"):
        eval_node(g, [False])
