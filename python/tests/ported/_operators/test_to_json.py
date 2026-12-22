from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from enum import Enum
import inspect
from typing import Any, Mapping, Optional, Set

import pytest
import json
from frozendict import frozendict as fd

from hgraph import (
    TIME_SERIES_TYPE,
    TimeSeriesSchema,
    TS,
    to_json,
    CompoundScalar,
    from_json,
    Size,
    TSL,
    TSB,
    TSS,
    TSD,
    Removed,
    REMOVE,
    WiringError,
    to_json_builder,
    from_json_builder,
    graph,
    register_json_datetime_format,
)
from hgraph.test import eval_node



class ExpEnum(Enum):
    E1 = 1
    E2 = 2


@dataclass
class MyCS(CompoundScalar):
    p1: str
    p2: date


@dataclass
class MyComplexCS(CompoundScalar):
    c1: tuple[MyCS, ...]


@dataclass
class MyNullableMappingCS(CompoundScalar):
    data: Mapping[str, str] = None


@pytest.mark.parametrize(
    ["tp", "value", "expected"],
    [
        [TS[int], 1, "1"],
        [TS[float], 1.0, "1.0"],
        [TS[date], date(2024, 6, 13), '"2024-06-13"'],
        # deviation: RFC 0002 version-2 writers use canonical UTC/signed-us
        # text. The schema-directed reader retains upstream version-1 support.
        [TS[datetime], datetime(2024, 6, 13, 10, 15, 30, 42), '"2024-06-13T10:15:30.000042Z"'],
        [TS[time], time(10, 15, 30, 42), '"10:15:30.000042"'],
        [TS[timedelta], timedelta(10, 15, microseconds=42), '"864015000042us"'],
        [TS[ExpEnum], ExpEnum.E1, '"E1"'],
        [TS[MyCS], MyCS(p1="a", p2=date(2024, 6, 13)), '{"p1": "a", "p2": "2024-06-13"}'],
        [
            TS[MyComplexCS],
            MyComplexCS(c1=(MyCS(p1="a", p2=date(2024, 6, 13)),)),
            '{"c1": [{"p1": "a", "p2": "2024-06-13"}]}',
        ],
        [TS[Mapping[int, int]], {1: 1, 2: 2}, '{"1": 1, "2": 2}'],
        [TS[Mapping[str, int]], fd(p1=1, p2=2), '{"p1": 1, "p2": 2}'],
        [TS[tuple[str, ...]], ("1", "2"), '["1", "2"]'],
        [
            TS[Set[str]],
            {
                "1",
            },
            '["1"]',
        ],  # Can't have more than one as the hash is not stable
        [TSL[TS[int], Size[2]], {0: 1, 1: 2}, "[1, 2]"],
        [TSB[MyCS], {"p1": "a", "p2": date(2024, 6, 13)}, '{"p1": "a", "p2": "2024-06-13"}'],
        [TSS[int], {1, 2}, "[1, 2]"],
        [TSD[int, TS[str]], {1: "a", 2: "b"}, '{"1": "a", "2": "b"}'],
        [
            TSD[int, TSL[TS[str], Size[2]]],
            {1: {0: "a", 1: "b"}, 2: {0: "b", 1: "c"}},
            '{"1": ["a", "b"], "2": ["b", "c"]}',
        ],
    ],
)
def test_to_json(tp: TIME_SERIES_TYPE, value: Any, expected: str):
    out = eval_node(to_json[tp], [value])
    assert [json.loads(o) for o in out] == [json.loads(expected)]
    assert eval_node(from_json[tp], [expected]) == [value]


def test_from_json_accepts_legacy_temporal_version_1_text():
    assert eval_node(
        from_json[TS[datetime]],
        ['"2024-06-13 10:15:30.000042"'],
    ) == [datetime(2024, 6, 13, 10, 15, 30, 42)]
    assert eval_node(
        from_json[TS[timedelta]],
        ['"10:0:0:15.000042"', '"-1:23:59:59.999999"'],
    ) == [
        timedelta(days=10, seconds=15, microseconds=42),
        timedelta(microseconds=-1),
    ]


@pytest.mark.parametrize(
    ["text", "expected"],
    [
        ['"2024-06-13T10:15:30.000042"', datetime(2024, 6, 13, 10, 15, 30, 42)],
        ['"2024-06-13T10:15:30"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"2024-06-13T10:15"', datetime(2024, 6, 13, 10, 15)],
        ['"2024-06-13"', datetime(2024, 6, 13)],
        ['"2024-06-13T10:15:30.5"', datetime(2024, 6, 13, 10, 15, 30, 500000)],
        ['"20240613T101530"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"20240613101530"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"20240613101530123456"', datetime(2024, 6, 13, 10, 15, 30, 123456)],
        ['"2024-06-13 10:15:30.000042"', datetime(2024, 6, 13, 10, 15, 30, 42)],
        ['"2024-06-13T10:15:30Z"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"2024-06-13T11:15:30+01:00"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"2024-06-13T05:15:30-05:00"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"2024/06/13 10:15:30"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"13-Jun-2024 10:15:30"', datetime(2024, 6, 13, 10, 15, 30)],
        ['"13 Jun 2024"', datetime(2024, 6, 13)],
    ],
)
def test_from_json_accepts_many_datetime_formats(text: str, expected: datetime):
    assert eval_node(from_json[TS[datetime]], [text]) == [expected]


@pytest.mark.parametrize(
    ["text", "expected"],
    [
        ['"10:15:30.000042"', time(10, 15, 30, 42)],
        ['"10:15:30"', time(10, 15, 30)],
        ['"10:15"', time(10, 15)],
        ['"101530"', time(10, 15, 30)],
        ['"101530123456"', time(10, 15, 30, 123456)],
    ],
)
def test_from_json_accepts_many_time_formats(text: str, expected: time):
    assert eval_node(from_json[TS[time]], [text]) == [expected]


@pytest.mark.parametrize(
    ["text", "expected"],
    [
        ['"2024-06-13"', date(2024, 6, 13)],
        ['"20240613"', date(2024, 6, 13)],
        ['"2024/06/13"', date(2024, 6, 13)],
        ['"13-Jun-2024"', date(2024, 6, 13)],
        ['"2024-06-13T10:15:30"', date(2024, 6, 13)],
    ],
)
def test_from_json_accepts_many_date_formats(text: str, expected: date):
    assert eval_node(from_json[TS[date]], [text]) == [expected]


def test_from_json_rejects_an_unparseable_datetime():
    with pytest.raises(Exception, match="not a datetime"):
        eval_node(from_json[TS[datetime]], ['"not a datetime"'])


def test_register_json_datetime_format_accepts_a_producers_own_format():
    register_json_datetime_format("%d/%m/%Y %H:%M:%S")
    assert eval_node(
        from_json[TS[datetime]], ['"13/06/2024 10:15:30"'],
    ) == [datetime(2024, 6, 13, 10, 15, 30)]


def test_registered_json_datetime_format_translates_fraction_directives():
    register_json_datetime_format("%Y-%m-%d %H:%M:%S,%f")
    assert eval_node(
        from_json[TS[datetime]],
        ['"2024-06-13 10:15:30,123456"'],
    ) == [datetime(2024, 6, 13, 10, 15, 30, 123456)]


def test_register_json_time_format_accepts_a_producers_own_format():
    register_json_datetime_format("%I.%M.%S %p", time_only=True)
    assert eval_node(
        from_json[TS[time]],
        ['"10.15.30 PM"', '"12.00.00 AM"', '"12.00.00 PM"'],
    ) == [
        time(22, 15, 30),
        time(0, 0, 0),
        time(12, 0, 0),
    ]


def test_registered_json_datetime_format_resolves_a_meridiem():
    # std::time_get cannot read %p on its own, so the designator is resolved
    # before the parser sees the text. The answer must be the same whichever
    # standard library and named-zone backend the wheel was built against.
    register_json_datetime_format("%Y-%m-%d %I:%M:%S %p")
    assert eval_node(
        from_json[TS[datetime]],
        [
            '"2024-06-13 10:15:30 PM"',
            '"2024-06-13 12:15:30 AM"',
            '"2024-06-13 12:15:30 PM"',
        ],
    ) == [
        datetime(2024, 6, 13, 22, 15, 30),
        datetime(2024, 6, 13, 0, 15, 30),
        datetime(2024, 6, 13, 12, 15, 30),
    ]


def test_registered_json_time_format_reads_a_meridiem_as_wall_time():
    # A time of day carries no zone, so a parsed offset is reported but not
    # applied and the meridiem reads the hour exactly as written.
    register_json_datetime_format("%I:%M:%S %p %z", time_only=True)
    assert eval_node(
        from_json[TS[time]], ['"07:15:30 PM +0500"'],
    ) == [time(19, 15, 30)]


def test_registered_json_format_treats_a_doubled_percent_as_a_literal():
    register_json_datetime_format("%H:%M:%S %%p", time_only=True)
    assert eval_node(
        from_json[TS[time]], ['"10:15:30 %p"'],
    ) == [time(10, 15, 30)]


def test_registered_json_datetime_format_applies_a_meridiem_before_the_offset():
    register_json_datetime_format("%Y-%m-%d %I:%M:%S %p %z")
    assert eval_node(
        from_json[TS[datetime]], ['"2024-06-13 10:15:30 PM -0800"'],
    ) == [datetime(2024, 6, 14, 6, 15, 30)]


def test_registered_json_time_format_translates_fraction_directives():
    register_json_datetime_format("%H:%M:%S,%f", time_only=True)
    assert eval_node(
        from_json[TS[time]], ['"10:15:30,000042"'],
    ) == [time(10, 15, 30, 42)]


def test_to_json_omits_fractional_seconds_when_zero():
    # RFC 0002 keeps the canonical UTC suffix for an Instant while matching
    # Python's omission of a zero fractional component.
    assert eval_node(
        to_json[TS[datetime]], [datetime(2024, 6, 13, 10, 15, 30)],
    ) == ['"2024-06-13T10:15:30Z"']
    assert eval_node(to_json[TS[time]], [time(10, 15, 30)]) == [
        '"10:15:30"'
    ]


@pytest.mark.parametrize(
    ["tp", "value", "expected"],
    [
        [TSL[TS[int], Size[2]], [{0: 1, 1: 2}], ['{"removed": [], "modified": {"0": 1, "1": 2}}']],
        [TSB[MyCS], [{"p1": "a", "p2": date(2024, 6, 13)}], ['{"p1": "a", "p2": "2024-06-13"}']],
        [TSS[int], [{1, 2}, {Removed(2)}], ['{"added": [1, 2]}', '{"removed": [2]}']],
        [TSD[int, TS[str]], [{1: "a", 2: "b"}, {1: REMOVE}], ['{"1": "a", "2": "b"}', '{"1": null}']],
        [
            TSD[int, TSL[TS[str], Size[2]]],
            [{1: {0: "a", 1: "b"}, 2: {0: "b", 1: "c"}}, {1: {0: "aa"}}, {2: REMOVE}],
            ['{"1": {"removed": [], "modified": {"0": "a", "1": "b"}}, "2": {"removed": [], "modified": {"0": "b", "1": "c"}}}', '{"1": {"removed": [], "modified": {"0": "aa"}}}', '{"2": null}'],
        ],
    ],
)
def test_to_json_delta(tp: TIME_SERIES_TYPE, value: Any, expected: str):
    out = eval_node(to_json[tp], value, delta=True)
    assert [json.loads(o) for o in out] == [json.loads(e) for e in expected]
    assert eval_node(from_json[tp], expected) == value


def test_json_operators_expose_the_released_public_call_shapes():
    # ``_tp`` and from_json's ``delta`` belong to the 0.5 implementation
    # overloads, not to the public operator contracts. The public API is the
    # operator declaration in hgraph._operators._to_json.
    assert str(inspect.signature(to_json)) == "(ts, delta=False)"
    assert str(inspect.signature(from_json)) == "(ts)"

    assert eval_node(to_json[TS[int]], [1, 2], True) == ['1', '2']
    with pytest.raises(WiringError):
        eval_node(to_json[TS[int]], [1], _tp=TS[int])
    with pytest.raises(WiringError):
        eval_node(from_json[TS[int]], ['1'], delta=True)
    with pytest.raises(WiringError):
        eval_node(from_json[TS[int]], ['1'], _tp=TS[int])


def test_from_json_applies_a_bare_set_array_as_a_delta():
    # release/0.5 parity: a bare array ADDS, leaving absent members alone.
    # Treating it as a whole-set replace removed 1 and 2 on the second tick.
    assert eval_node(from_json[TSS[int]], ['[1, 2]', '[3]']) == [{1, 2}, {3}]
    # Removal stays available through the explicit delta form.
    assert eval_node(
        from_json[TSS[int]], ['[1, 2]', '{"removed": [2]}']
    ) == [{1, 2}, {Removed(2)}]


def test_from_json_treats_a_null_tsl_element_as_no_tick():
    # release/0.5 parity: null means "this element has no value this tick".
    # Parsing the array as one value rejected null against a typed element and
    # failed the whole call.
    assert eval_node(
        from_json[TSL[TS[int], Size[2]]], ['[1, 2]', '[null, 9]']
    ) == [{0: 1, 1: 2}, {1: 9}]


class JsonFields(TimeSeriesSchema):
    d: TSD[str, TS[int]]
    s: TSS[int]
    l: TSL[TS[int], Size[2]]
    n: TS[int]


class JsonOuter(TimeSeriesSchema):
    inner: TSB[JsonFields]
    by_key: TSD[str, TSB[JsonFields]]


class JsonOptionalField(TimeSeriesSchema):
    o: TS[Optional[int]]
    n: TS[int]


@pytest.mark.parametrize(
    ["first", "second", "expected"],
    [
        ['{"d": {"a": 1}}', '{"d": {"b": 2}}', {"d": fd({"b": 2})}],
        ['{"d": {"a": 1, "b": 2}}', '{"d": {"a": null}}', {"d": fd({"a": REMOVE})}],
        ['{"s": [1, 2]}', '{"s": [3]}', {"s": {3}}],
        ['{"s": [1, 2]}', '{"s": {"added": [3], "removed": [1]}}', {"s": {3, Removed(1)}}],
        ['{"l": [1, 2]}', '{"l": {"0": 5}}', {"l": fd({0: 5})}],
        ['{"l": [1, 2]}', '{"l": [null, 9]}', {"l": fd({1: 9})}],
    ],
)
def test_from_json_reads_a_bundle_field_as_its_own_delta(first: str, second: str, expected: dict):
    """hgraph#2360: each message replaced the bundle's collections."""
    @graph
    def g(ts: TS[str]) -> TSB[JsonFields]:
        return from_json[TSB[JsonFields]](ts)

    assert eval_node(g, [first, second])[1] == expected


def test_from_json_round_trips_the_ticks_of_a_bundle():
    """hgraph#2360: ``from_json`` is the inverse of the delta writer, at any depth."""
    ticks = [
        {"d": {}, "s": set(), "n": 1},
        {"d": {"a": 1, "b": 2}, "s": {1, 2}, "l": {0: 1}},
        {"d": {"a": REMOVE, "c": 3}, "s": {Removed(1), 3}, "l": {1: 2}},
        None,
        {"n": 2},
    ]
    ticks = [t and {"inner": t, "by_key": {"k": t}} for t in ticks] + [{"by_key": {"k": REMOVE}}]

    @graph
    def direct(ts: TSB[JsonOuter]) -> TSB[JsonOuter]:
        return ts

    @graph
    def through_json(ts: TSB[JsonOuter]) -> TSB[JsonOuter]:
        return from_json[TSB[JsonOuter]](to_json(ts, delta=True))

    expected = eval_node(direct, ticks)
    assert expected[0]["inner"]["d"] == {}
    assert eval_node(through_json, ticks) == expected


@pytest.mark.parametrize(
    ["tp", "wrap", "text"],
    [
        [TSL[TS[int], Size[2]], lambda v: v, "%s"],
        [TSD[str, TSL[TS[int], Size[2]]], lambda v: fd({"k": v}), '{"k": %s}'],
        [TSB[JsonFields], lambda v: {"l": v}, '{"l": %s}'],
    ],
)
def test_to_json_writes_a_list_element_that_has_not_ticked_as_null(tp, wrap, text: str):
    """hgraph#2314: the writer raised until every element had a value."""
    @graph
    def write(ts: tp) -> TS[str]:
        return to_json(ts)

    @graph
    def read(ts: TS[str]) -> tp:
        return from_json[tp](ts)

    texts = eval_node(write, [wrap(fd({0: 1})), wrap(fd({1: 2}))], resolution_dict={"ts": tp})
    assert texts == [text % "[1, null]", text % "[1, 2]"]
    # The null element does not tick.
    assert eval_node(read, texts[:1]) == [wrap(fd({0: 1}))]


def test_from_json_reads_a_null_optional_field_as_its_unset_value():
    @graph
    def g(ts: TS[str]) -> TS[str]:
        return to_json(from_json[TSB[JsonOptionalField]](ts), delta=True)

    ticks = ['{"o": 1, "n": 1}', '{"o": null}', '{"n": null}']
    assert eval_node(g, ticks) == [ticks[0], ticks[1], None]


def test_to_json_builder_serializes_none_mapping_value_as_null():
    expected = MyNullableMappingCS(data={"Key": None})

    payload = to_json_builder(type(expected))(expected)
    payload_dict = json.loads(payload)

    assert payload_dict == {"data": {"Key": None}}
    assert from_json_builder(type(expected))(payload_dict) == expected


@dataclass(frozen=True)
class MyKey(CompoundScalar):
    s: str
    n: int


@pytest.mark.parametrize("delta", [False, True])
@pytest.mark.parametrize(
    ["key_tp", "key"],
    [
        [str, 'a"b\\c'],
        [int, 1],
        [float, 1.5],
        [bool, True],
        [date, date(2024, 6, 13)],
        [datetime, datetime(2024, 6, 13, 10, 15, 30, 42)],
        [time, time(10, 15, 30)],
        [timedelta, timedelta(seconds=15, microseconds=42)],
        [ExpEnum, ExpEnum.E2],
        [tuple[str, int], ('a"b\\c', 1)],
        [MyKey, MyKey(s='a"b\\c', n=1)],
    ],
)
def test_json_object_keys_round_trip(key_tp, key, delta):
    text = eval_node(to_json[TSD[key_tp, TS[int]]], [{key: 5}], delta=delta)
    assert list(json.loads(text[0]).values()) == [5]
    assert eval_node(from_json[TSD[key_tp, TS[int]]], text) == [{key: 5}]

    text = eval_node(to_json[TS[Mapping[key_tp, int]]], [{key: 5}], delta=delta)
    assert list(json.loads(text[0]).values()) == [5]
    assert eval_node(from_json[TS[Mapping[key_tp, int]]], text) == [{key: 5}]


def test_json_delta_removes_a_structured_key():
    tp = TSD[tuple[str, int], TS[int]]
    ticks = [{("a", 1): 5}, {("a", 1): REMOVE}]
    text = eval_node(to_json[tp], ticks, delta=True)
    assert [list(json.loads(t).values()) for t in text] == [[5], [None]]
    assert eval_node(from_json[tp], text) == ticks


def test_from_json_reads_what_json_dumps_writes_for_an_emoji():
    text = json.dumps("\U0001f600")
    assert text == '"\\ud83d\\ude00"'
    assert eval_node(from_json[TS[str]], [text]) == ["\U0001f600"]
    assert eval_node(from_json[TSD[str, TS[int]]], ["{" + text + ": 1}"]) == [{"\U0001f600": 1}]


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_json_non_finite_floats_round_trip_as_python_writes_them(value):
    def same(tp, tick):
        (text,) = eval_node(to_json[tp], [tick])
        assert text == json.dumps(tick)
        assert repr(json.loads(text)) == repr(tick)
        assert repr(eval_node(from_json[tp], [text])) == repr([tick])

    same(TS[float], value)
    same(TSD[str, TS[float]], {"a": value})
    (text,) = eval_node(to_json[TS[tuple[float, ...]]], [(1.5, value)])
    assert text == json.dumps([1.5, value])
    assert repr(eval_node(from_json[TS[tuple[float, ...]]], [text])) == repr([(1.5, value)])
    (text,) = eval_node(to_json[TSD[float, TS[int]]], [{value: 1}])
    assert text == json.dumps({value: 1})
    assert repr(eval_node(from_json[TSD[float, TS[int]]], [text])) == repr([{value: 1}])
