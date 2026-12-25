"""Images that a released hgraph wrote still load (hgraph#2608).

An image loads only where every node signs what it signed when the image was
taken, so each case compares the signatures of its nodes with the release's.
``released_checkpoints_0_9_41.json`` holds one day of each case, written by the
published 0.9.41. ``released_checkpoints_0_8_27.json`` holds the cases of the
renamed results in the version 1 format, written by the published 0.8.27. NEVER
write them again from the current code. To add a case, install hgraph and
hgraph-persistence of the release and run this file with a path, and with the
names of the cases for only some of them: it writes their images there.
"""
import base64
import dataclasses
import json
import sys
from datetime import timedelta
from pathlib import Path
from typing import Generic, Optional

import hgraph as hg
import hgraph_persistence as persistence
import pytest
from hgraph.nodes import keys_where_true, pass_through_node, where_true

# A worker process gets this path too, and imports the module by its name.
sys.path.append(str(Path(__file__).parent))
from released_checkpoint_children import WorkerConfig, WorkerPlain, lasting_child, plain_child  # noqa: E402

IMAGES = Path(__file__).with_name("released_checkpoints_0_9_41.json")
VERSION_1_IMAGES = Path(__file__).with_name("released_checkpoints_0_8_27.json")


# A bundle and a Python callback sign their module. Pinned, because this file
# has another name under pytest than as a script.
MODULE = "released_checkpoints"


class Pair(hg.TimeSeriesSchema):
    __module__ = MODULE

    a: hg.TS[int]
    b: hg.TS[int]


class Box(hg.TimeSeriesSchema, Generic[hg.TIME_SERIES_TYPE]):
    """Has the name of its argument in its own name."""
    __module__ = MODULE

    item: hg.TIME_SERIES_TYPE


class Mark(hg.TimeSeriesSchema, Generic[hg.TIME_SERIES_TYPE]):
    """Does not use its argument in a field."""
    __module__ = MODULE

    n: hg.TS[int]


SET, DICT, FLAGS = hg.TSS[int], hg.TSD[int, hg.TS[int]], hg.TSD[int, hg.TS[bool]]
LIST, PAIR = hg.TSL[hg.TS[int], hg.Size[2]], hg.TSB[Pair]
SETS, PAIRS = hg.TSD[int, SET], hg.TSD[int, PAIR]

# The two days of each shape: the second one changes what the first one left.
DAYS = {
    SET: ([{1, 2}, {3}], [{4, hg.Removed(1)}, {5}]),
    DICT: ([{1: 1, 2: 2}, {3: 3}], [{1: hg.REMOVE, 4: 4}, {5: 5}]),
    FLAGS: ([{1: True, 2: False}, {3: True}], [{1: hg.REMOVE, 2: True}, {3: False}]),
    LIST: ([{0: 1}, {1: 2}], [{0: 3}, {1: 4}]),
    PAIR: ([{"a": 1}, {"b": 2}], [{"a": 3}, {"b": 4}]),
    SETS: ([{1: {1, 2}}, {2: {3}}], [{1: {4}}, {2: hg.REMOVE}]),
    PAIRS: ([{1: {"a": 1, "b": 2}}, {2: {"a": 3, "b": 4}}], [{1: {"a": 5}}, {2: hg.REMOVE}]),
}


def add_pair(x: PAIR, y: PAIR) -> PAIR:
    return {"a": x.a.value + y.a.value, "b": x.b.value + y.b.value}


add_pair.__module__ = MODULE
add_pair = hg.compute_node(add_pair)


INT = hg.TS[int]
RESULT, MAP_RESULT = hg.TSB[hg.TryExceptResult[INT]], hg.TSB[hg.TryExceptTsdMapResult[int, DICT]]
CHOICE = hg.TSB[hg.BoolResult[INT]]
DAYS[INT] = ([1, 2], [3, 4])


def result(ts: INT) -> RESULT:
    return {"out": ts.value * 2}


def results(ts: INT) -> hg.TSD[int, RESULT]:
    return {ts.value: {"out": ts.value}}


def total(ts: hg.TSD[int, RESULT]) -> INT:
    return sum(value.out.value for value in ts.values())


def map_result(ts: DICT) -> MAP_RESULT:
    return {"out": ts.delta_value}


def choice(ts: hg.REF[INT], odd: hg.TS[bool]) -> CHOICE:
    nothing = hg.TimeSeriesReference.make()
    return {"true": ts.value, "false": nothing} if odd.value else {"true": nothing, "false": ts.value}


def when_true(ts: CHOICE) -> hg.REF[INT]:
    return ts["true"].value


def chosen(ts: CHOICE) -> hg.TS[str]:
    return ",".join(name for name in ("true", "false") if ts[name].modified)


def is_odd(ts: INT) -> hg.TS[bool]:
    return ts.value % 2 == 1


BOX, BOX_OF_DICT = hg.TSB[Box[RESULT]], hg.TSB[Box[hg.TSD[int, RESULT]]]
BOX_OF_LIST, BOX_OF_BOX = hg.TSB[Box[hg.TSL[RESULT, hg.Size[2]]]], hg.TSB[Box[BOX]]
BOX_OF_MAP, BOX_OF_CHOICE = hg.TSB[Box[MAP_RESULT]], hg.TSB[Box[CHOICE]]
BOX_OF_REF = hg.TSB[Box[hg.REF[RESULT]]]


def box(ts: INT) -> BOX:
    return {"item": {"out": ts.value}}


def box_of_dict(ts: INT) -> BOX_OF_DICT:
    return {"item": {ts.value: {"out": ts.value}}}


def box_of_list(ts: INT) -> BOX_OF_LIST:
    return {"item": {ts.value % 2: {"out": ts.value}}}


def box_of_box(ts: INT) -> BOX_OF_BOX:
    return {"item": {"item": {"out": ts.value}}}


def box_of_map(ts: DICT) -> BOX_OF_MAP:
    return {"item": {"out": ts.delta_value}}


def box_of_choice(ts: hg.REF[INT], odd: hg.TS[bool]) -> BOX_OF_CHOICE:
    nothing = hg.TimeSeriesReference.make()
    return {"item": {"true": ts.value, "false": nothing} if odd.value else {"true": nothing, "false": ts.value}}


def box_of_ref(ts: hg.REF[RESULT]) -> BOX_OF_REF:
    return {"item": ts.value}


def boxed_ref(ts: BOX_OF_REF) -> hg.REF[RESULT]:
    return ts["item"].value


def boxed_true(ts: BOX_OF_CHOICE) -> hg.REF[INT]:
    return ts["item"]["true"].value


def result_out(ts: RESULT) -> INT:
    return ts.out.value


MARK = hg.TSB[Mark[RESULT]]


def mark(ts: INT) -> MARK:
    return {"n": ts.value}


TABLES = hg.TS[hg.TableSchema]
RESULT_TABLE = hg.table_schema(RESULT).value
BOXES_TABLE = hg.table_schema(hg.TSD[int, BOX]).value


def table_of_result(ts: INT) -> TABLES:
    return RESULT_TABLE


def table_of_results(ts: INT) -> TABLES:
    return BOXES_TABLE


# The same bundle without its name, and with its fields in the other order.
UNNAMED = hg.TSB[hg.ts_schema(a=hg.TS[int], b=hg.TS[int])]
REORDERED = hg.TSB[hg.ts_schema(b=hg.TS[int], a=hg.TS[int])]
PAIR_LIST, PAIR_BY_KEY = hg.TSL[PAIR, hg.Size[2]], hg.TSD[int, PAIR]
OPTIONAL = hg.TS[Optional[int]]


def named(ts: INT) -> PAIR:
    return {"a": ts.value, "b": 0}


def unnamed(ts: INT) -> UNNAMED:
    return {"a": ts.value, "b": 0}


def reordered(ts: INT) -> REORDERED:
    return {"b": 0, "a": ts.value}


def unnamed_reference(ts: hg.REF[UNNAMED]) -> hg.REF[UNNAMED]:
    return ts.value


def unnamed_list(ts: INT) -> hg.TSL[UNNAMED, hg.Size[2]]:
    return {0: {"a": ts.value, "b": 0}, 1: {"a": 0, "b": 0}}


def named_by_key(ts: INT) -> PAIR_BY_KEY:
    return {1: {"a": ts.value, "b": 0}}


def unnamed_by_key(ts: INT) -> hg.TSD[int, UNNAMED]:
    return {1: {"a": ts.value, "b": 0}}


def _node(function):
    function.__module__ = MODULE
    return hg.compute_node(function)


result, results, total, map_result, choice, when_true, chosen, is_odd = map(
    _node, (result, results, total, map_result, choice, when_true, chosen, is_odd))
box, box_of_dict, box_of_list, box_of_box, box_of_map, box_of_choice, box_of_ref = map(
    _node, (box, box_of_dict, box_of_list, box_of_box, box_of_map, box_of_choice, box_of_ref))
boxed_ref, boxed_true, result_out, table_of_result, table_of_results, mark = map(
    _node, (boxed_ref, boxed_true, result_out, table_of_result, table_of_results, mark))
named, unnamed, reordered, unnamed_reference, unnamed_list, named_by_key, unnamed_by_key = map(
    _node, (named, unnamed, reordered, unnamed_reference, unnamed_list, named_by_key, unnamed_by_key))


class Parity(hg.TimeSeriesSchema):
    """Compared by the overload below. No other bundle here has these fields."""
    __module__ = MODULE

    p: hg.TS[int]
    q: hg.TS[int]


class Listed(hg.TimeSeriesSchema):
    """A list of two of these has an overload of its own."""
    __module__ = MODULE

    m: hg.TS[int]
    n: hg.TS[int]


PARITY, UNNAMED_PARITY = hg.TSB[Parity], hg.TSB[hg.ts_schema(p=hg.TS[int], q=hg.TS[int])]
LISTED, UNNAMED_LISTED = hg.TSB[Listed], hg.TSB[hg.ts_schema(m=hg.TS[int], n=hg.TS[int])]
LISTED_LIST = hg.TSL[LISTED, hg.Size[2]]


def eq_parity(lhs: PARITY, rhs: PARITY) -> hg.TS[bool]:
    return lhs.p.value % 2 == rhs.p.value % 2


def eq_listed(lhs: LISTED_LIST, rhs: LISTED_LIST) -> hg.TS[bool]:
    return lhs[0].m.value % 2 == rhs[0].m.value % 2


def parity(ts: INT) -> PARITY:
    return {"p": ts.value, "q": 0}


def unnamed_parity(ts: INT) -> UNNAMED_PARITY:
    return {"p": ts.value, "q": 1}


def listed(ts: INT) -> LISTED_LIST:
    return {0: {"m": ts.value, "n": 0}, 1: {"m": 0, "n": 0}}


def unnamed_listed(ts: INT) -> hg.TSL[UNNAMED_LISTED, hg.Size[2]]:
    return {0: {"m": ts.value, "n": 1}, 1: {"m": 1, "n": 1}}


for _overload in (eq_parity, eq_listed):
    _overload.__module__ = MODULE
    hg.compute_node(_overload, overloads=hg.eq_)
parity, unnamed_parity, listed, unnamed_listed = map(_node, (parity, unnamed_parity, listed, unnamed_listed))


def _zero():
    return PAIR.from_ts(a=hg.const(0), b=hg.const(0))


class Windowed(hg.TimeSeriesSchema):
    __module__ = MODULE

    b: hg.TS[int]
    w: hg.TSW[int, hg.WindowSize[1], hg.WindowSize[1]]


WINDOWED = hg.TSB[Windowed]
REORDERED_WINDOWED = hg.TSB[hg.ts_schema(w=hg.TSW[int, hg.WindowSize[1], hg.WindowSize[1]], b=hg.TS[int])]


def reordered_windowed_reference(ts: hg.REF[REORDERED_WINDOWED]) -> hg.REF[REORDERED_WINDOWED]:
    return ts.value


reordered_windowed_reference = _node(reordered_windowed_reference)


def windowed(tp):
    return lambda ts: tp.from_ts(b=ts, w=hg.to_window(ts, 1, 1))


def compared(declared, left, right, operator=hg.eq_):
    """Two lists that declare one type, whose elements ``left`` and ``right``
    supply. They are equal at the end of the second day only."""

    def compose(x):
        lhs, rhs = x["a"], x["b"] * hg.const(2) - hg.const(5)
        return operator(hg.TSL[declared, hg.Size[2]].from_ts(left(lhs), left(lhs)),
                        hg.TSL[declared, hg.Size[2]].from_ts(right(rhs), right(rhs)))

    return PAIR, hg.TS[bool], compose


def nested(first, second):
    return lambda ts: PAIR_LIST.from_ts(first(ts), second(ts))


FLOATS = hg.TSL[hg.TS[float], hg.Size[2]]
DURATION = hg.TS[timedelta]
US = timedelta(microseconds=1)
DURATIONS = hg.TSD[int, DURATION]
KEYED = hg.TSD[str, hg.TSD[str, INT]]


class Holder(hg.TimeSeriesSchema):
    __module__ = MODULE

    m: hg.TS[int]
    n: hg.TSB[Pair]


HOLDER = hg.TSB[Holder]


def held(value):
    """Uses ``m`` of the constant ``value``."""
    return lambda x: x + hg.const(value, HOLDER)["m"]


def keyed(value):
    return lambda x: x + hg.len_(hg.const(value, KEYED))


def listed_pairs(value):
    return lambda x: x + hg.const(value, PAIR_LIST)[0]["a"]


def lasting(value):
    """Gives the constant duration ``value`` whenever ``x`` ticks."""
    return lambda x: hg.sample(x, hg.const(value, DURATION))


def lasting_by_key(value):
    return lambda x: hg.map_(lambda v: hg.sample(v, hg.const(value, DURATION)), x)



class Beside(hg.TimeSeriesSchema):
    __module__ = MODULE

    m: hg.TS[int]
    d: hg.TSD[str, INT]


BESIDE, KEYED_LIST = hg.TSB[Beside], hg.TSL[hg.TSD[str, INT], hg.Size[2]]


@dataclasses.dataclass(frozen=True)
class Config(hg.CompoundScalar):
    __module__ = MODULE

    period: timedelta
    n: int = 0


@dataclasses.dataclass(frozen=True)
class Outer(hg.CompoundScalar):
    __module__ = MODULE

    config: Config


@dataclasses.dataclass(frozen=True)
class Rate(hg.CompoundScalar):
    __module__ = MODULE

    n: int = 0


@dataclasses.dataclass(frozen=True)
class NamedRate(Rate):
    """Makes ``Rate`` a class with a subclass, which is stored in another way."""
    __module__ = MODULE

    name: str = ""


@dataclasses.dataclass(frozen=True)
class RateHolder(hg.CompoundScalar):
    __module__ = MODULE

    rate: Rate = None


@dataclasses.dataclass(frozen=True)
class Periods(hg.CompoundScalar):
    __module__ = MODULE

    values: tuple[timedelta, ...]


@dataclasses.dataclass(frozen=True)
class Plain:
    """No CompoundScalar: hgraph keeps the object, and reads a field when it uses it."""
    __module__ = MODULE

    period: timedelta


@dataclasses.dataclass(frozen=True)
class PlainOuter:
    __module__ = MODULE

    plain: Plain


def period(ts: INT, config: Config) -> DURATION:
    return config.period


def default_period(ts: INT, config: Config = Config(1.001)) -> DURATION:
    return config.period


def outer_period(ts: INT, outer: Outer) -> DURATION:
    return outer.config.period


def periods(ts: INT, configs: tuple[Config, ...]) -> DURATION:
    return sum((config.period for config in configs), timedelta())


def any_period(ts: INT, configs: object) -> DURATION:
    return configs[0].period


def held_rate(ts: INT, holders: object) -> INT:
    return ts.value + holders[0].rate.n


def duration(ts: INT, period: timedelta) -> DURATION:
    return period


def constant_period(ts: INT, config: hg.TS[Config]) -> DURATION:
    return config.value.period


def first_period(ts: INT, *configs: hg.TSL[hg.TS[Config], hg.SIZE]) -> DURATION:
    return configs[0].value.period


def described(ts: hg.TS[hg.SCALAR], configs: object) -> hg.TS[str]:
    return str(ts.value)


def started_period(ts: INT, config: Config) -> DURATION:
    return config.period


def recorded_period(ts: INT, config: Config, state: hg.RECORDABLE_STATE[Pair] = None) -> DURATION:
    state.a.value = ts.value
    return config.period


def key_count(ts: INT, by_key: KEYED) -> INT:
    return len(by_key.value)


(period, default_period, outer_period, periods, any_period, duration, constant_period, first_period, described,
 started_period, recorded_period, key_count, held_rate) = map(_node, (
     period, default_period, outer_period, periods, any_period, duration, constant_period, first_period, described,
     started_period, recorded_period, key_count, held_rate))


def started_period_start(config: Config):
    pass


def started_period_stop(config: Config):
    pass


started_period_start.__module__ = started_period_stop.__module__ = MODULE
started_period.start(started_period_start)
started_period.stop(started_period_stop)


@hg.component(recordable_id="released-inner")
def period_in_component(ts: INT, config: Config) -> DURATION:
    return period(ts, config)


@hg.operator
def one_of(ts: INT, *configs: hg.TSL[hg.TS[Config], hg.SIZE]) -> DURATION: ...


@hg.graph(overloads=one_of)
def first_of(ts: INT, *configs: hg.TSL[hg.TS[Config], hg.SIZE]) -> DURATION:
    return constant_period(ts, configs[0])


@hg.graph
def period_in_graph(ts: INT, config: Config) -> DURATION:
    return period(ts, config)


@hg.operator
def configured(ts: INT, config: Config = Config(1.001)) -> DURATION: ...


@hg.graph(overloads=configured)
def configured_in_graph(ts: INT, config: Config = Config(1.001)) -> DURATION:
    # The code of the graph takes the duration out of the scalar.
    return period(ts, config) + duration(ts, config.period)


def two_periods(ts: INT, config: Config, other: Config) -> DURATION:
    return config.period + other.period


def collected_period(ts: INT, **kwargs: hg.TSB[hg.TS_SCHEMA]) -> DURATION:
    return kwargs["config"].value.period


two_periods = _node(two_periods)
collected_period.__module__ = MODULE


@hg.operator
def collected(ts: INT, **kwargs: hg.TSB[hg.TS_SCHEMA]) -> DURATION: ...


@hg.operator
def beside_another(ts: INT, outer: Outer) -> DURATION: ...


hg.compute_node(collected_period, overloads=collected)


@hg.graph(overloads=beside_another)
def beside_another_in_graph(ts: INT, outer: Outer) -> DURATION:
    # The scalar of the outer call, beside a duration that this one reads.
    return two_periods(ts, outer.config, Config(1.9e-6))


def printed(value):
    def compose(x):
        hg.print_(hg.const("{x} {config}"), x=x, config=value)
        return duration(x, US)

    return compose


def switched(value):
    """The scalar is in the body of a case."""
    return lambda x: described(hg.switch_(
        x > hg.const(0), {True: lambda v: described(v, value), False: lambda v: described(v, 0)}, x), 0)


def reduced(value):
    return lambda x: x + hg.reduce(
        lambda a, b: hg.len_(described(a, value)) + b, hg.const({"a": 1, "b": 2}, hg.TSD[str, INT]), 0)


def selected(key):
    """Which case one microsecond selects."""
    return lambda x: described(hg.switch_(
        hg.sample(x, hg.const(US, DURATION)),
        {key: lambda v: described(v, 1), hg.DEFAULT: lambda v: described(v, 2)}, x), 0)


def met(key):
    """A mesh_ instance that asks for the constant key ``key``."""
    @hg.graph
    def instance(key_: hg.TS[timedelta]) -> INT:
        return hg.switch_(key_ == hg.const(5 * US, DURATION), {
            True: lambda k: hg.mesh_("released-mesh")[key] + hg.const(1),
            False: lambda k: hg.const(1) + hg.const(1)}, key_)

    return lambda x: x + hg.len_(hg.mesh_(
        instance, __key_arg__="key_", __keys__=hg.const({5 * US}, hg.TSS[timedelta]), __name__="released-mesh"))


def used(value, tp):
    """Holds the constant ``value``, which is no part of the result."""
    return lambda x: hg.merge(x, hg.filter_(hg.valid(hg.const(value, tp)), x))


def beside(value):
    return lambda x: x + hg.const(value, BESIDE)["m"]


def beside_element(value):
    return lambda x: x + hg.len_(hg.const(value, KEYED_LIST)[1])


def constant_config(value):
    """A constant whose type is that of its value."""
    return lambda x: hg.sample(x, hg.const(value).period)


def mapped(value):
    return lambda x: hg.map_(lambda v: period(v, value), x)


def distributed(child, *args, in_process):
    return lambda x: hg.dmap_(child, x, *args, __workers__=1, in_process=in_process)


# name: input shape, output shape, what the component holds
CASES = {
    f"{name}-{shape_name}": (shape, shape, op)
    for name, op in {
        "take": lambda x: hg.take(x, 3),
        "take-time": lambda x: hg.take(x, timedelta(microseconds=2)),
        "drop": lambda x: hg.drop(x, 1),
        "python-pass-through": lambda x: pass_through_node(x),
    }.items()
    for shape_name, shape in {"set": SET, "dict": DICT, "list": LIST, "bundle": PAIR}.items()
} | {
    "dedup-set": (SET, SET, lambda x: hg.dedup(x)),
    "set-plus-item": (SET, SET, lambda x: x + hg.const(9)),
    "set-minus-item": (SET, SET, lambda x: x - hg.const(2)),
    "keys-where-true": (FLAGS, SET, lambda x: keys_where_true[int](x)),
    "where-true": (FLAGS, FLAGS, lambda x: where_true[int](x)),
    "mapped-take": (SETS, SETS, lambda x: hg.map_(lambda v: hg.take(v, 5), x)),
    # A zero made of parts goes through the native pass_through_node.
    "native-pass-through": (PAIRS, PAIR, lambda x: hg.reduce(add_pair, x, _zero())),
    # The names of these results have their type arguments since hgraph#2605.
    "try-except-result": (INT, RESULT, lambda x: result(x)),
    "try-except-results-by-key": (INT, INT, lambda x: total(results(x))),
    "try-except-map-result": (DICT, DICT, lambda x: map_result(x).out),
    "bool-result": (INT, INT, lambda x: hg.merge(choice(x, is_odd(x))["true"], x)),
    "bool-result-input": (INT, INT, lambda x: hg.merge(when_true(choice(x, is_odd(x))), x)),
    "bool-result-chosen": (INT, hg.TS[str], lambda x: chosen(choice(x, is_odd(x)))),
    # pass_through_node reads the values that the references name, so its bundle
    # has a name derived from that of the result.
    "bool-result-values": (INT, INT, lambda x: hg.merge(pass_through_node(choice(x, is_odd(x)))["true"], x)),
    # A generic bundle has the names of its arguments in its own name.
    "box-of-result": (INT, BOX, lambda x: box(x)),
    "box-of-results-by-key": (INT, BOX_OF_DICT, lambda x: box_of_dict(x)),
    "box-of-result-list": (INT, BOX_OF_LIST, lambda x: box_of_list(x)),
    "box-of-box-of-result": (INT, BOX_OF_BOX, lambda x: box_of_box(x)),
    "box-of-map-result": (DICT, BOX_OF_MAP, lambda x: box_of_map(x)),
    "box-of-result-reference": (INT, INT, lambda x: result_out(boxed_ref(box_of_ref(result(x))))),
    "box-of-bool-result": (INT, INT, lambda x: hg.merge(boxed_true(box_of_choice(x, is_odd(x))), x)),
    "box-of-bool-result-values": (
        INT, INT, lambda x: hg.merge(pass_through_node(box_of_choice(x, is_odd(x)))["item"]["true"], x)),
    "mark-of-result": (INT, MARK, lambda x: mark(x)),
    # A type held as a value is stored by its name only.
    "table-of-result": (INT, TABLES, lambda x: table_of_result(x)),
    "table-of-boxes-by-key": (INT, TABLES, lambda x: table_of_results(x)),
    # Neither had a policy for a zero divisor (hgraph#2634).
    "divmod-int": (PAIR, LIST, lambda x: hg.divmod_(x["a"], x["b"])),
    "divmod-float": (PAIR, FLOATS, lambda x: hg.divmod_(x["a"] * hg.const(1.0), x["b"] * hg.const(1.0))),
    "divmod-int-float": (PAIR, FLOATS, lambda x: hg.divmod_(x["a"], x["b"] * hg.const(1.0))),
    "divmod-float-int": (PAIR, FLOATS, lambda x: hg.divmod_(x["a"] * hg.const(1.0), x["b"])),
    # Each element of these lists compared in a node of its own (hgraph#2634).
    "eq-named-unnamed": compared(PAIR, named, unnamed),
    "eq-unnamed-named": compared(PAIR, unnamed, named),
    "eq-unnamed-unnamed": compared(PAIR, unnamed, unnamed),
    "eq-named-reordered": compared(PAIR, named, reordered),
    "eq-reordered-unnamed": compared(PAIR, reordered, unnamed),
    "eq-named-reference": compared(PAIR, named, lambda ts: unnamed_reference(unnamed(ts))),
    "ne-named-unnamed": compared(PAIR, named, unnamed, hg.ne_),
    "eq-lists": compared(PAIR_LIST, nested(named, reordered), nested(unnamed, named)),
    "eq-list-of-unnamed": compared(PAIR_LIST, nested(named, lambda ts: named(ts * hg.const(0))), unnamed_list),
    "eq-by-key": compared(PAIR_BY_KEY, named_by_key, unnamed_by_key),
    "eq-optional": compared(OPTIONAL, lambda ts: ts, lambda ts: ts),
    "eq-windowed": compared(
        WINDOWED, windowed(WINDOWED), lambda ts: reordered_windowed_reference(windowed(REORDERED_WINDOWED)(ts))),
    # An application's own eq_ compares the elements it takes.
    "eq-overload": compared(PARITY, parity, unnamed_parity),
    "ne-overload": compared(PARITY, unnamed_parity, parity, hg.ne_),
    "eq-overload-on-list": compared(LISTED_LIST, listed, unnamed_listed),
    # Python constants that 0.9.41 read another way (hgraph#2650): a field or a
    # key with nothing but None under it, and a duration in float seconds.
    "const-quiet-field": (INT, INT, held({"m": 1, "n": {"a": None}})),
    "const-quiet-key": (INT, INT, keyed({"a": {"b": None}, "c": {"d": 1}})),
    "const-only-quiet-key": (INT, INT, keyed({"a": {"b": None}})),
    "const-quiet-element": (INT, INT, listed_pairs({0: {"a": 1}, 1: {"b": None}})),
    "const-duration": (INT, DURATION, lasting(1.9e-6)),
    "const-negative-duration": (INT, DURATION, lasting(-1.9e-6)),
    "const-duration-by-key": (DICT, DURATIONS, lasting_by_key(1.9e-6)),
    # The constant is the first node, which also signs the component's output.
    "const-duration-alone": (INT, DURATION, lambda x: hg.const(1.9e-6, DURATION)),
    # Two constants of 0.9.41 that are one value now.
    "const-two-durations": (
        INT, DURATION, lambda x: hg.sample(x, hg.const(1.9e-6, DURATION)) + hg.const(timedelta(microseconds=2), DURATION)),
    # A key with nothing but None under it, beside a position that ticks.
    "const-quiet-key-beside-field": (INT, INT, beside({"m": 1, "d": {"k": None}})),
    "const-quiet-key-beside-element": (INT, INT, beside_element([{"k": None}, {"k": 1}])),
    # Float seconds inside a scalar that has no declared target, and in the
    # scalars of other nodes than const.
    "const-config": (INT, DURATION, constant_config(Config(1.001))),
    "node-duration": (INT, DURATION, lambda x: duration(x, 1.9e-6)),
    "node-config": (INT, DURATION, lambda x: period(x, Config(1.001))),
    "node-config-by-name": (INT, DURATION, lambda x: period(ts=x, config=Config(1.001))),
    "node-config-default": (INT, DURATION, lambda x: default_period(x)),
    "node-config-nested": (INT, DURATION, lambda x: outer_period(x, Outer(Config(1.001)))),
    "node-config-tuple": (INT, DURATION, lambda x: periods(x, (Config(1.001), Config(1.5)))),
    "node-config-object": (INT, DURATION, lambda x: any_period(x, [Config(1.001)])),
    # A tuple is now in a layout that holds a subclass value in a field (hgraph#2660).
    "node-holder-tuple": (INT, INT, lambda x: held_rate(x, (RateHolder(Rate(3)), RateHolder(Rate(4))))),
    "node-holder-mixed-tuple": (INT, INT, lambda x: held_rate(x, (RateHolder(Rate(3)), 1))),
    "graph-config": (INT, DURATION, lambda x: period_in_graph(x, Config(1.001))),
    "overload-config": (INT, DURATION, lambda x: configured(x, Config(1.001))),
    "overload-config-default": (INT, DURATION, lambda x: configured(x)),
    "overload-config-beside-duration": (INT, DURATION, lambda x: beside_another(x, Outer(Config(1.001)))),
    # A plain value for a **kwargs collector is a constant.
    "collected-config": (INT, DURATION, lambda x: collected(x, config=Config(1.001))),
    "collected-config-native": (INT, DURATION, printed(Config(1.001))),
    # A plain value for *args. There can be no image for the tail of a native
    # operator, print_(const("{} {}"), x, Config(1.001)): it takes the value
    # through an operator_auto_const node, which 0.9.41 refuses to checkpoint.
    "arguments-config": (INT, DURATION, lambda x: one_of(x, Config(1.001), Config(2.5))),
    "node-arguments-config": (INT, DURATION, lambda x: first_period(x, Config(1.001), Config(2.5))),
    "node-config-constant": (INT, DURATION, lambda x: constant_period(x, Config(1.001))),
    "node-config-start-stop": (INT, DURATION, lambda x: started_period(x, Config(1.001))),
    "node-config-recordable": (INT, DURATION, lambda x: recorded_period(x, Config(1.001))),
    "component-config": (INT, DURATION, lambda x: period_in_component(x, Config(1.001))),
    "switched-config": (INT, hg.TS[str], switched(Config(1.001))),
    "reduced-config": (INT, INT, reduced(Config(1.001))),
    "mesh-key": (INT, INT, met(1.9e-6)),
    # Each container of a scalar, and each shape of a constant.
    "node-config-dict": (INT, hg.TS[str], lambda x: described(x, {"a": Config(1.001)})),
    "node-config-dict-key": (INT, hg.TS[str], lambda x: described(x, {Config(1.001): 1})),
    "node-config-set": (INT, hg.TS[str], lambda x: described(x, {Config(1.001)})),
    "node-config-tuple-field": (INT, hg.TS[str], lambda x: described(x, Periods((1.001, 0.29)))),
    "const-duration-tuple": (INT, INT, used((1.001, 0.29), hg.TS[tuple[timedelta, ...]])),
    "const-duration-set": (INT, INT, used({1.001, 0.29}, hg.TSS[timedelta])),
    "const-durations-by-key": (INT, INT, used({"a": 1.001}, hg.TSD[str, DURATION])),
    "const-by-duration": (INT, INT, used({1.001: 1}, hg.TSD[timedelta, INT])),
    "const-duration-list": (INT, INT, used((1.001, 0.29), hg.TSL[DURATION, hg.Size[2]])),
    "node-quiet-key": (INT, INT, lambda x: key_count(x, {"a": {"b": None}, "c": {"d": 1}})),
    # A plain dataclass is not converted when it is read.
    "node-plain": (INT, hg.TS[str], lambda x: described(x, Plain(1.001))),
    "node-plain-tuple": (INT, hg.TS[str], lambda x: described(x, (Plain(1.001),))),
    "node-plain-dict": (INT, hg.TS[str], lambda x: described(x, {"a": Plain(1.001)})),
    "node-plain-nested": (INT, hg.TS[str], lambda x: described(x, PlainOuter(Plain(1.001)))),
    "collected-plain": (INT, DURATION, lambda x: collected(x, config=Plain(1.001))),
    "const-plain": (INT, INT, used(Plain(1.001), hg.TS[Plain])),
    "mapped-config": (DICT, DURATIONS, mapped(Config(1.001))),
    "map-argument-config": (DICT, DURATIONS, lambda x: hg.map_(period, x, Config(1.001))),
    "dmap-config": (DICT, DURATIONS, distributed(period_in_graph, Config(1.001), in_process=True)),
    "dmap-process-config": (DICT, DURATIONS, distributed(lasting_child, WorkerConfig(1.001), in_process=False)),
    "dmap-process-plain": (DICT, DURATIONS, distributed(plain_child, WorkerPlain(1.001), in_process=False)),
    # Its image of 0.9.41 is refused: see the test of it below.
    "switch-key": (INT, hg.TS[str], selected(1.9e-6)),
    "switch-key-exact": (INT, hg.TS[str], selected(US)),
    # Loaded all along: these show that the fixture is sound.
    "difference-dict": (DICT, DICT, lambda x: x - hg.filter_(hg.valid(x), x)),
    "filter-set": (SET, SET, lambda x: hg.filter_(hg.valid(x), x)),
}


# A constant ticked on the first day, so a resumed run keeps the value that the
# release gave it. A key that is new on the second day has the present one.
RESUMED = {
    "const-duration": [US, US],
    "const-negative-duration": [-US, -US],
    "const-duration-by-key": [{1: hg.REMOVE, 4: 2 * US}, {5: 2 * US}],
    "const-two-durations": [3 * US, 3 * US],
    "const-config": [timedelta(microseconds=1_000_999)] * 2,
    "collected-config": [timedelta(microseconds=1_000_999)] * 2,
    "collected-plain": [timedelta(microseconds=1_000_999)] * 2,
    "node-config-constant": [timedelta(microseconds=1_000_999)] * 2,
    "arguments-config": [timedelta(microseconds=1_000_999)] * 2,
    "node-arguments-config": [timedelta(microseconds=1_000_999)] * 2,
}


def _run(name, events, start, store=None, key=None, previous=None):
    in_tp, out_tp, op = CASES[name]

    @hg.generator
    def source() -> in_tp:
        for index, event in enumerate(events):
            yield hg.MIN_ST + (start + index) * hg.MIN_TD, event

    @hg.component(recordable_id="released")
    def released(x: in_tp) -> out_tp:
        return op(x)

    @hg.graph
    def application() -> out_tp:
        return released(source())

    with hg.GlobalState() as state:
        if store is not None:
            persistence.configure_component_recovery(
                store, "released", key, previous, revision="1", global_state=state)
        out = list(hg.eval_node(
            application, __start_time__=hg.MIN_ST + start * hg.MIN_TD,
            __end_time__=hg.MIN_ST + (start + len(events)) * hg.MIN_TD) or ())
    return out + [None] * (len(events) - len(out))


def _check_loads(images, name, tmp_path):
    first, second = DAYS[CASES[name][0]]
    (tmp_path / "day-1").write_bytes(base64.b64decode(json.loads(images.read_text())[name]))
    store = persistence.ComponentCheckpointStore(tmp_path)

    resumed = _run(name, second, len(first), store, "day-2", "day-1")

    assert resumed == RESUMED.get(name, _run(name, first + second, 0)[len(first):])


@pytest.mark.parametrize("name", [name for name in CASES if name != "switch-key"])
def test_an_image_of_0_9_41_loads(tmp_path, name):
    _check_loads(IMAGES, name, tmp_path)


@pytest.mark.parametrize("name", json.loads(VERSION_1_IMAGES.read_text()))
def test_a_version_1_image_of_0_8_27_loads(tmp_path, name):
    _check_loads(VERSION_1_IMAGES, name, tmp_path)


def test_a_released_name_does_not_stand_for_another_specialization(tmp_path, monkeypatch):
    """Both were called ``TryExceptResult``, and only the fields tell them apart."""
    other = hg.TSB[hg.TryExceptResult[hg.TS[str]]]

    def result(ts: INT) -> other:
        return {"out": str(ts.value)}

    result.__module__ = MODULE
    node = hg.compute_node(result)
    monkeypatch.setitem(CASES, "try-except-result", (INT, other, lambda x: node(x)))
    (tmp_path / "day-1").write_bytes(base64.b64decode(json.loads(IMAGES.read_text())["try-except-result"]))

    with pytest.raises(Exception, match="component checkpoint"):
        _run("try-except-result", [3, 4], 2, persistence.ComponentCheckpointStore(tmp_path), "day-2", "day-1")


def test_a_released_name_stands_for_a_specialization_with_the_same_fields(tmp_path, monkeypatch):
    """The image cannot tell which of the two it was, and nothing in it depends on that."""
    other = hg.TSB[Mark[hg.TSB[hg.TryExceptResult[hg.TS[str]]]]]
    assert other.handle != MARK.handle

    def mark(ts: INT) -> other:
        return {"n": ts.value}

    mark.__module__, mark.__qualname__ = MODULE, "mark"
    node = hg.compute_node(mark)
    monkeypatch.setitem(CASES, "mark-of-result", (INT, other, lambda x: node(x)))
    _check_loads(IMAGES, "mark-of-result", tmp_path)


@pytest.mark.parametrize(("name", "op"), [
    ("const-duration", lasting(2.9e-6)),
    ("const-duration", lasting(3 * US)),
    ("const-duration", lasting(-1.9e-6)),
    ("const-duration-by-key", lasting_by_key(2.9e-6)),
    ("const-quiet-field", held({"m": 2, "n": {"a": None}})),
    ("const-quiet-field", held({"m": 1, "n": {"a": 1}})),
    ("const-quiet-field", held({"m": 1})),
    ("const-quiet-key", keyed({"a": {"b": None}, "c": {"d": 2}})),
    ("const-quiet-key", keyed({"b": {"b": None}, "c": {"d": 1}})),
    ("const-quiet-key", keyed({"a": {"b": 1}, "c": {"d": 1}})),
    ("const-quiet-element", listed_pairs({0: {"a": 2}, 1: {"b": None}})),
    ("const-quiet-key-beside-field", beside({"m": 2, "d": {"k": None}})),
    ("const-quiet-key-beside-field", beside({"m": 1, "d": {"k": 1}})),
    ("const-quiet-key-beside-element", beside_element([{"k": None}, {"k": 2}])),
    ("const-quiet-key-beside-element", beside_element([{"j": None}, {"k": 1}])),
    ("const-config", constant_config(Config(1.009))),
    ("const-config", constant_config(Config(1.001, 1))),
    ("node-duration", lambda x: duration(x, 2.9e-6)),
    ("node-config", lambda x: period(x, Config(1.009))),
    ("node-config", lambda x: period(x, Config(timedelta(seconds=1.001)))),
    ("overload-config", lambda x: configured(x, Config(1.009))),
    ("overload-config-beside-duration", lambda x: beside_another(x, Outer(Config(1.009)))),
    ("collected-config", lambda x: collected(x, config=Config(1.009))),
    ("collected-config-native", printed(Config(1.009))),
    ("arguments-config", lambda x: one_of(x, Config(1.009), Config(2.5))),
    ("node-arguments-config", lambda x: first_period(x, Config(1.009), Config(2.5))),
    ("node-config-start-stop", lambda x: started_period(x, Config(1.009))),
    ("component-config", lambda x: period_in_component(x, Config(1.009))),
    ("switched-config", switched(Config(1.009))),
    ("mesh-key", met(2.9e-6)),
    ("node-config-dict", lambda x: described(x, {"a": Config(1.009)})),
    ("node-config-set", lambda x: described(x, {Config(1.009)})),
    ("const-duration-set", used({1.009, 0.29}, hg.TSS[timedelta])),
    ("const-durations-by-key", used({"a": 1.009}, hg.TSD[str, DURATION])),
    ("node-quiet-key", lambda x: key_count(x, {"a": {"e": None}, "c": {"d": 1}})),
    ("node-plain", lambda x: described(x, Plain(1.009))),
    ("node-plain-nested", lambda x: described(x, PlainOuter(Plain(1.009)))),
    ("collected-plain", lambda x: collected(x, config=Plain(1.009))),
    ("const-plain", used(Plain(1.009), hg.TS[Plain])),
    ("dmap-process-plain", distributed(plain_child, WorkerPlain(1.009), in_process=False)),
    ("mapped-config", mapped(Config(1.009))),
    ("dmap-config", distributed(period_in_graph, Config(1.009), in_process=True)),
    ("dmap-process-config", distributed(lasting_child, WorkerConfig(1.009), in_process=False)),
])
def test_a_changed_constant_is_refused(tmp_path, monkeypatch, name, op):
    """hgraph#2650: 0.9.41 is read as it was, and no further."""
    monkeypatch.setitem(CASES, name, (*CASES[name][:2], op))

    with pytest.raises(Exception, match="component checkpoint"):
        _check_loads(IMAGES, name, tmp_path)


@pytest.mark.parametrize(("name", "op"), [
    ("const-duration", lasting(US)),
    ("const-duration", lasting(1.1e-6)),
    ("const-duration-by-key", lasting_by_key(US)),
    ("const-quiet-field", held({"m": 1, "n": {}})),
    ("const-quiet-key", keyed({"a": {}, "c": {"d": 1}})),
    ("const-duration-alone", lambda x: hg.const(US, DURATION)),
    ("const-quiet-key-beside-field", beside({"m": 1, "d": {}})),
    ("const-config", constant_config(Config(timedelta(microseconds=1_000_999)))),
    ("node-config", lambda x: period(x, Config(timedelta(microseconds=1_000_999)))),
    ("collected-config", lambda x: collected(x, config=Config(timedelta(microseconds=1_000_999)))),
    ("node-plain", lambda x: described(x, Plain(timedelta(microseconds=1_000_999)))),
    ("mapped-config", mapped(Config(timedelta(microseconds=1_000_999)))),
])
def test_a_present_image_tells_apart_what_0_9_41_did_not(tmp_path, monkeypatch, name, op):
    """hgraph#2650: 0.9.41 read both constants as one, and they are two values now."""
    first, second = DAYS[CASES[name][0]]
    store = persistence.ComponentCheckpointStore(tmp_path)
    _run(name, first, 0, store, "day-1")
    # The unchanged constant loads.
    assert _run(name, second, len(first), store, "day-2", "day-1") == _run(name, first + second, 0)[len(first):]

    monkeypatch.setitem(CASES, name, (*CASES[name][:2], op))
    with pytest.raises(Exception, match="component checkpoint"):
        _run(name, second, len(first), store, "day-2-changed", "day-1")


def test_a_switch_key_in_float_seconds_that_reads_differently_is_refused(tmp_path):
    """The operator's decision on hgraph#2650: which case is active would change."""
    (tmp_path / "day-1").write_bytes(base64.b64decode(json.loads(IMAGES.read_text())["switch-key"]))
    store = persistence.ComponentCheckpointStore(tmp_path)

    with pytest.raises(Exception, match="component checkpoint"):
        _run("switch-key", [3, 4], 2, store, "day-2", "day-1")
    # Written as the duration that 0.9.41 read, it loads.
    assert _run("switch-key-exact", [3, 4], 2, store, "day-2", "day-1") == ["3", "4"]


def test_an_image_taken_after_a_released_one_loads(tmp_path):
    """The second day has the constant of 0.9.41 and the present signature."""
    first, second = DAYS[INT]
    (tmp_path / "day-1").write_bytes(base64.b64decode(json.loads(IMAGES.read_text())["const-duration"]))
    store = persistence.ComponentCheckpointStore(tmp_path)
    _run("const-duration", second, len(first), store, "day-2", "day-1")

    assert _run("const-duration", [5], len(first + second), store, "day-3", "day-2") == [US]


def write_images(path, directory, names):
    images = {}
    for name in names:
        shape = CASES[name][0]
        store = persistence.ComponentCheckpointStore(Path(directory) / name)
        _run(name, DAYS[shape][0], 0, store, "day-1")
        images[name] = base64.b64encode((Path(directory) / name / "day-1").read_bytes()).decode()
    Path(path).write_text(json.dumps(images, indent=1) + "\n")


if __name__ == "__main__":
    import tempfile

    with tempfile.TemporaryDirectory() as scratch:
        write_images(sys.argv[1], scratch, sys.argv[2:] or CASES)
