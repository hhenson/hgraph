"""The two directions of a TSD delta (RFC 0017 prerequisite).

An OBSERVED delta is ``{removed, modified}``; the AUTHORED one adds
``removed_strict`` for a user returning ``REMOVE``. Conversion escalates to the
authored shape only when strict intent is actually present, because the
observed shape is what every observed-typed slot expects - feedback initial
values, push queues, recordings.

These cover the seams where the wrong shape used to leak through: each of them
failed while the conversion produced the authored shape unconditionally.
"""

from datetime import timedelta
from typing import Generic

import pytest

from hgraph import (
    EvaluationEngineApi,
    EvaluationMode,
    GraphConfiguration,
    REMOVE,
    REMOVE_IF_EXISTS,
    TIME_SERIES_TYPE,
    TS,
    TSB,
    TSD,
    TSL,
    Size,
    TimeSeriesSchema,
    compute_node,
    const,
    evaluate_graph,
    feedback,
    graph,
    push_queue,
    sink_node,
)
from hgraph.test import eval_node


def test_feedback_accepts_an_ordinary_tsd_initial_value():
    """A mapping with no strict intent must stay on the observed schema.

    ``feedback`` validates its initial delta against ``delta_value_schema`` and
    plans its storage with it, so an authored value fails at wiring time.
    """

    @graph
    def g() -> TSD[int, TS[int]]:
        fb = feedback(TSD[int, TS[int]], {1: 2})
        return fb()

    assert eval_node(g)[0] == {1: 2}


def test_feedback_accepts_an_empty_tsd_initial_value():
    @graph
    def g() -> TSD[int, TS[int]]:
        fb = feedback(TSD[int, TS[int]], {})
        return fb()

    assert eval_node(g)[0] == {}


def test_nested_tsd_inside_a_tsl_round_trips():
    """Escalation is all-or-nothing, so a nested TSD cannot disagree with its
    parent about which shape the map elements carry."""

    @graph
    def g(ts: TSL[TSD[str, TS[int]], Size[2]]) -> TSL[TSD[str, TS[int]], Size[2]]:
        return ts

    assert eval_node(g, [({"a": 1}, {"b": 2})]) == [{0: {"a": 1}, 1: {"b": 2}}]


def test_nested_tsd_inside_a_tsb_round_trips():
    class Schema(TimeSeriesSchema):
        d: TSD[str, TS[int]]

    @graph
    def g(ts: TSB[Schema]) -> TSD[str, TS[int]]:
        return ts.d

    assert eval_node(g, [{"d": {"a": 1}}]) == [{"a": 1}]


def test_remove_if_exists_is_lenient_for_an_absent_key():
    @graph
    def g(ts: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return ts

    assert eval_node(g, [{"a": 1}, {"a": REMOVE_IF_EXISTS, "absent": REMOVE_IF_EXISTS}]) == [
        {"a": 1},
        {"a": REMOVE},
    ]


def test_remove_removes_a_present_key():
    @graph
    def g(ts: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return ts

    assert eval_node(g, [{"a": 1}, {"a": REMOVE}]) == [{"a": 1}, {"a": REMOVE}]


def test_remove_raises_for_an_absent_key():
    """The whole point of the authored shape: strict intent is honoured."""

    @graph
    def g(ts: TSD[str, TS[int]]) -> TSD[str, TS[int]]:
        return ts

    with pytest.raises(RuntimeError, match="REMOVE"):
        eval_node(g, [{"a": 1}, {"absent": REMOVE}])


def test_remove_nested_in_a_tsl_raises_for_an_absent_key():
    """Strict intent escalates the whole conversion, so it survives nesting."""

    @graph
    def g(ts: TSL[TSD[str, TS[int]], Size[2]]) -> TSL[TSD[str, TS[int]], Size[2]]:
        return ts

    with pytest.raises(RuntimeError, match="REMOVE"):
        eval_node(g, [({"a": 1}, {"b": 2}), ({"absent": REMOVE}, None)])


class _Pair(TimeSeriesSchema):
    p: TS[int]
    q: TS[int]


_NESTED = TSD[str, TSD[str, TS[int]]]
_LISTS = TSD[str, TSL[TS[int], Size[2]]]
_PAIRS = TSD[str, TSB[_Pair]]
_DEEP = TSD[str, _NESTED]


def _observer(tp):
    """What a node that accepts unset children sees of a dictionary."""

    @compute_node(valid=())
    def observe(d: tp) -> TS[str]:
        ticked = sorted(k for k, _ in d.modified_items())
        return repr(({k: v.valid for k, v in sorted(d.items())}, ticked))

    return observe


def _through(route, tp, events):
    observe = _observer(tp)
    if route == "input":

        @graph
        def g(d: tp) -> TS[str]:
            return observe(d)

        return eval_node(g, events)

    @compute_node
    def emit(i: TS[int]) -> tp:
        return events[i.value]

    @graph
    def h(i: TS[int]) -> TS[str]:
        return observe(emit(i))

    return eval_node(h, list(range(len(events))))


@pytest.mark.parametrize("route", ["input", "node"])
@pytest.mark.parametrize(
    ("tp", "quiet", "live"),
    [
        (_NESTED, {"b": None}, {"b": 1}),
        (_LISTS, (None, None), (1, None)),
        (_PAIRS, {"p": None}, {"p": 1}),
    ],
    ids=["tsd", "tsl", "tsb"],
)
def test_a_child_with_nothing_ticked_adds_its_key_and_no_more(route, tp, quiet, live):
    """hgraph#2336: ``None`` belongs to the inner position, not to the outer key."""
    unset, held = repr(({"a": False}, [])), repr(({"a": True}, ["a"]))
    assert _through(route, tp, [{"a": quiet}, {"a": quiet}, {"a": live}, {"a": quiet}]) == [unset, None, held, None]
    # On a live dictionary the new key is the whole change.
    assert _through(route, tp, [{"z": live}, {"a": quiet, "z": None}, {"a": REMOVE}]) == [
        repr(({"z": True}, ["z"])),
        repr(({"a": False, "z": True}, [])),
        repr(({"z": True}, [])),
    ]
    assert _through(route, tp, [{"a": None}]) in (None, [None])


def test_a_bundle_child_with_nothing_ticked_below_it_adds_its_key_only():
    class Outer(TimeSeriesSchema):
        d: TSD[str, TS[int]]
        n: TS[int]

    tp = TSD[str, TSB[Outer]]
    observe = _observer(tp)
    quiet = {"a": {"d": {"x": None}, "n": None}}

    @graph
    def initial() -> TS[str]:
        return observe(feedback(tp, quiet)())

    assert eval_node(initial) == [repr(({"a": False}, []))]
    assert _through("input", tp, [quiet]) == _through("node", tp, [quiet]) == [repr(({"a": False}, []))]


@pytest.mark.parametrize("route", ["input", "node"])
def test_a_child_with_nothing_ticked_adds_its_key_at_any_depth(route):
    @compute_node(valid=())
    def shape(d: _DEEP) -> TS[str]:
        return repr({k: {k2: v2.valid for k2, v2 in sorted(v.items())} for k, v in sorted(d.items())})

    events = [{"a": {"b": {"c": None}}}, {"a": {"z": {"c": None}}}, {"a": {"b": {"c": 1}}}]

    @graph
    def from_input(d: _DEEP) -> TS[str]:
        return shape(d)

    @compute_node
    def emit(i: TS[int]) -> _DEEP:
        return events[i.value]

    @graph
    def from_node(i: TS[int]) -> TS[str]:
        return shape(emit(i))

    result = eval_node(from_input, events) if route == "input" else eval_node(from_node, [0, 1, 2])
    assert result == [
        repr({"a": {"b": False}}),
        repr({"a": {"b": False, "z": False}}),
        repr({"a": {"b": True, "z": False}}),
    ]


@pytest.mark.parametrize(
    ("tp", "quiet"),
    [(_NESTED, {"b": None}), (_LISTS, (None, None)), (_PAIRS, {"p": None})],
    ids=["tsd", "tsl", "tsb"],
)
def test_push_and_feedback_add_a_key_whose_child_has_nothing_ticked(tp, quiet):
    observe = _observer(tp)

    @graph
    def initial() -> TS[str]:
        return observe(feedback(tp, {"a": quiet})())

    assert eval_node(initial) == [repr(({"a": False}, []))]

    seen = []

    @push_queue(tp)
    def source(sender):
        # The last push shows the two quiet ones before it left "a" alone.
        for event in ({"a": quiet}, {"a": quiet}, {"z": quiet}):
            sender(event)

    @sink_node(valid=())
    def sink(d: tp, api: EvaluationEngineApi = None):
        seen.append({k: v.valid for k, v in sorted(d.items())})
        if "z" in d:
            api.request_engine_stop()

    @graph
    def pushed():
        sink(source())

    evaluate_graph(pushed, GraphConfiguration(run_mode=EvaluationMode.REAL_TIME, end_time=timedelta(seconds=10)))
    assert seen == [{"a": False}, {"a": False, "z": False}]


class _Holder(TimeSeriesSchema):
    m: TS[int]
    n: TSB[_Pair]


class _Stoppable(TimeSeriesSchema, Generic[TIME_SERIES_TYPE]):
    ts: TIME_SERIES_TYPE
    stop: TS[bool]


def _state(ts):
    """``(valid, modified)`` of a position, and of each child by name or key."""
    try:
        keys = list(ts.keys())
    except TypeError:  # a scalar position has no children
        return ts.valid, ts.modified
    return ts.valid, ts.modified, {key: _state(ts[key]) for key in keys}


def _started(tp, source):
    """The state of ``source()`` in the first cycle, whether or not it ticked."""
    seen = []

    @sink_node(valid=("first",))
    def look(first: TS[bool], ts: tp):
        seen.append(_state(ts))

    @graph
    def g():
        look(const(True), source())

    eval_node(g)
    return seen[0]


_QUIET = (False, False)
_QUIET_PAIR = (False, False, {"p": _QUIET, "q": _QUIET})


@pytest.mark.parametrize(
    ("tp", "value", "expected"),
    [
        (TSB[_Pair], {"p": None}, _QUIET_PAIR),
        (TSB[_Pair], {}, (True, True, {"p": _QUIET, "q": _QUIET})),
        (TSB[_Holder], {"m": 1, "n": {"p": None}}, (True, True, {"m": (True, True), "n": _QUIET_PAIR})),
        (TSB[_Holder], {"n": {"p": None}}, (False, False, {"m": _QUIET, "n": _QUIET_PAIR})),
        (TSD[str, TS[int]], {"a": None}, (False, False, {})),
    ],
    ids=["bundle", "empty bundle", "inner bundle", "only an inner bundle", "dictionary"],
)
def test_push_and_feedback_tick_nothing_for_an_all_none_mapping(tp, value, expected):
    """hgraph#2497: ``{}`` validates; ``{"p": None}`` names a position and ticks nothing."""
    assert _started(tp, lambda: feedback(tp, value)()) == expected

    seen = []

    # One source sends the value and then the stop, each in its own cycle.
    @push_queue(TSB[_Stoppable[tp]])
    def source(sender):
        sender({"ts": value})
        sender({"stop": True})

    @sink_node(valid=())
    def look(ts: tp, stop: TS[bool], api: EvaluationEngineApi = None):
        if ts.modified:
            seen.append(_state(ts))
        if stop.modified:
            seen.append(ts.valid)
            api.request_engine_stop()

    @graph
    def pushed():
        both = source()
        look(both.ts, both.stop)

    evaluate_graph(pushed, GraphConfiguration(run_mode=EvaluationMode.REAL_TIME, end_time=timedelta(seconds=10)))
    assert seen == ([expected, True] if expected[0] else [False])


def test_a_push_of_a_bundle_with_only_none_fields_does_not_tick():
    """hgraph#2497: at the top level the sender accepts it and queues nothing."""
    seen = []

    @push_queue(TSB[_Pair])
    def source(sender):
        assert sender({"p": None})
        sender({"p": 1})

    @sink_node(valid=())
    def look(ts: TSB[_Pair], api: EvaluationEngineApi = None):
        seen.append(_state(ts))
        if ts.p.valid:
            api.request_engine_stop()

    @graph
    def pushed():
        look(source())

    evaluate_graph(pushed, GraphConfiguration(run_mode=EvaluationMode.REAL_TIME, end_time=timedelta(seconds=10)))
    assert seen == [(True, True, {"p": (True, True), "q": _QUIET})]


@pytest.mark.parametrize(
    ("tp", "value", "expected"),
    [
        (_NESTED, {"a": {"b": None}}, {"a": (False, False, {})}),
        (_NESTED, {"a": {"b": None}, "c": {"d": 1}}, {"a": (False, False, {}), "c": (True, True, {"d": (True, True)})}),
        (_NESTED, {"a": {}}, {"a": (True, True, {})}),
        (_PAIRS, {"a": {"p": None}}, {"a": _QUIET_PAIR}),
        (TSD[str, _NESTED], {"x": {"a": {"b": None}}}, {"x": (True, True, {"a": (False, False, {})})}),
        (TSB[_Holder], {"m": 1, "n": {"p": None}}, {"m": (True, True), "n": _QUIET_PAIR}),
    ],
    ids=["dictionary", "beside a live key", "empty", "bundle", "two levels", "inner bundle"],
)
def test_const_adds_a_key_whose_child_has_nothing_ticked(tp, value, expected):
    """hgraph#2497: ``"a"`` is a key with no value, as from a node result."""
    assert _started(tp, lambda: const(value, tp)) == (True, True, expected)


def test_const_that_ticks_nothing_below_its_top_level_still_wires():
    source = lambda: const({"n": {"p": None}}, TSB[_Holder])  # noqa: E731
    assert _started(TSB[_Holder], source) == (False, False, {"m": _QUIET, "n": _QUIET_PAIR})
