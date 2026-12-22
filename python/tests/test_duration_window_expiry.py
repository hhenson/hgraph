"""Public graph-clock behavior for live, owned duration windows."""

from dataclasses import dataclass
from datetime import timedelta

import pytest

import hgraph as hg


def test_feedback_dictionary_ticks_with_an_empty_delta_on_quiet_window_expiry():
    window = hg.TSW[int, hg.WindowSize[2 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    windows = hg.TSD[str, window]
    observed = []

    @hg.compute_node
    def append(sample: hg.TS[int]) -> windows:
        return {"live": sample.value}

    @hg.compute_node
    def read(book: windows) -> hg.TS[int]:
        child = book["live"]
        observed.append((book.modified, {key: tuple(value) for key, value in book.value.items()},
                         set(book.delta_value), child.window_delta["removed"]))
        return len(child)

    @hg.graph
    def app(sample: hg.TS[int]) -> hg.TS[int]:
        delayed = hg.feedback(windows)
        delayed(append(sample))
        return read(delayed())

    assert hg.eval_node(app, [7]) == [None, 1, None, None, 0]
    assert observed == [
        (True, {"live": (7,)}, {"live"}, []),
        (True, {"live": ()}, set(), [{"time": hg.MIN_ST + hg.MIN_TD, "value": 7}]),
    ]


def test_feedback_dictionary_samples_held_history_and_shifts_its_times():
    window = hg.TSW[int, hg.WindowSize[3 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    windows = hg.TSD[str, window]
    refs = hg.TSD[str, hg.REF[window]]
    observed = []

    @hg.compute_node(active=("signal",))
    def join(signal: hg.SIGNAL, held: hg.REF[window]) -> refs:
        return {"live": held.value}

    @hg.compute_node
    def read(book: windows) -> hg.TS[int]:
        child = book["live"]
        observed.append((book.modified, child.modified, tuple(book.value["live"]), dict(book.delta_value),
                         child.delta_value, tuple(child.value_times)))
        return len(child)

    @hg.graph
    def app(sample: hg.TS[int], signal: hg.SIGNAL) -> hg.TS[int]:
        held = hg.to_window(sample, 3 * hg.MIN_TD, timedelta(0))
        delayed = hg.feedback(windows)
        delayed(join(signal, held))
        return read(delayed())

    t1 = hg.MIN_ST + hg.MIN_TD
    t2 = t1 + hg.MIN_TD
    assert hg.eval_node(app, [4, 7], [None, None, True]) == [None, None, None, 2, None, 1, 0]
    assert observed == [
        (True, True, (4, 7), {}, None, (t1, t2)),
        (True, True, (7,), {}, None, (t2,)),
        (True, True, (), {}, None, ()),
    ]


@pytest.mark.parametrize("projection", ["reference", "key_adapter"])
def test_projected_dictionary_omits_quiet_window_keys_from_public_delta(projection):
    window = hg.TSW[int, hg.WindowSize[3 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    windows = hg.TSD[int, window]
    refs = hg.TSD[int, hg.REF[window]]
    observed = []

    @hg.compute_node(active=("join",))
    def designate(join: hg.SIGNAL, held: hg.REF[window]) -> refs:
        return {1: held.value}

    @hg.compute_node
    def read(book: windows) -> hg.TS[int]:
        child = book[1]
        change = child.window_delta
        observed.append((book.modified, tuple(book.value[1]), dict(book.delta_value),
                         [sample["value"] for sample in change["removed"]], change["cleared"]))
        return len(child)

    samples = [4, None, 7]
    if projection == "reference":
        @hg.graph
        def app(sample: hg.TS[int], join: hg.SIGNAL, reset: hg.SIGNAL) -> hg.TS[int]:
            held = hg.to_window(sample, 3 * hg.MIN_TD, timedelta(0), reset=reset)
            return read(designate(join, held))

        result = hg.eval_node(app, samples + [None, None, None, None, 9], [None, True], [None] * 8 + [True])
        assert result == [None, 1, 2, None, 1, None, 0, 1, 0]
        first_delta = {}
        final_changes = [(True, (9,), {1: 9}, [], False), (True, (), {1: None}, [9], True)]
    else:
        import _hgraph
        from hgraph._types import _TsExpr

        # Supply an explicit native key layout to force the key adapter.
        owned_key = _hgraph.owned_vt(_hgraph.value_type("int"))
        owned_windows = _TsExpr(_hgraph.tsd(owned_key, window.handle), "TSD[Owned[int], window]")

        @hg.compute_node
        def append(sample: hg.TS[int]) -> owned_windows:
            return {1: sample.value}

        @hg.graph
        def app(sample: hg.TS[int]) -> hg.TS[int]:
            return read(append(sample))

        result = hg.eval_node(app, samples)
        assert result == [1, None, 2, None, 1, None, 0]
        first_delta = {1: 4}
        final_changes = []

    assert observed == [
        (True, (4,), first_delta, [], False),
        (True, (4, 7), {1: 7}, [], False),
        (True, (7,), {}, [4], False),
        (True, (), {}, [7], False),
    ] + final_changes


@pytest.mark.parametrize("adapt_key", [False, True], ids=["reference", "key_adapter"])
@pytest.mark.parametrize(
    "select,left,right,reset,expected",
    [
        ([None, True], [4, 7], [6], [True], [((4, 7), {1: 7})]),
        ([None, True], [4], [6], [None, True], [((), {1: None})]),
        ([None, True, False, True], [None, 4], [6, None, 7], [None, None, None, True],
         [((4,), {1: 4}), ((6, 7), {1: 7}), ((), {1: None})]),
    ],
    ids=["join-on-arrival", "join-on-clear", "retarget"],
)
def test_projected_dictionary_window_delta_on_same_cycle_binding(adapt_key, select, left, right, reset, expected):
    import _hgraph
    from hgraph._types import _TsExpr

    period = 10 * hg.MIN_TD
    window = hg.TSW[int, hg.WindowSize[period], hg.WindowSize[timedelta(0)]]
    windows = hg.TSD[int, window]
    refs = hg.TSD[int, hg.REF[window]]
    observed = []

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], left: hg.REF[window], right: hg.REF[window]) -> refs:
        return {1: (left if select.value else right).value}

    @hg.compute_node
    def designate(book: hg.REF[windows]) -> hg.REF[windows]:
        return book.value

    read_type = windows
    if adapt_key:
        owned_key = _hgraph.owned_vt(_hgraph.value_type("int"))
        read_type = _TsExpr(_hgraph.tsd(owned_key, window.handle), "TSD[Owned[int], window]")

    @hg.compute_node
    def read(book: read_type) -> hg.TS[int]:
        observed.append((tuple(book.value[1]), dict(book.delta_value), book[1].delta_value))
        return len(book[1])

    @hg.graph
    def app(select: hg.TS[bool], left: hg.TS[int], right: hg.TS[int], reset: hg.SIGNAL) -> hg.TS[int]:
        left_window = hg.to_window(left, period, timedelta(0), reset=reset)
        right_window = hg.to_window(right, period, timedelta(0))
        links = choose(select, left_window, right_window)
        # Establish the whole-dictionary reference before the key joins.
        # The key's own binding changes on the cycles observed by read().
        return read(designate(links) if adapt_key else links)

    hg.eval_node(app, select, left, right, reset, __end_time__=hg.MIN_ST + len(select) * hg.MIN_TD)
    for (value, delta, child), (expected_value, expected_delta) in zip(observed, expected, strict=True):
        assert value == expected_value
        assert type(delta[1]) is type(expected_delta[1])
        assert delta == expected_delta
        # The key's own link re-points it: the input child reads what the
        # dictionary publishes for it (hgraph#2248).
        assert child == expected_delta[1]


def _sampled_window_dictionary_app(shape, observed):
    """A selector designates a whole dictionary of windows after key 1 already holds history."""
    import _hgraph
    from hgraph._types import _TsExpr

    window = hg.TSW[int, hg.WindowSize[10 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    windows = hg.TSD[int, window]
    refs = hg.TSD[int, hg.REF[window]]
    read_type = windows
    if shape == "key_adapter":
        # Supply an explicit native key layout to force the key adapter.
        owned_key = _hgraph.owned_vt(_hgraph.value_type("int"))
        read_type = _TsExpr(_hgraph.tsd(owned_key, window.handle), "TSD[Owned[int], window]")

    @hg.compute_node(valid=())
    def append(one: hg.TS[int], two: hg.TS[int]) -> windows:
        return {key: ts.value for key, ts in ((1, one), (2, two)) if ts.modified}

    @hg.compute_node
    def join(one: hg.REF[window], two: hg.REF[window]) -> refs:
        return {1: one.value, 2: two.value}

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], book: hg.REF[windows]) -> hg.REF[windows]:
        return book.value

    @hg.compute_node
    def read(book: read_type) -> hg.TS[int]:
        children = {key: book[key].delta_value for key in sorted(book.keys()) if book[key].valid}
        observed.append((dict(book.delta_value), children))
        return len(book)

    @hg.graph
    def app(select: hg.TS[bool], one: hg.TS[int], two: hg.TS[int]) -> hg.TS[int]:
        if shape == "proxy":
            period = 10 * hg.MIN_TD
            book = join(hg.to_window(one, period, timedelta(0)), hg.to_window(two, period, timedelta(0)))
        else:
            book = append(one, two)
        return read(choose(select, book))

    return app


@pytest.mark.parametrize("shape", ["slot", "proxy", "key_adapter"])
@pytest.mark.parametrize(
    "one,two,expected",
    [
        ([4, None, None, 8], [None, 5, 6],
         [({}, {1: None, 2: None}), ({2: 6}, {1: None, 2: 6}), ({1: 8}, {1: 8, 2: None})]),
        ([4, 7, 8], [], [({}, {1: None}), ({1: 8}, {1: 8})]),
        ([4, None, 7], [], [({}, {1: None}), ({1: 7}, {1: 7})]),
    ],
    ids=["arrival-on-bind", "coincident-on-selected-key", "quiet-bind"],
)
def test_sampled_whole_dictionary_publishes_no_window_delta_on_the_bind(shape, one, two, expected):
    # hgraph#2240, TIME-10 and TYPE-11: the bind samples every window. A sample
    # has no delta, even for a value arriving in that cycle.
    observed = []
    app = _sampled_window_dictionary_app(shape, observed)
    hg.eval_node(app, [None, True], one, two, __end_time__=hg.MIN_ST + len(one) * hg.MIN_TD)
    assert observed == expected


@pytest.mark.parametrize("quiet", [False, True], ids=["arrival", "quiet"])
def test_sampled_whole_dictionary_repoint_keeps_removals_and_samples_windows(quiet):
    window = hg.TSW[int, hg.WindowSize[10 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    windows = hg.TSD[int, window]
    observed = []

    @hg.compute_node
    def append(key: hg.TS[int], sample: hg.TS[int]) -> windows:
        return {key.value: sample.value}

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], left: hg.REF[windows], right: hg.REF[windows]) -> hg.REF[windows]:
        return (left if select.value else right).value

    @hg.compute_node
    def read(book: windows) -> hg.TS[int]:
        observed.append((book.delta_value, {key: book[key].delta_value for key in sorted(book.keys())}))
        return len(book)

    @hg.graph
    def app(select: hg.TS[bool], left_key: hg.TS[int], left: hg.TS[int], right: hg.TS[int]) -> hg.TS[int]:
        return read(choose(select, append(left_key, left), append(hg.const(3), right)))

    left_keys, left = ([1], [4]) if quiet else ([1, 2], [4, 5])
    hg.eval_node(app, [False, True], left_keys, left, [9], __end_time__=hg.MIN_ST + 2 * hg.MIN_TD)
    assert observed[0] == ({}, {3: None})
    delta, children = observed[1]
    assert children == ({1: None} if quiet else {1: None, 2: None})
    assert {key: value for key, value in delta.items() if value is not hg.REMOVE} == {}
    assert [key for key, value in delta.items() if value is hg.REMOVE] == [3]


class _Pair(hg.CompoundScalar):
    x: int
    y: int


def test_sampled_whole_dictionary_keeps_unset_bundle_fields():
    # hgraph#2240: only a child with a value but no update is omitted from a
    # sampled dictionary's delta. A bundle field without a value stays, so a
    # CompoundScalar bundle still materializes.
    book_type = hg.TSD[int, hg.TSB[_Pair]]
    observed = []

    @hg.compute_node
    def emit(x: hg.TS[int]) -> book_type:
        return {1: {"x": x.value}}

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], book: hg.REF[book_type]) -> hg.REF[book_type]:
        return book.value

    @hg.compute_node
    def read(book: book_type) -> hg.TS[int]:
        observed.append(dict(book.delta_value))
        return len(book)

    @hg.graph
    def app(select: hg.TS[bool], x: hg.TS[int]) -> hg.TS[int]:
        return read(choose(select, emit(x)))

    hg.eval_node(app, [None, True], [4], __end_time__=hg.MIN_ST + 2 * hg.MIN_TD)
    assert observed == [{1: _Pair(x=4, y=None)}]


_exports = []


@dataclass(frozen=True, init=False)
class _Recorded(hg.CompoundScalar):
    x: int

    def __new__(cls, x):
        _exports.append(x)
        self = object.__new__(cls)
        object.__setattr__(self, "x", x)
        return self


def test_sampled_whole_dictionary_delta_read_exports_the_value_once():
    # hgraph#2240: choosing a sampled read asks the endpoint's erased
    # ``sample_has_delta``, so one delta read builds each scalar once.
    book_type = hg.TSD[int, hg.TSB[_Recorded]]
    observed = []

    @hg.compute_node
    def emit(x: hg.TS[int]) -> book_type:
        return {1: {"x": x.value}}

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], book: hg.REF[book_type]) -> hg.REF[book_type]:
        return book.value

    @hg.compute_node
    def read(book: book_type) -> hg.TS[int]:
        _exports.clear()
        delta = dict(book.delta_value)
        observed.append((delta, list(_exports)))
        return len(book)

    @hg.graph
    def app(select: hg.TS[bool], x: hg.TS[int]) -> hg.TS[int]:
        return read(choose(select, emit(x)))

    hg.eval_node(app, [None, True], [4], __end_time__=hg.MIN_ST + 2 * hg.MIN_TD)
    assert observed == [({1: _Recorded(4)}, [4])]


@pytest.mark.parametrize("shape", ["list", "bundle"])
def test_sampled_whole_dictionary_omits_windows_through_lists_and_bundles(shape):
    # hgraph#2240, TYPE-11 at any depth: the root and each position agree.
    window = hg.TSW[int, hg.WindowSize[10 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    element = hg.TSL[window, hg.Size[1]] if shape == "list" else hg.TSB[_WindowAndScalar]
    book_type = hg.TSD[int, element]
    observed = []

    @hg.compute_node
    def emit(x: hg.TS[int]) -> book_type:
        return {2: {0: x.value} if shape == "list" else {"a": x.value, "b": x.value}}

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], book: hg.REF[book_type]) -> hg.REF[book_type]:
        return book.value

    @hg.compute_node
    def read(book: book_type) -> hg.TS[int]:
        child = book[2][0] if shape == "list" else book[2].a
        observed.append((dict(book.delta_value), dict(book[2].delta_value), child.delta_value))
        return len(book)

    @hg.graph
    def app(select: hg.TS[bool], x: hg.TS[int]) -> hg.TS[int]:
        return read(choose(select, emit(x)))

    hg.eval_node(app, [None, True], [4, 7, 8], __end_time__=hg.MIN_ST + 3 * hg.MIN_TD)
    sampled = {} if shape == "list" else {"b": 7}
    later = {0: 8} if shape == "list" else {"a": 8, "b": 8}
    assert observed == [({2: sampled}, sampled, None), ({2: later}, later, 8)]


def test_sampled_nested_window_dictionary_publishes_no_window_delta_at_any_depth():
    # hgraph#2240, TYPE-11 at any depth: the outer key is modified with no
    # update for its windows; a later arrival is published at every level.
    window = hg.TSW[int, hg.WindowSize[10 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    outer = hg.TSD[int, hg.TSD[int, window]]
    observed = []

    @hg.compute_node
    def emit(x: hg.TS[int]) -> outer:
        return {1: {1: x.value}}

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], book: hg.REF[outer]) -> hg.REF[outer]:
        return book.value

    @hg.compute_node
    def read(book: outer) -> hg.TS[int]:
        observed.append((dict(book.delta_value), dict(book[1].delta_value), book[1][1].delta_value))
        return len(book)

    @hg.graph
    def app(select: hg.TS[bool], x: hg.TS[int]) -> hg.TS[int]:
        return read(choose(select, emit(x)))

    hg.eval_node(app, [None, True], [4, 7, 8], __end_time__=hg.MIN_ST + 3 * hg.MIN_TD)
    assert observed == [({1: {}}, {}, None), ({1: {1: 8}}, {1: 8}, 8)]


class _WindowAndScalar(hg.TimeSeriesSchema):
    a: hg.TSW[int, hg.WindowSize[10 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    b: hg.TS[int]


@pytest.mark.parametrize("shape", ["bundle", "list"])
def test_selected_aggregate_window_delta_agrees_with_its_child(shape):
    # hgraph#2240: a whole TSB or fixed TSL designated through a REF binds
    # each window through the field's own link. The aggregate's delta reads
    # the child's arrival, as the child does, not the held history. hgraph
    # keeps this per-link read as a documented difference from TYPE-11
    # (ruling on hgraph#2248).
    window = hg.TSW[int, hg.WindowSize[10 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
    aggregate = hg.TSB[_WindowAndScalar] if shape == "bundle" else hg.TSL[window, hg.Size[1]]
    observed = []

    @hg.compute_node
    def emit(x: hg.TS[int]) -> aggregate:
        return {"a": x.value, "b": x.value} if shape == "bundle" else {0: x.value}

    @hg.compute_node(active=("select",), valid=("select",))
    def choose(select: hg.TS[bool], book: hg.REF[aggregate]) -> hg.REF[aggregate]:
        return book.value

    @hg.compute_node
    def read(book: aggregate) -> hg.TS[int]:
        child = book.a if shape == "bundle" else book[0]
        observed.append((dict(book.delta_value), child.delta_value))
        return 1

    @hg.graph
    def app(select: hg.TS[bool], x: hg.TS[int]) -> hg.TS[int]:
        return read(choose(select, emit(x)))

    hg.eval_node(app, [None, True], [4, 7, 8], __end_time__=hg.MIN_ST + 3 * hg.MIN_TD)
    name = "a" if shape == "bundle" else 0
    scalar = {"b": 7} if shape == "bundle" else {}
    later = {"b": 8} if shape == "bundle" else {}
    assert observed == [({name: 7, **scalar}, 7), ({name: 8, **later}, 8)]


def test_direct_owner_expires_equal_timestamp_samples_after_the_inclusive_boundary():
    start = hg.MIN_ST + 10 * hg.MIN_TD
    period = 2 * hg.MIN_TD
    duration = hg.WindowSize[period]
    immediate = hg.WindowSize[timedelta(0)]
    owner_calls = []
    removals = []

    @hg.compute_node
    def owner(
        seed: hg.TS[int], _output: hg.TSW_OUT[int, duration, immediate] = None,
    ) -> hg.TSW[int, duration, immediate]:
        owner_calls.append(seed.last_modified_time)
        _output.replace_samples([seed.value, seed.value + 1])

    @hg.compute_node(valid=("window",))
    def read(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN], probe: hg.SIGNAL) -> hg.TS[tuple[int, ...]]:
        if window.modified and window.window_delta["removed"]:
            removals.append((window.last_modified_time, window.window_delta["removed"]))
        return tuple(window.value)

    @hg.graph
    def app(seed: hg.TS[int], probe: hg.SIGNAL) -> hg.TS[tuple[int, ...]]:
        return read(owner(seed), probe)

    # Probe at the exact boundary and again after the one quiet expiry.
    assert hg.eval_node(app, [4], [None, None, True, None, None, True], __start_time__=start) == [
        (4, 5), None, (4, 5), (), None, (),
    ]
    assert owner_calls == [start]
    assert removals == [(start + period + hg.MIN_TD, [
        {"time": start, "value": 4}, {"time": start, "value": 5},
    ])]


def test_rebinding_a_window_reports_only_the_selected_owners_departure():
    observations = []

    @hg.compute_node
    def read(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN]) -> hg.TS[tuple[int, ...]]:
        observations.append(window.window_delta)
        return tuple(window.value)

    @hg.graph
    def app(select: hg.TS[bool], left: hg.TS[int], right: hg.TS[int]) -> hg.TS[tuple[int, ...]]:
        selected = hg.if_then_else(select, hg.to_window(left, 2 * hg.MIN_TD, 0 * hg.MIN_TD),
                                   hg.to_window(right, 2 * hg.MIN_TD, 0 * hg.MIN_TD))
        return read(selected)

    assert hg.eval_node(app, [True, False], [3], [7]) == [(3,), (7,), None, ()]
    assert len(observations) == 3
    assert observations[1]["replacement"] == [{"time": hg.MIN_ST, "value": 7}]
    assert observations[2]["removed"] == [{"time": hg.MIN_ST, "value": 7}]


def test_stopping_the_last_window_owner_cancels_its_graph_wakeup():
    root_times = []

    class ObserveRoot(hg.EvaluationLifeCycleObserver):
        def on_before_graph_evaluation(self, graph):
            if graph.graph_id == ():
                root_times.append(graph.evaluation_clock.evaluation_time)

    @hg.graph
    def child(value: hg.TS[int]) -> hg.TS[int]:
        return hg.sum_(hg.to_window(value, 2 * hg.MIN_TD, 0 * hg.MIN_TD))

    @hg.graph
    def app(values: hg.TSD[str, hg.TS[int]]) -> hg.TSD[str, hg.TS[int]]:
        return hg.map_(child, values)

    assert hg.eval_node(app, [{"a": 4}, {"a": hg.REMOVE}], __observers__=[ObserveRoot()]) == [
        {"a": 4}, {"a": hg.REMOVE},
    ]
    assert root_times[:2] == [hg.MIN_ST, hg.MIN_ST + hg.MIN_TD]
    assert hg.MIN_ST + 3 * hg.MIN_TD not in root_times


def test_realtime_graph_delivers_a_quiet_departure_with_its_original_timestamp():
    period = timedelta(milliseconds=10)
    observations = []

    @hg.sink_node
    def read(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN], engine: hg.EvaluationEngineApi = None):
        observations.append((window.last_modified_time, tuple(window.value), window.window_delta["removed"]))
        if not len(window):
            engine.request_engine_stop()

    @hg.graph
    def app():
        read(hg.to_window(hg.const(7), period, timedelta(0)))

    # The end time bounds a missing expiry. A successful departure stops the run.
    hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=timedelta(seconds=3))
    (arrival, initial, _), (departure, final, removed) = observations
    assert initial == (7,)
    assert final == ()
    assert departure > arrival + period
    assert removed == [{"time": arrival, "value": 7}]


def test_lag_replays_the_departure_after_its_delay_with_the_original_sample_time():
    changes = []

    @hg.compute_node
    def read(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN]) -> hg.TS[int]:
        changes.append((window.last_modified_time, window.window_delta["removed"]))
        return len(window)

    @hg.graph
    def app(value: hg.TS[int]) -> hg.TS[int]:
        window = hg.to_window(value, 2 * hg.MIN_TD, timedelta(0))
        return read(hg.lag(window, hg.MIN_TD))

    assert hg.eval_node(app, [7]) == [None, 1, None, None, 0]
    assert changes == [
        (hg.MIN_ST + hg.MIN_TD, []),
        (hg.MIN_ST + 4 * hg.MIN_TD, [{"time": hg.MIN_ST, "value": 7}]),
    ]


def test_gated_window_preserves_its_held_state_until_the_operator_publishes():
    @hg.compute_node(valid=("window",))
    def read(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN], probe: hg.SIGNAL) -> hg.TS[int]:
        return sum(window.value)

    @hg.graph
    def first_two(value: hg.TS[int], probe: hg.SIGNAL) -> hg.TS[int]:
        window = hg.to_window(value, 2 * hg.MIN_TD, timedelta(0))
        return read(hg.take(window, 2), probe)

    @hg.graph
    def gated(value: hg.TS[int], gate: hg.TS[bool], probe: hg.SIGNAL) -> hg.TS[int]:
        window = hg.to_window(value, 2 * hg.MIN_TD, timedelta(0))
        return read(hg.filter_(gate, window), probe)

    assert hg.eval_node(first_two, [3, 7], [None, None, None, None, None, True]) == [3, 10, None, None, None, 10]
    assert hg.eval_node(gated, [3, 7], [True, False, None, None, None, True],
                        [None, None, None, None, True]) == [3, None, None, None, 3, 0]


def test_sampling_a_list_of_windows_keeps_the_source_times_in_every_snapshot():
    observed = []

    @hg.compute_node
    def read(windows: hg.TSL[hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN], hg.Size[1]]) -> hg.TS[int]:
        window = windows[0]
        observed.append((tuple(window.value_times), window.window_delta["replacement"]))
        return len(window)

    @hg.graph
    def app(trigger: hg.SIGNAL, values: hg.TS[int]) -> hg.TS[int]:
        windows = hg.TSL.from_ts(hg.to_window(values, 3 * hg.MIN_TD, timedelta(0)))
        return read(hg.sample(trigger, windows))

    assert hg.eval_node(app, [None, None, True, None, True], [4, 7]) == [None, None, 2, None, 1]
    first = {"value": 4, "time": hg.MIN_ST}
    second = {"value": 7, "time": hg.MIN_ST + hg.MIN_TD}
    assert observed == [
        ((first["time"], second["time"]), [first, second]),
        ((second["time"],), [second]),
    ]


def test_sampling_a_partial_plain_list_withdraws_and_recovers_its_first_slot():
    pair = hg.TSL[hg.TS[int], hg.Size[2]]

    @hg.compute_node
    def publish(phase: hg.TS[int], _output: hg.TSL = None) -> pair:
        if phase.value == 0:
            return (4, 9)
        if phase.value == 1:
            _output[0].invalidate()
        else:
            return {0: 6}

    @hg.compute_node
    def first(values: pair) -> hg.TS[int]:
        return values[0].value if values[0].valid else -1

    @hg.graph
    def app(trigger: hg.SIGNAL, phase: hg.TS[int]) -> hg.TS[int]:
        return first(hg.sample(trigger, publish(phase)))

    assert hg.eval_node(app, [True, None, True, None, True], [0, 1, None, 2]) == [4, None, -1, None, 6]


def test_eval_node_window_input_replays_its_authored_quiet_interval():
    period = hg.WindowSize[2 * hg.MIN_TD]
    minimum = hg.WindowSize[timedelta(0)]

    @hg.compute_node
    def read(window: hg.TSW[int, period, minimum]) -> hg.TS[int]:
        return sum(window.value)

    # The dense harness normalizes the legacy arrivals into timestamped deltas.
    # The second entry evicts the first; the replay owns both publication times.
    assert hg.eval_node(read, [7, None, None, None, None, 9]) == [7, None, None, None, None, 9]


@pytest.mark.parametrize("operator, release", [("throttle", 5), ("proxy_lag", 5), ("gate", 5)])
def test_buffered_window_releases_one_snapshot_with_the_last_surviving_sample(operator, release):
    samples = []

    @hg.compute_node
    def read(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN]) -> hg.TS[int]:
        samples.append((window.last_modified_time, window.window_delta))
        return len(window)

    @hg.graph
    def app(value: hg.TS[int], pulse: hg.TS[bool], opened: hg.TS[bool]) -> hg.TS[int]:
        window = hg.to_window(value, 2 * hg.MIN_TD, timedelta(0))
        if operator == "throttle":
            return read(hg.throttle(window, 5 * hg.MIN_TD, delay_first_tick=True))
        if operator == "proxy_lag":
            return read(hg.lag(window, 1, pulse))
        return read(hg.gate(opened, window, -1))

    # 3 arrives at t0 and leaves at t3. 7 arrives at t4. The buffered
    # operator releases once after all three events, while 7 is still held.
    result = hg.eval_node(app, [3, None, None, None, 7],
                          [True, None, None, None, None, True, None, None, None, True],
                          [False, None, None, None, None, True])
    assert result[:release + 1] == [None] * release + [1]
    time, first = samples[0]
    assert time == hg.MIN_ST + release * hg.MIN_TD
    assert first["replacement"] == [{"value": 7, "time": hg.MIN_ST + 4 * hg.MIN_TD}]
    assert [size for size in result if size is not None] == [1, 0]


def test_a_lag_with_a_shrinking_period_releases_every_window_change():
    samples = []

    @hg.compute_node
    def read(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN]) -> hg.TS[int]:
        samples.append(list(window.value))
        return len(window)

    @hg.graph
    def app(value: hg.TS[int], delay: hg.TS[timedelta]) -> hg.TS[int]:
        return read(hg.lag(hg.to_window(value, 2 * hg.MIN_TD, timedelta(0)), delay))

    # 3 arrives at t0 and leaves at t3; 7 arrives at t4 and leaves at t7. The
    # period is 6, then 3 from t3 and 2 from t4.
    result = hg.eval_node(app, [3, None, None, None, 7],
                          [6 * hg.MIN_TD, None, None, 3 * hg.MIN_TD, 2 * hg.MIN_TD])
    assert result == [None, None, None, 1, None, 0, 1, None, None, 0]
    assert samples == [[3], [], [7], []]


_TwoMicrosecondWindow = hg.TSW[int, hg.WindowSize[2 * hg.MIN_TD], hg.WindowSize[timedelta(0)]]
_KeyedWindows = hg.TSD[str, _TwoMicrosecondWindow]


@hg.compute_node
def _append_keyed_sample(value: hg.TS[int]) -> _KeyedWindows:
    return {"live": value.value}


@hg.compute_node
def _keyed_window_size(windows: _KeyedWindows) -> hg.TS[int]:
    return len(windows["live"].value)


@hg.graph
def _keyed_window_graph(value: hg.TS[int]) -> hg.TS[int]:
    return _keyed_window_size(_append_keyed_sample(value))


def test_late_realtime_window_evaluates_each_scheduled_departure_at_its_logical_time():
    # Start in the wall clock's past so the executor is already late for
    # both departures. No sleeps or wall-clock tolerance enter the assertion.
    start = hg.MIN_ST
    trace = hg.eval_node(_keyed_window_graph, [7, 2], __run_mode__=hg.EvaluationMode.REAL_TIME,
                         __start_time__=start, __end_time__=start + 6 * hg.MIN_TD)
    assert trace == [1, 2, None, 1, 0]


def test_recreating_a_mapped_graph_schedules_only_its_new_dynamic_windows():
    @hg.graph
    def desks(values: hg.TSD[str, hg.TS[int]]) -> hg.TSD[str, hg.TS[int]]:
        return hg.map_(_keyed_window_graph, values)

    # The removed desk's old deadline at 3 is quiet. Its replacement, born
    # at 2 with a fresh history, delivers its own quiet departure at 5.
    assert hg.eval_node(desks, [{"desk": 7}, {"desk": hg.REMOVE}, {"desk": 9}]) == [
        {"desk": 1}, {"desk": hg.REMOVE}, {"desk": 1}, None, None, {"desk": 0},
    ]


@pytest.mark.parametrize("run_mode", [hg.EvaluationMode.SIMULATION, hg.EvaluationMode.REAL_TIME])
def test_window_removal_is_readable_by_after_graph_observers_and_its_copy_outlives_the_run(run_mode):
    snapshots = []
    owners = set()

    class InspectWindow(hg.EvaluationLifeCycleObserver):
        def on_after_graph_evaluation(self, graph):
            for node in graph.nodes:
                if node.node_id in owners:
                    change = node.output.window_delta
                    if change and change["removed"]:
                        snapshots.append(change)

    @hg.compute_node
    def owner(value: hg.TS[int], node: hg.NODE = None) -> _TwoMicrosecondWindow:
        owners.add(node.node_id)
        return value.value

    @hg.compute_node
    def size(window: _TwoMicrosecondWindow) -> hg.TS[int]:
        return len(window)

    @hg.graph
    def app(value: hg.TS[int]) -> hg.TS[int]:
        return size(owner(value))

    assert hg.eval_node(app, [4, 5], __run_mode__=run_mode, __start_time__=hg.MIN_ST,
                        __end_time__=hg.MIN_ST + 6 * hg.MIN_TD, __observers__=[InspectWindow()]) == [
        1, 2, None, 1, 0,
    ]
    assert [change["removed"] for change in snapshots] == [
        [{"value": 4, "time": hg.MIN_ST}], [{"value": 5, "time": hg.MIN_ST + hg.MIN_TD}],
    ]


def test_releasing_a_completed_run_twice_preserves_its_recorded_fixed_window_eviction():
    import _hgraph

    window = hg.TSW[int, hg.WindowSize[1], hg.WindowSize[1]]
    wiring = _hgraph.Wiring()
    source = wiring.wire("replay", ("entries",), {}, output_type=window.handle)
    wiring.set_replay("entries", [4, 9], window.handle)
    wiring.wire("record", (source, "prices"), {})
    run = wiring.run()
    captured = run.recorded("prices")[1]
    run.release_completed_step()
    run.release_completed_step()

    # Both the independent Python object and a new read of the stored record
    # still describe the sample that left the fixed-count window.
    expected = [{"value": 4, "time": hg.MIN_ST}]
    assert captured["removed"] == expected
    assert run.recorded("prices")[1]["removed"] == expected
    assert list(captured["added"]) == [9]


def test_fixed_window_departure_copies_keep_their_original_values_and_times_after_ring_wraps():
    departures = []

    @hg.compute_node
    def observe(window: hg.TSW[int, hg.WINDOW_SIZE, hg.WINDOW_SIZE_MIN]) -> hg.TS[tuple[int, ...]]:
        change = window.window_delta
        if change["removed"]:
            departures.append(change)
        return tuple(window.value)

    @hg.graph
    def rolling(value: hg.TS[int]) -> hg.TS[tuple[int, ...]]:
        return observe(hg.to_window(value, 2, 1))

    assert hg.eval_node(rolling, [10, 20, 30, 40, 50, 60]) == [
        (10,), (10, 20), (20, 30), (30, 40), (40, 50), (50, 60),
    ]
    assert [change["removed"] for change in departures] == [
        [{"value": value, "time": hg.MIN_ST + offset * hg.MIN_TD}]
        for offset, value in enumerate((10, 20, 30, 40))
    ]


def test_failed_python_window_replacement_leaves_published_contents_intact():
    import pytest

    def _run(size, min_size):
        window_tp = hg.TSW[int, size, min_size]
        window_out_tp = hg.TSW_OUT[int, size, min_size]

        @hg.compute_node
        def producer(cmd: hg.TS[str], _output: window_out_tp = None) -> window_tp:
            if cmd.value == "seed":
                _output.replace_samples([1, 2])
            elif cmd.value == "bad_type":
                with pytest.raises((TypeError, RuntimeError)):
                    _output.value = [9, "bad"]
            elif cmd.value == "bad_none":
                with pytest.raises((TypeError, RuntimeError, ValueError)):
                    _output.replace_samples([9, None])
            elif cmd.value == "valid":
                _output.replace_samples([5, 6])

        @hg.compute_node(valid=("w",))
        def observe(w: window_tp, probe: hg.SIGNAL) -> hg.TS[tuple[int, ...]]:
            return tuple(w.value)

        @hg.graph
        def app(cmd: hg.TS[str], probe: hg.SIGNAL) -> hg.TS[tuple[int, ...]]:
            return observe(producer(cmd), probe)

        assert hg.eval_node(
            app,
            ["seed", "bad_type", "bad_none", "valid"],
            [True, True, True, True],
            __end_time__=hg.MIN_ST + 4 * hg.MIN_TD,
        ) == [(1, 2), (1, 2), (1, 2), (5, 6)]

    _run(hg.WindowSize[3], hg.WindowSize[1])
    _run(hg.WindowSize[10 * hg.MIN_TD], hg.WindowSize[hg.MIN_TD])


def test_sampled_collection_children_keep_delta_values_in_tsl_and_tsb_deltas():
    class PairSchema(hg.TimeSeriesSchema):
        a: hg.TSL[hg.TS[int], hg.Size[2]]
        b: hg.TS[int]

    @hg.compute_node(valid=("items", "bundle"))
    def read_deltas(
        items: hg.TSL[hg.TSL[hg.TS[int], hg.Size[2]], hg.Size[2]],
        bundle: hg.TSB[PairSchema],
    ) -> hg.TS[tuple[object, object]]:
        return (items.delta_value, bundle.delta_value)

    @hg.graph
    def app(
        select_right: hg.TS[bool],
        left: hg.TSL[hg.TS[int], hg.Size[2]],
        right: hg.TSL[hg.TS[int], hg.Size[2]],
        sibling: hg.TSL[hg.TS[int], hg.Size[2]],
        sibling_scalar: hg.TS[int],
    ) -> hg.TS[tuple[object, object]]:
        selected = hg.if_then_else(select_right, right, left)
        items = hg.TSL.from_ts(selected, sibling)
        bundle = hg.TSB[PairSchema].from_ts(a=selected, b=sibling_scalar)
        return read_deltas(items, bundle)

    out = hg.eval_node(
        app,
        [False, True],
        [(1, 2)],
        [(10, 20), {0: 11}],
        [(3, 4), (5, 6), (9, 10)],
        [7, 8],
    )
    assert out == [
        ({0: {0: 1, 1: 2}, 1: {0: 3, 1: 4}}, {"a": {0: 1, 1: 2}, "b": 7}),
        ({0: {0: 11, 1: 20}, 1: {0: 5, 1: 6}}, {"a": {0: 11, 1: 20}, "b": 8}),
        ({1: {0: 9, 1: 10}}, None),
    ]
