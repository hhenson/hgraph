import pytest

from hgraph import (
    CLOCK, IN_MEMORY, MIN_DT, MIN_ST, MIN_TD, REF, REMOVE, STATE, TS, TSB, TSD, TSL, TSLDelta, TSS,
    GlobalState, Removed, Size, TimeSeriesReference, TimeSeriesSchema,
    compute_node, const, eval_node, graph, map_, record, replay, set_record_replay_config, sink_node, ts_schema,
)


Growing = TSL[TS[int], Size[-1]]
Fixed = TSL[TS[int], Size[2]]


@pytest.mark.parametrize("first", [(), TSLDelta(size_modified=0)], ids=["whole", "sparse"])
def test_empty_growing_list_publications_and_size_only_changes(first):
    edits = [first, TSLDelta(size_modified=0), (), (), TSLDelta(size_modified=2),
             (10, 20), TSLDelta(removed=(0, 1)), ()]
    observed = []

    @compute_node
    def publish(step: TS[int]) -> Growing:
        return edits[step.value]

    @compute_node(valid=())
    def inspect(items: Growing, step: TS[int]) -> TS[int]:
        observed.append((items.valid, items.all_valid, items.modified, len(items),
                         tuple(child.valid for child in items.values()),
                         tuple(sorted(items.removed_keys())), items.size_modified))
        return step.value

    @graph
    def run(step: TS[int]) -> TS[int]:
        return inspect(publish(step), step)

    assert eval_node(run, list(range(len(edits)))) == list(range(len(edits)))
    assert observed == [
        (True, True, True, 0, (), (), None),
        (True, True, False, 0, (), (), None),
        (True, True, False, 0, (), (), None),
        (True, True, False, 0, (), (), None),
        (False, False, False, 2, (False, False), (), 2),
        (True, True, True, 2, (True, True), (), None),
        (False, False, False, 2, (False, False), (0, 1), None),
        (True, True, True, 0, (), (0, 1), 0),
    ]


def test_typed_replay_keeps_empty_publications_and_skips_noop_sparse_edits():
    @graph
    def identity(items: Growing) -> Growing:
        return items

    edits = [(), (), TSLDelta(size_modified=0), TSLDelta(), None, (), (1,), (), ()]
    assert eval_node(identity, edits) == [
        TSLDelta(), None, None, None, None, None,
        TSLDelta({0: 1}, size_modified=1), TSLDelta(removed={0}, size_modified=0), None,
    ]


def test_sparse_recording_replays_initial_empty_and_truncation_at_their_original_times():
    @compute_node
    def publish(step: TS[int]) -> Growing:
        return [(), TSLDelta(size_modified=0), (), (7,), (), ()][step.value]

    @graph
    def write(step: TS[int]) -> None:
        record(publish(step), "items", recordable_id="growing")

    observed = []

    @sink_node
    def inspect(items: Growing, clock: CLOCK = None):
        observed.append((clock.evaluation_time, len(items)))

    @graph
    def read() -> None:
        inspect(replay("items", Growing, recordable_id="growing"))

    with GlobalState():
        set_record_replay_config(IN_MEMORY)
        eval_node(write, list(range(6)))
        eval_node(read, __end_time__=MIN_ST + 6 * MIN_TD)
    assert observed == [(MIN_ST, 0), (MIN_ST + 3 * MIN_TD, 1), (MIN_ST + 4 * MIN_TD, 0)]


def test_growing_list_sequential_final_clear_exposes_only_the_current_removal():
    expected = [
        (True, True, (), TSLDelta({0: 10, 1: 20}, size_modified=2)),
        (True, True, (0,), TSLDelta(removed={0})),
        (False, False, (1,), None),
        (False, False, (), None),
    ]

    @compute_node
    def publish(step: TS[int]) -> Growing:
        return [(10, 20), {0: REMOVE}, {1: REMOVE}, None][step.value]

    @compute_node(valid=("step",), active=("step",))
    def inspect(items: Growing, step: TS[int]) -> TS[int]:
        valid, modified, removed, delta = expected[step.value]
        assert items.valid is valid
        assert items.modified is modified
        assert tuple(items.removed_keys()) == removed
        assert items.delta_value == delta
        return step.value

    @graph
    def run(step: TS[int]) -> TS[int]:
        return inspect(publish(step), step)

    assert eval_node(run, [0, 1, 2, 3]) == [0, 1, 2, 3]


def test_clearing_the_final_fixed_position_keeps_the_extent_and_loses_the_value():
    @compute_node
    def publish(step: TS[int]) -> Fixed:
        return [(10, 20), {0: REMOVE, 1: REMOVE}, {1: 5}][step.value]

    @compute_node(valid=())
    def inspect(items: Fixed) -> TS[tuple[bool, bool, bool, bool]]:
        return items.valid, items.all_valid, items[0].valid, items[1].valid

    @graph
    def run(step: TS[int]) -> TS[tuple[bool, bool, bool, bool]]:
        return inspect(publish(step))

    assert eval_node(run, [0, 1, 2]) == [
        (True, True, True, True), (False, False, False, False), (True, False, False, True),
    ]


@pytest.mark.parametrize("schema", [Growing, Fixed], ids=["growing", "fixed"])
def test_held_extent_and_public_clock_agree_on_live_and_replayed_list_inputs(schema):
    edits = [TSLDelta(size_modified=2) if schema is Growing else {},
             {1: 20}, {0: 10}, {1: REMOVE}, {0: REMOVE}, None,
             TSLDelta(size_modified=2) if schema is Growing else {}, {1: 30}]
    observations = []

    @compute_node
    def publish(step: TS[int]) -> schema:
        return edits[step.value]

    @compute_node(active=("clock",), valid=("clock",))
    def read(items: schema, clock: TS[int]) -> TS[int]:
        root = (items.valid, items.modified, items.last_modified_time, items.delta_value is None)
        owner = items.output
        assert root == (owner.valid, owner.modified, owner.last_modified_time, owner.delta_value is None)
        observations.append((root, len(items), tuple(child.value if child.valid else None for child in items.values())))
        if not items.valid:
            assert items.value is None and owner.value is None
        return clock.value

    @graph
    def live(step: TS[int]) -> TS[int]:
        return read(publish(step), step)

    clock = list(range(len(edits)))
    eval_node(live, clock)
    missing = (False, False, MIN_DT, True)
    def publication(step):
        return (True, True, MIN_ST + step * MIN_TD, False)

    expected = [(missing, 2, (None, None)), (publication(1), 2, (None, 20)),
                (publication(2), 2, (10, 20)), (publication(3), 2, (10, None)),
                (missing, 2, (None, None)), (missing, 2, (None, None)),
                (missing, 2, (None, None)), (publication(7), 2, (None, 30))]
    assert observations == expected
    observations.clear()
    eval_node(read, edits, clock)
    assert observations == expected


@pytest.mark.parametrize("schema", [Growing, Fixed], ids=["growing", "fixed"])
def test_whole_invalidation_suppresses_modification_on_a_passive_direct_peer(schema):
    seen = []

    @compute_node
    def produce(clock: TS[int], _output: schema = None) -> schema:
        if clock.value == 0: return (3, 5)
        if clock.value == 1: _output.invalidate()

    @compute_node(active=("clock",), valid=("clock",))
    def inspect(items: schema, clock: TS[int]) -> TS[int]:
        seen.append((items.valid, items.modified, items.last_modified_time,
                     items.output.modified, len(items), tuple(items.removed_keys())))
        return clock.value

    @graph
    def run(clock: TS[int]) -> TS[int]:
        return inspect(produce(clock), clock)

    eval_node(run, [0, 1, 2])
    empty_extent = 0 if schema is Growing else 2
    assert seen == [(True, True, MIN_ST, True, 2, ()),
                    (False, False, MIN_DT, False, empty_extent, ()),
                    (False, False, MIN_DT, False, empty_extent, ())]


@pytest.mark.parametrize("schema", [Growing, Fixed], ids=["growing", "fixed"])
def test_withdrawing_a_list_reference_reports_the_detached_route_once(schema):
    @compute_node(active=("selected",), valid=("selected",))
    def choose(selected: TS[bool], source: REF[schema]) -> REF[schema]:
        return source.value if selected.value else TimeSeriesReference.make()

    @compute_node(active=("clock",), valid=("clock",))
    def inspect(clock: TS[int], items: schema) -> TS[tuple[bool, bool, tuple[int, ...]]]:
        return items.valid, items.modified, tuple(items.removed_keys())

    @graph
    def run(clock: TS[int], selected: TS[bool], source: schema) -> TS[tuple[bool, bool, tuple[int, ...]]]:
        return inspect(clock, choose(selected, source))

    assert eval_node(run, [0, 1, 2, 3], [True, False, None, True], [(1, 2)]) == [
        (True, True, ()), (False, False, ()), (False, False, ()), (True, True, ()),
    ]


class ListField(TimeSeriesSchema):
    items: Growing


@pytest.mark.parametrize("parent,key", [
    (TSB[ListField], "items"), (TSD[str, Growing], "items"),
    (TSL[Growing, Size[2]], 0), (TSL[Growing, Size[-1]], 0),
], ids=["bundle", "dictionary", "fixed-list", "growing-list"])
def test_recorded_vacant_child_keeps_its_extent_until_it_republishes(parent, key):
    edits = [{key: (2,)}, {key: {0: REMOVE}}, {key: TSLDelta(size_modified=3)}, None, {key: {2: 7}}]
    if key == 0:
        edits[0][1] = (19,)  # Keep the enclosing list live while its first position is vacant.
    states = []

    @compute_node
    def publish(clock: TS[int]) -> parent:
        return edits[clock.value]

    @compute_node(active=("clock",), valid=("clock",))
    def inspect(clock: TS[int], holder: parent) -> TS[int]:
        child = holder[key]
        states.append((child.valid, child.modified, tuple(item.value if item.valid else None for item in child.values())))
        return clock.value

    @graph
    def live(clock: TS[int]) -> TS[int]:
        holder = publish(clock)
        record(holder, "holder", recordable_id="nested-list")
        return inspect(clock, holder)

    @graph
    def recorded(clock: TS[int]) -> TS[int]:
        return inspect(clock, replay("holder", parent, recordable_id="nested-list"))

    clock = list(range(len(edits)))
    expected = [(True, True, (2,)), (False, False, (None,)), (False, False, (None, None, None)),
                (False, False, (None, None, None)), (True, True, (None, None, 7))]
    with GlobalState():
        set_record_replay_config(IN_MEMORY)
        for node, args in [(live, (clock,)), (recorded, (clock,)), (inspect, (clock, edits))]:
            states.clear()
            assert eval_node(node, *args) == clock
            assert states == expected


def test_recorded_dictionary_removes_vacant_list_keys_and_accepts_their_reinsertion():
    book = TSD[str, Growing]
    edits = [
        {"hold": (1,), "holes": TSLDelta(size_modified=2)},
        {"hold": {0: REMOVE}}, {"hold": REMOVE, "holes": REMOVE}, None,
        {"hold": (), "holes": {0: 9}},
    ]
    states = []

    @compute_node
    def publish(clock: TS[int]) -> book:
        return edits[clock.value]

    @compute_node(active=("clock",), valid=("clock",))
    def inspect(clock: TS[int], items: book) -> TS[int]:
        states.append({key: (items[key].valid, len(items[key])) for key in items.keys()})
        return clock.value

    @graph
    def live(clock: TS[int]) -> TS[int]:
        items = publish(clock)
        record(items, "book", recordable_id="vacant-keys")
        return inspect(clock, items)

    @graph
    def recorded(clock: TS[int]) -> TS[int]:
        return inspect(clock, replay("book", book, recordable_id="vacant-keys"))

    clock = list(range(len(edits)))
    expected = [{"hold": (True, 1), "holes": (False, 2)}, {"hold": (False, 1), "holes": (False, 2)},
                {}, {}, {"hold": (True, 0), "holes": (True, 1)}]
    with GlobalState():
        set_record_replay_config(IN_MEMORY)
        for node, args in [(live, (clock,)), (recorded, (clock,)), (inspect, (clock, edits))]:
            states.clear()
            assert eval_node(node, *args) == clock
            assert states == expected


@pytest.mark.parametrize(("index", "expected"), [
    (1, [2, -1, -1, 7]),
    (-2, [2, -1, -1, 1]),
])
def test_growing_list_selection_follows_the_current_extent(index, expected):
    @compute_node(valid=())
    def inspect(selected: TS[int], clock: TS[int]) -> TS[int]:
        return selected.value if selected.valid else -1

    @graph
    def run(items: Growing, clock: TS[int]) -> TS[int]:
        return inspect(items[index], clock)

    assert eval_node(run, [(1, 2, 3), TSLDelta(size_modified=1), None, {1: 7}], [0, 1, 2, 3]) == expected


@pytest.mark.parametrize("form", ["node", "annotated graph", "unannotated graph"])
def test_mapped_list_sink_retires_each_dropped_child_and_starts_a_fresh_one(form):
    starts, evaluations, stops = [], [], []

    @sink_node
    def observe(ndx: TS[int], item: TS[int], state: STATE = None):
        evaluations.append((state.identity, ndx.value, item.value))
        state.position = ndx.value

    @observe.start
    def start(state: STATE = None):
        state.identity = len(starts)
        starts.append(state.identity)

    @observe.stop
    def stop(state: STATE = None, clock: CLOCK = None):
        stops.append((state.identity, state.position, clock.evaluation_time))

    @graph
    def annotated(ndx: TS[int], item: TS[int]) -> None:
        observe(ndx, item)

    @graph
    def unannotated(ndx: TS[int], item: TS[int]):
        observe(ndx, item)

    body = {"node": observe, "annotated graph": annotated, "unannotated graph": unannotated}[form]

    @graph
    def run(items: Growing) -> Growing:
        assert map_(body, items) is None
        return items

    # Withdrawing every value keeps its slots. A later structural shrink
    # still retires the two dropped graphs while the list has no current value.
    eval_node(run, [(10, 20, 30), TSLDelta(removed=(0, 1, 2)),
                    TSLDelta(size_modified=1), {1: 40}, {0: 50}])
    identities = {value: (identity, pos) for identity, pos, value in evaluations}
    assert len(evaluations) == 5
    assert {value: pos for value, (_, pos) in identities.items()} == {10: 0, 20: 1, 30: 2, 40: 1, 50: 0}
    assert identities[10] == identities[50]
    assert len(starts) == 4
    assert {identities[v][0] for v in (10, 20, 30, 40)} == set(starts)
    retired = {(identity, pos) for identity, pos, when in stops if when == MIN_ST + 2 * MIN_TD}
    surviving = {(identity, pos) for identity, pos, when in stops if when > MIN_ST + 2 * MIN_TD}
    assert retired == {identities[20], identities[30]}
    assert surviving == {identities[10], identities[40]}
    assert len(stops) == 4


def test_unannotated_value_returning_graph_still_produces_a_mapped_list():
    @graph
    def twice(item: TS[int]):
        return item + item

    @graph
    def run(items: Growing) -> Growing:
        return map_(twice, items)

    assert eval_node(run, [(2, 3)]) == [TSLDelta({0: 4, 1: 6}, size_modified=2)]


def test_fixed_zero_tsl_build_empty_publication_and_bounds():
    FixedEmpty = TSL[TS[int], Size[0]]
    assert FixedEmpty.handle.is_tsl
    assert FixedEmpty.handle.is_fixed_tsl
    assert FixedEmpty.handle.fixed_size == 0

    observed = []

    @compute_node
    def publish(step: TS[int]) -> FixedEmpty:
        return [(), [], {}, TSLDelta(), None][step.value]

    @compute_node(valid=())
    def inspect(items: FixedEmpty, step: TS[int]) -> TS[int]:
        observed.append((items.valid, items.all_valid, items.modified, len(items), items.value))
        with pytest.raises(IndexError):
            _ = items[0]
        return step.value

    @graph
    def run(step: TS[int]) -> TS[int]:
        return inspect(publish(step), step)

    assert eval_node(run, list(range(5))) == list(range(5))
    assert observed == [
        (True, True, True, 0, ()),
        (True, True, False, 0, ()),
        (True, True, False, 0, ()),
        (True, True, False, 0, ()),
        (True, True, False, 0, ()),
    ]

    @graph
    def identity(items: FixedEmpty) -> FixedEmpty:
        return items

    assert eval_node(identity, [(), (), TSLDelta(), None]) == [TSLDelta(), None, None, None]

    # Bounds enforcement: out-of-range element updates, removals, resizes, and non-empty sequences fail.
    for bad in [(1,), (None,), {0: 1}, {0: REMOVE}, TSLDelta(size_modified=0), TSLDelta(size_modified=1)]:
        with pytest.raises((IndexError, ValueError)):
            eval_node(identity, [bad])


def test_fixed_zero_tsl_map_valid_consumer_and_tsl_port_in_graph():
    FixedEmpty = TSL[TS[int], Size[0]]

    @compute_node
    def add_one(value: TS[int]) -> TS[int]:
        return value.value + 1

    @compute_node
    def valid_consumer(items: FixedEmpty, tick: TS[int]) -> TS[int]:
        assert items.valid
        assert len(items) == 0
        assert items.value == ()
        return tick.value

    @graph
    def run_map(items: FixedEmpty, tick: TS[int]) -> TS[int]:
        mapped = map_(add_one, items)
        return valid_consumer(mapped, tick)

    assert eval_node(run_map, [(), ()], [10, 20]) == [10, 20]

    # Zero-port tsl_port wired inside a graph builds cleanly as a non-peered empty list.
    @compute_node(valid=())
    def inspect_port(items: FixedEmpty, tick: TS[int]) -> TS[int]:
        assert len(items) == 0
        assert not items.valid
        with pytest.raises(IndexError):
            _ = items[0]
        return tick.value

    @graph
    def run_port(tick: TS[int]) -> TS[int]:
        empty_port = FixedEmpty.from_ts()
        return inspect_port(empty_port, tick)

    assert eval_node(run_port, [7]) == [7]


def test_zero_sized_elements_in_non_empty_and_growing_outer_lists():
    FixedEmpty = TSL[TS[int], Size[0]]
    OuterFixed = TSL[FixedEmpty, Size[2]]
    OuterGrowing = TSL[FixedEmpty, Size[-1]]

    class EmptyBundle(TimeSeriesSchema):
        pass

    OuterEmptyBundle = TSL[TSB[EmptyBundle], Size[2]]

    @graph
    def id_fixed(items: OuterFixed) -> OuterFixed:
        return items

    @compute_node
    def read_fixed(items: OuterFixed) -> TS[int]:
        assert len(items) == 2
        assert items.value == ((), ())
        return int(items[0].valid) + 2 * int(items[1].valid)

    assert eval_node(id_fixed, [{0: ()}, {1: ()}]) == [TSLDelta({0: TSLDelta()}), TSLDelta({1: TSLDelta()})]
    assert eval_node(read_fixed, [{0: (), 1: ()}]) == [3]

    @graph
    def id_growing(items: OuterGrowing) -> OuterGrowing:
        return items

    @compute_node
    def read_growing(items: OuterGrowing) -> TS[int]:
        assert len(items.value) == len(items)
        return len(items)

    assert eval_node(id_growing, [(), ((),), {1: ()}]) == [
        TSLDelta(),
        TSLDelta({0: TSLDelta()}, size_modified=1),
        TSLDelta({1: TSLDelta()}, size_modified=2),
    ]
    assert eval_node(read_growing, [(), ((),), {1: ()}]) == [0, 1, 2]

    @graph
    def id_empty_tsb(items: OuterEmptyBundle) -> OuterEmptyBundle:
        return items

    @compute_node
    def read_empty_tsb(items: OuterEmptyBundle) -> TS[int]:
        assert len(items) == 2
        return int(items[0].valid) + 2 * int(items[1].valid)

    assert eval_node(id_empty_tsb, [{0: {}}, {1: {}}]) == [TSLDelta({0: {}}), TSLDelta({1: {}})]
    assert eval_node(read_empty_tsb, [{0: {}, 1: {}}]) == [3]


def test_dynamic_tsl_map_forwards_a_shrink_that_leaves_the_nested_list_vacant():
    nested = TSL[Growing, Size[-1]]
    observed = []

    @graph
    def identity(item: Growing) -> Growing:
        return item

    @sink_node
    def observe(items: nested):
        observed.append((items.value, items.delta_value, items.size_modified, len(items[1])))

    @graph
    def run(items: nested) -> nested:
        result = map_(identity, items)
        observe(result)
        return result

    edits = [((4,), TSLDelta({1: 9}, size_modified=2)), {1: TSLDelta(size_modified=1)}, {1: {0: 12}}]
    shrink = TSLDelta({1: TSLDelta(removed={1}, size_modified=1)})
    update = TSLDelta({1: TSLDelta({0: 12})})
    assert eval_node(run, edits)[1:] == [shrink, update]
    assert observed[1:] == [(((4,), None), shrink, None, 1), (((4,), (12,)), update, None, 1)]


def test_dynamic_tsl_map_forwards_boundary_outputs_and_key_sets():
    @graph
    def identity_child(item: TS[int]) -> TS[int]:
        return item

    @graph
    def index_child(ndx: TS[int], item: TS[int]) -> TS[int]:
        del item
        return ndx

    @graph
    def broadcast_child(item: TS[int], shared: TS[int]) -> TS[int]:
        del item
        return shared

    @graph
    def key_set_child(d: TSD[str, TS[int]]) -> TSS[str]:
        return d.key_set

    @graph
    def map_identity(items: Growing) -> Growing:
        return map_(identity_child, items)

    @graph
    def map_index(items: Growing) -> Growing:
        return map_(index_child, items)

    @graph
    def map_broadcast(items: Growing, shared: TS[int]) -> Growing:
        return map_(broadcast_child, items, shared)

    @graph
    def map_key_sets(items: TSL[TSD[str, TS[int]], Size[-1]]) -> TSL[TSS[str], Size[-1]]:
        return map_(key_set_child, items)

    edits = [
        (1, 2),
        {0: 10},
        TSLDelta({2: 30}, size_modified=3),
        TSLDelta(removed=(1, 2), size_modified=1),
        TSLDelta(removed=(0,), size_modified=0),
        (40,),
    ]
    assert eval_node(map_identity, edits) == [
        TSLDelta({0: 1, 1: 2}, size_modified=2),
        TSLDelta({0: 10}),
        TSLDelta({2: 30}, size_modified=3),
        TSLDelta(removed=(1, 2), size_modified=1),
        TSLDelta(removed=(0,), size_modified=0),
        TSLDelta({0: 40}, size_modified=1),
    ]
    assert eval_node(map_identity, [(4, 9), {1: REMOVE}, {1: 12}, TSLDelta(size_modified=1)]) == [
        TSLDelta({0: 4, 1: 9}, size_modified=2),
        TSLDelta(removed={1}),
        TSLDelta({1: 12}),
        TSLDelta(removed={1}, size_modified=1),
    ]

    assert eval_node(
        map_index,
        [(10, 20), {0: 99}, TSLDelta({2: 30}, size_modified=3), TSLDelta(removed=(1, 2), size_modified=1)],
    ) == [
        TSLDelta({0: 0, 1: 1}, size_modified=2),
        None,
        TSLDelta({2: 2}, size_modified=3),
        TSLDelta(removed=(1, 2), size_modified=1),
    ]

    assert eval_node(
        map_broadcast,
        [(1,), TSLDelta({1: 2}, size_modified=2), None, TSLDelta(removed=(1,), size_modified=1)],
        [100, None, 200, None],
    ) == [
        TSLDelta({0: 100}, size_modified=1),
        TSLDelta({1: 100}, size_modified=2),
        TSLDelta({0: 200, 1: 200}),
        TSLDelta(removed=(1,), size_modified=1),
    ]

    assert eval_node(
        map_key_sets,
        [
            ({"a": 1, "b": 2},),
            {0: {"a": 10}},
            TSLDelta({0: {"b": REMOVE}, 1: {"c": 3}}, size_modified=2),
            TSLDelta(removed=(1,), size_modified=1),
        ],
    ) == [
        TSLDelta({0: {"a", "b"}}, size_modified=1),
        None,
        TSLDelta({0: {Removed("b")}, 1: {"c"}}, size_modified=2),
        TSLDelta(removed=(1,), size_modified=1),
    ]
    assert eval_node(map_key_sets, [({"a": 4}, {"b": 9}), {1: REMOVE}, {1: {"c": 12}}]) == [
        TSLDelta({0: {"a"}, 1: {"b"}}, size_modified=2),
        TSLDelta(removed={1}),
        TSLDelta({1: {"c"}}),
    ]


def test_dynamic_tsl_and_tsd_map_with_fixed_empty_direct_and_structural_child_outputs():
    FixedEmpty = TSL[TS[int], Size[0]]
    OuterGrowing = TSL[FixedEmpty, Size[-1]]

    class MappedWithFlag(TimeSeriesSchema):
        mapped: FixedEmpty
        flag: TS[int]

    class MappedOnly(TimeSeriesSchema):
        mapped: FixedEmpty

    @compute_node
    def add_one(value: TS[int]) -> TS[int]:
        return value.value + 1

    @graph
    def direct_child(v: FixedEmpty) -> FixedEmpty:
        return map_(add_one, v)

    @graph
    def structural_with_flag_child(v: FixedEmpty) -> TSB[MappedWithFlag]:
        return TSB[MappedWithFlag].from_ts(mapped=map_(add_one, v), flag=const(7))

    @graph
    def structural_only_child(v: FixedEmpty) -> TSB[MappedOnly]:
        return TSB[MappedOnly].from_ts(mapped=map_(add_one, v))

    @graph
    def map_direct_growing(items: OuterGrowing) -> OuterGrowing:
        return map_(direct_child, items)

    @graph
    def map_structural_growing(items: OuterGrowing) -> TSL[TSB[MappedWithFlag], Size[-1]]:
        return map_(structural_with_flag_child, items)

    @compute_node
    def read_direct_len(items: OuterGrowing) -> TS[int]:
        assert len(items.value) == len(items)
        return len(items)

    @graph
    def map_direct_len(items: OuterGrowing) -> TS[int]:
        return read_direct_len(map_(direct_child, items))

    growing_inputs = [
        (),
        ((),),
        {0: ()},
        {1: ()},
        TSLDelta(removed=(0, 1), size_modified=0),
    ]
    assert eval_node(map_direct_growing, growing_inputs) == [
        TSLDelta(),
        TSLDelta({0: TSLDelta()}, size_modified=1),
        None,
        TSLDelta({1: TSLDelta()}, size_modified=2),
        TSLDelta(removed=(0, 1), size_modified=0),
    ]
    assert eval_node(map_direct_len, [(), ((),), {0: ()}, {1: ()}]) == [0, 1, None, 2]

    assert eval_node(map_structural_growing, growing_inputs) == [
        TSLDelta(),
        TSLDelta({0: {"mapped": TSLDelta(), "flag": 7}}, size_modified=1),
        None,
        TSLDelta({1: {"mapped": TSLDelta(), "flag": 7}}, size_modified=2),
        TSLDelta(removed=(0, 1), size_modified=0),
    ]

    # Exercise source invalidation and re-publication for direct and structural dynamic child outputs.
    @compute_node
    def drive_growing(step: TS[int], _output: OuterGrowing = None) -> OuterGrowing:
        s = step.value
        if s == 0:
            return ()
        if s == 1:
            return ((),)
        if s == 2:
            return None
        if s == 3:
            return {1: ()}
        if s == 4:
            _output[0].invalidate()
            return None
        if s == 5:
            _output[1].invalidate()
            return None
        if s == 6:
            return {0: ()}
        if s == 7:
            return TSLDelta(removed=(0, 1), size_modified=0)
        if s == 8:
            _output.invalidate()
            return None
        return None

    @compute_node(active=("step",), valid=("step",))
    def inspect_direct(step: TS[int], items: OuterGrowing) -> TS[object]:
        return (
            step.value,
            items.valid,
            items.modified,
            len(items),
            tuple((items[i].valid, items[i].modified) for i in range(len(items))),
        )

    @compute_node(active=("step",), valid=("step",))
    def inspect_structural_only(step: TS[int], items: TSL[TSB[MappedOnly], Size[-1]]) -> TS[object]:
        return (
            step.value,
            items.valid,
            items.modified,
            len(items),
            tuple((items[i].valid, items[i].mapped.valid, items[i].mapped.modified) for i in range(len(items))),
        )

    @compute_node(active=("step",), valid=("step",))
    def inspect_structural_flag(step: TS[int], items: TSL[TSB[MappedWithFlag], Size[-1]]) -> TS[object]:
        return (
            step.value,
            items.valid,
            items.modified,
            len(items),
            tuple(
                (items[i].mapped.valid, items[i].mapped.modified, items[i].flag.value if items[i].flag.valid else None)
                for i in range(len(items))
            ),
        )

    @graph
    def run_direct_lifecycle(step: TS[int]) -> TS[object]:
        return inspect_direct(step, map_(direct_child, drive_growing(step)))

    @graph
    def run_structural_only_lifecycle(step: TS[int]) -> TS[object]:
        return inspect_structural_only(step, map_(structural_only_child, drive_growing(step)))

    @graph
    def run_structural_flag_lifecycle(step: TS[int]) -> TS[object]:
        return inspect_structural_flag(step, map_(structural_with_flag_child, drive_growing(step)))

    steps = list(range(9))
    assert eval_node(run_direct_lifecycle, steps) == [
        (0, True, True, 0, ()),
        (1, True, True, 1, ((True, True),)),
        (2, True, False, 1, ((True, False),)),
        (3, True, True, 2, ((True, False), (True, True))),
        (4, True, True, 2, ((False, False), (True, False))),
        (5, False, False, 2, ((False, False), (False, False))),
        (6, True, True, 2, ((True, True), (False, False))),
        (7, True, True, 0, ()),
        (8, False, False, 0, ()),
    ]
    assert eval_node(run_structural_only_lifecycle, steps) == [
        (0, True, True, 0, ()),
        (1, True, True, 1, ((True, True, True),)),
        (2, True, False, 1, ((True, True, False),)),
        (3, True, True, 2, ((True, True, False), (True, True, True))),
        (4, True, True, 2, ((False, False, False), (True, True, False))),
        (5, False, False, 2, ((False, False, False), (False, False, False))),
        (6, True, True, 2, ((True, True, True), (False, False, False))),
        (7, True, True, 0, ()),
        (8, False, False, 0, ()),
    ]
    assert eval_node(run_structural_flag_lifecycle, steps) == [
        (0, True, True, 0, ()),
        (1, True, True, 1, ((True, True, 7),)),
        (2, True, False, 1, ((True, False, 7),)),
        (3, True, True, 2, ((True, False, 7), (True, True, 7))),
        (4, True, True, 2, ((False, False, 7), (True, False, 7))),
        (5, True, True, 2, ((False, False, 7), (False, False, 7))),
        (6, True, True, 2, ((True, True, 7), (False, False, 7))),
        (7, True, True, 0, ()),
        (8, False, False, 0, ()),
    ]

    # TSD map with direct and structural fixed-empty child outputs.
    @graph
    def map_direct_tsd(items: TSD[str, FixedEmpty]) -> TSD[str, FixedEmpty]:
        return map_(direct_child, items)

    @graph
    def map_structural_tsd(items: TSD[str, FixedEmpty]) -> TSD[str, TSB[MappedWithFlag]]:
        return map_(structural_with_flag_child, items)

    tsd_inputs = [{"a": ()}, {"a": ()}, {"b": ()}, {"a": REMOVE}]
    assert eval_node(map_direct_tsd, tsd_inputs) == [
        {"a": TSLDelta()},
        None,
        {"b": TSLDelta()},
        {"a": REMOVE},
    ]
    assert eval_node(map_structural_tsd, tsd_inputs) == [
        {"a": {"mapped": TSLDelta(), "flag": 7}},
        None,
        {"b": {"mapped": TSLDelta(), "flag": 7}},
        {"a": REMOVE},
    ]

    # Structural TSB containing a non-peered FixedEmpty.from_ts() leaf stays cleanly invalid.
    class MappedWithEmptyPort(TimeSeriesSchema):
        mapped: FixedEmpty
        empty_port: FixedEmpty
        flag: TS[int]

    @graph
    def structural_with_port_child(v: FixedEmpty) -> TSB[MappedWithEmptyPort]:
        return TSB[MappedWithEmptyPort].from_ts(
            mapped=map_(add_one, v),
            empty_port=FixedEmpty.from_ts(),
            flag=const(9),
        )

    @compute_node(active=("step",), valid=("step",))
    def inspect_with_port(step: TS[int], items: TSL[TSB[MappedWithEmptyPort], Size[-1]]) -> TS[object]:
        return (
            step.value,
            items.valid,
            len(items),
            tuple(
                (items[i].mapped.valid, items[i].empty_port.valid, items[i].flag.value if items[i].flag.valid else None)
                for i in range(len(items))
            ),
        )

    @graph
    def run_with_port_lifecycle(step: TS[int]) -> TS[object]:
        return inspect_with_port(step, map_(structural_with_port_child, drive_growing(step)))

    assert eval_node(run_with_port_lifecycle, [0, 1, 4, 6]) == [
        (0, True, 0, ()),
        (1, True, 1, ((True, False, 9),)),
        (4, True, 1, ((False, False, 9),)),
        (6, True, 1, ((True, False, 9),)),
    ]


def test_fixed_zero_tsl_interior_ref_binding_and_lifecycle():
    RefEmpty = TSL[REF[TS[int]], Size[0]]
    ValEmpty = TSL[TS[int], Size[0]]

    @compute_node
    def drive_ref_empty(step: TS[int], _output: RefEmpty = None) -> RefEmpty:
        s = step.value
        if s == 0:
            return None
        if s in (1, 2, 4):
            return ()
        if s == 3:
            _output.clear()
            return None
        return None

    observed_direct = []

    @compute_node(active=("step",), valid=("step",))
    def inspect_val_empty(step: TS[int], items: ValEmpty) -> TS[int]:
        observed_direct.append((
            step.value,
            items.valid,
            items.modified,
            len(items),
            items.value if items.valid else None,
            items.delta_value if items.modified else None,
        ))
        return step.value

    @graph
    def run_direct(step: TS[int]) -> TS[int]:
        return inspect_val_empty(step, drive_ref_empty(step))

    assert eval_node(run_direct, [0, 1, 2, 3, 4]) == [0, 1, 2, 3, 4]
    assert observed_direct == [
        (0, False, False, 0, None, None),
        (1, True, True, 0, (), {}),
        (2, True, False, 0, (), None),
        (3, False, False, 0, None, None),
        (4, True, True, 0, (), {}),
    ]

    RefBundle = ts_schema(a=REF[TS[int]], empty=RefEmpty)
    ValBundle = ts_schema(a=TS[int], empty=ValEmpty)
    observed_nested = []

    @compute_node(active=("step",), valid=("step",))
    def inspect_bundle(step: TS[int], b: TSB[ValBundle]) -> TS[int]:
        observed_nested.append((
            step.value,
            b.a.value if b.a.valid else None,
            b.empty.valid,
            b.empty.modified,
            b.value if b.valid else None,
            b.delta_value if b.modified else None,
        ))
        return step.value

    @graph
    def run_nested(step: TS[int], x: TS[int]) -> TS[int]:
        bundle = TSB[RefBundle].from_ts(a=x, empty=drive_ref_empty(step))
        return inspect_bundle(step, bundle)

    assert eval_node(run_nested, [0, 1, 2, 3, 4], [10, None, 20, None, None]) == [0, 1, 2, 3, 4]
    assert observed_nested == [
        (0, 10, False, False, {"a": 10, "empty": None}, {"a": 10}),
        (1, 10, True, True, {"a": 10, "empty": ()}, {"empty": {}}),
        (2, 20, True, False, {"a": 20, "empty": ()}, {"a": 20}),
        (3, 20, False, False, {"a": 20, "empty": None}, {}),
        (4, 20, True, True, {"a": 20, "empty": ()}, {"empty": {}}),
    ]


@pytest.mark.parametrize("schema", [Growing, Fixed], ids=["growing", "fixed"])
def test_dictionary_valid_ranges_agree_once_a_list_child_loses_every_element(schema):
    observations = []

    @compute_node(valid=())
    def inspect(items: TSD[str, schema]) -> TS[bool]:
        observations.append((
            sorted(items.keys()), sorted(items.valid_keys()), sorted(key for key, _ in items.valid_items()),
            sorted(items.key_from_value(child) for child in items.valid_values()),
        ))
        return True

    cleared = {0: REMOVE, 1: REMOVE}
    eval_node(inspect, [{"a": (10, 20), "b": (1, 2)}, {"a": cleared}, {"b": {0: 3}}, {"a": {1: 5}}])
    both, only_b = ["a", "b"], ["b"]
    assert observations == [
        (both, both, both, both), (both, only_b, only_b, only_b), (both, only_b, only_b, only_b), (both, both, both, both),
    ]
