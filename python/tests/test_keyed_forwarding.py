"""Keyed forwarding paths preserve the producer and its cycle delta."""

import _hgraph
import pytest

import hgraph as hg
from hgraph._wiring._core import WiringPort, _unwrap
from hgraph._wiring._graph import _as_wired
from hgraph.test import eval_node


Book = hg.TSD[int, hg.TS[int]]
Keys = hg.TSS[int]


def _switch(selector, branches, output, *inputs):
    cases = _hgraph.switch_cases(
        {key: _as_wired(branch) for key, branch in branches.items()},
        key_type=_unwrap(selector).ts_type,
    )
    return hg.wire("switch_", selector, cases, *inputs, __output_type__=output)


@hg.graph
def _left(a: Book, b: Book) -> Book:
    return a


@hg.graph
def _right(a: Book, b: Book) -> Book:
    return b


@hg.compute_node(active=("choice",), valid=("choice",))
def _choose_book(choice: hg.TS[int], a: hg.REF[Book], b: hg.REF[Book]) -> hg.REF[Book]:
    if choice.value == 0:
        return a.value
    if choice.value == 1:
        return b.value
    return hg.TimeSeriesReference.make()


@hg.graph
def _book_mux(choice: hg.TS[int], a: Book, b: Book) -> Book:
    return _switch(choice, {0: _left, 1: _right}, Book, a, b)


@pytest.mark.parametrize("associative,expected", [
    (False, [{9: 90}, {1: 10, 2: 20, 9: hg.REMOVE}]),
    (True, [{1: 10}, {2: 20}]),
], ids=["ordered", "associative"])
def test_dictionary_reduce_follows_an_initially_unbound_combiner(associative, expected):
    @hg.graph
    def combine(accumulator: Book, member: Book) -> Book:
        return hg.switch_(hg.len_(member), {1: _left, 2: _right}, accumulator, member)

    @hg.graph
    def fold(members: hg.TSD[int, Book], zero: Book) -> Book:
        return hg.reduce(combine, members, zero, is_associative=associative)

    assert eval_node(fold, [{0: {1: 10}}, {0: {2: 20}}], [{9: 90}]) == expected


def test_set_reduce_follows_an_initially_unbound_combiner():
    @hg.graph
    def take_accumulator(accumulator: Keys, member: Keys) -> Keys:
        return accumulator

    @hg.graph
    def take_member(accumulator: Keys, member: Keys) -> Keys:
        return member

    @hg.graph
    def combine(accumulator: Keys, member: Keys) -> Keys:
        return hg.switch_(hg.len_(member), {1: take_accumulator, 2: take_member}, accumulator, member)

    @hg.graph
    def fold(members: hg.TSD[int, Keys], zero: Keys) -> Keys:
        return hg.reduce(combine, members, zero, is_associative=False)

    assert eval_node(fold, [{0: {1}}, {0: {2}}], [{9}]) == [
        hg.set_delta(added={9}, tp=int),
        hg.set_delta(added={1, 2}, removed={9}, tp=int),
    ]


def test_ordered_reduce_follows_a_late_keyed_zero():
    @hg.graph
    def fold(members: hg.TSD[int, Book], select: hg.TS[int], left: Book, right: Book) -> Book:
        selected = _book_mux(select, left, right)
        # Declare the concrete view of the forwarding zero without inserting a copy node.
        zero = WiringPort(_unwrap(selected).dereferenced)
        return hg.reduce(_left, members, zero, is_associative=False)

    assert eval_node(fold, [{}], [None, 0, 1], [{1: 10}], [{2: 20}]) == [None, {1: 10}, {2: 20, 1: hg.REMOVE}]


def test_nested_output_follows_an_initially_unbound_keyed_endpoint():
    @hg.graph
    def pass_through(book: Book) -> Book:
        return book

    @hg.graph
    def run(select: hg.TS[int], left: Book, right: Book) -> Book:
        return hg.try_except(pass_through, _book_mux(select, left, right)).out

    assert eval_node(run, [None, 0, None], [{1: 10}, None, {1: 15}], [None]) == [None, {1: 10}, {1: 15}]


def test_three_switches_sample_overlap_and_report_the_prior_items():
    observations = []

    @hg.sink_node(valid=())
    def observe(value: Book):
        observations.append((
            dict(value.value),
            dict(value.delta_value),
            set(value.added_keys()),
            {key: child.value for key, child in value.removed_items()},
            set(value.key_set.delta_value) if value.key_set.modified else set(),
        ))

    @hg.graph
    def run(choice: hg.TS[int], a: Book, b: Book):
        inner = _book_mux(choice, a, b)
        middle = _book_mux(hg.const(0), inner, b)
        observe(_book_mux(hg.const(0), middle, b))

    eval_node(run, [0, 1], [{1: 10, 2: 20}], [{2: 21, 3: 30}])
    assert observations == [
        ({1: 10, 2: 20}, {1: 10, 2: 20}, {1, 2}, {}, {1, 2}),
        ({2: 21, 3: 30}, {1: hg.REMOVE, 2: 21, 3: 30}, {3}, {1: 10}, {hg.Removed(1), 3}),
    ]


@pytest.mark.parametrize("outer_move", [None, 1, 2])
def test_dictionary_withdrawal_retains_prior_keys_when_outer_moves_in_the_same_cycle(outer_move):
    observations = []

    @hg.sink_node(valid=())
    def observe(value: Book):
        if value.modified:
            observations.append((value.valid, dict(value.delta_value),
                                 {key: item.value for key, item in value.removed_items()}))

    @hg.graph
    def run(inner: hg.TS[int], outer: hg.TS[int], a: Book, never: Book):
        forwarded = _book_mux(hg.const(0), _choose_book(inner, a, never), never)
        observe(_choose_book(outer, forwarded, never))

    eval_node(run, [0, 2], [0, outer_move], [{1: 10, 2: 20}], [None])
    assert observations == [
        (True, {1: 10, 2: 20}, {}),
        (False, {1: hg.REMOVE, 2: hg.REMOVE}, {1: 10, 2: 20}),
    ]


@hg.compute_node(active=("keep",), valid=("keep",))
def _choose_set(keep: hg.TS[bool], source: hg.REF[Keys]) -> hg.REF[Keys]:
    return source.value if keep.value else hg.TimeSeriesReference.make()


@hg.graph
def _pass_set(source: Keys) -> Keys:
    return source


def test_set_delta_is_visible_after_an_inner_link_withdraws():
    observations = []

    @hg.sink_node(valid=())
    def observe(values: Keys):
        if values.modified:
            observations.append((values.valid, set(values.added()), set(values.removed()), set(values.delta_value)))

    @hg.graph
    def run(keep: hg.TS[bool], source: Keys):
        moving = _choose_set(keep, source)
        outer = _switch(hg.const(0), {0: _pass_set}, Keys, moving)
        observe(outer)

    eval_node(run, [True, False], [{1, 2}])
    assert observations == [
        (True, {1, 2}, set(), {1, 2}),
        (False, set(), {1, 2}, {hg.Removed(1), hg.Removed(2)}),
    ]


def test_round_trip_restores_the_dictionary_and_key_set_clocks():
    observations = []

    @hg.sink_node(active=("clock",), valid=("clock",))
    def observe(clock: hg.TS[int], value: Book):
        observations.append((value.modified, value.key_set.modified, dict(value.value)))

    @hg.graph
    def run(inner: hg.TS[int], outer: hg.TS[int], a: Book, b: Book, clock: hg.TS[int]):
        observe(clock, _book_mux(outer, _book_mux(inner, a, b), a))

    eval_node(run, [0, 1], [0, 1], [{1: 10}, None, {3: 30}], [{2: 20}], [0, 1, 2])
    assert observations == [
        (True, True, {1: 10}),
        (False, False, {1: 10}),
        (True, True, {1: 10, 3: 30}),
    ]


def test_set_link_follows_a_dictionary_key_set_on_move_and_withdrawal():
    @hg.graph
    def run(choice: hg.TS[int], a: Book, b: Book) -> Keys:
        dictionary = _book_mux(hg.const(0), _choose_book(choice, a, b), b)
        return _switch(hg.const(0), {0: _pass_set}, Keys, hg.keys_(dictionary))

    assert eval_node(run, [0, 1, 2], [{1: 10, 2: 20}], [{2: 21, 3: 30}]) == [
        hg.set_delta(added={1, 2}, tp=int),
        hg.set_delta(added={3}, removed={1}, tp=int),
        hg.set_delta(removed={2, 3}, tp=int),
    ]


@hg.graph
def _publish_book(a: Book, b: Book) -> Book:
    return hg.pass_through_node(a)


@hg.graph
def _forwarding_reference(a: Book, b: Book) -> hg.REF[Book]:
    forwarded = hg.try_except(_publish_book, a, b).out
    return _choose_book(hg.const(0), forwarded, b)


@hg.graph
def _right_reference(a: Book, b: Book) -> hg.REF[Book]:
    return _choose_book(hg.const(1), a, b)


@hg.graph
def _branch_reference(choice: hg.TS[int], a: Book, b: Book) -> hg.REF[Book]:
    return _switch(choice, {0: _forwarding_reference, 1: _right_reference}, hg.REF[Book], a, b)


def test_saved_reference_to_a_stopped_forwarding_branch_expires():
    @hg.compute_node(active=("save",), valid=("save",))
    def save_reference(save: hg.TS[bool], selected: hg.REF[Book]) -> hg.REF[Book]:
        if save.value:
            return selected.value

    observations = []

    @hg.sink_node(active=("clock",), valid=("clock",))
    def observe(clock: hg.TS[int], saved: Book, selected: Book):
        observations.append((dict(saved.value) if saved.valid else None, dict(selected.value)))

    @hg.graph
    def run(choice: hg.TS[int], a: Book, b: Book, save: hg.TS[bool], clock: hg.TS[int]):
        selected = _branch_reference(choice, a, b)
        observe(clock, save_reference(save, selected), selected)

    eval_node(run, [0, 1], [{1: 10}], [{2: 20}], [True], [0, 1, 2])
    assert observations == [
        ({1: 10}, {1: 10}),
        ({1: 10}, {2: 20}),
        (None, {2: 20}),
    ]


class _AssembledBooks(hg.TimeSeriesSchema):
    book: Book
    sibling: Book


@pytest.mark.parametrize("is_list", [False, True], ids=["bundle", "list"])
@pytest.mark.parametrize("retire", [False, True], ids=["retarget-and-withdraw", "stop-cycle"])
def test_assembled_input_reads_the_keyed_child_value_and_delta(is_list, retire):
    container = hg.TSL[Book, hg.Size[2]] if is_list else hg.TSB[_AssembledBooks]
    field = 0 if is_list else "book"
    observations = []

    @hg.compute_node(active=("save",), valid=("save",))
    def save_reference(save: hg.TS[bool], selected: hg.REF[Book]) -> hg.REF[Book]:
        if save.value:
            return selected.value

    @hg.sink_node(active=("clock",), valid=("clock",))
    def observe(clock: hg.TS[int], books: container):
        child = books[field]
        current = books.value[field]
        delta = books.delta_value
        observations.append((
            books.valid, books.all_valid, dict(current) if current is not None else None,
            dict(child.value) if child.valid else None,
            delta.get(field) if delta is not None else None,
        ))

    @hg.graph
    def run(choice: hg.TS[int], a: Book, b: Book, save: hg.TS[bool], clock: hg.TS[int]):
        if retire:
            reference = save_reference(save, _branch_reference(choice, a, b))
        else:
            reference = _choose_book(choice, a, b)
        book = WiringPort(_unwrap(reference).dereferenced)
        books = hg.TSL.from_ts(book, b) if is_list else container.from_ts(book=book, sibling=b)
        observe(clock, books)

    eval_node(run, [0, 1, 2] if not retire else [0, 1], [{1: 10}], [{2: 20}], [True], [0, 1, 2])
    assert observations == (
        [
            (True, True, {1: 10}, {1: 10}, {1: 10}),
            (True, True, {1: 10}, {1: 10}, None),
            (True, False, None, None, None),
        ]
        if retire else [
            (True, True, {1: 10}, {1: 10}, {1: 10}),
            (True, True, {2: 20}, {2: 20}, {1: hg.REMOVE, 2: 20}),
            (True, False, None, None, {2: hg.REMOVE}),
        ]
    )


@pytest.mark.parametrize("is_list", [False, True], ids=["bundle", "list"])
def test_assembled_input_reports_a_sample_of_idle_keyed_producers(is_list):
    container = hg.TSL[Book, hg.Size[2]] if is_list else hg.TSB[_AssembledBooks]
    observations = []

    @hg.compute_node
    def observe(books: container) -> hg.TS[int]:
        assert not books.has_peer
        observations.append(books.delta_value)
        return 1

    @hg.graph
    def branch(a: Book, b: Book) -> hg.TS[int]:
        books = hg.TSL.from_ts(a, b) if is_list else container.from_ts(book=a, sibling=b)
        return observe(books)

    @hg.graph
    def run(select: hg.TS[int], a: Book, b: Book) -> hg.TS[int]:
        return _switch(select, {0: branch}, hg.TS[int], a, b)

    assert eval_node(run, [None, 0], [{1: 10}], [{2: 20}]) == [None, 1]
    assert observations == [{0: {1: 10}, 1: {2: 20}} if is_list else {"book": {1: 10}, "sibling": {2: 20}}]


def test_saved_dictionary_reference_can_be_overwritten_after_expiry():
    @hg.graph
    def owned_left(a: Book, b: Book) -> hg.REF[Book]:
        owned = hg.pass_through_node(a)
        return _choose_book(hg.const(0), owned, b)

    @hg.graph
    def owned_right(a: Book, b: Book) -> hg.REF[Book]:
        owned = hg.pass_through_node(b)
        return _choose_book(hg.const(0), owned, a)

    @hg.compute_node(active=("save",), valid=("save",))
    def save_reference(save: hg.TS[bool], selected: hg.REF[Book]) -> hg.REF[Book]:
        if save.value:
            return selected.value

    observations = []

    @hg.sink_node(active=("clock",), valid=("clock",))
    def observe(clock: hg.TS[int], saved: Book):
        observations.append(dict(saved.value) if saved.valid else None)

    @hg.graph
    def run(choice: hg.TS[int], a: Book, b: Book, save: hg.TS[bool], clock: hg.TS[int]):
        selected = _switch(choice, {0: owned_left, 1: owned_right}, hg.REF[Book], a, b)
        observe(clock, save_reference(save, selected))

    eval_node(run, [0, 1, None, None], [{1: 10}], [{2: 20}], [True, False, False, True], [0, 1, 2, 3])
    assert observations == [{1: 10}, {1: 10}, None, {2: 20}]


def test_saved_set_reference_can_be_overwritten_after_expiry():
    @hg.compute_node(active=("trigger",), valid=("trigger",))
    def take_reference(trigger: hg.TS[bool], item: hg.REF[Keys]) -> hg.REF[Keys]:
        return item.value

    @hg.graph
    def owned_left(a: Keys, b: Keys) -> hg.REF[Keys]:
        return take_reference(hg.const(True), hg.pass_through_node(a))

    @hg.graph
    def owned_right(a: Keys, b: Keys) -> hg.REF[Keys]:
        return take_reference(hg.const(True), hg.pass_through_node(b))

    @hg.compute_node(active=("save",), valid=("save",))
    def save_reference(save: hg.TS[bool], selected: hg.REF[Keys]) -> hg.REF[Keys]:
        if save.value:
            return selected.value

    @hg.graph
    def run(choice: hg.TS[int], a: Keys, b: Keys, save: hg.TS[bool]) -> Keys:
        selected = _switch(choice, {0: owned_left, 1: owned_right}, hg.REF[Keys], a, b)
        return save_reference(save, selected)

    assert eval_node(run, [0, 1, None, None], [{1}], [{2}], [True, False, False, True]) == [
        hg.set_delta(added={1}, tp=int), None, None, hg.set_delta(added={2}, tp=int),
    ]


def test_map_can_retire_a_forwarding_endpoint_before_a_higher_rank_retarget():
    @hg.graph
    def branch(item: Book) -> hg.REF[Book]:
        return _forwarding_reference(item, item)

    @hg.compute_node(valid=("key",))
    def select(items: hg.TSD[int, hg.REF[Book]], key: hg.TS[int]) -> hg.REF[Book]:
        return items[key.value].value if key.value in items else hg.TimeSeriesReference.make()

    @hg.graph
    def run(items: hg.TSD[int, Book], key: hg.TS[int]) -> Book:
        return select(hg.map_(branch, items), key)

    assert eval_node(run, [{0: {1: 10, 2: 20}, 1: {2: 21, 3: 30}}, {0: hg.REMOVE}], [0, 1]) == [
        {1: 10, 2: 20}, {1: hg.REMOVE, 2: 21, 3: 30},
    ]


def test_key_lookup_wakes_when_an_upstream_forwarding_dictionary_withdraws():
    @hg.compute_node(valid=())
    def present(item: hg.REF[hg.TS[int]]) -> hg.TS[bool]:
        return not item.value.is_empty

    @hg.graph
    def run(choice: hg.TS[int], a: Book, b: Book) -> hg.TS[bool]:
        followed = _book_mux(hg.const(0), _choose_book(choice, a, b), b)
        return present(followed[1])

    assert eval_node(run, [0, 2], [{1: 10}], [None]) == [True, False]


def test_first_binding_does_not_report_the_new_producers_old_key():
    @hg.graph
    def run(choice: hg.TS[int], a: Book, b: Book) -> Book:
        return _choose_book(choice, a, b)

    assert eval_node(run, [None, 0], [{1: 10, 2: 20}, {1: hg.REMOVE}], [None]) == [None, {2: 20}]


def test_list_dictionary_distinguishes_membership_and_value_removal_on_retarget():
    Row = hg.TSL[hg.TS[int], hg.Size[2]]
    Rows = hg.TSD[int, Row]
    observations = []

    @hg.compute_node
    def source(step: hg.TS[int], _output: Rows = None) -> Rows:
        if step.value == 0:
            _output.get_or_create(1)[0].value = 10
            _output.get_or_create(2)

    @hg.compute_node(active=("choose",), valid=("choose",))
    def select(choose: hg.TS[bool], a: hg.REF[Rows], b: hg.REF[Rows]) -> hg.REF[Rows]:
        return b.value if choose.value else a.value

    @hg.sink_node(valid=())
    def observe(value: Rows):
        observations.append((
            set(value.removed_keys()),
            {key for key, _ in value.removed_items()},
            set(value.key_set.delta_value),
        ))

    @hg.graph
    def run(step: hg.TS[int], choose: hg.TS[bool], b: Rows):
        observe(select(choose, source(step), b))

    eval_node(run, [0], [False, True], [{5: {0: 50}}])
    assert observations[-1] == ({1, 2}, {1}, {hg.Removed(1), hg.Removed(2), 5})


@hg.graph
def _count_recovered_mesh_keys(key: hg.TS[int]) -> hg.TS[int]:
    return hg.len_(hg.get_mesh("recovered_keys").key_set)


@hg.compute_node
def _mesh_key_changes(step: hg.TS[int]) -> Keys:
    if step.value == 0:
        return {1, 2}
    return hg.set_delta(added={3, 4}, removed={1}, tp=int)


@hg.component(recordable_id="keyed-follower-restore")
def _checkpointed_keyed_followers(step: hg.TS[int]) -> Book:
    return hg.mesh_(_count_recovered_mesh_keys, __name__="recovered_keys", __keys__=_mesh_key_changes(step))


def test_restored_key_set_followers_receive_the_first_membership_change(tmp_path):
    persistence = pytest.importorskip("hgraph_persistence")
    store = persistence.ComponentCheckpointStore(tmp_path)
    next_cycle = hg.MIN_ST + hg.MIN_TD
    with hg.GlobalState() as state:
        persistence.configure_component_recovery(store, "keyed-follower-restore", "initial", global_state=state)
        assert eval_node(_checkpointed_keyed_followers, [0], __end_time__=next_cycle) == [{1: 2, 2: 2}]

    with hg.GlobalState() as state:
        persistence.configure_component_recovery(
            store, "keyed-follower-restore", "resumed", "initial", global_state=state
        )
        assert eval_node(
            _checkpointed_keyed_followers, [None, 1],
            __start_time__=next_cycle, __end_time__=next_cycle + 2 * hg.MIN_TD,
        ) == [None, {1: hg.REMOVE, 2: 3, 3: 3, 4: 3}]


def test_withdrawn_keyed_forwarding_output_suppresses_direct_and_aggregate_python_deltas():
    class Pair(hg.TimeSeriesSchema):
        book: Book
        live: hg.TS[int]

    @hg.graph
    def pass_pair(book: Book, live: hg.TS[int]) -> hg.TSB[Pair]:
        return hg.combine[hg.TSB[Pair]](book=book, live=live)

    observations = []

    @hg.sink_node(valid=())
    def observe(direct_book: Book, bundle: hg.TSB[Pair]):
        out_book = direct_book.output
        out_bundle = bundle.output
        observations.append((
            direct_book.valid,
            direct_book.modified,
            dict(direct_book.delta_value) if direct_book.modified else None,
            out_book.valid,
            out_book.modified,
            out_book.last_modified_time,
            out_book.delta_value,
            list(out_book.removed_keys()),
            out_bundle.book.valid,
            out_bundle.book.modified,
            out_bundle.book.delta_value,
            out_bundle.delta_value,
        ))

    @hg.graph
    def run(choice: hg.TS[int], a: Book, never: Book, live: hg.TS[int]):
        forwarded = _book_mux(choice, a, never)
        assembled = _switch(hg.const(0), {0: pass_pair}, hg.TSB[Pair], forwarded, live)
        observe(forwarded, assembled)

    eval_node(run, [0, 1], [{1: 10, 2: 20}], [None], [100, 200])
    assert observations == [
        (
            True,
            True,
            {1: 10, 2: 20},
            True,
            True,
            hg.MIN_ST,
            {1: 10, 2: 20},
            [],
            True,
            True,
            {1: 10, 2: 20},
            {"book": {1: 10, 2: 20}, "live": 100},
        ),
        (
            False,
            True,
            {1: hg.REMOVE, 2: hg.REMOVE},
            False,
            False,
            hg.MIN_DT,
            None,
            [],
            False,
            False,
            None,
            {"live": 200},
        ),
    ]


def test_projected_keyed_input_through_output_bundle_keeps_withdrawal_deltas():
    class KeyedBundle(hg.TimeSeriesSchema):
        book: Book
        tags: Keys
        live: hg.TS[int]

    @hg.graph
    def pass_bundle(book: Book, tags: Keys, live: hg.TS[int]) -> hg.TSB[KeyedBundle]:
        return hg.combine[hg.TSB[KeyedBundle]](book=book, tags=tags, live=live)

    @hg.graph
    def left_keys(a: Keys, b: Keys) -> Keys:
        return a

    @hg.graph
    def right_keys(a: Keys, b: Keys) -> Keys:
        return b

    observations = []

    @hg.sink_node(valid=())
    def observe(bundle: hg.TSB[KeyedBundle], signal: hg.SIGNAL):
        out_bundle = bundle.output
        observations.append((
            bundle.valid,
            bundle.modified,
            bundle.book.valid,
            bundle.book.modified,
            dict(bundle.book.delta_value) if bundle.book.modified else None,
            set(bundle.book.removed_keys()),
            bundle.book.key_set.modified,
            bundle.book.key_set.delta_value if bundle.book.key_set.modified else None,
            bundle.tags.valid,
            bundle.tags.modified,
            bundle.tags.delta_value if bundle.tags.modified else None,
            set(bundle.tags.removed()),
            bundle.delta_value,
            signal.valid,
            signal.modified,
            signal.delta_value,
            out_bundle.book.valid,
            out_bundle.book.modified,
            out_bundle.book.last_modified_time,
            out_bundle.book.delta_value,
            list(out_bundle.book.removed_keys()),
            out_bundle.book.key_set.modified,
            out_bundle.book.key_set.delta_value,
            out_bundle.tags.valid,
            out_bundle.tags.modified,
            out_bundle.tags.last_modified_time,
            out_bundle.tags.delta_value,
            list(out_bundle.tags.removed()),
            out_bundle.delta_value,
        ))

    @hg.graph
    def run(
        choice: hg.TS[int],
        a_book: Book,
        never_book: Book,
        a_tags: Keys,
        never_tags: Keys,
        live: hg.TS[int],
    ):
        forwarded_book = _book_mux(choice, a_book, never_book)
        forwarded_tags = _switch(choice, {0: left_keys, 1: right_keys}, Keys, a_tags, never_tags)
        assembled = _switch(
            hg.const(0), {0: pass_bundle}, hg.TSB[KeyedBundle], forwarded_book, forwarded_tags, live
        )
        observe(assembled, assembled)

    eval_node(
        run,
        [0, 1, 0, 1],
        [{1: 10, 2: 20}, None, {3: 30}, None],
        [None],
        [{1, 2}, None, {3}, None],
        [None],
        [100, None, 200, 300],
    )

    assert observations == [
        (
            True,
            True,
            True,
            True,
            {1: 10, 2: 20},
            set(),
            True,
            hg.set_delta(added={1, 2}, tp=int),
            True,
            True,
            hg.set_delta(added={1, 2}, tp=int),
            set(),
            {"book": {1: 10, 2: 20}, "tags": hg.set_delta(added={1, 2}, tp=int), "live": 100},
            True,
            True,
            {
                "book": {"removed": set(), "modified": {1: 10, 2: 20}},
                "tags": {"added": {1, 2}, "removed": set()},
                "live": 100,
            },
            True,
            True,
            hg.MIN_ST,
            {1: 10, 2: 20},
            [],
            True,
            hg.set_delta(added={1, 2}, tp=int),
            True,
            True,
            hg.MIN_ST,
            hg.set_delta(added={1, 2}, tp=int),
            [],
            {"book": {1: 10, 2: 20}, "tags": hg.set_delta(added={1, 2}, tp=int), "live": 100},
        ),
        (
            True,
            True,
            False,
            True,
            {1: hg.REMOVE, 2: hg.REMOVE},
            {1, 2},
            True,
            hg.set_delta(removed={1, 2}, tp=int),
            False,
            True,
            hg.set_delta(removed={1, 2}, tp=int),
            {1, 2},
            {"book": {1: hg.REMOVE, 2: hg.REMOVE}, "tags": hg.set_delta(removed={1, 2}, tp=int)},
            True,
            True,
            {},
            False,
            False,
            hg.MIN_DT,
            None,
            [],
            False,
            None,
            False,
            False,
            hg.MIN_DT,
            None,
            [],
            {},
        ),
        (
            True,
            True,
            True,
            True,
            {1: 10, 2: 20, 3: 30},
            set(),
            True,
            hg.set_delta(added={1, 2, 3}, tp=int),
            True,
            True,
            hg.set_delta(added={1, 2, 3}, tp=int),
            set(),
            {"book": {1: 10, 2: 20, 3: 30}, "tags": hg.set_delta(added={1, 2, 3}, tp=int), "live": 200},
            True,
            True,
            {
                "book": {"removed": set(), "modified": {1: 10, 2: 20, 3: 30}},
                "tags": {"added": {1, 2, 3}, "removed": set()},
                "live": 200,
            },
            True,
            True,
            hg.MIN_ST + 2 * hg.MIN_TD,
            {1: 10, 2: 20, 3: 30},
            [],
            True,
            hg.set_delta(added={1, 2, 3}, tp=int),
            True,
            True,
            hg.MIN_ST + 2 * hg.MIN_TD,
            hg.set_delta(added={1, 2, 3}, tp=int),
            [],
            {"book": {1: 10, 2: 20, 3: 30}, "tags": hg.set_delta(added={1, 2, 3}, tp=int), "live": 200},
        ),
        (
            True,
            True,
            False,
            True,
            {1: hg.REMOVE, 2: hg.REMOVE, 3: hg.REMOVE},
            {1, 2, 3},
            True,
            hg.set_delta(removed={1, 2, 3}, tp=int),
            False,
            True,
            hg.set_delta(removed={1, 2, 3}, tp=int),
            {1, 2, 3},
            {
                "book": {1: hg.REMOVE, 2: hg.REMOVE, 3: hg.REMOVE},
                "tags": hg.set_delta(removed={1, 2, 3}, tp=int),
                "live": 300,
            },
            True,
            True,
            {"live": 300},
            False,
            False,
            hg.MIN_DT,
            None,
            [],
            False,
            None,
            False,
            False,
            hg.MIN_DT,
            None,
            [],
            {"live": 300},
        ),
    ]


def _key_set_reads(dictionary):
    """Every read of one key set, taken in one cycle."""
    keys = dictionary.key_set
    delta = keys.delta_value
    return (
        keys.modified,
        None if delta is None else set(delta),
        keys.last_modified_time == dictionary.last_modified_time,
        set(keys.added()),
        set(keys.removed()),
    )


@pytest.mark.parametrize("depth", [1, 2])
def test_nested_key_set_reads_agree_when_a_reference_moves(depth):
    # hgraph#2328: the producer's own key set last changed in an earlier cycle.
    shape = Book
    for _ in range(depth):
        shape = hg.TSD[str, shape]

    def nest(book):
        for _ in range(depth):
            book = {"x": book}
        return book

    @hg.compute_node
    def pick(first: hg.TS[bool], a: hg.REF[shape], b: hg.REF[shape]) -> hg.REF[shape]:
        return a.value if first.value else b.value

    seen = []

    @hg.compute_node(active=("clock",), valid=("clock", "v"))
    def observe(clock: hg.TS[int], v: shape) -> hg.TS[bool]:
        for _ in range(depth):
            v = v["x"]
        seen.append(_key_set_reads(v))
        return True

    @hg.graph
    def g(clock: hg.TS[int], first: hg.TS[bool], a: shape, b: shape) -> hg.TS[bool]:
        return observe(clock, pick(first, a, b))

    eval_node(g, [0, 1, 2, 3, 4], [True, None, False],
              [nest({1: 10})], [nest({2: 20}), None, None, None, nest({3: 30})])
    assert seen[0] == (True, {1}, True, {1}, set())
    assert seen[1][0::3] == (False, set()) and seen[1][1] is None
    # The new source's keys, against what the input showed before (hgraph_spec#195).
    assert seen[2] == (True, {2, hg.Removed(1)}, True, {2}, {1})
    assert seen[3][0::3] == (False, set()) and seen[3][1] is None
    assert seen[4] == (True, {3}, True, {3}, set())


def test_parent_is_unmodified_when_its_dictionary_returns_to_its_source():
    # hgraph#2355: the inner switch leaves a, and the outer one returns to it.
    class Pair(hg.TimeSeriesSchema):
        book: Book
        other: Book

    @hg.compute_node
    def watch(p: hg.TSB[Pair]) -> hg.TS[str]:
        return f"{p.modified} {p.book.modified} {p.other.modified}"

    @hg.graph
    def g(choice: hg.TS[int], a: Book, b: Book, x: Book) -> hg.TS[str]:
        return watch(hg.TSB[Pair].from_ts(book=_book_mux(choice, _book_mux(choice, a, b), a), other=x))

    assert eval_node(g, [0, 1], [{1: 10}], [{9: 90}], [{5: 50}]) == ["True True True", "False False False"]
    assert eval_node(g, [0, 1], [{1: 10}], [{9: 90}], [{5: 50}, {5: 51}]) == ["True True True", "True False True"]


def test_valid_ranges_agree_when_the_new_source_holds_an_unset_key():
    # hgraph#2356
    @hg.compute_node
    def build(step: hg.TS[int], _output: hg.TSD_OUT[int, hg.TS[int]] = None) -> Book:
        if step.value == 1:
            _output.get_or_create(2)
            return {1: 10}
        return {2: 20}

    @hg.compute_node(active=("clock",), valid=("clock",))
    def watch(clock: hg.TS[int], d: Book) -> hg.TS[str]:
        return "|".join(str(sorted(keys)) for keys in (
            d.keys(), d.valid_keys(), (k for k, _ in d.valid_items())
        )) + f"|{sorted(v.value for v in d.valid_values())}"

    @hg.graph
    def g(clock: hg.TS[int], choice: hg.TS[int], a: Book, step: hg.TS[int]) -> hg.TS[str]:
        return watch(clock, _book_mux(choice, a, build(step)))

    assert eval_node(g, [0, 1, 2, 3], [0, 1], [{1: 5}], [1, None, None, 2]) == [
        "[1]|[1]|[1]|[5]", "[1, 2]|[1]|[1]|[10]", "[1, 2]|[1]|[1]|[10]", "[1, 2]|[1, 2]|[1, 2]|[10, 20]",
    ]


@pytest.mark.parametrize("depth", [0, 1, 2])
def test_modification_times_survive_a_reference_move(depth):
    # A move samples everything below it. That time stays until a later change.
    shape = Book
    for _ in range(depth):
        shape = hg.TSD[str, shape]

    def nest(book, key="x"):
        for _ in range(depth):
            book = {key: book}
        return book

    @hg.compute_node
    def pick(first: hg.TS[bool], a: hg.REF[shape], b: hg.REF[shape]) -> hg.REF[shape]:
        return a.value if first.value else b.value

    seen = []

    @hg.compute_node(active=("clock",), valid=("clock", "v"))
    def observe(clock: hg.TS[int], v: shape) -> hg.TS[bool]:
        for _ in range(depth):
            v = v["x"]
        times = (v.last_modified_time, v.key_set.last_modified_time, v[1].last_modified_time)
        seen.append(tuple((t - hg.MIN_ST) // hg.MIN_TD for t in times))
        return True

    @hg.graph
    def g(clock: hg.TS[int], first: hg.TS[bool], a: shape, b: shape) -> hg.TS[bool]:
        return observe(clock, pick(first, a, b))

    # The source moves in cycle 2. Cycle 4 ticks another branch (or key 2 when
    # there is none), cycle 5 the key set and cycle 7 key 1.
    other = nest({2: 6}, "y")
    eval_node(g, list(range(9)), [True, None, False], [nest({1: 10})],
              [nest({1: 20, 2: 5}), None, None, None, other, nest({3: 30}), None, nest({1: 21})])
    book = 2 if depth else 4
    assert seen == [
        (0, 0, 0), (0, 0, 0), (2, 2, 2), (2, 2, 2), (book, 2, 2),
        (5, 5, 2), (5, 5, 2), (7, 5, 7), (7, 5, 7),
    ]
