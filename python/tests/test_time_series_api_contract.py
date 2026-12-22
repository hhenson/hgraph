"""Python runtime-view compatibility contract for every time-series kind.

The release/0.5 runtime exposed a common observational API plus specialised
collection/window views.  These tests deliberately exercise the methods from
inside Python node callbacks: a method present only in C++, or present in a
stub but absent on the live callback object, does not satisfy this contract.

Read-only parent and bound-peer topology is part of the diagnostic contract.
Endpoint mutation, subscription control and ``REF.value.output`` traversal are
intentionally excluded and remain native runtime responsibilities.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import _hgraph
from frozendict import frozendict
import numpy as np

from hgraph import (
    CompoundScalar,
    MIN_ST,
    MIN_TD,
    REF,
    REMOVE,
    Removed,
    SIGNAL,
    Size,
    TS,
    TSB,
    TSB_OUT,
    TSD,
    TSD_OUT,
    TSL,
    TSS,
    TSS_OUT,
    TSW,
    TSW_OUT,
    TS_OUT,
    TimeSeriesSchema,
    WindowSize,
    combine,
    compute_node,
    graph,
    map_,
    sink_node,
    switch_,
    to_window,
)
from hgraph.test import eval_node


BASE_INPUT_API = {
    "active",
    "all_valid",
    "bound",
    "delta_value",
    "has_parent_input",
    "has_peer",
    "invalidated",
    "is_reference",
    "last_modified_time",
    "make_active",
    "make_passive",
    "modified",
    "owning_graph",
    "owning_node",
    "output",
    "parent_input",
    "valid",
    "value",
}

ITERABLE_API = {
    "items",
    "key_from_value",
    "keys",
    "modified_items",
    "modified_keys",
    "modified_values",
    "valid_items",
    "valid_keys",
    "valid_values",
    "values",
}

TSD_API = {
    "added_items",
    "added_keys",
    "added_values",
    "get",
    "items",
    "key_set",
    "key_from_value",
    "keys",
    "modified_items",
    "modified_keys",
    "modified_values",
    "removed_items",
    "removed_keys",
    "removed_values",
    "valid_items",
    "valid_keys",
    "valid_values",
    "values",
}

TSS_API = {"added", "removed", "values", "was_added", "was_removed"}

TSW_API = {
    "first_modified_time",
    "has_removed_value",
    "min_size",
    "window_delta",
    "removed_values",
    "removed_value",
    "size",
    "value_times",
}

REFERENCE_TOKEN_API = {
    "has_output",
    "is_empty",
    "is_valid",
    "items",
}

BASE_OUTPUT_API = {
    "all_valid",
    "can_apply_result",
    "clear",
    "delta_value",
    "invalidate",
    "invalidated",
    "is_reference",
    "last_modified_time",
    "modified",
    "owning_graph",
    "owning_node",
    "valid",
    "value",
}

READ_ONLY_OUTPUT_API = (
    (BASE_OUTPUT_API - {"can_apply_result", "clear", "invalidate"})
    | ITERABLE_API
    | TSD_API
    | TSS_API
    | TSW_API
)

ENDPOINT_MUTATION_API = {
    "apply_result",
    "bind_input",
    "bind_output",
    "copy_from_input",
    "copy_from_output",
    "do_bind_output",
    "do_un_bind_output",
    "parent_output",
    "re_parent",
    "subscribe",
    "un_bind_output",
    "unsubscribe",
}


def _assert_api(value, expected):
    missing = sorted(expected.difference(dir(value)))
    assert not missing, f"{type(value).__name__} is missing {missing}"


def _declared_public_api(value):
    return {name for name in value.__dict__ if not name.startswith("_")}


def _assert_input_topology(value):
    assert value.bound
    assert value.has_peer
    assert not value.has_parent_input
    assert value.parent_input is None
    assert isinstance(value.output, _hgraph.TimeSeriesOutput)
    _assert_api(value.output, READ_ONLY_OUTPUT_API)
    for name in ENDPOINT_MUTATION_API | {
        "add",
        "can_apply_result",
        "clear",
        "get_or_create",
        "invalidate",
        "pop",
        "remove",
    }:
        assert not hasattr(value.output, name), name
    for name in ENDPOINT_MUTATION_API:
        assert not hasattr(value, name), name


def _assert_read_only_output(value):
    assert isinstance(value, _hgraph.TimeSeriesOutput)
    for name in ENDPOINT_MUTATION_API | {
        "add",
        "can_apply_result",
        "clear",
        "get_or_create",
        "invalidate",
        "pop",
        "remove",
    }:
        assert not hasattr(value, name), name


@dataclass
class _ApiContractPair(TimeSeriesSchema):
    left: TS[int]
    right: TS[str]


def test_live_input_views_expose_the_complete_supported_api_inventory():
    @compute_node(valid=())
    def inspect_ts(value: TS[int]) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API)
        _assert_input_topology(value)
        assert not hasattr(value, "key_set")
        assert not hasattr(value, "size")
        assert not hasattr(value, "value_times")
        return True

    @compute_node(valid=())
    def inspect_ref(value: REF[TS[int]]) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API)
        _assert_input_topology(value)
        _assert_api(value.value, REFERENCE_TOKEN_API)
        assert value.value.has_output
        assert value.value.is_valid
        assert not value.value.is_empty
        # Returning the referenced output would expose mutable endpoint
        # topology. This is a deliberate, permanent compatibility exclusion.
        assert not hasattr(value.value, "output")
        return True

    @compute_node(valid=())
    def inspect_signal(value: SIGNAL) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API)
        _assert_input_topology(value)
        assert value.value is True
        assert value.delta_value is True
        return True

    @compute_node(valid=())
    def inspect_tss(value: TSS[int]) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API | TSS_API)
        _assert_input_topology(value)
        assert set(value.output.values()) == {1}
        assert set(value.output.added()) == {1}
        assert value.output.was_added(1)
        return True

    @compute_node(valid=())
    def inspect_tsd(value: TSD[str, TS[int]]) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API | TSD_API)
        _assert_input_topology(value)
        peer = value.output
        assert peer.keys() == ["a"]
        child = peer.get("a")
        _assert_read_only_output(child)
        assert child.value == 1
        assert peer.key_from_value(child) == "a"
        assert peer.get("missing") is None
        assert peer.key_set.values() == ["a"]
        _assert_read_only_output(peer.key_set)
        return True

    @compute_node(valid=())
    def inspect_tsl(value: TSL[TS[int], Size[2]]) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API | ITERABLE_API)
        _assert_input_topology(value)
        assert value.output.keys() == [0, 1]
        child = value.output[0]
        _assert_read_only_output(child)
        assert child.value == 1
        assert value.output.key_from_value(child) == 0
        return True

    @compute_node(valid=())
    def inspect_tsb(value: TSB[_ApiContractPair]) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API | ITERABLE_API | {"as_schema"})
        _assert_input_topology(value)
        assert value.left.has_parent_input
        assert value.left.parent_input.key_from_value(value.left) == "left"
        assert value.left.bound and value.left.has_peer
        assert isinstance(value.left.output, _hgraph.TimeSeriesOutput)
        assert value.output.left.value == 1
        _assert_read_only_output(value.output.left)
        return True

    @compute_node(valid=())
    def inspect_tsw(value: TSW[int, WindowSize[2], WindowSize[1]]) -> TS[bool]:
        _assert_api(value, BASE_INPUT_API | TSW_API)
        _assert_input_topology(value)
        assert isinstance(value.output.value_times, np.ndarray)
        assert value.output.value_times.dtype == np.dtype("datetime64[us]")
        return True

    @graph
    def inspect_window(value: TS[int]) -> TS[bool]:
        return inspect_tsw(to_window(value, 2, 1))

    assert eval_node(inspect_ts, [1]) == [True]
    assert eval_node(inspect_ref, [1]) == [True]
    assert eval_node(inspect_signal, [True]) == [True]
    assert eval_node(inspect_tss, [{1}]) == [True]
    assert eval_node(inspect_tsd, [{"a": 1}]) == [True]
    assert eval_node(inspect_tsl, [{0: 1}]) == [True]
    assert eval_node(inspect_tsb, [{"left": 1}]) == [True]
    assert eval_node(inspect_window, [1]) == [True]


def test_compound_reference_exposes_items_but_never_output_traversal():
    @compute_node
    def inspect(value: REF[TSL[TS[int], Size[2]]]) -> TS[bool]:
        reference = value.value
        assert not reference.has_output
        assert not hasattr(reference, "output")
        assert len(reference) == 2
        assert reference.items == tuple(reference)
        assert reference[0] == reference.items[0]
        assert all(item.has_output and item.is_valid for item in reference.items)
        return True

    @graph
    def app(left: TS[int], right: TS[int]) -> TS[bool]:
        return inspect(combine[TSL[TS[int], Size[2]]](left, right))

    assert eval_node(app, [1], [2]) == [True]


def test_live_output_views_expose_the_complete_supported_api_inventory():
    @compute_node
    def inspect_ts(value: TS[int], _output: TS_OUT[int] = None) -> TS[int]:
        _assert_api(_output, BASE_OUTPUT_API)
        assert not hasattr(_output, "key_set")
        assert not hasattr(_output, "size")
        assert not hasattr(_output, "value_times")
        return value.value

    @compute_node
    def inspect_ref(
        value: REF[TS[int]], _output: REF[TS[int]] = None
    ) -> REF[TS[int]]:
        _assert_api(_output, BASE_OUTPUT_API)
        return value.value

    @compute_node
    def inspect_signal(value: SIGNAL, _output: SIGNAL = None) -> SIGNAL:
        _assert_api(_output, BASE_OUTPUT_API)
        return value.value

    @compute_node
    def inspect_tss(value: TS[int], _output: TSS_OUT[int] = None) -> TSS[int]:
        _assert_api(_output, BASE_OUTPUT_API | TSS_API | {"add", "remove"})
        return {value.value}

    @compute_node
    def inspect_tsd(
        value: TS[int], _output: TSD_OUT[str, TS[int]] = None
    ) -> TSD[str, TS[int]]:
        _assert_api(
            _output,
            BASE_OUTPUT_API
            | TSD_API
            | {"get_or_create"},
        )
        return {"value": value.value}

    @compute_node
    def inspect_tsl(
        value: TSL[TS[int], Size[2]],
        _output: TS_OUT[TSL[TS[int], Size[2]]] = None,
    ) -> TSL[TS[int], Size[2]]:
        _assert_api(_output, BASE_OUTPUT_API | ITERABLE_API)
        return value.delta_value

    @compute_node
    def inspect_tsb(
        value: TSB[_ApiContractPair], _output: TSB_OUT[_ApiContractPair] = None
    ) -> TSB[_ApiContractPair]:
        _assert_api(_output, BASE_OUTPUT_API | ITERABLE_API | {"as_schema"})
        return value.delta_value

    @compute_node
    def inspect_tsw(
        value: TS[int],
        _output: TSW_OUT[int, WindowSize[2], WindowSize[1]] = None,
    ) -> TSW[int, WindowSize[2], WindowSize[1]]:
        _assert_api(_output, BASE_OUTPUT_API | TSW_API)
        return value.value

    assert eval_node(inspect_ts, [1]) == [1]
    assert eval_node(inspect_ref, [1]) == [1]
    assert eval_node(inspect_signal, [True]) == [True]
    assert eval_node(inspect_tss, [1]) == [{1}]
    assert eval_node(inspect_tsd, [1]) == [{"value": 1}]
    assert eval_node(inspect_tsl, [{0: 1}]) == [{0: 1}]
    assert eval_node(inspect_tsb, [{"left": 1}]) == [{"left": 1}]
    assert eval_node(inspect_tsw, [1]) == [1]


def test_mutable_tsd_and_key_set_output_views_report_exact_native_changes():
    observations = []

    @compute_node
    def mutate(
        command: TS[int], _output: TSD_OUT[str, TS[int]] = None
    ) -> TSD[str, TS[int]]:
        if command.value == 1:
            _output["a"] = 10
            popped = None
        elif command.value == 2:
            _output["a"] = 20
            _output.get_or_create("b").value = 30
            popped = None
        else:
            popped = _output.pop("a")
            assert _output.pop("missing") is None

        key_set = _output.key_set
        current_a = _output.get("a")
        observations.append(
            {
                "keys": tuple(sorted(_output.keys())),
                "values": tuple(sorted(child.value for child in _output.values())),
                "items": _child_snapshot(sorted(_output.items())),
                "modified_keys": tuple(sorted(_output.modified_keys())),
                "valid_keys": tuple(sorted(_output.valid_keys())),
                "added_keys": tuple(sorted(_output.added_keys())),
                "removed_keys": tuple(sorted(_output.removed_keys())),
                "keys_from_children": tuple(
                    sorted(
                        _output.key_from_value(child)
                        for child in _output.values()
                    )
                ),
                "get": current_a.value if current_a is not None else None,
                "missing": _output.get("missing"),
                "popped_key": (
                    _output.key_from_value(popped) if popped is not None else None
                ),
                "key_set": (
                    tuple(sorted(key_set.values())),
                    tuple(sorted(key_set.added())),
                    tuple(sorted(key_set.removed())),
                ),
            }
        )

    assert eval_node(mutate, [1, 2, 3]) == [
        {"a": 10},
        {"a": 20, "b": 30},
        {"a": REMOVE},
    ]
    first, update, remove = observations
    assert first["added_keys"] == first["modified_keys"] == ("a",)
    assert first["valid_keys"] == ("a",)
    assert first["keys_from_children"] == ("a",)
    assert first["key_set"] == (("a",), ("a",), ())
    assert update["added_keys"] == ("b",)
    assert update["modified_keys"] == ("a", "b")
    assert update["valid_keys"] == ("a", "b")
    assert update["keys_from_children"] == ("a", "b")
    assert update["key_set"] == (("a", "b"), ("b",), ())
    assert remove["keys"] == ("b",)
    assert remove["modified_keys"] == ()
    assert remove["removed_keys"] == ("a",)
    assert remove["keys_from_children"] == ("b",)
    assert remove["popped_key"] == "a"
    assert remove["get"] is None
    assert remove["missing"] is None
    assert remove["key_set"] == (("b",), (), ("a",))


def test_mutable_tss_output_views_report_membership_and_exact_changes():
    observations = []

    @compute_node
    def mutate(command: TS[int], _output: TSS_OUT[int] = None) -> TSS[int]:
        if command.value == 1:
            assert _output.add(1)
            assert _output.add(2)
            assert not _output.add(2)
        else:
            assert _output.remove(1)
            assert _output.add(3)

        observations.append(
            (
                tuple(sorted(_output)),
                tuple(sorted(_output.values())),
                tuple(sorted(_output.added())),
                tuple(sorted(_output.removed())),
                _output.was_added(3),
                _output.was_removed(1),
                2 in _output,
                len(_output),
            )
        )

    assert eval_node(mutate, [1, 2]) == [{1, 2}, {Removed(1), 3}]
    assert observations == [
        ((1, 2), (1, 2), (1, 2), (), False, False, True, 2),
        ((2, 3), (2, 3), (3,), (1,), True, True, True, 2),
    ]


def test_tss_cancelled_writes_only_publish_initial_validity_and_net_changes():
    wakes = []

    @compute_node
    def produce(step: TS[int], _output: TSS_OUT[int] = None) -> TSS[int]:
        if step.value == 1:
            assert _output.add(5)
        elif step.value == 2:
            assert _output.add(8)
            assert _output.remove(8)
        elif step.value == 3:
            assert _output.remove(5)
            assert _output.add(5)
        elif step.value == 4:
            assert _output.add(8)
            return frozenset({5})
        else:
            assert _output.add(9)
            assert _output.add(8)
            assert _output.remove(8)

    @compute_node(valid=())
    def watch(members: TSS[int]) -> TS[int]:
        assert members.valid and members.modified
        wakes.append((members.value, members.delta_value))
        return len(wakes)

    @graph
    def probe(step: TS[int]) -> TS[int]:
        return watch(produce(step))

    assert eval_node(probe, [1, 2, 3, 4, 5]) == [1, None, None, None, 2]
    assert wakes == [({5}, {5}), ({5, 9}, {9})]
    wakes.clear()
    assert eval_node(probe, [2, 2]) == [1, None]
    assert wakes == [(set(), set())]


def test_mutable_structural_outputs_expose_complete_child_ranges():
    list_observations = []
    bundle_observations = []

    @compute_node
    def mutate_list(
        command: TS[int],
        _output: TS_OUT[TSL[TS[int], Size[2]]] = None,
    ) -> TSL[TS[int], Size[2]]:
        _output[0].value = command.value
        if command.value == 2:
            _output[1].value = 20
        list_observations.append(
            {
                "keys": tuple(_output.keys()),
                "values": tuple(child.value for child in _output.values()),
                "modified_keys": tuple(_output.modified_keys()),
                "valid_keys": tuple(_output.valid_keys()),
                "key_from_values": tuple(
                    _output.key_from_value(child) for child in _output.values()
                ),
                "key_from_items": tuple(
                    _output.key_from_value(child) for _, child in _output.items()
                ),
            }
        )

    @compute_node
    def mutate_bundle(
        command: TS[int], _output: TSB_OUT[_ApiContractPair] = None
    ) -> TSB[_ApiContractPair]:
        _output.left.value = command.value
        if command.value == 2:
            _output.right.value = "two"
        bundle_observations.append(
            {
                "keys": tuple(_output.keys()),
                "values": tuple(child.value for child in _output.values()),
                "modified_keys": tuple(_output.modified_keys()),
                "valid_keys": tuple(_output.valid_keys()),
                "key_from_values": tuple(
                    _output.key_from_value(child) for child in _output.values()
                ),
                "key_from_items": tuple(
                    _output.key_from_value(child) for _, child in _output.items()
                ),
                "schema": _output.as_schema is _output,
            }
        )

    assert eval_node(mutate_list, [1, 2]) == [{0: 1}, {0: 2, 1: 20}]
    assert list_observations == [
        {
            "keys": (0, 1),
            "values": (1, None),
            "modified_keys": (0,),
            "valid_keys": (0,),
            "key_from_values": (0, 1),
            "key_from_items": (0, 1),
        },
        {
            "keys": (0, 1),
            "values": (2, 20),
            "modified_keys": (0, 1),
            "valid_keys": (0, 1),
            "key_from_values": (0, 1),
            "key_from_items": (0, 1),
        },
    ]

    assert eval_node(mutate_bundle, [1, 2]) == [
        {"left": 1},
        {"left": 2, "right": "two"},
    ]
    assert bundle_observations == [
        {
            "keys": ("left", "right"),
            "values": (1, None),
            "modified_keys": ("left",),
            "valid_keys": ("left",),
            "key_from_values": ("left", "right"),
            "key_from_items": ("left", "right"),
            "schema": True,
        },
        {
            "keys": ("left", "right"),
            "values": (2, "two"),
            "modified_keys": ("left", "right"),
            "valid_keys": ("left", "right"),
            "key_from_values": ("left", "right"),
            "key_from_items": ("left", "right"),
            "schema": True,
        },
    ]


def _child_snapshot(items):
    return tuple(
        (key, child.value, child.valid, child.modified)
        for key, child in items
    )


def test_tsd_input_views_distinguish_added_modified_valid_and_removed_items():
    observations = []

    @compute_node(valid=())
    def inspect(value: TSD[str, TS[int]]) -> TS[int]:
        key_set = value.key_set
        observations.append(
            {
                "iter": tuple(sorted(value)),
                "keys": tuple(sorted(value.keys())),
                "values": tuple(sorted(child.value for child in value.values())),
                "items": _child_snapshot(sorted(value.items())),
                "modified": _child_snapshot(sorted(value.modified_items())),
                "modified_keys": tuple(sorted(value.modified_keys())),
                "modified_values": tuple(
                    sorted(child.value for child in value.modified_values())
                ),
                "valid": _child_snapshot(sorted(value.valid_items())),
                "valid_keys": tuple(sorted(value.valid_keys())),
                "valid_values": tuple(
                    sorted(child.value for child in value.valid_values())
                ),
                "added": _child_snapshot(sorted(value.added_items())),
                "added_keys": tuple(sorted(value.added_keys())),
                "added_values": tuple(
                    sorted(child.value for child in value.added_values())
                ),
                "removed": _child_snapshot(sorted(value.removed_items())),
                "removed_keys": tuple(sorted(value.removed_keys())),
                "removed_values": tuple(
                    child.value for child in value.removed_values()
                ),
                "removed_value_keys": tuple(
                    sorted(
                        value.key_from_value(child)
                        for child in value.removed_values()
                    )
                ),
                "removed_item_value_keys": tuple(
                    sorted(
                        value.key_from_value(child)
                        for _, child in value.removed_items()
                    )
                ),
                "get": value.get("a").value if value.get("a") is not None else None,
                "missing": value.get("missing"),
                "key_set": (
                    tuple(sorted(key_set.values())),
                    tuple(sorted(key_set.added())),
                    tuple(sorted(key_set.removed())),
                ),
                "keys_from_children": tuple(
                    sorted(
                        value.key_from_value(child) for child in value.values()
                    )
                ),
            }
        )
        return len(value)

    assert eval_node(
        inspect,
        [
            {"a": 1},
            {"a": 2, "b": 3},
            {"a": REMOVE},
            {"a": 4},
        ],
    ) == [1, 2, 1, 2]

    first, update, remove, readd = observations
    assert first["added_keys"] == ("a",)
    assert first["modified_keys"] == ("a",)
    assert first["added"] == first["modified"]
    assert first["keys_from_children"] == ("a",)
    assert first["key_set"] == (("a",), ("a",), ())

    assert update["keys"] == ("a", "b")
    assert update["added_keys"] == ("b",)
    assert update["modified_keys"] == ("a", "b")
    assert update["added_values"] == (3,)
    assert update["modified_values"] == (2, 3)
    assert update["keys_from_children"] == ("a", "b")
    assert update["valid_keys"] == ("a", "b")
    assert update["key_set"] == (("a", "b"), ("b",), ())

    assert remove["keys"] == ("b",)
    assert remove["added_keys"] == ()
    assert remove["modified_keys"] == ()
    assert remove["removed_keys"] == ("a",)
    assert tuple(key for key, *_ in remove["removed"]) == ("a",)
    assert remove["removed_value_keys"] == ("a",)
    assert remove["removed_item_value_keys"] == ("a",)
    assert remove["get"] is None
    assert remove["keys_from_children"] == ("b",)
    assert remove["missing"] is None
    assert remove["key_set"] == (("b",), (), ("a",))

    assert readd["added_keys"] == ("a",)
    assert readd["modified_keys"] == ("a",)
    assert readd["removed_keys"] == ()


def test_tsd_same_evaluation_write_erase_restore_is_modified_to_producer_and_consumer():
    """Issue #1922: a key written, erased and restored in one producer
    evaluation -- and a held key erased and restored twice -- is live at the
    end of that evaluation carrying the final write. The producer's ``_output``
    and a downstream input therefore agree that the key is added/modified and
    never removed, including the canonical ``delta_value``."""
    producer_observations = []
    consumer_observations = []

    def snapshot(view):
        return {
            "added": tuple(sorted(view.added_keys())),
            "removed": tuple(sorted(view.removed_keys())),
            "modified": tuple(
                sorted((key, child.value) for key, child in view.modified_items())
            ),
            "delta": tuple(
                sorted((key, value) for key, value in dict(view.delta_value).items())
            ),
        }

    @compute_node
    def produce(
        command: TS[int], _output: TSD_OUT[str, TS[int]] = None
    ) -> TSD[str, TS[int]]:
        if command.value == 1:
            _output["held"] = 10
        else:
            _output["new"] = 1
            popped_new = _output.pop("new")
            assert popped_new is not None and popped_new.valid and popped_new.value == 1
            _output["new"] = 2

            popped_held_1 = _output.pop("held")
            assert popped_held_1 is not None and popped_held_1.valid and popped_held_1.value == 10
            _output["held"] = 11
            popped_held_2 = _output.pop("held")
            assert popped_held_2 is not None and popped_held_2.valid and popped_held_2.value == 11
            _output["held"] = 12
        producer_observations.append(snapshot(_output))

    @compute_node(valid=())
    def consume(value: TSD[str, TS[int]]) -> TS[int]:
        consumer_observations.append(snapshot(value))
        return len(value)

    @graph
    def probe(command: TS[int]) -> TS[int]:
        return consume(produce(command))

    assert eval_node(probe, [1, 2]) == [1, 2]

    expected = [
        {
            "added": ("held",),
            "removed": (),
            "modified": (("held", 10),),
            "delta": (("held", 10),),
        },
        {
            "added": ("new",),
            "removed": (),
            "modified": (("held", 12), ("new", 2)),
            "delta": (("held", 12), ("new", 2)),
        },
    ]
    assert producer_observations == expected
    assert consumer_observations == expected


def test_tsd_same_evaluation_add_and_remove_cancels_without_ticking():
    """Issue #2005: when an already-valid TSD output adds and removes a key in
    the same evaluation so the net delta is empty, neither the dictionary nor
    its key_set ticks and downstream consumers do not wake."""
    dict_wakes = []
    key_set_wakes = []

    @compute_node
    def produce(
        step: TS[int], _output: TSD_OUT[str, TS[int]] = None
    ) -> TSD[str, TS[int]]:
        if step.value == 1:
            _output["held"] = 10
        elif step.value == 2:
            _output["tmp"] = 1
            del _output["tmp"]
        elif step.value == 3:
            _output["held"] = 20
            _output["tmp"] = 2
            popped_tmp = _output.pop("tmp")
            assert popped_tmp is not None and popped_tmp.valid and popped_tmp.value == 2
        elif step.value == 4:
            _output["a"] = 1
            _output["b"] = 2
            del _output["a"]
            del _output["b"]

    @compute_node(valid=())
    def watch_dict(value: TSD[str, TS[int]]) -> TS[int]:
        assert value.modified
        dict_wakes.append(dict(value.delta_value))
        return len(dict_wakes)

    @compute_node(valid=())
    def watch_keys(ks: TSS[str]) -> TS[int]:
        assert ks.modified
        key_set_wakes.append((tuple(sorted(ks.added())), tuple(sorted(ks.removed()))))
        return len(key_set_wakes)

    @graph
    def probe_dict(step: TS[int]) -> TS[int]:
        return watch_dict(produce(step))

    @graph
    def probe_keys(step: TS[int]) -> TS[int]:
        return watch_keys(produce(step).key_set)

    assert eval_node(produce, [1, 2, 3, 4]) == [{"held": 10}, None, {"held": 20}, None]
    assert eval_node(probe_dict, [1, 2, 3, 4]) == [1, None, 2, None]
    assert dict_wakes == [{"held": 10}, {"held": 20}]
    assert eval_node(probe_keys, [1, 2, 3, 4]) == [1, None, None, None]
    assert key_set_wakes == [(("held",), ())]

    nested_wakes = []

    @compute_node
    def produce_nested(
        step: TS[int], _output: TSD_OUT[int, TSD[int, TS[int]]] = None
    ) -> TSD[int, TSD[int, TS[int]]]:
        if step.value == 1:
            _output.get_or_create(5)[1] = 3
        elif step.value == 2:
            _output[5][8] = 2
            del _output[5][8]
        elif step.value == 3:
            _output.get_or_create(9)[1] = 10
            del _output[9]
        elif step.value == 4:
            _output[5][1] = 3
            _output[5][8] = 2
            del _output[5][8]

    @compute_node(valid=())
    def watch_nested(value: TSD[int, TSD[int, TS[int]]]) -> TS[int]:
        assert value.modified
        nested_wakes.append(len(value))
        return len(nested_wakes)

    @graph
    def probe_nested(step: TS[int]) -> TS[int]:
        return watch_nested(produce_nested(step))

    assert eval_node(produce_nested, [1, 2, 3, 4]) == [{5: {1: 3}}, None, None, {5: {1: 3}}]
    assert eval_node(probe_nested, [1, 2, 3, 4]) == [1, None, None, 2]
    assert nested_wakes == [1, 1]


def test_tsd_pop_same_evaluation_and_held_keys_preserve_readable_views():
    """Issue #2005 regression guard: popping a same-evaluation-added key whose
    slot is immediately reclaimed must still return a valid, readable view."""
    scalar_obs = []

    @compute_node
    def pop_scalar(
        step: TS[int], _output: TSD_OUT[str, TS[int]] = None
    ) -> TSD[str, TS[int]]:
        if step.value == 1:
            _output["held"] = 2
        elif step.value == 2:
            _output["fresh"] = 1
            fresh_view = _output.pop("fresh")
            assert fresh_view is not None
            scalar_obs.append(
                ("fresh", fresh_view.valid, fresh_view.value, _output.key_from_value(fresh_view))
            )
            # Re-writing the same key must not corrupt the popped view.
            _output["fresh"] = 99
            assert fresh_view.valid and fresh_view.value == 1
            del _output["fresh"]

            held_view = _output.pop("held")
            assert held_view is not None
            scalar_obs.append(
                ("held", held_view.valid, held_view.value, _output.key_from_value(held_view))
            )

    assert eval_node(pop_scalar, [1, 2]) == [{"held": 2}, {"held": REMOVE}]
    assert scalar_obs == [
        ("fresh", True, 1, "fresh"),
        ("held", True, 2, "held"),
    ]

    nested_obs = []

    @compute_node
    def pop_nested(
        step: TS[int], _output: TSD_OUT[str, TSD[str, TS[int]]] = None
    ) -> TSD[str, TSD[str, TS[int]]]:
        if step.value == 1:
            _output.get_or_create("held")["x"] = 10
        elif step.value == 2:
            _output.get_or_create("fresh")["y"] = 20
            fresh_view = _output.pop("fresh")
            assert fresh_view is not None
            nested_obs.append(
                (
                    fresh_view.valid,
                    dict(fresh_view.value),
                    fresh_view["y"].valid,
                    fresh_view["y"].value,
                    _output.key_from_value(fresh_view),
                )
            )

    assert eval_node(pop_nested, [1, 2]) == [{"held": {"x": 10}}, None]
    assert nested_obs == [(True, {"y": 20}, True, 20, "fresh")]

    obj_obs = []

    @compute_node
    def pop_object(
        step: TS[int], _output: TSD_OUT[str, TS[object]] = None
    ) -> TSD[str, TS[object]]:
        if step.value == 1:
            _output["held"] = ("keep", 1)
        elif step.value == 2:
            sentinel = ("fresh", 7)
            _output["fresh"] = sentinel
            fresh_view = _output.pop("fresh")
            assert fresh_view is not None
            obj_obs.append((fresh_view.valid, fresh_view.value))

    assert eval_node(pop_object, [1, 2]) == [{"held": ("keep", 1)}, None]
    assert obj_obs == [(True, ("fresh", 7))]


def test_tss_switch_sibling_sees_forwarded_result_cancellation():
    observations = []
    flags = []
    wakes = []

    @compute_node
    def produce(step: TS[int], _output: TSS_OUT[int] = None) -> TSS[int]:
        if step.value == 1:
            return frozenset({5})
        prior = _output.last_modified_time
        if step.value in (2, 5):
            _output.value = frozenset({5, 8})
            assert _output.last_modified_time == step.last_modified_time
            assert tuple(_output.added()) == (8,)
            assert not tuple(_output.removed())
        else:
            assert _output.add(8)
        assert _output.modified
        if step.value == 2:
            _output.value = frozenset({5})
            flags.append((_output.modified, _output.last_modified_time == prior))
        elif step.value == 3:
            return frozenset({5})
        elif step.value == 4:
            return {Removed(8)}
        else:
            _output.value = frozenset({5, 9})
            assert _output.modified
            assert tuple(_output.added()) == (9,)
            assert not tuple(_output.removed())

    @sink_node
    def count_wakes(members: TSS[int]):
        wakes.append((members.value, members.delta_value))

    @sink_node(active=("step",))
    def observe(step: TS[int], members: TSS[int]):
        observations.append((members.output.modified, members.modified))

    @graph
    def branch(step: TS[int]) -> TSS[int]:
        members = produce(step)
        observe(step, members)
        count_wakes(members)
        return members

    @graph
    def run(key: TS[str], step: TS[int]) -> TSS[int]:
        return switch_(key, {"a": branch}, step)

    assert eval_node(run, ["a", None, None, None, None], [1, 2, 3, 4, 5]) == [
        {5}, None, None, None, {9}
    ]
    assert observations == [(True, True), (False, False), (False, False), (False, False), (True, True)]
    assert flags == [(False, True)]
    assert wakes == [({5}, {5}), ({5, 9}, {9})]


def test_tsd_forwarded_switch_and_map_cancellation_does_not_tick():
    """Issue #2005: TSD outputs written through nested-boundary forwarding
    writers (switch_ branch, map_ child) must cancel cleanly without ticking
    or waking downstream consumers."""
    producer_flags = []
    switch_dict_wakes = []
    switch_key_wakes = []

    @compute_node
    def produce(
        step: TS[int], _output: TSD_OUT[str, TS[int]] = None
    ) -> TSD[str, TS[int]]:
        if step.value == 1:
            _output["held"] = 10
        elif step.value == 2:
            _output["tmp"] = 1
            assert _output.modified
            assert _output.key_set.modified
            del _output["tmp"]
        elif step.value == 3:
            _output["held"] = 20
            _output["tmp"] = 2
            popped = _output.pop("tmp")
            assert popped is not None and popped.valid and popped.value == 2
        elif step.value == 4:
            _output["a"] = 1
            _output["b"] = 2
            del _output["a"]
            del _output["b"]
        producer_flags.append((step.value, _output.modified, _output.key_set.modified))

    @graph
    def switched_produce(key: TS[str], step: TS[int]) -> TSD[str, TS[int]]:
        return switch_(key, {"a": produce}, step)

    @compute_node(valid=())
    def watch_switch_dict(value: TSD[str, TS[int]]) -> TS[int]:
        assert value.modified
        switch_dict_wakes.append(dict(value.delta_value))
        return len(switch_dict_wakes)

    @compute_node(valid=())
    def watch_switch_keys(ks: TSS[str]) -> TS[int]:
        assert ks.modified
        switch_key_wakes.append((tuple(sorted(ks.added())), tuple(sorted(ks.removed()))))
        return len(switch_key_wakes)

    @graph
    def probe_switch_dict(key: TS[str], step: TS[int]) -> TS[int]:
        return watch_switch_dict(switched_produce(key, step))

    @graph
    def probe_switch_keys(key: TS[str], step: TS[int]) -> TS[int]:
        return watch_switch_keys(switched_produce(key, step).key_set)

    assert eval_node(switched_produce, ["a", None, None, None], [1, 2, 3, 4]) == [
        {"held": 10},
        None,
        {"held": 20},
        None,
    ]
    assert producer_flags == [
        (1, True, True),
        (2, False, False),
        (3, True, False),
        (4, False, False),
    ]
    assert eval_node(probe_switch_dict, ["a", None, None, None], [1, 2, 3, 4]) == [
        1,
        None,
        2,
        None,
    ]
    assert switch_dict_wakes == [{"held": 10}, {"held": 20}]
    assert eval_node(probe_switch_keys, ["a", None, None, None], [1, 2, 3, 4]) == [
        1,
        None,
        None,
        None,
    ]
    assert switch_key_wakes == [(("held",), ())]

    map_wakes = []

    @graph
    def produce_graph(step: TS[int]) -> TSD[str, TS[int]]:
        return produce(step)

    @graph
    def mapped_produce(steps: TSD[str, TS[int]]) -> TSD[str, TSD[str, TS[int]]]:
        return map_(produce_graph, steps)

    @compute_node(valid=())
    def watch_map(value: TSD[str, TSD[str, TS[int]]]) -> TS[int]:
        assert value.modified
        map_wakes.append({k: dict(v) for k, v in dict(value.delta_value).items()})
        return len(map_wakes)

    @graph
    def probe_map(steps: TSD[str, TS[int]]) -> TS[int]:
        return watch_map(mapped_produce(steps))

    steps_seq = [
        {"m1": 1, "m2": 1},
        {"m1": 2, "m2": 2},
        {"m1": 3, "m2": 2},
        {"m1": 4},
    ]
    assert eval_node(mapped_produce, steps_seq) == [
        {"m1": {"held": 10}, "m2": {"held": 10}},
        None,
        {"m1": {"held": 20}},
        None,
    ]
    assert eval_node(probe_map, steps_seq) == [1, None, 2, None]
    assert map_wakes == [
        {"m1": {"held": 10}, "m2": {"held": 10}},
        {"m1": {"held": 20}},
    ]


@dataclass(frozen=True)
class _InvalidationTestEntry(CompoundScalar):
    quantity: int


def test_tsd_invalidation_defers_dict_and_key_set_notifications():
    """Issue #2198: defer TSD dictionary and key-set invalidation wakes until
    writes settle, while retaining the wake for a genuine transition to invalid."""
    def check_sequence(writer_node, make_value, value_ts):
        dict_events = []
        key_events = []

        @compute_node(valid=())
        def watch_dict(value: TSD[int, TS[int]]) -> TS[str]:
            tag = "v" if value.valid else "i"
            dict_events.append((tag, value.modified, value.valid, dict(value.delta_value) if value.valid else None))
            return f"{tag}{len(dict_events)}"

        @compute_node(valid=())
        def watch_dict_entry(value: TSD[int, TS[_InvalidationTestEntry]]) -> TS[str]:
            tag = "v" if value.valid else "i"
            dict_events.append((tag, value.modified, value.valid, dict(value.delta_value) if value.valid else None))
            return f"{tag}{len(dict_events)}"

        @compute_node(valid=())
        def watch_keys(ks: TSS[int]) -> TS[str]:
            tag = "v" if ks.valid else "i"
            key_events.append((tag, ks.modified, ks.valid))
            return f"{tag}{len(key_events)}"

        dict_watcher = watch_dict if value_ts is int else watch_dict_entry

        @graph
        def probe_dict(step: TS[int]) -> TS[str]:
            return dict_watcher(writer_node(step))

        @graph
        def probe_keys(step: TS[int]) -> TS[str]:
            return watch_keys(writer_node(step).key_set)

        steps = [1, 2, 3, 4]
        assert eval_node(probe_dict, steps) == [None, "v1", "v2", "i3"]
        assert eval_node(probe_keys, steps) == [None, "v1", None, "i2"]
        assert dict_events == [
            ("v", True, True, {1: make_value(10)}),
            ("v", True, True, {1: make_value(20)}),
            ("i", False, False, None),
        ]
        assert key_events == [
            ("v", True, True),
            ("i", False, False),
        ]

    def run_step(step, output, make_value):
        if step.value == 1:
            output[8] = make_value(80)
            output.invalidate()
            assert not output.valid
            assert not output.modified
            assert output.delta_value is None
            assert not output.key_set.valid
            assert not output.key_set.modified
        elif step.value == 2:
            output[1] = make_value(10)
        elif step.value == 3:
            output.invalidate()
            output[1] = make_value(20)
            assert output.valid
            assert output.modified
            assert not output.key_set.modified
        elif step.value == 4:
            output.invalidate()
            assert not output.valid

    @compute_node
    def int_writer(step: TS[int], _output: TSD_OUT[int, TS[int]] = None) -> TSD[int, TS[int]]:
        run_step(step, _output, lambda v: v)

    @compute_node
    def entry_writer(
        step: TS[int], _output: TSD_OUT[int, TS[_InvalidationTestEntry]] = None
    ) -> TSD[int, TS[_InvalidationTestEntry]]:
        run_step(step, _output, lambda v: _InvalidationTestEntry(quantity=v))

    check_sequence(int_writer, lambda v: v, int)
    check_sequence(entry_writer, lambda v: _InvalidationTestEntry(quantity=v), _InvalidationTestEntry)

    # Empty republication and invalidate/touch/restore key 1 must keep key set quiet.
    empty_dict_events = []
    empty_key_events = []

    @compute_node
    def empty_writer(step: TS[int], _output: TSD_OUT[int, TS[int]] = None) -> TSD[int, TS[int]]:
        if step.value == 1:
            _output.value = {}
        elif step.value == 2:
            _output.invalidate()
            _output.value = {}
            assert _output.valid and _output.modified and not _output.key_set.modified
        elif step.value == 3:
            _output[1] = 10
        elif step.value == 4:
            _output.invalidate()
            _output.value = {1: 20}
            assert _output.valid and _output.modified and not _output.key_set.modified
        elif step.value == 5:
            _output.invalidate()
            _output.value = {}
            assert _output.valid and _output.modified and _output.key_set.modified

    @compute_node(valid=())
    def watch_empty_dict(value: TSD[int, TS[int]]) -> TS[str]:
        empty_dict_events.append((value.valid, value.modified))
        return f"v{len(empty_dict_events)}"

    @compute_node(valid=())
    def watch_empty_keys(ks: TSS[int]) -> TS[str]:
        empty_key_events.append((ks.valid, ks.modified))
        return f"v{len(empty_key_events)}"

    @graph
    def probe_empty_dict(step: TS[int]) -> TS[str]:
        return watch_empty_dict(empty_writer(step))

    @graph
    def probe_empty_keys(step: TS[int]) -> TS[str]:
        return watch_empty_keys(empty_writer(step).key_set)

    assert eval_node(probe_empty_dict, [1, 2, 3, 4, 5]) == ["v1", "v2", "v3", "v4", "v5"]
    assert eval_node(probe_empty_keys, [1, 2, 3, 4, 5]) == ["v1", None, "v2", None, "v3"]
    assert empty_dict_events == [(True, True)] * 5
    assert empty_key_events == [(True, True)] * 3


def test_tsl_input_views_expose_ordered_complete_modified_and_valid_ranges():
    observations = []

    @compute_node(valid=())
    def inspect(value: TSL[TS[int], Size[3]]) -> TS[int]:
        observations.append(
            {
                "iter": tuple(child.value for child in value),
                "keys": tuple(value.keys()),
                "items": _child_snapshot(value.items()),
                "modified": _child_snapshot(value.modified_items()),
                "modified_keys": tuple(value.modified_keys()),
                "modified_values": tuple(child.value for child in value.modified_values()),
                "valid": _child_snapshot(value.valid_items()),
                "valid_keys": tuple(value.valid_keys()),
                "valid_values": tuple(child.value for child in value.valid_values()),
                "keys_from_children": (
                    value.key_from_value(value[1]),
                    value.key_from_value(value.values()[1]),
                    value.key_from_value(dict(value.items())[1]),
                ),
            }
        )
        return len(value)

    assert eval_node(inspect, [{0: 1}, {1: 2}, {0: 3}]) == [3, 3, 3]
    assert observations[0]["keys"] == (0, 1, 2)
    assert observations[0]["iter"] == (1, None, None)
    assert observations[0]["modified_keys"] == (0,)
    assert observations[0]["valid_keys"] == (0,)
    assert observations[0]["keys_from_children"] == (1, 1, 1)
    assert observations[1]["modified_keys"] == (1,)
    assert observations[1]["valid_keys"] == (0, 1)
    assert observations[2]["modified_values"] == (3,)


def test_tsb_input_views_expose_named_complete_modified_and_valid_ranges():
    observations = []

    @compute_node(valid=())
    def inspect(value: TSB[_ApiContractPair]) -> TS[int]:
        observations.append(
            {
                "keys": tuple(value.keys()),
                "items": _child_snapshot(value.items()),
                "modified": _child_snapshot(value.modified_items()),
                "modified_keys": tuple(value.modified_keys()),
                "modified_values": tuple(child.value for child in value.modified_values()),
                "valid": _child_snapshot(value.valid_items()),
                "valid_keys": tuple(value.valid_keys()),
                "valid_values": tuple(child.value for child in value.valid_values()),
                "keys_from_children": (
                    value.key_from_value(value.right),
                    value.key_from_value(value.values()[1]),
                    value.key_from_value(dict(value.items())["right"]),
                ),
                "schema": value.as_schema is value,
            }
        )
        return len(value)

    assert eval_node(inspect, [{"left": 1}, {"right": "two"}]) == [2, 2]
    assert observations[0]["keys"] == ("left", "right")
    assert observations[0]["modified_keys"] == ("left",)
    assert observations[0]["valid_keys"] == ("left",)
    assert observations[0]["keys_from_children"] == ("right", "right", "right")
    assert observations[0]["schema"]
    assert observations[1]["modified_keys"] == ("right",)
    assert observations[1]["valid_keys"] == ("left", "right")


def test_key_from_value_rejects_foreign_unresolved_structural_children():
    @compute_node(valid=())
    def inspect(
        left_list: TSL[TS[int], Size[2]],
        right_list: TSL[TS[int], Size[2]],
        left_bundle: TSB[_ApiContractPair],
        right_bundle: TSB[_ApiContractPair],
    ) -> TS[bool]:
        assert left_list.key_from_value(left_list[1]) == 1
        assert left_bundle.key_from_value(left_bundle.right) == "right"
        assert left_list.key_from_value(right_list[1]) is None
        assert left_bundle.key_from_value(right_bundle.right) is None
        return True

    assert eval_node(
        inspect,
        [{0: 1}],
        [{0: 2}],
        [{"left": 3}],
        [{"left": 4}],
    ) == [True]


def test_tss_input_views_expose_membership_and_exact_change_classification():
    observations = []

    @compute_node(valid=())
    def inspect(value: TSS[int]) -> TS[int]:
        observations.append(
            (
                tuple(sorted(value)),
                tuple(sorted(value.values())),
                tuple(sorted(value.added())),
                tuple(sorted(value.removed())),
                value.was_added(1),
                value.was_added(3),
                value.was_removed(1),
                2 in value,
                len(value),
            )
        )
        return len(value)

    assert eval_node(inspect, [{1, 2}, {Removed(1), 3}]) == [2, 2]
    assert observations == [
        ((1, 2), (1, 2), (1, 2), (), True, False, False, True, 2),
        ((2, 3), (2, 3), (3,), (1,), False, True, True, True, 2),
    ]


def test_tsw_input_views_expose_configuration_population_and_time_metadata():
    observations = []

    @compute_node
    def inspect(value: TSW[int, WindowSize[3], WindowSize[2]]) -> TS[int]:
        observations.append(
            {
                "size": value.size,
                "min_size": value.min_size,
                "length": len(value),
                "values": value.value,
                "times": value.value_times,
                "first_modified_time": value.first_modified_time,
                "has_removed_value": value.has_removed_value,
                "removed_value": value.removed_value,
            }
        )
        return len(value)

    @graph
    def app(value: TS[int]) -> TS[int]:
        return inspect(to_window(value, 3, 2))

    assert eval_node(app, [1, 2, 3, 4]) == [1, 2, 3, 3]
    assert [
        (item["size"], item["min_size"], item["length"])
        for item in observations
    ] == [
        (3, 2, 1),
        (3, 2, 2),
        (3, 2, 3),
        (3, 2, 3),
    ]
    assert all(isinstance(item["values"], np.ndarray) for item in observations)
    assert all(isinstance(item["times"], np.ndarray) for item in observations)
    assert all(
        item["times"].dtype == np.dtype("datetime64[us]")
        for item in observations
    )
    assert observations[0]["values"].tolist() == [1]
    assert observations[2]["values"].tolist() == [1, 2, 3]
    assert observations[3]["values"].tolist() == [2, 3, 4]
    assert observations[0]["times"].tolist() == [MIN_ST]
    assert observations[2]["times"].tolist() == [
        MIN_ST,
        MIN_ST + MIN_TD,
        MIN_ST + 2 * MIN_TD,
    ]
    assert observations[3]["times"].tolist() == [
        MIN_ST + MIN_TD,
        MIN_ST + 2 * MIN_TD,
        MIN_ST + 3 * MIN_TD,
    ]
    assert observations[0]["first_modified_time"] == MIN_ST
    assert observations[3]["first_modified_time"] == MIN_ST + MIN_TD
    assert observations[3]["has_removed_value"]
    assert observations[3]["removed_value"] == 1


def test_tsw_output_views_expose_numpy_compatible_value_and_time_buffers():
    observations = []

    @compute_node
    def mutate(
        value: TS[int],
        _output: TSW_OUT[int, WindowSize[3], WindowSize[2]] = None,
    ) -> TSW[int, WindowSize[3], WindowSize[2]]:
        _output.value = value.value
        observations.append(
            {
                "size": _output.size,
                "min_size": _output.min_size,
                "length": len(_output),
                "values": _output.value,
                "times": _output.value_times,
                "first_modified_time": _output.first_modified_time,
                "has_removed_value": _output.has_removed_value,
                "removed_value": _output.removed_value,
            }
        )

    assert eval_node(mutate, [1, 2, 3, 4]) == [1, 2, 3, 4]
    assert all(isinstance(item["values"], np.ndarray) for item in observations)
    assert all(isinstance(item["times"], np.ndarray) for item in observations)
    assert all(
        item["times"].dtype == np.dtype("datetime64[us]")
        for item in observations
    )
    assert observations[0]["values"].tolist() == [1]
    assert observations[3]["values"].tolist() == [2, 3, 4]
    assert observations[3]["times"].tolist() == [
        MIN_ST + MIN_TD,
        MIN_ST + 2 * MIN_TD,
        MIN_ST + 3 * MIN_TD,
    ]
    assert observations[3]["size"] == 3
    assert observations[3]["min_size"] == 2
    assert observations[3]["length"] == 3
    assert observations[3]["first_modified_time"] == MIN_ST + MIN_TD
    assert observations[3]["has_removed_value"]
    assert observations[3]["removed_value"] == 1


def test_duration_tsw_exposes_timedelta_configuration():
    period = 3 * MIN_TD
    minimum = MIN_TD
    observations = []

    @compute_node
    def inspect(
        value: TSW[int, WindowSize[MIN_TD * 3], WindowSize[MIN_TD]],
    ) -> TS[int]:
        observations.append((value.size, value.min_size))
        return len(value)

    @graph
    def app(value: TS[int]) -> TS[int]:
        return inspect(to_window(value, period, minimum))

    assert eval_node(app, [1, 2]) == [1, 2, None, None, 1, 0]
    assert observations == [(period, minimum)] * 4


def test_duration_minimum_distinguishes_explicit_zero_from_omission():
    from hgraph import mean

    @graph
    def immediate(value: TS[int]) -> TS[float]:
        return mean(to_window(value, 2 * MIN_TD, min_window_period=0 * MIN_TD))

    @graph
    def warmed(value: TS[int]) -> TS[float]:
        return mean(to_window(value, 2 * MIN_TD))

    assert eval_node(immediate, [2, 4, 6]) == [2.0, 3.0, 4.0, 5.0, 6.0]
    assert eval_node(warmed, [2, 4, 6]) == [None, None, 4.0]


def test_window_delta_preserves_original_times_on_quiet_expiry_arrival_and_clear():
    observations = []

    @compute_node(valid=())
    def observe(w: TSW[int, WindowSize[2 * MIN_TD], WindowSize[0 * MIN_TD]]) -> TS[int]:
        change = w.window_delta
        np.testing.assert_equal(change, w.output.window_delta)
        observations.append((
            change["cleared"], tuple(change["added"]),
            tuple((sample["time"], sample["value"]) for sample in change["removed"]),
            tuple(w.removed_values()), w.delta_value,
        ))
        return len(w)

    @graph
    def app(data: TS[int], reset: SIGNAL) -> TS[int]:
        return observe(to_window(data, 2 * MIN_TD, 0 * MIN_TD, reset=reset))

    assert eval_node(app, [7, 7, None, None, 9, None, None],
                     [None, None, None, None, None, True, True]) == [1, 2, None, 1, 1, 0, 0]
    assert observations == [
        (False, (7,), (), (), 7),
        (False, (7,), (), (), 7),
        (False, (), ((MIN_ST, 7),), (7,), None),
        (False, (9,), ((MIN_ST + MIN_TD, 7),), (7,), 9),
        (True, (), ((MIN_ST + 4 * MIN_TD, 9),), (9,), None),
        (True, (), (), (), None),
    ]


def test_window_owner_can_append_after_scheduled_expiry_and_replace_all_samples():
    changes = []

    @compute_node
    def publish(
        operation: TS[str],
        _output: TSW_OUT[int, WindowSize[2 * MIN_TD], WindowSize[0 * MIN_TD]] = None,
    ) -> TSW[int, WindowSize[2 * MIN_TD], WindowSize[0 * MIN_TD]]:
        if operation.value == "replace":
            _output.replace_samples([7, 7])
        elif operation.value == "observe expiry":
            # The expiry source runs before this owner at their shared time.
            assert not _output.expire()
        else:
            assert not _output.expire()
            assert _output.can_apply_result(9)
            _output.value = 9
            assert not _output.can_apply_result(10)
        change = _output.window_delta
        changes.append((
            tuple(change["added"]),
            tuple((s["time"], s["value"]) for s in change["removed"]),
            tuple((s["time"], s["value"]) for s in change.get("replacement", ())),
        ))

    operations = ["replace", None, None, "observe expiry", "append", None, None, "append"]
    assert eval_node(publish, operations) == [7, None, None, None, 9, None, None, 9, None, None, None]
    assert changes == [
        ((), (), ((MIN_ST, 7), (MIN_ST, 7))),
        ((), ((MIN_ST, 7), (MIN_ST, 7)), ()),
        ((9,), (), ()),
        ((9,), ((MIN_ST + 4 * MIN_TD, 9),), ()),
    ]


def test_sampled_window_reports_held_history_with_original_times():
    from hgraph import if_then_else

    observations = []

    @compute_node
    def observe(window: TSW[int, WindowSize[2], WindowSize[1]]) -> TS[int]:
        observations.append((window.delta_value, window.window_delta, window.output.window_delta))
        return len(window)

    @graph
    def app(select: TS[bool], left: TS[int], right: TS[int]) -> TS[int]:
        return observe(if_then_else(select, to_window(left, 2, 1), to_window(right, 2, 1)))

    # The inactive right branch receives two samples. Switching to it publishes
    # the held window at a time when neither branch receives another value.
    assert eval_node(app, [True, None, False], [3, None, None], [7, 8, None]) == [1, None, 2]
    sampled_value, sampled_input, sampled_output = observations[-1]
    assert tuple(sampled_value) == (7, 8)
    for change in (sampled_input, sampled_output):
        assert list(change["added"]) == []
        assert change["replacement"] == [
            {"time": MIN_ST, "value": 7},
            {"time": MIN_ST + MIN_TD, "value": 8},
        ]


class _DurationWindowRow(TimeSeriesSchema):
    samples: TSL[TSW[int, WindowSize[MIN_TD], WindowSize[0 * MIN_TD]], Size[1]]


def test_nested_public_window_delta_keeps_the_position_on_departure_only_ticks():
    observed = []

    @compute_node
    def publish(operation: TS[str], _output: TSB_OUT[_DurationWindowRow] = None) -> TSB[_DurationWindowRow]:
        window = _output.samples[0]
        if operation.value == "replace":
            window.replace_samples([3, 5])
        else:
            assert not window.expire()  # The root has already published this departure.
        observed.append((_output.delta_value, window.delta_value))

    operations = ["replace", None, "expire"]
    replacement, departure = {"samples": {0: 5}}, {"samples": {0: None}}
    assert eval_node(publish, operations) == [replacement, None, departure]
    assert observed == [(replacement, 5), (departure, None)]
    assert eval_node(publish, operations, __elide__=True) == [replacement, departure]


class _NestedWindowRow(TimeSeriesSchema):
    prices: TSL[TSW[frozendict[str, int], WindowSize[1], WindowSize[1]], Size[1]]


def test_nested_window_recording_and_public_arrival_with_map_samples():
    series = TSD[str, TSB[_NestedWindowRow]]
    first = {"added": 3}
    second = {"removed": 5}
    ticks = [{"order": {"prices": {0: value}}} for value in (first, second)]

    wiring = _hgraph.Wiring()
    source = wiring.wire("replay", ("updates",), {}, output_type=series.handle)
    wiring.wire("record", (source, "changes"), {})
    wiring.set_replay("updates", ticks, series.handle)
    changes = [row["modified"]["order"]["prices"]["modified"][0]
               for row in wiring.run().recorded("changes")]
    assert [list(change["added"]) for change in changes] == [[first], [second]]
    assert changes[0]["removed"] == []
    assert changes[1]["removed"] == [{"value": first, "time": MIN_ST}]

    @graph
    def as_output(rows: TSD[str, TSB[_NestedWindowRow]]) -> TSD[str, TSB[_NestedWindowRow]]:
        return rows

    assert eval_node(as_output, ticks) == ticks

    observations = []

    @compute_node
    def observe(rows: TSD[str, TSB[_NestedWindowRow]]) -> TS[bool]:
        window = rows["order"].prices[0]
        observations.append((rows.delta_value, window.delta_value, window.output.delta_value))
        return True

    assert eval_node(observe, ticks) == [True, True]
    assert observations == [(ticks[0], first, first), (ticks[1], second, second)]


def test_authored_window_removals_use_the_requested_run_start():
    first = MIN_ST + 10 * MIN_TD
    removed = []

    @compute_node
    def observe(w: TSW[int, WindowSize[2], WindowSize[1]]) -> TS[int]:
        removed.extend((s["time"], s["value"]) for s in w.window_delta["removed"])
        return len(w)

    assert eval_node(observe, [1, 2, 3], __start_time__=first) == [1, 2, 2]
    assert removed == [(first, 1)]


def test_replay_legacy_scalar_window_recording_keeps_its_quiet_interval():
    wiring = _hgraph.Wiring()
    window = TSW[int, WindowSize[2 * MIN_TD], WindowSize[0 * MIN_TD]]
    replay = wiring.wire("replay", ("legacy",), {}, output_type=window.handle)
    wiring.wire("record", (replay, "changes"), {})
    # Scalar records have no removal entries. At the next recorded arrival
    # the historical window prunes its old values in the same evaluation.
    wiring.set_replay("legacy", [7, 7, None, None, 9])
    changes = wiring.run().recorded("changes")
    assert [None if tick is None else tuple(tick["added"]) for tick in changes] == [
        (7,), (7,), None, None, (9,),
    ]
    assert [(sample["time"], sample["value"]) for sample in changes[-1]["removed"]] == [
        (MIN_ST, 7), (MIN_ST + MIN_TD, 7),
    ]


def test_runtime_stub_declares_the_supported_time_series_contract():
    source = Path(_hgraph.__file__).with_name("_hgraph.pyi").read_text(
        encoding="utf-8"
    )

    def class_declaration(name):
        match = re.search(
            rf"^class {name}:.*?(?=^class |\Z)",
            source,
            flags=re.MULTILINE | re.DOTALL,
        )
        assert match is not None, name
        return match.group(0)

    input_declaration = class_declaration("TimeSeries")
    output_declaration = class_declaration("OutputView")
    read_only_output_declaration = class_declaration("TimeSeriesOutput")
    reference_declaration = class_declaration("TimeSeriesRef")
    for view in (input_declaration, output_declaration, read_only_output_declaration):
        assert "def invalidated(self) -> bool:" in view
        assert "def window_delta(self) -> dict[str, object] | None:" in view
    for name in sorted(BASE_INPUT_API | ITERABLE_API | TSD_API | TSS_API | TSW_API):
        assert f"def {name}(" in input_declaration, name
    for name in sorted(
        BASE_OUTPUT_API
        | ITERABLE_API
        | TSD_API
        | TSS_API
        | TSW_API
        | {"get_or_create", "pop", "add", "remove"}
    ):
        assert f"def {name}(" in output_declaration, name
    for name in sorted(REFERENCE_TOKEN_API):
        assert f"def {name}(" in reference_declaration, name
    for name in sorted(READ_ONLY_OUTPUT_API):
        assert f"def {name}(" in read_only_output_declaration, name
    for name in sorted(
        ENDPOINT_MUTATION_API
        | {"add", "can_apply_result", "clear", "get_or_create", "invalidate", "pop", "remove"}
    ):
        assert f"def {name}(" not in read_only_output_declaration, name
    assert "def output(" not in reference_declaration

    assert "def size(self) -> int | datetime.timedelta:" in source
    assert "def min_size(self) -> int | datetime.timedelta:" in source
    assert "def value_times(self) -> numpy.ndarray:" in source
    assert "def get(self, key: object) -> TimeSeries | None:" in source
    assert "def get(self, key: object) -> OutputView | None:" in source
    assert "def get_or_create(self, key: object) -> OutputView:" in source
    assert "def pop(self, key: object) -> OutputView | None:" in source
    assert "def add(self, value: object) -> bool:" in source
    assert "def remove(self, value: object) -> bool:" in source
    assert "def key_from_value(self, value: TimeSeries) -> object | None:" in source
    assert "def key_from_value(self, value: OutputView) -> object | None:" in source
    assert "def parent_input(self) -> TimeSeries | None:" in source
    assert "def output(self) -> TimeSeriesOutput | None:" in input_declaration
    assert "def items(self) -> tuple[TimeSeriesRef, ...]:" in reference_declaration
    assert "def get(self, key: object) -> TimeSeriesOutput | None:" in source
    assert (
        "def key_from_value(self, value: TimeSeriesOutput) -> object | None:"
        in source
    )
    assert "def __setitem__(self, key: object, value: object) -> None:" in source


def test_native_time_series_types_declare_only_the_supported_surface():
    assert _declared_public_api(_hgraph.TimeSeries) == (
        BASE_INPUT_API | ITERABLE_API | TSD_API | TSS_API | TSW_API | {"as_schema", "size_modified"}
    )
    assert _declared_public_api(_hgraph.TimeSeriesOutput) == (
        READ_ONLY_OUTPUT_API | {"as_schema", "size_modified"}
    )
    assert _declared_public_api(_hgraph.TimeSeriesRef) == REFERENCE_TOKEN_API


def test_was_added_and_was_removed_answer_as_the_delta_does():
    from hgraph import if_then_else

    # hgraph#2332: the answer comes from one lookup, so pin it to membership of
    # the delta for inputs, outputs, key sets, a changed source and items that
    # are not of the element type.
    items = (1, 2, 3, 4, 9, 1.0, 1.5, True, "1", (1,))

    def agrees(view, delta_added, delta_removed):
        for item in items:
            assert view.was_added(item) == (item in delta_added), item
            assert view.was_removed(item) == (item in delta_removed), item

    @compute_node
    def check_set(ts: TSS[int], _output: TSS_OUT[int] = None) -> TSS[int]:
        agrees(ts, ts.added(), ts.removed())
        for item in ts.added():
            _output.add(item)
        for item in ts.removed():
            _output.remove(item)
        agrees(_output, _output.added(), _output.removed())

    @compute_node
    def check_keys(ts: TSD[int, TS[int]]) -> TS[bool]:
        agrees(ts.key_set, ts.key_set.added(), ts.key_set.removed())
        return True

    @compute_node(active=("tick",), valid=("tick",))
    def check_idle(ts: TSS[int], tick: TS[int]) -> TS[bool]:
        agrees(ts, ts.added(), ts.removed())
        return ts.was_added(1)

    @graph
    def check_selected(first: TS[bool], a: TSS[int], b: TSS[int]) -> TSS[int]:
        return check_set(if_then_else(first, a, b))

    @graph
    def check_selected_keys(first: TS[bool], a: TSD[int, TS[int]], b: TSD[int, TS[int]]) -> TS[bool]:
        return check_keys(if_then_else(first, a, b))

    eval_node(check_set, [{1, 2}, {3, Removed(1)}, {1, Removed(2)}])
    eval_node(check_keys, [{1: 1, 2: 2}, {3: 3, 1: REMOVE}, {2: 5}])
    eval_node(check_selected, [True, False], [{1, 2}, None], [{2, 3}, None])
    eval_node(check_selected, [True, False], [{1, 2}, {4, Removed(1)}], [{2, 3}, {9}])
    eval_node(check_selected_keys, [True, False], [{1: 1, 2: 2}, {1: REMOVE}], [{2: 5, 3: 3}, None])
    assert eval_node(check_idle, [{1}, None], [1, 2]) == [True, False]

    # Below a dictionary that moved, a member only the old source had is removed
    # (hgraph#2462).
    removed = []

    @compute_node
    def check_nested(ts: TSD[str, TSS[int]], keys: TSD[str, TSD[int, TS[int]]]) -> TS[bool]:
        for view in (ts["x"], keys["x"].key_set):
            agrees(view, view.added(), view.removed())
            removed.append([item for item in (1, 2, 3) if view.was_removed(item)])
        return True

    @graph
    def check_selected_nested(
        first: TS[bool], a: TSD[str, TSS[int]], b: TSD[str, TSS[int]],
        c: TSD[str, TSD[int, TS[int]]], d: TSD[str, TSD[int, TS[int]]],
    ) -> TS[bool]:
        return check_nested(if_then_else(first, a, b), if_then_else(first, c, d))

    eval_node(
        check_selected_nested, [True, False],
        [{"x": {1, 2}}, None], [{"x": {2, 3}}, None],
        [{"x": {1: 1, 2: 2}}, None], [{"x": {2: 5, 3: 3}}, None],
    )
    assert removed == [[], [], [1], [1]]


class CountedKey:
    hashed = 0

    def __init__(self, name):
        self.name = name

    def __eq__(self, other):
        return isinstance(other, CountedKey) and self.name == other.name

    def __hash__(self):
        CountedKey.hashed += 1
        return hash(self.name)


def test_was_added_and_was_removed_do_not_read_the_rest_of_the_delta():
    # hgraph#2332: each call built the whole delta as a frozenset, so a loop
    # over n added items did n * n conversions.
    size = 200
    keys = [CountedKey(f"k{index}") for index in range(size)]
    costs = []

    def cost(call):
        before = CountedKey.hashed
        assert call(keys[0])
        costs.append(CountedKey.hashed - before)

    @compute_node
    def probe(ts: TSS[CountedKey], d: TSD[CountedKey, TS[int]], _output: TSS_OUT[CountedKey] = None) -> TSS[CountedKey]:
        if ts.added():
            for key in keys:
                _output.add(key)
            for view in (ts, _output, d.key_set):
                cost(view.was_added)
        else:
            for key in keys:
                _output.remove(key)
            for view in (ts, _output, d.key_set):
                cost(view.was_removed)

    eval_node(
        probe,
        [set(keys), {Removed(key) for key in keys}],
        [dict.fromkeys(keys, 1), dict.fromkeys(keys, REMOVE)],
    )
    assert len(costs) == 6
    assert max(costs) < size // 10, costs
