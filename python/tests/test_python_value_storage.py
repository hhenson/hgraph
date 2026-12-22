"""Output-local, consumer-selected Python value storage (issue #204).

Python-only edges retain the normalized Python value directly. Mixed
Python/native readership keeps canonical C++ storage with an inline Python
cache. Output values are immutable by graph contract (mutating one is UB), so
preserving object identity is within contract and matches upstream hgraph's
reference-passing behaviour.
"""

import hgraph as hg
import pytest
from hgraph import CompoundScalar, TS, compute_node, graph
from hgraph.test import eval_node

_produced_values: list[object] = []
_consumed_values: list[object] = []
_native_read_ids_a: list[int] = []
_native_read_ids_b: list[int] = []


@compute_node
def _produce_tuple(t: TS[int]) -> TS[tuple[int, ...]]:
    value = (t.value, t.value + 1, t.value + 2)
    _produced_values.append(value)
    return value


@compute_node
def _consume_tuple(v: TS[tuple[int, ...]]) -> TS[int]:
    _consumed_values.append(v.value)
    return v.value[0]


def test_py_to_py_chain_passes_the_original_object():
    _produced_values.clear()
    _consumed_values.clear()

    @graph
    def g(t: TS[int]) -> TS[int]:
        return _consume_tuple(_produce_tuple(t))

    assert eval_node(g, [1, 5, 9]) == [1, 5, 9]
    # Every consumed object IS the produced object of the same cycle.
    assert all(
        produced is consumed
        for produced, consumed in zip(_produced_values, _consumed_values)
    )


def test_mixed_native_and_python_readers_share_the_cached_python_object():
    _produced_values.clear()
    _consumed_values.clear()

    @graph
    def g(t: TS[int]) -> TS[int]:
        value = _produce_tuple(t)
        hg.null_sink(hg.len_(value))  # A native reader forces canonical storage plus a cache.
        return _consume_tuple(value)

    assert eval_node(g, [1, 5, 9]) == [1, 5, 9]
    assert all(
        produced is consumed
        for produced, consumed in zip(_produced_values, _consumed_values)
    )


class _PythonOwnedRecord(CompoundScalar):
    value: int
    label: str


@compute_node
def _produce_python_owned_record(t: TS[int]) -> TS[_PythonOwnedRecord]:
    value = _PythonOwnedRecord(value=t.value, label=f"value-{t.value}")
    _produced_values.append(value)
    return value


@compute_node
def _consume_python_owned_record(value: TS[_PythonOwnedRecord]) -> TS[int]:
    _consumed_values.append(value.value)
    return value.value.value


def test_python_owned_bundle_uses_python_only_storage_for_python_only_edge():
    _produced_values.clear()
    _consumed_values.clear()

    @graph
    def g(t: TS[int]) -> TS[int]:
        return _consume_python_owned_record(_produce_python_owned_record(t))

    assert eval_node(g, [1, 5, 9]) == [1, 5, 9]
    assert all(
        produced is consumed
        for produced, consumed in zip(_produced_values, _consumed_values)
    )


def test_python_owned_bundle_mixed_storage_preserves_python_identity():
    _produced_values.clear()
    _consumed_values.clear()

    @graph
    def g(t: TS[int]) -> TS[int]:
        value = _produce_python_owned_record(t)
        hg.null_sink(value.label)
        return _consume_python_owned_record(value)

    assert eval_node(g, [1, 5, 9]) == [1, 5, 9]
    assert all(
        produced is consumed
        for produced, consumed in zip(_produced_values, _consumed_values)
    )


def test_python_owned_bundle_python_only_storage_normalizes_mapping_input():
    @compute_node
    def produce_mapping(t: TS[int]) -> TS[_PythonOwnedRecord]:
        return {"value": t.value, "label": f"value-{t.value}"}

    @compute_node
    def consume_record(value: TS[_PythonOwnedRecord]) -> TS[bool]:
        return type(value.value) is _PythonOwnedRecord

    @graph
    def g(t: TS[int]) -> TS[bool]:
        return consume_record(produce_mapping(t))

    assert eval_node(g, [1, 2]) == [True, True]


def test_native_output_conversion_is_cached_between_python_readers():
    _native_read_ids_a.clear()
    _native_read_ids_b.clear()

    @compute_node
    def read_a(value: TS[tuple[int, ...]]) -> TS[int]:
        _native_read_ids_a.append(id(value.value))
        return value.value[0]

    @compute_node
    def read_b(value: TS[tuple[int, ...]]) -> TS[int]:
        _native_read_ids_b.append(id(value.value))
        return value.value[0]

    @graph
    def g(value: TS[tuple[int, ...]]) -> TS[int]:
        hg.null_sink(read_a(value))
        return read_b(value)

    assert eval_node(g, [(1, 2), (3, 4)]) == [1, 3]
    assert _native_read_ids_a == _native_read_ids_b


def test_native_variadic_tuple_exposes_native_python_elements():
    @compute_node
    def has_native_elements(value: TS[tuple[int, ...]]) -> TS[bool]:
        return type(value.value) is tuple and all(
            type(element) is int for element in value.value
        )

    @graph
    def g(value: TS[tuple[int, ...]]) -> TS[bool]:
        return has_native_elements(value)

    assert eval_node(g, [(1, 2), (3, 4)]) == [True, True]


def test_python_only_storage_normalizes_the_declared_read_shape():
    @compute_node
    def produce_list(t: TS[int]) -> TS[tuple[int, ...]]:
        return [t.value, t.value + 1]

    @compute_node
    def sees_tuple(value: TS[tuple[int, ...]]) -> TS[bool]:
        return type(value.value) is tuple

    @graph
    def g(t: TS[int]) -> TS[bool]:
        return sees_tuple(produce_list(t))

    assert eval_node(g, [1, 2]) == [True, True]


def test_python_only_storage_preserves_nested_integer_range_validation():
    @compute_node
    def produce_large_integer(_: TS[int]) -> TS[tuple[int, ...]]:
        return (1 << 80,)

    @compute_node
    def consume(value: TS[tuple[int, ...]]) -> TS[int]:
        return value.value[0]

    @graph
    def g(t: TS[int]) -> TS[int]:
        return consume(produce_large_integer(t))

    # Node evaluation translates boundary conversion failures to the runtime's
    # diagnostic wrapper; the important parity contract is rejection rather
    # than retaining a value that canonical Int storage cannot represent.
    with pytest.raises(RuntimeError):
        eval_node(g, [1])


def test_cheap_scalar_conversion_remains_current_without_a_cache():
    # The factory declines caching for cheap scalars. Each cycle must still
    # observe the current canonical value.
    @compute_node
    def double(t: TS[int]) -> TS[int]:
        return t.value * 2

    @compute_node
    def add_one(t: TS[int]) -> TS[int]:
        return t.value + 1

    @graph
    def g(t: TS[int]) -> TS[int]:
        return add_one(double(t))

    assert eval_node(g, [1, 2, 3, 4]) == [3, 5, 7, 9]


def test_set_results_stay_on_the_converted_path():
    # Sets are excluded from retained-Python storage: the converted read path
    # returns a frozenset (hgraph parity), never the raw mutable set.
    @compute_node
    def produce_set(t: TS[int]) -> TS[frozenset[int]]:
        return {t.value, t.value + 1}

    @compute_node
    def consume_set(v: TS[frozenset[int]]) -> TS[bool]:
        return type(v.value) is frozenset

    @graph
    def g(t: TS[int]) -> TS[bool]:
        return consume_set(produce_set(t))

    assert eval_node(g, [1, 2]) == [True, True]


def test_switch_teardown_destroys_nested_python_only_storage():
    # Each branch contains a Python-only edge. Branch replacement destroys that
    # output-owned holder with the nested node storage; reused child slots must
    # never serve the previous branch's tuple.
    @compute_node
    def branch_a_value(t: TS[int]) -> TS[tuple[int, ...]]:
        return (t.value + 100,)

    @compute_node
    def branch_b_value(t: TS[int]) -> TS[tuple[int, ...]]:
        return (t.value + 200,)

    @compute_node
    def read(v: TS[tuple[int, ...]]) -> TS[int]:
        return v.value[0]

    @graph
    def branch_a(_: TS[str], ts: TS[int]) -> TS[int]:
        return read(branch_a_value(ts))

    @graph
    def branch_b(_: TS[str], ts: TS[int]) -> TS[int]:
        return read(branch_b_value(ts))

    @graph
    def g(sel: TS[str], t: TS[int]) -> TS[int]:
        return hg.switch_(
            sel,
            {
                "a": lambda key, ts: branch_a(key, ts),
                "b": lambda key, ts: branch_b(key, ts),
            },
            t,
        )

    assert eval_node(g, ["a", None, "b", None, "a"], [1, 2, 3, 4, 5]) == [
        101,
        102,
        203,
        204,
        105,
    ]


class _ChangingSequence:
    """An accepted tuple source whose every field read gives a new answer."""

    def __init__(self, size: int):
        self.reads = [0] * size

    def __len__(self):
        return len(self.reads)

    def __getitem__(self, index):
        if index >= len(self.reads):
            raise IndexError(index)
        self.reads[index] += 1
        return index * 100 + self.reads[index]


class _ChangingTuple(tuple):
    """A tuple subclass, so that reading it can run user code."""

    reads: list

    def __getitem__(self, index):
        self.reads[index] += 1
        return index * 100 + self.reads[index]

    def __iter__(self):
        return iter([self[index] for index in range(len(self))])


def _changing_tuple():
    value = _ChangingTuple((0, 0))
    value.reads = [0, 0]
    return value


class _ChangingList(list):
    """A list subclass, so that iterating it can run user code."""

    def __init__(self):
        super().__init__((0, 0))
        self.reads = [0, 0]

    def __iter__(self):
        for index in range(len(self)):
            self.reads[index] += 1
            yield index * 100 + self.reads[index]


@pytest.mark.parametrize(
    "tp, make_source",
    [
        (tuple[int, int], lambda: _ChangingSequence(2)),
        (tuple[int, int], _changing_tuple),
        (tuple[int, ...], _changing_tuple),
        (tuple[int, ...], _ChangingList),
    ],
    ids=["fixed-sequence", "fixed-subclass", "variadic-tuple", "variadic-list"],
)
def test_mixed_readers_agree_and_each_field_is_read_once(tp, make_source):
    sources = []
    python_seen = []

    @compute_node
    def produce(t: TS[int]) -> TS[tp]:
        sources.append(make_source())
        return sources[-1]

    @compute_node
    def read_python(value: TS[tp]) -> TS[bool]:
        python_seen.append(value.value)
        return True

    @graph
    def g(t: TS[int]) -> TS[int]:
        value = produce(t)
        hg.null_sink(read_python(value))
        return value[0] * 1000 + value[1]  # Native readers.

    assert eval_node(g, [1]) == [1 * 1000 + 101]
    assert python_seen == [(1, 101)]
    assert type(python_seen[0]) is tuple
    assert sources[0].reads == [1, 1]


def test_mixed_readers_agree_on_a_changing_sequence_inside_a_tuple():
    inner = _ChangingSequence(2)
    python_seen = []

    @compute_node
    def produce(t: TS[int]) -> TS[tuple[tuple[int, int], int]]:
        return (inner, t.value)

    @compute_node
    def read_python(value: TS[tuple[tuple[int, int], int]]) -> TS[bool]:
        python_seen.append(value.value)
        return True

    @graph
    def g(t: TS[int]) -> TS[int]:
        value = produce(t)
        hg.null_sink(read_python(value))
        return value[0][0] * 1000 + value[0][1]

    assert eval_node(g, [7]) == [1 * 1000 + 101]
    assert python_seen == [((1, 101), 7)]
    assert inner.reads == [1, 1]


def test_mixed_storage_drops_the_cached_object_for_a_source_it_cannot_keep():
    # A tick that keeps its source by identity is followed by one that cannot:
    # the Python reader must see the new value in its declared read shape.
    sources = [(1, 2), [3, 4], (5, 6)]
    python_seen = []

    @compute_node
    def produce(t: TS[int]) -> TS[tuple[int, ...]]:
        return sources[t.value]

    @compute_node
    def read_python(value: TS[tuple[int, ...]]) -> TS[bool]:
        python_seen.append(value.value)
        return True

    @graph
    def g(t: TS[int]) -> TS[int]:
        value = produce(t)
        hg.null_sink(read_python(value))
        return value[0]

    assert eval_node(g, [0, 1, 2]) == [1, 3, 5]
    assert python_seen == [(1, 2), (3, 4), (5, 6)]
    assert python_seen[0] is sources[0] and python_seen[2] is sources[2]


@pytest.mark.parametrize(("tp", "value", "doubled"), [
    (TS[str], "1", "11"),
    (TS[tuple[int, ...]], (1,), (1, 1)),
])
def test_a_native_reader_through_a_delayed_binding_gets_native_storage(tp, value, doubled):
    """hgraph#2342: the Python reader alone must not select Python-only storage."""
    @compute_node
    def produce(t: TS[int]) -> tp:
        return value

    @hg.sink_node
    def read_python(v: tp):
        pass

    @graph
    def g(t: TS[int]) -> tp:
        source = produce(t)
        read_python(source)
        delayed = hg.delayed_binding(tp)
        out = delayed() + delayed()
        delayed(source)
        return out

    assert eval_node(g, [1]) == [doubled]
