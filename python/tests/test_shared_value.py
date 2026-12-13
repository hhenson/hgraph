from dataclasses import dataclass

import _hgraph
import hgraph as hg
import pytest

from hgraph import CompoundScalar, Shared, TS
from hgraph._types import _time_series_full_value_type, _value_type


@dataclass(frozen=True)
class SharedQuote(CompoundScalar):
    instrument: str
    price: float


@dataclass(frozen=True)
class SharedTag(CompoundScalar):
    pass


def test_shared_value_type_is_transparent_to_python_conversion_and_json():
    target = _value_type(SharedQuote)
    shared = _hgraph.shared_vt(target)

    assert shared.is_shared
    assert shared.name == f"Shared[{target.name}]"
    assert _hgraph.vt_element(shared) == target
    assert shared.fields == target.fields

    value = SharedQuote(instrument="EURUSD", price=1.25)
    encoded = _hgraph.value_to_json(shared, value)
    assert encoded == '{"instrument": "EURUSD", "price": 1.25}'
    assert _hgraph.value_from_json(shared, encoded) == value


def test_shared_time_series_annotation_retains_storage_and_exposes_concrete_python_type():
    shared_ts = TS[Shared[SharedQuote]]

    assert "Shared" in hg.__all__
    assert _hgraph.ts_value_vt(shared_ts.handle).is_shared
    assert _hgraph.vt_element(_hgraph.ts_value_vt(shared_ts.handle)) == _value_type(SharedQuote)
    assert _time_series_full_value_type(shared_ts) is SharedQuote


def test_shared_value_type_supports_empty_bundle_payloads():
    target = _value_type(SharedTag)
    shared = _hgraph.shared_vt(target)

    target_encoded = _hgraph.value_to_json(target, SharedTag())
    encoded = _hgraph.value_to_json(shared, SharedTag())
    assert encoded == target_encoded
    assert _hgraph.value_from_json(shared, encoded) == SharedTag()


def test_shared_value_type_rejects_non_bundle_targets():
    int_type = _hgraph.value_type("int")
    with pytest.raises(ValueError, match="direct Bundle"):
        _hgraph.shared_vt(int_type)


def test_shared_tss_element_storage_category_transparency_both_directions():
    q1 = SharedQuote(instrument="EURUSD", price=1.25)
    q2 = SharedQuote(instrument="GBPUSD", price=1.35)

    @hg.compute_node
    def emit_shared_set(step: TS[int]) -> hg.TSS[Shared[SharedQuote]]:
        if step.value == 1:
            return hg.set_delta(added={q1, q2}, removed=set(), tp=SharedQuote)
        return hg.set_delta(added=set(), removed={q1}, tp=SharedQuote)

    @hg.compute_node
    def emit_plain_set(step: TS[int]) -> hg.TSS[SharedQuote]:
        if step.value == 1:
            return hg.set_delta(added={q1, q2}, removed=set(), tp=SharedQuote)
        return hg.set_delta(added=set(), removed={q1}, tp=SharedQuote)

    @hg.compute_node
    def read_plain_set(s: hg.TSS[SharedQuote]) -> TS[tuple[frozenset[SharedQuote], frozenset[SharedQuote], frozenset[SharedQuote]]]:
        assert (q2 in s) is True
        return (frozenset(s.value), frozenset(s.delta_value.added), frozenset(s.delta_value.removed))

    @hg.compute_node
    def read_shared_set(s: hg.TSS[Shared[SharedQuote]]) -> TS[tuple[frozenset[SharedQuote], frozenset[SharedQuote], frozenset[SharedQuote]]]:
        assert (q2 in s) is True
        return (frozenset(s.value), frozenset(s.delta_value.added), frozenset(s.delta_value.removed))

    @hg.graph
    def shared_to_plain(step: TS[int]) -> TS[tuple[frozenset[SharedQuote], frozenset[SharedQuote], frozenset[SharedQuote]]]:
        return read_plain_set(emit_shared_set(step))

    @hg.graph
    def plain_to_shared(step: TS[int]) -> TS[tuple[frozenset[SharedQuote], frozenset[SharedQuote], frozenset[SharedQuote]]]:
        return read_shared_set(emit_plain_set(step))

    expected = [
        (frozenset({q1, q2}), frozenset({q1, q2}), frozenset()),
        (frozenset({q2}), frozenset(), frozenset({q1})),
    ]
    assert hg.eval_node(shared_to_plain, [1, 2]) == expected
    assert hg.eval_node(plain_to_shared, [1, 2]) == expected


def test_shared_tsd_key_storage_category_transparency_both_directions():
    q1 = SharedQuote(instrument="EURUSD", price=1.25)
    q2 = SharedQuote(instrument="GBPUSD", price=1.35)

    @hg.compute_node
    def emit_shared_dict(step: TS[int]) -> hg.TSD[Shared[SharedQuote], TS[int]]:
        if step.value == 1:
            return {q1: 10, q2: 20}
        return {q1: hg.REMOVE, q2: 25}

    @hg.compute_node
    def emit_plain_dict(step: TS[int]) -> hg.TSD[SharedQuote, TS[int]]:
        if step.value == 1:
            return {q1: 10, q2: 20}
        return {q1: hg.REMOVE, q2: 25}

    @hg.compute_node
    def read_plain_dict(d: hg.TSD[SharedQuote, TS[int]]) -> TS[str]:
        assert q2 in d
        val = {k.instrument: v for k, v in d.value.items()}
        delta = {k.instrument: ("REM" if v is hg.REMOVE else v) for k, v in d.delta_value.items()}
        ks_val = sorted(k.instrument for k in d.key_set.value)
        ks_add = sorted(k.instrument for k in d.key_set.delta_value.added)
        ks_rem = sorted(k.instrument for k in d.key_set.delta_value.removed)
        return f"v={sorted(val.items())} d={sorted(delta.items())} ks={ks_val} a={ks_add} r={ks_rem}"

    @hg.compute_node
    def read_shared_dict(d: hg.TSD[Shared[SharedQuote], TS[int]]) -> TS[str]:
        assert q2 in d
        val = {k.instrument: v for k, v in d.value.items()}
        delta = {k.instrument: ("REM" if v is hg.REMOVE else v) for k, v in d.delta_value.items()}
        ks_val = sorted(k.instrument for k in d.key_set.value)
        ks_add = sorted(k.instrument for k in d.key_set.delta_value.added)
        ks_rem = sorted(k.instrument for k in d.key_set.delta_value.removed)
        return f"v={sorted(val.items())} d={sorted(delta.items())} ks={ks_val} a={ks_add} r={ks_rem}"

    @hg.graph
    def shared_to_plain(step: TS[int]) -> TS[str]:
        return read_plain_dict(emit_shared_dict(step))

    @hg.graph
    def plain_to_shared(step: TS[int]) -> TS[str]:
        return read_shared_dict(emit_plain_dict(step))

    expected = [
        "v=[('EURUSD', 10), ('GBPUSD', 20)] d=[('EURUSD', 10), ('GBPUSD', 20)] ks=['EURUSD', 'GBPUSD'] a=['EURUSD', 'GBPUSD'] r=[]",
        "v=[('GBPUSD', 25)] d=[('EURUSD', 'REM'), ('GBPUSD', 25)] ks=['GBPUSD'] a=[] r=['EURUSD']",
    ]
    assert hg.eval_node(shared_to_plain, [1, 2]) == expected
    assert hg.eval_node(plain_to_shared, [1, 2]) == expected


def test_shared_reference_dictionary_exports_live_and_sampled_child_values():
    key = SharedQuote("key", 0.0)
    left = SharedQuote("left", 1.25)
    right = SharedQuote("right", 2.5)

    @hg.compute_node
    def refs(
        choose_left: TS[bool], a: hg.REF[TS[Shared[SharedQuote]]], b: hg.REF[TS[Shared[SharedQuote]]]
    ) -> hg.TSD[Shared[SharedQuote], hg.REF[TS[Shared[SharedQuote]]]]:
        return {key: a.value if choose_left.value else b.value}

    @hg.compute_node
    def observe(items: hg.TSD[SharedQuote, TS[Shared[SharedQuote]]]) -> TS[str]:
        return f"{items.value[key].instrument}/{items.delta_value[key].instrument}"

    @hg.graph
    def app(choose_left: TS[bool], a: TS[Shared[SharedQuote]], b: TS[Shared[SharedQuote]]) -> TS[str]:
        return observe(refs(choose_left, a, b))

    assert hg.eval_node(app, [True, False], [left, None], [right, None]) == ["left/left", "right/right"]
