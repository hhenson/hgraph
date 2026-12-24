import inspect
import os
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from typing import TypeVar

import hgraph as hg
import pytest
import hgraph._wiring._core as wiring_core
import hgraph._wiring._graph as wiring_graph
import hgraph._wiring._node as wiring_node
import hgraph._wiring._resolution as wiring_resolution
import hgraph._types as hgraph_types


def test_operator_overload_cardinality_is_preserved_and_rendered(monkeypatch):
    raw = [(
        [("values", True, "TS[int]", False, None)],
        True,
        0,
        (2, None),
        True,
        (1, 4),
        "TS[str]",
        True,
        "TS[int]",
    )]
    monkeypatch.setattr(
        wiring_core._hgraph, "operator_overload_signatures", lambda _: raw
    )

    signatures = wiring_core._operator_overload_signatures("bounded")
    assert signatures[0]["positional_pack_cardinality"] == (2, None)
    assert signatures[0]["keyword_pack_cardinality"] == (1, 4)
    assert (
        "bounded(*values: TS[int]{2:*}, **kwargs: TS[str]{1:4}) -> TS[int]"
        in wiring_core._operator_documentation("bounded", signatures)
    )


def test_fast_partial_binding_matches_inspect_for_ordinary_signatures():
    def fn(first=1, second=2, *, option=3):
        pass

    signature = inspect.signature(fn)
    plan = wiring_node._partial_binding_plan(signature)

    for args, kwargs in (
        ((), {}),
        ((10,), {}),
        ((10, 20), {"option": 30}),
        ((), {"second": 20}),
    ):
        expected = signature.bind_partial(*args, **kwargs)
        actual = wiring_node._bind_partial(signature, plan, args, kwargs)
        assert actual.arguments == expected.arguments
        assert actual.args == expected.args
        assert actual.kwargs == expected.kwargs


def test_fast_partial_binding_preserves_inspect_errors():
    def fn(first, *, option=None):
        pass

    signature = inspect.signature(fn)
    plan = wiring_node._partial_binding_plan(signature)

    with pytest.raises(TypeError, match="multiple values for argument 'first'"):
        wiring_node._bind_partial(signature, plan, (1,), {"first": 2})
    with pytest.raises(TypeError, match="unexpected keyword argument 'unknown'"):
        wiring_node._bind_partial(signature, plan, (), {"unknown": 2})
    with pytest.raises(TypeError, match="too many positional arguments"):
        wiring_node._bind_partial(signature, plan, (1, 2), {})


def test_variadic_partial_binding_uses_inspect():
    def fn(first, *args, **kwargs):
        pass

    signature = inspect.signature(fn)
    assert wiring_node._partial_binding_plan(signature) is None
    actual = wiring_node._bind_partial(
        signature, None, (1, 2), {"option": 3})
    assert actual.arguments == {
        "first": 1, "args": (2,), "kwargs": {"option": 3}}


def test_fast_complete_binding_materializes_defaults_and_preserves_errors():
    def fn(first, second=2, *, option=3):
        pass

    signature = inspect.signature(fn)
    plan = wiring_node._partial_binding_plan(signature)
    actual = wiring_node._bind_with_defaults(
        signature, plan, (1,), {"option": 30})

    assert actual.arguments == {"first": 1, "second": 2, "option": 30}
    assert actual.args == (1, 2)
    assert actual.kwargs == {"option": 30}

    with pytest.raises(TypeError, match="missing a required argument: 'first'"):
        wiring_node._bind_with_defaults(signature, plan, (), {})


def test_decorated_callable_wrapping_reuses_evaluated_signature(monkeypatch):
    @hg.graph
    def increment(value: hg.TS[int]) -> hg.TS[int]:
        return value + 1

    def unexpected_signature(*args, **kwargs):
        raise AssertionError("decorated callable was introspected while wrapping")

    monkeypatch.setattr(wiring_graph.inspect, "signature", unexpected_signature)

    wired = wiring_graph._as_wired(increment)

    assert wired is not None
    assert wiring_graph._as_wired(increment) is wired


def test_graph_wrapper_accepts_an_already_evaluated_signature(monkeypatch):
    def increment(value: hg.TS[int]) -> hg.TS[int]:
        return value + 1

    signature = inspect.signature(increment, eval_str=True)

    def unexpected_signature(*args, **kwargs):
        raise AssertionError("callable signature was evaluated twice")

    monkeypatch.setattr(wiring_graph.inspect, "signature", unexpected_signature)

    assert wiring_graph._wrap_graph_fn(
        increment, signature=signature) is not None


def test_map_reuses_inferred_output_mode_between_overload_candidates():
    calls = 0

    def wire_increment(value):
        nonlocal calls
        calls += 1
        return value + 1

    increment = lambda value: wire_increment(value)

    @hg.graph
    def mapped(values: hg.TSD[str, hg.TS[int]]) -> hg.TSD[str, hg.TS[int]]:
        return hg.map_(increment, values)

    assert hg.eval_node(
        mapped,
        [{"one": 1}],
    ) == [{"one": 2}]
    assert calls == 1  # the selected map consumes its retained output probe


def test_switch_reuses_inferred_output_between_overload_candidates():
    calls = 0

    def wire_increment(value):
        nonlocal calls
        calls += 1
        return value + 1

    increment = lambda value: wire_increment(value)

    @hg.graph
    def selected(key: hg.TS[str], value: hg.TS[int]) -> hg.TS[int]:
        return hg.switch_(key, {"increment": increment}, value)

    assert hg.eval_node(selected, ["increment"], [1]) == [2]
    assert calls == 1  # the selected switch consumes its retained output probe


def _graph_that_reads_a_wiring_choice():
    """A graph whose body reads a choice of the caller, and that choice."""
    choice = {}

    @hg.graph
    def scaled(value: hg.TS[int]) -> hg.TS[int]:
        return value * choice["factor"]

    return scaled, choice


def _map_over_list(func):
    @hg.graph
    def mapped(values: hg.TSL[hg.TS[int], hg.Size[1]]) -> hg.TSL[hg.TS[int], hg.Size[1]]:
        return hg.map_(func, values)

    return mapped


def _map_over_dict(func):
    @hg.graph
    def mapped(values: hg.TSD[str, hg.TS[int]]) -> hg.TSD[str, hg.TS[int]]:
        return hg.map_(func, values)

    return mapped


@pytest.mark.parametrize("in_session", [False, True], ids=["alone", "session"])
def test_a_run_does_not_take_the_output_probe_of_an_earlier_run(in_session):
    from hgraph.notebook import session

    scaled, choice = _graph_that_reads_a_wiring_choice()
    with session() if in_session else nullcontext():
        choice["factor"] = 2
        assert hg.eval_node(_map_over_list(scaled), [{0: 1}]) == [{0: 2}]
        choice["factor"] = 3
        assert hg.eval_node(_map_over_dict(scaled), [{"a": 1}]) == [{"a": 3}]


@pytest.mark.parametrize("in_session", [False, True], ids=["alone", "session"])
def test_a_lowered_graph_does_not_take_the_probe_of_an_earlier_one(in_session):
    import pyarrow as pa
    from hgraph.notebook import session

    scaled, choice = _graph_that_reads_a_wiring_choice()

    @hg.graph
    def over_list(value: hg.TS[int]) -> hg.TS[int]:
        return hg.map_(scaled, hg.TSL.from_ts(value))[0]

    @hg.graph
    def over_dict(value: hg.TS[int]) -> hg.TS[int]:
        return hg.map_(scaled, hg.TSD.from_ts(only=value))["only"]

    frame = pa.table({"date": [hg.MIN_ST], "value": [1]})
    with session() if in_session else nullcontext():
        for factor, graph in ((2, over_list), (3, over_dict), (4, over_list), (5, over_dict)):
            choice["factor"] = factor
            assert hg.lower(graph)(frame)["value"].to_pylist() == [factor]


def _note_wiring_roots(file, place):
    root = wiring_core._top_level_wiring()
    with open(file, "a") as stream:
        stream.write(f"{place} {None if root is None else root.identity()}\n")


@hg.graph
def _nested_that_notes_its_root(value: hg.TS[int], file: str) -> hg.TS[int]:
    _note_wiring_roots(file, "nested")
    return value


@hg.graph
def _notes_its_root(value: hg.TS[int], file: str) -> None:
    with open(file, "a") as stream:
        stream.write(f"own {wiring_core._current_wiring().identity()}\n")
    _note_wiring_roots(file, "root")
    hg.null_sink(hg.map_(
        lambda value: _nested_that_notes_its_root(value, file),
        hg.TSD.from_ts(only=value)))


def _lower_a_graph(file):
    import pyarrow as pa

    hg.lower(_notes_its_root)(
        pa.table({"date": [hg.MIN_ST], "value": [1]}), file=file)


def _spawn_a_graph(file):
    @hg.graph
    def app():
        hg.spawn_(_notes_its_root, hg.const(1), file=file)

    hg.run_graph(app, end_time=hg.MIN_ST + hg.MIN_TD)


@hg.graph
def _notes_its_root_in_a_map(ndx: hg.TS[int], value: hg.TS[int], file: str) -> hg.TS[int]:
    _notes_its_root(value, file)
    return value


def _distribute_a_graph(file):
    """Over a list, each child is wired on the root of its worker."""
    @hg.graph
    def app(values: hg.TSL[hg.TS[int], hg.Size[2]]) -> hg.TSL[hg.TS[int], hg.Size[2]]:
        return hg.dmap_(_notes_its_root_in_a_map, values, file=file)

    assert hg.eval_node(app, [(1, 2)]) == [{0: 1, 1: 2}]


@pytest.mark.parametrize("in_session", [False, True], ids=["alone", "session"])
@pytest.mark.parametrize("run", [
    pytest.param(_lower_a_graph, id="lower"),
    pytest.param(_spawn_a_graph, id="spawn", marks=pytest.mark.integration),
    pytest.param(_distribute_a_graph, id="dmap", marks=pytest.mark.integration),
])
def test_the_native_root_of_a_graph_is_its_top_level_wiring(tmp_path, run, in_session):
    from hgraph.notebook import session

    file = tmp_path / "roots"
    with session() if in_session else nullcontext():
        run(str(file))

    lines = [line.split() for line in file.read_text().splitlines()]
    assert {place for place, _ in lines} == {"own", "root", "nested"}
    own = None
    for place, identity in lines:
        own = identity if place == "own" else own
        assert identity == own, lines


@hg.graph
def _notes_its_root_in_a_keyed_child(value: hg.TS[int], file: str) -> hg.TS[int]:
    _note_wiring_roots(file, "child")
    return value


@pytest.mark.parametrize("in_process", [
    True, pytest.param(False, marks=pytest.mark.integration)], ids=["in_process", "worker"])
def test_the_run_around_a_keyed_dmap_child_is_not_its_top_level_wiring(tmp_path, in_process):
    """C++ wires the child of a worker below a root that no Python graph runs on."""
    from hgraph.notebook import session

    file = tmp_path / "roots"

    @hg.graph
    def app(values: hg.TSD[str, hg.TS[int]]) -> hg.TSD[str, hg.TS[int]]:
        return hg.dmap_(_notes_its_root_in_a_keyed_child, values, file=str(file),
                        in_process=in_process)

    with session():
        assert hg.eval_node(app, [{"a": 1}]) == [{"a": 1}]
    assert set(file.read_text().splitlines()) == {"child None"}


def test_a_map_does_not_take_the_output_probe_of_an_earlier_map():
    scaled, choice = _graph_that_reads_a_wiring_choice()

    @hg.graph
    def app(
        listed: hg.TSL[hg.TS[int], hg.Size[1]], keyed: hg.TSD[str, hg.TS[int]],
    ) -> hg.TSD[str, hg.TS[int]]:
        choice["factor"] = 2
        hg.null_sink(hg.map_(scaled, listed))
        choice["factor"] = 3
        return hg.map_(scaled, keyed)

    assert hg.eval_node(app, [{0: 1}], [{"a": 1}]) == [{"a": 3}]


@pytest.mark.parametrize("inner", ["list", "dict", "mixed"])
def test_nested_maps_compose_a_graph_in_proportion_to_their_depth(inner):
    count = 0

    @hg.graph
    def leaf(value: hg.TS[int]) -> hg.TS[int]:
        nonlocal count
        count += 1
        return value + 1

    def over(func, use_list):
        @hg.graph
        def nested(value: hg.TS[int]) -> hg.TS[int]:
            if use_list:
                return hg.map_(func, hg.TSL.from_ts(value))[0]
            return hg.map_(func, hg.TSD.from_ts(only=value))["only"]

        return nested

    counts = []
    for depth in (2, 4, 8):
        graph, count = leaf, 0
        for level in range(depth):
            graph = over(graph, inner == "list" or (inner == "mixed" and level % 2))
        assert hg.eval_node(graph, [1]) == [2]
        counts.append(count)

    assert all(composed <= depth + 1 for composed, depth in zip(counts, (2, 4, 8))), counts


_compositions_file = None


@hg.graph
def _counted_leaf(value: hg.TS[int]):
    with open(_compositions_file, "a") as stream:
        stream.write("leaf\n")
    return value + 1


def _over(func, use_list):
    # Without an output annotation each map_ has to probe for the output.
    @hg.graph
    def nested(value: hg.TS[int]):
        if use_list:
            return hg.map_(func, hg.TSL.from_ts(value))[0]
        return hg.map_(func, hg.TSD.from_ts(only=value))["only"]

    return nested


def _chain_of_maps(use_list, depth=8):
    chain = [_counted_leaf]
    for _ in range(depth):
        chain.append(_over(chain[-1], use_list))
    return chain


# Made once: a function that is new in each composition has no probe to reuse.
_NESTED_MAPS = {use_list: _chain_of_maps(use_list) for use_list in (True, False)}


@contextmanager
def _only_the_wiring_a_worker_sees(hide_caller):
    """A worker process has nothing of its caller on the stack. Hide it here."""
    stack = wiring_core._wiring_stack
    around = stack[:-1] if hide_caller else []
    del stack[:len(around)]
    try:
        yield
    finally:
        stack[:0] = around


@hg.graph
def _worker_of_nested_maps(
        value: hg.TS[int], file: str, depth: int, use_list: bool,
        hide_caller: bool) -> hg.TS[int]:
    global _compositions_file
    _compositions_file = f"{file}.{os.getpid()}"
    with _only_the_wiring_a_worker_sees(hide_caller):
        return _NESTED_MAPS[use_list][depth](value)


@pytest.mark.parametrize("in_process", [
    True, pytest.param(False, marks=pytest.mark.integration)], ids=["in_process", "worker"])
@pytest.mark.parametrize("in_session", [False, True], ids=["alone", "session"])
@pytest.mark.parametrize("use_list", [True, False], ids=["list", "dict"])
def test_nested_maps_in_a_dmap_worker_compose_in_proportion_to_their_depth(
        tmp_path, use_list, in_session, in_process):

    from hgraph.notebook import session

    counts = {}
    for depth in (2, 4, 8):
        file = tmp_path / str(depth)

        @hg.graph
        def app(values: hg.TSD[str, hg.TS[int]]) -> hg.TSD[str, hg.TS[int]]:
            return hg.dmap_(_worker_of_nested_maps, values, file=str(file),
                            depth=depth, use_list=use_list, hide_caller=in_process,
                            in_process=in_process, __workers__=1)

        with session() if in_session else nullcontext():
            assert hg.eval_node(app, [{"a": 1}]) == [{"a": 2}]
        # The caller composes the graph, and so does a worker process.
        written = sorted(tmp_path.glob(f"{depth}.*"))
        assert len(written) == (1 if in_process else 2)
        counts[depth] = [len(path.read_text().splitlines()) for path in written]

    assert all(max(composed) <= depth + 1 for depth, composed in counts.items()), counts


def test_a_run_does_not_take_the_probe_of_a_run_that_failed_to_wire():
    scaled, choice = _graph_that_reads_a_wiring_choice()

    @hg.graph
    def wrong_output(
        values: hg.TSL[hg.TS[int], hg.Size[1]],
    ) -> hg.TSL[hg.TS[str], hg.Size[1]]:
        return hg.map_(scaled, values)

    choice["factor"] = 2
    with pytest.raises(Exception):
        hg.eval_node(wrong_output, [{0: 1}])
    choice["factor"] = 3
    assert hg.eval_node(_map_over_dict(scaled), [{"a": 1}]) == [{"a": 3}]


def test_resolution_callable_signature_is_cached(monkeypatch):
    def resolver(mapping, scalar):
        return int

    assert wiring_resolution._invoke_resolution_callable(
        resolver, {}, {"scalar": 1}
    ) is int

    def unexpected_signature(*args, **kwargs):
        raise AssertionError("resolver was introspected more than once")

    monkeypatch.setattr(inspect, "signature", unexpected_signature)

    assert wiring_resolution._invoke_resolution_callable(
        resolver, {}, {"scalar": 2}
    ) is int


def test_python_node_reference_is_cached(monkeypatch):
    def evaluate(value):
        return value

    first = wiring_node._node_ref(evaluate)

    def unexpected_node_ref(*args, **kwargs):
        raise AssertionError("Python node identity was registered more than once")

    monkeypatch.setattr(wiring_node._hgraph, "node_ref", unexpected_node_ref)

    assert wiring_node._node_ref(evaluate) is first


def test_tsb_attribute_access_uses_structural_projection(monkeypatch):
    class Pair(hg.TimeSeriesSchema):
        left: hg.TS[int]
        right: hg.TS[str]

    @hg.graph
    def select_left(pair: hg.TSB[Pair]) -> hg.TS[int]:
        return pair.left

    original_wire = wiring_core.wire

    def reject_getattr_dispatch(name, *args, **kwargs):
        if name == "getattr_":
            raise AssertionError("direct TSB field access used operator dispatch")
        return original_wire(name, *args, **kwargs)

    monkeypatch.setattr(wiring_core, "wire", reject_getattr_dispatch)

    assert hg.eval_node(select_left, [{"left": 1, "right": "a"}]) == [1]


def test_selected_python_overload_does_not_repeat_resolution_predicate():
    calls = 0

    @hg.operator
    def increment(value: hg.TS[int]) -> hg.TS[int]: ...

    def eligible(mapping):
        nonlocal calls
        calls += 1
        return True

    @hg.compute_node(overloads=increment, requires=eligible)
    def increment_impl(value: hg.TS[int]) -> hg.TS[int]:
        return value.value + 1

    assert hg.eval_node(increment, [1]) == [2]
    assert calls == 1


def test_ts_expression_is_cached_for_a_scalar_annotation(monkeypatch):
    class LocalValue:
        pass

    expression = hg.TS[LocalValue]

    def unexpected_value_type(*args, **kwargs):
        raise AssertionError("cached TS annotation rebuilt its value type")

    monkeypatch.setattr(hgraph_types, "_value_type", unexpected_value_type)

    assert hg.TS[LocalValue] is expression


def test_cached_ts_expression_restores_its_python_scalar_binding():
    from hgraph.reflection import scalar_type

    bounded = TypeVar("bounded", bound=int)
    expression = hg.TS[int]
    hg.TS[bounded]

    assert hg.TS[int] is expression
    assert scalar_type(expression) is int


def test_python_type_recursion_scan_stops_at_realized_types(monkeypatch):
    @dataclass(frozen=True)
    class Leaf:
        value: int

    hg.TS[Leaf]
    original_fields = hgraph_types._python_object_python_field_types

    def fields(scalar):
        if scalar is Leaf:
            raise AssertionError("recursion scan revisited a realized type")
        return original_fields(scalar)

    monkeypatch.setattr(hgraph_types, "_python_object_python_field_types", fields)

    @dataclass(frozen=True)
    class Root:
        leaf: Leaf

    assert hg.TS[Root].handle is not None


def test_plain_graph_skips_type_resolution_scope(monkeypatch):
    @hg.graph
    def increment(value: hg.TS[int]) -> hg.TS[int]:
        return value + 1

    def unexpected_resolution(*args, **kwargs):
        raise AssertionError("plain graph entered auto-resolution")

    monkeypatch.setattr(wiring_graph, "_graph_auto_resolve", unexpected_resolution)

    assert hg.eval_node(increment, [1]) == [2]
