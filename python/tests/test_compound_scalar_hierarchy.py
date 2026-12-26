import inspect
from dataclasses import InitVar, dataclass, field, fields as dataclass_fields
from datetime import timedelta
from enum import Enum
from typing import Callable, Generic, Mapping, Optional, Set, TypeVar

import _hgraph
import hgraph as hg
import pytest
from hgraph import (
    CompoundScalar,
    TS,
    TSB,
    TSD,
    TSW,
    TimeSeriesSchema,
    WindowSize,
    combine,
    compound_scalar,
    compute_node,
    const,
    default,
    from_json_builder,
    graph,
    mesh_,
    operator,
    to_json_builder,
)
# White-box: these tests assert on the interned C++ value-type metadata
# (qualified names, generic specialisation identity), which has no public
# introspection surface — the module under test is imported directly.
from hgraph._types import _value_type
from hgraph.reflection import fields
from hgraph.test import eval_node


def test_compound_scalar_qualified_names_and_hierarchy():
    @dataclass
    class Base(CompoundScalar, namespace="tests.orders", abstract=True):
        order_id: int

    @dataclass
    class Limit(Base):
        price: float

    base = _value_type(Base)
    limit = _value_type(Limit)

    assert base.name == "tests.orders::Base"
    assert base.namespace == "tests.orders"
    assert base.local_name == "Base"
    assert limit.name.endswith("::Limit")
    assert limit != base


def test_compound_scalar_default_namespace_includes_enclosing_scope():
    @dataclass
    class Local(CompoundScalar):
        value: int

    meta = _value_type(Local)
    assert meta.namespace == f"{__name__}::test_compound_scalar_default_namespace_includes_enclosing_scope.<locals>"
    assert meta.local_name == "Local"


def test_compound_scalar_dictionary_conversion_and_sparse_anonymous_values():
    @dataclass(frozen=True)
    class Inner(CompoundScalar):
        value: int

    @dataclass(frozen=True)
    class Outer(CompoundScalar):
        amount: float
        inner: Inner
        label: Optional[str] = None
        internal: str = field(
            default="implementation detail", init=False,
            metadata={"hidden": True},
        )

    value = Outer(amount=2.0, inner=Inner(value=1))
    assert value.to_dict() == {"amount": 2.0, "inner": {"value": 1}}
    assert tuple(inspect.signature(CompoundScalar.from_dict).parameters) == ("d",)
    assert (
        Outer.from_dict(
            d={
                "amount": 2.0,
                "inner": {"value": 1},
                "internal": "ignored because it is not part of the logical schema",
                "ignored": "unknown fields retain upstream's filtering behavior",
            }
        )
        == value
    )

    predicate = compound_scalar(a=int, b=int)
    sparse = predicate(a=1)
    assert sparse.b is None
    assert sparse.to_dict() == {"a": 1}
    assert predicate.from_dict({"a": 1, "ignored": 2}) == sparse


def test_compound_scalar_generic_specializations_are_invariant():
    value_type = TypeVar("value_type")

    @dataclass
    class Box(CompoundScalar, Generic[value_type], namespace="tests.generics"):
        value: value_type

    integer_box = _value_type(Box[int])
    string_box = _value_type(Box[str])

    assert integer_box != string_box
    assert integer_box.name == "tests.generics::Box[int]"
    assert string_box.name == "tests.generics::Box[str]"
    assert _value_type(Box[int]) == integer_box


def test_compound_scalar_callable_field_preserves_callable_signature():
    @dataclass(frozen=True)
    class CallbackConfig(CompoundScalar):
        callback: Callable[[str, int], str]

    @compute_node
    def invoke(config: TS[CallbackConfig]) -> TS[str]:
        return config.value.callback("value", 2)

    config = CallbackConfig(callback=lambda value, count: value * count)
    assert eval_node(invoke, [config]) == ["valuevalue"]


def test_combine_constructs_the_declared_concrete_base_alternative():
    @dataclass(frozen=True)
    class Base(CompoundScalar):
        value: int

    @dataclass(frozen=True)
    class Derived(Base):
        label: str

    @graph
    def build(value: TS[int]) -> TS[Base]:
        return combine[TS[Base]](value=value)

    assert eval_node(build, [3]) == [Base(value=3)]


def test_undecorated_derived_compound_scalar_materializes_local_fields():
    class Base(CompoundScalar):
        value: int

    class Derived(Base):
        label: str

    TS[Derived]

    assert tuple(field.name for field in dataclass_fields(Derived)) == ("value", "label")
    assert Derived(value=3, label="three") == Derived(3, "three")


def test_tsd_base_key_accepts_a_derived_key_port():
    @dataclass(frozen=True)
    class BaseKey(CompoundScalar):
        key: str

    @dataclass(frozen=True)
    class DerivedKey(BaseKey):
        qualifier: int

    @graph
    def lookup(values: TSD[BaseKey, TS[int]], key: TS[DerivedKey]) -> TS[int]:
        return values[key]

    key = DerivedKey(key="value", qualifier=1)
    assert eval_node(lookup, [{key: 7}], [key]) == [7]


def test_projected_tsd_lookup_accepts_a_polymorphic_compound_scalar_key():
    @dataclass(frozen=True)
    class BaseKey(CompoundScalar):
        key: str

    @dataclass(frozen=True)
    class DerivedKey(BaseKey):
        qualifier: int

    class Factor(TimeSeriesSchema):
        value: TS[float]

    @graph
    def apply_factor(
        key: TS[BaseKey],
        value: TS[float],
        factors: TSD[BaseKey, TS[float]],
    ) -> TS[float]:
        return value * default(factors[key], 1.0)

    @graph
    def app(
        values: TSD[BaseKey, TS[float]],
        factors: TSD[BaseKey, TSB[Factor]],
    ) -> TSD[BaseKey, TS[float]]:
        return hg.map_(
            apply_factor,
            values,
            hg.pass_through(factors.value),
            __key_arg__="key",
        )

    key = BaseKey("value")
    assert eval_node(app, [{key: 100.0}], [{key: {"value": 0.5}}]) == [
        {key: 50.0}
    ]


def test_base_declared_field_binds_to_a_node_declared_on_that_base():
    """A field whose declared type is itself a polymorphic base (issue #556).

    ``Derived.underlying`` is declared as ``Base``, and ``Base`` has a
    descendant, so the field carries the one-pointer ``Owned<>`` representation
    rather than a flat ``Base``.  Projecting it must still satisfy a parameter
    declared on ``Base`` -- the carrier presents its target's read contract.
    """

    @dataclass(frozen=True)
    class Base(CompoundScalar):
        symbol: str

    @dataclass(frozen=True)
    class Derived(Base):
        underlying: Base

    @compute_node
    def read_symbol(series: TS[Base]) -> TS[str]:
        return series.value.symbol

    @graph
    def app(series: TS[Derived]) -> TS[str]:
        return read_symbol(series.underlying)

    assert eval_node(app, [Derived("BOM", Base("MONTHLY"))]) == ["MONTHLY"]


def test_base_declared_field_binds_from_every_position():
    """The same value reaching the same parameter by the other routes.

    These bound before issue #556 was fixed, and they are what made the
    failure attributable to the field projection rather than to the hierarchy.
    """

    @dataclass(frozen=True)
    class Base(CompoundScalar):
        symbol: str

    @dataclass(frozen=True)
    class Derived(Base):
        underlying: Base

    @compute_node
    def read_symbol(series: TS[Base]) -> TS[str]:
        return series.value.symbol

    @graph
    def top_level(series: TS[Derived]) -> TS[str]:
        return read_symbol(series)

    @graph
    def from_tsd(series: TSD[str, TS[Base]]) -> TS[str]:
        return read_symbol(series["only"])

    class Leg(TimeSeriesSchema):
        leg: TS[Base]

    @graph
    def from_tsb(series: TSB[Leg]) -> TS[str]:
        return read_symbol(series.leg)

    value = Derived("BOM", Base("MONTHLY"))
    assert eval_node(top_level, [value]) == ["BOM"]
    assert eval_node(from_tsd, [{"only": value}]) == ["BOM"]
    assert eval_node(from_tsb, [{"leg": value}]) == ["BOM"]


def test_base_declared_field_of_a_polymorphic_descendant_binds():
    """The carrier of a DESCENDANT also satisfies a base-declared parameter.

    ``Holder.leg`` is declared as ``Middle``, which is itself polymorphic, so
    the projection carries ``Owned<Middle>`` while the reader is declared on
    ``Base``.
    """

    @dataclass(frozen=True)
    class Base(CompoundScalar):
        symbol: str

    @dataclass(frozen=True)
    class Middle(Base):
        tenor: str

    @dataclass(frozen=True)
    class Leaf(Middle):
        depth: int

    @dataclass(frozen=True)
    class Holder(CompoundScalar):
        leg: Middle

    @compute_node
    def read_symbol(series: TS[Base]) -> TS[str]:
        return series.value.symbol

    @graph
    def app(holder: TS[Holder]) -> TS[str]:
        return read_symbol(holder.leg)

    assert eval_node(app, [Holder(Leaf("BOM", "M1", 2))]) == ["BOM"]


def test_polymorphic_tuple_output_materializes_into_a_recursive_descendant_field():
    @dataclass(frozen=True)
    class Base(CompoundScalar):
        symbol: str

    @dataclass(frozen=True)
    class Leaf(Base):
        pass

    @dataclass(frozen=True)
    class Multiple(Base):
        ancestors: tuple[Base, ...]

    @compute_node
    def make_ancestors(symbol: TS[str]) -> TS[tuple[Base, ...]]:
        return (Leaf(symbol.value),)

    @graph
    def app(symbol: TS[str]) -> TS[Multiple]:
        return combine[TS[Multiple]](
            symbol=symbol,
            ancestors=make_ancestors(symbol),
        )

    assert eval_node(app, ["front"]) == [
        Multiple("front", (Leaf("front"),)),
    ]


def test_recursive_descendant_field_binds_to_a_base_parameter():
    """A field whose declared type is its own ancestor.

    ``Leaf.leg`` is declared as ``Middle``, which is itself polymorphic, so the
    projection carries ``Owned[Middle]`` while the reader is declared on
    ``Base``.  Accepting it needs the carrier to be unwrapped and then measured
    against the hierarchy, not compared with the annotation alone.
    """

    @dataclass(frozen=True)
    class Base(CompoundScalar):
        symbol: str

    @dataclass(frozen=True)
    class Middle(Base):
        tenor: str

    @dataclass(frozen=True)
    class Leaf(Middle):
        leg: Middle

    @compute_node
    def read_symbol(series: TS[Base]) -> TS[str]:
        return series.value.symbol

    @graph
    def app(leaf: TS[Leaf]) -> TS[str]:
        return read_symbol(leaf.leg)

    value = Leaf("BOM", "M1", Middle("MONTHLY", "M2"))
    assert eval_node(app, [value]) == ["MONTHLY"]


def test_unrelated_compound_scalar_field_is_still_refused():
    """The widening is to the annotation's own carrier, not to any carrier."""

    @dataclass(frozen=True)
    class Base(CompoundScalar):
        symbol: str

    @dataclass(frozen=True)
    class Derived(Base):
        underlying: Base

    @dataclass(frozen=True)
    class Unrelated(CompoundScalar):
        symbol: str

    @compute_node
    def read_unrelated(series: TS[Unrelated]) -> TS[str]:
        return series.value.symbol

    @graph
    def app(series: TS[Derived]) -> TS[str]:
        return read_unrelated(series.underlying)

    with pytest.raises(Exception):
        eval_node(app, [Derived("BOM", Base("MONTHLY"))])


def test_frozen_generic_compound_scalar_plain_argument_preserves_specialization():
    value_type = TypeVar("value_type")

    @dataclass(frozen=True)
    class Box(CompoundScalar, Generic[value_type], namespace="tests.generic_scalar_argument"):
        value: value_type

    @operator
    def read_box(box: Box[float], trigger: TS[bool]) -> TS[float]: ...

    @graph(overloads=read_box)
    def read_float_box(box: Box[float], trigger: TS[bool]) -> TS[float]:
        return const[TS[float]](box.value)

    # Materialise another specialization first: selection must use the value
    # fields, not registration order.
    _value_type(Box[int])

    @graph
    def app(trigger: TS[bool]) -> TS[float]:
        return read_box(Box[float](value=1.5), trigger)

    assert eval_node(app, [True]) == [1.5]


def test_concrete_generic_child_reuses_specialized_parent_fields():
    value_type = TypeVar("value_type")

    @dataclass
    class Base(CompoundScalar, Generic[value_type], namespace="tests.generic_hierarchy", abstract=True):
        value: value_type

    @dataclass
    class IntegerValue(Base[int]):
        label: str

    integer_base = _value_type(Base[int])
    integer_value = _value_type(IntegerValue)
    string_base = _value_type(Base[str])

    assert integer_value != integer_base
    assert integer_value != string_base

    @compute_node
    def is_integer_value(value: TS[Base[int]]) -> TS[bool]:
        return isinstance(value.value, IntegerValue)

    assert eval_node(is_integer_value, [IntegerValue(value=1, label="one")]) == [True]


def test_multiple_inheritance_is_visible_through_each_parent():
    @dataclass
    class Identified(CompoundScalar, namespace="tests.multiple", abstract=True):
        identifier: int

    @dataclass
    class Priced(CompoundScalar, namespace="tests.multiple", abstract=True):
        price: float

    @dataclass
    class Order(Identified, Priced):
        venue: str

    @compute_node
    def identified_is_order(value: TS[Identified]) -> TS[bool]:
        return isinstance(value.value, Order)

    @compute_node
    def priced_is_order(value: TS[Priced]) -> TS[bool]:
        return isinstance(value.value, Order)

    order = Order(identifier=1, price=2.5, venue="X")
    assert eval_node(identified_is_order, [order]) == [True]
    assert eval_node(priced_is_order, [order]) == [True]


def test_python_node_round_trips_concrete_value_through_polymorphic_base_output():
    @dataclass
    class Base(CompoundScalar, namespace="tests.runtime", abstract=True):
        value: int

    @dataclass
    class Derived(Base):
        label: str

    @compute_node
    def upcast(value: TS[Derived]) -> TS[Base]:
        return value.value

    @compute_node
    def is_derived(value: TS[Base]) -> TS[bool]:
        return isinstance(value.value, Derived)

    @graph
    def app(value: TS[Derived]) -> TS[bool]:
        return is_derived(upcast(value))

    assert eval_node(app, [Derived(value=1, label="one")]) == [True]


def test_base_annotation_closes_over_defined_python_subclasses():
    @dataclass
    class Base(CompoundScalar, namespace="tests.closed", abstract=True):
        value: int

    @dataclass
    class Derived(Base):
        label: str

    @compute_node
    def is_derived(value: TS[Base]) -> TS[bool]:
        return isinstance(value.value, Derived)

    assert eval_node(is_derived, [Derived(value=1, label="one")]) == [True]


def test_run_graph_emit_preserves_a_leaf_loaded_after_its_base_was_materialized():
    @dataclass(frozen=True)
    class Event(
        CompoundScalar,
        namespace="tests.run_graph_emit_hierarchy",
        abstract=True,
    ):
        event_id: str

    # Model the import order of a base package followed by an extension: the
    # base schema is cached before the extension's transitive leaves exist.
    _value_type(Event)

    @dataclass(frozen=True)
    class OrderEvent(Event, abstract=True):
        order_id: str

    @dataclass(frozen=True)
    class CreateEvent(OrderEvent):
        payload: str

    created = CreateEvent(event_id="event", order_id="order", payload="created")

    @compute_node
    def create_events(trigger: TS[bool]) -> TS[tuple[Event, ...]]:
        return (created,)

    @graph
    def app() -> TS[Event]:
        return hg.emit(create_events(const(True)))

    assert [value for _, value in hg.run_graph(app)] == [created]


def test_mapped_emit_then_outer_emit_preserves_a_transitive_concrete_leaf():
    @dataclass(frozen=True)
    class Event(
        CompoundScalar,
        namespace="tests.mapped_emit_hierarchy",
        abstract=True,
    ):
        event_id: str

    # Reproduce the extension import order: the public base is materialized
    # before the client defines the intermediate and concrete event types.
    _value_type(Event)

    @dataclass(frozen=True)
    class OrderEvent(Event, abstract=True):
        order_id: str

    @dataclass(frozen=True)
    class CreateEvent(OrderEvent):
        payload: str

    created = CreateEvent(event_id="event", order_id="order", payload="created")

    @compute_node
    def create_events(trigger: TS[bool]) -> TS[tuple[Event, ...]]:
        return (created,) if trigger.value else ()

    @graph
    def emit_events(trigger: TS[bool]) -> TS[Event]:
        return hg.emit(create_events(trigger))

    @graph
    def emit_keyed(events: TSD[str, TS[Event]]) -> TSB[hg.KeyValue[str, TS[Event]]]:
        return hg.emit(events)

    assert eval_node(emit_keyed, [{"order": created}]) == [
        {"key": "order", "value": created}
    ]

    @graph
    def app(triggers: TSD[str, TS[bool]]) -> TSB[hg.KeyValue[str, TS[Event]]]:
        return hg.emit(hg.map_(emit_events, triggers))

    assert eval_node(app, [{"order": True}]) == [
        {"key": "order", "value": created}
    ]


def test_in_memory_record_replay_preserves_changing_polymorphic_event_leaves():
    @dataclass(frozen=True)
    class Event(
        CompoundScalar,
        namespace="tests.polymorphic_record_replay",
        abstract=True,
    ):
        event_id: str

    # Reproduce extension/client import order: the public recording type is
    # materialized before its transitive concrete leaves are registered.
    _value_type(Event)

    @dataclass(frozen=True)
    class HeartbeatEvent(Event):
        pass

    @dataclass(frozen=True)
    class OrderEvent(Event, abstract=True):
        order_id: str

    @dataclass(frozen=True)
    class CreateEvent(OrderEvent):
        payload: str
        details_a: str
        details_b: str
        details_c: str
        details_d: str

    heartbeat = HeartbeatEvent(event_id="heartbeat")
    created = CreateEvent(
        event_id="event",
        order_id="order",
        payload="created",
        details_a="a",
        details_b="b",
        details_c="c",
        details_d="d",
    )

    @hg.component
    def recorded_events(events: TS[Event]) -> TS[Event]:
        return events

    for pooled in (False, True):
        for expected in (
            [heartbeat, created, heartbeat],
            [created, heartbeat, created],
        ):
            with hg.GlobalState() as state:
                hg.set_record_replay_model(hg.IN_MEMORY)
                if pooled:
                    hg.set_pooled_compound_scalar_storage()

                with hg.RecordReplayContext(mode=hg.RecordReplayEnum.RECORD):
                    assert eval_node(recorded_events, expected) == expected

                recording = state.get(":memory:recorded_events.events")
                assert [value for _, value in recording] == expected

                replay_expected = list(expected)
                replay_expected[0] = (
                    created if expected[0] == heartbeat else heartbeat
                )
                recording[0] = recording[0][0], replay_expected[0]
                assert state.get(":memory:recorded_events.events")[0][1] == replay_expected[0]

                with hg.RecordReplayContext(mode=hg.RecordReplayEnum.REPLAY):
                    assert eval_node(recorded_events, []) == replay_expected


def test_feedback_preserves_a_transitive_concrete_leaf_with_and_without_a_default():
    @dataclass(frozen=True)
    class Event(
        CompoundScalar,
        namespace="tests.polymorphic_feedback",
        abstract=True,
    ):
        event_id: str

    # Match extension/client import order: the public base is materialized
    # before the intermediate and concrete event classes are registered.
    _value_type(Event)

    @dataclass(frozen=True)
    class HeartbeatEvent(Event):
        pass

    @dataclass(frozen=True)
    class OrderEvent(Event, abstract=True):
        order_id: str

    @dataclass(frozen=True)
    class CreateEvent(OrderEvent):
        payload: str
        details_a: str
        details_b: str
        details_c: str
        details_d: str

    default_event = CreateEvent(
        event_id="default-event",
        order_id="default-order",
        payload="default",
        details_a="a",
        details_b="b",
        details_c="c",
        details_d="d",
    )
    heartbeat = HeartbeatEvent(event_id="heartbeat")
    created = CreateEvent(
        event_id="event",
        order_id="order",
        payload="created",
        details_a="a",
        details_b="b",
        details_c="c",
        details_d="d",
    )

    @graph
    def delayed(value: TS[Event]) -> TS[Event]:
        fb = hg.feedback(TS[Event])
        fb(value)
        return fb()

    @graph
    def delayed_from_default(value: TS[Event]) -> TS[Event]:
        fb = hg.feedback(TS[Event], default=default_event)
        fb(value)
        return fb()

    @compute_node
    def create_events(trigger: TS[bool]) -> TS[tuple[Event, ...]]:
        return (created,) if trigger.value else ()

    @graph
    def delayed_emission(trigger: TS[bool]) -> TS[Event]:
        fb = hg.feedback(TS[Event])
        fb(hg.emit(create_events(trigger)))
        return fb()

    @graph
    def mapped_delayed_emission(
        triggers: TSD[str, TS[bool]],
    ) -> TSD[str, TS[Event]]:
        return hg.map_(delayed_emission, triggers)

    assert eval_node(delayed, [heartbeat, created]) == [None, heartbeat, created]
    assert eval_node(delayed_from_default, [heartbeat, created]) == [
        default_event,
        heartbeat,
        created,
    ]
    assert eval_node(mapped_delayed_emission, [{"order": True}]) == [
        {},
        {"order": created},
    ]

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        assert eval_node(delayed, [heartbeat, created]) == [None, heartbeat, created]
        assert eval_node(delayed_from_default, [heartbeat, created]) == [
            default_event,
            heartbeat,
            created,
        ]


def test_polymorphic_operators_preserve_concrete_leaves_in_owned_containers():
    @dataclass(frozen=True)
    class Event(
        CompoundScalar,
        namespace="tests.polymorphic_operator_transfer",
        abstract=True,
        discriminator="kind",
    ):
        event_id: str

    # Reproduce the extension import order: client leaves are registered only
    # after the public base schema has already been materialized.
    _value_type(Event)

    @dataclass(frozen=True)
    class HeartbeatEvent(Event):
        pass

    @dataclass(frozen=True)
    class OrderEvent(Event, abstract=True):
        order_id: str

    @dataclass(frozen=True)
    class CreateEvent(OrderEvent):
        payload: str
        details_a: str
        details_b: str
        details_c: str
        details_d: str

    heartbeat = HeartbeatEvent(event_id="heartbeat")
    created = CreateEvent(
        event_id="event",
        order_id="order",
        payload="created",
        details_a="a",
        details_b="b",
        details_c="c",
        details_d="d",
    )

    @graph
    def singleton_tuple(value: TS[Event]) -> TS[tuple[Event, ...]]:
        return hg.convert[TS[tuple[Event, ...]]](value)

    @graph
    def singleton_set(value: TS[Event]) -> TS[Set[Event]]:
        return hg.convert[TS[Set[Event]]](value)

    @graph
    def add_tuples(
        lhs: TS[tuple[Event, ...]], rhs: TS[tuple[Event, ...]]
    ) -> TS[tuple[Event, ...]]:
        return lhs + rhs

    @graph
    def singleton_mapping(
        key: TS[str], value: TS[Event]
    ) -> TS[Mapping[str, Event]]:
        return hg.convert[TS[Mapping[str, Event]]](key, value)

    @graph
    def collect_mapping(
        key: TS[str], value: TS[Event]
    ) -> TS[Mapping[str, Event]]:
        return hg.collect[TS[Mapping[str, Event]]](key, value)

    @graph
    def mapping_values(
        value: TS[Mapping[str, Event]],
    ) -> TS[tuple[Event, ...]]:
        return hg.values_(value)

    @graph
    def batched(
        condition: TS[bool], value: TS[Event]
    ) -> TS[tuple[Event, ...]]:
        return hg.batch(condition, value, hg.MIN_TD)

    @graph
    def int_window_buffer(value: TS[int]) -> TS[tuple[int, ...]]:
        return hg.window(value, 2).buffer

    @graph
    def window_buffer(value: TS[Event]) -> TS[tuple[Event, ...]]:
        return hg.window(value, 2).buffer

    @graph
    def events_from_json(value: TS[str]) -> TS[tuple[Event, ...]]:
        return hg.from_json[TS[tuple[Event, ...]]](value)

    def check_operator_matrix() -> None:
        assert eval_node(singleton_tuple, [heartbeat, created]) == [
            (heartbeat,),
            (created,),
        ]
        assert eval_node(singleton_set, [heartbeat, created]) == [
            {heartbeat},
            {created},
        ]
        assert eval_node(add_tuples, [(heartbeat,)], [(created,)]) == [
            (heartbeat, created)
        ]
        assert eval_node(
            singleton_mapping,
            ["heartbeat", "created"],
            [heartbeat, created],
        ) == [
            {"heartbeat": heartbeat},
            {"created": created},
        ]
        assert eval_node(
            collect_mapping,
            ["order", "order"],
            [heartbeat, created],
        ) == [
            {"order": heartbeat},
            {"order": created},
        ]
        assert eval_node(
            mapping_values,
            [{"heartbeat": heartbeat, "created": created}],
        ) == [(heartbeat, created)]
        assert eval_node(batched, [False, True], [heartbeat, created]) == [
            None,
            (heartbeat, created),
        ]
        # WindowResult is generic: using it for int first must not reserve a
        # process-global nominal schema that rejects Event later.
        assert eval_node(int_window_buffer, [1, 2]) == [None, (1, 2)]
        assert eval_node(window_buffer, [heartbeat, created]) == [
            None,
            (heartbeat, created),
        ]
        assert eval_node(
            events_from_json,
            [
                """[
                    {"kind": "HeartbeatEvent", "event_id": "heartbeat"},
                    {
                        "kind": "CreateEvent",
                        "event_id": "event",
                        "order_id": "order",
                        "payload": "created",
                        "details_a": "a",
                        "details_b": "b",
                        "details_c": "c",
                        "details_d": "d"
                    }
                ]"""
            ],
        ) == [(heartbeat, created)]

    check_operator_matrix()
    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        check_operator_matrix()


def test_closed_bundle_output_rejects_an_unrelated_compound_scalar():
    @dataclass
    class Base(CompoundScalar, namespace="tests.closed_error", abstract=True):
        value: int

    @dataclass
    class Derived(Base):
        label: str

    @dataclass
    class Unrelated(CompoundScalar, namespace="tests.closed_error"):
        value: int

    @compute_node
    def invalid_output(value: TS[int]) -> TS[Base]:
        return Unrelated(value.value)

    with pytest.raises(
        RuntimeError,
        match=r"Python type '.*\.Unrelated' is not an instance of closed Bundle",
    ):
        eval_node(invalid_output, [1])


def test_eval_node_finalizes_subclasses_before_const_lifting():
    @dataclass
    class Base(CompoundScalar, namespace="tests.const_lift", abstract=True):
        value: int

    @dataclass
    class Derived(Base):
        label: str

    @graph
    def app() -> TS[Base]:
        return const[TS[Base]](Derived(value=1, label="one"))

    assert eval_node(app) == [Derived(value=1, label="one")]


def test_default_forwards_derived_fallback_through_non_abstract_base():
    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.default_covariance"):
        value: int

    @dataclass(frozen=True)
    class Derived(Base):
        label: str

    fallback = Derived(value=1, label="one")

    @graph
    def app(value: TS[Base]) -> TS[Base]:
        return default(value, fallback)

    assert eval_node(app, [None]) == [fallback]


def test_default_upcasts_a_wired_derived_fallback_to_its_base():
    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.default_wired_covariance"):
        value: int

    @dataclass(frozen=True)
    class Derived(Base):
        label: str

    fallback = Derived(value=1, label="one")

    @graph
    def app(value: TS[Base], derived: TS[Derived]) -> TS[Base]:
        return default(value, derived)

    assert eval_node(app, [None], [fallback]) == [fallback]


def test_polymorphic_union_accepts_canonical_derived_with_polymorphic_field():
    @dataclass(frozen=True)
    class Model(CompoundScalar, namespace="tests.nested_union_source", abstract=True):
        name: str

    @dataclass(frozen=True)
    class ConcreteModel(Model):
        parameter: int

    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.nested_union_source", abstract=True):
        value: int

    @dataclass(frozen=True)
    class Derived(Base):
        model: Model

    fallback = Derived(value=1, model=ConcreteModel(name="m", parameter=2))

    @graph
    def app(value: TS[Base]) -> TS[Base]:
        return default(value, fallback)

    assert eval_node(app, [None]) == [fallback]


def test_mesh_normalizes_realized_composite_dependency_keys():
    @dataclass(frozen=True)
    class Option(CompoundScalar, namespace="tests.mesh_realized_key"):
        value: int

    @dataclass(frozen=True)
    class SpecialOption(Option):
        label: str

    @dataclass(frozen=True)
    class Request(CompoundScalar, namespace="tests.mesh_realized_key"):
        name: str
        option: Option

    @graph
    def dependency(key: TS[Request], link: TS[Request]) -> TS[int]:
        return default(mesh_(dependency)[link], 0) + 1

    @graph
    def app(links: TSD[Request, TS[Request]]) -> TSD[Request, TS[int]]:
        return mesh_(dependency, links)

    option = Option(0)
    root = Request("root", option)
    leaf = Request("leaf", option)
    assert eval_node(app, [{root: leaf}]) == [{root: 2, leaf: 1}]


def test_wide_polymorphic_keys_preserve_public_map_mesh_reduce_api():
    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.graph_pool", abstract=True):
        identifier: int

    @dataclass(frozen=True)
    class Small(Base):
        pass

    @dataclass(frozen=True)
    class Large(Base):
        a: str
        b: str
        c: str

    @graph
    def identity(value: TS[int]) -> TS[int]:
        return value

    @graph
    def app(values: TSD[Base, TS[int]]) -> TS[int]:
        mapped = hg.map_(identity, values)
        meshed = mesh_(identity, values)
        return hg.reduce(hg.add_, mapped, 0) + hg.reduce(hg.add_, meshed, 0)

    small = Small(identifier=1)
    large = Large(identifier=2, a="large-a", b="large-b", c="large-c")
    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        assert eval_node(
            app,
            [
                {small: 2, large: 5},
                {small: 3},
                {large: hg.REMOVE},
                {small: hg.REMOVE},
            ],
        ) == [14, 16, 6, 0]


def test_wide_polymorphic_keys_convert_in_python_keyed_updates_with_pooled_storage():
    # hgraph#2042: the keyed-update importer converted each key into a scratch
    # Value of the *owning* representation through the graph-local (pooled)
    # binding, so a node's dict result wrote pool-shaped bytes into inline
    # storage. Normal keyed updates, removals and whole-value replacements
    # must land on the same keys a Python reader sees.
    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.graph_pool_import", abstract=True):
        identifier: int

    @dataclass(frozen=True)
    class Small(Base):
        pass

    @dataclass(frozen=True)
    class Large(Base):
        a: str
        b: str
        c: str

    small = Small(identifier=1)
    large = Large(identifier=2, a="large-a", b="large-b", c="large-c")

    @compute_node
    def updates(tick: TS[int]) -> TSD[Base, TS[int]]:
        step = tick.value
        if step == 1:
            return {small: 10, large: 20}
        if step == 2:
            return {small: 11}
        if step == 3:
            return {large: hg.REMOVE}
        if step == 4:
            return {large: hg.REMOVE_IF_EXISTS, small: 12}
        return {large: 21}

    @compute_node
    def keys(values: TSD[Base, TS[int]]) -> TS[tuple[Base, ...]]:
        return tuple(sorted(values.keys(), key=lambda key: key.identifier))

    @graph
    def app(tick: TS[int]) -> TSD[Base, TS[int]]:
        return updates(tick)

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        assert eval_node(app, [1, 2, 3, 4, 5]) == [
            {small: 10, large: 20},
            {small: 11},
            {large: hg.REMOVE},
            {small: 12},
            {large: 21},
        ]

    @graph
    def held(tick: TS[int]) -> TS[tuple[Base, ...]]:
        return keys(updates(tick))

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        assert eval_node(held, [1, 2, 3, 4, 5]) == [
            (small, large),
            (small, large),
            (small,),
            (small,),
            (small, large),
        ]


def test_pooled_polymorphic_children_import_through_composite_and_tuple_results():
    # hgraph#2042: a node result for a composite or fixed tuple holding a
    # pooled polymorphic child staged its conversion in the owning layout while
    # filling it with the graph realization's offsets.
    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.graph_pool_composite", abstract=True):
        identifier: int

    @dataclass(frozen=True)
    class Small(Base):
        pass

    @dataclass(frozen=True)
    class Large(Base):
        a: str
        b: str
        c: str

    @dataclass(frozen=True)
    class Envelope(CompoundScalar, namespace="tests.graph_pool_composite"):
        item: Base
        count: int

    small = Small(identifier=1)
    large = Large(identifier=2, a="large-a", b="large-b", c="large-c")

    @compute_node
    def envelope(tick: TS[int]) -> TS[Envelope]:
        return Envelope(item=large if tick.value % 2 else small, count=tick.value)

    @compute_node
    def pair(tick: TS[int]) -> TS[tuple[Base, int]]:
        return (large if tick.value % 2 else small, tick.value)

    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        assert eval_node(envelope, [1, 2, 3]) == [
            Envelope(item=large, count=1),
            Envelope(item=small, count=2),
            Envelope(item=large, count=3),
        ]
    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        assert eval_node(pair, [1, 2, 3]) == [(large, 1), (small, 2), (large, 3)]


def test_wide_polymorphic_keys_cross_realtime_push_queue_as_external_values():
    import datetime
    import threading
    import time

    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.graph_pool_push", abstract=True):
        identifier: int

    @dataclass(frozen=True)
    class Small(Base):
        pass

    @dataclass(frozen=True)
    class Large(Base):
        a: str
        b: str
        c: str

    small = Small(identifier=1)
    large = Large(identifier=2, a="large-a", b="large-b", c="large-c")
    observed = []
    threads = []

    @hg.push_queue(TSD[Base, TS[int]])
    def source(sender):
        def feed():
            time.sleep(0.05)
            sender({small: 2, large: 5})
            time.sleep(0.02)
            sender({small: 3, large: hg.REMOVE})

        thread = threading.Thread(target=feed)
        threads.append(thread)
        thread.start()

    @graph
    def identity(value: TS[int]) -> TS[int]:
        return value

    @hg.sink_node
    def capture(value: TS[int]) -> None:
        observed.append(value.value)

    @graph
    def app() -> None:
        capture(hg.reduce(hg.add_, hg.map_(identity, source()), 0))

    end = (
        datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
        + datetime.timedelta(seconds=0.5)
    )
    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        hg.run_graph(app, end_time=end, run_mode=hg.EvaluationMode.REAL_TIME)
    for thread in threads:
        thread.join()

    assert observed == [0, 7, 3]


def test_polymorphic_bundle_field_uses_the_graph_realization():
    @dataclass
    class Base(CompoundScalar, namespace="tests.nested", abstract=True):
        value: int

    @dataclass
    class Derived(Base):
        label: str

    @dataclass
    class Envelope(CompoundScalar, namespace="tests.nested"):
        item: Base

    @compute_node
    def contains_derived(value: TS[Envelope]) -> TS[bool]:
        return isinstance(value.value.item, Derived)

    assert eval_node(
        contains_derived,
        [Envelope(item=Derived(value=1, label="one"))],
    ) == [True]


def test_covariant_field_annotation_reuses_inherited_native_schema():
    @dataclass
    class Base(CompoundScalar, namespace="tests.covariant_field", abstract=True):
        value: int

    @dataclass
    class Derived(Base):
        label: str

    @dataclass
    class Container(CompoundScalar, namespace="tests.covariant_field"):
        item: Base

    @dataclass
    class NarrowContainer(Container):
        item: Derived

    native_fields = dict(_value_type(NarrowContainer).fields)
    assert native_fields["item"] == _value_type(Base)
    assert fields(NarrowContainer)["item"] is Derived

    @compute_node
    def is_derived(value: TS[NarrowContainer]) -> TS[bool]:
        return isinstance(value.value.item, Derived)

    assert eval_node(
        is_derived,
        [NarrowContainer(item=Derived(value=1, label="one"))],
    ) == [True]


def test_tsb_output_field_uses_the_graph_realization():
    @dataclass
    class Result(CompoundScalar, namespace="tests.tsb_output", abstract=True):
        value: int

    @dataclass
    class DetailedResult(Result):
        detail: str

    class HandlerOutput(TimeSeriesSchema):
        response: TS[Result]
        audit: TS[str]

    @compute_node
    def handler(value: TS[int]) -> TSB[HandlerOutput]:
        return {
            "response": DetailedResult(value=value.value, detail="accepted"),
            "audit": f"value={value.value}",
        }

    assert eval_node(handler, [7]) == [{
        "response": DetailedResult(value=7, detail="accepted"),
        "audit": "value=7",
    }]


def test_tsb_output_keyed_field_uses_the_graph_realization():
    @dataclass
    class Result(CompoundScalar, namespace="tests.tsb_keyed_output", abstract=True):
        value: int

    @dataclass
    class DetailedResult(Result):
        detail: str

    class HandlerOutput(TimeSeriesSchema):
        response: TSD[int, TS[Result]]
        audit: TS[str]

    @compute_node
    def handler(value: TS[int]) -> TSB[HandlerOutput]:
        return {
            "response": {1: DetailedResult(value=value.value, detail="accepted")},
            "audit": f"value={value.value}",
        }

    assert eval_node(handler, [7]) == [{
        "response": {1: DetailedResult(value=7, detail="accepted")},
        "audit": "value=7",
    }]


def test_compact_container_preserves_mixed_derived_elements_across_node_input():
    @dataclass
    class Base(CompoundScalar, namespace="tests.container", abstract=True):
        value: int

    @dataclass
    class Derived(Base):
        label: str

    @dataclass
    class OtherDerived(Base):
        quantity: int

    @dataclass
    class Batch(CompoundScalar, namespace="tests.container"):
        items: tuple[Base, ...]

    @compute_node
    def preserves_derived_types(value: TS[Batch]) -> TS[bool]:
        return (
            isinstance(value.value.items[0], Derived)
            and isinstance(value.value.items[1], OtherDerived)
        )

    assert eval_node(
        preserves_derived_types,
        [Batch(items=(
            Derived(value=1, label="one"),
            OtherDerived(value=2, quantity=10),
        ))],
    ) == [True]


def test_configured_json_discriminator_selects_the_concrete_class():
    @dataclass
    class Base(
        CompoundScalar,
        namespace="tests.json",
        abstract=True,
        discriminator="kind",
    ):
        value: int

    @dataclass
    class Derived(Base, namespace="tests.json"):
        label: str

    decode = from_json_builder(Base)
    encode = to_json_builder(Base)
    value = decode(
        '{"kind": "Derived", "value": 1, "label": "one"}'
    )

    assert isinstance(value, Derived)
    assert '"kind": "tests.json::Derived"' in encode(value)


def test_legacy_serialise_base_uses_the_default_discriminator():
    @dataclass
    class SimpleCompoundScalar(CompoundScalar):
        __serialise_base__ = True
        p1: int

    @dataclass
    class LessSimpleCompoundScalar(SimpleCompoundScalar):
        p2: float

    assert SimpleCompoundScalar.__serialise_discriminator_field__ == "__type__"
    assert SimpleCompoundScalar.__serialise_children__ == {
        "LessSimpleCompoundScalar": LessSimpleCompoundScalar
    }
    assert SimpleCompoundScalar.__serialise_base__ is True
    assert LessSimpleCompoundScalar.__serialise_base__ is False

    encode = to_json_builder(SimpleCompoundScalar)
    decode = from_json_builder(SimpleCompoundScalar)
    value = LessSimpleCompoundScalar(p1=1, p2=2.0)
    payload = encode(value)

    assert '"__type__": "LessSimpleCompoundScalar"' in payload
    assert decode(payload) == value


def test_legacy_serialise_discriminator_uses_the_child_class_value():
    @dataclass
    class SimpleCompoundScalar(CompoundScalar):
        __serialise_base__ = True
        __serialise_discriminator_field__ = "name"
        p1: int

    @dataclass
    class LessSimpleCompoundScalar(SimpleCompoundScalar):
        name = "LSCS"
        p2: float = 1.0

    assert SimpleCompoundScalar.__serialise_children__ == {
        "LSCS": LessSimpleCompoundScalar
    }
    encode = to_json_builder(SimpleCompoundScalar)
    decode = from_json_builder(SimpleCompoundScalar)
    value = LessSimpleCompoundScalar(p1=1, p2=2.0)
    payload = encode(value)

    assert '"name": "LSCS"' in payload
    assert decode(payload) == value


def test_legacy_serialise_discriminator_can_be_a_schema_field():
    @dataclass
    class SimpleCompoundScalar(CompoundScalar):
        __serialise_base__ = True
        __serialise_discriminator_field__ = "name"
        p1: int
        name: str

    @dataclass
    class LessSimpleCompoundScalar(SimpleCompoundScalar):
        name: str = "LSCS"
        p2: float = 1.0

    encode = to_json_builder(SimpleCompoundScalar)
    decode = from_json_builder(SimpleCompoundScalar)
    value = LessSimpleCompoundScalar(p1=1, p2=2.0)
    payload = encode(value)

    assert payload.count('"name"') == 1
    assert '"name": "LSCS"' in payload
    assert decode(payload) == value


def test_self_recursive_compound_scalar_allocates_children_on_demand():
    @dataclass
    class RecursiveValue(CompoundScalar, namespace="tests.recursion"):
        value: int
        next: Optional["RecursiveValue"] = None

    @compute_node
    def child_value(value: TS[RecursiveValue]) -> TS[int]:
        child = value.value.next
        return -1 if child is None else child.value

    result = eval_node(
        child_value,
        [RecursiveValue(1, RecursiveValue(2)), RecursiveValue(3)],
    )

    assert result == [2, -1]


def test_mutually_recursive_compound_scalars_resolve_as_one_closed_group():
    @dataclass
    class Left(CompoundScalar, namespace="tests.mutual_recursion"):
        value: int
        right: Optional["Right"] = None

    @dataclass
    class Right(CompoundScalar, namespace="tests.mutual_recursion"):
        value: int
        left: Optional[Left] = None

    @graph
    def nested_value(value: TS[Left]) -> TS[int]:
        return value.right.left.value

    source = Left(1, Right(2, Left(3)))
    assert eval_node(nested_value, [source]) == [3]


def test_recursive_compound_scalars_compare_through_their_whole_depth():
    # The native schema of a recursive CompoundScalar is equatable, so a
    # time-series comparison sees every level, not just the root.
    @dataclass
    class Chain(CompoundScalar, namespace="tests.recursive_equality"):
        value: int
        next: Optional["Chain"] = None

    @dataclass
    class Left(CompoundScalar, namespace="tests.recursive_equality"):
        value: int
        right: Optional["Right"] = None

    @dataclass
    class Right(CompoundScalar, namespace="tests.recursive_equality"):
        value: int
        left: Optional[Left] = None

    @graph
    def same_chain(lhs: TS[Chain], rhs: TS[Chain]) -> TS[bool]:
        return lhs == rhs

    @graph
    def same_pair(lhs: TS[Left], rhs: TS[Left]) -> TS[bool]:
        return lhs == rhs

    assert eval_node(
        same_chain,
        [Chain(1, Chain(2, Chain(3))), Chain(1, Chain(2, Chain(3)))],
        [Chain(1, Chain(2, Chain(3))), Chain(1, Chain(2, Chain(4)))],
    ) == [True, False]
    assert eval_node(
        same_pair,
        [Left(1, Right(2, Left(3))), Left(1, Right(2))],
        [Left(1, Right(2, Left(3))), Left(1, Right(2, Left(3)))],
    ) == [True, False]


def test_compound_scalar_readback_reconstructs_frozen_slotted_value_without_init():
    initialized = []

    @dataclass(frozen=True, slots=True, kw_only=True)
    class Value(CompoundScalar, namespace="tests.reconstruction"):
        number: int
        label: str

        def __post_init__(self):
            initialized.append((self.number, self.label))

    @compute_node
    def inspect(value: TS[Value]) -> TS[bool]:
        current = value.value
        return isinstance(current, Value) and current.number == 7 and current.label == "seven"

    source = Value(number=7, label="seven")
    assert eval_node(inspect, [source]) == [True]
    assert initialized == [(7, "seven")]


def test_compound_scalar_output_still_accepts_attribute_proxy():
    @dataclass
    class Value(CompoundScalar, namespace="tests.attribute_proxy"):
        number: int
        label: str

    class Proxy:
        def __init__(self, number, label):
            self._values = {"number": number, "label": label}

        def __getattr__(self, name):
            return self._values[name]

    @compute_node
    def build(value: TS[int]) -> TS[Value]:
        return Proxy(value.value, str(value.value))

    assert eval_node(build, [3]) == [Value(3, "3")]


def test_inherited_field_replaced_by_init_var_remains_in_logical_schema():
    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.computed", abstract=True):
        name: str = ""

    @dataclass(frozen=True)
    class Derived(Base):
        # ExprClass uses this shape for a computed inherited field: the
        # InitVar removes the dataclass field while a hidden field stores an
        # explicit override. The logical CompoundScalar field remains name.
        name: InitVar[str] = "derived"
        _override_name: str = field(
            default="derived", init=False, metadata={"hidden": True})

    @compute_node
    def inspect(value: TS[Base]) -> TS[str]:
        return value.value.name

    meta = _value_type(Derived)
    assert [name for name, _ in meta.fields] == ["name"]
    assert eval_node(inspect, [Derived()]) == ["derived"]


def test_computed_init_var_bundle_uses_public_constructor_on_readback():
    class ReadOnlyComputed:
        def __get__(self, instance, owner=None):
            if instance is None:
                return self
            return instance.__dict__.get("_override_name", "computed")

        def __set__(self, instance, value):
            raise AttributeError("computed field is read-only")

    computed = ReadOnlyComputed()

    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.computed_readback", abstract=True):
        name: str = ""

    @dataclass(frozen=True)
    class Derived(Base):
        name: InitVar[str] = computed
        _override_name: str = field(
            default="computed", init=False, metadata={"hidden": True})

        def __post_init__(self, name):
            if name is not computed:
                object.__setattr__(self, "_override_name", name)

    @compute_node
    def inspect(value: TS[Base]) -> TS[str]:
        return value.value.name

    assert eval_node(inspect, [Derived(name="overridden")]) == ["overridden"]


def test_compound_scalar_with_custom_new_preserves_interned_identity():
    from typing import ClassVar

    @dataclass(frozen=True, init=False)
    class Interned(CompoundScalar, namespace="tests.interned_readback"):
        key: int
        _instances: ClassVar[dict[int, "Interned"]] = {}

        def __new__(cls, key):
            if key in cls._instances:
                return cls._instances[key]
            value = super().__new__(cls)
            object.__setattr__(value, "key", key)
            cls._instances[key] = value
            return value

    @compute_node
    def identity(value: TS[Interned]) -> TS[Interned]:
        return value.value

    value = Interned(7)
    assert eval_node(identity, [value])[0] is value


def test_optional_scalar_fields_use_unset_bundle_fields_for_none():
    @dataclass(frozen=True)
    class Value(CompoundScalar, namespace="tests.optional_fields"):
        number: Optional[int] = None
        labels: Optional[tuple[str, ...]] = None

    @compute_node
    def identity(value: TS[Value]) -> TS[Value]:
        return value.value

    values = [Value(), Value(number=7, labels=("seven",))]
    assert eval_node(identity, values) == values


def test_time_series_schema_can_be_lifted_from_compound_scalar():
    @dataclass(frozen=True)
    class Value(CompoundScalar, namespace="tests.schema_lift"):
        number: int
        label: str

    schema = TimeSeriesSchema.from_scalar_schema(Value)

    assert schema.scalar_type() is Value
    assert schema.to_scalar_schema() is Value
    assert schema.__annotations__ == {"number": TS[int], "label": TS[str]}
    assert TSB[schema].handle.is_tsb


def test_time_series_schema_to_scalar_schema_preserves_inheritance():
    class BaseBundle(TimeSeriesSchema):
        number: TS[int]

    class DerivedBundle(BaseBundle):
        label: TS[str]

    base_scalar = BaseBundle.to_scalar_schema()
    derived_scalar = DerivedBundle.to_scalar_schema()

    assert issubclass(derived_scalar, base_scalar)
    assert derived_scalar.__annotations__ == {"label": str}
    assert derived_scalar(number=7, label="seven").number == 7


def test_time_series_schema_to_scalar_schema_supports_windows():
    class WindowBundle(TimeSeriesSchema):
        tick: TSW[int, WindowSize[3]]
        duration: TSW[str, WindowSize[timedelta(seconds=3)]]

    scalar = WindowBundle.to_scalar_schema()

    assert scalar.__annotations__ == {"tick": int, "duration": str}
    assert scalar(tick=7, duration="seven").duration == "seven"


@pytest.mark.parametrize(
    "scalar_container",
    (
        lambda schema: schema,
        lambda schema: tuple[schema],
        lambda schema: tuple[schema, ...],
        lambda schema: frozenset[schema],
        lambda schema: dict[str, schema],
    ),
)
def test_time_series_schema_is_not_a_scalar_type(scalar_container):
    class Bundle(TimeSeriesSchema):
        number: TS[int]

    with pytest.raises(
        TypeError,
        match=(
            r"TimeSeriesSchema Bundle describes a live TSB and cannot be used "
            r"as a scalar type"
        ),
    ):
        TS[scalar_container(Bundle)]


def test_time_series_schema_explicit_live_and_full_value_forms_remain_supported():
    class Bundle(TimeSeriesSchema):
        number: TS[int]

    class OuterBundle(TimeSeriesSchema):
        nested: TSB[Bundle]

    scalar = Bundle.to_scalar_schema()
    outer_scalar = OuterBundle.to_scalar_schema()

    assert TSB[Bundle].handle.is_tsb
    assert TS[scalar].handle.is_ts
    assert TS[tuple[scalar, ...]].handle.is_ts
    assert outer_scalar.__annotations__ == {"nested": scalar}


def test_recursive_base_reference_inside_container_uses_owned_storage():
    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.container_recursion", abstract=True):
        name: str

    @dataclass(frozen=True)
    class Leaf(Base):
        children: tuple[tuple[Base, int], ...] = ()

    @compute_node
    def identity(value: TS[Base]) -> TS[Base]:
        return value.value

    child = Leaf("child")
    parent = Leaf("parent", ((child, 2),))
    assert eval_node(identity, [parent]) == [parent]


def test_string_valued_enum_field_uses_native_enum_storage():
    class Method(Enum):
        PHYSICAL = "physical"
        FINANCIAL = "financial"

    @dataclass(frozen=True)
    class Settlement(CompoundScalar, namespace="tests.string_enum"):
        method: Method

    @compute_node
    def identity(value: TS[Settlement]) -> TS[Settlement]:
        return value.value

    value = Settlement(Method.FINANCIAL)
    assert eval_node(identity, [value]) == [value]


def test_compound_scalar_tsb_ignores_dataclass_kw_only_marker():
    from dataclasses import KW_ONLY
    from typing import Generic, TypeVar

    Value = TypeVar("Value")

    @dataclass(frozen=True)
    class Quoted(CompoundScalar, Generic[Value], namespace="tests.kw_only"):
        _: KW_ONLY
        value: Value

    assert [name for name, _ in _value_type(Quoted[int]).fields] == ["value"]
    assert [name for name, _ in _hgraph.ts_field_types(TSB[Quoted[int]].handle)] == ["value"]
    assert TSB[Quoted].pattern.ts_kind == _hgraph.TS_KIND_TSB


def test_combine_compound_scalar_resolves_string_field_annotations():
    @dataclass(frozen=True)
    class Deferred(CompoundScalar, namespace="tests.deferred_annotation"):
        value: "int"

    @graph
    def make() -> TS[Deferred]:
        return combine[TS[Deferred]](value=1)

    assert eval_node(make) == [Deferred(1)]


def test_materialized_subclass_keeps_inherited_dataclass_options():
    """Re-decorating an undecorated subclass must not reset the base's options.

    A base declared ``unsafe_hash=True`` is deliberately hashable, so its
    values can key a TSD or join a TSS. Re-decorating the derived class with
    the default options would set ``__hash__`` to None and ``order`` would
    compare without the newly materialized fields.
    """

    @dataclass(frozen=False, unsafe_hash=True, order=True)
    class HashableBase(CompoundScalar, namespace="tests.inherited_options"):
        first: int

    class DerivedOptions(HashableBase):
        second: int

    # Materializes the subclass' own field through the schema path.
    assert [name for name, _ in _value_type(DerivedOptions).fields] == ["first", "second"]

    params = DerivedOptions.__dataclass_params__
    assert params.unsafe_hash is True
    assert params.order is True

    value = DerivedOptions(1, 2)
    twin = DerivedOptions(1, 2)
    assert DerivedOptions.__hash__ is not None
    # The point of the inherited option: equal values collapse, so such a
    # scalar can key a TSD or join a TSS.
    assert len({value, twin}) == 1
    # Ordering sees the materialized field, not just the inherited one.
    assert value < DerivedOptions(1, 3)


def test_materialized_subclass_keeps_inherited_frozen_hashability():
    @dataclass(frozen=True)
    class FrozenBase(CompoundScalar, namespace="tests.inherited_frozen"):
        first: int

    class DerivedFrozen(FrozenBase):
        second: int

    assert [name for name, _ in _value_type(DerivedFrozen).fields] == ["first", "second"]
    assert DerivedFrozen.__dataclass_params__.frozen is True
    assert len({DerivedFrozen(1, 2), DerivedFrozen(1, 2)}) == 1


def test_emit_over_map_preserves_unset_polymorphic_field():
    # A KeyValue bundle assembled by emit(TSD) is built against the output's
    # published value binding, but the builder's storage IS that binding's
    # OWNING representation - a different realization whose polymorphic
    # fields are distinct closed-Bundle entries. Writing the fields through
    # one and reading them back through the other left every polymorphic
    # field carrying a record the reader had never seen ("closed Bundle
    # source alternative '<invalid>' is outside this graph snapshot").
    # The unset `detail` is what makes it visible: it stays on the declared
    # base, so it is the field whose realization has to survive the round
    # trip rather than being replaced by a concrete leaf.
    @dataclass
    class Detail(CompoundScalar, namespace="tests.emit_unset"):
        pass

    @dataclass
    class FilledDetail(Detail, namespace="tests.emit_unset"):
        value: int = 0

    @dataclass
    class Event(CompoundScalar, namespace="tests.emit_unset"):
        value: int
        detail: Detail = None

    @dataclass
    class ChildEvent(Event, namespace="tests.emit_unset"):
        pass

    @compute_node
    def make_event(value: TS[int]) -> TS[tuple[Event, ...]]:
        return (ChildEvent(value.value),)

    @graph
    def event_for(value: TS[int]) -> TS[Event]:
        return hg.emit(make_event(value))

    @graph
    def emitted_events(values: TSD[str, TS[int]]) -> TS[Event]:
        return hg.emit(hg.map_(event_for, values)).value

    # The concrete leaf survives the nested emit and the unset base-typed
    # field stays unset - not flattened to the base, not dropped.
    assert eval_node(emitted_events, [{"a": 1}, {"a": 2}]) == [
        ChildEvent(value=1, detail=None),
        ChildEvent(value=2, detail=None),
    ]
    # FilledDetail is what makes Detail polymorphic in the first place; a
    # base with no concrete subclass never reached the failing path.
    assert FilledDetail(value=1).value == 1


def test_str_and_format_write_a_derived_leaf_once_inside_a_container():
    """hgraph#2288: a value of a closed union is written as its active leaf is."""

    @dataclass(frozen=True)
    class Base(CompoundScalar, namespace="tests.union_text", abstract=True):
        pass

    @dataclass(frozen=True)
    class Leaf(Base):
        x: int

    @dataclass(frozen=True)
    class Holder(CompoundScalar, namespace="tests.union_text"):
        b: Base

    rows = (
        (TS[Base], Leaf(1), "Leaf(x=1)"),
        (TS[tuple[Leaf, ...]], (Leaf(1),), "(Leaf(x=1),)"),
        (TS[tuple[Base, ...]], (Leaf(1),), "(Leaf(x=1),)"),
        (TS[dict[str, Base]], {"k": Leaf(1)}, "{'k': Leaf(x=1)}"),
        (TS[Holder], Holder(Leaf(1)), "Holder(b=Leaf(x=1))"),
    )

    def check():
        for tp, value, expected in rows:

            @graph
            def text(ts: tp) -> TS[str]:
                return hg.str_(ts)

            @graph
            def formatted(ts: tp) -> TS[str]:
                return hg.format_("{}", ts)

            assert eval_node(text, [value]) == [expected]
            assert eval_node(formatted, [value]) == [expected]

    check()
    with hg.GlobalContext(hg.GlobalState()):
        hg.set_pooled_compound_scalar_storage()
        check()


@dataclass(frozen=True)
class _ScalarArgument(CompoundScalar, namespace="tests.scalar_argument"):
    period: timedelta = timedelta(seconds=1)
    n: int = 4
    name: str = "a name that does not fit in the string itself"


@dataclass(frozen=True)
class _ScalarArgumentChild(_ScalarArgument):
    m: int = 0


@dataclass(frozen=True)
class _LeafScalarArgument(CompoundScalar, namespace="tests.scalar_argument"):
    period: timedelta = timedelta(seconds=1)
    n: int = 4


@dataclass(frozen=True)
class _ScalarHolder(CompoundScalar, namespace="tests.scalar_argument"):
    """Has no subclass, but its fields hold a class that has one."""
    item: _ScalarArgument = None
    row: tuple[_ScalarArgument, ...] = ()
    by_name: dict[str, _ScalarArgument] = field(default_factory=dict)
    by_item: dict[_ScalarArgument, int] = field(default_factory=dict)
    members: frozenset[_ScalarArgument] = frozenset()

    def __hash__(self):
        return hash((self.item, self.row, self.members))


_BASE = _ScalarArgument(timedelta(seconds=3), 7)
_CHILD = _ScalarArgumentChild(timedelta(seconds=5), 8, "child", 9)
_LEAF = _LeafScalarArgument(timedelta(seconds=3), 7)
_HOLDERS = {
    f"{name}-of-{kind}": _ScalarHolder(**{name: hold(member)})
    for kind, member in (("base", _BASE), ("child", _CHILD))
    for name, hold in (
        ("item", lambda member: member),
        ("row", lambda member: (member,)),
        ("by_name", lambda member: {"k": member}),
        ("by_item", lambda member: {member: 1}),
        ("members", lambda member: frozenset({member})),
    )
}


@pytest.mark.parametrize("value, annotation", [
    pytest.param({"a": _BASE}, object, id="dict-value"),
    pytest.param({"a": _BASE}, dict[str, _ScalarArgument], id="typed-dict-value"),
    pytest.param({_BASE: 1}, object, id="dict-key"),
    pytest.param({_BASE: 1}, dict[_ScalarArgument, int], id="typed-dict-key"),
    pytest.param({_BASE: _BASE}, object, id="dict-key-and-value"),
    pytest.param(frozenset({_BASE}), object, id="set"),
    pytest.param(frozenset({_BASE}), frozenset[_ScalarArgument], id="typed-set"),
    pytest.param(frozenset({_BASE, _ScalarArgument(n=8)}), object, id="set-of-two"),
    pytest.param((_BASE,), object, id="tuple"),
    pytest.param([_BASE], object, id="list"),
    pytest.param({"a": {"b": _BASE}}, object, id="nested-dict"),
    pytest.param({"a": (_BASE,)}, object, id="tuple-in-dict"),
    pytest.param({"a": _CHILD}, object, id="child"),
    pytest.param({"a": _CHILD}, dict[str, _ScalarArgument], id="typed-child"),
    pytest.param({"a": _BASE, "b": _CHILD}, object, id="mixed"),
    pytest.param({"a": _BASE, "b": _CHILD}, dict[str, _ScalarArgument], id="typed-mixed"),
    pytest.param({"a": _LEAF}, object, id="no-subclass-dict"),
    pytest.param({_LEAF: 1}, object, id="no-subclass-key"),
    pytest.param(frozenset({_LEAF}), object, id="no-subclass-set"),
    pytest.param({_BASE}, object, id="mutable-set"),
    *(pytest.param(hold(holder), object, id=f"{name}-in-{kind}")
      for name, holder in _HOLDERS.items()
      for kind, hold in (
          ("dict-value", lambda holder: {"a": holder}),
          ("dict-key", lambda holder: {holder: 1}),
          ("set", lambda holder: {holder}),
          ("frozenset", lambda holder: frozenset({holder})),
          ("list", lambda holder: [holder]),
          ("dict-value-in-list", lambda holder: [{"a": holder}]),
          ("dict-key-in-list", lambda holder: [{holder: 1}]),
          ("set-in-list", lambda holder: [{holder}]),
          ("frozenset-in-list", lambda holder: [frozenset({holder})]),
          ("list-in-list", lambda holder: [[holder]]),
          ("dict-in-list-in-dict", lambda holder: {"outer": [{"a": holder}]}),
      )),
])
def test_a_container_of_a_class_with_a_subclass_reaches_a_node_unchanged(value, annotation):
    """hgraph#2653: a dict or a set gave the node the bytes of another layout."""
    received = []

    @compute_node
    def receive(ts: TS[int], c: annotation) -> TS[int]:
        received.append(c)
        return ts.value

    @graph
    def application(ts: TS[int]) -> TS[int]:
        return receive(ts, value)

    assert eval_node(application, [1]) == [1]
    # Two of these dataclasses are equal only if they have the same class.
    assert received == [value]


@pytest.mark.parametrize("value", [
    pytest.param({"a": _BASE}, id="dict-value"),
    pytest.param({_BASE: 1}, id="dict-key"),
    pytest.param({_BASE}, id="set"),
    pytest.param({"a": _HOLDERS["row-of-child"]}, id="field"),
    pytest.param([{"a": _BASE}], id="dict-in-list"),
])
def test_const_refuses_a_mutable_container_of_a_class_with_a_subclass(value):
    """A node takes it as a scalar (hgraph#2653), a time-series does not."""
    @graph
    def application(ts: TS[int]) -> TS[str]:
        return hg.str_(const(value))

    with pytest.raises(Exception, match="polymorphic Bundle .* not supported in mutable"):
        eval_node(application, [1])


@dataclass(frozen=True)
class _HolderOfHolder(CompoundScalar, namespace="tests.scalar_argument"):
    holder: _ScalarHolder = None


_CHILD_HOLDER = _HOLDERS["item-of-child"]
_BASE_HOLDER = _HOLDERS["item-of-base"]


def _received_by_a_node(value, annotation):
    received = []

    @compute_node
    def receive(ts: TS[int], c: annotation) -> TS[int]:
        received.append(c)
        return ts.value

    @graph
    def application(ts: TS[int]) -> TS[int]:
        return receive(ts, value)

    assert eval_node(application, [1]) == [1]
    return received


@pytest.mark.parametrize("value, annotation", [
    pytest.param(_CHILD_HOLDER, object, id="no-container"),
    pytest.param((_CHILD_HOLDER,), object, id="tuple"),
    pytest.param((_CHILD_HOLDER,), tuple[_ScalarHolder, ...], id="typed-tuple"),
    pytest.param((_CHILD_HOLDER, 1), object, id="heterogeneous"),
    pytest.param((_CHILD_HOLDER, None), object, id="none-beside"),
    pytest.param((_BASE_HOLDER, _CHILD_HOLDER), object, id="base-and-child"),
    pytest.param(((_CHILD_HOLDER,),), object, id="nested-tuple"),
    pytest.param(((_CHILD_HOLDER, 1), 2), object, id="nested-heterogeneous"),
    pytest.param((_HolderOfHolder(_HOLDERS["row-of-child"]),), object, id="deep"),
    *(pytest.param((holder,), object, id=name) for name, holder in _HOLDERS.items()),
    pytest.param((_BASE_HOLDER,), tuple[_ScalarHolder, ...], id="typed-base"),
    pytest.param((_BASE_HOLDER, 1), object, id="heterogeneous-base"),
    pytest.param((_ScalarHolder(),), object, id="unset"),
    pytest.param({"a": (_CHILD_HOLDER,)}, object, id="in-dict-value"),
    pytest.param({(_CHILD_HOLDER,): 1}, object, id="in-dict-key"),
    pytest.param(frozenset({(_CHILD_HOLDER,)}), object, id="in-set"),
    pytest.param({"a": (_CHILD_HOLDER, 1)}, object, id="heterogeneous-in-dict"),
    pytest.param({"a": {"b": (_CHILD_HOLDER,)}}, object, id="in-nested-dict"),
    pytest.param({"a": (_BASE_HOLDER,), "b": (_CHILD_HOLDER,)}, object, id="base-and-child-in-dict"),
    pytest.param({"a": (_BASE_HOLDER,)}, object, id="base-in-dict"),
    pytest.param([(_CHILD_HOLDER,)], object, id="in-list"),
    pytest.param([(_CHILD_HOLDER, 1)], object, id="heterogeneous-in-list"),
    pytest.param([(_BASE_HOLDER,), (_CHILD_HOLDER,)], object, id="base-and-child-in-list"),
    pytest.param({"a": [(_CHILD_HOLDER,)]}, object, id="in-list-in-dict"),
    pytest.param([(_BASE_HOLDER,)], object, id="base-in-list"),
])
def test_a_tuple_keeps_a_subclass_value_in_a_field(value, annotation):
    """hgraph#2660: a tuple cut the value in the field down to the declared base."""
    # Two of these dataclasses are equal only if they have the same class.
    assert _received_by_a_node(value, annotation) == [value]


@pytest.mark.parametrize("value", [
    pytest.param(([_CHILD_HOLDER],), id="list"),
    pytest.param(({"a": _CHILD_HOLDER},), id="dict"),
    pytest.param((frozenset({_CHILD_HOLDER}),), id="set"),
    pytest.param(([_BASE_HOLDER],), id="base-in-list"),
])
def test_a_tuple_that_holds_a_mutable_container_is_refused(value):
    """Refused, not cut down (hgraph#2558)."""
    with pytest.raises(RuntimeError, match="from_python is not available|polymorphic Bundle .* in mutable"):
        _received_by_a_node(value, object)


@dataclass(frozen=True)
class _PooledItem(CompoundScalar, namespace="tests.scalar_argument"):
    n: int = 0


@dataclass(frozen=True)
class _WidePooledItem(_PooledItem):
    """More than 32 bytes larger than its base: only then is a value pooled."""
    a: str = "a"
    b: str = "b"
    c: str = "c"


@dataclass(frozen=True)
class _PooledHolder(CompoundScalar, namespace="tests.scalar_argument"):
    item: _PooledItem = None


@pytest.mark.parametrize("pooled", [False, True], ids=["inline", "pooled"])
@pytest.mark.parametrize("target", [
    pytest.param((), id="inferred"),
    pytest.param((TS[tuple[_PooledHolder, ...]],), id="typed"),
])
def test_a_constant_tuple_keeps_a_subclass_value_in_a_field(target, pooled):
    """The graph stores the constant, so its field is pooled where that is chosen."""
    value = (_PooledHolder(_PooledItem(1)), _PooledHolder(_WidePooledItem(2, "x" * 40)))
    received = []

    @compute_node
    def receive(ts: TS[tuple[_PooledHolder, ...]]) -> TS[tuple[_PooledHolder, ...]]:
        received.append(ts.value)
        return ts.value

    @graph
    def application() -> TS[tuple[_PooledHolder, ...]]:
        return receive(hg.const(value, *target))

    with hg.GlobalContext(hg.GlobalState()):
        if pooled:
            hg.set_pooled_compound_scalar_storage()
        assert eval_node(application) == [value]
        assert received == [value]


def test_an_object_output_keeps_a_subclass_value_in_a_field_of_a_tuple():
    """The value of a ``TS[object]`` is converted in the same way (hgraph#2660)."""
    @compute_node
    def give(ts: TS[int]) -> TS[object]:
        return (_CHILD_HOLDER,) if ts.value == 1 else (_CHILD_HOLDER, ts.value)

    assert eval_node(give, [1, 2]) == [(_CHILD_HOLDER,), (_CHILD_HOLDER, 2)]
