"""Dispatch coverage beyond the upstream ported wiring cases."""
import inspect
from dataclasses import dataclass
from typing import Type, TypeVar, Union

import polars as pl
import pytest

from hgraph import (
    AUTO_RESOLVE,
    CONTEXT,
    DEFAULT,
    OUT,
    REQUIRED,
    CompoundScalar,
    Frame,
    TS,
    TSB,
    TSD,
    TSL,
    MIN_TD,
    TimeSeriesSchema,
    WiringError,
    combine,
    compute_node,
    const,
    convert,
    default,
    dispatch,
    dispatch_,
    downcast_,
    downcast_ref,
    graph,
    lag,
    merge,
    mesh_,
    operator,
    pass_through,
    switch_,
)
from hgraph.reflection import resolved_type
from hgraph.test import eval_node


class Pet: ...


class Dog(Pet): ...


class Cat(Pet): ...


def test_dispatch_decorator():
    @compute_node
    def sound_default(pet: TS[Pet], count: TS[int]) -> TS[str]:
        return f"unknown {count.value}"

    @dispatch
    def pet_sound(pet: TS[Pet], count: TS[int]) -> TS[str]:
        return sound_default(pet, count)

    @graph(overloads=pet_sound)
    def pet_sound_dog(pet: TS[Dog], count: TS[int]) -> TS[str]:
        return "woof"

    @graph(overloads=pet_sound)
    def pet_sound_cat(pet: TS[Cat], count: TS[int]) -> TS[str]:
        return "meow"

    @graph
    def make_sound(pet: TS[Pet], count: TS[int]) -> TS[str]:
        return pet_sound(pet, count)

    assert pet_sound_dog in pet_sound.overloads
    assert pet_sound_cat in pet_sound.overloads
    assert eval_node(
        make_sound, [None, Dog(), None, Cat(), Pet(), None], [None, 1, None, None, 2, 3]
    ) == [None, "woof", None, "meow", "unknown 2", "unknown 3"]


def test_compound_scalar_dispatch_resolves_required_context():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    @dispatch
    def describe(
        animal: TS[Animal],
        context: CONTEXT[TS[str]] = REQUIRED["context"],
    ) -> TS[str]:
        return context

    @graph(overloads=describe)
    def describe_dog(
        animal: TS[Dog],
        context: CONTEXT[TS[str]] = REQUIRED["context"],
    ) -> TS[str]:
        return context + " dog"

    @graph
    def app(animal: TS[Animal], published: TS[str]) -> TS[str]:
        with published as context:
            return describe(animal)

    assert eval_node(app, [Dog()], ["working"]) == ["working dog"]

    @graph
    def explicit(animal: TS[Animal], context: TS[str]) -> TS[str]:
        return describe(animal, context=context)

    assert eval_node(explicit, [Dog()], ["explicit"]) == ["explicit dog"]

    @graph
    def missing(animal: TS[Animal]) -> TS[str]:
        return describe(animal)

    with pytest.raises(WiringError, match="no context published.*with name context"):
        eval_node(missing, [Dog()])


def test_dispatch_fn_multi():
    class Food: ...

    class Plant(Food): ...

    class Meat(Food): ...

    @operator
    def eats(animal: TS[Pet], food: TS[Food]) -> TS[bool]: ...

    @graph(overloads=eats)
    def eats_default(animal: TS[Pet], food: TS[Food]) -> TS[bool]:
        return False

    @graph(overloads=eats)
    def cat_eats_meat(animal: TS[Cat], food: TS[Meat]) -> TS[bool]:
        return True

    @graph(overloads=eats)
    def dog_eats_everything(animal: TS[Dog], food: TS[Food]) -> TS[bool]:
        return True

    @graph
    def eat(animal: TS[Pet], food: TS[Food]) -> TS[bool]:
        return dispatch_(eats, animal, food)

    assert eval_node(
        eat,
        [None, Cat(), None, Dog(), Cat()],
        [None, Plant(), Meat(), Plant(), Meat()],
    ) == [None, False, True, True, True]


def test_dispatch_preserves_a_structurally_combined_tsb_argument():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    class Repository(TimeSeriesSchema):
        lhs: TS[int]
        rhs: TS[int]

    @operator
    def apply(animal: TS[Animal], repository: TSB[Repository]) -> TS[int]: ...

    @compute_node(overloads=apply)
    def apply_dog(animal: TS[Dog], repository: TSB[Repository]) -> TS[int]:
        return repository.as_schema.lhs.value + repository.as_schema.rhs.value

    @graph
    def app(animal: TS[Animal], lhs: TS[int], rhs: TS[int]) -> TS[int]:
        repository = combine[TSB[Repository]](lhs=lhs, rhs=rhs)
        return dispatch_(apply, animal, repository)

    assert eval_node(app, [Dog()], [2], [3]) == [5]


def test_compound_scalar_dispatch_to_compute_node_overload():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    class Puppy(Dog): ...

    @operator
    def sound(animal: TS[Animal]) -> TS[str]: ...

    @compute_node(overloads=sound)
    def dog_sound(animal: TS[Dog]) -> TS[str]:
        return type(animal.value).__name__

    @graph
    def app(animal: TS[Animal]) -> TS[str]:
        return dispatch_(sound, animal)

    assert eval_node(app, [Dog(), Puppy()]) == ["Dog", "Puppy"]


def test_dispatch_uses_declared_concrete_output_schema():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    class Result(TimeSeriesSchema):
        sound: TS[str]

    @dispatch
    @operator
    def sound(animal: TS[Animal]) -> TSB[Result]: ...

    @graph(overloads=sound)
    def dog_sound(animal: TS[Dog]) -> TSB[Result]:
        return TSB[Result].from_ts(sound="woof")

    @graph
    def app(animal: TS[Animal]) -> TSB[Result]:
        return sound(animal)

    @graph
    def projected(animal: TS[Animal]) -> TS[str]:
        return sound(animal).sound

    assert eval_node(app, [Dog()]) == [{"sound": "woof"}]
    assert eval_node(projected, [Dog()]) == ["woof"]


def test_nested_mixed_ref_tsb_dispatch_inside_mesh():
    class Request(CompoundScalar): ...

    class ByName(Request): ...

    class InstrumentKey(CompoundScalar): ...

    class FutureKey(InstrumentKey): ...

    class ExistingKey(InstrumentKey): ...

    class PeerKey(InstrumentKey): ...

    @dataclass(frozen=True)
    class Instrument(CompoundScalar, abstract=True):
        symbol: str

    @dataclass(frozen=True)
    class Future(Instrument): ...

    class Result(TimeSeriesSchema):
        value: TS[Instrument]
        error: TS[str]

    # The selected branch returns a value. The two unselected, but reachable,
    # branches make the common output REF[TSB] and require preserving a live
    # forwarding terminal respectively.
    @dispatch
    def by_key(
        key: TS[InstrumentKey], repository: TSD[str, TSB[Result]]
    ) -> TSB[Result]:
        return combine[TSB[Result]](value=Future("unknown"))

    @graph(overloads=by_key)
    def by_future(
        key: TS[FutureKey], repository: TSD[str, TSB[Result]]
    ) -> TSB[Result]:
        return combine[TSB[Result]](
            value=lag(const(Future("future"), tp=TS[Future]), MIN_TD),
            error=default(lag(const(""), MIN_TD), "missing"),
        )

    @graph(overloads=by_key)
    def by_existing(
        key: TS[ExistingKey], repository: TSD[str, TSB[Result]]
    ) -> TSB[Result]:
        return repository["existing"]

    @graph(overloads=by_key)
    def by_peer(
        key: TS[PeerKey], repository: TSD[str, TSB[Result]]
    ) -> TSB[Result]:
        return mesh_("nested-dispatch-repro")["existing"]

    @dispatch
    def resolve(
        request: TS[Request], repository: TSD[str, TSB[Result]]
    ) -> TSB[Result]:
        return combine[TSB[Result]](value=Future("unsupported"))

    @graph(overloads=resolve)
    def resolve_by_name(
        request: TS[ByName], repository: TSD[str, TSB[Result]]
    ) -> TSB[Result]:
        return by_key(
            const(FutureKey(), tp=TS[InstrumentKey]), repository
        )

    @graph
    def resolve_item(
        key: TS[str],
        request: TS[Request],
        repository: TSD[str, TSB[Result]],
    ) -> TSB[Result]:
        return resolve(request, repository)

    @graph
    def app(
        requests: TSD[str, TS[Request]],
        repository: TSD[str, TSB[Result]],
    ) -> TSD[str, TSB[Result]]:
        return mesh_(
            resolve_item,
            requests,
            pass_through(repository),
            __name__="nested-dispatch-repro",
        )

    assert eval_node(
        app,
        [{"item": ByName()}],
        [{"existing": {"value": Future("existing")}}],
    ) == [
        {"item": {"error": "missing"}},
        {"item": {"value": Future("future"), "error": ""}},
    ]


def test_nested_dispatch_preserves_python_tsd_terminal():
    class Instrument(CompoundScalar): ...

    class CalendarSpread(Instrument): ...

    @compute_node
    def native_units(instrument: TS[CalendarSpread]) -> TSD[str, TS[float]]:
        return {"near": 1.0, "far": -1.25}

    @graph
    def lots(instrument: TS[CalendarSpread]) -> TSD[str, TS[float]]:
        return combine[TSD](
            combine[TSL]("near", "far"),
            combine[TSL](1.0, -1.0),
        )

    @dispatch
    def decompose(instrument: TS[Instrument]) -> TSD[str, TS[float]]:
        return combine[TSD](combine[TSL]("fallback"), combine[TSL](1.0))

    @graph(overloads=decompose)
    def decompose_calendar(
        instrument: TS[CalendarSpread],
    ) -> TSD[str, TS[float]]:
        return switch_(
            const("native"),
            {DEFAULT: native_units, "lots": lots},
            instrument,
        )

    assert eval_node(decompose, [CalendarSpread()]) == [
        {"near": 1.0, "far": -1.25}
    ]


def test_dispatch_preserves_native_terminal_with_interior_references():
    class Instrument(CompoundScalar): ...

    class Spread(Instrument): ...

    @dispatch
    def combine_values(
        instrument: TS[Instrument],
        lhs: TSD[str, TS[float]],
        rhs: TSD[str, TS[float]],
    ) -> TSD[str, TS[float]]:
        return lhs

    @graph(overloads=combine_values)
    def combine_spread_values(
        instrument: TS[Spread],
        lhs: TSD[str, TS[float]],
        rhs: TSD[str, TS[float]],
    ) -> TSD[str, TS[float]]:
        return merge(lhs, rhs, disjoint=True)

    assert eval_node(
        combine_values,
        [Spread()],
        [{"lhs": 1.0}],
        [{"rhs": 2.0}],
    ) == [{"lhs": 1.0, "rhs": 2.0}]


def test_union_overload_is_registered_for_direct_operator_dispatch():
    class Food(CompoundScalar): ...

    class Plant(Food): ...

    class Meat(Food): ...

    @operator
    def eat(food: TS[Food]) -> TS[str]: ...

    @graph(overloads=eat)
    def eat_known(food: Union[TS[Plant], TS[Meat]]) -> TS[str]:
        return "yes"

    @graph
    def app(food: TS[Plant]) -> TS[str]:
        return eat(food)

    assert eval_node(app, [Plant()]) == ["yes"]


def test_dispatch_preserves_scalar_requirements_and_ts_defaults():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    @operator
    def sound(animal: TS[Animal], upper: bool, count: TS[int] = None) -> TS[str]: ...

    @graph(overloads=sound, requires=lambda m, upper: upper)
    def dog_upper(animal: TS[Dog], upper: bool, count: TS[int] = None) -> TS[str]:
        return "WOOF"

    @graph(overloads=sound, requires=lambda m, upper: not upper)
    def dog_lower(animal: TS[Dog], upper: bool, count: TS[int] = None) -> TS[str]:
        return "woof"

    @graph
    def app(animal: TS[Animal]) -> TS[str]:
        return dispatch_(sound, animal, upper=True)

    assert eval_node(app, [Dog()]) == ["WOOF"]


def test_dispatch_reports_no_matching_runtime_class():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    class Cat(Animal): ...

    @operator
    def sound(animal: TS[Animal]) -> TS[str]: ...

    @graph(overloads=sound)
    def dog_sound(animal: TS[Dog]) -> TS[str]:
        return "woof"

    @graph
    def app(animal: TS[Animal]) -> TS[str]:
        return dispatch_(sound, animal)

    with pytest.raises(RuntimeError, match="No suitable overload"):
        eval_node(app, [Cat()])


def test_dispatch_reports_ambiguous_multiple_inheritance():
    class Animal(CompoundScalar): ...

    class Left(Animal): ...

    class Right(Animal): ...

    class Hybrid(Left, Right): ...

    @operator
    def sound(animal: TS[Animal]) -> TS[str]: ...

    @graph(overloads=sound)
    def left_sound(animal: TS[Left]) -> TS[str]:
        return "left"

    @graph(overloads=sound)
    def right_sound(animal: TS[Right]) -> TS[str]:
        return "right"

    @graph
    def app(animal: TS[Animal]) -> TS[str]:
        return dispatch_(sound, animal)

    with pytest.raises(RuntimeError, match="Ambiguous dispatch"):
        eval_node(app, [Hybrid()])


def test_dispatch_reaches_the_case_of_a_sibling_class():
    """A ``TS[Left]`` can hold a value that is a ``Right`` too (hgraph#2367)."""

    class Animal(CompoundScalar): ...

    class Left(Animal): ...

    class Right(Animal): ...

    class Other(Animal): ...

    class Hybrid(Left, Right): ...

    def app_over(*cases):
        @dispatch
        def sound(animal: TS[Animal]) -> TS[str]:
            return const("default")

        for case in cases:
            @graph(overloads=sound)
            def one(animal: TS[case]) -> TS[str]:
                return const(case.__name__)

        @graph
        def app(animal: TS[Left]) -> TS[str]:
            return sound(animal)

        return app

    assert eval_node(app_over(Right), [Hybrid(), Left()]) == ["Right", "default"]
    assert eval_node(app_over(Other), [Hybrid(), Left()]) == ["default", None]
    with pytest.raises(RuntimeError, match="Ambiguous dispatch"):
        eval_node(app_over(Left, Right), [Hybrid()])


def test_dispatch_prefers_a_later_exact_multiple_inheritance_case():
    class Animal(CompoundScalar): ...

    class Left(Animal): ...

    class Right(Animal): ...

    class Hybrid(Left, Right): ...

    @operator
    def sound(animal: TS[Animal]) -> TS[str]: ...

    @graph(overloads=sound)
    def left_sound(animal: TS[Left]) -> TS[str]:
        return "left"

    @graph(overloads=sound)
    def right_sound(animal: TS[Right]) -> TS[str]:
        return "right"

    @graph(overloads=sound)
    def hybrid_sound(animal: TS[Hybrid]) -> TS[str]:
        return "hybrid"

    @graph
    def app(animal: TS[Animal]) -> TS[str]:
        return dispatch_(sound, animal)

    assert eval_node(app, [Hybrid()]) == ["hybrid"]


def test_dispatch_on_restricts_dynamic_parameters():
    class Animal(CompoundScalar): ...

    class Cat(Animal): ...

    class Food(CompoundScalar): ...

    class Meat(Food): ...

    @dispatch(on="animal")
    def eat(animal: TS[Animal], food: TS[Food]) -> TS[str]:
        return "default"

    @graph(overloads=eat)
    def cat_meat(animal: TS[Cat], food: TS[Meat]) -> TS[str]:
        return "specific meat"

    @graph(overloads=eat)
    def cat_food(animal: TS[Cat], food: TS[Food]) -> TS[str]:
        return "cat"

    @graph
    def app(animal: TS[Animal], food: TS[Food]) -> TS[str]:
        return eat(animal, food)

    assert eval_node(app, [Cat()], [Meat()]) == ["cat"]


def test_dispatch_preserves_keyword_only_ts_parameters():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    @dispatch
    def sound(animal: TS[Animal], *, count: TS[int]) -> TS[str]:
        return "default"

    @graph(overloads=sound)
    def dog_sound(animal: TS[Dog], *, count: TS[int]) -> TS[str]:
        return "woof"

    @graph
    def app(animal: TS[Animal], count: TS[int]) -> TS[str]:
        return sound(animal, count=count)

    assert eval_node(app, [Dog()], [1]) == ["woof"]


def test_compound_scalar_dispatch_propagates_specialized_output_to_overload():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    @dispatch
    @operator
    def value(animal: TS[Animal]) -> OUT: ...

    @graph(overloads=value)
    def dog_value(animal: TS[Dog], tp: Type[OUT] = AUTO_RESOLVE) -> OUT:
        return const[tp](7)

    @graph
    def app(animal: TS[Animal]) -> TS[int]:
        return value[TS[int]](animal)

    assert eval_node(app, [Dog()]) == [7]


def test_copied_dispatch_overload_requires_receives_root_output_binding():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    result_type = TypeVar("result_type", bound=TS[object])

    @operator
    def value(animal: TS[Animal]) -> result_type: ...

    @graph(
        overloads=value,
        requires=lambda mapping: resolved_type(mapping[result_type]) == TS[int],
    )
    def dog_value(animal: TS[Dog]) -> TS[int]:
        return 7

    def selected_value(animal: TS[Animal]) -> result_type: ...

    selected = dispatch(operator(selected_value))
    selected.overload(dog_value)

    @graph
    def app(animal: TS[Animal]) -> TS[int]:
        return selected[TS[int]](animal)

    assert eval_node(app, [Dog()]) == [7]


def test_copied_dispatch_does_not_bind_input_only_variable_from_output():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    class Payload(CompoundScalar): ...

    payload_type = TypeVar("payload_type", bound=CompoundScalar)

    def selected_value(
        animal: TS[Animal], value_type: type[payload_type] = None,
    ) -> TS[int]: ...

    selected = dispatch(operator(selected_value))

    @graph(overloads=selected)
    def dog_value(
        animal: TS[Dog], value_type: type[payload_type] = None,
    ) -> TS[int]:
        return 7

    @graph
    def app(animal: TS[Animal]) -> TS[int]:
        return selected(animal, value_type=Payload)

    assert eval_node(app, [Dog()]) == [7]


def test_compound_scalar_dispatch_can_be_a_switch_branch():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    @dispatch
    def sound(animal: TS[Animal]) -> TS[str]:
        return "default"

    @graph(overloads=sound)
    def dog_sound(animal: TS[Dog]) -> TS[str]:
        return "woof"

    @graph
    def app(enabled: TS[bool], animal: TS[Dog]) -> TS[str]:
        return switch_(enabled, {True: sound, False: sound}, animal)

    assert eval_node(app, [True], [Dog()]) == ["woof"]


def test_compound_scalar_dispatch_accepts_statically_narrower_input():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    @dispatch
    def sound(animal: TS[Animal]) -> TS[str]:
        return "default"

    @graph(overloads=sound)
    def dog_sound(animal: TS[Dog]) -> TS[str]:
        return "woof"

    @graph
    def app(animal: TS[Dog]) -> TS[str]:
        return sound(animal)

    assert eval_node(app, [Dog()]) == ["woof"]


def test_frame_dispatch_accepts_and_ranks_statically_narrower_rows():
    @dataclass(frozen=True)
    class Animal(CompoundScalar):
        name: str

    @dataclass(frozen=True)
    class Dog(Animal):
        breed: str

    @dataclass(frozen=True)
    class Instrument(CompoundScalar):
        name: str

    @operator
    def accepts_animals(frame: TS[Frame[Animal]]) -> TS[str]: ...

    @compute_node(overloads=accepts_animals)
    def accepts_animal_frame(frame: TS[Frame[Animal]]) -> TS[str]:
        return "animal"

    @operator
    def classify_animals(frame: TS[Frame[Animal]]) -> TS[str]: ...

    @compute_node(overloads=classify_animals)
    def classify_animal_frame(frame: TS[Frame[Animal]]) -> TS[str]:
        return "animal"

    @compute_node(overloads=classify_animals)
    def classify_dog_frame(frame: TS[Frame[Dog]]) -> TS[str]:
        return "dog"

    @graph
    def accept_dogs(frame: TS[Frame[Dog]]) -> TS[str]:
        return accepts_animals(frame)

    @graph
    def classify_dogs(frame: TS[Frame[Dog]]) -> TS[str]:
        return classify_animals(frame)

    @graph
    def reject_instruments(frame: TS[Frame[Instrument]]) -> TS[str]:
        return accepts_animals(frame)

    dogs = pl.DataFrame({"name": ["Fido"], "breed": ["collie"]})
    assert eval_node(accept_dogs, [dogs]) == ["animal"]
    assert eval_node(classify_dogs, [dogs]) == ["dog"]
    with pytest.raises(WiringError, match="does not match TS\\[frame"):
        eval_node(reject_instruments, [pl.DataFrame({"name": ["swap"]})])


def test_dispatch_preserves_python_structured_parent_through_multiple_inheritance():
    @dataclass(frozen=True)
    class Animal:
        name: str

    @dataclass(frozen=True)
    class Tagged:
        tag: int

    @dataclass(frozen=True)
    class Dog(Tagged, Animal):
        pass

    @dispatch
    def sound(animal: TS[Animal]) -> TS[str]:
        return "default"

    @graph(overloads=sound)
    def dog_sound(animal: TS[Dog]) -> TS[str]:
        return "woof"

    @graph
    def app(animal: TS[Animal]) -> TS[str]:
        return sound(animal)

    assert eval_node(app, [Dog(name="Fido", tag=1)]) == ["woof"]


def test_compound_scalar_multi_dispatch_does_not_expand_descendant_product():
    class Animal(CompoundScalar): ...

    class Food(CompoundScalar): ...

    class SelectedAnimal(Animal): ...

    class SelectedFood(Food): ...

    animals = tuple(
        type(
            f"DispatchScaleAnimal{i}",
            (Animal,),
            {"__module__": __name__},
        )
        for i in range(256)
    )
    foods = tuple(
        type(
            f"DispatchScaleFood{i}",
            (Food,),
            {"__module__": __name__},
        )
        for i in range(256)
    )

    @dispatch
    def choose(animal: TS[Animal], food: TS[Food]) -> TS[str]:
        return "base"

    @graph(overloads=choose)
    def choose_animal(animal: TS[SelectedAnimal], food: TS[Food]) -> TS[str]:
        return "animal"

    @graph(overloads=choose)
    def choose_both(animal: TS[SelectedAnimal], food: TS[SelectedFood]) -> TS[str]:
        return "both"

    @graph
    def app(animal: TS[Animal], food: TS[Food]) -> TS[str]:
        return choose(animal, food)

    assert eval_node(
        app,
        [animals[-1](), SelectedAnimal(), SelectedAnimal()],
        [foods[-1](), foods[-1](), SelectedFood()],
    ) == ["base", "animal", "both"]


def test_compound_scalar_downcast_rejects_the_wrong_active_leaf():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    class Cat(Animal): ...

    @graph
    def app(animal: TS[Animal]) -> TS[Dog]:
        return downcast_[TS[Dog]](animal)

    with pytest.raises(RuntimeError, match="active Bundle value does not match"):
        eval_node(app, [Cat()])


def test_empty_compound_scalar_downcast_records_present_and_silent_cycles():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    @graph
    def app(animal: TS[Animal]) -> TS[Dog]:
        return downcast_[TS[Dog]](animal)

    samples = [Dog(), None, Dog()]
    result = eval_node(app, samples)
    assert len(result) == len(samples)
    assert isinstance(result[0], Dog)
    assert result[1] is None
    assert isinstance(result[2], Dog)


def test_compound_scalar_downcast_accepts_compatible_and_output_selected_syntax():
    @dataclass(frozen=True)
    class Animal(CompoundScalar):
        identifier: int

    @dataclass(frozen=True)
    class Dog(Animal):
        sound: str

    @graph
    def positional(animal: TS[Animal]) -> TS[Dog]:
        return downcast_(Dog, animal)

    @graph
    def keyword(animal: TS[Animal]) -> TS[Dog]:
        return downcast_(tp=Dog, ts=animal)

    @graph
    def output_selected(animal: TS[Animal]) -> TS[Dog]:
        return downcast_[TS[Dog]](animal)

    samples = [Dog(identifier=1, sound="woof"), Dog(identifier=2, sound="yip")]
    assert eval_node(positional, samples) == samples
    assert eval_node(keyword, samples) == samples
    assert eval_node(output_selected, samples) == samples
    assert tuple(inspect.signature(downcast_).parameters) == ("tp", "ts")
    assert tuple(inspect.signature(downcast_[TS[Dog]]).parameters) == ("ts",)


def test_downcast_unboxes_a_matching_runtime_typed_object_value():
    @graph
    def app(value: TS[object]) -> TS[tuple[str, str]]:
        return downcast_(tuple[str, str], value)

    assert eval_node(app, [("user@example.com", "token")]) == [
        ("user@example.com", "token")
    ]


def test_downcast_rejects_the_wrong_runtime_type_inside_object_value():
    @graph
    def app(value: TS[object]) -> TS[tuple[str, str]]:
        return downcast_(tuple[str, str], value)

    with pytest.raises(
        RuntimeError,
        match="contained Any value does not match the requested type",
    ):
        eval_node(app, ["not-auth-data"])


def test_downcast_checks_nested_tuple_shapes_inside_object_values():
    @graph
    def app(value: TS[object]) -> TS[tuple[tuple[str, str], ...]]:
        return downcast_(tuple[tuple[str, str], ...], value)

    value = (("first", "one"), ("second", "two"))
    assert eval_node(app, [value]) == [value]

    with pytest.raises(
        RuntimeError,
        match="contained Any value does not match the requested type",
    ):
        eval_node(app, [(("valid", "pair"), ("too", "many", "values"))])


def test_convert_retains_checked_compound_scalar_downcast_compatibility():
    @dataclass(frozen=True)
    class Animal(CompoundScalar):
        identifier: int

    @dataclass(frozen=True)
    class Dog(Animal):
        sound: str

    @dataclass(frozen=True)
    class Cat(Animal):
        lives: int

    @graph
    def app(animal: TS[Animal]) -> TS[Dog]:
        return convert[TS[Dog]](animal)

    dog = Dog(identifier=1, sound="woof")
    assert eval_node(app, [dog]) == [dog]
    with pytest.raises(RuntimeError, match="active Bundle value does not match"):
        eval_node(app, [Cat(identifier=2, lives=9)])


def test_compound_scalar_reference_downcast_uses_the_native_reference_operator():
    class Animal(CompoundScalar): ...

    class Dog(Animal): ...

    class Puppy(Dog): ...

    @graph
    def app(animal: TS[Animal]) -> TS[Dog]:
        return downcast_ref(Dog, animal)

    samples = [Dog(), Puppy()]
    assert [type(value) for value in eval_node(app, samples)] == [Dog, Puppy]
    assert [type(value) for value in eval_node(app, samples, __elide__=True)] == [Dog, Puppy]
