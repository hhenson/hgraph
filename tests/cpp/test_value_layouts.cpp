// One schema has several memory layouts: the canonical one, that of a graph,
// and one for each generation of a class hierarchy (hgraph#2665). Equality,
// order, hash and lookup go by the schema and the values, never by the layout.

#include <catch2/catch_test_macros.hpp>

#include <hgraph/runtime/global_state.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/registry_reset.h>
#include <hgraph/types/value/any_ops.h>
#include <hgraph/types/value/key_conversion.h>
#include <hgraph/types/value/mutable_container_ops.h>
#include <hgraph/types/value/shared_value_pool.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/value_hash.h>

#include "../../src/hgraph/types/wiring_scalar_comparison.h"

#include <atomic>
#include <compare>
#include <deque>
#include <functional>
#include <memory>
#include <new>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;

    /** Rate has the subclass NamedRate, and Holder(rate: Rate) has the subclass
        NamedHolder. ``second`` was taken after another subclass of each. */
    struct Generations
    {
        TypeRegistry                                  &registry{TypeRegistry::instance()};
        const ValueTypeMetaData                       *number{scalar_descriptor<Float>::value_meta()};
        const ValueTypeMetaData                       *rate{};
        const ValueTypeMetaData                       *named_rate{};
        const ValueTypeMetaData                       *late_rate{};
        const ValueTypeMetaData                       *holder{};
        const ValueTypeMetaData                       *env{};
        std::shared_ptr<const TypeRealizationSnapshot> first{};
        std::shared_ptr<const TypeRealizationSnapshot> second{};

        Generations()
        {
            static std::atomic<int> count{0};
            const std::string       scope = "tests.value_layouts" + std::to_string(++count);
            rate       = registry.bundle(scope, "Rate", {{"n", number}});
            named_rate = registry.bundle(scope, "NamedRate", {{"n", number}, {"m", number}}, {rate});
            holder     = registry.bundle(scope, "Holder", {{"rate", rate}});
            registry.bundle(scope, "NamedHolder", {{"rate", rate}, {"m", number}}, {holder});
            env   = registry.bundle(scope, "Env", {{"holder", holder}});
            first = TypeRealizationSnapshot::capture(registry);
            // Wider than the others, so that the layout really changes.
            late_rate = registry.bundle(
                scope, "LateRate", {{"n", number}, {"a", number}, {"b", number}, {"c", number}}, {rate});
            registry.bundle(scope, "LateHolder",
                            {{"rate", rate}, {"a", number}, {"b", number}, {"c", number}}, {holder});
            second = TypeRealizationSnapshot::capture(registry);
        }

        [[nodiscard]] static Value in(const ValueTypeRef &type, const Value &source)
        {
            Value result{type};
            type.ops_ref().copy_assign_from(type, const_cast<void *>(result.view().data()), source.binding(),
                                            source.view().data());
            return result;
        }
        [[nodiscard]] static Value plain(const ValueTypeMetaData *schema, double n)
        {
            BundleBuilder builder{ValuePlanFactory::instance().type_for(schema)};
            builder.set("n", Value{Float{n}});
            return builder.build();
        }
        [[nodiscard]] Value rate_in(const TypeRealizationSnapshot &snapshot, const Value &source) const
        {
            return in(snapshot.type_for(rate), source);
        }
        [[nodiscard]] Value holder_in(const TypeRealizationSnapshot &snapshot, const Value &source) const
        {
            BundleBuilder builder{snapshot.exact_type_for(holder)};
            builder.set("rate", source.view());
            return in(snapshot.type_for(holder), builder.build());
        }
        [[nodiscard]] Value env_in(const TypeRealizationSnapshot &snapshot, const Value &source) const
        {
            BundleBuilder builder{snapshot.type_for(env)};
            builder.set("holder", holder_in(snapshot, source).view());
            return builder.build();
        }
    };

    /** One element of a container, whatever ``makes`` puts around the rate. */
    struct Shape
    {
        const char                                                                                 *name;
        std::function<Value(const Generations &, const TypeRealizationSnapshot &, const Value &)> make;
    };

    [[nodiscard]] std::vector<Shape> shapes()
    {
        const auto env = [](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
            return types.env_in(snapshot, rate);
        };
        return {
            {"class with a subclass",
             [](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
                 return types.rate_in(snapshot, rate);
             }},
            {"field of a field", env},
            {"list",
             [env](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
                 const Value item = env(types, snapshot, rate);
                 ListBuilder builder{item.binding()};
                 builder.push_back(item.view());
                 return builder.build();
             }},
            {"cyclic buffer",
             [env](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
                 const Value item = env(types, snapshot, rate);
                 CyclicBufferBuilder builder{item.binding(), 2};
                 builder.push_back(item.view());
                 return builder.build();
             }},
            {"queue",
             [env](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
                 const Value item = env(types, snapshot, rate);
                 QueueBuilder builder{item.binding()};
                 builder.push(item.view());
                 return builder.build();
             }},
            {"set",
             [env](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
                 const Value item = env(types, snapshot, rate);
                 SetBuilder  builder{item.binding()};
                 builder.insert(item.view());
                 return builder.build();
             }},
            {"map key",
             [env](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
                 const Value item = env(types, snapshot, rate), one{Float{1.0}};
                 MapBuilder  builder{item.binding(), one.binding()};
                 builder.set_item(item.view(), one.view());
                 return builder.build();
             }},
            {"map value",
             [env](const Generations &types, const TypeRealizationSnapshot &snapshot, const Value &rate) {
                 const Value item = env(types, snapshot, rate), one{Float{1.0}};
                 MapBuilder  builder{one.binding(), item.binding()};
                 builder.set_item(one.view(), item.view());
                 return builder.build();
             }},
        };
    }
}  // namespace

TEST_CASE("value layouts: equality, order and hash of one value do not depend on when it was built (hgraph#2665)")
{
    const Generations types;
    REQUIRE(types.first->type_for(types.env) != types.second->type_for(types.env));

    for (const auto &shape : shapes())
    {
        for (const auto *schema : {types.rate, types.named_rate})
        {
            CAPTURE(shape.name, schema->name());
            const Value one    = types.plain(schema, 3.0), two = types.plain(schema, 4.0);
            const Value before = shape.make(types, *types.first, one);
            const Value after  = shape.make(types, *types.second, one);
            const Value other  = shape.make(types, *types.second, two);
            REQUIRE(before.schema() == after.schema());
            REQUIRE(before.binding() != after.binding());

            // A field in a flat outer bundle can hold compact storage
            // populated under another snapshot. Exercise that ops entry too.
            if (before.view().is_list() || before.view().is_queue() || before.view().is_cyclic_buffer() ||
                before.view().is_set() || before.view().is_map())
            {
                const auto &ops = before.binding().ops_ref();
                CHECK(ops.equals(before.view().data(), after.view().data()));
                CHECK_FALSE(ops.equals(before.view().data(), other.view().data()));
                CHECK(ops.compare(before.view().data(), after.view().data()) == std::partial_ordering::equivalent);
            }
            CHECK(before.view().equals(after.view()));
            CHECK(after.view().equals(before.view()));
            CHECK(before.view().hash() == after.view().hash());
            CHECK_FALSE(before.view().equals(other.view()));
            CHECK_FALSE(other.view().equals(before.view()));
            // As two values in one layout compare, so do two in different ones.
            const Value again = shape.make(types, *types.first, two);
            CHECK(before.view().compare(after.view()) == before.view().compare(before.view()));
            CHECK(before.view().compare(other.view()) == before.view().compare(again.view()));
            CHECK(other.view().compare(before.view()) == again.view().compare(before.view()));
        }
        // A subclass value is no value of its base, in one layout or in two.
        const Value base = shape.make(types, *types.first, types.plain(types.rate, 3.0));
        const Value leaf = shape.make(types, *types.second, types.plain(types.named_rate, 3.0));
        CAPTURE(shape.name);
        CHECK_FALSE(base.view().equals(leaf.view()));
        CHECK_FALSE(leaf.view().equals(base.view()));
    }
}

TEST_CASE("value layouts: a set or map in another order and layout is the same one (hgraph#2665)")
{
    const Generations types;
    const auto        build = [&](const TypeRealizationSnapshot &snapshot, std::vector<double> members, bool map) {
        const auto  binding = snapshot.type_for(types.env);
        const Value one{Float{1.0}};
        if (map)
        {
            MapBuilder builder{binding, one.binding()};
            for (const double n : members)
            {
                builder.set_item(types.env_in(snapshot, types.plain(types.rate, n)).view(), Value{Float{n * 2}}.view());
            }
            return builder.build();
        }
        SetBuilder builder{binding};
        for (const double n : members) { builder.insert(types.env_in(snapshot, types.plain(types.rate, n)).view()); }
        return builder.build();
    };
    for (const bool map : {false, true})
    {
        CAPTURE(map);
        const Value before = build(*types.first, {1, 2, 3, 4}, map);
        const Value after  = build(*types.second, {4, 1, 3, 2}, map);
        CHECK(before.view().equals(after.view()));
        CHECK(after.view().equals(before.view()));
        CHECK(before.view().hash() == after.view().hash());
        CHECK_FALSE(before.view().equals(build(*types.second, {4, 1, 3, 5}, map).view()));
        CHECK_FALSE(before.view().equals(build(*types.second, {4, 1, 3}, map).view()));
    }
}

TEST_CASE("value layouts: a lookup finds a key in whatever layout it is (hgraph#2665)")
{
    const Generations types;
    const auto        key = [&](const TypeRealizationSnapshot &snapshot, const ValueTypeMetaData *schema, double n) {
        return types.rate_in(snapshot, types.plain(schema, n));
    };
    const Value stored = key(*types.first, types.named_rate, 3.0);
    const Value same   = key(*types.second, types.named_rate, 3.0);
    const Value other  = key(*types.second, types.named_rate, 4.0);
    // The layout of the first snapshot has no place for it.
    const Value late = key(*types.second, types.late_rate, 3.0);
    const Value five{Float{5.0}};

    SetBuilder set_builder{stored.binding()};
    set_builder.insert(stored.view());
    const Value set = set_builder.build();
    CHECK(set.view().as_set().contains(same.view()));
    CHECK_FALSE(set.view().as_set().contains(other.view()));
    CHECK_FALSE(set.view().as_set().contains(late.view()));
    CHECK_FALSE(set.view().as_set().contains(five.view()));

    MapBuilder map_builder{stored.binding(), five.binding()};
    map_builder.set_item(stored.view(), five.view());
    const Value map = map_builder.build();
    CHECK(map.view().as_map().contains(same.view()));
    CHECK(map.view().as_map().at(same.view()).checked_as<Float>() == 5.0);
    CHECK_THROWS_AS(map.view().as_map().at(other.view()), std::out_of_range);
    CHECK_FALSE(map.view().as_map().contains(late.view()));
    CHECK_THROWS_AS(map.view().as_map().at(late.view()), std::out_of_range);
    CHECK_THROWS_AS(map.view().as_map().at(five.view()), std::out_of_range);

    Value mutable_set{mutable_set_type(stored.binding())};
    CHECK(mutable_set.as_set().begin_mutation().add(stored.view()));
    CHECK(mutable_set.view().as_set().contains(same.view()));
    CHECK_FALSE(mutable_set.view().as_set().contains(late.view()));
}

TEST_CASE("value layouts: compact and mutable sets order unequal sizes alike (hgraph#2665)")
{
    const Generations types;
    const auto make = [&](const TypeRealizationSnapshot &snapshot, int size, bool compact) {
        const auto binding = snapshot.type_for(types.rate);
        SetBuilder builder{binding};
        Value set{mutable_set_type(binding)};
        for (int n = 0; n < size; ++n)
        {
            const Value item = types.rate_in(snapshot, types.plain(types.rate, n));
            if (compact) { builder.insert(item.view()); }
            else { REQUIRE(set.as_set().begin_mutation().add(item.view())); }
        }
        return compact ? builder.build() : std::move(set);
    };
    for (bool left : {false, true})
    {
        const Value one = make(*types.first, 1, left);
        for (bool right : {false, true})
        {
            for (const auto *snapshot : {types.first.get(), types.second.get()})
            {
                const Value two = make(*snapshot, 2, right);
                CHECK(one.compare(two) == std::partial_ordering::less);
                CHECK(two.compare(one) == std::partial_ordering::greater);
            }
        }
    }
}

TEST_CASE("value layouts: mutable map key sets order unequal sizes across snapshots (hgraph#2665)")
{
    const Generations types;
    const Value       number{Float{0.0}};
    const auto make = [&](const TypeRealizationSnapshot &snapshot, int size) {
        Value map{mutable_map_type(snapshot.type_for(types.rate), number.binding())};
        for (int n = 0; n < size; ++n)
        {
            const Value key = types.rate_in(snapshot, types.plain(types.rate, n));
            map.as_map().begin_mutation().set_item(key.view(), number.view());
        }
        return map;
    };
    const Value one = make(*types.first, 1);
    const auto  a   = one.view().as_map().key_set();
    for (const auto *snapshot : {types.first.get(), types.second.get()})
    {
        const Value two = make(*snapshot, 2);
        const auto  b   = two.view().as_map().key_set();
        CHECK(a.compare(b) == std::partial_ordering::less);
        CHECK(b.compare(a) == std::partial_ordering::greater);
    }
}

TEST_CASE("value layouts: only a key that the layout cannot hold is absent, any other failure is thrown (hgraph#2665)")
{
    const Generations types;
    const Value       stored = types.rate_in(*types.first, types.plain(types.named_rate, 3.0));
    const Value       key    = types.rate_in(*types.second, types.plain(types.named_rate, 3.0));

    ConvertedKeyView found;
    CHECK(try_convert_key_for_lookup(found, stored.binding(), key.view()));
    CHECK(found.view.equals(stored.view()));

    const Value      late = types.rate_in(*types.second, types.plain(types.late_rate, 3.0));
    ConvertedKeyView absent;
    CHECK_FALSE(try_convert_key_for_lookup(absent, stored.binding(), late.view()));
    ConvertedKeyView refused;
    CHECK_THROWS_AS(convert_key(refused, stored.binding(), late.view()), UnrepresentableValue);

    const auto failing = [&](auto copy) {
        // The interned type refers to its operations for good.
        static std::deque<ValueOps> kept;
        ValueOps                   &ops = kept.emplace_back(stored.binding().ops_ref());
        ops.accepts_source_impl   = [](const void *, ValueTypeRef, ValueTypeRef) noexcept { return true; };
        ops.copy_assign_from_impl = copy;
        return intern_value_type(*stored.schema(), *stored.binding().plan(), ops);
    };
    const auto no_memory = failing([](const void *, ValueTypeRef, void *, ValueTypeRef, const void *) { throw std::bad_alloc{}; });
    const auto invalid   = failing(
        [](const void *, ValueTypeRef, void *, ValueTypeRef, const void *) { throw std::invalid_argument{"another failure"}; });
    ConvertedKeyView unused;
    CHECK_THROWS_AS(try_convert_key_for_lookup(unused, no_memory, key.view()), std::bad_alloc);
    ConvertedKeyView unused_too;
    CHECK_THROWS_AS(try_convert_key_for_lookup(unused_too, invalid, key.view()), std::invalid_argument);
}

TEST_CASE("value layouts: a container key with an element that the layout cannot hold is absent (hgraph#2665)")
{
    const Generations types;
    // ``tuple[LateRate, ...]`` is a ``tuple[Rate, ...]``. Its element is stored as
    // the exact class, which the layout of the first snapshot has no place for.
    const auto row = [&](const Value &item) {
        ListBuilder builder{item.binding(), *types.registry.list(item.schema(), 0, true)};
        builder.push_back(item.view());
        return builder.build();
    };
    const auto buffer = [](const Value &item) {
        CyclicBufferBuilder builder{item.binding(), 2};
        builder.push_back(item.view());
        return builder.build();
    };
    const Value rate = types.rate_in(*types.first, types.plain(types.named_rate, 3.0));
    const Value same = types.rate_in(*types.second, types.plain(types.named_rate, 3.0));
    const Value late = types.plain(types.late_rate, 3.0);
    const Value five{Float{5.0}};

    const auto check = [&](const Value &stored, const Value &found, const Value &absent) {
        SetBuilder set_builder{stored.binding()};
        set_builder.insert(stored.view());
        const Value set = set_builder.build();
        CHECK(set.view().as_set().contains(found.view()));
        CHECK_FALSE(set.view().as_set().contains(absent.view()));

        MapBuilder map_builder{stored.binding(), five.binding()};
        map_builder.set_item(stored.view(), five.view());
        const Value map = map_builder.build();
        CHECK(map.view().as_map().at(found.view()).checked_as<Float>() == 5.0);
        CHECK_FALSE(map.view().as_map().contains(absent.view()));
        CHECK_THROWS_AS(map.view().as_map().at(absent.view()), std::out_of_range);

        // An insertion converts its key like this, and must not lose it.
        ConvertedKeyView refused;
        CHECK_THROWS_AS(convert_key(refused, stored.binding(), absent.view()), UnrepresentableValue);
    };
    check(row(rate), row(same), row(late));
    check(buffer(rate), buffer(same), buffer(types.rate_in(*types.second, late)));

    // Also where the buffer is full and the element would replace the oldest.
    CyclicBufferBuilder full{rate.binding(), 1};
    full.push_back(rate.view());
    CHECK_THROWS_AS(full.push_back(late.view()), UnrepresentableValue);
    ListBuilder list{rate.binding()};
    CHECK_THROWS_AS(list.push_back(late.view()), UnrepresentableValue);
    CHECK_THROWS_AS(list.push_back(types.plain(types.late_rate, 3.0)), UnrepresentableValue);
}

TEST_CASE("value layouts: keys of two schemas with equal fields are neither equal nor looked up in each other (hgraph#2665)")
{
    const Generations types;
    const auto *named   = types.registry.bundle("tests.value_layouts", "NamedKey", {{"x", types.number}});
    const auto *unnamed = types.registry.un_named_bundle({{"x", types.number}});
    const auto  key     = [](const ValueTypeMetaData *schema) {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema)};
        builder.set("x", Value{Float{1.0}});
        return builder.build();
    };
    const Value one = key(named), other = key(unnamed), number{Float{0.0}};
    REQUIRE(one.view().equals(other.view()));

    const auto map = [&](const Value &item) {
        MapBuilder builder{item.binding(), number.binding()};
        builder.set_item(item.view(), number.view());
        return builder.build();
    };
    const auto set = [](const Value &item) {
        SetBuilder builder{item.binding()};
        builder.insert(item.view());
        return builder.build();
    };
    const auto boxed = [](const Value &item) {
        Value any{ValuePlanFactory::instance().type_for(TypeRegistry::instance().any())};
        any.as_any().begin_mutation().set(item.view());
        return any;
    };
    const wiring_detail::ScalarComparison scalars;
    CHECK(scalars.equal(boxed(one), boxed(key(named))));
    for (const auto &[left, right] : {std::pair{&one, &other}, std::pair{&other, &one}})
    {
        // Structurally equivalent empty collections have no keys to match.
        const Value left_set  = SetBuilder{left->binding()}.build();
        const Value right_set = SetBuilder{right->binding()}.build();
        const Value left_map  = MapBuilder{left->binding(), number.binding()}.build();
        const Value right_map = MapBuilder{right->binding(), number.binding()}.build();
        CHECK(left_set.view().equals(right_set.view()));
        CHECK(left_set.view().hash() == right_set.view().hash());
        CHECK(left_map.view().equals(right_map.view()));
        CHECK(left_map.view().hash() == right_map.view().hash());

        CHECK_FALSE(map(*left).view().equals(map(*right).view()));
        CHECK_FALSE(set(*left).view().equals(set(*right).view()));
        CHECK_FALSE(scalars.equal(map(*left), map(*right)));
        CHECK_FALSE(scalars.equal(set(*left), set(*right)));
        CHECK_FALSE(scalars.equal(boxed(*left), boxed(*right)));
    }
}

TEST_CASE("value layouts: wiring compares equal scalars field by field in any two layouts (hgraph#2665)")
{
    const Generations                      types;
    const wiring_detail::ScalarComparison scalars;
    for (const auto &shape : shapes())
    {
        for (const auto *schema : {types.rate, types.named_rate})
        {
            CAPTURE(shape.name, schema->name());
            const auto in = [&](const TypeRealizationSnapshot &snapshot, double n) {
                return shape.make(types, snapshot, types.plain(schema, n));
            };
            CHECK(scalars.equal(in(*types.first, 3.0), in(*types.second, 3.0)));
            // Equal values, but the sign of a zero is seen by a node.
            CHECK(scalars.equal(in(*types.first, 0.0), in(*types.second, 0.0)));
            CHECK_FALSE(scalars.equal(in(*types.first, 0.0), in(*types.first, -0.0)));
            CHECK_FALSE(scalars.equal(in(*types.first, 0.0), in(*types.second, -0.0)));
        }
    }
}

TEST_CASE("value layouts: scalar_type_for gives every named Bundle one eternal open handle (hgraph#2665)")
{
    auto &registry = TypeRegistry::instance();
    auto &factory  = ValuePlanFactory::instance();
    const auto *number = scalar_descriptor<Float>::value_meta();
    static std::atomic<int> counter{0};
    const std::string       scope = "tests.scalar_type_for.open" + std::to_string(++counter);

    const auto *rate   = registry.bundle(scope, "Rate", {{"n", number}});
    const auto *holder = registry.bundle(scope, "Holder", {{"rate", rate}});
    const auto *unnamed = registry.un_named_bundle({{"rate", rate}});

    // Before any subclass exists, named native Bundles already get an 8-byte
    // open handle, while exact_scalar_type_for reuses canonical type_for when
    // no field differs. Unnamed structural Bundles stay inline composites.
    const auto open_rate_before   = factory.scalar_type_for(rate);
    const auto open_holder_before = factory.scalar_type_for(holder);
    const auto scalar_unnamed     = factory.scalar_type_for(unnamed);
    REQUIRE(open_rate_before != factory.type_for(rate));
    CHECK(open_rate_before.checked_plan().layout.size == sizeof(void *));
    CHECK(open_holder_before.checked_plan().layout.size == sizeof(void *));
    CHECK(factory.exact_scalar_type_for(rate) == factory.type_for(rate));
    CHECK(factory.exact_scalar_type_for(holder) != factory.type_for(holder));
    CHECK(scalar_unnamed.checked_plan().is_composite());

    // Default-constructed open Bundle makes no heap allocation, yet reads,
    // hashes, compares and projects identically to an explicit unset Bundle.
    const Value default_open{open_rate_before};
    const Value default_canonical{factory.type_for(rate)};
    CHECK(default_open.binding().ops_ref().dynamic_storage_metrics(default_open.view().data()).live_bytes == 0);
    CHECK(default_open.view().concrete().schema() == rate);
    CHECK(default_open.view().equals(default_canonical.view()));
    CHECK(default_canonical.view().equals(default_open.view()));
    CHECK(default_open.view().hash() == default_canonical.view().hash());
    CHECK(default_open.view().compare(default_canonical.view()) == std::partial_ordering::equivalent);
    CHECK(default_open.view().as_bundle().size() == 1);
    CHECK_FALSE(default_open.view().as_bundle().at(0).has_value());

    // Mutating a default-constructed open Bundle allocates its concrete payload.
    Value allocated_unset{open_rate_before};
    allocated_unset.as_bundle().begin_mutation().at(0).checked_mutable_as<Float>() = 5.0;
    CHECK(allocated_unset.binding().ops_ref().dynamic_storage_metrics(allocated_unset.view().data()).live_bytes > 0);
    CHECK(allocated_unset.view().as_bundle().at(0).checked_as<Float>() == 5.0);
    const auto *open_indexed = checked_value_ops<IndexedValueOps>(allocated_unset.binding(), "open Bundle");
    REQUIRE(open_indexed->clear_element != nullptr);
    open_indexed->clear_element(open_indexed->context, allocated_unset.view().begin_mutation().mutable_data(), 0);
    CHECK(allocated_unset.view().equals(default_open.view()));
    CHECK(allocated_unset.view().hash() == default_open.view().hash());

    // Registering subclasses later must never change scalar_type_for.
    const auto *named_rate = registry.bundle(scope, "NamedRate", {{"n", number}, {"m", number}}, {rate});
    const auto *late_rate  = registry.bundle(scope, "LateRate", {{"n", number}, {"a", number}, {"b", number}}, {rate});
    CHECK(factory.scalar_type_for(rate) == open_rate_before);
    CHECK(factory.scalar_type_for(holder) == open_holder_before);

    // Open handle holds base, subclass, and late subclass cleanly, outside shared_value_pool.
    const auto pool_before = shared_value_pool_metrics();
    {
        BundleBuilder named_builder{factory.exact_scalar_type_for(named_rate)};
        named_builder.set("n", Value{Float{3.0}});
        named_builder.set("m", Value{Float{4.0}});
        const Value exact_named = named_builder.build();

        BundleBuilder late_builder{factory.exact_scalar_type_for(late_rate)};
        late_builder.set("n", Value{Float{3.0}});
        late_builder.set("a", Value{Float{7.0}});
        late_builder.set("b", Value{Float{8.0}});
        const Value exact_late = late_builder.build();

        Value open_named{open_rate_before};
        open_rate_before.ops_ref().copy_assign_from(
            open_rate_before, const_cast<void *>(open_named.view().data()),
            exact_named.binding(), exact_named.view().data());
        CHECK(open_named.view().concrete().schema() == named_rate);
        CHECK(open_named.view().equals(exact_named.view()));
        CHECK(open_named.view().hash() == exact_named.view().hash());

        Value open_late{open_rate_before};
        open_rate_before.ops_ref().copy_assign_from(
            open_rate_before, const_cast<void *>(open_late.view().data()),
            exact_late.binding(), exact_late.view().data());
        CHECK(open_late.view().concrete().schema() == late_rate);
        CHECK_FALSE(open_named.view().equals(open_late.view()));
        CHECK(open_named.view().compare(open_late.view()) == std::partial_ordering::unordered);

        // Copy & move preserve deep independent ownership (no shared pool usage).
        Value copy_late{open_late};
        CHECK(copy_late.view().equals(open_late.view()));
        copy_late.view().begin_mutation().concrete().as_bundle().begin_mutation().at("a").checked_mutable_as<Float>() =
            99.0;
        CHECK(open_late.view().concrete().as_bundle().at("a").checked_as<Float>() == 7.0);
        CHECK(copy_late.view().concrete().as_bundle().at("a").checked_as<Float>() == 99.0);

        const auto pool_during = shared_value_pool_metrics();
        CHECK(pool_during.live_values == pool_before.live_values);
    }

    // Abstract named Bundle can be default-constructed before any subclass exists.
    const auto *abstract_base = registry.bundle(scope, "AbstractBase", {{"n", number}}, {}, true);
    const auto open_abstract  = factory.scalar_type_for(abstract_base);
    Value empty_abstract{open_abstract};
    CHECK(empty_abstract.view().concrete().binding() == open_abstract);
    const auto *impl_leaf = registry.bundle(scope, "ImplLeaf", {{"n", number}, {"k", number}}, {abstract_base});
    BundleBuilder leaf_builder{factory.exact_scalar_type_for(impl_leaf)};
    leaf_builder.set("n", Value{Float{11.0}});
    leaf_builder.set("k", Value{Float{12.0}});
    const Value leaf_val = leaf_builder.build();
    open_abstract.ops_ref().copy_assign_from(
        open_abstract, const_cast<void *>(empty_abstract.view().data()),
        leaf_val.binding(), leaf_val.view().data());
    CHECK(empty_abstract.view().concrete().schema() == impl_leaf);
    CHECK(empty_abstract.view().concrete().as_bundle().at("k").checked_as<Float>() == 12.0);
}

TEST_CASE("value layouts: multi-level OpenBundle unwraps into inline and pooled closed Unions (hgraph#2665)")
{
    auto &registry     = TypeRegistry::instance();
    auto &factory      = ValuePlanFactory::instance();
    const auto *number = scalar_descriptor<Float>::value_meta();
    static std::atomic<int> counter{0};
    const std::string       scope = "tests.scalar_type_for.multilevel" + std::to_string(++counter);

    const auto *base = registry.bundle(scope, "Base", {{"n", number}});
    const auto *mid  = registry.bundle(scope, "Mid", {{"n", number}, {"m", number}}, {base});
    const auto *grand = registry.bundle(scope, "Grand",
                                        {{"n", number}, {"m", number}, {"a", number}, {"b", number},
                                         {"c", number}, {"d", number}, {"e", number}},
                                        {mid});
    const auto *abs_mid = registry.bundle(scope, "AbsMid", {{"n", number}}, {base}, true);
    const auto *abs_leaf = registry.bundle(scope, "AbsLeaf", {{"n", number}, {"z", number}}, {abs_mid});

    const auto inline_snap = TypeRealizationSnapshot::capture(registry);
    const auto pooled_snap = TypeRealizationSnapshot::capture(
        registry, TypeRealizationOptions{.polymorphic_compound_storage = PolymorphicCompoundStoragePolicy::Pooled});
    REQUIRE(inline_snap->inspect(base).representation == GraphValueRepresentation::InlineUnion);
    REQUIRE(pooled_snap->inspect(base).representation == GraphValueRepresentation::PooledUnion);

    // Subclass registered after snapshot capture must be rejected as UnrepresentableValue.
    const auto *late_grand = registry.bundle(scope, "LateGrand", {{"n", number}, {"m", number}, {"x", number}}, {mid});

    const auto make_open = [&](const ValueTypeMetaData *declared, const ValueTypeMetaData *concrete, double n,
                               const char *extra_field, double extra_val) {
        BundleBuilder builder{factory.exact_scalar_type_for(concrete)};
        builder.set("n", Value{Float{n}});
        if (extra_field != nullptr) { builder.set(extra_field, Value{Float{extra_val}}); }
        const Value exact = builder.build();
        const auto open_type = factory.scalar_type_for(declared);
        Value open{open_type};
        open_type.ops_ref().copy_assign_from(
            open_type, const_cast<void *>(open.view().data()), exact.binding(), exact.view().data());
        return open;
    };

    for (const auto *snap : {inline_snap.get(), pooled_snap.get()})
    {
        const auto graph_base = snap->graph_type_for(base);
        Value::storage_type slot{*graph_base.record()};

        // Copy & move OpenBundle(Mid) holding Grand into UnionEntry(Base) / PooledUnionEntry(Base).
        const Value open_mid_copy = make_open(mid, grand, 1.0, "e", 42.0);
        graph_base.ops_ref().copy_assign_from(
            graph_base, slot.data(), open_mid_copy.binding(), open_mid_copy.view().data());
        CHECK(ValueView{graph_base, slot.data()}.concrete().schema() == grand);
        CHECK(ValueView{graph_base, slot.data()}.concrete().as_bundle().at("e").checked_as<Float>() == 42.0);
        CHECK(ValueView{graph_base, slot.data()}.equals(open_mid_copy.view()));

        Value open_mid_move = make_open(mid, grand, 2.0, "e", 43.0);
        graph_base.ops_ref().move_assign_from(
            graph_base, slot.data(), open_mid_move.binding(), const_cast<void *>(open_mid_move.view().data()));
        CHECK(ValueView{graph_base, slot.data()}.concrete().schema() == grand);
        CHECK(ValueView{graph_base, slot.data()}.concrete().as_bundle().at("e").checked_as<Float>() == 43.0);

        // Copy OpenBundle(AbsMid) holding AbsLeaf into UnionEntry(Base) / PooledUnionEntry(Base).
        const Value open_abs = make_open(abs_mid, abs_leaf, 3.0, "z", 99.0);
        graph_base.ops_ref().copy_assign_from(
            graph_base, slot.data(), open_abs.binding(), open_abs.view().data());
        CHECK(ValueView{graph_base, slot.data()}.concrete().schema() == abs_leaf);
        CHECK(ValueView{graph_base, slot.data()}.concrete().as_bundle().at("z").checked_as<Float>() == 99.0);

        // LateGrand outside snapshot throws UnrepresentableValue (both copy and move).
        Value open_late = make_open(mid, late_grand, 4.0, "x", 7.0);
        CHECK_THROWS_AS(graph_base.ops_ref().copy_assign_from(
                            graph_base, slot.data(), open_late.binding(), open_late.view().data()),
                        UnrepresentableValue);
        CHECK_THROWS_AS(graph_base.ops_ref().move_assign_from(
                            graph_base, slot.data(), open_late.binding(),
                            const_cast<void *>(open_late.view().data())),
                        UnrepresentableValue);
    }
}

TEST_CASE("value layouts: scalar_type_for preserves subclasses across recursive Owned and Shared edges (hgraph#2665)")
{
    auto &registry     = TypeRegistry::instance();
    auto &factory      = ValuePlanFactory::instance();
    const auto *number = scalar_descriptor<Float>::value_meta();
    static std::atomic<int> counter{0};
    const std::string       scope = "tests.scalar_type_for.recursive" + std::to_string(++counter);

    // Owned recursive edge: Tree(n, child: Owned[Tree]) and NamedTree(Tree, tag)
    const auto *tree       = registry.recursive_bundle(scope, "Tree", {{"n", number}, {"child", nullptr}});
    const auto *owned_tree = registry.owned(tree);
    const auto *named_tree = registry.bundle(scope, "NamedTree", {{"n", number}, {"child", owned_tree}, {"tag", number}},
                                             {tree});

    REQUIRE(active_type_realization() == nullptr);
    const auto scalar_tree       = factory.scalar_type_for(tree);
    const auto scalar_owned_tree = factory.scalar_type_for(owned_tree);
    CHECK(scalar_owned_tree != factory.type_for(owned_tree));

    // Build NamedTree(2, nullptr, 9) inside scalar_owned_tree, then Tree(1, child).
    BundleBuilder leaf_builder{factory.exact_scalar_type_for(named_tree)};
    leaf_builder.set("n", Value{Float{2.0}});
    leaf_builder.set("tag", Value{Float{9.0}});
    const Value leaf_exact = leaf_builder.build();

    Value scalar_child{scalar_owned_tree};
    scalar_owned_tree.ops_ref().copy_assign_from(
        scalar_owned_tree, const_cast<void *>(scalar_child.view().data()),
        leaf_exact.binding(), leaf_exact.view().data());
    CHECK(scalar_child.view().concrete().schema() == named_tree);

    BundleBuilder root_builder{factory.exact_scalar_type_for(tree)};
    root_builder.set("n", Value{Float{1.0}});
    root_builder.set("child", scalar_child.view());
    const Value root_exact = root_builder.build();
    Value scalar_root{scalar_tree};
    scalar_tree.ops_ref().copy_assign_from(
        scalar_tree, const_cast<void *>(scalar_root.view().data()),
        root_exact.binding(), root_exact.view().data());

    CHECK(scalar_root.view().concrete().schema() == tree);
    const auto child_view = scalar_root.view().as_bundle().at("child");
    CHECK(child_view.concrete().schema() == named_tree);
    CHECK(child_view.concrete().as_bundle().at("tag").checked_as<Float>() == 9.0);

    // Cross-domain copy into a graph snapshot (including null leaf child edge).
    const auto snap = TypeRealizationSnapshot::capture(registry);
    {
        TypeRealizationScope scope_guard{snap.get()};
        const auto snap_tree = snap->type_for(tree);
        Value graph_root{snap_tree};
        snap_tree.ops_ref().copy_assign_from(
            snap_tree, const_cast<void *>(graph_root.view().data()),
            scalar_root.binding(), scalar_root.view().data());
        CHECK(graph_root.view().equals(scalar_root.view()));
        CHECK(graph_root.view().as_bundle().at("child").concrete().schema() == named_tree);
        CHECK(graph_root.view().as_bundle().at("child").concrete().as_bundle().at("tag").checked_as<Float>() == 9.0);
    }

    // Shared edge: SharedNode(n) -> NamedSharedNode(n, tag), held via Shared[SharedNode]
    const auto *sbase = registry.bundle(scope, "SharedNode", {{"n", number}});
    const auto *ssub  = registry.bundle(scope, "NamedSharedNode", {{"n", number}, {"tag", number}}, {sbase});
    const auto *shared_sbase = registry.shared(sbase);
    const auto scalar_shared = factory.scalar_type_for(shared_sbase);
    CHECK(scalar_shared != factory.type_for(shared_sbase));

    BundleBuilder ssub_builder{factory.exact_scalar_type_for(ssub)};
    ssub_builder.set("n", Value{Float{5.0}});
    ssub_builder.set("tag", Value{Float{77.0}});
    const Value ssub_exact = ssub_builder.build();

    Value scalar_shared_val{scalar_shared};
    scalar_shared.ops_ref().copy_assign_from(
        scalar_shared, const_cast<void *>(scalar_shared_val.view().data()),
        ssub_exact.binding(), ssub_exact.view().data());
    CHECK(scalar_shared_val.view().concrete().schema() == ssub);
    CHECK(scalar_shared_val.view().concrete().as_bundle().at("tag").checked_as<Float>() == 77.0);

    // Cross-domain copy of Shared[SharedNode] into graph snapshot and back.
    const auto shared_snap = TypeRealizationSnapshot::capture(registry);
    const auto *late_ssub  = registry.bundle(scope, "LateSharedNode", {{"n", number}, {"extra", number}}, {sbase});
    {
        TypeRealizationScope scope_guard{shared_snap.get()};
        const auto graph_shared = shared_snap->type_for(shared_sbase);
        Value graph_shared_val{graph_shared};
        graph_shared.ops_ref().copy_assign_from(
            graph_shared, const_cast<void *>(graph_shared_val.view().data()),
            scalar_shared_val.binding(), scalar_shared_val.view().data());
        CHECK(graph_shared_val.view().concrete().schema() == ssub);
        CHECK(graph_shared_val.view().equals(scalar_shared_val.view()));

        // LateSharedNode outside snapshot throws UnrepresentableValue when copied to graph Shared.
        BundleBuilder late_builder{factory.exact_scalar_type_for(late_ssub)};
        late_builder.set("n", Value{Float{6.0}});
        late_builder.set("extra", Value{Float{88.0}});
        const Value late_exact = late_builder.build();
        Value scalar_late_shared{scalar_shared};
        scalar_shared.ops_ref().copy_assign_from(
            scalar_shared, const_cast<void *>(scalar_late_shared.view().data()),
            late_exact.binding(), late_exact.view().data());
        CHECK_THROWS_AS(graph_shared.ops_ref().copy_assign_from(
                            graph_shared, const_cast<void *>(graph_shared_val.view().data()),
                            scalar_late_shared.binding(), scalar_late_shared.view().data()),
                        UnrepresentableValue);
    }
}

TEST_CASE("value layouts: scalar_type_for and snapshot containers compare, hash and look up identically (hgraph#2665)")
{
    const Generations types;
    auto &factory = ValuePlanFactory::instance();
    const wiring_detail::ScalarComparison scalars;
    const Value one{Float{1.0}};

    const auto scalar_env = [&](const ValueTypeMetaData *rate_schema, double n) {
        const Value rate_exact = types.plain(rate_schema, n);
        BundleBuilder holder_b{factory.exact_scalar_type_for(types.holder)};
        holder_b.set("rate", rate_exact.view());
        const Value holder_exact = holder_b.build();
        BundleBuilder env_b{factory.exact_scalar_type_for(types.env)};
        env_b.set("holder", holder_exact.view());
        const Value env_exact = env_b.build();
        const auto open_env = factory.scalar_type_for(types.env);
        Value result{open_env};
        open_env.ops_ref().copy_assign_from(
            open_env, const_cast<void *>(result.view().data()),
            env_exact.binding(), env_exact.view().data());
        return result;
    };

    for (const auto *schema : {types.rate, types.named_rate})
    {
        const Value from_scalar = scalar_env(schema, 3.0);
        const Value from_first  = types.env_in(*types.first, types.plain(schema, 3.0));
        const Value from_second = types.env_in(*types.second, types.plain(schema, 3.0));

        CHECK(from_scalar.view().equals(from_first.view()));
        CHECK(from_scalar.view().equals(from_second.view()));
        CHECK(from_scalar.view().hash() == from_first.view().hash());
        CHECK(from_scalar.view().hash() == from_second.view().hash());
        CHECK(scalars.equal(from_scalar, from_first));
        CHECK(scalars.equal(from_scalar, from_second));

        SetBuilder scalar_set_b{factory.scalar_type_for(types.env)};
        scalar_set_b.insert(from_scalar.view());
        const Value scalar_set = scalar_set_b.build();

        SetBuilder snap_set_b{types.first->type_for(types.env)};
        snap_set_b.insert(from_first.view());
        const Value snap_set = snap_set_b.build();

        CHECK(scalar_set.view().equals(snap_set.view()));
        CHECK(scalar_set.view().hash() == snap_set.view().hash());
        CHECK(scalar_set.view().as_set().contains(from_first.view()));
        CHECK(scalar_set.view().as_set().contains(from_second.view()));
        CHECK(snap_set.view().as_set().contains(from_scalar.view()));

        MapBuilder scalar_map_b{factory.scalar_type_for(types.env), one.binding()};
        scalar_map_b.set_item(from_scalar.view(), one.view());
        const Value scalar_map = scalar_map_b.build();

        MapBuilder snap_map_b{types.first->type_for(types.env), one.binding()};
        snap_map_b.set_item(from_first.view(), one.view());
        const Value snap_map = snap_map_b.build();

        CHECK(scalar_map.view().equals(snap_map.view()));
        CHECK(scalar_map.view().as_map().at(from_second.view()).checked_as<Float>() == 1.0);
        CHECK(snap_map.view().as_map().at(from_scalar.view()).checked_as<Float>() == 1.0);
    }

    // ScalarComparison still distinguishes +0.0 from -0.0 across scalar and snapshot layouts.
    const Value pos_zero = scalar_env(types.rate, 0.0);
    const Value neg_zero = types.env_in(*types.first, types.plain(types.rate, -0.0));
    CHECK(pos_zero.view().equals(neg_zero.view()));
    CHECK_FALSE(scalars.equal(pos_zero, neg_zero));
}

TEST_CASE("value layouts: MutableSetView and MutableMapView convert mismatched bindings safely (hgraph#2665)")
{
    const Generations types;
    auto             &factory = ValuePlanFactory::instance();
    const Value       one{Float{1.0}};
    const Value       two{Float{2.0}};

    const Value snap1_named = types.rate_in(*types.first, types.plain(types.named_rate, 3.0));
    const Value snap2_named = types.rate_in(*types.second, types.plain(types.named_rate, 3.0));
    const Value snap2_late  = types.rate_in(*types.second, types.plain(types.late_rate, 5.0));

    // MutableSetView with snapshot-1 layout accepts snapshot-2 NamedRate,
    // rejects LateRate on add with UnrepresentableValue, and returns false on remove(LateRate).
    Value mset{mutable_set_type(types.first->type_for(types.rate))};
    auto  mset_mut = mset.as_set().begin_mutation();
    CHECK(mset_mut.add(snap2_named.view()));
    CHECK_FALSE(mset_mut.add(snap1_named.view()));
    CHECK(mset.view().as_set().size() == 1);
    CHECK(mset.view().as_set().contains(snap1_named.view()));
    CHECK(mset.view().as_set().contains(snap2_named.view()));
    CHECK_THROWS_AS(mset_mut.add(snap2_late.view()), UnrepresentableValue);
    CHECK(mset.view().as_set().size() == 1);
    CHECK_FALSE(mset_mut.remove(snap2_late.view()));
    CHECK(mset_mut.remove(snap2_named.view()));
    CHECK(mset.view().as_set().empty());

    // MutableMapView converts both keys and values across layouts (and remove converts key).
    Value mmap{mutable_map_type(types.first->type_for(types.rate), types.first->type_for(types.rate))};
    auto  mmap_mut = mmap.as_map().begin_mutation();
    mmap_mut.set_item(snap2_named.view(), snap2_named.view());
    CHECK(mmap.view().as_map().size() == 1);
    CHECK(mmap.view().as_map().at(snap1_named.view()).equals(snap1_named.view()));
    CHECK_THROWS_AS(mmap_mut.set_item(snap2_late.view(), snap1_named.view()), UnrepresentableValue);
    CHECK_THROWS_AS(mmap_mut.set_item(snap1_named.view(), snap2_late.view()), UnrepresentableValue);
    CHECK(mmap.view().as_map().size() == 1);
    CHECK_FALSE(mmap_mut.remove(snap2_late.view()));
    CHECK(mmap_mut.value(snap2_named.view()).equals(snap1_named.view()));
    CHECK(mmap_mut.remove(snap2_named.view()));
    CHECK(mmap.view().as_map().empty());

    // OpenBundle mutable containers accept snapshot-realized keys & values including LateRate.
    Value open_map{factory.scalar_type_for(types.registry.mutable_map(types.rate, types.rate))};
    auto  open_mut = open_map.as_map().begin_mutation();
    open_mut.set_item(snap1_named.view(), snap2_late.view());
    CHECK(open_map.view().as_map().at(snap2_named.view()).equals(snap2_late.view()));
    CHECK(open_mut.remove(snap2_named.view()));
    CHECK(open_map.view().as_map().empty());

    // Direct subclass ValueView (schema == NamedRate / LateRate) works on polymorphic
    // MutableSet<Rate> and MutableMap<Rate, Rate> (hgraph#2665 review finding 4).
    const Value direct_named = types.plain(types.named_rate, 7.0);
    const Value direct_late  = types.plain(types.late_rate, 9.0);
    CHECK(mset_mut.add(direct_named.view()));
    CHECK_FALSE(mset_mut.add(direct_named.view()));
    CHECK(mset.view().as_set().contains(direct_named.view()));
    CHECK_THROWS_AS(mset_mut.add(direct_late.view()), UnrepresentableValue);
    CHECK_FALSE(mset_mut.remove(direct_late.view()));
    CHECK(mset_mut.remove(direct_named.view()));
    CHECK_THROWS_AS(mset_mut.add(one.view()), std::logic_error);

    mmap_mut.set_item(direct_named.view(), direct_named.view());
    CHECK(mmap_mut.value(direct_named.view()).equals(direct_named.view()));
    CHECK_THROWS_AS(mmap_mut.set_item(direct_late.view(), direct_named.view()), UnrepresentableValue);
    CHECK_THROWS_AS(mmap_mut.set_item(direct_named.view(), direct_late.view()), UnrepresentableValue);
    CHECK_FALSE(mmap_mut.remove(direct_late.view()));
    CHECK(mmap_mut.remove(direct_named.view()));
    CHECK_THROWS_AS(mmap_mut.set_item(one.view(), direct_named.view()), std::logic_error);
    CHECK_THROWS_AS(mmap_mut.set_item(direct_named.view(), one.view()), std::logic_error);

    Value open_set{factory.scalar_type_for(types.registry.mutable_set(types.rate))};
    auto  open_set_mut = open_set.as_set().begin_mutation();
    CHECK(open_set_mut.add(direct_late.view()));
    CHECK(open_set.view().as_set().contains(direct_late.view()));
    CHECK(open_set_mut.remove(direct_late.view()));
    open_mut.set_item(direct_named.view(), direct_late.view());
    CHECK(open_mut.value(direct_named.view()).equals(direct_late.view()));
    CHECK(open_mut.remove(direct_named.view()));
}

TEST_CASE("value layouts: OpenBundle rejects unnamed structural twins for concrete and abstract schemas (hgraph#2665)")
{
    auto       &registry = TypeRegistry::instance();
    auto       &factory  = ValuePlanFactory::instance();
    const auto *integer  = registry.register_scalar<Int>("int");

    const auto *concrete = registry.bundle("tests.open_unnamed", "Concrete", {{"n", integer}});
    const auto *abstract_base = registry.bundle("tests.open_unnamed", "AbstractBase", {{"n", integer}}, {}, true);
    REQUIRE(concrete->wrapped_un_named != nullptr);
    REQUIRE(abstract_base->wrapped_un_named != nullptr);

    const auto open_concrete = factory.scalar_type_for(concrete);
    const auto open_abstract = factory.scalar_type_for(abstract_base);
    const auto structural_concrete = factory.type_for(concrete->wrapped_un_named);
    const auto structural_abstract = factory.type_for(abstract_base->wrapped_un_named);

    CHECK_FALSE(open_concrete.ops_ref().accepts_source(open_concrete, structural_concrete));
    CHECK_FALSE(open_abstract.ops_ref().accepts_source(open_abstract, structural_abstract));

    BundleBuilder unnamed_concrete_b{structural_concrete};
    unnamed_concrete_b.set("n", Value{Int{7}});
    const Value unnamed_concrete = unnamed_concrete_b.build();

    BundleBuilder unnamed_abstract_b{structural_abstract};
    unnamed_abstract_b.set("n", Value{Int{8}});
    const Value unnamed_abstract = unnamed_abstract_b.build();

    Value dst_concrete{open_concrete};
    CHECK_THROWS_AS(open_concrete.ops_ref().copy_assign_from(
                        open_concrete, const_cast<void *>(dst_concrete.view().data()),
                        unnamed_concrete.binding(), unnamed_concrete.view().data()),
                    UnrepresentableValue);
    Value dst_abstract{open_abstract};
    CHECK_THROWS_AS(open_abstract.ops_ref().copy_assign_from(
                        open_abstract, const_cast<void *>(dst_abstract.view().data()),
                        unnamed_abstract.binding(), unnamed_abstract.view().data()),
                    UnrepresentableValue);

    // BundleBuilder on an OpenBundle assembles via wrapped_un_named and must not
    // smuggle an unnamed TypeRecord into OpenBundle(Concrete) or OpenBundle(AbstractBase).
    CHECK_THROWS_AS(([&]() {
        BundleBuilder b{open_concrete};
        b.set("n", Value{Int{7}});
        (void)b.build();
    }()), UnrepresentableValue);
    CHECK_THROWS_AS(([&]() {
        BundleBuilder b{open_abstract};
        b.set("n", Value{Int{8}});
        (void)b.build();
    }()), UnrepresentableValue);

    // exact_scalar_type_for(Concrete) stays named and assigns cleanly into OpenBundle(Concrete).
    BundleBuilder exact_b{factory.exact_scalar_type_for(concrete)};
    exact_b.set("n", Value{Int{7}});
    const Value exact_val = exact_b.build();
    open_concrete.ops_ref().copy_assign_from(
        open_concrete, const_cast<void *>(dst_concrete.view().data()),
        exact_val.binding(), exact_val.view().data());
    CHECK(dst_concrete.view().concrete().schema() == concrete);
    CHECK(dst_concrete.view().concrete().schema()->is_named_bundle());
    CHECK(dst_concrete.view().equals(exact_val.view()));
}

TEST_CASE("value layouts: live GlobalState holding OpenBundle and Shared scalars survives reset_all_registries (hgraph#2665)")
{
    GlobalState state;
    {
        auto       &registry = TypeRegistry::instance();
        auto       &factory  = ValuePlanFactory::instance();
        const auto *integer  = registry.register_scalar<Int>("int");

        const auto *base   = registry.bundle("tests.gs_reset", "Rate", {{"n", integer}});
        const auto *child  = registry.bundle("tests.gs_reset", "NamedRate", {{"n", integer}, {"m", integer}}, {base});
        const auto *holder = registry.bundle("tests.gs_reset", "SharedHolder", {{"item", registry.shared(base)}});

        BundleBuilder child_b{factory.exact_scalar_type_for(child)};
        child_b.set("n", Value{Int{3}});
        child_b.set("m", Value{Int{4}});
        const Value child_val = child_b.build();

        const auto open_base = factory.scalar_type_for(base);
        Value      open_val{open_base};
        open_base.ops_ref().copy_assign_from(
            open_base, const_cast<void *>(open_val.view().data()),
            child_val.binding(), child_val.view().data());

        BundleBuilder holder_b{factory.exact_scalar_type_for(holder)};
        holder_b.set("item", open_val.view());
        const Value holder_val = holder_b.build();

        const auto open_holder = factory.scalar_type_for(holder);
        Value      open_holder_val{open_holder};
        open_holder.ops_ref().copy_assign_from(
            open_holder, const_cast<void *>(open_holder_val.view().data()),
            holder_val.binding(), holder_val.view().data());

        state.view().set("open", open_val.view());
        state.view().set("shared", open_holder_val.view());
        REQUIRE(state.view().size() == 2);
    }

    // Must release OpenBundle and Shared[T] entries before reset frees pools/records,
    // then re-seed the live GlobalState with the fresh registry's backing map.
    reset_all_registries();
    CHECK(state.view().size() == 0);
    state.view().set("after", Value{Int{42}});
    CHECK(state.view().get_as<Int>("after") == 42);
}
