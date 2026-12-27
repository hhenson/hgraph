// One schema has several memory layouts: the canonical one, that of a graph,
// and one for each generation of a class hierarchy (hgraph#2665). Equality,
// order, hash and lookup go by the schema and the values, never by the layout.

#include <catch2/catch_test_macros.hpp>

#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/any_ops.h>
#include <hgraph/types/value/key_conversion.h>
#include <hgraph/types/value/mutable_container_ops.h>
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
