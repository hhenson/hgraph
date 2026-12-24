// Every way of reaching an element of a container under mutation agrees: an
// element with no in-place mutation (a compact container) comes back
// writable, to be replaced whole, from iteration as from ``at`` (hgraph#2289).

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/json_codec.h>
#include <hgraph/types/value/shared_value_pool.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>

#include <string>

namespace
{
    using namespace hgraph;

    struct Schemas
    {
        TypeRegistry            &registry = TypeRegistry::instance();
        const ValueTypeMetaData *integer  = registry.value_type("int");
        const ValueTypeMetaData *text     = registry.value_type("str");
        const ValueTypeMetaData *numbers  = registry.list(integer);
    };

    /** Replace each compact list a mutable view yields, by iteration. */
    std::size_t replace_lists(const auto &view, const Value &replacement)
    {
        std::size_t replaced = 0;
        for (const ValueView element : view.elements())
        {
            REQUIRE(element.valid());
            if (!element.is_list()) { continue; }
            CHECK_FALSE(element.can_begin_mutation());
            element.type().ops_ref().copy_assign_from(element.binding(), const_cast<void *>(element.data()),
                                                      replacement.binding(), replacement.view().data());
            ++replaced;
        }
        return replaced;
    }
}  // namespace

TEST_CASE("writable elements: a list of compact lists iterates under mutation")
{
    stdlib::register_standard_operators();
    Schemas     types;
    const Value nine = from_json_string(types.numbers, "[9]");

    SECTION("a fixed list")
    {
        Value      value{ValuePlanFactory::instance().type_for(types.registry.fixed_list(types.numbers, 2))};
        const auto items = value.as_list().begin_mutation();
        CHECK(items.at(0).valid());
        CHECK(replace_lists(items, nine) == 2);
        CHECK(to_json_string(value.view()) == "[[9], [9]]");
    }
    SECTION("a mutable list")
    {
        Value      value{ValuePlanFactory::instance().type_for(types.registry.mutable_list(types.numbers))};
        const auto items = value.as_list().begin_mutation();
        items.push_back(from_json_string(types.numbers, "[1, 2]").view());
        CHECK(replace_lists(items, nine) == 1);
        CHECK(to_json_string(value.view()) == "[[9]]");
    }
    SECTION("a tuple, which already did")
    {
        Value value = from_json_string(types.registry.tuple({types.numbers, types.numbers}), "[[1, 2], [3]]");
        CHECK(replace_lists(value.as_tuple().begin_mutation(), nine) == 2);
        CHECK(to_json_string(value.view()) == "[[9], [9]]");
    }
}

TEST_CASE("writable elements: a map's compact value is reached under mutation")
{
    stdlib::register_standard_operators();
    Schemas types;

    Value       map{ValuePlanFactory::instance().type_for(types.registry.mutable_map(types.text, types.numbers))};
    const auto  entries = map.as_map().begin_mutation();
    const Value key{Str{"a"}};
    entries.set_item(key.view(), from_json_string(types.numbers, "[1, 2]").view());
    CHECK(entries.value(key.view()).as_list().size() == 2);
}

TEST_CASE("writable elements: a Bundle with a compact list iterates under mutation through each storage")
{
    stdlib::register_standard_operators();
    Schemas     types;
    auto       &registry = types.registry;
    const Value nine     = from_json_string(types.numbers, "[9]");

    const auto *base  = registry.bundle("tests.writable", "Base", {{"id", types.integer}}, {}, true);
    const auto *small = registry.bundle("tests.writable", "Small", {{"id", types.integer}}, {base});
    const auto *large = registry.bundle("tests.writable", "Large",
                                        {{"id", types.integer},
                                         {"items", types.numbers},
                                         {"a", types.text},
                                         {"b", types.text},
                                         {"c", types.text}},
                                        {base});
    static_cast<void>(small);
    const Value source = from_json_string(large, R"({"id": 1, "items": [1, 2], "a": "a", "b": "b", "c": "c"})");

    const auto check = [&](ValueTypeRef type) {
        Value::storage_type storage{*type.record()};
        type.ops_ref().copy_assign_from(type, storage.data(), source.binding(), source.view().data());
        const ValueView view{type, storage.data()};
        CHECK(replace_lists(view.as_bundle().begin_mutation(), nine) == 1);
        const auto changed = view.concrete();
        CHECK(changed.as_bundle()["items"].as_list().size() == 1);
        CHECK(changed.as_bundle()["items"].as_list().at(0).checked_as<Int>() == 9);
    };

    SECTION("Owned")
    {
        check(ValuePlanFactory::instance().type_for(registry.owned(large)));
    }
    SECTION("closed union, inline")
    {
        const auto           snapshot = TypeRealizationSnapshot::capture(registry);
        TypeRealizationScope scope{snapshot.get()};
        check(snapshot->type_for(base));
    }
    SECTION("closed union, pooled")
    {
        const auto snapshot = TypeRealizationSnapshot::capture(
            registry, TypeRealizationOptions{.polymorphic_compound_storage = PolymorphicCompoundStoragePolicy::Pooled});
        REQUIRE(snapshot->inspect(base).representation == GraphValueRepresentation::PooledUnion);
        TypeRealizationScope scope{snapshot.get()};
        check(snapshot->graph_type_for(base));
    }
}
