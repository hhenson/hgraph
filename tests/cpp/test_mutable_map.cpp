// Tests for the value-layer mutable (structurally-mutable) Map — a slot-store
// backed dynamic dict distinct from the immutable compact map. Covers the
// Mutable schema axis, distinct interning, insert/get/contains/erase/clear,
// value replacement, iteration, copy independence, and a string -> Any map
// (the GlobalState shape) holding heterogeneous values.

#include <catch2/catch_test_macros.hpp>

#include <cstdint>

#include <hgraph/types/metadata/debug_descriptor.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/mutable_container_ops.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>

#include <memory>
#include <string>
#include <stdexcept>

namespace
{
    using namespace hgraph;

    Value make_mutable_map(const ValueTypeMetaData *key_meta, const ValueTypeMetaData *value_meta)
    {
        const auto *schema  = TypeRegistry::instance().mutable_map(key_meta, value_meta);
        const auto binding = ValuePlanFactory::instance().type_for(schema);
        REQUIRE(binding != nullptr);
        REQUIRE(binding.ops_ref().kind == ValueOpsKind::MutableMap);
        return Value{binding};
    }

    Value make_any(const Value &inner)
    {
        const auto binding = ValuePlanFactory::instance().type_for(TypeRegistry::instance().any());
        Value       any{binding};
        any.as_any().begin_mutation().set(inner.view());
        return any;
    }

    /** A Bundle with a subclass: its value is a closed union outside a canonical container. */
    struct ClosedBundle
    {
        const ValueTypeMetaData *base{};
        const ValueTypeMetaData *leaf{};
        std::shared_ptr<const TypeRealizationSnapshot> snapshot{};

        ClosedBundle()
        {
            auto &registry = TypeRegistry::instance();
            const auto *text    = Value{std::string{}}.schema();
            const auto *integer = Value{std::int32_t{0}}.schema();
            base     = registry.bundle("tests.mutable_map", "Base", {{"name", text}, {"n", integer}});
            leaf     = registry.bundle("tests.mutable_map", "Leaf", {{"name", text}, {"n", integer}, {"m", integer}}, {base});
            snapshot = TypeRealizationSnapshot::capture(registry);
        }

        [[nodiscard]] Value exact(const std::string &name, std::int32_t n) const
        {
            BundleBuilder builder{ValuePlanFactory::instance().type_for(base)};
            builder.set("name", Value{name});
            builder.set("n", Value{n});
            return builder.build();
        }

        [[nodiscard]] Value closed(const Value &source) const
        {
            Value result{snapshot->type_for(base)};
            result.binding().ops_ref().copy_assign_from(result.binding(), const_cast<void *>(result.view().data()),
                                                        source.binding(), source.view().data());
            return result;
        }
    };

    template <typename BreakHook, typename Invoke>
    void require_missing_map_hook(Value &map, BreakHook break_hook, Invoke invoke)
    {
        MutableMapValueOps ops = *checked_value_ops<MutableMapValueOps>(map.binding(), "mutable map hook test");
        break_hook(ops);
        const ValueTypeRef binding = intern_value_type(*map.schema(), *map.binding().plan(), ops);
        auto view = ValueView{binding, const_cast<void *>(map.view().data())}.as_map().begin_mutation();
        REQUIRE_THROWS_AS(invoke(view), std::logic_error);
    }
}  // namespace

TEST_CASE("mutable map: the Mutable schema axis interns distinctly from the immutable map")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");

    const ValueTypeMetaData *immutable = registry.map(int_meta, int_meta);
    const ValueTypeMetaData *mutable_  = registry.mutable_map(int_meta, int_meta);

    REQUIRE(mutable_ != nullptr);
    CHECK(mutable_->value_kind() == ValueTypeKind::Map);
    CHECK(mutable_->is_mutable());
    CHECK_FALSE(immutable->is_mutable());
    CHECK(mutable_ != immutable);
    CHECK(registry.mutable_map(int_meta, int_meta) == mutable_);  // interned
}

TEST_CASE("mutable map: insert, lookup, contains, replace, and erase")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");

    Value map = make_mutable_map(int_meta, int_meta);
    CHECK(map.as_map().size() == 0);

    {
        auto m = map.as_map().begin_mutation();
        m.set_item(Value{std::int32_t{1}}.view(), Value{std::int32_t{100}}.view());
        m.set_item(Value{std::int32_t{2}}.view(), Value{std::int32_t{200}}.view());
        m.set_item(Value{std::int32_t{3}}.view(), Value{std::int32_t{300}}.view());
    }

    auto view = map.as_map();
    REQUIRE(view.size() == 3);
    CHECK(view.contains(Value{std::int32_t{2}}.view()));
    CHECK_FALSE(view.contains(Value{std::int32_t{9}}.view()));
    CHECK(view.at(Value{std::int32_t{1}}.view()).checked_as<std::int32_t>() == 100);
    CHECK(view.at(Value{std::int32_t{3}}.view()).checked_as<std::int32_t>() == 300);

    // Replace an existing key's value.
    map.as_map().begin_mutation().set_item(Value{std::int32_t{2}}.view(), Value{std::int32_t{222}}.view());
    CHECK(map.as_map().size() == 3);
    CHECK(map.as_map().at(Value{std::int32_t{2}}.view()).checked_as<std::int32_t>() == 222);

    // Erase.
    CHECK(map.as_map().begin_mutation().remove(Value{std::int32_t{2}}.view()));
    CHECK_FALSE(map.as_map().begin_mutation().remove(Value{std::int32_t{2}}.view()));  // already gone
    CHECK(map.as_map().size() == 2);
    CHECK_FALSE(map.as_map().contains(Value{std::int32_t{2}}.view()));
    CHECK(map.as_map().at(Value{std::int32_t{1}}.view()).checked_as<std::int32_t>() == 100);
}

TEST_CASE("mutable map: metrics distinguish the key-set projection from values", "[memory]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *str_meta = registry.register_scalar<std::string>("str");
    Value map = make_mutable_map(str_meta, str_meta);
    const std::string key(256, 'k');
    const std::string value(384, 'v');

    map.as_map().begin_mutation().set_item(Value{key}.view(), Value{value}.view());
    const auto full = map.view().dynamic_storage_metrics();
    const auto key_set = map.as_map().key_set().dynamic_storage_metrics();
    CHECK(full.live_bytes > key_set.live_bytes);
    CHECK(full.reserved_bytes > key_set.reserved_bytes);
    CHECK(key_set.live_bytes >= key.size() + 1);
}

TEST_CASE("mutable map: iteration over keys, values and entries; clear")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");

    Value map = make_mutable_map(int_meta, int_meta);
    {
        auto m = map.as_map().begin_mutation();
        m.set_item(Value{std::int32_t{1}}.view(), Value{std::int32_t{10}}.view());
        m.set_item(Value{std::int32_t{2}}.view(), Value{std::int32_t{20}}.view());
        m.set_item(Value{std::int32_t{3}}.view(), Value{std::int32_t{30}}.view());
    }

    std::int32_t key_sum = 0;
    std::int32_t val_sum = 0;
    const auto map_view = map.as_map();
    const auto entries  = map_view.entries();
    for (const auto &[key, value] : entries)
    {
        key_sum += key.checked_as<std::int32_t>();
        val_sum += value.checked_as<std::int32_t>();
    }
    CHECK(key_sum == 6);    // 1 + 2 + 3
    CHECK(val_sum == 60);   // 10 + 20 + 30

    map.as_map().begin_mutation().clear();
    CHECK(map.as_map().size() == 0);
    CHECK(map.to_string() == "{}");
}

TEST_CASE("mutable map: equality and a copy is independent")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");

    Value a = make_mutable_map(int_meta, int_meta);
    {
        auto m = a.as_map().begin_mutation();
        m.set_item(Value{std::int32_t{1}}.view(), Value{std::int32_t{10}}.view());
        m.set_item(Value{std::int32_t{2}}.view(), Value{std::int32_t{20}}.view());
    }

    Value b = a;  // deep copy
    CHECK(a.equals(b));

    b.as_map().begin_mutation().set_item(Value{std::int32_t{3}}.view(), Value{std::int32_t{30}}.view());
    CHECK(b.as_map().size() == 3);
    CHECK(a.as_map().size() == 2);
    CHECK_FALSE(a.equals(b));
}

TEST_CASE("mutable map: string -> Any (GlobalState shape) holds heterogeneous values")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *str_meta = registry.register_scalar<std::string>("str");
    (void)registry.register_scalar<std::int32_t>("int32");
    (void)registry.register_scalar<double>("double");
    const auto *any_meta = registry.any();

    Value dict = make_mutable_map(str_meta, any_meta);
    {
        auto m = dict.as_map().begin_mutation();
        m.set_item(Value{std::string{"count"}}.view(), make_any(Value{std::int32_t{42}}).view());
        m.set_item(Value{std::string{"ratio"}}.view(), make_any(Value{1.5}).view());
    }

    auto view = dict.as_map();
    REQUIRE(view.size() == 2);
    CHECK(view.at(Value{std::string{"count"}}.view()).as_any().get().checked_as<std::int32_t>() == 42);
    CHECK(view.at(Value{std::string{"ratio"}}.view()).as_any().get().checked_as<double>() == 1.5);

    // Replace a heterogeneous value with a different schema.
    dict.as_map().begin_mutation().set_item(Value{std::string{"count"}}.view(),
                                            make_any(Value{std::string{"many"}}).view());
    CHECK(dict.as_map().at(Value{std::string{"count"}}.view()).as_any().get().checked_as<std::string>() == "many");
}

TEST_CASE("mutable map: every missing mutation hook fails before invocation")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    Value       map      = make_mutable_map(int_meta, int_meta);
    Value       key{std::int32_t{7}};
    Value       value{std::int32_t{11}};

    SECTION("insert")
    {
        require_missing_map_hook(map, [](auto &ops) { ops.insert = nullptr; },
                                 [&](auto &view) { view.set_item(key.view(), value.view()); });
    }
    SECTION("value_or_emplace")
    {
        require_missing_map_hook(map, [](auto &ops) { ops.value_or_emplace = nullptr; },
                                 [&](auto &view) { (void)view.value(key.view()); });
    }
    SECTION("erase")
    {
        require_missing_map_hook(map, [](auto &ops) { ops.erase = nullptr; },
                                 [&](auto &view) { (void)view.remove(key.view()); });
    }
    SECTION("clear")
    {
        require_missing_map_hook(map, [](auto &ops) { ops.clear = nullptr; },
                                 [](auto &view) { view.clear(); });
    }
}

TEST_CASE("mutable map: empty Bundle values retain valid physical debug layout and ownership") {
    using namespace hgraph;
    auto       &registry      = TypeRegistry::instance();
    const auto *empty_schema  = registry.bundle("EmptyMutableMapValue", {});
    const auto  empty_binding = ValuePlanFactory::instance().type_for(empty_schema);
    REQUIRE(empty_binding.checked_plan().layout.size == 0);
    Value       empty{empty_binding};
    Value       key{std::int32_t{7}};
    Value       map   = make_mutable_map(key.schema(), empty_schema);
    const auto *debug = map.binding().record()->debug;
    REQUIRE(debug != nullptr);
    REQUIRE(debug->valid());
    REQUIRE(debug->dynamic_layout != nullptr);
    REQUIRE(debug->dynamic_layout->valid());
    CHECK(debug->dynamic_layout->stride > 0);
    map.as_map().begin_mutation().set_item(key.view(), empty.view());
    REQUIRE(map.as_map().contains(key.view()));
    const auto value = map.as_map().at(key.view());
    CHECK(value.has_value());
    CHECK(value.binding() == empty_binding);
    CHECK(value.equals(empty.view()));
    Value copied{map.view()};
    map.as_map().begin_mutation().clear();
    CHECK(map.as_map().size() == 0);
    REQUIRE(copied.as_map().size() == 1);
    CHECK(copied.as_map().at(key.view()).equals(empty.view()));
}

TEST_CASE("mutable map: a default compact value compares and hashes (hgraph#2287)")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *set_meta = registry.set(int_meta);
    Value       map      = make_mutable_map(int_meta, set_meta);
    const Value empty{ValuePlanFactory::instance().type_for(set_meta)};
    map.as_map().begin_mutation().set_item(Value{std::int32_t{1}}.view(), empty.view());
    CHECK(map.view().equals(map.view()));
    CHECK_NOTHROW(map.view().hash());
}

TEST_CASE("mutable map: value() adds a default entry of a compact type and returns it (hgraph#2287)")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *set_meta = registry.set(int_meta);
    Value       map      = make_mutable_map(int_meta, set_meta);
    const Value key{std::int32_t{1}};
    const Value empty{ValuePlanFactory::instance().type_for(set_meta)};
    {
        // It added the entry and then threw.
        const auto mutation = map.as_map().begin_mutation();
        CHECK(mutation.value(key.view()).equals(empty.view()));
    }
    CHECK(map.as_map().size() == 1);
    CHECK(map.as_map().at(key.view()).equals(empty.view()));
}

TEST_CASE("mutable map: a key or value in another binding of its schema is converted, not copied as bytes (hgraph#2653)")
{
    using namespace hgraph;
    const ClosedBundle types;
    // Long enough that the string owns memory: copying its bytes shares it.
    const std::string name = "a name that does not fit in the string itself";
    const Value       exact  = types.exact(name, 7);
    const Value       closed = types.closed(exact);
    REQUIRE(closed.schema() == exact.schema());
    REQUIRE(closed.binding() != exact.binding());
    const auto *int_meta = Value{std::int32_t{1}}.schema();

    SECTION("value")
    {
        Value       map = make_mutable_map(int_meta, types.base);
        const Value key{std::int32_t{1}};
        map.as_map().begin_mutation().set_item(key.view(), closed.view());
        CHECK(map.as_map().at(key.view()).equals(exact.view()));
        CHECK(map.as_map().at(key.view()).as_bundle().at("n").checked_as<std::int32_t>() == 7);
        // The replacement of a value goes the same way.
        const Value other = types.closed(types.exact(name, 9));
        map.as_map().begin_mutation().set_item(key.view(), other.view());
        CHECK(map.as_map().size() == 1);
        CHECK(map.as_map().at(key.view()).as_bundle().at("n").checked_as<std::int32_t>() == 9);
        CHECK(map.as_map().at(key.view()).as_bundle().at("name").checked_as<std::string>() == name);
    }
    SECTION("key")
    {
        Value map = make_mutable_map(types.base, int_meta);
        map.as_map().begin_mutation().set_item(closed.view(), Value{std::int32_t{1}}.view());
        REQUIRE(map.as_map().contains(exact.view()));
        // The same key in either binding is one entry.
        map.as_map().begin_mutation().set_item(exact.view(), Value{std::int32_t{2}}.view());
        CHECK(map.as_map().size() == 1);
        CHECK(map.as_map().begin_mutation().value(closed.view()).checked_as<std::int32_t>() == 2);
        CHECK(map.as_map().size() == 1);
        CHECK(map.as_map().begin_mutation().remove(closed.view()));
        CHECK_FALSE(map.as_map().begin_mutation().remove(closed.view()));
        CHECK(map.as_map().size() == 0);
    }
    BundleBuilder builder{ValuePlanFactory::instance().type_for(types.leaf)};
    builder.set("name", Value{name});
    builder.set("n", Value{std::int32_t{7}});
    builder.set("m", Value{std::int32_t{8}});
    const Value leaf = types.closed(builder.build());
    REQUIRE(leaf.schema() == types.base);

    SECTION("a subclass value is refused, not cut down to its base")
    {
        Value       map = make_mutable_map(int_meta, types.base);
        const Value key{std::int32_t{1}};
        CHECK_THROWS(map.as_map().begin_mutation().set_item(key.view(), leaf.view()));
        CHECK(map.as_map().size() == 0);
        map.as_map().begin_mutation().set_item(key.view(), exact.view());
        CHECK_THROWS(map.as_map().begin_mutation().set_item(key.view(), leaf.view()));
        CHECK(map.as_map().size() == 1);
        CHECK(map.as_map().at(key.view()).equals(exact.view()));
    }
    SECTION("a subclass key is refused, not cut down to its base")
    {
        Value       map = make_mutable_map(types.base, int_meta);
        const Value one{std::int32_t{1}};
        map.as_map().begin_mutation().set_item(exact.view(), one.view());
        CHECK_THROWS(map.as_map().begin_mutation().set_item(leaf.view(), Value{std::int32_t{2}}.view()));
        CHECK_THROWS(static_cast<void>(map.as_map().begin_mutation().value(leaf.view())));
        CHECK_THROWS(static_cast<void>(map.as_map().begin_mutation().remove(leaf.view())));
        CHECK(map.as_map().size() == 1);
        CHECK(map.as_map().at(exact.view()).equals(one.view()));
    }
    SECTION("a map of closed values keeps the subclass")
    {
        Value map{mutable_map_type(leaf.binding(), leaf.binding())};
        map.as_map().begin_mutation().set_item(leaf.view(), leaf.view());
        map.as_map().begin_mutation().set_item(exact.view(), exact.view());
        CHECK(map.as_map().size() == 2);
        CHECK(map.as_map().at(leaf.view()).equals(leaf.view()));
        CHECK(map.as_map().at(closed.view()).equals(closed.view()));
    }
}

TEST_CASE("mutable map: a tuple in its realized type is converted, or refused with a subclass value in a field (hgraph#2660)")
{
    using namespace hgraph;
    const ClosedBundle types;
    auto              &registry = TypeRegistry::instance();
    const std::string  name     = "a name that does not fit in the string itself";
    const auto        *holder   = registry.bundle("tests.mutable_map", "Holder", {{"item", types.base}});
    const auto        *tuple    = registry.list(holder, 0, true);
    const auto         snapshot = TypeRealizationSnapshot::capture(registry);
    REQUIRE(snapshot->type_for(tuple) != ValuePlanFactory::instance().type_for(tuple));

    // A tuple of one holder, as the Python bridge builds it.
    const auto realized = [&](const Value &item) {
        BundleBuilder holder_builder{snapshot->type_for(holder)};
        holder_builder.set("item", item.view());
        ListBuilder list{snapshot->type_for(holder)};
        list.push_back(holder_builder.build());
        Value       result{snapshot->type_for(tuple)};
        const Value built = list.build();
        result.binding().ops_ref().copy_assign_from(result.binding(), const_cast<void *>(result.view().data()),
                                                    built.binding(), built.view().data());
        return result;
    };
    const Value key{std::int32_t{1}};
    Value       map = make_mutable_map(key.schema(), tuple);

    map.as_map().begin_mutation().set_item(key.view(), realized(types.exact(name, 7)).view());
    const auto item = [&] { return map.as_map().at(key.view()).as_list().at(0).as_bundle().at("item").as_bundle(); };
    CHECK(item().at("n").checked_as<std::int32_t>() == 7);
    CHECK(item().at("name").checked_as<std::string>() == name);

    BundleBuilder leaf{ValuePlanFactory::instance().type_for(types.leaf)};
    leaf.set("name", Value{name});
    leaf.set("n", Value{std::int32_t{8}});
    leaf.set("m", Value{std::int32_t{9}});
    const Value child = leaf.build();
    const Value held  = realized(child);
    CHECK(held.view().as_list().at(0).as_bundle().at("item").equals(child.view()));
    CHECK_THROWS(map.as_map().begin_mutation().set_item(key.view(), held.view()));
    CHECK(item().at("n").checked_as<std::int32_t>() == 7);
}
