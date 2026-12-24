#include <hgraph/types/value/value_builder.h>

#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/primitive_types.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/value/bundle_builder.h>
#include <hgraph/types/value/mutable_container_ops.h>
#include <hgraph/types/value/specialized_views.h>

#include <catch2/catch_test_macros.hpp>

#include <compare>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace polymorphic_value_builder_repro
{
    struct Event
    {
    };
}

namespace
{
    struct RejectingCopy
    {
        bool reject_copy{false};

        RejectingCopy() = default;
        RejectingCopy(const RejectingCopy &other) { *this = other; }

        RejectingCopy &operator=(const RejectingCopy &other)
        {
            if (other.reject_copy) { throw std::runtime_error("test element rejects copying"); }
            reject_copy = other.reject_copy;
            return *this;
        }
    };
}

namespace hgraph
{
    template <>
    struct scalar_descriptor<RejectingCopy>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            return TypeRegistry::instance().register_scalar<RejectingCopy>("tests.value_builder.RejectingCopy");
        }
    };

    template <>
    struct scalar_descriptor<polymorphic_value_builder_repro::Event>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.value_builder", "Event",
                {{"event_id", registry.value_type("str")}}, {}, true);
        }
    };
}

namespace
{
    using namespace hgraph;
    using PolymorphicEvent = polymorphic_value_builder_repro::Event;

    struct PolymorphicBuilderSchemas
    {
        const ValueTypeMetaData *event{nullptr};
        const ValueTypeMetaData *heartbeat{nullptr};
        const ValueTypeMetaData *created{nullptr};
    };

    [[nodiscard]] PolymorphicBuilderSchemas polymorphic_builder_schemas()
    {
        auto       &registry = TypeRegistry::instance();
        const auto *text = registry.value_type("str");
        const auto *event = scalar_descriptor<PolymorphicEvent>::value_meta();
        const auto *heartbeat = registry.bundle(
            "tests.value_builder", "HeartbeatEvent", {{"event_id", text}}, {event});
        const auto *order = registry.bundle(
            "tests.value_builder", "OrderEvent",
            {{"event_id", text}, {"order_id", text}}, {event}, true);
        const auto *created = registry.bundle(
            "tests.value_builder", "CreateEvent",
            {{"event_id", text}, {"order_id", text}, {"payload", text},
             {"details_a", text}, {"details_b", text},
             {"details_c", text}, {"details_d", text}},
            {order});
        return {
            .event = event,
            .heartbeat = heartbeat,
            .created = created,
        };
    }

    [[nodiscard]] Value heartbeat_value(
        const TypeRealizationSnapshot &realization,
        const PolymorphicBuilderSchemas &schemas)
    {
        BundleBuilder builder{realization.exact_type_for(schemas.heartbeat)};
        builder.set("event_id", Value{Str{"heartbeat"}});
        return builder.build();
    }

    [[nodiscard]] Value created_value(
        const TypeRealizationSnapshot &realization,
        const PolymorphicBuilderSchemas &schemas)
    {
        BundleBuilder builder{realization.exact_type_for(schemas.created)};
        builder.set("event_id", Value{Str{"event"}});
        builder.set("order_id", Value{Str{"order"}});
        builder.set("payload", Value{Str{"created"}});
        builder.set("details_a", Value{Str{"a"}});
        builder.set("details_b", Value{Str{"b"}});
        builder.set("details_c", Value{Str{"c"}});
        builder.set("details_d", Value{Str{"d"}});
        return builder.build();
    }

    void check_event(
        const ValueView &actual, const ValueTypeMetaData *expected_schema,
        std::string_view expected_id)
    {
        const auto concrete = actual.concrete();
        REQUIRE(concrete.schema() == expected_schema);
        CHECK(concrete.as_bundle().field("event_id").checked_as<Str>() ==
              Str{expected_id});
    }
}

TEST_CASE("typed value builders convert mapped container arguments", "[value-builders]")
{
    using namespace hgraph;
    using Row = std::vector<Int>;
    const Row first{1, 2};
    const Row second{3, 4, 5};
    const Row third{};
    const Value boxed_first{first};
    const Value direct_key{Int{7}};

    SECTION("list appends mapped elements")
    {
        ListBuilder builder{boxed_first.binding()};
        builder.push_back(first);
        builder.push_back(second);
        const Value result = builder.build();
        REQUIRE(result.as_list().size() == 2);
        CHECK(result.as_list().at(0).checked_as<Row>() == first);
        CHECK(result.as_list().at(1).checked_as<Row>() == second);
    }

    SECTION("cyclic buffer replaces the oldest mapped element")
    {
        CyclicBufferBuilder builder{boxed_first.binding(), 2};
        builder.push_back(first);
        builder.push_back(second);
        builder.push_back(third);
        const Value result = builder.build();
        REQUIRE(result.as_cyclic_buffer().size() == 2);
        CHECK(result.as_cyclic_buffer().front().checked_as<Row>() == second);
        CHECK(result.as_cyclic_buffer().back().checked_as<Row>() == third);
    }

    SECTION("queue preserves mapped elements in order")
    {
        QueueBuilder builder{boxed_first.binding(), 2};
        builder.push(first);
        builder.push(second);
        CHECK_THROWS_AS(builder.push(third), std::overflow_error);
        const Value result = builder.build();
        REQUIRE(result.as_queue().size() == 2);
        CHECK(result.as_queue().front().checked_as<Row>() == first);
        CHECK(result.as_queue().back().checked_as<Row>() == second);
    }

    SECTION("set deduplicates mapped elements")
    {
        SetBuilder builder{boxed_first.binding()};
        CHECK(builder.insert(first));
        CHECK_FALSE(builder.insert(Row{1, 2}));
        CHECK(builder.insert(second));
        const Value result = builder.build();
        CHECK(result.as_set().size() == 2);
        CHECK(result.as_set().contains(boxed_first.view()));
        CHECK(result.as_set().contains(Value{second}.view()));
    }

    SECTION("map accepts a mapped key and value")
    {
        MapBuilder builder{boxed_first.binding(), boxed_first.binding()};
        builder.set_item(first, second);
        builder.set_item(Row{1, 2}, third);
        const Value result = builder.build();
        CHECK(result.as_map().size() == 1);
        CHECK(result.as_map().at(boxed_first.view()).checked_as<Row>() == third);
    }

    SECTION("map accepts a mapped key with a direct value")
    {
        MapBuilder builder{boxed_first.binding(), direct_key.binding()};
        builder.set_item(first, Int{42});
        const Value result = builder.build();
        CHECK(result.as_map().at(boxed_first.view()).checked_as<Int>() == 42);
    }

    SECTION("map accepts a mapped value with a direct key")
    {
        MapBuilder builder{direct_key.binding(), boxed_first.binding()};
        builder.set_item(Int{7}, first);
        builder.set_item(direct_key.as_atomic(), second);
        const Value result = builder.build();
        CHECK(result.as_map().size() == 1);
        CHECK(result.as_map().at(direct_key.view()).checked_as<Row>() == second);
    }
}

TEST_CASE("bounded queue rejects mapped rows before copying their elements", "[value-builders]")
{
    using namespace hgraph;
    using Row = std::vector<RejectingCopy>;
    const Row empty;
    const Value boxed_empty{empty};
    QueueBuilder builder{boxed_empty.binding(), 1};
    builder.push(empty);

    Row rejected(1);
    rejected.front().reject_copy = true;
    REQUIRE_THROWS_AS(Value{rejected}, std::runtime_error);
    CHECK_THROWS_AS(builder.push(rejected), std::overflow_error);

    const Value result = builder.build();
    REQUIRE(result.as_queue().size() == 1);
    CHECK(result.as_queue().front().as_list().empty());
}

TEST_CASE("value builders convert concrete Bundle leaves into a declared polymorphic binding")
{
    const auto schemas = polymorphic_builder_schemas();
    for (const bool pooled : {false, true})
    {
        INFO("value builder polymorphic storage " << (pooled ? "pooled" : "inline"));
        const hgraph::TypeRealizationOptions options{
            .polymorphic_compound_storage =
                pooled ? hgraph::PolymorphicCompoundStoragePolicy::Pooled
                       : hgraph::PolymorphicCompoundStoragePolicy::Inline,
        };
        const auto realization = hgraph::TypeRealizationSnapshot::capture(
            hgraph::TypeRegistry::instance(), options);
        hgraph::TypeRealizationScope realization_scope{realization.get()};
        if (pooled)
        {
            REQUIRE(realization->inspect(schemas.event).representation ==
                    hgraph::GraphValueRepresentation::PooledUnion);
        }

        const hgraph::Value heartbeat = heartbeat_value(*realization, schemas);
        const hgraph::Value created = created_value(*realization, schemas);
        const auto event_binding = realization->type_for(schemas.event);
        const auto *tuple_schema =
            hgraph::scalar_descriptor<hgraph::HomogeneousTuple<PolymorphicEvent>>::value_meta();

        hgraph::ListBuilder list{event_binding, *tuple_schema};
        list.push_back(heartbeat.view());
        list.push_back(created.view());
        const hgraph::Value list_value = list.build();
        REQUIRE(list_value.schema() == tuple_schema);
        REQUIRE(list_value.as_list().size() == 2);
        check_event(list_value.as_list().at(0), schemas.heartbeat, "heartbeat");
        // A union element is written as its active leaf is (hgraph#2288).
        CHECK(list_value.as_list().at(0).to_string() == "HeartbeatEvent(event_id='heartbeat')");
        CHECK(list_value.to_string() == "(" + heartbeat.view().concrete().to_string() + ", " +
                                            created.view().concrete().to_string() + ")");
        check_event(list_value.as_list().at(1), schemas.created, "event");

        hgraph::SetBuilder set{event_binding};
        CHECK(set.insert(heartbeat.view()));
        CHECK(set.insert(created.view()));
        CHECK_FALSE(set.insert(heartbeat.view()));
        const hgraph::Value set_value = set.build();
        REQUIRE(set_value.as_set().size() == 2);

        hgraph::MapBuilder map{event_binding, event_binding};
        map.set_item(heartbeat.view(), heartbeat.view());
        map.set_item(heartbeat.view(), created.view());
        map.set_item(created.view(), heartbeat.view());
        const hgraph::Value map_value = map.build();
        REQUIRE(map_value.as_map().size() == 2);
        for (const auto [key, value] : map_value.as_map())
        {
            if (key.concrete().schema() == schemas.heartbeat)
            {
                check_event(value, schemas.created, "event");
            }
            else
            {
                check_event(key, schemas.created, "event");
                check_event(value, schemas.heartbeat, "heartbeat");
            }
        }

        hgraph::QueueBuilder queue{event_binding};
        queue.push(heartbeat.view());
        queue.push(created.view());
        const hgraph::Value queue_value = queue.build();
        REQUIRE(queue_value.as_queue().size() == 2);
        check_event(queue_value.as_queue().at(0), schemas.heartbeat, "heartbeat");
        check_event(queue_value.as_queue().at(1), schemas.created, "event");

        hgraph::CyclicBufferBuilder cyclic{event_binding, 1};
        cyclic.push_back(heartbeat.view());
        cyclic.push_back(created.view());
        const hgraph::Value cyclic_value = cyclic.build();
        REQUIRE(cyclic_value.as_cyclic_buffer().size() == 1);
        check_event(cyclic_value.as_cyclic_buffer().front(), schemas.created, "event");
    }
}

TEST_CASE("value builders widen covariant variadic tuple elements")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *base = registry.bundle(
        "tests.value_builder", "TupleBase", {{"id", integer}}, {}, true);
    const auto *derived = registry.bundle(
        "tests.value_builder", "TupleDerived",
        {{"id", integer}, {"extra", integer}}, {base});
    const auto *base_tuple = registry.list(base, 0, true);
    const auto *derived_tuple = registry.list(derived, 0, true);

    REQUIRE(registry.value_is_a(derived_tuple, base_tuple));
    REQUIRE_FALSE(registry.value_is_a(
        registry.mutable_list(derived), registry.mutable_list(base)));

    const auto realization = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope realization_scope{realization.get()};

    BundleBuilder element_builder{realization->exact_type_for(derived)};
    element_builder.set("id", Value{Int{1}});
    element_builder.set("extra", Value{Int{2}});
    Value element = element_builder.build();

    ListBuilder source_builder{
        realization->exact_type_for(derived), *derived_tuple};
    source_builder.push_back(element.view());
    Value source = source_builder.build();

    const auto target_binding = realization->type_for(base_tuple);
    Value target{target_binding};
    target_binding.ops_ref().copy_assign_from(
        target_binding, const_cast<void *>(target.view().data()), source.binding(),
        source.view().data());

    REQUIRE(target.as_list().size() == 1);
    REQUIRE(target.as_list().at(0).concrete().schema() == derived);
    CHECK(target.as_list().at(0).concrete().as_bundle()["extra"].checked_as<Int>() == 2);
}

TEST_CASE("compact tuples materialize polymorphic elements into owned recursive fields")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *text = scalar_descriptor<Str>::value_meta();
    const auto *base = registry.bundle(
        "tests.value_builder.recursive_tuple", "Base", {{"symbol", text}}, {}, true);
    const auto *leaf = registry.bundle(
        "tests.value_builder.recursive_tuple", "Leaf", {{"symbol", text}}, {base});
    const auto *source_tuple_schema = registry.list(base, 0, true);
    const auto *target_tuple_schema = registry.list(registry.owned(base), 0, true);
    static_cast<void>(registry.bundle(
        "tests.value_builder.recursive_tuple", "Multiple",
        {{"symbol", text}, {"ancestors", target_tuple_schema}}, {base}));

    const auto realization = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope realization_scope{realization.get()};

    BundleBuilder leaf_builder{realization->exact_type_for(leaf)};
    leaf_builder.set("symbol", Value{Str{"front"}});
    const Value leaf_value = leaf_builder.build();

    const auto source_element = realization->type_for(base);
    ListBuilder source_builder{source_element, *source_tuple_schema};
    source_builder.push_back(leaf_value.view());
    const Value source = source_builder.build();

    const auto target_element = ValuePlanFactory::instance().type_for(registry.owned(base));
    const auto target_binding = compact_list_type(target_element, *target_tuple_schema);
    REQUIRE(target_element.ops_ref().accepts_source(target_element, source_element));
    REQUIRE(target_binding.ops_ref().accepts_source(target_binding, source.binding()));
    const auto incompatible_tuple = compact_list_type(
        realization->type_for(text), *registry.list(text, 0, true));
    CHECK_FALSE(target_binding.ops_ref().accepts_source(
        target_binding, incompatible_tuple));
    const auto non_tuple_list = compact_list_type(
        source_element, *registry.list(base));
    CHECK_FALSE(target_binding.ops_ref().accepts_source(
        target_binding, non_tuple_list));

    const Value target{target_binding, source.view()};
    REQUIRE(target.as_list().size() == 1);
    const auto materialized = target.as_list().front().concrete();
    REQUIRE(materialized.schema() == leaf);
    CHECK(materialized.as_bundle()["symbol"].checked_as<Str>() == Str{"front"});
}

TEST_CASE("value builders reject an incompatible view before changing their contents")
{
    const auto schemas = polymorphic_builder_schemas();
    const auto realization = hgraph::TypeRealizationSnapshot::capture(
        hgraph::TypeRegistry::instance());
    hgraph::TypeRealizationScope realization_scope{realization.get()};

    const auto event_binding = realization->type_for(schemas.event);
    const auto string_binding = realization->type_for(
        hgraph::scalar_descriptor<hgraph::Str>::value_meta());
    const hgraph::Value incompatible{hgraph::Int{42}};
    const hgraph::Value heartbeat = heartbeat_value(*realization, schemas);
    const hgraph::Value created = created_value(*realization, schemas);

    hgraph::ListBuilder list{event_binding};
    CHECK_THROWS_AS(list.push_back(incompatible.view()),
                    std::invalid_argument);
    CHECK(list.empty());
    list.push_back(heartbeat.view());
    const hgraph::Value list_value = list.build();
    REQUIRE(list_value.as_list().size() == 1);
    check_event(list_value.as_list().front(), schemas.heartbeat, "heartbeat");

    hgraph::SetBuilder set{event_binding};
    CHECK_THROWS_AS(set.insert(incompatible.view()), std::invalid_argument);
    CHECK(set.size() == 0);
    CHECK(set.insert(heartbeat.view()));

    hgraph::QueueBuilder queue{event_binding};
    CHECK_THROWS_AS(queue.push(incompatible.view()), std::invalid_argument);
    CHECK(queue.size() == 0);
    queue.push(heartbeat.view());

    hgraph::CyclicBufferBuilder cyclic{event_binding, 1};
    cyclic.push_back(heartbeat.view());
    CHECK_THROWS_AS(cyclic.push_back(incompatible.view()), std::invalid_argument);
    const hgraph::Value cyclic_value = cyclic.build();
    REQUIRE(cyclic_value.as_cyclic_buffer().size() == 1);
    check_event(cyclic_value.as_cyclic_buffer().front(), schemas.heartbeat, "heartbeat");

    hgraph::MapBuilder map{string_binding, event_binding};
    const hgraph::Value key{hgraph::Str{"order"}};
    CHECK_THROWS_AS(map.set_item(key.view(), incompatible.view()),
                    std::invalid_argument);
    CHECK(map.size() == 0);
    map.set_item(key.view(), heartbeat.view());
    CHECK_THROWS_AS(map.set_item(key.view(), incompatible.view()),
                    std::invalid_argument);
    CHECK(map.size() == 1);
    map.set_item(key.view(), created.view());
    const hgraph::Value map_value = map.build();
    REQUIRE(map_value.as_map().size() == 1);
    check_event(
        map_value.as_map().at(key.view()), schemas.created, "event");
}

TEST_CASE("list builders transfer through compatible erased realizations and preserve unset elements")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_descriptor<Int>::value_meta();
    const auto *list_meta = registry.list(int_meta);
    const auto  element_binding = ValuePlanFactory::instance().type_for(int_meta);
    const auto  compact_binding = compact_list_type(element_binding, *list_meta);

    // Deliberately bind the same immutable List schema to the slot-backed list
    // strategy. The shared schema makes it a compatible realization; its plan
    // and storage layout remain distinct from compact ListStorage.
    const auto slot_binding = intern_value_type(
        *list_meta, mutable_list_plan(element_binding), mutable_list_ops());
    REQUIRE(slot_binding != compact_binding);
    REQUIRE(slot_binding.ops_ref().kind == ValueOpsKind::MutableList);

    ListBuilder builder{element_binding, *list_meta};
    builder.push_back(Int{10});
    builder.push_back_unset();
    builder.push_back(Int{30});
    Value slot_value = builder.build(slot_binding);

    const auto slot_list = slot_value.as_list();
    REQUIRE(slot_list.size() == 3);
    CHECK(slot_list.element_valid(0));
    CHECK_FALSE(slot_list.element_valid(1));
    CHECK(slot_list.element_valid(2));
    CHECK(slot_list.at(0).checked_as<Int>() == Int{10});
    CHECK(slot_list.at(1).bound());
    CHECK_FALSE(slot_list.at(1).has_value());
    CHECK(slot_list.at(2).checked_as<Int>() == Int{30});

    Value compact_value{compact_binding};
    compact_binding.ops_ref().copy_assign_from(
        compact_binding, const_cast<void *>(compact_value.view().data()),
        slot_value.binding(), slot_value.view().data());

    const auto compact_list = compact_value.as_list();
    REQUIRE(compact_list.size() == 3);
    CHECK(compact_list.element_valid(0));
    CHECK_FALSE(compact_list.element_valid(1));
    CHECK(compact_list.element_valid(2));
    CHECK(compact_list.at(0).checked_as<Int>() == Int{10});
    CHECK(compact_list.at(1).bound());
    CHECK_FALSE(compact_list.at(1).has_value());
    CHECK(compact_list.at(2).checked_as<Int>() == Int{30});
}

TEST_CASE("list builders dispatch target transfer through the external owning binding")
{
    using namespace hgraph;

    const auto schemas = polymorphic_builder_schemas();
    const TypeRealizationOptions options{
        .polymorphic_compound_storage =
            PolymorphicCompoundStoragePolicy::Pooled,
    };
    const auto realization = TypeRealizationSnapshot::capture(
        TypeRegistry::instance(), options);
    TypeRealizationScope realization_scope{realization.get()};

    auto       &registry = TypeRegistry::instance();
    const auto *list_schema = registry.list(schemas.event);
    const auto  external_element = realization->type_for(schemas.event);
    const auto  external_list = realization->type_for(list_schema);
    const auto  graph_list = realization->graph_type_for(list_schema);
    REQUIRE(graph_list != external_list);
    REQUIRE(value_owning_type(graph_list) == external_list);

    const Value created = created_value(*realization, schemas);
    ListBuilder builder{external_element, *list_schema};
    builder.push_back(created.view());
    const Value result = builder.build(graph_list);

    REQUIRE(result.binding() == external_list);
    const auto values = result.as_list();
    REQUIRE(values.size() == 1);
    CHECK(values.at(0).binding() == external_element);
    check_event(values.at(0), schemas.created, "event");
}

TEST_CASE("compact containers convert elements between polymorphic realizations")
{
    struct Containers
    {
        hgraph::Value list;
        hgraph::Value set;
        hgraph::Value map;
        hgraph::Value queue;
        hgraph::Value cyclic;
    };

    const auto schemas = polymorphic_builder_schemas();
    const auto inline_realization = hgraph::TypeRealizationSnapshot::capture(
        hgraph::TypeRegistry::instance());
    const hgraph::TypeRealizationOptions pooled_options{
        .polymorphic_compound_storage =
            hgraph::PolymorphicCompoundStoragePolicy::Pooled,
    };
    const auto pooled_realization = hgraph::TypeRealizationSnapshot::capture(
        hgraph::TypeRegistry::instance(), pooled_options);
    REQUIRE(pooled_realization->inspect(schemas.event).representation ==
            hgraph::GraphValueRepresentation::PooledUnion);

    const auto *tuple_schema =
        hgraph::scalar_descriptor<hgraph::HomogeneousTuple<PolymorphicEvent>>::value_meta();
    const auto *text_schema =
        hgraph::scalar_descriptor<hgraph::Str>::value_meta();
    const hgraph::Value key{hgraph::Str{"order"}};

    const auto make_containers = [&](const hgraph::TypeRealizationSnapshot &realization) {
        hgraph::TypeRealizationScope scope{&realization};
        const auto event_binding = realization.type_for(schemas.event);
        const auto text_binding = realization.type_for(text_schema);
        const hgraph::Value created = created_value(realization, schemas);

        hgraph::ListBuilder list{event_binding, *tuple_schema};
        list.push_back(created.view());
        hgraph::SetBuilder set{event_binding};
        static_cast<void>(set.insert(created.view()));
        hgraph::MapBuilder map{text_binding, event_binding};
        map.set_item(key.view(), created.view());
        hgraph::QueueBuilder queue{event_binding};
        queue.push(created.view());
        hgraph::CyclicBufferBuilder cyclic{event_binding, 2};
        cyclic.push_back(created.view());

        return Containers{
            .list = list.build(),
            .set = set.build(),
            .map = map.build(),
            .queue = queue.build(),
            .cyclic = cyclic.build(),
        };
    };

    const auto inline_values = make_containers(*inline_realization);
    const auto pooled_values = make_containers(*pooled_realization);

    const auto copy_into = [](hgraph::ValueTypeRef target,
                              const hgraph::Value &source) {
        hgraph::Value result{target};
        target.ops_ref().copy_assign_from(
            target, const_cast<void *>(result.view().data()), source.binding(),
            source.view().data());
        return result;
    };

    const auto check_conversion = [&](const Containers &source,
                                      const hgraph::TypeRealizationSnapshot &target_realization) {
        hgraph::TypeRealizationScope scope{&target_realization};
        const auto event_binding = target_realization.type_for(schemas.event);
        const auto text_binding = target_realization.type_for(text_schema);

        const hgraph::Value list = copy_into(
            hgraph::compact_list_type(event_binding, *tuple_schema), source.list);
        REQUIRE(list.as_list().size() == 1);
        check_event(list.as_list().front(), schemas.created, "event");

        const hgraph::Value set = copy_into(
            hgraph::compact_set_type(event_binding), source.set);
        REQUIRE(set.as_set().size() == 1);
        check_event(*set.as_set().values().begin(), schemas.created, "event");

        const hgraph::Value map = copy_into(
            hgraph::compact_map_type(text_binding, event_binding), source.map);
        REQUIRE(map.as_map().size() == 1);
        check_event(map.as_map().at(key.view()), schemas.created, "event");

        const hgraph::Value queue = copy_into(
            hgraph::compact_queue_type(event_binding, 0), source.queue);
        REQUIRE(queue.as_queue().size() == 1);
        check_event(queue.as_queue().front(), schemas.created, "event");

        const hgraph::Value cyclic = copy_into(
            hgraph::compact_cyclic_buffer_type(event_binding, 2), source.cyclic);
        REQUIRE(cyclic.as_cyclic_buffer().size() == 1);
        check_event(cyclic.as_cyclic_buffer().front(), schemas.created, "event");
    };

    check_conversion(inline_values, *pooled_realization);
    check_conversion(pooled_values, *inline_realization);
}

TEST_CASE("list builders publish only the extent a fixed list declares", "[value-builders]")
{
    using namespace hgraph;

    // hgraph#2024: a fixed list has exactly its extent, so a builder given one
    // refuses to publish any other length -- and stays usable, so the caller
    // may finish the list. A bounded shaped array takes up to its extent and
    // an unbounded list any length.
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_descriptor<Int>::value_meta();
    const auto  element = ValuePlanFactory::instance().type_for(int_meta);
    const auto *fixed_zero = registry.fixed_list(int_meta, 0);
    const auto *fixed_two = registry.fixed_list(int_meta, 2);
    const auto *unbounded = registry.list(int_meta);
    REQUIRE(fixed_zero->is_fixed_size());
    REQUIRE_FALSE(unbounded->is_fixed_size());

    ListBuilder empty{element, *fixed_zero};
    CHECK(empty.build().as_list().size() == 0);

    ListBuilder overfull_empty{element, *fixed_zero};
    overfull_empty.push_back(Int{1});
    CHECK_THROWS_AS(overfull_empty.build(), std::invalid_argument);

    for (const std::size_t count : {std::size_t{0}, std::size_t{1}, std::size_t{3}})
    {
        ListBuilder wrong{element, *fixed_two};
        for (std::size_t index = 0; index < count; ++index) { wrong.push_back(Int{static_cast<Int>(index)}); }
        CHECK_THROWS_AS(wrong.build_storage(), std::invalid_argument);
    }

    ListBuilder fixed{element, *fixed_two};
    fixed.push_back(Int{1});
    CHECK_THROWS_AS(fixed.build(), std::invalid_argument);
    fixed.push_back(Int{2});
    const Value two = fixed.build();
    REQUIRE(two.as_list().size() == 2);
    CHECK(two.as_list().at(1).checked_as<Int>() == Int{2});

    // A bounded shaped-array dimension holds at most its extent.
    const auto *bounded = registry.array(int_meta, 2);
    for (const std::size_t count : {std::size_t{0}, std::size_t{1}, std::size_t{2}, std::size_t{3}})
    {
        ListBuilder array{element, *bounded};
        for (std::size_t index = 0; index < count; ++index) { array.push_back(Int{static_cast<Int>(index)}); }
        if (count <= 2) { CHECK(array.build().as_list().size() == count); }
        else { CHECK_THROWS_AS(array.build(), std::invalid_argument); }
    }

    // An unschemed builder publishes an unbounded list, but it may not be
    // materialised into a fixed target of another length.
    ListBuilder untyped{element};
    untyped.push_back(Int{1});
    CHECK_THROWS_AS(untyped.build(ValuePlanFactory::instance().type_for(fixed_two)), std::invalid_argument);

    for (const std::size_t count : {std::size_t{0}, std::size_t{1}, std::size_t{5}})
    {
        ListBuilder any{element, *unbounded};
        for (std::size_t index = 0; index < count; ++index) { any.push_back(Int{static_cast<Int>(index)}); }
        CHECK(any.build().as_list().size() == count);
    }
}

namespace
{
    /** Two containers of one type, where ``longer`` begins with ``shorter``. */
    void check_shorter_is_less(const hgraph::Value &shorter, const hgraph::Value &longer)
    {
        CHECK_FALSE(shorter.view().equals(longer.view()));
        CHECK_FALSE(longer.view().equals(shorter.view()));
        CHECK(shorter.view().compare(longer.view()) == std::partial_ordering::less);
        CHECK(longer.view().compare(shorter.view()) == std::partial_ordering::greater);
        CHECK(shorter.view().equals(shorter.view()));
        CHECK(longer.view().equals(longer.view()));
    }

    /** Two types of different field counts have no order. */
    void check_never_equal(const hgraph::Value &shorter, const hgraph::Value &longer)
    {
        CHECK_FALSE(shorter.view().equals(longer.view()));
        CHECK_FALSE(longer.view().equals(shorter.view()));
        CHECK(shorter.view().compare(longer.view()) == std::partial_ordering::unordered);
        CHECK(longer.view().compare(shorter.view()) == std::partial_ordering::unordered);
    }
}  // namespace

TEST_CASE("lists of different lengths differ in both orders", "[hgraph#2626]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_descriptor<Int>::value_meta();
    const auto  element  = ValuePlanFactory::instance().type_for(int_meta);

    // The compact list, the tuple[int, ...] and the slot-backed list. The last
    // shares the schema of the first, so the two also compare across layouts.
    const auto *list_meta  = registry.list(int_meta);
    const auto *tuple_meta = scalar_descriptor<HomogeneousTuple<Int>>::value_meta();
    const auto  compact    = compact_list_type(element, *list_meta);
    const auto  slots      = intern_value_type(*list_meta, mutable_list_plan(element), mutable_list_ops());
    const auto  tuple      = compact_list_type(element, *tuple_meta);
    const auto  make       = [&](const ValueTypeRef &type, std::initializer_list<Int> items, bool unset_tail = false) {
        ListBuilder builder{element, *type.schema()};
        for (const Int item : items) { builder.push_back(item); }
        if (unset_tail) { builder.push_back_unset(); }
        return builder.build(type);
    };

    for (const auto &[left, right] : {std::pair{compact, compact}, std::pair{slots, slots}, std::pair{tuple, tuple},
                                      std::pair{compact, slots}, std::pair{slots, compact}})
    {
        check_shorter_is_less(make(left, {1}), make(right, {1, 2}));
        check_shorter_is_less(make(left, {}), make(right, {1}));
        // An unset element is still an element.
        check_shorter_is_less(make(left, {1}), make(right, {1}, true));
        check_shorter_is_less(make(left, {}), make(right, {}, true));
        CHECK(make(left, {}).equals(make(right, {})));
        CHECK(make(left, {1, 2}).equals(make(right, {1, 2})));
    }

    const auto nested = [&](std::initializer_list<Int> items) {
        ListBuilder builder{compact, *registry.list(list_meta)};
        builder.push_back(make(compact, items));
        return builder.build();
    };
    check_shorter_is_less(nested({1}), nested({1, 2}));
    check_shorter_is_less(nested({}), nested({1}));
}

TEST_CASE("queues and cyclic buffers of different lengths differ in both orders", "[hgraph#2626]")
{
    using namespace hgraph;

    const auto element = ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
    const auto queue   = [&](std::initializer_list<Int> items) {
        QueueBuilder builder{element};
        for (const Int item : items) { builder.push(item); }
        return builder.build();
    };
    const auto cyclic = [&](std::initializer_list<Int> items) {
        CyclicBufferBuilder builder{element, 3};
        for (const Int item : items) { builder.push_back(item); }
        return builder.build();
    };
    check_shorter_is_less(queue({1}), queue({1, 2}));
    check_shorter_is_less(queue({}), queue({1}));
    check_shorter_is_less(cyclic({1}), cyclic({1, 2}));
    check_shorter_is_less(cyclic({}), cyclic({1}));
}

TEST_CASE("tuples and records of different lengths differ in both orders", "[hgraph#2626]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_descriptor<Int>::value_meta();
    const auto  make     = [](const ValueTypeMetaData *schema, std::initializer_list<Int> fields) {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema)};
        std::size_t   index = 0;
        for (const Int field : fields) { builder.set(index++, Value{field}); }
        return builder.build();
    };

    const auto *no_items = registry.tuple({});
    const auto *one_item = registry.tuple({int_meta});
    const auto *two_items = registry.tuple({int_meta, int_meta});
    check_never_equal(make(one_item, {1}), make(two_items, {1, 2}));
    check_never_equal(make(one_item, {1}), make(two_items, {1}));
    check_never_equal(make(no_items, {}), make(one_item, {1}));

    const auto *no_fields  = registry.un_named_bundle({});
    const auto *one_field  = registry.un_named_bundle({{"a", int_meta}});
    const auto *two_fields = registry.un_named_bundle({{"a", int_meta}, {"b", int_meta}});
    const auto *named_one  = registry.bundle("tests.lengths", "One", {{"a", int_meta}});
    const auto *named_two  = registry.bundle("tests.lengths", "Two", {{"a", int_meta}, {"b", int_meta}});
    check_never_equal(make(one_field, {1}), make(two_fields, {1, 2}));
    check_never_equal(make(one_field, {1}), make(two_fields, {1}));
    check_never_equal(make(no_fields, {}), make(one_field, {1}));
    check_never_equal(make(named_one, {1}), make(named_two, {1, 2}));
    // A named record compares with an unnamed one by its fields.
    check_never_equal(make(named_one, {1}), make(two_fields, {1, 2}));
    check_never_equal(make(one_field, {1}), make(named_two, {1, 2}));
    CHECK(make(named_two, {1, 2}).equals(make(two_fields, {1, 2})));

    // Of one type, the field that only one side has set decides.
    for (const auto *schema : {two_items, two_fields, named_two})
    {
        CHECK_FALSE(make(schema, {1}).equals(make(schema, {1, 2})));
        CHECK_FALSE(make(schema, {1, 2}).equals(make(schema, {1})));
        CHECK_FALSE(make(schema, {}).equals(make(schema, {1})));
        CHECK_FALSE(make(schema, {1}).equals(make(schema, {})));
    }
    CHECK_FALSE(make(named_two, {1}).equals(make(two_fields, {1, 2})));
    CHECK_FALSE(make(two_fields, {1, 2}).equals(make(named_two, {1})));
}
