#include <cstdio>
#include <chrono>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/registry_reset.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_input/target_link_structural_state.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <ostream>
#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace
{
    struct NoDefaultTSInputSnapshot
    {
        explicit NoDefaultTSInputSnapshot(std::int32_t value_) : value{value_} {}
        NoDefaultTSInputSnapshot() = delete;
        auto operator<=>(const NoDefaultTSInputSnapshot &) const = default;

        std::int32_t value;
    };

    std::ostream &operator<<(std::ostream &out, const NoDefaultTSInputSnapshot &value)
    {
        return out << value.value;
    }

    struct RecordingNotifiable : hgraph::Notifiable
    {
        std::vector<hgraph::DateTime> notified{};

        void notify(hgraph::DateTime modified_time) override
        {
            notified.push_back(modified_time);
        }
    };

    struct RerouteOnTick final : hgraph::Notifiable
    {
        RerouteOnTick(hgraph::TSOutputView source, hgraph::TSInputView &input, hgraph::TSOutput &route)
            : source_(std::move(source)), input_(input), route_(route) {
            source_.subscribe(this);
        }
        ~RerouteOnTick() override { source_.unsubscribe(this); }

        void notify(hgraph::DateTime time) override { input_.borrowed_ref(time).bind_output_sampled(route_.view(time), time); }

        hgraph::TSOutputView source_;
        hgraph::TSInputView &input_;
        hgraph::TSOutput    &route_;
    };

    [[nodiscard]] hgraph::TSEndpointSchema nested_input_schema(const hgraph::TSValueTypeMetaData *root,
                                                               const hgraph::TSValueTypeMetaData *nested,
                                                               const hgraph::TSValueTypeMetaData *scalar)
    {
        return hgraph::TSEndpointSchema::non_peered(
            root,
            {
                hgraph::TSEndpointSchema::peered(scalar),
                hgraph::TSEndpointSchema::non_peered(
                    nested,
                    {
                        hgraph::TSEndpointSchema::peered(scalar),
                    }),
            });
    }

    void set_output(hgraph::TSOutput &output, int value, hgraph::DateTime time)
    {
        hgraph::Value wrapped{value};
        auto mutation = output.view(time).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(wrapped.view()));
    }

    void set_list_output(hgraph::TSOutput &output, std::size_t index, int value, hgraph::DateTime time)
    {
        hgraph::Value wrapped{value};
        auto          view = output.view(time);
        auto          list = view.as_list();
        auto          mutation = list[index].begin_mutation(time);
        REQUIRE(mutation.copy_value_from(wrapped.view()));
    }

    void set_bundle_output(hgraph::TSOutput &output,
                           std::string_view field,
                           int value,
                           hgraph::DateTime time)
    {
        hgraph::Value wrapped{value};
        auto          view = output.view(time);
        auto          bundle = view.as_bundle();
        auto          mutation = bundle.field(field).begin_mutation(time);
        REQUIRE(mutation.copy_value_from(wrapped.view()));
    }

    template <typename Range>
    [[nodiscard]] auto collect_range(const Range &range)
    {
        using value_type = std::decay_t<decltype(*range.begin())>;
        std::vector<value_type> result;
        for (auto value : range) { result.emplace_back(std::move(value)); }
        return result;
    }

    template <typename Range>
    [[nodiscard]] std::size_t range_size(const Range &range)
    {
        std::size_t result = 0;
        for (auto it = range.begin(); it != range.end(); ++it) { ++result; }
        return result;
    }
}

TEST_CASE("TSInput target-link plans allocate structural state only for keyed slots", "[memory]")
{
    using namespace hgraph;
    using namespace hgraph::detail;

    // hgraph#1936: every non-keyed kind records a producer and its followers
    // (P1), so the scalar plan is the forwarding plan, not the bare storage.
    const auto &forwarding_plan = target_link_storage_plan_for(TSTypeKind::TS);
    const auto &set_plan = target_link_storage_plan_for(TSTypeKind::TSS);
    const auto &dict_plan = target_link_storage_plan_for(TSTypeKind::TSD);

    REQUIRE(&forwarding_plan == &target_link_storage_plan_for(TSTypeKind::TSL));
    REQUIRE(&forwarding_plan == &target_link_storage_plan_for(TSTypeKind::TSW));
    REQUIRE(&forwarding_plan == &target_link_storage_plan_for(TSTypeKind::TSB));
    REQUIRE(&forwarding_plan == &target_link_storage_plan_for(TSTypeKind::REF));
    REQUIRE(&forwarding_plan == &target_link_storage_plan_for(TSTypeKind::SIGNAL));
    REQUIRE(&set_plan == &dict_plan);
    REQUIRE(&forwarding_plan != &set_plan);
    // P11: the non-keyed plan adds the producer handle, the follower list and
    // the follower registration beside the base storage.
    REQUIRE(forwarding_plan.layout.size > sizeof(TSInputTargetLinkStorage));
    REQUIRE(set_plan.layout.size > sizeof(TSInputTargetLinkStorage));

    MemoryUtils::ErasedOwner<> common_storage{forwarding_plan};
    MemoryUtils::ErasedOwner<> structural_storage{set_plan};
    const auto *common_link =
        target_link_storage_access_for(TSTypeKind::TS).get_const(common_storage.data());
    const auto *structural_link =
        target_link_storage_access_for(TSTypeKind::TSS).get_const(structural_storage.data());

    REQUIRE(common_link != nullptr);
    REQUIRE(structural_link != nullptr);
    REQUIRE(static_cast<const void *>(common_link) == common_storage.data());
    REQUIRE(static_cast<const void *>(structural_link) == structural_storage.data());
    REQUIRE(static_cast<const void *>(&common_link->tracking) == common_storage.data());
    REQUIRE(static_cast<const void *>(&structural_link->tracking) == structural_storage.data());
}

TEST_CASE("TSInput storage caching excludes endpoint trees with owned payloads")
{
    using namespace hgraph;
    using detail::input_storage_type_is_realization_invariant;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *base = registry.bundle(
        "tests.ts_input_cache", "Base", {{"id", integer}}, {}, true);
    registry.bundle(
        "tests.ts_input_cache", "Leaf", {{"id", integer}, {"value", integer}}, {base});
    const auto *polymorphic = registry.ts(base);
    const auto *inner = registry.tsb("TSInputCacheableInner", {{"value", polymorphic}});
    const auto *root = registry.tsb("TSInputCacheableRoot", {{"scalar", ts}, {"inner", inner}});

    const auto all_peered = TSEndpointSchema::non_peered(
        root,
        {TSEndpointSchema::peered(ts),
         TSEndpointSchema::non_peered(inner, {TSEndpointSchema::peered(polymorphic)})});
    const auto owned_leaf = TSEndpointSchema::non_peered(
        root,
        {TSEndpointSchema::local(ts),
         TSEndpointSchema::non_peered(inner, {TSEndpointSchema::peered(polymorphic)})});
    const auto owned_subtree = TSEndpointSchema::non_peered(
        root,
        {TSEndpointSchema::peered(ts), TSEndpointSchema::local(inner)});

    REQUIRE(input_storage_type_is_realization_invariant(TSEndpointSchema::peered(root)));
    REQUIRE(input_storage_type_is_realization_invariant(all_peered));
    REQUIRE_FALSE(input_storage_type_is_realization_invariant(TSEndpointSchema::local(root)));
    REQUIRE_FALSE(input_storage_type_is_realization_invariant(owned_leaf));
    REQUIRE_FALSE(input_storage_type_is_realization_invariant(owned_subtree));
}

TEST_CASE("erased TSData and target-link contexts rebuild after registry reset")
{
    using namespace hgraph;

    for (int pass = 0; pass < 2; ++pass)
    {
        CAPTURE(pass);
        {
            auto       &registry = TypeRegistry::instance();
            auto       &factory = TSDataPlanFactory::instance();
            const auto *integer = registry.register_scalar<std::int32_t>("int32");
            const auto *scalar = registry.ts(integer);
            const auto *set = registry.tss(integer);
            const auto *dict = registry.tsd(integer, scalar);
            const auto *fixed_list = registry.tsl(scalar, 2);
            const auto *dynamic_list = registry.tsl(scalar);
            const auto *size_window = registry.tsw(integer, 3, 1);
            const auto *time_window = registry.tsw_duration(
                integer, TimeDelta{10}, TimeDelta{5});
            const auto *bundle = registry.tsb(
                "ErasedContextResetBundle", {{"value", scalar}, {"items", fixed_list}});

            // Construct and use each concrete TSData context family before
            // reset. The second pass proves that cache teardown destroys the
            // exact erased context and that fresh contexts can be published.
            TSData set_data{factory.data_type_for(set)};
            TSData dict_data{factory.data_type_for(dict)};
            TSData dynamic_list_data{factory.data_type_for(dynamic_list)};
            TSData size_window_data{factory.data_type_for(size_window)};
            TSData time_window_data{factory.data_type_for(time_window)};
            Value  key{std::int32_t{1}};
            Value  value{std::int32_t{42}};
            auto   set_root = set_data.view();
            auto   dict_root = dict_data.view();
            auto   dynamic_list_root = dynamic_list_data.view();
            auto   size_window_root = size_window_data.view();
            auto   time_window_root = time_window_data.view();
            {
                auto mutation = set_root.as_set().begin_mutation(MIN_ST);
                REQUIRE(mutation.add(key.view()));
            }
            {
                auto mutation = dict_root.as_dict().begin_mutation(MIN_ST);
                auto child = mutation.at(key.view());
                auto child_mutation = child.begin_mutation(MIN_ST);
                REQUIRE(child_mutation.copy_value_from(value.view()));
            }
            {
                auto mutation = size_window_root.as_window().begin_mutation(MIN_ST);
                mutation.push(value.view());
            }
            {
                auto mutation = time_window_root.as_window().begin_mutation(MIN_ST);
                mutation.push(value.view());
            }
            REQUIRE(set_root.as_set().contains(key.view()));
            REQUIRE(dict_root.as_dict().contains(key.view()));
            REQUIRE(set_root.current_delta_value().as_bundle().at("removed").as_set().empty());
            REQUIRE(dict_root.current_delta_value().as_bundle().at("modified").as_map().at(key.view()).equals(value.view()));
            REQUIRE(dynamic_list_root.schema() == dynamic_list);
            REQUIRE(size_window_root.as_window().back().checked_as<std::int32_t>() == 42);
            REQUIRE(time_window_root.as_window().back().checked_as<std::int32_t>() == 42);

            // Base, keyed-slot, indexed, and both window target-link
            // strategies all publish stable pointers into their erased owners.
            TSInput scalar_input{TSInputBuilderFactory::checked_builder_for(
                *scalar, TSEndpointSchema::peered(scalar))};
            TSInput set_input{TSInputBuilderFactory::checked_builder_for(
                *set, TSEndpointSchema::peered(set))};
            TSInput dict_input{TSInputBuilderFactory::checked_builder_for(
                *dict, TSEndpointSchema::peered(dict))};
            TSInput dynamic_list_input{TSInputBuilderFactory::checked_builder_for(
                *dynamic_list, TSEndpointSchema::peered(dynamic_list))};
            TSInput size_window_input{TSInputBuilderFactory::checked_builder_for(
                *size_window, TSEndpointSchema::peered(size_window))};
            TSInput time_window_input{TSInputBuilderFactory::checked_builder_for(
                *time_window, TSEndpointSchema::peered(time_window))};
            const auto list_endpoint = TSEndpointSchema::non_peered_list(
                fixed_list, TSEndpointSchema::peered(scalar));
            const auto bundle_endpoint = TSEndpointSchema::non_peered(
                bundle, {TSEndpointSchema::peered(scalar), list_endpoint});
            TSInput bundle_input{TSInputBuilderFactory::checked_builder_for(
                *bundle, bundle_endpoint)};

            REQUIRE(scalar_input.schema() == scalar);
            auto set_input_root = set_input.view();
            auto dict_input_root = dict_input.view();
            auto dynamic_list_input_root = dynamic_list_input.view();
            auto size_window_input_root = size_window_input.view();
            auto time_window_input_root = time_window_input.view();
            auto bundle_input_root = bundle_input.view();
            REQUIRE(set_input_root.as_set().is_bindable());
            REQUIRE(dict_input_root.as_dict().is_bindable());
            REQUIRE(dynamic_list_input_root.as_list().is_bindable());
            REQUIRE(size_window_input_root.as_window().is_bindable());
            REQUIRE(time_window_input_root.as_window().is_bindable());
            auto bundle_view = bundle_input_root.as_bundle();
            REQUIRE(bundle_view.field("value").is_bindable());
            auto bundle_items = bundle_view.field("items");
            auto bundle_list = bundle_items.as_list();
            REQUIRE(bundle_list[1].is_bindable());
        }

        if (pass == 0) { reset_all_registries(); }
    }
}

TEST_CASE("cached TSInput builders resolve owned polymorphic storage in each graph realization")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle(
        "tests.ts_input_cache.realization", "Base", {{"id", integer}}, {}, true);
    registry.bundle(
        "tests.ts_input_cache.realization", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *polymorphic = registry.ts(base);
    const auto endpoint = TSEndpointSchema::local(polymorphic);

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*polymorphic, endpoint);
        first_input = builder->make_input();
    }
    const auto first_binding = first_input.view().data_view().layout().value_binding;
    REQUIRE(first_binding == first_snapshot->type_for(base));

    registry.bundle(
        "tests.ts_input_cache.realization", "Second",
        {{"id", integer}, {"value", integer}, {"other", integer}}, {base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);
    REQUIRE(second_snapshot != first_snapshot);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*polymorphic, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second_binding = second_input.view().data_view().layout().value_binding;
    REQUIRE(second_binding == second_snapshot->type_for(base));
    REQUIRE(second_binding != first_binding);
}

TEST_CASE("cached composite TSInput builders re-realize owned polymorphic leaves")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle(
        "tests.ts_input_cache.composite", "Base", {{"id", integer}}, {}, true);
    registry.bundle(
        "tests.ts_input_cache.composite", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *polymorphic = registry.ts(base);
    const auto *scalar = registry.ts(integer);
    const auto *root = registry.tsb(
        "TSInputCacheCompositeRoot", {{"owned", polymorphic}, {"peered", scalar}});
    const auto endpoint = TSEndpointSchema::non_peered(
        root, {TSEndpointSchema::local(polymorphic), TSEndpointSchema::peered(scalar)});
    const auto owned_binding = [](TSInput &input) {
        auto root_view = input.view();
        auto bundle = root_view.as_bundle();
        return bundle.field("owned").data_view().layout().value_binding;
    };

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*root, endpoint);
        first_input = builder->make_input();
    }
    const auto first_binding = owned_binding(first_input);
    REQUIRE(first_binding == first_snapshot->type_for(base));

    registry.bundle(
        "tests.ts_input_cache.composite", "Second",
        {{"id", integer}, {"value", integer}, {"other", integer}}, {base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*root, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second_binding = owned_binding(second_input);
    REQUIRE(second_binding == second_snapshot->type_for(base));
    REQUIRE(second_binding != first_binding);
}

TEST_CASE("cached owned TSS inputs re-realize polymorphic keys")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle("tests.ts_input_cache.tss", "Base", {{"id", integer}}, {}, true);
    registry.bundle("tests.ts_input_cache.tss", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *schema = registry.tss(base);
    const auto endpoint = TSEndpointSchema::local(schema);
    const auto key_binding = [](TSInput &input)
    {
        auto root = input.view();
        return root.as_set().data_view().layout().key_binding;
    };

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        first_input = builder->make_input();
    }
    const auto first_binding = key_binding(first_input);
    auto first_root = first_input.view();
    const auto *first_plan = first_root.data_view().storage_type().plan();
    REQUIRE(first_binding == first_snapshot->type_for(base));

    registry.bundle("tests.ts_input_cache.tss", "Second", {{"id", integer}, {"value", integer}, {"other", integer}},
                    {base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second_binding = key_binding(second_input);
    auto second_root = second_input.view();
    const auto *second_plan = second_root.data_view().storage_type().plan();
    REQUIRE(second_binding == second_snapshot->type_for(base));
    REQUIRE(second_binding != first_binding);
    REQUIRE(second_plan != first_plan);
}

TEST_CASE("cached owned TSD inputs re-realize polymorphic keys and values")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *key_base = registry.bundle("tests.ts_input_cache.tsd_key", "Base", {{"id", integer}}, {}, true);
    const auto *value_base = registry.bundle("tests.ts_input_cache.tsd_value", "Base", {{"id", integer}}, {}, true);
    registry.bundle("tests.ts_input_cache.tsd_key", "First", {{"id", integer}, {"value", integer}}, {key_base});
    registry.bundle("tests.ts_input_cache.tsd_value", "First", {{"id", integer}, {"value", integer}}, {value_base});
    const auto *schema = registry.tsd(key_base, registry.ts(value_base));
    const auto endpoint = TSEndpointSchema::local(schema);
    const auto bindings = [](TSInput &input)
    {
        auto root = input.view();
        auto dict = root.as_dict();
        auto data = dict.data_view();
        const auto &layout = data.layout();
        return std::pair{layout.key_binding, layout.element_layout->value_binding};
    };

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        first_input = builder->make_input();
    }
    const auto first = bindings(first_input);
    auto first_root = first_input.view();
    const auto *first_plan = first_root.data_view().storage_type().plan();
    REQUIRE(first.first == first_snapshot->type_for(key_base));
    REQUIRE(first.second == first_snapshot->type_for(value_base));

    registry.bundle("tests.ts_input_cache.tsd_key", "Second", {{"id", integer}, {"value", integer}, {"other", integer}},
                    {key_base});
    registry.bundle("tests.ts_input_cache.tsd_value", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {value_base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second = bindings(second_input);
    auto second_root = second_input.view();
    const auto *second_plan = second_root.data_view().storage_type().plan();
    REQUIRE(second.first == second_snapshot->type_for(key_base));
    REQUIRE(second.second == second_snapshot->type_for(value_base));
    REQUIRE(second.first != first.first);
    REQUIRE(second.second != first.second);
    REQUIRE(second_plan != first_plan);
}

TEST_CASE("cached composite TSD inputs re-realize polymorphic keys and owned "
          "values")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *key_base =
        registry.bundle("tests.ts_input_cache.composite_tsd_key", "Base", {{"id", integer}}, {}, true);
    const auto *value_base =
        registry.bundle("tests.ts_input_cache.composite_tsd_value", "Base", {{"id", integer}}, {}, true);
    registry.bundle("tests.ts_input_cache.composite_tsd_key", "First", {{"id", integer}, {"value", integer}},
                    {key_base});
    registry.bundle("tests.ts_input_cache.composite_tsd_value", "First", {{"id", integer}, {"value", integer}},
                    {value_base});
    const auto *element = registry.ts(value_base);
    const auto *schema = registry.tsd(key_base, element);
    const auto endpoint = TSEndpointSchema::non_peered_dict(schema, TSEndpointSchema::local(element));
    const auto bindings = [](TSInput &input)
    {
        auto root = input.view();
        auto dict = root.as_dict();
        auto data = dict.data_view();
        const auto &layout = data.layout();
        return std::pair{layout.key_binding, layout.element_layout->value_binding};
    };

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        first_input = builder->make_input();
    }
    const auto first = bindings(first_input);
    auto first_root = first_input.view();
    const auto *first_plan = first_root.data_view().storage_type().plan();
    REQUIRE(first.first == first_snapshot->type_for(key_base));
    REQUIRE(first.second == first_snapshot->type_for(value_base));

    registry.bundle("tests.ts_input_cache.composite_tsd_key", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {key_base});
    registry.bundle("tests.ts_input_cache.composite_tsd_value", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {value_base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second = bindings(second_input);
    auto second_root = second_input.view();
    const auto *second_plan = second_root.data_view().storage_type().plan();
    REQUIRE(second.first == second_snapshot->type_for(key_base));
    REQUIRE(second.second == second_snapshot->type_for(value_base));
    REQUIRE(second.first != first.first);
    REQUIRE(second.second != first.second);
    REQUIRE(second_plan != first_plan);
}

TEST_CASE("cached owned dynamic TSL inputs re-realize polymorphic elements")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle("tests.ts_input_cache.dynamic_tsl", "Base", {{"id", integer}}, {}, true);
    registry.bundle("tests.ts_input_cache.dynamic_tsl", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *schema = registry.tsl(registry.ts(base));
    const auto endpoint = TSEndpointSchema::local(schema);
    const auto element_binding = [](TSInput &input)
    {
        auto root = input.view();
        auto list = root.as_list();
        auto data = list.data_view();
        const auto &layout = static_cast<const FixedTSLDataLayout &>(data.layout());
        return layout.element_layout->value_binding;
    };

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        first_input = builder->make_input();
    }
    const auto first_binding = element_binding(first_input);
    auto first_root = first_input.view();
    const auto *first_plan = first_root.data_view().storage_type().plan();
    REQUIRE(first_binding == first_snapshot->type_for(base));

    registry.bundle("tests.ts_input_cache.dynamic_tsl", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second_binding = element_binding(second_input);
    auto second_root = second_input.view();
    const auto *second_plan = second_root.data_view().storage_type().plan();
    REQUIRE(second_binding == second_snapshot->type_for(base));
    REQUIRE(second_binding != first_binding);
    REQUIRE(second_plan == first_plan);
}

TEST_CASE("cached owned TSW inputs re-realize polymorphic elements")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle("tests.ts_input_cache.tsw", "Base", {{"id", integer}}, {}, true);
    registry.bundle("tests.ts_input_cache.tsw", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *schema = registry.tsw(base, 3, 1);
    const auto endpoint = TSEndpointSchema::local(schema);
    const auto element_binding = [](TSInput &input)
    {
        auto root = input.view();
        return root.as_window().data_view().layout().element_binding;
    };

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        first_input = builder->make_input();
    }
    const auto first_binding = element_binding(first_input);
    auto first_root = first_input.view();
    const auto *first_plan = first_root.data_view().storage_type().plan();
    REQUIRE(first_binding == first_snapshot->type_for(base));

    registry.bundle("tests.ts_input_cache.tsw", "Second", {{"id", integer}, {"value", integer}, {"other", integer}},
                    {base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*schema, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second_binding = element_binding(second_input);
    auto second_root = second_input.view();
    const auto *second_plan = second_root.data_view().storage_type().plan();
    REQUIRE(second_binding == second_snapshot->type_for(base));
    REQUIRE(second_binding != first_binding);
    REQUIRE(second_plan != first_plan);
}

TEST_CASE("cached wholly owned fixed inputs re-realize nested keyed and dynamic storage")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *key_base =
        registry.bundle("tests.ts_input_cache.nested_key", "Base", {{"id", integer}}, {}, true);
    const auto *dict_base =
        registry.bundle("tests.ts_input_cache.nested_dict", "Base", {{"id", integer}}, {}, true);
    const auto *list_base =
        registry.bundle("tests.ts_input_cache.nested_list", "Base", {{"id", integer}}, {}, true);
    registry.bundle("tests.ts_input_cache.nested_key", "First", {{"id", integer}, {"value", integer}}, {key_base});
    registry.bundle("tests.ts_input_cache.nested_dict", "First", {{"id", integer}, {"value", integer}},
                    {dict_base});
    registry.bundle("tests.ts_input_cache.nested_list", "First", {{"id", integer}, {"value", integer}},
                    {list_base});

    const auto *dict = registry.tsd(key_base, registry.ts(dict_base));
    const auto *list = registry.tsl(registry.ts(list_base));
    const auto *root = registry.tsb("TSInputCacheNestedOwnedRoot", {{"dict", dict}, {"list", list}});
    const auto endpoint = TSEndpointSchema::local(root);
    const auto bindings = [](TSInput &input)
    {
        auto root_view = input.view();
        auto bundle = root_view.data_view().as_bundle();
        auto dict_data = bundle.field("dict");
        auto list_data = bundle.field("list");
        const auto &dict_layout =
            static_cast<const TSDDataLayout &>(dict_data.layout());
        const auto &list_layout =
            static_cast<const FixedTSLDataLayout &>(list_data.layout());
        return std::tuple{
            dict_layout.key_binding,
            dict_layout.element_layout->value_binding,
            list_layout.element_layout->value_binding,
        };
    };

    const auto first_snapshot = TypeRealizationSnapshot::capture(registry);
    const TSInputBuilder *builder = nullptr;
    TSInput first_input;
    {
        TypeRealizationScope scope{first_snapshot.get()};
        builder = &TSInputBuilderFactory::checked_builder_for(*root, endpoint);
        first_input = builder->make_input();
    }
    const auto first = bindings(first_input);
    REQUIRE(std::get<0>(first) == first_snapshot->type_for(key_base));
    REQUIRE(std::get<1>(first) == first_snapshot->type_for(dict_base));
    REQUIRE(std::get<2>(first) == first_snapshot->type_for(list_base));

    registry.bundle("tests.ts_input_cache.nested_key", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {key_base});
    registry.bundle("tests.ts_input_cache.nested_dict", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {dict_base});
    registry.bundle("tests.ts_input_cache.nested_list", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {list_base});
    const auto second_snapshot = TypeRealizationSnapshot::capture(registry);

    TSInput second_input;
    {
        TypeRealizationScope scope{second_snapshot.get()};
        const auto &reused = TSInputBuilderFactory::checked_builder_for(*root, endpoint);
        REQUIRE(&reused == builder);
        second_input = reused.make_input();
    }
    const auto second = bindings(second_input);
    REQUIRE(std::get<0>(second) == second_snapshot->type_for(key_base));
    REQUIRE(std::get<1>(second) == second_snapshot->type_for(dict_base));
    REQUIRE(std::get<2>(second) == second_snapshot->type_for(list_base));
    REQUIRE(std::get<0>(second) != std::get<0>(first));
    REQUIRE(std::get<1>(second) != std::get<1>(first));
    REQUIRE(std::get<2>(second) != std::get<2>(first));
}

TEST_CASE("TSInput builds a non-peered TSB root with nested peered terminals")
{
    using namespace hgraph;

    static_assert(!std::is_copy_constructible_v<TSInputView>);
    static_assert(!std::is_copy_assignable_v<TSInputView>);
    static_assert(std::is_move_constructible_v<TSInputView>);
    static_assert(!std::is_copy_constructible_v<TSSInputView>);
    static_assert(!std::is_copy_constructible_v<TSDInputView>);
    static_assert(!std::is_copy_constructible_v<TSBInputView>);
    static_assert(!std::is_copy_constructible_v<TSLInputView>);
    static_assert(!std::is_copy_constructible_v<TSWInputView>);

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *nested   = registry.tsb("TSInputNested", {{"x", ts_int}});
    const auto *root     = registry.tsb("TSInputRoot", {{"a", ts_int}, {"nested", nested}});

    auto        schema  = nested_input_schema(root, nested, ts_int);
    const auto &builder = TSInputBuilderFactory::checked_builder_for(*root, schema);
    TSOutput output{*ts_int};
    TSOutput replacement{*ts_int};
    const auto t1 = MIN_ST;
    set_output(output, 42, t1);
    set_output(replacement, 99, t1);

    TSInput     input   = builder.make_input();

    REQUIRE(input.has_value());
    REQUIRE(input.schema() == root);

    auto input_root_view = input.view();
    REQUIRE_FALSE(input_root_view.has_parent_input());
    REQUIRE_FALSE(input_root_view.is_bindable());
    REQUIRE(input_root_view.bound());
    auto root_view = input_root_view.as_bundle();
    REQUIRE_FALSE(root_view.is_bindable());
    REQUIRE(root_view.bound());
    REQUIRE(root_view.size() == 2);
    REQUIRE(root_view.has_field("a"));
    REQUIRE(root_view.has_field("nested"));

    auto scalar = root_view.field("a");
    REQUIRE(scalar.has_parent_input());
    auto scalar_parent = scalar.parent_input();
    REQUIRE(scalar_parent.schema() == root);
    REQUIRE(scalar_parent.data_view().data() == input_root_view.data_view().data());
    REQUIRE(scalar.is_bindable());
    REQUIRE_FALSE(scalar.bound());
    REQUIRE_FALSE(scalar.valid());
    scalar.bind_output(output.view(t1));
    REQUIRE(scalar.bound());
    REQUIRE(input_root_view.bound());
    REQUIRE(root_view.bound());
    REQUIRE(scalar.valid());
    REQUIRE(scalar.value().checked_as<std::int32_t>() == 42);

    scalar.bind_output(replacement.view(t1));
    REQUIRE(scalar.bound());
    REQUIRE(scalar.valid());
    REQUIRE(scalar.value().checked_as<std::int32_t>() == 99);

    auto nested_input_view = input.view();
    auto nested_root = nested_input_view.as_bundle();
    auto nested_field = nested_root.field("nested");
    REQUIRE_FALSE(nested_field.is_bindable());
    REQUIRE(nested_field.bound());
    auto nested_bundle = nested_field.as_bundle();
    REQUIRE_FALSE(nested_bundle.is_bindable());
    REQUIRE(nested_bundle.bound());
    auto nested_leaf = nested_bundle.field("x");
    REQUIRE(nested_field.has_parent_input());
    auto nested_parent = nested_field.parent_input();
    REQUIRE(nested_parent.schema() == root);
    REQUIRE(nested_leaf.has_parent_input());
    auto leaf_parent = nested_leaf.parent_input();
    REQUIRE(leaf_parent.schema() == nested);
    REQUIRE(leaf_parent.has_parent_input());
    REQUIRE(nested_leaf.is_bindable());
    REQUIRE_FALSE(nested_leaf.bound());
    REQUIRE_FALSE(nested_leaf.valid());
    nested_leaf.bind_output(output.view(t1));
    REQUIRE(nested_leaf.bound());
    REQUIRE(nested_field.bound());
    REQUIRE(nested_bundle.bound());
    REQUIRE(nested_leaf.valid());
    REQUIRE(nested_leaf.value().checked_as<std::int32_t>() == 42);
}

TEST_CASE("TSInput dynamic storage metrics include activation and target-link tries", "[memory]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *root = registry.tsb("TSInputMetricsRoot", {{"value", ts_int}});
    const auto endpoint = TSEndpointSchema::non_peered(
        root, {TSEndpointSchema::peered(ts_int)});

    TSInput input{TSInputBuilderFactory::checked_builder_for(*root, endpoint)};
    TSOutput output{*ts_int};
    auto binding_root = input.view();
    auto binding = binding_root.as_bundle();
    binding.field("value").bind_output(output.view());
    const auto passive = input.dynamic_storage_metrics();

    RecordingNotifiable notifier;
    auto active_root = input.view(&notifier);
    auto active = active_root.as_bundle();
    active.field("value").make_active();
    const auto active_metrics = input.dynamic_storage_metrics();
    CHECK(active_metrics.live_bytes > passive.live_bytes);
    CHECK(active_metrics.reserved_bytes > passive.reserved_bytes);
    CHECK(active_metrics.reserved_bytes >= active_metrics.live_bytes);
}

TEST_CASE("TSInput peered target children expose read-only structural parents")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *nested   = registry.tsb("TSInputPeeredNested", {{"x", ts_int}});
    const auto *root     = registry.tsb("TSInputPeeredRoot", {{"nested", nested}});

    TSOutput output{*root};
    TSInput input{TSInputBuilderFactory::checked_builder_for(
        *root, TSEndpointSchema::peered(root))};
    input.view().bind_output(output.view());

    auto input_root = input.view();
    auto root_bundle = input_root.as_bundle();
    auto nested_input = root_bundle.field("nested");
    auto nested_bundle = nested_input.as_bundle();
    auto leaf_input = nested_bundle.field("x");

    REQUIRE_FALSE(input_root.has_parent_input());
    REQUIRE(nested_input.has_parent_input());
    REQUIRE(nested_input.parent_input().schema() == root);
    REQUIRE(leaf_input.has_parent_input());
    auto leaf_parent = leaf_input.parent_input();
    REQUIRE(leaf_parent.schema() == nested);
    REQUIRE(leaf_parent.has_parent_input());
    REQUIRE(leaf_parent.parent_input().schema() == root);
}

TEST_CASE("TSInput dynamic storage metrics do not follow borrowed output storage", "[memory]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);

    TSOutput output{*ts_int};
    RecordingNotifiable first;
    RecordingNotifiable second;
    output.subscribe(&first);
    output.subscribe(&second);
    REQUIRE(output.dynamic_storage_metrics().live_bytes > 0);

    TSInput input{TSInputBuilderFactory::checked_builder_for(
        *ts_int, TSEndpointSchema::peered(ts_int))};
    input.view().bind_output(output.view());

    CHECK(input.dynamic_storage_metrics().live_bytes == 0);
    CHECK(input.dynamic_storage_metrics().reserved_bytes == 0);

    output.unsubscribe(&second);
    output.unsubscribe(&first);
}

TEST_CASE("TSInput construction uses generic endpoint annotations")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    (void)registry.register_scalar<Int>("int");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root     = registry.tsb("TSInputAnnotatedRoot", {{"items", list}});

    const auto list_annotation = TSEndpointSchema::non_peered_list(
        list,
        TSEndpointSchema::peered(ts_int));
    REQUIRE(list_annotation.is_non_peered());
    REQUIRE(list_annotation.child_count() == 2);
    REQUIRE(list_annotation.child(0).is_peered());
    REQUIRE(list_annotation.child(1).schema() == ts_int);

    const auto input_annotation = TSEndpointSchema::non_peered(root, {list_annotation});
    const auto plan = TSInputPlanFactory::compile(*root, input_annotation);
    REQUIRE(plan.schema().kind == TSTypeKind::TSB);
    REQUIRE(plan.endpoint_schema().child(0).child_count() == 2);

    const auto input_with_peered_child = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(list),
        });
    REQUIRE_NOTHROW(TSInputPlanFactory::compile(*root, input_with_peered_child));

    REQUIRE_THROWS_AS(
        TSEndpointSchema::non_peered(
            root,
            {
                TSEndpointSchema::peered(ts_int),
            }),
        std::invalid_argument);
}

TEST_CASE("TSInput active non-peered prefixes schedule through peered terminal notifications")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root     = registry.tsb("TSInputListRoot", {{"items", list}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int)),
        });

    TSOutput lhs{*ts_int};
    TSOutput rhs{*ts_int};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    auto input_root_view = input.view();
    auto input_root = input_root_view.as_bundle();
    auto list_view = input_root.field("items");
    auto list_children = list_view.as_list();
    list_children[0].bind_output(lhs.view());
    list_children[1].bind_output(rhs.view());

    RecordingNotifiable recorder;
    auto active_root_view = input.view(&recorder);
    auto active_root = active_root_view.as_bundle();
    auto active_list = active_root.field("items");
    active_list.make_active();
    REQUIRE(active_list.active());

    const auto t1 = MIN_ST + TimeDelta{1};
    const auto t2 = t1 + TimeDelta{1};
    set_output(lhs, 1, t1);
    set_output(rhs, 2, t2);

    REQUIRE(recorder.notified == std::vector<DateTime>{t1, t2});

    active_list.make_passive();
    REQUIRE_FALSE(active_list.active());

    const auto t3 = t2 + TimeDelta{1};
    set_output(lhs, 3, t3);
    REQUIRE(recorder.notified == std::vector<DateTime>{t1, t2});
}

TEST_CASE("TSInput target binding updates non-peered bundle and list prefixes")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root     = registry.tsb("TSInputRecursiveBindingRoot", {{"items", list}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int)),
        });

    TSOutput first_output{*ts_int};
    TSOutput second_output{*ts_int};
    TSOutput root_output{*root};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    const auto t1 = MIN_ST + TimeDelta{20};
    const auto t2 = t1 + TimeDelta{1};

    set_output(first_output, 10, t1);

    auto input_root = input.view(nullptr, t1);
    REQUIRE(input_root.evaluation_time() == t1);
    REQUIRE(input_root.borrowed_ref(t2).evaluation_time() == t2);
    REQUIRE(input_root.type_ref().record() != nullptr);
    REQUIRE(input_root.type_ref());
    REQUIRE(std::string{input_root.type_ref().record()->implementation_name()} == "ts.fixed.input.composite");
    REQUIRE_FALSE(input_root.is_bindable());
    REQUIRE(input_root.bound());
    REQUIRE_FALSE(input_root.valid());
    REQUIRE_THROWS_AS(input_root.bind_output(root_output.view(t1)), std::logic_error);

    auto bundle = input_root.as_bundle();
    auto items = bundle.field("items");
    REQUIRE_FALSE(items.is_bindable());
    REQUIRE(items.bound());
    auto list_view = items.as_list();
    REQUIRE_FALSE(list_view.is_bindable());
    REQUIRE(list_view.bound());
    REQUIRE(list_view[0].is_bindable());
    REQUIRE_FALSE(list_view[0].bound());
    list_view[0].bind_output(first_output.view(t1));

    REQUIRE(input_root.valid());
    // ``all_valid`` is one level deep: the root bundle asks its only child
    // (``items``) for ``valid``, not for ``all_valid``. ``items`` is valid
    // because element 0 is bound, so the root is all_valid even though the
    // list beneath it is only partly bound. See the ``items`` assertion below.
    REQUIRE(input_root.all_valid());
    REQUIRE(input_root.modified());
    REQUIRE(input_root.last_modified_time() == t1);

    const auto keys = collect_range(bundle.keys());
    REQUIRE(keys.size() == 1);
    REQUIRE(std::string{keys[0]} == "items");
    const auto valid_keys = collect_range(bundle.valid_keys());
    REQUIRE(valid_keys.size() == 1);
    REQUIRE(std::string{valid_keys[0]} == "items");
    const auto modified_keys = collect_range(bundle.modified_keys());
    REQUIRE(modified_keys.size() == 1);
    REQUIRE(std::string{modified_keys[0]} == "items");
    REQUIRE(range_size(bundle.values()) == 1);
    REQUIRE(range_size(bundle.valid_items()) == 1);
    auto bundle_modified_items = collect_range(bundle.modified_items());
    REQUIRE(bundle_modified_items.size() == 1);
    REQUIRE(std::string{bundle_modified_items[0].first} == "items");
    REQUIRE(input_root.value().is_bundle());
    REQUIRE(input_root.value().binding().ops_ref().kind == ValueOpsKind::Indexed);

    REQUIRE(items.type_ref().record() != nullptr);
    REQUIRE(items.type_ref());
    REQUIRE(items.valid());
    REQUIRE_FALSE(items.all_valid());
    REQUIRE(items.last_modified_time() == t1);

    REQUIRE(list_view.size() == 2);
    REQUIRE(range_size(list_view.values()) == 2);
    auto list_valid_items = collect_range(list_view.valid_items());
    REQUIRE(list_valid_items.size() == 1);
    REQUIRE(list_valid_items[0].first == 0);
    REQUIRE(list_valid_items[0].second.value().checked_as<std::int32_t>() == 10);
    REQUIRE(list_view[0].type_ref().record() != nullptr);
    REQUIRE(list_view[0].type_ref());
    REQUIRE(list_view[0].evaluation_time() == t1);
    auto list_modified_items = collect_range(list_view.modified_items());
    REQUIRE(list_modified_items.size() == 1);
    REQUIRE(list_modified_items[0].first == 0);
    REQUIRE(list_view[0].valid());
    REQUIRE_FALSE(list_view[1].valid());

    set_output(second_output, 20, t2);

    auto t2_root = input.view(nullptr, t2);
    auto t2_bundle = t2_root.as_bundle();
    auto t2_items  = t2_bundle.field("items");
    auto t2_list   = t2_items.as_list();
    REQUIRE(t2_list[1].is_bindable());
    REQUIRE_FALSE(t2_list[1].bound());
    t2_list[1].bind_output(second_output.view(t2));

    REQUIRE(t2_root.valid());
    REQUIRE(t2_root.all_valid());
    REQUIRE(t2_root.modified());
    REQUIRE(t2_root.last_modified_time() == t2);

    REQUIRE(range_size(t2_list.valid_values()) == 2);
    REQUIRE(range_size(t2_list.modified_values()) == 1);
    auto t2_modified_items = collect_range(t2_list.modified_items());
    REQUIRE(t2_modified_items.size() == 1);
    REQUIRE(t2_modified_items[0].first == 1);
    REQUIRE(t2_modified_items[0].second.value().checked_as<std::int32_t>() == 20);

    REQUIRE_THROWS_AS(t2_root.unbind_output(), std::logic_error);
    t2_list[0].unbind_output();
    t2_list[1].unbind_output();
    REQUIRE_FALSE(t2_root.valid());
    REQUIRE_FALSE(t2_items.valid());
}

TEST_CASE("TSInput data views project non-peered prefixes")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root_schema = registry.tsb("TSInputDataViewNonPeeredRoot", {{"items", list}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root_schema,
        {
            TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int)),
        });

    TSOutput first_output{*ts_int};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root_schema, input_schema)};

    const auto t1 = MIN_ST + TimeDelta{40};
    set_output(first_output, 11, t1);

    auto root_view = input.view(nullptr, t1);
    auto bundle = root_view.as_bundle();
    auto items = bundle.field("items");
    auto list_view = items.as_list();
    list_view[0].bind_output(first_output.view(t1));

    auto root_data = root_view.data_view().borrowed_ref();
    REQUIRE(root_data.valid());
    REQUIRE(root_data.schema() == input.schema());
    REQUIRE(root_data.type_ref().record() == root_view.type_ref().record());
    REQUIRE(root_data.has_current_value());
    // One level deep: the root asks ``items`` for ``valid``, which is true.
    REQUIRE(root_data.all_valid());
    REQUIRE(root_data.modified(t1));

    auto bundle_data = root_data.as_bundle();
    REQUIRE(bundle_data.size() == 1);
    auto items_data = bundle_data.field("items");
    REQUIRE(items_data.valid());
    REQUIRE(items_data.schema() == list);
    REQUIRE(items_data.has_current_value());
    REQUIRE_FALSE(items_data.all_valid());
    REQUIRE(items_data.modified(t1));

    auto list_data = items_data.as_list();
    REQUIRE(list_data.size() == 2);
    REQUIRE(range_size(list_data.valid_items()) == 1);
    auto first_child = list_data[0];
    REQUIRE(first_child.valid());
    REQUIRE(first_child.schema() == ts_int);
    REQUIRE(first_child.value().checked_as<std::int32_t>() == 11);

    auto second_child = list_data[1];
    REQUIRE_FALSE(second_child.valid());
    REQUIRE(second_child.schema() == ts_int);
}

TEST_CASE("TSInput assembled bundle projects window arrivals, sampled history and clears")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *window = registry.tsw(registry.register_scalar<std::int32_t>("int32"), 2, 1);
    const auto *bundle = registry.tsb("TSInputWindowChanges", {{"window", window}});
    const auto annotation = TSEndpointSchema::non_peered(bundle, {TSEndpointSchema::peered(window)});
    TSOutput source{window};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*bundle, annotation)};
    const auto now = MIN_ST;
    auto producer = source.view(now);
    Value first{std::int32_t{7}};
    producer.as_window().begin_mutation(now).push(first.view());

    auto assembled = input.view(nullptr, now);
    auto assembled_bundle = assembled.as_bundle();
    assembled_bundle.field("window").bind_output(producer);
    Value original{assembled.delta_value()};
    auto change = original.view().as_bundle().at("window").as_bundle();
    REQUIRE(change.at("added").as_indexed_view().at(0).checked_as<std::int32_t>() == 7);
    REQUIRE(change.at("removed").as_indexed_view().size() == 0);

    // A newly bound consumer samples the held window with the producer's original clock.
    TSInput sampled{TSInputBuilderFactory::checked_builder_for(*bundle, annotation)};
    const auto later = now + MIN_TD;
    auto held = sampled.view(nullptr, later);
    auto sampled_bundle = held.as_bundle();
    sampled_bundle.field("window").bind_output_sampled(source.view(later), later);
    Value snapshot{held.delta_value()};
    auto replacement = snapshot.view().as_bundle().at("window").as_bundle().at("replacement").as_indexed_view();
    REQUIRE(replacement.size() == 1);
    REQUIRE(replacement.at(0).as_bundle().at("time").checked_as<DateTime>() == now);

    // A clear on that same cycle supersedes the sampled snapshot.
    auto at_clear = source.view(later);
    at_clear.as_window().begin_mutation(later).clear();
    Value cleared{held.delta_value()};
    auto departure = cleared.view().as_bundle().at("window").as_bundle();
    REQUIRE(departure.at("cleared").checked_as<bool>());
    REQUIRE_FALSE(departure.at("replacement").has_value());
    REQUIRE(departure.at("added").as_indexed_view().size() == 0);
    auto removed = departure.at("removed").as_indexed_view().at(0).as_bundle();
    REQUIRE(removed.at("value").checked_as<std::int32_t>() == 7);
    REQUIRE(removed.at("time").checked_as<DateTime>() == now);
}

TEST_CASE("TSInput projected bundle snapshots own canonical storage and preserve holes")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *root = registry.tsb("TSInputOwnedSparseBundle", {{"present", ts_int}, {"hole", ts_int}});
    const auto annotation = TSEndpointSchema::non_peered(
        root, {TSEndpointSchema::peered(ts_int), TSEndpointSchema::peered(ts_int)});

    Value current;
    Value cloned;
    Value delta;
    Value delta_clone;
    {
        TSOutput output{*ts_int};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*root, annotation)};
        const auto t1 = MIN_ST + TimeDelta{45};
        set_output(output, 41, t1);

        auto root_view = input.view(nullptr, t1);
        auto bundle = root_view.as_bundle();
        bundle.field("present").bind_output(output.view(t1));
        current = Value{root_view.value()};
        cloned = root_view.value().clone();
        delta = Value{root_view.delta_value()};
        delta_clone = root_view.delta_value().clone();
    }

    const auto current_type = ValuePlanFactory::instance().type_for(root->value_schema);
    const auto delta_type = ValuePlanFactory::instance().type_for(root->delta_value_schema);
    REQUIRE(current.binding() == current_type);
    REQUIRE(cloned.binding() == current_type);
    REQUIRE(delta.binding() == delta_type);
    REQUIRE(delta_clone.binding() == delta_type);
    REQUIRE(current.view().equals(cloned.view()));
    REQUIRE(current.view().hash() == cloned.view().hash());
    REQUIRE(delta.view().equals(delta_clone.view()));
    REQUIRE(delta.view().hash() == delta_clone.view().hash());
    for (Value *snapshot : {&current, &cloned})
    {
        auto bundle = snapshot->view().as_bundle();
        REQUIRE(bundle.at("present").checked_as<std::int32_t>() == 41);
        REQUIRE(bundle.at("hole").bound());
        REQUIRE_FALSE(bundle.at("hole").has_value());
    }
    auto delta_bundle = delta.view().as_bundle();
    REQUIRE(delta_bundle.at("present").checked_as<std::int32_t>() == 41);
    REQUIRE(delta_bundle.at("hole").bound());
    REQUIRE_FALSE(delta_bundle.at("hole").has_value());
}

TEST_CASE("TSInput bundle value and delta text write <null> for an unset or unmodified field (#2244)")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *root = registry.tsb("TSInputNullTextBundle", {{"a", ts_int}, {"b", ts_int}});
    const auto annotation = TSEndpointSchema::non_peered(
        root, {TSEndpointSchema::peered(ts_int), TSEndpointSchema::peered(ts_int)});

    TSOutput output{*ts_int};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*root, annotation)};
    const auto t1 = MIN_ST + TimeDelta{45};
    set_output(output, 1, t1);

    auto root_view = input.view(nullptr, t1);
    auto bundle = root_view.as_bundle();
    bundle.field("a").bind_output(output.view(t1));

    // Field "b" is never bound: the borrowed value and delta text name it <null>, not nothing.
    REQUIRE(root_view.value().to_string() == "{'a': 1, 'b': <null>}");
    REQUIRE(root_view.delta_value().to_string() == "{'a': 1, 'b': <null>}");
}

TEST_CASE("TSInput projected fixed-list and delta snapshots own canonical storage")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *list = registry.tsl(ts_int, 2);
    const auto *root = registry.tsb("TSInputOwnedFixedList", {{"items", list}});
    const auto annotation = TSEndpointSchema::non_peered(
        root, {TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int))});

    Value current;
    Value cloned;
    Value delta;
    Value delta_clone;
    Value keys;
    {
        TSOutput first{*ts_int};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*root, annotation)};
        const auto t1 = MIN_ST + TimeDelta{46};
        set_output(first, 10, t1);

        auto root_view = input.view(nullptr, t1);
        auto root_bundle = root_view.as_bundle();
        auto items = root_bundle.field("items");
        auto list_view = items.as_list();
        list_view[0].bind_output(first.view(t1));

        auto projected = items.value().as_list();
        REQUIRE(projected.at(0).checked_as<std::int32_t>() == 10);
        REQUIRE(projected.at(1).bound());
        REQUIRE_FALSE(projected.at(1).has_value());

        current = Value{items.value()};
        cloned = items.value().clone();
        auto delta_view = items.delta_value();
        delta = Value{delta_view};
        delta_clone = delta_view.clone();
        auto delta_map = delta_view.as_bundle().at("modified").as_map();
        keys = delta_map.key_set().clone();
    }

    const auto current_type = ValuePlanFactory::instance().type_for(list->value_schema);
    const auto delta_type = ValuePlanFactory::instance().type_for(list->delta_value_schema);
    const auto key_set_type = ValuePlanFactory::instance().type_for(
        TypeRegistry::instance().set(list->delta_value_schema->fields[1].type->key_type));
    REQUIRE(current.binding() == current_type);
    REQUIRE(cloned.binding() == current_type);
    REQUIRE(delta.binding() == delta_type);
    REQUIRE(delta_clone.binding() == delta_type);
    REQUIRE(keys.binding() == key_set_type);
    REQUIRE(current.view().equals(cloned.view()));
    REQUIRE(current.view().hash() == cloned.view().hash());
    REQUIRE(delta.view().equals(delta_clone.view()));
    REQUIRE(delta.view().hash() == delta_clone.view().hash());
    for (Value *snapshot : {&current, &cloned})
    {
        auto values = snapshot->view().as_list();
        REQUIRE(values.at(0).checked_as<std::int32_t>() == 10);
        REQUIRE(values.at(1).checked_as<std::int32_t>() == 0);
    }

    const auto key_type = ValuePlanFactory::instance().type_for(list->delta_value_schema->fields[1].type->key_type);
    Value key_zero{key_type};
    Value key_one{key_type};
    key_zero.begin_mutation().set(Int{0});
    key_one.begin_mutation().set(Int{1});
    for (Value *snapshot : {&delta, &delta_clone})
    {
        auto map = snapshot->view().as_bundle().at("modified").as_map();
        REQUIRE(map.size() == 1);
        REQUIRE(map.at(key_zero.view()).checked_as<std::int32_t>() == 10);
        REQUIRE_FALSE(map.contains(key_one.view()));
    }
    auto key_set = keys.view().as_set();
    REQUIRE(key_set.size() == 1);
    REQUIRE(key_set.contains(key_zero.view()));
    REQUIRE_FALSE(key_set.contains(key_one.view()));
}

TEST_CASE("TSInput projected fixed-list snapshot rejects unsupported default fill")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *value_meta = registry.register_scalar<NoDefaultTSInputSnapshot>("NoDefaultTSInputSnapshot");
    const auto *ts_value = registry.ts(value_meta);
    const auto *list = registry.tsl(ts_value, 1);
    const auto *root = registry.tsb("TSInputNoDefaultFixedList", {{"items", list}});
    const auto annotation = TSEndpointSchema::non_peered(
        root, {TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_value))});

    TSInput input{TSInputBuilderFactory::checked_builder_for(*root, annotation)};
    auto root_view = input.view(nullptr, MIN_ST + TimeDelta{47});
    auto root_bundle = root_view.as_bundle();
    auto items = root_bundle.field("items");
    auto projected = items.value().as_list();
    REQUIRE(projected.at(0).bound());
    REQUIRE_FALSE(projected.at(0).has_value());
    REQUIRE_THROWS_AS(Value{items.value()}, std::logic_error);
    REQUIRE_THROWS_AS(items.value().clone(), std::logic_error);
}

TEST_CASE("TSInput projected owned children use their nonzero child storage offsets")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *root = registry.tsb(
        "TSInputOwnedChildOffsets", {{"first", ts_int}, {"second", ts_int}, {"third", ts_int}});
    const auto annotation = TSEndpointSchema::non_peered(
        root,
        {TSEndpointSchema::local(ts_int), TSEndpointSchema::local(ts_int), TSEndpointSchema::local(ts_int)});

    Value snapshot;
    Value clone;
    {
        TSInput input{TSInputBuilderFactory::checked_builder_for(*root, annotation)};
        const auto t1 = MIN_ST + TimeDelta{48};
        auto root_view = input.view(nullptr, t1);
        auto root_bundle = root_view.as_bundle();

        const auto set_owned = [&](std::string_view name, std::int32_t value) {
            auto child = root_bundle.field(name);
            REQUIRE_FALSE(child.is_bindable());
            auto &data = child.data_view();
            Value wrapped{value};
            REQUIRE(data.type_ref().role() == TypeRole::Input);
            REQUIRE_FALSE(has_capability(data.type_ref().capabilities(), TypeCapabilities::Mutable));
            const auto &ops = data.ops();
            REQUIRE(ops.copy_value_from_impl(ops.context, const_cast<void *>(data.data()), wrapped.view(), t1));
            auto *tracking = ops.mutable_tracking_impl(ops.context, const_cast<void *>(data.data()));
            REQUIRE(tracking != nullptr);
            if (tracking->record_modified(t1)) { data.parent_link().notify_child_modified(t1); }
        };
        set_owned("first", 101);
        set_owned("second", 202);
        set_owned("third", 303);

        REQUIRE(root_bundle.field("first").value().checked_as<std::int32_t>() == 101);
        REQUIRE(root_bundle.field("second").value().checked_as<std::int32_t>() == 202);
        REQUIRE(root_bundle.field("third").value().checked_as<std::int32_t>() == 303);

        auto current = root_view.value();
        auto indexed = current.as_indexed_view();
        REQUIRE(indexed.at(0).checked_as<std::int32_t>() == 101);
        REQUIRE(indexed.at(1).checked_as<std::int32_t>() == 202);
        REQUIRE(indexed.at(2).checked_as<std::int32_t>() == 303);
        auto range = indexed.elements();
        std::vector<std::int32_t> ranged;
        for (auto value : range) { ranged.push_back(value.checked_as<std::int32_t>()); }
        REQUIRE(ranged == std::vector<std::int32_t>{101, 202, 303});

        REQUIRE(current.hash() != 0);
        REQUIRE(current.equals(current));
        REQUIRE(std::is_eq(current.compare(current)));
        REQUIRE(current.to_string() == "{'first': 101, 'second': 202, 'third': 303}");

        snapshot = Value{current};
        clone = current.clone();
        REQUIRE(current.equals(snapshot.view()));
        REQUIRE(std::is_eq(current.compare(snapshot.view())));
    }

    const auto canonical = ValuePlanFactory::instance().type_for(root->value_schema);
    REQUIRE(snapshot.binding() == canonical);
    REQUIRE(clone.binding() == canonical);
    REQUIRE(snapshot.view().equals(clone.view()));
    REQUIRE(snapshot.view().hash() == clone.view().hash());
    auto owned = snapshot.view().as_bundle();
    REQUIRE(owned.at("first").checked_as<std::int32_t>() == 101);
    REQUIRE(owned.at("second").checked_as<std::int32_t>() == 202);
    REQUIRE(owned.at("third").checked_as<std::int32_t>() == 303);
}

TEST_CASE("TSInput data views step through target links and rebinds")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root_schema = registry.tsb("TSInputDataViewTargetLinkRoot", {{"items", list}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root_schema,
        {
            TSEndpointSchema::peered(list),
        });

    TSOutput first_output{*list};
    TSOutput second_output{*list};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root_schema, input_schema)};

    const auto t1 = MIN_ST + TimeDelta{50};
    const auto t2 = t1 + TimeDelta{1};
    set_list_output(first_output, 0, 10, t1);
    set_list_output(first_output, 1, 20, t1);
    set_list_output(second_output, 0, 100, t2);
    set_list_output(second_output, 1, 200, t2);

    auto root_view = input.view(nullptr, t1);
    auto bundle = root_view.as_bundle();
    auto items = bundle.field("items");
    items.bind_output(first_output.view(t1));

    auto list_view = items.as_list();
    auto cached_child = list_view[1];
    REQUIRE(cached_child.schema() == ts_int);
    REQUIRE(cached_child.data_view().schema() == ts_int);
    REQUIRE(cached_child.value().checked_as<std::int32_t>() == 20);
    cached_child.make_active();
    REQUIRE(cached_child.active());

    auto root_data = root_view.data_view().borrowed_ref();
    auto root_data_bundle = root_data.as_bundle();
    auto target_data = root_data_bundle.field("items");
    auto target_data_list = target_data.as_list();
    auto target_child_data = target_data_list[1];
    REQUIRE(target_child_data.schema() == ts_int);
    REQUIRE(target_child_data.value().checked_as<std::int32_t>() == 20);

    auto rebound_root = input.view(nullptr, t2);
    auto rebound_bundle = rebound_root.as_bundle();
    auto rebound_items = rebound_bundle.field("items");
    rebound_items.bind_output(second_output.view(t2));

    REQUIRE(cached_child.schema() == ts_int);
    REQUIRE(cached_child.data_view().schema() == ts_int);
    REQUIRE(cached_child.value().checked_as<std::int32_t>() == 200);
    cached_child.make_passive();

    auto rebound_root_view = input.view(nullptr, t2);
    auto rebound_root_data = rebound_root_view.data_view().borrowed_ref();
    auto rebound_root_data_bundle = rebound_root_data.as_bundle();
    auto rebound_target_data = rebound_root_data_bundle.field("items");
    auto rebound_target_data_list = rebound_target_data.as_list();
    auto rebound_target_child_data = rebound_target_data_list[1];
    REQUIRE(rebound_target_child_data.schema() == ts_int);
    REQUIRE(rebound_target_child_data.value().checked_as<std::int32_t>() == 200);
}

TEST_CASE("TSInput output binding levels expose values and data views from root to leaves")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *nested   = registry.tsb("TSInputBindingLevelsNested", {{"x", ts_int}, {"y", ts_int}});
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root     = registry.tsb(
        "TSInputBindingLevelsRoot",
        {
            {"leaf", ts_int},
            {"bundle", nested},
            {"whole_list", list},
            {"leaf_list", list},
        });

    const auto input_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(ts_int),
            TSEndpointSchema::peered(nested),
            TSEndpointSchema::peered(list),
            TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int)),
        });

    TSOutput leaf_output{*ts_int};
    TSOutput bundle_output{*nested};
    TSOutput list_output{*list};
    TSOutput first_element_output{*ts_int};
    TSOutput second_element_output{*ts_int};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    const auto t1 = MIN_ST + TimeDelta{60};
    set_output(leaf_output, 7, t1);
    set_bundle_output(bundle_output, "x", 10, t1);
    set_bundle_output(bundle_output, "y", 20, t1);
    set_list_output(list_output, 0, 100, t1);
    set_list_output(list_output, 1, 200, t1);
    set_output(first_element_output, 1000, t1);
    set_output(second_element_output, 2000, t1);

    auto root_view = input.view(nullptr, t1);
    auto root_bundle = root_view.as_bundle();
    auto leaf = root_bundle.field("leaf");
    auto bundle = root_bundle.field("bundle");
    auto whole_list = root_bundle.field("whole_list");
    auto leaf_list = root_bundle.field("leaf_list");

    REQUIRE_FALSE(root_view.is_bindable());
    REQUIRE(leaf.is_bindable());
    REQUIRE(bundle.is_bindable());
    REQUIRE(whole_list.is_bindable());
    REQUIRE_FALSE(leaf_list.is_bindable());

    leaf.bind_output(leaf_output.view(t1));
    bundle.bind_output(bundle_output.view(t1));
    whole_list.bind_output(list_output.view(t1));
    auto leaf_list_view = leaf_list.as_list();
    leaf_list_view[0].bind_output(first_element_output.view(t1));
    leaf_list_view[1].bind_output(second_element_output.view(t1));

    REQUIRE(root_view.valid());
    REQUIRE(root_view.all_valid());
    REQUIRE(root_view.data_view().schema() == root);
    REQUIRE(root_view.data_view().type_ref().record() == root_view.type_ref().record());

    REQUIRE(leaf.valid());
    REQUIRE(leaf.value().checked_as<std::int32_t>() == 7);
    REQUIRE(leaf.data_view().schema() == ts_int);
    REQUIRE(leaf.data_view().data() == leaf_output.data_view().data());

    auto bundle_view = bundle.as_bundle();
    auto bundle_x = bundle_view.field("x");
    auto bundle_y = bundle_view.field("y");
    auto output_bundle_view = bundle_output.view(t1);
    auto output_bundle = output_bundle_view.as_bundle();
    REQUIRE(bundle.valid());
    REQUIRE(bundle.all_valid());
    REQUIRE(bundle.data_view().schema() == nested);
    REQUIRE(bundle.data_view().data() == bundle_output.data_view().data());
    REQUIRE(bundle_x.value().checked_as<std::int32_t>() == 10);
    REQUIRE(bundle_y.value().checked_as<std::int32_t>() == 20);
    REQUIRE(bundle_x.data_view().data() == output_bundle.field("x").data_view().data());
    REQUIRE(bundle_y.data_view().data() == output_bundle.field("y").data_view().data());

    auto whole_list_view = whole_list.as_list();
    auto output_list_view = list_output.view(t1);
    auto output_list = output_list_view.as_list();
    REQUIRE(whole_list.valid());
    REQUIRE(whole_list.all_valid());
    REQUIRE(whole_list.data_view().schema() == list);
    REQUIRE(whole_list.data_view().data() == list_output.data_view().data());
    REQUIRE(whole_list_view[0].value().checked_as<std::int32_t>() == 100);
    REQUIRE(whole_list_view[1].value().checked_as<std::int32_t>() == 200);
    REQUIRE(whole_list_view[0].data_view().data() == output_list[0].data_view().data());
    REQUIRE(whole_list_view[1].data_view().data() == output_list[1].data_view().data());

    REQUIRE(leaf_list.valid());
    REQUIRE(leaf_list.all_valid());
    REQUIRE(leaf_list.data_view().schema() == list);
    REQUIRE(leaf_list_view[0].value().checked_as<std::int32_t>() == 1000);
    REQUIRE(leaf_list_view[1].value().checked_as<std::int32_t>() == 2000);
    REQUIRE(leaf_list_view[0].data_view().data() == first_element_output.data_view().data());
    REQUIRE(leaf_list_view[1].data_view().data() == second_element_output.data_view().data());

    REQUIRE(root_view.modified());
    REQUIRE(leaf.delta_value().checked_as<std::int32_t>() == 7);
    auto bundle_delta = bundle.delta_value().as_bundle();
    REQUIRE(bundle_delta.at("x").checked_as<std::int32_t>() == 10);
    REQUIRE(bundle_delta.at("y").checked_as<std::int32_t>() == 20);

    Value key_zero{Int{0}};
    Value key_one{Int{1}};
    auto  whole_list_delta = whole_list.delta_value().as_bundle().at("modified").as_map();
    REQUIRE(whole_list_delta.size() == 2);
    REQUIRE(whole_list_delta.at(key_zero.view()).checked_as<std::int32_t>() == 100);
    REQUIRE(whole_list_delta.at(key_one.view()).checked_as<std::int32_t>() == 200);

    auto leaf_list_delta = leaf_list.delta_value().as_bundle().at("modified").as_map();
    REQUIRE(leaf_list_delta.size() == 2);
    REQUIRE(leaf_list_delta.at(key_zero.view()).checked_as<std::int32_t>() == 1000);
    REQUIRE(leaf_list_delta.at(key_one.view()).checked_as<std::int32_t>() == 2000);

    auto root_delta = root_view.delta_value().as_bundle();
    REQUIRE(root_delta.at("leaf").checked_as<std::int32_t>() == 7);
    REQUIRE(root_delta.at("bundle").as_bundle().at("x").checked_as<std::int32_t>() == 10);
    REQUIRE(root_delta.at("bundle").as_bundle().at("y").checked_as<std::int32_t>() == 20);
    REQUIRE(root_delta.at("whole_list").as_bundle().at("modified").as_map().at(key_zero.view()).checked_as<std::int32_t>() == 100);
    REQUIRE(root_delta.at("whole_list").as_bundle().at("modified").as_map().at(key_one.view()).checked_as<std::int32_t>() == 200);
    REQUIRE(root_delta.at("leaf_list").as_bundle().at("modified").as_map().at(key_zero.view()).checked_as<std::int32_t>() == 1000);
    REQUIRE(root_delta.at("leaf_list").as_bundle().at("modified").as_map().at(key_one.view()).checked_as<std::int32_t>() == 2000);

    auto root_data_delta = root_view.data_view().delta_value(t1).as_bundle();
    REQUIRE(root_data_delta.at("leaf").checked_as<std::int32_t>() == 7);
    REQUIRE(root_data_delta.at("leaf_list").as_bundle().at("modified").as_map().at(key_one.view()).checked_as<std::int32_t>() == 2000);

    auto root_data = root_view.data_view().borrowed_ref();
    REQUIRE(root_data.valid());
    REQUIRE(root_data.schema() == root);
    REQUIRE(root_data.all_valid());

    auto root_data_bundle = root_data.as_bundle();
    auto leaf_data = root_data_bundle.field("leaf");
    auto bundle_data = root_data_bundle.field("bundle");
    auto whole_list_data = root_data_bundle.field("whole_list");
    auto leaf_list_data = root_data_bundle.field("leaf_list");

    REQUIRE(leaf_data.schema() == ts_int);
    REQUIRE(leaf_data.value().checked_as<std::int32_t>() == 7);
    REQUIRE(leaf_data.data() == leaf_output.data_view().data());

    auto bundle_data_view = bundle_data.as_bundle();
    REQUIRE(bundle_data.schema() == nested);
    REQUIRE(bundle_data.data() == bundle_output.data_view().data());
    REQUIRE(bundle_data_view.field("x").value().checked_as<std::int32_t>() == 10);
    REQUIRE(bundle_data_view.field("y").value().checked_as<std::int32_t>() == 20);

    auto whole_list_data_view = whole_list_data.as_list();
    REQUIRE(whole_list_data.schema() == list);
    REQUIRE(whole_list_data.data() == list_output.data_view().data());
    REQUIRE(whole_list_data_view[0].value().checked_as<std::int32_t>() == 100);
    REQUIRE(whole_list_data_view[1].value().checked_as<std::int32_t>() == 200);

    auto leaf_list_data_view = leaf_list_data.as_list();
    REQUIRE(leaf_list_data.schema() == list);
    REQUIRE(leaf_list_data_view[0].data() == first_element_output.data_view().data());
    REQUIRE(leaf_list_data_view[1].data() == second_element_output.data_view().data());
    REQUIRE(leaf_list_data_view[0].value().checked_as<std::int32_t>() == 1000);
    REQUIRE(leaf_list_data_view[1].value().checked_as<std::int32_t>() == 2000);
}

TEST_CASE("TSInput binding rejects non-peered views and incompatible output schemas")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *dbl_meta = registry.register_scalar<double>("double");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ts_dbl   = registry.ts(dbl_meta);
    const auto *root     = registry.tsb("TSInputBindingValidationRoot", {{"value", ts_int}});
    const auto *bad_root = registry.tsb("TSInputBindingValidationBadRoot", {{"value", ts_dbl}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(ts_int),
        });

    TSOutput wrong_root{*bad_root};
    TSOutput wrong_leaf{*ts_dbl};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    auto root_view = input.view();
    REQUIRE_FALSE(root_view.is_bindable());
    REQUIRE_THROWS_AS(root_view.bind_output(wrong_root.view()), std::logic_error);

    auto root_bundle = root_view.as_bundle();
    auto leaf        = root_bundle.field("value");
    REQUIRE_THROWS_AS(leaf.bind_output(wrong_leaf.view()), std::invalid_argument);
}

TEST_CASE("TSInput active root bubbles output modifications through non-peered prefixes")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root     = registry.tsb("TSInputRootBubblingRoot", {{"items", list}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int)),
        });

    TSOutput first_output{*ts_int};
    TSOutput second_output{*ts_int};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    auto root_binding_view = input.view();
    auto binding_bundle = root_binding_view.as_bundle();
    auto binding_items = binding_bundle.field("items");
    auto binding_list = binding_items.as_list();
    binding_list[0].bind_output(first_output.view());
    binding_list[1].bind_output(second_output.view());

    RecordingNotifiable recorder;
    auto active_root = input.view(&recorder);
    active_root.make_active();
    REQUIRE(active_root.active());

    const auto t1 = MIN_ST + TimeDelta{30};
    const auto t2 = t1 + TimeDelta{1};
    set_output(first_output, 1, t1);
    set_output(second_output, 2, t2);

    REQUIRE(recorder.notified == std::vector<DateTime>{t1, t2});

    auto t2_root = input.view(nullptr, t2);
    REQUIRE(t2_root.modified());
    REQUIRE(t2_root.last_modified_time() == t2);

    auto bundle = t2_root.as_bundle();
    auto modified_bundle_items = collect_range(bundle.modified_items());
    REQUIRE(modified_bundle_items.size() == 1);
    REQUIRE(std::string{modified_bundle_items[0].first} == "items");

    auto modified_list = modified_bundle_items[0].second.as_list();
    auto modified_list_items = collect_range(modified_list.modified_items());
    REQUIRE(modified_list_items.size() == 1);
    REQUIRE(modified_list_items[0].first == 1);

    active_root.make_passive();
    REQUIRE_FALSE(active_root.active());

    const auto t3 = t2 + TimeDelta{1};
    set_output(first_output, 3, t3);
    REQUIRE(recorder.notified == std::vector<DateTime>{t1, t2});
}

TEST_CASE("TSInput activation subscribes without notifying for an already-valid target")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    TSOutput output{*ts_int};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(
        *ts_int,
        TSEndpointSchema::peered(ts_int))};

    const auto t1 = MIN_ST + TimeDelta{30};
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    set_output(output, 1, t1);

    RecordingNotifiable recorder;
    auto                view = input.view(&recorder, t2);
    view.bind_output(output.view(t2));
    REQUIRE(view.valid());
    REQUIRE_FALSE(view.modified());

    view.make_active();
    CHECK(view.active());
    CHECK_FALSE(view.modified());
    CHECK(recorder.notified.empty());

    set_output(output, 2, t3);
    CHECK(recorder.notified == std::vector<DateTime>{t3});
}

TEST_CASE("TSInput peered collection descendants can be activated independently")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int, 2);
    const auto *root     = registry.tsb("TSInputBoundListRoot", {{"items", list}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(list),
        });

    TSOutput output{*list};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    auto output_view = output.view();
    auto output_list = output_view.as_list();
    {
        auto first = output_list[0].begin_mutation(MIN_ST);
        hgraph::Value one{1};
        REQUIRE(first.copy_value_from(one.view()));
    }
    {
        auto second = output_list[1].begin_mutation(MIN_ST);
        hgraph::Value two{2};
        REQUIRE(second.copy_value_from(two.view()));
    }

    auto input_root_view = input.view();
    auto input_root = input_root_view.as_bundle();
    auto input_items = input_root.field("items");
    REQUIRE(input_items.is_bindable());
    REQUIRE_FALSE(input_items.bound());
    input_items.bind_output(output.view());
    REQUIRE(input_items.bound());

    RecordingNotifiable recorder;
    auto active_root_view = input.view(&recorder);
    auto active_root = active_root_view.as_bundle();
    auto active_items = active_root.field("items");
    auto active_list = active_items.as_list();
    REQUIRE(active_items.is_bindable());
    REQUIRE(active_items.bound());
    REQUIRE(active_list.is_bindable());
    REQUIRE(active_list.bound());
    auto second = active_list[1];
    REQUIRE(second.bound());
    REQUIRE(second.is_bindable());
    REQUIRE_NOTHROW(second.bind_output(output.view()));
    second.make_active();
    REQUIRE(second.active());
    REQUIRE(output.data_view().observer_count() == 1);
    REQUIRE(output_list[0].data_view().observer_count() == 0);
    REQUIRE(output_list[1].data_view().observer_count() == 1);

    const auto t1 = MIN_ST + TimeDelta{10};
    const auto t2 = t1 + TimeDelta{1};
    {
        auto view = output.view();
        auto list_view = view.as_list();
        auto first_mutation = list_view[0].begin_mutation(t1);
        hgraph::Value value{10};
        REQUIRE(first_mutation.copy_value_from(value.view()));
    }
    REQUIRE(recorder.notified.empty());

    {
        auto view = output.view();
        auto list_view = view.as_list();
        auto second_mutation = list_view[1].begin_mutation(t2);
        hgraph::Value value{20};
        REQUIRE(second_mutation.copy_value_from(value.view()));
    }
    REQUIRE(recorder.notified == std::vector<DateTime>{t2});

    second.make_passive();
    REQUIRE(output.data_view().observer_count() == 1);
    REQUIRE(output_list[1].data_view().observer_count() == 0);
}

TEST_CASE("A forwarded withdrawal reaches observers and the assembled parent and can cancel", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto               &registry = TypeRegistry::instance();
    const auto         *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    const auto         *list     = registry.tsl(scalar, 2);
    const auto          endpoint = TSEndpointSchema::peered(scalar);
    const auto          next     = MIN_ST + MIN_TD;
    RecordingNotifiable inner_observer, observer, parent;
    TSOutput            producer{scalar}, sibling{scalar}, unpublished{scalar}, inner{endpoint}, outer{endpoint};
    set_output(producer, 7, MIN_ST);
    set_output(sibling, 8, MIN_ST);
    inner.view().bind_forwarding_target(producer.view());
    outer.view().bind_forwarding_target(inner.view());
    const auto *root = registry.un_named_tsb({{"items", list}});
    TSInput     input{TSInputBuilderFactory::checked_builder_for(
        *root, TSEndpointSchema::non_peered(root, {TSEndpointSchema::non_peered_list(list, endpoint)}))};
    auto        args     = input.view(&parent, next);
    auto        bundle   = args.as_bundle();
    auto        items    = bundle.field("items");
    auto        children = items.as_list();
    auto        child    = children[0];
    child.bind_output_sampled(outer.view(MIN_ST), MIN_ST);
    children[1].bind_output_sampled(sibling.view(MIN_ST), MIN_ST);
    REQUIRE(child.valid());
    items.make_active();
    inner.view().subscribe(&inner_observer);
    outer.view().subscribe(&observer);

    bool sibling_ticks = false, detached = false, inner_cleared = false;
    SECTION("a sampled child detach") {
        child.bind_output_sampled({}, next);
        detached = true;
    }
    SECTION("a live nested boundary loses its source") {
        bind_sampled_input_to_source(child.borrowed_ref(next), {}, next);
        detached = true;
    }
    SECTION("a second unpublished target cannot reveal the withdrawal time") {
        TSOutput other{scalar};
        inner.view(next).bind_forwarding_target_sampled(unpublished.view(next));
        const auto later = next + MIN_TD;
        inner.view(later).bind_forwarding_target_sampled(other.view(later));
        CHECK_FALSE(outer.view(later).valid());
        CHECK_FALSE(outer.view(later).modified());
        CHECK(outer.view(later).last_modified_time() == MIN_DT);
        CHECK_FALSE(outer.view(later).delta_value().has_value());
        inner.view(later).bind_forwarding_target_sampled(unpublished.view(later));
        CHECK(outer.view(later).last_modified_time() == MIN_DT);
        inner.view().unsubscribe(&inner_observer);
        outer.view().unsubscribe(&observer);
        CHECK(inner_observer.notified == std::vector<DateTime>{next});
        CHECK(observer.notified == std::vector<DateTime>{next});
        CHECK(parent.notified == std::vector<DateTime>{next});
        return;
    }
    SECTION("the inner endpoint stops forwarding") {
        inner.view(next).clear_forwarding_target_sampled();
        inner_cleared = true;
    }
    SECTION("a sibling ticks before the return") {
        inner.view(next).clear_forwarding_target_sampled();
        sibling_ticks = true;
        inner_cleared = true;
    }
    SECTION("the inner endpoint moves to an unpublished source") {
        inner.view(next).bind_forwarding_target_sampled(unpublished.view(next));
    }
    inner.view().unsubscribe(&inner_observer);
    outer.view().unsubscribe(&observer);
    if (detached) {
        CHECK(inner_observer.notified.empty());
        CHECK(observer.notified.empty());
        CHECK_FALSE(child.bound());
    } else {
        CHECK(inner_observer.notified == std::vector<DateTime>{next});
        if (inner_cleared) {
            CHECK_FALSE(inner.view(next).valid());
            CHECK_FALSE(inner.view(next).modified());
            CHECK(inner.view(next).last_modified_time() == MIN_DT);
            CHECK_FALSE(inner.view(next).delta_value().has_value());
        }
        CHECK(observer.notified == std::vector<DateTime>{next});
        CHECK_FALSE(outer.view(next).valid());
        CHECK_FALSE(outer.view(next).modified());
        CHECK(outer.view(next).last_modified_time() == MIN_DT);
        CHECK_FALSE(outer.view(next).delta_value().has_value());
    }
    CHECK(parent.notified == std::vector<DateTime>{next});
    CHECK(items.modified());
    CHECK(args.modified());
    CHECK_FALSE(child.valid());
    CHECK_FALSE(child.modified());
    CHECK_FALSE(child.delta_value().has_value());
    const auto delta = items.delta_value();
    CHECK(delta.has_value());
    if (delta.has_value()) { CHECK(delta.as_bundle().at("modified").as_map().size() == 0); }

    // Return through a direct bind so the follower must use its own
    // record of the producer it showed before the withdrawal.
    if (sibling_ticks) { set_output(sibling, 9, next); }
    child.bind_output_sampled(producer.view(next), next);
    CHECK(child.valid());
    CHECK_FALSE(child.modified());
    CHECK(child.last_modified_time() == MIN_ST);
    CHECK(items.modified() == sibling_ticks);
    CHECK(args.modified() == sibling_ticks);
    CHECK(items.last_modified_time() == (sibling_ticks ? next : MIN_ST));
    CHECK(args.last_modified_time() == (sibling_ticks ? next : MIN_ST));
    CHECK(items.delta_value().has_value() == sibling_ticks);
    CHECK(args.delta_value().has_value() == sibling_ticks);
    const auto later = next + MIN_TD;
    auto       again = child.borrowed_ref(later);
    again.bind_output_sampled(producer.view(later), later);
    CHECK_FALSE(again.modified());
    CHECK(parent.notified == std::vector<DateTime>{next});
    // A later tick releases the previous producer from the relay's move
    // record. That must not expose the old withdrawal as a value time.
    set_output(producer, 10, later);
    CHECK(outer.view(later).last_modified_time() == (detached ? later : MIN_DT));
}

TEST_CASE("Moving a peered list wakes its active child once", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto               &registry = TypeRegistry::instance();
    const auto         *list     = registry.tsl(registry.ts(registry.register_scalar<int>("int32")), 2);
    const auto          endpoint = TSEndpointSchema::peered(list);
    const auto          next     = MIN_ST + MIN_TD;
    RecordingNotifiable recorder;
    TSOutput            first{list}, second{list}, relay{endpoint};
    set_list_output(first, 1, 7, MIN_ST);
    set_list_output(second, 1, 8, MIN_ST);
    relay.view().bind_forwarding_target(first.view());
    TSInput input{TSInputBuilderFactory::checked_builder_for(*list, endpoint)};
    input.view().bind_output(relay.view());
    auto root  = input.view(&recorder, next);
    auto items = root.as_list();
    auto child = items[1];
    child.make_active();
    REQUIRE_FALSE(root.active());
    REQUIRE(child.active());
    REQUIRE(recorder.notified.empty());

    SECTION("forwarded retarget") {
        relay.view(next).bind_forwarding_target_sampled(second.view(next));
        CHECK(child.value().checked_as<int>() == 8);
        set_list_output(first, 1, 9, next + MIN_TD);
        set_list_output(second, 0, 10, next + MIN_TD);
    }
    SECTION("forwarded withdrawal") {
        relay.view(next).clear_forwarding_target_sampled();
        CHECK_FALSE(root.valid());
        CHECK_FALSE(root.modified());
    }
    SECTION("resample") { REQUIRE(relay.view(next).resample_forwarding_target()); }
    SECTION("plain bind stays silent") {
        root.bind_output(second.view(next));
        CHECK(recorder.notified.empty());
        CHECK_FALSE(root.modified());
        return;
    }
    SECTION("plain binds between unpublished sources stay silent") {
        TSOutput empty{list}, other{list};
        root.bind_output(empty.view(next));
        root.bind_output(other.view(next));
        CHECK(recorder.notified.empty());
        return;
    }
    SECTION("first sample after wiring still publishes") { root.bind_output_sampled(relay.view(next), next); }
    SECTION("changing relays during a position tick preserves the active child observer") {
        TSOutput from{endpoint}, to{endpoint};
        from.view().bind_forwarding_target(second.view());
        to.view().bind_forwarding_target(second.view());
        auto          output    = second.view();
        auto          positions = output.as_list();
        RerouteOnTick reroute{positions[1], root, to};
        root.bind_output_sampled(from.view(next), next);
        const auto tick = next + MIN_TD;
        set_list_output(second, 1, 9, tick);
        CHECK(recorder.notified == std::vector<DateTime>{next, tick});
        const auto idle = tick + MIN_TD;
        from.view(idle).bind_forwarding_target_sampled(first.view(idle));
        CHECK(child.borrowed_ref(idle).value().checked_as<int>() == 9);
        const auto move = idle + MIN_TD;
        to.view(move).bind_forwarding_target_sampled(first.view(move));
        CHECK(child.borrowed_ref(move).value().checked_as<int>() == 7);
        CHECK(recorder.notified == std::vector<DateTime>{next, tick, move});
        return;
    }
    SECTION("a quiet route change still follows later moves of the new endpoint") {
        TSOutput alternate{endpoint};
        alternate.view().bind_forwarding_target(second.view());
        root.bind_output_sampled(second.view(next), next);
        const auto later = next + MIN_TD;
        auto       again = input.view(&recorder, later);
        again.bind_output_sampled(alternate.view(later), later);
        CHECK_FALSE(again.modified());
        CHECK_FALSE(again.delta_value().has_value());
        CHECK(again.last_modified_time() == next);
        CHECK(recorder.notified == std::vector<DateTime>{next});
        const auto move = later + MIN_TD;
        alternate.view(move).bind_forwarding_target_sampled(first.view(move));
        CHECK(child.value().checked_as<int>() == 7);
        CHECK(recorder.notified == std::vector<DateTime>{next, move});
        return;
    }
    SECTION("repeated sampled offer is quiet") {
        root.bind_output_sampled(second.view(next), next);
        const auto later = next + MIN_TD;
        auto       again = input.view(&recorder, later);
        again.bind_output_sampled(second.view(later), later);
        CHECK_FALSE(again.modified());
        CHECK_FALSE(again.delta_value().has_value());
        CHECK(again.last_modified_time() == next);
    }
    SECTION("sampled bind") { root.bind_output_sampled(second.view(next), next); }
    SECTION("a running boundary loses its source") {
        root.bind_output_sampled({}, next);
        CHECK_FALSE(root.valid());
        CHECK_FALSE(root.modified());
    }
    SECTION("explicit unbind stays silent") {
        root.unbind_output();
        CHECK(recorder.notified.empty());
        return;
    }
    SECTION("unbind with both root and child active") {
        root.make_active();
        root.unbind_output();
        CHECK(recorder.notified.empty());
        return;
    }
    SECTION("a withdrawal and direct return in one cycle") {
        relay.view(next).clear_forwarding_target_sampled();
        root.bind_output_sampled(first.view(next), next);
        CHECK_FALSE(root.modified());
    }
    SECTION("a tick of the original producer survives the return") {
        relay.view(next).clear_forwarding_target_sampled();
        set_list_output(first, 1, 9, next);
        root.bind_output_sampled(first.view(next), next);
        CHECK(root.modified());
        CHECK(child.value().checked_as<int>() == 9);
    }
    SECTION("moving between unpublished producers after a withdrawal stays silent") {
        TSOutput empty{list}, other{list};
        relay.view(next).bind_forwarding_target_sampled(empty.view(next));
        const auto later = next + MIN_TD;
        input.view(&recorder, later).bind_output_sampled(other.view(later), later);
    }
    SECTION("a passive path stays silent") {
        child.make_passive();
        relay.view(next).bind_forwarding_target_sampled(second.view(next));
        CHECK(recorder.notified.empty());
        return;
    }
    CHECK(recorder.notified == std::vector<DateTime>{next});
}

TEST_CASE("A quiet route change preserves ordinary producer ticks and the assembled parent", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto               &registry = TypeRegistry::instance();
    const auto         *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    const auto         *bundle   = registry.un_named_tsb({{"item", scalar}});
    const auto          endpoint = TSEndpointSchema::peered(scalar);
    const auto          tick     = MIN_ST + MIN_TD;
    const auto          idle     = tick + MIN_TD;
    const auto          move     = idle + MIN_TD;
    RecordingNotifiable recorder;
    TSOutput            producer{scalar}, other{scalar}, alternate{endpoint};
    set_output(other, 9, MIN_ST);
    TSInput input{TSInputBuilderFactory::checked_builder_for(*bundle, TSEndpointSchema::non_peered(bundle, {endpoint}))};
    auto    args   = input.view(&recorder, tick);
    auto    fields = args.as_bundle();
    auto    child  = fields.field("item");

    auto publish = [&] {
        alternate.view().bind_forwarding_target(producer.view());
        child.bind_output_sampled(producer.view(MIN_ST), MIN_ST);
        child.make_active();
        REQUIRE(recorder.notified.empty());
        set_output(producer, 8, tick);
        CHECK(recorder.notified == std::vector<DateTime>{tick});
        CHECK(child.modified());
        CHECK(args.modified());
        CHECK(args.delta_value().has_value());
    };
    SECTION("the producer first publishes after a sampled bind") {
        publish();
        child.borrowed_ref(idle).bind_output_sampled(alternate.view(idle), idle);
    }
    SECTION("an earlier observer switches routes during the producer write") {
        set_output(producer, 7, MIN_ST);
        RerouteOnTick reroute{producer.view(), child, alternate};
        publish();
    }

    auto again = child.borrowed_ref(idle);
    CHECK(again.bound_to_source(alternate.view(idle)));
    CHECK_FALSE(again.modified());
    CHECK_FALSE(again.delta_value().has_value());
    CHECK(again.last_modified_time() == tick);
    CHECK_FALSE(args.borrowed_ref(idle).modified());
    CHECK(recorder.notified == std::vector<DateTime>{tick});

    alternate.view(move).bind_forwarding_target_sampled(other.view(move));
    CHECK(child.borrowed_ref(move).value().checked_as<int>() == 9);
    CHECK(recorder.notified == std::vector<DateTime>{tick, move});
}

TEST_CASE("A keyed withdrawal wakes an active dictionary child and retains removals", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto               &registry = TypeRegistry::instance();
    const auto         *integer  = registry.register_scalar<int>("int32");
    const auto         *dict     = registry.tsd(integer, registry.ts(integer));
    const auto          endpoint = TSEndpointSchema::peered(dict);
    const auto          next     = MIN_ST + MIN_TD;
    RecordingNotifiable recorder;
    TSOutput            producer{dict}, smaller{dict}, relay{endpoint};
    Value               key{1}, value{7}, other{2};
    {
        auto output   = producer.view(MIN_ST);
        auto mutation = output.as_dict().begin_mutation(MIN_ST);
        mutation.set(key.view(), value.view());
        mutation.set(other.view(), value.view());
        auto replacement = smaller.view(MIN_ST);
        replacement.as_dict().begin_mutation(MIN_ST).set(key.view(), value.view());
    }
    relay.view().bind_forwarding_target(producer.view());
    TSInput input{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    input.view().bind_output(relay.view());
    auto root  = input.view(&recorder, next);
    auto items = root.as_dict();
    auto child = items.at(other.view());
    child.make_active();
    REQUIRE_FALSE(root.active());
    REQUIRE(child.active());

    RecordingNotifiable relay_observer;
    relay.view().subscribe(&relay_observer);
    bool relay_cleared = false;
    SECTION("forwarded withdrawal") {
        relay.view(next).clear_forwarding_target_sampled();
        relay_cleared = true;
    }
    SECTION("direct withdrawal") { root.unbind_output(); }
    SECTION("a missing slot remains active across a retarget and return") {
        relay.view().unsubscribe(&relay_observer);
        relay.view(next).bind_forwarding_target_sampled(smaller.view(next));
        CHECK(recorder.notified == std::vector<DateTime>{next});
        CHECK(child.active());
        CHECK_FALSE(child.valid());
        const auto back = next + MIN_TD;
        relay.view(back).bind_forwarding_target_sampled(producer.view(back));
        CHECK(child.active());
        CHECK(child.value().checked_as<int>() == 7);
        const auto tick = back + MIN_TD;
        Value      changed{8};
        auto       update = producer.view(tick);
        update.as_dict().begin_mutation(tick).set(other.view(), changed.view());
        CHECK(recorder.notified == std::vector<DateTime>{next, back, tick});
        return;
    }
    relay.view().unsubscribe(&relay_observer);
    if (relay_cleared) {
        CHECK(relay_observer.notified == std::vector<DateTime>{next});
        CHECK_FALSE(relay.view(next).valid());
        CHECK_FALSE(relay.view(next).modified());
        CHECK(relay.view(next).last_modified_time() == MIN_DT);
        CHECK_FALSE(relay.view(next).delta_value().has_value());
    }
    CHECK(recorder.notified == std::vector<DateTime>{next});
    CHECK_FALSE(root.valid());
    CHECK(root.modified());
    CHECK(range_size(items.removed_keys()) == 2);
}

TEST_CASE("An active dictionary key keeps its identity across a retarget to a reversed slot order",
          "[forwarding-withdrawal][dict-key-identity]") {
    // hgraph#2115: a dictionary slot is an ordinal within one producer. Two
    // same-layout producers holding the same keys in reversed slot order must
    // not swap which key an active child observes when the input is retargeted.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  next     = MIN_ST + MIN_TD;
    Value       seven{7}, eight{8};
    TSOutput    a{dict}, b{dict}, relay{endpoint};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        Value stored{value};
        auto  view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    // A = [7, 8], B = [8, 7].
    put(a, MIN_ST, seven, 70);
    put(a, MIN_ST, eight, 80);
    put(b, MIN_ST, eight, 81);
    put(b, MIN_ST, seven, 71);
    relay.view().bind_forwarding_target(a.view());

    RecordingNotifiable rec7, rec8;
    TSInput             in7{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    TSInput             in8{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    in7.view().bind_output(relay.view());
    in8.view().bind_output(relay.view());
    auto root7 = in7.view(&rec7, next);
    auto root8 = in8.view(&rec8, next);
    auto at7   = root7.as_dict().at(seven.view());
    auto at8   = root8.as_dict().at(eight.view());
    at7.make_active();
    at8.make_active();
    REQUIRE_FALSE(root7.active());
    REQUIRE(root7.as_dict().find_slot(seven.view()) == 0);
    REQUIRE(at7.value().checked_as<int>() == 70);

    // The switch cycle: the sample shows B's value for each key.
    relay.view(next).bind_forwarding_target_sampled(b.view(next));
    REQUIRE(root7.as_dict().find_slot(seven.view()) == 1);  // the premise: reversed slots
    CHECK(rec7.notified == std::vector<DateTime>{next});
    CHECK(rec8.notified == std::vector<DateTime>{next});
    CHECK(root7.as_dict().at(seven.view()).value().checked_as<int>() == 71);
    CHECK(root8.as_dict().at(eight.view()).value().checked_as<int>() == 81);
    CHECK(at7.value().checked_as<int>() == 71);
    CHECK(at8.value().checked_as<int>() == 81);

    SECTION("a later tick of key 7 wakes only the key 7 input") {
        const auto tick = next + MIN_TD;
        put(b, tick, seven, 72);
        CHECK(rec7.notified == std::vector<DateTime>{next, tick});
        CHECK(rec8.notified == std::vector<DateTime>{next});
        CHECK(at7.value().checked_as<int>() == 72);
    }
    SECTION("a later tick of key 8 wakes only the key 8 input") {
        const auto tick = next + MIN_TD;
        put(b, tick, eight, 82);
        CHECK(rec7.notified == std::vector<DateTime>{next});
        CHECK(rec8.notified == std::vector<DateTime>{next, tick});
        CHECK(at8.value().checked_as<int>() == 82);
    }
    SECTION("the abandoned producer no longer wakes either input") {
        const auto tick = next + MIN_TD;
        put(a, tick, seven, 73);
        CHECK(rec7.notified == std::vector<DateTime>{next});
        CHECK(rec8.notified == std::vector<DateTime>{next});
    }
    SECTION("returning to the first order keeps each key on its own value") {
        const auto back = next + MIN_TD;
        relay.view(back).bind_forwarding_target_sampled(a.view(back));
        CHECK(root7.as_dict().find_slot(seven.view()) == 0);
        CHECK(at7.value().checked_as<int>() == 70);
        CHECK(at8.value().checked_as<int>() == 80);
        const auto tick = back + MIN_TD;
        put(a, tick, seven, 74);
        CHECK(rec7.notified == std::vector<DateTime>{next, back, tick});
        CHECK(rec8.notified == std::vector<DateTime>{next, back});
    }
}

TEST_CASE("Active dictionary keys missing from a retarget stay distinct and resume on return",
          "[forwarding-withdrawal][dict-key-identity]") {
    // hgraph#2115: several keys can be absent from the new producer at once;
    // each keeps its own node and resumes at its own slot, also when the
    // producer that lacked them gains them later.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  next     = MIN_ST + MIN_TD;
    Value       seven{7}, eight{8}, nine{9};
    TSOutput    a{dict}, sparse{dict}, relay{endpoint};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        Value stored{value};
        auto  view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    put(a, MIN_ST, seven, 70);
    put(a, MIN_ST, eight, 80);
    put(a, MIN_ST, nine, 90);
    put(sparse, MIN_ST, nine, 91);  // lacks 7 and 8; holds 9 in slot 0
    relay.view().bind_forwarding_target(a.view());

    RecordingNotifiable rec;
    TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    in.view().bind_output(relay.view());
    auto root  = in.view(&rec, next);
    auto at7   = root.as_dict().at(seven.view());
    auto at8   = root.as_dict().at(eight.view());
    auto at9   = root.as_dict().at(nine.view());
    at7.make_active();
    at8.make_active();
    at9.make_active();

    relay.view(next).bind_forwarding_target_sampled(sparse.view(next));
    CHECK(at7.active());
    CHECK(at8.active());
    CHECK_FALSE(at7.valid());
    CHECK_FALSE(at8.valid());
    CHECK(at9.value().checked_as<int>() == 91);

    // Key 8 arrives on the sparse producer: a new lookup resumes its node
    // rather than adding a second one for the same key.
    const auto grow = next + MIN_TD;
    put(sparse, grow, eight, 81);
    auto again = root.as_dict().at(eight.view());
    CHECK(again.value().checked_as<int>() == 81);
    CHECK(again.active());

    const auto back = grow + MIN_TD;
    relay.view(back).bind_forwarding_target_sampled(a.view(back));
    CHECK(at7.value().checked_as<int>() == 70);
    CHECK(at8.value().checked_as<int>() == 80);
    CHECK(at9.value().checked_as<int>() == 90);
    const auto tick = back + MIN_TD;
    put(a, tick, seven, 71);
    CHECK(rec.notified.back() == tick);
    CHECK(at7.value().checked_as<int>() == 71);
}

TEST_CASE("An active dictionary key survives slot reuse and re-adding before a retarget",
          "[forwarding-withdrawal][dict-key-identity]") {
    // hgraph#2115 review (r32): the same key can come back on another slot of
    // one producer, and another key can take its old slot. Each key keeps one
    // node, nothing is destroyed on a retarget, and wake-ups follow the key.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    Value       seven{7}, eight{8}, nine{9};
    TSOutput    a{dict}, b{dict}, relay{endpoint};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        Value stored{value};
        auto  view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    const auto erase = [](TSOutput &out, DateTime time, const Value &key) {
        auto view = out.view(time);
        REQUIRE(view.as_dict().begin_mutation(time).erase(key.view()));
    };
    put(a, at(0), seven, 70);
    put(a, at(0), eight, 80);
    relay.view().bind_forwarding_target(a.view());

    RecordingNotifiable rec;
    TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    in.view().bind_output(relay.view());
    auto root = in.view(&rec, at(0));
    auto at7  = root.as_dict().at(seven.view());
    at7.make_active();
    REQUIRE(root.as_dict().find_slot(seven.view()) == 0);

    erase(a, at(1), seven);
    put(a, at(2), nine, 90);  // takes the slot key 7 held
    REQUIRE(root.as_dict().find_slot(nine.view()) == 0);
    // The retained view of key 7 must not read key 9 off the slot it left,
    // before any fresh lookup repairs anything.
    CHECK_FALSE(at7.valid());
    auto at9 = root.as_dict().at(nine.view());
    at9.make_active();
    CHECK(at9.value().checked_as<int>() == 90);
    CHECK_FALSE(at7.valid());

    put(a, at(3), seven, 71);  // key 7 returns on a different slot
    REQUIRE(root.as_dict().find_slot(seven.view()) != 0);
    auto again7 = root.as_dict().at(seven.view());
    CHECK(again7.active());
    CHECK(at7.active());  // the retained view and the new one name the same path
    CHECK(at7.value().checked_as<int>() == 71);
    CHECK(again7.value().checked_as<int>() == 71);
    CHECK(at9.value().checked_as<int>() == 90);

    // A resumed node is subscribed again: later ticks wake the consumer.
    const auto before = rec.notified.size();
    put(a, at(4), seven, 72);
    REQUIRE(rec.notified.size() == before + 1);
    CHECK(rec.notified.back() == at(4));
    put(a, at(5), nine, 92);
    REQUIRE(rec.notified.size() == before + 2);
    CHECK(rec.notified.back() == at(5));
    put(a, at(6), eight, 82);  // never activated: silent
    CHECK(rec.notified.size() == before + 2);

    // Retarget to a producer holding the keys in another order: no node is lost.
    put(b, at(0), nine, 91);
    put(b, at(0), seven, 73);
    put(b, at(0), eight, 83);
    relay.view(at(7)).bind_forwarding_target_sampled(b.view(at(7)));
    CHECK(rec.notified.size() == before + 3);
    CHECK(at7.value().checked_as<int>() == 73);
    CHECK(again7.value().checked_as<int>() == 73);
    CHECK(at9.value().checked_as<int>() == 91);
    put(b, at(8), nine, 92);
    CHECK(rec.notified.size() == before + 4);
    put(b, at(9), eight, 84);
    CHECK(rec.notified.size() == before + 4);
    put(b, at(10), seven, 74);
    CHECK(rec.notified.size() == before + 5);
    CHECK(at7.value().checked_as<int>() == 74);
    // The abandoned producer is no longer observed.
    put(a, at(11), seven, 75);
    put(a, at(12), nine, 93);
    CHECK(rec.notified.size() == before + 5);
}

TEST_CASE("A waiting dictionary key attaches when it arrives, before any lookup",
          "[forwarding-withdrawal][dict-key-identity]") {
    // hgraph#2115 review (r15): a held path whose key the producer lacks waits
    // for it; arrival and later ticks reach the consumer with no fresh lookup.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    Value       seven{7}, eight{8};
    TSOutput    a{dict}, b{dict}, relay{endpoint};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        Value stored{value};
        auto  view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    const auto erase = [](TSOutput &out, DateTime time, const Value &key) {
        auto view = out.view(time);
        REQUIRE(view.as_dict().begin_mutation(time).erase(key.view()));
    };
    put(a, at(0), seven, 70);
    put(a, at(0), eight, 80);
    put(b, at(0), eight, 81);
    put(b, at(0), seven, 71);
    relay.view().bind_forwarding_target(a.view());

    RecordingNotifiable rec;
    TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    in.view().bind_output(relay.view());
    auto root = in.view(&rec, at(0));
    auto at7  = root.as_dict().at(seven.view());
    at7.make_active();

    SECTION("a key removed on the producer and re-added on a new slot") {
        erase(a, at(1), seven);
        CHECK(at7.active());
        CHECK_FALSE(at7.valid());
        put(a, at(2), seven, 72);  // arrives: reaches the consumer once
        CHECK(rec.notified.back() == at(2));
        CHECK(at7.value().checked_as<int>() == 72);
        const auto before = rec.notified.size();
        put(a, at(3), seven, 73);
        REQUIRE(rec.notified.size() == before + 1);
        CHECK(rec.notified.back() == at(3));
        put(a, at(4), eight, 82);
        CHECK(rec.notified.size() == before + 1);
    }
    SECTION("a key missing from the replacement producer is reported removed on the switch") {
        erase(b, at(1), seven);
        relay.view(at(1)).bind_forwarding_target_sampled(b.view(at(1)));
        CHECK(at7.active());
        CHECK_FALSE(at7.valid());
        auto now       = in.view(&rec, at(1));
        auto now_items = now.as_dict();
        REQUIRE(range_size(now_items.removed_keys()) == 1);
        CHECK(*now_items.removed_keys().begin() == seven.view());
        // The path projects the replacement's removed slot, not a live-only
        // lookup: it still reads the value that slot held.
        auto removed = at7.borrowed_ref(at(1));
        REQUIRE(removed.valid());
        CHECK(removed.value().checked_as<int>() == 71);
        put(b, at(2), seven, 72);
        CHECK(at7.value().checked_as<int>() == 72);  // held view, no lookup
        const auto before = rec.notified.size();
        put(b, at(3), seven, 73);
        REQUIRE(rec.notified.size() == before + 1);
        CHECK(rec.notified.back() == at(3));
        put(b, at(4), eight, 82);
        CHECK(rec.notified.size() == before + 1);
    }
    SECTION("a sparse producer that gains the key later") {
        put(b, at(0), eight, 81);
        erase(b, at(1), seven);
        relay.view(at(2)).bind_forwarding_target_sampled(b.view(at(2)));
        CHECK_FALSE(at7.valid());
        put(b, at(3), seven, 74);
        CHECK(at7.value().checked_as<int>() == 74);
        const auto before = rec.notified.size();
        put(b, at(4), seven, 75);
        REQUIRE(rec.notified.size() == before + 1);
        CHECK(rec.notified.back() == at(4));
    }
}

TEST_CASE("An active descendant of a passive dictionary entry follows its key and re-attaches",
          "[forwarding-withdrawal][dict-key-identity]") {
    // hgraph#2115 review (r15): only items.at(7).at(1) is active; the entry
    // for 7 is passive. The entry leaves and returns, and moves between
    // producers placing 7 in another slot.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *inner    = registry.tsd(integer, registry.ts(integer));
    const auto *outer    = registry.tsd(integer, inner);
    const auto  endpoint = TSEndpointSchema::peered(outer);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    Value       seven{7}, eight{8}, one{1}, two{2};
    TSOutput    a{outer}, b{outer}, relay{endpoint};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, const Value &inner_key, int value) {
        Value stored{value};
        auto  view = out.view(time);
        {
            auto mutation = view.as_dict().begin_mutation(time);
            static_cast<void>(mutation.at(key.view()));
        }
        auto entry = view.as_dict().at(key.view());
        entry.as_dict().begin_mutation(time).set(inner_key.view(), stored.view());
    };
    const auto erase = [](TSOutput &out, DateTime time, const Value &key) {
        auto view = out.view(time);
        REQUIRE(view.as_dict().begin_mutation(time).erase(key.view()));
    };
    put(a, at(0), seven, one, 70);
    put(a, at(0), eight, one, 80);
    put(b, at(0), eight, one, 81);
    put(b, at(0), seven, one, 71);
    relay.view().bind_forwarding_target(a.view());

    RecordingNotifiable rec;
    TSInput             in{TSInputBuilderFactory::checked_builder_for(*outer, endpoint)};
    in.view().bind_output(relay.view());
    auto root  = in.view(&rec, at(0));
    auto entry = root.as_dict().at(seven.view());
    auto leaf  = entry.as_dict().at(one.view());
    leaf.make_active();
    REQUIRE_FALSE(entry.active());
    CHECK(leaf.value().checked_as<int>() == 70);

    SECTION("erased and re-added on the same producer") {
        erase(a, at(1), seven);
        CHECK_FALSE(leaf.valid());
        put(a, at(3), seven, one, 72);  // after the physical erase
        CHECK(leaf.value().checked_as<int>() == 72);
        const auto before = rec.notified.size();
        put(a, at(4), seven, one, 73);
        REQUIRE(rec.notified.size() == before + 1);
        CHECK(rec.notified.back() == at(4));
        put(a, at(5), eight, one, 82);
        put(a, at(6), seven, two, 74);  // another inner key of the same entry
        CHECK(rec.notified.size() == before + 1);
    }
    SECTION("moved to a producer that places the entry in another slot") {
        relay.view(at(1)).bind_forwarding_target_sampled(b.view(at(1)));
        CHECK(leaf.value().checked_as<int>() == 71);
        const auto before = rec.notified.size();
        put(b, at(2), eight, one, 82);
        CHECK(rec.notified.size() == before);
        put(b, at(3), seven, one, 72);
        REQUIRE(rec.notified.size() == before + 1);
        CHECK(rec.notified.back() == at(3));
    }
}

TEST_CASE("A dictionary in a growing list that first becomes reachable on a retry resolves its key",
          "[forwarding-withdrawal][dict-key-identity]") {
    // hgraph#2115 review (r15): only list[1].at(7) is active. The first
    // producer holds [7, 8] there; the replacement is shorter, then grows
    // position 1 with [8, 7]. The retry projects the dictionary for the first
    // time and must pick key 7 off its new slot.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto *list     = registry.tsl(dict);
    const auto  endpoint = TSEndpointSchema::peered(list);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    Value       seven{7}, eight{8};
    TSOutput    wide{list}, narrow{list}, relay{endpoint};
    const auto  put = [](TSOutput &out, DateTime time, std::size_t position, const Value &key, int value) {
        Value stored{value};
        auto  view = out.view(time);
        auto items = view.as_list();
        items.resize(std::max<std::size_t>(position + 1, items.size()));
        auto element = items[position];
        auto entries = element.as_dict();
        entries.begin_mutation(time).set(key.view(), stored.view());
    };
    put(wide, at(0), 1, seven, 70);
    put(wide, at(0), 1, eight, 80);
    put(narrow, at(0), 0, eight, 30);
    relay.view().bind_forwarding_target(wide.view());

    RecordingNotifiable rec;
    TSInput             in{TSInputBuilderFactory::checked_builder_for(*list, endpoint)};
    in.view().bind_output(relay.view());
    auto root = in.view(&rec, at(0));
    auto items   = root.as_list();
    auto element = items[1];
    auto entries = element.as_dict();
    auto at7     = entries.at(seven.view());
    at7.make_active();
    CHECK(at7.value().checked_as<int>() == 70);

    relay.view(at(1)).bind_forwarding_target_sampled(narrow.view(at(1)));
    CHECK_FALSE(at7.valid());
    const auto before = rec.notified.size();
    // Position 1 appears holding [8]: the dictionary is reachable for the
    // first time, on a retry, and key 8 sits in the slot key 7 held before.
    put(narrow, at(2), 1, eight, 81);
    CHECK(rec.notified.size() == before);
    CHECK_FALSE(at7.valid());
    put(narrow, at(3), 1, seven, 71);  // key 7 arrives, in slot 1
    CHECK(at7.value().checked_as<int>() == 71);
    REQUIRE(rec.notified.size() == before + 1);
    CHECK(rec.notified.back() == at(3));
    put(narrow, at(4), 1, eight, 82);  // not the selected key
    CHECK(rec.notified.size() == before + 1);
    put(narrow, at(5), 1, seven, 72);
    REQUIRE(rec.notified.size() == before + 2);
    CHECK(rec.notified.back() == at(5));
}

TEST_CASE("A prepared reference route follows a dictionary key across a retarget",
          "[forwarding-withdrawal][dict-key-identity]") {
    // hgraph#2115 review (r15): a route prepared on A must select the same key
    // on B as the retained view, through reversal, absence and return.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    Value       seven{7}, eight{8};
    TSOutput    a{dict}, b{dict}, sparse{dict}, relay{endpoint};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        Value stored{value};
        auto  view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    put(a, at(0), seven, 70);
    put(a, at(0), eight, 80);
    put(b, at(0), eight, 81);
    put(b, at(0), seven, 71);
    put(sparse, at(0), eight, 82);
    relay.view().bind_forwarding_target(a.view());

    TSInput in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    in.view().bind_output(relay.view());
    auto root  = in.view(nullptr, at(0));
    auto at7   = root.as_dict().at(seven.view());
    const auto route = at7.prepare_reference_route();
    const auto expect = [&](TSOutput &producer, int step) {
        auto view = producer.view(at(step));
        const TimeSeriesReference selected{view.as_dict().at(seven.view())};
        CHECK(route.read(at(step)) == selected);
        CHECK(at7.reference() == selected);
    };
    expect(a, 0);
    relay.view(at(1)).bind_forwarding_target_sampled(b.view(at(1)));
    expect(b, 1);  // reversed slot order
    relay.view(at(2)).bind_forwarding_target_sampled(sparse.view(at(2)));
    CHECK(route.read(at(2)).is_empty());  // absence
    CHECK(at7.reference().is_empty());
    relay.view(at(3)).bind_forwarding_target_sampled(a.view(at(3)));
    expect(a, 3);  // return
}

TEST_CASE("Reading a fresh dictionary key per retarget retains one node per slot",
          "[forwarding-withdrawal][dict-key-identity][memory]") {
    // hgraph#2115 review (r15): alternate two one-entry producers, each move
    // reading a key never read before and discarding the view. Retention must
    // follow the live width, not the number of keys ever read.
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    TSOutput    origin{dict}, first{dict}, second{dict}, relay{endpoint};
    const Value absent{-1};
    {
        const Value stored{-1};
        auto        view = origin.view(MIN_ST);
        view.as_dict().begin_mutation(MIN_ST).set(absent.view(), stored.view());
    }
    relay.view().bind_forwarding_target(origin.view());
    RecordingNotifiable notifier;
    TSInput in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    in.view().bind_output(relay.view());
    // An active path on the slot the fresh keys take must not stop their
    // nodes being reused.
    if (GENERATE(false, true))
    {
        auto root  = in.view(&notifier, MIN_ST);
        auto items = root.as_dict();
        items.at(absent.view()).make_active();
    }

    const auto move_and_read = [&](int step) {
        TSOutput &target = (step % 2 == 0) ? first : second;
        const auto time  = MIN_ST + (step + 1) * MIN_TD;
        const Value key{step};
        {
            auto view     = target.view(time);
            auto mutation = view.as_dict().begin_mutation(time);
            // One live entry: drop the previous key, add the new one.
            if (step >= 2) {
                const Value previous{step - 2};
                REQUIRE(mutation.erase(previous.view()));
            }
            Value stored{step};
            mutation.set(key.view(), stored.view());
        }
        relay.view(time).bind_forwarding_target_sampled(target.view(time));
        auto root  = in.view(nullptr, time);
        auto items = root.as_dict();
        auto child = items.at(key.view());
        REQUIRE(child.valid());
        return in.dynamic_storage_metrics();
    };
    // Retention rises and falls with the sweep, so compare the peaks.
    const auto peak = [&](int first_step, int last_step) {
        DynamicStorageMetrics result{};
        for (int step = first_step; step < last_step; ++step) {
            const auto metrics    = move_and_read(step);
            result.live_bytes     = std::max(result.live_bytes, metrics.live_bytes);
            result.reserved_bytes = std::max(result.reserved_bytes, metrics.reserved_bytes);
        }
        return result;
    };
    const auto warm  = peak(0, 64);
    const auto later = peak(64, 640);
    CHECK(later.live_bytes <= warm.live_bytes);
    CHECK(later.reserved_bytes <= warm.reserved_bytes);
}

TEST_CASE("The dictionary key index of an input is counted in its dynamic storage metrics",
          "[memory][dict-key-identity]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    TSOutput    producer{dict};
    for (int key = 0; key < 200; ++key) {
        Value k{key}, v{key};
        auto  view = producer.view(MIN_ST);
        view.as_dict().begin_mutation(MIN_ST).set(k.view(), v.view());
    }
    RecordingNotifiable notifier;
    TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    in.view().bind_output(producer.view());
    auto root  = in.view(&notifier, MIN_ST);
    auto items = root.as_dict();
    {
        const Value k{0};
        items.at(k.view()).make_active();
    }
    const auto one = in.dynamic_storage_metrics();
    for (int key = 1; key < 200; ++key) {
        const Value k{key};
        items.at(k.view()).make_active();
    }
    const auto many = in.dynamic_storage_metrics();
    // Per extra key: the node, its entry in the children map (value + bucket)
    // and its entry in the key index (pointer + bucket).
    const std::size_t bucket  = 2 * sizeof(std::uint32_t);
    const std::size_t per_key = sizeof(detail::TSInputTargetActiveNode) +
                                (sizeof(std::size_t) + sizeof(void *) + bucket) +  // children map
                                (sizeof(void *) + bucket);                         // key index
    CHECK(many.live_bytes - one.live_bytes >= 199 * per_key);
    CHECK(many.reserved_bytes >= many.live_bytes);
}

// Explicitly selected; normal correctness gates do not run timing work.
//   hgraph_unit_tests '[dict-key-scaling]'
// hgraph#2115 (CLAUDE.md section 3 (iv)): the per-element cost of keyed
// navigation and of a retarget must stay flat as n doubles, also once one
// active key is detached on the current producer.
TEST_CASE("Active dictionary keys scale linearly across retargets and navigation", "[.][dict-key-scaling]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  ns_per   = [](auto start, std::size_t count) {
        return std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count() /
               static_cast<double>(count);
    };
    for (const int count : {2000, 4000, 8000, 16000, 32000, 64000, 128000}) {
        TSOutput forward{dict}, reverse{dict}, fresh{dict}, relay{endpoint};
        const auto fill = [&](TSOutput &out, bool descending, int first, int last) {
            auto view     = out.view(MIN_ST);
            auto mutation = view.as_dict().begin_mutation(MIN_ST);
            for (int step = 0; step < last - first; ++step) {
                const int key = descending ? last - 1 - step : first + step;
                Value k{key}, v{key};
                mutation.set(k.view(), v.view());
            }
        };
        fill(forward, false, 0, count);
        fill(reverse, true, 0, count);
        fill(fresh, false, count, 2 * count);  // none of the keys read so far
        relay.view().bind_forwarding_target(forward.view());
        RecordingNotifiable rec;
        TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        in.view().bind_output(relay.view());
        auto root  = in.view(&rec, MIN_ST);
        auto items = root.as_dict();

        auto start = std::chrono::steady_clock::now();
        std::vector<TSInputView> children;
        children.reserve(static_cast<std::size_t>(count));
        for (int key = 0; key < count; ++key) {
            Value k{key};
            children.push_back(items.at(k.view()));
            children.back().make_active();
        }
        const double activate = ns_per(start, static_cast<std::size_t>(count));

        auto tick = MIN_ST + MIN_TD;
        start     = std::chrono::steady_clock::now();
        relay.view(tick).bind_forwarding_target_sampled(reverse.view(tick));
        const double retarget = ns_per(start, static_cast<std::size_t>(count));
        for (int key = 0; key < count; key += count / 8) {
            REQUIRE(children[static_cast<std::size_t>(key)].value().checked_as<int>() == key);
        }

        tick = tick + MIN_TD;
        start = std::chrono::steady_clock::now();
        relay.view(tick).bind_forwarding_target_sampled(forward.view(tick));
        const double retarget_back = ns_per(start, static_cast<std::size_t>(count));

        // Every active key is now missing; the replacement producer holds n
        // keys never read before. Time their first navigation.
        tick = tick + MIN_TD;
        relay.view(tick).bind_forwarding_target_sampled(fresh.view(tick));
        REQUIRE_FALSE(children[0].valid());
        start = std::chrono::steady_clock::now();
        std::size_t seen = 0;
        for (int key = count; key < 2 * count; ++key) {
            Value k{key};
            seen += items.at(k.view()).valid() ? 1 : 0;
        }
        const double first_navigation = ns_per(start, static_cast<std::size_t>(count));
        REQUIRE(seen == static_cast<std::size_t>(count));
        // Every active key is awaited here; all arrive in one later cycle,
        // where each must retry its own path only.
        TSOutput arriving{dict};
        fill(arriving, false, 2 * count, 2 * count + 1);
        tick = tick + MIN_TD;
        relay.view(tick).bind_forwarding_target_sampled(arriving.view(tick));
        tick = tick + MIN_TD;
        start = std::chrono::steady_clock::now();
        {
            auto view     = arriving.view(tick);
            auto mutation = view.as_dict().begin_mutation(tick);
            for (int key = 0; key < count; ++key) {
                Value k{key}, v{key};
                mutation.set(k.view(), v.view());
            }
        }
        const double arrival = ns_per(start, static_cast<std::size_t>(count));
        for (int key = 0; key < count; key += count / 8) {
            REQUIRE(children[static_cast<std::size_t>(key)].borrowed_ref(tick).value().checked_as<int>() == key);
        }
        std::cout << "dict_key_identity count=" << count << " activate_ns=" << activate
                  << " retarget_ns=" << retarget << " retarget_back_ns=" << retarget_back
                  << " first_navigation_ns=" << first_navigation << " arrival_ns=" << arrival << '\n';
    }
}

// One active key stays absent while the others tick one at a time: a tick must
// cost the same however many paths are active.
TEST_CASE("Ticks while a dictionary key is awaited cost a flat amount", "[.][dict-key-scaling]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    for (const int count : {2000, 4000, 8000, 16000, 32000}) {
        TSOutput producer{dict}, sparse{dict}, relay{endpoint};
        const auto fill = [&](TSOutput &out, int last) {
            auto view     = out.view(MIN_ST);
            auto mutation = view.as_dict().begin_mutation(MIN_ST);
            for (int key = 0; key < last; ++key) {
                Value k{key}, v{key};
                mutation.set(k.view(), v.view());
            }
        };
        fill(producer, count);
        fill(sparse, count - 1);  // lacks the last key
        relay.view().bind_forwarding_target(producer.view());
        RecordingNotifiable rec;
        TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        in.view().bind_output(relay.view());
        auto root  = in.view(&rec, MIN_ST);
        auto items = root.as_dict();
        for (int key = 0; key < count; ++key) {
            Value k{key};
            items.at(k.view()).make_active();
        }
        relay.view(MIN_ST + MIN_TD).bind_forwarding_target_sampled(sparse.view(MIN_ST + MIN_TD));

        constexpr int ticks = 2000;
        const auto    start = std::chrono::steady_clock::now();
        for (int step = 0; step < ticks; ++step) {
            const auto time = MIN_ST + (step + 2) * MIN_TD;
            Value      k{step % 100}, v{step};
            auto       view = sparse.view(time);
            view.as_dict().begin_mutation(time).set(k.view(), v.view());
        }
        const double per_tick =
            std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count() / ticks;
        std::cout << "dict_key_awaited_tick count=" << count << " per_tick_ns=" << per_tick << '\n';
    }
}

// Every active key is awaited and they arrive one per cycle: an arrival must
// cost the same however many are still waiting.
TEST_CASE("Awaited dictionary keys arriving one per cycle cost a flat amount", "[.][dict-key-scaling]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    for (const int count : {2000, 4000, 8000, 16000, 32000}) {
        TSOutput producer{dict}, empty{dict}, relay{endpoint};
        {
            auto view     = producer.view(MIN_ST);
            auto mutation = view.as_dict().begin_mutation(MIN_ST);
            for (int key = 0; key < count; ++key) {
                Value k{key}, v{key};
                mutation.set(k.view(), v.view());
            }
        }
        relay.view().bind_forwarding_target(producer.view());
        RecordingNotifiable rec;
        TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        in.view().bind_output(relay.view());
        auto root  = in.view(&rec, MIN_ST);
        auto items = root.as_dict();
        for (int key = 0; key < count; ++key) {
            Value k{key};
            items.at(k.view()).make_active();
        }
        relay.view(MIN_ST + MIN_TD).bind_forwarding_target_sampled(empty.view(MIN_ST + MIN_TD));
        rec.notified.clear();

        const auto start = std::chrono::steady_clock::now();
        for (int key = 0; key < count; ++key) {
            const auto time = MIN_ST + (key + 2) * MIN_TD;
            Value      k{key}, v{key};
            auto       view = empty.view(time);
            view.as_dict().begin_mutation(time).set(k.view(), v.view());
        }
        const double per_arrival =
            std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count() / count;
        REQUIRE(rec.notified.size() == static_cast<std::size_t>(count));
        std::cout << "dict_key_arrival_per_cycle count=" << count << " per_arrival_ns=" << per_arrival << '\n';
    }
}

// Alternate two one-entry producers, reading a fresh key after each move and
// discarding the view: per-move cost and retained storage must stay flat.
TEST_CASE("Fresh dictionary keys per retarget cost a flat amount and retain a flat amount", "[.][dict-key-scaling]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    for (const int moves : {2000, 4000, 8000, 16000, 32000}) {
        TSOutput first{dict}, second{dict}, relay{endpoint};
        relay.view().bind_forwarding_target(first.view());
        TSInput in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        in.view().bind_output(relay.view());
        const auto start = std::chrono::steady_clock::now();
        for (int step = 0; step < moves; ++step) {
            TSOutput &target = (step % 2 == 0) ? first : second;
            const auto time  = MIN_ST + (step + 1) * MIN_TD;
            const Value key{step};
            {
                auto view     = target.view(time);
                auto mutation = view.as_dict().begin_mutation(time);
                if (step >= 2) {
                    const Value previous{step - 2};
                    REQUIRE(mutation.erase(previous.view()));
                }
                Value stored{step};
                mutation.set(key.view(), stored.view());
            }
            relay.view(time).bind_forwarding_target_sampled(target.view(time));
            auto root  = in.view(nullptr, time);
            auto items = root.as_dict();
            REQUIRE(items.at(key.view()).valid());
        }
        const double per_move = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count() /
                                static_cast<double>(moves);
        const auto metrics = in.dynamic_storage_metrics();
        std::cout << "dict_key_churn moves=" << moves << " per_move_ns=" << per_move
                  << " retained_live_bytes=" << metrics.live_bytes << " reserved_bytes=" << metrics.reserved_bytes
                  << '\n';
    }
}

TEST_CASE("Plain child bind keeps timestamp replay quiet for an active assembled list", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto               &registry = TypeRegistry::instance();
    const auto         *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    const auto         *list     = registry.tsl(scalar, 2);
    const auto          endpoint = TSEndpointSchema::peered(scalar);
    const auto          t0       = MIN_ST;
    const auto          t1       = t0 + MIN_TD;
    RecordingNotifiable recorder;
    TSOutput            a{scalar}, b{scalar}, c{scalar}, d{scalar};
    set_output(a, 1, t0);
    set_output(b, 2, t0);
    set_output(d, 4, t0);

    const auto *root = registry.un_named_tsb({{"items", list}});
    TSInput     input{TSInputBuilderFactory::checked_builder_for(
        *root, TSEndpointSchema::non_peered(root, {TSEndpointSchema::non_peered_list(list, endpoint)}))};
    auto        args     = input.view(&recorder, t1);
    auto        bundle   = args.as_bundle();
    auto        items    = bundle.field("items");
    auto        children = items.as_list();
    children[0].bind_output(a.view(t0));
    children[1].bind_output(b.view(t0));
    items.make_active();
    REQUIRE(recorder.notified.empty());
    REQUIRE(items.last_modified_time() == t0);

    SECTION("a source published in the binding cycle stays quiet while reflecting current state") {
        set_output(c, 3, t1);
        children[0].bind_output(c.view(t1));
        CHECK(recorder.notified.empty());
        CHECK(children[0].valid());
        CHECK(children[0].value().checked_as<int>() == 3);
        CHECK(children[0].last_modified_time() == t1);
        CHECK(children[0].modified());
        CHECK(items.valid());
        CHECK(items.last_modified_time() == t1);
        CHECK(items.modified());

        // A later sibling tick in the same cycle still wakes the active list.
        set_output(b, 20, t1);
        CHECK(recorder.notified == std::vector<DateTime>{t1});
        CHECK(children[1].value().checked_as<int>() == 20);
    }
    SECTION("an older source stays quiet and unmodified") {
        children[0].bind_output(d.view(t1));
        CHECK(recorder.notified.empty());
        CHECK(children[0].valid());
        CHECK(children[0].value().checked_as<int>() == 4);
        CHECK(children[0].last_modified_time() == t0);
        CHECK_FALSE(children[0].modified());
        CHECK(items.last_modified_time() == t0);
        CHECK_FALSE(items.modified());
    }
    SECTION("a sampled bind wakes the active assembled list") {
        children[0].bind_output_sampled(d.view(t1), t1);
        CHECK(recorder.notified == std::vector<DateTime>{t1});
        CHECK(children[0].modified());
        CHECK(children[0].last_modified_time() == t1);
        CHECK(items.modified());
        CHECK(items.last_modified_time() == t1);
    }
}

TEST_CASE("A route-only bind refreshes the tracking subscription in both directions", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto               &registry = TypeRegistry::instance();
    const auto         *integer  = registry.register_scalar<int>("int32");
    const auto         *dict     = registry.tsd(integer, registry.ts(integer));
    const auto         *signal   = registry.signal();
    const auto          t0       = MIN_ST;
    const auto          t1       = t0 + MIN_TD;
    const auto          t2       = t1 + MIN_TD;
    RecordingNotifiable recorder;
    TSOutput            producer{dict}, relay{TSEndpointSchema::peered(dict)};
    Value               key{1}, value{10};
    {
        auto view = producer.view(t0);
        view.as_dict().begin_mutation(t0).set(key.view(), value.view());
    }
    relay.view(t0).bind_forwarding_target(producer.view(t0));
    const auto producer_data = producer.data_view();
    const auto key_set = producer_data.as_dict().key_set().base();
    const auto base_producer_observers = producer_data.observer_count();
    const auto base_key_set_observers  = key_set.observer_count();

    TSInput input{TSInputBuilderFactory::checked_builder_for(*signal, TSEndpointSchema::peered(signal))};
    auto    view = input.view(&recorder, t0);
    view.bind_output_sampled(producer.view(t0), t0);
    view.make_structural_active();
    REQUIRE_FALSE(view.bound_target_is_reference());
    REQUIRE(producer.data_view().observer_count() == base_producer_observers);
    REQUIRE(key_set.observer_count() == base_key_set_observers + 2);

    // Direct producer -> relay exposing the same producer: narrow tracking must widen immediately.
    input.view(&recorder, t1).bind_output_sampled(relay.view(t1), t1);
    CHECK(input.view(&recorder, t1).bound_target_is_reference());
    CHECK(producer.data_view().observer_count() == base_producer_observers + 1);
    CHECK(key_set.observer_count() == base_key_set_observers + 1);

    // Relay -> direct producer: tracking must narrow back to structure immediately.
    input.view(&recorder, t2).bind_output_sampled(producer.view(t2), t2);
    CHECK_FALSE(input.view(&recorder, t2).bound_target_is_reference());
    CHECK(producer.data_view().observer_count() == base_producer_observers);
    CHECK(key_set.observer_count() == base_key_set_observers + 2);
}

TEST_CASE("Growing-list recovery gates retries on extent changes", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto               &registry = TypeRegistry::instance();
    const auto         *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    const auto         *list     = registry.tsl(scalar);
    const auto          endpoint = TSEndpointSchema::peered(list);
    const auto          t0       = MIN_ST;
    const auto          t1       = t0 + MIN_TD;
    const auto          t2       = t1 + MIN_TD;
    const auto          t3       = t2 + MIN_TD;
    const auto          t4       = t3 + MIN_TD;
    RecordingNotifiable recorder;
    TSOutput            wide{list}, narrow{list}, relay{endpoint};
    {
        auto wv = wide.view(t0);
        wv.as_list().resize(2);
        auto wl = wv.as_list();
        REQUIRE(wl[0].begin_mutation(t0).copy_value_from(Value{10}.view()));
        REQUIRE(wl[1].begin_mutation(t0).copy_value_from(Value{20}.view()));
        auto nv = narrow.view(t0);
        nv.as_list().resize(1);
        auto nl = nv.as_list();
        REQUIRE(nl[0].begin_mutation(t0).copy_value_from(Value{30}.view()));
    }
    relay.view().bind_forwarding_target(wide.view());
    TSInput input{TSInputBuilderFactory::checked_builder_for(*list, endpoint)};
    auto    root  = input.view(&recorder, t0);
    root.bind_output_sampled(relay.view(t0), t0);
    auto    items = root.as_list();
    auto    pos1  = items[1];
    pos1.make_active();
    RecordingNotifiable link_recorder;
    MemoryUtils::ErasedOwner<> link_storage{detail::target_link_storage_plan_for(TSTypeKind::TSL)};
    auto *direct_link = detail::target_link_storage_access_for(TSTypeKind::TSL).get_mutable(link_storage.data());
    REQUIRE(direct_link != nullptr);
    direct_link->bind_sampled(*list, wide.view(t0), t0);
    auto &direct_pos1 = direct_link->child_node(nullptr, 1);
    direct_link->make_active(&direct_pos1, wide.data_view().indexed_child_at(1),
                             detail::TSInputObservationKind::Value, &link_recorder);
    REQUIRE(direct_link->state()->active_root() != nullptr);
    CHECK(direct_link->state()->active_root()->awaiting_extent ==
          detail::TSInputTargetActiveNode::no_awaiting_extent);
    REQUIRE(recorder.notified.empty());

    // Retarget to shorter list: position 1 waits at extent 1.
    relay.view(t1).bind_forwarding_target_sampled(narrow.view(t1));
    direct_link->bind_sampled(*list, narrow.view(t1), t1);
    CHECK(recorder.notified == std::vector<DateTime>{t1});
    CHECK_FALSE(pos1.borrowed_ref(t1).valid());
    CHECK(direct_link->state()->active_root()->awaiting_position);
    CHECK(direct_link->state()->active_root()->awaiting_extent == 1);

    // Same-extent tick keeps position 1 quiet and gated at extent 1.
    {
        auto nv = narrow.view(t2);
        auto nl = nv.as_list();
        REQUIRE(nl[0].begin_mutation(t2).copy_value_from(Value{31}.view()));
    }
    CHECK(recorder.notified == std::vector<DateTime>{t1});
    CHECK(direct_link->state()->active_root()->awaiting_position);
    CHECK(direct_link->state()->active_root()->awaiting_extent == 1);

    // Growing the list past extent 1 reattaches position 1 and delivers its value and next tick.
    {
        auto nv = narrow.view(t3);
        nv.as_list().resize(2);
        auto nl = nv.as_list();
        REQUIRE(nl[1].begin_mutation(t3).copy_value_from(Value{40}.view()));
    }
    CHECK(recorder.notified == std::vector<DateTime>{t1, t3});
    CHECK_FALSE(direct_link->state()->active_root()->awaiting_position);
    CHECK(direct_link->state()->active_root()->awaiting_extent ==
          detail::TSInputTargetActiveNode::no_awaiting_extent);
    CHECK(pos1.borrowed_ref(t3).valid());
    CHECK(pos1.borrowed_ref(t3).value().checked_as<int>() == 40);

    {
        auto nv = narrow.view(t4);
        auto nl = nv.as_list();
        REQUIRE(nl[1].begin_mutation(t4).copy_value_from(Value{41}.view()));
    }
    CHECK(recorder.notified == std::vector<DateTime>{t1, t3, t4});
    CHECK(pos1.borrowed_ref(t4).value().checked_as<int>() == 41);
}

TEST_CASE("Forwarding clear wakes a watcher subscribed after a same-cycle producer tick", "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    const auto  t0       = MIN_ST;
    const auto  t1       = t0 + MIN_TD;

    SECTION("same-cycle write then subscribe then sampled clear") {
        TSOutput producer{scalar}, relay{TSEndpointSchema::peered(scalar)};
        REQUIRE(producer.view(t0).begin_mutation(t0).copy_value_from(Value{10}.view()));
        relay.view(t0).bind_forwarding_target_sampled(producer.view(t0));

        // Producer ticks at t1 before the watcher subscribes.
        REQUIRE(producer.view(t1).begin_mutation(t1).copy_value_from(Value{20}.view()));
        RecordingNotifiable late_watcher;
        relay.view(t1).subscribe(&late_watcher);
        REQUIRE(late_watcher.notified.empty());

        relay.view(t1).clear_forwarding_target_sampled();
        CHECK(late_watcher.notified == std::vector<DateTime>{t1});
        auto cleared = relay.view(t1);
        CHECK_FALSE(cleared.valid());
        CHECK_FALSE(cleared.modified());
        CHECK(cleared.last_modified_time() == MIN_DT);
        CHECK_FALSE(cleared.delta_value().has_value());
        relay.view(t1).unsubscribe(&late_watcher);
    }

    SECTION("same-cycle write then subscribe then running clear") {
        TSOutput producer{scalar}, relay{TSEndpointSchema::peered(scalar)};
        REQUIRE(producer.view(t0).begin_mutation(t0).copy_value_from(Value{10}.view()));
        relay.view(t0).bind_forwarding_target_sampled(producer.view(t0));

        REQUIRE(producer.view(t1).begin_mutation(t1).copy_value_from(Value{20}.view()));
        RecordingNotifiable late_watcher;
        relay.view(t1).subscribe(&late_watcher);
        REQUIRE(late_watcher.notified.empty());

        relay.view(t1).clear_forwarding_target();
        CHECK(late_watcher.notified == std::vector<DateTime>{t1});
        auto cleared = relay.view(t1);
        CHECK_FALSE(cleared.valid());
        CHECK_FALSE(cleared.modified());
        CHECK(cleared.last_modified_time() == MIN_DT);
        relay.view(t1).unsubscribe(&late_watcher);
    }

    SECTION("idle-producer control wakes once on sampled clear") {
        TSOutput producer{scalar}, relay{TSEndpointSchema::peered(scalar)};
        REQUIRE(producer.view(t0).begin_mutation(t0).copy_value_from(Value{10}.view()));
        relay.view(t0).bind_forwarding_target_sampled(producer.view(t0));

        RecordingNotifiable watcher;
        relay.view(t0).subscribe(&watcher);
        REQUIRE(watcher.notified.empty());

        relay.view(t1).clear_forwarding_target_sampled();
        CHECK(watcher.notified == std::vector<DateTime>{t1});
        auto cleared = relay.view(t1);
        CHECK_FALSE(cleared.valid());
        CHECK_FALSE(cleared.modified());
        CHECK(cleared.last_modified_time() == MIN_DT);
        relay.view(t1).unsubscribe(&watcher);
    }
}

TEST_CASE("In-place producer invalidation leaves a forwarding relay unmodified with time never",
          "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    const auto  t0       = MIN_ST;
    const auto  t1       = t0 + MIN_TD;

    TSOutput producer{scalar}, relay{TSEndpointSchema::peered(scalar)};
    REQUIRE(producer.view(t0).begin_mutation(t0).copy_value_from(Value{10}.view()));
    relay.view(t0).bind_forwarding_target_sampled(producer.view(t0));

    RecordingNotifiable watcher;
    relay.view(t0).subscribe(&watcher);
    REQUIRE(watcher.notified.empty());

    // Invalidate the owned producer in place without changing the relay's route.
    REQUIRE(producer.view(t1).begin_mutation(t1).invalidate());
    CHECK(watcher.notified == std::vector<DateTime>{t1});
    auto relay_view = relay.view(t1);
    CHECK_FALSE(relay_view.valid());
    CHECK_FALSE(relay_view.modified());
    CHECK(relay_view.last_modified_time() == MIN_DT);
    CHECK_FALSE(relay_view.delta_value().has_value());

    const auto image = relay.view(t1).checkpoint_forwarding();
    CHECK(image.last_modified_time == MIN_DT);
    CHECK(image.sampled_binding);

    relay.view(t1).unsubscribe(&watcher);
}

TEST_CASE("Withdrawn keyed forwarding outputs suppress direct and aggregate C++ deltas while inputs keep removals",
          "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *scalar   = registry.ts(integer);
    const auto *dict     = registry.tsd(integer, scalar);
    const auto *bundle   = registry.tsb("WithdrawnKeyedBundle", {{"book", dict}, {"live", scalar}});
    const auto  bundle_endpoint = TSEndpointSchema::non_peered(
        bundle, {TSEndpointSchema::peered(dict), TSEndpointSchema::peered(scalar)});
    const auto  t0       = MIN_ST;
    const auto  t1       = t0 + MIN_TD;

    TSOutput book_prod{dict}, live_prod{scalar};
    Value    k1{1}, v10{10};
    {
        auto bp0 = book_prod.view(t0);
        bp0.as_dict().begin_mutation(t0).set(k1.view(), v10.view());
    }
    REQUIRE(live_prod.view(t0).begin_mutation(t0).copy_value_from(Value{100}.view()));

    TSOutput dict_relay{TSEndpointSchema::peered(dict)};
    dict_relay.view(t0).bind_forwarding_target_sampled(book_prod.view(t0));

    TSOutput assembled_out{bundle_endpoint};
    {
        auto ao0 = assembled_out.view(t0);
        auto ab0 = ao0.as_bundle();
        ab0.field("book").bind_forwarding_target_sampled(dict_relay.view(t0));
        ab0.field("live").bind_forwarding_target_sampled(live_prod.view(t0));
    }

    TSInput direct_input{TSInputBuilderFactory::checked_builder_for(*dict, TSEndpointSchema::peered(dict))};
    direct_input.view(nullptr, t0).bind_output_sampled(dict_relay.view(t0), t0);

    TSInput assembled_in{TSInputBuilderFactory::checked_builder_for(*bundle, bundle_endpoint)};
    {
        auto ai0 = assembled_in.view(nullptr, t0);
        auto ab0 = ai0.as_bundle();
        ab0.field("book").bind_output_sampled(dict_relay.view(t0), t0);
        ab0.field("live").bind_output_sampled(live_prod.view(t0), t0);
    }

    // Cycle t1: withdraw dict_relay and tick live_prod.
    dict_relay.view(t1).clear_forwarding_target_sampled();
    REQUIRE(live_prod.view(t1).begin_mutation(t1).copy_value_from(Value{200}.view()));

    // Direct withdrawn keyed output suppresses delta and removals (TS-7, TS-17).
    auto direct_out = dict_relay.view(t1);
    CHECK_FALSE(direct_out.valid());
    CHECK_FALSE(direct_out.modified());
    CHECK(direct_out.last_modified_time() == MIN_DT);
    CHECK_FALSE(direct_out.delta_value().has_value());
    const auto direct_out_dict = direct_out.as_dict();
    CHECK(std::ranges::empty(direct_out_dict.removed_keys()));
    CHECK_FALSE(direct_out_dict.key_set().modified());

    // Assembled forwarding output delta includes live=200 and omits withdrawn book.
    auto agg_out = assembled_out.view(t1);
    CHECK(agg_out.modified());
    const auto agg_out_delta = agg_out.delta_value().as_bundle();
    CHECK_FALSE(agg_out_delta.at(0).has_value());
    REQUIRE(agg_out_delta.at(1).has_value());
    CHECK(agg_out_delta.at(1).checked_as<int>() == 200);

    // Keyed TSInput followers retain TS-15 removals (both direct and assembled).
    auto direct_in = direct_input.view(nullptr, t1);
    CHECK_FALSE(direct_in.valid());
    CHECK(direct_in.modified());
    const auto direct_in_dict = direct_in.as_dict();
    CHECK(std::ranges::equal(direct_in_dict.removed_keys(), std::array{k1.view()}));

    auto agg_in = assembled_in.view(nullptr, t1);
    CHECK(agg_in.modified());
    auto agg_in_bundle = agg_in.as_bundle();
    auto agg_in_book_view = agg_in_bundle.field("book");
    CHECK(agg_in_book_view.modified());
    const auto agg_in_book = agg_in_book_view.as_dict();
    CHECK(std::ranges::equal(agg_in_book.removed_keys(), std::array{k1.view()}));
    CHECK(agg_in_bundle.field("live").value().checked_as<int>() == 200);
}

TEST_CASE("Projected keyed inputs through an output-role bundle keep withdrawal ticks and deltas while the output stays quiet",
          "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *scalar   = registry.ts(integer);
    const auto *dict     = registry.tsd(integer, scalar);
    const auto *set_ts   = registry.tss(integer);
    const auto *bundle   = registry.tsb("ProjectedKeyedBundle", {{"book", dict}, {"keys", set_ts}, {"live", scalar}});
    const auto  bundle_endpoint = TSEndpointSchema::non_peered(
        bundle, {TSEndpointSchema::peered(dict), TSEndpointSchema::peered(set_ts), TSEndpointSchema::peered(scalar)});
    const auto  t0       = MIN_ST;
    const auto  t1       = t0 + MIN_TD;

    auto verify = [&](bool clear_instead_of_unpublished) {
        TSOutput book_prod{dict}, unpublished_book{dict};
        TSOutput keys_prod{set_ts}, unpublished_keys{set_ts};
        TSOutput live_prod{scalar};
        Value    k1{1}, k2{2}, v10{10}, v20{20};
        {
            auto bp0 = book_prod.view(t0);
            auto bm0 = bp0.as_dict().begin_mutation(t0);
            bm0.set(k1.view(), v10.view());
            bm0.set(k2.view(), v20.view());
            auto kp0 = keys_prod.view(t0);
            auto km0 = kp0.as_set().begin_mutation(t0);
            REQUIRE(km0.add(k1.view()));
            REQUIRE(km0.add(k2.view()));
            REQUIRE(live_prod.view(t0).begin_mutation(t0).copy_value_from(Value{100}.view()));
        }

        TSOutput assembled_out{bundle_endpoint};
        {
            auto ao0 = assembled_out.view(t0);
            auto ab0 = ao0.as_bundle();
            ab0.field("book").bind_forwarding_target_sampled(book_prod.view(t0));
            ab0.field("keys").bind_forwarding_target_sampled(keys_prod.view(t0));
            ab0.field("live").bind_forwarding_target_sampled(live_prod.view(t0));
        }

        // Peered forwarding bundle relay (models a stable REF<TSB> output) and
        // a peered TSInput bound to it.
        TSOutput bundle_relay{TSEndpointSchema::peered(bundle)};
        bundle_relay.view(t0).bind_forwarding_target_sampled(assembled_out.view(t0));

        TSInput peered_in{TSInputBuilderFactory::checked_builder_for(*bundle, TSEndpointSchema::peered(bundle))};
        peered_in.view(nullptr, t0).bind_output_sampled(bundle_relay.view(t0), t0);

        // Cycle t1: withdraw both keyed fields while live stays idle (bundle remains live).
        {
            auto ao1 = assembled_out.view(t1);
            auto ab1 = ao1.as_bundle();
            if (clear_instead_of_unpublished) {
                ab1.field("book").clear_forwarding_target_sampled();
                ab1.field("keys").clear_forwarding_target_sampled();
            } else {
                ab1.field("book").bind_forwarding_target_sampled(unpublished_book.view(t1));
                ab1.field("keys").bind_forwarding_target_sampled(unpublished_keys.view(t1));
            }
        }

        // Output-role bundle and its keyed children stay quiet and omit removals (TS-7, TS-17).
        auto out_view = assembled_out.view(t1);
        auto out_bundle = out_view.as_bundle();
        auto out_book = out_bundle.field("book");
        CHECK_FALSE(out_book.valid());
        CHECK_FALSE(out_book.modified());
        CHECK(out_book.last_modified_time() == MIN_DT);
        CHECK_FALSE(out_book.delta_value().has_value());
        const auto out_book_dict = out_book.as_dict();
        CHECK(std::ranges::empty(out_book_dict.removed_keys()));
        CHECK_FALSE(out_book_dict.key_set().modified());

        auto out_keys = out_bundle.field("keys");
        CHECK_FALSE(out_keys.valid());
        CHECK_FALSE(out_keys.modified());
        CHECK(out_keys.last_modified_time() == MIN_DT);
        CHECK_FALSE(out_keys.delta_value().has_value());
        const auto out_keys_set = out_keys.as_set();
        CHECK(std::ranges::empty(out_keys_set.removed()));

        const auto out_delta = out_view.delta_value().as_bundle();
        CHECK_FALSE(out_delta.at(0).has_value());
        CHECK_FALSE(out_delta.at(1).has_value());
        CHECK_FALSE(out_delta.at(2).has_value());

        // Peered input projected through the output-role bundle keeps TS-15 ticks and removals.
        auto in_view = peered_in.view(nullptr, t1);
        CHECK(in_view.valid());
        CHECK(in_view.modified());
        auto in_bundle = in_view.as_bundle();
        std::vector<std::string_view> modified_fields;
        for (const auto name : in_bundle.modified_keys()) { modified_fields.push_back(name); }
        CHECK(modified_fields == std::vector<std::string_view>{"book", "keys"});

        auto in_book_view = in_bundle.field("book");
        CHECK_FALSE(in_book_view.valid());
        CHECK(in_book_view.modified());
        CHECK(in_book_view.last_modified_time() == MIN_DT);
        const auto in_book = in_book_view.as_dict();
        std::set<int> book_removed;
        for (const auto key : in_book.removed_keys()) { book_removed.insert(key.checked_as<int>()); }
        CHECK(book_removed == std::set<int>{1, 2});

        const Value direct_book_delta = capture_delta(in_book_view);
        const auto  direct_book_removed = direct_book_delta.view().as_bundle().at(0).as_set();
        std::set<int> direct_book_captured;
        for (const auto key : direct_book_removed.values()) {
            direct_book_captured.insert(key.checked_as<int>());
        }
        CHECK(direct_book_captured == std::set<int>{1, 2});

        auto in_keys_view = in_bundle.field("keys");
        CHECK_FALSE(in_keys_view.valid());
        CHECK(in_keys_view.modified());
        CHECK(in_keys_view.last_modified_time() == MIN_DT);
        const auto in_keys = in_keys_view.as_set();
        std::set<int> keys_removed;
        for (const auto key : in_keys.removed()) { keys_removed.insert(key.checked_as<int>()); }
        CHECK(keys_removed == std::set<int>{1, 2});

        const Value direct_keys_delta = capture_delta(in_keys_view);
        const auto  direct_keys_removed = direct_keys_delta.view().as_bundle().at(1).as_set();
        std::set<int> direct_keys_captured;
        for (const auto key : direct_keys_removed.values()) {
            direct_keys_captured.insert(key.checked_as<int>());
        }
        CHECK(direct_keys_captured == std::set<int>{1, 2});

        // Aggregate capture_delta on the peered bundle input preserves both keyed withdrawals.
        const Value agg_delta = capture_delta(in_view);
        const auto  agg_bundle = agg_delta.view().as_bundle();
        REQUIRE(agg_bundle.at(0).has_value());
        const auto agg_book_set = agg_bundle.at(0).as_bundle().at(0).as_set();
        std::set<int> agg_book_removed;
        for (const auto key : agg_book_set.values()) {
            agg_book_removed.insert(key.checked_as<int>());
        }
        CHECK(agg_book_removed == std::set<int>{1, 2});

        REQUIRE(agg_bundle.at(1).has_value());
        const auto agg_keys_set = agg_bundle.at(1).as_bundle().at(1).as_set();
        std::set<int> agg_keys_removed;
        for (const auto key : agg_keys_set.values()) {
            agg_keys_removed.insert(key.checked_as<int>());
        }
        CHECK(agg_keys_removed == std::set<int>{1, 2});
        CHECK_FALSE(agg_bundle.at(2).has_value());
    };

    SECTION("sampled clear") { verify(true); }
    SECTION("move to unpublished producer") { verify(false); }
}

TEST_CASE("Idle forwarding output over a sparse non-peered bundle checks stamp before validity",
          "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    constexpr std::size_t field_count = 16;

    std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
    std::vector<TSEndpointSchema> children;
    fields.reserve(field_count);
    children.reserve(field_count);
    for (std::size_t i = 0; i < field_count; ++i) {
        fields.emplace_back("f" + std::to_string(i), scalar);
        children.push_back(TSEndpointSchema::peered(scalar));
    }
    const auto *bundle = registry.tsb("SparseWideBundle", fields);
    const auto  endpoint = TSEndpointSchema::non_peered(bundle, std::move(children));
    const auto  t0 = MIN_ST;
    const auto  t1 = t0 + MIN_TD;
    const auto  t2 = t1 + MIN_TD;

    TSOutput last_prod{scalar};
    REQUIRE(last_prod.view(t0).begin_mutation(t0).copy_value_from(Value{42}.view()));

    TSOutput assembled{endpoint};
    {
        auto av0 = assembled.view(t0);
        auto ab0 = av0.as_bundle();
        ab0.at(field_count - 1).bind_forwarding_target_sampled(last_prod.view(t0));
    }

    TSOutput relay{TSEndpointSchema::peered(bundle)};
    relay.view(t0).bind_forwarding_target_sampled(assembled.view(t0));

    // Tick cycle: valid, modified, and exposes the final field delta.
    auto r0 = relay.view(t0);
    CHECK(r0.valid());
    CHECK(r0.modified());
    CHECK(r0.last_modified_time() == t0);
    CHECK(r0.delta_value().has_value());

    // Idle cycle: stamp mismatch rejects immediately without disturbing state.
    auto r1 = relay.view(t1);
    CHECK(r1.valid());
    CHECK_FALSE(r1.modified());
    CHECK(r1.last_modified_time() == t0);
    CHECK_FALSE(r1.delta_value().has_value());

    // In-place invalidation of the final field clears the forwarding output.
    REQUIRE(last_prod.view(t2).begin_mutation(t2).invalidate());
    auto r2 = relay.view(t2);
    CHECK_FALSE(r2.valid());
    CHECK_FALSE(r2.modified());
    CHECK(r2.last_modified_time() == MIN_DT);
    CHECK_FALSE(r2.delta_value().has_value());
}

TEST_CASE("Forwarded in-place window clear survives same-cycle round trip and same-target re-offer",
          "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *window   = registry.tsw(integer, 2, 1);
    const auto  t0       = MIN_ST;
    const auto  t1       = t0 + MIN_TD;
    const auto  t2       = t1 + MIN_TD;

    SECTION("genuine in-place clear on the designated window preserves its tick and clock") {
        TSOutput a{window};
        {
            auto av0 = a.view(t0);
            av0.as_window().begin_mutation(t0).push(Value{1}.view());
        }

        TSOutput relay{TSEndpointSchema::peered(window)};
        TSOutput downstream{TSEndpointSchema::peered(window)};
        relay.view(t0).bind_forwarding_target(a.view(t0));
        downstream.view(t0).bind_forwarding_target(relay.view(t0));

        REQUIRE(a.view(t1).begin_mutation(t1).invalidate());

        auto r1 = relay.view(t1);
        CHECK_FALSE(r1.valid());
        CHECK(r1.modified());
        CHECK(r1.last_modified_time() == t1);
        CHECK(r1.checkpoint_forwarding().last_modified_time == t1);

        auto d1 = downstream.view(t1);
        CHECK_FALSE(d1.valid());
        CHECK(d1.modified());
        CHECK(d1.last_modified_time() == t1);
        CHECK(d1.checkpoint_forwarding().last_modified_time == t1);

        // Next idle cycle is quiet.
        CHECK_FALSE(relay.view(t2).modified());
        CHECK_FALSE(downstream.view(t2).modified());
    }

    SECTION("same-cycle sampled round trip preserves a genuine in-place window clear") {
        TSOutput a{window}, b{window};
        {
            auto av0 = a.view(t0);
            av0.as_window().begin_mutation(t0).push(Value{1}.view());
            auto bv0 = b.view(t0);
            bv0.as_window().begin_mutation(t0).push(Value{2}.view());
        }

        TSOutput relay{TSEndpointSchema::peered(window)};
        TSOutput downstream{TSEndpointSchema::peered(window)};
        relay.view(t0).bind_forwarding_target(a.view(t0));
        downstream.view(t0).bind_forwarding_target(relay.view(t0));

        REQUIRE(a.view(t1).begin_mutation(t1).invalidate());
        relay.view(t1).bind_forwarding_target_sampled(b.view(t1));
        relay.view(t1).bind_forwarding_target_sampled(a.view(t1));

        auto r1 = relay.view(t1);
        CHECK_FALSE(r1.valid());
        CHECK(r1.modified());
        CHECK(r1.last_modified_time() == t1);
        CHECK(r1.checkpoint_forwarding().last_modified_time == t1);

        auto d1 = downstream.view(t1);
        CHECK_FALSE(d1.valid());
        CHECK(d1.modified());
        CHECK(d1.last_modified_time() == t1);
        CHECK(d1.checkpoint_forwarding().last_modified_time == t1);

        CHECK_FALSE(relay.view(t2).modified());
        CHECK_FALSE(downstream.view(t2).modified());
    }

    SECTION("plain same-target re-offer preserves a genuine in-place window clear") {
        TSOutput a{window};
        {
            auto av0 = a.view(t0);
            av0.as_window().begin_mutation(t0).push(Value{1}.view());
        }

        TSOutput relay{TSEndpointSchema::peered(window)};
        TSOutput downstream{TSEndpointSchema::peered(window)};
        relay.view(t0).bind_forwarding_target(a.view(t0));
        downstream.view(t0).bind_forwarding_target(relay.view(t0));

        REQUIRE(a.view(t1).begin_mutation(t1).invalidate());
        relay.view(t1).bind_forwarding_target(a.view());

        auto r1 = relay.view(t1);
        CHECK_FALSE(r1.valid());
        CHECK(r1.modified());
        CHECK(r1.last_modified_time() == t1);
        CHECK(r1.checkpoint_forwarding().last_modified_time == t1);

        auto d1 = downstream.view(t1);
        CHECK_FALSE(d1.valid());
        CHECK(d1.modified());
        CHECK(d1.last_modified_time() == t1);
        CHECK(d1.checkpoint_forwarding().last_modified_time == t1);

        CHECK_FALSE(relay.view(t2).modified());
        CHECK_FALSE(downstream.view(t2).modified());
    }
}

TEST_CASE("Activating and deactivating growing-list siblings updates waiting counts incrementally",
          "[forwarding-withdrawal]") {
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(registry.register_scalar<int>("int32"));
    const auto *list     = registry.tsl(scalar);
    const auto  t0       = MIN_ST;
    const auto  t1       = t0 + MIN_TD;
    constexpr std::size_t count = 32;

    TSOutput wide{list}, narrow{list};
    {
        auto wv = wide.view(t0);
        wv.as_list().resize(count);
        auto wl = wv.as_list();
        for (std::size_t i = 0; i < count; ++i)
        {
            REQUIRE(wl[i].begin_mutation(t0).copy_value_from(Value{static_cast<int>(i)}.view()));
        }
        auto nv = narrow.view(t0);
        nv.as_list().resize(1);
        auto nl = nv.as_list();
        REQUIRE(nl[0].begin_mutation(t0).copy_value_from(Value{99}.view()));
    }

    RecordingNotifiable recorder;
    MemoryUtils::ErasedOwner<> link_storage{detail::target_link_storage_plan_for(TSTypeKind::TSL)};
    auto *link = detail::target_link_storage_access_for(TSTypeKind::TSL).get_mutable(link_storage.data());
    REQUIRE(link != nullptr);
    link->bind_sampled(*list, wide.view(t0), t0);

    // Activate and deactivate all in-range positions: awaiting counts remain zero.
    for (std::size_t i = 0; i < count; ++i)
    {
        auto &child = link->child_node(nullptr, i);
        link->make_active(&child, wide.data_view().indexed_child_at(i),
                          detail::TSInputObservationKind::Value, &recorder);
        CHECK_FALSE(child.awaiting_leaf);
        CHECK_FALSE(link->state()->active_root()->awaiting_position);
        CHECK(link->state()->active_root()->awaiting_child_count == 0);
    }
    for (std::size_t i = 0; i < count; ++i)
    {
        auto &child = link->child_node(nullptr, i);
        link->make_passive(&child);
        CHECK_FALSE(link->state()->active_root()->awaiting_position);
        CHECK(link->state()->active_root()->awaiting_child_count == 0);
    }

    // Bind narrow (size 1) and activate out-of-range positions 1..count-1.
    link->bind_sampled(*list, narrow.view(t1), t1);
    for (std::size_t i = 1; i < count; ++i)
    {
        auto &child = link->child_node(nullptr, i);
        link->make_active(&child, TSDataView{}, detail::TSInputObservationKind::Value, &recorder);
        CHECK(child.awaiting_leaf);
        CHECK(child.awaiting_position);
        CHECK(link->state()->active_root()->awaiting_position);
        CHECK(link->state()->active_root()->awaiting_child_count == i);
    }

    // Deactivate out-of-range positions one by one: awaiting_child_count decrements
    // cleanly and clears awaiting_position/awaiting_extent on the final child.
    for (std::size_t i = count - 1; i >= 1; --i)
    {
        auto &child = link->child_node(nullptr, i);
        link->make_passive(&child);
        CHECK_FALSE(child.awaiting_leaf);
        CHECK_FALSE(child.awaiting_position);
        CHECK(link->state()->active_root()->awaiting_child_count == i - 1);
        CHECK(link->state()->active_root()->awaiting_position == (i > 1));
    }
    CHECK(link->state()->active_root()->awaiting_extent ==
          detail::TSInputTargetActiveNode::no_awaiting_extent);
}

TEST_CASE("TSInput shape casts return endpoint views for slot collections")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tss      = registry.tss(int_meta);
    const auto *tsd      = registry.tsd(int_meta, ts_int);
    const auto *root     = registry.tsb("TSInputSlotRoot", {{"set", tss}, {"dict", tsd}});

    const auto input_schema = TSEndpointSchema::non_peered(
        root,
        {
            TSEndpointSchema::peered(tss),
            TSEndpointSchema::peered(tsd),
        });

    TSOutput set_output{*tss};
    TSOutput dict_output{*tsd};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    Value      one{1};
    Value      two{2};
    Value      key{7};
    Value      value{42};
    Value      replacement{84};

    {
        auto set_view = set_output.view(t1);
        auto set = set_view.as_set();
        auto mutation = set.begin_mutation(t1);
        REQUIRE(mutation.add(one.view()));
    }
    {
        auto dict_view = dict_output.view(t1);
        auto dict = dict_view.as_dict();
        auto mutation = dict.begin_mutation(t1);
        auto child = mutation.at(key.view());
        auto child_mutation = child.begin_mutation(t1);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto root_view = input.view(nullptr, t1);
    auto bundle = root_view.as_bundle();
    auto set_field = bundle.field("set");
    auto dict_field = bundle.field("dict");
    auto set_input = set_field.as_set();
    auto dict_input = dict_field.as_dict();

    set_input.bind_output(set_output.view(t1));
    dict_input.bind_output(dict_output.view(t1));

    REQUIRE(set_input.valid());
    REQUIRE(set_input.contains(one.view()));
    REQUIRE(dict_input.valid());
    REQUIRE(dict_input.contains(key.view()));
    REQUIRE(range_size(dict_input.values()) == 1);
    auto dict_child = dict_input.at(key.view());
    REQUIRE(dict_child.valid());
    REQUIRE(dict_child.value().checked_as<std::int32_t>() == 42);

    RecordingNotifiable recorder;
    auto active_root_view = input.view(&recorder, t2);
    auto active_bundle = active_root_view.as_bundle();
    auto active_set_field = active_bundle.field("set");
    auto active_dict_field = active_bundle.field("dict");
    auto active_set = active_set_field.as_set();
    auto active_dict = active_dict_field.as_dict();
    auto active_dict_child = active_dict.at(key.view());
    active_set.make_active();
    active_dict_child.make_active();
    REQUIRE(active_set.active());
    REQUIRE(active_dict_child.active());
    REQUIRE(recorder.notified.empty());

    {
        auto set_view = set_output.view(t2);
        auto set = set_view.as_set();
        auto mutation = set.begin_mutation(t2);
        REQUIRE(mutation.add(two.view()));
    }
    {
        auto dict_view = dict_output.view(t2);
        auto dict = dict_view.as_dict();
        auto child = dict.at(key.view());
        auto mutation = child.begin_mutation(t2);
        REQUIRE(mutation.copy_value_from(replacement.view()));
    }

    REQUIRE(recorder.notified == std::vector<DateTime>{t2, t2});

    active_set.make_passive();
    active_dict_child.make_passive();
}

TEST_CASE("TSInput endpoint operations own structural projections")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    auto       &factory = TSDataPlanFactory::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *tss = registry.tss(int_meta);
    const auto *tsd = registry.tsd(int_meta, ts_int);

    TSData set_data{factory.data_type_for(tss)};
    auto set_source = set_data.view();
    auto set_structural = detail::structural_observation_for(set_source);
    REQUIRE(set_structural.data() == set_source.data());
    REQUIRE(set_structural.schema() == tss);

    TSData dict_data{factory.data_type_for(tsd)};
    auto dict_source = dict_data.view();
    auto expected_key_set = dict_source.as_dict().key_set().base();
    auto dict_structural = detail::structural_observation_for(dict_source);
    REQUIRE(dict_structural.data() == expected_key_set.data());
    REQUIRE(dict_structural.schema() == expected_key_set.schema());
    REQUIRE(dict_structural.schema()->kind == TSTypeKind::TSS);

    TSData scalar_data{factory.data_type_for(ts_int)};
    REQUIRE_THROWS_AS(detail::structural_observation_for(scalar_data.view()),
                      std::invalid_argument);
    REQUIRE_THROWS_AS(detail::structural_observation_for(TSDataView{}),
                      std::logic_error);
}

TEST_CASE("TSInput structural activation survives an unbound target link")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *tss = registry.tss(int_meta);
    const auto *tsd = registry.tsd(int_meta, ts_int);
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    TSInput set_input{TSInputBuilderFactory::checked_builder_for(
        *tss, TSEndpointSchema::peered(tss))};
    TSInput dict_input{TSInputBuilderFactory::checked_builder_for(
        *tsd, TSEndpointSchema::peered(tsd))};
    TSInput scalar_input{TSInputBuilderFactory::checked_builder_for(
        *ts_int, TSEndpointSchema::peered(ts_int))};
    TSOutput set_output{*tss};
    TSOutput dict_output{*tsd};
    RecordingNotifiable set_notifications;
    RecordingNotifiable dict_notifications;
    RecordingNotifiable scalar_notifications;

    auto active_set = set_input.view(&set_notifications, t1);
    auto active_dict = dict_input.view(&dict_notifications, t1);
    active_set.make_structural_active();
    active_dict.make_structural_active();
    REQUIRE(active_set.active());
    REQUIRE(active_dict.active());

    auto unsupported = scalar_input.view(&scalar_notifications, t1);
    REQUIRE_THROWS_AS(unsupported.make_structural_active(), std::invalid_argument);

    auto set_binding = set_input.view(nullptr, t1);
    auto dict_binding = dict_input.view(nullptr, t1);
    set_binding.bind_output(set_output.view(t1));
    dict_binding.bind_output(dict_output.view(t1));
    // TSS structural observation uses the root storage itself. It must retain
    // a dedicated scheduling subscription rather than taking the value-root
    // coalescing path.
    REQUIRE(set_output.data_view().observer_count() == 2);
    REQUIRE(dict_output.data_view().observer_count() == 0);

    Value key{std::int32_t{7}};
    Value value{std::int32_t{42}};
    {
        auto data = set_output.data_view();
        auto mutation = data.as_set().begin_mutation(t2);
        REQUIRE(mutation.add(key.view()));
    }
    {
        auto data = dict_output.data_view();
        auto mutation = data.as_dict().begin_mutation(t2);
        auto child = mutation.at(key.view());
        auto child_mutation = child.begin_mutation(t2);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    REQUIRE(set_notifications.notified == std::vector<DateTime>{t2});
    REQUIRE(dict_notifications.notified == std::vector<DateTime>{t2});

    active_set.make_passive();
    active_dict.make_passive();
}

TEST_CASE("TSInput structural readers do not subscribe to unrelated dictionary values", "[input][sparse]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<Int>("int"));
    const auto *dict = registry.tsd(registry.register_scalar<Int>("int"), scalar);
    TSOutput output{*dict};
    RecordingNotifiable notifier;
    std::vector<TSInput> inputs;
    for (int i = 0; i < 128; ++i)
    {
        inputs.emplace_back(TSInputBuilderFactory::checked_builder_for(*dict, TSEndpointSchema::peered(dict)));
        auto input = inputs.back().view(&notifier, MIN_ST);
        input.bind_output(output.view(MIN_ST));
        input.make_structural_active();
    }
    // This is the notification complexity contract, independent of timing:
    // adding structural readers adds no observers to the value-tick surface.
    CHECK(output.data_view().observer_count() == 0);
    const auto update = [&](DateTime time, Int value) {
        auto output_view = output.view(time);
        auto mutation = output_view.as_dict().begin_mutation(time);
        auto child = mutation.at(Value{Int{1}}.view());
        auto child_mutation = child.begin_mutation(time);
        CHECK(child_mutation.copy_value_from(Value{value}.view()));
    };
    update(MIN_ST, 10);
    CHECK(notifier.notified.size() == inputs.size());
    notifier.notified.clear();
    update(MIN_ST + MIN_TD, 11);
    CHECK(notifier.notified.empty());
    for (auto &input : inputs)
    {
        auto view = input.view(&notifier, MIN_ST + MIN_TD);
        CHECK(view.modified());
        CHECK(view.last_modified_time() == MIN_ST + MIN_TD);
        const auto value = view.as_dict().at(Value{Int{1}}.view()).value();
        CHECK(value.as<Int>() == 11);
    }
    inputs.front().view(&notifier, MIN_ST + MIN_TD).make_active();
    CHECK(output.data_view().observer_count() == 1);
    update(MIN_ST + 2 * MIN_TD, 12);
    CHECK(notifier.notified == std::vector<DateTime>{MIN_ST + 2 * MIN_TD});
    inputs.front().view(&notifier, MIN_ST + 2 * MIN_TD).make_structural_active();
    CHECK(output.data_view().observer_count() == 0);

    // Membership observation must also preserve the source lifetime contract.
    {
        TSOutput transient{*dict};
        inputs.front().view(&notifier, MIN_ST + 3 * MIN_TD).bind_output(transient.view(MIN_ST + 3 * MIN_TD));
        CHECK(inputs.front().view(&notifier, MIN_ST + 3 * MIN_TD).bound());
    }
    CHECK_FALSE(inputs.front().view(&notifier, MIN_ST + 3 * MIN_TD).bound());
}

TEST_CASE("TSInput structural children preserve assembled parent modification", "[input][sparse]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *dict = registry.tsd(integer, registry.ts(integer));
    const auto *bundle = registry.tsb("StructuralReaderParent", {{"dict", dict}});
    TSInput input{TSInputBuilderFactory::checked_builder_for(*bundle,
        TSEndpointSchema::non_peered(bundle, {TSEndpointSchema::peered(dict)}))};
    TSOutput output{*dict};
    RecordingNotifiable notifier;
    auto child = input.view(&notifier, MIN_ST).indexed_child_at(0);
    child.bind_output(output.view(MIN_ST));
    child.make_structural_active();
    CHECK(output.data_view().observer_count() == 1);
    for (int cycle = 0; cycle < 2; ++cycle)
    {
        const auto time = MIN_ST + cycle * MIN_TD;
        auto out = output.view(time);
        auto mutation = out.as_dict().begin_mutation(time);
        auto value = mutation.at(Value{Int{1}}.view());
        auto value_mutation = value.begin_mutation(time);
        REQUIRE(value_mutation.copy_value_from(Value{Int{10 + cycle}}.view()));
        CHECK(input.view(&notifier, time).modified());
        CHECK(input.view(&notifier, time).last_modified_time() == time);
    }
    CHECK(notifier.notified == std::vector<DateTime>{MIN_ST});
}

TEST_CASE("TSInput activity checkpoints preserve packed static paths and quiet structural subscriptions", "[checkpoint][input]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *scalar = registry.ts(integer);
    const auto *dict = registry.tsd(integer, scalar);
    const auto *packed = registry.tsb("CheckpointActivityPacked", {{"scalar", scalar}, {"dict", dict}});
    const auto *root = registry.tsb("CheckpointActivityRoot", {{"args", packed}});
    TSInput input{TSInputBuilderFactory::checked_builder_for(*root,
        TSEndpointSchema::non_peered(root, {TSEndpointSchema::non_peered(packed,
            {TSEndpointSchema::peered(scalar), TSEndpointSchema::peered(dict)})}))};
    TSOutput scalar_output{*scalar};
    TSOutput dict_output{*dict};
    RecordingNotifiable notifier;
    auto view = input.view(&notifier, MIN_ST);
    auto args = view.indexed_child_at(0);
    auto a = args.indexed_child_at(0);
    auto b = args.indexed_child_at(1);
    a.bind_output(scalar_output.view(MIN_ST));
    b.bind_output(dict_output.view(MIN_ST));
    args.make_active();
    a.make_active();
    b.make_structural_active();
    auto image = view.checkpoint_activity();
    CHECK(image == std::vector<TSInputActivityEntry>{{{0}, TSInputActivityMode::Value},
        {{0, 0}, TSInputActivityMode::Value}, {{0, 1}, TSInputActivityMode::Structural}});
    args.make_passive();
    image = view.checkpoint_activity();

    view.make_active();
    a.make_passive();
    b.make_active();
    REQUIRE_FALSE(view.restore_checkpoint_activity(image));
    CHECK_FALSE(view.active());
    CHECK_FALSE(args.active());
    CHECK(a.active());
    CHECK(b.active());
    CHECK(notifier.notified.empty());
    CHECK(view.checkpoint_activity() == image);

    const Value key{std::int32_t{1}};
    const Value other_key{std::int32_t{2}};
    const Value value{std::int32_t{10}};
    auto update = [&](const Value &k, DateTime time) {
        auto output_view = dict_output.view(time);
        auto dictionary = output_view.as_dict();
        auto mutation = dictionary.begin_mutation(time);
        auto child = mutation.at(k.view());
        auto value_mutation = child.begin_mutation(time);
        REQUIRE(value_mutation.copy_value_from(value.view()));
    };
    update(key, MIN_ST);
    REQUIRE(notifier.notified == std::vector<DateTime>{MIN_ST});
    notifier.notified.clear();
    update(key, MIN_ST + MIN_TD);
    CHECK(notifier.notified.empty());
    auto next = input.view(&notifier, MIN_ST + MIN_TD);
    // A new value on a passive/value-excluded observation cannot preserve a
    // bootstrap schedule when restoring a structural-only subscription.
    CHECK_FALSE(next.restore_checkpoint_activity(image));
    CHECK(notifier.notified.empty());
    update(other_key, MIN_ST + 2 * MIN_TD);
    CHECK(notifier.notified == std::vector<DateTime>{MIN_ST + 2 * MIN_TD});
}

TEST_CASE("TSInput activity checkpoint validation is complete before replacing subscriptions", "[checkpoint][input]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *root = registry.tsb("CheckpointActivityValidation", {{"ts", scalar}});
    TSInput input{TSInputBuilderFactory::checked_builder_for(*root,
        TSEndpointSchema::non_peered(root, {TSEndpointSchema::peered(scalar)}))};
    TSOutput output{*scalar};
    RecordingNotifiable notifier;
    auto view = input.view(&notifier, MIN_ST);
    auto child = view.indexed_child_at(0);
    child.bind_output(output.view(MIN_ST));
    child.make_active();
    const auto original = view.checkpoint_activity();
    const std::vector<std::vector<TSInputActivityEntry>> invalid{
        {{{0}, TSInputActivityMode::Value}, {{0}, TSInputActivityMode::Value}},
        {{{1}, TSInputActivityMode::Value}},
        {{{0, 0}, TSInputActivityMode::Value}},
        {{{0}, static_cast<TSInputActivityMode>(0)}},
        {{{0}, TSInputActivityMode::Structural}},
    };
    for (const auto &image : invalid)
    {
        CHECK_THROWS_AS(view.restore_checkpoint_activity(image), std::invalid_argument);
        CHECK(view.checkpoint_activity() == original);
    }
    set_output(output, 1, MIN_ST);
    notifier.notified.clear();
    CHECK_FALSE(view.restore_checkpoint_activity({}));
    CHECK(view.checkpoint_activity().empty());
    CHECK(notifier.notified.empty());
}

TEST_CASE("TSInput activity checkpoints refuse active descendants inside peered targets", "[checkpoint][input]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *bundle = registry.tsb("CheckpointActivityTarget", {{"ts", scalar}});
    TSInput input{TSInputBuilderFactory::checked_builder_for(*bundle, TSEndpointSchema::peered(bundle))};
    TSOutput output{*bundle};
    RecordingNotifiable notifier;
    auto view = input.view(&notifier, MIN_ST);
    view.bind_output(output.view(MIN_ST));
    auto child = view.indexed_child_at(0);
    child.make_active();
    CHECK_THROWS_WITH(view.checkpoint_activity(), Catch::Matchers::ContainsSubstring("nested target activity"));
    CHECK_FALSE(view.restore_checkpoint_activity({}));
    CHECK_FALSE(child.active());
    CHECK(view.checkpoint_activity().empty());
    CHECK(notifier.notified.empty());
}

TEST_CASE("TSInput activity checkpoints distinguish owned structural observations", "[checkpoint][input]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *set = registry.tss(registry.register_scalar<std::int32_t>("int32"));
    TSInput input{TSInputBuilderFactory::checked_builder_for(*set, TSEndpointSchema::local(set))};
    RecordingNotifiable notifier;
    auto view = input.view(&notifier, MIN_ST);
    view.make_structural_active();
    const auto image = view.checkpoint_activity();
    REQUIRE(image == std::vector<TSInputActivityEntry>{{{}, TSInputActivityMode::Structural}});
    view.make_active();
    CHECK(view.checkpoint_activity() == std::vector<TSInputActivityEntry>{{{}, TSInputActivityMode::Value}});
    CHECK_FALSE(view.restore_checkpoint_activity(image));
    CHECK(view.checkpoint_activity() == image);
    CHECK(notifier.notified.empty());
}

TEST_CASE("TSInput endpoint operations preserve published structural state semantics")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    auto       &factory = TSDataPlanFactory::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *tss = registry.tss(int_meta);
    const auto *tsd = registry.tsd(int_meta, ts_int);
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    const auto t4 = t3 + TimeDelta{1};
    const auto t5 = t4 + TimeDelta{1};
    Value key{std::int32_t{7}};
    Value other_key{std::int32_t{8}};
    Value value{std::int32_t{42}};

    TSData set_data{factory.data_type_for(tss)};
    auto set_source = set_data.view();
    auto set = set_source.as_set();
    REQUIRE_FALSE(detail::has_published_structural_state(set_source, t1));
    {
        auto empty = stdlib::make_set<std::int32_t>({});
        auto mutation = set.begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(empty.view()));
    }
    REQUIRE_FALSE(detail::has_published_structural_state(set_source, t1));
    REQUIRE(detail::has_published_structural_state(set_source, t2));
    {
        auto mutation = set.begin_mutation(t2);
        REQUIRE(mutation.add(key.view()));
    }
    REQUIRE_FALSE(detail::has_published_structural_state(set_source, t2));
    {
        auto mutation = set.begin_mutation(t3);
        REQUIRE(mutation.remove(key.view()));
    }
    REQUIRE(detail::has_published_structural_state(set_source, t3));

    TSData empty_dict_data{factory.data_type_for(tsd)};
    auto empty_dict_source = empty_dict_data.view();
    {
        auto empty = stdlib::make_map<std::int32_t, std::int32_t>({});
        auto mutation = empty_dict_source.as_dict().begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(empty.view()));
    }
    REQUIRE_FALSE(detail::has_published_structural_state(empty_dict_source, t1));
    REQUIRE(detail::has_published_structural_state(empty_dict_source, t2));

    TSData dict_data{factory.data_type_for(tsd)};
    auto dict_source = dict_data.view();
    auto dict = dict_source.as_dict();
    {
        auto mutation = dict.begin_mutation(t1);
        static_cast<void>(mutation.at(key.view()));
    }
    REQUIRE_FALSE(detail::has_published_structural_state(dict_source, t1));
    REQUIRE(detail::has_published_structural_state(dict_source, t2));
    {
        auto mutation = dict.begin_mutation(t2);
        static_cast<void>(mutation.at(other_key.view()));
    }
    REQUIRE_FALSE(detail::has_published_structural_state(dict_source, t2));
    {
        auto mutation = dict.begin_mutation(t3);
        auto child = mutation.at(key.view());
        auto child_mutation = child.begin_mutation(t3);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }
    REQUIRE_FALSE(detail::has_published_structural_state(dict_source, t3));
    REQUIRE(detail::has_published_structural_state(dict_source, t4));
    {
        auto child = dict.at(key.view());
        auto mutation = child.begin_mutation(t4);
        REQUIRE(mutation.invalidate());
    }
    REQUIRE_FALSE(detail::has_published_structural_state(dict_source, t4));
    {
        auto mutation = dict.begin_mutation(t5);
        REQUIRE(mutation.erase(key.view()));
    }
    REQUIRE(detail::has_published_structural_state(dict_source, t5));

    TSData scalar_data{factory.data_type_for(ts_int)};
    REQUIRE_THROWS_AS(
        detail::has_published_structural_state(scalar_data.view(), t1),
        std::invalid_argument);
    REQUIRE_FALSE(detail::has_published_structural_state(TSDataView{}, t1));
}

TEST_CASE("TSD input structural ranges do not repeat a prior removal on a forwarding retick")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);

    TSOutput first{*dict_schema};
    TSOutput second{*dict_schema};
    TSOutput forwarding{TSEndpointSchema::peered(dict_schema)};
    TSInput input{TSInputBuilderFactory::checked_builder_for(
        *dict_schema, TSEndpointSchema::peered(dict_schema))};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    Value removed_key{std::int32_t{1}};
    Value surviving_key{std::int32_t{2}};
    Value initial{std::int32_t{10}};

    for (TSOutput *source : {&first, &second})
    {
        auto output_view = source->view(t1);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(t1);
        mutation.set(removed_key.view(), initial.view());
        mutation.set(surviving_key.view(), initial.view());
    }
    for (TSOutput *source : {&first, &second})
    {
        auto output_view = source->view(t2);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(removed_key.view()));
    }

    forwarding.view(t1).bind_forwarding_target(first.view(t1));
    input.view(nullptr, t1).bind_output(forwarding.view(t1));
    forwarding.view(t3).bind_forwarding_target(second.view(t3));

    auto input_view = input.view(nullptr, t3);
    auto current = input_view.as_dict();
    REQUIRE(current.modified());
    REQUIRE(current.structure_modified());
    auto added_keys = current.added_keys();
    auto added_values = current.added_values();
    auto added_items = current.added_items();
    auto removed_keys = current.removed_keys();
    auto removed_values = current.removed_values();
    auto removed_items = current.removed_items();
    CHECK(added_keys.begin() == added_keys.end());
    CHECK(added_values.begin() == added_values.end());
    CHECK(added_items.begin() == added_items.end());
    CHECK(removed_keys.begin() == removed_keys.end());
    CHECK(removed_values.begin() == removed_values.end());
    CHECK(removed_items.begin() == removed_items.end());
}

TEST_CASE("TSD input re-point does not re-add a key the old source removed in the same cycle")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);

    TSOutput first{*dict_schema};
    TSOutput second{*dict_schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(
        *dict_schema, TSEndpointSchema::peered(dict_schema))};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    Value dropped_key{std::int32_t{1}};
    Value shared_key{std::int32_t{2}};
    Value new_key{std::int32_t{3}};
    Value initial{std::int32_t{10}};

    {
        auto output_view = first.view(t1);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(t1);
        mutation.set(dropped_key.view(), initial.view());
        mutation.set(shared_key.view(), initial.view());
    }
    {
        auto output_view = second.view(t1);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(t1);
        mutation.set(dropped_key.view(), initial.view());
        mutation.set(shared_key.view(), initial.view());
        mutation.set(new_key.view(), initial.view());
    }

    input.view(nullptr, t1).bind_output(first.view(t1));

    // The old source drops a key in the very cycle the input is re-pointed at
    // a source that still holds it. The consumer has already seen that key, so
    // it is neither added nor removed; only the genuinely new key is added.
    // The old source no longer lists the key as live, so this is answered from
    // its pending-erase slot.
    {
        auto output_view = first.view(t2);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(dropped_key.view()));
    }
    input.view(nullptr, t2).bind_output_sampled(second.view(t2), t2);

    auto input_view = input.view(nullptr, t2);
    auto current = input_view.as_dict();
    REQUIRE(current.modified());
    std::vector<std::int32_t> added;
    for (auto &&key : current.added_keys()) { added.push_back(key.checked_as<std::int32_t>()); }
    std::vector<std::int32_t> removed;
    for (auto &&key : current.removed_keys()) { removed.push_back(key.checked_as<std::int32_t>()); }
    CHECK(added == std::vector<std::int32_t>{3});
    CHECK(removed.empty());
}

TEST_CASE("TSD input re-point cost is linear in the keys the old source removed", "[.][target-link-scaling]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    Value initial{std::int32_t{10}};

    std::printf("%10s %14s %14s\n", "keys", "repoint_ms", "us_per_key");
    for (const std::int32_t count : {2'000, 4'000, 8'000, 16'000, 32'000})
    {
        TSOutput first{*dict_schema};
        TSOutput second{*dict_schema};
        TSInput input{TSInputBuilderFactory::checked_builder_for(
            *dict_schema, TSEndpointSchema::peered(dict_schema))};

        for (TSOutput *source : {&first, &second})
        {
            auto output_view = source->view(t1);
            auto dict = output_view.as_dict();
            auto mutation = dict.begin_mutation(t1);
            for (std::int32_t key = 0; key < count; ++key)
            {
                Value key_value{key};
                mutation.set(key_value.view(), initial.view());
            }
        }
        input.view(nullptr, t1).bind_output(first.view(t1));

        // Every key leaves the old source in the cycle of the re-point, so
        // each key of the new source is looked up among the removed ones.
        {
            auto output_view = first.view(t2);
            auto dict = output_view.as_dict();
            auto mutation = dict.begin_mutation(t2);
            for (std::int32_t key = 0; key < count; ++key)
            {
                Value key_value{key};
                REQUIRE(mutation.erase(key_value.view()));
            }
        }
        input.view(nullptr, t2).bind_output_sampled(second.view(t2), t2);

        const auto started = std::chrono::steady_clock::now();
        auto input_view = input.view(nullptr, t2);
        auto current = input_view.as_dict();
        std::size_t added = 0;
        for (auto &&key : current.added_keys())
        {
            static_cast<void>(key);
            ++added;
        }
        const auto elapsed = std::chrono::duration<double, std::milli>(
            std::chrono::steady_clock::now() - started).count();
        REQUIRE(added == 0);
        std::printf("%10d %14.3f %14.4f\n", count, elapsed, elapsed * 1000.0 / count);
    }
}

TEST_CASE("dynamic TSL input reports the truncated indices and their retained values")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<std::int32_t>("int32");
    const auto *schema   = registry.tsl(registry.ts(integer));

    TSOutput output{schema};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(
        *schema, TSEndpointSchema::peered(schema))};

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto output_view = output.view(t1);
        auto list = output_view.as_list();
        for (std::int32_t index = 0; index < 3; ++index)
        {
            Value value{index + 1};
            auto  child = list.at(static_cast<std::size_t>(index));
            auto  mutation = child.begin_mutation(t1);
            REQUIRE(mutation.copy_value_from(value.view()));
        }
    }
    input.view(nullptr, t1).bind_output(output.view(t1));

    {
        auto input_view = input.view(nullptr, t1);
        auto view = input_view.as_list();
        REQUIRE(view.size() == 3);
        REQUIRE(view.size_modified() == 3);
        REQUIRE(std::vector<std::size_t>(view.added_indices().begin(), view.added_indices().end()) ==
                std::vector<std::size_t>{0, 1, 2});
        REQUIRE(view.removed_indices().begin() == view.removed_indices().end());
    }

    // RFC 0031: truncation retains the removed children for the cycle, so the
    // input can still read their last values.
    {
        auto output_view = output.view(t2);
        output_view.as_list().resize(1);
    }

    auto input_view = input.view(nullptr, t2);
    auto view = input_view.as_list();
    REQUIRE(view.size() == 1);
    REQUIRE(view.size_modified() == 1);
    REQUIRE(view.added_indices().begin() == view.added_indices().end());
    REQUIRE(std::vector<std::size_t>(view.removed_indices().begin(), view.removed_indices().end()) ==
            std::vector<std::size_t>{1, 2});

    std::vector<std::pair<std::size_t, std::int32_t>> removed;
    for (auto &&[index, child] : view.removed_items())
    {
        REQUIRE(child.valid());
        removed.emplace_back(index, child.value().checked_as<std::int32_t>());
    }
    auto quiet = input.view(nullptr, t2 + MIN_TD);
    REQUIRE_FALSE(quiet.as_list().size_modified().has_value());
    REQUIRE(removed == std::vector<std::pair<std::size_t, std::int32_t>>{{1, 2}, {2, 3}});
}

TEST_CASE("TSW input removed value is limited to the current evaluation cycle")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *window_schema = registry.tsw(integer, 1, 1);
    TSOutput output{window_schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(
        *window_schema, TSEndpointSchema::peered(window_schema))};

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    auto binding_view = input.view(nullptr, t1);
    binding_view.bind_output(output.view(t1));

    Value one{std::int32_t{1}};
    Value two{std::int32_t{2}};
    {
        auto output_view = output.data_view();
        auto window = output_view.as_window();
        auto mutation = window.begin_mutation(t1);
        mutation.push(one.view());
    }
    auto first_input = input.view(nullptr, t1);
    auto first_window = first_input.as_window();
    REQUIRE_FALSE(first_window.has_removed_value());
    {
        auto output_view = output.data_view();
        auto window = output_view.as_window();
        auto mutation = window.begin_mutation(t2);
        mutation.push(two.view());
    }

    auto current_input = input.view(nullptr, t2);
    auto current = current_input.as_window();
    REQUIRE(current.has_removed_value());
    REQUIRE(current.removed_value().checked_as<std::int32_t>() == 1);

    auto no_tick_input = input.view(nullptr, t3);
    auto no_tick = no_tick_input.as_window();
    REQUIRE_FALSE(no_tick.has_removed_value());
    REQUIRE_THROWS_AS(no_tick.removed_value(), std::logic_error);
    REQUIRE(no_tick.back().checked_as<std::int32_t>() == 2);
}

TEST_CASE("forwarding TSData projections preserve target bindings across realizations")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("projection_binding_int32");
    const auto *text = registry.value_type("str");
    const auto *base = registry.bundle(
        "tests.projection_binding", "Base", {{"id", integer}}, {}, true);
    const auto *leaf = registry.bundle(
        "tests.projection_binding", "Leaf",
        {{"id", integer}, {"a", text}, {"b", text}, {"c", text}, {"d", text}}, {base});
    const auto *scalar_schema = registry.ts(base);
    const auto *dict_schema = registry.tsd(integer, scalar_schema);
    const auto *bundle_schema = registry.tsb(
        "ProjectionBindingBundle", {{"value", scalar_schema}});
    const auto *window_schema = registry.tsw(base, 1, 1);

    const auto inline_realization = TypeRealizationSnapshot::capture(registry);
    const TypeRealizationOptions pooled_options{
        .polymorphic_compound_storage = PolymorphicCompoundStoragePolicy::Pooled,
    };
    const auto pooled_realization = TypeRealizationSnapshot::capture(registry, pooled_options);
    REQUIRE(inline_realization->type_for(base) != pooled_realization->graph_type_for(base));

    TypeRealizationScope pooled_scope{pooled_realization.get()};

    Value concrete{ValuePlanFactory::instance().type_for(leaf)};
    auto concrete_fields = concrete.as_bundle().begin_mutation();
    concrete_fields["id"].set(std::int32_t{7});
    concrete_fields["a"].set(Str{"a"});
    concrete_fields["b"].set(Str{"b"});
    concrete_fields["c"].set(Str{"c"});
    concrete_fields["d"].set(Str{"d"});
    const auto pooled_base_binding = pooled_realization->type_for(base);
    const auto pooled_graph_binding = pooled_realization->graph_type_for(base);
    REQUIRE(pooled_graph_binding != pooled_base_binding);
    Value polymorphic{pooled_base_binding};
    pooled_base_binding.ops_ref().copy_assign_from(
        pooled_base_binding, polymorphic.begin_mutation().mutable_data(),
        concrete.binding(), concrete.view().data());

    TSOutput scalar_output{*scalar_schema};
    TSOutput dict_output{*dict_schema};
    TSOutput bundle_output{*bundle_schema};
    const auto *window_plan = ts_data_plan_factory_detail::synthesise_window_plan(
        *window_schema, pooled_graph_binding);
    REQUIRE(window_plan != nullptr);
    const auto *window_component = window_plan->find_component("window");
    const auto *tracking_component = window_plan->find_component("tracking");
    REQUIRE(window_component != nullptr);
    REQUIRE(tracking_component != nullptr);
    const auto &window_ops = ts_data_plan_factory_detail::window_ts_data_ops(
        *window_schema, *window_plan, window_component->offset, tracking_component->offset,
        pooled_graph_binding, TypeRole::Output);
    TSOutput window_output{TSOutputTypeRef::checked(intern_ts_type(
        *window_schema, TypeRole::Output, *window_plan, window_ops,
        "tests.projection-binding.window-output"))};
    Value key{std::int32_t{1}};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    REQUIRE(scalar_output.view(t1).begin_mutation(t1).copy_value_from(polymorphic.view()));
    {
        auto dict_root = dict_output.data_view();
        auto mutation = dict_root.as_dict().begin_mutation(t1);
        mutation.set(key.view(), polymorphic.view());
    }
    {
        auto bundle_root = bundle_output.data_view();
        auto bundle = bundle_root.as_bundle();
        auto child = bundle.field("value");
        REQUIRE(child.begin_mutation(t1).copy_value_from(polymorphic.view()));
    }
    const auto push_window_value = [&](DateTime time) {
        auto window_root = window_output.data_view();
        auto window = window_root.as_window();
        REQUIRE(window.layout().element_binding == pooled_graph_binding);
        Value::storage_type graph_value{*pooled_graph_binding.record()};
        pooled_graph_binding.ops_ref().copy_assign_from(
            pooled_graph_binding, graph_value.data(), polymorphic.binding(), polymorphic.view().data());
        window.begin_mutation(time).push(ValueView{pooled_graph_binding, graph_value.data()});
    };
    push_window_value(t1);
    push_window_value(t2);

    TypeRealizationScope inline_scope{inline_realization.get()};
    TSInput scalar_input{TSInputBuilderFactory::checked_builder_for(
        *scalar_schema, TSEndpointSchema::peered(scalar_schema))};
    TSInput dict_input{TSInputBuilderFactory::checked_builder_for(
        *dict_schema, TSEndpointSchema::peered(dict_schema))};
    TSInput bundle_input{TSInputBuilderFactory::checked_builder_for(
        *bundle_schema, TSEndpointSchema::peered(bundle_schema))};
    TSOutput window_forwarding{TSEndpointSchema::peered(window_schema)};
    scalar_input.view(nullptr, t2).bind_output(scalar_output.view(t2));
    dict_input.view(nullptr, t2).bind_output(dict_output.view(t2));
    bundle_input.view(nullptr, t2).bind_output(bundle_output.view(t2));
    window_forwarding.view(t2).bind_forwarding_target(window_output.view(t2));

    const auto scalar_target = scalar_output.data_view().value();
    const auto scalar_link = scalar_input.view(nullptr, t2).data_view().value();
    REQUIRE(scalar_link.binding() == scalar_target.binding());

    auto dict_target_root = dict_output.data_view();
    auto dict_target = dict_target_root.as_dict().at(key.view());
    auto dict_link_root = dict_input.view(nullptr, t2);
    auto dict_link = dict_link_root.as_dict().data_view().at(key.view());
    REQUIRE(dict_link.storage_type() == dict_target.storage_type());
    REQUIRE(dict_link.value().binding() == dict_target.value().binding());

    auto bundle_target_root = bundle_output.data_view();
    auto bundle_target_view = bundle_target_root.as_bundle();
    auto bundle_target = bundle_target_view.field("value");
    auto bundle_link_root = bundle_input.view(nullptr, t2);
    auto bundle_link_view = bundle_link_root.as_bundle();
    auto bundle_link_data = bundle_link_view.data_view();
    auto bundle_link = bundle_link_data.field("value");
    REQUIRE(bundle_link.storage_type() == bundle_target.storage_type());
    REQUIRE(bundle_link.value().binding() == bundle_target.value().binding());

    auto window_target_root = window_output.data_view();
    auto window_target = window_target_root.as_window();
    auto window_link_root = window_forwarding.data_view();
    auto window_link = window_link_root.as_window();
    REQUIRE(window_link.layout().element_binding != window_target.layout().element_binding);
    REQUIRE(window_link.at(0).binding() == window_target.at(0).binding());
    REQUIRE(window_link.front().binding() == window_target.front().binding());
    REQUIRE(window_link.back().binding() == window_target.back().binding());
    REQUIRE(window_link.time_value_at(0).binding() == window_target.time_value_at(0).binding());
    const auto removed = window_link.removed_values(t2);
    const auto times = window_link.removed_value_times(t2);
    REQUIRE(removed.limit == 1);
    REQUIRE(times.limit == 1);
    REQUIRE((*times.begin()) == t1);
    REQUIRE((*removed.begin()).binding() == window_target.removed_value(t2).binding());
    REQUIRE(window_link.has_removed_value(t2));
    REQUIRE(window_link.removed_value(t2).binding() == window_target.removed_value(t2).binding());
    REQUIRE(window_link.at(0).concrete().schema() == leaf);
    REQUIRE(window_link.removed_value(t2).concrete().schema() == leaf);
    auto linked_values = window_link.values();
    auto target_values = window_target.values();
    const auto linked_first = *linked_values.begin();
    const auto target_first = *target_values.begin();
    REQUIRE(linked_first.binding() == target_first.binding());
    REQUIRE(linked_first.concrete().schema() == leaf);
    auto linked_time_values = window_link.time_values();
    auto target_time_values = window_target.time_values();
    const auto linked_first_time = *linked_time_values.begin();
    const auto target_first_time = *target_time_values.begin();
    REQUIRE(linked_first_time.binding() == target_first_time.binding());

    const auto t3 = t2 + TimeDelta{1};
    window_target.begin_mutation(t3).clear();
    REQUIRE(window_link.cleared(t3));
}

TEST_CASE("TSW ranges use stable ops contexts across data and endpoint roles")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    auto       &factory = TSDataPlanFactory::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("tsw_range_context_int32");
    const auto *schema = registry.tsw(integer, 3, 1);
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    const auto t4 = t3 + TimeDelta{1};

    const auto populate = [&](TSWDataView window) {
        for (const auto &[time, raw] : std::array{
                 std::pair{t1, std::int32_t{11}},
                 std::pair{t2, std::int32_t{22}},
                 std::pair{t3, std::int32_t{33}},
             })
        {
            Value value{raw};
            auto mutation = window.begin_mutation(time);
            mutation.push(value.view());
        }
    };

    const auto require_ranges = [&](TSWDataView window) {
        const auto *ops = &static_cast<const TSWDataOps &>(window.base().ops());
        const auto values = window.values();
        const auto time_values = window.time_values();
        const auto times = window.value_times();
        REQUIRE(values.context == ops);
        REQUIRE(time_values.context == ops);
        REQUIRE(times.context == ops);

        std::vector<std::int32_t> observed_values;
        for (const auto value : values) observed_values.push_back(value.checked_as<std::int32_t>());
        REQUIRE(observed_values == std::vector<std::int32_t>{11, 22, 33});

        std::vector<DateTime> observed_times;
        for (const auto time : times) observed_times.push_back(time);
        REQUIRE(observed_times == std::vector<DateTime>{t1, t2, t3});

        std::vector<DateTime> observed_time_values;
        for (const auto value : time_values) observed_time_values.push_back(value.checked_as<DateTime>());
        REQUIRE(observed_time_values == observed_times);
    };

    TSData data{factory.data_type_for(schema)};
    auto data_view = data.view();
    populate(data_view.as_window());
    require_ranges(data_view.as_window());

    TSOutput output{schema};
    auto output_data = output.data_view();
    populate(output_data.as_window());
    auto output_root = output.view(t3);
    auto output_window = output_root.as_window();
    require_ranges(output_window.data_view());
    REQUIRE(range_size(output_window.values()) == 3);
    REQUIRE(range_size(output_window.time_values()) == 3);
    REQUIRE(range_size(output_window.value_times()) == 3);

    TSInput owned{TSInputBuilderFactory::checked_builder_for(
        *schema, TSEndpointSchema::local(schema))};
    auto owned_root = owned.view(nullptr, t3);
    auto owned_window = owned_root.as_window();
    auto owned_data = owned_window.data_view();
    TSDataView owned_writable{factory.output_type_for(schema).as_role(),
                              const_cast<void *>(owned_data.base().data())};
    populate(owned_writable.as_window());
    auto populated_owned_root = owned.view(nullptr, t3);
    auto populated_owned_window = populated_owned_root.as_window();
    require_ranges(populated_owned_window.data_view());
    REQUIRE(range_size(populated_owned_window.values()) == 3);
    REQUIRE_THROWS_AS(populated_owned_window.data_view().base().begin_mutation(t4), std::logic_error);

    TSInput peered{TSInputBuilderFactory::checked_builder_for(
        *schema, TSEndpointSchema::peered(schema))};
    auto peered_binding = peered.view(nullptr, t3);
    peered_binding.bind_output(output.view(t3));
    auto peered_root = peered.view(nullptr, t3);
    auto peered_window = peered_root.as_window();
    require_ranges(peered_window.data_view());
    REQUIRE(range_size(peered_window.values()) == 3);

    auto canonical_view = data.view();
    require_ranges(canonical_view.as_window());
}

TEST_CASE("prepared routes re-check the observation kind before the fast path")
{
    using namespace hgraph;

    // RFC 0008 stage 5 regression (review catch): a runtime
    // make_structural_active() replaces the SAME trie node's observed handle
    // with a bound STRUCTURAL view; a bound-only fast path would then expose
    // structural storage as the value route. The prepared read must mirror
    // resolved_target_at_path's full trust condition and fall back.
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    // TSD: its structural observation is the KEY SET — genuinely different
    // storage from the value target (a TSS's structural view is the set
    // itself, which could not distinguish the routes).
    const auto *tsd      = registry.tsd(int_meta, ts_int);
    const auto *root     = registry.tsb("PreparedRouteKindRoot", {{"s", tsd}});

    const auto input_schema =
        TSEndpointSchema::non_peered(root, {TSEndpointSchema::peered(tsd)});

    TSOutput output{*tsd};
    TSInput  input{TSInputBuilderFactory::checked_builder_for(*root, input_schema)};

    auto binding_root   = input.view();
    auto binding_bundle = binding_root.as_bundle();
    binding_bundle.field("s").bind_output(output.view());

    RecordingNotifiable recorder;
    auto active_root   = input.view(&recorder);
    auto active_bundle = active_root.as_bundle();
    active_bundle.field("s").make_active();

    const auto t = MIN_ST + TimeDelta{5};
    auto root_view = input.view(nullptr, t);
    auto route     = root_view.prepare_child_route(0);
    REQUIRE(route.ready());
    REQUIRE(route.target);

    const auto require_matches_slow_path = [&] {
        auto fast = root_view.child_from_prepared(route);
        auto slow = root_view.indexed_child_at(0);
        REQUIRE(fast.data_view().data() == slow.data_view().data());
        REQUIRE(fast.data_view().schema() == slow.data_view().schema());
    };

    // Value-kind active: the fast path serves the value target.
    require_matches_slow_path();

    // Switch the SAME slot to structural observation: the trie node's
    // handle is now a bound structural view — the prepared read must
    // reject it and resolve the value route exactly like the slow path.
    active_bundle.field("s").make_structural_active();
    require_matches_slow_path();

    // Passive: observed reset in place — fall back again.
    active_bundle.field("s").make_passive();
    require_matches_slow_path();

    // Re-activated value observation: the fast path resumes on the same
    // stable trie node.
    active_bundle.field("s").make_active();
    require_matches_slow_path();
}

TEST_CASE("TSInput observes an owned keyed collection clear without a value tick", "[invalidation]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    for (const auto *schema : {registry.tss(integer), registry.tsd(integer, registry.ts(integer))}) {
        CAPTURE(schema->kind == TSTypeKind::TSS);
        RecordingNotifiable recorder;
        TSOutput output{schema};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
        input.view(&recorder, MIN_ST).bind_output(output.view(MIN_ST));
        input.view(&recorder, MIN_ST).make_active();
        const auto publish = [&](DateTime time, Int number) {
            Value key{number};
            auto endpoint = output.view(time);
            if (schema->kind == TSTypeKind::TSS) {
                REQUIRE(endpoint.as_set().begin_mutation(time).add(key.view()));
            } else {
                endpoint.as_dict().begin_mutation(time).set(key.view(), key.view());
            }
            REQUIRE(input.view(nullptr, time).valid());
            REQUIRE(input.view(nullptr, time).modified());
        };
        publish(MIN_ST, 1);
        const auto clear = MIN_ST + MIN_TD;
        REQUIRE(output.view(clear).data_view().begin_mutation(clear).invalidate());
        CHECK(recorder.notified.back() == clear);
        CHECK_FALSE(output.view(clear).modified());
        CHECK_FALSE(input.view(nullptr, clear).valid());
        CHECK_FALSE(input.view(nullptr, clear).modified());
        CHECK_FALSE(input.view(nullptr, clear + MIN_TD).modified());
        publish(clear + 2 * MIN_TD, 2);

        // A sampled rebind can withdraw the previous membership even if
        // its new target was explicitly cleared in this same cycle.
        TSOutput other{schema};
        other.view(MIN_ST).data_view().begin_mutation(MIN_ST).mark_empty_delta();
        const auto rebind = clear + 3 * MIN_TD;
        REQUIRE(other.view(rebind).data_view().begin_mutation(rebind).invalidate());
        auto reader = input.view(nullptr, rebind);
        reader.bind_output_sampled(other.view(rebind), rebind);
        CHECK_FALSE(reader.valid());
        CHECK(reader.modified());
        if (schema->kind == TSTypeKind::TSS) {
            auto set = reader.as_set();
            CHECK(range_size(set.removed()) > 0);
        } else {
            auto dict = reader.as_dict();
            CHECK(range_size(dict.removed_keys()) > 0);
        }
    }
}

TEST_CASE("Direct bundle and window inputs distinguish whole invalidation from published changes", "[invalidation]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<int>("int32");
    const auto *bundle = registry.tsb("DirectBundleClear", {{"left", registry.ts(integer)}, {"right", registry.ts(integer)}});
    const auto *window = registry.tsw(integer, 2, 1);
    for (const auto *schema : {bundle, window}) {
        CAPTURE(schema == bundle);
        RecordingNotifiable recorder;
        TSOutput output{schema};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
        input.view(&recorder, MIN_ST).bind_output(output.view(MIN_ST));
        input.view(&recorder, MIN_ST).make_active();
        const auto *pulse = registry.signal();
        TSInput signal{TSInputBuilderFactory::checked_builder_for(*pulse, TSEndpointSchema::peered(pulse))};
        signal.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
        const auto publish = [&](DateTime time) {
            if (schema == bundle) {
                set_bundle_output(output, "right", 7, time);
            } else {
                Value value{7};
                auto producer = output.view(time);
                producer.as_window().begin_mutation(time).push(value.view());
            }
            REQUIRE(input.view(nullptr, time).valid());
            REQUIRE(input.view(nullptr, time).modified());
            CHECK(signal.view(nullptr, time).modified());
        };
        publish(MIN_ST);
        const auto change = MIN_ST + MIN_TD;
        if (schema == bundle) {
            set_bundle_output(output, "left", 1, change);
        } else {
            auto source = output.view(change);
            source.as_window().begin_mutation(change).clear();
            auto observed = input.view(nullptr, change);
            REQUIRE(observed.as_window().data_view().cleared(change));
        }
        REQUIRE(input.view(nullptr, change).modified());
        CHECK(signal.view(nullptr, change).modified());
        const auto child_clear = change + MIN_TD;
        if (schema == bundle) {
            auto source = output.view(child_clear);
            auto fields = source.as_bundle();
            REQUIRE(fields.field("left").begin_mutation(child_clear).invalidate());
            REQUIRE(input.view(nullptr, child_clear).valid());
            REQUIRE(input.view(nullptr, child_clear).modified());
        }
        const auto clear = child_clear + MIN_TD;
        REQUIRE(output.view(clear).data_view().begin_mutation(clear).invalidate());
        REQUIRE(recorder.notified.back() == clear);
        REQUIRE_FALSE(output.view(clear).modified());
        REQUIRE_FALSE(input.view(nullptr, clear).valid());
        REQUIRE_FALSE(input.view(nullptr, clear).modified());
        CHECK_FALSE(signal.view(nullptr, clear).valid());
        CHECK_FALSE(signal.view(nullptr, clear).modified());
        const auto repeat = clear + MIN_TD;
        REQUIRE_FALSE(output.view(repeat).data_view().begin_mutation(repeat).invalidate());
        REQUIRE(recorder.notified.back() == clear);
        REQUIRE_FALSE(input.view(nullptr, repeat).modified());
        const auto recover = repeat + MIN_TD;
        publish(recover);
        const auto rewrite = recover + MIN_TD;
        REQUIRE(output.view(rewrite).data_view().begin_mutation(rewrite).invalidate());
        publish(rewrite);
    }
}

TEST_CASE("Runtime contract reports dictionary membership independently of child validity", "[runtime-contract]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.tsd(registry.register_scalar<int>("int32"), registry.ts(registry.register_scalar<int>("int32")));
    TSOutput output{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
    Value key{1}, value{7};
    const auto inserted = MIN_ST + TimeDelta{1};
    {
        auto output_view = output.view(inserted);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(inserted);
        static_cast<void>(mutation.at(key.view()));
    }
    auto input_view = input.view(nullptr, inserted);
    auto dict = input_view.as_dict();
    REQUIRE(range_size(dict.added_keys()) == 1);
    REQUIRE(range_size(dict.added_items()) == 1);
    REQUIRE_FALSE(dict.at(key.view()).valid());
    const auto published = inserted + TimeDelta{1};
    auto output_view = output.view(published);
    output_view.as_dict().begin_mutation(published).set(key.view(), value.view());
    input_view = input.view(nullptr, published);
    dict = input_view.as_dict();
    REQUIRE(range_size(dict.added_keys()) == 0);
    REQUIRE(range_size(dict.added_items()) == 0);
    REQUIRE_FALSE(dict.data_view().key_set().modified(published));
    const auto invalidated = published + TimeDelta{1};
    output_view = output.view(invalidated);
    static_cast<void>(output_view.as_dict().at(key.view()).begin_mutation(invalidated).invalidate());
    input_view = input.view(nullptr, invalidated);
    dict = input_view.as_dict();
    REQUIRE(range_size(dict.removed_keys()) == 0);
    REQUIRE(range_size(dict.removed_items()) == 0);
    REQUIRE_FALSE(dict.data_view().key_set().modified(invalidated));
}

TEST_CASE("Runtime contract unbound scalar has no last modified time", "[runtime-contract]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.ts(registry.register_scalar<int>("int32"));
    TSOutput output{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    set_output(output, 7, MIN_ST);
    input.view(nullptr, MIN_ST).bind_output_sampled(output.view(MIN_ST), MIN_ST);
    auto view = input.view(nullptr, MIN_ST + TimeDelta{1});
    view.unbind_output();
    REQUIRE_FALSE(view.valid());
    REQUIRE_FALSE(view.modified());
    REQUIRE(view.last_modified_time() == MIN_DT);
}

TEST_CASE("Runtime contract dictionary rebind samples children and retains withdrawn items", "[runtime-contract]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.tsd(registry.register_scalar<int>("int32"), registry.ts(registry.register_scalar<int>("int32")));
    TSOutput a{schema}, b{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    Value x{1}, y{2}, z{3}, seven{7}, nine{9};
    {
        auto av = a.view(MIN_ST), bv = b.view(MIN_ST);
        auto am = av.as_dict().begin_mutation(MIN_ST), bm = bv.as_dict().begin_mutation(MIN_ST);
        am.set(x.view(), seven.view());
        am.set(z.view(), seven.view());
        bm.set(y.view(), nine.view());
        bm.set(z.view(), nine.view());
    }
    input.view(nullptr, MIN_ST).bind_output_sampled(a.view(MIN_ST), MIN_ST);
    const auto rebind = MIN_ST + TimeDelta{2};
    auto view = input.view(nullptr, rebind);
    view.bind_output_sampled(b.view(rebind), rebind);
    auto dict = view.as_dict();
    REQUIRE(range_size(dict.added_keys()) == 1);
    REQUIRE(range_size(dict.removed_keys()) == 1);
    REQUIRE(range_size(dict.removed_items()) == 1);
    const auto current_target = b.view(rebind);
    const auto y_slot = current_target.as_dict().find_slot(y.view());
    auto rebound_data = dict.data_view();
    const auto rebound_keys = rebound_data.key_set();
    for (const auto key : rebound_keys.removed_values())
    {
        CHECK(key.checked_as<int>() == 1);
    }
    CHECK(range_size(rebound_keys.removed_values()) == 1);
    CHECK(rebound_data.next_membership_added_slot() == y_slot);
    for (const auto &[key, child] : dict.removed_items())
    {
        REQUIRE(key.checked_as<int>() == 1);
        REQUIRE(child.value().checked_as<int>() == 7);
        REQUIRE(child.last_modified_time() == MIN_ST);
    }
    for (const auto &[key, child] : dict.items())
    {
        static_cast<void>(key);
        REQUIRE(child.modified());
        REQUIRE(child.last_modified_time() == rebind);
        REQUIRE(child.delta_value().checked_as<int>() == 9);
    }
    const auto withdrawal = rebind + TimeDelta{1};
    view = input.view(nullptr, withdrawal);
    view.unbind_output();
    dict = view.as_dict();
    REQUIRE_FALSE(view.valid());
    REQUIRE(view.modified());
    REQUIRE(view.last_modified_time() == MIN_DT);
    REQUIRE(dict.empty());
    REQUIRE(range_size(dict.removed_keys()) == 2);
    REQUIRE(range_size(dict.removed_items()) == 2);
    auto withdrawn_data = dict.data_view();
    const auto withdrawn_key_set = withdrawn_data.key_set();
    std::set<int> withdrawn_keys;
    for (const auto key : withdrawn_key_set.removed_values()) { withdrawn_keys.insert(key.checked_as<int>()); }
    CHECK(withdrawn_keys == std::set<int>{2, 3});
    CHECK(withdrawn_data.next_membership_added_slot() == TS_DATA_NO_CHILD_ID);
    REQUIRE(capture_delta(view).view().as_bundle().at(0).as_set().size() == 2);
    view = input.view(nullptr, withdrawal + TimeDelta{1});
    dict = view.as_dict();
    REQUIRE_FALSE(view.modified());
    REQUIRE(range_size(dict.removed_items()) == 0);
    CHECK_FALSE(dict.slot_removed(0));
}

TEST_CASE("TSInput sampled identity follows bindings through copy move and detach", "[empty-delta][sampled]")
{
    using namespace hgraph;
    using detail::TSInputTargetLinkStorage;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<Int>("int"));
    const auto *schema = registry.tsl(scalar);
    TSOutput output{schema};
    output.view(MIN_ST).data_view().begin_mutation(MIN_ST).mark_empty_delta();
    const auto now = MIN_ST + MIN_TD;
    TSInputTargetLinkStorage source;
    source.bind_sampled(*schema, output.view(now), now);
    REQUIRE(source.bound());
    REQUIRE(source.last_sample_time == now);

    // Copies deliberately have no target; a sampled event cannot outlive its binding.
    TSInputTargetLinkStorage copied{source};
    CHECK_FALSE(copied.bound());
    CHECK(copied.last_sample_time == MIN_DT);
    copied.bind_sampled(*schema, output.view(now), now);
    copied = source;
    CHECK_FALSE(copied.bound());
    CHECK(copied.last_sample_time == MIN_DT);
    CHECK(source.last_sample_time == now);

    TSInputTargetLinkStorage moved{std::move(source)};
    CHECK(moved.bound());
    CHECK(moved.last_sample_time == now);
    CHECK_FALSE(source.bound());
    CHECK(source.last_sample_time == MIN_DT);
    TSInputTargetLinkStorage assigned;
    assigned = std::move(moved);
    CHECK(assigned.bound());
    CHECK(assigned.last_sample_time == now);
    CHECK_FALSE(moved.bound());
    CHECK(moved.last_sample_time == MIN_DT);

    assigned.bind(*schema, output.view(now));
    CHECK(assigned.last_sample_time == MIN_DT);
    assigned.bind_sampled(*schema, output.view(now), now);
    assigned.unbind();
    CHECK_FALSE(assigned.bound());
    CHECK(assigned.last_sample_time == MIN_DT);
    assigned.bind_sampled(*schema, output.view(now), now);
    assigned.unbind_noexcept();
    CHECK(assigned.last_sample_time == MIN_DT);
    assigned.bind_sampled(*schema, output.view(now), now);
    REQUIRE(output.view(now).data_view().begin_mutation(now).invalidate());
    // Payload invalidation leaves the binding in place. Physical source
    // teardown, unlike that notification, detaches it.
    CHECK(assigned.bound());
    CHECK(assigned.last_sample_time == now);
    {
        TSOutput transient{schema};
        transient.view(now).data_view().begin_mutation(now).mark_empty_delta();
        assigned.bind_sampled(*schema, transient.view(now), now);
        CHECK(assigned.last_sample_time == now);
    }
    CHECK_FALSE(assigned.bound());
    CHECK(assigned.last_sample_time == MIN_DT);
}

TEST_CASE("TSInput keyed readers receive only matching membership notifications", "[input][keyed]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *dict = registry.tsd(registry.register_scalar<Int>("int"),
                                    registry.ts(registry.register_scalar<Int>("int")));
    TSOutput output{*dict};
    std::vector<RecordingNotifiable> notifications(128);
    std::vector<TSInput> inputs;
    inputs.reserve(notifications.size());
    for (std::size_t i = 0; i < notifications.size(); ++i)
    {
        inputs.emplace_back(TSInputBuilderFactory::checked_builder_for(*dict, TSEndpointSchema::peered(dict)));
        auto input = inputs.back().view(&notifications[i], MIN_ST);
        input.bind_output(output.view(MIN_ST));
        input.make_key_active(Value{static_cast<Int>(i)}.view());
    }
    CHECK(output.data_view().observer_count() == 0);
    const auto publish = [&](Int key, Int value, DateTime time) {
        auto view = output.view(time);
        auto mutation = view.as_dict().begin_mutation(time);
        auto child = mutation.at(Value{key}.view());
        auto child_mutation = child.begin_mutation(time);
        static_cast<void>(child_mutation.copy_value_from(Value{value}.view()));
    };
    // Every key initially is absent. Later writes in the SAME cycle must
    // notify their own bucket even though the key-set root already ticked.
    publish(7, 70, MIN_ST);
    publish(9, 90, MIN_ST);
    publish(7, 71, MIN_ST);
    for (std::size_t i = 0; i < notifications.size(); ++i)
        CHECK(notifications[i].notified.size() == ((i == 7 || i == 9) ? 1 : 0));
    publish(7, 72, MIN_ST + MIN_TD);
    CHECK(notifications[7].notified.size() == 1); // membership did not change
    {
        auto view = output.view(MIN_ST + 2 * MIN_TD);
        auto mutation = view.as_dict().begin_mutation(MIN_ST + 2 * MIN_TD);
        CHECK(mutation.erase(Value{Int{7}}.view()));
    }
    CHECK(notifications[7].notified.size() == 2);
    publish(7, 73, MIN_ST + 3 * MIN_TD);
    CHECK(notifications[7].notified.size() == 3);

    // Change the watched key; the old bucket must detach immediately.
    inputs[7].view(&notifications[7], MIN_ST + 4 * MIN_TD).make_key_active(Value{Int{200}}.view());
    publish(200, 1, MIN_ST + 4 * MIN_TD);
    CHECK(notifications[7].notified.size() == 4);
    inputs[7].view(&notifications[7], MIN_ST + 4 * MIN_TD).make_passive();
    {
        auto view = output.view(MIN_ST + 5 * MIN_TD);
        auto mutation = view.as_dict().begin_mutation(MIN_ST + 5 * MIN_TD);
        CHECK(mutation.erase(Value{Int{200}}.view()));
    }
    CHECK(notifications[7].notified.size() == 4);
    for (std::size_t i = 0; i < notifications.size(); ++i)
        if (i != 7 && i != 9) { CHECK(notifications[i].notified.empty()); }
}

TEST_CASE("TSInput key activity survives binding checkpoint and source teardown", "[input][keyed]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *dict = registry.tsd(registry.register_scalar<Int>("int"),
                                    registry.ts(registry.register_scalar<Int>("int")));
    RecordingNotifiable notifications;
    TSInput input{TSInputBuilderFactory::checked_builder_for(*dict, TSEndpointSchema::peered(dict))};
    auto view = input.view(&notifications, MIN_ST);
    view.make_key_active(Value{Int{7}}.view());
    const auto activity = view.checkpoint_activity();
    REQUIRE(activity.size() == 1);
    CHECK(activity[0].mode == TSInputActivityMode::Key);
    CHECK(activity[0].key == Value{Int{7}});
    view.make_passive();
    static_cast<void>(view.restore_checkpoint_activity(activity));
    {
        TSOutput transient{*dict};
        view.bind_output(transient.view(MIN_ST));
        auto out = transient.view(MIN_ST);
        auto mutation = out.as_dict().begin_mutation(MIN_ST);
        static_cast<void>(mutation.at(Value{Int{8}}.view()));
        CHECK(notifications.notified.empty());
        static_cast<void>(mutation.at(Value{Int{7}}.view()));
        CHECK(notifications.notified.size() == 1);
    }
    CHECK_FALSE(view.bound());
    TSOutput replacement{*dict};
    view.bind_output(replacement.view(MIN_ST + MIN_TD));
    {
        auto out = replacement.view(MIN_ST + MIN_TD);
        auto mutation = out.as_dict().begin_mutation(MIN_ST + MIN_TD);
        static_cast<void>(mutation.at(Value{Int{7}}.view()));
    }
    CHECK(notifications.notified.size() == 2);
}

TEST_CASE("TSInput delta is limited to the evaluation cycle that modified it", "[input][delta]")
{
    // hgraph#2057: an input read at an idle evaluation (another input woke
    // the node) has no delta, even though the link's own stamp still names
    // the producer's earlier modification.
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);

    const auto t1 = MIN_ST + TimeDelta{10};
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};

    SECTION("a scalar root")
    {
        TSOutput output{*ts_int};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*ts_int, TSEndpointSchema::peered(ts_int))};
        input.view(nullptr, t1).bind_output(output.view(t1));
        set_output(output, 5, t1);

        auto current = input.view(nullptr, t1);
        REQUIRE(current.modified());
        REQUIRE(current.delta_value().checked_as<std::int32_t>() == 5);

        auto idle = input.view(nullptr, t2);
        REQUIRE_FALSE(idle.modified());
        REQUIRE(idle.value().checked_as<std::int32_t>() == 5);
        CHECK_FALSE(idle.delta_value().has_value());

        // A view without an evaluation time keeps reading at the link's clock.
        CHECK(input.view(nullptr, MIN_DT).delta_value().checked_as<std::int32_t>() == 5);
    }

    SECTION("a sampled rebind root")
    {
        TSOutput first{*ts_int};
        TSOutput second{*ts_int};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*ts_int, TSEndpointSchema::peered(ts_int))};
        set_output(first, 1, t1);
        set_output(second, 2, t1);
        input.view(nullptr, t1).bind_output(first.view(t1));

        input.view(nullptr, t2).bind_output_sampled(second.view(t2), t2);
        auto sampled = input.view(nullptr, t2);
        REQUIRE(sampled.modified());
        REQUIRE(sampled.delta_value().checked_as<std::int32_t>() == 2);
        REQUIRE(sampled.delta_is_sampled_rebind());

        auto idle = input.view(nullptr, t3);
        REQUIRE_FALSE(idle.modified());
        REQUIRE(idle.value().checked_as<std::int32_t>() == 2);
        CHECK_FALSE(idle.delta_is_sampled_rebind());
        CHECK_FALSE(idle.delta_value().has_value());
    }

    SECTION("a peered list descendant")
    {
        const auto *list = registry.tsl(ts_int, 2);
        TSOutput output{*list};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*list, TSEndpointSchema::peered(list))};
        input.view(nullptr, t1).bind_output(output.view(t1));
        set_list_output(output, 0, 10, t1);
        set_list_output(output, 1, 20, t1);

        auto current_root = input.view(nullptr, t1);
        auto current_list = current_root.as_list();
        auto current = current_list[1];
        REQUIRE(current.modified());
        REQUIRE(current.delta_value().checked_as<std::int32_t>() == 20);

        // A sibling's write advances the shared root link's stamp; the
        // unchanged child was neither modified nor sampled (r22 on #2086).
        set_list_output(output, 0, 11, t2);
        auto sibling_root = input.view(nullptr, t2);
        auto sibling_list = sibling_root.as_list();
        auto ticked = sibling_list[0];
        REQUIRE(ticked.modified());
        REQUIRE(ticked.delta_value().checked_as<std::int32_t>() == 11);
        CHECK_FALSE(ticked.delta_is_sampled_rebind());
        auto unchanged = sibling_list[1];
        REQUIRE_FALSE(unchanged.modified());
        REQUIRE(unchanged.value().checked_as<std::int32_t>() == 20);
        CHECK_FALSE(unchanged.delta_is_sampled_rebind());
        CHECK_FALSE(unchanged.delta_value().has_value());

        auto idle_root = input.view(nullptr, t3);
        auto idle_list = idle_root.as_list();
        auto idle = idle_list[1];
        REQUIRE_FALSE(idle.modified());
        REQUIRE(idle.value().checked_as<std::int32_t>() == 20);
        CHECK_FALSE(idle.delta_is_sampled_rebind());
        CHECK_FALSE(idle.delta_value().has_value());
    }

    SECTION("a peered list descendant after a sampled root rebind")
    {
        const auto *list = registry.tsl(ts_int, 2);
        TSOutput first{*list};
        TSOutput second{*list};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*list, TSEndpointSchema::peered(list))};
        set_list_output(first, 0, 10, t1);
        set_list_output(first, 1, 20, t1);
        set_list_output(second, 0, 100, t1);
        set_list_output(second, 1, 200, t1);
        input.view(nullptr, t1).bind_output(first.view(t1));

        input.view(nullptr, t2).bind_output_sampled(second.view(t2), t2);
        auto rebound_root = input.view(nullptr, t2);
        auto rebound_list = rebound_root.as_list();
        auto rebound = rebound_list[1];
        REQUIRE(rebound.value().checked_as<std::int32_t>() == 200);
        REQUIRE(rebound.modified());
        CHECK(rebound.delta_is_sampled_rebind());
        CHECK(rebound.delta_value().checked_as<std::int32_t>() == 200);

        auto idle_root = input.view(nullptr, t3);
        auto idle_list = idle_root.as_list();
        auto idle = idle_list[1];
        REQUIRE_FALSE(idle.modified());
        CHECK_FALSE(idle.delta_is_sampled_rebind());
        CHECK_FALSE(idle.delta_value().has_value());
    }

    SECTION("a descendant that reads through a forwarding endpoint")
    {
        const auto *list = registry.tsl(ts_int, 2);
        TSOutput producer{*ts_int};
        TSOutput forwarding_list{TSEndpointSchema::non_peered(
            list, {TSEndpointSchema::peered(ts_int), TSEndpointSchema::peered(ts_int)})};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*list, TSEndpointSchema::peered(list))};
        set_output(producer, 7, t1);
        {
            auto forwarding_view = forwarding_list.view(t1);
            auto element_list = forwarding_view.as_list();
            auto element = element_list[1];
            REQUIRE(element.forwarding());
            element.bind_forwarding_target(producer.view(t1));
        }
        input.view(nullptr, t1).bind_output(forwarding_list.view(t1));

        set_output(producer, 8, t2);
        auto current_root = input.view(nullptr, t2);
        auto current_list = current_root.as_list();
        auto current = current_list[1];
        REQUIRE(current.modified());
        REQUIRE(current.delta_value().checked_as<std::int32_t>() == 8);

        auto idle_root = input.view(nullptr, t3);
        auto idle_list = idle_root.as_list();
        auto idle = idle_list[1];
        REQUIRE_FALSE(idle.modified());
        REQUIRE(idle.value().checked_as<std::int32_t>() == 8);
        CHECK_FALSE(idle.delta_value().has_value());
    }
}

// hgraph#2056: an active path keeps no handle to a source that has gone, and
// a path that observes another source keeps its own.
TEST_CASE("Target link clears only the active paths of an invalidated source", "[input][teardown]")
{
    using namespace hgraph;
    using detail::TSInputObservationKind;
    using detail::TSInputTargetLinkStorage;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<Int>("int"));
    const auto *dict = registry.tsd(registry.register_scalar<Int>("int"), scalar);

    TSOutput output{*dict};
    const auto t1 = MIN_ST;
    const auto t2 = MIN_ST + MIN_TD;
    const auto t3 = MIN_ST + 2 * MIN_TD;
    const auto key_one = Value{Int{1}};
    const auto key_two = Value{Int{2}};
    {
        auto view = output.view(t1);
        auto mutation = view.as_dict().begin_mutation(t1);
        static_cast<void>(mutation.at(key_one.view()));
        static_cast<void>(mutation.at(key_two.view()));
    }

    TSInputTargetLinkStorage link;
    link.bind(*dict, output.view(t1));
    RecordingNotifiable recorder;
    auto &doomed = link.child_node(nullptr, 0);
    auto &survivor = link.child_node(nullptr, 1);
    {
        auto root = output.view(t1);
        auto entries = root.data_view().as_dict();
        link.make_active(&doomed, entries.at(key_one.view()), TSInputObservationKind::Value, &recorder);
        link.make_active(&survivor, entries.at(key_two.view()), TSInputObservationKind::Value, &recorder);
    }
    REQUIRE(doomed.scheduling_subscribed);
    REQUIRE(doomed.observed.bound());
    REQUIRE(survivor.scheduling_subscribed);

    {
        auto view = output.view(t2);
        auto mutation = view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key_one.view()));
    }
    // The erased element's storage is released once the cycle has passed.
    {
        auto view = output.view(t3);
        auto mutation = view.as_dict().begin_mutation(t3);
        static_cast<void>(mutation.at(Value{Int{3}}.view()));
    }

    CHECK_FALSE(doomed.observed.bound());
    CHECK_FALSE(doomed.scheduling_subscribed);
    CHECK(doomed.resolved.tracking == nullptr);
    CHECK(doomed.locally_active);
    CHECK(survivor.observed.bound());
    CHECK(survivor.scheduling_subscribed);
    CHECK(survivor.resolved.tracking != nullptr);

    // Teardown of the cleared path is a no-op and the survivor still releases.
    link.make_passive(&doomed);
    link.make_passive(&survivor);
    CHECK_FALSE(survivor.observed.bound());
}

TEST_CASE("Target link keyed activity survives its source being invalidated", "[input][teardown][keyed]")
{
    using namespace hgraph;
    using detail::TSInputObservationKind;
    using detail::TSInputTargetLinkStorage;
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(registry.register_scalar<Int>("int"));
    const auto *dict = registry.tsd(registry.register_scalar<Int>("int"), scalar);

    RecordingNotifiable recorder;
    TSInputTargetLinkStorage link;
    {
        TSOutput transient{*dict};
        link.bind(*dict, transient.view(MIN_ST));
        auto &node = link.child_node(nullptr, 0);
        link.make_key_active(&node, transient.view(MIN_ST).data_view(), Value{Int{7}}.view(), &recorder);
        REQUIRE(node.scheduling_subscribed);
        REQUIRE(link.active(&node));
    }
    // The producer is gone: releasing the dead keyed subscription is safe.
    CHECK_FALSE(link.bound());
    link.make_passive(&link.child_node(nullptr, 0));
    CHECK_FALSE(link.active(&link.child_node(nullptr, 0)));
}

// hgraph#2056: activity is released before the data it observes is replaced.
TEST_CASE("TSInput releases its activity before replacing its data", "[input][teardown]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *ts_int = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    const auto *list = registry.tsl(ts_int, 2);
    const auto *root = registry.tsb("TSInputTeardownRoot", {{"items", list}});
    const auto schema = TSEndpointSchema::non_peered(
        root, {TSEndpointSchema::non_peered_list(list, TSEndpointSchema::peered(ts_int))});
    const auto &builder = TSInputBuilderFactory::checked_builder_for(*root, schema);

    // The active prefix lives in the input's own storage, so its observer
    // entry is released against data the assignment is about to replace.
    const auto activate = [](TSInput &input, Notifiable *notifier) {
        auto view = input.view(notifier);
        auto bundle = view.as_bundle();
        bundle.field("items").make_active();
    };
    const auto active = [](TSInput &input) {
        auto view = input.view(nullptr);
        auto bundle = view.as_bundle();
        return bundle.field("items").active();
    };

    RecordingNotifiable first;
    RecordingNotifiable second;
    TSInput target{builder};
    activate(target, &first);
    REQUIRE(active(target));

    SECTION("copy assignment")
    {
        TSInput source{builder};
        target = source;
        CHECK(target.has_value());
        CHECK_FALSE(active(target));
        activate(target, &second);
        CHECK(active(target));
    }

    SECTION("move assignment")
    {
        TSInput source{builder};
        activate(source, &second);
        target = std::move(source);
        CHECK(target.has_value());
        CHECK_FALSE(source.has_value());
        REQUIRE(active(target));

        TSOutput lhs{*ts_int};
        {
            auto view = target.view(nullptr);
            auto bundle = view.as_bundle();
            auto items = bundle.field("items");
            auto children = items.as_list();
            children[0].bind_output(lhs.view());
        }
        const auto t1 = MIN_ST + TimeDelta{1};
        set_output(lhs, 1, t1);
        CHECK(first.notified.empty());
        CHECK(second.notified == std::vector<DateTime>{t1});
    }
}

TEST_CASE("Sampled target-link delta preserves storage stability and tracks cache metrics",
          "[input][sampled][hgraph#2089]")
{
    using namespace hgraph;
    auto       &registry      = TypeRegistry::instance();
    const auto *integer       = registry.register_scalar<Int>("int");
    const auto *ts_int        = registry.ts(integer);
    const auto *list          = registry.tsl(ts_int, 2);
    const auto *outer_list    = registry.tsl(list, 2);
    const auto *outer_root    = registry.tsb("TargetLinkOuterRoot2089", {{"items", outer_list}});
    const auto  outer_schema  = TSEndpointSchema::non_peered(
        outer_root, {TSEndpointSchema::non_peered_list(outer_list, TSEndpointSchema::peered(list))});
    const auto &outer_builder = TSInputBuilderFactory::checked_builder_for(*outer_root, outer_schema);

    TSOutput       producer{*list};
    TSInput        outer_a{outer_builder};
    const DateTime t0 = MIN_ST;
    const DateTime t1 = MIN_ST + MIN_TD;
    const DateTime t2 = MIN_ST + 2 * MIN_TD;

    const auto set_item = [](TSOutput &target, std::size_t index, Int val, DateTime time) {
        auto view = target.view(time);
        auto l    = view.as_list();
        auto mut  = l[index].begin_mutation(time);
        REQUIRE(mut.copy_value_from(Value{val}.view()));
    };

    // Sampled at t1 after the producer already ticked at t1: repeated reads,
    // a held field across a second read, and self-comparison keep the
    // link-owned capture alive and at the same address.
    set_item(producer, 0, 1, t0);
    set_item(producer, 1, 2, t0);

    set_item(producer, 0, 10, t1);
    {
        auto oa_view  = outer_a.view(nullptr, t1);
        auto oa_bund  = oa_view.as_bundle();
        auto oa_items = oa_bund.field("items");
        auto oa_list  = oa_items.as_list();
        oa_list[0].bind_output_sampled(producer.view(t1), t1);
    }

    const Value k0{Int{0}};
    const Value k1{Int{1}};
    {
        const auto d1       = outer_a.view(nullptr, t1).delta_value();
        const auto entry    = d1.as_indexed().at(0).as_indexed().at(1).as_map().at(k0.view());
        const auto f1       = entry.as_indexed().at(1);
        const auto mod_map  = f1.as_map();
        const auto v0       = mod_map.at(k0.view());
        const auto f1_again = entry.as_indexed().at(1);
        CHECK(f1_again.data() == f1.data());
        CHECK(entry.compare(entry) == std::partial_ordering::equivalent);
        REQUIRE(mod_map.contains(k0.view()));
        CHECK(v0.checked_as<Int>() == 10);
        REQUIRE(mod_map.contains(k1.view()));
        CHECK(mod_map.at(k1.view()).checked_as<Int>() == 2);
        CHECK(f1_again.as_map().at(k1.view()).checked_as<Int>() == 2);
    }

    // Repeated reads, held fields, and self-comparison on the same-cycle
    // sampled path with a NaN leaf (non-reflexive equality) must also keep the
    // capture stable and preserve unordered comparison.
    {
        const auto *dbl        = registry.register_scalar<double>("double");
        const auto *ts_dbl     = registry.ts(dbl);
        const auto *dbl_list   = registry.tsl(ts_dbl, 2);
        const auto *dbl_outer  = registry.tsl(dbl_list, 2);
        const auto *dbl_root   = registry.tsb("TargetLinkDblOuterRoot2089", {{"items", dbl_outer}});
        const auto  dbl_schema = TSEndpointSchema::non_peered(
            dbl_root, {TSEndpointSchema::non_peered_list(dbl_outer, TSEndpointSchema::peered(dbl_list))});
        const auto &dbl_builder = TSInputBuilderFactory::checked_builder_for(*dbl_root, dbl_schema);

        const auto set_dbl = [](TSOutput &target, std::size_t index, double val, DateTime time) {
            auto view = target.view(time);
            auto l    = view.as_list();
            auto mut  = l[index].begin_mutation(time);
            REQUIRE(mut.copy_value_from(Value{val}.view()));
        };

        TSOutput dbl_producer{*dbl_list};
        TSInput  outer_nan{dbl_builder};
        set_dbl(dbl_producer, 0, 1.5, t0);
        set_dbl(dbl_producer, 1, 2.5, t0);
        set_dbl(dbl_producer, 0, std::numeric_limits<double>::quiet_NaN(), t1);
        {
            auto v   = outer_nan.view(nullptr, t1);
            auto b   = v.as_bundle();
            auto iv  = b.field("items");
            auto lst = iv.as_list();
            lst[0].bind_output_sampled(dbl_producer.view(t1), t1);
        }

        const auto d_nan    = outer_nan.view(nullptr, t1).delta_value();
        const auto entry    = d_nan.as_indexed().at(0).as_indexed().at(1).as_map().at(k0.view());
        const auto f1       = entry.as_indexed().at(1);
        const auto v0       = f1.as_map().at(k0.view());
        const auto f1_again = entry.as_indexed().at(1);
        CHECK(f1_again.data() == f1.data());
        CHECK(std::isnan(v0.checked_as<double>()));
        CHECK(f1_again.as_map().at(k1.view()).checked_as<double>() == 2.5);
        CHECK(entry.compare(entry) == std::partial_ordering::unordered);
    }

    // Sampling at t2 (after producer's last_modified_time t1) caches the sampled
    // delta on the link and reports its dynamic storage metrics.
    TSInput outer_t2{outer_builder};
    {
        auto t2_view  = outer_t2.view(nullptr, t2);
        auto t2_bund  = t2_view.as_bundle();
        auto t2_items = t2_bund.field("items");
        auto t2_list  = t2_items.as_list();
        t2_list[0].bind_output_sampled(producer.view(t2), t2);
    }
    const auto before_cache = outer_t2.dynamic_storage_metrics();
    const auto d_sampled_t2 = outer_t2.view(nullptr, t2).delta_value();
    const auto a_entry      = d_sampled_t2.as_indexed().at(0).as_indexed().at(1).as_map().at(k0.view());
    REQUIRE(a_entry.as_indexed().at(1).as_map().size() == 2);
    const auto after_cache = outer_t2.dynamic_storage_metrics();
    CHECK(after_cache.live_bytes > before_cache.live_bytes);
    CHECK(after_cache.reserved_bytes >= after_cache.live_bytes);

    // Comparing target-link deltas inside a parent TSL's modified map invokes
    // target_link_delta_compare safely across sampled-cache and live target
    // delta bindings inside noexcept hooks.
    TSInput             outer_b{outer_builder};
    TSOutput            other_producer{*list};
    RecordingNotifiable obs_b;
    {
        auto ob_act = outer_b.view(&obs_b, t2);
        auto ob_b   = ob_act.as_bundle();
        ob_b.field("items").make_active();
    }
    {
        auto ob_view  = outer_b.view(nullptr, t2);
        auto ob_bund  = ob_view.as_bundle();
        auto ob_items = ob_bund.field("items");
        auto ob_list  = ob_items.as_list();
        ob_list[0].bind_output(other_producer.view(t2));
    }
    set_item(other_producer, 0, 1, t2);
    const auto outer_b_delta = outer_b.view(nullptr, t2).delta_value();
    const auto b_entry       = outer_b_delta.as_indexed().at(0).as_indexed().at(1).as_map().at(k0.view());
    CHECK(a_entry.compare(b_entry) == std::partial_ordering::unordered);
    CHECK(a_entry.compare(a_entry) == std::partial_ordering::equivalent);

    TSInput             outer_b_eq{outer_builder};
    TSOutput            other_producer_eq{*list};
    RecordingNotifiable obs_b_eq;
    {
        auto ob_act = outer_b_eq.view(&obs_b_eq, t2);
        auto ob_b   = ob_act.as_bundle();
        ob_b.field("items").make_active();
    }
    {
        auto ob_view  = outer_b_eq.view(nullptr, t2);
        auto ob_bund  = ob_view.as_bundle();
        auto ob_items = ob_bund.field("items");
        auto ob_list  = ob_items.as_list();
        ob_list[0].bind_output(other_producer_eq.view(t2));
    }
    set_item(other_producer_eq, 0, 10, t2);
    set_item(other_producer_eq, 1, 2, t2);
    const auto outer_b_eq_delta = outer_b_eq.view(nullptr, t2).delta_value();
    const auto b_entry_eq       = outer_b_eq_delta.as_indexed().at(0).as_indexed().at(1).as_map().at(k0.view());
    CHECK(a_entry.compare(b_entry_eq) == std::partial_ordering::equivalent);
}

TEST_CASE("Mixed-topology fixed TSL supports direct delta lookup and iteration in both orders",
          "[ts_input][delta][hgraph#2089][hgraph#2148]")
{
    using namespace hgraph;
    auto       &registry   = TypeRegistry::instance();
    const auto *integer    = registry.register_scalar<Int>("int");
    const auto *ts_int     = registry.ts(integer);
    const auto *pair_list  = registry.tsl(ts_int, 2);
    const auto *outer_list = registry.tsl(pair_list, 2);

    const auto peered_child    = TSEndpointSchema::peered(pair_list);
    const auto assembled_child = TSEndpointSchema::non_peered_list(pair_list, TSEndpointSchema::peered(ts_int));

    const auto set_scalar = [](TSOutput &out, Int val, DateTime time) {
        auto view = out.view(time);
        auto mut  = view.begin_mutation(time);
        REQUIRE(mut.copy_value_from(Value{val}.view()));
    };
    const auto set_pair_item = [](TSOutput &target, std::size_t index, Int val, DateTime time) {
        auto view = target.view(time);
        auto l    = view.as_list();
        auto mut  = l[index].begin_mutation(time);
        REQUIRE(mut.copy_value_from(Value{val}.view()));
    };

    const DateTime t0 = MIN_ST;
    const DateTime t1 = MIN_ST + MIN_TD;
    const DateTime t2 = MIN_ST + 2 * MIN_TD;
    const Value    k0{Int{0}};
    const Value    k1{Int{1}};

    for (const bool peered_first : {true, false})
    {
        const auto *root_schema = registry.tsb(
            peered_first ? "MixedFixedListRootPeeredFirst2089" : "MixedFixedListRootAssembledFirst2089",
            {{"items", outer_list}});
        const auto mixed_list_schema = peered_first
                                           ? TSEndpointSchema::non_peered(
                                                 outer_list, {peered_child, assembled_child})
                                           : TSEndpointSchema::non_peered(
                                                 outer_list, {assembled_child, peered_child});
        const auto root_endpoint = TSEndpointSchema::non_peered(root_schema, {mixed_list_schema});
        const auto &builder =
            TSInputBuilderFactory::checked_builder_for(*root_schema, root_endpoint);

        TSInput             input{builder};
        TSOutput            peered_out{*pair_list};
        TSOutput            elem0_out{*ts_int};
        TSOutput            elem1_out{*ts_int};
        RecordingNotifiable observer;

        {
            auto act  = input.view(&observer, t0);
            auto bund = act.as_bundle();
            bund.field("items").make_active();
        }
        const std::size_t peered_idx    = peered_first ? 0 : 1;
        const std::size_t assembled_idx = peered_first ? 1 : 0;
        {
            auto view      = input.view(nullptr, t0);
            auto bund      = view.as_bundle();
            auto items_v   = bund.field("items");
            auto items     = items_v.as_list();
            items[peered_idx].bind_output(peered_out.view(t0));
            auto assembled_v = items[assembled_idx];
            auto assembled   = assembled_v.as_list();
            assembled[0].bind_output(elem0_out.view(t0));
            assembled[1].bind_output(elem1_out.view(t0));
        }

        // Cycle 1: only slot 0 ticks.
        if (peered_first)
        {
            set_pair_item(peered_out, 0, 11, t0);
            set_pair_item(peered_out, 1, 22, t0);
        }
        else
        {
            set_scalar(elem0_out, 11, t0);
            set_scalar(elem1_out, 22, t0);
        }
        {
            const auto d0      = input.view(nullptr, t0).delta_value();
            const auto mod_map = d0.as_indexed().at(0).as_indexed().at(1).as_map();
            REQUIRE(mod_map.size() == 1);
            REQUIRE(mod_map.contains(k0.view()));
            CHECK_FALSE(mod_map.contains(k1.view()));
            const auto slot0_map = mod_map.at(k0.view()).as_indexed().at(1).as_map();
            CHECK(slot0_map.at(k0.view()).checked_as<Int>() == 11);
            CHECK(slot0_map.at(k1.view()).checked_as<Int>() == 22);

            std::vector<std::pair<Int, std::pair<Int, Int>>> iterated;
            for (const auto [key, val] : mod_map.entries())
            {
                const auto inner = val.as_indexed().at(1).as_map();
                iterated.emplace_back(key.checked_as<Int>(),
                                      std::pair<Int, Int>{inner.at(k0.view()).checked_as<Int>(),
                                                          inner.at(k1.view()).checked_as<Int>()});
            }
            REQUIRE(iterated.size() == 1);
            CHECK(iterated[0] == std::pair<Int, std::pair<Int, Int>>{0, {11, 22}});
        }

        // Cycle 2: only slot 1 ticks.
        if (peered_first)
        {
            set_scalar(elem0_out, 33, t1);
            set_scalar(elem1_out, 44, t1);
        }
        else
        {
            set_pair_item(peered_out, 0, 33, t1);
            set_pair_item(peered_out, 1, 44, t1);
        }
        {
            const auto d1      = input.view(nullptr, t1).delta_value();
            const auto mod_map = d1.as_indexed().at(0).as_indexed().at(1).as_map();
            REQUIRE(mod_map.size() == 1);
            CHECK_FALSE(mod_map.contains(k0.view()));
            REQUIRE(mod_map.contains(k1.view()));
            const auto slot1_map = mod_map.at(k1.view()).as_indexed().at(1).as_map();
            CHECK(slot1_map.at(k0.view()).checked_as<Int>() == 33);
            CHECK(slot1_map.at(k1.view()).checked_as<Int>() == 44);

            std::vector<std::pair<Int, std::pair<Int, Int>>> iterated;
            for (const auto [key, val] : mod_map.entries())
            {
                const auto inner = val.as_indexed().at(1).as_map();
                iterated.emplace_back(key.checked_as<Int>(),
                                      std::pair<Int, Int>{inner.at(k0.view()).checked_as<Int>(),
                                                          inner.at(k1.view()).checked_as<Int>()});
            }
            REQUIRE(iterated.size() == 1);
            CHECK(iterated[0] == std::pair<Int, std::pair<Int, Int>>{1, {33, 44}});
        }

        // Cycle 3: both slots tick and are held simultaneously by direct lookup
        // alongside entries()/values() iteration.
        set_pair_item(peered_out, 0, 55, t2);
        set_pair_item(peered_out, 1, 66, t2);
        set_scalar(elem0_out, 77, t2);
        set_scalar(elem1_out, 88, t2);
        {
            const auto d2      = input.view(nullptr, t2).delta_value();
            const auto mod_map = d2.as_indexed().at(0).as_indexed().at(1).as_map();
            REQUIRE(mod_map.size() == 2);
            const auto v0 = mod_map.at(k0.view());
            const auto v1 = mod_map.at(k1.view());
            CHECK(v0.compare(v0) == std::partial_ordering::equivalent);
            CHECK(v1.compare(v1) == std::partial_ordering::equivalent);
            const auto m0 = v0.as_indexed().at(1).as_map();
            const auto m1 = v1.as_indexed().at(1).as_map();
            CHECK(m0.at(k0.view()).checked_as<Int>() == (peered_first ? 55 : 77));
            CHECK(m0.at(k1.view()).checked_as<Int>() == (peered_first ? 66 : 88));
            CHECK(m1.at(k0.view()).checked_as<Int>() == (peered_first ? 77 : 55));
            CHECK(m1.at(k1.view()).checked_as<Int>() == (peered_first ? 88 : 66));

            std::vector<std::pair<Int, Int>> iter_vals;
            for (const auto val : mod_map.values())
            {
                const auto inner = val.as_indexed().at(1).as_map();
                iter_vals.emplace_back(inner.at(k0.view()).checked_as<Int>(),
                                       inner.at(k1.view()).checked_as<Int>());
            }
            REQUIRE(iter_vals.size() == 2);
            CHECK(iter_vals[0] == (peered_first ? std::pair<Int, Int>{55, 66} : std::pair<Int, Int>{77, 88}));
            CHECK(iter_vals[1] == (peered_first ? std::pair<Int, Int>{77, 88} : std::pair<Int, Int>{55, 66}));

            const auto metrics = input.dynamic_storage_metrics();
            CHECK(metrics.live_bytes > 0);
            CHECK(metrics.reserved_bytes >= metrics.live_bytes);
        }
    }
}

namespace
{
    using MixedValues = std::vector<hgraph::Int>;

    // Writes ``value`` into a local (input-owned) child through its own TSData
    // ops and bubbles the modification to the parent, as the input's owner would.
    void write_local_child(hgraph::TSInputView &slot, const hgraph::ValueView &value, hgraph::DateTime time)
    {
        using namespace hgraph;
        auto       &data = slot.data_view();
        const auto &ops  = data.ops();
        REQUIRE(ops.copy_value_from_impl(ops.context, const_cast<void *>(data.data()), value, time));
        auto *tracking = ops.mutable_tracking_impl(ops.context, const_cast<void *>(data.data()));
        REQUIRE(tracking != nullptr);
        if (tracking->record_modified(time)) { data.parent_link().notify_child_modified(time); }
    }

    // A fixed TSL whose slot ``peered`` is peered to one output and whose
    // other slot has ``other`` as its endpoint topology. Direct lookup
    // (MapView::at) and iteration of the parent's modified map must return
    // the same view of each slot's own delta in every cycle (hgraph#2148).
    // ``write_other`` may be ``nullptr`` when the other topology cannot be
    // ticked from outside the runtime; only the peered slot then ticks.
    template <typename BindOther, typename WritePeered, typename WriteOther, typename Read>
    void check_mixed_topology_direct_lookup(std::string_view                     name,
                                            const hgraph::TSValueTypeMetaData   *child,
                                            const hgraph::TSEndpointSchema      &other,
                                            BindOther                            bind_other,
                                            WritePeered                          write_peered,
                                            WriteOther                           write_other,
                                            Read                                 read)
    {
        using namespace hgraph;
        auto       &registry   = TypeRegistry::instance();
        const auto *outer_list = registry.tsl(child, 2);
        const Value    k2{Int{2}};

        for (const bool peered_first : {true, false})
        {
            CAPTURE(name, peered_first);
            // Outputs the other slot reads outlive one order; keep time moving forward.
            const DateTime t0 = MIN_ST + (peered_first ? 0 : 3) * MIN_TD;
            const DateTime t1 = t0 + MIN_TD;
            const DateTime t2 = t0 + 2 * MIN_TD;
            const auto *root_schema = registry.tsb(
                std::string{"MixedTopology2148"}.append(name).append(peered_first ? "PeeredFirst" : "OtherFirst"),
                {{"items", outer_list}});
            const auto peered      = TSEndpointSchema::peered(child);
            const auto list_schema = peered_first ? TSEndpointSchema::non_peered(outer_list, {peered, other})
                                                  : TSEndpointSchema::non_peered(outer_list, {other, peered});
            const auto  root_endpoint = TSEndpointSchema::non_peered(root_schema, {list_schema});
            const auto &builder       = TSInputBuilderFactory::checked_builder_for(*root_schema, root_endpoint);

            TSInput             input{builder};
            TSOutput            peered_out{*child};
            RecordingNotifiable observer;
            const std::size_t   peered_idx = peered_first ? 0 : 1;
            const std::size_t   other_idx  = peered_first ? 1 : 0;
            const auto          slot       = [&](std::size_t index, DateTime time) {
                auto view  = input.view(nullptr, time);
                auto bund  = view.as_bundle();
                auto items = bund.field("items");
                auto list  = items.as_list();
                return list[index];
            };
            {
                auto act  = input.view(&observer, t0);
                auto bund = act.as_bundle();
                bund.field("items").make_active();
            }
            slot(peered_idx, t0).bind_output(peered_out.view(t0));
            bind_other(slot(other_idx, t0), t0);

            // Each cycle: which slots tick, with which pair of values.
            struct Cycle
            {
                DateTime                          time;
                std::optional<std::pair<Int, Int>> peered;
                std::optional<std::pair<Int, Int>> other;
            };
            const std::array cycles{
                // Only slot 0 ticks, then only slot 1, then both.
                peered_first ? Cycle{t0, std::pair<Int, Int>{11, 22}, std::nullopt}
                             : Cycle{t0, std::nullopt, std::pair<Int, Int>{11, 22}},
                peered_first ? Cycle{t1, std::nullopt, std::pair<Int, Int>{33, 44}}
                             : Cycle{t1, std::pair<Int, Int>{33, 44}, std::nullopt},
                Cycle{t2, std::pair<Int, Int>{55, 66}, std::pair<Int, Int>{77, 88}},
            };
            for (const auto &cycle : cycles)
            {
                CAPTURE(cycle.time);
                if (cycle.peered) { write_peered(peered_out, cycle.peered->first, cycle.peered->second, cycle.time); }
                std::array<std::optional<std::pair<Int, Int>>, 2> expected{};
                expected[peered_idx] = cycle.peered;
                if constexpr (!std::is_null_pointer_v<WriteOther>)
                {
                    if (cycle.other)
                    {
                        write_other(slot(other_idx, cycle.time), cycle.other->first, cycle.other->second, cycle.time);
                        expected[other_idx] = cycle.other;
                    }
                }
                if (!expected[0] && !expected[1]) { continue; }

                const auto delta   = input.view(nullptr, cycle.time).delta_value();
                const auto mod_map = delta.as_indexed().at(0).as_indexed().at(1).as_map();
                REQUIRE(mod_map.size() == static_cast<std::size_t>(expected[0].has_value() + expected[1].has_value()));
                CHECK_FALSE(mod_map.contains(k2.view()));
                CHECK_THROWS_AS(mod_map.at(k2.view()), std::out_of_range);

                // Hold every direct lookup at once: a later lookup must not
                // disturb what an earlier one returned.
                std::array<std::optional<ValueView>, 2> looked_up{};
                for (std::size_t index = 0; index < 2; ++index)
                {
                    const Value key{static_cast<Int>(index)};
                    if (!expected[index])
                    {
                        CHECK_FALSE(mod_map.contains(key.view()));
                        CHECK_THROWS_AS(mod_map.at(key.view()), std::out_of_range);
                        continue;
                    }
                    REQUIRE(mod_map.contains(key.view()));
                    const auto found = mod_map.at(key.view());
                    looked_up[index].emplace(found.binding(), found.data());
                }
                for (std::size_t index = 0; index < 2; ++index)
                {
                    if (!expected[index]) { continue; }
                    CAPTURE(index);
                    CHECK(read(*looked_up[index]) == MixedValues{expected[index]->first, expected[index]->second});
                }

                // Iteration yields the very same view (binding and memory)
                // for each slot: the lookup owns and copies nothing.
                std::size_t iterated = 0;
                for (const auto [key, value] : mod_map.entries())
                {
                    const auto index = static_cast<std::size_t>(key.template checked_as<Int>());
                    REQUIRE(index < 2);
                    REQUIRE(expected[index].has_value());
                    CHECK(value.binding() == looked_up[index]->binding());
                    CHECK(value.data() == looked_up[index]->data());
                    CHECK(read(value) == MixedValues{expected[index]->first, expected[index]->second});
                    ++iterated;
                }
                CHECK(iterated == mod_map.size());
            }
        }
    }
}  // namespace

TEST_CASE("Mixed-topology fixed TSL direct delta lookup reads each slot through its own binding",
          "[ts_input][delta][hgraph#2148]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<Int>("int");
    const auto *ts_int   = registry.ts(integer);
    const Value k0{Int{0}};
    const Value k1{Int{1}};

    const auto set_int = [](TSOutput &out, Int value, DateTime time) {
        REQUIRE(out.view(time).begin_mutation(time).copy_value_from(Value{value}.view()));
    };
    const auto pair_of = [&](const ValueView &first, const ValueView &second) {
        return MixedValues{first.checked_as<Int>(), second.checked_as<Int>()};
    };

    SECTION("list child: peered and assembled slots")
    {
        const auto *child = registry.tsl(ts_int, 2);
        TSOutput    elem0{*ts_int};
        TSOutput    elem1{*ts_int};
        check_mixed_topology_direct_lookup(
            "List", child, TSEndpointSchema::non_peered_list(child, TSEndpointSchema::peered(ts_int)),
            [&](TSInputView slot, DateTime time) {
                auto list = slot.as_list();
                list[0].bind_output(elem0.view(time));
                list[1].bind_output(elem1.view(time));
            },
            [](TSOutput &out, Int first, Int second, DateTime time) {
                auto view = out.view(time);
                auto list = view.as_list();
                REQUIRE(list[0].begin_mutation(time).copy_value_from(Value{first}.view()));
                REQUIRE(list[1].begin_mutation(time).copy_value_from(Value{second}.view()));
            },
            [&](TSInputView, Int first, Int second, DateTime time) {
                set_int(elem0, first, time);
                set_int(elem1, second, time);
            },
            [&](const ValueView &delta) {
                const auto modified = delta.as_indexed().at(1).as_map();
                return pair_of(modified.at(k0.view()), modified.at(k1.view()));
            });
    }

    SECTION("bundle child: peered and assembled slots")
    {
        const auto *child = registry.tsb("MixedTopology2148Pair", {{"a", ts_int}, {"b", ts_int}});
        TSOutput    field_a{*ts_int};
        TSOutput    field_b{*ts_int};
        check_mixed_topology_direct_lookup(
            "Bundle", child,
            TSEndpointSchema::non_peered(child, {TSEndpointSchema::peered(ts_int), TSEndpointSchema::peered(ts_int)}),
            [&](TSInputView slot, DateTime time) {
                auto bundle = slot.as_bundle();
                bundle.field("a").bind_output(field_a.view(time));
                bundle.field("b").bind_output(field_b.view(time));
            },
            [](TSOutput &out, Int first, Int second, DateTime time) {
                auto view   = out.view(time);
                auto bundle = view.as_bundle();
                REQUIRE(bundle.field("a").begin_mutation(time).copy_value_from(Value{first}.view()));
                REQUIRE(bundle.field("b").begin_mutation(time).copy_value_from(Value{second}.view()));
            },
            [&](TSInputView, Int first, Int second, DateTime time) {
                set_int(field_a, first, time);
                set_int(field_b, second, time);
            },
            [&](const ValueView &delta) {
                const auto fields = delta.as_indexed();
                return pair_of(fields.at(0), fields.at(1));
            });
    }

    SECTION("set child: peered and local slots")
    {
        const auto *child = registry.tss(integer);
        const auto  write_set = [](TSOutput &out, Int first, Int second, DateTime time) {
            auto view     = out.view(time);
            auto mutation = view.as_set().begin_mutation(time);
            mutation.clear();
            REQUIRE(mutation.add(Value{first}.view()));
            REQUIRE(mutation.add(Value{second}.view()));
        };
        TSOutput source{*child};
        check_mixed_topology_direct_lookup(
            "Set", child, TSEndpointSchema::local(child), [](TSInputView, DateTime) {}, write_set,
            [&](TSInputView slot, Int first, Int second, DateTime time) {
                write_set(source, first, second, time);
                write_local_child(slot, source.view(time).value(), time);
            },
            [](const ValueView &delta) {
                MixedValues added;
                const auto fields = delta.as_indexed();
                const auto set    = fields.at(0).as_set();
                for (const auto member : set) { added.push_back(member.checked_as<Int>()); }
                std::ranges::sort(added);
                return added;
            });
    }

    SECTION("dictionary child: peered and local slots, peered slot ticks")
    {
        const auto *child = registry.tsd(integer, ts_int);
        const auto  write_dict = [&](TSOutput &out, Int first, Int second, DateTime time) {
            auto view     = out.view(time);
            auto mutation = view.as_dict().begin_mutation(time);
            mutation.set(k0.view(), Value{first}.view());
            mutation.set(k1.view(), Value{second}.view());
        };
        // An input-owned dictionary has no write path from outside the
        // runtime, so only the peered slot ticks. With the local slot first,
        // slot 0's binding is the local layout and the peered slot must
        // still be read through its own.
        check_mixed_topology_direct_lookup(
            "Dict", child, TSEndpointSchema::local(child), [](TSInputView, DateTime) {}, write_dict,
            nullptr,
            [&](const ValueView &delta) {
                const auto modified = delta.as_indexed().at(1).as_map();
                return pair_of(modified.at(k0.view()), modified.at(k1.view()));
            });
    }
}

TEST_CASE("an active dictionary key reads the producer an interior forwarding link now follows",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto *holder   = registry.tsb("InteriorBookHolder", {{"book", dict}});
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value seven{7}, eight{8};

    TSOutput   first{dict}, reversed{dict}, lacking{dict};
    TSOutput   assembled{TSEndpointSchema::non_peered(holder, {TSEndpointSchema::peered(dict)})};
    const auto put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        const Value stored{value};
        auto        view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    put(first, at(0), seven, 70);
    put(first, at(0), eight, 80);
    put(reversed, at(0), eight, 81);
    put(reversed, at(0), seven, 71);
    put(lacking, at(0), eight, 85);

    const auto repoint = [&](TSOutput &target, int step, bool initial) {
        auto view   = assembled.view(at(step));
        auto bundle = view.as_bundle();
        auto book   = bundle.field("book");
        if (initial) { book.bind_forwarding_target(target.view(at(step))); }
        else { book.bind_forwarding_target_sampled(target.view(at(step))); }
    };
    repoint(first, 0, true);

    RecordingNotifiable recorder;
    TSInput input{TSInputBuilderFactory::checked_builder_for(*holder, TSEndpointSchema::peered(holder))};
    input.view().bind_output(assembled.view());

    auto root   = input.view(&recorder, at(0));
    auto fields = root.as_bundle();
    auto book   = fields.field("book");
    auto items  = book.as_dict();
    auto held   = items.at(seven.view());
    held.make_active();

    // A held view and a fresh lookup must agree on what the bound producer
    // holds; the outer trie follows this link through a watch (hgraph#2264).
    const auto require_value = [&](int step, std::optional<int> expected) {
        auto current        = input.view(&recorder, at(step));
        auto current_fields = current.as_bundle();
        auto current_book   = current_fields.field("book");
        auto current_items  = current_book.as_dict();
        auto fresh          = current_items.at(seven.view());
        auto retained       = held.borrowed_ref(at(step));
        if (!expected.has_value())
        {
            CHECK_FALSE(retained.valid());
            CHECK_FALSE(fresh.valid());
            return;
        }
        REQUIRE(retained.valid());
        REQUIRE(fresh.valid());
        CHECK(retained.value().checked_as<int>() == *expected);
        CHECK(fresh.value().checked_as<int>() == *expected);
    };

    require_value(0, 70);
    repoint(reversed, 1, false);
    require_value(1, 71);
    put(reversed, at(2), seven, 72);
    require_value(2, 72);
    // Activating again keeps reading by key.
    held.make_passive();
    held.make_active();
    require_value(2, 72);
    repoint(lacking, 3, false);
    require_value(3, std::nullopt);
    repoint(first, 4, false);
    require_value(4, 70);
}

namespace
{
    // hgraph#2264: inputs bound to an assembled output, one part of which is a
    // forwarding link that moves on its own.
    struct InteriorMoveFixture
    {
        hgraph::TypeRegistry               &registry{hgraph::TypeRegistry::instance()};
        const hgraph::TSValueTypeMetaData *integer{registry.ts(registry.register_scalar<int>("int32"))};
        const hgraph::TSValueTypeMetaData *dict{registry.tsd(registry.register_scalar<int>("int32"), integer)};
        hgraph::Value                       seven{7}, eight{8};
        RecordingNotifiable                 recorder{};

        static hgraph::DateTime at(int step) { return hgraph::MIN_ST + step * hgraph::MIN_TD; }

        static void put(hgraph::TSOutput &out, int step, const hgraph::Value &key, int value)
        {
            const hgraph::Value stored{value};
            auto                view = out.view(at(step));
            view.as_dict().begin_mutation(at(step)).set(key.view(), stored.view());
        }

        static hgraph::TSOutputView field(hgraph::TSOutput &out, const char *name, int step)
        {
            const auto view   = out.view(at(step));
            const auto fields = view.as_bundle();
            return fields.field(name);
        }

        // The steps of the wakes since the last call, without repeats.
        std::vector<int> wakes()
        {
            std::vector<int> steps;
            for (const auto time : std::exchange(recorder.notified, {}))
            {
                const int step = static_cast<int>((time - hgraph::MIN_ST) / hgraph::MIN_TD);
                if (steps.empty() || steps.back() != step) { steps.push_back(step); }
            }
            return steps;
        }
    };
}  // namespace

TEST_CASE("a move of an interior forwarding dictionary reaches the outer input's active paths",
          "[ts][input][interior-move]")
{
    using namespace hgraph;
    using Steps = std::vector<int>;
    InteriorMoveFixture f;
    const auto          at     = InteriorMoveFixture::at;
    const auto         *holder = f.registry.tsb("InteriorMoveHolder", {{"book", f.dict}, {"other", f.integer}});

    TSOutput a{f.dict}, b{f.dict}, lacking{f.dict};
    TSOutput assembled{TSEndpointSchema::non_peered(
        holder, {TSEndpointSchema::peered(f.dict), TSEndpointSchema::local(f.integer)})};
    f.put(a, 0, f.seven, 70);
    f.put(a, 0, f.eight, 80);
    f.put(b, 0, f.eight, 81);
    f.put(b, 0, f.seven, 71);
    f.put(lacking, 0, f.eight, 85);
    const auto repoint = [&](TSOutput &target, int step) {
        InteriorMoveFixture::field(assembled, "book", step).bind_forwarding_target_sampled(target.view(at(step)));
    };
    InteriorMoveFixture::field(assembled, "book", 0).bind_forwarding_target(a.view(at(0)));

    TSInput input{TSInputBuilderFactory::checked_builder_for(*holder, TSEndpointSchema::peered(holder))};
    input.view().bind_output(assembled.view());
    auto root   = input.view(&f.recorder, at(0));
    auto fields = root.as_bundle();
    auto book   = fields.field("book");

    SECTION("an active key")
    {
        auto items = book.as_dict();
        auto held  = items.at(f.seven.view());
        held.make_active();
        const auto value = [&](int step) -> std::optional<int> {
            auto view = held.borrowed_ref(at(step));
            return view.valid() ? std::optional{view.value().checked_as<int>()} : std::nullopt;
        };
        f.put(a, 1, f.seven, 72);
        CHECK(f.wakes() == Steps{1});

        repoint(b, 2);
        CHECK(f.wakes() == Steps{2});
        CHECK(held.borrowed_ref(at(2)).modified());
        CHECK(value(2) == 71);
        f.put(a, 3, f.seven, 73);
        CHECK(f.wakes().empty());
        f.put(b, 4, f.eight, 82);
        CHECK(f.wakes().empty());
        f.put(b, 5, f.seven, 74);
        CHECK(f.wakes() == Steps{5});
        CHECK(value(5) == 74);

        // The key is gone, so the path reads invalid until it arrives.
        repoint(lacking, 6);
        CHECK(f.wakes() == Steps{6});
        CHECK(value(6) == std::nullopt);
        f.put(b, 7, f.seven, 75);
        CHECK(f.wakes().empty());
        f.put(lacking, 8, f.seven, 90);
        CHECK(f.wakes() == Steps{8});
        CHECK(value(8) == 90);
        f.put(lacking, 9, f.seven, 91);
        CHECK(f.wakes() == Steps{9});

        // No producer, then one again.
        InteriorMoveFixture::field(assembled, "book", 10).clear_forwarding_target_sampled();
        CHECK(f.wakes() == Steps{10});
        CHECK(value(10) == std::nullopt);
        f.put(lacking, 11, f.seven, 92);
        CHECK(f.wakes().empty());
        repoint(a, 12);
        CHECK(f.wakes() == Steps{12});
        CHECK(value(12) == 73);

        held.make_passive();
        repoint(b, 13);
        CHECK(f.wakes().empty());
    }
    SECTION("a move back in the same cycle")
    {
        auto items = book.as_dict();
        auto held  = items.at(f.seven.view());
        held.make_active();
        repoint(b, 1);
        repoint(a, 1);
        static_cast<void>(f.wakes());
        CHECK_FALSE(held.borrowed_ref(at(1)).modified());
        f.put(b, 2, f.seven, 74);
        CHECK(f.wakes().empty());
        f.put(a, 3, f.seven, 75);
        CHECK(f.wakes() == Steps{3});
    }
    SECTION("every active key moves, a passive one does not wake")
    {
        auto items = book.as_dict();
        auto held7 = items.at(f.seven.view());
        auto held8 = items.at(f.eight.view());
        held7.make_active();
        held8.make_active();
        repoint(b, 1);
        CHECK(f.wakes() == Steps{1});
        held7.make_passive();
        f.put(b, 2, f.seven, 74);
        CHECK(f.wakes().empty());
        f.put(b, 3, f.eight, 84);
        CHECK(f.wakes() == Steps{3});
        f.put(a, 4, f.eight, 85);
        CHECK(f.wakes().empty());
    }
    SECTION("the key set")
    {
        book.make_structural_active();
        repoint(lacking, 1);
        CHECK(f.wakes() == Steps{1});
        f.put(a, 2, Value{9}, 90);
        CHECK(f.wakes().empty());
        f.put(lacking, 3, f.seven, 91);
        CHECK(f.wakes() == Steps{3});
    }
}

TEST_CASE("a move of nested interior links reaches a path below both", "[ts][input][interior-move]")
{
    using namespace hgraph;
    using Steps = std::vector<int>;
    InteriorMoveFixture f;
    const auto          at    = InteriorMoveFixture::at;
    const auto         *inner = f.registry.tsb("InteriorMoveInner", {{"price", f.integer}, {"book", f.dict}});
    const auto         *outer = f.registry.tsb("InteriorMoveOuter", {{"inner", inner}});
    const auto          set   = [&](TSOutput &out, int step, int value) {
        const Value stored{value};
        REQUIRE(out.view(at(step)).begin_mutation(at(step)).copy_value_from(stored.view()));
    };

    const auto inner_links =
        TSEndpointSchema::non_peered(inner, {TSEndpointSchema::peered(f.integer), TSEndpointSchema::peered(f.dict)});
    TSOutput price_a{f.integer}, price_b{f.integer}, book_a{f.dict}, book_b{f.dict};
    TSOutput part_a{inner_links}, part_b{inner_links};
    TSOutput assembled{TSEndpointSchema::non_peered(outer, {TSEndpointSchema::peered(inner)})};
    set(price_a, 0, 1);
    set(price_b, 0, 2);
    f.put(book_a, 0, f.seven, 70);
    f.put(book_b, 0, f.seven, 71);
    const auto field = &InteriorMoveFixture::field;
    field(part_a, "price", 0).bind_forwarding_target(price_a.view(at(0)));
    field(part_a, "book", 0).bind_forwarding_target(book_a.view(at(0)));
    field(part_b, "price", 0).bind_forwarding_target(price_b.view(at(0)));
    field(part_b, "book", 0).bind_forwarding_target(book_b.view(at(0)));
    field(assembled, "inner", 0).bind_forwarding_target(part_a.view(at(0)));

    TSInput input{TSInputBuilderFactory::checked_builder_for(*outer, TSEndpointSchema::peered(outer))};
    input.view().bind_output(assembled.view());
    auto root   = input.view(&f.recorder, at(0));
    auto fields = root.as_bundle();
    auto part   = fields.field("inner");
    auto parts  = part.as_bundle();
    auto price  = parts.field("price");
    auto book   = parts.field("book");
    auto items  = book.as_dict();
    auto held   = items.at(f.seven.view());

    SECTION("a bundle field")
    {
        price.make_active();
        field(assembled, "inner", 1).bind_forwarding_target_sampled(part_b.view(at(1)));
        CHECK(f.wakes() == Steps{1});
        CHECK(price.borrowed_ref(at(1)).value().checked_as<int>() == 2);
        set(price_a, 2, 3);
        CHECK(f.wakes().empty());
        set(price_b, 3, 4);
        CHECK(f.wakes() == Steps{3});
        CHECK(price.borrowed_ref(at(3)).value().checked_as<int>() == 4);
    }
    const auto old_book_watched = [&] {
        auto *link = detail::mutable_target_link_storage(field(part_a, "book", 0).data_view());
        REQUIRE(link != nullptr);
        return !link->structural_ops().followers_list(*link).empty();
    };
    SECTION("an active book with a passive key stops following the detached part")
    {
        book.make_active();
        held.make_active();
        REQUIRE(old_book_watched());
        held.make_passive();
        CHECK_FALSE(old_book_watched());
        field(assembled, "inner", 1).bind_forwarding_target_sampled(part_b.view(at(1)));
        CHECK(f.wakes() == Steps{1});
        field(part_a, "book", 2).bind_forwarding_target_sampled(book_b.view(at(2)));
        CHECK(f.wakes().empty());
        f.put(book_b, 3, f.seven, 73);
        CHECK(f.wakes() == Steps{3});
    }
    SECTION("clearing the outer link detaches the old book until the path is reachable again")
    {
        held.make_active();
        REQUIRE(old_book_watched());
        field(assembled, "inner", 1).clear_forwarding_target_sampled();
        CHECK_FALSE(old_book_watched());
        CHECK(f.wakes() == Steps{1});
        field(part_a, "book", 2).bind_forwarding_target_sampled(book_b.view(at(2)));
        CHECK(f.wakes().empty());
        field(assembled, "inner", 3).bind_forwarding_target_sampled(part_b.view(at(3)));
        CHECK(f.wakes() == Steps{3});
        field(part_b, "book", 4).bind_forwarding_target_sampled(book_a.view(at(4)));
        CHECK(f.wakes() == Steps{4});
        CHECK(held.borrowed_ref(at(4)).value().checked_as<int>() == 70);
    }
    SECTION("a key below two links")
    {
        held.make_active();
        field(part_a, "book", 1).bind_forwarding_target_sampled(book_b.view(at(1)));
        CHECK(f.wakes() == Steps{1});
        CHECK(held.borrowed_ref(at(1)).value().checked_as<int>() == 71);
        field(part_a, "book", 2).bind_forwarding_target_sampled(book_a.view(at(2)));
        CHECK(f.wakes() == Steps{2});
        field(assembled, "inner", 3).bind_forwarding_target_sampled(part_b.view(at(3)));
        CHECK(f.wakes() == Steps{3});
        CHECK(held.borrowed_ref(at(3)).value().checked_as<int>() == 71);
        // The old part's link is no longer on the path; the new one's is.
        field(part_a, "book", 4).bind_forwarding_target_sampled(book_b.view(at(4)));
        CHECK(f.wakes().empty());
        field(part_b, "book", 5).bind_forwarding_target_sampled(book_a.view(at(5)));
        CHECK(f.wakes() == Steps{5});
        f.put(book_a, 6, f.seven, 76);
        CHECK(f.wakes() == Steps{6});
        CHECK(held.borrowed_ref(at(6)).value().checked_as<int>() == 76);
        f.put(book_b, 7, f.seven, 77);
        CHECK(f.wakes().empty());
    }
}

TEST_CASE("an interior link and the input that watches it can end in either order", "[ts][input][interior-move]")
{
    using namespace hgraph;
    using Steps = std::vector<int>;
    InteriorMoveFixture f;
    const auto          at       = InteriorMoveFixture::at;
    const auto         *holder   = f.registry.tsb("InteriorMoveLifetime", {{"book", f.dict}});
    const auto          endpoint = TSEndpointSchema::non_peered(holder, {TSEndpointSchema::peered(f.dict)});
    TSOutput            a{f.dict}, b{f.dict};
    f.put(a, 0, f.seven, 70);
    f.put(b, 0, f.seven, 71);
    auto assembled = std::make_unique<TSOutput>(endpoint);
    InteriorMoveFixture::field(*assembled, "book", 0).bind_forwarding_target(a.view(at(0)));
    const auto repoint = [&](TSOutput &target, int step) {
        InteriorMoveFixture::field(*assembled, "book", step).bind_forwarding_target_sampled(target.view(at(step)));
    };
    auto input = std::make_unique<TSInput>(
        TSInputBuilderFactory::checked_builder_for(*holder, TSEndpointSchema::peered(holder)));
    input->view().bind_output(assembled->view());
    const auto activate = [&](TSInput &in) {
        auto root   = in.view(&f.recorder, at(0));
        auto fields = root.as_bundle();
        auto book   = fields.field("book");
        auto items  = book.as_dict();
        items.at(f.seven.view()).make_active();
    };
    activate(*input);

    SECTION("the assembled output first")
    {
        assembled.reset();
        static_cast<void>(f.wakes());
        f.put(a, 1, f.seven, 72);
        CHECK(f.wakes().empty());
        CHECK(a.data_view().observer_count() == 0);
    }
    SECTION("the input first")
    {
        input.reset();
        repoint(b, 1);
        f.put(b, 2, f.seven, 72);
        CHECK(f.wakes().empty());
    }
    SECTION("the producer first")
    {
        auto brief = std::make_unique<TSOutput>(f.dict);
        f.put(*brief, 1, f.seven, 73);
        repoint(*brief, 1);
        CHECK(f.wakes() == Steps{1});
        brief.reset();
        static_cast<void>(f.wakes());
        repoint(b, 2);
        CHECK(f.wakes() == Steps{2});
        f.put(b, 3, f.seven, 74);
        CHECK(f.wakes() == Steps{3});
    }
    SECTION("the input rebinds to another assembled output")
    {
        TSOutput other{endpoint};
        InteriorMoveFixture::field(other, "book", 1).bind_forwarding_target(b.view(at(1)));
        input->view(&f.recorder, at(1)).bind_output(other.view(at(1)));
        static_cast<void>(f.wakes());
        repoint(b, 2);
        CHECK(f.wakes().empty());
        InteriorMoveFixture::field(other, "book", 3).bind_forwarding_target_sampled(a.view(at(3)));
        CHECK(f.wakes() == Steps{3});
        f.put(a, 4, f.seven, 75);
        CHECK(f.wakes() == Steps{4});
    }
    SECTION("the input moves")
    {
        TSInput moved{std::move(*input)};
        input.reset();
        repoint(b, 1);
        CHECK(f.wakes() == Steps{1});
        f.put(b, 2, f.seven, 72);
        CHECK(f.wakes() == Steps{2});
    }
}

TEST_CASE("an awaited dictionary key is delivered when another key is written first in its cycle",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value seven{7}, eight{8}, nine{9}, ten{10};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        const Value stored{value};
        auto        view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    const auto erase = [](TSOutput &out, DateTime time, const Value &key) {
        auto view = out.view(time);
        REQUIRE(view.as_dict().begin_mutation(time).erase(key.view()));
    };

    TSOutput                first{dict};
    std::optional<TSOutput> owned_sparse{std::in_place, dict};
    TSOutput               &sparse = *owned_sparse;
    put(first, at(0), seven, 70);
    put(sparse, at(0), eight, 81);

    RecordingNotifiable recorder;
    TSInput input{TSInputBuilderFactory::checked_builder_for(*dict, TSEndpointSchema::peered(dict))};
    input.view().bind_output(first.view(at(0)));
    auto root  = input.view(&recorder, at(0));
    auto items = root.as_dict();
    auto held  = items.at(seven.view());
    held.make_active();

    input.view(&recorder, at(1)).bind_output(sparse.view(at(1)));
    recorder.notified.clear();

    // Key 7 is written once, after another key, and never again.
    put(sparse, at(2), nine, 91);
    put(sparse, at(2), seven, 71);
    REQUIRE(recorder.notified == std::vector<DateTime>{at(2)});
    auto arrived = held.borrowed_ref(at(2));
    REQUIRE(arrived.valid());
    CHECK(arrived.modified());
    CHECK(arrived.value().checked_as<int>() == 71);

    // The same after the key is removed and its slot released.
    erase(sparse, at(3), seven);
    recorder.notified.clear();
    put(sparse, at(5), ten, 101);
    put(sparse, at(5), seven, 72);
    REQUIRE(recorder.notified == std::vector<DateTime>{at(5)});
    CHECK(held.borrowed_ref(at(5)).value().checked_as<int>() == 72);

    // A path made passive while it waits releases its watch.
    erase(sparse, at(6), seven);
    put(sparse, at(7), nine, 93);
    held.make_passive();
    recorder.notified.clear();
    put(sparse, at(8), ten, 102);
    put(sparse, at(8), seven, 73);
    CHECK(recorder.notified.empty());

    // A watch outstanding at unbind and at destruction is released too.
    erase(sparse, at(9), seven);
    put(sparse, at(10), nine, 94);
    held.make_active();
    input.view(&recorder, at(11)).bind_output(first.view(at(11)));
    input.view(&recorder, at(12)).bind_output(sparse.view(at(12)));
    // So is one whose producer is destroyed first.
    owned_sparse.reset();
}

TEST_CASE("a passive dictionary view or route keeps its key while another key is read",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value seven{7}, eight{8}, nine{9};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        const Value stored{value};
        auto        view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };

    TSOutput forward{dict}, reversed{dict}, lacking{dict}, relay{endpoint};
    put(forward, at(0), seven, 70);
    put(forward, at(0), eight, 80);
    put(reversed, at(0), eight, 81);
    put(reversed, at(0), seven, 71);
    put(lacking, at(0), nine, 90);
    relay.view().bind_forwarding_target(forward.view());

    RecordingNotifiable recorder;
    TSInput             input{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    input.view().bind_output(relay.view());

    auto root  = input.view(&recorder, at(0));
    auto items = root.as_dict();
    CHECK(items.at(seven.view()).value().checked_as<int>() == 70);

    SECTION("two passive views after a move to a reordered producer")
    {
        relay.view(at(1)).bind_forwarding_target_sampled(reversed.view(at(1)));
        auto now        = input.view(&recorder, at(1));
        auto now_items  = now.as_dict();
        auto seventh    = now_items.at(seven.view());
        auto eighth     = now_items.at(eight.view());
        CHECK(seventh.value().checked_as<int>() == 71);
        CHECK(eighth.value().checked_as<int>() == 81);
        seventh.make_active();
        recorder.notified.clear();
        put(reversed, at(2), eight, 82);
        CHECK(recorder.notified.empty());
        put(reversed, at(3), seven, 72);
        CHECK(recorder.notified == std::vector<DateTime>{at(3)});
    }
    SECTION("two passive views after a slot is reused on one producer")
    {
        {
            auto view = forward.view(at(1));
            REQUIRE(view.as_dict().begin_mutation(at(1)).erase(seven.view()));
        }
        put(forward, at(2), nine, 92);
        put(forward, at(3), seven, 73);
        auto now       = input.view(&recorder, at(3));
        auto now_items = now.as_dict();
        auto seventh   = now_items.at(seven.view());
        auto ninth     = now_items.at(nine.view());
        CHECK(seventh.value().checked_as<int>() == 73);
        CHECK(ninth.value().checked_as<int>() == 92);
    }
    SECTION("a prepared route across a read of another key on its slot")
    {
        const auto route = items.at(seven.view()).prepare_reference_route();
        relay.view(at(1)).bind_forwarding_target_sampled(lacking.view(at(1)));
        auto away       = input.view(&recorder, at(1));
        auto away_items = away.as_dict();
        CHECK(away_items.at(nine.view()).value().checked_as<int>() == 90);
        relay.view(at(2)).bind_forwarding_target_sampled(forward.view(at(2)));
        auto source = forward.view(at(2));
        const TimeSeriesReference selected{source.as_dict().at(seven.view())};
        CHECK(route.read(at(2)) == selected);
    }
}

TEST_CASE("a dictionary child is released by key after the producer lost the key",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value seven{7}, eight{8};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        const Value stored{value};
        auto        view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };

    TSOutput first{dict}, sparse{dict}, relay{endpoint};
    put(first, at(0), seven, 70);
    put(sparse, at(0), eight, 81);
    relay.view().bind_forwarding_target(first.view());

    RecordingNotifiable recorder;
    TSInput             input{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    input.view().bind_output(relay.view());
    auto root  = input.view(&recorder, at(0));
    auto items = root.as_dict();
    auto held  = items.at(seven.view());
    held.make_active();

    relay.view(at(1)).bind_forwarding_target_sampled(sparse.view(at(1)));
    auto away       = input.view(&recorder, at(1));
    auto away_items = away.as_dict();
    away_items.make_passive_at(seven.view());
    CHECK_FALSE(held.active());

    recorder.notified.clear();
    put(sparse, at(2), seven, 72);
    relay.view(at(3)).bind_forwarding_target_sampled(first.view(at(3)));
    put(first, at(4), seven, 74);
    CHECK(recorder.notified.empty());
}

TEST_CASE("a retry for a growing list leaves a removed dictionary key readable",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto *list     = registry.tsl(dict);
    const auto  endpoint = TSEndpointSchema::peered(list);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value seven{7};
    const auto  put = [](TSOutput &out, DateTime time, std::size_t position, const Value &key, int value) {
        const Value stored{value};
        auto        view  = out.view(time);
        auto        items = view.as_list();
        items.resize(std::max<std::size_t>(position + 1, items.size()));
        auto element = items[position];
        auto entries = element.as_dict();
        entries.begin_mutation(time).set(key.view(), stored.view());
    };

    TSOutput wide{list}, narrow{list}, relay{endpoint};
    put(wide, at(0), 0, seven, 70);
    put(wide, at(0), 1, seven, 80);
    put(narrow, at(0), 0, seven, 30);
    relay.view().bind_forwarding_target(wide.view());

    RecordingNotifiable recorder;
    TSInput             input{TSInputBuilderFactory::checked_builder_for(*list, endpoint)};
    input.view().bind_output(relay.view());
    auto root           = input.view(&recorder, at(0));
    auto items          = root.as_list();
    auto first_element  = items[0];
    auto second_element = items[1];
    auto first_entries  = first_element.as_dict();
    auto second_entries = second_element.as_dict();
    auto first          = first_entries.at(seven.view());
    auto second         = second_entries.at(seven.view());
    first.make_active();
    second.make_active();
    relay.view(at(1)).bind_forwarding_target_sampled(narrow.view(at(1)));

    // In one cycle the first key is removed and the second position appears,
    // so the retry runs while the removal is current.
    {
        auto view    = narrow.view(at(2));
        auto entries = view.as_list();
        auto element = entries[0];
        auto keyed   = element.as_dict();
        REQUIRE(keyed.begin_mutation(at(2)).erase(seven.view()));
    }
    put(narrow, at(2), 1, seven, 81);

    auto removed = first.borrowed_ref(at(2));
    REQUIRE(removed.valid());
    CHECK(removed.value().checked_as<int>() == 30);
    auto appeared = second.borrowed_ref(at(2));
    REQUIRE(appeared.valid());
    CHECK(appeared.value().checked_as<int>() == 81);
}

TEST_CASE("an active dictionary key survives its dictionary's release from a growing list",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto *list     = registry.tsl(dict);
    const auto  endpoint = TSEndpointSchema::peered(list);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value seven{7}, eight{8};
    const auto  put = [](TSOutput &out, DateTime time, std::size_t position, const Value &key, int value) {
        const Value stored{value};
        auto        view  = out.view(time);
        auto        items = view.as_list();
        items.resize(std::max<std::size_t>(position + 1, items.size()));
        auto element = items[position];
        auto entries = element.as_dict();
        entries.begin_mutation(time).set(key.view(), stored.view());
    };
    // The tail is flushed either by a separate later write or by the write that
    // grows the list again.
    const bool flush_separately = GENERATE(true, false);
    CAPTURE(flush_separately);

    TSOutput producer{list};
    put(producer, at(0), 0, seven, 70);
    put(producer, at(0), 1, seven, 80);

    RecordingNotifiable recorder;
    TSInput             input{TSInputBuilderFactory::checked_builder_for(*list, endpoint)};
    input.view().bind_output(producer.view());
    const auto with_key = [&](int step, auto &&use) {
        auto root    = input.view(&recorder, at(step));
        auto items   = root.as_list();
        auto element = items[1];
        auto entries = element.as_dict();
        auto keyed   = entries.at(seven.view());
        use(keyed);
    };
    with_key(0, [](auto &keyed) { keyed.make_active(); });

    {
        auto view    = producer.view(at(1));
        auto items   = view.as_list();
        auto element = items[1];
        auto entries = element.as_dict();
        REQUIRE(entries.begin_mutation(at(1)).erase(seven.view()));
    }
    put(producer, at(2), 1, eight, 90);  // releases the erased slot
    {
        auto view = producer.view(at(3));
        view.as_list().resize(1);
    }
    if (flush_separately) { put(producer, at(4), 0, seven, 71); }

    recorder.notified.clear();
    put(producer, at(5), 1, seven, 81);
    CHECK_FALSE(recorder.notified.empty());
    with_key(5, [](auto &keyed) {
        REQUIRE(keyed.valid());
        CHECK(keyed.value().template checked_as<int>() == 81);
    });

    recorder.notified.clear();
    put(producer, at(6), 1, seven, 82);
    CHECK_FALSE(recorder.notified.empty());
}

TEST_CASE("a NaN dictionary key that cannot be found again keeps its path by slot",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *real     = registry.register_scalar<double>("double");
    const auto *dict     = registry.tsd(real, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value nan{std::numeric_limits<double>::quiet_NaN()};
    const Value seven{7.0};
    const auto  put = [](TSOutput &out, DateTime time, const Value &key, int value) {
        const Value stored{value};
        auto        view = out.view(time);
        view.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };
    // A NaN entry cannot be written by key twice, so tick its element.
    const auto tick = [](TSOutput &out, DateTime time, int value) {
        auto view     = out.view(time);
        auto entries  = view.as_dict();
        auto element  = entries.at_slot(0);
        auto mutation = element.begin_mutation(time);
        REQUIRE(mutation.copy_value_from(Value{value}.view()));
    };

    SECTION("a child is one path however often it is navigated")
    {
        TSOutput producer{dict};
        put(producer, at(0), nan, 1);
        RecordingNotifiable recorder;
        TSInput             input{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        input.view().bind_output(producer.view());
        const auto child = [&](int step) {
            auto root    = input.view(&recorder, at(step));
            auto entries = root.as_dict();
            return entries.at_slot(0);
        };
        child(0).make_active();
        CHECK(child(0).active());
        CHECK(child(0).value().checked_as<int>() == 1);

        recorder.notified.clear();
        tick(producer, at(1), 2);
        CHECK(recorder.notified == std::vector<DateTime>{at(1)});
        CHECK(child(1).value().checked_as<int>() == 2);

        child(1).make_passive();
        CHECK_FALSE(child(1).active());
        recorder.notified.clear();
        tick(producer, at(2), 3);
        CHECK(recorder.notified.empty());
    }

    SECTION("a retarget keeps the slot, as for a positional child")
    {
        TSOutput first{dict}, second{dict}, relay{endpoint};
        put(first, at(0), nan, 1);
        put(second, at(0), nan, 2);
        relay.view().bind_forwarding_target(first.view());
        RecordingNotifiable recorder;
        TSInput             input{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        input.view().bind_output(relay.view());
        auto root    = input.view(&recorder, at(0));
        auto entries = root.as_dict();
        auto held    = entries.at_slot(0);
        held.make_active();
        relay.view(at(1)).bind_forwarding_target_sampled(second.view(at(1)));
        CHECK(held.borrowed_ref(at(1)).value().checked_as<int>() == 2);
        recorder.notified.clear();
        tick(second, at(2), 3);
        CHECK(recorder.notified == std::vector<DateTime>{at(2)});
    }

    SECTION("it is not taken for the key that held its slot before")
    {
        TSOutput first{dict}, second{dict}, relay{endpoint};
        put(first, at(0), seven, 70);
        put(second, at(0), nan, 5);
        relay.view().bind_forwarding_target(first.view());
        RecordingNotifiable recorder;
        TSInput             input{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        input.view().bind_output(relay.view());
        auto root    = input.view(&recorder, at(0));
        auto entries = root.as_dict();
        entries.at(seven.view()).make_active();
        relay.view(at(1)).bind_forwarding_target_sampled(second.view(at(1)));
        auto later       = input.view(&recorder, at(1));
        auto now_entries = later.as_dict();
        auto child       = now_entries.at_slot(0);
        REQUIRE(child.valid());
        CHECK(child.value().checked_as<int>() == 5);
        CHECK_FALSE(child.active());
    }
}

TEST_CASE("dictionary paths that meet on one element after a retarget each keep observing it",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *real     = registry.register_scalar<double>("double");
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    // A NaN key is followed by slot, any other key by key, so the retarget
    // brings both paths to slot 0. Only the views held from before it reach
    // both: navigating to slot 0 afterwards finds the path of the key there.
    const Value nan{std::numeric_limits<double>::quiet_NaN()};
    const Value seven{7.0}, eight{8.0};
    const bool  release_keyed_first = GENERATE(true, false);
    CAPTURE(release_keyed_first);
    RecordingNotifiable recorder;

    SECTION("value observation")
    {
        const auto *dict = registry.tsd(real, registry.ts(integer));
        const auto  put  = [](TSOutput &out, DateTime time, const Value &key, int value) {
            const Value stored{value};
            auto        view = out.view(time);
            view.as_dict().begin_mutation(time).set(key.view(), stored.view());
        };
        const auto tick = [](TSOutput &out, DateTime time, int value) {
            auto view     = out.view(time);
            auto entries  = view.as_dict();
            auto element  = entries.at_slot(0);
            auto mutation = element.begin_mutation(time);
            REQUIRE(mutation.copy_value_from(Value{value}.view()));
        };
        TSOutput first{dict}, second{dict};
        put(first, at(0), nan, 1);
        put(first, at(0), seven, 70);
        put(second, at(0), seven, 71);
        put(second, at(0), eight, 80);
        TSInput input{TSInputBuilderFactory::checked_builder_for(*dict, TSEndpointSchema::peered(dict))};
        input.view().bind_output(first.view());
        auto root       = input.view(&recorder, at(0));
        auto entries    = root.as_dict();
        auto positional = entries.at_slot(0);
        auto keyed      = entries.at(seven.view());
        positional.make_active();
        keyed.make_active();
        input.view(&recorder, at(1)).bind_output(second.view(at(1)));
        CHECK(positional.borrowed_ref(at(1)).value().checked_as<int>() == 71);
        CHECK(keyed.borrowed_ref(at(1)).value().checked_as<int>() == 71);

        auto &released  = release_keyed_first ? keyed : positional;
        auto &remaining = release_keyed_first ? positional : keyed;
        released.make_passive();
        CHECK_FALSE(released.active());
        CHECK(remaining.active());
        recorder.notified.clear();
        tick(second, at(2), 72);
        CHECK(recorder.notified == std::vector<DateTime>{at(2)});

        remaining.make_passive();
        recorder.notified.clear();
        tick(second, at(3), 73);
        CHECK(recorder.notified.empty());
    }

    SECTION("key observation")
    {
        const auto *inner = registry.tsd(integer, registry.ts(integer));
        const auto *dict  = registry.tsd(real, inner);
        const Value one{1}, two{2};
        const auto  put = [](TSOutput &out, DateTime time, const Value &outer, const Value &key) {
            const Value stored{1};
            auto        view     = out.view(time);
            auto        mutation = view.as_dict().begin_mutation(time);
            auto        element  = mutation.at(outer.view());
            element.as_dict().begin_mutation(time).set(key.view(), stored.view());
        };
        TSOutput first{dict}, second{dict};
        put(first, at(0), nan, two);
        put(first, at(0), seven, two);
        put(second, at(0), seven, two);
        put(second, at(0), eight, two);
        TSInput input{TSInputBuilderFactory::checked_builder_for(*dict, TSEndpointSchema::peered(dict))};
        input.view().bind_output(first.view());
        auto root       = input.view(&recorder, at(0));
        auto entries    = root.as_dict();
        auto positional = entries.at_slot(0);
        auto keyed      = entries.at(seven.view());
        positional.make_key_active(one.view());
        keyed.make_key_active(one.view());
        input.view(&recorder, at(1)).bind_output(second.view(at(1)));

        auto &released  = release_keyed_first ? keyed : positional;
        auto &remaining = release_keyed_first ? positional : keyed;
        released.make_passive();
        CHECK_FALSE(released.active());
        CHECK(remaining.active());
        recorder.notified.clear();
        put(second, at(2), seven, one);
        CHECK(recorder.notified == std::vector<DateTime>{at(2)});

        remaining.make_passive();
        recorder.notified.clear();
        {
            auto view     = second.view(at(3));
            auto mutation = view.as_dict().begin_mutation(at(3));
            auto element  = mutation.at(seven.view());
            REQUIRE(element.as_dict().begin_mutation(at(3)).erase(one.view()));
        }
        CHECK(recorder.notified.empty());
    }
}

TEST_CASE("Erasing active dictionary keys costs a flat amount per key", "[.][dict-key-scaling]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    for (const int count : {1000, 2000, 4000, 8000, 16000, 32000}) {
        TSOutput producer{dict};
        {
            auto view     = producer.view(MIN_ST);
            auto mutation = view.as_dict().begin_mutation(MIN_ST);
            for (int key = 0; key <= count; ++key) {
                Value k{key}, v{key};
                mutation.set(k.view(), v.view());
            }
        }
        RecordingNotifiable rec;
        TSInput             in{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
        in.view().bind_output(producer.view());
        auto root  = in.view(&rec, MIN_ST);
        auto items = root.as_dict();
        for (int key = 0; key < count; ++key) {
            Value k{key};
            items.at(k.view()).make_active();
        }
        const auto start = std::chrono::steady_clock::now();
        {
            const auto time     = MIN_ST + MIN_TD;
            auto       view     = producer.view(time);
            auto       mutation = view.as_dict().begin_mutation(time);
            for (int key = 0; key < count; ++key) {
                Value k{key};
                REQUIRE(mutation.erase(k.view()));
            }
        }
        {
            const auto  time = MIN_ST + 2 * MIN_TD;  // releases the erased slots
            const Value k{count}, v{1};
            auto        view = producer.view(time);
            view.as_dict().begin_mutation(time).set(k.view(), v.view());
        }
        std::cout << "dict_key_erase count=" << count << " per_key_ns="
                  << std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count() / count
                  << '\n';
    }
}

TEST_CASE("an active dictionary key subscribed after an erase is reattached when erased itself",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *dict     = registry.tsd(integer, registry.ts(integer));
    const auto  endpoint = TSEndpointSchema::peered(dict);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const auto  put = [](TSOutput &out, DateTime time, int key, int value) {
        const Value k{key}, v{value};
        auto        view = out.view(time);
        view.as_dict().begin_mutation(time).set(k.view(), v.view());
    };
    const auto erase = [](TSOutput &out, DateTime time, int key) {
        const Value k{key};
        auto        view = out.view(time);
        REQUIRE(view.as_dict().begin_mutation(time).erase(k.view()));
    };

    TSOutput producer{dict};
    put(producer, at(0), 0, 0);
    put(producer, at(0), 1, 1);
    RecordingNotifiable recorder;
    TSInput             input{TSInputBuilderFactory::checked_builder_for(*dict, endpoint)};
    input.view().bind_output(producer.view());
    const auto activate = [&](int key, int step) {
        auto        root  = input.view(&recorder, at(step));
        auto        items = root.as_dict();
        const Value k{key};
        items.at(k.view()).make_active();
    };
    activate(1, 0);
    erase(producer, at(1), 1);
    put(producer, at(2), 0, 2);  // releases the slot: the first invalidation

    // Each later round subscribes a new key, erases it and brings it back;
    // enough rounds that the invalidation record is rebuilt along the way.
    int step = 3;
    for (int key = 10; key < 50; ++key)
    {
        CAPTURE(key);
        put(producer, at(step), key, key);
        activate(key, step);
        erase(producer, at(step + 1), key);
        put(producer, at(step + 2), 0, step);
        recorder.notified.clear();
        put(producer, at(step + 3), key, key + 100);
        REQUIRE(recorder.notified == std::vector<DateTime>{at(step + 3)});
        step += 4;
    }
}

TEST_CASE("an awaited key is delivered when its element is released after the producer notified",
          "[ts][input][dict-key-identity]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<int>("int32");
    const auto *inner    = registry.tsd(integer, registry.ts(integer));
    const auto *outer    = registry.tsd(integer, inner);
    const auto  endpoint = TSEndpointSchema::peered(outer);
    const auto  at       = [](int step) { return MIN_ST + step * MIN_TD; };
    const Value one{1}, two{2}, seven{7}, eight{8};
    const auto  put = [](TSOutput &out, DateTime time, const Value &entry, const Value &key, int value) {
        const Value stored{value};
        auto        view     = out.view(time);
        auto        entries  = view.as_dict();
        auto        mutation = entries.begin_mutation(time);
        auto        element  = mutation.at(entry.view());
        element.as_dict().begin_mutation(time).set(key.view(), stored.view());
    };

    TSOutput producer{outer};
    put(producer, at(0), one, seven, 70);
    put(producer, at(0), one, eight, 80);
    RecordingNotifiable recorder;
    TSInput             input{TSInputBuilderFactory::checked_builder_for(*outer, endpoint)};
    input.view().bind_output(producer.view());
    auto root    = input.view(&recorder, at(0));
    auto entries = root.as_dict();
    auto first   = entries.at(one.view());
    auto keyed   = first.as_dict();
    auto held    = keyed.at(seven.view());
    held.make_active();

    {
        auto view     = producer.view(at(1));
        auto elements = view.as_dict();
        auto mutation = elements.begin_mutation(at(1));
        auto element  = mutation.at(one.view());
        REQUIRE(element.as_dict().begin_mutation(at(1)).erase(seven.view()));
    }
    recorder.notified.clear();
    // A sibling entry is written first, so the outer dictionary has already
    // notified when entry 1 releases the old slot and takes key 7 again.
    put(producer, at(2), two, eight, 82);
    put(producer, at(2), one, seven, 72);
    REQUIRE(recorder.notified == std::vector<DateTime>{at(2)});
    auto arrived = held.borrowed_ref(at(2));
    REQUIRE(arrived.valid());
    CHECK(arrived.value().checked_as<int>() == 72);

    // Activating a position no producer is bound to is allowed.
    held.make_passive();
    input.view(&recorder, at(3)).unbind_output();
    held.make_active();
}
