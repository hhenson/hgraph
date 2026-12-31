#include "current_delta_checks.h"
#include "../../src/hgraph/types/metadata/detail/ts_data_seams.h"
#include "../../src/hgraph/types/time_series/ts_data/deferred_publish.h"
#include "../../src/hgraph/runtime/nested_output_writer.h"

#include <hgraph/lib/testing/mock_runtime.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/utils/slot_observer.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/date_time.h>
#include <hgraph/util/scope.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <optional>

#include <functional>
#include <limits>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>

struct TSSMoveTrackedKey
{
    std::int32_t value{0};

    static inline std::size_t copy_construct_count{0};
    static inline std::size_t move_construct_count{0};

    TSSMoveTrackedKey() = default;
    explicit TSSMoveTrackedKey(std::int32_t v) : value{v} {}

    TSSMoveTrackedKey(const TSSMoveTrackedKey &other) : value(other.value)
    {
        ++copy_construct_count;
    }

    TSSMoveTrackedKey(TSSMoveTrackedKey &&other) noexcept : value(other.value)
    {
        other.value = 0;
        ++move_construct_count;
    }

    TSSMoveTrackedKey &operator=(const TSSMoveTrackedKey &other)
    {
        value = other.value;
        return *this;
    }

    TSSMoveTrackedKey &operator=(TSSMoveTrackedKey &&other) noexcept
    {
        value = other.value;
        other.value = 0;
        return *this;
    }

    [[nodiscard]] friend bool operator==(const TSSMoveTrackedKey &lhs,
                                         const TSSMoveTrackedKey &rhs) noexcept
    {
        return lhs.value == rhs.value;
    }

    [[nodiscard]] friend bool operator<(const TSSMoveTrackedKey &lhs,
                                        const TSSMoveTrackedKey &rhs) noexcept
    {
        return lhs.value < rhs.value;
    }

    static void reset_counts() noexcept
    {
        copy_construct_count = 0;
        move_construct_count = 0;
    }
};

template <>
struct std::hash<TSSMoveTrackedKey>
{
    [[nodiscard]] std::size_t operator()(const TSSMoveTrackedKey &key) const noexcept
    {
        return std::hash<std::int32_t>{}(key.value);
    }
};

namespace
{
    template <typename Range>
    std::size_t range_count(const Range &range)
    {
        std::size_t count = 0;
        for (const auto _ : range)
        {
            (void)_;
            ++count;
        }
        return count;
    }

    struct RecordingNotifiable : hgraph::Notifiable
    {
        std::vector<hgraph::DateTime> notified{};

        void notify(hgraph::DateTime modified_time) override
        {
            notified.push_back(modified_time);
        }
    };

    struct RecordingSlotObserver final : hgraph::SlotObserver
    {
        std::vector<std::string> events{};

        void on_capacity(std::size_t old_capacity, std::size_t new_capacity) override
        {
            events.push_back("capacity:" + std::to_string(old_capacity) + "->" +
                             std::to_string(new_capacity));
        }
        void on_insert(std::size_t slot) override { events.push_back("insert:" + std::to_string(slot)); }
        void on_remove(std::size_t slot) override { events.push_back("remove:" + std::to_string(slot)); }
        void on_erase(std::size_t slot) override { events.push_back("erase:" + std::to_string(slot)); }
        void on_clear() override { events.push_back("clear"); }
    };

    struct SelfUnsubscribingNotifiable : RecordingNotifiable
    {
        hgraph::TSDataView observed{};

        void notify(hgraph::DateTime modified_time) override
        {
            RecordingNotifiable::notify(modified_time);
            observed.unsubscribe(this);
        }
    };

    struct RemovingNotifiable : RecordingNotifiable
    {
        hgraph::TSDataView observed{};
        hgraph::Notifiable *target{nullptr};

        void notify(hgraph::DateTime modified_time) override
        {
            RecordingNotifiable::notify(modified_time);
            observed.unsubscribe(target);
        }
    };

    struct AddingNotifiable : RecordingNotifiable
    {
        hgraph::TSDataView observed{};
        hgraph::Notifiable *target{nullptr};
        bool added{false};

        void notify(hgraph::DateTime modified_time) override
        {
            RecordingNotifiable::notify(modified_time);
            if (!added)
            {
                observed.subscribe(target);
                added = true;
            }
        }
    };

    struct ReplacingNotifiable : RecordingNotifiable
    {
        hgraph::TSDataView observed{};
        hgraph::Notifiable *removed{nullptr};
        hgraph::Notifiable *replacement{nullptr};

        void notify(hgraph::DateTime modified_time) override
        {
            RecordingNotifiable::notify(modified_time);
            observed.unsubscribe(removed);
            observed.unsubscribe(this);
            observed.subscribe(replacement);
        }
    };

    struct MoveTrackedScalar
    {
        std::int32_t value{0};

        static inline std::size_t copy_construct_count{0};
        static inline std::size_t move_construct_count{0};
        static inline std::size_t copy_assign_count{0};
        static inline std::size_t move_assign_count{0};
        static inline std::size_t default_construct_count{0};
        static inline std::size_t destroy_count{0};

        MoveTrackedScalar() { ++default_construct_count; }
        explicit MoveTrackedScalar(std::int32_t v) : value{v} {}

        MoveTrackedScalar(const MoveTrackedScalar &other) : value(other.value)
        {
            ++copy_construct_count;
        }

        MoveTrackedScalar(MoveTrackedScalar &&other) noexcept : value(other.value)
        {
            other.value = 0;
            ++move_construct_count;
        }

        MoveTrackedScalar &operator=(const MoveTrackedScalar &other)
        {
            value = other.value;
            ++copy_assign_count;
            return *this;
        }

        MoveTrackedScalar &operator=(MoveTrackedScalar &&other) noexcept
        {
            value = other.value;
            other.value = 0;
            ++move_assign_count;
            return *this;
        }

        ~MoveTrackedScalar() { ++destroy_count; }

        [[nodiscard]] friend bool operator==(const MoveTrackedScalar &lhs,
                                             const MoveTrackedScalar &rhs) noexcept
        {
            return lhs.value == rhs.value;
        }

        [[nodiscard]] friend bool operator<(const MoveTrackedScalar &lhs,
                                            const MoveTrackedScalar &rhs) noexcept
        {
            return lhs.value < rhs.value;
        }

        static void reset_counts() noexcept
        {
            copy_construct_count = 0;
            move_construct_count = 0;
            copy_assign_count = 0;
            move_assign_count = 0;
            default_construct_count = 0;
            destroy_count = 0;
        }
    };
}

TEST_CASE("TSOutput owns root TSData and exposes TS validity")
{
    using namespace hgraph;

    static_assert(!std::is_copy_constructible_v<TSDataView>);
    static_assert(!std::is_copy_assignable_v<TSDataView>);
    static_assert(std::is_move_constructible_v<TSDataView>);
    static_assert(!std::is_copy_constructible_v<TSDataMutationView>);
    static_assert(!std::is_copy_constructible_v<TSSDataView>);
    static_assert(!std::is_copy_constructible_v<TSDDataView>);
    static_assert(!std::is_copy_constructible_v<TSBDataView>);
    static_assert(!std::is_copy_constructible_v<TSLDataView>);
    static_assert(!std::is_copy_constructible_v<TSWDataView>);
    static_assert(!std::is_copy_constructible_v<TSOutputView>);
    static_assert(!std::is_copy_assignable_v<TSOutputView>);
    static_assert(!std::is_copy_constructible_v<TSSOutputView>);
    static_assert(!std::is_copy_constructible_v<TSDOutputView>);
    static_assert(!std::is_copy_constructible_v<TSBOutputView>);
    static_assert(!std::is_copy_constructible_v<TSLOutputView>);
    static_assert(!std::is_copy_constructible_v<TSWOutputView>);
    static_assert(std::is_copy_constructible_v<TSOutputHandle>);

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    TSOutput output{*ts_int};
    REQUIRE(output.has_value());
    REQUIRE(output.schema() == ts_int);

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    auto initial = output.view(t1);
    REQUIRE(initial.type_ref().record() != nullptr);
    REQUIRE(initial.type_ref().record() == output.type_ref().record());
    REQUIRE(initial.bound());
    REQUIRE(initial.evaluation_time() == t1);
    REQUIRE_FALSE(initial.valid());
    REQUIRE_FALSE(initial.all_valid());
    REQUIRE_FALSE(initial.modified());
    REQUIRE(initial.last_modified_time() == MIN_DT);
    REQUIRE(initial.value().checked_as<std::int32_t>() == 0);
    REQUIRE_FALSE(initial.delta_value().has_value());

    Value forty_two{42};
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.current_mutation_time() == t1);
        REQUIRE(mutation.copy_value_from(forty_two.view()));
        REQUIRE(mutation.modified());
    }

    auto modified = output.view(t1);
    REQUIRE(modified.valid());
    REQUIRE(modified.all_valid());
    REQUIRE(modified.modified());
    REQUIRE_FALSE(output.view(t2).modified());
    REQUIRE(modified.last_modified_time() == t1);
    REQUIRE(modified.value().checked_as<std::int32_t>() == 42);
    REQUIRE(modified.delta_value().checked_as<std::int32_t>() == 42);
    REQUIRE_FALSE(output.view(t2).delta_value().has_value());
}

TEST_CASE("Withdrawing an observing forwarding output leaves its producer valid")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    TSOutput producer{*schema};
    TSOutput observer{TSEndpointSchema::peered(schema)};
    const auto next = MIN_ST + TimeDelta{1};
    Value initial{std::int32_t{7}};
    REQUIRE(producer.view(MIN_ST).begin_mutation(MIN_ST).copy_value_from(initial.view()));
    observer.view(MIN_ST).bind_forwarding_target(producer.view(MIN_ST));

    static_cast<void>(observer.view(next).begin_mutation(next).invalidate());
    auto original = producer.view(next);
    REQUIRE(original.valid());
    REQUIRE_FALSE(original.modified());
    REQUIRE(original.value().checked_as<std::int32_t>() == 7);
}

TEST_CASE("TSOutput move mutation moves an owned value without copy assignment")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *meta     = registry.register_scalar<MoveTrackedScalar>("MoveTrackedScalar");
    const auto *ts_meta  = registry.ts(meta);

    TSOutput output{*ts_meta};
    const auto t1 = MIN_ST;

    Value source{MoveTrackedScalar{42}};
    MoveTrackedScalar::reset_counts();
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.move_value_from(std::move(source)));
        REQUIRE(mutation.modified());
    }

    REQUIRE(MoveTrackedScalar::copy_assign_count == 0);
    REQUIRE(MoveTrackedScalar::move_assign_count == 1);
    REQUIRE(output.view(t1).value().checked_as<MoveTrackedScalar>().value == 42);
    REQUIRE(output.view(t1).delta_value().checked_as<MoveTrackedScalar>().value == 42);
}

TEST_CASE("TSOutput move mutation uses writable borrowed views but rejects read-only views")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *meta     = registry.register_scalar<MoveTrackedScalar>("MoveTrackedScalar");
    const auto *ts_meta  = registry.ts(meta);
    const auto binding   = ValuePlanFactory::instance().type_for(meta);
    REQUIRE(binding != nullptr);

    TSOutput output{*ts_meta};
    MoveTrackedScalar source{73};
    const MoveTrackedScalar read_only_source{91};

    {
        auto mutation = output.view(MIN_ST).begin_mutation(MIN_ST);
        ValueView read_only{binding, static_cast<const void *>(&read_only_source)};
        REQUIRE_THROWS_AS(mutation.move_value_from(std::move(read_only)), std::invalid_argument);
    }

    MoveTrackedScalar::reset_counts();
    {
        auto mutation = output.view(MIN_ST).begin_mutation(MIN_ST);
        ValueView writable{binding, static_cast<void *>(&source)};
        REQUIRE(mutation.move_value_from(std::move(writable)));
    }

    REQUIRE(MoveTrackedScalar::copy_assign_count == 0);
    REQUIRE(MoveTrackedScalar::move_assign_count == 1);
    REQUIRE(output.view(MIN_ST).value().checked_as<MoveTrackedScalar>().value == 73);
}

TEST_CASE("TSOutput fixed TSB move mutation moves owned child fields")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *meta     = registry.register_scalar<MoveTrackedScalar>("MoveTrackedScalar");
    const auto *ts_meta  = registry.ts(meta);
    const auto *tsb_meta = registry.tsb("MoveTrackedBundle", {{"a", ts_meta}, {"b", ts_meta}});
    const auto binding  = ValuePlanFactory::instance().type_for(tsb_meta->value_schema);
    REQUIRE(binding != nullptr);

    BundleBuilder builder{binding};
    builder.set("a", Value{MoveTrackedScalar{10}});
    builder.set("b", Value{MoveTrackedScalar{20}});
    Value source = builder.build();

    TSOutput output{*tsb_meta};
    const auto t1 = MIN_ST;

    MoveTrackedScalar::reset_counts();
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.move_value_from(std::move(source)));
        REQUIRE(mutation.modified());
    }

    auto value = output.view(t1).value().as_bundle();
    REQUIRE(value.at("a").checked_as<MoveTrackedScalar>().value == 10);
    REQUIRE(value.at("b").checked_as<MoveTrackedScalar>().value == 20);
    REQUIRE(MoveTrackedScalar::copy_assign_count == 0);
    REQUIRE(MoveTrackedScalar::move_assign_count == 2);
}

TEST_CASE("TSOutput dynamic TSL move mutation moves owned child fields")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *meta     = registry.register_scalar<MoveTrackedScalar>("MoveTrackedScalar");
    const auto *ts_meta  = registry.ts(meta);
    const auto *tsl_meta = registry.tsl(ts_meta);
    const auto binding  = ValuePlanFactory::instance().type_for(meta);
    REQUIRE(binding != nullptr);

    ListBuilder builder{binding};
    builder.push_back(MoveTrackedScalar{10});
    builder.push_back(MoveTrackedScalar{20});
    builder.push_back(MoveTrackedScalar{30});
    Value source = builder.build();

    TSOutput output{*tsl_meta};
    const auto t1 = MIN_ST;

    MoveTrackedScalar::reset_counts();
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.move_value_from(std::move(source)));
        REQUIRE(mutation.modified());
    }

    auto value = output.view(t1).value().as_list();
    REQUIRE(value.size() == 3);
    REQUIRE(value.at(0).checked_as<MoveTrackedScalar>().value == 10);
    REQUIRE(value.at(1).checked_as<MoveTrackedScalar>().value == 20);
    REQUIRE(value.at(2).checked_as<MoveTrackedScalar>().value == 30);
    REQUIRE(MoveTrackedScalar::copy_assign_count == 0);
    REQUIRE(MoveTrackedScalar::move_assign_count == 3);
}

TEST_CASE("TSOutput TSW move mutation moves owned list elements")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *meta     = registry.register_scalar<MoveTrackedScalar>("MoveTrackedScalar");
    const auto *tsw_meta = registry.tsw(meta, 3, 1);
    const auto binding  = ValuePlanFactory::instance().type_for(meta);
    REQUIRE(binding != nullptr);

    ListBuilder builder{binding};
    builder.push_back(MoveTrackedScalar{10});
    builder.push_back(MoveTrackedScalar{20});
    builder.push_back(MoveTrackedScalar{30});
    Value source = builder.build();

    TSOutput output{*tsw_meta};
    const auto t1 = MIN_ST;

    MoveTrackedScalar::reset_counts();
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.move_value_from(std::move(source)));
        REQUIRE(mutation.modified());
    }

    auto output_view = output.view(t1);
    auto window = output_view.as_window();
    REQUIRE(window.size() == 3);
    REQUIRE(window.time_at(0) == t1);
    REQUIRE(window.time_at(1) == t1);
    REQUIRE(window.time_at(2) == t1);
    REQUIRE(window.at(0).checked_as<MoveTrackedScalar>().value == 10);
    REQUIRE(window.at(1).checked_as<MoveTrackedScalar>().value == 20);
    REQUIRE(window.at(2).checked_as<MoveTrackedScalar>().value == 30);
    REQUIRE(MoveTrackedScalar::copy_construct_count == 0);
    REQUIRE(MoveTrackedScalar::move_construct_count == 3);
    REQUIRE(MoveTrackedScalar::copy_assign_count == 0);
}

TEST_CASE("TSOutput TSS move mutation moves owned keys without removal copies")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *meta     = registry.register_scalar<TSSMoveTrackedKey>("TSSMoveTrackedKey");
    const auto *tss_meta = registry.tss(meta);
    const auto binding  = ValuePlanFactory::instance().type_for(meta);
    REQUIRE(binding != nullptr);

    SetBuilder initial_builder{binding};
    initial_builder.insert(TSSMoveTrackedKey{10});
    initial_builder.insert(TSSMoveTrackedKey{99});
    Value initial = initial_builder.build();

    SetBuilder source_builder{binding};
    source_builder.insert(TSSMoveTrackedKey{10});
    source_builder.insert(TSSMoveTrackedKey{20});
    Value source = source_builder.build();

    TSOutput output{*tss_meta};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(initial.view()));
    }

    TSSMoveTrackedKey::reset_counts();
    {
        auto mutation = output.view(t2).begin_mutation(t2);
        REQUIRE(mutation.move_value_from(std::move(source)));
        REQUIRE(mutation.modified());
    }

    Value key10{TSSMoveTrackedKey{10}};
    Value key20{TSSMoveTrackedKey{20}};
    Value key99{TSSMoveTrackedKey{99}};
    auto  value = output.view(t2).value().as_set();
    REQUIRE(value.size() == 2);
    REQUIRE(value.contains(key10.view()));
    REQUIRE(value.contains(key20.view()));
    REQUIRE_FALSE(value.contains(key99.view()));
    REQUIRE(TSSMoveTrackedKey::copy_construct_count == 0);
    REQUIRE(TSSMoveTrackedKey::move_construct_count == 1);
}

TEST_CASE("TSOutput TSD move mutation moves keys and child values without removal copies")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *key_meta = registry.register_scalar<TSSMoveTrackedKey>("TSSMoveTrackedKey");
    const auto *value_meta = registry.register_scalar<MoveTrackedScalar>("MoveTrackedScalar");
    const auto *ts_value = registry.ts(value_meta);
    const auto *tsd_meta = registry.tsd(key_meta, ts_value);
    const auto key_binding = ValuePlanFactory::instance().type_for(key_meta);
    const auto value_binding = ValuePlanFactory::instance().type_for(value_meta);
    REQUIRE(key_binding != nullptr);
    REQUIRE(value_binding != nullptr);

    MapBuilder initial_builder{key_binding, value_binding};
    initial_builder.set_item(TSSMoveTrackedKey{10}, MoveTrackedScalar{1});
    initial_builder.set_item(TSSMoveTrackedKey{99}, MoveTrackedScalar{99});
    Value initial = initial_builder.build();

    MapBuilder source_builder{key_binding, value_binding};
    source_builder.set_item(TSSMoveTrackedKey{10}, MoveTrackedScalar{100});
    source_builder.set_item(TSSMoveTrackedKey{20}, MoveTrackedScalar{200});
    Value source = source_builder.build();

    TSOutput output{*tsd_meta};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto output_view = output.view(t1);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(initial.view()));
    }

    TSSMoveTrackedKey::reset_counts();
    MoveTrackedScalar::reset_counts();
    {
        // Whole-dict move goes through the typed container mutation (the
        // removed root-mutation shim used to forward TSD roots here).
        auto output_view = output.view(t2);
        auto dict        = output_view.as_dict();
        auto mutation    = dict.begin_mutation(t2);
        REQUIRE(mutation.move_value_from(std::move(source)));
        REQUIRE(output.view(t2).modified());
    }

    Value key10{TSSMoveTrackedKey{10}};
    Value key20{TSSMoveTrackedKey{20}};
    Value key99{TSSMoveTrackedKey{99}};
    auto  value = output.view(t2).value().as_map();
    REQUIRE(value.size() == 2);
    REQUIRE(value.at(key10.view()).checked_as<MoveTrackedScalar>().value == 100);
    REQUIRE(value.at(key20.view()).checked_as<MoveTrackedScalar>().value == 200);
    REQUIRE_FALSE(value.contains(key99.view()));
    REQUIRE(TSSMoveTrackedKey::copy_construct_count == 0);
    REQUIRE(TSSMoveTrackedKey::move_construct_count == 1);
    REQUIRE(MoveTrackedScalar::copy_assign_count == 0);
    REQUIRE(MoveTrackedScalar::move_assign_count == 2);
}

TEST_CASE("TSData dynamic storage metrics include TSS capacity and nested TSD children", "[memory]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *str_meta = registry.register_scalar<std::string>("string");
    const auto *tss_int = registry.tss(int_meta);
    const auto *outer_tsd = registry.tsd(str_meta, tss_int);
    const auto t1 = MIN_ST;

    TSOutput set_output{*tss_int};
    const auto set_before = set_output.data_view().dynamic_storage_metrics();
    {
        auto set_data = set_output.data_view();
        auto set = set_data.as_set();
        auto mutation = set.begin_mutation(t1);
        mutation.reserve(64);
    }
    const auto set_after = set_output.data_view().dynamic_storage_metrics();
    CHECK(set_after.live_bytes > set_before.live_bytes);
    CHECK(set_after.reserved_bytes > set_before.reserved_bytes);
    CHECK(set_after.reserved_bytes >= set_after.live_bytes);

    TSOutput outer{*outer_tsd};
    Value key{std::string{"nested"}};
    {
        auto outer_data = outer.data_view();
        auto dict = outer_data.as_dict();
        auto mutation = dict.begin_mutation(t1);
        static_cast<void>(mutation.at(key.view()));
    }

    auto outer_data = outer.data_view();
    auto dict = outer_data.as_dict();
    auto child = dict.at(key.view());
    const auto outer_before = outer.data_view().dynamic_storage_metrics();
    const auto child_before = child.dynamic_storage_metrics();
    {
        auto child_set = child.as_set();
        auto mutation = child_set.begin_mutation(t1);
        mutation.reserve(64);
    }
    const auto outer_after = outer.data_view().dynamic_storage_metrics();
    const auto child_after = child.dynamic_storage_metrics();

    REQUIRE(child_after.reserved_bytes > child_before.reserved_bytes);
    CHECK(outer_after.reserved_bytes - outer_before.reserved_bytes ==
          child_after.reserved_bytes - child_before.reserved_bytes);
    CHECK(outer_after.live_bytes - outer_before.live_bytes ==
          child_after.live_bytes - child_before.live_bytes);
    CHECK(outer_after.reserved_bytes >= outer_after.live_bytes);
}

TEST_CASE("TSOutput dynamic storage metrics include multi-observer allocation", "[memory]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    TSOutput output{*registry.ts(int_meta)};
    RecordingNotifiable first;
    RecordingNotifiable second;

    const auto empty = output.dynamic_storage_metrics();
    output.subscribe(&first);
    const auto single = output.dynamic_storage_metrics();
    CHECK(single.live_bytes == empty.live_bytes);
    CHECK(single.reserved_bytes == empty.reserved_bytes);

    output.subscribe(&second);
    const auto many = output.dynamic_storage_metrics();
    CHECK(many.live_bytes > single.live_bytes);
    CHECK(many.reserved_bytes >= many.live_bytes);

    output.unsubscribe(&second);
    output.unsubscribe(&first);
    const auto cleared = output.dynamic_storage_metrics();
    CHECK(cleared.live_bytes == empty.live_bytes);
    CHECK(cleared.reserved_bytes == empty.reserved_bytes);
}

TEST_CASE("TSOutputHandle stores output identity without evaluation time")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    TSOutput output{*ts_int};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    Value value{7};
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(value.view()));
    }

    const auto view = output.view(t1);
    auto       handle = view.handle();
    REQUIRE(handle.bound());
    REQUIRE(handle.output() == &output);
    REQUIRE(handle.storage_type() == view.storage_type());
    REQUIRE(handle.schema() == view.schema());

    const TSOutputHandle from_view{view};
    REQUIRE(handle.same_as(from_view));

    const auto replay_at_t1 = handle.view(t1);
    const auto replay_at_t2 = handle.view(t2);
    REQUIRE(replay_at_t1.output() == &output);
    REQUIRE(replay_at_t1.data_view().data() == view.data_view().data());
    REQUIRE(replay_at_t1.evaluation_time() == t1);
    REQUIRE(replay_at_t1.modified());
    REQUIRE(replay_at_t2.evaluation_time() == t2);
    REQUIRE_FALSE(replay_at_t2.modified());

    handle.reset();
    REQUIRE_FALSE(handle.bound());
}

TEST_CASE("TSOutput non-peered TSD can hold forwarding value slots")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *str_meta = registry.register_scalar<std::string>("string");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsd_int  = registry.tsd(str_meta, ts_int);

    TSOutput source{*ts_int};
    TSOutput forwarding_dict{
        TSEndpointSchema::non_peered_dict(tsd_int, TSEndpointSchema::peered(ts_int))};

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    const auto t4 = t3 + TimeDelta{1};
    Value      key{std::string{"a"}};
    Value      one{1};
    Value      two{2};

    {
        auto mutation = source.view(t1).begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(one.view()));
    }
    {
        auto dict_view = forwarding_dict.view(t1);
        auto mutation = dict_view.as_dict().begin_mutation(t1);
        auto element  = mutation.at(key.view());
        REQUIRE(element.valid());
    }

    auto dict_at_t1 = forwarding_dict.view(t1);
    auto element = dict_at_t1.as_dict().at(key.view());
    const auto slot = dict_at_t1.as_dict().find_slot(key.view());
    const auto *element_address = element.data_view().data();
    REQUIRE(element.forwarding());
    element.bind_forwarding_target(source.view(t1));
    REQUIRE(element.valid());
    REQUIRE(element.value().checked_as<std::int32_t>() == 1);
    const auto subscribed_count = source.data_view().observer_count();

    {
        auto mutation = source.view(t2).begin_mutation(t2);
        REQUIRE(mutation.copy_value_from(two.view()));
    }

    auto dict_at_t2 = forwarding_dict.view(t2);
    auto after = dict_at_t2.as_dict().at(key.view());
    REQUIRE(after.valid());
    REQUIRE(after.value().checked_as<std::int32_t>() == 2);

    {
        auto dict_view = forwarding_dict.view(t3);
        auto mutation = dict_view.as_dict().begin_mutation(t3);
        REQUIRE(mutation.erase(key.view()));
    }
    auto removed_view = forwarding_dict.view(t3);
    auto removed_dict = removed_view.as_dict();
    REQUIRE_FALSE(removed_dict.slot_live(slot));
    REQUIRE(removed_dict.slot_occupied(slot));
    auto removed_child = removed_dict.at_slot(slot);
    REQUIRE(removed_child.data_view().data() == element_address);
    REQUIRE_FALSE(removed_child.data_view().has_current_value());
    REQUIRE(source.data_view().observer_count() < subscribed_count);

    {
        auto dict_view = forwarding_dict.view(t4);
        auto mutation = dict_view.as_dict().begin_mutation(t4);
        auto resurrected = mutation.at(key.view());
        REQUIRE(resurrected.data() == element_address);
        REQUIRE(resurrected.child_id() == slot);
        REQUIRE_FALSE(resurrected.has_current_value());
    }
    auto resurrected_view = forwarding_dict.view(t4);
    auto resurrected_dict = resurrected_view.as_dict();
    REQUIRE(resurrected_dict.slot_live(slot));
    REQUIRE(resurrected_dict.slot_occupied(slot));
}

TEST_CASE("TSD output structural ranges do not repeat a prior removal on a forwarding retick")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);

    TSOutput first{*dict_schema};
    TSOutput second{*dict_schema};
    TSOutput forwarding{TSEndpointSchema::peered(dict_schema)};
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
    forwarding.view(t3).bind_forwarding_target(second.view(t3));

    auto output_view = forwarding.view(t3);
    auto current = output_view.as_dict();
    REQUIRE(current.modified());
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

TEST_CASE("TSOutput TSD same-cycle resurrection does not reconstruct element storage")
{
    using namespace hgraph;

    auto       &registry   = TypeRegistry::instance();
    const auto *key_meta   = registry.register_scalar<std::string>("string");
    const auto *value_meta = registry.register_scalar<MoveTrackedScalar>("MoveTrackedScalar");
    const auto *ts_value   = registry.ts(value_meta);
    const auto *tsd_value  = registry.tsd(key_meta, ts_value);

    TSOutput output{*tsd_value};
    Value    key{std::string{"a"}};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    const void *child_address = nullptr;
    std::size_t child_slot = TS_DATA_NO_CHILD_ID;
    std::size_t capacity = 0;
    {
        auto view = output.view(t1);
        auto mutation = view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        child_address = child.data();
        child_slot = child.child_id();
        capacity = mutation.slot_capacity();
    }

    const auto constructions = MoveTrackedScalar::default_construct_count;
    const auto destructions = MoveTrackedScalar::destroy_count;
    {
        auto view = output.view(t2);
        auto mutation = view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        REQUIRE_FALSE(mutation.slot_live(child_slot));
        REQUIRE(mutation.slot_occupied(child_slot));

        auto resurrected = mutation.at(key.view());
        REQUIRE(resurrected.data() == child_address);
        REQUIRE(resurrected.child_id() == child_slot);
        REQUIRE(mutation.slot_capacity() == capacity);
    }

    REQUIRE(MoveTrackedScalar::default_construct_count == constructions);
    REQUIRE(MoveTrackedScalar::destroy_count == destructions);
}

TEST_CASE("Peered TSD to-REF and from-REF proxies publish the first key after binding", "[proxy][ref]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *set = registry.tss(integer);
    const auto *plain = registry.tsd(integer, set);
    const auto *refs = registry.tsd(integer, registry.ref(set));

    TSOutput source{*plain};
    TSOutput references{TSEndpointSchema::peered(refs)};
    TSOutput result{TSEndpointSchema::peered(plain)};
    references.view(MIN_DT).bind_forwarding_target(source.view(MIN_DT));
    result.view(MIN_DT).bind_forwarding_target(references.view(MIN_DT));
    CHECK_FALSE(result.view(MIN_DT).valid());

    // The first insert has no previous clock. The next must not borrow it.
    for (std::int32_t i : {1, 2})
    {
        const auto now = MIN_ST + i * MIN_TD;
        Value key{i};
        Value member{std::int32_t{40 + i}};
        {
            auto view = source.view(now);
            auto mutation = view.as_dict().begin_mutation(now);
            auto child = mutation.at(key.view());
            REQUIRE(child.as_set().begin_mutation(now).add(member.view()));
        }

        auto intermediate = references.view(now);
        REQUIRE(intermediate.as_dict().at(key.view()).last_modified_time() == now);
        auto output = result.view(now);
        REQUIRE(output.modified());
        REQUIRE(output.as_dict().size() == static_cast<std::size_t>(i));
        auto projected = output.as_dict().at(key.view());
        REQUIRE(projected.as_set().contains(member.view()));
    }
}

TEST_CASE("Peered TSD REF proxies defer reads of a fresh key until the source times it", "[proxy][ref]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *set = registry.tss(integer);
    const auto *plain = registry.tsd(integer, set);
    const auto *refs = registry.tsd(integer, registry.ref(set));

    TSOutput source{*plain};
    TSOutput references{TSEndpointSchema::peered(refs)};
    TSOutput result{TSEndpointSchema::peered(plain)};
    references.view(MIN_DT).bind_forwarding_target(source.view(MIN_DT));
    result.view(MIN_DT).bind_forwarding_target(references.view(MIN_DT));

    // Registered on the to-REF proxy after the from-REF proxy: by the time it
    // runs, the from-REF proxy's own insert callback has returned, and no
    // clock has recorded the mutation (hgraph#2172).
    struct LateReader final : SlotObserver
    {
        TSOutput *result{nullptr};
        std::vector<DateTime> read_times;
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t slot) override
        {
            auto data = result->data_view();
            auto dict = data.as_dict();
            read_times.push_back(dict.at_slot(slot).last_modified_time());
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    } late;
    late.result = &result;

    // A key observer on the from-REF proxy runs inside the source's
    // synchronous key notification, before the source root records the time.
    struct KeyReader final : Notifiable
    {
        TSOutput *result{nullptr};
        const Value *key{nullptr};
        std::vector<bool> contained;
        void notify(DateTime) override
        {
            auto data = result->data_view();
            auto dict = data.as_dict();
            contained.push_back(dict.contains(key->view()));
            if (contained.back()) { static_cast<void>(dict.at(key->view()).last_modified_time()); }
        }
    };

    auto reference_data = references.data_view();
    auto reference_dict = reference_data.as_dict();
    auto reference_keys = reference_dict.key_set();
    reference_keys.subscribe_slot_observer(&late);
    auto detach = make_scope_exit([&] { reference_keys.unsubscribe_slot_observer(&late); });

    for (std::int32_t i : {1, 2})
    {
        const auto now = MIN_ST + i * MIN_TD;
        Value key{i};
        Value member{std::int32_t{40 + i}};
        KeyReader key_reader;
        key_reader.result = &result;
        key_reader.key = &key;
        auto result_data = result.data_view();
        auto result_dict = result_data.as_dict();
        auto result_keys = result_dict.key_set().base();
        result_keys.subscribe_key(key.view(), &key_reader);
        {
            auto unsubscribe = make_scope_exit([&] { result_keys.unsubscribe_key(key.view(), &key_reader); });
            auto view = source.view(now);
            auto mutation = view.as_dict().begin_mutation(now);
            auto child = mutation.at(key.view());
            REQUIRE(child.as_set().begin_mutation(now).add(member.view()));
        }

        // Neither read built the child at a missing or previous time.
        REQUIRE(late.read_times.size() == static_cast<std::size_t>(i));
        REQUIRE(late.read_times.back() == MIN_DT);
        REQUIRE(key_reader.contained == std::vector<bool>{true});

        auto intermediate = references.view(now);
        REQUIRE(intermediate.as_dict().at(key.view()).last_modified_time() == now);
        auto output = result.view(now);
        REQUIRE(output.modified());
        REQUIRE(output.as_dict().size() == static_cast<std::size_t>(i));
        auto projected = output.as_dict().at(key.view());
        REQUIRE(projected.as_set().contains(member.view()));
        REQUIRE(projected.last_modified_time() == now);
    }
}

TEST_CASE("A kept dictionary position waits for its producer's evaluation to end", "[forwarding][hgraph#2692]")
{
    using namespace hgraph;

    struct Watcher final : Notifiable
    {
        void notify(DateTime) override { ++calls; }
        int calls{0};
    };
    // Where the edit falls relative to the cut, and whether the evaluation
    // takes it back before it ends.
    const bool edit_before_cut = GENERATE(false, true);
    const bool cancelled = GENERATE(false, true);
    // Another reader can join between the edit and the growth.
    const bool late_reader = GENERATE(false, true);
    CAPTURE(edit_before_cut, cancelled, late_reader);
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *dict = registry.tsd(integer, registry.ts(integer));

    NodeTypeMetaData schema;
    schema.display_name = "kept_position_source";
    schema.output_schema = dict;
    schema.node_kind = NodeKind::PullSource;
    GraphBuilder builder;
    builder.add_node(NodeBuilder::native(std::move(schema)));
    testing::MockRootGraph graph{builder};
    auto node = graph.graph().node_at(0);

    const auto t1 = MIN_ST, t2 = t1 + MIN_TD;
    const Value held{std::int32_t{7}}, added{std::int32_t{9}}, value{std::int32_t{1}};
    auto source_start = node.output(t1);
    source_start.as_dict().begin_mutation(t1).set(held.view(), value.view());
    TSOutput output{TSEndpointSchema::non_peered_list(registry.tsl(dict), TSEndpointSchema::peered(dict))};
    auto start = output.view(t1);
    start.as_list().resize(1);
    auto first = start.indexed_child_at(0);
    first.bind_forwarding_target(source_start);
    auto first_dict = first.as_dict();
    auto first_keys = first_dict.key_set();
    Watcher position_watcher, set_watcher, held_watcher, added_watcher, reader;
    first.subscribe(&position_watcher);
    first_keys.subscribe(&set_watcher);
    first_keys.data_view().subscribe_key(held.view(), &held_watcher);
    first_keys.data_view().subscribe_key(added.view(), &added_watcher);

    auto current = output.view(t2);
    auto list = current.as_list();
    {
        detail::DeferredTSDNotificationScope evaluation{node.data(), t2};
        auto source = node.output(t2);
        const auto edit = [&] { source.as_dict().begin_mutation(t2).set(added.view(), value.view()); };
        if (edit_before_cut) { edit(); }
        list.resize(0);
        if (!edit_before_cut) { edit(); }
        if (late_reader) { source.subscribe(&reader); }
        list.resize(1, TSLRegrowth::Keep);
        CHECK(position_watcher.calls == 0);
        CHECK(set_watcher.calls == 0);
        CHECK(added_watcher.calls == 0);
        if (cancelled) { REQUIRE(source.as_dict().begin_mutation(t2).erase(added.view())); }
    }
    const int expected = cancelled ? 0 : 1;
    CHECK(position_watcher.calls == expected);
    CHECK(set_watcher.calls == expected);
    CHECK(added_watcher.calls == expected);
    CHECK(held_watcher.calls == 0);

    auto child = list.at(0);
    auto child_dict = child.as_dict();
    auto keys = child_dict.key_set();
    CHECK(child_dict.contains(added.view()) == !cancelled);
    keys.data_view().unsubscribe_key(added.view(), &added_watcher);
    keys.data_view().unsubscribe_key(held.view(), &held_watcher);
    keys.unsubscribe(&set_watcher);
    child.unsubscribe(&position_watcher);
    if (late_reader) { node.output(t2).unsubscribe(&reader); }
}

TEST_CASE("Peered TSD REF proxies read a written sibling inside a deferred key callback", "[proxy][ref]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *set = registry.tss(integer);
    const auto *plain = registry.tsd(integer, set);
    const auto *refs = registry.tsd(integer, registry.ref(set));

    NodeTypeMetaData schema;
    schema.display_name = "deferred_tsd_source";
    schema.output_schema = plain;
    schema.node_kind = NodeKind::PullSource;
    GraphBuilder builder;
    builder.add_node(NodeBuilder::native(std::move(schema)));
    testing::MockRootGraph graph{builder};
    auto node = graph.graph().node_at(0);

    TSOutput references{TSEndpointSchema::peered(refs)};
    TSOutput result{TSEndpointSchema::peered(plain)};
    references.view(MIN_DT).bind_forwarding_target(node.output(MIN_DT));
    result.view(MIN_DT).bind_forwarding_target(references.view(MIN_DT));

    // Runs from the deferred flush, after both keys and the source clock are
    // recorded but before the sibling's own key relay (hgraph#2172).
    struct SiblingReader final : Notifiable
    {
        TSOutput *result{nullptr};
        const Value *sibling{nullptr};
        const Value *member{nullptr};
        DateTime now{MIN_DT};
        std::vector<bool> contained;
        std::vector<DateTime> times;
        void notify(DateTime) override
        {
            // An unbuilt sibling is a failed read, whether it throws or not.
            try
            {
                auto data = result->data_view();
                auto dict = data.as_dict();
                auto child = dict.at(sibling->view());
                contained.push_back(child.as_set().value().as_set().contains(member->view()));
                times.push_back(child.last_modified_time());
            }
            catch (const std::exception &)
            {
                contained.push_back(false);
                times.push_back(MIN_DT);
            }
        }
    };

    const auto now = MIN_ST + MIN_TD;
    Value first{std::int32_t{1}};
    Value second{std::int32_t{2}};
    Value first_member{std::int32_t{41}};
    Value second_member{std::int32_t{42}};
    SiblingReader reader;
    reader.result = &result;
    reader.sibling = &second;
    reader.member = &second_member;
    auto result_data = result.data_view();
    auto result_dict = result_data.as_dict();
    auto result_keys = result_dict.key_set().base();
    result_keys.subscribe_key(first.view(), &reader);
    auto unsubscribe = make_scope_exit([&] { result_keys.unsubscribe_key(first.view(), &reader); });
    {
        detail::DeferredTSDNotificationScope evaluation{node.data(), now};
        auto output = node.output(now);
        auto source_dict = output.data_view().as_dict();
        auto mutation = source_dict.begin_mutation(now);
        auto first_child = mutation.at(first.view());
        REQUIRE(first_child.as_set().begin_mutation(now).add(first_member.view()));
        auto second_child = mutation.at(second.view());
        REQUIRE(second_child.as_set().begin_mutation(now).add(second_member.view()));
        REQUIRE(reader.contained.empty());
    }

    REQUIRE(reader.contained == std::vector<bool>{true});
    REQUIRE(reader.times == std::vector<DateTime>{now});
    auto output = result.view(now);
    REQUIRE(output.modified());
    auto projected = output.as_dict().at(second.view());
    REQUIRE(projected.as_set().contains(second_member.view()));
}

namespace
{
    // hgraph#2241: a node-owned TSS or TSD target and a node-owned nested
    // writer whose link writes it, with wake logs on the target and on the
    // link. A deferred step evaluates the writer node as node.cpp does.
    struct NestedWriterFixture
    {
        struct WakeLog final : hgraph::Notifiable
        {
            std::vector<hgraph::DateTime> times;
            void notify(hgraph::DateTime time) override { times.push_back(time); }
        };

        explicit NestedWriterFixture(const hgraph::TSValueTypeMetaData *collection_, bool is_set_, bool deferred_)
            : collection(collection_), is_set(is_set_), deferred(deferred_),
              graph(make_builder(collection_)), node(graph.graph().node_at(0)),
              writer_node(graph.graph().node_at(1)),
              writer(const_cast<hgraph::TSOutput &>(*writer_node.output(hgraph::MIN_DT).output()))
        {
            using namespace hgraph;
            runtime_detail::bind_nested_output_writer(writer.view(MIN_DT), node.output(MIN_DT));
            node.output(MIN_DT).data_view().subscribe(&target_wakes);
            writer.view(MIN_DT).data_view().subscribe(&link_wakes);
        }

        ~NestedWriterFixture()
        {
            node.output(hgraph::MIN_DT).data_view().unsubscribe(&target_wakes);
            writer.view(hgraph::MIN_DT).data_view().unsubscribe(&link_wakes);
        }

        static hgraph::GraphBuilder make_builder(const hgraph::TSValueTypeMetaData *collection)
        {
            using namespace hgraph;
            NodeTypeMetaData target;
            target.display_name = "nested_writer_target";
            target.output_schema = collection;
            target.node_kind = NodeKind::PullSource;
            NodeTypeMetaData terminal;
            terminal.display_name = "nested_writer_terminal";
            terminal.output_schema = collection;
            terminal.output_endpoint_schema = TSEndpointSchema::peered(collection);
            terminal.node_kind = NodeKind::PullSource;
            GraphBuilder builder;
            builder.add_node(NodeBuilder::native(std::move(target)));
            builder.add_node(NodeBuilder::native(std::move(terminal)));
            return builder;
        }

        void add(hgraph::DateTime time, const hgraph::Value &key)
        {
            auto view = writer.view(time);
            if (is_set) { REQUIRE(view.as_set().begin_mutation(time).add(key.view())); }
            else { view.as_dict().begin_mutation(time).set(key.view(), seven.view()); }
        }
        void remove(hgraph::DateTime time, const hgraph::Value &key)
        {
            auto view = writer.view(time);
            if (is_set) { REQUIRE(view.as_set().begin_mutation(time).remove(key.view())); }
            else { REQUIRE(view.as_dict().begin_mutation(time).erase(key.view())); }
        }
        void touch(hgraph::DateTime time, hgraph::DateTime at)
        {
            auto view = writer.view(time);
            if (is_set) { view.as_set().begin_mutation(at).touch(); }
            else { view.as_dict().begin_mutation(at).touch(); }
        }
        // Each step runs inside the owning node's evaluation when deferred.
        template <typename Write>
        void step(hgraph::DateTime time, const Write &write)
        {
            std::optional<hgraph::detail::DeferredTSDNotificationScope> evaluation;
            if (deferred)
            {
                evaluation.emplace(writer_node.data(), time);
                evaluation->add_forwarded_output(writer);
            }
            write();
        }
        [[nodiscard]] hgraph::DateTime link_time(hgraph::DateTime time)
        {
            return writer.view(time).data_view().tracking().last_modified_time;
        }
        void require_published(hgraph::DateTime time)
        {
            const auto view = writer.view(time);
            CHECK(view.modified());
            CHECK(view.last_modified_time() == time);
            CHECK(link_time(time) == time);
            CHECK(node.output(time).modified());
        }
        void clear_wakes()
        {
            target_wakes.times.clear();
            link_wakes.times.clear();
        }

        const hgraph::TSValueTypeMetaData *collection;
        bool is_set;
        bool deferred;
        hgraph::testing::MockRootGraph graph;
        hgraph::NodeView node;
        hgraph::NodeView writer_node;
        hgraph::TSOutput &writer;
        WakeLog target_wakes;
        WakeLog link_wakes;
        const hgraph::Value five{std::int32_t{5}}, eight{std::int32_t{8}}, seven{std::int32_t{7}};
    };
}  // namespace

TEST_CASE("Nested writer TSS and TSD links follow their target's clock on generic publication", "[forwarding]")
{
    // hgraph#2241: mark_modified, mark_empty_delta, invalidate and a stale
    // touch written through a nested writer's link publish on its target.
    // The link reads the target's tick at once, whether or not the owning
    // node defers the target's notifications.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *set = registry.tss(integer);
    const auto *dict = registry.tsd(integer, registry.ts(integer));
    const bool deferred = GENERATE(false, true);
    const auto *collection = GENERATE_COPY(set, dict);
    const bool is_set = collection == set;
    CAPTURE(deferred, is_set);
    NestedWriterFixture f{collection, is_set, deferred};
    auto &writer = f.writer;
    auto &node = f.node;

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1}, t3 = t2 + TimeDelta{1}, t4 = t3 + TimeDelta{1};
    const auto t5 = t4 + TimeDelta{1}, t6 = t5 + TimeDelta{1}, t7 = t6 + TimeDelta{1};
    const auto t8 = t7 + TimeDelta{1}, t9 = t8 + TimeDelta{1};
    f.step(t1, [&] { f.add(t1, f.five); });
    f.require_published(t1);

    // 1. A generic mark lands on the target and stamps the link.
    f.step(t2, [&] {
        writer.view(t2).begin_mutation(t2).mark_modified();
        f.require_published(t2);
    });
    f.require_published(t2);

    // 2. An explicit empty tick does the same.
    f.step(t3, [&] {
        writer.view(t3).begin_mutation(t3).mark_empty_delta();
        f.require_published(t3);
    });
    f.require_published(t3);

    // 3. The link records the target's withdrawal at once and reads invalid,
    // through the view and through the retained mutation scope.
    const auto require_withdrawn = [&] {
        const auto view = writer.view(t4);
        CHECK_FALSE(view.valid());
        CHECK_FALSE(view.modified());
        CHECK(view.last_modified_time() == MIN_DT);
        CHECK(f.link_time(t4) == t4);
        CHECK_FALSE(node.output(t4).valid());
    };
    f.clear_wakes();
    f.step(t4, [&] {
        auto mutation = writer.view(t4).begin_mutation(t4);
        REQUIRE(mutation.invalidate());
        CHECK_FALSE(mutation.modified());
        CHECK_FALSE(mutation.view().modified(t4));
        require_withdrawn();
    });
    require_withdrawn();
    CHECK(f.target_wakes.times == std::vector<DateTime>{t4});
    CHECK(f.link_wakes.times == std::vector<DateTime>{t4});

    // 4. A stale touch joins the window an inverse pair opened and cancelled.
    f.step(t5, [&] { f.add(t5, f.five); });
    f.step(t7, [&] {
        f.add(t7, f.eight);
        f.remove(t7, f.eight);
        CHECK_FALSE(writer.view(t7).modified());
        CHECK(writer.view(t7).last_modified_time() == t5);
        f.touch(t7, t6);
        f.require_published(t7);
    });
    f.require_published(t7);

    // A stale generic mark joins an open, cancelled window the same way. No
    // observer sees the historical time, and a later inverse pair in the
    // window cannot cancel the mark.
    const bool empty_mark = GENERATE(false, true);
    CAPTURE(empty_mark);
    f.clear_wakes();
    f.step(t9, [&] {
        f.add(t9, f.eight);
        f.remove(t9, f.eight);
        auto mutation = writer.view(t9).begin_mutation(t8);
        if (empty_mark) { mutation.mark_empty_delta(); }
        else { mutation.mark_modified(); }
        f.require_published(t9);
        CHECK(std::ranges::find(f.target_wakes.times, t8) == f.target_wakes.times.end());
        f.add(t9, f.eight);
        f.remove(t9, f.eight);
        f.require_published(t9);
    });
    f.require_published(t9);
    const auto at_window = [&](DateTime time) { return time == t9; };
    CHECK(std::ranges::all_of(f.target_wakes.times, at_window));
    CHECK(std::ranges::all_of(f.link_wakes.times, at_window));
    // A deferring node delivers each output's one wake at the flush.
    if (deferred) {
        CHECK(f.target_wakes.times == std::vector<DateTime>{t9});
        CHECK(f.link_wakes.times == std::vector<DateTime>{t9});
    }
}

TEST_CASE("Nested writer invalidate after a first TSS or TSD write wakes the link no more than its target",
          "[forwarding]")
{
    // hgraph#2241 review: an unset dictionary written and invalidated in one
    // deferred evaluation publishes nothing (TIME-7), so the link must not be
    // stamped. An unset set publishes that withdrawal: its clear hook always
    // publishes, so each output wakes once.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *set = registry.tss(integer);
    const auto *dict = registry.tsd(integer, registry.ts(integer));
    const bool deferred = GENERATE(false, true);
    const auto *collection = GENERATE_COPY(set, dict);
    const bool is_set = collection == set;
    const bool touch_first = GENERATE(false, true);
    CAPTURE(deferred, is_set, touch_first);
    NestedWriterFixture f{collection, is_set, deferred};

    const auto t1 = MIN_ST;
    f.step(t1, [&] {
        if (touch_first) { f.touch(t1, t1); }
        else { f.add(t1, f.five); }
        static_cast<void>(f.writer.view(t1).begin_mutation(t1).invalidate());
        CHECK_FALSE(f.writer.view(t1).valid());
        CHECK_FALSE(f.writer.view(t1).modified());
    });
    CHECK_FALSE(f.writer.view(t1).modified());
    CHECK_FALSE(f.node.output(t1).modified());
    // Without deferral each write wakes observers as it lands.
    if (deferred) {
        const auto expected = is_set ? std::vector<DateTime>{t1} : std::vector<DateTime>{};
        CHECK(f.target_wakes.times == expected);
        CHECK(f.link_wakes.times == expected);
    }
}

TEST_CASE("TSOutput REF stores TimeSeriesReference as value and delta")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *ref_int  = registry.ref(ts_int);

    TSOutput target{*ts_int};
    TSOutput ref_output{*ref_int};

    const auto t1 = MIN_ST + TimeDelta{1};
    const TimeSeriesReference reference{target.view(t1)};
    Value                     wrapped{reference};

    {
        auto mutation = ref_output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(wrapped.view()));
    }

    auto view = ref_output.view(t1);
    REQUIRE(view.valid());
    REQUIRE(view.modified());

    const auto  stored_value = view.value();
    const auto &stored       = stored_value.checked_as<TimeSeriesReference>();
    REQUIRE(stored.has_output());
    REQUIRE(stored.target_schema() == ts_int);
    REQUIRE(stored == reference);

    const auto  delta_value = view.delta_value();
    const auto &delta       = delta_value.checked_as<TimeSeriesReference>();
    REQUIRE(delta.has_output());
    REQUIRE(delta == reference);
}

TEST_CASE("TSOutput slot deltas are reclaimed lazily on the next mutation")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *tss      = registry.tss(int_meta);

    TSOutput output{*tss};
    auto     root = output.data_view();
    auto     set = root.as_set();

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    Value      one{1};

    // There is no eager cleanup: after adding at t1 the add delta stays physically
    // present (the data-layer accessor is raw) until the next mutation reclaims it.
    {
        auto mutation = set.begin_mutation(t1);
        REQUIRE(mutation.add(one.view()));
    }
    REQUIRE(range_count(set.added()) == 1);
    REQUIRE(set.contains(one.view()));

    // The next mutation (at t2) reclaims the t1 add delta via prepare_delta, then
    // records its own removal — no explicit cleanup call required.
    {
        auto mutation = set.begin_mutation(t2);
        REQUIRE(mutation.remove(one.view()));
    }
    REQUIRE(range_count(set.added()) == 0);
    REQUIRE(range_count(set.removed()) == 1);
    REQUIRE_FALSE(set.contains(one.view()));

    // Same-cycle add+remove cancels structurally; the next mutation reclaims it.
    const auto t3 = t2 + TimeDelta{1};
    {
        auto mutation = set.begin_mutation(t3);
        REQUIRE(mutation.add(one.view()));
        REQUIRE(mutation.remove(one.view()));
    }
    REQUIRE_FALSE(output.view(t3).modified());
    REQUIRE(output.view(t3).last_modified_time() == t2);
    REQUIRE(output.view(t3).valid());
    REQUIRE(range_count(set.removed()) == 0);
    REQUIRE_THROWS_AS(output.view(MIN_DT).begin_mutation(MIN_DT), std::invalid_argument);
}

TEST_CASE("forwarding TSS outputs preserve slot observer remove and erase protocol across rebinds")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *tss      = registry.tss(int_meta);

    TSOutput first{*tss};
    TSOutput second{*tss};
    TSOutput forwarding{TSEndpointSchema::peered(tss)};

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    Value      one{1};
    Value      two{2};

    auto link = forwarding.view(t1);
    link.bind_forwarding_target(first.view(t1));

    RecordingSlotObserver observer;
    auto link_data = link.data_view().borrowed_ref();
    auto link_set = link_data.as_set();
    link_set.subscribe_slot_observer(&observer);

    {
        auto first_data = first.data_view();
        auto mutation = first_data.as_set().begin_mutation(t1);
        REQUIRE(mutation.add(one.view()));
    }
    REQUIRE(std::ranges::find(observer.events, "insert:0") != observer.events.end());

    {
        auto first_data = first.data_view();
        auto mutation = first_data.as_set().begin_mutation(t2);
        REQUIRE(mutation.remove(one.view()));
    }
    REQUIRE(std::ranges::find(observer.events, "remove:0") != observer.events.end());

    {
        auto first_data = first.data_view();
        auto mutation = first_data.as_set().begin_mutation(t3);
        REQUIRE(mutation.add(two.view()));
    }
    REQUIRE(std::ranges::find(observer.events, "erase:0") != observer.events.end());

    link = forwarding.view(t3);
    link.bind_forwarding_target(second.view(t3));
    REQUIRE(observer.events.back() == "clear");

    observer.events.clear();
    {
        auto second_data = second.data_view();
        auto mutation = second_data.as_set().begin_mutation(t3);
        REQUIRE(mutation.add(one.view()));
    }
    REQUIRE(std::ranges::find(observer.events, "insert:0") != observer.events.end());

    link_data = link.data_view().borrowed_ref();
    link_set = link_data.as_set();
    link_set.unsubscribe_slot_observer(&observer);
}

TEST_CASE("forwarding TSS inputs preserve realized bindings for derived keys and rebind deltas")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *text = registry.value_type("str");
    const auto *base = registry.bundle(
        "tests.output", "PolymorphicSetBase", {{"id", integer}}, {}, true);
    const auto *small = registry.bundle(
        "tests.output", "PolymorphicSetSmall",
        {{"id", integer}, {"label", text}}, {base});
    const auto *large = registry.bundle(
        "tests.output", "PolymorphicSetLarge",
        {{"id", integer}, {"quantity", integer}}, {base});
    const auto *tss = registry.tss(base);

    const auto make_key = [&](const ValueTypeMetaData *schema, std::int32_t id) {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema)};
        builder.set("id", Value{id});
        if (schema == small) builder.set("label", Value{Str{"small"}});
        if (schema == large) builder.set("quantity", Value{std::int32_t{10}});
        return builder.build();
    };
    const Value small_key = make_key(small, 1);
    const Value large_key = make_key(large, 2);

    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope realization_scope{snapshot.get()};
    TSOutput first{*tss};
    TSOutput second{*tss};
    TSOutput forwarding{TSEndpointSchema::peered(tss)};

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    forwarding.view(t1).bind_forwarding_target(first.view(t1));

    {
        auto first_data = first.data_view();
        auto mutation = first_data.as_set().begin_mutation(t1);
        REQUIRE(mutation.add(small_key.view()));
        REQUIRE(mutation.add(large_key.view()));
    }
    auto forwarding_data = forwarding.data_view();
    current_delta_checks::check(first.data_view(), t1);
    current_delta_checks::check(forwarding_data, t1);
    auto linked = forwarding_data.as_set();
    REQUIRE(linked.layout().key_binding == ValuePlanFactory::instance().type_for(base));
    std::vector<const ValueTypeMetaData *> added;
    for (const auto &key : linked.added()) added.push_back(key.concrete().schema());
    REQUIRE(added == std::vector<const ValueTypeMetaData *>{small, large});

    {
        auto first_data = first.data_view();
        auto mutation = first_data.as_set().begin_mutation(t2);
        REQUIRE(mutation.remove(small_key.view()));
    }
    std::vector<const ValueTypeMetaData *> removed;
    for (const auto &key : linked.removed()) removed.push_back(key.concrete().schema());
    REQUIRE(removed == std::vector<const ValueTypeMetaData *>{small});

    {
        auto second_data = second.data_view();
        auto mutation = second_data.as_set().begin_mutation(t3);
        REQUIRE(mutation.add(small_key.view()));
    }
    forwarding.view(t3).bind_forwarding_target(second.view(t3));
    forwarding_data = forwarding.data_view();
    linked = forwarding_data.as_set();
    std::vector<const ValueTypeMetaData *> current;
    for (const auto &key : linked.values()) current.push_back(key.concrete().schema());
    REQUIRE(current == std::vector<const ValueTypeMetaData *>{small});
}

TEST_CASE("sampled forwarding rebind publishes a valid-to-invalid transition")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts       = registry.ts(int_meta);

    TSOutput valid_source{*ts};
    TSOutput invalid_source{*ts};
    TSOutput forwarding{TSEndpointSchema::peered(ts)};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    Value value{11};
    REQUIRE(valid_source.view(t1).begin_mutation(t1).copy_value_from(value.view()));
    forwarding.view(t1).bind_forwarding_target(valid_source.view(t1));
    REQUIRE(forwarding.view(t1).valid());

    RecordingNotifiable observer;
    forwarding.data_view().subscribe(&observer);
    forwarding.view(t2).bind_forwarding_target_sampled(invalid_source.view(t2));

    REQUIRE_FALSE(forwarding.view(t2).valid());
    REQUIRE(observer.notified == std::vector<DateTime>{t2});
    forwarding.data_view().unsubscribe(&observer);
}

TEST_CASE("TSOutput non-peered TSD realizes closed-union keys")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle(
        "tests.output", "ForwardingBaseKey", {{"id", int_meta}});
    const auto *derived = registry.bundle(
        "tests.output", "ForwardingDerivedKey",
        {{"id", int_meta}, {"priority", int_meta}}, {base});
    const auto *ts_int = registry.ts(int_meta);
    const auto *tsd = registry.tsd(base, ts_int);

    BundleBuilder key_builder{ValuePlanFactory::instance().type_for(derived)};
    key_builder.set("id", Value{std::int32_t{7}}.view());
    key_builder.set("priority", Value{std::int32_t{3}}.view());
    Value key = key_builder.build();

    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope realization_scope{snapshot.get()};
    TSOutput output{
        TSEndpointSchema::non_peered_dict(tsd, TSEndpointSchema::peered(ts_int))};

    auto output_data = output.data_view();
    auto output_dict = output_data.as_dict();
    REQUIRE(output_dict.layout().key_binding == snapshot->type_for(base));
    auto output_view = output.view(MIN_ST);
    auto mutation = output_view.as_dict().begin_mutation(MIN_ST);
    auto element = mutation.at(key.view());
    REQUIRE(element.valid());
    auto current_view = output.view(MIN_ST);
    REQUIRE(current_view.as_dict().contains(key.view()));
}

TEST_CASE("TSOutput root parent is reattached after copy and move")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};

    Value one{1};
    Value two{2};
    Value three{3};

    TSOutput source{*ts_int};
    {
        auto mutation = source.view(t1).begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(one.view()));
    }

    TSOutput copied{source};
    REQUIRE(copied.data_view().has_parent());
    {
        auto mutation = copied.view(t2).begin_mutation(t2);
        REQUIRE(mutation.copy_value_from(two.view()));
    }
    REQUIRE(copied.view(t2).modified());

    TSOutput moved{std::move(copied)};
    REQUIRE(moved.data_view().has_parent());
    {
        auto mutation = moved.view(t3).begin_mutation(t3);
        REQUIRE(mutation.copy_value_from(three.view()));
    }
    REQUIRE(moved.view(t3).modified());
}

TEST_CASE("TSOutputView all_valid checks immediate fixed bundle children")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsb      = registry.tsb("TSOutputAllValidBundle", {{"a", ts_int}, {"b", ts_int}});

    TSOutput output{*tsb};

    const auto t1 = MIN_ST;
    Value      one{1};
    Value      two{2};

    auto root = output.data_view();
    auto bundle = root.as_bundle();
    auto a = bundle.field("a");
    auto b = bundle.field("b");

    {
        auto mutation = a.begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(one.view()));
    }

    auto partially_valid = output.view(t1);
    REQUIRE(partially_valid.valid());
    REQUIRE_FALSE(partially_valid.all_valid());

    {
        auto mutation = b.begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(two.view()));
    }

    auto fully_valid = output.view(t1);
    REQUIRE(fully_valid.valid());
    REQUIRE(fully_valid.all_valid());

    auto fully_valid_bundle = fully_valid.as_bundle();
    REQUIRE(fully_valid_bundle.field("a").value().checked_as<std::int32_t>() == 1);
    REQUIRE(fully_valid_bundle.field("b").value().checked_as<std::int32_t>() == 2);
}

TEST_CASE("forwarding output trees can follow endpoints that bind later")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsb      = registry.tsb("LateBoundForwardingBundle", {{"value", ts_int}});

    TSOutput endpoint{TSEndpointSchema::non_peered(
        tsb, {TSEndpointSchema::peered(ts_int)})};
    TSOutput target{TSEndpointSchema::non_peered(
        tsb, {TSEndpointSchema::peered(ts_int)})};
    TSOutput source{*tsb};

    REQUIRE(bind_forwarding_output_tree_to_source(
        target.view(MIN_ST), endpoint.view(MIN_ST), false,
        ForwardingSourceMode::PreserveEndpoint));
    REQUIRE_FALSE(target.view(MIN_ST).valid());

    Value value{17};
    auto endpoint_view = endpoint.view(MIN_ST);
    auto endpoint_bundle = endpoint_view.as_bundle();
    auto source_view = source.view(MIN_ST);
    auto source_bundle = source_view.as_bundle();
    endpoint_bundle.field("value").bind_forwarding_target(
        source_bundle.field("value"));
    REQUIRE(source_bundle.field("value")
                .begin_mutation(MIN_ST)
                .copy_value_from(value.view()));

    auto target_view = target.view(MIN_ST);
    auto target_bundle = target_view.as_bundle();
    const auto forwarded_value = target_bundle.field("value");
    REQUIRE(forwarded_value.valid());
    CHECK(forwarded_value.value().checked_as<std::int32_t>() == 17);
    current_delta_checks::check(target.data_view(), MIN_ST + MIN_TD);
}

TEST_CASE("TSBOutputView keys range retains the output view as its context")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsb      = registry.tsb(
        "TSOutputKeysBundle", {{"left", ts_int}, {"right", ts_int}});

    TSOutput output{*tsb};
    auto     root   = output.view(MIN_ST);
    auto     bundle = root.as_bundle();

    std::vector<std::string> keys;
    for (std::string_view key : bundle.keys()) { keys.emplace_back(key); }

    REQUIRE(keys == std::vector<std::string>{"left", "right"});
}

TEST_CASE("TSData observers notify at the modified level and bubble to parents")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsb      = registry.tsb("TSOutputObserverBundle", {{"a", ts_int}, {"b", ts_int}});

    TSOutput output{*tsb};
    auto     root = output.data_view();
    auto     bundle = root.as_bundle();
    auto     a = bundle.field("a");
    auto     b = bundle.field("b");

    RecordingNotifiable root_observer;
    RecordingNotifiable a_observer;
    RecordingNotifiable a_second_observer;
    RecordingNotifiable b_observer;

    output.subscribe(&root_observer);
    a.subscribe(&a_observer);
    a.subscribe(&a_second_observer);
    b.subscribe(&b_observer);

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};

    Value one{1};
    Value two{2};
    Value three{3};

    {
        auto mutation = a.begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(one.view()));
    }

    CHECK(root_observer.notified == std::vector<DateTime>{t1});
    CHECK(a_observer.notified == std::vector<DateTime>{t1});
    CHECK(a_second_observer.notified == std::vector<DateTime>{t1});
    CHECK(b_observer.notified.empty());

    {
        auto mutation = a.begin_mutation(t1);
        REQUIRE_FALSE(mutation.copy_value_from(two.view()));
    }

    CHECK(root_observer.notified == std::vector<DateTime>{t1});
    CHECK(a_observer.notified == std::vector<DateTime>{t1});
    CHECK(a_second_observer.notified == std::vector<DateTime>{t1});

    {
        auto mutation = b.begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(three.view()));
    }

    CHECK(root_observer.notified == std::vector<DateTime>{t1});
    CHECK(b_observer.notified == std::vector<DateTime>{t1});

    a.unsubscribe(&a_observer);
    {
        auto mutation = a.begin_mutation(t2);
        REQUIRE(mutation.copy_value_from(two.view()));
    }

    CHECK(root_observer.notified == std::vector<DateTime>{t1, t2});
    CHECK(a_observer.notified == std::vector<DateTime>{t1});
    CHECK(a_second_observer.notified == std::vector<DateTime>{t1, t2});

    a.unsubscribe(&a_second_observer);
    {
        auto mutation = a.begin_mutation(t3);
        REQUIRE(mutation.copy_value_from(three.view()));
    }

    CHECK(root_observer.notified == std::vector<DateTime>{t1, t2, t3});
    CHECK(a_second_observer.notified == std::vector<DateTime>{t1, t2});

    output.unsubscribe(&root_observer);
    b.unsubscribe(&b_observer);
}

TEST_CASE("TSData observers support reentrant subscribe and unsubscribe")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);

    TSOutput output{*ts_int};
    auto     observed = output.data_view();

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    Value      one{1};
    Value      two{2};
    Value      three{3};

    SelfUnsubscribingNotifiable self_unsubscribing;
    RecordingNotifiable         survivor;
    self_unsubscribing.observed = observed.borrowed_ref();
    observed.subscribe(&self_unsubscribing);
    observed.subscribe(&survivor);
    REQUIRE(observed.observer_count() == 2);

    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(one.view()));
    }

    CHECK(self_unsubscribing.notified == std::vector<DateTime>{t1});
    CHECK(survivor.notified == std::vector<DateTime>{t1});
    CHECK(observed.observer_count() == 1);

    {
        auto mutation = output.view(t2).begin_mutation(t2);
        REQUIRE(mutation.copy_value_from(two.view()));
    }

    CHECK(self_unsubscribing.notified == std::vector<DateTime>{t1});
    CHECK(survivor.notified == std::vector<DateTime>{t1, t2});
    observed.unsubscribe(&survivor);
    REQUIRE_FALSE(observed.has_observers());

    RemovingNotifiable remover;
    RecordingNotifiable removed_before_notify;
    RecordingNotifiable after_removed;
    remover.observed = observed.borrowed_ref();
    remover.target   = &removed_before_notify;
    observed.subscribe(&remover);
    observed.subscribe(&removed_before_notify);
    observed.subscribe(&after_removed);

    {
        auto mutation = output.view(t3).begin_mutation(t3);
        REQUIRE(mutation.copy_value_from(three.view()));
    }

    CHECK(remover.notified == std::vector<DateTime>{t3});
    CHECK(removed_before_notify.notified.empty());
    CHECK(after_removed.notified == std::vector<DateTime>{t3});
    CHECK(observed.observer_count() == 2);

    observed.unsubscribe(&remover);
    observed.unsubscribe(&after_removed);
    REQUIRE_FALSE(observed.has_observers());

    const auto t4 = t3 + TimeDelta{1};
    const auto t5 = t4 + TimeDelta{1};
    Value      four{4};
    Value      five{5};
    AddingNotifiable adding;
    RecordingNotifiable added_later;
    adding.observed = observed.borrowed_ref();
    adding.target   = &added_later;
    observed.subscribe(&adding);

    {
        auto mutation = output.view(t4).begin_mutation(t4);
        REQUIRE(mutation.copy_value_from(four.view()));
    }

    CHECK(adding.notified == std::vector<DateTime>{t4});
    CHECK(added_later.notified.empty());
    CHECK(observed.observer_count() == 2);

    {
        auto mutation = output.view(t5).begin_mutation(t5);
        REQUIRE(mutation.copy_value_from(five.view()));
    }

    CHECK(adding.notified == std::vector<DateTime>{t4, t5});
    CHECK(added_later.notified == std::vector<DateTime>{t5});

    observed.unsubscribe(&adding);
    observed.unsubscribe(&added_later);

    const auto t6 = t5 + TimeDelta{1};
    const auto t7 = t6 + TimeDelta{1};
    Value      six{6};
    Value      seven{7};
    ReplacingNotifiable replacing;
    RecordingNotifiable replaced;
    RecordingNotifiable replacement;
    replacing.observed    = observed.borrowed_ref();
    replacing.removed     = &replaced;
    replacing.replacement = &replacement;
    observed.subscribe(&replacing);
    observed.subscribe(&replaced);

    {
        auto mutation = output.view(t6).begin_mutation(t6);
        REQUIRE(mutation.copy_value_from(six.view()));
    }

    CHECK(replacing.notified == std::vector<DateTime>{t6});
    CHECK(replaced.notified.empty());
    CHECK(replacement.notified.empty());
    CHECK(observed.observer_count() == 1);

    {
        auto mutation = output.view(t7).begin_mutation(t7);
        REQUIRE(mutation.copy_value_from(seven.view()));
    }

    CHECK(replacement.notified == std::vector<DateTime>{t7});
    observed.unsubscribe(&replacement);
}

TEST_CASE("TSData observers compact nested removals before ordinary removal", "[observers]")
{
    using namespace hgraph;

    struct CallbackNotifiable : Notifiable
    {
        std::function<void(DateTime)> callback;
        void notify(DateTime time) override { callback(time); }
    };

    TSDataObserverSet observers;
    CallbackNotifiable remover;
    RecordingNotifiable removed_before_turn;
    RecordingNotifiable survivor;
    RecordingNotifiable second_survivor;
    RecordingNotifiable removed_tail;

    observers.subscribe(&remover);
    observers.subscribe(&removed_before_turn);
    observers.subscribe(&survivor);
    observers.subscribe(&second_survivor);
    observers.subscribe(&removed_tail);

    bool throw_after_nested = false;
    SECTION("outer notification completes") {}
    SECTION("outer notification throws") { throw_after_nested = true; }

    remover.callback = [&](DateTime time) {
        observers.unsubscribe(&remover);
        observers.unsubscribe(&removed_before_turn);
        observers.unsubscribe(&removed_tail);
        REQUIRE(observers.size() == 2);
        observers.notify(time);
        REQUIRE(observers.size() == 2);
        if (throw_after_nested) { throw std::runtime_error("observer failed"); }
    };

    if (throw_after_nested)
    {
        REQUIRE_THROWS_AS(observers.notify(MIN_ST), std::runtime_error);
    }
    else { observers.notify(MIN_ST); }

    CHECK(removed_before_turn.notified.empty());
    CHECK(removed_tail.notified.empty());
    CHECK(survivor.notified.size() == (throw_after_nested ? 1 : 2));
    CHECK(second_survivor.notified == survivor.notified);
    REQUIRE(observers.size() == 2);

    observers.unsubscribe(&second_survivor);
    CHECK(observers.size() == 1);
    CHECK(observers.contains(&survivor));
    CHECK(observers.dynamic_storage_metrics().reserved_bytes == 0);
    observers.unsubscribe(&survivor);
    CHECK(observers.empty());
}

TEST_CASE("TSOutputView delegates validity through slot TSData ops")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *tss      = registry.tss(int_meta);
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsd      = registry.tsd(int_meta, ts_int);

    const auto t1 = MIN_ST;
    Value      one{1};

    TSOutput set_output{*tss};
    REQUIRE(set_output.view(t1).type_ref() == set_output.type_ref());
    REQUIRE_FALSE(set_output.view(t1).valid());
    REQUIRE_FALSE(set_output.view(t1).all_valid());

    auto set_root = set_output.data_view();
    auto set      = set_root.as_set();
    {
        auto mutation = set.begin_mutation(t1);
        REQUIRE(mutation.add(one.view()));
    }

    REQUIRE(set_output.view(t1).valid());
    REQUIRE(set_output.view(t1).all_valid());

    TSOutput dict_output{*tsd};
    auto     dict_root = dict_output.data_view();
    auto     dict      = dict_root.as_dict();
    REQUIRE_FALSE(dict_output.view(t1).all_valid());
    Value    key{7};
    Value    value{42};

    {
        auto mutation = dict.begin_mutation(t1);
        static_cast<void>(mutation.at(key.view()));
    }

    REQUIRE(dict_output.view(t1).valid());
    // A live key does not imply a valid child value.
    REQUIRE_FALSE(dict_output.view(t1).all_valid());

    {
        auto child = dict.at(key.view());
        auto mutation = child.begin_mutation(t1);
        REQUIRE(mutation.copy_value_from(value.view()));
    }

    REQUIRE(dict_output.view(t1).all_valid());
    const auto t2 = t1 + TimeDelta{1};
    {
        auto child = dict.at(key.view());
        auto mutation = child.begin_mutation(t2);
        REQUIRE(mutation.invalidate());
    }
    REQUIRE(dict_output.view(t2).valid());
    REQUIRE_FALSE(dict_output.view(t2).all_valid());
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
    }
    // Removed children remain allocated until slot cleanup, but no longer count.
    REQUIRE(dict_output.view(t2).all_valid());
    {
        auto mutation = dict.begin_mutation(t2 + TimeDelta{1});
        static_cast<void>(mutation.at(key.view()));
    }
    REQUIRE_FALSE(dict_output.view(t2 + TimeDelta{1}).all_valid());
}

TEST_CASE("TSOutput shape casts return endpoint views for slot collections")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *tss      = registry.tss(int_meta);
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsd      = registry.tsd(int_meta, ts_int);

    const auto t1 = MIN_ST;
    Value      one{1};
    Value      key{7};
    Value      value{42};

    TSOutput set_output{*tss};
    auto     set_view = set_output.view(t1);
    auto     set = set_view.as_set();
    REQUIRE(set.base().type_ref() == set_output.type_ref());
    {
        auto mutation = set.begin_mutation(t1);
        REQUIRE(mutation.add(one.view()));
    }
    auto current_set_view = set_output.view(t1);
    auto current_set = current_set_view.as_set();
    REQUIRE(current_set.contains(one.view()));
    REQUIRE(range_count(current_set.data_view().values()) == 1);

    TSOutput dict_output{*tsd};
    auto     dict_view = dict_output.view(t1);
    auto     dict = dict_view.as_dict();
    REQUIRE(dict.base().type_ref() == dict_output.type_ref());
    {
        auto mutation = dict.begin_mutation(t1);
        auto child = mutation.at(key.view());
        auto child_mutation = child.begin_mutation(t1);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto current_dict_view = dict_output.view(t1);
    auto current_dict = current_dict_view.as_dict();
    REQUIRE(current_dict.contains(key.view()));
    auto child = current_dict.at(key.view());
    REQUIRE(child.valid());
    REQUIRE(child.value().checked_as<std::int32_t>() == 42);
    REQUIRE(range_count(current_dict.values()) == 1);
    REQUIRE(range_count(current_dict.items()) == 1);
    auto data_values = current_dict.data_view().values();
    auto data_items  = current_dict.data_view().items();
    REQUIRE(range_count(data_values) == 1);
    REQUIRE(range_count(data_items) == 1);
}

TEST_CASE("TSOutputView delegates window all_valid through TSData ops")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *tsw      = registry.tsw(int_meta, 2, 2);

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    Value      one{1};
    Value      two{2};

    TSOutput output{*tsw};
    auto     root = output.data_view();
    auto     window = root.as_window();

    {
        auto mutation = window.begin_mutation(t1);
        mutation.push(one.view());
    }

    // A window has a current value from its first element. The minimum period
    // controls window readiness, not whether the window exists.
    REQUIRE(output.view(t1).valid());
    REQUIRE_FALSE(output.view(t1).all_valid());

    {
        auto mutation = window.begin_mutation(t2);
        mutation.push(two.view());
    }

    REQUIRE(output.view(t2).valid());
    REQUIRE(output.view(t2).all_valid());
    auto current_view   = output.view(t2);
    auto current_window = current_view.as_window();
    auto values         = current_window.data_view().values();
    auto time_values    = current_window.data_view().time_values();
    auto value_times    = current_window.data_view().value_times();
    REQUIRE(range_count(values) == 2);
    REQUIRE(range_count(time_values) == 2);
    REQUIRE(range_count(value_times) == 2);
}

// Delta clocks are monotonic (GitHub issue #38): a record carrying an older
// time — a freshly bound link replaying its source's historical timestamp —
// must neither rewind tracking state nor rebase a slot store's delta window
// (that would erase sibling marks already recorded this cycle).
TEST_CASE("TSDataTracking ignores records older than the current time")
{
    using namespace hgraph;

    TSDataTracking tracking{};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    REQUIRE(tracking.record_modified(t2));
    REQUIRE(tracking.last_modified_time == t2);
    REQUIRE_FALSE(tracking.record_modified(t1));
    REQUIRE(tracking.last_modified_time == t2);
    REQUIRE_FALSE(tracking.record_modified(t2));
}

TEST_CASE("TSD delta window survives a stale child record within the cycle")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *key_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(key_meta);
    const auto *tsd_meta = registry.tsd(key_meta, ts_int);

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    TSOutput output{*tsd_meta};
    Value    key_a{10};
    Value    key_b{20};
    Value    one{1};
    Value    two{2};
    {
        auto output_view = output.view(t2);
        auto dict = output_view.as_dict();
        auto mutation = dict.begin_mutation(t2);
        mutation.set(key_a.view(), one.view());
        mutation.set(key_b.view(), two.view());
    }

    auto data = output.data_view();
    auto dict = data.as_dict();
    const auto slot_a = dict.find_slot(key_a.view());
    const auto slot_b = dict.find_slot(key_b.view());
    REQUIRE(dict.slot_added(slot_a));
    REQUIRE(dict.slot_added(slot_b));
    REQUIRE(dict.slot_modified(slot_a));
    REQUIRE(dict.slot_modified(slot_b));

    // Replay a stale (t1) child record into the t2 window — the pre-fix
    // behaviour rebased the delta window and wiped the sibling marks.
    const auto &table = *data.storage_type().ops();
    table.record_child_modified_impl(table.context, const_cast<void *>(data.data()), slot_a, t1);

    REQUIRE(dict.slot_added(slot_a));
    REQUIRE(dict.slot_added(slot_b));
    REQUIRE(dict.slot_modified(slot_a));
    REQUIRE(dict.slot_modified(slot_b));
    REQUIRE(data.modified(t2));
}

TEST_CASE("TSD child publication preserves the earlier key membership clock")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    Value key{std::int32_t{1}};
    Value value{std::int32_t{42}};

    TSOutput output{*dict_schema};
    {
        auto view = output.view(t1);
        auto mutation = view.as_dict().begin_mutation(t1);
        static_cast<void>(mutation.at(key.view()));
    }

    auto before_view = output.data_view();
    auto before = before_view.as_dict();
    const auto slot = before.find_slot(key.view());
    REQUIRE(slot != TS_DATA_NO_CHILD_ID);
    REQUIRE_FALSE(before.slot_added(slot));
    REQUIRE(before.membership_slot_added(slot));
    REQUIRE(before.key_set().base().modified(t1));
    REQUIRE(std::ranges::distance(before.key_set().added()) == 1);

    {
        auto view = output.view(t2);
        auto child = view.as_dict().at(key.view());
        auto mutation = child.begin_mutation(t2);
        REQUIRE(mutation.copy_value_from(value.view()));
    }

    auto after_view = output.data_view();
    auto after = after_view.as_dict();
    REQUIRE(after.slot_added(slot));
    REQUIRE(after.slot_modified(slot));
    REQUIRE_FALSE(after.membership_slot_added(slot));
    REQUIRE_FALSE(after.key_set().base().modified(t2));
    REQUIRE(after.key_set().base().last_modified_time() == t1);
    REQUIRE(std::ranges::empty(after.key_set().added()));
}

TEST_CASE("TSD structural ranges ignore stale bits when only the root reticks")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    Value removed_key{std::int32_t{1}};
    Value surviving_key{std::int32_t{2}};
    Value initial{std::int32_t{10}};

    TSOutput output{*dict_schema};
    {
        auto output_view = output.view(t1);
        auto mutation = output_view.as_dict().begin_mutation(t1);
        mutation.set(removed_key.view(), initial.view());
        mutation.set(surviving_key.view(), initial.view());
    }
    {
        auto output_view = output.view(t2);
        auto mutation = output_view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(removed_key.view()));
    }

    auto data = output.data_view();
    REQUIRE(data.as_dict().structural_delta_current(t2));

    // A referenced child can stamp the exposed root without advancing the
    // root's TSD delta window. The old removal bits must not be republished.
    const auto &ops = *data.storage_type().ops();
    auto *tracking = ops.mutable_tracking_impl(ops.context, const_cast<void *>(data.data()));
    REQUIRE(tracking != nullptr);
    REQUIRE(tracking->record_modified(t3));
    auto output_view = output.view(t3);
    auto current = output_view.as_dict();
    REQUIRE(current.modified());
    REQUIRE_FALSE(current.data_view().structural_delta_current(t3));
    CHECK(range_count(current.added_keys()) == 0);
    CHECK(range_count(current.added_values()) == 0);
    CHECK(range_count(current.added_items()) == 0);
    CHECK(range_count(current.removed_keys()) == 0);
    CHECK(range_count(current.removed_values()) == 0);
    CHECK(range_count(current.removed_items()) == 0);
}

// GitHub issue #1922: a key written, erased and restored within one cycle is
// live at the end of that cycle carrying this cycle's value, so the dictionary
// must report it modified — exactly as a single final write does. The child's
// clock already covers the window by the time of the restoring write, so that
// write no longer bubbles a modification; insertion has to restore the slot
// mark that the erase cleared. The same must hold for an already-held key
// erased and restored twice.
TEST_CASE("TSD key erased and restored within one cycle is reported modified")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);

    const auto start = MIN_ST;
    const auto now = start + TimeDelta{1};
    Value seed_key{std::int32_t{1}};
    Value initial{std::int32_t{10}};

    for (const bool held : {false, true})
    {
        const std::int32_t key_id = held ? 1 : 7;
        Value key{key_id};
        Value middle{std::int32_t{held ? 11 : 1}};
        Value restored{std::int32_t{held ? 12 : 2}};

        TSOutput output{*dict_schema};
        {
            auto start_view = output.view(start);
            auto mutation = start_view.data_view().as_dict().begin_mutation(start);
            mutation.set(seed_key.view(), initial.view());
        }

        auto view = output.view(now);
        auto dict = view.data_view().as_dict();
        auto mutation = dict.begin_mutation(now);
        if (held) { REQUIRE(mutation.erase(key.view())); }
        mutation.set(key.view(), middle.view());
        REQUIRE(mutation.erase(key.view()));
        mutation.set(key.view(), restored.view());

        const auto entry = dict.at(key.view());
        REQUIRE(entry.has_current_value());
        REQUIRE(entry.value().equals(restored.view()));
        CHECK(entry.modified(now));
        CHECK(dict.modified(now));

        std::vector<std::int32_t> modified_keys;
        for (const auto &[modified_key, value] : dict.modified_items(now))
        {
            modified_keys.push_back(modified_key.checked_as<std::int32_t>());
            CHECK(value.has_current_value());
            CHECK(value.value().equals(restored.view()));
        }
        CHECK(modified_keys == std::vector<std::int32_t>{key_id});

        CHECK(range_count(dict.removed_keys()) == 0);
        CHECK(range_count(dict.removed_items()) == 0);
        if (held)
        {
            CHECK(range_count(dict.added_keys()) == 0);
        }
        else
        {
            std::size_t added_count = 0;
            for (const auto added : dict.added_keys())
            {
                ++added_count;
                CHECK(added.equals(key.view()));
            }
            CHECK(added_count == 1);
        }

        const auto delta = dict.delta_value(now).as_bundle();
        CHECK(delta.at("removed").as_set().empty());
        REQUIRE(delta.at("modified").as_map().contains(key.view()));
        CHECK(delta.at("modified").as_map().at(key.view()).checked_as<std::int32_t>() ==
              restored.view().checked_as<std::int32_t>());
    }
}

// Issue #2005: a TSD output whose writes cancel out to an empty net delta in
// one evaluation must not tick (neither the dictionary nor its key set), and
// freshly added child slots removed in the same cycle are reclaimed immediately.
TEST_CASE("TSD same-cycle add then erase cancels without ticking or retaining child slots")
{
    using namespace hgraph;

    auto       &registry    = TypeRegistry::instance();
    const auto *integer     = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_integer  = registry.ts(integer);
    const auto *dict_schema = registry.tsd(integer, ts_integer);
    const auto *nested_schema = registry.tsd(integer, dict_schema);

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};

    SECTION("already-valid flat TSD rewinds clock and reclaims the cancelled slot")
    {
        TSOutput output{*dict_schema};
        Value    held_key{std::int32_t{1}};
        Value    held_val{std::int32_t{10}};
        Value    tmp_key{std::int32_t{7}};
        Value    tmp_val{std::int32_t{99}};

        {
            auto view = output.view(t1);
            view.as_dict().begin_mutation(t1).set(held_key.view(), held_val.view());
        }

        std::size_t tmp_slot = TS_DATA_NO_CHILD_ID;
        {
            auto view = output.view(t2);
            auto dict = view.data_view().as_dict();
            auto mut  = dict.begin_mutation(t2);
            mut.set(tmp_key.view(), tmp_val.view());
            tmp_slot = dict.find_slot(tmp_key.view());
            REQUIRE(tmp_slot != TS_DATA_NO_CHILD_ID);
            REQUIRE(dict.modified(t2));
            REQUIRE(mut.erase(tmp_key.view()));
        }

        auto after = output.view(t2);
        auto dict  = after.data_view().as_dict();
        CHECK_FALSE(after.modified());
        CHECK(after.last_modified_time() == t1);
        CHECK_FALSE(dict.key_set().modified(t2));
        CHECK(dict.key_set().last_modified_time() == t1);
        CHECK_FALSE(dict.contains(tmp_key.view()));
        CHECK_FALSE(dict.slot_occupied(tmp_slot));
        CHECK(dict.contains(held_key.view()));
        CHECK(dict.at(held_key.view()).value().checked_as<std::int32_t>() == 10);
        CHECK(range_count(dict.added_keys()) == 0);
        CHECK(range_count(dict.removed_keys()) == 0);
        CHECK(range_count(dict.modified_items(t2)) == 0);

        // Mixed: updating a held key while cancelling a transient key ticks the
        // dictionary for the held key without ticking key_set.
        Value held_val2{std::int32_t{11}};
        {
            auto view = output.view(t3);
            auto mut  = view.data_view().as_dict().begin_mutation(t3);
            mut.set(held_key.view(), held_val2.view());
            mut.set(tmp_key.view(), tmp_val.view());
            REQUIRE(mut.erase(tmp_key.view()));
        }
        auto mixed = output.view(t3);
        auto mdict = mixed.data_view().as_dict();
        CHECK(mixed.modified());
        CHECK(mixed.last_modified_time() == t3);
        CHECK_FALSE(mdict.key_set().modified(t3));
        CHECK(mdict.key_set().last_modified_time() == t1);
        CHECK(range_count(mdict.added_keys()) == 0);
        CHECK(range_count(mdict.removed_keys()) == 0);
        CHECK(range_count(mdict.modified_items(t3)) == 1);
    }

    SECTION("nested TSD inner cancellation rewinds outer and outer erase reclaims nested child")
    {
        TSOutput output{*nested_schema};
        Value    outer1{std::int32_t{1}};
        Value    outer2{std::int32_t{2}};
        Value    inner10{std::int32_t{10}};
        Value    inner20{std::int32_t{20}};
        Value    v100{std::int32_t{100}};
        Value    v200{std::int32_t{200}};

        {
            auto view  = output.view(t1);
            auto outer = view.data_view().as_dict().begin_mutation(t1);
            auto inner_view = outer.at(outer1.view());
            inner_view.as_dict().begin_mutation(t1).set(inner10.view(), v100.view());
        }

        // Inner add+erase inside a held outer key rewinds both inner and outer.
        {
            auto view       = output.view(t2);
            auto outer      = view.data_view().as_dict();
            auto inner_view = outer.at(outer1.view());
            auto inner      = inner_view.as_dict().begin_mutation(t2);
            inner.set(inner20.view(), v200.view());
            REQUIRE(inner.erase(inner20.view()));
        }
        {
            auto after = output.view(t2);
            auto outer = after.data_view().as_dict();
            CHECK_FALSE(after.modified());
            CHECK(after.last_modified_time() == t1);
            CHECK_FALSE(outer.at(outer1.view()).modified(t2));
            CHECK(outer.at(outer1.view()).last_modified_time() == t1);
        }

        // Outer add + inner write + outer erase reclaims the nested child slot so
        // re-adding outer2 in the same cycle starts clean without leaking inner10.
        {
            auto view        = output.view(t2);
            auto outer       = view.data_view().as_dict().begin_mutation(t2);
            auto inner2_view = outer.at(outer2.view());
            inner2_view.as_dict().begin_mutation(t2).set(inner10.view(), v100.view());
            const auto outer2_slot = outer.find_slot(outer2.view());
            REQUIRE(outer2_slot != TS_DATA_NO_CHILD_ID);
            REQUIRE(outer.erase(outer2.view()));
            CHECK_FALSE(output.view(t2).modified());
            CHECK(output.view(t2).last_modified_time() == t1);
            CHECK_FALSE(outer.slot_occupied(outer2_slot));

            auto inner2_fresh = outer.at(outer2.view());
            inner2_fresh.as_dict().begin_mutation(t2).set(inner20.view(), v200.view());
        }
        {
            auto after       = output.view(t2);
            auto outer       = after.data_view().as_dict();
            auto inner2_view = outer.at(outer2.view());
            auto inner2      = inner2_view.as_dict();
            CHECK(after.modified());
            CHECK_FALSE(inner2.contains(inner10.view()));
            REQUIRE(inner2.contains(inner20.view()));
            CHECK(inner2.at(inner20.view()).value().checked_as<std::int32_t>() == 200);
        }
    }
}

TEST_CASE("dynamic TSL forwarding resize publishes empty and rejects unbound targets")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *schema = registry.tsl(registry.ts(integer));
    const auto endpoint = TSEndpointSchema::peered(schema);
    constexpr auto error = "TSInput target-link list resize requires a bound target output";
    const auto t1 = MIN_ST;
    const auto t2 = t1 + MIN_TD;
    TSOutput producer{schema}, unbound{endpoint}, inner{endpoint}, outer{endpoint};

    for (const std::size_t size : {std::size_t{0}, std::size_t{2}})
    {
        auto view = unbound.view(t1);
        CHECK_THROWS_WITH(view.as_list().resize(size), error);
        CHECK(view.last_modified_time() == MIN_DT);
    }

    outer.view(t1).bind_forwarding_target(inner.view(t1));
    for (const std::size_t size : {std::size_t{0}, std::size_t{2}})
    {
        auto view = outer.view(t1);
        CHECK_THROWS_WITH(view.as_list().resize(size), error);
        CHECK(view.last_modified_time() == MIN_DT);
    }

    inner.view(t1).bind_forwarding_target(producer.view(t1));
    RecordingNotifiable observer;
    outer.data_view().subscribe(&observer);
    auto published = outer.view(t1);
    published.as_list().resize(0);
    auto owned = producer.view(t1);
    CHECK(owned.valid());
    CHECK(owned.all_valid());
    CHECK(owned.modified());
    CHECK(owned.as_list().size() == 0);
    CHECK(published.valid());
    CHECK(published.modified());
    CHECK(observer.notified == std::vector<DateTime>{t1});

    auto quiet = outer.view(t2);
    quiet.as_list().resize(0);
    CHECK_FALSE(producer.view(t2).modified());
    CHECK_FALSE(quiet.modified());
    CHECK(observer.notified == std::vector<DateTime>{t1});
    outer.data_view().unsubscribe(&observer);
}

TEST_CASE("TSW window_replace stages copy-only and throwing lifecycles without corrupting published state",
          "[ts_output][window][hgraph#2094]")
{
    using namespace hgraph;

    struct CopyOnlyInt
    {
        std::int64_t value{0};
        CopyOnlyInt() = default;
        explicit CopyOnlyInt(std::int64_t v) : value(v) {}
        CopyOnlyInt(const CopyOnlyInt &)            = default;
        CopyOnlyInt(CopyOnlyInt &&)                 = delete;
        CopyOnlyInt &operator=(const CopyOnlyInt &) = default;
        CopyOnlyInt &operator=(CopyOnlyInt &&)      = delete;
        bool         operator==(const CopyOnlyInt &) const = default;
    };

    auto       &registry        = TypeRegistry::instance();
    const auto *copy_only_meta  = registry.register_scalar<CopyOnlyInt>("CopyOnlyInt2094");
    const auto *size_window     = registry.tsw(copy_only_meta, 3, 1);
    const auto *duration_window = registry.tsw_duration(copy_only_meta, TimeDelta{10}, TimeDelta{1});

    for (const auto *schema : {size_window, duration_window})
    {
        TSOutput       output{*schema};
        const DateTime t1 = MIN_ST;
        const DateTime t2 = MIN_ST + MIN_TD;
        const DateTime t3 = MIN_ST + 2 * MIN_TD;

        struct FillState
        {
            std::vector<std::int64_t> values;
            std::size_t               fail_index{static_cast<std::size_t>(-1)};
        };

        const auto fill_callback = +[](void *ctx, std::size_t idx, ValueTypeRef, void *dst) {
            const auto *st = static_cast<const FillState *>(ctx);
            if (idx == st->fail_index) { throw std::runtime_error("staged element lifecycle failure"); }
            const CopyOnlyInt sample{st->values[idx]};
            *static_cast<CopyOnlyInt *>(dst) = sample;
        };

        const auto invoke_window_replace = [&](DateTime time, FillState &state) {
            auto       out_view = output.view(time);
            auto       mut      = out_view.begin_mutation(time);
            const auto &view    = out_view.data_view();
            static_cast<void>(mut);
            ts_data_seams::window_replace(view.ops().context, const_cast<void *>(view.data()), time,
                                          state.values.size(), fill_callback, &state);
        };

        // Detaching copies each live sample once and never moves one
        // (hgraph#2163), so copy-only samples detach whether the count
        // window is partly filled or full.
        const auto require_detached = [](const auto &window, const std::vector<std::int64_t> &expected) {
            const auto  borrowed = window.value();
            const Value detached{borrowed};
            const auto  samples = detached.view().as_list();
            REQUIRE(samples.size() == expected.size());
            for (std::size_t i = 0; i < expected.size(); ++i)
            {
                CHECK(samples.at(i).checked_as<CopyOnlyInt>() == CopyOnlyInt{expected[i]});
            }
            CHECK(borrowed.equals(detached.view()));
            CHECK(detached.view().equals(borrowed));
        };

        FillState seed{{10, 20}};
        invoke_window_replace(t1, seed);

        // Element 0 constructs into staged buffer, element 1 throws:
        // published window at t1 must remain untouched.
        FillState failing{{99, 100}, 1};
        CHECK_THROWS_WITH(invoke_window_replace(t2, failing), "staged element lifecycle failure");

        const auto after_fail   = output.view(t2);
        const auto w_after_fail = after_fail.data_view().as_window();
        REQUIRE(w_after_fail.size() == 2);
        CHECK(w_after_fail.at(0).checked_as<CopyOnlyInt>() == CopyOnlyInt{10});
        CHECK(w_after_fail.at(1).checked_as<CopyOnlyInt>() == CopyOnlyInt{20});
        require_detached(w_after_fail, {10, 20});

        // A subsequent valid replacement for the copy-only element still succeeds.
        FillState valid{{30, 40, 50}};
        invoke_window_replace(t3, valid);
        const auto updated   = output.view(t3);
        const auto w_updated = updated.data_view().as_window();
        REQUIRE(w_updated.size() == 3);
        CHECK(w_updated.at(0).checked_as<CopyOnlyInt>() == CopyOnlyInt{30});
        CHECK(w_updated.at(1).checked_as<CopyOnlyInt>() == CopyOnlyInt{40});
        CHECK(w_updated.at(2).checked_as<CopyOnlyInt>() == CopyOnlyInt{50});
        require_detached(w_updated, {30, 40, 50});
    }
}

TEST_CASE("An adapted dictionary projects copy-only window samples partly filled and full",
          "[ts_output][window][hgraph#2163]")
{
    using namespace hgraph;

    struct CopyOnlyInt
    {
        std::int64_t value{0};
        CopyOnlyInt() = default;
        explicit CopyOnlyInt(std::int64_t v) : value(v) {}
        CopyOnlyInt(const CopyOnlyInt &)            = default;
        CopyOnlyInt(CopyOnlyInt &&)                 = delete;
        CopyOnlyInt &operator=(const CopyOnlyInt &) = default;
        CopyOnlyInt &operator=(CopyOnlyInt &&)      = delete;
        bool         operator==(const CopyOnlyInt &) const = default;
    };

    // An Owned<int32> keyed producer of Owned<CopyOnlyInt> samples read as a
    // plain int32 keyed dictionary of plain CopyOnlyInt samples. The key
    // layouts differ, so binding_for builds the key adapter rather than
    // handing back the producer, and the detached live map projects each
    // window through the collection materializer, not the window copy hook.
    auto       &registry   = TypeRegistry::instance();
    const auto *int_meta   = registry.register_scalar<std::int32_t>("int32");
    const auto *plain_meta = registry.register_scalar<CopyOnlyInt>("CopyOnlyInt2163");
    const auto *owned_meta = registry.owned(plain_meta);
    const auto  plain_type = ValuePlanFactory::instance().type_for(plain_meta);
    const auto  owned_type = ValuePlanFactory::instance().type_for(owned_meta);
    const auto  owned_key_type = ValuePlanFactory::instance().type_for(registry.owned(int_meta));
    const auto *producer   = registry.tsd(registry.owned(int_meta), registry.tsw(owned_meta, 3, 1));
    const auto *requested  = registry.tsd(int_meta, registry.tsw(plain_meta, 3, 1));

    TSOutput    source{*producer};
    const Value key{std::int32_t{1}};
    const Value source_key{owned_key_type, key.view()};
    const auto  push = [&](DateTime time, std::int64_t sample) {
        const CopyOnlyInt raw{sample};
        Value             plain{plain_type};
        plain.begin_mutation().as<CopyOnlyInt>() = raw;
        const Value owned{owned_type, plain.view()};
        auto        from  = source.data_view();
        auto        child = from.as_dict().begin_mutation(time).at(source_key.view());
        child.as_window().begin_mutation(time).push(owned.view());
    };

    const std::vector<std::int64_t> pushed{10, 20, 30};
    for (std::size_t count = 1; count <= pushed.size(); ++count)
    {
        CAPTURE(count);
        const DateTime time = MIN_ST + static_cast<std::int64_t>(count - 1) * MIN_TD;
        push(time, pushed[count - 1]);
        const auto  data     = source.view(time).binding_for(*requested).data_view();
        const auto  borrowed = data.value();
        const Value detached{borrowed};
        const auto  samples = detached.view().as_map().at(key.view()).as_list();
        REQUIRE(samples.size() == count);
        for (std::size_t i = 0; i < count; ++i)
        {
            // The projection materialized plain samples, not Owned ones.
            REQUIRE(samples.at(i).schema() == plain_meta);
            CHECK(samples.at(i).checked_as<CopyOnlyInt>() == CopyOnlyInt{pushed[i]});
        }
        CHECK(borrowed.equals(detached.view()));
        CHECK(detached.view().equals(borrowed));
    }
}

TEST_CASE("TSW window_replace disposes retained OwnedRingRemoval before freeing rolled ring",
          "[ts_output][window][hgraph#2094]")
{
    using namespace hgraph;

    auto       &registry      = TypeRegistry::instance();
    const auto *str_meta      = registry.register_scalar<std::string>("string");
    const auto *rolled_schema = registry.tsw(str_meta, 2, 1);

    TSOutput       output{*rolled_schema};
    const DateTime t0 = MIN_ST;
    const DateTime t1 = MIN_ST + MIN_TD;
    const DateTime t2 = MIN_ST + 2 * MIN_TD;
    const DateTime t3 = MIN_ST + 3 * MIN_TD;
    const DateTime t4 = MIN_ST + 4 * MIN_TD;
    const DateTime t5 = MIN_ST + 5 * MIN_TD;
    const DateTime t6 = MIN_ST + 6 * MIN_TD;

    const auto push_str = [&](DateTime time, std::string text) {
        auto        view   = output.view(time);
        auto        window = view.as_window();
        auto        mut    = window.begin_mutation(time);
        const Value val{std::move(text)};
        mut.push(val.view());
    };

    const auto invoke_replace = [&](DateTime time, std::vector<std::string> items) {
        auto        out_view = output.view(time);
        auto        mut      = out_view.begin_mutation(time);
        const auto &view     = out_view.data_view();
        static_cast<void>(mut);
        const auto fill = +[](void *ctx, std::size_t idx, ValueTypeRef, void *dst) {
            const auto *src = static_cast<const std::vector<std::string> *>(ctx);
            *static_cast<std::string *>(dst) = (*src)[idx];
        };
        ts_data_seams::window_replace(view.ops().context, const_cast<void *>(view.data()), time,
                                      items.size(), fill, &items);
    };

    // Fill fixed period=2 and roll once so OwnedRingRemoval retains the departed
    // element inside the old ring buffer.
    push_str(t0, "alpha_long_owned_str_0001");
    push_str(t1, "beta_long_owned_str_0002");
    push_str(t2, "gamma_long_owned_str_0003");
    {
        auto       wv = output.view(t2);
        const auto w  = wv.as_window();
        REQUIRE(w.size() == 2);
        CHECK(w.at(0).checked_as<std::string>() == "beta_long_owned_str_0002");
        CHECK(w.at(1).checked_as<std::string>() == "gamma_long_owned_str_0003");
    }

    // Replace while OwnedRingRemoval is still retained in tick_.
    invoke_replace(t3, {"delta_long_owned_str_0004", "epsilon_long_owned_str_0005"});
    {
        auto       wv = output.view(t3);
        const auto w  = wv.as_window();
        REQUIRE(w.size() == 2);
        CHECK(w.at(0).checked_as<std::string>() == "delta_long_owned_str_0004");
        CHECK(w.at(1).checked_as<std::string>() == "epsilon_long_owned_str_0005");
    }

    // Roll once more and replace with an empty sequence while the departure is retained.
    push_str(t4, "zeta_long_owned_str_0006");
    invoke_replace(t5, {});
    {
        auto       wv = output.view(t5);
        const auto w  = wv.as_window();
        CHECK(w.size() == 0);
    }

    push_str(t6, "eta_long_owned_str_0007");
    {
        auto       wv = output.view(t6);
        const auto w  = wv.as_window();
        REQUIRE(w.size() == 1);
        CHECK(w.at(0).checked_as<std::string>() == "eta_long_owned_str_0007");
    }
}

TEST_CASE("Producer current delta projects atomic, signal, window and borrowed storage", "[current_delta]")
{
    using namespace hgraph;
    using current_delta_checks::check;
    auto &r = TypeRegistry::instance();
    const auto *integer = r.register_scalar<std::int32_t>("int32");
    const auto *scalar = r.ts(integer);
    const auto later = MIN_ST + MIN_TD;
    TSOutput source{scalar};
    const auto nullable = source.view(MIN_ST).binding_for(*r.ts(r.optional(integer)));
    CHECK_FALSE(source.data_view().current_delta_value().has_value());
    CHECK_FALSE(nullable.data_view().current_delta_value().has_value());
    REQUIRE(source.data_view().begin_mutation(MIN_ST).copy_value_from(Value{42}.view()));
    check(source.data_view(), later);
    check(nullable.data_view(), later);

    TSOutput signal{r.signal()};
    CHECK_FALSE(signal.data_view().current_delta_value().has_value());
    signal.data_view().begin_mutation(MIN_ST).mark_modified();
    check(signal.data_view(), later);
    CHECK(signal.data_view().current_delta_value().checked_as<bool>());

    TSOutput reference{r.ref(scalar)};
    const Value token{TimeSeriesReference{source.view(MIN_ST)}};
    REQUIRE(reference.data_view().begin_mutation(MIN_ST).copy_value_from(token.view()));
    const auto ref = reference.data_view().current_delta_value();
    const auto captured = hgraph::detail::capture_current_delta(reference.data_view(), later);
    CHECK(ref.data() == reference.data_view().value().data());
    CHECK(ref.equals(captured.view()));
    CHECK(captured.equals(ref));
    CHECK(Value{ref}.equals(captured));
    // Live references deliberately have no erased hash or ordering. Their
    // designation hash, like equality, reflects expiry at the time of use.
    CHECK(ref.compare(captured.view()) == captured.view().compare(ref));
    CHECK_THROWS_AS(ref.hash(), std::logic_error);
    CHECK_THROWS_AS(captured.hash(), std::logic_error);
    CHECK(ref.checked_as<TimeSeriesReference>().hash() == captured.view().checked_as<TimeSeriesReference>().hash());

    TSOutput empty{r.tsl(r.ref(scalar), 0)};
    empty.data_view().begin_mutation(MIN_ST).mark_empty_delta();
    const auto empty_delta = empty.data_view().current_delta_value();
    CHECK_THROWS_AS(empty_delta.hash(), std::logic_error);
    CHECK_THROWS_AS(empty_delta.as_bundle().at("modified").hash(), std::logic_error);
    CHECK_THROWS_AS(Value{empty_delta}.hash(), std::logic_error);
    const auto borrowed = empty.view(MIN_ST).binding_for(*r.tsl(scalar, 0));
    check(borrowed.data_view(), later);

    for (const auto *schema : {r.tsw(integer, 3, 1), r.tsw_duration(integer, 10 * MIN_TD)})
    {
        TSOutput output{schema};
        auto data = output.data_view();
        CHECK_FALSE(data.current_delta_value().has_value());
        auto window = data.as_window();
        window.begin_mutation(MIN_ST).push(Value{1}.view());
        window.begin_mutation(later).push(Value{2}.view());
        check(data, later + MIN_TD);
    }
}

TEST_CASE("Producer current delta projects sparse nested collections without copying", "[current_delta]")
{
    using namespace hgraph;
    using current_delta_checks::check;
    auto &r = TypeRegistry::instance();
    const auto *integer = r.register_scalar<std::int32_t>("int32");
    const auto *key = r.register_scalar<TSSMoveTrackedKey>("TSSMoveTrackedKey");
    const auto *row = r.tsb("CurrentDeltaRow", {{"keys", r.tss(key)}, {"number", r.ts(integer)}});
    const auto *dict_type = r.tsd(integer, row);
    const auto now = MIN_ST + MIN_TD;
    const Value k{7}, other{8}, missing{9};
    const Value a{TSSMoveTrackedKey{1}}, b{TSSMoveTrackedKey{2}};
    for (const auto *schema : {r.tsl(dict_type, 3), r.tsl(dict_type)})
    {
        CAPTURE(schema->name());
        TSOutput output{schema}, peer{schema};
        auto data = output.data_view();
        CHECK_FALSE(data.current_delta_value().has_value());
        auto list = data.as_list();
        if (list.supports_resize()) list.resize(3, MIN_ST);
        auto dict = list.at(2);
        auto entries = dict.as_dict();
        auto item = entries.begin_mutation(MIN_ST).at(k.view());
        auto fields = item.as_bundle();
        auto keys = fields.at(0);
        REQUIRE(keys.as_set().begin_mutation(MIN_ST).add(a.view()));
        REQUIRE(keys.as_set().begin_mutation(MIN_ST).add(b.view()));
        check(item, MIN_ST);
        REQUIRE(keys.as_set().begin_mutation(now).remove(a.view()));
        check(keys, now);
        const auto set_delta = keys.current_delta_value().as_bundle();
        CHECK(set_delta.at("added").as_set().contains(b.view()));
        CHECK(set_delta.at("removed").as_set().empty());
        CHECK(Value{set_delta.at("removed")}.as_set().empty());
        static_cast<void>(entries.begin_mutation(now).at(missing.view()));
        check(dict, now);
        check(entries.key_set().base(), now);
        check(data, now);

        TSOutput forwarding{TSEndpointSchema::peered(schema)};
        forwarding.view(now).bind_forwarding_target(output.view(now));
        check(forwarding.data_view(), now);
        const auto captured = hgraph::detail::capture_current_delta(data, now);
        TSSMoveTrackedKey::reset_counts();
        const auto view = data.current_delta_value();
        CHECK(view.binding() == peer.data_view().current_delta_value().binding());
        CHECK(view.data() == data.data());
        CHECK(view.equals(captured.view()));
        CHECK(captured.equals(view));
        CHECK(view.compare(captured.view()) == std::partial_ordering::equivalent);
        CHECK(captured.compare(view) == std::partial_ordering::equivalent);
        CHECK(view.hash() == captured.hash());
        CHECK(TSSMoveTrackedKey::copy_construct_count == 0);
        CHECK(TSSMoveTrackedKey::move_construct_count == 0);

        auto delta = view.as_bundle();
        CHECK(delta.at(2).has_value() == list.supports_resize());
        const auto modified = delta.at("modified").as_map();
        const Value index{std::int64_t{2}};
        REQUIRE(modified.size() == 1);
        CHECK(modified.key_set().contains(index.view()));
        CHECK(Value{modified.key_set()}.as_set().size() == 1);
        CHECK(Value{modified}.equals(captured.view().as_bundle().at("modified")));
        const auto children = modified.at(index.view()).as_bundle().at("modified").as_map();
        REQUIRE(children.size() == 1);
        CHECK_FALSE(children.contains(missing.view()));
        const auto held = children.at(k.view()).as_bundle();
        CHECK_FALSE(held.at("number").has_value());
        REQUIRE(fields.at(1).begin_mutation(now).copy_value_from(other.view()));
        CHECK(held.at("number").checked_as<std::int32_t>() == 8);
        CHECK_FALSE(view.equals(captured.view()));
        check(data, now);
        REQUIRE(entries.begin_mutation(now).erase(k.view()));
        CHECK(dict.current_delta_value().as_bundle().at(1).as_map().empty());
        check(data, now);
    }
}

TEST_CASE("Producer current delta looks up fixed children at their own embedded offsets", "[current_delta]")
{
    using namespace hgraph;
    auto &r = TypeRegistry::instance();
    const auto *scalar = r.ts(r.register_scalar<std::int32_t>("int32"));
    for (const auto *inner : {r.tsl(scalar, 2), r.tsb("CurrentDeltaPair", {{"a", scalar}, {"b", scalar}})})
    {
        TSOutput output{r.tsl(inner, 2)};
        const auto data = output.data_view();
        auto first = data.indexed_child_at(0);
        auto second = data.indexed_child_at(1);
        REQUIRE(first.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(Value{10}.view()));
        REQUIRE(second.indexed_child_at(1).begin_mutation(MIN_ST).copy_value_from(Value{20}.view()));
        current_delta_checks::check(data, MIN_ST);
        const auto map = data.current_delta_value().as_bundle().at(1).as_map();
        const auto at_one = map.at(Value{std::int64_t{1}}.view());
        CHECK(at_one.binding() == second.current_delta_value().binding());
        const auto &ops = static_cast<const MapValueOps &>(map.binding().ops_ref());
        const auto by_index = ops.value_view_at_index(ops.context, map.data(), 1);
        CHECK(by_index.binding() == at_one.binding());
        CHECK(by_index.data() == at_one.data());
        CHECK_THROWS_AS(map.at(Value{std::int64_t{-1}}.view()), std::out_of_range);
        CHECK(at_one.equals(second.current_delta_value()));
        CHECK_FALSE(at_one.equals(first.current_delta_value()));
    }
}

TEST_CASE("Producer current delta retains the realized atomic owner", "[current_delta]")
{
    using namespace hgraph;
    auto &r = TypeRegistry::instance();
    const auto *integer = r.register_scalar<std::int32_t>("int32");
    const auto *base = r.bundle("tests.current_delta", "Base", {{"id", integer}}, {}, true);
    const auto *leaf = r.bundle("tests.current_delta", "Leaf", {{"id", integer}, {"key", integer}}, {base});
    const auto *schema = r.tsb("CurrentDeltaRealized", {{"item", r.ts(base)}});
    const auto snapshot = TypeRealizationSnapshot::capture(r);
    TypeRealizationScope scope{snapshot.get()};
    TSOutput output{schema};
    auto field = output.data_view().indexed_child_at(0);
    BundleBuilder builder{ValuePlanFactory::instance().type_for(leaf)};
    builder.set("id", Value{1});
    builder.set("key", Value{2});
    REQUIRE(field.begin_mutation(MIN_ST).copy_value_from(builder.build().view()));
    current_delta_checks::check(field, MIN_ST);
    current_delta_checks::check(output.data_view(), MIN_ST);
}

TEST_CASE("Current delta metadata is readable without producer memory", "[current_delta]")
{
    using namespace hgraph;
    auto &r = TypeRegistry::instance();
    const auto *integer = r.register_scalar<std::int32_t>("int32");
    const auto *scalar = r.ts(integer);
    const auto *set = r.tss(integer);
    const auto *list = r.tsl(scalar);
    const auto *bundle = r.tsb("CurrentDeltaMetadata",
        {{"first", scalar}, {"set", set}, {"list", list}, {"dict", r.tsd(integer, scalar)}});
    for (const auto *schema : {set, list, bundle})
    {
        TSOutput output{schema};
        const auto delta = output.data_view().current_delta_value();
        REQUIRE(delta.bound());
        REQUIRE_FALSE(delta.has_value());
        const auto &ops = static_cast<const IndexedValueOps &>(delta.binding().ops_ref());
        CHECK(ops.to_string(nullptr).empty());
        CHECK(ops.to_python_impl(ops.context, nullptr).ptr == nullptr);
        for (std::size_t i = 0; i < delta.schema()->field_count; ++i)
        {
            CAPTURE(schema->name(), i);
            const auto field = ops.element_binding(ops.context, nullptr, i);
            REQUIRE(field);
            CHECK(field.schema() == delta.schema()->fields[i].type);
            CHECK(ops.element_at(ops.context, nullptr, i) == nullptr);
        }
    }
}

TEST_CASE("Current delta comparison follows field and key semantics", "[current_delta]")
{
    using namespace hgraph;
    auto &r = TypeRegistry::instance();
    const auto *integer = r.register_scalar<std::int32_t>("int32");
    const auto *scalar = r.ts(integer);
    const auto *row = r.tsb("CurrentDeltaOrdered", {{"a", scalar}, {"b", scalar}, {"ref", r.ref(scalar)}});
    TSOutput left{row}, right{row};
    const auto a = left.data_view(), b = right.data_view();
    REQUIRE(a.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(Value{1}.view()));
    REQUIRE(b.indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(Value{1}.view()));
    REQUIRE(b.indexed_child_at(1).begin_mutation(MIN_ST).copy_value_from(Value{3}.view()));
    const auto x = a.current_delta_value(), y = b.current_delta_value();
    REQUIRE(x.binding() == y.binding());
    const auto &ops = x.binding().ops_ref();
    CHECK(ops.compare(nullptr, x.data()) == std::partial_ordering::less);
    CHECK(ops.compare(x.data(), nullptr) == std::partial_ordering::greater);
    CHECK_THROWS_AS(x.hash(), std::logic_error);
    CHECK(x.compare(y) == std::partial_ordering::less);
    CHECK(y.compare(x) == std::partial_ordering::greater);
    REQUIRE(a.indexed_child_at(1).begin_mutation(MIN_ST).copy_value_from(Value{2}.view()));
    CHECK(x.compare(y) == std::partial_ordering::less);
    TSOutput target{scalar};
    const Value ref{TimeSeriesReference{target.view(MIN_ST)}};
    REQUIRE(a.indexed_child_at(1).begin_mutation(MIN_ST + MIN_TD).copy_value_from(Value{3}.view()));
    REQUIRE(a.indexed_child_at(2).begin_mutation(MIN_ST).copy_value_from(ref.view()));
    REQUIRE(b.indexed_child_at(2).begin_mutation(MIN_ST).copy_value_from(ref.view()));
    CHECK(x.equals(y));
    CHECK(x.compare(y) == std::partial_ordering::unordered);

    TSOutput first{r.tss(integer)}, second{r.tss(integer)};
    auto first_set = first.data_view(), second_set = second.data_view();
    REQUIRE(first_set.as_set().begin_mutation(MIN_ST).add(Value{1}.view()));
    REQUIRE(second_set.as_set().begin_mutation(MIN_ST).add(Value{1}.view()));
    REQUIRE(second_set.as_set().begin_mutation(MIN_ST).add(Value{2}.view()));
    CHECK(first_set.current_delta_value().compare(second_set.current_delta_value()) == std::partial_ordering::less);

    TSOutput small{r.tsl(scalar)}, large{r.tsl(scalar)};
    auto small_data = small.data_view(), large_data = large.data_view();
    auto short_list = small_data.as_list(), long_list = large_data.as_list();
    short_list.resize(1, MIN_ST);
    long_list.resize(2, MIN_ST);
    REQUIRE(short_list.at(0).begin_mutation(MIN_ST).copy_value_from(Value{1}.view()));
    REQUIRE(long_list.at(0).begin_mutation(MIN_ST).copy_value_from(Value{1}.view()));
    const auto one = small.data_view().current_delta_value(), two = large.data_view().current_delta_value();
    CHECK(one.compare(two) == std::partial_ordering::less);
    REQUIRE(long_list.at(1).begin_mutation(MIN_ST).copy_value_from(Value{1}.view()));
    const auto keys = [](const ValueView &v) { return v.as_bundle().at("modified").as_map().key_set(); };
    CHECK(keys(one).compare(keys(two)) == std::partial_ordering::less);
    CHECK(keys(two).compare(keys(one)) == std::partial_ordering::greater);
}

TEST_CASE("Current delta self-comparison visits a nested NaN", "[current_delta]")
{
    using namespace hgraph;
    auto &r = TypeRegistry::instance();
    TSOutput list{r.tsl(r.ts(r.register_scalar<double>("double")), 1)};
    const Value nan{std::numeric_limits<double>::quiet_NaN()};
    REQUIRE(list.data_view().indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(nan.view()));
    const auto delta = list.data_view().current_delta_value();
    const auto captured = hgraph::detail::capture_current_delta(list.data_view(), MIN_ST);
    CHECK_FALSE(delta.equals(delta));
    CHECK_FALSE(delta.equals(captured.view()));
    CHECK(delta.compare(delta) == std::partial_ordering::unordered);
    CHECK(delta.compare(delta) == captured.view().compare(captured.view()));
}

namespace
{
    // hgraph#2370: a node that owns TSD<int, D>, each inner dictionary observed.
    struct ObservedInnerDicts
    {
        struct Wakes final : hgraph::Notifiable
        {
            std::size_t count{0};
            void notify(hgraph::DateTime) override { ++count; }
        };

        ObservedInnerDicts(const hgraph::TSValueTypeMetaData *inner, std::size_t size)
            : graph(make_builder(inner)), node(graph.graph().node_at(0)), wakes(size)
        {
        }
        ~ObservedInnerDicts()
        {
            for (std::size_t key = 0; key < observed; ++key) { child(key).unsubscribe(&wakes[key]); }
        }

        static hgraph::GraphBuilder make_builder(const hgraph::TSValueTypeMetaData *inner)
        {
            using namespace hgraph;
            auto &registry = TypeRegistry::instance();
            NodeTypeMetaData schema;
            schema.display_name  = "observed_inner_dicts";
            schema.output_schema = registry.tsd(registry.register_scalar<std::int32_t>("int32"), inner);
            schema.node_kind     = NodeKind::PullSource;
            GraphBuilder builder;
            builder.add_node(NodeBuilder::native(std::move(schema)));
            return builder;
        }

        [[nodiscard]] hgraph::TSDataView child(std::size_t key)
        {
            auto output = node.output(hgraph::MIN_DT);
            const auto &data = output.data_view();
            return data.as_dict().at(hgraph::Value{static_cast<std::int32_t>(key)}.view());
        }
        void observe()
        {
            for (; observed < wakes.size(); ++observed) { child(observed).subscribe(&wakes[observed]); }
        }
        /** Visit each inner dictionary's mutation at ``now``. */
        template <typename Write>
        void write(hgraph::DateTime now, const Write &visit)
        {
            auto output   = node.output(now);
            const auto &data = output.data_view();
            auto mutation = data.as_dict().begin_mutation(now);
            for (std::size_t key = 0; key < wakes.size(); ++key)
            {
                auto inner = mutation.at(hgraph::Value{static_cast<std::int32_t>(key)}.view());
                auto inner_mutation = inner.as_dict().begin_mutation(now);
                visit(inner_mutation);
            }
        }

        hgraph::testing::MockRootGraph graph;
        hgraph::NodeView               node;
        std::vector<Wakes>             wakes;
        std::size_t                    observed{0};
    };
}  // namespace

TEST_CASE("A cancelled deferred notification past the inline entries is not flushed", "[deferred]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<std::int32_t>("int32");
    // Below and above the size at which the scope indexes what it recorded.
    const std::size_t size = GENERATE(std::size_t{8}, std::size_t{200});
    ObservedInnerDicts dicts{registry.tsd(integer, registry.ts(integer)), size};
    const Value key{std::int32_t{0}}, first{std::int32_t{1}}, second{std::int32_t{2}};
    const auto t1 = MIN_ST, t2 = t1 + MIN_TD;
    dicts.write(t1, [&](TSDDataMutationView &inner) { inner.set(key.view(), first.view()); });
    dicts.observe();

    const std::size_t cancelled = size - 2, again = size - 1;
    {
        detail::DeferredTSDNotificationScope evaluation{dicts.node.data(), t2};
        dicts.write(t2, [&](TSDDataMutationView &inner) { inner.set(key.view(), second.view()); });
        for (const std::size_t index : {std::size_t{0}, cancelled, again})
        {
            detail::DeferredTSDNotificationScope::cancel_tracking(&dicts.child(index).tracking());
        }
        // Recorded again after its cancellation: flushed once, from its new position.
        auto &tracking = const_cast<TSDataTracking &>(dicts.child(again).tracking());
        REQUIRE(detail::DeferredTSDNotificationScope::try_defer_tracking(tracking, t2));
    }
    for (std::size_t index = 0; index < size; ++index)
    {
        CAPTURE(index);
        CHECK(dicts.wakes[index].count == (index == 0 || index == cancelled ? 0U : 1U));
    }
}

// Guardrail (iv): the per-key figure must stay flat as n doubles.
TEST_CASE("Replacing content in n observed inner dictionaries scales linearly", "[.][deferred-scaling]")
{
    using namespace hgraph;
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<std::int32_t>("int32");
    const auto *leaf     = registry.tsd(integer, registry.ts(integer));
    // Replace one value key, or one nested dictionary (which destroys its storage).
    const bool nested = GENERATE(false, true);
    for (const std::size_t size : {8000, 16000, 32000, 64000})
    {
        ObservedInnerDicts dicts{nested ? registry.tsd(integer, leaf) : leaf, size};
        const Value one{std::int32_t{1}};
        double      elapsed_us = 0;
        for (std::int32_t cycle = 0; cycle < 4; ++cycle)
        {
            const auto now = MIN_ST + cycle * MIN_TD;
            const Value old_key{cycle - 1}, new_key{cycle};
            const auto start = std::chrono::steady_clock::now();
            {
                detail::DeferredTSDNotificationScope evaluation{dicts.node.data(), now};
                dicts.write(now, [&](TSDDataMutationView &inner) {
                    static_cast<void>(inner.erase(old_key.view()));
                    if (!nested) { inner.set(new_key.view(), one.view()); return; }
                    auto child = inner.at(new_key.view());
                    child.as_dict().begin_mutation(now).set(one.view(), one.view());
                });
            }
            if (cycle > 1)
            {
                elapsed_us +=
                    std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count();
            }
            dicts.observe();
        }
        std::cout << "deferred_replace nested=" << nested << " n=" << size
                  << " us_per_key=" << elapsed_us / 2.0 / static_cast<double>(size) << '\n';
    }
}

TEST_CASE("fixed TSL outputs reserve the realized storage of an embedded dictionary", "[hgraph#2322]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle("tests.fixed_tsl_output.embedded", "Base", {{"id", integer}});
    registry.bundle("tests.fixed_tsl_output.embedded", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *list = registry.tsl(registry.tsd(integer, registry.ts(base)), 2);

    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope scope{snapshot.get()};
    TSOutput output{*list};

    auto root = output.data_view();
    auto elements = root.as_list();
    auto dict = elements.at(0);
    const auto &layout = static_cast<const TSDDataLayout &>(dict.layout());
    CHECK(layout.element_layout->value_binding == snapshot->type_for(base));
    // The bytes reserved for the dictionary are the ones its operations use.
    const auto *aux = root.storage_type().plan()->find_component("aux");
    REQUIRE(aux != nullptr);
    const auto *slots = aux->plan->find_component("elements");
    REQUIRE(slots != nullptr);
    CHECK(&slots->plan->array_element_plan() == dict.storage_type().plan());
}

TEST_CASE("a fixed TSL plan resolved outside a realization does not serve a realized output", "[hgraph#2322]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    auto       &factory = TSDataPlanFactory::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle("tests.fixed_tsl_output.wiring", "Base", {{"id", integer}});
    registry.bundle("tests.fixed_tsl_output.wiring", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto  value_plan = [](const MemoryUtils::StoragePlan *plan) { return plan->find_component("value")->plan; };
    const auto  snapshot = TypeRealizationSnapshot::capture(registry);

    // Two sizes give two schemas, so each order starts from an empty cache.
    const auto *wiring_first = registry.tsl(registry.ts(base), 2);
    CHECK(value_plan(factory.data_type_for(wiring_first).plan()) ==
          ValuePlanFactory::instance().plan_for(wiring_first->value_schema));
    {
        TypeRealizationScope scope{snapshot.get()};
        TSOutput output{*wiring_first};
        CHECK(value_plan(output.data_view().storage_type().plan()) ==
              snapshot->type_for(wiring_first->value_schema).plan());
    }

    const auto *graph_first = registry.tsl(registry.ts(base), 3);
    {
        TypeRealizationScope scope{snapshot.get()};
        TSOutput output{*graph_first};
        CHECK(value_plan(output.data_view().storage_type().plan()) ==
              snapshot->type_for(graph_first->value_schema).plan());
    }
    CHECK(value_plan(factory.data_type_for(graph_first).plan()) ==
          ValuePlanFactory::instance().plan_for(graph_first->value_schema));
}

TEST_CASE("fixed TSL outputs re-realize polymorphic elements for each graph", "[hgraph#2322]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle("tests.fixed_tsl_output.graphs", "Base", {{"id", integer}});
    registry.bundle("tests.fixed_tsl_output.graphs", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *list = registry.tsl(registry.ts(base), 2);
    const auto *dict = registry.tsd(integer, list);

    const auto list_element = [](const TSDataLayout &layout) {
        return static_cast<const FixedTSLDataLayout &>(layout).element_layout->value_binding;
    };
    const auto check = [&](const TypeRealizationSnapshot &snapshot) {
        TypeRealizationScope scope{&snapshot};
        TSOutput list_output{*list};
        TSOutput dict_output{*dict};
        CHECK(list_element(list_output.data_view().layout()) == snapshot.type_for(base));
        CHECK(list_element(*static_cast<const TSDDataLayout &>(dict_output.data_view().layout()).element_layout) ==
              snapshot.type_for(base));
    };

    const auto first = TypeRealizationSnapshot::capture(registry);
    check(*first);
    registry.bundle("tests.fixed_tsl_output.graphs", "Second",
                    {{"id", integer}, {"value", integer}, {"other", integer}}, {base});
    const auto second = TypeRealizationSnapshot::capture(registry);
    REQUIRE(second != first);
    check(*second);
    check(*first);
}

TEST_CASE("a schema that holds a fixed TSL resolves for each graph and outside one", "[hgraph#2322]")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    auto       &factory = TSDataPlanFactory::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *base = registry.bundle("tests.fixed_tsl_output.holders", "Base", {{"id", integer}});
    registry.bundle("tests.fixed_tsl_output.holders", "First", {{"id", integer}, {"value", integer}}, {base});
    const auto *list = registry.tsl(registry.ts(base), 2);
    const auto *dict = registry.tsd(integer, list);
    const auto *growing = registry.tsl(list);
    const auto *bundle = registry.un_named_tsb({{"item", registry.ts(base)}});
    const auto  first = TypeRealizationSnapshot::capture(registry);
    registry.bundle("tests.fixed_tsl_output.holders", "Second", {{"id", integer}, {"other", integer}}, {base});
    const auto second = TypeRealizationSnapshot::capture(registry);
    REQUIRE(second != first);

    for (const auto *schema : {list, dict, growing, bundle})
    {
        CAPTURE(schema->name());
        const auto in = [&](const TypeRealizationSnapshot *snapshot) {
            TypeRealizationScope scope{snapshot};
            return std::pair{factory.data_type_for(schema).as_role(), factory.output_type_for(schema).as_role()};
        };
        const auto graph_1 = in(first.get());
        const auto outside = in(nullptr);
        const auto graph_2 = in(second.get());
        CHECK(graph_1.first != outside.first);
        CHECK(graph_1.second != outside.second);
        CHECK(graph_2.first != outside.first);
        CHECK(graph_2.second != outside.second);
        CHECK(graph_1.first != graph_2.first);
        CHECK(graph_1.second != graph_2.second);
        CHECK(in(first.get()) == graph_1);
        CHECK(in(nullptr) == outside);
        // A keyed plan embeds its element's plan, so it differs too.
        if (schema != growing)
        {
            TypeRealizationScope scope{first.get()};
            const auto *plan = factory.plan_for(schema);
            TypeRealizationScope exact{nullptr};
            CHECK(factory.plan_for(schema) != plan);
        }
    }
}
