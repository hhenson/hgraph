#include "current_delta_checks.h"
#include "../../src/hgraph/types/time_series/ts_data/deferred_publish.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <cstdint>

#include <hgraph/lib/testing/mock_runtime.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/mutable_container_ops.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <iterator>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace
{
    hgraph::TSDataTypeRef proxy_data_type_for(const hgraph::TSValueTypeMetaData &schema,
                                              hgraph::TSRoleTypeRef element_type)
    {
        return hgraph::tsd_proxy_data_type_for(
            schema, element_type,
            hgraph::ValuePlanFactory::instance().type_for(schema.key_type()));
    }

    template <typename Range>
    std::size_t range_count(const Range &range)
    {
        std::size_t count = 0;
        for (auto it = range.begin(); it != range.end(); ++it) { ++count; }
        return count;
    }

    void key_value_builder(hgraph::TSDProxy      &proxy,
                           std::size_t           slot,
                           const hgraph::TSDataView &target,
                           const hgraph::TSDataView &source,
                           hgraph::DateTime modified_time,
                           const void           *)
    {
        (void)source;
        const auto key = proxy.source_dict().key_at_slot(slot);
        auto       mutation = target.begin_mutation(modified_time);
        if (!mutation.copy_value_from(key))
        {
            throw std::logic_error("TSDProxy test value builder did not materialise the source key");
        }
    }

    void window_key_builder(hgraph::TSDProxy         &proxy,
                            std::size_t                slot,
                            const hgraph::TSDataView  &target,
                            const hgraph::TSDataView  &source,
                            hgraph::DateTime           modified_time,
                            const void                *)
    {
        (void)source;
        auto window = target.as_window();
        auto mutation = window.begin_mutation(modified_time);
        mutation.push(proxy.source_dict().key_at_slot(slot));
    }

    void sparse_bundle_key_builder(hgraph::TSDProxy         &proxy,
                                   std::size_t                slot,
                                   const hgraph::TSDataView  &target,
                                   const hgraph::TSDataView  &source,
                                   hgraph::DateTime           modified_time,
                                   const void                *)
    {
        (void)source;
        auto bundle = target.as_bundle();
        auto child = bundle.at(0);
        auto mutation = child.begin_mutation(modified_time);
        if (!mutation.copy_value_from(proxy.source_dict().key_at_slot(slot)))
        {
            throw std::logic_error("TSDProxy sparse-list builder did not materialise the source key");
        }
    }

    struct CountingBuilderContext
    {
        mutable std::size_t calls{0};
    };

    void counting_key_value_builder(hgraph::TSDProxy         &proxy,
                                    std::size_t                slot,
                                    const hgraph::TSDataView  &target,
                                    const hgraph::TSDataView  &source,
                                    hgraph::DateTime           modified_time,
                                    const void                *context)
    {
        const auto *counting = static_cast<const CountingBuilderContext *>(context);
        REQUIRE(counting != nullptr);
        ++counting->calls;
        key_value_builder(proxy, slot, target, source, modified_time, nullptr);
    }

    struct FailingValueBuilderContext
    {
        mutable std::size_t calls{0};
        mutable std::size_t failures_remaining{0};
    };

    void failing_source_value_builder(hgraph::TSDProxy         &,
                                      std::size_t,
                                      const hgraph::TSDataView  &target,
                                      const hgraph::TSDataView  &source,
                                      hgraph::DateTime           modified_time,
                                      const void                *context)
    {
        const auto *failing = static_cast<const FailingValueBuilderContext *>(context);
        REQUIRE(failing != nullptr);
        ++failing->calls;
        if (failing->failures_remaining != 0)
        {
            --failing->failures_remaining;
            throw std::runtime_error("injected TSDProxy builder failure");
        }
        if (!source.has_current_value())
        {
            throw std::logic_error("TSDProxy failing test builder requires a current source value");
        }
        auto mutation = target.begin_mutation(modified_time);
        static_cast<void>(mutation.copy_value_from(source.value()));
    }

    bool source_value_identity_matches(const hgraph::TSDProxy &,
                                       std::size_t,
                                       const hgraph::TSDataView &target,
                                       const hgraph::TSDataView &source,
                                       const void *)
    {
        if (target.has_current_value() != source.has_current_value()) { return false; }
        return !source.has_current_value() || target.value() == source.value();
    }

    void leave_child_invalid(hgraph::TSDProxy &, std::size_t, const hgraph::TSDataView &,
                             const hgraph::TSDataView &, hgraph::DateTime, const void *) {}
    const hgraph::TSDProxyValueOps invalid_child_ops{&leave_child_invalid, nullptr};

    const hgraph::TSDProxyValueOps key_value_ops{&key_value_builder, nullptr};
    const hgraph::TSDProxyValueOps window_key_ops{&window_key_builder, nullptr};
    const hgraph::TSDProxyValueOps sparse_bundle_key_ops{&sparse_bundle_key_builder, nullptr};
    const hgraph::TSDProxyValueOps counting_key_value_ops{&counting_key_value_builder, nullptr};
    const hgraph::TSDProxyValueOps failing_value_ops{&failing_source_value_builder, nullptr};
    const hgraph::TSDProxyValueOps failing_value_refresh_ops{
        &failing_source_value_builder,
        &source_value_identity_matches,
    };

    struct IdentityCountingContext
    {
        mutable std::size_t builds{0};
        mutable std::size_t matches{0};
    };

    void identity_counting_builder(hgraph::TSDProxy &,
                                   std::size_t,
                                   const hgraph::TSDataView &target,
                                   const hgraph::TSDataView &source,
                                   hgraph::DateTime modified_time,
                                   const void *context)
    {
        const auto *counts = static_cast<const IdentityCountingContext *>(context);
        REQUIRE(counts != nullptr);
        ++counts->builds;
        auto mutation = target.begin_mutation(modified_time);
        static_cast<void>(mutation.copy_value_from(source.value()));
    }

    bool identity_counting_matcher(const hgraph::TSDProxy &,
                                   std::size_t,
                                   const hgraph::TSDataView &target,
                                   const hgraph::TSDataView &source,
                                   const void *context)
    {
        const auto *counts = static_cast<const IdentityCountingContext *>(context);
        REQUIRE(counts != nullptr);
        ++counts->matches;
        return target.has_current_value() == source.has_current_value() &&
               (!source.has_current_value() || target.value() == source.value());
    }

    const hgraph::TSDProxyValueOps identity_counting_ops{
        &identity_counting_builder,
        &identity_counting_matcher,
    };

    struct RecordingSlotObserver final : hgraph::SlotObserver
    {
        std::vector<std::string> events;
        std::size_t clears{0};

        void on_capacity(std::size_t, std::size_t) override { events.emplace_back("capacity"); }
        void on_insert(std::size_t slot) override { events.emplace_back("insert:" + std::to_string(slot)); }
        void on_remove(std::size_t slot) override { events.emplace_back("remove:" + std::to_string(slot)); }
        void on_erase(std::size_t slot) override { events.emplace_back("erase:" + std::to_string(slot)); }
        void on_clear() override
        {
            ++clears;
            events.emplace_back("clear");
        }
    };

    struct InvalidationObserver final : hgraph::Notifiable
    {
        std::size_t invalidations{0};
        const hgraph::TSDataTracking *source{nullptr};

        void notify(hgraph::DateTime) override {}
        void source_invalidated(const hgraph::TSDataTracking *invalidated) noexcept override
        {
            ++invalidations;
            source = invalidated;
        }
    };

    struct ReentrantBindAttempt
    {
        hgraph::TSData *proxy{nullptr};
        hgraph::TSData *replacement{nullptr};
        std::size_t attempts{0};
        std::size_t rejected{0};
        std::string message;

        void attempt() noexcept
        {
            ++attempts;
            try
            {
                auto proxy_view = proxy->view();
                auto replacement_view = replacement->view();
                hgraph::bind_tsd_proxy(proxy_view, replacement_view.as_dict(), &key_value_ops,
                                       nullptr, hgraph::MIN_ST);
            }
            catch (const std::logic_error &error)
            {
                ++rejected;
                message = error.what();
            }
            catch (...) { message = "unexpected exception"; }

            if (proxy != nullptr)
            {
                auto proxy_view = proxy->view();
                static_cast<hgraph::TSDProxy *>(const_cast<void *>(proxy_view.data()))->stop();
            }
        }
    };

    struct ReentrantRootObserver final : hgraph::Notifiable, ReentrantBindAttempt
    {
        void notify(hgraph::DateTime) override {}
        void source_invalidated(const hgraph::TSDataTracking *) noexcept override { attempt(); }
    };

    struct ReentrantClearObserver final : hgraph::SlotObserver, ReentrantBindAttempt
    {
        std::size_t clears{0};
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override {}
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override
        {
            ++clears;
            attempt();
        }
    };
}

TEST_CASE("TSDProxy suspended source retains a stable readable surface")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    Value initial{10};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    {
        auto view = source.view();
        auto mutation = view.as_dict().begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(initial.view()));
    }

    IdentityCountingContext counts;
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    const auto source_observers = source_view.observer_count();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &identity_counting_ops, &counts, t1,
                   TSDProxyChildRefresh::OnChildTick);
    REQUIRE(counts.builds == 1);
    REQUIRE(source.view().observer_count() == source_observers + 1);
    REQUIRE(proxy_view.as_dict().slot_published(0));

    current_delta_checks::check(proxy_view, t2);
    current_delta_checks::check(proxy_view.as_dict().key_set().base(), t2);
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.suspend_source();
    REQUIRE(storage.source_available());
    // Only the invalidation registration remains while the handle is retained.
    REQUIRE(source.view().observer_count() == source_observers + 1);
    REQUIRE(proxy_view.as_dict().slot_published(0));

    Value replacement{20};
    {
        auto view = source.view();
        auto mutation = view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.at(key.view()).begin_mutation(t2).copy_value_from(replacement.view()));
    }
    REQUIRE(proxy_view.as_dict().contains(key.view()));
    REQUIRE(proxy_view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 10);
    REQUIRE(counts.builds == 1);

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &identity_counting_ops, &counts, t2,
                   TSDProxyChildRefresh::OnChildTick);
    REQUIRE(source.view().observer_count() == source_observers + 1);
    REQUIRE(proxy_view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 20);
    REQUIRE(counts.builds == 2);

    storage.stop();
    REQUIRE_FALSE(storage.source_available());
}

TEST_CASE("TSDProxy source invalidation clears live and pending children once and supports rebind")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});

    REQUIRE(source_type.ops_ref().ownership_ops != nullptr);
    REQUIRE(proxy_type.ops_ref().ownership_ops != nullptr);
    REQUIRE(proxy_type.ops_ref().ownership_ops != source_type.ops_ref().ownership_ops);

    std::optional<TSData> source{std::in_place, source_type};
    std::optional<TSData> proxy{std::in_place, proxy_type};
    Value key_one{1};
    Value key_two{2};
    Value key_three{3};
    {
        auto source_view = source->view();
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        auto one = mutation.at(key_one.view());
        auto two = mutation.at(key_two.view());
        REQUIRE(one.begin_mutation(MIN_ST).copy_value_from(key_one.view()));
        REQUIRE(two.begin_mutation(MIN_ST).copy_value_from(key_two.view()));
    }
    {
        auto proxy_view = proxy->view();
        auto source_view = source->view();
        bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, MIN_ST);
    }

    RecordingSlotObserver slots;
    InvalidationObserver root;
    auto proxy_view = proxy->view();
    proxy_view.as_dict().key_set().subscribe_slot_observer(&slots);
    proxy_view.subscribe(&root);
    const auto proxy_tracking = &proxy_view.tracking();
    auto source_before_remove = source->view();
    const auto removed_slot = source_before_remove.as_dict().find_slot(key_one.view());

    const auto t2 = MIN_ST + TimeDelta{1};
    {
        auto source_view = source->view();
        auto mutation = source_view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key_one.view()));
    }
    REQUIRE(std::ranges::find(slots.events, "remove:" + std::to_string(removed_slot)) != slots.events.end());

    source.reset();
    REQUIRE(root.invalidations == 1);
    REQUIRE(root.source == proxy_tracking);
    REQUIRE(slots.clears == 1);
    auto invalidated_proxy = proxy->view();
    REQUIRE_FALSE(invalidated_proxy.has_current_value());
    REQUIRE(invalidated_proxy.as_dict().size() == 0);
    REQUIRE(invalidated_proxy.as_dict().slot_capacity() == 0);

    TSData replacement{source_type};
    const auto t3 = t2 + TimeDelta{1};
    {
        auto replacement_view = replacement.view();
        auto mutation = replacement_view.as_dict().begin_mutation(t3);
        auto child = mutation.at(key_three.view());
        REQUIRE(child.begin_mutation(t3).copy_value_from(key_three.view()));
    }
    {
        auto rebound_proxy = proxy->view();
        auto replacement_view = replacement.view();
        bind_tsd_proxy(rebound_proxy, replacement_view.as_dict(), &key_value_ops, nullptr, t3);
    }
    REQUIRE(slots.clears == 1);
    auto rebound = proxy->view();
    REQUIRE(rebound.as_dict().contains(key_three.view()));
    REQUIRE(rebound.as_dict().at(key_three.view()).value().checked_as<std::int32_t>() == 3);

    proxy.reset();
    REQUIRE(slots.clears == 1);
}

TEST_CASE("TSDProxy source invalidation cascades immediately through nested proxies")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});

    std::optional<TSData> source{std::in_place, source_type};
    TSData first{proxy_type};
    TSData second{proxy_type};
    Value key{1};
    {
        auto source_view = source->view();
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        auto child = mutation.at(key.view());
        REQUIRE(child.begin_mutation(MIN_ST).copy_value_from(key.view()));
    }
    {
        auto first_view = first.view();
        auto source_view = source->view();
        bind_tsd_proxy(first_view, source_view.as_dict(), &key_value_ops, nullptr, MIN_ST);
    }
    {
        auto second_view = second.view();
        auto first_view = first.view();
        bind_tsd_proxy(second_view, first_view.as_dict(), &key_value_ops, nullptr, MIN_ST);
    }

    RecordingSlotObserver slots;
    auto second_before_invalidation = second.view();
    second_before_invalidation.as_dict().key_set().subscribe_slot_observer(&slots);
    source.reset();

    auto invalidated_first = first.view();
    auto invalidated_second = second.view();
    REQUIRE_FALSE(invalidated_first.has_current_value());
    REQUIRE_FALSE(invalidated_second.has_current_value());
    REQUIRE(invalidated_first.as_dict().size() == 0);
    REQUIRE(invalidated_second.as_dict().size() == 0);
    REQUIRE(slots.clears == 1);
}

TEST_CASE("TSDProxy rejects reentrant root and clear callback binds until invalidation completes")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});
    std::optional<TSData> source{std::in_place, source_type};
    TSData replacement{source_type};
    TSData proxy{proxy_type};
    Value old_key{1};
    Value new_key{2};
    {
        auto source_view = source->view();
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        auto child = mutation.at(old_key.view());
        REQUIRE(child.begin_mutation(MIN_ST).copy_value_from(old_key.view()));
    }
    {
        auto replacement_view = replacement.view();
        auto mutation = replacement_view.as_dict().begin_mutation(MIN_ST);
        auto child = mutation.at(new_key.view());
        REQUIRE(child.begin_mutation(MIN_ST).copy_value_from(new_key.view()));
    }
    auto proxy_view = proxy.view();
    auto source_view = source->view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, MIN_ST);

    ReentrantRootObserver root_attempt;
    root_attempt.proxy = &proxy;
    root_attempt.replacement = &replacement;
    ReentrantClearObserver clear_attempt;
    clear_attempt.proxy = &proxy;
    clear_attempt.replacement = &replacement;
    proxy_view.subscribe(&root_attempt);
    proxy_view.as_dict().key_set().subscribe_slot_observer(&clear_attempt);

    source.reset();
    const std::string expected =
        "TSDProxy cannot bind while source invalidation is in progress";
    REQUIRE(root_attempt.attempts == 1);
    REQUIRE(root_attempt.rejected == 1);
    REQUIRE(root_attempt.message == expected);
    REQUIRE(clear_attempt.clears == 1);
    REQUIRE(clear_attempt.attempts == 1);
    REQUIRE(clear_attempt.rejected == 1);
    REQUIRE(clear_attempt.message == expected);
    REQUIRE(replacement.view().observer_count() == 0);

    proxy_view = proxy.view();
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    REQUIRE_FALSE(storage.source_available());
    REQUIRE(proxy_view.as_dict().size() == 0);
    storage.stop();
    storage.stop();
    REQUIRE(clear_attempt.clears == 1);
    REQUIRE(replacement.view().observer_count() == 0);

    auto replacement_view = replacement.view();
    REQUIRE_NOTHROW(bind_tsd_proxy(proxy_view, replacement_view.as_dict(), &key_value_ops,
                                   nullptr, MIN_ST));
    REQUIRE(storage.source_available());
    REQUIRE(replacement.view().observer_count() == 1);
    REQUIRE(proxy_view.as_dict().at(new_key.view()).value().checked_as<std::int32_t>() == 2);
    proxy_view.as_dict().key_set().unsubscribe_slot_observer(&clear_attempt);
    storage.stop();
}

TEST_CASE("TSDProxy cache-style resync never rebuilds a pending removed child")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);

    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        REQUIRE(child.begin_mutation(t1).copy_value_from(key.view()));
    }

    CountingBuilderContext builds;
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &counting_key_value_ops, &builds, t1);
    auto initial = proxy_view.as_dict();
    const auto slot = initial.find_slot(key.view());
    const auto address = initial.at_slot(slot).data();
    const auto capacity = initial.slot_capacity();
    REQUIRE(builds.calls == 1);

    RecordingSlotObserver lifecycle;
    initial.key_set().subscribe_slot_observer(&lifecycle);
    {
        auto mutation_source = source.view();
        auto mutation = mutation_source.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
    }
    REQUIRE(builds.calls == 1);
    REQUIRE(lifecycle.events == std::vector<std::string>{"remove:" + std::to_string(slot)});

    proxy_view = proxy.view();
    source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &counting_key_value_ops, &builds, t2);
    auto pending_view = proxy.view();
    auto pending = pending_view.as_dict();
    REQUIRE(builds.calls == 1);
    REQUIRE_FALSE(pending.slot_live(slot));
    REQUIRE(pending.slot_removed(slot));
    REQUIRE(pending.slot_occupied(slot));
    REQUIRE(pending.at_slot(slot).data() == address);
    REQUIRE(pending.slot_capacity() == capacity);
    REQUIRE(lifecycle.events == std::vector<std::string>{"remove:" + std::to_string(slot)});

    {
        auto mutation_source = source.view();
        auto mutation = mutation_source.as_dict().begin_mutation(t2);
        auto retained = mutation.at(key.view());
        // The key returns as a new member, without its old value (hgraph#2448).
        REQUIRE_FALSE(retained.has_current_value());
    }
    auto resurrected_view = proxy.view();
    auto resurrected = resurrected_view.as_dict();
    REQUIRE(builds.calls == 2);
    REQUIRE(resurrected.slot_live(slot));
    REQUIRE(resurrected.at_slot(slot).data() == address);
    REQUIRE(resurrected.slot_capacity() == capacity);
    REQUIRE(lifecycle.events == std::vector<std::string>{
                                    "remove:" + std::to_string(slot),
                                    "insert:" + std::to_string(slot)});
    resurrected.key_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy cache-style resync builds deferred same-time inserts without announcing them twice")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);

    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key_one{1};
    Value key_two{2};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    CountingBuilderContext builds;
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &counting_key_value_ops, &builds, t1);
    REQUIRE(builds.calls == 0);

    RecordingSlotObserver lifecycle;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&lifecycle);
    {
        auto source_data = source.view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        auto one = mutation.at(key_one.view());
        REQUIRE(one.begin_mutation(t2).copy_value_from(key_one.view()));
        auto two = mutation.at(key_two.view());
        REQUIRE(two.begin_mutation(t2).copy_value_from(key_two.view()));
    }

    source_view = source.view();
    auto source_dict = source_view.as_dict();
    const auto slot_one = source_dict.find_slot(key_one.view());
    const auto slot_two = source_dict.find_slot(key_two.view());
    REQUIRE(builds.calls == 1);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot_one)) == 1);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot_two)) == 1);

    proxy_view = proxy.view();
    bind_tsd_proxy(proxy_view, source_dict, &counting_key_value_ops, &builds, t2);
    auto cached = proxy_view.as_dict();
    REQUIRE(builds.calls == 2);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot_one)) == 1);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot_two)) == 1);
    REQUIRE(cached.at(key_one.view()).value().checked_as<std::int32_t>() == 1);
    REQUIRE(cached.at(key_two.view()).value().checked_as<std::int32_t>() == 2);

    proxy_view = proxy.view();
    source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &counting_key_value_ops, &builds, t2);
    REQUIRE(builds.calls == 2);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot_one)) == 1);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot_two)) == 1);
    proxy_view.as_dict().key_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy same-time identity reconciliation builds once and repeat reads only compare")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value value{11};
        REQUIRE(child.begin_mutation(t1).copy_value_from(value.view()));
    }

    IdentityCountingContext counts;
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &identity_counting_ops, &counts, t1,
                   TSDProxyChildRefresh::OnChildTick);
    REQUIRE(counts.builds == 1);

    {
        auto source_data = source.view();
        auto child = source_data.as_dict().at(key.view());
        Value first{12};
        REQUIRE(child.begin_mutation(t2).copy_value_from(first.view()));
        Value second{13};
        static_cast<void>(child.begin_mutation(t2).copy_value_from(second.view()));
    }
    REQUIRE(counts.builds == 2);

    proxy_view = proxy.view();
    auto dict = proxy_view.as_dict();
    REQUIRE(dict.at(key.view()).value().checked_as<std::int32_t>() == 13);
    REQUIRE(counts.builds == 3);
    const auto matches_after_reconcile = counts.matches;
    REQUIRE(dict.at(key.view()).value().checked_as<std::int32_t>() == 13);
    REQUIRE(dict.at(key.view()).value().checked_as<std::int32_t>() == 13);
    REQUIRE(counts.builds == 3);
    REQUIRE(counts.matches == matches_after_reconcile + 2);
}

TEST_CASE("TSDProxy sparse value ticks do not check unrelated child identities")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    constexpr std::int32_t key_count = 512;
    auto source_view = source.view();
    auto proxy_view = proxy.view();
    {
        auto mutation = source_view.as_dict().begin_mutation(t1);
        for (std::int32_t i = 0; i < key_count; ++i)
        {
            Value key{i};
            Value value{i};
            REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(value.view()));
        }
    }

    IdentityCountingContext counts;
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &identity_counting_ops, &counts, t1,
                   TSDProxyChildRefresh::OnChildTick);
    REQUIRE(counts.builds == key_count);
    counts = {};

    Value key{key_count / 2};
    const auto slot = source_view.as_dict().find_slot(key.view());
    Value value{900};
    REQUIRE(source_view.as_dict().at(key.view()).begin_mutation(t2).copy_value_from(value.view()));

    SECTION("source notification only refreshes the changed slot")
    {
        REQUIRE(counts.builds == 1);
        REQUIRE(counts.matches == 0);
    }
    SECTION("modified-slot traversal only checks changed candidates")
    {
        counts = {};
        auto dict = proxy_view.as_dict();
        REQUIRE(dict.next_modified_slot() == slot);
        REQUIRE(dict.next_modified_slot(slot) == TS_DATA_NO_CHILD_ID);
        REQUIRE(counts.builds == 0);
        REQUIRE(counts.matches <= 1);
    }
    SECTION("later writes in the same cycle are bound when they are published")
    {
        Value second_key{key_count - 1};
        const auto second_slot = source_view.as_dict().find_slot(second_key.view());
        Value second_value{901};
        counts = {};
        REQUIRE(source_view.as_dict().at(second_key.view()).begin_mutation(t2).copy_value_from(second_value.view()));
        // The root wake was spent on the first write. A consumer that never
        // reads the child still has to hear from it (hgraph#2619).
        REQUIRE(counts.builds == 1);
        REQUIRE(counts.matches == 0);
        counts = {};
        auto dict = proxy_view.as_dict();
        const auto first = std::min(slot, second_slot);
        const auto last = std::max(slot, second_slot);
        REQUIRE(dict.next_modified_slot() == first);
        REQUIRE(dict.next_modified_slot(first) == last);
        REQUIRE(dict.next_modified_slot(last) == TS_DATA_NO_CHILD_ID);
        REQUIRE(counts.builds == 0);
        REQUIRE(counts.matches <= 2);
        REQUIRE(dict.at(second_key.view()).value().checked_as<std::int32_t>() == 901);
    }
    SECTION("modified-value ranges do not reconcile unrelated bindings")
    {
        counts = {};
        auto dict = proxy_view.as_dict();
        REQUIRE(range_count(dict.modified_values(t2)) == 1);
        REQUIRE(counts.builds == 0);
        REQUIRE(counts.matches <= 1);
    }
    SECTION("a child tick without a source write does not inspect stale source deltas")
    {
        const auto t3 = t2 + TimeDelta{1};
        Value third_key{key_count - 1};
        const auto third_slot = source_view.as_dict().find_slot(third_key.view());
        auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
        auto child = TSDataView{TSRoleTypeRef{element_type.as_role()}, storage.owned_child_memory(third_slot)};
        Value third_value{902};
        REQUIRE(child.begin_mutation(t3).copy_value_from(third_value.view()));
        counts = {};
        auto dict = proxy_view.as_dict();
        REQUIRE(dict.modified(t3));
        REQUIRE(dict.next_modified_slot() == third_slot);
        REQUIRE(dict.next_modified_slot(third_slot) == TS_DATA_NO_CHILD_ID);
        REQUIRE(counts.builds == 0);
        REQUIRE(counts.matches == 0);
    }
    SECTION("source and child-only ticks merge in slot order")
    {
        auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
        std::vector<std::size_t> expected;
        for (std::int32_t i = 0; i < key_count; i += 2)
        {
            Value child_key{i};
            const auto child_slot = source_view.as_dict().find_slot(child_key.view());
            auto child = TSDataView{TSRoleTypeRef{element_type.as_role()}, storage.owned_child_memory(child_slot)};
            Value child_value{i + 1000};
            static_cast<void>(child.begin_mutation(t2).copy_value_from(child_value.view()));
            REQUIRE(child.value().checked_as<std::int32_t>() == i + 1000);
            expected.push_back(child_slot);
        }
        std::ranges::sort(expected);
        counts = {};
        auto dict = proxy_view.as_dict();
        std::vector<std::size_t> actual;
        for (auto current = dict.next_modified_slot(); current != TS_DATA_NO_CHILD_ID;
             current = dict.next_modified_slot(current))
        {
            actual.push_back(current);
        }
        REQUIRE(actual == expected);
        REQUIRE(counts.builds == 0);
        REQUIRE(counts.matches == 0);
    }
    SECTION("new child records shorten a cached search gap and survive rewinding")
    {
        auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
        auto dict = proxy_view.as_dict();
        auto write_child = [&](std::int32_t key_value, DateTime time) {
            Value child_key{key_value};
            const auto child_slot = source_view.as_dict().find_slot(child_key.view());
            auto child = TSDataView{TSRoleTypeRef{element_type.as_role()}, storage.owned_child_memory(child_slot)};
            Value child_value{key_value + 1000};
            REQUIRE(child.begin_mutation(time).copy_value_from(child_value.view()));
            return child_slot;
        };
        const auto far_slot = write_child(key_count - 1, t2);
        Value second_key{key_count / 2 + 1};
        Value second_value{901};
        const auto second_slot = source_view.as_dict().find_slot(second_key.view());
        REQUIRE(source_view.as_dict().at(second_key.view()).begin_mutation(t2).copy_value_from(second_value.view()));
        REQUIRE(dict.next_modified_slot(slot) == second_slot);
        const auto middle_slot = write_child(key_count / 2 + 2, t2);
        REQUIRE(slot < middle_slot);
        REQUIRE(middle_slot < far_slot);
        REQUIRE(dict.next_modified_slot(second_slot) == middle_slot);
        REQUIRE(dict.next_modified_slot(middle_slot) == far_slot);
        REQUIRE(dict.next_modified_slot(far_slot) == TS_DATA_NO_CHILD_ID);
        REQUIRE(dict.next_modified_slot() == slot);
        REQUIRE(dict.next_modified_slot(slot) == second_slot);
        REQUIRE(dict.next_modified_slot(second_slot) == middle_slot);

        const auto first_slot = write_child(0, t2 + TimeDelta{1});
        REQUIRE(dict.next_modified_slot() == first_slot);
        REQUIRE(dict.next_modified_slot(first_slot) == TS_DATA_NO_CHILD_ID);
    }
    SECTION("a child record after an exhausted search is visible in the same cycle")
    {
        auto dict = proxy_view.as_dict();
        REQUIRE(dict.next_modified_slot(slot) == TS_DATA_NO_CHILD_ID);
        Value child_key{key_count - 1};
        const auto child_slot = source_view.as_dict().find_slot(child_key.view());
        REQUIRE(slot < child_slot);
        auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
        auto child = TSDataView{TSRoleTypeRef{element_type.as_role()}, storage.owned_child_memory(child_slot)};
        Value child_value{999};
        REQUIRE(child.begin_mutation(t2).copy_value_from(child_value.view()));
        REQUIRE(dict.next_modified_slot(slot) == child_slot);
        REQUIRE(dict.next_modified_slot(child_slot) == TS_DATA_NO_CHILD_ID);
    }
}

TEST_CASE("TSDProxy stale child records join the current updated window")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<std::int32_t>("int32");
    const auto *ts       = registry.ts(integer);
    const auto *tsd      = registry.tsd(integer, ts);
    const auto  source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto  element_type = TSDataPlanFactory::instance().data_type_for(ts);

    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key_one{1};
    Value key_two{2};
    Value value_one{11};
    Value value_two{22};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        mutation.set(key_one.view(), value_one.view());
        mutation.set(key_two.view(), value_two.view());
    }

    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);

    proxy_view = proxy.view();
    auto proxy_dict = proxy_view.as_dict();
    const auto slot_one = proxy_dict.find_slot(key_one.view());
    const auto slot_two = proxy_dict.find_slot(key_two.view());
    REQUIRE(slot_one != TS_DATA_NO_CHILD_ID);
    REQUIRE(slot_two != TS_DATA_NO_CHILD_ID);

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.record_child_modified(slot_one, t2);
    REQUIRE(storage.tracking().record_modified(t2));
    REQUIRE(storage.child_updated(slot_one));
    REQUIRE_FALSE(storage.child_updated(slot_two));

    storage.record_child_modified(slot_two, t1);
    REQUIRE_FALSE(storage.tracking().record_modified(t1));
    REQUIRE(storage.tracking().last_modified_time == t2);
    REQUIRE(storage.child_updated(slot_one));
    REQUIRE(storage.child_updated(slot_two));
}

TEST_CASE("TSDProxy announced insertion retries a failed build without a second insert")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};

    FailingValueBuilderContext builds{.failures_remaining = 2};
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops, &builds, t1);
    RecordingSlotObserver lifecycle;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&lifecycle);

    REQUIRE_THROWS_AS(([&] {
        auto source_data = source.view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        auto child = mutation.at(key.view());
        Value value{11};
        static_cast<void>(child.begin_mutation(t2).copy_value_from(value.view()));
    })(), std::runtime_error);
    source_view = source.view();
    const auto slot = source_view.as_dict().find_slot(key.view());
    REQUIRE(builds.calls == 1);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 1);

    proxy_view = proxy.view();
    auto pending = proxy_view.as_dict();
    REQUIRE_THROWS_AS(pending.at(key.view()), std::runtime_error);
    REQUIRE(builds.calls == 2);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 1);

    {
        auto source_data = source.view();
        auto child = source_data.as_dict().at(key.view());
        Value value{12};
        REQUIRE(child.begin_mutation(t3).copy_value_from(value.view()));
    }
    proxy_view = proxy.view();
    auto recovered = proxy_view.as_dict();
    REQUIRE(builds.calls == 3);
    REQUIRE(recovered.at(key.view()).value().checked_as<std::int32_t>() == 12);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 1);
    recovered.key_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy fresh insert callback may release the proxy", "[proxy][lifetime]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    std::optional<TSData> proxy{std::in_place, proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto proxy_view = proxy->view();
        auto source_view = source.view();
        bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    }

    // The owner releases the proxy from the proxy's own insert callback. The
    // proxy must not touch its state once the callback returns (hgraph#2172).
    struct ReleasingObserver final : SlotObserver
    {
        std::optional<TSData> *proxy{nullptr};
        std::size_t inserts{0};
        bool fail{false};
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override
        {
            ++inserts;
            proxy->reset();
            if (fail) { throw std::runtime_error("injected release-and-throw"); }
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    } releasing;
    releasing.proxy = &proxy;
    {
        auto proxy_view = proxy->view();
        proxy_view.as_dict().key_set().subscribe_slot_observer(&releasing);
    }

    SECTION("the callback returns")
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t2);
        auto child = mutation.at(key.view());
        REQUIRE(child.begin_mutation(t2).copy_value_from(key.view()));
    }
    SECTION("the callback throws")
    {
        releasing.fail = true;
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t2);
        REQUIRE_THROWS_AS(mutation.at(key.view()), std::runtime_error);
    }
    REQUIRE(releasing.inserts == 1);
    REQUIRE_FALSE(proxy.has_value());
    auto source_view = source.view();
    REQUIRE(source_view.observer_count() == 0);
    REQUIRE(source_view.as_dict().contains(key.view()));
}

TEST_CASE("TSDProxy resume settles a fresh key announced before the suspension", "[proxy]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});

    NodeTypeMetaData schema;
    schema.display_name = "resume_settle_tsd_source";
    schema.output_schema = tsd;
    schema.node_kind = NodeKind::PullSource;
    GraphBuilder builder;
    builder.add_node(NodeBuilder::native(std::move(schema)));
    testing::MockRootGraph graph{builder};
    auto node = graph.graph().node_at(0);

    TSData upstream{proxy_type};
    TSData downstream{proxy_type};
    Value held{1};
    Value announced{2};
    Value replayed{3};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto write = [&](const Value &key, DateTime now) {
        auto output = node.output(now);
        auto source_dict = output.data_view().as_dict();
        auto mutation = source_dict.begin_mutation(now);
        REQUIRE(mutation.at(key.view()).begin_mutation(now).copy_value_from(key.view()));
    };
    write(held, t1);

    // A copies the node-owned source's values; B's builder throws when the A
    // child it reads has no value.
    FailingValueBuilderContext upstream_builds{};
    FailingValueBuilderContext builds{};
    auto upstream_view = upstream.view();
    auto downstream_view = downstream.view();
    {
        auto output = node.output(t1);
        auto source_dict = output.data_view().as_dict();
        bind_tsd_proxy(upstream_view, source_dict, &failing_value_ops, &upstream_builds, t1);
    }
    bind_tsd_proxy(downstream_view, upstream_view.as_dict(), &failing_value_ops, &builds, t1);
    auto &a = *static_cast<TSDProxy *>(const_cast<void *>(upstream_view.data()));

    // Reads the key announced before the suspension from the resume's replay
    // of the key written after it.
    struct ReplayReader final : SlotObserver
    {
        const TSData *proxy{nullptr};
        const Value *key{nullptr};
        std::vector<std::pair<bool, DateTime>> reads;
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override
        {
            auto view = proxy->view();
            auto child = view.as_dict().at(key->view());
            const bool valued = child.has_current_value() && child.value().checked_as<std::int32_t>() == 2;
            reads.emplace_back(valued, child.last_modified_time());
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    } reader;
    reader.proxy = &upstream;
    reader.key = &announced;

    {
        // A announces the fresh key, then is suspended before the flush
        // could time it; the second fresh key is written while suspended.
        detail::DeferredTSDNotificationScope evaluation{node.data(), t2};
        write(announced, t2);
        a.suspend_source();
        write(replayed, t2);
    }

    upstream_view.as_dict().key_set().subscribe_slot_observer(&reader);
    auto unsubscribe = make_scope_exit([&]() noexcept {
        auto view = upstream.view();
        view.as_dict().key_set().unsubscribe_slot_observer(&reader);
    });
    {
        auto output = node.output(t2);
        auto source_dict = output.data_view().as_dict();
        REQUIRE_NOTHROW(bind_tsd_proxy(upstream_view, source_dict, &failing_value_ops, &upstream_builds, t2));
    }
    REQUIRE(reader.reads == std::vector<std::pair<bool, DateTime>>{{true, t2}});

    downstream_view = downstream.view();
    for (const auto *key : {&announced, &replayed})
    {
        auto projected = downstream_view.as_dict().at(key->view());
        REQUIRE(projected.value().checked_as<std::int32_t>() == key->view().checked_as<std::int32_t>());
        REQUIRE(projected.last_modified_time() == t2);
    }
}

TEST_CASE("TSDProxy resume reads a retained child without taking over its later insert", "[proxy]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{TSDataPlanFactory::instance().data_type_for(tsd)};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value first{1}, second{2}, new_first{11}, new_second{22};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    auto source_view = source.view();
    auto dict = source_view.as_dict();
    const auto write = [&](DateTime time, const Value &one, const Value &two) {
        auto mutation = dict.begin_mutation(time);
        REQUIRE(mutation.at(first.view()).begin_mutation(time).copy_value_from(one.view()));
        REQUIRE(mutation.at(second.view()).begin_mutation(time).copy_value_from(two.view()));
    };
    write(t1, first, second);
    REQUIRE(dict.find_slot(first.view()) == 0);
    REQUIRE(dict.find_slot(second.view()) == 1);
    FailingValueBuilderContext builds{};
    auto view = proxy.view();
    bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t1);
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(first.view()));
        REQUIRE(mutation.erase(second.view()));
    }
    static_cast<TSDProxy *>(const_cast<void *>(view.data()))->suspend_source();
    write(t2, new_first, new_second);

    struct Reader final : SlotObserver
    {
        const TSData *proxy{nullptr};
        std::function<void()> rebind;
        std::vector<std::size_t> inserts;
        std::int32_t retained_value{};
        DateTime retained_time{MIN_DT};
        std::size_t inserts_after_read{};
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t slot) override
        {
            inserts.push_back(slot);
            if (slot != 0) { return; }
            if (rebind) { rebind(); }
            auto view = proxy->view();
            auto child = view.as_dict().at_slot(1);
            retained_value = child.value().checked_as<std::int32_t>();
            retained_time = child.last_modified_time();
            inserts_after_read = inserts.size();
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    } reader;
    RecordingSlotObserver after;
    reader.proxy = &proxy;
    view.as_dict().key_set().subscribe_slot_observer(&reader);
    view.as_dict().key_set().subscribe_slot_observer(&after);
    auto unsubscribe = make_scope_exit([&]() noexcept {
        view.as_dict().key_set().unsubscribe_slot_observer(&reader);
        view.as_dict().key_set().unsubscribe_slot_observer(&after);
    });
    std::size_t expected_builds = 4;
    SECTION("the first replay build succeeds") {}
    SECTION("the first observer rebinds the resuming proxy to the same source")
    {
        reader.rebind = [&] { bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t2); };
    }
    SECTION("the first replay build fails once")
    {
        builds.failures_remaining = 1;
        REQUIRE_THROWS_AS(bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t2), std::runtime_error);
        REQUIRE(reader.inserts.empty());
        REQUIRE(builds.calls == 3);
        ++expected_builds;
    }
    REQUIRE_NOTHROW(bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t2));
    REQUIRE(after.events == std::vector<std::string>{"insert:0", "insert:1"});
    REQUIRE(reader.retained_value == 2);
    REQUIRE(reader.retained_time == t1);
    REQUIRE(reader.inserts_after_read == 1);
    REQUIRE(reader.inserts == std::vector<std::size_t>{0, 1});
    REQUIRE(view.as_dict().at(first.view()).value().checked_as<std::int32_t>() == 11);
    REQUIRE(view.as_dict().at(second.view()).value().checked_as<std::int32_t>() == 22);
    REQUIRE(view.as_dict().at(first.view()).last_modified_time() == t2);
    REQUIRE(view.as_dict().at(second.view()).last_modified_time() == t2);
    REQUIRE(builds.calls == expected_builds);
}

TEST_CASE("TSDProxy mixed resume announces a retained insert once when its build wakes a downstream proxy", "[proxy]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});

    NodeTypeMetaData schema;
    schema.display_name = "mixed_resume_tsd_source";
    schema.output_schema = tsd;
    schema.node_kind = NodeKind::PullSource;
    GraphBuilder builder;
    builder.add_node(NodeBuilder::native(std::move(schema)));
    testing::MockRootGraph graph{builder};
    auto node = graph.graph().node_at(0);

    TSData upstream{proxy_type};
    std::optional<TSData> adapter;
    TSData downstream{proxy_type};
    Value removed{1};
    Value revived{2};
    Value original{20};
    Value fresh{3};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    {
        auto output = node.output(t1);
        auto source_dict = output.data_view().as_dict();
        auto mutation = source_dict.begin_mutation(t1);
        REQUIRE(mutation.at(removed.view()).begin_mutation(t1).copy_value_from(removed.view()));
        REQUIRE(mutation.at(revived.view()).begin_mutation(t1).copy_value_from(original.view()));
    }
    // A copies the node-owned source's values (the key builder cannot
    // rebuild a retained child with an unchanged key). B's builder throws
    // when the A child it reads has no value, so it fails if that child is
    // still awaiting a time.
    FailingValueBuilderContext upstream_builds{};
    FailingValueBuilderContext builds{};
    auto upstream_view = upstream.view();
    auto downstream_view = downstream.view();
    {
        auto output = node.output(t1);
        auto source_dict = output.data_view().as_dict();
        REQUIRE(source_dict.find_slot(removed.view()) == 0);
        REQUIRE(source_dict.find_slot(revived.view()) == 1);
        bind_tsd_proxy(upstream_view, source_dict, &failing_value_ops, &upstream_builds, t1);
    }
    // Count deliveries on both sides of B, including when B throws.
    RecordingSlotObserver inserts, after, after_relay, downstream_inserts;
    upstream_view.as_dict().key_set().subscribe_slot_observer(&inserts);
    const bool adapt_keys = GENERATE(false, true);
    CAPTURE(adapt_keys);
    if (adapt_keys)
    {
        adapter.emplace(tsd_key_adapter_data_type_for(*tsd, element_type.as_role(),
                                                       ValuePlanFactory::instance().type_for(integer)));
        bind_tsd_key_adapter(adapter->view(), upstream_view.as_dict());
    }
    const auto &input = adapter ? *adapter : upstream;
    auto input_view = input.view();
    bind_tsd_proxy(downstream_view, input_view.as_dict(), &failing_value_ops, &builds, t1);
    upstream_view.as_dict().key_set().subscribe_slot_observer(&after);
    if (adapter) { input_view.as_dict().key_set().subscribe_slot_observer(&after_relay); }
    downstream_view.as_dict().key_set().subscribe_slot_observer(&downstream_inserts);
    FailingValueBuilderContext third_builds{};
    TSData third{proxy_type};
    auto third_view = third.view();
    bind_tsd_proxy(third_view, downstream_view.as_dict(), &failing_value_ops, &third_builds, t1);
    RecordingSlotObserver third_inserts;
    third_view.as_dict().key_set().subscribe_slot_observer(&third_inserts);
    auto &a = *static_cast<TSDProxy *>(const_cast<void *>(upstream_view.data()));

    // The preceding cycle frees slot 0.
    {
        detail::DeferredTSDNotificationScope evaluation{node.data(), t2};
        auto output = node.output(t2);
        auto source_dict = output.data_view().as_dict();
        auto mutation = source_dict.begin_mutation(t2);
        REQUIRE(mutation.erase(removed.view()));
    }

    // During A's write B still awaits A's insert. During B's write both
    // children have the new value, but B has not announced its insert.
    struct WakeReader final : Notifiable
    {
        const TSData *upstream{nullptr};
        const TSData *downstream{nullptr};
        const FailingValueBuilderContext *rebind{nullptr};
        std::vector<std::pair<std::int32_t, std::int32_t>> reads;
        void notify(DateTime) override
        {
            auto a = upstream->view();
            auto b = downstream->view();
            if (rebind) { bind_tsd_proxy(b, a.as_dict(), &failing_value_ops, rebind, a.last_modified_time()); }
            const auto current = a.as_dict().at_slot(1).value().checked_as<std::int32_t>();
            const auto projected = b.as_dict().at_slot(1).value().checked_as<std::int32_t>();
            reads.emplace_back(current, projected);
        }
    } reader;
    bool read_downstream_build = false;
    bool fail_downstream_build = false;
    bool rebind_third = false;
    auto unsubscribe = make_scope_exit([&]() noexcept {
        third_view.as_dict().key_set().unsubscribe_slot_observer(&third_inserts);
        upstream_view.as_dict().key_set().unsubscribe_slot_observer(&inserts);
        upstream_view.as_dict().key_set().unsubscribe_slot_observer(&after);
        if (adapter) { input_view.as_dict().key_set().unsubscribe_slot_observer(&after_relay); }
        downstream_view.as_dict().key_set().unsubscribe_slot_observer(&downstream_inserts);
        if (reader.upstream) { (read_downstream_build ? downstream_view : upstream_view).unsubscribe(&reader); }
    });
    bool has_fresh = true;
    const auto write = [&](const Value &key) {
        auto output = node.output(t3);
        auto source_dict = output.data_view().as_dict();
        auto mutation = source_dict.begin_mutation(t3);
        REQUIRE(mutation.at(key.view()).begin_mutation(t3).copy_value_from(key.view()));
    };
    {
        detail::DeferredTSDNotificationScope evaluation{node.data(), t3};
        {
            auto output = node.output(t3);
            auto source_dict = output.data_view().as_dict();
            auto mutation = source_dict.begin_mutation(t3);
            REQUIRE(mutation.erase(revived.view()));
        }
        SECTION("the fresh key is written after the suspension")
        {
            a.suspend_source();
            write(fresh);
        }
        SECTION("the fresh key is written before the suspension")
        {
            write(fresh);
            a.suspend_source();
        }
        SECTION("no fresh key")
        {
            has_fresh = false;
            a.suspend_source();
        }
        SECTION("the downstream builder fails once during replay")
        {
            has_fresh = false;
            a.suspend_source();
            fail_downstream_build = true;
            SECTION("recover by reading B") {}
            SECTION("recover by rebinding C before reading B") { rebind_third = true; }
        }
        SECTION("the downstream build wakes a reader of its own slot")
        {
            has_fresh = false;
            a.suspend_source();
            reader.upstream = &upstream;
            reader.downstream = &downstream;
            read_downstream_build = true;
            downstream_view.subscribe(&reader);
            SECTION("during the insert callback") {}
            SECTION("during a read retry after the callback failed") { fail_downstream_build = true; }
        }
        SECTION("an upstream wake resynchronises the downstream proxy")
        {
            has_fresh = false;
            a.suspend_source();
            reader.upstream = &input;
            reader.downstream = &downstream;
            reader.rebind = &builds;
            upstream_view.subscribe(&reader);
        }
        SECTION("a root observer reads both proxies during the retained build")
        {
            has_fresh = false;
            a.suspend_source();
            reader.upstream = &upstream;
            reader.downstream = &downstream;
            upstream_view.subscribe(&reader);
        }
        write(revived);
        auto output = node.output(t3);
        auto source_dict = output.data_view().as_dict();
        if (has_fresh) { REQUIRE(source_dict.find_slot(fresh.view()) == 0); }
        REQUIRE(source_dict.find_slot(revived.view()) == 1);
    }

    // The root flush ran with A suspended; resume A at the evaluation time.
    {
        auto output = node.output(t3);
        auto source_dict = output.data_view().as_dict();
        if (fail_downstream_build)
        {
            builds.failures_remaining = 1;
            REQUIRE_THROWS_AS(bind_tsd_proxy(upstream_view, source_dict, &failing_value_ops, &upstream_builds, t3),
                              std::runtime_error);
            REQUIRE(builds.failures_remaining == 0);
            REQUIRE(std::ranges::count(downstream_inserts.events, "insert:1") == 0);
            REQUIRE(after.events == inserts.events);
            if (adapter) { REQUIRE(after_relay.events == inserts.events); }
        }
        REQUIRE_NOTHROW(bind_tsd_proxy(upstream_view, source_dict, &failing_value_ops, &upstream_builds, t3));
    }
    REQUIRE(std::ranges::count(inserts.events, "insert:1") == 1);
    REQUIRE(after.events == inserts.events);
    if (adapter) { REQUIRE(after_relay.events == inserts.events); }
    REQUIRE(std::ranges::count(inserts.events, "insert:0") == (has_fresh ? 1 : 0));
    REQUIRE(upstream_builds.calls == (has_fresh ? 4u : 3u));
    if (rebind_third)
    {
        // Reading B to build C can itself retry B and deliver C's insert.
        REQUIRE(third_builds.calls == 2);
        REQUIRE_NOTHROW(bind_tsd_proxy(third_view, downstream_view.as_dict(), &failing_value_ops, &third_builds, t3));
        REQUIRE(third_builds.calls == 3);
        REQUIRE(std::ranges::count(third_inserts.events, "insert:1") == 1);
        auto child = third_view.as_dict().at_slot(1);
        REQUIRE(child.value().checked_as<std::int32_t>() == 2);
        REQUIRE(child.last_modified_time() == t3);
    }
    downstream_view = downstream.view();
    if (has_fresh)
    {
        auto projected = downstream_view.as_dict().at(fresh.view());
        REQUIRE(projected.value().checked_as<std::int32_t>() == 3);
        REQUIRE(projected.last_modified_time() == t3);
    }
    auto revived_child = downstream_view.as_dict().at(revived.view());
    REQUIRE(revived_child.value().checked_as<std::int32_t>() == 2);
    REQUIRE(revived_child.last_modified_time() == t3);
    REQUIRE(std::ranges::count(downstream_inserts.events, "insert:1") == 1);
    if (reader.upstream)
        REQUIRE(reader.reads == std::vector<std::pair<std::int32_t, std::int32_t>>{{2, read_downstream_build ? 2 : 20}});
}

TEST_CASE("TSDProxy resume settles replayed inserts before waking a downstream proxy", "[proxy]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});
    TSData store{source_type};
    TSData upstream{proxy_type};
    TSData downstream{proxy_type};
    Value key{7};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};

    // The downstream builder throws when its source child has no value, so it
    // fails if the upstream child it reads is still awaiting a time.
    FailingValueBuilderContext builds{};
    auto store_view = store.view();
    auto upstream_view = upstream.view();
    auto downstream_view = downstream.view();
    bind_tsd_proxy(upstream_view, store_view.as_dict(), &key_value_ops, nullptr, t1);
    bind_tsd_proxy(downstream_view, upstream_view.as_dict(), &failing_value_ops, &builds, t1);

    static_cast<TSDProxy *>(const_cast<void *>(upstream_view.data()))->suspend_source();
    {
        auto mutation = store_view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.at(key.view()).begin_mutation(t2).copy_value_from(key.view()));
    }
    REQUIRE_NOTHROW(bind_tsd_proxy(upstream_view, store_view.as_dict(), &key_value_ops, nullptr, t2));

    downstream_view = downstream.view();
    REQUIRE(builds.calls == 1);
    auto projected = downstream_view.as_dict().at(key.view());
    REQUIRE(projected.value().checked_as<std::int32_t>() == 7);
    REQUIRE(projected.last_modified_time() == t2);
}

TEST_CASE("TSDProxy cancelled inserts do not accumulate awaiting records", "[proxy]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);

    NodeTypeMetaData schema;
    schema.display_name = "cancelling_tsd_source";
    schema.output_schema = tsd;
    schema.node_kind = NodeKind::PullSource;
    GraphBuilder builder;
    builder.add_node(NodeBuilder::native(std::move(schema)));
    testing::MockRootGraph graph{builder};
    auto node = graph.graph().node_at(0);

    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value held{1};
    Value temporary{2};
    Value late{3};
    const auto t1 = MIN_ST;
    {
        auto output = node.output(t1);
        auto mutation = output.data_view().as_dict().begin_mutation(t1);
        REQUIRE(mutation.at(held.view()).begin_mutation(t1).copy_value_from(held.view()));
    }
    auto proxy_view = proxy.view();
    {
        auto output = node.output(t1);
        bind_tsd_proxy(proxy_view, output.data_view().as_dict(), &key_value_ops, nullptr, t1);
    }
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));

    // Each deferred evaluation adds and erases one key: the net delta is
    // empty, so the source delivers neither a key relay nor a root wake.
    constexpr std::size_t cycles = 64;
    std::size_t most_records = 0;
    auto now = t1;
    for (std::size_t cycle = 0; cycle < cycles; ++cycle)
    {
        now += TimeDelta{1};
        detail::DeferredTSDNotificationScope evaluation{node.data(), now};
        auto output = node.output(now);
        auto mutation = output.data_view().as_dict().begin_mutation(now);
        REQUIRE(mutation.at(temporary.view()).begin_mutation(now).copy_value_from(temporary.view()));
        REQUIRE(mutation.erase(temporary.view()));
        most_records = std::max(most_records, storage.awaiting_insert_records());
    }
    REQUIRE(node.output(now).last_modified_time() == t1);
    REQUIRE(most_records <= 9);
    REQUIRE(storage.awaiting_insert_records() <= 9);

    // A real write afterwards is delivered and settles what is outstanding.
    now += TimeDelta{1};
    {
        detail::DeferredTSDNotificationScope evaluation{node.data(), now};
        auto output = node.output(now);
        auto mutation = output.data_view().as_dict().begin_mutation(now);
        REQUIRE(mutation.at(late.view()).begin_mutation(now).copy_value_from(late.view()));
    }
    REQUIRE(storage.awaiting_insert_records() == 0);
    proxy_view = proxy.view();
    auto projected = proxy_view.as_dict().at(late.view());
    REQUIRE(projected.value().checked_as<std::int32_t>() == 3);
    REQUIRE(projected.last_modified_time() == now);
    REQUIRE_FALSE(proxy_view.as_dict().contains(temporary.view()));
}

TEST_CASE("TSDProxy builds a fresh key retried in the same tick after an insert callback throws", "[proxy]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value first{1};
    Value second{2};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    auto proxy_view = proxy.view();
    const bool throw_on_source = GENERATE(false, true);
    CAPTURE(throw_on_source);
    auto source_view = source.view();
    if (!throw_on_source) { bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1); }

    struct ThrowOnce final : SlotObserver
    {
        bool armed{false};
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override
        {
            if (std::exchange(armed, false)) { throw std::runtime_error("injected insert observer failure"); }
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    } observer;
    // The first key records t2 on the source root, so the retry below wakes nothing.
    {
        auto mutation = source_view.as_dict().begin_mutation(t2);
        auto child = mutation.at(first.view());
        REQUIRE(child.begin_mutation(t2).copy_value_from(first.view()));
    }
    // Bind before the throwing source observer. Only the timed key relay
    // can settle the structure-only proxy's pending insert (hgraph#2175).
    if (throw_on_source) { bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t2); }
    auto keys = (throw_on_source ? source_view : proxy_view).as_dict().key_set();
    keys.subscribe_slot_observer(&observer);
    auto detach = make_scope_exit([&] { keys.unsubscribe_slot_observer(&observer); });
    observer.armed = true;
    {
        auto mutation = source_view.as_dict().begin_mutation(t2);
        REQUIRE_THROWS_AS(mutation.at(second.view()), std::runtime_error);
        // The key is live; the retry finds it and writes the child at t2.
        auto child = mutation.at(second.view());
        REQUIRE(child.begin_mutation(t2).copy_value_from(second.view()));
    }

    proxy_view = proxy.view();
    auto projected = proxy_view.as_dict().at(second.view());
    REQUIRE(projected.value().checked_as<std::int32_t>() == 2);
    REQUIRE(projected.last_modified_time() == t2);
}

TEST_CASE("TSDProxy insert-owed resurrection survives builder failure and delta rollover")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    const auto t4 = t3 + TimeDelta{1};
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value value{11};
        REQUIRE(child.begin_mutation(t1).copy_value_from(value.view()));
    }

    FailingValueBuilderContext builds;
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_refresh_ops, &builds, t1,
                   TSDProxyChildRefresh::OnChildTick);
    auto initial = proxy_view.as_dict();
    const auto slot = initial.find_slot(key.view());
    auto &proxy_storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    const auto address = proxy_storage.owned_child_memory(slot);
    const auto capacity = proxy_storage.child_capacity();
    REQUIRE(builds.calls == 1);
    RecordingSlotObserver lifecycle;
    initial.key_set().subscribe_slot_observer(&lifecycle);

    builds.failures_remaining = 1;
    REQUIRE_THROWS_AS(([&] {
        auto source_data = source.view();
        auto mutation = source_data.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        static_cast<void>(mutation.at(key.view()));
    })(), std::runtime_error);
    REQUIRE(builds.calls == 2);
    REQUIRE(proxy_storage.owned_child_memory(slot) == address);
    REQUIRE(proxy_storage.child_capacity() == capacity);
    REQUIRE(std::ranges::count(lifecycle.events, "remove:" + std::to_string(slot)) == 1);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 0);

    {
        auto source_data = source.view();
        auto child = source_data.as_dict().at(key.view());
        Value value{12};
        REQUIRE(child.begin_mutation(t3).copy_value_from(value.view()));
    }
    proxy_view = proxy.view();
    auto recovered = proxy_view.as_dict();
    REQUIRE(builds.calls == 3);
    REQUIRE(proxy_storage.owned_child_memory(slot) == address);
    REQUIRE(proxy_storage.child_capacity() == capacity);
    REQUIRE(recovered.at(key.view()).value().checked_as<std::int32_t>() == 12);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 1);

    {
        auto source_data = source.view();
        auto child = source_data.as_dict().at(key.view());
        Value value{13};
        REQUIRE(child.begin_mutation(t4).copy_value_from(value.view()));
    }
    proxy_view = proxy.view();
    auto after_tick = proxy_view.as_dict();
    REQUIRE(builds.calls == 4);
    REQUIRE(after_tick.at(key.view()).value().checked_as<std::int32_t>() == 13);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 1);
    after_tick.key_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy initial unannounced build failure retains insert debt until retry")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value value{11};
        REQUIRE(child.begin_mutation(t1).copy_value_from(value.view()));
    }

    FailingValueBuilderContext builds{.failures_remaining = 1};
    auto proxy_view = proxy.view();
    RecordingSlotObserver lifecycle;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&lifecycle);
    auto source_view = source.view();
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                     &builds, t1), std::runtime_error);
    REQUIRE(builds.calls == 1);
    REQUIRE(std::ranges::count_if(lifecycle.events, [](const auto &event) {
        return event.starts_with("insert:");
    }) == 0);

    proxy_view = proxy.view();
    source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops, &builds, t2);
    auto recovered = proxy_view.as_dict();
    const auto slot = recovered.find_slot(key.view());
    REQUIRE(builds.calls == 2);
    REQUIRE(recovered.at(key.view()).value().checked_as<std::int32_t>() == 11);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 1);

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops, &builds, t2);
    REQUIRE(builds.calls == 2);
    REQUIRE(std::ranges::count(lifecycle.events, "insert:" + std::to_string(slot)) == 1);
    recovered.key_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy rejects sentinel build times before invoking the builder")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value value{11};
        REQUIRE(child.begin_mutation(t1).copy_value_from(value.view()));
    }

    FailingValueBuilderContext builds;
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                     &builds, MIN_DT), std::invalid_argument);
    REQUIRE(builds.calls == 0);
    proxy_view = proxy.view();
    source_view = source.view();
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                     &builds, MAX_DT), std::invalid_argument);
    REQUIRE(builds.calls == 0);

    proxy_view = proxy.view();
    source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops, &builds, t1);
    REQUIRE(builds.calls == 1);
    auto recovered = proxy_view.as_dict();
    REQUIRE(recovered.at(key.view()).value().checked_as<std::int32_t>() == 11);
}

TEST_CASE("TSDProxy rejects sentinel lifecycle times for an untouched empty source without side effects")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    FailingValueBuilderContext builds;
    RecordingSlotObserver lifecycle;
    auto proxy_view = proxy.view();
    proxy_view.as_dict().key_set().subscribe_slot_observer(&lifecycle);
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    const auto source_observers = source.view().observer_count();

    const auto require_unconfigured = [&] {
        REQUIRE_FALSE(storage.source_available());
        REQUIRE_FALSE(storage.element_type());
        REQUIRE(storage.child_capacity() == 0);
        REQUIRE(storage.tracking().last_modified_time == MIN_DT);
        REQUIRE(source.view().observer_count() == source_observers);
        REQUIRE(builds.calls == 0);
        REQUIRE(lifecycle.events.empty());
    };

    auto source_view = source.view();
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                     &builds, MIN_DT), std::invalid_argument);
    require_unconfigured();
    source_view = source.view();
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                     &builds, MAX_DT), std::invalid_argument);
    require_unconfigured();

    source_view = source.view();
    REQUIRE_NOTHROW(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                   &builds, MIN_ST));
    REQUIRE(storage.source_available());
    REQUIRE(storage.tracking().last_modified_time == MIN_DT);
    REQUIRE(source.view().observer_count() == source_observers + 1);
    storage.stop();

    source_view = source.view();
    REQUIRE_NOTHROW(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                   &builds, MAX_ET));
    REQUIRE(storage.source_available());
    REQUIRE(storage.tracking().last_modified_time != MAX_DT);
    REQUIRE(source.view().observer_count() == source_observers + 1);
    storage.stop();
    proxy_view.as_dict().key_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy rejects sentinel lifecycle times for a touched empty source without side effects")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value value{11};
        REQUIRE(child.begin_mutation(t1).copy_value_from(value.view()));
        REQUIRE(mutation.erase(key.view()));
    }
    auto touched_source = source.view();
    REQUIRE(touched_source.has_current_value());
    REQUIRE(touched_source.as_dict().size() == 0);

    FailingValueBuilderContext builds;
    RecordingSlotObserver lifecycle;
    auto proxy_view = proxy.view();
    proxy_view.as_dict().key_set().subscribe_slot_observer(&lifecycle);
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    const auto source_observers = source.view().observer_count();

    const auto require_unconfigured = [&] {
        REQUIRE_FALSE(storage.source_available());
        REQUIRE_FALSE(storage.element_type());
        REQUIRE(storage.child_capacity() == 0);
        REQUIRE(storage.tracking().last_modified_time == MIN_DT);
        REQUIRE(source.view().observer_count() == source_observers);
        REQUIRE(builds.calls == 0);
        REQUIRE(lifecycle.events.empty());
    };

    auto source_view = source.view();
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                     &builds, MIN_DT), std::invalid_argument);
    require_unconfigured();
    source_view = source.view();
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                     &builds, MAX_DT), std::invalid_argument);
    require_unconfigured();

    source_view = source.view();
    REQUIRE_NOTHROW(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                   &builds, MIN_ST));
    REQUIRE(storage.source_available());
    REQUIRE(storage.tracking().last_modified_time == MIN_ST);
    REQUIRE(storage.tracking().last_modified_time != MAX_DT);
    REQUIRE(source.view().observer_count() == source_observers + 1);
    storage.stop();

    source_view = source.view();
    REQUIRE_NOTHROW(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                   &builds, MAX_ET));
    REQUIRE(storage.source_available());
    REQUIRE(storage.tracking().last_modified_time == MAX_ET);
    REQUIRE(storage.tracking().last_modified_time != MAX_DT);
    REQUIRE(source.view().observer_count() == source_observers + 1);
    storage.stop();
    proxy_view.as_dict().key_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy constructs builder-created values from source key slots")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsd_int  = registry.tsd(int_meta, ts_int);

    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd_int);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts_int);

    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd_int, TSRoleTypeRef{element_type.as_role()})};

    Value key_one{1};
    Value key_two{2};
    {
        auto source_view = source.view();
        auto source_dict = source_view.as_dict();
        auto mutation    = source_dict.begin_mutation(MIN_ST);
        auto child       = mutation.at(key_one.view());
        Value value{11};
        auto  child_mutation = child.begin_mutation(MIN_ST);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto proxy_view = proxy.view();
    auto bind_source_view = source.view();
    bind_tsd_proxy(proxy_view, bind_source_view.as_dict(), &key_value_ops, nullptr, MIN_ST);

    auto initial_view = proxy.view();
    auto initial = initial_view.as_dict();
    REQUIRE(std::string{initial_view.storage_type().record()->implementation_name()} == "ts.tsd.proxy.data");
    REQUIRE(std::string{initial.key_set().base().storage_type().record()->implementation_name()} ==
            "ts.tsd.key-set.data");
    REQUIRE(std::string{initial.at(key_one.view()).storage_type().record()->implementation_name()} ==
            "ts.tsd.value.data");
    REQUIRE(initial.value().binding().ops_ref().kind == ValueOpsKind::Map);
    REQUIRE(initial.delta_value(MIN_ST).binding().ops_ref().kind == ValueOpsKind::Indexed);
    REQUIRE(initial.value().as_map().key_set().binding().ops_ref().kind == ValueOpsKind::Set);
    REQUIRE(initial.modified(MIN_ST));
    REQUIRE(initial.contains(key_one.view()));
    REQUIRE(range_count(initial.items()) == 1);
    REQUIRE(initial.at(key_one.view()).value().checked_as<std::int32_t>() == 1);
    REQUIRE_THROWS_AS(proxy.view().begin_mutation(MIN_ST), std::logic_error);

    const auto t2 = MIN_ST + TimeDelta{1};
    {
        auto source_view = source.view();
        auto source_dict = source_view.as_dict();
        auto mutation    = source_dict.begin_mutation(t2);
        auto child       = mutation.at(key_two.view());
        Value value{22};
        auto  child_mutation = child.begin_mutation(t2);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto after_add_view = proxy.view();
    auto after_add = after_add_view.as_dict();
    REQUIRE(after_add.modified(t2));
    REQUIRE(after_add.contains(key_one.view()));
    REQUIRE(after_add.contains(key_two.view()));
    REQUIRE(range_count(after_add.items()) == 2);
    REQUIRE(after_add.at(key_two.view()).value().checked_as<std::int32_t>() == 2);

    const auto t3 = t2 + TimeDelta{1};
    {
        auto source_view = source.view();
        auto source_dict = source_view.as_dict();
        auto mutation    = source_dict.begin_mutation(t3);
        REQUIRE(mutation.erase(key_one.view()));
    }

    auto after_remove_view = proxy.view();
    auto after_remove = after_remove_view.as_dict();
    REQUIRE(after_remove.modified(t3));
    REQUIRE_FALSE(after_remove.contains(key_one.view()));
    REQUIRE(after_remove.contains(key_two.view()));
    REQUIRE(range_count(after_remove.items()) == 1);

    auto removed = after_remove.key_set().removed();
    REQUIRE(range_count(removed) == 1);
    REQUIRE((*removed.begin()).checked_as<std::int32_t>() == 1);

    const auto t4 = t3 + TimeDelta{1};
    {
        auto source_view = source.view();
        auto source_dict = source_view.as_dict();
        auto child       = source_dict.at(key_two.view());
        Value value{222};
        auto  child_mutation = child.begin_mutation(t4);
        REQUIRE(child_mutation.copy_value_from(value.view()));
    }

    auto after_value_tick_view = proxy.view();
    auto after_value_tick = after_value_tick_view.as_dict();
    REQUIRE_FALSE(after_value_tick.modified(t4));
    REQUIRE(after_value_tick.at(key_two.view()).value().checked_as<std::int32_t>() == 2);
}

TEST_CASE("TSDProxy projected values preserve canonical hash equality comparison and capabilities")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *tsd_int  = registry.tsd(int_meta, ts_int);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd_int);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts_int);

    TSData source_a{source_type};
    TSData source_b{source_type};
    TSData source_different{source_type};
    TSData proxy_a{proxy_data_type_for(*tsd_int, TSRoleTypeRef{element_type.as_role()})};
    TSData proxy_b{proxy_data_type_for(*tsd_int, TSRoleTypeRef{element_type.as_role()})};
    TSData proxy_different{proxy_data_type_for(*tsd_int, TSRoleTypeRef{element_type.as_role()})};

    const auto add_key = [](TSData &source, std::int32_t key, std::int32_t value) {
        Value key_value{key};
        Value child_value{value};
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        auto child = mutation.at(key_value.view());
        auto child_mutation = child.begin_mutation(MIN_ST);
        REQUIRE(child_mutation.copy_value_from(child_value.view()));
    };
    add_key(source_a, 1, 11);
    add_key(source_a, 2, 22);
    add_key(source_b, 2, 222);
    add_key(source_b, 1, 111);
    add_key(source_different, 1, 11);
    add_key(source_different, 3, 33);

    const auto bind_proxy = [](TSData &proxy, TSData &source) {
        auto proxy_view = proxy.view();
        auto source_view = source.view();
        bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, MIN_ST);
    };
    bind_proxy(proxy_a, source_a);
    bind_proxy(proxy_b, source_b);
    bind_proxy(proxy_different, source_different);

    auto proxy_a_view = proxy_a.view();
    auto proxy_b_view = proxy_b.view();
    auto proxy_different_view = proxy_different.view();
    auto dict_a = proxy_a_view.as_dict();
    auto dict_b = proxy_b_view.as_dict();
    auto dict_different = proxy_different_view.as_dict();
    auto map_a = dict_a.value();
    auto map_b = dict_b.value();
    auto map_different = dict_different.value();
    auto keys_a = map_a.as_map().key_set();
    auto keys_b = map_b.as_map().key_set();
    auto keys_different = map_different.as_map().key_set();
    auto delta_a = dict_a.delta_value(MIN_ST);
    auto delta_b = dict_b.delta_value(MIN_ST);
    auto delta_different = dict_different.delta_value(MIN_ST);

    REQUIRE(map_a.hash() == map_b.hash());
    REQUIRE(map_a.equals(map_b));
    REQUIRE(std::is_eq(map_a.compare(map_b)));
    REQUIRE_FALSE(map_a.equals(map_different));
    REQUIRE(map_a.compare(map_different) == std::partial_ordering::unordered);
    REQUIRE_FALSE(map_a.to_string().empty());

    REQUIRE(keys_a.hash() == keys_b.hash());
    REQUIRE(keys_a.equals(keys_b));
    REQUIRE(std::is_eq(keys_a.compare(keys_b)));
    REQUIRE_FALSE(keys_a.equals(keys_different));
    REQUIRE(keys_a.compare(keys_different) == std::partial_ordering::unordered);
    REQUIRE_FALSE(keys_a.to_string().empty());

    REQUIRE(delta_a.hash() == delta_b.hash());
    REQUIRE(delta_a.equals(delta_b));
    REQUIRE(std::is_eq(delta_a.compare(delta_b)));
    REQUIRE_FALSE(delta_a.equals(delta_different));
    REQUIRE(delta_a.compare(delta_different) == std::partial_ordering::unordered);
    REQUIRE_FALSE(delta_a.to_string().empty());

    constexpr auto semantic_capabilities = TypeCapabilities::Hashable |
                                           TypeCapabilities::Equatable |
                                           TypeCapabilities::Comparable;
    const auto require_canonical_capabilities = [&](const ValueView &projected) {
        const auto canonical = ValuePlanFactory::instance().type_for(projected.schema());
        REQUIRE(canonical);
        REQUIRE((projected.binding().capabilities() & semantic_capabilities) ==
                (canonical.capabilities() & semantic_capabilities));
    };
    require_canonical_capabilities(map_a);
    require_canonical_capabilities(keys_a);
    require_canonical_capabilities(delta_a);
}

TEST_CASE("TSDProxy non-atomic maps project child value and delta storage")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *source_schema = registry.tsd(int_meta, ts_int);
    const auto *window_schema = registry.tsw(int_meta, 1, 1);
    const auto *proxy_schema = registry.tsd(int_meta, window_schema);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(source_schema);
    const auto window_type = TSDataPlanFactory::instance().data_type_for(window_schema);
    REQUIRE(window_type);

    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*proxy_schema, TSRoleTypeRef{window_type.as_role()})};
    Value key{7};
    const auto t1 = MIN_ST + TimeDelta{1};
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(t1);
        auto child = mutation.at(key.view());
        Value source_value{70};
        auto child_mutation = child.begin_mutation(t1);
        REQUIRE(child_mutation.copy_value_from(source_value.view()));
    }
    {
        auto proxy_view = proxy.view();
        auto source_view = source.view();
        bind_tsd_proxy(proxy_view, source_view.as_dict(), &window_key_ops, nullptr, t1);
    }

    auto proxy_view = proxy.view();
    auto dict = proxy_view.as_dict();
    auto live = dict.value();
    auto delta = dict.delta_value(t1).as_bundle();
    auto modified = delta.at(1);
    const auto *live_ops = checked_value_ops<MapValueOps>(live.binding(), "TSDProxy live map test");
    const auto *modified_ops = checked_value_ops<MapValueOps>(modified.binding(), "TSDProxy delta map test");
    const auto live_type = live_ops->value_binding(live_ops->context, live.data());
    const auto modified_type = modified_ops->value_binding(modified_ops->context, modified.data());
    REQUIRE(live_type.schema() == window_schema->value_schema);
    REQUIRE(modified_type.schema() == window_schema->delta_value_schema);
    REQUIRE(live_type != modified_type);

    const auto *live_keyed = live_ops->value_at(live_ops->context, live.data(), key.view().data());
    const auto *live_indexed = live_ops->value_at_index(live_ops->context, live.data(), 0);
    REQUIRE(live_keyed != nullptr);
    REQUIRE(live_indexed == live_keyed);
    auto live_direct = ValueView{live_type, live_keyed}.as_list();
    REQUIRE(live_direct.size() == 1);
    REQUIRE(live_direct.at(0).checked_as<std::int32_t>() == 7);
    auto live_values = live_ops->make_values_range(live_ops->context, live.data());
    auto live_projected = *live_values.begin();
    REQUIRE(live_projected.binding() == live_type);
    REQUIRE(live_projected.data() == live_keyed);

    const auto *modified_keyed = modified_ops->value_at(modified_ops->context, modified.data(), key.view().data());
    const auto *modified_indexed = modified_ops->value_at_index(modified_ops->context, modified.data(), 0);
    REQUIRE(modified_keyed != nullptr);
    REQUIRE(modified_indexed == modified_keyed);
    const auto change = ValueView{modified_type, modified_keyed}.as_bundle();
    REQUIRE_FALSE(change.at("cleared").checked_as<bool>());
    REQUIRE(change.at("added").as_indexed_view().size() == 1);
    REQUIRE(change.at("added").as_indexed_view().at(0).checked_as<std::int32_t>() == 7);
    REQUIRE(change.at("removed").as_indexed_view().size() == 0);
    auto modified_values = modified_ops->make_values_range(modified_ops->context, modified.data());
    auto modified_projected = *modified_values.begin();
    REQUIRE(modified_projected.binding() == modified_type);
    REQUIRE(modified_projected.data() == modified_keyed);

    Value live_owned{live};
    Value modified_owned{modified};
    CAPTURE(live.to_string(), live_owned.to_string(), live.hash(), live_owned.view().hash());
    REQUIRE(live.hash() == live_owned.view().hash());
    REQUIRE(live.equals(live_owned.view()));
    REQUIRE(std::is_eq(live.compare(live_owned.view())));
    REQUIRE(live.to_string() == live_owned.to_string());
    REQUIRE(modified.hash() == modified_owned.view().hash());
    REQUIRE(modified.equals(modified_owned.view()));
    REQUIRE(std::is_eq(modified.compare(modified_owned.view())));
    REQUIRE(modified.to_string() == modified_owned.to_string());
}

TEST_CASE("TSDProxy non-atomic owning copy preserves nested typed holes")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int = registry.ts(int_meta);
    const auto *source_schema = registry.tsd(int_meta, ts_int);
    const auto *bundle_schema = registry.tsb("TSDProxySparseBundle", {{"present", ts_int}, {"hole", ts_int}});
    const auto *proxy_schema = registry.tsd(int_meta, bundle_schema);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(source_schema);
    const auto bundle_type = TSDataPlanFactory::instance().data_type_for(bundle_schema);

    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*proxy_schema, TSRoleTypeRef{bundle_type.as_role()})};
    Value key{9};
    {
        auto source_view = source.view();
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        auto child = mutation.at(key.view());
        Value source_value{90};
        auto child_mutation = child.begin_mutation(MIN_ST);
        REQUIRE(child_mutation.copy_value_from(source_value.view()));
    }
    {
        auto proxy_view = proxy.view();
        auto source_view = source.view();
        bind_tsd_proxy(proxy_view, source_view.as_dict(), &sparse_bundle_key_ops, nullptr, MIN_ST);
    }

    auto proxy_view = proxy.view();
    REQUIRE(proxy_view.all_valid());
    REQUIRE_FALSE(proxy_view.as_dict().at(key.view()).all_valid());
    auto live = proxy_view.as_dict().value();
    auto sparse = live.as_map().at(key.view()).as_bundle();
    REQUIRE(sparse.size() == 2);
    REQUIRE(sparse.at(0).checked_as<std::int32_t>() == 9);
    REQUIRE(sparse.at(1).bound());
    REQUIRE_FALSE(sparse.at(1).has_value());

    Value owned{live};
    auto owned_sparse = owned.view().as_map().at(key.view()).as_bundle();
    REQUIRE(owned_sparse.size() == 2);
    REQUIRE(owned_sparse.at(0).checked_as<std::int32_t>() == 9);
    REQUIRE(owned_sparse.at(1).bound());
    REQUIRE_FALSE(owned_sparse.at(1).has_value());
    REQUIRE(live.equals(owned.view()));
    REQUIRE(live.hash() == owned.view().hash());
}


TEST_CASE("TSDProxy all_valid checks live projected children and excludes removed slots")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *schema = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(schema);
    const auto child_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*schema, TSRoleTypeRef{child_type.as_role()})};
    REQUIRE_FALSE(proxy.view().all_valid());
    Value key{1};
    Value value{7};
    {
        auto root = source.view();
        auto mutation = root.as_dict().begin_mutation(MIN_ST);
        auto child = mutation.at(key.view());
        REQUIRE(child.begin_mutation(MIN_ST).copy_value_from(value.view()));
    }
    {
        auto root = proxy.view();
        auto original = source.view();
        bind_tsd_proxy(root, original.as_dict(), &invalid_child_ops, nullptr, MIN_ST);
    }
    REQUIRE(source.view().all_valid());
    REQUIRE(proxy.view().has_current_value());
    REQUIRE_FALSE(proxy.view().all_valid());
    {
        auto root = proxy.view();
        auto child = root.as_dict().at(key.view());
        REQUIRE(child.begin_mutation(MIN_ST).copy_value_from(value.view()));
    }
    REQUIRE(proxy.view().all_valid());
    const auto t2 = MIN_ST + TimeDelta{1};
    {
        auto root = proxy.view();
        auto child = root.as_dict().at(key.view());
        REQUIRE(child.begin_mutation(t2).invalidate());
    }
    REQUIRE_FALSE(proxy.view().all_valid());
    {
        auto proxy_data = proxy.view();
        auto held = proxy_data.as_dict().value();
        REQUIRE(held.as_map().contains(key.view()));
        REQUIRE_FALSE(held.as_map().at(key.view()).has_value());
        const auto before = type_system_lock_count();
        Value snapshot{held};
        for (int repeat = 0; repeat < 10; ++repeat) { Value repeated{held}; }
        REQUIRE(type_system_lock_count() == before);
        REQUIRE(snapshot.view().as_map().contains(key.view()));
        REQUIRE_FALSE(snapshot.view().as_map().at(key.view()).has_value());
    }
    {
        auto root = source.view();
        auto mutation = root.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
    }
    REQUIRE(proxy.view().all_valid());
    {
        auto root = source.view();
        auto mutation = root.as_dict().begin_mutation(t2 + TimeDelta{1});
        static_cast<void>(mutation.at(key.view()));
    }
    REQUIRE_FALSE(proxy.view().all_valid());
}

TEST_CASE("TSDProxy saved child references expire without forcing slot reclamation", "[runtime-contract][proxy]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSOutput source{tsd};
    TSOutput proxy{tsd_proxy_output_type_for(*tsd, element_type.as_role(),
        ValuePlanFactory::instance().type_for(integer))};
    Value key{std::int32_t{1}}, value{std::int32_t{7}};
    const auto t0 = MIN_ST;
    const auto removed_at = t0 + TimeDelta{1};
    const auto expired_at = removed_at + TimeDelta{1};
    auto source_view = source.view(t0);
    source_view.as_dict().begin_mutation(t0).set(key.view(), value.view());
    auto proxy_data = proxy.data_view();
    bind_tsd_proxy(proxy_data, source_view.data_view().as_dict(), &key_value_ops, nullptr, t0);
    auto proxy_view = proxy.view(t0);
    auto dict = proxy_view.as_dict();
    const auto slot = dict.find_slot(key.view());
    const auto address = dict.at_slot(slot).data_view().data();
    TimeSeriesReference saved{dict.at_slot(slot)};
    REQUIRE(saved.is_valid(t0));

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_data.data()));
    RecordingSlotObserver lifecycle;
    dict.key_set().data_view().as_set().subscribe_slot_observer(&lifecycle);
    auto removed_view = source.view(removed_at);
    REQUIRE(removed_view.as_dict().begin_mutation(removed_at).erase(key.view()));
    REQUIRE(saved.is_valid(removed_at));
    REQUIRE(storage.has_child(slot));
    REQUIRE(storage.owned_child_memory(slot) == address);
    REQUIRE(lifecycle.events == std::vector<std::string>{"remove:" + std::to_string(slot)});

    SECTION("same-cycle restoration preserves the saved child identity")
    {
        auto restored_view = source.view(removed_at);
        static_cast<void>(restored_view.as_dict().begin_mutation(removed_at).at(key.view()));
        REQUIRE(saved.is_valid(expired_at));
        REQUIRE(storage.owned_child_memory(slot) == address);
    }
    SECTION("later insertion never retargets the saved reference")
    {
        CHECK_FALSE(saved.is_valid(expired_at));
        REQUIRE(storage.has_child(slot));
        REQUIRE(storage.owned_child_memory(slot) == address);
        auto later = source.view(expired_at + TimeDelta{1});
        later.as_dict().begin_mutation(later.evaluation_time()).set(key.view(), value.view());
        REQUIRE_FALSE(saved.is_valid(later.evaluation_time()));
        auto current = proxy.view(later.evaluation_time());
        REQUIRE(current.as_dict().at(key.view()).valid());
    }
    dict.key_set().data_view().as_set().unsubscribe_slot_observer(&lifecycle);
}

TEST_CASE("TSDProxy retained map materializes graph-local keys into their owning layout", "[held-child-validity][proxy-key]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto element = ValuePlanFactory::instance().type_for(integer);
    const auto *key_schema = registry.list(integer);
    const auto owner = compact_list_type(element, *key_schema);
    // Keep this graph-local binding distinct from other tests' mutable lists.
    static const auto graph_ops = mutable_list_ops();
    const auto graph_key = intern_value_type(*key_schema, mutable_list_plan(element), graph_ops);
    REQUIRE(graph_key.plan() != owner.plan());
    register_value_owning_type(graph_key, owner);
    const auto *ts = registry.ts(integer);
    const auto *schema = registry.tsd(key_schema, ts);
    auto &factory = TSDataPlanFactory::instance();
    const auto child_type = factory.data_type_for(ts);
    TSOutput source{factory.keyed_output_type_for(schema, graph_key, child_type.as_role())};
    TSData proxy{tsd_proxy_data_type_for(*schema, child_type.as_role(), graph_key)};
    ListBuilder key_builder{element};
    key_builder.push_back(std::int32_t{7});
    key_builder.push_back(std::int32_t{9});
    Value key = key_builder.build();
    Value payload{std::int32_t{70}};
    auto source_view = source.view(MIN_ST);
    source_view.as_dict().begin_mutation(MIN_ST).set(key.view(), payload.view());
    auto proxy_view = proxy.view();
    auto source_data = source.data_view();
    bind_tsd_proxy(proxy_view, source_data.as_dict(), &invalid_child_ops, nullptr, MIN_ST);
    bool child_valid = false;
    SECTION("valid child") {
        auto child = proxy_view.as_dict().at(key.view());
        REQUIRE(child.begin_mutation(MIN_ST).copy_value_from(payload.view()));
        child_valid = true;
        TSOutput peer{factory.keyed_output_type_for(schema, graph_key, child_type.as_role())};
        auto peer_view = peer.view(MIN_ST);
        peer_view.as_dict().begin_mutation(MIN_ST).set(key.view(), payload.view());
        const auto peer_map = peer.data_view().current_delta_value().as_bundle().at("modified").as_map();
        REQUIRE(peer_map.binding() == source_data.current_delta_value().as_bundle().at("modified").binding());
        for (const auto *data : {&source_data, &proxy_view})
        {
            const auto delta = data->current_delta_value();
            const auto map = delta.as_bundle().at("modified").as_map();
            REQUIRE(map.size() == 1);
            const auto stored = *map.keys().begin();
            REQUIRE(stored.binding() == graph_key);
            const auto keys = map.key_set();
            for (const auto &indexed : {map.as_indexed_view(), keys.as_indexed_view()})
            {
                const auto indexed_key = indexed.at(0);
                REQUIRE(indexed_key.binding() == graph_key);
                CHECK(indexed_key.data() == stored.data());
                CHECK(indexed_key.equals(key.view()));
            }
            REQUIRE(map.contains(stored));
            CHECK(map.at(stored).equals(payload.view()));
            CHECK(keys.contains(stored));
            CHECK(map.equals(peer_map));
            CHECK(peer_map.equals(map));
            CHECK(map.compare(peer_map) == std::partial_ordering::equivalent);
            const Value owned_keys{keys};
            CHECK(owned_keys.as_set().contains(key.view()));
            CHECK(keys.equals(owned_keys.view()));
            CHECK(owned_keys.equals(keys));
            current_delta_checks::check(*data, MIN_ST);
        }

        ListBuilder second_builder{element};
        second_builder.push_back(std::int32_t{11});
        const auto second_key = second_builder.build();
        const Value second_payload{std::int32_t{110}};
        TSOutput reverse{schema};
        auto reverse_view = reverse.view(MIN_ST);
        reverse_view.as_dict().begin_mutation(MIN_ST).set(second_key.view(), second_payload.view());
        reverse_view.as_dict().begin_mutation(MIN_ST).set(key.view(), payload.view());
        peer_view.as_dict().begin_mutation(MIN_ST).set(second_key.view(), second_payload.view());
        const auto reversed = hgraph::detail::capture_current_delta(reverse.data_view(), MIN_ST);
        const auto ordered = peer.data_view().current_delta_value();
        CHECK(ordered.equals(reversed.view()));
        CHECK(reversed.equals(ordered));
        CHECK(ordered.hash() == reversed.hash());
        peer_view.as_dict().begin_mutation(MIN_ST + MIN_TD).set(key.view(), second_payload.view());
        CHECK_FALSE(ordered.equals(reversed.view()));
        CHECK_FALSE(reversed.equals(ordered));
    }
    SECTION("unset child") {
        REQUIRE_FALSE(proxy_view.as_dict().at(key.view()).has_current_value());
    }
    const auto observed = proxy_view.as_dict().value();
    REQUIRE((*observed.as_map().keys().begin()).binding() == graph_key);
    const auto before = type_system_lock_count();
    Value retained{observed};
    REQUIRE(type_system_lock_count() == before);
    const auto copied = retained.view().as_map();
    const auto copied_key = *copied.keys().begin();
    REQUIRE(copied_key.binding() == owner);
    REQUIRE(copied_key.as_list().size() == 2);
    CHECK(copied_key.as_list().at(0).checked_as<std::int32_t>() == 7);
    CHECK(copied_key.as_list().at(1).checked_as<std::int32_t>() == 9);
    REQUIRE(copied.contains(key.view()));
    CHECK(copied.at(key.view()).has_value() == child_valid);
    if (copied.at(key.view()).has_value()) { CHECK(copied.at(key.view()).checked_as<std::int32_t>() == 70); }
    CHECK(copied_key.equals(*observed.as_map().keys().begin()));
    CHECK(observed.hash() == retained.view().hash());
}

TEST_CASE("TSDProxy forwards key notifications without unrelated lookup wakeups", "[proxy][keyed]")
{
    using namespace hgraph;
    struct Counter : Notifiable {
        std::size_t calls{0};
        void notify(DateTime) override { ++calls; }
    };
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const TSDProxyValueOps idempotent_ops{
        +[](TSDProxy &proxy, std::size_t slot, const TSDataView &target,
            const TSDataView &, DateTime time, const void *) {
            auto mutation = target.begin_mutation(time);
            static_cast<void>(mutation.copy_value_from(proxy.source_dict().key_at_slot(slot)));
        }, nullptr};
    // Keep counters alive during exception unwinding as well as normal cleanup.
    std::vector<Counter> counters(128);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &idempotent_ops, nullptr, MIN_ST);
    TSData outer{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    auto outer_view = outer.view();
    bind_tsd_proxy(outer_view, proxy_view.as_dict(), &idempotent_ops, nullptr, MIN_ST);
    auto keys = outer_view.as_dict().key_set().base();
    for (std::size_t i = 0; i < counters.size(); ++i)
        keys.subscribe_key(Value{static_cast<Int>(i)}.view(), &counters[i]);
    {
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        static_cast<void>(mutation.at(Value{Int{7}}.view()));
        static_cast<void>(mutation.at(Value{Int{9}}.view()));
    }
    for (std::size_t i = 0; i < counters.size(); ++i)
        CHECK(counters[i].calls == ((i == 7 || i == 9) ? 1 : 0));
    {
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST + MIN_TD);
        CHECK(mutation.erase(Value{Int{7}}.view()));
    }
    CHECK(counters[7].calls == 2);
    CHECK(counters[9].calls == 1);
    for (std::size_t i = 0; i < counters.size(); ++i)
        keys.unsubscribe_key(Value{static_cast<Int>(i)}.view(), &counters[i]);
}

TEST_CASE("TSDProxy suspended source is invalidated when the retained source is destroyed")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});

    std::optional<TSData> source{std::in_place, source_type};
    TSData proxy{proxy_type};
    Value key{1};
    {
        auto source_view = source->view();
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        REQUIRE(mutation.at(key.view()).begin_mutation(MIN_ST).copy_value_from(key.view()));
    }
    auto proxy_view = proxy.view();
    {
        auto source_view = source->view();
        bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, MIN_ST);
    }
    RecordingSlotObserver slots;
    InvalidationObserver root;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&slots);
    proxy_view.subscribe(&root);

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.suspend_source();
    REQUIRE(storage.source_available());

    // The retained source dies while suspended: the proxy must not keep a
    // handle to the destroyed storage.
    source.reset();
    REQUIRE_FALSE(storage.source_available());
    REQUIRE(root.invalidations == 1);
    REQUIRE(slots.clears == 1);
    REQUIRE(proxy_view.as_dict().size() == 0);
    REQUIRE_FALSE(proxy_view.as_dict().slot_published(0));

    // And it can be rebound to a new source afterwards.
    TSData replacement{source_type};
    const auto t2 = MIN_ST + TimeDelta{1};
    {
        auto view = replacement.view();
        auto mutation = view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.at(key.view()).begin_mutation(t2).copy_value_from(key.view()));
    }
    auto replacement_view = replacement.view();
    bind_tsd_proxy(proxy_view, replacement_view.as_dict(), &key_value_ops, nullptr, t2);
    REQUIRE(proxy_view.as_dict().contains(key.view()));
}

TEST_CASE("TSDProxy resume reconciles slots removed, replaced and added while suspended")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k1{1}, k2{2}, k3{3}, k4{4}, k5{5};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    {
        auto view = source.view();
        auto mutation = view.as_dict().begin_mutation(t1);
        for (const auto *k : {&k1, &k2, &k3})
            REQUIRE(mutation.at(k->view()).begin_mutation(t1).copy_value_from(k->view()));
    }
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    RecordingSlotObserver slots;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&slots);
    const auto slot1 = source_view.as_dict().find_slot(k1.view());
    const auto slot2 = source_view.as_dict().find_slot(k2.view());
    const auto slot3 = source_view.as_dict().find_slot(k3.view());

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.suspend_source();

    // k1 and k2 leave and are physically erased; k4 and k5 take slots.
    {
        auto m = source_view.as_dict().begin_mutation(at(1));
        REQUIRE(m.erase(k1.view()));
        REQUIRE(m.erase(k2.view()));
    }
    {
        auto m = source_view.as_dict().begin_mutation(at(2));
        for (const auto *k : {&k4, &k5})
            REQUIRE(m.at(k->view()).begin_mutation(at(2)).copy_value_from(k->view()));
    }
    // k3 is only logically removed (pending erase) at resume.
    {
        auto m = source_view.as_dict().begin_mutation(at(3));
        REQUIRE(m.erase(k3.view()));
    }
    REQUIRE(slots.events.empty());

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, at(3));

    const auto has_event = [&](const std::string &e) {
        return std::ranges::find(slots.events, e) != slots.events.end();
    };
    REQUIRE(has_event("remove:" + std::to_string(slot1)));
    REQUIRE(has_event("erase:" + std::to_string(slot1)));
    REQUIRE(has_event("remove:" + std::to_string(slot2)));
    REQUIRE(has_event("erase:" + std::to_string(slot2)));
    REQUIRE(has_event("remove:" + std::to_string(slot3)));
    REQUIRE_FALSE(has_event("erase:" + std::to_string(slot3)));
    REQUIRE(has_event("insert:" + std::to_string(source_view.as_dict().find_slot(k4.view()))));
    REQUIRE(has_event("insert:" + std::to_string(source_view.as_dict().find_slot(k5.view()))));

    auto dict = proxy_view.as_dict();
    REQUIRE_FALSE(dict.contains(k1.view()));
    REQUIRE_FALSE(dict.contains(k2.view()));
    REQUIRE_FALSE(dict.contains(k3.view()));
    REQUIRE(dict.at(k4.view()).value().checked_as<std::int32_t>() == 4);
    REQUIRE(dict.at(k5.view()).value().checked_as<std::int32_t>() == 5);
    REQUIRE(dict.size() == 2);
}

TEST_CASE("TSDProxy resume retires a slot reused by the same key while suspended")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k1{1}, k2{2};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    {
        auto view = source.view();
        auto mutation = view.as_dict().begin_mutation(t1);
        for (const auto *k : {&k1, &k2})
            REQUIRE(mutation.at(k->view()).begin_mutation(t1).copy_value_from(k->view()));
    }
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    RecordingSlotObserver slots;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&slots);
    const auto slot1 = source_view.as_dict().find_slot(k1.view());

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.suspend_source();
    {
        auto m = source_view.as_dict().begin_mutation(at(1));
        REQUIRE(m.erase(k1.view()));
    }
    {
        // Rolls the pending erase out.
        auto m = source_view.as_dict().begin_mutation(at(2));
        m.set(k2.view(), k2.view());
    }
    {
        auto m = source_view.as_dict().begin_mutation(at(3));
        REQUIRE(m.at(k1.view()).begin_mutation(at(3)).copy_value_from(k1.view()));
    }
    // The same key now occupies the same slot, but it is a new payload.
    REQUIRE(source_view.as_dict().find_slot(k1.view()) == slot1);

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, at(3));
    const std::vector<std::string> expected{
        "remove:" + std::to_string(slot1), "erase:" + std::to_string(slot1),
        "insert:" + std::to_string(slot1)};
    REQUIRE(slots.events == expected);
    REQUIRE(proxy_view.as_dict().at(k1.view()).value().checked_as<std::int32_t>() == 1);
    REQUIRE(proxy_view.as_dict().size() == 2);
}

TEST_CASE("TSDProxy resume retires every slot after a clear and refill with the same keys")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k1{1}, k2{2};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    {
        auto view = source.view();
        auto mutation = view.as_dict().begin_mutation(t1);
        for (const auto *k : {&k1, &k2})
            REQUIRE(mutation.at(k->view()).begin_mutation(t1).copy_value_from(k->view()));
    }
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    RecordingSlotObserver slots;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&slots);
    const auto slot1 = source_view.as_dict().find_slot(k1.view());
    const auto slot2 = source_view.as_dict().find_slot(k2.view());

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.suspend_source();
    { auto m = source_view.as_dict().begin_mutation(at(1)); m.clear(); }
    {
        auto m = source_view.as_dict().begin_mutation(at(2));
        for (const auto *k : {&k2, &k1})
            REQUIRE(m.at(k->view()).begin_mutation(at(2)).copy_value_from(k->view()));
    }
    // Same keys in the same slots: only the payload generation differs.
    if (source_view.as_dict().find_slot(k1.view()) != slot1 || source_view.as_dict().find_slot(k2.view()) != slot2)
        WARN("slot assignment changed; the same-slot case is not exercised");
    REQUIRE(source_view.as_dict().find_slot(k1.view()) == slot1);
    REQUIRE(source_view.as_dict().find_slot(k2.view()) == slot2);

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, at(2));
    const auto count = [&](const char *prefix) {
        return std::ranges::count_if(slots.events, [&](const std::string &e) { return e.starts_with(prefix); });
    };
    REQUIRE(count("remove:") == 2);
    REQUIRE(count("erase:") == 2);
    REQUIRE(count("insert:") == 2);
    REQUIRE(proxy_view.as_dict().size() == 2);
    REQUIRE(proxy_view.as_dict().at(k2.view()).value().checked_as<std::int32_t>() == 2);
}

namespace
{
    // Reads the retiring slot back through the proxy during each callback.
    struct RetiringSlotReader final : hgraph::SlotObserver
    {
        explicit RetiringSlotReader(hgraph::TSDDataView dict_) : dict(std::move(dict_)) {}
        struct Seen { std::int32_t key{0}; bool occupied{false}; bool live{true}; bool removed{false}; };
        void read(std::map<std::size_t, Seen> &into, std::size_t slot)
        {
            Seen seen;
            seen.occupied = dict.slot_occupied(slot);
            seen.live = dict.slot_live(slot);
            seen.removed = dict.slot_removed(slot);
            if (seen.occupied) { seen.key = dict.key_at_slot(slot).checked_as<std::int32_t>(); }
            into[slot] = seen;
        }
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override {}
        void on_remove(std::size_t slot) override { read(removes, slot); }
        void on_erase(std::size_t slot) override { read(erases, slot); }
        void on_clear() override {}
        hgraph::TSDDataView dict;
        std::map<std::size_t, Seen> removes;
        std::map<std::size_t, Seen> erases;
    };
}

namespace
{
    // Reads the set and map surfaces from inside each retiring callback.
    struct RetiringSurfaceReader final : hgraph::SlotObserver
    {
        explicit RetiringSurfaceReader(hgraph::TSDDataView dict_) : dict(std::move(dict_)) {}
        struct Seen
        {
            std::vector<std::int32_t> removed_keys;
            std::vector<std::int32_t> added_keys;
            std::vector<std::int32_t> live_keys;
            std::size_t live_size{0};
            std::size_t removed_slot{hgraph::TS_DATA_NO_CHILD_ID};
            bool live_contains{true};
            std::vector<std::size_t> modified_slots;
            // Direct modified queries: the retiring slot itself and a probe
            // slot that is not retiring (hgraph#2111).
            bool retiring_modified{true};
            bool probe_modified{false};
            // The retained child read through the removed items and by slot
            // (hgraph#2067 review): reading must neither rebuild it from a
            // later occupant nor announce an insert.
            std::vector<std::int32_t> removed_child_values;
            std::optional<std::int32_t> slot_child_value;
            std::size_t inserts_while_reading{0};
        };
        static std::vector<std::int32_t> collect(const hgraph::Range<hgraph::ValueView> &range)
        {
            std::vector<std::int32_t> keys;
            for (const auto key : range) { keys.push_back(key.checked_as<std::int32_t>()); }
            return keys;
        }
        void read(std::map<std::size_t, Seen> &into, std::size_t slot, const hgraph::ValueView &retiring_key,
                  const hgraph::ValueView &replacement_key)
        {
            auto set = dict.key_set();
            Seen seen;
            seen.removed_keys = collect(set.removed());
            seen.added_keys = collect(set.added());
            seen.live_keys = collect(set.values());
            seen.live_size = set.size();
            seen.removed_slot = set.find_stored_slot(retiring_key);
            seen.live_contains = set.contains(retiring_key) || set.contains(replacement_key) ||
                                 set.find_slot(retiring_key) == slot || set.find_slot(replacement_key) == slot;
            // Map surfaces agree with the set surfaces.
            REQUIRE(collect(dict.removed_keys()) == seen.removed_keys);
            REQUIRE(collect(dict.keys()) == seen.live_keys);
            for (auto next = dict.next_modified_slot(); next != hgraph::TS_DATA_NO_CHILD_ID;
                 next = dict.next_modified_slot(next))
                seen.modified_slots.push_back(next);
            seen.retiring_modified = dict.slot_modified(slot);
            if (probe != hgraph::TS_DATA_NO_CHILD_ID) { seen.probe_modified = dict.slot_modified(probe); }
            const auto inserts_before = inserts;
            reading = true;
            for (const auto [key, child] : dict.removed_items())
            {
                if (key.equals(retiring_key) && child.has_current_value())
                    seen.removed_child_values.push_back(child.value().checked_as<std::int32_t>());
            }
            if (const auto child = dict.at_slot(slot); child.has_current_value())
                seen.slot_child_value = child.value().checked_as<std::int32_t>();
            reading = false;
            seen.inserts_while_reading = inserts - inserts_before;
            into[slot] = std::move(seen);
        }
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override { inserts += reading ? 1 : 0; }
        void on_remove(std::size_t slot) override { current(removes, slot); }
        void on_erase(std::size_t slot) override { current(erases, slot); }
        void on_clear() override {}
        void current(std::map<std::size_t, Seen> &into, std::size_t slot)
        {
            if (!retiring.contains(slot)) { return; }
            read(into, slot, retiring.at(slot).view(), replacement.at(slot).view());
        }
        hgraph::TSDDataView dict;
        std::size_t probe{hgraph::TS_DATA_NO_CHILD_ID};
        bool reading{false};
        std::size_t inserts{0};
        std::map<std::size_t, hgraph::Value> retiring;
        std::map<std::size_t, hgraph::Value> replacement;
        std::map<std::size_t, Seen> removes;
        std::map<std::size_t, Seen> erases;
    };
}

TEST_CASE("TSDProxy resume keeps the retiring key through set lookup and iteration")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k1{1}, k2{2}, k3{3}, k4{4};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    {
        auto view = source.view();
        auto mutation = view.as_dict().begin_mutation(t1);
        for (const auto *k : {&k1, &k2, &k3})
            REQUIRE(mutation.at(k->view()).begin_mutation(t1).copy_value_from(k->view()));
    }
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    RetiringSurfaceReader reader{proxy_view.as_dict()};
    proxy_view.as_dict().key_set().subscribe_slot_observer(&reader);
    const auto slot1 = source_view.as_dict().find_slot(k1.view());
    const auto slot2 = source_view.as_dict().find_slot(k2.view());
    const auto slot3 = source_view.as_dict().find_slot(k3.view());
    reader.probe = slot3;

    // Every child ticks, so their slots are marked updated in the proxy; k3
    // stays live and is the non-retiring modified slot.
    {
        auto m = source_view.as_dict().begin_mutation(at(1));
        for (const auto *k : {&k1, &k2, &k3})
            REQUIRE(m.at(k->view()).begin_mutation(at(1)).copy_value_from(Value{std::int32_t{10}}.view()));
    }

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.suspend_source();
    {
        auto m = source_view.as_dict().begin_mutation(at(2));
        REQUIRE(m.erase(k1.view()));
        REQUIRE(m.erase(k2.view()));
    }
    {
        auto m = source_view.as_dict().begin_mutation(at(3));
        REQUIRE(m.at(k4.view()).begin_mutation(at(3)).copy_value_from(k4.view()));
    }
    // One freed slot is reused by k4, the other is empty.
    const auto slot4 = source_view.as_dict().find_slot(k4.view());
    REQUIRE((slot4 == slot1 || slot4 == slot2));
    reader.retiring.emplace(slot1, k1);
    reader.retiring.emplace(slot2, k2);
    reader.replacement.emplace(slot1, slot4 == slot1 ? k4 : Value{99});
    reader.replacement.emplace(slot2, slot4 == slot2 ? k4 : Value{99});

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, at(3));

    for (const auto &[slot, key] : {std::pair{slot1, 1}, std::pair{slot2, 2}})
    {
        INFO("slot " << slot << " key " << key);
        REQUIRE(reader.removes.contains(slot));
        REQUIRE(reader.erases.contains(slot));
        for (const auto *seen : {&reader.removes[slot], &reader.erases[slot]})
        {
            // A removed slot is never reported as modified, whether it was
            // updated before suspension or its source occupant is new: the
            // traversal and the direct query agree (hgraph#2111).
            CHECK(std::ranges::count(seen->modified_slots, slot) == 0);
            CHECK_FALSE(seen->retiring_modified);
            // A live, updated slot that is not retiring stays modified.
            CHECK(seen->probe_modified);
            CHECK(std::ranges::count(seen->modified_slots, slot3) == 1);
            // The retired child keeps its own value, built from its own key,
            // and reading it changes no lifecycle state.
            CHECK(seen->removed_child_values == std::vector<std::int32_t>{key});
            CHECK(seen->slot_child_value == std::optional<std::int32_t>{key});
            CHECK(seen->inserts_while_reading == 0);
            // The retiring key is in the removed surface exactly once, found
            // by stored lookup at its slot, and is not live; the slot's later
            // occupant is not visible yet.
            CHECK(std::ranges::count(seen->removed_keys, key) == 1);
            CHECK(seen->removed_slot == slot);
            CHECK_FALSE(seen->live_contains);
            CHECK(std::ranges::count(seen->live_keys, key) == 0);
            // Other slots show the source as it is; only the retiring slot
            // hides its new occupant until it is re-inserted.
            if (slot4 == slot)
            {
                CHECK(std::ranges::count(seen->live_keys, 4) == 0);
                CHECK(std::ranges::count(seen->added_keys, 4) == 0);
            }
        }
    }
    // After resume the proxy shows the source again.
    REQUIRE(proxy_view.as_dict().key_set().contains(k4.view()));
    REQUIRE_FALSE(proxy_view.as_dict().key_set().contains(k1.view()));
}

TEST_CASE("TSDProxy resume callbacks read the retiring key and removed state")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k1{1}, k2{2}, k3{3}, k4{4};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    {
        auto view = source.view();
        auto mutation = view.as_dict().begin_mutation(t1);
        for (const auto *k : {&k1, &k2, &k3})
            REQUIRE(mutation.at(k->view()).begin_mutation(t1).copy_value_from(k->view()));
    }
    auto proxy_view = proxy.view();
    auto source_view = source.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    RetiringSlotReader reader{proxy_view.as_dict()};
    proxy_view.as_dict().key_set().subscribe_slot_observer(&reader);
    const auto slot1 = source_view.as_dict().find_slot(k1.view());
    const auto slot2 = source_view.as_dict().find_slot(k2.view());

    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    storage.suspend_source();
    {
        auto m = source_view.as_dict().begin_mutation(at(1));
        REQUIRE(m.erase(k1.view()));
        REQUIRE(m.erase(k2.view()));
    }
    {
        // One freed slot is taken by another key; the other stays empty.
        auto m = source_view.as_dict().begin_mutation(at(2));
        REQUIRE(m.at(k4.view()).begin_mutation(at(2)).copy_value_from(k4.view()));
    }
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, at(2));

    for (const auto &[slot, key] : {std::pair{slot1, 1}, std::pair{slot2, 2}})
    {
        INFO("slot " << slot);
        REQUIRE(reader.removes.contains(slot));
        REQUIRE(reader.erases.contains(slot));
        for (const auto *seen : {&reader.removes[slot], &reader.erases[slot]})
        {
            CHECK(seen->occupied);
            CHECK(seen->key == key);
            CHECK(seen->removed);
            CHECK_FALSE(seen->live);
        }
    }
    // Outside the callbacks the slots show the source's actual state again.
    const auto slot4 = source_view.as_dict().find_slot(k4.view());
    REQUIRE(proxy_view.as_dict().key_at_slot(slot4).checked_as<std::int32_t>() == 4);
    REQUIRE(proxy_view.as_dict().slot_live(slot4));
}

TEST_CASE("TSDProxy stored-slot lookup compares keys by the declared key schema", "[proxy][proxy-key]")
{
    // hgraph#2067: live and stored lookups accept any binding of the key
    // schema; a removed key stays reachable by stored lookup.
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto element = ValuePlanFactory::instance().type_for(integer);
    const auto *key_schema = registry.list(integer);
    const auto owner = compact_list_type(element, *key_schema);
    // A graph-local binding of the key schema, distinct from other tests'.
    static const auto graph_ops = mutable_list_ops();
    const auto graph_key = intern_value_type(*key_schema, mutable_list_plan(element), graph_ops);
    register_value_owning_type(graph_key, owner);
    const auto *ts = registry.ts(integer);
    const auto *schema = registry.tsd(key_schema, ts);
    auto &factory = TSDataPlanFactory::instance();
    const auto child_type = factory.data_type_for(ts);
    TSOutput source{factory.keyed_output_type_for(schema, graph_key, child_type.as_role())};
    TSData proxy{tsd_proxy_data_type_for(*schema, child_type.as_role(), graph_key)};

    const auto list_key = [&](std::initializer_list<std::int32_t> items) {
        ListBuilder builder{element};
        for (const auto item : items) { builder.push_back(item); }
        return builder.build();
    };
    Value kept = list_key({1});
    Value removed = list_key({7, 9});
    Value payload{std::int32_t{70}};
    // The lookups below use a binding other than the proxy's key binding.
    REQUIRE(removed.view().binding() != graph_key);
    REQUIRE(removed.view().schema() == graph_key.schema());

    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto view = source.view(t1);
        auto mutation = view.as_dict().begin_mutation(t1);
        mutation.set(kept.view(), payload.view());
        mutation.set(removed.view(), payload.view());
    }
    auto proxy_view = proxy.view();
    auto source_data = source.data_view();
    bind_tsd_proxy(proxy_view, source_data.as_dict(), &invalid_child_ops, nullptr, t1);

    auto keys = proxy_view.as_dict().key_set();
    const auto removed_slot = keys.find_slot(removed.view());
    REQUIRE(removed_slot != TS_DATA_NO_CHILD_ID);
    CHECK(keys.find_stored_slot(removed.view()) == removed_slot);
    CHECK(keys.find_stored_slot(kept.view()) == keys.find_slot(kept.view()));

    {
        auto view = source.view(t2);
        auto mutation = view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.erase(removed.view()));
    }
    keys = proxy_view.as_dict().key_set();
    CHECK(keys.find_slot(removed.view()) == TS_DATA_NO_CHILD_ID);
    CHECK_FALSE(keys.contains(removed.view()));
    CHECK(keys.find_stored_slot(removed.view()) == removed_slot);
    CHECK(keys.slot_removed(removed_slot));
    std::size_t removed_seen = 0;
    for (const auto key : keys.removed())
    {
        if (key.equals(removed.view())) { ++removed_seen; }
    }
    CHECK(removed_seen == 1);

    // A key of another schema matches nothing.
    Value scalar{std::int32_t{7}};
    CHECK(keys.find_slot(scalar.view()) == TS_DATA_NO_CHILD_ID);
    CHECK(keys.find_stored_slot(scalar.view()) == TS_DATA_NO_CHILD_ID);
}

TEST_CASE("TSDProxy failed bind keeps the retained source registered for invalidation")
{
    // hgraph#2068: a bind whose builder throws keeps the source handle for the
    // retry, so it must also keep the registration that ends that handle.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    std::optional<TSData> source{std::in_place, source_type};
    TSData replacement{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    for (auto *target : {&*source, &replacement})
    {
        auto view = target->view();
        auto mutation = view.as_dict().begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(Value{11}.view()));
    }

    FailingValueBuilderContext builds{.failures_remaining = 1};
    auto proxy_view = proxy.view();
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    InvalidationObserver root;
    proxy_view.subscribe(&root);
    const auto source_observers = source->view().observer_count();
    {
        auto source_view = source->view();
        REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops,
                                         &builds, t1), std::runtime_error);
    }
    REQUIRE(builds.calls == 1);
    REQUIRE(storage.source_available());
    REQUIRE(source->view().observer_count() == source_observers + 1);

    // Destroying the source reaches the proxy and ends the retained handle.
    source.reset();
    REQUIRE_FALSE(storage.source_available());
    REQUIRE(root.invalidations == 1);
    auto invalidated = proxy.view();
    REQUIRE(invalidated.as_dict().size() == 0);

    proxy_view = proxy.view();
    auto replacement_view = replacement.view();
    bind_tsd_proxy(proxy_view, replacement_view.as_dict(), &failing_value_ops, &builds, t2);
    REQUIRE(builds.calls == 2);
    REQUIRE(storage.source_available());
    REQUIRE(replacement.view().observer_count() == 1);
    REQUIRE(proxy_view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 11);
    storage.stop();
    REQUIRE(replacement.view().observer_count() == 0);
}

TEST_CASE("TSDProxy source invalidation resets both tracking records before rebind")
{
    // hgraph#2068: after invalidation the proxy holds nothing of the old
    // source, including its modification and key-set times.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    std::optional<TSData> source{std::in_place, source_type};
    TSData untouched{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto view = source->view();
        auto mutation = view.as_dict().begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(key.view()));
    }
    auto proxy_view = proxy.view();
    {
        auto source_view = source->view();
        bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    }
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    REQUIRE(storage.tracking().last_modified_time == t1);
    REQUIRE(storage.key_set_tracking().last_modified_time == t1);
    InvalidationObserver key_set_observer;
    proxy_view.as_dict().key_set().subscribe(&key_set_observer);

    source.reset();
    REQUIRE(key_set_observer.invalidations == 1);
    REQUIRE(key_set_observer.source == &storage.key_set_tracking());
    for (const auto *tracking : {&storage.tracking(), &storage.key_set_tracking()})
    {
        CHECK(tracking->last_modified_time == MIN_DT);
        CHECK(tracking->last_empty_delta_time == MIN_DT);
        CHECK(tracking->observers.empty());
    }

    // Rebinding over a source that has never ticked shows no value, neither
    // for the dictionary nor for its key set.
    auto untouched_view = untouched.view();
    bind_tsd_proxy(proxy_view, untouched_view.as_dict(), &key_value_ops, nullptr, t2);
    REQUIRE(storage.source_available());
    auto rebound = proxy.view();
    CHECK_FALSE(rebound.has_current_value());
    CHECK_FALSE(rebound.as_dict().key_set().base().has_current_value());
    CHECK(storage.tracking().last_modified_time == MIN_DT);
    CHECK(storage.key_set_tracking().last_modified_time == MIN_DT);
    storage.stop();
}

namespace
{
    // Reads the removed child in every remove callback, as a downstream
    // observer of the proxy's key set may.
    struct RemovedChildInspector final : hgraph::SlotObserver
    {
        explicit RemovedChildInspector(hgraph::TSDDataView dict_) : dict(std::move(dict_)) {}
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t slot) override { events.push_back("insert:" + std::to_string(slot)); }
        void on_remove(std::size_t slot) override
        {
            events.push_back("remove:" + std::to_string(slot));
            static_cast<void>(dict.at_slot(slot));
        }
        void on_erase(std::size_t slot) override { events.push_back("erase:" + std::to_string(slot)); }
        void on_clear() override { events.emplace_back("clear"); }
        hgraph::TSDDataView dict;
        std::vector<std::string> events;
    };
}

TEST_CASE("TSDProxy failed initial bind forwards no slot events for keys it did not reach")
{
    // hgraph#2068 review: a bind whose first build throws leaves the proxy
    // suspended; removing a key it never built is not forwarded, and the
    // retrying bind reconciles the source.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    std::optional<TSData> source{std::in_place, source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k1{1}, k2{2}, k3{3};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    auto source_view = source->view();
    {
        auto mutation = source_view.as_dict().begin_mutation(t1);
        for (const auto *k : {&k1, &k2, &k3})
            REQUIRE(mutation.at(k->view()).begin_mutation(t1).copy_value_from(k->view()));
    }
    const auto slot1 = source_view.as_dict().find_slot(k1.view());
    const auto slot3 = source_view.as_dict().find_slot(k3.view());
    // The initial sync visits slots in order, so the first build fails before
    // k3's slot is reached.
    REQUIRE(slot1 < slot3);

    FailingValueBuilderContext builds{.failures_remaining = 1};
    auto proxy_view = proxy.view();
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    RemovedChildInspector inspector{proxy_view.as_dict()};
    proxy_view.as_dict().key_set().subscribe_slot_observer(&inspector);
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops, &builds, t1),
                      std::runtime_error);
    REQUIRE(builds.calls == 1);
    REQUIRE_FALSE(storage.has_child(slot3));

    // Removing the unvisited key and ticking a built one reach no observer
    // and run no builder.
    {
        auto mutation = source_view.as_dict().begin_mutation(at(1));
        REQUIRE(mutation.erase(k3.view()));
        REQUIRE(mutation.at(k2.view()).begin_mutation(at(1)).copy_value_from(Value{20}.view()));
    }
    CHECK(inspector.events.empty());
    CHECK(builds.calls == 1);

    // The retry reconciles: the live keys are built and announced once each.
    REQUIRE_NOTHROW(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_ops, &builds, at(1)));
    auto dict = proxy_view.as_dict();
    CHECK(dict.size() == 2);
    CHECK_FALSE(dict.contains(k3.view()));
    CHECK(dict.at(k1.view()).value().checked_as<std::int32_t>() == 1);
    CHECK(dict.at(k2.view()).value().checked_as<std::int32_t>() == 20);
    CHECK(std::ranges::count_if(inspector.events, [](const auto &e) { return e.starts_with("insert:"); }) == 2);
    CHECK(std::ranges::count_if(inspector.events, [](const auto &e) { return e.starts_with("remove:"); }) == 0);

    // After the completed bind, slot events flow again.
    {
        auto mutation = source_view.as_dict().begin_mutation(at(2));
        REQUIRE(mutation.erase(k1.view()));
    }
    CHECK(std::ranges::count(inspector.events, "remove:" + std::to_string(slot1)) == 1);
    proxy_view.as_dict().key_set().unsubscribe_slot_observer(&inspector);
    storage.stop();
}

namespace
{
    // Materialises the source key, throwing on the ``fail_at``-th call.
    struct KeyBuilderFailingAt
    {
        mutable std::size_t calls{0};
        std::size_t fail_at{0};
    };

    void key_builder_failing_at(hgraph::TSDProxy &proxy, std::size_t slot, const hgraph::TSDataView &target,
                                const hgraph::TSDataView &source, hgraph::DateTime modified_time,
                                const void *context)
    {
        const auto *state = static_cast<const KeyBuilderFailingAt *>(context);
        if (++state->calls == state->fail_at) { throw std::runtime_error("injected TSDProxy builder failure"); }
        key_value_builder(proxy, slot, target, source, modified_time, nullptr);
    }
    const hgraph::TSDProxyValueOps key_failing_at_ops{&key_builder_failing_at, nullptr};
}

TEST_CASE("TSDProxy retry after a failed initial bind retires a built slot erased and reused meanwhile")
{
    // hgraph#2068 review round 2: the first sync announced k1's slot before a
    // later build threw. k1 is erased and k3 takes its slot before the
    // retry, which must retire k1's child and announce k3 as new.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k1{1}, k2{2}, k3{3};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    auto source_view = source.view();
    {
        auto mutation = source_view.as_dict().begin_mutation(t1);
        for (const auto *k : {&k1, &k2})
            REQUIRE(mutation.at(k->view()).begin_mutation(t1).copy_value_from(k->view()));
    }
    const auto slot1 = source_view.as_dict().find_slot(k1.view());
    const auto slot2 = source_view.as_dict().find_slot(k2.view());
    REQUIRE(slot1 < slot2);

    KeyBuilderFailingAt builds{.fail_at = 2};
    auto proxy_view = proxy.view();
    RecordingSlotObserver slots;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&slots);
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_failing_at_ops, &builds, t1),
                      std::runtime_error);
    REQUIRE(slots.events == std::vector<std::string>{"insert:" + std::to_string(slot1)});

    { auto m = source_view.as_dict().begin_mutation(at(1)); REQUIRE(m.erase(k1.view())); }
    // Rolls the pending erase out.
    { auto m = source_view.as_dict().begin_mutation(at(2)); m.set(k2.view(), k2.view()); }
    {
        auto m = source_view.as_dict().begin_mutation(at(3));
        REQUIRE(m.at(k3.view()).begin_mutation(at(3)).copy_value_from(k3.view()));
    }
    REQUIRE(source_view.as_dict().find_slot(k3.view()) == slot1);
    // Nothing reaches the observers before the retry.
    REQUIRE(slots.events.size() == 1);

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_failing_at_ops, &builds, at(3));
    const std::vector<std::string> expected{
        "insert:" + std::to_string(slot1), "remove:" + std::to_string(slot1), "erase:" + std::to_string(slot1),
        "insert:" + std::to_string(slot1), "insert:" + std::to_string(slot2)};
    CHECK(slots.events == expected);
    auto dict = proxy_view.as_dict();
    CHECK(dict.size() == 2);
    CHECK_FALSE(dict.contains(k1.view()));
    CHECK(dict.at(k3.view()).value().checked_as<std::int32_t>() == 3);
    CHECK(dict.at(k2.view()).value().checked_as<std::int32_t>() == 2);
    proxy_view.as_dict().key_set().unsubscribe_slot_observer(&slots);
}

TEST_CASE("TSDProxy retry after a failed resume restores the child observers")
{
    // hgraph#2068 review round 2: a resume whose sync throws stays
    // suspended, so the retry is again a resume and observes source children.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    auto source_view = source.view();
    {
        auto mutation = source_view.as_dict().begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(Value{10}.view()));
    }
    const auto source_child_observers = [&] { return source_view.as_dict().at(key.view()).observer_count(); };
    const auto unobserved = source_child_observers();

    FailingValueBuilderContext builds;
    auto proxy_view = proxy.view();
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_refresh_ops, &builds, t1,
                   TSDProxyChildRefresh::OnChildTick);
    REQUIRE(builds.calls == 1);
    REQUIRE(source_child_observers() == unobserved + 1);

    storage.suspend_source();
    REQUIRE(source_child_observers() == unobserved);
    Value added{2};
    {
        auto mutation = source_view.as_dict().begin_mutation(t2);
        REQUIRE(mutation.at(added.view()).begin_mutation(t2).copy_value_from(Value{20}.view()));
    }
    // The resume builds the key added while suspended, and that build throws.
    builds.failures_remaining = 1;
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_refresh_ops, &builds, t2,
                                     TSDProxyChildRefresh::OnChildTick),
                      std::runtime_error);
    REQUIRE(builds.calls == 2);

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &failing_value_refresh_ops, &builds, t2,
                   TSDProxyChildRefresh::OnChildTick);
    CHECK(source_child_observers() == unobserved + 1);
    CHECK(source_view.as_dict().at(added.view()).observer_count() == 1);
    CHECK(proxy_view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 10);
    CHECK(proxy_view.as_dict().at(added.view()).value().checked_as<std::int32_t>() == 20);
    storage.stop();
    CHECK(source_child_observers() == unobserved);
}

namespace
{
    // Records slot events and throws once on the insert of ``throw_on_insert``.
    struct ThrowingInsertObserver final : hgraph::SlotObserver
    {
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t slot) override
        {
            events.push_back("insert:" + std::to_string(slot));
            if (slot == throw_on_insert)
            {
                throw_on_insert = hgraph::TS_DATA_NO_CHILD_ID;
                throw std::runtime_error("injected slot observer failure");
            }
        }
        void on_remove(std::size_t slot) override { events.push_back("remove:" + std::to_string(slot)); }
        void on_erase(std::size_t slot) override { events.push_back("erase:" + std::to_string(slot)); }
        void on_clear() override { events.emplace_back("clear"); }
        std::size_t throw_on_insert{hgraph::TS_DATA_NO_CHILD_ID};
        std::vector<std::string> events;
    };
}

TEST_CASE("TSDProxy waits for a live insert still queued behind a reader", "[proxy]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{TSDataPlanFactory::instance().data_type_for(tsd)};
    std::optional<TSData> adapter;
    TSData proxy{proxy_data_type_for(*tsd, element.as_role())};
    auto source_view = source.view();
    auto dict = source_view.as_dict();
    auto view = proxy.view();
    Value key{1};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto mutation = dict.begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(key.view()));
    }

    struct First final : SlotObserver
    {
        const TSData *proxy{};
        SlotObserverList *nested{};
        DateTime seen{MIN_DT};
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t slot) override
        {
            if (auto *pass = std::exchange(nested, nullptr))
            {
                pass->notify_insert(slot);
                return;
            }
            auto data = proxy->view();
            seen = data.as_dict().at_slot(slot).last_modified_time();
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    } first;
    first.proxy = &proxy;
    SlotObserverList nested;
    RecordingSlotObserver other;
    const bool adapt_keys = GENERATE(false, true);
    CAPTURE(adapt_keys);
    SECTION("read directly") {}
    SECTION("read inside another insert traversal")
    {
        nested.add(&first);
        nested.add(&other);
        first.nested = &nested;
    }
    dict.key_set().subscribe_slot_observer(&first);
    auto detach = make_scope_exit([&] { dict.key_set().unsubscribe_slot_observer(&first); });
    if (adapt_keys)
    {
        adapter.emplace(tsd_key_adapter_data_type_for(*tsd, element.as_role(),
                                                       ValuePlanFactory::instance().type_for(integer)));
        bind_tsd_key_adapter(adapter->view(), dict);
    }
    auto input = (adapter ? *adapter : source).view();
    bind_tsd_proxy(view, input.as_dict(), &key_value_ops, nullptr, t1);
    RecordingSlotObserver slots;
    view.as_dict().key_set().subscribe_slot_observer(&slots);
    auto unsubscribe = make_scope_exit([&] { view.as_dict().key_set().unsubscribe_slot_observer(&slots); });
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        REQUIRE_NOTHROW(mutation.at(key.view()));
    }
    REQUIRE(first.seen == t1);
    REQUIRE(slots.events == std::vector<std::string>{"remove:0", "insert:0"});
    REQUIRE(view.as_dict().at(key.view()).last_modified_time() == t2);
}

TEST_CASE("TSDProxy recovers a retained live insert missed after an earlier observer throws", "[proxy]")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{TSDataPlanFactory::instance().data_type_for(tsd)};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    auto source_view = source.view();
    auto dict = source_view.as_dict();
    auto view = proxy.view();
    Value key{1}, replacement{12};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto mutation = dict.begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(key.view()));
    }
    ThrowingInsertObserver first;
    dict.key_set().subscribe_slot_observer(&first);
    auto detach = make_scope_exit([&] { dict.key_set().unsubscribe_slot_observer(&first); });
    FailingValueBuilderContext builds{};
    bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t1);
    RecordingSlotObserver slots;
    view.as_dict().key_set().subscribe_slot_observer(&slots);
    auto unsubscribe = make_scope_exit([&] { view.as_dict().key_set().unsubscribe_slot_observer(&slots); });
    const auto slot = dict.find_slot(key.view());
    first.throw_on_insert = slot;
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        REQUIRE_THROWS_AS(mutation.at(key.view()), std::runtime_error);
        REQUIRE(mutation.at(key.view()).begin_mutation(t2).copy_value_from(replacement.view()));
    }
    REQUIRE(slots.events == std::vector<std::string>{"remove:0"});
    SECTION("read in the same cycle") {}
    SECTION("the next child tick recovers the insert before a read")
    {
        const auto t3 = t2 + TimeDelta{1};
        REQUIRE(dict.at(key.view()).begin_mutation(t3).copy_value_from(replacement.view()));
        REQUIRE(slots.events.size() == 2);
    }
    REQUIRE(view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 12);
    REQUIRE(slots.events == std::vector<std::string>{"remove:0", "insert:0"});
    REQUIRE(builds.calls == 2);
}

TEST_CASE("TSDProxy restores the child observer when a read recovers a missed retained insert", "[proxy][keyed]")
{
    // hgraph#2181: removal drops the per-child subscription and the insert
    // callback restores it. A throwing earlier observer skips that callback;
    // the read that recovers the insert must restore it too, or a later child
    // write is heard only through the root wake a sibling may already have
    // consumed for the same logical time.
    using namespace hgraph;
    struct Counter : Notifiable
    {
        std::size_t calls{0};
        void notify(DateTime) override { ++calls; }
    };

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{TSDataPlanFactory::instance().data_type_for(tsd)};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    auto source_view = source.view();
    auto dict = source_view.as_dict();
    auto view = proxy.view();
    Value key{1}, sibling{2}, first_value{11}, replacement{12}, later{13}, sibling_value{21};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    {
        auto mutation = dict.begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(first_value.view()));
        REQUIRE(mutation.at(sibling.view()).begin_mutation(t1).copy_value_from(sibling_value.view()));
    }
    ThrowingInsertObserver first;
    dict.key_set().subscribe_slot_observer(&first);
    auto detach = make_scope_exit([&] { dict.key_set().unsubscribe_slot_observer(&first); });
    FailingValueBuilderContext builds{};
    bind_tsd_proxy(view, dict, &failing_value_refresh_ops, &builds, t1, TSDProxyChildRefresh::OnChildTick);
    const auto slot = dict.find_slot(key.view());
    Counter keyed;
    auto keys = view.as_dict().key_set().base();
    keys.subscribe_key(key.view(), &keyed);
    auto unsubscribe = make_scope_exit([&] { keys.unsubscribe_key(key.view(), &keyed); });

    first.throw_on_insert = slot;
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        REQUIRE_THROWS_AS(mutation.at(key.view()), std::runtime_error);
        REQUIRE(mutation.at(key.view()).begin_mutation(t2).copy_value_from(replacement.view()));
    }

    // The read recovers the insert the throwing observer skipped.
    REQUIRE(view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 12);

    // A sibling consumes the source's once-per-time root wake first; the
    // recovered child's own subscription must still reach its keyed observer.
    const auto before = keyed.calls;
    {
        auto mutation = dict.begin_mutation(t3);
        REQUIRE(mutation.at(sibling.view()).begin_mutation(t3).copy_value_from(sibling_value.view()));
        REQUIRE(mutation.at(key.view()).begin_mutation(t3).copy_value_from(later.view()));
    }
    // Exactly one wake: restored once, not once per recovery path.
    CHECK(keyed.calls == before + 1);
    REQUIRE(view.as_dict().at(key.view()).value().checked_as<std::int32_t>() == 13);
}

TEST_CASE("TSDProxy chained recovery does not subscribe a child after its proxy left the source", "[proxy][keyed]")
{
    // hgraph#2181: reading the upstream child during recovery can synchronously
    // deliver this proxy's insert to an observer that suspends, stops or
    // rebinds it. The recovery must then not subscribe the old source's child.
    using namespace hgraph;

    enum class Leave { Suspend, Stop, Rebind };
    struct Leaver final : SlotObserver
    {
        std::function<void()> action;
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override
        {
            if (auto leave = std::exchange(action, nullptr)) { leave(); }
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    };

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto proxy_type = proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()});
    TSData source{source_type}, other{source_type};
    TSData upstream{proxy_type}, downstream{proxy_type};
    auto source_view = source.view();
    auto dict = source_view.as_dict();
    auto upstream_view = upstream.view();
    auto downstream_view = downstream.view();
    Value key{1}, sibling{2}, first_value{11}, replacement{12}, sibling_value{21};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto mutation = dict.begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(first_value.view()));
        REQUIRE(mutation.at(sibling.view()).begin_mutation(t1).copy_value_from(sibling_value.view()));
    }
    auto other_view = other.view();
    {
        auto other_dict = other_view.as_dict();
        auto mutation = other_dict.begin_mutation(t1);
        REQUIRE(mutation.at(key.view()).begin_mutation(t1).copy_value_from(first_value.view()));
    }
    ThrowingInsertObserver first;
    dict.key_set().subscribe_slot_observer(&first);
    auto detach = make_scope_exit([&] { dict.key_set().unsubscribe_slot_observer(&first); });
    FailingValueBuilderContext up_builds{}, down_builds{};
    bind_tsd_proxy(upstream_view, dict, &failing_value_refresh_ops, &up_builds, t1, TSDProxyChildRefresh::OnChildTick);
    // Registered before the downstream proxy, so it runs before that proxy
    // hears the recovered insert and leaves the source first.
    Leaver leaver;
    upstream_view.as_dict().key_set().subscribe_slot_observer(&leaver);
    auto unsubscribe = make_scope_exit([&] { upstream_view.as_dict().key_set().unsubscribe_slot_observer(&leaver); });
    bind_tsd_proxy(downstream_view, upstream_view.as_dict(), &failing_value_refresh_ops, &down_builds, t1,
                   TSDProxyChildRefresh::OnChildTick);
    auto &down = *static_cast<TSDProxy *>(const_cast<void *>(downstream_view.data()));
    const auto slot = dict.find_slot(key.view());

    const auto leave = GENERATE(Leave::Suspend, Leave::Stop, Leave::Rebind);
    CAPTURE(static_cast<int>(leave));
    leaver.action = [&] {
        switch (leave)
        {
            case Leave::Suspend: down.suspend_source(); break;
            case Leave::Stop: down.stop(); break;
            case Leave::Rebind:
                bind_tsd_proxy(downstream_view, other_view.as_dict(), &failing_value_refresh_ops, &down_builds, t2,
                               TSDProxyChildRefresh::OnChildTick);
                break;
        }
    };

    first.throw_on_insert = slot;
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(key.view()));
        REQUIRE_THROWS_AS(mutation.at(key.view()), std::runtime_error);
        REQUIRE(mutation.at(key.view()).begin_mutation(t2).copy_value_from(replacement.view()));
    }
    // Recover the upstream insert through the downstream read.
    try { static_cast<void>(downstream_view.as_dict().at(key.view())); }
    catch (const std::exception &) {}
    REQUIRE(leaver.action == nullptr);

    // A left proxy holds no subscription on the old source's children: the
    // recovered child is observed no more than an untouched sibling.
    auto upstream_dict = upstream_view.as_dict();
    CHECK(upstream_dict.at(key.view()).observer_count() == upstream_dict.at(sibling.view()).observer_count());
}

TEST_CASE("TSS key adapter over a TSDProxy key set relays a committed replay past a throwing observer", "[proxy][key-adapter]")
{
    // hgraph#2182: the adapter relayed through ``notify_insert``, so the
    // replay flag was lost and a throwing earlier observer starved the later
    // ones of an insert the proxy had already committed.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto *tss = registry.tss(integer);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{TSDataPlanFactory::instance().data_type_for(tsd)};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    TSData adapter{tss_key_adapter_data_type_for(*tss, ValuePlanFactory::instance().type_for(integer))};
    Value first{1}, second{2}, live{3};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    auto source_view = source.view();
    auto dict = source_view.as_dict();
    const auto write = [&](DateTime time, const Value &key) {
        auto mutation = dict.begin_mutation(time);
        REQUIRE(mutation.at(key.view()).begin_mutation(time).copy_value_from(key.view()));
    };
    write(t1, first);

    FailingValueBuilderContext builds{};
    auto view = proxy.view();
    bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t1);
    bind_tss_key_adapter(adapter.view(), view.as_dict().key_set());
    auto adapter_view = adapter.view();
    auto adapted = adapter_view.as_set();
    ThrowingInsertObserver thrower;
    RecordingSlotObserver recorder;
    adapted.subscribe_slot_observer(&thrower);
    adapted.subscribe_slot_observer(&recorder);
    auto unsubscribe = make_scope_exit([&]() noexcept {
        adapted.unsubscribe_slot_observer(&thrower);
        adapted.unsubscribe_slot_observer(&recorder);
        static_cast<KeyAdaptingTSS *>(const_cast<void *>(adapter_view.data()))->stop();
    });

    // Capacity growth is not an insert; compare only the insert callbacks.
    const auto inserts = [](const std::vector<std::string> &events) {
        std::vector<std::string> only;
        std::ranges::copy_if(events, std::back_inserter(only), [](const auto &e) { return e.starts_with("insert:"); });
        return only;
    };

    // A key written while the proxy is suspended is replayed on resume.
    static_cast<TSDProxy *>(const_cast<void *>(view.data()))->suspend_source();
    write(t2, second);
    const auto replayed_slot = dict.find_slot(second.view());
    thrower.throw_on_insert = replayed_slot;
    const std::vector<std::string> replayed_once{"insert:" + std::to_string(replayed_slot)};

    // The resume commits the replay. The first observer's failure is the one
    // that propagates, after the recorder has had its turn.
    try
    {
        bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t2);
        FAIL("the committed replay must propagate the first observer failure");
    }
    catch (const std::runtime_error &error)
    {
        REQUIRE(std::string{error.what()}.find("injected slot observer failure") != std::string::npos);
    }
    CAPTURE(inserts(recorder.events), inserts(thrower.events));
    REQUIRE(inserts(thrower.events) == replayed_once);
    REQUIRE(inserts(recorder.events) == replayed_once);

    // The retry succeeds and does not announce the committed insert again.
    REQUIRE_NOTHROW(bind_tsd_proxy(view, dict, &failing_value_ops, &builds, t2));
    CAPTURE(inserts(recorder.events), inserts(thrower.events));
    REQUIRE(inserts(thrower.events) == replayed_once);
    REQUIRE(inserts(recorder.events) == replayed_once);
    REQUIRE(view.as_dict().at(second.view()).value().checked_as<std::int32_t>() == 2);

    // Ordinary live delivery is unchanged: a throw stops the traversal.
    const std::size_t live_slot = replayed_slot + 1;
    thrower.throw_on_insert = live_slot;
    {
        auto mutation = dict.begin_mutation(t3);
        REQUIRE_THROWS_AS(mutation.at(live.view()), std::runtime_error);
    }
    REQUIRE(dict.find_slot(live.view()) == live_slot);
    REQUIRE(inserts(thrower.events).back() == "insert:" + std::to_string(live_slot));
    REQUIRE(inserts(recorder.events) == std::vector<std::string>{"insert:" + std::to_string(replayed_slot)});
}

TEST_CASE("TSDProxy interrupted resume keeps the generation of a slot it already announced")
{
    // hgraph#2068 review round 3: the resume announces a new slot, then a
    // later step throws. That slot is erased and reused before the retry,
    // which must retire the announced child and announce the new occupant.
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *tsd = registry.tsd(integer, ts);
    const auto source_type = TSDataPlanFactory::instance().data_type_for(tsd);
    const auto element_type = TSDataPlanFactory::instance().data_type_for(ts);
    TSData source{source_type};
    TSData proxy{proxy_data_type_for(*tsd, TSRoleTypeRef{element_type.as_role()})};
    Value k0{10}, ka{11}, kb{12}, kc{13};
    const auto t1 = MIN_ST;
    const auto at = [&](int n) { return t1 + TimeDelta{n}; };
    auto source_view = source.view();
    {
        auto mutation = source_view.as_dict().begin_mutation(t1);
        REQUIRE(mutation.at(k0.view()).begin_mutation(t1).copy_value_from(k0.view()));
    }
    auto proxy_view = proxy.view();
    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, t1);
    ThrowingInsertObserver slots;
    proxy_view.as_dict().key_set().subscribe_slot_observer(&slots);
    auto &storage = *static_cast<TSDProxy *>(const_cast<void *>(proxy_view.data()));

    storage.suspend_source();
    {
        auto mutation = source_view.as_dict().begin_mutation(at(1));
        for (const auto *k : {&ka, &kb})
            REQUIRE(mutation.at(k->view()).begin_mutation(at(1)).copy_value_from(k->view()));
    }
    const auto slot_a = source_view.as_dict().find_slot(ka.view());
    const auto slot_b = source_view.as_dict().find_slot(kb.view());
    // The resume reaches ka's slot first and announces it; kb's insert throws.
    REQUIRE(slot_a < slot_b);
    slots.throw_on_insert = slot_b;
    REQUIRE_THROWS_AS(bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, at(1)),
                      std::runtime_error);
    const std::vector<std::string> interrupted{"insert:" + std::to_string(slot_a), "insert:" + std::to_string(slot_b)};
    REQUIRE(slots.events == interrupted);

    // Still suspended: ka is erased and kc takes its slot.
    { auto m = source_view.as_dict().begin_mutation(at(2)); REQUIRE(m.erase(ka.view())); }
    // Rolls the pending erase out.
    { auto m = source_view.as_dict().begin_mutation(at(3)); m.set(k0.view(), k0.view()); }
    {
        auto m = source_view.as_dict().begin_mutation(at(4));
        REQUIRE(m.at(kc.view()).begin_mutation(at(4)).copy_value_from(kc.view()));
    }
    REQUIRE(source_view.as_dict().find_slot(kc.view()) == slot_a);
    REQUIRE(slots.events == interrupted);

    bind_tsd_proxy(proxy_view, source_view.as_dict(), &key_value_ops, nullptr, at(4));
    auto expected = interrupted;
    for (const auto *event : {"remove:", "erase:", "insert:"}) { expected.push_back(event + std::to_string(slot_a)); }
    CHECK(slots.events == expected);
    auto dict = proxy_view.as_dict();
    CHECK(dict.size() == 3);
    CHECK_FALSE(dict.contains(ka.view()));
    CHECK(dict.at(kc.view()).value().checked_as<std::int32_t>() == 13);
    CHECK(dict.at(kb.view()).value().checked_as<std::int32_t>() == 12);
    CHECK(dict.at(k0.view()).value().checked_as<std::int32_t>() == 10);
    proxy_view.as_dict().key_set().unsubscribe_slot_observer(&slots);
}

namespace
{
using namespace hgraph;
void copy_if_valid(TSDProxy &, std::size_t, const TSDataView &target, const TSDataView &source, DateTime time, const void *) {
    if (source.has_current_value()) { static_cast<void>(target.begin_mutation(time).copy_value_from(source.value())); }
}
const TSDProxyValueOps copy_if_valid_ops{&copy_if_valid, nullptr};
using Keys = std::vector<std::int32_t>;
template <class R> Keys keys_of(const R &range) {
    Keys out;
    for (const ValueView &key : range) { out.push_back(key.checked_as<std::int32_t>()); }
    return out;
}
template <class R> Keys item_keys_of(const R &range) {
    Keys out;
    for (const auto &[key, child] : range) { out.push_back(key.template checked_as<std::int32_t>()); }
    return out;
}
struct Surfaces {
    Keys set_added{}, set_removed{}, added_keys{}, removed_keys{}, added_items{}, removed_items{}, valid_keys{}, valid_items{};
    bool operator==(const Surfaces &) const = default;
};
Surfaces surfaces(const TSData &data) {
    auto view = data.view();
    auto dict = view.as_dict();
    auto set = dict.key_set();
    return {keys_of(set.added_values()), keys_of(set.removed_values()), keys_of(dict.added_keys()), keys_of(dict.removed_keys()),
            item_keys_of(dict.added_items()), item_keys_of(dict.removed_items()), keys_of(dict.valid_keys()), item_keys_of(dict.valid_items())};
}
}  // namespace

TEST_CASE("TSDProxy delta and valid surfaces match its source when a child is unset", "[proxy][hgraph#2359]") {
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<std::int32_t>("int32");
    const auto *ts = registry.ts(integer);
    const auto *schema = registry.tsd(integer, ts);
    TSData source{TSDataPlanFactory::instance().data_type_for(schema)};
    TSData proxy{tsd_proxy_data_type_for(*schema, TSDataPlanFactory::instance().data_type_for(ts).as_role(),
                                         ValuePlanFactory::instance().type_for(integer))};
    Value one{std::int32_t{1}}, two{std::int32_t{2}}, seven{std::int32_t{7}};
    { auto root = source.view(); static_cast<void>(root.as_dict().begin_mutation(MIN_ST)); }
    { auto root = proxy.view(); auto original = source.view();
      bind_tsd_proxy(root, original.as_dict(), &copy_if_valid_ops, nullptr, MIN_ST); }
    const auto t2 = MIN_ST + TimeDelta{1};
    { auto root = source.view(); auto mutation = root.as_dict().begin_mutation(t2);
      static_cast<void>(mutation.at(one.view())); mutation.set(two.view(), seven.view()); }
    CHECK(surfaces(source) == Surfaces{.set_added = {1, 2}, .added_keys = {2}, .added_items = {1, 2}, .valid_keys = {2}, .valid_items = {2}});
    CHECK(surfaces(proxy) == surfaces(source));
    { auto root = source.view(); auto mutation = root.as_dict().begin_mutation(t2 + TimeDelta{1}); REQUIRE(mutation.erase(one.view())); }
    CHECK(surfaces(source) == Surfaces{.set_removed = {1}, .removed_items = {1}, .valid_keys = {2}, .valid_items = {2}});
    CHECK(surfaces(proxy) == surfaces(source));
}
