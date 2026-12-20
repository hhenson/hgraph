#include <hgraph/types/generated.h>
#include <hgraph/types/node_delta_builders.h>
#include <hgraph/types/time_series/ts_data/types.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series/ts_output/apply_value.h>
#include <hgraph/types/type_resolution.h>
#include <hgraph/types/utils/slot_observer.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <functional>
#include <stdexcept>
#include <type_traits>
#include <vector>

namespace
{
    using namespace hgraph;

    struct Observer : Notifiable, SlotObserver
    {
        std::size_t calls{0};
        std::function<void()> callback{};
        std::size_t invalidations{0};
        const TSDataTracking *invalidated_source{nullptr};
        std::function<void()> invalidation_callback{};
        void source_invalidated(const TSDataTracking *source) noexcept override
        {
            ++invalidations;
            invalidated_source = source;
            if (invalidation_callback) { invalidation_callback(); }
        }
        void notify(DateTime) override
        {
            ++calls;
            if (callback) { callback(); }
        }
        void on_insert(std::size_t) override { notify(MIN_ST); }
        void on_capacity(std::size_t, std::size_t) override {}
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    };

    template <typename Registry>
    struct ObserverHarness
    {
        Registry registry{};
        void add(Observer *observer)
        {
            if constexpr (std::is_same_v<Registry, TSDataObserverSet>) { registry.subscribe(observer); }
            else { registry.add(observer); }
        }
        void remove(Observer *observer)
        {
            if constexpr (std::is_same_v<Registry, TSDataObserverSet>) { registry.unsubscribe(observer); }
            else { registry.remove(observer); }
        }
        void notify()
        {
            if constexpr (std::is_same_v<Registry, TSDataObserverSet>) { registry.notify(MIN_ST); }
            else { registry.notify_insert(0); }
        }
    };
}

TEMPLATE_TEST_CASE("observer lookup survives growth and arbitrary removal order", "[observers]",
                   TSDataObserverSet, SlotObserverList)
{
    const std::size_t count = GENERATE(2, 8, 9, 64, 257);
    const bool reverse = GENERATE(false, true);
    ObserverHarness<TestType> harness;
    std::vector<Observer> observers(count);
    std::vector<bool> live(count, true);
    for (auto &observer : observers) { harness.add(&observer); }
    REQUIRE(harness.registry.size() == count);
    for (std::size_t i = 0; i < count; ++i)
    {
        // 37 is coprime to every chosen size, so each order removes all entries.
        const auto position = reverse ? count - 1 - i : i * 37 % count;
        harness.remove(&observers[position]);
        live[position] = false;
        REQUIRE(harness.registry.size() == count - 1 - i);
        for (std::size_t j = 0; j < count; ++j)
        {
            REQUIRE(harness.registry.contains(&observers[j]) == live[j]);
        }
        if (i + 2 >= count) { REQUIRE(harness.registry.dynamic_storage_metrics().reserved_bytes == 0); }
    }
    REQUIRE(harness.registry.empty());
}

TEMPLATE_TEST_CASE("indexed observers defer re-additions and compact after nested callbacks", "[observers]",
                   TSDataObserverSet, SlotObserverList)
{
    ObserverHarness<TestType> harness;
    std::vector<Observer> observers(65);
    for (std::size_t i = 0; i < 64; ++i) { harness.add(&observers[i]); }
    const bool throw_after_nested = GENERATE(false, true);
    observers[0].callback = [&] {
        for (std::size_t i = 0; i < 64; i += 2) { harness.remove(&observers[i]); }
        harness.add(&observers[2]);
        harness.add(&observers[64]);
        REQUIRE(harness.registry.size() == 34);
        harness.notify();
        if (throw_after_nested) { throw std::runtime_error("observer failed"); }
    };
    if (throw_after_nested) { REQUIRE_THROWS_AS(harness.notify(), std::runtime_error); }
    else { harness.notify(); }
    REQUIRE(observers[0].calls == 1);
    REQUIRE(observers[2].calls == 1);
    REQUIRE(observers[64].calls == 1);
    for (std::size_t i = 1; i < 64; i += 2)
    {
        REQUIRE(observers[i].calls == (throw_after_nested ? 1u : 2u));
        harness.remove(&observers[i]);
    }
    for (std::size_t i = 4; i < 64; i += 2) { REQUIRE(observers[i].calls == 0); }
    REQUIRE(harness.registry.size() == 2);
    harness.remove(&observers[2]);
    REQUIRE(harness.registry.contains(&observers[64]));
    REQUIRE(harness.registry.dynamic_storage_metrics().reserved_bytes == 0);
    harness.remove(&observers[64]);
    REQUIRE(harness.registry.empty());
}

TEMPLATE_TEST_CASE("indexed observer clear detaches traversal before repopulation", "[observers]",
                   TSDataObserverSet, SlotObserverList)
{
    ObserverHarness<TestType> harness;
    std::vector<Observer> observers(128);
    for (std::size_t i = 0; i < 64; ++i) { harness.add(&observers[i]); }
    observers[0].callback = [&] {
        harness.registry.clear();
        REQUIRE(harness.registry.empty());
        for (std::size_t i = 64; i < 128; ++i) { harness.add(&observers[i]); }
    };
    harness.notify();
    REQUIRE(observers[0].calls == 1);
    for (std::size_t i = 1; i < 128; ++i) { REQUIRE(observers[i].calls == 0); }
    harness.notify();
    for (std::size_t i = 64; i < 128; ++i)
    {
        REQUIRE(observers[i].calls == 1);
        harness.remove(&observers[i]);
    }
    REQUIRE(harness.registry.empty());
    REQUIRE(harness.registry.dynamic_storage_metrics().reserved_bytes == 0);
}

TEMPLATE_TEST_CASE("observer index follows facade moves and copy contracts", "[observers]",
                   TSDataObserverSet, SlotObserverList)
{
    ObserverHarness<TestType> source;
    std::vector<Observer> observers(64);
    for (auto &observer : observers) { source.add(&observer); }
    const auto metrics = source.registry.dynamic_storage_metrics();
    REQUIRE(metrics.live_bytes > observers.size() * sizeof(void *));
    REQUIRE(metrics.reserved_bytes >= metrics.live_bytes);
    ObserverHarness<TestType> copy{source.registry};
    if constexpr (std::is_same_v<TestType, SlotObserverList>)
    {
        REQUIRE(copy.registry.size() == observers.size());
        copy.remove(&observers[31]);
        REQUIRE(source.registry.contains(&observers[31]));
    }
    else { REQUIRE(copy.registry.empty()); }

    ObserverHarness<TestType> moved{std::move(source.registry)};
    REQUIRE(source.registry.empty());
    REQUIRE(moved.registry.dynamic_storage_metrics().reserved_bytes == metrics.reserved_bytes);
    copy.registry = std::move(moved.registry);
    REQUIRE(moved.registry.empty());
    for (auto &observer : observers) { copy.remove(&observer); }
    REQUIRE(copy.registry.empty());
    REQUIRE(copy.registry.dynamic_storage_metrics().reserved_bytes == 0);
}

TEST_CASE("indexed TSData observer replacement preserves callback positions", "[observers]")
{
    TSDataObserverSet registry;
    std::vector<Observer> observers(129);
    for (std::size_t i = 0; i < 64; ++i) { registry.subscribe(&observers[i]); }
    for (std::size_t i = 0; i < 64; ++i)
    {
        registry.replace(&observers[i], &observers[i + 64]);
        REQUIRE_FALSE(registry.contains(&observers[i]));
        REQUIRE(registry.contains(&observers[i + 64]));
    }
    observers[64].callback = [&] {
        registry.replace(&observers[95], &observers[128]);
        registry.unsubscribe(&observers[64]);
        registry.notify(MIN_ST);
    };
    registry.notify(MIN_ST);
    REQUIRE(observers[64].calls == 1);
    REQUIRE(observers[95].calls == 0);
    REQUIRE(observers[128].calls == 2);
    REQUIRE_FALSE(registry.contains(&observers[95]));
    for (std::size_t i = 65; i < 128; ++i)
    {
        if (i != 95)
        {
            REQUIRE(observers[i].calls == 2);
            registry.unsubscribe(&observers[i]);
        }
    }
    registry.unsubscribe(&observers[128]);
    REQUIRE(registry.empty());
    REQUIRE(registry.dynamic_storage_metrics().reserved_bytes == 0);
}

TEST_CASE("indexed TSData invalidation detaches registrations during notification", "[observers]")
{
    TSDataObserverSet registry;
    TSDataTracking source;
    std::vector<Observer> observers(128);
    for (std::size_t i = 0; i < 64; ++i) { registry.subscribe(&observers[i]); }
    observers[0].invalidation_callback = [&] {
        CHECK(registry.empty());
        for (std::size_t i = 64; i < 128; ++i) { registry.subscribe(&observers[i]); }
    };
    const bool during_notification = GENERATE(false, true);
    if (during_notification)
    {
        observers[0].callback = [&] { registry.invalidate(&source); };
        registry.notify(MIN_ST);
    }
    else { registry.invalidate(&source); }
    for (std::size_t i = 0; i < 64; ++i)
    {
        REQUIRE(observers[i].invalidations == 1);
        REQUIRE(observers[i].invalidated_source == &source);
        REQUIRE_FALSE(registry.contains(&observers[i]));
        if (i != 0) { REQUIRE(observers[i].calls == 0); }
    }
    REQUIRE(registry.size() == 64);
    for (std::size_t i = 64; i < 128; ++i) { REQUIRE(observers[i].calls == 0); }
    registry.notify(MIN_ST);
    for (std::size_t i = 128; i > 64; --i)
    {
        REQUIRE(observers[i - 1].invalidations == 0);
        REQUIRE(observers[i - 1].calls == 1);
        registry.unsubscribe(&observers[i - 1]);
    }
    REQUIRE(registry.empty());
}

TEST_CASE("keyed observers isolate notifications and permit callback teardown", "[observers][keyed]")
{
    TSDataObserverSet registry;
    Observer first, second, unrelated, whole;
    const Value key{Int{1}}, other{Int{2}};
    registry.subscribe(&whole);
    registry.subscribe_key(key.view(), &first);
    registry.subscribe_key(key.view(), &second);
    registry.subscribe_key(other.view(), &unrelated);
    first.callback = [&] { registry.unsubscribe_key(key.view(), &first); };
    registry.notify_key(key.view(), MIN_ST);
    CHECK(first.calls == 1);
    CHECK(second.calls == 1);
    CHECK(unrelated.calls == 0);
    CHECK(whole.calls == 0);
    registry.notify_key(key.view(), MIN_ST);
    CHECK(second.calls == 1);
    registry.notify(MIN_ST);
    CHECK(whole.calls == 1);
    CHECK(second.calls == 1);
    registry.notify_keys(MIN_ST + MIN_TD);
    CHECK(second.calls == 2);
    CHECK(unrelated.calls == 1);
    TSDataTracking source;
    registry.invalidate(&source);
    CHECK(second.invalidations == 1);
    CHECK(unrelated.invalidations == 1);
    CHECK(whole.invalidations == 1);
    CHECK(first.invalidations == 0);
    CHECK(registry.empty());
}

TEST_CASE("keyed observer dispatch survives clearing and exceptions", "[observers][keyed]")
{
    TSDataObserverSet registry;
    Observer first, second;
    const Value key{Int{1}};
    registry.subscribe_key(key.view(), &first);
    registry.subscribe_key(key.view(), &second);
    first.callback = [&] { registry.clear(); };
    registry.notify_key(key.view(), MIN_ST);
    CHECK(first.calls == 1);
    CHECK(second.calls == 0);
    CHECK(registry.empty());
    CHECK(registry.dynamic_storage_metrics().reserved_bytes == 0);

    first.callback = [] { throw std::runtime_error("callback failure"); };
    registry.subscribe_key(key.view(), &first);
    CHECK_THROWS_AS(registry.notify_key(key.view(), MIN_ST + MIN_TD), std::runtime_error);
    registry.unsubscribe_key(key.view(), &first);
    CHECK(registry.empty());
    CHECK(registry.dynamic_storage_metrics().reserved_bytes == 0);
}

namespace
{
    struct Relay : KeyedNotifiable
    {
        std::size_t invalidations{0};
        std::function<void()> invalidation_callback{};
        void notify(DateTime) override {}
        void keys_replaced(DateTime) override {}
        void key_modified(const ValueView &, DateTime) override {}
        void source_invalidated(const TSDataTracking *) noexcept override
        {
            ++invalidations;
            if (invalidation_callback) { invalidation_callback(); }
        }
    };
}

// hgraph#2064: an invalidation callback that tears down a sibling observer of
// the same source must withdraw the sibling's pending delivery, whether the
// sibling is a plain, keyed or relay registration.
TEST_CASE("TSData invalidation withdraws siblings unsubscribed by an earlier callback", "[observers][keyed]")
{
    const std::size_t count = GENERATE(2, 9, 64);
    TSDataObserverSet registry;
    TSDataTracking source;
    std::vector<Observer> observers(count);
    Observer keyed_first, keyed_sibling, keyed_other, late;
    Relay relay;
    const Value key{Int{1}}, other{Int{2}};
    for (auto &observer : observers) { registry.subscribe(&observer); }
    registry.subscribe_key(key.view(), &keyed_first);
    registry.subscribe_key(key.view(), &keyed_sibling);
    registry.subscribe_key(other.view(), &keyed_other);
    registry.subscribe_key_relay(&relay);

    observers[0].invalidation_callback = [&] {
        CHECK(registry.empty());
        // Pending deliveries remain withdrawable and are reported as such.
        CHECK(registry.contains(&observers[count - 1]));
        CHECK(registry.contains_key(key.view(), &keyed_sibling));
        registry.unsubscribe(&observers[count - 1]);
        registry.unsubscribe_key(other.view(), &keyed_other);
        registry.unsubscribe_key_relay(&relay);
        CHECK_FALSE(registry.contains(&observers[count - 1]));
        CHECK_FALSE(registry.contains_key(other.view(), &keyed_other));
        // Registrations made during the pass survive it.
        registry.subscribe(&late);
    };
    keyed_first.invalidation_callback = [&] { registry.unsubscribe_key(key.view(), &keyed_sibling); };

    registry.invalidate(&source);

    for (std::size_t i = 0; i + 1 < count; ++i) { CHECK(observers[i].invalidations == 1); }
    CHECK(observers[count - 1].invalidations == 0);
    CHECK(keyed_first.invalidations == 1);
    CHECK(keyed_sibling.invalidations == 0);
    CHECK(keyed_other.invalidations == 0);
    CHECK(relay.invalidations == 0);
    CHECK(late.invalidations == 0);
    CHECK(registry.size() == 1);
    CHECK(registry.contains(&late));
    registry.notify(MIN_ST);
    CHECK(late.calls == 1);
    registry.unsubscribe(&late);
    CHECK(registry.empty());
    CHECK(registry.dynamic_storage_metrics().reserved_bytes == 0);
}

// hgraph#2064: a callback may destroy the set it is dispatched from; cleanup
// must read only the detached spill (ASan reports the old read of the set).
TEST_CASE("TSData observer dispatch survives the set being destroyed by a callback", "[observers][keyed]")
{
    const int dispatch = GENERATE(0, 1, 2, 3);
    auto registry = std::make_unique<TSDataObserverSet>();
    TSDataTracking source;
    Observer first, second;
    const Value key{Int{1}};
    if (dispatch == 0 || dispatch == 3)
    {
        registry->subscribe(&first);
        registry->subscribe(&second);
    }
    else
    {
        registry->subscribe_key(key.view(), &first);
        registry->subscribe_key(key.view(), &second);
    }
    auto destroy = [&] { registry.reset(); };
    first.callback = destroy;
    first.invalidation_callback = destroy;
    switch (dispatch)
    {
        case 0: registry->notify(MIN_ST); break;
        case 1: registry->notify_key(key.view(), MIN_ST); break;
        case 2: registry->notify_keys(MIN_ST); break;
        default: registry->invalidate(&source); break;
    }
    CHECK(registry == nullptr);
    CHECK(first.calls + first.invalidations == 1);
    // An invalidation pass still owes the sibling its delivery; a notification
    // pass stops at the cleared registrations.
    CHECK(second.invalidations == (dispatch == 3 ? 1U : 0U));
    CHECK(second.calls == 0);
}

// hgraph#2064: moving the set during dispatch hands the spill to the new set;
// the in-flight pass must not free it from under the new owner.
TEST_CASE("TSData observer dispatch follows the set when a callback moves it", "[observers][keyed]")
{
    const bool keyed = GENERATE(false, true);
    TSDataObserverSet registry, moved;
    Observer first, second, third;
    const Value key{Int{1}};
    if (keyed)
    {
        for (auto *observer : {&first, &second, &third}) { registry.subscribe_key(key.view(), observer); }
    }
    else
    {
        for (auto *observer : {&first, &second, &third}) { registry.subscribe(observer); }
    }
    first.callback = [&] {
        if (keyed) { registry.unsubscribe_key(key.view(), &third); }
        else { registry.unsubscribe(&third); }
        moved = std::move(registry);
    };
    if (keyed) { registry.notify_key(key.view(), MIN_ST); }
    else { registry.notify(MIN_ST); }
    CHECK(registry.empty());
    CHECK(moved.size() == 2);
    first.callback = nullptr;
    if (keyed) { moved.notify_key(key.view(), MIN_ST + MIN_TD); }
    else { moved.notify(MIN_ST + MIN_TD); }
    CHECK(first.calls == 2);
    CHECK(second.calls == 2);
    CHECK(third.calls == 0);
    TSDataTracking source;
    moved.invalidate(&source);
    CHECK(first.invalidations == 1);
    CHECK(second.invalidations == 1);
    CHECK(moved.empty());
}

// hgraph#2222: the observer of a record being written may change subscriptions
// on that record's set, its own included, but not the tree itself. The write
// completes and propagates; an observer added during the pass waits for the
// next write.
TEST_CASE("TSData write dispatch allows its observers to change subscriptions", "[observers][write-contract]")
{
    using N = TS<Int>;
    const DateTime written = MIN_ST + MIN_TD;
    TSOutput       out{ts_type<TSD<Int, N>>()};
    apply_delta(out.view(MIN_ST), dict_delta<Int, N>({{1, 1}, {2, 2}}).view());

    const Value key{Int{1}};
    auto        view = out.view(written);
    auto        dict = view.as_dict();
    auto        slot = dict.at(key.view());
    Observer    first, sibling, added, root;
    slot.subscribe(&first);
    slot.subscribe(&sibling);
    view.subscribe(&root);
    first.callback = [&] {
        slot.unsubscribe(&first);
        slot.unsubscribe(&sibling);
        slot.subscribe(&added);
    };

    apply_delta(view, dict_delta<Int, N>({{1, 9}}).view());

    CHECK(first.calls == 1);
    CHECK(sibling.calls == 0);
    CHECK(added.calls == 0);
    CHECK(root.calls == 1);
    CHECK(out.view(written).modified());
    CHECK(out.view(written).last_modified_time() == written);
    CHECK(slot.modified());
    CHECK(slot.value().checked_as<Int>() == 9);

    // The new registration hears the next write; the removed ones do not.
    const DateTime next = written + MIN_TD;
    apply_delta(out.view(next), dict_delta<Int, N>({{1, 10}}).view());
    CHECK(first.calls == 1);
    CHECK(sibling.calls == 0);
    CHECK(added.calls == 1);
    CHECK(root.calls == 2);
    auto next_view = out.view(next);
    auto next_dict = next_view.as_dict();
    next_dict.at(key.view()).unsubscribe(&added);
    next_view.unsubscribe(&root);
}
