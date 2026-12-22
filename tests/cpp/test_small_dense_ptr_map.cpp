#include <catch2/catch_test_macros.hpp>

#include <hgraph/types/utils/small_dense_ptr_map.h>

#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace
{
    struct Entry
    {
        explicit Entry(int value_) : value{value_} {}
        int value{0};
    };

    struct TrackedEntry
    {
        explicit TrackedEntry(int value_) : value{value_} { ++alive; }
        ~TrackedEntry() { --alive; }

        TrackedEntry(const TrackedEntry &) = delete;
        TrackedEntry &operator=(const TrackedEntry &) = delete;

        int value{0};
        static inline int alive{0};
    };
}

TEST_CASE("SmallDensePtrMap keeps small ownership maps allocation-efficient", "[small-dense-ptr-map]")
{
    using Map = hgraph::detail::SmallDensePtrMap<std::size_t, Entry>;
    STATIC_REQUIRE(sizeof(Map) == sizeof(void *));

    Map values;

    CHECK(values.empty());
    CHECK_FALSE(values.uses_dense_storage());
    CHECK(values.dynamic_storage_metrics().reserved_bytes == 0);

    auto &first = values.ensure(2, [] { return std::make_unique<Entry>(20); });
    CHECK(first.value == 20);
    CHECK(values.find(2) == &first);
    CHECK(&values.ensure(2, [] { return std::make_unique<Entry>(99); }) == &first);
    CHECK(values.size() == 1);
    CHECK_FALSE(values.uses_dense_storage());
    const auto single_metrics = values.dynamic_storage_metrics();
    CHECK(single_metrics.live_bytes > 0);
    CHECK(single_metrics.live_bytes == single_metrics.reserved_bytes);

    CHECK(values.erase(2));
    CHECK(values.empty());
    CHECK(values.dynamic_storage_metrics().reserved_bytes == 0);
}

TEST_CASE("SmallDensePtrMap promotes without relocating owned objects", "[small-dense-ptr-map]")
{
    hgraph::detail::SmallDensePtrMap<std::size_t, Entry> values;
    std::vector<Entry *> stable;
    std::vector<std::size_t> reserved;
    for (std::size_t key = 0; key < 8; ++key)
    {
        stable.push_back(&values.ensure(key, [key] { return std::make_unique<Entry>(static_cast<int>(key)); }));
        reserved.push_back(values.dynamic_storage_metrics().reserved_bytes);
    }

    CHECK_FALSE(values.uses_dense_storage());
    CHECK(reserved[1] > reserved[0]);
    CHECK(reserved[2] > reserved[1]);
    CHECK(reserved[3] == reserved[2]);
    CHECK(reserved[4] > reserved[3]);
    CHECK(reserved[5] == reserved[4]);
    CHECK(reserved[6] == reserved[4]);
    CHECK(reserved[7] == reserved[4]);
    auto &ninth = values.ensure(8, [] { return std::make_unique<Entry>(8); });
    CHECK(values.uses_dense_storage());
    CHECK(values.size() == 9);
    CHECK(values.find(8) == &ninth);
    for (std::size_t key = 0; key < stable.size(); ++key)
    {
        CHECK(values.find(key) == stable[key]);
    }

    CHECK(values.erase(3));
    CHECK_FALSE(values.erase(3));
    CHECK(values.find(3) == nullptr);

    std::size_t visited = 0;
    values.for_each([&](std::size_t, const Entry &) { ++visited; });
    CHECK(visited == 8);
    std::size_t predicates = 0;
    CHECK(values.any_of([&](std::size_t, const Entry &) {
        ++predicates;
        return true;
    }));
    CHECK(predicates == 1);
    CHECK(values.dynamic_storage_metrics().reserved_bytes >=
          values.dynamic_storage_metrics().live_bytes);
}

TEST_CASE("SmallDensePtrMap reuses promoted storage after erase", "[small-dense-ptr-map]")
{
    hgraph::detail::SmallDensePtrMap<std::size_t, Entry> values;
    for (std::size_t key = 0; key < 4; ++key)
    {
        static_cast<void>(values.ensure(key, [key] {
            return std::make_unique<Entry>(static_cast<int>(key));
        }));
    }
    const auto small_reserved = values.dynamic_storage_metrics().reserved_bytes;

    for (std::size_t key = 0; key < 4; ++key) { CHECK(values.erase(key)); }
    CHECK(values.empty());
    CHECK_FALSE(values.uses_dense_storage());
    CHECK(values.dynamic_storage_metrics().reserved_bytes == small_reserved);

    auto &replacement = values.ensure(10, [] { return std::make_unique<Entry>(10); });
    CHECK(values.find(10) == &replacement);
    CHECK(values.dynamic_storage_metrics().reserved_bytes == small_reserved);
}

TEST_CASE("SmallDensePtrMap move operations preserve pointees and release prior ownership",
          "[small-dense-ptr-map]")
{
    CHECK(TrackedEntry::alive == 0);
    {
        using Map = hgraph::detail::SmallDensePtrMap<std::size_t, TrackedEntry>;
        Map source;
        std::vector<TrackedEntry *> stable;
        for (std::size_t key = 0; key < 9; ++key)
        {
            stable.push_back(&source.ensure(key, [key] {
                return std::make_unique<TrackedEntry>(static_cast<int>(key));
            }));
        }
        CHECK(TrackedEntry::alive == 9);

        Map moved{std::move(source)};
        CHECK(source.empty());
        CHECK(source.dynamic_storage_metrics().reserved_bytes == 0);
        CHECK(moved.uses_dense_storage());
        for (std::size_t key = 0; key < stable.size(); ++key)
        {
            CHECK(moved.find(key) == stable[key]);
        }

        Map destination;
        static_cast<void>(destination.ensure(100, [] {
            return std::make_unique<TrackedEntry>(100);
        }));
        CHECK(TrackedEntry::alive == 10);
        destination = std::move(moved);
        CHECK(TrackedEntry::alive == 9);
        CHECK(moved.empty());
        for (std::size_t key = 0; key < stable.size(); ++key)
        {
            CHECK(destination.find(key) == stable[key]);
        }
    }
    CHECK(TrackedEntry::alive == 0);
}

TEST_CASE("SmallDensePtrMap iteration preserves keys and exposes pointees", "[small-dense-ptr-map]")
{
    hgraph::detail::SmallDensePtrMap<std::size_t, Entry> values;
    for (std::size_t key = 0; key < 3; ++key)
    {
        static_cast<void>(values.ensure(key, [key] {
            return std::make_unique<Entry>(static_cast<int>(key));
        }));
    }

    values.for_each([](std::size_t key, Entry &entry) {
        entry.value += static_cast<int>(key + 10);
    });

    const auto &const_values = values;
    int total = 0;
    const_values.for_each([&](std::size_t, const Entry &entry) { total += entry.value; });
    CHECK(total == 36);

    std::size_t predicates = 0;
    CHECK(const_values.any_of([&](std::size_t key, const Entry &entry) {
        ++predicates;
        return key == 1 && entry.value == 12;
    }));
    CHECK(predicates <= values.size());
}

namespace
{
    struct CallbackEntry
    {
        explicit CallbackEntry(int value_, std::function<void()> on_destroy_ = {})
            : value{value_}, on_destroy{std::move(on_destroy_)}
        {
            ++alive;
        }
        ~CallbackEntry()
        {
            --alive;
            if (on_destroy) { on_destroy(); }
        }

        CallbackEntry(const CallbackEntry &) = delete;
        CallbackEntry &operator=(const CallbackEntry &) = delete;

        int value{0};
        std::function<void()> on_destroy{};
        static inline int alive{0};
    };
}

TEST_CASE("SmallDensePtrMap destructor and move assignment publish consistent state before teardown",
          "[small-dense-ptr-map]")
{
    using Map = hgraph::detail::SmallDensePtrMap<std::size_t, CallbackEntry>;
    CallbackEntry::alive = 0;

    for (const std::size_t count : {std::size_t{1}, std::size_t{4}, std::size_t{10}})
    {
        std::size_t callbacks = 0;
        {
            Map map;
            for (std::size_t key = 0; key < count; ++key)
            {
                static_cast<void>(map.ensure(key, [&, key] {
                    return std::make_unique<CallbackEntry>(static_cast<int>(key), [&map, &callbacks, key] {
                        ++callbacks;
                        CHECK(map.empty());
                        CHECK(map.size() == 0);
                        CHECK(map.find(key) == nullptr);
                        std::size_t visited = 0;
                        map.for_each([&](std::size_t, const CallbackEntry &) { ++visited; });
                        CHECK(visited == 0);
                        CHECK_FALSE(map.erase(key));
                    });
                }));
            }
            CHECK(CallbackEntry::alive == static_cast<int>(count));
        }
        CHECK(callbacks == count);
        CHECK(CallbackEntry::alive == 0);
    }

    for (const std::size_t count : {std::size_t{1}, std::size_t{4}, std::size_t{10}})
    {
        std::size_t callbacks = 0;
        {
            Map dst;
            Map src;
            auto &replacement = src.ensure(100, [] { return std::make_unique<CallbackEntry>(100); });
            for (std::size_t key = 0; key < count; ++key)
            {
                static_cast<void>(dst.ensure(key, [&, key] {
                    return std::make_unique<CallbackEntry>(static_cast<int>(key), [&dst, &src, &replacement, &callbacks, key] {
                        ++callbacks;
                        CHECK(src.empty());
                        CHECK(dst.size() == 1);
                        CHECK(dst.find(100) == &replacement);
                        CHECK(dst.find(key) == nullptr);
                        std::vector<std::pair<std::size_t, int>> seen;
                        dst.for_each([&](std::size_t k, const CallbackEntry &entry) {
                            seen.emplace_back(k, entry.value);
                        });
                        CHECK(seen == std::vector<std::pair<std::size_t, int>>{{100, 100}});
                    });
                }));
            }
            dst = std::move(src);
            CHECK(callbacks == count);
            CHECK(dst.size() == 1);
            CHECK(dst.find(100) == &replacement);
        }
        CHECK(CallbackEntry::alive == 0);
    }
}

TEST_CASE("SmallDensePtrMap erase publishes consistent storage before destroying erased pointees",
          "[small-dense-ptr-map]")
{
    using Map = hgraph::detail::SmallDensePtrMap<std::size_t, CallbackEntry>;
    CallbackEntry::alive = 0;

    // Small representation: erase front, middle, and back, checking remaining order and non-null entries.
    for (const std::size_t target : {std::size_t{0}, std::size_t{2}, std::size_t{3}})
    {
        Map map;
        bool callback_ran = false;
        std::vector<std::size_t> expected_keys;
        for (std::size_t key = 0; key < 4; ++key)
        {
            if (key != target) { expected_keys.push_back(key); }
            static_cast<void>(map.ensure(key, [&, key] {
                if (key != target) { return std::make_unique<CallbackEntry>(static_cast<int>(key * 10)); }
                return std::make_unique<CallbackEntry>(static_cast<int>(key * 10), [&] {
                    callback_ran = true;
                    CHECK(map.size() == 3);
                    CHECK(map.find(target) == nullptr);
                    std::vector<std::size_t> observed_keys;
                    map.for_each([&](std::size_t k, const CallbackEntry &entry) {
                        observed_keys.push_back(k);
                        CHECK(entry.value == static_cast<int>(k * 10));
                    });
                    CHECK(observed_keys == expected_keys);
                    CHECK(map.any_of([&](std::size_t k, const CallbackEntry &entry) {
                        return k == expected_keys.back() && entry.value == static_cast<int>(k * 10);
                    }));
                });
            }));
        }
        CHECK_FALSE(map.uses_dense_storage());
        CHECK(map.erase(target));
        CHECK(callback_ran);
        CHECK(map.size() == 3);
    }
    CHECK(CallbackEntry::alive == 0);

    // Small representation: re-entrant promotion to dense during erase callback is safe.
    {
        Map map;
        bool callback_ran = false;
        for (std::size_t key = 0; key < 3; ++key)
        {
            static_cast<void>(map.ensure(key, [&, key] {
                if (key != 1) { return std::make_unique<CallbackEntry>(static_cast<int>(key)); }
                return std::make_unique<CallbackEntry>(static_cast<int>(key), [&] {
                    callback_ran = true;
                    for (std::size_t extra = 10; extra < 20; ++extra)
                    {
                        static_cast<void>(map.ensure(extra, [extra] {
                            return std::make_unique<CallbackEntry>(static_cast<int>(extra));
                        }));
                    }
                    CHECK(map.uses_dense_storage());
                });
            }));
        }
        CHECK(map.erase(1));
        CHECK(callback_ran);
        CHECK(map.uses_dense_storage());
        CHECK(map.size() == 12);
        CHECK(map.find(0) != nullptr);
        CHECK(map.find(1) == nullptr);
        CHECK(map.find(2) != nullptr);
    }
    CHECK(CallbackEntry::alive == 0);

    // Dense representation: erase non-back and back entries while re-entrantly traversing and mutating.
    for (const std::size_t target : {std::size_t{2}, std::size_t{9}})
    {
        Map map;
        bool callback_ran = false;
        for (std::size_t key = 0; key < 10; ++key)
        {
            static_cast<void>(map.ensure(key, [&, key] {
                if (key != target) { return std::make_unique<CallbackEntry>(static_cast<int>(key * 10)); }
                return std::make_unique<CallbackEntry>(static_cast<int>(key * 10), [&] {
                    callback_ran = true;
                    CHECK(map.size() == 9);
                    CHECK(map.find(target) == nullptr);
                    std::size_t visited = 0;
                    map.for_each([&](std::size_t k, const CallbackEntry &entry) {
                        ++visited;
                        CHECK(k != target);
                        CHECK(entry.value == static_cast<int>(k * 10));
                    });
                    CHECK(visited == 9);
                    auto &extra = map.ensure(99, [] { return std::make_unique<CallbackEntry>(990); });
                    CHECK(extra.value == 990);
                });
            }));
        }
        REQUIRE(map.uses_dense_storage());
        CHECK(map.erase(target));
        CHECK(callback_ran);
        CHECK(map.size() == 10);
        CHECK(map.find(target) == nullptr);
        CHECK(map.find(99) != nullptr);
    }
    CHECK(CallbackEntry::alive == 0);
}

TEST_CASE("SmallDensePtrMap ensure handles reentrant insertion of the same key without duplication",
          "[small-dense-ptr-map]")
{
    using Map = hgraph::detail::SmallDensePtrMap<std::size_t, CallbackEntry>;
    CallbackEntry::alive = 0;

    // Test across Empty->Single, Single->Small, Small, and Dense initial states.
    for (const std::size_t initial_count : {std::size_t{0}, std::size_t{1}, std::size_t{3}, std::size_t{9}})
    {
        Map map;
        for (std::size_t key = 0; key < initial_count; ++key)
        {
            static_cast<void>(map.ensure(key, [key] {
                return std::make_unique<CallbackEntry>(static_cast<int>(key));
            }));
        }

        const std::size_t target = 50;
        CallbackEntry *inner = nullptr;
        auto &result = map.ensure(target, [&] {
            inner = &map.ensure(target, [] { return std::make_unique<CallbackEntry>(500); });
            return std::make_unique<CallbackEntry>(999);
        });

        REQUIRE(inner != nullptr);
        CHECK(&result == inner);
        CHECK(result.value == 500);
        CHECK(map.size() == initial_count + 1);
        CHECK(map.find(target) == inner);
        CHECK(CallbackEntry::alive == static_cast<int>(initial_count + 1));

        // Ensure promoting Small->Dense later succeeds with no duplicate keys.
        for (std::size_t key = 100; key < 110; ++key)
        {
            static_cast<void>(map.ensure(key, [key] {
                return std::make_unique<CallbackEntry>(static_cast<int>(key));
            }));
        }
        CHECK(map.uses_dense_storage());
        CHECK(map.size() == initial_count + 11);
        CHECK(map.find(target) == inner);
        CHECK(CallbackEntry::alive == static_cast<int>(initial_count + 11));
    }
    CHECK(CallbackEntry::alive == 0);

    // Also cover factory causing representation promotion while inserting the same key.
    {
        Map map;
        CallbackEntry *inner = nullptr;
        auto &result = map.ensure(7, [&] {
            for (std::size_t key = 0; key < 10; ++key)
            {
                auto &entry = map.ensure(key, [key] {
                    return std::make_unique<CallbackEntry>(static_cast<int>(key * 100));
                });
                if (key == 7) { inner = &entry; }
            }
            return std::make_unique<CallbackEntry>(777);
        });
        REQUIRE(inner != nullptr);
        CHECK(&result == inner);
        CHECK(result.value == 700);
        CHECK(map.uses_dense_storage());
        CHECK(map.size() == 10);
        CHECK(CallbackEntry::alive == 10);
    }
    CHECK(CallbackEntry::alive == 0);

    // Losing candidate destructor erases the recursively inserted winner across Single, Small, and Dense.
    for (const std::size_t initial_count : {std::size_t{0}, std::size_t{3}, std::size_t{9}})
    {
        Map map;
        for (std::size_t key = 0; key < initial_count; ++key)
        {
            static_cast<void>(map.ensure(key, [key] {
                return std::make_unique<CallbackEntry>(static_cast<int>(key));
            }));
        }

        const std::size_t target = 50;
        bool winner_erased = false;
        CHECK_THROWS_AS(
            static_cast<void>(map.ensure(target, [&] {
                static_cast<void>(map.ensure(target, [] { return std::make_unique<CallbackEntry>(500); }));
                return std::make_unique<CallbackEntry>(999, [&] {
                    winner_erased = map.erase(target);
                });
            })),
            std::logic_error);
        CHECK(winner_erased);
        CHECK(map.find(target) == nullptr);
        CHECK(map.size() == initial_count);
        CHECK(CallbackEntry::alive == static_cast<int>(initial_count));
    }
    CHECK(CallbackEntry::alive == 0);

    // Losing candidate destructor replaces the map with a new map holding a fresh entry for target.
    for (const std::size_t initial_count : {std::size_t{0}, std::size_t{3}, std::size_t{9}})
    {
        Map map;
        for (std::size_t key = 0; key < initial_count; ++key)
        {
            static_cast<void>(map.ensure(key, [key] {
                return std::make_unique<CallbackEntry>(static_cast<int>(key));
            }));
        }

        const std::size_t target = 50;
        CallbackEntry *replacement_entry = nullptr;
        auto &result = map.ensure(target, [&] {
            static_cast<void>(map.ensure(target, [] { return std::make_unique<CallbackEntry>(500); }));
            return std::make_unique<CallbackEntry>(999, [&] {
                Map replacement;
                replacement_entry =
                    &replacement.ensure(target, [] { return std::make_unique<CallbackEntry>(777); });
                map = std::move(replacement);
            });
        });
        REQUIRE(replacement_entry != nullptr);
        CHECK(&result == replacement_entry);
        CHECK(result.value == 777);
        CHECK(map.size() == 1);
        CHECK(map.find(target) == replacement_entry);
        CHECK(CallbackEntry::alive == 1);
    }
    CHECK(CallbackEntry::alive == 0);

    // Losing candidate destructor replaces the map with one that omits target.
    {
        Map map;
        const std::size_t target = 50;
        CHECK_THROWS_AS(
            static_cast<void>(map.ensure(target, [&] {
                static_cast<void>(map.ensure(target, [] { return std::make_unique<CallbackEntry>(500); }));
                return std::make_unique<CallbackEntry>(999, [&] {
                    Map replacement;
                    static_cast<void>(replacement.ensure(99, [] { return std::make_unique<CallbackEntry>(99); }));
                    map = std::move(replacement);
                });
            })),
            std::logic_error);
        CHECK(map.size() == 1);
        CHECK(map.find(target) == nullptr);
        CHECK(map.find(99) != nullptr);
        CHECK(CallbackEntry::alive == 1);
    }
    CHECK(CallbackEntry::alive == 0);

    // Direct duplicate insert() returns {nullptr, false} when rejected value teardown erases the existing key.
    for (const std::size_t initial_count : {std::size_t{0}, std::size_t{3}, std::size_t{9}})
    {
        Map map;
        for (std::size_t key = 0; key < initial_count; ++key)
        {
            static_cast<void>(map.ensure(key, [key] {
                return std::make_unique<CallbackEntry>(static_cast<int>(key));
            }));
        }
        const std::size_t target = 50;
        static_cast<void>(map.ensure(target, [] { return std::make_unique<CallbackEntry>(500); }));
        const auto [entry, inserted] = map.insert(
            target, std::make_unique<CallbackEntry>(999, [&] { static_cast<void>(map.erase(target)); }));
        CHECK_FALSE(inserted);
        CHECK(entry == nullptr);
        CHECK(map.find(target) == nullptr);
        CHECK(map.size() == initial_count);
        CHECK(CallbackEntry::alive == static_cast<int>(initial_count));
    }
    CHECK(CallbackEntry::alive == 0);
}

TEST_CASE("SmallDensePtrMap duplicate insert does not read a key borrowed from the rejected pointee",
          "[small-dense-ptr-map]")
{
    using Map = hgraph::detail::SmallDensePtrMap<std::string_view, std::string>;

    // Use heap-allocated strings well beyond SSO so ASan catches any read after freeing the rejected pointee.
    const std::string persistent_target(64, 'k');
    for (const std::size_t initial_count : {std::size_t{0}, std::size_t{3}, std::size_t{9}})
    {
        std::vector<std::string> persistent_keys;
        persistent_keys.reserve(initial_count);
        Map map;
        for (std::size_t i = 0; i < initial_count; ++i)
        {
            persistent_keys.push_back(std::string(48, 'a') + std::to_string(i));
            const auto [entry, inserted] =
                map.insert(persistent_keys.back(), std::make_unique<std::string>(persistent_keys.back()));
            REQUIRE(inserted);
            REQUIRE(entry != nullptr);
        }

        const auto [winner, winner_inserted] =
            map.insert(persistent_target, std::make_unique<std::string>("winner"));
        REQUIRE(winner_inserted);
        REQUIRE(winner != nullptr);

        auto loser = std::make_unique<std::string>(persistent_target);
        const std::string_view key_from_loser{*loser};
        const auto [existing, inserted] = map.insert(key_from_loser, std::move(loser));
        CHECK_FALSE(inserted);
        REQUIRE(existing == winner);
        CHECK(*existing == "winner");
        CHECK(map.size() == initial_count + 1);
    }
}

TEST_CASE("SmallDensePtrMap drain hands every pointee out without destroying it", "[small-dense-ptr-map]")
{
    using Map = hgraph::detail::SmallDensePtrMap<std::size_t, TrackedEntry>;

    // Empty, single, small and dense representations.
    for (const std::size_t count : {std::size_t{0}, std::size_t{1}, std::size_t{5}, std::size_t{40}})
    {
        INFO("count " << count);
        Map map;
        std::vector<const TrackedEntry *> addresses;
        for (std::size_t index = 0; index < count; ++index)
        {
            addresses.push_back(&map.ensure(index, [&] { return std::make_unique<TrackedEntry>(static_cast<int>(index)); }));
        }
        REQUIRE(TrackedEntry::alive == static_cast<int>(count));

        std::vector<std::unique_ptr<TrackedEntry>> taken;
        map.drain([&](std::size_t key, std::unique_ptr<TrackedEntry> &&entry) {
            CHECK(entry->value == static_cast<int>(key));
            taken.push_back(std::move(entry));
        });
        CHECK(map.empty());
        CHECK(taken.size() == count);
        CHECK(TrackedEntry::alive == static_cast<int>(count));
        for (std::size_t index = 0; index < count; ++index)
        {
            // Re-keyed in reverse: the same objects, new keys.
            CHECK(taken[index].get() == addresses[taken[index]->value]);
            const auto new_key = count - 1 - static_cast<std::size_t>(taken[index]->value);
            static_cast<void>(map.insert(new_key, std::move(taken[index])));
        }
        for (std::size_t index = 0; index < count; ++index)
        {
            REQUIRE(map.find(count - 1 - index) == addresses[index]);
        }
    }
    CHECK(TrackedEntry::alive == 0);
}

TEST_CASE("SmallDensePtrMap extract hands one pointee out and keeps the rest", "[small-dense-ptr-map]")
{
    using Map = hgraph::detail::SmallDensePtrMap<std::size_t, TrackedEntry>;

    for (const std::size_t count : {std::size_t{1}, std::size_t{2}, std::size_t{5}, std::size_t{40}})
    {
        INFO("count " << count);
        Map map;
        std::vector<const TrackedEntry *> addresses;
        for (std::size_t index = 0; index < count; ++index)
        {
            addresses.push_back(&map.ensure(index, [&] { return std::make_unique<TrackedEntry>(static_cast<int>(index)); }));
        }
        CHECK(map.extract(count + 7) == nullptr);
        auto taken = map.extract(0);
        REQUIRE(taken != nullptr);
        CHECK(taken.get() == addresses[0]);
        CHECK(TrackedEntry::alive == static_cast<int>(count));
        CHECK(map.size() == count - 1);
        CHECK(map.find(0) == nullptr);
        for (std::size_t index = 1; index < count; ++index) { CHECK(map.find(index) == addresses[index]); }
        // Re-insert under a new key, keeping the address.
        const auto [entry, inserted] = map.insert(count + 100, std::move(taken));
        CHECK(inserted);
        CHECK(entry == addresses[0]);
        CHECK(map.size() == count);
        map.for_each([](std::size_t, const TrackedEntry &) {});  // no null pointee left behind
    }
    CHECK(TrackedEntry::alive == 0);
}
