#ifndef HGRAPH_IMPL_KEYED_OBSERVER_INDEX_H
#define HGRAPH_IMPL_KEYED_OBSERVER_INDEX_H

#include <hgraph/types/time_series/ts_data/types.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/util/scope.h>
#include <ankerl/unordered_dense.h>

namespace hgraph::detail
{
    /** Owned by the observer-set spill, never by a process-wide side table.
        Dispatch pins permit self-unsubscription without atomic reference counts. */
    struct KeyedObserverIndex
    {
        // Count allocator requests for the dense key index without ABI guesses.
        template <typename T> struct Allocator
        {
            using value_type = T;
            using propagate_on_container_move_assignment = std::true_type;
            std::size_t *bytes{};
            Allocator() noexcept = default;
            explicit Allocator(std::size_t *bytes_) noexcept : bytes(bytes_) {}
            template <typename U> Allocator(const Allocator<U> &other) noexcept : bytes(other.bytes) {}
            T *allocate(std::size_t count)
            {
                auto *memory = std::allocator<T>{}.allocate(count);
                if (bytes) { *bytes += count * sizeof(T); }
                return memory;
            }
            void deallocate(T *memory, std::size_t count) noexcept
            {
                if (bytes) { *bytes -= count * sizeof(T); }
                std::allocator<T>{}.deallocate(memory, count);
            }
            template <typename U> bool operator==(const Allocator<U> &other) const noexcept { return bytes == other.bytes; }
        };
        std::size_t allocated_bytes{0};
        struct Bucket : TSDataTracking
        {
            explicit Bucket(std::size_t &bytes_) noexcept : bytes(bytes_) { bytes += sizeof(Bucket); }
            ~Bucket() { bytes -= sizeof(Bucket); }
            std::size_t &bytes;
            std::size_t pins{0};
            bool attached{true};
        };
        struct ReleaseBucket
        {
            void operator()(Bucket *bucket) const noexcept
            {
                bucket->attached = false;
                if (bucket->pins == 0) { delete bucket; }
            }
        };
        using BucketOwner = std::unique_ptr<Bucket, ReleaseBucket>;
        struct Pin
        {
            explicit Pin(Bucket *bucket_) noexcept : bucket(bucket_) { ++bucket->pins; }
            Pin(const Pin &) = delete;
            Pin(Pin &&other) noexcept : bucket(std::exchange(other.bucket, nullptr)) {}
            ~Pin()
            {
                if (bucket && --bucket->pins == 0 && !bucket->attached) { delete bucket; }
            }
            Bucket *bucket;
        };
        using Entry = std::pair<Value, BucketOwner>;
        ankerl::unordered_dense::map<Value, BucketOwner, ValueHash, ValueEqual, Allocator<Entry>>
            keys{0, ValueHash{}, ValueEqual{}, Allocator<Entry>{&allocated_bytes}};
        ObserverListStorage<KeyedNotifiable> relays;
        std::size_t registrations{0};
        /** True while ``invalidate`` walks ``keys``: withdrawals leave keys in
            place so the walk never sees the map reshaped. */
        bool invalidating{false};

        template <typename F> void visit_relays(F &&fn)
        {
            ++relays.notify_depth;
            auto cleanup = make_scope_exit([&] {
                if (--relays.notify_depth == 0) { relays.compact(); }
            });
            const auto limit = relays.entries.size();
            for (std::size_t i = 0; i < limit; ++i)
                if (auto *entry = relays.entries[i]) { fn(*entry); }
        }
        void subscribe(const ValueView &key, Notifiable *observer)
        {
            auto it = keys.find(key);
            const bool inserted = it == keys.end();
            if (inserted)
                it = keys.emplace(Value{key}, BucketOwner{new Bucket{allocated_bytes}}).first;
            auto rollback = make_scope_exit([&] { if (inserted) { keys.erase(it); } });
            it->second->observers.subscribe(observer);
            ++registrations;
            rollback.release();
        }
        [[nodiscard]] bool contains(const ValueView &key, const Notifiable *observer) const noexcept
        {
            const auto it = keys.find(key);
            return it != keys.end() && it->second->observers.contains(observer);
        }
        /** Remove a registration, or a delivery still pending in an invalidation
            pass; false when ``observer`` is neither. */
        [[nodiscard]] bool withdraw(const ValueView &key, Notifiable *observer)
        {
            auto it = keys.find(key);
            if (it == keys.end() || !it->second->observers.contains(observer)) { return false; }
            it->second->observers.unsubscribe(observer);
            if (registrations != 0) { --registrations; }
            if (!invalidating && it->second->observers.empty()) { keys.erase(it); }
            return true;
        }
        [[nodiscard]] bool replace(const ValueView &key, Notifiable *observer, Notifiable *replacement) noexcept
        {
            auto it = keys.find(key);
            if (it == keys.end() || !it->second->observers.contains(observer)) { return false; }
            it->second->observers.replace(observer, replacement);
            return true;
        }
        void unsubscribe(const ValueView &key, Notifiable *observer)
        {
            const bool removed = withdraw(key, observer);
            assert(removed);
            static_cast<void>(removed);
        }
        void notify(const ValueView &key, DateTime time)
        {
            // A key change is relayed once, so an observer that throws must
            // not stop the others from hearing of it (hgraph#2175).
            FirstExceptionRecorder failure;
            // Resolve before callbacks: a callback can erase or rehash keys.
            auto it = keys.find(key);
            if (it != keys.end())
            {
                Pin pin{it->second.get()};
                if (time > pin.bucket->last_modified_time)
                {
                    pin.bucket->last_modified_time = time;
                    failure.capture([&] { pin.bucket->observers.notify_each(time); });
                }
            }
            visit_relays([&](KeyedNotifiable &relay) {
                failure.capture([&] { relay.key_modified(key, time); });
            });
            failure.rethrow_if_any();
        }
        void notify_all(DateTime time)
        {
            std::vector<Pin> snapshot;
            snapshot.reserve(keys.size());
            for (const auto &[key, bucket] : keys) { snapshot.emplace_back(bucket.get()); }
            for (const auto &pin : snapshot) { static_cast<void>(pin.bucket->record_modified(time)); }
            visit_relays([&](KeyedNotifiable &relay) { relay.keys_replaced(time); });
        }
        /** Runs on a spill already detached from its set (hgraph#2064): new
            registrations go elsewhere, so ``keys`` is walked in place and a
            callback can still withdraw a sibling's pending delivery. */
        void invalidate(const TSDataTracking *source) noexcept
        {
            invalidating = true;
            for (auto &[key, bucket] : keys) { bucket->observers.invalidate(source); }
            ++relays.notify_depth;
            const auto limit = relays.entries.size();
            for (std::size_t i = 0; i < limit; ++i)
            {
                auto *relay = relays.entries[i];
                if (relay == nullptr) { continue; }
                static_cast<void>(relays.remove(relay));
                relay->source_invalidated(source);
            }
            --relays.notify_depth;
            invalidating = false;
            keys.clear();
            registrations = 0;
            relays.clear_entries();
        }
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept
        {
            DynamicStorageMetrics result{sizeof(*this) + allocated_bytes, sizeof(*this) + allocated_bytes};
            result += relays.buffer_metrics();
            for (const auto &[key, bucket] : keys)
            {
                result += key.dynamic_storage_metrics();
                result += bucket->observers.dynamic_storage_metrics();
            }
            return result;
        }
        void clear() noexcept
        {
            for (auto &[key, bucket] : keys) { bucket->observers.clear(); }
            keys.clear();
            registrations = 0;
            relays.clear_entries();
        }
    };
}
#endif
