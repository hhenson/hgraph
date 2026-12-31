#ifndef HGRAPH_CPP_TS_DATA_DEFERRED_PUBLISH_H
#define HGRAPH_CPP_TS_DATA_DEFERRED_PUBLISH_H

#include <hgraph/types/time_series/ts_data/types.h>

#include <cstddef>
#include <memory>
#include <unordered_map>
#include <vector>

namespace hgraph::detail
{
    /**
     * Thread-local deferral scope active while a non-Nested node with a
     * TSS- or TSD-bearing owned output runs its evaluation callback.
     *
     * Defers observer notifications (and TSD key-set notifications) on the
     * evaluating node's owned output tree until the evaluation callback ends,
     * so writes that cancel out to an empty net delta rewind
     * their clocks and never wake downstream subscribers or schedule nodes.
     */
    class DeferredTSDNotificationScope
    {
      public:
        using FlushKeySetFn = void (*)(void *storage, DateTime evaluation_time);

        DeferredTSDNotificationScope(const void *owner_node_data, DateTime evaluation_time) noexcept;
        ~DeferredTSDNotificationScope() noexcept;

        DeferredTSDNotificationScope(const DeferredTSDNotificationScope &)            = delete;
        DeferredTSDNotificationScope &operator=(const DeferredTSDNotificationScope &) = delete;
        DeferredTSDNotificationScope(DeferredTSDNotificationScope &&)                 = delete;
        DeferredTSDNotificationScope &operator=(DeferredTSDNotificationScope &&)      = delete;

        /** Also defer notifications on an additional owning node's output tree
            (used when a nested-boundary writer forwards writes into an
            enclosing switch_/map_ output). */
        void add_forwarded_output(TSOutput &output);

        /** A nested child can stamp or rewind the producer without a write on the link. */
        static void sync_modified_writer(const TSDataTracking &producer, DateTime modified_time);
        static void sync_cancelled_writer(const TSDataTracking &producer, DateTime modified_time);

        /** Flush all surviving notifications explicitly (idempotent; also called on destruction). */
        void flush();

        /** True when ``owner_tracking`` belongs to the currently deferred output
            tree and ``evaluation_time`` matches this scope's evaluation time. */
        [[nodiscard]] static bool is_deferring(const TSDataTracking &owner_tracking,
                                               DateTime evaluation_time) noexcept;

        /** True when ``tracking`` belongs to the currently deferred output tree
            and ``modified_time`` matches this scope's evaluation time; records
            ``tracking`` for end-of-evaluation flush when true. */
        [[nodiscard]] static bool try_defer_tracking(TSDataTracking &tracking, DateTime modified_time);

        /** True when ``owner_tracking`` belongs to the currently deferred output
            tree and ``modified_time`` matches this scope's evaluation time;
            records ``target_tracking`` (which may be an auxiliary tracker such
            as a target-link key-set tracker) for end-of-evaluation flush. */
        [[nodiscard]] static bool try_defer_tracking_for_owner(const TSDataTracking &owner_tracking,
                                                               TSDataTracking       &target_tracking,
                                                               DateTime              modified_time);

        /** True when ``owner_tracking`` belongs to the currently deferred output
            tree and ``modified_time`` matches this scope's evaluation time;
            records a TSD key-set flush callback when true. */
        [[nodiscard]] static bool try_defer_tsd_key_set(const TSDataTracking &owner_tracking,
                                                        void *storage,
                                                        FlushKeySetFn flush_fn,
                                                        DateTime modified_time);

        /** True when an open scope will still publish the key-set edits of ``storage``. */
        [[nodiscard]] static bool will_flush_key_set(const void *storage, DateTime modified_time) noexcept;

        /** True when an open scope will still publish the edits of
            ``tracking``, to an observer that joined after them too. A write
            that nothing observed is not recorded, so ``first_observer``
            records it here. */
        [[nodiscard]] static bool will_flush_tracking(TSDataTracking &tracking, DateTime modified_time,
                                                      bool first_observer);

        /** Tombstone any pending deferred entry referencing ``tracking`` or
            ``storage`` before the object is invalidated or destroyed. */
        static void cancel_tracking(const TSDataTracking *tracking) noexcept;
        static void cancel_tsd_storage(const void *storage) noexcept;

      private:
        struct KeySetEntry
        {
            void         *storage{nullptr};
            FlushKeySetFn flush_fn{nullptr};
        };

        [[nodiscard]] bool matches_owner_node(const void *node_data) const noexcept;
        [[nodiscard]] bool owns_tracking(const TSDataTracking &tracking) const noexcept;
        void               add_owner_node(const void *owner_node_data);
        [[nodiscard]] bool records_tracking(const TSDataTracking *tracking) const noexcept;
        [[nodiscard]] bool records_key_set(const void *storage) const noexcept;
        void               record_tracking(TSDataTracking *tracking);
        void               record_key_set(void *storage, FlushKeySetFn flush_fn);
        void               unlink() noexcept;

        static constexpr std::size_t inline_capacity = 4;
        static constexpr std::size_t inline_position = static_cast<std::size_t>(-1);

        /** Each recorded object and its position in the overflow list, or
            ``inline_position``. Cancelling one entry looks it up here: it
            never walks the list, which holds every collection the
            evaluation has written (hgraph#2370). */
        using RecordedPositions = std::unordered_map<const void *, std::size_t>;

        const void                   *owner_nodes_[inline_capacity]{};
        std::size_t                   owner_node_count_{0};
        std::vector<const void *>     overflow_owner_nodes_{};
        DateTime                      evaluation_time_{MIN_DT};
        TSOutput                     *forwarded_output_{nullptr};
        DeferredTSDNotificationScope *previous_{nullptr};
        bool                          linked_{false};
        bool                          flushed_{false};

        TSDataTracking               *inline_trackings_[inline_capacity]{};
        std::size_t                   inline_tracking_count_{0};
        std::vector<TSDataTracking *> overflow_trackings_{};
        std::unique_ptr<RecordedPositions> seen_trackings_{};

        KeySetEntry              inline_key_sets_[inline_capacity]{};
        std::size_t              inline_key_set_count_{0};
        std::vector<KeySetEntry> overflow_key_sets_{};
        std::unique_ptr<RecordedPositions> seen_key_sets_{};
    };
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_DATA_DEFERRED_PUBLISH_H
