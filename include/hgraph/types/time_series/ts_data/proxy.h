#ifndef HGRAPH_CPP_TS_DATA_PROXY_H
#define HGRAPH_CPP_TS_DATA_PROXY_H

#include <hgraph/types/notifiable.h>
#include <hgraph/types/time_series/ts_data/dict_view.h>
#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/utils/slot_observer.h>
#include <hgraph/types/utils/value_slot_store.h>
#include <hgraph/types/value/value.h>

#include <ankerl/unordered_dense.h>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace hgraph
{
    class TSDProxy;

    struct TSDProxyValueOps
    {
        using BuildFn = void (*)(TSDProxy &, std::size_t, const TSDataView &, const TSDataView &,
                                 DateTime, const void *);
        using SourceIdentityMatchesFn = bool (*)(const TSDProxy &, std::size_t, const TSDataView &,
                                                 const TSDataView &, const void *);

        BuildFn build{nullptr};
        SourceIdentityMatchesFn source_identity_matches{nullptr};
    };

    /** Slot-event adapter that drives one proxy storage from its source TSD. */
    class TSDProxySlotSync final : public SlotObserver, public KeyedNotifiable
    {
      public:
        explicit TSDProxySlotSync(TSDProxy &owner) noexcept;
        TSDProxySlotSync(const TSDProxySlotSync &) = delete;
        TSDProxySlotSync &operator=(const TSDProxySlotSync &) = delete;
        TSDProxySlotSync(TSDProxySlotSync &&) = delete;
        TSDProxySlotSync &operator=(TSDProxySlotSync &&) = delete;
        ~TSDProxySlotSync() override;

        void on_capacity(std::size_t old_capacity, std::size_t new_capacity) override;
        void on_insert(std::size_t slot) override;
        void on_remove(std::size_t slot) override;
        void on_erase(std::size_t slot) override;
        void on_clear() override;
        void notify(DateTime modified_time) override;
        void keys_replaced(DateTime modified_time) override;
        void key_modified(const ValueView &key, DateTime modified_time) override;
        void source_invalidated(const TSDataTracking *source) noexcept override;

      private:
        TSDProxy *owner_{nullptr};
    };

    /**
     * Read-only proxy over a source ``TSD``.
     *
     * ``TSDProxy`` mirrors the source dictionary's key-set and stable slot ids,
     * but owns its value slots. A caller-provided static value-ops table
     * constructs each proxy value from the source child at the same slot and
     * may compare source identity for equal-time refreshes. Structural slot
     * callbacks construct and destroy the parallel value slots; source TSData
     * modification notification supplies the evaluation time used to materialise
     * added/removed proxy children.
     */
    /** How a proxy reacts to a LIVE source child recording a value tick.
        To-REF proxies materialise identities - a child value tick does not
        change them (StructureOnly). From-REF proxies hold links bound FROM
        child reference values - a retarget must re-run the builder
        (OnChildTick). */
    enum class TSDProxyChildRefresh : std::uint8_t
    {
        StructureOnly,
        OnChildTick,
        Invalidating,  // Internal guard while source invalidation is running.
    };

    class TSDProxy final
    {
      public:
        /**
         * Stack record of an operation that dispatches observer callbacks.
         * An observer may release this proxy (hgraph#2069): the destructor
         * marks every open record dead, and the operation and its cleanup
         * guards touch the proxy again only while ``alive()``. Records nest
         * and are restored in stack order by surviving frames.
         */
        class LifetimeProbe
        {
          public:
            explicit LifetimeProbe(TSDProxy &proxy) noexcept
                : proxy_(&proxy), outer_(proxy.lifetime_probes_)
            {
                proxy.lifetime_probes_ = this;
            }
            LifetimeProbe(const LifetimeProbe &) = delete;
            LifetimeProbe &operator=(const LifetimeProbe &) = delete;
            ~LifetimeProbe()
            {
                if (alive_) { proxy_->lifetime_probes_ = outer_; }
            }
            [[nodiscard]] bool alive() const noexcept { return alive_; }

          private:
            friend class TSDProxy;
            TSDProxy      *proxy_;
            LifetimeProbe *outer_;
            bool           alive_{true};
        };

        TSDProxy() noexcept;
        TSDProxy(const TSDProxy &) = delete;
        TSDProxy &operator=(const TSDProxy &) = delete;
        TSDProxy(TSDProxy &&) = delete;
        TSDProxy &operator=(TSDProxy &&) = delete;
        ~TSDProxy();

        /**
         * Bind this proxy storage to ``source``.
         *
         * ``self_type`` describes the proxy storage itself. ``element_type``
         * describes each constructed proxy value. ``value_ops->build`` is
         * called when a slot value first needs to be materialised.
         */
        void bind(TSRoleTypeRef     self_type,
                  TSRoleTypeRef     element_type,
                  const TSDDataView   &source,
                  const TSDProxyValueOps *value_ops,
                  const void          *builder_context,
                  DateTime        modified_time,
                  TSDProxyChildRefresh child_refresh = TSDProxyChildRefresh::StructureOnly);

        [[nodiscard]] TSDataView source_view() const noexcept;
        [[nodiscard]] bool source_available() const noexcept { return source_storage_.valid(); }
        [[nodiscard]] TSDDataView source_dict() const;
        [[nodiscard]] TSDataView source_child_at_slot(std::size_t slot) const;

        [[nodiscard]] TSDataTracking &tracking() noexcept;
        [[nodiscard]] const TSDataTracking &tracking() const noexcept;
        [[nodiscard]] TSDataTracking &key_set_tracking() noexcept;
        [[nodiscard]] const TSDataTracking &key_set_tracking() const noexcept;
        [[nodiscard]] bool has_child(std::size_t slot) const noexcept;
        [[nodiscard]] bool child_updated(std::size_t slot) const noexcept;
        [[nodiscard]] std::size_t next_modified_child(std::size_t previous, std::size_t limit = TS_DATA_NO_CHILD_ID) const;
        [[nodiscard]] bool slot_published(std::size_t slot) const;
        [[nodiscard]] const void *child_at_slot(std::size_t slot) const;
        [[nodiscard]] void *child_at_slot(std::size_t slot);
        [[nodiscard]] void *owned_child_memory(std::size_t slot) noexcept
        {
            return has_child(slot) ? values_.value_memory(slot) : nullptr;
        }

        /**
         * LAZY re-materialisation (single-threaded runtime): a key inserted
         * and value-written within ONE source mutation notifies observers at
         * insert time - the builder may run before the value lands, and the
         * once-per-time notification contract suppresses a second wake. Child
         * reads therefore re-run the builder when the source child recorded
         * after the slot was last built.
         */
        void refresh_stale_child(std::size_t slot) const;

        /** Ops hooks used by the proxy TSData binding. */
        void record_child_modified(std::size_t slot, DateTime modified_time);
        /** Diagnostic: entries in the awaiting-insert list, never more than
            twice the outstanding marks plus a small constant after a mark
            is set or a slot leaves. */
        [[nodiscard]] std::size_t awaiting_insert_records() const noexcept { return awaiting_slots_.size(); }
        /** Snapshot key of the slot being retired on resume, else null. */
        [[nodiscard]] const Value *retiring_key(std::size_t slot) const noexcept;
        /** Slot being retired on resume, else ``TS_DATA_NO_CHILD_ID``. */
        [[nodiscard]] std::size_t retiring_slot() const noexcept;
        [[nodiscard]] ValueView adapt_slot_key(std::size_t slot, const ValueView &source_key) const;
        void subscribe_slot_observer(SlotObserver *observer);
        void unsubscribe_slot_observer(SlotObserver *observer);

        [[nodiscard]] TSRoleTypeRef element_type() const noexcept { return element_type_; }
        [[nodiscard]] std::size_t child_capacity() const noexcept { return values_.slot_capacity(); }
        [[nodiscard]] bool source_identities_match() const;
        /** The inner proxy owns reconciliation while this source subscription is active. */
        [[nodiscard]] bool observes_source(const TSDataView &source) const noexcept;
        /** Preserve an observed source publication without resynchronising its slots. */
        bool refresh_observed_source(const TSDataView &source, DateTime modified_time);
        /** Stop observing and rebuilding while retaining the source-backed
         * structural surface for readers that still hold this proxy. */
        void suspend_source();
        void stop() noexcept;

      private:
        friend class TSDProxySlotSync;
        struct SourceChildNotifier;
        void subscribe_source_child(std::size_t slot);

        /** Source slot lifecycle callbacks, invoked by ``TSDProxySlotSync``. */
        void on_slot_capacity(std::size_t old_capacity, std::size_t new_capacity);
        void on_slot_inserted(std::size_t slot);
        void on_slot_removed(std::size_t slot);
        void on_slot_erased(std::size_t slot);
        void on_slots_cleared();
        void on_source_modified(DateTime modified_time);
        /** The source delivered a concrete time: every insert announced
            before it belongs to that cycle, so none is awaiting any longer. */
        void settle_awaiting_inserts(DateTime modified_time);
        void on_source_invalidated(const TSDataTracking *source) noexcept;
        /** Record a concrete time the source delivered; see ``AwaitingSourceTime``. */
        void adopt_source_time(DateTime modified_time) noexcept;

        void subscribe_source();
        void subscribe_source_children();
        void snapshot_suspended_slots(bool refresh = true);
        void suspend_after_failed_bind(bool keep_snapshot) noexcept;
        void reconcile_suspended_slots(DateTime modified_time);
        void unsubscribe_source(bool strict = true) noexcept;
        void sync_from_source(DateTime modified_time, bool force_modified);
        void construct_child_at_slot(std::size_t slot);
        bool retry_pending_child_at_slot(std::size_t slot, DateTime modified_time);
        [[nodiscard]] DateTime current_lifecycle_time(std::size_t slot) const;
        void refresh_child_at_slot(std::size_t slot, DateTime modified_time);
        void stamp_built(std::size_t slot, DateTime modified_time);
        void mark_modified(DateTime modified_time);
        void mark_structure_modified(DateTime modified_time);
        [[nodiscard]] bool has_constructed_children() const noexcept;
        [[nodiscard]] std::size_t next_updated_child(std::size_t previous) const noexcept;
        /** ``AwaitingSourceTime``: a fresh insert whose source has not yet
            delivered a concrete time since the slot callback. Reads expose the
            unbuilt child instead of building it at a missing or stale time.
            ``awaiting_slots_`` lists these slots so a delivery settles them in
            time proportional to the inserts it times. */
        enum PendingSlot : std::uint8_t { BuildPending = 1, RecheckPending = 2, AwaitingSourceTime = 4, AwaitingListed = 8 };
        [[nodiscard]] bool has_pending(std::size_t slot, PendingSlot flag) const noexcept;
        void clear_pending(std::size_t slot, std::uint8_t flags) noexcept;
        /** Drop every pending flag of ``slot`` (its source slot left). */
        void erase_pending(std::size_t slot) noexcept;
        void clear_all_pending() noexcept;
        void mark_awaiting(std::size_t slot);
        void compact_awaiting() noexcept;

        TSRoleTypeRef              self_type_{};
        TSRoleTypeRef              element_type_{};
        TSDProxySlotSync              source_sync_;
        TSDDataStorageRef             source_storage_{};
        const TSDProxyValueOps        *value_ops_{nullptr};
        const void                   *value_builder_context_{nullptr};
        ValueSlotStore                values_{};
        std::vector<DateTime>         built_times_{};
        ankerl::unordered_dense::map<std::size_t, std::uint8_t> pending_slots_{};
        std::vector<std::unique_ptr<SourceChildNotifier>> source_children_{};
        std::vector<std::size_t>      awaiting_slots_{};
        // Slots whose AwaitingSourceTime bit is set; awaiting_slots_ holds
        // each of them and at most about as many stale entries again.
        std::size_t                   awaiting_count_{0};
        LifetimeProbe                *lifetime_probes_{nullptr};
        DateTime                      updated_window_{MIN_DT};   // lazy delta-window roll
        // Newest concrete time the source delivered through a key relay or
        // root notification; part of the current lifecycle time.
        DateTime                      source_time_{MIN_DT};
        // The bitmap has no set bit in [updated_search_begin_, updated_search_next_).
        // Child records maintain this interval; window/structural changes discard it.
        mutable std::size_t            updated_search_begin_{TS_DATA_NO_CHILD_ID};
        mutable std::size_t            updated_search_next_{TS_DATA_NO_CHILD_ID};
        TSDProxyChildRefresh          child_refresh_{TSDProxyChildRefresh::StructureOnly};
        bool                          subscribed_{false};
        bool                          source_suspended_{false};
        bool                          structure_pending_{false};
        // Per-slot identity of each constructed child at suspension, so that
        // resume can retire or replace children whose source slot changed.
        struct SuspendedSlot
        {
            enum class State : std::uint8_t { None, Live, Removed };
            State state{State::None};
            bool  published{false};
            bool  erased{false};   // physically erased while suspended
            Value key{};
        };
        std::vector<SuspendedSlot>    suspended_slots_{};
        // Only mixed layouts and resume reconciliation need extra key state.
        // A same-layout proxy in normal operation pays no allocation for it.
        struct KeyState
        {
            SlotKeyAdapter adapter{};
            // Callbacks see this slot's snapshot key and removed state.
            std::size_t retiring_slot{TS_DATA_NO_CHILD_ID};
        };
        [[nodiscard]] KeyState &ensure_key_state();
        void notify_key(const ValueView &source_key, DateTime modified_time);
        std::unique_ptr<KeyState>     key_state_{};
        TSDataTracking                tracking_{};
        TSDataTracking                key_set_tracking_{};
        SlotObserverList              slot_observers_{};
    };

    /** Return the proxy role type for ``schema`` and ``element_type``. */
    [[nodiscard]] TSDataTypeRef tsd_proxy_data_type_for(const TSValueTypeMetaData &schema,
                                                        TSRoleTypeRef element_type,
                                                        ValueTypeRef key_binding);
    [[nodiscard]] TSOutputTypeRef tsd_proxy_output_type_for(const TSValueTypeMetaData &schema,
                                                            TSRoleTypeRef element_type,
                                                            ValueTypeRef key_binding);

    /** Clear interned proxy type contexts that borrow schema and role-record pointers. */
    void clear_tsd_proxy_contexts() noexcept;

    /** Bind a live proxy TSData view to a source dictionary. */
    void bind_tsd_proxy(const TSDataView       &proxy,
                        const TSDDataView      &source,
                        const TSDProxyValueOps *value_ops,
                        const void             *builder_context,
                        DateTime           modified_time,
                        TSDProxyChildRefresh    child_refresh = TSDProxyChildRefresh::StructureOnly);
}  // namespace hgraph

#endif  // HGRAPH_CPP_TS_DATA_PROXY_H
