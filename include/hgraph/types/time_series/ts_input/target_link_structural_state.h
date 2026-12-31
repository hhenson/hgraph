#ifndef HGRAPH_CPP_TS_INPUT_TARGET_LINK_STRUCTURAL_STATE_H
#define HGRAPH_CPP_TS_INPUT_TARGET_LINK_STRUCTURAL_STATE_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/storage_metrics.h>
#include <hgraph/types/temporal.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/utils/memory_utils.h>
#include <hgraph/types/utils/slot_observer.h>

#include <unordered_map>

namespace hgraph::detail
{
    struct TSInputTargetLinkStorage;

    /**
     * One producer transition, carried from the moved endpoint to every link
     * that shows its producer (P3, P4). The prior-publication cache lets
     * followers that shared one prior producer answer the membership test
     * once.
     */
    struct TSInputTargetLinkProducerMove
    {
        DateTime time{MIN_DT};
        std::unordered_map<const TSDataTracking *, bool> prior_publications{};
    };

    /**
     * An entry of an endpoint's follower list: what the endpoint tells the
     * links and paths that read through it when its producer changes (P3).
     */
    struct HGRAPH_CLASS_EXPORT TSInputTargetEndpointFollower : SlotObserver
    {
        void on_capacity(std::size_t, std::size_t) final {}
        void on_insert(std::size_t) final {}
        void on_remove(std::size_t) final {}
        void on_erase(std::size_t) final {}
        void on_clear() final {}

        virtual void producer_changed(TSInputTargetLinkProducerMove &move) = 0;
        /** The endpoint leaves the producer that it showed. ``withdrawn``: this
            withdraws a value, or a clear of this cycle. Called before
            ``producer_changed``, also by a stopped endpoint. A live follower
            learns the same from its own subscription. */
        virtual void producer_left(bool withdrawn) noexcept { static_cast<void>(withdrawn); }
        /** The endpoint ends, or its content is replaced; the follower leaves its list. */
        virtual void endpoint_expired() noexcept = 0;
        /** The endpoint's storage moved; the registration moved with its list. */
        virtual void endpoint_relocated(const TSInputTargetLinkStorage &previous,
                                        TSInputTargetLinkStorage &endpoint) noexcept = 0;
        /** The link that follows, or null for a path that crosses the endpoint. */
        [[nodiscard]] virtual TSInputTargetLinkStorage *link() noexcept { return nullptr; }
    };

    /**
     * Registration of one link in the follower list of the endpoint it
     * follows. Both keyed and non-keyed links embed one of these, so a
     * followed endpoint of either kind re-points a follower of either kind
     * through the follower's structural-ops ``adopt_producer``.
     */
    struct HGRAPH_CLASS_EXPORT TSInputTargetLinkFollower final : TSInputTargetEndpointFollower
    {
        explicit TSInputTargetLinkFollower(TSInputTargetLinkStorage &link) noexcept : owner(link) {}
        void producer_changed(TSInputTargetLinkProducerMove &move) override;
        void endpoint_expired() noexcept override;
        void endpoint_relocated(const TSInputTargetLinkStorage &previous,
                                TSInputTargetLinkStorage &endpoint) noexcept override;
        [[nodiscard]] TSInputTargetLinkStorage *link() noexcept override { return &owner; }

        TSInputTargetLinkStorage &owner;
    };

    /**
     * Passive type-erased contract for target-link structural state.
     *
     * The selected ops table is immutable for a planned storage object and is
     * always non-null. Non-structural links bind the canonical no-op table;
     * TSS/TSD links bind the concrete structural implementation without
     * exposing that representation to the semantic target-link owner.
     */
    struct HGRAPH_CLASS_EXPORT TSInputTargetLinkStructuralOps
    {
        bool supports_structural{false};
        /** Non-keyed links record a producer and a follower list too (P1,
            hgraph#1936); keyed kinds set both flags. */
        bool supports_forwarding{false};

        const TSOutputHandle &(*producer)(const TSInputTargetLinkStorage &owner) noexcept;
        void (*attach_endpoint)(TSInputTargetLinkStorage &owner);
        void (*detach_endpoint)(TSInputTargetLinkStorage &owner) noexcept;
        /** Re-point this link and everything that follows it (P3). */
        void (*adopt_producer)(TSInputTargetLinkStorage &owner,
                               TSInputTargetLinkProducerMove &move);
        /** The link this one follows, or null (P1). */
        TSInputTargetLinkStorage *(*followed_endpoint)(TSInputTargetLinkStorage &owner) noexcept;
        /** Re-point this link's own followed-endpoint back-pointer after the
            endpoint it follows moves (a slot-store move); the registration
            itself travels with the endpoint's follower list. */
        void (*repoint_followed)(TSInputTargetLinkStorage &owner, TSInputTargetLinkStorage *endpoint) noexcept;
        /** The list of links that follow this one; never null. */
        SlotObserverList &(*followers_list)(TSInputTargetLinkStorage &owner) noexcept;
        void (*producer_changed)(TSInputTargetLinkStorage &owner, DateTime time);
        void (*expire_followers)(TSInputTargetLinkStorage &owner) noexcept;
        void (*clear_transition)(TSInputTargetLinkStorage &owner) noexcept;
        void (*subscribe_key_set_tracking)(TSInputTargetLinkStorage &owner);
        void (*subscribe_slot_observers)(TSInputTargetLinkStorage &owner);
        void (*publish_sampled_transition)(TSInputTargetLinkStorage &owner,
                                           DateTime modified_time, bool sampled);
        bool (*cancel_transition)(TSInputTargetLinkStorage &owner, DateTime time);
        void (*detach_target)(TSInputTargetLinkStorage &owner,
                              bool retain_structural_target,
                              DateTime modified_time);
        void (*unbind_noexcept)(TSInputTargetLinkStorage &owner) noexcept;
        void (*source_invalidated)(TSInputTargetLinkStorage &owner, const TSDataTracking *source) noexcept;

        void (*add_slot_observer)(TSInputTargetLinkStorage &owner,
                                  SlotObserver *observer);
        void (*remove_slot_observer)(TSInputTargetLinkStorage &owner,
                                     SlotObserver *observer);

        const TSDataTracking &(*key_set_tracking)(TSInputTargetLinkStorage &owner);
        TSDataTracking &(*mutable_key_set_tracking)(TSInputTargetLinkStorage &owner);
        void (*record_key_set_modified)(TSInputTargetLinkStorage &owner,
                                        DateTime modified_time);
        void (*key_set_source_invalidated)(TSInputTargetLinkStorage &owner,
                                           const TSDataTracking *source) noexcept;

        const TSOutputHandle &(*previous_target_output)(const TSInputTargetLinkStorage &owner) noexcept;
        TSDataView (*previous_target_view)(const TSInputTargetLinkStorage &owner) noexcept;
        bool (*transition_active)(const TSInputTargetLinkStorage &owner) noexcept;
        bool (*sampled_transition)(const TSInputTargetLinkStorage &owner) noexcept;
        DateTime (*transition_time)(const TSInputTargetLinkStorage &owner) noexcept;
        DynamicStorageMetrics (*dynamic_storage_metrics)(
            const TSInputTargetLinkStorage &owner) noexcept;

        void (*before_move_assignment_source)(TSInputTargetLinkStorage &owner) noexcept;
        void (*resubscribe_after_move_assignment)(TSInputTargetLinkStorage &owner) noexcept;
        /** Cold checkpoint operations must neither allocate during capture nor notify during import. */
        DateTime (*checkpoint_key_set_time)(const TSInputTargetLinkStorage &owner);
        void (*restore_key_set_time)(TSInputTargetLinkStorage &owner, DateTime time);
    };

    /** Raw-storage access selected alongside the storage plan. */
    struct HGRAPH_CLASS_EXPORT TSInputTargetLinkStorageAccessOps
    {
        const TSInputTargetLinkStorage *(*get_const)(const void *memory) noexcept;
        TSInputTargetLinkStorage *(*get_mutable)(void *memory) noexcept;
    };

    /** Canonical no-op structural table used by default and moved-from owners. */
    [[nodiscard]] HGRAPH_EXPORT const TSInputTargetLinkStructuralOps &
    target_link_no_structural_ops() noexcept;

    /** Non-keyed forwarding table: producer, follower list and move record
        (hgraph#1936). */
    [[nodiscard]] HGRAPH_EXPORT const TSInputTargetLinkStructuralOps &
    target_link_forwarding_ops() noexcept;

    /** Wiring-time storage plan selected from immutable schema metadata. */
    [[nodiscard]] HGRAPH_EXPORT const MemoryUtils::StoragePlan &
    target_link_storage_plan_for(TSTypeKind kind) noexcept;

    /** Raw-storage caster paired with ``target_link_storage_plan_for``. */
    [[nodiscard]] HGRAPH_EXPORT const TSInputTargetLinkStorageAccessOps &
    target_link_storage_access_for(TSTypeKind kind) noexcept;
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_INPUT_TARGET_LINK_STRUCTURAL_STATE_H
