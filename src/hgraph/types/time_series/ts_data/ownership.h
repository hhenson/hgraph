#ifndef HGRAPH_CPP_TS_DATA_OWNERSHIP_H
#define HGRAPH_CPP_TS_DATA_OWNERSHIP_H

#include <hgraph/types/time_series/ts_data/types.h>

#include <cstddef>

namespace hgraph { struct SlotObserver; }

namespace hgraph::detail
{
    struct TSDataOwnedChild
    {
        TSRoleTypeRef type{};
        void            *data{nullptr};
        std::size_t      parent_child_id{TS_DATA_NO_CHILD_ID};
        bool             attach_parent{true};
        bool             retained_after_removal{false};
    };

    /**
     * How an owning representation exposes the endpoints it owns to the
     * lifecycle walkers below (attach parents, stop, invalidate, metrics).
     *
     * ``child_count`` is the size of the owner's child ORDINAL SPACE, not the
     * number of children: an ordinal may be vacant, and ``child_at`` answers a
     * vacant ordinal with an empty child, which every walker skips. A child
     * whose identity is not its ordinal reports it in ``parent_child_id``.
     *
     * Both operations are O(1). Every walker visits the whole space, so an
     * ``child_at`` that searched for the n-th occupied entry would make start,
     * stop and teardown of a keyed collection quadratic in its size. Keyed
     * owners therefore use their slot bank as the ordinal space.
     */
    struct TSDataOwnershipOps
    {
        using child_count_fn = std::size_t (*)(const void *context, const void *memory) noexcept;
        using child_at_fn = TSDataOwnedChild (*)(const void *context, void *memory, std::size_t index) noexcept;
        using stop_fn = void (*)(const void *context, void *memory) noexcept;
        using auxiliary_metrics_fn = DynamicStorageMetrics (*)(
            const void *context, const void *memory) noexcept;

        child_count_fn child_count = [](const void *, const void *) noexcept { return std::size_t{0}; };
        child_at_fn child_at = [](const void *, void *, std::size_t) noexcept { return TSDataOwnedChild{}; };
        stop_fn        stop{nullptr};
        auxiliary_metrics_fn auxiliary_dynamic_storage{nullptr};
        /** Logical lifetime of a child slot; storage may remain allocated after expiry.
            A live slot answers true at any time, and no removal cycle is current
            at ``MAX_DT``: asked at ``MAX_DT`` it answers whether the slot is live. */
        bool (*child_alive_at)(const void *, const void *, std::size_t, DateTime) noexcept =
            [](const void *, const void *, std::size_t, DateTime) noexcept { return true; };
        /** The parent link that bounds this endpoint's lifetime, when it is not
            its tracking's parent. A projection over another endpoint's storage
            (a dictionary's key set) keeps an unattached tracking parent, so its
            notifications stay its own, and names the owner's parent here so a
            liveness walk reaches the slots enclosing the owner. Null: the
            tracking parent. */
        TSParentLink (*lifetime_parent)(const void *context, const void *memory) noexcept = nullptr;
        /** Discard this owner's dynamic membership after invalidating its children.
            Fixed shapes and borrowed projections keep their storage topology.
            Returns false when a deferred clear cancels a same-evaluation write
            on an owner that was not valid before this evaluation. */
        bool (*discard_contents)(const void *, void *, DateTime, bool publish_replacement) = nullptr;
        /** Some leaves retain private history across standalone invalidation.
            A replacement may require their next delta to start a new history.
            A growing list's cut positions and a stopped link's route are such
            history: neither may return after the replacement. */
        void (*discard_child_history)(const void *, void *, DateTime now, bool publish_replacement) = nullptr;
        /** Reconstruct pre-cycle published membership on a restored scratch clone
            before running ``invalidate_replaced_value`` for a retired child checkpoint. */
        void (*prepare_retired_clone)(const void *, const void *source, void *scratch, DateTime cycle_time) = nullptr;
        /** Undo a child's current-cycle modification mark after same-cycle cancellation;
            returns true when this owner also rewound its own modification clock. */
        bool (*cancel_child_modified)(const void *context, void *memory, std::size_t child_id,
                                      DateTime modified_time) = nullptr;
    };

    /** Update a live child's contribution to its owner without advancing the
        owner's clock or notifying observers. Returns false for expired slots. */
    [[nodiscard]] bool record_live_child_modified(const TSDataOps &table, void *memory,
                                                   std::size_t child_id, DateTime time);
    /** Advance the owner and propagate an already recorded child edit. */
    void publish_recorded_child_modified(const TSDataOps &table, void *memory, DateTime time);

    /** Observe the live child positions of an owned growing list. Callbacks see
        constructed children on insertion and detach on logical truncation,
        including a same-cycle revival of retained storage. Removal is teardown
        and callbacks must not throw. */
    void subscribe_dynamic_list_slots(const TSDataView &list, SlotObserver *observer);
    void unsubscribe_dynamic_list_slots(const TSDataView &list, SlotObserver *observer) noexcept;
    /** Withdraw a replaced value and discard the history its owned leaves retain. */
    void invalidate_replaced_value(const TSDataView &view, DateTime now, bool publish_replacement = false);
    /** Align a restored scratch clone with ``source``'s pre-cycle published state for
        same-cycle retired-child checkpoint normalization without mutating ``source``. */
    void prepare_retired_clone(const TSDataView &source, const TSDataView &scratch, DateTime cycle_time);
    /** Follow a projection's lifetime independently of its notification parent. */
    [[nodiscard]] TSParentLink lifetime_parent(const TSDataView &endpoint) noexcept;
    [[nodiscard]] bool ts_data_alive_at(TSDataView endpoint, DateTime time) noexcept;
    [[nodiscard]] bool enclosing_slots_alive(TSParentLink parent, DateTime time) noexcept;
    /** Whether every container slot above ``endpoint`` is alive at ``time``: the
        endpoint's own container nesting, never a link it follows. */
    [[nodiscard]] bool ts_data_enclosing_slots_alive(const TSDataView &endpoint, DateTime time) noexcept;
    void attach_owned_ts_data_parents(TSDataView root);
    void attach_owned_ts_data_parent(TSDataView child, const TSDataView &parent, std::size_t child_id);
    void stop_owned_ts_data_tree(TSDataView root) noexcept;
    void invalidate_owned_ts_data_tree(TSDataView root) noexcept;
    /** Auxiliary heap storage reachable through an owned endpoint tree. */
    [[nodiscard]] DynamicStorageMetrics owned_ts_data_auxiliary_dynamic_storage(
        TSDataView root) noexcept;
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_DATA_OWNERSHIP_H
