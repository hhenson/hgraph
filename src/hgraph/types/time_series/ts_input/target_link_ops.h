#ifndef HGRAPH_CPP_TS_INPUT_TARGET_LINK_OPS_H
#define HGRAPH_CPP_TS_INPUT_TARGET_LINK_OPS_H

#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/utils/memory_utils.h>
#include <hgraph/types/value/container_ops.h>

#include <cstddef>
#include <utility>

namespace hgraph::detail
{
    /** First link supplying the view's slots, following any dictionary value proxies. */
    [[nodiscard]] const TSInputTargetLinkStorage *slot_source_link(const TSDataView &data) noexcept;

    // A move or sample affects the whole binding. Ordinary producer ticks
    // still use the subscriptions of the individual active paths.
    [[nodiscard]] inline bool target_link_has_active_path(const TSInputTargetLinkStorage *link) noexcept
    {
        const auto *root = link != nullptr ? link->state()->active_root() : nullptr;
        return root != nullptr && root->has_any_active();
    }

    /**
     * Re-point every link following ``endpoint`` at it after the endpoint's
     * storage moved from ``previous`` (a slot-store relocation or a move
     * assignment). The follower registrations travel with the moved list;
     * each follower's back-pointer and bound route still name the moved-from
     * storage, so a later unfollow would remove from the wrong (now empty)
     * list and a later producer move would read the old route (hgraph#2060).
     */
    inline void repoint_followers(const TSInputTargetLinkStorage &previous,
                                  TSInputTargetLinkStorage &endpoint) noexcept
    {
        endpoint.structural_ops().followers_list(endpoint).for_each([&](SlotObserver *observer) {
            static_cast<TSInputTargetEndpointFollower *>(observer)->endpoint_relocated(previous, endpoint);
        });
    }

    /** Carry one producer change to every follower of an endpoint (P3). */
    inline void tell_followers(const SlotObserverList &followers, TSInputTargetLinkProducerMove &move)
    {
        followers.for_each([&](SlotObserver *observer) {
            static_cast<TSInputTargetEndpointFollower *>(observer)->producer_changed(move);
        });
    }

    /** Release every follower of an endpoint that ends (P7). */
    inline void retire_followers(const SlotObserverList &followers) noexcept
    {
        followers.for_each([](SlotObserver *observer) {
            static_cast<TSInputTargetEndpointFollower *>(observer)->endpoint_expired();
        });
    }

    /** The link behind a follower-list entry; null for a path that crosses the endpoint. */
    [[nodiscard]] inline TSInputTargetLinkStorage *follower_link(SlotObserver *observer) noexcept
    {
        return static_cast<TSInputTargetEndpointFollower *>(observer)->link();
    }

    struct TSInputTargetLinkIndexedAccess;
    struct TSInputTargetLinkSlotAccess;

    struct TSInputTargetLinkContext
    {
        const TSValueTypeMetaData *schema{nullptr};
        TypeRole                   storage_role{TypeRole::Input};
        std::size_t                storage_offset{0};
        const TSInputTargetLinkStorageAccessOps *storage_access{
            &target_link_storage_access_for(TSTypeKind::TS)};
        const TSDataLayout        *active_layout{nullptr};
        const TSDataOps           *active_ops{nullptr};
        const TSInputTargetLinkSlotAccess *slot_access{nullptr};
        const TSInputTargetLinkIndexedAccess *indexed_access{nullptr};
        IndexedValueOps delta_ops{};
        TSRoleTypeRef link_type{};
    };

    using TSInputTargetLinkContextStorage =
        MemoryUtils::ErasedOwner<MemoryUtils::HeapOnlyStoragePolicy>;

    /**
     * Exact erased ownership plus the stable results published by a target-
     * link context. The concrete storage plan owns destruction; consumers do
     * not recover results by downcasting the erased payload.
     */
    struct TSInputTargetLinkContextOwner
    {
        TSInputTargetLinkContextStorage storage;
        const TSInputTargetLinkContext *context_result;
        const TSDataOps                 *ops_result;

        TSInputTargetLinkContextOwner(TSInputTargetLinkContextStorage storage_,
                                      const TSInputTargetLinkContext &context_,
                                      const TSDataOps &ops_)
            : storage(std::move(storage_)), context_result(&context_), ops_result(&ops_)
        {}

        TSInputTargetLinkContextOwner(const TSInputTargetLinkContextOwner &) = delete;
        TSInputTargetLinkContextOwner &operator=(const TSInputTargetLinkContextOwner &) = delete;
        TSInputTargetLinkContextOwner(TSInputTargetLinkContextOwner &&) noexcept = default;
        TSInputTargetLinkContextOwner &operator=(TSInputTargetLinkContextOwner &&) noexcept = default;

        [[nodiscard]] const TSInputTargetLinkContext &context() const noexcept { return *context_result; }
        [[nodiscard]] const TSDataOps &ops() const noexcept { return *ops_result; }
    };

    using TSInputTargetLinkContextBuilder = TSInputTargetLinkContextOwner (*)(
        const TSValueTypeMetaData &schema,
        const MemoryUtils::StoragePlan &root_plan,
        std::size_t storage_offset,
        const TSDataLayout &regular_layout,
        TypeRole storage_role);

    [[nodiscard]] const TSInputTargetLinkStorage *target_link_storage_at(
        const TSInputTargetLinkContext &context,
        const void *memory) noexcept;
    [[nodiscard]] TSInputTargetLinkStorage *target_link_storage_at(
        const TSInputTargetLinkContext &context,
        void *memory) noexcept;

    [[nodiscard]] const TSInputTargetLinkContext *target_link_context_for_ops(const TSDataOps *ops) noexcept;
    [[nodiscard]] const TSInputTargetLinkContextBuilder &target_link_context_builder_for(TSTypeKind kind);
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_INPUT_TARGET_LINK_OPS_H
