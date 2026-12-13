#pragma once

#include <hgraph/types/time_series/ts_data/base_view.h>
#include <hgraph/types/value/container_ops.h>
#include <hgraph/types/value/compact_storage.h>

namespace hgraph::ts_data_detail
{
    // One per interned producer layout. All three surfaces borrow the same
    // producer address. Only the immutable empty removal set lives here.
    struct CurrentDeltaProjection
    {
        using IndexKey = const std::int64_t &(*)(const void *, const void *, std::size_t);
        using ListSize = const std::int64_t *(*)(const void *);

        void bind_bundle(TSRoleTypeRef producer);
        void bind_set(TSRoleTypeRef producer);
        void bind_dict(TSRoleTypeRef producer);
        void bind_list(TSRoleTypeRef producer, IndexKey key, ListSize size = nullptr);

        [[nodiscard]] ValueView view(const void *memory) const { return {binding, memory}; }

      private:
        friend struct CurrentDeltaOps;
        TSRoleTypeRef producer_type{};
        IndexedValueOps bundle_ops{};
        MapValueOps map_ops{};
        SetValueOps keys_ops{};
        ValueTypeRef binding{}, map_binding{}, keys_binding{};
        ValueTypeRef owner{}, map_owner{}, keys_owner{}, key_type{};
        SetStorage empty_removed{};
        IndexKey index_key{};
        ListSize list_size{};
    };
}
