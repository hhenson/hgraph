#pragma once

#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/value/value_builder.h>

namespace hgraph::detail
{
    // Builders consume bytes under their own plan. A Value may choose an
    // external owning representation instead of that graph-local plan.
    inline void insert_projected_key(SetBuilder &builder, ValueTypeRef binding, const ValueView &key)
    {
        ConvertedKeyView converted;
        if (!try_convert_key_for_lookup(converted, binding, key))
            throw std::invalid_argument("cannot represent projected set element");
        builder.insert_copy(converted.view.data());
    }

    inline void set_projected_item(MapBuilder &builder, ValueTypeRef key_type, ValueTypeRef value_type,
                                   const ValueView &key, const ValueView &value)
    {
        ConvertedKeyView converted;
        if (!try_convert_key_for_lookup(converted, key_type, key))
            throw std::invalid_argument("cannot represent projected map key");
        const auto *key_data = converted.view.data();
        if (!value.has_value()) { builder.set_item_unset(key_data); return; }
        if (value.binding() == value_type) { builder.set_item_copy(key_data, value.data()); return; }

        const auto &source_ops = value.binding().ops_ref();
        if (source_ops.owning_type(value.binding()) == value_type)
        {
            auto owner = Value::storage_type::owning_constructed(*value_type.record(), [&](void *dst) {
                source_ops.copy_construct_view(value_type, dst, value.data());
            });
            builder.set_item_copy(key_data, owner.data());
            return;
        }
        const auto concrete = value.concrete();
        if (!concrete.has_value() || (concrete.schema()->is_indirect() && !value_type.schema()->is_indirect()))
        {
            // An unset handle has no plain payload. Preserve the key without
            // fabricating a default child.
            builder.set_item_unset(key_data);
            return;
        }
        Value::storage_type stored{*value_type.record()};
        if (!concrete.schema()->is_indirect())
        {
            value_type.ops_ref().copy_assign_from(value_type, stored.data(), concrete.binding(), concrete.data());
        }
        builder.set_item_copy(key_data, stored.data());
    }
}  // namespace hgraph::detail
