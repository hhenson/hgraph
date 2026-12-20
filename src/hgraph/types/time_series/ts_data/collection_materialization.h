#pragma once

#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_data/window_view.h>
#include <hgraph/types/value/bundle_builder.h>
#include <hgraph/types/value/value_builder.h>

namespace hgraph::detail
{
    inline bool dictionary_child_has_public_delta(const TSDataView &child, DateTime time)
    {
        if (child.ops().kind != TSTypeKind::TSW) { return true; }

        // Quiet expiry and sampled history still participate in canonical capture.
        const auto window = child.as_window();
        return window.delta_value(time).has_value() || window.cleared(time);
    }

    // A forwarding child can select its representation at read time. Use
    // its typed accessors for both live and sampled reads. Ordinary slots
    // retain the physical handle so a borrowed view still owns no payload.
    template <bool Live>
    inline ValueView dictionary_child_view(const TSDataView &child)
    {
        const auto &ops = child.ops();
        if constexpr (Live)
        {
            if (!child.has_current_value()) { return ValueView{child.layout().value_binding, nullptr}; }
            if (ops.value_view_impl != nullptr) { return child.value(); }
            return ValueView{child.layout().value_binding, ops.value_memory_impl(ops.context, child.data())};
        }
        else
        {
            // A dictionary carries the full window change for each published child.
            if (ops.kind == TSTypeKind::TSW)
            {
                const auto &window = static_cast<const TSWDataOps &>(ops);
                return window.change_view_impl(ops.context, child.data(), child.tracking().last_modified_time, false);
            }
            if (ops.delta_view_impl != nullptr) { return child.delta_value(child.tracking().last_modified_time); }
            return ValueView{child.layout().delta_binding, ops.delta_memory_impl(ops.context, child.data())};
        }
    }

    // The schema check at the replacement boundary proves compatibility,
    // except that an empty handle has no plain key. Reject those before
    // touching the target or moving any entry out of the source.
    // Inspect the declared key type. An empty collection need not supply
    // an element binding for index zero.
    inline void validate_replacement_keys(const ValueTypeMetaData *source, const ValueTypeMetaData *target,
                                          Range<ValueView> keys)
    {
        if (!source->is_indirect() || target->is_indirect()) { return; }
        for (const auto key : keys)
        {
            const auto concrete = key.concrete();
            if (!concrete.has_value() || concrete.schema()->is_indirect())
                throw std::invalid_argument("cannot replace a plain collection with an unset indirect key");
        }
    }

    // Builders consume bytes under their own plan. A Value may choose an
    // external owning representation instead of that graph-local plan.
    inline void insert_projected_key(SetBuilder &builder, ValueTypeRef binding, const ValueView &key)
    {
        ConvertedKeyView converted;
        if (!try_convert_key_for_lookup(converted, binding, key))
            throw std::invalid_argument("cannot represent projected set element");
        builder.insert_copy(converted.view.data());
    }

    inline void set_projected_item(MapBuilder &, ValueTypeRef, ValueTypeRef, const ValueView &, const ValueView &,
                                   const TSValueTypeMetaData *);

    // A borrowed child keeps its physical TS layout. When the consumer's
    // owning value or delta has different scalar wrappers, assemble it
    // recursively with the child bindings from the destination plan.
    inline bool assign_projected_value(ValueTypeRef target, void *dst, const ValueView &source,
                                       const TSValueTypeMetaData *series)
    {
        if (!source.has_value()) { return false; }
        if (value_owning_type(source.binding()) == target)
        {
            source.binding().ops_ref().copy_assign_view(target, dst, source.data());
            return true;
        }
        const auto value = source.concrete();
        const auto *schema = target.schema();
        if (!value.has_value() || value.schema()->is_indirect())
        {
            // A window has no holes. Every occupied position, arrival,
            // departure and replacement sample needs a payload.
            if (!schema->is_indirect() && series && series->kind == TSTypeKind::TSW)
                throw std::invalid_argument("cannot project an unset window sample to a plain value");
            return schema->is_indirect();
        }

        // Polymorphic scalar handles must retain their concrete descendant.
        // Only descend through containers, never slice a nominal upcast.
        if (schema != value.schema() && !schema->is_indirect() && !source.schema()->is_indirect() &&
            !(schema->is_named_bundle() && value.schema()->is_named_bundle()) &&
            schema->try_value_kind() == value.schema()->try_value_kind())
        {
            switch (schema->value_kind())
            {
                case ValueTypeKind::Bundle:
                case ValueTypeKind::Tuple:
                {
                    BundleBuilder fields{target};
                    const auto values = value.as_indexed_view();
                    if (fields.size() != values.size()) throw std::invalid_argument("Projected field count mismatch");
                    for (std::size_t i = 0; i < fields.size(); ++i)
                    {
                        const auto type = fields.field_binding(i);
                        Value::storage_type field{*type.record()};
                        const auto *child = series && series->kind == TSTypeKind::TSB ? series->fields()[i].type : series;
                        if (assign_projected_value(type, field.data(), values.at(i), child))
                            fields.set(i, ValueView{type, field.data()});
                    }
                    const auto result = fields.build();
                    target.ops_ref().copy_assign_from(target, dst, result.binding(), result.view().data());
                    return true;
                }
                case ValueTypeKind::Map:
                {
                    const auto [key, child] = compact_map_bindings(target);
                    MapBuilder items{key, child};
                    for (const auto &[k, v] : value.as_map())
                        set_projected_item(items, key, child, k, v, series ? series->element_ts() : nullptr);
                    *static_cast<MapStorage *>(dst) = items.build_storage();
                    return true;
                }
                case ValueTypeKind::List:
                {
                    const auto values = value.as_list();
                    const auto &plan = target.checked_plan();
                    const auto *child = series && series->kind == TSTypeKind::TSL ? series->element_ts() : series;
                    if (plan.is_array())
                    {
                        // A dense array owns an exact fixed list, which is
                        // always full. A window is a dynamic list of its live
                        // samples and never lands here (hgraph#2163).
                        if (values.size() != plan.array_count())
                            throw std::invalid_argument("Projected list length does not match its fixed extent");
                        const auto *ops = checked_value_ops<IndexedValueOps>(target, "projected list");
                        for (std::size_t i = 0; i < values.size(); ++i)
                        {
                            const auto type = ops->element_binding(ops->context, dst, i);
                            auto *slot = static_cast<std::byte *>(dst) + plan.element_offset(i);
                            if (!assign_projected_value(type, slot, values.at(i), child))
                                throw std::invalid_argument("cannot project an unset position into a dense list");
                        }
                        return true;
                    }
                    const auto element = compact_element_binding(target);
                    ListBuilder items{element, *schema};
                    // Exact allocation: the projection copies each element
                    // once and never moves one, so copy-only elements (an
                    // adapted window's samples) project too (hgraph#2163).
                    items.reserve(values.size());
                    for (std::size_t i = 0; i < values.size(); ++i)
                    {
                        Value::storage_type item{*element.record()};
                        if (assign_projected_value(element, item.data(), values.at(i), child))
                            items.push_back_copy(item.data());
                        else items.push_back_unset();
                    }
                    *static_cast<ListStorage *>(dst) = items.build_storage();
                    return true;
                }
                default: break;
            }
        }
        target.ops_ref().copy_assign_from(target, dst, value.binding(), value.data());
        return true;
    }

    inline void set_projected_item(MapBuilder &builder, ValueTypeRef key_type, ValueTypeRef value_type,
                                   const ValueView &key, const ValueView &value, const TSValueTypeMetaData *series)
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
        Value::storage_type stored{*value_type.record()};
        if (assign_projected_value(value_type, stored.data(), value, series))
            builder.set_item_copy(key_data, stored.data());
        else builder.set_item_unset(key_data);
    }
}  // namespace hgraph::detail
