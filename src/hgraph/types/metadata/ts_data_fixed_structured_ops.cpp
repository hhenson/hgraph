#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include "detail/list_validity.h"

#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/time_series/ts_data/ts_labels.h>
#include <hgraph/types/time_series/ts_data/impl/checkpoint.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/scope.h>

#include <hgraph/types/python_ops.h>

#include "detail/current_delta_projection.h"
#include "detail/ts_data_seams.h"
#include "detail/list_delta_projection.h"

namespace hgraph::ts_data_seams
{
    struct FixedSeamAccess;
}

#include "../time_series/ts_data/ownership.h"

#include <fmt/format.h>

#include <algorithm>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <mutex>

#include <hgraph/types/utils/counted_mutex.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hgraph::ts_data_plan_factory_detail
{
    [[nodiscard]] std::size_t combine_hash(std::size_t seed, std::size_t value) noexcept
    {
        seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
        return seed;
    }

    struct FixedTSDataContext
    {
        friend struct ts_data_seams::FixedSeamAccess;  // the RFC 0035 seams' one route in

        const TSValueTypeMetaData      *schema{nullptr};
        const MemoryUtils::StoragePlan *plan{nullptr};
        TypeRole                        role{TypeRole::Data};
        FixedTSBDataLayout              bundle_layout{};
        FixedTSLDataLayout              list_layout{};
        IndexedTSDataOps                ops{};
        ts_data_detail::CurrentDeltaProjection current_delta{};
        IndexedValueOps                 value_indexed_ops{};
        IndexedValueOps                 delta_bundle_ops{};
        MapValueOps                     delta_map_ops{};
        SetValueOps                     delta_key_set_ops{};
        IndexedValueOps list_delta_bundle_ops{};
        SetValueOps removed_set_ops{};
        ValueTypeRef modified_map_binding{}, removed_set_binding{}, removed_owned_binding{};
        ValueTypeRef ordinal_key_binding{nullptr};
        ValueTypeRef delta_map_value_binding{nullptr};
        ValueTypeRef delta_key_set_binding{nullptr};
        ValueTypeRef value_owning_binding{nullptr};
        ValueTypeRef value_owning_element_binding{nullptr};
        ValueTypeRef delta_owning_binding{nullptr};
        std::vector<TSRoleTypeRef>       element_types{};
        std::vector<std::size_t>       element_data_offsets{};
        std::vector<std::int64_t>       ordinal_keys{};
        bool                           projected_value_surface{false};
        std::size_t                    validity_offset{ListValidity::unknown};

        FixedTSDataContext(const TSValueTypeMetaData &schema_, const MemoryUtils::StoragePlan &plan_, TypeRole role_,
                           std::size_t value_offset, std::size_t aux_offset, std::size_t tracking_offset,
                           std::vector<TSRoleTypeRef> element_type_cache,
                           std::vector<std::size_t> element_data_offset_cache,
                           TSRoleTypeRef empty_tsl_element_type = {})
            : schema(&schema_), plan(&plan_), role(role_)
        {
            if (element_type_cache.size() != element_data_offset_cache.size())
            {
                throw std::logic_error("TSDataPlanFactory: fixed TSData element offsets do not match bindings");
            }
            init_layout_base(value_offset, tracking_offset);
            if (schema->kind == TSTypeKind::TSB)
            {
                bundle_layout.fields.reserve(element_type_cache.size());
            }
            else
            {
                element_types.reserve(element_type_cache.size());
            }
            ordinal_keys.reserve(element_type_cache.size());
            element_data_offsets.reserve(element_data_offset_cache.size());

            for (std::size_t index = 0; index < element_type_cache.size(); ++index)
            {
                const auto indexed_type = element_type_cache[index];
                if (!indexed_type)
                {
                    throw std::logic_error("TSDataPlanFactory: fixed TSData element binding is not resolved");
                }

                const auto &indexed_table = *indexed_type.ops();
                const auto *indexed_layout = indexed_table.layout_impl(indexed_table.context);
                if (indexed_layout == nullptr)
                {
                    throw std::logic_error("TSDataPlanFactory: fixed TSData element layout is not resolved");
                }
                if (schema->kind == TSTypeKind::TSB)
                {
                    bundle_layout.fields.push_back(FixedTSDataFieldLayout{
                        .type        = indexed_type,
                        .layout      = indexed_layout,
                        .data_offset = element_data_offset_cache[index],
                    });
                }
                else
                {
                    element_types.push_back(indexed_type);
                    element_data_offsets.push_back(element_data_offset_cache[index]);
                    if (index == 0)
                    {
                        list_layout.element_type = indexed_type;
                        list_layout.element_layout  = indexed_layout;
                    }
                    else if (indexed_type.schema() != list_layout.element_type.schema())
                    {
                        throw std::logic_error("TSDataPlanFactory: fixed TSL element bindings are not homogeneous");
                    }
                }
                ordinal_keys.push_back(static_cast<std::int64_t>(index));
                const auto canonical_value_binding =
                    ValuePlanFactory::instance().type_for(indexed_type.schema()->value_schema);
                if (canonical_value_binding == nullptr || canonical_value_binding != indexed_layout->value_binding)
                {
                    projected_value_surface = true;
                }
            }
            if (schema->kind == TSTypeKind::TSL)
            {
                if (element_type_cache.empty())
                {
                    if (!empty_tsl_element_type)
                    {
                        throw std::logic_error("TSDataPlanFactory: fixed TSL element binding is not resolved");
                    }
                    const auto &indexed_table  = *empty_tsl_element_type.ops();
                    const auto *indexed_layout = indexed_table.layout_impl(indexed_table.context);
                    if (indexed_layout == nullptr)
                    {
                        throw std::logic_error("TSDataPlanFactory: fixed TSL element layout is not resolved");
                    }
                    list_layout.element_type   = empty_tsl_element_type;
                    list_layout.element_layout = indexed_layout;
                }
                configure_list_layout(aux_offset, element_type_cache.size());
            }

            configure_ts_ops();
            configure_value_ops();
        }

        ValueTypeRef        canonical_delta() const { return list_layout.canonical_delta_binding; }
        std::size_t         candidate_count(const void *) const { return element_count(); }
        std::size_t         candidate(const void *, std::size_t i) const { return i; }
        const std::int64_t &index_key(const void *, std::size_t i) const { return ordinal_keys.at(i); }
        const std::int64_t *changed_size(const void *) const { return nullptr; }
        bool                is_removed(const void *m, std::size_t i) const {
            if (i >= element_count()) return false;
            const auto &o    = child_ops(element_type(i));
            const auto &t    = *o.tracking_impl(o.context, child_data(this, m, i));
            const auto  time = fixed_tracking(this, m)->last_modified_time;
            return time != MIN_DT && t.last_modified_time == MIN_DT && t.last_empty_delta_time == time;
        }

        void bind_surfaces(bool root_record)
        {
            const auto label = ts_labels::record_label(ts_labels::Family::Fixed, role,
                root_record ? ts_labels::Position::Root : ts_labels::Position::Embedded);
            const auto *value_schema = schema->value_schema;
            const auto *delta_schema = schema->delta_value_schema;
            if (value_schema == nullptr || delta_schema == nullptr)
            {
                throw std::logic_error("TSDataPlanFactory: fixed TSData schemas are not populated");
            }

            const auto canonical_value = ValuePlanFactory::instance().type_for(value_schema);
            const auto canonical_delta = ValuePlanFactory::instance().type_for(delta_schema);
            const auto *snapshot       = active_type_realization();
            value_owning_binding = snapshot != nullptr ? value_type_for_active_realization(value_schema) : canonical_value;
            if (schema->kind == TSTypeKind::TSL && element_count() != 0)
            {
                // Dense scalar arrays cannot represent an invalid position.
                // The observation owns the same exact List schema through
                // the existing compact sequence strategy and its hole bits.
                value_owning_element_binding = value_owning_type(element_value_binding(0));
                value_owning_binding = compact_list_type(value_owning_element_binding, *value_schema);
                projected_value_surface = true;
            }
            else if (schema->kind == TSTypeKind::TSB && !value_schema->is_abstract_bundle())
            {
                std::vector<ValueTypeRef> fields;
                fields.reserve(element_count());
                bool changed = false;
                for (std::size_t index = 0; index < element_count(); ++index)
                {
                    const auto owner = value_owning_type(element_value_binding(index));
                    fields.push_back(owner);
                    changed |= owner != ValuePlanFactory::instance().type_for(value_schema->fields[index].type);
                }
                if (changed)
                {
                    value_owning_binding = ValuePlanFactory::instance().realized_composite_type_for(value_schema, fields);
                    projected_value_surface = true;
                }
            }
            delta_owning_binding = snapshot != nullptr ? value_type_for_active_realization(delta_schema) : canonical_delta;
            if (canonical_value == nullptr || canonical_delta == nullptr || value_owning_binding == nullptr ||
                delta_owning_binding == nullptr)
            {
                throw std::logic_error("TSDataPlanFactory: fixed TSData owning bindings are not resolved");
            }
            if (schema->kind == TSTypeKind::TSB &&
                !value_owning_binding.checked_plan().is_composite())
            {
                // The TSB's internal storage is field-expanded even when the
                // scalar's owning representation is not. Present the existing
                // projected Bundle surface and materialise the owning value
                // only when a consumer requests one.
                projected_value_surface = true;
            }
            active_layout().value_binding =
                projected_value_surface ? intern_value_type(*value_schema, *plan, value_indexed_ops)
                                        : value_owning_binding;

            active_layout().canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*schema);
            if (schema->kind == TSTypeKind::TSB)
            {
                active_layout().delta_binding = intern_value_type(*delta_schema, *plan, delta_bundle_ops);
                current_delta.bind_bundle(intern_ts_type(*schema, role, *plan, ops, label));
                return;
            }

            const auto *map_schema = delta_schema->fields[1].type;
            ordinal_key_binding     = ValuePlanFactory::instance().type_for(map_schema->key_type);
            delta_map_value_binding = element_count() == 0
                                          ? ValuePlanFactory::instance().type_for(map_schema->element_type)
                                          : element_delta_binding(0);
            if (ordinal_key_binding == nullptr || delta_map_value_binding == nullptr)
            {
                throw std::logic_error("TSDataPlanFactory: fixed TSL delta bindings are not resolved");
            }
            const auto *key_set_schema = TypeRegistry::instance().set(map_schema->key_type);
            delta_key_set_binding      = intern_value_type(*key_set_schema, *plan, delta_key_set_ops);
            modified_map_binding          = intern_value_type(*map_schema, *plan, delta_map_ops);
            const auto *removed           = delta_schema->fields[0].type;
            removed_owned_binding         = ValuePlanFactory::instance().type_for(removed);
            removed_set_binding           = intern_value_type(*removed, *plan, removed_set_ops);
            active_layout().delta_binding = intern_value_type(*delta_schema, *plan, list_delta_bundle_ops);
            current_delta.bind_list(intern_ts_type(*schema, role, *plan, ops, label),
                [](const void *c, const void *m, std::size_t i) -> const std::int64_t & {
                    return ctx(c)->index_key(m, i);
                });
        }

        [[nodiscard]] const TSDataLayout *layout_ptr() const noexcept
        {
            return schema->kind == TSTypeKind::TSB ? static_cast<const TSDataLayout *>(&bundle_layout)
                                                   : static_cast<const TSDataLayout *>(&list_layout);
        }

        [[nodiscard]] static const detail::TSDataOwnershipOps &ownership_ops() noexcept
        {
            static const detail::TSDataOwnershipOps ops{
                .child_count = &owned_child_count,
                .child_at = &owned_child_at,
                .cancel_child_modified = &fixed_cancel_child_modified,
            };
            return ops;
        }

        [[nodiscard]] static std::size_t inspection_field_count(const void *context) noexcept
        {
            const auto *state = static_cast<const FixedTSDataContext *>(context);
            return state->schema->kind == TSTypeKind::TSB
                       ? state->bundle_layout.fields.size()
                       : 0;
        }

        [[nodiscard]] static TSDataInspectionField inspection_field_at(
            const void *context, std::size_t index)
        {
            const auto *state = static_cast<const FixedTSDataContext *>(context);
            if (state->schema->kind != TSTypeKind::TSB ||
                index >= state->bundle_layout.fields.size())
                throw std::out_of_range("fixed TSData inspection field index is out of range");
            const auto &field = state->bundle_layout.fields[index];
            return TSDataInspectionField{
                .name = state->schema->fields()[index].name,
                .data_offset = field.data_offset,
                .type = field.type,
            };
        }

        [[nodiscard]] static const TSDataInspectionOps &inspection_ops() noexcept
        {
            static const TSDataInspectionOps ops{
                .field_count_impl = &inspection_field_count,
                .field_at_impl = &inspection_field_at,
            };
            return ops;
        }

      private:
        void init_layout_base(std::size_t value_offset, std::size_t tracking_offset) noexcept
        {
            bundle_layout.value_offset    = value_offset;
            bundle_layout.tracking_offset = tracking_offset;
            list_layout.value_offset      = value_offset;
            list_layout.tracking_offset   = tracking_offset;
        }

        [[nodiscard]] TSDataLayout &active_layout() noexcept
        {
            return schema->kind == TSTypeKind::TSB ? static_cast<TSDataLayout &>(bundle_layout)
                                                   : static_cast<TSDataLayout &>(list_layout);
        }

        void configure_list_layout(std::size_t aux_offset, std::size_t element_count)
        {
            list_layout.element_count = element_count;

            const auto value_plan = ValuePlanFactory::instance().plan_for(schema->value_schema);
            if (value_plan == nullptr || !value_plan->is_array())
            {
                throw std::logic_error("TSDataPlanFactory: fixed TSL value plan must be an array");
            }
            list_layout.element_value_stride = value_plan->array_stride();

            const auto &aux_plan           = ts_data_aux_plan(*schema);
            const auto *validity = aux_plan.find_component("list_validity");
            if (validity && std::ranges::all_of(element_types, [](const auto &child) {
                return !child.ops()->is_target_link && !child.ops()->is_input_binding;
            })) {
                validity_offset = aux_offset + validity->offset;
            }
            const auto *elements_component = aux_plan.find_component("elements");
            if (elements_component == nullptr || elements_component->plan == nullptr ||
                !elements_component->plan->is_array())
            {
                throw std::logic_error("TSDataPlanFactory: fixed TSL auxiliary plan must contain an element array");
            }
            list_layout.element_auxiliary_offset = aux_offset + elements_component->offset;
            list_layout.element_auxiliary_stride = elements_component->plan->array_stride();
        }

        [[nodiscard]] std::size_t element_count() const noexcept
        {
            return schema->kind == TSTypeKind::TSB ? bundle_layout.fields.size() : list_layout.element_count;
        }

        [[nodiscard]] TSRoleTypeRef element_type(std::size_t index) const noexcept
        {
            return schema->kind == TSTypeKind::TSB ? bundle_layout.fields[index].type : element_types[index];
        }

        [[nodiscard]] const TSDataLayout *element_layout(std::size_t index) const
        {
            if (schema->kind == TSTypeKind::TSB)
            {
                return bundle_layout.fields[index].layout;
            }
            const auto type = element_type(index);
            const auto *element_ops = type.ops();
            return element_ops->layout_impl(element_ops->context);
        }

        [[nodiscard]] ValueTypeRef element_value_binding(std::size_t index) const
        {
            const auto *layout = element_layout(index);
            return layout != nullptr ? layout->value_binding : nullptr;
        }

        [[nodiscard]] ValueTypeRef element_delta_binding(std::size_t index) const
        {
            const auto *layout = element_layout(index);
            return layout != nullptr ? layout->delta_binding : nullptr;
        }

        void configure_ts_ops()
        {
            ops = IndexedTSDataOps{};
            TSDataOps &base_ops = ops;
            const bool bundle = schema->kind == TSTypeKind::TSB;
            base_ops = TSDataOps{
                .context                   = this,
                .kind                      = schema->kind,
                .allows_mutation           = true,
                .ownership_ops             = &ownership_ops(),
                .inspection_ops            = &inspection_ops(),
                .current_state_ops =
                    &ts_current_state_detail::current_state_ops_for(*schema),
                .checkpoint_ops = &ts_checkpoint_detail::fixed_checkpoint_ops(),
                .layout_impl               = &fixed_layout,
                .tracking_impl             = &fixed_tracking,
                .mutable_tracking_impl     = &fixed_mutable_tracking,
                .has_current_value_impl    = bundle ? &fixed_has_current_value : &fixed_list_has_current_value,
                .all_valid_impl            = &fixed_all_valid,
                .dynamic_storage_metrics_impl = &fixed_dynamic_storage_metrics,
                .current_delta_view_impl   = [](const void *c, const void *m) { return ctx(c)->current_delta.view(m); },
                .value_memory_impl         = &fixed_value_memory,
                .mutable_value_memory_impl = &fixed_mutable_value_memory,
                .delta_memory_impl         = &fixed_delta_memory,
                .mutable_delta_memory_impl = &fixed_mutable_delta_memory,
                .record_child_modified_impl = &fixed_record_child_modified,
                .copy_value_from_impl      = &fixed_copy_value_from,
                .move_value_from_impl      = &fixed_move_value_from,
                .empty_delta_impl          = schema->kind == TSTypeKind::TSB ? &ts_data_detail::empty_delta_tsb
                                                                             : &ts_data_detail::empty_delta_tsl,
                .capture_delta_impl        = schema->kind == TSTypeKind::TSB ? &ts_data_detail::capture_delta_tsb
                                                                             : &ts_data_detail::capture_delta_tsl,
                .delta_has_effect_impl     = schema->kind == TSTypeKind::TSB ? &ts_data_detail::delta_has_effect_tsb
                                                                              : &ts_data_detail::delta_has_effect_tsl,
                .apply_delta_impl          = schema->kind == TSTypeKind::TSB ? &ts_data_detail::apply_delta_tsb
                                                                              : &ts_data_detail::apply_delta_tsl,
                .clear_collection_impl     = &fixed_clear_collection,
                .indexed_child_count_impl  = &fixed_indexed_size,
                .indexed_child_binding_impl = &fixed_indexed_element_binding,
                .indexed_child_memory_impl = &fixed_indexed_element_memory,
                .mutable_indexed_child_memory_impl = &fixed_mutable_indexed_element_memory,
                .python_family = bundle ? PythonTSDataFamily::bundle : PythonTSDataFamily::list,
                .from_python_impl =
                    bundle ? &python_ops_detail::forwarder<&PythonOps::TSData::fixed_bundle_from_python>::call
                           : &python_ops_detail::forwarder<&PythonOps::TSData::fixed_list_from_python>::call,
                .to_python_impl = bundle ? &python_ops_detail::forwarder<&PythonOps::TSData::fixed_bundle_to_python>::call
                                         : &python_ops_detail::forwarder<&PythonOps::TSData::fixed_list_to_python>::call,
                .delta_to_python_impl =
                    bundle ? &python_ops_detail::forwarder<&PythonOps::TSData::fixed_bundle_delta_to_python>::call
                           : &python_ops_detail::forwarder<&PythonOps::TSData::fixed_list_delta_to_python>::call,
                .value_as_delta_to_python_impl =
                    bundle
                        ? &python_ops_detail::forwarder<&PythonOps::TSData::fixed_bundle_value_as_delta_to_python>::call
                        : &python_ops_detail::forwarder<&PythonOps::TSData::fixed_list_value_as_delta_to_python>::call,
            };
            if (!bundle) ops.removed_positions_impl = &ListDeltaProjection<FixedTSDataContext>::removed_indices;
            ops.size_impl                   = &fixed_indexed_size;
            ops.element_binding_impl        = &fixed_indexed_element_binding;
            ops.element_memory_impl         = &fixed_indexed_element_memory;
            ops.mutable_element_memory_impl = &fixed_mutable_indexed_element_memory;
            if (bundle)
            {
                // A named TimeSeriesSchema deliberately shares its value-side
                // Bundle schema with the matching CompoundScalar. The scalar
                // owns constructor-style formatting (Pair(a=1, b='x')), while
                // a live TSB remains a structural mapping ({a: 1, b: x}). The
                // endpoint strategy selects that representation once here;
                // str_ does not branch on TSTypeKind in its tick path.
                ops.to_string_impl = &fixed_ts_to_string;
            }
        }

        void configure_value_ops()
        {
            value_indexed_ops = IndexedValueOps{
                {ValueOpsKind::Indexed, this, false, &fixed_value_hash, &fixed_value_equals, &fixed_value_compare,
                 &fixed_value_to_string
                 ,
                 &python_ops_detail::forwarder<&PythonOps::TSData::fixed_value_to_python>::call
                },
                &fixed_indexed_size,
                &fixed_value_element_at,
                &fixed_value_element_binding,
                &fixed_value_make_range,
                nullptr,
            };
            value_indexed_ops.owning_type_impl      = &fixed_owning_binding;
            value_indexed_ops.copy_construct_view_impl = &fixed_value_copy_construct_view;
            value_indexed_ops.copy_assign_view_impl    = &fixed_value_copy_assign_view;
            value_indexed_ops.dynamic_storage_metrics_impl = &fixed_dynamic_storage_metrics;

            delta_bundle_ops = IndexedValueOps{
                {ValueOpsKind::Indexed, this, false, &fixed_delta_bundle_hash, &fixed_delta_bundle_equals,
                 &fixed_delta_bundle_compare,
                 &fixed_delta_bundle_to_string
                 ,
                 &python_ops_detail::forwarder<&PythonOps::TSData::fixed_delta_bundle_to_python>::call
                },
                &fixed_indexed_size,
                &fixed_delta_bundle_element_at,
                &fixed_delta_bundle_element_binding,
                &fixed_delta_bundle_make_range,
                nullptr,
            };
            delta_bundle_ops.owning_type_impl      = &fixed_owning_binding;
            delta_bundle_ops.copy_construct_view_impl = &fixed_delta_bundle_copy_construct_view;
            delta_bundle_ops.copy_assign_view_impl    = &fixed_delta_bundle_copy_assign_view;

            delta_map_ops = MapValueOps{
                {{ValueOpsKind::Map, this, false, &fixed_delta_map_hash, &fixed_delta_map_equals,
                  &fixed_delta_map_compare,
                  &fixed_delta_map_to_string
                  ,
                  &python_ops_detail::forwarder<&PythonOps::TSData::fixed_delta_map_to_python>::call
                 },
                 &fixed_delta_map_size,
                 &fixed_delta_map_key_at_index,
                 &fixed_delta_map_key_binding,
                 &fixed_delta_map_make_keys_range,
                 nullptr},
                &fixed_delta_map_contains,
                &fixed_delta_map_value_at,
                &fixed_delta_map_value_at_index,
                &fixed_delta_map_value_binding,
                &fixed_delta_map_make_keys_range,
                &fixed_delta_map_make_values_range,
                &fixed_delta_map_make_kv_range,
                &fixed_delta_map_key_set,
            };
            delta_map_ops.owning_type_impl      = &fixed_owning_binding;
            delta_map_ops.copy_construct_view_impl = &fixed_delta_map_copy_construct_view;
            delta_map_ops.copy_assign_view_impl    = &fixed_delta_map_copy_assign_view;

            delta_key_set_ops = SetValueOps{
                {{ValueOpsKind::Set, this, false, &fixed_delta_key_set_hash, &fixed_delta_key_set_equals,
                  &fixed_delta_key_set_compare,
                  &fixed_delta_key_set_to_string
                  ,
                  &python_ops_detail::forwarder<&PythonOps::TSData::fixed_delta_key_set_to_python>::call
                 },
                 &fixed_delta_map_size,
                 &fixed_delta_map_key_at_index,
                 &fixed_delta_map_key_binding,
                 &fixed_delta_map_make_keys_range,
                 nullptr},
                &fixed_delta_map_contains,
            };
            delta_key_set_ops.owning_type_impl      = &fixed_owning_binding;
            if (schema->kind == TSTypeKind::TSL) ListDeltaProjection<FixedTSDataContext>::configure(*this);
            delta_key_set_ops.copy_construct_view_impl = &fixed_delta_key_set_copy_construct_view;
            delta_key_set_ops.copy_assign_view_impl    = &fixed_delta_key_set_copy_assign_view;
        }

        [[nodiscard]] static const FixedTSDataContext *ctx(const void *context) noexcept
        {
            return static_cast<const FixedTSDataContext *>(context);
        }

        [[nodiscard]] static const TSDataLayout *fixed_layout(const void *context) noexcept
        {
            return ctx(context)->layout_ptr();
        }

        [[nodiscard]] static const void *advance(const void *memory, std::size_t offset) noexcept
        {
            return static_cast<const std::byte *>(memory) + offset;
        }

        [[nodiscard]] static void *advance(void *memory, std::size_t offset) noexcept
        {
            return static_cast<std::byte *>(memory) + offset;
        }

        [[nodiscard]] static const TSDataTracking *fixed_tracking(const void *context, const void *memory) noexcept
        {
            return MemoryUtils::cast<TSDataTracking>(advance(memory, ctx(context)->layout_ptr()->tracking_offset));
        }

        [[nodiscard]] static TSDataTracking *fixed_mutable_tracking(const void *context, void *memory) noexcept
        {
            return MemoryUtils::cast<TSDataTracking>(advance(memory, ctx(context)->layout_ptr()->tracking_offset));
        }

        [[nodiscard]] static bool fixed_has_current_value(const void *context, const void *memory) noexcept
        {
            return fixed_tracking(context, memory)->last_modified_time != MIN_DT;
        }

        [[nodiscard]] static bool fixed_list_has_current_value(const void *context, const void *memory)
        {
            if (!fixed_has_current_value(context, memory)) { return false; }
            const auto *state = ctx(context);
            if (state->element_count() == 0) { return true; }
            const auto has_value = [&](std::size_t i) {
                const auto &ops = child_ops(state->element_type(i));
                return ops.has_current_value_impl(ops.context, child_data(state, memory, i));
            };
            if (state->validity_offset != ListValidity::unknown) {
                return static_cast<const ListValidity *>(advance(memory, state->validity_offset))->any(state->element_count(), has_value);
            }
            for (std::size_t i = 0; i < state->element_count(); ++i) {
                if (has_value(i)) { return true; }
            }
            return false;
        }

        // ``all_valid`` is a one-level check: each direct child is asked for
        // ``valid``, never for its own ``all_valid``. A partially populated
        // collection nested inside this one therefore leaves this one
        // all_valid-true. This matches the Python-first implementation
        // (``PythonTimeSeriesBundleOutput``/``PythonTimeSeriesListOutput``
        // are ``all(ts.valid for ts in self.values())``) and is the contract
        // documented in user_guide/concepts/time_series_types.rst.
        [[nodiscard]] static bool fixed_all_valid(const void *context, const void *memory)
        {
            if (!fixed_has_current_value(context, memory)) { return false; }

            const auto *state = ctx(context);
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                const auto child = state->element_type(index);
                const auto &ops  = child_ops(child);
                const auto *data  = child_data(state, memory, index);
                if (!ops.has_current_value_impl(ops.context, data)) { return false; }
            }
            return true;
        }


        [[nodiscard]] static const void *fixed_value_memory(const void *context, const void *memory) noexcept
        {
            const auto *state = ctx(context);
            return state->projected_value_surface ? memory : advance(memory, state->layout_ptr()->value_offset);
        }

        [[nodiscard]] static void *fixed_mutable_value_memory(const void *context, void *memory) noexcept
        {
            const auto *state = ctx(context);
            return state->projected_value_surface ? memory : advance(memory, state->layout_ptr()->value_offset);
        }

        static void record_tsb_value_field_validity(const FixedTSDataContext *state, void *memory, std::size_t index)
        {
            if (state->schema->kind != TSTypeKind::TSB) { return; }
            if (state->projected_value_surface) { return; }
            if (index >= state->element_count())
            {
                throw std::out_of_range("fixed TSB child modification index is out of range");
            }

            const auto binding = state->layout_ptr()->value_binding;
            if (!binding || binding.ops() == nullptr)
            {
                throw std::logic_error("fixed TSB value binding is not resolved");
            }
            const auto *indexed_ops = checked_value_ops<IndexedValueOps>(binding, "fixed TSB child value");
            if (indexed_ops->mutable_element_at == nullptr || indexed_ops->clear_element == nullptr)
            {
                throw std::logic_error("fixed TSB value binding cannot mark field validity");
            }
            auto *value = fixed_mutable_value_memory(state, memory);
            const auto &ops = child_ops(state->element_type(index));
            if (ops.tracking_impl(ops.context, child_data(state, memory, index))->last_modified_time == MIN_DT)
            {
                indexed_ops->clear_element(indexed_ops->context, value, index);
            }
            else
            {
                (void)indexed_ops->mutable_element_at(indexed_ops->context, value, index);
            }
        }

        static void fixed_record_child_modified(const void *context, void *memory, std::size_t child_id, DateTime)
        {
            const auto *state = ctx(context);
            if (state->validity_offset != ListValidity::unknown) {
                static_cast<ListValidity *>(advance(memory, state->validity_offset))->changed(child_id);
            }
            record_tsb_value_field_validity(state, memory, child_id);
        }

        [[nodiscard]] static bool fixed_cancel_child_modified(const void *context, void *memory, std::size_t child_id,
                                                              DateTime modified_time)
        {
            const auto *state    = ctx(context);
            auto       *tracking = fixed_mutable_tracking(context, memory);
            if (modified_time == MIN_DT || tracking->last_modified_time != modified_time ||
                tracking->last_empty_delta_time == modified_time)
            {
                return false;
            }
            if (child_id < state->element_count())
            {
                if (state->validity_offset != ListValidity::unknown) {
                    static_cast<ListValidity *>(advance(memory, state->validity_offset))->changed(child_id);
                }
                record_tsb_value_field_validity(state, memory, child_id);
            }
            DateTime max_child_time = MIN_DT;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                const auto &ops            = child_ops(state->element_type(index));
                const auto *child_tracking = ops.tracking_impl(ops.context, child_data(state, memory, index));
                if (child_tracking->last_modified_time == modified_time ||
                    child_tracking->cleared_at(modified_time))
                {
                    return false;
                }
                if (child_tracking->last_modified_time > max_child_time)
                {
                    max_child_time = child_tracking->last_modified_time;
                }
            }
            tracking->last_modified_time = max_child_time;
            return true;
        }

        [[nodiscard]] static const void *fixed_delta_memory(const void *, const void *memory) noexcept
        {
            return memory;
        }

        [[nodiscard]] static void *fixed_mutable_delta_memory(const void *, void *memory) noexcept
        {
            return memory;
        }

        [[nodiscard]] static const void *child_data(const FixedTSDataContext *state, const void *memory,
                                                    std::size_t index) noexcept
        {
            if (state->schema->kind == TSTypeKind::TSB)
            {
                return advance(memory, state->bundle_layout.fields[index].data_offset);
            }
            const auto offset = state->element_data_offsets[index];
            return offset == 0 ? memory : advance(memory, offset);
        }

        [[nodiscard]] static void *child_data(const FixedTSDataContext *state, void *memory, std::size_t index) noexcept
        {
            if (state->schema->kind == TSTypeKind::TSB)
            {
                return advance(memory, state->bundle_layout.fields[index].data_offset);
            }
            const auto offset = state->element_data_offsets[index];
            return offset == 0 ? memory : advance(memory, offset);
        }

        [[nodiscard]] static DynamicStorageMetrics fixed_dynamic_storage_metrics(
            const void *context, const void *memory) noexcept
        {
            const auto *state = ctx(context);
            DynamicStorageMetrics result{};
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                const auto &ops = child_ops(state->element_type(index));
                result += ops.dynamic_storage_metrics_impl(
                    ops.context, child_data(state, memory, index));
            }
            return result;
        }

        [[nodiscard]] static std::size_t owned_child_count(const void *context, const void *) noexcept
        {
            return ctx(context)->element_count();
        }

        [[nodiscard]] static detail::TSDataOwnedChild owned_child_at(const void *context,
                                                                     void       *memory,
                                                                     std::size_t index) noexcept
        {
            const auto *state = ctx(context);
            if (memory == nullptr || index >= state->element_count()) { return {}; }
            return detail::TSDataOwnedChild{
                .type = state->element_type(index),
                .data = child_data(state, memory, index),
            };
        }

        [[nodiscard]] static const TSDataOps &child_ops(TSRoleTypeRef child)
        {
            return *child.ops();
        }

        [[nodiscard]] static ValueView child_value_view(const FixedTSDataContext *state, const void *memory,
                                                        std::size_t index)
        {
            const auto child = state->element_type(index);
            const auto &ops  = child_ops(child);
            const auto *data  = child_data(state, memory, index);
            const auto binding = state->element_value_binding(index);
            if (!ops.has_current_value_impl(ops.context, data))
            {
                return ValueView{binding, nullptr};
            }
            return ValueView{binding, ops.value_memory_impl(ops.context, data)};
        }

        [[nodiscard]] static ValueView child_delta_view(const FixedTSDataContext *state, const void *memory,
                                                        std::size_t index)
        {
            const auto child = state->element_type(index);
            const auto &ops  = child_ops(child);
            const auto *data  = child_data(state, memory, index);
            const auto  time  = fixed_tracking(state, memory)->last_modified_time;
            if (ops.tracking_impl(ops.context, data)->last_modified_time != time)
            {
                return ValueView{state->element_delta_binding(index), nullptr};
            }
            return ValueView{state->element_delta_binding(index), ops.delta_memory_impl(ops.context, data)};
        }

        [[nodiscard]] static ValueTypeRef
        fixed_owning_binding(const void *context, ValueTypeRef view_binding)
        {
            const auto *state = ctx(context);
            ValueTypeRef binding;
            if (view_binding.schema() == state->schema->value_schema) { binding = state->value_owning_binding; }
            else if (view_binding.schema() == state->schema->delta_value_schema)
            {
                binding = state->delta_owning_binding;
            }
            else { binding = ValuePlanFactory::instance().type_for(view_binding.schema()); }
            if (binding == nullptr)
            {
                throw std::logic_error("fixed TSData value surface has no owning binding");
            }
            return binding;
        }

        [[nodiscard]] static std::size_t fixed_indexed_size(const void *context, const void *) noexcept
        {
            return ctx(context)->element_count();
        }

        [[nodiscard]] static TSRoleTypeRef fixed_indexed_element_binding(const void *context, const void *,
                                                                            std::size_t index) noexcept
        {
            return ctx(context)->element_type(index);
        }

        [[nodiscard]] static const void *fixed_indexed_element_memory(const void *context, const void *memory,
                                                                      std::size_t index) noexcept
        {
            return child_data(ctx(context), memory, index);
        }

        [[nodiscard]] static void *fixed_mutable_indexed_element_memory(const void *context, void *memory,
                                                                        std::size_t index) noexcept
        {
            return child_data(ctx(context), memory, index);
        }

        [[nodiscard]] static const void *fixed_value_element_at(const void *context, const void *memory,
                                                                std::size_t index)
        {
            return child_value_view(ctx(context), memory, index).data();
        }

        [[nodiscard]] static ValueTypeRef
        fixed_value_element_binding(const void *context, const void *, std::size_t index) noexcept
        {
            return ctx(context)->element_value_binding(index);
        }

        [[nodiscard]] static ValueView fixed_value_projector(const void *context, const void *memory,
                                                             std::size_t index)
        {
            return child_value_view(ctx(context), memory, index);
        }

        [[nodiscard]] static Range<ValueView> fixed_value_make_range(const void *context, const void *memory)
        {
            return Range<ValueView>{
                .context   = context,
                .memory    = memory,
                .limit     = fixed_indexed_size(context, memory),
                .predicate = nullptr,
                .projector = &fixed_value_projector,
            };
        }

        [[nodiscard]] static const void *fixed_delta_bundle_element_at(const void *context, const void *memory,
                                                                       std::size_t index)
        {
            return child_delta_view(ctx(context), memory, index).data();
        }

        [[nodiscard]] static ValueTypeRef
        fixed_delta_bundle_element_binding(const void *context, const void *, std::size_t index) noexcept
        {
            return ctx(context)->element_delta_binding(index);
        }

        [[nodiscard]] static ValueView fixed_delta_bundle_projector(const void *context, const void *memory,
                                                                    std::size_t index)
        {
            return child_delta_view(ctx(context), memory, index);
        }

        [[nodiscard]] static Range<ValueView> fixed_delta_bundle_make_range(const void *context, const void *memory)
        {
            return Range<ValueView>{
                .context   = context,
                .memory    = memory,
                .limit     = fixed_indexed_size(context, memory),
                .predicate = nullptr,
                .projector = &fixed_delta_bundle_projector,
            };
        }

        [[nodiscard]] static std::size_t view_hash(ValueView view)
        {
            if (!view.has_value())
            {
                return std::hash<ValueTypeRef>{}(view.binding());
            }
            return view.hash();
        }

        [[nodiscard]] static std::string indexed_to_string(const FixedTSDataContext *state, const void *memory,
                                                           bool delta)
        {
            if (memory == nullptr)
            {
                return {};
            }
            const bool         bundle = state->schema->kind == TSTypeKind::TSB;
            fmt::memory_buffer out;
            fmt::format_to(std::back_inserter(out), "{}", bundle ? "{" : "[");
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (index > 0)
                {
                    fmt::format_to(std::back_inserter(out), ", ");
                }
                if (bundle)
                {
                    // A TSB renders AS a dictionary, so it follows the
                    // dictionary rules: the keys are strings and are quoted.
                    const char *name = state->schema->fields()[index].name;
                    fmt::format_to(std::back_inserter(out), "{}: ",
                                   value_ops_detail::quote_string(name != nullptr ? name : ""));
                }
                const auto view =
                    delta ? child_delta_view(state, memory, index) : child_value_view(state, memory, index);
                fmt::format_to(std::back_inserter(out), "{}", view.has_value() ? view.to_string() : "<null>");
            }
            fmt::format_to(std::back_inserter(out), "{}", bundle ? "}" : "]");
            return fmt::to_string(out);
        }

        [[nodiscard]] static std::size_t fixed_value_hash(const void *context, const void *memory)
        {
            const auto *state = ctx(context);
            std::size_t seed  = 0;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                const auto child = child_value_view(state, memory, index);
                seed = combine_hash(seed, child.has_value() ? child.hash() : 0x9e3779b97f4a7c15ULL);
            }
            return seed;
        }

        [[nodiscard]] static bool fixed_value_equals(const void *context, const void *lhs, const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr)
            {
                return lhs == rhs;
            }
            return fallback_on_exception(false, [&] {
                const auto *state = ctx(context);
                for (std::size_t index = 0; index < state->element_count(); ++index)
                {
                    if (!child_value_view(state, lhs, index).equals(child_value_view(state, rhs, index)))
                    {
                        return false;
                    }
                }
                return true;
            });
        }

        [[nodiscard]] static std::partial_ordering fixed_value_compare(const void *context, const void *lhs,
                                                                       const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs))
            {
                return *order;
            }

            return fallback_on_exception(std::partial_ordering::unordered, [&]() {
                const auto *state = ctx(context);
                for (std::size_t index = 0; index < state->element_count(); ++index)
                {
                    const auto order =
                        child_value_view(state, lhs, index).compare(child_value_view(state, rhs, index));
                    if (order != 0)
                    {
                        return order;
                    }
                }
                return std::partial_ordering::equivalent;
            });
        }

        [[nodiscard]] static std::string fixed_value_to_string(const void *context, const void *memory)
        {
            return indexed_to_string(ctx(context), memory, false);
        }

        [[nodiscard]] static std::string fixed_ts_to_string(const TSDataView &view)
        {
            const auto &table = view.ops();
            return fixed_value_to_string(table.context, view.data());
        }

        static void fixed_value_copy_construct_view(const void *context,
                                                    const ValueTypeRef &binding,
                                                    void *dst,
                                                    const void *memory)
        {
            const auto &plan = binding.checked_plan();
            plan.default_construct(dst);
            auto rollback = make_scope_exit([&]() noexcept { plan.destroy(dst); });
            fixed_value_copy_assign_view(context, binding, dst, memory);
            rollback.release();
        }

        static void fixed_value_copy_assign_view(const void *context,
                                                 const ValueTypeRef &binding,
                                                 void *dst,
                                                 const void *memory)
        {
            const auto *state = ctx(context);
            if (binding.schema() != state->schema->value_schema)
            {
                throw std::logic_error("fixed TSData value copy requires the canonical parent value schema");
            }

            if (state->schema->kind == TSTypeKind::TSB)
            {
                BundleBuilder builder{binding};
                for (std::size_t index = 0; index < state->element_count(); ++index)
                {
                    auto child_view = child_value_view(state, memory, index);
                    if (!child_view.has_value()) { continue; }
                    Value child{child_view};
                    builder.set(index, child.view());
                }
                Value bundle = builder.build();
                binding.checked_plan().copy_assign(dst, bundle.view().data());
                return;
            }

            ListBuilder builder{state->value_owning_element_binding, *binding.schema()};
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                const auto child = child_value_view(state, memory, index);
                if (!child.has_value()) { builder.push_back_unset(); }
                else { builder.push_back(Value{child}); }
            }
            *static_cast<ListStorage *>(dst) = builder.build_storage();
        }


        [[nodiscard]] static std::size_t fixed_delta_bundle_hash(const void *context, const void *memory)
        {
            const auto *state = ctx(context);
            std::size_t seed  = 0;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                seed = combine_hash(seed, view_hash(child_delta_view(state, memory, index)));
            }
            return seed;
        }

        [[nodiscard]] static bool fixed_delta_bundle_equals(const void *context, const void *lhs,
                                                            const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr)
            {
                return lhs == rhs;
            }
            return fallback_on_exception(false, [&] {
                const auto *state = ctx(context);
                for (std::size_t index = 0; index < state->element_count(); ++index)
                {
                    if (!child_delta_view(state, lhs, index).equals(child_delta_view(state, rhs, index)))
                    {
                        return false;
                    }
                }
                return true;
            });
        }

        [[nodiscard]] static std::partial_ordering fixed_delta_bundle_compare(const void *context, const void *lhs,
                                                                              const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs))
            {
                return *order;
            }

            return fallback_on_exception(std::partial_ordering::unordered, [&]() {
                const auto *state = ctx(context);
                for (std::size_t index = 0; index < state->element_count(); ++index)
                {
                    const auto order =
                        child_delta_view(state, lhs, index).compare(child_delta_view(state, rhs, index));
                    if (order != 0)
                    {
                        return order;
                    }
                }
                return std::partial_ordering::equivalent;
            });
        }

        [[nodiscard]] static std::string fixed_delta_bundle_to_string(const void *context, const void *memory)
        {
            return indexed_to_string(ctx(context), memory, true);
        }


        static void fixed_delta_bundle_copy_construct_view(const void *context,
                                                           const ValueTypeRef &binding,
                                                           void *dst,
                                                           const void *memory)
        {
            const auto &plan = binding.checked_plan();
            plan.default_construct(dst);
            auto rollback = make_scope_exit([&]() noexcept { plan.destroy(dst); });
            fixed_delta_bundle_copy_assign_view(context, binding, dst, memory);
            rollback.release();
        }

        static void fixed_delta_bundle_copy_assign_view(const void *context,
                                                        const ValueTypeRef &binding,
                                                        void *dst,
                                                        const void *memory)
        {
            const auto *state = ctx(context);
            if (binding.schema() != state->schema->delta_value_schema)
            {
                throw std::logic_error("fixed TSB delta copy requires the canonical parent delta schema");
            }
            if (state->schema->kind != TSTypeKind::TSB)
            {
                throw std::logic_error("fixed delta bundle copy requires TSB TSData");
            }

            const auto &plan = binding.checked_plan();
            // Bundle plans may carry a hidden trailing validity component;
            // public fields are still the first element_count components.
            if (!plan.is_composite() || plan.component_count() < state->element_count())
            {
                throw std::logic_error("fixed TSB delta copy requires a matching structured plan");
            }

            BundleBuilder builder{binding};
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (!child_modified_for_parent_time(state, memory, index))
                {
                    continue;
                }
                Value child{child_delta_view(state, memory, index)};
                builder.set(index, child.view());
            }
            Value bundle = builder.build();
            plan.copy_assign(dst, bundle.view().data());
        }

        [[nodiscard]] static bool child_modified_for_parent_time(const FixedTSDataContext *state, const void *memory,
                                                                 std::size_t index) noexcept
        {
            const auto child = state->element_type(index);
            const auto &ops  = child_ops(child);
            const auto *data  = child_data(state, memory, index);
            const auto  time  = fixed_tracking(state, memory)->last_modified_time;
            return ops.tracking_impl(ops.context, data)->last_modified_time == time;
        }

        [[nodiscard]] static bool fixed_delta_child_predicate(const void *context, const void *memory,
                                                              std::size_t index)
        {
            return child_modified_for_parent_time(ctx(context), memory, index);
        }

        [[nodiscard]] static std::size_t fixed_delta_map_size(const void *context, const void *memory) noexcept
        {
            const auto *state = ctx(context);
            std::size_t count = 0;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (child_modified_for_parent_time(state, memory, index))
                {
                    ++count;
                }
            }
            return count;
        }

        [[nodiscard]] static std::size_t nth_modified_child(const FixedTSDataContext *state, const void *memory,
                                                            std::size_t ordinal)
        {
            std::size_t seen = 0;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (!child_modified_for_parent_time(state, memory, index))
                {
                    continue;
                }
                if (seen++ == ordinal)
                {
                    return index;
                }
            }
            throw std::out_of_range("fixed TSL delta map index out of range");
        }

        [[nodiscard]] static const void *fixed_delta_map_key_at_index(const void *context, const void *memory,
                                                                      std::size_t index)
        {
            const auto *state = ctx(context);
            return &state->ordinal_keys[nth_modified_child(state, memory, index)];
        }

        [[nodiscard]] static ValueTypeRef fixed_delta_map_key_binding(const void *context, const void *,
                                                                                 std::size_t) noexcept
        {
            return ctx(context)->ordinal_key_binding;
        }

        [[nodiscard]] static const void *fixed_delta_map_value_at_index(const void *context, const void *memory,
                                                                        std::size_t index)
        {
            const auto *state = ctx(context);
            return child_delta_view(state, memory, nth_modified_child(state, memory, index)).data();
        }

        [[nodiscard]] static ValueTypeRef fixed_delta_map_value_binding(const void *context,
                                                                                   const void *) noexcept
        {
            return ctx(context)->delta_map_value_binding;
        }

        [[nodiscard]] static bool fixed_delta_map_contains(const void *context, const void *memory, const void *key)
        {
            const auto *state = ctx(context);
            const auto  index = *MemoryUtils::cast<std::int64_t>(key);
            return index >= 0 && static_cast<std::size_t>(index) < state->element_count() &&
                   child_modified_for_parent_time(state, memory, static_cast<std::size_t>(index));
        }

        [[nodiscard]] static const void *fixed_delta_map_value_at(const void *context, const void *memory,
                                                                  const void *key)
        {
            const auto *state = ctx(context);
            const auto  index = *MemoryUtils::cast<std::int64_t>(key);
            if (index < 0)
            {
                return nullptr;
            }
            const auto slot = static_cast<std::size_t>(index);
            if (slot >= state->element_count() || !child_modified_for_parent_time(state, memory, slot))
            {
                return nullptr;
            }
            return child_delta_view(state, memory, slot).data();
        }

        [[nodiscard]] static ValueView fixed_delta_map_key_projector(const void *context, const void *,
                                                                     std::size_t index)
        {
            const auto *state = ctx(context);
            return ValueView{state->ordinal_key_binding, &state->ordinal_keys[index]};
        }

        [[nodiscard]] static ValueView fixed_delta_map_value_projector(const void *context, const void *memory,
                                                                       std::size_t index)
        {
            return child_delta_view(ctx(context), memory, index);
        }

        [[nodiscard]] static std::pair<ValueView, ValueView>
        fixed_delta_map_kv_projector(const void *context, const void *memory, std::size_t index)
        {
            return {fixed_delta_map_key_projector(context, memory, index),
                    fixed_delta_map_value_projector(context, memory, index)};
        }

        [[nodiscard]] static Range<ValueView> fixed_delta_map_make_keys_range(const void *context, const void *memory)
        {
            return Range<ValueView>{
                .context   = context,
                .memory    = memory,
                .limit     = fixed_indexed_size(context, memory),
                .predicate = &fixed_delta_child_predicate,
                .projector = &fixed_delta_map_key_projector,
            };
        }

        [[nodiscard]] static Range<ValueView> fixed_delta_map_make_values_range(const void *context, const void *memory)
        {
            return Range<ValueView>{
                .context   = context,
                .memory    = memory,
                .limit     = fixed_indexed_size(context, memory),
                .predicate = &fixed_delta_child_predicate,
                .projector = &fixed_delta_map_value_projector,
            };
        }

        [[nodiscard]] static KeyValueRange<ValueView, ValueView> fixed_delta_map_make_kv_range(const void *context,
                                                                                               const void *memory)
        {
            return KeyValueRange<ValueView, ValueView>{
                .context   = context,
                .memory    = memory,
                .limit     = fixed_indexed_size(context, memory),
                .predicate = &fixed_delta_child_predicate,
                .projector = &fixed_delta_map_kv_projector,
            };
        }

        [[nodiscard]] static SetView fixed_delta_map_key_set(const void *context, ValueTypeRef,
                                                             const void *memory)
        {
            const auto *state = ctx(context);
            return ValueView{state->delta_key_set_binding, memory}.as_set();
        }

        [[nodiscard]] static std::size_t fixed_delta_map_hash(const void *context, const void *memory)
        {
            const auto *state  = ctx(context);
            std::size_t result = 0;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (!child_modified_for_parent_time(state, memory, index))
                {
                    continue;
                }
                const auto key_hash   = state->ordinal_key_binding.ops_ref().hash(&state->ordinal_keys[index]);
                const auto value_hash = view_hash(child_delta_view(state, memory, index));
                result ^= combine_hash(key_hash, value_hash);
            }
            return result;
        }

        [[nodiscard]] static bool fixed_delta_map_equals(const void *context, const void *lhs, const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr)
            {
                return lhs == rhs;
            }
            return fallback_on_exception(false, [&] {
                const auto *state = ctx(context);
                if (fixed_delta_map_size(context, lhs) != fixed_delta_map_size(context, rhs))
                {
                    return false;
                }
                for (std::size_t index = 0; index < state->element_count(); ++index)
                {
                    if (!child_modified_for_parent_time(state, lhs, index))
                    {
                        continue;
                    }
                    if (!child_modified_for_parent_time(state, rhs, index))
                    {
                        return false;
                    }
                    if (!child_delta_view(state, lhs, index).equals(child_delta_view(state, rhs, index)))
                    {
                        return false;
                    }
                }
                return true;
            });
        }

        [[nodiscard]] static std::partial_ordering fixed_delta_map_compare(const void *context, const void *lhs,
                                                                           const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs))
            {
                return *order;
            }
            return fixed_delta_map_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                             : std::partial_ordering::unordered;
        }

        [[nodiscard]] static std::string fixed_delta_map_to_string(const void *context, const void *memory)
        {
            const auto        *state = ctx(context);
            fmt::memory_buffer out;
            fmt::format_to(std::back_inserter(out), "{{");
            bool first = true;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (!child_modified_for_parent_time(state, memory, index))
                {
                    continue;
                }
                if (!first)
                {
                    fmt::format_to(std::back_inserter(out), ", ");
                }
                first = false;
                fmt::format_to(std::back_inserter(out), "{}: {}", state->ordinal_keys[index],
                               child_delta_view(state, memory, index).to_string());
            }
            fmt::format_to(std::back_inserter(out), "}}");
            return fmt::to_string(out);
        }


        static void fixed_delta_map_copy_construct_view(const void *context,
                                                        const ValueTypeRef &binding,
                                                        void *dst,
                                                        const void *memory)
        {
            auto storage = build_fixed_delta_map_storage(context, binding, memory);
            std::construct_at(static_cast<MapStorage *>(dst), std::move(storage));
        }

        static void fixed_delta_map_copy_assign_view(const void *context,
                                                     const ValueTypeRef &binding,
                                                     void *dst,
                                                     const void *memory)
        {
            *static_cast<MapStorage *>(dst) = build_fixed_delta_map_storage(context, binding, memory);
        }

        [[nodiscard]] static MapStorage build_fixed_delta_map_storage(const void *context,
                                                                      const ValueTypeRef &binding,
                                                                      const void *memory)
        {
            const auto *state = ctx(context);
            if (binding.schema() != state->schema->delta_value_schema->fields[1].type ||
                binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Map)
            {
                throw std::logic_error("fixed TSL delta copy requires the canonical parent delta map schema");
            }
            if (state->schema->kind != TSTypeKind::TSL)
            {
                throw std::logic_error("fixed delta map copy requires TSL TSData");
            }

            const auto key_binding = ValuePlanFactory::instance().type_for(binding.schema()->key_type);
            const auto value_binding = ValuePlanFactory::instance().type_for(binding.schema()->element_type);
            if (key_binding == nullptr || key_binding != state->ordinal_key_binding)
            {
                throw std::logic_error("fixed TSL delta copy key binding is not resolved");
            }
            if (value_binding == nullptr)
            {
                throw std::logic_error("fixed TSL delta copy value binding is not resolved");
            }

            MapBuilder builder{key_binding, value_binding};
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (!child_modified_for_parent_time(state, memory, index))
                {
                    continue;
                }
                Value child_delta{child_delta_view(state, memory, index)};
                if (child_delta.binding() != value_binding)
                {
                    throw std::logic_error("fixed TSL delta copy materialized the wrong value binding");
                }
                builder.set_item_copy(&state->ordinal_keys[index], child_delta.view().data());
            }
            return builder.build_storage();
        }

        [[nodiscard]] static std::size_t fixed_delta_key_set_hash(const void *context, const void *memory)
        {
            const auto *state  = ctx(context);
            std::size_t result = 0;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (!child_modified_for_parent_time(state, memory, index))
                {
                    continue;
                }
                result ^= state->ordinal_key_binding.ops_ref().hash(&state->ordinal_keys[index]);
            }
            return result;
        }

        [[nodiscard]] static bool fixed_delta_key_set_equals(const void *context, const void *lhs,
                                                             const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr)
            {
                return lhs == rhs;
            }
            const auto *state = ctx(context);
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (child_modified_for_parent_time(state, lhs, index) !=
                    child_modified_for_parent_time(state, rhs, index))
                {
                    return false;
                }
            }
            return true;
        }

        [[nodiscard]] static std::partial_ordering fixed_delta_key_set_compare(const void *context, const void *lhs,
                                                                               const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs))
            {
                return *order;
            }
            const auto lhs_size = fixed_delta_map_size(context, lhs);
            const auto rhs_size = fixed_delta_map_size(context, rhs);
            if (lhs_size < rhs_size)
            {
                return std::partial_ordering::less;
            }
            if (lhs_size > rhs_size)
            {
                return std::partial_ordering::greater;
            }
            return fixed_delta_key_set_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                                 : std::partial_ordering::unordered;
        }

        [[nodiscard]] static std::string fixed_delta_key_set_to_string(const void *context, const void *memory)
        {
            const auto        *state = ctx(context);
            fmt::memory_buffer out;
            fmt::format_to(std::back_inserter(out), "{{");
            bool first = true;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (!child_modified_for_parent_time(state, memory, index))
                {
                    continue;
                }
                if (!first)
                {
                    fmt::format_to(std::back_inserter(out), ", ");
                }
                first = false;
                fmt::format_to(std::back_inserter(out), "{}", state->ordinal_keys[index]);
            }
            fmt::format_to(std::back_inserter(out), "}}");
            return fmt::to_string(out);
        }


        static void fixed_delta_key_set_copy_construct_view(const void *context,
                                                            const ValueTypeRef &binding,
                                                            void *dst,
                                                            const void *memory)
        {
            auto storage = build_fixed_delta_key_set_storage(context, binding, memory);
            std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
        }

        static void fixed_delta_key_set_copy_assign_view(const void *context,
                                                         const ValueTypeRef &binding,
                                                         void *dst,
                                                         const void *memory)
        {
            *static_cast<SetStorage *>(dst) = build_fixed_delta_key_set_storage(context, binding, memory);
        }

        [[nodiscard]] static SetStorage build_fixed_delta_key_set_storage(const void *context,
                                                                          const ValueTypeRef &binding,
                                                                          const void *memory)
        {
            const auto *state = ctx(context);
            if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Set)
            {
                throw std::logic_error("fixed TSL delta key-set copy requires a canonical set schema");
            }
            const auto key_binding = ValuePlanFactory::instance().type_for(binding.schema()->element_type);
            if (key_binding == nullptr || key_binding != state->ordinal_key_binding)
            {
                throw std::logic_error("fixed TSL delta key-set copy key binding is not resolved");
            }

            SetBuilder builder{key_binding};
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                if (child_modified_for_parent_time(state, memory, index))
                {
                    builder.insert_copy(&state->ordinal_keys[index]);
                }
            }
            return builder.build_storage();
        }

        [[nodiscard]] static bool fixed_copy_value_from(const void *context, void *memory, const ValueView &source,
                                                        DateTime modified_time)
        {
            if (memory == nullptr)
            {
                throw std::logic_error("fixed TSData copy requires live memory");
            }
            if (!source.has_value())
            {
                throw std::invalid_argument("fixed TSData copy requires a live source value");
            }
            if (modified_time == MIN_DT)
            {
                throw std::invalid_argument("fixed TSData copy requires a concrete evaluation time");
            }

            const auto *state = ctx(context);
            if (source.schema() != state->schema->value_schema)
            {
                throw std::invalid_argument("fixed TSData copy requires the parent value schema");
            }
            const auto source_values = source.as_indexed_view();
            if (source_values.size() != state->element_count())
            {
                throw std::invalid_argument("fixed TSData copy source has the wrong child count");
            }

            if (state->element_count() == 0)
            {
                if (fixed_has_current_value(context, memory)) { return false; }
                fixed_mutable_tracking(context, memory)->last_empty_delta_time = modified_time;
                return true;
            }

            bool newly_modified = false;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                auto source_value = source_values.at(index);
                if (!source_value.has_value()) { continue; }
                const auto child = state->element_type(index);
                const auto &ops  = child_ops(child);
                void       *data  = child_data(state, memory, index);
                if (ops.copy_value_from_impl(ops.context, data, source_value, modified_time))
                {
                    auto *tracking = ops.mutable_tracking_impl(ops.context, data);
                    if (tracking == nullptr) { throw std::logic_error("fixed TSData child has no tracking record"); }
                    if (!tracking->record_modified(modified_time))
                    {
                        throw std::logic_error("fixed TSData child reported a duplicate modification");
                    }
                    fixed_record_child_modified(state, memory, index, modified_time);
                    newly_modified = true;
                }
            }
            return newly_modified;
        }

        [[nodiscard]] static bool fixed_move_value_from(const void *context, void *memory, ValueView source,
                                                         DateTime modified_time)
        {
            if (memory == nullptr)
            {
                throw std::logic_error("fixed TSData move requires live memory");
            }
            if (!source.has_value())
            {
                throw std::invalid_argument("fixed TSData move requires a live source value");
            }
            if (!source.writable_payload())
            {
                throw std::invalid_argument("fixed TSData move requires writable source storage");
            }
            if (modified_time == MIN_DT)
            {
                throw std::invalid_argument("fixed TSData move requires a concrete evaluation time");
            }

            const auto *state = ctx(context);
            if (source.schema() != state->schema->value_schema)
            {
                throw std::invalid_argument("fixed TSData move requires the parent value schema");
            }
            const auto source_values = source.as_indexed_view();
            if (source_values.size() != state->element_count())
            {
                throw std::invalid_argument("fixed TSData move source has the wrong child count");
            }

            if (state->element_count() == 0)
            {
                if (fixed_has_current_value(context, memory)) { return false; }
                fixed_mutable_tracking(context, memory)->last_empty_delta_time = modified_time;
                return true;
            }

            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                auto source_value = source_values.at(index);
                if (!source_value.has_value()) { continue; }
                const auto &ops = child_ops(state->element_type(index));
                if (ops.move_value_from_impl == &ts_data_detail::missing_move_value_from)
                {
                    throw std::logic_error(
                        "fixed TSData move requires every child to support move_value_from");
                }
            }

            bool newly_modified = false;
            for (std::size_t index = 0; index < state->element_count(); ++index)
            {
                auto source_value = source_values.at(index);
                if (!source_value.has_value()) { continue; }
                const auto child = state->element_type(index);
                const auto &ops  = child_ops(child);
                void       *data  = child_data(state, memory, index);
                ValueView source_child{source_value.binding(), const_cast<void *>(source_value.data())};
                if (ops.move_value_from_impl(ops.context, data, std::move(source_child), modified_time))
                {
                    auto *tracking = ops.mutable_tracking_impl(ops.context, data);
                    if (tracking == nullptr) { throw std::logic_error("fixed TSData child has no tracking record"); }
                    if (!tracking->record_modified(modified_time))
                    {
                        throw std::logic_error("fixed TSData child reported a duplicate modification");
                    }
                    fixed_record_child_modified(state, memory, index, modified_time);
                    newly_modified = true;
                }
            }
            return newly_modified;
        }

        [[nodiscard]] static bool fixed_clear_collection(const TSDataView &view, DateTime modified_time)
        {
            auto mutation = view.begin_mutation(modified_time);
            return mutation.invalidate();
        }

    };

    struct FixedTSDataContextKey
    {
        const TSValueTypeMetaData      *schema{nullptr};
        const MemoryUtils::StoragePlan *plan{nullptr};
        TypeRole                        role{TypeRole::Data};
        std::size_t                     value_offset{0};
        std::size_t                     aux_offset{0};
        std::size_t                     tracking_offset{0};
        const TypeRecord               *empty_tsl_element_type{nullptr};
        bool                            root_record{false};

        [[nodiscard]] bool operator==(const FixedTSDataContextKey &) const noexcept = default;
    };

    struct FixedTSDataContextKeyHash
    {
        [[nodiscard]] std::size_t operator()(const FixedTSDataContextKey &key) const noexcept
        {
            auto seed = combine_hash(std::hash<const TSValueTypeMetaData *>{}(key.schema),
                                     std::hash<const MemoryUtils::StoragePlan *>{}(key.plan));
            seed      = combine_hash(seed, static_cast<std::size_t>(key.role));
            seed      = combine_hash(seed, key.value_offset);
            seed      = combine_hash(seed, key.aux_offset);
            seed      = combine_hash(seed, key.tracking_offset);
            seed      = combine_hash(seed, std::hash<const TypeRecord *>{}(key.empty_tsl_element_type));
            return combine_hash(seed, key.root_record);
        }
    };

    using FixedContextMap =
        std::unordered_map<FixedTSDataContextKey, std::unique_ptr<FixedTSDataContext>, FixedTSDataContextKeyHash>;

    [[nodiscard]] FixedContextMap &fixed_ts_data_contexts() noexcept
    {
        static FixedContextMap contexts;
        return contexts;
    }

    [[nodiscard]] TypeSystemMutex &fixed_ts_data_context_mutex() noexcept
    {
        static TypeSystemMutex mutex;
        return mutex;
    }

    [[nodiscard]] FixedTSDataContext &fixed_ts_data_context(const TSValueTypeMetaData      &schema,
                                                            const MemoryUtils::StoragePlan &plan,
                                                            TypeRole role,
                                                            std::size_t value_offset, std::size_t aux_offset,
                                                            std::size_t tracking_offset,
                                                            std::vector<TSRoleTypeRef> element_types,
                                                            std::vector<std::size_t> element_data_offsets,
                                                            TSRoleTypeRef empty_tsl_element_type,
                                                            bool root_record)
    {
        std::lock_guard lock(fixed_ts_data_context_mutex());
        auto                       &contexts = fixed_ts_data_contexts();
        const FixedTSDataContextKey key{&schema, &plan, role, value_offset, aux_offset, tracking_offset,
                                        empty_tsl_element_type.record(), root_record};
        if (const auto it = contexts.find(key); it != contexts.end())
        {
            return *it->second;
        }

        auto  context = std::make_unique<FixedTSDataContext>(schema, plan, role, value_offset, aux_offset, tracking_offset,
                                                             std::move(element_types), std::move(element_data_offsets),
                                                             empty_tsl_element_type);
        auto *result  = context.get();
        contexts.emplace(key, std::move(context));
        result->bind_surfaces(root_record);
        return *result;
    }

    [[nodiscard]] const TSDataOps &fixed_structured_ts_data_ops(const TSValueTypeMetaData      &schema,
                                                                const MemoryUtils::StoragePlan &plan,
                                                                TypeRole role,
                                                                std::size_t value_offset, std::size_t aux_offset,
                                                                std::size_t tracking_offset,
                                                                std::vector<TSRoleTypeRef> element_types,
                                                                std::vector<std::size_t> element_data_offsets,
                                                                TSRoleTypeRef empty_tsl_element_type,
                                                                bool root_record)
    {
        auto &context =
            fixed_ts_data_context(schema, plan, role, value_offset, aux_offset, tracking_offset, std::move(element_types),
                                  std::move(element_data_offsets), empty_tsl_element_type, root_record);
        return context.ops;
    }

    void clear_fixed_ts_data_contexts() noexcept
    {
        std::lock_guard lock(fixed_ts_data_context_mutex());
        fixed_ts_data_contexts().clear();
    }
} // namespace hgraph::ts_data_plan_factory_detail

// -- RFC 0035 seams: fixed TSB / TSL for ts_data_structured_conversions.cpp ---
namespace hgraph::ts_data_seams
{
    using ts_data_plan_factory_detail::FixedTSDataContext;

    /** Friend of the context: the seams reach its private shape through here. */
    struct FixedSeamAccess
    {
        [[nodiscard]] static const FixedTSDataContext &fixed(const void *context) noexcept
        {
            return *static_cast<const FixedTSDataContext *>(context);
        }
        [[nodiscard]] static std::size_t element_count(const void *context) noexcept
        {
            return fixed(context).element_count();
        }
        [[nodiscard]] static TSRoleTypeRef element_type(const void *context, std::size_t index) noexcept
        {
            return fixed(context).element_type(index);
        }
        [[nodiscard]] static const TSDataTracking *tracking(const void *context, const void *memory) noexcept
        {
            return FixedTSDataContext::fixed_tracking(context, memory);
        }
        [[nodiscard]] static const void *child_data(const void *context, const void *memory, std::size_t index) noexcept
        {
            return FixedTSDataContext::child_data(&fixed(context), memory, index);
        }
        [[nodiscard]] static void *child_data(const void *context, void *memory, std::size_t index) noexcept
        {
            return FixedTSDataContext::child_data(&fixed(context), memory, index);
        }
        [[nodiscard]] static bool child_modified(const void *context, const void *memory, std::size_t index) noexcept
        {
            return FixedTSDataContext::child_modified_for_parent_time(&fixed(context), memory, index);
        }
    };

    const TSValueTypeMetaData &fixed_schema(const void *context) noexcept
    {
        return *FixedSeamAccess::fixed(context).schema;
    }

    ValueTypeRef fixed_modified_map_binding(const void *context) noexcept { return FixedSeamAccess::fixed(context).modified_map_binding; }
    const TSDataLayout &fixed_layout(const void *context) noexcept
    {
        return *FixedSeamAccess::fixed(context).layout_ptr();
    }

    std::size_t fixed_element_count(const void *context) noexcept { return FixedSeamAccess::element_count(context); }

    TSRoleTypeRef fixed_element_type(const void *context, std::size_t index) noexcept
    {
        return FixedSeamAccess::element_type(context, index);
    }

    std::int64_t fixed_ordinal_key(const void *context, std::size_t index) noexcept
    {
        return FixedSeamAccess::fixed(context).ordinal_keys[index];
    }

    const TSDataTracking &fixed_tracking(const void *context, const void *memory) noexcept
    {
        return *FixedSeamAccess::tracking(context, memory);
    }

    const void *fixed_child_data(const void *context, const void *memory, std::size_t index) noexcept
    {
        return FixedSeamAccess::child_data(context, memory, index);
    }

    void *fixed_mutable_child_data(const void *context, void *memory, std::size_t index) noexcept
    {
        return FixedSeamAccess::child_data(context, memory, index);
    }

    bool fixed_child_modified_for_parent_time(const void *context, const void *memory, std::size_t index) noexcept
    {
        return FixedSeamAccess::child_modified(context, memory, index);
    }
}  // namespace hgraph::ts_data_seams
