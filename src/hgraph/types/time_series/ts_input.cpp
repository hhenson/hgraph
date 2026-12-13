#include "../metadata/detail/list_delta_projection.h"
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_data/ts_labels.h>

#include "ts_input/target_link_ops.h"
#include "ts_data/ownership.h"

#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/node.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>

#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/container_ops.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/scope.h>

#include "detail/ts_input_seams.h"
#include <hgraph/types/python_ops.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <fmt/format.h>
#include <iterator>
#include <memory>
#include <mutex>

#include <hgraph/types/utils/counted_mutex.h>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>

namespace hgraph
{
    namespace
    {
        inline constexpr std::size_t input_npos = static_cast<std::size_t>(-1);

        [[nodiscard]] constexpr std::size_t ts_kind_index(TSTypeKind kind) noexcept
        {
            return static_cast<std::size_t>(kind);
        }

        [[nodiscard]] std::size_t combine_hash(std::size_t seed, std::size_t value) noexcept
        {
            seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            return seed;
        }

        [[nodiscard]] bool output_view_bound(const TSOutputView &output) noexcept
        {
            return output.output() != nullptr && output.data_view().valid();
        }

        [[nodiscard]] const TSDataView &empty_ts_data_view() noexcept
        {
            static const TSDataView empty{};
            return empty;
        }

        void validate_endpoint_kind(const TSValueTypeMetaData *schema, TSTypeKind expected, const char *what)
        {
            if (schema == nullptr || schema->kind != expected)
            {
                throw std::invalid_argument(std::string{what} + " requires a matching time-series shape");
            }
        }

        void validate_input_endpoint_schema(const TSEndpointSchema &endpoint_schema, bool root)
        {
            const auto *schema = endpoint_schema.schema();
            if (schema == nullptr) { throw std::invalid_argument("TSInput endpoint annotation requires a schema"); }

            if (root)
            {
                const bool scalar = schema->kind == TSTypeKind::TS || schema->kind == TSTypeKind::SIGNAL ||
                                    schema->kind == TSTypeKind::REF;
                const bool direct_peered = endpoint_schema.is_peered();
                const bool local_scalar = scalar && endpoint_schema.is_local();
                const bool local_fixed = (schema->kind == TSTypeKind::TSB ||
                                          (schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl())) &&
                                         endpoint_schema.is_local();
                const bool local_keyed = (schema->kind == TSTypeKind::TSS || schema->kind == TSTypeKind::TSD) &&
                                         endpoint_schema.is_local();
                const bool local_dynamic = (schema->is_unbounded_tsl() ||
                                            schema->kind == TSTypeKind::TSW) &&
                                           endpoint_schema.is_local();
                const bool structural_root =
                    (schema->kind == TSTypeKind::TSB ||
                     schema->kind == TSTypeKind::TSD ||
                     schema->is_unbounded_tsl()) &&
                    endpoint_schema.is_non_peered();
                if (!direct_peered && !local_scalar && !local_fixed && !local_keyed && !local_dynamic &&
                    !structural_root)
                {
                    throw std::invalid_argument(
                        "TSInput root must be peered, local, or a supported non-peered composite");
                }
            }

            if (endpoint_schema.is_local()) { return; }
            if (endpoint_schema.is_peered()) { return; }
            if (schema->kind == TSTypeKind::TSD)
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::invalid_argument("TSInput non-peered TSD prefixes require one element annotation");
                }
                validate_input_endpoint_schema(endpoint_schema.child(0), false);
                return;
            }
            if (schema->is_unbounded_tsl())
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::invalid_argument(
                        "TSInput non-peered dynamic TSL prefixes require one element annotation");
                }
                validate_input_endpoint_schema(endpoint_schema.child(0), false);
                return;
            }
            if (schema->kind != TSTypeKind::TSB && schema->kind != TSTypeKind::TSL)
            {
                throw std::invalid_argument("TSInput non-peered prefixes require TSB or fixed-size TSL schemas");
            }
            for (const auto &child : endpoint_schema.children()) { validate_input_endpoint_schema(child, false); }
        }

        void append_endpoint_key(std::string &key, const TSEndpointSchema &endpoint_schema)
        {
            const auto role = static_cast<std::uint8_t>(endpoint_schema.role());
            key.append(reinterpret_cast<const char *>(&role), sizeof(role));

            const auto schema_bits = reinterpret_cast<std::uintptr_t>(endpoint_schema.schema());
            key.append(reinterpret_cast<const char *>(&schema_bits), sizeof(schema_bits));

            if (endpoint_schema.is_non_peered())
            {
                const auto &children = endpoint_schema.children();
                const auto  size     = children.size();
                key.append(reinterpret_cast<const char *>(&size), sizeof(size));
                for (const auto &child : children) { append_endpoint_key(key, child); }
            }
        }

        [[nodiscard]] std::string plan_cache_key(const TSInputConstructionPlan &plan)
        {
            std::string key;
            key.reserve(128);
            append_endpoint_key(key, plan.endpoint_schema());
            return key;
        }

        [[nodiscard]] std::string binding_cache_key(const TSEndpointSchema           &endpoint_schema,
                                                    const MemoryUtils::StoragePlan   &root_plan,
                                                    std::size_t                       storage_offset,
                                                    TypeRole                         storage_role = TypeRole::Input)
        {
            std::string key;
            key.reserve(160);
            const auto root_bits = reinterpret_cast<std::uintptr_t>(&root_plan);
            key.append(reinterpret_cast<const char *>(&root_bits), sizeof(root_bits));
            key.append(reinterpret_cast<const char *>(&storage_offset), sizeof(storage_offset));
            const auto role = static_cast<std::uint8_t>(storage_role);
            key.append(reinterpret_cast<const char *>(&role), sizeof(role));
            append_endpoint_key(key, endpoint_schema);
            return key;
        }

        [[nodiscard]] std::size_t no_endpoint_child_count(const TSValueTypeMetaData *) noexcept { return 0; }
        [[nodiscard]] std::string_view no_endpoint_key_at(const TSValueTypeMetaData *, std::size_t) noexcept { return {}; }
        [[nodiscard]] std::size_t no_endpoint_find_key(const TSValueTypeMetaData *, std::string_view) noexcept
        {
            return input_npos;
        }
        [[nodiscard]] const TSValueTypeMetaData *no_endpoint_child_schema(const TSValueTypeMetaData *,
                                                                          std::size_t) noexcept
        {
            return nullptr;
        }

        [[nodiscard]] std::size_t tsb_endpoint_child_count(const TSValueTypeMetaData *schema) noexcept
        {
            return schema != nullptr ? schema->field_count() : 0;
        }

        [[nodiscard]] std::string_view tsb_endpoint_key_at(const TSValueTypeMetaData *schema,
                                                           std::size_t                index) noexcept
        {
            if (schema == nullptr || index >= schema->field_count()) { return {}; }
            const auto *name = schema->fields()[index].name;
            return name != nullptr ? std::string_view{name} : std::string_view{};
        }

        [[nodiscard]] std::size_t tsb_endpoint_find_key(const TSValueTypeMetaData *schema,
                                                        std::string_view          name) noexcept
        {
            if (schema == nullptr) { return input_npos; }
            for (std::size_t index = 0; index < schema->field_count(); ++index)
            {
                const auto *field_name = schema->fields()[index].name;
                if (field_name != nullptr && name == field_name) { return index; }
            }
            return input_npos;
        }

        [[nodiscard]] const TSValueTypeMetaData *tsb_endpoint_child_schema(const TSValueTypeMetaData *schema,
                                                                           std::size_t                index) noexcept
        {
            return schema != nullptr && index < schema->field_count() ? schema->fields()[index].type : nullptr;
        }

        [[nodiscard]] std::size_t tsl_endpoint_child_count(const TSValueTypeMetaData *schema) noexcept
        {
            return schema != nullptr && !schema->is_unbounded_tsl() ? schema->fixed_size() : 0;
        }

        [[nodiscard]] const TSValueTypeMetaData *tsl_endpoint_child_schema(const TSValueTypeMetaData *schema,
                                                                           std::size_t                index) noexcept
        {
            if (schema == nullptr) { return nullptr; }
            if (schema->is_unbounded_tsl()) { return schema->element_ts(); }
            return index < schema->fixed_size() ? schema->element_ts() : nullptr;
        }

        [[nodiscard]] const TSValueTypeMetaData *tsd_endpoint_child_schema(const TSValueTypeMetaData *schema,
                                                                           std::size_t) noexcept
        {
            return schema != nullptr ? schema->element_ts() : nullptr;
        }

        [[nodiscard]] TSDataView tsb_target_child_at(const TSDataView &parent, std::size_t index)
        {
            const auto *link = detail::target_link_storage(parent);
            const auto effective = link != nullptr ? link->producer_view() : parent.borrowed_ref();
            if (!effective.valid()) { return {}; }
            if (detail::has_input_children(effective))
            {
                return detail::target_child_from_input_storage(effective, index);
            }
            auto bundle = effective.as_bundle();
            return bundle.at(index);
        }

        [[nodiscard]] TSDataView tsl_target_child_at(const TSDataView &parent, std::size_t index)
        {
            const auto *link = detail::target_link_storage(parent);
            const auto effective = link != nullptr ? link->producer_view() : parent.borrowed_ref();
            if (!effective.valid()) { return {}; }
            if (detail::has_input_children(effective))
            {
                return detail::target_child_from_input_storage(effective, index);
            }
            auto list = effective.as_list();
            // An active position can outlive the extent of a growing list.
            // Leave the path active but unobserved until it exists again.
            return index < list.size() ? list.at(index) : TSDataView{};
        }

        [[nodiscard]] TSDataView tsd_target_child_at(const TSDataView &parent, std::size_t slot)
        {
            auto dict = parent.as_dict();
            // A removed slot can still hold the current cycle's delta.
            return dict.slot_occupied(slot) ? dict.at_slot(slot) : TSDataView{};
        }

        [[nodiscard]] TSDataView tss_structural_observation(const TSDataView &source)
        {
            return source.borrowed_ref();
        }

        [[nodiscard]] TSDataView tsd_structural_observation(const TSDataView &source)
        {
            return source.as_dict().key_set().base();
        }

        [[nodiscard]] bool tss_has_published_structural_state(const TSDataView &source,
                                                              DateTime transition_time)
        {
            const bool modified_now = source.modified(transition_time);
            auto set = source.as_set();
            for (std::size_t slot = 0; slot < set.slot_capacity(); ++slot)
            {
                if (!set.slot_occupied(slot) || (modified_now && set.slot_added(slot))) { continue; }
                if (set.slot_live(slot) || set.slot_removed(slot)) { return true; }
            }
            return false;
        }

        [[nodiscard]] bool tsd_has_published_structural_state(const TSDataView &source,
                                                              DateTime transition_time)
        {
            const bool modified_now = source.modified(transition_time);
            auto dict = source.as_dict();
            for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
            {
                if (!dict.slot_occupied(slot) || (modified_now && dict.slot_added(slot))) { continue; }
                if (dict.slot_removed(slot) ||
                    (dict.slot_live(slot) && dict.at_slot(slot).has_current_value()))
                {
                    return true;
                }
            }
            return false;
        }

        [[nodiscard]] TimeSeriesReference input_leaf_reference(const TSInputView &view)
        {
            return TimeSeriesReference::empty(view.schema());
        }

        [[nodiscard]] TimeSeriesReference input_tsl_reference(const TSInputView &view)
        {
            const auto *schema = view.schema();
            if (schema == nullptr || schema->is_unbounded_tsl()) { return TimeSeriesReference::empty(schema); }

            auto list = view.as_list();
            std::vector<TimeSeriesReference> items;
            items.reserve(list.size());
            for (std::size_t index = 0; index < list.size(); ++index)
            {
                items.emplace_back(list.at(index).reference());
            }
            return TimeSeriesReference::non_peered(schema, std::move(items));
        }

        [[nodiscard]] TimeSeriesReference input_tsb_reference(const TSInputView &view)
        {
            const auto *schema = view.schema();
            if (schema == nullptr)
            {
                throw std::logic_error("TSInputView::reference requires a typed TSB input view");
            }

            auto bundle = view.as_bundle();
            std::vector<TimeSeriesReference> items;
            items.reserve(bundle.size());
            for (std::size_t index = 0; index < bundle.size(); ++index)
            {
                items.emplace_back(bundle.at(index).reference());
            }
            return TimeSeriesReference::non_peered(schema, std::move(items));
        }

        /** The endpoint-shape and projection Python slots are provider
            forwarders (RFC 0035): the bridge's ``ts_input_conversions.cpp``
            converts through the seams of ``detail/ts_input_seams.h``. */
        template <auto Member>
        constexpr auto python_forwarder = &python_ops_detail::forwarder<Member>::call;

        const detail::TSInputEndpointOps endpoint_ts_ops{
            .name = "TS",
            .child_count = &no_endpoint_child_count,
            .key_at = &no_endpoint_key_at,
            .find_key = &no_endpoint_find_key,
            .child_schema = &no_endpoint_child_schema,
            .reference = &input_leaf_reference,
        };

        const detail::TSInputEndpointOps endpoint_tss_ops{
            .name = "TSS",
            .child_count = &no_endpoint_child_count,
            .key_at = &no_endpoint_key_at,
            .find_key = &no_endpoint_find_key,
            .child_schema = &no_endpoint_child_schema,
            .structural_observation = &tss_structural_observation,
            .has_published_structural_state = &tss_has_published_structural_state,
            .reference = &input_leaf_reference,
        };

        const detail::TSInputEndpointOps endpoint_tsd_ops{
            .name = "TSD",
            .child_count = &no_endpoint_child_count,
            .key_at = &no_endpoint_key_at,
            .find_key = &no_endpoint_find_key,
            .child_schema = &tsd_endpoint_child_schema,
            .target_child = &tsd_target_child_at,
            .structural_observation = &tsd_structural_observation,
            .has_published_structural_state = &tsd_has_published_structural_state,
            .reference = &input_leaf_reference,
        };

        const detail::TSInputEndpointOps endpoint_tsl_ops{
            .name = "TSL",
            .supports_input_projection = true,
            .child_count = &tsl_endpoint_child_count,
            .key_at = &no_endpoint_key_at,
            .find_key = &no_endpoint_find_key,
            .child_schema = &tsl_endpoint_child_schema,
            .target_child = &tsl_target_child_at,
            .reference = &input_tsl_reference,
            .to_python = python_forwarder<&PythonOps::TSData::input_list_to_python>,
            .delta_to_python = python_forwarder<&PythonOps::TSData::input_list_delta_to_python>,
            .value_as_delta_to_python = python_forwarder<&PythonOps::TSData::input_list_value_as_delta_to_python>,
        };

        const detail::TSInputEndpointOps endpoint_tsw_ops{
            .name = "TSW",
            .child_count = &no_endpoint_child_count,
            .key_at = &no_endpoint_key_at,
            .find_key = &no_endpoint_find_key,
            .child_schema = &no_endpoint_child_schema,
            .reference = &input_leaf_reference,
        };

        const detail::TSInputEndpointOps endpoint_tsb_ops{
            .name = "TSB",
            .supports_input_projection = true,
            .named_value_projection = true,
            .value_open = '{',
            .value_close = '}',
            .child_count = &tsb_endpoint_child_count,
            .key_at = &tsb_endpoint_key_at,
            .find_key = &tsb_endpoint_find_key,
            .child_schema = &tsb_endpoint_child_schema,
            .target_child = &tsb_target_child_at,
            .reference = &input_tsb_reference,
            .to_python = python_forwarder<&PythonOps::TSData::input_bundle_to_python>,
            .delta_to_python = python_forwarder<&PythonOps::TSData::input_bundle_delta_to_python>,
            .value_as_delta_to_python = python_forwarder<&PythonOps::TSData::input_bundle_value_as_delta_to_python>,
        };

        const detail::TSInputEndpointOps endpoint_ref_ops{
            .name = "REF",
            .child_count = &no_endpoint_child_count,
            .key_at = &no_endpoint_key_at,
            .find_key = &no_endpoint_find_key,
            .child_schema = &no_endpoint_child_schema,
            .reference = &input_leaf_reference,
        };

        const detail::TSInputEndpointOps endpoint_signal_ops{
            .name = "SIGNAL",
            .child_count = &no_endpoint_child_count,
            .key_at = &no_endpoint_key_at,
            .find_key = &no_endpoint_find_key,
            .child_schema = &no_endpoint_child_schema,
            .reference = &input_leaf_reference,
        };

        [[nodiscard]] const detail::TSInputEndpointOps &input_endpoint_ops_for(const TSValueTypeMetaData *schema)
        {
            static constexpr std::size_t kind_count = ts_kind_index(TSTypeKind::SIGNAL) + 1U;
            static const std::array<const detail::TSInputEndpointOps *, kind_count> table{
                &endpoint_ts_ops,
                &endpoint_tss_ops,
                &endpoint_tsd_ops,
                &endpoint_tsl_ops,
                &endpoint_tsw_ops,
                &endpoint_tsb_ops,
                &endpoint_ref_ops,
                &endpoint_signal_ops,
            };

            if (schema == nullptr) { throw std::logic_error("TSInput endpoint ops require a schema"); }
            const auto index = ts_kind_index(schema->kind);
            if (index >= table.size() || table[index] == nullptr)
            {
                throw std::logic_error("TSInput endpoint ops are not registered for the schema kind");
            }
            return *table[index];
        }

        [[nodiscard]] const detail::TSInputEndpointOps &
        non_peered_input_endpoint_ops_for(const TSEndpointSchema &endpoint_schema)
        {
            if (endpoint_schema.is_peered())
            {
                throw std::logic_error("TSInput non-peered endpoint ops requested for a peered endpoint");
            }

            const auto &ops = input_endpoint_ops_for(endpoint_schema.schema());
            if (!ops.supports_input_projection)
            {
                throw std::logic_error("TSInput non-peered endpoint ops are not available for this shape");
            }
            return ops;
        }

        [[nodiscard]] TSRoleTypeRef regular_ts_data_type_for(const TSValueTypeMetaData *schema)
        {
            return schema != nullptr ? TSDataPlanFactory::instance().data_type_for(schema).as_role()
                                     : TSRoleTypeRef{};
        }

        [[nodiscard]] ValueTypeRef regular_value_binding_for(const TSValueTypeMetaData *schema)
        {
            return schema != nullptr ? ValuePlanFactory::instance().type_for(schema->value_schema) : nullptr;
        }

        [[nodiscard]] ValueTypeRef realized_input_value_binding_for(const ValueTypeMetaData *schema)
        {
            if (schema == nullptr) { return {}; }
            if (const auto *snapshot = active_type_realization(); snapshot != nullptr)
            {
                if (const auto realized = value_type_for_active_realization(schema)) { return realized; }
            }
            return ValuePlanFactory::instance().type_for(schema);
        }

        [[nodiscard]] ValueTypeRef realized_input_key_binding_for(const TSValueTypeMetaData &schema)
        {
            const auto *key_schema = schema.kind == TSTypeKind::TSS
                                         ? schema.value_schema != nullptr
                                               ? schema.value_schema->element_type
                                               : nullptr
                                         : schema.kind == TSTypeKind::TSD ? schema.key_type() : nullptr;
            const auto binding = realized_input_value_binding_for(key_schema);
            if (!binding) { throw std::logic_error("TSInput owned keyed binding is not resolved"); }
            return binding;
        }

        [[nodiscard]] bool fixed_migrated_schema(const TSValueTypeMetaData *schema) noexcept;
        [[nodiscard]] const MemoryUtils::StoragePlan &input_storage_plan(const TSEndpointSchema &endpoint_schema);
        [[nodiscard]] TSRoleTypeRef input_storage_type_for(const TSEndpointSchema         &endpoint_schema,
                                                           const MemoryUtils::StoragePlan &root_plan,
                                                           std::size_t storage_offset,
                                                           bool root_record,
                                                           TypeRole storage_role);

        [[nodiscard]] TSRoleTypeRef owned_element_type_for(const TSValueTypeMetaData &schema,
                                                           TypeRole storage_role)
        {
            const auto *element_schema = schema.element_ts();
            if (element_schema == nullptr)
            {
                throw std::logic_error("TSInput owned dynamic element schema is not resolved");
            }
            const auto endpoint = TSEndpointSchema::local(element_schema);
            const auto &plan = input_storage_plan(endpoint);
            return input_storage_type_for(endpoint, plan, 0, true, storage_role);
        }

        [[nodiscard]] const MemoryUtils::StoragePlan &
        owned_input_storage_plan(const TSValueTypeMetaData &schema)
        {
            const bool scalar = schema.kind == TSTypeKind::TS || schema.kind == TSTypeKind::SIGNAL ||
                                schema.kind == TSTypeKind::REF;
            if (scalar)
            {
                const auto value = realized_input_value_binding_for(schema.value_schema);
                if (!value) { throw std::logic_error("TSInput owned scalar value binding is not resolved"); }
                auto builder = MemoryUtils::named_tuple();
                builder.reserve(2);
                builder.add_field("value", value.checked_plan());
                builder.add_field("tracking", MemoryUtils::plan_for<TSDataTracking>());
                return builder.build();
            }
            if (schema.kind == TSTypeKind::TSB ||
                (schema.kind == TSTypeKind::TSL && !schema.is_unbounded_tsl()))
            {
                const auto *plan = ts_data_plan_factory_detail::synthesise_fixed_plan(
                    schema, TypeRole::Input);
                if (plan == nullptr) { throw std::logic_error("TSInput owned fixed storage plan is not resolved"); }
                return *plan;
            }

            if (schema.kind == TSTypeKind::TSS)
            {
                const auto *plan = ts_data_plan_factory_detail::synthesise_slot_plan(
                    schema, realized_input_key_binding_for(schema));
                if (plan == nullptr) { throw std::logic_error("TSInput owned TSS plan is not resolved"); }
                return *plan;
            }
            if (schema.kind == TSTypeKind::TSD)
            {
                const auto *plan = ts_data_plan_factory_detail::synthesise_slot_tsd_plan(
                    schema, realized_input_key_binding_for(schema),
                    owned_element_type_for(schema, TypeRole::Input));
                if (plan == nullptr) { throw std::logic_error("TSInput owned TSD plan is not resolved"); }
                return *plan;
            }
            if (schema.is_unbounded_tsl())
            {
                const auto *plan = ts_data_plan_factory_detail::synthesise_dynamic_list_plan(schema);
                if (plan == nullptr)
                {
                    throw std::logic_error("TSInput owned dynamic TSL plan is not resolved");
                }
                return *plan;
            }
            if (schema.kind == TSTypeKind::TSW)
            {
                const auto *plan = ts_data_plan_factory_detail::synthesise_window_plan(
                    schema, realized_input_value_binding_for(schema.value_type));
                if (plan == nullptr) { throw std::logic_error("TSInput owned TSW plan is not resolved"); }
                return *plan;
            }

            const auto type = regular_ts_data_type_for(&schema);
            if (!type) { throw std::logic_error("TSInput owned endpoint storage requires a TSData type"); }
            return type.checked_plan();
        }

        [[nodiscard]] TSRoleTypeRef input_data_type_for(const TSEndpointSchema         &endpoint_schema,
                                                        const MemoryUtils::StoragePlan &root_plan,
                                                        std::size_t storage_offset,
                                                        TypeRole storage_role,
                                                        std::string_view implementation_label);
        [[nodiscard]] std::string child_component_name(const TSValueTypeMetaData *schema, std::size_t index)
        {
            if (schema != nullptr && schema->kind == TSTypeKind::TSB)
            {
                return fmt::format("field_{}", index);
            }
            return fmt::format("element_{}", index);
        }

        [[nodiscard]] std::size_t child_storage_offset(const TSEndpointSchema           &endpoint_schema,
                                                       const MemoryUtils::StoragePlan   &storage_plan,
                                                       std::size_t                       index)
        {
            const auto *schema = endpoint_schema.schema();
            const auto *component = storage_plan.find_component(child_component_name(schema, index));
            if (component == nullptr)
            {
                throw std::logic_error("TSInput storage plan is missing a child component");
            }
            return component->offset;
        }

        struct MixedListDeltaCache
        {
            DateTime              time{MIN_DT};
            std::vector<DateTime> slot_times{};
            std::vector<Value>    slots{};
        };

        inline constexpr std::size_t kNoMixedCacheOffset = std::numeric_limits<std::size_t>::max();

        [[nodiscard]] bool endpoint_schemas_equivalent(const TSEndpointSchema &lhs,
                                                       const TSEndpointSchema &rhs) noexcept
        {
            if (lhs.role() != rhs.role() || lhs.schema() != rhs.schema() ||
                lhs.child_count() != rhs.child_count())
            {
                return false;
            }
            for (std::size_t index = 0; index < lhs.child_count(); ++index)
            {
                if (!endpoint_schemas_equivalent(lhs.child(index), rhs.child(index))) { return false; }
            }
            return true;
        }

        [[nodiscard]] bool mixed_fixed_list(const TSEndpointSchema &endpoint_schema) noexcept
        {
            const auto *schema = endpoint_schema.schema();
            if (endpoint_schema.is_peered() || endpoint_schema.is_local() || schema == nullptr ||
                schema->kind != TSTypeKind::TSL || schema->is_unbounded_tsl() ||
                endpoint_schema.child_count() <= 1)
            {
                return false;
            }
            const auto &first = endpoint_schema.child(0);
            for (std::size_t index = 1; index < endpoint_schema.child_count(); ++index)
            {
                if (!endpoint_schemas_equivalent(first, endpoint_schema.child(index))) { return true; }
            }
            return false;
        }

        [[nodiscard]] std::size_t mixed_cache_offset(const MemoryUtils::StoragePlan &storage_plan)
        {
            const auto *component = storage_plan.find_component("mixed_delta_cache");
            if (component == nullptr)
            {
                throw std::logic_error("TSInput mixed-list storage plan is missing mixed_delta_cache");
            }
            return component->offset;
        }

        [[nodiscard]] std::size_t tracking_offset(const MemoryUtils::StoragePlan &storage_plan)
        {
            const auto *component = storage_plan.find_component("tracking");
            if (component == nullptr) { throw std::logic_error("TSInput storage plan is missing tracking"); }
            return component->offset;
        }

        [[nodiscard]] const MemoryUtils::StoragePlan &input_storage_plan(const TSEndpointSchema &endpoint_schema)
        {
            if (endpoint_schema.is_peered())
            {
                const auto *schema = endpoint_schema.schema();
                if (schema == nullptr)
                {
                    throw std::logic_error("TSInput peered endpoint storage requires a TSData schema");
                }
                return detail::target_link_storage_plan_for(schema->kind);
            }
            if (endpoint_schema.is_local())
            {
                const auto *schema = endpoint_schema.schema();
                if (schema == nullptr)
                {
                    throw std::logic_error("TSInput owned endpoint storage requires a TSData schema");
                }
                return owned_input_storage_plan(*schema);
            }

            const auto *schema = endpoint_schema.schema();
            if (schema != nullptr && schema->kind == TSTypeKind::TSD)
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::logic_error("TSInput non-peered TSD storage requires one element annotation");
                }
                const auto element_type = input_storage_type_for(
                    endpoint_schema.child(0), input_storage_plan(endpoint_schema.child(0)), 0, true,
                    TypeRole::Input);
                if (!element_type)
                {
                    throw std::logic_error("TSInput non-peered TSD element type is not resolved");
                }
                const auto *plan = ts_data_plan_factory_detail::synthesise_slot_tsd_plan(
                    *schema, realized_input_key_binding_for(*schema), element_type);
                if (plan == nullptr)
                {
                    throw std::logic_error("TSInput non-peered TSD storage plan is not resolved");
                }
                return *plan;
            }
            if (schema != nullptr && schema->is_unbounded_tsl())
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::logic_error(
                        "TSInput non-peered dynamic TSL storage requires one element annotation");
                }
                const auto *plan =
                    ts_data_plan_factory_detail::synthesise_dynamic_list_plan(*schema);
                if (plan == nullptr)
                {
                    throw std::logic_error(
                        "TSInput non-peered dynamic TSL storage plan is not resolved");
                }
                return *plan;
            }

            const bool  mixed_list = mixed_fixed_list(endpoint_schema);
            auto        builder    = MemoryUtils::named_tuple();
            builder.reserve(endpoint_schema.children().size() + 1 + static_cast<std::size_t>(mixed_list));
            for (std::size_t index = 0; index < endpoint_schema.children().size(); ++index)
            {
                builder.add_field(child_component_name(schema, index),
                                  input_storage_plan(endpoint_schema.children()[index]));
            }
            if (mixed_list)
            {
                builder.add_field("mixed_delta_cache", MemoryUtils::plan_for<MixedListDeltaCache>());
            }
            builder.add_field("tracking", MemoryUtils::plan_for<TSDataTracking>());
            return builder.build();
        }

        // Cached child descriptor for a non-peered TSInput binding. Instances
        // live in process-lifetime binding contexts, not per input allocation
        // or per tick; keep this as schema/binding pointers plus offsets only.
        // Runtime child payload and validity live in the storage plan.
        struct InputChild
        {
            const TSValueTypeMetaData *schema{nullptr};
            TSRoleTypeRef           input_type{};
            TSRoleTypeRef           regular_type{};
            ValueTypeRef regular_value_binding{nullptr};
            std::size_t                data_offset{0};
            bool                       target_link{false};
            bool                       direct_child_memory{false};
            bool                       local_storage{false};

            // Embedded child operations already include their offset from the root.
            [[nodiscard]] std::size_t storage_base_offset() const noexcept
            {
                return direct_child_memory && local_storage ? data_offset : 0;
            }
        };

        struct InputBundleDeltaSurface
        {
            IndexedValueOps ops{};
        };

        struct InputBindingContext;
        struct InputListDeltaSurface
        {
            const InputBindingContext *parent{};
            SetValueOps                removed_set_ops{};
            IndexedValueOps            list_delta_bundle_ops{};
            ValueTypeRef               removed_set_binding{}, removed_owned_binding{}, modified_map_binding{};
            TSRoleTypeRef              local_map_child_type{};
            std::size_t                mixed_cache_offset{kNoMixedCacheOffset};
            ValueTypeRef               canonical_delta() const;
            std::size_t                candidate_count(const void *) const { return ordinal_keys.size(); }
            std::size_t                candidate(const void *, std::size_t i) const { return i; }
            const std::int64_t        &index_key(const void *, std::size_t i) const { return ordinal_keys.at(i); }
            const std::int64_t        *changed_size(const void *) const { return nullptr; }
            bool                       is_removed(const void *memory, std::size_t index) const;

            MapValueOps               map_ops{};
            SetValueOps               key_set_ops{};
            ValueTypeRef ordinal_key_binding{nullptr};
            ValueTypeRef map_value_binding{nullptr};
            ValueTypeRef key_set_binding{nullptr};
            std::vector<std::int64_t> ordinal_keys{};
        };

        class InputDeltaSurface
        {
          public:
            enum class Kind : std::uint8_t
            {
                Empty,
                Bundle,
                List,
            };

            InputDeltaSurface() noexcept = default;
            InputDeltaSurface(const InputDeltaSurface &) = delete;
            InputDeltaSurface &operator=(const InputDeltaSurface &) = delete;
            InputDeltaSurface(InputDeltaSurface &&) = delete;
            InputDeltaSurface &operator=(InputDeltaSurface &&) = delete;

            ~InputDeltaSurface() noexcept { destroy(); }

            [[nodiscard]] Kind kind() const noexcept { return kind_; }

            [[nodiscard]] InputBundleDeltaSurface &emplace_bundle()
            {
                destroy();
                std::construct_at(&storage_.bundle);
                kind_ = Kind::Bundle;
                return storage_.bundle;
            }

            [[nodiscard]] InputListDeltaSurface &emplace_list()
            {
                destroy();
                std::construct_at(&storage_.list);
                kind_ = Kind::List;
                return storage_.list;
            }

            [[nodiscard]] InputBundleDeltaSurface &bundle() noexcept { return storage_.bundle; }
            [[nodiscard]] const InputBundleDeltaSurface &bundle() const noexcept { return storage_.bundle; }
            [[nodiscard]] InputListDeltaSurface &list() noexcept { return storage_.list; }
            [[nodiscard]] const InputListDeltaSurface &list() const noexcept { return storage_.list; }

          private:
            union Storage
            {
                InputBundleDeltaSurface bundle;
                InputListDeltaSurface   list;

                Storage() noexcept {}
                ~Storage() noexcept {}
            };

            void destroy() noexcept
            {
                switch (kind_)
                {
                    case Kind::Bundle:
                        std::destroy_at(&storage_.bundle);
                        break;
                    case Kind::List:
                        std::destroy_at(&storage_.list);
                        break;
                    case Kind::Empty:
                        break;
                }
                kind_ = Kind::Empty;
            }

            Kind    kind_{Kind::Empty};
            Storage storage_{};
        };

        struct InputBindingContext
        {
            const TSValueTypeMetaData        *schema{nullptr};
            const detail::TSInputEndpointOps *endpoint_ops{nullptr};
            TSDataLayout                      layout{};
            FixedTSBDataLayout                bundle_layout{};
            IndexedTSDataOps                  ts_data_ops{};
            IndexedValueOps                   value_ops{};
            InputDeltaSurface                 delta{};
            ValueTypeRef value_binding{nullptr};
            ValueTypeRef delta_binding{nullptr};
            std::vector<InputChild>           children{};
        };

        using TargetLinkContext = detail::TSInputTargetLinkContext;
        using TargetLinkContextOwner = detail::TSInputTargetLinkContextOwner;
        using TargetLinkContextCache = std::unordered_map<std::string, TargetLinkContextOwner>;
        using InputBindingContextCache = std::unordered_map<std::string, std::unique_ptr<InputBindingContext>>;
        using TSInputBuilderCache = std::unordered_map<std::string, std::unique_ptr<TSInputBuilder>>;

        [[nodiscard]] TargetLinkContextCache &target_link_context_cache()
        {
            static TargetLinkContextCache cache;
            return cache;
        }

        [[nodiscard]] TypeSystemMutex &target_link_context_cache_mutex()
        {
            static TypeSystemMutex mutex;
            return mutex;
        }

        [[nodiscard]] InputBindingContextCache &input_binding_context_cache()
        {
            static InputBindingContextCache cache;
            return cache;
        }

        [[nodiscard]] TypeSystemRecursiveMutex &input_binding_context_cache_mutex()
        {
            static TypeSystemRecursiveMutex mutex;
            return mutex;
        }

        [[nodiscard]] TSInputBuilderCache &input_builder_cache()
        {
            static TSInputBuilderCache cache;
            return cache;
        }

        [[nodiscard]] TypeSystemMutex &input_builder_cache_mutex()
        {
            static TypeSystemMutex mutex;
            return mutex;
        }

        void clear_input_binding_caches() noexcept
        {
            {
                std::lock_guard lock{target_link_context_cache_mutex()};
                target_link_context_cache().clear();
            }
            {
                std::lock_guard lock{input_binding_context_cache_mutex()};
                input_binding_context_cache().clear();
            }
            {
                std::lock_guard lock{input_builder_cache_mutex()};
                input_builder_cache().clear();
            }
        }

        [[nodiscard]] const InputBindingContext *input_context_for(const TSDataOps *ops) noexcept;
        [[nodiscard]] const InputBindingContext *input_context_for(TSRoleTypeRef type) noexcept;
        [[nodiscard]] const TargetLinkContext *target_context_for(TSRoleTypeRef type) noexcept;

        [[nodiscard]] const void *advance(const void *memory, std::size_t offset) noexcept
        {
            return static_cast<const std::byte *>(memory) + offset;
        }

        [[nodiscard]] void *advance(void *memory, std::size_t offset) noexcept
        {
            return static_cast<std::byte *>(memory) + offset;
        }

        [[nodiscard]] const detail::TSInputTargetLinkStorage *target_storage(const TSDataView &view) noexcept
        {
            const auto *context = target_context_for(view.storage_type());
            return context != nullptr && view.data() != nullptr
                       ? detail::target_link_storage_at(*context, view.data())
                       : nullptr;
        }

        [[nodiscard]] detail::TSInputTargetLinkStorage *mutable_target_storage(const TSDataView &view)
        {
            const auto *context = target_context_for(view.storage_type());
            return context != nullptr && view.data() != nullptr
                       ? detail::target_link_storage_at(*context, const_cast<void *>(view.data()))
                       : nullptr;
        }

        [[nodiscard]] const detail::TSInputTargetLinkStorage *child_target_storage(const InputChild &child,
                                                                                   const void       *memory) noexcept
        {
            if (!child.target_link || memory == nullptr) { return nullptr; }
            const auto *context = target_context_for(child.input_type);
            return context != nullptr ? detail::target_link_storage_at(*context, memory) : nullptr;
        }

        [[nodiscard]] TSDataView child_producer_view(const InputChild &child, const void *memory) noexcept
        {
            const auto *link = child_target_storage(child, memory);
            return link != nullptr ? link->producer_view() : TSDataView{};
        }

        [[nodiscard]] const TSDataLayout *input_layout(const void *context) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            return state->schema->kind == TSTypeKind::TSB
                       ? static_cast<const TSDataLayout *>(&state->bundle_layout)
                       : &state->layout;
        }

        [[nodiscard]] const TSDataTracking *input_tracking(const void *context, const void *memory) noexcept
        {
            return MemoryUtils::cast<TSDataTracking>(advance(memory, input_layout(context)->tracking_offset));
        }

        [[nodiscard]] TSDataTracking *input_mutable_tracking(const void *context, void *memory) noexcept
        {
            return MemoryUtils::cast<TSDataTracking>(advance(memory, input_layout(context)->tracking_offset));
        }

        [[nodiscard]] TSRoleTypeRef input_value_storage_type(const void *context,
                                                                const void *memory,
                                                                std::size_t index) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size()) { return {}; }
            const auto &child = state->children[index];
            if (!child.target_link) { return child.input_type; }
            const auto producer = child_producer_view(child, memory);
            return producer.valid() ? producer.storage_type() : child.regular_type;
        }

        [[nodiscard]] const void *input_element_memory(const void *context,
                                                       const void *memory,
                                                       std::size_t index) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size()) { return nullptr; }
            const auto &child = state->children[index];
            if (!child.target_link)
            {
                return child.direct_child_memory && child.local_storage && memory != nullptr
                           ? advance(memory, child.data_offset)
                           : memory;
            }
            return child_producer_view(child, memory).data();
        }

        [[nodiscard]] const void *input_element_storage_memory(const void *context,
                                                               const void *memory,
                                                               std::size_t index) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size() || memory == nullptr) { return nullptr; }
            const auto &child = state->children[index];
            // Embedded records use root-relative ops. Independently planned
            // children use their local allocation base.
            return advance(memory, child.storage_base_offset());
        }

        [[nodiscard]] TSDataView input_indexed_child_view(const void *context, const void *memory,
                                                           std::size_t index) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size()) { return {}; }
            const auto &child = state->children[index];
            const auto *link = child_target_storage(child, memory);
            // Indexed traversal can be used to form a REF before the keyed
            // producer arrives. Keep the endpoint and let its ops read the
            // producer, including changes owned only by the link.
            if (link != nullptr && link->tracks_keyed_producer() &&
                (link->bound() || link->structural_transition_active()))
            {
                return {child.input_type, input_element_storage_memory(context, memory, index)};
            }
            return {input_value_storage_type(context, memory, index), input_element_memory(context, memory, index)};
        }

        [[nodiscard]] TSRoleTypeRef input_indexed_child_binding(const void *context, const void *memory,
                                                               std::size_t index) noexcept
        {
            return input_indexed_child_view(context, memory, index).storage_type();
        }

        [[nodiscard]] const void *input_indexed_child_memory(const void *context, const void *memory,
                                                             std::size_t index) noexcept
        {
            return input_indexed_child_view(context, memory, index).data();
        }

        [[nodiscard]] std::size_t input_owned_child_count(const void *context, const void *) noexcept
        {
            return static_cast<const InputBindingContext *>(context)->children.size();
        }

        [[nodiscard]] detail::TSDataOwnedChild input_owned_child_at(const void *context,
                                                                    void       *memory,
                                                                    std::size_t index) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (memory == nullptr || index >= state->children.size()) { return {}; }
            return detail::TSDataOwnedChild{
                .type = state->children[index].input_type,
                .data = const_cast<void *>(input_element_storage_memory(context, memory, index)),
            };
        }

        [[nodiscard]] bool input_cancel_child_modified(const void *context, void *memory, std::size_t,
                                                       DateTime time)
        {
            auto &tracking = *input_mutable_tracking(context, memory);
            if (time == MIN_DT || tracking.last_modified_time != time) { return false; }

            // An assembled input derives its clock from its children. Read
            // their own tracking, including a sibling's withdrawal stamp
            // even when that sibling contributes no value to the delta.
            DateTime latest = MIN_DT;
            const auto count = input_owned_child_count(context, memory);
            for (std::size_t index = 0; index < count; ++index)
            {
                const auto child = input_owned_child_at(context, memory, index);
                const auto &ops = *child.type.ops();
                const auto &state = *ops.tracking_impl(ops.context, child.data);
                if (state.last_modified_time == time || state.cleared_at(time)) { return false; }
                latest = std::max(latest, state.last_modified_time);
            }
            tracking.last_modified_time = latest;
            if (tracking.last_empty_delta_time == time) { tracking.last_empty_delta_time = MIN_DT; }
            return true;
        }

        [[nodiscard]] DynamicStorageMetrics input_dynamic_storage_metrics(const void *context,
                                                                          const void *memory) noexcept
        {
            DynamicStorageMetrics result{};
            if (context == nullptr || memory == nullptr) { return result; }
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (!state->endpoint_ops->named_value_projection &&
                state->delta.list().mixed_cache_offset != kNoMixedCacheOffset)
            {
                const auto *cache = MemoryUtils::cast<MixedListDeltaCache>(
                    advance(memory, state->delta.list().mixed_cache_offset));
                result.live_bytes += cache->slot_times.size() * sizeof(DateTime);
                result.reserved_bytes += cache->slot_times.capacity() * sizeof(DateTime);
                result.live_bytes += cache->slots.size() * sizeof(Value);
                result.reserved_bytes += cache->slots.capacity() * sizeof(Value);
                for (const auto &entry : cache->slots) { result += entry.dynamic_storage_metrics(); }
            }
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                const auto  child_type = state->children[index].input_type;
                const void *child_data = input_element_storage_memory(context, memory, index);
                if (!child_type || child_data == nullptr) { continue; }
                const auto &ops = *child_type.ops();
                if (ops.dynamic_storage_metrics_impl != nullptr)
                {
                    result += ops.dynamic_storage_metrics_impl(ops.context, child_data);
                }
            }
            return result;
        }

        [[nodiscard]] const detail::TSDataOwnershipOps &input_ownership_ops() noexcept
        {
            static const detail::TSDataOwnershipOps ops{
                .child_count = &input_owned_child_count,
                .child_at = &input_owned_child_at,
                .cancel_child_modified = &input_cancel_child_modified,
            };
            return ops;
        }

        [[nodiscard]] std::size_t input_inspection_field_count(const void *context) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            return state->schema->kind == TSTypeKind::TSB
                       ? state->bundle_layout.fields.size()
                       : 0;
        }

        [[nodiscard]] TSDataInspectionField input_inspection_field_at(
            const void *context, std::size_t index)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (state->schema->kind != TSTypeKind::TSB ||
                index >= state->bundle_layout.fields.size())
                throw std::out_of_range("input TSData inspection field index is out of range");
            const auto &field = state->bundle_layout.fields[index];
            return TSDataInspectionField{
                .name = state->schema->fields()[index].name,
                .data_offset = state->children[index].storage_base_offset(),
                .type = field.type,
            };
        }

        [[nodiscard]] const TSDataInspectionOps &input_inspection_ops() noexcept
        {
            static const TSDataInspectionOps ops{
                .field_count_impl = &input_inspection_field_count,
                .field_at_impl = &input_inspection_field_at,
            };
            return ops;
        }

        [[nodiscard]] void *input_mutable_element_memory(const void *context,
                                                         void *memory,
                                                         std::size_t index) noexcept
        {
            return const_cast<void *>(input_indexed_child_memory(context, memory, index));
        }

        [[nodiscard]] bool input_has_current_value(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                const auto type = input_value_storage_type(context, memory, index);
                const auto *data    = input_element_memory(context, memory, index);
                if (!type || data == nullptr) { continue; }
                const auto &ops = *type.ops();
                if (ops.has_current_value_impl(ops.context, data)) { return true; }
            }
            return false;
        }

        // One-level check over the direct children of an indexed (TSB/TSL)
        // input: each child is asked for ``valid``, never for its own
        // ``all_valid``. See ts_data_fixed_structured_ops.cpp for the contract.
        [[nodiscard]] bool input_all_valid(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (!input_has_current_value(context, memory)) { return false; }
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                const auto type = input_value_storage_type(context, memory, index);
                const auto *data    = input_element_memory(context, memory, index);
                if (!type || data == nullptr) { return false; }
                const auto &ops = *type.ops();
                if (!ops.has_current_value_impl(ops.context, data)) { return false; }
            }
            return true;
        }

        [[nodiscard]] const void *input_value_memory(const void *, const void *memory) noexcept { return memory; }
        [[nodiscard]] void *input_mutable_value_memory(const void *, void *memory) noexcept { return memory; }
        [[nodiscard]] const void *input_delta_memory(const void *, const void *memory) noexcept { return memory; }
        [[nodiscard]] void *input_mutable_delta_memory(const void *, void *memory) noexcept { return memory; }


        [[nodiscard]] std::size_t input_indexed_size(const void *context, const void *) noexcept
        {
            return static_cast<const InputBindingContext *>(context)->children.size();
        }

        [[nodiscard]] ValueTypeRef input_value_element_binding(const void *context,
                                                                          const void *memory,
                                                                          std::size_t index) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size()) { return nullptr; }
            const auto &child = state->children[index];
            if (!child.target_link)
            {
                const auto *ops = child.input_type.ops();
                const auto *layout = ops != nullptr ? ops->layout_impl(ops->context) : nullptr;
                return layout != nullptr ? layout->value_binding : ValueTypeRef{};
            }
            const auto producer = child_producer_view(child, memory);
            return producer.valid() ? producer.value().binding() : child.regular_value_binding;
        }

        [[nodiscard]] const void *input_value_element_at(const void *context,
                                                         const void *memory,
                                                         std::size_t index) noexcept
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size()) { return nullptr; }
            const auto &child = state->children[index];
            if (!child.target_link)
            {
                const auto &ops = *child.input_type.ops();
                // Same validity rule for DIRECT children: an invalid child
                // is UNSET in the assembled value, never a default.
                const void *child_memory = child.direct_child_memory && child.local_storage && memory != nullptr
                                               ? advance(memory, child.data_offset)
                                               : memory;
                if (!ops.has_current_value_impl(ops.context, child_memory)) { return nullptr; }
                return ops.value_memory_impl(ops.context, child_memory);
            }
            // A bound-but-INVALID child is UNSET in the assembled value
            // (Bundle field validity, core_concepts.rst): never a default.
            const auto producer = child_producer_view(child, memory);
            return producer.has_current_value() ? producer.value().data() : nullptr;
        }

        [[nodiscard]] ValueView input_value_project_value(const void *context, const void *memory, std::size_t index)
        {
            return ValueView{input_value_element_binding(context, memory, index),
                             input_value_element_at(context, memory, index)};
        }

        [[nodiscard]] Range<ValueView> input_value_make_range(const void *context, const void *memory)
        {
            return Range<ValueView>{.context = context, .memory = memory, .limit = input_indexed_size(context, memory),
                                    .predicate = nullptr, .projector = &input_value_project_value};
        }

        [[nodiscard]] std::size_t input_value_hash(const void *context, const void *memory)
        {
            std::size_t seed = 0;
            const auto  size = input_indexed_size(context, memory);
            for (std::size_t index = 0; index < size; ++index)
            {
                const auto binding = input_value_element_binding(context, memory, index);
                const auto *child   = input_value_element_at(context, memory, index);
                const auto  value   = child != nullptr && binding != nullptr ? binding.ops_ref().hash(child) : 0;
                seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            }
            return seed;
        }

        [[nodiscard]] bool input_value_equals(const void *context, const void *lhs, const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
            return fallback_on_exception(false, [&] {
                const auto size = input_indexed_size(context, lhs);
                if (input_indexed_size(context, rhs) != size) { return false; }
                for (std::size_t index = 0; index < size; ++index)
                {
                    const auto binding = input_value_element_binding(context, lhs, index);
                    const auto *a       = input_value_element_at(context, lhs, index);
                    const auto *b       = input_value_element_at(context, rhs, index);
                    if (a == nullptr || b == nullptr)
                    {
                        if (a != b) { return false; }
                        continue;
                    }
                    if (binding == nullptr || !binding.ops_ref().equals(a, b)) { return false; }
                }
                return true;
            });
        }

        [[nodiscard]] std::partial_ordering input_value_compare(const void *context,
                                                                const void *lhs,
                                                                const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
            return fallback_on_exception(std::partial_ordering::unordered, [&] {
                const auto size = std::min(input_indexed_size(context, lhs), input_indexed_size(context, rhs));
                for (std::size_t index = 0; index < size; ++index)
                {
                    const auto binding = input_value_element_binding(context, lhs, index);
                    const auto *a       = input_value_element_at(context, lhs, index);
                    const auto *b       = input_value_element_at(context, rhs, index);
                    if (const auto order = value_ops_detail::null_order(a, b)) { return *order; }
                    if (binding == nullptr)
                    {
                        if (a != b) { return std::partial_ordering::unordered; }
                        continue;
                    }
                    const auto order = binding.ops_ref().compare(a, b);
                    if (order != 0) { return order; }
                }
                const auto lhs_size = input_indexed_size(context, lhs);
                const auto rhs_size = input_indexed_size(context, rhs);
                if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                return std::partial_ordering::equivalent;
            });
        }

        [[nodiscard]] std::string input_value_to_string(const void *context, const void *memory)
        {
            if (memory == nullptr) { return {}; }
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &endpoint_ops = *state->endpoint_ops;
            const bool  named = endpoint_ops.named_value_projection;
            fmt::memory_buffer out;
            fmt::format_to(std::back_inserter(out), "{}", endpoint_ops.value_open);
            const auto size = input_indexed_size(context, memory);
            for (std::size_t index = 0; index < size; ++index)
            {
                if (index > 0) { fmt::format_to(std::back_inserter(out), ", "); }
                if (named)
                {
                    const auto key = endpoint_ops.key_at != nullptr ? endpoint_ops.key_at(state->schema, index)
                                                                     : std::string_view{};
                    fmt::format_to(std::back_inserter(out), "{}: ", key);
                }
                const auto binding = input_value_element_binding(context, memory, index);
                const auto *child   = input_value_element_at(context, memory, index);
                if (binding != nullptr && child != nullptr)
                {
                    fmt::format_to(std::back_inserter(out), "{}", binding.ops_ref().to_string(child));
                }
            }
            fmt::format_to(std::back_inserter(out), "{}", endpoint_ops.value_close);
            return fmt::to_string(out);
        }

        [[nodiscard]] ValueTypeRef input_canonical_value_type(const void *, ValueTypeRef view_type)
        {
            const auto type = ValuePlanFactory::instance().type_for(view_type.schema());
            if (!type) { throw std::logic_error("TSInput projected value has no canonical owning type"); }
            return type;
        }

        [[nodiscard]] Value build_input_value_snapshot(const void *context,
                                                       ValueTypeRef binding,
                                                       const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (binding.schema() != state->schema->value_schema)
            {
                throw std::logic_error("TSInput value snapshot requires the canonical parent value schema");
            }

            if (state->endpoint_ops->named_value_projection)
            {
                BundleBuilder builder{binding};
                for (std::size_t index = 0; index < state->children.size(); ++index)
                {
                    auto child_view = input_value_project_value(context, memory, index);
                    if (!child_view.has_value()) { continue; }
                    builder.set(index, Value{child_view});
                }
                return builder.build();
            }

            const auto &plan = binding.checked_plan();
            if (!plan.is_array() || plan.array_count() != state->children.size())
            {
                throw std::logic_error("TSInput fixed-list snapshot requires a matching canonical array plan");
            }
            if (!plan.can_default_construct() || !plan.array_element_plan().can_default_construct())
            {
                throw std::logic_error(
                    "TSInput fixed-list snapshot cannot default-fill invalid children for this canonical element type");
            }
            Value snapshot{binding};
            auto *bytes = static_cast<std::byte *>(const_cast<void *>(snapshot.view().data()));
            const auto &element_plan = plan.array_element_plan();
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                auto child_view = input_value_project_value(context, memory, index);
                if (!child_view.has_value()) { continue; }
                Value child{child_view};
                element_plan.copy_assign(bytes + plan.element_offset(index), child.view().data());
            }
            return snapshot;
        }

        void input_value_copy_construct_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
        {
            Value snapshot = build_input_value_snapshot(context, binding, memory);
            binding.copy_construct_at(dst, snapshot.view().data());
        }

        void input_value_copy_assign_view(const void *context,
                                          const ValueTypeRef &binding,
                                          void *dst,
                                          const void *memory)
        {
            Value snapshot = build_input_value_snapshot(context, binding, memory);
            binding.copy_assign_at(dst, snapshot.view().data());
        }

        [[nodiscard]] ValueTypeRef input_child_delta_binding(const void *context,
                                                                        const void *memory,
                                                                        std::size_t index)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size()) { return nullptr; }
            const auto &child = state->children[index];
            const auto  kind  = child.input_type ? child.input_type.schema()->kind : TSTypeKind::TS;
            const auto  type =
                (child.target_link &&
                 (kind == TSTypeKind::TSS || kind == TSTypeKind::TSD ||
                  kind == TSTypeKind::TSL || kind == TSTypeKind::TSB))
                    ? child.input_type
                    : input_value_storage_type(context, memory, index);
            if (!type) { return nullptr; }
            const auto &ops = *type.ops();
            const auto *layout = ops.layout_impl(ops.context);
            return layout != nullptr ? layout->delta_binding : nullptr;
        }

        [[nodiscard]] bool input_child_modified_for_parent_time(const void *context,
                                                                const void *memory,
                                                                std::size_t index)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (index >= state->children.size()) { return false; }
            const DateTime time = input_tracking(context, memory)->last_modified_time;
            const auto    *link = child_target_storage(state->children[index], memory);
            // A link's stamp also records its withdrawal. Only a set or
            // dictionary child reports that, as removals (TS-15); any other
            // child without a value has no delta (TS-17, hgraph#2058).
            if (link != nullptr && link->tracking.last_modified_time == time &&
                (link->producer_view().has_current_value() ||
                 (link->tracks_keyed_producer() && link->structural_transition_active())))
            {
                return true;
            }
            const auto type = input_value_storage_type(context, memory, index);
            const auto *data = input_element_memory(context, memory, index);
            if (!type || data == nullptr) { return false; }

            const auto &ops = *type.ops();
            const auto *tracking = ops.tracking_impl(ops.context, data);
            return tracking != nullptr && tracking->last_modified_time == time;
        }

        ValueTypeRef InputListDeltaSurface::canonical_delta() const { return parent->layout.canonical_delta_binding; }
        bool         InputListDeltaSurface::is_removed(const void *memory, std::size_t index) const {
            if (index >= ordinal_keys.size()) return false;
            const auto  type = input_value_storage_type(parent, memory, index);
            const auto *data = input_element_memory(parent, memory, index);
            if (!type || !data) return false;
            const auto &ops  = type.ops_ref();
            const auto *t    = ops.tracking_impl(ops.context, data);
            const auto  time = input_tracking(parent, memory)->last_modified_time;
            return time != MIN_DT && t && t->last_modified_time == MIN_DT && t->last_empty_delta_time == time;
        }
        [[nodiscard]] ValueView input_child_delta_view(const void *context,
                                                       const void *memory,
                                                       std::size_t index)
        {
            const auto binding = input_child_delta_binding(context, memory, index);
            if (binding == nullptr) { return {}; }
            if (!input_child_modified_for_parent_time(context, memory, index))
            {
                return ValueView{binding, nullptr};
            }

            // Preserve the child's link facade: its sample clock can be newer
            // than the producer's clock after a structural REF retarget.
            const auto *state      = static_cast<const InputBindingContext *>(context);
            const auto  child_type = state->children[index].input_type;
            const auto *child_data = input_element_storage_memory(context, memory, index);
            const auto now = input_tracking(context, memory)->last_modified_time;
            if (child_type.schema()->kind == TSTypeKind::TSW)
            {
                const auto &ops = static_cast<const TSWDataOps &>(child_type.ops_ref());
                return ops.change_view_impl(ops.context, child_data, now, false);
            }
            return TSDataView{child_type, child_data}.delta_value(now);
        }

        [[nodiscard]] std::size_t input_view_hash(ValueView view)
        {
            if (!view.has_value()) { return std::hash<ValueTypeRef>{}(view.binding()); }
            return view.hash();
        }

        [[nodiscard]] const void *input_delta_bundle_element_at(const void *context,
                                                                const void *memory,
                                                                std::size_t index)
        {
            return input_child_delta_view(context, memory, index).data();
        }

        [[nodiscard]] ValueTypeRef input_delta_bundle_element_binding(const void *context,
                                                                                 const void *memory,
                                                                                 std::size_t index) noexcept
        {
            return fallback_on_exception<ValueTypeRef>(nullptr, [&] {
                return input_child_delta_binding(context, memory, index);
            });
        }

        [[nodiscard]] ValueView input_delta_bundle_projector(const void *context,
                                                             const void *memory,
                                                             std::size_t index)
        {
            return input_child_delta_view(context, memory, index);
        }

        [[nodiscard]] Range<ValueView> input_delta_bundle_make_range(const void *context, const void *memory)
        {
            return Range<ValueView>{
                .context = context,
                .memory = memory,
                .limit = input_indexed_size(context, memory),
                .predicate = nullptr,
                .projector = &input_delta_bundle_projector,
            };
        }

        [[nodiscard]] std::size_t input_delta_bundle_hash(const void *context, const void *memory)
        {
            std::size_t seed = 0;
            const auto size = input_indexed_size(context, memory);
            for (std::size_t index = 0; index < size; ++index)
            {
                seed = combine_hash(seed, input_view_hash(input_child_delta_view(context, memory, index)));
            }
            return seed;
        }

        [[nodiscard]] bool input_delta_bundle_equals(const void *context,
                                                     const void *lhs,
                                                     const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
            return fallback_on_exception(false, [&] {
                const auto size = input_indexed_size(context, lhs);
                if (input_indexed_size(context, rhs) != size) { return false; }
                for (std::size_t index = 0; index < size; ++index)
                {
                    if (!input_child_delta_view(context, lhs, index).equals(input_child_delta_view(context, rhs, index)))
                    {
                        return false;
                    }
                }
                return true;
            });
        }

        [[nodiscard]] std::partial_ordering input_delta_bundle_compare(const void *context,
                                                                       const void *lhs,
                                                                       const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
            return fallback_on_exception(std::partial_ordering::unordered, [&] {
                const auto size = input_indexed_size(context, lhs);
                if (input_indexed_size(context, rhs) != size) { return std::partial_ordering::unordered; }
                for (std::size_t index = 0; index < size; ++index)
                {
                    const auto order =
                        input_child_delta_view(context, lhs, index).compare(input_child_delta_view(context, rhs, index));
                    if (order != 0) { return order; }
                }
                return std::partial_ordering::equivalent;
            });
        }

        [[nodiscard]] std::string input_delta_bundle_to_string(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            fmt::memory_buffer out;
            fmt::format_to(std::back_inserter(out), "{{");
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                if (index > 0) { fmt::format_to(std::back_inserter(out), ", "); }
                const auto *name = state->schema->fields()[index].name;
                fmt::format_to(std::back_inserter(out), "{}: {}",
                               name != nullptr ? name : "",
                               input_child_delta_view(context, memory, index).to_string());
            }
            fmt::format_to(std::back_inserter(out), "}}");
            return fmt::to_string(out);
        }

        [[nodiscard]] Value build_input_delta_bundle_snapshot(const void *context,
                                                              ValueTypeRef binding,
                                                              const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (binding.schema() != state->schema->delta_value_schema ||
                binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Bundle)
            {
                throw std::logic_error("TSInput bundle delta snapshot requires the canonical parent delta schema");
            }
            BundleBuilder builder{binding};
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                auto child_view = input_child_delta_view(context, memory, index);
                if (!child_view.has_value()) { continue; }
                builder.set(index, Value{child_view});
            }
            return builder.build();
        }

        void input_delta_bundle_copy_construct_view(const void *context,
                                                    const ValueTypeRef &binding,
                                                    void *dst,
                                                    const void *memory)
        {
            Value snapshot = build_input_delta_bundle_snapshot(context, binding, memory);
            binding.copy_construct_at(dst, snapshot.view().data());
        }

        void input_delta_bundle_copy_assign_view(const void *context,
                                                 const ValueTypeRef &binding,
                                                 void *dst,
                                                 const void *memory)
        {
            Value snapshot = build_input_delta_bundle_snapshot(context, binding, memory);
            binding.copy_assign_at(dst, snapshot.view().data());
        }

        [[nodiscard]] bool input_delta_child_predicate(const void *context, const void *memory, std::size_t index)
        {
            return input_child_modified_for_parent_time(context, memory, index);
        }

        [[nodiscard]] std::size_t input_delta_map_size(const void *context, const void *memory) noexcept
        {
            return fallback_on_exception(std::size_t{0}, [&] {
                const auto *state = static_cast<const InputBindingContext *>(context);
                std::size_t count = 0;
                for (std::size_t index = 0; index < state->children.size(); ++index)
                {
                    if (input_child_modified_for_parent_time(context, memory, index)) { ++count; }
                }
                return count;
            });
        }

        [[nodiscard]] std::size_t input_nth_modified_child(const InputBindingContext *state,
                                                           const void *memory,
                                                           std::size_t ordinal)
        {
            std::size_t seen = 0;
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                if (!input_child_modified_for_parent_time(state, memory, index)) { continue; }
                if (seen++ == ordinal) { return index; }
            }
            throw std::out_of_range("TSInput TSL delta map index out of range");
        }

        [[nodiscard]] const void *input_delta_map_key_at_index(const void *context,
                                                               const void *memory,
                                                               std::size_t index)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            return &delta.ordinal_keys[input_nth_modified_child(state, memory, index)];
        }

        [[nodiscard]] ValueTypeRef input_delta_map_key_binding(const void *context,
                                                                          const void *,
                                                                          std::size_t) noexcept
        {
            return static_cast<const InputBindingContext *>(context)->delta.list().ordinal_key_binding;
        }

        [[nodiscard]] const void *input_delta_map_value_for_slot(const void *context,
                                                                 const void *memory,
                                                                 std::size_t slot)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            if (delta.mixed_cache_offset != kNoMixedCacheOffset)
            {
                if (!input_child_modified_for_parent_time(context, memory, slot)) { return nullptr; }
                const auto now = input_tracking(context, memory)->last_modified_time;
                const auto src = input_child_delta_view(context, memory, slot);
                if (!src.valid() || src.data() == nullptr) { return nullptr; }

                Value normalized = src.clone();
                if (normalized.binding() != delta.map_value_binding)
                {
                    Value target{delta.map_value_binding};
                    target.view().copy_from(normalized.view());
                    normalized = std::move(target);
                }

                auto *cache = const_cast<MixedListDeltaCache *>(
                    MemoryUtils::cast<MixedListDeltaCache>(advance(memory, delta.mixed_cache_offset)));
                if (cache->slots.empty())
                {
                    cache->slots.resize(state->children.size());
                    cache->slot_times.assign(state->children.size(), MIN_DT);
                }
                if (cache->time != now)
                {
                    cache->time = now;
                    std::fill(cache->slot_times.begin(), cache->slot_times.end(), MIN_DT);
                }
                if (cache->slot_times[slot] != now ||
                    !cache->slots[slot].view().equals(normalized.view()))
                {
                    cache->slots[slot]      = std::move(normalized);
                    cache->slot_times[slot] = now;
                }
                return cache->slots[slot].view().data();
            }
            if (delta.local_map_child_type)
            {
                if (!input_child_modified_for_parent_time(context, memory, slot)) { return nullptr; }
                const auto *child_data = advance(memory, state->children[slot].data_offset);
                const auto  now        = input_tracking(context, memory)->last_modified_time;
                return TSDataView{delta.local_map_child_type, child_data}.delta_value(now).data();
            }
            return input_child_delta_view(context, memory, slot).data();
        }

        [[nodiscard]] const void *input_delta_map_value_at_index(const void *context,
                                                                 const void *memory,
                                                                 std::size_t index)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            return input_delta_map_value_for_slot(context, memory, input_nth_modified_child(state, memory, index));
        }

        [[nodiscard]] ValueTypeRef input_delta_map_value_binding(const void *context,
                                                                            const void *) noexcept
        {
            return static_cast<const InputBindingContext *>(context)->delta.list().map_value_binding;
        }

        [[nodiscard]] bool input_delta_map_contains(const void *context, const void *memory, const void *key)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto index = *MemoryUtils::cast<std::int64_t>(key);
            return index >= 0 && static_cast<std::size_t>(index) < state->children.size() &&
                   input_child_modified_for_parent_time(context, memory, static_cast<std::size_t>(index));
        }

        [[nodiscard]] const void *input_delta_map_value_at(const void *context, const void *memory, const void *key)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto index = *MemoryUtils::cast<std::int64_t>(key);
            if (index < 0) { return nullptr; }
            const auto slot = static_cast<std::size_t>(index);
            if (slot >= state->children.size() || !input_child_modified_for_parent_time(context, memory, slot))
            {
                return nullptr;
            }
            return input_delta_map_value_for_slot(context, memory, slot);
        }

        [[nodiscard]] ValueView input_delta_map_key_projector(const void *context,
                                                              const void *,
                                                              std::size_t index)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            return ValueView{delta.ordinal_key_binding, &delta.ordinal_keys[index]};
        }

        [[nodiscard]] ValueView input_delta_map_value_projector(const void *context,
                                                                const void *memory,
                                                                std::size_t index)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            if (delta.mixed_cache_offset != kNoMixedCacheOffset)
            {
                const void *ptr = input_delta_map_value_for_slot(context, memory, index);
                return ValueView{delta.map_value_binding, ptr};
            }
            return input_child_delta_view(context, memory, index);
        }

        [[nodiscard]] std::pair<ValueView, ValueView> input_delta_map_kv_projector(const void *context,
                                                                                   const void *memory,
                                                                                   std::size_t index)
        {
            return {input_delta_map_key_projector(context, memory, index),
                    input_delta_map_value_projector(context, memory, index)};
        }

        [[nodiscard]] Range<ValueView> input_delta_map_make_keys_range(const void *context, const void *memory)
        {
            return Range<ValueView>{
                .context = context,
                .memory = memory,
                .limit = input_indexed_size(context, memory),
                .predicate = &input_delta_child_predicate,
                .projector = &input_delta_map_key_projector,
            };
        }

        [[nodiscard]] Range<ValueView> input_delta_map_make_values_range(const void *context, const void *memory)
        {
            return Range<ValueView>{
                .context = context,
                .memory = memory,
                .limit = input_indexed_size(context, memory),
                .predicate = &input_delta_child_predicate,
                .projector = &input_delta_map_value_projector,
            };
        }

        [[nodiscard]] KeyValueRange<ValueView, ValueView> input_delta_map_make_kv_range(const void *context,
                                                                                        const void *memory)
        {
            return KeyValueRange<ValueView, ValueView>{
                .context = context,
                .memory = memory,
                .limit = input_indexed_size(context, memory),
                .predicate = &input_delta_child_predicate,
                .projector = &input_delta_map_kv_projector,
            };
        }

        [[nodiscard]] SetView input_delta_map_key_set(const void *context,
                                                      ValueTypeRef,
                                                      const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            return ValueView{state->delta.list().key_set_binding, memory}.as_set();
        }

        [[nodiscard]] std::size_t input_delta_map_hash(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            std::size_t result = 0;
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                if (!input_child_modified_for_parent_time(context, memory, index)) { continue; }
                const auto key_hash = delta.ordinal_key_binding.ops_ref().hash(&delta.ordinal_keys[index]);
                const auto value_hash = input_view_hash(input_child_delta_view(context, memory, index));
                result ^= combine_hash(key_hash, value_hash);
            }
            return result;
        }

        [[nodiscard]] bool input_delta_map_equals(const void *context, const void *lhs, const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
            return fallback_on_exception(false, [&] {
                const auto *state = static_cast<const InputBindingContext *>(context);
                if (input_delta_map_size(context, lhs) != input_delta_map_size(context, rhs)) { return false; }
                for (std::size_t index = 0; index < state->children.size(); ++index)
                {
                    if (!input_child_modified_for_parent_time(context, lhs, index)) { continue; }
                    if (!input_child_modified_for_parent_time(context, rhs, index)) { return false; }
                    if (!input_child_delta_view(context, lhs, index).equals(input_child_delta_view(context, rhs, index)))
                    {
                        return false;
                    }
                }
                return true;
            });
        }

        [[nodiscard]] std::partial_ordering input_delta_map_compare(const void *context,
                                                                    const void *lhs,
                                                                    const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
            return input_delta_map_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                             : std::partial_ordering::unordered;
        }

        [[nodiscard]] std::string input_delta_map_to_string(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            fmt::memory_buffer out;
            fmt::format_to(std::back_inserter(out), "{{");
            bool first = true;
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                if (!input_child_modified_for_parent_time(context, memory, index)) { continue; }
                if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                first = false;
                fmt::format_to(std::back_inserter(out), "{}: {}",
                               delta.ordinal_keys[index],
                               input_child_delta_view(context, memory, index).to_string());
            }
            fmt::format_to(std::back_inserter(out), "}}");
            return fmt::to_string(out);
        }

        [[nodiscard]] MapStorage build_input_delta_map_storage(const void *context,
                                                               ValueTypeRef binding,
                                                               const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (binding.schema() != state->schema->delta_value_schema->fields[1].type ||
                binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Map)
            {
                throw std::logic_error("TSInput list delta snapshot requires the canonical parent delta map schema");
            }
            const auto key_type = ValuePlanFactory::instance().type_for(binding.schema()->key_type);
            const auto value_type = ValuePlanFactory::instance().type_for(binding.schema()->element_type);
            if (!key_type || !value_type)
            {
                throw std::logic_error("TSInput list delta snapshot bindings are not resolved");
            }

            MapBuilder builder{key_type, value_type};
            for (const auto [key, value] : input_delta_map_make_kv_range(context, memory))
            {
                if (!value.has_value())
                {
                    builder.set_item_unset(key.data());
                    continue;
                }
                Value owned{value};
                if (owned.binding() != value_type)
                {
                    throw std::logic_error("TSInput list delta snapshot materialized the wrong value type");
                }
                builder.set_item_copy(key.data(), owned.view().data());
            }
            return builder.build_storage();
        }

        void input_delta_map_copy_construct_view(const void *context,
                                                 const ValueTypeRef &binding,
                                                 void *dst,
                                                 const void *memory)
        {
            auto storage = build_input_delta_map_storage(context, binding, memory);
            std::construct_at(static_cast<MapStorage *>(dst), std::move(storage));
        }

        void input_delta_map_copy_assign_view(const void *context,
                                              const ValueTypeRef &binding,
                                              void *dst,
                                              const void *memory)
        {
            *static_cast<MapStorage *>(dst) = build_input_delta_map_storage(context, binding, memory);
        }

        [[nodiscard]] std::size_t input_delta_key_set_hash(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            std::size_t result = 0;
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                if (!input_child_modified_for_parent_time(context, memory, index)) { continue; }
                result ^= delta.ordinal_key_binding.ops_ref().hash(&delta.ordinal_keys[index]);
            }
            return result;
        }

        [[nodiscard]] bool input_delta_key_set_equals(const void *context,
                                                      const void *lhs,
                                                      const void *rhs) noexcept
        {
            if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
            return fallback_on_exception(false, [&] {
                const auto *state = static_cast<const InputBindingContext *>(context);
                for (std::size_t index = 0; index < state->children.size(); ++index)
                {
                    if (input_child_modified_for_parent_time(context, lhs, index) !=
                        input_child_modified_for_parent_time(context, rhs, index))
                    {
                        return false;
                    }
                }
                return true;
            });
        }

        [[nodiscard]] std::partial_ordering input_delta_key_set_compare(const void *context,
                                                                        const void *lhs,
                                                                        const void *rhs) noexcept
        {
            if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
            const auto lhs_size = input_delta_map_size(context, lhs);
            const auto rhs_size = input_delta_map_size(context, rhs);
            if (lhs_size < rhs_size) { return std::partial_ordering::less; }
            if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
            return input_delta_key_set_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                                 : std::partial_ordering::unordered;
        }

        [[nodiscard]] std::string input_delta_key_set_to_string(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &delta = state->delta.list();
            fmt::memory_buffer out;
            fmt::format_to(std::back_inserter(out), "{{");
            bool first = true;
            for (std::size_t index = 0; index < state->children.size(); ++index)
            {
                if (!input_child_modified_for_parent_time(context, memory, index)) { continue; }
                if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                first = false;
                fmt::format_to(std::back_inserter(out), "{}", delta.ordinal_keys[index]);
            }
            fmt::format_to(std::back_inserter(out), "}}");
            return fmt::to_string(out);
        }

        [[nodiscard]] SetStorage build_input_delta_key_set_storage(const void *context,
                                                                   ValueTypeRef binding,
                                                                   const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Set)
            {
                throw std::logic_error("TSInput list delta key-set snapshot requires a canonical set schema");
            }
            const auto key_type = ValuePlanFactory::instance().type_for(binding.schema()->element_type);
            if (!key_type || key_type != state->delta.list().ordinal_key_binding)
            {
                throw std::logic_error("TSInput list delta key-set snapshot key type is not resolved");
            }
            SetBuilder builder{key_type};
            for (const auto key : input_delta_map_make_keys_range(context, memory))
            {
                builder.insert_copy(key.data());
            }
            return builder.build_storage();
        }

        void input_delta_key_set_copy_construct_view(const void *context,
                                                     const ValueTypeRef &binding,
                                                     void *dst,
                                                     const void *memory)
        {
            auto storage = build_input_delta_key_set_storage(context, binding, memory);
            std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
        }

        void input_delta_key_set_copy_assign_view(const void *context,
                                                  const ValueTypeRef &binding,
                                                  void *dst,
                                                  const void *memory)
        {
            *static_cast<SetStorage *>(dst) = build_input_delta_key_set_storage(context, binding, memory);
        }

        /** The facade's own Python slots dispatch to the endpoint-shape table
            (TSB or TSL); the slots there are provider forwarders, so this is
            Python-free (opaque references, RFC 0035). */
        [[nodiscard]] PyNewRef input_to_python(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &endpoint_ops = *state->endpoint_ops;
            if (endpoint_ops.to_python == nullptr)
            {
                throw std::logic_error("TSInput non-peered to_python is not available for this endpoint shape");
            }
            return endpoint_ops.to_python(context, memory);
        }

        [[nodiscard]] PyNewRef input_value_as_delta_to_python(const void *context, const void *memory)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &endpoint_ops = *state->endpoint_ops;
            // An endpoint shape that installs none has no children: its
            // value is the form a delta of it has.
            if (endpoint_ops.value_as_delta_to_python == nullptr) { return input_to_python(context, memory); }
            return endpoint_ops.value_as_delta_to_python(context, memory);
        }

        [[nodiscard]] PyNewRef input_delta_to_python(const void *context,
                                                     const void *memory,
                                                     DateTime evaluation_time)
        {
            const auto *state = static_cast<const InputBindingContext *>(context);
            const auto &endpoint_ops = *state->endpoint_ops;
            if (endpoint_ops.delta_to_python == nullptr)
            {
                throw std::logic_error("TSInput non-peered delta_to_python is not available for this endpoint shape");
            }
            return endpoint_ops.delta_to_python(context, memory, evaluation_time);
        }

        [[nodiscard]] const TSDataOps &target_link_ops_for(const TSEndpointSchema         &endpoint_schema,
                                                           const MemoryUtils::StoragePlan &root_plan,
                                                           std::size_t storage_offset)
        {
            const auto key = binding_cache_key(endpoint_schema, root_plan, storage_offset);
            std::lock_guard lock{target_link_context_cache_mutex()};
            auto &cache = target_link_context_cache();
            if (const auto it = cache.find(key); it != cache.end())
            {
                return it->second.ops();
            }

            const auto *schema = endpoint_schema.schema();
            const auto regular_type = regular_ts_data_type_for(schema);
            if (schema == nullptr || !regular_type)
            {
                throw std::logic_error("TSInput target link requires a resolved regular TSData type");
            }

            const auto &regular_ops = regular_type.ops_ref();
            const auto *regular_layout = regular_ops.layout_impl(regular_ops.context);
            if (regular_layout == nullptr)
            {
                throw std::logic_error("TSInput target-link binding requires a resolved regular TSData layout");
            }

            auto context = detail::target_link_context_builder_for(schema->kind)(
                *schema, root_plan, storage_offset, *regular_layout);
            const auto *ops = &context.ops();
            cache.emplace(key, std::move(context));
            return *ops;
        }

        [[nodiscard]] TSRoleTypeRef input_data_type_for(const TSEndpointSchema         &endpoint_schema,
                                                        const MemoryUtils::StoragePlan &root_plan,
                                                        std::size_t storage_offset,
                                                        TypeRole storage_role,
                                                        std::string_view implementation_label)
        {
            if (endpoint_schema.is_peered())
            {
                const auto *schema = endpoint_schema.schema();
                if (schema == nullptr) return {};
                return intern_ts_type(*schema, storage_role, root_plan,
                                      target_link_ops_for(endpoint_schema, root_plan, storage_offset),
                                      implementation_label);
            }
            if (endpoint_schema.is_local())
            {
                const auto &local_plan = input_storage_plan(endpoint_schema);
                const bool root_record = storage_offset == 0 && &root_plan == &local_plan;
                return input_storage_type_for(
                    endpoint_schema, root_plan, storage_offset, root_record, storage_role);
            }

            const auto *schema = endpoint_schema.schema();
            if (schema != nullptr && schema->kind == TSTypeKind::TSD)
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::logic_error("TSInput non-peered TSD binding requires one element annotation");
                }
                if (storage_offset != 0)
                {
                    throw std::logic_error("TSInput non-peered TSD binding currently requires root storage");
                }
                const auto &child_schema = endpoint_schema.child(0);
                const auto &child_plan = input_storage_plan(child_schema);
                const auto element_type = input_storage_type_for(
                    child_schema, child_plan, 0, true, storage_role);
                if (!element_type)
                {
                    throw std::logic_error("TSInput non-peered TSD element type is not resolved");
                }
                const auto key_binding = realized_input_key_binding_for(*schema);
                const auto *expected_plan = ts_data_plan_factory_detail::synthesise_slot_tsd_plan(
                    *schema, key_binding, element_type);
                if (expected_plan == nullptr || expected_plan != &root_plan)
                {
                    throw std::logic_error("TSInput non-peered TSD binding received the wrong storage plan");
                }
                const auto &ops = ts_data_plan_factory_detail::slot_tsd_ts_data_ops(
                    *schema, root_plan, storage_offset, key_binding, element_type, storage_role);
                return intern_ts_type(*schema, storage_role, root_plan, ops,
                                      implementation_label);
            }
            if (schema != nullptr && schema->is_unbounded_tsl())
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::logic_error(
                        "TSInput non-peered dynamic TSL binding requires one element annotation");
                }
                const auto &child_schema = endpoint_schema.child(0);
                const auto &child_plan = input_storage_plan(child_schema);
                const auto element_type = input_storage_type_for(
                    child_schema, child_plan, 0, true, storage_role);
                if (!element_type)
                {
                    throw std::logic_error(
                        "TSInput non-peered dynamic TSL element type is not resolved");
                }
                const auto *expected_plan =
                    ts_data_plan_factory_detail::synthesise_dynamic_list_plan(*schema);
                if (expected_plan == nullptr)
                {
                    throw std::logic_error(
                        "TSInput non-peered dynamic TSL binding has no storage plan");
                }
                const bool root_record =
                    storage_offset == 0 && expected_plan == &root_plan;
                const auto &ops = ts_data_plan_factory_detail::dynamic_list_ts_data_ops(
                    *schema, root_plan, storage_offset, element_type, storage_role,
                    !root_record);
                return intern_ts_type(*schema, storage_role, root_plan, ops,
                                      implementation_label);
            }

            const auto key = binding_cache_key(endpoint_schema, root_plan, storage_offset, storage_role);
            std::lock_guard lock{input_binding_context_cache_mutex()};
            auto &cache = input_binding_context_cache();
            if (const auto it = cache.find(key); it != cache.end())
            {
                return intern_ts_type(*endpoint_schema.schema(), storage_role, root_plan,
                                      it->second->ts_data_ops, implementation_label);
            }

            const auto &local_plan = input_storage_plan(endpoint_schema);
            auto context = std::make_unique<InputBindingContext>();
            context->schema = endpoint_schema.schema();
            context->endpoint_ops = &non_peered_input_endpoint_ops_for(endpoint_schema);
            context->layout.tracking_offset = storage_offset + tracking_offset(local_plan);
            context->bundle_layout.tracking_offset = context->layout.tracking_offset;
            if (context->schema->kind == TSTypeKind::TSB)
            {
                context->bundle_layout.fields.reserve(endpoint_schema.children().size());
            }
            context->children.reserve(endpoint_schema.children().size());
            InputListDeltaSurface *list_delta = nullptr;
            if (!context->endpoint_ops->named_value_projection)
            {
                list_delta = &context->delta.emplace_list();
                list_delta->ordinal_keys.reserve(endpoint_schema.children().size());
            }

            for (std::size_t index = 0; index < endpoint_schema.children().size(); ++index)
            {
                const auto &child_schema = endpoint_schema.children()[index];
                const auto child_offset = storage_offset + child_storage_offset(endpoint_schema, local_plan, index);
                const auto child_type = input_storage_type_for(
                    child_schema, root_plan, child_offset, false, storage_role);
                if (storage_role == TypeRole::Output && child_type.role() != TypeRole::Output)
                {
                    throw std::logic_error("fixed output child storage requires an Output role record");
                }
                context->children.push_back(InputChild{
                    .schema = child_schema.schema(),
                    .input_type = child_type,
                    .regular_type = regular_ts_data_type_for(child_schema.schema()),
                    .regular_value_binding = regular_value_binding_for(child_schema.schema()),
                    .data_offset = child_offset,
                    .target_link = child_schema.is_peered(),
                    .direct_child_memory = child_schema.is_local(),
                    .local_storage = child_type.plan() != &root_plan,
                });
                if (context->schema->kind == TSTypeKind::TSB)
                {
                    const auto *child_layout = child_type.ops_ref().layout_impl(child_type.ops_ref().context);
                    context->bundle_layout.fields.push_back(FixedTSDataFieldLayout{
                        .type = child_type,
                        .layout = child_layout,
                        .data_offset = child_offset,
                    });
                }
                if (list_delta != nullptr)
                {
                    list_delta->ordinal_keys.push_back(static_cast<std::int64_t>(index));
                }
            }

            context->value_ops = IndexedValueOps{
                {ValueOpsKind::Indexed, context.get(), false, &input_value_hash, &input_value_equals,
                 &input_value_compare,
                 &input_value_to_string
                 ,
                  python_forwarder<&PythonOps::TSData::input_value_projection_to_python>
                },
                &input_indexed_size,
                &input_value_element_at,
                &input_value_element_binding,
                &input_value_make_range,
                nullptr,
            };
            context->value_ops.owning_type_impl = &input_canonical_value_type;
            context->value_ops.copy_construct_view_impl = &input_value_copy_construct_view;
            context->value_ops.copy_assign_view_impl = &input_value_copy_assign_view;

            context->value_binding = intern_value_type(*context->schema->value_schema, root_plan,
                                                               context->value_ops);
            context->layout.value_binding = context->value_binding;
            context->bundle_layout.value_binding = context->value_binding;

            const auto *delta_schema = context->schema->delta_value_schema;
            if (delta_schema == nullptr)
            {
                throw std::logic_error("TSInput data binding requires a delta schema");
            }

            if (context->endpoint_ops->named_value_projection)
            {
                auto &delta = context->delta.emplace_bundle();
                delta.ops = IndexedValueOps{
                    {ValueOpsKind::Indexed, context.get(), false, &input_delta_bundle_hash, &input_delta_bundle_equals,
                     &input_delta_bundle_compare, &input_delta_bundle_to_string
                     ,
                      python_forwarder<&PythonOps::TSData::input_delta_bundle_to_python>
                    },
                    &input_indexed_size,
                    &input_delta_bundle_element_at,
                    &input_delta_bundle_element_binding,
                    &input_delta_bundle_make_range,
                    nullptr,
                };
                delta.ops.owning_type_impl = &input_canonical_value_type;
                delta.ops.copy_construct_view_impl = &input_delta_bundle_copy_construct_view;
                delta.ops.copy_assign_view_impl = &input_delta_bundle_copy_assign_view;
                context->delta_binding = intern_value_type(*delta_schema, root_plan, delta.ops);
            }
            else
            {
                auto &delta = *list_delta;
                delta.parent = context.get();
                const auto *map_schema = delta_schema->fields[1].type;
                delta.ordinal_key_binding = ValuePlanFactory::instance().type_for(map_schema->key_type);
                if (context->children.empty())
                {
                    delta.map_value_binding = realized_input_value_binding_for(map_schema->element_type);
                }
                else if (mixed_fixed_list(endpoint_schema))
                {
                    delta.mixed_cache_offset = storage_offset + mixed_cache_offset(local_plan);
                    delta.map_value_binding  = realized_input_value_binding_for(map_schema->element_type);
                }
                else
                {
                    const auto &child0_schema = endpoint_schema.children()[0];
                    if (!child0_schema.is_peered() && !context->children[0].local_storage &&
                        (fixed_migrated_schema(child0_schema.schema()) || child0_schema.schema()->is_unbounded_tsl()))
                    {
                        const auto &child0_plan = input_storage_plan(child0_schema);
                        delta.local_map_child_type =
                            input_storage_type_for(child0_schema, child0_plan, 0, true, storage_role);
                        const auto &local_ops    = delta.local_map_child_type.ops_ref();
                        const auto *local_layout = local_ops.layout_impl(local_ops.context);
                        delta.map_value_binding  = local_layout != nullptr ? local_layout->delta_binding : nullptr;
                    }
                    else
                    {
                        delta.map_value_binding = input_child_delta_binding(context.get(), nullptr, 0);
                    }
                }
                if (delta.ordinal_key_binding == nullptr || delta.map_value_binding == nullptr)
                {
                    throw std::logic_error("TSInput fixed-list delta bindings are not resolved");
                }

                delta.map_ops = MapValueOps{
                    {{ValueOpsKind::Map, context.get(), false, &input_delta_map_hash, &input_delta_map_equals,
                      &input_delta_map_compare, &input_delta_map_to_string
                      ,
                       python_forwarder<&PythonOps::TSData::input_delta_map_to_python>
                     },
                     &input_delta_map_size,
                     &input_delta_map_key_at_index,
                     &input_delta_map_key_binding,
                     &input_delta_map_make_keys_range,
                     nullptr},
                    &input_delta_map_contains,
                    &input_delta_map_value_at,
                    &input_delta_map_value_at_index,
                    &input_delta_map_value_binding,
                    &input_delta_map_make_keys_range,
                    &input_delta_map_make_values_range,
                    &input_delta_map_make_kv_range,
                    &input_delta_map_key_set,
                };
                delta.map_ops.owning_type_impl = &input_canonical_value_type;
                delta.map_ops.copy_construct_view_impl = &input_delta_map_copy_construct_view;
                delta.map_ops.copy_assign_view_impl = &input_delta_map_copy_assign_view;

                delta.key_set_ops = SetValueOps{
                    {{ValueOpsKind::Set, context.get(), false, &input_delta_key_set_hash, &input_delta_key_set_equals,
                      &input_delta_key_set_compare, &input_delta_key_set_to_string
                      ,
                       python_forwarder<&PythonOps::TSData::input_delta_key_set_to_python>
                     },
                     &input_delta_map_size,
                     &input_delta_map_key_at_index,
                     &input_delta_map_key_binding,
                     &input_delta_map_make_keys_range,
                     nullptr},
                    &input_delta_map_contains,
                };
                delta.key_set_ops.owning_type_impl = &input_canonical_value_type;
                delta.key_set_ops.copy_construct_view_impl = &input_delta_key_set_copy_construct_view;
                delta.key_set_ops.copy_assign_view_impl = &input_delta_key_set_copy_assign_view;

                const auto *key_set_schema = TypeRegistry::instance().set(map_schema->key_type);
                delta.key_set_binding = intern_value_type(*key_set_schema, root_plan, delta.key_set_ops);
                delta.modified_map_binding = intern_value_type(*map_schema, root_plan, delta.map_ops);
                ts_data_plan_factory_detail::ListDeltaProjection<InputListDeltaSurface>::configure(delta);
                const auto &removed         = *delta_schema->fields[0].type;
                delta.removed_owned_binding = ValuePlanFactory::instance().type_for(&removed);
                delta.removed_set_binding   = intern_value_type(removed, root_plan, delta.removed_set_ops);
                context->delta_binding      = intern_value_type(*delta_schema, root_plan, delta.list_delta_bundle_ops);
            }
            context->layout.delta_binding = context->delta_binding;
            context->bundle_layout.delta_binding = context->delta_binding;
            context->layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*context->schema);
            context->bundle_layout.canonical_delta_binding = context->layout.canonical_delta_binding;

            context->ts_data_ops = IndexedTSDataOps{};
            TSDataOps &base_ops = context->ts_data_ops;
            base_ops = TSDataOps{
                .context = context.get(),
                .kind = context->schema->kind,
                .allows_mutation = true,
                .is_input_binding = true,
                .ownership_ops = &input_ownership_ops(),
                .inspection_ops = &input_inspection_ops(),
                .current_state_ops =
                    &ts_current_state_detail::current_state_ops_for(*context->schema),
                .layout_impl = &input_layout,
                .tracking_impl = &input_tracking,
                .mutable_tracking_impl = &input_mutable_tracking,
                .has_current_value_impl = &input_has_current_value,
                .all_valid_impl = &input_all_valid,
                .dynamic_storage_metrics_impl = &input_dynamic_storage_metrics,
                .value_memory_impl = &input_value_memory,
                .mutable_value_memory_impl = &input_mutable_value_memory,
                .delta_memory_impl = &input_delta_memory,
                .mutable_delta_memory_impl = &input_mutable_delta_memory,
                .capture_delta_impl = context->schema->kind == TSTypeKind::TSB
                                          ? &ts_data_detail::capture_delta_tsb
                                          : &ts_data_detail::capture_delta_tsl,
                .indexed_child_count_impl = &input_indexed_size,
                .indexed_child_binding_impl = &input_indexed_child_binding,
                .indexed_child_memory_impl = &input_indexed_child_memory,
                .mutable_indexed_child_memory_impl = &input_mutable_element_memory,
                .to_python_impl = &input_to_python,
                .delta_to_python_impl = &input_delta_to_python,
                .value_as_delta_to_python_impl = &input_value_as_delta_to_python,
            };
            if (list_delta) {
                context->ts_data_ops.removed_positions_impl = [](const void *root, const void *memory) {
                    const auto &list = static_cast<const InputBindingContext *>(root)->delta.list();
                    return ts_data_plan_factory_detail::ListDeltaProjection<InputListDeltaSurface>::removed_indices(&list, memory);
                };
            }
            context->ts_data_ops.size_impl = &input_indexed_size;
            context->ts_data_ops.element_binding_impl = &input_indexed_child_binding;
            context->ts_data_ops.element_memory_impl = &input_indexed_child_memory;
            context->ts_data_ops.mutable_element_memory_impl = &input_mutable_element_memory;

            const auto type = intern_ts_type(
                *context->schema, storage_role, root_plan, context->ts_data_ops, implementation_label);
            cache.emplace(key, std::move(context));
            return type;
        }

        [[nodiscard]] const InputBindingContext *input_context_for(const TSDataOps *ops) noexcept
        {
            return ops != nullptr && ops->is_input_binding
                       ? static_cast<const InputBindingContext *>(ops->context)
                       : nullptr;
        }

        [[nodiscard]] const InputBindingContext *input_context_for(TSRoleTypeRef type) noexcept
        {
            return input_context_for(type.ops());
        }

        [[nodiscard]] const TargetLinkContext *target_context_for(TSRoleTypeRef type) noexcept
        {
            return detail::target_link_context_for_ops(type.ops());
        }

        [[nodiscard]] TSInputTypeRef scalar_input_type_for(const TSEndpointSchema &endpoint_schema)
        {
            const auto *schema = endpoint_schema.schema();
            if (schema == nullptr || (schema->kind != TSTypeKind::TS && schema->kind != TSTypeKind::SIGNAL &&
                                      schema->kind != TSTypeKind::REF) ||
                endpoint_schema.is_non_peered())
            {
                throw std::invalid_argument("scalar input type requires a peered or owned TS/SIGNAL endpoint");
            }

            if (endpoint_schema.is_local())
            {
                const auto &root_plan = input_storage_plan(endpoint_schema);
                return TSInputTypeRef::checked(input_storage_type_for(
                    endpoint_schema, root_plan, 0, true, TypeRole::Input));
            }

            const auto data_type = TSDataPlanFactory::instance().data_type_for(schema);
            const auto &root_plan = input_storage_plan(endpoint_schema);
            const auto key = binding_cache_key(endpoint_schema, root_plan, 0);
            std::lock_guard lock{target_link_context_cache_mutex()};
            auto &cache = target_link_context_cache();
            if (const auto it = cache.find(key); it != cache.end())
            {
                return checked_ts_role_type(
                    intern_ts_type(*schema, TypeRole::Input, root_plan, it->second.ops()),
                    std::integral_constant<TypeRole, TypeRole::Input>{});
            }
            const auto *layout = data_type.ops_ref().layout_impl(data_type.ops_ref().context);
            if (layout == nullptr) throw std::logic_error("scalar input type requires a resolved data layout");
            auto context = detail::target_link_context_builder_for(schema->kind)(*schema, root_plan, 0, *layout);
            const auto type = checked_ts_role_type(
                intern_ts_type(*schema, TypeRole::Input, root_plan, context.ops(),
                               schema->kind == TSTypeKind::REF
                                   ? ts_labels::target_label(ts_labels::Family::REF)
                                   : std::string_view{}),
                std::integral_constant<TypeRole, TypeRole::Input>{});
            cache.emplace(key, std::move(context));
            return type;
        }

        [[nodiscard]] bool fixed_migrated_schema(const TSValueTypeMetaData *schema) noexcept
        {
            return schema != nullptr &&
                   (schema->kind == TSTypeKind::TSB ||
                    (schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl()));
        }

        [[nodiscard]] std::string_view dynamic_owned_label(const TSValueTypeMetaData &schema,
                                                           TypeRole role,
                                                           bool root_record)
        {
            const auto position = root_record ? ts_labels::Position::Root : ts_labels::Position::Embedded;
            std::string_view label{};
            if (schema.is_unbounded_tsl())
            {
                label = ts_labels::record_label(ts_labels::Family::TSLDynamic, role, position);
            }
            else if (schema.kind == TSTypeKind::TSW)
            {
                label = ts_labels::record_label(schema.is_duration_based()
                                                    ? ts_labels::Family::TSWDuration
                                                    : ts_labels::Family::TSWTick,
                                                role, position);
            }
            else { throw std::invalid_argument("owned dynamic TSData label requires dynamic TSL or TSW"); }
            if (label.empty()) { throw std::invalid_argument("owned dynamic TSData role is not supported"); }
            return label;
        }

        [[nodiscard]] std::string_view dynamic_composite_label(
            TypeRole role, bool root_record)
        {
            const auto label = ts_labels::tsl_dynamic_composite_label(role, root_record);
            if (label.empty())
            {
                throw std::invalid_argument("dynamic TSL composite role is not supported");
            }
            return label;
        }

        [[nodiscard]] TSRoleTypeRef input_storage_type_for(const TSEndpointSchema         &endpoint_schema,
                                                              const MemoryUtils::StoragePlan &root_plan,
                                                              std::size_t storage_offset,
                                                              bool root_record,
                                                              TypeRole storage_role)
        {
            const auto *schema = endpoint_schema.schema();
            if (schema == nullptr) { return {}; }
            const bool scalar = schema->kind == TSTypeKind::TS || schema->kind == TSTypeKind::SIGNAL ||
                                schema->kind == TSTypeKind::REF;
            const bool fixed = fixed_migrated_schema(schema);
            const bool keyed = schema->kind == TSTypeKind::TSS || schema->kind == TSTypeKind::TSD;
            const bool dynamic_list = schema->is_unbounded_tsl();
            const bool window = schema->kind == TSTypeKind::TSW;
            if (!scalar && !fixed && !keyed && !dynamic_list && !window)
                throw std::invalid_argument("TSInput storage type does not support this schema kind");

            if (endpoint_schema.is_peered())
            {
                const auto &ops = target_link_ops_for(endpoint_schema, root_plan, storage_offset);
                const auto role = storage_role == TypeRole::Output ? TypeRole::Output : TypeRole::Input;
                const auto label = schema->kind == TSTypeKind::TSS ? ts_labels::target_label(ts_labels::Family::TSS)
                                 : schema->kind == TSTypeKind::TSD ? ts_labels::target_label(ts_labels::Family::TSD)
                                 : dynamic_list ? ts_labels::target_label(ts_labels::Family::TSLDynamic)
                                 : window ? ts_labels::target_label(ts_labels::Family::TSWTick)
                                 : schema->kind == TSTypeKind::REF ? ts_labels::target_label(ts_labels::Family::REF)
                                 : role == TypeRole::Output
                                       ? ts_labels::record_label(ts_labels::Family::Fixed, TypeRole::Output,
                                                                 ts_labels::Position::Embedded)
                                       : fixed || !root_record
                                             ? ts_labels::target_label(ts_labels::Family::Fixed)
                                             : std::string_view{};
                return intern_ts_type(*schema, role, root_plan, ops, label);
            }

            if (endpoint_schema.is_local())
            {
                const auto &local_plan = input_storage_plan(endpoint_schema);
                if (dynamic_list)
                {
                    const auto element_type = owned_element_type_for(*schema, storage_role);
                    const auto &ops = ts_data_plan_factory_detail::dynamic_list_ts_data_ops(
                        *schema, local_plan, 0, element_type, storage_role, !root_record);
                    return intern_ts_type(
                        *schema, storage_role, local_plan, ops,
                        dynamic_owned_label(*schema, storage_role, root_record));
                }
                if (window)
                {
                    const auto *value = local_plan.find_component("window");
                    const auto *tracking = local_plan.find_component("tracking");
                    const auto element_binding = realized_input_value_binding_for(schema->value_type);
                    if (value == nullptr || tracking == nullptr || !element_binding)
                    {
                        throw std::logic_error("owned TSW input storage components are not resolved");
                    }
                    const auto &ops = ts_data_plan_factory_detail::window_ts_data_ops(
                        *schema, local_plan, value->offset, tracking->offset,
                        element_binding, storage_role, !root_record);
                    return intern_ts_type(
                        *schema, storage_role, local_plan, ops,
                        dynamic_owned_label(*schema, storage_role, root_record));
                }
                if (keyed)
                {
                    const auto &keyed_plan = root_record ? root_plan : local_plan;
                    const auto key_binding = realized_input_key_binding_for(*schema);
                    const auto *ops = schema->kind == TSTypeKind::TSD
                                          ? &ts_data_plan_factory_detail::slot_tsd_ts_data_ops(
                                                *schema, keyed_plan, 0, key_binding,
                                                owned_element_type_for(*schema, storage_role),
                                                storage_role, !root_record)
                                          : &ts_data_plan_factory_detail::slot_ts_data_ops(
                                                *schema, keyed_plan, 0, key_binding,
                                                storage_role, !root_record);
                    const auto label = ts_labels::record_label(
                        schema->kind == TSTypeKind::TSS ? ts_labels::Family::TSS : ts_labels::Family::TSD,
                        TypeRole::Input,
                        root_record ? ts_labels::Position::Root : ts_labels::Position::Embedded);
                    return intern_ts_type(*schema, storage_role, keyed_plan, *ops, label);
                }
                if (fixed)
                {
                    const auto *value = local_plan.find_component("value");
                    const auto *aux = local_plan.find_component("aux");
                    if (value == nullptr || aux == nullptr)
                        throw std::logic_error("owned fixed input storage components are not resolved");
                    return ts_data_plan_factory_detail::embedded_ts_storage_type(
                        *schema, storage_role, root_plan, storage_offset + value->offset,
                        storage_offset + aux->offset, root_record);
                }

                const auto *value = local_plan.find_component("value");
                const auto *tracking = local_plan.find_component("tracking");
                const auto value_type = realized_input_value_binding_for(schema->value_schema);
                const auto delta_type = realized_input_value_binding_for(schema->delta_value_schema);
                if (value == nullptr || tracking == nullptr || !value_type || !delta_type)
                    throw std::logic_error("owned scalar input storage components are not resolved");
                const auto &ops = ts_data_plan_factory_detail::atomic_ts_data_ops(
                    schema->kind, value_type, delta_type, root_plan, storage_offset + value->offset,
                    storage_offset + tracking->offset);
                const auto scalar_label = schema->kind == TSTypeKind::REF
                                              ? ts_labels::record_label(ts_labels::Family::REF, TypeRole::Input,
                                                                        ts_labels::Position::Root)
                                              : root_record ? std::string_view{}
                                                            : ts_labels::record_label(
                                                                  ts_labels::Family::Fixed,
                                                                  storage_role == TypeRole::Output
                                                                      ? TypeRole::Output
                                                                      : TypeRole::Input,
                                                                  ts_labels::Position::Embedded);
                return intern_ts_type(*schema, storage_role, root_plan, ops, scalar_label);
            }

            if (schema->kind == TSTypeKind::TSD)
            {
                if (endpoint_schema.child_count() != 1)
                    throw std::logic_error("non-peered TSD storage requires one element annotation");
                const auto &child_schema = endpoint_schema.child(0);
                const auto &child_plan = input_storage_plan(child_schema);
                const auto element_type = input_storage_type_for(
                    child_schema, child_plan, 0, true, storage_role);
                const auto key_binding = realized_input_key_binding_for(*schema);
                const auto &ops = ts_data_plan_factory_detail::slot_tsd_ts_data_ops(
                    *schema, root_plan, storage_offset, key_binding, element_type,
                    storage_role, false, true);
                const auto label = storage_role == TypeRole::Output
                                       ? ts_labels::record_label(ts_labels::Family::TSD, TypeRole::Output,
                                                                 ts_labels::Position::Root)
                                       : ts_labels::tsd_input_composite;
                return intern_ts_type(*schema, storage_role, root_plan, ops, label);
            }

            if (dynamic_list)
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::logic_error(
                        "non-peered dynamic TSL storage requires one element annotation");
                }
                const auto &child_schema = endpoint_schema.child(0);
                const auto &child_plan = input_storage_plan(child_schema);
                const auto element_type = input_storage_type_for(
                    child_schema, child_plan, 0, true, storage_role);
                const auto &ops = ts_data_plan_factory_detail::dynamic_list_ts_data_ops(
                    *schema, root_plan, storage_offset, element_type, storage_role,
                    !root_record);
                return intern_ts_type(
                    *schema, storage_role, root_plan, ops,
                    dynamic_composite_label(storage_role, root_record));
            }

            if (window)
                throw std::invalid_argument("non-peered TSW inputs are not supported");

            const auto composite_label = schema->kind == TSTypeKind::TSD
                                             ? ts_labels::tsd_input_composite
                                             : root_record ? storage_role == TypeRole::Output
                                                                 ? ts_labels::record_label(
                                                                       ts_labels::Family::Fixed, TypeRole::Output,
                                                                       ts_labels::Position::Root)
                                                                 : ts_labels::fixed_input_composite
                                                           : ts_labels::record_label(
                                                                 ts_labels::Family::Fixed,
                                                                 storage_role == TypeRole::Output
                                                                     ? TypeRole::Output
                                                                     : TypeRole::Input,
                                                                 ts_labels::Position::Embedded);
            const auto type = input_data_type_for(
                endpoint_schema, root_plan, storage_offset, storage_role, composite_label);
            if (!type) throw std::logic_error("composite input storage type is not resolved");
            return type;
        }

        [[nodiscard]] TSRoleTypeRef input_storage_type_for(const TSEndpointSchema &endpoint_schema)
        {
            const auto *schema = endpoint_schema.schema();
            if (schema != nullptr &&
                (schema->kind == TSTypeKind::TS || schema->kind == TSTypeKind::SIGNAL ||
                 schema->kind == TSTypeKind::REF))
                return scalar_input_type_for(endpoint_schema).as_role();
            const auto &root_plan = input_storage_plan(endpoint_schema);
            return input_storage_type_for(endpoint_schema, root_plan, 0, true, TypeRole::Input);
        }

    }  // namespace

    namespace detail
    {
        bool output_view_bound(const TSOutputView &output) noexcept
        {
            return ::hgraph::output_view_bound(output);
        }

        const TSDataView &empty_ts_data_view() noexcept
        {
            return ::hgraph::empty_ts_data_view();
        }

        void validate_input_view_kind(const TSValueTypeMetaData *schema, TSTypeKind expected, const char *what)
        {
            ::hgraph::validate_endpoint_kind(schema, expected, what);
        }

        const TSInputEndpointOps &input_endpoint_ops_for(const TSValueTypeMetaData *schema)
        {
            return ::hgraph::input_endpoint_ops_for(schema);
        }

        TSDataView structural_observation_for(const TSDataView &source)
        {
            if (!source.valid() || source.schema() == nullptr)
            {
                throw std::logic_error("Structural observation requires live TSData with a schema");
            }

            const auto &ops = input_endpoint_ops_for(source.schema());
            if (ops.structural_observation == nullptr)
            {
                throw std::invalid_argument(
                    "Structural input activity is not supported for this time-series shape");
            }
            return ops.structural_observation(source);
        }

        bool has_published_structural_state(const TSDataView &source,
                                            DateTime transition_time)
        {
            if (!source.valid() || source.schema() == nullptr) { return false; }

            const auto &ops = input_endpoint_ops_for(source.schema());
            if (ops.has_published_structural_state == nullptr)
            {
                throw std::invalid_argument(
                    "Published structural state is not supported for this time-series shape");
            }

            // A previously published empty collection is still structural
            // state. It must produce a sampled empty transition when a
            // forwarding endpoint moves to a fresh, currently-unset target.
            if (!source.modified(transition_time) && source.has_current_value()) { return true; }
            return ops.has_published_structural_state(source, transition_time);
        }

        TSRoleTypeRef output_data_storage_type_for(const TSEndpointSchema &endpoint_schema)
        {
            const auto *schema = endpoint_schema.schema();
            if (schema != nullptr && schema->kind == TSTypeKind::TSD &&
                endpoint_schema.is_non_peered())
            {
                if (endpoint_schema.child_count() != 1)
                {
                    throw std::logic_error(
                        "TSOutput non-peered TSD storage requires one element annotation");
                }

                const auto &child_schema = endpoint_schema.child(0);
                const auto &child_plan = ::hgraph::input_storage_plan(child_schema);
                const auto element_type = ::hgraph::input_storage_type_for(
                    child_schema, child_plan, 0, true, TypeRole::Output);
                if (!element_type)
                {
                    throw std::logic_error(
                        "TSOutput non-peered TSD element type is not resolved");
                }

                const auto *key_schema = schema->key_type();
                const auto *snapshot = active_type_realization();
                const ValueTypeRef key_binding = snapshot != nullptr
                                                     ? value_type_for_active_realization(key_schema)
                                                     : ValuePlanFactory::instance().type_for(key_schema);
                const auto *plan = ts_data_plan_factory_detail::synthesise_slot_tsd_plan(
                    *schema, key_binding, element_type);
                if (plan == nullptr)
                {
                    throw std::logic_error(
                        "TSOutput non-peered TSD storage plan is not resolved");
                }
                const auto &ops = ts_data_plan_factory_detail::slot_tsd_ts_data_ops(
                    *schema, *plan, 0, key_binding, element_type,
                    TypeRole::Output, false, true);
                return intern_ts_type(
                    *schema, TypeRole::Output, *plan, ops,
                    ts_labels::record_label(ts_labels::Family::TSD, TypeRole::Output,
                                            ts_labels::Position::Root));
            }

            const auto &root_plan = ::hgraph::input_storage_plan(endpoint_schema);
            return ::hgraph::input_storage_type_for(
                endpoint_schema, root_plan, 0, true, TypeRole::Output);
        }

        const TSInputTargetLinkStorage *target_link_storage(const TSDataView &view) noexcept
        {
            return ::hgraph::target_storage(view);
        }

        TSInputTargetLinkStorage *mutable_target_link_storage(const TSDataView &view)
        {
            return ::hgraph::mutable_target_storage(view);
        }

        const TSValueTypeMetaData *target_link_schema(const TSDataView &view) noexcept
        {
            const auto *context = ::hgraph::target_context_for(view.storage_type());
            return context != nullptr ? context->schema : nullptr;
        }

        bool has_input_children(const TSDataView &data) noexcept
        {
            return ::hgraph::input_context_for(data.storage_type()) != nullptr;
        }

        DynamicStorageMetrics input_target_link_dynamic_storage_metrics(
            const TSDataView &view) noexcept
        {
            return owned_ts_data_auxiliary_dynamic_storage(view.borrowed_ref());
        }

        TSInputChildProjection input_child_projection(const TSDataView &parent, std::size_t index)
        {
            const auto *context = ::hgraph::input_context_for(parent.storage_type());
            if (context == nullptr || index >= context->children.size())
            {
                throw std::logic_error("TSInput child projection requires non-peered input storage");
            }

            const auto &child = context->children[index];
            if (child.target_link)
            {
                // Owned input storage attaches the complete parent tree when
                // it is constructed or moved. Projection is a read-only hot
                // path and must not rebind the same tracking link per access.
                TSDataView link{child.input_type, input_element_storage_memory(context, parent.data(), index)};
                auto producer = child_producer_view(child, parent.data());
                if (producer.valid())
                {
                    return TSInputChildProjection{std::move(producer), std::move(link)};
                }
                return TSInputChildProjection{TSDataView{child.regular_type, static_cast<const void *>(nullptr)},
                                              std::move(link)};
            }

            return TSInputChildProjection{
                TSDataView{child.input_type, input_element_storage_memory(context, parent.data(), index)}, {}};
        }

        TSDataView target_child_from_input_storage(const TSDataView &parent, std::size_t index)
        {
            auto projection = input_child_projection(parent, index);
            return projection.target_link.valid() ? std::move(projection.target_link)
                                                  : std::move(projection.visible);
        }

        void TSInputSchedulingNotifier::notify(DateTime modified_time)
        {
            if (target != nullptr) { target->notify(modified_time); }
        }

        void TSInputSchedulingNotifier::source_invalidated(const TSDataTracking *) noexcept
        {
            // The observed level dropped every observer before it dies, so
            // there is nothing to unsubscribe; keep only the activity flags.
            if (owner != nullptr)
            {
                owner->observed.reset();
                owner->keyed_subscribed = false;
            }
        }

        TSInputActiveTarget::TSInputActiveTarget() noexcept
        {
            notifier.owner = this;
        }

        TSInputActiveTarget::TSInputActiveTarget(TSInputActiveTarget *parent_, std::size_t slot_) noexcept
            : parent(parent_),
              slot(slot_)
        {
            notifier.owner = this;
        }

        TSInputActiveTarget::~TSInputActiveTarget() noexcept
        {
            unsubscribe();
        }

        TSInputActiveTarget *TSInputActiveTarget::child_at(std::size_t slot_) const noexcept
        {
            return children.find(slot_);
        }

        bool TSInputActiveTarget::has_any_active() const noexcept
        {
            if (active) { return true; }
            return children.any_of([](std::size_t, const TSInputActiveTarget &child) {
                return child.has_any_active();
            });
        }

        DynamicStorageMetrics TSInputActiveTarget::dynamic_storage_metrics() const noexcept
        {
            DynamicStorageMetrics result = children.dynamic_storage_metrics() + key.dynamic_storage_metrics();
            children.for_each([&](std::size_t, const TSInputActiveTarget &child) {
                result.live_bytes += sizeof(TSInputActiveTarget);
                result.reserved_bytes += sizeof(TSInputActiveTarget);
                result += child.dynamic_storage_metrics();
            });
            return result;
        }

        TSInputActiveTarget &TSInputActiveTarget::ensure_child(std::size_t slot_)
        {
            return children.ensure(slot_, [&] { return std::make_unique<TSInputActiveTarget>(this, slot_); });
        }

        void TSInputActiveTarget::subscribe(const TSDataView &observed_, Notifiable *target_notifier,
                                          const ValueView *selected_key)
        {
            if (observed_.valid() && observed.valid() && observed_.data() == observed.data() &&
                observed_.storage_type() == observed.storage_type() &&
                keyed_subscribed == (selected_key != nullptr) &&
                (selected_key == nullptr || key.view().equals(*selected_key)))
            {
                notifier.target = target_notifier;
                return;
            }

            unsubscribe();
            notifier.target = target_notifier;
            if (target_notifier == nullptr || !observed_.valid()) { return; }
            const auto observed_ref = observed_.storage_ref();
            TSDataView observed_view{observed_ref};
            if (selected_key)
            {
                key = Value{*selected_key};
                observed_view.subscribe_key(key.view(), &notifier);
            }
            else { observed_view.subscribe(&notifier); }
            keyed_subscribed = selected_key != nullptr;
            observed = observed_ref;
        }

        void TSInputActiveTarget::unsubscribe() noexcept
        {
            if (!observed.valid()) { return; }
            TSDataView            observed_view{observed};
            [[maybe_unused]] auto reset_observed = make_scope_exit([this]() noexcept {
                observed.reset();
                notifier.target = nullptr;
            });
            [[maybe_unused]] auto unsubscribe_observer =
                make_scope_exit<true>([&] {
                    // Tolerate an observer set that already released this
                    // notifier (source invalidation, keyed bucket erased).
                    if (keyed_subscribed)
                    {
                        if (observed_view.tracking().observers.contains_key(key.view(), &notifier))
                            observed_view.unsubscribe_key(key.view(), &notifier);
                    }
                    else if (observed_view.tracking().observers.contains(&notifier))
                        observed_view.unsubscribe(&notifier);
                    keyed_subscribed = false;
                });
        }

    }  // namespace detail

    TSInputConstructionPlan::TSInputConstructionPlan(const TSValueTypeMetaData &root_schema,
                                                     TSEndpointSchema           endpoint_schema)
        : schema_(&root_schema),
          endpoint_schema_(std::move(endpoint_schema))
    {
        if (!time_series_schema_equivalent(&root_schema, endpoint_schema_.schema()))
        {
            throw std::invalid_argument("TSInput construction annotation schema does not match the root schema");
        }
        validate_input_endpoint_schema(endpoint_schema_, true);
    }

    const TSValueTypeMetaData &TSInputConstructionPlan::schema() const noexcept
    {
        return *schema_;
    }

    const TSEndpointSchema &TSInputConstructionPlan::endpoint_schema() const noexcept
    {
        return endpoint_schema_;
    }

    TSInputConstructionPlan TSInputPlanFactory::compile(const TSValueTypeMetaData &root_schema,
                                                        const TSEndpointSchema    &endpoint_schema)
    {
        return TSInputConstructionPlan{root_schema, endpoint_schema};
    }

    namespace
    {
        [[nodiscard]] TSInputTypeRef resolved_input_storage_type(const TSInputConstructionPlan &plan,
                                                                 std::string_view owner)
        {
            const auto type = TSInputTypeRef::checked(input_storage_type_for(plan.endpoint_schema()));
            if (!type) { throw std::logic_error(std::string{owner} + " could not resolve input storage type"); }
            return type;
        }
    }

    TSInputBuilder::TSInputBuilder(TSInputConstructionPlan plan)
        : plan_(std::move(plan))
    {
        if (detail::input_storage_type_is_realization_invariant(plan_.endpoint_schema()))
        {
            storage_type_ = resolved_input_storage_type(plan_, "TSInputBuilder");
        }
    }

    const TSValueTypeMetaData &TSInputBuilder::schema() const noexcept
    {
        return plan_.schema();
    }

    TSInput TSInputBuilder::make_input() const
    {
        return TSInput{*this};
    }

    const TSInputBuilder *TSInputBuilderFactory::builder_for(const TSValueTypeMetaData &root_schema,
                                                            const TSEndpointSchema    &endpoint_schema)
    {
        return builder_for(TSInputPlanFactory::compile(root_schema, endpoint_schema));
    }

    const TSInputBuilder &TSInputBuilderFactory::checked_builder_for(const TSValueTypeMetaData &root_schema,
                                                                    const TSEndpointSchema    &endpoint_schema)
    {
        return checked_builder_for(TSInputPlanFactory::compile(root_schema, endpoint_schema));
    }

    const TSInputBuilder *TSInputBuilderFactory::builder_for(const TSInputConstructionPlan &plan)
    {
        const auto *schema = plan.endpoint_schema().schema();
        const bool scalar = schema != nullptr && (schema->kind == TSTypeKind::TS || schema->kind == TSTypeKind::SIGNAL ||
                                                  schema->kind == TSTypeKind::REF);
        const bool direct_peered = schema != nullptr && plan.endpoint_schema().is_peered();
        const bool local_scalar = scalar && plan.endpoint_schema().is_local();
        const bool local_fixed = schema != nullptr &&
                                 (schema->kind == TSTypeKind::TSB ||
                                  (schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl())) &&
                                 plan.endpoint_schema().is_local();
        const bool local_keyed = schema != nullptr &&
                                 (schema->kind == TSTypeKind::TSS || schema->kind == TSTypeKind::TSD) &&
                                 plan.endpoint_schema().is_local();
        const bool local_dynamic = schema != nullptr &&
                                   (schema->is_unbounded_tsl() ||
                                    schema->kind == TSTypeKind::TSW) &&
                                   plan.endpoint_schema().is_local();
        const bool structural_root = schema != nullptr &&
                                     (schema->kind == TSTypeKind::TSB ||
                                      schema->kind == TSTypeKind::TSD ||
                                      schema->is_unbounded_tsl()) &&
                                     plan.endpoint_schema().is_non_peered();
        if (!direct_peered && !local_scalar && !local_fixed && !local_keyed && !local_dynamic && !structural_root)
        {
            return nullptr;
        }

        const auto key = plan_cache_key(plan);
        std::lock_guard lock{input_builder_cache_mutex()};
        auto &cache = input_builder_cache();
        if (const auto it = cache.find(key); it != cache.end()) { return it->second.get(); }

        auto builder = std::unique_ptr<TSInputBuilder>(new TSInputBuilder(plan));
        const auto *result = builder.get();
        cache.emplace(key, std::move(builder));
        return result;
    }

    const TSInputBuilder &TSInputBuilderFactory::checked_builder_for(const TSInputConstructionPlan &plan)
    {
        if (const auto *builder = builder_for(plan); builder != nullptr) { return *builder; }
        throw std::invalid_argument(
            "TSInputBuilderFactory requires a peered, local, or supported non-peered composite root");
    }

    void TSInputBuilderFactory::reset() noexcept
    {
        clear_input_binding_caches();
    }

    TSInput::TSInput() noexcept = default;
    DebugTSStorageOffsets TSInput::debug_storage_offsets() noexcept
    {
        static const auto offsets = [] {
            const TSInput sample;
            return sample.data_.debug_offsets(&sample);
        }();
        return offsets;
    }

    TSInput::TSInput(const TSInputBuilder &builder)
        : builder_(&builder),
          schema_(&builder.plan_.schema()),
          data_(builder.storage_type_ ? builder.storage_type_
                                     : resolved_input_storage_type(builder.plan_, "TSInput"))
    {
        attach_root_parent();
    }

    TSInput::TSInput(const TSInputConstructionPlan &plan)
    {
        rebuild_from_plan(plan);
    }

    TSInput::TSInput(const TSInput &other)
        : builder_(other.builder_),
          schema_(other.schema_),
          data_(other.data_)
    {
        attach_root_parent();
    }

    TSInput &TSInput::operator=(const TSInput &other)
    {
        if (this == &other) { return *this; }
        // Release every subscription that observes the current data before
        // that data is replaced.
        active_root_.reset();
        builder_ = other.builder_;
        schema_ = other.schema_;
        data_ = other.data_;
        attach_root_parent();
        return *this;
    }

    TSInput::TSInput(TSInput &&other) noexcept
        : builder_(std::exchange(other.builder_, nullptr)),
          schema_(std::exchange(other.schema_, nullptr)),
          data_(std::move(other.data_)),
          active_root_(std::move(other.active_root_))
    {
        attach_root_parent();
    }

    TSInput &TSInput::operator=(TSInput &&other) noexcept
    {
        if (this != &other)
        {
            // Release every subscription that observes the current data
            // before that data is replaced.
            active_root_.reset();
            builder_ = std::exchange(other.builder_, nullptr);
            schema_ = std::exchange(other.schema_, nullptr);
            data_ = std::move(other.data_);
            active_root_ = std::move(other.active_root_);
            attach_root_parent();
        }
        return *this;
    }

    TSInput::~TSInput() = default;

    bool TSInput::has_value() const noexcept
    {
        return data_.has_value();
    }

    const TSValueTypeMetaData *TSInput::schema() const noexcept
    {
        return schema_;
    }

    TSInputTypeRef TSInput::type_ref() const
    {
        const auto type = data_.type_ref();
        return type ? TSInputTypeRef::checked(type) : TSInputTypeRef{};
    }

    DynamicStorageMetrics TSInput::dynamic_storage_metrics() const noexcept
    {
        DynamicStorageMetrics result{};
        if (data_.has_value())
        {
            const auto view = data_.view();
            result += view.dynamic_storage_metrics();
            result += detail::input_target_link_dynamic_storage_metrics(view);
        }
        if (active_root_ != nullptr)
        {
            result.live_bytes += sizeof(detail::TSInputActiveTarget);
            result.reserved_bytes += sizeof(detail::TSInputActiveTarget);
            result += active_root_->dynamic_storage_metrics();
        }
        return result;
    }

    NodeView TSInput::owner_node() const
    {
        return has_value() ? data_.view().owner_node() : NodeView{};
    }

    GraphView TSInput::owner_graph() const
    {
        return has_value() ? data_.view().owner_graph() : GraphView{};
    }

    void TSInput::bind_node_parent(const NodeView &node, TSEndpointOwnerPort port)
    {
        if (has_value()) { data_.view().bind_parent(node, port); }
    }

    void TSInput::clear_node_parent()
    {
        attach_root_parent();
    }

    TSInputView TSInput::view(Notifiable *scheduling_notifier, DateTime evaluation_time)
    {
        return TSInputView{this, data_.view(), {}, nullptr, scheduling_notifier, evaluation_time};
    }

    TSInputView TSInput::view(Notifiable *scheduling_notifier, DateTime evaluation_time) const
    {
        return TSInputView{const_cast<TSInput *>(this), data_.view(), {}, nullptr, scheduling_notifier, evaluation_time};
    }

    void TSInput::rebuild_from_plan(const TSInputConstructionPlan &plan)
    {
        schema_ = &plan.schema();
        const auto type = input_storage_type_for(plan.endpoint_schema());
        if (!type) { throw std::logic_error("TSInput could not resolve input storage type"); }
        // Release every subscription that observes the current data before
        // that data is replaced.
        active_root_.reset();
        data_ = TSData{type};
        attach_root_parent();
    }

    void TSInput::attach_root_parent()
    {
        if (has_value())
        {
            auto root = data_.view();
            root.bind_parent(*this, TS_DATA_NO_CHILD_ID);
            detail::attach_owned_ts_data_parents(root.borrowed_ref());
        }
    }

    void TSInput::record_child_modified(std::size_t, DateTime)
    {
    }

    void TSInput::make_key_active(std::vector<std::size_t> path, TSDataView observed,
                                  const ValueView &key, Notifiable *target_notifier)
    {
        if (!active_root_) { active_root_ = std::make_unique<detail::TSInputActiveTarget>(); }
        auto *active = active_root_.get();
        for (const auto slot : path) { active = &active->ensure_child(slot); }
        active->active = true;
        active->mode = TSInputActivityMode::Key;
        active->subscribe(observed, target_notifier, &key);
    }

    void TSInput::make_active(std::vector<std::size_t> path, TSDataView observed, Notifiable *target_notifier,
                              TSInputActivityMode mode)
    {
        if (!active_root_) { active_root_ = std::make_unique<detail::TSInputActiveTarget>(); }
        auto *active = active_root_.get();
        for (const auto slot : path) { active = &active->ensure_child(slot); }
        active->active = true;
        active->mode = mode;
        active->subscribe(observed, target_notifier);
    }

    namespace
    {
        [[nodiscard]] TSDataView activity_storage_at(const TSDataView &root,
                                                     std::span<const std::size_t> path)
        {
            auto current = root.borrowed_ref();
            for (const auto slot : path)
            {
                const auto *context = input_context_for(current.storage_type());
                if (detail::is_target_link_view(current) || context == nullptr ||
                    slot >= context->children.size() ||
                    (context->schema->kind != TSTypeKind::TSB &&
                     (context->schema->kind != TSTypeKind::TSL || context->schema->is_unbounded_tsl())))
                {
                    throw std::invalid_argument("input checkpoint activity requires static owned paths; nested target activity is unsupported");
                }
                auto child = detail::input_child_projection(current, slot);
                current = child.target_link.valid() ? std::move(child.target_link) : std::move(child.visible);
            }
            return current;
        }

        template <typename Visitor>
        void visit_activity_links(const TSDataView &storage, std::vector<std::size_t> &path,
                                  const Visitor &visitor)
        {
            if (detail::is_target_link_view(storage))
            {
                visitor(storage, path);
                return;
            }
            const auto *context = input_context_for(storage.storage_type());
            if (context == nullptr) { return; }
            if (context->schema->kind != TSTypeKind::TSB &&
                (context->schema->kind != TSTypeKind::TSL || context->schema->is_unbounded_tsl()))
            {
                throw std::invalid_argument("input checkpoint activity requires static owned input storage");
            }
            for (std::size_t slot = 0; slot < context->children.size(); ++slot)
            {
                auto child = detail::input_child_projection(storage, slot);
                path.push_back(slot);
                visit_activity_links(child.target_link.valid() ? child.target_link : child.visible, path, visitor);
                path.pop_back();
            }
        }

        void capture_owned_activity(const detail::TSInputActiveTarget &node, std::vector<std::size_t> &path,
                                    std::vector<TSInputActivityEntry> &result)
        {
            if (node.active) { result.push_back({path, node.mode, node.mode == TSInputActivityMode::Key ? node.key : Value{}}); }
            node.children.for_each([&](std::size_t slot, const detail::TSInputActiveTarget &child) {
                path.push_back(slot);
                capture_owned_activity(child, path, result);
                path.pop_back();
            });
        }

        void clear_target_activity(detail::TSInputTargetLinkStorage &storage,
                                   detail::TSInputTargetActiveNode &node,
                                   FirstExceptionRecorder &errors) noexcept
        {
            errors.capture([&] { storage.make_passive(&node); });
            node.children.for_each([&](std::size_t, detail::TSInputTargetActiveNode &child) {
                clear_target_activity(storage, child, errors);
            });
        }

        void deactivate_owned_target_links(const TSDataView &root, FirstExceptionRecorder &errors) noexcept
        {
            if (!root.valid()) { return; }
            if (auto *link = detail::mutable_target_link_storage(root); link != nullptr)
            {
                if (auto *active = link->state_.active_root()) { clear_target_activity(*link, *active, errors); }
                return;
            }
            const auto &ops = root.ops();
            const auto *ownership = ops.ownership_ops;
            if (ownership == nullptr || ownership->child_count == nullptr || ownership->child_at == nullptr)
            {
                return;
            }
            const auto count = ownership->child_count(ops.context, root.data());
            for (std::size_t index = 0; index < count; ++index)
            {
                const auto owned = ownership->child_at(ops.context, const_cast<void *>(root.data()), index);
                if (!owned.type || owned.data == nullptr) { continue; }
                deactivate_owned_target_links(TSDataView{owned.type, owned.data}, errors);
            }
        }
    }

    void TSInput::make_all_passive()
    {
        active_root_.reset();
        if (!has_value()) { return; }
        FirstExceptionRecorder errors;
        deactivate_owned_target_links(data_.view(), errors);
        errors.rethrow_if_any();
    }

    std::vector<TSInputActivityEntry> TSInputView::checkpoint_activity() const
    {
        if (input_ == nullptr || !input_->has_value() || data_.raw_data.data() != input_->data_.view().data() ||
            (data_.is_target_position() && !data_.is_target_root()))
        {
            throw std::invalid_argument("input checkpoint activity requires a complete input root");
        }
        std::vector<TSInputActivityEntry> result;
        std::vector<std::size_t> path;
        if (input_->active_root_) { capture_owned_activity(*input_->active_root_, path, result); }
        auto root = input_->data_.view();
        visit_activity_links(root, path, [&](const TSDataView &storage, const auto &active_path) {
            const auto *link = detail::target_link_storage(storage);
            const auto *active = link->state()->active_root();
            if (active == nullptr) { return; }
            if (active->children.any_of([](std::size_t, const detail::TSInputTargetActiveNode &child) {
                    return child.has_any_active();
                }))
            {
                throw std::invalid_argument("input checkpoint nested target activity is unsupported");
            }
            if (active->locally_active)
            {
                const auto mode = active->observation_kind == detail::TSInputObservationKind::Value
                    ? TSInputActivityMode::Value : active->observation_kind == detail::TSInputObservationKind::Key
                    ? TSInputActivityMode::Key : TSInputActivityMode::Structural;
                result.push_back({active_path, mode, mode == TSInputActivityMode::Key ? active->key : Value{}});
            }
        });
        std::sort(result.begin(), result.end(), [](const auto &left, const auto &right) { return left.path < right.path; });
        validate_checkpoint_activity(result);
        return result;
    }

    void TSInputView::validate_checkpoint_activity(std::span<const TSInputActivityEntry> activity) const
    {
        if (input_ == nullptr || !input_->has_value() || data_.raw_data.data() != input_->data_.view().data() ||
            (data_.is_target_position() && !data_.is_target_root()))
        {
            throw std::invalid_argument("input checkpoint activity requires a complete input root");
        }
        auto root = input_->data_.view();
        std::vector<std::size_t> path;
        visit_activity_links(root, path, [](const TSDataView &, const auto &) {});
        const TSInputActivityEntry *previous = nullptr;
        for (const auto &entry : activity)
        {
            if ((entry.mode != TSInputActivityMode::Value && entry.mode != TSInputActivityMode::Structural &&
                 entry.mode != TSInputActivityMode::Key) ||
                (previous != nullptr && !(previous->path < entry.path)))
            {
                throw std::invalid_argument("input checkpoint activity has an invalid mode, duplicate, or unordered path");
            }
            auto storage = activity_storage_at(root, entry.path);
            const auto *schema = detail::target_link_schema(storage);
            if (schema == nullptr) { schema = storage.schema(); }
            if (entry.mode == TSInputActivityMode::Structural &&
                detail::input_endpoint_ops_for(schema).structural_observation == nullptr)
            {
                throw std::invalid_argument("input checkpoint structural activity is unsupported for this shape");
            }
            if (entry.mode == TSInputActivityMode::Key &&
                (schema->kind != TSTypeKind::TSD || !entry.key.has_value() ||
                 !TypeRegistry::instance().value_is_a(entry.key.schema(), schema->key_type())))
                throw std::invalid_argument("input checkpoint key activity requires a dictionary and matching key");
            previous = &entry;
        }
    }

    bool TSInputView::restore_checkpoint_activity(std::span<const TSInputActivityEntry> activity)
    {
        validate_checkpoint_activity(activity);
        input_->make_all_passive();
        bool modified = false;
        for (const auto &entry : activity)
        {
            auto projection = borrowed_ref();
            for (const auto slot : entry.path) { projection = projection.indexed_child_at(slot); }
            if (entry.mode == TSInputActivityMode::Value)
            {
                projection.make_active();
                modified = projection.modified() || modified;
            }
            else
            {
                if (entry.mode == TSInputActivityMode::Key) { projection.make_key_active(entry.key.view()); }
                else { projection.make_structural_active(); }
                const auto &value = projection.data_view();
                if (value.valid())
                {
                    auto observed = detail::structural_observation_for(value);
                    modified = observed.modified(evaluation_time_) || modified;
                }
            }
        }
        return modified;
    }

    void TSInput::make_passive(const std::vector<std::size_t> &path)
    {
        auto *active = active_root_.get();
        for (const auto slot : path)
        {
            if (active == nullptr) { return; }
            active = active->child_at(slot);
        }
        if (active == nullptr || !active->active) { return; }

        active->unsubscribe();
        active->active = false;

        while (active != nullptr && !active->has_any_active())
        {
            auto *parent = active->parent;
            if (parent == nullptr)
            {
                active_root_.reset();
                return;
            }
            const auto slot = active->slot;
            active = parent;
            static_cast<void>(active->children.erase(slot));
        }
    }

    bool TSInput::active(const std::vector<std::size_t> &path) const noexcept
    {
        auto *active = active_root_.get();
        for (const auto slot : path)
        {
            if (active == nullptr) { return false; }
            active = active->child_at(slot);
        }
        return active != nullptr && active->active;
    }

    namespace
    {
        /** Descend the activity trie along the parent chain: recurse to the
            root, then take one ``child_at(child_id)`` step per level on the
            unwind — the same traversal ``active(path)`` performs, without
            materialising the path vector. */
        [[nodiscard]] const detail::TSInputActiveTarget *descend_active_trie(
            const TSParentLink &link, const detail::TSInputActiveTarget *root) noexcept
        {
            if (!link.has_ts_data_parent()) { return root; }
            const auto *parent_node = descend_active_trie(link.parent_link(), root);
            return parent_node != nullptr ? parent_node->child_at(link.child_id) : nullptr;
        }
    }  // namespace

    bool TSInput::active(const TSParentLink &leaf_link) const noexcept
    {
        const auto *node = descend_active_trie(leaf_link, active_root_.get());
        return node != nullptr && node->active;
    }

}  // namespace hgraph

namespace hgraph::ts_input_seams
{
    const TSValueTypeMetaData &input_schema(const void *context) noexcept
    {
        return *static_cast<const InputBindingContext *>(context)->schema;
    }

    const detail::TSInputEndpointOps &input_endpoint_ops(const void *context) noexcept
    {
        return *static_cast<const InputBindingContext *>(context)->endpoint_ops;
    }

    ValueTypeRef input_value_binding(const void *context) noexcept
    {
        return static_cast<const InputBindingContext *>(context)->value_binding;
    }

    ValueTypeRef input_delta_binding(const void *context) noexcept
    {
        return static_cast<const InputBindingContext *>(context)->delta_binding;
    }

    std::size_t input_child_count(const void *context) noexcept
    {
        return static_cast<const InputBindingContext *>(context)->children.size();
    }

    TSRoleTypeRef input_child_type(const void *context, const void *memory, std::size_t index) noexcept
    {
        return input_value_storage_type(context, memory, index);
    }

    const void *input_child_memory(const void *context, const void *memory, std::size_t index) noexcept
    {
        return input_element_memory(context, memory, index);
    }

    TSDataView input_child_delta_source(const void *context, const void *memory, std::size_t index) noexcept
    {
        const auto *state = static_cast<const InputBindingContext *>(context);
        if (memory != nullptr && index < state->children.size())
        {
            const auto &child = state->children[index];
            if (child.target_link && child.input_type &&
                child.input_type.schema()->kind != TSTypeKind::SIGNAL)
            {
                return {child.input_type, input_element_storage_memory(context, memory, index)};
            }
        }
        return input_indexed_child_view(context, memory, index);
    }

    bool input_child_modified(const void *context, const void *memory, std::size_t index)
    {
        return input_child_modified_for_parent_time(context, memory, index);
    }

    std::int64_t input_list_ordinal_key(const void *context, std::size_t index) noexcept
    {
        return static_cast<const InputBindingContext *>(context)->delta.list().ordinal_keys[index];
    }
}  // namespace hgraph::ts_input_seams
