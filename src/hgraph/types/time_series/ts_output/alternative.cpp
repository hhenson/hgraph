#include "borrowed_empty_fixed.h"
#include "from_ref_descriptor.h"
#include "nullable.h"
#include "../detail/sampled_move.h"
#include "../ts_data/ownership.h"
#include "../ts_input/target_link_ops.h"
#include <hgraph/types/time_series/ts_output/alternative.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/util/scope.h>

#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_data/proxy.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_output/forwarding.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value.h>

#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph::detail
{
    namespace
    {
        [[nodiscard]] bool alternative_route_matches_key_adapter(const TSValueTypeMetaData *source,
                                                                 const TSValueTypeMetaData &requested) noexcept
        {
            if (source == nullptr || source->kind != requested.kind) { return false; }
            if (!time_series_schema_equivalent(source, &requested) ||
                time_series_key_layouts_match(source, &requested))
            {
                return false;
            }
            if (requested.kind == TSTypeKind::TSS) { return true; }
            return requested.kind == TSTypeKind::TSD &&
                   time_series_key_layouts_match(source->element_ts(), requested.element_ts());
        }

        [[nodiscard]] ValueTypeRef realized_tss_element_binding(const TSValueTypeMetaData &schema)
        {
            const auto *set_schema = value_schema_without_storage(schema.value_type);
            if (set_schema == nullptr || set_schema->try_value_kind() != ValueTypeKind::Set ||
                set_schema->element_type == nullptr)
            {
                throw std::logic_error("TSS alternative element schema is incomplete");
            }
            const auto binding = value_type_for_active_realization(set_schema->element_type);
            if (!binding)
            {
                throw std::logic_error("TSS alternative element binding is not resolved");
            }
            return binding;
        }

        bool alternative_route_matches_nullable(const TSValueTypeMetaData *source,
                                                const TSValueTypeMetaData &requested)
        {
            if (source == nullptr || requested.kind != TSTypeKind::TS ||
                requested.value_schema == nullptr || !requested.value_schema->is_optional()) { return false; }
            source = TypeRegistry::instance().dereference(source);
            return source != nullptr && source->kind == TSTypeKind::TS &&
                   source->value_schema == requested.value_schema->element_type;
        }

        // An ordinary plain scalar may be designated through its read-only
        // nullable view. Existing REF designations retain their exact target type.
        const TSValueTypeMetaData *nullable_reference_target(const TSValueTypeMetaData *source,
                                                             const TSValueTypeMetaData &requested)
        {
            if (source == nullptr || source->kind != TSTypeKind::TS || requested.kind != TSTypeKind::REF)
                return nullptr;
            const auto *target = requested.referenced_ts();
            return target != nullptr && alternative_route_matches_nullable(source, *target) ? target : nullptr;
        }

        TSOutputView reference_source(const TSOutputView &source, const TSValueTypeMetaData &requested)
        {
            if (const auto *target = nullable_reference_target(source.schema(), requested))
                return source.binding_for(*target).view(source.evaluation_time());
            return source.borrowed_ref();
        }

        struct ToRefBuildContext
        {
            const TSOutput *output{nullptr};
        };

        [[nodiscard]] constexpr std::size_t ts_kind_index(TSTypeKind kind) noexcept
        {
            return static_cast<std::size_t>(kind);
        }

        [[nodiscard]] constexpr std::size_t endpoint_role_index(TSEndpointRole role) noexcept
        {
            return static_cast<std::size_t>(role);
        }

        [[nodiscard]] TSRoleTypeRef alternative_type_for(TSRoleTypeRef source,
                                                             TypeRole role,
                                                             std::string_view label)
        {
            const auto *schema = source.schema();
            if (schema == nullptr || !is_migrated_ts_root_schema(schema)) { return source; }
            return TSRoleTypeRef{
                intern_ts_type(*schema, role, source.checked_plan(), source.ops_ref(), label)};
        }

        [[nodiscard]] DateTime concrete_reference_time(DateTime time) noexcept
        {
            return time != MIN_DT ? time : MIN_ST;
        }

        [[nodiscard]] TSRoleTypeRef checked_endpoint_storage_type(const TSEndpointSchema &endpoint_schema)
        {
            const auto type = output_data_storage_type_for(endpoint_schema);
            if (!type)
            {
                throw std::logic_error("TSOutput from-REF alternative could not resolve output endpoint storage");
            }
            return type;
        }

        [[nodiscard]] TSRoleTypeRef checked_from_ref_storage_type(const TSEndpointSchema &endpoint_schema)
        {
            return alternative_type_for(
                checked_endpoint_storage_type(endpoint_schema), TypeRole::Output,
                "ts.alternative.from-ref.output");
        }

        [[nodiscard]] ValueTypeRef realized_tsd_key_binding(
            const TSValueTypeMetaData &schema)
        {
            const auto binding = value_type_for_active_realization(schema.key_type());
            if (!binding)
            {
                throw std::logic_error("TSD alternative key binding is not resolved");
            }
            return binding;
        }

        [[nodiscard]] bool field_name_equal(const TSFieldMetaData &lhs, const TSFieldMetaData &rhs) noexcept
        {
            const std::string_view lname = lhs.name != nullptr ? std::string_view{lhs.name} : std::string_view{};
            const std::string_view rname = rhs.name != nullptr ? std::string_view{rhs.name} : std::string_view{};
            return lname == rname;
        }

        [[nodiscard]] std::optional<std::size_t> field_index_by_name(
            const TSValueTypeMetaData *schema, const TSFieldMetaData &field) noexcept
        {
            if (schema == nullptr || schema->kind != TSTypeKind::TSB) { return std::nullopt; }
            for (std::size_t index = 0; index < schema->field_count(); ++index)
            {
                if (field_name_equal(schema->fields()[index], field)) { return index; }
            }
            return std::nullopt;
        }

        [[nodiscard]] bool is_to_ref_shape(const TSValueTypeMetaData *source_schema,
                                           const TSValueTypeMetaData *requested_schema);

        [[nodiscard]] bool to_ref_shape_matches_unsupported(const TSValueTypeMetaData *,
                                                            const TSValueTypeMetaData *) noexcept
        {
            return false;
        }

        [[nodiscard]] bool to_ref_shape_matches_ref(const TSValueTypeMetaData *source_schema,
                                                    const TSValueTypeMetaData *requested_schema)
        {
            const auto *target_schema = requested_schema->referenced_ts();
            return target_schema != nullptr && target_schema->kind != TSTypeKind::REF &&
                   time_series_value_equivalent(target_schema, source_schema);
        }

        [[nodiscard]] bool to_ref_shape_matches_bundle(const TSValueTypeMetaData *source_schema,
                                                       const TSValueTypeMetaData *requested_schema)
        {
            if (source_schema->field_count() != requested_schema->field_count()) { return false; }
            for (std::size_t index = 0; index < requested_schema->field_count(); ++index)
            {
                if (!field_name_equal(source_schema->fields()[index], requested_schema->fields()[index]))
                {
                    return false;
                }
                if (!is_to_ref_shape(source_schema->fields()[index].type, requested_schema->fields()[index].type))
                {
                    return false;
                }
            }
            return true;
        }

        [[nodiscard]] bool to_ref_shape_matches_list(const TSValueTypeMetaData *source_schema,
                                                     const TSValueTypeMetaData *requested_schema)
        {
            return source_schema->fixed_size() == requested_schema->fixed_size() &&
                   !requested_schema->is_unbounded_tsl() &&
                   is_to_ref_shape(source_schema->element_ts(), requested_schema->element_ts());
        }

        [[nodiscard]] bool to_ref_shape_matches_dict(const TSValueTypeMetaData *source_schema,
                                                     const TSValueTypeMetaData *requested_schema)
        {
            return key_schemas_storage_equivalent(source_schema->key_type(), requested_schema->key_type()) &&
                   is_to_ref_shape(source_schema->element_ts(), requested_schema->element_ts());
        }

        using ToRefShapeMatchesFn = bool (*)(const TSValueTypeMetaData *, const TSValueTypeMetaData *);

        [[nodiscard]] ToRefShapeMatchesFn to_ref_shape_matcher_for(TSTypeKind kind) noexcept
        {
            static constexpr std::size_t kind_count = ts_kind_index(TSTypeKind::SIGNAL) + 1U;
            static const std::array<ToRefShapeMatchesFn, kind_count> table{
                &to_ref_shape_matches_unsupported,
                &to_ref_shape_matches_unsupported,
                &to_ref_shape_matches_dict,
                &to_ref_shape_matches_list,
                &to_ref_shape_matches_unsupported,
                &to_ref_shape_matches_bundle,
                &to_ref_shape_matches_ref,
                &to_ref_shape_matches_unsupported,
            };

            const auto index = ts_kind_index(kind);
            return index < table.size() ? table[index] : &to_ref_shape_matches_unsupported;
        }

        [[nodiscard]] bool is_to_ref_shape(const TSValueTypeMetaData *source_schema,
                                           const TSValueTypeMetaData *requested_schema)
        {
            if (source_schema == nullptr || requested_schema == nullptr) { return false; }
            if (requested_schema->kind != TSTypeKind::REF && source_schema->kind != requested_schema->kind)
            {
                return false;
            }
            return to_ref_shape_matcher_for(requested_schema->kind)(source_schema, requested_schema);
        }

        using AlternativeRouteMatchesFn = bool (*)(const TSValueTypeMetaData *, const TSValueTypeMetaData &);

        [[nodiscard]] bool alternative_route_matches_to_ref(const TSValueTypeMetaData *source_schema,
                                                            const TSValueTypeMetaData &requested_schema)
        {
            return is_to_ref_shape(source_schema, &requested_schema);
        }

        // A reference to a fixed collection can supply references to its live
        // positions. Build the ordinary from-REF view first so those positions
        // keep their identities when the whole collection is retargeted.
        [[nodiscard]] bool reference_to_item_references(const TSValueTypeMetaData *source,
                                                        const TSValueTypeMetaData &requested)
        {
            return source != nullptr && source->kind == TSTypeKind::REF &&
                   (requested.kind == TSTypeKind::TSL || requested.kind == TSTypeKind::TSB) &&
                   is_to_ref_shape(source->referenced_ts(), &requested);
        }

        /**
         * INTERIOR from-REF shapes (time_series.rst, keyed/structural
         * inverse conversion): the source carries REF positions below the
         * top level where the requested schema wants the dereferenced
         * value. ``allow_dict`` distinguishes the keyed recursion (a TSD
         * element may itself convert) from fixed prefixes (a TSD below a
         * fixed container is only supported when already reference-free -
         * such a subtree passes via schema equivalence).
         */
        [[nodiscard]] bool is_from_ref_interior_shape(const TSValueTypeMetaData *source_schema,
                                                      const TSValueTypeMetaData *requested_schema,
                                                      bool allow_dict);

        [[nodiscard]] bool alternative_route_matches_from_ref(const TSValueTypeMetaData *source_schema,
                                                              const TSValueTypeMetaData &requested_schema) noexcept
        {
            return source_schema != nullptr && source_schema->kind == TSTypeKind::REF &&
                   requested_schema.kind != TSTypeKind::REF &&
                   (requested_schema.kind == TSTypeKind::SIGNAL ||
                    is_from_ref_interior_shape(
                        source_schema->referenced_ts(), &requested_schema, true));
        }

        [[nodiscard]] bool from_ref_interior_shape_matches_unsupported(const TSValueTypeMetaData *,
                                                                       const TSValueTypeMetaData *, bool) noexcept
        {
            return false;
        }

        [[nodiscard]] bool from_ref_interior_shape_matches_bundle(const TSValueTypeMetaData *source_schema,
                                                                  const TSValueTypeMetaData *requested_schema, bool)
        {
            if (source_schema->field_count() != requested_schema->field_count()) { return false; }
            for (std::size_t index = 0; index < requested_schema->field_count(); ++index)
            {
                const auto source_index = field_index_by_name(
                    source_schema, requested_schema->fields()[index]);
                if (!source_index.has_value() ||
                    !is_from_ref_interior_shape(source_schema->fields()[*source_index].type,
                                                requested_schema->fields()[index].type, false))
                {
                    return false;
                }
            }
            return true;
        }

        [[nodiscard]] bool from_ref_interior_shape_matches_list(const TSValueTypeMetaData *source_schema,
                                                                const TSValueTypeMetaData *requested_schema, bool)
        {
            return source_schema->fixed_size() == requested_schema->fixed_size() &&
                   !requested_schema->is_unbounded_tsl() &&
                   is_from_ref_interior_shape(source_schema->element_ts(), requested_schema->element_ts(), false);
        }

        [[nodiscard]] bool from_ref_interior_shape_matches_dict(const TSValueTypeMetaData *source_schema,
                                                                const TSValueTypeMetaData *requested_schema,
                                                                bool allow_dict)
        {
            return allow_dict &&
                   key_schemas_storage_equivalent(source_schema->key_type(), requested_schema->key_type()) &&
                   is_from_ref_interior_shape(source_schema->element_ts(), requested_schema->element_ts(), true);
        }

        using FromRefInteriorShapeMatchesFn = bool (*)(const TSValueTypeMetaData *, const TSValueTypeMetaData *,
                                                       bool);

        [[nodiscard]] FromRefInteriorShapeMatchesFn from_ref_interior_shape_matcher_for(TSTypeKind kind) noexcept
        {
            static constexpr std::size_t kind_count = ts_kind_index(TSTypeKind::SIGNAL) + 1U;
            static const std::array<FromRefInteriorShapeMatchesFn, kind_count> table{
                &from_ref_interior_shape_matches_unsupported,
                &from_ref_interior_shape_matches_unsupported,
                &from_ref_interior_shape_matches_dict,
                &from_ref_interior_shape_matches_list,
                &from_ref_interior_shape_matches_unsupported,
                &from_ref_interior_shape_matches_bundle,
                &from_ref_interior_shape_matches_unsupported,
                &from_ref_interior_shape_matches_unsupported,
            };

            const auto index = ts_kind_index(kind);
            return index < table.size() ? table[index] : &from_ref_interior_shape_matches_unsupported;
        }

        /** BUILD-TIME: runs once per [source view, requested schema] route
            probe; the resulting alternative is cached by that key. */
        [[nodiscard]] bool is_from_ref_interior_shape(const TSValueTypeMetaData *source_schema,
                                                      const TSValueTypeMetaData *requested_schema,
                                                      bool allow_dict)
        {
            if (source_schema == nullptr || requested_schema == nullptr) { return false; }
            // Reordered bundles reach this point one name-matched field at a
            // time. Equivalent fields still need the growing-list check. The
            // equivalent branch of binding_compatible cannot re-enter can_bind.
            if (time_series_schema_equivalent(source_schema, requested_schema))
                return TSOutput::binding_compatible(source_schema, *requested_schema);
            if (source_schema->kind == TSTypeKind::REF && requested_schema->kind != TSTypeKind::REF)
            {
                return is_from_ref_interior_shape(
                    source_schema->referenced_ts(), requested_schema, allow_dict);
            }
            if (source_schema->kind != requested_schema->kind) { return false; }
            return from_ref_interior_shape_matcher_for(requested_schema->kind)(source_schema, requested_schema,
                                                                               allow_dict);
        }

        [[nodiscard]] bool alternative_route_matches_from_ref_interior(const TSValueTypeMetaData *source_schema,
                                                                       const TSValueTypeMetaData &requested_schema)
        {
            return source_schema != nullptr && source_schema->kind != TSTypeKind::REF &&
                   requested_schema.kind != TSTypeKind::REF &&
                   !(time_series_schema_equivalent(source_schema, &requested_schema) &&
                     time_series_key_layouts_match(source_schema, &requested_schema)) &&
                   is_from_ref_interior_shape(source_schema, &requested_schema, true);
        }

        [[nodiscard]] TSEndpointSchema from_ref_endpoint_schema_for(const TSValueTypeMetaData *schema);

        [[nodiscard]] TSEndpointSchema peered_from_ref_endpoint_schema_for(const TSValueTypeMetaData *schema)
        {
            return TSEndpointSchema::peered(schema);
        }

        [[nodiscard]] bool is_empty_fixed_structure_schema(const TSValueTypeMetaData *schema) noexcept
        {
            if (schema == nullptr) { return false; }
            if (schema->kind == TSTypeKind::TSB) { return schema->field_count() == 0; }
            return schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl() && schema->fixed_size() == 0;
        }

        [[nodiscard]] TSEndpointSchema bundle_from_ref_endpoint_schema_for(const TSValueTypeMetaData *schema)
        {
            if (schema->field_count() == 0) { return TSEndpointSchema::peered(schema); }
            std::vector<TSEndpointSchema> children;
            children.reserve(schema->field_count());
            for (std::size_t index = 0; index < schema->field_count(); ++index)
            {
                children.push_back(from_ref_endpoint_schema_for(schema->fields()[index].type));
            }
            return TSEndpointSchema::non_peered(schema, std::move(children));
        }

        [[nodiscard]] TSEndpointSchema list_from_ref_endpoint_schema_for(const TSValueTypeMetaData *schema)
        {
            if (schema->is_unbounded_tsl() || schema->fixed_size() == 0) { return TSEndpointSchema::peered(schema); }
            return TSEndpointSchema::non_peered_list(schema, from_ref_endpoint_schema_for(schema->element_ts()));
        }

        using FromRefEndpointSchemaForFn = TSEndpointSchema (*)(const TSValueTypeMetaData *);

        [[nodiscard]] FromRefEndpointSchemaForFn from_ref_endpoint_schema_builder_for(TSTypeKind kind) noexcept
        {
            static constexpr std::size_t kind_count = ts_kind_index(TSTypeKind::SIGNAL) + 1U;
            static const std::array<FromRefEndpointSchemaForFn, kind_count> table{
                &peered_from_ref_endpoint_schema_for,
                &peered_from_ref_endpoint_schema_for,
                &peered_from_ref_endpoint_schema_for,
                &list_from_ref_endpoint_schema_for,
                &peered_from_ref_endpoint_schema_for,
                &bundle_from_ref_endpoint_schema_for,
                &peered_from_ref_endpoint_schema_for,
                &peered_from_ref_endpoint_schema_for,
            };

            const auto index = ts_kind_index(kind);
            return index < table.size() ? table[index] : &peered_from_ref_endpoint_schema_for;
        }

        [[nodiscard]] TSEndpointSchema from_ref_endpoint_schema_for(const TSValueTypeMetaData *schema)
        {
            if (schema == nullptr)
            {
                throw std::invalid_argument("TSOutput from-REF endpoint schema requires a time-series schema");
            }
            return from_ref_endpoint_schema_builder_for(schema->kind)(schema);
        }

        [[nodiscard]] TSDataView endpoint_child_view(const TSDataView &parent, std::size_t index)
        {
            auto projection = input_child_projection(parent, index);
            if (projection.target_link.valid())
            {
                return TSOutputAlternativeStore::child_view_with_parent(parent, projection.target_link, index);
            }
            if (projection.visible.valid())
            {
                return TSOutputAlternativeStore::child_view_with_parent(parent, projection.visible, index);
            }
            return {};
        }

        void unbind_target_link_at(const TSDataView &target, DateTime modified_time, bool teardown)
        {
            auto *link = mutable_target_link_storage(target);
            if (link == nullptr)
            {
                throw std::logic_error("TSOutput from-REF target unbinding requires TargetLink storage");
            }
            if (teardown) { link->retire(modified_time); }
            else if (link->tracks_producer() && modified_time != MIN_DT &&
                     !link->tracking.parent.has_ts_data_parent())
            {
                // hgraph#1936, hgraph#2114: a running root adapter clear is a
                // forwarding withdrawal (P3, TS-7, TS-17). Route scalar and
                // keyed root adapters alike through unbind_structural(time, true)
                // so watchers wake once (even after a same-cycle write),
                // followers re-point, and the cleared adapter reads and
                // checkpoints invalid/unmodified/MIN_DT. Non-peered structural
                // child links keep link->unbind(time) so whole-container REF
                // disconnects do not spuriously notify the parent container.
                link->unbind_structural(modified_time, true);
            }
            else if (link->tracks_keyed_producer() || target.schema() == nullptr ||
                     (target.schema()->kind != TSTypeKind::TSS && target.schema()->kind != TSTypeKind::TSD))
            {
                link->unbind(modified_time);
            }
            else
            {
                // Keyed structures must reconcile the published key set, as
                // before: the source slot store remains allocated until
                // erase, so the link can project removals without copying
                // its keys.
                link->unbind_structural(modified_time);
            }
        }

        void bind_target_link_at(const TSDataView &target, const TSOutputView &output, DateTime modified_time)
        {
            auto *link = mutable_target_link_storage(target);
            if (link == nullptr)
            {
                throw std::logic_error("TSOutput from-REF target binding requires TargetLink storage");
            }
            const auto *schema = target_link_schema(target);
            if (schema == nullptr)
            {
                throw std::logic_error("TSOutput from-REF target binding requires a target schema");
            }
            // Compare the adapted bind target, just as bind_impl does. A
            // stable endpoint can expose a REF or interior-REF alternative;
            // comparing its raw handle would resample an unchanged binding
            // and hide the current target's removals.
            if (link->bound_to(*schema, output)) { return; }
            if (schema->kind == TSTypeKind::TSS || schema->kind == TSTypeKind::TSD)
            {
                link->bind_sampled(*schema, output, modified_time);
                return;
            }
            // A scalar or fixed-shape reference retarget samples a live source
            // at the retarget time without creating structural slot state.
            link->bind_current_value(*schema, output, modified_time);
        }

        /**
         * The fixed container (TSL / TSB) that ``source`` shows: bound
         * forwarding links are followed to their target. The result is
         * unbound when ``source`` is, or when the chain ends at an unbound
         * forwarding link: such a container has no children to project, and
         * its projection stays unbound until the link binds (hgraph#2053).
         */
        [[nodiscard]] TSOutputView fixed_structural_source(const TSOutputView &source)
        {
            if (!source.bound()) { return {}; }
            auto structural = source.borrowed_ref();
            std::vector<TSOutputHandle> forwarding_path;
            while (structural.forwarding())
            {
                if (!structural.forwarding_bound()) { return {}; }
                auto target = structural.forwarding_target();
                if (std::ranges::any_of(forwarding_path, [&](const TSOutputHandle &visited) {
                        return visited.same_as(target);
                    }))
                {
                    throw std::logic_error("TSOutput from-REF output child projection encountered a forwarding cycle");
                }
                forwarding_path.push_back(target);
                structural = target.view(source.evaluation_time());
            }
            return structural;
        }

        [[nodiscard]] TSOutputView output_child_view(const TSOutputView &parent,
                                                     const TSValueTypeMetaData &parent_schema,
                                                     std::size_t index)
        {
            if (parent_schema.kind != TSTypeKind::TSL && parent_schema.kind != TSTypeKind::TSB)
            {
                throw std::logic_error("TSOutput from-REF cannot project a child from this output schema");
            }
            const auto structural_parent = fixed_structural_source(parent);
            if (!structural_parent.bound())
            {
                throw std::logic_error("TSOutput from-REF output child projection for schema '" +
                                       std::string{parent_schema.name()} +
                                       "' requires a bound source; callers resolve an unbound forwarding "
                                       "source first (fixed_child_source)");
            }

            TSOutputView child;
            if (has_input_children(structural_parent.data_view()))
            {
                auto projection = input_child_projection(structural_parent.data_view(), index);
                auto child_data = projection.target_link.valid()
                                      ? std::move(projection.target_link)
                                      : std::move(projection.visible);
                child = TSOutputView{structural_parent.output(), child_data, parent.evaluation_time()};
            }
            else
            {
                child = structural_parent.indexed_child_at(index);
            }
            if (!child.bound())
            {
                const auto child_type = child.data_view().storage_type();
                throw std::logic_error(
                    "TSOutput from-REF output child projection failed for schema '" +
                    std::string{parent_schema.name()} + "' at child " + std::to_string(index) +
                    " from storage '" +
                    (parent.data_view().storage_type().record() != nullptr
                         ? std::string{parent.data_view().storage_type().record()->implementation_name()}
                         : std::string{"<unbound>"}) +
                    "' (input children: " +
                    (has_input_children(parent.data_view()) ? std::string{"yes"} : std::string{"no"}) +
                    ", child type: '" +
                    (child_type.record() != nullptr
                         ? std::string{child_type.record()->implementation_name()}
                         : std::string{"<unbound>"}) +
                    "', child memory: " +
                    (child.data_view().data() != nullptr ? std::string{"present"} : std::string{"null"}) +
                    ")");
            }
            return child;
        }

        /**
         * The source child at ``index`` of a fixed container, or an unbound
         * view when the container is unavailable (see
         * fixed_structural_source). Interior from-REF traversals pass the
         * unbound view down, and each plan node below a fixed one reads it
         * as "no source": apply unbinds, identity compares with the unbound
         * tree. Keyed (TSD) nodes occur only at the plan root
         * (is_from_ref_interior_shape), so they never receive it.
         */
        [[nodiscard]] TSOutputView fixed_child_source(const TSOutputView &parent,
                                                      const TSValueTypeMetaData &parent_schema,
                                                      std::size_t index)
        {
            const auto structural = fixed_structural_source(parent);
            return structural.bound() ? output_child_view(structural, parent_schema, index) : TSOutputView{};
        }

        struct FromRefEndpointPlan;

        void unbind_from_ref_data(const FromRefEndpointPlan &plan,
                                  const TSDataView &target,
                                  DateTime modified_time,
                                  bool teardown = false);

        void apply_output_to_from_ref_data(const FromRefEndpointPlan &plan,
                                           const TSDataView &target,
                                           const TSOutputView &output,
                                           DateTime modified_time);

        void apply_reference_to_from_ref_data(const FromRefEndpointPlan &plan,
                                              const TSDataView &target,
                                              const TimeSeriesReference &reference,
                                              DateTime modified_time);

        using FromRefUnbindFn = void (*)(const FromRefEndpointPlan &, const TSDataView &, DateTime, bool);
        using FromRefOutputApplyFn = void (*)(const FromRefEndpointPlan &, const TSDataView &,
                                              const TSOutputView &, DateTime);
        using FromRefPeeredReferenceApplyFn = void (*)(const FromRefEndpointPlan &, const TSDataView &,
                                                       const TSOutputView &, DateTime);
        using FromRefNonPeeredReferenceApplyFn = void (*)(const FromRefEndpointPlan &, const TSDataView &,
                                                          const TimeSeriesReference &, DateTime);
        using FromRefTreeUnboundFn = bool (*)(const FromRefEndpointPlan &, const TSDataView &);
        using FromRefReferenceIdentityFn = bool (*)(const FromRefEndpointPlan &, const TSDataView &,
                                                    const TimeSeriesReference &);

        struct FromRefRoleOps
        {
            FromRefUnbindFn                  unbind{nullptr};
            FromRefOutputApplyFn             apply_output{nullptr};
            FromRefPeeredReferenceApplyFn    apply_peered_reference{nullptr};
            FromRefNonPeeredReferenceApplyFn apply_non_peered_reference{nullptr};
            FromRefTreeUnboundFn             tree_unbound{nullptr};
            FromRefReferenceIdentityFn       reference_identity_matches{nullptr};
        };

        struct FromRefEndpointPlan
        {
            // Immutable endpoint topology compiled when the alternative is
            // created. Refresh and teardown recurse through these callbacks;
            // they never rediscover endpoint roles from live storage.
            TSEndpointSchema                 schema{};
            const FromRefRoleOps            *ops{nullptr};
            std::size_t                      source_index{0};
            std::vector<FromRefEndpointPlan> children{};
        };

        template <typename Element>
        [[nodiscard]] DynamicStorageMetrics vector_dynamic_storage_metrics(
            const std::vector<Element> &values) noexcept
        {
            return {
                .live_bytes = values.size() * sizeof(Element),
                .reserved_bytes = values.capacity() * sizeof(Element),
            };
        }

        [[nodiscard]] DynamicStorageMetrics endpoint_schema_dynamic_storage_metrics(
            const TSEndpointSchema &schema) noexcept
        {
            const auto &children = schema.children();
            auto        result = vector_dynamic_storage_metrics(children);
            for (const auto &child : children)
            {
                result += endpoint_schema_dynamic_storage_metrics(child);
            }
            return result;
        }

        [[nodiscard]] DynamicStorageMetrics from_ref_endpoint_plan_dynamic_storage_metrics(
            const FromRefEndpointPlan &plan) noexcept
        {
            auto result = endpoint_schema_dynamic_storage_metrics(plan.schema);
            result += vector_dynamic_storage_metrics(plan.children);
            for (const auto &child : plan.children)
            {
                result += from_ref_endpoint_plan_dynamic_storage_metrics(child);
            }
            return result;
        }

        void unbind_from_ref_peered(const FromRefEndpointPlan &,
                                    const TSDataView &target,
                                    DateTime modified_time,
                                    bool teardown)
        {
            unbind_target_link_at(target, modified_time, teardown);
        }

        void unbind_from_ref_non_peered(const FromRefEndpointPlan &plan,
                                        const TSDataView &target,
                                        DateTime modified_time,
                                        bool teardown)
        {
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                auto child = endpoint_child_view(target, index);
                unbind_from_ref_data(plan.children[index], child, modified_time, teardown);
            }
        }

        void apply_output_to_from_ref_peered(const FromRefEndpointPlan &,
                                             const TSDataView &target,
                                             const TSOutputView &output,
                                             DateTime modified_time)
        {
            bind_target_link_at(target, output, modified_time);
        }

        void apply_output_to_from_ref_non_peered(const FromRefEndpointPlan &plan,
                                                 const TSDataView &target,
                                                 const TSOutputView &output,
                                                 DateTime modified_time)
        {
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                const auto &child_plan = plan.children[index];
                auto child = endpoint_child_view(target, index);
                auto child_output = output_child_view(
                    output, *output.schema(), child_plan.source_index);
                apply_output_to_from_ref_data(child_plan, child, child_output, modified_time);
            }
        }

        void apply_peered_reference_to_peered_from_ref_data(const FromRefEndpointPlan &plan,
                                                            const TSDataView &target,
                                                            const TSOutputView &output,
                                                            DateTime modified_time)
        {
            plan.ops->apply_output(plan, target, output, modified_time);
        }

        void apply_peered_reference_to_non_peered_from_ref_data(const FromRefEndpointPlan &plan,
                                                                const TSDataView &target,
                                                                const TSOutputView &output,
                                                                DateTime modified_time)
        {
            if (output.forwarding() && !output.forwarding_bound())
            {
                plan.ops->unbind(plan, target, modified_time, false);
                return;
            }
            plan.ops->apply_output(plan, target, output, modified_time);
        }

        void apply_non_peered_reference_to_peered_from_ref_data(const FromRefEndpointPlan &plan,
                                                               const TSDataView &target,
                                                               const TimeSeriesReference &reference,
                                                               DateTime modified_time)
        {
            if (reference.items().empty() && is_empty_fixed_structure_schema(plan.schema.schema()))
            {
                plan.ops->unbind(plan, target, modified_time, false);
                return;
            }
            throw std::invalid_argument("TSOutput from-REF cannot apply a non-peered reference to a peered leaf");
        }

        void unbind_from_ref_owned(const FromRefEndpointPlan &, const TSDataView &, DateTime, bool)
        {
            throw std::invalid_argument("TSOutput from-REF cannot target an owned endpoint leaf");
        }

        void apply_output_to_from_ref_owned(const FromRefEndpointPlan &,
                                            const TSDataView &,
                                            const TSOutputView &,
                                            DateTime)
        {
            throw std::invalid_argument("TSOutput from-REF cannot target an owned endpoint leaf");
        }

        void apply_peered_reference_to_owned_from_ref_data(const FromRefEndpointPlan &,
                                                           const TSDataView &,
                                                           const TSOutputView &,
                                                           DateTime)
        {
            throw std::invalid_argument("TSOutput from-REF cannot target an owned endpoint leaf");
        }

        void apply_non_peered_reference_to_owned_from_ref_data(const FromRefEndpointPlan &,
                                                              const TSDataView &,
                                                              const TimeSeriesReference &,
                                                              DateTime)
        {
            throw std::invalid_argument("TSOutput from-REF cannot target an owned endpoint leaf");
        }

        void apply_non_peered_reference_to_non_peered_from_ref_data(
            const FromRefEndpointPlan &plan,
            const TSDataView &target,
            const TimeSeriesReference &reference,
            DateTime modified_time)
        {
            if (reference.items().size() != plan.children.size())
            {
                throw std::invalid_argument("TSOutput from-REF non-peered reference has the wrong child count");
            }

            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                const auto &child_plan = plan.children[index];
                auto child = endpoint_child_view(target, index);
                apply_reference_to_from_ref_data(
                    child_plan, child, reference[child_plan.source_index], modified_time);
            }
        }

        [[nodiscard]] bool from_ref_peered_tree_unbound(const FromRefEndpointPlan &,
                                                        const TSDataView &target)
        {
            const auto *link = target_link_storage(target);
            return link != nullptr && !link->bound();
        }

        [[nodiscard]] bool from_ref_non_peered_tree_unbound(const FromRefEndpointPlan &plan,
                                                            const TSDataView &target)
        {
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                if (!plan.children[index].ops->tree_unbound(
                        plan.children[index], endpoint_child_view(target, index)))
                {
                    return false;
                }
            }
            return !plan.children.empty();
        }

        [[nodiscard]] bool from_ref_owned_tree_unbound(const FromRefEndpointPlan &,
                                                       const TSDataView &)
        {
            return false;
        }

        [[nodiscard]] bool from_ref_peered_reference_identity_matches(
            const FromRefEndpointPlan &plan,
            const TSDataView &target,
            const TimeSeriesReference &desired)
        {
            if (desired.is_empty() ||
                (desired.is_non_peered() && desired.items().empty() &&
                 is_empty_fixed_structure_schema(plan.schema.schema())))
            {
                return plan.ops->tree_unbound(plan, target);
            }
            const auto *link = target_link_storage(target);
            return desired.is_peered() && link != nullptr && link->bound() &&
                   desired.target_output().same_as(link->target_output());
        }

        [[nodiscard]] bool from_ref_non_peered_reference_identity_matches(
            const FromRefEndpointPlan &plan,
            const TSDataView &target,
            const TimeSeriesReference &desired)
        {
            if (desired.is_empty()) { return plan.ops->tree_unbound(plan, target); }
            if (desired.is_peered() || desired.items().size() != plan.children.size()) { return false; }
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                const auto &child_plan = plan.children[index];
                if (!child_plan.ops->reference_identity_matches(
                        child_plan, endpoint_child_view(target, index),
                        desired[child_plan.source_index]))
                {
                    return false;
                }
            }
            return true;
        }

        [[nodiscard]] bool from_ref_owned_reference_identity_matches(
            const FromRefEndpointPlan &,
            const TSDataView &,
            const TimeSeriesReference &)
        {
            return false;
        }

        [[nodiscard]] const FromRefRoleOps &from_ref_role_ops_for(TSEndpointRole role) noexcept
        {
            static const std::array<FromRefRoleOps, 3> table{{
                {
                    &unbind_from_ref_peered,
                    &apply_output_to_from_ref_peered,
                    &apply_peered_reference_to_peered_from_ref_data,
                    &apply_non_peered_reference_to_peered_from_ref_data,
                    &from_ref_peered_tree_unbound,
                    &from_ref_peered_reference_identity_matches,
                },
                {
                    &unbind_from_ref_non_peered,
                    &apply_output_to_from_ref_non_peered,
                    &apply_peered_reference_to_non_peered_from_ref_data,
                    &apply_non_peered_reference_to_non_peered_from_ref_data,
                    &from_ref_non_peered_tree_unbound,
                    &from_ref_non_peered_reference_identity_matches,
                },
                {
                    &unbind_from_ref_owned,
                    &apply_output_to_from_ref_owned,
                    &apply_peered_reference_to_owned_from_ref_data,
                    &apply_non_peered_reference_to_owned_from_ref_data,
                    &from_ref_owned_tree_unbound,
                    &from_ref_owned_reference_identity_matches,
                },
            }};

            const auto index = endpoint_role_index(role);
            return index < table.size() ? table[index] : table[0];
        }

        [[nodiscard]] FromRefEndpointPlan make_from_ref_endpoint_plan(TSEndpointSchema schema)
        {
            const auto *ops = &from_ref_role_ops_for(schema.role());
            std::vector<FromRefEndpointPlan> children;
            children.reserve(schema.child_count());
            for (std::size_t index = 0; index < schema.child_count(); ++index)
            {
                auto child = make_from_ref_endpoint_plan(schema.child(index));
                child.source_index = index;
                children.push_back(std::move(child));
            }
            return FromRefEndpointPlan{
                .schema = std::move(schema),
                .ops = ops,
                .children = std::move(children),
            };
        }

        [[nodiscard]] FromRefEndpointPlan make_from_ref_endpoint_plan(const TSValueTypeMetaData *schema)
        {
            return make_from_ref_endpoint_plan(from_ref_endpoint_schema_for(schema));
        }

        void map_from_ref_endpoint_sources(FromRefEndpointPlan &plan,
                                           const TSValueTypeMetaData &requested,
                                           const TSValueTypeMetaData &source)
        {
            if (requested.kind == TSTypeKind::TSB && source.kind == TSTypeKind::TSB)
            {
                for (std::size_t index = 0; index < plan.children.size(); ++index)
                {
                    auto &child = plan.children[index];
                    const auto source_index = field_index_by_name(
                        &source, requested.fields()[index]);
                    if (!source_index.has_value())
                    {
                        throw std::logic_error("TSOutput from-REF bundle plan lost a matched source field");
                    }
                    child.source_index = *source_index;
                    map_from_ref_endpoint_sources(
                        child, *requested.fields()[index].type,
                        *source.fields()[*source_index].type);
                }
                return;
            }
            if (requested.kind == TSTypeKind::TSL && source.kind == TSTypeKind::TSL)
            {
                for (std::size_t index = 0; index < plan.children.size(); ++index)
                {
                    plan.children[index].source_index = index;
                    map_from_ref_endpoint_sources(
                        plan.children[index], *requested.element_ts(), *source.element_ts());
                }
            }
        }

        [[nodiscard]] FromRefEndpointPlan make_from_ref_endpoint_plan(
            const TSValueTypeMetaData *requested, const TSValueTypeMetaData *source)
        {
            auto plan = make_from_ref_endpoint_plan(requested);
            if (requested != nullptr && source != nullptr)
            {
                map_from_ref_endpoint_sources(plan, *requested, *source);
            }
            return plan;
        }

        void unbind_from_ref_data(const FromRefEndpointPlan &plan,
                                  const TSDataView &target,
                                  DateTime modified_time,
                                  bool teardown)
        {
            plan.ops->unbind(plan, target, modified_time, teardown);
        }

        void apply_output_to_from_ref_data(const FromRefEndpointPlan &plan,
                                           const TSDataView &target,
                                           const TSOutputView &output,
                                           DateTime modified_time)
        {
            plan.ops->apply_output(plan, target, output, modified_time);
        }

        void apply_reference_to_from_ref_data(const FromRefEndpointPlan &plan,
                                              const TSDataView &target,
                                              const TimeSeriesReference &reference,
                                              DateTime modified_time)
        {
            if (reference.is_empty())
            {
                plan.ops->unbind(plan, target, modified_time, false);
                return;
            }

            if (reference.is_peered())
            {
                const auto &output = TSOutputAlternativeStore::peered_reference_target(reference);
                auto output_view = output.view(modified_time);
                if (!ts_data_alive_at(output_view.data_view().borrowed_ref(), modified_time))
                {
                    plan.ops->unbind(plan, target, modified_time, false);
                    return;
                }
                plan.ops->apply_peered_reference(plan, target, output_view, modified_time);
                return;
            }

            plan.ops->apply_non_peered_reference(plan, target, reference, modified_time);
        }

        /** Whether ``handle`` names the TSData whose tracking record is ``tracking``.
            Only called for handles still registered with their source, which
            ``source_invalidated`` keeps alive by dropping each one as its
            record invalidates. */
        [[nodiscard]] bool handle_tracks(const TSOutputHandle &handle, const TSDataTracking *tracking) noexcept
        {
            if (tracking == nullptr || !handle.bound()) { return false; }
            return fallback_on_exception(false, [&] {
                const auto view = handle.data_view();
                return view.valid() && &view.tracking() == tracking;
            });
        }

        /** Tear down each expanded fixed-container subtree that ``reference``
            routes through the peer whose record is ``tracking`` (hgraph#2051).
            A peer reads expired or still names the record, depending on which
            observer heard the invalidation first. A peered endpoint binds to
            the peer itself, so the peer's follower expiry releases it. */
        void detach_expired_from_ref_peer(const FromRefEndpointPlan &plan,
                                          const TSDataView &target,
                                          const TimeSeriesReference &reference,
                                          const TSDataTracking *tracking)
        {
            if (plan.schema.role() != TSEndpointRole::NonPeered) { return; }
            if (reference.is_empty() ||
                (reference.is_peered() &&
                 handle_tracks(TSOutputAlternativeStore::peered_reference_target(reference), tracking)))
            {
                unbind_from_ref_data(plan, target, MIN_DT, true);
                return;
            }
            if (!reference.is_non_peered() || reference.items().size() != plan.children.size()) { return; }
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                const auto &child_plan = plan.children[index];
                detach_expired_from_ref_peer(child_plan, endpoint_child_view(target, index),
                                             reference[child_plan.source_index], tracking);
            }
        }

        /**
         * The live forwarding outputs ("peers") one reference names, each with
         * its own observer at its position in the reference. A peer's tick
         * re-applies that position only, from the current reference, so its
         * cost does not grow with the other peers (hgraph#2357). A peer that
         * did not move is still bound, and re-applying it does nothing. A peer
         * named at two positions is observed once for each.
         */
        class ReferencePeers
        {
          public:
            ReferencePeers() = default;
            ReferencePeers(const ReferencePeers &) = delete;
            ReferencePeers &operator=(const ReferencePeers &) = delete;
            ~ReferencePeers() noexcept { clear(false); }

            /** Observe the peers of the reference that ``ref_source`` holds now.
                A peer sharing ``ref_source``'s record is left to the caller,
                which already observes it (hgraph#2054). */
            void refresh(const FromRefEndpointPlan &plan, const TSDataView &target,
                         const TSOutputHandle &ref_source, DateTime time)
            {
                std::vector<std::unique_ptr<Peer>> next;
                if (ref_source.bound())
                {
                    const auto current = ref_source.view(time);
                    if (current.valid())
                    {
                        const auto value    = current.value();
                        const auto ref_data = ref_source.data_view();
                        std::vector<std::size_t> path;
                        collect(plan, value.checked_as<TimeSeriesReference>(), &ref_data.tracking(), path, next);
                    }
                }
                clear(true);
                if (next.empty()) { return; }
                plan_       = &plan;
                target_     = target.borrowed_ref();
                ref_source_ = ref_source;
                peers_      = std::move(next);
                auto rollback = make_scope_exit<true>([this]() noexcept { clear(false); });
                for (const auto &peer : peers_) { peer->observed.data_view().subscribe(peer.get()); }
                rollback.release();
            }

            void clear(bool strict) noexcept
            {
                for (const auto &peer : peers_)
                {
                    if (!peer->observed.bound()) { continue; }
                    static_cast<void>(fallback_on_exception(false, [&] {
                        auto view = peer->observed.data_view();
                        if (strict || (view.valid() && view.tracking().observers.contains(peer.get())))
                        {
                            view.unsubscribe(peer.get());
                        }
                        return true;
                    }));
                }
                peers_.clear();
                ref_source_.reset();
            }

            [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept
            {
                auto result = vector_dynamic_storage_metrics(peers_);
                for (const auto &peer : peers_)
                {
                    result += DynamicStorageMetrics{sizeof(Peer), sizeof(Peer)};
                    result += vector_dynamic_storage_metrics(peer->path);
                }
                return result;
            }

          private:
            struct Peer final : Notifiable
            {
                Peer(ReferencePeers &owner, std::vector<std::size_t> path, TSOutputHandle observed)
                    : owner{&owner}, path{std::move(path)}, observed{std::move(observed)}
                {
                }

                /** May destroy this peer (a rebind can rewrite the reference); touches nothing after. */
                void notify(DateTime modified_time) override { owner->reapply(*this, modified_time); }
                void source_invalidated(const TSDataTracking *tracking) noexcept override
                {
                    // The record is about to be destroyed and has already detached this observer.
                    observed.reset();
                    owner->detach(*this, tracking);
                }

                ReferencePeers          *owner;
                /// Plan child positions from the reference's root to this peer.
                std::vector<std::size_t> path;
                TSOutputHandle           observed;
            };

            struct Position
            {
                const FromRefEndpointPlan *plan{nullptr};
                TSDataView                 target{};
                const TimeSeriesReference *reference{nullptr};
            };

            void collect(const FromRefEndpointPlan &plan, const TimeSeriesReference &reference,
                         const TSDataTracking *ref_tracking, std::vector<std::size_t> &path,
                         std::vector<std::unique_ptr<Peer>> &next)
            {
                if (reference.is_peered())
                {
                    const auto &source = TSOutputAlternativeStore::peered_reference_target(reference);
                    if (!source.bound() || !source.view(MIN_DT).forwarding()) { return; }
                    const auto view = source.data_view();
                    if (!view.valid() || &view.tracking() == ref_tracking) { return; }
                    next.push_back(std::make_unique<Peer>(*this, path, source));
                    return;
                }
                if (!reference.is_non_peered() || reference.items().size() != plan.children.size()) { return; }
                for (std::size_t index = 0; index < plan.children.size(); ++index)
                {
                    const auto &child = plan.children[index];
                    path.push_back(index);
                    collect(child, reference[child.source_index], ref_tracking, path, next);
                    path.pop_back();
                }
            }

            /** What ``reference`` designates at ``path`` now; no plan when it no longer has that position. */
            [[nodiscard]] Position position_at(const std::vector<std::size_t> &path,
                                               const TimeSeriesReference      &reference) const
            {
                Position position{plan_, target_.borrowed_ref(), &reference};
                for (const std::size_t index : path)
                {
                    if (!position.reference->is_non_peered() ||
                        position.reference->items().size() != position.plan->children.size())
                    {
                        return {};
                    }
                    const auto &child  = position.plan->children[index];
                    position.target    = endpoint_child_view(position.target, index);
                    position.reference = &(*position.reference)[child.source_index];
                    position.plan      = &child;
                }
                return position;
            }

            void reapply(const Peer &peer, DateTime modified_time)
            {
                if (modified_time == MIN_DT || !ref_source_.bound()) { return; }
                const auto current = ref_source_.view(modified_time);
                if (!current.valid())
                {
                    const auto &plan   = *plan_;
                    const auto  target = target_.borrowed_ref();
                    clear(true);
                    unbind_from_ref_data(plan, target, modified_time);
                    return;
                }
                const auto value    = current.value();
                const auto position = position_at(peer.path, value.checked_as<TimeSeriesReference>());
                if (position.plan == nullptr) { return; }
                // Own the designation: a rebind callback can overwrite the reference (hgraph#2055).
                const TimeSeriesReference reference = *position.reference;
                apply_reference_to_from_ref_data(*position.plan, position.target, reference, modified_time);
            }

            void detach(const Peer &peer, const TSDataTracking *tracking) noexcept
            {
                if (!ref_source_.bound()) { return; }
                static_cast<void>(fallback_on_exception(false, [&] {
                    const auto current = ref_source_.view(MIN_DT);
                    // An expired reference detaches the whole endpoint through its own observer.
                    if (!current.valid()) { return true; }
                    const auto value    = current.value();
                    const auto position = position_at(peer.path, value.checked_as<TimeSeriesReference>());
                    if (position.plan != nullptr)
                    {
                        detach_expired_from_ref_peer(*position.plan, position.target, *position.reference, tracking);
                    }
                    return true;
                }));
            }

            const FromRefEndpointPlan         *plan_{nullptr};
            TSDataView                         target_{};
            TSOutputHandle                     ref_source_{};
            std::vector<std::unique_ptr<Peer>> peers_{};
        };

        // ----- interior from-REF (keyed / structural inverse conversion) -----

        struct FromRefBuildContext
        {
            const TSOutput *output{nullptr};
        };

        struct FromRefInteriorPlan;

        using FromRefInteriorApplyFn = void (*)(const FromRefInteriorPlan &, const TSDataView &,
                                                const TSOutputView &, DateTime);
        using FromRefInteriorIdentityFn = bool (*)(const FromRefInteriorPlan &, const TSDataView &,
                                                   const TSOutputView &);
        using FromRefInteriorReleaseFn = void (*)(const FromRefInteriorPlan &, const TSDataView &,
                                                  DateTime);

        struct FromRefInteriorOps
        {
            FromRefInteriorApplyFn    apply{nullptr};
            FromRefInteriorIdentityFn identity_matches{nullptr};
            FromRefInteriorReleaseFn  release{nullptr};
            bool                      proxy_backed{false};
        };

        struct FromRefInteriorPlan
        {
            // The source/requested route and its representation strategy are
            // fixed for the lifetime of one cached alternative. Child plans
            // also provide stable proxy callback contexts.
            const TSValueTypeMetaData          *requested_schema{nullptr};
            const TSValueTypeMetaData          *source_schema{nullptr};
            const FromRefBuildContext          *build_context{nullptr};
            const FromRefInteriorOps           *ops{nullptr};
            std::size_t                         source_index{0};
            // A REF's designation selects its own binding at publication.
            bool                                projects_keys{false};
            std::optional<FromRefEndpointPlan>  endpoint{};
            std::vector<FromRefInteriorPlan>    children{};
        };

        [[nodiscard]] DynamicStorageMetrics from_ref_interior_plan_dynamic_storage_metrics(
            const FromRefInteriorPlan &plan) noexcept
        {
            auto result = vector_dynamic_storage_metrics(plan.children);
            if (plan.endpoint.has_value())
            {
                result += from_ref_endpoint_plan_dynamic_storage_metrics(*plan.endpoint);
            }
            for (const auto &child : plan.children)
            {
                result += from_ref_interior_plan_dynamic_storage_metrics(child);
            }
            return result;
        }

        /**
         * TSData binding for an interior from-REF alternative. A requested
         * ``TSD`` whose source element still converts stores a ``TSDProxy``
         * over the source dictionary (recursively for nested dictionaries);
         * every other shape is a normal input endpoint tree - TargetLink
         * leaves at (and whole-subtree links below) the source's REF
         * positions.
         */
        [[nodiscard]] bool from_ref_interior_uses_peered_endpoint(const TSValueTypeMetaData &source,
                                                                  const TSValueTypeMetaData &requested,
                                                                  bool allow_dict) noexcept
        {
            if (!time_series_schema_equivalent(&source, &requested)) { return false; }
            if (time_series_key_layouts_match(&source, &requested)) { return true; }
            if (alternative_route_matches_key_adapter(&source, requested)) { return true; }
            return !allow_dict && requested.kind == TSTypeKind::TSD;
        }

        [[nodiscard]] TSRoleTypeRef from_ref_interior_type_for(const TSValueTypeMetaData &requested,
                                                               const TSValueTypeMetaData &source)
        {
            if (requested.kind == TSTypeKind::TSD && source.kind == TSTypeKind::TSD &&
                !from_ref_interior_uses_peered_endpoint(source, requested, true))
            {
                return TSRoleTypeRef{tsd_proxy_data_type_for(
                    requested,
                    from_ref_interior_type_for(*requested.element_ts(), *source.element_ts()),
                    realized_tsd_key_binding(requested)).as_role()};
            }
            return checked_endpoint_storage_type(from_ref_endpoint_schema_for(&requested));
        }

        void build_from_ref_proxy_value(TSDProxy &, std::size_t, const TSDataView &target,
                                        const TSDataView &source, DateTime modified_time, const void *context);
        bool from_ref_proxy_source_identity_matches(const TSDProxy &, std::size_t,
                                                    const TSDataView &, const TSDataView &,
                                                    const void *);
        extern const TSDProxyValueOps from_ref_proxy_value_ops;

        void apply_from_ref_interior(const FromRefInteriorPlan &plan,
                                     const TSDataView &target,
                                     const TSOutputView &source_view,
                                     DateTime modified_time)
        {
            plan.ops->apply(plan, target, source_view, modified_time);
        }

        void apply_from_ref_interior_unsupported(const FromRefInteriorPlan &, const TSDataView &,
                                                 const TSOutputView &, DateTime)
        {
            throw std::logic_error("TSOutput interior from-REF encountered an unsupported requested schema");
        }

        void apply_from_ref_interior_reference(const FromRefInteriorPlan &plan,
                                               const TSDataView &target,
                                               const TSOutputView &source_view,
                                               DateTime modified_time)
        {
            if (!source_view.bound() || !source_view.valid())
            {
                unbind_from_ref_data(*plan.endpoint, target, modified_time);
                return;
            }
            // Own a copy of the designation across rebind callbacks: a callback
            // can overwrite the source REF leaf and destroy a NON_PEERED payload.
            const auto source_value = source_view.value();
            const auto reference    = source_value.checked_as<TimeSeriesReference>();
            apply_reference_to_from_ref_data(*plan.endpoint, target, reference, modified_time);
        }

        void apply_from_ref_interior_equivalent(const FromRefInteriorPlan &plan,
                                                const TSDataView &target,
                                                const TSOutputView &source_view,
                                                DateTime modified_time)
        {
            if (!source_view.bound())
            {
                unbind_from_ref_data(*plan.endpoint, target, modified_time);
                return;
            }
            apply_output_to_from_ref_data(*plan.endpoint, target, source_view, modified_time);
        }

        void check_proxy_key_projection(const TSDataView &target, const TSOutputView &source)
        {
            // Match TSDProxy::bind's decision to adapt keys. A value-only
            // projection can still read slot-store children of a linked TSD.
            if (source.bound() &&
                target.as_dict().layout().key_binding != source.data_view().as_dict().layout().key_binding &&
                (source.forwarding() || slot_source_link(source.data_view()) != nullptr))
            {
                throw std::invalid_argument("Cannot project keys from forwarding output '" +
                                            std::string{source.schema()->name()} + "' to '" +
                                            std::string{target.schema()->name()} + "' (#2166)");
            }
        }

        void apply_from_ref_interior_dict(const FromRefInteriorPlan &plan,
                                          const TSDataView &target,
                                          const TSOutputView &source_view,
                                          DateTime modified_time)
        {
            check_proxy_key_projection(target, source_view);
            auto &nested = *static_cast<TSDProxy *>(const_cast<void *>(target.data()));
            if (nested.refresh_observed_source(source_view.data_view(), modified_time)) { return; }
            bind_tsd_proxy(target.borrowed_ref(), source_view.data_view().as_dict(), &from_ref_proxy_value_ops,
                           &plan, modified_time, TSDProxyChildRefresh::OnChildTick);
        }

        // Following a whole fixed link and sampling its children separately
        // would give keyed children a different transition from their parent.
        [[nodiscard]] TSOutputView fixed_projection_source(const FromRefInteriorPlan &plan,
                                                           const TSOutputView &source)
        {
            if (source.bound() && source.forwarding() && plan.projects_keys)
            {
                throw std::invalid_argument("Cannot project keys from forwarding output '" +
                                            std::string{plan.source_schema->name()} + "' to '" +
                                            std::string{plan.requested_schema->name()} + "' (#2166)");
            }
            return fixed_structural_source(source);
        }

        void apply_from_ref_interior_fixed(const FromRefInteriorPlan &plan,
                                           const TSDataView &target,
                                           const TSOutputView &source_view,
                                           DateTime modified_time)
        {
            // An unavailable source passes an unbound view to every child.
            const auto structural = fixed_projection_source(plan, source_view);
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                const auto &child_plan = plan.children[index];
                apply_from_ref_interior(child_plan, endpoint_child_view(target, index),
                                        fixed_child_source(structural, *plan.source_schema,
                                                           child_plan.source_index),
                                        modified_time);
            }
        }

        [[nodiscard]] bool from_ref_interior_unsupported_identity(const FromRefInteriorPlan &,
                                                                 const TSDataView &,
                                                                 const TSOutputView &)
        {
            return false;
        }

        [[nodiscard]] bool from_ref_interior_reference_identity(const FromRefInteriorPlan &plan,
                                                                const TSDataView &target,
                                                                const TSOutputView &source_view)
        {
            if (!source_view.bound() || !source_view.valid())
            {
                return plan.endpoint->ops->tree_unbound(*plan.endpoint, target);
            }
            const auto source_value = source_view.value();
            return plan.endpoint->ops->reference_identity_matches(
                *plan.endpoint, target, source_value.checked_as<TimeSeriesReference>());
        }

        [[nodiscard]] bool from_ref_interior_equivalent_identity(const FromRefInteriorPlan &plan,
                                                                 const TSDataView &target,
                                                                 const TSOutputView &source_view)
        {
            if (!source_view.bound()) { return plan.endpoint->ops->tree_unbound(*plan.endpoint, target); }
            const auto *link = target_link_storage(target);
            return link != nullptr && link->bound() &&
                   (link->target_output().same_as(source_view.handle()) ||
                    (plan.requested_schema != nullptr &&
                     link->bound_to(*plan.requested_schema, source_view)));
        }

        [[nodiscard]] bool from_ref_interior_dict_identity(const FromRefInteriorPlan &,
                                                           const TSDataView &target,
                                                           const TSOutputView &source_view)
        {
            const auto &source_data = source_view.data_view();
            const auto &nested = *static_cast<const TSDProxy *>(target.data());
            return nested.observes_source(source_data);
        }

        [[nodiscard]] bool from_ref_interior_fixed_identity(const FromRefInteriorPlan &plan,
                                                            const TSDataView &target,
                                                            const TSOutputView &source_view)
        {
            const auto structural = fixed_structural_source(source_view);
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                const auto &child_plan = plan.children[index];
                if (!child_plan.ops->identity_matches(
                        child_plan, endpoint_child_view(target, index),
                        fixed_child_source(structural, *plan.source_schema,
                                           child_plan.source_index)))
                {
                    return false;
                }
            }
            return true;
        }

        void release_from_ref_interior_unsupported(const FromRefInteriorPlan &,
                                                   const TSDataView &,
                                                   DateTime)
        {
        }

        void release_from_ref_interior_endpoint(const FromRefInteriorPlan &plan,
                                                const TSDataView &target,
                                                DateTime release_time)
        {
            unbind_from_ref_data(*plan.endpoint, target, release_time, true);
        }

        void release_from_ref_interior_dict(const FromRefInteriorPlan &plan,
                                            const TSDataView &target,
                                            DateTime release_time)
        {
            auto &proxy = *static_cast<TSDProxy *>(const_cast<void *>(target.data()));
            proxy.suspend_source();
            for (std::size_t slot = 0; slot < proxy.child_capacity(); ++slot)
            {
                auto *memory = proxy.owned_child_memory(slot);
                if (memory == nullptr) { continue; }
                auto child = TSDataView{proxy.element_type(), memory};
                plan.children.front().ops->release(plan.children.front(), child, release_time);
            }
        }

        void release_from_ref_interior_fixed(const FromRefInteriorPlan &plan,
                                             const TSDataView &target,
                                             DateTime release_time)
        {
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                const auto &child_plan = plan.children[index];
                child_plan.ops->release(child_plan, endpoint_child_view(target, index), release_time);
            }
        }

        [[nodiscard]] const FromRefInteriorOps &from_ref_interior_reference_ops() noexcept
        {
            static const FromRefInteriorOps ops{
                &apply_from_ref_interior_reference,
                &from_ref_interior_reference_identity,
                &release_from_ref_interior_endpoint,
                false,
            };
            return ops;
        }

        [[nodiscard]] const FromRefInteriorOps &from_ref_interior_equivalent_ops() noexcept
        {
            static const FromRefInteriorOps ops{
                &apply_from_ref_interior_equivalent,
                &from_ref_interior_equivalent_identity,
                &release_from_ref_interior_endpoint,
                false,
            };
            return ops;
        }

        [[nodiscard]] const FromRefInteriorOps &from_ref_interior_dict_ops() noexcept
        {
            static const FromRefInteriorOps ops{
                &apply_from_ref_interior_dict,
                &from_ref_interior_dict_identity,
                &release_from_ref_interior_dict,
                true,
            };
            return ops;
        }

        [[nodiscard]] const FromRefInteriorOps &from_ref_interior_fixed_ops() noexcept
        {
            static const FromRefInteriorOps ops{
                &apply_from_ref_interior_fixed,
                &from_ref_interior_fixed_identity,
                &release_from_ref_interior_fixed,
                false,
            };
            return ops;
        }

        [[nodiscard]] const FromRefInteriorOps &from_ref_interior_unsupported_ops() noexcept
        {
            static const FromRefInteriorOps ops{
                &apply_from_ref_interior_unsupported,
                &from_ref_interior_unsupported_identity,
                &release_from_ref_interior_unsupported,
                false,
            };
            return ops;
        }

        [[nodiscard]] FromRefInteriorPlan make_from_ref_interior_plan(
            const TSValueTypeMetaData &requested,
            const TSValueTypeMetaData &source,
            const FromRefBuildContext &build_context,
            bool allow_dict = true)
        {
            FromRefInteriorPlan plan{
                .requested_schema = &requested,
                .source_schema = &source,
                .build_context = &build_context,
                .ops = &from_ref_interior_unsupported_ops(),
            };
            if (source.kind == TSTypeKind::REF)
            {
                plan.ops = &from_ref_interior_reference_ops();
                plan.endpoint = make_from_ref_endpoint_plan(
                    &requested, source.referenced_ts());
                return plan;
            }
            if (from_ref_interior_uses_peered_endpoint(source, requested, allow_dict) ||
                (is_empty_fixed_structure_schema(&requested) &&
                 is_empty_fixed_structure_schema(&source) &&
                 requested.kind == source.kind))
            {
                plan.ops = &from_ref_interior_equivalent_ops();
                plan.projects_keys = !time_series_key_layouts_match(&source, &requested);
                plan.endpoint = make_from_ref_endpoint_plan(TSEndpointSchema::peered(&requested));
                return plan;
            }
            if (allow_dict && requested.kind == TSTypeKind::TSD && source.kind == TSTypeKind::TSD)
            {
                plan.ops = &from_ref_interior_dict_ops();
                plan.children.push_back(make_from_ref_interior_plan(
                    *requested.element_ts(), *source.element_ts(), build_context, true));
                return plan;
            }
            if (requested.kind == TSTypeKind::TSB && source.kind == TSTypeKind::TSB)
            {
                plan.ops = &from_ref_interior_fixed_ops();
                plan.children.reserve(requested.field_count());
                for (std::size_t index = 0; index < requested.field_count(); ++index)
                {
                    const auto source_index = field_index_by_name(
                        &source, requested.fields()[index]);
                    if (!source_index.has_value())
                    {
                        throw std::logic_error("TSOutput interior bundle plan lost a matched source field");
                    }
                    auto child = make_from_ref_interior_plan(
                        *requested.fields()[index].type,
                        *source.fields()[*source_index].type, build_context, false);
                    child.source_index = *source_index;
                    plan.projects_keys |= child.projects_keys;
                    plan.children.push_back(std::move(child));
                }
                return plan;
            }
            if (requested.kind == TSTypeKind::TSL && source.kind == TSTypeKind::TSL &&
                !requested.is_unbounded_tsl() && requested.fixed_size() != 0)
            {
                plan.ops = &from_ref_interior_fixed_ops();
                plan.children.reserve(requested.fixed_size());
                for (std::size_t index = 0; index < requested.fixed_size(); ++index)
                {
                    auto child = make_from_ref_interior_plan(
                        *requested.element_ts(), *source.element_ts(), build_context, false);
                    child.source_index = index;
                    plan.projects_keys |= child.projects_keys;
                    plan.children.push_back(std::move(child));
                }
            }
            return plan;
        }

        bool from_ref_proxy_source_identity_matches(const TSDProxy &,
                                                    std::size_t,
                                                    const TSDataView &target,
                                                    const TSDataView &source,
                                                    const void *context)
        {
            const auto *plan = static_cast<const FromRefInteriorPlan *>(context);
            return plan != nullptr && plan->build_context != nullptr &&
                   plan->build_context->output != nullptr && !plan->children.empty() && source.valid() &&
                   plan->children.front().ops->identity_matches(
                       plan->children.front(), target,
                       TSOutputView{plan->build_context->output, source.borrowed_ref(),
                                    source.tracking().last_modified_time});
        }

        /** Whether every position of ``target`` is a link that shows nothing yet. */
        [[nodiscard]] bool fresh_link_projection(const FromRefInteriorPlan &plan, const TSDataView &target)
        {
            if (plan.endpoint.has_value()) { return plan.endpoint->ops->tree_unbound(*plan.endpoint, target); }
            if (plan.children.empty() || plan.requested_schema->kind == TSTypeKind::TSD) { return false; }
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                if (!fresh_link_projection(plan.children[index], endpoint_child_view(target, index))) { return false; }
            }
            return true;
        }

        /**
         * A proxied link that moves drops the children of its old source. Point
         * the new child at what the old source showed under the key, so that
         * its own bind to the new source reports a set's or dictionary's change
         * against it (TS-15, hgraph_spec#195).
         */
        void show_child_before_move(const TSDProxy &proxy, std::size_t slot, const FromRefInteriorPlan &plan,
                                    const TSDataView &target, const TSDataView &source, const TSOutput *output,
                                    DateTime modified_time)
        {
            const auto *link = target_link_storage(proxy.source_view());
            if (link == nullptr || !link->structural_transition_active() ||
                link->structural_transition_time() != modified_time || !contains_keyed(plan.requested_schema) ||
                !fresh_link_projection(plan, target))
            {
                return;
            }
            const auto before = keyed_child_move(link_move(*link, modified_time),
                                                 proxy.source_dict().key_at_slot(slot), source.borrowed_ref()).prior;
            if (!before.valid() || !before.has_current_value()) { return; }
            // Earlier than this cycle, so the bind that follows is the move.
            const auto shown = std::min(before.last_modified_time(), modified_time - MIN_TD);
            if (shown <= MIN_DT) { return; }
            apply_from_ref_interior(plan, target.borrowed_ref(), TSOutputView{output, before.borrowed_ref(), shown},
                                    shown);
        }

        void build_from_ref_proxy_value(TSDProxy &proxy, std::size_t slot, const TSDataView &target,
                                        const TSDataView &source, DateTime modified_time, const void *context)
        {
            const auto *plan = static_cast<const FromRefInteriorPlan *>(context);
            if (plan == nullptr || plan->build_context == nullptr || plan->build_context->output == nullptr)
            {
                throw std::logic_error("TSOutput from-REF proxy value builder requires an output context");
            }
            if (!source.valid()) { throw std::logic_error("TSOutput from-REF proxy source child is not live"); }

            show_child_before_move(proxy, slot, plan->children.front(), target, source, plan->build_context->output,
                                   modified_time);
            apply_from_ref_interior(
                plan->children.front(), target.borrowed_ref(),
                TSOutputView{plan->build_context->output, source.borrowed_ref(), modified_time},
                modified_time);
        }

        const TSDProxyValueOps from_ref_proxy_value_ops{
            &build_from_ref_proxy_value,
            &from_ref_proxy_source_identity_matches,
        };

        [[nodiscard]] TSRoleTypeRef to_ref_ts_data_type_for(const TSValueTypeMetaData &schema);
        struct ToRefPlan;
        using ToRefPopulateFn = void (*)(const ToRefPlan &, const TSDataView &,
                                         const TSOutputView &, DateTime);

        struct ToRefOps
        {
            ToRefPopulateFn populate{nullptr};
        };

        struct ToRefPlan
        {
            // Fixed traversal selected from the requested schema before any
            // refresh. TSD proxies retain the relevant child-plan address as
            // their callback context.
            const TSValueTypeMetaData *target_schema{nullptr};
            const ToRefBuildContext   *build_context{nullptr};
            const ToRefOps            *ops{nullptr};
            std::vector<ToRefPlan>      children{};
        };

        [[nodiscard]] DynamicStorageMetrics to_ref_plan_dynamic_storage_metrics(
            const ToRefPlan &plan) noexcept
        {
            auto result = vector_dynamic_storage_metrics(plan.children);
            for (const auto &child : plan.children)
            {
                result += to_ref_plan_dynamic_storage_metrics(child);
            }
            return result;
        }

        void populate_to_ref_data(const ToRefPlan &plan,
                                  const TSDataView &target,
                                  const TSOutputView &source_view,
                                  DateTime modified_time)
        {
            plan.ops->populate(plan, target, source_view, modified_time);
        }

        void build_to_ref_proxy_value(TSDProxy      &,
                                      std::size_t,
                                      const TSDataView &target,
                                      const TSDataView &source,
                                      DateTime  modified_time,
                                      const void    *context)
        {
            const auto *plan = static_cast<const ToRefPlan *>(context);
            if (plan == nullptr || plan->build_context == nullptr || plan->build_context->output == nullptr)
            {
                throw std::logic_error("TSOutput to-REF proxy value builder requires an output context");
            }
            if (!source.valid()) { throw std::logic_error("TSOutput to-REF proxy source child is not live"); }
            if (target.schema() == nullptr)
            {
                throw std::logic_error("TSOutput to-REF proxy target child is not typed");
            }
            if (target.has_current_value()) { return; }

            populate_to_ref_data(
                plan->children.front(), target.borrowed_ref(),
                TSOutputView{plan->build_context->output, source.borrowed_ref(), modified_time},
                modified_time);
        }

        const TSDProxyValueOps to_ref_proxy_value_ops{
            &build_to_ref_proxy_value,
            nullptr,
        };

        [[nodiscard]] TSRoleTypeRef to_ref_regular_type_for(const TSValueTypeMetaData &schema)
        {
            return TSDataPlanFactory::instance().data_type_for(&schema).as_role();
        }

        [[nodiscard]] TSRoleTypeRef to_ref_dict_type_for(const TSValueTypeMetaData &schema)
        {
            return TSRoleTypeRef{tsd_proxy_data_type_for(
                schema, to_ref_ts_data_type_for(*schema.element_ts()),
                realized_tsd_key_binding(schema)).as_role()};
        }

        using ToRefTypeForFn = TSRoleTypeRef (*)(const TSValueTypeMetaData &);

        [[nodiscard]] ToRefTypeForFn to_ref_type_for_kind(TSTypeKind kind) noexcept
        {
            static constexpr std::size_t kind_count = ts_kind_index(TSTypeKind::SIGNAL) + 1U;
            static const std::array<ToRefTypeForFn, kind_count> table{
                &to_ref_regular_type_for,
                &to_ref_regular_type_for,
                &to_ref_dict_type_for,
                &to_ref_regular_type_for,
                &to_ref_regular_type_for,
                &to_ref_regular_type_for,
                &to_ref_regular_type_for,
                &to_ref_regular_type_for,
            };

            const auto index = ts_kind_index(kind);
            return index < table.size() ? table[index] : &to_ref_regular_type_for;
        }

        [[nodiscard]] TSRoleTypeRef to_ref_ts_data_type_for(const TSValueTypeMetaData &schema)
        {
            return to_ref_type_for_kind(schema.kind)(schema);
        }

        [[nodiscard]] TSData make_to_ref_data(const TSValueTypeMetaData &schema)
        {
            return TSData{alternative_type_for(
                to_ref_ts_data_type_for(schema), TypeRole::Data,
                "ts.alternative.to-ref.data")};
        }

        [[nodiscard]] TSOutputTypeRef checked_to_ref_output_type(const TSData                  &data,
                                                                 const TSValueTypeMetaData &schema)
        {
            const auto data_type = TSDataTypeRef::checked(data.type_ref());
            TSOutputTypeRef output_type;
            if (data_type.plan() == &MemoryUtils::plan_for<TSDProxy>())
            {
                auto view = data.view();
                output_type = tsd_proxy_output_type_for(
                    schema, view.as_dict().layout().element_type,
                    view.as_dict().layout().key_binding);
            }
            else
            {
                output_type = TSDataPlanFactory::instance().output_type_for(&schema);
            }
            output_type = TSOutputTypeRef::checked(alternative_type_for(
                output_type.as_role(), TypeRole::Output,
                "ts.alternative.to-ref.output"));
            if (data_type.plan() != output_type.plan())
            {
                throw std::logic_error("TSOutput to-REF Data owner and Output facade require the same storage plan");
            }

            const auto *data_ops = data_type.ops();
            const auto *output_ops = output_type.ops();
            const auto *data_layout = data_ops != nullptr && data_ops->layout_impl != nullptr
                                          ? data_ops->layout_impl(data_ops->context)
                                          : nullptr;
            const auto *output_layout = output_ops != nullptr && output_ops->layout_impl != nullptr
                                            ? output_ops->layout_impl(output_ops->context)
                                            : nullptr;
            const bool compatible = data_ops != nullptr && output_ops != nullptr &&
                                    data_ops->kind == output_ops->kind && data_layout != nullptr &&
                                    output_layout != nullptr &&
                                    data_layout->value_offset == output_layout->value_offset &&
                                    data_layout->tracking_offset == output_layout->tracking_offset &&
                                    data_layout->value_binding.schema() == output_layout->value_binding.schema() &&
                                    data_layout->delta_binding.schema() == output_layout->delta_binding.schema();
            if (!compatible)
            {
                throw std::logic_error("TSOutput to-REF Data owner and Output facade require layout-compatible ops");
            }
            return output_type;
        }

        void populate_to_ref_unsupported(const ToRefPlan &, const TSDataView &,
                                         const TSOutputView &, DateTime)
        {
            throw std::logic_error("TSOutput to-REF alternative encountered unsupported requested schema");
        }

        void populate_to_ref_dict(const ToRefPlan &plan,
                                  const TSDataView &target,
                                  const TSOutputView &source_view,
                                  DateTime modified_time)
        {
            check_proxy_key_projection(target, source_view);
            bind_tsd_proxy(target.borrowed_ref(),
                           source_view.data_view().as_dict(),
                           &to_ref_proxy_value_ops,
                           &plan,
                           modified_time);
        }

        void populate_to_ref_ref(const ToRefPlan &plan,
                                 const TSDataView &target,
                                 const TSOutputView &source_view,
                                 DateTime modified_time)
        {
            auto reference = TSOutputAlternativeStore::peered_reference_as(plan.target_schema->referenced_ts(),
                                                                            source_view.handle());
            // SAME-REFERENCE dedup (the getitem_ lesson): boundary rebinds
            // re-populate every refresh; an unchanged reference must not
            // record modified, or every rebind wakes downstream consumers.
            if (target.has_current_value() &&
                target.value().checked_as<TimeSeriesReference>().repeats(reference))
            {
                return;
            }
            auto mutation = target.begin_mutation(modified_time);
            // move_value_from returns FIRST-FOR-TIME, not success: a same-cycle
            // re-populate writes the value and returns false - benign.
            static_cast<void>(mutation.move_value_from(Value{std::move(reference)}));
        }

        void populate_to_ref_bundle(const ToRefPlan &plan,
                                    const TSDataView &target,
                                    const TSOutputView &source_view,
                                    DateTime modified_time)
        {
            auto target_bundle = target.as_bundle();
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                auto target_child = target_bundle.at(index);
                auto source_child = source_view.indexed_child_at(index);
                populate_to_ref_data(plan.children[index], target_child, source_child, modified_time);
            }
        }

        void populate_to_ref_list(const ToRefPlan &plan,
                                  const TSDataView &target,
                                  const TSOutputView &source_view,
                                  DateTime modified_time)
        {
            auto target_list = target.as_list();
            for (std::size_t index = 0; index < plan.children.size(); ++index)
            {
                auto target_child = target_list.at(index);
                auto source_child = source_view.indexed_child_at(index);
                populate_to_ref_data(plan.children[index], target_child, source_child, modified_time);
            }
        }

        [[nodiscard]] const ToRefOps &to_ref_ops_for(TSTypeKind kind) noexcept
        {
            static constexpr std::size_t kind_count = ts_kind_index(TSTypeKind::SIGNAL) + 1U;
            static const std::array<ToRefOps, kind_count> table{
                ToRefOps{&populate_to_ref_unsupported},
                ToRefOps{&populate_to_ref_unsupported},
                ToRefOps{&populate_to_ref_dict},
                ToRefOps{&populate_to_ref_list},
                ToRefOps{&populate_to_ref_unsupported},
                ToRefOps{&populate_to_ref_bundle},
                ToRefOps{&populate_to_ref_ref},
                ToRefOps{&populate_to_ref_unsupported},
            };

            const auto index = ts_kind_index(kind);
            return index < table.size() ? table[index] : table.front();
        }

        [[nodiscard]] ToRefPlan make_to_ref_plan(const TSValueTypeMetaData &target_schema,
                                                 const ToRefBuildContext &build_context)
        {
            ToRefPlan plan{
                .target_schema = &target_schema,
                .build_context = &build_context,
                .ops = &to_ref_ops_for(target_schema.kind),
            };
            if (target_schema.kind == TSTypeKind::TSD)
            {
                plan.children.push_back(make_to_ref_plan(*target_schema.element_ts(), build_context));
            }
            else if (target_schema.kind == TSTypeKind::TSB)
            {
                plan.children.reserve(target_schema.field_count());
                for (std::size_t index = 0; index < target_schema.field_count(); ++index)
                {
                    plan.children.push_back(make_to_ref_plan(
                        *target_schema.fields()[index].type, build_context));
                }
            }
            else if (target_schema.kind == TSTypeKind::TSL)
            {
                plan.children.reserve(target_schema.fixed_size());
                for (std::size_t index = 0; index < target_schema.fixed_size(); ++index)
                {
                    plan.children.push_back(make_to_ref_plan(*target_schema.element_ts(), build_context));
                }
            }
            return plan;
        }
    }  // namespace

    namespace
    {
        [[nodiscard]] TSDataView checkpoint_child(const TSDataView &parent, std::size_t index)
        {
            return has_input_children(parent) ? endpoint_child_view(parent, index)
                                               : parent.indexed_child_at(index);
        }

        [[nodiscard]] TSCheckpointImage capture_adapter_clocks(const TSDataView &data)
        {
            TSCheckpointImage image;
            image.schema = data.schema();
            if (const auto *link = target_link_storage(data))
            {
                const auto producer = link->producer_view();
                const bool invalid = !data.has_current_value() &&
                                     (!producer.valid() || producer.last_modified_time() == MIN_DT);
                image.last_modified_time = invalid ? MIN_DT : data.last_modified_time();
                image.payload = Value{link->bound()};
                image.sampled_binding = link->bound() && link->state()->sampled_binding;
                image.key_set_last_modified_time = invalid ? MIN_DT : link->checkpoint_key_set_time();
                return image;
            }
            image.last_modified_time = data.tracking().last_modified_time;
            if (data.schema()->kind == TSTypeKind::REF) { return image; }
            if (data.schema()->kind != TSTypeKind::TSB &&
                (data.schema()->kind != TSTypeKind::TSL || data.schema()->is_unbounded_tsl()))
            {
                throw std::invalid_argument("component checkpoint: keyed interior REF adapter is unsupported");
            }
            for (std::size_t i = 0; i < data.indexed_child_count(); ++i)
            {
                image.children.push_back(capture_adapter_clocks(checkpoint_child(data, i)));
            }
            return image;
        }

        void validate_adapter_clocks(const TSDataView &data, const TSCheckpointImage &image)
        {
            if (image.version != TSCheckpointImage::current_version ||
                data.schema() != image.schema ||
                !image.keys.empty() || !image.slots.empty() || !image.free_slots.empty() ||
                !image.published.empty() || !image.window_times.empty() || image.slot_capacity != 0 ||
                image.reference.has_value())
            {
                throw std::invalid_argument("checkpoint adapter clock image is inconsistent");
            }
            if (target_link_storage(data) != nullptr)
            {
                if (!image.payload.has_value() || !image.children.empty() ||
                    image.key_set_last_modified_time > image.last_modified_time ||
                    ((data.schema()->kind != TSTypeKind::TSD && data.schema()->kind != TSTypeKind::TSS) &&
                     image.key_set_last_modified_time != MIN_DT))
                {
                    throw std::invalid_argument("checkpoint adapter link clocks are inconsistent");
                }
                const bool saved_bound = image.payload.view().checked_as<Bool>();
                if (image.sampled_binding && !saved_bound)
                {
                    throw std::invalid_argument("checkpoint adapter link clocks are inconsistent");
                }
                return;
            }
            if (image.payload.has_value() || image.sampled_binding || image.key_set_last_modified_time != MIN_DT)
            {
                throw std::invalid_argument("checkpoint adapter owned clock image is inconsistent");
            }
            const auto count = data.schema()->kind == TSTypeKind::REF ? std::size_t{0}
                : data.indexed_child_count();
            if (image.children.size() != count ||
                (data.schema()->kind != TSTypeKind::REF && data.schema()->kind != TSTypeKind::TSB &&
                 (data.schema()->kind != TSTypeKind::TSL || data.schema()->is_unbounded_tsl())))
            {
                throw std::invalid_argument("checkpoint adapter clock shape is unsupported or inconsistent");
            }
            for (std::size_t i = 0; i < count; ++i)
            {
                validate_adapter_clocks(checkpoint_child(data, i), image.children[i]);
            }
        }

        void restore_adapter_clock(const TSDataView &data, DateTime time)
        {
            const auto &ops = data.storage_type().ops_ref();
            ops.mutable_tracking_impl(ops.context, data.mutable_data())->last_modified_time = time;
        }

        void restore_adapter_link(const TSDataView &data, const TSOutputView &source,
                                  const TSCheckpointImage &image)
        {
            if (image.payload.view().checked_as<Bool>() != source.bound())
            {
                throw std::invalid_argument("checkpoint adapter source differs from captured binding");
            }
            auto *link = mutable_target_link_storage(data);
            if (link == nullptr) { throw std::logic_error("checkpoint adapter leaf is not a target link"); }
            link->unbind();
            link->tracking.last_modified_time = MIN_DT;
            link->restore_binding(*data.schema(), source, image.last_modified_time,
                                  image.key_set_last_modified_time, image.sampled_binding);
        }

        void restore_from_ref_output(const FromRefEndpointPlan &plan, const TSDataView &target,
                                     const TSOutputView &source, const TSCheckpointImage &image)
        {
            if (plan.schema.role() == TSEndpointRole::Peered)
            {
                restore_adapter_link(target, source, image);
                return;
            }
            for (std::size_t i = 0; i < plan.children.size(); ++i)
            {
                auto child_source = source.bound()
                    ? output_child_view(source, *plan.schema.schema(), plan.children[i].source_index)
                    : TSOutputView{};
                restore_from_ref_output(plan.children[i], endpoint_child_view(target, i), child_source,
                                        image.children[i]);
            }
            restore_adapter_clock(target, image.last_modified_time);
        }

        void restore_from_ref_reference(const FromRefEndpointPlan &plan, const TSDataView &target,
                                        const TimeSeriesReference &reference,
                                        const TSCheckpointImage &image, DateTime time)
        {
            if (reference.is_empty()) { restore_from_ref_output(plan, target, {}, image); return; }
            if (reference.is_peered())
            {
                auto source = TSOutputAlternativeStore::peered_reference_target(reference).view(time);
                if (plan.schema.role() != TSEndpointRole::Peered && source.forwarding() &&
                    !source.forwarding_bound()) { source = {}; }
                restore_from_ref_output(plan, target, source, image);
                return;
            }
            if (reference.is_non_peered() && reference.items().empty() &&
                plan.schema.role() == TSEndpointRole::Peered &&
                is_empty_fixed_structure_schema(plan.schema.schema()))
            {
                restore_from_ref_output(plan, target, {}, image);
                return;
            }
            if (plan.schema.role() == TSEndpointRole::Peered || reference.items().size() != plan.children.size())
            {
                throw std::invalid_argument("checkpoint non-peered adapter reference shape mismatch");
            }
            for (std::size_t i = 0; i < plan.children.size(); ++i)
            {
                restore_from_ref_reference(plan.children[i], endpoint_child_view(target, i),
                                           reference[plan.children[i].source_index], image.children[i], time);
            }
            restore_adapter_clock(target, image.last_modified_time);
        }

        void restore_interior_adapter(const FromRefInteriorPlan &plan, const TSDataView &target,
                                      const TSOutputView &source, const TSCheckpointImage &image, DateTime time)
        {
            if (plan.ops->proxy_backed)
            {
                throw std::invalid_argument("component checkpoint: keyed interior REF adapter is unsupported");
            }
            if (plan.endpoint)
            {
                if (plan.source_schema->kind == TSTypeKind::REF)
                {
                    if (!source.bound() || !source.valid())
                    {
                        restore_from_ref_output(*plan.endpoint, target, {}, image);
                        return;
                    }
                    const auto value = source.value();
                    restore_from_ref_reference(*plan.endpoint, target,
                        value.checked_as<TimeSeriesReference>(), image, time);
                }
                else { restore_from_ref_output(*plan.endpoint, target, source, image); }
                return;
            }
            const auto structural = fixed_projection_source(plan, source);
            for (std::size_t i = 0; i < plan.children.size(); ++i)
            {
                // Plan child ``i`` reads source field ``source_index``: a
                // requested TSB pairs fields with the source by name.
                restore_interior_adapter(plan.children[i], endpoint_child_view(target, i),
                    fixed_child_source(structural, *plan.source_schema, plan.children[i].source_index),
                    image.children[i], time);
            }
            restore_adapter_clock(target, image.last_modified_time);
        }

        void restore_to_ref_adapter(const ToRefPlan &plan, const TSDataView &target,
                                   const TSOutputView &source, const TSCheckpointImage &image, DateTime time)
        {
            if (plan.target_schema->kind == TSTypeKind::REF)
            {
                const auto reference = TSOutputAlternativeStore::peered_reference_as(
                    plan.target_schema->referenced_ts(), source.handle());
                const Value value{reference};
                const auto &ops = target.storage_type().ops_ref();
                const auto *layout = ops.layout_impl(ops.context);
                layout->value_binding.ops_ref().copy_assign_from(layout->value_binding,
                    ops.mutable_value_memory_impl(ops.context, target.mutable_data()), value.view().binding(), value.view().data());
                restore_adapter_clock(target, image.last_modified_time);
                return;
            }
            if (plan.target_schema->kind == TSTypeKind::TSD)
            {
                throw std::invalid_argument("component checkpoint: keyed interior REF adapter is unsupported");
            }
            for (std::size_t i = 0; i < plan.children.size(); ++i)
            {
                // As populate_to_ref_* does: a forwarding child is named by its own
                // endpoint. Its link is bound after the adapters are restored, and a
                // reference to the producer would not follow the link's next move.
                restore_to_ref_adapter(plan.children[i], checkpoint_child(target, i),
                    source.indexed_child_at(i), image.children[i], time);
            }
            restore_adapter_clock(target, image.last_modified_time);
        }
    }

    struct TSOutputAlternativeStore::NullableAlternativeState final
    {
        const TSValueTypeMetaData *requested_schema;
        TSOutputHandle source;
        TSRoleTypeRef type;

        NullableAlternativeState(const TSValueTypeMetaData &requested, const TSOutputView &view)
            : NullableAlternativeState(requested, view, borrowed_nullable_type_for(view.storage_type(), requested)) {}

        NullableAlternativeState(const TSValueTypeMetaData &requested, const TSOutputView &view,
                                 TSRoleTypeRef borrowed_type)
            : requested_schema{&requested}, source{view.handle()}, type{borrowed_type} {}

        TSOutputHandle handle(const TSOutput *output) const
        {
            return TSOutputHandle{output, TSDataView{type, source.data_view().data()}};
        }
    };

    void TSOutputAlternativeStore::NullableAlternativeDelete::operator()(NullableAlternativeState *state) const noexcept
    {
        delete state;
    }

    TSOutputHandle TSOutputAlternativeStore::nullable_binding(const AlternativeKey &key,
        const TSOutputView &source, const TSValueTypeMetaData &requested_schema)
    {
        auto *state = nullable_alternatives_.find(key);
        if (state == nullptr)
        {
            // Preserve the existing reference subscription/retarget protocol,
            // then widen its resolved plain-value endpoint.
            auto resolved = source.schema()->kind == TSTypeKind::REF
                ? source.binding_for(*TypeRegistry::instance().dereference(source.schema())).view(source.evaluation_time())
                : source.borrowed_ref();
            std::unique_ptr<NullableAlternativeState, NullableAlternativeDelete> inserted{
                new NullableAlternativeState(requested_schema, resolved)};
            state = nullable_alternatives_.insert(key, std::move(inserted)).first;
        }
        return state->handle(source.output());
    }

    struct TSOutputAlternativeStore::KeyAdapterAlternativeState final
    {
        const TSValueTypeMetaData *requested_schema{nullptr};
        TSOutputHandle             source{};
        TSData                     data{};
        TSOutputTypeRef            output_type{};

        KeyAdapterAlternativeState(const TSValueTypeMetaData &requested, const TSOutputView &view)
            : requested_schema{&requested}, source{view.handle()}
        {
            if (requested.kind == TSTypeKind::TSS)
            {
                const auto key_binding = realized_tss_element_binding(requested);
                data                   = TSData{tss_key_adapter_data_type_for(requested, key_binding).as_role()};
                output_type            = tss_key_adapter_output_type_for(requested, key_binding);
                bind_tss_key_adapter(data.view(), view.data_view().as_set());
            }
            else if (requested.kind == TSTypeKind::TSD)
            {
                const auto key_binding  = realized_tsd_key_binding(requested);
                // The declared child type plans the projection. Live map reads
                // resolve the current producer again after forwarding switches.
                const auto element_type = view.data_view().as_dict().layout().element_type;
                data        = TSData{tsd_key_adapter_data_type_for(requested, element_type, key_binding).as_role()};
                output_type = tsd_key_adapter_output_type_for(requested, element_type, key_binding);
                bind_tsd_key_adapter(data.view(), view.data_view().as_dict());
            }
            else
            {
                throw std::logic_error("KeyAdapterAlternativeState requires a TSS or TSD schema");
            }
        }

        KeyAdapterAlternativeState(const KeyAdapterAlternativeState &)            = delete;
        KeyAdapterAlternativeState &operator=(const KeyAdapterAlternativeState &) = delete;
        ~KeyAdapterAlternativeState()                                             = default;

        void rebind(const TSOutputView &view)
        {
            source = view.handle();
            if (requested_schema->kind == TSTypeKind::TSS)
            {
                bind_tss_key_adapter(data.view(), view.data_view().as_set());
            }
            else
            {
                bind_tsd_key_adapter(data.view(), view.data_view().as_dict());
            }
        }

        void release_subscriptions() noexcept
        {
            if (data.has_value() && requested_schema != nullptr)
            {
                if (requested_schema->kind == TSTypeKind::TSS)
                {
                    static_cast<KeyAdaptingTSS *>(const_cast<void *>(data.view().data()))->stop();
                }
                else if (requested_schema->kind == TSTypeKind::TSD)
                {
                    static_cast<KeyAdaptingTSD *>(const_cast<void *>(data.view().data()))->stop();
                }
            }
            source.reset();
        }

        [[nodiscard]] TSOutputHandle handle(const TSOutput *output) const
        {
            return TSOutputHandle{output, TSDataView{output_type.as_role(), data.view().data()}};
        }
    };

    void TSOutputAlternativeStore::KeyAdapterAlternativeDelete::operator()(
        KeyAdapterAlternativeState *state) const noexcept
    {
        delete state;
    }

    TSOutputHandle TSOutputAlternativeStore::key_adapter_binding(const AlternativeKey &key,
        const TSOutputView &source, const TSValueTypeMetaData &requested_schema)
    {
        // A sampled link can report removals in its previous producer's slot
        // space. A key projection needs a single slot store for the whole tick.
        if (source.forwarding() || slot_source_link(source.data_view()) != nullptr)
        {
            throw std::invalid_argument("Cannot project keys from forwarding output '" +
                                        std::string{source.schema()->name()} + "' to '" +
                                        std::string{requested_schema.name()} + "' (#2166)");
        }
        auto *state = key_adapter_alternatives_.find(key);
        if (state == nullptr)
        {
            std::unique_ptr<KeyAdapterAlternativeState, KeyAdapterAlternativeDelete> inserted{
                new KeyAdapterAlternativeState(requested_schema, source)};
            state = key_adapter_alternatives_.insert(key, std::move(inserted)).first;
        }
        else
        {
            if (state->requested_schema != &requested_schema)
            {
                throw std::logic_error("TSOutput key-adapter cache key resolved to the wrong requested schema");
            }
            state->rebind(source);
        }
        return state->handle(source.output());
    }

    struct TSOutputAlternativeStore::ToRefAlternativeState final
    {
        ToRefAlternativeState(const TSValueTypeMetaData &requested_schema, const TSOutputView &source,
                              bool initialise = true)
            : requested_schema{&requested_schema},
              build_context{source.output()},
              plan{make_to_ref_plan(requested_schema, build_context)},
              data{make_to_ref_data(requested_schema)}
        {
            if (initialise) { rebind(source); }
            else { this->source = source.handle(); }
        }

        ToRefAlternativeState(const ToRefAlternativeState &) = delete;
        ToRefAlternativeState &operator=(const ToRefAlternativeState &) = delete;
        ~ToRefAlternativeState() = default;

        /** Stop-time teardown: drop the (unsubscribed) source references. */
        void release_subscriptions() noexcept
        {
            source.reset();
            build_context.output = nullptr;
        }

        const TSValueTypeMetaData *requested_schema{nullptr};
        ToRefBuildContext          build_context{};
        ToRefPlan                  plan{};
        TSData                     data{};
        TSOutputHandle             source{};

        [[nodiscard]] TSOutputHandle handle(const TSOutput *output)
        {
            if (!is_migrated_ts_root_schema(requested_schema))
            {
                return TSOutputHandle{output, data.view()};
            }
            const auto output_type = checked_to_ref_output_type(data, *requested_schema);
            auto       owner_view = data.view();
            return TSOutputHandle{
                output,
                TSDataView{output_type.as_role(), owner_view.data()},
            };
        }

        void rebind(const TSOutputView &new_source)
        {
            source               = new_source.handle();
            build_context.output = new_source.output();
            refresh(new_source.evaluation_time());
        }

        void restore_checkpoint(const TSCheckpointImage &image, DateTime time)
        {
            auto target = data.view();
            validate_adapter_clocks(target, image);
            restore_to_ref_adapter(plan, target, source.view(time), image, time);
        }

      private:
        void refresh(DateTime modified_time)
        {
            if (requested_schema == nullptr || !source.bound()) { return; }
            modified_time = concrete_reference_time(modified_time);
            auto target = data.view();
            populate_to_ref_data(plan, target, source.view(modified_time), modified_time);
        }
    };

    struct FromRefDescriptor
    {
        FromRefDescriptor(const TSValueTypeMetaData &requested, const TSValueTypeMetaData *referenced_source)
            : plan{make_from_ref_endpoint_plan(&requested, referenced_source)},
              storage_type{checked_from_ref_storage_type(plan.schema)}
        {
        }

        FromRefEndpointPlan plan;
        TSRoleTypeRef       storage_type;
    };

    std::shared_ptr<const FromRefDescriptor> build_from_ref_descriptor(
        const TSValueTypeMetaData &requested, const TSValueTypeMetaData *referenced_source)
    {
        return std::make_shared<const FromRefDescriptor>(requested, referenced_source);
    }

    DynamicStorageMetrics from_ref_descriptor_storage_metrics(const FromRefDescriptor &descriptor) noexcept
    {
        return DynamicStorageMetrics{sizeof(descriptor), sizeof(descriptor)} +
               from_ref_endpoint_plan_dynamic_storage_metrics(descriptor.plan);
    }

    struct TSOutputAlternativeStore::RefLinkAlternativeState
    {
        struct SourceNotifier final : Notifiable
        {
            explicit SourceNotifier(RefLinkAlternativeState &owner) noexcept
                : owner{&owner}
            {
            }

            void notify(DateTime modified_time) override
            {
                if (owner != nullptr) { owner->refresh(modified_time); }
            }

            void source_invalidated(const TSDataTracking *tracking) noexcept override
            {
                if (owner != nullptr) { owner->source_invalidated(tracking); }
            }

            RefLinkAlternativeState *owner{nullptr};
        };

        RefLinkAlternativeState(const FromRefDescriptor &descriptor,
                                std::shared_ptr<const FromRefDescriptor> shared_descriptor)
            : descriptor{descriptor}, shared_descriptor{std::move(shared_descriptor)},
              data{descriptor.storage_type}, notifier{*this}
        {
        }

        RefLinkAlternativeState(const RefLinkAlternativeState &) = delete;
        RefLinkAlternativeState &operator=(const RefLinkAlternativeState &) = delete;

        ~RefLinkAlternativeState() noexcept
        {
            unsubscribe_reference_sources(false);
            unsubscribe_source(false);
        }

        const FromRefDescriptor                 &descriptor;
        std::shared_ptr<const FromRefDescriptor> shared_descriptor;
        TSData                                   data{};
        TSOutputHandle                           source{};
        SourceNotifier                           notifier;
        ReferencePeers                           reference_peers{};

        void bind_for_checkpoint(const TSOutputView &new_source)
        {
            subscribe_source_handle(new_source);
        }

        [[nodiscard]] TSOutputHandle handle(const TSOutput *output) noexcept
        {
            return TSOutputHandle{output, data.view()};
        }

        void rebind(const TSOutputView &new_source)
        {
            subscribe_source_handle(new_source);
            refresh(new_source.evaluation_time());
        }

        /**
         * Stop-time teardown: unsubscribe from the reference source and unbind
         * the projected data's links to the currently referenced output, while
         * both are still alive. Leaves the destructor's tolerant cleanup a
         * no-op.
         */
        void release_subscriptions(DateTime release_time) noexcept
        {
            unsubscribe_reference_sources(false);
            unsubscribe_source(false);
            source.reset();
            static_cast<void>(fallback_on_exception(false, [&] {
                auto target = data.view();
                unbind_from_ref_data(descriptor.plan, target, release_time, true);
                return true;
            }));
        }

        void restore_checkpoint(const TSCheckpointImage &image, DateTime time)
        {
            auto target = data.view();
            validate_adapter_clocks(target, image);
            auto source_view = source.view(time);
            if (source_view.valid())
            {
                const auto value = source_view.value();
                const auto reference = value.checked_as<TimeSeriesReference>();
                restore_from_ref_reference(descriptor.plan, target, reference, image, time);
            }
            else { restore_from_ref_output(descriptor.plan, target, {}, image); }
            refresh_reference_sources(time);
        }

      private:
        /** The REF's record is about to be destroyed and has already detached the notifier. */
        void source_invalidated(const TSDataTracking *tracking) noexcept
        {
            if (!handle_tracks(source, tracking)) { return; }
            // hgraph#2051: the REF itself is going. Release the remaining
            // forwarding peers and the links into what they forward to.
            unsubscribe_reference_sources(false);
            source.reset();
            static_cast<void>(fallback_on_exception(false, [&] {
                unbind_from_ref_data(descriptor.plan, data.view(), MIN_DT, true);
                return true;
            }));
        }

        void subscribe_source_handle(const TSOutputView &new_source)
        {
            const auto next_source = new_source.handle();
            if (source.same_as(next_source)) { return; }
            unsubscribe_reference_sources();
            unsubscribe_source();
            source.reset();
            if (!next_source.bound()) { return; }
            next_source.data_view().subscribe(&notifier);
            source = next_source;
        }

        void unsubscribe_source(bool strict = true) noexcept
        {
            if (!source.bound()) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                auto view = source.data_view();
                if (strict || (view.valid() && view.tracking().observers.contains(&notifier)))
                {
                    view.unsubscribe(&notifier);
                }
                return true;
            }));
        }

        void unsubscribe_reference_sources(bool strict = true) noexcept
        {
            reference_peers.clear(strict);
        }

        // Rebinding can invalidate a peer or synchronously refresh this alternative.
        // Read the current designation after callbacks return. No borrowed handle
        // crosses a callback between collection and registration.
        void refresh_reference_sources(DateTime time)
        {
            reference_peers.refresh(descriptor.plan, data.view(), source, time);
        }

        void refresh(DateTime modified_time)
        {
            if (modified_time == MIN_DT || !source.bound()) { return; }

            auto source_view = source.view(modified_time);
            auto target = data.view();
            if (!source_view.valid())
            {
                unbind_from_ref_data(descriptor.plan, target, modified_time);
            }
            else
            {
                const auto value = source_view.value();
                const auto reference = value.checked_as<TimeSeriesReference>();
                apply_reference_to_from_ref_data(descriptor.plan, target, reference, modified_time);
            }
            refresh_reference_sources(modified_time);
        }
    };

    namespace
    {
        // Base order keeps the private descriptor alive through endpoint teardown.
        struct StandaloneRefLinkAlternative final : private FromRefDescriptor,
                                                    public TSOutputAlternativeStore::RefLinkAlternativeState
        {
            StandaloneRefLinkAlternative(const TSValueTypeMetaData &requested, const TSValueTypeMetaData *referenced)
                : FromRefDescriptor{requested, referenced}, RefLinkAlternativeState{*this, {}}
            {
            }
        };

        using RefLinkAlternativePtr = std::unique_ptr<TSOutputAlternativeStore::RefLinkAlternativeState,
                                                      TSOutputAlternativeStore::RefLinkAlternativeDelete>;

        [[nodiscard]] RefLinkAlternativePtr make_ref_link_alternative(
            const TSValueTypeMetaData &requested, const TSOutputView &source, bool initialise)
        {
            const auto *referenced = source.schema()->referenced_ts();
            RefLinkAlternativePtr state;
            if (const auto *snapshot = active_type_realization())
            {
                auto owner = get_from_ref_descriptor(*snapshot, requested, referenced);
                const auto &descriptor = *owner;
                state.reset(new TSOutputAlternativeStore::RefLinkAlternativeState{descriptor, std::move(owner)});
            }
            else
            {
                state.reset(new StandaloneRefLinkAlternative{requested, referenced});
            }
            // Own the state before subscribing so partial binding is unwound on failure.
            if (initialise) { state->rebind(source); }
            else { state->bind_for_checkpoint(source); }
            return state;
        }
    }

    struct TSOutputAlternativeStore::InteriorFromRefAlternativeState final
    {
        struct SourceNotifier final : Notifiable
        {
            explicit SourceNotifier(InteriorFromRefAlternativeState &owner) noexcept
                : owner{&owner}
            {
            }

            void notify(DateTime modified_time) override
            {
                if (owner != nullptr) { owner->refresh(modified_time); }
            }

            void source_invalidated(const TSDataTracking *tracking) noexcept override
            {
                if (owner != nullptr) { owner->source_invalidated(tracking); }
            }

            InteriorFromRefAlternativeState *owner{nullptr};
        };

        /**
         * Re-applies one reference leaf of a fixed (TSL / TSB) source when that
         * leaf is written. The root notifier fires at the first child write of a
         * cycle, before later siblings are written, and a parent is marked
         * modified only once per cycle; a leaf's own notification follows its
         * write, so each changed reference is applied with its new value.
         */
        struct LeafRoute;

        struct LeafNotifier final : Notifiable
        {
            LeafNotifier(InteriorFromRefAlternativeState &owner, LeafRoute &route,
                         std::vector<std::size_t> path) noexcept
                : owner{&owner}, route{&route}, path{std::move(path)}
            {
            }

            void notify(DateTime modified_time) override
            {
                if (owner != nullptr) { owner->refresh_leaf(path, modified_time); }
            }

            void source_invalidated(const TSDataTracking *) noexcept override
            {
                reference_peers.clear(false);
                subscribed.reset();
                // A rebuilt bundle or list can occupy the same address, so
                // an unchanged route does not prove the leaves are observed.
                route->stale = true;
                if (owner != nullptr) { owner->unbind_leaf(path); }
            }

            InteriorFromRefAlternativeState *owner{nullptr};
            /// The fixed node whose reference child this leaf is.
            LeafRoute *route{nullptr};
            /// Child positions from the plan root to the reference leaf.
            std::vector<std::size_t> path;
            /// The leaf's source endpoint this notifier observes.
            TSOutputHandle subscribed{};
            /// Forwarding peers named by this leaf's current TimeSeriesReference.
            ReferencePeers reference_peers{};
        };

        /**
         * One fixed plan node of an observed source: the container it resolved
         * to when its leaves were collected, its reference leaves, and its
         * fixed children. A node whose source is a forwarding link observes
         * that link (hgraph#2052): a parent notifies only at its first child
         * change of a cycle, so a second child retargeted or bound in the same
         * cycle is seen through its own link. A notification re-checks the
         * node's ancestors and its subtree only, and re-collects and re-applies
         * the highest node that moved.
         */
        struct LeafRoute final : Notifiable
        {
            LeafRoute(InteriorFromRefAlternativeState &owner, LeafRoute *parent, const FromRefInteriorPlan &plan,
                      std::size_t index, std::vector<std::size_t> path) noexcept
                : owner{&owner}, parent{parent}, plan{&plan}, index{index}, path{std::move(path)}
            {
            }

            /** May destroy this route (an ancestor moved); touches nothing after. */
            void notify(DateTime modified_time) override
            {
                if (owner != nullptr) { owner->refresh_route(*this, modified_time); }
            }

            void source_invalidated(const TSDataTracking *) noexcept override
            {
                watched.reset();
                stale = true;
            }

            InteriorFromRefAlternativeState *owner{nullptr};
            LeafRoute                       *parent{nullptr};
            const FromRefInteriorPlan       *plan{nullptr};
            /// Position of this node in the parent plan's children.
            std::size_t                      index{0};
            /// Child positions from the plan root to this node.
            std::vector<std::size_t>         path;
            /// The forwarding link this node's source is, when it is one.
            TSOutputHandle                   watched{};
            /// The container the source resolved to; unbound when unavailable.
            TSOutputHandle                   resolved{};
            /// An observed leaf was destroyed; collect again.
            bool                             stale{false};
            std::vector<std::unique_ptr<LeafNotifier>> leaves{};
            /// Indexed by plan child; null for a non-fixed child.
            std::vector<std::unique_ptr<LeafRoute>>    children{};
        };

        InteriorFromRefAlternativeState(const TSValueTypeMetaData &requested_schema, const TSOutputView &source,
                                       bool initialise = true)
            : requested_schema{&requested_schema},
              build_context{source.output()},
              plan{make_from_ref_interior_plan(requested_schema, *source.schema(), build_context)},
              data{alternative_type_for(
                  from_ref_interior_type_for(requested_schema, *source.schema()), TypeRole::Output,
                  "ts.alternative.interior-ref.output")},
              notifier{*this}
        {
            auto rollback = make_scope_exit<true>([this]() noexcept { release_subscriptions(MIN_DT); });
            if (initialise) { rebind(source); }
            else if (!proxy_backed()) { subscribe_source_handle(source); }
            else { this->source = source.handle(); }
            rollback.release();
        }

        InteriorFromRefAlternativeState(const InteriorFromRefAlternativeState &) = delete;
        InteriorFromRefAlternativeState &operator=(const InteriorFromRefAlternativeState &) = delete;

        ~InteriorFromRefAlternativeState() noexcept
        {
            unsubscribe_leaves(false);
            // A proxy-backed adapter observes nothing itself, and its source can be gone.
            if (proxy_backed() || !source.bound()) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                auto view = source.data_view();
                if (view.valid() && view.tracking().observers.contains(&notifier)) { view.unsubscribe(&notifier); }
                return true;
            }));
        }

        const TSValueTypeMetaData *requested_schema{nullptr};
        FromRefBuildContext        build_context{};
        FromRefInteriorPlan        plan{};
        TSData                     data{};
        /// The source this adapter was last bound to. The proxy of a proxy-backed
        /// adapter observes the source, so there this can outlive it: compare it,
        /// and ask the proxy whether it is still bound.
        TSOutputHandle             source{};
        SourceNotifier             notifier;
        /// The observed fixed source, when the plan root is fixed (see LeafRoute).
        std::unique_ptr<LeafRoute> leaf_route{};

        /** Apply the reference leaf at ``path`` from its current source value.
            Takes ``path`` by value because rebind callbacks can re-collect routes. */
        void refresh_leaf(std::vector<std::size_t> path, DateTime modified_time)
        {
            if (modified_time == MIN_DT || requested_schema == nullptr || !source.bound()) { return; }
            const FromRefInteriorPlan *leaf = &plan;
            auto target      = data.view();
            auto source_view = source.view(modified_time);
            for (const std::size_t index : path)
            {
                const auto &child_plan = leaf->children[index];
                target      = endpoint_child_view(target, index);
                source_view = fixed_child_source(source_view, *leaf->source_schema, child_plan.source_index);
                leaf        = &child_plan;
            }
            apply_from_ref_interior(*leaf, target, source_view, modified_time);
            if (source.bound() && leaf_route)
            {
                if (auto *notifier_leaf = find_leaf_notifier(*leaf_route, path))
                {
                    refresh_leaf_peers(*notifier_leaf, modified_time);
                }
            }
        }

        [[nodiscard]] TSOutputHandle handle(const TSOutput *output) noexcept
        {
            return TSOutputHandle{output, data.view()};
        }

        /** Heap owned by the leaf observers: each route and notifier, their vectors and paths. */
        [[nodiscard]] DynamicStorageMetrics leaf_storage_metrics() const noexcept
        {
            DynamicStorageMetrics result;
            if (leaf_route) { add_route_metrics(*leaf_route, result); }
            return result;
        }

        static void add_route_metrics(const LeafRoute &route, DynamicStorageMetrics &result) noexcept
        {
            result.live_bytes += sizeof(LeafRoute) + route.path.size() * sizeof(std::size_t) +
                                 route.leaves.size() * sizeof(std::unique_ptr<LeafNotifier>) +
                                 route.children.size() * sizeof(std::unique_ptr<LeafRoute>);
            result.reserved_bytes += sizeof(LeafRoute) + route.path.capacity() * sizeof(std::size_t) +
                                     route.leaves.capacity() * sizeof(std::unique_ptr<LeafNotifier>) +
                                     route.children.capacity() * sizeof(std::unique_ptr<LeafRoute>);
            for (const auto &leaf : route.leaves)
            {
                result.live_bytes += sizeof(LeafNotifier) + leaf->path.size() * sizeof(std::size_t);
                result.reserved_bytes += sizeof(LeafNotifier) + leaf->path.capacity() * sizeof(std::size_t);
                result += leaf->reference_peers.dynamic_storage_metrics();
            }
            for (const auto &child : route.children)
            {
                if (child) { add_route_metrics(*child, result); }
            }
        }

        [[nodiscard]] bool proxy_backed() const noexcept
        {
            return plan.ops->proxy_backed;
        }

        void rebind(const TSOutputView &new_source)
        {
            const auto next_source = new_source.handle();
            const bool source_changed = !source.same_as(next_source);
            if (source_changed)
            {
                unsubscribe_source();
                source.reset();
                build_context.output = nullptr;
                // A proxy-backed alternative subscribes THROUGH its proxy
                // (key sync + child refresh); only structural shapes need the
                // state-level notifier to drive re-application.
                if (proxy_backed())
                {
                    source               = next_source;
                    build_context.output = new_source.output();
                }
                else
                {
                    subscribe_source_handle(new_source);
                }
            }
            const auto modified_time = concrete_reference_time(new_source.evaluation_time());
            if (proxy_backed())
            {
                // The proxy drops its source when the source is destroyed, and a
                // new element can take the same address: an equal handle does
                // not show that the proxy is still bound (hgraph#2576).
                // (Re)binding the proxy also performs the initial sync.
                const auto source_view = source.view(modified_time);
                if (source_changed || !plan.ops->identity_matches(plan, data.view(), source_view))
                {
                    apply_from_ref_interior(plan, data.view(), source_view, modified_time);
                }
                return;
            }
            refresh(modified_time);
        }

        void release_subscriptions(DateTime release_time) noexcept
        {
            unsubscribe_source(false);
            static_cast<void>(fallback_on_exception(false, [&] {
                release_links(release_time);
                return true;
            }));
            source.reset();
            build_context.output = nullptr;
        }

        void restore_checkpoint(const TSCheckpointImage &image, DateTime time)
        {
            auto target = data.view();
            validate_adapter_clocks(target, image);
            restore_interior_adapter(plan, target, source.view(time), image, time);
            if (leaf_route) { refresh_route_reference_sources(*leaf_route, time); }
        }

      private:
        [[nodiscard]] const FromRefInteriorPlan *leaf_plan_at(const std::vector<std::size_t> &path) const noexcept
        {
            const FromRefInteriorPlan *leaf = &plan;
            for (const std::size_t index : path)
            {
                if (index >= leaf->children.size()) { return nullptr; }
                leaf = &leaf->children[index];
            }
            return leaf;
        }

        [[nodiscard]] TSDataView target_at(const std::vector<std::size_t> &path) const
        {
            auto target = data.view();
            for (const std::size_t index : path) { target = endpoint_child_view(target, index); }
            return target;
        }

        [[nodiscard]] static LeafRoute *find_route(LeafRoute &root, const std::vector<std::size_t> &path) noexcept
        {
            LeafRoute *current = &root;
            for (const std::size_t index : path)
            {
                if (index >= current->children.size() || !current->children[index]) { return nullptr; }
                current = current->children[index].get();
            }
            return current;
        }

        [[nodiscard]] static LeafNotifier *find_leaf_notifier(LeafRoute &route,
                                                              const std::vector<std::size_t> &path) noexcept
        {
            if (path.empty()) { return nullptr; }
            LeafRoute *current = &route;
            for (std::size_t depth = 0; depth + 1 < path.size(); ++depth)
            {
                const auto index = path[depth];
                if (index >= current->children.size() || !current->children[index]) { return nullptr; }
                current = current->children[index].get();
            }
            const auto leaf_index = path.back();
            const auto it         = std::ranges::lower_bound(
                current->leaves, leaf_index, {},
                [](const std::unique_ptr<LeafNotifier> &leaf) { return leaf->path.back(); });
            if (it == current->leaves.end() || (*it)->path != path) { return nullptr; }
            return it->get();
        }

        void unbind_leaf(const std::vector<std::size_t> &path) noexcept
        {
            if (!source.bound()) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                const auto *leaf   = leaf_plan_at(path);
                auto        target = target_at(path);
                if (leaf != nullptr && leaf->endpoint.has_value() && target.valid())
                {
                    unbind_from_ref_data(*leaf->endpoint, target, MIN_DT, true);
                }
                return true;
            }));
        }

        void refresh_leaf_peers(LeafNotifier &leaf, DateTime modified_time)
        {
            leaf.reference_peers.refresh(*leaf_plan_at(leaf.path)->endpoint, target_at(leaf.path),
                                         leaf.subscribed, modified_time);
        }

        void refresh_route_reference_sources(LeafRoute &route, DateTime modified_time)
        {
            if (!source.bound()) { return; }
            for (auto &leaf : route.leaves)
            {
                refresh_leaf_peers(*leaf, modified_time);
            }
            for (auto &child : route.children)
            {
                if (child) { refresh_route_reference_sources(*child, modified_time); }
            }
        }

        /**
         * The source record is about to be destroyed and has already detached
         * the root notifier. Behind a forwarding source the leaves live on
         * another output, so release them here: once ``source`` is reset,
         * ``unsubscribe_source`` no longer reaches them.
         */
        void source_invalidated(const TSDataTracking *tracking) noexcept
        {
            if (!handle_tracks(source, tracking)) { return; }
            unsubscribe_leaves(false);
            source.reset();
            build_context.output = nullptr;
            static_cast<void>(fallback_on_exception(false, [&] {
                release_links(MIN_DT);
                return true;
            }));
            // A new element can take the same storage, and the store then binds
            // this adapter to it. Whoever follows the adapter followed the old
            // element, so they expire with it (hgraph#2563).
            invalidate_owned_ts_data_tree(data.view());
        }

        void release_links(DateTime release_time)
        {
            plan.ops->release(plan, data.view(), release_time);
        }

        void subscribe_source_handle(const TSOutputView &new_source)
        {
            const auto next_source = new_source.handle();
            if (!next_source.bound()) { return; }
            auto rollback = make_scope_exit<true>([this]() noexcept {
                unsubscribe_source(false);
                source.reset();
                build_context.output = nullptr;
            });
            next_source.data_view().subscribe(&notifier);
            source               = next_source;
            build_context.output = new_source.output();
            subscribe_leaves();
            rollback.release();
        }

        /** Observe each reference leaf of a fixed source (see LeafNotifier
            and LeafRoute). A fixed container reached through forwarding
            links shows the leaves of its current target, at the root or
            below a non-forwarding root whose children forward (a
            nested-graph boundary). An unavailable container (unbound
            forwarding) has no leaves until its link binds. Reference and
            keyed roots keep the root notification alone: their own
            notification already follows the write. */
        void subscribe_leaves()
        {
            if (plan.ops != &from_ref_interior_fixed_ops()) { return; }
            leaf_route = std::make_unique<LeafRoute>(*this, nullptr, plan, 0, std::vector<std::size_t>{});
            collect_route(*leaf_route, source.view(MIN_DT));
        }

        /** Re-observe the leaves of every fixed node that moved (hgraph#2052).
            Runs on the root notification, before the whole projection is
            re-applied, so a moved node is only re-collected here. The walk
            visits the fixed nodes, as the re-application does. */
        void follow_leaf_root(DateTime modified_time)
        {
            if (!leaf_route) { return; }
            refresh_routes(*leaf_route, source.view(modified_time), data.view(), modified_time, false);
        }

        /** A forwarding fixed node's link changed or relayed a change. */
        void refresh_route(LeafRoute &route, DateTime modified_time)
        {
            if (modified_time == MIN_DT || requested_schema == nullptr || !source.bound()) { return; }
            TSOutputView node_source;
            TSDataView   target;
            if (!locate_route(route, modified_time, node_source, target)) { return; }
            refresh_routes(route, node_source, target, modified_time, true);
        }

        [[nodiscard]] static bool route_moved(const LeafRoute &route, const TSOutputView &node_source)
        {
            if (route.stale) { return true; }
            const bool forwarding = route.parent != nullptr && node_source.bound() && node_source.forwarding();
            if (forwarding != route.watched.bound() ||
                (forwarding && !route.watched.same_as(node_source.handle())))
            {
                return true;
            }
            const auto structural = fixed_structural_source(node_source);
            return structural.bound() ? !route.resolved.same_as(structural.handle()) : route.resolved.bound();
        }

        /** The source and projected target of ``route``, after checking
            that none of its ancestors moved. A moved ancestor is re-collected
            and re-applied, which destroys ``route``: return false and leave
            it alone. */
        bool locate_route(LeafRoute &route, DateTime modified_time, TSOutputView &node_source, TSDataView &target)
        {
            if (route.parent == nullptr)
            {
                node_source = source.view(modified_time);
                target      = data.view();
                return true;
            }
            auto &parent = *route.parent;
            if (!locate_route(parent, modified_time, node_source, target)) { return false; }
            if (route_moved(parent, node_source))
            {
                const auto parent_path = parent.path;
                recollect_route(parent, node_source);
                apply_from_ref_interior(*parent.plan, target, node_source, modified_time);
                if (source.bound() && leaf_route)
                {
                    if (auto *recollected = find_route(*leaf_route, parent_path))
                    {
                        refresh_route_reference_sources(*recollected, modified_time);
                    }
                }
                return false;
            }
            node_source = fixed_child_source(node_source, *parent.plan->source_schema, route.plan->source_index);
            target      = endpoint_child_view(target, route.index);
            return true;
        }

        /** Re-collect each node of the subtree at ``route`` that moved, and
            re-apply it when ``apply`` (the root notification re-applies
            everything itself). */
        void refresh_routes(LeafRoute &route, const TSOutputView &node_source, const TSDataView &target,
                            DateTime modified_time, bool apply)
        {
            if (route_moved(route, node_source))
            {
                const auto route_path = route.path;
                recollect_route(route, node_source);
                if (apply)
                {
                    apply_from_ref_interior(*route.plan, target, node_source, modified_time);
                    if (source.bound() && leaf_route)
                    {
                        if (auto *recollected = find_route(*leaf_route, route_path))
                        {
                            refresh_route_reference_sources(*recollected, modified_time);
                        }
                    }
                }
                return;
            }
            if (!route.resolved.bound()) { return; }
            const auto structural = fixed_structural_source(node_source);
            for (auto &child : route.children)
            {
                if (!child) { continue; }
                refresh_routes(*child,
                               output_child_view(structural, *route.plan->source_schema, child->plan->source_index),
                               endpoint_child_view(target, child->index), modified_time, apply);
            }
        }

        void recollect_route(LeafRoute &route, const TSOutputView &node_source)
        {
            release_route(route, false);
            auto rollback = make_scope_exit<true>([&]() noexcept { release_route(route, false); });
            collect_route(route, node_source);
            rollback.release();
        }

        void collect_route(LeafRoute &route, const TSOutputView &node_source)
        {
            route.stale = false;
            if (route.parent != nullptr && node_source.bound() && node_source.forwarding())
            {
                auto link = node_source.handle();
                link.data_view().subscribe(&route);
                route.watched = std::move(link);
            }
            const auto structural = fixed_structural_source(node_source);
            if (!structural.bound()) { return; }
            route.resolved = structural.handle();
            const auto &node = *route.plan;
            route.children.resize(node.children.size());
            for (std::size_t index = 0; index < node.children.size(); ++index)
            {
                const auto &child_plan = node.children[index];
                const bool  reference  = child_plan.ops == &from_ref_interior_reference_ops();
                const bool  fixed      = child_plan.ops == &from_ref_interior_fixed_ops();
                if (!reference && !fixed) { continue; }
                auto child_source = output_child_view(structural, *node.source_schema, child_plan.source_index);
                auto path         = route.path;
                path.push_back(index);
                if (fixed)
                {
                    route.children[index] =
                        std::make_unique<LeafRoute>(*this, &route, child_plan, index, std::move(path));
                    collect_route(*route.children[index], child_source);
                }
                else
                {
                    auto leaf         = std::make_unique<LeafNotifier>(*this, route, std::move(path));
                    auto child_handle = child_source.handle();
                    child_handle.data_view().subscribe(leaf.get());
                    leaf->subscribed = std::move(child_handle);
                    auto undo_leaf   = make_scope_exit<true>([&]() noexcept {
                        unsubscribe_observer(leaf->subscribed, leaf.get(), false);
                    });
                    route.leaves.push_back(std::move(leaf));
                    undo_leaf.release();
                }
            }
        }

        template <typename Observer>
        static void unsubscribe_observer(TSOutputHandle &subscribed, Observer *observer, bool strict) noexcept
        {
            if (!subscribed.bound()) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                auto view = subscribed.data_view();
                if (strict || (view.valid() && view.tracking().observers.contains(observer)))
                {
                    view.unsubscribe(observer);
                }
                return true;
            }));
            subscribed.reset();
        }

        /** Unsubscribe and drop everything ``route`` observes, keeping the
            route itself (it may be the notifier running now). */
        static void release_route(LeafRoute &route, bool strict) noexcept
        {
            for (auto &leaf : route.leaves)
            {
                leaf->reference_peers.clear(strict);
                unsubscribe_observer(leaf->subscribed, leaf.get(), strict);
            }
            route.leaves.clear();
            for (auto &child : route.children)
            {
                if (child) { release_route(*child, strict); }
            }
            route.children.clear();
            unsubscribe_observer(route.watched, &route, strict);
            route.resolved.reset();
            route.stale = false;
        }

        void unsubscribe_leaves(bool strict) noexcept
        {
            if (leaf_route) { release_route(*leaf_route, strict); }
            leaf_route.reset();
        }

        void unsubscribe_source(bool strict = true) noexcept
        {
            if (proxy_backed() || !source.bound()) { return; }
            unsubscribe_leaves(strict);
            static_cast<void>(fallback_on_exception(false, [&] {
                auto view = source.data_view();
                if (strict || (view.valid() && view.tracking().observers.contains(&notifier)))
                {
                    view.unsubscribe(&notifier);
                }
                return true;
            }));
        }

        void refresh(DateTime modified_time)
        {
            if (modified_time == MIN_DT || requested_schema == nullptr || !source.bound()) { return; }
            follow_leaf_root(modified_time);
            apply_from_ref_interior(plan, data.view(), source.view(modified_time), modified_time);
            if (source.bound() && leaf_route) { refresh_route_reference_sources(*leaf_route, modified_time); }
        }
    };

}  // namespace hgraph::detail

namespace hgraph::detail
{
    void TSOutputAlternativeStore::ToRefAlternativeDelete::operator()(
        ToRefAlternativeState *p) const noexcept
    {
        delete p;
    }

    void TSOutputAlternativeStore::RefLinkAlternativeDelete::operator()(
        RefLinkAlternativeState *p) const noexcept
    {
        if (p != nullptr && !p->shared_descriptor) { delete static_cast<StandaloneRefLinkAlternative *>(p); }
        else { delete p; }
    }

    void TSOutputAlternativeStore::InteriorFromRefAlternativeDelete::operator()(
        InteriorFromRefAlternativeState *p) const noexcept
    {
        delete p;
    }
}  // namespace hgraph::detail

namespace hgraph::detail
{
    TSOutputAlternativeStore::TSOutputAlternativeStore() noexcept = default;
    TSOutputAlternativeStore::TSOutputAlternativeStore(TSOutputAlternativeStore &&) noexcept = default;
    TSOutputAlternativeStore &TSOutputAlternativeStore::operator=(TSOutputAlternativeStore &&) noexcept = default;
    TSOutputAlternativeStore::~TSOutputAlternativeStore() noexcept = default;

    void TSOutputAlternativeStore::release_subscriptions(DateTime release_time) noexcept
    {
        key_adapter_alternatives_.for_each([](const AlternativeKey &, KeyAdapterAlternativeState &state) {
            state.release_subscriptions();
        });
        to_ref_alternatives_.for_each([](const AlternativeKey &, ToRefAlternativeState &state) {
            state.release_subscriptions();
        });
        ref_link_alternatives_.for_each([&](const AlternativeKey &, RefLinkAlternativeState &state) {
            state.release_subscriptions(release_time);
        });
        interior_from_ref_alternatives_.for_each(
            [&](const AlternativeKey &, InteriorFromRefAlternativeState &state) {
                state.release_subscriptions(release_time);
            });
    }

    DynamicStorageMetrics TSOutputAlternativeStore::dynamic_storage_metrics() const noexcept
    {
        DynamicStorageMetrics result = nullable_alternatives_.dynamic_storage_metrics();
        nullable_alternatives_.for_each([&](const AlternativeKey &, const NullableAlternativeState &) {
            result.live_bytes += sizeof(NullableAlternativeState);
            result.reserved_bytes += sizeof(NullableAlternativeState);
        });
        result += key_adapter_alternatives_.dynamic_storage_metrics();
        key_adapter_alternatives_.for_each([&](const AlternativeKey &, const KeyAdapterAlternativeState &state) {
            result.live_bytes += sizeof(KeyAdapterAlternativeState);
            result.reserved_bytes += sizeof(KeyAdapterAlternativeState);
            result += state.data.view().dynamic_storage_metrics();
        });
        result += to_ref_alternatives_.dynamic_storage_metrics();
        result += ref_link_alternatives_.dynamic_storage_metrics();
        result += interior_from_ref_alternatives_.dynamic_storage_metrics();

        to_ref_alternatives_.for_each([&](const AlternativeKey &, const ToRefAlternativeState &state) {
            result.live_bytes += sizeof(ToRefAlternativeState);
            result.reserved_bytes += sizeof(ToRefAlternativeState);
            result += to_ref_plan_dynamic_storage_metrics(state.plan);
            const auto view = state.data.view();
            result += view.dynamic_storage_metrics();
            result += input_target_link_dynamic_storage_metrics(view);
        });
        ref_link_alternatives_.for_each([&](const AlternativeKey &, const RefLinkAlternativeState &state) {
            const auto state_size = state.shared_descriptor ? sizeof(state) : sizeof(StandaloneRefLinkAlternative);
            result.live_bytes += state_size;
            result.reserved_bytes += state_size;
            result += state.reference_peers.dynamic_storage_metrics();
            if (!state.shared_descriptor)
            {
                result += from_ref_endpoint_plan_dynamic_storage_metrics(state.descriptor.plan);
            }
            const auto view = state.data.view();
            result += view.dynamic_storage_metrics();
            result += input_target_link_dynamic_storage_metrics(view);
        });
        interior_from_ref_alternatives_.for_each(
            [&](const AlternativeKey &, const InteriorFromRefAlternativeState &state) {
                result.live_bytes += sizeof(InteriorFromRefAlternativeState);
                result.reserved_bytes += sizeof(InteriorFromRefAlternativeState);
                result += from_ref_interior_plan_dynamic_storage_metrics(state.plan);
                result += state.leaf_storage_metrics();
                const auto view = state.data.view();
                result += view.dynamic_storage_metrics();
                result += input_target_link_dynamic_storage_metrics(view);
            });
        return result;
    }

    std::size_t TSOutputAlternativeStore::AlternativeKeyHash::operator()(const AlternativeKey &key) const noexcept
    {
        auto combine = [](std::size_t seed, std::size_t h) noexcept {
            return seed ^ (h + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U));
        };

        std::size_t seed = 0;
        seed = combine(seed, std::hash<const void *>{}(key.source_output));
        seed = combine(seed, std::hash<const TypeRecord *>{}(key.source_type.record()));
        seed = combine(seed, std::hash<const void *>{}(key.source_data));
        seed = combine(seed, std::hash<const void *>{}(key.requested_schema));
        return seed;
    }

    TSOutputAlternativeStore::AlternativeKey TSOutputAlternativeStore::key_for(
        const TSOutputView &source,
        const TSValueTypeMetaData &requested_schema) noexcept
    {
        return AlternativeKey{
            .source_output    = source.output(),
            .source_type      = source.storage_type(),
            .source_data      = source.data_view().data(),
            .requested_schema = &requested_schema,
        };
    }

    bool TSOutputAlternativeStore::can_bind(
        const TSValueTypeMetaData *source_schema,
        const TSValueTypeMetaData &requested_schema) noexcept
    {
        return source_schema != nullptr &&
               (alternative_route_matches_key_adapter(source_schema, requested_schema) ||
                nullable_reference_target(source_schema, requested_schema) != nullptr ||
                alternative_route_matches_nullable(source_schema, requested_schema) ||
                alternative_route_matches_to_ref(source_schema, requested_schema) ||
                alternative_route_matches_from_ref(source_schema, requested_schema) ||
                alternative_route_matches_from_ref_interior(source_schema, requested_schema) ||
                reference_to_item_references(source_schema, requested_schema));
    }

    TSOutputHandle TSOutputAlternativeStore::binding_for(const TSOutputView &original,
                                                         const TSValueTypeMetaData &requested_schema)
    {
        const auto source = reference_source(original, requested_schema);
        struct AlternativeRoute
        {
            using BindFn = TSOutputHandle (TSOutputAlternativeStore::*)(
                const AlternativeKey &,
                const TSOutputView &,
                const TSValueTypeMetaData &);

            AlternativeRouteMatchesFn matches{nullptr};
            BindFn                    bind{nullptr};
        };

        static constexpr std::array<AlternativeRoute, 5> routes{{
            {&alternative_route_matches_key_adapter, &TSOutputAlternativeStore::key_adapter_binding},
            {&alternative_route_matches_nullable, &TSOutputAlternativeStore::nullable_binding},
            {&alternative_route_matches_to_ref, &TSOutputAlternativeStore::to_ref_binding},
            {&alternative_route_matches_from_ref, &TSOutputAlternativeStore::from_ref_binding},
            {&alternative_route_matches_from_ref_interior, &TSOutputAlternativeStore::from_ref_interior_binding},
        }};

        const auto *source_schema = source.schema();
        if (source_schema == nullptr)
        {
            throw std::invalid_argument("TSOutput alternative binding requires a typed source view");
        }

        const auto key = key_for(source, requested_schema);
        for (const auto &route : routes)
        {
            if (route.matches(source_schema, requested_schema))
            {
                return (this->*route.bind)(key, source, requested_schema);
            }
        }

        if (reference_to_item_references(source_schema, requested_schema))
        {
            const auto followed = binding_for(source, *source_schema->referenced_ts());
            return binding_for(followed.view(source.evaluation_time()), requested_schema);
        }
        throw std::logic_error("TSOutput structural reference alternatives are not implemented yet");
    }

    TSOutputHandle TSOutputAlternativeStore::checkpoint_binding_for(
        const TSOutputView &original, const TSValueTypeMetaData &requested_schema)
    {
        const auto source = reference_source(original, requested_schema);
        const auto key = key_for(source, requested_schema);
        if (alternative_route_matches_key_adapter(source.schema(), requested_schema))
        {
            return key_adapter_binding(key, source, requested_schema);
        }
        if (alternative_route_matches_nullable(source.schema(), requested_schema))
        {
            return nullable_binding(key, source, requested_schema);
        }
        if (alternative_route_matches_to_ref(source.schema(), requested_schema))
        {
            auto *state = to_ref_alternatives_.find(key);
            if (state == nullptr)
            {
                std::unique_ptr<ToRefAlternativeState, ToRefAlternativeDelete> inserted{
                    new ToRefAlternativeState(requested_schema, source, false)};
                state = to_ref_alternatives_.insert(key, std::move(inserted)).first;
            }
            return state->handle(source.output());
        }
        if (alternative_route_matches_from_ref(source.schema(), requested_schema))
        {
            auto *state = ref_link_alternatives_.find(key);
            if (state == nullptr)
            {
                state = ref_link_alternatives_.insert(key, make_ref_link_alternative(requested_schema, source, false)).first;
            }
            return state->handle(source.output());
        }
        if (alternative_route_matches_from_ref_interior(source.schema(), requested_schema))
        {
            if (is_empty_fixed_structure_schema(&requested_schema) &&
                is_empty_fixed_structure_schema(source.schema()) &&
                requested_schema.kind == source.schema()->kind)
            {
                auto *state = nullable_alternatives_.find(key);
                if (state == nullptr)
                {
                    std::unique_ptr<NullableAlternativeState, NullableAlternativeDelete> inserted{
                        new NullableAlternativeState(
                            requested_schema, source,
                            borrowed_empty_fixed_type_for(source.storage_type(), requested_schema))};
                    state = nullable_alternatives_.insert(key, std::move(inserted)).first;
                }
                return state->handle(source.output());
            }
            auto *state = interior_from_ref_alternatives_.find(key);
            if (state == nullptr)
            {
                std::unique_ptr<InteriorFromRefAlternativeState, InteriorFromRefAlternativeDelete> inserted{
                    new InteriorFromRefAlternativeState(requested_schema, source, false)};
                state = interior_from_ref_alternatives_.insert(key, std::move(inserted)).first;
            }
            return state->handle(source.output());
        }
        if (reference_to_item_references(source.schema(), requested_schema))
        {
            const auto followed = checkpoint_binding_for(source, *source.schema()->referenced_ts());
            return checkpoint_binding_for(followed.view(source.evaluation_time()), requested_schema);
        }
        throw std::invalid_argument("checkpoint adapter schema adaptation is unsupported");
    }

    namespace
    {
        bool find_adapter_path(const TSDataView &data, const TSOutputHandle &handle,
                               std::vector<std::size_t> &path)
        {
            // Read only the live cache cursor. The queried cursor may be stale;
            // its type/data fields are identity tokens, never dereferenced here.
            if (data.storage_type() == handle.storage_type() && data.data() == handle.data_view().data()) { return true; }
            if (target_link_storage(data) != nullptr || data.schema()->kind == TSTypeKind::REF) { return false; }
            if (data.schema()->kind == TSTypeKind::TSD)
            {
                if (data.storage_type().plan() != &MemoryUtils::plan_for<TSDProxy>()) { return false; }
                const auto &proxy = *static_cast<const TSDProxy *>(data.data());
                for (std::size_t slot = 0; slot < proxy.child_capacity(); ++slot)
                {
                    if (!proxy.has_child(slot)) { continue; }
                    TSDataView child{proxy.element_type(), const_cast<void *>(proxy.child_at_slot(slot))};
                    path.push_back(slot);
                    if (find_adapter_path(child, handle, path)) { return true; }
                    path.pop_back();
                }
                return false;
            }
            if (data.schema()->kind != TSTypeKind::TSB && data.schema()->kind != TSTypeKind::TSL) { return false; }
            for (std::size_t index = 0; index < data.indexed_child_count(); ++index)
            {
                path.push_back(index);
                if (find_adapter_path(checkpoint_child(data, index), handle, path)) { return true; }
                path.pop_back();
            }
            return false;
        }
    }

    std::optional<TSOutputAlternativeDescriptor> TSOutputAlternativeStore::checkpoint_alternative(
        const TSOutputHandle &handle)
    {
        std::optional<TSOutputAlternativeDescriptor> result;
        const auto inspect = [&](const AlternativeKey &key, auto &state) {
            if (result || key.source_output != handle.output()) { return; }
            std::vector<std::size_t> path;
            if (find_adapter_path(state.handle(key.source_output).data_view(), handle, path))
            {
                result = TSOutputAlternativeDescriptor{state.source, key.requested_schema, std::move(path)};
            }
        };
        nullable_alternatives_.for_each(inspect);
        key_adapter_alternatives_.for_each(inspect);
        to_ref_alternatives_.for_each(inspect);
        ref_link_alternatives_.for_each(inspect);
        interior_from_ref_alternatives_.for_each(inspect);
        return result;
    }

    void TSOutputAlternativeStore::visit_checkpoint_alternative_endpoints(
        const std::function<void(const TSOutputHandle &, const TSOutputAlternativeDescriptor &)> &visitor)
    {
        const auto inspect = [&](const AlternativeKey &key, auto &state) {
            TSOutputAlternativeDescriptor descriptor{state.source, key.requested_schema, {}};
            const auto walk = [&](const auto &self, const TSDataView &data) -> void {
                visitor(TSOutputHandle{key.source_output, data}, descriptor);
                if (target_link_storage(data) != nullptr || data.schema()->kind == TSTypeKind::REF) { return; }
                if (data.schema()->kind == TSTypeKind::TSD)
                {
                    if (data.storage_type().plan() != &MemoryUtils::plan_for<TSDProxy>()) { return; }
                    const auto &proxy = *static_cast<const TSDProxy *>(data.data());
                    for (std::size_t slot = 0; slot < proxy.child_capacity(); ++slot)
                    {
                        if (!proxy.has_child(slot)) { continue; }
                        descriptor.path.push_back(slot);
                        self(self, TSDataView{proxy.element_type(), const_cast<void *>(proxy.child_at_slot(slot))});
                        descriptor.path.pop_back();
                    }
                }
                else if (data.schema()->kind == TSTypeKind::TSB || data.schema()->kind == TSTypeKind::TSL)
                {
                    for (std::size_t index = 0; index < data.indexed_child_count(); ++index)
                    {
                        descriptor.path.push_back(index);
                        self(self, checkpoint_child(data, index));
                        descriptor.path.pop_back();
                    }
                }
            };
            walk(walk, state.handle(key.source_output).data_view());
        };
        nullable_alternatives_.for_each(inspect);
        key_adapter_alternatives_.for_each(inspect);
        to_ref_alternatives_.for_each(inspect);
        ref_link_alternatives_.for_each(inspect);
        interior_from_ref_alternatives_.for_each(inspect);
    }

    std::vector<TSOutputAlternativeCheckpoint> TSOutputAlternativeStore::capture_checkpoint_alternatives(
        const std::function<bool(const TSOutputHandle &)> &include_source)
    {
        std::vector<TSOutputAlternativeCheckpoint> result;
        const auto capture = [&](const AlternativeKey &key, auto &state) {
            if (include_source && !include_source(state.source)) { return; }
            result.push_back({{state.source, key.requested_schema, {}},
                              capture_adapter_clocks(state.handle(key.source_output).data_view())});
        };
        to_ref_alternatives_.for_each(capture);
        ref_link_alternatives_.for_each(capture);
        interior_from_ref_alternatives_.for_each(capture);
        return result;
    }

    void TSOutputAlternativeStore::restore_checkpoint_alternative(const TSOutputView &original,
        const TSValueTypeMetaData &requested_schema, const TSCheckpointImage &clocks, DateTime time)
    {
        const auto source = reference_source(original, requested_schema);
        static_cast<void>(checkpoint_binding_for(source, requested_schema));
        const auto key = key_for(source, requested_schema);
        if (nullable_alternatives_.find(key) != nullptr ||
            key_adapter_alternatives_.find(key) != nullptr) { return; }
        if (auto *state = to_ref_alternatives_.find(key)) { state->restore_checkpoint(clocks, time); return; }
        if (auto *state = ref_link_alternatives_.find(key)) { state->restore_checkpoint(clocks, time); return; }
        if (auto *state = interior_from_ref_alternatives_.find(key)) { state->restore_checkpoint(clocks, time); return; }
        throw std::logic_error("checkpoint adapter cache entry is missing");
    }

    TimeSeriesReference TSOutputAlternativeStore::peered_reference_as(const TSValueTypeMetaData *target_schema,
                                                                      TSOutputHandle target)
    {
        return TimeSeriesReference::peered_as(target_schema, target);
    }

    const TSOutputHandle &TSOutputAlternativeStore::peered_reference_target(const TimeSeriesReference &reference)
    {
        return reference.target_output();
    }

    TSDataView TSOutputAlternativeStore::child_view_with_parent(const TSDataView &parent,
                                                                const TSDataView &child,
                                                                std::size_t child_id)
    {
        return TSDataView{child.storage_type(), child.data(), parent, child_id};
    }

    TSOutputHandle TSOutputAlternativeStore::to_ref_binding(const AlternativeKey &key,
                                                            const TSOutputView &source,
                                                            const TSValueTypeMetaData &requested_schema)
    {
        auto *state = to_ref_alternatives_.find(key);
        if (state == nullptr)
        {
            std::unique_ptr<ToRefAlternativeState, ToRefAlternativeDelete> inserted{
                new ToRefAlternativeState(requested_schema, source)};
            state = to_ref_alternatives_.insert(key, std::move(inserted)).first;
        }
        else
        {
            if (state->requested_schema != &requested_schema)
            {
                throw std::logic_error("TSOutput to-REF alternative cache key resolved to the wrong requested schema");
            }
            state->rebind(source);
        }
        return state->handle(source.output());
    }

    TSOutputHandle TSOutputAlternativeStore::from_ref_binding(const AlternativeKey &key,
                                                              const TSOutputView &source,
                                                              const TSValueTypeMetaData &requested_schema)
    {
        auto *state = ref_link_alternatives_.find(key);
        if (state == nullptr)
        {
            state = ref_link_alternatives_.insert(key, make_ref_link_alternative(requested_schema, source, true)).first;
        }
        else
        {
            if (state->descriptor.plan.schema.schema() != &requested_schema)
            {
                throw std::logic_error("TSOutput from-REF alternative cache key resolved to the wrong requested schema");
            }
            state->rebind(source);
        }
        return state->handle(source.output());
    }

    TSOutputHandle TSOutputAlternativeStore::from_ref_interior_binding(const AlternativeKey &key,
                                                                       const TSOutputView &source,
                                                                       const TSValueTypeMetaData &requested_schema)
    {
        if (is_empty_fixed_structure_schema(&requested_schema) &&
            is_empty_fixed_structure_schema(source.schema()) &&
            requested_schema.kind == source.schema()->kind)
        {
            auto *state = nullable_alternatives_.find(key);
            if (state == nullptr)
            {
                std::unique_ptr<NullableAlternativeState, NullableAlternativeDelete> inserted{
                    new NullableAlternativeState(
                        requested_schema, source,
                        borrowed_empty_fixed_type_for(source.storage_type(), requested_schema))};
                state = nullable_alternatives_.insert(key, std::move(inserted)).first;
            }
            return state->handle(source.output());
        }
        auto *state = interior_from_ref_alternatives_.find(key);
        if (state == nullptr)
        {
            std::unique_ptr<InteriorFromRefAlternativeState, InteriorFromRefAlternativeDelete> inserted{
                new InteriorFromRefAlternativeState(requested_schema, source)};
            state = interior_from_ref_alternatives_.insert(key, std::move(inserted)).first;
        }
        else
        {
            if (state->requested_schema != &requested_schema)
            {
                throw std::logic_error(
                    "TSOutput interior from-REF alternative cache key resolved to the wrong requested schema");
            }
            state->rebind(source);
        }
        return state->handle(source.output());
    }
}  // namespace hgraph::detail
