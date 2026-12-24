#include "ts_child_delta.h"
#include "list_delta_source.h"
#include "python_ops_families.h"

#include "../../types/time_series/detail/sampled_move.h"
#include "../../types/time_series/detail/ts_input_seams.h"

#include <hgraph/python/bridge_state.h>
#include <hgraph/python/conversion.h>
#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/time_series/ts_data/ops.h>
#include <hgraph/types/value/value.h>

#include <nanobind/nanobind.h>

#include <cstddef>
#include <utility>

/**
 * TS input facades <-> Python (RFC 0035, PR 5): the non-peered TSB / TSL
 * input bindings' endpoint-shape slots and value / delta projections, and
 * the bound target of a target link. Children are reached through their own
 * erased TSDataOps; the binding's shape comes through ``ts_input_seams.h``.
 * Each body keeps the semantics it had beside its facade.
 */
namespace hgraph::python_bridge
{
    namespace
    {
        namespace seams = ts_input_seams;

        [[nodiscard]] nb::object child_value_to_python(TSRoleTypeRef type, const void *memory, ValueForm form)
        {
            if (!type || memory == nullptr) { return nb::none(); }
            return current_value_to_python(*type.ops(), memory, form);
        }

        [[nodiscard]] nb::object child_delta_to_python(const TSDataView &child, DateTime evaluation_time)
        {
            if (!child.valid() || !child.modified(evaluation_time)) { return {}; }
            const auto &ops = child.ops();
            return published_child_delta(ops, child.data(), evaluation_time);
        }

        // -- endpoint shapes -----------------------------------------------------------
        // Each value body is written once for both forms of a current value
        // (RFC 0050); ``Form`` is the form each child is asked for.
        template <ValueForm Form>
        [[nodiscard]] nb::object input_bundle_to_python(const void *context, const void *memory)
        {
            const auto &schema = seams::input_schema(context);
            nb::dict    result;
            for (std::size_t index = 0, count = seams::input_child_count(context); index < count; ++index)
            {
                const auto &field = schema.fields()[index];
                if (field.name == nullptr) { continue; }
                const auto type = seams::input_child_type(context, memory, index);
                const void *child_memory = seams::input_child_memory(context, memory, index);
                auto child = Form == ValueForm::Delta && type && child_memory != nullptr
                                 ? sampled_child_update(*type.ops(), child_memory)
                                 : child_value_to_python(type, child_memory, Form);
                if (!child.is_valid()) { continue; }
                result[nb::str{field.name}] = std::move(child);
            }
            return materialize_tsb_python_value(&schema, std::move(result));
        }

        template <ValueForm Form>
        [[nodiscard]] nb::object input_list_to_python(const void *context, const void *memory)
        {
            if constexpr (Form == ValueForm::Delta) {
                return python_list_snapshot(seams::input_child_count(context), false, [&](std::size_t index) {
                    return child_value_to_python(seams::input_child_type(context, memory, index),
                                                 seams::input_child_memory(context, memory, index), Form);
                });
            }
            nb::list result;
            for (std::size_t index = 0, count = seams::input_child_count(context); index < count; ++index)
            {
                result.append(child_value_to_python(seams::input_child_type(context, memory, index),
                                                    seams::input_child_memory(context, memory, index), Form));
            }
            return nb::tuple(result);
        }

        [[nodiscard]] nb::object input_bundle_delta_to_python(const void *context, const void *memory,
                                                              DateTime evaluation_time)
        {
            const auto &schema = seams::input_schema(context);
            nb::dict    result;
            for (std::size_t index = 0, count = seams::input_child_count(context); index < count; ++index)
            {
                const auto &field = schema.fields()[index];
                if (field.name == nullptr) { continue; }
                auto child_delta = child_delta_to_python(seams::input_child_delta_source(context, memory, index),
                                                         evaluation_time);
                if (child_delta.is_valid()) { result[nb::str{field.name}] = child_delta; }
            }
            return result;
        }

        [[nodiscard]] nb::object input_list_delta_to_python(const void *context, const void *memory,
                                                            DateTime evaluation_time)
        {
            nb::dict result;
            for (std::size_t index = 0, count = seams::input_child_count(context); index < count; ++index)
            {
                auto child_delta = child_delta_to_python(seams::input_child_delta_source(context, memory, index),
                                                         evaluation_time);
                if (child_delta.is_valid()) { result[nb::int_{index}] = child_delta; }
            }
            const auto bundle = ValueView{seams::input_delta_binding(context),memory}.as_bundle();
            return python_list_delta(std::move(result),to_python(bundle.at(0).binding(),memory),nb::none());
        }

        // -- value / delta projections -------------------------------------------------
        // Projection storage is materialised exclusively through its erased
        // owning-type and copy hooks; converting the snapshot keeps ValueOps
        // complete without teaching the caller which endpoint produced it.
        [[nodiscard]] nb::object input_value_projection_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::input_value_binding(context), memory}});
        }

        [[nodiscard]] nb::object input_delta_projection_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::input_delta_binding(context), memory}});
        }

        [[nodiscard]] nb::object input_delta_map_to_python(const void *context, const void *memory) {
            const auto modified = ValueView{seams::input_delta_binding(context), memory}.as_bundle().at(1);
            return to_python(Value{modified});
        }

        [[nodiscard]] nb::object input_delta_key_set_to_python(const void *context, const void *memory)
        {
            nb::set result;
            for (std::size_t index = 0, count = seams::input_child_count(context); index < count; ++index)
            {
                if (seams::input_child_modified(context, memory, index))
                {
                    result.add(nb::int_{seams::input_list_ordinal_key(context, index)});
                }
            }
            return result;
        }

        [[nodiscard]] bool invalid_keyed_output_producer(const TSDataView &producer)
        {
            return !producer.valid() ||
                   (!producer.has_current_value() && producer.last_modified_time() == MIN_DT);
        }

        // -- target links ----------------------------------------------------------------
        [[nodiscard]] nb::object target_link_to_python(const void *context, const void *memory)
        {
            return value_to_python(seams::target_link_target_view(context, memory));
        }

        /** A link's value in the form a delta has is its target's. */
        [[nodiscard]] nb::object target_link_value_as_delta_to_python(const void *context, const void *memory)
        {
            return value_as_delta_to_python(seams::target_link_target_view(context, memory));
        }

        [[nodiscard]] nb::object target_link_delta_to_python(const void *context, const void *memory,
                                                             DateTime evaluation_time)
        {
            auto target = seams::target_link_target_view(context, memory);
            // The containing list can carry a structural edit even when the
            // child itself reads unmodified after losing its last value.
            if (seams::target_link_vacant_edit(context, memory, target, evaluation_time) == seams::VacantEdit::List)
            {
                return to_python(seams::target_link_collection_delta(context, memory, evaluation_time));
            }
            const bool sampled = seams::target_link_sampled(context, memory, evaluation_time);
            // A sampled re-point carries the transition's removals (TS-18,
            // hgraph#1964): the previous owner's key set minus the new
            // owner's is removed, and the newly sampled contents are
            // modified. The base context serves TS, SIGNAL and REF links,
            // whose delta is the observed output's own; the previous
            // owner's key set lives on the link's transition record, not
            // on the new target.
            if (sampled && seams::target_link_transition(context, memory, evaluation_time))
            {
                const auto previous = seams::target_link_previous_target_view(context, memory);
                if (previous.valid() && previous.ops().kind == TSTypeKind::TSD)
                {
                    // The dictionary follower's removed-key reconciliation
                    // (P5, TSDInputView::removed_keys): the previous owner's
                    // key set minus the new owner's. A shared key belongs
                    // only in ``modified``, and a previously published key
                    // whose value is gone still counts as removed.
                    const auto previous_dict = previous.as_dict();
                    const auto prior_keys    = previous_dict.key_set();
                    const auto prior_values  = prior_keys.values();
                    const auto current      = seams::target_link_producer_view(context, memory);
                    const bool current_is_dict = current.valid() && current.ops().kind == TSTypeKind::TSD;
                    nb::set removed;
                    for (const auto key : prior_values)
                    {
                        if (current_is_dict && current.as_dict().contains(key)) { continue; }
                        removed.add(to_python(key));
                    }
                    nb::object whole = value_as_delta_to_python(target);
                    nb::dict   modified;
                    if (nb::isinstance<nb::dict>(whole))
                    {
                        const auto dict = nb::cast<nb::dict>(whole);
                        if (dict.contains(nb::str{"modified"}) && nb::isinstance<nb::dict>(dict[nb::str{"modified"}]))
                        {
                            modified = nb::cast<nb::dict>(dict[nb::str{"modified"}]);
                        }
                    }
                    nb::dict result;
                    result[nb::str{"removed"}]  = std::move(removed);
                    result[nb::str{"modified"}] = std::move(modified);
                    return result;
                }
            }
            // A sampled link's delta is its target's current value, in the
            // form the target gives a delta (RFC 0050). A window has none:
            // the link carries its arrival, as a collection member does
            // (hgraph#2248). A directly bound input keeps its value; its
            // view decides that, not the link.
            if (!sampled) { return delta_value_to_python(target, evaluation_time); }
            // A bundle or list link that moved reports a set or dictionary
            // below it against what the link showed before (TS-15).
            nb::object delta;
            if (seams::target_link_transition(context, memory, evaluation_time))
            {
                delta = sampled_move_delta_to_python(
                    {.current = target.borrowed_ref(),
                     .prior = seams::target_link_previous_target_view(context, memory),
                     .time = evaluation_time});
                if (!delta.is_valid()) { delta = nb::none(); }
            }
            else { delta = value_as_delta_to_python(target); }
            if (delta.is_none() && target.has_current_value()) { return delta_value_to_python(target, evaluation_time); }
            return delta;
        }

        [[nodiscard]] nb::object target_link_dict_delta_to_python(const void *context, const void *memory,
                                                                  DateTime evaluation_time)
        {
            auto target = seams::target_link_target_view(context, memory);
            if (exporting_output_delta() && invalid_keyed_output_producer(target)) { return nb::none(); }
            if (!seams::target_link_transition(context, memory, evaluation_time))
            {
                return delta_value_to_python(target, evaluation_time);
            }
            nb::set removed;
            nb::dict modified;
            for (const auto &key : seams::target_link_removed_keys(context, memory))
            {
                removed.add(to_python(key));
            }
            if (seams::target_link_sampled(context, memory, evaluation_time))
            {
                const auto dict = target.as_dict();
                const auto items = dict.items();
                const detail::SampledMove move{
                    .current = target.borrowed_ref(),
                    .prior = seams::target_link_previous_target_view(context, memory),
                    .time = evaluation_time};
                for (const auto &[key, child] : items)
                {
                    // A sampled window child has no update (TYPE-11).
                    auto sampled = sampled_move_delta_to_python(
                        detail::keyed_child_move(move, key, child.borrowed_ref()));
                    if (sampled.is_valid() && !sampled.is_none()) { modified[to_python(key)] = std::move(sampled); }
                }
            }
            nb::dict result;
            result[nb::str{"removed"}] = std::move(removed);
            result[nb::str{"modified"}] = std::move(modified);
            return result;
        }

        [[nodiscard]] nb::object target_link_key_set_to_python(const void *context, const void *memory)
        {
            return value_to_python(seams::target_link_set_target_view(context, memory));
        }

        [[nodiscard]] nb::object target_link_key_set_value_as_delta_to_python(const void *context, const void *memory)
        {
            return value_as_delta_to_python(seams::target_link_set_target_view(context, memory));
        }

        [[nodiscard]] nb::object target_link_set_delta_to_python(const void *context, const void *memory,
                                                                 DateTime evaluation_time)
        {
            auto target = seams::target_link_set_target_view(context, memory);
            if (exporting_output_delta() && invalid_keyed_output_producer(target)) { return nb::none(); }
            if (!seams::target_link_transition(context, memory, evaluation_time))
            {
                return delta_value_to_python(target, evaluation_time);
            }
            nb::set added;
            nb::set removed;
            for (const auto &key : seams::target_link_added_set_keys(context, memory)) { added.add(to_python(key)); }
            for (const auto &key : seams::target_link_removed_set_keys(context, memory)) { removed.add(to_python(key)); }
            nb::dict result;
            result[nb::str{"added"}] = std::move(added);
            result[nb::str{"removed"}] = std::move(removed);
            return result;
        }

        // -- moved positions -------------------------------------------------------------
        // One body for each shape, whatever the storage: it reads both sides
        // through their erased views, and each child goes back through its own
        // operation in ``sampled_move_delta_to_python`` (TS-15, hgraph#2620).
        [[nodiscard]] nb::set moved_keys(const Range<ValueView> &range)
        {
            nb::set result;
            for (const auto &key : range) { result.add(to_python(key)); }
            return result;
        }

        PyNewRef moved_set_delta_to_python(const detail::SampledMove &move)
        {
            nb::dict result;
            result[nb::str{"added"}]   = moved_keys(detail::moved_in(move));
            result[nb::str{"removed"}] = moved_keys(detail::moved_out(move));
            return give(std::move(result));
        }

        PyNewRef moved_dict_delta_to_python(const detail::SampledMove &move)
        {
            nb::dict   modified;
            const auto dict = move.current.as_dict();
            for (const auto &[key, child] : dict.items())
            {
                auto change = sampled_move_delta_to_python(detail::keyed_child_move(move, key, child.borrowed_ref()));
                if (change.is_valid() && !change.is_none()) { modified[to_python(key)] = std::move(change); }
            }
            nb::dict result;
            result[nb::str{"modified"}] = std::move(modified);
            result[nb::str{"removed"}]  = moved_keys(detail::withdrawn_keys(move));
            return give(std::move(result));
        }

        PyNewRef moved_bundle_delta_to_python(const detail::SampledMove &move)
        {
            const auto *schema = move.current.schema();
            const auto  bundle = move.current.as_bundle();
            nb::dict    result;
            for (std::size_t index = 0; index < bundle.size(); ++index)
            {
                const char *name = schema->fields()[index].name;
                if (name == nullptr || *name == '\0') { continue; }
                auto       child     = bundle.at(index);
                const bool has_value = child.valid() && child.has_current_value();
                auto       change    = sampled_move_delta_to_python(detail::indexed_child_move(move, index, std::move(child)));
                // A field without a value reads None, so the bundle keeps
                // every field its scalar needs. A window is left out.
                if (!change.is_valid())
                {
                    if (has_value) { continue; }
                    change = nb::none();
                }
                result[nb::str{name}] = std::move(change);
            }
            return give(materialize_tsb_python_value(schema, std::move(result)));
        }

        PyNewRef moved_list_delta_to_python(const detail::SampledMove &move)
        {
            const auto list = move.current.as_list();
            return give(python_list_snapshot(list.size(), move.current.schema()->is_unbounded_tsl(), [&](std::size_t index) {
                auto change = sampled_move_delta_to_python(detail::indexed_child_move(move, index, list.at(index)));
                return change.is_valid() ? change : nb::none();
            }));
        }
    }  // namespace

    nb::object sampled_move_delta_to_python(const detail::SampledMove &move)
    {
        const auto &data = move.current;
        if (!data.valid()) { return {}; }
        if (!move.prior.valid() || !detail::contains_keyed(data.schema()))
        {
            return sampled_child_update_or_absent(data);
        }
        if (!data.has_current_value() && !detail::owes_removals(move)) { return {}; }
        return take(data.ops().moved_delta_to_python_impl(move));
    }

    void fill_ts_input_conversions(PythonOps::TSData &section) noexcept
    {
        section.input_bundle_to_python           = &to_python_slot<&input_bundle_to_python<ValueForm::Value>>;
        section.input_bundle_value_as_delta_to_python = &to_python_slot<&input_bundle_to_python<ValueForm::Delta>>;
        section.input_list_value_as_delta_to_python   = &to_python_slot<&input_list_to_python<ValueForm::Delta>>;
        section.target_link_value_as_delta_to_python  = &to_python_slot<&target_link_value_as_delta_to_python>;
        section.input_bundle_delta_to_python     = &ts_delta_to_python_slot<&input_bundle_delta_to_python>;
        section.input_list_to_python             = &to_python_slot<&input_list_to_python<ValueForm::Value>>;
        section.input_list_delta_to_python       = &ts_delta_to_python_slot<&input_list_delta_to_python>;
        section.input_value_projection_to_python = &to_python_slot<&input_value_projection_to_python>;
        section.input_delta_bundle_to_python     = &to_python_slot<&input_delta_projection_to_python>;
        section.input_delta_map_to_python        = &to_python_slot<&input_delta_map_to_python>;
        section.input_delta_key_set_to_python    = &to_python_slot<&input_delta_key_set_to_python>;
        section.target_link_to_python            = &to_python_slot<&target_link_to_python>;
        section.target_link_delta_to_python      = &ts_delta_to_python_slot<&target_link_delta_to_python>;
        section.target_link_dict_delta_to_python = &ts_delta_to_python_slot<&target_link_dict_delta_to_python>;
        section.target_link_key_set_to_python = &to_python_slot<&target_link_key_set_to_python>;
        section.target_link_key_set_value_as_delta_to_python = &to_python_slot<&target_link_key_set_value_as_delta_to_python>;
        section.moved_set_delta_to_python       = &moved_set_delta_to_python;
        section.moved_dict_delta_to_python      = &moved_dict_delta_to_python;
        section.moved_bundle_delta_to_python    = &moved_bundle_delta_to_python;
        section.moved_list_delta_to_python      = &moved_list_delta_to_python;
        section.target_link_set_delta_to_python = &ts_delta_to_python_slot<&target_link_set_delta_to_python>;
    }
}  // namespace hgraph::python_bridge
