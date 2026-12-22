#include "ts_child_delta.h"
#include "python_ops_families.h"
#include "list_delta_source.h"
#include <hgraph/types/time_series/ts_data/base_view.h>

#include "../../types/metadata/detail/ts_data_seams.h"

#include <hgraph/python/bridge_state.h>
#include <hgraph/python/conversion.h>
#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/time_series/ts_data/map_key_set_projection.h>
#include <hgraph/types/time_series/ts_data/ops.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/util/scope.h>

#include <fmt/format.h>
#include <nanobind/nanobind.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

/**
 * TSData <-> Python for the structured strategies (RFC 0035, PR 4b): fixed
 * TSB / TSL, dynamic TSL, slot-backed TSS / TSD and the TSD proxy. Children
 * are reached through their own erased TSDataOps; the strategies' private
 * shapes and mutation protocols come through ``ts_data_seams.h``. Each body
 * keeps the semantics it had beside its storage.
 */
namespace hgraph::python_bridge
{
    namespace
    {
        namespace seams = ts_data_seams;

        constexpr std::size_t no_child = std::numeric_limits<std::size_t>::max();

        [[nodiscard]] nb::object projected_dict_child_delta(const TSDataView &child, DateTime evaluation_time)
        {
            const auto &ops = child.ops();
            if (ops.kind != TSTypeKind::TSW) { return published_child_delta(ops, child.data(), evaluation_time); }

            // The modified map already selected arrivals and explicit clears.
            // A sampled link can export held history through its Python delta.
            const auto arrival = child.delta_value(evaluation_time);
            return arrival.has_value() ? to_python(arrival) : nb::none();
        }

        // -- shared Python-shape helpers ----------------------------------------------
        [[nodiscard]] bool is_python_sequence(nb::handle source)
        {
            nb::object object = nb::borrow<nb::object>(source);
            return nb::isinstance<nb::list>(object) || nb::isinstance<nb::tuple>(object);
        }

        [[nodiscard]] bool python_has_items(nb::handle source)
        {
            nb::object object = nb::borrow<nb::object>(source);
            return nb::isinstance<nb::dict>(object) || nb::hasattr(object, "items");
        }

        /** An ``items`` attribute alone makes no mapping: the class of a
            ``CompoundScalar`` may name a field or a method so. */
        [[nodiscard]] bool python_is_mapping(nb::handle source)
        {
            return nb::isinstance<nb::dict>(source) ||
                   (nb::hasattr(source, "items") &&
                    nb::isinstance(source, nb::module_::import_("collections.abc").attr("Mapping")));
        }

        template <typename Visitor>
        void for_each_python_mapping_item(nb::handle source, const char *what, Visitor visitor)
        {
            if (!python_has_items(source)) { throw std::invalid_argument(std::string{what} + " expects a Python mapping"); }
            nb::object   object = nb::borrow<nb::object>(source);
            nb::object   items  = object.attr("items")();
            nb::iterator it     = nb::iter(items);
            while (it != nb::iterator::sentinel())
            {
                nb::tuple pair = nb::cast<nb::tuple>(*it);
                if (pair.size() != 2) { throw std::invalid_argument(std::string{what} + " items() must yield key/value pairs"); }
                visitor(nb::borrow<nb::object>(pair[0]), nb::borrow<nb::object>(pair[1]));
                ++it;
            }
        }

        template <typename Visitor>
        void for_each_python_iterable(nb::handle source, const char *what, Visitor visitor)
        {
            if (source.is_none()) { return; }
            nb::object   object = nb::borrow<nb::object>(source);
            nb::iterator it     = nb::iter(object);
            while (it != nb::iterator::sentinel())
            {
                nb::handle item = *it;
                if (item.is_none()) { throw std::invalid_argument(std::string{what} + " does not allow None elements"); }
                visitor(item);
                ++it;
            }
        }

        [[nodiscard]] bool python_named_field(nb::handle source, const char *name, nb::object &out)
        {
            nb::object object = nb::borrow<nb::object>(source);
            if (nb::isinstance<nb::dict>(object))
            {
                nb::dict map = nb::cast<nb::dict>(object);
                nb::str  key{name};
                if (!map.contains(key)) { return false; }
                out = map[key];
                return true;
            }
            if (nb::hasattr(object, name))
            {
                out = nb::getattr(object, name);
                return true;
            }
            return false;
        }

        [[nodiscard]] Value value_from_python(const ValueTypeRef &binding, nb::handle source, const char *what)
        {
            if (source.is_none()) { throw std::invalid_argument(std::string{what} + " requires a non-None value"); }
            // Convert through the allocated destination's own (owning) binding.
            Value value{binding};
            from_python(value.binding(), const_cast<void *>(value.view().data()), source);
            return value;
        }

        /** A child strategy's Python import, then the tracking record and parent bookkeeping the
            structured parent owes for it. */
        [[nodiscard]] bool import_child(const TSDataOps &ops, void *child, nb::handle source, DateTime modified_time,
                                        const char *what)
        {
            if (!ops.from_python_impl(ops.context, child, borrow(source), modified_time)) { return false; }
            auto *tracking = ops.mutable_tracking_impl(ops.context, child);
            if (tracking == nullptr) { throw std::logic_error(std::string{what} + " child has no tracking record"); }
            if (!tracking->record_modified(modified_time))
            {
                throw std::logic_error(std::string{what} + " child reported a duplicate Python update modification");
            }
            return true;
        }

        void require_source(const void *memory, nb::handle source, DateTime modified_time, const char *what)
        {
            if (memory == nullptr) { throw std::logic_error(std::string{what} + " requires live storage"); }
            if (source.is_none()) { throw std::invalid_argument(std::string{what} + " requires a non-None source"); }
            if (modified_time == MIN_DT)
            {
                throw std::invalid_argument(std::string{what} + " requires a concrete evaluation time");
            }
        }

        // -- fixed TSB / TSL ---------------------------------------------------------------
        [[nodiscard]] nb::object fixed_value_to_python(const void *context, const void *memory)
        {
            // This is a VALUE projection, not the TSData Python surface.
            // Materialise through the erased owning-type/copy contract so a
            // projected child never needs ad-hoc recursive shape knowledge.
            return to_python(Value{ValueView{seams::fixed_layout(context).value_binding, memory}});
        }

        [[nodiscard]] nb::object fixed_delta_bundle_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::fixed_layout(context).delta_binding, memory}});
        }

        [[nodiscard]] nb::object fixed_delta_map_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::fixed_modified_map_binding(context), memory}});
        }

        [[nodiscard]] nb::object fixed_delta_key_set_to_python(const void *context, const void *memory)
        {
            nb::set result;
            for (std::size_t index = 0; index < seams::fixed_element_count(context); ++index)
            {
                if (!seams::fixed_child_modified_for_parent_time(context, memory, index)) { continue; }
                result.add(nb::int_{seams::fixed_ordinal_key(context, index)});
            }
            return result;
        }

        // Python TimeSeries.value is a TSData operation. Recurse through each
        // child's TSDataOps so nested TSL/TSD/TSB representations retain
        // their own public Python semantics. The TSB and TSL bodies are
        // distinct provider entries the factory selects once (no kind switch).
        //
        // Each body is written once for both forms of a current value
        // (RFC 0050): the value, and the value as a delta of it reads, which
        // a sampled rebind gives. ``Form`` is the form each child is asked
        // for, so the form holds all the way down.
        [[nodiscard]] nb::object fixed_child_value_to_python(const void *context, const void *memory, std::size_t index,
                                                             ValueForm form)
        {
            return current_value_to_python(seams::fixed_element_type(context, index).ops_ref(),
                                           seams::fixed_child_data(context, memory, index), form);
        }

        template <ValueForm Form>
        [[nodiscard]] nb::object fixed_bundle_to_python(const void *context, const void *memory)
        {
            const auto &schema = seams::fixed_schema(context);
            nb::dict    result;
            for (std::size_t index = 0, count = seams::fixed_element_count(context); index < count; ++index)
            {
                const char *name = schema.fields()[index].name;
                if (name == nullptr || *name == '\0') { continue; }
                if constexpr (Form == ValueForm::Delta)
                {
                    auto child = sampled_child_update(seams::fixed_element_type(context, index).ops_ref(),
                                                      seams::fixed_child_data(context, memory, index));
                    if (!child.is_valid()) { continue; }
                    result[nb::str{name}] = std::move(child);
                }
                else { result[nb::str{name}] = fixed_child_value_to_python(context, memory, index, Form); }
            }
            return materialize_tsb_python_value(&schema, std::move(result));
        }

        template <ValueForm Form>
        [[nodiscard]] nb::object fixed_list_to_python(const void *context, const void *memory)
        {
            if constexpr (Form == ValueForm::Delta) {
                return python_list_snapshot(seams::fixed_element_count(context), false, [&](std::size_t index) {
                    return fixed_child_value_to_python(context, memory, index, Form);
                });
            }
            nb::list result;
            for (std::size_t index = 0, count = seams::fixed_element_count(context); index < count; ++index)
            {
                result.append(fixed_child_value_to_python(context, memory, index, Form));
            }
            return nb::tuple(result);
        }

        /** The child's public delta for this cycle, or an absent handle when it did not tick. */
        [[nodiscard]] nb::object fixed_child_delta_to_python(const void *context, const void *memory, std::size_t index,
                                                             DateTime evaluation_time)
        {
            if (!seams::fixed_child_modified_for_parent_time(context, memory, index)) { return {}; }
            const auto &ops   = seams::fixed_element_type(context, index).ops_ref();
            const auto *child = seams::fixed_child_data(context, memory, index);
            return published_child_delta(ops, child, evaluation_time);
        }

        [[nodiscard]] nb::object fixed_bundle_delta_to_python(const void *context, const void *memory,
                                                              DateTime evaluation_time)
        {
            if (seams::fixed_tracking(context, memory).last_modified_time != evaluation_time) { return nb::none(); }
            const auto &schema = seams::fixed_schema(context);
            nb::dict    result;
            for (std::size_t index = 0, count = seams::fixed_element_count(context); index < count; ++index)
            {
                const char *name = schema.fields()[index].name;
                if (name == nullptr || *name == '\0') { continue; }
                nb::object value = fixed_child_delta_to_python(context, memory, index, evaluation_time);
                if (value.is_valid()) { result[nb::str{name}] = std::move(value); }
            }
            return result;
        }

        [[nodiscard]] nb::object fixed_list_delta_to_python(const void *context, const void *memory,
                                                            DateTime evaluation_time)
        {
            if (seams::fixed_tracking(context, memory).last_modified_time != evaluation_time) { return nb::none(); }
            nb::dict result;
            for (std::size_t index = 0, count = seams::fixed_element_count(context); index < count; ++index)
            {
                nb::object value = fixed_child_delta_to_python(context, memory, index, evaluation_time);
                if (value.is_valid()) { result[nb::int_{index}] = std::move(value); }
            }
            const auto bundle = ValueView{seams::fixed_layout(context).delta_binding,memory}.as_bundle();
            return python_list_delta(std::move(result),to_python(bundle.at(0).binding(),memory),nb::none());
        }

        [[nodiscard]] std::size_t fixed_field_index_by_name(const void *context, std::string_view name) noexcept
        {
            const auto &schema = seams::fixed_schema(context);
            for (std::size_t index = 0; index < seams::fixed_element_count(context); ++index)
            {
                const char *field_name = schema.fields()[index].name;
                if (field_name != nullptr && name == field_name) { return index; }
            }
            return no_child;
        }

        [[nodiscard]] bool fixed_child_update_from_python(const void *context, void *memory, std::size_t index,
                                                          nb::handle source, DateTime modified_time)
        {
            if (source.is_none()) { return false; }
            const auto &ops = seams::fixed_element_type(context, index).ops_ref();
            return import_child(ops, seams::fixed_mutable_child_data(context, memory, index), source, modified_time,
                                "fixed TSData");
        }

        [[nodiscard]] bool fixed_from_python_sequence(const void *context, void *memory, nb::handle source,
                                                      DateTime modified_time, const char *what)
        {
            if (!is_python_sequence(source)) { throw std::invalid_argument(std::string{what} + " expects a Python list or tuple"); }

            nb::object   object   = nb::borrow<nb::object>(source);
            nb::sequence sequence = nb::cast<nb::sequence>(object);
            const auto   count    = static_cast<std::size_t>(nb::len(sequence));
            if (count != seams::fixed_element_count(context))
            {
                throw std::invalid_argument(
                    fmt::format("{} expects {} elements, got {}", what, seams::fixed_element_count(context), count));
            }

            bool touched = false;
            for (std::size_t index = 0; index < count; ++index)
            {
                nb::object child_source = sequence[index];
                touched |= fixed_child_update_from_python(context, memory, index, child_source, modified_time);
            }
            return touched;
        }

        [[nodiscard]] bool fixed_from_python_bundle(const void *context, void *memory, nb::handle source,
                                                    DateTime modified_time)
        {
            nb::object object = nb::borrow<nb::object>(source);
            if (python_is_mapping(source))
            {
                bool touched = false;
                for_each_python_mapping_item(source, "TSB from_python", [&](nb::handle key, nb::handle value) {
                    const auto field = nb::cast<std::string>(key);
                    const auto index = fixed_field_index_by_name(context, field);
                    if (index == no_child) { throw std::invalid_argument(fmt::format("TSB from_python unknown field '{}'", field)); }
                    touched |= fixed_child_update_from_python(context, memory, index, value, modified_time);
                });
                return touched;
            }

            if (is_python_sequence(source))
            {
                return fixed_from_python_sequence(context, memory, source, modified_time, "TSB from_python");
            }

            const auto &schema    = seams::fixed_schema(context);
            bool        saw_field = false;
            bool        touched   = false;
            for (std::size_t index = 0; index < seams::fixed_element_count(context); ++index)
            {
                const char *name = schema.fields()[index].name;
                if (name == nullptr || *name == '\0')
                {
                    throw std::invalid_argument("TSB from_python has an unnamed field and cannot load attributes");
                }
                if (!nb::hasattr(object, name)) { continue; }
                saw_field               = true;
                nb::object child_source = nb::getattr(object, name);
                touched |= fixed_child_update_from_python(context, memory, index, child_source, modified_time);
            }
            if (!saw_field) { throw std::invalid_argument("TSB from_python expects a mapping, sequence, or field attributes"); }
            return touched;
        }

        [[nodiscard]] bool fixed_bundle_from_python(const void *context, void *memory, nb::handle source,
                                                    DateTime modified_time)
        {
            require_source(memory, source, modified_time, "fixed TSData from_python");
            // A child can cancel its earlier write and rewind this parent.
            // Decide whether to publish only after importing all siblings.
            const bool touched = fixed_from_python_bundle(context, memory, source, modified_time);
            return touched && seams::fixed_tracking(context, memory).last_modified_time != modified_time;
        }

        [[nodiscard]] bool fixed_list_from_python(const void *context, void *memory, nb::handle source,
                                                  DateTime modified_time)
        {
            require_source(memory, source, modified_time, "fixed TSData from_python");
            const auto count = seams::fixed_element_count(context);
            if (is_python_sequence(source) && nb::len(source) != count)
                throw std::invalid_argument("fixed TSL replacement has the wrong length");
            const ListDeltaSource delta{source, false, count};
            const bool            was_valid = seams::fixed_tracking(context, memory).last_modified_time != MIN_DT;
            bool                  touched   = false;
            for (auto key : delta.removed) {
                const auto i = nb::cast<std::size_t>(key);
                TSDataView child{seams::fixed_element_type(context, i), seams::fixed_mutable_child_data(context, memory, i)};
                static_cast<void>(child.begin_mutation(modified_time).invalidate());
            }
            for (auto [key, item] : delta.modified)
                touched |= fixed_child_update_from_python(context, memory, nb::cast<std::size_t>(key), item, modified_time);
            if (count == 0 && !was_valid) { touched = true; }
            return touched && seams::fixed_tracking(context, memory).last_modified_time != modified_time;
        }

        // -- dynamic TSL ---------------------------------------------------------------------
        [[nodiscard]] nb::object dynamic_value_projection_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::dynamic_layout(context).value_binding, memory}});
        }

        [[nodiscard]] nb::object dynamic_delta_projection_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::dynamic_modified_map_binding(context), memory}});
        }

        [[nodiscard]] nb::object dynamic_delta_key_set_projection_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::dynamic_delta_key_set_binding(context), memory}});
        }

        [[nodiscard]] nb::object dynamic_removed_set_projection_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::dynamic_removed_set_binding(context), memory}});
        }

        [[nodiscard]] nb::object dynamic_delta_bundle_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::dynamic_layout(context).delta_binding,memory}});
        }

        /** Dynamic TSL Python export is a TSData strategy. It deliberately
            recurses through child TSDataOps; the public facade must never
            infer this representation from TSTypeKind. */
        template <ValueForm Form>
        [[nodiscard]] nb::object dynamic_to_python(const void *context, const void *memory)
        {
            const auto &ops = seams::dynamic_element_type(context).ops_ref();
            if constexpr (Form == ValueForm::Delta) {
                return python_list_snapshot(seams::dynamic_size(memory), true, [&](std::size_t index) {
                    return current_value_to_python(ops, seams::dynamic_child_memory(memory, index), Form);
                });
            }
            nb::list    result;
            for (std::size_t index = 0; index < seams::dynamic_size(memory); ++index)
            {
                result.append(current_value_to_python(ops, seams::dynamic_child_memory(memory, index), Form));
            }
            return nb::tuple(result);
        }

        [[nodiscard]] nb::object dynamic_delta_to_python(const void *context, const void *memory, DateTime evaluation_time)
        {
            if (seams::dynamic_tracking(memory).last_modified_time != evaluation_time) { return nb::none(); }
            const auto &ops = seams::dynamic_element_type(context).ops_ref();
            nb::dict    modified;
            for (std::size_t ordinal = 0; ordinal < seams::dynamic_modified_index_count(memory); ++ordinal)
            {
                const auto  index = seams::dynamic_modified_index_at(memory, ordinal);
                const auto *child = seams::dynamic_child_memory(memory, index);
                if (ops.tracking_impl(ops.context,child)->last_modified_time != evaluation_time) continue;
                nb::object  value = published_child_delta(ops, child, evaluation_time);
                if (value.is_valid()) { modified[nb::int_{index}] = std::move(value); }
            }
            const auto bundle = ValueView{seams::dynamic_layout(context).delta_binding, memory}.as_bundle();
            auto       length = bundle.element_valid(2) ? nb::object(nb::int_(bundle.at(2).checked_as<Int>())) : nb::none();
            return python_list_delta(std::move(modified), to_python(seams::dynamic_removed_set_binding(context), memory),
                                     std::move(length));
        }

        [[nodiscard]] bool dynamic_from_python(const void *context, void *memory, nb::handle source, DateTime modified_time)
        {
            require_source(memory, source, modified_time, "dynamic TSL from_python");
            const auto &ops = seams::dynamic_element_type(context).ops_ref();
            bool touched = false;

            const auto update = [&](std::size_t index, nb::handle item) {
                seams::dynamic_ensure_size(context, memory, index + 1, modified_time);
                void *child = seams::dynamic_mutable_child_memory(memory, index);
                if (!ops.from_python_impl(ops.context, child, borrow(item), modified_time)) { return; }
                auto *tracking = ops.mutable_tracking_impl(ops.context, child);
                if (tracking == nullptr || !tracking->record_modified(modified_time))
                {
                    throw std::logic_error("dynamic TSL child reported an invalid modification");
                }
                seams::dynamic_record_child_modified(memory, index, modified_time);
                touched = true;
            };

            const ListDeltaSource delta{source,true,0};
            if (delta.size && *delta.size != seams::dynamic_size(memory)) {
                seams::dynamic_resize(context,memory,*delta.size,modified_time);
                touched = true;
            }
            for (auto key : delta.removed) {
                const auto i = nb::cast<std::size_t>(key);
                if (i < seams::dynamic_size(memory)) {
                    TSDataView child{seams::dynamic_element_type(context), seams::dynamic_mutable_child_memory(memory, i)};
                    static_cast<void>(child.begin_mutation(modified_time).invalidate());
                }
            }
            for (auto [key,item] : delta.modified) update(nb::cast<std::size_t>(key),item);
            return touched && seams::dynamic_tracking(memory).last_modified_time != modified_time;
        }

        // -- slot-backed TSS -----------------------------------------------------------------
        [[nodiscard]] nb::object tss_to_python(const void *context, const void *memory)
        {
            return to_python(seams::tss_layout(context).value_binding, memory);
        }

        [[nodiscard]] nb::object tss_delta_to_python(const void *context, const void *memory, DateTime evaluation_time)
        {
            if (seams::tss_tracking(context, memory).last_modified_time != evaluation_time) { return nb::none(); }
            return to_python(seams::tss_layout(context).delta_binding, memory);
        }

        [[nodiscard]] bool tss_from_python(const void *context, void *memory, nb::handle source, DateTime modified_time)
        {
            require_source(memory, source, modified_time, "TSS from_python");
            const auto key_binding = seams::tss_layout(context).key_binding;

            nb::object added;
            nb::object removed;
            const bool has_added   = python_named_field(source, "added", added);
            const bool has_removed = python_named_field(source, "removed", removed);
            if (has_added || has_removed)
            {
                if (has_added && !added.is_none())
                {
                    for_each_python_iterable(added, "TSS added update", [&](nb::handle item) {
                        Value key = value_from_python(key_binding, item, "TSS added update");
                        seams::tss_insert_key(memory, key.view(), modified_time);
                    });
                }
                if (has_removed && !removed.is_none())
                {
                    for_each_python_iterable(removed, "TSS removed update", [&](nb::handle item) {
                        Value key = value_from_python(key_binding, item, "TSS removed update");
                        seams::tss_remove_key(memory, key.view(), modified_time);
                    });
                }
                return seams::tss_finish_import(memory, modified_time);
            }

            nb::object object = nb::borrow<nb::object>(source);
            if (!nb::isinstance<nb::set>(object) && !nb::isinstance<nb::frozenset>(object) &&
                !nb::isinstance<nb::list>(object) && !nb::isinstance<nb::tuple>(object))
            {
                throw std::invalid_argument("TSS from_python expects a Python set, frozenset, list, or tuple");
            }

            std::vector<Value> replacement;
            if (nb::hasattr(object, "__len__")) { replacement.reserve(static_cast<std::size_t>(nb::len(object))); }
            for_each_python_iterable(source, "TSS value", [&](nb::handle item) {
                replacement.push_back(value_from_python(key_binding, item, "TSS value"));
            });

            for (const auto &key : replacement) { seams::tss_insert_key(memory, key.view(), modified_time); }

            // One set of the keys to keep, asked once per live key: searching
            // ``replacement`` per live key is quadratic in the size of the set.
            BorrowedValueSet wanted;
            wanted.reserve(replacement.size());
            for (const auto &key : replacement) { wanted.insert(&key); }
            std::vector<Value> removals;
            for (const auto key : seams::tss_keys(context, memory, seams::SetSurface::live))
            {
                if (wanted.find(key) == wanted.end()) { removals.emplace_back(key); }
            }
            for (const auto &key : removals) { seams::tss_remove_key(memory, key.view(), modified_time); }
            return seams::tss_finish_import(memory, modified_time);
        }

        template <seams::SetSurface Surface>
        [[nodiscard]] nb::object tss_set_to_python(const void *context, const void *memory)
        {
            const auto &ops = seams::tss_layout(context).key_binding.ops_ref();
            nb::set     result;
            for (const auto key : seams::tss_keys(context, memory, Surface)) { result.add(to_python(ops, key.data())); }
            return result;
        }

        // A set's value in the form its delta has (RFC 0050): every member
        // added and none removed, the dictionary ``tss_delta_bundle_to_python``
        // gives and the shaper turns into a SetDelta. It matches the C++
        // capture of the same state (``capture_current_data_delta``), so a set
        // child of a sampled collection delta reads ``.added`` / ``.removed``
        // (hgraph#2152).
        [[nodiscard]] nb::object set_value_as_delta(nb::object members)
        {
            nb::dict result;
            result[nb::str{"added"}]   = std::move(members);
            result[nb::str{"removed"}] = nb::set{};
            return result;
        }

        [[nodiscard]] nb::object tss_value_as_delta_to_python(const void *context, const void *memory)
        {
            return set_value_as_delta(tss_to_python(context, memory));
        }

        [[nodiscard]] nb::object tss_delta_bundle_to_python(const void *context, const void *memory)
        {
            nb::dict result;
            result[nb::str{"added"}]   = to_python(seams::tss_added_set_binding(context), memory);
            result[nb::str{"removed"}] = to_python(seams::tss_removed_set_binding(context), memory);
            return result;
        }

        // -- slot-backed TSD -----------------------------------------------------------------
        template <ValueForm Form>
        [[nodiscard]] nb::object tsd_to_python(const void *context, const void *memory)
        {
            const auto &layout    = seams::tsd_layout(context);
            const auto &key_ops   = layout.key_binding.ops_ref();
            const auto &child_ops = layout.element_type.ops_ref();
            nb::dict    result;
            for (std::size_t slot = 0; slot < seams::tsd_slot_capacity(memory); ++slot)
            {
                if (!seams::tsd_slot_in_surface(memory, slot, seams::MapSurface::live)) { continue; }
                const void *child_memory = seams::tsd_child_at_slot(memory, slot);
                auto child = Form == ValueForm::Delta ? sampled_child_update(child_ops, child_memory)
                                                      : current_value_to_python(child_ops, child_memory, Form);
                if (!child.is_valid()) { continue; }
                result[to_python(key_ops, seams::tsd_key_at_slot(memory, slot))] = std::move(child);
            }
            if constexpr (Form == ValueForm::Delta) {
                nb::dict delta;
                delta["modified"] = std::move(result);
                delta["removed"]  = nb::set();
                return delta;
            }
            return result;
        }

        [[nodiscard]] nb::object tsd_delta_to_python(const void *context, const void *memory, DateTime evaluation_time)
        {
            if (seams::tsd_tracking(memory).last_modified_time != evaluation_time) { return nb::none(); }
            const auto &layout    = seams::tsd_layout(context);
            const auto &key_ops   = layout.key_binding.ops_ref();
            const auto &child_ops = layout.element_type.ops_ref();
            nb::dict    modified;
            for (std::size_t slot = 0; slot < seams::tsd_slot_capacity(memory); ++slot)
            {
                if (!seams::tsd_slot_in_surface(memory, slot, seams::MapSurface::modified)) { continue; }
                const auto *child = seams::tsd_child_at_slot(memory, slot);
                nb::object  delta = published_child_delta(child_ops, child, evaluation_time);
                if (delta.is_valid()) { modified[to_python(key_ops, seams::tsd_key_at_slot(memory, slot))] = std::move(delta); }
            }
            nb::dict result;
            result[nb::str{"removed"}]  = to_python(seams::tsd_removed_set_binding(context), memory);
            result[nb::str{"modified"}] = std::move(modified);
            return result;
        }

        [[nodiscard]] bool tsd_from_python(const void *context, void *memory, nb::handle source, DateTime modified_time)
        {
            require_source(memory, source, modified_time, "TSD from_python");
            if (!python_has_items(source)) { throw std::invalid_argument("TSD from_python expects a Python mapping"); }
            const auto &layout    = seams::tsd_layout(context);
            const auto &child_ops = layout.element_type.ops_ref();

            nb::object removed;
            nb::object modified;
            const bool has_removed  = python_named_field(source, "removed", removed);
            const bool has_modified = python_named_field(source, "modified", modified);
            if (has_removed || has_modified)
            {
                if (has_removed && !removed.is_none())
                {
                    for_each_python_iterable(removed, "TSD removed update", [&](nb::handle item) {
                        Value key = value_from_python(layout.key_binding, item, "TSD removed update");
                        seams::tsd_remove_key(memory, key.view(), modified_time);
                    });
                }

                if (has_modified && !modified.is_none())
                {
                    for_each_python_mapping_item(modified, "TSD modified update",
                                                 [&](nb::handle key_source, nb::handle value_source) {
                        if (value_source.is_none()) { return; }

                        Value      key    = value_from_python(layout.key_binding, key_source, "TSD modified update key");
                        const auto result = seams::tsd_insert_key(memory, key.view(), modified_time);

                        auto rollback_insert = make_scope_exit<true>([&] {
                            if (result.changed) { seams::tsd_remove_key(memory, key.view(), modified_time); }
                        });

                        void *child_memory = seams::tsd_child_memory_for_write(memory, result.slot);
                        if (!import_child(child_ops, child_memory, value_source, modified_time, "TSD")) { return; }
                        seams::tsd_record_child_modified(memory, result.slot, modified_time);
                        rollback_insert.release();
                    });
                }
                return seams::tsd_finish_import(memory, modified_time);
            }

            std::vector<std::pair<Value, nb::object>> entries;
            for_each_python_mapping_item(source, "TSD value", [&](nb::handle key_source, nb::handle value_source) {
                if (value_source.is_none()) { throw std::invalid_argument("TSD from_python does not allow None child values"); }
                entries.emplace_back(value_from_python(layout.key_binding, key_source, "TSD value key"),
                                     nb::borrow<nb::object>(value_source));
            });

            static_cast<void>(seams::tsd_touch(memory, modified_time));
            for (const auto &[key, value_source] : entries)
            {
                const auto result       = seams::tsd_insert_key(memory, key.view(), modified_time);
                void      *child_memory = seams::tsd_child_memory_for_write(memory, result.slot);
                if (import_child(child_ops, child_memory, value_source, modified_time, "TSD"))
                {
                    seams::tsd_record_child_modified(memory, result.slot, modified_time);
                }
            }

            // See tss_from_python: one set of the keys to keep, not a search
            // of ``entries`` per live key.
            BorrowedValueSet wanted;
            wanted.reserve(entries.size());
            for (const auto &entry : entries) { wanted.insert(&entry.first); }
            std::vector<Value> removals;
            for (const auto key : seams::tsd_keys(context, memory, seams::SetSurface::live))
            {
                if (wanted.find(key) == wanted.end()) { removals.emplace_back(key); }
            }
            for (const auto &key : removals) { seams::tsd_remove_key(memory, key.view(), modified_time); }
            return seams::tsd_finish_import(memory, modified_time);
        }

        template <seams::MapSurface Surface>
        [[nodiscard]] nb::object tsd_map_to_python(const void *context, const void *memory)
        {
            const auto &key_ops       = seams::tsd_layout(context).key_binding.ops_ref();
            const auto  value_binding = seams::tsd_map_value_binding(context, memory, Surface);
            const auto &value_ops     = value_binding.ops_ref();
            nb::dict    result;
            for (const auto [key, value] : seams::tsd_map_items(context, memory, Surface))
            {
                result[to_python(key_ops, key.data())] = value.valid() ? to_python(value_ops, value.data()) : nb::none();
            }
            return result;
        }

        [[nodiscard]] nb::object tsd_map_key_set_to_python(const void *context, const void *memory)
        {
            const auto &ops = seams::tsd_layout(context).key_binding.ops_ref();
            nb::set     result;
            for (const auto key : seams::tsd_keys(context, memory, seams::SetSurface::live)) { result.add(to_python(ops, key.data())); }
            return result;
        }

        [[nodiscard]] nb::object map_key_set_projection_to_python(const void *context, const void *memory)
        {
            const auto &map = static_cast<const MapKeySetProjection *>(context)->map_ops();
            nb::set     result;
            for (const auto key : map.make_keys_range(map.context, memory)) { result.add(to_python(key.binding(), key.data())); }
            return result;
        }

        [[nodiscard]] nb::object tsd_dict_delta_to_python(const void *context, const void *memory)
        {
            nb::dict result;
            result[nb::str{"removed"}]  = to_python(seams::tsd_removed_set_binding(context), memory);
            result[nb::str{"modified"}] = to_python(seams::tsd_modified_map_binding(context), memory);
            return result;
        }

        // -- the TSD proxy ---------------------------------------------------------------------
        [[nodiscard]] nb::object proxy_delta_projection_to_python(const void *context, const void *memory)
        {
            return to_python(Value{ValueView{seams::proxy_layout(context).delta_binding, memory}});
        }

        [[nodiscard]] nb::object proxy_frozenset(const Range<ValueView> &keys)
        {
            nb::list items;
            for (const auto key : keys) { items.append(to_python(key.binding(), key.data())); }
            return nb::steal(PyFrozenSet_New(items.ptr()));
        }

        template <seams::SetSurface Surface>
        [[nodiscard]] nb::object proxy_set_to_python(const void *context, const void *memory)
        {
            return proxy_frozenset(seams::proxy_keys<Surface>(context, memory));
        }

        [[nodiscard]] nb::object proxy_key_set_to_python(const void *context, const void *memory)
        {
            nb::set result;
            for (const auto key : seams::proxy_keys<seams::SetSurface::live>(context, memory))
            {
                result.add(to_python(key.binding(), key.data()));
            }
            return result;
        }

        [[nodiscard]] nb::object proxy_key_set_value_as_delta_to_python(const void *context, const void *memory)
        {
            return set_value_as_delta(proxy_key_set_to_python(context, memory));
        }

        [[nodiscard]] nb::object proxy_key_set_delta_to_python(const void *context, const void *memory,
                                                               DateTime evaluation_time)
        {
            if (seams::proxy_key_set_tracking(memory).last_modified_time != evaluation_time) { return nb::none(); }
            nb::dict result;
            result[nb::str{"added"}]   = proxy_frozenset(seams::proxy_membership_keys<seams::SetSurface::added>(context, memory));
            result[nb::str{"removed"}] = proxy_frozenset(seams::proxy_membership_keys<seams::SetSurface::removed>(context, memory));
            return result;
        }

        /** TSDProxy is a concrete TSData representation. Python export
            therefore lives here and follows each child through its own
            erased TSDataOps instead of leaking proxy layout to a facade. */
        template <ValueForm Form>
        [[nodiscard]] nb::object proxy_dict_to_python(const void *context, const void *memory)
        {
            const auto &child_ops = seams::proxy_layout(context).element_type.ops_ref();
            nb::dict    result;
            for (std::size_t slot = 0; slot < seams::proxy_slot_capacity(memory); ++slot)
            {
                if (!seams::proxy_slot_live(memory, slot) || !seams::proxy_has_child(memory, slot)) { continue; }
                const void *child_memory = seams::proxy_child_at_slot(memory, slot);
                auto child = Form == ValueForm::Delta ? sampled_child_update(child_ops, child_memory)
                                                      : current_value_to_python(child_ops, child_memory, Form);
                if (!child.is_valid()) { continue; }
                const auto key = seams::proxy_key_at_slot(memory, slot);
                result[to_python(key.binding(), key.data())] = std::move(child);
            }
            if constexpr (Form == ValueForm::Delta) {
                nb::dict delta;
                delta["modified"] = std::move(result);
                delta["removed"]  = nb::set();
                return delta;
            }
            return result;
        }

        [[nodiscard]] nb::object proxy_dict_delta_to_python(const void *context, const void *memory, DateTime evaluation_time)
        {
            if (seams::proxy_tracking(memory).last_modified_time != evaluation_time) { return nb::none(); }
            const auto child_type = seams::proxy_layout(context).element_type;
            nb::dict    modified;
            for (auto slot = seams::proxy_next_map_slot<seams::ProxyMapSurface::modified>(context, memory, 0);
                 slot < seams::proxy_slot_capacity(memory);
                 slot = seams::proxy_next_map_slot<seams::ProxyMapSurface::modified>(context, memory, slot + 1))
            {
                if (!seams::proxy_slot_in_map_surface<seams::ProxyMapSurface::modified>(context, memory, slot)) { continue; }
                const auto key = seams::proxy_key_at_slot(memory, slot);
                const TSDataView child{child_type, seams::proxy_child_at_slot(memory, slot)};
                nb::object delta = projected_dict_child_delta(child, evaluation_time);
                if (delta.is_valid()) { modified[to_python(key.binding(), key.data())] = std::move(delta); }
            }
            nb::dict result;
            result[nb::str{"removed"}]  = proxy_set_to_python<seams::SetSurface::removed>(context, memory);
            result[nb::str{"modified"}] = std::move(modified);
            return result;
        }

        /** Surface read-back for python (type-erasure rule: conversion
            binds to the ops). Children are read through their TS views -
            link-endpoint children resolve to their targets. */
        template <seams::ProxyMapSurface Surface>
        [[nodiscard]] nb::object proxy_map_to_python(const void *context, const void *memory)
        {
            nb::dict   result;
            for (auto slot = seams::proxy_next_map_slot<Surface>(context, memory, 0);
                 slot < seams::proxy_slot_capacity(memory);
                 slot = seams::proxy_next_map_slot<Surface>(context, memory, slot + 1))
            {
                if (!seams::proxy_slot_in_map_surface<Surface>(context, memory, slot) || !seams::proxy_has_child(memory, slot))
                {
                    continue;
                }
                const auto value  = seams::proxy_map_value_at_slot<Surface>(context, memory, slot);
                const auto key    = seams::proxy_key_at_slot(memory, slot);
                const auto py_key = to_python(key.binding(), key.data());
                result[py_key] = value.has_value() ? to_python(value.binding(), value.data()) : nb::none();
            }
            return result;
        }

        // -- key-layout adapters (TSS / TSD) -------------------------------------------------
        template <seams::SetSurface Surface>
        [[nodiscard]] nb::object key_adapter_set_surface_to_python(const void *context, const void *memory)
        {
            nb::set result;
            for (const auto key : seams::key_adapter_set_keys<Surface>(context, memory))
            {
                result.add(to_python(key.binding(), key.data()));
            }
            return result;
        }

        [[nodiscard]] nb::object key_adapter_set_delta_bundle_to_python(const void *context, const void *memory)
        {
            nb::dict result;
            result[nb::str{"added"}]   = to_python(seams::key_adapter_set_added_binding(context), memory);
            result[nb::str{"removed"}] = to_python(seams::key_adapter_set_removed_binding(context), memory);
            return result;
        }

        [[nodiscard]] nb::object key_adapter_set_to_python(const void *context, const void *memory)
        {
            return to_python(seams::key_adapter_set_layout(context).value_binding, memory);
        }

        [[nodiscard]] nb::object key_adapter_set_delta_to_python(const void *context, const void *memory,
                                                                 DateTime evaluation_time)
        {
            if (seams::key_adapter_set_tracking(memory).last_modified_time != evaluation_time) { return nb::none(); }
            return to_python(seams::key_adapter_set_layout(context).delta_binding, memory);
        }

        [[nodiscard]] nb::object key_adapter_set_value_as_delta_to_python(const void *context, const void *memory)
        {
            nb::dict result;
            result[nb::str{"added"}]   = key_adapter_set_surface_to_python<seams::SetSurface::live>(context, memory);
            result[nb::str{"removed"}] = nb::set();
            return result;
        }

        template <seams::SetSurface Surface>
        [[nodiscard]] nb::object key_adapter_dict_set_to_python(const void *context, const void *memory)
        {
            nb::set result;
            for (const auto key : seams::key_adapter_dict_keys<Surface>(context, memory))
            {
                result.add(to_python(key.binding(), key.data()));
            }
            return result;
        }

        template <seams::SetSurface Surface>
        [[nodiscard]] nb::object key_adapter_dict_membership_set_to_python(const void *context, const void *memory)
        {
            nb::set result;
            for (const auto key : seams::key_adapter_dict_membership_keys<Surface>(context, memory))
            {
                result.add(to_python(key.binding(), key.data()));
            }
            return result;
        }

        template <seams::MapSurface Surface>
        [[nodiscard]] nb::object key_adapter_dict_map_to_python(const void *context, const void *memory)
        {
            nb::dict result;
            for (const auto &[key, value] : seams::key_adapter_dict_map_entries<Surface>(context, memory))
            {
                const auto py_key = to_python(key.binding(), key.data());
                result[py_key]    = value.has_value() ? to_python(value.binding(), value.data()) : nb::none();
            }
            return result;
        }

        [[nodiscard]] nb::object key_adapter_dict_delta_bundle_to_python(const void *context, const void *memory)
        {
            nb::dict result;
            result[nb::str{"removed"}]  = to_python(seams::key_adapter_dict_removed_binding(context), memory);
            result[nb::str{"modified"}] = to_python(seams::key_adapter_dict_modified_binding(context), memory);
            return result;
        }

        template <ValueForm Form>
        [[nodiscard]] nb::object key_adapter_dict_to_python(const void *context, const void *memory)
        {
            nb::dict result;
            for (std::size_t slot = 0; slot < seams::key_adapter_dict_slot_capacity(memory); ++slot)
            {
                if (!seams::key_adapter_dict_slot_live(memory, slot)) { continue; }
                const auto child = seams::key_adapter_dict_child_at_slot(memory, slot);
                if (!child.has_current_value()) { continue; }
                auto exported = Form == ValueForm::Delta ? sampled_child_update(child.ops(), child.data())
                                                         : current_value_to_python(child.ops(), child.data(), Form);
                if (!exported.is_valid()) { continue; }
                const auto key = seams::key_adapter_dict_key_at_slot(context, memory, slot);
                result[to_python(key.binding(), key.data())] = std::move(exported);
            }
            if constexpr (Form == ValueForm::Delta)
            {
                nb::dict delta;
                delta["modified"] = std::move(result);
                delta["removed"]  = nb::set();
                return delta;
            }
            return result;
        }

        [[nodiscard]] nb::object key_adapter_dict_delta_to_python(const void *context, const void *memory,
                                                                  DateTime evaluation_time)
        {
            if (seams::key_adapter_dict_tracking(memory).last_modified_time != evaluation_time) { return nb::none(); }
            nb::dict modified;
            for (std::size_t slot = 0; slot < seams::key_adapter_dict_slot_capacity(memory); ++slot)
            {
                if (!seams::key_adapter_dict_slot_in_modified_map(context, memory, slot)) { continue; }
                const auto child = seams::key_adapter_dict_child_at_slot(memory, slot);
                nb::object delta = projected_dict_child_delta(child, evaluation_time);
                if (delta.is_valid())
                {
                    const auto key = seams::key_adapter_dict_key_at_slot(context, memory, slot);
                    modified[to_python(key.binding(), key.data())] = std::move(delta);
                }
            }
            nb::dict result;
            result[nb::str{"removed"}]  = to_python(seams::key_adapter_dict_removed_binding(context), memory);
            result[nb::str{"modified"}] = std::move(modified);
            return result;
        }

        [[nodiscard]] nb::object key_adapter_dict_key_set_to_python(const void *context, const void *memory)
        {
            return key_adapter_dict_set_to_python<seams::SetSurface::live>(context, memory);
        }

        [[nodiscard]] nb::object key_adapter_dict_key_set_delta_bundle_to_python(const void *context,
                                                                                 const void *memory)
        {
            nb::dict result;
            result[nb::str{"added"}] =
                key_adapter_dict_membership_set_to_python<seams::SetSurface::added>(context, memory);
            result[nb::str{"removed"}] =
                key_adapter_dict_membership_set_to_python<seams::SetSurface::removed>(context, memory);
            return result;
        }

        [[nodiscard]] nb::object key_adapter_dict_key_set_delta_to_python(const void *context, const void *memory,
                                                                          DateTime evaluation_time)
        {
            if (seams::key_adapter_dict_key_set_tracking(memory).last_modified_time != evaluation_time)
            {
                return nb::none();
            }
            return key_adapter_dict_key_set_delta_bundle_to_python(context, memory);
        }

        [[nodiscard]] nb::object key_adapter_dict_key_set_value_as_delta_to_python(const void *context,
                                                                                   const void *memory)
        {
            nb::dict result;
            result[nb::str{"added"}]   = key_adapter_dict_set_to_python<seams::SetSurface::live>(context, memory);
            result[nb::str{"removed"}] = nb::set();
            return result;
        }
    }  // namespace

    void fill_structured_ts_data_conversions(PythonOps::TSData &section) noexcept
    {
        section.fixed_bundle_from_python                   = &ts_from_python_slot<&fixed_bundle_from_python>;
        section.fixed_bundle_to_python                     = &to_python_slot<&fixed_bundle_to_python<ValueForm::Value>>;
        section.fixed_bundle_value_as_delta_to_python      = &to_python_slot<&fixed_bundle_to_python<ValueForm::Delta>>;
        section.fixed_list_value_as_delta_to_python        = &to_python_slot<&fixed_list_to_python<ValueForm::Delta>>;
        section.dynamic_value_as_delta_to_python           = &to_python_slot<&dynamic_to_python<ValueForm::Delta>>;
        section.tsd_value_as_delta_to_python               = &to_python_slot<&tsd_to_python<ValueForm::Delta>>;
        section.proxy_dict_value_as_delta_to_python        = &to_python_slot<&proxy_dict_to_python<ValueForm::Delta>>;
        section.fixed_bundle_delta_to_python               = &ts_delta_to_python_slot<&fixed_bundle_delta_to_python>;
        section.fixed_list_from_python                     = &ts_from_python_slot<&fixed_list_from_python>;
        section.fixed_list_to_python                       = &to_python_slot<&fixed_list_to_python<ValueForm::Value>>;
        section.fixed_list_delta_to_python                 = &ts_delta_to_python_slot<&fixed_list_delta_to_python>;
        section.fixed_value_to_python                      = &to_python_slot<&fixed_value_to_python>;
        section.fixed_delta_bundle_to_python               = &to_python_slot<&fixed_delta_bundle_to_python>;
        section.fixed_delta_map_to_python                  = &to_python_slot<&fixed_delta_map_to_python>;
        section.fixed_delta_key_set_to_python              = &to_python_slot<&fixed_delta_key_set_to_python>;
        section.dynamic_from_python                        = &ts_from_python_slot<&dynamic_from_python>;
        section.dynamic_to_python                          = &to_python_slot<&dynamic_to_python<ValueForm::Value>>;
        section.dynamic_delta_to_python                    = &ts_delta_to_python_slot<&dynamic_delta_to_python>;
        section.dynamic_value_projection_to_python         = &to_python_slot<&dynamic_value_projection_to_python>;
        section.dynamic_delta_projection_to_python         = &to_python_slot<&dynamic_delta_projection_to_python>;
        section.dynamic_delta_key_set_projection_to_python = &to_python_slot<&dynamic_delta_key_set_projection_to_python>;
        section.dynamic_removed_set_projection_to_python   = &to_python_slot<&dynamic_removed_set_projection_to_python>;
        section.dynamic_delta_bundle_to_python             = &to_python_slot<&dynamic_delta_bundle_to_python>;
        section.tss_from_python                            = &ts_from_python_slot<&tss_from_python>;
        section.tss_to_python                              = &to_python_slot<&tss_to_python>;
        section.tss_delta_to_python                        = &ts_delta_to_python_slot<&tss_delta_to_python>;
        section.tss_delta_bundle_to_python                 = &to_python_slot<&tss_delta_bundle_to_python>;
        section.tss_value_as_delta_to_python               = &to_python_slot<&tss_value_as_delta_to_python>;
        section.tss_set_live_to_python                     = &to_python_slot<&tss_set_to_python<seams::SetSurface::live>>;
        section.tss_set_added_to_python                    = &to_python_slot<&tss_set_to_python<seams::SetSurface::added>>;
        section.tss_set_removed_to_python                  = &to_python_slot<&tss_set_to_python<seams::SetSurface::removed>>;
        section.tsd_from_python                            = &ts_from_python_slot<&tsd_from_python>;
        section.tsd_to_python                              = &to_python_slot<&tsd_to_python<ValueForm::Value>>;
        section.tsd_delta_to_python                        = &ts_delta_to_python_slot<&tsd_delta_to_python>;
        section.tsd_map_key_set_to_python                  = &to_python_slot<&tsd_map_key_set_to_python>;
        section.map_key_set_projection_to_python           = &to_python_slot<&map_key_set_projection_to_python>;
        section.tsd_dict_delta_to_python                 = &to_python_slot<&tsd_dict_delta_to_python>;
        section.tsd_map_live_to_python                     = &to_python_slot<&tsd_map_to_python<seams::MapSurface::live>>;
        section.tsd_map_modified_to_python                 = &to_python_slot<&tsd_map_to_python<seams::MapSurface::modified>>;
        section.proxy_dict_to_python                       = &to_python_slot<&proxy_dict_to_python<ValueForm::Value>>;
        section.proxy_dict_delta_to_python                 = &ts_delta_to_python_slot<&proxy_dict_delta_to_python>;
        section.proxy_key_set_to_python                    = &to_python_slot<&proxy_key_set_to_python>;
        section.proxy_key_set_delta_to_python              = &ts_delta_to_python_slot<&proxy_key_set_delta_to_python>;
        section.proxy_key_set_value_as_delta_to_python     = &to_python_slot<&proxy_key_set_value_as_delta_to_python>;
        section.proxy_delta_projection_to_python           = &to_python_slot<&proxy_delta_projection_to_python>;
        section.proxy_set_live_to_python                   = &to_python_slot<&proxy_set_to_python<seams::SetSurface::live>>;
        section.proxy_set_added_to_python                  = &to_python_slot<&proxy_set_to_python<seams::SetSurface::added>>;
        section.proxy_set_removed_to_python                = &to_python_slot<&proxy_set_to_python<seams::SetSurface::removed>>;
        section.proxy_map_live_to_python                   = &to_python_slot<&proxy_map_to_python<seams::ProxyMapSurface::live>>;
        section.proxy_map_added_to_python                  = &to_python_slot<&proxy_map_to_python<seams::ProxyMapSurface::added>>;
        section.proxy_map_removed_to_python                = &to_python_slot<&proxy_map_to_python<seams::ProxyMapSurface::removed>>;
        section.proxy_map_modified_to_python               = &to_python_slot<&proxy_map_to_python<seams::ProxyMapSurface::modified>>;
        section.key_adapter_set_to_python                  = &to_python_slot<&key_adapter_set_to_python>;
        section.key_adapter_set_delta_to_python            = &ts_delta_to_python_slot<&key_adapter_set_delta_to_python>;
        section.key_adapter_set_value_as_delta_to_python   = &to_python_slot<&key_adapter_set_value_as_delta_to_python>;
        section.key_adapter_set_live_to_python             = &to_python_slot<&key_adapter_set_surface_to_python<seams::SetSurface::live>>;
        section.key_adapter_set_added_to_python            = &to_python_slot<&key_adapter_set_surface_to_python<seams::SetSurface::added>>;
        section.key_adapter_set_removed_to_python          = &to_python_slot<&key_adapter_set_surface_to_python<seams::SetSurface::removed>>;
        section.key_adapter_set_delta_bundle_to_python     = &to_python_slot<&key_adapter_set_delta_bundle_to_python>;
        section.key_adapter_dict_to_python                 = &to_python_slot<&key_adapter_dict_to_python<ValueForm::Value>>;
        section.key_adapter_dict_delta_to_python           = &ts_delta_to_python_slot<&key_adapter_dict_delta_to_python>;
        section.key_adapter_dict_value_as_delta_to_python  = &to_python_slot<&key_adapter_dict_to_python<ValueForm::Delta>>;
        section.key_adapter_dict_key_set_to_python         = &to_python_slot<&key_adapter_dict_key_set_to_python>;
        section.key_adapter_dict_key_set_delta_to_python   = &ts_delta_to_python_slot<&key_adapter_dict_key_set_delta_to_python>;
        section.key_adapter_dict_key_set_value_as_delta_to_python =
            &to_python_slot<&key_adapter_dict_key_set_value_as_delta_to_python>;
        section.key_adapter_dict_key_set_delta_bundle_to_python =
            &to_python_slot<&key_adapter_dict_key_set_delta_bundle_to_python>;
        section.key_adapter_dict_set_live_to_python        = &to_python_slot<&key_adapter_dict_set_to_python<seams::SetSurface::live>>;
        section.key_adapter_dict_set_added_to_python       = &to_python_slot<&key_adapter_dict_membership_set_to_python<seams::SetSurface::added>>;
        section.key_adapter_dict_set_removed_to_python     = &to_python_slot<&key_adapter_dict_set_to_python<seams::SetSurface::removed>>;
        section.key_adapter_dict_key_set_removed_to_python = &to_python_slot<&key_adapter_dict_membership_set_to_python<seams::SetSurface::removed>>;
        section.key_adapter_dict_map_live_to_python        = &to_python_slot<&key_adapter_dict_map_to_python<seams::MapSurface::live>>;
        section.key_adapter_dict_map_modified_to_python    = &to_python_slot<&key_adapter_dict_map_to_python<seams::MapSurface::modified>>;
        section.key_adapter_dict_delta_bundle_to_python    = &to_python_slot<&key_adapter_dict_delta_bundle_to_python>;
    }
}  // namespace hgraph::python_bridge
