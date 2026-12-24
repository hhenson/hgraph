#include <hgraph/python/ts_data_conversion.h>
#include <hgraph/python/released_reading.h>
#include "list_delta_source.h"

#include "../../types/time_series/detail/ts_input_seams.h"

#include <hgraph/python/bridge_state.h>
#include <hgraph/python/conversion.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/time_series/ts_data/dict_view.h>
#include <hgraph/types/time_series/ts_data/ops.h>
#include <hgraph/types/time_series/ts_data/set_view.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>

#include <nanobind/stl/string.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace hgraph::python_bridge
{
    namespace
    {
        [[nodiscard]] const TSValueTypeMetaData &schema_of(TSRoleTypeRef type,
                                                            const char *operation)
        {
            if (!type || type.schema() == nullptr)
            {
                throw std::logic_error(std::string{operation} +
                                       ": unresolved time-series type");
            }
            return *type.schema();
        }

        [[nodiscard]] const TSDataLayout &layout_of(TSRoleTypeRef type,
                                                    const char *operation)
        {
            const auto &ops = type.ops_ref();
            const auto *layout = ops.layout_impl(ops.context);
            if (layout == nullptr)
            {
                throw std::logic_error(std::string{operation} +
                                       ": unresolved time-series layout");
            }
            return *layout;
        }

        [[nodiscard]] ValueTypeRef binding_for(const ValueTypeMetaData *schema,
                                               const char *operation)
        {
            const auto binding = value_type_for_active_realization(schema);
            if (!binding)
            {
                throw std::logic_error(std::string{operation} +
                                       ": unresolved value binding");
            }
            return binding;
        }

        [[nodiscard]] Value value_from_python(nb::handle source,
                                              const ValueTypeMetaData *schema)
        {
            const auto convert = py_value_from_schema_slot();
            if (convert == nullptr)
            {
                throw std::logic_error(
                    "target-directed Python value conversion is not installed");
            }
            return convert(source, schema);
        }

        [[nodiscard]] const PythonTSDataOps &python_ops_for(TSRoleTypeRef type)
        {
            return python_ts_data_ops_for(type.ops_ref());
        }

        [[nodiscard]] bool requires_authored(TSRoleTypeRef type,
                                             nb::handle source)
        {
            return python_ops_for(type)
                .requires_authored_delta_impl(type, borrow(source));
        }

        [[nodiscard]] Value build_delta(TSRoleTypeRef type,
                                        nb::handle source,
                                        bool authored)
        {
            return python_ops_for(type)
                .delta_from_python_impl(type, borrow(source), authored);
        }

        [[nodiscard]] bool never_requires_authored(TSRoleTypeRef,
                                                   nb::handle)
        {
            return false;
        }

        [[nodiscard]] Value atomic_delta_from_python(TSRoleTypeRef type,
                                                     nb::handle source,
                                                     bool)
        {
            return value_from_python(source,
                                     schema_of(type, "atomic delta_from_python")
                                         .value_schema);
        }

        [[nodiscard]] bool window_requires_authored(TSRoleTypeRef, nb::handle)
        {
            // A Python-authored sample can itself be a bundle or list.
            return true;
        }

        [[nodiscard]] Value window_delta_from_python(TSRoleTypeRef type,
                                                     nb::handle source,
                                                     bool)
        {
            return value_from_python(
                source,
                schema_of(type, "TSW delta_from_python").authored_delta_schema);
        }

        /**
         * The native tier of an atomic result apply — the per-element twin of
         * the node output's prepared route (RFC 0008 stage 6): a direct native
         * atomic converts through its value binding's registered strategy
         * straight into the slot and commits with ``record_modified`` and the
         * parent notification, with no output view, mutation scope or erased
         * dispatch per element. Every other representation (python-cached,
         * REF, structural, target links) and a ``None`` result return false
         * for the resolving path, which keeps their own rules.
         */
        [[nodiscard]] bool apply_native_atomic_result(const TSDataView &data, DateTime evaluation_time,
                                                      nb::handle result)
        {
            if (result.is_none() || evaluation_time == MIN_DT || !data.valid()) { return false; }
            const auto &table = data.ops();
            if (table.python_family != PythonTSDataFamily::atomic || !table.direct_native_value ||
                table.value_view_impl != nullptr)
            {
                return false;
            }
            void       *memory = data.mutable_data();
            const auto *layout = table.layout_impl(table.context);
            require_null_admitted(layout->value_binding.schema(), result);
            from_python(layout->value_binding, table.mutable_value_memory_impl(table.context, memory), result);
            auto *tracking = table.mutable_tracking_impl(table.context, memory);
            if (tracking->record_modified(evaluation_time)) { tracking->parent.notify_child_modified(evaluation_time); }
            return true;
        }

        void apply_replacement_result(const TSOutputView &output,
                                      nb::handle result)
        {
            if (apply_native_atomic_result(output.data_view(), output.evaluation_time(), result)) { return; }
            static_cast<void>(
                python_bridge::from_python(output.begin_mutation(output.evaluation_time()), result));
        }

        void apply_ref_result(const TSOutputView &output, nb::handle result)
        {
            const auto &schema = schema_of(output.storage_type(), "REF result");
            const Value raw = value_from_python(result, schema.value_schema);
            // A Python node can return the reference of a bundle whose fields
            // are in another order than it declares (hgraph#2557).
            TimeSeriesReference reference =
                raw.view().checked_as<TimeSeriesReference>().with_fields_paired_by_name(
                    schema.referenced_ts(), output.evaluation_time());
            if (output.data_view().has_current_value() &&
                output.data_view().value().checked_as<TimeSeriesReference>() ==
                    reference)
            {
                return;
            }
            auto mutation = output.begin_mutation(output.evaluation_time());
            static_cast<void>(
                mutation.move_value_from(Value{std::move(reference)}));
        }

        [[nodiscard]] bool is_removed_marker(nb::handle item)
        {
            return removed_class_slot().is_valid()
                       ? nb::isinstance(item, removed_class_slot())
                       : (nb::hasattr(item, "item") &&
                          nb::cast<std::string>(item.type().attr("__name__")) ==
                              "Removed");
        }

        [[nodiscard]] Value set_delta_from_parts(TSRoleTypeRef type,
                                                 nb::handle add_from,
                                                 nb::handle remove_from)
        {
            const auto &schema = schema_of(type, "TSS delta_from_python");
            const auto element_binding = binding_for(
                schema.value_schema->element_type, "TSS element");
            SetBuilder added{element_binding};
            SetBuilder removed{element_binding};

            if (add_from.is_valid())
            {
                for (nb::handle item : add_from)
                {
                    if (is_removed_marker(item))
                    {
                        Value value = value_from_python(
                            item.attr("item"), schema.value_schema->element_type);
                        static_cast<void>(removed.insert(value.view()));
                    }
                    else
                    {
                        Value value = value_from_python(
                            item, schema.value_schema->element_type);
                        static_cast<void>(added.insert(value.view()));
                    }
                }
            }
            if (remove_from.is_valid())
            {
                for (nb::handle item : remove_from)
                {
                    Value value = value_from_python(
                        item, schema.value_schema->element_type);
                    static_cast<void>(removed.insert(value.view()));
                }
            }

            BundleBuilder bundle{binding_for(
                schema_of(type, "TSS delta_from_python").delta_value_schema,
                "TSS delta_from_python")};
            bundle.set("added", added.build());
            bundle.set("removed", removed.build());
            return bundle.build();
        }

        [[nodiscard]] Value set_delta_from_python(TSRoleTypeRef type,
                                                  nb::handle source,
                                                  bool)
        {
            if (nb::isinstance<nb::dict>(source) && nb::len(source) != 0)
            {
                throw nb::type_error(
                    "a dict is not a TSS value/delta: use a set, set_delta(...), "
                    "or Removed(...) markers ({} is accepted as the empty set)");
            }
            if (set_delta_class_slot().is_valid() &&
                nb::isinstance(source, set_delta_class_slot()))
            {
                return set_delta_from_parts(type, source.attr("added"),
                                            source.attr("removed"));
            }
            return set_delta_from_parts(type, source, nb::handle{});
        }

        void apply_set_result(const TSOutputView &output, nb::handle result)
        {
            if (nb::isinstance<nb::dict>(result) && nb::len(result) != 0)
            {
                throw nb::type_error(
                    "a dict is not a TSS value/delta: use a set, set_delta(...), "
                    "or Removed(...) markers ({} is accepted as the empty set)");
            }
            const auto &layout = static_cast<const TSSDataLayout &>(
                layout_of(output.storage_type(), "TSS apply result"));
            auto set_out = output.as_set();

            // The per-tick path: element conversion binds through the layout's
            // wiring-resolved key binding — no registry access, no builders.
            std::vector<Value> to_add;
            std::vector<Value> to_remove;
            const auto convert = [&](nb::handle item) {
                Value value{layout.key_binding};
                python_bridge::assign_from_python(value.view(), item);
                return value;
            };

            const bool whole_value = PyFrozenSet_CheckExact(result.ptr()) != 0;
            if (whole_value)
            {
                // Class identity selects semantics: a frozenset is the FULL
                // membership, so additions are result-minus-current and
                // removals current-minus-result.
                for (nb::handle item : result)
                {
                    Value value = convert(item);
                    if (!set_out.contains(value.view()))
                    {
                        to_add.push_back(std::move(value));
                    }
                }
                for (const auto &key : set_out.values())
                {
                    const nb::object obj = python_bridge::to_python(key);
                    const int held = PySet_Contains(result.ptr(), obj.ptr());
                    if (held == -1) { throw nb::python_error(); }
                    if (held == 0) { to_remove.push_back(convert(obj)); }
                }
            }
            else
            {
                nb::handle add_from = result;
                nb::handle remove_from{};
                nb::object added_part;
                nb::object removed_part;
                if (set_delta_class_slot().is_valid() &&
                    nb::isinstance(result, set_delta_class_slot()))
                {
                    added_part = result.attr("added");
                    removed_part = result.attr("removed");
                    add_from = added_part;
                    remove_from = removed_part;
                }
                if (add_from.is_valid())
                {
                    for (nb::handle item : add_from)
                    {
                        if (is_removed_marker(item))
                        {
                            to_remove.push_back(convert(item.attr("item")));
                        }
                        else { to_add.push_back(convert(item)); }
                    }
                }
                if (remove_from.is_valid())
                {
                    for (nb::handle item : remove_from)
                    {
                        to_remove.push_back(convert(item));
                    }
                }
            }

            bool changes = !output.valid();
            for (auto it = to_add.begin(); !changes && it != to_add.end(); ++it)
            {
                changes = !set_out.contains(it->view());
            }
            for (auto it = to_remove.begin(); !changes && it != to_remove.end();
                 ++it)
            {
                changes = set_out.contains(it->view());
            }
            if (!changes) { return; }

            auto mutation = set_out.begin_mutation(output.evaluation_time());
            for (const auto &value : to_remove)
            {
                static_cast<void>(mutation.remove(value.view()));
            }
            for (const auto &value : to_add)
            {
                static_cast<void>(mutation.add(value.view()));
            }
            // Only an empty first publication needs a separate validity tick.
            if (to_remove.empty() && to_add.empty()) { mutation.touch(); }
        }

        [[nodiscard]] bool bundle_ticks_nothing(TSRoleTypeRef type, nb::handle source);

        /** Whether a child's source names positions but ticks none of them:
            ``{"b": None}``. An empty source is a tick, which validates a fresh
            child, and a list's delta already says it on its own. */
        [[nodiscard]] bool ticks_nothing(TSRoleTypeRef type, nb::handle source)
        {
            switch (type.ops_ref().python_family)
            {
                case PythonTSDataFamily::bundle: return bundle_ticks_nothing(type, source);
                case PythonTSDataFamily::dict:
                {
                    if (!nb::isinstance<nb::dict>(source)) { return false; }
                    const auto items = nb::cast<nb::dict>(source);
                    for (auto [key, item] : items)
                    {
                        static_cast<void>(key);
                        if (!item.is_none()) { return false; }
                    }
                    return items.size() != 0;
                }
                default: return false;
            }
        }

        [[nodiscard]] bool dict_requires_authored(TSRoleTypeRef type,
                                                  nb::handle source)
        {
            if (!nb::isinstance<nb::dict>(source)) { return false; }
            const auto &layout = static_cast<const TSDDataLayout &>(
                layout_of(type, "TSD authored-delta query"));
            for (auto [key, item] : nb::cast<nb::dict>(source))
            {
                static_cast<void>(key);
                if (item.is_none()) { continue; }
                if (removed_sentinel_slot().is_valid() &&
                    item.is(removed_sentinel_slot()))
                {
                    return true;
                }
                if (remove_if_exists_sentinel_slot().is_valid() &&
                    item.is(remove_if_exists_sentinel_slot()))
                {
                    continue;
                }
                if ((ticks_nothing(layout.element_type, item) && !read_as_released()) ||
                    requires_authored(layout.element_type, item))
                {
                    return true;
                }
            }
            return false;
        }

        [[nodiscard]] Value dict_delta_from_python(TSRoleTypeRef type,
                                                   nb::handle source,
                                                   bool authored)
        {
            if (!nb::isinstance<nb::dict>(source))
            {
                throw nb::type_error("a TSD delta must be a mapping");
            }
            const auto &schema = schema_of(type, "TSD delta_from_python");
            const auto &layout = static_cast<const TSDDataLayout &>(
                layout_of(type, "TSD delta_from_python"));
            const auto key_binding =
                binding_for(schema.key_type(), "TSD key delta");
            SetBuilder removed{key_binding};
            SetBuilder removed_strict{key_binding};
            const auto *child_delta_schema =
                authored ? layout.element_type.schema()->authored_delta_schema
                         : layout.element_type.schema()->delta_value_schema;
            MapBuilder modified{key_binding,
                                binding_for(child_delta_schema,
                                            "TSD child delta")};

            bool saw_item = false;
            bool saw_non_none = false;
            for (auto [key, item] : nb::cast<nb::dict>(source))
            {
                saw_item = true;
                if (item.is_none()) { continue; }
                saw_non_none = true;
                Value key_value =
                    value_from_python(key, schema.key_type());
                const bool strict_remove =
                    removed_sentinel_slot().is_valid() &&
                    item.is(removed_sentinel_slot());
                const bool lenient_remove =
                    remove_if_exists_sentinel_slot().is_valid() &&
                    item.is(remove_if_exists_sentinel_slot());
                if (strict_remove && !authored)
                {
                    throw std::logic_error(
                        "TSD strict removal requires an authored delta schema");
                }
                if (strict_remove)
                {
                    static_cast<void>(removed_strict.insert(key_value.view()));
                }
                else if (lenient_remove)
                {
                    static_cast<void>(removed.insert(key_value.view()));
                }
                else
                {
                    // ``None`` belongs to the position that holds it: a child
                    // with nothing ticked still names its own key. The unset
                    // entry adds the member and is no news to a live one.
                    // 0.9.41 had the empty child there, or no key.
                    Value child = ticks_nothing(layout.element_type, item) && !read_as_released()
                                      ? Value{}
                                      : build_delta(layout.element_type, item, authored);
                    if (child.has_value()) { modified.set_item(key_value.view(), child.view()); }
                    else if (!read_as_released()) { modified.set_item_unset(key_value.view()); }
                }
            }
            if (saw_item && !saw_non_none)
            {
                return Value{*schema.delta_value_schema};
            }

            BundleBuilder bundle{binding_for(
                authored ? schema.authored_delta_schema
                         : schema.delta_value_schema,
                "TSD delta_from_python")};
            bundle.set("removed", removed.build());
            bundle.set("modified", modified.build());
            if (authored)
            {
                bundle.set("removed_strict", removed_strict.build());
            }
            return bundle.build();
        }

        void apply_dict_result(const TSOutputView &output, nb::handle result)
        {
            if (!nb::isinstance<nb::dict>(result))
            {
                throw nb::type_error("a TSD delta must be a mapping");
            }
            const auto type = output.storage_type();
            const auto &layout = static_cast<const TSDDataLayout &>(
                layout_of(type, "TSD apply result"));
            auto dict_out = output.as_dict();
            const auto evaluation_time = output.evaluation_time();

            const nb::dict source = nb::cast<nb::dict>(result);
            if (source.size() == 0)
            {
                // The empty-tick validation rule (see delta_has_effect_tsd):
                // {} validates a fresh TSD and is a no-op on a valid one.
                if (!output.valid())
                {
                    dict_out.begin_mutation(evaluation_time).touch();
                }
                return;
            }

            // The per-tick path: every type decision below was resolved when
            // the plan was built. The layout carries the key binding, the
            // element role carries the child ops, and the sentinels are
            // pointer identities — nothing here may consult a registry.
            const auto &child_ops = python_ops_for(layout.element_type);
            const nb::handle strict_sentinel = removed_sentinel_slot();
            const nb::handle lenient_sentinel = remove_if_exists_sentinel_slot();
            // One writable scratch key for the whole apply: its payload is
            // live and stable, so each key converts straight into it through
            // the key binding's registered strategy.
            Value           key_scratch{layout.key_binding};
            const ValueView key_view   = key_scratch.view();
            void           *key_memory = const_cast<void *>(key_view.data());

            std::optional<TSDDataMutationView> mutation;
            const auto ensure_mutation = [&]() -> TSDDataMutationView & {
                if (!mutation)
                {
                    mutation.emplace(dict_out.begin_mutation(evaluation_time));
                    mutation->reserve(source.size());
                }
                return *mutation;
            };

            // A result that repeats last cycle's keys in their insertion order
            // (the common dense case) lands each key in the slot of its
            // ordinal, so that slot is tried first and taken when it holds
            // the key — one key equality instead of a hash probe. Anything
            // else (a new key, another order, a reused slot) falls through to
            // the ordinary find-or-insert, which is exactly as correct.
            const TSDDataView current = dict_out.data_view();
            const std::size_t slot_capacity = current.slot_capacity();
            std::size_t ordinal = 0;

            for (auto [key, item] : source)
            {
                const std::size_t hint = ordinal++;
                if (item.is_none()) { continue; }
                // Through the scratch's own binding: ``Value{key_binding}``
                // allocates the owning representation, which a pooled graph
                // key binding does not share.
                from_python(key_view.type(), key_memory, key);
                if (strict_sentinel.is_valid() && item.is(strict_sentinel))
                {
                    if (!ensure_mutation().erase(key_view))
                    {
                        throw std::runtime_error(
                            "REMOVE: key not present in TSD (use REMOVE_IF_EXISTS "
                            "to remove-if-present)");
                    }
                }
                else if (lenient_sentinel.is_valid() && item.is(lenient_sentinel))
                {
                    // A lenient removal of an absent key is not an effect: it
                    // must not begin a mutation on an otherwise untouched
                    // output (delta_has_effect_tsd's rule).
                    if (!mutation && !dict_out.contains(key_view)) { continue; }
                    static_cast<void>(ensure_mutation().erase(key_view));
                }
                else
                {
                    // The native tier first: a direct native atomic element
                    // skips the per-element output view, mutation scope and
                    // erased dispatch; anything else applies through its own
                    // Python ops.
                    auto &dict_mutation = ensure_mutation();
                    // The hinted slot is read through the dictionary's own
                    // slot protocol; the element's storage is the same either
                    // way, and the write below records through its tracking.
                    auto  child = hint < slot_capacity && current.slot_live(hint) &&
                                         current.key_at_slot(hint).equals(key_view)
                                      ? current.at_slot(hint)
                                      : dict_mutation.at(key_view);
                    if (!apply_native_atomic_result(child, evaluation_time, item))
                    {
                        child_ops.apply_result_impl(TSOutputView{output.output(), child, evaluation_time},
                                                    borrow(item));
                    }
                }
            }
            // Insertion, removal and effective child writes notify the dictionary.
            // Looking up an existing child to apply a sparse patch is not a write.
        }

        [[nodiscard]] TSRoleTypeRef list_element_type(TSRoleTypeRef type,
                                                      const char *operation)
        {
            const auto &layout = static_cast<const FixedTSLDataLayout &>(
                layout_of(type, operation));
            if (!layout.element_type)
            {
                throw std::logic_error(std::string{operation} +
                                       ": unresolved element type");
            }
            return layout.element_type;
        }

        // Read canonical records without reconstructing graph state. Collection
        // positions use their declared child strategies, so a map-valued sample
        // remains a payload even when its keys match the window change schema.
        nb::object present_recorded_child(TSRoleTypeRef type, const ValueView &delta)
        {
            const auto project = python_ops_for(type).present_recorded_impl;
            if (!delta.has_value()) { return nb::none(); }
            return project ? take(project(type, delta)) : to_python(delta);
        }

        PyNewRef present_recorded_window(TSRoleTypeRef, const ValueView &delta)
        {
            const auto fields = delta.as_bundle();
            if (const auto replacement = fields.at("replacement"); replacement.has_value())
            {
                const auto samples = replacement.as_indexed_view();
                if (!samples.size()) { return give(nb::none()); }
                return give(to_python(samples.at(samples.size() - 1).as_bundle().at("value")));
            }
            const auto added = fields.at("added").as_indexed_view();
            return give(added.size() ? to_python(added.at(0)) : nb::none());
        }

        nb::dict present_modified_map(TSRoleTypeRef child, const ValueView &delta)
        {
            const auto fields = delta.as_bundle();
            nb::dict modified;
            const auto entries = fields.at("modified");
            for (const auto &[key, value] : entries.as_map())
            {
                modified[to_python(key)] = present_recorded_child(child, value);
            }
            nb::dict result;
            result["removed"] = to_python(fields.at("removed"));
            result["modified"] = std::move(modified);
            return result;
        }

        PyNewRef present_recorded_dict(TSRoleTypeRef type, const ValueView &delta)
        {
            const auto &layout = static_cast<const TSDDataLayout &>(layout_of(type, "TSD recording"));
            return give(present_modified_map(layout.element_type, delta));
        }

        PyNewRef present_recorded_list(TSRoleTypeRef type, const ValueView &delta)
        {
            auto result = present_modified_map(list_element_type(type, "TSL recording"), delta);
            const auto size = delta.as_bundle().at("size_modified");
            result["size_modified"] = size.has_value() ? to_python(size) : nb::none();
            return give(std::move(result));
        }

        PyNewRef present_recorded_bundle(TSRoleTypeRef type, const ValueView &delta)
        {
            const auto &schema = schema_of(type, "TSB recording");
            const auto &layout = static_cast<const FixedTSBDataLayout &>(layout_of(type, "TSB recording"));
            const auto fields = delta.as_bundle();
            nb::dict result;
            for (std::size_t index = 0; index < schema.field_count(); ++index)
            {
                if (!fields.element_valid(index)) { continue; }
                const nb::str name{schema.fields()[index].name};
                result[name] = present_recorded_child(layout.field(index).type, fields.at(index));
            }
            return give(std::move(result));
        }

        [[nodiscard]] bool list_requires_authored(TSRoleTypeRef type, nb::handle source)
        {
            const auto           &schema = schema_of(type, "TSL authored-delta query");
            const ListDeltaSource delta{source, schema.is_unbounded_tsl(), schema.fixed_size()};
            const auto            child_type = list_element_type(type, "TSL authored-delta query");
            for (auto [key, item] : delta.modified)
                if (requires_authored(child_type, item)) return true;
            return false;
        }

        [[nodiscard]] Value list_delta_from_python(TSRoleTypeRef type, nb::handle source, bool authored)
        {
            const auto &schema = schema_of(type, "TSL delta_from_python");
            const ListDeltaSource delta{source, schema.is_unbounded_tsl(), schema.fixed_size()};
            const auto            child_type   = list_element_type(type, "TSL delta_from_python");
            const auto           *delta_schema = authored ? schema.authored_delta_schema : schema.delta_value_schema;
            const auto           *map_schema   = delta_schema->fields[1].type;
            const auto            indices      = binding_for(map_schema->key_type, "TSL delta index");
            MapBuilder            modified{indices, binding_for(map_schema->element_type, "TSL child delta")};
            for (auto [key, item] : delta.modified) {
                Value child = build_delta(child_type, item, authored);
                if (child.has_value()) modified.set_item(value_from_python(key, map_schema->key_type).view(), child.view());
            }
            SetBuilder removed{indices};
            for (auto key : delta.removed) {
                const auto index = nb::cast<std::int64_t>(key);
                static_cast<void>(removed.insert_copy(&index));
            }
            BundleBuilder result{binding_for(delta_schema, "TSL delta_from_python")};
            result.set("modified", modified.build());
            result.set("removed", removed.build());
            if (delta.size) result.set("size_modified", Value{static_cast<Int>(*delta.size)});
            return result.build();
        }

        void apply_list_result(const TSOutputView &output, nb::handle result)
        {
            const auto type = output.storage_type();
            const auto &schema = schema_of(type, "TSL apply result");
            const ListDeltaSource delta{result, schema.is_unbounded_tsl(), schema.fixed_size()};
            const auto           &child_ops = python_ops_for(list_element_type(type, "TSL apply result"));
            auto                  list      = output.as_list();
            if (delta.size) { list.resize(*delta.size); }
            for (auto key : delta.removed) {
                const auto index = nb::cast<std::size_t>(key);
                if (index < list.size()) static_cast<void>(list.at(index).begin_mutation(output.evaluation_time()).invalidate());
            }
            for (auto [key, item] : delta.modified) child_ops.apply_result_impl(list.at(nb::cast<std::size_t>(key)), borrow(item));
            if (!schema.is_unbounded_tsl() && schema.fixed_size() == 0 && !output.valid()) {
                output.data_view().begin_mutation(output.evaluation_time()).mark_empty_delta();
            }
        }

        [[nodiscard]] bool positional_bundle(nb::handle source)
        {
            return nb::isinstance<nb::tuple>(source) || nb::isinstance<nb::list>(source);
        }

        [[nodiscard]] nb::object bundle_field_source(nb::handle source,
                                                     bool mapping,
                                                     nb::dict fields,
                                                     const char *name, std::size_t index)
        {
            nb::str key{name};
            if (mapping)
            {
                return fields.contains(key)
                           ? nb::borrow<nb::object>(fields[key])
                           : nb::object{};
            }
            if (positional_bundle(source)) { return nb::borrow<nb::sequence>(source)[index]; }
            return nb::hasattr(source, key) ? nb::getattr(source, key)
                                            : nb::object{};
        }

        void validate_bundle_source(TSRoleTypeRef type, nb::handle source,
                                    bool mapping)
        {
            if (mapping) { return; }
            const auto &schema = schema_of(type, "TSB delta_from_python");
            if (positional_bundle(source))
            {
                if (nb::len(source) != schema.field_count())
                    throw std::invalid_argument("TSB positional delta has the wrong field count");
                return;
            }
            const auto mapped = tsb_compound_value_registry().find(&schema);
            if (mapped == tsb_compound_value_registry().end())
            {
                throw nb::type_error(
                    "a TSB delta must be a dict or a positional field sequence unless the TSB represents a "
                    "CompoundScalar");
            }
            const auto info = bundle_class_info_registry().find(mapped->second);
            if (info == bundle_class_info_registry().end() ||
                !info->second.type.is_valid() ||
                !nb::isinstance(source, info->second.type))
            {
                throw nb::type_error(
                    "a TSB CompoundScalar snapshot must be an instance of its "
                    "registered class");
            }
        }

        [[nodiscard]] bool bundle_ticks_nothing(TSRoleTypeRef type, nb::handle source)
        {
            const bool mapping = nb::isinstance<nb::dict>(source);
            if ((!mapping && !positional_bundle(source)) || nb::len(source) == 0) { return false; }
            const auto &schema = schema_of(type, "TSB delta_from_python");
            validate_bundle_source(type, source, mapping);
            nb::dict fields;
            if (mapping) { fields = nb::cast<nb::dict>(source); }
            const auto &layout = static_cast<const FixedTSBDataLayout &>(layout_of(type, "TSB delta_from_python"));
            for (std::size_t index = 0; index < schema.field_count(); ++index)
            {
                nb::object item = bundle_field_source(source, mapping, fields, schema.fields()[index].name, index);
                if (item.is_valid() && !item.is_none() && !ticks_nothing(layout.field(index).type, item)) { return false; }
            }
            return true;
        }

        /** Whether a position at any depth holds a mapping that ticks nothing,
            such as ``"a"`` in ``{"a": {"b": None}}``. A whole value cannot say
            that: there the position is an empty collection. */
        [[nodiscard]] bool holds_unticked_position(TSRoleTypeRef type, nb::handle source)
        {
            const auto unticked = [](TSRoleTypeRef child, nb::handle item) {
                return !item.is_none() && (ticks_nothing(child, item) || holds_unticked_position(child, item));
            };
            const auto family = type.ops_ref().python_family;
            if (family == PythonTSDataFamily::bundle)
            {
                const bool mapping = nb::isinstance<nb::dict>(source);
                if (!mapping && !positional_bundle(source)) { return false; }
                const auto &schema = schema_of(type, "TSB delta_from_python");
                validate_bundle_source(type, source, mapping);
                nb::dict fields;
                if (mapping) { fields = nb::cast<nb::dict>(source); }
                const auto &layout = static_cast<const FixedTSBDataLayout &>(layout_of(type, "TSB delta_from_python"));
                for (std::size_t index = 0; index < schema.field_count(); ++index)
                {
                    nb::object item = bundle_field_source(source, mapping, fields, schema.fields()[index].name, index);
                    if (item.is_valid() && unticked(layout.field(index).type, item)) { return true; }
                }
                return false;
            }
            const bool list = family == PythonTSDataFamily::list;
            if (!list && family != PythonTSDataFamily::dict) { return false; }
            const auto child = list ? list_element_type(type, "TSL delta_from_python")
                                    : static_cast<const TSDDataLayout &>(layout_of(type, "TSD delta_from_python")).element_type;
            if (nb::isinstance<nb::dict>(source))
            {
                for (auto [key, item] : nb::cast<nb::dict>(source))
                {
                    static_cast<void>(key);
                    if (unticked(child, item)) { return true; }
                }
                return false;
            }
            if (!list || !positional_bundle(source)) { return false; }
            for (auto item : source)
            {
                if (unticked(child, item)) { return true; }
            }
            return false;
        }

        [[nodiscard]] bool bundle_requires_authored(TSRoleTypeRef type,
                                                    nb::handle source)
        {
            const auto &schema = schema_of(type, "TSB authored-delta query");
            const bool mapping = nb::isinstance<nb::dict>(source);
            validate_bundle_source(type, source, mapping);
            nb::dict fields;
            if (mapping) { fields = nb::cast<nb::dict>(source); }
            const auto &layout = static_cast<const FixedTSBDataLayout &>(
                layout_of(type, "TSB authored-delta query"));
            for (std::size_t index = 0; index < schema.field_count(); ++index)
            {
                nb::object item = bundle_field_source(
                    source, mapping, fields, schema.fields()[index].name, index);
                if (!item.is_valid() || item.is_none()) { continue; }
                if (requires_authored(layout.field(index).type, item))
                {
                    return true;
                }
            }
            return false;
        }

        [[nodiscard]] Value bundle_delta_from_python(TSRoleTypeRef type,
                                                     nb::handle source,
                                                     bool authored)
        {
            const auto &schema = schema_of(type, "TSB delta_from_python");
            const bool mapping = nb::isinstance<nb::dict>(source);
            validate_bundle_source(type, source, mapping);
            nb::dict fields;
            if (mapping) { fields = nb::cast<nb::dict>(source); }
            const auto &layout = static_cast<const FixedTSBDataLayout &>(
                layout_of(type, "TSB delta_from_python"));
            BundleBuilder builder{binding_for(
                authored ? schema.authored_delta_schema
                         : schema.delta_value_schema,
                "TSB delta_from_python")};
            bool ticks = false;
            for (std::size_t index = 0; index < schema.field_count(); ++index)
            {
                nb::object item = bundle_field_source(
                    source, mapping, fields, schema.fields()[index].name, index);
                if (!item.is_valid() || item.is_none()) { continue; }
                Value child =
                    build_delta(layout.field(index).type, item, authored);
                if (child.has_value())
                {
                    builder.set(index, std::move(child));
                    ticks = true;
                }
            }
            // ``{"p": None}`` names a field and ticks nothing, so it is no
            // delta; ``{}`` is one, which validates a fresh bundle
            // (hgraph#2497). An instance of the scalar is a whole value.
            if (!ticks && (mapping || positional_bundle(source)) && nb::len(source) != 0 && !read_as_released())
            {
                return Value{*schema.delta_value_schema};
            }
            return builder.build();
        }

        void apply_bundle_result(const TSOutputView &output, nb::handle result)
        {
            const bool mapping = nb::isinstance<nb::dict>(result);
            const bool positional = positional_bundle(result);
            if (!mapping && !positional)
            {
                apply_replacement_result(output, result);
                return;
            }
            const auto type = output.storage_type();
            const auto &schema = schema_of(type, "TSB apply result");
            const auto &layout = static_cast<const FixedTSBDataLayout &>(
                layout_of(type, "TSB apply result"));
            auto bundle_out = output.as_bundle();
            const auto apply_field = [&](std::size_t index, nb::handle item) {
                if (item.is_none()) { return; }
                python_ops_for(layout.field(index).type)
                    .apply_result_impl(bundle_out.at(index), borrow(item));
            };
            if (positional)
            {
                validate_bundle_source(type, result, false);
                const auto fields = nb::borrow<nb::sequence>(result);
                for (std::size_t index = 0; index < schema.field_count(); ++index)
                    apply_field(index, fields[index]);
            }
            else
            {
                for (auto [key, item] : nb::cast<nb::dict>(result))
                {
                    if (item.is_none()) { continue; }
                    const auto name = nb::cast<std::string>(key);
                    std::size_t index = schema.field_count();
                    for (std::size_t candidate = 0; candidate < schema.field_count();
                         ++candidate)
                    {
                        const char *field_name = schema.fields()[candidate].name;
                        if (field_name != nullptr && name == field_name)
                        {
                            index = candidate;
                            break;
                        }
                    }
                    if (index == schema.field_count())
                    {
                        throw std::invalid_argument(
                            "TSB apply result names unknown field '" + name + "'");
                    }
                    apply_field(index, item);
                }
            }
            // An explicit empty patch initializes a fresh bundle. A nonempty
            // sequence/mapping of omitted (None) fields does not publish.
            if (nb::len(result) == 0 && !output.valid())
                output.data_view().begin_mutation(output.evaluation_time()).mark_empty_delta();
        }

        void apply_delta_result(const TSOutputView &output, nb::handle result)
        {
            Value delta = delta_from_python(output.storage_type(), result);
            if (!delta.has_value()) { return; }
            const auto &ops = output.data_view().ops();
            if (!ops.delta_has_effect_impl(output, delta.view())) { return; }
            ops.apply_delta_impl(output, delta.view());
        }
    }  // namespace

    const PythonTSDataOps &python_ts_data_ops_for(const TSDataOps &ops) noexcept
    {
        // A table lookup by the family the factory recorded, on the bridge;
        // a strategy that recorded none answers the type layer's throwing
        // default, so callers dispatch without null branching.
        switch (ops.python_family)
        {
            case PythonTSDataFamily::atomic: return atomic_python_ts_data_ops();
            case PythonTSDataFamily::ref: return ref_python_ts_data_ops();
            case PythonTSDataFamily::set: return set_python_ts_data_ops();
            case PythonTSDataFamily::dict: return dict_python_ts_data_ops();
            case PythonTSDataFamily::list: return list_python_ts_data_ops();
            case PythonTSDataFamily::bundle: return bundle_python_ts_data_ops();
            case PythonTSDataFamily::window: return window_python_ts_data_ops();
            case PythonTSDataFamily::target_link: return target_link_python_ts_data_ops();
            case PythonTSDataFamily::none: break;
        }
        return ts_data_detail::missing_python_ts_data_ops();
    }

    const PythonTSDataOps &atomic_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&never_requires_authored>,
            .delta_from_python_impl = &ts_delta_from_python_slot<&atomic_delta_from_python>,
            .apply_result_impl = &ts_apply_result_slot<&apply_replacement_result>,
        };
        return ops;
    }

    const PythonTSDataOps &ref_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&never_requires_authored>,
            .delta_from_python_impl = &ts_delta_from_python_slot<&atomic_delta_from_python>,
            .apply_result_impl = &ts_apply_result_slot<&apply_ref_result>,
        };
        return ops;
    }

    const PythonTSDataOps &set_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&never_requires_authored>,
            .delta_from_python_impl = &ts_delta_from_python_slot<&set_delta_from_python>,
            .apply_result_impl = &ts_apply_result_slot<&apply_set_result>,
        };
        return ops;
    }

    const PythonTSDataOps &dict_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&dict_requires_authored>,
            .delta_from_python_impl = &ts_delta_from_python_slot<&dict_delta_from_python>,
            .apply_result_impl = &ts_apply_result_slot<&apply_dict_result>,
            .present_recorded_impl = &present_recorded_dict,
        };
        return ops;
    }

    const PythonTSDataOps &list_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&list_requires_authored>,
            .delta_from_python_impl = &ts_delta_from_python_slot<&list_delta_from_python>,
            .apply_result_impl = &ts_apply_result_slot<&apply_list_result>,
            .present_recorded_impl = &present_recorded_list,
        };
        return ops;
    }

    const PythonTSDataOps &bundle_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&bundle_requires_authored>,
            .delta_from_python_impl = &ts_delta_from_python_slot<&bundle_delta_from_python>,
            .apply_result_impl = &ts_apply_result_slot<&apply_bundle_result>,
            .present_recorded_impl = &present_recorded_bundle,
        };
        return ops;
    }

    const PythonTSDataOps &window_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&window_requires_authored>,
            .delta_from_python_impl = &ts_delta_from_python_slot<&window_delta_from_python>,
            .apply_result_impl = &ts_apply_result_slot<&apply_delta_result>,
            .present_recorded_impl = &present_recorded_window,
        };
        return ops;
    }

    // -- target links: authoring lands on the bound target through the
    //    target's own family; the link's canonical data type selects it.
    namespace
    {
        [[nodiscard]] TSRoleTypeRef target_link_canonical_data_type(TSRoleTypeRef type)
        {
            if (type.schema() == nullptr)
            {
                throw std::logic_error("target-link Python conversion requires a resolved schema");
            }
            return TSDataPlanFactory::instance().data_type_for(type.schema()).as_role();
        }

        [[nodiscard]] bool target_link_requires_authored_delta(TSRoleTypeRef type, nb::handle source)
        {
            return requires_authored(target_link_canonical_data_type(type), source);
        }

        [[nodiscard]] Value target_link_delta_from_python(TSRoleTypeRef type, nb::handle source, bool authored)
        {
            return build_delta(target_link_canonical_data_type(type), source, authored);
        }

        void target_link_apply_python_result(const TSOutputView &output, nb::handle result)
        {
            const auto &ops = output.data_view().ops();
            auto target = ts_input_seams::target_link_delta_target(ops.context, output);
            apply_python_result(target, result);
            ts_input_seams::sync_target_link_after_write(output, target);
        }
    }  // namespace

    const PythonTSDataOps &target_link_python_ts_data_ops() noexcept
    {
        static const PythonTSDataOps ops{
            .requires_authored_delta_impl = &ts_requires_authored_slot<&target_link_requires_authored_delta>,
            .delta_from_python_impl       = &ts_delta_from_python_slot<&target_link_delta_from_python>,
            .apply_result_impl            = &ts_apply_result_slot<&target_link_apply_python_result>,
        };
        return ops;
    }

    Value delta_from_python(const TSValueTypeMetaData *schema,
                            nb::handle source)
    {
        if (schema == nullptr)
        {
            throw std::invalid_argument("delta_from_python requires a schema");
        }
        return delta_from_python(
            TSDataPlanFactory::instance().data_type_for(schema).as_role(), source);
    }

    namespace
    {
        [[nodiscard]] Value realized_delta(TSRoleTypeRef type, nb::handle source, bool initial)
        {
            // Delta builders must all resolve against one realization.  In
            // particular, a TSD whose key/value schema is a polymorphic Bundle
            // needs the builder and every converted concrete leaf to share the
            // same closed-union binding.  Conversion can also run on an external
            // push thread, where the graph's realization scope is not installed,
            // so capture one for the complete recursive conversion rather than
            // allowing individual leaves to capture unrelated snapshots.
            std::shared_ptr<const TypeRealizationSnapshot> conversion_snapshot;
            const auto *snapshot = active_type_realization();
            if (snapshot == nullptr)
            {
                conversion_snapshot =
                    TypeRealizationSnapshot::capture(TypeRegistry::instance());
                snapshot = conversion_snapshot.get();
            }
            TypeRealizationScope realization_scope{snapshot};
            return build_delta(type, source, !initial && requires_authored(type, source));
        }
    }  // namespace

    Value delta_from_python(TSRoleTypeRef type, nb::handle source)
    {
        return realized_delta(type, source, false);
    }

    Value initial_delta_from_python(const TSValueTypeMetaData &schema, nb::handle source)
    {
        return realized_delta(TSDataPlanFactory::instance().data_type_for(&schema).as_role(), source, true);
    }

    bool holds_unticked_position(const TSValueTypeMetaData &schema, nb::handle source)
    {
        return holds_unticked_position(TSDataPlanFactory::instance().data_type_for(&schema).as_role(), source);
    }

    std::vector<std::optional<Value>> replay_deltas_from_python(
        const TSValueTypeMetaData &schema, const nb::list &values, DateTime start_time)
    {
        if (start_time < MIN_ST) { throw std::invalid_argument("set_replay requires a valid start time"); }
        const auto snapshot = TypeRealizationSnapshot::capture(TypeRegistry::instance());
        TypeRealizationScope scope{snapshot.get()};
        TSOutput authored{schema};
        TSInput observed{TSInputBuilderFactory::checked_builder_for(schema, TSEndpointSchema::peered(&schema))};
        observed.view(nullptr, start_time - MIN_TD).bind_output(authored.view(start_time - MIN_TD));

        std::vector<std::optional<Value>> deltas;
        deltas.reserve(nb::len(values));
        auto now = start_time;
        for (nb::handle item : values)
        {
            if (item.is_none()) { deltas.emplace_back(std::nullopt); }
            else
            {
                // Check the authored shape before applying state-dependent changes.
                static_cast<void>(delta_from_python(&schema, item));
                auto output = authored.view(now);
                apply_python_result(output, item);
                // A size change or final positional clear can leave the whole list
                // without a value. Replay the edit so subsequent ticks see the same
                // extent and holes as the original owner.
                const bool list_edit = schema.kind == TSTypeKind::TSL &&
                    output.data_view().tracking().last_modified_time == now;
                deltas.emplace_back((list_edit || output.modified())
                                        ? std::optional<Value>{capture_delta_with_members(observed.view(nullptr, now))}
                                        : std::nullopt);
            }
            now += MIN_TD;
        }
        return deltas;
    }

    void apply_python_result(const TSOutputView &output, nb::handle result)
    {
        if (result.is_none()) { return; }
        // RFC 0050: only a ``TS[Optional[...]]`` has a tick for ``Null``. A
        // collection or a reference given it whole is refused here; an
        // atomic child is refused where it is written.
        if (const auto *schema = output.schema(); schema != nullptr && schema->kind != TSTypeKind::TS)
        {
            require_null_admitted(nullptr, result);
        }
        python_ops_for(output.storage_type())
            .apply_result_impl(output, borrow(result));
    }
}  // namespace hgraph::python_bridge
