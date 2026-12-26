#include "whole_value_write.h"

#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/specialized_views.h>

#include "../../metadata/detail/window_change.h"
#include "collection_materialization.h"

#include <stdexcept>
#include <string>

namespace hgraph::detail
{
    namespace
    {
        using Mode = WholeValueWrite::Mode;

        /** What a write lands on. ``data`` is null for a child that the write
            would create: its type is known, and it holds nothing yet. */
        struct Target
        {
            TSRoleTypeRef type;
            const void   *data{nullptr};

            [[nodiscard]] const TSValueTypeMetaData &schema() const { return *type.schema(); }
            [[nodiscard]] const TSDataOps &ops() const { return type.ops_ref(); }
            [[nodiscard]] TSDataView view() const { return TSDataView{type, data}; }

            template <typename Layout = TSDataLayout>
            [[nodiscard]] const Layout &layout() const
            {
                return static_cast<const Layout &>(*ops().layout_impl(ops().context));
            }
        };

        [[nodiscard]] Target target_of(const TSDataView &view) { return Target{view.storage_type(), view.data()}; }

        void require(const Target &target, const ValueView &source, Mode mode);

        [[noreturn]] void refuse(const Target &target, const char *reason)
        {
            throw std::invalid_argument("whole-value write to '" + std::string{target.schema().name()} + "' " + reason);
        }

        void require_atomic(const Target &target, const ValueView &source)
        {
            const auto bound = target.layout().value_binding;
            if (atomic_value_binding_compatible(source.binding(), bound)) { return; }
            // The write takes the value out of a non-empty owner.
            const ValueView owned = owned_source_value(source, bound);
            if (!owned.has_value() || !atomic_value_binding_compatible(owned.binding(), bound))
            {
                refuse(target, "requires the bound value schema");
            }
        }

        void require_set(const Target &target, const ValueView &source)
        {
            const auto *element = target.layout<TSSDataLayout>().key_binding.schema();
            if (source.schema() != target.schema().value_schema &&
                (source.schema()->try_value_kind() != ValueTypeKind::Set ||
                 !key_schemas_storage_equivalent(source.schema()->element_type, element)))
            {
                refuse(target, "requires the set value schema");
            }
            validate_replacement_keys(source.schema()->element_type, element, source.as_set().values());
        }

        // The value schema of a window names neither its period nor whether
        // every sample is set, so both are properties of the source value.
        void require_window(const Target &target, const ValueView &source, Mode mode)
        {
            if (source.schema()->try_value_kind() != ValueTypeKind::List)
            {
                refuse(target, "requires a list-shaped source value");
            }
            if (mode == Mode::Move && source.schema()->element_type != target.schema().value_type)
            {
                refuse(target, "requires a list of the window element type for a move");
            }
            const auto samples = source.as_indexed_view();
            const auto period  = target.schema().period();
            if (period != 0 && samples.size() > period)
            {
                throw std::length_error("TSW fixed window source exceeds the configured period");
            }
            const auto element = target.layout<TSWDataLayout>().element_binding;
            for (std::size_t index = 0; index < samples.size(); ++index)
            {
                const auto sample = samples.at(index);
                if (!sample.has_value()) { refuse(target, "requires every window sample to be set"); }
                if (!ts_data_detail::window_accepts_sample(element, sample))
                {
                    refuse(target, "requires a compatible window sample");
                }
            }
        }

        void require_indexed(const Target &target, const ValueView &source, Mode mode)
        {
            const auto &ops = target.ops();
            if (source.schema() != target.schema().value_schema) { refuse(target, "requires the parent value schema"); }
            const auto        values   = source.as_indexed_view();
            const std::size_t existing = target.data != nullptr ? ops.indexed_child_count_impl(ops.context, target.data) : 0;
            if (target.data != nullptr && !target.schema().is_unbounded_tsl() && values.size() != existing)
            {
                refuse(target, "has the wrong child count");
            }
            for (std::size_t index = 0; index < values.size(); ++index)
            {
                // An unset source child is skipped by the write.
                const auto value = values.at(index);
                if (!value.has_value()) { continue; }
                // Indexed reads of an assembled output may already have
                // projected through a link, hiding an unbound endpoint.
                if (ops.is_input_binding && index < existing)
                {
                    require(target_of(target_child_from_input_storage(target.view(), index)), value, mode);
                    continue;
                }
                require(Target{ops.indexed_child_binding_impl(ops.context, target.data, index),
                               index < existing ? ops.indexed_child_memory_impl(ops.context, target.data, index) : nullptr},
                        value, mode);
            }
            // An assembled endpoint can expose writable fields without
            // implementing a whole write of its own.
            if ((mode == Mode::Copy && ops.copy_value_from_impl == &ts_data_detail::missing_copy_value_from) ||
                (mode == Mode::Move && ops.move_value_from_impl == &ts_data_detail::missing_move_value_from))
            {
                throw std::logic_error("indexed target does not support the requested whole-value write");
            }
        }

        /** The child that writing ``key`` lands on. */
        [[nodiscard]] Target entry_target(const Target &dict, const ValueView &key)
        {
            const Target by_type{dict.layout<TSDDataLayout>().element_type};
            // Only a forwarding link inside an existing child needs its
            // memory, so every other child is checked without a lookup.
            const auto kind = by_type.schema().kind;
            if (dict.data == nullptr || (!by_type.ops().is_target_link && kind != TSTypeKind::TSB &&
                                         kind != TSTypeKind::TSL && kind != TSTypeKind::TSD))
            {
                return by_type;
            }
            const auto view    = dict.view();
            const auto entries = view.as_dict();
            const auto slot    = entries.find_slot(key);
            return slot != TS_DATA_NO_CHILD_ID ? target_of(entries.at_slot(slot)) : by_type;
        }

        void require_dict(const Target &target, const ValueView &source, Mode mode)
        {
            const auto &layout = target.layout<TSDDataLayout>();
            const auto *held   = layout.value_binding.schema();
            const auto *given  = source.schema();
            if (given != held && (given->try_value_kind() != ValueTypeKind::Map ||
                                  !key_schemas_storage_equivalent(given->key_type, held->key_type) ||
                                  !key_schemas_storage_equivalent(given->element_type, held->element_type)))
            {
                refuse(target, "requires the map value schema");
            }
            const auto entries = source.as_map();
            validate_replacement_keys(given->key_type, layout.key_binding.schema(), entries.keys());
            if (mode == Mode::Move &&
                layout.element_type.ops_ref().move_value_from_impl == &ts_data_detail::missing_move_value_from)
            {
                throw std::logic_error(
                    "TSDDataMutationView::move_value_from cannot relocate non-movable child TSData; update nested "
                    "time-series collections in place");
            }
            const auto child_value = Target{layout.element_type}.layout().value_binding;
            for (const auto [key, value] : entries.items())
            {
                // A copy keeps the key and invalidates the child (TS-19).
                if (!value.has_value() && mode == Mode::Copy) { continue; }
                if (value.has_value() && value.schema() != child_value.schema() &&
                    key_schemas_storage_equivalent(value.schema(), child_value.schema()))
                {
                    // The write converts a wrapped payload, or invalidates the child.
                    ConvertedKeyView converted;
                    if (try_convert_key_for_lookup(converted, child_value, value))
                    {
                        require(entry_target(target, key), converted.view, Mode::Copy);
                    }
                    continue;
                }
                require(entry_target(target, key), value, mode);
            }
        }

        void require(const Target &target, const ValueView &source, Mode mode)
        {
            if (!source.has_value()) { refuse(target, "requires a live source value"); }
            if (target.ops().is_target_link)
            {
                // A newly created child has no bound output to write through.
                const auto *link = target.data != nullptr ? mutable_target_link_storage(target.view()) : nullptr;
                if (link == nullptr || !link->target_output().bound())
                {
                    throw std::logic_error("TSInput target-link write-through requires a bound target output");
                }
                require(target_of(link->target_output().data_view()), source, mode);
                return;
            }
            switch (target.schema().kind)
            {
            case TSTypeKind::TSB:
            case TSTypeKind::TSL: require_indexed(target, source, mode); return;
            case TSTypeKind::TSD: require_dict(target, source, mode); return;
            case TSTypeKind::TSW: require_window(target, source, mode); return;
            case TSTypeKind::TSS: require_set(target, source); return;
            case TSTypeKind::TS:
            case TSTypeKind::REF:
            case TSTypeKind::SIGNAL: require_atomic(target, source); return;
            }
        }
    }  // namespace

    void WholeValueWrite::require_accepted(const TSDataView &target, const ValueView &source, Mode mode)
    {
        require(target_of(target), source, mode);
    }

    void WholeValueWrite::require_entry_accepted(const TSDDataView &dict, const ValueView &key, const ValueView &value)
    {
        require(entry_target(target_of(dict.base()), key), value, Mode::Copy);
    }

    bool WholeValueWrite::write(TSDataMutationView &target, const ValueView &source, Mode mode)
    {
        return target.write_accepted(source, mode == Mode::Move);
    }
}  // namespace hgraph::detail
