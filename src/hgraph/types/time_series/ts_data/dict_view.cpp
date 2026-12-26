#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>

#include "collection_materialization.h"
#include "whole_value_write.h"

#include <stdexcept>
#include <utility>
#include <vector>

namespace hgraph
{
    TSDDataView::TSDDataView(TSDataView view)
        : storage_(view.storage_ref(), TSTypeKind::TSD)
    {
    }

    TSDataView TSDDataView::base() const noexcept
    {
        return TSDataView{storage_.storage_ref()};
    }

    const TSValueTypeMetaData *TSDDataView::schema() const noexcept
    {
        return base().schema();
    }

    const TSDDataLayout &TSDDataView::layout() const
    {
        return static_cast<const TSDDataLayout &>(base().layout());
    }

    ValueView TSDDataView::value() const
    {
        return base().value();
    }

    ValueView TSDDataView::delta_value(DateTime evaluation_time) const
    {
        return base().delta_value(evaluation_time);
    }

    DateTime TSDDataView::last_modified_time() const
    {
        return base().last_modified_time();
    }

    bool TSDDataView::modified(DateTime evaluation_time) const
    {
        return base().modified(evaluation_time);
    }

    bool TSDDataView::structural_delta_current(DateTime evaluation_time) const
    {
        const auto &ops = dict_ops();
        return ops.structural_delta_current_impl(ops.context, storage_.data(), evaluation_time);
    }

    void TSDDataView::subscribe(Notifiable *observer) const
    {
        base().subscribe(observer);
    }

    void TSDDataView::unsubscribe(Notifiable *observer) const
    {
        base().unsubscribe(observer);
    }

    bool TSDDataView::has_observers() const
    {
        return base().has_observers();
    }

    std::size_t TSDDataView::observer_count() const
    {
        return base().observer_count();
    }

    std::size_t TSDDataView::size() const
    {
        const auto &ops = dict_ops();
        return ops.size_impl(ops.context, storage_.data());
    }

    bool TSDDataView::empty() const
    {
        return size() == 0;
    }

    std::size_t TSDDataView::slot_capacity() const
    {
        const auto &ops = dict_ops();
        return ops.slot_capacity_impl(ops.context, storage_.data());
    }

    bool TSDDataView::slot_occupied(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        return ops.slot_occupied_impl(ops.context, storage_.data(), slot);
    }

    bool TSDDataView::slot_live(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        return ops.slot_live_impl(ops.context, storage_.data(), slot);
    }

    bool TSDDataView::slot_added(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        return ops.slot_added_impl(ops.context, storage_.data(), slot);
    }

    bool TSDDataView::slot_removed(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        return ops.slot_removed_impl(ops.context, storage_.data(), slot);
    }

    bool TSDDataView::slot_published(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        if (ops.slot_published_impl != nullptr)
        {
            return ops.slot_published_impl(ops.context, storage_.data(), slot);
        }
        return slot_removed(slot) || (slot_live(slot) && at_slot(slot).has_current_value());
    }

    std::size_t TSDDataView::next_added_slot(std::size_t previous) const
    {
        const auto &ops = dict_ops();
        return ops.next_added_slot_impl(ops.context, storage_.data(), previous);
    }

    std::size_t TSDDataView::next_removed_slot(std::size_t previous) const
    {
        const auto &ops = dict_ops();
        return ops.next_removed_slot_impl(ops.context, storage_.data(), previous);
    }

    bool TSDDataView::slot_modified(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        return ops.slot_modified_impl(ops.context, storage_.data(), slot);
    }

    bool TSDDataView::membership_slot_added(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        return ops.membership_slot_added_impl(ops.context, storage_.data(), slot);
    }
    bool TSDDataView::membership_slot_removed(std::size_t slot) const
    {
        const auto &ops = dict_ops();
        return ops.membership_slot_removed_impl(ops.context, storage_.data(), slot);
    }
    std::size_t TSDDataView::next_membership_added_slot(std::size_t previous) const
    {
        const auto &ops = dict_ops();
        return ops.next_membership_added_slot_impl(ops.context, storage_.data(), previous);
    }
    std::size_t TSDDataView::next_membership_removed_slot(std::size_t previous) const
    {
        const auto &ops = dict_ops();
        return ops.next_membership_removed_slot_impl(ops.context, storage_.data(), previous);
    }

    std::size_t TSDDataView::next_modified_slot(std::size_t previous, std::size_t limit) const
    {
        const auto &ops = dict_ops();
        return ops.next_modified_slot_impl(ops.context, storage_.data(), previous, limit);
    }

    ValueView TSDDataView::key_at_slot(std::size_t slot) const
    {
        if (!slot_occupied(slot)) { throw std::out_of_range("TSDDataView::key_at_slot: slot is not occupied"); }
        const auto &ops = dict_ops();
        return ops.key_at_slot_impl(ops.context, storage_.data(), slot);
    }

    ValueView TSDDataView::removed_key_at_slot(std::size_t slot) const
    {
        if (!slot_removed(slot))
        {
            throw std::out_of_range("TSDDataView::removed_key_at_slot: slot is not removed");
        }
        const auto &ops = dict_ops();
        return ops.key_at_slot_impl(ops.context, storage_.data(), slot);
    }

    bool TSDDataView::contains(const ValueView &key) const
    {
        const auto &ops = dict_ops();
        return ops.contains_impl(ops.context, storage_.data(), key);
    }

    std::size_t TSDDataView::find_slot(const ValueView &key) const
    {
        const auto &ops = dict_ops();
        return ops.find_slot_impl(ops.context, storage_.data(), key);
    }

    std::size_t TSDDataView::find_stored_slot(const ValueView &key) const
    {
        const auto &ops = dict_ops();
        return ops.find_stored_slot_impl(ops.context, storage_.data(), key);
    }

    TSDataView TSDDataView::at_slot(std::size_t slot) const
    {
        if (!slot_occupied(slot)) { throw std::out_of_range("TSDDataView::at_slot: slot is not occupied"); }
        const auto &ops = dict_ops();
        const auto child_type = ops.child_binding_at_slot_impl != nullptr
                                    ? ops.child_binding_at_slot_impl(ops.context, storage_.data(), slot)
                                    : layout().element_type;
        const auto *child_memory = ops.child_at_slot_impl(ops.context, storage_.data(), slot);
        auto        parent       = base();
        if (!parent.ops().allows_mutation) { return TSDataView{child_type, child_memory}; }
        return TSDataView{child_type, child_memory, parent, slot};
    }

    TSDataView TSDDataView::at(const ValueView &key) const
    {
        const auto slot = find_slot(key);
        if (slot == TS_DATA_NO_CHILD_ID) { return TSDataView{layout().element_type, static_cast<const void *>(nullptr)}; }
        return at_slot(slot);
    }

    TSDataView TSDDataView::operator[](const ValueView &key) const
    {
        return at(key);
    }

    Range<ValueView> TSDDataView::keys() const
    {
        const auto &ops = dict_ops();
        return ops.make_values_range_impl(ops.context, storage_.data());
    }

    Range<TSDataView> TSDDataView::values() const
    {
        const auto &ops = dict_ops();
        return ops.make_ts_values_range_impl(ops.context, storage_.data());
    }

    KeyValueRange<ValueView, TSDataView> TSDDataView::items() const
    {
        const auto &ops = dict_ops();
        return ops.make_ts_kv_range_impl(ops.context, storage_.data());
    }

    Range<ValueView> TSDDataView::valid_keys() const
    {
        const auto &ops = dict_ops();
        return ops.make_valid_keys_range_impl(ops.context, storage_.data());
    }

    Range<TSDataView> TSDDataView::valid_values() const
    {
        const auto &ops = dict_ops();
        return ops.make_valid_ts_values_range_impl(ops.context, storage_.data());
    }

    KeyValueRange<ValueView, TSDataView> TSDDataView::valid_items() const
    {
        const auto &ops = dict_ops();
        return ops.make_valid_ts_kv_range_impl(ops.context, storage_.data());
    }

    Range<ValueView> TSDDataView::modified_keys(DateTime evaluation_time) const
    {
        if (!modified(evaluation_time)) { return empty_value_range(); }
        const auto &ops = dict_ops();
        return ops.make_modified_keys_range_impl(ops.context, storage_.data());
    }

    Range<TSDataView> TSDDataView::modified_values(DateTime evaluation_time) const
    {
        if (!modified(evaluation_time)) { return empty_ts_data_range(); }
        const auto &ops = dict_ops();
        return ops.make_modified_ts_values_range_impl(ops.context, storage_.data());
    }

    KeyValueRange<ValueView, TSDataView> TSDDataView::modified_items(DateTime evaluation_time) const
    {
        if (!modified(evaluation_time)) { return empty_ts_data_kv_range(); }
        const auto &ops = dict_ops();
        return ops.make_modified_ts_kv_range_impl(ops.context, storage_.data());
    }

    Range<ValueView> TSDDataView::added_keys() const
    {
        const auto &ops = dict_ops();
        return ops.make_added_values_range_impl(ops.context, storage_.data());
    }

    Range<TSDataView> TSDDataView::added_values() const
    {
        const auto &ops = dict_ops();
        return ops.make_added_ts_values_range_impl(ops.context, storage_.data());
    }

    KeyValueRange<ValueView, TSDataView> TSDDataView::added_items() const
    {
        const auto &ops = dict_ops();
        return ops.make_added_ts_kv_range_impl(ops.context, storage_.data());
    }

    Range<ValueView> TSDDataView::removed_keys() const
    {
        const auto &ops = dict_ops();
        return ops.make_removed_values_range_impl(ops.context, storage_.data());
    }

    Range<TSDataView> TSDDataView::removed_values() const
    {
        const auto &ops = dict_ops();
        return ops.make_removed_ts_values_range_impl(ops.context, storage_.data());
    }

    KeyValueRange<ValueView, TSDataView> TSDDataView::removed_items() const
    {
        const auto &ops = dict_ops();
        return ops.make_removed_ts_kv_range_impl(ops.context, storage_.data());
    }

    TSSDataView TSDDataView::key_set() const
    {
        const auto key_set_type = layout().key_set_type;
        if (!key_set_type)
        {
            throw std::logic_error("TSDDataView::key_set requires a key-set binding");
        }
        return TSSDataView{TSDataView{key_set_type, storage_.data()}};
    }

    TSDDataMutationView TSDDataView::begin_mutation(DateTime evaluation_time) const
    {
        return TSDDataMutationView{base(), evaluation_time};
    }

    Range<ValueView> TSDDataView::empty_value_range() noexcept
    {
        return Range<ValueView>{.context = nullptr, .memory = nullptr, .limit = 0, .predicate = nullptr,
                                .projector = nullptr};
    }

    Range<TSDataView> TSDDataView::empty_ts_data_range() noexcept
    {
        return Range<TSDataView>{.context = nullptr, .memory = nullptr, .limit = 0, .predicate = nullptr,
                                 .projector = nullptr};
    }

    KeyValueRange<ValueView, TSDataView> TSDDataView::empty_ts_data_kv_range() noexcept
    {
        return KeyValueRange<ValueView, TSDataView>{.context = nullptr, .memory = nullptr, .limit = 0,
                                                    .predicate = nullptr, .projector = nullptr};
    }

    const TSDDataOps &TSDDataView::dict_ops() const
    {
        return storage_.ops();
    }

    TSDDataMutationView::TSDDataMutationView(TSDataView view, DateTime evaluation_time)
        : TSDDataView(TSDataView{view.storage_ref()}),
          mutation_(view.begin_mutation(evaluation_time))
    {
        if (view.schema() == nullptr || view.schema()->kind != TSTypeKind::TSD)
        {
            throw std::invalid_argument("TSDDataMutationView requires a TSD TSData kind");
        }
    }

    TSDDataMutationView::TSDDataMutationView(TSDDataMutationView &&) noexcept = default;

    TSDDataMutationView::~TSDDataMutationView() noexcept = default;

    TSDDataView TSDDataMutationView::view()
    {
        return TSDDataView{base()};
    }

    DateTime TSDDataMutationView::current_mutation_time() const
    {
        return mutation_.current_mutation_time();
    }

    void TSDDataMutationView::reserve(std::size_t capacity)
    {
        const auto &ops = dict_ops();
        ops.reserve_impl(ops.context, mutation_.mutable_data(), capacity);
    }

    void TSDDataMutationView::touch()
    {
        const auto &ops = dict_ops();
        if (ops.touch_impl(ops.context, mutation_.mutable_data(), current_mutation_time()))
        {
            mutation_.mark_modified();
        }
    }

    TSDataView TSDDataMutationView::at(const ValueView &key)
    {
        const auto &ops    = dict_ops();
        const auto  result = ops.insert_key_impl(ops.context, mutation_.mutable_data(), key, current_mutation_time());
        apply_slot_mutation_result(mutation_, result);
        return at_slot(result.slot);
    }

    TSDataView TSDDataMutationView::operator[](const ValueView &key)
    {
        return at(key);
    }

    void TSDDataMutationView::set(const ValueView &key, const ValueView &value)
    {
        // A refused value must not leave a new key behind.
        using detail::WholeValueWrite;
        WholeValueWrite::require_entry_accepted(*this, key, value);
        auto child = at(key).begin_mutation(current_mutation_time());
        static_cast<void>(WholeValueWrite::write(child, value, WholeValueWrite::Mode::Copy));
    }

    bool TSDDataMutationView::erase(const ValueView &key)
    {
        const auto &ops    = dict_ops();
        const auto  result = ops.remove_key_impl(ops.context, mutation_.mutable_data(), key, current_mutation_time());
        apply_slot_mutation_result(mutation_, result);
        return result.changed;
    }

    bool TSDDataMutationView::erase_slot(std::size_t slot)
    {
        const auto &ops    = dict_ops();
        const auto  result = ops.remove_slot_impl(ops.context, mutation_.mutable_data(), slot, current_mutation_time());
        apply_slot_mutation_result(mutation_, result);
        return result.changed;
    }

    void TSDDataMutationView::clear()
    {
        // By slot: a NaN key equals no copy of itself (hgraph#2515).
        std::vector<std::size_t> slots;
        for (std::size_t slot = 0; slot < slot_capacity(); ++slot)
        {
            if (slot_live(slot)) { slots.push_back(slot); }
        }
        if (slots.empty())
        {
            touch();
            return;
        }
        for (const auto slot : slots) { static_cast<void>(erase_slot(slot)); }
    }

    namespace
    {
        /** The live slots whose key ``source`` does not hold. */
        std::vector<std::size_t> slots_missing_from(const TSDDataView &dict, const MapView &source,
                                                    ValueTypeRef source_key)
        {
            std::vector<std::size_t> slots;
            for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
            {
                if (dict.slot_live(slot) && !key_collection_contains(source, source_key, dict.key_at_slot(slot)))
                {
                    slots.push_back(slot);
                }
            }
            return slots;
        }

        // A move may relocate only like representations. For a wrapped
        // payload, copy the concrete value without moving out of its owner.
        void replace_child(TSDataMutationView child, const ValueView &value, bool move)
        {
            using detail::WholeValueWrite;
            // A present key can have no published child value (TS-19).
            if (!value.has_value())
            {
                static_cast<void>(child.invalidate());
                return;
            }
            const auto target = child.view().layout().value_binding;
            if (value.schema() != target.schema() &&
                key_schemas_storage_equivalent(value.schema(), target.schema()))
            {
                ConvertedKeyView converted;
                if (!try_convert_key_for_lookup(converted, target, value))
                {
                    static_cast<void>(child.invalidate());
                    return;
                }
                static_cast<void>(WholeValueWrite::write(child, converted.view, WholeValueWrite::Mode::Copy));
            }
            else
            {
                static_cast<void>(
                    WholeValueWrite::write(child, value, move ? WholeValueWrite::Mode::Move : WholeValueWrite::Mode::Copy));
            }
        }
    }

    bool TSDDataMutationView::copy_value_from(const ValueView &source) { return mutation_.copy_value_from(source); }

    bool TSDDataMutationView::copy_accepted(const ValueView &source)
    {
        auto source_map = source.as_map();
        const auto *map_ops = specialized_view_detail::checked_map_ops(source.binding(), "TSD replacement");
        const auto source_key = map_ops->element_binding(map_ops->context, source.data(), 0);
        if (source_map.empty() && empty() && base().has_current_value()) { return false; }
        const bool newly_touched = !modified(current_mutation_time());
        if (source_map.empty() && empty()) { touch(); }
        // Chosen before the writes: a NaN key is found neither in the source
        // nor here, so the entry it held goes and the one written stays.
        const auto removals = slots_missing_from(*this, source_map, source_key);
        for (const auto [key, value] : source_map.items())
        {
            replace_child(at(key).begin_mutation(current_mutation_time()), value, false);
        }
        for (const auto slot : removals) { static_cast<void>(erase_slot(slot)); }

        // A key that was already present and unset changes nothing.
        return newly_touched && modified(current_mutation_time());
    }

    bool TSDDataMutationView::move_value_from(Value &&source)
    {
        return move_value_from(source.view());
    }

    bool TSDDataMutationView::move_value_from(ValueView source) { return mutation_.move_value_from(std::move(source)); }

    bool TSDDataMutationView::move_accepted(const ValueView &source)
    {
        auto source_map = source.as_map();
        const auto *map_ops = specialized_view_detail::checked_map_ops(source.binding(), "TSD replacement");
        const auto source_key = map_ops->element_binding(map_ops->context, source.data(), 0);

        const auto removals = slots_missing_from(*this, source_map, source_key);
        if (source_map.empty() && empty() && base().has_current_value()) { return false; }
        const bool newly_touched = !modified(current_mutation_time());
        if (source_map.empty() && empty()) { touch(); }

        const auto &ops = dict_ops();
        for (auto [key, value] : source_map.items())
        {
            const auto result = ops.insert_key_move_impl(
                ops.context,
                mutation_.mutable_data(),
                key,
                current_mutation_time());
            apply_slot_mutation_result(mutation_, result);

            auto child = at_slot(result.slot);
            replace_child(child.begin_mutation(current_mutation_time()), value, true);
        }

        for (const auto slot : removals) { static_cast<void>(erase_slot(slot)); }

        return newly_touched;
    }

    TSDataView TSDDataMutationView::at_slot(std::size_t slot)
    {
        const auto &ops = dict_ops();
        if (!ops.slot_occupied_impl(ops.context, mutation_.mutable_data(), slot))
        {
            throw std::out_of_range("TSDDataMutationView::at_slot: slot is not occupied");
        }
        const auto child_type = ops.child_binding_at_slot_impl != nullptr
                                    ? ops.child_binding_at_slot_impl(ops.context, mutation_.mutable_data(), slot)
                                    : layout().element_type;
        const auto *child_memory = ops.child_at_slot_impl(ops.context, mutation_.mutable_data(), slot);
        return TSDataView{child_type, child_memory, mutation_.view(), slot};
    }
}  // namespace hgraph
