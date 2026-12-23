#include "../detail/sampled_move.h"

#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_input/detail.h>

#include <algorithm>
#include <utility>

namespace hgraph::detail
{
    namespace
    {
        [[nodiscard]] const SampledMove &move_of(const void *context) noexcept
        {
            return *static_cast<const SampledMove *>(context);
        }

        [[nodiscard]] bool keyed(const TSDataView &data) noexcept
        {
            return data.valid() && (data.ops().kind == TSTypeKind::TSS || data.ops().kind == TSTypeKind::TSD);
        }

        /** Runs ``read`` on the set or dictionary behind ``data``. */
        template <typename Read>
        [[nodiscard]] auto with_members(const TSDataView &data, Read read)
        {
            if (data.ops().kind == TSTypeKind::TSD) { return read(data.as_dict()); }
            return read(data.as_set());
        }

        /** The slot that held ``key`` before the cycle. A member added in the
            cycle was never shown. One removed in it was, and its slot keeps the
            key and the child until the cycle ends. */
        [[nodiscard]] bool slot_shown_before(const SampledMove &move, std::size_t slot)
        {
            const auto &prior = move.prior;
            if (prior.ops().kind == TSTypeKind::TSD)
            {
                const auto dict = prior.as_dict();
                if (!dict.slot_occupied(slot)) { return false; }
                const bool changed = dict.structural_delta_current(move.time);
                return dict.slot_live(slot) ? !(changed && dict.membership_slot_added(slot))
                                            : changed && dict.membership_slot_removed(slot);
            }
            const auto set = prior.as_set();
            if (!set.slot_occupied(slot)) { return false; }
            const bool changed = prior.modified(move.time);
            return set.slot_live(slot) ? !(changed && set.slot_added(slot)) : changed && set.slot_removed(slot);
        }

        [[nodiscard]] std::size_t slot_before(const SampledMove &move, const ValueView &key)
        {
            if (!keyed(move.prior)) { return TS_DATA_NO_CHILD_ID; }
            const auto slot = with_members(move.prior, [&](const auto &members) {
                const auto live = members.find_slot(key);
                const auto found = live < members.slot_capacity() ? live : members.find_stored_slot(key);
                return found < members.slot_capacity() ? found : TS_DATA_NO_CHILD_ID;
            });
            return slot != TS_DATA_NO_CHILD_ID && slot_shown_before(move, slot) ? slot : TS_DATA_NO_CHILD_ID;
        }

        [[nodiscard]] ValueView member_at(const TSDataView &data, std::size_t slot)
        {
            return data.ops().kind == TSTypeKind::TSD ? data.as_dict().key_at_slot(slot) : data.as_set().at_slot(slot);
        }

        [[nodiscard]] bool in_slot(const void *context, const void *, std::size_t slot)
        {
            const auto &move = move_of(context);
            return with_members(move.current, [&](const auto &members) { return members.slot_live(slot); }) &&
                   !showed_before(move, member_at(move.current, slot));
        }

        [[nodiscard]] bool out_slot(const void *context, const void *, std::size_t slot)
        {
            const auto &move = move_of(context);
            if (!slot_shown_before(move, slot)) { return false; }
            if (!keyed(move.current)) { return true; }
            const auto key = member_at(move.prior, slot);
            return !with_members(move.current, [&](const auto &members) { return members.contains(key); });
        }

        [[nodiscard]] bool withdrawn_slot(const void *context, const void *memory, std::size_t slot)
        {
            return move_of(context).prior.as_dict().slot_published(slot) && out_slot(context, memory, slot);
        }

        [[nodiscard]] ValueView current_member(const void *context, const void *, std::size_t slot)
        {
            return member_at(move_of(context).current, slot);
        }

        [[nodiscard]] ValueView prior_member(const void *context, const void *, std::size_t slot)
        {
            return member_at(move_of(context).prior, slot);
        }

        [[nodiscard]] TSDataView prior_child(const void *context, const void *, std::size_t slot)
        {
            const auto dict = move_of(context).prior.as_dict();
            return dict.at_slot(slot);
        }

        [[nodiscard]] std::pair<ValueView, TSDataView> prior_item(const void *context, const void *memory,
                                                                  std::size_t slot)
        {
            return {prior_member(context, memory, slot), prior_child(context, memory, slot)};
        }

        [[nodiscard]] std::size_t capacity(const TSDataView &data)
        {
            return keyed(data) ? with_members(data, [](const auto &members) { return members.slot_capacity(); }) : 0;
        }

        [[nodiscard]] std::size_t child_count(const TSDataView &data)
        {
            return data.ops().kind == TSTypeKind::TSB ? data.as_bundle().size() : data.as_list().size();
        }

        /** The positions the prior producer had before the cycle. A growing list
            that shrinks in the cycle keeps the ones it dropped until the cycle
            ends. One it adds in the cycle was never shown. */
        [[nodiscard]] std::size_t child_count_before(const SampledMove &move)
        {
            const auto &prior = move.prior;
            return prior.ops().kind == TSTypeKind::TSB ? prior.as_bundle().size()
                                                       : prior.as_list().previous_size(move.time);
        }

        [[nodiscard]] TSDataView child_before(const TSDataView &prior, std::size_t index)
        {
            // Input-shaped storage keeps a link per child, which knows whether
            // the child itself moved in this cycle.
            if (has_input_children(prior)) { return target_child_from_input_storage(prior, index); }
            return index < child_count(prior) ? prior.indexed_child_at(index) : prior.as_list().retained_at(index);
        }
    }  // namespace

    TSDataView shown_before(const TSDataView &endpoint, DateTime time)
    {
        const auto *link = target_link_storage(endpoint);
        if (link == nullptr) { return endpoint.borrowed_ref(); }
        return link->structural_transition_active() && link->structural_transition_time() == time
                   ? link->previous_target_view()
                   : link->producer_view();
    }

    SampledMove link_move(const TSInputTargetLinkStorage &link, DateTime time)
    {
        const bool moved = link.structural_transition_active() && link.structural_transition_time() == time;
        return {.current = link.producer_view(),
                .prior = moved ? link.previous_target_view() : TSDataView{},
                .time = time};
    }

    SampledMove keyed_child_move(const SampledMove &parent, const ValueView &key, TSDataView child)
    {
        SampledMove result{.current = std::move(child), .prior = {}, .time = parent.time};
        if (!parent.prior.valid() || parent.prior.ops().kind != TSTypeKind::TSD) { return result; }
        const auto slot = slot_before(parent, key);
        if (slot == TS_DATA_NO_CHILD_ID) { return result; }
        const auto dict = parent.prior.as_dict();
        result.prior = shown_before(dict.at_slot(slot), parent.time);
        return result;
    }

    SampledMove indexed_child_move(const SampledMove &parent, std::size_t index, TSDataView child)
    {
        SampledMove result{.current = std::move(child), .prior = {}, .time = parent.time};
        const auto &prior = parent.prior;
        if (vacant_structure(parent.current) || !prior.valid() || (prior.ops().kind != TSTypeKind::TSB && prior.ops().kind != TSTypeKind::TSL) ||
            index >= child_count_before(parent))
        {
            return result;
        }
        result.prior = shown_before(child_before(prior, index), parent.time);
        return result;
    }

    bool vacant_structure(const TSDataView &data)
    {
        return data.valid() && (data.ops().kind == TSTypeKind::TSB || data.ops().kind == TSTypeKind::TSL) &&
               !data.has_current_value();
    }

    bool showed_before(const SampledMove &move, const ValueView &key)
    {
        return slot_before(move, key) != TS_DATA_NO_CHILD_ID;
    }

    Range<ValueView> moved_in(const SampledMove &move)
    {
        return {.context = &move, .memory = nullptr, .limit = capacity(move.current),
                .predicate = &in_slot, .projector = &current_member};
    }

    Range<ValueView> moved_out(const SampledMove &move)
    {
        return {.context = &move, .memory = nullptr, .limit = capacity(move.prior),
                .predicate = &out_slot, .projector = &prior_member};
    }

    bool key_moved_out(const SampledMove &move, const ValueView &key)
    {
        return showed_before(move, key) &&
               !(keyed(move.current) &&
                 with_members(move.current, [&](const auto &members) { return members.contains(key); }));
    }

    Range<ValueView> withdrawn_keys(const SampledMove &move)
    {
        return {.context = &move, .memory = nullptr, .limit = capacity(move.prior),
                .predicate = &withdrawn_slot, .projector = &prior_member};
    }

    Range<TSDataView> moved_out_children(const SampledMove &move)
    {
        return {.context = &move, .memory = nullptr, .limit = capacity(move.prior),
                .predicate = &out_slot, .projector = &prior_child};
    }

    KeyValueRange<ValueView, TSDataView> moved_out_items(const SampledMove &move)
    {
        return {.context = &move, .memory = nullptr, .limit = capacity(move.prior),
                .predicate = &out_slot, .projector = &prior_item};
    }

    bool owes_removals(const SampledMove &move)
    {
        if (!move.prior.valid() || !contains_keyed(move.prior.schema())) { return false; }
        const auto any = [](const auto &range) { return range.begin() != range.end(); };
        switch (move.prior.ops().kind)
        {
            case TSTypeKind::TSS: return any(moved_out(move));
            case TSTypeKind::TSD:
            {
                if (any(moved_out(move))) { return true; }
                if (!move.current.valid() || !contains_keyed(move.prior.schema()->element_ts())) { return false; }
                const auto dict = move.current.as_dict();
                for (auto &&[key, child] : dict.items())
                {
                    if (owes_removals(keyed_child_move(move, key, child.borrowed_ref()))) { return true; }
                }
                return false;
            }
            case TSTypeKind::TSB:
            case TSTypeKind::TSL:
            {
                if (vacant_structure(move.current)) { return false; }
                const auto shared = move.current.valid() ? child_count(move.current) : 0;
                for (std::size_t index = 0, count = std::min(child_count_before(move), shared); index < count; ++index)
                {
                    if (owes_removals(indexed_child_move(move, index, move.current.indexed_child_at(index))))
                    {
                        return true;
                    }
                }
                return false;
            }
            default: return false;
        }
    }

    bool contains_keyed(const TSValueTypeMetaData *schema) noexcept
    {
        if (schema == nullptr) { return false; }
        switch (schema->kind)
        {
            case TSTypeKind::TSS:
            case TSTypeKind::TSD: return true;
            case TSTypeKind::TSL: return contains_keyed(schema->element_ts());
            case TSTypeKind::TSB:
                return std::ranges::any_of(schema->fields(), schema->fields() + schema->field_count(),
                                           [](const TSFieldMetaData &field) { return contains_keyed(field.type); });
            default: return false;
        }
    }
}  // namespace hgraph::detail
