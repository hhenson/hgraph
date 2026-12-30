#include "target_link_ops.h"
#include "../detail/sampled_move.h"
#include "../ts_data/ownership.h"
#include "../../metadata/detail/list_delta_projection.h"
#include "../../metadata/detail/ts_data_seams.h"
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_data/ts_labels.h>

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/value.h>
#include <hgraph/util/scope.h>

#include "../detail/ts_input_seams.h"
#include <hgraph/types/python_ops.h>

#include <algorithm>
#include <array>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace hgraph::detail
{
    struct TSInputTargetLinkSlotAccess
    {
        std::size_t (*size)(const TSDataView &target) = nullptr;
        std::size_t (*slot_capacity)(const TSDataView &target) = nullptr;
        bool (*slot_occupied)(const TSDataView &target, std::size_t slot) = nullptr;
        bool (*slot_live)(const TSDataView &target, std::size_t slot) = nullptr;
        bool (*slot_added)(const TSDataView &target, std::size_t slot) = nullptr;
        bool (*slot_removed)(const TSDataView &target, std::size_t slot) = nullptr;
        bool (*structural_delta_current)(const TSDataView &target,
                                         DateTime evaluation_time) = nullptr;
        ValueView (*key_at_slot)(const TSDataView &target, std::size_t slot) = nullptr;
        bool (*contains)(const TSDataView &target, const ValueView &key) = nullptr;
        std::size_t (*find_slot)(const TSDataView &target, const ValueView &key) = nullptr;
        /** Live, or removed this cycle and awaiting erase. */
        std::size_t (*find_stored_slot)(const TSDataView &target, const ValueView &key) = nullptr;
        void (*sync_after_write)(TSInputTargetLinkStorage &, const TSDataView &, DateTime) = nullptr;
    };

    struct TSInputTargetLinkIndexedAccess
    {
        std::size_t (*size)(const TSDataView &target) = nullptr;
        TSDataView (*child)(const TSDataView &target, std::size_t index) = nullptr;
    };

    namespace
    {
        [[nodiscard]] const TSDataOwnershipOps &target_link_ownership_ops() noexcept;

        template <typename Layout, typename Ops>
        struct TargetLinkContextFor final : TSInputTargetLinkContext
        {
            Layout layout{};
            Ops    ops{};
        };

        using TargetLinkBundleContext =
            TargetLinkContextFor<FixedTSBDataLayout, IndexedTSDataOps>;

        [[nodiscard]] std::size_t target_link_bundle_inspection_field_count(
            const void *context) noexcept
        {
            return static_cast<const TargetLinkBundleContext *>(context)->layout.fields.size();
        }

        [[nodiscard]] TSDataInspectionField target_link_bundle_inspection_field_at(
            const void *context, std::size_t index)
        {
            const auto *state = static_cast<const TargetLinkBundleContext *>(context);
            if (index >= state->layout.fields.size())
                throw std::out_of_range("target-link TSData inspection field index is out of range");
            const auto &field = state->layout.fields[index];
            return TSDataInspectionField{
                .name = state->schema->fields()[index].name,
                .data_offset = field.data_offset,
                .type = field.type,
            };
        }

        [[nodiscard]] const TSDataInspectionOps &target_link_bundle_inspection_ops() noexcept
        {
            static const TSDataInspectionOps ops{
                .field_count_impl = &target_link_bundle_inspection_field_count,
                .field_at_impl = &target_link_bundle_inspection_field_at,
            };
            return ops;
        }

        struct TargetLinkDictContext final : TSInputTargetLinkContext
        {
            TSDDataLayout dict_layout{};
            TSDDataOps    dict_ops{};
            TSSDataOps    key_set_ops{};
            /** The key-set projection's own layout (mirrored from the regular
                key set): it captures and empties as a TSS, so its canonical
                delta is the key set's, not the dictionary's. */
            TSSDataLayout key_set_layout{};
        };

        template <typename Context>
        [[nodiscard]] TSInputTargetLinkContextStorage make_target_link_context_storage()
        {
            const auto &context_plan = MemoryUtils::plan_for<Context>();
            return TSInputTargetLinkContextStorage::owning_constructed(
                context_plan, [](void *memory) {
                    std::construct_at(MemoryUtils::cast<Context>(memory));
                });
        }

        template <typename Context>
        [[nodiscard]] TSInputTargetLinkContextOwner finish_target_link_context(
            TSInputTargetLinkContextStorage storage, Context &context)
        {
            if (context.active_ops == nullptr)
            {
                throw std::logic_error("TSInput target-link context did not publish its operations result");
            }
            return TSInputTargetLinkContextOwner{
                std::move(storage), context, *context.active_ops};
        }

        [[nodiscard]] constexpr std::size_t ts_kind_index(TSTypeKind kind) noexcept
        {
            return static_cast<std::size_t>(kind);
        }

        [[nodiscard]] const void *advance(const void *memory, std::size_t offset) noexcept
        {
            return static_cast<const std::byte *>(memory) + offset;
        }

        [[nodiscard]] void *advance(void *memory, std::size_t offset) noexcept
        {
            return static_cast<std::byte *>(memory) + offset;
        }

        [[nodiscard]] const TSDataLayout *target_link_layout(const void *context) noexcept
        {
            return static_cast<const TSInputTargetLinkContext *>(context)->active_layout;
        }

        [[nodiscard]] const TSDataLayout *target_link_key_set_layout(const void *context) noexcept
        {
            return &static_cast<const TargetLinkDictContext *>(context)->key_set_layout;
        }

        [[nodiscard]] const TSDataTracking *target_link_tracking(const void *context, const void *memory) noexcept
        {
            return &target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory)->tracking;
        }

        [[nodiscard]] TSDataTracking *target_link_mutable_tracking(const void *context, void *memory) noexcept
        {
            return &target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory)->tracking;
        }

        [[nodiscard]] const TSDataTracking *target_link_key_set_tracking(const void *context,
                                                                         const void *memory)
        {
            return &target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory)
                        ->key_set_tracking();
        }

        [[nodiscard]] TSDataTracking *target_link_mutable_key_set_tracking(const void *context,
                                                                           void *memory)
        {
            return &target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory)
                        ->mutable_key_set_tracking();
        }

        [[nodiscard]] bool target_link_has_current_value(const void *context, const void *memory)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            const auto  target = link != nullptr ? link->producer_view() : TSDataView{};
            return target.has_current_value();
        }

        [[nodiscard]] bool target_link_all_valid(const void *context, const void *memory)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            const auto  target = link != nullptr ? link->producer_view() : TSDataView{};
            return target.all_valid();
        }

        [[nodiscard]] const void *target_link_value_memory(const void *context, const void *memory)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            const auto  target = link != nullptr ? link->producer_view() : TSDataView{};
            return target.value().data();
        }

        [[nodiscard]] ValueView target_link_value_view(const void *context, const void *memory)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            const auto  target = link != nullptr ? link->producer_view() : TSDataView{};
            // Unbound dispatches into the no-value sentinel and yields an
            // invalid ValueView — the branch answered the same (audit
            // sentinel conversion, 2026-08-16; same for every drop below).
            return target.value();
        }

        [[nodiscard]] const void *target_link_delta_memory(const void *context, const void *memory)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            const auto  target = link != nullptr ? link->producer_view() : TSDataView{};
            const auto  evaluation_time = link != nullptr ? link->tracking.last_modified_time : MIN_DT;
            return target.delta_value(evaluation_time).data();
        }

        [[nodiscard]] ValueView target_link_window_change_view(const void *context, const void *memory,
                                                               DateTime now, bool snapshot)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            auto target = link ? link->producer_view() : TSDataView{};
            if (!target.has_current_value()) { return {}; }
            const auto &ops = static_cast<const TSWDataOps &>(target.ops());
            const bool sampled = link->tracking.last_modified_time == now && target.last_modified_time() < now;
            return ops.change_view_impl(ops.context, target.data(), now, snapshot || sampled);
        }

        [[nodiscard]] const void *target_link_window_delta_memory(const void *context, const void *memory)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            return link ? target_link_window_change_view(context, memory, link->tracking.last_modified_time, false).data()
                        : nullptr;
        }

        [[nodiscard]] ValueView target_link_delta_view(const void *context,
                                                        const void *memory,
                                                        DateTime evaluation_time)
        {
            const auto *ctx = static_cast<const TSInputTargetLinkContext *>(context);
            const auto *link = target_link_storage_at(*ctx, memory);
            const auto  target = link != nullptr ? link->producer_view() : TSDataView{};
            if (!target.valid())
            {
                return ValueView{ctx->active_layout->delta_binding, nullptr};
            }
            return target.delta_value(evaluation_time);
        }

        [[nodiscard]] ValueView target_link_atomic_delta_view(const void *context, const void *memory, DateTime evaluation_time) {
            const auto *ctx    = static_cast<const TSInputTargetLinkContext *>(context);
            const auto *link   = target_link_storage_at(*ctx, memory);
            const auto  target = link != nullptr ? link->producer_view() : TSDataView{};
            if (!target.valid())
            {
                return ValueView{ctx->active_layout->delta_binding, nullptr};
            }
            // A sampled scalar designation participates in an enclosing
            // structural delta even when its producer's last tick is older.
            // Read the link clock; sampling never advances the producer.
            if (link->tracking.last_modified_time == evaluation_time &&
                (target.last_modified_time() < evaluation_time || link->last_sample_time == evaluation_time) &&
                target.has_current_value()) {
                return target.value();
            }
            return target.delta_value(evaluation_time);
        }

        [[nodiscard]] const void *target_link_atomic_delta_memory(const void *context, const void *memory) {
            const auto *link            = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            const auto  evaluation_time = link != nullptr ? link->tracking.last_modified_time : MIN_DT;
            return target_link_atomic_delta_view(context, memory, evaluation_time).data();
        }

        [[nodiscard]] ts_input_seams::VacantEdit vacant_edit(const TSInputTargetLinkStorage &link,
                                                              const TSDataView &producer, DateTime time)
        {
            using ts_input_seams::VacantEdit;
            if (!producer.valid() || time == MIN_DT) { return VacantEdit::None; }
            // A retarget can wake the link at the time the new producer cleared.
            const bool notified = link.state_.producer_notified;
            if (notified && producer.tracking().cleared_at(time)) { return VacantEdit::Clear; }
            // A live sample followed by vacancy also witnesses a list edit on
            // this route. If the producer ticked before the bind, its later
            // resize coalesces with that tick and sends no second notification.
            if ((notified || link.last_sample_time == time) && producer.schema()->is_unbounded_tsl() &&
                producer.tracking().last_modified_time == time && !producer.has_current_value())
            {
                return VacantEdit::List;
            }
            return VacantEdit::None;
        }

        // A second vacant resize can coalesce with the first notification.
        // Borrow the new producer's current extent and empty map directly.
        // Replay still holds the old producer's positions, so the removal
        // set projects that producer against the live extent on every read.
        struct VacantListMove
        {
            SetValueOps removed_set_ops{};
            IndexedValueOps list_delta_bundle_ops{};
            ValueTypeRef binding{}, canonical{}, removed_set_binding{}, removed_owned_binding{}, ordinal_key_binding{};

            void bind(ValueTypeRef owner, const MemoryUtils::StoragePlan &plan)
            {
                canonical = owner;
                removed_owned_binding = BundleBuilder{owner}.field_binding(0);
                ordinal_key_binding = compact_element_binding(removed_owned_binding);
                ts_data_plan_factory_detail::ListDeltaProjection<VacantListMove>::configure(*this);
                removed_set_binding = intern_value_type(*removed_owned_binding.schema(), plan, removed_set_ops);
                binding = intern_value_type(*owner.schema(), plan, list_delta_bundle_ops);
            }

            ValueTypeRef canonical_delta() const { return canonical; }
            static const TSInputTargetLinkStorage &link(const void *m)
            {
                return *static_cast<const TSInputTargetLinkStorage *>(m);
            }
            static ValueView current_field(const void *m, std::size_t i)
            {
                if (!m) { return {}; }
                const auto target = link(m).producer_view();
                const auto &ops = target.ops();
                return ops.current_delta_view_impl(ops.context, target.data()).as_bundle().at(i);
            }
            static std::size_t candidate_count(const void *m)
            {
                const auto &move = link(m);
                const auto prior = move.previous_target_view();
                const auto time = move.tracking.last_modified_time;
                if (prior.tracking().cleared_at(time)) { return ts_data_seams::dynamic_cleared_extent(prior, time); }
                const auto previous = prior.as_list();
                return std::max(previous.size(), previous.previous_size(time));
            }
            static std::size_t candidate(const void *, std::size_t i) { return i; }
            static const std::int64_t &index_key(const void *m, std::size_t i)
            {
                return ts_data_seams::dynamic_ordinal_key(link(m).previous_target_view(), i);
            }
            bool is_removed(const void *m, std::size_t i) const
            {
                const auto &move = link(m);
                const auto prior = move.previous_target_view();
                const auto previous = prior.as_list();
                const auto time = move.tracking.last_modified_time;
                const auto target = move.producer_view();
                const auto size = target.as_list().size();
                if (prior.tracking().cleared_at(time))
                {
                    return i >= size ? i < ts_data_seams::dynamic_cleared_extent(prior, time)
                                     : ts_data_seams::dynamic_cleared_position(prior, time, i);
                }
                if (i >= size && i < previous.previous_size(time)) { return true; }
                if (i < size && i < previous.size() && previous.at(i).has_current_value()) { return true; }

                // The old producer may itself have lost a position this tick.
                if (prior.tracking().last_modified_time != time) { return false; }
                const auto &ops = prior.ops();
                const ValueView delta{prior.layout().delta_binding, ops.delta_memory_impl(ops.context, prior.data())};
                const auto key = static_cast<Int>(i);
                return delta.as_bundle().at(0).as_set().contains(ValueView{ordinal_key_binding, &key});
            }
        };

        struct TargetLinkListContext final : TSInputTargetLinkContext
        {
            TSDataLayout layout{};
            IndexedTSDataOps ops{};
            std::unique_ptr<VacantListMove> vacant_move{};
        };

        [[nodiscard]] ValueView resolve_collection_delta(const TSInputTargetLinkContext &state,
                                                         const void *memory,
                                                         const TSInputTargetLinkStorage &link,
                                                         DateTime evaluation_time)
        {
            if (evaluation_time == MIN_DT || link.tracking.last_modified_time != evaluation_time)
            {
                return {};
            }

            const auto target = link.producer_view();
            const bool transition = link.structural_transition_active();
            const bool vacant_list = vacant_edit(link, target, evaluation_time) == ts_input_seams::VacantEdit::List;
            // A vacant growing list hides its public clock but its containing
            // delta still needs the original extent/position edits. Sampling
            // its current value would lose those removals.
            const bool moved_list = vacant_list && transition && link.previous_target_output().bound() &&
                                    !link.previous_target_output().same_as(link.producer_output());
            if (vacant_list)
            {
                if (moved_list)
                {
                    return {static_cast<const TargetLinkListContext &>(state).vacant_move->binding, &link};
                }
                const auto &ops = target.ops();
                return ValueView{target.layout().delta_binding, ops.delta_memory_impl(ops.context, target.data())};
            }
            const bool sampled_now =
                link.last_sample_time == evaluation_time ||
                (transition && link.sampled_structural_transition());
            const bool needs_synthetic =
                transition || sampled_now || !target.valid() ||
                target.last_modified_time() < evaluation_time;
            if (!needs_synthetic)
            {
                return target.delta_value(evaluation_time);
            }

            if (link.sampled_delta_ != nullptr && link.sampled_delta_->time == evaluation_time)
            {
                return link.sampled_delta_->delta.view();
            }

            Value captured{};
            // A sampled dictionary holding windows takes the keyed capture
            // even without a transition: its current state is not its delta.
            if (state.schema != nullptr &&
                (state.schema->kind == TSTypeKind::TSS || state.schema->kind == TSTypeKind::TSD) &&
                (transition || (sampled_now && state.schema->kind == TSTypeKind::TSD &&
                                state.schema->element_ts()->contains_window())))
            {
                if (memory == nullptr) { return {}; }
                if (!state.link_type)
                {
                    throw std::logic_error("TSInput target-link keyed delta requires a resolved link type");
                }
                captured = detail::capture_target_link_keyed_delta(
                    TSDataView{state.link_type, memory}, evaluation_time, sampled_now);
            }
            else if (target.valid())
            {
                captured = detail::capture_move_delta(detail::link_move(link, evaluation_time));
            }
            else
            {
                return {};
            }

            if (link.sampled_delta_ == nullptr)
            {
                link.sampled_delta_ = std::make_unique<TSInputTargetLinkStorage::SampledDeltaCache>();
            }
            link.sampled_delta_->time  = evaluation_time;
            link.sampled_delta_->delta = std::move(captured);
            return link.sampled_delta_->delta.view();
        }

        [[nodiscard]] ValueView resolve_collection_delta_for_ops(const void *context,
                                                                 const void *memory)
        {
            if (context == nullptr || memory == nullptr) { return {}; }
            const auto &state = *static_cast<const TSInputTargetLinkContext *>(context);
            const auto *link  = static_cast<const TSInputTargetLinkStorage *>(memory);
            return resolve_collection_delta(state, nullptr, *link, link->tracking.last_modified_time);
        }

        [[nodiscard]] ValueView target_link_collection_delta_view(const void *context,
                                                                  const void *memory,
                                                                  DateTime evaluation_time)
        {
            const auto &state        = *static_cast<const TSInputTargetLinkContext *>(context);
            const auto *link         = target_link_storage_at(state, memory);
            const auto  delta_binding =
                state.active_layout != nullptr ? state.active_layout->delta_binding : ValueTypeRef{};
            if (link == nullptr || evaluation_time == MIN_DT ||
                link->tracking.last_modified_time != evaluation_time)
            {
                return ValueView{delta_binding, nullptr};
            }
            const auto resolved = resolve_collection_delta(state, memory, *link, evaluation_time);
            if (!resolved.valid() || resolved.data() == nullptr)
            {
                return ValueView{delta_binding, nullptr};
            }
            return ValueView{delta_binding, link};
        }

        [[nodiscard]] const void *target_link_collection_delta_memory(const void *context,
                                                                     const void *memory)
        {
            const auto *link = target_link_storage_at(
                *static_cast<const TSInputTargetLinkContext *>(context), memory);
            const auto evaluation_time = link != nullptr ? link->tracking.last_modified_time : MIN_DT;
            return target_link_collection_delta_view(context, memory, evaluation_time).data();
        }

        [[nodiscard]] std::size_t target_link_delta_size(const void *context, const void *) noexcept
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            return state->schema != nullptr && state->schema->delta_value_schema != nullptr
                       ? state->schema->delta_value_schema->field_count
                       : 0;
        }

        [[nodiscard]] const void *target_link_delta_element_at(const void *context,
                                                               const void *memory,
                                                               std::size_t index)
        {
            const auto resolved = resolve_collection_delta_for_ops(context, memory);
            if (!resolved.valid()) { return nullptr; }
            const auto *ops = checked_value_ops<IndexedValueOps>(
                resolved.binding(), "target_link_delta_element_at");
            return ops->element_at(ops->context, resolved.data(), index);
        }

        [[nodiscard]] ValueTypeRef target_link_delta_element_binding(const void *context,
                                                                     const void *memory,
                                                                     std::size_t index) noexcept
        {
            return fallback_on_exception(ValueTypeRef{}, [&] {
                const auto resolved = resolve_collection_delta_for_ops(context, memory);
                if (resolved.valid())
                {
                    const auto &ops = static_cast<const IndexedValueOps &>(resolved.binding().ops_ref());
                    return ops.element_binding(ops.context, resolved.data(), index);
                }
                const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
                if (state->active_layout != nullptr && state->active_layout->canonical_delta_binding)
                {
                    const auto  canonical = state->active_layout->canonical_delta_binding;
                    const auto &ops       = static_cast<const IndexedValueOps &>(canonical.ops_ref());
                    return ops.element_binding(ops.context, nullptr, index);
                }
                return ValueTypeRef{};
            });
        }

        [[nodiscard]] bool target_link_delta_element_valid(const void *context,
                                                             const void *memory,
                                                             std::size_t index) noexcept
        {
            return fallback_on_exception(false, [&] {
                const auto resolved = resolve_collection_delta_for_ops(context, memory);
                if (!resolved.valid()) { return false; }
                const auto &ops = static_cast<const IndexedValueOps &>(resolved.binding().ops_ref());
                return ops.element_valid != nullptr
                           ? ops.element_valid(ops.context, resolved.data(), index)
                           : ops.element_at(ops.context, resolved.data(), index) != nullptr;
            });
        }

        [[nodiscard]] ValueView target_link_delta_projector(const void *context,
                                                            const void *memory,
                                                            std::size_t index)
        {
            return ValueView{target_link_delta_element_binding(context, memory, index),
                             target_link_delta_element_at(context, memory, index)};
        }

        [[nodiscard]] Range<ValueView> target_link_delta_make_range(const void *context,
                                                                    const void *memory)
        {
            return Range<ValueView>{
                .context   = context,
                .memory    = memory,
                .limit     = target_link_delta_size(context, memory),
                .predicate = nullptr,
                .projector = &target_link_delta_projector,
            };
        }

        [[nodiscard]] std::size_t target_link_delta_hash(const void *context, const void *memory)
        {
            const auto resolved = resolve_collection_delta_for_ops(context, memory);
            if (!resolved.valid())
            {
                throw std::logic_error("Target-link delta has no current value to hash");
            }
            return resolved.binding().ops_ref().hash(resolved.data());
        }

        [[nodiscard]] bool target_link_delta_equals(const void *context,
                                                    const void *lhs,
                                                    const void *rhs)
        {
            const auto l = resolve_collection_delta_for_ops(context, lhs);
            const auto r = resolve_collection_delta_for_ops(context, rhs);
            if (!l.valid() || !r.valid()) { return !l.valid() && !r.valid(); }
            return l == r;
        }

        [[nodiscard]] std::partial_ordering target_link_delta_compare(const void *context,
                                                                      const void *lhs,
                                                                      const void *rhs) noexcept
        {
            return fallback_on_exception(std::partial_ordering::unordered, [&] {
                const auto l = resolve_collection_delta_for_ops(context, lhs);
                const auto r = resolve_collection_delta_for_ops(context, rhs);
                if (!l.valid() || !r.valid())
                {
                    return value_ops_detail::null_order(l.data(), r.data()).value();
                }
                return l.compare(r);
            });
        }

        [[nodiscard]] std::string target_link_delta_to_string(const void *context, const void *memory)
        {
            const auto resolved = resolve_collection_delta_for_ops(context, memory);
            return resolved.valid() ? resolved.to_string() : std::string{};
        }

        [[nodiscard]] PyNewRef target_link_delta_to_python(const void *context, const void *memory)
        {
            const auto resolved = resolve_collection_delta_for_ops(context, memory);
            if (!resolved.valid()) { return {}; }
            const auto &ops = resolved.binding().ops_ref();
            if (ops.to_python_impl == nullptr) { return {}; }
            return ops.to_python_impl(ops.context, resolved.data());
        }

        [[nodiscard]] ValueTypeRef target_link_delta_owning_type(const void *context,
                                                                 ValueTypeRef) noexcept
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            return state->active_layout != nullptr ? state->active_layout->canonical_delta_binding
                                                   : ValueTypeRef{};
        }

        void target_link_delta_copy_assign_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
        {
            const auto resolved = resolve_collection_delta_for_ops(context, memory);
            if (!resolved.valid())
            {
                const auto &plan = binding.checked_plan();
                plan.destroy(dst);
                plan.default_construct(dst);
                return;
            }
            if (resolved.binding() == binding)
            {
                binding.checked_plan().copy_assign(dst, resolved.data());
                return;
            }
            BundleBuilder builder{binding};
            const auto *ops = checked_value_ops<IndexedValueOps>(
                resolved.binding(), "target_link_delta_copy_assign_view");
            const auto count = ops->size(ops->context, resolved.data());
            for (std::size_t i = 0; i < count; ++i)
            {
                const bool valid = ops->element_valid != nullptr
                                       ? ops->element_valid(ops->context, resolved.data(), i)
                                       : ops->element_at(ops->context, resolved.data(), i) != nullptr;
                if (!valid) { continue; }
                const ValueView field{ops->element_binding(ops->context, resolved.data(), i),
                                      ops->element_at(ops->context, resolved.data(), i)};
                if (!field.valid() || field.data() == nullptr) { continue; }
                if (field.binding() == builder.field_binding(i))
                {
                    builder.set(i, field);
                }
                else
                {
                    Value owned_field{field};
                    builder.set(i, std::move(owned_field));
                }
            }
            Value owned = builder.build();
            binding.checked_plan().move_assign(dst, const_cast<void *>(owned.view().data()));
        }

        void target_link_delta_copy_construct_view(const void *context,
                                                   const ValueTypeRef &binding,
                                                   void *dst,
                                                   const void *memory)
        {
            const auto &plan = binding.checked_plan();
            plan.default_construct(dst);
            auto rollback = make_scope_exit([&]() noexcept { plan.destroy(dst); });
            target_link_delta_copy_assign_view(context, binding, dst, memory);
            rollback.release();
        }

        void configure_target_link_delta_binding(TSInputTargetLinkContext &context,
                                                 const TSValueTypeMetaData &schema,
                                                 const MemoryUtils::StoragePlan &root_plan,
                                                 TSDataLayout &layout,
                                                 TSDataOps &ops)
        {
            if (schema.delta_value_schema == nullptr) { return; }
            context.delta_ops = IndexedValueOps{
                ValueOps{
                    .kind            = ValueOpsKind::Indexed,
                    .context         = &context,
                    .allows_mutation = false,
                    .hash_impl       = &target_link_delta_hash,
                    .equals_impl     = &target_link_delta_equals,
                    .compare_impl    = &target_link_delta_compare,
                    .to_string_impl  = &target_link_delta_to_string,
                    .to_python_impl  = &target_link_delta_to_python,
                },
                &target_link_delta_size,
                &target_link_delta_element_at,
                &target_link_delta_element_binding,
                &target_link_delta_make_range,
                nullptr,
                nullptr,
                nullptr,
                &target_link_delta_element_valid,
            };
            context.delta_ops.copy_construct_view_impl = &target_link_delta_copy_construct_view;
            context.delta_ops.copy_assign_view_impl    = &target_link_delta_copy_assign_view;
            context.delta_ops.owning_type_impl         = &target_link_delta_owning_type;

            layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(schema);
            layout.delta_binding = intern_value_type(*schema.delta_value_schema, root_plan, context.delta_ops);
            if (layout.canonical_delta_binding)
            {
                register_value_owning_type(layout.delta_binding, layout.canonical_delta_binding);
            }
            ops.delta_view_impl   = &target_link_collection_delta_view;
            ops.delta_memory_impl = &target_link_collection_delta_memory;
        }

        [[nodiscard]] TSDataView target_link_target_view(const void *context, const void *memory)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            return link != nullptr ? link->producer_view() : TSDataView{};
        }

        [[nodiscard]] TSDataView target_link_key_set_producer(const void *context, const void *memory)
        {
            const auto producer = target_link_target_view(context, memory);
            return producer.valid() ? producer.as_dict().key_set().base() : TSDataView{};
        }

        [[nodiscard]] const TSInputTargetLinkStorage *target_link_for(const void *context,
                                                                      const void *memory) noexcept
        {
            return target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
        }

        [[nodiscard]] bool target_link_dict_structural_delta_current(const void *context,
                                                                      const void *memory,
                                                                      DateTime evaluation_time)
        {
            const auto *link = target_link_for(context, memory);
            if (link != nullptr && link->structural_transition_active() &&
                link->structural_transition_time() == evaluation_time)
            {
                return true;
            }
            auto target = target_link_target_view(context, memory);
            return target.as_dict().structural_delta_current(evaluation_time);
        }

        [[nodiscard]] TSDataView target_link_previous_view(const void *context, const void *memory) noexcept
        {
            const auto *link = target_link_for(context, memory);
            return link != nullptr && link->structural_transition_active()
                       ? link->previous_target_view()
                       : TSDataView{};
        }

        [[nodiscard]] ValueView target_link_key_view(const TSInputTargetLinkContext &state,
                                                     const TSDataView &target,
                                                     std::size_t slot)
        {
            return state.slot_access->key_at_slot(target, slot);
        }

        [[nodiscard]] bool target_link_previous_slot_was_member(const void *context,
                                                                    const void *memory,
                                                                    std::size_t slot)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            const auto *link = target_link_for(context, memory);
            const auto previous = target_link_previous_view(context, memory);
            if (link == nullptr || !previous.valid() || state->slot_access == nullptr ||
                !state->slot_access->slot_occupied(previous, slot))
            {
                return false;
            }

            const bool changed = state->slot_access->structural_delta_current(previous, link->structural_transition_time());
            // A same-cycle addition never belonged to the prior membership.
            // Only a removal from the current delta can still belong to it.
            return (state->slot_access->slot_live(previous, slot) &&
                    !(changed && state->slot_access->slot_added(previous, slot))) ||
                   (changed && state->slot_access->slot_removed(previous, slot));
        }

        [[nodiscard]] bool target_link_previous_contains_member(const void *context,
                                                                   const void *memory,
                                                                   const ValueView &key)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            const auto *link = target_link_for(context, memory);
            const auto previous = target_link_previous_view(context, memory);
            if (link == nullptr || !previous.valid() || state->slot_access == nullptr) { return false; }

            const auto capacity = state->slot_access->slot_capacity(previous);
            const auto live_slot = state->slot_access->find_slot(previous, key);
            if (live_slot < capacity)
            {
                return target_link_previous_slot_was_member(context, memory, live_slot);
            }
            if (!state->slot_access->structural_delta_current(previous, link->structural_transition_time())) { return false; }

            // find_slot deliberately exposes only live keys. A key removed
            // earlier in this transition can still have been published, and the
            // key store still holds it until it is erased, so look it up there
            // by hash. This runs once per new key: searching the previous
            // target for it made a re-point cost new keys times the old
            // source's capacity.
            const auto stored_slot = state->slot_access->find_stored_slot(previous, key);
            return stored_slot < capacity && state->slot_access->slot_removed(previous, stored_slot) &&
                   target_link_previous_slot_was_member(context, memory, stored_slot);
        }

        [[nodiscard]] std::size_t set_access_size(const TSDataView &target)
        {
            return target.as_set().size();
        }

        [[nodiscard]] std::size_t set_access_slot_capacity(const TSDataView &target)
        {
            return target.as_set().slot_capacity();
        }

        [[nodiscard]] bool set_access_slot_occupied(const TSDataView &target, std::size_t slot)
        {
            return target.as_set().slot_occupied(slot);
        }

        [[nodiscard]] bool set_access_slot_live(const TSDataView &target, std::size_t slot)
        {
            return target.as_set().slot_live(slot);
        }

        [[nodiscard]] bool set_access_slot_added(const TSDataView &target, std::size_t slot)
        {
            return target.as_set().slot_added(slot);
        }

        [[nodiscard]] bool set_access_slot_removed(const TSDataView &target, std::size_t slot)
        {
            return target.as_set().slot_removed(slot);
        }

        [[nodiscard]] bool set_access_structural_delta_current(const TSDataView &target,
                                                                DateTime evaluation_time)
        {
            return target.modified(evaluation_time);
        }

        [[nodiscard]] ValueView set_access_key_at_slot(const TSDataView &target, std::size_t slot)
        {
            return target.as_set().at_slot(slot);
        }

        [[nodiscard]] bool set_access_contains(const TSDataView &target, const ValueView &key)
        {
            return target.as_set().contains(key);
        }

        [[nodiscard]] std::size_t set_access_find_slot(const TSDataView &target, const ValueView &key)
        {
            return target.as_set().find_slot(key);
        }

        [[nodiscard]] std::size_t set_access_find_stored_slot(const TSDataView &target, const ValueView &key)
        {
            return target.as_set().find_stored_slot(key);
        }

        [[nodiscard]] std::size_t dict_access_size(const TSDataView &target)
        {
            return target.as_dict().size();
        }

        [[nodiscard]] std::size_t dict_access_slot_capacity(const TSDataView &target)
        {
            return target.as_dict().slot_capacity();
        }

        [[nodiscard]] bool dict_access_slot_occupied(const TSDataView &target, std::size_t slot)
        {
            return target.as_dict().slot_occupied(slot);
        }

        [[nodiscard]] bool dict_access_slot_live(const TSDataView &target, std::size_t slot)
        {
            return target.as_dict().slot_live(slot);
        }

        [[nodiscard]] bool dict_access_slot_added(const TSDataView &target, std::size_t slot)
        {
            return target.as_dict().membership_slot_added(slot);
        }

        [[nodiscard]] bool dict_access_slot_removed(const TSDataView &target, std::size_t slot)
        {
            return target.as_dict().membership_slot_removed(slot);
        }

        [[nodiscard]] bool dict_access_structural_delta_current(const TSDataView &target,
                                                                 DateTime evaluation_time)
        {
            return target.as_dict().structural_delta_current(evaluation_time);
        }

        [[nodiscard]] ValueView dict_access_key_at_slot(const TSDataView &target, std::size_t slot)
        {
            return target.as_dict().key_at_slot(slot);
        }

        [[nodiscard]] bool dict_access_contains(const TSDataView &target, const ValueView &key)
        {
            return target.as_dict().contains(key);
        }

        [[nodiscard]] std::size_t dict_access_find_slot(const TSDataView &target, const ValueView &key)
        {
            return target.as_dict().find_slot(key);
        }

        [[nodiscard]] std::size_t dict_access_find_stored_slot(const TSDataView &target, const ValueView &key)
        {
            return target.as_dict().find_stored_slot(key);
        }

        [[nodiscard]] std::size_t bundle_access_size(const TSDataView &target)
        {
            return target.as_bundle().size();
        }

        [[nodiscard]] TSDataView bundle_access_child(const TSDataView &target, std::size_t index)
        {
            auto bundle = target.as_bundle();
            return bundle.at(index);
        }

        [[nodiscard]] std::size_t list_access_size(const TSDataView &target)
        {
            return target.as_list().size();
        }

        [[nodiscard]] TSDataView list_access_child(const TSDataView &target, std::size_t index)
        {
            auto list = target.as_list();
            return list.at(index);
        }

        void sync_link_view_after_write(const TSDataView &link_view, const TSDataView &target, DateTime modified_time);

        // A chain of nested writers has a clock on each link. A whole write
        // goes link by link, so it can stamp the links between this one and the
        // producer, but every other write lands on the producer directly.
        // Reconcile those links first, nearest the producer first (hgraph#2196).
        void sync_links_below(const TSInputTargetLinkStorage &link, const TSDataView &target, DateTime modified_time)
        {
            const auto &next = link.target_output();
            if (!next.bound()) { return; }
            const auto below = next.data_view();
            if (below.data() == target.data() || !below.ops().is_target_link) { return; }
            sync_link_view_after_write(below, target, modified_time);
        }

        // A bundle, list or other link without slots only follows its target's
        // clock, forward after a write and back when a later one cancels it.
        void follow_target_after_write(TSInputTargetLinkStorage &link, const TSDataView &target,
                                            DateTime modified_time)
        {
            sync_links_below(link, target, modified_time);
            const auto target_time = target.last_modified_time();
            if (target_time == modified_time)
            {
                link.record_target_modified(modified_time);
                return;
            }
            // A sample taken now belongs to the link alone.
            if (link.last_sample_time == modified_time || link.tracking.last_modified_time != modified_time) { return; }
            link.tracking.last_modified_time = std::max(target_time, link.last_sample_time);
            link.tracking.parent.notify_child_cancelled(modified_time);
        }

        // Producer notification is deferred during evaluation. Keep the writing
        // endpoint and its parent readable immediately, including a rewind when
        // the last membership change cancels.
        template <typename Ops>
        void sync_target_link_after_write(TSInputTargetLinkStorage &link, const TSDataView &target,
                                          DateTime modified_time)
        {
            sync_links_below(link, target, modified_time);
            if constexpr (std::is_same_v<Ops, TSDDataOps>)
            {
                // A sampled bind publishes both clocks independently of the
                // producer. A silent or cancelled write cannot undo that sample.
                if (link.last_sample_time == modified_time)
                {
                    link.invalidate_sampled_delta();
                    return;
                }
                // The producer rewinds to its own prior time. A later sample
                // belongs to the link alone and remains a floor for each clock.
                const auto keys_time = target.as_dict().key_set().last_modified_time();
                link.sync_key_set_clock_from_target(std::max(keys_time, link.last_sample_time), modified_time);
            }
            DateTime target_time = target.last_modified_time();
            if constexpr (std::is_same_v<Ops, TSDDataOps>)
            {
                target_time = std::max(target_time, link.last_sample_time);
            }
            else
            {
                // A stale write can join a newer window already open on the link.
                modified_time = std::max(modified_time, link.tracking.last_modified_time);
                if (target_time >= modified_time)
                {
                    link.record_target_modified(target_time);
                    return;
                }
            }
            if (link.tracking.last_modified_time == modified_time && target_time != modified_time)
            {
                link.invalidate_sampled_delta();
                // A producer edit can cancel while the link still owes its
                // own sample. Recompute the delta against the previous set.
                if constexpr (std::is_same_v<Ops, TSSDataOps>)
                {
                    if (link.last_sample_time == modified_time) { return; }
                }
                link.tracking.last_modified_time = target_time;
                link.tracking.parent.notify_child_cancelled(modified_time);
            }
        }

        const TSInputTargetLinkSlotAccess target_link_set_access{
            .size = &set_access_size,
            .slot_capacity = &set_access_slot_capacity,
            .slot_occupied = &set_access_slot_occupied,
            .slot_live = &set_access_slot_live,
            .slot_added = &set_access_slot_added,
            .slot_removed = &set_access_slot_removed,
            .structural_delta_current = &set_access_structural_delta_current,
            .key_at_slot = &set_access_key_at_slot,
            .contains = &set_access_contains,
            .find_slot = &set_access_find_slot,
            .find_stored_slot = &set_access_find_stored_slot,
            .sync_after_write = &sync_target_link_after_write<TSSDataOps>,
        };

        const TSInputTargetLinkSlotAccess target_link_dict_key_access{
            .size = &dict_access_size,
            .slot_capacity = &dict_access_slot_capacity,
            .slot_occupied = &dict_access_slot_occupied,
            .slot_live = &dict_access_slot_live,
            .slot_added = &dict_access_slot_added,
            .slot_removed = &dict_access_slot_removed,
            .structural_delta_current = &dict_access_structural_delta_current,
            .key_at_slot = &dict_access_key_at_slot,
            .contains = &dict_access_contains,
            .find_slot = &dict_access_find_slot,
            .find_stored_slot = &dict_access_find_stored_slot,
            .sync_after_write = [](TSInputTargetLinkStorage &link, const TSDataView &target, DateTime time) {
                // A stale write joins the window already open on the target.
                // Reconcile the link at that window, not the stale time
                // (hgraph#2241).
                time = std::max(time, target.last_modified_time());
                sync_target_link_after_write<TSDDataOps>(link, target, time);
                // A completed dictionary write can change a held child alone.
                // A slot lookup may still be followed by a cancelling child edit.
                if (target.modified(time)) { link.record_target_modified(time); }
            },
        };

        const TSInputTargetLinkIndexedAccess target_link_bundle_access{
            .size = &bundle_access_size,
            .child = &bundle_access_child,
        };

        const TSInputTargetLinkIndexedAccess target_link_list_access{
            .size = &list_access_size,
            .child = &list_access_child,
        };

        [[nodiscard]] TSDDataView target_link_dict_view(const void *context, const void *memory)
        {
            auto target = target_link_target_view(context, memory);
            if (!target.valid()) { throw std::logic_error("TSInput target-link dict access requires a bound target"); }
            return target.as_dict();
        }

        [[nodiscard]] std::size_t target_link_slot_capacity_or_zero(const void *context, const void *memory) noexcept
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->slot_access != nullptr);
            return state->slot_access->slot_capacity(target);
        }

        [[nodiscard]] Range<ValueView> target_link_empty_value_range() noexcept
        {
            return Range<ValueView>{.context = nullptr, .memory = nullptr, .limit = 0,
                                    .predicate = nullptr, .projector = nullptr};
        }

        [[nodiscard]] Range<TSDataView> target_link_empty_ts_data_range() noexcept
        {
            return Range<TSDataView>{.context = nullptr, .memory = nullptr, .limit = 0,
                                     .predicate = nullptr, .projector = nullptr};
        }

        [[nodiscard]] KeyValueRange<ValueView, TSDataView> target_link_empty_ts_data_kv_range() noexcept
        {
            return KeyValueRange<ValueView, TSDataView>{.context = nullptr, .memory = nullptr, .limit = 0,
                                                        .predicate = nullptr, .projector = nullptr};
        }

        [[nodiscard]] std::size_t target_link_set_size(const void *context, const void *memory) noexcept
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->slot_access != nullptr);
            return state->slot_access->size(target);
        }

        [[nodiscard]] std::size_t target_link_set_slot_capacity(const void *context, const void *memory) noexcept
        {
            return target_link_slot_capacity_or_zero(context, memory);
        }

        [[nodiscard]] bool target_link_set_slot_occupied(const void *context, const void *memory, std::size_t slot)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->slot_access != nullptr);
            return state->slot_access->slot_occupied(target, slot);
        }

        [[nodiscard]] bool target_link_set_slot_live(const void *context, const void *memory, std::size_t slot)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->slot_access != nullptr);
            return state->slot_access->slot_live(target, slot);
        }

        [[nodiscard]] bool target_link_set_slot_added(const void *context, const void *memory, std::size_t slot)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            const auto *link = target_link_for(context, memory);
            assert(state->slot_access != nullptr);
            if (link != nullptr && link->sampled_structural_transition() &&
                state->slot_access->slot_live(target, slot))
            {
                const auto key = target_link_key_view(*state, target, slot);
                return !target_link_previous_contains_member(context, memory, key);
            }
            return state->slot_access->slot_added(target, slot);
        }

        [[nodiscard]] bool target_link_set_slot_removed(const void *context, const void *memory, std::size_t slot)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            const auto *link = target_link_for(context, memory);
            if (link != nullptr && link->structural_transition_active()) { return false; }
            assert(state->slot_access != nullptr);
            return state->slot_access->slot_removed(target, slot);
        }

        [[nodiscard]] bool target_link_previous_slot_removed(const void *context,
                                                             const void *memory,
                                                             std::size_t slot);

        template <bool Added>
        [[nodiscard]] std::size_t target_link_set_next_delta_slot(const void *context,
                                                                  const void *memory,
                                                                  std::size_t previous)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            const auto *link = target_link_for(context, memory);
            auto target = target_link_target_view(context, memory);
            if (state->slot_access == nullptr) { return TS_DATA_NO_CHILD_ID; }

            const auto previous_view = target_link_previous_view(context, memory);
            const bool use_previous = !Added && link != nullptr && link->structural_transition_active() &&
                                      previous_view.valid();
            const auto &surface = use_previous ? previous_view : target;
            if (!surface.valid()) { return TS_DATA_NO_CHILD_ID; }

            const std::size_t capacity = state->slot_access->slot_capacity(surface);
            for (std::size_t slot = previous == TS_DATA_NO_CHILD_ID ? 0 : previous + 1;
                 slot < capacity; ++slot)
            {
                const bool selected = Added ? target_link_set_slot_added(context, memory, slot)
                                            : (use_previous
                                                   ? target_link_previous_slot_removed(context, memory, slot)
                                                   : target_link_set_slot_removed(context, memory, slot));
                if (selected) { return slot; }
            }
            return TS_DATA_NO_CHILD_ID;
        }

        [[nodiscard]] bool target_link_previous_slot_removed(const void *context,
                                                             const void *memory,
                                                             std::size_t slot)
        {
            if (!target_link_previous_slot_was_member(context, memory, slot)) { return false; }

            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            const auto previous = target_link_previous_view(context, memory);
            const auto current = target_link_target_view(context, memory);
            const auto key = target_link_key_view(*state, previous, slot);
            // Unbound current: sentinel contains() answers false — the slot
            // is gone, exactly what the valid() arm concluded.
            assert(state->slot_access != nullptr);
            return !state->slot_access->contains(current, key);
        }

        [[nodiscard]] ValueView target_link_set_key_at_slot(const void *context,
                                                            const void *memory,
                                                            std::size_t slot)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            if (!target.valid() || state->slot_access == nullptr)
            {
                throw std::logic_error("TSInput target-link set access requires a bound target");
            }
            return state->slot_access->key_at_slot(target, slot);
        }

        [[nodiscard]] bool target_link_set_contains(const void *context, const void *memory, const ValueView &key)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->slot_access != nullptr);
            return state->slot_access->contains(target, key);
        }

        [[nodiscard]] std::size_t target_link_set_find_slot(const void *context,
                                                            const void *memory,
                                                            const ValueView &key)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->slot_access != nullptr);
            return state->slot_access->find_slot(target, key);
        }

        [[nodiscard]] std::size_t target_link_set_find_stored_slot(const void *context,
                                                                   const void *memory,
                                                                   const ValueView &key)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->slot_access != nullptr);
            return state->slot_access->find_stored_slot(target, key);
        }

        /** ``target_link_set_removed_range`` by key. */
        [[nodiscard]] bool target_link_set_key_removed(const void *context, const void *memory, const ValueView &key)
        {
            [[maybe_unused]] const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            assert(state->slot_access != nullptr);
            if (target_link_previous_view(context, memory).valid())
            {
                return target_link_previous_contains_member(context, memory, key) &&
                       !target_link_set_contains(context, memory, key);
            }
            const auto slot = target_link_set_find_stored_slot(context, memory, key);
            return slot != TS_DATA_NO_CHILD_ID && target_link_set_slot_removed(context, memory, slot);
        }

        [[nodiscard]] ValueView target_link_set_key_projector(const void *context,
                                                              const void *memory,
                                                              std::size_t slot)
        {
            return target_link_set_key_at_slot(context, memory, slot);
        }

        [[nodiscard]] ValueView target_link_previous_key_projector(const void *context,
                                                                   const void *memory,
                                                                   std::size_t slot)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            return target_link_key_view(*state, target_link_previous_view(context, memory), slot);
        }

        [[nodiscard]] Range<ValueView> target_link_set_range(
            const void *context,
            const void *memory,
            Range<ValueView>::predicate_fn predicate)
        {
            if (target_link_target_view(context, memory).valid())
            {
                return Range<ValueView>{.context = context, .memory = memory,
                                        .limit = target_link_set_slot_capacity(context, memory),
                                        .predicate = predicate, .projector = &target_link_set_key_projector};
            }
            return target_link_empty_value_range();
        }

        [[nodiscard]] Range<ValueView> target_link_set_live_range(const void *context, const void *memory)
        {
            return target_link_set_range(context, memory, &target_link_set_slot_live);
        }

        [[nodiscard]] Range<ValueView> target_link_set_added_range(const void *context, const void *memory)
        {
            return target_link_set_range(context, memory, &target_link_set_slot_added);
        }

        [[nodiscard]] Range<ValueView> target_link_set_removed_range(const void *context, const void *memory)
        {
            const auto previous = target_link_previous_view(context, memory);
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            if (previous.valid() && state->slot_access != nullptr)
            {
                return Range<ValueView>{.context = context, .memory = memory,
                                        .limit = state->slot_access->slot_capacity(previous),
                                        .predicate = &target_link_previous_slot_removed,
                                        .projector = &target_link_previous_key_projector};
            }
            return target_link_set_range(context, memory, &target_link_set_slot_removed);
        }

        template <typename Ops>
        [[nodiscard]] SlotTSDataMutationResult target_link_insert_key(const void *context, void *memory,
                                                                      const ValueView &key,
                                                                      DateTime modified_time)
        {
            auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            auto target = target_link_target_view(context, memory);
            if (link == nullptr || !target.valid()) { return {}; }

            auto mutation = target.begin_mutation(modified_time);
            const auto &ops = static_cast<const Ops &>(target.ops());
            const auto result = ops.insert_key_impl(ops.context, target.mutable_data(), key, modified_time);
            apply_slot_mutation_result(mutation, result);
            sync_target_link_after_write<Ops>(*link, target, modified_time);
            return result;
        }

        template <typename Ops>
        [[nodiscard]] SlotTSDataMutationResult target_link_remove_slot(const void *context, void *memory,
                                                                       std::size_t slot, DateTime modified_time)
        {
            auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            auto target = target_link_target_view(context, memory);
            if (link == nullptr || !target.valid()) { return {}; }

            auto mutation = target.begin_mutation(modified_time);
            const auto &ops = static_cast<const Ops &>(target.ops());
            const auto result = ops.remove_slot_impl(ops.context, target.mutable_data(), slot, modified_time);
            apply_slot_mutation_result(mutation, result);
            sync_target_link_after_write<Ops>(*link, target, modified_time);
            return result;
        }

        template <typename Ops>
        [[nodiscard]] SlotTSDataMutationResult target_link_remove_key(const void *context, void *memory,
                                                                      const ValueView &key,
                                                                      DateTime modified_time)
        {
            auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            auto target = target_link_target_view(context, memory);
            if (link == nullptr || !target.valid()) { return {}; }

            auto mutation = target.begin_mutation(modified_time);
            const auto &ops = static_cast<const Ops &>(target.ops());
            const auto result = ops.remove_key_impl(ops.context, target.mutable_data(), key, modified_time);
            apply_slot_mutation_result(mutation, result);
            sync_target_link_after_write<Ops>(*link, target, modified_time);
            return result;
        }

        [[nodiscard]] bool target_link_clear_set(const TSDataView &view, DateTime modified_time)
        {
            const auto &state = *static_cast<const TSInputTargetLinkContext *>(view.ops().context);
            auto *link = target_link_storage_at(state, view.mutable_data());
            if (link == nullptr) { return false; }
            auto target = link->producer_view();
            if (!target.valid()) { return false; }
            // Clearing a valid empty producer only advances its storage
            // window. Its older publication clock says nothing about the link.
            const bool silent = target.has_current_value() && target.as_set().empty();
            const bool cleared = target.clear_collection(modified_time);
            if (!silent) { sync_target_link_after_write<TSSDataOps>(*link, target, modified_time); }
            return cleared;
        }

        [[nodiscard]] bool target_link_touch_slots(const void *context, void *memory, DateTime modified_time)
        {
            auto target = target_link_target_view(context, memory);
            if (!target.valid()) { return false; }

            const auto &ops = static_cast<const TSSDataOps &>(target.ops());
            const bool touched = ops.touch_impl(ops.context, target.mutable_data(), modified_time);
            if (touched)
            {
                auto mutation = target.begin_mutation(modified_time);
                mutation.mark_modified();
            }
            // A stale touch can join a newer window already open on the
            // target without reporting a touch at its own time. Sync the
            // link either way, as insert and remove do.
            const auto &state = *static_cast<const TSInputTargetLinkContext *>(context);
            state.slot_access->sync_after_write(*target_link_storage_at(state, memory), target, modified_time);
            return touched;
        }

        void target_link_reserve_slots(const void *context, void *memory, std::size_t capacity)
        {
            auto target = target_link_target_view(context, memory);
            if (!target.valid()) { return; }

            const auto &ops = static_cast<const TSSDataOps &>(target.ops());
            ops.reserve_impl(ops.context, target.mutable_data(), capacity);
        }

        void target_link_subscribe_slot_observer(const void *context, void *memory, SlotObserver *observer)
        {
            auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            if (link == nullptr) { throw std::logic_error("Target-link slot observer requires live storage"); }
            link->add_slot_observer(observer);
        }

        void target_link_unsubscribe_slot_observer(const void *context, void *memory, SlotObserver *observer)
        {
            auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            if (link == nullptr) { throw std::logic_error("Target-link slot observer requires live storage"); }
            link->remove_slot_observer(observer);
        }

        /** A moved dictionary shows every child it holds as modified, except a
            bundle or list with no value, which has nothing to report (TS-17). */
        [[nodiscard]] bool sampled_slot_modified(const TSDDataView &dict, std::size_t slot)
        {
            return dict.slot_live(slot) && !vacant_structure(dict.at_slot(slot));
        }

        [[nodiscard]] bool target_link_dict_slot_modified(const void *context,
                                                          const void *memory,
                                                          std::size_t slot)
        {
            auto target = target_link_target_view(context, memory);
            const auto *link = target_link_for(context, memory);
            if (link != nullptr && link->sampled_structural_transition())
            {
                return sampled_slot_modified(target.as_dict(), slot);
            }
            return target.as_dict().slot_modified(slot);
        }

        [[nodiscard]] std::size_t target_link_dict_next_modified_slot(const void *context,
                                                                      const void *memory,
                                                                      std::size_t previous, std::size_t limit)
        {
            auto target = target_link_target_view(context, memory);
            auto dict = target.as_dict();
            const auto *link = target_link_for(context, memory);
            if (link == nullptr || !link->sampled_structural_transition())
            {
                return dict.next_modified_slot(previous, limit);
            }

            for (std::size_t slot = previous == TS_DATA_NO_CHILD_ID ? 0 : previous + 1;
                 slot < std::min(limit, dict.slot_capacity()); ++slot)
            {
                if (sampled_slot_modified(dict, slot)) { return slot; }
            }
            return TS_DATA_NO_CHILD_ID;
        }

        [[nodiscard]] bool target_link_dict_membership_added(const void *context, const void *memory, std::size_t slot)
        {
            const auto *link = target_link_for(context, memory);
            const auto target = target_link_target_view(context, memory);
            return link != nullptr && link->sampled_structural_transition()
                       ? target_link_set_slot_added(context, memory, slot)
                       : target.as_dict().membership_slot_added(slot);
        }
        [[nodiscard]] std::size_t target_link_dict_next_membership_added(const void *context, const void *memory, std::size_t previous)
        {
            const auto *link = target_link_for(context, memory);
            const auto target = target_link_target_view(context, memory);
            return link != nullptr && link->sampled_structural_transition()
                       ? target_link_set_next_delta_slot<true>(context, memory, previous)
                       : target.as_dict().next_membership_added_slot(previous);
        }
        // The slot predicate is target_link_set_slot_removed: the dictionary's
        // slot access already asks its target for membership.
        [[nodiscard]] std::size_t target_link_dict_next_membership_removed(const void *context, const void *memory, std::size_t previous)
        {
            const auto *link = target_link_for(context, memory);
            const auto target = target_link_target_view(context, memory);
            return link != nullptr && link->structural_transition_active()
                       ? target_link_set_next_delta_slot<false>(context, memory, previous)
                       : target.as_dict().next_membership_removed_slot(previous);
        }
        [[nodiscard]] const void *target_link_dict_child_at_slot(const void *context,
                                                                 const void *memory,
                                                                 std::size_t slot)
        {
            return target_link_dict_view(context, memory).at_slot(slot).data();
        }

        [[nodiscard]] TSRoleTypeRef target_link_dict_child_binding_at_slot(const void *context,
                                                                           const void *memory,
                                                                           std::size_t slot)
        {
            return target_link_dict_view(context, memory).at_slot(slot).storage_type();
        }

        [[nodiscard]] TSDataView target_link_dict_ts_projector(const void *context,
                                                               const void *memory,
                                                               std::size_t slot)
        {
            return target_link_dict_view(context, memory).at_slot(slot);
        }

        [[nodiscard]] TSDataView target_link_previous_dict_ts_projector(const void *context,
                                                                        const void *memory,
                                                                        std::size_t slot)
        {
            auto previous = target_link_previous_view(context, memory);
            return previous.as_dict().at_slot(slot);
        }

        [[nodiscard]] std::pair<ValueView, TSDataView> target_link_dict_kv_projector(const void *context,
                                                                                     const void *memory,
                                                                                     std::size_t slot)
        {
            return {target_link_set_key_projector(context, memory, slot),
                    target_link_dict_ts_projector(context, memory, slot)};
        }

        [[nodiscard]] std::pair<ValueView, TSDataView> target_link_previous_dict_kv_projector(
            const void *context,
            const void *memory,
            std::size_t slot)
        {
            return {target_link_previous_key_projector(context, memory, slot),
                    target_link_previous_dict_ts_projector(context, memory, slot)};
        }

        [[nodiscard]] bool target_link_dict_slot_valid(const void *context, const void *memory, std::size_t slot)
        {
            auto target = target_link_target_view(context, memory);
            // Sentinel slot_live answers false for unbound, short-circuiting
            // before the bounds-checked at_slot.
            return target.as_dict().slot_live(slot) && target.as_dict().at_slot(slot).has_current_value();
        }

        [[nodiscard]] Range<TSDataView> target_link_dict_ts_range(
            const void *context,
            const void *memory,
            Range<TSDataView>::predicate_fn predicate)
        {
            if (target_link_target_view(context, memory).valid())
            {
                return Range<TSDataView>{.context = context, .memory = memory,
                                         .limit = target_link_set_slot_capacity(context, memory),
                                         .predicate = predicate, .projector = &target_link_dict_ts_projector};
            }
            return target_link_empty_ts_data_range();
        }

        [[nodiscard]] KeyValueRange<ValueView, TSDataView> target_link_dict_kv_range(
            const void *context,
            const void *memory,
            KeyValueRange<ValueView, TSDataView>::predicate_fn predicate)
        {
            if (target_link_target_view(context, memory).valid())
            {
                return KeyValueRange<ValueView, TSDataView>{.context = context, .memory = memory,
                                                            .limit = target_link_set_slot_capacity(context, memory),
                                                            .predicate = predicate,
                                                            .projector = &target_link_dict_kv_projector};
            }
            return target_link_empty_ts_data_kv_range();
        }

        [[nodiscard]] Range<ValueView> target_link_dict_valid_keys_range(const void *context, const void *memory)
        {
            return target_link_set_range(context, memory, &target_link_dict_slot_valid);
        }

        [[nodiscard]] Range<TSDataView> target_link_dict_values_range(const void *context, const void *memory)
        {
            return target_link_dict_ts_range(context, memory, &target_link_set_slot_live);
        }

        [[nodiscard]] Range<TSDataView> target_link_dict_valid_values_range(const void *context, const void *memory)
        {
            return target_link_dict_ts_range(context, memory, &target_link_dict_slot_valid);
        }

        [[nodiscard]] Range<ValueView> target_link_dict_modified_keys_range(const void *context, const void *memory)
        {
            return target_link_set_range(context, memory, &target_link_dict_slot_modified);
        }

        [[nodiscard]] Range<TSDataView> target_link_dict_modified_values_range(const void *context,
                                                                               const void *memory)
        {
            return target_link_dict_ts_range(context, memory, &target_link_dict_slot_modified);
        }

        [[nodiscard]] Range<TSDataView> target_link_dict_added_values_range(const void *context, const void *memory)
        {
            return target_link_dict_ts_range(context, memory, &target_link_set_slot_added);
        }

        [[nodiscard]] bool target_link_previous_value_removed(const void *context, const void *memory,
                                                               std::size_t slot)
        {
            const auto previous = target_link_previous_view(context, memory);
            return previous.as_dict().slot_published(slot) && target_link_previous_slot_removed(context, memory, slot);
        }

        [[nodiscard]] Range<ValueView> target_link_dict_removed_keys_range(const void *context, const void *memory)
        {
            const auto previous = target_link_previous_view(context, memory);
            if (!previous.valid())
            {
                const auto *link = target_link_for(context, memory);
                const auto producer = target_link_target_view(context, memory);
                return link->structural_transition_active() ? target_link_empty_value_range()
                                                            : producer.as_dict().removed_keys();
            }
            return Range<ValueView>{.context = context, .memory = memory,
                                    .limit = previous.as_dict().slot_capacity(),
                                    .predicate = &target_link_previous_value_removed,
                                    .projector = &target_link_previous_key_projector};
        }

        [[nodiscard]] Range<TSDataView> target_link_dict_removed_values_range(const void *context, const void *memory)
        {
            const auto previous = target_link_previous_view(context, memory);
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            if (previous.valid() && state->slot_access != nullptr)
            {
                return Range<TSDataView>{.context = context, .memory = memory,
                                         .limit = state->slot_access->slot_capacity(previous),
                                         .predicate = &target_link_previous_value_removed,
                                         .projector = &target_link_previous_dict_ts_projector};
            }
            const auto producer = target_link_target_view(context, memory);
            return target_link_for(context, memory)->structural_transition_active() ? target_link_empty_ts_data_range()
                                                                                   : producer.as_dict().removed_values();
        }

        [[nodiscard]] KeyValueRange<ValueView, TSDataView> target_link_dict_items_range(const void *context,
                                                                                        const void *memory)
        {
            return target_link_dict_kv_range(context, memory, &target_link_set_slot_live);
        }

        [[nodiscard]] KeyValueRange<ValueView, TSDataView> target_link_dict_valid_items_range(const void *context,
                                                                                              const void *memory)
        {
            return target_link_dict_kv_range(context, memory, &target_link_dict_slot_valid);
        }

        [[nodiscard]] KeyValueRange<ValueView, TSDataView> target_link_dict_modified_items_range(const void *context,
                                                                                                 const void *memory)
        {
            return target_link_dict_kv_range(context, memory, &target_link_dict_slot_modified);
        }

        [[nodiscard]] KeyValueRange<ValueView, TSDataView> target_link_dict_added_items_range(const void *context,
                                                                                              const void *memory)
        {
            return target_link_dict_kv_range(context, memory, &target_link_set_slot_added);
        }

        [[nodiscard]] KeyValueRange<ValueView, TSDataView> target_link_dict_removed_items_range(const void *context,
                                                                                                const void *memory)
        {
            const auto previous = target_link_previous_view(context, memory);
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            if (previous.valid() && state->slot_access != nullptr)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context = context, .memory = memory,
                    .limit = state->slot_access->slot_capacity(previous),
                    .predicate = &target_link_previous_value_removed,
                    .projector = &target_link_previous_dict_kv_projector};
            }
            const auto producer = target_link_target_view(context, memory);
            return target_link_for(context, memory)->structural_transition_active() ? target_link_empty_ts_data_kv_range()
                                                                                   : producer.as_dict().removed_items();
        }

        [[nodiscard]] std::size_t target_link_indexed_size(const void *context, const void *memory) noexcept
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            assert(state->indexed_access != nullptr);
            return state->indexed_access->size(target);
        }

        [[nodiscard]] TSDataView target_link_indexed_child(const void *context,
                                                           const void *memory,
                                                           std::size_t index)
        {
            const auto *state = static_cast<const TSInputTargetLinkContext *>(context);
            auto target = target_link_target_view(context, memory);
            return target.valid() && state->indexed_access != nullptr ? state->indexed_access->child(target, index)
                                                                      : TSDataView{};
        }

        [[nodiscard]] TSRoleTypeRef target_link_indexed_element_binding(const void *context,
                                                                           const void *memory,
                                                                           std::size_t index) noexcept
        {
            return fallback_on_exception(TSRoleTypeRef{}, [&] {
                auto child = target_link_indexed_child(context, memory, index);
                return child.storage_type();
            });
        }

        [[nodiscard]] const void *target_link_indexed_element_memory(const void *context,
                                                                     const void *memory,
                                                                     std::size_t index) noexcept
        {
            return fallback_on_exception<const void *>(nullptr, [&] {
                return target_link_indexed_child(context, memory, index).data();
            });
        }

        [[nodiscard]] void *target_link_indexed_mutable_element_memory(const void *context,
                                                                       void *memory,
                                                                       std::size_t index) noexcept
        {
            return const_cast<void *>(target_link_indexed_element_memory(context, memory, index));
        }

        /** Forward the producer's structural delta so a target-bound dynamic
            TSL input reports the same added/removed indices (RFC 0031). */
        [[nodiscard]] IndexedStructuralDelta target_link_structural_delta(const void *context,
                                                                          const void *memory) noexcept
        {
            return fallback_on_exception(IndexedStructuralDelta{}, [&] {
                auto target = target_link_target_view(context, memory);
                if (!target.valid()) { return IndexedStructuralDelta{}; }
                const auto &ops = static_cast<const IndexedTSDataOps &>(target.ops());
                if (ops.structural_delta_impl == nullptr) { return IndexedStructuralDelta{}; }
                return ops.structural_delta_impl(ops.context, target.data());
            });
        }

        [[nodiscard]] Range<std::size_t> target_link_removed_positions(const void *context, const void *memory)
        {
            const auto target = target_link_target_view(context, memory);
            if (!target.valid()) { return {}; }
            const auto time = target_link_tracking(context, memory)->last_modified_time;
            return target.as_list().removed_positions(time);
        }

        [[nodiscard]] const void *target_link_retained_element_memory(const void *context,
                                                                       const void *memory,
                                                                       std::size_t index) noexcept
        {
            return fallback_on_exception<const void *>(nullptr, [&] {
                auto target = target_link_target_view(context, memory);
                if (!target.valid()) { return static_cast<const void *>(nullptr); }
                const auto &ops = static_cast<const IndexedTSDataOps &>(target.ops());
                if (ops.retained_element_memory_impl == nullptr)
                {
                    return static_cast<const void *>(nullptr);
                }
                return ops.retained_element_memory_impl(ops.context, target.data(), index);
            });
        }

        void target_link_resize(const void *context, void *memory, std::size_t size,
                                DateTime modified_time, TSLRegrowth regrowth)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            if (link == nullptr || !link->target_output().bound())
            {
                throw std::logic_error("TSInput target-link list resize requires a bound target output");
            }
            auto target = link->target_output().view(modified_time);
            target.as_list().resize(size, regrowth);
        }

        [[nodiscard]] TSWDataView target_link_window_view(const void *context, const void *memory)
        {
            auto target = target_link_target_view(context, memory);
            if (!target.valid()) { throw std::logic_error("TSInput target-link window access requires a bound target"); }
            return target.as_window();
        }

        [[nodiscard]] std::size_t target_link_window_size(const void *context, const void *memory) noexcept
        {
            auto target = target_link_target_view(context, memory);
            return target.as_window().size();
        }

        [[nodiscard]] ValueView target_link_window_element_at(const void *context,
                                                              const void *memory,
                                                              std::size_t index)
        {
            return target_link_window_view(context, memory).at(index);
        }

        [[nodiscard]] DateTime target_link_window_time_at(const void *context,
                                                               const void *memory,
                                                               std::size_t index)
        {
            return target_link_window_view(context, memory).time_at(index);
        }

        [[nodiscard]] ValueView target_link_window_time_element_at(const void *context,
                                                                   const void *memory,
                                                                   std::size_t index)
        {
            return target_link_window_view(context, memory).time_value_at(index);
        }

        [[nodiscard]] DateTime target_link_window_replaced_time(const void *context, const void *memory)
        {
            auto target = target_link_target_view(context, memory);
            if (!target.valid()) { return MIN_DT; }
            const auto &ops = static_cast<const TSWDataOps &>(target.ops());
            return ops.replaced_time_impl ? ops.replaced_time_impl(ops.context, target.data()) : MIN_DT;
        }

        [[nodiscard]] DateTime target_link_window_cleared_time(const void *context,
                                                                const void *memory) noexcept
        {
            return fallback_on_exception(MIN_DT, [&] {
                auto target = target_link_target_view(context, memory);
                if (!target.valid()) { return MIN_DT; }
                const auto &ops = static_cast<const TSWDataOps &>(target.ops());
                return ops.cleared_time_impl != nullptr
                           ? ops.cleared_time_impl(ops.context, target.data())
                           : MIN_DT;
            });
        }

        [[nodiscard]] DateTime target_link_window_evicted_time(const void *context,
                                                                const void *memory) noexcept
        {
            return fallback_on_exception(MIN_DT, [&] {
                auto target = target_link_target_view(context, memory);
                if (!target.valid()) { return MIN_DT; }
                const auto &ops = static_cast<const TSWDataOps &>(target.ops());
                return ops.evicted_time_impl != nullptr
                           ? ops.evicted_time_impl(ops.context, target.data())
                           : MIN_DT;
            });
        }

        [[nodiscard]] ValueView target_link_window_evicted_element(const void *context,
                                                                    const void *memory)
        {
            auto target = target_link_target_view(context, memory);
            if (!target.valid()) { return {}; }
            const auto &ops = static_cast<const TSWDataOps &>(target.ops());
            return ops.evicted_element_impl != nullptr
                       ? ops.evicted_element_impl(ops.context, target.data())
                       : ValueView{};
        }

        [[nodiscard]] std::size_t target_link_window_capacity(const void *context, const void *memory) noexcept
        {
            auto target = target_link_target_view(context, memory);
            return target.as_window().capacity();
        }

        [[nodiscard]] bool target_link_window_full(const void *context, const void *memory)
        {
            auto target = target_link_target_view(context, memory);
            return target.as_window().full();
        }

        // Forwarded map outputs use input-role target links. The outer window
        // mutation has already checked per-cycle push/clear ordering; dispatch
        // into the owning target strategy and publish through its normal tracker.
        TSOutputView writable_window_target(const void *context, void *memory, DateTime time)
        {
            const auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            if (link == nullptr || !link->producer_output().bound())
                throw std::logic_error("TSInput target-link window write requires a bound target output");
            return link->target_output().view(time);
        }

        template <typename Write>
        void write_target_link_window(const void *context, void *memory, DateTime time, Write write)
        {
            auto target = writable_window_target(context, memory, time);
            auto data = target.data_view().borrowed_ref();
            const auto &ops = static_cast<const TSWDataOps &>(data.ops());
            auto mutation = target.begin_mutation(time);
            write(ops, data.mutable_data());
            mutation.mark_modified();
        }

        void target_link_window_push(const void *context, void *memory, const ValueView &value, DateTime time)
        {
            write_target_link_window(context, memory, time, [&](const TSWDataOps &ops, void *target) {
                ops.push_impl(ops.context, target, value, time);
            });
        }
        bool target_link_window_expire(const void *context, void *memory, DateTime time)
        {
            auto target = writable_window_target(context, memory, time);
            return target.as_window().begin_mutation(time).expire();
        }

        void target_link_window_apply_delta(const void *context, void *memory, bool cleared, const ValueView &added,
                                            const IndexedValueView &removed, DateTime time)
        {
            write_target_link_window(context, memory, time, [&](const TSWDataOps &ops, void *target) {
                ops.apply_window_delta_impl(ops.context, target, cleared, added, removed, time);
            });
        }

        Range<ValueView> target_link_window_removed_values(const void *context, const void *memory, DateTime time)
        {
            auto target = target_link_target_view(context, memory);
            return target.as_window().removed_values(time);
        }

        Range<DateTime> target_link_window_removed_value_times(const void *context, const void *memory, DateTime time)
        {
            auto target = target_link_target_view(context, memory);
            return target.as_window().removed_value_times(time);
        }

        void target_link_window_clear(const void *context, void *memory, DateTime time)
        {
            write_target_link_window(context, memory, time, [&](const TSWDataOps &ops, void *target) {
                ops.clear_impl(ops.context, target, time);
            });
        }
        void target_link_window_replace_samples(const void *context, void *memory, const ValueView &values,
                                                std::span<const DateTime> times, DateTime time)
        {
            write_target_link_window(context, memory, time, [&](const TSWDataOps &ops, void *target) {
                ops.replace_samples_impl(ops.context, target, values, times, time);
            });
        }


        void sync_link_after_write(const TSInputTargetLinkContext &context, TSInputTargetLinkStorage &link,
                                   const TSDataView &target, DateTime modified_time)
        {
            if (context.slot_access != nullptr) { context.slot_access->sync_after_write(link, target, modified_time); }
            else { follow_target_after_write(link, target, modified_time); }
        }

        void sync_link_view_after_write(const TSDataView &link_view, const TSDataView &target, DateTime modified_time)
        {
            const auto &context = *static_cast<const TSInputTargetLinkContext *>(link_view.ops().context);
            if (auto *link = target_link_storage_at(context, link_view.mutable_data()); link != nullptr)
            {
                sync_link_after_write(context, *link, target, modified_time);
            }
        }

        /**
         * Write-through: a value written to a bound link lands on the TARGET
         * output through its standard mutation path (modified tracking and
         * parent recording included). This is what lets a node whose output is
         * a forwarding endpoint (``map_`` child terminals re-homed onto the
         * parent's TSD elements) write externally-owned storage directly.
         */
        template <typename Write>
        [[nodiscard]] bool write_target_link_value(const void *context, void *memory, DateTime modified_time,
                                                    Write write)
        {
            const auto &state = *static_cast<const TSInputTargetLinkContext *>(context);
            auto *link = target_link_storage_at(state, memory);
            if (link == nullptr || !link->target_output().bound())
            {
                throw std::logic_error("TSInput target-link write-through requires a bound target output");
            }
            auto target_view = link->target_output().view(modified_time);
            auto mutation    = target_view.begin_mutation(modified_time);
            const bool changed = write(mutation);
            sync_link_after_write(state, *link, target_view.data_view(), modified_time);
            return changed;
        }

        [[nodiscard]] bool target_link_copy_value_from(const void *context, void *memory, const ValueView &value,
                                                       DateTime modified_time)
        {
            return write_target_link_value(context, memory, modified_time,
                [&](TSDataMutationView &mutation) { return mutation.copy_value_from(value); });
        }

        [[nodiscard]] bool target_link_move_value_from(const void *context, void *memory, ValueView value,
                                                       DateTime modified_time)
        {
            return write_target_link_value(context, memory, modified_time,
                [&](TSDataMutationView &mutation) { return mutation.move_value_from(std::move(value)); });
        }

        /**
         * Delta write-through (the copy/move pattern extended): a delta
         * applied to a forwarding endpoint lands on its producer through
         * its own ops - python map_ children apply canonical deltas to their
         * re-homed terminals.
         */
        [[nodiscard]] TSOutputView target_link_delta_target(const void *context, const TSOutputView &out)
        {
            const auto *link =
                target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), out.data_view().data());
            if (link == nullptr || !link->producer_output().bound())
            {
                throw std::logic_error("TSInput target-link delta write-through requires a bound target output");
            }
            return link->producer_output().view(out.evaluation_time());
        }

        [[nodiscard]] bool target_link_delta_has_effect_op(const TSOutputView &out, const ValueView &delta)
        {
            const auto &out_ops = out.data_view().ops();
            auto target = target_link_delta_target(out_ops.context, out);
            return target.data_view().ops().delta_has_effect_impl(target, delta);
        }

        void target_link_apply_delta_op(const TSOutputView &out, const ValueView &delta)
        {
            const auto &out_ops = out.data_view().ops();
            auto target = target_link_delta_target(out_ops.context, out);
            // A strict removal can throw after earlier removals have committed.
            auto sync = UnwindCleanupGuard([&] { ts_input_seams::sync_target_link_after_write(out, target); });
            ::hgraph::apply_delta(target, delta);
            sync.complete();
        }


        /**
         * Child-modification notifications for children reached THROUGH a
         * link view: ``at_slot``/child projections stamp the accessing view
         * as the child's parent, so a child written via a forwarding link
         * carries the LINK as its parent. The link is a transparent alias -
         * the notification must land on the TARGET (slot/delta bits + the
         * target's own tracking and parent chain), exactly as if the child
         * had been reached through the target directly. The generic caller
         * (TSParentLink::notify_child_modified) separately records the
         * link's own tracking and continues the LINK's chain.
         */
        void target_link_record_child_modified(const void *context, void *memory, std::size_t child_id,
                                               DateTime modified_time)
        {
            auto target = target_link_target_view(context, memory);
            if (!target.valid()) { return; }
            const auto &ops = target.ops();
            ops.record_child_modified_impl(ops.context, const_cast<void *>(target.data()), child_id, modified_time);
            auto *state = ops.mutable_tracking_impl(ops.context, const_cast<void *>(target.data()));
            if (state != nullptr && state->record_modified(modified_time))
            {
                state->parent.notify_child_modified(modified_time);
            }
        }

        [[nodiscard]] TSDataOps target_link_base_ops(TSInputTargetLinkContext &context)
        {
            const bool atomic_delta  = context.schema->kind == TSTypeKind::TS || context.schema->kind == TSTypeKind::REF;
            const auto capture_delta = [&]() -> Value (*)(const TSInputView &) {
                switch (context.schema->kind)
                {
                case TSTypeKind::SIGNAL: return &ts_data_detail::capture_delta_signal;
                case TSTypeKind::TSW: return &ts_data_detail::capture_delta_tsw;
                case TSTypeKind::TSS: return &ts_data_detail::capture_delta_tss;
                case TSTypeKind::TSD: return &ts_data_detail::capture_delta_tsd;
                case TSTypeKind::TSL: return &ts_data_detail::capture_delta_tsl;
                case TSTypeKind::TSB: return &ts_data_detail::capture_delta_tsb;
                case TSTypeKind::TS:
                case TSTypeKind::REF: return &ts_data_detail::capture_delta_ts;
                }
                return &ts_data_detail::capture_delta_ts;
            }();
            const auto moved_delta = [&]() -> PyNewRef (*)(const detail::SampledMove &) {
                switch (context.schema->kind)
                {
                case TSTypeKind::TSS: return &python_ops_detail::forwarder<&PythonOps::TSData::moved_set_delta_to_python>::call;
                case TSTypeKind::TSD: return &python_ops_detail::forwarder<&PythonOps::TSData::moved_dict_delta_to_python>::call;
                case TSTypeKind::TSL: return &python_ops_detail::forwarder<&PythonOps::TSData::moved_list_delta_to_python>::call;
                case TSTypeKind::TSB: return &python_ops_detail::forwarder<&PythonOps::TSData::moved_bundle_delta_to_python>::call;
                default: return &ts_data_detail::missing_moved_delta_to_python;
                }
            }();
            return TSDataOps{
                .context                    = &context,
                .kind                       = context.schema->kind,
                .allows_mutation            = true,
                .is_target_link             = true,
                .ownership_ops              = &target_link_ownership_ops(),
                .current_state_ops          = &ts_current_state_detail::current_state_ops_for(*context.schema),
                .layout_impl                = &target_link_layout,
                .tracking_impl              = &target_link_tracking,
                .mutable_tracking_impl      = &target_link_mutable_tracking,
                .has_current_value_impl     = &target_link_has_current_value,
                .all_valid_impl             = &target_link_all_valid,
                .value_view_impl            = &target_link_value_view,
                .delta_view_impl            = atomic_delta ? &target_link_atomic_delta_view : &target_link_delta_view,
                .current_delta_view_impl    = [](const void *c, const void *m) {
                    if (!m) return ValueView{target_link_layout(c)->canonical_delta_binding, nullptr};
                    return target_link_target_view(c, m).current_delta_value();
                },
                .value_memory_impl          = &target_link_value_memory,
                .delta_memory_impl          = atomic_delta ? &target_link_atomic_delta_memory : &target_link_delta_memory,
                .record_child_modified_impl = &target_link_record_child_modified,
                .copy_value_from_impl       = &target_link_copy_value_from,
                .move_value_from_impl       = &target_link_move_value_from,
                .capture_delta_impl         = capture_delta,
                .delta_has_effect_impl      = &target_link_delta_has_effect_op,
                .apply_delta_impl           = &target_link_apply_delta_op,
                // The bound target's value / delta convert on the bridge
                // (RFC 0035); authoring goes through the target's own family.
                .python_family        = PythonTSDataFamily::target_link,
                .to_python_impl       = &python_ops_detail::forwarder<&PythonOps::TSData::target_link_to_python>::call,
                .delta_to_python_impl = &python_ops_detail::forwarder<&PythonOps::TSData::target_link_delta_to_python>::call,
                .value_as_delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::target_link_value_as_delta_to_python>::call,
                .moved_delta_to_python_impl = moved_delta,
            };
        }

        void configure_target_link_set_ops(
            TSSDataOps &ops,
            SlotTSDataMutationResult (*insert_key)(const void *, void *, const ValueView &, DateTime),
            SlotTSDataMutationResult (*remove_key)(const void *, void *, const ValueView &, DateTime),
            SlotTSDataMutationResult (*remove_slot)(const void *, void *, std::size_t, DateTime))
        {
            ops.size_impl                      = &target_link_set_size;
            ops.slot_capacity_impl             = &target_link_set_slot_capacity;
            ops.slot_occupied_impl             = &target_link_set_slot_occupied;
            ops.slot_live_impl                 = &target_link_set_slot_live;
            ops.slot_added_impl                = &target_link_set_slot_added;
            ops.slot_removed_impl              = &target_link_set_slot_removed;
            ops.next_added_slot_impl           = &target_link_set_next_delta_slot<true>;
            ops.next_removed_slot_impl         = &target_link_set_next_delta_slot<false>;
            ops.key_at_slot_impl               = &target_link_set_key_at_slot;
            ops.contains_impl                  = &target_link_set_contains;
            ops.find_slot_impl                 = &target_link_set_find_slot;
            ops.find_stored_slot_impl          = &target_link_set_find_stored_slot;
            ops.key_removed_impl               = &target_link_set_key_removed;
            ops.make_values_range_impl         = &target_link_set_live_range;
            ops.make_added_values_range_impl   = &target_link_set_added_range;
            ops.make_removed_values_range_impl = &target_link_set_removed_range;
            ops.insert_key_impl                = insert_key;
            ops.remove_key_impl                = remove_key;
            ops.remove_slot_impl               = remove_slot;
            ops.touch_impl                     = &target_link_touch_slots;
            ops.reserve_impl                   = &target_link_reserve_slots;
            ops.subscribe_slot_observer_impl   = &target_link_subscribe_slot_observer;
            ops.unsubscribe_slot_observer_impl = &target_link_unsubscribe_slot_observer;
        }

        template <typename Context>
        void initialise_target_link_context(Context &context,
                                            const TSValueTypeMetaData &schema,
                                            std::size_t storage_offset,
                                            TypeRole storage_role)
        {
            context.schema = &schema;
            context.storage_role = storage_role;
            context.storage_offset = storage_offset;
            context.storage_access = &target_link_storage_access_for(schema.kind);
        }

        [[nodiscard]] TSInputTargetLinkContextOwner
        make_base_target_link_context(const TSValueTypeMetaData &schema,
                                      const MemoryUtils::StoragePlan &,
                                      std::size_t storage_offset,
                                      const TSDataLayout &regular_layout,
                                      TypeRole storage_role)
        {
            using Context = TargetLinkContextFor<TSDataLayout, TSDataOps>;
            auto storage = make_target_link_context_storage<Context>();
            auto *context = storage.as<Context>();
            initialise_target_link_context(*context, schema, storage_offset, storage_role);
            context->layout = regular_layout;
            context->layout.tracking_offset = storage_offset;
            context->ops = target_link_base_ops(*context);
            context->active_layout = &context->layout;
            context->active_ops = &context->ops;
            return finish_target_link_context(std::move(storage), *context);
        }

        [[nodiscard]] TSInputTargetLinkContextOwner
        make_set_target_link_context(const TSValueTypeMetaData &schema,
                                     const MemoryUtils::StoragePlan &root_plan,
                                     std::size_t storage_offset,
                                     const TSDataLayout &regular_layout,
                                     TypeRole storage_role)
        {
            using Context = TargetLinkContextFor<TSSDataLayout, TSSDataOps>;
            auto storage = make_target_link_context_storage<Context>();
            auto *context = storage.as<Context>();
            initialise_target_link_context(*context, schema, storage_offset, storage_role);
            context->layout = static_cast<const TSSDataLayout &>(regular_layout);
            context->layout.tracking_offset = storage_offset;
            context->ops = TSSDataOps{};
            static_cast<TSDataOps &>(context->ops) = target_link_base_ops(*context);
            static_cast<TSDataOps &>(context->ops).clear_collection_impl = &target_link_clear_set;
            context->ops.delta_to_python_impl =
                &python_ops_detail::forwarder<&PythonOps::TSData::target_link_set_delta_to_python>::call;
            configure_target_link_set_ops(context->ops, &target_link_insert_key<TSSDataOps>,
                                          &target_link_remove_key<TSSDataOps>,
                                          &target_link_remove_slot<TSSDataOps>);
            configure_target_link_delta_binding(*context, schema, root_plan, context->layout, context->ops);
            context->slot_access = &target_link_set_access;
            context->active_layout = &context->layout;
            context->active_ops = &context->ops;
            context->link_type = TSRoleTypeRef{intern_ts_type(schema, TypeRole::Input, root_plan, context->ops)};
            return finish_target_link_context(std::move(storage), *context);
        }

        [[nodiscard]] TSInputTargetLinkContextOwner
        make_dict_target_link_context(const TSValueTypeMetaData &schema,
                                      const MemoryUtils::StoragePlan &root_plan,
                                      std::size_t storage_offset,
                                      const TSDataLayout &regular_layout,
                                      TypeRole storage_role)
        {
            auto storage = make_target_link_context_storage<TargetLinkDictContext>();
            auto *context = storage.as<TargetLinkDictContext>();
            initialise_target_link_context(*context, schema, storage_offset, storage_role);
            context->slot_access = &target_link_dict_key_access;

            context->dict_layout = static_cast<const TSDDataLayout &>(regular_layout);
            context->dict_layout.tracking_offset = storage_offset;

            context->dict_ops = TSDDataOps{};
            static_cast<TSDataOps &>(context->dict_ops) = target_link_base_ops(*context);
            static_cast<TSDataOps &>(context->dict_ops).clear_collection_impl = &ts_data_detail::clear_tsd_collection;
            configure_target_link_set_ops(context->dict_ops, &target_link_insert_key<TSDDataOps>,
                                          &target_link_remove_key<TSDDataOps>,
                                          &target_link_remove_slot<TSDDataOps>);
            context->dict_ops.delta_to_python_impl =
                &python_ops_detail::forwarder<&PythonOps::TSData::target_link_dict_delta_to_python>::call;
            context->dict_ops.child_binding_at_slot_impl = &target_link_dict_child_binding_at_slot;
            context->dict_ops.structural_delta_current_impl = &target_link_dict_structural_delta_current;
            context->dict_ops.child_at_slot_impl = &target_link_dict_child_at_slot;
            context->dict_ops.slot_modified_impl = &target_link_dict_slot_modified;
            context->dict_ops.next_modified_slot_impl = &target_link_dict_next_modified_slot;
            context->dict_ops.membership_slot_added_impl = &target_link_dict_membership_added;
            context->dict_ops.next_membership_added_slot_impl = &target_link_dict_next_membership_added;
            context->dict_ops.membership_slot_removed_impl = &target_link_set_slot_removed;
            context->dict_ops.next_membership_removed_slot_impl = &target_link_dict_next_membership_removed;
            context->dict_ops.make_ts_values_range_impl = &target_link_dict_values_range;
            context->dict_ops.make_valid_keys_range_impl = &target_link_dict_valid_keys_range;
            context->dict_ops.make_valid_ts_values_range_impl = &target_link_dict_valid_values_range;
            context->dict_ops.make_modified_keys_range_impl = &target_link_dict_modified_keys_range;
            context->dict_ops.make_modified_ts_values_range_impl = &target_link_dict_modified_values_range;
            context->dict_ops.make_added_ts_values_range_impl = &target_link_dict_added_values_range;
            context->dict_ops.make_removed_values_range_impl = &target_link_dict_removed_keys_range;
            context->dict_ops.make_removed_ts_values_range_impl = &target_link_dict_removed_values_range;
            context->dict_ops.make_ts_kv_range_impl = &target_link_dict_items_range;
            context->dict_ops.make_valid_ts_kv_range_impl = &target_link_dict_valid_items_range;
            context->dict_ops.make_modified_ts_kv_range_impl = &target_link_dict_modified_items_range;
            context->dict_ops.make_added_ts_kv_range_impl = &target_link_dict_added_items_range;
            context->dict_ops.make_removed_ts_kv_range_impl = &target_link_dict_removed_items_range;

            // The key set's layout is the regular key set's (bindings and the
            // key set's canonical delta), tracked at this link's offset.
            if (const auto regular_key_set = context->dict_layout.key_set_type; regular_key_set)
            {
                const auto &key_set_ops    = regular_key_set.ops_ref();
                const auto *key_set_layout = key_set_ops.layout_impl(key_set_ops.context);
                if (key_set_layout == nullptr)
                {
                    throw std::logic_error("TSInput target-link TSD key-set layout is not resolved");
                }
                context->key_set_layout = static_cast<const TSSDataLayout &>(*key_set_layout);
                context->key_set_layout.tracking_offset = storage_offset;
            }
            const auto *key_set_schema = TypeRegistry::instance().tss(schema.key_type());
            if (key_set_schema == nullptr)
            {
                throw std::logic_error("TSInput target-link TSD key-set schema is not resolved");
            }
            context->key_set_ops = TSSDataOps{};
            TSDataOps key_set_base_ops = target_link_base_ops(*context);
            key_set_base_ops.kind = TSTypeKind::TSS;
            key_set_base_ops.current_state_ops = &ts_current_state_detail::current_state_ops_for(*key_set_schema);
            key_set_base_ops.layout_impl = &target_link_key_set_layout;
            key_set_base_ops.tracking_impl = &target_link_key_set_tracking;
            key_set_base_ops.mutable_tracking_impl = &target_link_mutable_key_set_tracking;
            key_set_base_ops.clear_collection_impl = &ts_data_detail::clear_tss_collection;
            key_set_base_ops.has_current_value_impl = [](const void *c, const void *m) {
                return target_link_key_set_producer(c, m).has_current_value();
            };
            key_set_base_ops.all_valid_impl = key_set_base_ops.has_current_value_impl;
            key_set_base_ops.value_view_impl = [](const void *c, const void *m) {
                return target_link_key_set_producer(c, m).value();
            };
            key_set_base_ops.current_delta_view_impl = [](const void *c, const void *m) {
                if (!m) return ValueView{target_link_key_set_layout(c)->canonical_delta_binding, nullptr};
                return target_link_key_set_producer(c, m).current_delta_value();
            };
            key_set_base_ops.delta_view_impl = [](const void *c, const void *m, DateTime time) {
                return target_link_key_set_producer(c, m).delta_value(time);
            };
            key_set_base_ops.delta_memory_impl = [](const void *c, const void *m) {
                const auto keys = target_link_key_set_producer(c, m);
                return keys.delta_value(target_link_key_set_tracking(c, m)->last_modified_time).data();
            };
            key_set_base_ops.value_memory_impl = [](const void *c, const void *m) {
                return target_link_key_set_producer(c, m).value().data();
            };
            key_set_base_ops.to_python_impl =
                &python_ops_detail::forwarder<&PythonOps::TSData::target_link_key_set_to_python>::call;
            key_set_base_ops.value_as_delta_to_python_impl =
                &python_ops_detail::forwarder<&PythonOps::TSData::target_link_key_set_value_as_delta_to_python>::call;
            key_set_base_ops.moved_delta_to_python_impl =
                &python_ops_detail::forwarder<&PythonOps::TSData::moved_set_delta_to_python>::call;
            key_set_base_ops.delta_to_python_impl =
                &python_ops_detail::forwarder<&PythonOps::TSData::target_link_set_delta_to_python>::call;
            key_set_base_ops.capture_delta_impl = &ts_data_detail::capture_delta_tss;
            key_set_base_ops.delta_has_effect_impl = &ts_data_detail::delta_has_effect_tss;
            key_set_base_ops.apply_delta_impl = &ts_data_detail::apply_delta_tss;
            static_cast<TSDataOps &>(context->key_set_ops) = key_set_base_ops;
            configure_target_link_set_ops(context->key_set_ops, &target_link_insert_key<TSDDataOps>,
                                          &target_link_remove_key<TSDDataOps>,
                                          &target_link_remove_slot<TSDDataOps>);
            context->dict_layout.key_set_type = TSRoleTypeRef{intern_ts_type(
                *key_set_schema, storage_role, root_plan, context->key_set_ops,
                ts_labels::tsd_key_set_label(storage_role))};

            configure_target_link_delta_binding(
                *context, schema, root_plan, context->dict_layout, context->dict_ops);
            context->active_layout = &context->dict_layout;
            context->active_ops = &context->dict_ops;
            context->link_type = TSRoleTypeRef{intern_ts_type(schema, TypeRole::Input, root_plan, context->dict_ops)};
            return finish_target_link_context(std::move(storage), *context);
        }

        [[nodiscard]] TSInputTargetLinkContextOwner
        make_indexed_target_link_context(const TSValueTypeMetaData &schema,
                                         const MemoryUtils::StoragePlan &root_plan,
                                         std::size_t storage_offset,
                                         const TSDataLayout &regular_layout,
                                         TypeRole storage_role)
        {
            if (schema.kind == TSTypeKind::TSB)
            {
                using Context = TargetLinkBundleContext;
                auto storage = make_target_link_context_storage<Context>();
                auto *context = storage.as<Context>();
                initialise_target_link_context(*context, schema, storage_offset, storage_role);
                context->layout = static_cast<const FixedTSBDataLayout &>(regular_layout);
                context->layout.tracking_offset = storage_offset;
                context->ops = IndexedTSDataOps{};
                static_cast<TSDataOps &>(context->ops) = target_link_base_ops(*context);
                static_cast<TSDataOps &>(context->ops).inspection_ops =
                    &target_link_bundle_inspection_ops();
                static_cast<TSDataOps &>(context->ops).indexed_child_count_impl = &target_link_indexed_size;
                static_cast<TSDataOps &>(context->ops).indexed_child_binding_impl = &target_link_indexed_element_binding;
                static_cast<TSDataOps &>(context->ops).indexed_child_memory_impl = &target_link_indexed_element_memory;
                static_cast<TSDataOps &>(context->ops).mutable_indexed_child_memory_impl =
                    &target_link_indexed_mutable_element_memory;
                context->ops.size_impl = &target_link_indexed_size;
                context->ops.element_binding_impl = &target_link_indexed_element_binding;
                context->ops.element_memory_impl = &target_link_indexed_element_memory;
                context->ops.mutable_element_memory_impl = &target_link_indexed_mutable_element_memory;
                configure_target_link_delta_binding(*context, schema, root_plan, context->layout, context->ops);
                context->indexed_access = &target_link_bundle_access;
                context->active_layout = &context->layout;
                context->active_ops = &context->ops;
                return finish_target_link_context(std::move(storage), *context);
            }
            using Context = TargetLinkListContext;
            auto storage = make_target_link_context_storage<Context>();
            auto *context = storage.as<Context>();
            initialise_target_link_context(*context, schema, storage_offset, storage_role);
            context->layout = regular_layout;
            context->layout.tracking_offset = storage_offset;
            context->ops = IndexedTSDataOps{};
            static_cast<TSDataOps &>(context->ops) = target_link_base_ops(*context);
            static_cast<TSDataOps &>(context->ops).indexed_child_count_impl = &target_link_indexed_size;
            static_cast<TSDataOps &>(context->ops).indexed_child_binding_impl = &target_link_indexed_element_binding;
            static_cast<TSDataOps &>(context->ops).indexed_child_memory_impl = &target_link_indexed_element_memory;
            static_cast<TSDataOps &>(context->ops).mutable_indexed_child_memory_impl =
                &target_link_indexed_mutable_element_memory;
            static_cast<TSDataOps &>(context->ops).indexed_child_growth =
                schema.is_unbounded_tsl();
            if (schema.kind == TSTypeKind::TSL)
            {
                context->ops.removed_positions_impl = &target_link_removed_positions;
            }
            if (schema.is_unbounded_tsl())
            {
                context->ops.structural_delta_impl = &target_link_structural_delta;
                context->ops.retained_element_memory_impl = &target_link_retained_element_memory;
                context->ops.resize_impl = &target_link_resize;
            }
            context->ops.size_impl = &target_link_indexed_size;
            context->ops.element_binding_impl = &target_link_indexed_element_binding;
            context->ops.element_memory_impl = &target_link_indexed_element_memory;
            context->ops.mutable_element_memory_impl = &target_link_indexed_mutable_element_memory;
            configure_target_link_delta_binding(*context, schema, root_plan, context->layout, context->ops);
            if (schema.is_unbounded_tsl())
            {
                context->vacant_move = std::make_unique<VacantListMove>();
                context->vacant_move->bind(context->layout.canonical_delta_binding, root_plan);
            }
            context->indexed_access = schema.kind == TSTypeKind::TSB ? &target_link_bundle_access
                                                                     : &target_link_list_access;
            context->active_layout = &context->layout;
            context->active_ops = &context->ops;
            return finish_target_link_context(std::move(storage), *context);
        }

        [[nodiscard]] TSInputTargetLinkContextOwner
        make_window_target_link_context(const TSValueTypeMetaData &schema,
                                        const MemoryUtils::StoragePlan &,
                                        std::size_t storage_offset,
                                        const TSDataLayout &regular_layout,
                                        TypeRole storage_role)
        {
            if (schema.is_duration_based())
            {
                using Context = TargetLinkContextFor<TimeTSWDataLayout, TSWDataOps>;
                auto storage = make_target_link_context_storage<Context>();
                auto *context = storage.as<Context>();
                initialise_target_link_context(*context, schema, storage_offset, storage_role);
                context->layout = static_cast<const TimeTSWDataLayout &>(regular_layout);
                context->layout.tracking_offset = storage_offset;
                context->ops = TSWDataOps{};
                static_cast<TSDataOps &>(context->ops) = target_link_base_ops(*context);
                context->ops.change_view_impl = &target_link_window_change_view;
                context->ops.delta_memory_impl = &target_link_window_delta_memory;
                context->ops.size_impl = &target_link_window_size;
                context->ops.element_at_impl = &target_link_window_element_at;
                context->ops.time_at_impl = &target_link_window_time_at;
                context->ops.time_element_at_impl = &target_link_window_time_element_at;
                context->ops.capacity_impl = &target_link_window_capacity;
                context->ops.full_impl = &target_link_window_full;
                context->ops.push_impl = &target_link_window_push;
                context->ops.expire_impl = &target_link_window_expire;
                context->ops.replaced_time_impl = &target_link_window_replaced_time;
                context->ops.apply_window_delta_impl = &target_link_window_apply_delta;
                context->ops.removed_values_impl = &target_link_window_removed_values;
                context->ops.removed_value_times_impl = &target_link_window_removed_value_times;
                context->ops.clear_impl = &target_link_window_clear;
                context->ops.replace_samples_impl = &target_link_window_replace_samples;
                context->ops.cleared_time_impl = &target_link_window_cleared_time;
                context->ops.evicted_time_impl = &target_link_window_evicted_time;
                context->ops.evicted_element_impl = &target_link_window_evicted_element;
                context->active_layout = &context->layout;
                context->active_ops = &context->ops;
                return finish_target_link_context(std::move(storage), *context);
            }

            using Context = TargetLinkContextFor<SizeTSWDataLayout, TSWDataOps>;
            auto storage = make_target_link_context_storage<Context>();
            auto *context = storage.as<Context>();
            initialise_target_link_context(*context, schema, storage_offset, storage_role);
            context->layout = static_cast<const SizeTSWDataLayout &>(regular_layout);
            context->layout.tracking_offset = storage_offset;
            context->ops = TSWDataOps{};
            static_cast<TSDataOps &>(context->ops) = target_link_base_ops(*context);
            context->ops.change_view_impl = &target_link_window_change_view;
            context->ops.delta_memory_impl = &target_link_window_delta_memory;
            context->ops.size_impl = &target_link_window_size;
            context->ops.element_at_impl = &target_link_window_element_at;
            context->ops.time_at_impl = &target_link_window_time_at;
            context->ops.time_element_at_impl = &target_link_window_time_element_at;
            context->ops.capacity_impl = &target_link_window_capacity;
            context->ops.full_impl = &target_link_window_full;
            context->ops.push_impl = &target_link_window_push;
            context->ops.expire_impl = &target_link_window_expire;
            context->ops.replaced_time_impl = &target_link_window_replaced_time;
            context->ops.apply_window_delta_impl = &target_link_window_apply_delta;
            context->ops.removed_values_impl = &target_link_window_removed_values;
            context->ops.removed_value_times_impl = &target_link_window_removed_value_times;
            context->ops.clear_impl = &target_link_window_clear;
            context->ops.replace_samples_impl = &target_link_window_replace_samples;
            context->ops.cleared_time_impl = &target_link_window_cleared_time;
            context->ops.evicted_time_impl = &target_link_window_evicted_time;
            context->ops.evicted_element_impl = &target_link_window_evicted_element;
            context->active_layout = &context->layout;
            context->active_ops = &context->ops;
            return finish_target_link_context(std::move(storage), *context);
        }
    }  // namespace

    const TSInputTargetLinkStorage *target_link_storage_at(const TSInputTargetLinkContext &context,
                                                           const void *memory) noexcept
    {
        return context.storage_access->get_const(advance(memory, context.storage_offset));
    }

    TSInputTargetLinkStorage *target_link_storage_at(const TSInputTargetLinkContext &context,
                                                     void *memory) noexcept
    {
        return context.storage_access->get_mutable(advance(memory, context.storage_offset));
    }

    namespace
    {
        [[nodiscard]] bool target_link_cancel_child_modified(const void *context, void *memory,
                                                             std::size_t child_id, DateTime modified_time)
        {
            auto *link = target_link_storage_at(*static_cast<const TSInputTargetLinkContext *>(context), memory);
            auto target = target_link_target_view(context, memory);
            if (link == nullptr || !target.valid()) { return false; }

            const auto &ops = target.ops();
            if (ops.ownership_ops == nullptr || ops.ownership_ops->cancel_child_modified == nullptr)
            {
                return false;
            }
            if (!ops.ownership_ops->cancel_child_modified(ops.context, const_cast<void *>(target.data()), child_id,
                                                          modified_time))
            {
                return false;
            }
            const auto *target_state = ops.tracking_impl(ops.context, target.data());
            if (target_state != nullptr) { target_state->parent.notify_child_cancelled(modified_time); }
            sync_links_below(*link, target, modified_time);
            const DateTime target_time = target.last_modified_time();
            if (link->tracking.last_modified_time == modified_time && target_time != modified_time)
            {
                link->tracking.last_modified_time = target_time;
                return true;
            }
            return false;
        }

        [[nodiscard]] const TSDataOwnershipOps &target_link_ownership_ops() noexcept
        {
            static const TSDataOwnershipOps ops{
                .child_count = [](const void *, const void *) noexcept { return std::size_t{0}; },
                .child_at = [](const void *, void *, std::size_t) noexcept { return TSDataOwnedChild{}; },
                .stop = [](const void *context, void *memory) noexcept {
                    const auto *target_context = static_cast<const TSInputTargetLinkContext *>(context);
                    if (target_context == nullptr || memory == nullptr) { return; }
                    if (auto *link = target_link_storage_at(*target_context, memory); link != nullptr)
                        link->unbind_noexcept();
                },
                .auxiliary_dynamic_storage = [](const void *context,
                                                const void *memory) noexcept {
                    const auto *target_context =
                        static_cast<const TSInputTargetLinkContext *>(context);
                    if (target_context == nullptr || memory == nullptr)
                        return DynamicStorageMetrics{};
                    const auto *link = target_link_storage_at(*target_context, memory);
                    return link != nullptr ? link->dynamic_storage_metrics()
                                           : DynamicStorageMetrics{};
                },
                .discard_child_history = [](const void *context, void *memory, DateTime, bool) noexcept {
                    const auto &ctx = *static_cast<const TSInputTargetLinkContext *>(context);
                    if (auto *link = target_link_storage_at(ctx, memory)) { link->discard_retained_route(); }
                },
                .cancel_child_modified = &target_link_cancel_child_modified,
            };
            return ops;
        }
    }  // namespace

    const TSInputTargetLinkContext *target_link_context_for_ops(const TSDataOps *ops) noexcept
    {
        return ops != nullptr && ops->is_target_link
                   ? static_cast<const TSInputTargetLinkContext *>(ops->context)
                   : nullptr;
    }

    const TSInputTargetLinkContextBuilder &target_link_context_builder_for(TSTypeKind kind)
    {
        static constexpr std::size_t kind_count = ts_kind_index(TSTypeKind::SIGNAL) + 1U;
        static const std::array<TSInputTargetLinkContextBuilder, kind_count> table{
            &make_base_target_link_context,
            &make_set_target_link_context,
            &make_dict_target_link_context,
            &make_indexed_target_link_context,
            &make_window_target_link_context,
            &make_indexed_target_link_context,
            &make_base_target_link_context,
            &make_base_target_link_context,
        };

        const auto index = ts_kind_index(kind);
        if (index >= table.size()) { return table.front(); }
        return table[index];
    }
}  // namespace hgraph::detail

namespace hgraph::ts_input_seams
{
    bool target_link_sampled(const void *context, const void *memory, DateTime time)
    {
        const auto *link = detail::target_link_for(context, memory);
        if (link == nullptr || link->tracking.last_modified_time != time) { return false; }
        const auto producer = link->producer_view();
        if (!producer.valid()) { return false; }
        if (link->sampled_structural_transition())
        {
            return producer.has_current_value() || producer.last_modified_time() != MIN_DT;
        }
        if (link->last_sample_time == time)
        {
            return producer.has_current_value();
        }
        // A producer whose own tracking stamp already reached ``time`` ticked
        // in this cycle rather than being sampled from an earlier one; check
        // its validity only when its stamp is older (and not MIN_DT).
        const DateTime producer_stamp = producer.tracking().last_modified_time;
        if (producer_stamp >= time || producer_stamp == MIN_DT) { return false; }
        return producer.has_current_value();
    }

    bool target_link_transition(const void *context, const void *memory, DateTime time)
    {
        const auto *link = detail::target_link_for(context, memory);
        return link != nullptr && link->structural_transition_active() &&
               link->structural_transition_time() == time;
    }

    Range<ValueView> target_link_removed_keys(const void *context, const void *memory)
    {
        return detail::target_link_dict_removed_keys_range(context, memory);
    }

    TSDataView target_link_set_target_view(const void *context, const void *memory)
    {
        const auto *binding = static_cast<const detail::TSInputTargetLinkContext *>(context);
        return binding->schema->kind == TSTypeKind::TSD ? detail::target_link_key_set_producer(context, memory)
                                                       : detail::target_link_target_view(context, memory);
    }

    Range<ValueView> target_link_added_set_keys(const void *context, const void *memory)
    {
        return detail::target_link_set_added_range(context, memory);
    }

    Range<ValueView> target_link_removed_set_keys(const void *context, const void *memory)
    {
        return detail::target_link_set_removed_range(context, memory);
    }

    TSDataView target_link_target_view(const void *context, const void *memory)
    {
        return detail::target_link_target_view(context, memory);
    }

    TSDataView target_link_previous_target_view(const void *context, const void *memory)
    {
        const auto *link = detail::target_link_for(context, memory);
        return link != nullptr ? link->previous_target_view() : TSDataView{};
    }

    TSDataView target_link_producer_view(const void *context, const void *memory)
    {
        const auto *link = detail::target_link_for(context, memory);
        return link != nullptr && link->producer_output().bound()
                   ? link->producer_output().data_view()
                   : TSDataView{};
    }

    VacantEdit target_link_vacant_edit(const void *context, const void *memory,
                                       const TSDataView &producer, DateTime time)
    {
        const auto *link = detail::target_link_for(context, memory);
        return link != nullptr ? detail::vacant_edit(*link, producer, time) : VacantEdit::None;
    }

    ValueView target_link_collection_delta(const void *context, const void *memory, DateTime time)
    {
        return detail::target_link_collection_delta_view(context, memory, time);
    }

    TSOutputView target_link_delta_target(const void *context, const TSOutputView &output)
    {
        return detail::target_link_delta_target(context, output);
    }

    void sync_cancelled_link(Notifiable &observer, const TSDataTracking &producer, DateTime modified_time)
    {
        auto *state = dynamic_cast<detail::TSInputTargetLinkState *>(&observer);
        if (!state || !state->owner || state->tracks_structure) { return; }
        auto &link = *state->owner;
        if (link.tracking.last_modified_time != modified_time || !link.producer_output().bound()) { return; }
        const auto target = link.producer_view();
        if (&target.tracking() != &producer) { return; }
        if (target.ops().kind == TSTypeKind::TSD)
        {
            detail::sync_target_link_after_write<TSDDataOps>(link, target, modified_time);
        }
        else { detail::follow_target_after_write(link, target, modified_time); }
    }

    void sync_target_link_after_write(const TSOutputView &output, const TSOutputView &target)
    {
        sync_target_link_after_write(output.data_view(), target.data_view(), output.evaluation_time());
    }

    void sync_target_link_after_write(const TSDataView &link_view, const TSDataView &target, DateTime modified_time)
    {
        detail::sync_link_view_after_write(link_view, target, modified_time);
    }
}  // namespace hgraph::ts_input_seams
