#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include <hgraph/types/time_series/ts_data/ts_labels.h>

#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/debug_descriptor.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_data/map_key_set_projection.h>
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/time_series/ts_data/impl/checkpoint.h>
#include <hgraph/types/time_series/ts_data/storage.h>
#include <hgraph/types/time_series/ts_data/window_view.h>
#include "../time_series/ts_data/collection_materialization.h"
#include "../time_series/ts_data/deferred_publish.h"
#include "../time_series/ts_data/ownership.h"
#include <hgraph/types/utils/key_slot_store.h>
#include <hgraph/types/utils/value_slot_store.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/util/scope.h>

#include <hgraph/types/python_ops.h>

#include "detail/current_delta_projection.h"
#include "detail/ts_data_seams.h"

namespace hgraph::ts_data_seams
{
    struct SlotSeamAccess;
}

#include <sul/dynamic_bitset.hpp>

#include <algorithm>
#include <bit>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <fmt/format.h>
#include <iterator>
#include <memory>
#include <mutex>

#include <hgraph/types/utils/counted_mutex.h>
#include <new>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace hgraph::ts_data_plan_factory_detail
{
    namespace
    {
        using MaterializedValue =
            MemoryUtils::ErasedOwner<MemoryUtils::InlineStoragePolicy<>, TypeRecord>;

        [[nodiscard]] MaterializedValue materialize_value(
            ValueTypeRef target, const ValueView &source)
        {
            if (!target || !source.has_value())
            {
                throw std::invalid_argument(
                    "value materialization requires a bound target and live source");
            }

            const auto source_binding = source.binding();
            const auto &source_ops = source_binding.ops_ref();
            const auto natural_owner = source_ops.owning_type(source_binding);
            return MaterializedValue::owning_constructed(
                *target.record(), [&](void *destination) {
                    if (target == natural_owner)
                    {
                        source_ops.copy_construct_view(
                            target, destination, source.data());
                        return;
                    }

                    target.default_construct_at(destination);
                    auto destroy = make_scope_exit(
                        [&]() noexcept { target.destroy_at(destination); });
                    target.ops_ref().copy_assign_from(
                        target, destination, source_binding, source.data());
                    destroy.release();
                });
        }

        /** The owner's publication for an insert that ends in an exception:
            the mutation view gets no result to publish from. The exception in
            flight is the one the caller sees. */
        void publish_interrupted_insert(TSDataTracking &owner, DateTime modified_time) noexcept
        {
            FirstExceptionRecorder failure;
            failure.capture([&] {
                if (owner.record_modified(modified_time)) { owner.parent.notify_child_modified(modified_time); }
            });
        }

        [[nodiscard]] std::size_t combine_hash(std::size_t seed, std::size_t value) noexcept
        {
            seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            return seed;
        }

        template <typename Block, typename Allocator>
        [[nodiscard]] DynamicStorageMetrics dynamic_bitset_metrics(
            const sul::dynamic_bitset<Block, Allocator> &bits) noexcept
        {
            return {
                .live_bytes = bits.num_blocks() * sizeof(Block),
                .reserved_bytes = (bits.capacity() / bits.bits_per_block) * sizeof(Block),
            };
        }

        template <typename Storage, typename Member>
        [[nodiscard]] std::size_t debug_offset(const Storage &storage, const Member &member) noexcept
        {
            return static_cast<std::size_t>(reinterpret_cast<const std::byte *>(&member) -
                                            reinterpret_cast<const std::byte *>(&storage));
        }

        template <typename Storage>
        [[nodiscard]] std::size_t debug_address_offset(const Storage &storage, const void *address) noexcept
        {
            return static_cast<std::size_t>(static_cast<const std::byte *>(address) -
                                            reinterpret_cast<const std::byte *>(&storage));
        }

        template <typename Storage>
        [[nodiscard]] DebugDynamicLayout tss_value_debug_layout(const Storage &sample,
                                                                 const ValueTypeRef &key_binding)
        {
            const auto &keys = sample.keys();
            const StableSlotDebugView slots = keys.debug_slot_view();
            DebugDynamicFlags flags = DebugDynamicFlags::DataIsIndirect |
                                      DebugDynamicFlags::DataIsPointerTable |
                                      DebugDynamicFlags::HasSlotState |
                                      DebugDynamicFlags::SlotIndexIsIndirect |
                                      DebugDynamicFlags::SlotSizeIsIndirect;
            if (slots.pointers_tagged) { flags = flags | DebugDynamicFlags::DataPointersAreTagged; }
            if (slots.state_tagged) { flags = flags | DebugDynamicFlags::SlotStateIsTaggedPointer; }
            return DebugDynamicLayout{
                .magic = DEBUG_DYNAMIC_LAYOUT_MAGIC,
                .abi_version = DEBUG_DYNAMIC_LAYOUT_ABI_VERSION,
                .kind = DebugDynamicKind::StableSlots,
                .flags = flags,
                .size_offset = slots.slot_count_offset,
                .data_offset = debug_address_offset(sample, slots.implementation_pointer),
                .stride = key_binding.checked_plan().layout.size,
                .state_offset = slots.state_offset,
                .auxiliary_offset = slots.pointer_table_offset,
            };
        }

        [[nodiscard]] std::vector<std::size_t> complement_free_slots(
            std::size_t capacity, const KeySlotStore &source_keys, const std::vector<std::uint8_t> &claimed)
        {
            std::vector<std::size_t> free_slots;
            std::size_t claimed_count = 0;
            for (const auto c : claimed) { claimed_count += c; }
            free_slots.reserve(capacity - claimed_count);
            std::vector<std::uint8_t> listed(capacity, 0);
            for (const auto slot : source_keys.free_slots())
            {
                if (slot < capacity && !claimed[slot] && !listed[slot])
                {
                    free_slots.push_back(slot);
                    listed[slot] = 1;
                }
            }
            for (std::size_t slot = 0; slot < capacity; ++slot)
            {
                if (!claimed[slot] && !listed[slot])
                {
                    free_slots.push_back(slot);
                    listed[slot] = 1;
                }
            }
            return free_slots;
        }

        class TSSSlotStorage
        {
          public:
            explicit TSSSlotStorage(const ValueTypeRef &key_binding)
                : key_binding_(key_binding),
                  keys_(key_binding)
            {}

            // Slot-backed TSData is published by address through TSDataView
            // and TSParentLink. Once a slot or root storage address is visible,
            // growth and mutation must preserve it; generic relocation is not
            // a valid operation for this storage shape.
            TSSSlotStorage(const TSSSlotStorage &)            = delete;
            TSSSlotStorage &operator=(const TSSSlotStorage &) = delete;
            TSSSlotStorage(TSSSlotStorage &&)                 = delete;
            TSSSlotStorage &operator=(TSSSlotStorage &&)      = delete;
            ~TSSSlotStorage() = default;

            [[nodiscard]] ValueTypeRef key_binding() const { return key_binding_; }
            [[nodiscard]] bool replacement_pending() const noexcept { return replacement_pending_; }
            void set_replacement_pending(bool pending) noexcept { replacement_pending_ = pending; }
            [[nodiscard]] bool has_pending_replacement() const noexcept
            {
                return replacement_pending_ && tracking_.last_modified_time == MIN_DT;
            }
            [[nodiscard]] bool has_removed_slots() const noexcept { return removed_.any(); }
            [[nodiscard]] bool has_membership_delta() const noexcept { return added_.any() || removed_.any(); }
            [[nodiscard]] DateTime delta_time() const noexcept { return delta_time_; }
            [[nodiscard]] const TSDataTracking &tracking() const noexcept { return tracking_; }
            [[nodiscard]] TSDataTracking &mutable_tracking() noexcept { return tracking_; }
            [[nodiscard]] const KeySlotStore &keys() const noexcept { return keys_; }
            [[nodiscard]] KeySlotStore &keys() noexcept { return keys_; }
            [[nodiscard]] std::size_t size() const noexcept { return keys_.size(); }
            [[nodiscard]] std::size_t slot_capacity() const noexcept { return keys_.slot_capacity(); }
            [[nodiscard]] DynamicStorageMetrics key_set_dynamic_storage_metrics() const noexcept
            {
                DynamicStorageMetrics result = keys_.dynamic_storage_metrics();
                result += dynamic_bitset_metrics(added_);
                result += dynamic_bitset_metrics(removed_);
                const auto &ops = key_binding_.ops_ref();
                for (std::size_t slot = 0; slot < keys_.slot_capacity(); ++slot)
                {
                    if (keys_.slot_constructed(slot))
                    {
                        result += ops.dynamic_storage_metrics(keys_.key_memory(slot));
                    }
                }
                return result;
            }
            [[nodiscard]] bool slot_occupied(std::size_t slot) const noexcept { return keys_.slot_constructed(slot); }
            [[nodiscard]] bool slot_live(std::size_t slot) const noexcept { return keys_.slot_live(slot); }
            [[nodiscard]] bool slot_added(std::size_t slot) const noexcept
            {
                return slot < added_.size() && added_.test(slot);
            }
            [[nodiscard]] bool slot_removed(std::size_t slot) const noexcept
            {
                return slot_retired(slot) && !slot_live(slot);
            }
            /** Whether readers last saw the member before this window, and it
                left in it. A retired member written again after a silent
                replacement is live and added, and keeps this mark: removing it
                once more in that window owes the removal again. */
            [[nodiscard]] bool slot_retired(std::size_t slot) const noexcept
            {
                return slot < removed_.size() && removed_.test(slot);
            }
            /** Restore pending-replacement removal mask without opening a delta window. */
            void restore_slot_removed(std::size_t slot, bool removed)
            {
                ensure_delta_capacity();
                removed_.set(slot, removed);
            }
            [[nodiscard]] std::size_t next_added_slot(std::size_t previous) const noexcept
            {
                return next_delta_slot(added_, previous);
            }
            [[nodiscard]] std::size_t next_removed_slot(std::size_t previous) const noexcept
            {
                auto slot = next_delta_slot(removed_, previous);
                while (slot != TS_DATA_NO_CHILD_ID && slot_live(slot)) { slot = next_delta_slot(removed_, slot); }
                return slot;
            }
            [[nodiscard]] const void *key_at_slot(std::size_t slot) const { return keys_[slot]; }
            [[nodiscard]] std::size_t find_slot(const ValueView &key) const
            {
                if (key.binding() == key_binding_ ||
                    !key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    const auto slot = keys_.find_slot(key);
                    return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
                }
                ConvertedKeyView converted;
                if (!try_convert_key_for_lookup(converted, key_binding_, key)) { return TS_DATA_NO_CHILD_ID; }
                const auto slot = keys_.find_slot(converted.view);
                return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
            }
            /** Live or removed-and-awaiting-erase. */
            [[nodiscard]] std::size_t find_stored_slot(const ValueView &key) const
            {
                if (key.binding() == key_binding_ ||
                    !key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    const auto slot = keys_.find_stored_slot(key);
                    return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
                }
                ConvertedKeyView converted;
                if (!try_convert_key_for_lookup(converted, key_binding_, key)) { return TS_DATA_NO_CHILD_ID; }
                const auto slot = keys_.find_stored_slot(converted.view);
                return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
            }
            [[nodiscard]] bool contains(const ValueView &key) const
            {
                return find_slot(key) != TS_DATA_NO_CHILD_ID;
            }

            void reserve(std::size_t capacity)
            {
                keys_.reserve_to(capacity);
                ensure_delta_capacity();
            }

            [[nodiscard]] bool touch(DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);
                return tracking_.last_modified_time != delta_time_;
            }

            // An older write joins the open window even if a cancellation
            // just rewound tracking. Record that window before the caller's
            // ordinary (monotonic) write can stamp the historical time.
            void record_joined_write(DateTime requested_time)
            {
                if (requested_time < delta_time_ && tracking_.record_modified(delta_time_))
                {
                    tracking_.parent.notify_child_modified(delta_time_);
                }
            }

            // Check at the end of a write. A whole-set replacement can pass
            // through the original membership before changing another key.
            bool cancel_if_unchanged()
            {
                if (tracking_.last_modified_time != delta_time_ ||
                    prior_last_modified_time_ == MIN_DT || prior_last_modified_time_ >= delta_time_ ||
                    tracking_.last_empty_delta_time == delta_time_ || has_membership_delta())
                {
                    return false;
                }
                tracking_.last_modified_time = prior_last_modified_time_;
                tracking_.parent.notify_child_cancelled(delta_time_);
                return true;
            }

            // Bulk writers defer cancellation until both halves of the
            // replacement have been applied. Return true only if the caller
            // still owes a clock update at its requested time.
            [[nodiscard]] bool finish_bulk_write(DateTime requested_time, bool first_write)
            {
                if (!first_write)
                {
                    cancel_if_unchanged();
                    return false;
                }
                record_joined_write(requested_time);
                return requested_time == delta_time_;
            }

            [[nodiscard]] SlotTSDataMutationResult insert_key(const ValueView &key, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                std::optional<Value> adapted_key;
                ValueView            effective_key{key.binding(), key.data()};
                if (key.binding() != key_binding_ && key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    adapted_key.emplace(materialize_key_as(key_binding_, key, "TSSSlotStorage::insert_key"));
                    effective_key = adapted_key->view();
                }

                const auto result = keys_.insert(effective_key, [&](const auto &interrupted) {
                    record_interrupted_insert(interrupted, modified_time);
                });
                ensure_delta_capacity();
                if (!result.inserted) { return {.slot = result.slot, .changed = false}; }

                record_inserted(result.slot);
                return mutation_result(result.slot, result.constructed);
            }

            [[nodiscard]] SlotTSDataMutationResult insert_key_move(const ValueView &key, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                // The enclosing TSData move owns the source. Compact container
                // iteration still exposes read-only element views, so the
                // ownership fact is applied explicitly at this boundary.
                KeySlotStore::InsertResult result{};
                const auto on_interrupted = [&](const auto &interrupted) {
                    record_interrupted_insert(interrupted, modified_time);
                };
                if (key.binding() == key_binding_)
                {
                    result = keys_.insert_move(const_cast<void *>(key.data()), on_interrupted);
                }
                else if (key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    Value adapted = materialize_key_as(key_binding_, key, "TSSSlotStorage::insert_key_move");
                    result = keys_.insert(adapted.view(), on_interrupted);
                }
                else
                {
                    result = keys_.insert(key, on_interrupted);
                }
                ensure_delta_capacity();
                if (!result.inserted) { return {.slot = result.slot, .changed = false}; }

                record_inserted(result.slot);
                return mutation_result(result.slot, result.constructed);
            }

            [[nodiscard]] SlotTSDataMutationResult remove_key(const ValueView &key, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                const auto slot = find_slot(key);
                if (slot == TS_DATA_NO_CHILD_ID) { return {.slot = TS_DATA_NO_CHILD_ID, .changed = false}; }
                if (!keys_.remove_slot(slot)) { return {.slot = slot, .changed = false}; }

                ensure_delta_capacity();
                if (slot_added(slot)) { added_.reset(slot); }
                else { removed_.set(slot); }
                return mutation_result(slot);
            }

            [[nodiscard]] SlotTSDataMutationResult remove_slot(std::size_t slot, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                if (slot == KeySlotStore::npos || !keys_.slot_live(slot))
                {
                    return {.slot = slot, .changed = false};
                }
                if (!keys_.remove_slot(slot)) { return {.slot = slot, .changed = false}; }

                ensure_delta_capacity();
                if (slot_added(slot)) { added_.reset(slot); }
                else { removed_.set(slot); }
                return mutation_result(slot);
            }

            void discard_contents(DateTime now, bool publish_replacement = false)
            {
                prepare_delta(now);
                for (std::size_t slot = 0; slot < slot_capacity(); ++slot)
                    if (slot_live(slot)) { static_cast<void>(remove_slot(slot, now)); }
                if (publish_replacement && removed_.any()) { set_replacement_pending(true); }
                tracking_.observers.notify_keys(now);
            }

            void reset_delta() noexcept
            {
                added_.reset();
                removed_.reset();
                set_replacement_pending(false);
                carried_replacement_ = false;
                delta_time_ = MIN_DT;
                prior_last_modified_time_ = MIN_DT;
            }

            void reset_for_retired_clone(const TSSSlotStorage &source, DateTime cycle_time)
            {
                if (cycle_time == MIN_DT || source.delta_time_ != cycle_time ||
                    source.tracking_.last_modified_time == MIN_DT)
                {
                    return;
                }
                for (std::size_t slot = 0; slot < slot_capacity(); ++slot)
                    if (slot_live(slot)) { static_cast<void>(keys_.remove_slot(slot)); }
                keys_.erase_pending();
                reset_delta();

                const auto capacity = source.slot_capacity();
                std::vector<std::size_t> pre_slots;
                std::vector<std::uint8_t> in_pre(capacity, 0);
                for (std::size_t slot = 0; slot < capacity; ++slot)
                {
                    if (source.slot_occupied(slot) &&
                        ((source.slot_live(slot) && !source.slot_added(slot)) || source.slot_retired(slot)))
                    {
                        pre_slots.push_back(slot);
                        in_pre[slot] = 1;
                    }
                }
                const auto pre_free = complement_free_slots(capacity, source.keys(), in_pre);
                reserve(capacity);
                keys_.prepare_checkpoint_restore(pre_slots, pre_free);
                for (const auto slot : pre_slots)
                {
                    keys_.restore_key_at_slot(slot, ValueView{source.key_binding(), source.key_at_slot(slot)});
                }
                keys_.restore_free_slots(pre_free);
                tracking_.last_modified_time = pre_slots.empty() ? MIN_DT : cycle_time;
            }

            void add_slot_observer(SlotObserver *observer)
            {
                keys_.add_slot_observer(observer);
            }

            void remove_slot_observer(SlotObserver *observer)
            {
                keys_.remove_slot_observer(observer);
            }

          protected:
            void record_inserted(std::size_t slot)
            {
                // The first publication after a silent replacement follows a
                // cycle in which readers saw no value, and an enclosing
                // dictionary withdrew the key. It adds every member, the ones
                // the old value held among them (hgraph#2509).
                if (slot_retired(slot) && !carried_replacement_) { removed_.reset(slot); }
                else { added_.set(slot); }
            }

            /** A slot observer threw out of a committed insert. A retry finds
                the member live and records nothing, so the addition is
                recorded and published here (hgraph#2175). */
            void record_interrupted_insert(const KeySlotStore::InsertResult &result, DateTime modified_time)
            {
                ensure_delta_capacity();
                record_inserted(result.slot);
                publish_interrupted_insert(tracking_, modified_time);
            }

            [[nodiscard]] static std::size_t next_delta_slot(const sul::dynamic_bitset<> &slots,
                                                             std::size_t previous) noexcept
            {
                const std::size_t slot = previous == TS_DATA_NO_CHILD_ID
                                             ? slots.find_first()
                                             : slots.find_next(previous);
                return slot == sul::dynamic_bitset<>::npos ? TS_DATA_NO_CHILD_ID : slot;
            }

            void validate_mutation_time(DateTime modified_time) const
            {
                if (modified_time == MIN_DT)
                {
                    throw std::invalid_argument("slot TSData mutation requires a concrete evaluation time");
                }
            }

            void prepare_delta(DateTime modified_time)
            {
                // Delta windows are monotonic: only a NEWER time rolls the
                // window. A record carrying an older time (a freshly bound
                // link replaying its source's history) joins the current
                // window — rebasing on it would erase sibling marks already
                // recorded this cycle.
                if (modified_time <= delta_time_)
                {
                    ensure_delta_capacity();
                    return;
                }

                if (has_pending_replacement())
                {
                    // Withdrawn by a replacement without publishing a delta:
                    // carry the retired slots and removal mask into the first
                    // publication cycle so delta-carried copies drop retired
                    // members. The members that return are additions.
                    added_.reset();
                    carried_replacement_ = true;
                    delta_time_ = modified_time;
                    prior_last_modified_time_ = tracking_.last_modified_time;
                    ensure_delta_capacity();
                    return;
                }

                keys_.erase_pending();
                reset_delta();
                delta_time_ = modified_time;
                prior_last_modified_time_ = tracking_.last_modified_time;
                ensure_delta_capacity();
            }

            void ensure_delta_capacity()
            {
                const auto capacity = keys_.slot_capacity();
                if (added_.size() == capacity) { return; }
                added_.resize(capacity);
                removed_.resize(capacity);
            }

            [[nodiscard]] SlotTSDataMutationResult mutation_result(std::size_t slot,
                                                                    bool constructed = false) const noexcept
            {
                return {.slot = slot, .changed = true, .constructed = constructed};
            }

            ValueTypeRef key_binding_{nullptr};
            TSDataTracking         tracking_{};
            KeySlotStore           keys_;
            sul::dynamic_bitset<>  added_{};
            sul::dynamic_bitset<>  removed_{};
            DateTime          delta_time_{MIN_DT};
            DateTime          prior_last_modified_time_{MIN_DT};
            bool              replacement_pending_{false};
            bool              carried_replacement_{false};
        };

        class TSDSlotStorage
        {
          public:
            TSDSlotStorage(const ValueTypeRef &key_binding, TSRoleTypeRef element_type)
                : key_binding_(key_binding),
                  element_type_(element_type),
                  keys_(key_binding),
                  values_(keys_, element_type.checked_plan())
            {}

            // A TSD publishes both key slots and child TSData slots. Children
            // must be mutated in place so existing input/proxy bindings and
            // parent links remain valid across structural updates.
            TSDSlotStorage(const TSDSlotStorage &)            = delete;
            TSDSlotStorage &operator=(const TSDSlotStorage &) = delete;
            TSDSlotStorage(TSDSlotStorage &&)                 = delete;
            TSDSlotStorage &operator=(TSDSlotStorage &&)      = delete;
            ~TSDSlotStorage() noexcept
            {
                detail::DeferredTSDNotificationScope::cancel_tsd_storage(this);
                detail::DeferredTSDNotificationScope::cancel_tracking(&tracking_);
                detail::DeferredTSDNotificationScope::cancel_tracking(&key_set_tracking_);
            }

            [[nodiscard]] ValueTypeRef key_binding() const { return key_binding_; }
            [[nodiscard]] TSRoleTypeRef element_type() const noexcept { return element_type_; }
            [[nodiscard]] bool replacement_pending() const noexcept { return replacement_pending_; }
            void set_replacement_pending(bool pending) noexcept { replacement_pending_ = pending; }
            [[nodiscard]] bool has_pending_replacement() const noexcept
            {
                return replacement_pending_ && tracking_.last_modified_time == MIN_DT;
            }
            [[nodiscard]] DateTime delta_time() const noexcept { return delta_time_; }
            [[nodiscard]] const TSDataTracking &tracking() const noexcept { return tracking_; }
            [[nodiscard]] TSDataTracking &mutable_tracking() noexcept { return tracking_; }
            /**
             * Dedicated tracking for the KEY-SET projection — its OWN modified
             * time and OWN observer set: membership changes (insert/remove)
             * record + notify here, so key-set subscribers are woken only by
             * actual set changes, never by the dictionary's value ticks.
             */
            [[nodiscard]] const TSDataTracking &key_set_tracking() const noexcept { return key_set_tracking_; }
            [[nodiscard]] TSDataTracking &mutable_key_set_tracking() noexcept { return key_set_tracking_; }
            [[nodiscard]] const KeySlotStore &keys() const noexcept { return keys_; }
            [[nodiscard]] KeySlotStore &keys() noexcept { return keys_; }
            [[nodiscard]] std::size_t size() const noexcept { return keys_.size(); }
            [[nodiscard]] std::size_t slot_capacity() const noexcept { return keys_.slot_capacity(); }
            [[nodiscard]] DynamicStorageMetrics key_set_dynamic_storage_metrics() const noexcept
            {
                DynamicStorageMetrics result = keys_.dynamic_storage_metrics();
                result += dynamic_bitset_metrics(added_);
                result += dynamic_bitset_metrics(removed_);
                result += dynamic_bitset_metrics(membership_added_);
                result += dynamic_bitset_metrics(membership_removed_);
                const auto &ops = key_binding_.ops_ref();
                for (std::size_t slot = 0; slot < keys_.slot_capacity(); ++slot)
                {
                    if (keys_.slot_constructed(slot))
                    {
                        result += ops.dynamic_storage_metrics(keys_.key_memory(slot));
                    }
                }
                return result;
            }
            [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept
            {
                DynamicStorageMetrics result = key_set_dynamic_storage_metrics();
                result += values_.dynamic_storage_metrics();
                result += dynamic_bitset_metrics(modified_);
                result += dynamic_bitset_metrics(value_published_);

                const TSDataOps *child_ops = element_type_.ops();
                if (child_ops == nullptr) { return result; }
                for (std::size_t slot = 0; slot < keys_.slot_capacity(); ++slot)
                {
                    if (!keys_.slot_constructed(slot)) { continue; }
                    result += child_ops->dynamic_storage_metrics_impl(
                        child_ops->context, values_.value_memory(slot));
                }
                return result;
            }
            [[nodiscard]] bool slot_occupied(std::size_t slot) const noexcept { return keys_.slot_constructed(slot); }
            [[nodiscard]] bool slot_live(std::size_t slot) const noexcept { return keys_.slot_live(slot); }
            [[nodiscard]] bool slot_added(std::size_t slot) const noexcept
            {
                return slot < added_.size() && added_.test(slot);
            }
            [[nodiscard]] bool slot_removed(std::size_t slot) const noexcept
            {
                return slot < removed_.size() && removed_.test(slot);
            }
            [[nodiscard]] std::size_t next_added_slot(std::size_t previous) const noexcept
            {
                return next_delta_slot(added_, previous);
            }
            [[nodiscard]] std::size_t next_removed_slot(std::size_t previous) const noexcept
            {
                return next_delta_slot(removed_, previous);
            }
            [[nodiscard]] bool membership_slot_added(std::size_t slot) const noexcept
            { return slot < membership_added_.size() && membership_added_.test(slot); }
            [[nodiscard]] bool membership_slot_removed(std::size_t slot) const noexcept
            { return slot < membership_removed_.size() && membership_removed_.test(slot); }
            [[nodiscard]] std::size_t next_membership_added_slot(std::size_t previous) const noexcept
            { return next_delta_slot(membership_added_, previous); }
            [[nodiscard]] std::size_t next_membership_removed_slot(std::size_t previous) const noexcept
            { return next_delta_slot(membership_removed_, previous); }
            [[nodiscard]] bool slot_modified(std::size_t slot) const noexcept
            {
                return slot < modified_.size() && modified_.test(slot);
            }
            [[nodiscard]] bool structural_delta_current(DateTime evaluation_time) const noexcept
            {
                return evaluation_time != MIN_DT && delta_time_ == evaluation_time;
            }
            [[nodiscard]] std::size_t next_modified_slot(std::size_t previous, std::size_t limit) const noexcept
            {
                // Bound the bitmap search when merging source and proxy changes.
                // Repeatedly searching beyond the next proxy change is quadratic
                // for dense proxy updates with a distant source modification.
                const auto first = previous == TS_DATA_NO_CHILD_ID ? 0 : previous + 1;
                const auto end = std::min(limit, modified_.size());
                if (first >= end) { return TS_DATA_NO_CHILD_ID; }
                constexpr auto width = sul::dynamic_bitset<>::bits_per_block;
                auto block = first / width;
                auto bits = modified_.data()[block] & (~sul::dynamic_bitset<>::block_type{0} << (first % width));
                for (;;)
                {
                    if (bits != 0)
                    {
                        const auto slot = block * width + std::countr_zero(bits);
                        return slot < end ? slot : TS_DATA_NO_CHILD_ID;
                    }
                    if (++block > (end - 1) / width) { return TS_DATA_NO_CHILD_ID; }
                    bits = modified_.data()[block];
                }
            }
            [[nodiscard]] bool slot_value_published(std::size_t slot) const noexcept
            {
                return slot < value_published_.size() && value_published_.test(slot);
            }
            /** Restore publication bookkeeping without opening a delta window. */
            void restore_slot_published(std::size_t slot, bool published)
            {
                ensure_delta_capacity();
                value_published_.set(slot, published);
            }
            /** Restore pending-replacement removal mask without opening a delta window. */
            void restore_slot_removed(std::size_t slot, bool removed)
            {
                ensure_delta_capacity();
                removed_.set(slot, removed);
            }
            [[nodiscard]] const void *key_at_slot(std::size_t slot) const { return keys_[slot]; }
            [[nodiscard]] std::size_t find_slot(const ValueView &key) const
            {
                if (key.binding() == key_binding_ ||
                    !key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    const auto slot = keys_.find_slot(key);
                    return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
                }
                ConvertedKeyView converted;
                if (!try_convert_key_for_lookup(converted, key_binding_, key)) { return TS_DATA_NO_CHILD_ID; }
                const auto slot = keys_.find_slot(converted.view);
                return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
            }
            /** Live or removed-and-awaiting-erase. */
            [[nodiscard]] std::size_t find_stored_slot(const ValueView &key) const
            {
                if (key.binding() == key_binding_ ||
                    !key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    const auto slot = keys_.find_stored_slot(key);
                    return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
                }
                ConvertedKeyView converted;
                if (!try_convert_key_for_lookup(converted, key_binding_, key)) { return TS_DATA_NO_CHILD_ID; }
                const auto slot = keys_.find_stored_slot(converted.view);
                return slot == KeySlotStore::npos ? TS_DATA_NO_CHILD_ID : slot;
            }
            [[nodiscard]] bool contains(const ValueView &key) const
            {
                return find_slot(key) != TS_DATA_NO_CHILD_ID;
            }
            [[nodiscard]] const void *child_at_slot(std::size_t slot) const
            {
                return values_.value_memory(slot);
            }
            [[nodiscard]] const ValueSlotStore &debug_values() const noexcept
            {
                return values_.debug_values();
            }
            [[nodiscard]] void *child_memory_for_write(std::size_t slot)
            {
                return values_.value_memory(slot);
            }
            [[nodiscard]] bool child_has_current_value(std::size_t slot) const
            {
                const auto &ops = element_type_.ops_ref();
                return ops.has_current_value_impl(ops.context, values_.value_memory(slot));
            }

            void reserve(std::size_t capacity)
            {
                keys_.reserve_to(capacity);
                ensure_delta_capacity();
            }

            // A whole replacement needs a delta window and a valid key set
            // even for an empty mapping. Its edits may still cancel.
            void prepare_whole_write(DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);
                if (key_set_tracking_.last_modified_time == MIN_DT)
                {
                    if (key_set_cancelled_at(delta_time_))
                    {
                        rewind_key_set_clock(delta_time_);
                    }
                    else
                    {
                        record_key_set_modified(delta_time_);
                    }
                }
            }

            // A touch publishes the open window, which a stale touch joins
            // (as TSSSlotStorage::touch). Every clock it stamps is the window's.
            [[nodiscard]] bool touch(DateTime modified_time)
            {
                prepare_whole_write(modified_time);
                // The explicit publication survives later inverse edits even
                // when the window is already stamped, as on a TSS.
                explicit_empty_tick_ = true;
                return tracking_.last_modified_time != delta_time_;
            }

            // An older write joins the open window even if a cancellation
            // just rewound tracking. Record that window before the caller's
            // ordinary (monotonic) write can stamp the historical time.
            void record_joined_write(DateTime requested_time)
            {
                if (requested_time < delta_time_ && tracking_.record_modified(delta_time_))
                {
                    tracking_.parent.notify_child_modified(delta_time_);
                }
            }

            [[nodiscard]] SlotTSDataMutationResult insert_key(const ValueView &key, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                std::optional<Value> adapted_key;
                ValueView            effective_key{key.binding(), key.data()};
                if (key.binding() != key_binding_ && key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    adapted_key.emplace(materialize_key_as(key_binding_, key, "TSDSlotStorage::insert_key"));
                    effective_key = adapted_key->view();
                }

                reset_retained_child_before_insert(effective_key, modified_time);

                const auto result = keys_.insert(effective_key, [&](const auto &interrupted) {
                    record_interrupted_insert(interrupted, modified_time);
                });
                ensure_delta_capacity();
                if (!result.inserted) { return {.slot = result.slot, .changed = false}; }
                publish_inserted_key(result, modified_time);
                return mutation_result(result.slot, result.constructed);
            }

            [[nodiscard]] SlotTSDataMutationResult insert_key_move(const ValueView &key, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                // See TSSSlotStorage::insert_key_move: the enclosing TSData
                // move, rather than the element view, owns the source.
                KeySlotStore::InsertResult result{};
                const auto on_interrupted = [&](const auto &interrupted) {
                    record_interrupted_insert(interrupted, modified_time);
                };
                if (key.binding() == key_binding_)
                {
                    reset_retained_child_before_insert(key, modified_time);
                    result = keys_.insert_move(const_cast<void *>(key.data()), on_interrupted);
                }
                else if (key_schema_accepted(key.schema(), key_binding_.schema()))
                {
                    Value adapted = materialize_key_as(key_binding_, key, "TSDSlotStorage::insert_key_move");
                    reset_retained_child_before_insert(adapted.view(), modified_time);
                    result = keys_.insert(adapted.view(), on_interrupted);
                }
                else
                {
                    reset_retained_child_before_insert(key, modified_time);
                    result = keys_.insert(key, on_interrupted);
                }
                ensure_delta_capacity();
                if (!result.inserted) { return {.slot = result.slot, .changed = false}; }
                publish_inserted_key(result, modified_time);
                return mutation_result(result.slot, result.constructed);
            }

            [[nodiscard]] SlotTSDataMutationResult remove_key(const ValueView &key, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                const auto slot = find_slot(key);
                if (slot == TS_DATA_NO_CHILD_ID) { return {.slot = TS_DATA_NO_CHILD_ID, .changed = false}; }
                return remove_live_slot(slot, modified_time);
            }

            [[nodiscard]] SlotTSDataMutationResult remove_slot(std::size_t slot, DateTime modified_time)
            {
                validate_mutation_time(modified_time);
                prepare_delta(modified_time);

                if (slot == KeySlotStore::npos || !keys_.slot_live(slot))
                {
                    return {.slot = slot, .changed = false};
                }
                return remove_live_slot(slot, modified_time);
            }

            // Child cancellation can rewind the dictionary during import.
            // Publish once for surviving value or membership edits, but leave
            // a fully cancelled window quiet.
            [[nodiscard]] bool import_needs_publication(DateTime modified_time) const noexcept
            {
                return tracking_.last_modified_time != modified_time &&
                       (delta_time_ != modified_time || !dict_cancelled_at(modified_time));
            }

            [[nodiscard]] bool cancel_child_modified(std::size_t slot, DateTime modified_time)
            {
                if (modified_time == MIN_DT || delta_time_ != modified_time || !slot_live(slot)) { return false; }
                modified_.reset(slot);
                if (slot_value_published(slot) && !child_has_current_value(slot))
                {
                    value_published_.reset(slot);
                    if (slot_added(slot)) { added_.reset(slot); }
                    else { removed_.set(slot); }
                }
                if (dict_cancelled_at(modified_time))
                {
                    tracking_.last_modified_time = prior_last_modified_time_;
                    // Direct child edits bubble only through the owning tree.
                    // A whole write may already have stamped a forwarding writer.
                    detail::DeferredTSDNotificationScope::sync_cancelled_writer(tracking_, modified_time);
                    return true;
                }
                return false;
            }

            void record_child_modified(std::size_t slot, DateTime modified_time)
            {
                if (modified_time == MIN_DT)
                {
                    throw std::invalid_argument("TSD child modification requires a concrete evaluation time");
                }
                if (!slot_live(slot)) { return; }
                prepare_delta(modified_time);

                // Publishing or invalidating a child's value changes the
                // dictionary delta, but not membership or its key-set clock.
                if (!child_has_current_value(slot))
                {
                    const auto &ops = element_type_.ops_ref();
                    // A list can retain an addressable extent after losing its last
                    // value, or drop that extent when cleared. Its key carries the
                    // structural edit through replay.
                    const auto *list = ops.kind == TSTypeKind::TSL
                        ? ops.tracking_impl(ops.context, values_.value_memory(slot)) : nullptr;
                    modified_.set(slot, list != nullptr && (list->last_modified_time == modified_time ||
                                                            list->cleared_at(modified_time)));
                    if (!slot_value_published(slot)) { return; }

                    value_published_.reset(slot);
                    if (slot_added(slot)) { added_.reset(slot); }
                    else { removed_.set(slot); }
                    return;
                }

                if (!slot_value_published(slot))
                {
                    value_published_.set(slot);
                    if (slot_removed(slot)) { removed_.reset(slot); }
                    else { added_.set(slot); }
                }
                modified_.set(slot);
            }

            [[nodiscard]] bool discard_contents(DateTime now, bool publish_replacement = false)
            {
                // Keep removal-cycle cursors alive. If the output is written
                // again in this cycle, its published delta must also withdraw
                // keys held by consumers at the start of the cycle.
                prepare_delta(now);
                for (const auto slot : keys_.pending_erase_slots())
                {
                    if (keys_.slot_pending_erase(slot)) { value_published_.set(slot); }
                }
                for (std::size_t slot = 0; slot < slot_capacity(); ++slot)
                    if (slot_live(slot)) { static_cast<void>(remove_slot(slot, now)); }
                if (publish_replacement && removed_.any()) { set_replacement_pending(true); }
                const bool deferred = detail::DeferredTSDNotificationScope::try_defer_tsd_key_set(
                    tracking_, this, &flush_key_set_notifications, now);
                key_set_tracking_.last_modified_time = MIN_DT;
                if (deferred)
                {
                    // Suppress the clear timestamp when this evaluation never
                    // transitioned from a previously published state.
                    const bool transitioned_from_valid = prior_last_modified_time_ != MIN_DT;
                    const bool keys_transitioned_from_valid = prior_key_set_last_modified_time_ != MIN_DT;
                    key_set_tracking_.last_empty_delta_time = keys_transitioned_from_valid ? now : MIN_DT;
                    return transitioned_from_valid;
                }
                key_set_tracking_.last_empty_delta_time = now;
                key_set_tracking_.observers.notify_keys(now);
                key_set_tracking_.observers.notify(now);
                return true;
            }

            void reset_delta() noexcept
            {
                added_.reset();
                removed_.reset();
                modified_.reset();
                membership_added_.reset();
                membership_removed_.reset();
                set_replacement_pending(false);
                delta_time_                      = MIN_DT;
                prior_last_modified_time_        = MIN_DT;
                prior_key_set_last_modified_time_ = MIN_DT;
                explicit_empty_tick_             = false;
            }

            void clear_for_retired_clone() noexcept
            {
                for (std::size_t slot = 0; slot < slot_capacity(); ++slot)
                {
                    if (!slot_live(slot)) { continue; }
                    detail::stop_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
                    static_cast<void>(keys_.remove_slot(slot));
                }
                for (const std::size_t slot : keys_.pending_erase_slots())
                {
                    if (!keys_.slot_pending_erase(slot)) { continue; }
                    detail::invalidate_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
                }
                keys_.erase_pending();
                value_published_.reset();
                reset_delta();
            }

            void add_slot_observer(SlotObserver *observer)
            {
                keys_.add_slot_observer(observer);
            }

            void remove_slot_observer(SlotObserver *observer)
            {
                keys_.remove_slot_observer(observer);
            }

          private:
            [[nodiscard]] static std::size_t next_delta_slot(const sul::dynamic_bitset<> &slots,
                                                             std::size_t previous) noexcept
            {
                const std::size_t slot = previous == TS_DATA_NO_CHILD_ID
                                             ? slots.find_first()
                                             : slots.find_next(previous);
                return slot == sul::dynamic_bitset<>::npos ? TS_DATA_NO_CHILD_ID : slot;
            }

            [[nodiscard]] bool key_set_cancelled_at(DateTime modified_time) const noexcept
            {
                return !membership_added_.any() && !membership_removed_.any() &&
                       (tracking_.last_empty_delta_time != modified_time ||
                        detail::DeferredTSDNotificationScope::is_deferring(tracking_, modified_time)) &&
                       prior_key_set_last_modified_time_ != MIN_DT;
            }

            void rewind_key_set_clock(DateTime modified_time) noexcept
            {
                key_set_tracking_.last_modified_time = prior_key_set_last_modified_time_;
                if (key_set_tracking_.last_empty_delta_time == modified_time)
                {
                    key_set_tracking_.last_empty_delta_time = MIN_DT;
                }
            }

            [[nodiscard]] bool dict_cancelled_at(DateTime modified_time) const noexcept
            {
                return !membership_added_.any() && !membership_removed_.any() &&
                       !added_.any() && !removed_.any() && !modified_.any() &&
                       !explicit_empty_tick_ &&
                       tracking_.last_empty_delta_time != modified_time &&
                       prior_last_modified_time_ != MIN_DT;
            }

            static void flush_key_set_notifications(void *raw_storage, DateTime evaluation_time)
            {
                auto &self = *static_cast<TSDSlotStorage *>(raw_storage);
                if (self.key_set_tracking_.cleared_at(evaluation_time))
                {
                    if (self.prior_key_set_last_modified_time_ != MIN_DT &&
                        !self.key_set_tracking_.observers.empty())
                    {
                        self.key_set_tracking_.observers.notify_keys(evaluation_time);
                        self.key_set_tracking_.observers.notify(evaluation_time);
                    }
                    return;
                }
                if (self.key_set_tracking_.last_modified_time != evaluation_time) { return; }
                if (!self.membership_added_.any() && !self.membership_removed_.any() &&
                    self.prior_key_set_last_modified_time_ != MIN_DT)
                {
                    self.rewind_key_set_clock(evaluation_time);
                    return;
                }
                if (self.key_set_tracking_.observers.empty()) { return; }
                for (std::size_t slot = self.membership_added_.find_first();
                     slot != sul::dynamic_bitset<>::npos;
                     slot = self.membership_added_.find_next(slot))
                {
                    if (self.slot_occupied(slot))
                    {
                        self.key_set_tracking_.observers.notify_key(
                            ValueView{self.key_binding_, self.keys_.key_memory(slot)}, evaluation_time);
                    }
                }
                for (std::size_t slot = self.membership_removed_.find_first();
                     slot != sul::dynamic_bitset<>::npos;
                     slot = self.membership_removed_.find_next(slot))
                {
                    if (self.slot_occupied(slot))
                    {
                        self.key_set_tracking_.observers.notify_key(
                            ValueView{self.key_binding_, self.keys_.key_memory(slot)}, evaluation_time);
                    }
                }
                self.key_set_tracking_.observers.notify(evaluation_time);
            }

            void record_key_set_modified(DateTime modified_time)
            {
                if (detail::DeferredTSDNotificationScope::try_defer_tsd_key_set(
                        tracking_, this, &flush_key_set_notifications, modified_time))
                {
                    if (modified_time > key_set_tracking_.last_modified_time)
                    {
                        key_set_tracking_.last_modified_time = modified_time;
                    }
                    return;
                }
                static_cast<void>(key_set_tracking_.record_modified(modified_time));
            }

            void notify_key_set_change(std::size_t slot, DateTime modified_time)
            {
                if (detail::DeferredTSDNotificationScope::try_defer_tsd_key_set(
                        tracking_, this, &flush_key_set_notifications, modified_time))
                {
                    if (modified_time > key_set_tracking_.last_modified_time)
                    {
                        key_set_tracking_.last_modified_time = modified_time;
                    }
                    return;
                }
                key_set_tracking_.observers.notify_key(
                    ValueView{key_binding_, keys_.key_memory(slot)}, modified_time);
                static_cast<void>(key_set_tracking_.record_modified(modified_time));
            }

            /** Record a key that an insert made live, and relay it. */
            void publish_inserted_key(const KeySlotStore::InsertResult &result, DateTime modified_time)
            {
                const bool resurrected_membership = membership_removed_.test(result.slot);
                if (resurrected_membership) { membership_removed_.reset(result.slot); }
                else { membership_added_.set(result.slot); }

                restore_resurrected_publication(result.slot, result.constructed);
                if (resurrected_membership && key_set_cancelled_at(modified_time))
                {
                    rewind_key_set_clock(modified_time);
                    return;
                }
                // The relay is not repeated: a key observer that throws must
                // leave the key set and the dictionary modified.
                annotate_on_exception([&] { notify_key_set_change(result.slot, modified_time); }, [&] {
                    FirstExceptionRecorder failure;
                    failure.capture([&] { static_cast<void>(key_set_tracking_.record_modified(modified_time)); });
                    publish_interrupted_insert(tracking_, modified_time);
                });
            }

            /** A slot observer threw out of a committed insert. A retry finds
                the key live and records nothing, so the addition is recorded
                and relayed here (hgraph#2175). */
            void record_interrupted_insert(const KeySlotStore::InsertResult &result, DateTime modified_time)
            {
                ensure_delta_capacity();
                FirstExceptionRecorder failure;
                failure.capture([&] { publish_inserted_key(result, modified_time); });
                publish_interrupted_insert(tracking_, modified_time);
            }

            [[nodiscard]] SlotTSDataMutationResult remove_live_slot(std::size_t slot, DateTime modified_time)
            {
                const bool added_this_cycle = slot < membership_added_.size() && membership_added_.test(slot);
                const bool fresh_this_cycle =
                    added_this_cycle && !slot_removed(slot) && (!slot_value_published(slot) || slot_added(slot));

                detail::stop_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
                if (!keys_.remove_slot(slot)) { return {.slot = slot, .changed = false}; }

                ensure_delta_capacity();
                if (added_this_cycle) { membership_added_.reset(slot); }
                else { membership_removed_.set(slot); }
                if (slot_value_published(slot))
                {
                    if (slot_added(slot)) { added_.reset(slot); }
                    else { removed_.set(slot); }
                    value_published_.reset(slot);
                }
                modified_.reset(slot);

                if (key_set_cancelled_at(modified_time))
                {
                    rewind_key_set_clock(modified_time);
                }
                else if (!added_this_cycle)
                {
                    notify_key_set_change(slot, modified_time);
                }
                else
                {
                    record_key_set_modified(modified_time);
                }

                if (fresh_this_cycle)
                {
                    detail::invalidate_owned_ts_data_tree(TSDataView{element_type_, values_.value_memory(slot)});
                    keys_.erase_pending_slot(slot);
                }

                if (dict_cancelled_at(modified_time))
                {
                    tracking_.last_modified_time = prior_last_modified_time_;
                    tracking_.parent.notify_child_cancelled(modified_time);
                    return {.slot = slot, .changed = true, .constructed = false, .cancelled = true};
                }
                return mutation_result(slot);
            }

            void validate_mutation_time(DateTime modified_time) const
            {
                if (modified_time == MIN_DT)
                {
                    throw std::invalid_argument("TSD TSData mutation requires a concrete evaluation time");
                }
            }

            /** Restore published/structural bits for a slot the insert made live.
             *
             * ``constructed`` is true only for a fresh physical key slot. A
             * retained slot (removed earlier in this delta window) is being
             * resurrected: ``remove_key`` / ``remove_slot`` cleared the slot's
             * modification mark when the erase withdrew the child, and the
             * child's own clock already covers this window, so the restoring
             * write cannot bubble a fresh ``record_child_modified``. The key is
             * live when the window closes carrying this window's value, so the
             * mark must be reinstated (GitHub issue #1922). */
            void restore_resurrected_publication(std::size_t slot, bool constructed)
            {
                const auto &ops      = element_type_.ops_ref();
                const auto &tracking = *ops.tracking_impl(ops.context, values_.value_memory(slot));
                if (tracking.last_modified_time == MIN_DT) { return; }

                if (slot_removed(slot)) { removed_.reset(slot); }
                else { added_.set(slot); }
                value_published_.set(slot);
                if (!constructed && tracking.last_modified_time == delta_time_) { modified_.set(slot); }
            }

            void reset_retained_child_before_insert(const ValueView &key, DateTime now)
            {
                if (!keys_.has_pending_erase()) { return; }
                const auto slot = keys_.find_stored_slot(key);
                if (slot == KeySlotStore::npos || slot_live(slot)) { return; }

                // The key returns as a new member (hgraph#2448): its slot and
                // child storage come back, the values the removed child held
                // do not. They stay readable up to here.
                //
                // An ordinary remove clears the published bit. On a retained
                // slot the bit therefore distinguishes a removal that preceded
                // a whole-owner reset.
                detail::invalidate_replaced_value(
                    TSDataView{element_type_, values_.value_memory(slot)}, now,
                    slot_value_published(slot) && replacement_pending() && slot_removed(slot));
                value_published_.reset(slot);
            }

            void prepare_delta(DateTime modified_time)
            {
                // Monotonic delta window — see the slot-set variant above.
                if (modified_time <= delta_time_)
                {
                    ensure_delta_capacity();
                    return;
                }

                if (has_pending_replacement())
                {
                    // Withdrawn by a replacement without publishing a delta:
                    // carry the retired slots and removal mask into the first
                    // publication cycle so reused keys replace child history
                    // and unrewritten keys are removed from delta-carried copies.
                    //
                    // The retained storage is not a retained endpoint: this is the
                    // first write after the removal cycle, so each retired child's
                    // lifetime ends here, as an erase would end it (TS-23). A key
                    // inserted again reuses the slot as a new child; references
                    // and followers of the old one stay expired.
                    const auto retired_time = delta_time_ != MIN_DT ? delta_time_ : modified_time;
                    for (const std::size_t slot : keys_.pending_erase_slots())
                    {
                        if (!keys_.slot_pending_erase(slot)) { continue; }
                        TSDataView child{element_type_, values_.value_memory(slot)};
                        if (slot_value_published(slot))
                        {
                            detail::invalidate_replaced_value(child, retired_time,
                                                              /*publish_replacement=*/slot_removed(slot));
                            value_published_.reset(slot);
                        }
                        detail::invalidate_owned_ts_data_tree(std::move(child));
                    }
                    added_.reset();
                    modified_.reset();
                    membership_added_.reset();
                    membership_removed_.reset();
                    delta_time_                       = modified_time;
                    prior_last_modified_time_         = tracking_.last_modified_time;
                    prior_key_set_last_modified_time_ = key_set_tracking_.last_modified_time;
                    explicit_empty_tick_              = false;
                    ensure_delta_capacity();
                    return;
                }

                for (const std::size_t slot : keys_.pending_erase_slots())
                {
                    if (!keys_.slot_pending_erase(slot)) { continue; }
                    value_published_.reset(slot);
                    detail::invalidate_owned_ts_data_tree(
                        TSDataView{element_type_, values_.value_memory(slot)});
                }
                keys_.erase_pending();
                reset_delta();
                delta_time_                       = modified_time;
                prior_last_modified_time_         = tracking_.last_modified_time;
                prior_key_set_last_modified_time_ = key_set_tracking_.last_modified_time;
                ensure_delta_capacity();
            }

            void ensure_delta_capacity()
            {
                const auto capacity = keys_.slot_capacity();
                if (added_.size() == capacity) { return; }
                added_.resize(capacity);
                removed_.resize(capacity);
                modified_.resize(capacity);
                membership_added_.resize(capacity);
                membership_removed_.resize(capacity);
                value_published_.resize(capacity);
            }

            [[nodiscard]] SlotTSDataMutationResult mutation_result(std::size_t slot,
                                                                    bool constructed = false) const noexcept
            {
                return {.slot = slot, .changed = true, .constructed = constructed};
            }

            ValueTypeRef key_binding_{nullptr};
            TSRoleTypeRef             element_type_{};
            TSDataTracking              tracking_{};
            TSDataTracking          key_set_tracking_{};
            KeySlotStore                keys_;
            KeyMirroredValueSlotStore   values_;
            sul::dynamic_bitset<>       added_{};
            sul::dynamic_bitset<>       removed_{};
            sul::dynamic_bitset<>       modified_{};
            sul::dynamic_bitset<>       membership_added_{};
            sul::dynamic_bitset<>       membership_removed_{};
            sul::dynamic_bitset<>       value_published_{};
            DateTime               delta_time_{MIN_DT};
            DateTime               prior_last_modified_time_{MIN_DT};
            DateTime               prior_key_set_last_modified_time_{MIN_DT};
            bool                   replacement_pending_{false};
            bool                   explicit_empty_tick_{false};
        };

#if defined(__APPLE__) && defined(__aarch64__)
        // One reusable Value normalizes concrete closed-union leaves into the
        // preplanned key layout without per-operation allocation.
        // One pre-cycle clock for same-cycle set cancellation.
        static_assert(sizeof(TSSSlotStorage) <= 424);
        // Two transient membership masks and two pre-cycle clocks for
        // same-cycle cancellation rewind.
        static_assert(sizeof(TSDSlotStorage) <= 824);
#endif

        struct TSSStoragePlanContext
        {
            ValueTypeRef key_binding{nullptr};
        };

        struct TSDStoragePlanContext
        {
            ValueTypeRef key_binding{nullptr};
            TSRoleTypeRef element_type{};
        };

        [[nodiscard]] const TSSStoragePlanContext &tss_plan_context(const void *context)
        {
            if (context == nullptr) { throw std::logic_error("TSS storage requires lifecycle context"); }
            return *static_cast<const TSSStoragePlanContext *>(context);
        }

        [[nodiscard]] const TSDStoragePlanContext &tsd_plan_context(const void *context)
        {
            if (context == nullptr) { throw std::logic_error("TSD storage requires lifecycle context"); }
            return *static_cast<const TSDStoragePlanContext *>(context);
        }

        void tss_storage_construct(void *dst, const void *context)
        {
            const auto &state = tss_plan_context(context);
            if (state.key_binding == nullptr) { throw std::logic_error("TSS key binding is not resolved"); }
            std::construct_at(static_cast<TSSSlotStorage *>(dst), state.key_binding);
        }

        void tsd_storage_construct(void *dst, const void *context)
        {
            const auto &state = tsd_plan_context(context);
            if (state.key_binding == nullptr) { throw std::logic_error("TSD key binding is not resolved"); }
            if (!state.element_type) { throw std::logic_error("TSD element type is not resolved"); }
            std::construct_at(static_cast<TSDSlotStorage *>(dst), state.key_binding, state.element_type);
        }

        template <typename Storage>
        void slot_storage_destroy(void *memory, const void *) noexcept
        {
            std::destroy_at(static_cast<Storage *>(memory));
        }

        struct SlotPlanEntry
        {
            TSSStoragePlanContext                        tss_context{};
            TSDStoragePlanContext                        tsd_context{};
            std::unique_ptr<MemoryUtils::StoragePlan>    storage_plan{};
            const MemoryUtils::StoragePlan              *root_plan{nullptr};
        };

        struct TSDSlotPlanKey
        {
            const TSValueTypeMetaData *schema{nullptr};
            ValueTypeRef              key_binding{};
            TSRoleTypeRef             element_type{};

            [[nodiscard]] bool operator==(const TSDSlotPlanKey &) const noexcept = default;
        };

        struct TSDSlotPlanKeyHash
        {
            [[nodiscard]] std::size_t operator()(const TSDSlotPlanKey &key) const noexcept
            {
                auto seed = std::hash<const TSValueTypeMetaData *>{}(key.schema);
                seed = combine_hash(seed, std::hash<ValueTypeRef>{}(key.key_binding));
                return combine_hash(seed, std::hash<const TypeRecord *>{}(key.element_type.record()));
            }
        };

        [[nodiscard]] std::unordered_map<TSDSlotPlanKey,
                                         std::unique_ptr<SlotPlanEntry>,
                                         TSDSlotPlanKeyHash> &
        custom_tsd_slot_plan_entries() noexcept
        {
            static std::unordered_map<TSDSlotPlanKey,
                                      std::unique_ptr<SlotPlanEntry>,
                                      TSDSlotPlanKeyHash> entries;
            return entries;
        }

        [[nodiscard]] TypeSystemRecursiveMutex &slot_plan_mutex() noexcept
        {
            static TypeSystemRecursiveMutex mutex;
            return mutex;
        }

        template <typename Storage>
        [[nodiscard]] const Storage &storage(const void *memory)
        {
            if (memory == nullptr) { throw std::logic_error("slot TSData requires live storage"); }
            return *MemoryUtils::cast<Storage>(memory);
        }

        template <typename Storage>
        [[nodiscard]] Storage &storage(void *memory)
        {
            if (memory == nullptr) { throw std::logic_error("slot TSData requires live storage"); }
            return *MemoryUtils::cast<Storage>(memory);
        }


        enum class SlotSetSurface
        {
            Live,
            Added,
            Removed,
        };

        enum class SlotMapSurface
        {
            Live,
            Modified,
        };

        [[nodiscard]] TSRoleTypeRef intern_tsd_value_projection_type(TSRoleTypeRef element_type,
                                                                         TypeRole role)
        {
            const auto *schema = element_type.schema();
            if (schema == nullptr || !is_migrated_ts_root_schema(schema)) { return element_type; }
            const auto label = role == TypeRole::Data
                                   ? std::string_view{"ts.tsd.value.data"}
                                   : role == TypeRole::Input
                                         ? std::string_view{"ts.tsd.value.input"}
                                         : std::string_view{"ts.tsd.value.output"};
            if (const auto *record = element_type.record();
                record != nullptr && record->role == role && record->implementation_name() == label)
                return element_type;
            return TSRoleTypeRef{intern_ts_type(
                *schema, role, element_type.checked_plan(), element_type.ops_ref(), label)};
        }

        [[nodiscard]] std::string_view keyed_root_label(TSTypeKind kind, TypeRole role,
                                                        bool embedded, bool composite = false)
        {
            if (composite && kind == TSTypeKind::TSD && role == TypeRole::Input)
                return ts_labels::tsd_input_composite;
            const auto family = kind == TSTypeKind::TSS ? ts_labels::Family::TSS : ts_labels::Family::TSD;
            return ts_labels::record_label(
                family, role, embedded ? ts_labels::Position::Embedded : ts_labels::Position::Root);
        }

        struct SlotContextCommon
        {
            ts_data_detail::CurrentDeltaProjection current_delta{};
            const TSValueTypeMetaData      *schema{nullptr};
            const MemoryUtils::StoragePlan *plan{nullptr};
            TSSDataOps                      set_ops{};
            TSSDataLayout                   set_layout{};
            SetValueOps                     value_set_ops{};
            IndexedValueOps                 delta_bundle_ops{};
            SetValueOps                     added_set_ops{};
            SetValueOps                     removed_set_ops{};
            ValueTypeRef added_set_binding{nullptr};
            ValueTypeRef removed_set_binding{nullptr};
            TSRoleTypeRef root_type{};
            /** True for a TSD context: its set surfaces run over the dict
                storage (``schema`` above is the key set's TSS schema, so the
                seams cannot dispatch on it). */
            bool dict_storage{false};
            bool membership_surface{false};
        };

        template <typename Storage, bool Membership = false>
        struct TSSContextBase : SlotContextCommon
        {
            friend struct ts_data_seams::SlotSeamAccess;  // the RFC 0035 seams' one route in
            void initialise_tss_common(const TSValueTypeMetaData &schema_,
                                       const MemoryUtils::StoragePlan &plan_,
                                       const ValueTypeRef &key_binding,
                                       bool mutable_storage,
                                       TSRoleTypeRef sample_element_type = {})
            {
                schema = &schema_;
                plan   = &plan_;
                set_layout.key_binding     = key_binding;
                configure_set_value_ops();
                configure_delta_ops();
                const auto [debug_layout, tracking_offset] = [&] {
                    if constexpr (std::is_same_v<Storage, TSDSlotStorage>)
                    {
                        const Storage sample{key_binding, sample_element_type};
                        return std::pair{tss_value_debug_layout(sample, key_binding),
                                         debug_offset(sample, sample.key_set_tracking())};
                    }
                    else
                    {
                        const Storage sample{key_binding};
                        return std::pair{tss_value_debug_layout(sample, key_binding),
                                         debug_offset(sample, sample.tracking())};
                    }
                }();
                set_layout.tracking_offset = tracking_offset;
                const auto &debug = intern_dynamic_debug_descriptor(
                    schema->value_schema->header, *plan, DebugLayoutKind::Sequence,
                    nullptr, key_binding.record(), debug_layout, &value_set_ops);
                set_layout.value_binding = intern_value_type(
                    *schema->value_schema, *plan, value_set_ops, &debug);
                configure_tss_ops(mutable_storage);
                bind_tss_delta_surfaces();
            }

          protected:
            void configure_tss_ops(bool mutable_storage)
            {
                set_ops = TSSDataOps{};
                TSDataOps &base_ops = set_ops;
                base_ops = TSDataOps{
                    .context                   = this,
                    .kind                      = TSTypeKind::TSS,
                    .allows_mutation           = mutable_storage,
                    .current_state_ops =
                        &ts_current_state_detail::current_state_ops_for(TSTypeKind::TSS),
                    .layout_impl               = &tss_layout,
                    .tracking_impl             = &tss_tracking,
                    .mutable_tracking_impl     = &tss_mutable_tracking,
                    .has_current_value_impl    = &tss_has_current_value,
                    .all_valid_impl            = &tss_all_valid,
                    .dynamic_storage_metrics_impl = &tss_dynamic_storage_metrics,
                    .current_delta_view_impl   = [](const void *c, const void *m) { return ctx(c)->current_delta.view(m); },
                    .value_memory_impl         = &tss_value_memory,
                    .mutable_value_memory_impl = &tss_mutable_value_memory,
                    .delta_memory_impl         = &tss_delta_memory,
                    .mutable_delta_memory_impl = &tss_mutable_delta_memory,
                    .copy_value_from_impl      = &tss_copy_value_from,
                    .move_value_from_impl      = &tss_move_value_from,
                    .empty_delta_impl          = &ts_data_detail::empty_delta_tss,
                    .capture_delta_impl        = &ts_data_detail::capture_delta_tss,
                    .delta_has_effect_impl     = &ts_data_detail::delta_has_effect_tss,
                    .apply_delta_impl          = &ts_data_detail::apply_delta_tss,
                    .clear_collection_impl     = &tss_clear_collection,
                    .python_family             = PythonTSDataFamily::set,
                    .from_python_impl          = &python_ops_detail::forwarder<&PythonOps::TSData::tss_from_python>::call,
                    .to_python_impl            = &python_ops_detail::forwarder<&PythonOps::TSData::tss_to_python>::call,
                    .delta_to_python_impl      = &python_ops_detail::forwarder<&PythonOps::TSData::tss_delta_to_python>::call,
                    .value_as_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::tss_value_as_delta_to_python>::call,
                    .moved_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::moved_set_delta_to_python>::call,
                };
                set_ops.size_impl                      = &tss_size;
                set_ops.slot_capacity_impl             = &tss_slot_capacity;
                set_ops.slot_occupied_impl             = &tss_slot_occupied;
                set_ops.slot_live_impl                 = &tss_slot_live;
                set_ops.slot_added_impl                = &tss_slot_added;
                set_ops.slot_removed_impl              = &tss_slot_removed;
                set_ops.next_added_slot_impl           = &tss_next_added_slot;
                set_ops.next_removed_slot_impl         = &tss_next_removed_slot;
                set_ops.key_at_slot_impl               = &tss_key_at_slot;
                set_ops.contains_impl                  = &tss_contains;
                set_ops.find_slot_impl                 = &tss_find_slot;
                set_ops.find_stored_slot_impl          = &tss_find_stored_slot;
                set_ops.make_values_range_impl         = &tss_live_keys_range;
                set_ops.make_added_values_range_impl   = &tss_added_keys_range;
                set_ops.make_removed_values_range_impl = &tss_removed_keys_range;
                set_ops.insert_key_impl                = &tss_insert_key;
                set_ops.insert_key_move_impl           = &tss_insert_key_move;
                set_ops.remove_key_impl                = &tss_remove_key;
                set_ops.remove_slot_impl               = &tss_remove_slot;
                set_ops.touch_impl                     = &tss_touch;
                set_ops.reserve_impl                   = &tss_reserve;
                set_ops.subscribe_slot_observer_impl   = &tss_subscribe_slot_observer;
                set_ops.unsubscribe_slot_observer_impl = &tss_unsubscribe_slot_observer;
            }

            void configure_set_value_ops()
            {
                value_set_ops = set_ops_for_surface<SlotSetSurface::Live>();
                value_set_ops.dynamic_storage_metrics_impl = &tss_dynamic_storage_metrics;
            }

            void configure_delta_ops()
            {
                added_set_ops   = set_ops_for_surface<SlotSetSurface::Added>();
                removed_set_ops = set_ops_for_surface<SlotSetSurface::Removed>();
                delta_bundle_ops = IndexedValueOps{
                    {ValueOpsKind::Indexed, this, false, &delta_bundle_hash, &delta_bundle_equals,
                     &delta_bundle_compare,
                     &delta_bundle_to_string
                     ,
                     &python_ops_detail::forwarder<&PythonOps::TSData::tss_delta_bundle_to_python>::call
                    },
                    &delta_bundle_size,
                    &delta_bundle_element_at,
                    &delta_bundle_element_binding,
                    &delta_bundle_make_range,
                    nullptr,
                };
                delta_bundle_ops.owning_type_impl      = &canonical_value_binding;
                delta_bundle_ops.copy_construct_view_impl = &delta_copy_construct_view;
                delta_bundle_ops.copy_assign_view_impl    = &delta_copy_assign_view;
            }

            void bind_tss_delta_surfaces()
            {
                const auto *delta_schema = schema->delta_value_schema;
                if (delta_schema == nullptr || delta_schema->value_kind() != ValueTypeKind::Bundle ||
                    delta_schema->field_count != 2)
                {
                    throw std::logic_error("TSS TSData delta schema must be Bundle{added, removed}");
                }
                added_set_binding   = intern_value_type(*delta_schema->fields[0].type, *plan, added_set_ops);
                removed_set_binding = intern_value_type(*delta_schema->fields[1].type, *plan, removed_set_ops);
                set_layout.delta_binding = intern_value_type(*delta_schema, *plan, delta_bundle_ops);
                set_layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*schema);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] SetValueOps set_ops_for_surface()
            {
                SetValueOps ops{
                    {{ValueOpsKind::Set, this, false, &set_hash<Surface>, &set_equals<Surface>, &set_compare<Surface>,
                      &set_to_string<Surface>
                      ,
                      Surface == SlotSetSurface::Live    ? &python_ops_detail::forwarder<&PythonOps::TSData::tss_set_live_to_python>::call
                      : Surface == SlotSetSurface::Added ? &python_ops_detail::forwarder<&PythonOps::TSData::tss_set_added_to_python>::call
                                                         : &python_ops_detail::forwarder<&PythonOps::TSData::tss_set_removed_to_python>::call
                     },
                     &set_size<Surface>,
                     &set_element_at<Surface>,
                     &set_element_binding<Surface>,
                     &set_make_range<Surface>,
                     nullptr},
                    &set_contains<Surface>,
                };
                ops.owning_type_impl      = &canonical_value_binding;
                ops.copy_construct_view_impl = &set_copy_construct_view<Surface>;
                ops.copy_assign_view_impl    = &set_copy_assign_view<Surface>;
                // Elements take their REPR inside a container, so a string

                return ops;
            }

            [[nodiscard]] static const TSSContextBase *ctx(const void *context) noexcept
            {
                return static_cast<const TSSContextBase *>(context);
            }

            [[nodiscard]] static ValueTypeRef
            canonical_value_binding(const void *, ValueTypeRef view_binding)
            {
                const auto binding =
                    value_type_for_active_realization(view_binding.schema());
                if (binding == nullptr)
                {
                    throw std::logic_error("TSS value surface has no canonical owning binding");
                }
                return binding;
            }

            template <SlotSetSurface Surface>
            static void set_copy_construct_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
            {
                auto storage = build_set_storage<Surface>(context, binding, memory);
                std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
            }

            template <SlotSetSurface Surface>
            static void set_copy_assign_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
            {
                *static_cast<SetStorage *>(dst) = build_set_storage<Surface>(context, binding, memory);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static SetStorage build_set_storage(const void *context,
                                                              const ValueTypeRef &binding,
                                                              const void *memory)
            {
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Set)
                {
                    throw std::logic_error("TSS set copy requires a canonical set binding");
                }
                const auto key_binding = value_type_for_active_realization(
                    binding.schema()->element_type);
                if (!key_binding)
                {
                    throw std::logic_error("TSS set copy key binding is not resolved");
                }

                SetBuilder builder{key_binding};
                for (const auto key : set_make_range<Surface>(context, memory))
                {
                    auto owned_key = materialize_value(key_binding, key);
                    builder.insert_copy(owned_key.data());
                }
                return builder.build_storage();
            }

            static void delta_copy_construct_view(const void *context,
                                                  const ValueTypeRef &binding,
                                                  void *dst,
                                                  const void *memory)
            {
                const auto &plan = binding.checked_plan();
                plan.default_construct(dst);
                auto rollback = make_scope_exit([&]() noexcept { plan.destroy(dst); });
                delta_copy_assign_view(context, binding, dst, memory);
                rollback.release();
            }

            static void delta_copy_assign_view(const void *context,
                                               const ValueTypeRef &binding,
                                               void *dst,
                                               const void *memory)
            {
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Bundle ||
                    binding.schema()->field_count != 2)
                {
                    throw std::logic_error("TSS delta copy requires canonical Bundle{added, removed}");
                }

                const auto &plan = binding.checked_plan();
                if (!plan.is_composite() || plan.component_count() < 2)
                {
                    throw std::logic_error("TSS delta copy requires a two-field structured plan");
                }

                copy_projected_bundle_fields(
                    binding, dst, 2,
                    [&](std::size_t index) {
                        return delta_bundle_element_binding(context, memory, index);
                    },
                    [&](std::size_t index) {
                        return delta_bundle_element_at(context, memory, index);
                    });
            }

          public:
            [[nodiscard]] static const TSDataLayout *tss_layout(const void *context) noexcept
            {
                return &ctx(context)->set_layout;
            }

            [[nodiscard]] static const TSDataTracking *tss_tracking(const void *, const void *memory) noexcept
            {
                return &storage<Storage>(memory).tracking();
            }

            [[nodiscard]] static TSDataTracking *tss_mutable_tracking(const void *, void *memory) noexcept
            {
                return &storage<Storage>(memory).mutable_tracking();
            }

            [[nodiscard]] static bool tss_has_current_value(const void *, const void *memory) noexcept
            {
                return storage<Storage>(memory).tracking().last_modified_time != MIN_DT;
            }

            [[nodiscard]] static bool tss_all_valid(const void *, const void *memory) noexcept
            {
                return storage<Storage>(memory).tracking().last_modified_time != MIN_DT;
            }

            [[nodiscard]] static DynamicStorageMetrics tss_dynamic_storage_metrics(
                const void *, const void *memory) noexcept
            {
                return storage<Storage>(memory).key_set_dynamic_storage_metrics();
            }

            [[nodiscard]] static const void *tss_value_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *tss_mutable_value_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static const void *tss_delta_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *tss_mutable_delta_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static bool tss_copy_value_from(const void *context, void *memory, const ValueView &source,
                                                          DateTime modified_time)
            {
                if (!source.has_value()) { throw std::invalid_argument("TSS copy requires a live source value"); }
                auto &target = storage<Storage>(memory);
                if (source.schema() != ctx(context)->schema->value_schema &&
                    (source.schema()->try_value_kind() != ValueTypeKind::Set ||
                     !key_schemas_storage_equivalent(source.schema()->element_type, target.key_binding().schema())))
                {
                    throw std::invalid_argument("TSS copy requires the set value schema");
                }

                auto source_set = source.as_set();
                const auto *ops = specialized_view_detail::checked_set_ops(source.binding(), "TSS copy");
                const auto source_key = ops->element_binding(ops->context, source.data(), 0);
                detail::validate_replacement_keys(source.schema()->element_type, target.key_binding().schema(),
                                                  source_set.values());
                const bool first_write = target.touch(modified_time);
                bool changed = target.tracking().last_modified_time == MIN_DT;
                for (const auto key : source_set.values())
                {
                    changed |= target.insert_key(key, modified_time).changed;
                }

                std::vector<Value> removals;
                for (const auto key : set_make_range<SlotSetSurface::Live>(context, memory))
                {
                    if (!key_collection_contains(source_set, source_key, key)) { removals.emplace_back(key); }
                }
                for (const auto &key : removals)
                {
                    changed |= target.remove_key(key.view(), modified_time).changed;
                }
                if constexpr (std::is_same_v<Storage, TSSSlotStorage>)
                {
                    return changed && target.finish_bulk_write(modified_time, first_write);
                }
                return first_write && changed;
            }

            [[nodiscard]] static bool tss_move_value_from(const void *context, void *memory, ValueView source,
                                                          DateTime modified_time)
            {
                if (memory == nullptr) { throw std::logic_error("TSS move requires live storage"); }
                if (!source.has_value()) { throw std::invalid_argument("TSS move requires a live source value"); }
                if (!source.writable_payload())
                    throw std::invalid_argument("TSS move requires writable source storage");
                if (modified_time == MIN_DT)
                {
                    throw std::invalid_argument("TSS move requires a concrete evaluation time");
                }
                if (source.schema() != ctx(context)->schema->value_schema &&
                    (source.schema()->try_value_kind() != ValueTypeKind::Set ||
                     !key_schemas_storage_equivalent(source.schema()->element_type, ctx(context)->set_layout.key_binding.schema())))
                {
                    throw std::invalid_argument("TSS move requires the set value schema");
                }

                auto       &target     = storage<Storage>(memory);
                auto        source_set = source.as_set();
                const auto *ops = specialized_view_detail::checked_set_ops(source.binding(), "TSS move");
                const auto source_key = ops->element_binding(ops->context, source.data(), 0);
                detail::validate_replacement_keys(source.schema()->element_type, target.key_binding().schema(),
                                                  source_set.values());
                const auto *state      = ctx(context);

                std::vector<std::size_t> removal_slots;
                for (std::size_t slot = 0; slot < target.slot_capacity(); ++slot)
                {
                    if (!target.slot_live(slot)) { continue; }
                    ValueView key{state->set_layout.key_binding, target.key_at_slot(slot)};
                    if (!key_collection_contains(source_set, source_key, key)) { removal_slots.push_back(slot); }
                }

                const bool first_write = target.touch(modified_time);
                bool changed = target.tracking().last_modified_time == MIN_DT;
                for (const auto key : source_set.values())
                {
                    changed |= target.insert_key_move(key, modified_time).changed;
                }
                for (const auto slot : removal_slots)
                {
                    changed |= target.remove_slot(slot, modified_time).changed;
                }
                if constexpr (std::is_same_v<Storage, TSSSlotStorage>)
                {
                    return changed && target.finish_bulk_write(modified_time, first_write);
                }
                return first_write && changed;
            }


            [[nodiscard]] static std::size_t tss_size(const void *, const void *memory) noexcept
            {
                return storage<Storage>(memory).size();
            }

            [[nodiscard]] static std::size_t tss_slot_capacity(const void *, const void *memory) noexcept
            {
                return storage<Storage>(memory).slot_capacity();
            }

            [[nodiscard]] static bool tss_slot_occupied(const void *, const void *memory, std::size_t slot)
            {
                return storage<Storage>(memory).slot_occupied(slot);
            }

            [[nodiscard]] static bool tss_slot_live(const void *, const void *memory, std::size_t slot)
            {
                return storage<Storage>(memory).slot_live(slot);
            }

            [[nodiscard]] static bool tss_slot_added(const void *, const void *memory, std::size_t slot)
            {
                if constexpr (Membership) { return storage<Storage>(memory).membership_slot_added(slot); }
                return storage<Storage>(memory).slot_added(slot);
            }

            [[nodiscard]] static bool tss_slot_removed(const void *, const void *memory, std::size_t slot)
            {
                if constexpr (Membership) { return storage<Storage>(memory).membership_slot_removed(slot); }
                return storage<Storage>(memory).slot_removed(slot);
            }

            [[nodiscard]] static std::size_t tss_next_added_slot(const void *, const void *memory,
                                                                 std::size_t previous)
            {
                if constexpr (Membership) { return storage<Storage>(memory).next_membership_added_slot(previous); }
                return storage<Storage>(memory).next_added_slot(previous);
            }

            [[nodiscard]] static std::size_t tss_next_removed_slot(const void *, const void *memory,
                                                                   std::size_t previous)
            {
                if constexpr (Membership) { return storage<Storage>(memory).next_membership_removed_slot(previous); }
                return storage<Storage>(memory).next_removed_slot(previous);
            }

            [[nodiscard]] static ValueView tss_key_at_slot(const void *context, const void *memory,
                                                           std::size_t slot)
            {
                return ValueView{ctx(context)->set_layout.key_binding,
                                 storage<Storage>(memory).key_at_slot(slot)};
            }

            [[nodiscard]] static bool tss_contains(const void *, const void *memory, const ValueView &key)
            {
                return storage<Storage>(memory).contains(key);
            }

            [[nodiscard]] static std::size_t tss_find_slot(const void *, const void *memory, const ValueView &key)
            {
                return storage<Storage>(memory).find_slot(key);
            }

            [[nodiscard]] static std::size_t tss_find_stored_slot(const void *, const void *memory,
                                                                  const ValueView &key)
            {
                return storage<Storage>(memory).find_stored_slot(key);
            }

            [[nodiscard]] static SlotTSDataMutationResult finish_slot_write(
                Storage &store, SlotTSDataMutationResult result, DateTime modified_time)
            {
                if constexpr (std::is_same_v<Storage, TSSSlotStorage>)
                {
                    // Only an inverse edit can clear the last delta bit.
                    if (result.changed && !store.slot_added(result.slot) && !store.slot_removed(result.slot))
                    {
                        result.cancelled = store.cancel_if_unchanged();
                    }
                    if (result.changed && !result.cancelled) { store.record_joined_write(modified_time); }
                }
                return result;
            }

            [[nodiscard]] static SlotTSDataMutationResult tss_insert_key(const void *context, void *memory,
                                                                         const ValueView &key,
                                                                         DateTime modified_time)
            {
                auto &store = storage<Storage>(memory);
                if constexpr (std::is_same_v<Storage, TSDSlotStorage>)
                {
                    const auto result = store.insert_key(key, modified_time);
                    if (result.constructed)
                    {
                        const auto *state = ctx(context);
                        TSDataView child{store.element_type(), store.child_memory_for_write(result.slot)};
                        detail::attach_owned_ts_data_parent(
                            child.borrowed_ref(), TSDataView{state->root_type, memory}, result.slot);
                    }
                    return result;
                }
                return finish_slot_write(store, store.insert_key(key, modified_time), modified_time);
            }

            [[nodiscard]] static SlotTSDataMutationResult tss_insert_key_move(const void *context, void *memory,
                                                                              const ValueView &key,
                                                                              DateTime modified_time)
            {
                auto &store = storage<Storage>(memory);
                if constexpr (std::is_same_v<Storage, TSDSlotStorage>)
                {
                    const auto result = store.insert_key_move(key, modified_time);
                    if (result.constructed)
                    {
                        const auto *state = ctx(context);
                        TSDataView child{store.element_type(), store.child_memory_for_write(result.slot)};
                        detail::attach_owned_ts_data_parent(
                            child.borrowed_ref(), TSDataView{state->root_type, memory}, result.slot);
                    }
                    return result;
                }
                return finish_slot_write(store, store.insert_key_move(key, modified_time), modified_time);
            }

            [[nodiscard]] static SlotTSDataMutationResult tss_remove_key(const void *, void *memory,
                                                                         const ValueView &key,
                                                                         DateTime modified_time)
            {
                auto &store = storage<Storage>(memory);
                return finish_slot_write(store, store.remove_key(key, modified_time), modified_time);
            }

            [[nodiscard]] static SlotTSDataMutationResult tss_remove_slot(const void *, void *memory,
                                                                          std::size_t slot,
                                                                          DateTime modified_time)
            {
                auto &store = storage<Storage>(memory);
                return finish_slot_write(store, store.remove_slot(slot, modified_time), modified_time);
            }

            [[nodiscard]] static bool tss_clear_collection(const TSDataView &view, DateTime modified_time)
            {
                if constexpr (std::is_same_v<Storage, TSSSlotStorage>)
                {
                    auto &store = storage<Storage>(view.mutable_data());
                    if (store.size() == 0 && view.has_current_value())
                    {
                        // Retire earlier removals even on a silent clear. A stale
                        // replay must join this window, not undo a published tick.
                        static_cast<void>(store.touch(modified_time));
                        return true;
                    }
                }
                return ts_data_detail::clear_tss_collection(view, modified_time);
            }

            [[nodiscard]] static bool tss_touch(const void *, void *memory, DateTime modified_time)
            {
                auto &store = storage<Storage>(memory);
                const bool first = store.touch(modified_time);
                if constexpr (std::is_same_v<Storage, TSSSlotStorage>)
                {
                    // An explicit empty publication survives inverse edits
                    // even when its clock update coalesces with a prior write.
                    store.mutable_tracking().last_empty_delta_time = store.delta_time();
                }
                // A stale touch joins the open window and publishes it there.
                // Only a touch at the window's own time asks the caller to
                // stamp its clock (hgraph#2241).
                store.record_joined_write(modified_time);
                return first && modified_time == store.delta_time();
            }

            static void tss_reserve(const void *, void *memory, std::size_t capacity)
            {
                storage<Storage>(memory).reserve(capacity);
            }

            static void tss_subscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                storage<Storage>(memory).add_slot_observer(observer);
            }

            static void tss_unsubscribe_slot_observer(const void *, void *memory, SlotObserver *observer)
            {
                storage<Storage>(memory).remove_slot_observer(observer);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static bool set_slot_in_surface(const Storage &store, std::size_t slot) noexcept
            {
                if constexpr (Surface == SlotSetSurface::Live) { return store.slot_live(slot); }
                if constexpr (Membership)
                {
                    if constexpr (Surface == SlotSetSurface::Added) { return store.membership_slot_added(slot); }
                    return store.membership_slot_removed(slot);
                }
                if constexpr (Surface == SlotSetSurface::Added) { return store.slot_added(slot); }
                return store.slot_removed(slot);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static std::size_t set_size(const void *, const void *memory) noexcept
            {
                const auto &store = storage<Storage>(memory);
                if constexpr (Surface == SlotSetSurface::Live) { return store.size(); }
                std::size_t count = 0;
                for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                {
                    if (set_slot_in_surface<Surface>(store, slot)) { ++count; }
                }
                return count;
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static const void *set_element_at(const void *, const void *memory, std::size_t index)
            {
                const auto &store = storage<Storage>(memory);
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                {
                    if (!set_slot_in_surface<Surface>(store, slot)) { continue; }
                    if (seen++ == index) { return store.key_at_slot(slot); }
                }
                throw std::out_of_range("slot set element index out of range");
            }

            template <SlotSetSurface>
            [[nodiscard]] static ValueTypeRef set_element_binding(const void *context, const void *,
                                                                             std::size_t) noexcept
            {
                return ctx(context)->set_layout.key_binding;
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static bool set_contains(const void *, const void *memory, const void *key)
            {
                const auto &store = storage<Storage>(memory);
                const auto  slot  = store.keys().find_stored_slot(key);
                return slot != KeySlotStore::npos && set_slot_in_surface<Surface>(store, slot);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static bool set_range_predicate(const void *, const void *memory, std::size_t slot)
            {
                return set_slot_in_surface<Surface>(storage<Storage>(memory), slot);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static ValueView set_range_projector(const void *context, const void *memory,
                                                               std::size_t slot)
            {
                return ValueView{ctx(context)->set_layout.key_binding, storage<Storage>(memory).key_at_slot(slot)};
            }

            /** The first added / removed slot at or after ``first``: a change
                range reads the changed slots, not the whole slot bank. */
            template <SlotSetSurface Surface>
            [[nodiscard]] static std::size_t set_delta_seek(const void *, const void *memory, std::size_t first)
            {
                const std::size_t previous = first == 0 ? TS_DATA_NO_CHILD_ID : first - 1;
                return Surface == SlotSetSurface::Added ? tss_next_added_slot(nullptr, memory, previous)
                                                        : tss_next_removed_slot(nullptr, memory, previous);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static Range<ValueView> set_make_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<Storage>(memory).slot_capacity(),
                    .predicate = &set_range_predicate<Surface>,
                    .projector = &set_range_projector<Surface>,
                    .seek      = Surface == SlotSetSurface::Live ? nullptr : &set_delta_seek<Surface>,
                };
            }

            [[nodiscard]] static Range<ValueView> tss_live_keys_range(const void *context, const void *memory)
            {
                return set_make_range<SlotSetSurface::Live>(context, memory);
            }

            [[nodiscard]] static Range<ValueView> tss_added_keys_range(const void *context, const void *memory)
            {
                return set_make_range<SlotSetSurface::Added>(context, memory);
            }

            [[nodiscard]] static Range<ValueView> tss_removed_keys_range(const void *context, const void *memory)
            {
                return set_make_range<SlotSetSurface::Removed>(context, memory);
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static std::size_t set_hash(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &ops   = state->set_layout.key_binding.ops_ref();
                std::size_t result = 0;
                for (const auto key : set_make_range<Surface>(context, memory))
                {
                    result ^= ops.hash(key.data());
                }
                return result;
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static bool set_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    if (set_size<Surface>(context, lhs) != set_size<Surface>(context, rhs)) { return false; }
                    for (const auto key : set_make_range<Surface>(context, lhs))
                    {
                        if (!set_contains<Surface>(context, rhs, key.data())) { return false; }
                    }
                    return true;
                });
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static std::partial_ordering set_compare(const void *context, const void *lhs,
                                                                    const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(static_cast<const void *>(lhs),
                                                                     static_cast<const void *>(rhs)))
                {
                    return *order;
                }
                const auto lhs_size = set_size<Surface>(context, lhs);
                const auto rhs_size = set_size<Surface>(context, rhs);
                if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                return set_equals<Surface>(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                              : std::partial_ordering::unordered;
            }

            template <SlotSetSurface Surface>
            [[nodiscard]] static std::string set_to_string(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &ops   = state->set_layout.key_binding.ops_ref();
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto key : set_make_range<Surface>(context, memory))
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}", ops.to_string(key.data()));
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }



            [[nodiscard]] static std::size_t delta_bundle_size(const void *, const void *) noexcept { return 2; }

            [[nodiscard]] static const void *delta_bundle_element_at(const void *, const void *memory,
                                                                     std::size_t index)
            {
                if (index >= 2) { throw std::out_of_range("TSS delta bundle index out of range"); }
                return memory;
            }

            [[nodiscard]] static ValueTypeRef delta_bundle_element_binding(const void *context,
                                                                                      const void *,
                                                                                      std::size_t index) noexcept
            {
                const auto *state = ctx(context);
                return index == 0 ? state->added_set_binding : state->removed_set_binding;
            }

            [[nodiscard]] static ValueView delta_bundle_projector(const void *context, const void *memory,
                                                                  std::size_t index)
            {
                return ValueView{delta_bundle_element_binding(context, memory, index),
                                 delta_bundle_element_at(context, memory, index)};
            }

            [[nodiscard]] static Range<ValueView> delta_bundle_make_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = 2,
                    .predicate = nullptr,
                    .projector = &delta_bundle_projector,
                };
            }

            [[nodiscard]] static std::size_t delta_bundle_hash(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                return container_ops_detail::composite_hash(state->added_set_binding.ops_ref().hash(memory),
                                                            state->removed_set_binding.ops_ref().hash(memory));
            }

            [[nodiscard]] static bool delta_bundle_equals(const void *context, const void *lhs,
                                                          const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    const auto *state = ctx(context);
                    return state->added_set_binding.ops_ref().equals(lhs, rhs) &&
                           state->removed_set_binding.ops_ref().equals(lhs, rhs);
                });
            }

            [[nodiscard]] static std::partial_ordering delta_bundle_compare(const void *context, const void *lhs,
                                                                            const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(static_cast<const void *>(lhs),
                                                                     static_cast<const void *>(rhs)))
                {
                    return *order;
                }
                return delta_bundle_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                              : std::partial_ordering::unordered;
            }

            [[nodiscard]] static std::string delta_bundle_to_string(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                return fmt::format("{{'added': {}, 'removed': {}}}",
                                   state->added_set_binding.ops_ref().to_string(memory),
                                   state->removed_set_binding.ops_ref().to_string(memory));
            }

        };

        struct TSSContext final : TSSContextBase<TSSSlotStorage>
        {
            [[nodiscard]] static TSCheckpointImage checkpoint_capture(const TSDataView &view, const TSCheckpointContext *)
            {
                const auto &store = storage<TSSSlotStorage>(view.data());
                TSCheckpointImage image;
                image.schema = view.schema();
                image.last_modified_time = view.last_modified_time();
                image.slot_capacity = store.slot_capacity();
                if (store.has_pending_replacement() && store.keys().has_pending_erase() && store.has_removed_slots())
                {
                    image.payload = Value{true};
                    const auto free = store.keys().free_slots();
                    image.free_slots.assign(free.begin(), free.end());
                    for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                    {
                        if (!store.keys().slot_pending_erase(slot)) { continue; }
                        if (store.slot_removed(slot))
                        {
                            image.slots.push_back(slot);
                            image.keys.emplace_back(store.key_binding(), store.key_at_slot(slot));
                        }
                        else
                        {
                            image.free_slots.push_back(slot);
                        }
                    }
                    return image;
                }
                image.free_slots = store.keys().checkpoint_free_slots();
                image.slots.reserve(store.size());
                image.keys.reserve(store.size());
                for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                {
                    if (!store.slot_live(slot)) { continue; }
                    image.slots.push_back(slot);
                    image.keys.emplace_back(store.key_binding(), store.key_at_slot(slot));
                }
                return image;
            }

            static void validate_keys(const TSDataView &view, const TSCheckpointImage &image,
                                      const KeySlotStore &keys, ValueTypeRef key_binding,
                                      bool allow_payload = false)
            {
                ts_checkpoint_detail::validate_header(view, image);
                if (keys.size() != 0 || keys.pending_erase_count() != 0 ||
                    (!allow_payload && image.payload.has_value()) ||
                    keys.slot_capacity() > image.slot_capacity ||
                    image.keys.size() != image.slots.size() ||
                    image.free_slots.size() + image.slots.size() != image.slot_capacity)
                    throw std::invalid_argument("keyed checkpoint shape or fresh target mismatch");
                // One pass over the slot bank and one flat set of borrowed
                // keys: validation must not cost more than the import it guards.
                std::vector<std::uint8_t> claimed(image.slot_capacity, 0);
                const auto claim = [&](std::size_t slot) {
                    if (slot >= image.slot_capacity || claimed[slot] != 0) { return false; }
                    claimed[slot] = 1;
                    return true;
                };
                struct BorrowedKeyHash
                {
                    [[nodiscard]] std::size_t operator()(const Value *key) const { return key->hash(); }
                };
                struct BorrowedKeyEqual
                {
                    [[nodiscard]] bool operator()(const Value *lhs, const Value *rhs) const { return lhs->equals(*rhs); }
                };
                ankerl::unordered_dense::set<const Value *, BorrowedKeyHash, BorrowedKeyEqual> unique_keys;
                unique_keys.reserve(image.keys.size());
                // Reserved in full on first use, so the borrowed addresses hold.
                std::vector<Value> normalized;
                for (std::size_t i = 0; i < image.keys.size(); ++i)
                {
                    if (!claim(image.slots[i]) || !image.keys[i].has_value() ||
                        image.keys[i].schema() != key_binding.schema())
                        throw std::invalid_argument("keyed checkpoint has an invalid or duplicate key/slot");
                    // Schema identity alone does not establish assignment
                    // compatibility for a realized polymorphic key. A key that
                    // does not already carry the destination binding is
                    // converted here, before any slot is imported.
                    const Value *key = &image.keys[i];
                    if (key->binding() != key_binding)
                    {
                        if (normalized.empty()) { normalized.reserve(image.keys.size() - i); }
                        key = &normalized.emplace_back(key_binding, key->view());
                    }
                    if (!unique_keys.insert(key).second)
                        throw std::invalid_argument("keyed checkpoint has an invalid or duplicate key/slot");
                }
                for (const auto slot : image.free_slots)
                    if (!claim(slot))
                        throw std::invalid_argument("keyed checkpoint free slots are not the live-slot complement");
            }

            static void checkpoint_validate(const TSDataView &view, const TSCheckpointImage &image, const TSCheckpointContext *)
            {
                const auto &store = storage<TSSSlotStorage>(view.data());
                const bool pending_replacement = image.payload.has_value();
                if (pending_replacement)
                {
                    const auto *marker = image.payload.view().try_as<Bool>();
                    if (marker == nullptr || !*marker ||
                        image.last_modified_time != MIN_DT ||
                        image.keys.empty())
                        throw std::invalid_argument("set checkpoint pending-replacement metadata is invalid");
                }
                validate_keys(view, image, store.keys(), store.key_binding(), pending_replacement);
                if (!image.children.empty() || !image.published.empty() ||
                    image.key_set_last_modified_time != MIN_DT)
                    throw std::invalid_argument("set checkpoint contains dictionary metadata");
            }

            static void checkpoint_restore(const TSDataView &view, const TSCheckpointImage &image, const TSCheckpointContext *)
            {
                auto &store = storage<TSSSlotStorage>(view.mutable_data());
                const bool pending_replacement = image.payload.has_value();
                store.reserve(image.slot_capacity);
                store.keys().prepare_checkpoint_restore(image.slots, image.free_slots);
                for (std::size_t i = 0; i < image.keys.size(); ++i)
                    store.keys().restore_key_at_slot(image.slots[i], image.keys[i].view());
                store.keys().restore_free_slots(image.free_slots);
                store.mutable_tracking().last_modified_time = image.last_modified_time;
                store.reset_delta();
                if (pending_replacement)
                {
                    for (const auto slot : image.slots)
                    {
                        static_cast<void>(store.keys().remove_slot(slot));
                        store.restore_slot_removed(slot, true);
                    }
                    store.set_replacement_pending(true);
                }
            }

            [[nodiscard]] static const TSCheckpointOps &checkpoint_ops() noexcept
            {
                static const TSCheckpointOps ops{
                    [](const TSDataView &, const TSCheckpointContext *) { return true; },
                    checkpoint_capture, checkpoint_validate, checkpoint_restore,
                };
                return ops;
            }

            TSSContext(const TSValueTypeMetaData &schema,
                       const MemoryUtils::StoragePlan &plan,
                       const ValueTypeRef &key_binding,
                       TypeRole role,
                       bool embedded)
            {
                initialise_tss_common(schema, plan, key_binding, true);
                static const detail::TSDataOwnershipOps ownership{
                    .discard_contents = [](const void *, void *memory, DateTime now, bool publish_replacement) {
                        storage<TSSSlotStorage>(memory).discard_contents(now, publish_replacement);
                        return true;
                    },
                    .prepare_retired_clone = [](const void *, const void *src, void *dst, DateTime cycle_time) {
                        storage<TSSSlotStorage>(dst).reset_for_retired_clone(
                            storage<TSSSlotStorage>(src), cycle_time);
                    },
                };
                set_ops.ownership_ops = &ownership;
                set_ops.checkpoint_ops = &checkpoint_ops();
                root_type = TSRoleTypeRef{intern_ts_type(
                    schema, role, plan, set_ops, keyed_root_label(schema.kind, role, embedded))};
                current_delta.bind_set(root_type);
            }
        };

        struct TSDContext final : TSSContextBase<TSDSlotStorage>
        {
            friend struct ts_data_seams::SlotSeamAccess;
            const TSValueTypeMetaData *dict_schema{nullptr};
            TypeRole                  role{TypeRole::Invalid};
            TSDDataOps              dict_ops{};
            TSSDataOps              key_set_ts_ops{};
            TSSContextBase<TSDSlotStorage, true> key_set_context{};
            TSDDataLayout           dict_layout{};
            MapValueOps             value_map_ops{};
            MapValueOps             modified_map_ops{};
            SetValueOps             key_set_value_ops{};
            /** The key set of the modified map: the modified keys ``keys()`` yields. */
            MapKeySetProjection     modified_key_set{modified_map_ops};
            IndexedValueOps          dict_delta_bundle_ops{};
            ValueTypeRef modified_map_binding{nullptr};
            ValueTypeRef live_map_owning_binding{nullptr};
            ValueTypeRef live_key_owning_binding{nullptr};
            ValueTypeRef live_element_owning_binding{nullptr};
            ValueTypeRef key_set_value_binding{nullptr};
            ValueTypeRef modified_key_set_binding{nullptr};
            TSRoleTypeRef          key_set_ts_type{};

            TSDContext(const TSValueTypeMetaData &schema,
                       const MemoryUtils::StoragePlan &plan,
                       const ValueTypeRef &key_binding,
                       TSRoleTypeRef element_type,
                       TypeRole role_,
                       bool embedded,
                       bool composite)
            {
                dict_schema  = &schema;
                dict_storage = true;
                role = role_;
                element_type = intern_tsd_value_projection_type(element_type, role);
                const auto *key_set_schema = TypeRegistry::instance().tss(schema.key_type());
                if (key_set_schema == nullptr)
                {
                    throw std::logic_error("TSD key-set schema is not resolved");
                }
                initialise_tss_common(*key_set_schema, plan, key_binding, false, element_type);
                initialise_tsd(schema, plan, key_binding, element_type);
                root_type = TSRoleTypeRef{intern_ts_type(
                    schema, role, plan, dict_ops, keyed_root_label(schema.kind, role, embedded, composite))};
                current_delta.bind_dict(root_type);
            }

            [[nodiscard]] static const detail::TSDataOwnershipOps &ownership_ops() noexcept
            {
                static const detail::TSDataOwnershipOps ops{
                    // Ordinal 0 is the key set; ordinal n + 1 is slot n, vacant
                    // when the slot is. See TSDataOwnershipOps: O(1) each.
                    .child_count = [](const void *, const void *memory) noexcept {
                        if (memory == nullptr) { return std::size_t{0}; }
                        return storage<TSDSlotStorage>(memory).slot_capacity() + 1;
                    },
                    .child_at = [](const void *context, void *memory, std::size_t index) noexcept {
                        if (context == nullptr || memory == nullptr) return detail::TSDataOwnedChild{};
                        const auto *state = static_cast<const TSDContext *>(context);
                        if (index == 0)
                            return detail::TSDataOwnedChild{
                                .type = state->key_set_ts_type,
                                .data = memory,
                                .attach_parent = false,
                            };
                        auto &store = storage<TSDSlotStorage>(memory);
                        const auto slot = index - 1;
                        if (slot >= store.slot_capacity() || !store.slot_occupied(slot))
                            return detail::TSDataOwnedChild{};
                        return detail::TSDataOwnedChild{
                            .type = state->dict_layout.element_type,
                            .data = store.child_memory_for_write(slot),
                            .parent_child_id = slot,
                            .retained_after_removal = !store.slot_live(slot),
                        };
                    },
                    .child_alive_at = [](const void *, const void *memory, std::size_t slot, DateTime time) noexcept {
                        const auto &store = storage<TSDSlotStorage>(memory);
                        return store.slot_live(slot) ||
                               (store.slot_occupied(slot) && store.structural_delta_current(time) &&
                                !(store.slot_removed(slot) && !store.membership_slot_removed(slot)));
                    },
                    .discard_contents = [](const void *, void *memory, DateTime now, bool publish_replacement) {
                        return storage<TSDSlotStorage>(memory).discard_contents(now, publish_replacement);
                    },
                    .prepare_retired_clone = &prepare_retired_clone,
                    .cancel_child_modified = &tsd_cancel_child_modified,
                };
                return ops;
            }

          private:
            [[nodiscard]] static TSCheckpointContext make_scratch_checkpoint_context() noexcept
            {
                return TSCheckpointContext{
                    .capture_reference = [](const TimeSeriesReference &) -> TSReferenceCheckpointImage {
                        return TSReferenceCheckpointImage{.kind = TSReferenceCheckpointKind::Empty};
                    },
                    .restore_reference = [](const TSDataView &, const TSReferenceCheckpointImage &) {},
                };
            }

            static void prepare_retired_clone(const void *context, const void *src_memory,
                                              void *dst_memory, DateTime cycle_time)
            {
                const auto &self = *static_cast<const TSDContext *>(context);
                const auto &src = storage<TSDSlotStorage>(src_memory);
                auto &dst = storage<TSDSlotStorage>(dst_memory);
                if (cycle_time == MIN_DT || src.delta_time() != cycle_time ||
                    src.tracking().last_modified_time == MIN_DT)
                {
                    return;
                }
                dst.clear_for_retired_clone();

                const auto capacity = src.slot_capacity();
                std::vector<std::size_t> pre_slots;
                std::vector<std::uint8_t> in_pre(capacity, 0);
                for (std::size_t slot = 0; slot < capacity; ++slot)
                {
                    if (src.slot_occupied(slot) &&
                        ((src.slot_live(slot) && src.slot_value_published(slot) && !src.slot_added(slot)) ||
                         src.slot_removed(slot)))
                    {
                        pre_slots.push_back(slot);
                        in_pre[slot] = 1;
                    }
                }
                const auto pre_free = complement_free_slots(capacity, src.keys(), in_pre);
                dst.reserve(capacity);
                dst.keys().prepare_checkpoint_restore(pre_slots, pre_free);
                auto scratch_context = make_scratch_checkpoint_context();
                for (const auto slot : pre_slots)
                {
                    dst.keys().restore_key_at_slot(slot, ValueView{src.key_binding(), src.key_at_slot(slot)});
                    const TSDataView src_child{self.dict_layout.element_type, src.child_at_slot(slot)};
                    TSDataView dst_child{self.dict_layout.element_type, dst.child_memory_for_write(slot)};
                    detail::attach_owned_ts_data_parent(
                        dst_child.borrowed_ref(), TSDataView{self.root_type, dst_memory}, slot);
                    const auto child_raw = capture_ts_checkpoint(src_child, &scratch_context);
                    ts_checkpoint_detail::restore_validated(dst_child, child_raw, &scratch_context);
                    detail::prepare_retired_clone(src_child, dst_child, cycle_time);
                    dst.restore_slot_published(slot, true);
                }
                dst.keys().restore_free_slots(pre_free);
                const auto stamp = pre_slots.empty() ? MIN_DT : cycle_time;
                dst.mutable_tracking().last_modified_time = stamp;
                dst.mutable_key_set_tracking().last_modified_time = stamp;
                dst.reset_delta();
            }

            [[nodiscard]] static bool checkpoint_eligible(const TSDataView &view, const TSCheckpointContext *context)
            {
                const auto &self = *static_cast<const TSDContext *>(view.ops().context);
                TSData prototype{self.dict_layout.element_type};
                return ts_checkpoint_eligible(prototype.view(), context);
            }

            [[nodiscard]] static TSCheckpointImage capture_retired_child_checkpoint(
                const TSDataView &child_view, DateTime retired_time, bool publish_replacement)
            {
                auto scratch_context = make_scratch_checkpoint_context();
                const auto raw = capture_ts_checkpoint(child_view, &scratch_context);
                TSData scratch{child_view.type_ref()};
                ts_checkpoint_detail::restore_validated(scratch.view(), raw, &scratch_context);
                const auto now = retired_time != MIN_DT
                                     ? retired_time
                                     : (raw.last_modified_time != MIN_DT ? raw.last_modified_time : MIN_ST);
                detail::prepare_retired_clone(child_view, scratch.view(), now);
                detail::invalidate_replaced_value(scratch.view(), now, publish_replacement);
                return capture_ts_checkpoint(scratch.view(), &scratch_context);
            }

            [[nodiscard]] static TSCheckpointImage checkpoint_capture(const TSDataView &view, const TSCheckpointContext *context)
            {
                const auto &self = *static_cast<const TSDContext *>(view.ops().context);
                const auto &store = storage<TSDSlotStorage>(view.data());
                TSCheckpointImage image;
                image.schema = view.schema();
                image.last_modified_time = view.last_modified_time();
                image.key_set_last_modified_time = store.key_set_tracking().last_modified_time;
                image.slot_capacity = store.slot_capacity();
                if (store.has_pending_replacement() && store.keys().has_pending_erase())
                {
                    image.payload = Value{true};
                    const auto free = store.keys().free_slots();
                    image.free_slots.assign(free.begin(), free.end());
                    const auto count = store.keys().pending_erase_count();
                    image.slots.reserve(count);
                    image.keys.reserve(count);
                    image.children.reserve(count);
                    image.published.reserve(count);
                    for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                    {
                        if (!store.keys().slot_pending_erase(slot)) { continue; }
                        image.slots.push_back(slot);
                        image.keys.emplace_back(store.key_binding(), store.key_at_slot(slot));
                        const TSDataView child_view{self.dict_layout.element_type, store.child_at_slot(slot)};
                        auto child = store.slot_value_published(slot)
                                         ? capture_retired_child_checkpoint(child_view, store.delta_time(), store.slot_removed(slot))
                                         : capture_ts_checkpoint(child_view, context);
                        image.children.push_back(std::move(child));
                        image.published.push_back(store.slot_removed(slot));
                    }
                    return image;
                }
                image.free_slots = store.keys().checkpoint_free_slots();
                image.slots.reserve(store.size());
                image.keys.reserve(store.size());
                image.children.reserve(store.size());
                for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                {
                    if (!store.slot_live(slot)) { continue; }
                    image.slots.push_back(slot);
                    image.keys.emplace_back(store.key_binding(), store.key_at_slot(slot));
                    image.children.push_back(capture_ts_checkpoint(
                        TSDataView{self.dict_layout.element_type, store.child_at_slot(slot)}, context));
                    image.published.push_back(store.slot_value_published(slot));
                }
                return image;
            }

            static void checkpoint_validate(const TSDataView &view, const TSCheckpointImage &image, const TSCheckpointContext *context)
            {
                const auto &self = *static_cast<const TSDContext *>(view.ops().context);
                const auto &store = storage<TSDSlotStorage>(view.data());
                const bool pending_replacement = image.payload.has_value();
                if (pending_replacement)
                {
                    const auto *marker = image.payload.view().try_as<Bool>();
                    if (marker == nullptr || !*marker ||
                        image.last_modified_time != MIN_DT ||
                        image.key_set_last_modified_time != MIN_DT ||
                        image.keys.empty())
                        throw std::invalid_argument("dictionary checkpoint pending-replacement metadata is invalid");
                }
                TSSContext::validate_keys(view, image, store.keys(), store.key_binding(), pending_replacement);
                if (image.children.size() != image.keys.size() || image.published.size() != image.keys.size() ||
                    (image.last_modified_time != MIN_DT &&
                     image.key_set_last_modified_time > image.last_modified_time))
                    throw std::invalid_argument("dictionary checkpoint shape or timestamp mismatch");
                if (pending_replacement &&
                    std::none_of(image.published.begin(), image.published.end(), [](bool v) { return v; }))
                    throw std::invalid_argument("dictionary checkpoint pending-replacement requires a retired published key");
                // Validation never writes, so one fresh element stands in for
                // every child.
                TSData prototype{self.dict_layout.element_type};
                for (std::size_t i = 0; i < image.children.size(); ++i)
                {
                    const auto &child = image.children[i];
                    if (child.last_modified_time > image.last_modified_time)
                        throw std::invalid_argument("dictionary checkpoint child timestamp exceeds its parent");
                    if (child.last_modified_time != MIN_DT && !image.published[i])
                        throw std::invalid_argument("dictionary checkpoint has an unpublished valid child");
                    validate_ts_checkpoint(prototype.view(), child, context);
                }
            }

            static void checkpoint_restore(const TSDataView &view, const TSCheckpointImage &image, const TSCheckpointContext *context)
            {
                const auto &self = *static_cast<const TSDContext *>(view.ops().context);
                auto &store = storage<TSDSlotStorage>(view.mutable_data());
                const bool pending_replacement = image.payload.has_value();
                store.reserve(image.slot_capacity);
                store.keys().prepare_checkpoint_restore(image.slots, image.free_slots);
                for (std::size_t i = 0; i < image.keys.size(); ++i)
                {
                    const auto slot = image.slots[i];
                    store.keys().restore_key_at_slot(slot, image.keys[i].view());
                    TSDataView child{self.dict_layout.element_type, store.child_memory_for_write(slot)};
                    detail::attach_owned_ts_data_parent(child.borrowed_ref(), view, slot);
                    ts_checkpoint_detail::restore_validated(child, image.children[i], context);
                    if (!pending_replacement) { store.restore_slot_published(slot, image.published[i]); }
                }
                store.keys().restore_free_slots(image.free_slots);
                store.mutable_tracking().last_modified_time = image.last_modified_time;
                store.mutable_key_set_tracking().last_modified_time = image.key_set_last_modified_time;
                store.reset_delta();
                if (pending_replacement)
                {
                    for (std::size_t i = 0; i < image.keys.size(); ++i)
                    {
                        const auto slot = image.slots[i];
                        static_cast<void>(store.keys().remove_slot(slot));
                        store.restore_slot_removed(slot, image.published[i]);
                    }
                    store.set_replacement_pending(true);
                }
            }

            [[nodiscard]] static const TSCheckpointOps &checkpoint_ops() noexcept
            {
                static const TSCheckpointOps ops{
                    checkpoint_eligible, checkpoint_capture, checkpoint_validate, checkpoint_restore,
                };
                return ops;
            }

            void initialise_tsd(const TSValueTypeMetaData &schema_,
                                const MemoryUtils::StoragePlan &plan_,
                                const ValueTypeRef &key_binding,
                                TSRoleTypeRef element_type)
            {
                const auto &element_ops = element_type.ops_ref();
                const auto *element_layout = element_ops.layout_impl(element_ops.context);
                if (element_layout == nullptr)
                {
                    throw std::logic_error("TSD element layout is not resolved");
                }

                dict_layout.key_binding           = key_binding;
                dict_layout.element_type          = element_type;
                dict_layout.element_layout        = element_layout;
                dict_layout.element_value_binding = element_layout->value_binding;
                live_element_owning_binding = value_owning_type(element_layout->value_binding);
                dict_layout.element_delta_binding = element_layout->delta_binding;
                dict_layout.tracking_offset       = 0;

                configure_map_value_ops();
                configure_modified_map_ops();
                configure_tsd_ops();
                bind_tsd_surfaces(schema_, plan_);
            }

            [[nodiscard]] static const TSDataTracking *tsd_key_set_tracking(const void *,
                                                                             const void *memory) noexcept
            {
                return &storage<TSDSlotStorage>(memory).key_set_tracking();
            }

            [[nodiscard]] static TSDataTracking *tsd_key_set_mutable_tracking(const void *, void *memory) noexcept
            {
                return &storage<TSDSlotStorage>(memory).mutable_key_set_tracking();
            }

            /** The key set lives and dies with its dictionary (TS-23): its lifetime
                walk continues from the dictionary's parent link. */
            [[nodiscard]] static TSParentLink tsd_key_set_lifetime_parent(const void *, const void *memory) noexcept
            {
                return storage<TSDSlotStorage>(memory).tracking().parent;
            }

            [[nodiscard]] static bool tsd_key_set_has_current_value(const void *, const void *memory) noexcept
            {
                return storage<TSDSlotStorage>(memory).key_set_tracking().last_modified_time != MIN_DT;
            }

            void configure_tsd_ops()
            {
                dict_ops = TSDDataOps{};
                TSSDataOps &set_part = dict_ops;
                set_part = set_ops;
                TSDataOps &base_ops = dict_ops;
                base_ops.kind = TSTypeKind::TSD;
                base_ops.context = this;
                base_ops.allows_mutation = true;
                base_ops.ownership_ops = &ownership_ops();
                base_ops.layout_impl = &tsd_layout;
                base_ops.tracking_impl = &tsd_tracking;
                base_ops.mutable_tracking_impl = &tsd_mutable_tracking;
                base_ops.has_current_value_impl = &tsd_has_current_value;
                base_ops.all_valid_impl = &tsd_all_valid;
                base_ops.dynamic_storage_metrics_impl = &tsd_dynamic_storage_metrics;
                base_ops.value_memory_impl = &tsd_value_memory;
                base_ops.mutable_value_memory_impl = &tsd_mutable_value_memory;
                base_ops.delta_memory_impl = &tsd_delta_memory;
                base_ops.mutable_delta_memory_impl = &tsd_mutable_delta_memory;
                base_ops.record_child_modified_impl = &tsd_record_child_modified;
                base_ops.copy_value_from_impl = &tsd_copy_value_from;
                // The inherited TSS move operates on key-set storage only.
                // Whole-map moves require the mutation view and cannot be
                // used to relocate a dictionary embedded in another slot.
                base_ops.move_value_from_impl = &ts_data_detail::missing_move_value_from;
                base_ops.current_state_ops =
                    &ts_current_state_detail::current_state_ops_for(*dict_schema);
                base_ops.checkpoint_ops = &checkpoint_ops();
                base_ops.empty_delta_impl = &ts_data_detail::empty_delta_tsd;
                base_ops.capture_delta_impl = &ts_data_detail::capture_delta_tsd;
                base_ops.delta_has_effect_impl = &ts_data_detail::delta_has_effect_tsd;
                base_ops.apply_delta_impl = &ts_data_detail::apply_delta_tsd;
                base_ops.clear_collection_impl = &ts_data_detail::clear_tsd_collection;
                base_ops.python_family        = PythonTSDataFamily::dict;
                base_ops.from_python_impl     = &python_ops_detail::forwarder<&PythonOps::TSData::tsd_from_python>::call;
                base_ops.to_python_impl       = &python_ops_detail::forwarder<&PythonOps::TSData::tsd_to_python>::call;
                base_ops.delta_to_python_impl = &python_ops_detail::forwarder<&PythonOps::TSData::tsd_delta_to_python>::call;
                base_ops.value_as_delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::tsd_value_as_delta_to_python>::call;
                base_ops.moved_delta_to_python_impl =
                    &python_ops_detail::forwarder<&PythonOps::TSData::moved_dict_delta_to_python>::call;

                dict_ops.structural_delta_current_impl = &tsd_structural_delta_current;
                dict_ops.child_at_slot_impl = &tsd_child_at_slot;
                dict_ops.slot_modified_impl = &tsd_slot_modified;
                dict_ops.next_modified_slot_impl = &tsd_next_modified_slot;
                dict_ops.membership_slot_added_impl = &tsd_membership_slot_added;
                dict_ops.membership_slot_removed_impl = &tsd_membership_slot_removed;
                dict_ops.next_membership_added_slot_impl = &tsd_next_membership_added_slot;
                dict_ops.next_membership_removed_slot_impl = &tsd_next_membership_removed_slot;
                dict_ops.make_ts_values_range_impl = &tsd_ts_values_range;
                dict_ops.make_valid_keys_range_impl = &tsd_valid_keys_range;
                dict_ops.make_valid_ts_values_range_impl = &tsd_valid_ts_values_range;
                dict_ops.make_modified_keys_range_impl = &tsd_modified_keys_range;
                dict_ops.make_modified_ts_values_range_impl = &tsd_modified_ts_values_range;
                dict_ops.make_added_ts_values_range_impl = &tsd_added_ts_values_range;
                dict_ops.make_removed_ts_values_range_impl = &tsd_removed_ts_values_range;
                dict_ops.make_ts_kv_range_impl = &tsd_ts_kv_range;
                dict_ops.make_valid_ts_kv_range_impl = &tsd_valid_ts_kv_range;
                dict_ops.make_modified_ts_kv_range_impl = &tsd_modified_ts_kv_range;
                dict_ops.make_added_ts_kv_range_impl = &tsd_added_ts_kv_range;
                dict_ops.make_removed_ts_kv_range_impl = &tsd_removed_ts_kv_range;
            }

            void configure_map_value_ops()
            {
                value_map_ops = map_ops_for_surface<SlotMapSurface::Live>();
                value_map_ops.dynamic_storage_metrics_impl = &tsd_dynamic_storage_metrics;
                value_map_ops.owning_type_impl      = &live_map_owner;
                value_map_ops.copy_construct_view_impl = &map_copy_construct_view<SlotMapSurface::Live>;
                value_map_ops.copy_assign_view_impl    = &map_copy_assign_view<SlotMapSurface::Live>;

                key_set_value_ops = SetValueOps{
                    {{ValueOpsKind::Set, this, false, &map_key_set_hash, &map_key_set_equals, &map_key_set_compare,
                      &map_key_set_to_string
                      ,
                      &python_ops_detail::forwarder<&PythonOps::TSData::tsd_map_key_set_to_python>::call
                     },
                     &map_live_size,
                     &map_key_at_index,
                     &map_key_binding,
                     &map_keys_range,
                     nullptr},
                    &map_contains_key,
                };
                key_set_value_ops.dynamic_storage_metrics_impl = &tss_dynamic_storage_metrics;
                key_set_value_ops.owning_type_impl      = &canonical_value_binding;
                key_set_value_ops.copy_construct_view_impl = &set_copy_construct_view<SlotSetSurface::Live>;
                key_set_value_ops.copy_assign_view_impl    = &set_copy_assign_view<SlotSetSurface::Live>;
            }

            void configure_modified_map_ops()
            {
                modified_map_ops = map_ops_for_surface<SlotMapSurface::Modified>();
                modified_map_ops.owning_type_impl      = &canonical_value_binding;
                modified_map_ops.copy_construct_view_impl = &map_copy_construct_view<SlotMapSurface::Modified>;
                modified_map_ops.copy_assign_view_impl    = &map_copy_assign_view<SlotMapSurface::Modified>;

                dict_delta_bundle_ops = IndexedValueOps{
                    {ValueOpsKind::Indexed, this, false, &dict_delta_hash, &dict_delta_equals, &dict_delta_compare,
                     &dict_delta_to_string
                     ,
                     &python_ops_detail::forwarder<&PythonOps::TSData::tsd_dict_delta_to_python>::call
                    },
                    &dict_delta_size,
                    &dict_delta_element_at,
                    &dict_delta_element_binding,
                    &dict_delta_make_range,
                    nullptr,
                };
                dict_delta_bundle_ops.owning_type_impl      = &canonical_value_binding;
                dict_delta_bundle_ops.copy_construct_view_impl = &dict_delta_copy_construct_view;
                dict_delta_bundle_ops.copy_assign_view_impl    = &dict_delta_copy_assign_view;
            }

            void bind_tsd_surfaces(const TSValueTypeMetaData &schema_, const MemoryUtils::StoragePlan &plan_)
            {
                const auto *value_schema = schema_.value_schema;
                const auto *delta_schema = schema_.delta_value_schema;
                if (value_schema == nullptr || delta_schema == nullptr)
                {
                    throw std::logic_error("TSD schemas are not populated");
                }
                const auto key_binding = dict_layout.key_binding;
                live_key_owning_binding = value_owning_type(key_binding);
                live_map_owning_binding = compact_map_type(live_key_owning_binding, live_element_owning_binding);
                const auto element_type = dict_layout.element_type;
                const TSDSlotStorage sample{key_binding, element_type};
                const auto &keys = sample.keys();
                const auto &values = sample.debug_values();
                const StableSlotDebugView key_slots = keys.debug_slot_view();
                const StableSlotDebugView value_slots = values.debug_slot_view();
                auto debug_layout = tss_value_debug_layout(sample, key_binding);
                DebugDynamicFlags flags = DebugDynamicFlags::DataIsIndirect |
                                          DebugDynamicFlags::KeyDataIsIndirect |
                                          DebugDynamicFlags::DataIsPointerTable |
                                          DebugDynamicFlags::KeyDataIsPointerTable |
                                          DebugDynamicFlags::HasSlotState |
                                          DebugDynamicFlags::SlotIndexIsIndirect |
                                          DebugDynamicFlags::SlotSizeIsIndirect;
                if (value_slots.pointers_tagged) { flags = flags | DebugDynamicFlags::DataPointersAreTagged; }
                if (key_slots.pointers_tagged) { flags = flags | DebugDynamicFlags::KeyPointersAreTagged; }
                if (key_slots.state_tagged) { flags = flags | DebugDynamicFlags::SlotStateIsTaggedPointer; }
                debug_layout.flags = flags;
                debug_layout.key_auxiliary_offset =
                    static_cast<std::uint32_t>(key_slots.pointer_table_offset);
                debug_layout.size_offset = key_slots.slot_count_offset;
                debug_layout.data_offset = debug_address_offset(sample, value_slots.implementation_pointer);
                debug_layout.stride = element_type.checked_plan().layout.size;
                debug_layout.key_data_offset = debug_address_offset(sample, key_slots.implementation_pointer);
                debug_layout.key_stride = key_binding.checked_plan().layout.size;
                debug_layout.state_offset = key_slots.state_offset;
                debug_layout.auxiliary_offset = value_slots.pointer_table_offset;
                const auto &debug = intern_dynamic_debug_descriptor(
                    value_schema->header, plan_, DebugLayoutKind::KeyedSlots,
                    key_binding.record(), dict_layout.element_value_binding.record(), debug_layout,
                    &value_map_ops);
                dict_layout.value_binding = intern_value_type(*value_schema, plan_, value_map_ops, &debug);
                dict_layout.tracking_offset = debug_offset(sample, sample.tracking());

                if (delta_schema->value_kind() != ValueTypeKind::Bundle || delta_schema->field_count != 2)
                {
                    throw std::logic_error("TSD delta schema must be Bundle{removed, modified}");
                }
                removed_set_binding = intern_value_type(*delta_schema->fields[0].type, plan_, removed_set_ops);
                modified_map_binding = intern_value_type(*delta_schema->fields[1].type, plan_, modified_map_ops);
                added_set_binding = intern_value_type(*TypeRegistry::instance().set(schema_.key_type()),
                                                              plan_, added_set_ops);
                dict_layout.delta_binding = intern_value_type(*delta_schema, plan_, dict_delta_bundle_ops);
                dict_layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(schema_);

                key_set_value_binding = intern_value_type(*TypeRegistry::instance().set(schema_.key_type()),
                                                                  plan_, key_set_value_ops);
                set_layout.value_binding = key_set_value_binding;
                modified_key_set_binding = intern_value_type(*TypeRegistry::instance().set(schema_.key_type()),
                                                             plan_, modified_key_set.set_ops());

                // The key-set projection carries DEDICATED tracking: its
                // ``modified`` reports actual membership changes only, not the
                // dictionary's value ticks (subscriptions stay on the shared
                // root set, so notification wiring is unchanged).
                // Key membership and child value publication have independent deltas.
                // Keep the key-set's erased value/delta context separate from the
                // dictionary's publication surfaces over the same slot storage.
                const auto *key_set_schema = TypeRegistry::instance().tss(schema_.key_type());
                key_set_context.dict_storage = true;
                key_set_context.membership_surface = true;
                key_set_context.initialise_tss_common(*key_set_schema, plan_, key_binding, false, element_type);
                key_set_ts_ops = key_set_context.set_ops;
                // The projection is STRICTLY read-only: it reports the
                // owner's mutations (dedicated tracking + observers) but can
                // never perform one. strip_to_read_only is the single place
                // that enumerates the family's mutators.
                strip_to_read_only(key_set_ts_ops);
                key_set_ts_ops.tracking_impl          = &tsd_key_set_tracking;
                key_set_ts_ops.mutable_tracking_impl  = &tsd_key_set_mutable_tracking;  // subscriptions only
                // Owns nothing; only names the dictionary's parent as its lifetime parent.
                static const detail::TSDataOwnershipOps key_set_ownership{
                    .lifetime_parent = &tsd_key_set_lifetime_parent,
                };
                key_set_ts_ops.ownership_ops          = &key_set_ownership;
                key_set_ts_ops.has_current_value_impl = &tsd_key_set_has_current_value;
                // The key-set projection captures as a TSS: its layout records
                // the key set's own canonical delta, not the dictionary's.
                set_layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*key_set_schema);
                const auto role_label = ts_labels::tsd_key_set_label(role);
                key_set_ts_type = TSRoleTypeRef{intern_ts_type(
                    *key_set_schema, role, plan_, key_set_ts_ops, role_label)};
                key_set_context.current_delta.bind_set(key_set_ts_type);
                dict_layout.key_set_type = key_set_ts_type;
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] MapValueOps map_ops_for_surface()
            {
                return MapValueOps{
                    {{ValueOpsKind::Map, this, false, &map_hash<Surface>, &map_equals<Surface>,
                      &map_compare<Surface>,
                      &map_to_string<Surface>
                      ,
                      Surface == SlotMapSurface::Live ? &python_ops_detail::forwarder<&PythonOps::TSData::tsd_map_live_to_python>::call
                                                      : &python_ops_detail::forwarder<&PythonOps::TSData::tsd_map_modified_to_python>::call
                     },
                     &map_size<Surface>,
                     &map_key_at_index<Surface>,
                     &map_key_binding,
                     &map_keys_range<Surface>,
                     nullptr},
                    &map_contains<Surface>,
                    &map_value_at<Surface>,
                    &map_value_at_index<Surface>,
                    &map_value_binding<Surface>,
                    &map_keys_range<Surface>,
                    &map_values_range<Surface>,
                    &map_kv_range<Surface>,
                    &map_key_set<Surface>,
                };
            }

            [[nodiscard]] static const TSDContext *ctxd(const void *context) noexcept
            {
                return static_cast<const TSDContext *>(context);
            }

            [[nodiscard]] static ValueTypeRef live_map_owner(const void *context, ValueTypeRef)
            {
                return ctxd(context)->live_map_owning_binding;
            }

            template <SlotMapSurface Surface>
            static void map_copy_construct_view(const void *context,
                                                const ValueTypeRef &binding,
                                                void *dst,
                                                const void *memory)
            {
                auto storage = build_map_storage<Surface>(context, binding, memory);
                std::construct_at(static_cast<MapStorage *>(dst), std::move(storage));
            }

            template <SlotMapSurface Surface>
            static void map_copy_assign_view(const void *context,
                                             const ValueTypeRef &binding,
                                             void *dst,
                                             const void *memory)
            {
                *static_cast<MapStorage *>(dst) = build_map_storage<Surface>(context, binding, memory);
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static MapStorage build_map_storage(const void *context,
                                                              const ValueTypeRef &binding,
                                                              const void *memory)
            {
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Map)
                {
                    throw std::logic_error("TSD map copy requires a canonical map binding");
                }

                const auto key_binding = Surface == SlotMapSurface::Live
                    ? ctxd(context)->live_key_owning_binding
                    : value_type_for_active_realization(binding.schema()->key_type);
                const auto value_binding = Surface == SlotMapSurface::Live
                    ? ctxd(context)->live_element_owning_binding
                    : value_type_for_active_realization(binding.schema()->element_type);
                if (!key_binding)
                {
                    throw std::logic_error("TSD map copy key binding is not resolved");
                }
                if (value_binding == nullptr ||
                    value_binding.schema() != binding.schema()->element_type)
                {
                    throw std::logic_error("TSD map copy value binding is not resolved");
                }

                MapBuilder builder{key_binding, value_binding};
                for (const auto [key, value] : map_kv_range<Surface>(context, memory))
                {
                    auto owned_key = materialize_value(key_binding, key);
                    if (!value.has_value())
                    {
                        builder.set_item_unset(owned_key.data());
                        continue;
                    }
                    auto owned_value = materialize_value(value_binding, value);
                    builder.set_item_copy(owned_key.data(), owned_value.data());
                }
                return builder.build_storage();
            }

            static void dict_delta_copy_construct_view(const void *context,
                                                       const ValueTypeRef &binding,
                                                       void *dst,
                                                       const void *memory)
            {
                const auto &plan = binding.checked_plan();
                plan.default_construct(dst);
                auto rollback = make_scope_exit([&]() noexcept { plan.destroy(dst); });
                dict_delta_copy_assign_view(context, binding, dst, memory);
                rollback.release();
            }

            static void dict_delta_copy_assign_view(const void *context,
                                                    const ValueTypeRef &binding,
                                                    void *dst,
                                                    const void *memory)
            {
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Bundle ||
                    binding.schema()->field_count != 2)
                {
                    throw std::logic_error("TSD delta copy requires canonical Bundle{removed, modified}");
                }

                const auto &plan = binding.checked_plan();
                if (!plan.is_composite() || plan.component_count() < 2)
                {
                    throw std::logic_error("TSD delta copy requires a two-field structured plan");
                }

                copy_projected_bundle_fields(
                    binding, dst, 2,
                    [&](std::size_t index) {
                        return dict_delta_element_binding(context, memory, index);
                    },
                    [&](std::size_t index) {
                        return dict_delta_element_at(context, memory, index);
                    });
            }

          public:
            [[nodiscard]] static const TSDataLayout *tsd_layout(const void *context) noexcept
            {
                return &ctxd(context)->dict_layout;
            }

            [[nodiscard]] static const TSDataTracking *tsd_tracking(const void *, const void *memory) noexcept
            {
                return &storage<TSDSlotStorage>(memory).tracking();
            }

            [[nodiscard]] static TSDataTracking *tsd_mutable_tracking(const void *, void *memory) noexcept
            {
                return &storage<TSDSlotStorage>(memory).mutable_tracking();
            }

            [[nodiscard]] static bool tsd_has_current_value(const void *, const void *memory) noexcept
            {
                return storage<TSDSlotStorage>(memory).tracking().last_modified_time != MIN_DT;
            }

            // Membership does not imply child validity: a live slot may be
            // uninitialized or invalidated. Inspect only immediate children.
            [[nodiscard]] static bool tsd_all_valid(const void *context, const void *memory)
            {
                if (!tsd_has_current_value(context, memory)) { return false; }
                const auto &store = storage<TSDSlotStorage>(memory);
                for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                {
                    if (store.keys().slot_live(slot) && !store.child_has_current_value(slot)) { return false; }
                }
                return true;
            }

            [[nodiscard]] static const void *tsd_value_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *tsd_mutable_value_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static const void *tsd_delta_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *tsd_mutable_delta_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            static void tsd_record_child_modified(const void *, void *memory, std::size_t child_id,
                                                  DateTime modified_time)
            {
                storage<TSDSlotStorage>(memory).record_child_modified(child_id, modified_time);
            }

            [[nodiscard]] static bool tsd_cancel_child_modified(const void *, void *memory, std::size_t child_id,
                                                                DateTime modified_time)
            {
                return storage<TSDSlotStorage>(memory).cancel_child_modified(child_id, modified_time);
            }

            [[nodiscard]] static bool tsd_structural_delta_current(const void *, const void *memory,
                                                                    DateTime evaluation_time) noexcept
            {
                return storage<TSDSlotStorage>(memory).structural_delta_current(evaluation_time);
            }

            [[nodiscard]] static bool tsd_copy_value_from(const void *context, void *memory, const ValueView &source,
                                                          DateTime modified_time)
            {
                (void)context;
                (void)memory;
                (void)source;
                (void)modified_time;
                throw std::logic_error(
                    "TSD copy_value_from must be performed through TSDDataMutationView so child notifications use TSParentLink");
            }


            [[nodiscard]] static const void *tsd_child_at_slot(const void *, const void *memory, std::size_t slot)
            {
                return storage<TSDSlotStorage>(memory).child_at_slot(slot);
            }

            [[nodiscard]] static DynamicStorageMetrics tsd_dynamic_storage_metrics(
                const void *, const void *memory) noexcept
            {
                return storage<TSDSlotStorage>(memory).dynamic_storage_metrics();
            }

            [[nodiscard]] static bool tsd_slot_modified(const void *, const void *memory, std::size_t slot)
            {
                return storage<TSDSlotStorage>(memory).slot_modified(slot);
            }

            [[nodiscard]] static bool tsd_membership_slot_added(const void *, const void *memory, std::size_t slot)
            { return storage<TSDSlotStorage>(memory).membership_slot_added(slot); }
            [[nodiscard]] static bool tsd_membership_slot_removed(const void *, const void *memory, std::size_t slot)
            { return storage<TSDSlotStorage>(memory).membership_slot_removed(slot); }
            [[nodiscard]] static std::size_t tsd_next_membership_added_slot(const void *, const void *memory, std::size_t previous)
            { return storage<TSDSlotStorage>(memory).next_membership_added_slot(previous); }
            [[nodiscard]] static std::size_t tsd_next_membership_removed_slot(const void *, const void *memory, std::size_t previous)
            { return storage<TSDSlotStorage>(memory).next_membership_removed_slot(previous); }

            [[nodiscard]] static std::size_t tsd_next_modified_slot(const void *, const void *memory,
                                                                    std::size_t previous, std::size_t limit)
            {
                return storage<TSDSlotStorage>(memory).next_modified_slot(previous, limit);
            }

            [[nodiscard]] static bool live_slot_predicate(const void *, const void *memory, std::size_t slot)
            {
                return storage<TSDSlotStorage>(memory).slot_live(slot);
            }

            [[nodiscard]] static bool valid_slot_predicate(const void *, const void *memory, std::size_t slot)
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                return store.slot_live(slot) && store.child_has_current_value(slot);
            }

            [[nodiscard]] static bool modified_slot_predicate(const void *, const void *memory, std::size_t slot)
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                return store.slot_live(slot) && store.slot_modified(slot);
            }

            [[nodiscard]] static bool added_slot_predicate(const void *, const void *memory, std::size_t slot)
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                return store.slot_occupied(slot) && store.slot_added(slot);
            }

            [[nodiscard]] static bool removed_slot_predicate(const void *, const void *memory, std::size_t slot)
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                return store.slot_occupied(slot) && store.slot_removed(slot);
            }

            [[nodiscard]] static ValueView ts_key_projector(const void *context, const void *memory,
                                                            std::size_t slot)
            {
                const auto *state = ctxd(context);
                return ValueView{state->dict_layout.key_binding, storage<TSDSlotStorage>(memory).key_at_slot(slot)};
            }

            [[nodiscard]] static TSDataView ts_value_projector(const void *context, const void *memory,
                                                               std::size_t slot)
            {
                const auto *state = ctxd(context);
                return TSDataView{state->dict_layout.element_type,
                                  storage<TSDSlotStorage>(memory).child_at_slot(slot)};
            }

            [[nodiscard]] static std::pair<ValueView, TSDataView> ts_kv_projector(const void *context,
                                                                                  const void *memory,
                                                                                  std::size_t slot)
            {
                const auto *state = ctxd(context);
                const auto &store = storage<TSDSlotStorage>(memory);
                return {ValueView{state->dict_layout.key_binding, store.key_at_slot(slot)},
                        TSDataView{state->dict_layout.element_type, store.child_at_slot(slot)}};
            }

            [[nodiscard]] static Range<TSDataView> tsd_ts_values_range(const void *context, const void *memory)
            {
                return Range<TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &live_slot_predicate,
                    .projector = &ts_value_projector,
                };
            }

            [[nodiscard]] static Range<ValueView> tsd_valid_keys_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &valid_slot_predicate,
                    .projector = &ts_key_projector,
                };
            }

            [[nodiscard]] static Range<TSDataView> tsd_valid_ts_values_range(const void *context,
                                                                             const void *memory)
            {
                return Range<TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &valid_slot_predicate,
                    .projector = &ts_value_projector,
                };
            }

            [[nodiscard]] static KeyValueRange<ValueView, TSDataView> tsd_ts_kv_range(const void *context,
                                                                                      const void *memory)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &live_slot_predicate,
                    .projector = &ts_kv_projector,
                };
            }

            [[nodiscard]] static KeyValueRange<ValueView, TSDataView> tsd_valid_ts_kv_range(const void *context,
                                                                                            const void *memory)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &valid_slot_predicate,
                    .projector = &ts_kv_projector,
                };
            }

            [[nodiscard]] static Range<ValueView> tsd_modified_keys_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &modified_slot_predicate,
                    .projector = &ts_key_projector,
                };
            }

            [[nodiscard]] static Range<TSDataView> tsd_modified_ts_values_range(const void *context,
                                                                                const void *memory)
            {
                return Range<TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &modified_slot_predicate,
                    .projector = &ts_value_projector,
                };
            }

            [[nodiscard]] static KeyValueRange<ValueView, TSDataView> tsd_modified_ts_kv_range(const void *context,
                                                                                               const void *memory)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &modified_slot_predicate,
                    .projector = &ts_kv_projector,
                };
            }

            [[nodiscard]] static Range<TSDataView> tsd_added_ts_values_range(const void *context, const void *memory)
            {
                return Range<TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &tsd_membership_slot_added,
                    .projector = &ts_value_projector,
                };
            }

            [[nodiscard]] static Range<TSDataView> tsd_removed_ts_values_range(const void *context, const void *memory)
            {
                return Range<TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &tsd_membership_slot_removed,
                    .projector = &ts_value_projector,
                };
            }

            [[nodiscard]] static KeyValueRange<ValueView, TSDataView> tsd_added_ts_kv_range(const void *context,
                                                                                            const void *memory)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &tsd_membership_slot_added,
                    .projector = &ts_kv_projector,
                };
            }

            [[nodiscard]] static KeyValueRange<ValueView, TSDataView> tsd_removed_ts_kv_range(const void *context,
                                                                                              const void *memory)
            {
                return KeyValueRange<ValueView, TSDataView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &tsd_membership_slot_removed,
                    .projector = &ts_kv_projector,
                };
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static bool map_slot_in_surface(const TSDSlotStorage &store, std::size_t slot) noexcept
            {
                if constexpr (Surface == SlotMapSurface::Live) { return store.slot_live(slot); }
                if (!store.slot_live(slot) || !store.slot_modified(slot)) { return false; }
                if (store.element_type().ops_ref().kind != TSTypeKind::TSW) { return true; }
                return detail::dictionary_child_has_public_delta(
                    TSDataView{store.element_type(), store.child_at_slot(slot)}, store.tracking().last_modified_time);
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static std::size_t map_size(const void *, const void *memory) noexcept
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                if constexpr (Surface == SlotMapSurface::Live) { return store.size(); }
                std::size_t count = 0;
                for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                {
                    if (map_slot_in_surface<Surface>(store, slot)) { ++count; }
                }
                return count;
            }

            [[nodiscard]] static std::size_t map_live_size(const void *context, const void *memory) noexcept
            {
                return map_size<SlotMapSurface::Live>(context, memory);
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static std::size_t nth_map_slot(const void *memory, std::size_t index)
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                std::size_t seen = 0;
                for (std::size_t slot = 0; slot < store.slot_capacity(); ++slot)
                {
                    if (!map_slot_in_surface<Surface>(store, slot)) { continue; }
                    if (seen++ == index) { return slot; }
                }
                throw std::out_of_range("slot map index out of range");
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static const void *map_key_at_index(const void *, const void *memory, std::size_t index)
            {
                return storage<TSDSlotStorage>(memory).key_at_slot(nth_map_slot<Surface>(memory, index));
            }

            [[nodiscard]] static const void *map_key_at_index(const void *context, const void *memory,
                                                              std::size_t index)
            {
                return map_key_at_index<SlotMapSurface::Live>(context, memory, index);
            }

            [[nodiscard]] static ValueTypeRef map_key_binding(const void *context, const void *,
                                                                         std::size_t) noexcept
            {
                return ctxd(context)->dict_layout.key_binding;
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static ValueTypeRef map_value_binding(const void *context, const void *) noexcept
            {
                const auto *state = ctxd(context);
                if constexpr (Surface == SlotMapSurface::Live) { return state->dict_layout.element_value_binding; }
                else { return state->dict_layout.element_delta_binding; }
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static const void *map_value_at_slot(const void *context, const void *memory,
                                                               std::size_t slot)
            {
                const auto *state = ctxd(context);
                const auto &store = storage<TSDSlotStorage>(memory);
                const auto &child_ops = state->dict_layout.element_type.ops_ref();
                const auto *child_memory = store.child_at_slot(slot);
                if constexpr (Surface == SlotMapSurface::Live)
                {
                    if (!child_ops.has_current_value_impl(child_ops.context, child_memory)) { return nullptr; }
                    return child_ops.value_memory_impl(child_ops.context, child_memory);
                }
                else { return child_ops.delta_memory_impl(child_ops.context, child_memory); }
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static const void *map_value_at_index(const void *context, const void *memory,
                                                                std::size_t index)
            {
                return map_value_at_slot<Surface>(context, memory, nth_map_slot<Surface>(memory, index));
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static bool map_contains(const void *, const void *memory, const void *key)
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                const auto  slot  = store.keys().find_stored_slot(key);
                return slot != KeySlotStore::npos && map_slot_in_surface<Surface>(store, slot);
            }

            [[nodiscard]] static bool map_contains_key(const void *context, const void *memory, const void *key)
            {
                return map_contains<SlotMapSurface::Live>(context, memory, key);
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static const void *map_value_at(const void *context, const void *memory, const void *key)
            {
                const auto &store = storage<TSDSlotStorage>(memory);
                const auto  slot  = store.keys().find_stored_slot(key);
                if (slot == KeySlotStore::npos || !map_slot_in_surface<Surface>(store, slot)) { return nullptr; }
                return map_value_at_slot<Surface>(context, memory, slot);
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static bool map_range_predicate(const void *, const void *memory, std::size_t slot)
            {
                return map_slot_in_surface<Surface>(storage<TSDSlotStorage>(memory), slot);
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static ValueView map_key_projector(const void *context, const void *memory,
                                                             std::size_t slot)
            {
                return ValueView{ctxd(context)->dict_layout.key_binding,
                                 storage<TSDSlotStorage>(memory).key_at_slot(slot)};
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static ValueView map_value_projector(const void *context, const void *memory,
                                                               std::size_t slot)
            {
                return ValueView{map_value_binding<Surface>(context, memory),
                                 map_value_at_slot<Surface>(context, memory, slot)};
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static std::pair<ValueView, ValueView> map_kv_projector(const void *context,
                                                                                  const void *memory,
                                                                                  std::size_t slot)
            {
                return {map_key_projector<Surface>(context, memory, slot),
                        map_value_projector<Surface>(context, memory, slot)};
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static Range<ValueView> map_keys_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &map_range_predicate<Surface>,
                    .projector = &map_key_projector<Surface>,
                };
            }

            [[nodiscard]] static Range<ValueView> map_keys_range(const void *context, const void *memory)
            {
                return map_keys_range<SlotMapSurface::Live>(context, memory);
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static Range<ValueView> map_values_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &map_range_predicate<Surface>,
                    .projector = &map_value_projector<Surface>,
                };
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static KeyValueRange<ValueView, ValueView> map_kv_range(const void *context,
                                                                                  const void *memory)
            {
                return KeyValueRange<ValueView, ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = storage<TSDSlotStorage>(memory).slot_capacity(),
                    .predicate = &map_range_predicate<Surface>,
                    .projector = &map_kv_projector<Surface>,
                };
            }

            /** The set of the surface's own keys: ``key_set()`` holds what ``keys()`` yields. */
            template <SlotMapSurface Surface>
            [[nodiscard]] static SetView map_key_set(const void *context, ValueTypeRef, const void *memory)
            {
                const auto *state = ctxd(context);
                return ValueView{Surface == SlotMapSurface::Live ? state->key_set_value_binding
                                                                 : state->modified_key_set_binding,
                                 memory}.as_set();
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static std::size_t map_hash(const void *context, const void *memory)
            {
                const auto *state = ctxd(context);
                const auto &key_ops = state->dict_layout.key_binding.ops_ref();
                const auto value_binding = map_value_binding<Surface>(context, memory);
                const auto &value_ops = value_binding.ops_ref();
                std::size_t result = 0;
                for (const auto [key, value] : map_kv_range<Surface>(context, memory))
                {
                    // Live values share the compact Map's unset marker. Delta
                    // surfaces retain their existing hash convention.
                    constexpr std::size_t unset_hash = Surface == SlotMapSurface::Live
                        ? 0x9e3779b97f4a7c15ULL : std::size_t{0};
                    const auto value_hash = value.has_value() ? value_ops.hash(value.data()) : unset_hash;
                    result ^= combine_hash(key_ops.hash(key.data()), value_hash);
                }
                return result;
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static bool map_equals(const void *context, const void *lhs, const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    if (map_size<Surface>(context, lhs) != map_size<Surface>(context, rhs)) { return false; }
                    const auto value_binding = map_value_binding<Surface>(context, lhs);
                    const auto &value_ops = value_binding.ops_ref();
                    for (const auto [key, value] : map_kv_range<Surface>(context, lhs))
                    {
                        if (!map_contains<Surface>(context, rhs, key.data())) { return false; }
                        const auto *rhs_value = map_value_at<Surface>(context, rhs, key.data());
                        if (!value.has_value())
                        {
                            if (rhs_value != nullptr) { return false; }
                            continue;
                        }
                        if (rhs_value == nullptr || !value_ops.equals(value.data(), rhs_value)) { return false; }
                    }
                    return true;
                });
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static std::partial_ordering map_compare(const void *context, const void *lhs,
                                                                    const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(static_cast<const void *>(lhs),
                                                                     static_cast<const void *>(rhs)))
                {
                    return *order;
                }
                return map_equals<Surface>(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                              : std::partial_ordering::unordered;
            }

            template <SlotMapSurface Surface>
            [[nodiscard]] static std::string map_to_string(const void *context, const void *memory)
            {
                const auto *state = ctxd(context);
                const auto &key_ops = state->dict_layout.key_binding.ops_ref();
                const auto value_binding = map_value_binding<Surface>(context, memory);
                const auto &value_ops = value_binding.ops_ref();
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto [key, value] : map_kv_range<Surface>(context, memory))
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}: {}",
                                   key_ops.to_string(key.data()),
                                   value.has_value() ? value_ops.to_string(value.data()) : std::string{"<unset>"});
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }


            [[nodiscard]] static std::size_t map_key_set_hash(const void *context, const void *memory)
            {
                return set_hash<SlotSetSurface::Live>(context, memory);
            }

            [[nodiscard]] static bool map_key_set_equals(const void *context, const void *lhs,
                                                         const void *rhs) noexcept
            {
                return set_equals<SlotSetSurface::Live>(context, lhs, rhs);
            }

            [[nodiscard]] static std::partial_ordering map_key_set_compare(const void *context, const void *lhs,
                                                                           const void *rhs) noexcept
            {
                return set_compare<SlotSetSurface::Live>(context, lhs, rhs);
            }

            [[nodiscard]] static std::string map_key_set_to_string(const void *context, const void *memory)
            {
                return TSSContextBase::set_to_string<SlotSetSurface::Live>(context, memory);
            }



            [[nodiscard]] static std::size_t dict_delta_size(const void *, const void *) noexcept { return 2; }

            [[nodiscard]] static const void *dict_delta_element_at(const void *context, const void *memory,
                                                                   std::size_t index)
            {
                (void)context;
                if (index < 2) { return memory; }
                throw std::out_of_range("TSD delta bundle index out of range");
            }

            [[nodiscard]] static ValueTypeRef dict_delta_element_binding(const void *context,
                                                                                    const void *,
                                                                                    std::size_t index) noexcept
            {
                const auto *state = ctxd(context);
                return index == 0 ? state->removed_set_binding : state->modified_map_binding;
            }

            [[nodiscard]] static ValueView dict_delta_projector(const void *context, const void *memory,
                                                                std::size_t index)
            {
                return ValueView{dict_delta_element_binding(context, memory, index),
                                 dict_delta_element_at(context, memory, index)};
            }

            [[nodiscard]] static Range<ValueView> dict_delta_make_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = 2,
                    .predicate = nullptr,
                    .projector = &dict_delta_projector,
                };
            }

            [[nodiscard]] static std::size_t dict_delta_hash(const void *context, const void *memory)
            {
                const auto *state = ctxd(context);
                return container_ops_detail::composite_hash(state->removed_set_binding.ops_ref().hash(memory),
                                                            state->modified_map_binding.ops_ref().hash(memory));
            }

            [[nodiscard]] static bool dict_delta_equals(const void *context, const void *lhs,
                                                        const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    const auto *state = ctxd(context);
                    return state->removed_set_binding.ops_ref().equals(lhs, rhs) &&
                           state->modified_map_binding.ops_ref().equals(lhs, rhs);
                });
            }

            [[nodiscard]] static std::partial_ordering dict_delta_compare(const void *context, const void *lhs,
                                                                          const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(static_cast<const void *>(lhs),
                                                                     static_cast<const void *>(rhs)))
                {
                    return *order;
                }
                return dict_delta_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                            : std::partial_ordering::unordered;
            }

            [[nodiscard]] static std::string dict_delta_to_string(const void *context, const void *memory)
            {
                const auto *state = ctxd(context);
                return fmt::format("{{'removed': {}, 'modified': {}}}",
                                   state->removed_set_binding.ops_ref().to_string(memory),
                                   state->modified_map_binding.ops_ref().to_string(memory));
            }

        };

        using SlotContextOwner =
            MemoryUtils::ErasedOwner<MemoryUtils::HeapOnlyStoragePolicy>;

        struct SlotContextEntry
        {
            SlotContextOwner owner;
            const TSDataOps *result;

            SlotContextEntry(SlotContextOwner owner_, const TSDataOps &result_)
                : owner(std::move(owner_)), result(&result_)
            {}

            SlotContextEntry(const SlotContextEntry &) = delete;
            SlotContextEntry &operator=(const SlotContextEntry &) = delete;
            SlotContextEntry(SlotContextEntry &&) noexcept = default;
            SlotContextEntry &operator=(SlotContextEntry &&) noexcept = default;
        };

        template <typename Context, typename... Args>
        [[nodiscard]] SlotContextOwner make_slot_context_owner(Args &&...args)
        {
            const auto &context_plan = MemoryUtils::plan_for<Context>();
            return SlotContextOwner::owning_constructed(
                context_plan, [&](void *memory) {
                    std::construct_at(MemoryUtils::cast<Context>(memory),
                                      std::forward<Args>(args)...);
                });
        }

        [[nodiscard]] SlotContextEntry make_tss_context_entry(
            const TSValueTypeMetaData &schema,
            const MemoryUtils::StoragePlan &plan,
            const ValueTypeRef &key_binding,
            TypeRole role,
            bool embedded)
        {
            auto owner = make_slot_context_owner<TSSContext>(
                schema, plan, key_binding, role, embedded);
            auto *context = owner.as<TSSContext>();
            return SlotContextEntry{std::move(owner), context->set_ops};
        }

        [[nodiscard]] SlotContextEntry make_tsd_context_entry(
            const TSValueTypeMetaData &schema,
            const MemoryUtils::StoragePlan &plan,
            const ValueTypeRef &key_binding,
            TSRoleTypeRef element_type,
            TypeRole role,
            bool embedded,
            bool composite)
        {
            auto owner = make_slot_context_owner<TSDContext>(
                schema, plan, key_binding, element_type, role, embedded, composite);
            auto *context = owner.as<TSDContext>();
            return SlotContextEntry{std::move(owner), context->dict_ops};
        }

        struct SlotContextKey
        {
            const TSValueTypeMetaData      *schema{nullptr};
            const MemoryUtils::StoragePlan *plan{nullptr};
            std::size_t                     storage_offset{0};
            ValueTypeRef                    key_binding{};
            TSRoleTypeRef                   element_type{};
            TypeRole                        role{TypeRole::Invalid};
            bool                            embedded{false};
            bool                            composite{false};

            [[nodiscard]] bool operator==(const SlotContextKey &) const noexcept = default;
        };

        struct SlotContextKeyHash
        {
            [[nodiscard]] std::size_t operator()(const SlotContextKey &key) const noexcept
            {
                auto seed = combine_hash(std::hash<const TSValueTypeMetaData *>{}(key.schema),
                                         std::hash<const MemoryUtils::StoragePlan *>{}(key.plan));
                seed = combine_hash(seed, key.storage_offset);
                seed = combine_hash(seed, std::hash<ValueTypeRef>{}(key.key_binding));
                seed = combine_hash(seed, std::hash<const TypeRecord *>{}(key.element_type.record()));
                seed = combine_hash(seed, static_cast<std::size_t>(key.role));
                seed = combine_hash(seed, key.embedded ? 1U : 0U);
                return combine_hash(seed, key.composite ? 1U : 0U);
            }
        };

        using SlotContextMap =
            std::unordered_map<SlotContextKey, SlotContextEntry, SlotContextKeyHash>;

        [[nodiscard]] SlotContextMap &slot_contexts() noexcept
        {
            static SlotContextMap contexts;
            return contexts;
        }

        [[nodiscard]] TypeSystemRecursiveMutex &slot_context_mutex() noexcept
        {
            static TypeSystemRecursiveMutex mutex;
            return mutex;
        }

        [[nodiscard]] ValueTypeRef key_binding_for(const TSValueTypeMetaData &schema)
        {
            const ValueTypeMetaData *key_schema = nullptr;
            if (schema.kind == TSTypeKind::TSS)
            {
                key_schema = schema.value_schema != nullptr ? schema.value_schema->element_type : nullptr;
            }
            else if (schema.kind == TSTypeKind::TSD)
            {
                key_schema = schema.key_type();
            }
            if (key_schema == nullptr) { throw std::logic_error("slot TSData key schema is not resolved"); }
            const auto binding = ValuePlanFactory::instance().type_for(key_schema);
            if (!binding) { throw std::logic_error("slot TSData key binding is not resolved"); }
            return binding;
        }

        [[nodiscard]] TSRoleTypeRef element_type_for(const TSValueTypeMetaData &schema, TypeRole role)
        {
            const auto *element_schema = schema.element_ts();
            if (element_schema == nullptr) { throw std::logic_error("TSD element TS schema is not resolved"); }
            auto &factory = TSDataPlanFactory::instance();
            if (role == TypeRole::Output) return factory.output_type_for(element_schema).as_role();
            return factory.data_type_for(element_schema).as_role();
        }

        [[nodiscard]] std::unique_ptr<SlotPlanEntry> make_tsd_slot_plan_entry(
            const ValueTypeRef &key_binding,
            TSRoleTypeRef element_type)
        {
            auto entry = std::make_unique<SlotPlanEntry>();
            entry->tsd_context = TSDStoragePlanContext{.key_binding = key_binding,
                                                       .element_type = element_type};
            // Deliberately no copy/move lifecycle hooks: TSD values expose
            // stable child TSData addresses, so assignment is expressed as
            // in-place key/child mutation through TSDDataMutationView.
            entry->storage_plan = std::make_unique<MemoryUtils::StoragePlan>(MemoryUtils::StoragePlan{
                .layout                       = MemoryUtils::layout_for<TSDSlotStorage>(),
                .lifecycle                    = {.construct      = &tsd_storage_construct,
                                                 .destroy        = &slot_storage_destroy<TSDSlotStorage>,
                                                 .copy_construct = nullptr,
                                                 .move_construct = nullptr,
                                                 .copy_assign    = nullptr,
                                                 .move_assign    = nullptr},
                .lifecycle_context            = &entry->tsd_context,
                .composite_kind_tag           = MemoryUtils::CompositeKind::None,
                .trivially_destructible       = false,
                .trivially_copyable           = false,
                .trivially_move_constructible = false,
            });
            entry->root_plan = entry->storage_plan.get();
            return entry;
        }
    } // namespace

    [[nodiscard]] bool is_slot_ts_data(const TSValueTypeMetaData &schema) noexcept
    {
        switch (schema.kind)
        {
        case TSTypeKind::TSS:
            return schema.value_schema != nullptr && schema.delta_value_schema != nullptr &&
                   schema.value_schema->try_value_kind() == ValueTypeKind::Set;
        case TSTypeKind::TSD:
            return schema.value_schema != nullptr && schema.delta_value_schema != nullptr &&
                   schema.value_schema->try_value_kind() == ValueTypeKind::Map && schema.element_ts() != nullptr;
        default:
            return false;
        }
    }

    [[nodiscard]] const MemoryUtils::StoragePlan *synthesise_slot_plan(const TSValueTypeMetaData &schema)
    {
        return synthesise_slot_plan(schema, key_binding_for(schema));
    }

    [[nodiscard]] const MemoryUtils::StoragePlan *synthesise_slot_plan(
        const TSValueTypeMetaData &schema,
        ValueTypeRef key_binding)
    {
        if (!is_slot_ts_data(schema))
        {
            throw std::logic_error("TSDataPlanFactory: slot storage requires TSS or TSD schema");
        }
        const auto *key_schema = schema.kind == TSTypeKind::TSS
                                     ? schema.value_schema->element_type
                                     : schema.key_type();
        if (!key_binding || key_binding.schema() != key_schema)
        {
            throw std::logic_error("TSDataPlanFactory: slot key binding has the wrong schema");
        }

        // The element can follow the active graph, so it is part of the key.
        if (schema.kind == TSTypeKind::TSD)
        {
            return synthesise_slot_tsd_plan(schema, key_binding, element_type_for(schema, TypeRole::Data));
        }

        std::lock_guard lock(slot_plan_mutex());
        auto &entries = custom_tsd_slot_plan_entries();
        const TSDSlotPlanKey key{&schema, key_binding, {}};
        if (const auto it = entries.find(key); it != entries.end()) { return it->second->root_plan; }

        auto entry = std::make_unique<SlotPlanEntry>();
        entry->tss_context = TSSStoragePlanContext{.key_binding = key_binding};
        // Deliberately no copy/move lifecycle hooks: TSS slots are stable
        // path targets for observers and key-set projections.
        entry->storage_plan = std::make_unique<MemoryUtils::StoragePlan>(MemoryUtils::StoragePlan{
            .layout                       = MemoryUtils::layout_for<TSSSlotStorage>(),
            .lifecycle                    = {.construct      = &tss_storage_construct,
                                             .destroy        = &slot_storage_destroy<TSSSlotStorage>,
                                             .copy_construct = nullptr,
                                             .move_construct = nullptr,
                                             .copy_assign    = nullptr,
                                             .move_assign    = nullptr},
            .lifecycle_context            = &entry->tss_context,
            .composite_kind_tag           = MemoryUtils::CompositeKind::None,
            .trivially_destructible       = false,
            .trivially_copyable           = false,
            .trivially_move_constructible = false,
        });

        entry->root_plan = entry->storage_plan.get();
        const auto *result = entry->root_plan;
        entries.emplace(key, std::move(entry));
        return result;
    }

    [[nodiscard]] const MemoryUtils::StoragePlan *synthesise_slot_tsd_plan(
        const TSValueTypeMetaData &schema,
        TSRoleTypeRef           element_type)
    {
        return synthesise_slot_tsd_plan(schema, key_binding_for(schema), element_type);
    }

    [[nodiscard]] const MemoryUtils::StoragePlan *synthesise_slot_tsd_plan(
        const TSValueTypeMetaData &schema,
        ValueTypeRef key_binding,
        TSRoleTypeRef element_type)
    {
        if (!is_slot_ts_data(schema) || schema.kind != TSTypeKind::TSD)
        {
            throw std::logic_error("TSDataPlanFactory: custom slot TSD storage requires a TSD schema");
        }
        if (!time_series_schema_equivalent(schema.element_ts(), element_type.schema()))
        {
            throw std::logic_error("TSDataPlanFactory: custom slot TSD element binding has the wrong schema");
        }

        if (!key_binding || key_binding.schema() != schema.key_type())
        {
            throw std::logic_error("TSDataPlanFactory: custom slot TSD key binding has the wrong schema");
        }
        const TSDSlotPlanKey key{&schema, key_binding, element_type};

        std::lock_guard lock(slot_plan_mutex());
        auto &entries = custom_tsd_slot_plan_entries();
        if (const auto it = entries.find(key); it != entries.end()) { return it->second->root_plan; }

        auto entry = make_tsd_slot_plan_entry(key_binding, element_type);
        const auto *result = entry->root_plan;
        entries.emplace(key, std::move(entry));
        return result;
    }

    [[nodiscard]] const TSDataOps &slot_ts_data_ops(const TSValueTypeMetaData      &schema,
                                                    const MemoryUtils::StoragePlan &plan,
                                                    std::size_t storage_offset,
                                                    TypeRole role,
                                                    bool embedded)
    {
        return slot_ts_data_ops(
            schema, plan, storage_offset, key_binding_for(schema), role, embedded);
    }

    [[nodiscard]] const TSDataOps &slot_ts_data_ops(const TSValueTypeMetaData      &schema,
                                                    const MemoryUtils::StoragePlan &plan,
                                                    std::size_t storage_offset,
                                                    ValueTypeRef key_binding,
                                                    TypeRole role,
                                                    bool embedded)
    {
        if (storage_offset != 0)
        {
            throw std::logic_error("slot TSData currently expects the storage object at the root");
        }

        std::lock_guard lock(slot_context_mutex());
        auto                       &contexts = slot_contexts();
        const auto element_type = schema.kind == TSTypeKind::TSD ? element_type_for(schema, role)
                                                                 : TSRoleTypeRef{};
        const SlotContextKey key{
            &schema, &plan, storage_offset, key_binding, element_type, role, embedded, false};
        if (const auto it = contexts.find(key); it != contexts.end()) { return *it->second.result; }

        SlotContextEntry context = [&] {
            if (schema.kind == TSTypeKind::TSS)
            {
                return make_tss_context_entry(schema, plan, key_binding, role, embedded);
            }
            if (schema.kind == TSTypeKind::TSD)
            {
                return make_tsd_context_entry(
                    schema, plan, key_binding, element_type, role, embedded, false);
            }
            throw std::logic_error("slot TSData ops require TSS or TSD schema");
        }();

        const auto *result = context.result;
        contexts.emplace(key, std::move(context));
        return *result;
    }

    [[nodiscard]] const TSDataOps &slot_tsd_ts_data_ops(const TSValueTypeMetaData      &schema,
                                                        const MemoryUtils::StoragePlan &plan,
                                                        std::size_t storage_offset,
                                                        TSRoleTypeRef                element_type,
                                                        TypeRole storage_role,
                                                        bool embedded,
                                                        bool composite)
    {
        return slot_tsd_ts_data_ops(schema, plan, storage_offset, key_binding_for(schema),
                                    element_type, storage_role, embedded, composite);
    }

    [[nodiscard]] const TSDataOps &slot_tsd_ts_data_ops(const TSValueTypeMetaData      &schema,
                                                        const MemoryUtils::StoragePlan &plan,
                                                        std::size_t storage_offset,
                                                        ValueTypeRef key_binding,
                                                        TSRoleTypeRef element_type,
                                                        TypeRole storage_role,
                                                        bool embedded,
                                                        bool composite)
    {
        if (schema.kind != TSTypeKind::TSD)
        {
            throw std::logic_error("slot TSD ops require a TSD schema");
        }
        if (storage_offset != 0)
        {
            throw std::logic_error("slot TSD currently expects the storage object at the root");
        }
        if (!time_series_schema_equivalent(schema.element_ts(), element_type.schema()))
        {
            throw std::logic_error("slot TSD element binding has the wrong schema");
        }

        std::lock_guard lock(slot_context_mutex());
        auto                &contexts = slot_contexts();
        const SlotContextKey key{
            &schema, &plan, storage_offset, key_binding, element_type, storage_role, embedded, composite};
        if (const auto it = contexts.find(key); it != contexts.end()) { return *it->second.result; }

        auto context = make_tsd_context_entry(
            schema, plan, key_binding, element_type, storage_role, embedded, composite);
        const auto *result = context.result;
        contexts.emplace(key, std::move(context));
        return *result;
    }

    TSRoleTypeRef tsd_value_projection_type(TSRoleTypeRef element_type, TypeRole role)
    {
        return intern_tsd_value_projection_type(element_type, role);
    }

    void clear_slot_ts_data_contexts() noexcept
    {
        {
            std::lock_guard lock(slot_context_mutex());
            slot_contexts().clear();
        }
        {
            std::lock_guard lock(slot_plan_mutex());
            custom_tsd_slot_plan_entries().clear();
        }
    }
} // namespace hgraph::ts_data_plan_factory_detail

// -- RFC 0035 seams: slot-backed TSS / TSD for ts_data_structured_conversions.cpp
namespace hgraph::ts_data_seams
{
    using namespace ts_data_plan_factory_detail;

    /** Friend of the slot contexts: the seams reach their private surfaces through here. */
    struct SlotSeamAccess
    {
        using SetBase = TSSContextBase<TSSSlotStorage>;
        using DictCtx = TSDContext;

        [[nodiscard]] static const SlotContextCommon &common(const void *context) noexcept
        {
            return *static_cast<const SlotContextCommon *>(context);
        }
        [[nodiscard]] static const TSDContext &dict(const void *context) noexcept
        {
            return *static_cast<const TSDContext *>(context);
        }
        template <typename Base>
        [[nodiscard]] static Range<ValueView> keys(const void *context, const void *memory, SetSurface surface)
        {
            switch (surface)
            {
                case SetSurface::added: return Base::template set_make_range<SlotSetSurface::Added>(context, memory);
                case SetSurface::removed: return Base::template set_make_range<SlotSetSurface::Removed>(context, memory);
                case SetSurface::live: break;
            }
            return Base::template set_make_range<SlotSetSurface::Live>(context, memory);
        }
        [[nodiscard]] static bool slot_in_surface(const void *memory, std::size_t slot, MapSurface surface) noexcept
        {
            const auto &store = storage<TSDSlotStorage>(memory);
            return surface == MapSurface::modified ? DictCtx::map_slot_in_surface<SlotMapSurface::Modified>(store, slot)
                                                   : DictCtx::map_slot_in_surface<SlotMapSurface::Live>(store, slot);
        }
        [[nodiscard]] static ValueTypeRef map_value_binding(const void *context, const void *memory,
                                                            MapSurface surface) noexcept
        {
            return surface == MapSurface::modified ? DictCtx::map_value_binding<SlotMapSurface::Modified>(context, memory)
                                                   : DictCtx::map_value_binding<SlotMapSurface::Live>(context, memory);
        }
        [[nodiscard]] static KeyValueRange<ValueView, ValueView> map_items(const void *context, const void *memory,
                                                                          MapSurface surface)
        {
            return surface == MapSurface::modified ? DictCtx::map_kv_range<SlotMapSurface::Modified>(context, memory)
                                                   : DictCtx::map_kv_range<SlotMapSurface::Live>(context, memory);
        }
    };

    const TSSDataLayout &tss_layout(const void *context) noexcept { return SlotSeamAccess::common(context).set_layout; }

    ValueTypeRef tss_added_set_binding(const void *context) noexcept
    {
        return SlotSeamAccess::common(context).added_set_binding;
    }

    ValueTypeRef tss_removed_set_binding(const void *context) noexcept
    {
        return SlotSeamAccess::common(context).removed_set_binding;
    }

    const TSDataTracking &tss_tracking(const void *context, const void *memory) noexcept
    {
        return SlotSeamAccess::common(context).dict_storage
                   ? storage<TSDSlotStorage>(memory).key_set_tracking()
                   : storage<TSSSlotStorage>(memory).tracking();
    }

    Range<ValueView> tss_keys(const void *context, const void *memory, SetSurface surface)
    {
        // The set surfaces (live / added / removed) exist on a TSS and on a
        // TSD's key set alike, over their own storages: dispatch on the
        // context's kind, as the per-storage instantiation used to.
        if (SlotSeamAccess::common(context).membership_surface)
            return SlotSeamAccess::keys<TSSContextBase<TSDSlotStorage, true>>(context, memory, surface);
        return SlotSeamAccess::common(context).dict_storage
                   ? SlotSeamAccess::keys<SlotSeamAccess::DictCtx>(context, memory, surface)
                   : SlotSeamAccess::keys<SlotSeamAccess::SetBase>(context, memory, surface);
    }

    bool tss_finish_import(void *memory, DateTime modified_time)
    {
        auto &store = storage<TSSSlotStorage>(memory);
        const bool first_write = store.touch(modified_time);
        // A rewind also looks like a first write. Check the live window
        // before a redundant import can stamp it again, even at a stale time.
        if (first_write && store.tracking().last_modified_time != MIN_DT && !store.has_membership_delta())
        {
            return false;
        }
        return store.finish_bulk_write(modified_time, first_write);
    }

    void tss_insert_key(void *memory, const ValueView &key, DateTime modified_time)
    {
        static_cast<void>(storage<TSSSlotStorage>(memory).insert_key(key, modified_time));
    }

    void tss_remove_key(void *memory, const ValueView &key, DateTime modified_time)
    {
        static_cast<void>(storage<TSSSlotStorage>(memory).remove_key(key, modified_time));
    }

    const TSDDataLayout &tsd_layout(const void *context) noexcept { return SlotSeamAccess::dict(context).dict_layout; }

    ValueTypeRef tsd_removed_set_binding(const void *context) noexcept
    {
        return SlotSeamAccess::dict(context).removed_set_binding;
    }

    ValueTypeRef tsd_modified_map_binding(const void *context) noexcept
    {
        return SlotSeamAccess::dict(context).modified_map_binding;
    }

    const TSDataTracking &tsd_tracking(const void *memory) noexcept { return storage<TSDSlotStorage>(memory).tracking(); }

    std::size_t tsd_slot_capacity(const void *memory) noexcept { return storage<TSDSlotStorage>(memory).slot_capacity(); }

    bool tsd_slot_in_surface(const void *memory, std::size_t slot, MapSurface surface) noexcept
    {
        return SlotSeamAccess::slot_in_surface(memory, slot, surface);
    }

    const void *tsd_key_at_slot(const void *memory, std::size_t slot)
    {
        return storage<TSDSlotStorage>(memory).key_at_slot(slot);
    }

    const void *tsd_child_at_slot(const void *memory, std::size_t slot)
    {
        return storage<TSDSlotStorage>(memory).child_at_slot(slot);
    }

    Range<ValueView> tsd_keys(const void *context, const void *memory, SetSurface surface)
    {
        return SlotSeamAccess::keys<SlotSeamAccess::DictCtx>(context, memory, surface);
    }

    ValueTypeRef tsd_map_value_binding(const void *context, const void *memory, MapSurface surface) noexcept
    {
        return SlotSeamAccess::map_value_binding(context, memory, surface);
    }

    KeyValueRange<ValueView, ValueView> tsd_map_items(const void *context, const void *memory, MapSurface surface)
    {
        return SlotSeamAccess::map_items(context, memory, surface);
    }

    void tsd_begin_replacement(void *memory, DateTime modified_time)
    {
        storage<TSDSlotStorage>(memory).prepare_whole_write(modified_time);
    }

    bool tsd_finish_import(const void *memory, DateTime modified_time)
    {
        return storage<TSDSlotStorage>(memory).import_needs_publication(modified_time);
    }

    SlotInsert tsd_insert_key(void *memory, const ValueView &key, DateTime modified_time)
    {
        const auto result = storage<TSDSlotStorage>(memory).insert_key(key, modified_time);
        return SlotInsert{.slot = result.slot, .changed = result.changed};
    }

    void tsd_remove_key(void *memory, const ValueView &key, DateTime modified_time)
    {
        static_cast<void>(storage<TSDSlotStorage>(memory).remove_key(key, modified_time));
    }

    void *tsd_child_memory_for_write(void *memory, std::size_t slot)
    {
        return storage<TSDSlotStorage>(memory).child_memory_for_write(slot);
    }

    void tsd_record_child_modified(void *memory, std::size_t slot, DateTime modified_time)
    {
        storage<TSDSlotStorage>(memory).record_child_modified(slot, modified_time);
    }
}  // namespace hgraph::ts_data_seams
