#include "detail/list_validity.h"
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include <hgraph/types/time_series/ts_data/impl/current_state_ops.h>
#include <hgraph/types/time_series/ts_data/ts_labels.h>
#include <hgraph/types/time_series/ts_data/impl/checkpoint.h>
#include <hgraph/types/time_series/ts_data/storage.h>

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>

#include <hgraph/types/python_ops.h>
#include <hgraph/util/scope.h>

#include "detail/current_delta_projection.h"
#include "detail/ts_data_seams.h"
#include "detail/list_delta_projection.h"

#include "../time_series/detail/ts_input_seams.h"
#include "../time_series/ts_data/ownership.h"
#include "../time_series/ts_data/retained_bindings.h"
#include "../time_series/ts_data/whole_value_write.h"

#include <fmt/format.h>

#include <algorithm>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>

#include <hgraph/types/utils/counted_mutex.h>
#include <hgraph/types/utils/slot_observer.h>
#include <new>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hgraph::ts_data_plan_factory_detail
{
    using hgraph::detail::WholeValueWrite;

    namespace
    {
        [[nodiscard]] std::size_t dynamic_combine_hash(std::size_t seed, std::size_t value) noexcept
        {
            seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
            return seed;
        }


        using TSDataErasedOwner =
            MemoryUtils::ErasedOwner<MemoryUtils::HeapOnlyStoragePolicy, TypeRecord>;

        constexpr std::size_t no_modified_index = std::numeric_limits<std::size_t>::max();

        struct DynamicTSLElement
        {
            DynamicTSLElement(const TypeRecord &type, std::size_t index)
                : value(type), ordinal_key(static_cast<std::int64_t>(index)) {}

            TSDataErasedOwner value;
            std::int64_t      ordinal_key;
            std::size_t       next_modified{no_modified_index};
        };

        /**
         * Grow/shrink indexed child storage for a dynamic ``TSL`` (RFC 0031).
         *
         * Removal is TAIL TRUNCATION: ``live_size_`` is the list length and
         * ``elements_`` additionally retains the truncated tail for the rest
         * of the delta window so ``removed_values()`` can read it. The window
         * is opened lazily by the first mutation at a newer time, using the
         * same monotonic rule as the TSD slot store, and rolling it is what
         * invalidates and destroys the retained tail. Within one window a
         * re-grow by default brings the child back without its old values,
         * exactly as TSD reinsertion does (hgraph#2448).
         *
         * The physical extent is therefore ``max(live_size_, previous_size_)``
         * and the storage owns every element in it.
         */
        class DynamicTSLStorage
        {
          public:
            DynamicTSLStorage() = default;

            DynamicTSLStorage(const DynamicTSLStorage &)            = delete;
            DynamicTSLStorage &operator=(const DynamicTSLStorage &) = delete;
            DynamicTSLStorage(DynamicTSLStorage &&)                 = delete;
            DynamicTSLStorage &operator=(DynamicTSLStorage &&)      = delete;
            ~DynamicTSLStorage() = default;

            [[nodiscard]] TSRoleTypeRef element_type() const noexcept { return element_type_; }
            [[nodiscard]] const TSDataTracking &tracking() const noexcept { return tracking_; }
            [[nodiscard]] TSDataTracking &mutable_tracking() noexcept { return tracking_; }

            /** Live list length. */
            [[nodiscard]] std::size_t size() const noexcept { return static_cast<std::size_t>(live_size_); }
            [[nodiscard]] const std::int64_t *current_size() const noexcept { return &live_size_; }
            /** Live plus retained (removed-this-window) extent. */
            [[nodiscard]] std::size_t retained_size() const noexcept { return elements_.size(); }
            /** Live length when the current delta window opened. */
            [[nodiscard]] std::size_t previous_size() const noexcept { return previous_size_; }
            /** Evaluation time shared by the modified ring and structural delta. */
            [[nodiscard]] DateTime delta_time() const noexcept { return delta_time_; }

            [[nodiscard]] const void *child_memory(std::size_t index) const
            {
                return elements_.at(index).value.data();
            }

            [[nodiscard]] void *child_memory(std::size_t index)
            {
                return elements_.at(index).value.data();
            }

            [[nodiscard]] const std::int64_t &ordinal_key(std::size_t index) const
            {
                return elements_.at(index).ordinal_key;
            }

            /**
             * Roll the delta window forward when ``modified_time`` is newer.
             *
             * Rolling flushes the retained tail: observers are invalidated
             * before the child storage is destroyed, matching the TSD
             * remove-then-erase ordering.
             */
            void prepare_delta(DateTime modified_time)
            {
                // Monotonic delta window: a record carrying an older time (a
                // freshly bound link replaying source history) joins the
                // current window rather than rebasing it and erasing sibling
                // marks recorded this cycle.
                if (modified_time <= delta_time()) { return; }
                // Clear the ring BEFORE flushing: invalidating a retained
                // child notifies its observers, and the ring positions it is
                // about to pop must not be reachable while that runs.
                auto index = std::exchange(modified_tail_, no_modified_index);
                while (index != no_modified_index) {
                    index = std::exchange(elements_[index].next_modified, no_modified_index);
                }
                flush_retained();
                if (modified_snapshot_)
                {
                    modified_snapshot_->reset_end = 0;
                    modified_snapshot_->cleared_links.clear();
                }
                delta_time_ = modified_time;
                previous_size_ = this->size();
            }

            /** Positions cut in this window belong to a value that is being
                replaced. Growth, whatever its policy, clears their values.
                Their routes end now: a kept follower elsewhere still reads
                through them, and this list may never grow again. */
            void discard_retained(DateTime now)
            {
                // An older window destroys its tail before the list can grow.
                if (delta_time_ != now || size() >= retained_size()) { return; }
                if (!modified_snapshot_) { modified_snapshot_ = std::make_unique<ModifiedSnapshot>(); }
                modified_snapshot_->reset_begin = size();
                modified_snapshot_->reset_end = retained_size();
                if (element_type_.role() != TypeRole::Output) { return; }
                for (auto i = size(); i < retained_size(); ++i)
                    detail::discard_bindings(TSDataView{element_type_, child_memory(i)}, now);
            }

            void discard_contents(DateTime now)
            {
                // Truncation retains child cursors through this cycle and
                // preserves the delta baseline if another write follows.
                prepare_delta(now);
                // Stopping a forwarding child drops its producer. Before that
                // happens retain only published positions and witnessed clears.
                // A plain retarget between two holes also enters the modified
                // ring, but carries neither kind of value edit.
                const auto count = std::min(size(), previous_size_);
                if (count && element_type_.ops_ref().is_target_link)
                {
                    if (!modified_snapshot_) { modified_snapshot_ = std::make_unique<ModifiedSnapshot>(); }
                    auto &cleared = modified_snapshot_->cleared_links;
                    cleared.resize(count);
                    const auto &ops = element_type_.ops_ref();
                    for (std::size_t i = 0; i < count; ++i)
                    {
                        if (ops.has_current_value_impl(ops.context, child_memory(i)) ||
                            (tracking_.last_modified_time == now && child_change(i) == ChildChange::Removed))
                        {
                            cleared[i] = true;
                        }
                    }
                }
                discard_retained(delta_time_);
                truncate_to(0);
            }

            void invalidate_modified_snapshot() const noexcept
            {
                if (modified_snapshot_) { modified_snapshot_->valid = false; }
            }

            [[nodiscard]] bool cleared_position(std::size_t index) const noexcept
            {
                if (index >= previous_size_ || index >= retained_size()) { return false; }
                // A tail truncated before the whole clear was already removed.
                if (modified_snapshot_ && index >= modified_snapshot_->reset_begin &&
                    index < modified_snapshot_->reset_end) { return true; }
                const auto &ops = element_type_.ops_ref();
                if (!ops.is_target_link) { return ops.tracking_impl(ops.context, child_memory(index))->cleared_at(delta_time_); }
                return modified_snapshot_ && index < modified_snapshot_->cleared_links.size() &&
                       modified_snapshot_->cleared_links[index];
            }

            void record_child_modified(std::size_t index, DateTime modified_time)
            {
                validity_.changed(index);
                // A stale record cannot join the ring either (re-appending an
                // already-linked entry would corrupt it), so it is dropped.
                if (modified_time < delta_time()) { return; }
                prepare_delta(modified_time);
                // A saved child can still be written after truncation. The
                // ring hides absent positions until they return, and another
                // write in this window may coalesce without reaching us.
                if (index >= retained_size()) { return; }

                // Child tracking notifies its parent only on the first mutation
                // at a given evaluation time. Append its index to the ring so
                // readers see children in notification order.
                auto &entry = elements_[index];
                invalidate_modified_snapshot();
                if (entry.next_modified != no_modified_index) { return; }
                if (modified_tail_ == no_modified_index)
                {
                    entry.next_modified = index;
                }
                else
                {
                    auto &tail = elements_[modified_tail_];
                    entry.next_modified = tail.next_modified;
                    tail.next_modified = index;
                }
                modified_tail_ = index;
            }

            [[nodiscard]] bool cancel_child_modified(std::size_t index, DateTime modified_time)
            {
                if (modified_time == MIN_DT || delta_time_ != modified_time ||
                    tracking_.last_modified_time != modified_time ||
                    tracking_.last_empty_delta_time == modified_time)
                {
                    return false;
                }
                if (index < elements_.size() && elements_[index].next_modified != no_modified_index)
                {
                    validity_.changed(index);
                    invalidate_modified_snapshot();
                    if (elements_[index].next_modified == index)
                    {
                        elements_[index].next_modified = no_modified_index;
                        modified_tail_                 = no_modified_index;
                    }
                    else
                    {
                        std::size_t prev = modified_tail_;
                        while (elements_[prev].next_modified != index)
                        {
                            prev = elements_[prev].next_modified;
                        }
                        elements_[prev].next_modified = elements_[index].next_modified;
                        if (modified_tail_ == index) { modified_tail_ = prev; }
                        elements_[index].next_modified = no_modified_index;
                    }
                }
                if (this->size() != previous_size_ || modified_tail_ != no_modified_index) { return false; }
                DateTime    max_child_time = MIN_DT;
                const auto &ops            = element_type_.ops_ref();
                for (std::size_t i = 0; i < this->size(); ++i)
                {
                    const auto *child_tracking = ops.tracking_impl(ops.context, child_memory(i));
                    if (child_tracking->last_modified_time == modified_time ||
                        child_tracking->cleared_at(modified_time))
                    {
                        return false;
                    }
                    if (child_tracking->last_modified_time > max_child_time)
                    {
                        max_child_time = child_tracking->last_modified_time;
                    }
                }
                tracking_.last_modified_time = max_child_time;
                return true;
            }

            // Consumers address the modified set by ordinal -- that is the Range
            // protocol -- and a ring can only be walked, so answering each
            // ordinal from the head made every reader of m modified elements
            // cost m * m. Both answers come from one snapshot of the visible
            // ring, rebuilt only when what it depends on has changed.
            [[nodiscard]] std::size_t modified_index_count() const noexcept
            {
                constexpr auto unavailable = static_cast<std::size_t>(-1);
                const auto snapshot_size =
                    fallback_on_exception(unavailable, [&] { return modified_snapshot().visible.size(); });
                if (snapshot_size != unavailable) { return snapshot_size; }

                // Out of memory for the snapshot: count the ring directly.
                std::size_t count = 0;
                for_each_modified_index([&](std::size_t) {
                    ++count;
                    return true;
                });
                return count;
            }

            [[nodiscard]] std::size_t modified_index_at(std::size_t ordinal) const
            {
                const auto &visible = modified_snapshot().visible;
                if (ordinal >= visible.size())
                {
                    throw std::out_of_range("dynamic TSL modified index ordinal is out of range");
                }
                return visible[ordinal];
            }

            /**
             * Whether the open window describes the parent's current tick.
             *
             * The structural delta is only meaningful while the storage's
             * window and the parent's last modification agree, exactly as the
             * modified ring is.
             */
            [[nodiscard]] bool structural_delta_current() const noexcept
            {
                const auto window = delta_time();
                return window != MIN_DT && window == tracking_.last_modified_time;
            }

            [[nodiscard]] std::size_t added_index_count() const noexcept
            {
                if (!structural_delta_current() || this->size() <= previous_size_) { return 0; }
                return this->size() - previous_size_;
            }

            [[nodiscard]] std::size_t added_index_at(std::size_t ordinal) const
            {
                if (ordinal >= added_index_count())
                {
                    throw std::out_of_range("dynamic TSL added index ordinal is out of range");
                }
                return previous_size_ + ordinal;
            }

            [[nodiscard]] std::size_t removed_index_count() const noexcept
            {
                if (!structural_delta_current() || previous_size_ <= this->size()) { return 0; }
                return previous_size_ - this->size();
            }

            [[nodiscard]] std::size_t removed_index_at(std::size_t ordinal) const
            {
                if (ordinal >= removed_index_count())
                {
                    throw std::out_of_range("dynamic TSL removed index ordinal is out of range");
                }
                return this->size() + ordinal;
            }

            enum class ChildChange { None, Updated, Removed };

            [[nodiscard]] ChildChange child_change(std::size_t index) const
            {
                const auto time = tracking_.last_modified_time;
                if (time == MIN_DT) { return ChildChange::None; }
                const auto &ops = element_type_.ops_ref();
                const auto *data = child_memory(index);
                const auto &child = *ops.tracking_impl(ops.context, data);
                if (child.cleared_at(time)) { return ChildChange::Removed; }
                if (child.last_modified_time != time) { return ChildChange::None; }
                // Forwarding links stamp the notification even when their producer
                // cleared its value. Keep the link clock for sampled updates.
                if (ops.is_target_link)
                {
                    const auto producer = ts_input_seams::target_link_producer_view(ops.context, data);
                    if (!producer.valid() || (!producer.has_current_value() && producer.last_modified_time() == MIN_DT))
                    {
                        const auto edit = ts_input_seams::target_link_vacant_edit(ops.context, data, producer, time);
                        if (edit == ts_input_seams::VacantEdit::Clear) { return ChildChange::Removed; }
                        if (edit == ts_input_seams::VacantEdit::List) { return ChildChange::Updated; }
                        // Keyed input followers can still carry transition removals (TS-15).
                        const bool keyed_input = element_type_.role() != TypeRole::Output &&
                                                 (ops.kind == TSTypeKind::TSS || ops.kind == TSTypeKind::TSD);
                        if (!keyed_input || !ts_input_seams::target_link_transition(ops.context, data, time))
                        {
                            return ChildChange::None;
                        }
                    }
                }
                return ChildChange::Updated;
            }

            [[nodiscard]] bool child_updated(std::size_t index) const
            {
                return child_change(index) == ChildChange::Updated;
            }

            const std::vector<std::size_t> &published() const { return modified_snapshot().published; }
            const std::int64_t             *changed_size() const {
                if (!structural_delta_current() || this->size() == previous_size_) return nullptr;
                return &live_size_;
            }

            void subscribe_slots(SlotObserver *observer)
            {
                if (!modified_snapshot_) { modified_snapshot_ = std::make_unique<ModifiedSnapshot>(); }
                modified_snapshot_->slots.add(observer);
            }

            void unsubscribe_slots(SlotObserver *observer) noexcept
            {
                if (modified_snapshot_) { modified_snapshot_->slots.remove(observer); }
            }

            /** Grow the live list, constructing elements or reusing retained ones. */
            void ensure_size(std::size_t size, TSRoleTypeRef element_type, DateTime modified_time)
            {
                if (size <= this->size()) { return; }
                resize(size, element_type, modified_time);
            }

            /** Set the live list length, growing or truncating. */
            void restore_size(std::size_t size, TSRoleTypeRef element_type)
            {
                if (this->size() != 0 || !elements_.empty())
                    throw std::invalid_argument("dynamic list checkpoint requires fresh storage");
                grow_to(size, element_type, TSLRegrowth::Reset);
                previous_size_ = size;
            }

            /** Set the live list length, growing or truncating. */
            void resize(std::size_t size, TSRoleTypeRef element_type, DateTime modified_time,
                        TSLRegrowth regrowth = TSLRegrowth::Reset)
            {
                if (modified_time == MIN_DT)
                {
                    throw std::invalid_argument(
                        "dynamic TSL resize requires a concrete evaluation time");
                }
                validity_.changed();
                prepare_delta(modified_time);
                if (size > this->size()) { grow_to(size, element_type, regrowth); }
                else if (size < this->size())
                {
                    // The caller chooses the policy on growth. Capture routes
                    // before stop detaches them, including links nested in
                    // owned containers. Plain values need no saved state.
                    if (element_type_.role() == TypeRole::Output)
                    {
                        for (auto i = size; i < this->size(); ++i)
                            detail::retain_bindings(TSDataView{element_type_, child_memory(i)}, delta_time());
                    }
                    truncate_to(size);
                }
            }

            template <typename Valid>
            bool any_valid(Valid valid) const { return validity_.any(size(), valid); }

            [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept
            {
                DynamicStorageMetrics result{
                    .live_bytes = elements_.size() * sizeof(DynamicTSLElement),
                    .reserved_bytes = elements_.capacity() * sizeof(DynamicTSLElement),
                };
                if (modified_snapshot_)
                {
                    const auto &cache = *modified_snapshot_;
                    result.live_bytes += sizeof(cache) + (cache.visible.size() + cache.published.size()) * sizeof(std::size_t);
                    result.reserved_bytes += sizeof(cache) + (cache.visible.capacity() + cache.published.capacity()) * sizeof(std::size_t);
                    result.live_bytes += cache.cleared_links.size();
                    result.reserved_bytes += cache.cleared_links.capacity();
                    result += cache.slots.dynamic_storage_metrics();
                }
                const auto *ops = element_type_.ops();
                for (const auto &element : elements_)
                {
                    const auto bytes = element.value.plan()->layout.size;
                    result.live_bytes += bytes;
                    result.reserved_bytes += bytes;
                    if (ops != nullptr)
                    {
                        result += ops->dynamic_storage_metrics_impl(
                            ops->context, element.value.data());
                    }
                }
                return result;
            }

          private:
            /** Everything the visible modified sequence is a function of. The
                window and the tail identify the ring's contents, because a
                window only appends and never appends an element twice; the
                live size decides which members are reported as removed instead;
                the tracked time decides whether the window is current at all. */
            struct ModifiedSnapshotKey
            {
                DateTime     window{MIN_DT};
                std::size_t  tail{0};
                std::size_t  live_size{0};
                DateTime     tracked{MIN_DT};
                bool         operator==(const ModifiedSnapshotKey &) const = default;
            };

            struct ModifiedSnapshot
            {
                SlotObserverList          slots{};
                ModifiedSnapshotKey      key{};
                std::vector<std::size_t> visible{};
                std::vector<std::size_t> published{};
                std::vector<std::uint8_t> cleared_links{};
                bool                     valid{false};
                // Retained before the last whole-owner reset: clear on revival.
                std::size_t              reset_begin{0};
                std::size_t              reset_end{0};
            };

            [[nodiscard]] const ModifiedSnapshot &modified_snapshot() const
            {
                const ModifiedSnapshotKey key{delta_time_, modified_tail_, this->size(), tracking_.last_modified_time};
                // The first ordinal read or slot subscription allocates this state.
                if (!modified_snapshot_) { modified_snapshot_ = std::make_unique<ModifiedSnapshot>(); }
                auto &snapshot = *modified_snapshot_;
                if (!snapshot.valid || !(snapshot.key == key))
                {
                    snapshot.valid = false;
                    snapshot.visible.clear();
                    snapshot.published.clear();
                    for_each_modified_index([&](std::size_t index) {
                        snapshot.visible.push_back(index);
                        if (child_updated(index)) { snapshot.published.push_back(index); }
                        return true;
                    });
                    snapshot.key   = key;
                    snapshot.valid = true;
                }
                return snapshot;
            }

            /** Visit live ring members in notification order; ``fn`` returns
                false to stop. */
            template <typename Fn> void for_each_modified_index(Fn &&fn) const
            {
                if (delta_time_ != tracking_.last_modified_time || modified_tail_ == no_modified_index) { return; }

                const auto first = elements_[modified_tail_].next_modified;
                auto index = first;
                do
                {
                    // A child modified and then truncated in the same window
                    // is reported as REMOVED, not modified.
                    if (index < this->size() && !fn(index)) { return; }
                    index = elements_[index].next_modified;
                } while (index != first);
            }

            void grow_to(std::size_t size, TSRoleTypeRef element_type, TSLRegrowth regrowth)
            {
                if (element_type.record() == nullptr)
                    throw std::logic_error("dynamic TSL elements require canonical TypeRecords");
                if (element_type.schema() == nullptr || element_type.plan() == nullptr)
                    throw std::logic_error("dynamic TSL element type is not resolved");
                if (element_type_ && element_type_ != element_type)
                    throw std::logic_error("dynamic TSL element type cannot change after growth");
                const auto old_extent = elements_.size();
                const auto old_size = this->size();
                const bool newly_bound = !element_type_ && size > old_extent;
                if (newly_bound) { element_type_ = element_type; }
                auto binding_rollback = UnwindCleanupGuard([&] {
                    while (elements_.size() > old_extent)
                    {
                        elements_.pop_back();
                    }
                    if (newly_bound) { element_type_ = {}; }
                });
                // Retained elements below `size` come back in place: the child
                // and its ordinal key are already constructed.
                while (elements_.size() < size)
                {
                    const auto index = elements_.size();
                    elements_.emplace_back(*element_type.record(), index);
                    detail::attach_owned_ts_data_parents(TSDataView{element_type_, elements_.back().value.data()});
                }
                if (modified_snapshot_)
                {
                    auto &pending = *modified_snapshot_;
                    const auto end = std::min(size, pending.reset_end);
                    while (pending.reset_begin < end)
                    {
                        TSDataView child{element_type_, child_memory(pending.reset_begin)};
                        detail::invalidate_replaced_value(child, delta_time());
                        ++pending.reset_begin;
                    }
                }
                live_size_ = static_cast<std::int64_t>(size);
                auto size_rollback = UnwindCleanupGuard([&] { live_size_ = static_cast<std::int64_t>(old_size); });
                // By default a returning position is a new member (#2448).
                // Keep leaves the child untouched, including any earlier edits
                // in this window. Whole-owner resets above still apply. A link
                // holds its own route: an outer list may have stopped it, so
                // only the walk can tell whether there is one to restore.
                if (regrowth == TSLRegrowth::Reset || element_type_.role() == TypeRole::Output)
                {
                    for (std::size_t index = old_size; index < std::min(size, old_extent); ++index)
                    {
                        TSDataView child{element_type_, child_memory(index)};
                        if (regrowth == TSLRegrowth::Reset) { detail::invalidate_replaced_value(child, delta_time()); }
                        else { detail::revive_bindings(child, delta_time()); }
                    }
                }
                if (modified_snapshot_ && !modified_snapshot_->slots.empty())
                {
                    auto &slots = modified_snapshot_->slots;
                    std::size_t next = old_size;
                    auto rollback = UnwindCleanupGuard([&] {
                        while (next > old_size) { slots.notify_remove(--next); }
                    });
                    while (next < size) { slots.notify_insert(next++); }
                    rollback.release();
                }
                size_rollback.release();
                binding_rollback.release();
            }

            void truncate_to(std::size_t size) noexcept
            {
                for (std::size_t index = size; index < this->size(); ++index)
                {
                    if (modified_snapshot_) { modified_snapshot_->slots.notify_remove(index); }
                    detail::stop_owned_ts_data_tree(TSDataView{element_type_, elements_[index].value.data()});
                }
                live_size_ = static_cast<std::int64_t>(size);
            }

            /** Invalidate and destroy the tail retained by the closing window. */
            void flush_retained() noexcept
            {
                while (elements_.size() > this->size())
                {
                    detail::invalidate_owned_ts_data_tree(
                        TSDataView{element_type_, elements_.back().value.data()});
                    elements_.pop_back();
                }
            }

            TSRoleTypeRef                   element_type_{};
            TSDataTracking                    tracking_{};
            // A relay may detach a sibling while the elements are being destroyed.
            // Keep the modified ring's snapshot alive until all children are gone.
            mutable std::unique_ptr<ModifiedSnapshot> modified_snapshot_{};
            // Handles may move as the vector grows, but the child TSData bytes
            // must not. The heap-only policy above keeps published child
            // addresses stable while preserving vector locality for handles.
            std::vector<DynamicTSLElement> elements_{};
            DateTime                       delta_time_{MIN_DT};
            std::size_t                    modified_tail_{no_modified_index};
            std::int64_t                    live_size_{0};
            std::size_t                     previous_size_{0};
            ListValidity                    validity_{};
        };

        void dynamic_list_storage_construct(void *dst, const void *)
        {
            std::construct_at(static_cast<DynamicTSLStorage *>(dst));
        }

        void dynamic_list_storage_destroy(void *memory, const void *) noexcept
        {
            std::destroy_at(static_cast<DynamicTSLStorage *>(memory));
        }

        struct DynamicListPlanEntry
        {
            std::unique_ptr<MemoryUtils::StoragePlan> storage_plan{};
            const MemoryUtils::StoragePlan        *root_plan{nullptr};
        };

        [[nodiscard]] std::unordered_map<const TSValueTypeMetaData *, std::unique_ptr<DynamicListPlanEntry>> &
        dynamic_list_plan_entries() noexcept
        {
            static std::unordered_map<const TSValueTypeMetaData *, std::unique_ptr<DynamicListPlanEntry>> entries;
            return entries;
        }

        [[nodiscard]] TypeSystemRecursiveMutex &dynamic_list_plan_mutex() noexcept
        {
            static TypeSystemRecursiveMutex mutex;
            return mutex;
        }

        [[nodiscard]] const DynamicTSLStorage &storage(const void *memory)
        {
            if (memory == nullptr) { throw std::logic_error("dynamic TSL TSData requires live storage"); }
            return *MemoryUtils::cast<DynamicTSLStorage>(memory);
        }

        [[nodiscard]] DynamicTSLStorage &storage(void *memory)
        {
            if (memory == nullptr) { throw std::logic_error("dynamic TSL TSData requires live storage"); }
            return *MemoryUtils::cast<DynamicTSLStorage>(memory);
        }

        [[nodiscard]] const TSDataOps &child_ops(TSRoleTypeRef child)
        {
            return child.ops_ref();
        }

        struct DynamicTSLContext
        {
            friend struct hgraph::ts_data_plan_factory_detail::ListDeltaProjection<DynamicTSLContext>;
            const TSValueTypeMetaData      *schema{nullptr};
            const MemoryUtils::StoragePlan *plan{nullptr};
            FixedTSLDataLayout              list_layout{};
            IndexedTSDataOps                ops{};
            ts_data_detail::CurrentDeltaProjection current_delta{};
            IndexedValueOps                 value_list_ops{};
            MapValueOps                     delta_map_ops{};
            SetValueOps                     delta_key_set_ops{};
            SetValueOps                     removed_set_ops{};
            IndexedValueOps                 list_delta_bundle_ops{};
            ValueTypeRef removed_owned_binding{};
            TSRoleTypeRef                 element_type{};
            TypeRole                        role{TypeRole::Invalid};
            bool                            embedded{false};
            ValueTypeRef element_value_binding{nullptr};
            ValueTypeRef element_owning_binding{nullptr};
            ValueTypeRef list_owning_binding{nullptr};
            ValueTypeRef element_delta_binding{nullptr};
            ValueTypeRef ordinal_key_binding{nullptr};
            ValueTypeRef delta_key_set_binding{nullptr};
            ValueTypeRef removed_set_binding{nullptr};
            ValueTypeRef modified_map_binding{nullptr};

            DynamicTSLContext(const TSValueTypeMetaData &schema_,
                              const MemoryUtils::StoragePlan &plan_,
                              TSRoleTypeRef element_type_,
                              TypeRole role_,
                              bool embedded_)
                : schema(&schema_), plan(&plan_), element_type(element_type_), role(role_), embedded(embedded_)
            {
                const auto &element_ops = child_ops(element_type);
                const auto *element_layout = element_ops.layout_impl(element_ops.context);
                if (element_layout == nullptr)
                {
                    throw std::logic_error("dynamic TSL element layout is not resolved");
                }

                element_value_binding = element_layout->value_binding;
                element_owning_binding = value_owning_type(element_value_binding);
                list_owning_binding = compact_list_type(element_owning_binding, *schema->value_schema);
                element_delta_binding = element_layout->delta_binding;
                if (element_value_binding == nullptr || element_delta_binding == nullptr)
                {
                    throw std::logic_error("dynamic TSL element value/delta bindings are not resolved");
                }

                list_layout.element_type   = element_type;
                list_layout.element_layout  = element_layout;
                list_layout.element_count   = 0;
                list_layout.value_offset    = 0;
                list_layout.tracking_offset = 0;

                configure_ts_ops();
                configure_value_ops();
            }

            void bind_surfaces()
            {
                const auto *value_schema = schema->value_schema;
                const auto *delta_schema = schema->delta_value_schema;
                if (value_schema == nullptr || delta_schema == nullptr)
                {
                    throw std::logic_error("dynamic TSL schemas are not populated");
                }
                if (value_schema->value_kind() != ValueTypeKind::List)
                {
                    throw std::logic_error("dynamic TSL requires a List value schema");
                }
                if (delta_schema->value_kind() != ValueTypeKind::Bundle || delta_schema->field_count != 3)
                {
                    throw std::logic_error("dynamic TSL delta schema must be Bundle{removed, modified, size_modified}");
                }
                const ValueTypeMetaData *removed_schema  = delta_schema->fields[0].type;
                const ValueTypeMetaData *modified_schema = delta_schema->fields[1].type;
                if (removed_schema == nullptr || modified_schema == nullptr ||
                    removed_schema->value_kind() != ValueTypeKind::Set ||
                    modified_schema->value_kind() != ValueTypeKind::Map)
                {
                    throw std::logic_error("dynamic TSL delta schema requires a removal set and an indexed child-delta map");
                }

                list_layout.value_binding = intern_value_type(*value_schema, *plan, value_list_ops);

                ordinal_key_binding = ValuePlanFactory::instance().type_for(modified_schema->key_type);
                if (ordinal_key_binding == nullptr)
                {
                    throw std::logic_error("dynamic TSL ordinal key binding is not resolved");
                }
                const auto *key_set_schema = TypeRegistry::instance().set(modified_schema->key_type);
                delta_key_set_binding = intern_value_type(*key_set_schema, *plan, delta_key_set_ops);
                removed_owned_binding = ValuePlanFactory::instance().type_for(removed_schema);
                removed_set_binding   = intern_value_type(*removed_schema, *plan, removed_set_ops);
                modified_map_binding  = intern_value_type(*modified_schema, *plan, delta_map_ops);
                list_layout.delta_binding = intern_value_type(*delta_schema, *plan, list_delta_bundle_ops);
                list_layout.canonical_delta_binding = ts_data_detail::canonical_delta_binding_for(*schema);
                const auto label = ts_labels::record_label(ts_labels::Family::TSLDynamic, role,
                    embedded ? ts_labels::Position::Embedded : ts_labels::Position::Root);
                current_delta.bind_list(intern_ts_type(*schema, role, *plan, ops, label),
                    [](const void *, const void *m, std::size_t i) -> const std::int64_t & {
                        return storage(m).ordinal_key(i);
                    },
                    [](const void *m) { return storage(m).current_size(); });
            }

            [[nodiscard]] static const detail::TSDataOwnershipOps &ownership_ops() noexcept
            {
                static const detail::TSDataOwnershipOps ops{
                    .child_count = &owned_child_count,
                    .child_at = &owned_child_at,
                    .child_alive_at = [](const void *, const void *memory, std::size_t index, DateTime now) noexcept {
                        const auto &store = storage(memory);
                        return index < store.size() || (index < store.retained_size() && store.delta_time() == now);
                    },
                    .discard_contents = [](const void *, void *memory, DateTime now, bool) {
                        storage(memory).discard_contents(now);
                        return true;
                    },
                    .discard_child_history = [](const void *, void *memory, DateTime now, bool) {
                        storage(memory).discard_retained(now);
                    },
                    .cancel_child_modified = &dynamic_cancel_child_modified,
                };
                return ops;
            }

            /** Ownership walks cover the RETAINED extent, not just the live
                list: the truncated tail is still owned until the delta window
                rolls, and destruction must reach it. */
            [[nodiscard]] static std::size_t owned_child_count(const void *, const void *memory) noexcept
            {
                return memory != nullptr ? storage(memory).retained_size() : 0;
            }

            [[nodiscard]] static detail::TSDataOwnedChild owned_child_at(const void *context,
                                                                         void *memory,
                                                                         std::size_t index) noexcept
            {
                if (context == nullptr || memory == nullptr) { return {}; }
                const auto *state = ctx(context);
                auto &store = storage(memory);
                if (index >= store.retained_size()) { return {}; }
                return detail::TSDataOwnedChild{
                    .type = state->element_type,
                    .data = store.child_memory(index),
                    .parent_child_id = index,
                    .attach_parent = true,
                    .retained_after_removal = index >= store.size(),
                };
            }

          private:
            [[nodiscard]] static bool checkpoint_eligible(const TSDataView &view, const TSCheckpointContext *context)
            {
                const auto *state = ctx(view.ops().context);
                TSData prototype{state->element_type};
                return ts_checkpoint_eligible(prototype.view(), context);
            }

            [[nodiscard]] static TSCheckpointImage checkpoint_capture(const TSDataView &view, const TSCheckpointContext *context)
            {
                TSCheckpointImage image;
                image.schema = view.schema();
                image.last_modified_time = view.last_modified_time();
                image.children.reserve(view.indexed_child_count());
                for (std::size_t i = 0; i < view.indexed_child_count(); ++i)
                    image.children.push_back(capture_ts_checkpoint(view.indexed_child_at(i), context));
                return image;
            }

            static void checkpoint_validate(const TSDataView &view, const TSCheckpointImage &image, const TSCheckpointContext *context)
            {
                ts_checkpoint_detail::validate_header(view, image);
                const auto *state = ctx(view.ops().context);
                const auto &store = storage(view.data());
                if (store.size() != 0 || store.retained_size() != 0 || image.payload.has_value() ||
                    !image.keys.empty() || !image.slots.empty() || !image.free_slots.empty() ||
                    !image.published.empty() || image.slot_capacity != 0 ||
                    image.key_set_last_modified_time != MIN_DT)
                    throw std::invalid_argument("dynamic list checkpoint shape or fresh target mismatch");
                for (const auto &child : image.children)
                {
                    if (child.last_modified_time > image.last_modified_time)
                        throw std::invalid_argument("dynamic list checkpoint child timestamp exceeds its parent");
                    TSData prototype{state->element_type};
                    validate_ts_checkpoint(prototype.view(), child, context);
                }
            }

            static void checkpoint_restore(const TSDataView &view, const TSCheckpointImage &image, const TSCheckpointContext *context)
            {
                const auto *state = ctx(view.ops().context);
                auto &store = storage(view.mutable_data());
                store.restore_size(image.children.size(), state->element_type);
                for (std::size_t i = 0; i < image.children.size(); ++i)
                {
                    TSDataView child{state->element_type, store.child_memory(i)};
                    detail::attach_owned_ts_data_parent(child.borrowed_ref(), view, i);
                    ts_checkpoint_detail::restore_validated(child, image.children[i], context);
                }
                store.mutable_tracking().last_modified_time = image.last_modified_time;
                store.mutable_tracking().last_empty_delta_time = MIN_DT;
            }

            [[nodiscard]] static const TSCheckpointOps &checkpoint_ops() noexcept
            {
                static const TSCheckpointOps ops{
                    checkpoint_eligible, checkpoint_capture, checkpoint_validate, checkpoint_restore,
                };
                return ops;
            }

            void configure_ts_ops()
            {
                ops = IndexedTSDataOps{};
                TSDataOps &base_ops = ops;
                base_ops = TSDataOps{
                    .context                   = this,
                    .kind                      = TSTypeKind::TSL,
                    .allows_mutation           = true,
                    .ownership_ops             = &ownership_ops(),
                    .current_state_ops =
                        &ts_current_state_detail::current_state_ops_for(*schema),
                    .checkpoint_ops = &checkpoint_ops(),
                    .layout_impl               = &dynamic_layout,
                    .tracking_impl             = &dynamic_tracking,
                    .mutable_tracking_impl     = &dynamic_mutable_tracking,
                    .has_current_value_impl    = &dynamic_has_current_value,
                    .all_valid_impl            = &dynamic_all_valid,
                    .dynamic_storage_metrics_impl = &dynamic_storage_metrics,
                    .current_delta_view_impl   = [](const void *c, const void *m) { return ctx(c)->current_delta.view(m); },
                    .value_memory_impl         = &dynamic_value_memory,
                    .mutable_value_memory_impl = &dynamic_mutable_value_memory,
                    .delta_memory_impl         = &dynamic_delta_memory,
                    .mutable_delta_memory_impl = &dynamic_mutable_delta_memory,
                    .record_child_modified_impl = &dynamic_record_child_modified,
                    .copy_value_from_impl      = &dynamic_copy_value_from,
                    .move_value_from_impl      = &dynamic_move_value_from,
                    .empty_delta_impl          = &ts_data_detail::empty_delta_tsl,
                    .capture_delta_impl        = &ts_data_detail::capture_delta_tsl,
                    .delta_has_effect_impl     = &ts_data_detail::delta_has_effect_tsl,
                    .apply_delta_impl          = &ts_data_detail::apply_delta_tsl,
                    .indexed_child_count_impl  = &dynamic_indexed_size,
                    .indexed_child_binding_impl = &dynamic_indexed_element_binding,
                    .indexed_child_memory_impl = &dynamic_indexed_element_memory,
                    .mutable_indexed_child_memory_impl = &dynamic_mutable_indexed_element_memory,
                    .indexed_child_growth      = true,
                    .python_family             = PythonTSDataFamily::list,
                    .from_python_impl          = &python_ops_detail::forwarder<&PythonOps::TSData::dynamic_from_python>::call,
                    .to_python_impl            = &python_ops_detail::forwarder<&PythonOps::TSData::dynamic_to_python>::call,
                    .delta_to_python_impl      = &python_ops_detail::forwarder<&PythonOps::TSData::dynamic_delta_to_python>::call,
                    .value_as_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::dynamic_value_as_delta_to_python>::call,
                    .moved_delta_to_python_impl =
                        &python_ops_detail::forwarder<&PythonOps::TSData::moved_list_delta_to_python>::call,
                };
                ops.size_impl                   = &dynamic_indexed_size;
                ops.modified_index_count_impl   = &dynamic_modified_index_count;
                ops.modified_index_at_impl      = &dynamic_modified_index_at;
                ops.element_binding_impl        = &dynamic_indexed_element_binding;
                ops.element_memory_impl         = &dynamic_indexed_element_memory;
                ops.mutable_element_memory_impl = &dynamic_mutable_indexed_element_memory;
                ops.removed_positions_impl = &ListDeltaProjection<DynamicTSLContext>::removed_indices;
                ops.structural_delta_impl       = &dynamic_structural_delta;
                ops.retained_element_memory_impl = &dynamic_retained_element_memory;
                ops.resize_impl                 = &dynamic_resize;
            }

            void configure_value_ops()
            {
                value_list_ops = IndexedValueOps{
                    {ValueOpsKind::Indexed, this, false, &dynamic_value_hash, &dynamic_value_equals,
                     &dynamic_value_compare,
                     &dynamic_value_to_string
                     ,
                     &python_ops_detail::forwarder<&PythonOps::TSData::dynamic_value_projection_to_python>::call
                    },
                    &dynamic_value_size,
                    &dynamic_value_element_at,
                    &dynamic_value_element_binding,
                    &dynamic_value_make_range,
                    nullptr,
                };
                value_list_ops.owning_type_impl      = &list_owner;
                value_list_ops.copy_construct_view_impl = &dynamic_value_copy_construct_view;
                value_list_ops.copy_assign_view_impl    = &dynamic_value_copy_assign_view;
                value_list_ops.dynamic_storage_metrics_impl = &dynamic_storage_metrics;

                delta_map_ops = MapValueOps{
                    {{ValueOpsKind::Map, this, false, &dynamic_delta_map_hash, &dynamic_delta_map_equals,
                      &dynamic_delta_map_compare,
                      &dynamic_delta_map_to_string
                      ,
                      &python_ops_detail::forwarder<&PythonOps::TSData::dynamic_delta_projection_to_python>::call
                     },
                     &dynamic_delta_map_size,
                     &dynamic_delta_map_key_at_index,
                     &dynamic_delta_map_key_binding,
                     &dynamic_delta_map_make_keys_range,
                     nullptr},
                    &dynamic_delta_map_contains,
                    &dynamic_delta_map_value_at,
                    &dynamic_delta_map_value_at_index,
                    &dynamic_delta_map_value_binding,
                    &dynamic_delta_map_make_keys_range,
                    &dynamic_delta_map_make_values_range,
                    &dynamic_delta_map_make_kv_range,
                    &dynamic_delta_map_key_set,
                };
                delta_map_ops.owning_type_impl      = &canonical_value_binding;
                delta_map_ops.copy_construct_view_impl = &dynamic_delta_map_copy_construct_view;
                delta_map_ops.copy_assign_view_impl    = &dynamic_delta_map_copy_assign_view;

                delta_key_set_ops = SetValueOps{
                    {{ValueOpsKind::Set, this, false, &dynamic_delta_key_set_hash, &dynamic_delta_key_set_equals,
                      &dynamic_delta_key_set_compare, &dynamic_delta_key_set_to_string
                      ,
                      &python_ops_detail::forwarder<&PythonOps::TSData::dynamic_delta_key_set_projection_to_python>::call
                     },
                     &dynamic_delta_map_size,
                     &dynamic_delta_map_key_at_index,
                     &dynamic_delta_map_key_binding,
                     &dynamic_delta_map_make_keys_range,
                     nullptr},
                    &dynamic_delta_key_set_contains,
                };
                delta_key_set_ops.owning_type_impl      = &canonical_value_binding;
                delta_key_set_ops.copy_construct_view_impl = &dynamic_delta_key_set_copy_construct_view;
                delta_key_set_ops.copy_assign_view_impl    = &dynamic_delta_key_set_copy_assign_view;

                ListDeltaProjection<DynamicTSLContext>::configure(*this);
            }

            [[nodiscard]] static const DynamicTSLContext *ctx(const void *context) noexcept
            {
                return static_cast<const DynamicTSLContext *>(context);
            }


            [[nodiscard]] static const TSDataLayout *dynamic_layout(const void *context) noexcept
            {
                return &ctx(context)->list_layout;
            }

            [[nodiscard]] static const TSDataTracking *dynamic_tracking(const void *, const void *memory) noexcept
            {
                return &storage(memory).tracking();
            }

            [[nodiscard]] static TSDataTracking *dynamic_mutable_tracking(const void *, void *memory) noexcept
            {
                return &storage(memory).mutable_tracking();
            }

            [[nodiscard]] static bool dynamic_has_current_value(const void *context, const void *memory)
            {
                const auto &store = storage(memory);
                if (store.tracking().last_modified_time == MIN_DT) { return false; }
                if (store.size() == 0) { return true; }
                const auto &ops = child_ops(ctx(context)->element_type);
                const auto has_value = [&](std::size_t i) { return ops.has_current_value_impl(ops.context, store.child_memory(i)); };
                if (ops.kind == TSTypeKind::TS && !ops.is_target_link && !ops.is_input_binding) {
                    return store.any_valid(has_value);
                }
                for (std::size_t i = 0; i < store.size(); ++i) {
                    if (has_value(i)) { return true; }
                }
                return false;
            }

            // One-level check: ask each direct child for ``valid``, not for its
            // own ``all_valid``. See fixed_all_valid for the contract.
            [[nodiscard]] static bool dynamic_all_valid(const void *context, const void *memory)
            {
                if (storage(memory).tracking().last_modified_time == MIN_DT) { return false; }

                const auto *state = ctx(context);
                const auto &store = storage(memory);
                const auto &ops   = child_ops(state->element_type);
                for (std::size_t index = 0; index < store.size(); ++index)
                {
                    if (!ops.has_current_value_impl(ops.context, store.child_memory(index)))
                    {
                        return false;
                    }
                }
                return true;
            }

            [[nodiscard]] static DynamicStorageMetrics dynamic_storage_metrics(
                const void *, const void *memory) noexcept
            {
                return memory != nullptr ? storage(memory).dynamic_storage_metrics()
                                         : DynamicStorageMetrics{};
            }

            [[nodiscard]] static const void *dynamic_value_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *dynamic_mutable_value_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static const void *dynamic_delta_memory(const void *, const void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static void *dynamic_mutable_delta_memory(const void *, void *memory) noexcept
            {
                return memory;
            }

            [[nodiscard]] static ValueView child_value_view(const DynamicTSLContext *state,
                                                            const void *memory,
                                                            std::size_t index)
            {
                const auto &ops = child_ops(state->element_type);
                const auto *data = storage(memory).child_memory(index);
                if (!ops.has_current_value_impl(ops.context, data))
                {
                    return ValueView{state->element_value_binding, nullptr};
                }
                return ValueView{state->element_value_binding, ops.value_memory_impl(ops.context, data)};
            }

            [[nodiscard]] static ValueView child_delta_view(const DynamicTSLContext *state,
                                                            const void *memory,
                                                            std::size_t index)
            {
                const auto &ops = child_ops(state->element_type);
                const auto *data = storage(memory).child_memory(index);
                if (!storage(memory).child_updated(index))
                {
                    return ValueView{state->element_delta_binding, nullptr};
                }
                return ValueView{state->element_delta_binding, ops.delta_memory_impl(ops.context, data)};
            }

            [[nodiscard]] static ValueTypeRef
            list_owner(const void *context, ValueTypeRef)
            {
                return ctx(context)->list_owning_binding;
            }

            [[nodiscard]] static ValueTypeRef
            canonical_value_binding(const void *, ValueTypeRef view_binding)
            {
                const auto binding = ValuePlanFactory::instance().type_for(view_binding.schema());
                if (binding == nullptr)
                {
                    throw std::logic_error("dynamic TSL value surface has no canonical owning binding");
                }
                return binding;
            }

            [[nodiscard]] static std::size_t dynamic_indexed_size(const void *, const void *memory) noexcept
            {
                return storage(memory).size();
            }

            static void dynamic_record_child_modified(const void *, void *memory, std::size_t child_id,
                                                      DateTime modified_time)
            {
                storage(memory).record_child_modified(child_id, modified_time);
            }

            [[nodiscard]] static bool dynamic_cancel_child_modified(const void *, void *memory, std::size_t child_id,
                                                                    DateTime modified_time)
            {
                return storage(memory).cancel_child_modified(child_id, modified_time);
            }

            [[nodiscard]] static std::size_t dynamic_modified_index_count(const void *,
                                                                          const void *memory) noexcept
            {
                return storage(memory).modified_index_count();
            }

            [[nodiscard]] static std::size_t dynamic_modified_index_at(const void *, const void *memory,
                                                                       std::size_t ordinal)
            {
                return storage(memory).modified_index_at(ordinal);
            }

            [[nodiscard]] static TSRoleTypeRef dynamic_indexed_element_binding(const void *context,
                                                                                   const void *,
                                                                                   std::size_t) noexcept
            {
                return ctx(context)->element_type;
            }

            [[nodiscard]] static const void *dynamic_indexed_element_memory(const void *,
                                                                            const void *memory,
                                                                            std::size_t index)
            {
                const auto &store = storage(memory);
                if (index >= store.size()) { return nullptr; }
                return store.child_memory(index);
            }

            /** Live-element access only. Growth needs an evaluation time so the
                structural delta can attribute the added indices, so it goes
                through ``dynamic_resize`` (RFC 0031). */
            [[nodiscard]] static void *dynamic_mutable_indexed_element_memory(const void *,
                                                                              void *memory,
                                                                              std::size_t index)
            {
                auto &store = storage(memory);
                if (index >= store.size())
                {
                    throw std::out_of_range(
                        "dynamic TSL growth requires an evaluation time; use a timed resize");
                }
                return store.child_memory(index);
            }

            static void dynamic_resize(const void *context, void *memory, std::size_t size,
                                       DateTime modified_time, TSLRegrowth regrowth)
            {
                storage(memory).resize(size, ctx(context)->element_type, modified_time, regrowth);
            }

            [[nodiscard]] static IndexedStructuralDelta dynamic_structural_delta(
                const void *, const void *memory) noexcept
            {
                if (memory == nullptr) { return {}; }
                const auto &store = storage(memory);
                if (!store.structural_delta_current())
                {
                    return IndexedStructuralDelta{
                        .time = MIN_DT, .previous_size = store.size(), .size = store.size()};
                }
                return IndexedStructuralDelta{
                    .time          = store.delta_time(),
                    .previous_size = store.previous_size(),
                    .size          = store.size(),
                };
            }

            /** Element memory for a live OR retained (removed this window) index. */
            [[nodiscard]] static const void *dynamic_retained_element_memory(const void *,
                                                                             const void *memory,
                                                                             std::size_t index)
            {
                const auto &store = storage(memory);
                if (index >= store.retained_size()) { return nullptr; }
                return store.child_memory(index);
            }

            [[nodiscard]] static std::size_t dynamic_value_size(const void *context, const void *memory) noexcept
            {
                return dynamic_indexed_size(context, memory);
            }

            [[nodiscard]] static const void *dynamic_value_element_at(const void *context,
                                                                      const void *memory,
                                                                      std::size_t index)
            {
                return child_value_view(ctx(context), memory, index).data();
            }

            [[nodiscard]] static ValueTypeRef dynamic_value_element_binding(const void *context,
                                                                                       const void *,
                                                                                       std::size_t) noexcept
            {
                return ctx(context)->element_value_binding;
            }

            [[nodiscard]] static ValueView dynamic_value_projector(const void *context,
                                                                   const void *memory,
                                                                   std::size_t index)
            {
                return child_value_view(ctx(context), memory, index);
            }

            [[nodiscard]] static Range<ValueView> dynamic_value_make_range(const void *context, const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = dynamic_value_size(context, memory),
                    .predicate = nullptr,
                    .projector = &dynamic_value_projector,
                };
            }

            [[nodiscard]] static std::size_t view_hash(ValueView view)
            {
                if (!view.has_value())
                {
                    return std::hash<ValueTypeRef>{}(view.binding());
                }
                return view.hash();
            }

            [[nodiscard]] static std::size_t dynamic_value_hash(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &store = storage(memory);
                std::size_t seed = 0;
                for (std::size_t index = 0; index < store.size(); ++index)
                {
                    const auto child = child_value_view(state, memory, index);
                    seed = dynamic_combine_hash(seed, child.has_value() ? child.hash() : 0x9e3779b97f4a7c15ULL);
                }
                return seed;
            }

            [[nodiscard]] static bool dynamic_value_equals(const void *context,
                                                           const void *lhs,
                                                           const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    const auto *state = ctx(context);
                    const auto lhs_size = storage(lhs).size();
                    if (lhs_size != storage(rhs).size()) { return false; }
                    for (std::size_t index = 0; index < lhs_size; ++index)
                    {
                        if (!child_value_view(state, lhs, index).equals(child_value_view(state, rhs, index)))
                        {
                            return false;
                        }
                    }
                    return true;
                });
            }

            [[nodiscard]] static std::partial_ordering dynamic_value_compare(const void *context,
                                                                             const void *lhs,
                                                                             const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                return fallback_on_exception(std::partial_ordering::unordered, [&] {
                    const auto *state = ctx(context);
                    const auto lhs_size = storage(lhs).size();
                    const auto rhs_size = storage(rhs).size();
                    const auto n = std::min(lhs_size, rhs_size);
                    for (std::size_t index = 0; index < n; ++index)
                    {
                        const auto order =
                            child_value_view(state, lhs, index).compare(child_value_view(state, rhs, index));
                        if (order != 0) { return order; }
                    }
                    if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                    if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                    return std::partial_ordering::equivalent;
                });
            }

            [[nodiscard]] static std::string dynamic_value_to_string(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &store = storage(memory);
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "[");
                for (std::size_t index = 0; index < store.size(); ++index)
                {
                    if (index > 0) { fmt::format_to(std::back_inserter(out), ", "); }
                    fmt::format_to(std::back_inserter(out), "{}",
                                   child_value_view(state, memory, index).to_string());
                }
                fmt::format_to(std::back_inserter(out), "]");
                return fmt::to_string(out);
            }

            static void dynamic_value_copy_construct_view(const void *context,
                                                          const ValueTypeRef &binding,
                                                          void *dst,
                                                          const void *memory)
            {
                auto storage = build_dynamic_value_list_storage(context, binding, memory);
                std::construct_at(static_cast<ListStorage *>(dst), std::move(storage));
            }

            static void dynamic_value_copy_assign_view(const void *context,
                                                       const ValueTypeRef &binding,
                                                       void *dst,
                                                       const void *memory)
            {
                *static_cast<ListStorage *>(dst) = build_dynamic_value_list_storage(context, binding, memory);
            }

            [[nodiscard]] static ListStorage build_dynamic_value_list_storage(const void *context,
                                                                              const ValueTypeRef &binding,
                                                                              const void *memory)
            {
                const auto *state = ctx(context);
                if (binding.schema() != state->schema->value_schema ||
                    binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::List)
                {
                    throw std::logic_error("dynamic TSL value copy requires the canonical parent list schema");
                }
                const auto element_binding = state->element_owning_binding;
                if (element_binding == nullptr)
                {
                    throw std::logic_error("dynamic TSL value copy element binding is not resolved");
                }

                ListBuilder builder{element_binding};
                const auto &store = storage(memory);
                for (std::size_t index = 0; index < store.size(); ++index)
                {
                    const auto observed = child_value_view(state, memory, index);
                    if (!observed.has_value()) { builder.push_back_unset(); continue; }
                    Value child{observed};
                    if (child.binding() != element_binding)
                    {
                        throw std::logic_error("dynamic TSL value copy materialized the wrong element binding");
                    }
                    builder.push_back_copy(child.view().data());
                }
                return builder.build_storage();
            }

            [[nodiscard]] static std::size_t dynamic_delta_map_size(const void *context,
                                                                    const void *memory) noexcept
            {
                static_cast<void>(context);
                const auto    &store       = storage(memory);
                constexpr auto unavailable = static_cast<std::size_t>(-1);
                const auto     count       = fallback_on_exception(unavailable, [&] { return store.published().size(); });
                if (count != unavailable) return count;
                std::size_t valid = 0;
                for (std::size_t i = 0; i < store.size(); ++i)
                    if (store.child_updated(i)) ++valid;
                return valid;
            }

            [[nodiscard]] static std::size_t nth_modified_child(const DynamicTSLContext *state,
                                                                const void *memory,
                                                                std::size_t ordinal)
            {
                static_cast<void>(state);
                return storage(memory).published().at(ordinal);
            }

            [[nodiscard]] static const void *dynamic_delta_map_key_at_index(const void *context,
                                                                            const void *memory,
                                                                            std::size_t index)
            {
                const auto *state = ctx(context);
                const auto slot = nth_modified_child(state, memory, index);
                return &storage(memory).ordinal_key(slot);
            }

            [[nodiscard]] static ValueTypeRef dynamic_delta_map_key_binding(const void *context,
                                                                                       const void *,
                                                                                       std::size_t) noexcept
            {
                return ctx(context)->ordinal_key_binding;
            }

            [[nodiscard]] static const void *dynamic_delta_map_value_at_index(const void *context,
                                                                              const void *memory,
                                                                              std::size_t index)
            {
                const auto *state = ctx(context);
                return child_delta_view(state, memory, nth_modified_child(state, memory, index)).data();
            }

            [[nodiscard]] static ValueTypeRef dynamic_delta_map_value_binding(const void *context,
                                                                                         const void *) noexcept
            {
                return ctx(context)->element_delta_binding;
            }

            [[nodiscard]] static bool dynamic_delta_map_contains(const void *,
                                                                 const void *memory,
                                                                 const void *key)
            {
                const auto index = *MemoryUtils::cast<std::int64_t>(key);
                return index >= 0 && static_cast<std::size_t>(index) < storage(memory).size() &&
                       storage(memory).child_updated(static_cast<std::size_t>(index));
            }

            [[nodiscard]] static const void *dynamic_delta_map_value_at(const void *context,
                                                                        const void *memory,
                                                                        const void *key)
            {
                const auto *state = ctx(context);
                const auto index = *MemoryUtils::cast<std::int64_t>(key);
                if (index < 0) { return nullptr; }
                const auto slot = static_cast<std::size_t>(index);
                if (slot >= storage(memory).size())
                {
                    return nullptr;
                }
                return child_delta_view(state, memory, slot).data();
            }

            [[nodiscard]] static ValueView dynamic_delta_map_key_projector(const void *context,
                                                                           const void *memory,
                                                                           std::size_t ordinal)
            {
                const auto index = nth_modified_child(ctx(context), memory, ordinal);
                return ValueView{ctx(context)->ordinal_key_binding, &storage(memory).ordinal_key(index)};
            }

            [[nodiscard]] static ValueView dynamic_delta_map_value_projector(const void *context,
                                                                             const void *memory,
                                                                             std::size_t ordinal)
            {
                const auto index = nth_modified_child(ctx(context), memory, ordinal);
                return child_delta_view(ctx(context), memory, index);
            }

            [[nodiscard]] static std::pair<ValueView, ValueView>
            dynamic_delta_map_kv_projector(const void *context, const void *memory, std::size_t index)
            {
                return {dynamic_delta_map_key_projector(context, memory, index),
                        dynamic_delta_map_value_projector(context, memory, index)};
            }

            [[nodiscard]] static Range<ValueView> dynamic_delta_map_make_keys_range(const void *context,
                                                                                   const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = dynamic_delta_map_size(context, memory),
                    .predicate = nullptr,
                    .projector = &dynamic_delta_map_key_projector,
                };
            }

            [[nodiscard]] static Range<ValueView> dynamic_delta_map_make_values_range(const void *context,
                                                                                     const void *memory)
            {
                return Range<ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = dynamic_delta_map_size(context, memory),
                    .predicate = nullptr,
                    .projector = &dynamic_delta_map_value_projector,
                };
            }

            [[nodiscard]] static KeyValueRange<ValueView, ValueView> dynamic_delta_map_make_kv_range(
                const void *context,
                const void *memory)
            {
                return KeyValueRange<ValueView, ValueView>{
                    .context   = context,
                    .memory    = memory,
                    .limit     = dynamic_delta_map_size(context, memory),
                    .predicate = nullptr,
                    .projector = &dynamic_delta_map_kv_projector,
                };
            }

            [[nodiscard]] static SetView dynamic_delta_map_key_set(const void *context,
                                                                   ValueTypeRef,
                                                                   const void *memory)
            {
                return ValueView{ctx(context)->delta_key_set_binding, memory}.as_set();
            }

            [[nodiscard]] static std::size_t dynamic_delta_map_hash(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &store = storage(memory);
                std::size_t result = 0;
                for (const auto index : store.published())
                {
                    const auto key_hash = state->ordinal_key_binding.ops_ref().hash(&store.ordinal_key(index));
                    const auto value_hash = view_hash(child_delta_view(state, memory, index));
                    result ^= dynamic_combine_hash(key_hash, value_hash);
                }
                return result;
            }

            [[nodiscard]] static bool dynamic_delta_map_equals(const void *context,
                                                               const void *lhs,
                                                               const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    const auto *state = ctx(context);
                    const auto lhs_size = storage(lhs).size();
                    const auto rhs_size = storage(rhs).size();
                    const auto max_size = std::max(lhs_size, rhs_size);
                    if (dynamic_delta_map_size(context, lhs) != dynamic_delta_map_size(context, rhs))
                    {
                        return false;
                    }
                    for (std::size_t index = 0; index < max_size; ++index)
                    {
                        const bool lhs_modified = index < lhs_size && storage(lhs).child_updated(index);
                        const bool rhs_modified = index < rhs_size && storage(rhs).child_updated(index);
                        if (lhs_modified != rhs_modified) { return false; }
                        if (lhs_modified &&
                            !child_delta_view(state, lhs, index).equals(child_delta_view(state, rhs, index)))
                        {
                            return false;
                        }
                    }
                    return true;
                });
            }

            [[nodiscard]] static std::partial_ordering dynamic_delta_map_compare(const void *context,
                                                                                const void *lhs,
                                                                                const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                return dynamic_delta_map_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                                   : std::partial_ordering::unordered;
            }

            [[nodiscard]] static std::string dynamic_delta_map_to_string(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &store = storage(memory);
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto index : store.published())
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}: {}",
                                   store.ordinal_key(index),
                                   child_delta_view(state, memory, index).to_string());
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }

            static void dynamic_delta_map_copy_construct_view(const void *context,
                                                              const ValueTypeRef &binding,
                                                              void *dst,
                                                              const void *memory)
            {
                auto storage = build_dynamic_delta_map_storage(context, binding, memory);
                std::construct_at(static_cast<MapStorage *>(dst), std::move(storage));
            }

            static void dynamic_delta_map_copy_assign_view(const void *context,
                                                           const ValueTypeRef &binding,
                                                           void *dst,
                                                           const void *memory)
            {
                *static_cast<MapStorage *>(dst) = build_dynamic_delta_map_storage(context, binding, memory);
            }

            [[nodiscard]] static MapStorage build_dynamic_delta_map_storage(const void *context,
                                                                            const ValueTypeRef &binding,
                                                                            const void *memory)
            {
                const auto *state = ctx(context);
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Map ||
                    binding.schema() != state->modified_map_binding.schema())
                {
                    throw std::logic_error("dynamic TSL delta copy requires the canonical modified map schema");
                }
                const auto key_binding = ValuePlanFactory::instance().type_for(binding.schema()->key_type);
                const auto value_binding = ValuePlanFactory::instance().type_for(binding.schema()->element_type);
                if (key_binding == nullptr || key_binding != state->ordinal_key_binding)
                {
                    throw std::logic_error("dynamic TSL delta copy key binding is not resolved");
                }
                if (value_binding == nullptr)
                {
                    throw std::logic_error("dynamic TSL delta copy value binding is not resolved");
                }

                MapBuilder builder{key_binding, value_binding};
                const auto &store = storage(memory);
                for (const auto index : store.published())
                {
                    Value child_delta{child_delta_view(state, memory, index)};
                    if (!child_delta.has_value())
                    {
                        throw std::logic_error("dynamic TSL update has no child delta");
                    }
                    if (child_delta.binding() != value_binding)
                    {
                        throw std::logic_error("dynamic TSL delta copy materialized the wrong value binding");
                    }
                    builder.set_item_copy(&store.ordinal_key(index), child_delta.view().data());
                }
                return builder.build_storage();
            }

            [[nodiscard]] static bool dynamic_delta_key_set_contains(const void *context,
                                                                     const void *memory,
                                                                     const void *key)
            {
                return dynamic_delta_map_contains(context, memory, key);
            }

            [[nodiscard]] static std::size_t dynamic_delta_key_set_hash(const void *context, const void *memory)
            {
                const auto *state = ctx(context);
                const auto &store = storage(memory);
                std::size_t result = 0;
                for (const auto index : store.published())
                {
                    result ^= state->ordinal_key_binding.ops_ref().hash(&store.ordinal_key(index));
                }
                return result;
            }

            [[nodiscard]] static bool dynamic_delta_key_set_equals(const void *,
                                                                   const void *lhs,
                                                                   const void *rhs) noexcept
            {
                if (lhs == nullptr || rhs == nullptr) { return lhs == rhs; }
                return fallback_on_exception(false, [&] {
                    const auto lhs_size = storage(lhs).size();
                    const auto rhs_size = storage(rhs).size();
                    const auto max_size = std::max(lhs_size, rhs_size);
                    for (std::size_t index = 0; index < max_size; ++index)
                    {
                        const bool lhs_modified = index < lhs_size && storage(lhs).child_updated(index);
                        const bool rhs_modified = index < rhs_size && storage(rhs).child_updated(index);
                        if (lhs_modified != rhs_modified) { return false; }
                    }
                    return true;
                });
            }

            [[nodiscard]] static std::partial_ordering dynamic_delta_key_set_compare(const void *context,
                                                                                    const void *lhs,
                                                                                    const void *rhs) noexcept
            {
                if (const auto order = value_ops_detail::null_order(lhs, rhs)) { return *order; }
                const auto lhs_size = dynamic_delta_map_size(context, lhs);
                const auto rhs_size = dynamic_delta_map_size(context, rhs);
                if (lhs_size < rhs_size) { return std::partial_ordering::less; }
                if (lhs_size > rhs_size) { return std::partial_ordering::greater; }
                return dynamic_delta_key_set_equals(context, lhs, rhs) ? std::partial_ordering::equivalent
                                                                       : std::partial_ordering::unordered;
            }

            [[nodiscard]] static std::string dynamic_delta_key_set_to_string(const void *, const void *memory)
            {
                const auto &store = storage(memory);
                fmt::memory_buffer out;
                fmt::format_to(std::back_inserter(out), "{{");
                bool first = true;
                for (const auto index : store.published())
                {
                    if (!first) { fmt::format_to(std::back_inserter(out), ", "); }
                    first = false;
                    fmt::format_to(std::back_inserter(out), "{}", store.ordinal_key(index));
                }
                fmt::format_to(std::back_inserter(out), "}}");
                return fmt::to_string(out);
            }

            static void dynamic_delta_key_set_copy_construct_view(const void *context,
                                                                  const ValueTypeRef &binding,
                                                                  void *dst,
                                                                  const void *memory)
            {
                auto storage = build_dynamic_delta_key_set_storage(context, binding, memory);
                std::construct_at(static_cast<SetStorage *>(dst), std::move(storage));
            }

            static void dynamic_delta_key_set_copy_assign_view(const void *context,
                                                               const ValueTypeRef &binding,
                                                               void *dst,
                                                               const void *memory)
            {
                *static_cast<SetStorage *>(dst) = build_dynamic_delta_key_set_storage(context, binding, memory);
            }

            [[nodiscard]] static SetStorage build_dynamic_delta_key_set_storage(const void *context,
                                                                                const ValueTypeRef &binding,
                                                                                const void *memory)
            {
                const auto *state = ctx(context);
                if (binding.schema() == nullptr || binding.schema()->value_kind() != ValueTypeKind::Set)
                {
                    throw std::logic_error("dynamic TSL delta key-set copy requires a canonical set schema");
                }
                const auto key_binding = ValuePlanFactory::instance().type_for(binding.schema()->element_type);
                if (key_binding == nullptr || key_binding != state->ordinal_key_binding)
                {
                    throw std::logic_error("dynamic TSL delta key-set copy key binding is not resolved");
                }

                SetBuilder builder{key_binding};
                const auto &store = storage(memory);
                for (const auto index : store.published())
                {
                    builder.insert_copy(&store.ordinal_key(index));
                }
                return builder.build_storage();
            }

            // --- removed index set (delta bundle field 0, RFC 0031) ---

            ValueTypeRef canonical_delta() const { return list_layout.canonical_delta_binding; }
            std::size_t  candidate_count(const void *m) const {
                return storage(m).modified_index_count() + storage(m).removed_index_count();
            }
            std::size_t candidate(const void *m, std::size_t i) const {
                const auto &v = storage(m);
                auto count = v.modified_index_count();
                return i < count ? v.modified_index_at(i) : v.removed_index_at(i-count);
            }
            bool is_removed(const void *m, std::size_t i) const
            {
                const auto &v = storage(m);
                if (i >= v.size()) return i - v.size() < v.removed_index_count();
                return v.child_change(i) == DynamicTSLStorage::ChildChange::Removed;
            }
            const std::int64_t &index_key(const void *m,std::size_t i) const { return storage(m).ordinal_key(i); }
            const std::int64_t *changed_size(const void *m) const { return storage(m).changed_size(); }

            [[nodiscard]] static bool dynamic_copy_value_from(const void *context,
                                                              void *memory,
                                                              const ValueView &source,
                                                              DateTime modified_time)
            {
                if (memory == nullptr)
                {
                    throw std::logic_error("dynamic TSL copy requires live memory");
                }
                if (!source.has_value())
                {
                    throw std::invalid_argument("dynamic TSL copy requires a live source value");
                }
                if (modified_time == MIN_DT)
                {
                    throw std::invalid_argument("dynamic TSL copy requires a concrete evaluation time");
                }

                const auto *state = ctx(context);
                if (source.schema() != state->schema->value_schema)
                {
                    throw std::invalid_argument("dynamic TSL copy requires the parent value schema");
                }
                const auto source_values = source.as_list();
                auto      &target = storage(memory);
                const bool first_for_parent = target.tracking().last_modified_time != modified_time;
                // A shorter source TRUNCATES (RFC 0031); the removed tail is
                // retained for the rest of the cycle by the storage.
                target.resize(source_values.size(), state->element_type, modified_time);

                for (std::size_t index = 0; index < source_values.size(); ++index)
                {
                    // An unset source child is skipped: the target keeps its value.
                    const auto source_value = source_values.at(index);
                    if (!source_value.has_value()) { continue; }
                    // The mutation view chooses the writer for the child's kind.
                    TSDataView child{state->element_type, target.child_memory(index)};
                    auto mutation = child.begin_mutation(modified_time);
                    if (WholeValueWrite::write(mutation, source_value, WholeValueWrite::Mode::Copy))
                    {
                        target.record_child_modified(index, modified_time);
                    }
                }

                return first_for_parent;
            }

            [[nodiscard]] static bool dynamic_move_value_from(const void *context,
                                                              void *memory,
                                                              ValueView source,
                                                              DateTime modified_time)
            {
                if (memory == nullptr)
                {
                    throw std::logic_error("dynamic TSL move requires live memory");
                }
                if (!source.has_value())
                {
                    throw std::invalid_argument("dynamic TSL move requires a live source value");
                }
                if (!source.writable_payload())
                {
                    throw std::invalid_argument("dynamic TSL move requires writable source storage");
                }
                if (modified_time == MIN_DT)
                {
                    throw std::invalid_argument("dynamic TSL move requires a concrete evaluation time");
                }

                const auto *state = ctx(context);
                if (source.schema() != state->schema->value_schema)
                {
                    throw std::invalid_argument("dynamic TSL move requires the parent value schema");
                }
                const auto source_values = source.as_list();
                auto      &target = storage(memory);
                const bool first_for_parent = target.tracking().last_modified_time != modified_time;
                target.resize(source_values.size(), state->element_type, modified_time);

                for (std::size_t index = 0; index < source_values.size(); ++index)
                {
                    auto source_value = source_values.at(index);
                    if (!source_value.has_value()) { continue; }
                    TSDataView child{state->element_type, target.child_memory(index)};
                    auto       mutation = child.begin_mutation(modified_time);
                    if (WholeValueWrite::write(mutation, source_value, WholeValueWrite::Mode::Move))
                    {
                        target.record_child_modified(index, modified_time);
                    }
                }

                return first_for_parent;
            }
        };

        struct DynamicListContextKey
        {
            const TSValueTypeMetaData      *schema{nullptr};
            const MemoryUtils::StoragePlan *plan{nullptr};
            std::size_t                     storage_offset{0};
            const TypeRecord               *element_type{nullptr};
            TypeRole                        role{TypeRole::Invalid};
            bool                            embedded{false};

            [[nodiscard]] bool operator==(const DynamicListContextKey &) const noexcept = default;
        };

        struct DynamicListContextKeyHash
        {
            [[nodiscard]] std::size_t operator()(const DynamicListContextKey &key) const noexcept
            {
                auto seed = dynamic_combine_hash(std::hash<const TSValueTypeMetaData *>{}(key.schema),
                                                 std::hash<const MemoryUtils::StoragePlan *>{}(key.plan));
                seed = dynamic_combine_hash(seed, key.storage_offset);
                seed = dynamic_combine_hash(seed, std::hash<const TypeRecord *>{}(key.element_type));
                seed = dynamic_combine_hash(seed, static_cast<std::size_t>(key.role));
                seed = dynamic_combine_hash(seed, key.embedded);
                return seed;
            }
        };

        using DynamicListContextMap =
            std::unordered_map<DynamicListContextKey,
                               std::unique_ptr<DynamicTSLContext>,
                               DynamicListContextKeyHash>;

        [[nodiscard]] DynamicListContextMap &dynamic_list_contexts() noexcept
        {
            static DynamicListContextMap contexts;
            return contexts;
        }

        [[nodiscard]] TypeSystemRecursiveMutex &dynamic_list_context_mutex() noexcept
        {
            static TypeSystemRecursiveMutex mutex;
            return mutex;
        }
    }  // namespace

    [[nodiscard]] bool is_dynamic_list_ts_data(const TSValueTypeMetaData &schema) noexcept
    {
        return schema.is_unbounded_tsl() && schema.element_ts() != nullptr &&
               schema.value_schema != nullptr && schema.delta_value_schema != nullptr;
    }

    [[nodiscard]] const MemoryUtils::StoragePlan *synthesise_dynamic_list_plan(const TSValueTypeMetaData &schema)
    {
        if (!is_dynamic_list_ts_data(schema))
        {
            throw std::logic_error("TSDataPlanFactory: dynamic list storage requires dynamic TSL schema");
        }

        std::lock_guard lock(dynamic_list_plan_mutex());
        auto                                 &entries = dynamic_list_plan_entries();
        if (const auto it = entries.find(&schema); it != entries.end()) { return it->second->root_plan; }

        auto entry = std::make_unique<DynamicListPlanEntry>();
        entry->storage_plan = std::make_unique<MemoryUtils::StoragePlan>(MemoryUtils::StoragePlan{
            .layout                       = MemoryUtils::layout_for<DynamicTSLStorage>(),
            .lifecycle                    = {.construct      = &dynamic_list_storage_construct,
                                             .destroy        = &dynamic_list_storage_destroy,
                                             .copy_construct = nullptr,
                                             .move_construct = nullptr,
                                             .copy_assign    = nullptr,
                                             .move_assign    = nullptr},
            .lifecycle_context            = nullptr,
            .composite_kind_tag           = MemoryUtils::CompositeKind::None,
            .trivially_destructible       = false,
            .trivially_copyable           = false,
            .trivially_move_constructible = false,
        });
        entry->root_plan = entry->storage_plan.get();

        const auto *result = entry->root_plan;
        entries.emplace(&schema, std::move(entry));
        return result;
    }

    [[nodiscard]] const TSDataOps &dynamic_list_ts_data_ops(const TSValueTypeMetaData      &schema,
                                                            const MemoryUtils::StoragePlan &plan,
                                                            std::size_t storage_offset,
                                                            TSRoleTypeRef element_type,
                                                            TypeRole role,
                                                            bool embedded)
    {
        if (storage_offset != 0)
        {
            throw std::logic_error("dynamic TSL currently expects the storage object at the root");
        }
        if (element_type.record() == nullptr || element_type.schema() != schema.element_ts())
            throw std::invalid_argument("dynamic TSL ops require the canonical element TypeRecord");
        if (element_type.role() != role)
            throw std::invalid_argument("dynamic TSL element role must match the parent role");

        std::lock_guard lock(dynamic_list_context_mutex());
        auto                                 &contexts = dynamic_list_contexts();
        const DynamicListContextKey key{&schema, &plan, storage_offset, element_type.record(), role, embedded};
        if (const auto it = contexts.find(key); it != contexts.end()) { return it->second->ops; }

        auto context = std::make_unique<DynamicTSLContext>(schema, plan, element_type, role, embedded);
        auto *result = context.get();
        contexts.emplace(key, std::move(context));
        result->bind_surfaces();
        return result->ops;
    }

    void clear_dynamic_list_ts_data_contexts() noexcept
    {
        {
            std::lock_guard lock(dynamic_list_context_mutex());
            dynamic_list_contexts().clear();
        }
        {
            std::lock_guard lock(dynamic_list_plan_mutex());
            dynamic_list_plan_entries().clear();
        }
    }

}  // namespace hgraph::ts_data_plan_factory_detail

// -- RFC 0035 seams: dynamic TSL for ts_data_structured_conversions.cpp ------
namespace hgraph::detail
{
    void subscribe_dynamic_list_slots(const TSDataView &list, SlotObserver *observer)
    {
        const auto *plan = list.storage_type().plan();
        if (plan == nullptr || plan->lifecycle.destroy != &ts_data_plan_factory_detail::dynamic_list_storage_destroy)
            throw std::logic_error("duration window expiry requires native growing-list slot notifications");
        ts_data_plan_factory_detail::storage(list.mutable_data()).subscribe_slots(observer);
    }

    void unsubscribe_dynamic_list_slots(const TSDataView &list, SlotObserver *observer) noexcept
    {
        // Only paired with a successful subscription on this same endpoint.
        ts_data_plan_factory_detail::storage(list.mutable_data()).unsubscribe_slots(observer);
    }
}

namespace hgraph::ts_data_seams
{
    namespace
    {
        using ts_data_plan_factory_detail::DynamicTSLContext;

        [[nodiscard]] const DynamicTSLContext &dynamic(const void *context) noexcept
        {
            return *static_cast<const DynamicTSLContext *>(context);
        }
    }  // namespace

    const FixedTSLDataLayout &dynamic_layout(const void *context) noexcept { return dynamic(context).list_layout; }

    TSRoleTypeRef dynamic_element_type(const void *context) noexcept { return dynamic(context).element_type; }

    ValueTypeRef dynamic_delta_key_set_binding(const void *context) noexcept
    {
        return dynamic(context).delta_key_set_binding;
    }

    ValueTypeRef dynamic_removed_set_binding(const void *context) noexcept
    {
        return dynamic(context).removed_set_binding;
    }

    ValueTypeRef dynamic_modified_map_binding(const void *context) noexcept
    {
        return dynamic(context).modified_map_binding;
    }

    const TSDataTracking &dynamic_tracking(const void *memory) noexcept
    {
        return ts_data_plan_factory_detail::storage(memory).tracking();
    }

    namespace
    {
        bool is_dynamic_list_storage(TSRoleTypeRef type) noexcept
        {
            const auto *plan = type.plan();
            return plan && plan->lifecycle.destroy == &ts_data_plan_factory_detail::dynamic_list_storage_destroy;
        }

        const auto &dynamic_list_storage(const TSDataView &list)
        {
            if (!is_dynamic_list_storage(list.storage_type()))
                throw std::logic_error("growing-list projection requires native list storage");
            return ts_data_plan_factory_detail::storage(list.data());
        }
    }

    void invalidate_dynamic_parent_snapshot(const TSParentLink &parent) noexcept
    {
        if (parent.parent_data() && is_dynamic_list_storage(parent.parent_storage_type()))
            ts_data_plan_factory_detail::storage(parent.parent_data()).invalidate_modified_snapshot();
    }

    std::size_t dynamic_cleared_extent(const TSDataView &list, DateTime time)
    {
        const auto &store = dynamic_list_storage(list);
        return store.delta_time() == time ? std::min(store.previous_size(), store.retained_size()) : 0;
    }

    bool dynamic_cleared_position(const TSDataView &list, DateTime time, std::size_t index)
    {
        const auto &store = dynamic_list_storage(list);
        return store.delta_time() == time && store.cleared_position(index);
    }

    const std::int64_t &dynamic_ordinal_key(const TSDataView &list, std::size_t index)
    {
        return dynamic_list_storage(list).ordinal_key(index);
    }

    std::size_t dynamic_size(const void *memory) noexcept { return ts_data_plan_factory_detail::storage(memory).size(); }

    const void *dynamic_child_memory(const void *memory, std::size_t index)
    {
        return ts_data_plan_factory_detail::storage(memory).child_memory(index);
    }

    void *dynamic_mutable_child_memory(void *memory, std::size_t index)
    {
        return ts_data_plan_factory_detail::storage(memory).child_memory(index);
    }

    std::size_t dynamic_modified_index_count(const void *memory) noexcept
    {
        return ts_data_plan_factory_detail::storage(memory).modified_index_count();
    }

    std::size_t dynamic_modified_index_at(const void *memory, std::size_t ordinal)
    {
        return ts_data_plan_factory_detail::storage(memory).modified_index_at(ordinal);
    }

    void dynamic_ensure_size(const void *context, void *memory, std::size_t size, DateTime modified_time)
    {
        ts_data_plan_factory_detail::storage(memory).ensure_size(size, dynamic(context).element_type, modified_time);
    }

    void dynamic_resize(const void *context, void *memory, std::size_t size, DateTime modified_time)
    {
        ts_data_plan_factory_detail::storage(memory).resize(size, dynamic(context).element_type, modified_time);
    }

    void dynamic_record_child_modified(void *memory, std::size_t index, DateTime modified_time)
    {
        ts_data_plan_factory_detail::storage(memory).record_child_modified(index, modified_time);
    }
}  // namespace hgraph::ts_data_seams
