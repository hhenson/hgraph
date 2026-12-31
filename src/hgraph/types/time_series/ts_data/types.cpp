#include <hgraph/types/time_series/ts_data.h>
#include "deferred_publish.h"
#include "ownership.h"
#include "impl/keyed_observer_index.h"
#include "../detail/ts_input_seams.h"

#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/node.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <cassert>
#include <ranges>
#include <stdexcept>
#include <utility>
#include <vector>

namespace hgraph
{
    /**
     * An invalidation pass in flight (hgraph#2064). ``invalidate`` detaches the
     * spill into ``pending`` and points the set at this stack record, so the
     * set stays one word. Registrations made by callbacks land in ``current``
     * and are restored to ``owner`` when the pass ends; observers still in
     * ``pending`` (not yet delivered) can be withdrawn. ``owner`` is cleared if
     * a callback destroys or reassigns the set.
     */
    struct alignas(alignof(void *)) TSDataObserverSet::InvalidationFrame
    {
        TSDataObserverSet *owner;
        ObserverList      *pending;
        TSDataObserverSet  current{};
    };

    TSDataObserverSet::ObserverList::ObserverList() = default;
    TSDataObserverSet::ObserverList::~ObserverList() = default;

    TSDataObserverSet::InvalidationFrame *TSDataObserverSet::invalidation_frame() const noexcept
    {
        return observers_.get<InvalidationFrame>();
    }

    void TSDataObserverSet::rebind_owner() noexcept
    {
        if (auto *entries = many(); entries != nullptr) { entries->owner = this; }
        else if (auto *frame = invalidation_frame(); frame != nullptr) { frame->owner = this; }
    }

    void TSDataObserverSet::finish_dispatch(ObserverList *entries, bool always_compact) noexcept
    {
        if (--entries->notify_depth != 0) { return; }
        // Read only the spill: a callback may have destroyed the owning set.
        if (auto *owner = entries->owner; owner == nullptr) { delete entries; }
        else if (always_compact || entries->compact_pending) { owner->compact_many(*entries); }
    }

    TSDataObserverSet::ObserverList &TSDataObserverSet::ensure_keyed()
    {
        if (auto *entries = many())
        {
            if (!entries->keyed) { entries->keyed = std::make_unique<detail::KeyedObserverIndex>(); }
            return *entries;
        }
        auto entries = std::make_unique<ObserverList>();
        entries->keyed = std::make_unique<detail::KeyedObserverIndex>();
        if (auto *entry = single()) { static_cast<void>(entries->add(entry)); }
        auto *result = entries.get();
        set_many(entries.release());
        return *result;
    }

    void TSDataObserverSet::subscribe_key(const ValueView &key, Notifiable *observer)
    {
        if (!observer) { return; }
        if (auto *frame = invalidation_frame()) { frame->current.subscribe_key(key, observer); }
        else { ensure_keyed().keyed->subscribe(key, observer); }
    }
    bool TSDataObserverSet::contains_key(const ValueView &key, const Notifiable *observer) const noexcept
    {
        if (observer == nullptr) { return false; }
        if (const auto *frame = invalidation_frame())
        {
            return (frame->pending->keyed && frame->pending->keyed->contains(key, observer)) ||
                   frame->current.contains_key(key, observer);
        }
        const auto *entries = many();
        return entries != nullptr && entries->keyed && entries->keyed->contains(key, observer);
    }
    void TSDataObserverSet::unsubscribe_key(const ValueView &key, Notifiable *observer)
    {
        if (!observer) { return; }
        if (auto *frame = invalidation_frame())
        {
            // Withdraw a pending delivery before treating it as a registration.
            if (frame->pending->keyed && frame->pending->keyed->withdraw(key, observer)) { return; }
            frame->current.unsubscribe_key(key, observer);
            return;
        }
        auto *entries = many();
        assert(entries && entries->keyed);
        if (!entries || !entries->keyed) { return; }
        entries->keyed->unsubscribe(key, observer);
        compact_many(*entries);
    }
    void TSDataObserverSet::replace_key_observer(const ValueView &key, Notifiable *observer,
                                               Notifiable *replacement) noexcept
    {
        if (auto *frame = invalidation_frame())
        {
            if (frame->pending->keyed && frame->pending->keyed->replace(key, observer, replacement)) { return; }
            frame->current.replace_key_observer(key, observer, replacement);
            return;
        }
        auto *entries = many();
        assert(entries && entries->keyed);
        if (!entries || !entries->keyed) { return; }
        auto it = entries->keyed->keys.find(key);
        assert(it != entries->keyed->keys.end());
        if (it != entries->keyed->keys.end()) { it->second->observers.replace(observer, replacement); }
    }
    void TSDataObserverSet::subscribe_key_relay(KeyedNotifiable *observer)
    {
        if (!observer) { return; }
        if (auto *frame = invalidation_frame())
        {
            frame->current.subscribe_key_relay(observer);
            return;
        }
        const bool added = ensure_keyed().keyed->relays.add(observer);
        assert(added);
        static_cast<void>(added);
    }
    void TSDataObserverSet::unsubscribe_key_relay(KeyedNotifiable *observer)
    {
        if (!observer) { return; }
        if (auto *frame = invalidation_frame())
        {
            if (frame->pending->keyed && frame->pending->keyed->relays.remove(observer)) { return; }
            frame->current.unsubscribe_key_relay(observer);
            return;
        }
        auto *entries = many();
        assert(entries && entries->keyed);
        if (!entries || !entries->keyed) { return; }
        const bool removed = entries->keyed->relays.remove(observer);
        assert(removed);
        static_cast<void>(removed);
        compact_many(*entries);
    }
    void TSDataObserverSet::notify_key(const ValueView &key, DateTime time) const
    {
        if (const auto *frame = invalidation_frame())
        {
            frame->current.notify_key(key, time);
            return;
        }
        auto *entries = many();
        if (!entries || !entries->keyed) { return; }
        ++entries->notify_depth;
        auto cleanup = make_scope_exit([entries]() noexcept { finish_dispatch(entries, true); });
        entries->keyed->notify(key, time);
    }
    void TSDataObserverSet::notify_keys(DateTime time) const
    {
        if (const auto *frame = invalidation_frame())
        {
            frame->current.notify_keys(time);
            return;
        }
        auto *entries = many();
        if (!entries || !entries->keyed) { return; }
        ++entries->notify_depth;
        auto cleanup = make_scope_exit([entries]() noexcept { finish_dispatch(entries, true); });
        entries->keyed->notify_all(time);
    }

    TSDataObserverSet::TSDataObserverSet(const TSDataObserverSet &) noexcept
    {
    }

    TSDataObserverSet &TSDataObserverSet::operator=(const TSDataObserverSet &other) noexcept
    {
        if (this != &other) { clear(); }
        return *this;
    }

    TSDataObserverSet::TSDataObserverSet(TSDataObserverSet &&other) noexcept
        : observers_(std::exchange(other.observers_, ObserverStorage{}))
    {
        rebind_owner();
    }

    TSDataObserverSet &TSDataObserverSet::operator=(TSDataObserverSet &&other) noexcept
    {
        if (this != &other)
        {
            clear();
            // An in-flight pass must not restore its registrations over the
            // storage adopted here.
            if (auto *frame = invalidation_frame()) { frame->owner = nullptr; }
            observers_ = std::exchange(other.observers_, ObserverStorage{});
            rebind_owner();
        }
        return *this;
    }

    TSDataObserverSet::~TSDataObserverSet() noexcept
    {
        if (auto *frame = invalidation_frame())
        {
            // Destroyed by an invalidation callback: the pass keeps delivering
            // to pending observers but must not restore into this set.
            frame->owner = nullptr;
            frame->current.clear();
            observers_.clear();
            return;
        }
        clear();
    }

    bool TSDataObserverSet::empty() const noexcept
    {
        return size() == 0;
    }

    bool TSDataObserverSet::contains(const Notifiable *observer) const noexcept
    {
        if (observer == nullptr) { return false; }
        if (const auto *entry = single(); entry != nullptr) { return entry == observer; }
        if (const auto *frame = invalidation_frame())
        {
            return frame->pending->find(observer) != ObserverList::not_found || frame->current.contains(observer);
        }
        const auto *entries = many();
        return entries != nullptr && entries->find(observer) != ObserverList::not_found;
    }

    std::size_t TSDataObserverSet::size() const noexcept
    {
        if (observers_.empty()) { return 0; }
        if (single() != nullptr) { return 1; }
        if (const auto *frame = invalidation_frame()) { return frame->current.size(); }
        const auto *entries = many();
        if (entries == nullptr) { return 0; }
        return entries->size() + (entries->keyed ? entries->keyed->registrations + entries->keyed->relays.size() : 0);
    }

    DynamicStorageMetrics TSDataObserverSet::dynamic_storage_metrics() const noexcept
    {
        if (const auto *frame = invalidation_frame()) { return frame->current.dynamic_storage_metrics(); }
        const auto *entries = many();
        if (entries == nullptr) { return {}; }
        auto result = DynamicStorageMetrics{sizeof(ObserverList), sizeof(ObserverList)} + entries->buffer_metrics();
        if (entries->keyed) { result += entries->keyed->dynamic_storage_metrics(); }
        return result;
    }

    void TSDataObserverSet::subscribe(Notifiable *observer)
    {
        if (observer == nullptr) { return; }

        if (observers_.empty())
        {
            set_single(observer);
            return;
        }

        if (auto *frame = invalidation_frame())
        {
            frame->current.subscribe(observer);
            return;
        }

        if (auto *entry = single(); entry != nullptr)
        {
            assert(entry != observer && "TSData observer registered twice");
            if (entry == observer) { return; }

            auto entries = std::make_unique<ObserverList>();
            entries->entries.reserve(2);
            static_cast<void>(entries->add(entry));
            static_cast<void>(entries->add(observer));
            set_many(entries.release());
            return;
        }

        auto *entries = many();
        assert(entries != nullptr && "TSData observer storage is corrupt");
        if (entries == nullptr) { throw std::logic_error("TSData observer storage is corrupt"); }

        const bool inserted = entries->add(observer);
        assert(inserted && "TSData observer registered twice");
        static_cast<void>(inserted);
    }

    void TSDataObserverSet::unsubscribe(Notifiable *observer)
    {
        if (observer == nullptr) { return; }

        if (auto *entry = single(); entry != nullptr)
        {
            assert(entry == observer && "removing unregistered TSData observer");
            if (entry == observer) { observers_.clear(); }
            return;
        }

        if (auto *frame = invalidation_frame())
        {
            // A sibling torn down by an earlier callback: drop its delivery.
            if (frame->pending->remove(observer)) { return; }
            frame->current.unsubscribe(observer);
            return;
        }

        auto *entries = many();
        if (entries == nullptr)
        {
            assert(false && "removing unregistered TSData observer");
            return;
        }

        const bool removed = entries->remove(observer);
        assert(removed && "removing unregistered TSData observer");
        if (!removed || entries->notify_depth != 0) { return; }
        compact_many(*entries);
    }

    void TSDataObserverSet::replace(Notifiable *observer, Notifiable *replacement) noexcept
    {
        if (observer == nullptr || replacement == nullptr || observer == replacement) { return; }

        if (auto *entry = single(); entry != nullptr)
        {
            assert(entry == observer && "replacing unregistered TSData observer");
            if (entry == observer) { set_single(replacement); }
            return;
        }

        if (auto *frame = invalidation_frame())
        {
            if (const auto position = frame->pending->find(observer); position != ObserverList::not_found)
            {
                const bool replaced = frame->pending->replace(position, replacement);
                assert(replaced && "replacement TSData observer already registered");
                static_cast<void>(replaced);
                return;
            }
            frame->current.replace(observer, replacement);
            return;
        }

        auto *entries = many();
        if (entries == nullptr)
        {
            assert(false && "replacing unregistered TSData observer");
            return;
        }

        const auto position = entries->find(observer);
        assert(position != ObserverList::not_found && "replacing unregistered TSData observer");
        if (position == ObserverList::not_found) { return; }

        const bool replaced = entries->replace(position, replacement);
        assert(replaced && "replacement TSData observer already registered");
        static_cast<void>(replaced);
    }

    template <typename Visit>
    void TSDataObserverSet::visit_observers(const Visit &visit) const
    {
        if (auto *entry = single()) { visit(entry); return; }
        if (const auto *frame = invalidation_frame())
        {
            frame->current.visit_observers(visit);
            return;
        }
        auto *entries = many();
        if (entries == nullptr) { return; }
        ++entries->notify_depth;
        auto guard = make_scope_exit([entries]() noexcept { finish_dispatch(entries, false); });

        const auto limit = entries->entries.size();
        for (std::size_t index = 0; index < limit; ++index)
        {
            auto *observer = entries->entries[index];
            if (observer == nullptr) { continue; }
            visit(observer);
        }
    }

    void TSDataObserverSet::notify_many(DateTime modified_time) const
    {
        visit_observers([modified_time](Notifiable *observer) { observer->notify(modified_time); });
    }

    void TSDataObserverSet::notify_each(DateTime modified_time) const
    {
        FirstExceptionRecorder failure;
        const auto tell = [&](Notifiable *observer) {
            failure.capture([&] { observer->notify(modified_time); });
        };
        if (auto *entry = single()) { tell(entry); }
        else { visit_observers(tell); }
        failure.rethrow_if_any();
    }

    void TSDataObserverSet::invalidate(const TSDataTracking *source) noexcept
    {
        detail::DeferredTSDNotificationScope::cancel_tracking(source);
        if (auto *frame = invalidation_frame())
        {
            frame->current.invalidate(source);
            return;
        }
        ObserverStorage detached = std::exchange(observers_, ObserverStorage{});
        if (detached.empty()) { return; }

        if (auto *observer = detached.get<Notifiable>(); observer != nullptr)
        {
            observer->source_invalidated(source);
            return;
        }

        auto *entries = detached.get<ObserverList>();
        if (entries == nullptr) { return; }

        entries->owner = nullptr;
        InvalidationFrame frame{this, entries};
        observers_.set(&frame);

        ++entries->notify_depth;
        const auto limit = entries->entries.size();
        for (std::size_t index = 0; index < limit; ++index)
        {
            auto *observer = entries->entries[index];
            if (observer == nullptr) { continue; }
            // Delivered observers are no longer pending, so a later
            // unsubscribe cannot be mistaken for a withdrawal.
            static_cast<void>(entries->remove(observer));
            observer->source_invalidated(source);
        }
        if (entries->keyed) { entries->keyed->invalidate(source); }
        --entries->notify_depth;
        entries->clear_entries();

        if (auto *owner = frame.owner; owner != nullptr)
        {
            owner->observers_ = std::exchange(frame.current.observers_, ObserverStorage{});
            owner->rebind_owner();
        }
        if (entries->notify_depth == 0) { delete entries; }
    }

    void TSDataObserverSet::clear() noexcept
    {
        if (auto *frame = invalidation_frame())
        {
            // Pending deliveries are not registrations; the pass completes.
            frame->current.clear();
            return;
        }
        if (auto *entries = many(); entries != nullptr)
        {
            if (entries->notify_depth == 0) { delete entries; }
            else
            {
                entries->clear_entries();
                if (entries->keyed) { entries->keyed->clear(); }
                entries->owner = nullptr;
            }
        }
        observers_.clear();
    }

    Notifiable *TSDataObserverSet::single() const noexcept
    {
        return observers_.get<Notifiable>();
    }

    TSDataObserverSet::ObserverList *TSDataObserverSet::many() const noexcept
    {
        return observers_.get<ObserverList>();
    }

    void TSDataObserverSet::set_single(Notifiable *observer) noexcept
    {
        observers_.set(observer);
    }

    void TSDataObserverSet::set_many(ObserverList *observers) noexcept
    {
        observers->owner = this;
        observers_.set(observers);
    }

    void TSDataObserverSet::compact_many(ObserverList &observers) noexcept
    {
        if (observers.notify_depth > 0)
        {
            observers.compact_pending = true;
            return;
        }

        observers.compact();
        if (observers.keyed)
        {
            if (!observers.keyed->keys.empty() || observers.keyed->relays.size() != 0) { return; }
            observers.keyed.reset();
        }

        if (observers.entries.empty())
        {
            delete &observers;
            observers_.clear();
            return;
        }

        if (observers.entries.size() == 1)
        {
            auto *remaining = observers.entries.front();
            delete &observers;
            set_single(remaining);
        }
    }

    namespace detail
    {
        namespace
        {
            thread_local DeferredTSDNotificationScope *active_deferred_tsd_scope = nullptr;
            constexpr std::size_t                      deferred_set_threshold    = 16;

            template <typename Visit>
            void visit_forwarded_writers(const TSDataView &view, const Visit &visit, std::size_t depth = 0)
            {
                if (depth >= 32 || !view.valid()) { return; }
                if (const auto *link = target_link_storage(view))
                {
                    if (link->state_.writes_parent_output) { visit(view, *link); }
                    return;
                }
                const auto *schema = view.schema();
                if (schema != nullptr && (schema->kind == TSTypeKind::TSB || schema->kind == TSTypeKind::TSL))
                {
                    const std::size_t count = view.indexed_child_count();
                    for (std::size_t i = 0; i < count; ++i)
                    {
                        visit_forwarded_writers(view.indexed_child_at(i), visit, depth + 1);
                    }
                }
            }
        }  // namespace

        DeferredTSDNotificationScope::DeferredTSDNotificationScope(const void *owner_node_data,
                                                                   DateTime    evaluation_time) noexcept
            : evaluation_time_(evaluation_time),
              previous_(active_deferred_tsd_scope),
              linked_(owner_node_data != nullptr && evaluation_time != MIN_DT)
        {
            if (owner_node_data != nullptr)
            {
                owner_nodes_[0]   = owner_node_data;
                owner_node_count_ = 1;
            }
            if (linked_) { active_deferred_tsd_scope = this; }
        }

        void DeferredTSDNotificationScope::add_forwarded_output(TSOutput &output)
        {
            // The node's output endpoint lives throughout this evaluation.
            // Resolve its links again on publication since child slots can move.
            forwarded_output_ = &output;
            // Every node a chain passes defers, not only the producer: a whole
            // write stamps each link on its way (hgraph#2196).
            visit_forwarded_writers(output.data_view(), [&](const TSDataView &, const TSInputTargetLinkStorage &link) {
                const auto target_of = [](const TSInputTargetLinkStorage &writer) {
                    const auto &target = writer.target_output();
                    return target.bound() ? target.data_view() : TSDataView{};
                };
                TSDataView current = target_of(link);
                for (std::size_t hops = 0; hops < 32 && current.valid(); ++hops)
                {
                    if (const auto owner = current.root_endpoint_owner();
                        owner.has_node_endpoint_parent() && owner.port() == TSEndpointOwnerPort::Output)
                    {
                        add_owner_node(owner.parent_node_data());
                    }
                    const auto *next = target_link_storage(current);
                    if (next == nullptr || !next->state_.writes_parent_output) { break; }
                    current = target_of(*next);
                }
            });
        }

        void DeferredTSDNotificationScope::sync_cancelled_writer(const TSDataTracking &producer, DateTime modified_time)
        {
            // A direct peer has no evaluating node. Its normal subscription
            // already identifies the live link, even after a move or rebind.
            // Rewind only links which followed this publication. Never send
            // a second notification or wake ordinary subscribers.
            producer.observers.visit_observers([&](Notifiable *observer) {
                ts_input_seams::sync_cancelled_link(*observer, producer, modified_time);
            });
        }

        void DeferredTSDNotificationScope::sync_modified_writer(const TSDataTracking &producer, DateTime modified_time)
        {
            auto *scope = active_deferred_tsd_scope;
            if (!scope || !scope->forwarded_output_ || scope->evaluation_time_ != modified_time) { return; }
            // A held child's edit bubbles through the owning dictionary. The
            // writing branch must see it before deferred observers are flushed.
            auto *output = scope->forwarded_output_;
            visit_forwarded_writers(output->data_view(), [&](const TSDataView &view, const TSInputTargetLinkStorage &link) {
                if (!link.producer_output().bound()) { return; }
                const auto target = link.producer_output().view(modified_time);
                if (&target.data_view().tracking() != &producer) { return; }
                ts_input_seams::sync_target_link_after_write(TSOutputView{output, view, modified_time}, target);
            });
        }

        void DeferredTSDNotificationScope::add_owner_node(const void *owner_node_data)
        {
            if (owner_node_data == nullptr || matches_owner_node(owner_node_data)) { return; }
            if (owner_node_count_ < inline_capacity)
            {
                owner_nodes_[owner_node_count_++] = owner_node_data;
            }
            else
            {
                overflow_owner_nodes_.push_back(owner_node_data);
            }
        }

        DeferredTSDNotificationScope::~DeferredTSDNotificationScope() noexcept
        {
            if (!flushed_)
            {
                static_cast<void>(fallback_on_exception(false, [&] {
                    flush();
                    return true;
                }));
            }
            unlink();
        }

        void DeferredTSDNotificationScope::unlink() noexcept
        {
            if (!linked_) { return; }
            assert(active_deferred_tsd_scope == this);
            if (active_deferred_tsd_scope == this) { active_deferred_tsd_scope = previous_; }
            linked_ = false;
        }

        bool DeferredTSDNotificationScope::matches_owner_node(const void *node_data) const noexcept
        {
            if (node_data == nullptr) { return false; }
            for (std::size_t i = 0; i < owner_node_count_; ++i)
            {
                if (owner_nodes_[i] == node_data) { return true; }
            }
            for (const void *existing : overflow_owner_nodes_)
            {
                if (existing == node_data) { return true; }
            }
            return false;
        }

        bool DeferredTSDNotificationScope::owns_tracking(const TSDataTracking &tracking) const noexcept
        {
            const TSDataTracking *current = &tracking;
            for (std::size_t depth = 0; depth < 256; ++depth)
            {
                const auto &link = current->parent;
                if (link.has_node_endpoint_parent())
                {
                    return link.port() == TSEndpointOwnerPort::Output &&
                           matches_owner_node(link.parent_node_data());
                }
                if (!link.has_ts_data_parent()) { return false; }
                const auto *table = link.parent_storage_type().ops();
                if (table == nullptr) { return false; }
                current = table->tracking_impl(table->context, link.parent_data());
                if (current == nullptr) { return false; }
            }
            return false;
        }

        void DeferredTSDNotificationScope::record_tracking(TSDataTracking *tracking)
        {
            if (seen_trackings_)
            {
                if (!seen_trackings_->try_emplace(tracking, overflow_trackings_.size()).second) { return; }
                overflow_trackings_.push_back(tracking);
                return;
            }
            for (std::size_t i = 0; i < inline_tracking_count_; ++i)
            {
                if (inline_trackings_[i] == tracking) { return; }
            }
            if (inline_tracking_count_ < inline_capacity)
            {
                inline_trackings_[inline_tracking_count_++] = tracking;
                return;
            }
            for (const auto *existing : overflow_trackings_)
            {
                if (existing == tracking) { return; }
            }
            overflow_trackings_.push_back(tracking);
            if (overflow_trackings_.size() >= deferred_set_threshold)
            {
                seen_trackings_ = std::make_unique<RecordedPositions>();
                seen_trackings_->reserve(inline_tracking_count_ + overflow_trackings_.size() * 2);
                for (std::size_t i = 0; i < inline_tracking_count_; ++i)
                {
                    if (inline_trackings_[i] != nullptr) { seen_trackings_->emplace(inline_trackings_[i], inline_position); }
                }
                for (std::size_t i = 0; i < overflow_trackings_.size(); ++i)
                {
                    if (overflow_trackings_[i] != nullptr) { seen_trackings_->emplace(overflow_trackings_[i], i); }
                }
            }
        }

        void DeferredTSDNotificationScope::record_key_set(void *storage, FlushKeySetFn flush_fn)
        {
            if (seen_key_sets_)
            {
                if (!seen_key_sets_->try_emplace(storage, overflow_key_sets_.size()).second) { return; }
                overflow_key_sets_.push_back({storage, flush_fn});
                return;
            }
            for (std::size_t i = 0; i < inline_key_set_count_; ++i)
            {
                if (inline_key_sets_[i].storage == storage) { return; }
            }
            if (inline_key_set_count_ < inline_capacity)
            {
                inline_key_sets_[inline_key_set_count_++] = {storage, flush_fn};
                return;
            }
            for (const auto &existing : overflow_key_sets_)
            {
                if (existing.storage == storage) { return; }
            }
            overflow_key_sets_.push_back({storage, flush_fn});
            if (overflow_key_sets_.size() >= deferred_set_threshold)
            {
                seen_key_sets_ = std::make_unique<RecordedPositions>();
                seen_key_sets_->reserve(inline_key_set_count_ + overflow_key_sets_.size() * 2);
                for (std::size_t i = 0; i < inline_key_set_count_; ++i)
                {
                    if (inline_key_sets_[i].storage != nullptr) { seen_key_sets_->emplace(inline_key_sets_[i].storage, inline_position); }
                }
                for (std::size_t i = 0; i < overflow_key_sets_.size(); ++i)
                {
                    if (overflow_key_sets_[i].storage != nullptr) { seen_key_sets_->emplace(overflow_key_sets_[i].storage, i); }
                }
            }
        }

        void DeferredTSDNotificationScope::flush()
        {
            if (flushed_) { return; }
            flushed_ = true;
            unlink();

            for (std::size_t i = 0; i < inline_key_set_count_; ++i)
            {
                auto entry = std::exchange(inline_key_sets_[i], KeySetEntry{});
                if (entry.storage != nullptr && entry.flush_fn != nullptr)
                {
                    entry.flush_fn(entry.storage, evaluation_time_);
                }
            }
            for (std::size_t i = 0; i < overflow_key_sets_.size(); ++i)
            {
                auto entry = std::exchange(overflow_key_sets_[i], KeySetEntry{});
                if (entry.storage != nullptr && entry.flush_fn != nullptr)
                {
                    entry.flush_fn(entry.storage, evaluation_time_);
                }
            }
            for (std::size_t i = 0; i < inline_tracking_count_; ++i)
            {
                auto *tracking = std::exchange(inline_trackings_[i], nullptr);
                if (tracking != nullptr &&
                    (tracking->last_modified_time == evaluation_time_ ||
                     tracking->cleared_at(evaluation_time_)))
                {
                    tracking->observers.notify(evaluation_time_);
                }
            }
            for (std::size_t i = 0; i < overflow_trackings_.size(); ++i)
            {
                auto *tracking = std::exchange(overflow_trackings_[i], nullptr);
                if (tracking != nullptr &&
                    (tracking->last_modified_time == evaluation_time_ ||
                     tracking->cleared_at(evaluation_time_)))
                {
                    tracking->observers.notify(evaluation_time_);
                }
            }
        }

        bool DeferredTSDNotificationScope::is_deferring(const TSDataTracking &owner_tracking,
                                                        DateTime evaluation_time) noexcept
        {
            const auto *scope = active_deferred_tsd_scope;
            return scope != nullptr && scope->evaluation_time_ == evaluation_time &&
                   scope->owns_tracking(owner_tracking);
        }

        bool DeferredTSDNotificationScope::try_defer_tracking(TSDataTracking &tracking, DateTime modified_time)
        {
            auto *scope = active_deferred_tsd_scope;
            if (scope == nullptr || scope->evaluation_time_ != modified_time || !scope->owns_tracking(tracking))
            {
                return false;
            }
            if (!tracking.observers.empty()) { scope->record_tracking(&tracking); }
            return true;
        }

        bool DeferredTSDNotificationScope::try_defer_tracking_for_owner(const TSDataTracking &owner_tracking,
                                                                        TSDataTracking       &target_tracking,
                                                                        DateTime              modified_time)
        {
            auto *scope = active_deferred_tsd_scope;
            if (scope == nullptr || scope->evaluation_time_ != modified_time || !scope->owns_tracking(owner_tracking))
            {
                return false;
            }
            if (!target_tracking.observers.empty()) { scope->record_tracking(&target_tracking); }
            return true;
        }

        bool DeferredTSDNotificationScope::try_defer_tsd_key_set(const TSDataTracking &owner_tracking,
                                                                 void                 *storage,
                                                                 FlushKeySetFn         flush_fn,
                                                                 DateTime              modified_time)
        {
            auto *scope = active_deferred_tsd_scope;
            if (scope == nullptr || scope->evaluation_time_ != modified_time || !scope->owns_tracking(owner_tracking))
            {
                return false;
            }
            scope->record_key_set(storage, flush_fn);
            return true;
        }

        bool DeferredTSDNotificationScope::records_tracking(const TSDataTracking *tracking) const noexcept
        {
            if (seen_trackings_) { return seen_trackings_->contains(tracking); }
            for (std::size_t i = 0; i < inline_tracking_count_; ++i)
            {
                if (inline_trackings_[i] == tracking) { return true; }
            }
            for (const auto *existing : overflow_trackings_)
            {
                if (existing == tracking) { return true; }
            }
            return false;
        }

        bool DeferredTSDNotificationScope::records_key_set(const void *storage) const noexcept
        {
            if (seen_key_sets_) { return seen_key_sets_->contains(storage); }
            for (std::size_t i = 0; i < inline_key_set_count_; ++i)
            {
                if (inline_key_sets_[i].storage == storage) { return true; }
            }
            for (const auto &existing : overflow_key_sets_)
            {
                if (existing.storage == storage) { return true; }
            }
            return false;
        }

        bool DeferredTSDNotificationScope::will_flush_key_set(const void *storage, DateTime modified_time) noexcept
        {
            for (const auto *scope = active_deferred_tsd_scope; scope != nullptr; scope = scope->previous_)
            {
                if (scope->evaluation_time_ == modified_time && scope->records_key_set(storage)) { return true; }
            }
            return false;
        }

        bool DeferredTSDNotificationScope::will_flush_tracking(TSDataTracking &tracking, DateTime modified_time,
                                                               bool first_observer)
        {
            for (const auto *scope = active_deferred_tsd_scope; scope != nullptr; scope = scope->previous_)
            {
                if (scope->evaluation_time_ == modified_time && scope->records_tracking(&tracking)) { return true; }
            }
            return first_observer && try_defer_tracking(tracking, modified_time);
        }

        void DeferredTSDNotificationScope::cancel_tracking(const TSDataTracking *tracking) noexcept
        {
            if (tracking == nullptr) { return; }
            for (auto *scope = active_deferred_tsd_scope; scope != nullptr; scope = scope->previous_)
            {
                for (std::size_t i = 0; i < scope->inline_tracking_count_; ++i)
                {
                    if (scope->inline_trackings_[i] == tracking) { scope->inline_trackings_[i] = nullptr; }
                }
                if (scope->seen_trackings_)
                {
                    const auto recorded = scope->seen_trackings_->find(tracking);
                    if (recorded == scope->seen_trackings_->end()) { continue; }
                    if (recorded->second != inline_position) { scope->overflow_trackings_[recorded->second] = nullptr; }
                    scope->seen_trackings_->erase(recorded);
                    continue;
                }
                for (auto *&entry : scope->overflow_trackings_)
                {
                    if (entry == tracking) { entry = nullptr; }
                }
            }
        }

        void DeferredTSDNotificationScope::cancel_tsd_storage(const void *storage) noexcept
        {
            if (storage == nullptr) { return; }
            for (auto *scope = active_deferred_tsd_scope; scope != nullptr; scope = scope->previous_)
            {
                for (std::size_t i = 0; i < scope->inline_key_set_count_; ++i)
                {
                    if (scope->inline_key_sets_[i].storage == storage) { scope->inline_key_sets_[i] = {}; }
                }
                if (scope->seen_key_sets_)
                {
                    const auto recorded = scope->seen_key_sets_->find(storage);
                    if (recorded == scope->seen_key_sets_->end()) { continue; }
                    if (recorded->second != inline_position) { scope->overflow_key_sets_[recorded->second] = {}; }
                    scope->seen_key_sets_->erase(recorded);
                    continue;
                }
                for (auto &entry : scope->overflow_key_sets_)
                {
                    if (entry.storage == storage) { entry = {}; }
                }
            }
        }
    }  // namespace detail

    namespace
    {
        /** Advance ``tracking``'s clock as ``record_modified`` does, without
            waking its observers. */
        [[nodiscard]] bool stamp_modified(TSDataTracking &tracking, DateTime modified_time)
        {
            if (modified_time == MIN_DT) { throw std::invalid_argument("TSDataTracking requires a concrete evaluation time"); }
            // Delta clocks are monotonic. A record carrying an older time (e.g. a
            // freshly bound link replaying its source's historical timestamp)
            // must not rewind state already recorded this cycle, nor re-notify
            // observers with a stale time. A quiet plain-bind sync at the same
            // timestamp still owes one real notification when a tick arrives.
            const bool pending_quiet = modified_time == tracking.last_modified_time &&
                                       tracking.last_empty_delta_time == TSDataTracking::quiet_modified_sentinel;
            if (modified_time <= tracking.last_modified_time && !pending_quiet) { return false; }

            tracking.last_modified_time = modified_time;
            if (tracking.last_empty_delta_time == TSDataTracking::quiet_modified_sentinel)
            {
                tracking.last_empty_delta_time = MIN_DT;
            }
            return true;
        }

        void dispatch_modified(TSDataTracking &tracking, DateTime modified_time)
        {
            if (!detail::DeferredTSDNotificationScope::try_defer_tracking(tracking, modified_time))
            {
                tracking.observers.notify(modified_time);
            }
        }
    }  // namespace

    bool TSDataTracking::record_modified(DateTime modified_time)
    {
        if (!stamp_modified(*this, modified_time)) { return false; }
        dispatch_modified(*this, modified_time);
        return true;
    }

    bool TSDataTracking::record_modified_quiet(DateTime modified_time) noexcept
    {
        if (modified_time == MIN_DT || modified_time <= last_modified_time) { return false; }
        last_modified_time = modified_time;
        last_empty_delta_time = quiet_modified_sentinel;
        return true;
    }

    bool TSParentLink::has_parent() const noexcept
    {
        return has_ts_data_parent() || has_endpoint_parent();
    }

    bool TSParentLink::has_ts_data_parent() const noexcept
    {
        return kind() == TSParentLinkKind::TSData &&
               parent_.ptr() != nullptr && payload_.ts_data != nullptr;
    }

    bool TSParentLink::has_endpoint_parent() const noexcept
    {
        return has_input_endpoint_parent() || has_output_endpoint_parent() || has_node_endpoint_parent();
    }

    bool TSParentLink::has_input_endpoint_parent() const noexcept
    {
        return kind() == TSParentLinkKind::InputEndpoint && payload_.input != nullptr;
    }

    bool TSParentLink::has_output_endpoint_parent() const noexcept
    {
        return kind() == TSParentLinkKind::OutputEndpoint && payload_.output != nullptr;
    }

    bool TSParentLink::has_node_endpoint_parent() const noexcept
    {
        return kind() == TSParentLinkKind::NodeEndpoint && parent_.ptr() != nullptr &&
               payload_.node_data != nullptr;
    }

    TSRoleTypeRef TSParentLink::parent_storage_type() const noexcept
    {
        if (!has_ts_data_parent()) return {};
        return TSRoleTypeRef{static_cast<const TypeRecord *>(parent_.ptr())};
    }

    const void *TSParentLink::parent_data() const noexcept
    {
        return has_ts_data_parent() ? payload_.ts_data : nullptr;
    }

    TSDataParent *TSParentLink::parent_endpoint() const noexcept
    {
        if (has_input_endpoint_parent()) { return static_cast<TSDataParent *>(payload_.input); }
        if (has_output_endpoint_parent()) { return static_cast<TSDataParent *>(payload_.output); }
        return nullptr;
    }

    TSInput *TSParentLink::parent_input() const noexcept
    {
        return has_input_endpoint_parent() ? payload_.input : nullptr;
    }

    TSOutput *TSParentLink::parent_output() const noexcept
    {
        return has_output_endpoint_parent() ? payload_.output : nullptr;
    }

    NodePtr TSParentLink::parent_node_ptr() const noexcept
    {
        const auto *record = has_node_endpoint_parent() ? parent_.as<const TypeRecord>() : nullptr;
        return record != nullptr ? NodeTypeRef{record}.writable(payload_.node_data) : NodePtr{};
    }

    TSEndpointOwnerPort TSParentLink::port() const noexcept
    {
        if (has_node_endpoint_parent()) { return static_cast<TSEndpointOwnerPort>(child_id); }
        if (has_input_endpoint_parent()) { return TSEndpointOwnerPort::Input; }
        if (has_output_endpoint_parent()) { return TSEndpointOwnerPort::Output; }
        return TSEndpointOwnerPort::Input;
    }

    bool TSParentLink::node_owned() const noexcept
    {
        return has_node_endpoint_parent();
    }

    NodeView TSParentLink::parent_node() const
    {
        if (!has_node_endpoint_parent()) { return NodeView{}; }
        return NodeView{parent_node_ptr()};
    }

    GraphView TSParentLink::parent_graph() const
    {
        auto node = parent_node();
        return node.valid() ? node.graph() : GraphView{};
    }

    const TSDataTracking &TSParentLink::parent_tracking() const
    {
        if (!has_ts_data_parent()) { throw std::logic_error("TSParentLink requires a TSData parent"); }
        const auto type = parent_storage_type();
        const auto &table = *type.ops();
        return *table.tracking_impl(table.context, parent_data());
    }

    TSDataTracking &TSParentLink::mutable_parent_tracking() const
    {
        if (!has_ts_data_parent()) { throw std::logic_error("TSParentLink requires a TSData parent"); }
        const auto type = parent_storage_type();
        const auto &table = *type.ops();
        auto       *memory  = const_cast<void *>(parent_data());
        return *table.mutable_tracking_impl(table.context, memory);
    }

    bool detail::record_live_child_modified(const TSDataOps &table, void *memory, std::size_t child_id, DateTime time)
    {
        if (child_id != TS_DATA_NO_CHILD_ID && table.ownership_ops != nullptr &&
            table.ownership_ops->child_alive_at != nullptr &&
            !table.ownership_ops->child_alive_at(table.context, memory, child_id, time))
        {
            return false;
        }
        table.record_child_modified_impl(table.context, memory, child_id, time);
        return true;
    }

    void detail::publish_recorded_child_modified(const TSDataOps &table, void *memory, DateTime mutation_time)
    {
        auto &state = *table.mutable_tracking_impl(table.context, memory);
        const bool stamped = stamp_modified(state, mutation_time);
        bool notify_parent = stamped;
        if (stamped && table.kind == TSTypeKind::TSD)
        {
            detail::DeferredTSDNotificationScope::sync_modified_writer(state, mutation_time);
        }
        if (table.kind == TSTypeKind::TSL && state.parent.has_ts_data_parent()) {
            // A second child edit in this cycle can change whether the
            // containing slot holds a value, even though notifications coalesce.
            const bool was_vacant = state.last_empty_delta_time == mutation_time;
            const bool vacant = !table.has_current_value_impl(table.context, memory);
            if (vacant != was_vacant) {
                state.last_empty_delta_time = vacant ? mutation_time : MIN_DT;
                notify_parent = true;
            }
        }
        // Finish the bookkeeping before waking observers, so they see the
        // finished state. They may not restructure this tree (hgraph#2222).
        const TSParentLink parent = state.parent;
        if (stamped) { dispatch_modified(state, mutation_time); }
        if (notify_parent) { parent.notify_child_modified(mutation_time); }
    }

    void TSParentLink::notify_child_modified_slow(DateTime mutation_time) const
    {
        // The inline front door has already returned for the None and
        // NodeEndpoint kinds (a node-owned endpoint has no eager delta state
        // to mark; the root tracking and its subscribers were updated before
        // reaching it).
        if (kind() == TSParentLinkKind::TSData && parent_.ptr() != nullptr && payload_.ts_data != nullptr)
        {
            // One kind decode and one ops-table fetch for the whole hop: the
            // child record, the parent tracking and the next hop all come
            // from the same table.
            const auto  type   = TSRoleTypeRef{static_cast<const TypeRecord *>(parent_.ptr())};
            const auto &table  = *type.ops();
            auto       *memory = const_cast<void *>(payload_.ts_data);
            if (!detail::record_live_child_modified(table, memory, child_id, mutation_time)) { return; }
            detail::publish_recorded_child_modified(table, memory, mutation_time);
            return;
        }
        if (auto *endpoint = parent_endpoint(); endpoint != nullptr)
        {
            endpoint->record_child_modified(child_id, mutation_time);
        }
    }

    void TSParentLink::sync_child_modified_quiet(DateTime mutation_time) const
    {
        if (kind() == TSParentLinkKind::TSData && parent_.ptr() != nullptr && payload_.ts_data != nullptr)
        {
            const auto  type   = TSRoleTypeRef{static_cast<const TypeRecord *>(parent_.ptr())};
            const auto &table  = *type.ops();
            auto       *memory = const_cast<void *>(payload_.ts_data);
            table.record_child_modified_impl(table.context, memory, child_id, mutation_time);
            auto &state = *table.mutable_tracking_impl(table.context, memory);
            if (state.record_modified_quiet(mutation_time))
            {
                state.parent.sync_child_modified_quiet(mutation_time);
            }
            return;
        }
        if (auto *endpoint = parent_endpoint(); endpoint != nullptr)
        {
            endpoint->record_child_modified(child_id, mutation_time);
        }
    }

    void TSParentLink::notify_child_cancelled(DateTime mutation_time) const
    {
        if (kind() == TSParentLinkKind::TSData && parent_.ptr() != nullptr && payload_.ts_data != nullptr)
        {
            const auto  type      = TSRoleTypeRef{static_cast<const TypeRecord *>(parent_.ptr())};
            const auto &table     = *type.ops();
            const auto *ownership = table.ownership_ops;
            if (ownership == nullptr || ownership->cancel_child_modified == nullptr) { return; }
            auto *memory = const_cast<void *>(payload_.ts_data);
            if (ownership->cancel_child_modified(table.context, memory, child_id, mutation_time))
            {
                const auto &state = *table.tracking_impl(table.context, memory);
                if (!table.is_target_link && (table.kind == TSTypeKind::TSB || table.kind == TSTypeKind::TSL))
                {
                    // The child bubbles through its owner only. A whole write
                    // may already have stamped the links that follow it, as a
                    // dictionary's cancel handles for itself (hgraph#2196).
                    detail::DeferredTSDNotificationScope::sync_cancelled_writer(state, mutation_time);
                }
                state.parent.notify_child_cancelled(mutation_time);
                return;
            }
            if (table.kind == TSTypeKind::TSL)
            {
                // A list that keeps its edit (e.g. a surviving resize) may still
                // have become vacant again; update its enclosing slot's value
                // flags while preserving the list's own wake.
                auto &state = *table.mutable_tracking_impl(table.context, memory);
                if (state.last_modified_time == mutation_time && state.parent.has_ts_data_parent())
                {
                    const bool was_vacant = state.last_empty_delta_time == mutation_time;
                    const bool vacant     = !table.has_current_value_impl(table.context, memory);
                    if (vacant != was_vacant)
                    {
                        state.last_empty_delta_time = vacant ? mutation_time : MIN_DT;
                        state.parent.notify_child_modified(mutation_time);
                    }
                }
            }
        }
    }

    TSParentLink TSParentLink::parent_link() const
    {
        return has_ts_data_parent() ? parent_tracking().parent : TSParentLink{};
    }

    std::vector<std::size_t> TSParentLink::path_from_root() const
    {
        std::vector<std::size_t> reversed_path;
        auto                     current = *this;
        while (current.has_ts_data_parent())
        {
            reversed_path.push_back(current.child_id);
            const auto &next = current.parent_tracking().parent;
            if (!next.has_ts_data_parent()) { break; }
            current = next;
        }

        std::reverse(reversed_path.begin(), reversed_path.end());
        return reversed_path;
    }

    TSDataView TSParentLink::root_view() const
    {
        if (!has_ts_data_parent()) { return TSDataView{}; }

        TSRoleTypeRef root_type = parent_storage_type();
        const void      *root_data = parent_data();
        auto             current = *this;
        while (current.has_ts_data_parent())
        {
            root_type = current.parent_storage_type();
            root_data    = current.parent_data();
            const auto &next = current.parent_tracking().parent;
            if (!next.has_ts_data_parent()) { break; }
            current = next;
        }
        return TSDataView{root_type, root_data};
    }

    ValueTypeRef FixedTSDataFieldLayout::value_binding() const noexcept
    {
        return layout != nullptr ? layout->value_binding : nullptr;
    }

    ValueTypeRef FixedTSDataFieldLayout::delta_binding() const noexcept
    {
        return layout != nullptr ? layout->delta_binding : nullptr;
    }

    std::size_t FixedTSBDataLayout::size() const noexcept
    {
        return fields.size();
    }

    const FixedTSDataFieldLayout &FixedTSBDataLayout::field(std::size_t index) const
    {
        return fields.at(index);
    }

    std::size_t FixedTSLDataLayout::size() const noexcept
    {
        return element_count;
    }

    std::size_t FixedTSLDataLayout::element_value_offset(std::size_t index) const
    {
        if (index >= element_count) { throw std::out_of_range("FixedTSLDataLayout element index out of range"); }
        return value_offset + index * element_value_stride;
    }

    std::size_t FixedTSLDataLayout::element_auxiliary_offset_at(std::size_t index) const
    {
        if (index >= element_count) { throw std::out_of_range("FixedTSLDataLayout element index out of range"); }
        return element_auxiliary_offset + index * element_auxiliary_stride;
    }
}  // namespace hgraph
