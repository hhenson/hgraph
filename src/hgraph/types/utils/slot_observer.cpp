#include <hgraph/types/utils/slot_observer.h>
#include "slot_insert.h"

#include <hgraph/util/scope.h>

#include <hgraph/types/utils/impl/observer_list.h>

#include <algorithm>
#include <cassert>
#include <exception>
#include <stdexcept>
#include <utility>
#include <vector>

namespace hgraph
{
    namespace
    {
        // The traversal pins the spill across removals, list moves and nested
        // callbacks. A single replay observer needs only the forwarding rule.
        struct InsertPass
        {
            const detail::ObserverListStorage<SlotObserver> *observers;
            std::size_t slot;
            std::size_t limit;
            bool replay;
            const InsertPass *outer;
            std::size_t next{0};
            const SlotObserver *current{nullptr};
        };
        thread_local const InsertPass *active_insert = nullptr;
    }

    bool detail::SlotInsertDispatch::queued(const SlotObserver *observer, std::size_t slot) noexcept
    {
        for (auto *pass = active_insert; pass; pass = pass->outer)
        {
            if (pass->slot != slot || !pass->observers) { continue; }
            const auto index = pass->observers->find(observer);
            if (index >= pass->next && index < pass->limit) { return true; }
        }
        return false;
    }

    void detail::SlotInsertDispatch::forward(const SlotObserverList &observers, const SlotObserver *relay, std::size_t slot)
    {
        const bool replay = active_insert && active_insert->replay &&
                            active_insert->current == relay && active_insert->slot == slot;
        notify(observers, slot, replay);
    }

    struct SlotObserverList::ObserverList : detail::ObserverListStorage<SlotObserver>
    {
        /** The list holding this spill; null once ``clear`` detaches it during
            a traversal. Traversal cleanup reads this, never the list it started
            from, so a visitor may destroy or move that list (hgraph#2069). */
        SlotObserverList *owner{nullptr};

        template <typename Visitor>
        void visit(Visitor &&visitor)
        {
            ++notify_depth;
            auto guard = make_scope_exit([this]() noexcept { finish_traversal(this); });
            const auto limit = entries.size();
            for (std::size_t index = 0; index < limit; ++index)
            {
                auto *observer = entries[index];
                if (observer != nullptr) { visitor(observer, index); }
            }
        }
    };

    SlotObserverList::SlotObserverList(const SlotObserverList &other)
    {
        auto rollback = make_scope_exit([this] { clear(); });
        other.for_each([this](SlotObserver *observer) { add(observer); });
        rollback.release();
    }

    SlotObserverList &SlotObserverList::operator=(const SlotObserverList &other)
    {
        if (this != &other)
        {
            SlotObserverList copy{other};
            *this = std::move(copy);
        }
        return *this;
    }

    SlotObserverList::SlotObserverList(SlotObserverList &&other) noexcept
        : observers_(std::exchange(other.observers_, ObserverStorage{}))
    {
        rebind_owner();
    }

    SlotObserverList &SlotObserverList::operator=(SlotObserverList &&other) noexcept
    {
        if (this != &other)
        {
            clear();
            observers_ = std::exchange(other.observers_, ObserverStorage{});
            rebind_owner();
        }
        return *this;
    }

    SlotObserverList::~SlotObserverList() noexcept
    {
        clear();
    }

    void SlotObserverList::add(SlotObserver *observer)
    {
        if (observer == nullptr) { return; }

        if (!observers_)
        {
            set_single(observer);
            return;
        }

        if (auto *entry = single(); entry != nullptr)
        {
            assert(entry != observer && "slot observer registered twice");
            if (entry == observer) { return; }

            auto entries = std::make_unique<ObserverList>();
            entries->entries.reserve(2);
            static_cast<void>(entries->add(entry));
            static_cast<void>(entries->add(observer));
            set_many(entries.release());
            return;
        }

        auto *entries = many();
        assert(entries != nullptr && "slot observer storage is corrupt");
        if (entries == nullptr) { throw std::logic_error("slot observer storage is corrupt"); }

        const bool inserted = entries->add(observer);
        assert(inserted && "slot observer registered twice");
        static_cast<void>(inserted);
    }

    void SlotObserverList::remove(SlotObserver *observer)
    {
        if (observer == nullptr) { return; }

        if (auto *entry = single(); entry != nullptr)
        {
            assert(entry == observer && "removing unregistered slot observer");
            if (entry == observer) { observers_.clear(); }
            return;
        }

        auto *entries = many();
        if (entries == nullptr)
        {
            assert(false && "removing unregistered slot observer");
            return;
        }

        const bool removed = entries->remove(observer);
        assert(removed && "removing unregistered slot observer");
        if (!removed || entries->notify_depth != 0) { return; }
        compact_many(*entries);
    }

    void SlotObserverList::replace(SlotObserver *observer, SlotObserver *replacement) noexcept
    {
        if (observer == nullptr || replacement == nullptr || observer == replacement) { return; }

        if (auto *entry = single(); entry != nullptr)
        {
            assert(entry == observer && "replacing unregistered slot observer");
            if (entry == observer) { set_single(replacement); }
            return;
        }

        auto *entries = many();
        const auto position = entries != nullptr ? entries->find(observer) : ObserverList::not_found;
        assert(position != ObserverList::not_found && "replacing unregistered slot observer");
        if (position == ObserverList::not_found) { return; }

        const bool replaced = entries->replace(position, replacement);
        assert(replaced && "replacement slot observer already registered");
        static_cast<void>(replaced);
    }

    bool SlotObserverList::empty() const noexcept
    {
        return size() == 0;
    }

    std::size_t SlotObserverList::size() const noexcept
    {
        if (single() != nullptr) { return 1; }
        const auto *entries = many();
        if (entries == nullptr) { return 0; }
        return entries->size();
    }

    bool SlotObserverList::contains(const SlotObserver *observer) const noexcept
    {
        if (observer == nullptr) { return false; }
        if (auto *entry = single(); entry != nullptr) { return entry == observer; }
        const auto *entries = many();
        return entries != nullptr && entries->find(observer) != ObserverList::not_found;
    }

    DynamicStorageMetrics SlotObserverList::dynamic_storage_metrics() const noexcept
    {
        const auto *entries = many();
        if (entries == nullptr) { return {}; }
        return DynamicStorageMetrics{sizeof(ObserverList), sizeof(ObserverList)} + entries->buffer_metrics();
    }

    void SlotObserverList::clear() noexcept
    {
        if (auto *entries = many(); entries != nullptr)
        {
            if (entries->notify_depth == 0) { delete entries; }
            else
            {
                // The outermost traversal frees the detached spill.
                entries->clear_entries();
                entries->owner = nullptr;
            }
        }
        observers_.clear();
    }

    void SlotObserverList::notify_capacity(std::size_t old_capacity, std::size_t new_capacity) const
    {
        for_each([=](SlotObserver *observer) { observer->on_capacity(old_capacity, new_capacity); });
    }

    void SlotObserverList::notify_insert(std::size_t slot) const
    {
        detail::SlotInsertDispatch::notify(*this, slot, false);
    }

    void detail::SlotInsertDispatch::notify(const SlotObserverList &observers, std::size_t slot, bool replay)
    {
        auto *single = observers.single();
        auto *spill = observers.many();
        if (!single && !spill) { return; }
        if (single && !replay && !active_insert)
        {
            single->on_insert(slot);
            return;
        }

        std::exception_ptr failure;
        {
            InsertPass pass{spill, slot, spill ? spill->entries.size() : 0, replay, active_insert};
            active_insert = &pass;
            auto restore = make_scope_exit([&]() noexcept { active_insert = pass.outer; });
            if (single)
            {
                pass.current = single;
                single->on_insert(slot);
                return;
            }
            spill->visit([&](SlotObserver *observer, std::size_t index) {
                pass.next = index + 1;
                pass.current = observer;
                if (!replay) { observer->on_insert(slot); return; }
                try { observer->on_insert(slot); }
                catch (...)
                {
                    if (!failure) { failure = std::current_exception(); }
                }
            });
        }
        if (failure) { std::rethrow_exception(failure); }
    }

    void SlotObserverList::notify_remove(std::size_t slot) const
    {
        for_each([=](SlotObserver *observer) { observer->on_remove(slot); });
    }

    void SlotObserverList::notify_erase(std::size_t slot) const
    {
        for_each([=](SlotObserver *observer) { observer->on_erase(slot); });
    }

    void SlotObserverList::notify_clear() const
    {
        for_each([](SlotObserver *observer) { observer->on_clear(); });
    }

    SlotObserver *SlotObserverList::single() const noexcept
    {
        return observers_.has_enum(Representation::single)
                   ? observers_.as<SlotObserver>()
                   : nullptr;
    }

    SlotObserverList::ObserverList *SlotObserverList::many() const noexcept
    {
        return observers_.has_enum(Representation::many)
                   ? observers_.as<ObserverList>()
                   : nullptr;
    }

    void SlotObserverList::set_single(SlotObserver *observer) noexcept
    {
        observers_.set(observer, Representation::single);
    }

    void SlotObserverList::set_many(ObserverList *observers) noexcept
    {
        observers->owner = this;
        observers_.set(observers, Representation::many);
    }

    void SlotObserverList::rebind_owner() noexcept
    {
        if (auto *entries = many(); entries != nullptr) { entries->owner = this; }
    }

    void SlotObserverList::finish_traversal(ObserverList *entries) noexcept
    {
        if (--entries->notify_depth != 0) { return; }
        // Read only the spill: a visitor may have destroyed or moved the list
        // this traversal started from.
        if (auto *owner = entries->owner; owner == nullptr) { delete entries; }
        else if (entries->compact_pending) { owner->compact_many(*entries); }
    }

    void SlotObserverList::compact_many(ObserverList &observers) noexcept
    {
        if (observers.notify_depth != 0)
        {
            observers.compact_pending = true;
            return;
        }

        observers.compact();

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

    void SlotObserverList::for_each_erased(void *context, ErasedVisitor visitor) const
    {
        if (context == nullptr || visitor == nullptr) { return; }

        if (auto *entry = single(); entry != nullptr)
        {
            visitor(context, entry);
            return;
        }

        auto *entries = many();
        if (entries == nullptr) { return; }

        entries->visit([&](SlotObserver *observer, std::size_t) { visitor(context, observer); });
    }
}  // namespace hgraph
