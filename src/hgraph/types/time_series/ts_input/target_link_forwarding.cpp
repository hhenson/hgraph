#include "impl/target_link_forwarding_storage.h"

#include "target_link_ops.h"
#include "../../metadata/detail/ts_data_seams.h"

#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/util/scope.h>

#include <stdexcept>
#include <utility>

namespace hgraph::detail
{
    namespace
    {
        [[nodiscard]] TSInputTargetLinkForwardingStorage &
        forwarding_storage(TSInputTargetLinkStorage &owner) noexcept
        {
            return static_cast<TSInputTargetLinkForwardingStorage &>(owner);
        }

        [[nodiscard]] const TSInputTargetLinkForwardingStorage &
        forwarding_storage(const TSInputTargetLinkStorage &owner) noexcept
        {
            return static_cast<const TSInputTargetLinkForwardingStorage &>(owner);
        }

        void forwarding_detach_target(TSInputTargetLinkStorage &owner,
                                      bool retain_structural_target,
                                      DateTime modified_time)
        {
            auto &storage = forwarding_storage(owner);
            if (retain_structural_target)
            {
                // P4: anchor the record at the first move of the cycle; later
                // moves only change the current producer.
                auto &record = storage.move_record;
                if (!record) { record = std::make_unique<TSInputTargetLinkForwardingStorage::MoveRecord>(); }
                if (record->modified_time != modified_time)
                {
                    // A withdrawal stamp only describes its own cycle. Do
                    // not carry it into a new anchor as a value timestamp.
                    if (record->modified_time != MIN_DT && !record->sampled_current &&
                        owner.tracking.last_modified_time == record->modified_time &&
                        !owner.producer_view().has_current_value())
                    {
                        owner.tracking.last_modified_time = MIN_DT;
                    }
                    record->begin(owner, modified_time);
                }
                record->sampled_current = false;
            }
            else { storage.move_record.reset(); }
        }

        void forwarding_clear_transition(TSInputTargetLinkStorage &owner) noexcept
        {
            forwarding_storage(owner).move_record.reset();
        }

        [[nodiscard]] const TSOutputHandle &forwarding_previous_target_output(
            const TSInputTargetLinkStorage &owner) noexcept
        {
            static const TSOutputHandle empty{};
            const auto &record = forwarding_storage(owner).move_record;
            return record != nullptr ? record->previous_producer : empty;
        }

        [[nodiscard]] TSDataView forwarding_previous_target_view(
            const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &record = forwarding_storage(owner).move_record;
            return record != nullptr ? record->previous_producer.data_view() : TSDataView{};
        }

        [[nodiscard]] bool forwarding_transition_active(
            const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &record = forwarding_storage(owner).move_record;
            return record != nullptr && record->modified_time != MIN_DT &&
                   owner.tracking.last_modified_time == record->modified_time;
        }

        [[nodiscard]] bool forwarding_sampled_transition(
            const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &record = forwarding_storage(owner).move_record;
            return forwarding_transition_active(owner) && record->sampled_current;
        }

        [[nodiscard]] DateTime forwarding_transition_time(
            const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &record = forwarding_storage(owner).move_record;
            return record != nullptr ? record->modified_time : MIN_DT;
        }

        /** P6: the cycle ends where it began — the record is dropped and the
            link's own stamp restored, keeping a tick of the producer in this
            cycle (TS-16). */
        [[nodiscard]] bool forwarding_cancel_transition(TSInputTargetLinkStorage &owner,
                                                        DateTime time)
        {
            auto &storage = forwarding_storage(owner);
            const auto &producer = owner.producer_output();
            if (!storage.move_record || storage.move_record->modified_time != time ||
                !storage.move_record->previous_producer.same_as(producer))
            {
                return false;
            }
            owner.tracking.last_modified_time =
                producer.bound() && producer.data_view().modified(time)
                    ? time : storage.move_record->prior_link_time;
            owner.last_sample_time = storage.move_record->prior_sample_time;
            owner.state_.producer_notified = storage.move_record->prior_producer_notified;
            storage.move_record->clear();
            if (owner.tracking.last_modified_time != time) { owner.tracking.parent.notify_child_cancelled(time); }
            // A growing list may have cached the transient producer's update.
            // Refresh its positions even when the restored clock is unchanged.
            else { owner.record_target_modified(time); }
            return true;
        }

        void forwarding_publish_sampled_transition(TSInputTargetLinkStorage &owner,
                                                   DateTime modified_time,
                                                   bool sampled)
        {
            auto &storage = forwarding_storage(owner);
            auto &record = storage.move_record;
            if (!record) { record = std::make_unique<TSInputTargetLinkForwardingStorage::MoveRecord>(); }
            // A record left by an earlier cycle names a prior producer this
            // cycle never moved from; a sample must not replay it (T6).
            if (record->modified_time != modified_time) { record->clear(); }
            record->modified_time = modified_time;
            record->sampled_current = sampled;
        }

        void forwarding_unbind_noexcept(TSInputTargetLinkStorage &owner) noexcept
        {
            forwarding_storage(owner).move_record.reset();
        }

        void forwarding_source_invalidated(TSInputTargetLinkStorage &owner,
                                           const TSDataTracking *) noexcept
        {
            auto &storage = forwarding_storage(owner);
            // Every link showing the expired producer is cleared in one step
            // (P7); its own subscription to the producer does the same for it.
            storage.producer.reset();
            storage.move_record.reset();
        }

        DynamicStorageMetrics forwarding_dynamic_storage_metrics(
            const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &storage = forwarding_storage(owner);
            DynamicStorageMetrics result = storage.followers.dynamic_storage_metrics();
            if (storage.move_record)
            {
                result.live_bytes += sizeof(TSInputTargetLinkForwardingStorage::MoveRecord);
                result.reserved_bytes += sizeof(TSInputTargetLinkForwardingStorage::MoveRecord);
            }
            return result;
        }

        void forwarding_no_structural_action(TSInputTargetLinkStorage &) noexcept {}
        void forwarding_no_structural_action_at(TSInputTargetLinkStorage &, DateTime) {}
        void forwarding_no_structural_add(TSInputTargetLinkStorage &, SlotObserver *)
        {
            throw std::logic_error("forwarding target links do not support slot observers");
        }
        void forwarding_no_structural_key_source_invalidated(TSInputTargetLinkStorage &,
                                                             const TSDataTracking *) noexcept {}
        const TSDataTracking &forwarding_no_structural_key_tracking(TSInputTargetLinkStorage &)
        {
            throw std::logic_error("forwarding target links do not expose key-set tracking");
        }
        TSDataTracking &forwarding_no_structural_mutable_key_tracking(TSInputTargetLinkStorage &)
        {
            throw std::logic_error("forwarding target links do not expose key-set tracking");
        }
        void forwarding_no_structural_restore_key_set_time(TSInputTargetLinkStorage &, DateTime time)
        {
            if (time != MIN_DT)
            {
                throw std::invalid_argument("non-keyed alias has a key-set checkpoint clock");
            }
        }
    }  // namespace

    TSOutputHandle forwarding_producer_for(const TSOutputHandle &target)
    {
        const auto data = target.data_view();
        const auto *link = target_link_storage(data);
        if (link == nullptr || !link->tracks_producer()) { return target; }
        return link->tracks_keyed_producer() ? keyed_link_producer(data) : link->producer_output();
    }

    [[nodiscard]] bool forwarding_prior_was_published(const TSInputTargetLinkStorage &owner,
                                                      DateTime time)
    {
        const auto &record = forwarding_storage(owner).move_record;
        if (record == nullptr || record->modified_time != time || !record->previous_producer.bound())
        {
            return false;
        }
        return record->previous_producer.view(time).valid();
    }

    void forwarding_suppress_unpublished_withdrawal(TSInputTargetLinkStorage &owner,
                                                    DateTime time)
    {
        const auto &record = forwarding_storage(owner).move_record;
        if (record == nullptr) { return; }
        if (owner.tracking.last_modified_time == time)
        {
            owner.tracking.last_modified_time = record->prior_link_time;
        }
    }

    TSInputTargetLinkForwardingStorage::MoveRecord::~MoveRecord() { clear(); }

    void TSInputTargetLinkForwardingStorage::MoveRecord::notify(DateTime time)
    {
        // The prior producer is no longer needed for cancellation. Its
        // next tick must not erase the distinction between a withdrawal
        // stamp and a value tick on the link that stopped showing it.
        if (time > modified_time) { release_previous(); }
    }

    void TSInputTargetLinkForwardingStorage::MoveRecord::source_invalidated(
        const TSDataTracking *) noexcept
    {
        previous_producer.reset();
    }

    void TSInputTargetLinkForwardingStorage::MoveRecord::begin(
        const TSInputTargetLinkStorage &owner, DateTime move_time) noexcept
    {
        if (modified_time == move_time) { return; }
        clear();
        const auto &prior = owner.producer_output();
        if (prior.bound()) { prior.data_view().subscribe(this); }
        previous_producer = prior;
        modified_time = move_time;
        prior_link_time = owner.tracking.last_modified_time;
        prior_sample_time = owner.last_sample_time;
        prior_producer_notified = owner.state_.producer_notified;
        sampled_current = false;
    }

    void TSInputTargetLinkForwardingStorage::MoveRecord::release_previous() noexcept
    {
        if (previous_producer.bound())
        {
            const auto prior = previous_producer.data_view();
            if (prior.valid() && prior.tracking().observers.contains(this)) { prior.unsubscribe(this); }
        }
        previous_producer.reset();
    }

    void TSInputTargetLinkForwardingStorage::MoveRecord::clear() noexcept
    {
        release_previous();
        modified_time = MIN_DT;
        prior_link_time = MIN_DT;
        prior_sample_time = MIN_DT;
        prior_producer_notified = false;
        sampled_current = false;
    }

    TSInputTargetLinkForwardingStorage::TSInputTargetLinkForwardingStorage() noexcept
        : TSInputTargetLinkStorage(target_link_forwarding_ops())
    {
    }

    TSInputTargetLinkForwardingStorage::TSInputTargetLinkForwardingStorage(
        const TSInputTargetLinkForwardingStorage &other)
        : TSInputTargetLinkStorage(other, target_link_forwarding_ops())
    {
    }

    TSInputTargetLinkForwardingStorage &TSInputTargetLinkForwardingStorage::operator=(
        const TSInputTargetLinkForwardingStorage &other)
    {
        // A copy carries no followers, and the links following THIS storage
        // followed the content the copy replaces: they are dropped, exactly
        // as move assignment drops them (hgraph#2060).
        if (this != &other) { expire_followers(); }
        TSInputTargetLinkStorage::operator=(other);
        return *this;
    }

    TSInputTargetLinkForwardingStorage::TSInputTargetLinkForwardingStorage(
        TSInputTargetLinkForwardingStorage &&other) noexcept
        : TSInputTargetLinkStorage(target_link_forwarding_ops()),
          producer(std::exchange(other.producer, {})),
          followed(std::exchange(other.followed, nullptr)),
          followers(std::move(other.followers)),
          follower(*this),
          move_record(std::move(other.move_record))
    {
        tracking = std::move(other.tracking);
        last_sample_time = std::exchange(other.last_sample_time, MIN_DT);
        other.clear_declared_source_view();
        state_.move_from(other.state_);
        if (followed != nullptr)
        {
            followed->structural_ops_->followers_list(*followed).replace(&other.follower, &follower);
        }
        // The followers' registrations moved with the list; their owner
        // links' back-pointers still name the moved-from storage. Re-point
        // each so a later unfollow removes from THIS list (the moved-from's
        // is empty) and the registration cannot outlive its follower.
        repoint_followers(other, *this);
        other.followers.clear();
    }

    TSInputTargetLinkForwardingStorage &TSInputTargetLinkForwardingStorage::operator=(
        TSInputTargetLinkForwardingStorage &&other) noexcept
    {
        if (this != &other)
        {
            // The links following THIS storage followed its old content;
            // that content is replaced, so they are dropped. The links
            // following OTHER transfer their registrations, exactly as the
            // move constructor does.
            expire_followers();
            unbind_noexcept();
            state_.active_root_node.reset();
            tracking = std::move(other.tracking);
            last_sample_time = std::exchange(other.last_sample_time, MIN_DT);
            other.clear_declared_source_view();
            producer = std::exchange(other.producer, {});
            followed = std::exchange(other.followed, nullptr);
            followers = std::move(other.followers);
            state_.move_from(other.state_);
            if (followed != nullptr)
            {
                followed->structural_ops_->followers_list(*followed).replace(&other.follower, &follower);
            }
            repoint_followers(other, *this);
            other.followers.clear();
            move_record = std::move(other.move_record);
        }
        return *this;
    }

    TSInputTargetLinkForwardingStorage::~TSInputTargetLinkForwardingStorage() noexcept
    {
        expire_followers();
        unbind_noexcept();
        set_structural_ops(target_link_no_structural_ops());
    }

    void TSInputTargetLinkForwardingStorage::follow_endpoint()
    {
        const auto &endpoint = target_output();
        const auto data = endpoint.data_view();
        auto *link = mutable_target_link_storage(data);
        if (link != nullptr && !link->tracks_producer()) { link = nullptr; }
        if (link != followed)
        {
            // A route-only bind keeps the producer's live registrations.
            // Attach the new route before dropping the old one.
            if (link != nullptr) { link->structural_ops_->followers_list(*link).add(&follower); }
            if (followed != nullptr) { followed->structural_ops_->followers_list(*followed).remove(&follower); }
            followed = link;
        }
        producer = forwarding_producer_for(endpoint);
    }

    void TSInputTargetLinkForwardingStorage::unfollow_endpoint() noexcept
    {
        if (auto *source = std::exchange(followed, nullptr); source != nullptr)
        {
            source->structural_ops_->followers_list(*source).remove(&follower);
        }
        producer.reset();
    }

    void TSInputTargetLinkForwardingStorage::producer_changed(DateTime time)
    {
        TSInputTargetLinkProducerMove move{time};
        producer_changed(move);
    }

    void TSInputTargetLinkForwardingStorage::producer_changed(TSInputTargetLinkProducerMove &move)
    {
        followers.for_each([&](SlotObserver *observer) {
            auto &link = static_cast<TSInputTargetLinkFollower *>(observer)->owner;
            link.structural_ops_->adopt_producer(link, move);
        });
    }

    void TSInputTargetLinkForwardingStorage::adopt_producer(TSInputTargetLinkProducerMove &move)
    {
        const auto time = move.time;
        const auto next = forwarding_producer_for(target_output());
        if (next.same_as(producer)) { return; }

        const bool running = time != MIN_DT;
        auto rollback = make_scope_exit<true>([this] {
            unbind_noexcept();
            expire_followers();
        });
        forwarding_detach_target(*this, running, time);
        unsubscribe_active_target();
        state_.unsubscribe_tracking();
        state_.tracks_structure = false;
        state_.tracks_key = false;
        producer = next;
        // Preserve restored sampled_binding when an endpoint restores after
        // its follower and pushes its producer quietly (time == MIN_DT).
        if (running) { state_.sampled_binding = true; }
        last_sample_time = MIN_DT;
        invalidate_sampled_delta();
        if (!running)
        {
            // A relay can lose and regain its producer without ticking this
            // link or its parent. Both changes invalidate the cached positions.
            ts_data_seams::invalidate_dynamic_parent_snapshot(tracking.parent);
        }
        if (next.bound()) { next.data_view().subscribe(&state_); }
        resubscribe_active_target(*target_output().schema());

        const bool cancelled = running && forwarding_cancel_transition(*this, time);
        producer_changed(move);
        rollback.release();
        if (!running || cancelled || !producer.same_as(next)) { return; }
        const bool sampled = producer.view(time).valid();
        if (sampled || forwarding_prior_was_published(*this, time))
        {
            if (sampled) { last_sample_time = time; }
            forwarding_publish_sampled_transition(*this, time, sampled);
            // A withdrawal stamps the move for observers, the parent and
            // same-cycle cancellation, even though it has no sampled value.
            if (sampled) { record_target_modified(time); }
            else { record_target_withdrawal(time); }
            if (target_link_has_active_path(this)) { state_.scheduling_notifier.notify(time); }
        }
        else { forwarding_suppress_unpublished_withdrawal(*this, time); }
    }

    void TSInputTargetLinkForwardingStorage::expire_followers() noexcept
    {
        followers.for_each([](SlotObserver *observer) {
            auto &link = static_cast<TSInputTargetLinkFollower *>(observer)->owner;
            link.unbind_noexcept();
            ts_data_seams::invalidate_dynamic_parent_snapshot(link.tracking.parent);
            // Descendants still follow this endpoint, which now has no producer.
            static_cast<void>(fallback_on_exception(false, [&] {
                link.structural_ops_->producer_changed(link, MIN_DT);
                return true;
            }));
        });
    }

    const TSInputTargetLinkStructuralOps &target_link_forwarding_ops() noexcept
    {
        static const TSInputTargetLinkStructuralOps ops{
            .supports_structural = false,
            .supports_forwarding = true,
            .producer = [](const TSInputTargetLinkStorage &owner) noexcept -> const TSOutputHandle & {
                return forwarding_storage(owner).producer;
            },
            .attach_endpoint = [](TSInputTargetLinkStorage &owner) {
                forwarding_storage(owner).follow_endpoint();
            },
            .detach_endpoint = [](TSInputTargetLinkStorage &owner) noexcept {
                forwarding_storage(owner).unfollow_endpoint();
            },
            .adopt_producer = [](TSInputTargetLinkStorage &owner,
                                 TSInputTargetLinkProducerMove &move) {
                forwarding_storage(owner).adopt_producer(move);
            },
            .followed_endpoint = [](TSInputTargetLinkStorage &owner) noexcept -> TSInputTargetLinkStorage * {
                return forwarding_storage(owner).followed;
            },
            .repoint_followed = [](TSInputTargetLinkStorage &owner,
                                   TSInputTargetLinkStorage *endpoint) noexcept {
                forwarding_storage(owner).followed = endpoint;
            },
            .followers_list = [](TSInputTargetLinkStorage &owner) noexcept -> SlotObserverList & {
                return forwarding_storage(owner).followers;
            },
            .producer_changed = [](TSInputTargetLinkStorage &owner, DateTime time) {
                forwarding_storage(owner).producer_changed(time);
            },
            .expire_followers = [](TSInputTargetLinkStorage &owner) noexcept {
                forwarding_storage(owner).expire_followers();
            },
            .clear_transition = &forwarding_clear_transition,
            .subscribe_key_set_tracking = &forwarding_no_structural_action,
            .subscribe_slot_observers = &forwarding_no_structural_action,
            .publish_sampled_transition = &forwarding_publish_sampled_transition,
            .cancel_transition = &forwarding_cancel_transition,
            .detach_target = &forwarding_detach_target,
            .unbind_noexcept = &forwarding_unbind_noexcept,
            .source_invalidated = &forwarding_source_invalidated,
            .add_slot_observer = &forwarding_no_structural_add,
            .remove_slot_observer = &forwarding_no_structural_add,
            .key_set_tracking = &forwarding_no_structural_key_tracking,
            .mutable_key_set_tracking = &forwarding_no_structural_mutable_key_tracking,
            .record_key_set_modified = &forwarding_no_structural_action_at,
            .key_set_source_invalidated = &forwarding_no_structural_key_source_invalidated,
            .previous_target_output = &forwarding_previous_target_output,
            .previous_target_view = &forwarding_previous_target_view,
            .transition_active = &forwarding_transition_active,
            .sampled_transition = &forwarding_sampled_transition,
            .transition_time = &forwarding_transition_time,
            .dynamic_storage_metrics = &forwarding_dynamic_storage_metrics,
            .before_move_assignment_source = &forwarding_no_structural_action,
            .resubscribe_after_move_assignment = &forwarding_no_structural_action,
            .checkpoint_key_set_time = [](const TSInputTargetLinkStorage &) noexcept -> DateTime {
                return MIN_DT;
            },
            .restore_key_set_time = &forwarding_no_structural_restore_key_set_time,
        };
        return ops;
    }
}  // namespace hgraph::detail
