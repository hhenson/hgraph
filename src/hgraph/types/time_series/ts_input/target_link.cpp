#include <hgraph/types/time_series/ts_input/target_link.h>

#include "impl/target_link_forwarding_storage.h"
#include "impl/target_link_structural_storage.h"
#include "target_link_ops.h"
#include "../../metadata/detail/ts_data_seams.h"
#include "../detail/ts_input_seams.h"
#include "../ts_data/deferred_publish.h"
#include "../ts_data/ownership.h"
#include "../ts_data/retained_bindings.h"

#include <hgraph/runtime/node.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/ts_data/proxy.h>
#include <hgraph/types/time_series/ts_input/detail.h>

#include <hgraph/types/value/value_hash.h>
#include <hgraph/util/scope.h>

#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <string>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hgraph::detail
{
    const TSInputTargetLinkStorage *slot_source_link(const TSDataView &data) noexcept
    {
        auto current = data.borrowed_ref();
        while (current.valid())
        {
            if (const auto *link = target_link_storage(current)) { return link; }
            if (current.storage_type().plan() != &MemoryUtils::plan_for<TSDProxy>()) { return nullptr; }
            current = static_cast<const TSDProxy *>(current.data())->source_view();
        }
        return nullptr;
    }

    struct TSInputTargetLinkStructuralStorage::StructuralTransition : Notifiable
    {
        struct KeySetNotifier final : KeyedNotifiable
        {
            explicit KeySetNotifier(TSInputTargetLinkStorage &owner_) noexcept : owner(&owner_) {}

            void notify(DateTime modified_time) override
            {
                if (owner != nullptr) { owner->record_key_set_modified(modified_time); }
            }

            void keys_replaced(DateTime time) override
            {
                if (owner) { owner->mutable_key_set_tracking().observers.notify_keys(time); }
            }
            void key_modified(const ValueView &key, DateTime time) override
            {
                if (owner) { owner->mutable_key_set_tracking().observers.notify_key(key, time); }
            }
            void source_invalidated(const TSDataTracking *source) noexcept override
            {
                if (owner != nullptr) { owner->key_set_source_invalidated(source); }
            }

            TSInputTargetLinkStorage *owner{nullptr};
        };

        explicit StructuralTransition(TSInputTargetLinkStorage &owner) noexcept
            : key_set_notifier(owner)
        {
        }

        ~StructuralTransition() override
        {
            DeferredTSDNotificationScope::cancel_tracking(&key_set_tracking);
            clear();
        }

        void notify(DateTime time) override
        {
            if (time > modified_time) { clear(); }
        }

        void source_invalidated(const TSDataTracking *) noexcept override { previous_target.reset(); }

        void begin(const TSInputTargetLinkStorage &owner, DateTime time, DateTime keys_time)
        {
            if (modified_time == time) { return; }
            clear();
            const auto &prior = owner.producer_output();
            if (prior.bound()) { prior.data_view().subscribe(this); }
            previous_target = prior;
            modified_time = time;
            prior_link_time = owner.tracking.last_modified_time;
            prior_key_set_time = keys_time;
            prior_sample_time = owner.last_sample_time;
        }

        TSOutputHandle previous_target{};
        DateTime       prior_link_time{MIN_DT};
        DateTime       prior_key_set_time{MIN_DT};
        DateTime       prior_sample_time{MIN_DT};
        DateTime       modified_time{MIN_DT};
        bool           sampled_current{false};
        TSDataTracking key_set_tracking{};
        KeySetNotifier key_set_notifier;
        bool           key_set_requested{false};
        bool           key_set_subscribed{false};

        void clear() noexcept
        {
            if (previous_target.bound())
            {
                auto prior = previous_target.data_view();
                if (prior.tracking().observers.contains(this)) { prior.unsubscribe(this); }
            }
            previous_target.reset();
            modified_time = MIN_DT;
            prior_sample_time = MIN_DT;
            sampled_current = false;
        }

        void rebind_owner(TSInputTargetLinkStorage &owner) noexcept
        {
            key_set_notifier.owner = &owner;
        }
    };

    namespace
    {
        /** RFC 0036: the bound output can retarget without the link rebinding. */
        [[nodiscard]] bool target_can_move(const TSOutputHandle &target) noexcept
        {
            const auto *schema = target.schema();
            return (schema != nullptr && schema->kind == TSTypeKind::REF) ||
                   target_link_storage(target.data_view()) != nullptr;
        }

        [[nodiscard]] bool is_closed_union_narrowing(
            const TSValueTypeMetaData &requested,
            const TSValueTypeMetaData *source) noexcept;

        /**
         * The handle a bind of ``output`` into a slot of ``schema`` records.
         *
         * A REF source bound into a concrete slot is transparent, so the
         * recorded handle is the *referenced* output, not the reference. Both
         * ``bind_impl`` and the "is this link already bound to that source?"
         * test go through here, so a caller re-offering the same source
         * compares like with like (RFC 0036).
         */
        [[nodiscard]] TSOutputHandle bind_target_handle(const TSValueTypeMetaData &schema,
                                                        const TSOutputView &output)
        {
            const bool closed_union_narrowing = is_closed_union_narrowing(schema, output.schema());
            const bool signal_from_reference =
                schema.kind == TSTypeKind::SIGNAL && output.schema() != nullptr &&
                output.schema()->kind == TSTypeKind::REF;
            // SIGNAL accepts every concrete time-series shape, but it never
            // binds to a reference (TS-18): offered a REF, it binds to the
            // designated output through the same adapter as an ordinary
            // input, and ticks with that output rather than the designation.
            return (schema.kind == TSTypeKind::SIGNAL && !signal_from_reference) || closed_union_narrowing
                       ? output.handle()
                       : output.binding_for(schema);
        }

        [[nodiscard]] bool is_closed_union_narrowing(
            const TSValueTypeMetaData &requested,
            const TSValueTypeMetaData *source) noexcept
        {
            if (source == nullptr || requested.kind != TSTypeKind::TS || source->kind != TSTypeKind::TS ||
                requested.value_schema == nullptr || source->value_schema == nullptr ||
                !requested.value_schema->is_named_bundle() || !source->value_schema->is_named_bundle())
            {
                return false;
            }
            return TypeRegistry::instance().value_is_a(requested.value_schema, source->value_schema);
        }

        void unsubscribe_node(TSInputTargetActiveNode &node,
                              TSInputTargetLinkState::SchedulingNotifier &notifier) noexcept
        {
            if (!node.observed.bound())
            {
                node.scheduling_subscribed = false;
                return;
            }
            [[maybe_unused]] auto reset_observed = make_scope_exit([&]() noexcept {
                node.scheduling_subscribed = false;
                node.observed.reset();
                node.resolved = {};
            });
            if (!node.scheduling_subscribed) { return; }
            Notifiable *const observer = node.own_observer != nullptr
                                             ? static_cast<Notifiable *>(node.own_observer.get())
                                             : &notifier;
            auto view = node.observed.data_view();
            if (node.observation_kind == TSInputObservationKind::Key)
            {
                // The key bucket is gone once the source invalidated or the
                // key was never registered: nothing to release then.
                if (view.valid() && view.tracking().observers.contains_key(node.key.view(), observer))
                {
                    [[maybe_unused]] auto unsubscribe_observer =
                        make_scope_exit<true>([&] { view.unsubscribe_key(node.key.view(), observer); });
                }
                return;
            }
            if (view.valid() && view.tracking().observers.contains(observer))
            {
                [[maybe_unused]] auto unsubscribe_observer =
                    make_scope_exit<true>([&] { view.unsubscribe(observer); });
            }
        }

        void unsubscribe_handle_noexcept(TSOutputHandle &observed, Notifiable *observer) noexcept
        {
            if (!observed.bound()) { return; }
            // Destruction can run after the observed output has already cleared observers;
            // normal unbind() remains strict for graph operation.
            if (observer != nullptr)
            {
                static_cast<void>(fallback_on_exception(false, [&] {
                    auto view = observed.data_view();
                    if (view.valid() && view.tracking().observers.contains(observer)) { view.unsubscribe(observer); }
                    return true;
                }));
            }
            observed.reset();
        }

        void unsubscribe_tree(TSInputTargetActiveNode &node,
                              TSInputTargetLinkState::SchedulingNotifier &notifier) noexcept
        {
            unsubscribe_node(node, notifier);
            node.key_watch.reset();
            node.link_watch.reset();
            node.awaiting_leaf = false;
            node.awaiting_position = false;
            node.awaiting_child_count = 0;
            node.awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
            node.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) {
                unsubscribe_tree(child, notifier);
            });
        }

        void unsubscribe_tree_noexcept(TSInputTargetActiveNode &node,
                                       TSInputTargetLinkState::SchedulingNotifier &notifier) noexcept
        {
            if (node.scheduling_subscribed) { unsubscribe_node(node, notifier); }
            else { node.observed.reset(); }
            node.resolved = {};
            node.scheduling_subscribed = false;
            node.key_watch.reset();
            node.link_watch.reset();
            node.awaiting_leaf = false;
            node.awaiting_position = false;
            node.awaiting_child_count = 0;
            node.awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
            node.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) {
                unsubscribe_tree_noexcept(child, notifier);
            });
        }

        void replace_observer(const TSOutputHandle &observed,
                              Notifiable           *previous,
                              Notifiable           *replacement) noexcept
        {
            if (!observed.bound() || previous == nullptr || replacement == nullptr) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                observed.data_view().replace_observer(previous, replacement);
                return true;
            }));
        }

        void replace_tree_observers(TSInputTargetActiveNode                    &node,
                                    TSInputTargetLinkState::SchedulingNotifier &previous,
                                    TSInputTargetLinkState::SchedulingNotifier &replacement,
                                    TSInputTargetLinkState                     &state) noexcept
        {
            if (node.key_watch != nullptr) { node.key_watch->state = &state; }
            if (node.link_watch != nullptr) { node.link_watch->state = &state; }
            // A path's own observer moves with its node; only its state changes.
            if (node.own_observer != nullptr) { node.own_observer->state = &state; }
            else if (node.scheduling_subscribed)
            {
                if (node.observation_kind == TSInputObservationKind::Key)
                    node.observed.data_view().replace_key_observer(
                        node.key.view(), &previous, &replacement);
                else { replace_observer(node.observed, &previous, &replacement); }
            }
            node.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) {
                replace_tree_observers(child, previous, replacement, state);
            });
        }

        [[nodiscard]] TSSDataView target_slot_set(const TSInputTargetLinkStorage &link)
        {
            auto target = link.producer_view();
            if (!target.valid() || target.schema() == nullptr)
            {
                throw std::logic_error("Target-link slot observer requires a bound structural target");
            }
            auto structural = structural_observation_for(target);
            return structural.as_set();
        }

        [[nodiscard]] TSInputTargetLinkStructuralStorage &
        structural_storage(TSInputTargetLinkStorage &owner) noexcept
        {
            return static_cast<TSInputTargetLinkStructuralStorage &>(owner);
        }

        [[nodiscard]] const TSInputTargetLinkStructuralStorage &
        structural_storage(const TSInputTargetLinkStorage &owner) noexcept
        {
            return static_cast<const TSInputTargetLinkStructuralStorage &>(owner);
        }

        /** A proxy delegates slot reads without registering as a follower.
            Check each ordinary chain for a path to the owner when it has
            followers (P10). Always resume from the chain's cached producer:
            a silent stop can leave a proxy alive past an unbound endpoint (P7). */
        void check_forwarding_cycle(TSInputTargetLinkStorage &owner,
                                    const TSOutputHandle &target)
        {
            const bool has_followers = !owner.structural_ops().followers_list(owner).empty();
            auto *source = slot_source_link(target.data_view());
            while (source != nullptr)
            {
                auto *endpoint = source;
                do
                {
                    if (endpoint == &owner) { throw std::logic_error("Time-series forwarding output cycle"); }
                    if (!has_followers || !endpoint->tracks_producer()) { break; }
                    endpoint = target_link_storage(endpoint->target_view());
                } while (endpoint != nullptr);
                if (!source->tracks_producer()) { return; }
                source = slot_source_link(source->producer_view());
            }
        }

        [[nodiscard]] TSOutputHandle checked_target_handle(TSInputTargetLinkStorage &owner,
                                                          const TSValueTypeMetaData &schema,
                                                          const TSOutputView &output)
        {
            if (!owner.tracks_producer()) { return bind_target_handle(schema, output); }
            // Adapting just the dictionary values preserves the slot source.
            // Check it before binding_for can cache a proxy and subscribe it
            // to the route we are about to reject.
            const auto *source = output.schema();
            if (schema.kind == TSTypeKind::TSD && source != nullptr && source->kind == TSTypeKind::TSD &&
                schema.key_type() == source->key_type())
            {
                check_forwarding_cycle(owner, output.handle());
                return bind_target_handle(schema, output);
            }
            auto target = bind_target_handle(schema, output);
            check_forwarding_cycle(owner, target);
            return target;
        }

        [[nodiscard]] TSInputTargetLinkStructuralStorage::StructuralTransition &
        ensure_structural_transition(TSInputTargetLinkStorage &owner)
        {
            auto &storage = structural_storage(owner);
            if (!storage.structural_transition)
            {
                storage.structural_transition =
                    std::make_unique<TSInputTargetLinkStructuralStorage::StructuralTransition>(owner);
                if (owner.producer_output().bound())
                {
                    storage.structural_transition->key_set_tracking.last_modified_time = target_slot_set(owner).last_modified_time();
                }
            }
            return *storage.structural_transition;
        }

        void structural_clear_transition(TSInputTargetLinkStorage &owner) noexcept
        {
            auto &transition = structural_storage(owner).structural_transition;
            if (transition) { transition->clear(); }
        }

        void structural_record_key_set_modified(TSInputTargetLinkStorage &owner,
                                                DateTime modified_time)
        {
            auto &transition = ensure_structural_transition(owner);
            if (DeferredTSDNotificationScope::try_defer_tracking_for_owner(
                    owner.tracking, transition.key_set_tracking, modified_time))
            {
                if (modified_time > transition.key_set_tracking.last_modified_time)
                {
                    transition.key_set_tracking.last_modified_time = modified_time;
                }
                return;
            }
            static_cast<void>(transition.key_set_tracking.record_modified(modified_time));
        }

        void structural_key_set_source_invalidated(TSInputTargetLinkStorage &owner,
                                                   const TSDataTracking *source) noexcept
        {
            static_cast<void>(source);
            auto &transition = structural_storage(owner).structural_transition;
            if (transition) { transition->key_set_subscribed = false; }
        }

        void structural_subscribe_key_set_tracking(TSInputTargetLinkStorage &owner)
        {
            auto &transition = structural_storage(owner).structural_transition;
            if (!owner.producer_output().bound() || !transition || !transition->key_set_requested ||
                transition->key_set_subscribed) { return; }
            auto key_set = target_slot_set(owner).base();
            key_set.subscribe(&transition->key_set_notifier);
            auto rollback = make_scope_exit<true>([&] { key_set.unsubscribe(&transition->key_set_notifier); });
            key_set.subscribe_key_relay(&transition->key_set_notifier);
            transition->key_set_subscribed = true;
            rollback.release();
        }

        void structural_unsubscribe_key_set_tracking(TSInputTargetLinkStorage &owner) noexcept
        {
            auto &transition = structural_storage(owner).structural_transition;
            if (!owner.producer_output().bound() || !transition || !transition->key_set_subscribed) { return; }
            auto clear_subscribed = make_scope_exit([&] { transition->key_set_subscribed = false; });
            static_cast<void>(fallback_on_exception(false, [&] {
                auto keys = target_slot_set(owner).base();
                keys.unsubscribe_key_relay(&transition->key_set_notifier);
                keys.unsubscribe(&transition->key_set_notifier);
                return true;
            }));
        }

        DateTime structural_checkpoint_key_set_time(const TSInputTargetLinkStorage &owner)
        {
            const auto &transition = structural_storage(owner).structural_transition;
            const auto local_time = transition ? transition->key_set_tracking.last_modified_time : MIN_DT;
            if ((transition && transition->key_set_requested) || !owner.producer_output().bound()) { return local_time; }
            return std::max(local_time, target_slot_set(owner).last_modified_time());
        }

        void structural_restore_key_set_time(TSInputTargetLinkStorage &owner, DateTime time)
        {
            auto &transition = ensure_structural_transition(owner);
            transition.key_set_tracking.last_modified_time = time;
            structural_subscribe_key_set_tracking(owner);
        }

        void structural_subscribe_slot_observers(TSInputTargetLinkStorage &owner)
        {
            auto &storage = structural_storage(owner);
            if (!owner.producer_output().bound() || storage.slot_observers.empty()) { return; }

            auto set = target_slot_set(owner);
            std::vector<SlotObserver *> subscribed;
            subscribed.reserve(storage.slot_observers.size());
            auto rollback = make_scope_exit<true>([&] {
                for (SlotObserver *observer : subscribed) { set.unsubscribe_slot_observer(observer); }
            });
            storage.slot_observers.for_each([&](SlotObserver *observer) {
                set.subscribe_slot_observer(observer);
                subscribed.push_back(observer);
            });
            storage.slot_observers_subscribed = true;
            rollback.release();
        }

        void structural_unsubscribe_slot_observers(TSInputTargetLinkStorage &owner)
        {
            auto &storage = structural_storage(owner);
            if (!owner.producer_output().bound() || !storage.slot_observers_subscribed) { return; }
            auto clear_subscribed = make_scope_exit([&] { storage.slot_observers_subscribed = false; });
            auto set = target_slot_set(owner);
            storage.slot_observers.for_each(
                [&](SlotObserver *observer) { set.unsubscribe_slot_observer(observer); });
        }

        void structural_unsubscribe_slot_observers_noexcept(TSInputTargetLinkStorage &owner) noexcept
        {
            auto &storage = structural_storage(owner);
            if (!owner.producer_output().bound() || !storage.slot_observers_subscribed) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                structural_unsubscribe_slot_observers(owner);
                return true;
            }));
        }

        void structural_publish_sampled_transition(TSInputTargetLinkStorage &owner,
                                                   DateTime modified_time, bool sampled)
        {
            auto &transition = ensure_structural_transition(owner);
            // A transition left by an earlier cycle names a prior producer this
            // cycle never moved from; a sample must not replay its removals.
            if (transition.modified_time != modified_time) { transition.clear(); }
            transition.modified_time = modified_time;
            transition.sampled_current = sampled;
            structural_record_key_set_modified(owner, modified_time);
            transition.key_set_tracking.observers.notify_keys(modified_time);
        }

        bool structural_cancel_transition(TSInputTargetLinkStorage &owner, DateTime time)
        {
            const auto &producer = owner.producer_output();
            auto &transition = structural_storage(owner).structural_transition;
            if (!transition || transition->modified_time != time || !transition->previous_target.same_as(producer))
            {
                return false;
            }
            const auto keys_time = producer.bound() ? target_slot_set(owner).last_modified_time() : MIN_DT;
            owner.tracking.last_modified_time = producer.data_view().modified(time) ? time : transition->prior_link_time;
            transition->key_set_tracking.last_modified_time = keys_time == time ? time : transition->prior_key_set_time;
            // A later write can cancel back to this sample even when the
            // producer's own clocks predate it.
            owner.last_sample_time = transition->prior_sample_time;
            transition->clear();
            if (owner.tracking.last_modified_time != time) { owner.tracking.parent.notify_child_cancelled(time); }
            return true;
        }

        [[nodiscard]] bool structural_prior_was_published(const TSInputTargetLinkStorage &owner, DateTime time,
                                               TSInputTargetLinkStructuralStorage::ProducerMove *move = nullptr)
        {
            const auto prior = owner.previous_target_view();
            if (!prior.valid()) { return false; }
            const auto stamp = prior.last_modified_time();
            if (stamp != MIN_DT && stamp < time) { return true; }
            if (!prior.modified(time)) { return false; }
            if (move == nullptr) { return has_published_structural_state(prior, time); }
            const auto [position, inserted] = move->prior_publications.try_emplace(&prior.tracking(), false);
            if (inserted) { position->second = has_published_structural_state(prior, time); }
            return position->second;
        }

        void structural_suppress_unpublished_withdrawal(TSInputTargetLinkStorage &owner, DateTime time)
        {
            const auto &transition = structural_storage(owner).structural_transition;
            if (!transition) { return; }
            if (owner.tracking.last_modified_time == time)
            {
                owner.tracking.last_modified_time = transition->prior_link_time;
            }
            if (transition->key_set_tracking.last_modified_time == time)
            {
                transition->key_set_tracking.last_modified_time = transition->prior_key_set_time;
            }
        }

        /** P5 dispatch: the recorded prior producer decides, whatever the kind. */
        [[nodiscard]] bool prior_was_published(const TSInputTargetLinkStorage &owner, DateTime time)
        {
            return owner.tracks_keyed_producer() ? structural_prior_was_published(owner, time)
                                                 : forwarding_prior_was_published(owner, time);
        }

        void suppress_unpublished_withdrawal(TSInputTargetLinkStorage &owner, DateTime time)
        {
            if (owner.tracks_keyed_producer()) { structural_suppress_unpublished_withdrawal(owner, time); }
            else { forwarding_suppress_unpublished_withdrawal(owner, time); }
        }

        void structural_detach_target(TSInputTargetLinkStorage &owner,
                                      bool retain_structural_target,
                                      DateTime modified_time)
        {
            auto &storage = structural_storage(owner);
            if (retain_structural_target)
            {
                owner.tell_withdrawal(modified_time);
                auto &transition = ensure_structural_transition(owner);
                if (transition.modified_time != modified_time &&
                    transition.modified_time != MIN_DT && !transition.sampled_current &&
                    owner.tracking.last_modified_time == transition.modified_time &&
                    !owner.producer_view().has_current_value())
                {
                    owner.tracking.last_modified_time = MIN_DT;
                    if (transition.key_set_tracking.last_modified_time == transition.modified_time)
                    {
                        transition.key_set_tracking.last_modified_time = MIN_DT;
                    }
                }
                transition.begin(owner, modified_time, structural_checkpoint_key_set_time(owner));
                transition.sampled_current = false;
            }
            else { structural_clear_transition(owner); }
            structural_unsubscribe_key_set_tracking(owner);
            if (owner.producer_output().bound() && storage.slot_observers_subscribed)
            {
                storage.slot_observers.notify_clear();
                structural_unsubscribe_slot_observers(owner);
            }
        }

        void structural_unbind_noexcept(TSInputTargetLinkStorage &owner) noexcept
        {
            auto &storage = structural_storage(owner);
            structural_unsubscribe_key_set_tracking(owner);
            if (owner.producer_output().bound() && storage.slot_observers_subscribed)
            {
                static_cast<void>(fallback_on_exception(false, [&] {
                    storage.slot_observers.notify_clear();
                    return true;
                }));
                structural_unsubscribe_slot_observers_noexcept(owner);
            }
            if (!owner.state_.retained_route) { structural_clear_transition(owner); }
        }

        void structural_source_invalidated(TSInputTargetLinkStorage &owner, const TSDataTracking *source) noexcept
        {
            auto &storage = structural_storage(owner);
            const bool notify_slot_clear = storage.slot_observers_subscribed;
            if (owner.producer_output().bound())
            {
                const auto keys = target_slot_set(owner);
                if (&keys.base().tracking() == source) { structural_key_set_source_invalidated(owner, source); }
                structural_unsubscribe_key_set_tracking(owner);
                structural_unsubscribe_slot_observers_noexcept(owner);
            }
            structural_clear_transition(owner);
            storage.producer.reset();
            if (notify_slot_clear)
            {
                static_cast<void>(fallback_on_exception(false, [&] {
                    storage.slot_observers.notify_clear();
                    return true;
                }));
            }
        }

        void structural_add_slot_observer(TSInputTargetLinkStorage &owner,
                                          SlotObserver *observer)
        {
            auto &storage = structural_storage(owner);
            storage.slot_observers.add(observer);
            auto rollback = make_scope_exit<true>([&] { storage.slot_observers.remove(observer); });
            if (owner.producer_output().bound())
            {
                target_slot_set(owner).subscribe_slot_observer(observer);
                storage.slot_observers_subscribed = true;
            }
            rollback.release();
        }

        void structural_remove_slot_observer(TSInputTargetLinkStorage &owner,
                                             SlotObserver *observer)
        {
            auto &storage = structural_storage(owner);
            if (owner.producer_output().bound() && storage.slot_observers_subscribed)
            {
                target_slot_set(owner).unsubscribe_slot_observer(observer);
            }
            storage.slot_observers.remove(observer);
            if (storage.slot_observers.empty()) { storage.slot_observers_subscribed = false; }
        }

        TSDataTracking &structural_mutable_key_set_tracking(TSInputTargetLinkStorage &owner)
        {
            auto &transition = ensure_structural_transition(owner);
            if (!transition.key_set_requested)
            {
                transition.key_set_tracking.last_modified_time = structural_checkpoint_key_set_time(owner);
                transition.key_set_requested = true;
            }
            structural_subscribe_key_set_tracking(owner);
            return transition.key_set_tracking;
        }

        const TSDataTracking &structural_key_set_tracking(TSInputTargetLinkStorage &owner)
        {
            return structural_mutable_key_set_tracking(owner);
        }

        const TSOutputHandle &empty_previous_target_output() noexcept
        {
            static const TSOutputHandle empty{};
            return empty;
        }

        const TSOutputHandle &structural_previous_target_output(const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &transition = structural_storage(owner).structural_transition;
            return transition ? transition->previous_target : empty_previous_target_output();
        }

        TSDataView structural_previous_target_view(const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &transition = structural_storage(owner).structural_transition;
            return transition ? transition->previous_target.data_view() : TSDataView{};
        }

        bool structural_transition_active(const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &transition = structural_storage(owner).structural_transition;
            return transition && transition->modified_time != MIN_DT &&
                   owner.tracking.last_modified_time == transition->modified_time;
        }

        bool structural_sampled_transition(const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &transition = structural_storage(owner).structural_transition;
            if (!structural_transition_active(owner)) { return false; }
            // A new switch_ branch is bound before it runs, so the producer can
            // publish its first value after the move in the same cycle. The link
            // then shows a moved value, not a withdrawal (hgraph#2482).
            if (transition->sampled_current) { return true; }
            const auto producer = owner.producer_view();
            return producer.valid() && producer.has_current_value();
        }

        DateTime structural_transition_time(const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &transition = structural_storage(owner).structural_transition;
            return transition ? transition->modified_time : MIN_DT;
        }

        DynamicStorageMetrics structural_dynamic_storage_metrics(
            const TSInputTargetLinkStorage &owner) noexcept
        {
            const auto &storage = structural_storage(owner);
            DynamicStorageMetrics result = storage.slot_observers.dynamic_storage_metrics() +
                                           storage.followers.dynamic_storage_metrics();
            if (storage.structural_transition)
            {
                result.live_bytes += sizeof(TSInputTargetLinkStructuralStorage::StructuralTransition);
                result.reserved_bytes += sizeof(TSInputTargetLinkStructuralStorage::StructuralTransition);
                result += storage.structural_transition->key_set_tracking.observers.dynamic_storage_metrics();
            }
            return result;
        }

        void structural_before_move_assignment_source(TSInputTargetLinkStorage &owner) noexcept
        {
            auto &storage = structural_storage(owner);
            if (storage.slot_observers.empty()) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                storage.slot_observers.notify_clear();
                return true;
            }));
            structural_unsubscribe_slot_observers_noexcept(owner);
            storage.slot_observers.clear();
            storage.slot_observers_subscribed = false;
        }

        void structural_resubscribe_after_move_assignment(TSInputTargetLinkStorage &owner) noexcept
        {
            static_cast<void>(fallback_on_exception(false, [&] {
                structural_subscribe_slot_observers(owner);
                return true;
            }));
        }

        void no_structural_action(TSInputTargetLinkStorage &) noexcept {}
        void no_structural_adopt(TSInputTargetLinkStorage &, TSInputTargetLinkProducerMove &) noexcept {}
        void no_structural_action_at(TSInputTargetLinkStorage &, DateTime) {}
        void no_structural_sample(TSInputTargetLinkStorage &, DateTime, bool) {}
        bool no_structural_cancel(TSInputTargetLinkStorage &, DateTime) { return false; }
        void no_structural_detach(TSInputTargetLinkStorage &, bool, DateTime) {}
        void no_structural_source_invalidated(TSInputTargetLinkStorage &, const TSDataTracking *) noexcept {}
        void no_structural_key_source_invalidated(TSInputTargetLinkStorage &,
                                                  const TSDataTracking *) noexcept {}
        void no_structural_add(TSInputTargetLinkStorage &, SlotObserver *)
        {
            throw std::logic_error("non-structural target links do not support slot observers");
        }
        const TSDataTracking &no_structural_key_tracking(TSInputTargetLinkStorage &)
        {
            throw std::logic_error("non-structural target links do not expose key-set tracking");
        }
        TSDataTracking &no_structural_mutable_key_tracking(TSInputTargetLinkStorage &)
        {
            throw std::logic_error("non-structural target links do not expose key-set tracking");
        }
        TSDataView no_structural_previous_target(const TSInputTargetLinkStorage &) noexcept { return {}; }
        bool no_structural_flag(const TSInputTargetLinkStorage &) noexcept { return false; }
        DateTime no_structural_time(const TSInputTargetLinkStorage &) noexcept { return MIN_DT; }
        void no_structural_restore_key_set_time(TSInputTargetLinkStorage &, DateTime time)
        {
            if (time != MIN_DT) { throw std::invalid_argument("non-structural alias has a key-set checkpoint clock"); }
        }
        DynamicStorageMetrics no_structural_metrics(const TSInputTargetLinkStorage &) noexcept { return {}; }

        [[nodiscard]] const TSInputTargetLinkStructuralOps &target_link_structural_ops() noexcept
        {
            static const TSInputTargetLinkStructuralOps ops{
                .supports_structural = true,
                .supports_forwarding = true,
                .producer = [](const TSInputTargetLinkStorage &owner) noexcept -> const TSOutputHandle & {
                    return structural_storage(owner).producer;
                },
                .attach_endpoint = [](TSInputTargetLinkStorage &owner) { structural_storage(owner).follow_endpoint(); },
                .detach_endpoint = [](TSInputTargetLinkStorage &owner) noexcept { structural_storage(owner).unfollow_endpoint(); },
                .adopt_producer = [](TSInputTargetLinkStorage &owner,
                                     TSInputTargetLinkProducerMove &move) {
                    structural_storage(owner).adopt_producer(move);
                },
                .followed_endpoint = [](TSInputTargetLinkStorage &owner) noexcept -> TSInputTargetLinkStorage * {
                    return structural_storage(owner).followed;
                },
                .repoint_followed = [](TSInputTargetLinkStorage &owner,
                                       TSInputTargetLinkStorage *endpoint) noexcept {
                    structural_storage(owner).followed = endpoint;
                },
                .followers_list = [](TSInputTargetLinkStorage &owner) noexcept -> SlotObserverList & {
                    return structural_storage(owner).followers;
                },
                .producer_changed = [](TSInputTargetLinkStorage &owner, DateTime time) {
                    structural_storage(owner).producer_changed(time);
                },
                .expire_followers = [](TSInputTargetLinkStorage &owner) noexcept { structural_storage(owner).expire_followers(); },
                .clear_transition = &structural_clear_transition,
                .subscribe_key_set_tracking = &structural_subscribe_key_set_tracking,
                .subscribe_slot_observers = &structural_subscribe_slot_observers,
                .publish_sampled_transition = &structural_publish_sampled_transition,
                .cancel_transition = &structural_cancel_transition,
                .detach_target = &structural_detach_target,
                .unbind_noexcept = &structural_unbind_noexcept,
                .source_invalidated = &structural_source_invalidated,
                .add_slot_observer = &structural_add_slot_observer,
                .remove_slot_observer = &structural_remove_slot_observer,
                .key_set_tracking = &structural_key_set_tracking,
                .mutable_key_set_tracking = &structural_mutable_key_set_tracking,
                .record_key_set_modified = &structural_record_key_set_modified,
                .key_set_source_invalidated = &structural_key_set_source_invalidated,
                .previous_target_output = &structural_previous_target_output,
                .previous_target_view = &structural_previous_target_view,
                .transition_active = &structural_transition_active,
                .sampled_transition = &structural_sampled_transition,
                .transition_time = &structural_transition_time,
                .dynamic_storage_metrics = &structural_dynamic_storage_metrics,
                .before_move_assignment_source = &structural_before_move_assignment_source,
                .resubscribe_after_move_assignment = &structural_resubscribe_after_move_assignment,
                .checkpoint_key_set_time = &structural_checkpoint_key_set_time,
                .restore_key_set_time = &structural_restore_key_set_time,
            };
            return ops;
        }

        /** Keep ``node``'s watch on the forwarding link ``data`` is, if it is one. */
        void sync_link_watch(TSInputTargetLinkState &state, TSInputTargetActiveNode &node, const TSDataView &data)
        {
            auto *link = mutable_target_link_storage(data);
            if (link != nullptr && !link->tracks_producer()) { link = nullptr; }
            if (node.link_watch != nullptr && node.link_watch->followed == link) { return; }
            node.link_watch = link != nullptr ? std::make_unique<TSInputTargetLinkWatch>(state, node, *link) : nullptr;
        }

        [[nodiscard]] bool project_target_path(TSDataView &current,
                                               const TSValueTypeMetaData *&current_schema,
                                               const TSInputTargetActiveNode *node,
                                               bool *missing_position,
                                               bool *missing_nested_position = nullptr,
                                               TSInputTargetLinkState *watcher = nullptr)
        {
            if (node == nullptr || node->parent == nullptr) { return current.valid() && current_schema != nullptr; }
            if (!project_target_path(current, current_schema, node->parent, missing_position, missing_nested_position,
                                     watcher))
            {
                // This step no longer reaches the link it used to cross.
                if (watcher != nullptr) { node->parent->link_watch.reset(); }
                return false;
            }
            // The root link's own moves resubscribe the trie. A link below it
            // reports its moves to a watch (hgraph#2264).
            if (watcher != nullptr && node->parent->parent != nullptr) { sync_link_watch(*watcher, *node->parent, current); }

            const auto &ops = input_endpoint_ops_for(current_schema);
            if (ops.target_child == nullptr || ops.child_schema == nullptr) { return false; }
            current = target_child_at_node(current_schema, current, *node);
            // A dictionary's missing key is watched instead (sync_key_watch).
            if (!current.valid() && current_schema->is_unbounded_tsl())
            {
                if (missing_position != nullptr) { *missing_position = true; }
                if (missing_nested_position != nullptr && node->parent->parent != nullptr)
                {
                    *missing_nested_position = true;
                }
            }
            current_schema = ops.child_schema(current_schema, node->slot);
            return current.valid() && current_schema != nullptr;
        }

        [[nodiscard]] const TSValueTypeMetaData *target_schema_at_node(
            const TSValueTypeMetaData *current,
            const TSInputTargetActiveNode *node) noexcept
        {
            if (node == nullptr || node->parent == nullptr) { return current; }
            const auto *parent_schema = target_schema_at_node(current, node->parent);
            if (parent_schema == nullptr) { return nullptr; }
            return fallback_on_exception<const TSValueTypeMetaData *>(nullptr, [&] {
                const auto &ops = input_endpoint_ops_for(parent_schema);
                return ops.child_schema != nullptr ? ops.child_schema(parent_schema, node->slot) : nullptr;
            });
        }

        [[nodiscard]] bool path_may_await_position(
            const TSValueTypeMetaData *root_schema,
            const TSInputTargetActiveNode *node) noexcept
        {
            if (root_schema == nullptr || node == nullptr || node->parent == nullptr) { return false; }
            const auto *parent_schema = target_schema_at_node(root_schema, node->parent);
            if (parent_schema != nullptr && parent_schema->is_unbounded_tsl()) { return true; }
            return path_may_await_position(root_schema, node->parent);
        }

        void propagate_awaiting(TSInputTargetActiveNode &node) noexcept;

        void set_node_awaiting_leaf(TSInputTargetActiveNode &node, bool next_leaf) noexcept
        {
            if (node.awaiting_leaf == next_leaf) { return; }
            const bool was_awaiting = node.awaiting_position;
            node.awaiting_leaf = next_leaf;
            node.awaiting_position = node.awaiting_leaf || node.awaiting_child_count != 0;
            if (node.awaiting_position != was_awaiting) { propagate_awaiting(node); }
        }

        /** Carry a change of ``node.awaiting_position`` into its ancestors. */
        void propagate_awaiting(TSInputTargetActiveNode &node) noexcept
        {
            bool child_now_awaiting = node.awaiting_position;
            TSInputTargetActiveNode *root = &node;
            for (auto *parent = node.parent; parent != nullptr; parent = parent->parent)
            {
                root = parent;
                const bool parent_was_awaiting = parent->awaiting_position;
                if (child_now_awaiting) { ++parent->awaiting_child_count; }
                else if (parent->awaiting_child_count != 0) { --parent->awaiting_child_count; }
                parent->awaiting_position = parent->awaiting_leaf || parent->awaiting_child_count != 0;
                if (parent->awaiting_position == parent_was_awaiting) { return; }
                child_now_awaiting = parent->awaiting_position;
            }
            if (!root->awaiting_position)
            {
                root->awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
            }
        }

        void update_root_awaiting_extent(TSInputTargetLinkState &state, bool nested_missing) noexcept
        {
            auto *root = state.active_root();
            if (root == nullptr) { return; }
            const auto &source = state.producer();
            root->awaiting_extent =
                root->awaiting_position && !nested_missing && source.bound() &&
                source.schema() != nullptr && source.schema()->is_unbounded_tsl()
                    ? source.data_view().indexed_child_count()
                    : TSInputTargetActiveNode::no_awaiting_extent;
        }

        [[nodiscard]] TSOutputHandle observation_at_path(
            const TSInputTargetLinkStorage &link,
            const TSValueTypeMetaData &schema,
            const TSInputTargetActiveNode &node,
            bool &missing_position,
            bool *missing_nested_position = nullptr,
            TSInputTargetLinkState *watcher = nullptr)
        {
            auto observed = link.target_output_at_path(schema, &node, &missing_position, missing_nested_position,
                                                       watcher);
            if (!observed.bound() || node.observation_kind == TSInputObservationKind::Value)
            {
                return observed;
            }

            auto structural = structural_observation_for(observed.data_view());
            return TSOutputHandle{observed.output(), std::move(structural)};
        }

        void subscribe_scheduling_notifier(TSInputTargetLinkState &state,
                                            TSInputTargetActiveNode &node)
        {
            node.scheduling_subscribed = false;
            if (!node.observed.bound() || state.scheduling_notifier.target() == nullptr) { return; }

            // The target-link state already observes the exact root target so
            // it can maintain input modification state. Reuse that callback
            // to schedule a root-active consumer instead of registering a
            // second observer and promoting the source's compact observer set
            // to heap storage. Descendant and structural observations retain
            // their dedicated subscription so their filtering is unchanged.
            if (state.active_root() == &node &&
                node.observation_kind == TSInputObservationKind::Value &&
                node.observed.same_as(state.producer()))
            {
                return;
            }

            const bool keyed = node.observation_kind == TSInputObservationKind::Key;
            // The root's key is observed through the state's own keyed
            // tracking subscription, unless a non-peered parent keeps that
            // subscription on the whole producer (hgraph#2061).
            if (keyed && state.active_root() == &node && state.may_narrow_tracking()) { return; }

            auto        view     = node.observed.data_view();
            Notifiable *observer = &state.scheduling_notifier;
            // Two paths can reach one element (TSInputTargetPathObserver). One
            // registration would serve both and leave with the first of them.
            if (node.own_observer == nullptr && view.valid() &&
                (keyed ? view.tracking().observers.contains_key(node.key.view(), observer)
                       : view.tracking().observers.contains(observer)))
            {
                node.own_observer = std::make_unique<TSInputTargetPathObserver>(state);
            }
            if (node.own_observer != nullptr) { observer = node.own_observer.get(); }

            if (keyed) { view.subscribe_key(node.key.view(), observer); }
            else { view.subscribe(observer); }
            node.scheduling_subscribed = true;
        }

        /** The dictionary ``node`` reads on the producer in hand; unbound when
            the path to it is. */
        [[nodiscard]] TSOutputHandle dictionary_at_node(const TSInputTargetLinkStorage &link,
                                                        const TSValueTypeMetaData &schema,
                                                        const TSInputTargetActiveNode &node)
        {
            bool missing_position = false;
            const auto handle = link.target_output_at_path(schema, &node, &missing_position);
            if (!handle.bound()) { return {}; }
            TSDataView dict = handle.data_view();
            if (const auto *forwarding = target_link_storage(dict); forwarding != nullptr)
            {
                dict = forwarding->producer_view();
            }
            if (!dict.valid()) { return {}; }
            return TSOutputHandle{handle.output(), dict.borrowed_ref()};
        }

        /** Hold a key watch on ``node``'s dictionary while ``node`` or a
            descendant is active (``active``). */
        void sync_key_watch(TSInputTargetLinkStorage &link, TSInputTargetLinkState &state,
                            const TSValueTypeMetaData &schema, TSInputTargetActiveNode &node, bool active)
        {
            TSOutputHandle wanted{};
            if (active && node.parent != nullptr && node.entry_key.has_value())
            {
                if (const auto dict = dictionary_at_node(link, schema, *node.parent); dict.bound())
                {
                    wanted = TSOutputHandle{dict.output(), structural_observation_for(dict.data_view())};
                }
            }
            if (node.key_watch != nullptr && node.key_watch->key_set.same_as(wanted)) { return; }
            node.key_watch.reset();
            if (!wanted.bound()) { return; }
            auto watch = std::make_unique<TSInputTargetKeyWatch>(state, node, Value{node.entry_key.view()});
            wanted.data_view().subscribe_key(watch->key.view(), watch.get());
            watch->key_set = wanted;
            node.key_watch = std::move(watch);
        }

        bool resubscribe_children(TSInputTargetLinkStorage &link, const TSValueTypeMetaData &schema,
                                  TSInputTargetActiveNode &node, bool retry_missing = false,
                                  bool *missing_nested_position = nullptr);

        bool resubscribe_tree(TSInputTargetLinkStorage &link,
                              const TSValueTypeMetaData &schema,
                              TSInputTargetActiveNode &node, bool retry_missing = false,
                              bool *missing_nested_position = nullptr)
        {
            auto &state = link.state_;
            bool appeared = false;
            if (!node.locally_active) { node.awaiting_leaf = false; }
            else if (!retry_missing || !node.observed.bound())
            {
                node.awaiting_leaf = false;
                const auto observed = observation_at_path(link, schema, node, node.awaiting_leaf,
                                                          missing_nested_position, &state);
                if (!node.observed.same_as(observed))
                {
                    unsubscribe_node(node, state.scheduling_notifier);
                    node.observed = observed;
                    node.refresh_resolved();
                    state.note_observed(node);
                    subscribe_scheduling_notifier(state, node);
                    appeared = observed.bound() && observed.data_view().has_current_value();
                }
            }

            if (resubscribe_children(link, schema, node, retry_missing, missing_nested_position)) { appeared = true; }
            if (node.entry_key.has_value())
            {
                sync_key_watch(link, state, schema, node, node.has_any_active());
            }
            return appeared;
        }

        bool resubscribe_children(TSInputTargetLinkStorage &link, const TSValueTypeMetaData &schema,
                                  TSInputTargetActiveNode &node, bool retry_missing, bool *missing_nested_position)
        {
            bool appeared = false;
            std::size_t awaiting_children = 0;
            node.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) {
                if (retry_missing && !child.awaiting_position) { return; }
                if (resubscribe_tree(link, schema, child, retry_missing, missing_nested_position)) { appeared = true; }
                if (child.awaiting_position) { ++awaiting_children; }
            });
            node.awaiting_child_count = awaiting_children;
            node.awaiting_position = node.awaiting_leaf || awaiting_children != 0;
            return appeared;
        }
    }  // namespace

    const TSInputTargetLinkStructuralOps &target_link_no_structural_ops() noexcept
    {
        static const TSInputTargetLinkStructuralOps ops{
            .supports_structural = false,
            .supports_forwarding = false,
            .producer = [](const TSInputTargetLinkStorage &owner) noexcept -> const TSOutputHandle & {
                return owner.target_output();
            },
            .attach_endpoint = &no_structural_action,
            .detach_endpoint = &no_structural_action,
            .adopt_producer = &no_structural_adopt,
            .followed_endpoint = [](TSInputTargetLinkStorage &) noexcept -> TSInputTargetLinkStorage * {
                return nullptr;
            },
            .repoint_followed = [](TSInputTargetLinkStorage &, TSInputTargetLinkStorage *) noexcept {},
            .followers_list = [](TSInputTargetLinkStorage &) noexcept -> SlotObserverList & {
                static SlotObserverList empty_followers{};
                return empty_followers;
            },
            .producer_changed = &no_structural_action_at,
            .expire_followers = &no_structural_action,
            .clear_transition = &no_structural_action,
            .subscribe_key_set_tracking = &no_structural_action,
            .subscribe_slot_observers = &no_structural_action,
            .publish_sampled_transition = &no_structural_sample,
            .cancel_transition = &no_structural_cancel,
            .detach_target = &no_structural_detach,
            .unbind_noexcept = &no_structural_action,
            .source_invalidated = &no_structural_source_invalidated,
            .add_slot_observer = &no_structural_add,
            .remove_slot_observer = &no_structural_add,
            .key_set_tracking = &no_structural_key_tracking,
            .mutable_key_set_tracking = &no_structural_mutable_key_tracking,
            .record_key_set_modified = &no_structural_action_at,
            .key_set_source_invalidated = &no_structural_key_source_invalidated,
            .previous_target_output = [](const TSInputTargetLinkStorage &) noexcept -> const TSOutputHandle & {
                return empty_previous_target_output();
            },
            .previous_target_view = &no_structural_previous_target,
            .transition_active = &no_structural_flag,
            .sampled_transition = &no_structural_flag,
            .transition_time = &no_structural_time,
            .dynamic_storage_metrics = &no_structural_metrics,
            .before_move_assignment_source = &no_structural_action,
            .resubscribe_after_move_assignment = &no_structural_action,
            .checkpoint_key_set_time = &no_structural_time,
            .restore_key_set_time = &no_structural_restore_key_set_time,
        };
        return ops;
    }

    const MemoryUtils::StoragePlan &target_link_storage_plan_for(TSTypeKind kind) noexcept
    {
        if (kind == TSTypeKind::TSS || kind == TSTypeKind::TSD)
        {
            return MemoryUtils::plan_for<TSInputTargetLinkStructuralStorage>();
        }
        if (kind == TSTypeKind::TS || kind == TSTypeKind::TSW || kind == TSTypeKind::REF ||
            kind == TSTypeKind::SIGNAL || kind == TSTypeKind::TSL || kind == TSTypeKind::TSB)
        {
            return MemoryUtils::plan_for<TSInputTargetLinkForwardingStorage>();
        }
        return MemoryUtils::plan_for<TSInputTargetLinkStorage>();
    }

    const TSInputTargetLinkStorageAccessOps &target_link_storage_access_for(
        TSTypeKind kind) noexcept
    {
        static const TSInputTargetLinkStorageAccessOps common{
            .get_const = [](const void *memory) noexcept -> const TSInputTargetLinkStorage * {
                return memory != nullptr ? MemoryUtils::cast<TSInputTargetLinkStorage>(memory) : nullptr;
            },
            .get_mutable = [](void *memory) noexcept -> TSInputTargetLinkStorage * {
                return memory != nullptr ? MemoryUtils::cast<TSInputTargetLinkStorage>(memory) : nullptr;
            },
        };
        static const TSInputTargetLinkStorageAccessOps structural{
            .get_const = [](const void *memory) noexcept -> const TSInputTargetLinkStorage * {
                return memory != nullptr
                           ? static_cast<const TSInputTargetLinkStorage *>(
                                 MemoryUtils::cast<TSInputTargetLinkStructuralStorage>(memory))
                           : nullptr;
            },
            .get_mutable = [](void *memory) noexcept -> TSInputTargetLinkStorage * {
                return memory != nullptr
                           ? static_cast<TSInputTargetLinkStorage *>(
                                 MemoryUtils::cast<TSInputTargetLinkStructuralStorage>(memory))
                           : nullptr;
            },
        };
        static const TSInputTargetLinkStorageAccessOps forwarding{
            .get_const = [](const void *memory) noexcept -> const TSInputTargetLinkStorage * {
                return memory != nullptr
                           ? static_cast<const TSInputTargetLinkStorage *>(
                                 MemoryUtils::cast<TSInputTargetLinkForwardingStorage>(memory))
                           : nullptr;
            },
            .get_mutable = [](void *memory) noexcept -> TSInputTargetLinkStorage * {
                return memory != nullptr
                           ? static_cast<TSInputTargetLinkStorage *>(
                                 MemoryUtils::cast<TSInputTargetLinkForwardingStorage>(memory))
                           : nullptr;
            },
        };
        if (kind == TSTypeKind::TSS || kind == TSTypeKind::TSD) { return structural; }
        return kind == TSTypeKind::TS || kind == TSTypeKind::TSW || kind == TSTypeKind::REF ||
                       kind == TSTypeKind::SIGNAL || kind == TSTypeKind::TSL || kind == TSTypeKind::TSB
                   ? forwarding
                   : common;
    }

    TSInputTargetActiveNode *TSInputTargetActiveNode::child_at(std::size_t slot_index) const noexcept
    {
        return children.find(slot_index);
    }

    struct TSInputTargetObservedIndex
    {
        ankerl::unordered_dense::map<const TSDataTracking *, std::vector<TSInputTargetActiveNode *>> nodes;
        std::size_t entries{0};
        /** Entry count after the build; past twice that, stale entries
            dominate and the index is dropped to be rebuilt. */
        std::size_t built{0};

        void add(TSInputTargetActiveNode &node)
        {
            nodes[node.resolved.tracking].push_back(&node);
            ++entries;
        }

        void add_tree(TSInputTargetActiveNode &node)
        {
            if (node.resolved.tracking != nullptr) { add(node); }
            node.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) { add_tree(child); });
        }

        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept
        {
            const std::size_t fixed = sizeof(TSInputTargetObservedIndex);
            const std::size_t used = entries * sizeof(TSInputTargetActiveNode *) +
                                     nodes.size() * sizeof(typename decltype(nodes)::value_type);
            const std::size_t held = entries * sizeof(TSInputTargetActiveNode *) +
                                     nodes.values().capacity() * sizeof(typename decltype(nodes)::value_type) +
                                     nodes.bucket_count() * sizeof(typename decltype(nodes)::bucket_type);
            return {fixed + used, fixed + held};
        }
    };

    void TSInputTargetObservedIndexDelete::operator()(TSInputTargetObservedIndex *index) const noexcept
    {
        delete index;
    }

    void TSInputTargetRetainedRouteDelete::operator()(TSInputTargetRetainedRoute *route) const noexcept
    {
        delete route;
    }

    void TSInputTargetLinkState::note_observed(TSInputTargetActiveNode &node) noexcept
    {
        if (observed_index == nullptr || node.resolved.tracking == nullptr) { return; }
        const bool added = fallback_on_exception(false, [&] {
            observed_index->add(node);
            return true;
        });
        if (!added || observed_index->entries > 2 * observed_index->built + 8) { observed_index.reset(); }
    }

    /**
     * Key index of a TSD node's keyed children (hgraph#2115): every child
     * with an ``entry_key``, found by key in one hash
     * probe. Non-owning; the children map owns the nodes, which are never
     * destroyed before their parent (non-pruning invariant). An ``entry_key``
     * changes only in ``label_keyed_child``, which unindexes the node first.
     */
    struct TSInputTargetEntryIndex
    {
        struct Hash
        {
            using is_transparent = void;
            [[nodiscard]] std::size_t operator()(const TSInputTargetActiveNode *node) const
            {
                return ValueHash{}(node->entry_key);
            }
            [[nodiscard]] std::size_t operator()(const ValueView &key) const { return ValueHash{}(key); }
        };
        struct Equal
        {
            using is_transparent = void;
            [[nodiscard]] bool operator()(const TSInputTargetActiveNode *left,
                                          const TSInputTargetActiveNode *right) const
            {
                return left == right || ValueEqual{}(left->entry_key, right->entry_key);
            }
            [[nodiscard]] bool operator()(const TSInputTargetActiveNode *node, const ValueView &key) const
            {
                return ValueEqual{}(node->entry_key, key);
            }
            [[nodiscard]] bool operator()(const ValueView &key, const TSInputTargetActiveNode *node) const
            {
                return ValueEqual{}(node->entry_key, key);
            }
        };
        ankerl::unordered_dense::set<TSInputTargetActiveNode *, Hash, Equal> nodes;
        /** Nodes the last sweep found reusable; each is checked again on use. */
        std::vector<TSInputTargetActiveNode *> spare{};
        std::size_t sweep_at{8};

        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept
        {
            using bucket_type = typename decltype(nodes)::bucket_type;
            return {
                .live_bytes = sizeof(TSInputTargetEntryIndex) +
                              nodes.size() * (sizeof(TSInputTargetActiveNode *) + sizeof(bucket_type)) +
                              spare.size() * sizeof(TSInputTargetActiveNode *),
                .reserved_bytes = sizeof(TSInputTargetEntryIndex) +
                                  nodes.values().capacity() * sizeof(TSInputTargetActiveNode *) +
                                  nodes.bucket_count() * sizeof(bucket_type) +
                                  spare.capacity() * sizeof(TSInputTargetActiveNode *),
            };
        }
    };

    void TSInputTargetEntryIndexDelete::operator()(TSInputTargetEntryIndex *index) const noexcept { delete index; }

    bool TSInputTargetActiveNode::has_any_active() const noexcept
    {
        return locally_active || active_descendants != 0;
    }

    DynamicStorageMetrics TSInputTargetActiveNode::dynamic_storage_metrics() const noexcept
    {
        DynamicStorageMetrics result = children.dynamic_storage_metrics() + key.dynamic_storage_metrics() +
                                          entry_key.dynamic_storage_metrics();
        if (entry_index != nullptr) { result += entry_index->dynamic_storage_metrics(); }
        if (key_watch != nullptr)
        {
            result += DynamicStorageMetrics{sizeof(TSInputTargetKeyWatch), sizeof(TSInputTargetKeyWatch)};
            result += key_watch->key.dynamic_storage_metrics();
        }
        if (link_watch != nullptr)
        {
            result += DynamicStorageMetrics{sizeof(TSInputTargetLinkWatch), sizeof(TSInputTargetLinkWatch)};
        }
        if (own_observer != nullptr)
        {
            result += DynamicStorageMetrics{sizeof(TSInputTargetPathObserver), sizeof(TSInputTargetPathObserver)};
        }
        children.for_each([&](std::size_t, const TSInputTargetActiveNode &child) {
            result.live_bytes += sizeof(TSInputTargetActiveNode);
            result.reserved_bytes += sizeof(TSInputTargetActiveNode);
            result += child.dynamic_storage_metrics();
        });
        return result;
    }


    namespace
    {
        [[nodiscard]] TSInputTargetActiveNode *find_keyed_child(const TSInputTargetActiveNode &parent,
                                                                const ValueView &key)
        {
            if (parent.entry_index == nullptr) { return nullptr; }
            const auto found = parent.entry_index->nodes.find(key);
            return found != parent.entry_index->nodes.end() ? *found : nullptr;
        }

        /**
         * Give ``child`` the key ``key`` (replacing any earlier one) and index
         * it. Everything that can throw (the key copy, its hash, the index's
         * growth) runs before the node or the index changes, so a failure
         * leaves the node as it was and owned; no node is ever destroyed here.
         */
        void label_keyed_child(TSInputTargetActiveNode &parent, TSInputTargetActiveNode &child, const ValueView &key)
        {
            Value fresh{key};
            static_cast<void>(ValueHash{}(fresh));
            if (parent.entry_index == nullptr) { parent.entry_index.reset(new TSInputTargetEntryIndex{}); }
            auto &nodes = parent.entry_index->nodes;
            // Grow geometrically: a reserve of size + 1 would reallocate on
            // every insert and make reading n keys quadratic.
            if (nodes.size() >= nodes.values().capacity()) { nodes.reserve(std::max<std::size_t>(8, 2 * nodes.size())); }
            child.key_watch.reset();
            child.link_watch.reset();
            if (child.entry_key.has_value()) { nodes.erase(&child); }
            child.entry_key = std::move(fresh);
            nodes.insert(&child);
        }
    }  // namespace

    TSInputTargetActiveNode &TSInputTargetActiveNode::ensure_child(std::size_t slot_index)
    {
        return children.ensure(slot_index, [&] {
            auto child = std::make_unique<TSInputTargetActiveNode>();
            child->parent = this;
            child->slot = slot_index;
            return child;
        });
    }

    TSDataView target_child_at_node(const TSValueTypeMetaData *parent_schema, const TSDataView &parent,
                                    const TSInputTargetActiveNode &node)
    {
        const auto &ops = input_endpoint_ops_for(parent_schema);
        if (ops.target_child == nullptr) { return {}; }
        std::size_t slot = node.slot;
        // A dictionary slot is an ordinal within one producer; the key is the
        // identity of the path, so it is resolved against the producer in hand
        // (hgraph#2115). A key that cannot be looked up has only its slot.
        if (parent_schema != nullptr && parent_schema->kind == TSTypeKind::TSD)
        {
            if (node.entry_key.has_value())
            {
                if (!parent.valid()) { return {}; }
                slot = parent.as_dict().find_stored_slot(node.entry_key.view());
            }
            else { slot &= ~TSInputTargetActiveNode::by_slot; }
        }
        return ops.target_child(parent, slot);
    }

    ValueView target_key_at_node(const TSDataView &dictionary, const TSInputTargetActiveNode &node)
    {
        if (node.entry_key.has_value()) { return node.entry_key.view(); }
        const auto entries = dictionary.as_dict();
        const auto slot    = node.slot & ~TSInputTargetActiveNode::by_slot;
        return slot < entries.slot_capacity() && entries.slot_live(slot) ? entries.key_at_slot(slot) : ValueView{};
    }

    void TSInputTargetActiveNode::clear_observed() noexcept
    {
        scheduling_subscribed = false;
        awaiting_leaf = false;
        awaiting_position = false;
        awaiting_child_count = 0;
        awaiting_extent = no_awaiting_extent;
        observed.reset();
        resolved = {};
        key_watch.reset();
        link_watch.reset();
        children.for_each([](std::size_t, TSInputTargetActiveNode &child) {
            child.clear_observed();
        });
    }

    static_assert(alignof(ValueOps) >= 2, "ResolvedObservation keeps walk_free in the low bit of its ValueOps pointer");

    void TSInputTargetActiveNode::refresh_resolved() noexcept
    {
        resolved = {};
        if (!observed.bound()) { return; }
        const TSDataView data = observed.data_view();
        if (!data.valid()) { return; }
        const auto &table = data.ops();
        resolved.tracking = table.tracking_impl(table.context, data.data());
        if (table.direct_native_value && table.value_view_impl == nullptr)
        {
            // Mirrors TSDataView::try_native_value_memory, with the ops
            // identity left to the typed reader.
            const auto *layout    = table.layout_impl(table.context);
            resolved.set_value_ops(layout->value_binding.ops());
            resolved.native_value = table.value_memory_impl(table.context, data.data());
        }
        // The structure of ts_data_alive_at without the time: a link hop
        // means a forwarding or from-REF target whose liveness is dynamic; a
        // container ancestor with per-child liveness (TSD, dynamic TSL,
        // window) can expire the slot. Fixed bundles and fixed lists have
        // static membership.
        TSDataView endpoint = data.borrowed_ref();
        bool       walk_free = true;
        while (endpoint.valid())
        {
            if (target_link_storage(endpoint) != nullptr)
            {
                walk_free = false;
                break;
            }
            const auto link = lifetime_parent(endpoint);
            if (!link.has_ts_data_parent()) { break; }
            endpoint = TSDataView{link.parent_storage_type(), link.parent_data()};
            if (const auto &ops = endpoint.ops(); ops.ownership_ops != nullptr)
            {
                const auto *schema = endpoint.schema();
                const bool  static_membership =
                    schema != nullptr && (schema->kind == TSTypeKind::TSB ||
                                          (schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl()));
                if (!static_membership)
                {
                    walk_free = false;
                    break;
                }
            }
        }
        resolved.set_walk_free(walk_free);
    }

    void TSInputTargetPathObserver::notify(DateTime modified_time)
    {
        state->scheduling_notifier.notify(modified_time);
    }

    void TSInputTargetPathObserver::source_invalidated(const TSDataTracking *source) noexcept
    {
        state->scheduling_notifier.source_invalidated(source);
    }

    void TSInputTargetLinkState::SchedulingNotifier::set_target(Notifiable *target) noexcept
    {
        target_ = target;
    }

    Notifiable *TSInputTargetLinkState::SchedulingNotifier::target() const noexcept
    {
        return target_;
    }

    void TSInputTargetLinkState::SchedulingNotifier::notify(DateTime modified_time)
    {
        if (target_ != nullptr) { target_->notify(modified_time); }
    }

    void TSInputTargetLinkState::SchedulingNotifier::source_invalidated(const TSDataTracking *source) noexcept
    {
        if (state_ != nullptr) { state_->clear_active_observed(source); }
    }

    TSInputTargetLinkState::TSInputTargetLinkState(TSInputTargetLinkStorage &owner) noexcept
        : owner(&owner),
          scheduling_notifier(*this)
    {
    }

    TSInputTargetLinkState::~TSInputTargetLinkState() noexcept
    {
        unsubscribe_active_tree();
    }

    void TSInputTargetLinkState::move_from(TSInputTargetLinkState &other) noexcept
    {
        unsubscribe_active_tree();
        target.reset();
        active_root_node.reset();

        scheduling_notifier.set_target(other.scheduling_notifier.target());
        other.scheduling_notifier.set_target(nullptr);

        target = other.target;
        target_is_reference = std::exchange(other.target_is_reference, false);
        sampled_binding = std::exchange(other.sampled_binding, false);
        writes_parent_output = std::exchange(other.writes_parent_output, false);
        tracks_structure = std::exchange(other.tracks_structure, false);
        tracks_key = std::exchange(other.tracks_key, false);
        producer_notified = std::exchange(other.producer_notified, false);
        retained_route = std::move(other.retained_route);
        observed_index = std::move(other.observed_index);
        if (producer().bound())
        {
            if (tracks_key)
                tracking_source().data_view().replace_key_observer(
                    other.active_root()->key.view(), &other, this);
            else { replace_observer(tracking_source(), &other, this); }
        }
        other.target.reset();

        if (other.active_root_node)
        {
            // Nothing is subscribed through the notifier without a target;
            // key watches are repointed either way.
            replace_tree_observers(*other.active_root_node, other.scheduling_notifier, scheduling_notifier, *this);
            active_root_node = std::move(other.active_root_node);
        }
    }

    void TSInputTargetLinkState::notify(DateTime modified_time)
    {
        if (owner != nullptr)
        {
            owner->invalidate_sampled_delta();
            if (!detail::enclosing_slots_alive(owner->tracking.parent, modified_time)) { return; }
            producer_notified = true;
        }
        // A retarget or in-place tail flush may have left active positions out
        // of range. Skip retries while a root growing list keeps a fixed or
        // smaller extent, and revisit waiting branches once it grows or after
        // an in-place tail invalidation (hgraph#2118, hgraph#2122).
        auto *root = active_root();
        bool appeared = false;
        if (root != nullptr && root->awaiting_position && target.bound())
        {
            const auto &source = producer();
            const bool fixed_extent =
                root->awaiting_extent != TSInputTargetActiveNode::no_awaiting_extent &&
                source.bound() && source.data_view().indexed_child_count() <= root->awaiting_extent;
            if (!fixed_extent)
            {
                bool nested_missing = false;
                if (resubscribe_tree(*owner, *target.schema(), *root, true, &nested_missing)) { appeared = true; }
                update_root_awaiting_extent(*this, nested_missing);
            }
        }
        if (owner != nullptr) {
            owner->record_target_modified(modified_time);
        }
        root = active_root();
        const bool root_tick = root != nullptr && root->locally_active && !root->scheduling_subscribed &&
                               ((root->observation_kind == TSInputObservationKind::Value && root->observed.same_as(producer())) ||
                                // Only a key narrowed onto this state's own
                                // subscription; otherwise the state observes
                                // every key (hgraph#2061).
                                (root->observation_kind == TSInputObservationKind::Key && tracks_key));
        if (appeared || root_tick) { scheduling_notifier.notify(modified_time); }
    }

    void TSInputTargetLinkState::key_modified(TSInputTargetActiveNode &node, DateTime modified_time)
    {
        if (owner == nullptr || !target.bound()) { return; }
        if (!detail::enclosing_slots_alive(owner->tracking.parent, modified_time)) { return; }
        // Only this path is visited, so a cycle that changes many keys costs
        // one path each. A handle may still be bound to the key's old slot, so
        // every position on the path is projected again.
        const bool was_awaiting = node.awaiting_position;
        const bool appeared = resubscribe_tree(*owner, *target.schema(), node);
        if (node.awaiting_position != was_awaiting) { propagate_awaiting(node); }
        if (node.awaiting_position && active_root() != nullptr)
        {
            active_root()->awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
        }
        if (appeared) { scheduling_notifier.notify(modified_time); }
    }

    void TSInputTargetLinkState::interior_link_moved(TSInputTargetActiveNode &node, DateTime modified_time)
    {
        if (owner == nullptr || !target.bound()) { return; }
        // A path below loses or gains a value, or moves between two. A path
        // that shows nothing before or after the move has nothing to report.
        const auto shows_value = [](auto &&self, const TSInputTargetActiveNode &step) -> bool {
            if (step.locally_active && step.observed.bound() && step.observed.data_view().has_current_value())
            {
                return true;
            }
            return step.children.any_of(
                [&](std::size_t, const TSInputTargetActiveNode &child) { return self(self, child); });
        };
        // A local observation is already subscribed to the link itself.
        // Its watch only serves paths that cross the link.
        const bool was_shown = node.children.any_of(
            [&](std::size_t, const TSInputTargetActiveNode &child) { return shows_value(shows_value, child); });
        const bool was_awaiting = node.awaiting_position;
        const bool appeared = resubscribe_children(*owner, *target.schema(), node);
        if (node.awaiting_position != was_awaiting) { propagate_awaiting(node); }
        if (node.awaiting_position && active_root() != nullptr)
        {
            active_root()->awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
        }
        if (modified_time == MIN_DT || !(was_shown || appeared)) { return; }
        if (!detail::enclosing_slots_alive(owner->tracking.parent, modified_time)) { return; }
        scheduling_notifier.notify(modified_time);
    }

    void TSInputTargetLinkState::interior_link_expired(TSInputTargetActiveNode &node) noexcept
    {
        const bool was_awaiting = node.awaiting_position;
        node.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) {
            unsubscribe_tree_noexcept(child, scheduling_notifier);
        });
        node.awaiting_child_count = 0;
        node.awaiting_position = node.awaiting_leaf;
        if (node.awaiting_position != was_awaiting) { propagate_awaiting(node); }
    }

    void TSInputTargetLinkState::key_source_invalidated(TSInputTargetActiveNode &node) noexcept
    {
        if (owner == nullptr || !target.bound() || !producer().bound()) { return; }
        // Only a growing list can bring the dictionary back without a rebind.
        if (!path_may_await_position(target.schema(), &node)) { return; }
        // The watch is gone with its dictionary, so the root's retry is what
        // reaches these paths again.
        const auto await = [&](auto &&self, TSInputTargetActiveNode &step) noexcept -> void {
            if (step.locally_active)
            {
                set_node_awaiting_leaf(step, true);
                active_root_node->awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
            }
            step.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) { self(self, child); });
        };
        await(await, node);
    }

    TSInputTargetLinkWatch::TSInputTargetLinkWatch(TSInputTargetLinkState &state_, TSInputTargetActiveNode &node_,
                                                   TSInputTargetLinkStorage &link)
        : state(&state_), node(&node_), followed(&link)
    {
        link.structural_ops().followers_list(link).add(this);
    }

    TSInputTargetLinkWatch::~TSInputTargetLinkWatch() noexcept
    {
        if (followed != nullptr) { followed->structural_ops().followers_list(*followed).remove(this); }
    }

    void TSInputTargetLinkWatch::producer_changed(TSInputTargetLinkProducerMove &move)
    {
        state->interior_link_moved(*node, move.time);
    }

    void TSInputTargetLinkWatch::endpoint_expired() noexcept
    {
        auto *link = std::exchange(followed, nullptr);
        link->structural_ops().followers_list(*link).remove(this);
        state->interior_link_expired(*node);
    }

    void TSInputTargetLinkWatch::endpoint_relocated(const TSInputTargetLinkStorage &,
                                                    TSInputTargetLinkStorage &endpoint) noexcept
    {
        followed = &endpoint;
    }

    void TSInputTargetLinkFollower::producer_changed(TSInputTargetLinkProducerMove &move)
    {
        owner.structural_ops().adopt_producer(owner, move);
    }

    void TSInputTargetLinkFollower::endpoint_expired() noexcept
    {
        owner.unbind_noexcept();
        // Expiry drops the producer without ticking this link or its
        // parent. Discard any cached update.
        ts_data_seams::invalidate_dynamic_parent_snapshot(owner.tracking.parent);
        // Descendants still follow this endpoint, which now has no producer.
        static_cast<void>(fallback_on_exception(false, [&] {
            owner.structural_ops().producer_changed(owner, MIN_DT);
            return true;
        }));
    }

    void TSInputTargetLinkFollower::endpoint_relocated(const TSInputTargetLinkStorage &previous,
                                                       TSInputTargetLinkStorage &endpoint) noexcept
    {
        owner.follow_moved_endpoint(previous, endpoint);
    }

    void TSInputTargetKeyWatch::source_invalidated(const TSDataTracking *) noexcept
    {
        key_set.reset();
        state->key_source_invalidated(*node);
    }

    TSInputTargetKeyWatch::~TSInputTargetKeyWatch() noexcept
    {
        if (!key_set.bound()) { return; }
        static_cast<void>(fallback_on_exception(false, [&] {
            auto view = key_set.data_view();
            if (view.valid() && view.tracking().observers.contains_key(key.view(), this))
            {
                view.unsubscribe_key(key.view(), this);
            }
            return true;
        }));
    }

    void TSInputTargetKeyWatch::notify(DateTime modified_time)
    {
        state->key_modified(*node, modified_time);
    }

    TSOutputHandle TSInputTargetLinkState::tracking_source() const
    {
        const auto &source = producer();
        if (!source.bound() || !tracks_structure) { return source; }
        return TSOutputHandle{source.output(), structural_observation_for(source.data_view())};
    }

    bool TSInputTargetLinkState::may_narrow_tracking() const noexcept
    {
        const auto parent = owner != nullptr ? owner->tracking.parent : TSParentLink{};
        const auto outer = parent.parent_link();
        // A node's argument bundle is a scheduling container, not an
        // assembled time-series value. Real non-peered collection parents
        // still need every child change to maintain their aggregate delta.
        const bool node_argument = outer.has_node_endpoint_parent() &&
                                   outer.port() == TSEndpointOwnerPort::Input;
        return !parent.has_ts_data_parent() || node_argument;
    }

    void TSInputTargetLinkState::refresh_tracking_subscription()
    {
        const auto &source = producer();
        const auto *root = active_root();
        // hgraph#2061: keyed coalescing narrows the producer subscription to
        // one key bucket, so it is subject to the same parent guard as the
        // structural narrowing. Under a real non-peered parent the root's key
        // keeps a dedicated scheduling subscription instead
        // (subscribe_scheduling_notifier).
        const bool narrow = may_narrow_tracking();
        const bool keyed = narrow && source.bound() && root != nullptr && root->locally_active &&
                           root->observation_kind == TSInputObservationKind::Key;
        const bool structural = keyed || (narrow && source.bound() && (!target_is_reference || owner->tracks_keyed_producer()) &&
                                root != nullptr && root->locally_active &&
                                root->observation_kind == TSInputObservationKind::Structural);
        if (structural == tracks_structure && keyed == tracks_key) { return; }
        auto previous = tracking_source();
        const auto next = structural
                              ? TSOutputHandle{source.output(), structural_observation_for(source.data_view())}
                              : source;
        if (previous.same_as(next) && keyed == tracks_key) { tracks_structure = structural; return; }
        // Install first so a failed allocation leaves the old route intact.
        if (next.bound())
        {
            if (keyed) { next.data_view().subscribe_key(root->key.view(), this); }
            else { next.data_view().subscribe(this); }
        }
        unsubscribe_tracking();
        tracks_structure = structural;
        tracks_key = keyed;
    }

    void TSInputTargetLinkState::unsubscribe_tracking()
    {
        producer_notified = false;
        auto previous = tracking_source();
        if (!previous.bound()) { return; }
        const auto view = previous.data_view();
        if (!view.valid()) { return; }
        if (tracks_key)
        {
            if (view.tracking().observers.contains_key(active_root()->key.view(), this))
                view.unsubscribe_key(active_root()->key.view(), this);
        }
        else if (view.tracking().observers.contains(this)) { view.unsubscribe(this); }
    }

    void TSInputTargetLinkState::source_invalidated(const TSDataTracking *source) noexcept
    {
        producer_notified = false;
        if (owner != nullptr) { owner->source_invalidated(source); }
    }

    TSInputTargetActiveNode *TSInputTargetLinkState::active_root() const noexcept
    {
        return active_root_node.get();
    }

    TSInputTargetActiveNode &TSInputTargetLinkState::ensure_active_root()
    {
        if (!active_root_node) { active_root_node = std::make_unique<TSInputTargetActiveNode>(); }
        return *active_root_node;
    }

    void TSInputTargetLinkState::clear_active_observed() noexcept
    {
        observed_index.reset();
        if (active_root_node) { active_root_node->clear_observed(); }
    }

    void TSInputTargetLinkState::clear_active_observed(const TSDataTracking *source) noexcept
    {
        if (active_root_node == nullptr || source == nullptr) { return; }
        // The observer set that reported the invalidation has already dropped
        // every entry, so a matching node forgets its handles without
        // unsubscribing: nothing is left to release, and the dead handle
        // must not be dereferenced by a later teardown. If a still-active
        // path passed through a growing list whose tail was flushed in place,
        // mark it awaiting so the next producer tick reattaches it (hgraph#2118).
        const auto *root_schema = target.bound() ? target.schema() : nullptr;
        const auto clear = [&](TSInputTargetActiveNode &node) noexcept {
            if (node.resolved.tracking != source) { return; }
            node.scheduling_subscribed = false;
            node.observed.reset();
            node.resolved = {};
            if (!node.locally_active || !producer().bound()) { return; }
            if (path_may_await_position(root_schema, &node))
            {
                set_node_awaiting_leaf(node, true);
                active_root_node->awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
            }
        };
        // Erasing n observed keys reports n sources: look each one up rather
        // than walk the trie for it.
        const bool indexed = fallback_on_exception(false, [&] {
            if (observed_index == nullptr)
            {
                std::unique_ptr<TSInputTargetObservedIndex, TSInputTargetObservedIndexDelete> index{
                    new TSInputTargetObservedIndex{}};
                index->add_tree(*active_root_node);
                index->built = index->entries;
                observed_index = std::move(index);
            }
            return true;
        });
        if (!indexed)
        {
            const auto walk = [&](auto &&self, TSInputTargetActiveNode &node) noexcept -> void {
                clear(node);
                node.children.for_each([&](std::size_t, TSInputTargetActiveNode &child) { self(self, child); });
            };
            walk(walk, *active_root_node);
            return;
        }
        const auto found = observed_index->nodes.find(source);
        if (found == observed_index->nodes.end()) { return; }
        const auto matched = std::move(found->second);
        observed_index->nodes.erase(found);
        observed_index->entries -= matched.size();
        for (auto *node : matched) { clear(*node); }
    }

    void TSInputTargetLinkState::unsubscribe_active_tree() noexcept
    {
        observed_index.reset();
        if (active_root_node) { unsubscribe_tree(*active_root_node, scheduling_notifier); }
    }

    const TSOutputHandle &TSInputTargetLinkState::producer() const noexcept
    {
        return owner->producer_output();
    }

    TSInputTargetLinkStorage::TSInputTargetLinkStorage() noexcept
        : TSInputTargetLinkStorage(target_link_no_structural_ops())
    {
    }

    TSInputTargetLinkStorage::TSInputTargetLinkStorage(
        const TSInputTargetLinkStructuralOps &structural_ops) noexcept
        : state_(*this),
          structural_ops_(&structural_ops)
    {
    }

    TSInputTargetLinkStorage::TSInputTargetLinkStorage(const TSInputTargetLinkStorage &other)
        : TSInputTargetLinkStorage(other, target_link_no_structural_ops())
    {
    }

    TSInputTargetLinkStorage::TSInputTargetLinkStorage(
        const TSInputTargetLinkStorage &other,
        const TSInputTargetLinkStructuralOps &structural_ops)
        : tracking(other.tracking),
          state_(*this),
          structural_ops_(&structural_ops)
    {
    }

    TSInputTargetLinkStorage &TSInputTargetLinkStorage::operator=(const TSInputTargetLinkStorage &other)
    {
        if (this != &other)
        {
            unbind_noexcept();
            state_.active_root_node.reset();
            state_.scheduling_notifier.set_target(nullptr);
            tracking = other.tracking;
            clear_declared_source_view();
        }
        return *this;
    }

    TSInputTargetLinkStorage::TSInputTargetLinkStorage(TSInputTargetLinkStorage &&other) noexcept
        : TSInputTargetLinkStorage(std::move(other), target_link_no_structural_ops())
    {
    }

    TSInputTargetLinkStorage::TSInputTargetLinkStorage(
        TSInputTargetLinkStorage &&other,
        const TSInputTargetLinkStructuralOps &structural_ops) noexcept
        : tracking(std::move(other.tracking)),
          last_sample_time(std::exchange(other.last_sample_time, MIN_DT)),
          state_(*this),
          structural_ops_(&structural_ops)
    {
        other.clear_declared_source_view();
        state_.move_from(other.state_);
    }

    TSInputTargetLinkStorage &TSInputTargetLinkStorage::operator=(TSInputTargetLinkStorage &&other) noexcept
    {
        if (this != &other)
        {
            unbind_noexcept();
            state_.active_root_node.reset();
            state_.scheduling_notifier.set_target(nullptr);
            // Published target links are stable and are not move-assigned.
            // Preserve any observers of this destination identity; observers
            // of the moved-from identity see that source disappear.
            other.structural_ops_->before_move_assignment_source(other);
            tracking = std::move(other.tracking);
            clear_declared_source_view();
            other.clear_declared_source_view();
            last_sample_time = std::exchange(other.last_sample_time, MIN_DT);
            state_.move_from(other.state_);
            structural_ops_->resubscribe_after_move_assignment(*this);
        }
        return *this;
    }

    TSInputTargetLinkStorage::~TSInputTargetLinkStorage() noexcept
    {
        unbind_noexcept();
    }

    void TSInputTargetLinkStorage::set_structural_ops(
        const TSInputTargetLinkStructuralOps &structural_ops) noexcept
    {
        structural_ops_ = &structural_ops;
    }

    TSInputTargetLinkStructuralStorage::TSInputTargetLinkStructuralStorage() noexcept
        : TSInputTargetLinkStorage(target_link_structural_ops())
    {
    }

    TSInputTargetLinkStructuralStorage::TSInputTargetLinkStructuralStorage(
        const TSInputTargetLinkStructuralStorage &other)
        : TSInputTargetLinkStorage(other, target_link_structural_ops())
    {
    }

    TSInputTargetLinkStructuralStorage &TSInputTargetLinkStructuralStorage::operator=(
        const TSInputTargetLinkStructuralStorage &other)
    {
        // A copy carries no followers, and the links following THIS storage
        // followed the content the copy replaces: they are dropped, exactly
        // as move assignment drops them (hgraph#2060).
        if (this != &other) { expire_followers(); }
        TSInputTargetLinkStorage::operator=(other);
        return *this;
    }

    TSInputTargetLinkStructuralStorage::TSInputTargetLinkStructuralStorage(
        TSInputTargetLinkStructuralStorage &&other) noexcept
        : TSInputTargetLinkStorage(target_link_structural_ops()),
          producer(std::exchange(other.producer, {})),
          followed(std::exchange(other.followed, nullptr)),
          followers(std::move(other.followers)),
          follower(*this),
          slot_observers(std::move(other.slot_observers)),
          slot_observers_subscribed(std::exchange(other.slot_observers_subscribed, false)),
          structural_transition(std::move(other.structural_transition))
    {
        tracking = std::move(other.tracking);
        last_sample_time = std::exchange(other.last_sample_time, MIN_DT);
        other.clear_declared_source_view();
        state_.move_from(other.state_);
        if (followed != nullptr)
        {
            followed->structural_ops().followers_list(*followed).replace(&other.follower, &follower);
        }
        // hgraph#2060: a slot-store relocation keeps the links that follow
        // this endpoint, as the non-keyed move does. Their registrations
        // moved with the list; re-point each owner's back-pointer here.
        repoint_followers(other, *this);
        other.followers.clear();
        other.slot_observers.clear();
        if (structural_transition) { structural_transition->rebind_owner(*this); }
    }

    TSInputTargetLinkStructuralStorage &TSInputTargetLinkStructuralStorage::operator=(
        TSInputTargetLinkStructuralStorage &&other) noexcept
    {
        if (this != &other)
        {
            // The links following THIS storage followed its old content;
            // that content is replaced, so they are dropped. The links
            // following OTHER transfer their registrations, exactly as the
            // move constructor does (hgraph#2060).
            expire_followers();
            unbind_noexcept();
            structural_before_move_assignment_source(other);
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
                followed->structural_ops().followers_list(*followed).replace(&other.follower, &follower);
            }
            repoint_followers(other, *this);
            other.followers.clear();
            structural_transition = std::move(other.structural_transition);
            if (structural_transition) { structural_transition->rebind_owner(*this); }
            structural_resubscribe_after_move_assignment(*this);
        }
        return *this;
    }

    TSInputTargetLinkStructuralStorage::~TSInputTargetLinkStructuralStorage() noexcept
    {
        expire_followers();
        unbind_noexcept();
        set_structural_ops(target_link_no_structural_ops());
    }

    void TSInputTargetLinkStructuralStorage::follow_endpoint()
    {
        const auto &endpoint = target_output();
        const auto data = endpoint.data_view();
        auto *link = mutable_target_link_storage(data);
        // hgraph#1936: a keyed link follows its endpoint whatever kind it is:
        // a non-keyed forwarding endpoint (a from-REF output, a switch hop)
        // re-points its followers when its producer changes (P3), and the
        // keyed observation re-resolves its key set then.
        if (link != nullptr && link->tracks_producer())
        {
            link->structural_ops_->followers_list(*link).add(&follower);
            followed = link;
            producer = keyed_link_producer(data);
        }
        else
        {
            producer = endpoint;
        }
    }

    void TSInputTargetLinkStructuralStorage::unfollow_endpoint() noexcept
    {
        if (auto *source = std::exchange(followed, nullptr); source != nullptr)
        {
            source->structural_ops().followers_list(*source).remove(&follower);
        }
        producer.reset();
    }

    void TSInputTargetLinkStructuralStorage::producer_changed(DateTime time)
    {
        ProducerMove move{time};
        producer_changed(move);
    }

    void TSInputTargetLinkStructuralStorage::producer_changed(ProducerMove &move)
    {
        tell_followers(followers, move);
    }

    void TSInputTargetLinkStructuralStorage::adopt_producer(ProducerMove &move)
    {
        invalidate_sampled_delta();
        const auto time = move.time;
        const auto next = keyed_link_producer(target_view());
        if (next.same_as(producer)) { return; }

        const bool running = time != MIN_DT;
        auto rollback = make_scope_exit<true>([this] { unbind_noexcept(); expire_followers(); });
        structural_detach_target(*this, running, time);
        unsubscribe_active_target();
        state_.unsubscribe_tracking();
        state_.tracks_structure = false;
        state_.tracks_key = false;
        producer = next;
        last_sample_time = MIN_DT;
        // A relay can lose and regain its producer without ticking this link
        // or its parent. Both changes invalidate the cached positions.
        if (!running) { ts_data_seams::invalidate_dynamic_parent_snapshot(tracking.parent); }
        if (next.bound()) { next.data_view().subscribe(&state_); }
        structural_subscribe_key_set_tracking(*this);
        structural_subscribe_slot_observers(*this);
        resubscribe_active_target(*target_output().schema());

        const bool cancelled = running && structural_cancel_transition(*this, time);
        producer_changed(move);
        rollback.release();
        if (!running || cancelled || !producer.same_as(next)) { return; }
        const bool sampled = producer.view(time).valid();
        if (sampled || structural_prior_was_published(*this, time, &move))
        {
            if (sampled) { last_sample_time = time; }
            structural_publish_sampled_transition(*this, time, sampled);
            if (sampled) { record_target_modified(time); }
            else { record_target_withdrawal(time); }
            if (target_link_has_active_path(this)) { state_.scheduling_notifier.notify(time); }
        }
        else { structural_suppress_unpublished_withdrawal(*this, time); }
    }

    void TSInputTargetLinkStructuralStorage::expire_followers() noexcept
    {
        retire_followers(followers);
        if (structural_transition)
        {
            auto &keys = structural_transition->key_set_tracking;
            keys.observers.invalidate(&keys);
        }
    }

    TSOutputView TSInputTargetLinkStorage::declared_source_view(
        const TSOutputView &source, const TSValueTypeMetaData &declared_schema,
        const TSValueTypeMetaData &consumer_schema) const
    {
        if (!source.bound())
        {
            clear_declared_source_view();
            return {};
        }
        // The schema is an immutable binding-plan key, not a payload type
        // probe. A pending offer has no lifetime protection until bound.
        if (declared_view_bound_ && state_.target.bound() && declared_schema_ == &declared_schema &&
            source.handle().same_as(declared_source_))
        {
            return declared_view_.view(source.evaluation_time());
        }
        // Metadata consumers observe the declared port view. Ordinary and
        // REF consumers keep their existing consumer-schema normalization,
        // including collapse of already-REF producers. This policy is selected
        // only when binding a new route, not while reading a value.
        auto view = consumer_schema.kind == TSTypeKind::SIGNAL
                        ? source.binding_for(declared_schema) : source.handle();
        declared_schema_ = &declared_schema;
        declared_source_ = source.handle();
        declared_view_ = view;
        // A new offer has no lifetime protection until a bind adopts it.
        declared_view_bound_ = false;
        return view.view(source.evaluation_time());
    }

    void TSInputTargetLinkStorage::follow_moved_endpoint(const TSInputTargetLinkStorage &from,
                                                         TSInputTargetLinkStorage &to) noexcept
    {
        // The route names the endpoint's TSData. The storage contract places
        // the link at its context's ``storage_offset`` inside that TSData, so
        // the destination TSData starts that far before the destination link.
        // Only addresses inside the destination allocation are formed.
        structural_ops_->repoint_followed(*this, &to);
        auto &route = state_.target;
        const auto *context = route.bound() ? target_link_context_for_ops(route.storage_type().ops()) : nullptr;
        if (context == nullptr || target_link_storage(route.data_view()) != &from) { return; }
        clear_declared_source_view();
        auto *destination = reinterpret_cast<std::byte *>(&to) - context->storage_offset;
        if (target_link_storage_at(*context, static_cast<void *>(destination)) == &to)
        {
            route = TSOutputHandle{route.output(),
                                   TSDataView{TSDataStorageRef<>{route.storage_type(), destination}}};
            return;
        }
        // A destination that does not keep the storage contract cannot carry
        // the route: retire this follower as the endpoint's destruction would.
        unbind_noexcept();
    }

    bool TSInputTargetLinkStorage::declared_source_view_adopted() const noexcept
    {
        return declared_view_bound_;
    }

    void TSInputTargetLinkStorage::clear_declared_source_view() const noexcept
    {
        declared_schema_ = nullptr;
        declared_source_.reset();
        declared_view_.reset();
        declared_view_bound_ = false;
    }

    bool TSInputTargetLinkStorage::bound() const noexcept
    {
        return target_output().bound();
    }

    void TSInputTargetLinkStorage::bind(const TSValueTypeMetaData &schema, const TSOutputView &output,
                                        bool quiet_replay)
    {
        bind_impl(schema, output, MIN_DT, quiet_replay ? BindMode::QuietReplay : BindMode::Replay);
    }

    void TSInputTargetLinkStorage::bind_current_value(const TSValueTypeMetaData &schema,
                                                      const TSOutputView &output,
                                                      DateTime modified_time)
    {
        if (modified_time == MIN_DT)
        {
            throw std::invalid_argument("Current-value TSInput target binding requires an evaluation time");
        }
        if (!tracks_producer())
        {
            const bool had_value = bound() && target_view().has_current_value();
            bind_impl(schema, output, MIN_DT, BindMode::Current);
            if (output.data_view().has_current_value())
            {
                // The retarget samples a live source: record it as a sampled rebind
                // (distinct from the source's own modification) so a consumer of a
                // collection can tell it from a tick in the new target (#1947).
                last_sample_time = modified_time;
                record_target_modified(modified_time);
            }
            else if (had_value) { tracking.observers.notify(modified_time); }
            return;
        }
        // A running-graph rebind is a move (P3, P4): it records the prior
        // producer, re-points the followers and publishes per kind — a live
        // source samples, a withdrawal wakes once (hgraph#1934, TS-17).
        bind_impl(schema, output, modified_time, BindMode::Sample);
    }

    bool TSInputTargetLinkStorage::bind_sampled(const TSValueTypeMetaData &schema,
                                               const TSOutputView &output,
                                               DateTime modified_time)
    {
        if (modified_time == MIN_DT)
        {
            throw std::invalid_argument("Sampled TSInput target binding requires an evaluation time");
        }
        return bind_impl(schema, output, modified_time, BindMode::Sample);
    }

    bool TSInputTargetLinkStorage::sample_producer(DateTime modified_time)
    {
        if (modified_time == MIN_DT)
        {
            throw std::invalid_argument("Resampling a TSInput target requires an evaluation time");
        }
        if (!tracks_producer() || !producer_output().bound()) { return false; }
        const auto source = producer_view();
        if (!source.valid()) { return false; }
        invalidate_sampled_delta();
        state_.sampled_binding = true;
        // As on a sampled bind, only a live list establishes that a later
        // vacancy happened on this route. Keep any earlier live sample.
        if (!source.schema()->is_unbounded_tsl() || source.has_current_value()) { last_sample_time = modified_time; }
        structural_ops_->publish_sampled_transition(*this, modified_time, true);
        record_target_modified(modified_time);
        if (target_link_has_active_path(this)) { state_.scheduling_notifier.notify(modified_time); }
        return true;
    }

    bool TSInputTargetLinkStorage::resample_current(DateTime modified_time)
    {
        if (!sample_producer(modified_time)) { return false; }
        // A link showing this one shows the same producer, so it reads the
        // same sample.
        structural_ops().followers_list(*this).for_each([&](SlotObserver *observer) {
            if (auto *link = follower_link(observer)) { link->resample_current(modified_time); }
        });
        return true;
    }

    bool TSInputTargetLinkStorage::resample_followers(DateTime when, bool (*selected)(const NodeView &, DateTime),
                                                      DateTime now)
    {
        bool refused = false;
        structural_ops().followers_list(*this).for_each([&](SlotObserver *observer) {
            auto *follower = follower_link(observer);
            if (follower == nullptr) { return; }
            auto &link = *follower;
            if (link.last_sample_time != when && target_link_has_active_path(&link))
            {
                const auto &parent = link.tracking.parent;
                const auto owner = parent.has_ts_data_parent()
                                       ? TSDataView{parent.parent_storage_type(), parent.parent_data()}.owner_node()
                                       : parent.parent_node();
                if (owner.valid() && selected(owner, now)) { link.sample_producer(when); }
                else { refused = true; }
            }
            refused = link.resample_followers(when, selected, now) || refused;
        });
        return refused;
    }

    DateTime TSInputTargetLinkStorage::checkpoint_key_set_time() const
    {
        return structural_ops_->checkpoint_key_set_time(*this);
    }

    void TSInputTargetLinkStorage::restore_binding(const TSValueTypeMetaData &schema,
                                                   const TSOutputView &output,
                                                   DateTime modified_time, DateTime key_set_time,
                                                   bool sampled_binding)
    {
        if (bound() || tracking.last_modified_time != MIN_DT)
        {
            throw std::invalid_argument("checkpoint alias restore requires a fresh unbound link");
        }
        if (key_set_time > modified_time ||
            (!structural_ops_->supports_structural && key_set_time != MIN_DT) ||
            (sampled_binding && !output.bound()))
        {
            throw std::invalid_argument("checkpoint alias clocks are inconsistent");
        }
        TSOutputHandle target{};
        // The declared-source cache is backed by the binding it prepared; it
        // is adopted only once that binding exists.
        const bool adopts_declared_view = declared_view_.bound() && output.handle().same_as(declared_view_);
        if (!adopts_declared_view) { clear_declared_source_view(); }
        if (output.bound())
        {
            target = checked_target_handle(*this, schema, output);
            if (schema.kind != TSTypeKind::SIGNAL &&
                !time_series_schema_equivalent(target.schema(), &schema))
            {
                throw std::invalid_argument("checkpoint alias source schema mismatch");
            }
        }
        auto rollback = make_scope_exit<true>([this] { unbind(); tracking.last_modified_time = MIN_DT; });
        state_.target = target;
        state_.sampled_binding = target.bound() && sampled_binding;
        if (target.bound()) { structural_ops_->attach_endpoint(*this); }
        state_.target_is_reference = target.bound() && target_can_move(target);
        if (producer_output().bound()) { producer_view().subscribe(&state_); }
        structural_ops_->restore_key_set_time(*this, key_set_time);
        structural_ops_->subscribe_slot_observers(*this);
        resubscribe_active_target(schema);
        tracking.last_modified_time = modified_time;
        if (producer_output().bound()) { structural_ops_->producer_changed(*this, MIN_DT); }
        rollback.release();
        if (adopts_declared_view) { declared_view_bound_ = true; }
    }

    bool TSInputTargetLinkStorage::stopped_route() const noexcept
    {
        return state_.retained_route != nullptr && !bound();
    }

    void TSInputTargetLinkStorage::tell_producer_left(bool withdrawn)
    {
        structural_ops_->followers_list(*this).for_each([&](SlotObserver *observer) {
            static_cast<TSInputTargetEndpointFollower *>(observer)->producer_left(withdrawn);
        });
    }

    void TSInputTargetLinkStorage::tell_detached(bool followed)
    {
        tell_producer_left(false);
        // The end of an endpoint is quiet for the links behind it.
        if (followed) { structural_ops_->producer_changed(*this, MIN_DT); }
    }

    void TSInputTargetLinkStorage::tell_withdrawal(DateTime time)
    {
        // Followers of a vacant producer heard nothing of the change. If it
        // was cleared in this cycle, they heard of that.
        const auto producer = producer_view();
        if (producer.valid() && (producer.has_current_value() || producer.tracking().cleared_at(time)))
        {
            tell_producer_left(true);
        }
    }

    namespace
    {
        /** Whether dropping ``route`` at ``now`` withdraws the value it showed.
            An old producer that has already ended, or that the route no longer
            reached, withdraws nothing here, unless its value was withdrawn
            before that. */
        [[nodiscard]] bool route_withdraws(const TSInputTargetRetainedRoute &route, bool leaves_producer)
        {
            return route.had_value && ((leaves_producer && route.producer.has_output() &&
                                        !route.witness.detached_since_cut()) ||
                                       route.witness.withdrawn_since_cut());
        }
    }  // namespace

    bool TSInputTargetLinkStorage::discard_retained_route(DateTime now, bool source_ended)
    {
        if (!state_.retained_route) { return false; }
        const auto &route = *state_.retained_route;
        const bool followed = route.followed && now != MIN_DT && !bound();
        const bool current = now != MIN_DT && route.time == now;
        const bool withdrawn = current && route_withdraws(route, !source_ended);
        const bool quiet = current && !withdrawn && (source_ended || route.witness.detached_since_cut());
        if (current && route.had_value) { tell_producer_left(withdrawn); }
        structural_ops_->clear_transition(*this);
        state_.retained_route.reset();
        // The end of an endpoint is quiet for the links behind it.
        if (followed) { structural_ops_->producer_changed(*this, quiet ? MIN_DT : now); }
        return withdrawn;
    }

    void TSInputTargetLinkStorage::record_lost_value(DateTime now)
    {
        record_target_modified(now);
        if (!tracks_keyed_producer()) { return; }
        // The key set has a clock and observers of its own.
        const auto &transition = structural_storage(*this).structural_transition;
        if (!transition || !transition->key_set_requested) { return; }
        structural_record_key_set_modified(*this, now);
        transition->key_set_tracking.observers.notify_keys(now);
    }

    namespace
    {
        /** Whether an open evaluation has still to publish key-set edits of
            ``source``, or of the dictionary that a proxy projects. */
        [[nodiscard]] bool key_set_flush_pending(TSDataView source, DateTime now)
        {
            while (source.valid())
            {
                if (const auto *link = target_link_storage(source)) { source = link->producer_view(); }
                else if (source.storage_type().plan() == &MemoryUtils::plan_for<TSDProxy>())
                {
                    source = static_cast<const TSDProxy *>(source.data())->source_view();
                }
                else { return DeferredTSDNotificationScope::will_flush_key_set(source.data(), now); }
            }
            return false;
        }
    }  // namespace

    void TSInputTargetLinkStorage::retain_seen_keys(TSInputTargetRetainedRoute &route, DateTime now) const
    {
        if (!tracks_keyed_producer() || !producer_output().bound() ||
            producer_view().schema()->kind != TSTypeKind::TSD) { return; }
        // The watchers have not seen edits that an open evaluation still holds back.
        if (key_set_flush_pending(producer_view(), now)) { return; }
        // A watcher can still join before growth, so the key set need not be in use yet.
        const auto keys = target_slot_set(*this);
        route.seen_keys_clear = keys.base().tracking().cleared_at(now);
        // A clear resets the clock but leaves the keys that it removed in the delta.
        if (!route.seen_keys_clear && !keys.modified(now)) { return; }
        for (const auto &key : keys.added()) { route.seen_keys.emplace(key); }
        for (const auto &key : keys.removed()) { route.seen_keys.emplace(key); }
    }

    void TSInputTargetLinkStorage::replay_key_set_edit(TSInputTargetRetainedRoute &route, DateTime now)
    {
        if (!tracks_keyed_producer() || !producer_output().bound()) { return; }
        auto &transition = structural_storage(*this).structural_transition;
        if (!transition || !transition->key_set_requested) { return; }
        // The link is subscribed again and hears the net edits at the flush.
        if (key_set_flush_pending(producer_view(), now)) { return; }
        const auto keys = target_slot_set(*this);
        const auto &observers = transition->key_set_tracking.observers;
        const bool cleared = keys.base().tracking().cleared_at(now);
        if (cleared)
        {
            if (!route.seen_keys_clear) { observers.notify_keys(now); }
        }
        else
        {
            // A key changed during the cut when it is in one of the two net
            // edits only: the one at the cut, or the one now.
            const auto replay = [&](const ValueView &key) {
                const auto seen = route.seen_keys.find(key);
                if (seen == route.seen_keys.end()) { observers.notify_key(key, now); }
                else { route.seen_keys.erase(seen); }
            };
            if (keys.modified(now))
            {
                for (const auto &key : keys.added()) { replay(key); }
                for (const auto &key : keys.removed()) { replay(key); }
            }
            for (const auto &key : route.seen_keys) { observers.notify_key(key.view(), now); }
        }
        // Relayed already when the first edit of the cycle came before the cut.
        if (cleared || keys.modified(now)) { structural_record_key_set_modified(*this, now); }
    }

    void TSInputTargetLinkStorage::resume_retained_route(const TSValueTypeMetaData &schema,
                                                        const TSOutputView &output,
                                                        const TSOutputHandle *shown)
    {
        // Reattach without replaying history or replacing the original
        // producer against which a sampled move is still being measured.
        bind_impl(schema, output, MIN_DT, BindMode::Resume, shown);
    }

    void TSInputTargetLinkStorage::resume_moved_route(const TSValueTypeMetaData &schema,
                                                     const TSOutputView &relay, DateTime now,
                                                     const TSOutputHandle *shown, bool lost_value)
    {
        bind_impl(schema, relay, now, BindMode::ResumeSample, shown, lost_value);
    }

    bool TSInputTargetLinkStorage::bind_impl(const TSValueTypeMetaData &schema,
                                            const TSOutputView &output,
                                            DateTime modified_time,
                                            BindMode mode, const TSOutputHandle *shown,
                                            bool lost_value)
    {
        const bool sampled = mode == BindMode::Sample || mode == BindMode::ResumeSample;
        const bool replay_source_time = mode == BindMode::Replay || mode == BindMode::QuietReplay;
        if (!output_view_bound(output))
        {
            throw std::invalid_argument("TSInput target binding requires a bound output view");
        }

        const bool closed_union_narrowing = is_closed_union_narrowing(schema, output.schema());
        auto       target                 = checked_target_handle(*this, schema, output);
        if (schema.kind != TSTypeKind::SIGNAL && !closed_union_narrowing &&
            !time_series_schema_equivalent(target.schema(), &schema))
        {
            throw std::invalid_argument("TSInput target binding schema does not match the input slot schema");
        }

        const bool tracked = tracks_producer();
        // A sampled bind can select an unpublished producer. Its first
        // ordinary tick need not have set last_sample_time (TS-14, TS-17).
        if (sampled && (tracks_keyed_producer() || state_.sampled_binding) &&
            state_.target.same_as(target)) { return false; }
        // hgraph#2061: the declared-source cache is backed by the binding it
        // prepared. It answers only while that binding holds the source's
        // lifetime: a bind to any other route drops it, and binding the
        // prepared view adopts it once the bind has succeeded (a rejected
        // bind leaves the old route bound and the offer unadopted).
        // Otherwise the source can be destroyed unobserved and a later
        // source at the same address would read the dead route.
        const bool adopts_declared_view = declared_view_.bound() && output.handle().same_as(declared_view_);
        if (!adopts_declared_view && !state_.target.same_as(target)) { clear_declared_source_view(); }
        invalidate_sampled_delta();
        const auto previous_producer = producer_output();
        // Detaching reports nothing without a producer, but a follower may
        // still be cut and must learn of the withdrawal.
        if (lost_value) { tell_producer_left(true); }
        // A saved view can rebind a stopped link, which has no producer either.
        if (const auto *route = state_.retained_route.get();
            route != nullptr && sampled && route->time == modified_time)
        {
            const bool leaves = route->producer.has_output() &&
                                !route->producer.target_output().same_as(forwarding_producer_for(target));
            if (route_withdraws(*route, leaves)) { tell_producer_left(true); }
            else if (route->witness.detached_since_cut()) { tell_detached(route->followed); }
        }
        // A route change can happen inside the producer's own dispatch.
        // Re-registering its observers would lose the pending tick. Only
        // move the follower registration, leaving the active paths intact.
        // A timeless re-offer of a forwarding output also keeps the live
        // subscription. Replaying a vacant producer's clock cannot recover
        // a clear already observed on this route.
        const bool plain_reoffer = mode == BindMode::Replay && previous_producer.bound();
        const bool same_producer = tracked && !tracks_keyed_producer() &&
                                   (plain_reoffer || (sampled && state_.sampled_binding)) &&
                                   previous_producer.same_as(forwarding_producer_for(target));
        const bool previous_was_valid = !tracked && sampled && state_.target.view(modified_time).valid();
        // P6: the cycle record must pre-date this bind for the round trip to
        // cancel. A record created by this bind's own detach (the producer
        // was already what the bind re-offers) is not a move back: the link
        // never sampled it, so the re-offer samples (TS-14, TS-17).
        const bool prior_cycle_record =
            sampled && structural_ops_->transition_active(*this) &&
            structural_ops_->transition_time(*this) == modified_time;
        if (!same_producer)
        {
            if (state_.target.bound() || (sampled && tracked)) { detach_target(sampled && tracked, modified_time); }
            else if (mode != BindMode::Resume) { structural_ops_->clear_transition(*this); }
        }

        auto &state = state_;
        // Followers kept on the stopped route show its producer, not the
        // empty one recorded here, so an empty new producer still moves them.
        const bool followed_while_stopped = state.retained_route && state.retained_route->followed;
        state.retained_route.reset();
        state.target = target;
        state.sampled_binding = sampled || (same_producer && state.sampled_binding);
        auto rollback = make_scope_exit<true>([this] { unbind_noexcept(); expire_followers(); });
        structural_ops_->attach_endpoint(*this);
        if (shown != nullptr && tracked)
        {
            // The followed relay is stopped and records no producer itself.
            if (tracks_keyed_producer()) { structural_storage(*this).producer = *shown; }
            else { static_cast<TSInputTargetLinkForwardingStorage &>(*this).producer = *shown; }
        }
        // RFC 0036: whether the bound endpoint can move is a property of the
        // handle chosen here, so it is recorded once per bind / rebind and
        // never probed on the tick path. A REF output retargets as its
        // reference ticks; an output itself reached through a target link (a
        // from-REF alternative, a chained adaptor's relay) retargets with it.
        state.target_is_reference = target_can_move(target);
        if (same_producer)
        {
            state.writes_parent_output = false;
            state.refresh_tracking_subscription();
            rollback.release();
            if (adopts_declared_view) { declared_view_bound_ = true; }
            return false;
        }
        const auto &producer = producer_output();
        if (producer.bound()) { producer.data_view().subscribe(&state); }
        // A sampled rebind represents the source's current value at
        // modified_time. Replaying the source's historical timestamp first
        // can move a parent's delta clock backwards and erase sibling changes
        // already recorded for this cycle. A plain input bind replays the
        // source's clock quietly so assembled parents reflect its state
        // without waking observers (TS-14, hgraph#2116); a forwarding output
        // keeps notifying its own observers (for example from-REF adapters
        // watching an initial REF pass-through binding).
        if (replay_source_time && producer.data_view().last_modified_time() != MIN_DT)
        {
            if (mode == BindMode::QuietReplay) { sync_target_modified_quiet(producer.data_view().last_modified_time()); }
            else { record_target_modified(producer.data_view().last_modified_time()); }
        }
        structural_ops_->subscribe_key_set_tracking(*this);
        structural_ops_->subscribe_slot_observers(*this);
        resubscribe_active_target(schema);
        // Keyed links cancel unconditionally (their transition's previous
        // producer is the cycle anchor); a non-keyed link cancels only when
        // the cycle record pre-dated this bind, so a wiring-time bind that
        // never sampled still samples on its first running re-offer (TS-14).
        // A lost value is no round trip from an empty producer to an empty one.
        const bool cancelled =
            sampled && !(lost_value && !producer.bound()) && (tracks_keyed_producer() || prior_cycle_record) &&
            structural_ops_->cancel_transition(*this, modified_time);
        bool witnessed_withdrawal = false;
        if (mode == BindMode::ResumeSample && !cancelled)
        {
            // Detaching the old producer cleared its notification history.
            // Import only evidence witnessed on the relay's new route, before
            // followers or synchronous readers can inspect the withdrawal.
            const auto endpoint = target.data_view();
            const auto *relay = target_link_storage(endpoint);
            if (relay && relay->tracking.last_modified_time == modified_time)
            {
                // A stopped relay keeps its evidence with its route.
                const auto *route = relay->stopped_route() ? relay->state_.retained_route.get() : nullptr;
                state.producer_notified = route ? route->producer_notified : relay->state_.producer_notified;
                const auto sample_time = route ? route->sample_time : relay->last_sample_time;
                if (sample_time == modified_time) { last_sample_time = modified_time; }
                // The old producer may have cleared since the move. The
                // relay's witnessed edit still belongs in the parent delta.
                witnessed_withdrawal = ts_input_seams::target_link_vacant_edit(
                    endpoint.ops().context, endpoint.data(), producer.data_view(), modified_time) !=
                    ts_input_seams::VacantEdit::None;
            }
        }
        if (followed_while_stopped || !previous_producer.same_as(producer))
        {
            structural_ops_->producer_changed(*this, modified_time);
        }
        const bool current_valid = sampled && (tracked ? producer.view(modified_time).valid() : output.valid());
        const bool publish = sampled && !cancelled &&
                             (current_valid || previous_was_valid || witnessed_withdrawal || lost_value ||
                              (tracked && prior_was_published(*this, modified_time)));
        if (publish)
        {
            if (current_valid) { last_sample_time = modified_time; }
            structural_ops_->publish_sampled_transition(*this, modified_time, current_valid);
            if (current_valid) { record_target_modified(modified_time); }
            else { record_target_withdrawal(modified_time); }
        }
        else if (tracked && sampled && !cancelled) { suppress_unpublished_withdrawal(*this, modified_time); }
        rollback.release();
        if (adopts_declared_view) { declared_view_bound_ = true; }
        // The view only schedules a sampled bind that published a transition.
        // A move between two unpublished producers just updates the route.
        return publish;
    }

    void TSInputTargetLinkStorage::unbind(DateTime evaluation_time)
    {
        discard_retained_route(evaluation_time);
        clear_declared_source_view();
        if (tracks_producer() && evaluation_time != MIN_DT)
        {
            unbind_structural(evaluation_time);
        }
        else { detach_target(false, MIN_DT); }
    }

    void TSInputTargetLinkStorage::unbind_structural(DateTime modified_time, bool sampled_input)
    {
        discard_retained_route(modified_time);
        clear_declared_source_view();
        if (modified_time == MIN_DT)
        {
            throw std::invalid_argument("Structural TSInput target unbinding requires an evaluation time");
        }
        if (!state_.target.bound()) { return; }
        const bool producer_changed = producer_output().bound();
        detach_target(true, modified_time);
        const bool cancelled = structural_ops_->cancel_transition(*this, modified_time);
        if (producer_changed) { structural_ops_->producer_changed(*this, modified_time); }
        if (!cancelled && prior_was_published(*this, modified_time))
        {
            structural_ops_->publish_sampled_transition(*this, modified_time, false);
            if (sampled_input || tracks_keyed_producer()) { record_target_withdrawal(modified_time); }
            else { tracking.observers.notify(modified_time); }
            if (target_link_has_active_path(this)) { state_.scheduling_notifier.notify(modified_time); }
        }
        else if (!cancelled) { suppress_unpublished_withdrawal(*this, modified_time); }
        // A sampled input may return to the original producer this cycle.
        // Keep its anchor just as for a move through a forwarding endpoint.
        if (!sampled_input && !tracks_keyed_producer()) { structural_ops_->clear_transition(*this); }
    }

    void TSInputTargetLinkStorage::detach_target(bool retain_structural_target, DateTime modified_time)
    {
        invalidate_sampled_delta();
        structural_ops_->detach_target(*this, retain_structural_target, modified_time);
        last_sample_time = MIN_DT;
        unsubscribe_active_target();
        state_.unsubscribe_tracking();
        structural_ops_->detach_endpoint(*this);
        state_.target.reset();
        state_.sampled_binding = false;
        state_.writes_parent_output = false;
        state_.tracks_structure = false;
        state_.tracks_key = false;
        state_.target_is_reference = false;
    }

    void TSInputTargetLinkStorage::unbind_noexcept() noexcept
    {
        invalidate_sampled_delta();
        clear_declared_source_view();
        last_sample_time = MIN_DT;
        structural_ops_->unbind_noexcept(*this);
        state_.observed_index.reset();  // it points into the trie
        if (state_.active_root_node) { unsubscribe_tree_noexcept(*state_.active_root_node, state_.scheduling_notifier); }
        if (state_.tracks_key)
        {
            static_cast<void>(fallback_on_exception(false, [&] { state_.unsubscribe_tracking(); return true; }));
        }
        else
        {
            // Relay expiry detaches without going through unsubscribe_tracking.
            // Its notification cannot witness a clear on the next route.
            state_.producer_notified = false;
            auto observed = state_.tracking_source();
            unsubscribe_handle_noexcept(observed, &state_);
        }
        structural_ops_->detach_endpoint(*this);
        state_.target.reset();
        state_.sampled_binding = false;
        state_.writes_parent_output = false;
        state_.tracks_structure = false;
        state_.tracks_key = false;
        state_.target_is_reference = false;
    }

    void TSInputTargetLinkStorage::retire(DateTime time) noexcept
    {
        const bool recorded = time != MIN_DT && tracks_producer() && producer_output().bound() &&
                              fallback_on_exception(false, [&] {
                                  detach_target(true, time);
                                  return true;
                              });
        if (recorded) { clear_declared_source_view(); }
        else { unbind_noexcept(); }
    }

    void TSInputTargetLinkStorage::expire_followers() noexcept
    {
        structural_ops_->expire_followers(*this);
    }

    void TSInputTargetLinkStorage::source_invalidated(const TSDataTracking *source) noexcept
    {
        invalidate_sampled_delta();
        // A producer destroyed with this link still bound drops the position
        // without ticking the link or its parent: discard the parent's cached
        // modified positions, as relay expiry does.
        ts_data_seams::invalidate_dynamic_parent_snapshot(tracking.parent);
        const bool tracked = tracks_producer();
        last_sample_time = MIN_DT;
        if (tracked) { unsubscribe_active_target(); }
        else { state_.clear_active_observed(); }
        state_.tracks_structure = false;
        state_.tracks_key = false;
        // Only endpoint retirement ends a follower's binding. A live endpoint
        // can supply another producer after the current producer expires (P7).
        if (!tracked || structural_ops().followed_endpoint(*this) == nullptr)
        {
            clear_declared_source_view();
            state_.target.reset();
            state_.sampled_binding = false;
            state_.writes_parent_output = false;
            state_.target_is_reference = false;
        }
        structural_ops_->source_invalidated(*this, source);
    }

    void TSInputTargetLinkStorage::add_slot_observer(SlotObserver *observer)
    {
        structural_ops_->add_slot_observer(*this, observer);
    }

    void TSInputTargetLinkStorage::remove_slot_observer(SlotObserver *observer)
    {
        structural_ops_->remove_slot_observer(*this, observer);
    }

    void TSInputTargetLinkStorage::record_target_modified(DateTime modified_time)
    {
        invalidate_sampled_delta();
        if (!detail::enclosing_slots_alive(tracking.parent, modified_time)) { return; }
        if (!tracking.record_modified(modified_time))
        {
            // A clear or republication can change a growing list's published
            // positions after a reader has cached them in this evaluation.
            // The list refreshes its snapshot and coalesces its own wake.
            if (tracking.last_modified_time != modified_time) { return; }
            const auto *parent = tracking.parent.parent_storage_type().schema();
            if (parent == nullptr || !parent->is_unbounded_tsl()) { return; }
        }
        tracking.parent.notify_child_modified(modified_time);
    }

    void TSInputTargetLinkStorage::record_target_withdrawal(DateTime modified_time)
    {
        invalidate_sampled_delta();
        if (!detail::enclosing_slots_alive(tracking.parent, modified_time)) { return; }
        if (!tracking.record_modified(modified_time))
        {
            // A producer tick earlier in this cycle may already have stamped
            // tracking.last_modified_time == modified_time. Deliver the TS-7
            // invalidation wake so watchers subscribed after that write still wake.
            if (!DeferredTSDNotificationScope::try_defer_tracking(tracking, modified_time))
            {
                tracking.observers.notify(modified_time);
            }
        }
        tracking.parent.notify_child_modified(modified_time);
    }

    void TSInputTargetLinkStorage::sync_target_modified_quiet(DateTime modified_time)
    {
        if (!tracking.record_modified_quiet(modified_time)) { return; }
        tracking.parent.sync_child_modified_quiet(modified_time);
    }

    const TSDataTracking &TSInputTargetLinkStorage::key_set_tracking() const
    {
        auto &self = *const_cast<TSInputTargetLinkStorage *>(this);
        return structural_ops_->key_set_tracking(self);
    }

    TSDataTracking &TSInputTargetLinkStorage::mutable_key_set_tracking()
    {
        return structural_ops_->mutable_key_set_tracking(*this);
    }

    void TSInputTargetLinkStorage::record_key_set_modified(DateTime modified_time)
    {
        structural_ops_->record_key_set_modified(*this, modified_time);
    }

    void TSInputTargetLinkStorage::sync_key_set_clock_from_target(DateTime target_key_set_time,
                                                                  DateTime modified_time)
    {
        if (!tracks_keyed_producer()) { return; }
        auto &transition = structural_storage(*this).structural_transition;
        if (!transition) { return; }
        if (target_key_set_time == modified_time)
        {
            structural_record_key_set_modified(*this, modified_time);
        }
        else if (transition->key_set_tracking.last_modified_time == modified_time)
        {
            transition->key_set_tracking.last_modified_time = target_key_set_time;
        }
    }

    void TSInputTargetLinkStorage::key_set_source_invalidated(const TSDataTracking *source) noexcept
    {
        structural_ops_->key_set_source_invalidated(*this, source);
    }

    TSInputTargetActiveNode &TSInputTargetLinkStorage::root_node()
    {
        return state_.ensure_active_root();
    }

    TSInputTargetActiveNode *TSInputTargetLinkStorage::reusable_child(TSInputTargetActiveNode &owner,
                                                                    std::size_t slot) const
    {
        auto *candidate = owner.children.find(slot);
        if (candidate == nullptr && owner.entry_index == nullptr) { return nullptr; }
        if (!producer_output().bound()) { return nullptr; }
        const auto dict = dictionary_at_node(*this, *producer_output().schema(), owner);
        if (!dict.bound()) { return nullptr; }
        const auto view = dict.data_view();
        const auto dictionary = view.as_dict();
        // A node may take another key only when nothing can still mean its old
        // one: no activity, no prepared route, and the key gone from the
        // producer, so no view read in this evaluation holds it.
        const auto reusable = [&](const TSInputTargetActiveNode &node) {
            return !node.held_by_route && !node.has_any_active() &&
                   (!node.entry_key.has_value() ||
                    dictionary.find_stored_slot(node.entry_key.view()) == TS_DATA_NO_CHILD_ID);
        };
        if (candidate != nullptr && reusable(*candidate)) { return candidate; }
        if (owner.entry_index == nullptr) { return nullptr; }

        // Other reusable nodes are collected by a sweep each time the index
        // doubles past what survived the last one: amortised O(1) per key.
        auto &index = *owner.entry_index;
        for (;;)
        {
            while (!index.spare.empty())
            {
                auto *node = index.spare.back();
                index.spare.pop_back();
                if (reusable(*node)) { return node; }
            }
            if (index.nodes.size() < index.sweep_at) { return nullptr; }
            for (auto *node : index.nodes)
            {
                if (reusable(*node)) { index.spare.push_back(node); }
            }
            index.sweep_at = std::max<std::size_t>(8, 2 * (index.nodes.size() - index.spare.size()));
            if (index.spare.empty()) { return nullptr; }
        }
    }

    TSInputTargetActiveNode &TSInputTargetLinkStorage::child_node(TSInputTargetActiveNode *parent, std::size_t slot,
                                                                  const ValueView *entry_key)
    {
        auto &owner = parent != nullptr ? *parent : root_node();
        if (entry_key == nullptr) { return owner.ensure_child(slot); }

        // A dictionary child is identified by its key, never by the slot it
        // holds on this producer (hgraph#2115): a node stays with its key
        // while the producer moves. Ownership never moves, so a held view or
        // route stays valid.
        if (auto *by_key = find_keyed_child(owner, *entry_key); by_key != nullptr) { return *by_key; }

        // A key unequal to itself (NaN) is found neither in the index nor on a
        // producer, so its path keeps the slot, as a positional child does.
        if (!Value{*entry_key}.equals(*entry_key))
        {
            return owner.ensure_child(TSInputTargetActiveNode::by_slot | slot);
        }

        if (auto *spare = reusable_child(owner, slot); spare != nullptr)
        {
            label_keyed_child(owner, *spare, *entry_key);
            return *spare;
        }
        const auto map_key =
            owner.children.find(slot) == nullptr ? slot : TS_DATA_NO_CHILD_ID - 1 - owner.extra_children++;
        auto &created = owner.ensure_child(map_key);
        label_keyed_child(owner, created, *entry_key);
        return created;
    }

    void TSInputTargetLinkStorage::make_active(TSInputTargetActiveNode *node,
                                               const TSDataView &observed,
                                               TSInputObservationKind observation_kind,
                                               Notifiable *target_notifier)
    {
        auto &state = state_;
        state.scheduling_notifier.set_target(target_notifier);

        auto &active_node = node != nullptr ? *node : state.ensure_active_root();
        const auto observed_handle = observed.valid()
                                         ? TSOutputHandle{producer_output().output(), observed.borrowed_ref()}
                                         : TSOutputHandle{};
        if (active_node.locally_active && active_node.observation_kind == observation_kind &&
            active_node.observed.same_as(observed_handle))
        {
            // As for a key: a path activated without a notifier subscribes
            // once one is available.
            if (!active_node.scheduling_subscribed) { subscribe_scheduling_notifier(state, active_node); }
            return;
        }

        if (active_node.locally_active) { unsubscribe_node(active_node, state.scheduling_notifier); }
        else
        {
            for (auto *step = active_node.parent; step != nullptr; step = step->parent) { ++step->active_descendants; }
            active_node.locally_active = true;
        }
        active_node.observation_kind = observation_kind;
        active_node.observed = observed_handle;
        active_node.refresh_resolved();
        state.note_observed(active_node);
        // The caller projected ``observed``; walk the path once to watch the
        // forwarding links it crosses. A path of one step crosses none.
        if (producer_output().bound() && active_node.parent != nullptr && active_node.parent->parent != nullptr)
        {
            static_cast<void>(target_output_at_path(*producer_output().schema(), &active_node, nullptr, nullptr, &state));
        }
        const auto *root_schema = state.target.bound() ? state.target.schema() : nullptr;
        const bool next_awaiting =
            !observed_handle.bound() && producer_output().bound() &&
            path_may_await_position(root_schema, &active_node);
        set_node_awaiting_leaf(active_node, next_awaiting);
        if (root_schema != nullptr)
        {
            for (auto *step = &active_node; step->parent != nullptr; step = step->parent)
            {
                // Every step of a path being activated has an active descendant.
                sync_key_watch(*this, state, *root_schema, *step, true);
            }
        }
        if (next_awaiting && state.active_root() != nullptr)
        {
            state.active_root()->awaiting_extent = TSInputTargetActiveNode::no_awaiting_extent;
        }
        subscribe_scheduling_notifier(state, active_node);
        state.refresh_tracking_subscription();
    }

    void TSInputTargetLinkStorage::make_key_active(TSInputTargetActiveNode *node,
                                                  const TSDataView &observed,
                                                  const ValueView &key,
                                                  Notifiable *target_notifier)
    {
        auto &active = node != nullptr ? *node : root_node();
        if (active.locally_active && active.observation_kind == TSInputObservationKind::Key &&
            active.key.view().equals(key))
        {
            // The subscription is unchanged, but the caller may schedule
            // through a different notifier now, as make_active (hgraph#2061).
            // An activation without a notifier installed no dedicated
            // subscription; install it once a notifier is available.
            state_.scheduling_notifier.set_target(target_notifier);
            if (!active.scheduling_subscribed) { subscribe_scheduling_notifier(state_, active); }
            return;
        }
        Value retained{key};
        make_passive(&active); // detach the old key before replacing its owned value
        active.key = std::move(retained);
        make_active(&active, observed, TSInputObservationKind::Key, target_notifier);
    }

    void TSInputTargetLinkStorage::make_passive(TSInputTargetActiveNode *node)
    {
        if (node == nullptr) { node = state_.active_root(); }
        if (node == nullptr || !node->locally_active) { return; }

        unsubscribe_node(*node, state_.scheduling_notifier);
        node->locally_active = false;
        set_node_awaiting_leaf(*node, false);
        if (!node->has_any_active()) { node->key_watch.reset(); }
        for (auto *step = node->parent; step != nullptr; step = step->parent)
        {
            if (--step->active_descendants != 0) { continue; }
            step->link_watch.reset();
            if (!step->locally_active) { step->key_watch.reset(); }
        }
        state_.refresh_tracking_subscription();
    }

    bool TSInputTargetLinkStorage::active(const TSInputTargetActiveNode *node) const noexcept
    {
        if (node == nullptr) { node = state_.active_root(); }
        return node != nullptr && node->locally_active;
    }

    TSOutputHandle TSInputTargetLinkStorage::target_output_at_path(const TSValueTypeMetaData &schema,
                                                                   const TSInputTargetActiveNode *node,
                                                                   bool *missing_position,
                                                                   bool *missing_nested_position,
                                                                   TSInputTargetLinkState *watcher) const
    {
        TSDataView current = producer_view();
        const auto *current_schema = &schema;
        if (!project_target_path(current, current_schema, node, missing_position, missing_nested_position,
                                 watcher))
        {
            return {};
        }
        return TSOutputHandle{producer_output().output(), current};
    }

    TSOutputHandle TSInputTargetLinkStorage::resolved_target_at_path(
        const TSValueTypeMetaData &schema,
        const TSInputTargetActiveNode *node) const
    {
        const auto *active_node = node != nullptr ? node : state_.active_root();
        if (active_node != nullptr && active_node->trusts_observed())
        {
            return active_node->observed;
        }
        return target_output_at_path(schema, node);
    }

    void TSInputTargetLinkStorage::resubscribe_active_target(const TSValueTypeMetaData &schema)
    {
        auto *root = state_.active_root();
        if (root == nullptr) { return; }
        bool nested_missing = false;
        resubscribe_tree(*this, schema, *root, false, &nested_missing);
        update_root_awaiting_extent(state_, nested_missing);
        state_.refresh_tracking_subscription();
    }

    void TSInputTargetLinkStorage::unsubscribe_active_target() noexcept
    {
        state_.unsubscribe_active_tree();
    }

    TSDataView TSInputTargetLinkStorage::target_view() const noexcept
    {
        return target_output().data_view();
    }

    const TSOutputHandle &TSInputTargetLinkStorage::producer_output() const noexcept
    {
        return structural_ops_->producer(*this);
    }

    TSDataView TSInputTargetLinkStorage::producer_view() const noexcept
    {
        return producer_output().data_view();
    }

    bool TSInputTargetLinkStorage::tracks_keyed_producer() const noexcept
    {
        return structural_ops_->supports_structural;
    }

    bool TSInputTargetLinkStorage::tracks_producer() const noexcept
    {
        return structural_ops_->supports_structural || structural_ops_->supports_forwarding;
    }

    const TSInputTargetLinkStructuralOps &TSInputTargetLinkStorage::structural_ops() const noexcept
    {
        return *structural_ops_;
    }

    TSOutputHandle keyed_link_producer(const TSDataView &view) noexcept
    {
        const auto *link = target_link_storage(view);
        if (link == nullptr || !link->tracks_producer()) { return {}; }
        return project_link_producer(view.schema(), link->producer_output());
    }

    TSOutputHandle project_link_producer(const TSValueTypeMetaData *schema, const TSOutputHandle &producer) noexcept
    {
        if (producer.bound() && schema != nullptr && schema->kind == TSTypeKind::TSS &&
            producer.schema() != nullptr && producer.schema()->kind == TSTypeKind::TSD)
        {
            const auto data = producer.data_view();
            return {producer.output(), data.as_dict().key_set().base()};
        }
        return producer;
    }

    const TSOutputHandle &TSInputTargetLinkStorage::previous_target_output() const noexcept
    {
        return structural_ops_->previous_target_output(*this);
    }

    TSDataView TSInputTargetLinkStorage::previous_target_view() const noexcept
    {
        return structural_ops_->previous_target_view(*this);
    }

    const TSOutputHandle &TSInputTargetLinkStorage::target_output() const noexcept
    {
        return state_.target;
    }

    bool TSInputTargetLinkStorage::bound_to(const TSValueTypeMetaData &schema,
                                            const TSOutputView &output) const
    {
        if (!bound() || !output.bound()) { return false; }
        return state_.target.same_as(bind_target_handle(schema, output));
    }

    bool TSInputTargetLinkStorage::structural_transition_active() const noexcept
    {
        return structural_ops_->transition_active(*this);
    }

    bool TSInputTargetLinkStorage::sampled_structural_transition() const noexcept
    {
        return structural_ops_->sampled_transition(*this);
    }

    DateTime TSInputTargetLinkStorage::structural_transition_time() const noexcept
    {
        return structural_ops_->transition_time(*this);
    }

    const TSInputTargetLinkState *TSInputTargetLinkStorage::state() const noexcept
    {
        return &state_;
    }

    bool TSInputTargetLinkStorage::bound_target_is_reference() const noexcept
    {
        return state_.target.bound() && state_.target_is_reference;
    }

    DynamicStorageMetrics TSInputTargetLinkStorage::dynamic_storage_metrics() const noexcept
    {
        DynamicStorageMetrics result = structural_ops_->dynamic_storage_metrics(*this);
        if (state_.observed_index != nullptr) { result += state_.observed_index->dynamic_storage_metrics(); }
        if (state_.retained_route != nullptr)
        {
            using SeenKeys = decltype(TSInputTargetRetainedRoute::seen_keys);
            const auto &keys = state_.retained_route->seen_keys;
            const auto fixed = sizeof(TSInputTargetRetainedRoute);
            result.live_bytes += fixed + keys.size() * sizeof(SeenKeys::value_type);
            result.reserved_bytes += fixed + keys.values().capacity() * sizeof(SeenKeys::value_type) +
                                     keys.bucket_count() * sizeof(SeenKeys::bucket_type);
        }
        if (state_.active_root_node != nullptr)
        {
            result.live_bytes += sizeof(TSInputTargetActiveNode);
            result.reserved_bytes += sizeof(TSInputTargetActiveNode);
            result += state_.active_root_node->dynamic_storage_metrics();
        }
        if (sampled_delta_ != nullptr)
        {
            result.live_bytes += sizeof(SampledDeltaCache);
            result.reserved_bytes += sizeof(SampledDeltaCache);
            result += sampled_delta_->delta.dynamic_storage_metrics();
        }
        return result;
    }

    bool is_target_link_view(const TSDataView &view) noexcept
    {
        return target_link_context_for_ops(view.storage_type().ops()) != nullptr && view.data() != nullptr;
    }

    bool target_link_bound(const TSDataView &view) noexcept
    {
        const auto *link = target_link_storage(view);
        return link != nullptr && link->bound();
    }

    TSDataView target_link_resolve(const TSDataView &view, const TSInputTargetActiveNode *node) noexcept
    {
        const auto *schema = target_link_schema(view);
        const auto *link = target_link_storage(view);
        if (schema == nullptr || link == nullptr || !link->bound()) { return {}; }
        return fallback_on_exception(TSDataView{}, [&] {
            return link->resolved_target_at_path(*schema, node).data_view();
        });
    }

    const TSValueTypeMetaData *target_path_schema(const TSDataView &target_link,
                                                  const TSInputTargetActiveNode *node) noexcept
    {
        const TSValueTypeMetaData *current = target_link_schema(target_link);
        return target_schema_at_node(current, node);
    }

    TSInputTargetActiveNode *target_link_find_child_node(const TSDataView &view,
                                                         TSInputTargetActiveNode *parent,
                                                         const ValueView &key) noexcept
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { return nullptr; }
        auto *owner = parent != nullptr ? parent : link->state_.active_root();
        if (owner == nullptr) { return nullptr; }
        return fallback_on_exception<TSInputTargetActiveNode *>(nullptr,
                                                                [&] { return find_keyed_child(*owner, key); });
    }

    TSInputTargetActiveNode *target_link_find_slot_node(const TSDataView &view, TSInputTargetActiveNode *parent,
                                                        std::size_t slot) noexcept
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { return nullptr; }
        auto *owner = parent != nullptr ? parent : link->state_.active_root();
        return owner != nullptr ? owner->child_at(TSInputTargetActiveNode::by_slot | slot) : nullptr;
    }

    TSInputTargetActiveNode *target_link_child_node(const TSDataView &view,
                                                    TSInputTargetActiveNode *parent,
                                                    std::size_t slot,
                                                    const ValueView *entry_key)
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { throw std::logic_error("TSInput target navigation requires TargetLink storage"); }
        return &link->child_node(parent, slot, entry_key);
    }

    void bind_target_link(const TSDataView &view, const TSOutputView &output)
    {
        auto *link = mutable_target_link_storage(view);
        const auto *schema = target_link_schema(view);
        if (link == nullptr || schema == nullptr)
        {
            throw std::logic_error("TSInput target binding requires TargetLink storage");
        }
        if (link->tracks_producer() && view.storage_type().role() == TypeRole::Output &&
            output.evaluation_time() != MIN_DT)
        {
            const auto owner = view.owner_node();
            const bool running = owner.valid() ? owner.started() && !owner.is_starting() && !owner.is_stopping()
                                               : link->bound();
            if (running)
            {
                // A runtime rebind of a forwarding output is a move (P3): it
                // re-points the links that follow it with the sample, so a
                // placeholder that acquires its source wakes its consumers.
                link->bind_sampled(*schema, output, output.evaluation_time());
                return;
            }
        }
        link->bind(*schema, output, view.storage_type().role() == TypeRole::Input);
    }

    bool resample_target_link(const TSDataView &view, DateTime modified_time)
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { throw std::logic_error("Resampled TSInput target requires TargetLink storage"); }
        return link->resample_current(modified_time);
    }

    bool sample_target_link_afresh(const TSDataView &view, DateTime modified_time)
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { throw std::logic_error("Sampled TSInput target requires TargetLink storage"); }
        link->structural_ops().clear_transition(*link);
        return link->resample_current(modified_time);
    }

    bool resample_target_link_followers(const TSDataView &view, DateTime when,
                                        bool (*selected)(const NodeView &, DateTime), DateTime now)
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { throw std::logic_error("Resampled TSInput target requires TargetLink storage"); }
        return link->resample_followers(when, selected, now);
    }

    bool bind_target_link_sampled(const TSDataView &view, const TSOutputView &output,
                                 DateTime modified_time)
    {
        auto *link = mutable_target_link_storage(view);
        const auto *schema = target_link_schema(view);
        if (link == nullptr || schema == nullptr)
        {
            throw std::logic_error("Sampled TSInput target binding requires TargetLink storage");
        }
        return link->bind_sampled(*schema, output, modified_time);
    }

    void unbind_target_link(const TSDataView &view, DateTime evaluation_time)
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { throw std::logic_error("TSInput target unbinding requires TargetLink storage"); }
        if (evaluation_time != MIN_DT && link->tracks_producer() && view.storage_type().role() == TypeRole::Input)
        {
            link->unbind_structural(evaluation_time, true);
        }
        else { link->unbind(evaluation_time); }
    }

    void make_target_link_active(const TSDataView &view,
                                 TSInputTargetActiveNode *node,
                                 const TSDataView &observed,
                                 TSInputObservationKind observation_kind,
                                 Notifiable *target_notifier)
    {
        auto *link = mutable_target_link_storage(view);
        if (link == nullptr) { throw std::logic_error("TSInput target activation requires TargetLink storage"); }
        link->make_active(node, observed, observation_kind, target_notifier);
    }

    void make_target_link_passive(const TSDataView &view, TSInputTargetActiveNode *node)
    {
        auto *link = mutable_target_link_storage(view);
        if (link != nullptr) { link->make_passive(node); }
    }

    bool target_link_active(const TSDataView &view, const TSInputTargetActiveNode *node) noexcept
    {
        const auto *link = target_link_storage(view);
        return link != nullptr && link->active(node);
    }
}  // namespace hgraph::detail
