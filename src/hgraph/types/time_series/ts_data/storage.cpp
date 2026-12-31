#include <hgraph/types/time_series/ts_data/storage.h>

#include "deferred_publish.h"
#include "ownership.h"
#include "retained_bindings.h"
#include <hgraph/types/time_series/ts_input/target_link.h>

#include <hgraph/util/scope.h>

#include <stdexcept>
#include <utility>
#include <vector>

namespace hgraph
{
    namespace detail
    {
        namespace
        {
            [[nodiscard]] bool parent_slot_alive(const TSDataView &parent, std::size_t child, DateTime time) noexcept
            {
                const auto &ops = parent.ops();
                return ops.ownership_ops == nullptr ||
                       ops.ownership_ops->child_alive_at(ops.context, parent.data(), child, time);
            }
        }

        bool enclosing_slots_alive(TSParentLink parent, DateTime time) noexcept
        {
            if (time == MIN_DT) { return true; }
            while (parent.has_ts_data_parent())
            {
                const TSDataView owner{parent.parent_storage_type(), parent.parent_data()};
                if (parent.child_id != TS_DATA_NO_CHILD_ID &&
                    !parent_slot_alive(owner, parent.child_id, time))
                {
                    return false;
                }
                parent = lifetime_parent(owner);
            }
            return true;
        }

        TSParentLink lifetime_parent(const TSDataView &endpoint) noexcept
        {
            const auto &ops = endpoint.ops();
            const auto *ownership = ops.ownership_ops;
            return ownership != nullptr && ownership->lifetime_parent != nullptr
                       ? ownership->lifetime_parent(ops.context, endpoint.data())
                       : endpoint.parent_link();
        }

        bool ts_data_enclosing_slots_alive(const TSDataView &endpoint, DateTime time) noexcept
        {
            return enclosing_slots_alive(lifetime_parent(endpoint), time);
        }

        bool ts_data_alive_at(TSDataView endpoint, DateTime time) noexcept
        {
            if (!endpoint.valid()) { return false; }
            if (time == MIN_DT) { return true; }
            while (endpoint.valid())
            {
                if (const auto *link = target_link_storage(endpoint); link != nullptr)
                {
                    // A link embedded in a retired slot has its own lifetime,
                    // whatever it shows: check its enclosing slots before
                    // following the producer, for every link kind, bound or
                    // unbound (hgraph#2065).
                    if (!ts_data_enclosing_slots_alive(endpoint, time)) { return false; }
                    if (link->tracks_keyed_producer()) { endpoint = keyed_link_producer(endpoint).data_view(); }
                    else if (link->tracks_producer())
                    {
                        // Non-keyed links jump to the recorded producer in one
                        // step (P2, P10), the same as keyed links.
                        endpoint = link->producer_view();
                    }
                    else { endpoint = link->target_view(); }
                    // An unbound adapter remains a live endpoint: its input-side
                    // withdrawal delta is still observable while its value is invalid.
                    if (!endpoint.valid()) { return true; }
                    continue;
                }
                const auto parent = lifetime_parent(endpoint);
                if (!parent.has_ts_data_parent()) { return true; }
                endpoint = TSDataView{parent.parent_storage_type(), parent.parent_data()};
                if (parent.child_id != TS_DATA_NO_CHILD_ID &&
                    !parent_slot_alive(endpoint, parent.child_id, time)) { return false; }
            }
            return false;
        }

        void attach_owned_ts_data_parents(TSDataView root)
        {
            if (!root.valid()) { return; }
            const auto &ops = root.ops();
            const auto *ownership = ops.ownership_ops;
            if (ownership == nullptr) { return; }
            const auto count = ownership->child_count(ops.context, root.data());
            for (std::size_t index = 0; index < count; ++index)
            {
                const auto owned = ownership->child_at(ops.context, const_cast<void *>(root.data()), index);
                if (!owned.type || owned.data == nullptr) { continue; }
                TSDataView child{owned.type, owned.data};
                if (owned.attach_parent)
                    child.bind_parent(root, owned.parent_child_id == TS_DATA_NO_CHILD_ID
                                                ? index
                                                : owned.parent_child_id);
                attach_owned_ts_data_parents(child.borrowed_ref());
            }
        }

        void attach_owned_ts_data_parent(TSDataView child, const TSDataView &parent, std::size_t child_id)
        {
            child.bind_parent(parent, child_id);
            attach_owned_ts_data_parents(child.borrowed_ref());
        }

        namespace
        {
            template <bool WithRemoved = false, typename Visit>
            void visit_links(const TSDataView &root, const Visit &visit)
            {
                const auto &ops = root.ops();
                if (ops.is_target_link)
                {
                    if (auto *link = mutable_target_link_storage(root)) { visit(root, *link); }
                    return;
                }
                const auto *owner = ops.ownership_ops;
                if (!owner) { return; }
                const auto count = owner->child_count(ops.context, root.data());
                for (std::size_t i = 0; i < count; ++i)
                {
                    const auto child = owner->child_at(ops.context, const_cast<void *>(root.data()), i);
                    if (!child.type || !child.data || (!WithRemoved && child.retained_after_removal)) { continue; }
                    visit_links<WithRemoved>(TSDataView{child.type, child.data}, visit);
                }
            }
        }

        void retain_bindings(const TSDataView &root, DateTime now)
        {
            visit_links(root, [&](const TSDataView &, TSInputTargetLinkStorage &link) {
                // An outer cut can already have stopped this link. It keeps that route.
                if (!link.bound()) { return; }
                // The producer can disappear while the position is stopped.
                const auto producer = link.producer_view();
                TimeSeriesReference shown;
                if (link.producer_output().bound()) { shown = TimeSeriesReference{link.producer_output()}; }
                link.state_.retained_route.reset(new TSInputTargetRetainedRoute{
                    .target = TimeSeriesReference{link.target_output()},
                    .producer = std::move(shown),
                    .time = now,
                    .sample_time = link.last_sample_time,
                    .producer_time = producer.valid() ? producer.tracking().last_modified_time : MIN_DT,
                    .sampled = link.state_.sampled_binding,
                    .writes_parent = link.state_.writes_parent_output,
                    .producer_notified = link.state_.producer_notified,
                    .had_value = producer.valid() && producer.has_current_value()});
                auto &route = *link.state_.retained_route;
                route.witness.watch(link.structural_ops().followed_endpoint(link), link.producer_output(), now);
                link.retain_seen_keys(route, now);
            });
        }

        void discard_bindings(const TSDataView &root, DateTime now)
        {
            visit_links<true>(root, [&](const TSDataView &, TSInputTargetLinkStorage &link) {
                link.discard_retained_route(now);
            });
        }

        TSInputTargetRetainedWitness::~TSInputTargetRetainedWitness()
        {
            if (relay != nullptr) { relay->structural_ops().followers_list(*relay).remove(this); }
        }

        void TSInputTargetRetainedWitness::watch(TSInputTargetLinkStorage *endpoint, const TSOutputHandle &source,
                                                 DateTime now)
        {
            hold(source, now);
            schema = source.schema();
            if (endpoint != nullptr) { endpoint->structural_ops().followers_list(*endpoint).add(this); }
            relay = endpoint;
        }

        namespace
        {
            /** Ask ``witness``, and then those of the stopped relays that it leads through. */
            template <typename Test>
            [[nodiscard]] bool any_stopped_witness(const TSInputTargetRetainedWitness &witness, const Test &test) noexcept
            {
                const auto next = [](const TSInputTargetRetainedWitness &from) -> const TSInputTargetRetainedWitness * {
                    return from.relay != nullptr && from.relay->stopped_route()
                               ? &from.relay->state_.retained_route->witness
                               : nullptr;
                };
                // A saved view can close a cycle of stopped links. The trailing
                // cursor ends the walk there; growth of the cycle itself throws.
                const auto *current = &witness;
                const auto *trailing = current;
                for (bool advance = false; current != nullptr; advance = !advance)
                {
                    // What a relay heard in an earlier cycle was before this cut.
                    if (current->time == witness.time && test(*current)) { return true; }
                    current = next(*current);
                    if (advance) { trailing = next(*trailing); }
                    if (current == trailing) { break; }
                }
                return false;
            }
        }

        void TSInputTargetRetainedWitness::notify(DateTime when)
        {
            // The route is of no use after its cycle, but a cut position can
            // keep it until the list is written again.
            TSInputTargetHeldProducer::notify(when);
            if (withdrawn || !producer.bound() || !producer.data_view().tracking().cleared_at(when)) { return; }
            // A stopped relay does not pass on that its own way to the producer
            // ended. A clear after that no longer reaches this link.
            withdrawn = !any_stopped_witness(*this, [this](const TSInputTargetRetainedWitness &each) {
                return !each.producer.bound() || (&each != this && each.detached);
            });
        }

        void TSInputTargetRetainedWitness::producer_changed(TSInputTargetLinkProducerMove &move)
        {
            if (move.time > time) { release(); return; }
            const auto next = project_link_producer(schema, relay->producer_output());
            if (next.same_as(producer)) { return; }
            // A withdrawal was told before, and has released the producer.
            detached = detached || producer.bound();
            hold(next, time);
        }

        void TSInputTargetRetainedWitness::producer_left(bool value_withdrawn) noexcept
        {
            withdrawn = withdrawn || value_withdrawn;
            detached = detached || (!value_withdrawn && producer.bound());
            release();
        }

        void TSInputTargetRetainedWitness::endpoint_expired() noexcept
        {
            // The evidence of a stopped relay goes with it.
            producer_left(withdrawn_since_cut());
            detached = true;
            auto *endpoint = std::exchange(relay, nullptr);
            endpoint->structural_ops().followers_list(*endpoint).remove(this);
        }

        void TSInputTargetRetainedWitness::endpoint_relocated(const TSInputTargetLinkStorage &,
                                                              TSInputTargetLinkStorage &endpoint) noexcept
        {
            relay = &endpoint;
        }

        bool TSInputTargetRetainedWitness::withdrawn_since_cut() const noexcept
        {
            return any_stopped_witness(*this,
                                       [](const TSInputTargetRetainedWitness &each) { return each.withdrawn; });
        }

        bool TSInputTargetRetainedWitness::detached_since_cut() const noexcept
        {
            return any_stopped_witness(*this,
                                       [](const TSInputTargetRetainedWitness &each) { return each.detached; });
        }

        namespace
        {
            void revive_link(const TSDataView &view, TSInputTargetLinkStorage &link, DateTime now)
            {
                if (!link.stopped_route()) { return; }
                if (link.state_.retained_route->time != now || !link.state_.retained_route->target.has_output())
                {
                    // The followed endpoint, a relay or the producer itself,
                    // has ended. Report what was withdrawn before that.
                    const bool source_ended = link.state_.retained_route->time == now;
                    const bool withdrawn = link.discard_retained_route(now, source_ended);
                    if (source_ended && withdrawn) { link.record_lost_value(now); }
                    return;
                }
                const auto kept = std::move(link.state_.retained_route);
                const auto &route = *kept;
                // Followers kept while this link was stopped still show its old
                // producer. A bind that ends without a producer does not move them.
                const auto tell_followers = [&] {
                    if (route.followed) { link.structural_ops().producer_changed(link, now); }
                };
                const auto &schema = *target_link_schema(view);
                const auto target = route.target.target_output().view(now);
                const auto *relay = target_link_storage(target.data_view());
                if (relay && !relay->tracks_producer()) { relay = nullptr; }
                // A relay can lose its way to a producer that lives on. That is
                // as quiet as the end of the producer.
                const bool withdrawn = route.had_value && route.witness.withdrawn_since_cut();
                const bool detached = !withdrawn && route.witness.detached_since_cut();
                if (detached) { link.tell_detached(route.followed); }
                const auto prior = !detached && route.producer.has_output() ? route.producer.target_output()
                                                                            : TSOutputHandle{};

                // A relay below another cut is stopped, not moved. Until it
                // returns, show what it showed, as a follower that was never
                // cut does. Its return or replacement then moves this link.
                auto *stopped = relay && relay->stopped_route() ? relay->state_.retained_route.get() : nullptr;
                TSOutputHandle shown;
                if (stopped)
                {
                    stopped->followed = true;
                    // It shows nothing once its own way to the producer has ended.
                    const bool lost = stopped->time == now && stopped->witness.detached_since_cut();
                    if (!lost && stopped->producer.has_output())
                    {
                        shown = project_link_producer(target.data_view().schema(), stopped->producer.target_output());
                    }
                }
                else if (relay) { shown = keyed_link_producer(target.data_view()); }

                // The old producer can end while the position is absent. It
                // can then no longer show that its value was withdrawn before,
                // so the route does. Its end alone is quiet, as for a link that
                // was never cut, and drops the link's own record. A producer
                // that was cleared and lives on shows no withdrawal either, if
                // the relay no longer leads to it.
                const bool ended = route.had_value && !prior.bound();
                const bool moved = !prior.same_as(shown);
                const bool lost_value = relay && withdrawn &&
                                        (ended || (moved && !prior.data_view().has_current_value()));
                if (ended && !lost_value) { link.structural_ops().clear_transition(link); }
                if (relay && (lost_value || moved))
                {
                    // Reconstruct the old side of the move before sampling the
                    // relay. The destination can hold a value from an earlier
                    // cycle, or a clear that predates this binding.
                    if (prior.bound())
                    {
                        link.resume_retained_route(schema, prior.view(now));
                        link.last_sample_time = route.sample_time;
                        link.state_.producer_notified = route.producer_notified;
                    }
                    link.resume_moved_route(schema, target, now, stopped ? &shown : nullptr, lost_value);
                    link.state_.writes_parent_output = route.writes_parent;
                    tell_followers();
                    return;
                }
                link.resume_retained_route(schema, target, stopped ? &shown : nullptr);
                link.last_sample_time = route.sample_time;
                link.state_.sampled_binding = route.sampled;
                link.state_.writes_parent_output = route.writes_parent;
                link.state_.producer_notified = route.producer_notified;
                tell_followers();
                // A clear has no modification clock to replay. A producer
                // that was already vacant when bound did not clear this link.
                const auto producer = link.producer_view();
                if (!producer.valid()) { return; }
                // The key set has a clock and observers of its own.
                link.replay_key_set_edit(*kept, now);
                const bool cleared = route.had_value && producer.tracking().cleared_at(now);
                // A shrink can leave the list vacant. Its public clock then
                // hides the structural edit, even though the raw clock advanced.
                const bool vacant_resize = producer.schema()->is_unbounded_tsl() &&
                    producer.tracking().last_modified_time == now && !producer.has_current_value() &&
                    (route.producer_time != now || route.had_value);
                if (cleared || vacant_resize || (producer.modified(now) && link.tracking.last_modified_time != now))
                {
                    // An open evaluation of the producer publishes its edit
                    // when it ends, unless the edit cancels out by then.
                    if (DeferredTSDNotificationScope::will_flush_tracking(producer.tracking(), now)) { return; }
                    link.state_.notify(now);
                }
            }
        }

        void revive_bindings(const TSDataView &root, DateTime now)
        {
            // Restore a relay that is live again before its follower, so the
            // follower samples the relay's final state once. MAX_DT excludes
            // positions that are still cut, even in this cycle.
            std::vector<TSDataView> pending;
            visit_links(root, [&](const TSDataView &view, TSInputTargetLinkStorage &link) {
                if (!link.stopped_route() || !ts_data_enclosing_slots_alive(view, MAX_DT)) { return; }
                auto unmark = make_scope_exit([&]() noexcept {
                    for (const auto &follower : pending)
                    {
                        auto *waiting = mutable_target_link_storage(follower);
                        if (waiting->state_.retained_route) { waiting->state_.retained_route->visiting = false; }
                    }
                    pending.clear();
                });
                auto current = view.borrowed_ref();
                auto *cursor = &link;
                while (cursor->state_.retained_route->target.has_output())
                {
                    auto target = cursor->state_.retained_route->target.target_output().data_view();
                    auto *relay = mutable_target_link_storage(target);
                    if (!relay || !relay->stopped_route() || !ts_data_enclosing_slots_alive(target, MAX_DT)) { break; }
                    pending.push_back(std::move(current));
                    cursor->state_.retained_route->visiting = true;
                    if (relay->state_.retained_route->visiting) { throw std::logic_error("Retained forwarding cycle"); }
                    current = std::move(target);
                    cursor = relay;
                }
                revive_link(current, *cursor, now);
                while (!pending.empty())
                {
                    const auto follower = std::move(pending.back());
                    pending.pop_back();
                    revive_link(follower, *mutable_target_link_storage(follower), now);
                }
            });
        }

        void stop_owned_ts_data_tree(TSDataView root) noexcept
        {
            if (!root.valid()) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                const auto &ops = root.ops();
                const auto *ownership = ops.ownership_ops;
                if (ownership == nullptr) { return true; }
                if (ownership->stop != nullptr)
                    ownership->stop(ops.context, const_cast<void *>(root.data()));
                const auto count = ownership->child_count(ops.context, root.data());
                for (std::size_t index = 0; index < count; ++index)
                {
                    const auto owned = ownership->child_at(ops.context, const_cast<void *>(root.data()), index);
                    if (!owned.type || owned.data == nullptr) { continue; }
                    stop_owned_ts_data_tree(TSDataView{owned.type, owned.data});
                }
                return true;
            }));
        }

        void invalidate_owned_ts_data_tree(TSDataView root) noexcept
        {
            if (!root.valid()) { return; }
            static_cast<void>(fallback_on_exception(false, [&] {
                auto &tracking = root.mutable_tracking();
                tracking.observers.invalidate(&tracking);
                if (auto *link = mutable_target_link_storage(root); link != nullptr)
                {
                    link->expire_followers();
                }
                const auto &ops = root.ops();
                const auto *ownership = ops.ownership_ops;
                if (ownership == nullptr) { return true; }
                if (ownership->stop != nullptr)
                    ownership->stop(ops.context, const_cast<void *>(root.data()));
                const auto count = ownership->child_count(ops.context, root.data());
                for (std::size_t index = 0; index < count; ++index)
                {
                    const auto owned = ownership->child_at(ops.context, const_cast<void *>(root.data()), index);
                    if (!owned.type || owned.data == nullptr) { continue; }
                    TSDataView child{owned.type, owned.data};
                    invalidate_owned_ts_data_tree(std::move(child));
                }
                return true;
            }));
        }

        DynamicStorageMetrics owned_ts_data_auxiliary_dynamic_storage(
            TSDataView root) noexcept
        {
            if (!root.valid()) { return {}; }
            DynamicStorageMetrics result{};
            static_cast<void>(fallback_on_exception(false, [&] {
                const auto &ops = root.ops();
                const auto *ownership = ops.ownership_ops;
                if (ownership == nullptr) { return true; }
                if (ownership->auxiliary_dynamic_storage != nullptr)
                    result += ownership->auxiliary_dynamic_storage(ops.context,
                                                                   root.data());
                if (ownership->child_count == nullptr || ownership->child_at == nullptr)
                    return true;
                const auto count = ownership->child_count(ops.context, root.data());
                for (std::size_t index = 0; index < count; ++index)
                {
                    const auto owned = ownership->child_at(
                        ops.context, const_cast<void *>(root.data()), index);
                    if (!owned.type || owned.data == nullptr) { continue; }
                    result += owned_ts_data_auxiliary_dynamic_storage(
                        TSDataView{owned.type, owned.data});
                }
                return true;
            }));
            return result;
        }
    }

    TSDataOwnedStorage::TSDataOwnedStorage(TSRoleTypeRef type, const MemoryUtils::AllocatorOps &allocator)
    {
        construct_default(type, allocator);
    }

    TSDataOwnedStorage::TSDataOwnedStorage(const TSDataOwnedStorage &other)
    {
        construct_copy(other);
    }

    TSDataOwnedStorage &TSDataOwnedStorage::operator=(const TSDataOwnedStorage &other)
    {
        if (this != &other)
        {
            TSDataOwnedStorage replacement{other};
            *this = std::move(replacement);
        }
        return *this;
    }

    TSDataOwnedStorage::TSDataOwnedStorage(TSDataOwnedStorage &&other) noexcept
        : type_(std::exchange(other.type_, {})), allocator_(std::exchange(other.allocator_, nullptr)),
          data_(std::exchange(other.data_, nullptr))
    {
        if (data_ != nullptr) { detail::attach_owned_ts_data_parents(TSDataView{type_, data_}); }
    }

    TSDataOwnedStorage &TSDataOwnedStorage::operator=(TSDataOwnedStorage &&other) noexcept
    {
        if (this != &other)
        {
            reset();
            type_ = std::exchange(other.type_, {});
            allocator_ = std::exchange(other.allocator_, nullptr);
            data_ = std::exchange(other.data_, nullptr);
            if (data_ != nullptr) { detail::attach_owned_ts_data_parents(TSDataView{type_, data_}); }
        }
        return *this;
    }

    TSDataOwnedStorage::~TSDataOwnedStorage() noexcept
    {
        reset();
    }

    void TSDataOwnedStorage::construct_default(TSRoleTypeRef type, const MemoryUtils::AllocatorOps &allocator)
    {
        const auto *plan = type.plan();
        if (plan == nullptr || !plan->valid())
            throw std::invalid_argument("TSData storage requires a valid storage type");
        type_ = type;
        allocator_ = &allocator;
        data_ = allocator.allocate_storage(plan->layout);
        auto rollback = make_scope_exit([&]() noexcept {
            allocator.deallocate_storage(data_, plan->layout);
            type_ = {};
            allocator_ = nullptr;
            data_ = nullptr;
        });
        plan->default_construct(data_);
        // Attachment can still throw: destroy what was constructed before
        // the rollback releases its storage (hgraph#2068).
        auto destroy_constructed = make_scope_exit([&]() noexcept { plan->destroy(data_); });
        detail::attach_owned_ts_data_parents(TSDataView{type_, data_});
        destroy_constructed.release();
        rollback.release();
    }

    void TSDataOwnedStorage::construct_copy(const TSDataOwnedStorage &other)
    {
        if (!other.has_value()) return;
        const auto *plan = other.type_.plan();
        if (plan == nullptr || !plan->can_copy_construct())
            throw std::logic_error("TSData storage is not copy constructible");
        type_ = other.type_;
        allocator_ = other.allocator_;
        data_ = allocator_->allocate_storage(plan->layout);
        auto rollback = make_scope_exit([&]() noexcept {
            allocator_->deallocate_storage(data_, plan->layout);
            type_ = {};
            allocator_ = nullptr;
            data_ = nullptr;
        });
        plan->copy_construct(data_, other.data_);
        auto destroy_constructed = make_scope_exit([&]() noexcept { plan->destroy(data_); });
        detail::attach_owned_ts_data_parents(TSDataView{type_, data_});
        destroy_constructed.release();
        rollback.release();
    }

    void TSDataOwnedStorage::reset() noexcept
    {
        if (data_ != nullptr)
        {
            const auto *plan = type_.plan();
            detail::invalidate_owned_ts_data_tree(TSDataView{type_, data_});
            plan->destroy(data_);
            allocator_->deallocate_storage(data_, plan->layout);
        }
        type_ = {};
        allocator_ = nullptr;
        data_ = nullptr;
    }

    TSData::TSData() noexcept = default;

    bool TSData::has_value() const noexcept
    {
        return storage_.has_value();
    }

    TSRoleTypeRef TSData::type_ref() const noexcept
    {
        return storage_.storage_type();
    }

    const TSValueTypeMetaData *TSData::schema() const noexcept
    {
        return storage_.storage_type().schema();
    }

    TSDataView TSData::view()
    {
        return TSDataView{storage_.storage_type(), storage_.data()};
    }

    TSDataView TSData::view() const
    {
        return TSDataView{storage_.storage_type(), storage_.data()};
    }
}  // namespace hgraph
