#include <hgraph/types/time_series/ts_data/storage.h>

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
            template <typename Visit>
            void visit_live_links(const TSDataView &root, const Visit &visit)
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
                    if (!child.type || !child.data || child.retained_after_removal) { continue; }
                    visit_live_links(TSDataView{child.type, child.data}, visit);
                }
            }
        }

        void RetainedBindings::remember(const TSDataView &root)
        {
            visit_live_links(root, [&](const TSDataView &, TSInputTargetLinkStorage &link) {
                if (!link.bound()) { return; }
                // The producer can disappear while the position is stopped.
                // Embedded siblings can share a view base but have distinct links.
                const auto producer = link.producer_view();
                TimeSeriesReference prior;
                if (link.producer_output().bound() && !link.target_output().same_as(link.producer_output()))
                {
                    prior = TimeSeriesReference{link.producer_output()};
                }
                routes_.insert_or_assign(&link, Route{TimeSeriesReference{link.target_output()}, std::move(prior),
                    link.last_sample_time, producer.valid() ? producer.tracking().last_modified_time : MIN_DT,
                    link.state_.sampled_binding, link.state_.writes_parent_output,
                    link.state_.producer_notified, producer.valid() && producer.has_current_value()});
                link.state_.retained_route = true;
            });
        }

        void RetainedBindings::revive(const TSDataView &root, TSLRegrowth mode, DateTime now)
        {
            if (routes_.empty()) { return; }
            const auto restore = [&](const TSDataView &view, TSInputTargetLinkStorage &link) {
                auto entry = routes_.extract(&link);
                if (entry.empty() || !link.state_.retained_route || link.bound()) { return; }
                const auto &route = entry.mapped();
                if (mode == TSLRegrowth::Reset || !route.target.has_output())
                {
                    link.discard_retained_route();
                    return;
                }
                const auto &schema = *target_link_schema(view);
                const auto target = route.target.target_output().view(now);
                const auto *relay = target_link_storage(target.data_view());
                const auto prior = route.producer.has_output() ? route.producer.target_output() : TSOutputHandle{};
                if (relay && relay->tracks_producer() && !prior.same_as(keyed_link_producer(target.data_view())))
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
                    link.resume_moved_route(schema, target, now);
                    link.state_.writes_parent_output = route.writes_parent;
                    return;
                }
                link.resume_retained_route(schema, target);
                link.last_sample_time = route.sample_time;
                link.state_.sampled_binding = route.sampled;
                link.state_.writes_parent_output = route.writes_parent;
                link.state_.producer_notified = route.producer_notified;
                // A clear has no modification clock to replay. A producer
                // that was already vacant when bound did not clear this link.
                const auto producer = link.producer_view();
                if (!producer.valid()) { return; }
                const bool cleared = route.had_value && producer.tracking().cleared_at(now);
                // A shrink can leave the list vacant. Its public clock then
                // hides the structural edit, even though the raw clock advanced.
                const bool vacant_resize = producer.schema()->is_unbounded_tsl() &&
                    producer.tracking().last_modified_time == now && !producer.has_current_value() &&
                    (route.producer_time != now || route.had_value);
                if (cleared || vacant_resize || (producer.modified(now) && link.tracking.last_modified_time != now))
                {
                    link.state_.notify(now);
                }
            };

            // A relay in the same tail can still be stopped when its follower
            // returns. Restore the live part of the chain producer first so
            // temporary vacancy cannot publish a withdrawal. MAX_DT excludes
            // positions still outside the new extent, even in this window.
            std::vector<TSDataView> pending;
            visit_live_links(root, [&](const TSDataView &view, TSInputTargetLinkStorage &link) {
                auto current = view.borrowed_ref();
                auto *cursor = &link;
                while (mode == TSLRegrowth::Keep && cursor->state_.retained_route && !cursor->bound())
                {
                    const auto it = routes_.find(cursor);
                    if (it == routes_.end() || !it->second.target.has_output()) { break; }
                    auto target = it->second.target.target_output().data_view();
                    auto *relay = mutable_target_link_storage(target);
                    if (!relay || !relay->state_.retained_route || !routes_.contains(relay) ||
                        !ts_data_enclosing_slots_alive(target, MAX_DT)) { break; }
                    if (pending.size() >= routes_.size()) { throw std::logic_error("Retained forwarding cycle"); }
                    pending.push_back(std::move(current));
                    current = std::move(target);
                    cursor = relay;
                }
                restore(current, *cursor);
                while (!pending.empty())
                {
                    const auto &follower = pending.back();
                    restore(follower, *mutable_target_link_storage(follower));
                    pending.pop_back();
                }
            });
        }

        DynamicStorageMetrics RetainedBindings::dynamic_storage_metrics() const noexcept
        {
            const auto bytes = routes_.size() * sizeof(decltype(routes_)::value_type);
            return {.live_bytes = bytes, .reserved_bytes = bytes +
                (routes_.bucket_count() > 1 ? routes_.bucket_count() * sizeof(void *) : 0)};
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
