#include <hgraph/runtime/global_state.h>

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/any_ops.h>
#include <hgraph/types/value/mutable_container_ops.h>

#include <atomic>
#include <mutex>
#include <string>
#include <type_traits>
#include <vector>

namespace hgraph
{
    namespace
    {
        static_assert(std::is_trivially_copyable_v<ValueTypeRef>);
        static_assert(std::atomic<ValueTypeRef>::is_always_lock_free);

        // The active C++ authoring context: one process-wide slot, never a
        // thread-local (the build is single-threaded; bridges hand the state
        // to the Wiring directly and never touch this).
        GlobalContext *active_global_context = nullptr;

        // Canonical binding for the GlobalState backing: a mutable Map<string,
        // Any>. One shared, lock-free atomic cache (no thread-local: ruling
        // 2026-09-05): readers take one acquire load and stay off the registry
        // mutexes; ``clear_global_state_binding()`` clears it on test-only
        // registry resets before ``TypeRecordRegistry`` releases the record.
        std::atomic<ValueTypeRef> &global_state_binding_cache() noexcept
        {
            static std::atomic<ValueTypeRef> cache{ValueTypeRef{}};
            return cache;
        }

        ValueTypeRef global_state_binding()
        {
            auto &cache = global_state_binding_cache();
            if (const ValueTypeRef cached = cache.load(std::memory_order_acquire); cached.bound())
            {
                return cached;
            }

            auto       &registry = TypeRegistry::instance();
            const auto *str_meta = registry.register_scalar<std::string>("str");
            const auto *any_meta = registry.any();
            const auto *schema   = registry.mutable_map(str_meta, any_meta);
            const auto  binding  = ValuePlanFactory::instance().type_for(schema);
            if (!binding) { throw std::logic_error("GlobalState: no binding for Map<string, Any>"); }

            ValueTypeRef expected{};
            if (!cache.compare_exchange_strong(expected, binding, std::memory_order_acq_rel, std::memory_order_acquire) &&
                expected.bound())
            {
                return expected;
            }
            return binding;
        }
        struct LiveGlobalStateRegistry
        {
            std::mutex   mutex{};
            GlobalState *head{nullptr};
            bool         alive{true};

            ~LiveGlobalStateRegistry() noexcept { alive = false; }
        };

        LiveGlobalStateRegistry &live_state_registry() noexcept
        {
            static LiveGlobalStateRegistry registry{};
            return registry;
        }
    }  // namespace

    void clear_global_state_binding() noexcept
    {
        global_state_binding_cache().store(ValueTypeRef{}, std::memory_order_release);
    }

    void clear_live_global_states() noexcept
    {
        auto &registry = live_state_registry();
        if (!registry.alive) { return; }
        // Destroy moved-out maps outside the mutex so any Python __del__ or
        // custom destructor that touches GlobalState cannot deadlock.
        while (true)
        {
            std::vector<Value> to_destroy;
            {
                std::lock_guard lock(registry.mutex);
                for (GlobalState *gs = registry.head; gs != nullptr; gs = gs->live_next_)
                {
                    if (gs->map_.has_value()) { to_destroy.push_back(std::move(gs->map_)); }
                    gs->prepared_.clear();
                    gs->absent_ = 0;
                }
            }
            if (to_destroy.empty()) { break; }
            to_destroy.clear();
        }
    }

    void reseed_live_global_states() noexcept
    {
        auto &registry = live_state_registry();
        if (!registry.alive) { return; }
        bool any_live = false;
        {
            std::lock_guard lock(registry.mutex);
            any_live = registry.head != nullptr;
        }
        if (!any_live) { return; }
        try
        {
            const ValueTypeRef binding = global_state_binding();
            std::lock_guard    lock(registry.mutex);
            for (GlobalState *gs = registry.head; gs != nullptr; gs = gs->live_next_)
            {
                if (!gs->map_.has_value()) { gs->map_ = Value{binding}; }
            }
        }
        catch (const std::exception &)
        {
            // Registry reset is noexcept; leave cleared GlobalStates empty if
            // re-seeding cannot allocate.
        }
    }

    void GlobalState::register_live() noexcept
    {
        auto &registry = live_state_registry();
        if (!registry.alive) { return; }
        std::lock_guard lock(registry.mutex);
        live_prev_ = nullptr;
        live_next_ = registry.head;
        if (registry.head != nullptr) { registry.head->live_prev_ = this; }
        registry.head = this;
    }

    void GlobalState::unregister_live() noexcept
    {
        auto &registry = live_state_registry();
        if (!registry.alive) { return; }
        std::lock_guard lock(registry.mutex);
        if (live_prev_ != nullptr) { live_prev_->live_next_ = live_next_; }
        else if (registry.head == this) { registry.head = live_next_; }
        if (live_next_ != nullptr) { live_next_->live_prev_ = live_prev_; }
        live_prev_ = nullptr;
        live_next_ = nullptr;
    }

    GlobalState::GlobalState() : map_{global_state_binding()} { register_live(); }

    GlobalState::GlobalState(const GlobalState &other)
        : map_{other.map_}, prepared_{other.prepared_}, absent_{other.absent_}
    {
        register_live();
    }

    GlobalState &GlobalState::operator=(const GlobalState &other)
    {
        if (this != &other)
        {
            map_      = other.map_;
            prepared_ = other.prepared_;
            absent_   = other.absent_;
        }
        return *this;
    }

    GlobalState::GlobalState(GlobalState &&other) noexcept
        : map_{std::move(other.map_)}, prepared_{std::move(other.prepared_)}, absent_{other.absent_}
    {
        other.absent_ = 0;
        register_live();
    }

    GlobalState &GlobalState::operator=(GlobalState &&other) noexcept
    {
        if (this != &other)
        {
            map_          = std::move(other.map_);
            prepared_     = std::move(other.prepared_);
            absent_       = other.absent_;
            other.absent_ = 0;
        }
        return *this;
    }

    GlobalState::~GlobalState() { unregister_live(); }

    PreparedGlobalEntry GlobalStateView::prepare(std::string_view key, ValueTypeRef binding) const
    {
        observe(key);
        if (prepared_ == nullptr || absent_ == nullptr || !binding) {
            throw std::logic_error("global-state preparation requires an owning store and a concrete binding");
        }
        const std::string name{key};
        const auto found = prepared_->find(name);
        if (found != prepared_->end() && found->second.schema() != binding.schema()) {
            throw std::invalid_argument("global-state type conflict for '" + name + "'");
        }
        if (found != prepared_->end() && found->second != binding) {
            throw std::invalid_argument("global-state storage binding conflict for '" + name + "'");
        }
        const auto seed = get(key);
        if (seed.has_value() && seed.schema() != binding.schema()) {
            throw std::invalid_argument("global-state seed type conflict for '" + name + "'");
        }
        // The map's ValueSlotStore gives Any cells non-moving storage. The Any
        // representation is one Value owner; retaining its cell avoids both
        // keyed lookup and type dispatch during node hooks.
        const Value key_value{name};
        auto box = map_->as_map().begin_mutation().value(key_value.view()).as_mutable_any();
        auto *cell = static_cast<Value *>(box.mutable_data());
        if (found == prepared_->end()) {
            Value retained = seed.has_value() ? Value{binding, seed} : Value::typed_null(binding);
            prepared_->emplace(name, binding);
            *cell = std::move(retained);
            if (!cell->has_value()) { ++*absent_; }
        }
        return PreparedGlobalEntry{*cell, binding, name, *absent_};
    }

    bool GlobalStateView::is_prepared(std::string_view key) const
    {
        observe_aggregate();
        return prepared_ != nullptr && prepared_->contains(std::string{key});
    }

    ValueView PreparedGlobalEntry::get() const
    {
        if (value_ == nullptr || !value_->has_value()) {
            throw std::runtime_error("missing global-state value for '" + key_ + "'");
        }
        return value_->view();
    }

    void PreparedGlobalEntry::set(const ValueView &value) const
    {
        if (value_ == nullptr) { throw std::logic_error("unprepared global-state entry"); }
        // An absent view carries no payload: retaining it would publish a
        // default-constructed value under the entry's key. Reject it and leave
        // the cell, and the absence count, unchanged.
        if (!value.has_value()) {
            throw std::invalid_argument("absent value for prepared global-state entry '" + key_ + "'");
        }
        Value      retained{binding_, value};
        const bool was_absent = !value_->has_value();
        *value_               = std::move(retained);
        if (was_absent) { --*absent_; }
    }

    std::size_t GlobalStateView::size() const
    {
        observe_aggregate();
        return map_->as_map().size() - (absent_ != nullptr ? *absent_ : 0);
    }

    bool GlobalStateView::contains(std::string_view key) const
    {
        observe(key);
        const Value key_value{std::string{key}};
        if (prepared_ != nullptr && prepared_->contains(std::string{key})) { return get(key).has_value(); }
        return map_->as_map().contains(key_value.view());
    }

    ValueView GlobalStateView::get(std::string_view key) const
    {
        observe(key);
        const Value key_value{std::string{key}};
        if (!map_->as_map().contains(key_value.view())) { return ValueView{}; }
        // The GlobalState is by definition a mutable store, so a read honours the
        // stored value's own mutability: a value boxed as mutable (e.g. a mutable
        // List/Map) comes back as a writable view that can be mutated in place; an
        // immutable value comes back read-only (its ops refuse begin_mutation).
        // Routed through the mutable map accessor; the key is present, so no entry
        // is created.
        return map_->as_map().begin_mutation().value(key_value.view()).as_any().get();
    }

    void GlobalStateView::set(std::string_view key, const ValueView &value) const
    {
        observe(key);
        if (prepared_ != nullptr) {
            const auto bound = prepared_->find(std::string{key});
            if (bound != prepared_->end()) {
                if (bound->second.schema() != value.schema()) {
                    throw std::invalid_argument("global-state type conflict for '" + std::string{key} + "'");
                }
                prepare(key, bound->second).set(value);
                return;
            }
        }
        const Value key_value{std::string{key}};
        // Get (creating an empty Any if needed) the value slot and assign the
        // boxed value in place — a single copy of ``value``, no temporary Any.
        map_->as_map().begin_mutation().value(key_value.view()).as_mutable_any().set(value);
    }

    void GlobalStateView::set(std::string_view key, const Value &value) const { set(key, value.view()); }

    void GlobalStateView::set(std::string_view key, Value &&value) const
    {
        observe(key);
        if (prepared_ != nullptr && prepared_->contains(std::string{key})) {
            set(key, value.view());
            return;
        }
        const Value key_value{std::string{key}};
        map_->as_map().begin_mutation().value(key_value.view()).as_mutable_any().set(std::move(value));
    }

    bool GlobalStateView::erase(std::string_view key) const
    {
        observe(key);
        if (prepared_ != nullptr && prepared_->contains(std::string{key})) {
            throw std::logic_error("cannot erase prepared global-state entry '" + std::string{key} + "'");
        }
        const Value key_value{std::string{key}};
        return map_->as_map().begin_mutation().remove(key_value.view());
    }

    void GlobalStateView::copy_from(const GlobalStateView &other) const
    {
        observe_aggregate();
        if (prepared_ != nullptr && !prepared_->empty()) {
            throw std::logic_error("cannot replace prepared global-state storage");
        }
        Value copied{other.as_value()};
        if (other.prepared_ != nullptr) {
            for (const auto &[key, binding] : *other.prepared_) {
                static_cast<void>(binding);
                if (!other.get(key).has_value()) {
                    const Value key_value{key};
                    copied.as_map().begin_mutation().remove(key_value.view());
                }
            }
        }
        *map_ = std::move(copied);
        if (absent_ != nullptr) { *absent_ = 0; }
    }

    GlobalContext::GlobalContext()
        : state_(&owned_state_)
    {
        activate();
    }

    GlobalContext::GlobalContext(GlobalState &state)
        : state_(&state)
    {
        activate();
    }

    GlobalContext::~GlobalContext()
    {
        // Detach the binding handed to every wiring, child and prepared
        // execution seeded from this context: none may outlive the state.
        if (seed_) { seed_->detach(); }
        if (active_global_context == this) { active_global_context = nullptr; }
    }

    void GlobalContext::activate()
    {
        if (active_global_context != nullptr)
        {
            throw std::logic_error("GlobalContext does not support nested activation");
        }
        seed_                 = std::make_shared<GlobalSeedBinding>(state_);
        active_global_context = this;
    }

    GlobalContext *GlobalContext::active() noexcept { return active_global_context; }

    GlobalState *GlobalContext::active_state() noexcept
    {
        return active_global_context != nullptr ? &active_global_context->state() : nullptr;
    }


}  // namespace hgraph
