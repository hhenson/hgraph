#ifndef HGRAPH_CPP_TS_INPUT_TARGET_LINK_H
#define HGRAPH_CPP_TS_INPUT_TARGET_LINK_H

#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/time_series/ts_output/base_view.h>
#include <hgraph/types/time_series/ts_input/resolved_observation.h>
#include <hgraph/types/time_series/ts_input/target_link_structural_state.h>
#include <hgraph/types/utils/small_dense_ptr_map.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <vector>
#include <unordered_map>

namespace hgraph::detail
{
    enum class TSInputObservationKind : std::uint8_t
    {
        Value,
        Structural,
        Key,
    };

    struct TSInputTargetLinkState;
    struct TSInputTargetLinkStorage;
    struct TSInputTargetLinkStructuralStorage;
    struct TSInputTargetLinkForwardingStorage;

    struct TSInputTargetActiveNode;
    struct TSInputTargetEntryIndex;
    struct TSInputTargetEntryIndexDelete
    {
        void operator()(TSInputTargetEntryIndex *index) const noexcept;
    };
    struct TSInputTargetObservedIndex;
    struct TSInputTargetObservedIndexDelete
    {
        void operator()(TSInputTargetObservedIndex *index) const noexcept;
    };

    /** What a list cut keeps of a forwarding link that it stopped. */
    struct TSInputTargetRetainedRoute;
    struct TSInputTargetRetainedRouteDelete
    {
        void operator()(TSInputTargetRetainedRoute *route) const noexcept;
    };

    /**
     * An active dictionary path's subscription to its own key, held for as
     * long as the path is active. A producer notifies its observers once per
     * cycle, and a released slot invalidates its element part way through a
     * cycle, so only the key's own notification reliably reports the key
     * arriving (hgraph#2115).
     */
    struct TSInputTargetKeyWatch final : Notifiable
    {
        TSInputTargetKeyWatch(TSInputTargetLinkState &state_, TSInputTargetActiveNode &node_, Value key_)
            : state(&state_), node(&node_), key(std::move(key_))
        {
        }
        TSInputTargetKeyWatch(const TSInputTargetKeyWatch &) = delete;
        TSInputTargetKeyWatch &operator=(const TSInputTargetKeyWatch &) = delete;
        ~TSInputTargetKeyWatch() noexcept override;
        void notify(DateTime modified_time) override;
        void source_invalidated(const TSDataTracking *) noexcept override;

        TSInputTargetLinkState  *state;
        TSInputTargetActiveNode *node;
        Value                    key;
        /** The key set subscribed to; unbound once the source is gone. */
        TSOutputHandle key_set{};
    };

    /**
     * The registration of an input's active paths with a forwarding link they
     * cross below the root. Such a link moves without the input's own link
     * moving, so it reports the move here, and the paths below ``node`` are
     * projected again (hgraph#2264).
     */
    struct TSInputTargetLinkWatch final : TSInputTargetEndpointFollower
    {
        TSInputTargetLinkWatch(TSInputTargetLinkState &state_, TSInputTargetActiveNode &node_,
                               TSInputTargetLinkStorage &link);
        TSInputTargetLinkWatch(const TSInputTargetLinkWatch &) = delete;
        TSInputTargetLinkWatch &operator=(const TSInputTargetLinkWatch &) = delete;
        ~TSInputTargetLinkWatch() noexcept override;
        void producer_changed(TSInputTargetLinkProducerMove &move) override;
        void endpoint_expired() noexcept override;
        void endpoint_relocated(const TSInputTargetLinkStorage &previous,
                                TSInputTargetLinkStorage &endpoint) noexcept override;

        TSInputTargetLinkState   *state;
        TSInputTargetActiveNode  *node;
        TSInputTargetLinkStorage *followed;
    };

    /**
     * A path's own registration, used when the link's shared scheduling
     * notifier is already registered where the path wants to observe. A path
     * followed by slot (a NaN key) and one followed by key can meet on one
     * element after a retarget, and each must be removable without silencing
     * the other. It forwards to the shared notifier.
     */
    struct TSInputTargetPathObserver final : Notifiable
    {
        explicit TSInputTargetPathObserver(TSInputTargetLinkState &state_) noexcept : state(&state_) {}
        TSInputTargetPathObserver(const TSInputTargetPathObserver &) = delete;
        TSInputTargetPathObserver &operator=(const TSInputTargetPathObserver &) = delete;
        void notify(DateTime modified_time) override;
        void source_invalidated(const TSDataTracking *source) noexcept override;

        TSInputTargetLinkState *state;
    };

    /**
     * Non-pruning invariant (RFC 0008 stage 5): an active-trie node, once
     * created, lives until its owning ``TSInputTargetLinkStorage`` is
     * destroyed or assigned over. Deactivation (``make_passive``) resets
     * ``observed`` in place but keeps the node; storage move-construction
     * repoints the tree without relocating nodes. Prepared input slots hold
     * non-owning pointers into this trie and rely on that stability; they and
     * ``resolved_target_at_path`` share one per-use trust check,
     * ``trusts_observed``.
     */
    struct TSInputTargetActiveNode
    {
        TSInputTargetActiveNode *parent{nullptr};
        std::size_t              slot{0};
        bool locally_active{false};
        TSInputObservationKind observation_kind{TSInputObservationKind::Value};
        /** True only when this node has its own observer entry, registered as
            ``scheduling_notifier`` or, once one has been needed, as
            ``own_observer``. Value observation at the exact target root is
            coalesced through the target-link state observer instead. */
        bool scheduling_subscribed{false};
        static constexpr std::size_t no_awaiting_extent = std::numeric_limits<std::size_t>::max();
        /** True when this node itself is an active path waiting for a list to grow. */
        bool awaiting_leaf{false};
        /** This branch contains an active path waiting for a list to grow
            (``awaiting_leaf || awaiting_child_count != 0``). */
        bool awaiting_position{false};
        /** A prepared reference route holds this node, so it keeps its key. */
        mutable bool held_by_route{false};
        /** Number of direct children with ``awaiting_position == true``. */
        std::size_t awaiting_child_count{0};
        /** Root growing-list extent at which ``awaiting_position`` was last
            checked, or ``no_awaiting_extent`` when a recheck is due or a
            nested growing list is waiting. */
        std::size_t awaiting_extent{no_awaiting_extent};
        TSOutputHandle observed{};
        Value key{};
        /**
         * The dictionary key this node denotes when its parent is a TSD
         * (hgraph#2115), empty for every other parent. A dictionary slot is
         * only an ordinal within one producer, so the key is the identity of
         * the path: ``target_child_at_node`` resolves it against whichever
         * producer is bound, and ``slot`` is only the key under which the
         * parent's ``children`` map owns the node (the slot it was created at,
         * or a synthetic key above any slot for an extra node of the same
         * slot). A node nothing can still mean (``reusable_child``) is
         * relabelled for another key, so retention follows the producer's
         * width and the active and routed paths, not the keys ever read.
         */
        Value entry_key{};
        /**
         * Marks the ``children`` key, and so ``slot``, of a TSD child that is
         * identified by its slot. A key unequal to itself (NaN) is never found
         * again, so it cannot identify a path; the mark keeps its node apart
         * from the keyed children.
         */
        static constexpr std::size_t by_slot = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 2);
        /** Extra nodes this (TSD) node owns under synthetic ``children`` keys. */
        std::size_t extra_children{0};
        /** Held while this keyed node, or a descendant, is active. */
        std::unique_ptr<TSInputTargetKeyWatch> key_watch{};
        /** Number of active paths strictly below this node, so passivation
            can retire the last crossing watch without scanning siblings. */
        std::size_t active_descendants{0};
        /** Set while an active path crosses the forwarding link this node reads. */
        std::unique_ptr<TSInputTargetLinkWatch> link_watch{};
        /** Registered in place of ``scheduling_notifier`` by a node that found
            the notifier already registered; kept with the node from then on. */
        std::unique_ptr<TSInputTargetPathObserver> own_observer{};
        /** Key index of this (TSD) node's keyed children. */
        std::unique_ptr<TSInputTargetEntryIndex, TSInputTargetEntryIndexDelete> entry_index{};
        /**
         * Resolved facts of ``observed`` (RFC 0008 stage 6), recomputed by
         * ``refresh_resolved`` at every write of ``observed`` and cleared
         * with it, so they share its in-place validity contract exactly.
         * ``tracking`` points at the observed output's tracking record;
         * ``native_value`` / ``value_ops`` describe its value memory when the
         * output is a direct native atomic (otherwise null); ``walk_free``
         * says no target-link hop and no dynamic container (TSD, dynamic
         * TSL, window) lies between the observed data and its root, so the
         * per-read liveness walk has a known answer. A from-REF or forwarding
         * target (a link hop) is never walk-free and never native, which
         * keeps those reads on the resolving path.
         */
        ResolvedObservation resolved{};
        SmallDensePtrMap<std::size_t, TSInputTargetActiveNode> children{};

        /** True when a read may use ``observed`` in place of resolving the path. */
        [[nodiscard]] bool trusts_observed() const noexcept
        {
            return locally_active && observation_kind == TSInputObservationKind::Value && observed.bound();
        }
        [[nodiscard]] TSInputTargetActiveNode *child_at(std::size_t slot_index) const noexcept;
        [[nodiscard]] bool has_any_active() const noexcept;
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;
        TSInputTargetActiveNode &ensure_child(std::size_t slot_index);
        void clear_observed() noexcept;
        /** Recompute ``resolved`` from ``observed`` (cleared when unbound). */
        void refresh_resolved() noexcept;
    };

    struct TSInputTargetLinkState final : Notifiable
    {
        struct SchedulingNotifier final : Notifiable
        {
            explicit SchedulingNotifier(TSInputTargetLinkState &state) noexcept : state_(&state) {}
            void set_target(Notifiable *target_) noexcept;
            [[nodiscard]] Notifiable *target() const noexcept;
            void notify(DateTime modified_time) override;
            /** A path observed through this notifier lost its source: the
                observer entry is already gone, so clear that path's handles. */
            void source_invalidated(const TSDataTracking *source) noexcept override;

          private:
            TSInputTargetLinkState *state_{nullptr};
            Notifiable             *target_{nullptr};
        };

        explicit TSInputTargetLinkState(TSInputTargetLinkStorage &owner) noexcept;
        TSInputTargetLinkState(const TSInputTargetLinkState &) = delete;
        TSInputTargetLinkState &operator=(const TSInputTargetLinkState &) = delete;
        ~TSInputTargetLinkState() noexcept;

        void move_from(TSInputTargetLinkState &other) noexcept;
        void notify(DateTime modified_time) override;
        void source_invalidated(const TSDataTracking *source) noexcept override;
        [[nodiscard]] TSInputTargetActiveNode *active_root() const noexcept;
        [[nodiscard]] TSInputTargetActiveNode &ensure_active_root();
        /** The watched key of the path ``node`` joined or left the dictionary. */
        void key_modified(TSInputTargetActiveNode &node, DateTime modified_time);
        /** The forwarding link ``node`` reads changed its producer. */
        void interior_link_moved(TSInputTargetActiveNode &node, DateTime modified_time);
        /** The forwarding link ``node`` reads ended. */
        void interior_link_expired(TSInputTargetActiveNode &node) noexcept;
        /** The watched dictionary of ``node`` was destroyed. */
        void key_source_invalidated(TSInputTargetActiveNode &node) noexcept;
        void clear_active_observed() noexcept;
        /** Forget the observed / resolved handles of every active path
            observing ``source`` (which has already detached its observers);
            paths observing other sources keep theirs. */
        void clear_active_observed(const TSDataTracking *source) noexcept;
        void unsubscribe_active_tree() noexcept;
        [[nodiscard]] const TSOutputHandle &producer() const noexcept;
        [[nodiscard]] TSOutputHandle tracking_source() const;
        void refresh_tracking_subscription();
        void unsubscribe_tracking();
        /** Whether the producer subscription may narrow to the root's own
            structural or keyed observation. A real non-peered collection
            parent needs every child change to maintain its aggregate delta,
            so a link under one keeps observing the whole producer; a node's
            argument bundle is a scheduling container and does not. */
        [[nodiscard]] bool may_narrow_tracking() const noexcept;

        TSInputTargetLinkStorage *owner{nullptr};
        TSOutputHandle target{};
        /** Recorded with ``target`` on every bind / rebind: the bound output
            can retarget without this link rebinding (a REF output, or an
            output itself reached through a target link). RFC 0036. */
        bool target_is_reference{false};
        /** A running bind can precede the producer's first publication.
            Only a wiring bind still needs an initial sample. */
        bool sampled_binding{false};
        // A structural-only reader of a stable collection needs membership
        // and lifetime notifications, not every value tick in the collection.
        bool tracks_structure{false};
        bool tracks_key{false};
        // A route change can stamp the link at the producer's edit time.
        // Only a notification on this subscription witnesses the edit.
        bool producer_notified{false};
        // A list cut stopped this route without replacing its position.
        // Replacement cancels revival even if the link storage is reused.
        std::unique_ptr<TSInputTargetRetainedRoute, TSInputTargetRetainedRouteDelete> retained_route{};
        /** Observing nodes by tracking record. Built at the first source
            invalidation, so n invalidations cost n lookups rather than n trie
            walks; entries are checked on use. */
        std::unique_ptr<TSInputTargetObservedIndex, TSInputTargetObservedIndexDelete> observed_index{};
        /** Record that ``node`` now observes ``node.resolved.tracking``. */
        void note_observed(TSInputTargetActiveNode &node) noexcept;
        // True when a nested writer uses the target as its output storage.
        bool writes_parent_output{false};
        SchedulingNotifier  scheduling_notifier;
        std::unique_ptr<TSInputTargetActiveNode> active_root_node{};
    };

    /** A position's data after and before the cycle in which a link above it,
        or its own, re-pointed (TS-15). ``prior`` is absent when the input did
        not show the position before the cycle. */
    struct SampledMove
    {
        TSDataView current{};
        TSDataView prior{};
        DateTime   time{MIN_DT};
    };

    struct TSInputTargetLinkStorage
    {
        TSInputTargetLinkStorage() noexcept;
        TSInputTargetLinkStorage(const TSInputTargetLinkStorage &other);
        TSInputTargetLinkStorage &operator=(const TSInputTargetLinkStorage &other);
        TSInputTargetLinkStorage(TSInputTargetLinkStorage &&other) noexcept;
        TSInputTargetLinkStorage &operator=(TSInputTargetLinkStorage &&other) noexcept;
        ~TSInputTargetLinkStorage() noexcept;

        [[nodiscard]] bool bound() const noexcept;
        /** Cache a route for immutable declared binding metadata. Repeated
            binds compare only producer identity; adapter creation is owned
            by the producer and occurs when that producer changes. */
        [[nodiscard]] TSOutputView declared_source_view(
            const TSOutputView &source, const TSValueTypeMetaData &declared_schema,
            const TSValueTypeMetaData &consumer_schema) const;
        void clear_declared_source_view() const noexcept;
        /** Diagnostic: whether the cached declared view is the bound route,
            the only state in which the cache answers (hgraph#2061). */
        [[nodiscard]] bool declared_source_view_adopted() const noexcept;
        /** The endpoint this link follows moved from ``from`` to ``to`` (a
            slot-store relocation or a move assignment). Re-point both the
            followed back-pointer and the bound route, whose TSData moved by
            the same distance as its link storage (hgraph#2060). */
        void follow_moved_endpoint(const TSInputTargetLinkStorage &from,
                                   TSInputTargetLinkStorage &to) noexcept;
        /** The bind-time record: true while bound to an output that can
            retarget without this link rebinding (RFC 0036). */
        [[nodiscard]] bool bound_target_is_reference() const noexcept;
        void bind(const TSValueTypeMetaData &schema, const TSOutputView &output,
                  bool quiet_replay = true);
        void bind_current_value(const TSValueTypeMetaData &schema, const TSOutputView &output,
                                DateTime modified_time);
        /** Returns false when a keyed sampled bind is redundant or cancels a move. */
        bool bind_sampled(const TSValueTypeMetaData &schema, const TSOutputView &output,
                          DateTime modified_time);
        /** Sample a keyed link's current producer again at ``modified_time``: every key
            reads as added, none as removed. Returns false when the link is not
            keyed or its producer is not valid. The producer does not move
            (P6), so nothing else changes. */
        bool resample_current(DateTime modified_time);
        /** Sample at ``when``, as ``resample_current`` does, only the active
            links below this one whose node ``selected`` accepts. This link and
            the others are untouched. Returns whether it refused an active one. */
        bool resample_followers(DateTime when, bool (*selected)(const NodeView &, DateTime), DateTime now);
        /** Quiet import of an owner-reconstructed alias into a fresh link. */
        void restore_binding(const TSValueTypeMetaData &schema, const TSOutputView &output,
                             DateTime modified_time, DateTime key_set_time,
                             bool sampled_binding = false);
        [[nodiscard]] DateTime checkpoint_key_set_time() const;
        void unbind(DateTime evaluation_time = MIN_DT);
        void unbind_structural(DateTime modified_time, bool sampled_input = false);
        void unbind_noexcept() noexcept;
        /** Whether a list cut stopped this link and its position has not
            been replaced or bound since. */
        [[nodiscard]] bool stopped_route() const noexcept;
        /** Tell the followers that this link leaves the producer it showed. */
        void tell_producer_left(bool withdrawn);
        /** Tell them that this stopped link lost its way to the producer while
            it was cut. ``followed``: some were kept and still show it. */
        void tell_detached(bool followed);
        /** Called before a sampled change at ``time`` drops the producer. */
        void tell_withdrawal(DateTime time);
        /** Forget the route: the position was replaced, or, with
            ``source_ended``, the endpoint that it followed has ended. Followers
            that were kept while this link was stopped leave it at ``now``.
            Returns whether a value was withdrawn. */
        bool discard_retained_route(DateTime now, bool source_ended = false);
        /** Publish the withdrawal of a value whose source has since ended. */
        void record_lost_value(DateTime now);
        /** ``shown`` is what a relay that is itself still stopped showed. */
        void resume_retained_route(const TSValueTypeMetaData &schema, const TSOutputView &output,
                                   const TSOutputHandle *shown = nullptr);
        /** ``lost_value``: the link showed a value whose producer has ended,
            or was cleared, so the prior producer does not witness the withdrawal. */
        void resume_moved_route(const TSValueTypeMetaData &schema, const TSOutputView &relay, DateTime now,
                                const TSOutputHandle *shown = nullptr, bool lost_value = false);
        /** Note in ``route`` the producer's key-set edits of this cycle that precede the cut. */
        void retain_seen_keys(TSInputTargetRetainedRoute &route, DateTime now) const;
        /** Publish the key-set edits that the producer made while this link was stopped. */
        void replay_key_set_edit(TSInputTargetRetainedRoute &route, DateTime now);
        /** Unbind a link whose graph stops at ``time``. What it showed stays on
            record for the rest of that cycle, so a consumer that moved away
            from it reports its change against that. */
        void retire(DateTime time) noexcept;
        void expire_followers() noexcept;
        void source_invalidated(const TSDataTracking *source) noexcept;
        void record_target_modified(DateTime modified_time);
        void record_target_withdrawal(DateTime modified_time);
        void sync_target_modified_quiet(DateTime modified_time);
        [[nodiscard]] const TSDataTracking &key_set_tracking() const;
        [[nodiscard]] TSDataTracking &mutable_key_set_tracking();
        void record_key_set_modified(DateTime modified_time);
        void sync_key_set_clock_from_target(DateTime target_key_set_time, DateTime modified_time);
        void key_set_source_invalidated(const TSDataTracking *source) noexcept;
        [[nodiscard]] TSInputTargetActiveNode &root_node();
        /** A keyed child of ``owner`` that may take a new key, or null. */
        [[nodiscard]] TSInputTargetActiveNode *reusable_child(TSInputTargetActiveNode &owner,
                                                              std::size_t slot) const;
        [[nodiscard]] TSInputTargetActiveNode &child_node(TSInputTargetActiveNode *parent, std::size_t slot,
                                                          const ValueView *entry_key = nullptr);
        void make_active(TSInputTargetActiveNode *node, const TSDataView &observed,
                         TSInputObservationKind observation_kind, Notifiable *target_notifier);
        void make_key_active(TSInputTargetActiveNode *node, const TSDataView &observed,
                             const ValueView &key, Notifiable *target_notifier);
        void make_passive(TSInputTargetActiveNode *node);
        [[nodiscard]] bool active(const TSInputTargetActiveNode *node) const noexcept;
        [[nodiscard]] TSOutputHandle target_output_at_path(const TSValueTypeMetaData &schema,
                                                           const TSInputTargetActiveNode *node,
                                                           bool *missing_position = nullptr,
                                                           bool *missing_nested_position = nullptr,
                                                           TSInputTargetLinkState *watcher = nullptr) const;
        [[nodiscard]] TSOutputHandle resolved_target_at_path(
            const TSValueTypeMetaData &schema,
            const TSInputTargetActiveNode *node) const;
        void resubscribe_active_target(const TSValueTypeMetaData &schema);
        void unsubscribe_active_target() noexcept;
        void add_slot_observer(SlotObserver *observer);
        void remove_slot_observer(SlotObserver *observer);

        [[nodiscard]] TSDataView target_view() const noexcept;
        [[nodiscard]] HGRAPH_EXPORT const TSOutputHandle &producer_output() const noexcept;
        [[nodiscard]] TSDataView producer_view() const noexcept;
        [[nodiscard]] HGRAPH_EXPORT bool tracks_keyed_producer() const noexcept;
        /** Whether this link records a producer and its followers (P1): the
            keyed structural kinds and the non-keyed forwarding kinds. */
        [[nodiscard]] HGRAPH_EXPORT bool tracks_producer() const noexcept;
        /** The passive ops table selected for this storage. */
        [[nodiscard]] const TSInputTargetLinkStructuralOps &structural_ops() const noexcept;
        [[nodiscard]] const TSOutputHandle &previous_target_output() const noexcept;
        [[nodiscard]] TSDataView previous_target_view() const noexcept;
        [[nodiscard]] const TSOutputHandle &target_output() const noexcept;
        /**
         * True when a bind of ``output`` into a slot of ``schema`` would record
         * the target this link already holds. The source is adapted exactly as
         * ``bind`` adapts it, so a transparent ``REF`` source compares against
         * the referenced output the link actually followed (RFC 0036).
         *
         * Not ``noexcept``: the adaptation is the one ``bind`` performs, so an
         * unbindable source raises here instead of at the bind it replaces.
         * The graph's ordinary error handling sees the same exception it saw
         * when the caller went straight to ``bind``.
         */
        [[nodiscard]] bool bound_to(const TSValueTypeMetaData &schema,
                                    const TSOutputView &output) const;
        [[nodiscard]] bool structural_transition_active() const noexcept;
        [[nodiscard]] bool sampled_structural_transition() const noexcept;
        [[nodiscard]] DateTime structural_transition_time() const noexcept;
        [[nodiscard]] const TSInputTargetLinkState *state() const noexcept;
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;

        TSDataTracking tracking{};
        // Input sampling is distinct from source modification, including
        // when both happen at the same time on a fixed collection.
        DateTime last_sample_time{MIN_DT};
        TSInputTargetLinkState state_;

        struct SampledDeltaCache
        {
            DateTime time{MIN_DT};
            Value    delta{};
            /** Moves of the positions read below this link in one sampled
                cycle, by path node. The views' ranges read them, so each
                entry keeps its address until a later sampled cycle. */
            std::unordered_map<const TSInputTargetActiveNode *, SampledMove> moves{};
            DateTime                                                         moves_time{MIN_DT};
        };

        mutable std::unique_ptr<SampledDeltaCache> sampled_delta_{};

        void invalidate_sampled_delta() const noexcept
        {
            if (sampled_delta_ == nullptr) { return; }
            sampled_delta_->time = MIN_DT;
            sampled_delta_->delta = {};
        }

      private:
        friend struct TSInputTargetLinkStructuralStorage;
        friend struct TSInputTargetLinkForwardingStorage;

        explicit TSInputTargetLinkStorage(
            const TSInputTargetLinkStructuralOps &structural_ops) noexcept;
        TSInputTargetLinkStorage(const TSInputTargetLinkStorage &other,
                                 const TSInputTargetLinkStructuralOps &structural_ops);
        TSInputTargetLinkStorage(TSInputTargetLinkStorage &&other,
                                 const TSInputTargetLinkStructuralOps &structural_ops) noexcept;

        void set_structural_ops(const TSInputTargetLinkStructuralOps &structural_ops) noexcept;
        enum class BindMode { Replay, QuietReplay, Current, Sample, Resume, ResumeSample };
        bool bind_impl(const TSValueTypeMetaData &schema, const TSOutputView &output,
                       DateTime modified_time, BindMode mode, const TSOutputHandle *shown = nullptr,
                       bool lost_value = false);
        void detach_target(bool retain_structural_target, DateTime modified_time);
        bool sample_producer(DateTime modified_time);

        mutable const TSValueTypeMetaData *declared_schema_{nullptr};
        mutable TSOutputHandle declared_source_{};
        mutable TSOutputHandle declared_view_{};
        /** The bound route is the cached declared view. A view prepared while
            the link is bound elsewhere holds no lifetime until it is bound,
            so the cache answers only while this is set (hgraph#2061). */
        mutable bool declared_view_bound_{false};
        const TSInputTargetLinkStructuralOps *structural_ops_{&target_link_no_structural_ops()};
    };

    [[nodiscard]] HGRAPH_EXPORT const TSInputTargetLinkStorage *target_link_storage(const TSDataView &view) noexcept;
    /** The producer of a keyed link, projected to the supplied endpoint schema. */
    [[nodiscard]] HGRAPH_EXPORT TSOutputHandle keyed_link_producer(const TSDataView &view) noexcept;
    /** ``producer`` as the link endpoint ``view`` shows it: a set endpoint shows a dictionary's keys. */
    [[nodiscard]] TSOutputHandle project_link_producer(const TSValueTypeMetaData *schema, const TSOutputHandle &producer) noexcept;
    [[nodiscard]] TSInputTargetLinkStorage *mutable_target_link_storage(const TSDataView &view);
    /** Target-link trie/observer bytes reachable through an input-shaped TSData tree. */
    [[nodiscard]] DynamicStorageMetrics input_target_link_dynamic_storage_metrics(
        const TSDataView &view) noexcept;
    [[nodiscard]] const TSValueTypeMetaData *target_link_schema(const TSDataView &view) noexcept;

    [[nodiscard]] bool is_target_link_view(const TSDataView &view) noexcept;
    [[nodiscard]] bool target_link_bound(const TSDataView &view) noexcept;
    [[nodiscard]] TSDataView target_link_resolve(const TSDataView &view,
                                                 const TSInputTargetActiveNode *node) noexcept;
    [[nodiscard]] const TSValueTypeMetaData *target_path_schema(const TSDataView &target_link,
                                                                const TSInputTargetActiveNode *node) noexcept;
    /**
     * The child of ``parent`` (of schema ``parent_schema``) that ``node``
     * denotes on the producer in hand. A dictionary child resolves its key
     * (hgraph#2115); every other parent uses the node's position.
     */
    [[nodiscard]] TSDataView target_child_at_node(const TSValueTypeMetaData *parent_schema,
                                                  const TSDataView &parent,
                                                  const TSInputTargetActiveNode &node);
    /** The dictionary key ``node`` denotes on the producer in hand: its own,
        or for a path kept by slot whatever key that slot holds now. No value
        when the slot is vacant. */
    [[nodiscard]] ValueView target_key_at_node(const TSDataView &dictionary, const TSInputTargetActiveNode &node);
    /** The child of ``parent`` kept by slot at ``slot``, or null; creates nothing. */
    [[nodiscard]] TSInputTargetActiveNode *target_link_find_slot_node(const TSDataView &view,
                                                                      TSInputTargetActiveNode *parent,
                                                                      std::size_t slot) noexcept;
    /** The keyed child of ``parent`` for ``key``, or null; creates nothing. */
    [[nodiscard]] TSInputTargetActiveNode *target_link_find_child_node(const TSDataView &view,
                                                                     TSInputTargetActiveNode *parent,
                                                                     const ValueView &key) noexcept;

    [[nodiscard]] TSInputTargetActiveNode *target_link_child_node(const TSDataView &view,
                                                                  TSInputTargetActiveNode *parent,
                                                                  std::size_t slot,
                                                                  const ValueView *entry_key = nullptr);
    void bind_target_link(const TSDataView &view, const TSOutputView &output);
    bool resample_target_link(const TSDataView &view, DateTime modified_time);
    /** The same, forgetting any source the link moved from in this cycle. */
    bool sample_target_link_afresh(const TSDataView &view, DateTime modified_time);
    bool resample_target_link_followers(const TSDataView &view, DateTime when,
                                        bool (*selected)(const NodeView &, DateTime), DateTime now);
    bool bind_target_link_sampled(const TSDataView &view, const TSOutputView &output,
                                  DateTime modified_time);
    void unbind_target_link(const TSDataView &view, DateTime evaluation_time = MIN_DT);
    void make_target_link_active(const TSDataView &view,
                                 TSInputTargetActiveNode *node,
                                 const TSDataView &observed,
                                 TSInputObservationKind observation_kind,
                                 Notifiable *target_notifier);
    void make_target_link_passive(const TSDataView &view, TSInputTargetActiveNode *node);
    [[nodiscard]] bool target_link_active(const TSDataView &view,
                                          const TSInputTargetActiveNode *node) noexcept;
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_INPUT_TARGET_LINK_H
