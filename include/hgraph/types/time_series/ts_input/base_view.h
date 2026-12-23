#ifndef HGRAPH_CPP_ROOT_TS_INPUT_BASE_VIEW_H
#define HGRAPH_CPP_ROOT_TS_INPUT_BASE_VIEW_H

#include <hgraph/types/notifiable.h>
#include <hgraph/types/time_series/endpoint_owner.h>
#include <hgraph/types/time_series/ts_input/activity.h>
#include <hgraph/types/time_series/ts_input/resolved_observation.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <cstddef>
#include <memory>
#include <span>
#include <vector>

namespace hgraph
{
    class GraphView;
    class NodeView;
    class PreparedInputReferenceRoute;
    class TSInputView;

    namespace detail
    {
        struct SampledMove;
        struct TSInputChildProjection;
        struct TSInputTargetActiveNode;
        struct TSInputTargetLinkStorage;
        struct TSInputViewOps;
        /** Owner-internal binding helper. The declared schema is immutable
            for this input position over the child graph's lifetime. */
        [[nodiscard]] HGRAPH_EXPORT TSOutputView declared_source_view(
            TSInputView &target, TSOutputView source, const TSValueTypeMetaData *declared_schema);

        /**
         * A prepared canonical-slot route (RFC 0008 stage 5): the per-tick
         * cache that replaces the projection walk for a static node's input
         * slot. ``data`` is the slot's target-link storage (target slots) or
         * its owned input storage (non-target slots); ``route`` points at the
         * active-trie root, whose ``observed`` handle the runtime updates in
         * place. Non-owning throughout: acquired after input activation,
         * cleared before deactivation. Validity is re-checked per use with
         * the SAME trust condition as ``resolved_target_at_path`` —
         * locally active, value-kind observation, bound — because a runtime
         * ``make_structural_active()`` replaces the same node's handle with
         * a bound STRUCTURAL view (``bound()`` alone would expose the wrong
         * shape as the value route).
         */
        struct PreparedInputSlotRoute
        {
            TSDataStorageRef<>                     data{};
            const detail::TSInputTargetActiveNode *route{nullptr};
            // The owning input and its scheduling notifier (RFC 0008 stage
            // 6): fixed for the node's lifetime, captured with the route so a
            // ready slot is rebuilt without constructing the input root view
            // first.
            TSInput    *input{nullptr};
            Notifiable *notifier{nullptr};
            bool        target{false};

            [[nodiscard]] bool ready() const noexcept { return data.has_value(); }
        };
    }

    class TSInput;
    class TSInputView;
    class TSBInputView;
    class TSLInputView;
    class TSSInputView;
    class TSDInputView;
    class TSWInputView;

    /**
     * Input-side read/binding/activation view.
     *
     * A view can represent non-peered input TSData storage, a TargetLink
     * terminal, or a position inside a bound target output reached through a
     * TargetLink terminal.
     */
    class HGRAPH_CLASS_EXPORT TSInputView
    {
      public:
        TSInputView() noexcept;

        TSInputView(const TSInputView &) = delete;
        TSInputView &operator=(const TSInputView &) = delete;
        TSInputView(TSInputView &&) noexcept = default;
        TSInputView &operator=(TSInputView &&) noexcept = default;

        /** Explicitly recreate a transient cursor over the same input position. */
        [[nodiscard]] TSInputView borrowed_ref() const noexcept;
        /** Recreate the same input position for a different evaluation cycle. */
        [[nodiscard]] TSInputView borrowed_ref(DateTime evaluation_time) const noexcept;

        /** Evaluation time associated with delta/modified checks. */
        [[nodiscard]] DateTime evaluation_time() const noexcept;

        /** Consuming node that owns this input endpoint, if it is graph-attached. */
        [[nodiscard]] NodeView consumer_node() const;
        [[nodiscard]] GraphView consumer_graph() const;
        [[nodiscard]] TSEndpointOwnerPort owner_port() const noexcept;

        /** Canonical type record and schema for the input-side projection. */
        [[nodiscard]] TSInputTypeRef type_ref() const;
        [[nodiscard]] const TSValueTypeMetaData *schema() const noexcept;
        /** True when this input carries REF values rather than ordinary time-series values. */
        [[nodiscard]] bool is_reference() const noexcept
        {
            const auto *value_schema = schema();
            return value_schema != nullptr && value_schema->kind == TSTypeKind::REF;
        }
        /** Underlying TSData projection; empty for unbound peered terminals. */
        [[nodiscard]] const TSDataView &data_view() const noexcept;
        /** Erased input observation, retaining keyed sampling and withdrawal state. */
        [[nodiscard]] TSDataView input_data_view() const noexcept;

        /** True when this view or at least one structural child has a current value. */
        [[nodiscard]] bool valid() const;

        /** True when this view and all required structural descendants have current values. */
        [[nodiscard]] bool all_valid() const;

        /** Latest modification time observed at this view, including structural children. */
        [[nodiscard]] DateTime last_modified_time() const;
        /** Latest cycle in which a link at or above this position was
            re-pointed to a live source, or ``MIN_DT``. A checkpoint does not
            carry it, so a node whose result depends on it must record it
            (hgraph#2544). */
        [[nodiscard]] DateTime last_sample_time() const noexcept;

        /** True when this view or a structural child was modified at the view's evaluation time. */
        [[nodiscard]] bool modified() const;
        /** A scalar cleared this cycle and still invalid. Other shapes return false. */
        [[nodiscard]] bool invalidated() const;

        /**
         * Read-only structural parent navigation for diagnostics.
         *
         * This follows input-side storage and target-path metadata only when
         * queried. It never binds, subscribes, or mutates an endpoint.
         */
        [[nodiscard]] bool has_parent_input() const noexcept;
        [[nodiscard]] TSInputView parent_input() const;

        [[nodiscard]] ValueView value() const;

        /**
         * Payload memory for typed in-place reads through the resolved
         * input, or null when the input is unbound or the resolved target's
         * ops do not qualify (see ``TSDataView::try_native_value_memory``).
         * The read-side twin of the ``Out<TS<T>>::set`` fast path: a
         * non-null result may be cast straight to the native type whose
         * canonical ops table was passed as ``expected_value_ops``.
         */
        [[nodiscard]] const void *try_native_value_memory(const void *expected_value_ops) const noexcept;

        [[nodiscard]] ValueView delta_value() const;

        /**
         * True when this cycle's delta is a sampled target rebind: the
         * modification sits on the input link, not on the already-valid
         * target, so the input's delta is the target's CURRENT value. The
         * bridge's delta export asks this before the data delta (RFC 0035).
         */
        [[nodiscard]] bool delta_is_sampled_rebind() const noexcept;

        /**
         * True when this position lies inside a collection that a sampled
         * link designates in this cycle: the sample belongs to an ancestor
         * link, not to the position's own. A window there has no delta, even
         * for a value arriving in the cycle (TYPE-11, hgraph#2240). A
         * directly bound endpoint answers false.
         */
        [[nodiscard]] bool sampled_through_ancestor() const noexcept;

        /** True when a link above this position re-pointed in this cycle. */
        [[nodiscard]] bool inherited_sampled_transition() const noexcept;

        /**
         * This position's data now and what the input showed there before the
         * cycle, when a link above it or its own re-pointed in the cycle.
         * Without such a move there is no prior data. Implementation detail
         * of the delta captures; not a stable extension API.
         */
        [[nodiscard]] detail::SampledMove sampled_move() const;

        /**
         * True when this view is a position inside a target-bound
         * collection rather than the target root: a dictionary key, a list
         * element or a bundle field reached through its parent's link. A
         * window there that its own link re-points reads its arrival, as
         * its collection's delta does (hgraph#2248).
         */
        [[nodiscard]] bool is_collection_position() const noexcept;

        /** Dynamic storage owned by this view's complete input endpoint. */
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;

        /**
         * Convert this input projection to a reference token.
         *
         * A REF-kind input produces its VALUE - the reference it carries -
         * collapsing the ref-of-ref indirection (hgraph parity; an invalid
         * REF input produces a typed EMPTY reference of the target schema).
         * A target-link input produces a PEERED reference when bound and a
         * typed EMPTY reference when unbound. Non-peered structural prefixes
         * convert recursively through their endpoint ops; leaf shapes reached
         * without a target link produce typed EMPTY references.
         */
        [[nodiscard]] TimeSeriesReference reference() const;

        /** RFC 0008 implementation detail: prepare reference extraction once
            for this exact input endpoint. The route borrows input storage and
            expires with it; retargets continue through its existing TargetLink.
            Reading the route performs no schema/kind discovery. */
        [[nodiscard]] PreparedInputReferenceRoute prepare_reference_route() const;

        /** For bindable target-link views, true when an output target is bound. */
        [[nodiscard]] bool bound() const noexcept;

        /** True when this view is backed by TargetLink storage whose output target can be rebound. */
        [[nodiscard]] bool is_bindable() const noexcept;

        /** Bound output reached by this target-link view, or an empty handle when unbound. */
        [[nodiscard]] TSOutputView bound_output() const;

        /**
         * True when binding ``output`` here would record the target this link
         * already holds, so the bind can be skipped.
         *
         * Comparing ``bound_output()`` to the offered output is not the same
         * test: a ``REF`` source is transparent at an input boundary, so the
         * link records (and reports) the *referenced* output, which never
         * equals the ``REF`` output a caller re-offers. Callers that re-bind
         * a boundary every cycle must use this, or they re-bind a
         * reference-sourced input every time, and every re-bind notifies the
         * consumer (issues #769-#779).
         */
        [[nodiscard]] bool bound_to_source(const TSOutputView &output) const;

        /**
         * True when the output this input's link bound can retarget without
         * the link rebinding: a ``REF`` output, or an output itself reached
         * through a target link (a from-REF alternative, a chained adaptor's
         * relay). The link records it when it binds or rebinds (RFC 0036);
         * never a schema probe on the tick path. False when the input is not
         * bindable or not bound.
         */
        [[nodiscard]] bool bound_target_is_reference() const noexcept;

        /** Establish a route without scheduling the consumer (TS-14). */
        void bind_output(const TSOutputView &output);
        /** Compatibility alias for ``bind_output``: plain binds are silent under TS-14. */
        void rebind_output_silent(const TSOutputView &output);
        /** Publish a running boundary change. An empty source withdraws the
            previous observation, as when a mapped key disappears. */
        void bind_output_sampled(const TSOutputView &output, DateTime modified_time);
        /** Sample the current source at the view's evaluation time, for a
            reader that has never run: a set or dictionary reads every member
            as added, even if the source moved in this cycle. Returns false
            without a valid source. */
        bool sample_afresh() const;
        /** Detach explicitly. Only keyed removals publish a change (TS-15). */
        void unbind_output();

        void make_active();
        /** Subscribe this input to structural changes rather than child value ticks. */
        void make_structural_active();
        /** Observe membership of one key, including while that key is absent. */
        void make_key_active(const ValueView &key);
        void make_passive();
        [[nodiscard]] bool active() const;

        /** Capture the complete endpoint's active observations without ticks.
         * Root views only. Active paths inside a peered target are refused.
         */
        [[nodiscard]] std::vector<TSInputActivityEntry> checkpoint_activity() const;
        /** Validate static paths and modes before changing any subscriptions. */
        void validate_checkpoint_activity(std::span<const TSInputActivityEntry> activity) const;
        /** Replace all activity after node start, without publishing or notifying.
         * Returns whether a restored active observation changed at this view's
         * evaluation time, so recovery can retain a newly admitted input event.
         */
        [[nodiscard]] bool restore_checkpoint_activity(std::span<const TSInputActivityEntry> activity);

        /** Shape-erased indexed child projection for TSB/TSL-like inputs. */
        [[nodiscard]] TSInputView indexed_child_at(std::size_t index) const;

        /**
         * RFC 0008 stage 5 (static-node implementation detail — not a stable
         * extension API). ``prepare_child_route`` captures the slot's route
         * once, after input activation; ``child_from_prepared`` rebuilds the
         * slot view from that cache without the per-tick projection walk. The
         * route is non-owning; behaviour is identical to
         * ``indexed_child_at`` for every binding/invalidation state.
         */
        [[nodiscard]] detail::PreparedInputSlotRoute prepare_child_route(std::size_t index) const;
        [[nodiscard]] TSInputView child_from_prepared(const detail::PreparedInputSlotRoute &route) const;
        /** Rebuild a slot view from a ready route alone (RFC 0008 stage 6):
            the route carries the owning input and notifier, so no root view
            is needed. Identical to ``child_from_prepared``. */
        [[nodiscard]] static TSInputView from_prepared(const detail::PreparedInputSlotRoute &route,
                                                       DateTime evaluation_time);
        /** RFC 0008 stage 6: the resolved facts of this view's trusted
            prepared route (locally active, value-kind, bound), or null when
            there is no route or it is not trusted. Typed readers use it to
            answer ``valid()`` / ``value()`` from the observed output's
            tracking and native memory without a resolution. */
        [[nodiscard]] const detail::ResolvedObservation *prepared_observation() const noexcept;
        /** One-shot convenience for RETAINED child views (issue #203): the
            projected child carries its prepared route, so subsequent reads
            resolve through the trie handle instead of re-running route
            resolution. Equivalent to ``indexed_child_at`` in behaviour. */
        [[nodiscard]] TSInputView routed_child_at(std::size_t index) const;

        [[nodiscard]] TSSInputView as_set() &;
        [[nodiscard]] TSSInputView as_set() const &;
        void as_set() && = delete;
        void as_set() const && = delete;
        [[nodiscard]] TSDInputView as_dict() &;
        [[nodiscard]] TSDInputView as_dict() const &;
        void as_dict() && = delete;
        void as_dict() const && = delete;
        [[nodiscard]] TSBInputView as_bundle() &;
        [[nodiscard]] TSBInputView as_bundle() const &;
        void as_bundle() && = delete;
        void as_bundle() const && = delete;
        [[nodiscard]] TSLInputView as_list() &;
        [[nodiscard]] TSLInputView as_list() const &;
        void as_list() && = delete;
        void as_list() const && = delete;
        [[nodiscard]] TSWInputView as_window() &;
        [[nodiscard]] TSWInputView as_window() const &;
        void as_window() && = delete;
        void as_window() const && = delete;

      private:
        friend class GraphView;
        friend class TSInput;
        friend TSOutputView detail::declared_source_view(
            TSInputView &, TSOutputView, const TSValueTypeMetaData *);
        friend class TSBInputView;
        friend class TSLInputView;
        friend class TSSInputView;
        friend class TSDInputView;
        friend class TSWInputView;
        friend struct detail::TSInputViewOps;
        friend class PreparedInputReferenceRoute;

        struct InputDataCursor
        {
            enum class Classification
            {
                Detect,
                Known,
                PreserveRaw,  // An absent raw link denotes a detached retained-item view.
            };

            InputDataCursor() noexcept = default;
            InputDataCursor(TSDataView value_data,
                            TSDataView raw_data,
                            detail::TSInputTargetActiveNode *target_node,
                            Classification classification = Classification::Detect) noexcept;

            InputDataCursor(const InputDataCursor &) = delete;
            InputDataCursor &operator=(const InputDataCursor &) = delete;
            InputDataCursor(InputDataCursor &&) noexcept = default;
            InputDataCursor &operator=(InputDataCursor &&) noexcept = default;

            [[nodiscard]] InputDataCursor borrowed_ref() const noexcept;

            [[nodiscard]] bool has_storage() const noexcept;
            [[nodiscard]] bool is_target_position() const noexcept;
            [[nodiscard]] bool is_target_root() const noexcept;
            [[nodiscard]] detail::TSInputTargetActiveNode *target_path_node() const noexcept;
            [[nodiscard]] bool target_bound() const noexcept;
            [[nodiscard]] TSRoleTypeRef storage_type() const noexcept;
            [[nodiscard]] const TSValueTypeMetaData *schema() const noexcept;
            [[nodiscard]] const TSValueTypeMetaData *target_path_schema() const noexcept;
            [[nodiscard]] TSDataView resolved_endpoint_data(DateTime evaluation_time = MIN_DT) const noexcept;
            [[nodiscard]] const TSDataView &resolved_value_data(DateTime evaluation_time = MIN_DT) const noexcept;
            [[nodiscard]] bool value_live() const noexcept;
            [[nodiscard]] DateTime last_modified_time(DateTime evaluation_time) const;
            [[nodiscard]] bool modified(DateTime evaluation_time) const;
            [[nodiscard]] bool invalidated(const TSDataView &source, DateTime evaluation_time) const;
            [[nodiscard]] TSDataView &checked_value_data(const char *what) const;
            [[nodiscard]] InputDataCursor target_child(TSDataView child, std::size_t index,
                                                       const ValueView *entry_key = nullptr) const;
            void bind_target(const TSOutputView &output);
            bool bind_target_sampled(const TSOutputView &output, DateTime modified_time);
            void unbind_target(DateTime evaluation_time);
            void make_active(TSInput *input, Notifiable *scheduling_notifier) const;
            void make_structural_active(TSInput *input, Notifiable *scheduling_notifier) const;
            void make_passive(TSInput *input) const;
            [[nodiscard]] bool active(const TSInput *input) const;

            /** Link storage behind ``raw_data``, resolved once per cursor.
                The pointer targets planned input memory — address-stable for
                the storage's lifetime (rebinds mutate its contents in place)
                — so the flag-dispatch + storage-access hop that
                ``detail::target_link_storage`` pays is a per-cursor cost,
                not a per-read one (access-path audit O7, 2026-08-16). */
            [[nodiscard]] const detail::TSInputTargetLinkStorage *link_storage() const noexcept;

            mutable const detail::TSInputTargetLinkStorage *link_storage_{nullptr};
            mutable TSDataView value_data{};
            TSDataView         raw_data{};
            // A TU-local sentinel denotes a target-link root; real pointers
            // denote descendant path nodes. Null denotes non-target storage.
            detail::TSInputTargetActiveNode *target_node{nullptr};
            // Prepared-route fast path (RFC 0008 stage 5): set only by
            // ``child_from_prepared``. Points at the active-trie root; reads
            // re-check locally-active + value-kind + bound (the
            // ``resolved_target_at_path`` trust condition) and fall back to
            // full resolution otherwise, so rebind/invalidation/activity-kind
            // switches keep exact semantics.
            const detail::TSInputTargetActiveNode *route_node{nullptr};
        };

        TSInputView(TSInput                         *input,
                    TSDataView                      value_data,
                    TSDataView                      raw_data,
                    detail::TSInputTargetActiveNode *target_node,
                    Notifiable                     *scheduling_notifier,
                    DateTime                         evaluation_time,
                    InputDataCursor::Classification classification =
                        InputDataCursor::Classification::Detect) noexcept;

        [[nodiscard]] bool is_target_position() const noexcept;
        [[nodiscard]] bool is_retained_position() const noexcept { return !data_.raw_data.valid() && data_.value_data.valid(); }
        [[nodiscard]] bool sampled_structural_transition() const noexcept;
        /** ``sampled_move`` in the link's own storage, for ranges that outlive the view. */
        [[nodiscard]] const detail::SampledMove &retained_sampled_move() const;
        /** A bundle or list that a link above moved to no value, or a position in one (TS-17). */
        [[nodiscard]] bool moved_to_vacant_structure() const;
        [[nodiscard]] const TSValueTypeMetaData *target_path_schema() const noexcept;

        [[nodiscard]] TSDataView resolve_target_data_view() const noexcept;
        [[nodiscard]] bool target_view_live() const noexcept;
        [[nodiscard]] TSDataView &checked_target_data_view(const char *what) const;
        /** ``entry_key`` names the dictionary key of a TSD child, so its path survives a
         *  retarget to a producer that places the key in another slot (hgraph#2115). */
        [[nodiscard]] TSInputView child_from_target(TSDataView child, std::size_t index,
                                                    const ValueView *entry_key = nullptr) const;
        /**
         * Detached read view over a child that is being torn down.
         *
         * A dynamic ``TSL`` retains its truncated tail for the rest of the
         * cycle (RFC 0031), but those indices are past the live length, so a
         * target-position child would re-resolve to nothing on every read.
         * This view therefore holds the retained TSData directly and never
         * re-resolves; it is read-only and valid only for this cycle.
         */
        [[nodiscard]] TSInputView child_from_retained(TSDataView child) const;
        [[nodiscard]] TSInputView child_from_input(std::size_t index) const;
        [[nodiscard]] TSInputView child_from_projection(detail::TSInputChildProjection projection,
                                                        std::size_t index) const noexcept;

        TSInput                  *input_{nullptr};
        InputDataCursor           data_{};
        Notifiable               *scheduling_notifier_{nullptr};
        DateTime             evaluation_time_{MIN_DT};
    };

    /** Cold-prepared reference extraction for one exact input endpoint.
        This is a non-owning node implementation cache, not a reference value
        or a stable extension API. Copying a route copies only borrowed routes
        and its finite prepared child plans; graph stop discards the cache. */
    class HGRAPH_CLASS_EXPORT PreparedInputReferenceRoute
    {
      public:
        PreparedInputReferenceRoute() noexcept = default;
        PreparedInputReferenceRoute(const PreparedInputReferenceRoute &) = default;
        PreparedInputReferenceRoute &operator=(const PreparedInputReferenceRoute &) = default;
        PreparedInputReferenceRoute(PreparedInputReferenceRoute &&) noexcept;
        PreparedInputReferenceRoute &operator=(PreparedInputReferenceRoute &&) noexcept;
        [[nodiscard]] TimeSeriesReference read(DateTime evaluation_time) const;

      private:
        friend class TSInputView;
        friend class detail::PreparedReferencePublication;
        using read_fn = TimeSeriesReference (*)(const PreparedInputReferenceRoute &, DateTime);
        [[nodiscard]] TSOutputHandle target() const;
        static TimeSeriesReference read_link_reference(const PreparedInputReferenceRoute &, DateTime);
        static TimeSeriesReference read_reference(const PreparedInputReferenceRoute &, DateTime);
        static TimeSeriesReference read_target(const PreparedInputReferenceRoute &, DateTime);
        static TimeSeriesReference read_children(const PreparedInputReferenceRoute &, DateTime);
        static TimeSeriesReference read_empty(const PreparedInputReferenceRoute &, DateTime);

        read_fn read_{&read_empty};
        const TSValueTypeMetaData *schema_{nullptr};
        struct TargetStep {
            const detail::TSInputTargetActiveNode *node{nullptr};
            const TSValueTypeMetaData *parent_schema{nullptr};
        };
        TSDataStorageRef<> value_{};
        const detail::TSInputTargetLinkStorage *link_{nullptr};
        std::vector<TargetStep> path_{};
        std::vector<PreparedInputReferenceRoute> children_{};
    };

}  // namespace hgraph

#endif  // HGRAPH_CPP_ROOT_TS_INPUT_BASE_VIEW_H
