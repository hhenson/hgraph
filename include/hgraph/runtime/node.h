// runtime/node.h — the type-erased runtime node: NodeTypeMetaData (schema),
// NodeOps (fn-ptr behaviour table), NodeBuilder (build-time only), and the
// owning/borrowing NodeValue/NodeView pair. Nodes are constructed into the
// graph's pre-allocated storage; behaviour dispatches through interned ops
// tables, never virtuals. Design records:
// docs/source/developer_guide/architecture.rst (+ wiring.rst for authoring).
#ifndef HGRAPH_RUNTIME_NODE_H
#define HGRAPH_RUNTIME_NODE_H

#include <hgraph/hgraph_export.h>
#include <hgraph/runtime/child_graph_inspection.h>
#include <hgraph/runtime/wiring_input_activity.h>
#include <hgraph/runtime/evaluation_clock.h>
#include <hgraph/runtime/global_state.h>
#include <hgraph/runtime/node_error.h>
#include <hgraph/runtime/canonical_error.h>
#include <hgraph/runtime/node_fwd.h>
#include <hgraph/runtime/node_checkpoint.h>
#include <hgraph/runtime/node_type_ref.h>
#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/metadata/debug_descriptor.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_view.h>
#include <hgraph/util/date_time.h>

#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph
{
    class TypeRealizationSnapshot;
    namespace node_runtime_detail { struct NodeRuntimeMetadata; }

    class GraphValue;
    class GraphView;
    class GraphBuilder;
    class NodeBuilder;
    class NodeValue;
    struct NodeSchedulerState;
    struct ResolutionMap;  // type_resolution.h — generic-node wiring resolution

    /** Runtime node category used by graph construction and evaluation. */
    enum class NodeKind : std::uint8_t
    {
        Compute,
        PushSource,
        PullSource,
        Sink,
        Nested,
    };

    /** Owned storage counters returned through the type-erased node API. */
    struct HGRAPH_CLASS_EXPORT NodeStorageMetrics
    {
        /** Bytes reserved in the graph's fixed node allocation. */
        std::size_t static_bytes{0};
        /** Constructed nested graph slots, including a retained prior generation. */
        std::size_t nested_graph_count{0};
        /** Addressable nested graph slots across all storage banks. */
        std::size_t nested_graph_capacity{0};
        /** Stable allocation blocks backing the nested graph slots. */
        std::size_t nested_graph_blocks{0};
        /** Slot payload/index bytes attributable to constructed entries. */
        std::size_t dynamic_live_bytes{0};
        /** Slot payload/index/bitmap bytes retained at current capacity. */
        std::size_t dynamic_reserved_bytes{0};
    };

    /** Optional data-only values exposed for cold-path runtime inspection.
     *
     * Semantic diagnostics consume this contract rather than inferring the
     * private layout of a concrete node or its standard-library containers.
     */
    struct HGRAPH_CLASS_EXPORT NodeInspectionMetrics
    {
        /** Work accepted by a source policy but not yet emitted. */
        std::optional<std::size_t> pending_items{};
    };

    /**
     * Interned node schema descriptor.
     *
     * The schema records the node contract only: input/output time-series
     * shapes, optional local state schema, kind, and readiness selectors. The
     * executable behaviour lives in ``NodeOps`` and its context.
     */
    struct HGRAPH_CLASS_EXPORT NodeTypeMetaData
    {
        SchemaHeader header{};
        const char *display_name{nullptr};

        const TSValueTypeMetaData *input_schema{nullptr};
        const TSValueTypeMetaData *output_schema{nullptr};
        TSEndpointSchema           output_endpoint_schema{};
        const TSValueTypeMetaData *error_output_schema{nullptr};
        const TSValueTypeMetaData *recordable_state_schema{nullptr};
        const ValueTypeMetaData   *state_schema{nullptr};
        const ValueTypeMetaData   *scalar_schema{nullptr};

        NodeKind node_kind{NodeKind::Compute};
        bool     uses_scheduler{false};
        bool     uses_global_state{false};
        bool     uses_evaluation_clock{false};
        /**
         * A sink with no recordable state is TRANSIENT (ruling 2026-09-19,
         * RFC 0039): it may sit inside a component, and recovery leaves it
         * alone. It is in neither the image nor the contract, it starts fresh
         * on every run, and whatever it holds -- ordinary state, a scheduler,
         * the clock -- is its own business.
         *
         * That is safe for a sink and for nothing else, because a sink has no
         * output: nothing inside the recovered graph can observe what it
         * forgot. Recordable state is how its author marks what must survive.
         * Applies to a sink that declares no ``NodeCheckpointOps``; one that
         * does (a boundary sink, a worker owner) is what its operations say.
         */
        [[nodiscard]] bool checkpoint_transient() const noexcept
        {
            return node_kind == NodeKind::Sink && recordable_state_schema == nullptr;
        }
        /**
         * True when the node needs no ``NodeCheckpointOps`` to be a component
         * member (RFC 0023): a compute node that holds nothing beyond its
         * endpoints, pending scheduler events, and reconstructible local cache
         * beside recordable state,
         * or a sink with recordable state, which is recovered
         * through that state. Scheduler recovery is independent of recordable
         * state. Sources need operations: they hold cursors.
         */
        [[nodiscard]] bool checkpoints_without_ops() const noexcept
        {
            if (node_kind == NodeKind::Sink) { return recordable_state_schema != nullptr; }
            return node_kind == NodeKind::Compute && (state_schema == nullptr || recordable_state_schema != nullptr) &&
                   !uses_global_state && !uses_evaluation_clock;
        }
        // True when this node consumes and/or produces time-series values
        // through the Python object boundary. Wiring uses this to request
        // output-local Python-aware storage from upstream producers.
        bool     uses_python_values{false};
        // True when this node requires the embedding phase runner during
        // start, evaluation, or stop. Nested-node builders propagate the flag
        // from their child graph plans so a root executor can select its
        // runner before dynamic children are constructed.
        bool     requires_phase_runner{false};
        // When set, the framework schedules this node for the current cycle during
        // ``start`` (the declarative form of a source doing schedule_now() itself).
        bool     schedule_on_start{false};
        bool     captures_errors{false};
        ErrorCaptureOptions error_capture{};

        // nullopt means "use the runtime default"; an engaged empty vector is
        // an explicit empty selector set.
        std::optional<std::vector<std::size_t>> active_inputs{};
        // Inputs subscribed to collection membership rather than child-value ticks.
        std::vector<std::size_t>                structural_inputs{};
        // Positions below an active input that stay passive, each as a path
        // from the input root (slot first): a variadic call packs its
        // arguments into one input, and passive(...) can mark one of them.
        // Sorted, and no path is below another.
        std::vector<std::vector<std::size_t>>   passive_members{};
        std::optional<std::vector<std::size_t>> valid_inputs{};
        std::vector<std::size_t>                all_valid_inputs{};

        [[nodiscard]] std::string_view name() const noexcept;
        [[nodiscard]] bool has_input() const noexcept;
        [[nodiscard]] bool has_output() const noexcept;
        [[nodiscard]] bool has_state() const noexcept;
        [[nodiscard]] bool has_scalars() const noexcept;
        [[nodiscard]] bool has_error_output() const noexcept;
        [[nodiscard]] bool has_recordable_state() const noexcept;
        [[nodiscard]] constexpr const SchemaHeader &schema_header() const noexcept { return header; }
    };

    /**
     * Type-erased node operation table.
     *
     * The table is intentionally passive: it is a context pointer plus
     * function pointers. Runtime policy such as graph scheduling and
     * lifecycle sequencing is driven by ``NodeView`` / ``GraphView`` through
     * these operations.
     */
    struct HGRAPH_CLASS_EXPORT NodeOps
    {
        const void *context{nullptr};
        const NodeCheckpointOps *checkpoint_ops{&unsupported_node_checkpoint_ops()};
        std::uint64_t (*instance_identity_impl)(const void *, const void *) noexcept = nullptr;
        const NodeCheckpointIdentity &(*checkpoint_identity_impl)(const void *, const void *) noexcept = nullptr;
        bool (*owns_output_impl)(const void *, const void *) noexcept = nullptr;

        void (*attach_graph_impl)(const void *context, void *memory, GraphValue *graph,
                                  std::size_t node_index) = nullptr;
        GraphValue *(*graph_impl)(const void *context, const void *memory) noexcept = nullptr;
        std::size_t (*node_index_impl)(const void *context, const void *memory) noexcept = nullptr;
        std::string_view (*label_impl)(const void *context, const void *memory) noexcept = nullptr;

        bool (*started_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*starting_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*stopping_impl)(const void *context, const void *memory) noexcept = nullptr;
        void (*start_impl)(const void *context, const NodeView &view, DateTime evaluation_time) = nullptr;
        void (*stop_impl)(const void *context, const NodeView &view, DateTime evaluation_time) = nullptr;
        // Returns true when the node completed its evaluation, false when the node
        // requested a pause (it must be re-evaluated to resume — see the pause/resume
        // protocol in the execution-layer docs). Ordinary nodes always return true.
        bool (*evaluate_impl)(const void *context, const NodeView &view, DateTime evaluation_time) = nullptr;
        // Optional. A captured failure ended the pass while this node was still
        // due: it raised, it was paused, or it was never reached. Its wake is
        // retired, so what changed in that cycle is no longer a delta. A node
        // that follows its inputs by delta records here that its next
        // evaluation must compare whole state (nested_graphs.rst, "A failed
        // pass"). Runs in ``noexcept`` cleanup: it may only set plain state.
        void (*pass_abandoned_impl)(const NodeView &view) noexcept = nullptr;

        bool (*has_input_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*has_output_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*has_state_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*has_scalars_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*has_scheduler_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*has_error_output_impl)(const void *context, const void *memory) noexcept = nullptr;
        bool (*has_recordable_state_impl)(const void *context, const void *memory) noexcept = nullptr;

        TSInputView (*input_view_impl)(const void *context, void *memory,
                                                     DateTime evaluation_time) = nullptr;
        TSOutputView (*output_view_impl)(const void *context, void *memory,
                                                       DateTime evaluation_time) = nullptr;
        ValueView (*state_view_impl)(const void *context, void *memory) = nullptr;
        void (*replace_state_impl)(const void *context, void *memory, Value value) = nullptr;
        ValueView (*scalars_view_impl)(const void *context, void *memory) = nullptr;
        NodeSchedulerState *(*scheduler_state_impl)(const void *context, void *memory) = nullptr;
        GlobalStateView (*global_state_view_impl)(const void *context, void *memory) = nullptr;
        ClockPtr (*evaluation_clock_ptr_impl)(const void *context, void *memory) = nullptr;
        TSOutputView (*error_output_view_impl)(const void *context, void *memory,
                                                             DateTime evaluation_time) = nullptr;
        TSOutputView (*recordable_state_view_impl)(const void *context, void *memory,
                                                                 DateTime evaluation_time) = nullptr;

        /**
         * Optional cold-path storage inspection. The context is
         * ``extended_view_context`` because ``context`` is reserved for the
         * common node runtime operations.
         */
        NodeStorageMetrics (*storage_metrics_impl)(const void *context,
                                                   const void *memory) noexcept = nullptr;
        NodeInspectionMetrics (*inspection_metrics_impl)(const void *context,
                                                         const void *memory) noexcept = nullptr;

        /** Cold-path build-time inspection of immediate compiled child graphs. */
        ChildGraphInspectionOps child_graph_inspection{};
        WiringInputActivityOps wiring_input_activity{};

        const void *extended_view_type_id{nullptr};
        const void *extended_view_context{nullptr};
    };

    /** User callbacks used by the first-pass native node builder. */
    struct HGRAPH_CLASS_EXPORT NodeCallbacks
    {
        std::function<void(const NodeView &, DateTime)> start{};
        std::function<void(const NodeView &, DateTime)> evaluate{};
        std::function<NodeResult<void>(const NodeView &, DateTime)> evaluate_result{};
        std::function<void(const NodeView &, DateTime)> stop{};
        /** True when ``evaluate`` performs its own input-validity gating on
            the selector views it builds anyway. The generic
            ``ready_to_evaluate`` slot pass is skipped for such nodes — it
            would build and resolve every slot view a second time per tick
            (access-path audit O4, 2026-08-16). */
        bool input_validity_in_evaluate{false};
        /** Bind immutable plans and typed run entries before any start hook.
            Called once on first graph attachment; failure aborts construction. */
        std::function<void(const NodeView &)> prepare{};
    };

    struct HGRAPH_CLASS_EXPORT NodeStorageField
    {
        std::string_view                name{};
        const MemoryUtils::StoragePlan *plan{nullptr};
    };

    /** Planned field name of the static-node prepared-slot array (RFC 0008
        stage 5). The layout caches its offset like every standard component,
        so derived-type rebuilds (error capture, passive inputs) resolve
        their own layout instead of inheriting a stale offset. */
    inline constexpr std::string_view node_prepared_inputs_field{"prepared_inputs"};
    /** Planned field name of a node-private runtime cache: a record managed
        by its declared storage plan that a system node front-end acquires in its start
        callback and reads per tick instead of re-deriving topology facts
        (the feedback sink's source-node identity and ``ts`` route). Declared
        through ``node_storage_plan_for``'s ``extra_fields`` like the
        prepared-slot array; the layout caches its offset the same way. */
    inline constexpr std::string_view node_runtime_cache_field{"runtime_cache"};
    /** Planned field name of a static node's prepared output route (RFC 0008
        stage 6): the node's own output, its native value memory and tracking
        record, acquired by the framework start callback after the output
        exists and cleared at stop; ``Out<TS<T>>::set`` writes through it. */
    inline constexpr std::string_view node_prepared_output_field{"prepared_output"};

    /**
     * Build (and intern) the node storage plan. Components destroy in
     * **reverse** order, so field placement encodes link direction:
     * ``extra_fields`` sit before ``output`` — right for fields holding data
     * the node's forwarding output links INTO (``nested_`` / ``switch_``
     * child graphs: the output link unbinds first, while the child is alive).
     * ``extra_fields_after_output`` destroy BEFORE the output — required for
     * fields holding links INTO the node's own output (``map_`` children,
     * whose terminal forwarding outputs write the owned TSD's elements).
     */
    [[nodiscard]] HGRAPH_EXPORT const MemoryUtils::StoragePlan &node_storage_plan_for(
        const NodeTypeMetaData &schema,
        std::span<const NodeStorageField> extra_fields = {},
        std::span<const NodeStorageField> extra_fields_after_output = {});

    struct HGRAPH_CLASS_EXPORT NodeTypeDescriptor
    {
        struct DynamicDebug
        {
            const TypeRecord    *key_type{nullptr};
            const TypeRecord    *element_type{nullptr};
            DebugDynamicLayout   layout{};
        };

        NodeTypeMetaData                  schema{};
        const MemoryUtils::StoragePlan   *storage_plan{nullptr};
        NodeCallbacks                     callbacks{};
        NodeOps                           ops{};
        std::string                       implementation_label{};
        std::vector<DebugField>           debug_fields{};
        std::optional<DynamicDebug>        dynamic_debug{};
    };

    /**
     * Borrowed type-erased view over a node allocation.
     *
     * ``NodeView`` carries the interned type record and the node memory. Time-
     * sensitive lifecycle operations and input/output projections receive the
     * evaluation time explicitly. The active input notification target is
     * recovered from the node runtime memory.
     */
    class HGRAPH_CLASS_EXPORT NodeView
    {
      public:
        [[nodiscard]] const NodeCheckpointIdentity &checkpoint_identity() const noexcept;
        [[nodiscard]] const NodeCheckpointOps &checkpoint_ops() const noexcept;
        /** True when this instance owns its output, including builder overrides. */
        [[nodiscard]] bool owns_output() const noexcept;
        NodeView() noexcept;
        explicit NodeView(NodePtr pointer) noexcept;
        NodeView(NodeTypeRef type, void *memory) noexcept;
        NodeView(const NodeView &) = delete;
        NodeView &operator=(const NodeView &) = delete;
        NodeView(NodeView &&) noexcept = default;
        NodeView &operator=(NodeView &&) noexcept = default;

        [[nodiscard]] bool valid() const noexcept;
        [[nodiscard]] NodeTypeRef type() const noexcept;
        [[nodiscard]] NodePtr pointer() const noexcept;
        [[nodiscard]] const NodeTypeMetaData *schema() const noexcept;
        [[nodiscard]] void *data() const noexcept;
        /** The node's planned prepared-slot array (RFC 0008 stage 5), or
            null when this node type carries none. Type-erased so the node
            layer stays independent of the static-node header; static nodes
            cast to their ``PreparedInputSlotRoute`` array. */
        [[nodiscard]] void *prepared_input_routes() const noexcept;
        /** The node's planned runtime-cache component
            (``node_runtime_cache_field``), or null when this node type plans
            none. Type-erased; the declaring front-end casts to its record. */
        [[nodiscard]] void *runtime_cache() const noexcept;
        /** The node's planned prepared output route
            (``node_prepared_output_field``), or null when none is planned. */
        [[nodiscard]] void *prepared_output() const noexcept;

        [[nodiscard]] std::string_view label() const noexcept;
        [[nodiscard]] NodeKind node_kind() const noexcept;
        [[nodiscard]] bool started() const noexcept;
        /** True only while this node's native start callback is running. */
        [[nodiscard]] bool is_starting() const noexcept;
        /** True only while this node's native stop callback is running. */
        [[nodiscard]] bool is_stopping() const noexcept;
        [[nodiscard]] std::size_t node_index() const noexcept;
        [[nodiscard]] std::uint64_t instance_identity() const noexcept;
        [[nodiscard]] GraphValue *graph_value() const noexcept;
        [[nodiscard]] GraphView graph() const;

        [[nodiscard]] bool has_input() const noexcept;
        [[nodiscard]] bool has_output() const noexcept;
        [[nodiscard]] bool has_state() const noexcept;
        [[nodiscard]] bool has_scalars() const noexcept;
        [[nodiscard]] bool has_scheduler() const noexcept;
        [[nodiscard]] bool has_error_output() const noexcept;
        [[nodiscard]] bool has_recordable_state() const noexcept;

        [[nodiscard]] TSInputView input(DateTime evaluation_time) const;
        [[nodiscard]] TSOutputView output(DateTime evaluation_time) const;
        [[nodiscard]] ValueView state() const;
        void replace_state(Value value) const;
        [[nodiscard]] ValueView scalars() const;
        /** Borrow this node's persistent scheduler state (only valid when ``has_scheduler``). */
        [[nodiscard]] NodeSchedulerState &scheduler_state() const;
        [[nodiscard]] GlobalStateView global_state() const;
        [[nodiscard]] ClockPtr evaluation_clock_ptr() const;
        [[nodiscard]] EvaluationClockView evaluation_clock() const;
        [[nodiscard]] TSOutputView error_output(DateTime evaluation_time) const;
        [[nodiscard]] TSOutputView recordable_state(DateTime evaluation_time) const;
        /** Owned storage counters; the normal execution path never calls this. */
        [[nodiscard]] NodeStorageMetrics storage_metrics() const noexcept;
        /** Data-only cold-path values; unsupported metrics remain disengaged. */
        [[nodiscard]] NodeInspectionMetrics inspection_metrics() const noexcept;

        template <typename T>
        [[nodiscard]] T as() const
        {
            if (!valid()) { throw std::logic_error("NodeView::as<T> requires a live node"); }
            const NodeOps &node_ops = ops();
            if (node_ops.extended_view_type_id != T::node_view_type_id())
            {
                throw std::invalid_argument("NodeView::as<T> requested an unsupported node extension view");
            }
            return T::from_node(NodeView{pointer()}, node_ops.extended_view_context);
        }

        /** Non-throwing test of whether this node exposes the extended view ``T``. */
        template <typename T>
        [[nodiscard]] bool is() const noexcept
        {
            return valid() && ops().extended_view_type_id == T::node_view_type_id();
        }

        void start(DateTime evaluation_time) const;
        void stop(DateTime evaluation_time) const;
        /// Returns true if the node completed, false if it requested a pause.
        bool evaluate(DateTime evaluation_time) const;

      private:
        [[nodiscard]] const NodeOps &ops() const;

        NodePtr pointer_{};
    };

    /**
     * Owning node value.
     *
     * ``NodeValue`` owns the node allocation through the same
     * ``ErasedOwner``/type-record pattern used by values and time-series data.
     * The stable active-input notification identity lives in the node runtime
     * storage header and is reached through the node memory pointer.
     */
    class HGRAPH_CLASS_EXPORT NodeValue final
    {
      public:
        using storage_type = MemoryUtils::ErasedOwner<MemoryUtils::InlineStoragePolicy<>, TypeRecord>;

        NodeValue() noexcept;
        explicit NodeValue(const NodeBuilder &builder, std::size_t node_index = 0);
        ~NodeValue();

        NodeValue(const NodeValue &) = delete;
        NodeValue &operator=(const NodeValue &) = delete;
        NodeValue(NodeValue &&other) noexcept;
        NodeValue &operator=(NodeValue &&other) noexcept;

        [[nodiscard]] bool has_value() const noexcept;
        [[nodiscard]] NodeTypeRef type() const noexcept;
        [[nodiscard]] const NodeTypeMetaData *schema() const noexcept;

        [[nodiscard]] NodeView view();
        [[nodiscard]] NodeView view() const;

        void attach_graph(GraphValue *graph, std::size_t node_index);

      private:
        storage_type storage_{};
    };

    /** True when ``path`` (slot first) is, or is below, a passive member. */
    [[nodiscard]] HGRAPH_EXPORT bool in_passive_member(const NodeTypeMetaData &schema,
                                                       std::span<const std::size_t> path);

    /** Activate the input at ``path`` (slot first), except its
        ``NodeTypeMetaData::passive_members``. */
    HGRAPH_EXPORT void activate_input_position(TSInputView input, const NodeTypeMetaData &schema,
                                               std::vector<std::size_t> path);

    /**
     * Reusable builder for node values.
     *
     * Builders are construction recipes. They cache a node type plus input
     * endpoint annotation and can be reused to create many runtime node
     * instances.
     */
    class HGRAPH_CLASS_EXPORT NodeBuilder
    {
      public:
        NodeBuilder();

        [[nodiscard]] static NodeBuilder native(NodeTypeMetaData schema,
                                                NodeCallbacks callbacks = {},
                                                TSEndpointSchema input_endpoint = {},
                                                std::string_view implementation_label = {});

        [[nodiscard]] static NodeBuilder from_descriptor(NodeTypeDescriptor descriptor,
                                                         TSEndpointSchema input_endpoint = {});

        /**
         * Build from a descriptor whose callbacks/ops are identified by a
         * process-stable token and may therefore share a canonical runtime
         * type with equivalent descriptors.  The token must be non-null, and
         * its address must remain allocated and must not be reused until the
         * node runtime registry is cleared; a process-lifetime object is the
         * normal choice.  Captured per-builder state must use
         * ``from_descriptor`` instead.
         */
        [[nodiscard]] static NodeBuilder
        from_canonical_descriptor(NodeTypeDescriptor descriptor,
                                  const void *runtime_type_id,
                                  TSEndpointSchema input_endpoint = {});

        /**
         * Typed front-end over ``native``: build this node from a static node
         * implementation ``TImplementation`` (a stateless struct with a static
         * ``eval`` taking ``In<>`` / ``Out<>`` / ``State<>`` parameters, plus
         * optional ``start`` / ``stop``). Defined in
         * ``<hgraph/types/static_node.h>``, which must be included to use it.
         */
        template <typename TImplementation>
        NodeBuilder &implementation();

        /**
         * Generic-node front-end: build ``TImplementation`` resolving its type
         * variables (``TsVar`` / ``ScalarVar``) through ``resolution`` (see
         * ``type_resolution.h``). Used by the wiring layer for generic nodes; the
         * concrete overload above is unaffected. Defined in ``static_node.h``.
         */
        template <typename TImplementation>
        NodeBuilder &implementation(const ResolutionMap &resolution);

        /** Override whether this instance reproduces upstream window events.
         * A replay owns its emitted history; its source supplies departure events. */
        NodeBuilder &replays_output_events(bool enabled) noexcept;
        [[nodiscard]] bool replays_output_events() const noexcept;

        NodeBuilder &label(std::string label);
        [[nodiscard]] std::string_view label() const noexcept;
        NodeBuilder &checkpoint_identity(NodeCheckpointIdentity identity);
        [[nodiscard]] const NodeCheckpointIdentity &checkpoint_identity() const noexcept;

        /** Override the input endpoint annotation for this node instance.
         *  A fixed structural source bound to a ``SIGNAL`` slot specializes
         *  that runtime slot to the source schema so its leaves can bind
         *  without an aggregate helper node. */
        NodeBuilder &input_endpoint(TSEndpointSchema endpoint);

        /**
         * Override the output endpoint annotation for this node instance —
         * e.g. a nested operator re-homing the node's output as a
         * **forwarding** endpoint that writes through to externally-owned
         * storage (``map_`` binds a child's terminal output into the parent's
         * TSD element).
         */
        NodeBuilder &output_endpoint(TSEndpointSchema endpoint);
        [[nodiscard]] const TSEndpointSchema &output_endpoint() const noexcept;

        /**
         * Request the physical value representation for this instance's owned
         * output. Forwarding endpoints and unsupported schemas ignore the
         * request conservatively.
         */
        NodeBuilder &output_value_storage(ValueStorageVariant storage) noexcept;
        [[nodiscard]] ValueStorageVariant output_value_storage() const noexcept;

        /** Per-instance immutable scalar configuration (its shape is the schema's ``scalar_schema``). */
        NodeBuilder &scalars(Value scalars);
        [[nodiscard]] const Value &scalars() const noexcept;

        /**
         * Clone this builder's binding with error capture enabled: the new
         * binding has ``error_output_schema = error_schema`` and
         * ``captures_errors = true`` (so the node storage allocates an error
         * output and ``evaluate`` runs under a try/catch). Only supported for
         * native nodes (the standard runtime ops); a custom-ops node throws.
         * Used by ``exception_time_series`` to activate a node's error output.
         */
        [[nodiscard]] NodeBuilder with_error_capture(
            const TSValueTypeMetaData *error_schema,
            ErrorCaptureOptions options = {}) const;

        /**
         * A rebound builder whose ``active_inputs`` exclude ``slots`` (the
         * wiring-time ``passive(port)`` marker; Python parity). Throws when
         * every input would become passive — such a node could never fire.
         */
        [[nodiscard]] NodeBuilder with_passive_inputs(std::span<const std::size_t> slots) const;

        /** A rebound builder which keeps ``members`` (paths, slot first)
            passive inside inputs that stay active. */
        [[nodiscard]] NodeBuilder with_passive_members(std::vector<std::vector<std::size_t>> members) const;

        [[nodiscard]] NodeTypeRef type() const;
        [[nodiscard]] const TSEndpointSchema &input_endpoint() const noexcept;
        /**
         * Visit this node's immediate compiled child graph templates.
         *
         * The callback receives borrowed references valid only for the call.
         * Ordinary nodes visit nothing. Callers recurse explicitly when they
         * need the complete nested plan forest.
         */
        void visit_child_graphs(void *visitor_context, ChildGraphVisitor visitor) const;
        [[nodiscard]] bool wiring_input_is_active(std::span<const std::size_t> path) const;
        /**
         * Construct this node directly into caller-owned storage matching
         * ``type().checked_plan()``. The caller owns destruction through the
         * same type/plan; this is used by graph storage to colocate
         * variable-sized node payloads in the graph allocation.
         */
        void construct_node_storage(void *memory, std::size_t node_index = 0) const;
        [[nodiscard]] NodeValue make_node(std::size_t node_index = 0) const;

      private:
        friend class GraphBuilder;
        friend class NodeValue;

        [[nodiscard]] NodeBuilder rebound_input_activity(NodeTypeMetaData schema) const;

        [[nodiscard]] static NodeBuilder
        from_descriptor_impl(NodeTypeDescriptor descriptor,
                             const void *runtime_type_id,
                             TSEndpointSchema input_endpoint);
        NodeBuilder(NodeTypeRef type, TSEndpointSchema input_endpoint);
        void refresh_input_builder();
        NodeBuilder &replace_implementation(NodeBuilder replacement, bool replays_by_default);

        NodeTypeRef            type_{};
        TSEndpointSchema       input_endpoint_{};
        const TSInputBuilder   *input_builder_{nullptr};
        TSEndpointSchema       output_endpoint_{};
        ValueStorageVariant    output_value_storage_{
            ValueStorageVariant::Native};
        // Diagnostic field presence and per-instance output policy. This byte
        // is initialized by every builder, including those compiled by older SDKs.
        std::uint8_t           metadata_fields_{0};
        // Runtime instances and builder copies share immutable diagnostics.
        // Setters detach shared snapshots and may edit builder-exclusive ones.
        std::shared_ptr<node_runtime_detail::NodeRuntimeMetadata> metadata_{};
        Value                  scalars_{};

      public:
        /** The output type records a node of this builder's type constructs
            with, resolved once per (active type realization, graph-value
            mode, value storage) and reused for every node instance: the
            factory lookup behind each ``TSOutput(schema)`` constructor was
            a mutex and a hash probe per node, 5-6% of Python-node and
            ``switch_`` construction (2026-10-10 profile). Keyed on the
            realization so a nested graph built inside an evaluate scope
            resolves its own realized types.

            A record is immutable once published. The builder keeps the
            record for the realization it last resolved under a mutex; a
            construction takes a shared reference to it for its own
            duration, so a thread constructing from the same builder under
            another realization (the realization is thread-local) publishes
            its own record without disturbing a reader. Resolution runs
            outside the lock, and the uncontended lock is the cost that
            replaced three factory lookups per node. */
        struct ResolvedOutputTypes
        {
            const TypeRealizationSnapshot *snapshot{nullptr};
            bool                           graph_value{false};
            ValueStorageVariant            storage{ValueStorageVariant::Native};
            TSOutputTypeRef                output{};
            TSOutputTypeRef                error_output{};
            TSOutputTypeRef                recordable_state{};
        };
        [[nodiscard]] std::shared_ptr<const ResolvedOutputTypes> resolved_output_types() const;

      private:
        /** Moving transfers the cache with its recipe. Copying starts empty
            so it never reads a record another constructor may be publishing. */
        struct ResolvedOutputCache
        {
            ResolvedOutputCache() = default;
            ResolvedOutputCache(const ResolvedOutputCache &) noexcept {}
            ResolvedOutputCache(ResolvedOutputCache &&other) noexcept : record(std::move(other.record)) {}
            ResolvedOutputCache &operator=(const ResolvedOutputCache &) noexcept
            {
                record.reset();
                return *this;
            }
            ResolvedOutputCache &operator=(ResolvedOutputCache &&other) noexcept
            {
                record = std::move(other.record);
                return *this;
            }
            std::mutex                                 mutex{};
            std::shared_ptr<const ResolvedOutputTypes> record{};
        };
        mutable ResolvedOutputCache resolved_outputs_{};
    };

    /** Clear node schema/ops contexts after their common TypeRecords are reset. */
    HGRAPH_EXPORT void clear_node_runtime_types() noexcept;

    static_assert(offsetof(NodeTypeMetaData, header) == 0);

}  // namespace hgraph

#endif  // HGRAPH_RUNTIME_NODE_H
