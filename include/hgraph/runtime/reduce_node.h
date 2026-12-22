#ifndef HGRAPH_RUNTIME_REDUCE_NODE_H
#define HGRAPH_RUNTIME_REDUCE_NODE_H

#include <hgraph/hgraph_export.h>
#include <hgraph/runtime/nested_graph_node.h>   // SingleNestedGraphNodeSpec (the combiner template shape)

#include <cstddef>

namespace hgraph
{
    struct LiftedKernel;

    struct HGRAPH_CLASS_EXPORT ReduceNodeSpec
    {
        /**
         * The compiled binary combiner template; binding ``source_path[0]`` is
         * the boundary arg ordinal (0 = lhs, 1 = rhs).
         */
        SingleNestedGraphNodeSpec child{};
        /**
         * Optional scalar-kernel capability resolved at wiring time. The
         * generic child graph remains available as the correctness fallback;
         * compatible native associative reducers can bypass its scheduler.
         */
        const LiftedKernel *lifted_kernel{nullptr};
        /** Whether the optional outer ``zero`` input is present. */
        bool has_zero{false};
        /**
         * Whether a supplied ``zero`` also enters the singleton combiner
         * (``func(value, zero)``). When false, a supplied zero only supplies the
         * empty-collection result and a single live element aliases that element
         * directly without invoking the combiner or waiting for ``zero`` to
         * become valid.
         */
        bool combine_singleton_with_zero{true};
    };

    /** Typed extension view exposed by ``reduce_node`` (runtime inspection surface). */
    class HGRAPH_CLASS_EXPORT ReduceNodeView
    {
      public:
        [[nodiscard]] static const void *node_view_type_id() noexcept;
        [[nodiscard]] static ReduceNodeView from_node(NodeView view, const void *context);

        [[nodiscard]] const NodeView &node() const noexcept;
        /** Live key (dense leaf) count. */
        [[nodiscard]] std::size_t leaf_count() const noexcept;
        /** Live combiner count (``n - 1`` normally; one for explicit-zero singleton when combining singletons with zero). */
        [[nodiscard]] std::size_t combiner_count() const noexcept;
        /** True when every live combiner graph resides in one of the two stable banks. */
        [[nodiscard]] bool        child_graphs_use_in_place_storage() const noexcept;

        /**
         * The child graph that failed on this host's current pass, or an
         * invalid view. A host's own failure names the host; this lets the
         * capture follow it to the child that raised (``raising_node``;
         * hgraph#2259). Valid only while that child still holds its failure
         * mark and evaluated at the host's evaluation time, so a healthy child
         * (one mid-evaluation that asks its parent) or a failure the capture
         * has already cleaned up gives an invalid view.
         */
        [[nodiscard]] GraphView failed_child_graph() const;

        /** Internal (reduce_node implementation) — the registered context / storage. */
        [[nodiscard]] const void *internal_context() const noexcept { return context_; }
        [[nodiscard]] void       *internal_storage() const noexcept { return storage_; }

      private:
        ReduceNodeView(NodeView view, const void *context, void *storage) noexcept;

        NodeView    view_{};
        const void *context_{nullptr};
        void       *storage_{nullptr};
    };

    /**
     * Build the associative ``reduce`` node over a multiplexed TSD, TSL, or TSS
     * input: a balanced binary tree whose **leaves alias the live source
     * elements** (or pointer-stable synthetic ``TS<K>`` sources for live TSS
     * elements) and whose internal combine points own combiner child graphs
     * — instantiated when both subtrees are non-empty, plus the root when a
     * supplied zero combines with a single live value
     * (``combine_singleton_with_zero``). The node's forwarding output publishes
     * the root aggregate: no live values publish the supplied zero or remain
     * invalid when it is omitted; one live value aliases that value when zero
     * is omitted or empty-only, and combines it with zero when
     * ``combine_singleton_with_zero`` is enabled. The live key set is
     * reconciled against the current collection input when it modifies,
     * re-points, becomes invalid, or is first observed. See *Nested Graphs >
     * Associative reduce runtime*.
     *
     * Outer inputs: ``[ts (TSD, TSL, or TSS)]`` with an optional trailing
     * ``zero (element)``.
     * Scalar configuration is reserved for the owned runtime context. The
     * compiled child plan is retained by builders and runtime instances, not
     * by the process-wide node type registry.
     */
    [[nodiscard]] HGRAPH_EXPORT NodeBuilder reduce_node(NodeTypeMetaData meta, ReduceNodeSpec spec);
}  // namespace hgraph

#endif  // HGRAPH_RUNTIME_REDUCE_NODE_H
