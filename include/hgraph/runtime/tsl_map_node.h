#ifndef HGRAPH_RUNTIME_TSL_MAP_NODE_H
#define HGRAPH_RUNTIME_TSL_MAP_NODE_H

#include <hgraph/hgraph_export.h>
#include <hgraph/runtime/map_node.h>
#include <hgraph/runtime/nested_graph_node.h>

#include <cstddef>
#include <functional>
#include <stdexcept>
#include <string>
#include <vector>

namespace hgraph
{
    /** Immutable assignment of logical list indices to one independent worker.
     * The ordinary map owns every index. Partitioned maps keep the original
     * logical index values while allocating only their child graphs. Outputs
     * grow when owned children write, just as an ordinary list map does.
     */
    struct TslMapPartition
    {
        std::size_t group{0};
        std::size_t count{1};

        void validate() const
        {
            if (count == 0 || group >= count)
                throw std::invalid_argument("map_: invalid list partition");
        }

        [[nodiscard]] std::size_t child_count(std::size_t extent) const noexcept
        {
            return extent > group ? 1 + (extent - 1 - group) / count : 0;
        }

        [[nodiscard]] std::size_t logical_index(std::size_t slot) const noexcept
        {
            return group + slot * count;
        }
    };

    struct HGRAPH_CLASS_EXPORT TslMapNodeSpec
    {
        /** One child template instantiated for each assigned list index. */
        SingleNestedGraphNodeSpec child{};
        TslMapPartition partition{};
        /** Per child-boundary argument: index element, outer broadcast, or ``ndx``.
         */
        std::vector<MapArgSource> args{};
        /** Outer-input indices of the dynamic TSLs whose maximum size drives growth.
         */
        std::vector<std::size_t> multiplexed_inputs{};
        /** Entry-owned ``TS<int64>`` used when the child accepts ``ndx``. */
        const TSValueTypeMetaData *index_output_schema{nullptr};
        /** Whether the child terminal writes into the list element or the
            element forwards to a child-local terminal or parent-input source. */
        MapOutputBindingMode output_binding_mode{
            MapOutputBindingMode::ChildTerminalWritesElement};
        /** Optional per-index composition callback against the running root graph's live GlobalState. */
        std::function<SingleNestedGraphNodeSpec(GlobalStateView)> compose{};
        bool                                                      deferred{false};
        std::vector<const TSValueTypeMetaData *>                  deferred_input_schemas{};
        const TSValueTypeMetaData                                *deferred_output_schema{nullptr};
        bool                                                      preserve_terminal{false};
        /** Stable application-owned identity recorded in component checkpoints. */
        std::string                                               checkpoint_signature{};
    };

    /** Typed inspection surface for a dynamic-TSL arbitrary-function map. */
    class HGRAPH_CLASS_EXPORT TslMapNodeView
    {
      public:
        [[nodiscard]] static const void    *node_view_type_id() noexcept;
        [[nodiscard]] static TslMapNodeView from_node(NodeView view, const void *context);

        [[nodiscard]] const NodeView &node() const noexcept;
        [[nodiscard]] std::size_t     active_count() const noexcept;
        [[nodiscard]] std::size_t     child_graph_count() const noexcept;
        [[nodiscard]] std::size_t     child_slot_block_count() const noexcept;
        [[nodiscard]] bool            child_graphs_use_in_place_storage() const noexcept;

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

        [[nodiscard]] const void *internal_context() const noexcept { return context_; }
        [[nodiscard]] void       *internal_storage() const noexcept { return storage_; }

      private:
        TslMapNodeView(NodeView view, const void *context, void *storage) noexcept;

        NodeView    view_{};
        const void *context_{nullptr};
        void       *storage_{nullptr};
    };

    /**
     * Build a nested node that maps one compiled child graph over dynamic TSL
     * inputs. The maximum current input size determines how many stable child
     * slots exist; shorter peer lists supply unbound phantom elements until
     * they grow. Child terminals write directly into stable elements of the
     * owned dynamic-TSL output. When that maximum falls, the surplus children
     * are stopped and destroyed and the output list truncates with them
     * (RFC 0031).
     */
    [[nodiscard]] HGRAPH_EXPORT NodeBuilder tsl_map_node(NodeTypeMetaData meta, TslMapNodeSpec spec);
}  // namespace hgraph

#endif  // HGRAPH_RUNTIME_TSL_MAP_NODE_H
