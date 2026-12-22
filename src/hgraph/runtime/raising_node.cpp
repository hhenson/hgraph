#include <hgraph/runtime/raising_node.h>

#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/map_node.h>
#include <hgraph/runtime/mesh_node.h>
#include <hgraph/runtime/nested_graph_node.h>
#include <hgraph/runtime/ordered_reduce_node.h>
#include <hgraph/runtime/reduce_node.h>
#include <hgraph/runtime/tsl_map_node.h>

#include <utility>

namespace hgraph
{
    namespace
    {
        // The child graph a failed host was evaluating, or an invalid view for
        // a node that is not a host this knows (a plain node, switch_, ...).
        GraphView failed_child_graph(const NodeView &host)
        {
            if (host.is<SingleNestedGraphNodeView>()) { return host.as<SingleNestedGraphNodeView>().child_graph(); }
            if (host.is<MapNodeView>()) { return host.as<MapNodeView>().failed_child_graph(); }
            if (host.is<MeshNodeView>()) { return host.as<MeshNodeView>().failed_child_graph(); }
            if (host.is<ReduceNodeView>()) { return host.as<ReduceNodeView>().failed_child_graph(); }
            if (host.is<OrderedReduceNodeView>()) { return host.as<OrderedReduceNodeView>().failed_child_graph(); }
            if (host.is<TslMapNodeView>()) { return host.as<TslMapNodeView>().failed_child_graph(); }
            return {};
        }
    }  // namespace

    NodeView raising_node(NodeView failed, DateTime evaluation_time)
    {
        while (failed.valid())
        {
            const GraphView child = failed_child_graph(failed);
            // A child that did not evaluate on this pass holds a stale mark.
            if (!child.valid() || child.evaluation_time() != evaluation_time) { break; }
            NodeView inner = child.failed_node();
            if (!inner.valid()) { break; }
            failed = std::move(inner);
        }
        return failed;
    }
}  // namespace hgraph
