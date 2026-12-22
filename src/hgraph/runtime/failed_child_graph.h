#ifndef HGRAPH_RUNTIME_FAILED_CHILD_GRAPH_H
#define HGRAPH_RUNTIME_FAILED_CHILD_GRAPH_H

#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/node.h>

namespace hgraph::runtime_detail
{
    // What a keyed host's ``failed_child_graph()`` returns for the child its
    // evaluating-child record names (hgraph#2259). The record is set for the
    // whole child evaluation and is cleared only when the child returns, so on
    // its own it also names a healthy child that is mid-evaluation (a node in
    // it may ask its parent host) and, after the capture has cleaned up, a
    // failure that is over. The graph is a failed child only while it still
    // holds a failure mark and evaluated on the host's current pass, which a
    // healthy evaluation never sets and ``finish_failed_evaluation()`` clears.
    [[nodiscard]] inline GraphView failed_child_of(const NodeView &host, GraphView child)
    {
        if (!child.valid() || !child.failed_node().valid() ||
            child.evaluation_time() != host.graph().evaluation_time())
        {
            return {};
        }
        return child;
    }
}  // namespace hgraph::runtime_detail

#endif  // HGRAPH_RUNTIME_FAILED_CHILD_GRAPH_H
