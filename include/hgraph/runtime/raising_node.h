#ifndef HGRAPH_RUNTIME_RAISING_NODE_H
#define HGRAPH_RUNTIME_RAISING_NODE_H

#include <hgraph/hgraph_export.h>
#include <hgraph/runtime/node.h>
#include <hgraph/util/date_time.h>

namespace hgraph
{
    /**
     * The node that raised a failure a capture caught (hgl_spec ERR-4).
     *
     * A graph's ``failed_node()`` is the host of a failure one graph lower:
     * the single-child hosts (``nested_``, ``try_except_``) and the keyed hosts
     * (``map_``, ``mesh_``, ``reduce``, ordered ``reduce``, the dynamic-TSL
     * ``map_``) fail with the child that raised. This follows each failed host
     * to the child graph that failed on this pass (``failed_child_graph()``)
     * and returns the innermost failed node. Several children may have run at
     * ``evaluation_time``; only the one an exception interrupted still names
     * a failed node, so the answer is that child's, never a sibling's.
     *
     * A child that did not evaluate on this pass holds a stale mark and is not
     * followed. Cost is the nesting depth; no host is scanned. Call it before
     * ``finish_failed_evaluation()`` clears the marks. An invalid ``failed``
     * is returned unchanged.
     */
    [[nodiscard]] HGRAPH_EXPORT NodeView raising_node(NodeView failed, DateTime evaluation_time);
}  // namespace hgraph

#endif  // HGRAPH_RUNTIME_RAISING_NODE_H
