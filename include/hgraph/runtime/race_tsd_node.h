#ifndef HGRAPH_RUNTIME_RACE_TSD_NODE_H
#define HGRAPH_RUNTIME_RACE_TSD_NODE_H

#include <hgraph/hgraph_export.h>
#include <hgraph/runtime/node.h>

namespace hgraph
{
    /**
     * The keyed race node (hgraph's ``reduce_tsd_with_race``): over a
     * ``TSD<K, REF<OUT>>`` the output forwards the reference of the key whose
     * TARGET was valid first. When the winner's target goes invalid, or its
     * key is removed, the winner is the key that became valid first of those
     * still valid (the smallest key on a tie). A key keeps its place while it
     * stays valid, also when its reference moves to another valid target.
     * A key unequal to itself (NaN) is known by its slot, and comes after the
     * ordered keys on a tie.
     *
     * A reference does not tick with its target, so the node subscribes to
     * the target of EVERY candidate, won or not: a change that nobody saw
     * could only be dated at the next evaluation (hgraph#2343). A target tick
     * re-reads the candidates it belongs to; a tick of the dictionary re-reads
     * all of them. (The from-REF alternative machinery is fixed-tree only, so
     * the dynamic keyed values are observed by hand - hgraph's ``_values``.)
     *
     * ``tsd_schema`` is the resolved ``TSD<K, REF<OUT>>``; the node output is
     * ``REF<OUT>``.
     */
    [[nodiscard]] HGRAPH_EXPORT NodeBuilder make_race_tsd_node(const TSValueTypeMetaData &tsd_schema);
}  // namespace hgraph

#endif  // HGRAPH_RUNTIME_RACE_TSD_NODE_H
