#ifndef HGRAPH_TYPES_DETAIL_DECLARED_SOURCE_H
#define HGRAPH_TYPES_DETAIL_DECLARED_SOURCE_H

#include <hgraph/types/graph_wiring_core.h>

namespace hgraph::graph_wiring_detail
{
    /**
     * ``source`` as an input declared ``declared`` observes it, for a graph
     * that takes an assembled bundle or fixed list apart. The members of such a
     * source keep the schema of the port they were assembled from, which can
     * differ from the declared one: an unnamed bundle for a named one, or
     * ``TS[T]`` for ``TS[Optional[T]]``. Binding the whole source adapts them;
     * a graph that wires the members one by one asks for it here.
     *
     * Bundle fields pair by name, in any order (runtime spec WIR-15), so the
     * result can be projected by the field positions of ``declared``. Throws
     * ``std::invalid_argument`` when a bundle or fixed list cannot bind.
     */
    [[nodiscard]] HGRAPH_EXPORT WiringPortRef declared_source(
        Wiring &w, const TSValueTypeMetaData *declared, WiringPortRef source);
}  // namespace hgraph::graph_wiring_detail

#endif  // HGRAPH_TYPES_DETAIL_DECLARED_SOURCE_H
