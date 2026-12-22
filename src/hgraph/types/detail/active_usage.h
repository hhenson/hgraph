#ifndef HGRAPH_SRC_TYPES_DETAIL_ACTIVE_USAGE_H
#define HGRAPH_SRC_TYPES_DETAIL_ACTIVE_USAGE_H

#include <hgraph/types/graph_wiring_core.h>

#include <utility>
#include <vector>

namespace hgraph
{
    /** ``source`` without ``passive()``, at any depth of an assembled argument.
        For a node that stands between the tagged argument and the node that
        reads its value: it must run on every tick, or the tick is lost. */
    [[nodiscard]] inline WiringPortRef active_usage(WiringPortRef source)
    {
        if (source.arg_tag == WiringPortRef::ArgTag::Passive) { source.arg_tag = WiringPortRef::ArgTag::None; }
        if (!source.is_structural_source()) { return source; }
        std::vector<WiringPortRef> children;
        children.reserve(source.structural_children().size());
        for (const WiringPortRef &child : source.structural_children()) { children.push_back(active_usage(child)); }
        WiringPortRef result      = WiringPortRef::structural_source(source.schema, std::move(children));
        result.observation_schema = source.observation_schema;
        result.arg_tag            = source.arg_tag;
        return result;
    }
}  // namespace hgraph

#endif  // HGRAPH_SRC_TYPES_DETAIL_ACTIVE_USAGE_H
