#ifndef HGRAPH_RUNTIME_CHECKPOINT_SCALARS_H
#define HGRAPH_RUNTIME_CHECKPOINT_SCALARS_H

#include <hgraph/hgraph_export.h>

namespace hgraph
{
    class NodeBuilder;

    namespace manifest
    {
        class CanonicalWriter;
    }

    /**
     * Sign the scalar configuration of a node into its checkpoint identity.
     * Writes nothing for a node without one.
     *
     * What cannot be signed cannot be held to a contract, so the node cannot
     * be recovered. That is a REFUSAL (``std::invalid_argument``) with the
     * node named: a component scope reports it, a worker graph records it and
     * still wires (RFC 0039).
     */
    HGRAPH_EXPORT void sign_scalar_configuration(manifest::CanonicalWriter &writer, const NodeBuilder &builder);
}  // namespace hgraph

#endif  // HGRAPH_RUNTIME_CHECKPOINT_SCALARS_H
