#ifndef HGRAPH_TESTS_WIRED_FN_IDENTITY_PEER_H
#define HGRAPH_TESTS_WIRED_FN_IDENTITY_PEER_H

#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/wired_fn.h>

// A second source file with its own file-local ``scale`` (hgraph#2279).
namespace hgraph::wired_fn_identity_peer
{
    [[nodiscard]] WiredFn                 scale_fn();
    [[nodiscard]] Port<TSD<Str, TS<Int>>> map_scale(Wiring &w, Port<TSD<Str, TS<Int>>> values);
}  // namespace hgraph::wired_fn_identity_peer

#endif  // HGRAPH_TESTS_WIRED_FN_IDENTITY_PEER_H
