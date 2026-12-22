#include "wired_fn_identity_peer.h"

#include <hgraph/lib/std/std_operators.h>

namespace
{
    // The same name as the ``scale`` of test_wired_fn_identity.cpp.
    struct scale
    {
        static constexpr auto name = "scale";
        static void eval(hgraph::In<"ts", hgraph::TS<hgraph::Int>> ts, hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            out.set(ts.value() * 3);
        }
    };
}  // namespace

namespace hgraph::wired_fn_identity_peer
{
    WiredFn scale_fn() { return fn<scale>(); }

    Port<TSD<Str, TS<Int>>> map_scale(Wiring &w, Port<TSD<Str, TS<Int>>> values)
    {
        return wire<stdlib::map_>(w, fn<scale>(), values).as<TSD<Str, TS<Int>>>();
    }
}  // namespace hgraph::wired_fn_identity_peer
