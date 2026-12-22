// A ``WiredFn`` is part of the wiring identity of the node it configures, so two
// functions must not compare equal because their file-local names agree
// (hgraph#2279). The second ``scale`` is in wired_fn_identity_peer.cpp.

#include "wired_fn_identity_peer.h"

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>

#include <catch2/catch_test_macros.hpp>

#include <functional>
#include <string>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    struct scale
    {
        static constexpr auto name = "scale";
        static void eval(In<"ts", TS<Int>> ts, Out<TS<Int>> out) { out.set(ts.value() * 2); }
    };

    using IntDict = TSD<Str, TS<Int>>;

    // Both maps read one input; ``Peer`` selects whose output is returned.
    template <bool Peer>
    struct two_scales_graph
    {
        static constexpr auto name = "two_scales_graph";
        static Port<IntDict>  compose(Wiring &w, Port<IntDict> values)
        {
            auto here = wire<stdlib::map_>(w, fn<scale>(), values).as<IntDict>();
            auto peer = wired_fn_identity_peer::map_scale(w, values);
            return Peer ? peer : here;
        }
    };
}  // namespace

TEST_CASE("WiredFn: file-local functions of one name in two source files are two functions", "[wired_fn][hgraph#2279]")
{
    const WiredFn here = fn<scale>();
    const WiredFn peer = wired_fn_identity_peer::scale_fn();
    CHECK(here == fn<scale>());
    CHECK(peer == wired_fn_identity_peer::scale_fn());
    CHECK_FALSE(here == peer);

    stdlib::register_standard_operators();
    const auto input = values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}}));
    CHECK_OUTPUT(eval_node<two_scales_graph<false>>(input), values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 20}})));
    CHECK_OUTPUT(eval_node<two_scales_graph<true>>(input), values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 30}})));
}

TEST_CASE("WiredFn: an operator marker still compares and hashes equal", "[wired_fn][hgraph#2279]")
{
    CHECK(fn<stdlib::add_>() == fn<stdlib::add_>());
    CHECK(std::hash<WiredFn>{}(fn<stdlib::add_>()) == std::hash<WiredFn>{}(fn<stdlib::add_>()));
    CHECK_FALSE(fn<stdlib::add_>() == fn<stdlib::mul_>());
}
