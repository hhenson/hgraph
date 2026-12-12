// Integration tier: real worker processes that fail, hang or exit, under
// wall-clock deadlines (developer guide, testing.rst). Run this when spawn_,
// the distributed transport or the worker host changes.
#include "spawn_test_graphs.h"
#include <hgraph/lib/testing/check_output.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

using namespace hgraph;
using namespace hgraph::testing;

// Every limit below that times a failure starts at an event the worker records,
// so that process startup, which has its own deadline, is not counted.

TEST_CASE("spawn: a crashed process fails its cycle", "[spawn][integration]")
{
    prepare();
    CHECK_THROWS_WITH((eval_node<ProcessFailureGraph<Crash>>(values<Int>(1, 2))),
                      Catch::Matchers::ContainsSubstring("worker process exited before replying"));
}

TEST_CASE("spawn: an unresponsive process fails within the configured deadline", "[spawn][integration]")
{
    prepare();
    Trace trace;
    CHECK_THROWS_WITH((eval_node<TracedFailureGraph<Hang>>(values<Int>(1, 2), arg<"trace">(&trace))),
                      Catch::Matchers::ContainsSubstring("worker deadline exceeded"));
    const auto failed = wall_now();
    trace.load();
    // The worker reached eval: a startup timeout reports the same error.
    REQUIRE(trace.samples.size() == 1);
    // Below Hang's sleep: the hung worker was terminated, not waited for.
    CHECK(failed - trace.samples.front().time < std::chrono::seconds{10});
}

TEST_CASE("spawn: start and stop failures cross the process boundary", "[spawn][integration]")
{
    prepare();
    CHECK_THROWS_WITH((eval_node<ProcessFailureGraph<StartFailure>>(values<Int>(1))),
        Catch::Matchers::ContainsSubstring("spawn start failure"));
    CHECK_THROWS_WITH((eval_node<ProcessFailureGraph<StopFailure>>(values<Int>(1))),
        Catch::Matchers::ContainsSubstring("spawn stop failure"));
}

TEST_CASE("spawn: idle worker exit wakes a real-time owner before end time", "[spawn][integration]")
{
    prepare();
    Trace trace;
    const auto start = wall_now();
    // Far enough off that an owner which is not woken misses the limit below.
    const auto end = start + std::chrono::seconds{30};
    CHECK_THROWS_WITH((eval_node_with_options<TracedFailureGraph<IdleCrash>>(
        {start, end, GraphExecutorMode::RealTime}, values<Int>(1), arg<"trace">(&trace))),
        Catch::Matchers::ContainsSubstring("worker process exited while idle (31)"));
    const auto failed = wall_now();
    trace.load();
    REQUIRE(trace.samples.size() == 1);
    CHECK(failed - trace.samples.front().time < std::chrono::seconds{5});
    CHECK(failed < end);
}
