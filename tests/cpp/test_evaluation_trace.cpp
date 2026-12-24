#include <hgraph/lib/std/std_operators.h>
#include <hgraph/runtime/evaluation_trace.h>
#include <hgraph/runtime/executor.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/static_node.h>
#include <hgraph/util/scope.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <string>
#include <string_view>
#include <vector>

namespace
{
    using namespace hgraph;

    struct TraceAddOne
    {
        static constexpr auto name = "trace_add_one";

        static void eval(In<"ts", TS<Int>> ts, Out<TS<Int>> out)
        {
            out.set(ts.value() + 1);
        }
    };

    [[nodiscard]] std::vector<std::string> run_trace(EvaluationTraceOptions options)
    {
        stdlib::register_standard_operators();
        std::vector<std::string> lines;
        EvaluationTrace trace{std::move(options), [&](std::string_view line) {
                                  lines.emplace_back(line);
                              }};

        Wiring wiring;
        auto input = wire<stdlib::const_>(wiring, Int{41}).as<TS<Int>>();
        auto output = wire<TraceAddOne>(wiring, input);
        static_cast<void>(wire<stdlib::null_sink>(wiring, output));
        GraphBuilder graph = std::move(wiring).finish();
        graph.label("trace_graph");

        GraphExecutorBuilder executor_builder;
        executor_builder.graph_builder(std::move(graph)).add_lifecycle_observer(&trace);
        GraphExecutorValue executor = executor_builder.make_executor();
        executor.view().run();
        return lines;
    }

    [[nodiscard]] std::string joined(const std::vector<std::string> &lines)
    {
        std::string result;
        for (const auto &line : lines)
        {
            result += line;
            result += '\n';
        }
        return result;
    }
}  // namespace

TEST_CASE("evaluation trace: native observer renders graph and node evaluation")
{
    EvaluationTraceOptions options;
    options.start = false;
    options.stop = false;

    const std::string trace = joined(run_trace(std::move(options)));
    CHECK_THAT(trace, Catch::Matchers::ContainsSubstring("Eval Start trace_graph"));
    CHECK_THAT(trace, Catch::Matchers::ContainsSubstring("trace_add_one"));
    CHECK_THAT(trace, Catch::Matchers::ContainsSubstring("*inputs*="));
    CHECK_THAT(trace, Catch::Matchers::ContainsSubstring("41"));
    CHECK_THAT(trace, Catch::Matchers::ContainsSubstring(" *->* 42 [OUT]"));
    CHECK_THAT(trace, Catch::Matchers::ContainsSubstring("Eval Done"));
    CHECK_THAT(trace, !Catch::Matchers::ContainsSubstring("Starting Graph"));
    CHECK_THAT(trace, !Catch::Matchers::ContainsSubstring("Stopped node"));
}

TEST_CASE("evaluation trace: filter restricts output to matching node paths")
{
    EvaluationTraceOptions options;
    options.filter = "trace_add_one";

    const auto lines = run_trace(std::move(options));
    REQUIRE_FALSE(lines.empty());
    for (const auto &line : lines)
    {
        CHECK_THAT(line, Catch::Matchers::ContainsSubstring("trace_add_one"));
    }
}

namespace
{
    struct TraceSum
    {
        static constexpr auto name = "trace_sum";

        static void eval(In<"a", TS<Int>> a, In<"b", TS<Int>, InputValidity::Unchecked> b,
                         In<"c", TSS<Int>, InputValidity::Unchecked> c, Out<TS<Int>> out)
        {
            out.set(a.value() + (b.valid() ? b.value() : 0) + (c.valid() ? 1 : 0));
        }
    };

    /** Ticks 1, 2, 3 in the first three cycles. */
    struct TraceSteps
    {
        static void eval(In<"seed", TS<Int>> seed, NodeScheduler scheduler, State<Int> count, Out<TS<Int>> out)
        {
            const Int step = seed.modified() ? 1 : count.get() + 1;
            count.set(step);
            out.set(step);
            if (step < 3) { scheduler.schedule(scheduler.now() + MIN_TD); }
        }
    };

    struct TraceSecondOnly
    {
        static void eval(In<"step", TS<Int>> step, Out<TS<Int>> out)
        {
            if (step.value() == 2) { out.set(7); }
        }
    };

    struct TraceFirstAndThird
    {
        static void eval(In<"step", TS<Int>> step, Out<TSS<Int>> out)
        {
            if (step.value() != 2) { out.add(step.value() + 3); }
        }
    };

    /** The inputs ``trace_sum`` was traced with, one entry per evaluation. */
    [[nodiscard]] std::vector<std::string> traced_inputs(bool print_all_values)
    {
        stdlib::register_standard_operators();
        std::vector<std::string> inputs;
        EvaluationTraceOptions   options;
        options.filter = "trace_sum";
        EvaluationTrace trace{std::move(options), [&](std::string_view line) {
                                  const auto from = line.find("*inputs*=");
                                  const auto to   = line.rfind(") [IN]");
                                  if (from != line.npos && to != line.npos) { inputs.emplace_back(line.substr(from + 9, to - from - 9)); }
                              }};
        EvaluationTrace::set_print_all_values(print_all_values);
        auto reset = make_scope_exit([]() noexcept { EvaluationTrace::set_print_all_values(false); });

        Wiring     wiring;
        const auto step = wire<TraceSteps>(wiring, wire<stdlib::const_>(wiring, Int{0}).as<TS<Int>>());
        const auto sum  = wire<TraceSum>(wiring, step, wire<TraceSecondOnly>(wiring, step), wire<TraceFirstAndThird>(wiring, step));
        static_cast<void>(wire<stdlib::null_sink>(wiring, sum));

        GraphExecutorBuilder executor_builder;
        executor_builder.graph_builder(std::move(wiring).finish()).add_lifecycle_observer(&trace);
        GraphExecutorValue executor = executor_builder.make_executor();
        executor.view().run();
        return inputs;
    }
}  // namespace

TEST_CASE("evaluation trace: print-all shows the value of each valid input that did not tick")
{
    CHECK(traced_inputs(false) == std::vector<std::string>{
                                      "{'a': 1, 'b': <null>, 'c': {'added': {4}, 'removed': {}}}",
                                      "{'a': 2, 'b': 7, 'c': <null>}",
                                      "{'a': 3, 'b': <null>, 'c': {'added': {6}, 'removed': {}}}",
                                  });
    CHECK(traced_inputs(true) == std::vector<std::string>{
                                     "{'a': 1, 'b': <UnSet>, 'c': {'added': {4}, 'removed': {}}}",
                                     "{'a': 2, 'b': 7, 'c': {4}}",
                                     "{'a': 3, 'b': 7, 'c': {'added': {6}, 'removed': {}}}",
                                 });
}
