#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/diagnostic_path.h>
#include <hgraph/runtime/logger.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>

#include <spdlog/sinks/ringbuffer_sink.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <memory>
#include <string>
#include <vector>

// The LOGGER injectable (ruling 2026-07-04: spdlog behind LoggerView) and
// the log_ operator over it.

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    struct CapturedLog
    {
        std::shared_ptr<spdlog::sinks::ringbuffer_sink_mt> sink;

        CapturedLog() : sink(std::make_shared<spdlog::sinks::ringbuffer_sink_mt>(16))
        {
            log::set_logger(std::make_shared<spdlog::logger>("hgraph-test", sink));
        }

        ~CapturedLog() { log::set_logger(nullptr); }

        [[nodiscard]] std::string joined() const
        {
            std::string all;
            for (const auto &line : sink->last_formatted()) { all += line; }
            return all;
        }
    };

    struct LoggingNode
    {
        static constexpr auto name = "logging_node";

        static void start(LoggerView log) { log.info("logging node started"); }

        static void eval(In<"ts", TS<Int>> ts, LoggerView log, Out<TS<Int>> out)
        {
            log.warn("tick value {}", ts.value());
            out.set(ts.value());
        }
    };

    struct LoggerRunGraph
    {
        static constexpr auto name = "logger_run_graph";

        static void compose(Wiring &w)
        {
            auto source = wire<stdlib::const_>(w, Int{7}).as<TS<Int>>();
            auto output = wire<LoggingNode>(w, source);
            static_cast<void>(wire<stdlib::null_sink>(w, output));
        }
    };

    struct WiringLoggingGraph
    {
        static constexpr auto name = "wiring_logging_graph";

        static void compose(Wiring &w)
        {
            w.logger().info("selected wiring strategy {}", "typed");
        }
    };

    class CapturedContextLogger final : public spdlog::logger
    {
      public:
        explicit CapturedContextLogger(
            const std::shared_ptr<spdlog::sinks::ringbuffer_sink_mt> &sink)
            : spdlog::logger("hgraph-run-test", sink)
        {
        }

        void log_with_context(spdlog::level::level_enum level,
                              std::string_view message,
                              NodePtr node)
        {
            if (!node.has_value())
            {
                spdlog::logger::log(
                    spdlog::source_loc{}, level,
                    spdlog::string_view_t{message.data(), message.size()});
                return;
            }
            paths.push_back(diagnostic::node_path(NodeView{node}));
            spdlog::logger::log(
                spdlog::source_loc{}, level,
                spdlog::string_view_t{message.data(), message.size()});
        }

        std::vector<std::string> paths;
    };

    void emit_captured_context(spdlog::logger &logger,
                               spdlog::level::level_enum level,
                               std::string_view message,
                               NodePtr node)
    {
        static_cast<CapturedContextLogger &>(logger).log_with_context(level, message, node);
    }

    const LoggerOps &captured_context_logger_ops()
    {
        static const LoggerOps ops{.emit_impl = &emit_captured_context};
        return ops;
    }

    struct QuietLogGraph
    {
        [[maybe_unused]] static constexpr auto name = "quiet_log_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto fmt_source = wire<stdlib::const_>(w, Str{"quiet {}"});
            wire<stdlib::log_>(w, fmt_source.as<TS<Str>>(), ts);   // default level: info
            return ts;
        }
    };

    struct LogOperatorGraph
    {
        [[maybe_unused]] static constexpr auto name = "log_operator_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto fmt_source = wire<stdlib::const_>(w, Str{"observed {}"});
            wire<stdlib::log_>(w, fmt_source.as<TS<Str>>(), ts, arg<"level">(Int{4}));   // error level
            return ts;
        }
    };

    struct VariadicLogGraph
    {
        static constexpr auto name = "variadic_log_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> text, Port<TS<Int>> number)
        {
            auto positional = wire<stdlib::const_>(w, Str{"positional {} {}"}).as<TS<Str>>();
            wire<stdlib::log_>(w, positional, text, number, arg<"level">(Int{40}));

            auto named = wire<stdlib::const_>(w, Str{"named {text} {number}"}).as<TS<Str>>();
            wire<stdlib::log_>(w, named, arg<"text">(text), arg<"number">(number),
                               arg<"level">(Int{40}));
            return text;
        }
    };

    struct EmptyLogGraph
    {
        static constexpr auto name = "empty_log_graph";

        static Port<TS<Int>> compose(Wiring &w)
        {
            auto value = wire<stdlib::const_>(w, Int{1}).as<TS<Int>>();
            auto format = wire<stdlib::const_>(w, Str{"no arguments"}).as<TS<Str>>();
            wire<stdlib::log_>(w, format, arg<"level">(Int{40}));
            return value;
        }
    };

    struct SampledLogGraph
    {
        static constexpr auto name = "sampled_log_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> text)
        {
            auto format = wire<stdlib::const_>(w, Str{"sampled {}"}).as<TS<Str>>();
            wire<stdlib::log_>(w, format, text, arg<"level">(Int{40}),
                               arg<"sample_count">(Int{3}));
            return text;
        }
    };

    using LoggedReferenceBundle =
        UnNamedTSB<Field<"selected", REF<TS<Int>>>>;

    struct LogReferenceArgumentsGraph
    {
        static constexpr auto name = "log_reference_arguments_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> choose_minimum,
                                     Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto minimum = wire<stdlib::min_>(w, lhs, rhs);
            auto maximum = wire<stdlib::max_>(w, lhs, rhs);
            auto selected = wire<stdlib::if_then_else>(w, choose_minimum,
                                                       minimum, maximum);
            auto bundled = stdlib::to_tsb<LoggedReferenceBundle>(w, selected);
            wire<stdlib::log_>(w, Str{"selected {}"}, selected,
                               arg<"level">(Int{40}));
            wire<stdlib::log_>(w, Str{"bundled {}"}, bundled,
                               arg<"level">(Int{40}));
            return lhs;
        }
    };

    struct DoubleLoggedValue
    {
        static constexpr auto name = "double_logged_value";
        [[nodiscard]] static Int apply(Int value) { return value * 2; }
    };

    struct CaptureLoggedValue
    {
        static constexpr auto name = "capture_logged_value";
        inline static Int captured = 0;

        [[nodiscard]] static Int apply(Int value)
        {
            captured = value;
            return value;
        }
    };

    struct ApplyReferenceArgumentGraph
    {
        static constexpr auto name = "apply_reference_argument_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> choose_minimum,
                                     Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto selected = wire<stdlib::if_then_else>(
                w, choose_minimum, wire<stdlib::min_>(w, lhs, rhs),
                wire<stdlib::max_>(w, lhs, rhs));
            auto callable = wire<stdlib::const_, TS<ValueCallable>>(
                w, value_fn<DoubleLoggedValue>());
            return wire<stdlib::apply_op, TS<Int>>(w, callable, selected);
        }
    };

    struct CallReferenceArgumentGraph
    {
        static constexpr auto name = "call_reference_argument_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> choose_minimum,
                                     Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto selected = wire<stdlib::if_then_else>(
                w, choose_minimum, wire<stdlib::min_>(w, lhs, rhs),
                wire<stdlib::max_>(w, lhs, rhs));
            auto callable = wire<stdlib::const_, TS<ValueCallable>>(
                w, value_fn<CaptureLoggedValue>());
            wire<stdlib::call_op>(w, callable, selected);
            return lhs;
        }
    };
}  // namespace

TEST_CASE("logger: the LoggerView injectable logs from start and eval hooks")
{
    stdlib::register_standard_operators();
    CapturedLog captured;

    CHECK_OUTPUT(eval_node<LoggingNode>(values<Int>(7, none, 9)), values<Int>(7, none, 9));

    const std::string all = captured.joined();
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("logging node started"));
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("tick value 7"));
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("tick value 9"));
}

TEST_CASE("logger: graphs log wiring-time choices through Wiring")
{
    CapturedLog captured;

    static_cast<void>(build_graph<WiringLoggingGraph>());

    CHECK_THAT(captured.joined(),
               Catch::Matchers::ContainsSubstring("selected wiring strategy typed"));
}

TEST_CASE("logger: an executor-owned logger is inherited by root and nested graphs")
{
    stdlib::register_standard_operators();
    CapturedLog process_log;

    auto run_sink = std::make_shared<spdlog::sinks::ringbuffer_sink_mt>(32);
    auto run_logger = std::make_shared<CapturedContextLogger>(run_sink);
    run_logger->set_level(spdlog::level::debug);

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<LoggerRunGraph>())
        .logger(run_logger, &captured_context_logger_ops())
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue executor = builder.make_executor();
    GraphView root = executor.view().graph();

    CHECK(executor.view().logger() == run_logger.get());
    CHECK(executor.view().logger_ops() == &captured_context_logger_ops());
    CHECK(root.logger() == run_logger.get());
    CHECK(root.logger_ops() == &captured_context_logger_ops());
    GraphBuilder child_builder;
    GraphValue child = child_builder.make_nested_graph(root.node_at(0).pointer());
    CHECK(child.view().logger() == run_logger.get());
    CHECK(child.view().logger_ops() == &captured_context_logger_ops());

    executor.view().run();

    std::string run_output;
    for (const auto &line : run_sink->last_formatted()) { run_output += line; }
    CHECK_THAT(run_output, Catch::Matchers::ContainsSubstring("Starting graph run"));
    CHECK_THAT(run_output, Catch::Matchers::ContainsSubstring("logging node started"));
    CHECK_THAT(run_output, Catch::Matchers::ContainsSubstring("tick value 7"));
    CHECK_THAT(run_output, Catch::Matchers::ContainsSubstring("Finished graph run"));
    REQUIRE_FALSE(run_logger->paths.empty());
    CHECK_THAT(run_logger->paths.front(), Catch::Matchers::ContainsSubstring("logging_node"));
    CHECK_THAT(process_log.joined(), !Catch::Matchers::ContainsSubstring("tick value 7"));
}

TEST_CASE("logger: passive operations remain coupled to their explicit logger")
{
    GraphExecutorBuilder builder;
    builder.logger(nullptr, &captured_context_logger_ops());

    CHECK(builder.logger() == nullptr);
    CHECK(&builder.logger_ops() == &plain_logger_ops());

    const LoggerOps incomplete{};
    CHECK_NOTHROW(LoggerView{&log::logger(), {}, &incomplete}.info("plain fallback"));
}

TEST_CASE("logger: the log_ operator formats and logs through the injectable")
{
    stdlib::register_standard_operators();
    CapturedLog captured;

    CHECK_OUTPUT(eval_node<LogOperatorGraph>(values<Int>(42)), values<Int>(42));
    CHECK_THAT(captured.joined(), Catch::Matchers::ContainsSubstring("observed 42"));
}

TEST_CASE("logger: log_ stamps the record with the engine time")
{
    stdlib::register_standard_operators();
    CapturedLog captured;

    // Released hgraph's sink is
    // ``logger.log(level, "[%s] %s", ts.last_modified_time, ts.value)``, so the
    // tick the record belongs to is part of the record, not of the handler's
    // format. A simulation log without it cannot be read against the trace, and
    // the handler's wall clock is not the same thing.
    CHECK_OUTPUT(eval_node<LogOperatorGraph>(values<Int>(1, 2)), values<Int>(1, 2));
    const std::string all = captured.joined();
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("[1970-01-01 00:00:00.000001] observed 1"));
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("[1970-01-01 00:00:00.000002] observed 2"));
}

TEST_CASE("logger: the effective level is answered by the selected policy")
{
    // A guard around an expensive message has to ask the DESTINATION, not the
    // run logger. The canonical policy has no destination beyond the logger,
    // so it answers with the logger's own level; a policy that forwards
    // elsewhere -- the Python bridge, whose logging.Logger can sit at WARNING
    // while the run logger sits at trace -- overrides it (issue #810 item 3.4).
    auto        logger = log::shared_logger();
    const auto  restore = logger->level();
    logger->set_level(spdlog::level::warn);

    LoggerView plain{logger.get()};
    CHECK(plain.effective_level() == static_cast<int>(spdlog::level::warn));
    CHECK_FALSE(plain.is_enabled_for(static_cast<int>(spdlog::level::debug)));
    CHECK(plain.is_enabled_for(static_cast<int>(spdlog::level::err)));

    // A policy whose destination is stricter than the logger it wraps.
    static const LoggerOps strict_ops{
        .emit_impl = plain_logger_ops().emit_impl,
        .effective_level_impl = [](spdlog::logger &) { return static_cast<int>(spdlog::level::critical); },
    };
    LoggerView forwarded{logger.get(), {}, &strict_ops};
    CHECK(forwarded.effective_level() == static_cast<int>(spdlog::level::critical));
    // The logger would take an error record; the destination would not.
    CHECK(logger->should_log(spdlog::level::err));
    CHECK_FALSE(forwarded.is_enabled_for(static_cast<int>(spdlog::level::err)));
    CHECK(forwarded.is_enabled_for(static_cast<int>(spdlog::level::critical)));

    logger->set_level(restore);
}

TEST_CASE("logger: log_ skips formatting when the level is filtered out")
{
    stdlib::register_standard_operators();
    CapturedLog captured;
    log::logger().set_level(spdlog::level::err);   // info/warn filtered

    CHECK_OUTPUT(eval_node<QuietLogGraph>(values<Int>(1)), values<Int>(1));
    CHECK_THAT(captured.joined(), !Catch::Matchers::ContainsSubstring("quiet 1"));
    CHECK(!LoggerView{&log::logger()}.should_log(2));   // info filtered
    CHECK(LoggerView{&log::logger()}.should_log(4));    // error passes
}

TEST_CASE("logger: log_ formats positional and named time-series arguments")
{
    stdlib::register_standard_operators();
    CapturedLog captured;

    CHECK_OUTPUT(eval_node<VariadicLogGraph>(values<Str>("value"), values<Int>(42)),
                 values<Str>("value"));

    const std::string all = captured.joined();
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("positional value 42"));
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("named value 42"));
}

TEST_CASE("logger: log_ waits for every argument and samples only formatted messages (OP-8)")
{
    stdlib::register_standard_operators();
    {
        // Parity OP-8: no placeholder line for an argument that never ticked.
        CapturedLog captured;
        CHECK_OUTPUT(eval_node<LogOperatorGraph>(values<Int>(none, 5)), values<Int>(none, 5));
        const std::string all = captured.joined();
        CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("n/a"));
        CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("[1970-01-01 00:00:00.000001] observed"));
        CHECK_THAT(all, Catch::Matchers::ContainsSubstring("[1970-01-01 00:00:00.000002] observed 5"));
    }
    {
        // Released hgraph samples count(msg) over format_'s output: the
        // start-time evaluation with no argument is not a message, so every
        // third FORMATTED message is "c", not "b".
        CapturedLog captured;
        CHECK_OUTPUT(eval_node<SampledLogGraph>(values<Str>(none, "a", "b", "c")),
                     values<Str>(none, "a", "b", "c"));
        const std::string all = captured.joined();
        CHECK_THAT(all, Catch::Matchers::ContainsSubstring("sampled c"));
        CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("sampled b"));
    }
}

TEST_CASE("logger: log_ supports an empty format-argument pack")
{
    stdlib::register_standard_operators();
    CapturedLog captured;

    CHECK_OUTPUT(eval_node<EmptyLogGraph>(), values<Int>(1));
    CHECK_THAT(captured.joined(), Catch::Matchers::ContainsSubstring("no arguments"));
}

TEST_CASE("logger: log_ sample_count emits every nth evaluation")
{
    stdlib::register_standard_operators();
    CapturedLog captured;

    CHECK_OUTPUT(eval_node<SampledLogGraph>(values<Str>("a", "b", "c", "d", "e")),
                 values<Str>("a", "b", "c", "d", "e"));

    const std::string all = captured.joined();
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("sampled c"));
    CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("sampled a"));
    CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("sampled b"));
    CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("sampled d"));
    CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("sampled e"));
}

TEST_CASE("logger: packed value consumers dereference reference arguments")
{
    stdlib::register_standard_operators();
    CapturedLog captured;

    CHECK_OUTPUT(eval_node<LogReferenceArgumentsGraph>(
                     values<Bool>(true), values<Int>(8), values<Int>(-6)),
                 values<Int>(8));

    const std::string all = captured.joined();
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("selected -6"));
    CHECK_THAT(all, Catch::Matchers::ContainsSubstring("bundled {'selected': -6}"));
    CHECK_THAT(all, !Catch::Matchers::ContainsSubstring("TimeSeriesReference"));

    CHECK_OUTPUT(eval_node<ApplyReferenceArgumentGraph>(
                     values<Bool>(true), values<Int>(8), values<Int>(-6)),
                 values<Int>(-12));

    CaptureLoggedValue::captured = 0;
    CHECK_OUTPUT(eval_node<CallReferenceArgumentGraph>(
                     values<Bool>(true), values<Int>(8), values<Int>(-6)),
                 values<Int>(8));
    CHECK(CaptureLoggedValue::captured == -6);
}

TEST_CASE("logger: reset_logger drops the cached logger and rebuilds the default")
{
    auto sink = std::make_shared<spdlog::sinks::ringbuffer_sink_mt>(4);
    log::set_logger(std::make_shared<spdlog::logger>("hgraph-custom", sink));
    CHECK(log::logger().name() == "hgraph-custom");

    log::reset_logger();

    // The registry copy is gone too, so the next access builds a genuinely
    // fresh default logger (fresh sinks — the point of the reset: Windows
    // stdout sinks cache the raw OS handle at construction).
    CHECK(spdlog::get("hgraph") == nullptr);
    CHECK(log::logger().name() == "hgraph");

    log::reset_logger();   // leave no cached logger behind for other tests
}
