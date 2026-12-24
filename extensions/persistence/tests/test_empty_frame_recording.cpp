#include <hgraph/lib/std/operators/data_frame.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/persistence/recording_store.h>
#include <hgraph/runtime/logger.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/record_replay.h>

#include <arrow/api.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>
#include <spdlog/sinks/ringbuffer_sink.h>

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <vector>

// Integration tier: a frame with no rows through ``ungroup``, ``record`` and
// ``replay``. What ``record`` itself does with one is in
// ``test_record_replay_partitioned.cpp``.

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using Row         = Bundle<"tests.empty_frame_recording::Row", Field<"a", Int>, Field<"b", Int>>;
    using Frames      = TS<FrameOf<Row>>;
    using KeyedFrames = TSD<Str, Frames>;

    void require_arrow(const arrow::Status &status)
    {
        if (!status.ok())
        {
            throw std::runtime_error(status.ToString());
        }
    }

    template <typename Builder>
    [[nodiscard]] std::shared_ptr<arrow::Array> finish(Builder &builder)
    {
        std::shared_ptr<arrow::Array> result;
        require_arrow(builder.Finish(&result));
        return result;
    }

    /** A two-column frame - the payload of the frame-valued leaf. */
    [[nodiscard]] Frame row_frame(std::vector<std::int64_t> a, std::vector<std::int64_t> b)
    {
        arrow::Int64Builder a_builder;
        arrow::Int64Builder b_builder;
        require_arrow(a_builder.AppendValues(a));
        require_arrow(b_builder.AppendValues(b));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("a", arrow::int64()), arrow::field("b", arrow::int64())}),
            {finish(a_builder), finish(b_builder)})};
    }

    template <typename TS_>
    struct RecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "partitioned_record_graph";

        static Port<TS_> compose(Wiring &w, Port<TS_> ts)
        {
            wire<stdlib::record>(w, ts, Str{"ticks"}, arg<"recordable_id">(Str{"book"}));
            return ts;  // eval_node needs an output; the recording is the side effect
        }
    };

    template <typename TS_>
    struct ReplayGraph
    {
        [[maybe_unused]] static constexpr auto name = "partitioned_replay_graph";

        static Port<TS_> compose(Wiring &w)
        {
            return wire<stdlib::replay, TS_>(w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}))
                .template as<TS_>();
        }
    };

    template <typename TS_>
    struct EchoGraph
    {
        [[maybe_unused]] static constexpr auto name = "partitioned_echo_graph";

        static Port<TS_> compose(Wiring &w)
        {
            auto out = wire<stdlib::replay, TS_>(w, Str{"ticks"}, arg<"recordable_id">(Str{"book"}))
                           .template as<TS_>();
            wire<stdlib::record>(w, out, Str{"echo"}, arg<"recordable_id">(Str{"book"}));
            return out;
        }
    };

    struct UngroupRecordGraph
    {
        [[maybe_unused]] static constexpr auto name = "ungroup_record_graph";

        static Port<Frames> compose(Wiring &w, Port<KeyedFrames> ts)
        {
            return RecordGraph<Frames>::compose(
                w, wire<stdlib::data_frame::ungroup>(w, ts).as<Frames>());
        }
    };

    /** The process log while in scope, without the run's own lines. */
    struct CapturedWarnings
    {
        std::shared_ptr<spdlog::logger> previous{log::shared_logger()};
        std::shared_ptr<spdlog::sinks::ringbuffer_sink_mt> sink{
            std::make_shared<spdlog::sinks::ringbuffer_sink_mt>(16)};

        CapturedWarnings()
        {
            auto logger = std::make_shared<spdlog::logger>("hgraph-record-test", sink);
            logger->set_pattern("%v");
            logger->set_level(spdlog::level::warn);
            log::set_logger(std::move(logger));
        }
        CapturedWarnings(const CapturedWarnings &) = delete;
        CapturedWarnings &operator=(const CapturedWarnings &) = delete;
        ~CapturedWarnings() { log::set_logger(previous); }
    };

    void use_frame_backend(GlobalContext &context)
    {
        stdlib::register_standard_operators();
        record_replay::set_config(
            context.state().view(),
            record_replay::RecordReplayConfig{.backend = "hgraph.persistence.frame"});
    }

    [[nodiscard]] Frame stored(GlobalContext &context, std::string_view key)
    {
        return persistence::store_read(context.state().view(), key);
    }

    void check_one_warning(const CapturedWarnings &log)
    {
        const auto lines = log.sink->last_formatted();
        REQUIRE(lines.size() == 1);
        CHECK_THAT(lines.front(), Catch::Matchers::ContainsSubstring(
                                      "record: 'book.ticks' at 1970-01-01 00:00:00.000002"));
    }
}  // namespace

TEST_CASE("empty frame recording: a replay keeps the rows before a frame with no rows (hgraph#2523)")
{
    GlobalContext context;
    use_frame_backend(context);
    const Frame full  = row_frame({1, 2}, {10, 20});
    const Frame next  = row_frame({3}, {30});
    const Frame empty = row_frame({}, {});

    SECTION("a lone frame")
    {
        (void)eval_node<RecordGraph<Frames>>(values<Frame>(full, empty, empty, next));
        const auto replayed = eval_node<ReplayGraph<Frames>>();
        REQUIRE(replayed.size() == 4);
        REQUIRE(replayed[0].has_value());
        CHECK(replayed[0]->table->Equals(*full.table));
        CHECK_FALSE(replayed[1].has_value());
        CHECK_FALSE(replayed[2].has_value());
        REQUIRE(replayed[3].has_value());
        CHECK(replayed[3]->table->Equals(*next.table));
    }
    SECTION("under a key")
    {
        (void)eval_node<RecordGraph<KeyedFrames>>(
            values<Value>(dict_delta<Str, Frames>({{Str{"p"}, full}}),
                          dict_delta<Str, Frames>({{Str{"p"}, empty}, {Str{"q"}, next}})));
        (void)eval_node<EchoGraph<KeyedFrames>>();
        const Frame echoed = stored(context, "book.echo");
        REQUIRE(frame_rows(echoed) == 3);
        CHECK(echoed.table->Equals(*stored(context, "book.ticks").table));
    }
}

TEST_CASE("empty frame recording: an ungroup with nothing left keeps the recording (hgraph#2523)")
{
    GlobalContext context;
    use_frame_backend(context);
    const Frame full    = row_frame({1, 2}, {10, 20});
    const Frame empty   = row_frame({}, {});
    // Not a generated ``Value``: Catch keeps those past the registry reset.
    const bool  last_key_removed = GENERATE(true, false);
    const Value nothing = last_key_removed ? dict_delta<Str, Frames>({}, {Str{"p"}})
                                           : dict_delta<Str, Frames>({{Str{"p"}, empty}, {Str{"q"}, empty}});

    CapturedWarnings log;
    (void)eval_node<UngroupRecordGraph>(values<Value>(dict_delta<Str, Frames>({{Str{"p"}, full}}), nothing));
    check_one_warning(log);
    CHECK(frame_rows(stored(context, "book.ticks")) == 2);
}
