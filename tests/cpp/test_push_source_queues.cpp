#include <hgraph/lib/std/standard_types.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/type_resolution.h>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <latch>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;

    [[nodiscard]] NodeBuilder collecting_tuple_sink(const TSValueTypeMetaData &input_schema,
                                                    const TSValueTypeMetaData &input_ts,
                                                    std::vector<std::vector<Int>> &observed,
                                                    std::size_t stop_after_count = 1)
    {
        NodeTypeMetaData schema;
        schema.display_name = "collecting_tuple_sink";
        schema.input_schema = &input_schema;
        schema.node_kind = NodeKind::Sink;

        NodeCallbacks callbacks;
        callbacks.evaluate = [&observed, stop_after_count](const NodeView &view, DateTime evaluation_time)
        {
            auto root = view.input(evaluation_time);
            auto bundle = root.as_bundle();
            auto tuple = bundle[0].value().as_list();
            std::vector<Int> values;
            values.reserve(tuple.size());
            for (std::size_t index = 0; index < tuple.size(); ++index)
            {
                values.push_back(tuple[index].checked_as<Int>());
            }
            observed.push_back(std::move(values));
            if (observed.size() >= stop_after_count)
            {
                view.graph().executor().request_stop();
            }
        };

        return NodeBuilder::native(std::move(schema), std::move(callbacks),
                                   hgraph::testing::single_input_endpoint(input_schema, input_ts));
    }

    void connect_source_to_sink(GraphBuilder &builder)
    {
        builder.add_edge(GraphEdge{
            .source_node = make_graph_edge_source(0),
            .source_path = {},
            .target_node = 1,
            .target_path = {0},
        });
    }

    /** A started conflating source, evaluated one cycle at a time by the test. */
    class ConflatingSource
    {
      public:
        explicit ConflatingSource(const TSValueTypeMetaData &ts)
            : input_{TSInputBuilderFactory::checked_builder_for(ts, TSEndpointSchema::peered(&ts))}
        {
            GraphBuilder builder;
            builder.add_node(make_push_source_node(ts, make_push_source_conflating_policy(ts),
                                                   [this](PushSourceSender started) { sender_ = std::move(started); }));
            GraphExecutorBuilder executor_builder;
            executor_builder.graph_builder(std::move(builder))
                .mode(GraphExecutorMode::RealTime)
                .start_time(now_)
                .end_time(now_ + TimeDelta{1'000'000});
            executor_.emplace(executor_builder.make_executor());
            graph().start(now_);
        }
        ~ConflatingSource() { graph().stop(now_); }

        void send(Value delta) { REQUIRE(sender_.try_send(std::move(delta))); }

        /** Evaluate the next cycle and return what it published, if anything. */
        [[nodiscard]] std::optional<Value> cycle()
        {
            now_ += MIN_TD;
            static_cast<void>(executor_->view().push_queue_engine().reset_push_update_pending());
            graph().node_at(0).evaluate(now_);
            auto input = input_.view(nullptr, now_);
            input.bind_output(output());
            if (!output().modified()) { return std::nullopt; }
            return capture_delta(input);
        }

        [[nodiscard]] TSOutputView output() { return graph().node_at(0).output(now_); }
        [[nodiscard]] std::size_t  pending() { return *graph().node_at(0).inspection_metrics().pending_items; }
        [[nodiscard]] bool         wakes() { return executor_->view().push_queue_engine().is_push_update_pending(); }

      private:
        [[nodiscard]] GraphView graph() { return executor_->view().graph(); }

        DateTime                          now_{hgraph::testing::wall_now()};
        PushSourceSender                  sender_{};
        TSInput                           input_;
        std::optional<GraphExecutorValue> executor_{};
    };

    /** Reports every copy of a payload, and can hold a payload's destructor. */
    struct PayloadProbe
    {
        std::mutex                   mutex{};
        std::vector<std::thread::id> copied_on{};
        std::latch                   destroying{1};
        std::latch                   release{1};
        std::thread::id              held_thread{};
    };

    struct ProbedPayload
    {
        Int           id{0};
        PayloadProbe *probe{nullptr};

        ProbedPayload() = default;
        ProbedPayload(Int value, PayloadProbe &owner) : id(value), probe(&owner) {}
        ProbedPayload(const ProbedPayload &other) : id(other.id), probe(other.probe) { record_copy(); }
        ProbedPayload(ProbedPayload &&other) noexcept : id(other.id), probe(std::exchange(other.probe, nullptr)) {}
        ProbedPayload &operator=(const ProbedPayload &other)
        {
            id    = other.id;
            probe = other.probe;
            record_copy();
            return *this;
        }
        ProbedPayload &operator=(ProbedPayload &&other) noexcept
        {
            id    = other.id;
            probe = std::exchange(other.probe, nullptr);
            return *this;
        }
        ~ProbedPayload()
        {
            if (probe != nullptr && probe->held_thread == std::this_thread::get_id())
            {
                probe->destroying.count_down();
                probe->release.wait();
            }
        }

        void record_copy() const
        {
            if (probe == nullptr) { return; }
            std::lock_guard lock{probe->mutex};
            probe->copied_on.push_back(std::this_thread::get_id());
        }

        friend bool operator==(const ProbedPayload &lhs, const ProbedPayload &rhs) noexcept { return lhs.id == rhs.id; }
    };
} // namespace

TEST_CASE("bounded push-source queue refuses at capacity and releases on dequeue")
{
    using namespace hgraph;

    const auto *ts_int = ts_type<TS<Int>>();
    const auto *input_schema = hgraph::testing::single_input_schema(*ts_int);
    std::vector<Int> observed;
    std::thread producer;
    std::atomic_bool blocking_send_completed{false};

    PushSourceNodeExtension extension;
    extension.on_start = [&](PushSourceSender sender, const NodeView &, DateTime)
    {
        REQUIRE(sender.try_send(Int{1}));
        CHECK_FALSE(sender.try_send(Int{99}));
        producer = std::thread(
            [sender, &blocking_send_completed]
            {
                sender.send_blocking(Int{2});
                blocking_send_completed = true;
            });
    };
    extension.on_stop = [&](const NodeView &)
    {
        if (producer.joinable())
        {
            producer.join();
        }
    };

    GraphBuilder builder;
    builder.add_node(
        make_push_source_node_with_view(*ts_int, make_push_source_queue_policy(*ts_int, 1), std::move(extension)));
    builder.add_node(hgraph::testing::collecting_scalar_sink<Int>(*input_schema, *ts_int, observed, 2));
    connect_source_to_sink(builder);

    const DateTime start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{1'000'000});
    auto executor = executor_builder.make_executor();
    executor.view().run();

    CHECK(blocking_send_completed);
    const std::vector<Int> expected{Int{1}, Int{2}};
    CHECK(observed == expected);
}

TEST_CASE("blocking push-source sender returns false when stopped")
{
    using namespace hgraph;

    const auto *ts_int = ts_type<TS<Int>>();
    PushSourceSender sender;
    GraphBuilder builder;
    builder.add_node(make_push_source_node(*ts_int, make_push_source_queue_policy(*ts_int, 1),
                                           [&sender](PushSourceSender started) { sender = std::move(started); }));

    const DateTime start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{1'000'000});
    auto executor = executor_builder.make_executor();
    auto graph = executor.view().graph();
    graph.start(start_time);

    REQUIRE(sender.try_send(Int{1}));
    std::promise<void> attempted;
    auto attempted_future = attempted.get_future();
    std::atomic_bool accepted{true};
    std::thread blocked(
        [&]
        {
            attempted.set_value();
            accepted = sender.send_blocking(Int{2});
        });
    attempted_future.wait();
    std::this_thread::sleep_for(std::chrono::milliseconds{10});

    graph.stop(start_time);
    blocked.join();

    CHECK_FALSE(accepted);
    CHECK_FALSE(sender.valid());
    CHECK_FALSE(sender.try_send(Int{3}));
    CHECK_FALSE(sender.send_blocking(Int{4}));
}

TEST_CASE("default and moved-from push-source senders use the stopped sentinel")
{
    using namespace hgraph;

    PushSourceSender stopped;
    CHECK_FALSE(stopped.valid());
    CHECK(stopped.type_realization() == nullptr);
    CHECK_FALSE(stopped.try_send(Int{1}));
    CHECK_FALSE(stopped.send_blocking(Int{2}));

    const auto *ts_int = ts_type<TS<Int>>();
    PushSourceSender sender;
    GraphBuilder builder;
    builder.add_node(make_push_source_node(
        *ts_int, make_push_source_conflating_policy(*ts_int),
        [&sender](PushSourceSender started) { sender = std::move(started); }));

    const DateTime start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{1'000'000});
    auto executor = executor_builder.make_executor();
    auto graph = executor.view().graph();
    graph.start(start_time);

    REQUIRE(sender.valid());
    PushSourceSender live{std::move(sender)};
    CHECK_FALSE(sender.valid());
    CHECK_FALSE(sender.try_send(Int{3}));
    CHECK_FALSE(sender.send_blocking(Int{4}));
    CHECK(live.try_send(Int{5}));

    graph.stop(start_time);
    CHECK_FALSE(live.valid());
    CHECK_FALSE(live.try_send(Int{6}));
    CHECK_FALSE(live.send_blocking(Int{7}));
}

TEST_CASE("blocking push-source sender refuses to wait on the evaluation thread")
{
    using namespace hgraph;

    const auto *ts_int = ts_type<TS<Int>>();
    bool rejected_wait{false};
    GraphBuilder builder;
    builder.add_node(make_push_source_node(*ts_int, make_push_source_queue_policy(*ts_int, 1),
                                           [&rejected_wait](PushSourceSender sender)
                                           {
                                               sender.send_blocking(Int{1});
                                               try
                                               {
                                                   sender.send_blocking(Int{2});
                                               }
                                               catch (const std::logic_error &error)
                                               {
                                                   rejected_wait = std::string_view{error.what()}.contains(
                                                       "graph evaluation thread");
                                               }
                                           }));

    const DateTime start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{1'000'000});
    auto executor = executor_builder.make_executor();
    auto graph = executor.view().graph();
    graph.start(start_time);
    graph.stop(start_time);

    CHECK(rejected_wait);
}

TEST_CASE("burst delivery shares queue admission and emits one pending tuple")
{
    using namespace hgraph;

    const auto *ts_tuple = ts_type<TS<HomogeneousTuple<Int>>>();
    const auto *input_schema = hgraph::testing::single_input_schema(*ts_tuple);
    std::vector<std::vector<Int>> observed;
    std::thread producer;
    std::atomic_bool blocking_send_completed{false};
    bool refused{false};

    PushSourceNodeExtension extension;
    extension.on_start = [&](PushSourceSender sender, const NodeView &, DateTime)
    {
        sender.send_blocking(Int{1});
        sender.send_blocking(Int{2});
        sender.send_blocking(Int{3});
        refused = !sender.try_send(Int{4});
        CHECK_THROWS_AS(sender.try_send(Str{"wrong schema"}), std::invalid_argument);
        producer = std::thread(
            [sender, &blocking_send_completed]
            {
                sender.send_blocking(Int{4});
                blocking_send_completed = true;
            });
    };
    extension.on_stop = [&](const NodeView &)
    {
        if (producer.joinable())
        {
            producer.join();
        }
    };

    GraphBuilder builder;
    builder.add_node(
        make_push_source_node_with_view(*ts_tuple, make_push_source_burst_policy(*ts_tuple, 3), std::move(extension)));
    builder.add_node(collecting_tuple_sink(*input_schema, *ts_tuple, observed, 2));
    connect_source_to_sink(builder);

    const DateTime start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{1'000'000});
    auto executor = executor_builder.make_executor();
    executor.view().run();

    CHECK(refused);
    CHECK(blocking_send_completed);
    REQUIRE(observed.size() == 2);
    const std::vector<Int> expected_first{Int{1}, Int{2}, Int{3}};
    const std::vector<Int> expected_second{Int{4}};
    CHECK(observed[0] == expected_first);
    CHECK(observed[1] == expected_second);
}

TEST_CASE("burst policy rejects non-variadic-tuple output schemas")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_descriptor<Int>::value_meta();
    CHECK_THROWS_AS(make_push_source_burst_policy(*registry.ts(integer)), std::invalid_argument);
    CHECK_THROWS_AS(make_push_source_burst_policy(*registry.ts(registry.list(integer))), std::invalid_argument);
    CHECK_THROWS_AS(make_push_source_burst_policy(*registry.ts(registry.list(integer, 2))), std::invalid_argument);
    CHECK_THROWS_AS(make_push_source_policy(PushSourcePolicyKind::Burst, *integer), std::invalid_argument);
}

TEST_CASE("push-source sender supports concurrent producers")
{
    using namespace hgraph;

    constexpr std::size_t producer_count = 4;
    constexpr std::size_t values_per_producer = 32;
    constexpr std::size_t total_values = producer_count * values_per_producer;

    const auto *ts_int = ts_type<TS<Int>>();
    const auto *input_schema = hgraph::testing::single_input_schema(*ts_int);
    std::vector<Int> observed;
    std::vector<std::thread> producers;

    PushSourceNodeExtension extension;
    extension.on_start = [&](PushSourceSender sender, const NodeView &, DateTime)
    {
        producers.reserve(producer_count);
        for (std::size_t producer = 0; producer < producer_count; ++producer)
        {
            producers.emplace_back(
                [sender, producer]
                {
                    for (std::size_t index = 0; index < values_per_producer; ++index)
                    {
                        sender.send_blocking(Int{static_cast<std::int64_t>(producer * values_per_producer + index)});
                    }
                });
        }
    };
    extension.on_stop = [&](const NodeView &)
    {
        for (auto &producer : producers)
        {
            if (producer.joinable())
            {
                producer.join();
            }
        }
    };

    GraphBuilder builder;
    builder.add_node(
        make_push_source_node_with_view(*ts_int, make_push_source_queue_policy(*ts_int, 16), std::move(extension)));
    builder.add_node(hgraph::testing::collecting_scalar_sink<Int>(*input_schema, *ts_int, observed, total_values));
    connect_source_to_sink(builder);

    const DateTime start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{2'000'000});
    auto executor = executor_builder.make_executor();
    executor.view().run();

    REQUIRE(observed.size() == total_values);
    std::ranges::sort(observed);
    for (std::size_t index = 0; index < total_values; ++index)
    {
        CHECK(observed[index] == Int{static_cast<std::int64_t>(index)});
    }
}

TEST_CASE("conflating push source keeps the TSD keys it has emitted")
{
    using namespace std::string_literals;
    using V = TS<Int>;
    ConflatingSource source{*ts_type<TSD<Str, V>>()};

    source.send(dict_delta<Str, V>({{"a"s, Int{1}}}));
    CHECK(source.cycle() == dict_delta<Str, V>({{"a"s, Int{1}}}));

    source.send(dict_delta<Str, V>({{"b"s, Int{2}}}));
    CHECK(source.cycle() == dict_delta<Str, V>({{"b"s, Int{2}}}));

    // One cycle: "c" comes and goes, "a" is removed, "b" changes.
    source.send(dict_delta<Str, V>({{"c"s, Int{3}}}));
    source.send(dict_delta<Str, V>({}, {"a"s, "c"s}));
    source.send(dict_delta<Str, V>({{"b"s, Int{4}}}));
    CHECK(source.cycle() == dict_delta<Str, V>({{"b"s, Int{4}}}, {"a"s}));

    // A plain value is replaced whole, so removing and re-adding a key merges.
    source.send(dict_delta<Str, V>({}, {"b"s}));
    source.send(dict_delta<Str, V>({{"b"s, Int{5}}}));
    CHECK(source.cycle() == dict_delta<Str, V>({{"b"s, Int{5}}}));
    CHECK_FALSE(source.wakes());
}

TEST_CASE("conflating push source keeps the TSS members it has emitted")
{
    ConflatingSource source{*ts_type<TSS<Int>>()};

    source.send(set_delta<Int>({1}, {}));
    CHECK(source.cycle() == set_delta<Int>({1}, {}));
    source.send(set_delta<Int>({2}, {}));
    CHECK(source.cycle() == set_delta<Int>({2}, {}));
    source.send(set_delta<Int>({3}, {}));
    source.send(set_delta<Int>({}, {1, 3}));
    CHECK(source.cycle() == set_delta<Int>({}, {1}));
}

TEST_CASE("conflating push source checks a strict removal against its output")
{
    using namespace std::string_literals;
    using V = TS<Int>;
    const auto remove_strict = [](Str key) {
        return static_node_detail::build_dict_delta<Str, V>({}, {}, {std::move(key)});
    };
    ConflatingSource source{*ts_type<TSD<Str, V>>()};

    source.send(dict_delta<Str, V>({{"a"s, Int{1}}}));
    CHECK(source.cycle().has_value());
    source.send(remove_strict("a"s));
    CHECK(source.cycle() == dict_delta<Str, V>({}, {"a"s}));

    // A key added earlier in the same cycle counts as held.
    source.send(dict_delta<Str, V>({{"b"s, Int{2}}}));
    source.send(remove_strict("b"s));
    CHECK_FALSE(source.cycle().has_value());

    // The sender cannot know what the output holds; the graph reports it.
    source.send(remove_strict("a"s));
    CHECK_THROWS(source.cycle());
}

TEST_CASE("conflating push source does not tick for a send with no effect")
{
    using namespace std::string_literals;
    using V = TS<Int>;
    ConflatingSource source{*ts_type<TSD<Str, V>>()};

    source.send(dict_delta<Str, V>({{"a"s, Int{1}}}));
    CHECK(source.cycle().has_value());
    source.send(dict_delta<Str, V>({}, {"missing"s}));
    CHECK_FALSE(source.cycle().has_value());
    CHECK(source.pending() == 0);
}

TEST_CASE("conflating push source holds one pending value for a TS")
{
    ConflatingSource source{*ts_type<TS<Int>>()};

    for (Int value : {1, 2, 3}) { source.send(Value{value}); }
    CHECK(source.pending() == 1);
    CHECK(source.cycle() == Value{Int{3}});
}

TEST_CASE("conflating push source re-adds a removed key without its old fields")
{
    using namespace std::string_literals;
    using Quote = TSB<"ConflatedQuote", Field<"bid", TS<Int>>, Field<"ask", TS<Int>>>;
    ConflatingSource source{*ts_type<TSD<Str, Quote>>()};

    source.send(dict_delta<Str, Quote>({{"a"s, tsb_delta<Quote>(Int{1}, Int{2})}}));
    CHECK(source.cycle().has_value());

    // The removed child is retained until the cycle ends, so the re-add waits.
    const auto readded = dict_delta<Str, Quote>({{"a"s, tsb_delta<Quote>(Int{3}, std::nullopt)}});
    source.send(dict_delta<Str, Quote>({}, {"a"s}));
    source.send(Value{readded});
    CHECK(source.cycle() == dict_delta<Str, Quote>({}, {"a"s}));
    CHECK(source.wakes());

    CHECK(source.cycle() == readded);
    CHECK_FALSE(source.wakes());
    const auto output = source.output();
    const auto dict   = output.as_dict();
    const auto child  = dict.at(Value{Str{"a"}}.view());
    const auto fields = child.as_bundle();
    CHECK_FALSE(fields.at(1).valid());
}

TEST_CASE("conflating push source replaces a removed TS key in one cycle")
{
    using namespace std::string_literals;
    using V = TS<Int>;
    ConflatingSource source{*ts_type<TSD<Str, V>>()};

    source.send(dict_delta<Str, V>({{"k"s, Int{1}}}));
    CHECK(source.cycle().has_value());

    // A TS child is written whole, so nothing old can show and the re-add merges.
    source.send(dict_delta<Str, V>({}, {"k"s}));
    source.send(dict_delta<Str, V>({{"k"s, Int{5}}}));
    CHECK(source.cycle() == dict_delta<Str, V>({{"k"s, Int{5}}}));
    CHECK_FALSE(source.wakes());
    CHECK(source.pending() == 0);
}

TEST_CASE("conflating push source gives each window sample its own cycle")
{
    using Sampled = TSB<"ConflatedSampled", Field<"window", TSW<Int, 3, 1>>, Field<"last", TS<Int>>>;
    const auto sample = [](std::optional<Int> window, std::optional<Int> last) {
        return window ? tsb_delta<Sampled>(window_delta<Int>(window), last)
                      : tsb_delta<Sampled>(std::nullopt, last);
    };
    ConflatingSource source{*ts_type<Sampled>()};

    // The second sample conflicts, so its whole delta waits, and so does the
    // scalar sent after it.
    source.send(sample(1, 10));
    source.send(sample(std::nullopt, 11));
    source.send(sample(2, 12));
    source.send(sample(std::nullopt, 13));
    CHECK(source.cycle() == sample(1, 11));
    CHECK(source.pending() == 2);
    CHECK(source.wakes());

    // A later send stays behind what is already waiting.
    source.send(sample(3, 14));
    CHECK(source.cycle() == sample(2, 13));
    CHECK(source.cycle() == sample(3, 14));
    CHECK_FALSE(source.wakes());
    CHECK(source.pending() == 0);
}

TEST_CASE("conflating push source never copies a payload on the sending thread")
{
    auto       &registry = TypeRegistry::instance();
    const auto *ts       = registry.ts(registry.register_scalar<ProbedPayload>("ProbedPayload"));

    PayloadProbe    probe;
    std::thread::id sending_thread;
    {
        ConflatingSource source{*ts};
        std::thread      producer([&] {
            sending_thread = std::this_thread::get_id();
            source.send(Value{ProbedPayload{1, probe}});
            source.send(Value{ProbedPayload{2, probe}});
        });
        producer.join();
        CHECK(source.cycle().has_value());
    }
    CHECK(std::ranges::count(probe.copied_on, sending_thread) == 0);
}

// Without the fix ``stop`` waits for a sender that is waiting for ``stop``, so
// a regression here hangs rather than failing a check.
TEST_CASE("stopping a push source does not wait for a refused payload to be destroyed")
{
    auto       &registry = TypeRegistry::instance();
    const auto *ts       = registry.ts(registry.register_scalar<ProbedPayload>("ProbedPayload"));

    PayloadProbe            queued;
    PayloadProbe            refused;
    PushSourceSender        sender;
    PushSourceNodeExtension extension;
    extension.on_start = [&](PushSourceSender started, const NodeView &, DateTime) {
        sender = std::move(started);
        REQUIRE(sender.try_send(ProbedPayload{1, queued}));  // the queue is now full
    };
    // The stop callback runs only once stop has finished waiting for senders.
    extension.on_stop = [&](const NodeView &) { refused.release.count_down(); };

    GraphBuilder builder;
    builder.add_node(
        make_push_source_node_with_view(*ts, make_push_source_queue_policy(*ts, 1), std::move(extension)));

    const DateTime       start_time = hgraph::testing::wall_now();
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .mode(GraphExecutorMode::RealTime)
        .start_time(start_time)
        .end_time(start_time + TimeDelta{1'000'000});
    auto executor = executor_builder.make_executor();
    auto graph    = executor.view().graph();
    graph.start(start_time);

    bool        accepted = true;
    std::thread producer([&] {
        refused.held_thread = std::this_thread::get_id();
        accepted            = sender.try_send(ProbedPayload{2, refused});
    });
    refused.destroying.wait();
    graph.stop(start_time);
    producer.join();

    CHECK_FALSE(accepted);
}
