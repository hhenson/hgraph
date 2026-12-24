#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/runtime/graph_diagnostics.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>

#include <arrow/api.h>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace
{
    using namespace hgraph;

    struct DiagnosticsSink
    {
        static void eval(In<"value", TsVar<"S">>) {}
    };

    struct InspectAddOne
    {
        static constexpr auto name = "inspect_add_one";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> value)
        {
            using namespace hgraph::stdlib::syntax;
            return (value + Int{1}).as<TS<Int>>();
        }
    };

    struct DiagnosticsGraph
    {
        static constexpr auto name = "inspection_graph";

        static void compose(Wiring &w)
        {
            auto scalar = wire<stdlib::const_, TS<Int>>(w, Int{3});
            wire<DiagnosticsSink>(w, nested_<InspectAddOne>(w, scalar));

            auto dict = wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({
                       {Str{"a"}, Int{1}},
                       {Str{"b"}, Int{2}},
                       {Str{"c"}, Int{3}},
                   }));
            wire<DiagnosticsSink>(w, wire<stdlib::const_, TSS<Int>>(
                w, stdlib::make_set<Int>({Int{1}, Int{2}, Int{3}})));
            wire<DiagnosticsSink>(w, wire<stdlib::to_window>(w, scalar, Int{64}, Int{1}));
            wire<DiagnosticsSink>(w, wire<stdlib::map_>(w, fn<InspectAddOne>(), dict));
            wire<DiagnosticsSink>(w, wire<stdlib::mesh_>(w, fn<InspectAddOne>(), dict));
            wire<DiagnosticsSink>(w, wire<stdlib::reduce_>(w, fn<stdlib::add_>(), dict));

            auto ordered = wire<stdlib::const_, TSD<Int, TS<Int>>>(
                w, stdlib::make_map<Int, Int>({
                       {Int{0}, Int{1}},
                       {Int{1}, Int{2}},
                       {Int{2}, Int{3}},
                   }));
            auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
            wire<DiagnosticsSink>(w, wire<stdlib::reduce_>(
                w, fn<stdlib::add_>(), ordered, zero, Bool{false}));

            auto key = wire<stdlib::const_, TS<Str>>(w, Str{"active"});
            wire<DiagnosticsSink>(w, wire<stdlib::switch_>(
                w, key,
                stdlib::switch_cases({
                    {Value{Str{"active"}}, fn<InspectAddOne>()},
                }),
                scalar));
        }
    };

    // RFC 0050: one source ticks a value that holds a payload, the other a
    // value that holds nothing.
    struct DiagnosticsOptionalSource
    {
        static constexpr auto name = "diagnostics_optional_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<TS<Optional<Int>>> out) { out.set(Int{42}); }
    };

    struct DiagnosticsNullSource
    {
        static constexpr auto name = "diagnostics_null_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<TS<Optional<Int>>> out) { out.set(Null); }
    };

    // A type too long for the codecs, which would not read it back.
    struct DiagnosticsTypeSource
    {
        static constexpr auto name = "diagnostics_type_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<TS<TypeCarrier>> out)
        {
            std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
            for (int index = 0; index < 60; ++index)
            {
                fields.emplace_back("field_name_" + std::to_string(index), ts_type<TS<Int>>());
            }
            out.set(TypeCarrier::of_ts(TypeRegistry::instance().un_named_tsb(fields)));
        }
    };

    struct DiagnosticsTypeGraph
    {
        static constexpr auto name = "diagnostics_type_graph";
        static void compose(Wiring &w) { wire<DiagnosticsSink>(w, wire<DiagnosticsTypeSource>(w)); }
    };

    struct DiagnosticsOptionalGraph
    {
        static constexpr auto name = "diagnostics_optional_graph";

        static void compose(Wiring &w)
        {
            wire<DiagnosticsSink>(w, wire<DiagnosticsOptionalSource>(w));
            wire<DiagnosticsSink>(w, wire<DiagnosticsNullSource>(w));
        }
    };

    struct DiagnosticsRefSource
    {
        static constexpr auto name = "diagnostics_ref_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<TS<Int>> out) { out.set(Int{42}); }
    };

    struct DiagnosticsRefPublisher
    {
        static constexpr auto name = "diagnostics_ref_publisher";
        static constexpr bool schedule_on_start = true;

        static void eval(In<"value", TS<Int>> value,
                         Out<REF<TS<Int>>> out)
        {
            out.set(value.reference());
        }
    };

    struct DiagnosticsRefGraph
    {
        static constexpr auto name = "diagnostics_ref_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<DiagnosticsRefSource>(w);
            wire<DiagnosticsSink>(w, wire<DiagnosticsRefPublisher>(w, value));
        }
    };

    struct DiagnosticsRefConsumer
    {
        static constexpr auto name = "diagnostics_ref_consumer";

        static void eval(In<"value", REF<TS<Int>>> value)
        {
            static_cast<void>(value.value());
        }
    };

    struct DiagnosticsRefNavigationGraph
    {
        static constexpr auto name = "diagnostics_ref_navigation_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<DiagnosticsRefSource>(w);
            auto reference = wire<DiagnosticsRefPublisher>(w, value);
            static_cast<void>(wire<DiagnosticsRefConsumer>(w, reference));
        }
    };

    struct DiagnosticsNestedRefPublisher
    {
        static constexpr auto name = "diagnostics_nested_ref_publisher";

        static void eval(In<"value", TS<Int>> value,
                         Out<TSD<Str, REF<TS<Int>>>> out)
        {
            out.set(Str{"selected"}, value.reference());
        }
    };

    struct DiagnosticsNestedRefGraph
    {
        static constexpr auto name = "diagnostics_nested_ref_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<DiagnosticsRefSource>(w);
            wire<DiagnosticsSink>(w, wire<DiagnosticsNestedRefPublisher>(w, value));
        }
    };

    // How many keys the wide publisher below emits; set by the test before it
    // builds the graph.
    std::int64_t diagnostics_wide_key_count = 0;

    struct DiagnosticsWideRefPublisher
    {
        static constexpr auto name = "diagnostics_wide_ref_publisher";

        static void eval(In<"value", TS<Int>> value,
                         Out<TSD<Int, REF<TS<Int>>>> out)
        {
            for (std::int64_t key = 0; key < diagnostics_wide_key_count; ++key)
            {
                out.set(Int{key}, value.reference());
            }
        }
    };

    struct DiagnosticsWideRefGraph
    {
        static constexpr auto name = "diagnostics_wide_ref_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<DiagnosticsRefSource>(w);
            wire<DiagnosticsSink>(w, wire<DiagnosticsWideRefPublisher>(w, value));
        }
    };

    using DiagnosticsRefBundle = TSB<"DiagnosticsRefBundle",
                                     Field<"a", TS<Int>>,
                                     Field<"b", TS<Str>>>;

    struct DiagnosticsPartialBundleSource
    {
        static constexpr auto name = "diagnostics_partial_bundle_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<DiagnosticsRefBundle> out)
        {
            out.field<"a">().set(Int{42});
        }
    };

    struct DiagnosticsBundleRefPublisher
    {
        static constexpr auto name = "diagnostics_bundle_ref_publisher";

        static void eval(In<"value", REF<DiagnosticsRefBundle>> value,
                         Out<REF<DiagnosticsRefBundle>> out)
        {
            out.set(value.value());
        }
    };

    struct DiagnosticsBundleRefGraph
    {
        static constexpr auto name = "diagnostics_bundle_ref_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<DiagnosticsPartialBundleSource>(w);
            wire<DiagnosticsSink>(w, wire<DiagnosticsBundleRefPublisher>(w, value));
        }
    };

    struct DiagnosticsFieldRefGraph
    {
        static constexpr auto name = "diagnostics_field_ref_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<DiagnosticsPartialBundleSource>(w);
            wire<DiagnosticsSink>(w, wire<DiagnosticsRefPublisher>(
                w, Port<TS<Int>>{w, value.node(), {0}}));
        }
    };

    using DiagnosticsNestedTableBundle =
        TSB<"DiagnosticsNestedTableBundle",
            Field<"data", TSD<Str, TS<Str>>>,
            Field<"name", TS<Str>>>;

    struct DiagnosticsNestedTableSource
    {
        static constexpr auto name = "diagnostics_nested_table_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<DiagnosticsNestedTableBundle> out)
        {
            out.field<"data">().set(Str{"k"}, Str{"z"});
            out.field<"name">().set(Str{"z"});
        }
    };

    struct DiagnosticsNestedTablePublisher
    {
        static constexpr auto name = "diagnostics_nested_table_publisher";

        static void eval(
            In<"value", REF<DiagnosticsNestedTableBundle>> value,
            Out<TSD<Str, REF<DiagnosticsNestedTableBundle>>> out)
        {
            out.set(Str{"request"}, value.value());
        }
    };

    struct DiagnosticsNestedTableGraph
    {
        static constexpr auto name = "diagnostics_nested_table_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<DiagnosticsNestedTableSource>(w);
            wire<DiagnosticsSink>(w, wire<DiagnosticsNestedTablePublisher>(w, value));
        }
    };

    void require_arrow(const arrow::Status &status)
    {
        if (!status.ok()) { throw std::runtime_error(status.ToString()); }
    }

    [[nodiscard]] Frame diagnostics_frame()
    {
        arrow::Int64Builder builder;
        require_arrow(builder.AppendValues(std::vector<std::int64_t>{1, 2}));
        std::shared_ptr<arrow::Array> values;
        require_arrow(builder.Finish(&values));
        return Frame{arrow::Table::Make(
            arrow::schema({arrow::field("value", arrow::int64())}),
            {std::move(values)})};
    }

    struct DiagnosticsFrameSource
    {
        static constexpr auto name = "diagnostics_frame_source";
        static constexpr bool schedule_on_start = true;

        static void eval(Out<TS<Frame>> out) { out.set(diagnostics_frame()); }
    };

    struct DiagnosticsFrameGraph
    {
        static constexpr auto name = "diagnostics_frame_graph";

        static void compose(Wiring &w)
        {
            wire<DiagnosticsSink>(w, wire<DiagnosticsFrameSource>(w));
        }
    };

    struct SnapshotCapture final : LifecycleObserver
    {
        explicit SnapshotCapture(GraphDiagnostics &diagnostics_) : diagnostics(diagnostics_) {}

        void on_after_graph_evaluation(const GraphView &graph) override
        {
            if (graph.is_root()) { live = diagnostics.snapshot(); }
        }

        GraphDiagnostics &diagnostics;
        std::optional<GraphDiagnosticsSnapshot> live{};
    };

    struct ActiveResetProbe final : LifecycleObserver
    {
        explicit ActiveResetProbe(GraphDiagnostics &diagnostics_) : diagnostics(diagnostics_) {}

        void on_after_start_graph(const GraphView &graph) override
        {
            if (graph.is_root()) { rejected = throws_logic_error(); }
        }

        [[nodiscard]] bool throws_logic_error()
        {
            try
            {
                diagnostics.reset();
            }
            catch (const std::logic_error &)
            {
                return true;
            }
            return false;
        }

        GraphDiagnostics &diagnostics;
        bool rejected{false};
    };

    [[nodiscard]] const GraphDiagnosticEntry &entry_containing(
        const GraphDiagnosticsSnapshot &snapshot, std::string_view label)
    {
        const auto found = std::ranges::find_if(
            snapshot.entries, [&](const GraphDiagnosticEntry &entry) {
                return entry.label.contains(label);
            });
        REQUIRE(found != snapshot.entries.end());
        return *found;
    }
}  // namespace

TEST_CASE("diagnostics: native snapshots own hierarchy, timings, schedules and storage")
{
    stdlib::register_standard_operators();
    GraphDiagnostics diagnostics;
    SnapshotCapture capture{diagnostics};

    {
        GraphExecutorBuilder builder;
        builder.graph_builder(build_graph<DiagnosticsGraph>())
            .add_lifecycle_observer(&diagnostics)
            .add_lifecycle_observer(&capture);
        GraphExecutorValue executor = builder.make_executor();
        executor.view().run();
    }

    REQUIRE(capture.live.has_value());
    const GraphDiagnosticsSnapshot &live = *capture.live;
    CHECK(live.graph_cycles == 1);
    CHECK(live.planned_bytes > 0);
    CHECK(live.dynamic_live_bytes > 0);
    CHECK(live.dynamic_reserved_bytes >= live.dynamic_live_bytes);
    CHECK(live.peak_dynamic_reserved_bytes >= live.dynamic_reserved_bytes);
    CHECK_FALSE(live.entries.empty());

    const GraphDiagnosticEntry &root = entry_containing(live, "inspection_graph");
    CHECK(root.kind == GraphDiagnosticEntityKind::Graph);
    CHECK(root.parent_id == 0);
    CHECK(root.started);
    CHECK(root.evaluation.count == 1);
    CHECK_FALSE(root.children.empty());
    CHECK_FALSE(root.schema_label.empty());

    const GraphDiagnosticEntry &map = entry_containing(live, "map");
    CHECK(map.kind == GraphDiagnosticEntityKind::Node);
    CHECK(map.node_kind == NodeKind::Nested);
    CHECK(map.storage.nested_graph_count == 3);
    CHECK(map.storage.nested_graph_capacity >= map.storage.nested_graph_count);
    CHECK(map.storage.dynamic_reserved_bytes > 0);

    const GraphDiagnosticEntry &mesh = entry_containing(live, "mesh");
    CHECK(mesh.storage.nested_graph_count == 3);
    CHECK(mesh.storage.dynamic_reserved_bytes > 0);

    const GraphDiagnosticEntry &switched = entry_containing(live, "switch");
    CHECK(switched.storage.nested_graph_count == 1);
    CHECK(switched.storage.nested_graph_capacity == 2);
    CHECK(switched.storage.dynamic_live_bytes > 0);
    CHECK(switched.storage.dynamic_reserved_bytes >=
          switched.storage.dynamic_live_bytes);

    const auto keyed_output_nodes = std::ranges::count_if(
        live.entries, [](const GraphDiagnosticEntry &entry) {
            return entry.kind == GraphDiagnosticEntityKind::Node &&
                   entry.storage.nested_graph_capacity == 0 &&
                   entry.storage.dynamic_reserved_bytes > 0;
        });
    CHECK(keyed_output_nodes >= 2);

    const GraphDiagnosticEntry &window = entry_containing(live, "to_window");
    CHECK(window.storage.dynamic_live_bytes > 0);
    CHECK(window.storage.dynamic_reserved_bytes > window.storage.dynamic_live_bytes);

    for (const GraphDiagnosticEntry &entry : live.entries)
    {
        if (entry.parent_id == 0) { continue; }
        const auto parent = std::ranges::find(
            live.entries, entry.parent_id, &GraphDiagnosticEntry::id);
        REQUIRE(parent != live.entries.end());
        CHECK(std::ranges::find(parent->children, entry.id) !=
              parent->children.end());
    }

    const GraphDiagnosticsSnapshot stopped = diagnostics.snapshot();
    CHECK(stopped.entries.size() == live.entries.size());
    CHECK(stopped.dynamic_live_bytes == 0);
    CHECK(stopped.dynamic_reserved_bytes == 0);
    CHECK(stopped.peak_dynamic_reserved_bytes > 0);
    CHECK(std::ranges::all_of(stopped.entries, [](const GraphDiagnosticEntry &entry) {
        return entry.stopped;
    }));

    const GraphDiagnosticsSnapshot repeated = diagnostics.snapshot();
    CHECK(repeated.entries.size() == stopped.entries.size());
    CHECK(repeated.peak_dynamic_reserved_bytes ==
          stopped.peak_dynamic_reserved_bytes);
}

TEST_CASE("diagnostics: copies share snapshots and reset clears owned history")
{
    stdlib::register_standard_operators();
    GraphDiagnostics diagnostics;
    GraphDiagnostics retained = diagnostics;

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    REQUIRE_FALSE(retained.snapshot().entries.empty());
    retained.reset();
    CHECK(diagnostics.snapshot().entries.empty());
}

TEST_CASE("diagnostics: reset rejects active graph state")
{
    stdlib::register_standard_operators();
    GraphDiagnostics diagnostics;
    ActiveResetProbe reset_probe{diagnostics};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsGraph>())
        .add_lifecycle_observer(&diagnostics)
        .add_lifecycle_observer(&reset_probe);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    CHECK(reset_probe.rejected);
    CHECK_FALSE(diagnostics.snapshot().entries.empty());
}

TEST_CASE("diagnostics: endpoint value capture is explicit and owned")
{
    stdlib::register_standard_operators();
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const auto rendered = std::ranges::find_if(
        snapshot.entries, [](const GraphDiagnosticEntry &entry) {
            return entry.kind == GraphDiagnosticEntityKind::Node &&
                   entry.output.available && entry.output.valid &&
                   !entry.output.json.empty();
        });
    REQUIRE(rendered != snapshot.entries.end());
    CHECK(rendered->output.error.empty());
    CHECK_FALSE(rendered->output.schema_label.empty());
}

TEST_CASE("diagnostics: an Optional value renders as its payload, or as null")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsOptionalGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &held = entry_containing(
        snapshot, "diagnostics_optional_source");
    CHECK(held.output.available);
    CHECK(held.output.valid);
    INFO(held.output.error);
    CHECK(held.output.error.empty());
    CHECK(held.output.json == "42");

    // A tick whose value holds nothing is valid, and renders as null.
    const GraphDiagnosticEntry &nothing = entry_containing(
        snapshot, "diagnostics_null_source");
    CHECK(nothing.output.available);
    CHECK(nothing.output.valid);
    INFO(nothing.output.error);
    CHECK(nothing.output.error.empty());
    CHECK(nothing.output.json == "null");
}

TEST_CASE("diagnostics: reference values render the referenced output")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsRefGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &publisher = entry_containing(
        snapshot, "diagnostics_ref_publisher");
    const GraphDiagnosticEntry &source = entry_containing(
        snapshot, "diagnostics_ref_source");
    CHECK(publisher.output.available);
    CHECK(publisher.output.valid);
    INFO(publisher.output.error);
    CHECK(publisher.output.error.empty());
    CHECK(publisher.output.json == "42");
    CHECK(publisher.output.target_node_ids ==
          std::vector<std::uint64_t>{source.id});
    REQUIRE(publisher.output.targets.size() == 1);
    CHECK(publisher.output.targets[0].source_path.empty());
    CHECK(publisher.output.targets[0].node_id == source.id);
    CHECK(publisher.output.targets[0].target_path.empty());
    REQUIRE(publisher.output.frame.has_value());
    CHECK(publisher.output.frame.table->ColumnNames() ==
          std::vector<std::string>{"value"});
    CHECK(static_cast<const arrow::Int64Array &>(
              *publisher.output.frame.table->column(0)->chunk(0))
              .Value(0) == 42);
}

TEST_CASE("diagnostics: REF inputs retain direct and dereferenced navigation")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsRefNavigationGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &source = entry_containing(
        snapshot, "diagnostics_ref_source");
    const GraphDiagnosticEntry &publisher = entry_containing(
        snapshot, "diagnostics_ref_publisher");
    const GraphDiagnosticEntry &consumer = entry_containing(
        snapshot, "diagnostics_ref_consumer");

    REQUIRE(consumer.input.bound_targets.size() == 1);
    CHECK(consumer.input.bound_targets[0].source_path ==
          std::vector<std::string>{R"("value")"});
    CHECK(consumer.input.bound_targets[0].node_id == publisher.id);
    CHECK(consumer.input.bound_targets[0].target_path.empty());

    REQUIRE(consumer.input.targets.size() == 1);
    CHECK(consumer.input.targets[0].source_path ==
          std::vector<std::string>{R"("value")"});
    CHECK(consumer.input.targets[0].node_id == source.id);
    CHECK(consumer.input.targets[0].target_path.empty());
}

TEST_CASE("diagnostics: reference values nested in containers render their targets")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsNestedRefGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &publisher = entry_containing(
        snapshot, "diagnostics_nested_ref_publisher");
    const GraphDiagnosticEntry &source = entry_containing(
        snapshot, "diagnostics_ref_source");
    CHECK(publisher.output.available);
    CHECK(publisher.output.valid);
    CHECK(publisher.output.error.empty());
    CHECK(publisher.output.json == R"({"selected":42})");
    CHECK(publisher.output.target_node_ids ==
          std::vector<std::uint64_t>{source.id});
    REQUIRE(publisher.output.targets.size() == 1);
    CHECK(publisher.output.targets[0].source_path ==
          std::vector<std::string>{R"("selected")"});
    CHECK(publisher.output.targets[0].node_id == source.id);
    CHECK(publisher.output.targets[0].target_path.empty());
    REQUIRE(publisher.output.frame.has_value());
    CHECK(publisher.output.frame.table->ColumnNames() ==
          std::vector<std::string>{"__key_1_removed__", "__key_1__",
                                   "value"});
    CHECK_FALSE(static_cast<const arrow::BooleanArray &>(
                    *publisher.output.frame.table->column(0)->chunk(0))
                    .Value(0));
    CHECK(static_cast<const arrow::StringArray &>(
              *publisher.output.frame.table->column(1)->chunk(0))
              .GetString(0) == "selected");
    CHECK(static_cast<const arrow::Int64Array &>(
              *publisher.output.frame.table->column(2)->chunk(0))
              .Value(0) == 42);
}

TEST_CASE("diagnostics: many references to one node list the node once and every path")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    diagnostics_wide_key_count = 5;
    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsWideRefGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &publisher = entry_containing(
        snapshot, "diagnostics_wide_ref_publisher");
    const GraphDiagnosticEntry &source = entry_containing(
        snapshot, "diagnostics_ref_source");
    CHECK(publisher.output.error.empty());
    // Five keys lead to the same node: the node is named once, and each key
    // keeps its own navigation record.
    CHECK(publisher.output.target_node_ids ==
          std::vector<std::uint64_t>{source.id});
    REQUIRE(publisher.output.targets.size() == 5);
    std::vector<std::vector<std::string>> paths;
    for (const GraphDiagnosticTarget &target : publisher.output.targets)
    {
        CHECK(target.node_id == source.id);
        CHECK(target.target_path.empty());
        paths.push_back(target.source_path);
    }
    std::ranges::sort(paths);
    CHECK(std::ranges::adjacent_find(paths) == paths.end());
    CHECK(paths.front() == std::vector<std::string>{R"("0")"});
    CHECK(paths.back() == std::vector<std::string>{R"("4")"});
}

TEST_CASE("diagnostics: value capture cost is linear in the keys of a collection",
          "[.][diagnostics-scaling]")
{
    const auto run_ms = [](std::int64_t keys, bool capture_values) {
        GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
            .recent_window = 4,
            .capture_values = capture_values,
        }};
        diagnostics_wide_key_count = keys;
        GraphExecutorBuilder builder;
        builder.graph_builder(build_graph<DiagnosticsWideRefGraph>())
            .add_lifecycle_observer(&diagnostics);
        GraphExecutorValue executor = builder.make_executor();
        const auto started = std::chrono::steady_clock::now();
        executor.view().run();
        const double elapsed = std::chrono::duration<double, std::milli>(
            std::chrono::steady_clock::now() - started).count();
        if (capture_values)
        {
            const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
            const GraphDiagnosticEntry &publisher = entry_containing(
                snapshot, "diagnostics_wide_ref_publisher");
            REQUIRE(publisher.output.targets.size() ==
                    static_cast<std::size_t>(keys));
        }
        return elapsed;
    };

    std::printf("%10s %14s %14s %16s\n", "keys", "capture_ms", "no_capture_ms",
                "capture_us_per_key");
    for (const std::int64_t keys : {2'000, 4'000, 8'000, 16'000, 32'000})
    {
        const double without = run_ms(keys, false);
        const double with = run_ms(keys, true);
        std::printf("%10lld %14.2f %14.2f %16.3f\n",
                    static_cast<long long>(keys), with, without,
                    (with - without) * 1000.0 / static_cast<double>(keys));
    }
}

TEST_CASE("diagnostics: partial composite references preserve invalid fields")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsBundleRefGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &publisher = entry_containing(
        snapshot, "diagnostics_bundle_ref_publisher");
    CHECK(publisher.output.available);
    CHECK(publisher.output.valid);
    CHECK(publisher.output.error.empty());
    CHECK(publisher.output.json == R"({"a":42,"b":null})");
    const auto a_target = std::ranges::find_if(
        publisher.output.targets,
        [](const GraphDiagnosticTarget &target) {
            return target.source_path ==
                   std::vector<std::string>{R"("a")"};
        });
    REQUIRE(a_target != publisher.output.targets.end());
    REQUIRE(publisher.output.frame.has_value());
    CHECK(publisher.output.frame.table->ColumnNames() ==
          std::vector<std::string>{"a", "b"});
    CHECK(static_cast<const arrow::Int64Array &>(
              *publisher.output.frame.table->column(0)->chunk(0))
              .Value(0) == 42);
    CHECK(publisher.output.frame.table->column(1)->chunk(0)->IsNull(0));
}

TEST_CASE("diagnostics: navigation retains the referenced output child path")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsFieldRefGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &publisher = entry_containing(
        snapshot, "diagnostics_ref_publisher");
    const GraphDiagnosticEntry &source = entry_containing(
        snapshot, "diagnostics_partial_bundle_source");
    REQUIRE(publisher.output.targets.size() == 1);
    CHECK(publisher.output.targets[0].source_path.empty());
    CHECK(publisher.output.targets[0].node_id == source.id);
    CHECK(publisher.output.targets[0].target_path ==
          std::vector<std::string>{R"("a")"});
}

TEST_CASE("diagnostics: frame capture retains an owned immutable table handle")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsFrameGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &source = entry_containing(
        snapshot, "diagnostics_frame_source");
    CHECK(source.output.available);
    CHECK(source.output.valid);
    CHECK(source.output.error.empty());
    CHECK(source.output.json == R"("frame[2 x 1]")");
    REQUIRE(source.output.frame.has_value());
    CHECK(source.output.frame.table->num_rows() == 2);
    CHECK(source.output.frame.table->num_columns() == 1);
}

TEST_CASE("diagnostics: table capture flattens nested TSDs through references")
{
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsNestedTableGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &publisher = entry_containing(
        snapshot, "diagnostics_nested_table_publisher");
    INFO(publisher.output.table_error);
    REQUIRE(publisher.output.error.empty());
    REQUIRE(publisher.output.table_error.empty());
    REQUIRE(publisher.output.frame.has_value());
    CHECK(publisher.output.frame.table->ColumnNames() ==
          std::vector<std::string>{
              "__key_1_removed__", "__key_1__",
              "data.__key_2_removed__", "data.__key_2__", "data.value",
              "name"});
    REQUIRE(publisher.output.frame.table->num_rows() == 1);
    CHECK_FALSE(static_cast<const arrow::BooleanArray &>(
                    *publisher.output.frame.table->column(0)->chunk(0))
                    .Value(0));
    CHECK(static_cast<const arrow::StringArray &>(
              *publisher.output.frame.table->column(1)->chunk(0))
              .GetString(0) == "request");
    CHECK_FALSE(static_cast<const arrow::BooleanArray &>(
                    *publisher.output.frame.table->column(2)->chunk(0))
                    .Value(0));
    CHECK(static_cast<const arrow::StringArray &>(
              *publisher.output.frame.table->column(3)->chunk(0))
              .GetString(0) == "k");
    CHECK(static_cast<const arrow::StringArray &>(
              *publisher.output.frame.table->column(4)->chunk(0))
              .GetString(0) == "z");
    CHECK(static_cast<const arrow::StringArray &>(
              *publisher.output.frame.table->column(5)->chunk(0))
              .GetString(0) == "z");
}

TEST_CASE("diagnostics: a type renders as its name, however long")
{
    stdlib::register_standard_operators();
    GraphDiagnostics diagnostics{GraphDiagnosticsOptions{
        .recent_window = 4,
        .capture_values = true,
    }};

    GraphExecutorBuilder builder;
    builder.graph_builder(build_graph<DiagnosticsTypeGraph>())
        .add_lifecycle_observer(&diagnostics);
    GraphExecutorValue executor = builder.make_executor();
    executor.view().run();

    const GraphDiagnosticsSnapshot snapshot = diagnostics.snapshot();
    const GraphDiagnosticEntry &type = entry_containing(snapshot, "diagnostics_type_source");
    INFO(type.output.error);
    CHECK(type.output.error.empty());
    CHECK(type.output.json.size() > 1024);
    CHECK(type.output.json.starts_with("\"ts:TSB{field_name_0:"));
}
