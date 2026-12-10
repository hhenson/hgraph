// Runtime diagnostics: GraphView::dump() and root-boundary node identity on
// escaping exceptions (docs/source/developer_guide/architecture.rst,
// Diagnostics). Exceptions caught by per-node capture / try_except_ keep their
// original message — that contract is covered by test_error_handling.cpp; here
// we cover the annotate-once-at-the-root path.

#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/debug_descriptor.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/static_node.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <exception>
#include <span>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    struct ThrowOnNegative
    {
        static constexpr auto name = "introspection_thrower";
        static void           eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (x.value() < 0) { throw std::runtime_error("boom"); }
            out.set(x.value() * 2);
        }
    };

    struct ThrowingGraph
    {
        static constexpr auto name = "introspection_throwing_graph";
        static void           compose(Wiring &w)
        {
            auto x = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
            wire<stdlib::dense_record_impl>(w, wire<ThrowOnNegative>(w, x), Str{"out"});
        }
    };

    /** A failure that carries more than its text. */
    struct CodedFailure final : std::runtime_error
    {
        explicit CodedFailure(int code_) : std::runtime_error("coded failure"), code(code_) {}
        int code;
    };

    struct ThrowCoded
    {
        static constexpr auto name = "introspection_coded_thrower";
        static void           eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (x.value() < 0) { throw CodedFailure{7}; }
            out.set(x.value());
        }
    };

    struct ThrowCodedOnStart
    {
        static constexpr auto name = "introspection_coded_starter";
        static void           start() { throw CodedFailure{11}; }
        static void           eval(In<"x", TS<Int>> x, Out<TS<Int>> out) { out.set(x.value()); }
    };

    /** The ``CodedFailure`` beneath ``failure``, at any depth of nesting. */
    [[nodiscard]] std::optional<int> nested_code(const std::exception &failure)
    {
        std::optional<int> code;
        find_nested_exception<CodedFailure>(failure,
                                            [&](const CodedFailure &coded) noexcept { code = coded.code; });
        return code;
    }

    /** What ``run`` threw: its text, and the ``CodedFailure`` beneath it. */
    struct Thrown
    {
        std::string        what;
        std::optional<int> code;
    };

    template <typename Run> [[nodiscard]] std::optional<Thrown> thrown_by(Run &&run)
    {
        try
        {
            std::forward<Run>(run)();
        }
        catch (const std::exception &failure)
        {
            return Thrown{failure.what(), nested_code(failure)};
        }
        return std::nullopt;
    }
}  // namespace

TEST_CASE("diagnostics: an exception escaping the root graph names the throwing node")
{
    GraphBuilder gb = build_graph<ThrowingGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5, -3));

    using Catch::Matchers::ContainsSubstring;
    CHECK_THROWS_WITH(run_graph(std::move(gb), MIN_ST, MAX_ET),
                      ContainsSubstring("node[") && ContainsSubstring("introspection_thrower") &&
                          ContainsSubstring("boom"));
}

TEST_CASE("diagnostics: the annotated failure nests the node's own exception")
{
    using Catch::Matchers::ContainsSubstring;
    const auto thrown = thrown_by([] {
        static_cast<void>(testing::eval_node<ThrowCoded>(std::vector<std::optional<Int>>{Int{5}, Int{-3}}));
    });
    REQUIRE(thrown.has_value());
    CHECK_THAT(thrown->what, ContainsSubstring("node[") && ContainsSubstring("introspection_coded_thrower") &&
                                 ContainsSubstring("coded failure"));
    // The root annotation adds the node's identity to the text and keeps the
    // failure it annotates beneath it, so a caller can still reach what the
    // node threw. The Python bridge finds a callback's exception the same way.
    CHECK(thrown->code == 7);
}

TEST_CASE("diagnostics: a lifecycle failure nests the node's own exception")
{
    using Catch::Matchers::ContainsSubstring;
    const auto thrown = thrown_by([] {
        static_cast<void>(testing::eval_node<ThrowCodedOnStart>(std::vector<std::optional<Int>>{Int{5}}));
    });
    REQUIRE(thrown.has_value());
    CHECK_THAT(thrown->what,
               ContainsSubstring("introspection_coded_starter") && ContainsSubstring("start failed"));
    // A start or a stop failure is made canonical on its way out, and the
    // canonical failure keeps the one it was made from.
    CHECK(thrown->code == 11);
}

TEST_CASE("diagnostics: GraphView::dump lists every node with its schedule state")
{
    GraphBuilder gb = build_graph<ThrowingGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5));

    GraphExecutorValue ex = run_graph(std::move(gb), MIN_ST, MAX_ET);

    const std::string dump = ex.view().graph().dump();
    using Catch::Matchers::ContainsSubstring;
    CHECK_THAT(dump, ContainsSubstring("nodes="));
    CHECK_THAT(dump, ContainsSubstring("node[0"));
    CHECK_THAT(dump, ContainsSubstring("introspection_thrower"));
    CHECK_THAT(dump, ContainsSubstring("scheduled="));
}

TEST_CASE("debug descriptors navigate graph node allocations")
{
    using namespace hgraph;

    GraphBuilder builder = build_graph<ThrowingGraph>();
    const GraphTypeRef graph_type = builder.root_type();
    const DebugDescriptor *graph_debug = graph_type.record()->debug;
    REQUIRE(graph_debug != nullptr);
    REQUIRE(graph_debug->valid());
    REQUIRE(graph_debug->layout == DebugLayoutKind::Graph);
    REQUIRE(graph_debug->field_count == builder.node_count());

    const auto &wiring = graph_type.schema()->debug_wiring;
    REQUIRE(wiring.version == 1);
    REQUIRE(wiring.node_count == builder.node_count());
    REQUIRE(wiring.edge_count == builder.edges().size());
    for (std::size_t i = 0; i < wiring.edge_count; ++i)
    {
        const auto &edge = builder.edges()[i];
        const auto &debug_edge = wiring.edges[i];
        CHECK(debug_edge.source_node == graph_edge_source_node(edge.source_node));
        CHECK(debug_edge.source_kind == graph_edge_source_kind(edge.source_node));
        CHECK(debug_edge.target_node == edge.target_node);
        CHECK(std::ranges::equal(std::span(debug_edge.source_path, debug_edge.source_depth), edge.source_path));
        CHECK(std::ranges::equal(std::span(debug_edge.target_path, debug_edge.target_depth), edge.target_path));
        CHECK(wiring.nodes[debug_edge.source_node].output.data_offset != static_cast<std::size_t>(-1));
        CHECK(wiring.nodes[debug_edge.target_node].input.type_offset != static_cast<std::size_t>(-1));
    }

    for (std::size_t index = 0; index < builder.node_count(); ++index)
    {
        const NodeTypeRef node_type = builder.nodes()[index].type();
        REQUIRE(graph_debug->fields[index].type == node_type.record());
        REQUIRE(graph_debug->fields[index].offset < graph_type.plan()->layout.size);
        REQUIRE(node_type.record()->debug != nullptr);
        REQUIRE(node_type.record()->debug->valid());
        REQUIRE(node_type.record()->debug->layout == DebugLayoutKind::Node);
    }
}

TEST_CASE("debug wiring offsets lead from a node to its endpoint records")
{
    using namespace hgraph;

    // A schema nobody published carries no inspection metadata.
    STATIC_REQUIRE(DebugGraphWiring{}.version == 0);

    // The debugger reads one word at node + offset; it must be the live record.
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(build_graph<ThrowingGraph>());
    auto executor = executor_builder.make_executor();
    const GraphView graph = executor.view().graph();
    const DebugDescriptor *graph_debug = graph.type().record()->debug;
    const auto &wiring = graph.schema()->debug_wiring;
    REQUIRE(graph_debug != nullptr);
    REQUIRE(wiring.version == 1);
    REQUIRE(wiring.node_count == graph.node_count());

    constexpr auto absent = static_cast<std::size_t>(-1);
    const auto word = [](const std::byte *address) {
        const void *value{};
        std::memcpy(&value, address, sizeof value);
        return value;
    };
    // Returns whether the endpoint exists, so the caller can count coverage.
    const auto expect = [&](const std::byte *node, const DebugTSStorageOffsets &offsets, bool present,
                            const auto &real) {
        CHECK((offsets.type_offset != absent) == present);
        CHECK((offsets.data_offset != absent) == present);
        if (present && offsets.type_offset != absent && offsets.data_offset != absent)
        {
            const auto view = real();
            const TSDataView &data = view.data_view();
            CHECK(word(node + offsets.type_offset) == data.type_ref().record());
            CHECK(word(node + offsets.data_offset) == data.data());
        }
        return present;
    };

    std::size_t inputs = 0, outputs = 0;
    for (std::size_t index = 0; index < graph.node_count(); ++index)
    {
        const NodeView node = graph.node_at(index);
        const auto *address = static_cast<const std::byte *>(graph.data()) + graph_debug->fields[index].offset;
        REQUIRE(address == node.data());
        const auto &ports = wiring.nodes[index];
        if (expect(address, ports.input, node.has_input(), [&] { return node.input(MIN_ST); })) { ++inputs; }
        if (expect(address, ports.output, node.has_output(), [&] { return node.output(MIN_ST); })) { ++outputs; }
        expect(address, ports.error_output, node.has_error_output(), [&] { return node.error_output(MIN_ST); });
        expect(address, ports.recordable_state, node.has_recordable_state(),
               [&] { return node.recordable_state(MIN_ST); });
    }
    CHECK(inputs > 0);
    CHECK(outputs > 0);
}

TEST_CASE("checkpoint preparation cleanup detaches unstarted runtime bindings without user hooks", "[checkpoint][graph]")
{
    using namespace hgraph;
    const auto *ts = schema_descriptor<TS<Int>>::ts_meta();
    const auto *ref = schema_descriptor<REF<TS<Int>>>::ts_meta();
    const auto *bundle = TypeRegistry::instance().un_named_tsb({{"value", ts}});
    const auto *inputs = TypeRegistry::instance().un_named_tsb({{"ts", ts}, {"bundle", bundle}});
    std::size_t starts = 0, stops = 0;
    NodeTypeDescriptor consumer;
    consumer.schema.display_name = "prepared_forwarding_consumer";
    consumer.schema.input_schema = inputs;
    consumer.schema.output_schema = ts;
    consumer.schema.output_endpoint_schema = forwarding_output_endpoint_schema(ts);
    consumer.schema.active_inputs.emplace();
    consumer.callbacks.start = [&](const NodeView &, DateTime) { ++starts; };
    consumer.callbacks.stop = [&](const NodeView &, DateTime) { ++stops; };
    auto consumer_builder = NodeBuilder::from_descriptor(std::move(consumer));
    consumer_builder.input_endpoint(TSEndpointSchema::non_peered(
        inputs, {TSEndpointSchema::peered(ts), TSEndpointSchema::peered(bundle)}));
    NodeTypeMetaData source;
    source.display_name = "prepared_source";
    source.output_schema = bundle;
    NodeTypeMetaData reference;
    reference.display_name = "prepared_reference";
    reference.output_schema = ref;
    GraphBuilder builder;
    builder.add_node(std::move(consumer_builder));
    builder.add_node(NodeBuilder::native(std::move(source), {}));
    builder.add_node(NodeBuilder::native(std::move(reference), {}));
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder));
    auto executor = executor_builder.make_executor();
    auto graph = executor.view().graph();
    REQUIRE_FALSE(graph.started());
    auto producer_bundle = graph.node_at(1).output(MIN_ST);
    auto producer = producer_bundle.indexed_child_at(0);
    const Value initial{Int{7}};
    REQUIRE(producer.begin_mutation(MIN_ST).copy_value_from(initial.view()));
    auto root = graph.node_at(0).input(MIN_ST);
    auto input = root.indexed_child_at(0);
    input.bind_output(producer);
    auto peered = root.indexed_child_at(1);
    peered.bind_output(producer_bundle);
    auto child = peered.indexed_child_at(0);
    root.make_active();
    input.make_active();
    child.make_active();
    REQUIRE(root.active());
    REQUIRE(input.active());
    REQUIRE(child.active());
    auto forwarded = graph.node_at(0).output(MIN_ST);
    forwarded.bind_forwarding_target(producer);
    auto reference_output = graph.node_at(2).output(MIN_ST);
    const Value reference_value{TimeSeriesReference{producer}};
    REQUIRE(reference_output.begin_mutation(MIN_ST).copy_value_from(reference_value.view()));
    const auto alternative = reference_output.binding_for(*ts);
    REQUIRE(alternative.view(MIN_ST).valid());

    for (const auto time : {MIN_ST, MIN_ST + MIN_TD})
    {
        graph.discard_checkpoint_preparation(time);
        CHECK_FALSE(root.active());
        CHECK_FALSE(input.active());
        CHECK_FALSE(child.active());
        CHECK_FALSE(input.bound());
        CHECK_FALSE(peered.bound());
        CHECK_FALSE(forwarded.forwarding_bound());
        CHECK_FALSE(alternative.view(MIN_ST).forwarding_bound());
    }
    CHECK(producer.value().checked_as<Int>() == 7);
    CHECK(producer.last_modified_time() == MIN_ST);
    CHECK(starts == 0);
    CHECK(stops == 0);
    CHECK_FALSE(graph.started());

    // Start the fixture so source notifications can populate the schedule.
    graph.start(MIN_ST);
    const auto update_time = MIN_ST + MIN_TD * 2;
    const Value update{Int{8}};
    REQUIRE(producer.begin_mutation(update_time).copy_value_from(update.view()));
    CHECK(graph.node_scheduled_time(0) == MIN_DT);

    // Rebinding the link must not revive a previously active child.
    peered.rebind_output_silent(producer_bundle);
    const auto rebound_time = update_time + MIN_TD;
    const Value rebound_update{Int{9}};
    REQUIRE(producer.begin_mutation(rebound_time).copy_value_from(rebound_update.view()));
    CHECK(graph.node_scheduled_time(0) == MIN_DT);

    peered.indexed_child_at(0).make_active();
    const auto active_time = rebound_time + MIN_TD;
    const Value active_update{Int{10}};
    REQUIRE(producer.begin_mutation(active_time).copy_value_from(active_update.view()));
    CHECK(graph.node_scheduled_time(0) == active_time);
    peered.unbind_output();
    graph.stop(active_time);
}
