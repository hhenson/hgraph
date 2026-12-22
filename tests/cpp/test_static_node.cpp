// Static node authoring: declare compute / source / sink nodes as stateless
// structs with a typed eval(In<>, Out<>, State<>) signature, and have
// NodeBuilder::implementation<T>() build the runtime node. This is the C++
// static wiring coverage derived from the earlier implementation and adjusted
// to the current type-erased runtime (see docs: Wiring, Schemas > Static Schema).

#include <hgraph/runtime/runtime.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/registry_reset.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/graph_wiring.h>

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstdint>

#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;

    // Source: Out only, no In -> kind inferred as PullSource. Writes a constant.
    struct ConstantSource
    {
        static constexpr auto name = "constant_source";

        static constexpr bool schedule_on_start = true;
        static void           eval(Out<TS<Int>> out) { out.set(Int{41}); }
    };

    // Compute: In + Out -> kind inferred as Compute.
    struct AddOne
    {
        static constexpr auto name = "add_one";

        static void eval(In<"in", TS<Int>> in, Out<TS<Int>> out) { out.set(in.value() + 1); }
    };

    // Compute with two named inputs.
    struct Sum
    {
        static constexpr auto name = "sum";
        static constexpr std::string_view implementation_label = "test.static.sum";

        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    struct PolicyProbe
    {
        static constexpr auto name = "policy_probe";

        static void eval(In<"lhs", TS<Int>> lhs,
                         In<"rhs", TS<Int>, InputActivity::Passive, InputValidity::Unchecked> rhs,
                         In<"strict", TSL<TS<Int>, 2>, InputValidity::AllValid> strict,
                         In<"keys", TSD<Int, TS<Int>>, InputActivity::Structural,
                            InputValidity::Unchecked> keys,
                         Out<TS<Int>> out)
        {
            (void)rhs;
            (void)strict;
            (void)keys;
            out.set(lhs.value());
        }
    };

    struct AllValidProbe
    {
        static constexpr auto name = "all_valid_probe";

        static void eval(In<"values", TSL<TS<Int>, 2>, InputValidity::AllValid>,
                         Out<TS<Bool>> out)
        {
            out.set(true);
        }
    };

    // ``all_valid`` is one level deep: the outer list asks each inner list for
    // ``valid``, never for the inner list's own ``all_valid``. So this gate
    // opens as soon as both inner lists hold *something*, without waiting for
    // every leaf.
    struct NestedAllValidProbe
    {
        static constexpr auto name = "nested_all_valid_probe";

        static void eval(In<"values", TSL<TSL<TS<Int>, 2>, 2>, InputValidity::AllValid>,
                         Out<TS<Bool>> out)
        {
            out.set(true);
        }
    };

    // A TSD checks each immediate child for valid, not all_valid. A partially
    // populated list child is valid and therefore does not close the gate.
    struct TsdAllValidProbe
    {
        static constexpr auto name = "tsd_all_valid_probe";

        static void eval(In<"values", TSD<Str, TSL<TS<Int>, 2>>, InputValidity::AllValid>,
                         Out<TS<Bool>> out)
        {
            out.set(true);
        }
    };

    struct DictionaryMembership
    {
        static constexpr auto name = "dictionary_membership";
        static void eval(In<"event", TS<Int>> event, Out<TSD<Str, TS<Int>>> out)
        {
            const Str key{"a"};
            switch (event.value())
            {
                case 1: static_cast<void>(out.at(key)); break;
                case 2: case 5: out.set(key, event.value()); break;
                case 3: {
                    auto child = out.at(key);
                    static_cast<void>(child.begin_mutation(child.evaluation_time()).invalidate());
                    break;
                }
                default: static_cast<void>(out.erase(key)); break;
            }
        }
    };

    template <bool Gate>
    struct DictionaryValidityProbe
    {
        static constexpr auto name = "dictionary_validity_probe";
        static void eval(In<"values", TSD<Str, TS<Int>>,
                            Gate ? InputValidity::AllValid : InputValidity::Unchecked> values,
                         In<"tick", TS<Int>> tick, Out<TS<Int>> out)
        {
            if constexpr (Gate) { out.set(tick.value()); }
            else { out.set(Int{values.all_valid() ? 1 : 0}); }
        }
    };

    template <bool Gate>
    struct DictionaryValidityGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> event)
        {
            const auto values = wire<DictionaryMembership>(w, event);
            return wire<DictionaryValidityProbe<Gate>>(w, values, event).template as<TS<Int>>();
        }
    };

    struct ActiveRelay
    {
        static constexpr auto name = "active_relay";

        static void eval(In<"in", TS<Int>, InputValidity::Unchecked> in, Out<TS<Int>> out)
        {
            out.set(in.valid() ? in.value() : Int{-1});
        }
    };

    struct PassiveRelay
    {
        static constexpr auto name = "passive_relay";

        static void eval(In<"in", TS<Int>, InputActivity::Passive, InputValidity::Unchecked> in, Out<TS<Int>> out)
        {
            out.set(in.valid() ? in.value() : Int{-1});
        }
    };

    struct DefaultMissingRhs
    {
        static constexpr auto name = "default_missing_rhs";

        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    struct UncheckedMissingRhs
    {
        static constexpr auto name = "unchecked_missing_rhs";

        static void eval(In<"lhs", TS<Int>> lhs,
                         In<"rhs", TS<Int>, InputValidity::Unchecked> rhs,
                         Out<TS<Int>> out)
        {
            out.set(lhs.value() + (rhs.valid() ? rhs.value() : Int{100}));
        }
    };

    // Stateful source (Out only, no In -> PullSource) exercising State<Int>.
    struct Counter
    {
        static constexpr auto name = "counter";

        static void start(State<Int> state) { state.set(Int{0}); }

        static void eval(State<Int> state, Out<TS<Int>> out)
        {
            const Int next = state.get() + 1;
            state.set(next);
            out.set(next);
        }
    };

    struct RunningTotal
    {
        static constexpr auto name = "running_total";

        static void start(State<Int> state) { state.set(Int{0}); }

        static void eval(In<"value", TS<Int>> value, State<Int> state, Out<TS<Int>> out)
        {
            const Int total = state.get() + value.value();
            state.set(total);
            out.set(total);
        }
    };

    // The heavy-state accessors: modify() mutates the stored value in place
    // (no get()/set() deep-copy round trip); ref() is the borrowed read.
    struct ModifyingTotal
    {
        static constexpr auto name = "modifying_total";

        static void start(State<Int> state) { state.set(Int{0}); }

        static void eval(In<"value", TS<Int>> value, State<Int> state, Out<TS<Int>> out)
        {
            Int &total = state.modify();
            total += value.value();
            out.set(state.ref());
        }
    };

    using LastSeenState = TSB<"LastSeenState", Field<"last", TS<Int>>>;

    using ClockSnapshot = TSB<"ClockSnapshot",
                              Field<"evaluation_time", TS<DateTime>>,
                              Field<"now", TS<DateTime>>,
                              Field<"next_cycle", TS<DateTime>>,
                              Field<"cycle_time_us", TS<Int>>>;

    struct ClockProbe
    {
        static constexpr auto name              = "clock_probe";
        static constexpr bool schedule_on_start = true;

        static void eval(EvaluationClockView clock, DateTime evaluation_time, Out<ClockSnapshot> out)
        {
            out.field<"evaluation_time">().set(clock.evaluation_time());
            out.field<"now">().set(clock.now());
            out.field<"next_cycle">().set(clock.next_cycle_evaluation_time());
            out.field<"cycle_time_us">().set(Int{clock.cycle_time().count()});

            if (clock.evaluation_time() != evaluation_time)
            {
                throw std::logic_error("DateTime injection does not match EvaluationClockView");
            }
        }
    };

    struct GlobalStateProbe
    {
        static constexpr auto name = "global_state_probe";

        static void eval(GlobalStateView state, Out<TS<Int>> out)
        {
            out.set(state.get_as<Int>("seed"));
        }
    };

    struct RecordablePreviousValue
    {
        static constexpr auto name = "recordable_previous_value";

        static void eval(In<"in", TS<Int>> in,
                         RecordableState<LastSeenState> state,
                         Out<TS<Int>> out)
        {
            auto last = state.field<"last">();
            const Int previous = last.valid() ? last.value().checked_as<Int>() : Int{-1};
            out.set(previous);
            last.set(in.value());
        }
    };

    // Source configured by a scalar input (no time-series inputs -> PullSource).
    // Emits its configured value; the scalar is read-only wiring-time config.
    struct ScaledSource
    {
        static constexpr auto name = "scaled_source";

        static void eval(Scalar<"value", Int> value, Out<TS<Int>> out) { out.set(value.value()); }
    };

    // Compute node mixing a time-series input with a scalar input. The scalar
    // is configuration (not part of the input TSB); Out is last by convention.
    struct Shift
    {
        static constexpr auto name = "shift";

        static void eval(In<"in", TS<Int>> in, Scalar<"delta", Int> delta, Out<TS<Int>> out)
        {
            out.set(in.value() + delta.value());
        }
    };

    struct LifecycleConfiguredSource
    {
        static constexpr auto name = "lifecycle_configured_source";
        static constexpr bool schedule_on_start = true;
        inline static Int     stopped_value{-1};
        using signature_args =
            std::tuple<Scalar<"value", Int>, Scalar<"lifecycle", Int>, State<Int>, Out<TS<Int>>>;

        static void start(Scalar<"lifecycle", Int> lifecycle, State<Int> state)
        {
            state.set(lifecycle.value());
        }

        static void eval(Scalar<"value", Int> value, State<Int> state, Out<TS<Int>> out)
        {
            out.set(value.value() + state.get());
        }

        static void stop(Scalar<"lifecycle", Int> lifecycle, State<Int> state)
        {
            stopped_value = state.get() + lifecycle.value();
        }
    };

    struct LifecycleOutputReader
    {
        static constexpr auto name = "lifecycle_output_reader";
        inline static Int     stopped_value{-1};
        inline static bool    stopped_valid{false};
        using signature_args = std::tuple<In<"data", TS<Int>>, Out<TS<Int>>>;

        static void eval(In<"data", TS<Int>> data, Out<TS<Int>> out) { out.set(data.value() * 10); }

        // The output is a selector like any other: ``stop`` reads what the
        // node last published.
        static void stop(Out<TS<Int>> out)
        {
            const auto &view = static_cast<const TSOutputView &>(out);
            stopped_valid    = view.valid();
            stopped_value    = stopped_valid ? view.value().checked_as<Int>() : Int{-1};
        }
    };

    struct LifecycleGatedInput
    {
        static constexpr auto name = "lifecycle_gated_input";
        // Explicit signature contract: "gate" (default Valid policy) is a
        // lifecycle-only input that eval omits.
        using signature_args =
            std::tuple<In<"data", TS<Int>>, In<"gate", TS<Int>>, Out<TS<Int>>>;

        static void start(In<"gate", TS<Int>> /*gate*/) {}

        static void eval(In<"data", TS<Int>> data, Out<TS<Int>> out) { out.set(data.value()); }
    };

    struct DuplicateInputNames
    {
        static void eval(In<"x", TS<Int>>, In<"x", TS<Int>>, Out<TS<Int>>);
    };

    struct DuplicateScalarNames
    {
        static void eval(Scalar<"x", Int>, Scalar<"x", Int>, Out<TS<Int>>);
    };

    struct MultipleStateSlots
    {
        static void eval(State<Int>, State<Int>, Out<TS<Int>>);
    };

    struct MultipleRecordableStateSlots
    {
        static void eval(RecordableState<LastSeenState>, RecordableState<LastSeenState>, Out<TS<Int>>);
    };

    // Build a single-field compound scalar configuration {field: value}.
    Value int_scalar_config(std::string_view field, Int value)
    {
        auto       &registry    = TypeRegistry::instance();
        const auto *int_meta    = registry.register_scalar<Int>("int");
        const auto *bundle_meta = registry.un_named_bundle({{std::string{field}, int_meta}});
        const auto binding     = ValuePlanFactory::instance().type_for(bundle_meta);

        Value scalars{binding};
        {
            auto mutation = scalars.as_bundle().begin_mutation();
            mutation[field].checked_mutable_as<Int>() = value;
        }
        return scalars;
    }
}  // namespace

TEST_CASE("static node: node kind is inferred from In/Out selectors")
{
    using namespace hgraph;

    auto source = NodeBuilder{}.label("src").implementation<ConstantSource>().make_node();
    CHECK(source.view().node_kind() == NodeKind::PullSource);
    CHECK(source.view().has_output());
    CHECK_FALSE(source.view().has_input());

    auto compute = NodeBuilder{}.label("inc").implementation<AddOne>().make_node();
    CHECK(compute.view().node_kind() == NodeKind::Compute);
    CHECK(compute.view().has_input());
    CHECK(compute.view().has_output());
}

TEST_CASE("static node: implementation identity is carried by the node type record")
{
    using namespace hgraph;

    NodeBuilder builder;
    builder.implementation<Sum>();

    REQUIRE(builder.type().valid());
    CHECK(std::string{builder.type().record()->semantic_name()} == "sum");
    CHECK(std::string{builder.type().record()->implementation_name()} == "test.static.sum");

    const std::array<std::size_t, 1> passive{0};
    const NodeBuilder derived = builder.with_passive_inputs(passive);
    CHECK(std::string{derived.type().record()->implementation_name()} == "test.static.sum");
}

TEST_CASE("static node: signature detects ambiguous selector contracts")
{
    using namespace hgraph;

    STATIC_REQUIRE(StaticNodeSignature<Sum>::input_names_unique());
    STATIC_REQUIRE(StaticNodeSignature<Shift>::scalar_names_unique());
    STATIC_REQUIRE(StaticNodeSignature<Counter>::state_count() == 1);
    STATIC_REQUIRE(StaticNodeSignature<RecordablePreviousValue>::state_count() == 0);
    STATIC_REQUIRE(StaticNodeSignature<RecordablePreviousValue>::recordable_state_count() == 1);

    STATIC_REQUIRE_FALSE(StaticNodeSignature<DuplicateInputNames>::input_names_unique());
    STATIC_REQUIRE_FALSE(StaticNodeSignature<DuplicateScalarNames>::scalar_names_unique());
    STATIC_REQUIRE(StaticNodeSignature<MultipleStateSlots>::state_count() == 2);
    STATIC_REQUIRE(StaticNodeSignature<MultipleRecordableStateSlots>::recordable_state_count() == 2);
}

TEST_CASE("static node: input policy flags are reflected into node metadata")
{
    using namespace hgraph;

    STATIC_REQUIRE(In<"x", TS<Int>, InputValidity::Unchecked, InputActivity::Passive>::activity ==
                   InputActivity::Passive);
    STATIC_REQUIRE(In<"x", TS<Int>, InputValidity::Unchecked, InputActivity::Passive>::validity ==
                   InputValidity::Unchecked);
    STATIC_REQUIRE(In<"x", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>::activity ==
                   InputActivity::Passive);
    STATIC_REQUIRE(In<"x", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>::validity ==
                   InputValidity::Unchecked);

    auto node = NodeBuilder{}.label("policy").implementation<PolicyProbe>().make_node();
    auto view = node.view();

    REQUIRE(view.schema()->active_inputs.has_value());
    REQUIRE(view.schema()->valid_inputs.has_value());
    CHECK(*view.schema()->active_inputs == std::vector<std::size_t>{0, 2});
    CHECK(view.schema()->structural_inputs == std::vector<std::size_t>{3});
    CHECK(*view.schema()->valid_inputs == std::vector<std::size_t>{0});
    CHECK(view.schema()->all_valid_inputs == std::vector<std::size_t>{2});
}

TEST_CASE("static node: all-valid inputs guard evaluation through public eval_node")
{
    using namespace hgraph;

    const std::vector<std::optional<Value>> input{
        list_delta<TS<Int>>({{0, 1}}),
        list_delta<TS<Int>>({{1, 2}}),
    };
    CHECK_OUTPUT(testing::eval_node<AllValidProbe>(input), {std::nullopt, Bool{true}});
}

TEST_CASE("static node: all-valid on a nested list is a one-level check")
{
    using namespace hgraph;

    // Cycle 1 fills only the first inner list, and only its first element:
    // the outer list is not all_valid because its second element is not valid
    // at all. Cycle 2 gives the second inner list one element, at which point
    // both direct children are valid and the gate opens - even though neither
    // inner list is itself all_valid. A recursive check would never fire here.
    const std::vector<std::optional<Value>> input{
        list_delta<TSL<TS<Int>, 2>>({{0, list_delta<TS<Int>>({{0, 1}})}}),
        list_delta<TSL<TS<Int>, 2>>({{1, list_delta<TS<Int>>({{0, 2}})}}),
    };
    CHECK_OUTPUT(testing::eval_node<NestedAllValidProbe>(input), {std::nullopt, Bool{true}});
}

TEST_CASE("static node: all-valid on a TSD checks immediate children without recursion")
{
    using namespace hgraph;

    // One key, whose immediate list child is valid but not all_valid. The
    // dictionary gate opens without requiring the missing grandchild.
    const std::vector<std::optional<Value>> input{
        dict_delta<Str, TSL<TS<Int>, 2>>({{Str{"a"}, list_delta<TS<Int>>({{0, 1}})}}),
    };
    CHECK_OUTPUT(testing::eval_node<TsdAllValidProbe>(input), {Bool{true}});
}

TEST_CASE("static node: dictionary all-valid tracks invalidation and removed slots")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<DictionaryValidityGraph<false>>({1, 2, 3, 4, 5}), {0, 1, 0, 1, 1});
    CHECK_OUTPUT(testing::eval_node<DictionaryValidityGraph<true>>({1, 2, 3, 4, 5}),
                 {std::nullopt, 2, std::nullopt, 4, 5});
}

TEST_CASE("static node: set_delta construction survives value registry resets")
{
    using namespace hgraph;

    {
        (void)TypeRegistry::instance().register_scalar<Int>("int");
        const Value first = set_delta<Int>({1}, {});  // canonical Bundle{added:{1}, removed:{}}
        CHECK(first.equals(set_delta<Int>({1}, {})));
    }

    reset_all_registries();

    (void)TypeRegistry::instance().register_scalar<Int>("int");
    const Value second = set_delta<Int>({2}, {1});
    CHECK(second.equals(set_delta<Int>({2}, {1})));       // order-independent, type-erased
    CHECK_FALSE(second.equals(set_delta<Int>({2}, {})));  // different removed -> not equal
}

TEST_CASE("static node: source -> compute graph runs in simulation mode")
{
    using namespace hgraph;

    GraphBuilder builder;
    builder.add_node(NodeBuilder{}.label("src").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("inc").implementation<AddOne>())
        .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 1, .target_path = {0}});

    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue executor      = executor_builder.make_executor();
    auto               executor_view = executor.view();
    executor_view.run();

    auto graph = executor_view.graph();
    CHECK(graph.node_at(1).output(MIN_ST).value().checked_as<Int>() == Int{42});
}

TEST_CASE("static node: two sources feed a two-input compute node")
{
    using namespace hgraph;

    GraphBuilder builder;
    builder.add_node(NodeBuilder{}.label("a").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("b").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("sum").implementation<Sum>())
        .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 2, .target_path = {0}})
        .add_edge(GraphEdge{.source_node = 1, .source_path = {}, .target_node = 2, .target_path = {1}});

    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue executor      = executor_builder.make_executor();
    auto               executor_view = executor.view();
    executor_view.run();

    auto graph = executor_view.graph();
    CHECK(graph.node_at(2).output(MIN_ST).value().checked_as<Int>() == Int{82});
}

TEST_CASE("static node: passive inputs do not activate compute nodes")
{
    using namespace hgraph;

    GraphBuilder active_builder;
    active_builder.add_node(NodeBuilder{}.label("src").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("active").implementation<ActiveRelay>())
        .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 1, .target_path = {0}});

    GraphExecutorBuilder active_executor_builder;
    active_executor_builder.graph_builder(std::move(active_builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue active_executor      = active_executor_builder.make_executor();
    auto               active_executor_view = active_executor.view();
    active_executor_view.run();
    CHECK(active_executor_view.graph().node_at(1).output(MIN_ST).value().checked_as<Int>() == Int{41});

    GraphBuilder passive_builder;
    passive_builder.add_node(NodeBuilder{}.label("src").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("passive").implementation<PassiveRelay>())
        .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 1, .target_path = {0}});

    GraphExecutorBuilder passive_executor_builder;
    passive_executor_builder.graph_builder(std::move(passive_builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue passive_executor      = passive_executor_builder.make_executor();
    auto               passive_executor_view = passive_executor.view();
    passive_executor_view.run();
    CHECK_FALSE(passive_executor_view.graph().node_at(1).output(MIN_ST).valid());
}

TEST_CASE("static node: unchecked inputs do not block readiness")
{
    using namespace hgraph;

    GraphBuilder default_builder;
    default_builder.add_node(NodeBuilder{}.label("src").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("default").implementation<DefaultMissingRhs>())
        .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 1, .target_path = {0}});

    GraphExecutorBuilder default_executor_builder;
    default_executor_builder.graph_builder(std::move(default_builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue default_executor      = default_executor_builder.make_executor();
    auto               default_executor_view = default_executor.view();
    default_executor_view.run();
    CHECK_FALSE(default_executor_view.graph().node_at(1).output(MIN_ST).valid());

    GraphBuilder unchecked_builder;
    unchecked_builder.add_node(NodeBuilder{}.label("src").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("unchecked").implementation<UncheckedMissingRhs>())
        .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 1, .target_path = {0}});

    GraphExecutorBuilder unchecked_executor_builder;
    unchecked_executor_builder.graph_builder(std::move(unchecked_builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue unchecked_executor      = unchecked_executor_builder.make_executor();
    auto               unchecked_executor_view = unchecked_executor.view();
    unchecked_executor_view.run();
    CHECK(unchecked_executor_view.graph().node_at(1).output(MIN_ST).value().checked_as<Int>() == Int{141});
}

TEST_CASE("static node: Scalar<> configures a source from per-instance values")
{
    using namespace hgraph;

    auto node = NodeBuilder{}
                    .label("scaled")
                    .implementation<ScaledSource>()
                    .scalars(int_scalar_config("value", Int{7}))
                    .make_node();

    auto view = node.view();
    REQUIRE(view.node_kind() == NodeKind::PullSource);   // Scalar is config, not a TS input
    REQUIRE(view.schema()->has_scalars());
    REQUIRE(view.has_scalars());
    REQUIRE_FALSE(view.has_input());
    REQUIRE(view.scalars().as_bundle().field("value").checked_as<Int>() == Int{7});

    const auto t1 = MIN_ST;
    view.start(t1);
    view.evaluate(t1);
    CHECK(node.view().output(t1).value().checked_as<Int>() == Int{7});
}

TEST_CASE("static node: Scalar<> coexists with a time-series input")
{
    using namespace hgraph;

    GraphBuilder builder;
    builder.add_node(NodeBuilder{}.label("src").implementation<ConstantSource>())
        .add_node(NodeBuilder{}.label("shift").implementation<Shift>().scalars(int_scalar_config("delta", Int{5})))
        .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 1, .target_path = {0}});

    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue executor      = executor_builder.make_executor();
    auto               executor_view = executor.view();
    executor_view.run();

    auto graph = executor_view.graph();
    // Compute node: Compute kind (In present), one TS input field, scalar excluded.
    REQUIRE(graph.node_at(1).node_kind() == NodeKind::Compute);
    CHECK(graph.node_at(1).output(MIN_ST).value().checked_as<Int>() == Int{46});   // 41 + 5
}

TEST_CASE("static node: explicit signature keeps lifecycle-only selectors out of eval")
{
    using namespace hgraph;

    NodeBuilder builder;
    builder.implementation<LifecycleConfiguredSource>();
    REQUIRE(builder.type().schema()->scalar_schema != nullptr);
    REQUIRE(builder.type().schema()->scalar_schema->field_count == 2);
    CHECK(std::string{builder.type().schema()->scalar_schema->fields[0].name} == "value");
    CHECK(std::string{builder.type().schema()->scalar_schema->fields[1].name} == "lifecycle");

    LifecycleConfiguredSource::stopped_value = Int{-1};
    CHECK_OUTPUT(testing::eval_node<LifecycleConfiguredSource>(
                     arg<"value">(Int{7}), arg<"lifecycle">(Int{5})),
                 {Int{12}});
    CHECK(LifecycleConfiguredSource::stopped_value == Int{10});
}

TEST_CASE("static node: stop reads the output the node last published")
{
    using namespace hgraph;

    LifecycleOutputReader::stopped_value = -1;
    LifecycleOutputReader::stopped_valid = false;
    CHECK_OUTPUT(testing::eval_node<LifecycleOutputReader>(
                     std::vector<std::optional<Int>>{Int{1}, Int{2}}),
                 {Int{10}, Int{20}});
    CHECK(LifecycleOutputReader::stopped_valid);
    CHECK(LifecycleOutputReader::stopped_value == Int{20});

    // A node that never published stops with an output that is not valid.
    LifecycleOutputReader::stopped_valid = true;
    CHECK_OUTPUT(testing::eval_node<LifecycleOutputReader>(
                     std::vector<std::optional<Int>>{std::nullopt}),
                 {std::nullopt});
    CHECK_FALSE(LifecycleOutputReader::stopped_valid);
}

TEST_CASE("static node: a lifecycle-only input still gates evaluation")
{
    using namespace hgraph;

    // "gate" never ticks: the canonical signature says the node is not
    // ready even though eval does not take that input (review finding on
    // #489 — the frame gate must cover canonical selectors absent from
    // eval, exactly as the schema gate did).
    CHECK_OUTPUT(testing::eval_node<LifecycleGatedInput>(
                     std::vector<std::optional<Int>>{Int{1}, Int{2}},
                     std::vector<std::optional<Int>>{std::nullopt, std::nullopt}),
                 {std::nullopt, std::nullopt});
    // Once the gate is valid the data path flows.
    CHECK_OUTPUT(testing::eval_node<LifecycleGatedInput>(
                     std::vector<std::optional<Int>>{Int{1}, Int{2}},
                     std::vector<std::optional<Int>>{Int{0}, std::nullopt}),
                 {Int{1}, Int{2}});
}

TEST_CASE("static node: State<Int> is constructed and mutated across evaluations")
{
    using namespace hgraph;

    auto       node = NodeBuilder{}.label("counter").implementation<Counter>().make_node();
    const auto t1   = MIN_ST;
    const auto t2   = t1 + TimeDelta{1};

    auto view = node.view();
    REQUIRE(view.has_state());

    view.start(t1);
    view.evaluate(t1);
    CHECK(node.view().state().checked_as<Int>() == 1);
    CHECK(node.view().output(t1).value().checked_as<Int>() == 1);

    node.view().evaluate(t2);
    CHECK(node.view().state().checked_as<Int>() == 2);
    CHECK(node.view().output(t2).value().checked_as<Int>() == 2);
}

TEST_CASE("static node: State<Int> persists through public eval_node wiring")
{
    using namespace hgraph;

    CHECK_OUTPUT(testing::eval_node<RunningTotal>({1, 2, 3}), {1, 3, 6});
}

TEST_CASE("static node: State modify() mutates in place and ref() borrows")
{
    using namespace hgraph;

    CHECK_OUTPUT(testing::eval_node<ModifyingTotal>({1, 2, 3}), {1, 3, 6});
}

TEST_CASE("static node: EvaluationClockView is injected as a read-only clock view")
{
    using namespace hgraph;

    GraphBuilder graph_builder;
    graph_builder.label("clock_probe_graph")
        .add_node(NodeBuilder{}.label("clock").implementation<ClockProbe>());

    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(graph_builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2});

    GraphExecutorValue executor = executor_builder.make_executor();
    executor.view().run();

    auto graph = executor.view().graph();
    REQUIRE(graph.node_count() == 1);
    auto output_view = graph.node_at(0).output(MIN_ST);
    auto output      = output_view.as_bundle();

    const DateTime evaluation_time = output.field("evaluation_time").value().checked_as<DateTime>();
    const DateTime now             = output.field("now").value().checked_as<DateTime>();
    const DateTime next_cycle      = output.field("next_cycle").value().checked_as<DateTime>();
    const Int      cycle_time_us   = output.field("cycle_time_us").value().checked_as<Int>();

    CHECK(evaluation_time == MIN_ST);
    CHECK(next_cycle == MIN_ST + MIN_TD);
    CHECK(now >= evaluation_time);
    CHECK(cycle_time_us >= Int{0});
}

namespace
{
    // Re-arms itself every cycle and checks the simulation clock invariants on
    // each visit: the first request arms the lazily sampled per-cycle wall
    // stamp, the later cycles read a stamp taken at their cycle start.
    struct ArmedClockProbe
    {
        static constexpr auto name              = "armed_clock_probe";
        static constexpr bool schedule_on_start = true;

        static void start(hgraph::State<hgraph::Int> visits) { visits.set(hgraph::Int{0}); }

        static void eval(hgraph::EvaluationClockView clock, hgraph::NodeScheduler sched,
                         hgraph::State<hgraph::Int> visits, hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            using namespace hgraph;
            const DateTime  evaluation_time = clock.evaluation_time();
            const DateTime  first_now       = clock.now();
            const TimeDelta first_cycle     = clock.cycle_time();
            const DateTime  second_now      = clock.now();
            if (first_now < evaluation_time || second_now < first_now)
            {
                throw std::logic_error("simulation now() must not run backwards within a cycle");
            }
            if (first_cycle < TimeDelta{0} || clock.cycle_time() < first_cycle)
            {
                throw std::logic_error("simulation cycle_time() must be monotonic within a cycle");
            }
            if (second_now - evaluation_time < first_cycle)
            {
                throw std::logic_error("now() and cycle_time() must share the cycle's wall start");
            }
            Int &count = visits.modify();
            count += 1;
            out.set(count);
            if (count < 3) { sched.schedule(MIN_TD); }
        }
    };
}  // namespace

TEST_CASE("static node: simulation wall clock is consistent across cycles after its first request")
{
    using namespace hgraph;

    GraphBuilder graph_builder;
    graph_builder.label("armed_clock_probe_graph")
        .add_node(NodeBuilder{}.label("clock").implementation<ArmedClockProbe>());

    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(graph_builder)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});

    GraphExecutorValue executor = executor_builder.make_executor();
    executor.view().run();

    auto graph = executor.view().graph();
    REQUIRE(graph.node_count() == 1);
    const auto output = graph.node_at(0).output(MIN_ST + 2 * MIN_TD);
    CHECK(output.value().checked_as<Int>() == Int{3});
}

TEST_CASE("static node: EvaluationClockView cache storage is allocated only when injected")
{
    using namespace hgraph;

    NodeBuilder clock_builder;
    clock_builder.implementation<ClockProbe>();
    CHECK(clock_builder.type().schema()->uses_evaluation_clock);
    CHECK(clock_builder.type().checked_plan().find_component("evaluation_clock") != nullptr);

    NodeBuilder ordinary_builder;
    ordinary_builder.implementation<Counter>();
    CHECK_FALSE(ordinary_builder.type().schema()->uses_evaluation_clock);
    CHECK(ordinary_builder.type().checked_plan().find_component("evaluation_clock") == nullptr);
}

TEST_CASE("static node: GlobalStateView cache storage is allocated only when injected")
{
    using namespace hgraph;

    NodeBuilder state_builder;
    state_builder.implementation<GlobalStateProbe>();
    CHECK(state_builder.type().schema()->uses_global_state);
    CHECK(state_builder.type().checked_plan().find_component("global_state") != nullptr);

    NodeBuilder ordinary_builder;
    ordinary_builder.implementation<Counter>();
    CHECK_FALSE(ordinary_builder.type().schema()->uses_global_state);
    CHECK(ordinary_builder.type().checked_plan().find_component("global_state") == nullptr);
}

TEST_CASE("graph executor graph is constructed as a root graph")
{
    using namespace hgraph;

    GraphBuilder graph_builder;
    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(graph_builder));

    GraphExecutorValue executor = executor_builder.make_executor();
    auto               executor_view = executor.view();
    auto               graph = executor_view.graph();
    auto               root = graph.as_root();
    auto               graph_executor = root.executor();

    CHECK(graph.parent_kind() == GraphParentKind::Root);
    CHECK(graph.is_root());
    CHECK_FALSE(graph.is_nested());
    REQUIRE(graph_executor.valid());
    CHECK(graph_executor.type() == executor_view.type());
    CHECK(graph_executor.data() == executor_view.data());
    CHECK_THROWS_AS(graph.as_nested(), std::logic_error);
    CHECK_THROWS_AS(GraphBuilder{}.make_root_graph(ExecutorPtr{}), std::invalid_argument);
}

TEST_CASE("static node: RecordableState<TSB> is hidden output-backed state")
{
    using namespace hgraph;

    auto       source = NodeBuilder{}.label("source").implementation<Counter>().make_node();
    auto       node   = NodeBuilder{}.label("previous").implementation<RecordablePreviousValue>().make_node();
    const auto t1   = MIN_ST;
    const auto t2   = t1 + TimeDelta{1};

    auto view = node.view();
    REQUIRE(view.node_kind() == NodeKind::Compute);
    REQUIRE(view.has_input());
    REQUIRE(view.has_output());
    REQUIRE_FALSE(view.has_state());
    REQUIRE(view.has_recordable_state());
    REQUIRE(view.schema()->recordable_state_schema == schema_descriptor<LastSeenState>::ts_meta());
    REQUIRE(view.schema()->output_schema == schema_descriptor<TS<Int>>::ts_meta());
    REQUIRE(view.type().checked_plan().find_component("recordable_state") != nullptr);

    source.view().start(t1);
    view.start(t1);

    source.view().evaluate(t1);
    {
        auto root   = view.input(t1);
        auto bundle = root.as_bundle();
        auto input  = bundle.field("in");
        input.bind_output(source.view().output(t1));
    }
    view.evaluate(t1);
    CHECK(node.view().output(t1).value().checked_as<Int>() == Int{-1});
    {
        auto recordable = node.view().recordable_state(t1);
        auto bundle     = recordable.as_bundle();
        auto last       = bundle.field("last");
        REQUIRE(last.valid());
        CHECK(last.value().checked_as<Int>() == Int{1});
    }

    source.view().evaluate(t2);
    node.view().evaluate(t2);
    CHECK(node.view().output(t2).value().checked_as<Int>() == Int{1});
    {
        auto recordable = node.view().recordable_state(t2);
        auto bundle     = recordable.as_bundle();
        auto last       = bundle.field("last");
        REQUIRE(last.valid());
        CHECK(last.value().checked_as<Int>() == Int{2});
        CHECK(last.modified());
    }
}

namespace
{
    using StopDeactivationPair = hgraph::TSB<"StopDeactivationPair",
                                             hgraph::Field<"x", hgraph::TS<hgraph::Int>>,
                                             hgraph::Field<"y", hgraph::TS<hgraph::Int>>>;

    struct ManualIntSource
    {
        static constexpr auto name = "manual_int_source";
        static void eval(hgraph::Out<hgraph::TS<hgraph::Int>> out) { out.set(hgraph::Int{1}); }
    };

    struct ManualDictSource
    {
        static constexpr auto name = "manual_dict_source";
        static void eval(hgraph::Out<hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>> out)
        {
            out.set(hgraph::Str{"k"}, hgraph::Int{1});
        }
    };

    struct ManualBundleSource
    {
        static constexpr auto name = "manual_bundle_source";
        static void eval(hgraph::Out<StopDeactivationPair> out) { out.field<"x">().set(hgraph::Int{1}); }
    };

    struct ActivatePassiveInEval
    {
        static constexpr auto name = "activate_passive_in_eval";
        static void eval(hgraph::In<"a", hgraph::TS<hgraph::Int>> a,
                         hgraph::In<"b", hgraph::TS<hgraph::Int>, hgraph::InputActivity::Passive,
                                    hgraph::InputValidity::Unchecked> b,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            if (!b.active()) { b.make_active(); }
            out.set(a.value() + (b.valid() ? b.value() : hgraph::Int{0}));
        }
    };

    struct ActivatePassiveInStart
    {
        static constexpr auto name = "activate_passive_in_start";
        static void start(hgraph::In<"b", hgraph::TS<hgraph::Int>, hgraph::InputActivity::Passive,
                                     hgraph::InputValidity::Unchecked> b)
        {
            b.make_active();
        }
        static void eval(hgraph::In<"a", hgraph::TS<hgraph::Int>> a,
                         hgraph::In<"b", hgraph::TS<hgraph::Int>, hgraph::InputActivity::Passive,
                                    hgraph::InputValidity::Unchecked> b,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            out.set(a.value() + (b.valid() ? b.value() : hgraph::Int{0}));
        }
    };

    struct ActivatePassiveThenThrowStart
    {
        static constexpr auto name = "activate_passive_then_throw_start";
        static void start(hgraph::In<"b", hgraph::TS<hgraph::Int>, hgraph::InputActivity::Passive,
                                     hgraph::InputValidity::Unchecked> b)
        {
            b.make_active();
            throw std::runtime_error("start failed after activation");
        }
        static void eval(hgraph::In<"a", hgraph::TS<hgraph::Int>> a,
                         hgraph::In<"b", hgraph::TS<hgraph::Int>, hgraph::InputActivity::Passive,
                                    hgraph::InputValidity::Unchecked> b,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            (void)b;
            out.set(a.value());
        }
    };

    struct ActivatePassiveAndThrowStop
    {
        static constexpr auto name = "activate_passive_and_throw_stop";
        static void stop(hgraph::In<"b", hgraph::TS<hgraph::Int>, hgraph::InputActivity::Passive,
                                    hgraph::InputValidity::Unchecked> b)
        {
            b.make_active();
            throw std::runtime_error("stop failed after activation");
        }
        static void eval(hgraph::In<"a", hgraph::TS<hgraph::Int>> a,
                         hgraph::In<"b", hgraph::TS<hgraph::Int>, hgraph::InputActivity::Passive,
                                    hgraph::InputValidity::Unchecked> b,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            (void)b;
            out.set(a.value());
        }
    };

    struct ActivatePassiveModesAndChildren
    {
        static constexpr auto name = "activate_passive_modes_and_children";
        static void start(
            hgraph::In<"dict_struct", hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>,
                       hgraph::InputActivity::Passive, hgraph::InputValidity::Unchecked> dict_struct,
            hgraph::In<"dict_key", hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>,
                       hgraph::InputActivity::Passive, hgraph::InputValidity::Unchecked> dict_key,
            hgraph::In<"peered_bundle", StopDeactivationPair, hgraph::InputActivity::Passive,
                       hgraph::InputValidity::Unchecked> peered_bundle,
            hgraph::In<"composed_bundle", StopDeactivationPair, hgraph::InputActivity::Passive,
                       hgraph::InputValidity::Unchecked> composed_bundle)
        {
            dict_struct.base().make_structural_active();
            dict_key.base().make_key_active(hgraph::Value{hgraph::Str{"k"}}.view());
            peered_bundle.field<"x">().make_active();
            composed_bundle.make_active();
            composed_bundle.field<"x">().make_active();
        }
        static void eval(
            hgraph::In<"dict_struct", hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>,
                       hgraph::InputActivity::Passive, hgraph::InputValidity::Unchecked>,
            hgraph::In<"dict_key", hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>,
                       hgraph::InputActivity::Passive, hgraph::InputValidity::Unchecked>,
            hgraph::In<"peered_bundle", StopDeactivationPair, hgraph::InputActivity::Passive,
                       hgraph::InputValidity::Unchecked>,
            hgraph::In<"composed_bundle", StopDeactivationPair, hgraph::InputActivity::Passive,
                       hgraph::InputValidity::Unchecked>,
            hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            out.set(hgraph::Int{1});
        }
    };
}  // namespace

TEST_CASE("static node: stop makes dynamically activated passive inputs passive (hgraph#2006)")
{
    using namespace hgraph;

    auto field_active = [](const NodeView &node, DateTime t, std::string_view name) {
        auto input  = node.input(t);
        auto bundle = input.as_bundle();
        return bundle.field(name).active();
    };
    auto set_int_output = [](const NodeView &node, DateTime t, Int v) {
        auto out = node.output(t);
        auto mut = out.begin_mutation(t);
        static_cast<void>(mut.move_value_from(Value{v}));
    };

    SECTION("passive input activated in eval is deactivated on stop and stays passive on restart")
    {
        GraphBuilder builder;
        builder.add_node(NodeBuilder{}.label("a_src").implementation<ManualIntSource>())
            .add_node(NodeBuilder{}.label("b_src").implementation<ManualIntSource>())
            .add_node(NodeBuilder{}.label("consumer").implementation<ActivatePassiveInEval>())
            .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 2, .target_path = {0}})
            .add_edge(GraphEdge{.source_node = 1, .source_path = {}, .target_node = 2, .target_path = {1}});

        GraphExecutorBuilder exec_builder;
        exec_builder.graph_builder(std::move(builder));
        auto executor = exec_builder.make_executor();
        auto graph    = executor.view().graph();
        auto a_src    = graph.node_at(0);
        auto b_src    = graph.node_at(1);
        auto consumer = graph.node_at(2);

        const DateTime t0 = MIN_ST;
        const DateTime t1 = t0 + MIN_TD;
        const DateTime t2 = t1 + MIN_TD;
        const DateTime t3 = t2 + MIN_TD;
        const DateTime t4 = t3 + MIN_TD;

        graph.start(t0);
        CHECK(field_active(consumer, t0, "a"));
        CHECK_FALSE(field_active(consumer, t0, "b"));

        // Trigger consumer via a; eval activates passive input b.
        set_int_output(a_src, t0, Int{10});
        REQUIRE(graph.node_scheduled_time(2) == t0);
        consumer.evaluate(t0);
        CHECK(field_active(consumer, t0, "b"));
        CHECK(consumer.output(t0).value().checked_as<Int>() == Int{10});

        // While running, b now schedules consumer.
        set_int_output(b_src, t1, Int{5});
        CHECK(graph.node_scheduled_time(2) == t1);
        consumer.evaluate(t1);
        CHECK(consumer.output(t1).value().checked_as<Int>() == Int{15});

        // Stop the consumer while the graph is still running: every active input
        // (including dynamically activated b) must become passive and stop scheduling.
        consumer.stop(t2);
        CHECK_FALSE(field_active(consumer, t2, "a"));
        CHECK_FALSE(field_active(consumer, t2, "b"));

        // An upstream tick on b after stop must not schedule the stopped consumer.
        set_int_output(b_src, t3, Int{99});
        CHECK(graph.node_scheduled_time(2) != t3);

        // Full stop + restart re-activates only declared-active inputs; b starts passive again.
        graph.stop(t3);
        graph.start(t4);
        CHECK(field_active(consumer, t4, "a"));
        CHECK_FALSE(field_active(consumer, t4, "b"));
        graph.stop(t4 + MIN_TD);
    }

    SECTION("passive input activated in start or throwing start/stop is deactivated")
    {
        auto build_graph = [](auto node_builder) {
            GraphBuilder builder;
            builder.add_node(NodeBuilder{}.label("a_src").implementation<ManualIntSource>())
                .add_node(NodeBuilder{}.label("b_src").implementation<ManualIntSource>())
                .add_node(std::move(node_builder))
                .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 2, .target_path = {0}})
                .add_edge(GraphEdge{.source_node = 1, .source_path = {}, .target_node = 2, .target_path = {1}});
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(builder));
            return exec_builder.make_executor();
        };

        const DateTime t0 = MIN_ST;
        const DateTime t1 = t0 + MIN_TD;
        const DateTime t2 = t1 + MIN_TD;

        // Activated in start, normal stop.
        {
            auto executor = build_graph(NodeBuilder{}.label("c").implementation<ActivatePassiveInStart>());
            auto graph    = executor.view().graph();
            auto b_src    = graph.node_at(1);
            auto consumer = graph.node_at(2);

            graph.start(t0);
            CHECK(field_active(consumer, t0, "b"));
            consumer.stop(t1);
            CHECK_FALSE(field_active(consumer, t1, "b"));
            set_int_output(b_src, t2, Int{7});
            CHECK(graph.node_scheduled_time(2) != t2);
            graph.stop(t2);
        }

        // Activated in start, then start throws: rollback must deactivate b too.
        {
            auto executor = build_graph(NodeBuilder{}.label("c").implementation<ActivatePassiveThenThrowStart>());
            auto graph    = executor.view().graph();
            auto b_src    = graph.node_at(1);
            auto consumer = graph.node_at(2);

            CHECK_THROWS(graph.start(t0));
            CHECK_FALSE(field_active(consumer, t0, "a"));
            CHECK_FALSE(field_active(consumer, t0, "b"));
            set_int_output(b_src, t1, Int{7});
            CHECK(graph.node_scheduled_time(2) != t1);
        }

        // Activated in stop, then stop throws: unwind cleanup must still deactivate b.
        {
            auto executor = build_graph(NodeBuilder{}.label("c").implementation<ActivatePassiveAndThrowStop>());
            auto graph    = executor.view().graph();
            auto b_src    = graph.node_at(1);
            auto consumer = graph.node_at(2);

            graph.start(t0);
            CHECK_FALSE(field_active(consumer, t0, "b"));
            CHECK_THROWS(consumer.stop(t1));
            CHECK_FALSE(field_active(consumer, t1, "a"));
            CHECK_FALSE(field_active(consumer, t1, "b"));
            set_int_output(b_src, t2, Int{7});
            CHECK(graph.node_scheduled_time(2) != t2);
            graph.stop(t2);
        }
    }

    SECTION("stop deactivates structural, keyed, peered-child, and non-peered composed activations")
    {
        auto consumer_builder = NodeBuilder{}.label("consumer").implementation<ActivatePassiveModesAndChildren>();
        const auto *input_schema = consumer_builder.type().schema()->input_schema;
        const auto *pair_schema  = input_schema->fields()[3].type;
        consumer_builder.input_endpoint(TSEndpointSchema::non_peered(
            input_schema,
            {
                TSEndpointSchema::peered(input_schema->fields()[0].type),
                TSEndpointSchema::peered(input_schema->fields()[1].type),
                TSEndpointSchema::peered(input_schema->fields()[2].type),
                TSEndpointSchema::non_peered(pair_schema,
                                             {
                                                 TSEndpointSchema::peered(pair_schema->fields()[0].type),
                                                 TSEndpointSchema::peered(pair_schema->fields()[1].type),
                                             }),
            }));

        GraphBuilder builder;
        builder.add_node(NodeBuilder{}.label("dict_struct_src").implementation<ManualDictSource>())
            .add_node(NodeBuilder{}.label("dict_key_src").implementation<ManualDictSource>())
            .add_node(NodeBuilder{}.label("peered_bundle_src").implementation<ManualBundleSource>())
            .add_node(NodeBuilder{}.label("composed_x_src").implementation<ManualIntSource>())
            .add_node(NodeBuilder{}.label("composed_y_src").implementation<ManualIntSource>())
            .add_node(std::move(consumer_builder))
            .add_edge(GraphEdge{.source_node = 0, .source_path = {}, .target_node = 5, .target_path = {0}})
            .add_edge(GraphEdge{.source_node = 1, .source_path = {}, .target_node = 5, .target_path = {1}})
            .add_edge(GraphEdge{.source_node = 2, .source_path = {}, .target_node = 5, .target_path = {2}})
            .add_edge(GraphEdge{.source_node = 3, .source_path = {}, .target_node = 5, .target_path = {3, 0}})
            .add_edge(GraphEdge{.source_node = 4, .source_path = {}, .target_node = 5, .target_path = {3, 1}});

        GraphExecutorBuilder exec_builder;
        exec_builder.graph_builder(std::move(builder));
        auto executor = exec_builder.make_executor();
        auto graph    = executor.view().graph();
        auto consumer = graph.node_at(5);

        const DateTime t0 = MIN_ST;
        const DateTime t1 = t0 + MIN_TD;
        const DateTime t2 = t1 + MIN_TD;

        graph.start(t0);
        {
            auto input          = consumer.input(t0);
            auto bundle         = input.as_bundle();
            auto peered         = bundle.field("peered_bundle");
            auto peered_bundle  = peered.as_bundle();
            auto composed       = bundle.field("composed_bundle");
            auto composed_bundle = composed.as_bundle();
            CHECK(bundle.field("dict_struct").active());
            CHECK(bundle.field("dict_key").active());
            CHECK(peered_bundle.field("x").active());
            CHECK(composed.active());
            CHECK(composed_bundle.field("x").active());
        }

        consumer.stop(t1);
        {
            auto input          = consumer.input(t1);
            auto bundle         = input.as_bundle();
            auto peered         = bundle.field("peered_bundle");
            auto peered_bundle  = peered.as_bundle();
            auto composed       = bundle.field("composed_bundle");
            auto composed_bundle = composed.as_bundle();
            CHECK_FALSE(bundle.field("dict_struct").active());
            CHECK_FALSE(bundle.field("dict_key").active());
            CHECK_FALSE(peered_bundle.field("x").active());
            CHECK_FALSE(composed.active());
            CHECK_FALSE(composed_bundle.field("x").active());
        }

        // Upstream ticks on every source while the graph is running must not schedule the stopped consumer.
        graph.node_at(0).evaluate(t2);
        graph.node_at(1).evaluate(t2);
        graph.node_at(2).evaluate(t2);
        set_int_output(graph.node_at(3), t2, Int{4});
        set_int_output(graph.node_at(4), t2, Int{5});
        CHECK(graph.node_scheduled_time(5) != t2);
        graph.stop(t2);
    }
}

namespace
{
    struct SetAnyValueTwice
    {
        static constexpr auto name = "set_any_value_twice";
        static void eval(In<"x", TS<Int>> x, Out<TS<AnyValue>> out)
        {
            out.set(Value{x.value()});
            out.set(Value{Int{x.value() + 1}});
        }
    };

    struct SetAnyValueViewTwice
    {
        static constexpr auto name = "set_any_value_view_twice";
        static void eval(In<"x", TS<Int>> x, Out<TS<AnyValue>> out)
        {
            const Value first{x.value()};
            const Value second{Int{x.value() + 1}};
            out.set(first.view());
            out.set(second.view());
        }
    };

    struct TickSignalTwice
    {
        static constexpr auto name = "tick_signal_twice";
        static void eval(In<"x", TS<Int>>, Out<SIGNAL> out)
        {
            out.tick();
            out.tick();
        }
    };

    struct TickThenApplySignal
    {
        static constexpr auto name = "tick_then_apply_signal";
        static void eval(In<"x", TS<Int>>, Out<SIGNAL> out)
        {
            const Value value{true};
            out.tick();
            out.apply(value.view());
        }
    };

    /** Counts its own evaluations, so a second tick in a cycle would show. */
    template <typename TSchema> struct CountTicks
    {
        static constexpr auto name = "count_ticks";
        static void eval(In<"ts", TSchema>, State<Int> count, Out<TS<Int>> out)
        {
            count.set(count.get() + 1);
            out.set(count.get());
        }
    };

    template <typename TNode, typename TSchema> struct CountNodeTicks
    {
        static constexpr auto name = "count_node_ticks";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return wire<CountTicks<TSchema>>(w, wire<TNode>(w, x));
        }
    };

    Value boxed_int(Int value)
    {
        Value boxed{ValuePlanFactory::instance().type_for(TypeRegistry::instance().any())};
        boxed.as_any().begin_mutation().set(Value{value});
        return boxed;
    }
}  // namespace

TEST_CASE("static node: a second write in one evaluation replaces the first and ticks once", "[static_node]")
{
    using hgraph::testing::eval_node;
    using hgraph::testing::values;

    CHECK_OUTPUT(eval_node<SetAnyValueTwice>(values<Int>(1, 5)), values<Value>(boxed_int(2), boxed_int(6)));
    CHECK_OUTPUT(eval_node<SetAnyValueViewTwice>(values<Int>(1, 5)), values<Value>(boxed_int(2), boxed_int(6)));
    CHECK_OUTPUT(eval_node<TickSignalTwice>(values<Int>(1, 5)), values<bool>(true, true));
    CHECK_OUTPUT(eval_node<TickThenApplySignal>(values<Int>(1, 5)), values<bool>(true, true));

    CHECK_OUTPUT((eval_node<CountNodeTicks<SetAnyValueTwice, TS<AnyValue>>>(values<Int>(1, 5))), values<Int>(1, 2));
    CHECK_OUTPUT((eval_node<CountNodeTicks<SetAnyValueViewTwice, TS<AnyValue>>>(values<Int>(1, 5))), values<Int>(1, 2));
    CHECK_OUTPUT((eval_node<CountNodeTicks<TickSignalTwice, SIGNAL>>(values<Int>(1, 5))), values<Int>(1, 2));
    CHECK_OUTPUT((eval_node<CountNodeTicks<TickThenApplySignal, SIGNAL>>(values<Int>(1, 5))), values<Int>(1, 2));
}

// A range keeps a pointer to the view it came from, so it is taken from a named
// view and refused on a temporary.
namespace
{
    template <typename T> concept named_values = requires(const T &view) { view.values(); };
    template <typename T> concept temporary_values = requires { std::declval<T>().values(); };
    template <typename T> concept named_items = requires(const T &view) { view.items(); };
    template <typename T> concept temporary_items = requires { std::declval<T>().items(); };
    template <typename T> concept named_valid_values = requires(const T &view) { view.valid_values(); };
    template <typename T> concept temporary_valid_values = requires { std::declval<T>().valid_values(); };
    template <typename T> concept named_valid_items = requires(const T &view) { view.valid_items(); };
    template <typename T> concept temporary_valid_items = requires { std::declval<T>().valid_items(); };
    template <typename T> concept named_modified_values = requires(const T &view) { view.modified_values(); };
    template <typename T> concept temporary_modified_values = requires { std::declval<T>().modified_values(); };
    template <typename T> concept named_modified_items = requires(const T &view) { view.modified_items(); };
    template <typename T> concept temporary_modified_items = requires { std::declval<T>().modified_items(); };
    template <typename T> concept named_added_values = requires(const T &view) { view.added_values(); };
    template <typename T> concept temporary_added_values = requires { std::declval<T>().added_values(); };
    template <typename T> concept named_added_items = requires(const T &view) { view.added_items(); };
    template <typename T> concept temporary_added_items = requires { std::declval<T>().added_items(); };
    template <typename T> concept named_removed_values = requires(const T &view) { view.removed_values(); };
    template <typename T> concept temporary_removed_values = requires { std::declval<T>().removed_values(); };
    template <typename T> concept named_removed_items = requires(const T &view) { view.removed_items(); };
    template <typename T> concept temporary_removed_items = requires { std::declval<T>().removed_items(); };
    template <typename T> concept named_added_keys = requires(const T &view) { view.added_keys(); };
    template <typename T> concept temporary_added_keys = requires { std::declval<T>().added_keys(); };
    template <typename T> concept named_keys = requires(const T &view) { view.keys(); };
    template <typename T> concept temporary_keys = requires { std::declval<T>().keys(); };

    template <typename T> inline constexpr bool ranges_need_a_named_view =
        named_values<T> && !temporary_values<T> &&
        named_items<T> && !temporary_items<T> &&
        named_valid_values<T> && !temporary_valid_values<T> &&
        named_valid_items<T> && !temporary_valid_items<T> &&
        named_modified_values<T> && !temporary_modified_values<T> &&
        named_modified_items<T> && !temporary_modified_items<T> &&
        named_added_values<T> && !temporary_added_values<T> &&
        named_added_items<T> && !temporary_added_items<T> &&
        named_removed_values<T> && !temporary_removed_values<T> &&
        named_removed_items<T> && !temporary_removed_items<T>;
    template <typename T> inline constexpr bool bundle_ranges_need_a_named_view =
        named_keys<T> && !temporary_keys<T> &&
        named_values<T> && !temporary_values<T> &&
        named_items<T> && !temporary_items<T> &&
        named_valid_values<T> && !temporary_valid_values<T> &&
        named_valid_items<T> && !temporary_valid_items<T> &&
        named_modified_values<T> && !temporary_modified_values<T> &&
        named_modified_items<T> && !temporary_modified_items<T>;

    static_assert(ranges_need_a_named_view<In<"d", TSD<Str, TS<Int>>>>);
    static_assert(ranges_need_a_named_view<In<"d", TSD<Str, TSD<Str, TS<Int>>>>>);
    static_assert(ranges_need_a_named_view<Out<TSD<Str, TS<Int>>>>);
    static_assert(ranges_need_a_named_view<Out<TSD<Str, TSD<Str, TS<Int>>>>>);
    static_assert(ranges_need_a_named_view<Out<TSL<TS<Int>, 2>>>);
    static_assert(ranges_need_a_named_view<TSDInputView>);
    static_assert(ranges_need_a_named_view<TSDOutputView>);
    static_assert(ranges_need_a_named_view<TSLOutputView>);
    static_assert(bundle_ranges_need_a_named_view<TSBOutputView>);
    static_assert(named_added_keys<TSDOutputView> && !temporary_added_keys<TSDOutputView>);
    static_assert(named_added_keys<Out<TSD<Str, TS<Int>>>> && !temporary_added_keys<Out<TSD<Str, TS<Int>>>>);
    // These delegate to the storage and keep no pointer to the view.
    static_assert(temporary_keys<TSDOutputView>);
}  // namespace
