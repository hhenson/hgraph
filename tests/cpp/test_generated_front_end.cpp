#include <hgraph/types/generated.h>

#include <catch2/catch_test_macros.hpp>

#include <utility>
#include <vector>

namespace
{
    struct SelectorConfig { hgraph::Int key; };
}

template <> struct hgraph::native_bundle<SelectorConfig>
{
    using schema = NominalBundle<"test.generated", "SelectorConfig", false, BundleParents<>,
                                 BundleArguments<>, Field<"key", Int>>;
    static constexpr auto members = std::tuple{&SelectorConfig::key};
};

namespace
{
    using namespace hgraph;
    using Number = TS<Int>;
    using Numbers = TSD<Int, Number>;

    struct Constant
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Scalar<"value", Int> value, Out<Number> out) { out.set(value.value()); }
    };

    struct Selector
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Scalar<"config", SelectorConfig> config, Out<Number> out) { out.set(config.value().key); }
    };

    struct Dictionary
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<Numbers> out)
        {
            out.set(3, Int{7});
            out.set(5, Int{11});
        }
    };

    struct Sum
    {
        static void eval(In<"a", Number> a, In<"b", Number> b, Out<Number> out, State<Int> state,
                         LoggerView logger, NodeScheduler, SingleShotScheduler, EvaluationClockView,
                         EngineControlView, GlobalStateView, DateTime)
        {
            state.set(a.value() + b.value());
            logger.debug("sum {}", state.get());
            out.set(state.get());
        }
    };

    struct PlusConstant
    {
        static Port<Number> compose(Wiring &w, Port<Number> value, Scalar<"extra", Int> extra)
        {
            return wire<Sum>(w, value, wire<Constant>(w, extra));
        }
    };

    struct AddKeyAndOffset
    {
        static Port<Number> compose(Wiring &w, Port<Number> key, Port<Number> element, Port<Number> offset)
        {
            return wire<Sum>(w, wire<Sum>(w, key, element), offset);
        }
    };

    struct Observe
    {
        static inline std::array<Int, 2> observed{};
        static void eval(In<"values", Numbers> values) { observed = {values[3].value(), values[5].value()}; }
    };

    using GrowingNumbers = TSL<Number>;
    using GrowingRefNumbers = TSL<REF<Number>>;
    using NestedGrowingNumbers = TSL<GrowingNumbers>;
    using PairNumbers = TSL<Number, 2>;
    using EmptyFixedNumbers = TSL<Number, 0>;
    using ElementPair = TSB<"GeneratedElementPair", Field<"left", Number>, Field<"right", Number>>;
    using GrowingPairs = TSL<ElementPair>;

    struct ScriptedGrowingNumbers
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<GrowingNumbers> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            switch (current)
            {
                case 0:
                    // Start empty (size 0): no write yet.
                    break;
                case 1:
                    // Grow extent to 2 before supplying element 1's value.
                    out.resize(2);
                    out[0].set(Int{10});
                    break;
                case 2:
                    // Supply element 1 and update element 0 in place.
                    out[0].set(Int{11});
                    out[1].set(Int{20});
                    break;
                case 3:
                    // Update element 1 in place (no resize, same reference).
                    out[1].set(Int{25});
                    break;
                case 4:
                    // Shrink below index 1.
                    out.resize(1);
                    break;
                case 5:
                    // Regrow past index 1 with a new value.
                    out[1].set(Int{77});
                    break;
                default:
                    return;
            }
            if (current < 5) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct ClockTicks
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Scalar<"count", Int> count, Out<Number> out, State<Int> step, NodeScheduler scheduler,
                         DateTime now)
        {
            const Int current = step.get();
            out.set(current);
            step.set(current + 1);
            if (current + 1 < count.value()) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct RecordOptionalNumber
    {
        static inline std::vector<Int> values{};
        static void eval(In<"item", Number, InputValidity::Unchecked> item, In<"clock", Number>)
        {
            values.push_back(item.valid() ? item.value() : Int{-1});
        }
    };

    struct RecordCheckedNumber
    {
        static inline std::vector<Int> values{};
        static void eval(In<"item", Number> item)
        {
            values.push_back(item.value());
        }
    };

    struct RecordRefEvents
    {
        static inline std::vector<bool> bound_events{};
        static void eval(In<"item", REF<Number>> item)
        {
            bound_events.push_back(!item.value().is_empty());
        }
    };

    struct ScriptedIndex
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<Number> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            static constexpr std::array<Int, 6> indices{Int{1}, Int{-1}, Int{-1}, Int{0}, Int{1}, Int{-1}};
            const Int current = step.get();
            out.set(indices[static_cast<std::size_t>(current)]);
            step.set(current + 1);
            if (current + 1 < static_cast<Int>(indices.size())) { scheduler.schedule(now + MIN_TD); }
        }
    };

    // Populates two elements once, then ticks single elements while the list
    // keeps its size. Cycles 1 and 4 leave the list untouched.
    struct ScriptedSteadyNumbers
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<GrowingNumbers> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            switch (current)
            {
                case 0:
                    out.resize(2);
                    out[0].set(Int{10});
                    out[1].set(Int{20});
                    break;
                case 2: out[0].set(Int{11}); break;
                case 3: out[1].set(Int{21}); break;
                case 5: out[1].set(Int{22}); break;
                default: break;
            }
            if (current < 5) { scheduler.schedule(now + MIN_TD); }
        }
    };

    // Publishes only when the index changes.
    struct ScriptedIndexChanges
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<Number> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.set(Int{0}); }
            else if (current == 1) { out.set(Int{1}); }
            else if (current == 4) { out.set(Int{-2}); }
            if (current < 4) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct RecordSelectedWakes
    {
        static inline std::vector<std::pair<Int, Int>> values{};  // (cycle, value)
        static void eval(In<"item", Number> item, DateTime now)
        {
            values.emplace_back(static_cast<Int>((now - MIN_ST) / MIN_TD), item.value());
        }
    };

    struct RecordListWakes
    {
        static inline std::vector<Int> cycles{};
        static void eval(In<"items", GrowingNumbers>, DateTime now)
        {
            cycles.push_back(static_cast<Int>((now - MIN_ST) / MIN_TD));
        }
    };

    struct ScriptedGrowingPairs
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<GrowingPairs> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.resize(0); }
            else if (current == 1)
            {
                auto item = out[0];
                item.field<"left">().set(Int{3});
                item.field<"right">().set(Int{4});
            }
            else if (current == 2) { out.resize(0); }
            else if (current == 3)
            {
                auto item = out[0];
                item.field<"left">().set(Int{9});
                item.field<"right">().set(Int{12});
            }
            if (current < 3) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct RecordPairSum
    {
        static inline std::vector<Int> sums{};
        static void eval(In<"pair", ElementPair, InputValidity::Unchecked> pair, In<"clock", Number>)
        {
            if (pair.valid() && pair.field<"left">().valid() && pair.field<"right">().valid())
            {
                sums.push_back(pair.field<"left">().value() + pair.field<"right">().value());
            }
            else
            {
                sums.push_back(Int{-1});
            }
        }
    };

    struct ScriptedNestedGrowing
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<NestedGrowingNumbers> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.resize(1); }
            else if (current == 1) { out[0][1].set(Int{42}); }
            else if (current == 2) { out[0][1].set(Int{43}); }
            else if (current == 3) { out.resize(0); }
            else if (current == 4) { out[0][1].set(Int{99}); }
            if (current < 4) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct ScriptedRefList
    {
        static constexpr bool schedule_on_start = true;
        static void eval(In<"first", REF<Number>> first, In<"second", REF<Number>> second,
                         Out<GrowingRefNumbers> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out[0].set(first.value()); }
            else if (current == 1) { out[0].set(second.value()); }
            else if (current == 2) { out.resize(0); }
            else if (current == 3) { out[0].set(first.value()); }
            if (current < 3) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct TickingValue
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Scalar<"base", Int> base, Out<Number> out, State<Int> step, NodeScheduler scheduler,
                         DateTime now)
        {
            const Int current = step.get();
            out.set(base.value() + current);
            step.set(current + 1);
            if (current < 3) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct ScriptedListRefSwitch
    {
        static constexpr bool schedule_on_start = true;
        static void eval(In<"first", REF<GrowingNumbers>> first, In<"second", REF<GrowingNumbers>> second,
                         Out<REF<GrowingNumbers>> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.set(first.value()); }
            else if (current == 1) { out.set(TimeSeriesReference::empty(schema_descriptor<GrowingNumbers>::ts_meta())); }
            else if (current == 2) { out.set(second.value()); }
            else if (current == 3) { out.set(first.value()); }
            if (current < 3) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct StaticGrowingList
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Scalar<"v0", Int> v0, Scalar<"v1", Int> v1, Out<GrowingNumbers> out)
        {
            out[0].set(v0.value());
            out[1].set(v1.value());
        }
    };

    struct DoubleNumber
    {
        static void eval(In<"x", Number> x, Out<Number> out) { out.set(x.value() * Int{2}); }
    };

    struct DoubleChild
    {
        static Port<Number> compose(Wiring &w, Port<Number> x) { return wire<DoubleNumber>(w, x); }
    };

    struct ProjectGrowingBoundary
    {
        static Port<Number> compose(Wiring &, Port<GrowingNumbers> items)
        {
            return tsl_element(items, 1);
        }
    };

    struct DelayedBranchSelector
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<Number> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.set(Int{0}); }
            else if (current == 1) { out.set(Int{1}); }
            if (current < 1) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct ZeroChild
    {
        static Port<Number> compose(Wiring &w, Port<GrowingNumbers>) { return wire<Constant>(w, Int{0}); }
    };

    struct ScriptedFixedPairRef
    {
        static constexpr bool schedule_on_start = true;
        static void eval(In<"pair", REF<PairNumbers>> pair, Out<REF<PairNumbers>> out, State<Int> step,
                         NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.set(TimeSeriesReference::empty(schema_descriptor<PairNumbers>::ts_meta())); }
            else if (current == 1) { out.set(pair.value()); }
            if (current < 1) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct StaticFixedPair
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<PairNumbers> out)
        {
            out[0].set(Int{5});
            out[1].set(Int{8});
        }
    };

    struct ResizeThenWriteGrowingList
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<GrowingNumbers> out, State<Int> step, NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.resize(2); }
            else if (current == 2) { out[1].set(Int{55}); }
            if (current < 2) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct RetargetInvalidListRef
    {
        static constexpr bool schedule_on_start = true;
        static void eval(In<"list", REF<GrowingNumbers>> list, Out<REF<GrowingNumbers>> out, State<Int> step,
                         NodeScheduler scheduler, DateTime now)
        {
            const Int current = step.get();
            step.set(current + 1);
            if (current == 0) { out.set(list.value()); }
            else if (current == 1) { out.set(TimeSeriesReference::empty(schema_descriptor<GrowingNumbers>::ts_meta())); }
            else if (current == 3) { out.set(list.value()); }
            if (current < 3) { scheduler.schedule(now + MIN_TD); }
        }
    };

    struct CaptureRefListBranch
    {
        static inline WiringPortRef captured_source{};
        static Port<Number> compose(Wiring &w)
        {
            return Port<void>{w, compiled::tsl_element(w, captured_source, 1)}.as<Number>();
        }
    };

    struct ZeroNoInputChild
    {
        static Port<Number> compose(Wiring &w) { return wire<Constant>(w, Int{0}); }
    };
}

TEST_CASE("generated header alone wires and runs concrete nodes, a switch and a keyed map")
{
    Wiring wiring;
    auto selector = wire<Selector>(wiring, SelectorConfig{1});
    auto offset = compiled::switch_(wiring, selector, std::array{selector.erased()},
                          {{Value{Int{1}}, compile_subgraph<PlusConstant>(wiring, Int{2})}});
    auto collection = wire<Dictionary>(wiring);
    auto result = compiled::map_(wiring, collection, std::array{std::move(offset)},
                       compile_subgraph<AddKeyAndOffset>(wiring), MapKeyArg::First);
    wire<Observe>(wiring, Port<void>{wiring, std::move(result)}.as<Numbers>());

    GraphExecutorBuilder builder;
    builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
    auto executor = builder.make_executor();
    executor.view().run();
    REQUIRE(Observe::observed == std::array<Int, 2>{13, 19});
}

TEST_CASE("generated front end projects growing TSL elements across growth, updates, shrink, and regrowth")
{
    RecordOptionalNumber::values.clear();
    RecordCheckedNumber::values.clear();
    RecordRefEvents::bound_events.clear();

    Wiring wiring;
    auto list = wire<ScriptedGrowingNumbers>(wiring);
    auto clock = wire<ClockTicks>(wiring, Int{6});
    auto elem1 = compiled::tsl_element(wiring, list, 1);
    auto elem1_again = compiled::tsl_element(wiring, list, 1);
    REQUIRE(elem1.same_source_as(elem1_again));
    REQUIRE(elem1.schema == schema_descriptor<REF<Number>>::ts_meta());

    wire<RecordOptionalNumber>(wiring, Port<void>{wiring, elem1}, clock);
    wire<RecordCheckedNumber>(wiring, Port<void>{wiring, elem1});
    wire<RecordRefEvents>(wiring, Port<void>{wiring, elem1});

    GraphExecutorBuilder builder;
    builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
    auto executor = builder.make_executor();
    executor.view().run();

    // Tick 0: empty (size 0) -> invalid (-1)
    // Tick 1: resized to 2, element 1 has no value yet -> still invalid (-1)
    // Tick 2: element 1 set to 20 -> 20
    // Tick 3: element 1 updated to 25 -> 25
    // Tick 4: shrunk to size 1 -> invalid (-1)
    // Tick 5: regrown with element 1 = 77 -> 77
    REQUIRE(RecordOptionalNumber::values == std::vector<Int>{-1, -1, 20, 25, -1, 77});
    REQUIRE(RecordCheckedNumber::values == std::vector<Int>{20, 25, 77});
    // Reference transitions only on: start (empty), tick 1 (bound to new slot 1),
    // tick 4 (empty on shrink), tick 5 (bound on regrowth) — NOT on tick 2/3 value updates!
    REQUIRE(RecordRefEvents::bound_events == std::vector<bool>{false, true, false, true});
}

TEST_CASE("generated front end projects growing TSL with live index including negative offsets")
{
    RecordOptionalNumber::values.clear();

    Wiring wiring;
    auto list = wire<ScriptedGrowingNumbers>(wiring);
    auto index = wire<ScriptedIndex>(wiring);
    auto clock = wire<ClockTicks>(wiring, Int{6});
    auto selected = tsl_element(list, index);

    wire<RecordOptionalNumber>(wiring, selected, clock);

    GraphExecutorBuilder builder;
    builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
    auto executor = builder.make_executor();
    executor.view().run();

    // Tick 0: size 0, index 1 -> invalid (-1)
    // Tick 1: size 2 (elem0=10, elem1=unset), index -1 -> elem1 invalid (-1)
    // Tick 2: size 2 (elem0=11, elem1=20), index -1 -> 20
    // Tick 3: size 2 (elem0=11, elem1=25), index 0 -> 11
    // Tick 4: size 1 (elem0=11), index 1 -> out of range (-1)
    // Tick 5: size 2 (elem0=11, elem1=77), index -1 -> 77
    REQUIRE(RecordOptionalNumber::values == std::vector<Int>{-1, -1, 20, 11, -1, 77});
}

TEST_CASE("generated front end live index wakes on an index-only change and ignores deselected elements")
{
    RecordSelectedWakes::values.clear();
    RecordListWakes::cycles.clear();

    Wiring wiring;
    auto list = wire<ScriptedSteadyNumbers>(wiring);
    auto index = wire<ScriptedIndexChanges>(wiring);
    auto selected = tsl_element(list, index);

    // Each sink is driven by its one port only; no clock wakes it.
    wire<RecordSelectedWakes>(wiring, selected);
    wire<RecordListWakes>(wiring, list);

    GraphExecutorBuilder builder;
    builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
    auto executor = builder.make_executor();
    executor.view().run();

    // Cycles 1 and 4 change the index alone; cycle 4 uses a negative index.
    REQUIRE(RecordListWakes::cycles == std::vector<Int>{0, 2, 3, 5});
    // Cycle 0: index 0 -> 10. Cycle 1: index 1 -> 20. Cycle 2: element 0 is
    // deselected -> quiet. Cycle 3: element 1 -> 21. Cycle 4: index -2 -> 11.
    // Cycle 5: element 1 is deselected -> quiet.
    REQUIRE(RecordSelectedWakes::values ==
            std::vector<std::pair<Int, Int>>{{0, 10}, {1, 20}, {3, 21}, {4, 11}});
}

TEST_CASE("generated front end projects structured, nested growing, and REF-element growing TSLs")
{
    SECTION("growing TSL of TSB")
    {
        RecordPairSum::sums.clear();
        Wiring wiring;
        auto pairs = wire<ScriptedGrowingPairs>(wiring);
        auto clock = wire<ClockTicks>(wiring, Int{4});
        auto first = tsl_element(pairs, 0);
        wire<RecordPairSum>(wiring, first, clock);

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
        builder.make_executor().view().run();
        REQUIRE(RecordPairSum::sums == std::vector<Int>{-1, 7, -1, 21});
    }

    SECTION("chained growing TSL of growing TSL")
    {
        RecordOptionalNumber::values.clear();
        Wiring wiring;
        auto matrix = wire<ScriptedNestedGrowing>(wiring);
        auto clock = wire<ClockTicks>(wiring, Int{5});
        auto leaf = tsl_element(tsl_element(matrix, 0), 1);
        wire<RecordOptionalNumber>(wiring, leaf, clock);

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
        builder.make_executor().view().run();
        REQUIRE(RecordOptionalNumber::values == std::vector<Int>{-1, 42, 43, -1, 99});
    }

    SECTION("growing TSL of REF elements tracks interior reference rebinds")
    {
        RecordOptionalNumber::values.clear();
        Wiring wiring;
        auto first = wire<TickingValue>(wiring, Int{100});
        auto second = wire<TickingValue>(wiring, Int{200});
        auto refs = wire<ScriptedRefList>(wiring, first, second);
        auto clock = wire<ClockTicks>(wiring, Int{4});
        auto projected = compiled::tsl_element(wiring, refs, 0);
        REQUIRE(projected.schema == schema_descriptor<REF<Number>>::ts_meta());
        wire<RecordOptionalNumber>(wiring, Port<void>{wiring, projected}, clock);

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
        builder.make_executor().view().run();
        // Tick 0: first = 100
        // Tick 1: rebound to second = 201
        // Tick 2: shrunk to 0 -> -1
        // Tick 3: regrown, bound to first = 103
        REQUIRE(RecordOptionalNumber::values == std::vector<Int>{100, 201, -1, 103});
    }
}

TEST_CASE("generated front end projects growing TSL behind REF, compiled map_, and switch_ branches")
{
    SECTION("REF<TSL<TS<Int>>> retargets between lists and empty")
    {
        RecordOptionalNumber::values.clear();
        Wiring wiring;
        auto first = wire<StaticGrowingList>(wiring, Int{10}, Int{20});
        auto second = wire<StaticGrowingList>(wiring, Int{30}, Int{40});
        auto switched = wire<ScriptedListRefSwitch>(wiring, first, second);
        auto clock = wire<ClockTicks>(wiring, Int{4});
        auto elem = tsl_element(switched, 1);
        wire<RecordOptionalNumber>(wiring, elem, clock);

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
        builder.make_executor().view().run();
        REQUIRE(RecordOptionalNumber::values == std::vector<Int>{20, -1, 40, 20});
    }

    SECTION("compiled::map_ over growing TSL projected by compiled::tsl_element")
    {
        RecordOptionalNumber::values.clear();
        Wiring wiring;
        auto source = wire<ScriptedGrowingNumbers>(wiring);
        auto mapped = compiled::map_(wiring, source, {}, compile_subgraph<DoubleChild>(wiring));
        auto clock = wire<ClockTicks>(wiring, Int{6});
        auto elem1 = compiled::tsl_element(wiring, mapped, 1);
        wire<RecordOptionalNumber>(wiring, Port<void>{wiring, elem1}, clock);

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 10 * MIN_TD);
        builder.make_executor().view().run();
        REQUIRE(RecordOptionalNumber::values == std::vector<Int>{-1, -1, 40, 50, -1, 154});
    }

    SECTION("already-populated growing TSL projected inside a switch_ branch started later")
    {
        RecordCheckedNumber::values.clear();
        Wiring wiring;
        auto items = wire<StaticGrowingList>(wiring, Int{5}, Int{9});
        auto selector = wire<DelayedBranchSelector>(wiring);
        std::vector<SwitchBranchGraph> branches{
            {Value{Int{0}}, compile_subgraph<ZeroChild>(wiring)},
            {Value{Int{1}}, compile_subgraph<ProjectGrowingBoundary>(wiring)},
        };
        auto selected = compiled::switch_(wiring, selector, std::array{items.erased()}, std::move(branches));
        wire<RecordCheckedNumber>(wiring, Port<void>{wiring, selected});

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 5 * MIN_TD);
        builder.make_executor().view().run();
        REQUIRE(RecordCheckedNumber::values == std::vector<Int>{0, 9});
    }

    SECTION("REF<growing TSL> unbinds even when the prior list was resized without valid values")
    {
        RecordOptionalNumber::values.clear();
        Wiring wiring;
        auto list = wire<ResizeThenWriteGrowingList>(wiring);
        auto switched = wire<RetargetInvalidListRef>(wiring, list);
        auto clock = wire<ClockTicks>(wiring, Int{4});
        auto elem = compiled::tsl_element(wiring, switched, 1);
        wire<RecordOptionalNumber>(wiring, Port<void>{wiring, elem}, clock);

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 8 * MIN_TD);
        builder.make_executor().view().run();
        // Tick 0: bound to resized-but-invalid list -> -1
        // Tick 1: switched to empty -> unbound -> -1
        // Tick 2: list[1] becomes 55 while unbound -> MUST NOT leak -> -1
        // Tick 3: rebound to list -> 55
        REQUIRE(RecordOptionalNumber::values == std::vector<Int>{-1, -1, -1, 55});
    }

    SECTION("captured outer REF<growing TSL> inside a switch_ branch follows outer retargets")
    {
        RecordOptionalNumber::values.clear();
        Wiring wiring;
        auto first = wire<StaticGrowingList>(wiring, Int{10}, Int{20});
        auto second = wire<StaticGrowingList>(wiring, Int{30}, Int{40});
        auto switched = wire<ScriptedListRefSwitch>(wiring, first, second);
        auto selector = wire<DelayedBranchSelector>(wiring);
        auto clock = wire<ClockTicks>(wiring, Int{4});

        CaptureRefListBranch::captured_source = switched.erased();
        std::vector<SwitchBranchGraph> branches{
            {Value{Int{0}}, compile_subgraph<ZeroNoInputChild>(wiring)},
            {Value{Int{1}}, compile_subgraph<CaptureRefListBranch>(wiring)},
        };
        auto selected = compiled::switch_(wiring, selector, {}, std::move(branches));
        wire<RecordOptionalNumber>(wiring, Port<void>{wiring, selected}, clock);

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 8 * MIN_TD);
        builder.make_executor().view().run();
        // Tick 0: branch 0 -> 0
        // Tick 1: branch 1 active while switched is empty -> -1
        // Tick 2: switched -> second -> 40
        // Tick 3: switched -> first -> 20
        REQUIRE(RecordOptionalNumber::values == std::vector<Int>{0, -1, 40, 20});
    }
}

TEST_CASE("typed constant TSL projection uses wiring only when it needs a node")
{
    SECTION("direct fixed boundary preserves its source and appends the index")
    {
        const Port<PairNumbers> pair{
            WiringPortRef::boundary_source(3, {4}, schema_descriptor<PairNumbers>::ts_meta())};

        const auto element = tsl_element(pair, 1);
        const auto ref = element.erased();
        REQUIRE(element.wiring() == nullptr);
        REQUIRE(ref.is_boundary_source());
        CHECK(ref.boundary_arg_index() == 3);
        CHECK(ref.boundary_path() == std::vector<std::size_t>{4, 1});
        CHECK(ref.schema == schema_descriptor<Number>::ts_meta());
    }

    SECTION("direct fixed boundary rejects an out-of-range index")
    {
        const Port<PairNumbers> pair{
            WiringPortRef::boundary_source(0, {}, schema_descriptor<PairNumbers>::ts_meta())};

        REQUIRE_THROWS_AS((void)tsl_element(pair, 2), std::out_of_range);
    }

    SECTION("growing list still wires a reference-designating projection node")
    {
        Wiring wiring;
        const auto list = wire<ScriptedGrowingNumbers>(wiring);

        const auto element = tsl_element(list, 1);
        const auto ref = compiled::tsl_element(wiring, list, 1);
        REQUIRE(element.wiring() == &wiring);
        REQUIRE(ref.is_peered_source());
        CHECK(ref.peered_node() != list.node());
        CHECK(ref.schema == schema_descriptor<REF<Number>>::ts_meta());
        CHECK(element.node() == ref.peered_node());
        CHECK(element.path() == ref.peered_path());
    }
}

TEST_CASE("generated front end handles fixed TSL projections and validates invalid inputs")
{
    SECTION("direct fixed TSL projects without a node and REF<fixed TSL> tracks empty-to-bound")
    {
        RecordOptionalNumber::values.clear();
        RecordCheckedNumber::values.clear();
        Wiring wiring;
        auto pair = wire<StaticFixedPair>(wiring);
        auto direct_elem = compiled::tsl_element(wiring, pair, 1);
        REQUIRE(direct_elem.is_peered_source());
        REQUIRE(direct_elem.peered_node() == pair.node());
        REQUIRE(direct_elem.peered_path() == std::vector<std::size_t>{1});

        auto pair_ref = wire<ScriptedFixedPairRef>(wiring, pair);
        auto idx = wire<Constant>(wiring, Int{1});
        auto clock = wire<ClockTicks>(wiring, Int{2});
        auto dynamic_elem = compiled::tsl_element(wiring, pair_ref, idx);
        auto const_ref_elem = compiled::tsl_element(wiring, pair_ref, 1);
        wire<RecordOptionalNumber>(wiring, Port<void>{wiring, dynamic_elem}, clock);
        wire<RecordCheckedNumber>(wiring, Port<void>{wiring, const_ref_elem});

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + 5 * MIN_TD);
        builder.make_executor().view().run();
        REQUIRE(RecordOptionalNumber::values == std::vector<Int>{-1, 8});
        REQUIRE(RecordCheckedNumber::values == std::vector<Int>{8});
    }

    SECTION("out-of-range live index on fixed TSL throws at runtime")
    {
        Wiring wiring;
        auto pair = wire<StaticFixedPair>(wiring);
        auto bad_idx = wire<Constant>(wiring, Int{5});
        auto elem = compiled::tsl_element(wiring, pair, bad_idx);
        wire<RecordCheckedNumber>(wiring, Port<void>{wiring, elem});

        GraphExecutorBuilder builder;
        builder.graph_builder(std::move(wiring).finish()).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
        auto executor = builder.make_executor();
        REQUIRE_THROWS_AS(executor.view().run(), std::runtime_error);
    }

    SECTION("invalid inputs and bounds checks")
    {
        Wiring wiring;
        auto scalar = wire<Constant>(wiring, Int{1});
        auto fixed_pair = wire<StaticFixedPair>(wiring);
        auto growing = wire<ScriptedGrowingNumbers>(wiring);

        REQUIRE_THROWS_AS((void)compiled::tsl_element(wiring, WiringPortRef{}, 0), std::logic_error);
        REQUIRE_THROWS_AS((void)compiled::tsl_element(wiring, scalar, 0), std::invalid_argument);
        REQUIRE_THROWS_AS((void)compiled::tsl_element(wiring, fixed_pair, 2), std::out_of_range);
        REQUIRE_THROWS_AS(
            (void)compiled::tsl_element(
                wiring, WiringPortRef::null_source(schema_descriptor<EmptyFixedNumbers>::ts_meta()), 0),
            std::out_of_range);
        REQUIRE_THROWS_AS(
            (void)compiled::tsl_element(wiring, growing, std::numeric_limits<std::size_t>::max()),
            std::out_of_range);
        REQUIRE_THROWS_AS((void)compiled::tsl_element(wiring, growing, WiringPortRef{}), std::logic_error);
        REQUIRE_THROWS_AS((void)compiled::tsl_element(wiring, growing, fixed_pair), std::invalid_argument);

        auto null_growing = WiringPortRef::null_source(schema_descriptor<GrowingNumbers>::ts_meta());
        auto null_elem = compiled::tsl_element(wiring, null_growing, 0);
        REQUIRE(null_elem.is_null_source());
        REQUIRE(null_elem.schema == schema_descriptor<REF<Number>>::ts_meta());
    }
}
