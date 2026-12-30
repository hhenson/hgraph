// TSL (list time-series) authoring + testing, recursive over an arbitrary child
// schema. In<TSL<C,N>>/Out<TSL<C,N>> derive from the erased list views and expose
// recursive child selectors (in[i] -> In<"",C>, out[i] -> Out<C>); the per-cycle
// delta is the canonical Map<int, delta(C)> Value built by list_delta and compared
// via Value::equals. Covers fixed and dynamic lists, scalar children (TS), and a
// nested set child (TSS).

#include <hgraph/lib/std/operators/collection.h>
#include <hgraph/lib/std/operators/comparison.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/output_mutation.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;  // `none`, eval_node, replay, record, set_delta, list_delta

    using Shape = NominalBundle<"tests.fixed_shapes", "Shape", true, BundleParents<>, BundleArguments<>,
                                Field<"name", Str>>;
    using Round = NominalBundle<"tests.fixed_shapes", "Round", false, BundleParents<Shape>, BundleArguments<>,
                                Field<"name", Str>, Field<"radius", Float>>;
    using Square = NominalBundle<"tests.fixed_shapes", "Square", false, BundleParents<Shape>, BundleArguments<>,
                                 Field<"name", Str>, Field<"side", Float>>;
    using Shapes = TSL<TS<Shape>, 3>;

    template <typename Alternative>
    Value shape_value(const Str &name)
    {
        BundleBuilder fields{ValuePlanFactory::instance().type_for(value_schema_descriptor<Alternative>::value_meta())};
        fields.set(0, Value{name}.view());
        fields.set(1, Value{Float{2.0}}.view());
        return fields.build();
    }

    struct WriteShapes
    {
        static constexpr auto name = "write_fixed_shapes";
        static void eval(In<"step", TS<Int>> step, Out<Shapes> out)
        {
            if (step.value() == 1)
            {
                out.apply(0, shape_value<Round>("r").view());
                out.apply(1, shape_value<Round>("s").view());
                out.apply(2, shape_value<Round>("t").view());
            }
            else
            {
                out.apply(1, shape_value<Square>(Str(96, 'x')).view());
            }
        }
    };

    struct ReadShapes
    {
        static constexpr auto name = "read_fixed_shapes";
        static void eval(In<"shapes", Shapes> shapes, Out<TS<Str>> out)
        {
            Str result;
            for (std::size_t i = 0; i < shapes.size(); ++i)
            {
                const auto child = shapes[i].base().value().concrete();
                result += child.schema() == value_schema_descriptor<Round>::value_meta() ? "R" : "S";
                result += child.as_bundle().at(0).checked_as<Str>();
            }
            out.set(result);
        }
    };

    struct ShapeGraph
    {
        static constexpr auto name = "fixed_shapes_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<ReadShapes>(w, wire<WriteShapes>(w, step));
        }
    };

    // A structural Shape writes its name directly into the array slot. This
    // exercises a different lifetime from assigning a whole TS<Shape>.
    using ShapeFields = NominalTSB<Shape, Field<"name", TS<Str>>>;
    using ShapeRows = TSL<ShapeFields, 3>;

    struct WriteShapeFields
    {
        static constexpr auto name = "write_fixed_shape_fields";
        static void eval(In<"step", TS<Int>> step, Out<ShapeRows> out)
        {
            if (step.value() == 1)
            {
                out[0].field<"name">().set(Str{"r"});
                out[1].field<"name">().set(Str{"s"});
                out[2].field<"name">().set(Str{"t"});
            }
            else
            {
                out[1].field<"name">().set(Str(96, 'x'));
            }
        }
    };

    struct ReadShapeFields
    {
        static constexpr auto name = "read_fixed_shape_fields";
        static void eval(In<"items", ShapeRows> items, Out<TS<Str>> out)
        {
            Str names;
            for (std::size_t i = 0; i < items.size(); ++i) { names += items[i].field<"name">().value(); }
            out.set(names);
        }
    };

    struct ShapeFieldsGraph
    {
        static constexpr auto name = "fixed_shape_fields_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<ReadShapeFields>(w, wire<WriteShapeFields>(w, step));
        }
    };

    // TS<Int> -> TSL<TS<Int>, 2>: child 0 = value, child 1 = value * 10. Exercises both
    // Out<TSL> forms — the flat `set(i, v)` and the per-child `out[i].set(v)`.
    struct Spread
    {
        static constexpr auto name = "tsl_spread";
        static void           eval(In<"in", TS<Int>> in, Out<TSL<TS<Int>, 2>> out)
        {
            out.set(0, in.value());
            out[1].set(in.value() * 10);
        }
    };

    // TSL<TS<Int>, 2> -> TS<Int>: sum of the two children's current values (recursive
    // child selectors: l[i] is an In<"", TS<Int>>).
    struct Total
    {
        static constexpr auto name = "tsl_total";
        static void           eval(In<"l", TSL<TS<Int>, 2>> l, Out<TS<Int>> out) { out.set(l[0].value() + l[1].value()); }
    };

    // TSL<TS<Int>, 2> -> TS<Int>: number of children that ticked this cycle (the size
    // of the canonical delta map).
    struct ModifiedCount
    {
        static constexpr auto name = "tsl_modified_count";
        static void           eval(In<"l", TSL<TS<Int>, 2>> l, Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(l.delta().as_bundle().at("modified").as_map().size()));
        }
    };

    // TSL<TS<Int>> -> TSL<TS<Int>>: re-tick each modified child, so the output delta
    // mirrors the input.
    struct MirrorList
    {
        static constexpr auto name = "tsl_mirror";
        static void           eval(In<"l", TSL<TS<Int>, 2>> l, Out<TSL<TS<Int>, 2>> out)
        {
            for (auto &&[index, child] : l.modified_items()) { out.set(index, child.value().template checked_as<Int>()); }
        }
    };

    // TS<Int> -> dynamic TSL<TS<Int>>: index 0 exists from the first tick and index 1
    // is appended later. This exercises dynamic Out<TSL>::at growth.
    struct DynamicSpread
    {
        static constexpr auto name = "dynamic_tsl_spread";
        static void           eval(In<"in", TS<Int>> in, Out<TSL<TS<Int>>> out)
        {
            out[0].set(in.value());
            if (in.value() >= 2) { out[1].set(in.value() * 10); }
        }
    };

    // dynamic TSL<TS<Int>> -> TS<Int>: reads the live target-bound size and sums the
    // currently valid child values.
    struct DynamicTotal
    {
        static constexpr auto name = "dynamic_tsl_total";
        static void           eval(In<"l", TSL<TS<Int>>> l, Out<TS<Int>> out)
        {
            Int total = 0;
            for (std::size_t i = 0; i < l.size(); ++i)
            {
                auto child = l[i];
                if (child.valid()) { total += child.value(); }
            }
            out.set(total);
        }
    };

    struct DynamicMirrorList
    {
        static constexpr auto name = "dynamic_tsl_mirror";
        static void           eval(In<"l", TSL<TS<Int>>> l, Out<TSL<TS<Int>>> out)
        {
            for (auto &&[index, child] : l.modified_items()) { out.set(index, child.value().template checked_as<Int>()); }
        }
    };

    struct SpreadGraph
    {
        static constexpr auto name = "tsl_spread_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto sp  = wire<Spread>(w, src);   // -> Port<TSL<TS<Int>, 2>>
            auto tot = wire<Total>(w, sp);
            wire<stdlib::dense_record_impl>(w, tot, Str{"out"});
        }
    };

    struct ListDeltaGraph
    {
        static constexpr auto name = "tsl_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TSL<TS<Int>, 2>>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };

    struct DynamicSpreadGraph
    {
        static constexpr auto name = "dynamic_tsl_spread_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TS<Int>>(w, Str{"in"});
            auto sp  = wire<DynamicSpread>(w, src);  // -> Port<TSL<TS<Int>>>
            auto tot = wire<DynamicTotal>(w, sp);
            wire<stdlib::dense_record_impl>(w, tot, Str{"out"});
        }
    };

    struct DynamicListDeltaGraph
    {
        static constexpr auto name = "dynamic_tsl_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TSL<TS<Int>>>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };

    // A fixed TSL whose child is a slot-oriented TSS — exercises embedded child storage.
    struct ListSetDeltaGraph
    {
        static constexpr auto name = "tsl_set_delta_graph";
        static void           compose(Wiring &w)
        {
            auto src = wire<stdlib::replay_impl, TSL<TSS<Int>, 2>>(w, Str{"in"});
            wire<stdlib::dense_record_impl>(w, src, Str{"out"});
        }
    };
}  // namespace

TEST_CASE("fixed TSL owns text across a change of concrete type and graph teardown", "[hgraph#2684]")
{
    // Register both alternatives before the graph captures its closed union.
    (void)value_schema_descriptor<Round>::value_meta();
    (void)value_schema_descriptor<Square>::value_meta();
    CHECK_OUTPUT(eval_node<ShapeGraph>(values<Int>(1, 2)),
                 values<Str>(Str{"RrRsRt"}, Str{"RrS"} + Str(96, 'x') + "Rt"));
}

TEST_CASE("fixed TSL writes abstract bundle fields and frees their strings at graph teardown", "[hgraph#2684]")
{
    (void)value_schema_descriptor<Round>::value_meta();
    const auto recorded = eval_node<ShapeFieldsGraph>(values<Int>(1, 2));
    CHECK_OUTPUT(recorded, values<Str>(Str{"rst"}, Str{"r"} + Str(96, 'x') + "t"));
}

TEST_CASE("fixed TSL child addresses and lifetimes follow the supplied union plan", "[hgraph#2684]")
{
    const auto *schema = schema_descriptor<Shapes>::ts_meta();
    const auto round = shape_value<Round>("r");
    const auto square = shape_value<Square>(Str(96, 'x'));
    const auto snapshot = TypeRealizationSnapshot::capture(TypeRegistry::instance());
    const auto binding = snapshot->type_for(schema->value_schema);
    const auto &plan = binding.checked_plan();
    // Resolve explicitly, outside a realization scope. The base schema alone
    // has neither the tag nor enough space for the largest alternative.
    TSOutput output{TSDataPlanFactory::instance().output_type_for(schema, binding)};
    auto root = output.data_view();
    auto list = root.as_list();
    const auto &layout = static_cast<const FixedTSLDataLayout &>(root.layout());
    for (std::size_t i = 0; i < 3; ++i)
    {
        auto child = list.at(i);
        REQUIRE(child.begin_mutation(MIN_ST).copy_value_from(round.view()));
    }

    using Owner = MemoryUtils::ErasedOwner<>;
    auto copy = Owner::owning_copy(plan, MemoryUtils::advance(root.data(), layout.value_offset));
    auto moved = Owner::owning_constructed(plan, [&](void *dst) { plan.move_construct(dst, copy.data()); });
    auto middle = list.at(1);
    REQUIRE(middle.begin_mutation(MIN_ST + TimeDelta{1}).copy_value_from(square.view()));
    const ValueView moved_list{binding, moved.data()};
    CHECK(moved_list.as_list().at(1).concrete().schema() == round.schema());
    plan.copy_assign(copy.data(), MemoryUtils::advance(root.data(), layout.value_offset));
    plan.move_assign(moved.data(), copy.data());
    const auto result = moved_list.as_list().at(1).concrete();
    REQUIRE(result.schema() == square.schema());
    CHECK(result.as_bundle().at(0).checked_as<Str>() == Str(96, 'x'));

    CHECK(layout.element_value_stride == plan.array_stride());
    for (std::size_t i = 0; i < 3; ++i)
    {
        auto child = list.at(i);
        CHECK(child.layout().value_binding == snapshot->type_for(schema->element_ts()->value_schema));
        CHECK(child.layout().value_offset == layout.element_value_offset(i));
    }
}

TEST_CASE("fixed lists of field-expanded bundles construct strings where the fields write them", "[hgraph#2684]")
{
    auto &registry = TypeRegistry::instance();
    const auto *shape = value_schema_descriptor<Shape>::value_meta();
    (void)value_schema_descriptor<Round>::value_meta();
    const auto *inner = registry.tsl(registry.tsb(shape), 3);
    const auto *outer = registry.tsl(inner, 2);
    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope scope{snapshot.get()};
    TSOutput output{outer};
    auto root = output.data_view();
    auto rows = root.as_list();
    auto row = rows.at(1);
    auto items = row.as_list();
    auto item = items.at(2);
    auto fields = item.as_bundle();
    auto name = fields.at("name");
    REQUIRE(name.begin_mutation(MIN_ST).copy_value_from(Value{Str(96, 'z')}.view()));
    CHECK(name.value().checked_as<Str>() == Str(96, 'z'));
}

TEST_CASE("tsl: list_delta map and positional forms agree (canonical Value)")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const Value a = list_delta<TS<Int>>({{0, 10}, {2, 30}});
    const Value b = list_delta<TS<Int>>({10, none, 30});  // positional: index 1 skipped
    CHECK(a.equals(b));

    const auto map = a.view().as_bundle().at("modified").as_map();
    CHECK(map.size() == 2);
    CHECK(map.contains(Value{Int{0}}.view()));
    CHECK_FALSE(map.contains(Value{Int{1}}.view()));
    CHECK(map.at(Value{Int{2}}.view()).checked_as<Int>() == 30);

    CHECK_FALSE(a.equals(list_delta<TS<Int>>({{0, 10}, {2, 31}})));  // different value
}

TEST_CASE("tsl: Out<TSL> sets children and In<TSL> reads the values back")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    GraphBuilder gb = build_graph<SpreadGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    // child0 = v, child1 = 10v -> sum = 11v.
    CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {11, 22, 33});
}

TEST_CASE("tsl: dynamic TSL output grows and target-bound input reads the live size")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    GraphBuilder gb = build_graph<DynamicSpreadGraph>();
    testing::set_replay_values<Int>(gb.global_state(), "in", {1, 2, 3});

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    // tick 1: [1], tick 2: [2,20], tick 3: [3,30].
    CHECK_OUTPUT(testing::get_recorded_values<Int>(ex.view().graph().global_state(), "out"), {1, 22, 33});
}

TEST_CASE("tsl: replay<TSL> -> record<TSL> round-trips list deltas (modified children only)")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const std::vector<std::optional<Value>> deltas{
        list_delta<TS<Int>>({{0, 1}, {1, 2}}),   // both children tick
        list_delta<TS<Int>>({{0, 5}}),            // only child 0 ticks
        list_delta<TS<Int>>({{1, 9}}),            // only child 1 ticks
    };

    GraphBuilder gb = build_graph<ListDeltaGraph>();
    testing::set_replay_deltas(gb.global_state(), "in", deltas);

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 {list_delta<TS<Int>>({{0, 1}, {1, 2}}), list_delta<TS<Int>>({{0, 5}}), list_delta<TS<Int>>({{1, 9}})});
}

TEST_CASE("tsl: dynamic replay<TSL> -> record<TSL> round-trips dynamic list deltas")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const std::vector<std::optional<Value>> deltas{
        dynamic_list_delta<TS<Int>>({{0, 1}}),
        dynamic_list_delta<TS<Int>>({{0, 5}, {1, 9}}),
        dynamic_list_delta<TS<Int>>({{1, 11}}),
    };

    GraphBuilder gb = build_graph<DynamicListDeltaGraph>();
    testing::set_replay_deltas(gb.global_state(), "in", deltas);

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 {dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1), dynamic_list_delta<TS<Int>>({{0, 5}, {1, 9}}, {}, 2),
                  dynamic_list_delta<TS<Int>>({{1, 11}})});
}

TEST_CASE("tsl: eval_node drives scalar-child TSL inputs/outputs as canonical deltas")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // TS -> TSL: each value spreads to {0: v, 1: 10v}.
    CHECK_OUTPUT(testing::eval_node<Spread>({1, 2}),
                 {list_delta<TS<Int>>({{0, 1}, {1, 10}}), list_delta<TS<Int>>({{0, 2}, {1, 20}})});

    // TSL -> TS: sum of children (child 1 persists across the second cycle).
    const std::vector<std::optional<Value>> in{list_delta<TS<Int>>({{0, 1}, {1, 2}}), list_delta<TS<Int>>({{0, 5}})};
    CHECK_OUTPUT(testing::eval_node<Total>(in), {3, 7});

    // TSL -> TS: count of children modified each cycle.
    CHECK_OUTPUT(testing::eval_node<ModifiedCount>(in), {2, 1});

    // TSL -> TSL: re-applying the delta round-trips it.
    CHECK_OUTPUT(testing::eval_node<MirrorList>(in), in);

    // Dynamic TSL -> dynamic TSL: the same erased replay/record harness applies
    // to dynamic lists, whose delta additionally carries `removed`.
    const std::vector<std::optional<Value>> dynamic_in{dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1),
                                                       dynamic_list_delta<TS<Int>>({{0, 5}, {1, 9}}, {}, 2),
                                                       dynamic_list_delta<TS<Int>>({{1, 11}})};
    CHECK_OUTPUT(testing::eval_node<DynamicMirrorList>(dynamic_in), dynamic_in);
}

TEST_CASE("tsl: recursive - list_delta over container children builds nested canonical Values")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // TSL<TSS<Int>> delta: Map<int, Bundle{added:Set, removed:Set}> — set_delta nested
    // in list_delta. Equality is order-independent at every level (map keys + set elems).
    const Value sd = list_delta<TSS<Int>>({{0, set_delta<Int>({1, 2}, {})}, {1, set_delta<Int>({9}, {})}});
    CHECK(sd.equals(list_delta<TSS<Int>>({{1, set_delta<Int>({9}, {})}, {0, set_delta<Int>({2, 1}, {})}})));
    CHECK_FALSE(sd.equals(list_delta<TSS<Int>>({{0, set_delta<Int>({1, 2}, {})}})));
    {
        const auto map    = sd.view().as_bundle().at("modified").as_map();
        const auto child0 = map.at(Value{Int{0}}.view()).as_bundle();  // a Bundle{added,removed}
        CHECK(map.size() == 2);
        CHECK(child0.field("added").as_set().size() == 2);
        CHECK(child0.field("removed").as_set().size() == 0);
    }

    // The outer modified map stores each nested list delta.
    const Value nd = list_delta<TSL<TS<Int>, 2>>({{0, list_delta<TS<Int>>({{0, 7}, {1, 8}})}});
    CHECK(nd.equals(list_delta<TSL<TS<Int>, 2>>({{0, list_delta<TS<Int>>({{1, 8}, {0, 7}})}})));
    CHECK(nd.view().as_bundle().at("modified").as_map().at(Value{Int{0}}.view()).as_bundle().at("modified").as_map().size() == 2);

}

TEST_CASE("tsl: a TSL<TSS> executes end-to-end (replay -> record round-trips list-of-set deltas)")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // Each updated position carries a set delta.
    // The second cycle modifies ONLY element 1, exercising a non-root child slot
    // storage object owned by the fixed list.
    const std::vector<std::optional<Value>> deltas{
        list_delta<TSS<Int>>({{0, set_delta<Int>({1, 2}, {})}, {1, set_delta<Int>({9}, {})}}),
        list_delta<TSS<Int>>({{1, set_delta<Int>({8}, {9})}}),
        list_delta<TSS<Int>>({{0, set_delta<Int>({3}, {1})}}),
    };

    GraphBuilder gb = build_graph<ListSetDeltaGraph>();
    testing::set_replay_deltas(gb.global_state(), "in", deltas);

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(testing::get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 {list_delta<TSS<Int>>({{0, set_delta<Int>({1, 2}, {})}, {1, set_delta<Int>({9}, {})}}),
                  list_delta<TSS<Int>>({{1, set_delta<Int>({8}, {9})}}),
                  list_delta<TSS<Int>>({{0, set_delta<Int>({3}, {1})}})});
}

namespace
{
    struct PublishFixedEmptyList
    {
        static constexpr auto name = "tsl_publish_fixed_empty";
        static void eval(In<"step", TS<Int>> step, Out<TSL<TS<Int>, 0>> out)
        {
            const auto now = out.evaluation_time();
            const Value empty_list{ValuePlanFactory::instance().type_for(
                schema_descriptor<TSL<TS<Int>, 0>>::ts_meta()->value_schema)};
            if (step.value() == 0 || step.value() == 1)
            {
                apply_current_value(out.base(), empty_list.view());
            }
            else if (step.value() == 2)
            {
                CHECK(out.base().begin_mutation(now).invalidate());
            }
            else if (step.value() == 3)
            {
                out.base().data_view().begin_mutation(now).mark_empty_delta();
            }
        }
    };

    struct InspectFixedEmptyList
    {
        static constexpr auto name = "tsl_inspect_fixed_empty";
        static void eval(In<"items", TSL<TS<Int>, 0>, InputValidity::Unchecked> items, In<"step", TS<Int>> step, Out<TS<Int>> out)
        {
            CHECK(items.size() == 0);
            CHECK(items.empty());
            CHECK_THROWS_AS(items[0], std::out_of_range);
            const Int code = (items.valid() ? 1 : 0) + (items.all_valid() ? 2 : 0) + (items.modified() ? 4 : 0);
            out.set(step.value() * 10 + code);
        }
    };

    struct FixedEmptyListRoundTripG
    {
        static constexpr auto name = "tsl_fixed_empty_round_trip_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto published = wire<PublishFixedEmptyList>(w, step);
            return wire<InspectFixedEmptyList>(w, published, step);
        }
    };

    struct FixedEmptyBypass
    {
        static constexpr auto name = "tsl_fixed_empty_bypass";
        static void eval(In<"values", TSL<TS<Int>, 0>> values, In<"tick", TS<Int>> tick, Out<TS<Int>> out)
        {
            CHECK(values.valid());
            CHECK(values.all_valid());
            CHECK(values.empty());
            CHECK(values.size() == 0);
            out.set(tick.value());
        }
    };

    struct FixedEmptyToTslG
    {
        static constexpr auto name = "tsl_fixed_empty_to_tsl_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> tick)
        {
            auto empty_tsl = stdlib::to_tsl<TSL<TS<Int>, 0>>(w);
            return wire<InspectFixedEmptyList>(w, empty_tsl, tick);
        }
    };

    struct FixedEmptyIdentityG
    {
        static constexpr auto name = "tsl_fixed_empty_identity_g";
        static Port<TSL<TS<Int>, 0>> compose(Wiring &, Port<TSL<TS<Int>, 0>> items) { return items; }
    };

    using FixedEmpty = TSL<TS<Int>, 0>;
    using OuterFixedOfEmpty = TSL<FixedEmpty, 2>;
    using OuterGrowingOfEmpty = TSL<FixedEmpty>;
    using EmptyZeroFieldTSB = TSB<"TslEmptyZeroFieldBundle">;
    using OuterFixedOfEmptyTSB = TSL<EmptyZeroFieldTSB, 2>;

    struct OuterFixedOfEmptyIdentityG
    {
        static constexpr auto name = "tsl_outer_fixed_of_empty_identity_g";
        static Port<OuterFixedOfEmpty> compose(Wiring &, Port<OuterFixedOfEmpty> items) { return items; }
    };

    struct OuterFixedOfEmptyInspect
    {
        static constexpr auto name = "tsl_outer_fixed_of_empty_inspect";
        static void eval(In<"items", OuterFixedOfEmpty> items, Out<TS<Int>> out)
        {
            CHECK(items.size() == 2);
            CHECK(items[0].size() == 0);
            CHECK(items[1].size() == 0);
            const Int valid_mask = (items[0].valid() ? 1 : 0) + (items[1].valid() ? 2 : 0);
            // Whole value and delta projection must both succeed on zero-sized elements.
            CHECK(items.value().as_indexed_view().size() == 2);
            CHECK(items.delta_value().schema() != nullptr);
            out.set(valid_mask);
        }
    };

    struct OuterGrowingOfEmptyIdentityG
    {
        static constexpr auto name = "tsl_outer_growing_of_empty_identity_g";
        static Port<OuterGrowingOfEmpty> compose(Wiring &, Port<OuterGrowingOfEmpty> items) { return items; }
    };

    struct OuterGrowingOfEmptyPublish
    {
        static constexpr auto name = "tsl_outer_growing_of_empty_publish";
        static void eval(In<"step", TS<Int>> step, DateTime now, Out<OuterGrowingOfEmpty> out)
        {
            if (step.value() == 0)
            {
                out.resize(0);
            }
            else if (step.value() == 1)
            {
                out[0].base().data_view().begin_mutation(now).mark_empty_delta();
            }
            else if (step.value() == 2)
            {
                out[1].base().data_view().begin_mutation(now).mark_empty_delta();
            }
        }
    };

    struct OuterGrowingOfEmptyInspect
    {
        static constexpr auto name = "tsl_outer_growing_of_empty_inspect";
        static void eval(In<"items", OuterGrowingOfEmpty> items, Out<TS<Int>> out)
        {
            CHECK(items.value().as_indexed_view().size() == items.size());
            out.set(static_cast<Int>(items.size()));
        }
    };

    struct OuterGrowingOfEmptyRoundTripG
    {
        static constexpr auto name = "tsl_outer_growing_of_empty_round_trip_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<OuterGrowingOfEmptyInspect>(w, wire<OuterGrowingOfEmptyPublish>(w, step));
        }
    };

    struct OuterFixedOfEmptyTSBIdentityG
    {
        static constexpr auto name = "tsl_outer_fixed_of_empty_tsb_identity_g";
        static Port<OuterFixedOfEmptyTSB> compose(Wiring &, Port<OuterFixedOfEmptyTSB> items) { return items; }
    };

    struct OuterFixedOfEmptyTSBPublish
    {
        static constexpr auto name = "tsl_outer_fixed_of_empty_tsb_publish";
        static void eval(In<"step", TS<Int>> step, DateTime now, Out<OuterFixedOfEmptyTSB> out)
        {
            if (step.value() == 0)
            {
                out[0].base().data_view().begin_mutation(now).mark_empty_delta();
            }
            else if (step.value() == 1)
            {
                out[1].base().data_view().begin_mutation(now).mark_empty_delta();
            }
        }
    };

    struct OuterFixedOfEmptyTSBInspect
    {
        static constexpr auto name = "tsl_outer_fixed_of_empty_tsb_inspect";
        static void eval(In<"items", OuterFixedOfEmptyTSB> items, Out<TS<Int>> out)
        {
            CHECK(items.size() == 2);
            CHECK(items.value().as_indexed_view().size() == 2);
            const Int valid_mask = (items[0].valid() ? 1 : 0) + (items[1].valid() ? 2 : 0);
            out.set(valid_mask);
        }
    };

    struct OuterFixedOfEmptyTSBRoundTripG
    {
        static constexpr auto name = "tsl_outer_fixed_of_empty_tsb_round_trip_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<OuterFixedOfEmptyTSBInspect>(w, wire<OuterFixedOfEmptyTSBPublish>(w, step));
        }
    };
}  // namespace

TEST_CASE("tsl: fixed size-0 list builds, publishes empty ticks once, and enforces bounds in graphs")
{
    // Producer publishes empty on step 0 (valid+all_valid+modified = 7), repeats on step 1
    // (quiet: valid+all_valid = 3), invalidates on step 2 (invalid = 0), re-publishes on step 3 (7).
    CHECK_OUTPUT(testing::eval_node<FixedEmptyListRoundTripG>(values<Int>(0, 1, 2, 3)),
                 values<Int>(7, 13, 20, 37));

    // Replay into a node requiring a valid TSL<TS<Int>, 0> alongside a scalar tick (hgl-compiler#829 shape).
    CHECK_OUTPUT(testing::eval_node<FixedEmptyBypass>(values<Value>(list_delta<TS<Int>>({})), values<Int>(5)),
                 values<Int>(5));

    // Dense replay/record round-trip: first empty delta publishes, repeat stays quiet.
    const auto empty = list_delta<TS<Int>>({});
    CHECK_OUTPUT(testing::eval_node<FixedEmptyIdentityG>(values<Value>(empty, empty, none)),
                 values<Value>(empty, none, none));

    // Structural to_tsl<TSL<TS<Int>, 0>>(w) wires a non-peered fixed empty list.
    CHECK_OUTPUT(testing::eval_node<FixedEmptyToTslG>(values<Int>(1)), values<Int>(10));

    // Bounds check via output_mutation::invalidate.
    const auto *schema = schema_descriptor<TSL<TS<Int>, 0>>::ts_meta();
    TSOutput owner{schema};
    Out<TSL<TS<Int>, 0>> typed_out{owner.view(MIN_ST), MIN_ST};
    CHECK_THROWS_AS(typed_out[0], std::out_of_range);
    CHECK_THROWS_AS(typed_out.resize(0), std::logic_error);
    CHECK_THROWS_AS(hgraph::invalidate(typed_out, 0), std::out_of_range);
}

// Published zero-length lists have no element that could differ (hgraph#2600).
TEST_CASE("tsl: eq_ over dictionaries of zero-sized lists compares published ones equal")
{
    stdlib::register_standard_operators();
    using Keyed = TSD<Int, FixedEmpty>;
    const auto at = [](Int key) { return dict_delta<Int, FixedEmpty>({{key, list_delta<TS<Int>>({})}}); };
    CHECK_OUTPUT((testing::eval_node<stdlib::eq_, Keyed, Keyed>(values<Value>(at(7), at(8), none),
                                                                values<Value>(at(7), none, at(8)))),
                 values<Bool>(true, false, true));
}

TEST_CASE("tsl: zero-sized elements inside non-empty and growing outer lists wire and run")
{
    const auto inner_empty = list_delta<TS<Int>>({});
    const auto outer_first = list_delta<FixedEmpty>({inner_empty, none});
    const auto outer_second = list_delta<FixedEmpty>({none, inner_empty});

    // TSL<TSL<TS<Int>, 0>, 2> as graph input and output.
    CHECK_OUTPUT(testing::eval_node<OuterFixedOfEmptyIdentityG>(values<Value>(outer_first, outer_second)),
                 values<Value>(outer_first, outer_second));
    CHECK_OUTPUT(testing::eval_node<OuterFixedOfEmptyInspect>(values<Value>(outer_first, outer_second)),
                 values<Int>(1, 3));

    // TSL<TSL<TS<Int>, 0>> (growing) as graph input and output.
    const auto grow_empty = list_delta<FixedEmpty>({});
    const auto grow_one = list_delta<FixedEmpty>({inner_empty});
    const auto grow_two = list_delta<FixedEmpty>({none, inner_empty});
    CHECK_OUTPUT(testing::eval_node<OuterGrowingOfEmptyIdentityG>(values<Value>(grow_empty, grow_one, grow_two)),
                 values<Value>(grow_empty, list_delta<FixedEmpty>({inner_empty}, {}, 1),
                               list_delta<FixedEmpty>({none, inner_empty}, {}, 2)));
    CHECK_OUTPUT(testing::eval_node<OuterGrowingOfEmptyRoundTripG>(values<Int>(0, 1, 2)),
                 values<Int>(0, 1, 2));

    // TSL<zero-field TSB, 2> as graph input and output.
    const auto empty_tsb = tsb_delta<EmptyZeroFieldTSB>();
    const auto tsb_first = list_delta<EmptyZeroFieldTSB>({{0, empty_tsb}});
    const auto tsb_second = list_delta<EmptyZeroFieldTSB>({{1, empty_tsb}});
    CHECK_OUTPUT(testing::eval_node<OuterFixedOfEmptyTSBIdentityG>(values<Value>(tsb_first, tsb_second)),
                 values<Value>(tsb_first, tsb_second));
    CHECK_OUTPUT(testing::eval_node<OuterFixedOfEmptyTSBRoundTripG>(values<Int>(0, 1)),
                 values<Int>(1, 3));
}
