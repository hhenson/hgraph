// A window and a growing list over a struct hold every subclass captured for
// the graph, exactly as TS[Base] does (hgraph#2323; schemas/scalar.rst,
// "Closed Bundle unions").

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/bundle_builder.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>

#include <functional>
#include <string>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;

    enum class Held { Window, List };
    enum class Parent { None, Bundle, Dict, Fixed };

    struct Shape
    {
        const char *name;
        Held        held;
        Parent      parent;
        std::function<const TSValueTypeMetaData *(TypeRegistry &, const ValueTypeMetaData *)> element;
    };

    const TSValueTypeMetaData *count_window(TypeRegistry &r, const ValueTypeMetaData *base) { return r.tsw(base, 2, 1); }
    const TSValueTypeMetaData *duration_window(TypeRegistry &r, const ValueTypeMetaData *base)
    {
        return r.tsw_duration(base, MIN_TD, TimeDelta{});
    }
    const TSValueTypeMetaData *growing_list(TypeRegistry &r, const ValueTypeMetaData *base) { return r.tsl(r.ts(base)); }

    const std::vector<Shape> shapes{
        {"count", Held::Window, Parent::None, count_window},
        {"duration", Held::Window, Parent::None, duration_window},
        {"count_in_bundle", Held::Window, Parent::Bundle, count_window},
        {"count_in_dict", Held::Window, Parent::Dict, count_window},
        {"count_in_fixed_list", Held::Window, Parent::Fixed, count_window},
        {"duration_in_fixed_list", Held::Window, Parent::Fixed, duration_window},
        {"list", Held::List, Parent::None, growing_list},
        {"list_in_bundle", Held::List, Parent::Bundle, growing_list},
        {"list_in_dict", Held::List, Parent::Dict, growing_list},
        {"list_in_fixed_list", Held::List, Parent::Fixed, growing_list},
    };

    Value key() { return Value{Int{7}}; }

    Value make(const ValueTypeMetaData *schema, Int id)
    {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema)};
        builder.set("id", Value{id});
        if (schema->field_count == 2) { builder.set("extra", Value{id * 10}); }
        return builder.build();
    }

    // Push into a window; write position ``index`` of a list.
    void write(const Shape &shape, TSOutput &output, DateTime now, Int index, const Value &value)
    {
        const auto store = [&](const TSOutputView &held) {
            if (shape.held == Held::Window) { held.as_window().begin_mutation(now).push(value.view()); return; }
            auto list = held.as_list();
            list.resize(static_cast<std::size_t>(index) + 1);
            apply_delta(list.at(static_cast<std::size_t>(index)), value.view());
        };
        const Value entry = key();
        auto        root  = output.view(now);
        switch (shape.parent)
        {
            case Parent::None: store(root); break;
            case Parent::Bundle:
            {
                auto bundle = root.as_bundle();
                store(bundle.at(0));
                break;
            }
            case Parent::Fixed:
            {
                auto list = root.as_list();
                store(list.at(1));
                break;
            }
            case Parent::Dict:
            {
                auto dict = root.as_dict();
                static_cast<void>(dict.begin_mutation(now).at(entry.view()));
                store(dict.at(entry.view()));
                break;
            }
        }
    }

    void push(TSOutput &output, DateTime now, const Value &value)
    {
        auto root = output.data_view();
        root.as_window().begin_mutation(now).push(value.view());
    }

    ValueView held_value(const Shape &shape, ValueView root)
    {
        switch (shape.parent)
        {
            case Parent::Bundle: return root.as_bundle().at(0);
            case Parent::Dict: return root.as_map().at(key().view());
            case Parent::Fixed: return root.as_indexed_view().at(1);
            default: return root;
        }
    }

    void require_samples(const Shape &shape, ValueView root, const std::vector<Value> &expected)
    {
        const auto samples = held_value(shape, std::move(root)).as_indexed_view();
        REQUIRE(samples.size() == expected.size());
        for (std::size_t index = 0; index < expected.size(); ++index)
        {
            const auto sample = samples.at(index).concrete();
            CHECK(sample.schema() == expected[index].schema());
            CHECK(sample.equals(expected[index].view()));
        }
    }

    // One graph: ``base`` then ``leaf`` arrive, and the value, its detached
    // copy and the delta applied to a second output all keep both types.
    void run_graph_of(const Shape &shape, const ValueTypeMetaData *base, const ValueTypeMetaData *leaf,
                      const std::string &suffix)
    {
        CAPTURE(shape.name, suffix);
        auto &registry = TypeRegistry::instance();
        const auto *held = shape.element(registry, base);
        const auto *schema = shape.parent == Parent::Bundle ? registry.tsb("SequenceRealization_" + std::string{shape.name}, {{"held", held}})
                             : shape.parent == Parent::Dict ? registry.tsd(registry.register_scalar<Int>("int"), held)
                             : shape.parent == Parent::Fixed ? registry.tsl(held, 2)
                                                            : held;
        const auto snapshot = TypeRealizationSnapshot::capture(registry);
        TypeRealizationScope scope{snapshot.get()};

        TSOutput source{schema};
        TSOutput target{schema};
        TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
        input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));

        const std::vector<Value> values{make(base, 1), make(leaf, 2), make(leaf, 3)};
        for (Int index = 0; index < 3; ++index)
        {
            CAPTURE(index);
            const auto now = MIN_ST + index * MIN_TD;
            write(shape, source, now, index, values[static_cast<std::size_t>(index)]);
            const auto delta = capture_delta(input.view(nullptr, now));
            apply_delta(target.view(now), delta.view());
        }
        const std::vector<Value> live(values.begin() + (shape.held == Held::Window ? 1 : 0), values.end());
        require_samples(shape, source.data_view().value(), live);
        require_samples(shape, Value{source.data_view().value()}.view(), live);
        require_samples(shape, input.view(nullptr, MIN_ST + 2 * MIN_TD).value(), live);
        require_samples(shape, target.data_view().value(), live);
    }
}  // namespace

TEST_CASE("A window or growing list keeps a subclass in each graph that captured it", "[tsw][tsl][hgraph#2323]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    for (const auto &shape : shapes)
    {
        DYNAMIC_SECTION(shape.name)
        {
            const std::string prefix = std::string{"Sequence_"} + shape.name;
            const auto *base = registry.bundle("tests.hgraph2323", prefix + "_Base", {{"id", integer}});
            const auto leaf = [&](const char *name) {
                return registry.bundle("tests.hgraph2323", prefix + name, {{"id", integer}, {"extra", integer}}, {base});
            };
            run_graph_of(shape, base, leaf("_A"), "first graph");
            // The second graph captures a type that did not exist for the first.
            run_graph_of(shape, base, leaf("_B"), "second graph");
        }
    }
}

TEST_CASE("A window takes an authored subclass arrival and refuses an unrelated struct", "[tsw][hgraph#2323]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *base = registry.bundle("tests.hgraph2323", "Authored_Base", {{"id", integer}});
    const auto *leaf = registry.bundle("tests.hgraph2323", "Authored_A", {{"id", integer}, {"extra", integer}}, {base});
    const auto *other = registry.bundle("tests.hgraph2323", "Authored_Other", {{"id", integer}});
    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope scope{snapshot.get()};

    TSOutput output{registry.tsw(base, 2, 1)};
    const auto held = make(leaf, 1);
    apply_delta(output.view(MIN_ST), held.view());
    CHECK_THROWS_AS(push(output, MIN_ST + MIN_TD, make(other, 2)), std::invalid_argument);
    // The refused arrival left the retained sample alone.
    const auto samples = output.data_view().value().as_indexed_view();
    REQUIRE(samples.size() == 1);
    CHECK(samples.at(0).concrete().equals(held.view()));
}

TEST_CASE("Whole window writes stage other plans and accepted Bundle alternatives", "[tsw][hgraph#2430]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *base = registry.bundle("tests.hgraph2430", "Base", {{"id", integer}});
    const auto samples = [](const ValueTypeMetaData *type, Int id) {
        ListBuilder list{ValuePlanFactory::instance().type_for(type)};
        list.push_back(make(type, id));
        return list.build();
    };
    auto original = samples(base, 1);
    const auto *leaf = registry.bundle("tests.hgraph2430", "Leaf", {{"id", integer}, {"extra", integer}}, {base});
    auto alternative = samples(leaf, 2);
    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope scope{snapshot.get()};

    TSOutput output{registry.tsw(base, 2, 1)};
    const auto root = output.data_view();
    const auto sample = original.view().as_indexed_view().at(0);
    REQUIRE(sample.schema() == base);
    REQUIRE(sample.binding().plan() != root.as_window().layout().element_binding.plan());
    REQUIRE(root.begin_mutation(MIN_ST).copy_value_from(original.view()));
    require_samples(shapes.front(), root.value(), {make(base, 1)});
    REQUIRE(root.begin_mutation(MIN_ST + MIN_TD).copy_value_from(alternative.view()));
    require_samples(shapes.front(), root.value(), {make(leaf, 2)});
    CHECK_THROWS_AS(root.begin_mutation(MIN_ST + 2 * MIN_TD).move_value_from(std::move(alternative)),
                    std::invalid_argument);
    require_samples(shapes.front(), root.value(), {make(leaf, 2)});
    REQUIRE(root.begin_mutation(MIN_ST + 2 * MIN_TD).move_value_from(std::move(original)));
    require_samples(shapes.front(), root.value(), {make(base, 1)});
}

TEST_CASE("A window over a struct outside its graph's snapshot refuses the subclass", "[tsw][hgraph#2323]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto *base = registry.bundle("tests.hgraph2323", "Late_Base", {{"id", integer}});
    static_cast<void>(registry.bundle("tests.hgraph2323", "Late_A", {{"id", integer}, {"extra", integer}}, {base}));
    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    const auto *late = registry.bundle("tests.hgraph2323", "Late_B", {{"id", integer}, {"extra", integer}}, {base});
    TypeRealizationScope scope{snapshot.get()};

    TSOutput output{registry.tsw(base, 2, 1)};
    CHECK_THROWS_AS(push(output, MIN_ST, make(late, 1)), std::invalid_argument);
}

namespace
{
    using Base2323 = NominalBundle<"tests.hgraph2323", "GraphBase", false, BundleParents<>, BundleArguments<>, Field<"id", Int>>;
    using Leaf2323 = NominalBundle<"tests.hgraph2323", "GraphLeaf", false, BundleParents<Base2323>, BundleArguments<>,
                                   Field<"id", Int>, Field<"extra", Int>>;
    using Window2323 = TSW<Base2323, 3, 1>;
    using List2323 = TSL<TS<Base2323>>;

    Value sample_of(Int id)
    {
        // Even samples are the subclass.
        const auto *schema = id % 2 == 0 ? scalar_descriptor<Leaf2323>::value_meta() : scalar_descriptor<Base2323>::value_meta();
        return make(schema, id);
    }

    struct Sample2323
    {
        static constexpr auto name = "sample_2323";
        static void eval(In<"id", TS<Int>> id, Out<TS<Base2323>> out) { out.apply(sample_of(id.value()).view()); }
    };

    struct GrowList2323
    {
        static constexpr auto name = "grow_list_2323";
        static void eval(In<"id", TS<Int>> id, Out<List2323> out)
        {
            auto list = out.base().as_list();
            list.resize(list.size() + 1);
            apply_delta(list.at(list.size() - 1), sample_of(id.value()).view());
        }
    };

    // The sum of ``extra``, which only a subclass carries.
    template <typename Held>
    struct Extras2323
    {
        static constexpr auto name = "extras_2323";
        static void eval(In<"held", Held> held, Out<TS<Int>> out)
        {
            Int total = 0;
            const auto value = held.base().value();
            const auto samples = value.as_indexed_view();
            for (std::size_t index = 0; index < samples.size(); ++index)
            {
                const auto sample = samples.at(index).concrete();
                if (sample.schema()->field_count == 2) { total += sample.as_bundle().at(1).template checked_as<Int>(); }
            }
            out.set(total);
        }
    };

    struct CountWindow2323
    {
        static constexpr auto name = "count_window_2323";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ids)
        {
            return wire<Extras2323<Window2323>>(
                w, wire<stdlib::to_window>(w, wire<Sample2323>(w, ids), Int{3}, Int{1}).as<Window2323>());
        }
    };

    struct MappedWindow2323
    {
        static constexpr auto name = "mapped_window_2323";
        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> ids)
        {
            return wire<stdlib::map_>(w, fn<CountWindow2323>(), ids).as<TSD<Int, TS<Int>>>();
        }
    };

    struct GrowingList2323
    {
        static constexpr auto name = "growing_list_2323";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ids)
        {
            return wire<Extras2323<List2323>>(w, wire<GrowList2323>(w, ids));
        }
    };
}  // namespace

TEST_CASE("to_window and a growing list deliver subclass samples to a consumer", "[tsw][tsl][hgraph#2323]")
{
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    static_cast<void>(scalar_descriptor<Leaf2323>::value_meta());
    SECTION("to_window")
    {
        CHECK_OUTPUT(eval_node<CountWindow2323>(values<Int>(1, 2, 3, 4, 5)), values<Int>(0, 20, 20, 60, 40));
    }
    SECTION("to_window inside map_")
    {
        CHECK_OUTPUT(eval_node<MappedWindow2323>(
                         values<Value>(dict_delta<Int, TS<Int>>({{1, 1}}), dict_delta<Int, TS<Int>>({{1, 2}}))),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 0}}), dict_delta<Int, TS<Int>>({{1, 20}})));
    }
    SECTION("growing list")
    {
        CHECK_OUTPUT(eval_node<GrowingList2323>(values<Int>(1, 2, 4)), values<Int>(0, 20, 60));
    }
}
