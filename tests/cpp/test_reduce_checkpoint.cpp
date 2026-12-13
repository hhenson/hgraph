#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/types/time_series/ts_input.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <array>
#include <string_view>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using Calls = TSB<"reduce_checkpoint_calls", Field<"count", TS<Int>>>;
    std::size_t evaluations = 0;
    std::size_t failed_stops = 0;

    struct StatefulSum
    {
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs,
                         RecordableState<Calls> state, Out<TS<Int>> output)
        {
            ++evaluations;
            auto count = state.field<"count">();
            const Int next = count.valid() ? count.value().checked_as<Int>() + 1 : 1;
            count.set(next);
            output.set(lhs.value() * 10 + rhs.value() + next * 100);
        }
    };

    struct LiftedSum
    {
        static constexpr const char *name = "checkpoint_lifted_sum";
        static constexpr std::array<std::string_view, 2> parameter_names{"lhs", "rhs"};
        static constexpr bool associative = true;
        static constexpr bool commutative = true;
        static Int apply(Int lhs, Int rhs) { return lhs + rhs; }
    };

    struct FailCombinerStop
    {
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs,
                         RecordableState<Calls> state, Out<TS<Int>> output)
        {
            state.field<"count">().set(Int{1});
            output.set(lhs.value() + rhs.value());
        }
        static void stop(RecordableState<Calls> state)
        {
            if (state.field<"count">().valid())
            {
                ++failed_stops;
                throw std::runtime_error("reduction child stop failed");
            }
        }
    };

    template <bool Ordered>
    struct StopFailureStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", TSD<Int, TS<Int>>> input,
                                     NamedPort<"zero", TS<Int>> zero)
        {
            if constexpr (Ordered)
            {
                return wire<stdlib::reduce_>(w, fn<FailCombinerStop>(), input, zero, Bool{false}).as<TS<Int>>();
            }
            return wire<stdlib::reduce_>(w, fn<FailCombinerStop>(), input, zero).as<TS<Int>>();
        }
    };
    template <bool Ordered>
    struct StopFailureComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> input, Port<TS<Int>> zero)
        {
            return stdlib::component<StopFailureStrategy<Ordered>>(w, "strategy", input, zero);
        }
    };

    template <typename Collection, bool Ordered = false, bool Lifted = false>
    struct ReduceStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", Collection> input,
                                     NamedPort<"zero", TS<Int>> zero)
        {
            if constexpr (Ordered)
            {
                return wire<stdlib::reduce_>(w, fn<StatefulSum>(), input, zero, Bool{false}).template as<TS<Int>>();
            }
            else if constexpr (Lifted)
            {
                return wire<stdlib::reduce_>(w, lift<LiftedSum>(), input, zero).template as<TS<Int>>();
            }
            else
            {
                return wire<stdlib::reduce_>(w, fn<StatefulSum>(), input, zero).template as<TS<Int>>();
            }
        }
    };

    template <typename Collection, bool Ordered = false, bool Lifted = false>
    struct ReduceComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<Collection> input, Port<TS<Int>> zero)
        {
            return stdlib::component<ReduceStrategy<Collection, Ordered, Lifted>>(w, "strategy", input, zero);
        }
    };

    template <typename Collection>
    struct NoZeroStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", Collection> input)
        {
            return wire<stdlib::reduce_>(w, fn<StatefulSum>(), input).template as<TS<Int>>();
        }
    };

    struct FixedTreeStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", TSL<TS<Int>, 4>> input)
        {
            return wire<stdlib::reduce_>(w, fn<StatefulSum>(), input, Int{0}).as<TS<Int>>();
        }
    };
    struct FixedTreeComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSL<TS<Int>, 4>> input)
        {
            return stdlib::component<FixedTreeStrategy>(w, "strategy", input);
        }
    };
    template <typename Collection>
    struct NoZeroComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<Collection> input)
        {
            return stdlib::component<NoZeroStrategy<Collection>>(w, "strategy", input);
        }
    };

    using Dictionary = TSD<Int, TS<Int>>;
    struct SelectLeftDictionary
    {
        static void eval(In<"lhs", Dictionary> lhs, In<"rhs", Dictionary>, Out<Dictionary> output)
        {
            auto mutation = output.begin_mutation(output.evaluation_time());
            static_cast<void>(mutation.copy_value_from(lhs.base().value()));
        }
    };
    struct DictionaryStrategy
    {
        static Port<Dictionary> compose(Wiring &w, NamedPort<"values", TSD<Str, Dictionary>> input)
        {
            return wire<stdlib::reduce_>(w, fn<SelectLeftDictionary>(), input).as<Dictionary>();
        }
    };
    struct DictionaryComponent
    {
        static Port<Dictionary> compose(Wiring &w, Port<TSD<Str, Dictionary>> input)
        {
            return stdlib::component<DictionaryStrategy>(w, "strategy", input);
        }
    };

    EvalNodeRunOptions interval(std::size_t begin, std::size_t end)
    {
        return {.start_time = MIN_ST + MIN_TD * static_cast<Int>(begin),
                .end_time = MIN_ST + MIN_TD * static_cast<Int>(end)};
    }

    template <typename T>
    auto slice(const std::vector<std::optional<T>> &values, std::size_t begin, std::size_t end)
    {
        return std::vector<std::optional<T>>{values.begin() + static_cast<std::ptrdiff_t>(begin),
                                             values.begin() + static_cast<std::ptrdiff_t>(end)};
    }

    template <typename Graph, typename... Inputs>
    void compare_every_cut(const std::vector<std::optional<Value>> &input, const Inputs &...other_inputs)
    {
        using Output = typename eval_node_detail::graph_output_element<Graph>::type;
        std::vector<std::optional<Output>> uninterrupted;
        std::size_t uninterrupted_evaluations;
        {
            GlobalContext context;
            evaluations = 0;
            uninterrupted = eval_node_with_options<Graph>(interval(0, input.size()), input, other_inputs...);
            uninterrupted_evaluations = evaluations;
        }
        for (std::size_t cut = 1; cut < input.size(); ++cut)
        {
            INFO("checkpoint after input index " << cut - 1);
            GlobalContext context;
            std::optional<ComponentCheckpoint> completed;
            configure_component_recovery(context.state().view(), {
                .component_id = "strategy", .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            evaluations = 0;
            const auto first = eval_node_with_options<Graph>(interval(0, cut), slice(input, 0, cut),
                                                             slice(other_inputs, 0, cut)...);
            REQUIRE(completed);
            CHECK_OUTPUT(first, slice(uninterrupted, 0, cut));
            const auto second = eval_node_with_options<Graph>(interval(cut, input.size()), slice(input, cut, input.size()),
                                                              slice(other_inputs, cut, input.size())...);
            CHECK_OUTPUT(second, slice(uninterrupted, cut, input.size()));
            CHECK(evaluations == uninterrupted_evaluations);
        }
    }
}

TEST_CASE("reduce checkpoint preserves stateful combiner history and dense key slots across every cut", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSD<Str, TS<Int>>>>(
        values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}, {"b", 2}, {"c", 3}, {"d", 4}}),
                      dict_delta<Str, TS<Int>>({}, {"b"}),
                      none,
                      dict_delta<Str, TS<Int>>({{"a", 10}}),
                      dict_delta<Str, TS<Int>>({{"e", 5}, {"f", 6}}),
                      dict_delta<Str, TS<Int>>({}, {"a", "c", "d", "e"}),
                      dict_delta<Str, TS<Int>>({}, {"f"}),
                      dict_delta<Str, TS<Int>>({{"a", 20}}), none),
        values<Int>(7, none, none, none, none, none, 9, none, none));
}

TEST_CASE("reduce checkpoint keeps leaf order when one cycle both removes and adds keys", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    // Found by the recovery campaign (tools/recovery), which draws event streams
    // at random; the hand-written streams above never remove and add in one
    // cycle. The combiner is order-sensitive, so a restored reduction that
    // places the new keys in another leaf order gives another number.
    compare_every_cut<ReduceComponent<TSD<Int, TS<Int>>>>(
        values<Value>(dict_delta<Int, TS<Int>>({{2, 2}}), dict_delta<Int, TS<Int>>({{1, 4}}, {2}),
                      dict_delta<Int, TS<Int>>({{0, 7}, {3, 3}}, {1}), dict_delta<Int, TS<Int>>({{3, 4}}),
                      dict_delta<Int, TS<Int>>({{0, 1}, {1, 5}})),
        values<Int>(0, none, none, none, none));
}

TEST_CASE("reduce checkpoint supports lifted kernels without starting or replaying combiner graphs", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSD<Int, TS<Int>>, false, true>>(
        values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}, {3, 3}}),
                      none, dict_delta<Int, TS<Int>>({{1, 4}}),
                      dict_delta<Int, TS<Int>>({}, {2, 3}),
                      dict_delta<Int, TS<Int>>({}, {1}),
                      dict_delta<Int, TS<Int>>({{4, 10}, {5, 20}})),
        values<Int>(0, none, none, none, none, none));
}

TEST_CASE("reduce checkpoint preserves keyed source allocation order after the collection empties", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSD<Str, TS<Int>>>>(
        values<Value>(none, dict_delta<Str, TS<Int>>({{"a", 1}, {"b", 2}, {"c", 3}}),
                      dict_delta<Str, TS<Int>>({{"b", 7}}), dict_delta<Str, TS<Int>>({}, {"a"}),
                      dict_delta<Str, TS<Int>>({{"d", 4}, {"e", 5}}),
                      dict_delta<Str, TS<Int>>({}, {"b", "c", "d", "e"}),
                      dict_delta<Str, TS<Int>>({{"a", 8}, {"e", 9}}), none),
        values<Int>(0, none, none, none, none, 5, none, none));
}

TEST_CASE("reduce checkpoint supports fixed list trees with partial validity and a scalar zero", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<FixedTreeComponent>(values<Value>(none, list_delta<TS<Int>>({{0, 1}, {1, 2}}),
        list_delta<TS<Int>>({{2, 3}}), list_delta<TS<Int>>({{0, 7}}), list_delta<TS<Int>>({{3, 4}}),
        none, list_delta<TS<Int>>({{1, 8}, {3, 9}}), none));
}

TEST_CASE("reduce checkpoint preserves dynamic list shrink growth and partial leaf state", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSL<TS<Int>>>>(
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
                      dynamic_list_delta<TS<Int>>({}, {1, 2}, 1), none,
                      dynamic_list_delta<TS<Int>>({{1, 5}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({{2, 7}, {3, 9}}, {}, 4),
                      dynamic_list_delta<TS<Int>>({{0, 4}})),
        values<Int>(0, none, none, none, none, none));
}

TEST_CASE("reduce checkpoint preserves cleared dynamic list positions across the component boundary", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSL<TS<Int>>>>(
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
                      dynamic_list_delta<TS<Int>>({}, {1}),
                      dynamic_list_delta<TS<Int>>({{2, 7}}),
                      dynamic_list_delta<TS<Int>>({{1, 5}})),
        values<Int>(0, none, none, none));
}

TEST_CASE("reduce checkpoint keeps empty and singleton no-zero behavior", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<NoZeroComponent<TSD<Str, TS<Int>>>>(
        values<Value>(dict_delta<Str, TS<Int>>({}), none,
                      dict_delta<Str, TS<Int>>({{"a", 3}}),
                      dict_delta<Str, TS<Int>>({{"b", 5}}),
                      dict_delta<Str, TS<Int>>({}, {"a", "b"}), none));
}

TEST_CASE("ordered reduce checkpoint preserves chain state with updates and topology rebuilds", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSD<Int, TS<Int>>, true>>(
        values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}, {2, 3}}), none,
                      dict_delta<Int, TS<Int>>({{1, 7}}),
                      dict_delta<Int, TS<Int>>({}, {2}),
                      dict_delta<Int, TS<Int>>({{2, 9}}),
                      dict_delta<Int, TS<Int>>({}, {0, 1, 2}),
                      dict_delta<Int, TS<Int>>({{0, 4}}), none),
        values<Int>(0, none, none, none, none, 5, none, none));
}

TEST_CASE("ordered reduce checkpoint preserves dynamic list chain history", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSL<TS<Int>>, true>>(
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2), none,
                      dynamic_list_delta<TS<Int>>({{0, 5}}),
                      dynamic_list_delta<TS<Int>>({}, {1}, 1),
                      dynamic_list_delta<TS<Int>>({{1, 8}, {2, 9}}, {}, 3)),
        values<Int>(0, none, none, none, none));
}

TEST_CASE("ordered fixed list recovery restores internal references at every cut", "[checkpoint][reduce][reference]")
{
    stdlib::register_standard_operators();
    compare_every_cut<ReduceComponent<TSL<TS<Int>, 4>, true>>(
        values<Value>(none, list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                      list_delta<TS<Int>>({{2, 3}}), none,
                      list_delta<TS<Int>>({{0, 7}, {3, 4}}),
                      list_delta<TS<Int>>({{1, 8}}), none),
        values<Int>(0, none, none, 5, none, none, none));
}

TEST_CASE("reduce checkpoint restores hidden keyed publication snapshots after root changes", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    compare_every_cut<DictionaryComponent>(values<Value>(
        dict_delta<Str, Dictionary>({{"a", dict_delta<Int, TS<Int>>({{1, 10}})}}),
        dict_delta<Str, Dictionary>({{"b", dict_delta<Int, TS<Int>>({{2, 20}})}}),
        dict_delta<Str, Dictionary>({}, {"a"}), none,
        dict_delta<Str, Dictionary>({{"b", dict_delta<Int, TS<Int>>({{2, 30}})}}),
        dict_delta<Str, Dictionary>({{"c", dict_delta<Int, TS<Int>>({{3, 40}})},
                                     {"d", dict_delta<Int, TS<Int>>({{4, 50}})}}),
        dict_delta<Str, Dictionary>({}, {"b", "c", "d"})));
}

TEST_CASE("reduce checkpoint refuses a self-consistent image that omits a valid input leaf", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    const auto check = []<typename Collection>(Value initial, Value next) {
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        std::size_t commits{};
        configure_component_recovery(context.state().view(), {
            .component_id = "strategy", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; ++commits; }});
        CHECK_OUTPUT(eval_node_with_options<ReduceComponent<Collection>>(
            interval(0, 1), values<Value>(initial), values<Int>(0)), values<Int>(112));
        REQUIRE(completed);
        const auto original = *completed;
        bool changed{};
        for (auto &node : completed->graph.nodes)
        {
            if (node.custom.children.empty()) { continue; }
            const auto tuple = node.custom.payload.as_tuple();
            const auto old_keys = tuple.at(0).as_list();
            const auto old_metadata = tuple.at(1).as_list();
            REQUIRE(old_keys.size() == 2);
            REQUIRE(old_metadata.at(6).checked_as<Int>() == 2);
            // With an explicit zero, the root combiner is needed for both one
            // and two leaves. Keep that topology while removing the untouched
            // second input from the saved dense membership only.
            ListBuilder keys{ValuePlanFactory::instance().type_for(old_keys.schema()->element_type)};
            keys.push_back(old_keys.at(0));
            ListBuilder metadata{TypeRegistry::instance().scalar_type<Int>()};
            for (std::size_t i = 0; i < 7; ++i)
                metadata.push_back(i == 6 ? Int{1} : old_metadata.at(i).checked_as<Int>());
            metadata.push_back(old_metadata.at(7));
            for (std::size_t i = 9; i < old_metadata.size(); ++i) { metadata.push_back(old_metadata.at(i)); }
            BundleBuilder payload{ValuePlanFactory::instance().type_for(node.custom.payload.schema())};
            payload.set(0, keys.build());
            payload.set(1, metadata.build());
            node.custom.payload = payload.build();
            changed = true;
            break;
        }
        REQUIRE(changed);
        evaluations = 0;
        CHECK_THROWS_WITH(eval_node_with_options<ReduceComponent<Collection>>(
            interval(1, 2), values<Value>(next), values<Int>(none)),
            Catch::Matchers::ContainsSubstring("reduce checkpoint valid input membership differs"));
        CHECK(evaluations == 0);
        CHECK(commits == 1);
        CHECK(completed->cut == original.cut);

        completed = original;
        CHECK_OUTPUT(eval_node_with_options<ReduceComponent<Collection>>(
            interval(1, 2), values<Value>(next), values<Int>(none)), values<Int>(302));
        CHECK(commits == 2);
    };
    SECTION("dictionary")
    {
        check.template operator()<TSD<Int, TS<Int>>>(
            dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}}), dict_delta<Int, TS<Int>>({{0, 10}}));
    }
    SECTION("dynamic list")
    {
        check.template operator()<TSL<TS<Int>>>(
            dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}), dynamic_list_delta<TS<Int>>({{0, 10}}));
    }
}

TEST_CASE("reduction checkpoint refuses failed child stops after stopping every live combiner", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    const auto check = []<bool Ordered>() {
        GlobalContext context;
        std::size_t commits = 0;
        configure_component_recovery(context.state().view(), {
            .component_id = "strategy", .commit = [&](const auto &) { ++commits; }});
        failed_stops = 0;
        CHECK_THROWS_WITH(eval_node_with_options<StopFailureComponent<Ordered>>(interval(0, 1),
            values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}, {2, 3}, {3, 4}})), values<Int>(0)),
            Catch::Matchers::ContainsSubstring("reduction child stop failed"));
        CHECK(failed_stops == (Ordered ? 4 : 3));
        CHECK(commits == 0);
    };
    SECTION("tree") { check.template operator()<false>(); }
    SECTION("ordered chain") { check.template operator()<true>(); }
}

TEST_CASE("reduction checkpoint refuses failed retired child stops during topology changes", "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    const auto check = []<bool Ordered>() {
        GlobalContext context;
        std::size_t commits = 0;
        configure_component_recovery(context.state().view(), {
            .component_id = "strategy", .commit = [&](const auto &) { ++commits; }});
        failed_stops = 0;
        CHECK_THROWS_WITH(eval_node_with_options<StopFailureComponent<Ordered>>(interval(0, 2),
            values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}, {2, 3}, {3, 4}}),
                          dict_delta<Int, TS<Int>>({}, {2, 3})), values<Int>(0, none)),
            Catch::Matchers::ContainsSubstring("reduction child stop failed"));
        CHECK(failed_stops >= (Ordered ? 4 : 1));
        CHECK(commits == 0);
    };
    SECTION("tree") { check.template operator()<false>(); }
    SECTION("ordered chain") { check.template operator()<true>(); }
}

TEST_CASE("forwarding checkpoint quietly restores historical aliases including empty sources", "[checkpoint][reduce]")
{
    struct Observer final : Notifiable
    {
        std::size_t count{0};
        void notify(DateTime) override { ++count; }
    } observer;
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_descriptor<Int>::value_meta();
    const auto *schema = registry.tsd(integer, registry.ts(integer));
    TSOutput source{schema};
    {
        auto output = source.view(MIN_ST);
        auto mutation = output.as_dict().begin_mutation(MIN_ST);
        auto element = mutation.at(Value{Int{1}}.view());
        auto write = element.begin_mutation(MIN_ST);
        REQUIRE(write.copy_value_from(Value{Int{7}}.view()));
    }
    const auto endpoint = TSEndpointSchema::peered(schema);
    TSOutput alias{endpoint};
    alias.view(MIN_ST + MIN_TD).bind_forwarding_target_sampled(source.view(MIN_ST + MIN_TD));
    const auto image = alias.view(MIN_ST + MIN_TD).checkpoint_forwarding();
    auto malformed = image;
    malformed.window_times.push_back(MIN_ST);
    TSOutput invalid_target{endpoint};
    CHECK_THROWS_AS(invalid_target.view(MIN_ST + 2 * MIN_TD)
                        .validate_checkpoint_forwarding(malformed), std::invalid_argument);
    TSOutput restored{endpoint};
    auto restored_view = restored.view(MIN_ST + 2 * MIN_TD);
    restored_view.subscribe(&observer);
    restored_view.restore_checkpoint_forwarding(source.view(MIN_ST + 2 * MIN_TD), image);
    CHECK(observer.count == 0);
    CHECK(restored_view.last_modified_time() == MIN_ST + MIN_TD);
    CHECK_FALSE(restored_view.modified());
    CHECK(restored_view.value().equals(alias.view(MIN_ST + MIN_TD).value()));
    restored_view.unsubscribe(&observer);

    TSOutput empty{endpoint};
    TSOutput fresh{endpoint};
    fresh.view(MIN_ST).restore_checkpoint_forwarding({}, empty.view(MIN_ST).checkpoint_forwarding());
    CHECK_FALSE(fresh.view(MIN_ST).forwarding_bound());
}

TEST_CASE("Forwarding checkpoint preserves sampled-bind state and withdrawn relay clocks", "[checkpoint][forwarding-withdrawal]")
{
    struct CountObserver final : Notifiable
    {
        int count{0};
        void notify(DateTime) override { ++count; }
    };

    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto  endpoint = TSEndpointSchema::peered(scalar);
    const auto  t0       = MIN_ST;
    const auto  t1       = t0 + MIN_TD;
    const auto  t2       = t1 + MIN_TD;
    const auto  t3       = t2 + MIN_TD;

    TSOutput source{scalar};
    REQUIRE(source.view(t0).begin_mutation(t0).copy_value_from(Value{Int{42}}.view()));

    SECTION("sampled non-keyed alias stays quiet when re-offered the same idle producer after restore")
    {
        TSOutput alias{endpoint};
        alias.view(t1).bind_forwarding_target_sampled(source.view(t1));
        REQUIRE(alias.view(t1).last_modified_time() == t1);

        const auto image = alias.view(t1).checkpoint_forwarding();
        TSOutput restored{endpoint};
        restored.view(t2).restore_checkpoint_forwarding(source.view(t2), image);

        CountObserver control_observer, restored_observer;
        alias.view(t3).subscribe(&control_observer);
        restored.view(t3).subscribe(&restored_observer);
        alias.view(t3).bind_forwarding_target_sampled(source.view(t3));
        restored.view(t3).bind_forwarding_target_sampled(source.view(t3));
        alias.view(t3).unsubscribe(&control_observer);
        restored.view(t3).unsubscribe(&restored_observer);

        CHECK(control_observer.count == 0);
        CHECK(restored_observer.count == 0);
        CHECK_FALSE(alias.view(t3).modified());
        CHECK_FALSE(restored.view(t3).modified());
        CHECK(alias.view(t3).last_modified_time() == t1);
        CHECK(restored.view(t3).last_modified_time() == t1);
    }

    SECTION("wiring-bound alias still samples on its first sampled bind after restore")
    {
        TSOutput alias{endpoint};
        alias.view().bind_forwarding_target(source.view());
        REQUIRE(alias.view(t1).last_modified_time() == t0);

        const auto image = alias.view(t1).checkpoint_forwarding();
        TSOutput restored{endpoint};
        restored.view(t2).restore_checkpoint_forwarding(source.view(t2), image);

        CountObserver control_observer, restored_observer;
        alias.view(t3).subscribe(&control_observer);
        restored.view(t3).subscribe(&restored_observer);
        alias.view(t3).bind_forwarding_target_sampled(source.view(t3));
        restored.view(t3).bind_forwarding_target_sampled(source.view(t3));
        alias.view(t3).unsubscribe(&control_observer);
        restored.view(t3).unsubscribe(&restored_observer);

        CHECK(control_observer.count == 1);
        CHECK(restored_observer.count == 1);
        CHECK(alias.view(t3).modified());
        CHECK(restored.view(t3).modified());
        CHECK(alias.view(t3).last_modified_time() == t3);
        CHECK(restored.view(t3).last_modified_time() == t3);
    }

    SECTION("out-of-order follower restore preserves sampled-bind state")
    {
        TSOutput inner{endpoint}, outer{endpoint};
        inner.view(t1).bind_forwarding_target_sampled(source.view(t1));
        outer.view(t1).bind_forwarding_target_sampled(inner.view(t1));
        const auto inner_image = inner.view(t1).checkpoint_forwarding();
        const auto outer_image = outer.view(t1).checkpoint_forwarding();

        TSOutput restored_inner{endpoint}, restored_outer{endpoint};
        restored_outer.view(t2).restore_checkpoint_forwarding(restored_inner.view(t2), outer_image);
        restored_inner.view(t2).restore_checkpoint_forwarding(source.view(t2), inner_image);

        CountObserver restored_observer;
        restored_outer.view(t3).subscribe(&restored_observer);
        restored_outer.view(t3).bind_forwarding_target_sampled(restored_inner.view(t3));
        restored_outer.view(t3).unsubscribe(&restored_observer);
        CHECK(restored_observer.count == 0);
        CHECK_FALSE(restored_outer.view(t3).modified());
        CHECK(restored_outer.view(t3).last_modified_time() == t1);
    }

    SECTION("withdrawn non-keyed relay keeps last_modified_time == never across checkpoint restore")
    {
        TSOutput unpublished{scalar}, inner{endpoint}, outer{endpoint};
        inner.view(t0).bind_forwarding_target(source.view(t0));
        outer.view(t0).bind_forwarding_target(inner.view(t0));
        inner.view(t1).bind_forwarding_target_sampled(unpublished.view(t1));
        REQUIRE_FALSE(outer.view(t1).valid());
        REQUIRE(outer.view(t1).last_modified_time() == MIN_DT);

        const auto inner_image = inner.view(t1).checkpoint_forwarding();
        const auto outer_image = outer.view(t1).checkpoint_forwarding();

        TSOutput restored_inner{endpoint}, restored_outer{endpoint};
        restored_inner.view(t2).restore_checkpoint_forwarding(unpublished.view(t2), inner_image);
        restored_outer.view(t2).restore_checkpoint_forwarding(restored_inner.view(t2), outer_image);

        CHECK_FALSE(outer.view(t3).valid());
        CHECK_FALSE(restored_outer.view(t3).valid());
        CHECK_FALSE(outer.view(t3).modified());
        CHECK_FALSE(restored_outer.view(t3).modified());
        CHECK(outer.view(t3).last_modified_time() == MIN_DT);
        CHECK(restored_outer.view(t3).last_modified_time() == MIN_DT);
    }

    SECTION("unbound forwarding leaf rejects sampled_binding metadata")
    {
        TSOutput empty{endpoint};
        auto bad = empty.view(t0).checkpoint_forwarding();
        bad.sampled_binding = true;
        TSOutput fresh{endpoint};
        CHECK_THROWS_AS(fresh.view(t1).validate_checkpoint_forwarding(bad), std::invalid_argument);
    }
}

namespace
{
    // Rewrite the saved reduce image's version field (metadata[0]) to ``version``.
    void set_reduce_image_version(ComponentCheckpoint &checkpoint, Int version)
    {
        bool changed{};
        for (auto &node : checkpoint.graph.nodes)
        {
            if (!node.custom.payload.has_value() || !node.custom.payload.view().is_tuple()) { continue; }
            const auto tuple = node.custom.payload.as_tuple();
            if (tuple.size() != 2 || !tuple.at(0).is_list() || !tuple.at(1).is_list()) { continue; }
            const auto old_metadata = tuple.at(1).as_list();
            if (old_metadata.size() < 7) { continue; }
            REQUIRE(old_metadata.at(0).checked_as<Int>() == 2);
            ListBuilder metadata{TypeRegistry::instance().scalar_type<Int>()};
            metadata.push_back(version);
            for (std::size_t i = 1; i < old_metadata.size(); ++i) { metadata.push_back(old_metadata.at(i)); }
            BundleBuilder payload{ValuePlanFactory::instance().type_for(node.custom.payload.schema())};
            payload.set(0, Value{tuple.at(0)});
            payload.set(1, metadata.build());
            node.custom.payload = payload.build();
            changed = true;
            break;
        }
        REQUIRE(changed);
    }
}  // namespace

TEST_CASE("reduce checkpoint rejects a version-1 image of a lifted reduce and still restores one of a graph reduce",
          "[checkpoint][reduce]")
{
    stdlib::register_standard_operators();
    const auto initial = dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}});
    const auto next    = dict_delta<Int, TS<Int>>({{0, 10}});
    const auto check = []<typename Component>(const Value &first_input, const Value &second_input,
                                               Int first, std::optional<Int> second) {
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        configure_component_recovery(context.state().view(), {
            .component_id = "strategy", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        CHECK_OUTPUT(eval_node_with_options<Component>(interval(0, 1), values<Value>(first_input), values<Int>(0)),
                     values<Int>(first));
        REQUIRE(completed);
        set_reduce_image_version(*completed, Int{1});
        if (second.has_value())
        {
            CHECK_OUTPUT(eval_node_with_options<Component>(interval(1, 2), values<Value>(second_input),
                                                           values<Int>(none)),
                         values<Int>(*second));
            return;
        }
        // A version-1 lifted image carried one endpoint per combiner output;
        // the cell layout has no counterpart for a locator recorded against
        // one, so the image is refused by name (RFC 0047).
        CHECK_THROWS_WITH(eval_node_with_options<Component>(interval(1, 2), values<Value>(second_input),
                                                            values<Int>(none)),
                          Catch::Matchers::ContainsSubstring("image version 1 predates partial-sum cells"));
    };
    SECTION("lifted kernel")
    {
        check.template operator()<ReduceComponent<TSD<Int, TS<Int>>, false, true>>(initial, next, 3, std::nullopt);
    }
    SECTION("graph combiner")
    {
        check.template operator()<ReduceComponent<TSD<Int, TS<Int>>>>(initial, next, 112, 302);
    }
}

namespace
{
    struct CheckpointAddCombiner
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return wire<stdlib::add_>(w, lhs, rhs).as<TS<Int>>();
        }
    };

    template <typename Collection, compiled::ReduceZeroPolicy Policy>
    struct CompiledPolicyStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", Collection> input,
                                     NamedPort<"zero", TS<Int>> zero)
        {
            return {w, compiled::reduce_(w, input.erased(), compile_subgraph<CheckpointAddCombiner>(w),
                                         zero.erased(), compiled::ReduceOrder::Associative, Policy)};
        }
    };

    template <typename Collection, compiled::ReduceZeroPolicy Policy>
    struct CompiledPolicyComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<Collection> input, Port<TS<Int>> zero)
        {
            return stdlib::component<CompiledPolicyStrategy<Collection, Policy>>(w, "strategy", input, zero);
        }
    };
}  // namespace

TEST_CASE("reduce checkpoint preserves empty-only zero policy across every cut and rejects policy mismatch",
          "[checkpoint][reduce][associative-reduce-1925]")
{
    stdlib::register_standard_operators();
    compare_every_cut<CompiledPolicyComponent<TSD<Int, TS<Int>>, compiled::ReduceZeroPolicy::EmptyOnly>>(
        values<Value>(dict_delta<Int, TS<Int>>({}),
                      dict_delta<Int, TS<Int>>({{0, 2}}),
                      dict_delta<Int, TS<Int>>({{1, 7}}),
                      dict_delta<Int, TS<Int>>({}, {1}),
                      dict_delta<Int, TS<Int>>({}, {0}),
                      dict_delta<Int, TS<Int>>({{1, 5}})),
        values<Int>(none, none, 0, none, none, none));
    compare_every_cut<CompiledPolicyComponent<TSL<TS<Int>>, compiled::ReduceZeroPolicy::EmptyOnly>>(
        values<Value>(dynamic_list_delta<TS<Int>>({}, {}, 2),
                      dynamic_list_delta<TS<Int>>({{0, 2}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({{1, 7}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({}, {1}, 2),
                      dynamic_list_delta<TS<Int>>({}, {0}, 2),
                      dynamic_list_delta<TS<Int>>({{1, 5}}, {}, 2)),
        values<Int>(none, none, 0, none, none, none));

    GlobalContext context;
    std::optional<ComponentCheckpoint> saved;
    configure_component_recovery(context.state().view(), {
        .component_id = "strategy",
        .load = [&] { return saved; },
        .commit = [&](const auto &image) { saved = image; }});
    using CombineComp = CompiledPolicyComponent<TSD<Int, TS<Int>>, compiled::ReduceZeroPolicy::CombineSingleton>;
    using EmptyOnlyComp = CompiledPolicyComponent<TSD<Int, TS<Int>>, compiled::ReduceZeroPolicy::EmptyOnly>;
    CHECK_OUTPUT(eval_node_with_options<CombineComp>(interval(0, 1),
                                                     values<Value>(dict_delta<Int, TS<Int>>({{0, 2}})),
                                                     values<Int>(10)),
                 values<Int>(12));
    REQUIRE(saved.has_value());
    CHECK_THROWS(eval_node_with_options<EmptyOnlyComp>(interval(1, 2),
                                                       values<Value>(dict_delta<Int, TS<Int>>({{1, 7}})),
                                                       values<Int>(none)));
}

namespace
{
    struct StatefulSetSum
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return wire<StatefulSum>(w, lhs, rhs);
        }
    };

    struct StatefulStrSetPick
    {
        static void eval(In<"lhs", TS<Str>> lhs, In<"rhs", TS<Str>> rhs,
                         RecordableState<Calls> state, Out<TS<Str>> output)
        {
            ++evaluations;
            auto count = state.field<"count">();
            const Int next = count.valid() ? count.value().checked_as<Int>() + 1 : 1;
            count.set(next);
            const Str &chosen = lhs.value() < rhs.value() ? lhs.value() : rhs.value();
            output.set(chosen + ":" + std::to_string(next));
        }
    };

    struct StatefulStrSetCombiner
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> lhs, Port<TS<Str>> rhs)
        {
            return wire<StatefulStrSetPick>(w, lhs, rhs);
        }
    };

    template <compiled::ReduceZeroPolicy Policy>
    struct CompiledSetStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", TSS<Int>> input,
                                     NamedPort<"zero", TS<Int>> zero)
        {
            return {w, compiled::reduce_(w, input.erased(), compile_subgraph<StatefulSetSum>(w),
                                         zero.erased(), compiled::ReduceOrder::Associative, Policy)};
        }
    };

    template <compiled::ReduceZeroPolicy Policy>
    struct CompiledSetComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Int>> input, Port<TS<Int>> zero)
        {
            return stdlib::component<CompiledSetStrategy<Policy>>(w, "strategy", input, zero);
        }
    };

    struct CompiledUnseededSetStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", TSS<Int>> input)
        {
            return {w, compiled::reduce_(w, input.erased(), compile_subgraph<StatefulSetSum>(w))};
        }
    };

    struct CompiledUnseededSetComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Int>> input)
        {
            return stdlib::component<CompiledUnseededSetStrategy>(w, "strategy", input);
        }
    };

    struct CompiledStrSetStrategy
    {
        static Port<TS<Str>> compose(Wiring &w, NamedPort<"values", TSS<Str>> input,
                                     NamedPort<"zero", TS<Str>> zero)
        {
            return {w, compiled::reduce_(w, input.erased(), compile_subgraph<StatefulStrSetCombiner>(w),
                                         zero.erased(), compiled::ReduceOrder::Associative,
                                         compiled::ReduceZeroPolicy::EmptyOnly)};
        }
    };

    struct CompiledStrSetComponent
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TSS<Str>> input, Port<TS<Str>> zero)
        {
            return stdlib::component<CompiledStrSetStrategy>(w, "strategy", input, zero);
        }
    };

    struct HoldSetReduceRef
    {
        static void eval(In<"value", REF<TS<Int>>, InputValidity::Unchecked> value, Out<REF<TS<Int>>> out)
        {
            if (value.valid()) { out.set(value.value()); }
        }
    };

    struct ForwardRefToSetReduceStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", TSS<Int>> input)
        {
            Port<TS<Int>> reduced{w, compiled::reduce_(w, input.erased(), compile_subgraph<StatefulSetSum>(w))};
            Port<REF<TS<Int>>> ref = wire<HoldSetReduceRef>(w, reduced).as<REF<TS<Int>>>();
            return Port<TS<Int>>{w, ref.erased()};
        }
    };

    struct ForwardRefToSetReduceComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Int>> input)
        {
            return stdlib::component<ForwardRefToSetReduceStrategy>(w, "strategy", input);
        }
    };

    struct SetPassLeft
    {
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> left, Port<TS<Int>>) { return left; }
    };

    struct PassLeftSetStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"values", TSS<Int>> input)
        {
            return {w, compiled::reduce_(w, input.erased(), compile_subgraph<SetPassLeft>(w))};
        }
    };

    struct PassLeftSetComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Int>> input)
        {
            return stdlib::component<PassLeftSetStrategy>(w, "strategy", input);
        }
    };
}  // namespace

TEST_CASE("reduce checkpoint preserves TSS stateful combiners, leaf times, and policies across every cut",
          "[checkpoint][reduce][associative-reduce-1926]")
{
    stdlib::register_standard_operators();
    const auto int_events = values<Value>(set_delta<Int>({}, {}),
                                          set_delta<Int>({2}, {}),
                                          set_delta<Int>({7, 3}, {}),
                                          set_delta<Int>({5}, {3}),
                                          none,
                                          set_delta<Int>({}, {5, 7}),
                                          set_delta<Int>({}, {2}),
                                          set_delta<Int>({4, 9}, {}));
    compare_every_cut<CompiledSetComponent<compiled::ReduceZeroPolicy::CombineSingleton>>(
        int_events, values<Int>(0, none, none, none, none, none, 1, none));
    compare_every_cut<CompiledSetComponent<compiled::ReduceZeroPolicy::EmptyOnly>>(
        int_events, values<Int>(none, none, 0, none, none, none, 1, none));
    compare_every_cut<CompiledUnseededSetComponent>(int_events);
    compare_every_cut<ForwardRefToSetReduceComponent>(int_events);

    compare_every_cut<CompiledStrSetComponent>(
        values<Value>(set_delta<Str>({}, {}),
                      set_delta<Str>({"b"}, {}),
                      set_delta<Str>({"a", "c"}, {}),
                      set_delta<Str>({}, {"a"}),
                      set_delta<Str>({}, {"b", "c"}),
                      set_delta<Str>({"d"}, {})),
        values<Str>("z", none, none, none, none, none));

    // Reject policy mismatch and invalid set leaf timestamps on restore.
    GlobalContext context;
    std::optional<ComponentCheckpoint> saved;
    configure_component_recovery(context.state().view(), {
        .component_id = "strategy",
        .load = [&] { return saved; },
        .commit = [&](const auto &image) { saved = image; }});
    using CombineSetComp = CompiledSetComponent<compiled::ReduceZeroPolicy::CombineSingleton>;
    using EmptyOnlySetComp = CompiledSetComponent<compiled::ReduceZeroPolicy::EmptyOnly>;
    CHECK_OUTPUT(eval_node_with_options<CombineSetComp>(interval(0, 1),
                                                        values<Value>(set_delta<Int>({2}, {})),
                                                        values<Int>(10)),
                 values<Int>(130));
    REQUIRE(saved.has_value());
    CHECK_THROWS(eval_node_with_options<EmptyOnlySetComp>(interval(1, 2),
                                                          values<Value>(set_delta<Int>({7}, {})),
                                                          values<Int>(none)));

    auto tampered = *saved;
    bool updated_time = false;
    for (auto &node : tampered.graph.nodes)
    {
        if (!node.custom.payload.has_value() || !node.custom.payload.view().is_tuple()) { continue; }
        const auto tuple = node.custom.payload.as_tuple();
        if (tuple.size() != 2 || !tuple.at(0).is_list() || !tuple.at(1).is_list()) { continue; }
        const auto old_meta = tuple.at(1).as_list();
        if (old_meta.size() < 8) { continue; }
        ListBuilder meta{TypeRegistry::instance().scalar_type<Int>()};
        for (std::size_t i = 0; i + 1 < old_meta.size(); ++i) { meta.push_back(old_meta.at(i)); }
        meta.push_back(Int{0});  // MIN_DT is invalid for a live set leaf.
        BundleBuilder payload{ValuePlanFactory::instance().type_for(node.custom.payload.schema())};
        payload.set(0, Value{tuple.at(0)});
        payload.set(1, meta.build());
        node.custom.payload = payload.build();
        updated_time = true;
        break;
    }
    REQUIRE(updated_time);
    saved = tampered;
    CHECK_THROWS_WITH(eval_node_with_options<CombineSetComp>(interval(1, 2),
                                                             values<Value>(set_delta<Int>({7}, {})),
                                                             values<Int>(none)),
                      Catch::Matchers::ContainsSubstring("reduce checkpoint set leaf time is invalid"));
}

TEST_CASE("reduce checkpoint preserves TSS pass-through leaf identity without spurious re-ticks across every cut",
          "[checkpoint][reduce][associative-reduce-1926]")
{
    stdlib::register_standard_operators();
    // hgraph#1977 regression: on the pre-#1978 worktree the pass-left TSS
    // shape nondeterministically re-published the unchanged aggregate when a
    // second key arrived (actual [99, 2, none, 7] vs expected [99, 2, 2, 7]).
    // The forwarded root resolves to the same leaf source across the add, so
    // the add-7 cycle publishes none -- through every checkpoint cut as well,
    // where the restored no-combiner set leaves keep their source identity.
    const auto events = values<Value>(set_delta<Int>({}, {}), set_delta<Int>({2}, {}),
                                      set_delta<Int>({7}, {}), set_delta<Int>({}, {2}));
    CHECK_OUTPUT(eval_node<PassLeftSetComponent>(events), values<Int>(none, 2, none, 7));
    compare_every_cut<PassLeftSetComponent>(events);
}

namespace
{
    struct CheckpointSelectBook
    {
        static void eval(In<"choice", TS<Int>> choice,
                         In<"left", REF<Dictionary>, InputActivity::Passive, InputValidity::Unchecked> left,
                         In<"right", REF<Dictionary>, InputActivity::Passive, InputValidity::Unchecked> right,
                         Out<REF<Dictionary>> out)
        {
            switch (choice.value())
            {
            case 0: out.set(left.value()); break;
            case 1: out.set(right.value()); break;
            default: out.set(TimeSeriesReference::empty()); break;
            }
        }
    };

    struct CheckpointUnionBook
    {
        static Port<Dictionary> compose(Wiring &w, Port<Dictionary> lhs, Port<Dictionary> rhs)
        {
            return wire<stdlib::bit_or>(w, lhs, rhs).as<Dictionary>();
        }
    };

    struct KeyedSelectedZeroStrategy
    {
        static Port<Dictionary> compose(Wiring &w, NamedPort<"values", TSD<Int, Dictionary>> values,
                                        NamedPort<"choice", TS<Int>> choice,
                                        NamedPort<"left", Dictionary> left,
                                        NamedPort<"right", Dictionary> right)
        {
            const auto zero = wire<CheckpointSelectBook>(w, choice, left, right).as<REF<Dictionary>>();
            return {w, compiled::reduce_(w, values.erased(), compile_subgraph<CheckpointUnionBook>(w),
                                         zero.erased(), compiled::ReduceOrder::Associative)};
        }
    };

    struct KeyedSelectedZeroComponent
    {
        static Port<Dictionary> compose(Wiring &w, Port<TSD<Int, Dictionary>> values, Port<TS<Int>> choice,
                                        Port<Dictionary> left, Port<Dictionary> right)
        {
            return stdlib::component<KeyedSelectedZeroStrategy>(w, "strategy", values, choice, left, right);
        }
    };
}  // namespace

TEST_CASE("reduce checkpoint preserves endpoint-following keyed zero roots across quiet moves and snapshot cuts",
          "[checkpoint][reduce][associative-reduce-1986]")
{
    stdlib::register_standard_operators();
    const auto empty_shelf = values<Value>(dict_delta<Int, Dictionary>({}), none, none, none);
    // Pre-snapshot quiet move: choice 0 -> 1 before either target publishes; left publishes at 2 (must not leak),
    // right publishes at 3.
    compare_every_cut<KeyedSelectedZeroComponent>(
        empty_shelf,
        values<Int>(0, 1, none, none),
        values<Value>(none, none, dict_delta<Int, TS<Int>>({{7, 7}}), none),
        values<Value>(none, none, none, dict_delta<Int, TS<Int>>({{9, 9}})));

    // Post-snapshot quiet move: live 2-key collection -> empty (activates snapshot) -> quiet move ->
    // left publishes with collection tick -> right publishes.
    compare_every_cut<KeyedSelectedZeroComponent>(
        values<Value>(
            dict_delta<Int, Dictionary>({{0, dict_delta<Int, TS<Int>>({{1, 1}})},
                                         {1, dict_delta<Int, TS<Int>>({{2, 2}})}}),
            dict_delta<Int, Dictionary>({}, {0, 1}),
            none,
            dict_delta<Int, Dictionary>({}),
            none),
        values<Int>(0, none, 1, none, none),
        values<Value>(none, none, none, dict_delta<Int, TS<Int>>({{7, 7}}), none),
        values<Value>(none, none, none, none, dict_delta<Int, TS<Int>>({{9, 9}})));
}
