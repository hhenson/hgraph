// The ``switch_`` higher-order OPERATOR (lib/std/operators/higher_order.h).
//
// switch_ routes through ONE active child graph at a time, selected by its key
// input. Two graph-storage slots alternate: on a key change the inactive
// slot is reused for the new branch and the old active branch is stopped, then
// retained until its slot is reused by the following switch. The output samples
// the new branch at switch time (the sampled-runtime contract; a deliberate
// divergence from Python's value=None reset). Branches are WiredFn values
// (graphs, nodes, or operators) and may take the key when their first parameter
// is named "key". See the developer guide *Nested Graphs*.

#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/mock_runtime.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/checkpoint_codec.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/runtime/graph_checkpoint_coordinator.h>
#include <hgraph/runtime/graph_diagnostics.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/switch_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/wired_fn.h>

#include "nested_lifecycle_test_support.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace switch_repro
{
    struct CovariantStore
    {};

    struct CovariantDetail
    {};

    struct CovariantDetailMultiple
    {};
}

namespace hgraph
{
    template <>
    struct scalar_descriptor<switch_repro::CovariantStore>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.switch", "CovariantStore",
                {{"path", registry.value_type("str")}}, {}, true);
        }
    };

    template <>
    struct scalar_descriptor<switch_repro::CovariantDetail>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.switch", "CovariantDetail",
                {{"name", registry.value_type("str")}}, {}, true);
        }
    };

    template <>
    struct scalar_descriptor<switch_repro::CovariantDetailMultiple>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            const auto *base = scalar_descriptor<switch_repro::CovariantDetail>::value_meta();
            return registry.bundle(
                "tests.switch", "CovariantDetailMultiple",
                {{"name", registry.value_type("str")},
                 {"count", registry.value_type("int")}},
                {base});
        }
    };
}

namespace hgraph::testing
{
    template <>
    struct ts_harness<TS<switch_repro::CovariantDetailMultiple>>
        : bundle_ts_harness<TS<switch_repro::CovariantDetailMultiple>>
    {
    };
}

// Existing operator authoring imports both namespaces and uses these markers unqualified.
namespace native_operator_name_compatibility
{
    using namespace hgraph;
    using namespace hgraph::stdlib;
    static_assert(std::is_same_v<map_, hgraph::stdlib::map_>);
    static_assert(std::is_same_v<switch_, hgraph::stdlib::switch_>);
}

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    [[nodiscard]] Value bool_pair(Bool first, Bool second)
    {
        const auto binding = ValuePlanFactory::instance().type_for(
            scalar_descriptor<Tuple<Bool, Bool>>::value_meta());
        Value value{binding};
        auto tuple = value.as_tuple().begin_mutation();
        tuple.at(0).checked_mutable_as<Bool>() = first;
        tuple.at(1).checked_mutable_as<Bool>() = second;
        return value;
    }

    struct Doubler
    {
        static constexpr auto name = "doubler";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (ts * Int{2}).as<TS<Int>>();
        }
    };

    struct Negator
    {
        static constexpr auto name = "negator";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (ts * Int{-1}).as<TS<Int>>();
        }
    };

    struct PassThrough
    {
        static constexpr auto name = "pass_through";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> ts) { return ts; }
    };

    struct RefPassThrough
    {
        static constexpr auto name = "ref_pass_through";

        static void eval(In<"ts", TS<Int>> ts, Out<REF<TS<Int>>> out)
        {
            out.set(ts.reference());
        }
    };

    struct RefSwitchGraph
    {
        static constexpr auto name = "ref_switch_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> ts)
        {
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases({{Value{Str{"a"}}, fn<RefPassThrough>()},
                                             {Value{Str{"b"}}, fn<RefPassThrough>()}}),
                       ts)
                .as<TS<Int>>();
        }
    };

    struct MixedRefSwitchGraph
    {
        static constexpr auto name = "mixed_ref_switch_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> ts)
        {
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases({{Value{Str{"a"}}, fn<PassThrough>()},
                                             {Value{Str{"b"}}, fn<RefPassThrough>()}}),
                       ts)
                .as<TS<Int>>();
        }
    };

    using SwitchValueDict = TSD<Int, TS<Int>>;
    using SwitchRefDict = TSD<Int, REF<TS<Int>>>;
    using SwitchPartitionedDict = TSD<Str, TSD<Int, TS<Int>>>;

    struct InteriorRefDictBranch
    {
        static constexpr auto name = "interior_ref_dict_branch";

        static Port<SwitchRefDict> compose(Wiring &w, Port<SwitchPartitionedDict> primary,
                                           Port<SwitchValueDict>)
        {
            return wire<stdlib::unpartition>(w, primary).as<SwitchRefDict>();
        }
    };

    struct ValueDictBranch
    {
        static constexpr auto name = "value_dict_branch";

        static Port<SwitchValueDict> compose(Wiring &, Port<SwitchPartitionedDict>,
                                             Port<SwitchValueDict> fallback)
        {
            return fallback;
        }
    };

    struct MixedInteriorRefSwitchGraph
    {
        static constexpr auto name = "mixed_interior_ref_switch_graph";

        static Port<SwitchValueDict> compose(Wiring &w, Port<TS<Str>> key,
                                             Port<SwitchPartitionedDict> primary,
                                             Port<SwitchValueDict> fallback)
        {
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases(
                           {{Value{Str{"refs"}}, fn<InteriorRefDictBranch>()},
                            {Value{Str{"value"}}, fn<ValueDictBranch>()}}),
                       primary, fallback)
                .as<SwitchValueDict>();
        }
    };

    struct PauseRefPassThroughTag
    {
    };

    bool pause_ref_pass_through_evaluate(const void *, const NodeView &view,
                                         DateTime evaluation_time)
    {
        if (view.state().checked_as<Int>() == Int{0})
        {
            view.replace_state(Value{Int{1}});
            return false;
        }

        const auto root_input = view.input(evaluation_time);
        const auto input_bundle = root_input.as_bundle();
        const auto input = input_bundle[0];
        testing::set_output_value(view, evaluation_time, input.reference());
        return true;
    }

    NodeBuilder pause_ref_pass_through_builder()
    {
        const auto *ts_int = ts_type<TS<Int>>();

        NodeTypeMetaData meta;
        meta.display_name  = "pause_ref_pass_through";
        meta.input_schema  = TypeRegistry::instance().un_named_tsb({{"ts", ts_int}});
        meta.output_schema = TypeRegistry::instance().ref(ts_int);
        meta.state_schema  = ts_int->value_schema;

        NodeTypeDescriptor descriptor;
        descriptor.schema = std::move(meta);
        descriptor.callbacks.start = [](const NodeView &view, DateTime) {
            view.replace_state(Value{Int{0}});
        };
        descriptor.ops.evaluate_impl = &pause_ref_pass_through_evaluate;
        return NodeBuilder::from_descriptor(std::move(descriptor));
    }

    struct PauseRefPassThrough
    {
        static constexpr auto name = "pause_ref_pass_through_graph";

        static Port<REF<TS<Int>>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            const std::array<WiringPortRef, 1> inputs{ts.erased()};
            auto output = w.add_node(
                std::type_index(typeid(PauseRefPassThroughTag)),
                pause_ref_pass_through_builder(),
                std::span<const WiringPortRef>{inputs.data(), inputs.size()}, Value{});
            return Port<REF<TS<Int>>>{w, std::move(output)};
        }
    };

    struct ConstOneRef
    {
        static constexpr auto name = "const_one_ref";

        static Port<REF<TS<Int>>> compose(Wiring &w)
        {
            return wire<RefPassThrough>(w, wire<stdlib::const_, TS<Int>>(w, Int{1}));
        }
    };

    struct PausedConstTwoRef
    {
        static constexpr auto name = "paused_const_two_ref";

        static Port<REF<TS<Int>>> compose(Wiring &w)
        {
            return wire<PauseRefPassThrough>(
                w, wire<stdlib::const_, TS<Int>>(w, Int{2}));
        }
    };

    inline std::size_t counted_switch_sink_wirings = 0;

    struct CountedSwitchSink
    {
        static constexpr auto name = "counted_switch_sink";
        static void compose(Wiring &w, Port<TS<Int>> value)
        {
            ++counted_switch_sink_wirings;
            wire<stdlib::null_sink>(w, value);
        }
    };

    struct CountedSwitchSinkGraph
    {
        static constexpr auto name = "counted_switch_sink_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key,
                                     Port<TS<Int>> value)
        {
            wire<stdlib::switch_sink_>(
                w, key,
                stdlib::switch_cases(
                    {{Value{Int{0}}, fn<CountedSwitchSink>()}}),
                value);
            return key;
        }
    };

    // A key-consuming branch: the first parameter is named "key".
    struct AddKey
    {
        static constexpr auto name = "add_key";
        static Port<TS<Int>>  compose(Wiring &, NamedPort<"key", TS<Int>> key, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (key + ts).as<TS<Int>>();
        }
    };

    struct AddUnnamedKey
    {
        static constexpr auto name = "add_unnamed_key";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> key, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (key + ts).as<TS<Int>>();
        }
    };

    // Source-style branches (arity zero, no ts args).
    struct ConstOne
    {
        static constexpr auto name = "const_one";
        static Port<TS<Int>>  compose(Wiring &w) { return wire<stdlib::const_, TS<Int>>(w, Int{1}); }
    };

    struct ConstTwo
    {
        static constexpr auto name = "const_two";
        static Port<TS<Int>>  compose(Wiring &w) { return wire<stdlib::const_, TS<Int>>(w, Int{2}); }
    };

    struct ConstOneString
    {
        static constexpr auto name = "const_one_string";
        static Port<TS<Str>> compose(Wiring &w) { return wire<stdlib::const_, TS<Str>>(w, Str{"one"}); }
    };

    struct ConstTwoString
    {
        static constexpr auto name = "const_two_string";
        static Port<TS<Str>> compose(Wiring &w) { return wire<stdlib::const_, TS<Str>>(w, Str{"two"}); }
    };

    struct SwitchRefKeyGraph
    {
        static constexpr auto name = "switch_ref_key_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> key)
        {
            auto fallback = wire<stdlib::const_, TS<Str>>(w, Str{"two"});
            auto selected = wire<stdlib::default_>(w, key, fallback);
            return wire<stdlib::switch_>(
                       w, selected,
                       stdlib::switch_cases({{Value{Str{"one"}}, fn<ConstOneString>()},
                                             {Value{Str{"two"}}, fn<ConstTwoString>()}}))
                .as<TS<Str>>();
        }
    };

    using CovariantStore = switch_repro::CovariantStore;
    using CovariantSelection =
        Bundle<"tests.switch::CovariantSelection", Field<"store", CovariantStore>>;

    [[nodiscard]] Value covariant_selection_value(Int value)
    {
        auto &registry = TypeRegistry::instance();
        const auto *store_base = scalar_descriptor<CovariantStore>::value_meta();
        const auto *concrete = registry.bundle(
            "tests.switch", "ConcreteStore",
            {{"path", registry.value_type("str")}, {"value", registry.value_type("int")}},
            {store_base});
        BundleBuilder store{value_type_for_wiring(concrete)};
        store.set("path", Value{Str{"sink"}});
        store.set("value", Value{value});
        BundleBuilder selection{value_type_for_wiring(
            scalar_descriptor<CovariantSelection>::value_meta())};
        selection.set("store", store.build());
        Value result = selection.build();
        auto result_view = result.view();
        auto result_bundle = result_view.as_bundle();
        const auto concrete_store = result_bundle.at(0).concrete();
        if (!concrete_store.valid() || concrete_store.schema() != concrete)
        {
            throw std::logic_error("covariant selection fixture lost its concrete store");
        }
        return result;
    }

    [[nodiscard]] Value covariant_selection_set_delta(const Value &selection)
    {
        const auto *selection_meta = scalar_descriptor<CovariantSelection>::value_meta();
        auto &registry = TypeRegistry::instance();
        SetBuilder added{value_type_for_wiring(selection_meta)};
        added.insert_copy(selection.view().data());
        SetBuilder removed{value_type_for_wiring(selection_meta)};
        const auto *delta_meta = registry.un_named_bundle(
            {{"added", registry.set(selection_meta)}, {"removed", registry.set(selection_meta)}});
        BundleBuilder delta{value_type_for_wiring(delta_meta)};
        delta.set("added", added.build());
        delta.set("removed", removed.build());
        return delta.build();
    }

    struct CovariantSwitchBranch
    {
        static constexpr auto name = "switch_covariant_branch";
        static Port<TS<CovariantSelection>> compose(
            Wiring &w, Port<TSS<CovariantSelection>> values)
        {
            return wire<stdlib::emit>(w, values).as<TS<CovariantSelection>>();
        }
    };

    struct CovariantSwitchGraph
    {
        static constexpr auto name = "switch_covariant_graph";
        static Port<TS<CovariantSelection>> compose(
            Wiring &w, Port<TSS<CovariantSelection>> values)
        {
            auto size = wire<stdlib::len_>(w, values).as<TS<Int>>();
            return wire<stdlib::switch_>(
                       w, size,
                       stdlib::switch_cases(
                           {{Value{Int{1}}, fn<CovariantSwitchBranch>()}},
                           fn<CovariantSwitchBranch>()),
                       values)
                .as<TS<CovariantSelection>>();
        }
    };

    // A stateful NODE branch (exercises node-as-branch through the WiredFn
    // compile thunk): counts its input ticks.
    struct CounterNode
    {
        static constexpr auto name = "tick_counter";
        static void eval(In<"ts", TS<Int>>, State<Int> count, Out<TS<Int>> out)
        {
            count.set(count.get() + 1);
            out.set(count.get());
        }
    };

    struct CountBranch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts) { return wire<CounterNode>(w, ts); }
    };

    struct TimesTwo
    {
        static void eval(In<"value", TS<Int>> value, Out<TS<Int>> out) { out.set(value.value() * 2); }
    };

    struct DoubleBranch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts) { return wire<TimesTwo>(w, ts); }
    };

    struct CompiledSwitch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value)
        {
            std::vector<SwitchBranchGraph> branches{
                {Value{Int{1}}, compile_subgraph<CountBranch>(w)},
                {Value{Int{2}}, compile_subgraph<DoubleBranch>(w)}};
            auto out = compiled::switch_(w, key.erased(), std::array{value.erased()}, std::move(branches),
                               SwitchBranchGraph{{}, compile_subgraph<PassThrough>(w)});
            // The default branch forwards the original reference, so bind
            // through a typed value consumer before recording the result.
            return Port<void>{w, std::move(out)}.as<TS<Int>>();
        }
    };

    struct WithdrawingBranch
    {
        static void eval(In<"value", TS<Int>> value, Out<TS<Int>> out)
        {
            if (value.value() < 0) { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
            else if (value.value() > 7) { out.set(value.value()); }
        }
    };

    struct WithdrawOnNegative
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value) { return wire<WithdrawingBranch>(w, value); }
    };

    struct ClockedSwitchRead
    {
        static void eval(In<"clock", TS<Int>>, In<"selected", TS<Int>, InputActivity::Passive, InputValidity::Unchecked> selected,
                         Out<TS<Str>> out)
        {
            if (!selected.valid()) { out.set(Str{selected.modified() ? "invalid modified" : "invalid"}); }
            else { out.set(std::to_string(selected.value()) + (selected.modified() ? " tick" : " held")); }
        }
    };

    struct CompiledSwitchRead
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, key, std::array{value.erased()},
                {{Value{Int{1}}, compile_subgraph<DoubleBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<WithdrawOnNegative>(w)}});
            return wire<ClockedSwitchRead>(w, clock, Port<void>{w, std::move(selected)}.as<TS<Int>>());
        }
    };

    using CountSwitchWindow = TSW<Int, 2, 1>;
    using DurationSwitchWindow = TSWDuration<Int, 100, 0>;
    using SwitchWindowBundle = UnNamedTSB<Field<"window", CountSwitchWindow>, Field<"number", TS<Int>>>;
    using SwitchWindowList = TSL<CountSwitchWindow, 2>;
    using SwitchWindowDict = TSD<Int, CountSwitchWindow>;
    using DurationSwitchWindowDict = TSD<Int, DurationSwitchWindow>;
    using SwitchWindowBundleDict = TSD<Int, SwitchWindowBundle>;
    using SwitchWindowListDict = TSD<Int, SwitchWindowList>;
    using NestedSwitchWindowDict = TSD<Int, SwitchWindowDict>;

    template <typename Window>
    void publish_switch_window(Out<Window> &out, Int value)
    {
        out.push(value);
    }

    void publish_switch_window(Out<SwitchWindowBundle> &out, Int value)
    {
        out.field<"window">().push(value);
        out.field<"number">().set(value);
    }

    void publish_switch_window(Out<SwitchWindowList> &out, Int value)
    {
        out[0].push(value);
        out[1].push(value + 1000);
    }

    void publish_switch_window(Out<SwitchWindowDict> &out, Int value)
    {
        out[Int{1}].push(value);
    }

    void publish_switch_window(Out<DurationSwitchWindowDict> &out, Int value)
    {
        out[Int{1}].push(value);
    }

    void publish_switch_window(Out<SwitchWindowBundleDict> &out, Int value)
    {
        out[Int{1}].field<"window">().push(value);
        out[Int{1}].field<"number">().set(value);
    }

    void publish_switch_window(Out<SwitchWindowListDict> &out, Int value)
    {
        out[Int{1}][0].push(value);
        out[Int{1}][1].push(value + 1000);
    }

    void publish_switch_window(Out<NestedSwitchWindowDict> &out, Int value)
    {
        out[Int{1}][Int{10}].push(value);
    }

    template <typename Result, Int Offset>
    struct WriteSwitchWindow
    {
        static void eval(In<"sample", TS<Int>> sample, Out<Result> out)
        {
            if (sample.value() >= 0) { publish_switch_window(out, sample.value() + Offset); }
        }
    };

    template <typename Result, Int Offset>
    struct SwitchWindowBranch
    {
        static Port<Result> compose(Wiring &w, Port<TS<Int>> sample)
        {
            return wire<WriteSwitchWindow<Result, Offset>>(w, sample);
        }
    };

    template <typename Window>
    Str window_samples(const Window &window)
    {
        if (!window.valid()) { return "invalid"; }
        Str readings;
        for (std::size_t index = 0; index < window.size(); ++index)
        {
            if (index != 0) { readings += ','; }
            readings += std::to_string(window.at(index));
        }
        return readings;
    }

    template <typename Window>
    Str window_observation(const Window &window)
    {
        return window_samples(window) + (window.modified() ? " tick" : " held");
    }

    template <typename Window>
    struct ReadSwitchWindow
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"window", Window, InputActivity::Active, InputValidity::Unchecked> window,
                         Out<TS<Str>> out)
        {
            if (clock.modified()) { out.set(window_observation(window)); }
        }
    };

    struct ReadSwitchWindowBundle
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"bundle", SwitchWindowBundle, InputActivity::Active, InputValidity::Unchecked> bundle,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            const auto number = bundle.field<"number">();
            Str ordinary = number.valid() ? std::to_string(number.value()) : "invalid";
            ordinary += number.modified() ? " tick" : " held";
            out.set(window_observation(bundle.field<"window">()) + "|" + ordinary);
        }
    };

    struct ReadSwitchWindowList
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"list", SwitchWindowList, InputActivity::Active, InputValidity::Unchecked> list,
                         Out<TS<Str>> out)
        {
            if (clock.modified())
            {
                out.set(window_observation(list[0]) + "|" + window_observation(list[1]));
            }
        }
    };

    struct ReadSwitchWindowDict
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"dict", SwitchWindowDict, InputActivity::Active, InputValidity::Unchecked> dict,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            out.set(dict.valid()
                        ? window_observation(dict[Int{1}])
                        : Str{dict.modified() ? "invalid tick" : "invalid held"});
        }
    };

    template <typename Result>
    Port<Result> select_switch_window(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> sample)
    {
        auto selected = compiled::switch_(w, key.erased(), std::array{sample.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchWindowBranch<Result, 0>>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchWindowBranch<Result, 100>>(w)}});
        return Port<void>{w, std::move(selected)}.template as<Result>();
    }

    template <typename Result, typename Reader = ReadSwitchWindow<Result>>
    struct CompiledSwitchWindow
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> sample, Port<TS<Int>> clock)
        {
            return wire<Reader>(w, clock, select_switch_window<Result>(w, key, sample));
        }
    };

    template <typename Result>
    struct ReplaySwitchDelta
    {
        static void eval(In<"live", Result, InputActivity::Active, InputValidity::Unchecked> live, Out<Result> replayed)
        {
            if (live.valid() && live.modified())
            {
                apply_delta(replayed.base(), capture_delta(live.base()).view());
            }
            else if (!live.valid() && replayed.base().valid())
            {
                // Follow validity notifications as well as deltas. Ordinary
                // invalidation preserves a fixed window's retained history.
                static_cast<void>(replayed.base().begin_mutation(replayed.evaluation_time()).invalidate());
            }
        }
    };

    template <typename Result, typename Endpoint>
    Str replayed_switch_window_samples(const Endpoint &value)
    {
        if (!value.valid()) { return "invalid"; }
        if constexpr (std::is_same_v<Result, SwitchWindowBundle>)
        {
            return window_samples(value.template field<"window">());
        }
        else if constexpr (std::is_same_v<Result, SwitchWindowList>)
        {
            return window_samples(value[0]) + "|" + window_samples(value[1]);
        }
        else if constexpr (std::is_same_v<Result, SwitchWindowDict> ||
                           std::is_same_v<Result, DurationSwitchWindowDict>)
        {
            return value.contains(Int{1}) ? window_samples(value[Int{1}]) : Str{"empty"};
        }
        else if constexpr (std::is_same_v<Result, SwitchWindowBundleDict>)
        {
            if (!value.contains(Int{1})) { return "empty"; }
            const auto entry = value[Int{1}];
            const auto number = entry.template field<"number">();
            return window_samples(entry.template field<"window">()) + "|" +
                   (number.valid() ? std::to_string(number.value()) : Str{"invalid"});
        }
        else if constexpr (std::is_same_v<Result, SwitchWindowListDict>)
        {
            if (!value.contains(Int{1})) { return "empty"; }
            const auto entry = value[Int{1}];
            return window_samples(entry[0]) + "|" + window_samples(entry[1]);
        }
        else if constexpr (std::is_same_v<Result, NestedSwitchWindowDict>)
        {
            if (!value.contains(Int{1})) { return "empty"; }
            const auto inner = value[Int{1}];
            return inner.contains(Int{10}) ? window_samples(inner[Int{10}]) : Str{"empty-inner"};
        }
        else { return window_samples(value); }
    }

    template <typename Result>
    struct CompareSwitchReplay
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"live", Result, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"replayed", Result, InputActivity::Passive, InputValidity::Unchecked> replayed,
                         Out<TS<Bool>> out)
        {
            if (clock.modified())
            {
                out.set(replayed_switch_window_samples<Result>(live) == replayed_switch_window_samples<Result>(replayed));
            }
        }
    };

    template <typename Result>
    struct CompiledSwitchReplay
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> sample, Port<TS<Int>> clock)
        {
            const auto selected = select_switch_window<Result>(w, key, sample);
            const auto replayed = wire<ReplaySwitchDelta<Result>>(w, selected);
            return wire<CompareSwitchReplay<Result>>(w, clock, selected, replayed);
        }
    };

    template <typename Result>
    struct ReplaySwitchDeltaOnly
    {
        static void eval(In<"live", Result, InputActivity::Active, InputValidity::Unchecked> live, Out<Result> replayed)
        {
            if (live.valid() && live.modified())
            {
                apply_delta(replayed.base(), capture_delta(live.base()).view());
            }
        }
    };

    template <typename Result>
    struct ForwardSwitchDeltaOnly
    {
        static void eval(In<"live", Result, InputActivity::Active, InputValidity::Unchecked> live, Out<Result> replayed)
        {
            if (live.valid() && live.modified())
            {
                forward_delta(replayed.base(), live.base());
            }
        }
    };

    struct ReadReplayedSwitchWindowDict
    {
        static void eval(In<"book", SwitchWindowDict> book, Out<TS<Str>> out)
        {
            out.set(window_samples(book[Int{1}]));
        }
    };

    struct SwitchBookDeltaReplay
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> sample)
        {
            const auto live = select_switch_window<SwitchWindowDict>(w, key, sample);
            return wire<ReadReplayedSwitchWindowDict>(w, wire<ReplaySwitchDeltaOnly<SwitchWindowDict>>(w, live));
        }
    };

    template <typename Result>
    struct CompareValidSwitchDeltaOnly
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"live", Result, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"replayed", Result, InputActivity::Passive, InputValidity::Unchecked> replayed,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            if (!live.valid())
            {
                out.set(live.modified() ? "invalid tick" : "invalid held");
                return;
            }
            const auto live_text = replayed_switch_window_samples<Result>(live);
            const auto copy_text = replayed_switch_window_samples<Result>(replayed);
            out.set(live_text == copy_text ? live_text : (live_text + "!=" + copy_text));
        }
    };

    template <typename Result, bool Chained = false>
    struct CompiledSwitchDictDeltaOnly
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> sample, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, key.erased(), std::array{sample.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchWindowBranch<Result, 0>>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchWindowBranch<Result, 100>>(w)},
                 {Value{Int{3}}, compile_subgraph<SwitchWindowBranch<Result, 200>>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.template as<Result>();
            auto copy = wire<ReplaySwitchDeltaOnly<Result>>(w, live);
            if constexpr (Chained) { copy = wire<ReplaySwitchDeltaOnly<Result>>(w, copy); }
            return wire<CompareValidSwitchDeltaOnly<Result>>(w, clock, live, copy);
        }
    };

    template <Int Offset>
    struct WriteMultiKeyBook
    {
        static void eval(In<"entry_key", TS<Int>> entry_key, In<"sample", TS<Int>> sample, Out<SwitchWindowDict> out)
        {
            const auto k = entry_key.value();
            const auto s = sample.value();
            if (k == 0)
            {
                out.base().as_dict().begin_mutation(out.evaluation_time()).touch();
                return;
            }
            if (k < 0) { return; }
            if (s < 0) { static_cast<void>(out.erase(k)); return; }
            out[k].push(s + Offset);
        }
    };

    template <Int Offset>
    struct MultiKeyBookBranch
    {
        static Port<SwitchWindowDict> compose(Wiring &w, Port<TS<Int>> entry_key, Port<TS<Int>> sample)
        {
            return wire<WriteMultiKeyBook<Offset>>(w, entry_key, sample);
        }
    };

    template <typename Dict>
    Str format_window_dict(const Dict &dict)
    {
        if (!dict.valid()) { return dict.modified() ? "invalid tick" : "invalid held"; }
        std::vector<Int> keys;
        for (const auto &key : dict.keys()) { keys.push_back(key.template checked_as<Int>()); }
        std::sort(keys.begin(), keys.end());
        Str result = "{";
        for (std::size_t i = 0; i < keys.size(); ++i)
        {
            if (i != 0) { result += ';'; }
            result += std::to_string(keys[i]) + ":" + window_samples(dict[keys[i]]);
        }
        result += '}';
        return result;
    }

    struct CompareMultiKeyBookReplay
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"live", SwitchWindowDict, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"replayed", SwitchWindowDict, InputActivity::Passive, InputValidity::Unchecked> replayed,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            if (!live.valid())
            {
                out.set(live.modified() ? "invalid tick" : "invalid held");
                return;
            }
            const auto live_text = format_window_dict(live);
            const auto copy_text = format_window_dict(replayed);
            out.set(live_text == copy_text ? live_text : (live_text + "!=" + copy_text));
        }
    };

    template <template <typename> class Copier = ReplaySwitchDeltaOnly>
    struct SwitchMultiKeyBookReplay
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> entry_key,
                                     Port<TS<Int>> sample, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{entry_key.erased(), sample.erased()},
                {{Value{Int{1}}, compile_subgraph<MultiKeyBookBranch<0>>(w)},
                 {Value{Int{2}}, compile_subgraph<MultiKeyBookBranch<100>>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchWindowDict>();
            const auto copy = wire<Copier<SwitchWindowDict>>(w, live);
            return wire<CompareMultiKeyBookReplay>(w, clock, live, copy);
        }
    };

    struct ReadFirstSwitchDictDelta
    {
        static void eval(In<"live", SwitchWindowDict> live, Out<TS<Bool>> out)
        {
            const auto delta = capture_delta(live.base());
            const auto bundle = delta.view().as_bundle();
            const auto removed = bundle.at("removed").as_set();
            const auto modified = bundle.at("modified").as_map();
            if (!removed.empty() || modified.size() != 1 || !modified.contains(Value{Int{1}}.view()))
            {
                out.set(false);
                return;
            }
            const auto child_fields = modified.at(Value{Int{1}}.view()).as_bundle();
            out.set(!child_fields.at("replacement").has_value() &&
                    child_fields.at("added").as_indexed_view().size() == 1);
        }
    };

    struct SwitchMultiKeyFirstDelta
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> entry_key, Port<TS<Int>> sample)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{entry_key.erased(), sample.erased()},
                {{Value{Int{1}}, compile_subgraph<MultiKeyBookBranch<0>>(w)},
                 {Value{Int{2}}, compile_subgraph<MultiKeyBookBranch<100>>(w)}});
            return wire<ReadFirstSwitchDictDelta>(w, Port<void>{w, std::move(selected)}.as<SwitchWindowDict>());
        }
    };

    using SwitchSet = TSS<Int>;
    using SwitchSetDict = TSD<Int, TSS<Int>>;
    using SwitchSetBundle = UnNamedTSB<Field<"s", TSS<Int>>>;
    using SwitchSetBundleDict = TSD<Int, SwitchSetBundle>;
    using NestedSwitchSetDict = TSD<Int, TSD<Int, TSS<Int>>>;

    [[nodiscard]] Value make_int_set_value(std::initializer_list<Int> items)
    {
        const auto *int_meta = scalar_descriptor<Int>::value_meta();
        SetBuilder builder{value_type_for_wiring(int_meta)};
        for (const Int v : items) { static_cast<void>(builder.insert_copy(&v)); }
        return builder.build();
    }

    template <typename SetView>
    Str format_int_set(const SetView &set)
    {
        std::vector<Int> items;
        for (const auto &v : set.values())
        {
            if constexpr (std::is_same_v<std::decay_t<decltype(v)>, Int>) { items.push_back(v); }
            else { items.push_back(v.template checked_as<Int>()); }
        }
        std::sort(items.begin(), items.end());
        Str result = "{";
        for (std::size_t i = 0; i < items.size(); ++i)
        {
            if (i != 0) { result += ','; }
            result += std::to_string(items[i]);
        }
        result += '}';
        return result;
    }

    template <typename SetInput>
    Str format_switch_set(const SetInput &set)
    {
        if (!set.valid()) { return set.modified() ? "invalid tick" : "invalid held"; }
        return format_int_set(set);
    }

    template <typename DictInput>
    Str format_switch_set_dict(const DictInput &dict)
    {
        if (!dict.valid()) { return dict.modified() ? "invalid tick" : "invalid held"; }
        std::vector<Int> keys;
        for (const auto &key : dict.keys()) { keys.push_back(key.template checked_as<Int>()); }
        std::sort(keys.begin(), keys.end());
        Str result = "{";
        for (std::size_t i = 0; i < keys.size(); ++i)
        {
            if (i != 0) { result += ';'; }
            result += std::to_string(keys[i]) + ":";
            const auto &child = dict[keys[i]];
            if constexpr (std::is_same_v<DictInput, In<"live", SwitchSetDict, InputActivity::Active, InputValidity::Unchecked>> ||
                          std::is_same_v<DictInput, In<"replayed", SwitchSetDict, InputActivity::Passive, InputValidity::Unchecked>>)
            {
                result += format_int_set(child);
            }
            else if constexpr (std::is_same_v<DictInput, In<"live", SwitchSetBundleDict, InputActivity::Active, InputValidity::Unchecked>> ||
                               std::is_same_v<DictInput, In<"replayed", SwitchSetBundleDict, InputActivity::Passive, InputValidity::Unchecked>>)
            {
                result += format_int_set(child.template field<"s">());
            }
            else
            {
                result += format_int_set(child[keys[i] * Int{10}]);
            }
        }
        result += '}';
        return result;
    }

    // Encodes a set write command in a single Int:
    //   cmd < 0 : silent (no write)
    //   cmd == 0: publish empty set (touch)
    //   cmd == 1..99: add cmd
    //   cmd == 100..199: remove (cmd - 100)
    //   cmd == 200..299: replace whole set with {(cmd - 200), (cmd - 200) + 1}
    //   cmd == 300: clear set via copy_value_from({})
    //   cmd > 300: add (cmd - 300), remove it again, add (cmd - 300) + 1
    struct WriteSwitchSet
    {
        static void eval(In<"cmd", TS<Int>> cmd, Out<SwitchSet> out)
        {
            const auto c = cmd.value();
            if (c < 0) { return; }
            if (c == 0)
            {
                out.base().as_set().begin_mutation(out.evaluation_time()).touch();
                return;
            }
            if (c < 100)
            {
                static_cast<void>(out.add(c));
                return;
            }
            if (c < 200)
            {
                static_cast<void>(out.remove(c - Int{100}));
                return;
            }
            if (c < 300)
            {
                const auto base = c - Int{200};
                Value target = make_int_set_value({base, base + Int{1}});
                static_cast<void>(out.base().begin_mutation(out.evaluation_time()).copy_value_from(target.view()));
                return;
            }
            if (c == 300)
            {
                Value target = make_int_set_value({});
                static_cast<void>(out.base().begin_mutation(out.evaluation_time()).copy_value_from(target.view()));
            }
            if (c > 300)
            {
                const auto base = c - Int{300};
                static_cast<void>(out.add(base));
                static_cast<void>(out.remove(base));
                static_cast<void>(out.add(base + Int{1}));
            }
        }
    };

    struct SwitchSetBranch
    {
        static Port<SwitchSet> compose(Wiring &w, Port<TS<Int>> cmd)
        {
            return wire<WriteSwitchSet>(w, cmd);
        }
    };

    struct CompareSwitchSetReplay
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"live", SwitchSet, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"replayed", SwitchSet, InputActivity::Passive, InputValidity::Unchecked> replayed,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            if (!live.valid())
            {
                out.set(live.modified() ? "invalid tick" : "invalid held");
                return;
            }
            const auto live_text = format_switch_set(live);
            const auto copy_text = format_switch_set(replayed);
            out.set(live_text == copy_text ? live_text : (live_text + "!=" + copy_text));
        }
    };

    template <template <typename> class Copier = ReplaySwitchDeltaOnly, bool Chained = false>
    struct CompiledSwitchSetReplay
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> cmd, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{3}}, compile_subgraph<SwitchSetBranch>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchSet>();
            auto copy = wire<Copier<SwitchSet>>(w, live);
            if constexpr (Chained) { copy = wire<Copier<SwitchSet>>(w, copy); }
            return wire<CompareSwitchSetReplay>(w, clock, live, copy);
        }
    };

    template <typename Dict>
    struct WriteSwitchSetDict
    {
        static void eval(In<"entry_key", TS<Int>> entry_key, In<"cmd", TS<Int>> cmd, Out<Dict> out)
        {
            const auto k = entry_key.value();
            const auto c = cmd.value();
            if (k == 0)
            {
                out.base().as_dict().begin_mutation(out.evaluation_time()).touch();
                return;
            }
            if (k < 0) { return; }
            if (c < 0) { static_cast<void>(out.erase(k)); return; }
            auto mutate_set = [&](auto &&set_out) {
                if (c == 0)
                {
                    set_out.base().as_set().begin_mutation(out.evaluation_time()).touch();
                }
                else if (c < 100)
                {
                    static_cast<void>(set_out.add(c));
                }
                else if (c < 200)
                {
                    static_cast<void>(set_out.remove(c - Int{100}));
                }
                else if (c < 300)
                {
                    const auto base = c - Int{200};
                    Value target = make_int_set_value({base, base + Int{1}});
                    static_cast<void>(
                        set_out.base().begin_mutation(out.evaluation_time()).copy_value_from(target.view()));
                }
            };
            if constexpr (std::is_same_v<Dict, SwitchSetDict>) { mutate_set(out[k]); }
            else if constexpr (std::is_same_v<Dict, SwitchSetBundleDict>) { mutate_set(out[k].template field<"s">()); }
            else { mutate_set(out[k][k * Int{10}]); }
        }
    };

    template <typename Dict>
    struct SwitchSetDictBranch
    {
        static Port<Dict> compose(Wiring &w, Port<TS<Int>> entry_key, Port<TS<Int>> cmd)
        {
            return wire<WriteSwitchSetDict<Dict>>(w, entry_key, cmd);
        }
    };

    template <typename Dict>
    struct CompareSwitchSetDictReplay
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"live", Dict, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"replayed", Dict, InputActivity::Passive, InputValidity::Unchecked> replayed,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            if (!live.valid())
            {
                out.set(live.modified() ? "invalid tick" : "invalid held");
                return;
            }
            const auto live_text = format_switch_set_dict(live);
            const auto copy_text = format_switch_set_dict(replayed);
            out.set(live_text == copy_text ? live_text : (live_text + "!=" + copy_text));
        }
    };

    template <typename Dict, template <typename> class Copier = ReplaySwitchDeltaOnly, bool Chained = false>
    struct CompiledSwitchSetDictReplay
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> entry_key,
                                     Port<TS<Int>> cmd, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{entry_key.erased(), cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetDictBranch<Dict>>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetDictBranch<Dict>>(w)},
                 {Value{Int{3}}, compile_subgraph<SwitchSetDictBranch<Dict>>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.template as<Dict>();
            auto copy = wire<Copier<Dict>>(w, live);
            if constexpr (Chained) { copy = wire<Copier<Dict>>(w, copy); }
            return wire<CompareSwitchSetDictReplay<Dict>>(w, clock, live, copy);
        }
    };

    struct CompiledSwitchSetDedup
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> cmd, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetBranch>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchSet>();
            const auto deduped = wire<stdlib::dedup>(w, live).as<SwitchSet>();
            return wire<CompareSwitchSetReplay>(w, clock, live, deduped);
        }
    };

    struct SumTwoInts
    {
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    struct SumTwoIntsGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return wire<SumTwoInts>(w, lhs, rhs);
        }
    };

    struct CompiledSwitchSetReduced
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> cmd)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetBranch>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchSet>();
            auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
            return {w, compiled::reduce_(w, live.erased(), compile_subgraph<SumTwoIntsGraph>(w),
                                         zero.erased(), compiled::ReduceOrder::Associative)};
        }
    };

    struct DoubleMappedKey
    {
        static void eval(In<"key", TS<Int>> key, Out<TS<Int>> out)
        {
            out.set(key.value() * Int{10});
        }
    };

    struct FormatIntDict
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"mapped", TSD<Int, TS<Int>>, InputActivity::Active, InputValidity::Unchecked> mapped,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            if (!mapped.valid()) { out.set("invalid"); return; }
            std::vector<Int> keys;
            for (const auto &k : mapped.keys()) { keys.push_back(k.checked_as<Int>()); }
            std::sort(keys.begin(), keys.end());
            Str result = "{";
            for (std::size_t i = 0; i < keys.size(); ++i)
            {
                if (i != 0) { result += ';'; }
                result += std::to_string(keys[i]) + ":" + std::to_string(mapped[keys[i]].value());
            }
            result += '}';
            out.set(result);
        }
    };

    struct CompiledSwitchSetMapped
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> cmd, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetBranch>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchSet>();
            const auto mapped = wire<stdlib::map_>(w, fn<DoubleMappedKey>(), arg<"__keys__">(live))
                                    .as<TSD<Int, TS<Int>>>();
            return wire<FormatIntDict>(w, clock, mapped);
        }
    };

    struct SnapshotSwitchSet
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"live", SwitchSet, InputActivity::Active, InputValidity::Unchecked> live,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            out.set(format_switch_set(live));
        }
    };

    struct RecordSwitchSetGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> cmd, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{3}}, compile_subgraph<SwitchSetBranch>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchSet>();
            wire<stdlib::record>(w, live, Str{"members"}, arg<"recordable_id">(Str{"switched_set_cpp"}));
            return wire<SnapshotSwitchSet>(w, clock, live);
        }
    };

    struct ReplaySwitchSetGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> clock)
        {
            const auto replayed = wire<stdlib::replay, SwitchSet>(
                w, Str{"members"}, arg<"recordable_id">(Str{"switched_set_cpp"}));
            return wire<SnapshotSwitchSet>(w, clock, replayed);
        }
    };

    struct SnapshotSwitchSetDict
    {
        static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                         In<"live", SwitchSetDict, InputActivity::Active, InputValidity::Unchecked> live,
                         Out<TS<Str>> out)
        {
            if (!clock.modified()) { return; }
            out.set(format_switch_set_dict(live));
        }
    };

    struct RecordSwitchSetDictGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> entry_key,
                                     Port<TS<Int>> cmd, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{entry_key.erased(), cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetDictBranch<SwitchSetDict>>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetDictBranch<SwitchSetDict>>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchSetDict>();
            wire<stdlib::record>(w, live, Str{"sets"}, arg<"recordable_id">(Str{"switched_set_dict_cpp"}));
            return wire<SnapshotSwitchSetDict>(w, clock, live);
        }
    };

    struct ReplaySwitchSetDictGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> clock)
        {
            const auto replayed = wire<stdlib::replay, SwitchSetDict>(
                w, Str{"sets"}, arg<"recordable_id">(Str{"switched_set_dict_cpp"}));
            return wire<SnapshotSwitchSetDict>(w, clock, replayed);
        }
    };

    struct ReadSwitchSetDeltaSummary
    {
        static void eval(In<"live", SwitchSet> live, Out<TS<Str>> out)
        {
            const auto delta = capture_delta(live.base());
            const auto bundle = delta.view().as_bundle();
            auto fmt_set = [](const SetView &s) {
                std::vector<Int> vals;
                for (const auto &v : s) { vals.push_back(v.checked_as<Int>()); }
                std::sort(vals.begin(), vals.end());
                Str r = "{";
                for (std::size_t i = 0; i < vals.size(); ++i)
                {
                    if (i != 0) { r += ','; }
                    r += std::to_string(vals[i]);
                }
                r += '}';
                return r;
            };
            out.set("+" + fmt_set(bundle.at("added").as_set()) + "-" + fmt_set(bundle.at("removed").as_set()));
        }
    };

    struct CompiledSwitchSetDeltaSummary
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> cmd)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetBranch>(w)}});
            return wire<ReadSwitchSetDeltaSummary>(w, Port<void>{w, std::move(selected)}.as<SwitchSet>());
        }
    };

    struct CheckpointWithdrawnSwitchSet
    {
        static void eval(In<"live", SwitchSet, InputActivity::Active, InputValidity::Unchecked> live,
                         Out<TS<Bool>> out)
        {
            if (live.valid()) { return; }
            const auto now = live.evaluation_time();
            const auto source = live.base().bound_output();
            GraphCheckpointImage graph;
            NodeCheckpointImage node;
            node.id = "saved-set";
            node.signature = "set";
            node.output = capture_ts_checkpoint(source.data_view());
            REQUIRE(node.output->payload.has_value());
            REQUIRE(node.output->last_modified_time == MIN_DT);
            REQUIRE(node.output->keys.size() == 2);
            graph.nodes.push_back(std::move(node));
            std::string bytes;
            encode_graph_checkpoint(graph, bytes, now);

            const auto image = decode_graph_checkpoint(bytes);
            const auto next = now + MIN_TD;
            auto verify_case = [&](std::initializer_list<Int> rewrite, Str expected_set, Str expected_delta_text) {
                TSOutput restored{source.schema()};
                auto restored_data = restored.data_view();
                restore_ts_checkpoint(restored_data, *image.nodes.front().output);
                CHECK_FALSE(restored_data.has_current_value());
                CHECK(restored_data.as_set().size() == 0);

                Value target = make_int_set_value(rewrite);
                static_cast<void>(restored_data.begin_mutation(next).copy_value_from(target.view()));
                CHECK(format_int_set(restored_data.as_set()) == expected_set);

                TSInput restored_input{TSInputBuilderFactory::checked_builder_for(
                    *source.schema(), TSEndpointSchema::peered(source.schema()))};
                restored_input.view(nullptr, next).bind_output(restored.view(next));
                const auto delta = capture_delta(restored_input.view(nullptr, next));
                const auto fields = delta.view().as_bundle();
                auto fmt_set = [](const SetView &s) {
                    std::vector<Int> vals;
                    for (const auto &v : s) { vals.push_back(v.checked_as<Int>()); }
                    std::sort(vals.begin(), vals.end());
                    Str r = "{";
                    for (std::size_t i = 0; i < vals.size(); ++i)
                    {
                        if (i != 0) { r += ','; }
                        r += std::to_string(vals[i]);
                    }
                    r += '}';
                    return r;
                };
                CHECK(("+" + fmt_set(fields.at("added").as_set()) + "-" + fmt_set(fields.at("removed").as_set())) ==
                      expected_delta_text);

                TSOutput replica{source.schema()};
                auto replica_data = replica.data_view();
                Value seed = make_int_set_value({Int{1}, Int{2}});
                static_cast<void>(replica_data.begin_mutation(now - MIN_TD).copy_value_from(seed.view()));
                apply_delta(replica.view(next), delta.view());
                CHECK(format_int_set(replica_data.as_set()) == expected_set);
                return format_int_set(replica_data.as_set()) == expected_set;
            };

            const bool ok = verify_case({Int{3}, Int{4}}, "{3,4}", "+{3,4}-{1,2}") &&
                            verify_case({Int{2}, Int{3}}, "{2,3}", "+{2,3}-{1}") &&
                            verify_case({Int{1}, Int{2}}, "{1,2}", "+{1,2}-{}") &&
                            verify_case({}, "{}", "+{}-{1,2}");
            out.set(ok);
        }
    };

    struct SwitchSetCheckpointGraph
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> cmd)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{cmd.erased()},
                {{Value{Int{1}}, compile_subgraph<SwitchSetBranch>(w)},
                 {Value{Int{2}}, compile_subgraph<SwitchSetBranch>(w)}});
            return wire<CheckpointWithdrawnSwitchSet>(w, Port<void>{w, std::move(selected)}.as<SwitchSet>());
        }
    };

    template <typename Dict>
    void mutate_same_cycle_set_dict(Out<Dict> &out, Int outer_key, std::initializer_list<Int> to_add,
                                    std::initializer_list<Int> to_remove = {})
    {
        auto apply_ops = [&](auto &&set_out) {
            for (const Int v : to_remove) { static_cast<void>(set_out.remove(v)); }
            for (const Int v : to_add) { static_cast<void>(set_out.add(v)); }
        };
        if constexpr (std::is_same_v<Dict, SwitchSetDict>) { apply_ops(out[outer_key]); }
        else { apply_ops(out[outer_key][outer_key * Int{10}]); }
    }

    template <typename Dict>
    void write_same_cycle_set_dict_data(const TSDataView &data, DateTime now, Int outer_key,
                                        std::initializer_list<Int> items)
    {
        Value target = make_int_set_value(items);
        auto child = data.as_dict().begin_mutation(now).at(Value{outer_key}.view());
        if constexpr (std::is_same_v<Dict, SwitchSetDict>)
        {
            static_cast<void>(child.begin_mutation(now).copy_value_from(target.view()));
        }
        else
        {
            auto leaf = child.as_dict().begin_mutation(now).at(Value{outer_key * Int{10}}.view());
            static_cast<void>(leaf.begin_mutation(now).copy_value_from(target.view()));
        }
    }

    template <typename Dict>
    Str format_same_cycle_set_dict_data(const TSDataView &data)
    {
        auto dict = data.as_dict();
        std::vector<Int> keys;
        for (const auto &k : dict.keys()) { keys.push_back(k.checked_as<Int>()); }
        std::sort(keys.begin(), keys.end());
        Str result = "{";
        for (std::size_t i = 0; i < keys.size(); ++i)
        {
            if (i != 0) { result += ';'; }
            result += std::to_string(keys[i]) + ":";
            const auto child = dict.at(Value{keys[i]}.view());
            if constexpr (std::is_same_v<Dict, SwitchSetDict>)
            {
                result += format_int_set(child.as_set());
            }
            else
            {
                const auto inner = child.as_dict().at(Value{keys[i] * Int{10}}.view());
                result += "{" + std::to_string(keys[i] * Int{10}) + ":" + format_int_set(inner.as_set()) + "}";
            }
        }
        result += '}';
        return result;
    }

    template <typename Dict>
    struct WriteAndEraseSetInWithdrawalCycle
    {
        static constexpr auto name = "write_and_erase_set_in_withdrawal_cycle";

        static void eval(In<"step", TS<Int>> step, GlobalStateView gs, Out<Dict> out)
        {
            switch (step.value())
            {
            case 0:
                mutate_same_cycle_set_dict(out, Int{1}, {Int{1}});
                return;
            case 1:
                mutate_same_cycle_set_dict(out, Int{1}, {Int{2}});
                mutate_same_cycle_set_dict(out, Int{2}, {Int{20}});
                return;
            case 2:
                if (!gs.contains("same_cycle_set_pass1_done"))
                {
                    gs.set("same_cycle_set_pass1_done", Value{true});
                    // Modify published key 1 (remove 1, add 99) and immediately erase it,
                    // plus add and immediately erase an unpublished key 3, all before reload.
                    mutate_same_cycle_set_dict(out, Int{1}, {Int{99}}, {Int{1}});
                    static_cast<void>(out.erase(Int{1}));
                    mutate_same_cycle_set_dict(out, Int{3}, {Int{77}});
                    static_cast<void>(out.erase(Int{3}));
                }
                return;
            case 3:
                mutate_same_cycle_set_dict(out, Int{1}, {Int{99}, Int{104}});
                mutate_same_cycle_set_dict(out, Int{3}, {Int{77}, Int{88}});
                return;
            default:
                return;
            }
        }
    };

    template <typename Dict>
    struct EmitPeerKeyAfterSetRemoval
    {
        static constexpr auto name = "emit_peer_key_after_set_removal";

        static void eval(In<"book", Dict, InputActivity::Active, InputValidity::Unchecked> /*book*/,
                         In<"step", TS<Int>> step, GlobalStateView gs, Out<TS<Int>> out)
        {
            if (step.value() == 2 && !gs.contains("same_cycle_set_paused_once"))
            {
                gs.set("same_cycle_set_paused_once", Value{true});
                out.set(Int{1});
            }
        }
    };

    template <typename Dict>
    struct SameCycleSetWithdrawalBranch
    {
        static Port<Dict> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto book = wire<WriteAndEraseSetInWithdrawalCycle<Dict>>(w, step);
            auto peer_key = wire<EmitPeerKeyAfterSetRemoval<Dict>>(w, book, step);
            auto peer = stdlib::mesh_ref<TS<Bool>>(w, peer_key);
            wire<stdlib::null_sink>(w, peer);
            return book;
        }
    };

    template <typename Dict>
    struct CompareSameCycleSetWithdrawalCheckpoint
    {
        static constexpr auto name = "compare_same_cycle_set_withdrawal_checkpoint";

        static void eval(In<"live", Dict, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"step", TS<Int>> step, GlobalStateView gs, Out<TS<Bool>> out)
        {
            const auto now = step.evaluation_time();
            if (step.value() == 2)
            {
                REQUIRE_FALSE(live.valid());
                const auto source = live.base().bound_output();
                GraphCheckpointImage graph;
                NodeCheckpointImage node;
                node.id = "same-cycle-set-dict";
                node.signature = "set-dict";
                node.output = capture_ts_checkpoint(source.data_view());
                REQUIRE(node.output->payload.has_value());
                REQUIRE(node.output->last_modified_time == MIN_DT);
                // Key 3 was added and erased in the same cycle and is reclaimed
                // immediately (hgraph#2005); only the two previously published
                // keys (1 and 2) remain in the pending-replacement checkpoint.
                REQUIRE(node.output->keys.size() == 2);
                graph.nodes.push_back(std::move(node));
                std::string bytes;
                encode_graph_checkpoint(graph, bytes, now);
                gs.set("same_cycle_set_checkpoint_bytes", Value{Str{bytes}});
                return;
            }
            if (step.value() != 3) { return; }

            REQUIRE(live.valid());
            REQUIRE(gs.contains("same_cycle_set_checkpoint_bytes"));
            const auto source = live.base().bound_output();
            const auto continuous_state = format_same_cycle_set_dict_data<Dict>(source.data_view());
            const auto continuous_delta = capture_delta(live.base());

            auto seed_replica = [&](const TSDataView &data) {
                write_same_cycle_set_dict_data<Dict>(data, now - 3 * MIN_TD, Int{1}, {Int{1}, Int{2}});
                write_same_cycle_set_dict_data<Dict>(data, now - 2 * MIN_TD, Int{2}, {Int{20}});
            };

            TSOutput continuous_replica{source.schema()};
            seed_replica(continuous_replica.data_view());
            apply_delta(continuous_replica.view(now), continuous_delta.view());
            const auto continuous_replica_state = format_same_cycle_set_dict_data<Dict>(continuous_replica.data_view());

            const auto saved = gs.get("same_cycle_set_checkpoint_bytes").checked_as<Str>();
            const auto image = decode_graph_checkpoint(saved);
            TSOutput restored{source.schema()};
            auto restored_data = restored.data_view();
            restore_ts_checkpoint(restored_data, *image.nodes.front().output);
            CHECK_FALSE(restored_data.has_current_value());
            CHECK(restored_data.as_dict().size() == 0);

            write_same_cycle_set_dict_data<Dict>(restored_data, now, Int{1}, {Int{99}, Int{104}});
            write_same_cycle_set_dict_data<Dict>(restored_data, now, Int{3}, {Int{77}, Int{88}});
            const auto restored_state = format_same_cycle_set_dict_data<Dict>(restored_data);

            TSInput restored_input{TSInputBuilderFactory::checked_builder_for(
                *source.schema(), TSEndpointSchema::peered(source.schema()))};
            restored_input.view(nullptr, now).bind_output(restored.view(now));
            const auto restored_delta = capture_delta(restored_input.view(nullptr, now));

            TSOutput restored_replica{source.schema()};
            seed_replica(restored_replica.data_view());
            apply_delta(restored_replica.view(now), restored_delta.view());
            const auto restored_replica_state = format_same_cycle_set_dict_data<Dict>(restored_replica.data_view());

            const Str expected_state = std::is_same_v<Dict, SwitchSetDict>
                                           ? Str{"{1:{99,104};3:{77,88}}"}
                                           : Str{"{1:{10:{99,104}};3:{30:{77,88}}}"};
            CHECK(continuous_state == expected_state);
            CHECK(restored_state == continuous_state);
            CHECK(continuous_replica_state == expected_state);
            CHECK(restored_replica_state == expected_state);
            CHECK(continuous_delta.view().as_bundle().at("removed").as_set().contains(Value{Int{2}}.view()));
            CHECK(restored_delta.view().equals(continuous_delta.view()));

            out.set(continuous_state == expected_state &&
                    restored_state == continuous_state &&
                    continuous_replica_state == expected_state &&
                    restored_replica_state == expected_state &&
                    restored_delta.view().equals(continuous_delta.view()));
        }
    };

    template <typename Dict>
    struct SameCycleSetCellZero
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto selected = compiled::switch_(
                w, reload_key.erased(), std::array{step.erased()},
                {{Value{Int{1}}, compile_subgraph<SameCycleSetWithdrawalBranch<Dict>>(w)}},
                std::nullopt, /*reload_on_ticked=*/true);
            return wire<CompareSameCycleSetWithdrawalCheckpoint<Dict>>(
                w, Port<void>{w, std::move(selected)}.as<Dict>(), step);
        }
    };

    struct SameCycleSetPeerCell
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> /*reload_key*/, Port<TS<Int>> /*step*/)
        {
            return wire<stdlib::const_, TS<Bool>>(w, true);
        }
    };

    template <typename Dict>
    struct SameCycleSetMeshCell
    {
        static constexpr auto name = "same_cycle_set_mesh_cell";

        static Port<TS<Bool>> compose(Wiring &w, NamedPort<"key", TS<Int>> cell_key,
                                      Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto out = compiled::switch_(
                w, cell_key.erased(), std::array{reload_key.erased(), step.erased()},
                {{Value{Int{0}}, compile_subgraph<SameCycleSetCellZero<Dict>>(w)},
                 {Value{Int{1}}, compile_subgraph<SameCycleSetPeerCell>(w)}});
            return Port<void>{w, std::move(out)}.as<TS<Bool>>();
        }
    };

    struct ReadSetMeshCellZeroResult
    {
        static constexpr auto name = "read_set_mesh_cell_zero_result";

        static void eval(In<"cells", TSD<Int, TS<Bool>>> cells, Out<TS<Bool>> out)
        {
            if (cells.contains(Int{0}) && cells[Int{0}].valid() && cells[Int{0}].modified())
            {
                out.set(cells[Int{0}].value());
            }
        }
    };

    template <typename Dict>
    struct SwitchSetSameCycleRemovalCheckpoint
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TSS<Int>> keys, Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto meshed = wire<stdlib::mesh_>(
                              w, fn<SameCycleSetMeshCell<Dict>>(), reload_key, step, arg<"__keys__">(keys))
                              .template as<TSD<Int, TS<Bool>>>();
            return wire<ReadSetMeshCellZeroResult>(w, meshed);
        }
    };

    Str format_nested_set_dict_all_keys(const TSDataView &data)
    {
        auto outer = data.as_dict();
        std::vector<Int> outer_keys;
        for (const auto &k : outer.keys()) { outer_keys.push_back(k.checked_as<Int>()); }
        std::sort(outer_keys.begin(), outer_keys.end());
        Str result = "{";
        for (std::size_t i = 0; i < outer_keys.size(); ++i)
        {
            if (i != 0) { result += ';'; }
            result += std::to_string(outer_keys[i]) + ":{";
            const auto inner_view = outer.at(Value{outer_keys[i]}.view());
            auto inner = inner_view.as_dict();
            std::vector<Int> inner_keys;
            for (const auto &ik : inner.keys()) { inner_keys.push_back(ik.checked_as<Int>()); }
            std::sort(inner_keys.begin(), inner_keys.end());
            for (std::size_t j = 0; j < inner_keys.size(); ++j)
            {
                if (j != 0) { result += ';'; }
                const auto leaf_view = inner.at(Value{inner_keys[j]}.view());
                result += std::to_string(inner_keys[j]) + ":" + format_int_set(leaf_view.as_set());
            }
            result += '}';
        }
        result += '}';
        return result;
    }

    void write_nested_set_entry_data(const TSDataView &data, DateTime now, Int outer_key, Int inner_key,
                                     std::initializer_list<Int> items)
    {
        Value target = make_int_set_value(items);
        auto inner = data.as_dict().begin_mutation(now).at(Value{outer_key}.view());
        auto leaf = inner.as_dict().begin_mutation(now).at(Value{inner_key}.view());
        static_cast<void>(leaf.begin_mutation(now).copy_value_from(target.view()));
    }

    struct WriteAndEraseInnerAndOuterSetInWithdrawalCycle
    {
        static constexpr auto name = "write_and_erase_inner_and_outer_set_in_withdrawal_cycle";

        static void eval(In<"step", TS<Int>> step, GlobalStateView gs, Out<NestedSwitchSetDict> out)
        {
            switch (step.value())
            {
            case 0:
                static_cast<void>(out[Int{1}][Int{10}].add(Int{1}));
                return;
            case 1:
                static_cast<void>(out[Int{1}][Int{10}].add(Int{2}));
                static_cast<void>(out[Int{2}][Int{20}].add(Int{20}));
                return;
            case 2:
                if (!gs.contains("nested_inner_erase_pass1_done"))
                {
                    gs.set("nested_inner_erase_pass1_done", Value{true});
                    // Modify published inner key 10 (remove 1, add 99), erase inner key 10,
                    // then erase outer key 1 — all in the withdrawal cycle before reload.
                    static_cast<void>(out[Int{1}][Int{10}].remove(Int{1}));
                    static_cast<void>(out[Int{1}][Int{10}].add(Int{99}));
                    static_cast<void>(out[Int{1}].erase(Int{10}));
                    static_cast<void>(out.erase(Int{1}));
                }
                return;
            case 3:
                static_cast<void>(out[Int{1}][Int{20}].add(Int{200}));
                return;
            default:
                return;
            }
        }
    };

    struct EmitPeerKeyAfterInnerErase
    {
        static constexpr auto name = "emit_peer_key_after_inner_erase";

        static void eval(In<"book", NestedSwitchSetDict, InputActivity::Active, InputValidity::Unchecked> /*book*/,
                         In<"step", TS<Int>> step, GlobalStateView gs, Out<TS<Int>> out)
        {
            if (step.value() == 2 && !gs.contains("nested_inner_erase_paused_once"))
            {
                gs.set("nested_inner_erase_paused_once", Value{true});
                out.set(Int{1});
            }
        }
    };

    struct NestedInnerEraseWithdrawalBranch
    {
        static Port<NestedSwitchSetDict> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto book = wire<WriteAndEraseInnerAndOuterSetInWithdrawalCycle>(w, step);
            auto peer_key = wire<EmitPeerKeyAfterInnerErase>(w, book, step);
            auto peer = stdlib::mesh_ref<TS<Bool>>(w, peer_key);
            wire<stdlib::null_sink>(w, peer);
            return book;
        }
    };

    struct CompareNestedInnerEraseWithdrawalCheckpoint
    {
        static constexpr auto name = "compare_nested_inner_erase_withdrawal_checkpoint";

        static void eval(In<"live", NestedSwitchSetDict, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"step", TS<Int>> step, GlobalStateView gs, Out<TS<Bool>> out)
        {
            const auto now = step.evaluation_time();
            if (step.value() == 2)
            {
                REQUIRE_FALSE(live.valid());
                const auto source = live.base().bound_output();
                GraphCheckpointImage graph;
                NodeCheckpointImage node;
                node.id = "nested-inner-erase-dict";
                node.signature = "nested-set-dict";
                node.output = capture_ts_checkpoint(source.data_view());
                REQUIRE(node.output->payload.has_value());
                REQUIRE(node.output->last_modified_time == MIN_DT);
                REQUIRE(node.output->keys.size() == 2);
                graph.nodes.push_back(std::move(node));
                std::string bytes;
                encode_graph_checkpoint(graph, bytes, now);
                gs.set("nested_inner_erase_checkpoint_bytes", Value{Str{bytes}});
                return;
            }
            if (step.value() != 3) { return; }

            REQUIRE(live.valid());
            REQUIRE(gs.contains("nested_inner_erase_checkpoint_bytes"));
            const auto source = live.base().bound_output();
            const auto continuous_state = format_nested_set_dict_all_keys(source.data_view());
            const auto continuous_delta = capture_delta(live.base());

            auto seed_replica = [&](const TSDataView &data) {
                write_nested_set_entry_data(data, now - 3 * MIN_TD, Int{1}, Int{10}, {Int{1}, Int{2}});
                write_nested_set_entry_data(data, now - 2 * MIN_TD, Int{2}, Int{20}, {Int{20}});
            };

            TSOutput continuous_replica{source.schema()};
            seed_replica(continuous_replica.data_view());
            apply_delta(continuous_replica.view(now), continuous_delta.view());
            const auto continuous_replica_state = format_nested_set_dict_all_keys(continuous_replica.data_view());

            const auto saved = gs.get("nested_inner_erase_checkpoint_bytes").checked_as<Str>();
            const auto image = decode_graph_checkpoint(saved);

            // Case A: republish outer key 1 with ONLY inner key 20 -> inner key 10 must be dropped.
            TSOutput restored{source.schema()};
            auto restored_data = restored.data_view();
            restore_ts_checkpoint(restored_data, *image.nodes.front().output);
            CHECK_FALSE(restored_data.has_current_value());
            CHECK(restored_data.as_dict().size() == 0);

            write_nested_set_entry_data(restored_data, now, Int{1}, Int{20}, {Int{200}});
            const auto restored_state = format_nested_set_dict_all_keys(restored_data);

            TSInput restored_input{TSInputBuilderFactory::checked_builder_for(
                *source.schema(), TSEndpointSchema::peered(source.schema()))};
            restored_input.view(nullptr, now).bind_output(restored.view(now));
            const auto restored_delta = capture_delta(restored_input.view(nullptr, now));

            TSOutput restored_replica{source.schema()};
            seed_replica(restored_replica.data_view());
            apply_delta(restored_replica.view(now), restored_delta.view());
            const auto restored_replica_state = format_nested_set_dict_all_keys(restored_replica.data_view());

            const Str expected_state = "{1:{20:{200}}}";
            CHECK(continuous_state == expected_state);
            CHECK(restored_state == continuous_state);
            CHECK(continuous_replica_state == expected_state);
            CHECK(restored_replica_state == expected_state);
            CHECK(restored_delta.view().equals(continuous_delta.view()));

            // Case B: republish outer key 1 with inner key 10 ({99, 104}) and inner key 20 ({200}) ->
            // inner key 10's pre-withdrawal set {1, 2} must be replaced rather than merged.
            TSOutput restored_rewrite{source.schema()};
            auto restored_rewrite_data = restored_rewrite.data_view();
            restore_ts_checkpoint(restored_rewrite_data, *image.nodes.front().output);
            write_nested_set_entry_data(restored_rewrite_data, now, Int{1}, Int{10}, {Int{99}, Int{104}});
            write_nested_set_entry_data(restored_rewrite_data, now, Int{1}, Int{20}, {Int{200}});
            TSInput restored_rewrite_input{TSInputBuilderFactory::checked_builder_for(
                *source.schema(), TSEndpointSchema::peered(source.schema()))};
            restored_rewrite_input.view(nullptr, now).bind_output(restored_rewrite.view(now));
            const auto rewrite_delta = capture_delta(restored_rewrite_input.view(nullptr, now));
            TSOutput rewrite_replica{source.schema()};
            seed_replica(rewrite_replica.data_view());
            apply_delta(rewrite_replica.view(now), rewrite_delta.view());
            const auto rewrite_replica_state = format_nested_set_dict_all_keys(rewrite_replica.data_view());
            CHECK(rewrite_replica_state == "{1:{10:{99,104};20:{200}}}");

            out.set(continuous_state == expected_state &&
                    restored_state == continuous_state &&
                    continuous_replica_state == expected_state &&
                    restored_replica_state == expected_state &&
                    restored_delta.view().equals(continuous_delta.view()) &&
                    rewrite_replica_state == "{1:{10:{99,104};20:{200}}}");
        }
    };

    struct NestedInnerEraseCellZero
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto selected = compiled::switch_(
                w, reload_key.erased(), std::array{step.erased()},
                {{Value{Int{1}}, compile_subgraph<NestedInnerEraseWithdrawalBranch>(w)}},
                std::nullopt, /*reload_on_ticked=*/true);
            return wire<CompareNestedInnerEraseWithdrawalCheckpoint>(
                w, Port<void>{w, std::move(selected)}.as<NestedSwitchSetDict>(), step);
        }
    };

    struct NestedInnerEraseMeshCell
    {
        static constexpr auto name = "nested_inner_erase_mesh_cell";

        static Port<TS<Bool>> compose(Wiring &w, NamedPort<"key", TS<Int>> cell_key,
                                      Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto out = compiled::switch_(
                w, cell_key.erased(), std::array{reload_key.erased(), step.erased()},
                {{Value{Int{0}}, compile_subgraph<NestedInnerEraseCellZero>(w)},
                 {Value{Int{1}}, compile_subgraph<SameCycleSetPeerCell>(w)}});
            return Port<void>{w, std::move(out)}.as<TS<Bool>>();
        }
    };

    struct SwitchNestedInnerEraseCheckpoint
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TSS<Int>> keys, Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto meshed = wire<stdlib::mesh_>(
                              w, fn<NestedInnerEraseMeshCell>(), reload_key, step, arg<"__keys__">(keys))
                              .template as<TSD<Int, TS<Bool>>>();
            return wire<ReadSetMeshCellZeroResult>(w, meshed);
        }
    };

    struct MapWindowSamples
    {
        static void eval(In<"window", CountSwitchWindow> window, Out<TS<Str>> out)
        {
            out.set(window_samples(window));
        }
    };

    struct SwitchBookMapped
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> entry_key,
                                     Port<TS<Int>> sample, Port<TS<Int>> clock)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{entry_key.erased(), sample.erased()},
                {{Value{Int{1}}, compile_subgraph<MultiKeyBookBranch<0>>(w)},
                 {Value{Int{2}}, compile_subgraph<MultiKeyBookBranch<100>>(w)}});
            const auto live = Port<void>{w, std::move(selected)}.as<SwitchWindowDict>();
            const auto mapped = wire<stdlib::map_>(w, fn<MapWindowSamples>(), live).as<TSD<Int, TS<Str>>>();
            return wire<CompareMappedBook>(w, clock, mapped);
        }

        struct CompareMappedBook
        {
            static void eval(In<"clock", TS<Int>, InputActivity::Passive> clock,
                             In<"mapped", TSD<Int, TS<Str>>, InputActivity::Active, InputValidity::Unchecked> mapped,
                             Out<TS<Str>> out)
            {
                if (!clock.modified()) { return; }
                if (!mapped.valid()) { out.set("invalid"); return; }
                std::vector<Int> keys;
                for (const auto &key : mapped.keys()) { keys.push_back(key.checked_as<Int>()); }
                std::sort(keys.begin(), keys.end());
                Str result = "{";
                for (std::size_t i = 0; i < keys.size(); ++i)
                {
                    if (i != 0) { result += ';'; }
                    const auto child = mapped[keys[i]];
                    result += std::to_string(keys[i]) + ":" + (child.valid() ? child.value() : Str{"invalid"});
                }
                result += '}';
                out.set(result);
            }
        };
    };

    struct CheckpointWithdrawnDict
    {
        static void eval(In<"live", SwitchWindowDict, InputActivity::Active, InputValidity::Unchecked> live,
                         Out<TS<Bool>> out)
        {
            if (live.valid()) { return; }
            const auto now = live.evaluation_time();
            const auto source = live.base().bound_output();
            GraphCheckpointImage graph;
            NodeCheckpointImage node;
            node.id = "saved-dict";
            node.signature = "dict";
            node.output = capture_ts_checkpoint(source.data_view());
            REQUIRE(node.output->payload.has_value());
            graph.nodes.push_back(std::move(node));
            std::string bytes;
            encode_graph_checkpoint(graph, bytes, now);

            TSOutput restored{source.schema()};
            const auto image = decode_graph_checkpoint(bytes);
            auto restored_data = restored.data_view();
            restore_ts_checkpoint(restored_data, *image.nodes.front().output);
            CHECK_FALSE(restored_data.has_current_value());
            CHECK(restored_data.as_dict().size() == 0);

            const auto next = now + MIN_TD;
            {
                auto restored_dict = restored_data.as_dict();
                auto child = restored_dict.begin_mutation(next).at(Value{Int{1}}.view());
                child.as_window().begin_mutation(next).push(Value{Int{104}}.view());
            }

            TSInput restored_input{TSInputBuilderFactory::checked_builder_for(
                *source.schema(), TSEndpointSchema::peered(source.schema()))};
            restored_input.view(nullptr, next).bind_output(restored.view(next));
            const auto delta = capture_delta(restored_input.view(nullptr, next));

            TSOutput replica{source.schema()};
            auto replica_data = replica.data_view();
            {
                auto replica_dict = replica_data.as_dict();
                auto m0 = replica_dict.begin_mutation(now - 2 * MIN_TD);
                auto c1 = m0.at(Value{Int{1}}.view());
                c1.as_window().begin_mutation(now - 2 * MIN_TD).push(Value{Int{1}}.view());
                auto c2 = m0.at(Value{Int{2}}.view());
                c2.as_window().begin_mutation(now - 2 * MIN_TD).push(Value{Int{20}}.view());
                auto m1 = replica_dict.begin_mutation(now - MIN_TD);
                auto c1b = m1.at(Value{Int{1}}.view());
                c1b.as_window().begin_mutation(now - MIN_TD).push(Value{Int{2}}.view());
            }
            apply_delta(replica.view(next), delta.view());
            auto final_dict = replica_data.as_dict();
            const auto entry_1 = final_dict.contains(Value{Int{1}}.view())
                                     ? final_dict.at(Value{Int{1}}.view())
                                     : TSDataView{};
            const bool ok = final_dict.size() == 1 && !final_dict.contains(Value{Int{2}}.view()) &&
                            entry_1.valid() && entry_1.as_window().size() == 1 &&
                            entry_1.as_window().front().checked_as<Int>() == Int{104};
            out.set(ok);
        }
    };

    struct SwitchMultiKeyCheckpoint
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> entry_key, Port<TS<Int>> sample)
        {
            auto selected = compiled::switch_(w, branch.erased(), std::array{entry_key.erased(), sample.erased()},
                {{Value{Int{1}}, compile_subgraph<MultiKeyBookBranch<0>>(w)},
                 {Value{Int{2}}, compile_subgraph<MultiKeyBookBranch<100>>(w)}});
            return wire<CheckpointWithdrawnDict>(w, Port<void>{w, std::move(selected)}.as<SwitchWindowDict>());
        }
    };

    template <typename Dict>
    void write_same_cycle_entry(Out<Dict> &out, Int outer_key, Int sample)
    {
        if constexpr (std::is_same_v<Dict, SwitchWindowDict>)
        {
            out[outer_key].push(sample);
        }
        else
        {
            out[outer_key][outer_key * Int{10}].push(sample);
        }
    }

    template <typename Dict>
    void write_same_cycle_entry_data(const TSDataView &data, DateTime now, Int outer_key, Int sample)
    {
        auto outer = data.as_dict();
        auto slot = outer.begin_mutation(now).at(Value{outer_key}.view());
        if constexpr (std::is_same_v<Dict, SwitchWindowDict>)
        {
            slot.as_window().begin_mutation(now).push(Value{sample}.view());
        }
        else
        {
            auto inner = slot.as_dict();
            auto child = inner.begin_mutation(now).at(Value{outer_key * Int{10}}.view());
            child.as_window().begin_mutation(now).push(Value{sample}.view());
        }
    }

    template <typename Dict>
    Str format_same_cycle_dict(const TSDataView &data)
    {
        if (!data.has_current_value()) { return "invalid"; }
        auto outer = data.as_dict();
        std::vector<Int> keys;
        for (const auto &key : outer.keys()) { keys.push_back(key.checked_as<Int>()); }
        std::sort(keys.begin(), keys.end());
        Str out = "{";
        for (std::size_t i = 0; i < keys.size(); ++i)
        {
            if (i != 0) { out += ';'; }
            out += std::to_string(keys[i]) + ":";
            const auto child = outer.at(Value{keys[i]}.view());
            if constexpr (std::is_same_v<Dict, SwitchWindowDict>)
            {
                const auto win = child.as_window();
                out += "[";
                for (std::size_t j = 0; j < win.size(); ++j)
                {
                    if (j != 0) { out += ','; }
                    out += std::to_string(win.at(j).checked_as<Int>());
                }
                out += "]";
            }
            else
            {
                out += format_same_cycle_dict<SwitchWindowDict>(child);
            }
        }
        out += "}";
        return out;
    }

    template <typename Dict>
    void seed_same_cycle_replica(const TSDataView &replica_data, DateTime t0, DateTime t1)
    {
        write_same_cycle_entry_data<Dict>(replica_data, t0, Int{1}, Int{1});
        write_same_cycle_entry_data<Dict>(replica_data, t1, Int{1}, Int{2});
        write_same_cycle_entry_data<Dict>(replica_data, t1, Int{2}, Int{20});
    }

    template <typename Dict>
    bool delta_carries_window_replacement(const Value &delta, Int outer_key)
    {
        const auto fields = delta.view().as_bundle();
        const auto modified = fields.at("modified").as_map();
        const auto entry = modified.at(Value{outer_key}.view());
        if constexpr (std::is_same_v<Dict, SwitchWindowDict>)
        {
            return entry.as_bundle().at("replacement").has_value();
        }
        else
        {
            const auto inner_modified = entry.as_bundle().at("modified").as_map();
            const auto inner_entry = inner_modified.at(Value{outer_key * Int{10}}.view());
            return inner_entry.as_bundle().at("replacement").has_value();
        }
    }

    template <typename Dict>
    struct WriteAndEraseInWithdrawalCycle
    {
        static constexpr auto name = "write_and_erase_in_withdrawal_cycle";

        static void eval(In<"step", TS<Int>> step, GlobalStateView gs, Out<Dict> out)
        {
            switch (step.value())
            {
            case 0:
                write_same_cycle_entry(out, Int{1}, Int{1});
                return;
            case 1:
                write_same_cycle_entry(out, Int{1}, Int{2});
                write_same_cycle_entry(out, Int{2}, Int{20});
                return;
            case 2:
                if (!gs.contains("same_cycle_pass1_done"))
                {
                    gs.set("same_cycle_pass1_done", Value{true});
                    // Publish and immediately remove key 1 in the withdrawal cycle
                    // before the switch reloads and withdraws the dictionary.
                    write_same_cycle_entry(out, Int{1}, Int{99});
                    static_cast<void>(out.erase(Int{1}));
                }
                return;
            case 3:
                write_same_cycle_entry(out, Int{1}, Int{104});
                return;
            default:
                return;
            }
        }
    };

    template <typename Dict>
    struct EmitPeerKeyAfterRemoval
    {
        static constexpr auto name = "emit_peer_key_after_removal";

        static void eval(In<"book", Dict, InputActivity::Active, InputValidity::Unchecked> /*book*/,
                         In<"step", TS<Int>> step, GlobalStateView gs, Out<TS<Int>> out)
        {
            if (step.value() == 2 && !gs.contains("same_cycle_paused_once"))
            {
                gs.set("same_cycle_paused_once", Value{true});
                out.set(Int{1});
            }
        }
    };

    template <typename Dict>
    struct SameCycleWithdrawalBranch
    {
        static Port<Dict> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto book = wire<WriteAndEraseInWithdrawalCycle<Dict>>(w, step);
            auto peer_key = wire<EmitPeerKeyAfterRemoval<Dict>>(w, book, step);
            auto peer = stdlib::mesh_ref<TS<Bool>>(w, peer_key);
            wire<stdlib::null_sink>(w, peer);
            return book;
        }
    };

    template <typename Dict>
    struct CompareSameCycleWithdrawalCheckpoint
    {
        static constexpr auto name = "compare_same_cycle_withdrawal_checkpoint";

        static void eval(In<"live", Dict, InputActivity::Active, InputValidity::Unchecked> live,
                         In<"step", TS<Int>> step, GlobalStateView gs, Out<TS<Bool>> out)
        {
            const auto now = step.evaluation_time();
            if (step.value() == 2)
            {
                REQUIRE_FALSE(live.valid());
                const auto source = live.base().bound_output();
                GraphCheckpointImage graph;
                NodeCheckpointImage node;
                node.id = "same-cycle-dict";
                node.signature = "dict";
                node.output = capture_ts_checkpoint(source.data_view());
                REQUIRE(node.output->payload.has_value());
                REQUIRE(node.output->last_modified_time == MIN_DT);
                REQUIRE(node.output->keys.size() == 2);
                graph.nodes.push_back(std::move(node));
                std::string bytes;
                encode_graph_checkpoint(graph, bytes, now);
                gs.set("same_cycle_checkpoint_bytes", Value{Str{bytes}});
                return;
            }
            if (step.value() != 3) { return; }

            REQUIRE(live.valid());
            REQUIRE(gs.contains("same_cycle_checkpoint_bytes"));
            const auto source = live.base().bound_output();
            const auto continuous_history = format_same_cycle_dict<Dict>(source.data_view());
            const auto continuous_delta = capture_delta(live.base());

            TSOutput continuous_replica{source.schema()};
            seed_same_cycle_replica<Dict>(continuous_replica.data_view(), now - 3 * MIN_TD, now - 2 * MIN_TD);
            apply_delta(continuous_replica.view(now), continuous_delta.view());
            const auto continuous_replica_state = format_same_cycle_dict<Dict>(continuous_replica.data_view());

            const auto saved = gs.get("same_cycle_checkpoint_bytes").checked_as<Str>();
            const auto image = decode_graph_checkpoint(saved);
            TSOutput restored{source.schema()};
            auto restored_data = restored.data_view();
            restore_ts_checkpoint(restored_data, *image.nodes.front().output);
            CHECK_FALSE(restored_data.has_current_value());
            CHECK(restored_data.as_dict().size() == 0);

            write_same_cycle_entry_data<Dict>(restored_data, now, Int{1}, Int{104});
            const auto restored_history = format_same_cycle_dict<Dict>(restored_data);

            TSInput restored_input{TSInputBuilderFactory::checked_builder_for(
                *source.schema(), TSEndpointSchema::peered(source.schema()))};
            restored_input.view(nullptr, now).bind_output(restored.view(now));
            const auto restored_delta = capture_delta(restored_input.view(nullptr, now));

            TSOutput restored_replica{source.schema()};
            seed_same_cycle_replica<Dict>(restored_replica.data_view(), now - 3 * MIN_TD, now - 2 * MIN_TD);
            apply_delta(restored_replica.view(now), restored_delta.view());
            const auto restored_replica_state = format_same_cycle_dict<Dict>(restored_replica.data_view());

            const Str expected_state =
                std::is_same_v<Dict, SwitchWindowDict> ? Str{"{1:[104]}"} : Str{"{1:{10:[104]}}"};
            CHECK(continuous_history == expected_state);
            CHECK(restored_history == continuous_history);
            CHECK(delta_carries_window_replacement<Dict>(continuous_delta, Int{1}));
            CHECK(delta_carries_window_replacement<Dict>(restored_delta, Int{1}));
            CHECK(continuous_delta.view().as_bundle().at("removed").as_set().contains(Value{Int{2}}.view()));
            CHECK(restored_delta.view().equals(continuous_delta.view()));
            CHECK(continuous_replica_state == expected_state);
            CHECK(restored_replica_state == continuous_replica_state);

            const bool ok = restored_history == continuous_history &&
                            restored_delta.view().equals(continuous_delta.view()) &&
                            restored_replica_state == expected_state &&
                            delta_carries_window_replacement<Dict>(restored_delta, Int{1});
            out.set(ok);
        }
    };

    template <typename Dict>
    struct SameCycleCellZero
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto selected = compiled::switch_(
                w, reload_key.erased(), std::array{step.erased()},
                {{Value{Int{1}}, compile_subgraph<SameCycleWithdrawalBranch<Dict>>(w)}},
                std::nullopt, /*reload_on_ticked=*/true);
            return wire<CompareSameCycleWithdrawalCheckpoint<Dict>>(
                w, Port<void>{w, std::move(selected)}.as<Dict>(), step);
        }
    };

    struct SameCyclePeerCell
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> /*reload_key*/, Port<TS<Int>> /*step*/)
        {
            return wire<stdlib::const_, TS<Bool>>(w, true);
        }
    };

    template <typename Dict>
    struct SameCycleMeshCell
    {
        static constexpr auto name = "same_cycle_mesh_cell";

        static Port<TS<Bool>> compose(Wiring &w, NamedPort<"key", TS<Int>> cell_key,
                                      Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto out = compiled::switch_(
                w, cell_key.erased(), std::array{reload_key.erased(), step.erased()},
                {{Value{Int{0}}, compile_subgraph<SameCycleCellZero<Dict>>(w)},
                 {Value{Int{1}}, compile_subgraph<SameCyclePeerCell>(w)}});
            return Port<void>{w, std::move(out)}.as<TS<Bool>>();
        }
    };

    struct ReadMeshCellZeroResult
    {
        static constexpr auto name = "read_mesh_cell_zero_result";

        static void eval(In<"cells", TSD<Int, TS<Bool>>> cells, Out<TS<Bool>> out)
        {
            if (cells.contains(Int{0}) && cells[Int{0}].valid() && cells[Int{0}].modified())
            {
                out.set(cells[Int{0}].value());
            }
        }
    };

    template <typename Dict>
    struct SwitchSameCycleRemovalCheckpoint
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TSS<Int>> keys, Port<TS<Int>> reload_key, Port<TS<Int>> step)
        {
            auto meshed = wire<stdlib::mesh_>(
                              w, fn<SameCycleMeshCell<Dict>>(), reload_key, step, arg<"__keys__">(keys))
                              .template as<TSD<Int, TS<Bool>>>();
            return wire<ReadMeshCellZeroResult>(w, meshed);
        }
    };

    struct CheckpointWithdrawnWindow
    {
        static void eval(In<"live", CountSwitchWindow, InputActivity::Active, InputValidity::Unchecked> live,
                         Out<TS<Bool>> out)
        {
            if (live.valid()) { return; }
            const auto now = live.evaluation_time();
            const auto source = live.base().bound_output();
            GraphCheckpointImage graph;
            NodeCheckpointImage node;
            node.id = "saved-window";
            node.signature = "window";
            node.output = capture_ts_checkpoint(source.data_view());
            graph.nodes.push_back(std::move(node));
            std::string bytes;
            encode_graph_checkpoint(graph, bytes, now);

            TSOutput restored{source.schema()};
            const auto image = decode_graph_checkpoint(bytes);
            auto restored_data = restored.data_view();
            restore_ts_checkpoint(restored_data, *image.nodes.front().output);
            const auto next = now + MIN_TD;
            auto restored_window = restored_data.as_window();
            restored_window.begin_mutation(next).push(Value{Int{104}}.view());

            TSOutput replica{source.schema()};
            auto replica_data = replica.data_view();
            auto replica_window = replica_data.as_window();
            replica_window.begin_mutation(now - 2 * MIN_TD).push(Value{Int{1}}.view());
            replica_window.begin_mutation(now - MIN_TD).push(Value{Int{2}}.view());
            apply_delta(replica.view(next), capture_window_delta(restored_window, next).view());
            out.set(replica_window.size() == 1 && replica_window.front().checked_as<Int>() == Int{104});
        }
    };

    struct ReadFirstSwitchDelta
    {
        static void eval(In<"live", CountSwitchWindow> live, Out<TS<Bool>> out)
        {
            const auto delta = capture_delta(live.base());
            const auto fields = delta.view().as_bundle();
            out.set(!fields.at("replacement").has_value() && fields.at("added").as_indexed_view().size() == 1);
        }
    };

    template <typename Reader>
    struct CompiledSwitchWindowDelta
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> sample)
        {
            return wire<Reader>(w, select_switch_window<CountSwitchWindow>(w, key, sample));
        }
    };

    struct PassiveEcho
    {
        static constexpr auto name = "passive_echo";

        static void eval(In<"ts", TS<Int>, InputActivity::Passive> ts, Out<TS<Int>> out)
        {
            out.set(ts.value());
        }
    };

    inline std::vector<Str> switch_sink_values;

    struct SwitchSinkBranch
    {
        static constexpr auto name = "switch_sink_branch";

        static void eval(In<"key", TS<Str>> key)
        {
            switch_sink_values.push_back(key.value());
        }
    };

    struct KeySinkGraph
    {
        static void compose(Wiring &w, Port<TS<Str>> key) { wire<SwitchSinkBranch>(w, key); }
    };

    struct CompiledSinkSwitch
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> key)
        {
            compiled::switch_sink_(w, key, {}, {{Value{Str{"one"}}, compile_subgraph<KeySinkGraph>(w), true}},
                         SwitchBranchGraph{{}, compile_subgraph<KeySinkGraph>(w), true});
            return key;
        }
    };

    struct SwitchSinkGraph
    {
        static constexpr auto name = "switch_sink_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> key)
        {
            wire<stdlib::switch_sink_>(
                w, key,
                stdlib::switch_cases({{Value{Str{"one"}}, fn<SwitchSinkBranch>()},
                                      {Value{Str{"two"}}, fn<SwitchSinkBranch>()}}));
            return key;
        }
    };

    using SwitchSignalBundle = UnNamedTSB<Field<"p1", TS<Int>>, Field<"p2", TS<Str>>>;
    using SwitchIntList = TSL<TS<Int>, 2>;
    using CovariantDetail = switch_repro::CovariantDetail;
    using CovariantDetailMultiple = switch_repro::CovariantDetailMultiple;
    using CovariantResult = UnNamedTSB<Field<"detail", TS<CovariantDetail>>>;

    struct CovariantResultBranch
    {
        static constexpr auto name = "covariant_result_branch";

        static Port<CovariantResult> compose(Wiring &, Port<CovariantResult> result)
        {
            return result;
        }
    };

    struct CovariantFieldSwitchGraph
    {
        static constexpr auto name = "covariant_field_switch_graph";

        static Port<CovariantResult> compose(
            Wiring &w, Port<TS<Bool>> key, Port<TS<CovariantDetailMultiple>> detail)
        {
            auto result = stdlib::to_tsb<CovariantResult>(w, detail);
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases(
                           {{Value{Bool{true}}, fn<CovariantResultBranch>()},
                            {Value{Bool{false}}, fn<CovariantResultBranch>()}}),
                       result)
                .as<CovariantResult>();
        }
    };

    struct PeeredBundleBranch
    {
        static constexpr auto name = "peered_bundle_branch";

        static void eval(In<"p1", TS<Int>, InputValidity::Unchecked> p1,
                         In<"p2", TS<Str>, InputValidity::Unchecked> p2,
                         Out<SwitchSignalBundle> out)
        {
            if (p1.valid()) { out.field<"p1">().set(p1.value()); }
            if (p2.valid()) { out.field<"p2">().set(p2.value()); }
        }
    };

    struct StructuralBundleBranch
    {
        static constexpr auto name = "structural_bundle_branch";

        static Port<SwitchSignalBundle> compose(Wiring &w, Port<TS<Int>> p1, Port<TS<Str>> p2)
        {
            auto structural = stdlib::to_tsb<SwitchSignalBundle>(w, p1, p2);
            return wire<stdlib::pass_through_node>(w, structural).as<SwitchSignalBundle>();
        }
    };

    struct DirectBundleBranch
    {
        static constexpr auto name = "direct_bundle_branch";

        static Port<SwitchSignalBundle> compose(Wiring &, Port<SwitchSignalBundle> bundle)
        {
            return bundle;
        }
    };

    struct StructuralBundleReference
    {
        static Port<SwitchSignalBundle> compose(Wiring &, Port<REF<SwitchSignalBundle>> bundle)
        {
            return bundle.as<SwitchSignalBundle>();
        }
    };

    struct RefBundlePassThrough
    {
        static constexpr auto name = "ref_bundle_pass_through";

        static void eval(In<"bundle", SwitchSignalBundle> bundle,
                         Out<REF<SwitchSignalBundle>> out)
        {
            out.set(bundle.base().reference());
        }
    };

    struct ForwardingBundleNodeTag
    {
    };

    [[nodiscard]] NodeBuilder forwarding_bundle_node_builder()
    {
        const auto *bundle = ts_type<SwitchSignalBundle>();
        const auto *p1 = ts_type<TS<Int>>();
        const auto *p2 = ts_type<TS<Str>>();
        const auto *input = TypeRegistry::instance().un_named_tsb(
            {{"p1", p1}, {"p2", p2}});

        NodeTypeMetaData meta;
        meta.display_name = "forwarding_bundle_node";
        meta.input_schema = input;
        meta.output_schema = bundle;
        meta.output_endpoint_schema = forwarding_output_endpoint_schema(bundle);

        NodeCallbacks callbacks;
        callbacks.evaluate = [](const NodeView &view, DateTime evaluation_time) {
            auto input = view.input(evaluation_time);
            auto inputs = input.as_bundle();
            auto output = view.output(evaluation_time);
            bind_forwarding_output_to_source(
                output.indexed_child_at(0), inputs[0].bound_output());
            bind_forwarding_output_to_source(
                output.indexed_child_at(1), inputs[1].bound_output());
        };
        return NodeBuilder::native(
            std::move(meta), std::move(callbacks),
            TSEndpointSchema::non_peered(
                input, {TSEndpointSchema::peered(p1),
                        TSEndpointSchema::peered(p2)}));
    }

    struct ForwardingBundleBranch
    {
        static constexpr auto name = "forwarding_bundle_branch";

        static Port<SwitchSignalBundle> compose(Wiring &w,
                                                Port<TS<Int>> p1,
                                                Port<TS<Str>> p2)
        {
            const std::array<WiringPortRef, 2> inputs{p1.erased(), p2.erased()};
            auto output = w.add_node(
                std::type_index(typeid(ForwardingBundleNodeTag)),
                forwarding_bundle_node_builder(), inputs, Value{});
            return Port<SwitchSignalBundle>{w, std::move(output)};
        }
    };

    struct ReferencedBundleBranch
    {
        static constexpr auto name = "referenced_bundle_branch";

        static Port<REF<SwitchSignalBundle>> compose(Wiring &w,
                                                     Port<TS<Int>> p1,
                                                     Port<TS<Str>> p2)
        {
            return wire<RefBundlePassThrough>(
                w, stdlib::to_tsb<SwitchSignalBundle>(w, p1, p2));
        }
    };

    struct ForwardingBundleInRefSwitchGraph
    {
        static constexpr auto name = "forwarding_bundle_in_ref_switch_graph";

        static Port<SwitchSignalBundle> compose(Wiring &w,
                                                Port<TS<Bool>> reference,
                                                Port<TS<Int>> p1,
                                                Port<TS<Str>> p2)
        {
            return wire<stdlib::switch_, REF<SwitchSignalBundle>>(
                       w, reference,
                       stdlib::switch_cases(
                           {{Value{false}, fn<ForwardingBundleBranch>()},
                            {Value{true}, fn<ReferencedBundleBranch>()}}),
                       p1, p2)
                .as<SwitchSignalBundle>();
        }
    };

    struct ConstantBundleBranch
    {
        static constexpr auto name = "constant_bundle_branch";

        static Port<SwitchSignalBundle> compose(Wiring &w, Port<SwitchSignalBundle>)
        {
            auto p1 = wire<stdlib::const_, TS<Int>>(w, Int{1});
            auto p2 = wire<stdlib::const_, TS<Str>>(w, Str{"fixed"});
            auto bundle = stdlib::to_tsb<SwitchSignalBundle>(w, p1, p2);
            return wire<StructuralBundleReference>(w, bundle);
        }
    };

    struct DirectListBranch
    {
        static constexpr auto name = "direct_list_branch";

        static Port<SwitchIntList> compose(Wiring &, Port<SwitchIntList> list)
        {
            return list;
        }
    };

    struct StructuralListReference
    {
        static Port<SwitchIntList> compose(Wiring &, Port<REF<SwitchIntList>> list)
        {
            return list.as<SwitchIntList>();
        }
    };

    struct ConstantListBranch
    {
        static constexpr auto name = "constant_list_branch";

        static Port<SwitchIntList> compose(Wiring &w, Port<SwitchIntList>)
        {
            auto first = wire<stdlib::const_, TS<Int>>(w, Int{1});
            auto second = wire<stdlib::const_, TS<Int>>(w, Int{2});
            auto list = stdlib::to_tsl<SwitchIntList>(w, first, second).as<SwitchIntList>();
            return wire<StructuralListReference>(w, list);
        }
    };

    struct SignalTick
    {
        static constexpr auto name = "signal_tick";

        static void eval(In<"signal", SIGNAL>, Out<TS<Bool>> out)
        {
            out.set(true);
        }
    };

    struct SwitchBundleSignalGraph
    {
        static constexpr auto name = "switch_bundle_signal_graph";

        static Port<TS<Bool>> compose(Wiring &w,
                                      Port<TS<Bool>> structural,
                                      Port<TS<Int>> p1,
                                      Port<TS<Str>> p2)
        {
            auto bundle = wire<stdlib::switch_>(
                w, structural,
                stdlib::switch_cases({{Value{false}, fn<PeeredBundleBranch>()},
                                      {Value{true}, fn<StructuralBundleBranch>()}}),
                p1, p2);
            return wire<SignalTick>(w, bundle);
        }
    };

    struct SwitchBundleValueGraph
    {
        static constexpr auto name = "switch_bundle_value_graph";

        static Port<SwitchSignalBundle> compose(Wiring &w,
                                                Port<TS<Bool>> direct,
                                                Port<TS<Int>> p1,
                                                Port<TS<Str>> p2)
        {
            auto bundle = stdlib::to_tsb<SwitchSignalBundle>(w, p1, p2);
            return wire<stdlib::switch_>(
                       w, direct,
                       stdlib::switch_cases({{Value{false}, fn<ConstantBundleBranch>()},
                                             {Value{true}, fn<DirectBundleBranch>()}}),
                       bundle)
                .as<SwitchSignalBundle>();
        }
    };

    struct SwitchListValueGraph
    {
        static constexpr auto name = "switch_list_value_graph";

        static Port<SwitchIntList> compose(Wiring &w,
                                          Port<TS<Bool>> direct,
                                          Port<TS<Int>> first,
                                          Port<TS<Int>> second)
        {
            auto list = stdlib::to_tsl<SwitchIntList>(w, first, second);
            return wire<stdlib::switch_>(
                       w, direct,
                       stdlib::switch_cases({{Value{false}, fn<ConstantListBranch>()},
                                             {Value{true}, fn<DirectListBranch>()}}),
                       list)
                .as<SwitchIntList>();
        }
    };

    /** Selects between a switch whose only branch returns its input
        unchanged and that same input. The switch publishes the input's own
        reference, so re-selecting between the two is the same reference and
        ``if_then_else`` publishes nothing (hgraph: a switch_ output is always
        a reference to what the branch returned). */
    struct PassThroughReselectGraph
    {
        static constexpr auto name = "pass_through_reselect_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> through_switch, Port<TS<Int>> ts)
        {
            auto switched = wire<stdlib::switch_>(
                w, wire<stdlib::const_, TS<Str>>(w, Str{"id"}),
                stdlib::switch_cases({{Value{Str{"id"}}, fn<PassThrough>()}}), ts);
            return wire<stdlib::if_then_else>(w, through_switch, switched, ts).as<TS<Int>>();
        }
    };

    /** The structural form: the branch returns a composed bundle unchanged,
        so the switch publishes a composite reference over the upstream
        fields, equal to the bundle's own reference. */
    struct BundlePassThroughReselectGraph
    {
        static constexpr auto name = "bundle_pass_through_reselect_graph";

        static Port<SwitchSignalBundle> compose(Wiring &w,
                                                Port<TS<Bool>> through_switch,
                                                Port<TS<Int>> p1,
                                                Port<TS<Str>> p2)
        {
            auto bundle = stdlib::to_tsb<SwitchSignalBundle>(w, p1, p2);
            auto switched = wire<stdlib::switch_>(
                w, wire<stdlib::const_, TS<Str>>(w, Str{"id"}),
                stdlib::switch_cases({{Value{Str{"id"}}, fn<DirectBundleBranch>()}}), bundle);
            return wire<stdlib::if_then_else>(w, through_switch, switched, bundle)
                .as<SwitchSignalBundle>();
        }
    };

    struct SwitchStorageRecorderTag
    {
    };

    void wire_switch_storage_recorder(Wiring &w,
                                      const WiringPortRef &switch_output,
                                      const WiringPortRef &key,
                                      std::vector<std::size_t> &stored_counts,
                                      std::vector<std::uintptr_t> &active_addresses,
                                      std::vector<NestedLifecycleSnapshot> *lifecycle = nullptr,
                                      std::vector<bool> *in_place = nullptr)
    {
        const auto *input_schema = TypeRegistry::instance().un_named_tsb(
            {{"switch", switch_output.schema}, {"key", key.schema}});
        std::vector<TSEndpointSchema> endpoints{
            TSEndpointSchema::peered(switch_output.schema),
            TSEndpointSchema::peered(key.schema),
        };

        NodeTypeMetaData meta;
        meta.display_name = "switch_storage_recorder";
        meta.input_schema = input_schema;
        meta.node_kind    = NodeKind::Sink;
        meta.valid_inputs = std::vector<std::size_t>{};

        NodeCallbacks callbacks;
        callbacks.evaluate = [&stored_counts, &active_addresses, lifecycle, in_place](const NodeView &view, DateTime) {
            auto graph = view.graph();
            for (std::size_t i = 0; i < graph.node_count(); ++i)
            {
                auto node = graph.node_at(i);
                if (node.is<SwitchNodeView>())
                {
                    auto switch_view = node.as<SwitchNodeView>();
                    stored_counts.push_back(switch_view.stored_graph_count());
                    active_addresses.push_back(reinterpret_cast<std::uintptr_t>(
                        switch_view.active_graph_value().view().data()));
                    if (lifecycle != nullptr)
                    {
                        lifecycle->push_back(NestedLifecycleCounters::snapshot());
                    }
                    if (in_place != nullptr)
                    {
                        in_place->push_back(switch_view.child_graphs_use_in_place_storage());
                        // Memory outside the fixed slots is reported as the node's own.
                        const auto metrics = node.storage_metrics();
                        CHECK(metrics.nested_graph_blocks ==
                              (in_place->back() ? std::size_t{0} : switch_view.stored_graph_count()));
                    }
                    return;
                }
            }
            throw std::logic_error("switch_storage_recorder could not find a switch node");
        };

        NodeBuilder builder = NodeBuilder::native(
            std::move(meta), std::move(callbacks),
            TSEndpointSchema::non_peered(input_schema, std::move(endpoints)));
        const std::array<WiringPortRef, 2> inputs{switch_output, key};
        static_cast<void>(w.add_node(std::type_index(typeid(SwitchStorageRecorderTag)),
                                     std::move(builder), inputs, Value{}));
    }

    using RetiredKeyDict = TSD<Str, TS<Int>>;

    /** Branches for the stale-tombstone case (issue #814): both produce the
        same TSD, one directly and one through a map_, so a branch change is a
        sampled structural rebind of a keyed output. */
    struct RetiredKeyDirect
    {
        static constexpr auto name = "retired_key_direct";

        static Port<RetiredKeyDict> compose(Wiring &w, Port<TS<Int>> value, Port<TS<Str>> key)
        {
            return wire<stdlib::convert, RetiredKeyDict>(w, key, value).as<RetiredKeyDict>();
        }
    };

    struct RetiredKeyIdentity
    {
        static constexpr auto name = "retired_key_identity";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> a) { return a; }
    };

    struct RetiredKeyProjected
    {
        static constexpr auto name = "retired_key_projected";

        static Port<RetiredKeyDict> compose(Wiring &w, Port<TS<Int>> value, Port<TS<Str>> key)
        {
            auto direct = wire<stdlib::convert, RetiredKeyDict>(w, key, value).as<RetiredKeyDict>();
            return wire<stdlib::map_>(w, fn<RetiredKeyIdentity>(), direct).as<RetiredKeyDict>();
        }
    };

    struct RetiredKeySwitchGraph
    {
        static constexpr auto name = "retired_key_switch_graph";

        static Port<RetiredKeyDict> compose(Wiring &w, Port<TS<Str>> selector, Port<TS<Int>> value,
                                            Port<TS<Str>> key)
        {
            return wire<stdlib::switch_>(
                       w, selector,
                       stdlib::switch_cases({{Value{Str{"direct"}}, fn<RetiredKeyDirect>()},
                                             {Value{Str{"projected"}}, fn<RetiredKeyProjected>()}}),
                       value, key)
                .as<RetiredKeyDict>();
        }
    };

    using Issue38Dict = TSD<Str, TS<Int>>;
    using Issue38Position =
        TSB<"Issue38Position", Field<"units", Issue38Dict>, Field<"unit_values", Issue38Dict>>;

    struct Issue38SelectPrice
    {
        static constexpr auto name = "issue_38_select_price";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>>, Port<TS<Int>> price)
        {
            return price;
        }
    };

    struct Issue38UpdatePosition
    {
        static constexpr auto name = "issue_38_update_position";

        static Port<Issue38Position> compose(Wiring &w, Port<Issue38Position>, Port<Issue38Dict> prices)
        {
            auto units = wire<stdlib::const_, Issue38Dict>(
                w, stdlib::make_map<Str, Int>({{Str{"next"}, Int{1}}}));
            auto unit_values = wire<stdlib::map_>(w, fn<Issue38SelectPrice>(), units, prices).as<Issue38Dict>();
            auto position = stdlib::to_tsb<Issue38Position>(w, units, unit_values);
            return wire<stdlib::pass_through_node>(w, position).as<Issue38Position>();
        }
    };

    struct Issue38KeepPosition
    {
        static constexpr auto name = "issue_38_keep_position";

        static Port<Issue38Position> compose(Wiring &w, Port<Issue38Position> current, Port<Issue38Dict>)
        {
            auto deduplicated = wire<stdlib::dedup>(w, current).as<Issue38Position>();
            return wire<stdlib::pass_through_node>(w, deduplicated).as<Issue38Position>();
        }
    };

    struct Issue38FeedbackGraph
    {
        static constexpr auto name = "issue_38_feedback_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> roll, Port<Issue38Dict> prices,
                                     Port<TS<Int>> trigger)
        {
            auto position_feedback = stdlib::feedback<Issue38Position>(w);
            auto lagged = wire<stdlib::lag>(w, position_feedback(), Int{1}, trigger).as<Issue38Position>();

            auto initial_units = wire<stdlib::const_, Issue38Dict>(
                w, stdlib::make_map<Str, Int>({{Str{"old"}, Int{1}}, {Str{"next"}, Int{1}}}));
            auto initial_values = wire<stdlib::const_, Issue38Dict>(
                w, stdlib::make_map<Str, Int>({{Str{"old"}, Int{10}}, {Str{"next"}, Int{10}}}));
            auto initial_position = stdlib::to_tsb<Issue38Position>(w, initial_units, initial_values);
            auto position = wire<stdlib::dedup>(
                                w, wire<stdlib::default_>(w, lagged, initial_position))
                                .as<Issue38Position>();

            auto output = wire<stdlib::switch_, Issue38Position>(
                              w, roll,
                              stdlib::switch_cases(
                                  {{Value{Bool{true}}, fn<Issue38UpdatePosition>()},
                                   {Value{Bool{false}}, fn<Issue38KeepPosition>()}}),
                              position, prices)
                              .as<Issue38Position>();
            position_feedback(wire<stdlib::dedup>(w, output).as<Issue38Position>());

            auto unit_values =
                wire<stdlib::getitem_>(w, position, Str{"unit_values"}).as<Issue38Dict>();
            auto next = wire<stdlib::getitem_>(w, unit_values, Str{"next"}).as<TS<Int>>();
            return wire<stdlib::sample>(w, trigger, next).as<TS<Int>>();
        }
    };

    template <Int Extra>
    struct AddConfigured
    {
        static void eval(In<"pulse", TS<Int>> pulse, Out<TS<Int>> out) { out.set(pulse.value() + Extra); }
    };

    struct ConfiguredChoice
    {
        static constexpr auto name = "configured_choice";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pulse)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            if (visits == 0) { return wire<AddConfigured<100>>(w, pulse); }
            return wire<AddConfigured<200>>(w, pulse);
        }
    };

    struct ReadVisitsBranch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>)
        {
            return wire<stdlib::const_, TS<Int>>(w, w.global_state().get_as<Int>("visits"));
        }
    };

    Port<TS<Int>> compose_configured_switch(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> pulse)
    {
        if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
        SwitchBranchGraph configured;
        configured.key = Value{Bool{true}};
        configured.boundary = boundary_of<ConfiguredChoice>();
        configured.compose = [](Wiring &live) { return compile_subgraph<ConfiguredChoice>(live); };
        configured.checkpoint_signature = "configured-choice-v1";
        std::vector<SwitchBranchGraph> branches;
        branches.push_back(std::move(configured));
        SwitchBranchGraph sampled;
        sampled.boundary = boundary_of<ReadVisitsBranch>();
        sampled.compose = [](Wiring &live) { return compile_subgraph<ReadVisitsBranch>(live); };
        sampled.checkpoint_signature = "read-visits-v1";
        return Port<void>{w, compiled::switch_(w, enabled.erased(), std::array{pulse.erased()}, std::move(branches),
            std::move(sampled))}.as<TS<Int>>();
    }

    struct ConfiguredSwitchGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> pulse)
        {
            return compose_configured_switch(w, enabled, pulse);
        }
    };

    struct ConfiguredSwitchStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> pulse)
        {
            return compose_configured_switch(w, enabled, pulse);
        }
    };

    struct ConfiguredSwitchComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> pulse)
        {
            return stdlib::component<ConfiguredSwitchStrategy>(w, "configured-switch", enabled, pulse);
        }
    };

    template <int Mode>
    struct AggregateReadChoice
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pulse)
        {
            const std::size_t entries = [&] {
                if constexpr (Mode == 0) { return w.global_state().size(); }
                else if constexpr (Mode == 1) { return w.global_state().as_value().view().as_map().size(); }
                else if constexpr (Mode == 2) { return w.global_state().is_prepared("visits") ? std::size_t{1} : std::size_t{0}; }
                else {
                    GlobalState empty;
                    w.global_state().copy_from(empty.view());
                    return w.global_state().size();
                }
            }();
            if (entries != 0) { return wire<AddConfigured<100>>(w, pulse); }
            return wire<AddConfigured<200>>(w, pulse);
        }
    };

    template <int Mode>
    struct AggregateReadSwitchGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> pulse)
        {
            w.global_state().set("visits", Value{Int{0}});
            SwitchBranchGraph branch;
            branch.key = Value{Bool{true}};
            branch.boundary = boundary_of<AggregateReadChoice<Mode>>();
            branch.compose = [](Wiring &live) { return compile_subgraph<AggregateReadChoice<Mode>>(live); };
            branch.checkpoint_signature = "aggregate-read-v1";
            std::vector<SwitchBranchGraph> branches;
            branches.push_back(std::move(branch));
            return Port<void>{w, compiled::switch_(w, enabled.erased(), std::array{pulse.erased()},
                std::move(branches))}.as<TS<Int>>();
        }
    };

    template <typename G>
    SwitchBranchGraph deferred_test_branch(Value key, std::string signature)
    {
        SwitchBranchGraph branch;
        branch.key = std::move(key);
        branch.boundary = boundary_of<G>();
        branch.compose = [](Wiring &live) { return compile_subgraph<G>(live); };
        branch.checkpoint_signature = std::move(signature);
        return branch;
    }

    template <Int Extra>
    struct AddConfiguredBranch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pulse)
        {
            return wire<AddConfigured<Extra>>(w, pulse);
        }
    };

    template <bool Deferred>
    struct RecoveryLocalStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key, Port<TS<Int>> pulse, Port<TS<Int>> other)
        {
            std::vector<SwitchBranchGraph> branches;
            if constexpr (Deferred) { branches.push_back(deferred_test_branch<AddConfiguredBranch<100>>(Value{Bool{true}}, "local-v1")); }
            else { branches.push_back({Value{Bool{true}}, compile_subgraph<AddConfiguredBranch<100>>(w)}); }
            auto selected = compiled::switch_(w, key.erased(), std::array{pulse.erased()}, std::move(branches));
            return wire<stdlib::add_>(w, Port<void>{w, std::move(selected)}.as<TS<Int>>(), other).as<TS<Int>>();
        }
    };

    template <bool Deferred>
    struct RecoveryLocalComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key, Port<TS<Int>> pulse, Port<TS<Int>> other)
        {
            return stdlib::component<RecoveryLocalStrategy<Deferred>>(w, "local-recovery", key, pulse, other);
        }
    };

    template <bool Deferred>
    struct RecoveryRefComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key)
        {
            std::vector<SwitchBranchGraph> branches{
                {Value{Str{"ref"}}, compile_subgraph<ConstOneRef>(w)}};
            if constexpr (Deferred) { branches.push_back(deferred_test_branch<ConstTwo>(Value{Str{"value"}}, "ref-value-v1")); }
            else { branches.push_back({Value{Str{"value"}}, compile_subgraph<ConstTwo>(w)}); }
            return Port<void>{w, compiled::switch_(w, key.erased(), {}, std::move(branches))}.as<TS<Int>>();
        }
    };

    template <bool Deferred>
    struct RecoveryRefRoot
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key)
        {
            return stdlib::component<RecoveryRefComponent<Deferred>>(w, "ref-recovery", key);
        }
    };

    using RecoveryDict = TSD<Str, TS<Int>>;

    struct MappedForwardingBranch
    {
        static Port<RecoveryDict> compose(Wiring &w, Port<RecoveryDict> values)
        {
            return wire<stdlib::map_>(w, fn<AddConfiguredBranch<0>>(), values).as<RecoveryDict>();
        }
    };

    struct ReadMappedPlusOther
    {
        static void eval(In<"values", RecoveryDict> values, In<"other", TS<Int>> other, Out<TS<Int>> out)
        {
            out.set(values.at(Str{"a"}).value() + other.value());
        }
    };

    template <bool Preserve>
    struct DeferredForwardingStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key, Port<RecoveryDict> values, Port<TS<Int>> other)
        {
            auto branch = deferred_test_branch<MappedForwardingBranch>(Value{Bool{true}}, "forwarding-v1");
            branch.boundary.preserve_terminal = Preserve;
            std::vector<SwitchBranchGraph> branches;
            branches.push_back(std::move(branch));
            auto selected = compiled::switch_(w, key.erased(), std::array{values.erased()}, std::move(branches));
            return wire<ReadMappedPlusOther>(w, Port<void>{w, std::move(selected)}.as<RecoveryDict>(), other);
        }
    };

    template <bool Preserve>
    struct DeferredForwardingComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key, Port<RecoveryDict> values, Port<TS<Int>> other)
        {
            return stdlib::component<DeferredForwardingStrategy<Preserve>>(w, "forwarding-recovery", key, values, other);
        }
    };

    struct RejectedForwardingStrategy
    {
        static Port<SwitchSignalBundle> compose(Wiring &w, Port<TS<Bool>> key,
                                                Port<TS<Int>> p1, Port<TS<Str>> p2)
        {
            auto branch = deferred_test_branch<ForwardingBundleBranch>(Value{Bool{true}}, "forwarding-rejection-v1");
            std::vector<SwitchBranchGraph> branches;
            branches.push_back(std::move(branch));
            return Port<void>{w, compiled::switch_(w, key.erased(),
                std::array{p1.erased(), p2.erased()}, std::move(branches))}.as<SwitchSignalBundle>();
        }
    };

    struct RejectedForwardingComponent
    {
        static Port<SwitchSignalBundle> compose(Wiring &w, Port<TS<Bool>> key,
                                                Port<TS<Int>> p1, Port<TS<Str>> p2)
        {
            return stdlib::component<RejectedForwardingStrategy>(w, "forwarding-rejection", key, p1, p2);
        }
    };

    struct PrecompiledPassThroughStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key, Port<TS<Int>> pulse, Port<TS<Int>> other)
        {
            std::vector<SwitchBranchGraph> branches{{Value{Bool{true}}, compile_subgraph<PassThrough>(w)}};
            auto selected = compiled::switch_(w, key.erased(), std::array{pulse.erased()}, std::move(branches));
            return wire<stdlib::add_>(w, Port<void>{w, std::move(selected)}.as<TS<Int>>(), other).as<TS<Int>>();
        }
    };

    struct PrecompiledPassThroughComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key, Port<TS<Int>> pulse, Port<TS<Int>> other)
        {
            return stdlib::component<PrecompiledPassThroughStrategy>(w, "pass-through-recovery", key, pulse, other);
        }
    };

    struct PreparedEntryChoice
    {
        static Port<TS<Int>> compose(Wiring &w)
        {
            w.prepare_global_entry("prep_key", value_type_for_wiring(scalar_descriptor<Int>::value_meta()));
            return wire<stdlib::const_, TS<Int>>(w, Int{7});
        }
    };

    struct PreparedEntryStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key)
        {
            std::vector<SwitchBranchGraph> branches;
            branches.push_back(deferred_test_branch<PreparedEntryChoice>(Value{Bool{true}}, "prepared-entry-v1"));
            return Port<void>{w, compiled::switch_(w, key.erased(), {}, std::move(branches))}.as<TS<Int>>();
        }
    };

    struct PreparedEntryComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key)
        {
            return stdlib::component<PreparedEntryStrategy>(w, "prepared-entry-recovery", key);
        }
    };

    CompiledSubGraph compose_checkpoint_a(Wiring &w) { return compile_subgraph<ConstOne>(w); }
    CompiledSubGraph compose_checkpoint_b(Wiring &w) { return compile_subgraph<ConstTwo>(w); }

    template <bool UseB>
    struct FunctionPointerStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key)
        {
            SwitchBranchGraph branch;
            branch.key = Value{Bool{true}};
            branch.boundary = boundary_of<ConstOne>();
            branch.compose = UseB ? &compose_checkpoint_b : &compose_checkpoint_a;
            branch.checkpoint_signature = UseB ? "function-b-v1" : "function-a-v1";
            std::vector<SwitchBranchGraph> branches;
            branches.push_back(std::move(branch));
            return Port<void>{w, compiled::switch_(w, key.erased(), {}, std::move(branches))}.as<TS<Int>>();
        }
    };

    template <bool UseB>
    struct FunctionPointerComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key)
        {
            return stdlib::component<FunctionPointerStrategy<UseB>>(w, "function-pointer-recovery", key);
        }
    };

    struct RefPassThroughBranch
    {
        static Port<REF<TS<Int>>> compose(Wiring &w, Port<TS<Int>> value) { return wire<RefPassThrough>(w, value); }
    };

    // A selector that loses its value (hgraph#2464): a negative key withdraws it.
    struct SelectorOrNone
    {
        static constexpr auto name = "selector_or_none";

        static void eval(In<"key", TS<Int>> key, Out<TS<Int>> out)
        {
            if (key.value() < 0) { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
            else { out.set(key.value()); }
        }
    };

    struct FirstInput
    {
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> first, Port<TS<Int>>) { return first; }
    };

    struct SecondInput
    {
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>>, Port<TS<Int>> second) { return second; }
    };

    using KeyedCount = TSB<"tests.switch::KeyedCount", Field<"count", TS<Int>>>;

    // CounterNode with a count that a checkpoint can hold.
    struct RecordableCounter
    {
        static constexpr auto name = "recordable_counter";
        static void eval(In<"ts", TS<Int>>, RecordableState<KeyedCount> state, Out<TS<Int>> out)
        {
            auto count = state.field<"count">();
            const Int next = (count.valid() ? count.value().checked_as<Int>() : Int{0}) + 1;
            count.set(next);
            out.set(next);
        }
    };

    struct CountFirst
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> first, Port<TS<Int>>)
        {
            return wire<RecordableCounter>(w, first);
        }
    };

    struct CountSecond
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>, Port<TS<Int>> second)
        {
            return wire<RecordableCounter>(w, second);
        }
    };

    /** Reference and Mixed give a RefCopy output, Forwarding a forwarding one;
        Local and Deferred give a value output. All but Reference count. */
    enum class LostKeyBranches { Reference, Mixed, Local, Deferred, Forwarding };

    template <LostKeyBranches Kind>
    WiringPortRef switch_with_lost_key(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> first, Port<TS<Int>> second)
    {
        std::vector<SwitchBranchGraph> branches;
        if constexpr (Kind == LostKeyBranches::Reference)
        {
            branches.push_back({Value{Int{1}}, compile_subgraph<FirstInput>(w)});
            branches.push_back({Value{Int{2}}, compile_subgraph<SecondInput>(w)});
        }
        else if constexpr (Kind == LostKeyBranches::Mixed)
        {
            branches.push_back({Value{Int{1}}, compile_subgraph<CountFirst>(w)});
            branches.push_back({Value{Int{2}}, compile_subgraph<SecondInput>(w)});
        }
        else if constexpr (Kind == LostKeyBranches::Local)
        {
            branches.push_back({Value{Int{1}}, compile_subgraph<CountFirst>(w)});
            branches.push_back({Value{Int{2}}, compile_subgraph<CountSecond>(w)});
        }
        else
        {
            branches.push_back(deferred_test_branch<CountFirst>(Value{Int{1}}, "count-first-v1"));
            branches.push_back(deferred_test_branch<CountSecond>(Value{Int{2}}, "count-second-v1"));
            for (auto &branch : branches) { branch.boundary.preserve_terminal = Kind == LostKeyBranches::Forwarding; }
        }
        return compiled::switch_(w, wire<SelectorOrNone>(w, key).erased(), std::array{first.erased(), second.erased()},
                                 std::move(branches));
    }

    /** Active on the result, so it also shows a wake that carries no tick. */
    struct WokenSwitchRead
    {
        static void eval(In<"selected", TS<Int>, InputValidity::Unchecked> selected, Out<TS<Str>> out)
        {
            if (!selected.valid()) { out.set(Str{selected.modified() ? "invalid modified" : "invalid"}); }
            else { out.set(std::to_string(selected.value()) + (selected.modified() ? " tick" : " held")); }
        }
    };

    template <LostKeyBranches Kind, bool Clocked>
    struct ReadSwitchWithLostKey
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> first, Port<TS<Int>> second,
                                     Port<TS<Int>> clock)
        {
            auto selected = Port<void>{w, switch_with_lost_key<Kind>(w, key, first, second)}.as<TS<Int>>();
            if constexpr (Clocked) { return wire<ClockedSwitchRead>(w, clock, selected); }
            else { return wire<WokenSwitchRead>(w, selected); }
        }
    };

    template <LostKeyBranches Kind, bool Clocked>
    struct RecoverSwitchWithLostKey
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> first, Port<TS<Int>> second,
                                     Port<TS<Int>> clock)
        {
            return stdlib::component<ReadSwitchWithLostKey<Kind, Clocked>>(w, "lost-key-recovery", key, first, second,
                                                                          clock);
        }
    };

    template <LostKeyBranches Kind> using ClockedLostKey = ReadSwitchWithLostKey<Kind, true>;
    template <LostKeyBranches Kind> using WokenLostKey = ReadSwitchWithLostKey<Kind, false>;

    struct WokenReferenceRead
    {
        static void eval(In<"selected", REF<TS<Int>>, InputValidity::Unchecked> selected, Out<TS<Bool>> out)
        {
            out.set(selected.valid() && !selected.value().is_empty());
        }
    };

    // The branch's own REF terminal publishes nothing until its input ticks.
    struct ReadReferenceWithLostKey
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value)
        {
            std::vector<SwitchBranchGraph> branches{{Value{Int{1}}, compile_subgraph<RefPassThroughBranch>(w)}};
            auto selected = compiled::switch_(w, wire<SelectorOrNone>(w, key).erased(), std::array{value.erased()},
                                              std::move(branches));
            return wire<WokenReferenceRead>(w, Port<void>{w, std::move(selected)}.as<REF<TS<Int>>>());
        }
    };

    struct MemberWithLostKey
    {
        static constexpr auto name = "member_with_lost_key";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value)
        {
            return Port<void>{w, switch_with_lost_key<LostKeyBranches::Local>(w, key, value, value)}.as<TS<Int>>();
        }
    };

    struct ReadMembersWithLostKey
    {
        static void eval(In<"clock", TS<Int>>,
                         In<"members", TSD<Str, TS<Int>>, InputActivity::Passive, InputValidity::Unchecked> members,
                         Out<TS<Str>> out)
        {
            const auto text = [&](const char *key) {
                const auto member = members.at(Str{key});
                return member.valid() ? std::to_string(member.value()) : std::string{"-"};
            };
            out.set(text("a") + " " + text("b"));
        }
    };

    struct MapWithLostKey
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> keys, Port<TSD<Str, TS<Int>>> values,
                                     Port<TS<Int>> clock)
        {
            auto members = wire<stdlib::map_>(w, fn<MemberWithLostKey>(), keys, values).as<TSD<Str, TS<Int>>>();
            return wire<ReadMembersWithLostKey>(w, clock, members);
        }
    };

    struct ReadDictWithLostKey
    {
        static void eval(In<"clock", TS<Int>>,
                         In<"values", RecoveryDict, InputActivity::Passive, InputValidity::Unchecked> values,
                         Out<TS<Str>> out)
        {
            out.set(values.valid() ? std::to_string(values.size()) : std::string{"invalid"});
        }
    };

    struct DictSwitchWithLostKey
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<RecoveryDict> values, Port<TS<Int>> clock)
        {
            std::vector<SwitchBranchGraph> branches{{Value{Int{1}}, compile_subgraph<MappedForwardingBranch>(w)}};
            auto selected = compiled::switch_(w, wire<SelectorOrNone>(w, key).erased(), std::array{values.erased()},
                                              std::move(branches));
            return wire<ReadDictWithLostKey>(w, clock, Port<void>{w, std::move(selected)}.as<RecoveryDict>());
        }
    };

    inline std::vector<Int> lost_key_sink_counts;

    struct CountingSink
    {
        static void eval(In<"value", TS<Int>>, State<Int> count)
        {
            count.set(count.get() + 1);
            lost_key_sink_counts.push_back(count.get());
        }
    };

    struct CountingSinkBranch
    {
        static void compose(Wiring &w, Port<TS<Int>> value) { wire<CountingSink>(w, value); }
    };

    struct SinkSwitchWithLostKey
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value)
        {
            compiled::switch_sink_(w, wire<SelectorOrNone>(w, key).erased(), std::array{value.erased()},
                                   {{Value{Int{1}}, compile_subgraph<CountingSinkBranch>(w)}});
            return key;
        }
    };

    struct LifecycleBranch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value) { return wire<NestedLifecycleNode>(w, value); }
    };

    struct LifecycleSwitchWithLostKey
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value)
        {
            std::vector<SwitchBranchGraph> branches{{Value{Int{1}}, compile_subgraph<LifecycleBranch>(w)},
                                                    {Value{Int{2}}, compile_subgraph<LifecycleBranch>(w)}};
            return Port<void>{w, compiled::switch_(w, wire<SelectorOrNone>(w, key).erased(), std::array{value.erased()},
                                                   std::move(branches))}.as<TS<Int>>();
        }
    };

    struct CountLiveBranches
    {
        static void eval(In<"key", TS<Int>>,
                         In<"result", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>, Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(NestedLifecycleCounters::snapshot().live));
        }
    };

    struct LiveBranchesWithLostKey
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value)
        {
            return wire<CountLiveBranches>(w, key, LifecycleSwitchWithLostKey::compose(w, key, value));
        }
    };

    // The inner switch passes its key through, so the outer one is selected by
    // a reference that the inner switch withdraws.
    struct ChainedSwitchWithLostKey
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value, Port<TS<Int>> clock)
        {
            auto inner = Port<void>{w, switch_with_lost_key<LostKeyBranches::Reference>(w, key, key, key)}.as<TS<Int>>();
            std::vector<SwitchBranchGraph> branches{{Value{Int{1}}, compile_subgraph<CountBranch>(w)}};
            auto selected = compiled::switch_(w, inner.erased(), std::array{value.erased()}, std::move(branches));
            return wire<ClockedSwitchRead>(w, clock, Port<void>{w, std::move(selected)}.as<TS<Int>>());
        }
    };

    // ``Depth`` switches, each inside a branch of the one around it. The switch
    // at level ``stop`` takes its plain branch, the ones above it go one level
    // deeper and add one: the result is ``value + Depth - stop``.
    template <Int Level>
    struct StopsAtLevel
    {
        static void eval(In<"stop", TS<Int>> stop, Out<TS<Int>> out) { out.set(Int{stop.value() == Level ? 1 : 0}); }
    };

    struct DeepSwitchStop
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>, Port<TS<Int>> value)
        {
            return wire<AddConfigured<0>>(w, value);
        }
    };

    template <Int Depth, bool InNestedGraph>
    struct DeepSwitch;

    template <Int Depth, bool InNestedGraph>
    struct DeepSwitchDeeper
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> stop, Port<TS<Int>> value)
        {
            using Inner = DeepSwitch<Depth - 1, InNestedGraph>;
            if constexpr (InNestedGraph) { return wire<AddConfigured<1>>(w, nested_<Inner>(w, stop, value)); }
            else { return wire<AddConfigured<1>>(w, Inner::compose(w, stop, value)); }
        }
    };

    template <Int Depth, bool InNestedGraph>
    struct DeepSwitch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> stop, Port<TS<Int>> value)
        {
            if constexpr (Depth == 0) { return wire<NestedLifecycleNode>(w, value); }
            else
            {
                auto key = wire<StopsAtLevel<Depth>>(w, stop);
                std::vector<SwitchBranchGraph> branches{
                    {Value{Int{1}}, compile_subgraph<DeepSwitchStop>(w)},
                    {Value{Int{0}}, compile_subgraph<DeepSwitchDeeper<Depth, InNestedGraph>>(w)}};
                return Port<void>{w, compiled::switch_(w, key.erased(), std::array{stop.erased(), value.erased()},
                                                       std::move(branches))}
                    .template as<TS<Int>>();
            }
        }
    };

    /** The bytes that each graph of ``DeepSwitch<Depth>`` asks for in one piece, by its depth. */
    template <Int Depth, bool InNestedGraph>
    std::vector<std::size_t> deep_switch_layouts()
    {
        return []<std::size_t... Level>(std::index_sequence<Level...>) {
            return std::vector<std::size_t>{
                compile_subgraph<DeepSwitch<static_cast<Int>(Level), InNestedGraph>>()
                    .graph_builder.nested_storage_layout()
                    .size...};
        }(std::make_index_sequence<static_cast<std::size_t>(Depth) + 1>{});
    }

    /** A branch that holds a switch of its own. */
    struct LifecycleInNestedSwitch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            return Port<void>{w, compiled::switch_(w, value.erased(), std::array{value.erased()}, {},
                                                   SwitchBranchGraph{{}, compile_subgraph<LifecycleBranch>(w)})}
                .as<TS<Int>>();
        }
    };

    /** Two equal branches: plain ones, or ones that hold a switch of their own. */
    template <typename Branch>
    struct AlternatingSwitch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value)
        {
            std::vector<SwitchBranchGraph> branches{{Value{Int{0}}, compile_subgraph<Branch>(w)},
                                                    {Value{Int{1}}, compile_subgraph<Branch>(w)}};
            return Port<void>{w, compiled::switch_(w, key.erased(), std::array{value.erased()}, std::move(branches))}
                .template as<TS<Int>>();
        }
    };

    struct SwitchStorageRun
    {
        std::vector<std::size_t>    stored_counts;
        std::vector<std::uintptr_t> active_addresses;
        std::vector<bool>           in_place;
    };

    /** Run the switch that ``wire_switch`` makes from the key and the source.
        The keys select one branch, another one and the first again. Checks that
        each stopped ``NestedLifecycleNode`` lives until the switch after it. */
    template <typename Key, typename WireSwitch>
    SwitchStorageRun run_alternating_switch(WireSwitch wire_switch, const std::vector<std::optional<Key>> &keys,
                                            const std::vector<std::optional<Int>> &source_values)
    {
        stdlib::register_standard_operators();
        NestedLifecycleCounters::reset();

        SwitchStorageRun                     result;
        std::vector<NestedLifecycleSnapshot> lifecycle;
        Wiring                               w;
        auto key      = wire<stdlib::replay_impl, TS<Key>>(w, Str{"key"});
        auto source   = wire<stdlib::replay_impl, TS<Int>>(w, Str{"source"});
        Port<TS<Int>> switched = wire_switch(w, key, source);
        wire_switch_storage_recorder(w, switched.erased(), key.erased(), result.stored_counts,
                                     result.active_addresses, &lifecycle, &result.in_place);

        GraphBuilder gb = std::move(w).finish();
        set_replay_values(gb.global_state(), "key", keys);
        set_replay_values(gb.global_state(), "source", source_values);
        {
            GraphExecutorBuilder eb;
            eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
            GraphExecutorValue ex = eb.make_executor();
            ex.view().run();

            CHECK(lifecycle == std::vector<NestedLifecycleSnapshot>{
                                   {1, 1, 1, 0, 0},
                                   {2, 2, 2, 1, 0},
                                   {3, 2, 3, 2, 1},
                               });
        }
        CHECK(NestedLifecycleCounters::snapshot() == NestedLifecycleSnapshot{3, 0, 3, 3, 3});
        CHECK(result.stored_counts == std::vector<std::size_t>{1, 2, 2});
        return result;
    }

    /** What a run holds with every one of ``Depth`` switches active: the plan
        of the root graph and the live bytes that its nodes report. */
    template <Int Depth, bool InNestedGraph>
    std::size_t running_deep_switch_bytes()
    {
        GraphDiagnostics diagnostics;
        CHECK_OUTPUT((eval_node_with_options<DeepSwitch<Depth, InNestedGraph>>(
                         EvalNodeRunOptions{.observer = &diagnostics}, values<Int>(0), values<Int>(5))),
                     values<Int>(5 + Depth));
        const auto snapshot = diagnostics.snapshot();
        return snapshot.planned_bytes + snapshot.peak_dynamic_live_bytes;
    }

    EvalNodeRunOptions switch_run_window(std::size_t begin, std::size_t end)
    {
        return {.start_time = MIN_ST + MIN_TD * static_cast<Int>(begin),
                .end_time = MIN_ST + MIN_TD * static_cast<Int>(end)};
    }

    template <typename T>
    std::vector<std::optional<T>> switch_input_slice(const std::vector<std::optional<T>> &input,
                                                     std::size_t begin, std::size_t end)
    {
        return {input.begin() + static_cast<std::ptrdiff_t>(begin),
                input.begin() + static_cast<std::ptrdiff_t>(end)};
    }
}  // namespace

TEST_CASE("switch_: the key selects the branch and a swap samples the held input")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Cycle 2 switches branch while ts holds 4: the new branch evaluates with
    // the sampled value (-4) rather than waiting for the next ts tick.
    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"a"}, none, Str{"b"}, none),
                     stdlib::switch_cases({{Value{Str{"a"}}, fn<Doubler>()}, {Value{Str{"b"}}, fn<Negator>()}}),
                     values<Int>(3, 4, none, 5)),
                 values<Int>(6, 8, -4, -5));
}

TEST_CASE("switch_: REF-output branches remain bound across branch transitions")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<RefSwitchGraph>(
                     values<Str>(Str{"a"}, Str{"b"}, Str{"a"}),
                     values<Int>(1, 2, 3)),
                 values<Int>(1, 2, 3));
}

TEST_CASE("switch_: mixed value and REF branches remain visible across transitions")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<MixedRefSwitchGraph>(
                     values<Str>(Str{"a"}, Str{"b"}, Str{"a"}),
                     values<Int>(1, 2, 3)),
                 values<Int>(1, 2, 3));
}

TEST_CASE("switch_: value and interior-REF TSD branches share a reference-leaved output")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<MixedInteriorRefSwitchGraph>(
            values<Str>(Str{"value"}, Str{"refs"}),
            values<Value>(
                dict_delta<Str, TSD<Int, TS<Int>>>(
                    {{"partition"s, dict_delta<Int, TS<Int>>({{1, 10}})}}),
                dict_delta<Str, TSD<Int, TS<Int>>>(
                    {{"partition"s, dict_delta<Int, TS<Int>>({{1, 11}})}})),
            values<Value>(dict_delta<Int, TS<Int>>({{9, 90}}),
                          dict_delta<Int, TS<Int>>({{9, 91}})))),
        // Replacing the selected dictionary withdraws the previous branch's
        // keys as well as publishing the new branch's current children.
        values<Value>(dict_delta<Int, TS<Int>>({{9, 90}}),
                      dict_delta<Int, TS<Int>>({{1, 11}}, {9})));
}

TEST_CASE("switch_: a paused REF branch preserves the previous token until resume")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    Wiring w;
    auto key = wire<stdlib::replay_impl, TS<Str>>(w, Str{"key"});
    auto selected = wire<stdlib::switch_>(
        w, key,
        stdlib::switch_cases({{Value{Str{"a"}}, fn<ConstOneRef>()},
                              {Value{Str{"b"}}, fn<PausedConstTwoRef>()}}));
    wire<stdlib::null_sink>(w, selected);

    GraphBuilder builder = std::move(w).finish();
    set_replay_values(builder.global_state(), "key", values<Str>(Str{"a"}, Str{"b"}));

    MockRootGraph root{builder, MIN_ST, MAX_ET};
    auto          graph = root.graph();
    graph.start(MIN_ST);

    NodeView switch_node;
    for (std::size_t index = 0; index < graph.node_count(); ++index)
    {
        auto node = graph.node_at(index);
        if (node.is<SwitchNodeView>())
        {
            switch_node = std::move(node);
            break;
        }
    }
    REQUIRE(switch_node.valid());

    REQUIRE(graph.evaluate(MIN_ST));
    auto first = switch_node.output(MIN_ST);
    REQUIRE(first.valid());
    auto first_reference = first.value().checked_as<TimeSeriesReference>();
    CHECK(first_reference.target_output().view(MIN_ST).value().checked_as<Int>() == Int{1});

    const DateTime switch_time = MIN_ST + MIN_TD;
    CHECK_FALSE(graph.evaluate(switch_time));
    auto paused = switch_node.output(switch_time);
    REQUIRE(paused.valid());
    auto paused_reference = paused.value().checked_as<TimeSeriesReference>();
    CHECK(paused_reference.target_output().view(switch_time).value().checked_as<Int>() == Int{1});

    REQUIRE(graph.evaluate(switch_time));
    auto resumed = switch_node.output(switch_time);
    REQUIRE(resumed.valid());
    auto resumed_reference = resumed.value().checked_as<TimeSeriesReference>();
    CHECK(resumed_reference.target_output().view(switch_time).value().checked_as<Int>() == Int{2});

    graph.stop();
}

TEST_CASE("switch_: branch reads a TSS key with a covariant compound field")
{
    stdlib::register_standard_operators();
    const Value selection = covariant_selection_value(Int{1});
    CHECK_OUTPUT(
        (eval_node<CovariantSwitchGraph>(
            values<Value>(covariant_selection_set_delta(selection)))),
        values<Value>(selection));
}

TEST_CASE("switch_: sink branches use the native outputless wiring contract")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    switch_sink_values.clear();

    CHECK_OUTPUT(eval_node<SwitchSinkGraph>(values<Str>(Str{"one"}, Str{"two"})),
                 values<Str>(Str{"one"}, Str{"two"}));
    CHECK(switch_sink_values == std::vector<Str>{Str{"one"}, Str{"two"}});
}

TEST_CASE("switch_: a typed sink branch is compiled once while wiring")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    counted_switch_sink_wirings = 0;
    static_cast<void>(eval_node<CountedSwitchSinkGraph>(
        values<Int>(0), values<Int>(1)));

    CHECK(counted_switch_sink_wirings == 1);
}

TEST_CASE("switch_: a REF-shaped key is selected by its dereferenced value")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SwitchRefKeyGraph>(values<Str>(Str{"one"}, Str{"two"})),
                 values<Str>(Str{"one"}, Str{"two"}));
}

TEST_CASE("switch_: selecting a branch does not sample a passive held input")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"active"}, none, Str{"passive"}, none),
                     stdlib::switch_cases({{Value{Str{"active"}}, fn<Doubler>()},
                                           {Value{Str{"passive"}}, fn<PassiveEcho>()}}),
                     values<Int>(3, 4, none, 5)),
                 values<Int>(6, 8, none, none));
}

TEST_CASE("switch_: an unmatched key falls through to the default branch")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"a"}, Str{"zzz"}),
                     stdlib::switch_cases({{Value{Str{"a"}}, fn<Doubler>()}}, fn<Negator>()),
                     values<Int>(3, none)),
                 values<Int>(6, -3));
}

TEST_CASE("switch_: a branch may return a parent input directly")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"id"}, none, Str{"double"}, Str{"id"}, none),
                     stdlib::switch_cases({{Value{Str{"id"}}, fn<PassThrough>()},
                                           {Value{Str{"double"}}, fn<Doubler>()}}),
                     values<Int>(3, 4, none, 5, 6)),
                 values<Int>(3, 4, 8, 5, 6));
}

TEST_CASE("switch_: a pass-through branch publishes its input's own reference")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Re-pointing between the switch and its input is the same reference:
    // the consumer is not re-bound, so nothing ticks until the input does.
    CHECK_OUTPUT(eval_node<PassThroughReselectGraph>(values<Bool>(true, false, true, none),
                                                     values<Int>(1, none, none, 2)),
                 values<Int>(1, none, none, 2));
}

TEST_CASE("switch_: a structural pass-through branch publishes the fields' own references")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<BundlePassThroughReselectGraph>(values<Bool>(true, false, true, none),
                                                           values<Int>(1, none, none, 2),
                                                           values<Str>(Str{"a"})),
                 values<Value>(tsb_delta<SwitchSignalBundle>(Int{1}, Str{"a"}), none, none,
                               tsb_delta<SwitchSignalBundle>(Int{2}, std::nullopt)));
}

TEST_CASE("switch_: peered and structural TSB branches notify SIGNAL on every retarget")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SwitchBundleSignalGraph>(values<Bool>(none, false, true, false),
                                                     values<Int>(none, 1, none, none),
                                                     values<Str>(none, none, Str{"b"})),
                 values<Bool>(none, true, true, true));
}

TEST_CASE("switch_: a direct structural branch samples held bundle values on activation")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SwitchBundleValueGraph>(values<Bool>(false, true, false, true),
                                                    values<Int>(10, 20, 30, 40),
                                                    values<Str>(Str{"a"}, Str{"b"}, Str{"c"}, Str{"d"})),
                 values<Value>(tsb_delta<SwitchSignalBundle>(Int{1}, Str{"fixed"}),
                               tsb_delta<SwitchSignalBundle>(Int{20}, Str{"b"}),
                               tsb_delta<SwitchSignalBundle>(Int{1}, Str{"fixed"}),
                               tsb_delta<SwitchSignalBundle>(Int{40}, Str{"d"})));
}

TEST_CASE("switch_: a REF-shaped outer switch preserves a forwarding value terminal")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<ForwardingBundleInRefSwitchGraph>(
                     values<Bool>(false, true, false),
                     values<Int>(7, 8, 9),
                     values<Str>(Str{"value"}, Str{"reference"}, Str{"value-again"})),
                 values<Value>(
                     tsb_delta<SwitchSignalBundle>(Int{7}, Str{"value"}),
                     tsb_delta<SwitchSignalBundle>(Int{8}, Str{"reference"}),
                     tsb_delta<SwitchSignalBundle>(Int{9}, Str{"value-again"})));
}

TEST_CASE("switch_: structural branch inputs adapt covariant child fields")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto *derived_schema = scalar_descriptor<CovariantDetailMultiple>::value_meta();
    BundleBuilder derived{ValuePlanFactory::instance().type_for(derived_schema)};
    derived.set("name", Value{Str{"multiple"}});
    derived.set("count", Value{Int{2}});

    const auto actual = eval_node<CovariantFieldSwitchGraph>(
        values<Bool>(true), values<Value>(derived.build()));

    REQUIRE(actual.size() == 1);
    REQUIRE(actual.front().has_value());
    const auto detail = actual.front()->view().as_bundle().at(0).concrete();
    REQUIRE(detail.schema() == derived_schema);
    CHECK(detail.as_bundle().at("name").checked_as<Str>() == Str{"multiple"});
    CHECK(detail.as_bundle().at("count").checked_as<Int>() == Int{2});
}

TEST_CASE("switch_: a direct structural branch samples held list values on activation")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SwitchListValueGraph>(values<Bool>(false, true, false, true),
                                                 values<Int>(10, 20, 30, 40),
                                                 values<Int>(-10, -20, -30, -40)),
                 values<Value>(list_delta<TS<Int>>({1, 2}),
                               list_delta<TS<Int>>({20, -20}),
                               list_delta<TS<Int>>({1, 2}),
                               list_delta<TS<Int>>({40, -40})));
}

TEST_CASE("switch_: a branch change does not repeat an already-applied removal")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    stdlib::register_standard_operators();

    // The link synthesises a sampled rebind's removals from the previous
    // target's slot store, and a stale tombstone still read as published, so a
    // key retired in an EARLIER cycle was reported twice (issue #814).
    const auto run = [](const char *k2, const char *k3) {
        return eval_node<RetiredKeySwitchGraph>(
            values<Str>(Str{"direct"}, none, Str{"projected"}),
            values<Int>(1, 2, 3),
            values<Str>(Str{"c"}, Str{k2}, Str{k3}));
    };

    // 'c' is retired at tick 2, one cycle before the branch change, so the
    // change must not remove it again.
    CHECK_OUTPUT(run("b", "b"),
                 values<Value>(dict_delta<Str, TS<Int>>({{"c"s, Int{1}}}),
                               dict_delta<Str, TS<Int>>({{"b"s, Int{2}}}, {"c"s}),
                               dict_delta<Str, TS<Int>>({{"b"s, Int{3}}})));

    // The mirror: 'd' is retired IN the branch-change cycle, so it is still
    // owed and must be reported exactly once.
    CHECK_OUTPUT(run("d", "b"),
                 values<Value>(dict_delta<Str, TS<Int>>({{"c"s, Int{1}}}),
                               dict_delta<Str, TS<Int>>({{"d"s, Int{2}}}, {"c"s}),
                               dict_delta<Str, TS<Int>>({{"b"s, Int{3}}}, {"d"s})));
}

TEST_CASE("switch_: nested TSD update survives the feedback round-trip")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<Issue38FeedbackGraph>(
            values<Bool>(false, true, false, false),
            values<Value>(dict_delta<Str, TS<Int>>({{"old"s, Int{10}}, {"next"s, Int{10}}}),
                          dict_delta<Str, TS<Int>>({{"next"s, Int{20}}}), none, none),
            values<Int>(0, 1, 2, 3)),
        values<Int>(10, 10, 10, 20));
}

TEST_CASE("switch_: a branch may consume the key as its first argument (mixed arities)")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Int>(1, none, 2),
                     stdlib::switch_cases({{Value{Int{1}}, fn<AddKey>()}, {Value{Int{2}}, fn<Doubler>()}}),
                     values<Int>(10, 20, none)),
                 values<Int>(11, 21, 40));
}

TEST_CASE("switch_: fixed tuple keys select their matching branch")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<stdlib::switch_, TS<Tuple<Bool, Bool>>>(
            values<Value>(bool_pair(true, true), bool_pair(false, false)),
            stdlib::switch_cases({{bool_pair(true, true), fn<Doubler>()},
                                  {bool_pair(false, false), fn<Negator>()}}),
            values<Int>(3, 4))),
        values<Int>(6, -4));
}

TEST_CASE("switch_: unnamed arity-plus-one branch does not consume the key")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS_AS((eval_node<stdlib::switch_>(
                          values<Int>(1),
                          stdlib::switch_cases({{Value{Int{1}}, fn<AddUnnamedKey>()}}),
                          values<Int>(10))),
                      OperatorResolutionError);
}

TEST_CASE("switch_: source-style branches need no time-series arguments")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // A re-tick of the same key is not a switch: the active branch stays and
    // its const source does not re-emit.
    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"x"}, Str{"x"}, Str{"y"}),
                     stdlib::switch_cases({{Value{Str{"x"}}, fn<ConstOne>()}, {Value{Str{"y"}}, fn<ConstTwo>()}})),
                 values<Int>(1, none, 2));
}

TEST_CASE("switch_: an unmatched key with no default branch is a runtime error")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS_AS(eval_node<stdlib::switch_>(
                          values<Str>(Str{"zzz"}),
                          stdlib::switch_cases({{Value{Str{"a"}}, fn<Doubler>()}}),
                          values<Int>(1)),
                      std::runtime_error);
}

TEST_CASE("switch_: switching back reuses the old slot with a fresh branch graph")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // The counter branch accumulates per-branch state; returning to it after a
    // swap must observe a FRESH child graph (count restarts at 1).
    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"c"}, none, Str{"d"}, Str{"c"}),
                     stdlib::switch_cases({{Value{Str{"c"}}, fn<CounterNode>()}, {Value{Str{"d"}}, fn<Doubler>()}}),
                     values<Int>(5, 6, 7, 8)),
                 values<Int>(1, 2, 14, 1));
}

TEST_CASE("switch_: alternating branches reuse two fixed graph addresses")
{
    using namespace hgraph;
    const auto run = run_alternating_switch<Str>(
        [](Wiring &w, Port<TS<Str>> key, Port<TS<Int>> source) {
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases({{Value{Str{"a"}}, fn<NestedLifecycleNode>()},
                                             {Value{Str{"b"}}, fn<NestedLifecycleNode>()}}),
                       source)
                .as<TS<Int>>();
        },
        values<Str>(Str{"a"}, Str{"b"}, Str{"a"}), values<Int>(1, 2, 3));
    // A plain branch keeps the switch's fixed memory and allocates no graph.
    CHECK(run.in_place == std::vector<bool>{true, true, true});
    REQUIRE(run.active_addresses.size() == 3);
    CHECK(run.active_addresses[0] != run.active_addresses[1]);
    CHECK(run.active_addresses[0] == run.active_addresses[2]);
}

TEST_CASE("switch_: a branch that holds a switch owns its storage and is retired like a plain one")
{
    using namespace hgraph;
    // The source is held across both swaps: each new branch samples it.
    const auto run = run_alternating_switch<Int>(&AlternatingSwitch<LifecycleInNestedSwitch>::compose,
                                                 values<Int>(0, 1, 0), values<Int>(1, none, none));
    CHECK(run.in_place == std::vector<bool>{false, false, false});
}

TEST_CASE("switch_node: a branch that holds a nested graph and a push source is refused while wiring")
{
    using namespace hgraph;
    const auto *ts = ts_type<TS<Int>>();

    PushSourceSender sender;
    SwitchBranch     branch;
    branch.key = Value{Int{1}};
    branch.spec.graph_builder.add_node(capturing_push_source(*ts, sender));
    const auto inner = compile_subgraph<LifecycleInNestedSwitch>();
    for (const auto &node : inner.graph_builder.nodes()) { branch.spec.graph_builder.add_node(node); }
    branch.spec.output_binding = NestedGraphOutputBinding{.source = {.node = 0}};

    NodeTypeMetaData meta;
    meta.input_schema  = TypeRegistry::instance().un_named_tsb({{"key", ts}});
    meta.output_schema = ts;
    SwitchNodeSpec spec;
    spec.branches.push_back(std::move(branch));
    CHECK_THROWS_WITH(switch_node(std::move(meta), std::move(spec)),
                      Catch::Matchers::ContainsSubstring("do not support push source nodes"));
}

TEMPLATE_TEST_CASE_SIG("switch_: the storage layout of nested switches does not double with each level", "[switch]",
                       ((bool InNestedGraph), InNestedGraph), false, true)
{
    using namespace hgraph;
    const auto layouts = deep_switch_layouts<24, InNestedGraph>();
    CAPTURE(layouts);

    // What one graph asks for in one piece does not depend on what is below it.
    CHECK(layouts[16] < 2 * layouts[8]);
    CHECK(layouts[24] < 2 * layouts[8]);
}

TEMPLATE_TEST_CASE_SIG("switch_: the memory of running nested switches grows by the same step", "[switch]",
                       ((bool InNestedGraph), InNestedGraph), false, true)
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const std::size_t at_8  = running_deep_switch_bytes<8, InNestedGraph>();
    const std::size_t at_16 = running_deep_switch_bytes<16, InNestedGraph>();
    const std::size_t at_24 = running_deep_switch_bytes<24, InNestedGraph>();
    CAPTURE(at_8, at_16, at_24);
    REQUIRE(at_16 > at_8);
    REQUIRE(at_24 > at_16);
    const std::size_t first  = at_16 - at_8;
    const std::size_t second = at_24 - at_16;
    CHECK(second <= first + first / 10);
    CHECK(first <= second + second / 10);
}

TEMPLATE_TEST_CASE_SIG("switch_: 24 nested switches run, change at both ends and stop cleanly", "[switch]",
                       ((bool InNestedGraph), InNestedGraph), false, true)
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    NestedLifecycleCounters::reset();

    // stop: 0 = through every switch, 1 = the innermost one takes its plain
    // branch, 24 = the outermost one does.
    CHECK_OUTPUT((eval_node<DeepSwitch<24, InNestedGraph>>(values<Int>(0, 1, 24, 1, 0, none),
                                                           values<Int>(5, none, none, none, none, 7))),
                 values<Int>(29, 28, 5, 28, 29, 31));

    const auto counts = NestedLifecycleCounters::snapshot();
    CHECK(counts.started == 2);
    CHECK(counts.stopped == 2);
    CHECK(counts.live == 0);
    CHECK(counts.destroyed == counts.constructed);
}

// Explicitly selected; the ordinary gates do not run timing work:
//   hgraph_unit_tests '[switch-benchmark]'
// It uses nothing of the storage rule, so it also runs on a tree without it.
TEST_CASE("switch_: the cost of a change of branch at every tick", "[.][switch-benchmark]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto cost = []<typename Branch>(std::type_identity<Branch>, std::size_t ticks) {
        // The source ticks in every cycle, so that both runs evaluate one
        // branch and record one output per tick; only the switching differs.
        const std::vector<std::optional<Int>> source(ticks, Int{1});
        const auto run = [&](Int period) {
            std::vector<std::optional<Int>> keys;
            keys.reserve(ticks);
            for (std::size_t i = 0; i < ticks; ++i) { keys.emplace_back(static_cast<Int>(i) % period); }
            double best = std::numeric_limits<double>::max();
            for (int repetition = 0; repetition < 7; ++repetition)
            {
                const auto begin = std::chrono::steady_clock::now();
                const auto output = eval_node<AlternatingSwitch<Branch>>(keys, source);
                best = std::min(best, std::chrono::duration<double, std::nano>(
                                          std::chrono::steady_clock::now() - begin).count());
                REQUIRE(output.size() == ticks);
                REQUIRE(std::ranges::all_of(output, [](const auto &value) { return value.has_value(); }));
            }
            return best;
        };
        // The same run with a key that ticks but keeps its value takes the
        // harness, the branch evaluation and the recording out.
        return (run(2) - run(1)) / static_cast<double>(ticks);
    };
    for (const std::size_t ticks : {std::size_t{20000}, std::size_t{40000}, std::size_t{80000}})
    {
        std::cout << "switch_ change of branch, " << ticks << " ticks: plain "
                  << cost(std::type_identity<CountBranch>{}, ticks) << " ns, holding a switch "
                  << cost(std::type_identity<LifecycleInNestedSwitch>{}, ticks) << " ns\n";
    }
}

TEST_CASE("switch_: reload_on_ticked rebuilds the branch on every key tick")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Without the flag a same-key re-tick keeps the branch (counter keeps
    // counting); with reload the branch is rebuilt fresh each key tick.
    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"c"}, Str{"c"}, none),
                     stdlib::switch_cases({{Value{Str{"c"}}, fn<CounterNode>()}}),
                     values<Int>(5, 6, 7)),
                 values<Int>(1, 2, 3));

    CHECK_OUTPUT(eval_node<stdlib::switch_>(
                     values<Str>(Str{"c"}, Str{"c"}, none),
                     stdlib::switch_cases({{Value{Str{"c"}}, fn<CounterNode>()}}).reload(),
                     values<Int>(5, 6, 7)),
                 values<Int>(1, 1, 2));
}


TEST_CASE("compiled switch: reselect starts a fresh child and default forwards its input")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<CompiledSwitch>(values<Int>(1, 1, none, 2, 1, 7), values<Int>(5, 6, 7, 8, 9, 10)),
                 values<Int>(1, 2, 3, 16, 1, 10));
}


TEST_CASE("compiled switch: a clocked reader follows the selected output through silence and withdrawal")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<CompiledSwitchRead>(
                     values<Int>(1, none, 2, none, none, none, none, 1, 2, none, 1),
                     values<Int>(7, none, none, 9, -1, none, 13, 7, none, none, none),
                     values<Int>(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)),
                 values<Str>("14 tick", "14 held", "invalid", "9 tick", "invalid", "invalid",
                             "13 tick", "14 tick", "invalid", "invalid", "14 tick"));
}

TEST_CASE("compiled switch: a key that loses its value stops the branch and withdraws the result", "[switch]")
{
    using namespace hgraph;
    const auto keys  = values<Int>(1, -1, none, 1);
    const auto bid   = values<Int>(7, none, 8, none);
    const auto ask   = values<Int>(9, none, none, none);
    const auto clock = values<Int>(1, 2, 3, 4);

    CHECK_OUTPUT(eval_node<ClockedLostKey<LostKeyBranches::Reference>>(keys, bid, ask, clock),
                 values<Str>("7 tick", "invalid", "invalid", "8 tick"));
    CHECK_OUTPUT(eval_node<WokenLostKey<LostKeyBranches::Reference>>(keys, bid, ask, clock),
                 values<Str>("7 tick", "invalid", none, "8 tick"));

    // A branch that counts starts again from one.
    const auto check = [&]<LostKeyBranches Kind> {
        CHECK_OUTPUT(eval_node<ClockedLostKey<Kind>>(keys, bid, ask, clock),
                     values<Str>("1 tick", "invalid", "invalid", "1 tick"));
        CHECK_OUTPUT(eval_node<WokenLostKey<Kind>>(keys, bid, ask, clock),
                     values<Str>("1 tick", "invalid", none, "1 tick"));
    };
    SECTION("mixed") { check.operator()<LostKeyBranches::Mixed>(); }
    SECTION("local") { check.operator()<LostKeyBranches::Local>(); }
    SECTION("deferred") { check.operator()<LostKeyBranches::Deferred>(); }
    SECTION("forwarding") { check.operator()<LostKeyBranches::Forwarding>(); }
}

TEST_CASE("compiled switch: a returning key starts its branch from either graph slot", "[switch]")
{
    using namespace hgraph;
    // The key is lost with the active child in the first slot, then the second.
    const auto keys  = values<Int>(1, -1, 2, 1, -1, 1, 2, -1, 2);
    const auto bid   = values<Int>(7, none, none, none, none, none, none, none, none);
    const auto ask   = values<Int>(9, none, none, none, none, none, none, none, none);
    const auto clock = values<Int>(1, 2, 3, 4, 5, 6, 7, 8, 9);

    CHECK_OUTPUT(eval_node<ClockedLostKey<LostKeyBranches::Reference>>(keys, bid, ask, clock),
                 values<Str>("7 tick", "invalid", "9 tick", "7 tick", "invalid", "7 tick", "9 tick", "invalid", "9 tick"));
    CHECK_OUTPUT(eval_node<ClockedLostKey<LostKeyBranches::Mixed>>(keys, bid, ask, clock),
                 values<Str>("1 tick", "invalid", "9 tick", "1 tick", "invalid", "1 tick", "9 tick", "invalid", "9 tick"));
    const auto counts =
        values<Str>("1 tick", "invalid", "1 tick", "1 tick", "invalid", "1 tick", "1 tick", "invalid", "1 tick");
    CHECK_OUTPUT(eval_node<ClockedLostKey<LostKeyBranches::Local>>(keys, bid, ask, clock), counts);
    CHECK_OUTPUT(eval_node<ClockedLostKey<LostKeyBranches::Deferred>>(keys, bid, ask, clock), counts);
    CHECK_OUTPUT(eval_node<ClockedLostKey<LostKeyBranches::Forwarding>>(keys, bid, ask, clock), counts);
}

TEST_CASE("compiled switch: losing and regaining a key starts and stops each branch once", "[switch]")
{
    using namespace hgraph;
    const auto run = [](Int returning) {
        NestedLifecycleCounters::reset();
        CHECK_OUTPUT(eval_node<LifecycleSwitchWithLostKey>(values<Int>(1, -1, none, returning),
                                                           values<Int>(7, none, 8, none)),
                     values<Int>(7, none, none, 8));
        const auto counts = NestedLifecycleCounters::snapshot();
        CHECK(counts.started == 2);
        CHECK(counts.stopped == 2);
        CHECK(counts.live == 0);
    };
    SECTION("the same key") { run(1); }
    SECTION("another key") { run(2); }
    SECTION("the key never returns")
    {
        NestedLifecycleCounters::reset();
        CHECK_OUTPUT(eval_node<LifecycleSwitchWithLostKey>(values<Int>(1, -1, none), values<Int>(7, none, 8)),
                     values<Int>(7, none, none));
        CHECK(NestedLifecycleCounters::snapshot().started == 1);
        CHECK(NestedLifecycleCounters::snapshot().stopped == 1);
        CHECK(NestedLifecycleCounters::snapshot().live == 0);
    }
}

TEST_CASE("compiled switch: a key with no value from the start selects nothing until it has one", "[switch]")
{
    using namespace hgraph;
    const auto keys  = values<Int>(-1, none, 1, none);
    const auto bid   = values<Int>(7, 8, none, 9);
    const auto ask   = values<Int>(none, none, none, none);
    const auto clock = values<Int>(1, 2, 3, 4);
    CHECK_OUTPUT(eval_node<WokenLostKey<LostKeyBranches::Reference>>(keys, bid, ask, clock),
                 values<Str>(none, none, "8 tick", "9 tick"));
    CHECK_OUTPUT(eval_node<WokenLostKey<LostKeyBranches::Local>>(keys, bid, ask, clock),
                 values<Str>(none, none, "1 tick", "2 tick"));
    CHECK_OUTPUT(eval_node<WokenLostKey<LostKeyBranches::Forwarding>>(keys, bid, ask, clock),
                 values<Str>(none, none, "1 tick", "2 tick"));
}

TEST_CASE("compiled switch: losing the key of a silent branch publishes no withdrawal", "[switch]")
{
    using namespace hgraph;
    const auto keys  = values<Int>(1, -1, none, 1, -1);
    const auto quiet = values<Int>(none, none, none, none, none);
    const auto clock = values<Int>(1, 2, 3, 4, 5);
    const auto check = [&]<LostKeyBranches Kind> {
        CHECK_OUTPUT(eval_node<WokenLostKey<Kind>>(keys, quiet, quiet, clock),
                     values<Str>(none, none, none, none, none));
    };
    SECTION("reference") { check.operator()<LostKeyBranches::Reference>(); }
    SECTION("mixed") { check.operator()<LostKeyBranches::Mixed>(); }
    SECTION("local") { check.operator()<LostKeyBranches::Local>(); }
    SECTION("deferred") { check.operator()<LostKeyBranches::Deferred>(); }
    SECTION("forwarding") { check.operator()<LostKeyBranches::Forwarding>(); }
}

TEST_CASE("compiled switch: a lost key withdraws a published reference once", "[switch]")
{
    using namespace hgraph;
    // The reader's first evaluation finds no reference; losing the key then
    // wakes it only when there is one to withdraw.
    CHECK_OUTPUT(eval_node<ReadReferenceWithLostKey>(values<Int>(1, -1, 1, -1, none, 1),
                                                     values<Int>(none, none, none, none, 7, none)),
                 values<Bool>(false, none, none, none, none, true));
    CHECK_OUTPUT(eval_node<ReadReferenceWithLostKey>(values<Int>(1, -1, -1, 1), values<Int>(7, none, none, none)),
                 values<Bool>(true, false, none, true));
}

TEST_CASE("compiled switch: a mapped member that loses its key leaves the others running", "[switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<MapWithLostKey>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 1}, {"b", 1}}), dict_delta<Str, TS<Int>>({{"a", -1}}),
                                   none, dict_delta<Str, TS<Int>>({{"a", 1}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 7}, {"b", 7}}), none,
                                   dict_delta<Str, TS<Int>>({{"a", 8}, {"b", 8}}), none),
                     values<Int>(1, 2, 3, 4)),
                 values<Str>("1 1", "- 1", "- 2", "1 2"));
}

TEST_CASE("compiled switch: a forwarded dictionary is withdrawn with its key", "[switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<DictSwitchWithLostKey>(
                     values<Int>(1, -1, none, 1),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a", 7}}), none, dict_delta<Str, TS<Int>>({{"b", 8}}), none),
                     values<Int>(1, 2, 3, 4)),
                 values<Str>("1", "invalid", "invalid", "2"));
}

TEST_CASE("compiled switch: a sink branch stops with its key and starts fresh", "[switch]")
{
    using namespace hgraph;
    lost_key_sink_counts.clear();
    const auto keys = values<Int>(1, -1, none, 1);
    CHECK_OUTPUT(eval_node<SinkSwitchWithLostKey>(keys, values<Int>(7, none, 8, none)), keys);
    CHECK(lost_key_sink_counts == std::vector<Int>{1, 1});
}

TEST_CASE("compiled switch: a key read through a withdrawn reference has no value", "[switch]")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<ChainedSwitchWithLostKey>(values<Int>(1, -1, none, 1), values<Int>(7, none, 8, none),
                                                     values<Int>(1, 2, 3, 4)),
                 values<Str>("1 tick", "invalid", "invalid", "1 tick"));
}

TEST_CASE("compiled switch: a checkpoint around a lost key restores no active child", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto keys  = values<Int>(1, -1, none, 1, 2);
    const auto bid   = values<Int>(7, none, 8, none, none);
    const auto ask   = values<Int>(9, none, none, none, none);
    const auto clock = values<Int>(1, 2, 3, 4, 5);

    const auto check = [&]<typename Graph>(const std::vector<std::optional<Str>> &expected) {
        for (std::size_t cut = 1; cut < keys.size(); ++cut)
        {
            INFO("checkpoint after input index " << cut - 1);
            GlobalContext context;
            std::optional<ComponentCheckpoint> completed;
            configure_component_recovery(context.state().view(), {
                .component_id = "lost-key-recovery", .load = [&] { return completed; },
                .commit = [&](const auto &image) {
                    std::string bytes;
                    encode_component_checkpoint(image, bytes);
                    completed = decode_component_checkpoint(bytes);
                }});
            const auto run = [&](std::size_t begin, std::size_t end) {
                CHECK_OUTPUT(eval_node_with_options<Graph>(
                                 switch_run_window(begin, end), switch_input_slice(keys, begin, end),
                                 switch_input_slice(bid, begin, end), switch_input_slice(ask, begin, end),
                                 switch_input_slice(clock, begin, end)),
                             switch_input_slice(expected, begin, end));
            };
            run(0, cut);
            REQUIRE(completed);
            run(cut, keys.size());
        }
    };
    const auto check_kind = [&]<LostKeyBranches Kind>(const char *first, const char *again, const char *second) {
        check.operator()<RecoverSwitchWithLostKey<Kind, true>>(values<Str>(first, "invalid", "invalid", again, second));
        check.operator()<RecoverSwitchWithLostKey<Kind, false>>(values<Str>(first, "invalid", none, again, second));
    };
    SECTION("reference") { check_kind.operator()<LostKeyBranches::Reference>("7 tick", "8 tick", "9 tick"); }
    SECTION("mixed") { check_kind.operator()<LostKeyBranches::Mixed>("1 tick", "1 tick", "9 tick"); }
    SECTION("local") { check_kind.operator()<LostKeyBranches::Local>("1 tick", "1 tick", "1 tick"); }
    SECTION("deferred") { check_kind.operator()<LostKeyBranches::Deferred>("1 tick", "1 tick", "1 tick"); }
    SECTION("forwarding") { check_kind.operator()<LostKeyBranches::Forwarding>("1 tick", "1 tick", "1 tick"); }
}

TEST_CASE("compiled switch: a window follows the selected branch's sample history")
{
    using namespace hgraph;
    const auto keys = values<Int>(1, none, 2, none, 1, none, none);
    const auto samples = values<Int>(1, 2, 3, 4, -1, -1, 7);
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5, 6);
    const auto expected = values<Str>("1 tick", "1,2 tick", "103 tick", "103,104 tick",
                                      "invalid held", none, "7 tick");

    SECTION("count window")
    {
        CHECK_OUTPUT(eval_node<CompiledSwitchWindow<CountSwitchWindow>>(keys, samples, clock), expected);
    }
    SECTION("duration window")
    {
        CHECK_OUTPUT(eval_node<CompiledSwitchWindow<DurationSwitchWindow>>(keys, samples, clock), expected);
    }
}

TEST_CASE("compiled switch: a bundle's window follows the branch alongside an ordinary field")
{
    using namespace hgraph;
    using Graph = CompiledSwitchWindow<SwitchWindowBundle, ReadSwitchWindowBundle>;
    const auto keys = values<Int>(1, none, 2, none, 1, none);
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);

    SECTION("immediate publication")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, 3, 4, 5, 6), clock),
                     values<Str>("1 tick|1 tick", "1,2 tick|2 tick", "103 tick|103 tick",
                                 "103,104 tick|104 tick", "5 tick|5 tick", "5,6 tick|6 tick"));
    }
    SECTION("silent selection invalidates the ordinary field without a tick")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, -1, 4, -1, 6), clock),
                     values<Str>("1 tick|1 tick", "1,2 tick|2 tick", "invalid held|invalid held",
                                 "104 tick|104 tick", "invalid held|invalid held", "6 tick|6 tick"));
    }
}

TEST_CASE("compiled switch: each list element starts with the selected branch's window")
{
    using namespace hgraph;
    using Graph = CompiledSwitchWindow<SwitchWindowList, ReadSwitchWindowList>;
    const auto keys = values<Int>(1, none, 2, none, 1, none);
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);
    SECTION("immediate publication")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, 3, 4, 5, 6), clock),
                     values<Str>("1 tick|1001 tick", "1,2 tick|1001,1002 tick", "103 tick|1103 tick",
                                 "103,104 tick|1103,1104 tick", "5 tick|1005 tick", "5,6 tick|1005,1006 tick"));
    }
    SECTION("silent selection")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, -1, 4, -1, 6), clock),
                     values<Str>("1 tick|1001 tick", "1,2 tick|1001,1002 tick", "invalid held|invalid held",
                                 "104 tick|1104 tick", "invalid held|invalid held", "6 tick|1006 tick"));
    }
}

TEST_CASE("compiled switch: a dictionary replaces its branch's window entries")
{
    using namespace hgraph;
    using Graph = CompiledSwitchWindow<SwitchWindowDict, ReadSwitchWindowDict>;
    const auto keys = values<Int>(1, none, 2, none, 1, none);
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);
    SECTION("immediate publication")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, 3, 4, 5, 6), clock),
                     values<Str>("1 tick", "1,2 tick", "103 tick", "103,104 tick", "5 tick", "5,6 tick"));
    }
    SECTION("silent selection")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, -1, 4, -1, 6), clock),
                     values<Str>("1 tick", "1,2 tick", "invalid held", "104 tick", "invalid held", "6 tick"));
    }
}

TEMPLATE_TEST_CASE("compiled switch: window deltas replay across branch changes", "[switch]",
                   CountSwitchWindow, DurationSwitchWindow, SwitchWindowBundle, SwitchWindowList,
                   SwitchWindowDict, DurationSwitchWindowDict)
{
    using namespace hgraph;
    using Graph = CompiledSwitchReplay<TestType>;
    const auto keys = values<Int>(1, none, 2, none, 1, none);
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);
    const auto equal = values<Bool>(true, true, true, true, true, true);

    SECTION("immediate publication")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, 3, 4, 5, 6), clock), equal);
    }
    SECTION("silent selection")
    {
        CHECK_OUTPUT(eval_node<Graph>(keys, values<Int>(1, 2, -1, 4, -1, 6), clock), equal);
    }
}

TEST_CASE("compiled switch: dictionary window deltas replay on same-cycle key reuse")
{
    using namespace hgraph;
    using Graph = CompiledSwitchReplay<SwitchWindowDict>;
    CHECK_OUTPUT(eval_node<Graph>(values<Int>(1, none, 2, none, 1, none), values<Int>(1, 2, 3, 4, 5, 6),
                                  values<Int>(0, 1, 2, 3, 4, 5)),
                 values<Bool>(true, true, true, true, true, true));
}

TEST_CASE("compiled switch: a delta copy of a dictionary of windows survives a silent selection")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<SwitchBookDeltaReplay>(values<Int>(1, none, 2, none), values<Int>(1, 2, -1, 4)),
                 values<Str>("1", "1,2", none, "104"));
}

TEMPLATE_TEST_CASE("compiled switch: delta-only copies of window dictionaries match live across silent selections",
                   "[switch]", SwitchWindowDict, DurationSwitchWindowDict, SwitchWindowBundleDict,
                   SwitchWindowListDict, NestedSwitchWindowDict)
{
    using namespace hgraph;
    using Graph = CompiledSwitchDictDeltaOnly<TestType>;
    using ChainedGraph = CompiledSwitchDictDeltaOnly<TestType, true>;
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5, 6);
    const auto expected_single = [](Str s) -> Str {
        if constexpr (std::is_same_v<TestType, SwitchWindowBundleDict>) { return s + "|" + s; }
        else if constexpr (std::is_same_v<TestType, SwitchWindowListDict>)
        {
            const auto n = std::stoi(s);
            return s + "|" + std::to_string(n + 1000);
        }
        else { return s; }
    };
    const auto expected_pair = [](Str a, Str b) -> Str {
        if constexpr (std::is_same_v<TestType, SwitchWindowBundleDict>) { return a + "," + b + "|" + b; }
        else if constexpr (std::is_same_v<TestType, SwitchWindowListDict>)
        {
            const auto na = std::stoi(a), nb = std::stoi(b);
            return a + "," + b + "|" + std::to_string(na + 1000) + "," + std::to_string(nb + 1000);
        }
        else { return a + "," + b; }
    };

    SECTION("full window, silent switch, rewrite, and reselect")
    {
        const auto keys = values<Int>(1, none, 2, none, none, 1, none);
        const auto samples = values<Int>(1, 2, -1, 4, 5, -1, 6);
        const auto expected = values<Str>(expected_single("1"), expected_pair("1", "2"), "invalid held",
                                          expected_single("104"), expected_pair("104", "105"), "invalid held",
                                          expected_single("6"));
        CHECK_OUTPUT(eval_node<Graph>(keys, samples, clock), expected);
        CHECK_OUTPUT(eval_node<ChainedGraph>(keys, samples, clock), expected);
    }
    SECTION("incomplete window and consecutive silent selections")
    {
        const auto keys = values<Int>(1, 2, 3, none, none, 1, none);
        const auto samples = values<Int>(1, -1, -1, 4, 5, -1, 6);
        const auto expected = values<Str>(expected_single("1"), "invalid held", none,
                                          expected_single("204"), expected_pair("204", "205"), "invalid held",
                                          expected_single("6"));
        CHECK_OUTPUT(eval_node<Graph>(keys, samples, clock), expected);
    }
}

TEST_CASE("compiled switch: a delta copy of a multi-key window dictionary drops retired keys on next publication")
{
    using namespace hgraph;
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);

    SECTION("rewriting one key drops unrewritten retired keys before later reuse")
    {
        const auto branches = values<Int>(1, none, none, 2, none, none);
        const auto keys = values<Int>(1, 2, 1, -1, 1, 2);
        const auto samples = values<Int>(1, 20, 2, -1, 4, 5);
        const auto expected = values<Str>("{1:1}", "{1:1;2:20}", "{1:1,2;2:20}", "invalid held",
                                          "{1:104}", "{1:104;2:105}");
        CHECK_OUTPUT(eval_node<SwitchMultiKeyBookReplay<ReplaySwitchDeltaOnly>>(branches, keys, samples, clock), expected);
        CHECK_OUTPUT(eval_node<SwitchMultiKeyBookReplay<ForwardSwitchDeltaOnly>>(branches, keys, samples, clock), expected);
    }
    SECTION("writing a new key drops all retired keys and subsequent reuse starts fresh")
    {
        const auto branches = values<Int>(1, none, none, 2, none, none);
        const auto keys = values<Int>(1, 2, 1, -1, 3, 1);
        const auto samples = values<Int>(1, 20, 2, -1, 4, 5);
        const auto expected = values<Str>("{1:1}", "{1:1;2:20}", "{1:1,2;2:20}", "invalid held",
                                          "{3:104}", "{1:105;3:104}");
        CHECK_OUTPUT(eval_node<SwitchMultiKeyBookReplay<ReplaySwitchDeltaOnly>>(branches, keys, samples, clock), expected);
        CHECK_OUTPUT(eval_node<SwitchMultiKeyBookReplay<ForwardSwitchDeltaOnly>>(branches, keys, samples, clock), expected);
    }
    SECTION("publishing an empty dictionary drops all retired keys")
    {
        const auto branches = values<Int>(1, none, 2, none, none, none);
        const auto keys = values<Int>(1, 2, -1, 0, 1, 2);
        const auto samples = values<Int>(1, 20, -1, 0, 4, 5);
        const auto expected = values<Str>("{1:1}", "{1:1;2:20}", "invalid held", "{}",
                                          "{1:104}", "{1:104;2:105}");
        CHECK_OUTPUT(eval_node<SwitchMultiKeyBookReplay<ReplaySwitchDeltaOnly>>(branches, keys, samples, clock), expected);
        CHECK_OUTPUT(eval_node<SwitchMultiKeyBookReplay<ForwardSwitchDeltaOnly>>(branches, keys, samples, clock), expected);
    }
    SECTION("map_ over a switched dictionary rebuilds cleanly after a silent selection")
    {
        stdlib::register_standard_operators();
        const auto branches = values<Int>(1, none, none, 2, none, none);
        const auto keys = values<Int>(1, 2, 1, -1, 1, 2);
        const auto samples = values<Int>(1, 20, 2, -1, 4, 5);
        CHECK_OUTPUT(eval_node<SwitchBookMapped>(branches, keys, samples, clock),
                     values<Str>("{1:1}", "{1:1;2:20}", "{1:1,2;2:20}", "{}", "{1:104}", "{1:104;2:105}"));
    }
}

TEST_CASE("compiled switch: a dictionary with no prior published entries publishes an ordinary first arrival")
{
    using namespace hgraph;
    SECTION("previous branch never published")
    {
        CHECK_OUTPUT(eval_node<SwitchMultiKeyFirstDelta>(values<Int>(1, 2), values<Int>(-1, 1), values<Int>(-1, 3)),
                     values<Bool>(none, true));
    }
    SECTION("previous branch removed its own entry before the switch")
    {
        CHECK_OUTPUT(eval_node<SwitchMultiKeyFirstDelta>(
                         values<Int>(1, none, 2, none), values<Int>(1, 1, -1, 1), values<Int>(1, -1, -1, 4)),
                     values<Bool>(true, false, none, true));
    }
}

TEST_CASE("compiled switch: a checkpointed dictionary owes its replacement after a silent selection",
          "[checkpoint][switch]")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<SwitchMultiKeyCheckpoint>(
                     values<Int>(1, none, none, 2), values<Int>(1, 2, 1, -1), values<Int>(1, 20, 2, -1)),
                 values<Bool>(none, none, none, true));
}

TEMPLATE_TEST_CASE(
    "compiled switch: a key removed in the withdrawal cycle normalizes across checkpoint to match continuous execution",
    "[checkpoint][switch]", SwitchWindowDict, NestedSwitchWindowDict)
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<SwitchSameCycleRemovalCheckpoint<TestType>>(
                     values<Value>(set_delta<Int>({Int{0}}, {}), none, none, none),
                     values<Int>(1, none, 1, none),
                     values<Int>(0, 1, 2, 3)),
                 values<Bool>(none, none, none, true));
}

TEST_CASE("TSD checkpoint: malformed pending-replacement images are refused before mutation", "[checkpoint][switch]")
{
    using namespace hgraph;
    const auto *schema = schema_descriptor<SwitchWindowDict>::ts_meta();
    TSOutput source{schema};
    auto source_data = source.data_view();
    {
        auto dict = source_data.as_dict();
        auto child = dict.begin_mutation(MIN_ST).at(Value{Int{1}}.view());
        child.as_window().begin_mutation(MIN_ST).push(Value{Int{1}}.view());
    }
    const auto withdraw = MIN_ST + MIN_TD;
    {
        auto base = capture_ts_checkpoint(source_data);
        CHECK_FALSE(base.payload.has_value());
    }
    // Capture a valid pending-replacement image by driving a real silent switch.
    TSCheckpointImage valid_pending;
    {
        TSOutput target{schema};
        auto tdata = target.data_view();
        auto child = tdata.as_dict().begin_mutation(MIN_ST).at(Value{Int{1}}.view());
        child.as_window().begin_mutation(MIN_ST).push(Value{Int{1}}.view());
        // Ordinary invalidate must NOT produce a pending-replacement payload.
        REQUIRE(tdata.begin_mutation(withdraw).invalidate());
        const auto ordinary = capture_ts_checkpoint(tdata);
        CHECK_FALSE(ordinary.payload.has_value());
        CHECK(ordinary.keys.empty());
    }
    // Craft pending-replacement image from scratch and mutate each invariant.
    valid_pending.schema = schema;
    valid_pending.last_modified_time = MIN_DT;
    valid_pending.key_set_last_modified_time = MIN_DT;
    valid_pending.payload = Value{true};
    valid_pending.slot_capacity = 1;
    valid_pending.slots = {0};
    valid_pending.keys = {Value{Int{1}}};
    valid_pending.published = {true};
    TSCheckpointImage child_image;
    child_image.schema = schema->element_ts();
    child_image.last_modified_time = MIN_DT;
    valid_pending.children = {std::move(child_image)};

    {
        TSOutput ok_target{schema};
        auto ok_data = ok_target.data_view();
        restore_ts_checkpoint(ok_data, valid_pending);
        CHECK_FALSE(ok_data.has_current_value());
        CHECK(ok_data.as_dict().size() == 0);
    }

    for (int error = 0; error <= 6; ++error)
    {
        auto broken = valid_pending;
        if (error == 0) { broken.payload = Value{Int{1}}; }
        if (error == 1) { broken.payload = Value{false}; }
        if (error == 2) { broken.last_modified_time = withdraw; }
        if (error == 3) { broken.key_set_last_modified_time = withdraw; }
        if (error == 4)
        {
            broken.slots.clear();
            broken.keys.clear();
            broken.children.clear();
            broken.published.clear();
            broken.free_slots = {0};
        }
        if (error == 5) { broken.published[0] = false; }
        if (error == 6) { broken.children[0].last_modified_time = withdraw; }

        TSOutput target{schema};
        auto target_data = target.data_view();
        CHECK_THROWS_AS(restore_ts_checkpoint(target_data, broken), std::invalid_argument);
        CHECK_FALSE(target_data.has_current_value());
        CHECK(target_data.as_dict().size() == 0);
    }
}

TEST_CASE("compiled switch: a delta copy of a plain switched set drops retired members after silent withdrawal")
{
    using namespace hgraph;
    using ReplayGraph = CompiledSwitchSetReplay<ReplaySwitchDeltaOnly>;
    using ForwardGraph = CompiledSwitchSetReplay<ForwardSwitchDeltaOnly>;
    using ChainedGraph = CompiledSwitchSetReplay<ReplaySwitchDeltaOnly, true>;
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);

    SECTION("disjoint set after silent selection")
    {
        const auto branches = values<Int>(1, none, 2, none, none, 1);
        const auto cmds = values<Int>(1, 2, -1, 203, 5, -1);
        const auto expected = values<Str>("{1}", "{1,2}", "invalid held", "{3,4}", "{3,4,5}", "invalid held");
        CHECK_OUTPUT(eval_node<ReplayGraph>(branches, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ForwardGraph>(branches, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ChainedGraph>(branches, cmds, clock), expected);
    }
    SECTION("overlapping set after silent selection")
    {
        const auto branches = values<Int>(1, none, 2, none, none, none);
        const auto cmds = values<Int>(1, 2, -1, 202, 5, 103);
        const auto expected = values<Str>("{1}", "{1,2}", "invalid held", "{2,3}", "{2,3,5}", "{2,5}");
        CHECK_OUTPUT(eval_node<ReplayGraph>(branches, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ForwardGraph>(branches, cmds, clock), expected);
    }
    SECTION("empty set after silent selection drops all retired members")
    {
        const auto branches = values<Int>(1, none, 2, none, none, none);
        const auto cmds = values<Int>(1, 2, -1, 0, 3, 1);
        const auto expected = values<Str>("{1}", "{1,2}", "invalid held", "{}", "{3}", "{1,3}");
        CHECK_OUTPUT(eval_node<ReplayGraph>(branches, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ForwardGraph>(branches, cmds, clock), expected);
    }
    SECTION("identical set and consecutive silent selections")
    {
        const auto branches = values<Int>(1, none, 2, 3, none, none);
        const auto cmds = values<Int>(1, 2, -1, -1, 201, 5);
        const auto expected = values<Str>("{1}", "{1,2}", "invalid held", none, "{1,2}", "{1,2,5}");
        CHECK_OUTPUT(eval_node<ReplayGraph>(branches, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ForwardGraph>(branches, cmds, clock), expected);
    }
    SECTION("dedup, reduce, and map_ over a switched set stay consistent across silent withdrawal")
    {
        stdlib::register_standard_operators();
        const auto branches = values<Int>(1, none, 2, none, none, none);
        const auto cmds = values<Int>(1, 2, -1, 203, 5, 104);
        CHECK_OUTPUT(eval_node<CompiledSwitchSetDedup>(branches, cmds, clock),
                     values<Str>("{1}", "{1,2}", "invalid held", "{3,4}", "{3,4,5}", "{3,5}"));
        CHECK_OUTPUT(eval_node<CompiledSwitchSetReduced>(branches, cmds),
                     values<Int>(1, 3, 0, 7, 12, 8));
        CHECK_OUTPUT(eval_node<CompiledSwitchSetMapped>(branches, cmds, clock),
                     values<Str>("{1:10}", "{1:10;2:20}", "{}", "{3:30;4:40}", "{3:30;4:40;5:50}", "{3:30;5:50}"));
    }
}

TEST_CASE("compiled switch: a set with no prior published members emits no spurious removals")
{
    using namespace hgraph;
    SECTION("previous branch never published")
    {
        CHECK_OUTPUT(eval_node<CompiledSwitchSetDeltaSummary>(values<Int>(1, 2), values<Int>(-1, 3)),
                     values<Str>(none, "+{3}-{}"));
    }
    SECTION("previous branch published empty set")
    {
        CHECK_OUTPUT(eval_node<CompiledSwitchSetDeltaSummary>(values<Int>(1, 2, none), values<Int>(0, -1, 3)),
                     values<Str>("+{}-{}", none, "+{3}-{}"));
    }
    SECTION("previous branch removed its own members before the switch")
    {
        CHECK_OUTPUT(eval_node<CompiledSwitchSetDeltaSummary>(
                         values<Int>(1, none, 2, none), values<Int>(1, 101, -1, 3)),
                     values<Str>("+{1}-{}", "+{}-{1}", none, "+{3}-{}"));
    }
    SECTION("a silent selection's later publication names every member and what it dropped")
    {
        // {7,8}, withdrawn, then {8,9}: readers saw no value in between, so the
        // surviving 8 is an addition too.
        CHECK_OUTPUT(eval_node<CompiledSwitchSetDeltaSummary>(values<Int>(1, 2, none, none),
                                                              values<Int>(207, -1, 208, 108)),
                     values<Str>("+{7,8}-{}", none, "+{8,9}-{7}", "+{}-{8}"));
        // Written and removed again in the publishing cycle.
        CHECK_OUTPUT(eval_node<CompiledSwitchSetDeltaSummary>(values<Int>(1, 2, none),
                                                              values<Int>(207, -1, 307)),
                     values<Str>("+{7,8}-{}", none, "+{8}-{7}"));
    }
    SECTION("non-switch invalidate does not carry retired members across cycles")
    {
        const auto *schema = schema_descriptor<SwitchSet>::ts_meta();
        TSOutput out{schema};
        auto data = out.data_view();
        const auto t1 = MIN_ST;
        const auto t2 = t1 + MIN_TD;
        const auto t3 = t2 + MIN_TD;
        Value init = make_int_set_value({Int{1}, Int{2}});
        static_cast<void>(data.begin_mutation(t1).copy_value_from(init.view()));
        REQUIRE(data.begin_mutation(t2).invalidate());
        const auto ordinary = capture_ts_checkpoint(data);
        CHECK_FALSE(ordinary.payload.has_value());
        CHECK(ordinary.keys.empty());

        Value next = make_int_set_value({Int{3}});
        static_cast<void>(data.begin_mutation(t3).copy_value_from(next.view()));
        TSInput in{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
        in.view(nullptr, t3).bind_output(out.view(t3));
        const auto delta = capture_delta(in.view(nullptr, t3));
        const auto fields = delta.view().as_bundle();
        CHECK(fields.at("added").as_set().size() == 1);
        CHECK(fields.at("added").as_set().contains(Value{Int{3}}.view()));
        CHECK(fields.at("removed").as_set().empty());
    }
}

TEMPLATE_TEST_CASE(
    "compiled switch: a delta copy of a dictionary of sets drops retired members after silent withdrawal",
    "[switch]", SwitchSetDict, SwitchSetBundleDict, NestedSwitchSetDict)
{
    using namespace hgraph;
    using ReplayGraph = CompiledSwitchSetDictReplay<TestType, ReplaySwitchDeltaOnly>;
    using ForwardGraph = CompiledSwitchSetDictReplay<TestType, ForwardSwitchDeltaOnly>;
    using ChainedGraph = CompiledSwitchSetDictReplay<TestType, ReplaySwitchDeltaOnly, true>;
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);

    SECTION("rewriting the same key with a disjoint set after silent selection")
    {
        const auto branches = values<Int>(1, none, none, 2, none, none);
        const auto keys = values<Int>(1, 2, 1, -1, 1, 2);
        const auto cmds = values<Int>(1, 20, 2, -1, 203, 5);
        const auto expected = values<Str>("{1:{1}}", "{1:{1};2:{20}}", "{1:{1,2};2:{20}}", "invalid held",
                                          "{1:{3,4}}", "{1:{3,4};2:{5}}");
        CHECK_OUTPUT(eval_node<ReplayGraph>(branches, keys, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ForwardGraph>(branches, keys, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ChainedGraph>(branches, keys, cmds, clock), expected);
    }
    SECTION("rewriting the same key with an overlapping or empty set after silent selection")
    {
        const auto branches = values<Int>(1, none, 2, none, 3, none);
        const auto keys = values<Int>(1, 1, -1, 1, -1, 1);
        const auto cmds = values<Int>(1, 2, -1, 202, -1, 0);
        const auto expected = values<Str>("{1:{1}}", "{1:{1,2}}", "invalid held", "{1:{2,3}}", "invalid held", "{1:{}}");
        CHECK_OUTPUT(eval_node<ReplayGraph>(branches, keys, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ForwardGraph>(branches, keys, cmds, clock), expected);
    }
    SECTION("publishing a new key or empty dictionary drops retired set keys")
    {
        const auto branches = values<Int>(1, none, 2, none, 3, none);
        const auto keys = values<Int>(1, 2, -1, 3, -1, 0);
        const auto cmds = values<Int>(201, 20, -1, 205, -1, 0);
        const auto expected = values<Str>("{1:{1,2}}", "{1:{1,2};2:{20}}", "invalid held", "{3:{5,6}}",
                                          "invalid held", "{}");
        CHECK_OUTPUT(eval_node<ReplayGraph>(branches, keys, cmds, clock), expected);
        CHECK_OUTPUT(eval_node<ForwardGraph>(branches, keys, cmds, clock), expected);
    }
}

TEST_CASE("compiled switch: in-memory record and replay match live set and set-dict outputs after silent withdrawal")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto clock = values<Int>(0, 1, 2, 3, 4, 5);

    SECTION("plain switched set")
    {
        GlobalContext context;
        record_replay::set_config(context.state().view(), {.backend = std::string{record_replay::MEMORY}});
        const auto branches = values<Int>(1, none, 2, none, 3, none);
        const auto cmds = values<Int>(1, 2, -1, 203, -1, 0);
        const auto expected_live = values<Str>("{1}", "{1,2}", "invalid held", "{3,4}", "invalid held", "{}");
        CHECK_OUTPUT(eval_node<RecordSwitchSetGraph>(branches, cmds, clock), expected_live);
        const auto replayed = eval_node<ReplaySwitchSetGraph>(clock);
        REQUIRE(replayed.size() == 6);
        CHECK(replayed[0] == Str{"{1}"});
        CHECK(replayed[1] == Str{"{1,2}"});
        CHECK(replayed[3] == Str{"{3,4}"});
        CHECK(replayed[5] == Str{"{}"});
    }
    SECTION("dictionary of sets")
    {
        GlobalContext context;
        record_replay::set_config(context.state().view(), {.backend = std::string{record_replay::MEMORY}});
        const auto branches = values<Int>(1, none, none, 2, none, none);
        const auto keys = values<Int>(1, 2, 1, -1, 1, 2);
        const auto cmds = values<Int>(1, 20, 2, -1, 203, 5);
        const auto expected_live = values<Str>("{1:{1}}", "{1:{1};2:{20}}", "{1:{1,2};2:{20}}", "invalid held",
                                               "{1:{3,4}}", "{1:{3,4};2:{5}}");
        CHECK_OUTPUT(eval_node<RecordSwitchSetDictGraph>(branches, keys, cmds, clock), expected_live);
        const auto replayed = eval_node<ReplaySwitchSetDictGraph>(clock);
        REQUIRE(replayed.size() == 6);
        CHECK(replayed[0] == Str{"{1:{1}}"});
        CHECK(replayed[1] == Str{"{1:{1};2:{20}}"});
        CHECK(replayed[2] == Str{"{1:{1,2};2:{20}}"});
        CHECK(replayed[4] == Str{"{1:{3,4}}"});
        CHECK(replayed[5] == Str{"{1:{3,4};2:{5}}"});
    }
}

TEST_CASE("compiled switch: a checkpointed set owes its replacement after a silent selection",
          "[checkpoint][switch]")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<SwitchSetCheckpointGraph>(values<Int>(1, none, 2), values<Int>(1, 2, -1)),
                 values<Bool>(none, none, true));
}

TEMPLATE_TEST_CASE(
    "compiled switch: a set-valued key modified and removed in the withdrawal cycle normalizes across checkpoint",
    "[checkpoint][switch]", SwitchSetDict, NestedSwitchSetDict)
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<SwitchSetSameCycleRemovalCheckpoint<TestType>>(
                     values<Value>(set_delta<Int>({Int{0}}, {}), none, none, none),
                     values<Int>(1, none, 1, none),
                     values<Int>(0, 1, 2, 3)),
                 values<Bool>(none, none, none, true));
}

TEST_CASE(
    "compiled switch: a nested dictionary key erased with its outer key in the withdrawal cycle normalizes across checkpoint",
    "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<SwitchNestedInnerEraseCheckpoint>(
                     values<Value>(set_delta<Int>({Int{0}}, {}), none, none, none),
                     values<Int>(1, none, 1, none),
                     values<Int>(0, 1, 2, 3)),
                 values<Bool>(none, none, none, true));
}

TEST_CASE("TSS checkpoint: malformed pending-replacement images are refused before mutation", "[checkpoint][switch]")
{
    using namespace hgraph;
    const auto *schema = schema_descriptor<SwitchSet>::ts_meta();
    const auto withdraw = MIN_ST + MIN_TD;

    TSCheckpointImage valid_pending;
    valid_pending.schema = schema;
    valid_pending.last_modified_time = MIN_DT;
    valid_pending.payload = Value{true};
    valid_pending.slot_capacity = 1;
    valid_pending.slots = {0};
    valid_pending.keys = {Value{Int{1}}};

    {
        TSOutput ok_target{schema};
        auto ok_data = ok_target.data_view();
        restore_ts_checkpoint(ok_data, valid_pending);
        CHECK_FALSE(ok_data.has_current_value());
        CHECK(ok_data.as_set().size() == 0);
    }

    for (int error = 0; error <= 6; ++error)
    {
        auto broken = valid_pending;
        if (error == 0) { broken.payload = Value{Int{1}}; }
        if (error == 1) { broken.payload = Value{false}; }
        if (error == 2) { broken.last_modified_time = withdraw; }
        if (error == 3)
        {
            broken.slots.clear();
            broken.keys.clear();
            broken.free_slots = {0};
        }
        if (error == 4) { broken.key_set_last_modified_time = withdraw; }
        if (error == 5) { broken.published = {true}; }
        if (error == 6)
        {
            TSCheckpointImage child;
            child.schema = schema_descriptor<TS<Int>>::ts_meta();
            broken.children = {std::move(child)};
        }

        TSOutput target{schema};
        auto target_data = target.data_view();
        CHECK_THROWS_AS(restore_ts_checkpoint(target_data, broken), std::invalid_argument);
        CHECK_FALSE(target_data.has_current_value());
        CHECK(target_data.as_set().size() == 0);
    }
}

TEST_CASE("compiled switch: a checkpointed window owes its replacement after a silent selection")
{
    using namespace hgraph;
    using Graph = CompiledSwitchWindowDelta<CheckpointWithdrawnWindow>;
    CHECK_OUTPUT(eval_node<Graph>(values<Int>(1, none, 2), values<Int>(1, 2, -1)), values<Bool>(none, none, true));
}

TEST_CASE("compiled switch: a window with no previous samples publishes an ordinary first arrival")
{
    using namespace hgraph;
    using Graph = CompiledSwitchWindowDelta<ReadFirstSwitchDelta>;
    CHECK_OUTPUT(eval_node<Graph>(values<Int>(1, 2), values<Int>(-1, 3)), values<Bool>(none, true));
}

TEST_CASE("compiled switch: sink case and fallback can take the selector")
{
    using namespace hgraph;
    switch_sink_values.clear();
    const auto keys = values<Str>(Str{"one"}, Str{"two"});
    CHECK_OUTPUT(eval_node<CompiledSinkSwitch>(keys), keys);
    CHECK(switch_sink_values == std::vector<Str>{"one", "two"});
}

TEST_CASE("compiled switch: deferred branches compose against live global state on each activation")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<ConfiguredSwitchGraph>(
                     values<Bool>(false, true, true, false, true),
                     values<Int>(0, 0, 0, 0, 0)),
                 values<Int>(0, 100, 100, 1, 200));
}

TEST_CASE("compiled switch: deferred branches reject aggregate global-state reads")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    SECTION("size")
    {
        CHECK_THROWS_WITH(eval_node<AggregateReadSwitchGraph<0>>(values<Bool>(true), values<Int>(0)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
    }
    SECTION("as_value")
    {
        CHECK_THROWS_WITH(eval_node<AggregateReadSwitchGraph<1>>(values<Bool>(true), values<Int>(0)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
    }
    SECTION("is_prepared")
    {
        CHECK_THROWS_WITH(eval_node<AggregateReadSwitchGraph<2>>(values<Bool>(true), values<Int>(0)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
    }
    SECTION("copy_from")
    {
        CHECK_THROWS_WITH(eval_node<AggregateReadSwitchGraph<3>>(values<Bool>(true), values<Int>(0)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
    }
}

TEST_CASE("compiled switch: deferred branch checkpoints recover every activation cut", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto enabled = values<Bool>(false, true, true, false, true);
    const auto pulses = values<Int>(0, 0, 0, 0, 0);
    const auto expected = values<Int>(0, 100, 100, 1, 200);

    for (std::size_t cut = 1; cut < enabled.size(); ++cut)
    {
        INFO("checkpoint after input index " << cut - 1);
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        std::size_t commits = 0;
        configure_component_recovery(context.state().view(), {
            .component_id = "configured-switch",
            .load = [&] { return completed; },
            .commit = [&](const auto &image) {
                std::string bytes;
                encode_component_checkpoint(image, bytes);
                completed = decode_component_checkpoint(bytes);
                ++commits;
            }});

        CHECK_OUTPUT(eval_node_with_options<ConfiguredSwitchComponent>(
                         switch_run_window(0, cut),
                         switch_input_slice(enabled, 0, cut),
                         switch_input_slice(pulses, 0, cut)),
                     switch_input_slice(expected, 0, cut));
        REQUIRE(completed);
        CHECK_OUTPUT(eval_node_with_options<ConfiguredSwitchComponent>(
                         switch_run_window(cut, enabled.size()),
                         switch_input_slice(enabled, cut, enabled.size()),
                         switch_input_slice(pulses, cut, pulses.size())),
                     switch_input_slice(expected, cut, expected.size()));
        CHECK(commits == 2);
    }
}

TEST_CASE("compiled switch: Local recovery preserves the owned value for downstream consumers", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto check = []<bool Deferred> {
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        configure_component_recovery(context.state().view(), {
            .component_id = "local-recovery", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        CHECK_OUTPUT(eval_node_with_options<RecoveryLocalComponent<Deferred>>(
                         switch_run_window(0, 1), values<Bool>(true), values<Int>(10), values<Int>(0)),
                     values<Int>(110));
        REQUIRE(completed);
        CHECK_OUTPUT(eval_node_with_options<RecoveryLocalComponent<Deferred>>(
                         switch_run_window(1, 2), values<Bool>(none), values<Int>(none), values<Int>(5)),
                     values<Int>(115));
    };
    SECTION("precompiled") { check.operator()<false>(); }
    SECTION("deferred") { check.operator()<true>(); }
}

TEST_CASE("compiled switch: RefCopy recovery restores tokens without rebinding or ticking", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto check = []<bool Deferred>(Str key, Int expected) {
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        configure_component_recovery(context.state().view(), {
            .component_id = "ref-recovery", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        CHECK_OUTPUT(eval_node_with_options<RecoveryRefRoot<Deferred>>(
                         switch_run_window(0, 1), values<Str>(key)), values<Int>(expected));
        REQUIRE(completed);
        CHECK_OUTPUT(eval_node_with_options<RecoveryRefRoot<Deferred>>(
                         switch_run_window(1, 2), values<Str>(none)), values<Int>(none));
    };
    SECTION("active REF") { check.operator()<true>(Str{"ref"}, Int{1}); }
    SECTION("deferred plain value") { check.operator()<true>(Str{"value"}, Int{2}); }
    SECTION("precompiled plain value") { check.operator()<false>(Str{"value"}, Int{2}); }
}

TEST_CASE("compiled switch: deferred forwarding terminals require preservation and recover downstream", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    SECTION("missing declaration is rejected")
    {
        GlobalContext context;
        configure_component_recovery(context.state().view(), {
            .component_id = "forwarding-rejection", .commit = [](const auto &) {}});
        CHECK_THROWS_WITH(eval_node_with_options<RejectedForwardingComponent>(
                              switch_run_window(0, 1), values<Bool>(true), values<Int>(25), values<Str>("x")),
                          Catch::Matchers::ContainsSubstring("preserve_terminal"));
    }
    SECTION("preserved terminal restores downstream output")
    {
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        configure_component_recovery(context.state().view(), {
            .component_id = "forwarding-recovery", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        CHECK_OUTPUT(eval_node_with_options<DeferredForwardingComponent<true>>(
                         switch_run_window(0, 1), values<Bool>(true),
                         values<Value>(dict_delta<Str, TS<Int>>({{"a", 25}})), values<Int>(0)),
                     values<Int>(25));
        REQUIRE(completed);
        CHECK_OUTPUT(eval_node_with_options<DeferredForwardingComponent<true>>(
                         switch_run_window(1, 2), values<Bool>(none), values<Value>(none), values<Int>(5)),
                     values<Int>(30));
    }
}

TEST_CASE("compiled switch: precompiled pass-through recovery has a managed terminal identity", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> completed;
    configure_component_recovery(context.state().view(), {
        .component_id = "pass-through-recovery", .load = [&] { return completed; },
        .commit = [&](const auto &image) { completed = image; }});
    CHECK_OUTPUT(eval_node_with_options<PrecompiledPassThroughComponent>(
                     switch_run_window(0, 1), values<Bool>(true), values<Int>(10), values<Int>(0)),
                 values<Int>(10));
    REQUIRE(completed);
    CHECK_OUTPUT(eval_node_with_options<PrecompiledPassThroughComponent>(
                     switch_run_window(1, 2), values<Bool>(none), values<Int>(none), values<Int>(5)),
                 values<Int>(15));
}

TEST_CASE("compiled switch: prepared entries replay onto a fresh recovery context", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto run = [](std::size_t begin, const std::vector<std::optional<Bool>> &keys) {
        Wiring w;
        auto key = wire<stdlib::replay_impl, TS<Bool>>(w, Str{"key"});
        auto output = PreparedEntryComponent::compose(w, key);
        wire<stdlib::null_sink>(w, output);
        GraphBuilder builder = std::move(w).finish();
        set_replay_values(builder.global_state(), "key", keys);
        GraphExecutorBuilder executor_builder;
        executor_builder.graph_builder(std::move(builder))
            .start_time(MIN_ST + MIN_TD * static_cast<Int>(begin))
            .end_time(MIN_ST + MIN_TD * static_cast<Int>(begin + keys.size()));
        auto executor = executor_builder.make_executor();
        executor.view().run();
        CHECK(executor.view().graph().global_state().is_prepared("prep_key"));
    };
    std::optional<ComponentCheckpoint> completed;
    {
        GlobalContext context;
        configure_component_recovery(context.state().view(), {
            .component_id = "prepared-entry-recovery", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        run(0, values<Bool>(true));
    }
    REQUIRE(completed);
    {
        GlobalContext context;
        configure_component_recovery(context.state().view(), {
            .component_id = "prepared-entry-recovery", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        run(1, values<Bool>(none));
    }
}

TEST_CASE("compiled switch: deferred function identity is stable for plain function pointers", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    std::optional<ComponentCheckpoint> completed;
    {
        GlobalContext context;
        configure_component_recovery(context.state().view(), {
            .component_id = "function-pointer-recovery", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        CHECK_OUTPUT(eval_node_with_options<FunctionPointerComponent<false>>(
                         switch_run_window(0, 1), values<Bool>(true)), values<Int>(1));
    }
    REQUIRE(completed);
    {
        GlobalContext context;
        configure_component_recovery(context.state().view(), {
            .component_id = "function-pointer-recovery", .load = [&] { return completed; },
            .commit = [](const auto &) {}});
        CHECK_THROWS_WITH(eval_node_with_options<FunctionPointerComponent<true>>(
                              switch_run_window(1, 2), values<Bool>(none)),
                          Catch::Matchers::ContainsSubstring("incompatible component"));
    }
}

TEST_CASE("compiled switch: custom checkpoint state is validated", "[checkpoint][switch]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto capture = []<bool Deferred> {
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        configure_component_recovery(context.state().view(), {
            .component_id = "local-recovery", .load = [&] { return completed; },
            .commit = [&](const auto &image) { completed = image; }});
        CHECK_OUTPUT(eval_node_with_options<RecoveryLocalComponent<Deferred>>(
                         switch_run_window(0, 1), values<Bool>(true), values<Int>(10), values<Int>(0)),
                     values<Int>(110));
        REQUIRE(completed);
        return completed;
    };
    const auto restore = []<bool Deferred>(const std::optional<ComponentCheckpoint> &completed,
                                           std::string_view expected) {
        GlobalContext context;
        configure_component_recovery(context.state().view(), {
            .component_id = "local-recovery", .load = [&] { return completed; },
            .commit = [](const auto &) {}});
        CHECK_THROWS_WITH(eval_node_with_options<RecoveryLocalComponent<Deferred>>(
                              switch_run_window(1, 2), values<Bool>(none), values<Int>(none), values<Int>(5)),
                          Catch::Matchers::ContainsSubstring(std::string{expected}));
    };
    const auto mutate_switch = [](ComponentCheckpoint &checkpoint, auto &&mutation) {
        for (auto &node : checkpoint.graph.nodes) {
            if (!node.custom.children.empty()) {
                mutation(node.custom);
                return;
            }
        }
        FAIL("switch checkpoint child not found");
    };

    SECTION("precompiled branch rejects composition state")
    {
        auto completed = capture.operator()<false>();
        mutate_switch(*completed, [](NodeCheckpointState &state) { state.payload = Value{Int{1}}; });
        restore.operator()<false>(completed, "precompiled switch child has unexpected composition state");
    }
    SECTION("deferred branch rejects non-map state")
    {
        auto completed = capture.operator()<true>();
        mutate_switch(*completed, [](NodeCheckpointState &state) { state.payload = Value{Int{1}}; });
        restore.operator()<true>(completed, "deferred switch child requires a composition-state map");
    }
    SECTION("unexpected endpoints are rejected")
    {
        auto completed = capture.operator()<false>();
        mutate_switch(*completed, [](NodeCheckpointState &state) { state.endpoints.emplace_back(); });
        restore.operator()<false>(completed, "switch image has unexpected endpoints");
    }
}

namespace
{
    struct ForwardedCancelSetProducer
    {
        static constexpr auto name = "switch_forwarded_cancel_set_producer";
        static void eval(In<"step", TS<Int>> step, Out<TSS<Int>> out)
        {
            if (step.value() == 1) { out.add(5); return; }
            const auto prior = out.last_modified_time();
            CAPTURE(step.value());
            const auto now = out.evaluation_time();
            switch (step.value())
            {
            case 2: REQUIRE(out.remove(5)); break;
            case 3: apply_current_value(out.base(), make_int_set_value({5, 8}).view()); break;
            case 6: case 8: apply_delta(out.base(), set_delta<Int>({8}, {}).view()); break;
            case 7: apply_observed_delta(out.base(), set_delta<Int>({8}, {}).view()); break;
            case 9: out.begin_mutation(now).touch(); break;
            default: REQUIRE(out.add(8)); break;
            }
            CHECK(out.modified());
            CHECK(out.last_modified_time() == now);
            if (step.value() == 9)
            {
                CHECK(std::ranges::empty(out.added()));
                CHECK(std::ranges::empty(out.removed()));
                return;
            }
            if (step.value() != 2)
            {
                const auto added = out.added();
                REQUIRE_FALSE(std::ranges::empty(added));
                CHECK((*added.begin()).checked_as<Int>() == 8);
            }
            switch (step.value())
            {
            case 2: REQUIRE(out.add(5)); break;
            case 3: apply_current_value(out.base(), make_int_set_value({5}).view()); break;
            case 4: (void)out.begin_mutation(now).copy_value_from(make_int_set_value({5}).view()); break;
            case 5: (void)out.base().begin_mutation(now).move_value_from(make_int_set_value({5})); break;
            case 6: apply_delta(out.base(), set_delta<Int>({}, {8}).view()); break;
            case 7: apply_observed_delta(out.base(), set_delta<Int>({}, {8}).view()); break;
            case 8:
                apply_delta(out.base(), set_delta<Int>({9}, {8}).view());
                REQUIRE(out.modified());
                REQUIRE_FALSE(std::ranges::empty(out.added()));
                CHECK((*out.added().begin()).checked_as<Int>() == 9);
                return;
            }
            CHECK_FALSE(out.modified());
            CHECK(out.last_modified_time() == prior);
        }
    };

    struct ForwardedSetObserver
    {
        static void eval(In<"step", TS<Int>> step, In<"members", TSS<Int>, InputActivity::Passive> members)
        {
            // Check the forwarding endpoint even on ticks where the producer
            // it exposes is quiet and would not schedule this sibling.
            const bool changed = step.value() == 1 || step.value() == 8 || step.value() == 9;
            CHECK(members.modified() == changed);
            CHECK(members.base().bound_output().modified() == changed);
        }
    };

    struct ForwardedSetWakeProbe
    {
        static void eval(In<"members", TSS<Int>> members, State<Int> wakes)
        {
            wakes.set(wakes.get() + 1);
            REQUIRE(members.modified());
            if (members.contains(9)) { CHECK(wakes.get() == 3); }
            else if (members.added().empty()) { CHECK(wakes.get() == 2); }
            else { CHECK(wakes.get() == 1); }
        }
    };

    struct ForwardedSetBranch
    {
        static Port<TSS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto members = wire<ForwardedCancelSetProducer>(w, step);
            wire<ForwardedSetObserver>(w, step, members);
            wire<ForwardedSetWakeProbe>(w, members);
            return members;
        }
    };

    struct ForwardedCancelSetGraph
    {
        static Port<TSS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step)
        {
            return wire<stdlib::switch_>(
                       w, key, stdlib::switch_cases({{Value{Str{"a"}}, fn<ForwardedSetBranch>()}}), step)
                .as<TSS<Int>>();
        }
    };

    struct ForwardedCancelDictProducer
    {
        static constexpr auto name = "switch_forwarded_cancel_dict_producer";
        static void eval(In<"step", TS<Int>> step, Out<TSD<Str, TS<Int>>> out)
        {
            switch (step.value())
            {
            case 1:
                out.set(Str{"held"}, Int{10});
                REQUIRE(out.modified());
                REQUIRE(out.key_set().modified());
                return;
            case 2:
                out.set(Str{"tmp"}, Int{1});
                REQUIRE(out.modified());
                REQUIRE(out.key_set().modified());
                REQUIRE(out.erase(Str{"tmp"}));
                REQUIRE_FALSE(out.modified());
                REQUIRE_FALSE(out.key_set().modified());
                return;
            case 3:
                (void)out[Str{"ghost"}];
                REQUIRE(out.erase(Str{"ghost"}));
                REQUIRE_FALSE(out.modified());
                REQUIRE_FALSE(out.key_set().modified());
                return;
            case 4:
                out.set(Str{"held"}, Int{20});
                out.set(Str{"tmp"}, Int{2});
                REQUIRE(out.erase(Str{"tmp"}));
                REQUIRE(out.modified());
                REQUIRE_FALSE(out.key_set().modified());
                return;
            case 5:
                out.set(Str{"a"}, Int{1});
                out.set(Str{"b"}, Int{2});
                REQUIRE(out.erase(Str{"a"}));
                REQUIRE(out.erase(Str{"b"}));
                REQUIRE_FALSE(out.modified());
                REQUIRE_FALSE(out.key_set().modified());
                return;
            case 6:
            {
                const auto prior_keys = out.key_set().last_modified_time();
                const auto update = dict_delta<Str, TS<Int>>({{Str{"held"}, Int{20}}});
                apply_current_value(out.base(), update.view().as_bundle().at("modified"));
                CHECK(out.modified());
                CHECK(out.last_modified_time() == out.evaluation_time());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                const auto delta = out.base().delta_value();
                REQUIRE(delta.has_value());
                CHECK((delta == update.view()));
                return;
            }
            case 7:
                out.clear();
                return;
            case 8:
            {
                const auto prior = out.last_modified_time();
                const auto prior_keys = out.key_set().last_modified_time();
                const auto insert = dict_delta<Str, TS<Int>>({{Str{"tmp"}, Int{11}}});
                apply_current_value(out.base(), insert.view().as_bundle().at("modified"));
                REQUIRE(out.modified());
                REQUIRE(out.key_set().modified());

                const auto remove = dict_delta<Str, TS<Int>>({}, {Str{"tmp"}});
                const auto missing = dict_delta<Str, TS<Int>>({}, {Str{"missing"}});
                const auto *schema = out.base().data_view().schema()->authored_delta_schema;
                BundleBuilder delta{ValuePlanFactory::instance().type_for(schema)};
                delta.set("removed", remove.view().as_bundle().at("removed"));
                delta.set("modified", remove.view().as_bundle().at("modified"));
                delta.set("removed_strict", missing.view().as_bundle().at("removed"));
                CHECK_THROWS_AS(apply_delta(out.base(), delta.build().view()), std::runtime_error);
                CHECK_FALSE(out.contains(Str{"tmp"}));
                CHECK_FALSE(out.modified());
                CHECK(out.last_modified_time() == prior);
                CHECK_FALSE(out.base().delta_value().has_value());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                return;
            }
            default:
                return;
            }
        }
    };

    struct ForwardedCancelDictWakeProbe
    {
        static constexpr auto name = "switch_forwarded_cancel_dict_wake_probe";
        static void eval(In<"dict", TSD<Str, TS<Int>>, InputValidity::Unchecked> dict,
                         State<Int> wakes, Out<TS<Int>> out)
        {
            wakes.set(wakes.get() + 1);
            REQUIRE(dict.valid());
            REQUIRE(dict.modified());
            out.set(wakes.get());
        }
    };

    struct ForwardedCancelKeySetWakeProbe
    {
        static constexpr auto name = "switch_forwarded_cancel_key_set_wake_probe";
        static void eval(In<"dict", TSD<Str, TS<Int>>, InputActivity::Structural, InputValidity::Unchecked> dict,
                         State<Int> wakes, Out<TS<Int>> out)
        {
            wakes.set(wakes.get() + 1);
            REQUIRE(dict.valid());
            REQUIRE(dict.data_view().key_set().modified(dict.evaluation_time()));
            out.set(wakes.get());
        }
    };

    struct ForwardedCancelSwitchGraph
    {
        static constexpr auto name = "switch_forwarded_cancel_graph";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step)
        {
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases({{Value{Str{"a"}}, fn<ForwardedCancelDictProducer>()}}),
                       step)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct ForwardedCancelSwitchDictWakeGraph
    {
        static constexpr auto name = "switch_forwarded_cancel_dict_wake_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step)
        {
            return wire<ForwardedCancelDictWakeProbe>(w, wire<ForwardedCancelSwitchGraph>(w, key, step));
        }
    };

    struct ForwardedCancelSwitchKeySetWakeGraph
    {
        static constexpr auto name = "switch_forwarded_cancel_key_set_wake_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step)
        {
            return wire<ForwardedCancelKeySetWakeProbe>(w, wire<ForwardedCancelSwitchGraph>(w, key, step));
        }
    };

    using MappedCancelDict = TSD<Str, TSD<Str, TS<Int>>>;

    struct ForwardedCancelMapGraph
    {
        static constexpr auto name = "map_forwarded_cancel_graph";
        static Port<MappedCancelDict> compose(Wiring &w, Port<TSD<Str, TS<Int>>> steps)
        {
            return wire<stdlib::map_>(w, fn<ForwardedCancelDictProducer>(), steps).as<MappedCancelDict>();
        }
    };

    struct ForwardedCancelMapWakeProbe
    {
        static constexpr auto name = "map_forwarded_cancel_wake_probe";
        static void eval(In<"dict", MappedCancelDict, InputValidity::Unchecked> dict,
                         State<Int> wakes, Out<TS<Int>> out)
        {
            wakes.set(wakes.get() + 1);
            REQUIRE(dict.valid());
            REQUIRE(dict.modified());
            out.set(wakes.get());
        }
    };

    struct ForwardedCancelMapWakeGraph
    {
        static constexpr auto name = "map_forwarded_cancel_wake_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> steps)
        {
            return wire<ForwardedCancelMapWakeProbe>(w, wire<ForwardedCancelMapGraph>(w, steps));
        }
    };

    struct ForwardedCancelNestedProducer
    {
        static constexpr auto name = "switch_forwarded_cancel_nested_producer";
        static void eval(In<"step", TS<Int>> step, Out<MappedCancelDict> out)
        {
            switch (step.value())
            {
            case 1:
                out[Str{"outer"}].set(Str{"held"}, Int{10});
                return;
            case 2:
                out[Str{"outer"}].set(Str{"tmp"}, Int{1});
                REQUIRE(out[Str{"outer"}].erase(Str{"tmp"}));
                REQUIRE_FALSE(out.modified());
                return;
            case 3:
                out[Str{"outer"}].set(Str{"held"}, Int{20});
                return;
            case 4:
                out[Str{"outer"}].clear();
                return;
            case 5:
            case 6:
            case 7:
            case 8:
            {
                const auto prior = out.last_modified_time();
                const auto insert = dict_delta<Str, TS<Int>>({{Str{"tmp"}, Int{1}}});
                const auto inner = insert.view().as_bundle().at("modified");
                const Value outer{Str{"outer"}};
                MapBuilder whole{outer.view().binding(), inner.binding()};
                whole.set_item(outer.view(), inner);
                apply_current_value(out.base(), whole.build().view());
                CHECK(out.modified());
                CHECK_FALSE(out.key_set().modified());

                if (step.value() == 5)
                {
                    const auto remove = dict_delta<Str, TS<Int>>({}, {Str{"tmp"}});
                    apply_delta(out.base(), dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"outer"}, remove}}).view());
                }
                else { REQUIRE(out[Str{"outer"}].erase(Str{"tmp"})); }
                CHECK_FALSE(out.modified());
                CHECK(out.last_modified_time() == prior);
                CHECK_FALSE(out.base().delta_value().has_value());
                CHECK_FALSE(out.key_set().modified());

                if (step.value() >= 7)
                {
                    const auto edit = dict_delta<Str, TS<Int>>({{Str{"kept"}, Int{22}}});
                    auto child = out[Str{"outer"}];
                    if (step.value() == 7) { child.set(Str{"kept"}, Int{22}); }
                    else { apply_delta(child.base(), edit.view()); }
                    CHECK(child.modified());
                    CHECK(out.modified());
                    CHECK(out.last_modified_time() == out.evaluation_time());
                    CHECK_FALSE(out.key_set().modified());
                    const auto expected = dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"outer"}, edit}});
                    const auto delta = out.base().delta_value();
                    CHECK(delta.has_value());
                    if (delta.has_value()) { CHECK((delta == expected.view())); }
                }
                return;
            }
            default:
                return;
            }
        }
    };

    struct ForwardedCancelNestedSwitchGraph
    {
        static constexpr auto name = "switch_forwarded_cancel_nested_graph";
        static Port<MappedCancelDict> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step)
        {
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases({{Value{Str{"a"}}, fn<ForwardedCancelNestedProducer>()}}),
                       step)
                .as<MappedCancelDict>();
        }
    };

    using FixedListBook = TSD<Str, TSL<TS<Int>, 2>>;

    struct RejectedListWriter
    {
        static void eval(In<"step", TS<Int>> step, Out<FixedListBook> out)
        {
            if (step.value() == 1) { out.clear(); return; }
            const Value key{Str{"new"}};
            ListBuilder list{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())};
            list.push_back(Int{1});
            const auto short_list = list.build();
            MapBuilder whole{key.view().binding(), short_list.view().binding()};
            whole.set_item(key.view(), short_list.view());
            CHECK_THROWS_AS(apply_current_value(out.base(), whole.build().view()), std::invalid_argument);
            // Insertion precedes the child write. The failed child stays invalid,
            // but the successful membership change is visible immediately.
            CHECK(out.contains(Str{"new"}));
            CHECK_FALSE(out.all_valid());
            CHECK(out.modified());
            CHECK(out.last_modified_time() == out.evaluation_time());
            CHECK(out.base().delta_value().has_value());
            CHECK(out.key_set().modified());
        }
    };

    struct RejectedListSwitch
    {
        static Port<FixedListBook> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step)
        {
            return wire<stdlib::switch_>(
                       w, key, stdlib::switch_cases({{Value{Str{"a"}}, fn<RejectedListWriter>()}}), step)
                .as<FixedListBook>();
        }
    };
}  // namespace

TEST_CASE("compiled switch: forwarded TSS writes cancel before publication", "[switch][tss]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ForwardedCancelSetGraph>(values<Str>(Str{"a"}, none, none, none, none, none, none, none, none),
                                                   values<Int>(1, 2, 3, 4, 5, 6, 7, 9, 8)),
                 values<Value>(set_delta<Int>({5}, {}), none, none, none, none, none, none,
                               set_delta<Int>({}, {}), set_delta<Int>({9}, {})));
}

TEST_CASE("compiled switch: a held-key whole TSD write is visible before the branch returns", "[switch][tsd]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    const auto keys = values<Str>(Str{"a"}, none);
    const auto steps = values<Int>(1, 6);
    CHECK_OUTPUT(eval_node<ForwardedCancelSwitchGraph>(keys, steps),
                 values<Value>(dict_delta<Str, TS<Int>>({{Str{"held"}, Int{10}}}),
                               dict_delta<Str, TS<Int>>({{Str{"held"}, Int{20}}})));
    CHECK_OUTPUT(eval_node<ForwardedCancelSwitchDictWakeGraph>(keys, steps), values<Int>(1, 2));
    CHECK_OUTPUT(eval_node<ForwardedCancelSwitchKeySetWakeGraph>(keys, steps), values<Int>(1, none));
}

TEST_CASE("a nested whole TSD write cancels through a root delta or child erase", "[switch][tsd]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    const auto initial = dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"outer"}, dict_delta<Str, TS<Int>>({})}});
    const auto steps = values<Int>(4, 5, 6);
    CHECK_OUTPUT(eval_node<ForwardedCancelNestedProducer>(steps), values<Value>(initial, none, none));
    CHECK_OUTPUT(eval_node<ForwardedCancelNestedSwitchGraph>(values<Str>(Str{"a"}, none, none), steps),
                 values<Value>(initial, none, none));
}

TEST_CASE("a surviving nested edit after whole TSD cancellation is visible immediately", "[switch][tsd]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto initial = dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"outer"}, dict_delta<Str, TS<Int>>({})}});
    const auto edit = dict_delta<Str, TS<Int>>({{Str{"kept"}, Int{22}}});
    const auto expected = dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"outer"}, edit}});
    for (Int step : {7, 8})
    {
        CAPTURE(step);
        const auto steps = values<Int>(4, step);
        CHECK_OUTPUT(eval_node<ForwardedCancelNestedProducer>(steps), values<Value>(initial, expected));
        CHECK_OUTPUT(eval_node<ForwardedCancelNestedSwitchGraph>(values<Str>(Str{"a"}, none), steps),
                     values<Value>(initial, expected));
    }
}

TEST_CASE("a caught strict removal after whole TSD cancellation leaves no tick", "[switch][tsd]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto steps = values<Int>(7, 8);
    const auto keys = values<Str>(Str{"a"}, none);
    const auto empty = dict_delta<Str, TS<Int>>({});
    CHECK_OUTPUT(eval_node<ForwardedCancelDictProducer>(steps), values<Value>(empty, none));
    CHECK_OUTPUT(eval_node<ForwardedCancelSwitchGraph>(keys, steps), values<Value>(empty, none));
    CHECK_OUTPUT(eval_node<ForwardedCancelSwitchDictWakeGraph>(keys, steps), values<Int>(1, none));
    CHECK_OUTPUT(eval_node<ForwardedCancelSwitchKeySetWakeGraph>(keys, steps), values<Int>(1, none));
}

TEST_CASE("a rejected fixed-list child leaves the surviving TSD insertion visible", "[switch][tsd]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    const auto empty = dict_delta<Str, TSL<TS<Int>, 2>>({});
    const auto steps = values<Int>(1, 2);
    CHECK_OUTPUT(eval_node<RejectedListWriter>(steps), values<Value>(empty, empty));
    CHECK_OUTPUT(eval_node<RejectedListSwitch>(values<Str>(Str{"a"}, none), steps), values<Value>(empty, empty));
}

TEST_CASE("compiled switch and map: forwarded TSD output cancellation does not tick or wake consumers",
          "[switch][map][tsd]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    const auto d10 = dict_delta<Str, TS<Int>>({{Str{"held"}, Int{10}}});
    const auto d20 = dict_delta<Str, TS<Int>>({{Str{"held"}, Int{20}}});

    CHECK_OUTPUT(
        eval_node<ForwardedCancelSwitchGraph>(values<Str>(Str{"a"}, none, none, none, none),
                                              values<Int>(1, 2, 3, 4, 5)),
        values<Value>(d10, none, none, d20, none));
    CHECK_OUTPUT(
        eval_node<ForwardedCancelSwitchDictWakeGraph>(values<Str>(Str{"a"}, none, none, none, none),
                                                      values<Int>(1, 2, 3, 4, 5)),
        values<Int>(1, none, none, 2, none));
    CHECK_OUTPUT(
        eval_node<ForwardedCancelSwitchKeySetWakeGraph>(values<Str>(Str{"a"}, none, none, none, none),
                                                        values<Int>(1, 2, 3, 4, 5)),
        values<Int>(1, none, none, none, none));

    const auto nested10 = dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"outer"}, d10}});
    const auto nested20 = dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"outer"}, d20}});
    CHECK_OUTPUT(
        eval_node<ForwardedCancelNestedSwitchGraph>(values<Str>(Str{"a"}, none, none),
                                                    values<Int>(1, 2, 3)),
        values<Value>(nested10, none, nested20));

    const std::vector<std::optional<Value>> map_steps{
        dict_delta<Str, TS<Int>>({{Str{"m1"}, Int{1}}, {Str{"m2"}, Int{1}}}),
        dict_delta<Str, TS<Int>>({{Str{"m1"}, Int{2}}, {Str{"m2"}, Int{3}}}),
        dict_delta<Str, TS<Int>>({{Str{"m1"}, Int{4}}, {Str{"m2"}, Int{2}}}),
        dict_delta<Str, TS<Int>>({{Str{"m1"}, Int{5}}}),
    };
    const auto map_first =
        dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"m1"}, d10}, {Str{"m2"}, d10}});
    const auto map_third =
        dict_delta<Str, TSD<Str, TS<Int>>>({{Str{"m1"}, d20}});
    CHECK_OUTPUT(eval_node<ForwardedCancelMapGraph>(map_steps),
                 values<Value>(map_first, none, map_third, none));
    CHECK_OUTPUT(eval_node<ForwardedCancelMapWakeGraph>(map_steps),
                 values<Int>(1, none, 2, none));
}

TEST_CASE("direct deferred switch_node validates callback bindings on activation and restore and requires checkpoint_signature",
          "[switch][deferred][checkpoint]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    enum class BadBranchShape
    {
        ValidConst,
        SinkMissingOutput,
        EmptyInputSourcePath,
        OutOfRangeInputSourcePath,
        OutOfRangeInputTargetNode,
        IncompatibleOutputSchema,
    };

    struct DirectBranchSink
    {
        static void eval(In<"x", TS<Int>>) {}
    };

    struct DirectBranchSinkGraph
    {
        static void compose(Wiring &w, Port<TS<Int>> x) { wire<DirectBranchSink>(w, x); }
    };

    struct DirectBranchWrongOutput
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>>)
        {
            return wire<stdlib::const_, TS<Str>>(w, Str{"wrong"});
        }
    };

    struct DirectBranchPassInt
    {
        static void eval(In<"x", TS<Int>> x, Out<TS<Int>> out) { out.set(x.value() + 10); }
    };

    struct DirectBranchPassIntGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<DirectBranchPassInt>(w, x); }
    };

    const auto make_branch_spec = [](GlobalStateView state, BadBranchShape shape,
                                     std::string_view component = {}) -> SingleNestedGraphNodeSpec {
        Wiring live = Wiring::live_subgraph(state);
        if (!component.empty()) { static_cast<void>(live.checkpoint_component(std::string{component})); }
        CompiledSubGraph compiled = [&] {
            if (shape == BadBranchShape::SinkMissingOutput)
            {
                return compile_subgraph<DirectBranchSinkGraph>(live);
            }
            if (shape == BadBranchShape::IncompatibleOutputSchema)
            {
                return compile_subgraph<DirectBranchWrongOutput>(live);
            }
            return compile_subgraph<DirectBranchPassIntGraph>(live);
        }();
        SingleNestedGraphNodeSpec result;
        result.graph_builder = std::move(compiled.graph_builder);
        result.input_bindings = std::move(compiled.input_bindings);
        result.output_binding = std::move(compiled.output_binding);
        // Shift boundary ordinal 0 -> outer switch input 1 (skipping key at 0).
        for (auto &binding : result.input_bindings)
        {
            if (!binding.source_path.empty()) { binding.source_path[0] += 1; }
        }
        switch (shape)
        {
            case BadBranchShape::ValidConst:
            case BadBranchShape::SinkMissingOutput:
            case BadBranchShape::IncompatibleOutputSchema:
                break;
            case BadBranchShape::EmptyInputSourcePath:
                result.input_bindings.front().source_path = std::vector<std::size_t>{};
                break;
            case BadBranchShape::OutOfRangeInputSourcePath:
                result.input_bindings.front().source_path = {99};
                break;
            case BadBranchShape::OutOfRangeInputTargetNode:
                result.input_bindings.front().target.node = result.graph_builder.node_count() + 1;
                break;
        }
        return result;
    };

    struct DirectSwitchSite {};

    const auto wire_direct_switch = [&](Wiring &w, Port<TS<Int>> key, Port<TS<Int>> value,
                                        SwitchOutputMode mode, BadBranchShape branch0_shape,
                                        BadBranchShape branch1_shape, std::string sig0,
                                        std::string sig1, bool as_default = false) -> Port<TS<Int>> {
        auto &registry = TypeRegistry::instance();
        const auto *int_ts = ts_type<TS<Int>>();
        const auto *input_schema = registry.un_named_tsb({{"key", int_ts}, {"0", int_ts}});
        std::vector<WiringPortRef> inputs{key.erased(), value.erased()};

        NodeTypeMetaData meta;
        meta.display_name = "direct_deferred_switch";
        meta.input_schema = input_schema;
        meta.output_schema = int_ts;

        SwitchNodeSpec spec;
        spec.output_mode = mode;
        const std::string component{w.checkpoint_component()};

        const auto make_branch = [&](Int k, BadBranchShape shape, std::string sig) {
            SwitchBranch branch;
            branch.key = Value{k};
            branch.deferred = true;
            branch.takes_key = false;
            branch.deferred_input_schemas = {int_ts};
            branch.deferred_output_schema = int_ts;
            branch.preserve_terminal = (mode == SwitchOutputMode::Forwarding);
            branch.checkpoint_signature = std::move(sig);
            branch.compose = [&, shape, mode, component](GlobalStateView state) {
                auto built = make_branch_spec(state, shape, component);
                if (mode == SwitchOutputMode::Local && built.output_binding.has_value() &&
                    shape != BadBranchShape::IncompatibleOutputSchema)
                {
                    built.graph_builder.node_at(built.output_binding->source.node)
                        .output_endpoint(forwarding_output_endpoint_schema(ts_type<TS<Int>>()));
                }
                return built;
            };
            return branch;
        };

        spec.branches.push_back(make_branch(0, branch0_shape, std::move(sig0)));
        if (as_default)
        {
            spec.default_branch = make_branch(1, branch1_shape, std::move(sig1));
        }
        else
        {
            spec.branches.push_back(make_branch(1, branch1_shape, std::move(sig1)));
        }

        NodeBuilder builder = switch_node(std::move(meta), std::move(spec));
        builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
            input_schema, std::span<const WiringPortRef>{inputs}));
        Value scalars = builder.scalars();
        return Port<TS<Int>>{
            w, w.add_unique_node(typeid(DirectSwitchSite), std::move(builder),
                                 std::span<const WiringPortRef>{inputs}, std::move(scalars))};
    };

    SECTION("direct switch_node activation rejects sink and invalid callback bindings before switching")
    {
        for (const auto mode : {SwitchOutputMode::Forwarding, SwitchOutputMode::Local})
        {
            for (const auto bad_shape : {BadBranchShape::SinkMissingOutput, BadBranchShape::EmptyInputSourcePath,
                                         BadBranchShape::OutOfRangeInputSourcePath,
                                         BadBranchShape::OutOfRangeInputTargetNode,
                                         BadBranchShape::IncompatibleOutputSchema})
            {
                Wiring w;
                auto key = wire<stdlib::replay_impl, TS<Int>>(w, Str{"key"});
                auto val = wire<stdlib::replay_impl, TS<Int>>(w, Str{"val"});
                auto out = wire_direct_switch(w, key, val, mode, BadBranchShape::ValidConst, bad_shape, "", "");
                wire<stdlib::dense_record_impl>(w, out, Str{"out"});
                GraphBuilder builder = std::move(w).finish();
                // First tick activates valid branch 0; second tick switches to invalid branch 1.
                set_replay_values(builder.global_state(), "key", values<Int>(0, 1));
                set_replay_values(builder.global_state(), "val", values<Int>(5, 6));
                GraphExecutorBuilder exec_builder;
                exec_builder.graph_builder(std::move(builder))
                    .start_time(MIN_ST)
                    .end_time(MIN_ST + MIN_TD * 2);
                auto executor = exec_builder.make_executor();
                CHECK_THROWS_WITH(executor.view().run(), Catch::Matchers::ContainsSubstring("switch_node branch "));
                const auto recorded =
                    get_recorded_deltas(executor.view().graph().global_state(), "out", DenseBufferLayout::Typed);
                REQUIRE(recorded.size() == 1);
                REQUIRE(recorded[0].has_value());
                CHECK(recorded[0]->view().checked_as<Int>() == 15);
            }
        }
    }

    SECTION("direct switch_node checkpoint restore rejects sink and invalid callback bindings before installing")
    {
        using WireSwitchFn = std::function<Port<TS<Int>>(Wiring &, Port<TS<Int>>, Port<TS<Int>>, SwitchOutputMode,
                                                         BadBranchShape, BadBranchShape, std::string, std::string, bool)>;
        static SwitchOutputMode current_mode = SwitchOutputMode::Forwarding;
        static BadBranchShape current_branch0_shape = BadBranchShape::ValidConst;
        static const WireSwitchFn *wire_switch_ptr = nullptr;
        const WireSwitchFn wire_switch_fn = wire_direct_switch;
        wire_switch_ptr = &wire_switch_fn;

        struct DirectSwitchBody
        {
            static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> val)
            {
                return (*wire_switch_ptr)(w, key, val, current_mode, current_branch0_shape,
                                          BadBranchShape::ValidConst, "branch0-v1", "branch1-v1", false);
            }
        };
        struct DirectSwitchComponent
        {
            static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> val)
            {
                return stdlib::component<DirectSwitchBody>(w, "direct-switch-restore", key, val);
            }
        };

        for (const auto mode : {SwitchOutputMode::Forwarding, SwitchOutputMode::Local})
        {
            current_mode = mode;
            std::optional<ComponentCheckpoint> completed;
            {
                GlobalContext context;
                configure_component_recovery(context.state().view(), {
                    .component_id = "direct-switch-restore",
                    .load = [&] { return completed; },
                    .commit = [&](const auto &image) { completed = image; }});
                current_branch0_shape = BadBranchShape::ValidConst;
                CHECK_OUTPUT(eval_node_with_options<DirectSwitchComponent>(
                                 switch_run_window(0, 1), values<Int>(0), values<Int>(5)),
                             values<Int>(15));
            }
            REQUIRE(completed);

            for (const auto bad_shape : {BadBranchShape::SinkMissingOutput, BadBranchShape::EmptyInputSourcePath,
                                         BadBranchShape::OutOfRangeInputTargetNode,
                                         BadBranchShape::IncompatibleOutputSchema})
            {
                GlobalContext context;
                configure_component_recovery(context.state().view(), {
                    .component_id = "direct-switch-restore",
                    .load = [&] { return completed; },
                    .commit = [](const auto &) {}});
                current_branch0_shape = bad_shape;
                CHECK_THROWS_WITH(eval_node_with_options<DirectSwitchComponent>(
                                      switch_run_window(1, 2), values<Int>(none), values<Int>(none)),
                                  Catch::Matchers::ContainsSubstring("switch_node branch "));
            }
        }
    }

    SECTION("direct deferred switch_node requires stable checkpoint_signature for capture while preserving non-checkpoint use")
    {
        // Non-checkpoint use with empty checkpoint_signature works.
        {
            Wiring w;
            auto key = wire<stdlib::replay_impl, TS<Int>>(w, Str{"key"});
            auto val = wire<stdlib::replay_impl, TS<Int>>(w, Str{"val"});
            auto out = wire_direct_switch(w, key, val, SwitchOutputMode::Forwarding,
                                          BadBranchShape::ValidConst, BadBranchShape::ValidConst, "", "");
            wire<stdlib::dense_record_impl>(w, out, Str{"out"});
            GraphBuilder builder = std::move(w).finish();
            set_replay_values(builder.global_state(), "key", values<Int>(0));
            set_replay_values(builder.global_state(), "val", values<Int>(7));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            executor.view().run();
            const auto recorded =
                get_recorded_deltas(executor.view().graph().global_state(), "out", DenseBufferLayout::Typed);
            REQUIRE(recorded.size() == 1);
            REQUIRE(recorded[0].has_value());
            CHECK(recorded[0]->view().checked_as<Int>() == 17);
        }

        // Checkpoint wiring rejects empty checkpoint_signature on regular or default deferred branches.
        {
            Wiring w;
            auto key = wire<stdlib::replay_impl, TS<Int>>(w, Str{"key"});
            auto val = wire<stdlib::replay_impl, TS<Int>>(w, Str{"val"});
            static_cast<void>(w.checkpoint_component("unsigned-direct-switch"));
            CHECK_THROWS_WITH(wire_direct_switch(w, key, val, SwitchOutputMode::Forwarding,
                                                 BadBranchShape::ValidConst, BadBranchShape::ValidConst,
                                                 "branch0-v1", "", false),
                              Catch::Matchers::ContainsSubstring("checkpoint_signature"));
        }
        {
            Wiring w;
            auto key = wire<stdlib::replay_impl, TS<Int>>(w, Str{"key"});
            auto val = wire<stdlib::replay_impl, TS<Int>>(w, Str{"val"});
            static_cast<void>(w.checkpoint_component("unsigned-direct-switch-default"));
            CHECK_THROWS_WITH(wire_direct_switch(w, key, val, SwitchOutputMode::Forwarding,
                                                 BadBranchShape::ValidConst, BadBranchShape::ValidConst,
                                                 "branch0-v1", "", true),
                              Catch::Matchers::ContainsSubstring("checkpoint_signature"));
        }

        // Direct GraphCheckpointCoordinator capture with no active branch also rejects empty checkpoint_signature.
        {
            auto &registry = TypeRegistry::instance();
            const auto *int_ts = ts_type<TS<Int>>();
            NodeTypeMetaData meta;
            meta.display_name = "unsigned_direct_switch";
            meta.input_schema = registry.un_named_tsb({{"key", int_ts}, {"0", int_ts}});
            meta.output_schema = int_ts;
            SwitchNodeSpec spec;
            spec.output_mode = SwitchOutputMode::Forwarding;
            SwitchBranch branch;
            branch.key = Value{Int{0}};
            branch.deferred = true;
            branch.deferred_input_schemas = {int_ts};
            branch.deferred_output_schema = int_ts;
            branch.preserve_terminal = true;
            branch.compose = [&](GlobalStateView state) { return make_branch_spec(state, BadBranchShape::ValidConst); };
            spec.branches.push_back(std::move(branch));
            NodeBuilder node = switch_node(std::move(meta), std::move(spec));
            node.checkpoint_identity({.component = "direct", .id = "sw0", .signature = "manual"});
            GraphBuilder graph_builder;
            graph_builder.add_node(std::move(node));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(graph_builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            auto graph = executor.view().graph();
            graph.start(MIN_ST);
            GraphCheckpointCoordinator coordinator{GraphCheckpointSelection::whole_graph()};
            CHECK_THROWS_WITH(coordinator.capture(graph),
                              Catch::Matchers::ContainsSubstring("checkpoint_signature"));
            graph.stop(MIN_ST);
        }
    }

    SECTION("direct deferred switch_node validates declared input boundaries against parent sources even for SIGNAL or unused child inputs")
    {
        struct DirectBranchSignalNode
        {
            static void eval(In<"x", SIGNAL>, Out<TS<Int>> out) { out.set(Int{1}); }
        };
        struct DirectBranchSignalGraph
        {
            static Port<TS<Int>> compose(Wiring &w, Port<SIGNAL> x)
            {
                return wire<DirectBranchSignalNode>(w, x);
            }
        };
        struct DirectBranchUnusedInputGraph
        {
            static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>)
            {
                return wire<stdlib::const_, TS<Int>>(w, Int{42});
            }
        };

        const auto make_child = [](GlobalStateView state, bool signal_child) -> SingleNestedGraphNodeSpec {
            Wiring live = Wiring::live_subgraph(state);
            CompiledSubGraph compiled =
                signal_child ? compile_subgraph<DirectBranchSignalGraph>(live)
                             : compile_subgraph<DirectBranchUnusedInputGraph>(live);
            SingleNestedGraphNodeSpec result;
            result.graph_builder = std::move(compiled.graph_builder);
            result.input_bindings = std::move(compiled.input_bindings);
            result.output_binding = std::move(compiled.output_binding);
            for (auto &binding : result.input_bindings)
            {
                if (!binding.source_path.empty()) { binding.source_path[0] += 1; }
            }
            return result;
        };

        auto &registry = TypeRegistry::instance();
        const auto *int_ts = ts_type<TS<Int>>();
        const auto *str_ts = ts_type<TS<Str>>();

        // Mismatched parent source (TS<Str>) vs declared boundary (TS<Int>) must be rejected
        // for both permissive SIGNAL and unused child inputs, on regular and default branches,
        // plus input boundary count mismatch.
        for (const bool as_default : {false, true})
        {
            for (const bool signal_child : {true, false})
            {
                NodeTypeMetaData meta;
                meta.display_name = "mismatched_direct_switch";
                meta.input_schema = registry.un_named_tsb({{"key", int_ts}, {"0", str_ts}});
                meta.output_schema = int_ts;

                SwitchNodeSpec spec;
                spec.output_mode = SwitchOutputMode::Forwarding;
                SwitchBranch branch;
                branch.key = Value{Int{0}};
                branch.deferred = true;
                branch.takes_key = false;
                branch.deferred_input_schemas = {int_ts};
                branch.deferred_output_schema = int_ts;
                branch.preserve_terminal = true;
                branch.compose = [&, signal_child](GlobalStateView state) {
                    return make_child(state, signal_child);
                };
                if (as_default) { spec.default_branch = branch; }
                else { spec.branches.push_back(branch); }

                CHECK_THROWS_WITH(switch_node(meta, spec),
                                  Catch::Matchers::ContainsSubstring("cannot bind the supplied source schema"));

                branch.deferred_input_schemas = {str_ts, int_ts};
                SwitchNodeSpec wrong_arity;
                wrong_arity.output_mode = SwitchOutputMode::Forwarding;
                if (as_default) { wrong_arity.default_branch = branch; }
                else { wrong_arity.branches.push_back(branch); }
                CHECK_THROWS_WITH(switch_node(meta, wrong_arity),
                                  Catch::Matchers::ContainsSubstring("input boundary count"));
            }
        }

        // Matching controls: TS<Int> source with TS<Int> declared boundary works for SIGNAL and unused children.
        for (const bool signal_child : {true, false})
        {
            const Int expected = signal_child ? 1 : 42;
            Wiring w;
            auto key = wire<stdlib::replay_impl, TS<Int>>(w, Str{"key"});
            auto val = wire<stdlib::replay_impl, TS<Int>>(w, Str{"val"});
            const auto *input_schema = registry.un_named_tsb({{"key", int_ts}, {"0", int_ts}});
            std::vector<WiringPortRef> inputs{key.erased(), val.erased()};

            NodeTypeMetaData meta;
            meta.display_name = "matching_direct_switch";
            meta.input_schema = input_schema;
            meta.output_schema = int_ts;

            SwitchNodeSpec spec;
            spec.output_mode = SwitchOutputMode::Forwarding;
            SwitchBranch branch;
            branch.key = Value{Int{0}};
            branch.deferred = true;
            branch.takes_key = false;
            branch.deferred_input_schemas = {int_ts};
            branch.deferred_output_schema = int_ts;
            branch.preserve_terminal = true;
            branch.compose = [&, signal_child](GlobalStateView state) { return make_child(state, signal_child); };
            spec.branches.push_back(std::move(branch));

            NodeBuilder builder = switch_node(std::move(meta), std::move(spec));
            builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
                input_schema, std::span<const WiringPortRef>{inputs}));
            Value scalars = builder.scalars();
            Port<TS<Int>> out{w, w.add_unique_node(typeid(DirectSwitchSite), std::move(builder),
                                                   std::span<const WiringPortRef>{inputs}, std::move(scalars))};
            wire<stdlib::dense_record_impl>(w, out, Str{"out"});
            GraphBuilder graph_builder = std::move(w).finish();
            set_replay_values(graph_builder.global_state(), "key", values<Int>(0));
            set_replay_values(graph_builder.global_state(), "val", values<Int>(9));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(graph_builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            executor.view().run();
            const auto recorded =
                get_recorded_deltas(executor.view().graph().global_state(), "out", DenseBufferLayout::Typed);
            REQUIRE(recorded.size() == 1);
            REQUIRE(recorded[0].has_value());
            CHECK(recorded[0]->view().checked_as<Int>() == expected);
        }
    }
}

namespace
{
    // hgraph#2196: a collection, or a bundle or list that holds one, written
    // through switch_ endpoints and changed back in the same evaluation.
    using CancelledBundle = TSB<"CancelledSetBundle", Field<"members", TSS<Int>>>;
    using CancelledList   = TSL<TSS<Int>, 1>;

    template <typename Shape>
    constexpr bool is_dictionary = std::is_same_v<Shape, TSD<Int, TS<Int>>>;

    // Edits the collection itself: past the link on ``out``, for a bundle or list.
    template <typename Shape>
    void edit_holder(const TSOutputView &out, std::initializer_list<Int> added, std::initializer_list<Int> removed)
    {
        if constexpr (is_dictionary<Shape>)
        {
            for (const Int key : added) { apply_delta(out, dict_delta<Int, TS<Int>>({{key, key}}).view()); }
            for (const Int key : removed) { apply_delta(out, dict_delta<Int, TS<Int>>({}, {key}).view()); }
        }
        else if constexpr (std::is_same_v<Shape, TSS<Int>>) { apply_delta(out, set_delta<Int>(added, removed).view()); }
        else { apply_delta(out.indexed_child_at(0), set_delta<Int>(added, removed).view()); }
    }

    struct SetHolderValues
    {
        Value start;
        Value added;
        Value remove_eight;
    };

    template <typename Shape>
    [[nodiscard]] SetHolderValues set_holder_values()
    {
        const auto t1 = MIN_ST, t2 = t1 + MIN_TD, t3 = t2 + MIN_TD;
        TSOutput   scratch{ts_type<Shape>()};
        SetHolderValues result;
        // A whole dictionary write ticks the values it keeps, so start without any.
        if constexpr (is_dictionary<Shape>) { apply_delta(scratch.view(t1), dict_delta<Int, TS<Int>>({}).view()); }
        else { edit_holder<Shape>(scratch.view(t1), {5}, {}); }
        result.start = Value{scratch.view(t1).value()};
        edit_holder<Shape>(scratch.view(t2), {8}, {});
        result.added = Value{scratch.view(t2).value()};
        edit_holder<Shape>(scratch.view(t3), {}, {8});
        result.remove_eight = Value{scratch.view(t3).delta_value()};
        return result;
    }

    template <typename Shape>
    struct CancelledHolderWriter
    {
        static constexpr auto name = "switch_cancelled_holder_writer";
        static void eval(In<"step", TS<Int>> step, Out<Shape> out)
        {
            const auto values = set_holder_values<Shape>();
            if (step.value() == 1)
            {
                apply_current_value(out.base(), values.start.view());
                return;
            }
            CAPTURE(step.value());
            const auto prior = out.last_modified_time();
            const auto now   = out.evaluation_time();
            if (step.value() == 10)
            {
                // A publication without a change: a tick with an empty delta.
                out.base().begin_mutation(now).mark_modified();
                CHECK(out.modified());
                return;
            }
            // A whole write stamps every link it passes at once.
            // A forwarded dictionary takes no whole value by move.
            const bool moves = !is_dictionary<Shape>;
            if (step.value() == 7 && moves) { REQUIRE(out.base().begin_mutation(now).move_value_from(Value{values.added})); }
            else { REQUIRE(out.base().begin_mutation(now).copy_value_from(values.added.view())); }
            CHECK(out.modified());
            switch (step.value())
            {
            case 2: (void)out.base().begin_mutation(now).copy_value_from(values.start.view()); break;
            case 3:
                if (moves) { (void)out.base().begin_mutation(now).move_value_from(Value{values.start}); }
                else { edit_holder<Shape>(out.base(), {}, {8}); }
                break;
            case 4: apply_current_value(out.base(), values.start.view()); break;
            case 5: apply_delta(out.base(), values.remove_eight.view()); break;
            case 6: case 7: apply_observed_delta(out.base(), values.remove_eight.view()); break;
            case 8: edit_holder<Shape>(out.base(), {}, {8}); break;
            default: return;  // the change stays
            }
            CHECK_FALSE(out.modified());
            CHECK(out.last_modified_time() == prior);
        }
    };

    template <typename Shape>
    struct CancelledHolderObserver
    {
        static void eval(In<"step", TS<Int>> step, In<"holder", Shape, InputActivity::Passive> holder)
        {
            CAPTURE(step.value());
            const bool changed = step.value() == 1 || step.value() >= 9;
            CHECK(holder.modified() == changed);
            CHECK(holder.base().bound_output().modified() == changed);
        }
    };

    template <typename Shape, std::size_t Depth>
    struct CancelledHolderBranch
    {
        static Port<Shape> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto holder = [&] {
                if constexpr (Depth == 0) { return wire<CancelledHolderWriter<Shape>>(w, step); }
                else
                {
                    return wire<stdlib::switch_>(
                               w, wire<stdlib::const_>(w, Str{"a"}),
                               stdlib::switch_cases({{Value{Str{"a"}}, fn<CancelledHolderBranch<Shape, Depth - 1>>()}}),
                               step)
                        .template as<Shape>();
                }
            }();
            wire<CancelledHolderObserver<Shape>>(w, step, holder);
            return holder;
        }
    };

    template <typename Shape, std::size_t Depth>
    void check_cancelled_holder()
    {
        stdlib::register_standard_operators();
        const auto rows = eval_node<CancelledHolderBranch<Shape, Depth>>(values<Int>(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));
        std::vector<Int> ticked;
        for (std::size_t row = 0; row < rows.size(); ++row)
        {
            if (rows[row].has_value()) { ticked.push_back(static_cast<Int>(row) + 1); }
        }
        // The empty publication of step 10 is a row only where the shape has an empty delta.
        const bool keyed = is_dictionary<Shape> || std::is_same_v<Shape, TSS<Int>>;
        CHECK(ticked == (keyed ? std::vector<Int>{1, 9, 10} : std::vector<Int>{1, 9}));
    }
}  // namespace

TEST_CASE("a write that cancels leaves no tick on any link it passed", "[switch][tsb][tsl][tss][tsd]")
{
    using namespace hgraph;
    SECTION("set, direct") { check_cancelled_holder<TSS<Int>, 0>(); }
    SECTION("set, switch") { check_cancelled_holder<TSS<Int>, 1>(); }
    SECTION("set, switch in switch") { check_cancelled_holder<TSS<Int>, 2>(); }
    SECTION("set, three switches") { check_cancelled_holder<TSS<Int>, 3>(); }
    SECTION("dictionary, direct") { check_cancelled_holder<TSD<Int, TS<Int>>, 0>(); }
    SECTION("dictionary, switch") { check_cancelled_holder<TSD<Int, TS<Int>>, 1>(); }
    SECTION("dictionary, switch in switch") { check_cancelled_holder<TSD<Int, TS<Int>>, 2>(); }
    SECTION("dictionary, three switches") { check_cancelled_holder<TSD<Int, TS<Int>>, 3>(); }
    SECTION("bundle, direct") { check_cancelled_holder<CancelledBundle, 0>(); }
    SECTION("bundle, switch") { check_cancelled_holder<CancelledBundle, 1>(); }
    SECTION("bundle, switch in switch") { check_cancelled_holder<CancelledBundle, 2>(); }
    SECTION("list, direct") { check_cancelled_holder<CancelledList, 0>(); }
    SECTION("list, switch") { check_cancelled_holder<CancelledList, 1>(); }
    SECTION("list, switch in switch") { check_cancelled_holder<CancelledList, 2>(); }
    SECTION("list, three switches") { check_cancelled_holder<CancelledList, 3>(); }
}

TEST_CASE("compiled switch: key loss releases the graph retired on the previous switch", "[switch]")
{
    using namespace hgraph;
    NestedLifecycleCounters::reset();
    CHECK_OUTPUT(eval_node<LiveBranchesWithLostKey>(values<Int>(1, 2, -1, 1, 2, -1, 2),
                                                   values<Int>(7, none, none, none, none, none, none)),
                 values<Int>(1, 2, 1, 1, 2, 1, 1));
    CHECK(NestedLifecycleCounters::snapshot().live == 0);
}
