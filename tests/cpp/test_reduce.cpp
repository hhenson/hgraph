// The ``reduce`` higher-order OPERATOR (lib/std/operators/higher_order.h).
//
// reduce is an Operator marker whose default overload (impl/higher_order_impl.h)
// covers fixed/dynamic TSL and TSD collections with a live-value reduction tree.
// The combiner is a WiredFn scalar (fn<X>()), so
// user specialisations register as ordinary overloads and are selected by the
// standard best-match machinery — including requires_ gating on the function's
// identity, mirroring release/0.5's map_ overload test.
//
// Tests run through the eval_node operator harness; the TSL input is the usual
// canonical-delta values<Value>(...) sequence, with its time-series schema
// supplied as an explicit template argument (the same convention as
// eval_node<const_, TSL<...>>(...)).

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/reduce_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/wired_fn.h>

#include <catch2/catch_test_macros.hpp>

#include <optional>
#include <iostream>
#include <chrono>
#include <atomic>
#include <array>
#include <limits>
#include <string>
#include <string_view>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    struct OrderedDelayedSource
    {
        static void start(NodeScheduler scheduler) { scheduler.schedule(MIN_TD * 5); }
        static void eval(NodeScheduler scheduler, State<Int> count, Out<TS<Int>> out)
        {
            out.set(Int{42} + count.get());
            count.set(count.get() + 1);
            if (count.get() < 2) { scheduler.schedule(MIN_TD * 3); }
        }
    };

    struct OrderedDelayedCombiner
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>, Port<TS<Int>>)
        {
            return wire<OrderedDelayedSource>(w);
        }
    };

    struct OrderedTimerSum
    {
        static inline std::vector<std::size_t> retained_bytes;
        static void start(NodeScheduler scheduler) { scheduler.schedule(MIN_TD * 5'000); }
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs,
                         NodeView node, NodeScheduler, Out<TS<Int>> out)
        {
            retained_bytes.push_back(NestedGraphView{node.graph()}.parent_node().storage_metrics().dynamic_live_bytes);
            out.set(lhs.value() + rhs.value());
        }
    };

    template <typename Combiner>
    struct OrderedScheduleGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> input, Port<TS<Int>> zero)
        {
            return wire<stdlib::reduce_>(w, fn<Combiner>(), input, zero, Bool{false}).template as<TS<Int>>();
        }
    };

    struct ReduceLiftedAddNoIdentity
    {
        static constexpr const char *name = "reduce_lifted_add_no_identity";
        static constexpr std::array<std::string_view, 2> parameter_names{"lhs", "rhs"};
        static constexpr bool associative = true;
        static constexpr bool commutative = true;

        [[nodiscard]] static Int apply(Int lhs, Int rhs) { return lhs + rhs; }
    };

    // Sub-graph combiner: flattens through wire<G> at every reduction node.
    struct SumCombiner
    {
        static constexpr auto name = "sum_combiner";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            using namespace hgraph::stdlib::syntax;
            return (lhs + rhs).as<TS<Int>>();
        }
    };

    // The offset makes invocation observable: a singleton without zero must
    // remain unchanged, while a singleton with zero must pass through this node.
    struct OffsetSumCombiner
    {
        static constexpr auto name = "offset_sum_combiner";

        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value() + Int{100});
        }
    };

    // reduce over a sub-graph boundary TSL: the boundary elements are projected
    // by the operator's wiring exactly like peered/structural ones. This is the
    // one scenario the eval_node harness cannot express (a nested boundary).
    struct BoundaryReduceSubGraph
    {
        static constexpr auto name = "boundary_reduce_subgraph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TSL<TS<Int>, 2>> in)
        {
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), in).as<TS<Int>>();
        }
    };

    struct NestedBoundaryReduceGraph
    {
        static constexpr auto name = "nested_boundary_reduce_graph";
        static void           compose(Wiring &w)
        {
            auto a = wire<stdlib::replay_impl, TS<Int>>(w, Str{"a"});
            auto b = wire<stdlib::replay_impl, TS<Int>>(w, Str{"b"});
            wire<stdlib::dense_record_impl>(w, nested_<BoundaryReduceSubGraph>(w, {a, b}), Str{"out"});
        }
    };

    struct VariadicRawReduce : Operator<"test_variadic_raw_reduce", VarIn<"ts", TS<Int>>, Out<TS<Int>>>
    {
    };

    struct VariadicRawReduceImpl
    {
        static constexpr auto name = "variadic_raw_reduce_impl";

        static Port<TS<Int>> compose(Wiring &w, VarIn<"ts", TS<Int>> ts)
        {
            return wire<stdlib::reduce_>(w, fn<SumCombiner>(), ts).as<TS<Int>>();
        }
    };

    // ---- user specialisation, mirroring release/0.5's test_map_overload ----

    // A combiner used purely as a selection marker for the specialised overload.
    struct FirstCombiner
    {
        static constexpr auto name = "first_combiner";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> lhs, Port<TS<Int>>) { return lhs; }
    };

    struct ConstLeftReduceDict
    {
        static constexpr auto          name = "const_left_reduce_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({{Str{"a"}, Int{1}}, {Str{"b"}, Int{2}}}));
        }
    };

    struct ConstRightReduceDict
    {
        static constexpr auto          name = "const_right_reduce_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({{Str{"a"}, Int{10}}, {Str{"b"}, Int{20}}}));
        }
    };

    struct NeverReduceDictNode
    {
        static constexpr auto name = "never_reduce_dict";
        static void eval(Out<TSD<Str, TS<Int>>>) {}
    };

    struct NoReduceDict
    {
        static constexpr auto          name = "no_reduce_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w) { return wire<NeverReduceDictNode>(w); }
    };

    struct ReduceSwitchedDictGraph
    {
        static constexpr auto name = "reduce_switched_dict_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Str>> select)
        {
            auto source = wire<stdlib::switch_>(
                              w, select,
                              stdlib::switch_cases({{Value{Str{"left"}}, fn<ConstLeftReduceDict>()},
                                                     {Value{Str{"right"}}, fn<ConstRightReduceDict>()},
                                                     {Value{Str{"none"}}, fn<NoReduceDict>()}}))
                              .as<TSD<Str, TS<Int>>>();
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), source, Int{100}).as<TS<Int>>();
        }
    };

    struct ReduceLiveZeroGraph
    {
        static constexpr auto name = "reduce_live_zero_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> ts, Port<TS<Int>> zero)
        {
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), ts, zero).as<TS<Int>>();
        }
    };

    struct WithdrawableReduceList
    {
        static void eval(In<"step", TS<Int>> step, Out<TSL<TS<Int>>> out)
        {
            switch (step.value())
            {
                case 0: out.resize(2); out[0].set(3); out[1].set(4); break;
                case 1: static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); break;
                case 2: out.resize(1); out[0].set(8); break;
            }
        }
    };

    struct ReduceWithdrawableList
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step, Port<TS<Int>> zero)
        {
            auto list = wire<WithdrawableReduceList>(w, step).as<TSL<TS<Int>>>();
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), list, zero).as<TS<Int>>();
        }
    };

    struct MinusThreeInt
    {
        static constexpr auto name = "reduce_minus_three_int";

        static void eval(In<"value", TS<Int>> value, Out<TS<Int>> out) { out.set(value.value() - 3); }
    };

    struct MappedReduceNonIdentityZeroGraph
    {
        static constexpr auto name = "mapped_reduce_non_identity_zero_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> values)
        {
            auto mapped = wire<stdlib::map_, TSD<Str, TS<Int>>>(w, fn<MinusThreeInt>(), values);
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), mapped, Int{-3}).as<TS<Int>>();
        }
    };

    using ReduceBundle = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;

    struct SumBundleCombiner
    {
        static constexpr auto name = "sum_bundle_combiner";

        static Port<ReduceBundle> compose(Wiring &w, Port<ReduceBundle> lhs, Port<ReduceBundle> rhs)
        {
            auto lhs_a = wire<stdlib::getitem_>(w, lhs, Str{"a"}).as<TS<Int>>();
            auto lhs_b = wire<stdlib::getitem_>(w, lhs, Str{"b"}).as<TS<Int>>();
            auto rhs_a = wire<stdlib::getitem_>(w, rhs, Str{"a"}).as<TS<Int>>();
            auto rhs_b = wire<stdlib::getitem_>(w, rhs, Str{"b"}).as<TS<Int>>();
            auto result = stdlib::to_tsb<ReduceBundle>(
                w, wire<stdlib::add_>(w, lhs_a, rhs_a), wire<stdlib::add_>(w, lhs_b, rhs_b));
            return wire<stdlib::pass_through_node>(w, result).as<ReduceBundle>();
        }
    };

    struct ReduceBundleGraph
    {
        static constexpr auto name = "reduce_bundle_graph";

        static Port<ReduceBundle> compose(Wiring &w, Port<TSD<Str, ReduceBundle>> ts)
        {
            auto zero = stdlib::to_tsb<ReduceBundle>(
                w, wire<stdlib::const_, TS<Int>>(w, Int{0}),
                wire<stdlib::const_, TS<Int>>(w, Int{0}));
            return wire<stdlib::reduce_>(w, fn<SumBundleCombiner>(), ts, zero).as<ReduceBundle>();
        }
    };

    using ReduceReferenceBundle = UnNamedTSB<Field<"value", TS<Int>>>;

    struct KeepLeftReferencedBundleG
    {
        static constexpr auto name = "keep_left_referenced_bundle_g";

        static Port<ReduceReferenceBundle> compose(
            Wiring &w, Port<ReduceReferenceBundle> lhs,
            Port<ReduceReferenceBundle>)
        {
            return wire<stdlib::dereference>(w, lhs)
                .as<ReduceReferenceBundle>();
        }
    };

    struct ReduceReferencedBundleG
    {
        static constexpr auto name = "reduce_referenced_bundle_g";

        static Port<ReduceReferenceBundle> compose(
            Wiring &w, Port<TSD<Str, ReduceReferenceBundle>> values)
        {
            return wire<stdlib::reduce_>(
                       w, fn<KeepLeftReferencedBundleG>(), values)
                .as<ReduceReferenceBundle>();
        }
    };

    // Specialised reduce overload: concrete TSL<TS<Int>, 2>, gated on the wired
    // function's identity — selected over the generic default by requires_.
    struct ReduceFirstTimes100
    {
        static constexpr auto name = "reduce_first_times_100";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const WiredFn *func = context.scalar_as<WiredFn>("func");
            return func != nullptr && *func == fn<FirstCombiner>();
        }

        static void eval(Scalar<"func", WiredFn>, In<"ts", TSL<TS<Int>, 2>> ts, Out<TS<Int>> out)
        {
            out.set(ts[0].value() * 100);
        }
    };

    struct LiftedReduceConstGraph
    {
        static constexpr auto name = "lifted_reduce_const_graph";

        static Port<TS<Int>> compose(Wiring &w)
        {
            auto ts = wire<stdlib::const_, TSL<TS<Int>, 3>>(
                w, stdlib::make_list<Int>({Int{1}, Int{2}, Int{3}}));
            return wire<stdlib::reduce_>(w, lift<stdlib::scalar_add<Int>>(), ts).as<TS<Int>>();
        }
    };

    struct OperatorFnReduceConstGraph
    {
        static constexpr auto name = "operator_fn_reduce_const_graph";

        static Port<TS<Int>> compose(Wiring &w)
        {
            auto ts = wire<stdlib::const_, TSL<TS<Int>, 3>>(
                w, stdlib::make_list<Int>({Int{1}, Int{2}, Int{3}}));
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), ts).as<TS<Int>>();
        }
    };

    struct LiftedReduceExplicitIdentityConstGraph
    {
        static constexpr auto name = "lifted_reduce_explicit_identity_const_graph";

        static Port<TS<Int>> compose(Wiring &w)
        {
            auto ts = wire<stdlib::const_, TSL<TS<Int>, 3>>(
                w, stdlib::make_list<Int>({Int{1}, Int{2}, Int{3}}));
            return wire<stdlib::reduce_>(w, lift<ReduceLiftedAddNoIdentity, Int{0}>(), ts).as<TS<Int>>();
        }
    };

    struct LiftedReduceMinConstGraph
    {
        static constexpr auto name = "lifted_reduce_min_const_graph";

        static Port<TS<Int>> compose(Wiring &w)
        {
            auto ts = wire<stdlib::const_, TSL<TS<Int>, 4>>(
                w, stdlib::make_list<Int>({Int{9}, Int{4}, Int{7}, Int{2}}));
            return wire<stdlib::reduce_>(
                       w, lift<stdlib::scalar_min<Int>, std::numeric_limits<Int>::max()>(), ts)
                .as<TS<Int>>();
        }
    };

    struct OperatorFnMinReduceConstGraph
    {
        static constexpr auto name = "operator_fn_min_reduce_const_graph";

        static Port<TS<Int>> compose(Wiring &w)
        {
            auto ts = wire<stdlib::const_, TSL<TS<Int>, 4>>(
                w, stdlib::make_list<Int>({Int{9}, Int{4}, Int{7}, Int{2}}));
            return wire<stdlib::reduce_>(w, fn<stdlib::min_>(), ts).as<TS<Int>>();
        }
    };

    struct OrderedSubtractTslGraph
    {
        static constexpr auto name = "ordered_subtract_tsl_graph";

        static Port<TS<Int>> compose(
            Wiring &w,
            Port<TSL<TS<Int>, 4>> values,
            Port<TS<Int>> zero)
        {
            return wire<stdlib::reduce_>(
                       w, fn<stdlib::sub_>(), values, zero, Bool{false})
                .as<TS<Int>>();
        }
    };

    struct AppendIntCombiner
    {
        static constexpr auto name = "append_int_combiner";

        static void eval(In<"lhs", TS<Str>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Str>> out)
        {
            out.set(lhs.value() + ", " + std::to_string(rhs.value()));
        }
    };

    // Counts every start and stop of an ordered-reduce link, so a test can
    // tell a link that was kept from one that was rebuilt.
    struct LinkLifecycle
    {
        static inline std::atomic<int> starts{0};
        static inline std::atomic<int> stops{0};
        static void reset() noexcept { starts = 0; stops = 0; }
    };

    struct CountingAppendCombiner
    {
        static constexpr auto name = "counting_append_combiner";

        static void start() { ++LinkLifecycle::starts; }
        static void stop() { ++LinkLifecycle::stops; }
        static void eval(In<"lhs", TS<Str>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Str>> out)
        {
            out.set(lhs.value() + ", " + std::to_string(rhs.value()));
        }
    };

    struct CountingOrderedTsdGraph
    {
        static constexpr auto name = "counting_ordered_tsd_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> values, Port<TS<Str>> zero)
        {
            return wire<stdlib::reduce_>(w, fn<CountingAppendCombiner>(), values, zero, Bool{false}).as<TS<Str>>();
        }
    };

    // An integer fold for timing: its payload does not grow with the list, so
    // what is measured is the node and not the combiner.
    struct OrderedSumTsdGraph
    {
        static constexpr auto name = "ordered_sum_tsd_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> values, Port<TS<Int>> zero)
        {
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), values, zero, Bool{false}).as<TS<Int>>();
        }
    };

    struct SelectOrderedReduceZero
    {
        static constexpr auto name = "select_ordered_reduce_zero";

        static void eval(In<"select_right", TS<Bool>> select_right,
                         In<"left", TS<Int>> left, In<"right", TS<Int>> right,
                         Out<REF<TS<Int>>> out)
        {
            if (select_right.modified()) { out.set(select_right.value() ? right.reference() : left.reference()); }
        }
    };

    struct OrderedRefZeroTsdGraph
    {
        static constexpr auto name = "ordered_ref_zero_tsd_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> values,
                                     Port<TS<Int>> left, Port<TS<Int>> right,
                                     Port<TS<Bool>> select_right)
        {
            auto zero = wire<SelectOrderedReduceZero>(w, select_right, left, right);
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), values, zero, Bool{false}).as<TS<Int>>();
        }
    };

    struct OrderedRefZeroFixedTslGraph
    {
        static constexpr auto name = "ordered_ref_zero_fixed_tsl_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSL<TS<Int>, 2>> values,
                                     Port<TS<Int>> left, Port<TS<Int>> right,
                                     Port<TS<Bool>> select_right)
        {
            auto zero = wire<SelectOrderedReduceZero>(w, select_right, left, right);
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), values, zero, Bool{false}).as<TS<Int>>();
        }
    };

    struct OrderedRefZeroDynamicTslGraph
    {
        static constexpr auto name = "ordered_ref_zero_dynamic_tsl_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSL<TS<Int>>> values,
                                     Port<TS<Int>> left, Port<TS<Int>> right,
                                     Port<TS<Bool>> select_right)
        {
            auto zero = wire<SelectOrderedReduceZero>(w, select_right, left, right);
            return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), values, zero, Bool{false}).as<TS<Int>>();
        }
    };

    struct OrderedAppendTsdGraph
    {
        static constexpr auto name = "ordered_append_tsd_graph";

        static Port<TS<Str>> compose(
            Wiring &w,
            Port<TSD<Int, TS<Int>>> values,
            Port<TS<Str>> zero)
        {
            return wire<stdlib::reduce_>(
                       w, fn<AppendIntCombiner>(), values, zero, Bool{false})
                .as<TS<Str>>();
        }
    };

    struct OrderedSubtractDynamicTslGraph
    {
        static constexpr auto name = "ordered_subtract_dynamic_tsl_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TSL<TS<Int>>> values, Port<TS<Int>> zero)
        {
            return wire<stdlib::reduce_>(w, fn<stdlib::sub_>(), values, zero, Bool{false})
                .as<TS<Int>>();
        }
    };

    struct AddOptionalInts
    {
        static constexpr auto name = "reduce_add_optional_ints";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            using namespace hgraph::stdlib::syntax;
            auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
            auto lhs_or_zero = wire<stdlib::default_>(w, lhs, zero).as<TS<Int>>();
            auto rhs_or_zero = wire<stdlib::default_>(w, rhs, zero).as<TS<Int>>();
            return (lhs_or_zero + rhs_or_zero).as<TS<Int>>();
        }
    };

    struct MergeIntDicts
    {
        static constexpr auto name = "reduce_merge_int_dicts";

        static Port<TSD<Int, TS<Int>>> compose(Wiring &w,
                                                Port<TSD<Int, TS<Int>>> lhs,
                                                Port<TSD<Int, TS<Int>>> rhs)
        {
            return wire<stdlib::map_, TSD<Int, TS<Int>>>(
                w, fn<AddOptionalInts>(), lhs, rhs);
        }
    };

    struct KeepLeftNestedTsd
    {
        static constexpr auto name = "keep_left_nested_tsd";

        static Port<TSD<Str, TSD<Int, TS<Int>>>> compose(
            Wiring &, Port<TSD<Str, TSD<Int, TS<Int>>>> lhs,
            Port<TSD<Str, TSD<Int, TS<Int>>>>)
        {
            return lhs;
        }
    };

    struct ConvertAndReduceNestedTsd
    {
        static constexpr auto name = "convert_and_reduce_nested_tsd";

        static Port<TSD<Str, TSD<Int, TS<Int>>>> compose(
            Wiring &w, Port<TS<Str>> outer_key, Port<TS<Str>> inner_key,
            Port<TSD<Int, TS<Int>>> values)
        {
            auto inner = wire<stdlib::convert, TSD<Str, TSD<Int, TS<Int>>>>(
                w, inner_key, values);
            auto outer = wire<stdlib::convert,
                              TSD<Str, TSD<Str, TSD<Int, TS<Int>>>>>(
                w, outer_key, inner);
            return wire<stdlib::reduce_>(w, fn<KeepLeftNestedTsd>(), outer)
                .as<TSD<Str, TSD<Int, TS<Int>>>>();
        }
    };

    using ReduceProjectedDictBundle =
        TSB<"ReduceProjectedDictBundle", Field<"values", TSD<Int, TS<Int>>>>;

    struct WrapReduceProjectedDict
    {
        static constexpr auto name = "wrap_reduce_projected_dict";

        static Port<ReduceProjectedDictBundle> compose(
            Wiring &w, Port<TSD<Int, TS<Int>>> values)
        {
            return stdlib::to_tsb<ReduceProjectedDictBundle>(w, values);
        }
    };

    struct ReduceProjectedMappedDicts
    {
        static constexpr auto name = "reduce_projected_mapped_dicts";

        static Port<TSD<Int, TS<Int>>> compose(
            Wiring &w, Port<TSD<Str, TSD<Int, TS<Int>>>> values)
        {
            auto mapped = wire<stdlib::map_, TSD<Str, ReduceProjectedDictBundle>>(
                w, fn<WrapReduceProjectedDict>(), values);
            auto projected = wire<stdlib::getattr_>(w, mapped, Str{"values"});
            return wire<stdlib::reduce_>(w, fn<MergeIntDicts>(), projected)
                .as<TSD<Int, TS<Int>>>();
        }
    };

    struct ReduceNestedIntDicts
    {
        static constexpr auto name = "reduce_nested_int_dicts";

        static Port<TSD<Int, TS<Int>>> compose(
            Wiring &w, Port<TSD<Int, TSD<Int, TS<Int>>>> values)
        {
            return wire<stdlib::reduce_>(w, fn<MergeIntDicts>(), values)
                .as<TSD<Int, TS<Int>>>();
        }
    };

    struct IncrementInt
    {
        static constexpr auto name = "reduce_increment_int";

        static void eval(In<"value", TS<Int>> value, Out<TS<Int>> out)
        {
            out.set(value.value() + Int{1});
        }
    };

    struct ReduceAndMapNestedIntDicts
    {
        static constexpr auto name = "reduce_and_map_nested_int_dicts";

        static Port<TSD<Int, TS<Int>>> compose(
            Wiring &w, Port<TSD<Int, TSD<Int, TS<Int>>>> values)
        {
            auto reduced = wire<stdlib::reduce_>(w, fn<MergeIntDicts>(), values)
                               .as<TSD<Int, TS<Int>>>();
            return wire<stdlib::map_, TSD<Int, TS<Int>>>(w, fn<IncrementInt>(), reduced);
        }
    };

    struct IsNonZeroInt
    {
        static constexpr auto name = "reduce_is_non_zero_int";

        static void eval(In<"value", TS<Int>> value, Out<TS<Bool>> out)
        {
            out.set(value.value() != Int{0});
        }
    };

    struct IntKeysWhereTrue
    {
        static constexpr auto name = "reduce_int_keys_where_true";

        static void eval(In<"values", TSD<Int, TS<Bool>>, InputValidity::Unchecked> values,
                         Out<TSS<Int>> out)
        {
            for (const ValueView &key : values.removed_keys())
            {
                static_cast<void>(out.remove(key.checked_as<Int>()));
            }
            for (auto &&[key, value] : values.modified_items())
            {
                const Int typed_key = key.checked_as<Int>();
                if (value.value()) { static_cast<void>(out.add(typed_key)); }
                else { static_cast<void>(out.remove(typed_key)); }
            }
        }
    };

    struct ReduceSelectNonZeroNestedIntDicts
    {
        static constexpr auto name = "reduce_select_non_zero_nested_int_dicts";

        static Port<TSD<Int, TS<Int>>> compose(
            Wiring &w, Port<TSD<Int, TSD<Int, TS<Int>>>> values)
        {
            auto reduced = wire<stdlib::reduce_>(w, fn<MergeIntDicts>(), values)
                               .as<TSD<Int, TS<Int>>>();
            auto non_zero = wire<stdlib::map_, TSD<Int, TS<Bool>>>(
                w, fn<IsNonZeroInt>(), reduced);
            auto keys = wire<IntKeysWhereTrue>(w, non_zero);
            return wire<stdlib::getitem_>(w, reduced, keys).as<TSD<Int, TS<Int>>>();
        }
    };

    struct SwitchReducedNestedIntDicts
    {
        static constexpr auto name = "switch_reduced_nested_int_dicts";

        static Port<TSD<Int, TS<Int>>> compose(
            Wiring &w, Port<TSD<Int, TSD<Int, TS<Int>>>> values,
            Port<TS<Bool>> key)
        {
            return wire<stdlib::switch_, TSD<Int, TS<Int>>>(
                w, key,
                stdlib::switch_cases({{Value{false}, fn<ReduceAndMapNestedIntDicts>()},
                                      {Value{true}, fn<ReduceAndMapNestedIntDicts>()}}),
                values);
        }
    };

    struct MapSwitchReducedNestedIntDicts
    {
        static constexpr auto name = "map_switch_reduced_nested_int_dicts";

        static Port<TSD<Int, TSD<Int, TS<Int>>>> compose(
            Wiring &w, Port<TSD<Int, TSD<Int, TSD<Int, TS<Int>>>>> values,
            Port<TSD<Int, TS<Bool>>> keys)
        {
            return wire<stdlib::map_, TSD<Int, TSD<Int, TS<Int>>>>(
                w, fn<SwitchReducedNestedIntDicts>(), values, keys);
        }
    };

    struct AddReducedInts
    {
        static constexpr auto name = "add_reduced_ints";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            using namespace hgraph::stdlib::syntax;
            return (lhs + rhs).as<TS<Int>>();
        }
    };

    struct SwitchReducedInts
    {
        static constexpr auto name = "switch_reduced_ints";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key,
                                     Port<TSD<Int, TS<Int>>> values)
        {
            auto reduced = wire<stdlib::reduce_>(w, fn<stdlib::add_>(), values).as<TS<Int>>();
            return wire<stdlib::switch_, TS<Int>>(
                w, key,
                stdlib::switch_cases({{Value{false}, fn<AddReducedInts>()},
                                      {Value{true}, fn<AddReducedInts>()}}),
                reduced, reduced);
        }
    };

    struct EmptyRefDictNode
    {
        static constexpr auto name = "reduce_empty_ref_dict";
        static constexpr bool schedule_on_start = true;

        static void eval(DateTime now, Out<TSD<Str, REF<TS<Int>>>> out)
        {
            out.begin_mutation(now).touch();
        }
    };

    struct ObserveValueDict
    {
        static constexpr auto name = "reduce_observe_value_dict";

        static void eval(In<"values", TSD<Str, TS<Int>>, InputValidity::Unchecked> values,
                         Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(values.size()));
        }
    };

    struct SwitchEmptyRefDict
    {
        static constexpr auto name = "reduce_switch_empty_ref_dict";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> key)
        {
            auto selected = wire<stdlib::switch_, TSD<Str, REF<TS<Int>>>>(
                w, key,
                stdlib::switch_cases({{Value{false}, fn<EmptyRefDictNode>()},
                                      {Value{true}, fn<EmptyRefDictNode>()}}));
            return wire<ObserveValueDict>(w, selected);
        }
    };
}  // namespace

TEST_CASE("reduce: a five-element TSL reduces through a binary tree with carry")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 5>>(
                     fn<stdlib::add_>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3, 4, 5}), list_delta<TS<Int>>({{0, 10}})))),
                 values<Int>(15, 24));
}

TEST_CASE("reduce: signed integer addition retains the explicit reduction tree")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 5>>(
                     lift<stdlib::scalar_add<Int>>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3, 4, 5}),
                                   list_delta<TS<Int>>({{0, 10}})))),
                 values<Int>(15, 24));

    GraphBuilder gb = compile_subgraph<LiftedReduceConstGraph>().graph_builder;
    CHECK(gb.node_count() == 2);   // const source + reduce node owning the combiner tree
    CHECK_FALSE(lift<stdlib::scalar_add<Int>>().lifted->associative);

    GraphBuilder operator_fn_gb = compile_subgraph<OperatorFnReduceConstGraph>().graph_builder;
    CHECK(operator_fn_gb.node_count() == 2);   // the named operator uses the same nested reduction shape
}

TEST_CASE("reduce: a lifted function identity does not supply reduce zero")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 5>>(
                     lift<ReduceLiftedAddNoIdentity, Int{0}>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3, 4, 5}),
                                   list_delta<TS<Int>>({{0, 10}})))),
                 values<Int>(15, 24));

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 2>>(
                     lift<ReduceLiftedAddNoIdentity, Int{100}>(),
                     values<Value>(list_delta<TS<Int>>({{0, 7}})))),
                 values<Int>(7));

    GraphBuilder gb = compile_subgraph<LiftedReduceExplicitIdentityConstGraph>().graph_builder;
    CHECK(gb.node_count() == 2);   // const source + lifted reduce node
}

TEST_CASE("reduce: lifted standard kernels use built-in and explicit identities")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 5>>(
                     lift<stdlib::scalar_mul<Int>>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3, 4, 5}),
                                   list_delta<TS<Int>>({{0, 2}})))),
                 values<Int>(120, 240));

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 3>>(
                     lift<stdlib::scalar_min<Int>, std::numeric_limits<Int>::max()>(),
                     values<Value>(list_delta<TS<Int>>({5, 2, 9}),
                                   list_delta<TS<Int>>({{1, 7}})))),
                 values<Int>(2, 5));

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 3>>(
                     fn<stdlib::min_>(),
                     values<Value>(list_delta<TS<Int>>({5, 2, 9}),
                                   list_delta<TS<Int>>({{1, 7}})))),
                 values<Int>(2, 5));

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 3>>(
                     lift<stdlib::scalar_max<Int>, std::numeric_limits<Int>::lowest()>(),
                     values<Value>(list_delta<TS<Int>>({5, 2, 9}),
                                   list_delta<TS<Int>>({{1, 10}})))),
                 values<Int>(9, 10));

    GraphBuilder gb = compile_subgraph<LiftedReduceMinConstGraph>().graph_builder;
    CHECK(gb.node_count() == 2);   // const source + lifted reduce node

    GraphBuilder operator_min_gb = compile_subgraph<OperatorFnMinReduceConstGraph>().graph_builder;
    CHECK(operator_min_gb.node_count() == 2);   // const source + lifted reduce node via fn<min_>
}

TEST_CASE("reduce: unset TSL slots are not live reduction values")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Only the two valid positions participate in the first reduction.
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 5>>(
                     fn<stdlib::add_>(),
                     values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                                   list_delta<TS<Int>>({{2, 3}, {3, 4}, {4, 5}})))),
                 values<Int>(3, 15));
}

TEST_CASE("reduce: omitted zero leaves empty invalid and bypasses the combiner for a singleton")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 3>>(
                     fn<OffsetSumCombiner>(),
                     values<Value>(list_delta<TS<Int>>({}),
                                   list_delta<TS<Int>>({{0, 7}}),
                                   list_delta<TS<Int>>({{1, 2}})))),
                 values<Int>(none, 7, 109));

    using namespace std::string_literals;
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Str, TS<Int>>>(
                     fn<OffsetSumCombiner>(),
                     values<Value>(dict_delta<Str, TS<Int>>({}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                                   dict_delta<Str, TS<Int>>({{"b"s, 2}}),
                                   dict_delta<Str, TS<Int>>({}, {"b"s}),
                                   dict_delta<Str, TS<Int>>({}, {"a"s})))),
                 values<Int>(none, 1, 103, 1, none));
}

TEST_CASE("reduce: small sizes lay out as a linear chain")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 3>>(
                     fn<stdlib::add_>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3}), list_delta<TS<Int>>({10, 20, 30})))),
                 values<Int>(6, 60));
}

TEST_CASE("reduce: a zero-element fixed TSL reduces to zero")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 0>>(
                     fn<stdlib::add_>(),
                     values<Value>(list_delta<TS<Int>>({})),
                     Int{42})),
                 values<Int>(42));
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 0>>(
                     fn<stdlib::add_>(),
                     values<Value>(list_delta<TS<Int>>({})),
                     values<Int>(42),
                     false)),
                 values<Int>(42));
}

TEST_CASE("reduce: a single-element TSL reduces to the element itself")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 1>>(
                     fn<stdlib::add_>(),
                     values<Value>(list_delta<TS<Int>>({7}), list_delta<TS<Int>>({9})))),
                 values<Int>(7, 9));
}

TEST_CASE("reduce: the combiner may be a sub-graph, with an explicit zero value")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // A custom combiner has no registered zero overload (Python KeyError
    // parity), so the explicit-zero arity supplies it: reduce(func, ts, 0).
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 4>>(
                     fn<SumCombiner>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3, 4}), list_delta<TS<Int>>({{3, 40}})),
                     Int{0})),
                 values<Int>(10, 46));
}

TEST_CASE("reduce: a supplied zero handles only empty and singleton collections")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Empty aliases zero; one live value evaluates func(value, zero); once a
    // second value is live, zero is no longer an operand.
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 4>>(
                     fn<OffsetSumCombiner>(),
                     values<Value>(list_delta<TS<Int>>({}),
                                   list_delta<TS<Int>>({{0, 1}}),
                                   list_delta<TS<Int>>({{1, 2}})),
                     Int{10})),
                 values<Int>(10, 111, 103));
}

TEST_CASE("reduce: works over a sub-graph boundary TSL via boundary element projection")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    GraphBuilder gb = build_graph<NestedBoundaryReduceGraph>();
    set_replay_values<Int>(gb.global_state(), "a", values<Int>(1, 10));
    set_replay_values<Int>(gb.global_state(), "b", values<Int>(2, 20));
    auto ex = run_graph(std::move(gb), MIN_ST, MIN_ST + TimeDelta{10});

    CHECK_OUTPUT(get_recorded_values<Int>(ex.view().graph().global_state(), "out"), values<Int>(3, 30));
}

TEST_CASE("reduce: a VarIn tail without zero folds raw inputs")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    register_graph_overload<VariadicRawReduce, VariadicRawReduceImpl>();

    // SumCombiner has no zero overload. Passing a VarIn tail to reduce_ must
    // therefore select the raw variadic reduction path. If it used ordinary
    // fixed-TSL reduce semantics, wiring would require a zero and fail.
    CHECK_OUTPUT(eval_node<VariadicRawReduce>(values<Int>(1, none, 4),
                                              values<Int>(2, 3, none),
                                              values<Int>(none, 5, 6)),
                 values<Int>(3, 9, 13));
}

TEST_CASE("reduce: a user overload gated on the wired function's identity wins selection")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    register_overload<stdlib::reduce_, ReduceFirstTimes100>();

    // fn<FirstCombiner>() selects the specialised node (ts[0] * 100); any other
    // function falls through to the generic TSL default (the sum).
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 2>>(
                     fn<FirstCombiner>(), values<Value>(list_delta<TS<Int>>({3, 9})))),
                 values<Int>(300));
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>, 2>>(
                     fn<stdlib::add_>(), values<Value>(list_delta<TS<Int>>({3, 9})))),
                 values<Int>(12));
}

TEST_CASE("reduce: a non-associative fixed TSL uses an ordered left fold")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // A balanced layout would produce (1 - 2) - (3 - 4) == 0. The explicit
    // ordered path is ((1 - 2) - 3) - 4 == -8. While positions are invalid,
    // their live zero/default input participates in the same left-to-right
    // layout and a later zero tick propagates through those default leaves.
    CHECK_OUTPUT(
        eval_node<OrderedSubtractTslGraph>(
            values<Value>(list_delta<TS<Int>>({{0, 1}}),
                          list_delta<TS<Int>>({{1, 2}, {2, 3}, {3, 4}}),
                          none,
                          list_delta<TS<Int>>({{0, 10}})),
            values<Int>(100, none, 7, none)),
        values<Int>(-299, -8, none, 1));
}

TEST_CASE("reduce: ordered TSD uses a live seed and contiguous integer order")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<OrderedAppendTsdGraph>(
            values<Value>(dict_delta<Int, TS<Int>>({}),
                          dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}}),
                          dict_delta<Int, TS<Int>>({{1, 3}}),
                          dict_delta<Int, TS<Int>>({{2, 4}}),
                          none,
                          dict_delta<Int, TS<Int>>({}, {2})),
            values<Str>(Str{"a"}, none, none, none, Str{"b"}, none)),
        values<Str>(Str{"a"}, Str{"a, 1, 2"}, Str{"a, 1, 3"},
                    Str{"a, 1, 3, 4"}, Str{"b, 1, 3, 4"}, Str{"b, 1, 3"}));
}

TEST_CASE("reduce: ordered TSD resolves a selected scalar reference zero")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<OrderedRefZeroTsdGraph>(
            values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}}), none),
            values<Int>(100, none),
            values<Int>(1'000, none),
            values<Bool>(false, true)),
        values<Int>(103, 1'003));
}

TEST_CASE("reduce: ordered fixed TSL resolves a selected scalar reference zero")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<OrderedRefZeroFixedTslGraph>(
            values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                          list_delta<TS<Int>>({{0, 3}, {1, 4}})),
            values<Int>(100, none),
            values<Int>(1'000, none),
            values<Bool>(false, true)),
        values<Int>(3, 7));
}

TEST_CASE("reduce: ordered dynamic TSL resolves a selected scalar reference zero")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<OrderedRefZeroDynamicTslGraph>(
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2),
                          dynamic_list_delta<TS<Int>>({{0, 3}, {1, 4}}, {}, 2)),
            values<Int>(100, none),
            values<Int>(1'000, none),
            values<Bool>(false, true)),
        values<Int>(103, 1'007));
}

TEST_CASE("reduce: ordered TSD rejects holes in its integer key sequence")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS((eval_node<OrderedAppendTsdGraph>(
        values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {2, 3}})),
        values<Str>(Str{"seed"}))));
}

// ---------------------------------------------------------------------------
// Dynamic TSD reduce (the runtime kernel — Nested Graphs > Associative reduce
// runtime): a balanced tree of combiner child graphs over the LIVE keys.
// Leaves alias source elements (no leaf child graphs); zero is used only for
// the empty and singleton cases — never odd-branch padding.
// ---------------------------------------------------------------------------

TEST_CASE("reduce over TSD: sums the live values, follows updates and removals")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    // t0: {a:1, b:2, c:3} -> 6; t1: a -> 10 ticks through standing bindings
    // -> 15; t2: c removed -> the tree re-shapes and re-publishes -> 12.
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Str, TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                                   dict_delta<Str, TS<Int>>({}, {"c"s})))),
                 values<Int>(6, 15, 12));
}

TEST_CASE("reduce over TSD: an empty collection without zero remains invalid")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Str, TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dict_delta<Str, TS<Int>>({})))),
                 values<Int>(none));
}

TEST_CASE("reduce over TSD: explicit zero applies to singleton but not larger collections")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    // The singleton evaluates add(value, zero). With two values only those
    // values are reduced; returning to one value applies zero again.
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Str, TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                                   dict_delta<Str, TS<Int>>({{"b"s, 2}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 7}}),
                                   dict_delta<Str, TS<Int>>({}, {"b"s}),
                                   dict_delta<Str, TS<Int>>({}, {"a"s})),
                     Int{100})),
                 values<Int>(101, 3, 9, 107, 100));
}

TEST_CASE("reduce over TSD: a live time-series zero drives the empty result")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<ReduceLiveZeroGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({}),
                                   none,
                                   dict_delta<Str, TS<Int>>({{"a"s, 5}}),
                                   none,
                                   dict_delta<Str, TS<Int>>({{"b"s, 2}}),
                                   none,
                                   dict_delta<Str, TS<Int>>({}, {"b"s}),
                                   dict_delta<Str, TS<Int>>({}, {"a"s})),
                     values<Int>(10, 20, none, 30, none, 40, none, none)),
                 values<Int>(10, 20, 25, 35, 7, none, 45, 40));
}

TEST_CASE("reduce over TSD: a mapped dictionary emptying publishes exactly zero (issue #44 recipe)")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    // The issue #44 minimized parity recipe: map_(v - 3) then reduce with the
    // non-identity zero -3. The singleton evaluates add(-5, -3) = -8; the
    // emptied dictionary publishes zero itself. Released hgraph publishes
    // 2*zero here (a capacity-history artifact of its node tree) — a
    // documented deviation; see parity_matrix.rst.
    CHECK_OUTPUT(eval_node<MappedReduceNonIdentityZeroGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, -2}}),
                                   dict_delta<Str, TS<Int>>({}, {"a"s}))),
                 values<Int>(-8, -3));
}

TEST_CASE("reduce over TSD: fixed composite results remain projectable and follow structural changes")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<ReduceBundleGraph>(
            values<Value>(dict_delta<Str, ReduceBundle>({}),
                          dict_delta<Str, ReduceBundle>({{"one"s, tsb_delta<ReduceBundle>(Int{1}, Int{2})}}),
                          dict_delta<Str, ReduceBundle>({{"two"s, tsb_delta<ReduceBundle>(Int{3}, Int{4})}}),
                          dict_delta<Str, ReduceBundle>({}, {"one"s}))),
        values<Value>(tsb_delta<ReduceBundle>(Int{0}, Int{0}),
                      tsb_delta<ReduceBundle>(Int{1}, Int{2}),
                      tsb_delta<ReduceBundle>(Int{4}, Int{6}),
                      tsb_delta<ReduceBundle>(Int{3}, Int{4})));
}

TEST_CASE("reduce over TSD: generic bundle reference fields forward through the result")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<ReduceReferencedBundleG>(
            values<Value>(dict_delta<Str, ReduceReferenceBundle>(
                {{"a"s, tsb_delta<ReduceReferenceBundle>(Int{7})},
                 {"b"s, tsb_delta<ReduceReferenceBundle>(Int{7})}}))),
        values<Value>(tsb_delta<ReduceReferenceBundle>(Int{7})));
}

TEST_CASE("reduce over TSD: keys added over time grow the tree")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    // 1 key (alias) -> 2 keys (one combiner) -> 5 keys (capacity growth
    // rebuild) — values stay exact sums throughout.
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Str, TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                                   dict_delta<Str, TS<Int>>({{"b"s, 2}}),
                                   dict_delta<Str, TS<Int>>(
                                       {{"c"s, 3}, {"d"s, 4}, {"e"s, 5}})))),
                 values<Int>(1, 3, 15));
}

TEST_CASE("reduce over TSD: a sub-graph combiner with an explicit zero")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Str, TS<Int>>>(
                     fn<SumCombiner>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 10}, {"b"s, 20}, {"c"s, 30}}),
                                   dict_delta<Str, TS<Int>>({{"b"s, 200}})),
                     Int{0})),
                 values<Int>(60, 240));
}

TEST_CASE("reduce over TSD: a collection combiner wires a three-argument map")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<ReduceNestedIntDicts>(
            values<Value>(
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{1, dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}})}}),
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{2, dict_delta<Int, TS<Int>>({{1, 3}, {2, 4}})}}),
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{3, dict_delta<Int, TS<Int>>({{2, 1}, {3, 3}})}}),
                dict_delta<Int, TSD<Int, TS<Int>>>({}, {3})))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                      dict_delta<Int, TS<Int>>({{1, 4}, {2, 6}}),
                      dict_delta<Int, TS<Int>>({{1, 4}, {2, 7}, {3, 3}}),
                      dict_delta<Int, TS<Int>>({{2, 6}}, {3})));
}

TEST_CASE("reduce over TSD: a REF-backed collection element resolves as its observed type")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<ConvertAndReduceNestedTsd>(
            values<Str>("outer", none),
            values<Str>("inner", none),
            values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}),
                          dict_delta<Int, TS<Int>>({{1, 11}, {2, 20}}))),
        values<Value>(
            dict_delta<Str, TSD<Int, TS<Int>>>(
                {{Str{"inner"}, dict_delta<Int, TS<Int>>({{1, 10}})}}),
            dict_delta<Str, TSD<Int, TS<Int>>>(
                {{Str{"inner"}, dict_delta<Int, TS<Int>>({{1, 11}, {2, 20}})}})));
}

TEST_CASE("reduce over TSD: mapped bundle collection projections expose key sets to the combiner")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<ReduceProjectedMappedDicts>(values<Value>(
            dict_delta<Str, TSD<Int, TS<Int>>>(
                {{"a"s, dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}})},
                 {"b"s, dict_delta<Int, TS<Int>>({{1, 3}, {2, 4}})}})))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 4}, {2, 6}})));
}

TEST_CASE("reduce over TSD: compacting a generic map combiner samples surviving leaves")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    std::map<Int, Value> initial;
    for (Int index = 0; index < 17; ++index)
    {
        initial.emplace(index, dict_delta<Int, TS<Int>>(
                                   {{0, index + 1}, {1, index + 2}}));
    }
    std::vector<Int> removed;
    for (Int index = 0; index < 11; ++index) { removed.push_back(index); }

    CHECK_OUTPUT(
        (eval_node<ReduceNestedIntDicts>(values<Value>(
            static_node_detail::build_dict_delta<Int, TSD<Int, TS<Int>>>(initial, {}),
            dict_delta<Int, TSD<Int, TS<Int>>>({}, removed)))),
        values<Value>(dict_delta<Int, TS<Int>>({{0, 153}, {1, 170}}),
                      dict_delta<Int, TS<Int>>({{0, 87}, {1, 93}})));
}

TEST_CASE("reduce over TSD: a switched keyed result removes through a downstream map")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<ReduceAndMapNestedIntDicts>(
            values<Value>(
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{0, dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}})},
                     {1, dict_delta<Int, TS<Int>>({{1, 3}, {2, 4}})}}),
                dict_delta<Int, TSD<Int, TS<Int>>>({}, {0}),
                dict_delta<Int, TSD<Int, TS<Int>>>({}, {1})))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 5}, {2, 7}}),
                      dict_delta<Int, TS<Int>>({{1, 4}, {2, 5}}),
                      dict_delta<Int, TS<Int>>({}, {1, 2})));

    CHECK_OUTPUT(
        (eval_node<SwitchReducedNestedIntDicts>(
            values<Value>(
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{0, dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}})},
                     {1, dict_delta<Int, TS<Int>>({{1, 3}, {2, 4}})}}),
                dict_delta<Int, TSD<Int, TS<Int>>>({}, {0}),
                none,
                dict_delta<Int, TSD<Int, TS<Int>>>({}, {1})),
            values<Bool>(true, none, false, none))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 5}, {2, 7}}),
                      dict_delta<Int, TS<Int>>({{1, 4}, {2, 5}}),
                      dict_delta<Int, TS<Int>>({{1, 4}, {2, 5}}),
                      dict_delta<Int, TS<Int>>({}, {1, 2})));
}

TEST_CASE("reduce over TSD: mapped switches retain sampled nested dictionary ticks")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    using Inner = TSD<Int, TS<Int>>;
    using Middle = TSD<Int, Inner>;
    CHECK_OUTPUT(
        (eval_node<MapSwitchReducedNestedIntDicts>(
            values<Value>(
                dict_delta<Int, Middle>({{0, dict_delta<Int, Inner>(
                    {{0, dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}})},
                     {1, dict_delta<Int, TS<Int>>({{1, 3}, {2, 4}})}})}}),
                dict_delta<Int, Middle>({{0, dict_delta<Int, Inner>({}, {0})}}),
                none,
                dict_delta<Int, Middle>({{0, dict_delta<Int, Inner>({}, {1})}})),
            values<Value>(dict_delta<Int, TS<Bool>>({{0, true}}), none,
                          dict_delta<Int, TS<Bool>>({{0, false}}), none))),
        values<Value>(
            dict_delta<Int, Inner>({{0, dict_delta<Int, TS<Int>>({{1, 5}, {2, 7}})}}),
            dict_delta<Int, Inner>({{0, dict_delta<Int, TS<Int>>({{1, 4}, {2, 5}})}}),
            dict_delta<Int, Inner>({{0, dict_delta<Int, TS<Int>>({{1, 4}, {2, 5}})}}),
            dict_delta<Int, Inner>({{0, dict_delta<Int, TS<Int>>({}, {1, 2})}})));
}

TEST_CASE("reduce over TSD: collapsing to one collection does not resample unchanged mapped keys")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<ReduceAndMapNestedIntDicts>(
            values<Value>(
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{0, dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}})},
                     {1, dict_delta<Int, TS<Int>>({{1, 1}})}}),
                dict_delta<Int, TSD<Int, TS<Int>>>({}, {1}),
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{0, dict_delta<Int, TS<Int>>({{2, 30}})}})))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 12}, {2, 21}}),
                      dict_delta<Int, TS<Int>>({{1, 11}}),
                      dict_delta<Int, TS<Int>>({{2, 31}})));
}

TEST_CASE("reduce over TSD: selected values do not republish unchanged keys after collapse")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<ReduceSelectNonZeroNestedIntDicts>(
            values<Value>(
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{0, dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}})},
                     {1, dict_delta<Int, TS<Int>>({{1, 1}})}}),
                dict_delta<Int, TSD<Int, TS<Int>>>({}, {1}),
                dict_delta<Int, TSD<Int, TS<Int>>>(
                    {{0, dict_delta<Int, TS<Int>>({{2, 30}})}})))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 11}, {2, 20}}),
                      dict_delta<Int, TS<Int>>({{1, 10}}),
                      dict_delta<Int, TS<Int>>({{2, 30}})));
}

TEST_CASE("reduce over TSD: an omitted zero remains invalid through switch")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<SwitchReducedInts>(
            values<Bool>(true, none, none, none),
            values<Value>(dict_delta<Int, TS<Int>>({}),
                          dict_delta<Int, TS<Int>>({{1, 1}}),
                          dict_delta<Int, TS<Int>>({{2, 2}}),
                          dict_delta<Int, TS<Int>>({{3, 3}, {4, 4}, {5, 5}})))),
        values<Int>(none, 2, 6, 30));
}

TEST_CASE("switch_: an empty interior-REF TSD sample survives dereference")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<SwitchEmptyRefDict>(values<Bool>(true, false, true)),
                 values<Int>(0, 0, 0));
}

TEST_CASE("reduce over TSD: source retarget refreshes bindings and invalid source publishes zero")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<ReduceSwitchedDictGraph>(
                     values<Str>(Str{"left"}, Str{"right"}, Str{"none"})),
                 values<Int>(3, 30, 100));
}

TEST_CASE("reduce over TSD: a pass-through combiner aliases the selected aggregate")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Int, TS<Int>>>(
                     fn<FirstCombiner>(),
                     values<Value>(dict_delta<Int, TS<Int>>({{0, 7}, {1, 9}}),
                                   dict_delta<Int, TS<Int>>({{0, 11}})),
                     Int{0})),
                 values<Int>(7, 11));
}

TEST_CASE("reduce over dynamic TSL: associative trees follow the runtime length and updates")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1),
                                   dynamic_list_delta<TS<Int>>({{1, 2}, {2, 3}}, {}, 3),
                                   dynamic_list_delta<TS<Int>>({{0, 10}})))),
                 values<Int>(1, 6, 15));
}

TEST_CASE("reduce over dynamic TSL: clearing an interior slot removes only its contribution")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
                                   dynamic_list_delta<TS<Int>>({}, {1}),
                                   dynamic_list_delta<TS<Int>>({{2, 7}}),
                                   dynamic_list_delta<TS<Int>>({{1, 5}})))),
                 values<Int>(6, 4, 8, 13));
}

TEST_CASE("reduce over dynamic TSL: final positional removals retire the tree before recovery")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dynamic_list_delta<TS<Int>>({{0, 3}, {1, 4}}, {}, 2),
                                   dynamic_list_delta<TS<Int>>({}, {0, 1}),
                                   dynamic_list_delta<TS<Int>>({}, {0}),
                                   dynamic_list_delta<TS<Int>>({{0, 8}})),
                     Int{5})),
                 values<Int>(7, 5, none, 13));
}

TEST_CASE("reduce over dynamic TSL: withdrawing the owner restores the cold zero route")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<ReduceWithdrawableList>(
                     values<Int>(0, 1, 1, none, none, 2),
                     values<Int>(0, none, none, 5, 5, none)),
                 values<Int>(7, 0, none, 5, 5, 13));
}

TEST_CASE("reduce over dynamic TSL: truncation retires the removed leaves")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // 1 + 2 + 3 = 6, then indices 1 and 2 are truncated away, leaving 1, then
    // the list grows again to 1 + 5 = 6 (RFC 0031).
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
                                   dynamic_list_delta<TS<Int>>({}, {1, 2}, 1),
                                   dynamic_list_delta<TS<Int>>({{1, 5}}, {}, 2)))),
                 values<Int>(6, 1, 6));
}

TEST_CASE("reduce over dynamic TSL: ordered reduction retains left-to-right semantics")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<OrderedSubtractDynamicTslGraph>(
                     values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1),
                                   dynamic_list_delta<TS<Int>>({{1, 2}}, {}, 2),
                                   dynamic_list_delta<TS<Int>>({{2, 3}}, {}, 3)),
                     values<Int>(100)),
                 values<Int>(99, 97, 94));
}

TEST_CASE("reduce: an ordered chain grows and shrinks at its tail without rebuilding the rest")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    LinkLifecycle::reset();

    // Two elements, then a third, then a fourth, then the last two removed.
    // A chain that is only ever extended or truncated at its tail starts each
    // link exactly once: four starts. Rebuilding the chain on every change of
    // length would start 2 + 3 + 4 + 2 = 11.
    CHECK_OUTPUT(
        eval_node<CountingOrderedTsdGraph>(
            values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}}),
                          dict_delta<Int, TS<Int>>({{2, 3}}),
                          dict_delta<Int, TS<Int>>({{3, 4}}),
                          dict_delta<Int, TS<Int>>({{0, 9}}),
                          dict_delta<Int, TS<Int>>({}, {2, 3})),
            values<Str>(Str{"a"})),
        values<Str>(Str{"a, 1, 2"}, Str{"a, 1, 2, 3"}, Str{"a, 1, 2, 3, 4"},
                    Str{"a, 9, 2, 3, 4"}, Str{"a, 9, 2"}));
    CHECK(LinkLifecycle::starts.load() == 4);
    // Every link is stopped exactly once: two when truncated, two at shutdown.
    CHECK(LinkLifecycle::stops.load() == 4);
}

TEST_CASE("reduce: an ordered element removed and put back in one cycle rebinds from that link down")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    LinkLifecycle::reset();

    // Key 1 is removed and re-added in the same cycle: the length is unchanged
    // but the element is a new one, so link 1 must follow it and links 2.. must
    // recompute. No link is rebuilt.
    CHECK_OUTPUT(
        eval_node<CountingOrderedTsdGraph>(
            values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}, {2, 3}}),
                          dict_delta<Int, TS<Int>>({{1, 7}}, {1})),
            values<Str>(Str{"a"})),
        values<Str>(Str{"a, 1, 2, 3"}, Str{"a, 1, 7, 3"}));
    CHECK(LinkLifecycle::starts.load() == 3);
}

// Explicitly selected; normal correctness gates do not run timing work.
//   hgraph_unit_tests '[ordered-reduce-scaling]'
// The list grows by one element per tick. The per-tick figure must stay flat
// as the list gets longer; rebuilding the chain on every growth made it rise
// with the length, and the whole run quadratic.
TEST_CASE("reduce: growing an ordered chain costs the same per element at any length",
          "[.][ordered-reduce-scaling]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    for (const std::size_t count : {500, 1000, 2000, 4000})
    {
        std::vector<std::optional<Value>> ticks;
        ticks.reserve(count);
        for (std::size_t index = 0; index < count; ++index)
        {
            ticks.emplace_back(dict_delta<Int, TS<Int>>({{static_cast<Int>(index), Int{1}}}));
        }
        const auto started = std::chrono::steady_clock::now();
        const auto result = eval_node<OrderedSumTsdGraph>(ticks, values<Int>(Int{0}));
        const auto elapsed_ms =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started).count();
        REQUIRE(result.size() == count);
        REQUIRE(result.back() == static_cast<Int>(count));
        std::cout << "ordered_reduce_growth count=" << count << " run_ms=" << elapsed_ms
                  << " us_per_tick=" << elapsed_ms * 1000.0 / static_cast<double>(count) << '\n';
    }
}

TEST_CASE("reduce: an ordered child retains its initial and subsequent delayed ticks")
{
    stdlib::register_standard_operators();
    std::vector<std::optional<Value>> input(10);
    input[0] = dict_delta<Int, TS<Int>>({{0, 1}});
    std::vector<std::optional<Int>> zero(10);
    zero[0] = 0;
    const auto result = eval_node<OrderedScheduleGraph<OrderedDelayedCombiner>>(input, zero);
    std::vector<std::optional<Int>> expected(10);
    expected[5] = 42;
    expected[8] = 43;
    CHECK(result == expected);
}

TEST_CASE("reduce: a distant ordered child timer uses bounded storage across input ticks")
{
    stdlib::register_standard_operators();
    OrderedTimerSum::retained_bytes.clear();
    std::vector<std::optional<Value>> input(1'000);
    for (Int index = 0; index < 1'000; ++index)
    {
        input[index] = dict_delta<Int, TS<Int>>({{0, index}});
    }
    std::vector<std::optional<Int>> zero(input.size());
    zero[0] = 0;
    const auto result = eval_node<OrderedScheduleGraph<OrderedTimerSum>>(input, zero);
    REQUIRE(result.size() == 5'001);
    CHECK(result.back() == 999);
    REQUIRE(OrderedTimerSum::retained_bytes.size() == 1'001);
    const auto steady = OrderedTimerSum::retained_bytes[1];
    for (std::size_t index = 2; index < 1'000; ++index)
    {
        CHECK(OrderedTimerSum::retained_bytes[index] == steady);
    }
}

// RFC 0047: lifted reduces hold partial sums in plain cells and publish
// every root shape through one snapshot identity.
namespace
{
    using namespace hgraph;

    // ``associative`` only selects the single-node fixed-TSL fast path; the
    // tree is the caller's ``is_associative`` contract. Left false so a fixed
    // list exercises the cells, with an order-sensitive kernel that shows the
    // tree's operand order (lhs before rhs, deepest first).
    struct ReduceLiftedStrCat
    {
        static constexpr const char *name = "reduce_lifted_str_cat";
        static constexpr std::array<std::string_view, 2> parameter_names{"lhs", "rhs"};
        static constexpr bool associative = false;

        [[nodiscard]] static Str apply(Str lhs, Str rhs) { return lhs + rhs; }
    };

    // True on each reduce tick whose designated source differs from the
    // previous tick's (``reference()`` on the plain input bound to the reduce).
    struct ReduceIdentityProbe
    {
        static constexpr auto name = "reduce_identity_probe";
        static inline std::optional<TimeSeriesReference> last{};

        static void eval(In<"value", TS<Int>> value, Out<TS<Bool>> out)
        {
            TimeSeriesReference current = value.reference();
            const bool changed = !last.has_value() || !(*last == current);
            last = std::move(current);
            out.set(changed);
        }
    };

    struct LiftedReduceIdentityGraph
    {
        static constexpr auto name = "lifted_reduce_identity_graph";

        static Port<TS<Bool>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> ts)
        {
            auto total = wire<stdlib::reduce_>(w, lift<stdlib::scalar_add<Int>>(), ts).as<TS<Int>>();
            return wire<ReduceIdentityProbe>(w, total).as<TS<Bool>>();
        }
    };

    struct LiftedReduceStorageGraph
    {
        static constexpr auto name = "lifted_reduce_storage_graph";

        static void compose(Wiring &w)
        {
            auto dict = wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({{Str{"a"}, Int{1}}, {Str{"b"}, Int{2}}, {Str{"c"}, Int{3}},
                                               {Str{"d"}, Int{4}}, {Str{"e"}, Int{5}}}));
            wire<stdlib::null_sink>(w, wire<stdlib::reduce_>(w, fn<stdlib::add_>(), dict));
        }
    };
}  // namespace

TEST_CASE("reduce: a lifted kernel holds partial sums in cells, not combiner graphs")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    GraphExecutorValue executor = run_graph(build_graph<LiftedReduceStorageGraph>());
    auto graph = executor.view().graph();
    bool seen = false;
    for (std::size_t index = 0; index < graph.node_count(); ++index)
    {
        auto node = graph.node_at(index);
        if (!node.is<ReduceNodeView>()) { continue; }
        auto reduce = node.as<ReduceNodeView>();
        CHECK(reduce.leaf_count() == 5);
        CHECK(reduce.combiner_count() == 4);
        CHECK(reduce.child_graphs_use_in_place_storage());
        const NodeStorageMetrics metrics = node.storage_metrics();
        CHECK(metrics.nested_graph_count == 0);
        CHECK(metrics.nested_graph_capacity == 0);
        CHECK(metrics.dynamic_live_bytes > 0);
        seen = true;
    }
    CHECK(seen);
}

TEST_CASE("reduce: a lifted string kernel carries non-trivial cell values through the tree")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSL<TS<Str>, 3>>(
                     lift<ReduceLiftedStrCat>(),
                     values<Value>(list_delta<TS<Str>>({"a"s, "b"s, "c"s}),
                                   list_delta<TS<Str>>({{0, "x"s}}),
                                   list_delta<TS<Str>>({{2, "yz"s}})))),
                 values<Str>("abc"s, "xbc"s, "xbyz"s));

    // Keys added over time grow the tree; a dense leaf keeps its position
    // while the collection only grows.
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Int, TS<Str>>>(
                     lift<ReduceLiftedStrCat>(),
                     values<Value>(dict_delta<Int, TS<Str>>({{0, "a"s}, {1, "b"s}}),
                                   dict_delta<Int, TS<Str>>({{2, "c"s}}),
                                   dict_delta<Int, TS<Str>>({{1, "B"s}}),
                                   dict_delta<Int, TS<Str>>({{3, "d"s}, {4, "e"s}})))),
                 values<Str>("ab"s, "abc"s, "aBc"s, "aBcde"s));
}

TEST_CASE("reduce: a lifted reduce keeps one output identity through every key count")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    // t0 two keys (a tree root), t1 one key (the element itself), t2 no key
    // (an invalid output: the probe does not evaluate), t3 three keys (a
    // wider tree with a re-planned cell array), t4 a value tick. Every shape
    // is copied into the one snapshot (RFC 0047), so the designated source
    // is set once and never moves.
    const auto input = values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                                     dict_delta<Str, TS<Int>>({}, {"b"s}),
                                     dict_delta<Str, TS<Int>>({}, {"a"s}),
                                     dict_delta<Str, TS<Int>>({{"a"s, 1}, {"c"s, 5}, {"d"s, 7}}),
                                     dict_delta<Str, TS<Int>>({{"a"s, 10}}));
    ReduceIdentityProbe::last.reset();
    CHECK_OUTPUT(eval_node<LiftedReduceIdentityGraph>(input), values<Bool>(true, false, none, false, false));
}

TEST_CASE("reduce: a lifted reduce follows same-cycle key churn and slot reuse through its leaf routes")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    // t1 removes b and adds d in one cycle (d reuses b's slot), t2 ticks a
    // value through the direct route, t3 removes two keys and adds two, t4
    // ticks every key (the dense position list), t5 empties the dictionary.
    CHECK_OUTPUT((eval_node<stdlib::reduce_, TSD<Str, TS<Int>>>(
                     fn<stdlib::add_>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}}),
                                   dict_delta<Str, TS<Int>>({{"d"s, 4}}, {"b"s}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                                   dict_delta<Str, TS<Int>>({{"e"s, 5}, {"f"s, 6}}, {"a"s, "c"s}),
                                   dict_delta<Str, TS<Int>>({{"d"s, 40}, {"e"s, 50}, {"f"s, 60}}),
                                   dict_delta<Str, TS<Int>>({}, {"d"s, "e"s, "f"s})))),
                 values<Int>(6, 8, 17, 15, 150, none));
}
