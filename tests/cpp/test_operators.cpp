// Operator overload dispatch (Phase 1): one logical name (`add_`) collecting several
// implementations, with the most specific selected at the `wire<>` call. Proves the
// runtime registry + TypePattern matcher end to end — specific beats generic, generic
// is the fallback, and no-match / ambiguity raise.

#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/types/operator_type_resolution.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/operators/convert_target.h>
#include <hgraph/lib/std/operators/impl/conversion_impl.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/types/context_wiring.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/type_pattern.h>
#include <hgraph/types/type_resolution.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    // The operator: a name + general signature. Not executable — it only anchors the
    // overload set under the name "add".
    struct add_ : Operator<"add", In<"lhs", TsVar<"S">>, In<"rhs", TsVar<"S">>, Out<TsVar<"S">>>
    {
    };

    // Specific implementation: integer add (rank 0 — fully concrete).
    struct add_ints
    {
        static constexpr auto name = "add_ints";
        static void           eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    // A second integer add with the identical signature — used only to provoke an
    // ambiguity (two candidates tied at the minimum rank).
    struct add_ints_dup
    {
        static constexpr auto name = "add_ints_dup";
        static void           eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    // Generic fallback (a stand-in for a real generic add): authored over a deferred
    // ``S`` and emits its left input — enough to prove it was the one selected. Rank is
    // high (two top-level variables), so a concrete impl always beats it.
    struct add_generic
    {
        static constexpr auto name = "add_generic";
        static void eval(In<"lhs", TsVar<"S">> lhs, In<"rhs", TsVar<"S">> rhs, Out<TsVar<"S">> out)
        {
            static_cast<void>(rhs);
            const Value delta = capture_delta(lhs.base());
            apply_delta(out, delta.view());
        }
    };

    template <fixed_string Name, typename T>
    struct exact_auto_const_ : Operator<Name, In<"ts", TS<T>>, Out<TS<T>>>
    {
    };

    template <typename T>
    struct exact_auto_const_impl
    {
        static void eval(In<"ts", TS<T>> ts, Out<TS<T>> out) { out.set(ts.value()); }
    };

    using exact_int_auto_const_ = exact_auto_const_<"exact_int_auto_const", Int>;
    using exact_int8_auto_const_ = exact_auto_const_<"exact_int8_auto_const", std::int8_t>;
    using exact_float_auto_const_ = exact_auto_const_<"exact_float_auto_const", Float>;
    using exact_float32_auto_const_ = exact_auto_const_<"exact_float32_auto_const", float>;

    struct requires_auto_const_
        : Operator<"requires_auto_const", In<"ts", TS<Float>>,
                   Scalar<"option", Int>, Out<TS<Float>>>
    {
    };

    struct requires_auto_const_impl
    {
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return operator_type_resolution::ts_value_schema_at(context, 0) ==
                       scalar_descriptor<Float>::value_meta() &&
                   operator_type_resolution::time_series_schema_at(context, 1) == nullptr;
        }

        static void eval(In<"ts", TS<Float>> ts, Scalar<"option", Int>, Out<TS<Float>> out)
        {
            out.set(ts.value());
        }
    };

    // --- a scalar-argument operator: in * factor (exercises scalar matching + bundle) ---
    struct scale_ : Operator<"scale", In<"in", TsVar<"S">>, Scalar<"factor", ScalarVar<"T">>, Out<TsVar<"S">>>
    {
    };
    struct scale_int
    {
        static constexpr auto name = "scale_int";
        static void           eval(In<"in", TS<Int>> in, Scalar<"factor", Int> factor, Out<TS<Int>> out)
        {
            out.set(in.value() * factor.value());
        }
    };

    struct scale_int_by_float
    {
        static constexpr auto name = "scale_int_by_float";
        static void           eval(In<"in", TS<Int>>, Scalar<"factor", Float>, Out<TS<Int>> out) { out.set(Int{-1}); }
    };

    struct accept_any_scalar_
        : Operator<"accept_any_scalar", In<"ts", TS<Int>>,
                   Scalar<"option", ScalarVar<"O">>, Out<TS<Int>>>
    {
    };

    struct accept_any_scalar_impl
    {
        static void eval(In<"ts", TS<Int>> ts,
                         Scalar<"option", ScalarVar<"O">> option,
                         Out<TS<Int>> out)
        {
            static_cast<void>(option);
            out.set(ts.value());
        }
    };

    // --- a requires_-gated operator: the gate vetoes the specific overload ---
    struct gated_ : Operator<"gated", In<"in", TsVar<"S">>, Out<TsVar<"S">>>
    {
    };
    struct gated_passthrough
    {
        static void eval(In<"in", TsVar<"S">> in, Out<TsVar<"S">> out)
        {
            const Value delta = capture_delta(in.base());
            apply_delta(out, delta.view());
        }
    };
    struct gated_int_on  // specific, accepted
    {
        static bool requires_(const ResolutionMap &) { return true; }
        static void eval(In<"in", TS<Int>> in, Out<TS<Int>> out) { out.set(in.value()); }
    };
    struct gated_int_off  // specific, vetoed
    {
        static bool requires_(const ResolutionMap &) { return false; }
        static void eval(In<"in", TS<Int>> in, Out<TS<Int>> out) { out.set(in.value()); }
    };

    struct sink_ : Operator<"sink", In<"ts", TsVar<"S">>>
    {
    };
    struct sink_any
    {
        static void eval(In<"ts", TsVar<"S">> ts) { static_cast<void>(ts); }
    };

    struct packed_sum_
        : Operator<"packed_sum", VarIn<"values", TS<ScalarVar<"T">>>, Out<TS<ScalarVar<"T">>>>
    {
    };

    struct packed_sum_impl
    {
        static constexpr bool schedule_on_start = true;

        static void eval(In<"values", Args<TS<ScalarVar<"T">>>, InputValidity::Unchecked> values,
                         Out<TS<ScalarVar<"T">>> out)
        {
            Int total = 0;
            for (std::size_t i = 0; i < values.size(); ++i)
            {
                const auto child = values[i];
                if (child.valid()) { total += child.base().value().checked_as<Int>(); }
            }
            const Value value{total};
            out.apply(value.view());
        }
    };

    struct packed_ref_probe_ : Operator<"packed_ref_probe", VarIn<"values", TS<Int>>, Out<TS<Bool>>>
    {};

    struct packed_ref_probe_impl
    {
        static constexpr bool schedule_on_start = true;

        static void eval(In<"values", REF<Args<TS<Int>>>, InputValidity::Unchecked> values, Out<TS<Bool>> out) {
            const TimeSeriesReference ref = values.value();
            out.set(ref.is_non_peered() && ref.items().size() == 2 && ref[0].is_peered() && ref[1].is_peered());
        }
    };

    struct packed_count_
        : Operator<"packed_count", VarIn<"values", TsVar<"S">>, VarKwIn<"named">, Out<TS<Int>>>
    {
    };

    struct packed_count_impl
    {
        static constexpr bool schedule_on_start = true;

        static void eval(In<"values", Kwargs<>, InputValidity::Unchecked> values, Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(values.size()));
        }
    };

    struct packed_typed_count_ : Operator<"packed_typed_count", VarKwIn<"values">, Out<TS<Int>>>
    {};

    struct packed_typed_int_str_impl
    {
        static constexpr bool schedule_on_start = true;

        static void eval(In<"values", Kwargs<Field<"number", TS<Int>>, Field<"text", TS<Str>>>>, Out<TS<Int>> out) {
            out.set(Int{1});
        }
    };

    struct packed_typed_str_int_impl
    {
        static constexpr bool schedule_on_start = true;

        static void eval(In<"values", Kwargs<Field<"number", TS<Str>>, Field<"text", TS<Int>>>>, Out<TS<Int>> out) {
            out.set(Int{2});
        }
    };

    struct packed_named_count_graph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Str>> rhs)
        {
            return wire<packed_count_>(w, arg<"lhs">(lhs), arg<"rhs">(rhs)).as<TS<Int>>();
        }
    };

    struct packed_positional_count_
        : Operator<"packed_positional_count", VarIn<"values", TsVar<"S">>, Out<TS<Int>>>
    {
    };

    struct packed_keyword_count_
        : Operator<"packed_keyword_count", VarKwIn<"values">, Out<TS<Int>>>
    {
    };

    struct packed_offset_sum_
        : Operator<"packed_offset_sum",
                   VarIn<"values", TS<ScalarVar<"T">>>,
                   Scalar<"offset", Int>,
                   Out<TS<ScalarVar<"T">>>>
    {
    };

    struct packed_offset_sum_impl
    {
        static void eval(In<"values", Args<TS<ScalarVar<"T">>>, InputValidity::Unchecked> values,
                         Scalar<"offset", Int> offset,
                         Out<TS<ScalarVar<"T">>> out)
        {
            Int total = offset.value();
            for (std::size_t i = 0; i < values.size(); ++i)
            {
                const auto child = values[i];
                if (child.valid()) { total += child.base().value().checked_as<Int>(); }
            }
            const Value value{total};
            out.apply(value.view());
        }
    };

    struct frame_identity_
        : Operator<"frame_identity",
                   In<"ts", TS<FrameOf<ScalarVar<"S">>>>,
                   Out<TS<FrameOf<ScalarVar<"S">>>>>
    {
    };

    struct frame_identity_impl
    {
        static void eval(In<"ts", TS<FrameOf<ScalarVar<"S">>>> ts,
                         Out<TS<FrameOf<ScalarVar<"S">>>> out)
        {
            out.set(ts.value());
        }
    };

    struct route_shape_ : Operator<"route_shape", In<"condition", TS<Bool>>, In<"ts", TsVar<"S">>,
                                   In<"pulse", SIGNAL>>
    {
    };
    struct route_shape_any
    {
        static void eval(In<"condition", TS<Bool>> condition, In<"ts", TsVar<"S">> ts,
                         In<"pulse", SIGNAL> pulse)
        {
            static_cast<void>(condition);
            static_cast<void>(ts);
            static_cast<void>(pulse);
        }
    };
    struct route_shape_labeled
    {
        static auto defaults() { return std::tuple{arg<"label">(Str{})}; }

        static void eval(In<"condition", TS<Bool>> condition, In<"ts", TsVar<"S">> ts,
                         In<"pulse", SIGNAL> pulse, Scalar<"label", Str> label)
        {
            static_cast<void>(condition);
            static_cast<void>(ts);
            static_cast<void>(pulse);
            static_cast<void>(label);
        }
    };

    struct double_ : Operator<"double", In<"in", TS<Int>>, Out<TS<Int>>>
    {
    };
    struct double_graph
    {
        static constexpr auto name = "double_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> in)
        {
            return wire<add_ints>(w, in, in);
        }
    };

    struct any_window_mean_ : Operator<"any_window_mean", In<"window", TSWAny<Float>>, Out<TS<Float>>>
    {};
    struct any_window_mean_graph
    {
        static constexpr auto  name = "any_window_mean_graph";
        static Port<TS<Float>> compose(Wiring &w, Port<TSWAny<Float>> window) {
            return wire<stdlib::mean>(w, window).as<TS<Float>>();
        }
    };

    struct count_signal_ : Operator<"count_signal_op", In<"pulse", SIGNAL>, Out<TS<Int>>>
    {
    };
    struct count_signal_node
    {
        static constexpr auto name = "count_signal_node";
        static void           eval(In<"pulse", SIGNAL> pulse, State<Int> count, Out<TS<Int>> out)
        {
            if (!pulse.ticked()) { return; }
            const Int next = count.get() + 1;
            count.set(next);
            out.set(next);
        }
    };

    struct count_signal_graph_ : Operator<"count_signal_graph_op", In<"pulse", SIGNAL>, Out<TS<Int>>>
    {
    };
    struct count_signal_graph
    {
        static constexpr auto name = "count_signal_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<SIGNAL> pulse)
        {
            return wire<count_signal_node>(w, pulse);
        }
    };

    struct choose_ : Operator<"choose", In<"lhs", TS<Int>>, In<"rhs", TS<Int>>,
                                      Scalar<"side", Str>, Out<TS<Int>>>
    {
    };
    struct choose_lhs
    {
        static constexpr auto name = "choose_lhs";
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const Str *side = context.scalar_as<Str>("side");
            return side != nullptr && *side == "lhs";
        }
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs,
                         Scalar<"side", Str> side, Out<TS<Int>> out)
        {
            static_cast<void>(rhs);
            static_cast<void>(side);
            out.set(lhs.value());
        }
    };
    struct choose_rhs
    {
        static constexpr auto name = "choose_rhs";
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const Str *side = context.scalar_as<Str>("side");
            return side != nullptr && *side == "rhs";
        }
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs,
                         Scalar<"side", Str> side, Out<TS<Int>> out)
        {
            static_cast<void>(lhs);
            static_cast<void>(side);
            out.set(rhs.value());
        }
    };

    struct rank_ : Operator<"rank", In<"lhs", TsVar<"L">>, In<"rhs", TsVar<"R">>, Out<TsVar<"O">>>
    {
    };
    struct rank_aligned
    {
        static constexpr auto name = "rank_aligned";
        static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"T">>> rhs,
                         Out<TS<ScalarVar<"T">>> out)
        {
            static_cast<void>(rhs);
            out.apply(lhs.base().value());
        }
    };
    struct rank_independent
    {
        static constexpr auto name = "rank_independent";
        static void eval(In<"lhs", TS<ScalarVar<"A">>> lhs, In<"rhs", TS<ScalarVar<"B">>> rhs,
                         Out<TS<ScalarVar<"A">>> out)
        {
            static_cast<void>(rhs);
            out.apply(lhs.base().value());
        }
    };

    struct variadic_rank_ : Operator<"variadic_rank",
                                     In<"a", TS<Int>>,
                                     In<"b", TS<Int>>,
                                     In<"c", TS<Int>>,
                                     Out<TS<Int>>>
    {
    };
    struct variadic_rank_fixed
    {
        static constexpr auto name = "variadic_rank_fixed";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> first, Port<TS<Int>>, Port<TS<Int>>)
        {
            return first;
        }
    };
    struct variadic_rank_fallback
    {
        static constexpr auto name = "variadic_rank_fallback";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> first, VarIn<"rest", TS<Int>> rest)
        {
            static_cast<void>(rest);
            return first;
        }
    };

    struct packed_varin_prefer_ : Operator<"packed_varin_prefer", In<"ts", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct packed_varin_prefer_tsl
    {
        static constexpr auto name = "packed_varin_prefer_tsl";
        static Port<TS<Int>>  compose(Wiring &, Port<TSL<TS<Int>>>)
        {
            return {};
        }
    };
    struct packed_varin_prefer_variadic
    {
        static constexpr auto name = "packed_varin_prefer_variadic";
        static Port<TS<Int>>  compose(Wiring &, VarIn<"ts", TS<Int>>)
        {
            return {};
        }
    };

    // Constraints on an array's size and on a bundle's schema (hgraph#2287).
    struct sized_array_ : Operator<"sized_array", In<"in", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct sized_array_impl
    {
        static void eval(In<"in", TS<ArrayOf<Float, SIZE<"N", 2, 3>>>>, Out<TS<Int>> out) { out.set(1); }
    };

    using AllowedPack = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Str>>>;
    using RefPack     = UnNamedTSB<Field<"a", REF<TS<Int>>>, Field<"b", TS<Str>>>;
    using OtherPack   = UnNamedTSB<Field<"a", TS<Float>>>;

    struct constrained_pack_ : Operator<"constrained_pack", In<"in", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct constrained_pack_impl
    {
        static void eval(In<"in", UnNamedTSB<TsVar<"P", AllowedPack>>>, Out<TS<Int>> out) { out.set(1); }
    };

    struct constrained_ : Operator<"constrained", In<"in", TsVar<"S">>, Out<TsVar<"S">>>
    {
    };
    struct constrained_int
    {
        static void eval(In<"in", TS<ScalarVar<"T", Int>>> in,
                         Out<TS<ScalarVar<"T", Int>>> out)
        {
            out.apply(in.base().value());
        }
    };

    struct echo_ : Operator<"echo", In<"in", TsVar<"S">>, Out<TsVar<"S">>>
    {
    };
    [[nodiscard]] inline WiringArg ts_arg(const TSValueTypeMetaData *schema)
    {
        WiringArg arg;
        arg.kind        = WiringArg::Kind::TimeSeries;
        arg.port.schema = schema;
        return arg;
    }

    struct SinkGraph
    {
        static constexpr auto name = "sink_graph";
        static void           compose(Wiring &w)
        {
            auto a = wire<stdlib::replay_impl, TS<Int>>(w, Str{"a"});
            wire<sink_>(w, a);
        }
    };

    struct EchoSetGraph
    {
        static constexpr auto name = "echo_set_graph";
        static void           compose(Wiring &w)
        {
            auto out = wire<echo_, TSS<Int>>(w, stdlib::make_set<Int>({Int{1}, Int{2}}));
            wire<stdlib::dense_record_impl>(w, out, Str{"out"});
        }
    };

    template <typename Graph, typename Seed>
    GraphExecutorValue run_graph(Seed seed)
    {
        GraphBuilder gb = build_graph<Graph>();
        seed(gb.global_state());
        GraphExecutorBuilder eb;
        eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
        GraphExecutorValue ex = eb.make_executor();
        ex.view().run();
        return ex;
    }
}  // namespace

TEST_CASE("operators: the most specific overload is selected (TS<Int> beats the generic)")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    register_overload<add_, add_ints>();
    register_overload<add_, add_generic>();

    // add_ints ran (sums); had the generic won, the output would equal "a".
    CHECK_OUTPUT(eval_node<add_>(values<Int>(1, 2, 3), values<Int>(10, 20, 30)), values<Int>(11, 22, 33));
}

TEST_CASE("operators: the generic overload is the fallback when no specific one matches")
{
    (void)TypeRegistry::instance().register_scalar<Str>("str");
    register_overload<add_, add_ints>();     // rejects TS<Str>
    register_overload<add_, add_generic>();  // matches anything

    // add_generic ran: it emits its left input.
    CHECK_OUTPUT(eval_node<add_>(values<Str>(Str{"x"}, Str{"y"}), values<Str>(Str{"p"}, Str{"q"})),
                 values<Str>(Str{"x"}, Str{"y"}));
}

TEST_CASE("operators: Args node inputs are homogeneous variadic candidates")
{
    register_overload<packed_sum_, packed_sum_impl>();
    register_overload<packed_offset_sum_, packed_offset_sum_impl>();
    register_overload<packed_ref_probe_, packed_ref_probe_impl>();

    CHECK_OUTPUT(eval_node<packed_sum_>(values<Int>(1, 2), values<Int>(10, 20), values<Int>(100, 200)),
                 values<Int>(111, 222));
    CHECK_OUTPUT((eval_node<packed_sum_, TS<Int>>()), values<Int>(0));
    REQUIRE_THROWS_AS(eval_node<packed_sum_>(values<Int>(1), values<Str>(Str{"x"})), OperatorResolutionError);
    CHECK_OUTPUT(eval_node<packed_offset_sum_>(values<Int>(1), values<Int>(10), arg<"offset">(Int{100})),
                 values<Int>(111));
    CHECK_OUTPUT(eval_node<packed_ref_probe_>(values<Int>(1), values<Int>(2)), values<Bool>(true));
}

TEST_CASE("operators: Kwargs node inputs receive positional and named bundle fields")
{
    register_overload<packed_count_, packed_count_impl>();

    CHECK_OUTPUT(eval_node<packed_count_>(values<Int>(1), values<Str>(Str{"x"})), values<Int>(2));
    CHECK_OUTPUT(eval_node<packed_named_count_graph>(values<Int>(1), values<Str>(Str{"x"})), values<Int>(2));
}

TEST_CASE("operators: Kwargs node packs can preserve positional-only and keyword-only contracts")
{
    register_overload<packed_positional_count_, packed_count_impl, OperatorNodePack::PositionalOnly>();
    register_overload<packed_keyword_count_, packed_count_impl, OperatorNodePack::KeywordOnly>();

    CHECK_OUTPUT(eval_node<packed_positional_count_>(values<Int>(1), values<Str>(Str{"x"})), values<Int>(2));
    CHECK_OUTPUT((eval_node<packed_positional_count_, TS<Int>>()), values<Int>(0));
    REQUIRE_THROWS_AS(
        eval_node<packed_positional_count_>(arg<"named">(values<Int>(1))),
        OperatorResolutionError);

    CHECK_OUTPUT(
        eval_node<packed_keyword_count_>(arg<"lhs">(values<Int>(1)), arg<"rhs">(values<Str>(Str{"x"}))),
        values<Int>(2));
    CHECK_OUTPUT((eval_node<packed_keyword_count_, TS<Int>>()), values<Int>(0));
    REQUIRE_THROWS_AS(eval_node<packed_keyword_count_>(values<Int>(1)), OperatorResolutionError);
}

TEST_CASE("operators: aggregate node packs enforce inclusive cardinality bounds") {
    register_overload<packed_sum_, packed_sum_impl, OperatorNodePack::Infer, OperatorPackCardinality{2, 3}>();
    register_overload<packed_positional_count_, packed_count_impl, OperatorNodePack::PositionalOnly,
                      OperatorPackCardinality{2, 3}>();
    register_overload<packed_keyword_count_, packed_count_impl, OperatorNodePack::KeywordOnly, OperatorPackCardinality{1, 2}>();

    CHECK_OUTPUT(eval_node<packed_sum_>(values<Int>(1), values<Int>(2)), values<Int>(3));
    REQUIRE_THROWS_AS(eval_node<packed_sum_>(values<Int>(1)), OperatorResolutionError);

    CHECK_OUTPUT(eval_node<packed_positional_count_>(values<Int>(1), values<Str>(Str{"x"})), values<Int>(2));
    REQUIRE_THROWS_AS(eval_node<packed_positional_count_>(values<Int>(1)), OperatorResolutionError);
    REQUIRE_THROWS_AS(eval_node<packed_positional_count_>(values<Int>(1), values<Int>(2), values<Int>(3), values<Int>(4)),
                      OperatorResolutionError);

    CHECK_OUTPUT(eval_node<packed_keyword_count_>(arg<"value">(values<Int>(1))), values<Int>(1));
    REQUIRE_THROWS_AS((eval_node<packed_keyword_count_, TS<Int>>()), OperatorResolutionError);
    REQUIRE_THROWS_AS(
        eval_node<packed_keyword_count_>(arg<"a">(values<Int>(1)), arg<"b">(values<Int>(2)), arg<"c">(values<Int>(3))),
        OperatorResolutionError);

    const auto positional = OperatorRegistry::instance().overload_signatures("packed_positional_count");
    REQUIRE(positional.size() == 1);
    CHECK((positional.front().positional_pack_cardinality == OperatorPackCardinality{2, 3}));
    const auto keyword = OperatorRegistry::instance().overload_signatures("packed_keyword_count");
    REQUIRE(keyword.size() == 1);
    CHECK((keyword.front().keyword_pack_cardinality == OperatorPackCardinality{1, 2}));
}

TEST_CASE("operators: typed Kwargs node packs preserve names and field schemas") {
    register_overload<packed_typed_count_, packed_typed_int_str_impl, OperatorNodePack::KeywordOnly>();
    register_overload<packed_typed_count_, packed_typed_str_int_impl, OperatorNodePack::KeywordOnly>();

    CHECK_OUTPUT(eval_node<packed_typed_count_>(arg<"number">(values<Int>(1)), arg<"text">(values<Str>(Str{"x"}))), values<Int>(1));
    CHECK_OUTPUT(eval_node<packed_typed_count_>(arg<"text">(values<Str>(Str{"x"})), arg<"number">(values<Int>(1))), values<Int>(1));
    CHECK_OUTPUT(eval_node<packed_typed_count_>(arg<"number">(values<Str>(Str{"x"})), arg<"text">(values<Int>(1))), values<Int>(2));
    REQUIRE_THROWS_AS(eval_node<packed_typed_count_>(arg<"other">(values<Int>(1)), arg<"text">(values<Str>(Str{"x"}))),
                      OperatorResolutionError);
}

TEST_CASE("operators: no matching overload raises")
{
    (void)TypeRegistry::instance().register_scalar<Str>("str");
    register_overload<add_, add_ints>();  // only the int overload — nothing matches TS<Str>

    REQUIRE_THROWS_AS(eval_node<add_>(values<Str>(Str{"x"}), values<Str>(Str{"y"})), OperatorResolutionError);
}

TEST_CASE("operators: an ambiguous overload (tied at the minimum rank) raises")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    register_overload<add_, add_ints>();
    register_overload<add_, add_ints_dup>();  // identical signature -> same rank

    REQUIRE_THROWS_AS(eval_node<add_>(values<Int>(1), values<Int>(2)), OperatorResolutionError);
}

TEST_CASE("operators: a nominal leaf overload beats inherited Bundle inputs")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *animal = registry.bundle("tests.operator", "Animal", {{"id", integer}});
    const auto *dog = registry.bundle(
        "tests.operator", "Dog", {{"id", integer}, {"barks", registry.value_type("bool")}}, {animal});
    const auto *puppy = registry.bundle(
        "tests.operator", "Puppy",
        {{"id", integer}, {"barks", registry.value_type("bool")}, {"young", registry.value_type("bool")}},
        {dog});

    const auto register_candidate = [&](const ValueTypeMetaData *schema, std::string label) {
        OperatorImpl impl;
        impl.name = "nominal_overload";
        impl.label = std::move(label);
        impl.params.push_back(ParamPattern{
            .kind = ParamPattern::Kind::Input,
            .name = "value",
            .ts = TypePattern::concrete(registry.ts(schema)),
        });
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
    };
    register_candidate(animal, "animal");
    register_candidate(dog, "dog");

    std::array<WiringArg, 1> args{ts_arg(registry.ts(puppy))};
    const auto resolved = OperatorRegistry::instance().resolve(
        "nominal_overload", std::span<const WiringArg>{args}, false);
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label == "dog");
    CHECK(registry.value_inheritance_distance(puppy, dog) == 1);
    CHECK(registry.value_inheritance_distance(puppy, animal) == 2);
}

TEST_CASE("operators: a repeated input variable accepts a narrower nominal input")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *animal = registry.bundle(
        "tests.operator.repeated", "Animal", {{"id", integer}});
    const auto *dog = registry.bundle(
        "tests.operator.repeated", "Dog",
        {{"id", integer}, {"barks", registry.value_type("bool")}}, {animal});

    register_overload<add_, add_generic>();

    std::array<WiringArg, 2> covariant_args{
        ts_arg(registry.ts(animal)), ts_arg(registry.ts(dog))};
    const auto resolved = OperatorRegistry::instance().resolve(
        "add", std::span<const WiringArg>{covariant_args}, true);
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.map.find_ts("S") == registry.ts(animal));

    std::array<WiringArg, 2> unsafe_args{
        ts_arg(registry.ts(dog)), ts_arg(registry.ts(animal))};
    REQUIRE_THROWS_AS(
        OperatorRegistry::instance().resolve(
            "add", std::span<const WiringArg>{unsafe_args}, true),
        OperatorResolutionError);
}

TEST_CASE("operators: frame acceptance and its ranking stay in step")
{
    // value_is_a and value_inheritance_distance advertise that
    // "value_is_a(c, b) holds exactly when this has a value". Accepting a
    // relation in one without ranking it in the other leaves overload
    // resolution with a match it cannot rank, so the two move together.
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.value_type("int");
    const auto *row      = registry.bundle(
        "tests.operator.frame_fallback", "Row", {{"id", integer}}, {}, true);
    const auto *typed_frame = registry.frame(row);
    const auto *bare_frame  = registry.value_type("frame");

    // The un-typed frame is the top of the family: accepted, and ranked as a
    // step AWAY from an exact match rather than equal to one.
    CHECK(registry.value_is_a(typed_frame, bare_frame));
    const auto fallback_distance = registry.value_inheritance_distance(typed_frame, bare_frame);
    REQUIRE(fallback_distance.has_value());
    CHECK(*fallback_distance > 0);

    // ... and an exact match still ranks zero, so it wins on distance.
    CHECK(registry.value_inheritance_distance(typed_frame, typed_frame) == 0);

    // Not symmetric: an un-specified frame does not satisfy a typed one, and
    // an unrankable pair must report no distance rather than zero.
    CHECK_FALSE(registry.value_is_a(bare_frame, typed_frame));
    CHECK_FALSE(registry.value_inheritance_distance(bare_frame, typed_frame).has_value());
}

TEST_CASE("operators: a named bundle and its structural twin rank as one type")
{
    // The other half of the same invariant: nominal_is_a now equates a named
    // bundle with its un-named structural twin, so the distance must be ZERO
    // -- they are the same type, not merely related.
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.value_type("int");
    const auto *named    = registry.bundle(
        "tests.operator.twin", "Named", {{"id", integer}}, {}, true);
    const auto *twin = named->wrapped_un_named;
    REQUIRE(twin != nullptr);

    CHECK(registry.value_is_a(named, twin));
    CHECK(registry.value_is_a(twin, named));
    CHECK(registry.value_inheritance_distance(named, twin) == 0);
    CHECK(registry.value_inheritance_distance(twin, named) == 0);
}

TEST_CASE("operators: a narrower Frame row selects the nearest nominal overload")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *animal = registry.bundle(
        "tests.operator.frame", "Animal", {{"id", integer}}, {}, true);
    const auto *dog = registry.bundle(
        "tests.operator.frame", "Dog",
        {{"id", integer}, {"barks", registry.value_type("bool")}}, {animal});
    const auto *puppy = registry.bundle(
        "tests.operator.frame", "Puppy",
        {{"id", integer}, {"barks", registry.value_type("bool")},
         {"young", registry.value_type("bool")}},
        {dog});

    const auto register_candidate = [&](const ValueTypeMetaData *row,
                                        std::string label) {
        OperatorImpl impl;
        impl.name = "frame_nominal_overload";
        impl.label = std::move(label);
        impl.params.push_back(ParamPattern{
            .kind = ParamPattern::Kind::Input,
            .name = "value",
            .ts = TypePattern::ts(ScalarPattern::frame(
                ScalarPattern::concrete(row))),
        });
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
    };
    register_candidate(animal, "animal");
    register_candidate(dog, "dog");

    std::array<WiringArg, 1> args{
        ts_arg(registry.ts(registry.frame(puppy)))};
    const auto resolved = OperatorRegistry::instance().resolve(
        "frame_nominal_overload", std::span<const WiringArg>{args}, false);
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label == "dog");
}

TEST_CASE("operators: identical conversion schemas select identity through references too")
{
    auto &registry = TypeRegistry::instance();
    stdlib::register_conversion_operators();
    const auto *bundle = registry.bundle(
        "tests.operator.identity", "Record", {{"id", registry.value_type("int")}});
    const auto *opaque = registry.opaque_python("tests.operator.identity.Object", {registry.any()});

    for (const auto *value : {registry.value_type("int"), registry.value_type("bool"),
                              registry.value_type("str"), registry.any(), bundle, opaque})
    {
        const auto *target = registry.ts(value);
        for (const auto *source : {target, registry.ref(target)})
        {
            std::array<WiringArg, 1> args{ts_arg(source)};
            const auto resolved = OperatorRegistry::instance().resolve(
                "convert", std::span<const WiringArg>{args}, true, target);
            REQUIRE(resolved.impl != nullptr);
            CHECK(resolved.impl->label.find("convert_identity") != std::string::npos);
        }
    }

    // The narrower convert candidate must not change explicit downcast_.
    std::array<WiringArg, 1> args{ts_arg(registry.ts(bundle))};
    const auto downcast = OperatorRegistry::instance().resolve(
        "downcast_", std::span<const WiringArg>{args}, true, registry.ts(bundle));
    REQUIRE(downcast.impl != nullptr);
    CHECK(downcast.impl->label.find("downcast_bundle") != std::string::npos);
}

TEST_CASE("operators: opaque nominal values preserve covariance, ranking, and conversion")
{
    auto &registry = TypeRegistry::instance();
    const auto *object = registry.any();
    const auto *animal = registry.opaque_python("tests.operator.opaque.Animal", {object});
    const auto *dog = registry.opaque_python("tests.operator.opaque.Dog", {animal});
    const auto *puppy = registry.opaque_python("tests.operator.opaque.Puppy", {dog});

    const auto register_candidate = [&](const ValueTypeMetaData *schema, std::string label) {
        OperatorImpl impl;
        impl.name = "opaque_nominal_overload";
        impl.label = std::move(label);
        impl.params.push_back(ParamPattern{
            .kind = ParamPattern::Kind::Input,
            .name = "value",
            .ts = TypePattern::concrete(registry.ts(schema)),
        });
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
    };
    register_candidate(object, "object");
    register_candidate(animal, "animal");
    register_candidate(dog, "dog");

    std::array<WiringArg, 1> args{ts_arg(registry.ts(puppy))};
    const auto resolved = OperatorRegistry::instance().resolve(
        "opaque_nominal_overload", std::span<const WiringArg>{args}, false);
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label == "dog");

    stdlib::register_conversion_operators();
    Wiring wiring{WiringKind::SubGraph};
    const auto source = WiringPortRef::boundary_source(0, {}, registry.ts(puppy));
    const auto adapted = graph_wiring_detail::adapt_source_for_input(
        wiring, registry.ts(animal), source);
    CHECK(adapted.schema == registry.ts(animal));
    CHECK(adapted.is_peered_source());

    const auto upcast = OperatorRegistry::instance().resolve(
        "convert", std::span<const WiringArg>{args}, true, registry.ts(animal));
    REQUIRE(upcast.impl != nullptr);
    CHECK(upcast.impl->label.find("convert_bundle_upcast") != std::string::npos);

    std::array<WiringArg, 1> base_args{ts_arg(registry.ts(animal))};
    const auto downcast = OperatorRegistry::instance().resolve(
        "convert", std::span<const WiringArg>{base_args}, true, registry.ts(dog));
    REQUIRE(downcast.impl != nullptr);
    CHECK(downcast.impl->label.find("convert_opaque_downcast") != std::string::npos);

    Value puppy_value{ValuePlanFactory::instance().type_for(puppy)};
    puppy_value.as_any().begin_mutation().set(Value{Int{7}});

    WiringArg puppy_scalar;
    puppy_scalar.kind = WiringArg::Kind::Scalar;
    puppy_scalar.scalar_value = puppy_value;
    puppy_scalar.scalar_meta = puppy;
    std::array<WiringArg, 1> scalar_args{puppy_scalar};
    const auto scalar_resolved = OperatorRegistry::instance().resolve(
        "opaque_nominal_overload", std::span<const WiringArg>{scalar_args}, false);
    REQUIRE(scalar_resolved.impl != nullptr);
    CHECK(scalar_resolved.impl->label == "dog");

    register_overload<add_, add_generic>();
    std::array<WiringArg, 2> bound_args{
        ts_arg(registry.ts(animal)), puppy_scalar};
    const auto bound_resolved = OperatorRegistry::instance().resolve(
        "add", std::span<const WiringArg>{bound_args}, true);
    REQUIRE(bound_resolved.impl != nullptr);
    CHECK(bound_resolved.map.find_ts("S") == registry.ts(animal));

    stdlib::register_standard_operators();
    const auto scalar_variable_resolved = OperatorRegistry::instance().resolve(
        "eq_", std::span<const WiringArg>{bound_args}, true);
    REQUIRE(scalar_variable_resolved.impl != nullptr);
    CHECK(scalar_variable_resolved.impl->label.find("eq_any") != std::string::npos);
    CHECK(scalar_variable_resolved.map.find_scalar("T") == animal);

    Wiring scalar_wiring{WiringKind::SubGraph};
    const auto lifted = operator_dispatch_detail::wire_scalar_const(
        scalar_wiring, puppy_scalar, registry.ts(animal));
    CHECK(lifted.schema == registry.ts(animal));

    const auto coerced = operator_dispatch_detail::coerce_scalar_value_to_meta(
        puppy_value, animal);
    REQUIRE(coerced.has_value());
    CHECK(coerced->schema() == animal);
    REQUIRE(coerced->as_any().get().valid());
    CHECK(coerced->as_any().get().checked_as<Int>() == 7);

    const auto *unrelated = registry.opaque_python(
        "tests.operator.opaque.Unrelated", {object});
    CHECK_FALSE(operator_dispatch_detail::coerce_scalar_value_to_meta(
                    puppy_value, unrelated)
                    .has_value());
}

TEST_CASE("operators: input adaptation preserves explicit REF fields in mixed bundles")
{
    auto &registry = TypeRegistry::instance();
    const auto *ts_int = registry.ts(registry.value_type("int"));
    const auto *ref_int = registry.ref(ts_int);
    const auto *source_schema = registry.un_named_tsb({{"keep", ref_int}, {"read", ref_int}});
    const auto *input_schema = registry.un_named_tsb({{"keep", ref_int}, {"read", ts_int}});

    Wiring wiring{WiringKind::SubGraph};
    auto source = WiringPortRef::boundary_source(0, {}, source_schema);
    const auto adapted = graph_wiring_detail::adapt_source_for_input(
        wiring, input_schema, std::move(source));

    REQUIRE(adapted.schema == input_schema);
    REQUIRE(adapted.schema->field_count() == 2);
    CHECK(adapted.schema->fields()[0].type == ref_int);
    CHECK(adapted.schema->fields()[1].type == ts_int);
    CHECK(adapted.is_boundary_source());
}

TEST_CASE("operators: an unregistered operator name raises")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    // No overloads registered this case (the registry is reset between cases).
    REQUIRE_THROWS_AS(eval_node<add_>(values<Int>(1), values<Int>(2)), OperatorResolutionError);
}

TEST_CASE("operators: resolution skips candidates that cannot beat the winner")
{
    auto &registry = TypeRegistry::instance();
    (void)registry.register_scalar<Int>("int");

    ParamPattern input{
        .kind = ParamPattern::Kind::Input,
        .name = "value",
        .ts = TypePattern::concrete(ts_type<TS<Int>>()),
    };
    OperatorImpl winner;
    winner.name = "rank_pruning_test";
    winner.label = "winner";
    winner.params = {input};
    winner.rank = 1;
    winner.requires_predicate = [](const ResolutionMap &, OperatorCallContext) {
        return true;
    };

    int losing_requires_calls = 0;
    OperatorImpl loser = winner;
    loser.label = "loser";
    loser.rank = 100;
    loser.requires_predicate = [&](const ResolutionMap &, OperatorCallContext) {
        ++losing_requires_calls;
        return true;
    };

    OperatorRegistry::instance().register_overload(std::move(winner));
    OperatorRegistry::instance().register_overload(std::move(loser));
    std::array<WiringArg, 1> args{ts_arg(ts_type<TS<Int>>())};

    const auto resolved = OperatorRegistry::instance().resolve(
        "rank_pruning_test", std::span<const WiringArg>{args}, false);

    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label == "winner");
    CHECK(losing_requires_calls == 0);
}

TEST_CASE("operators: a scalar argument is coerced and forwarded to the resolved node")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    register_overload<scale_, scale_int>();

    // The int32 factor is a wiring-time scalar argument; the resolved node coerces it to Int.
    CHECK_OUTPUT(eval_node<scale_>(values<Int>(1, 2, 3), std::int32_t{3}), values<Int>(3, 6, 9));
}

TEST_CASE("operators: a number is converted to an integer parameter only when it is an integer that fits")
{
    const auto coerced = [](const Value &source, const ValueTypeMetaData *target) {
        return operator_dispatch_detail::coerce_scalar_value_to_meta(source, target);
    };
    const auto *int8 = scalar_descriptor<std::int8_t>::value_meta();
    const auto *wide = scalar_descriptor<Int>::value_meta();
    const auto *real = scalar_descriptor<Float>::value_meta();

    for (const Int given : {Int{127}, Int{-128}, Int{0}})
    {
        const auto fitted = coerced(Value{given}, int8);
        REQUIRE(fitted.has_value());
        CHECK(fitted->view().checked_as<std::int8_t>() == given);
    }
    for (const Int given : {Int{128}, Int{300}, Int{-129}}) { CHECK_FALSE(coerced(Value{given}, int8).has_value()); }
    CHECK_FALSE(coerced(Value{std::numeric_limits<std::uint64_t>::max()}, wide).has_value());
    CHECK_FALSE(coerced(Value{Int{-1}}, scalar_descriptor<std::uint64_t>::value_meta()).has_value());
    for (const Float given : {2.9, 2.0, -0.0, 9223372036854775808.0, std::numeric_limits<Float>::quiet_NaN()})
    {
        CHECK_FALSE(coerced(Value{given}, wide).has_value());
        CHECK_FALSE(coerced(Value{given}, int8).has_value());
    }
    // Not part of the rule: an integer for a float, and a bool for an integer.
    CHECK(coerced(Value{Int{2}}, real).has_value());
    CHECK(coerced(Value{Bool{true}}, wide).has_value());

    // The same rule where C++ wires a node directly.
    using graph_wiring_detail::coerce_scalar_value;
    CHECK(coerce_scalar_value<std::int8_t>(Int{100}) == 100);
    CHECK(coerce_scalar_value<Float>(Int{2}) == 2.0);
    CHECK_THROWS_AS(coerce_scalar_value<Int>(2.9), std::invalid_argument);
    CHECK_THROWS_AS(coerce_scalar_value<Int>(2.0), std::invalid_argument);
    CHECK_THROWS_AS(coerce_scalar_value<std::int8_t>(Int{300}), std::invalid_argument);
}

TEST_CASE("operators: a float selects the candidate that takes a float")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<Float>("float");
    register_overload<scale_, scale_int>();
    register_overload<scale_, scale_int_by_float>();

    CHECK_OUTPUT(eval_node<scale_>(values<Int>(2), Int{3}), values<Int>(6));
    CHECK_OUTPUT(eval_node<scale_>(values<Int>(2), Float{2.0}), values<Int>(-1));
}

TEST_CASE("operators: an unconstrained scalar accepts concrete and absent values")
{
    register_overload<accept_any_scalar_, accept_any_scalar_impl>();

    CHECK_OUTPUT(eval_node<accept_any_scalar_>(values<Int>(1, 2), Int{7}),
                 values<Int>(1, 2));

    WiringArg absent;
    absent.kind = WiringArg::Kind::Scalar;
    std::array<WiringArg, 2> args{ts_arg(ts_type<TS<Int>>()), std::move(absent)};
    const auto resolved = OperatorRegistry::instance().resolve(
        "accept_any_scalar", std::span<const WiringArg>{args});
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.map.find_scalar("O") == nullptr);
}

TEST_CASE("operators: a requires_ predicate that passes keeps the specific overload")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    register_overload<gated_, gated_int_on>();      // specific, accepted
    register_overload<gated_, gated_passthrough>();  // generic fallback (high rank)

    std::array<WiringArg, 1> args{ts_arg(ts_type<TS<Int>>())};
    auto [impl, map, call_args, call_kwargs] = OperatorRegistry::instance().resolve("gated", std::span<const WiringArg>{args});
    REQUIRE(impl != nullptr);
    REQUIRE(impl->params.size() == 1);
    CHECK(ts_pattern_to_string(impl->params[0].ts) == "TS[int]");
}

TEST_CASE("operators: a requires_ predicate that fails vetoes the specific overload")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    register_overload<gated_, gated_int_off>();      // specific, vetoed
    register_overload<gated_, gated_passthrough>();  // generic fallback (high rank)

    std::array<WiringArg, 1> args{ts_arg(ts_type<TS<Int>>())};
    auto [impl, map, call_args, call_kwargs] = OperatorRegistry::instance().resolve("gated", std::span<const WiringArg>{args});
    CHECK(impl->rank > 0);  // the gate rejected the specific overload; the generic was selected
}

TEST_CASE("operators: expected output requirements exclude incompatible candidates")
{
    const auto *ts_int = ts_type<TS<Int>>();
    const auto *ts_str = ts_type<TS<Str>>();
    int live_requires_calls = 0;
    int historical_requires_calls = 0;

    OperatorImpl live;
    live.name = "output_requirement_filter";
    live.label = "live";
    live.has_output = true;
    live.output = TypePattern::var("OUT");
    live.requires_predicate = [&](const ResolutionMap &map, OperatorCallContext) {
        ++live_requires_calls;
        return map.find_ts("OUT") == ts_int;
    };

    OperatorImpl historical = live;
    historical.label = "historical";
    historical.requires_predicate = [&](const ResolutionMap &map, OperatorCallContext) {
        ++historical_requires_calls;
        return map.find_ts("OUT") == ts_str;
    };

    OperatorRegistry::instance().register_overload(std::move(live));
    OperatorRegistry::instance().register_overload(std::move(historical));

    const auto resolved = OperatorRegistry::instance().resolve(
        "output_requirement_filter", std::span<const WiringArg>{}, true, ts_int);

    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label == "live");
    CHECK(resolved.map.find_ts("OUT") == ts_int);
    CHECK(live_requires_calls == 1);
    CHECK(historical_requires_calls == 1);
}

TEST_CASE("operators: the TypePattern interpreter matches and ranks a nested TSL")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    const TSValueTypeMetaData *concrete = ts_type<TSL<TS<Int>, 2>>();

    // TSL[TS[~T], 2] — a partially-generic nested pattern.
    const TypePattern pattern = to_pattern<TSL<TS<ScalarVar<"T">>, 2>>();
    ResolutionMap     map;
    REQUIRE(ts_pattern_match(pattern, concrete, map));
    CHECK(map.find_scalar("T") == scalar_type<Int>());                 // the inner variable bound to int
    CHECK(ts_pattern_rank(pattern) < ts_pattern_rank(TypePattern::var("S")));  // nested var beats a bare var

    // A different fixed size does not match.
    ResolutionMap other;
    CHECK_FALSE(ts_pattern_match(to_pattern<TSL<TS<ScalarVar<"T">>, 3>>(), concrete, other));
}

TEST_CASE("operators: TSL TypePattern supports named SIZE variables")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const TSValueTypeMetaData *concrete = ts_type<TSL<TS<Int>, 2>>();
    const TypePattern pattern = to_pattern<TSL<TS<ScalarVar<"T">>, SIZE<"N">>>();

    ResolutionMap map;
    REQUIRE(ts_pattern_match(pattern, concrete, map));
    CHECK(map.find_scalar("T") == scalar_type<Int>());
    REQUIRE(map.find_size("N").has_value());
    CHECK(*map.find_size("N") == 2);
    CHECK(ts_pattern_resolve(pattern, map) == concrete);
    CHECK(ts_pattern_to_string(pattern) == "TSL[TS[~T], ~N]");

    using PairPattern = UnNamedTSB<Field<"lhs", TSL<TS<ScalarVar<"T">>, SIZE<"N">>>,
                                   Field<"rhs", TSL<TS<ScalarVar<"T">>, SIZE<"N">>>>;
    using PairConcreteMismatch = UnNamedTSB<Field<"lhs", TSL<TS<Int>, 2>>,
                                            Field<"rhs", TSL<TS<Int>, 3>>>;
    ResolutionMap repeated;
    CHECK_FALSE(ts_pattern_match(to_pattern<PairPattern>(), ts_type<PairConcreteMismatch>(), repeated));
}

TEST_CASE("operators: native concrete TypePatterns lower recursively")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<Float>("float");
    (void)TypeRegistry::instance().register_scalar<Str>("str");

    const TypePattern list_pattern = to_pattern<TSL<TS<Int>>>();
    CHECK(ts_pattern_to_string(list_pattern) == "TSL[TS[int], *]");

    ResolutionMap list_match;
    REQUIRE(ts_pattern_match(list_pattern, ts_type<TSL<TS<Int>, 2>>(), list_match));

    ResolutionMap unbounded_list_match;
    REQUIRE(ts_pattern_match(list_pattern, ts_type<TSL<TS<Int>>>(), unbounded_list_match));

    const TypePattern fixed_empty_pattern = to_pattern<TSL<TS<Int>, 0>>();
    CHECK(ts_pattern_to_string(fixed_empty_pattern) == "TSL[TS[int], 0]");
    ResolutionMap fixed_empty_match;
    REQUIRE(ts_pattern_match(fixed_empty_pattern, ts_type<TSL<TS<Int>, 0>>(), fixed_empty_match));
    ResolutionMap nonempty_mismatch;
    CHECK_FALSE(ts_pattern_match(fixed_empty_pattern, ts_type<TSL<TS<Int>, 2>>(), nonempty_mismatch));
    ResolutionMap zero_size;
    zero_size.bind_size("N", 0);
    const auto sized_list = to_pattern<TSL<TS<Int>, SIZE<"N">>>();
    CHECK(ts_pattern_resolve(sized_list, zero_size) == ts_type<TSL<TS<Int>, 0>>());
    const auto generic_list = to_pattern<TSL<TsVar<"Element">, SIZE<"N">>>();
    const auto substituted  = substitute_size_patterns(generic_list, {{"N", DimensionPattern::fixed(0)}});
    CHECK(ts_pattern_to_string(substituted) == "TSL[~Element, 0]");

    ResolutionMap list_mismatch;
    CHECK_FALSE(ts_pattern_match(list_pattern, ts_type<TSL<TS<Float>, 2>>(), list_mismatch));

    const TypePattern dict_pattern = to_pattern<TSD<Str, TS<Int>>>();
    CHECK(ts_pattern_to_string(dict_pattern) == "TSD[str, TS[int]]");

    ResolutionMap dict_match;
    REQUIRE(ts_pattern_match(dict_pattern, ts_type<TSD<Str, TS<Int>>>(), dict_match));
}

TEST_CASE("operators: operator helpers match recursive time-series patterns")
{
    namespace type_resolution = hgraph::operator_type_resolution;

    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<Str>("str");

    const auto *duration_window =
        TypeRegistry::instance().tsw_duration(scalar_type<Int>(), TimeDelta{10}, TimeDelta{2});
    using Bundle = UnNamedTSB<Field<"x", TS<Int>>>;
    std::array<WiringArg, 7> args{
        ts_arg(ts_type<TSL<TS<Int>, 2>>()),
        ts_arg(ts_type<TS<Int>>()),
        ts_arg(ts_type<TSS<Int>>()),
        ts_arg(ts_type<TSD<Str, TS<Int>>>()),
        ts_arg(ts_type<Bundle>()),
        ts_arg(ts_type<TSW<Int, 3, 1>>()),
        ts_arg(duration_window),
    };
    OperatorCallContext context{std::span<const WiringArg>{args}};

    CHECK(type_resolution::time_series_arg_matches<TSL<TS<ScalarVar<"T">>, SIZE<"N">>>(context, 0));
    CHECK(type_resolution::time_series_arg_matches<type_resolution::AnyTSL>(context, 0));
    CHECK(type_resolution::fixed_tsl_arg(context, 0) == ts_type<TSL<TS<Int>, 2>>());

    CHECK_FALSE(type_resolution::time_series_arg_matches<type_resolution::AnyTSL>(context, 1));
    CHECK(type_resolution::time_series_arg_matches<TS<ScalarVar<"T">>>(context, 1));

    const auto *tss = type_resolution::time_series_schema_at(context, 2);
    CHECK(type_resolution::time_series_schema_matches<type_resolution::AnyTSS>(tss));
    CHECK(tss == ts_type<TSS<Int>>());

    const auto *tsd = type_resolution::time_series_schema_at(context, 3);
    CHECK(type_resolution::time_series_schema_matches<type_resolution::AnyTSD>(tsd));
    CHECK(tsd == ts_type<TSD<Str, TS<Int>>>());

    const auto *tsb = type_resolution::time_series_schema_at(context, 4);
    CHECK(type_resolution::time_series_schema_matches<type_resolution::AnyTSB>(tsb));
    CHECK(tsb == ts_type<Bundle>());

    const auto *fixed_window = type_resolution::time_series_schema_at(context, 5);
    CHECK(type_resolution::time_series_schema_matches<type_resolution::AnyTSW>(fixed_window));
    CHECK(fixed_window == ts_type<TSW<Int, 3, 1>>());

    const auto *duration_window_arg = type_resolution::time_series_schema_at(context, 6);
    CHECK(type_resolution::time_series_schema_matches<type_resolution::AnyTSW>(duration_window_arg));
    CHECK(duration_window_arg == duration_window);
}

TEST_CASE("operators: shared TypePattern input matcher mirrors wiring semantics")
{
    namespace type_resolution = hgraph::operator_type_resolution;

    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const TypePattern signal = TypePattern::signal();
    ResolutionMap     strict_signal;
    CHECK_FALSE(ts_pattern_match(signal, ts_type<TS<Int>>(), strict_signal));

    ResolutionMap input_signal;
    CHECK(input_ts_pattern_match(signal, ts_type<TS<Int>>(), input_signal));
    CHECK(type_resolution::time_series_schema_matches<SIGNAL>(ts_type<TS<Int>>()));

    const TypePattern generic_ref = to_pattern<REF<TS<ScalarVar<"T">>>>();
    ResolutionMap     ref_input;
    REQUIRE(input_ts_pattern_match(generic_ref, ts_type<TS<Int>>(), ref_input));
    CHECK(ref_input.find_scalar("T") == scalar_type<Int>());

    ResolutionMap ref_output;
    CHECK_FALSE(output_ts_pattern_match(generic_ref, ts_type<TS<Int>>(), ref_output));

    const TypePattern nested_ref = to_pattern<TSL<REF<TS<ScalarVar<"U">>>, 2>>();
    ResolutionMap     nested_input;
    REQUIRE(input_ts_pattern_match(nested_ref, ts_type<TSL<TS<Int>, 2>>(), nested_input));
    CHECK(nested_input.find_scalar("U") == scalar_type<Int>());

    ResolutionMap nested_strict;
    CHECK_FALSE(ts_pattern_match(nested_ref, ts_type<TSL<TS<Int>, 2>>(), nested_strict));
}

TEST_CASE("operators: repeated input variables accept equivalent interior reference layouts")
{
    using RefDict = TSD<Str, REF<TS<Int>>>;
    using ValueDict = TSD<Str, TS<Int>>;

    const TypePattern variable = to_pattern<TsVar<"S">>();
    ResolutionMap runtime;
    REQUIRE(input_ts_pattern_match(variable, ts_type<RefDict>(), runtime));
    REQUIRE(input_ts_pattern_match(variable, ts_type<ValueDict>(), runtime));
    CHECK(runtime.find_ts("S") == ts_type<ValueDict>());
    CHECK_FALSE(input_ts_pattern_match(variable, ts_type<TSD<Str, TS<Float>>>(), runtime));

    // The inferred output is dereferenced; an explicit REF output is still strict.
    CHECK(output_ts_pattern_match(variable, ts_type<ValueDict>(), runtime));
    CHECK_FALSE(output_ts_pattern_match(variable, ts_type<RefDict>(), runtime));

    ResolutionMap typed;
    ts_unifier<TsVar<"S">>::unify(ts_type<RefDict>(), typed);
    ts_unifier<TsVar<"S">>::unify(ts_type<ValueDict>(), typed);
    CHECK(typed.find_ts("S") == ts_type<ValueDict>());
    CHECK_THROWS_AS((ts_unifier<TsVar<"S">>::unify(
                        ts_type<TSD<Str, TS<Float>>>(), typed)),
                    std::logic_error);

    ResolutionMap output_first;
    REQUIRE(output_ts_pattern_match(variable, ts_type<ValueDict>(), output_first));
    REQUIRE(input_ts_pattern_match(variable, ts_type<RefDict>(), output_first));
    REQUIRE(input_ts_pattern_match(variable, ts_type<ValueDict>(), output_first));
    CHECK(output_first.find_ts("S") == ts_type<ValueDict>());
}

TEST_CASE("operators: resolving a generic dereferences everything at every depth (#847)")
{
    auto &registry = TypeRegistry::instance();
    (void)registry.register_scalar<Int>("int");
    (void)registry.register_scalar<Str>("str");

    const TSValueTypeMetaData *refs   = ts_type<TSD<Str, REF<TS<Int>>>>();  // a map_ output
    const TSValueTypeMetaData *values = ts_type<TSD<Str, TS<Int>>>();
    const TypePattern          var    = TypePattern::var("S");

    // The matcher: a variable binds the schema with every reference followed.
    ResolutionMap nested;
    REQUIRE(input_ts_pattern_match(var, refs, nested));
    CHECK(nested.find_ts("S") == values);
    ResolutionMap wrapped;
    REQUIRE(ts_pattern_match(var, ts_type<REF<TSD<Str, REF<TS<Int>>>>>(), wrapped));
    CHECK(wrapped.find_ts("S") == values);
    ResolutionMap in_list;
    REQUIRE(ts_pattern_match(var, ts_type<TSL<REF<TS<Int>>, 2>>(), in_list));
    CHECK(in_list.find_ts("S") == ts_type<TSL<TS<Int>, 2>>());

    // The static unifier agrees.
    ResolutionMap unified;
    ts_unifier<TsVar<"S">>::unify(refs, unified);
    CHECK(unified.find_ts("S") == values);

    // Code that depends on a reference expresses it. A REF pattern binds under it:
    ResolutionMap element;
    REQUIRE(input_ts_pattern_match(to_pattern<TSD<ScalarVar<"K">, REF<TsVar<"V">>>>(), refs, element));
    CHECK(element.find_ts("V") == ts_type<TS<Int>>());
    // an initial resolution states the schema, so the port matches as supplied:
    ResolutionMap stated;
    stated.bind_ts("S", refs);
    CHECK(input_ts_pattern_match(var, refs, stated));
    CHECK(stated.find_ts("S") == refs);
    ResolutionMap stated_ref;  // a top-level REF too
    stated_ref.bind_ts("S", ts_type<REF<TS<Int>>>());
    CHECK(input_ts_pattern_match(var, ts_type<REF<TS<Int>>>(), stated_ref));
    // A TSB schema variable bound up front matches its pack as supplied too.
    const TSValueTypeMetaData *pack = registry.un_named_tsb({{"a", ts_type<REF<TS<Int>>>()}});
    ResolutionMap              pinned;
    pinned.bind_ts("P", pack);
    CHECK(input_ts_pattern_match(TypePattern::tsb_var("P"), pack, pinned));
    // And a requested output keeps a nested REF verbatim, on the runtime
    // matcher and on the static path's explicit output schema alike.
    ResolutionMap requested;
    REQUIRE(output_ts_pattern_match(var, refs, requested));
    CHECK(requested.find_ts("S") == refs);
    ResolutionMap requested_pinned;  // pinned to the same shape: accepted
    requested_pinned.bind_ts("S", refs);
    CHECK(output_ts_pattern_match(var, refs, requested_pinned));
    ResolutionMap requested_conflict;  // pinned to the values: the REF would be lost
    requested_conflict.bind_ts("S", values);
    CHECK_FALSE(output_ts_pattern_match(var, refs, requested_conflict));
    stdlib::register_standard_operators();
    Wiring wiring;
    auto   routed = wire<stdlib::replay_impl, TSD<Str, REF<TS<Int>>>>(wiring, std::string{"routed"});
    CHECK(routed.erased().schema == refs);
    // The static path mirrors the runtime matcher's pre-bound case: the
    // explicit output schema binds first, and the input as supplied then
    // matches it instead of re-binding the dereferenced schema.
    auto ref_source = wire<stdlib::replay_impl, REF<TS<Int>>>(wiring, std::string{"ref"});
    auto through    = wire<gated_passthrough, REF<TS<Int>>>(wiring, ref_source);
    CHECK(through.erased().schema == ts_type<REF<TS<Int>>>());
    // A requested output pack binds as requested; a pinned one matches as supplied.
    ResolutionMap requested_pack;
    ts_output_unifier<UnNamedTSB<TsVar<"P">>>::unify(pack, requested_pack);
    CHECK(requested_pack.find_ts("P") == pack);
    ResolutionMap pinned_pack;
    pinned_pack.bind_ts("P", pack);
    CHECK_NOTHROW(ts_unifier<UnNamedTSB<TsVar<"P">>>::unify(pack, pinned_pack));
    // The pre-bound shortcut skips only the dereference: constraints and the
    // pack's TSB kind are still enforced.
    ResolutionMap constrained;
    constrained.bind_ts("S", ts_type<TS<Float>>());
    CHECK_THROWS(ts_unifier<TsVar<"S", TS<Int>>>::unify(ts_type<TS<Float>>(), constrained));
    ResolutionMap not_a_pack;
    not_a_pack.bind_ts("P", ts_type<TS<Int>>());
    CHECK_THROWS(ts_unifier<UnNamedTSB<TsVar<"P">>>::unify(ts_type<TS<Int>>(), not_a_pack));

    // The contract rows (writing_nodes.rst) on the runtime side for a TSB
    // schema variable, and the strict matcher alongside the input one.
    const TSValueTypeMetaData *value_pack = registry.un_named_tsb({{"a", ts_type<TS<Int>>()}});
    ResolutionMap              strict_pack;  // an input-side schema variable dereferences
    REQUIRE(ts_pattern_match(TypePattern::tsb_var("P"), pack, strict_pack));
    CHECK(strict_pack.find_ts("P") == value_pack);
    ResolutionMap strict_ref;  // a pre-bound top-level REF matches as supplied
    strict_ref.bind_ts("S", ts_type<REF<TS<Int>>>());
    CHECK(ts_pattern_match(var, ts_type<REF<TS<Int>>>(), strict_ref));
    ResolutionMap requested_top_pack;  // a top-level requested pack binds verbatim
    REQUIRE(output_ts_pattern_match(TypePattern::tsb_var("P"), pack, requested_top_pack));
    CHECK(requested_top_pack.find_ts("P") == pack);
    // A pack nested in a structural requested output binds dereferenced, on
    // both sides.
    const TSValueTypeMetaData *list_of_packs = registry.tsl(pack, 1);
    ResolutionMap              nested_runtime;
    REQUIRE(output_ts_pattern_match(to_pattern<TSL<UnNamedTSB<TsVar<"P">>, 1>>(), list_of_packs, nested_runtime));
    CHECK(nested_runtime.find_ts("P") == value_pack);
    ResolutionMap nested_static;
    ts_output_unifier<TSL<UnNamedTSB<TsVar<"P">>, 1>>::unify(list_of_packs, nested_static);
    CHECK(nested_static.find_ts("P") == value_pack);
    // An earlier pack binding is compared structurally on both sides: a named
    // bundle agrees with the same unnamed one, as an input and as a request.
    const TSValueTypeMetaData *named_value_pack = registry.tsb("hgraph.test.g847::Values", {{"a", ts_type<TS<Int>>()}});
    const TSValueTypeMetaData *named_ref_pack = registry.tsb("hgraph.test.g847::Refs", {{"a", ts_type<REF<TS<Int>>>()}});
    ResolutionMap named_runtime;
    named_runtime.bind_ts("P", named_value_pack);
    CHECK(input_ts_pattern_match(TypePattern::tsb_var("P"), value_pack, named_runtime));
    ResolutionMap named_static;
    named_static.bind_ts("P", named_value_pack);
    CHECK_NOTHROW(ts_unifier<UnNamedTSB<TsVar<"P">>>::unify(value_pack, named_static));
    ResolutionMap named_requested_runtime;
    named_requested_runtime.bind_ts("P", named_ref_pack);
    CHECK(output_ts_pattern_match(TypePattern::tsb_var("P"), pack, named_requested_runtime));
    ResolutionMap named_requested_static;
    named_requested_static.bind_ts("P", named_ref_pack);
    CHECK_NOTHROW(ts_output_unifier<UnNamedTSB<TsVar<"P">>>::unify(pack, named_requested_static));
    // A REF around a whole requested bundle is followed on both sides; the
    // bundle's own REF fields are kept.
    ResolutionMap wrapped_runtime;
    REQUIRE(output_ts_pattern_match(TypePattern::tsb_var("P"), registry.ref(pack), wrapped_runtime));
    CHECK(wrapped_runtime.find_ts("P") == pack);
    ResolutionMap wrapped_static;
    ts_output_unifier<UnNamedTSB<TsVar<"P">>>::unify(registry.ref(pack), wrapped_static);
    CHECK(wrapped_static.find_ts("P") == pack);
}

TEST_CASE("operators: TypePattern supports recursive scalar container patterns")
{
    auto &registry = TypeRegistry::instance();
    (void)registry.register_scalar<Int>("int");
    (void)registry.register_scalar<Str>("str");

    {
        const TypePattern pattern = to_pattern<TS<HomogeneousTuple<ScalarVar<"T">>>>();
        ResolutionMap map;
        REQUIRE(ts_pattern_match(pattern, registry.ts(registry.list(scalar_type<Int>(), 0, true)), map));
        CHECK(map.find_scalar("T") == scalar_type<Int>());
        CHECK(ts_pattern_to_string(pattern) == "TS[tuple[~T, ...]]");
    }

    {
        const TypePattern pattern = to_pattern<TS<Tuple<Int, ScalarVar<"T">>>>();
        ResolutionMap map;
        REQUIRE(ts_pattern_match(
            pattern,
            registry.ts(registry.tuple({scalar_type<Int>(), scalar_type<Str>()})),
            map));
        CHECK(map.find_scalar("T") == scalar_type<Str>());
    }

    {
        const TypePattern pattern = to_pattern<TS<Map<Str, ScalarVar<"V">>>>();
        ResolutionMap map;
        REQUIRE(ts_pattern_match(pattern, registry.ts(registry.map(scalar_type<Str>(), scalar_type<Int>())), map));
        CHECK(map.find_scalar("V") == scalar_type<Int>());
    }

    {
        const TypePattern pattern = to_pattern<TS<Set<ScalarVar<"E">>>>();
        ResolutionMap map;
        REQUIRE(ts_pattern_match(pattern, registry.ts(registry.set(scalar_type<Int>())), map));
        CHECK(map.find_scalar("E") == scalar_type<Int>());
        CHECK(ts_pattern_to_string(pattern) == "TS[set[~E]]");
    }

    {
        const TypePattern pattern = to_pattern<TS<UnknownTuple<ScalarVar<"U">>>>();
        ResolutionMap map;
        REQUIRE(ts_pattern_match(pattern, registry.ts(registry.tuple({scalar_type<Int>(), scalar_type<Int>()})), map));
        CHECK(map.find_scalar("U") == scalar_type<Int>());
        CHECK(ts_pattern_to_string(pattern) == "TS[UnknownTuple[~U]]");
    }
}

TEST_CASE("operators: typed broad schema aliases match runtime schemas")
{
    using namespace hgraph::operator_type_resolution;

    auto &registry = TypeRegistry::instance();
    (void)registry.register_scalar<Int>("int");
    (void)registry.register_scalar<Str>("str");

    CHECK(time_series_schema_matches<AnyTS>(ts_type<TS<Int>>()));
    CHECK_FALSE(time_series_schema_matches<AnyTS>(ts_type<TSS<Int>>()));
    CHECK(time_series_schema_matches<AnyTSS>(ts_type<TSS<Int>>()));
    CHECK(time_series_schema_matches<AnyTSD>(ts_type<TSD<Int, TS<Str>>>()));
    CHECK(time_series_schema_matches<AnyTSL>(ts_type<TSL<TS<Int>, 2>>()));
    CHECK(time_series_schema_matches<AnyTSW>(ts_type<TSW<Int, 3, 1>>()));

    using Bundle = UnNamedTSB<Field<"x", TS<Int>>>;
    CHECK(time_series_schema_matches<AnyTSB>(ts_type<Bundle>()));
    CHECK(time_series_schema_matches<AnyREF>(registry.ref(ts_type<TS<Int>>())));
}

TEST_CASE("operators: a bare tuple conversion target resolves a Series element type")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *series = registry.ts(registry.series(integer));
    const auto pattern = to_pattern<TS<UnknownTuple<>>>();

    const auto *resolved = stdlib::resolve_convert_target(pattern, {&series, 1});

    REQUIRE(resolved != nullptr);
    REQUIRE(resolved->value_schema != nullptr);
    CHECK(resolved->value_schema->has(ValueTypeFlags::VariadicTuple));
    CHECK(resolved->value_schema->element_type == integer);
}

TEST_CASE("operators: bare TSD conversion distinguishes nested values from tuple zip")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *text = registry.value_type("str");
    const auto pattern = to_pattern<TSD<ScalarVar<"K">, TsVar<"V">>>();

    const auto *nested = registry.tsd(integer, registry.ts(integer));
    const std::array<const TSValueTypeMetaData *, 2> live_inputs{
        registry.ts(text), nested};
    const auto *live = stdlib::resolve_convert_target(pattern, live_inputs);
    REQUIRE(live != nullptr);
    REQUIRE(live->kind == TSTypeKind::TSD);
    // Pin the observed nested type, allowing the current runtime to choose
    // owned or reference-backed storage. The public wiring test below the
    // operator layer verifies that later value ticks remain live.
    CHECK(registry.dereference(live->element_ts()) == nested);

    const auto *key_tuple = registry.ts(registry.list(text, 0, true));
    const auto *value_tuple = registry.ts(registry.list(integer, 0, true));
    const std::array<const TSValueTypeMetaData *, 2> zip_inputs{
        key_tuple, value_tuple};
    const auto *zip = stdlib::resolve_convert_target(pattern, zip_inputs);
    REQUIRE(zip != nullptr);
    REQUIRE(zip->kind == TSTypeKind::TSD);
    CHECK(zip->element_ts() == registry.ts(integer));
}

TEST_CASE("operators: TypePattern supports TSB schema variables")
{
    using Bundle = UnNamedTSB<Field<"x", TS<Int>>>;

    const TypePattern pattern = TypePattern::tsb_var("SCHEMA");
    ResolutionMap map;
    REQUIRE(ts_pattern_match(pattern, ts_type<Bundle>(), map));
    CHECK(map.find_ts("SCHEMA") == ts_type<Bundle>());
    CHECK(ts_pattern_to_string(pattern) == "TSB[~SCHEMA]");

    ResolutionMap other;
    CHECK_FALSE(ts_pattern_match(pattern, ts_type<TS<Int>>(), other));
}

TEST_CASE("operators: a repeated type-variable name forces the operands to be aligned")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");
    (void)TypeRegistry::instance().register_scalar<Float>("float");
    // add_generic is In<~S>, In<~S>, Out<~S> — the repeated ``S`` aligns both operands.
    register_overload<add_, add_generic>();

    // Aligned operands (both TS<Int>): ``S`` binds consistently -> matches.
    {
        std::array<WiringArg, 2> args{ts_arg(ts_type<TS<Int>>()), ts_arg(ts_type<TS<Int>>())};
        auto [impl, map, call_args, call_kwargs] = OperatorRegistry::instance().resolve("add", std::span<const WiringArg>{args});
        CHECK(impl != nullptr);
        CHECK(map.find_ts("S") == ts_type<TS<Int>>());
    }

    // Misaligned operands (TS<Int>, TS<Float>): ``S`` cannot be both -> no candidate.
    {
        std::array<WiringArg, 2> args{ts_arg(ts_type<TS<Int>>()), ts_arg(ts_type<TS<Float>>())};
        REQUIRE_THROWS_AS(OperatorRegistry::instance().resolve("add", std::span<const WiringArg>{args}),
                          OperatorResolutionError);
    }
}

TEST_CASE("operators: scalar values auto-wire as const inputs for TS parameters")
{
    register_overload<add_, add_ints>();

    // The Int{3} second argument is a scalar where add_ expects a TS input; it auto-wires as
    // a const TS<Int> and is added per cycle.
    CHECK_OUTPUT(eval_node<add_>(values<Int>(1, 2, 3), Int{3}), values<Int>(4, 5, 6));
}

TEST_CASE("operators: requires predicates see the effective auto-const input schema")
{
    register_overload<requires_auto_const_, requires_auto_const_impl>();

    CHECK_OUTPUT(eval_node<requires_auto_const_>(Float{1.25}, Int{7}), values<Float>(1.25));
}

TEST_CASE("operators: scalar auto-const inputs require exact atomic schemas")
{
    register_overload<exact_int_auto_const_, exact_auto_const_impl<Int>>();
    register_overload<exact_int8_auto_const_, exact_auto_const_impl<std::int8_t>>();
    register_overload<exact_float_auto_const_, exact_auto_const_impl<Float>>();
    register_overload<exact_float32_auto_const_, exact_auto_const_impl<float>>();

    CHECK_OUTPUT(eval_node<exact_int_auto_const_>(Int{7}), values<Int>(7));
    CHECK_OUTPUT(eval_node<exact_float32_auto_const_>(float{1.25F}), values<float>(1.25F));

    // Numeric family membership is irrelevant to template matching: neither
    // widening nor narrowing may change the scalar's atomic schema.
    REQUIRE_THROWS_AS(eval_node<exact_int_auto_const_>(std::int32_t{7}), OperatorResolutionError);
    REQUIRE_THROWS_AS(eval_node<exact_int8_auto_const_>(Int{7}), OperatorResolutionError);
    REQUIRE_THROWS_AS(eval_node<exact_float_auto_const_>(float{1.25F}), OperatorResolutionError);
    REQUIRE_THROWS_AS(eval_node<exact_float32_auto_const_>(Float{1.25}), OperatorResolutionError);
}

TEST_CASE("operators: a scalar must exactly match an already-bound time-series variable")
{
    register_overload<add_, add_generic>();

    CHECK_OUTPUT(eval_node<add_>(values<Int>(1), Int{2}), values<Int>(1));
    REQUIRE_THROWS_AS(eval_node<add_>(values<Int>(1), std::int32_t{2}), OperatorResolutionError);
}

TEST_CASE("operators: runtime concrete patterns require exact scalar auto-const schemas")
{
    OperatorImpl impl;
    impl.name = "runtime_concrete_auto_const";
    impl.label = "runtime_concrete_auto_const";
    impl.params.push_back(ParamPattern{
        .kind = ParamPattern::Kind::Input,
        .name = "ts",
        .ts = TypePattern::concrete(ts_type<TS<Int>>()),
    });
    impl.rank = operator_dispatch_detail::operator_rank(impl.params);
    OperatorRegistry::instance().register_overload(std::move(impl));

    WiringArg exact;
    exact.kind = WiringArg::Kind::Scalar;
    exact.scalar_value = Value{Int{7}};
    exact.scalar_meta = exact.scalar_value.schema();
    std::array<WiringArg, 1> exact_args{std::move(exact)};
    CHECK(OperatorRegistry::instance()
              .resolve("runtime_concrete_auto_const", std::span<const WiringArg>{exact_args})
              .impl != nullptr);

    WiringArg widened;
    widened.kind = WiringArg::Kind::Scalar;
    widened.scalar_value = Value{std::int32_t{7}};
    widened.scalar_meta = widened.scalar_value.schema();
    std::array<WiringArg, 1> widened_args{std::move(widened)};
    REQUIRE_THROWS_AS(
        OperatorRegistry::instance().resolve(
            "runtime_concrete_auto_const", std::span<const WiringArg>{widened_args}),
        OperatorResolutionError);
}

TEST_CASE("operators: a count-window parameter promotes a dynamic list and refuses a fixed list",
          "[operators][tsw][hgraph#2163]")
{
    // A window's value is the dynamic list of its live samples, so auto-const
    // promotion onto a generic count-window parameter takes a dynamic list or
    // variadic tuple of the element type, and refuses a fixed-extent list at
    // dispatch instead of failing later when the const is wired.
    OperatorImpl impl;
    impl.name  = "runtime_count_window_auto_const";
    impl.label = "runtime_count_window_auto_const";
    impl.params.push_back(ParamPattern{
        .kind = ParamPattern::Kind::Input,
        .name = "window",
        .ts   = to_pattern<TSW<ScalarVar<"T">, 3, 1>>(),
    });
    impl.rank = operator_dispatch_detail::operator_rank(impl.params);
    OperatorRegistry::instance().register_overload(std::move(impl));

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_type<Int>();
    const auto  element  = ValuePlanFactory::instance().type_for(int_meta);
    const auto  list_of  = [&](const ValueTypeMetaData &schema, std::size_t count) {
        ListBuilder builder{element, schema};
        for (std::size_t i = 0; i < count; ++i) { builder.push_back(Value{Int{static_cast<Int>(i + 1)}}.view()); }
        return builder.build();
    };
    const auto resolve = [](Value value) {
        WiringArg arg;
        arg.kind         = WiringArg::Kind::Scalar;
        arg.scalar_value = std::move(value);
        arg.scalar_meta  = arg.scalar_value.schema();
        std::array<WiringArg, 1> args{std::move(arg)};
        return OperatorRegistry::instance().resolve("runtime_count_window_auto_const",
                                                    std::span<const WiringArg>{args});
    };

    CHECK(resolve(list_of(*registry.list(int_meta), 2)).impl != nullptr);
    CHECK(resolve(list_of(*registry.list(int_meta, 0, /*variadic_tuple=*/true), 2)).impl != nullptr);
    REQUIRE_THROWS_AS(resolve(list_of(*registry.list(int_meta, 3), 3)), OperatorResolutionError);
}

TEST_CASE("operators: auto-const refuses scalars a window wildcard cannot wire")
{
    // hgraph#2224: a TSWAny wildcard fixes no window shape, so a scalar can
    // never resolve its const target. The matcher must refuse the candidate
    // (falling through to a wider overload, or failing resolution) instead of
    // selecting it and throwing std::logic_error while wiring the const.
    const auto register_input = [](std::string_view name, TypePattern pattern) {
        OperatorImpl impl;
        impl.name  = std::string{name};
        impl.label = std::string{name} + ":" + ts_pattern_to_string(pattern);
        impl.params.push_back(ParamPattern{
            .kind = ParamPattern::Kind::Input,
            .name = "window",
            .ts   = std::move(pattern),
        });
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
    };
    const auto resolve = [](std::string_view name, Value value) {
        WiringArg arg;
        arg.kind         = WiringArg::Kind::Scalar;
        arg.scalar_value = std::move(value);
        arg.scalar_meta  = arg.scalar_value.schema();
        std::array<WiringArg, 1> args{std::move(arg)};
        return OperatorRegistry::instance().resolve(name, std::span<const WiringArg>{args});
    };

    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_type<Int>();
    const auto  element  = ValuePlanFactory::instance().type_for(int_meta);
    const auto  list_of  = [&](std::size_t count) {
        ListBuilder builder{element, *registry.list(int_meta)};
        for (std::size_t i = 0; i < count; ++i) { builder.push_back(Value{Int{static_cast<Int>(i + 1)}}.view()); }
        return builder.build();
    };

    register_input("runtime_any_window_auto_const", to_pattern<TSWAny<ScalarVar<"T">>>());
    REQUIRE_THROWS_AS(resolve("runtime_any_window_auto_const", list_of(2)), OperatorResolutionError);

    // With a wider overload beside it, the wildcard steps aside for that one.
    register_input("runtime_any_window_fallback", to_pattern<TSWAny<ScalarVar<"T">>>());
    register_input("runtime_any_window_fallback", to_pattern<TS<ScalarVar<"T">>>());
    const auto fallback = resolve("runtime_any_window_fallback", list_of(2));
    REQUIRE(fallback.impl != nullptr);
    CHECK(fallback.impl->params.front().ts.kind == TypePattern::Kind::TS);

    // The graph-overload scenario from the issue: wiring a scalar into a
    // TSWAny parameter reports a resolution failure, not a logic_error.
    stdlib::register_standard_operators();
    register_graph_overload<any_window_mean_, any_window_mean_graph>();
    Wiring wiring;
    REQUIRE_THROWS_AS(wire<any_window_mean_>(wiring, std::vector<Float>{1.0}), OperatorResolutionError);
}

TEST_CASE("operators: auto-const matches mutable list and set scalars as their current values do")
{
    // hgraph#2224: a window's current value is checked atomically against its
    // immutable sample list, which has no conversion from MutableList storage,
    // so a generic TSW parameter must refuse such a scalar at dispatch rather
    // than at const wiring. TSL and TSS current values accept mutable list and
    // set storage structurally, so generic TSL / TSS parameters must keep
    // matching them (as their concrete and pre-bound targets already do).
    const auto register_input = [](std::string_view name, TypePattern pattern) {
        OperatorImpl impl;
        impl.name  = std::string{name};
        impl.label = std::string{name};
        impl.params.push_back(ParamPattern{
            .kind = ParamPattern::Kind::Input,
            .name = "ts",
            .ts   = std::move(pattern),
        });
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
    };
    const auto resolve = [](std::string_view name, Value value) {
        WiringArg arg;
        arg.kind         = WiringArg::Kind::Scalar;
        arg.scalar_value = std::move(value);
        arg.scalar_meta  = arg.scalar_value.schema();
        std::array<WiringArg, 1> args{std::move(arg)};
        return OperatorRegistry::instance().resolve(name, std::span<const WiringArg>{args});
    };
    const auto empty_value = [](const ValueTypeMetaData *schema) {
        const auto binding = ValuePlanFactory::instance().type_for(schema);
        REQUIRE(binding != nullptr);
        return Value{binding};
    };

    auto       &registry     = TypeRegistry::instance();
    const auto *int_meta     = scalar_type<Int>();
    const auto *list         = registry.list(int_meta);
    const auto *mutable_list = registry.mutable_list(int_meta);
    const auto *set          = registry.set(int_meta);
    const auto *mutable_set  = registry.mutable_set(int_meta);
    REQUIRE(mutable_list->is_mutable());
    REQUIRE(mutable_set->is_mutable());

    register_input("runtime_tsl_mutable_auto_const", to_pattern<TSL<TS<ScalarVar<"T">>>>());
    register_input("runtime_tsw_mutable_auto_const", to_pattern<TSW<ScalarVar<"T">, 3, 1>>());
    register_input("runtime_tss_mutable_auto_const", to_pattern<TSS<ScalarVar<"K">>>());

    // The immutable schemas promote everywhere, so the window refusal below is
    // about mutability alone.
    CHECK(resolve("runtime_tsl_mutable_auto_const", empty_value(list)).impl != nullptr);
    CHECK(resolve("runtime_tsw_mutable_auto_const", empty_value(list)).impl != nullptr);
    CHECK(resolve("runtime_tss_mutable_auto_const", empty_value(set)).impl != nullptr);

    REQUIRE_THROWS_AS(resolve("runtime_tsw_mutable_auto_const", empty_value(mutable_list)),
                      OperatorResolutionError);

    // Structural TSL / TSS patterns agree with current-value compatibility.
    CHECK(resolve("runtime_tsl_mutable_auto_const", empty_value(mutable_list)).impl != nullptr);
    CHECK(resolve("runtime_tss_mutable_auto_const", empty_value(mutable_set)).impl != nullptr);
    CHECK(current_value_schema_compatible(*ts_type<TSL<TS<Int>>>(), *mutable_list));
    CHECK(current_value_schema_compatible(*ts_type<TSS<Int>>(), *mutable_set));
    CHECK_FALSE(current_value_schema_compatible(*ts_type<TSW<Int, 3, 1>>(), *mutable_list));
}

namespace
{
    // hgraph#2242 fixtures: native candidates whose generated wiring lifts a
    // scalar at a declared target.
    using Box2242 = NominalBundle<"tests.hgraph2242", "Box", false, BundleParents<>, BundleArguments<ScalarVar<"T">>,
                                  Field<"value", ScalarVar<"T">>>;
    using IntBox2242 =
        NominalBundle<"tests.hgraph2242", "Box", false, BundleParents<>, BundleArguments<Int>, Field<"value", Int>>;
    using Box2242TS = NominalTSB<Box2242, Field<"value", TS<ScalarVar<"T">>>>;

    struct box_input_2242_ : Operator<"hgraph2242_box_input", In<"box", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct box_input_2242_node
    {
        static constexpr auto name = "box_input_2242_node";
        static void eval(In<"box", Box2242TS> box, Out<TS<Int>> out)
        {
            static_cast<void>(box);
            out.set(Int{1});
        }
    };

    struct set_pack_2242_ : Operator<"hgraph2242_set_pack", VarIn<"values", TS<Set<ScalarVar<"T">>>>, Out<TS<Int>>>
    {
    };
    struct set_pack_2242_node
    {
        static constexpr auto name = "set_pack_2242_node";
        static void eval(In<"values", Args<TS<Set<ScalarVar<"T">>>>, InputValidity::Unchecked> values,
                         Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(values.size()));
        }
    };

    struct set_varin_2242_ : Operator<"hgraph2242_set_varin", VarIn<"values", TsVar<"S">>>
    {
    };
    struct set_varin_2242_concrete
    {
        static constexpr auto name = "set_varin_2242_concrete";
        static void compose(Wiring &, VarIn<"values", TS<Set<Int>>>) {}
    };
    struct set_varin_2242_generic
    {
        static constexpr auto name = "set_varin_2242_generic";
        static void compose(Wiring &, VarIn<"values", TS<Set<ScalarVar<"T">>>>) {}
    };

    // A generic nominal origin whose argument no field mentions: nothing in
    // the candidate binds U (arguments are never read back from the
    // scalar's nominal metadata), so the candidate steps aside.
    using Tag2242 = NominalBundle<"tests.hgraph2242", "Tag", false, BundleParents<>, BundleArguments<ScalarVar<"U">>,
                                  Field<"value", Int>>;
    using IntTag2242 =
        NominalBundle<"tests.hgraph2242", "Tag", false, BundleParents<>, BundleArguments<Int>, Field<"value", Int>>;
    using Tag2242TS = NominalTSB<Tag2242, Field<"value", TS<Int>>>;

    struct tag_input_2242_ : Operator<"hgraph2242_tag_input", In<"tag", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct tag_input_2242_node
    {
        static constexpr auto name = "tag_input_2242_node";
        static void eval(In<"tag", Tag2242TS> tag, Out<TS<Int>> out)
        {
            static_cast<void>(tag);
            out.set(Int{1});
        }
    };
    struct tag_input_2242_fallback
    {
        static constexpr auto name = "tag_input_2242_fallback";
        static void eval(In<"tag", TsVar<"S">> tag, Out<TS<Int>> out)
        {
            static_cast<void>(tag);
            out.set(Int{2});
        }
    };

    // Two generic nominal inputs of one origin: independent (X, Y) or
    // repeated (X, X) arguments.
    template <typename A>
    using PairBox2242 = NominalBundle<"tests.hgraph2242", "PairBox", false, BundleParents<>, BundleArguments<A>,
                                      Field<"a", A>>;
    template <fixed_string V>
    using PairBox2242TS = NominalTSB<PairBox2242<ScalarVar<V>>, Field<"a", TS<ScalarVar<V>>>>;

    struct pair_2242_ : Operator<"hgraph2242_pair", In<"lhs", TsVar<"L">>, In<"rhs", TsVar<"R">>, Out<TS<Int>>>
    {
    };
    struct pair_2242_independent
    {
        static constexpr auto name = "pair_2242_independent";
        static void eval(In<"lhs", PairBox2242TS<"X">>, In<"rhs", PairBox2242TS<"Y">>, Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct pair_same_2242_ : Operator<"hgraph2242_pair_same", In<"lhs", TsVar<"L">>, In<"rhs", TsVar<"R">>, Out<TS<Int>>>
    {
    };
    struct pair_2242_repeated
    {
        static constexpr auto name = "pair_2242_repeated";
        static void eval(In<"lhs", PairBox2242TS<"X">>, In<"rhs", PairBox2242TS<"X">>, Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct pair_2242_fallback
    {
        static constexpr auto name = "pair_2242_fallback";
        static void eval(In<"lhs", TsVar<"L">>, In<"rhs", TsVar<"R">>, Out<TS<Int>> out) { out.set(Int{2}); }
    };

    // A projected nominal TSB over a generic origin, vetoed by requires_.
    using HeldBox2242 = NominalBundle<"tests.hgraph2242", "HeldBox", false, BundleParents<>,
                                      BundleArguments<ScalarVar<"T">>, Field<"a", ScalarVar<"T">>>;
    using HeldBox2242Value = HeldNominalBundle<HeldBox2242, BundleParents<>, Field<"a", TS<ScalarVar<"T">>>>;
    using HeldBox2242TS = NominalTSB<HeldBox2242Value, Field<"a", TS<ScalarVar<"T">>>>;

    struct held_2242_ : Operator<"hgraph2242_held", In<"held", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct held_2242_vetoed
    {
        static constexpr auto name = "held_2242_vetoed";
        static bool requires_(const ResolutionMap &) { return false; }
        static void eval(In<"held", HeldBox2242TS>, Out<TS<Int>> out) { out.set(Int{1}); }
    };
    struct held_2242_fallback
    {
        static constexpr auto name = "held_2242_fallback";
        static void eval(In<"held", TsVar<"S">>, Out<TS<Int>> out) { out.set(Int{2}); }
    };

    // Nested generic nominal origins: Wrap's argument is itself the generic
    // Param<T>, which the generated wiring builds from T (r31, hgraph#2242).
    template <typename T>
    using Param2242 = NominalBundle<"tests.hgraph2242", "Param", false, BundleParents<>, BundleArguments<T>,
                                    Field<"a", T>>;
    template <typename T>
    using Wrap2242 = NominalBundle<"tests.hgraph2242", "Wrap", false, BundleParents<>,
                                   BundleArguments<Param2242<T>>, Field<"a", T>>;
    using Wrap2242TS = NominalTSB<Wrap2242<ScalarVar<"T">>, Field<"a", TS<ScalarVar<"T">>>>;
    using HeldWrap2242TS = NominalTSB<HeldNominalBundle<Wrap2242<ScalarVar<"T">>, BundleParents<>,
                                                        Field<"a", TS<ScalarVar<"T">>>>,
                                      Field<"a", TS<ScalarVar<"T">>>>;
    // No field mentions T: only another input can bind it.
    template <typename T>
    using TagParam2242 = NominalBundle<"tests.hgraph2242", "TagParam", false, BundleParents<>,
                                       BundleArguments<Param2242<T>>, Field<"value", Int>>;
    using TagParam2242TS = NominalTSB<TagParam2242<ScalarVar<"T">>, Field<"value", TS<Int>>>;

    struct wrap_2242_ : Operator<"hgraph2242_wrap", In<"w", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct wrap_2242_node
    {
        static constexpr auto name = "wrap_2242_node";
        static void eval(In<"w", Wrap2242TS>, Out<TS<Int>> out) { out.set(Int{1}); }
    };
    struct held_wrap_2242_ : Operator<"hgraph2242_held_wrap", In<"w", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct held_wrap_2242_node
    {
        static constexpr auto name = "held_wrap_2242_node";
        static void eval(In<"w", HeldWrap2242TS>, Out<TS<Int>> out) { out.set(Int{1}); }
    };
    struct tag_param_2242_ : Operator<"hgraph2242_tag_param", In<"tag", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct tag_param_2242_node
    {
        static constexpr auto name = "tag_param_2242_node";
        static void eval(In<"tag", TagParam2242TS>, Out<TS<Int>> out) { out.set(Int{1}); }
    };
    struct tag_param_bound_2242_
        : Operator<"hgraph2242_tag_param_bound", In<"tag", TsVar<"S">>, In<"t", TsVar<"R">>, Out<TS<Int>>>
    {
    };
    struct tag_param_bound_2242_node
    {
        static constexpr auto name = "tag_param_bound_2242_node";
        static void eval(In<"tag", TagParam2242TS>, In<"t", TS<ScalarVar<"T">>>, Out<TS<Int>> out) { out.set(Int{1}); }
    };
    // Another input of the same origin binds the origin's shared
    // whole-bundle variable but not this input's own argument (r32).
    struct masked_param_2242_
        : Operator<"hgraph2242_masked_param", In<"tag", TsVar<"S">>, In<"p", TsVar<"R">>, Out<TS<Int>>>
    {
    };
    struct masked_param_2242_node
    {
        static constexpr auto name = "masked_param_2242_node";
        static void eval(In<"tag", TagParam2242TS>, In<"p", TS<Param2242<ScalarVar<"Q">>>>, Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct masked_tag_2242_
        : Operator<"hgraph2242_masked_tag", In<"tag", TsVar<"S">>, In<"p", TsVar<"R">>, Out<TS<Int>>>
    {
    };
    struct masked_tag_2242_node
    {
        static constexpr auto name = "masked_tag_2242_node";
        static void eval(In<"tag", TagParam2242TS>, In<"p", TS<TagParam2242<ScalarVar<"X">>>>, Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct masked_2242_fallback
    {
        static constexpr auto name = "masked_2242_fallback";
        static void eval(In<"tag", TsVar<"S">>, In<"p", TsVar<"R">>, Out<TS<Int>> out) { out.set(Int{2}); }
    };

    struct single_2242_fallback
    {
        static constexpr auto name = "single_2242_fallback";
        static void eval(In<"w", TsVar<"S">>, Out<TS<Int>> out) { out.set(Int{2}); }
    };
    struct single_tag_2242_fallback
    {
        static constexpr auto name = "single_tag_2242_fallback";
        static void eval(In<"tag", TsVar<"S">>, Out<TS<Int>> out) { out.set(Int{2}); }
    };

    // r15 (hgraph#2242): what the generated resolver needs to build a
    // generic nominal origin, beyond the origin's shared whole-bundle binding.
    // Each narrow node returns 1 and the wider fallback returns 2.
    struct single_v_2242_fallback
    {
        static constexpr auto name = "single_v_2242_fallback";
        static void eval(In<"v", TsVar<"S">>, Out<TS<Int>> out) { out.set(Int{2}); }
    };
    struct pair_vu_2242_fallback
    {
        static constexpr auto name = "pair_vu_2242_fallback";
        static void eval(In<"v", TsVar<"S">>, In<"u", TsVar<"R">>, Out<TS<Int>> out) { out.set(Int{2}); }
    };
#define HGRAPH_2242_SINGLE(op, label, node, input_schema)                                                            \
    struct op : Operator<label, In<"v", TsVar<"S">>, Out<TS<Int>>>                                                   \
    {                                                                                                                \
    };                                                                                                               \
    struct node                                                                                                      \
    {                                                                                                                \
        static constexpr auto name = #node;                                                                          \
        static void eval(In<"v", input_schema>, Out<TS<Int>> out) { out.set(Int{1}); }                               \
    };
#define HGRAPH_2242_PAIR(op, label, node, input_schema, second_schema)                                               \
    struct op : Operator<label, In<"v", TsVar<"S">>, In<"u", TsVar<"R">>, Out<TS<Int>>>                              \
    {                                                                                                                \
    };                                                                                                               \
    struct node                                                                                                      \
    {                                                                                                                \
        static constexpr auto name = #node;                                                                          \
        static void eval(In<"v", input_schema>, In<"u", second_schema>, Out<TS<Int>> out) { out.set(Int{1}); }       \
    };

    // An atomic origin: no field mentions the argument.
    template <typename A>
    using Token2242 = NominalBundle<"tests.hgraph2242", "Token", false, BundleParents<>, BundleArguments<A>,
                                    Field<"id", Int>>;
    HGRAPH_2242_SINGLE(token_unknown_2242_, "hgraph2242_token_unknown", token_unknown_2242_node,
                       TS<Token2242<UnknownTuple<>>>)
    HGRAPH_2242_SINGLE(token_variadic_2242_, "hgraph2242_token_variadic", token_variadic_2242_node,
                       TS<Token2242<HomogeneousTuple<ScalarVar<"X">>>>)
    HGRAPH_2242_SINGLE(token_var_2242_, "hgraph2242_token_var", token_var_2242_node, TS<Token2242<ScalarVar<"X">>>)
    using TokenVariadic2242TS = TS<Token2242<HomogeneousTuple<ScalarVar<"X">>>>;
    using TokenHolder2242TS = TSB<"hgraph2242TokenHolder", Field<"t", TokenVariadic2242TS>>;
    HGRAPH_2242_SINGLE(token_holder_2242_, "hgraph2242_token_holder", token_holder_2242_node, TokenHolder2242TS)
    using TokenVarHolder2242TS = TSB<"hgraph2242TokenVarHolder", Field<"t", TS<Token2242<ScalarVar<"X">>>>>;
    HGRAPH_2242_SINGLE(token_var_holder_2242_, "hgraph2242_token_var_holder", token_var_holder_2242_node,
                       TokenVarHolder2242TS)

    // An origin with no explicit arguments whose field binds T.
    using FieldOnly2242 = NominalBundle<"tests.hgraph2242", "FieldOnly", false, BundleParents<>, BundleArguments<>,
                                        Field<"id", ScalarVar<"T">>>;
    using FieldOnly2242TS = NominalTSB<FieldOnly2242, Field<"id", TS<ScalarVar<"T">>>>;
    HGRAPH_2242_SINGLE(field_only_2242_, "hgraph2242_field_only", field_only_2242_node, FieldOnly2242TS)

    // A nested origin whose own field needs U, which nothing binds.
    template <typename T>
    using FieldInner2242 = NominalBundle<"tests.hgraph2242", "FieldInner", false, BundleParents<>, BundleArguments<T>,
                                         Field<"item", ScalarVar<"U">>>;
    using FieldOuter2242 = NominalBundle<"tests.hgraph2242", "FieldOuter", false, BundleParents<>,
                                         BundleArguments<FieldInner2242<ScalarVar<"T">>>, Field<"id", ScalarVar<"T">>>;
    using FieldOuter2242TS = NominalTSB<FieldOuter2242, Field<"id", TS<ScalarVar<"T">>>>;
    HGRAPH_2242_SINGLE(field_outer_2242_, "hgraph2242_field_outer", field_outer_2242_node, FieldOuter2242TS)

    // An origin whose generic parent needs U: at the top level, and nested.
    template <typename T>
    using TokenChild2242 = NominalBundle<"tests.hgraph2242", "TokenChild", false,
                                         BundleParents<Token2242<ScalarVar<"U">>>, BundleArguments<T>,
                                         Field<"id", Int>, Field<"n", T>>;
    using TokenChild2242TS =
        NominalTSB<TokenChild2242<ScalarVar<"T">>, Field<"id", TS<Int>>, Field<"n", TS<ScalarVar<"T">>>>;
    HGRAPH_2242_SINGLE(token_child_2242_, "hgraph2242_token_child", token_child_2242_node, TokenChild2242TS)
    HGRAPH_2242_PAIR(token_child_bound_2242_, "hgraph2242_token_child_bound", token_child_bound_2242_node,
                     TokenChild2242TS, TS<ScalarVar<"U">>)
    using ChildOuter2242 = NominalBundle<"tests.hgraph2242", "ChildOuter", false, BundleParents<>,
                                         BundleArguments<TokenChild2242<ScalarVar<"T">>>, Field<"id", ScalarVar<"T">>>;
    using ChildOuter2242TS = NominalTSB<ChildOuter2242, Field<"id", TS<ScalarVar<"T">>>>;
    HGRAPH_2242_SINGLE(child_outer_2242_, "hgraph2242_child_outer", child_outer_2242_node, ChildOuter2242TS)

    // A held projection whose held temporal parent needs U.
    template <typename T>
    using Derived2242 = NominalBundle<"tests.hgraph2242", "Derived", false, BundleParents<Token2242<Int>>,
                                      BundleArguments<T>, Field<"id", Int>, Field<"n", T>>;
    using HeldToken2242TS =
        NominalTSB<HeldNominalBundle<Token2242<ScalarVar<"U">>, BundleParents<>, Field<"id", TS<Int>>>,
                   Field<"id", TS<Int>>>;
    using HeldDerived2242TS =
        NominalTSB<HeldNominalBundle<Derived2242<ScalarVar<"T">>, BundleParents<HeldToken2242TS>, Field<"id", TS<Int>>,
                                     Field<"n", TS<ScalarVar<"T">>>>,
                   Field<"id", TS<Int>>, Field<"n", TS<ScalarVar<"T">>>>;
    HGRAPH_2242_SINGLE(held_derived_2242_, "hgraph2242_held_derived", held_derived_2242_node, HeldDerived2242TS)
    HGRAPH_2242_PAIR(held_derived_bound_2242_, "hgraph2242_held_derived_bound", held_derived_bound_2242_node,
                     HeldDerived2242TS, TS<ScalarVar<"U">>)
    // r16: windows over a generic origin, and an argument with storage.
    using TokenWindow2242TS   = TSW<Token2242<ScalarVar<"X">>, 3, 1>;
    using TokenDuration2242TS = TSWDuration<Token2242<ScalarVar<"X">>, 100, 0>;
    using TokenUnknownWindow2242TS = TSW<Token2242<UnknownTuple<>>, 3, 1>;
    HGRAPH_2242_SINGLE(token_window_2242_, "hgraph2242_token_window", token_window_2242_node, TokenWindow2242TS)
    HGRAPH_2242_SINGLE(token_duration_2242_, "hgraph2242_token_duration", token_duration_2242_node,
                       TokenDuration2242TS)
    HGRAPH_2242_SINGLE(token_unknown_window_2242_, "hgraph2242_token_unknown_window", token_unknown_window_2242_node,
                       TokenUnknownWindow2242TS)
    HGRAPH_2242_SINGLE(token_storage_2242_, "hgraph2242_token_storage", token_storage_2242_node,
                       TS<Token2242<ScalarVar<"X">>>)
    HGRAPH_2242_SINGLE(token_shared_2242_, "hgraph2242_token_shared", token_shared_2242_node,
                       TS<Token2242<ScalarVar<"X">>>)
#undef HGRAPH_2242_SINGLE
#undef HGRAPH_2242_PAIR

    // A schema-projection argument over a fresh named TSB.
    template <typename A>
    using ProjTag2242 = NominalBundle<"tests.hgraph2242", "ProjTag", false, BundleParents<>, BundleArguments<A>,
                                      Field<"id", Int>>;

    [[nodiscard]] WiringArg auto_const_arg(Value value)
    {
        WiringArg arg;
        arg.kind         = WiringArg::Kind::Scalar;
        arg.scalar_value = std::move(value);
        arg.scalar_meta  = arg.scalar_value.schema();
        return arg;
    }
    [[nodiscard]] Value auto_const_empty_value(const ValueTypeMetaData *schema)
    {
        const auto binding = ValuePlanFactory::instance().type_for(schema);
        REQUIRE(binding != nullptr);
        return Value{binding};
    }
    [[nodiscard]] Value auto_const_bundle_of(const ValueTypeMetaData *schema, std::string_view field, const Value &value)
    {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema)};
        builder.set(field, value.view());
        return builder.build();
    }
    void register_auto_const_inputs(std::string_view name, std::vector<TypePattern> patterns)
    {
        OperatorImpl impl;
        impl.name  = std::string{name};
        impl.label = std::string{name};
        for (std::size_t i = 0; i < patterns.size(); ++i)
        {
            impl.params.push_back(ParamPattern{
                .kind = ParamPattern::Kind::Input,
                .name = "ts" + std::to_string(i),
                .ts   = std::move(patterns[i]),
            });
        }
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
    }
    [[nodiscard]] ResolvedOperatorCall resolve_auto_const(std::string_view name, std::vector<WiringArg> args)
    {
        return OperatorRegistry::instance().resolve(name, std::span<const WiringArg>{args});
    }
    // The selected candidate's const must wire at the target its first
    // pattern resolves to, exactly as the generated wiring does.
    void check_wires_as_const(const ResolvedOperatorCall &call, const Value &value)
    {
        REQUIRE(call.impl != nullptr);
        const auto *target = ts_pattern_resolve(call.impl->params.front().ts, call.map);
        Wiring      wiring;
        CHECK_NOTHROW(operator_dispatch_detail::wire_scalar_const(wiring, auto_const_arg(value), target));
    }
}  // namespace

TEST_CASE("operators: auto-const refuses scalars a structured or wildcard target cannot wire",
          "[operators][hgraph#2242]")
{
    // hgraph#2242: a scalar matched structurally against a TS<...> or TSB
    // pattern must also wire as a const at the target that pattern resolves
    // to. MutableList / MutableSet storage has no atomic conversion to the
    // immutable List / Set a TS<List<T>> / TS<Set<T>> value holds, and the
    // UnknownTuple, plain Bundle and TSB<TsSchemaVar> wildcards resolve no
    // target at all. Each is a candidate mismatch (falling through to a wider
    // overload, or failing resolution), never a std::logic_error raised by
    // wire_scalar_const after the candidate was selected.
    const auto register_input = [](std::string_view name, TypePattern pattern) {
        OperatorImpl impl;
        impl.name  = std::string{name};
        impl.label = std::string{name} + ":" + ts_pattern_to_string(pattern);
        impl.params.push_back(ParamPattern{
            .kind = ParamPattern::Kind::Input,
            .name = "ts",
            .ts   = std::move(pattern),
        });
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
    };
    const auto scalar_arg = [](Value value) {
        WiringArg arg;
        arg.kind         = WiringArg::Kind::Scalar;
        arg.scalar_value = std::move(value);
        arg.scalar_meta  = arg.scalar_value.schema();
        return arg;
    };
    const auto resolve = [&](std::string_view name, const Value &value) {
        std::array<WiringArg, 1> args{scalar_arg(value)};
        return OperatorRegistry::instance().resolve(name, std::span<const WiringArg>{args});
    };
    const auto empty_value = [](const ValueTypeMetaData *schema) {
        const auto binding = ValuePlanFactory::instance().type_for(schema);
        REQUIRE(binding != nullptr);
        return Value{binding};
    };
    // The selected candidate's const must wire at the target its pattern
    // resolves to, exactly as the generated wiring does.
    const auto wires_as_const = [&](const ResolvedOperatorCall &call, const Value &value) {
        REQUIRE(call.impl != nullptr);
        const auto *target = ts_pattern_resolve(call.impl->params.front().ts, call.map);
        Wiring      wiring;
        CHECK_NOTHROW(operator_dispatch_detail::wire_scalar_const(wiring, scalar_arg(value), target));
    };

    auto       &registry     = TypeRegistry::instance();
    const auto *int_meta     = scalar_type<Int>();
    const auto  element      = ValuePlanFactory::instance().type_for(int_meta);
    const auto  list_of      = [&](const ValueTypeMetaData *schema) {
        ListBuilder builder{element, *schema};
        builder.push_back(Value{Int{1}}.view());
        return builder.build();
    };
    const auto bundle_of = [](const ValueTypeMetaData *schema, std::string_view field, const Value &value) {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema)};
        builder.set(field, value.view());
        return builder.build();
    };
    const Value list         = list_of(registry.list(int_meta));
    const Value mutable_list = empty_value(registry.mutable_list(int_meta));
    const Value set          = [&] {
        SetBuilder builder{element};
        builder.insert(Value{Int{1}}.view());
        return builder.build();
    }();
    const Value mutable_set  = empty_value(registry.mutable_set(int_meta));
    const Value tuple        = list_of(registry.list(int_meta, 0, /*variadic_tuple=*/true));
    const Value bundle       = bundle_of(registry.un_named_bundle({{"a", int_meta}}), "a", Value{Int{1}});
    const Value empty_bundle = empty_value(registry.un_named_bundle({}));

    const auto list_pattern  = TypePattern::ts(ScalarPattern::list(ScalarPattern::var("T")));
    const auto set_pattern   = TypePattern::ts(ScalarPattern::set(ScalarPattern::var("T")));
    const auto tuple_pattern = TypePattern::ts(ScalarPattern::unknown_tuple());
    const auto bundle_pattern = TypePattern::ts(ScalarPattern::bundle());
    const auto tsb_var_pattern = TypePattern::tsb_var("S");

    register_input("runtime_structured_list_auto_const", list_pattern);
    register_input("runtime_structured_set_auto_const", set_pattern);
    register_input("runtime_unknown_tuple_auto_const", tuple_pattern);
    register_input("runtime_bundle_wildcard_auto_const", bundle_pattern);
    register_input("runtime_tsb_schema_var_auto_const", tsb_var_pattern);
    register_input("runtime_tsb_field_auto_const",
                   TypePattern::tsb({"a"}, {TypePattern::ts(ScalarPattern::list(ScalarPattern::var("T")))}));

    // The immutable storage still promotes into the structured patterns.
    wires_as_const(resolve("runtime_structured_list_auto_const", list), list);
    wires_as_const(resolve("runtime_structured_set_auto_const", set), set);

    // Mutable storage cannot wire into an atomic TS<List<T>> / TS<Set<T>>.
    CHECK_THROWS_AS(resolve("runtime_structured_list_auto_const", mutable_list), OperatorResolutionError);
    CHECK_THROWS_AS(resolve("runtime_structured_set_auto_const", mutable_set), OperatorResolutionError);

    // Wildcards that fix no target refuse every scalar.
    CHECK_THROWS_AS(resolve("runtime_unknown_tuple_auto_const", tuple), OperatorResolutionError);
    CHECK_THROWS_AS(resolve("runtime_bundle_wildcard_auto_const", bundle), OperatorResolutionError);
    CHECK_THROWS_AS(resolve("runtime_tsb_schema_var_auto_const", empty_bundle), OperatorResolutionError);

    // A TSB field follows the same rule as the field's own pattern.
    const auto *list_bundle_meta         = registry.un_named_bundle({{"a", registry.list(int_meta)}});
    const auto *mutable_list_bundle_meta = registry.un_named_bundle({{"a", registry.mutable_list(int_meta)}});
    const Value list_bundle              = bundle_of(list_bundle_meta, "a", list);
    const Value mutable_list_bundle      = bundle_of(mutable_list_bundle_meta, "a", mutable_list);
    wires_as_const(resolve("runtime_tsb_field_auto_const", list_bundle), list_bundle);
    CHECK_THROWS_AS(resolve("runtime_tsb_field_auto_const", mutable_list_bundle), OperatorResolutionError);

    // With a wider overload beside each, the refused candidate steps aside
    // for one whose const does wire.
    const std::vector<std::pair<TypePattern, Value>> fallbacks{
        {list_pattern, mutable_list},
        {set_pattern, mutable_set},
        {tuple_pattern, tuple},
        {bundle_pattern, bundle},
        {tsb_var_pattern, empty_bundle},
    };
    for (std::size_t i = 0; i < fallbacks.size(); ++i)
    {
        const std::string name = "runtime_structured_auto_const_fallback_" + std::to_string(i);
        register_input(name, fallbacks[i].first);
        register_input(name, TypePattern::var("S"));
        const auto call = resolve(name, fallbacks[i].second);
        REQUIRE(call.impl != nullptr);
        CHECK(call.impl->params.front().ts.kind == TypePattern::Kind::Var);
        wires_as_const(call, fallbacks[i].second);
    }
}

TEST_CASE("operators: a losing auto-const candidate publishes no named TSB", "[operators][hgraph#2242]")
{
    // Matching asks whether the const would wire without interning the
    // candidate's named target, so a candidate that loses on a later input
    // leaves the name free for a later call to win and wire. (A name already
    // registered with other fields is refused: hgraph#2251 tests below.)
    auto                      &registry = TypeRegistry::instance();
    constexpr std::string_view name     = "runtime_named_tsb_auto_const";
    const std::string          tsb_name{"Hgraph2242Foo"};
    register_auto_const_inputs(name, {TypePattern::tsb({"a"}, {TypePattern::ts(ScalarPattern::var("T"))}, tsb_name, true),
                                      TypePattern::concrete(ts_type<TS<Bool>>())});
    register_auto_const_inputs(name, {TypePattern::var("A"), TypePattern::var("B")});
    const Value int_foo =
        auto_const_bundle_of(registry.un_named_bundle({{"a", scalar_type<Int>()}}), "a", Value{Int{1}});
    const Value float_foo =
        auto_const_bundle_of(registry.un_named_bundle({{"a", scalar_type<Float>()}}), "a", Value{Float{1.0}});

    const auto first = resolve_auto_const(name, {auto_const_arg(int_foo), auto_const_arg(Value{Int{1}})});
    REQUIRE(first.impl != nullptr);
    CHECK(first.impl->params.front().ts.kind == TypePattern::Kind::Var);
    CHECK(registry.named_tsb(tsb_name) == nullptr);

    const auto second = resolve_auto_const(name, {auto_const_arg(float_foo), auto_const_arg(Value{Bool{true}})});
    REQUIRE(second.impl != nullptr);
    CHECK(second.impl->params.front().ts.kind == TypePattern::Kind::TSB);
    check_wires_as_const(second, float_foo);
    CHECK(registry.named_tsb(tsb_name) != nullptr);
}

TEST_CASE("operators: a generic nominal TSB input whose origin arguments no field binds steps aside",
          "[operators][hgraph#2242]")
{
    // No field mentions U, so the generated wiring cannot construct Tag[U]
    // from the candidate's bindings: the candidate steps aside for the
    // fallback instead of throwing at wiring, whether the scalar is a
    // Tag[Int] or a structural bundle. Arguments are not read back from the
    // scalar's nominal metadata, so separate instantiations of one origin
    // stay independent (see the PairBox case).
    register_overload<tag_input_2242_, tag_input_2242_node>();
    register_overload<tag_input_2242_, tag_input_2242_fallback>();
    auto       &registry = TypeRegistry::instance();
    const auto *tag_meta = value_schema_descriptor<IntTag2242>::value_meta();
    REQUIRE(tag_meta != nullptr);
    const Value tag = auto_const_bundle_of(tag_meta, "value", Value{Int{3}});
    const Value structural =
        auto_const_bundle_of(registry.un_named_bundle({{"value", scalar_type<Int>()}}), "value", Value{Int{3}});

    CHECK_OUTPUT(eval_node<tag_input_2242_>(tag), values<Int>(2));
    CHECK_OUTPUT(eval_node<tag_input_2242_>(structural), values<Int>(2));
}

TEST_CASE("operators: a TSD auto-const target compares its keys without storage", "[operators][hgraph#2242]")
{
    // A fixed Tuple[Int, Int] key matches HomogeneousTuple<T> structurally
    // and binds T, but the target key is the variadic tuple[Int, ...]. The
    // lift compares keys as current-value compatibility does, directly and
    // inside a TSB field.
    auto       &registry     = TypeRegistry::instance();
    const auto *int_meta     = scalar_type<Int>();
    const auto *fixed_key    = registry.tuple({int_meta, int_meta});
    const auto *variadic_key = registry.list(int_meta, 0, /*variadic_tuple=*/true);
    const auto  tsd_pattern  = TypePattern::tsd(ScalarPattern::homogeneous_tuple(ScalarPattern::var("T")),
                                                TypePattern::concrete(ts_type<TS<Int>>()));
    register_auto_const_inputs("runtime_tsd_key_auto_const", {tsd_pattern});
    register_auto_const_inputs("runtime_tsd_key_auto_const", {TypePattern::var("S")});
    register_auto_const_inputs("runtime_tsb_tsd_key_auto_const", {TypePattern::tsb({"m"}, {tsd_pattern})});
    register_auto_const_inputs("runtime_tsb_tsd_key_auto_const", {TypePattern::var("S")});

    const auto *fixed_map    = registry.map(fixed_key, int_meta);
    const auto *variadic_map = registry.map(variadic_key, int_meta);
    const Value fixed        = auto_const_empty_value(fixed_map);
    const Value variadic     = auto_const_empty_value(variadic_map);
    const auto  in_bundle    = [&](const ValueTypeMetaData *map_meta, const Value &map) {
        return auto_const_bundle_of(registry.un_named_bundle({{"m", map_meta}}), "m", map);
    };

    const auto kind_for = [](std::string_view name, const Value &value) {
        const auto call = resolve_auto_const(name, {auto_const_arg(value)});
        REQUIRE(call.impl != nullptr);
        return call.impl->params.front().ts.kind;
    };
    CHECK(kind_for("runtime_tsd_key_auto_const", variadic) == TypePattern::Kind::TSD);
    CHECK(kind_for("runtime_tsd_key_auto_const", fixed) == TypePattern::Kind::Var);
    CHECK(kind_for("runtime_tsb_tsd_key_auto_const", in_bundle(variadic_map, variadic)) == TypePattern::Kind::TSB);
    CHECK(kind_for("runtime_tsb_tsd_key_auto_const", in_bundle(fixed_map, fixed)) == TypePattern::Kind::Var);
}

TEST_CASE("operators: generic nominal inputs of one origin bind their arguments independently",
          "[operators][hgraph#2242]")
{
    // Each input binds its own origin arguments (here through its field);
    // separate instantiations of one origin are not equated (GEN-1.3), while
    // a repeated variable still has to agree.
    register_overload<pair_2242_, pair_2242_independent>();
    register_overload<pair_2242_, pair_2242_fallback>();
    register_overload<pair_same_2242_, pair_2242_repeated>();
    register_overload<pair_same_2242_, pair_2242_fallback>();
    const auto box = [](const ValueTypeMetaData *meta, Value value) {
        REQUIRE(meta != nullptr);
        return auto_const_bundle_of(meta, "a", value);
    };
    const Value int_box   = box(value_schema_descriptor<PairBox2242<Int>>::value_meta(), Value{Int{1}});
    const Value float_box = box(value_schema_descriptor<PairBox2242<Float>>::value_meta(), Value{Float{1.0}});

    CHECK_OUTPUT(eval_node<pair_2242_>(int_box, float_box), values<Int>(1));
    CHECK_OUTPUT(eval_node<pair_2242_>(int_box, int_box), values<Int>(1));
    CHECK_OUTPUT(eval_node<pair_same_2242_>(int_box, int_box), values<Int>(1));
    CHECK_OUTPUT(eval_node<pair_same_2242_>(int_box, float_box), values<Int>(2));
}

TEST_CASE("operators: a rejected projected nominal candidate publishes no name", "[operators][hgraph#2242]")
{
    // Constructibility of the projected origin is asked without running its
    // registering resolver, so a candidate the requires predicate vetoes
    // leaves HeldBox[int] free for a later plain named TSB of that name.
    auto             &registry = TypeRegistry::instance();
    const std::string name     = fmt::format("tests.hgraph2242::HeldBox[{}]", scalar_type<Int>()->name());
    register_overload<held_2242_, held_2242_vetoed>();
    register_overload<held_2242_, held_2242_fallback>();
    const Value int_held =
        auto_const_bundle_of(registry.un_named_bundle({{"a", scalar_type<Int>()}}), "a", Value{Int{1}});
    CHECK_OUTPUT(eval_node<held_2242_>(int_held), values<Int>(2));
    CHECK(registry.named_bundle(name) == nullptr);
    CHECK(registry.named_tsb(name) == nullptr);

    constexpr std::string_view later = "runtime_held_name_later";
    register_auto_const_inputs(later, {TypePattern::tsb({"a"}, {TypePattern::ts(ScalarPattern::var("T"))}, name, true)});
    register_auto_const_inputs(later, {TypePattern::var("S")});
    const Value float_held =
        auto_const_bundle_of(registry.un_named_bundle({{"a", scalar_type<Float>()}}), "a", Value{Float{1.0}});
    const auto call = resolve_auto_const(later, {auto_const_arg(float_held)});
    REQUIRE(call.impl != nullptr);
    CHECK(call.impl->params.front().ts.kind == TypePattern::Kind::TSB);
    check_wires_as_const(call, float_held);
}

TEST_CASE("operators: a nested generic nominal origin argument is constructible once its variables bind",
          "[operators][hgraph#2242]")
{
    // Constructibility recurses through a nested origin as the generated
    // resolver does: Wrap<Param<T>> is constructible once T is bound,
    // whether a field binds T (directly or under a projection) or another
    // input does. With T unbound the candidate still steps aside.
    auto &registry = TypeRegistry::instance();
    register_overload<wrap_2242_, wrap_2242_node>();
    register_overload<wrap_2242_, single_2242_fallback>();
    register_overload<held_wrap_2242_, held_wrap_2242_node>();
    register_overload<held_wrap_2242_, single_2242_fallback>();
    register_overload<tag_param_2242_, tag_param_2242_node>();
    register_overload<tag_param_2242_, single_tag_2242_fallback>();
    register_overload<tag_param_bound_2242_, tag_param_bound_2242_node>();

    const auto *wrap_meta = value_schema_descriptor<Wrap2242<Int>>::value_meta();
    REQUIRE(wrap_meta != nullptr);
    const Value wrap       = auto_const_bundle_of(wrap_meta, "a", Value{Int{1}});
    const Value structural = auto_const_bundle_of(registry.un_named_bundle({{"a", scalar_type<Int>()}}), "a",
                                                  Value{Int{1}});
    const Value tag_value  = auto_const_bundle_of(registry.un_named_bundle({{"value", scalar_type<Int>()}}),
                                                  "value", Value{Int{1}});

    // Bound through the field.
    CHECK_OUTPUT(eval_node<wrap_2242_>(wrap), values<Int>(1));
    CHECK_OUTPUT(eval_node<wrap_2242_>(structural), values<Int>(1));
    // Bound through the field, under a projected origin.
    CHECK_OUTPUT(eval_node<held_wrap_2242_>(structural), values<Int>(1));
    // Bound through another input; and unbound, stepping aside.
    CHECK_OUTPUT(eval_node<tag_param_bound_2242_>(tag_value, Int{1}), values<Int>(1));
    CHECK_OUTPUT(eval_node<tag_param_2242_>(tag_value), values<Int>(2));
}

TEST_CASE("operators: another instantiation of an origin does not make an unbound argument constructible",
          "[operators][hgraph#2242]")
{
    // The generated resolver builds each generic origin from its own
    // arguments. A Param[Float] on another input binds Param's shared
    // whole-bundle variable and Q, but the tag input's own T stays unbound,
    // so its candidate steps aside instead of throwing "unresolved scalar
    // variable 'T'" at wiring.
    auto &registry = TypeRegistry::instance();
    register_overload<masked_param_2242_, masked_param_2242_node>();
    register_overload<masked_param_2242_, masked_2242_fallback>();

    const Value tag_value = auto_const_bundle_of(registry.un_named_bundle({{"value", scalar_type<Int>()}}), "value",
                                                 Value{Int{1}});
    const auto *param_meta = value_schema_descriptor<Param2242<Float>>::value_meta();
    REQUIRE(param_meta != nullptr);
    const Value param_float = auto_const_bundle_of(param_meta, "a", Value{Float{1.0}});

    CHECK_OUTPUT(eval_node<masked_param_2242_>(tag_value, param_float), values<Int>(2));
}

TEST_CASE("operators: another instantiation of a top-level origin does not make it constructible",
          "[operators][hgraph#2242]")
{
    // The same at the top level: a TagParam[Param[Float]] on another input
    // binds TagParam's shared whole-bundle variable, not the tag input's T.
    auto &registry = TypeRegistry::instance();
    register_overload<masked_tag_2242_, masked_tag_2242_node>();
    register_overload<masked_tag_2242_, masked_2242_fallback>();
    const Value tag_value = auto_const_bundle_of(registry.un_named_bundle({{"value", scalar_type<Int>()}}), "value",
                                                 Value{Int{1}});
    const auto *tag_meta = value_schema_descriptor<TagParam2242<Float>>::value_meta();
    REQUIRE(tag_meta != nullptr);
    const Value tag_float = auto_const_bundle_of(tag_meta, "value", Value{Int{1}});
    CHECK_OUTPUT(eval_node<masked_tag_2242_>(tag_value, tag_float), values<Int>(2));
}

TEST_CASE("operators: a later port can bind the target an auto-const scalar lifts into",
          "[operators][hgraph#2242]")
{
    // The lift is checked against the completed bindings: the TSB port
    // supplies P for the scalar before it, in either order. With no argument
    // supplying P, the scalar has no target.
    auto                      &registry = TypeRegistry::instance();
    constexpr std::string_view name     = "runtime_tsb_var_bound_later";
    register_auto_const_inputs(name, {TypePattern::tsb_var("P"), TypePattern::tsb_var("P")});
    const auto *empty_tsb    = registry.un_named_tsb({});
    const Value empty_bundle = auto_const_empty_value(registry.un_named_bundle({}));

    const auto scalar_first = resolve_auto_const(name, {auto_const_arg(empty_bundle), ts_arg(empty_tsb)});
    REQUIRE(scalar_first.impl != nullptr);
    CHECK(scalar_first.map.find_ts("P") == empty_tsb);
    check_wires_as_const(scalar_first, empty_bundle);
    CHECK(resolve_auto_const(name, {ts_arg(empty_tsb), auto_const_arg(empty_bundle)}).impl != nullptr);
    CHECK_THROWS_AS(resolve_auto_const(name, {auto_const_arg(empty_bundle), auto_const_arg(empty_bundle)}),
                    OperatorResolutionError);
}

TEST_CASE("operators: an atomic generic nominal argument must be constructible", "[operators][hgraph#2242]")
{
    // The erased resolver answers TS<Token<A>> with the whole bundle the
    // scalar bound; the generated wiring builds Token from A instead, and an
    // UnknownTuple argument builds nothing.
    register_overload<token_unknown_2242_, token_unknown_2242_node>();
    register_overload<token_unknown_2242_, single_v_2242_fallback>();
    register_overload<token_var_2242_, token_var_2242_node>();
    register_overload<token_var_2242_, single_v_2242_fallback>();
    const Value token = auto_const_bundle_of(value_schema_descriptor<Token2242<FixedTuple<Int, Int>>>::value_meta(),
                                             "id", Value{Int{1}});
    CHECK_OUTPUT(eval_node<token_var_2242_>(token), values<Int>(1));
    CHECK_OUTPUT(eval_node<token_unknown_2242_>(token), values<Int>(2));
}

TEST_CASE("operators: an atomic generic nominal argument must rebuild the bound scalar",
          "[operators][hgraph#2242]")
{
    // HomogeneousTuple<X> builds Token[tuple[int, ...]], not the supplied
    // Token[tuple[int, int]].
    register_overload<token_variadic_2242_, token_variadic_2242_node>();
    register_overload<token_variadic_2242_, single_v_2242_fallback>();
    const Value token = auto_const_bundle_of(value_schema_descriptor<Token2242<FixedTuple<Int, Int>>>::value_meta(),
                                             "id", Value{Int{1}});
    CHECK_OUTPUT(eval_node<token_variadic_2242_>(token), values<Int>(2));
}

TEST_CASE("operators: a TS leaf inside a named target rebuilds its generic argument", "[operators][hgraph#2242]")
{
    register_overload<token_holder_2242_, token_holder_2242_node>();
    register_overload<token_holder_2242_, single_v_2242_fallback>();
    register_overload<token_var_holder_2242_, token_var_holder_2242_node>();
    register_overload<token_var_holder_2242_, single_v_2242_fallback>();
    const auto *token_meta = value_schema_descriptor<Token2242<FixedTuple<Int, Int>>>::value_meta();
    REQUIRE(token_meta != nullptr);
    const Value token  = auto_const_bundle_of(token_meta, "id", Value{Int{1}});
    const Value holder = auto_const_bundle_of(TypeRegistry::instance().un_named_bundle({{"t", token_meta}}), "t", token);
    CHECK_OUTPUT(eval_node<token_var_holder_2242_>(holder), values<Int>(1));
    CHECK_OUTPUT(eval_node<token_holder_2242_>(holder), values<Int>(2));
}

TEST_CASE("operators: a field-bound generic origin with no arguments lifts", "[operators][hgraph#2242]")
{
    // The generated resolver builds an origin with an empty argument pack
    // from its fields; that is not the plain Bundle wildcard.
    register_overload<field_only_2242_, field_only_2242_node>();
    register_overload<field_only_2242_, single_v_2242_fallback>();
    const Value id = auto_const_bundle_of(TypeRegistry::instance().un_named_bundle({{"id", scalar_type<Int>()}}), "id",
                                          Value{Int{1}});
    CHECK_OUTPUT(eval_node<field_only_2242_>(id), values<Int>(1));
}

TEST_CASE("operators: a nested origin's field dependency must be bound", "[operators][hgraph#2242]")
{
    // The generated resolver resolves an origin's fields as well as its
    // arguments, at every depth: FieldInner's item needs U, bound by nothing.
    register_overload<field_outer_2242_, field_outer_2242_node>();
    register_overload<field_outer_2242_, single_v_2242_fallback>();
    const Value id = auto_const_bundle_of(TypeRegistry::instance().un_named_bundle({{"id", scalar_type<Int>()}}), "id",
                                          Value{Int{1}});
    CHECK_OUTPUT(eval_node<field_outer_2242_>(id), values<Int>(2));
}

TEST_CASE("operators: a nested origin's parent dependency must be bound", "[operators][hgraph#2242]")
{
    // TokenChild's parent Token<U> needs U, bound by nothing.
    register_overload<child_outer_2242_, child_outer_2242_node>();
    register_overload<child_outer_2242_, single_v_2242_fallback>();
    const Value id = auto_const_bundle_of(TypeRegistry::instance().un_named_bundle({{"id", scalar_type<Int>()}}), "id",
                                          Value{Int{1}});
    CHECK_OUTPUT(eval_node<child_outer_2242_>(id), values<Int>(2));
}

TEST_CASE("operators: an origin's parent dependency must be bound", "[operators][hgraph#2242]")
{
    register_overload<token_child_2242_, token_child_2242_node>();
    register_overload<token_child_2242_, single_v_2242_fallback>();
    register_overload<token_child_bound_2242_, token_child_bound_2242_node>();
    register_overload<token_child_bound_2242_, pair_vu_2242_fallback>();
    BundleBuilder builder{ValuePlanFactory::instance().type_for(TypeRegistry::instance().un_named_bundle(
        {{"id", scalar_type<Int>()}, {"n", scalar_type<Int>()}}))};
    builder.set("id", Value{Int{1}}.view());
    builder.set("n", Value{Int{2}}.view());
    const Value child = builder.build();
    // Bound by another input, the parent builds and the candidate wires.
    CHECK_OUTPUT(eval_node<token_child_bound_2242_>(child, Value{Int{3}}), values<Int>(1));
    CHECK_OUTPUT(eval_node<token_child_2242_>(child), values<Int>(2));
}

TEST_CASE("operators: a held projection's temporal parents must be constructible", "[operators][hgraph#2242]")
{
    // The generated wiring resolves the held Token<U> parent of the
    // projection; T alone is bound by the fields.
    register_overload<held_derived_2242_, held_derived_2242_node>();
    register_overload<held_derived_2242_, single_v_2242_fallback>();
    register_overload<held_derived_bound_2242_, held_derived_bound_2242_node>();
    register_overload<held_derived_bound_2242_, pair_vu_2242_fallback>();
    BundleBuilder builder{ValuePlanFactory::instance().type_for(TypeRegistry::instance().un_named_bundle(
        {{"id", scalar_type<Int>()}, {"n", scalar_type<Int>()}}))};
    builder.set("id", Value{Int{1}}.view());
    builder.set("n", Value{Int{2}}.view());
    const Value derived = builder.build();
    CHECK_OUTPUT(eval_node<held_derived_bound_2242_>(derived, Value{Int{3}}), values<Int>(1));
    CHECK_OUTPUT(eval_node<held_derived_2242_>(derived), values<Int>(2));
}

TEST_CASE("operators: probing a schema-projection argument registers no name", "[operators][hgraph#2242]")
{
    // The projection's source is a fresh named TSB. Asking whether the
    // origin can be built must not resolve that source, which would
    // register the name even for a candidate its predicate then vetoes.
    auto                      &registry = TypeRegistry::instance();
    const std::string          source_name{"hgraph2242Source"};
    const auto make_target = [] {
        TypePattern target = to_pattern<NominalTSB<ProjTag2242<ScalarVar<"P">>, Field<"id", TS<ScalarVar<"T">>>>>();
        REQUIRE(target.scalar.children.size() == 1);
        ScalarPattern projection;
        projection.kind      = ScalarPattern::Kind::SchemaProjection;
        projection.projected = std::make_shared<const TypePattern>(
            to_pattern<TSB<"hgraph2242Source", Field<"a", TS<ScalarVar<"T">>>>>());
        projection.project_source = [](const ValueTypeMetaData *) -> const TSValueTypeMetaData * { return nullptr; };
        projection.project_value  = [](const TSValueTypeMetaData *source) { return source->value_schema; };
        target.scalar.children[0] = std::move(projection);
        return target;
    };
    const auto register_candidate = [&](std::string_view name, bool allowed) {
        OperatorImpl impl;
        impl.name  = std::string{name};
        impl.label = std::string{name};
        impl.params.push_back(ParamPattern{.kind = ParamPattern::Kind::Input, .name = "ts0", .ts = make_target()});
        impl.requires_predicate = [allowed](const ResolutionMap &, OperatorCallContext) { return allowed; };
        impl.rank = operator_dispatch_detail::operator_rank(impl.params);
        OperatorRegistry::instance().register_overload(std::move(impl));
        register_auto_const_inputs(name, {TypePattern::var("A")});
    };
    register_candidate("hgraph2242_projection_vetoed", false);
    register_candidate("hgraph2242_projection_allowed", true);
    const Value id = auto_const_bundle_of(registry.un_named_bundle({{"id", scalar_type<Int>()}}), "id", Value{Int{1}});
    REQUIRE(registry.named_tsb(source_name) == nullptr);

    const auto vetoed = resolve_auto_const("hgraph2242_projection_vetoed", {auto_const_arg(id)});
    REQUIRE(vetoed.impl != nullptr);
    CHECK(vetoed.impl->params.front().ts.kind == TypePattern::Kind::Var);
    CHECK(registry.named_tsb(source_name) == nullptr);

    // A permitted candidate still wins, and matching alone registers nothing.
    const auto allowed = resolve_auto_const("hgraph2242_projection_allowed", {auto_const_arg(id)});
    REQUIRE(allowed.impl != nullptr);
    CHECK(allowed.impl->params.front().ts.kind == TypePattern::Kind::TSB);
    CHECK(registry.named_tsb(source_name) == nullptr);
}

TEST_CASE("operators: a window over a generic origin rebuilds its element", "[operators][hgraph#2242]")
{
    // The element is rebuilt against the supplied list's element and the
    // window resolved with its own shape: tick and duration windows over
    // Token<X> lift a list of Token[int]; an unbuildable argument still
    // steps aside.
    register_overload<token_window_2242_, token_window_2242_node>();
    register_overload<token_window_2242_, single_v_2242_fallback>();
    register_overload<token_duration_2242_, token_duration_2242_node>();
    register_overload<token_duration_2242_, single_v_2242_fallback>();
    register_overload<token_unknown_window_2242_, token_unknown_window_2242_node>();
    register_overload<token_unknown_window_2242_, single_v_2242_fallback>();
    const auto *token_meta = value_schema_descriptor<Token2242<Int>>::value_meta();
    REQUIRE(token_meta != nullptr);
    const Value token = auto_const_bundle_of(token_meta, "id", Value{Int{1}});
    ListBuilder builder{ValuePlanFactory::instance().type_for(token_meta), *TypeRegistry::instance().list(token_meta)};
    builder.push_back(token.view());
    const Value tokens = builder.build();
    CHECK_OUTPUT(eval_node<token_window_2242_>(tokens), values<Int>(1));
    // A duration window keeps the evaluation running; its first tick lifts.
    const auto duration = eval_node<token_duration_2242_>(tokens);
    REQUIRE_FALSE(duration.empty());
    REQUIRE(duration.front().has_value());
    CHECK(*duration.front()->try_as<Int>() == 1);
    CHECK_OUTPUT(eval_node<token_unknown_window_2242_>(tokens), values<Int>(2));
}

namespace
{
    [[nodiscard]] Value token_2242_of(const ValueTypeMetaData *meta)
    {
        REQUIRE(meta != nullptr);
        return auto_const_bundle_of(meta, "id", Value{Int{1}});
    }
}  // namespace

TEST_CASE("operators: a rebuilt generic argument keeps its Owned storage", "[operators][hgraph#2242]")
{
    // X binds the stripped B for Token[Owned[B]], so the generated resolver
    // builds Token[B]: a different specialization. Token[B] itself lifts.
    register_overload<token_storage_2242_, token_storage_2242_node>();
    register_overload<token_storage_2242_, single_v_2242_fallback>();
    using B = ProjTag2242<Int>;
    CHECK_OUTPUT(eval_node<token_storage_2242_>(token_2242_of(value_schema_descriptor<Token2242<B>>::value_meta())),
                 values<Int>(1));
    CHECK_OUTPUT(
        eval_node<token_storage_2242_>(token_2242_of(value_schema_descriptor<Token2242<Owned<B>>>::value_meta())),
        values<Int>(2));
}

TEST_CASE("operators: a rebuilt generic argument keeps its Shared storage", "[operators][hgraph#2242]")
{
    register_overload<token_shared_2242_, token_shared_2242_node>();
    register_overload<token_shared_2242_, single_v_2242_fallback>();
    using B = ProjTag2242<Int>;
    CHECK_OUTPUT(
        eval_node<token_shared_2242_>(token_2242_of(value_schema_descriptor<Token2242<Shared<B>>>::value_meta())),
        values<Int>(2));
}

TEST_CASE("operators: a bound projection source must be accepted by its provider", "[operators][hgraph#2242]")
{
    // The projection's source U is bound by another input; the provider
    // projects only a TS source. A TSS<Int> port leaves the origin with no
    // argument, so the candidate steps aside; a TS<Int> port wins.
    auto &registry = TypeRegistry::instance();
    TypePattern target = to_pattern<NominalTSB<ProjTag2242<ScalarVar<"P">>, Field<"id", TS<Int>>>>();
    REQUIRE(target.scalar.children.size() == 1);
    ScalarPattern projection;
    projection.kind           = ScalarPattern::Kind::SchemaProjection;
    projection.projected      = std::make_shared<const TypePattern>(TypePattern::var("U"));
    projection.project_source = [](const ValueTypeMetaData *schema) { return TypeRegistry::instance().ts(schema); };
    projection.project_value  = [](const TSValueTypeMetaData *schema) -> const ValueTypeMetaData * {
        return schema->kind == TSTypeKind::TS ? schema->value_schema : nullptr;
    };
    target.scalar.children[0] = std::move(projection);
    constexpr std::string_view name = "hgraph2242_projection_provider";
    register_auto_const_inputs(name, {std::move(target), TypePattern::var("U")});
    register_auto_const_inputs(name, {TypePattern::var("A"), TypePattern::var("B")});
    const Value id = auto_const_bundle_of(registry.un_named_bundle({{"id", scalar_type<Int>()}}), "id", Value{Int{1}});

    const auto set_port = resolve_auto_const(name, {auto_const_arg(id), ts_arg(registry.tss(scalar_type<Int>()))});
    REQUIRE(set_port.impl != nullptr);
    CHECK(set_port.impl->params.front().ts.kind == TypePattern::Kind::Var);

    const auto ts_port = resolve_auto_const(name, {auto_const_arg(id), ts_arg(registry.ts(scalar_type<Int>()))});
    REQUIRE(ts_port.impl != nullptr);
    CHECK(ts_port.impl->params.front().ts.kind == TypePattern::Kind::TSB);
}

// r16 (hgraph#2242, review 12087): a test-only schema-projection extension
// over a NAMED source. The provider projects a one-field TSB whose field is a
// TS and rejects one whose field is a TSS. The generated resolver resolves the
// projection exactly as the erased pattern does.
namespace hgraph_2242_ext
{
    /** Which sources the provider accepts besides the TS-field shape. */
    enum class SourceIdentity
    {
        Any,
        NamedOnly,
        UnNamedOnly,
        ConsistentValue,  ///< the value Bundle's identity matches the TSB's
        UnNamedValue,     ///< only a structural value Bundle
        PublishedValue,   ///< only the value Bundle published under its name
        MatchingNames,    ///< the TSB's name is its value Bundle's name
        DifferentNames    ///< the TSB's name is not its value Bundle's name
    };

    template <typename Source, SourceIdentity Identity = SourceIdentity::Any>
    struct NamedProjection
    {};

    template <SourceIdentity Identity>
    [[nodiscard]] const hgraph::ValueTypeMetaData *project_ts_field(const hgraph::TSValueTypeMetaData *source)
    {
        if (source == nullptr || source->kind != hgraph::TSTypeKind::TSB || source->field_count() != 1 ||
            source->fields()[0].type == nullptr || source->fields()[0].type->kind != hgraph::TSTypeKind::TS)
        {
            return nullptr;
        }
        if constexpr (Identity == SourceIdentity::NamedOnly) { if (!source->is_named_tsb()) { return nullptr; } }
        if constexpr (Identity == SourceIdentity::UnNamedOnly) { if (!source->is_un_named_tsb()) { return nullptr; } }
        const hgraph::ValueTypeMetaData *value = source->value_schema;
        if (value == nullptr) { return nullptr; }
        if constexpr (Identity == SourceIdentity::ConsistentValue)
        {
            if (source->is_named_tsb() != value->is_named_bundle()) { return nullptr; }
        }
        if constexpr (Identity == SourceIdentity::UnNamedValue) { if (!value->is_un_named_bundle()) { return nullptr; } }
        if constexpr (Identity == SourceIdentity::MatchingNames)
        {
            if (source->bundle_name() == nullptr || std::string_view{source->bundle_name()} != value->name())
            {
                return nullptr;
            }
        }
        if constexpr (Identity == SourceIdentity::DifferentNames)
        {
            if (source->bundle_name() == nullptr || std::string_view{source->bundle_name()} == value->name())
            {
                return nullptr;
            }
        }
        if constexpr (Identity == SourceIdentity::PublishedValue)
        {
            if (hgraph::TypeRegistry::instance().named_bundle(value->name()) != value) { return nullptr; }
        }
        return value;
    }
}  // namespace hgraph_2242_ext

namespace hgraph
{
    template <typename Source, hgraph_2242_ext::SourceIdentity Identity>
    struct scalar_descriptor<hgraph_2242_ext::NamedProjection<Source, Identity>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return false; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta() noexcept { return nullptr; }
    };

    template <typename Source, hgraph_2242_ext::SourceIdentity Identity>
    struct scalar_pattern_lower<hgraph_2242_ext::NamedProjection<Source, Identity>>
    {
        [[nodiscard]] static ScalarPattern lower()
        {
            ScalarPattern pattern;
            pattern.kind           = ScalarPattern::Kind::SchemaProjection;
            pattern.projected      = std::make_shared<const TypePattern>(to_pattern<Source>());
            pattern.project_source = [](const ValueTypeMetaData *) -> const TSValueTypeMetaData * { return nullptr; };
            pattern.project_value  = &hgraph_2242_ext::project_ts_field<Identity>;
            return pattern;
        }
    };

    template <typename Source, hgraph_2242_ext::SourceIdentity Identity>
    struct scalar_resolver<hgraph_2242_ext::NamedProjection<Source, Identity>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return scalar_pattern_resolve(to_scalar_pattern<hgraph_2242_ext::NamedProjection<Source, Identity>>(), m);
        }
    };
}  // namespace hgraph

namespace
{
    // One operator per source name, since an accepted call registers it.
    template <fixed_string SourceName>
    using NamedSource2242 = TSB<SourceName, Field<"a", TsVar<"U">>>;
    using hgraph_2242_ext::SourceIdentity;
    template <fixed_string SourceName, SourceIdentity Identity>
    using NamedProjTag2242TS =
        NominalTSB<ProjTag2242<hgraph_2242_ext::NamedProjection<NamedSource2242<SourceName>, Identity>>,
                   Field<"id", TS<Int>>>;

    template <fixed_string SourceName>
    struct named_projection_2242_ : Operator<SourceName, In<"v", TsVar<"S">>, In<"u", TsVar<"R">>, Out<TS<Int>>>
    {
    };
    template <fixed_string SourceName, SourceIdentity Identity>
    struct named_projection_2242_node
    {
        static constexpr auto name = "named_projection_2242_node";
        static void eval(In<"v", NamedProjTag2242TS<SourceName, Identity>>, In<"u", TsVar<"U">>, Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };

    [[nodiscard]] Value id_2242_value()
    {
        return auto_const_bundle_of(TypeRegistry::instance().un_named_bundle({{"id", scalar_type<Int>()}}), "id",
                                    Value{Int{1}});
    }
    template <fixed_string SourceName>
    struct named_projection_tss_graph_2242
    {
        static constexpr auto name = "named_projection_tss_graph_2242";
        static Port<TS<Int>>  compose(Wiring &w, Port<TSS<Int>> u)
        {
            return wire<named_projection_2242_<SourceName>>(w, id_2242_value(), u).template as<TS<Int>>();
        }
    };
    template <fixed_string SourceName>
    struct named_projection_ts_graph_2242
    {
        static constexpr auto name = "named_projection_ts_graph_2242";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> u)
        {
            return wire<named_projection_2242_<SourceName>>(w, id_2242_value(), u).template as<TS<Int>>();
        }
    };
    template <fixed_string SourceName, SourceIdentity Identity = SourceIdentity::Any>
    void register_named_projection_2242()
    {
        register_overload<named_projection_2242_<SourceName>, named_projection_2242_node<SourceName, Identity>>();
        register_overload<named_projection_2242_<SourceName>, pair_vu_2242_fallback>();
    }
}  // namespace

TEST_CASE("operators: a named projection source must be accepted by its provider", "[operators][hgraph#2242]")
{
    // The projection appears only in the origin's argument. The provider
    // must accept the source the generated resolver builds, judged without
    // publishing the source's name: a TSS field is rejected and the fallback
    // wires, a TS field is accepted and the narrow node wires.
    auto &registry = TypeRegistry::instance();
    const auto set_input = values<Value>(set_delta<Int>({1}, {}));

    SECTION("a fresh name")
    {
        constexpr fixed_string name{"hgraph2242FreshSource"};
        register_named_projection_2242<name>();
        REQUIRE(registry.named_tsb("hgraph2242FreshSource") == nullptr);
        CHECK_OUTPUT(eval_node<named_projection_tss_graph_2242<name>>(set_input), values<Int>(2));
        CHECK(registry.named_tsb("hgraph2242FreshSource") == nullptr);
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<name>>(values<Int>(3)), values<Int>(1));
    }
    SECTION("a registered name")
    {
        constexpr fixed_string tss_name{"hgraph2242RegisteredTssSource"};
        constexpr fixed_string ts_name{"hgraph2242RegisteredTsSource"};
        register_named_projection_2242<tss_name>();
        register_named_projection_2242<ts_name>();
        REQUIRE(registry.tsb("hgraph2242RegisteredTssSource", {{"a", ts_type<TSS<Int>>()}}) != nullptr);
        REQUIRE(registry.tsb("hgraph2242RegisteredTsSource", {{"a", ts_type<TS<Int>>()}}) != nullptr);
        CHECK_OUTPUT(eval_node<named_projection_tss_graph_2242<tss_name>>(set_input), values<Int>(2));
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<ts_name>>(values<Int>(3)), values<Int>(1));
    }
}

TEST_CASE("operators: a named projection source keeps its named identity", "[operators][hgraph#2242]")
{
    // The provider sees the source the generated resolver builds: a named
    // TSB, fresh or registered. Probing a fresh name passes an unpublished
    // staged named TSB, so a provider accepting only named sources selects
    // the narrow node and one accepting only structural sources steps aside,
    // exactly as wiring decides, and the rejected fresh name stays free.
    auto &registry = TypeRegistry::instance();

    SECTION("a provider that accepts only named sources")
    {
        constexpr fixed_string fresh{"hgraph2242NamedOnlyFresh"};
        constexpr fixed_string registered{"hgraph2242NamedOnlyRegistered"};
        register_named_projection_2242<fresh, SourceIdentity::NamedOnly>();
        register_named_projection_2242<registered, SourceIdentity::NamedOnly>();
        REQUIRE(registry.tsb("hgraph2242NamedOnlyRegistered", {{"a", ts_type<TS<Int>>()}}) != nullptr);
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<fresh>>(values<Int>(3)), values<Int>(1));
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<registered>>(values<Int>(3)), values<Int>(1));
    }
    SECTION("a provider that accepts only structural sources")
    {
        constexpr fixed_string fresh{"hgraph2242UnNamedOnlyFresh"};
        constexpr fixed_string registered{"hgraph2242UnNamedOnlyRegistered"};
        register_named_projection_2242<fresh, SourceIdentity::UnNamedOnly>();
        register_named_projection_2242<registered, SourceIdentity::UnNamedOnly>();
        REQUIRE(registry.tsb("hgraph2242UnNamedOnlyRegistered", {{"a", ts_type<TS<Int>>()}}) != nullptr);
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<fresh>>(values<Int>(3)), values<Int>(2));
        CHECK(registry.named_tsb("hgraph2242UnNamedOnlyFresh") == nullptr);
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<registered>>(values<Int>(3)), values<Int>(2));
    }
}

TEST_CASE("operators: a named projection source keeps its value Bundle identity", "[operators][hgraph#2242]")
{
    // tsb(name, fields) pairs a named TSB with a named value Bundle, so the
    // probe's staged TSB does too, without publishing either.
    auto &registry = TypeRegistry::instance();

    SECTION("a provider that requires matching TSB and Bundle identities")
    {
        constexpr fixed_string fresh{"hgraph2242ConsistentFresh"};
        constexpr fixed_string registered{"hgraph2242ConsistentRegistered"};
        register_named_projection_2242<fresh, SourceIdentity::ConsistentValue>();
        register_named_projection_2242<registered, SourceIdentity::ConsistentValue>();
        REQUIRE(registry.tsb("hgraph2242ConsistentRegistered", {{"a", ts_type<TS<Int>>()}}) != nullptr);
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<fresh>>(values<Int>(3)), values<Int>(1));
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<registered>>(values<Int>(3)), values<Int>(1));
    }
    SECTION("a provider that accepts only a structural value Bundle")
    {
        constexpr fixed_string fresh{"hgraph2242UnNamedValueFresh"};
        constexpr fixed_string registered{"hgraph2242UnNamedValueRegistered"};
        register_named_projection_2242<fresh, SourceIdentity::UnNamedValue>();
        register_named_projection_2242<registered, SourceIdentity::UnNamedValue>();
        REQUIRE(registry.tsb("hgraph2242UnNamedValueRegistered", {{"a", ts_type<TS<Int>>()}}) != nullptr);
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<fresh>>(values<Int>(3)), values<Int>(2));
        CHECK(registry.named_tsb("hgraph2242UnNamedValueFresh") == nullptr);
        CHECK(registry.named_bundle("hgraph2242UnNamedValueFresh") == nullptr);
        CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<registered>>(values<Int>(3)), values<Int>(2));
    }
}

namespace
{
    /** What tsb(name, fields) answers inside a registration probe (hgraph#2251). */
    const TSValueTypeMetaData *probe_tsb(std::string_view name,
                                         const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields)
    {
        auto &registry = TypeRegistry::instance();
        return registry.probe([&] { return registry.tsb(name, fields); });
    }

    /** What bundle(name, fields) answers inside a registration probe. */
    const ValueTypeMetaData *probe_bundle(std::string_view name,
                                          const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields)
    {
        auto &registry = TypeRegistry::instance();
        return registry.probe([&] { return registry.bundle(name, fields); });
    }
}  // namespace

TEST_CASE("operators: a Bundle registered after a probe is the next probe's value schema",
          "[operators][hgraph#2242]")
{
    // Registering only the matching value Bundle after a probe: the next
    // probe answers with exactly that Bundle, as tsb() would, and selection
    // does not depend on whether a probe ran first.
    auto &registry = TypeRegistry::instance();
    const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields{{"a", ts_type<TS<Int>>()}};
    const std::vector<std::pair<std::string, const ValueTypeMetaData *>> value_fields{{"a", scalar_type<Int>()}};

    const auto *before = probe_tsb("hgraph2242ProbedThenBundle", fields);
    REQUIRE(before != nullptr);
    REQUIRE(before->value_schema != nullptr);
    CHECK(before->value_schema->is_named_bundle());
    CHECK(registry.named_bundle("hgraph2242ProbedThenBundle") == nullptr);
    const auto *bundle = registry.bundle("hgraph2242ProbedThenBundle", value_fields);
    REQUIRE(bundle != nullptr);
    CHECK(bundle != before->value_schema);
    const auto *after = probe_tsb("hgraph2242ProbedThenBundle", fields);
    REQUIRE(after != nullptr);
    CHECK(after->value_schema == bundle);
    CHECK(registry.named_tsb("hgraph2242ProbedThenBundle") == nullptr);
    const auto *registered = registry.tsb("hgraph2242ProbedThenBundle", fields);
    REQUIRE(registered != nullptr);
    CHECK(registered->value_schema == bundle);

    // Selection with a provider that accepts only the published Bundle.
    constexpr fixed_string probed{"hgraph2242PublishedValueProbed"};
    constexpr fixed_string unprobed{"hgraph2242PublishedValueUnprobed"};
    register_named_projection_2242<probed, SourceIdentity::PublishedValue>();
    register_named_projection_2242<unprobed, SourceIdentity::PublishedValue>();
    REQUIRE(probe_tsb("hgraph2242PublishedValueProbed", fields) != nullptr);
    REQUIRE(registry.bundle("hgraph2242PublishedValueProbed", value_fields) != nullptr);
    REQUIRE(registry.bundle("hgraph2242PublishedValueUnprobed", value_fields) != nullptr);
    CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<probed>>(values<Int>(3)), values<Int>(1));
    CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<unprobed>>(values<Int>(3)), values<Int>(1));
}

TEST_CASE("operators: a TSB probe answers each alias of a Bundle with its own name",
          "[operators][hgraph#2242]")
{
    // One value Bundle registered under X and aliased as Y: tsb("Y", ...)
    // is a TSB named Y over that Bundle, so the probe for Y must be too,
    // whether or not X was probed first.
    auto &registry = TypeRegistry::instance();
    const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields{{"a", ts_type<TS<Int>>()}};
    const auto *value = registry.bundle("hgraph2242AliasX", {{"a", scalar_type<Int>()}});
    REQUIRE(value != nullptr);
    registry.register_value_type_alias("hgraph2242AliasY", value);
    const auto *x = probe_tsb("hgraph2242AliasX", fields);
    const auto *y = probe_tsb("hgraph2242AliasY", fields);
    REQUIRE(x != nullptr);
    REQUIRE(y != nullptr);
    CHECK(x != y);
    CHECK(std::string_view{x->bundle_name()} == "hgraph2242AliasX");
    CHECK(std::string_view{y->bundle_name()} == "hgraph2242AliasY");
    CHECK(x->value_schema == value);
    CHECK(y->value_schema == value);
    CHECK(registry.named_tsb("hgraph2242AliasY") == nullptr);
    const auto *real_y = registry.tsb("hgraph2242AliasY", fields);
    REQUIRE(real_y != nullptr);
    CHECK(std::string_view{real_y->bundle_name()} == "hgraph2242AliasY");
    CHECK(real_y->value_schema == value);
    CHECK(probe_tsb("hgraph2242AliasY", fields) == real_y);
}

TEST_CASE("operators: probing an aliased source name does not change selection", "[operators][hgraph#2242]")
{
    // A provider accepting only a TSB whose name is its value Bundle's name:
    // for the alias Y (value Bundle named X) wiring passes a TSB named Y, so
    // the candidate steps aside, with or without a prior probe of X.
    auto &registry = TypeRegistry::instance();
    const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields{{"a", ts_type<TS<Int>>()}};
    const std::vector<std::pair<std::string, const ValueTypeMetaData *>> value_fields{{"a", scalar_type<Int>()}};
    constexpr fixed_string probed{"hgraph2242AliasProbedY"};
    constexpr fixed_string unprobed{"hgraph2242AliasUnprobedY"};
    register_named_projection_2242<probed, SourceIdentity::MatchingNames>();
    register_named_projection_2242<unprobed, SourceIdentity::MatchingNames>();
    registry.register_value_type_alias("hgraph2242AliasProbedY",
                                       registry.bundle("hgraph2242AliasProbedX", value_fields));
    registry.register_value_type_alias("hgraph2242AliasUnprobedY",
                                       registry.bundle("hgraph2242AliasUnprobedX", value_fields));
    REQUIRE(probe_tsb("hgraph2242AliasProbedX", fields) != nullptr);
    CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<unprobed>>(values<Int>(3)), values<Int>(2));
    CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<probed>>(values<Int>(3)), values<Int>(2));

    // The inverted provider accepts exactly that TSB, so Y wins and wires
    // after X was probed too.
    constexpr fixed_string inverted{"hgraph2242AliasInvertedY"};
    register_named_projection_2242<inverted, SourceIdentity::DifferentNames>();
    registry.register_value_type_alias("hgraph2242AliasInvertedY",
                                       registry.bundle("hgraph2242AliasInvertedX", value_fields));
    REQUIRE(probe_tsb("hgraph2242AliasInvertedX", fields) != nullptr);
    CHECK_OUTPUT(eval_node<named_projection_ts_graph_2242<inverted>>(values<Int>(3)), values<Int>(1));
}

TEST_CASE("operators: an unpublished probe leaves type realizations valid", "[operators][hgraph#2242]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_type<Int>();
    const auto *base = registry.bundle("tests.hgraph2242", "RealizedBase", {{"id", integer}}, {}, true);
    REQUIRE(registry.bundle("tests.hgraph2242", "RealizedLeaf", {{"id", integer}, {"n", integer}}, {base}) != nullptr);
    const auto generation = registry.bundle_hierarchy_generation();
    const auto first = TypeRealizationSnapshot::capture(registry);
    const auto first_type = first->type_for(base);
    REQUIRE(probe_tsb("hgraph2242UnrelatedProbe", {{"a", ts_type<TS<Int>>()}}) != nullptr);
    CHECK(registry.bundle_hierarchy_generation() == generation);
    const auto second = TypeRealizationSnapshot::capture(registry);
    CHECK(second == first);
    CHECK(second->type_for(base) == first_type);
}

TEST_CASE("operators: a probed TSB keeps its name without publishing it", "[operators][hgraph#2242]")
{
    auto &registry = TypeRegistry::instance();
    const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields{{"a", ts_type<TS<Int>>()}};
    const auto *prototype = probe_tsb("hgraph2242Prototype", fields);
    REQUIRE(prototype != nullptr);
    CHECK(prototype->is_named_tsb());
    CHECK(std::string_view{prototype->bundle_name()} == "hgraph2242Prototype");
    CHECK(prototype->wrapped_un_named_tsb() == registry.un_named_tsb(fields));
    CHECK(probe_tsb("hgraph2242Prototype", fields) == prototype);
    CHECK(registry.named_tsb("hgraph2242Prototype") == nullptr);
    CHECK(registry.named_bundle("hgraph2242Prototype") == nullptr);
    // Its value Bundle is an unpublished named prototype too.
    const auto *value = prototype->value_schema;
    REQUIRE(value != nullptr);
    CHECK(value->is_named_bundle());
    CHECK(value->name() == std::string_view{"hgraph2242Prototype"});
    CHECK(value->wrapped_un_named == registry.un_named_tsb(fields)->value_schema);
    CHECK(probe_bundle("hgraph2242Prototype", {{"a", scalar_type<Int>()}}) == value);
    const auto listed = registry.named_bundles();
    CHECK(std::ranges::find(listed, value) == listed.end());
    // Registering the name afterwards is unaffected, and the probe then
    // answers with the registered schema.
    const auto *registered = registry.tsb("hgraph2242Prototype", fields);
    REQUIRE(registered != nullptr);
    CHECK(registered != prototype);
    CHECK(registered->value_schema != value);
    CHECK(registry.named_bundle("hgraph2242Prototype") == registered->value_schema);
    CHECK(probe_bundle("hgraph2242Prototype", {{"a", scalar_type<Int>()}}) == registered->value_schema);
    CHECK(probe_tsb("hgraph2242Prototype", fields) == registered);
}

TEST_CASE("operators: a generic nominal TSB input lifts a matching nominal scalar", "[operators][hgraph#2242]")
{
    // The field-wise check needs no erased nominal origin: the generated
    // node resolves TSB[Box[Int]] from T and wires the const.
    register_overload<box_input_2242_, box_input_2242_node>();
    const auto *box_meta = value_schema_descriptor<IntBox2242>::value_meta();
    REQUIRE(box_meta != nullptr);
    const Value box = auto_const_bundle_of(box_meta, "value", Value{Int{3}});
    CHECK_OUTPUT(eval_node<box_input_2242_>(box), values<Int>(1));
}

TEST_CASE("operators: typed native packs refuse auto-const scalars their declared target cannot wire",
          "[operators][hgraph#2242]")
{
    // An Args<> node pack and a concrete graph VarIn lift each tail scalar at
    // the declared schema, so a mutable set is refused there; a generic
    // graph VarIn lifts at the scalar's own schema and keeps accepting it.
    auto       &registry    = TypeRegistry::instance();
    const auto  element     = ValuePlanFactory::instance().type_for(scalar_type<Int>());
    const Value set         = [&] {
        SetBuilder builder{element};
        builder.insert(Value{Int{1}}.view());
        return builder.build();
    }();
    const Value mutable_set = auto_const_empty_value(registry.mutable_set(scalar_type<Int>()));
    register_overload<set_pack_2242_, set_pack_2242_node>();
    register_graph_overload<set_varin_2242_, set_varin_2242_concrete>();
    register_graph_overload<set_varin_2242_, set_varin_2242_generic>();
    const auto pack_args = [](const Value &value) {
        return std::vector<WiringArg>{auto_const_arg(value), auto_const_arg(value)};
    };

    CHECK_OUTPUT(eval_node<set_pack_2242_>(set, set), values<Int>(2));
    CHECK_THROWS_AS(resolve_auto_const("hgraph2242_set_pack", pack_args(mutable_set)), OperatorResolutionError);

    const auto immutable = resolve_auto_const("hgraph2242_set_varin", pack_args(set));
    REQUIRE(immutable.impl != nullptr);
    CHECK(immutable.impl->label.find("set_varin_2242_concrete") != std::string::npos);
    const auto mutable_call = resolve_auto_const("hgraph2242_set_varin", pack_args(mutable_set));
    REQUIRE(mutable_call.impl != nullptr);
    CHECK(mutable_call.impl->label.find("set_varin_2242_generic") != std::string::npos);
    for (const Value *value : {&set, &mutable_set})
    {
        Wiring                 wiring;
        std::vector<WiringArg> args = pack_args(*value);
        CHECK_NOTHROW(wire_operator(wiring, "hgraph2242_set_varin", std::span<const WiringArg>{args}, false));
    }
}

namespace
{
    // hgraph#2251: a native candidate whose generated wiring would ask the
    // registry to intern a name it refuses steps aside for the wider
    // fallback (single_v_2242_fallback, which returns 2); a narrow node that
    // wins returns 1. One operator per name, named after it, since a winning
    // call registers the name.
    template <fixed_string Name>
    using Named2251TS = TSB<Name, Field<"a", TS<ScalarVar<"T">>>>;
    template <fixed_string Name>
    struct named_2251_ : Operator<Name, In<"v", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    template <fixed_string Name, bool Accept = true>
    struct named_2251_node
    {
        static constexpr auto name = "named_2251_node";
        static bool requires_(const ResolutionMap &) { return Accept; }
        static void eval(In<"v", Named2251TS<Name>>, Out<TS<Int>> out) { out.set(Int{1}); }
    };
    template <fixed_string Name, bool Accept = true>
    void register_named_2251()
    {
        register_overload<named_2251_<Name>, named_2251_node<Name, Accept>>();
        register_overload<named_2251_<Name>, single_v_2242_fallback>();
    }

    // A named TSB nested in a named TSB, directly or through a structural wrapper.
    template <fixed_string Outer, fixed_string Inner>
    using Outer2251TS = TSB<Outer, Field<"inner", TSB<Inner, Field<"a", TS<ScalarVar<"T">>>>>>;
    template <fixed_string Outer, fixed_string Inner>
    using WrappedOuter2251TS =
        TSB<Outer, Field<"inner", UnNamedTSB<Field<"sub", TSB<Inner, Field<"a", TS<ScalarVar<"T">>>>>>>>;
    template <fixed_string Outer, typename Schema, bool Accept = true>
    struct nested_2251_node
    {
        static constexpr auto name = "nested_2251_node";
        static bool requires_(const ResolutionMap &) { return Accept; }
        static void eval(In<"v", Schema>, Out<TS<Int>> out) { out.set(Int{1}); }
    };
    template <fixed_string Outer, typename Schema, bool Accept = true>
    void register_nested_2251()
    {
        register_overload<named_2251_<Outer>, nested_2251_node<Outer, Schema, Accept>>();
        register_overload<named_2251_<Outer>, single_v_2242_fallback>();
    }

#define HGRAPH_2251_SINGLE(op, label, node, input_schema)                                                            \
    struct op : Operator<label, In<"v", TsVar<"S">>, Out<TS<Int>>>                                                   \
    {                                                                                                                \
    };                                                                                                               \
    template <bool Accept = true>                                                                                    \
    struct node                                                                                                      \
    {                                                                                                                \
        static constexpr auto name = #node;                                                                          \
        static bool requires_(const ResolutionMap &) { return Accept; }                                              \
        static void eval(In<"v", input_schema>, Out<TS<Int>> out) { out.set(Int{1}); }                               \
    };
    // Generic nominal inputs: an ordinary origin, one in the empty namespace,
    // and a held projection.
    template <typename A>
    using Occupied2251 = NominalBundle<"tests.hgraph2251", "Occupied", false, BundleParents<>, BundleArguments<A>,
                                       Field<"a", A>>;
    using Occupied2251TS = NominalTSB<Occupied2251<ScalarVar<"T">>, Field<"a", TS<ScalarVar<"T">>>>;
    HGRAPH_2251_SINGLE(occupied_2251_, "hgraph2251_occupied", occupied_2251_node, Occupied2251TS)
    HGRAPH_2251_SINGLE(pair_box_2251_, "hgraph2251_pair_box", pair_box_2251_node, PairBox2242TS<"X">)
    using Local2251 = NominalBundle<"", "Local2251", false, BundleParents<>, BundleArguments<ScalarVar<"T">>,
                                    Field<"a", ScalarVar<"T">>>;
    using Local2251TS = NominalTSB<Local2251, Field<"a", TS<ScalarVar<"T">>>>;
    HGRAPH_2251_SINGLE(local_2251_, "hgraph2251_local", local_2251_node, Local2251TS)
    using HeldBad2251 = NominalBundle<"tests.hgraph2251", "HeldBad", false, BundleParents<>,
                                      BundleArguments<ScalarVar<"T">>, Field<"a", ScalarVar<"T">>>;
    using HeldBad2251TS = NominalTSB<HeldNominalBundle<HeldBad2251, BundleParents<>, Field<"a", TS<ScalarVar<"T">>>>,
                                     Field<"a", TS<ScalarVar<"T">>>>;
    HGRAPH_2251_SINGLE(held_bad_2251_, "hgraph2251_held_bad", held_bad_2251_node, HeldBad2251TS)
#undef HGRAPH_2251_SINGLE
    template <typename Op, typename Node>
    void register_single_2251()
    {
        register_overload<Op, Node>();
        register_overload<Op, single_v_2242_fallback>();
    }

    // The same inputs given a TSB port {a: TS<Scalar>} rather than a scalar.
    template <typename Op, typename Scalar>
    struct port_2251_graph
    {
        static constexpr auto name = "port_2251_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Scalar>> a)
        {
            return wire<Op>(w, stdlib::to_tsb<UnNamedTSB<Field<"a", TS<Scalar>>>>(w, a)).template as<TS<Int>>();
        }
    };

    // An Args<> node pack and a concrete graph VarIn over a named element.
    template <fixed_string Name>
    struct named_pack_2251_ : Operator<Name, VarIn<"values", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    template <fixed_string Name>
    struct named_pack_2251_node
    {
        static constexpr auto name = "named_pack_2251_node";
        static void eval(In<"values", Args<Named2251TS<Name>>, InputValidity::Unchecked>, Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct named_pack_2251_fallback
    {
        static constexpr auto name = "named_pack_2251_fallback";
        static void eval(In<"values", Args<TsVar<"S">>, InputValidity::Unchecked>, Out<TS<Int>> out) { out.set(Int{2}); }
    };
    template <fixed_string Name>
    struct named_varin_2251_ : Operator<Name, VarIn<"values", TsVar<"S">>>
    {
    };
    template <fixed_string Name>
    struct named_varin_2251_concrete
    {
        static constexpr auto name = "named_varin_2251_concrete";
        static void compose(Wiring &, VarIn<"values", TSB<Name, Field<"a", TS<Int>>>>) {}
    };
    struct named_varin_2251_generic
    {
        static constexpr auto name = "named_varin_2251_generic";
        static void compose(Wiring &, VarIn<"values", TsVar<"S">>) {}
    };

    [[nodiscard]] Value bundle_2251(std::string_view field, const Value &value)
    {
        return auto_const_bundle_of(TypeRegistry::instance().un_named_bundle({{std::string{field}, value.schema()}}),
                                    field, value);
    }
    using TSFields2251    = std::vector<std::pair<std::string, const TSValueTypeMetaData *>>;
    using ValueFields2251 = std::vector<std::pair<std::string, const ValueTypeMetaData *>>;
}  // namespace

TEST_CASE("operators: a registration probe stages names without publishing them", "[operators][hgraph#2251]")
{
    auto            &registry = TypeRegistry::instance();
    const TSFields2251 int_a{{"a", ts_type<TS<Int>>()}};
    const TSFields2251 float_a{{"a", ts_type<TS<Float>>()}};

    SECTION("a fresh name is staged, answered again, and left free")
    {
        const auto generation = registry.bundle_hierarchy_generation();
        const auto *staged    = registry.probe([&] {
            const auto *tsb = registry.tsb("hgraph2251Fresh", int_a);
            // The rest of the probe sees the staged name, as wiring would.
            CHECK(registry.named_tsb("hgraph2251Fresh") == tsb);
            CHECK(registry.named_bundle("hgraph2251Fresh") == tsb->value_schema);
            CHECK_THROWS_AS(registry.tsb("hgraph2251Fresh", float_a), std::invalid_argument);
            return tsb;
        });
        REQUIRE(staged != nullptr);
        CHECK(staged->is_named_tsb());
        CHECK(std::string_view{staged->bundle_name()} == "hgraph2251Fresh");
        CHECK(registry.named_tsb("hgraph2251Fresh") == nullptr);
        CHECK(registry.named_bundle("hgraph2251Fresh") == nullptr);
        CHECK(registry.value_type("hgraph2251Fresh") == nullptr);
        CHECK(registry.bundle_hierarchy_generation() == generation);
        const auto listed = registry.named_bundles();
        CHECK(std::ranges::find(listed, staged->value_schema) == listed.end());
        CHECK(probe_tsb("hgraph2251Fresh", int_a) == staged);
        // The name is still free for any schema.
        const auto *registered = registry.tsb("hgraph2251Fresh", float_a);
        REQUIRE(registered != nullptr);
        CHECK(registered != staged);
        CHECK(probe_tsb("hgraph2251Fresh", float_a) == registered);
    }
    SECTION("a registered name answers with itself and refuses other fields")
    {
        const auto *registered = registry.tsb("hgraph2251Taken", int_a);
        CHECK(probe_tsb("hgraph2251Taken", int_a) == registered);
        CHECK_THROWS_AS(probe_tsb("hgraph2251Taken", float_a), std::invalid_argument);
        CHECK(registry.named_tsb("hgraph2251Taken") == registered);
    }
    SECTION("a value Bundle of other fields refuses the TSB")
    {
        REQUIRE(registry.bundle("hgraph2251ValueOnly", ValueFields2251{{"a", scalar_type<Float>()}}) != nullptr);
        CHECK_THROWS_AS(probe_tsb("hgraph2251ValueOnly", int_a), std::invalid_argument);
        CHECK(registry.named_tsb("hgraph2251ValueOnly") == nullptr);
    }
    SECTION("a staged child is not linked under its published parent")
    {
        const auto *base = registry.bundle("tests.hgraph2251", "Base", {{"id", scalar_type<Int>()}}, {}, true);
        REQUIRE(base != nullptr);
        const auto generation = registry.bundle_hierarchy_generation();
        const auto *child     = registry.probe([&] {
            return registry.bundle("tests.hgraph2251", "Child", {{"id", scalar_type<Int>()}, {"n", scalar_type<Int>()}},
                                   {base});
        });
        REQUIRE(child != nullptr);
        CHECK(registry.value_is_a(child, base));
        CHECK(registry.bundle_descendants(base, false).empty());
        CHECK(registry.bundle_hierarchy_generation() == generation);
        CHECK(registry.named_bundle("tests.hgraph2251::Child") == nullptr);
        const auto *published = registry.bundle("tests.hgraph2251", "Child",
                                                {{"id", scalar_type<Int>()}, {"n", scalar_type<Int>()}}, {base});
        REQUIRE(published != nullptr);
        CHECK(published != child);
        CHECK(registry.bundle_descendants(base, false) == std::vector<const ValueTypeMetaData *>{published});
    }
    SECTION("a nested probe forgets only its own names")
    {
        registry.probe([&] {
            REQUIRE(registry.tsb("hgraph2251Outer", int_a) != nullptr);
            registry.probe([&] { REQUIRE(registry.tsb("hgraph2251Inner", int_a) != nullptr); });
            CHECK(registry.named_tsb("hgraph2251Outer") != nullptr);
            CHECK(registry.named_tsb("hgraph2251Inner") == nullptr);
        });
        CHECK(registry.named_tsb("hgraph2251Outer") == nullptr);
    }
    SECTION("a registration the probe cannot stage is not a refusal")
    {
        CHECK_THROWS_AS(registry.probe([&] { return registry.enum_type("hgraph2251Enum", {{"A", 1}}); }),
                        RegistrationProbeUnsupported);
        CHECK(registry.value_type("hgraph2251Enum") == nullptr);
        CHECK(registry.enum_type("hgraph2251Enum", {{"A", 1}}) != nullptr);
    }
}

TEST_CASE("operators: a registration probe keeps a dereference it computed to itself", "[operators][hgraph#2251]")
{
    // r32 finding 2: deref_cache_ kept the staged "<name>_deref" a probe
    // computed for a registered schema, so it outlived the probe.
    auto       &registry  = TypeRegistry::instance();
    const auto *published = registry.tsb("hgraph2251DerefP", {{"a", registry.ref(ts_type<TS<Int>>())}});
    REQUIRE(published != nullptr);
    const auto *staged = registry.probe([&] {
        const auto *deref = registry.dereference(published);
        CHECK(registry.named_tsb("hgraph2251DerefP_deref") == deref);
        return deref;
    });
    REQUIRE(staged != nullptr);
    CHECK(registry.named_tsb("hgraph2251DerefP_deref") == nullptr);
    const auto *dereferenced = registry.dereference(published);
    REQUIRE(dereferenced != nullptr);
    CHECK(dereferenced != staged);
    CHECK(registry.named_tsb("hgraph2251DerefP_deref") == dereferenced);
    CHECK(registry.dereference(published) == dereferenced);
}

TEST_CASE("operators: a registration probe publishes a scalar's name", "[operators][hgraph#2251]")
{
    // r32 finding 3: a scalar's schema and plan were published, its name was
    // staged and forgotten. A scalar is its C++ type's identity, so the
    // name is published with it.
    auto       &registry = TypeRegistry::instance();
    const auto *scalar   = registry.probe([&] { return registry.register_scalar<std::int16_t>("hgraph2251Int16"); });
    REQUIRE(scalar != nullptr);
    CHECK(registry.value_type("hgraph2251Int16") == scalar);
    CHECK(registry.register_scalar<std::int16_t>("hgraph2251Int16") == scalar);
    // A name the probe staged for another schema still conflicts.
    registry.probe([&] {
        REQUIRE(registry.bundle("hgraph2251ScalarName", ValueFields2251{{"a", scalar_type<Int>()}}) != nullptr);
        CHECK_THROWS_AS(registry.register_scalar<std::int16_t>("hgraph2251ScalarName"), std::invalid_argument);
    });
    CHECK(registry.value_type("hgraph2251ScalarName") == nullptr);
}

TEST_CASE("operators: the first REF built in a registration probe publishes TimeSeriesReference",
          "[operators][hgraph#2251]")
{
    // Registries are reset as each test case starts, so no REF is built yet.
    auto &registry = TypeRegistry::instance();
    REQUIRE(registry.value_type("TimeSeriesReference") == nullptr);
    const auto *ref = registry.probe([&] { return registry.ref(registry.ts(scalar_type<Int>())); });
    REQUIRE(ref != nullptr);
    CHECK(registry.value_type("TimeSeriesReference") == ref->value_schema);
}

TEST_CASE("operators: a registration probe answers a repeated projection with the one it staged",
          "[operators][hgraph#2251]")
{
    // r32 finding 4 asks a probe to look a staged projection up by its
    // origin and held fields, as wiring does, so different held parents
    // conflict. Two valid held-parent lists for one origin and held fields
    // were not constructed; this pins the lookup itself.
    auto       &registry = TypeRegistry::instance();
    const auto *integer  = scalar_type<Int>();
    const auto *boolean  = scalar_type<Bool>();
    const auto *pair     = registry.tuple({integer, boolean});
    const auto *pair_ts  = registry.un_named_tsb({{"0", registry.ts(integer)}, {"1", registry.ts(boolean)}});
    const auto *base     = registry.bundle("tests.hgraph2251", "HeldParent", {{"pair", pair}}, {}, true);
    const auto *record   = registry.bundle("tests.hgraph2251", "HeldChild", {{"pair", pair}, {"amount", integer}},
                                           {base});
    const ValueFields2251 held_fields{{"pair", pair_ts->value_schema}, {"amount", integer}};
    const auto generation = registry.bundle_hierarchy_generation();
    registry.probe([&] {
        const auto *held_base = registry.projected_bundle(base, {{"pair", pair_ts->value_schema}});
        const auto *held      = registry.projected_bundle(record, held_fields, {held_base});
        REQUIRE(held != nullptr);
        CHECK(registry.projected_bundle(record, held_fields, {held_base}) == held);
        CHECK_THROWS_AS(registry.projected_bundle(record, held_fields, {base}), std::invalid_argument);
        CHECK(registry.bundle_descendants(base, false) == std::vector<const ValueTypeMetaData *>{record});
    });
    CHECK(registry.bundle_hierarchy_generation() == generation);
}

namespace
{
    // r32 finding 1: a losing candidate whose target holds a REF field.
    template <fixed_string Name>
    using RefNamed2251TS = TSB<Name, Field<"a", REF<TS<ScalarVar<"T">>>>>;
    template <fixed_string Name, bool Accept = false>
    struct ref_named_2251_node
    {
        static constexpr auto name = "ref_named_2251_node";
        static bool requires_(const ResolutionMap &) { return Accept; }
        static void eval(In<"v", RefNamed2251TS<Name>>, Out<TS<Int>> out) { out.set(Int{1}); }
    };

    // r31 finding 3: targets no supplied argument maps to.
    struct kw_2251_ : Operator<"hgraph2251_kw", VarKwIn<"values">, Out<TS<Int>>>
    {
    };
    struct kw_2251_node
    {
        static constexpr auto name = "kw_2251_node";
        static void eval(In<"values", Kwargs<Field<"x", TSB<"hgraph2251KwN", Field<"a", TS<ScalarVar<"T">>>>>>>,
                         Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct kw_2251_fallback
    {
        static constexpr auto name = "kw_2251_fallback";
        static void eval(In<"values", Kwargs<Field<"x", TsVar<"S">>>>, Out<TS<Int>> out) { out.set(Int{2}); }
    };
    struct kw_port_2251_graph
    {
        static constexpr auto name = "kw_port_2251_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> a)
        {
            return wire<kw_2251_>(w, arg<"x">(stdlib::to_tsb<UnNamedTSB<Field<"a", TS<Int>>>>(w, a))).as<TS<Int>>();
        }
    };

    struct empty_pack_2251_ : Operator<"hgraph2251_empty_pack", VarIn<"values", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct empty_pack_2251_node
    {
        static constexpr auto name = "empty_pack_2251_node";
        static void eval(In<"values", Args<TSB<"hgraph2251EmptyN", Field<"a", TS<Int>>>>, InputValidity::Unchecked>,
                         Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct empty_pack_2251_fallback
    {
        static constexpr auto name = "empty_pack_2251_fallback";
        static void eval(In<"values", Args<TS<Int>>, InputValidity::Unchecked>, Out<TS<Int>> out) { out.set(Int{2}); }
    };

    struct ctx_2251_ : Operator<"hgraph2251_ctx", In<"v", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct ctx_2251_node
    {
        static constexpr auto name = "ctx_2251_node";
        static void eval(In<"v", TS<Int>>, Context<"ctx2251", TSB<"hgraph2251CtxN", Field<"a", TS<Int>>>>,
                         Out<TS<Int>> out)
        {
            out.set(Int{1});
        }
    };
    struct ctx_2251_graph
    {
        static constexpr auto name = "ctx_2251_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> a)
        {
            context::scope<"ctx2251"> ctx{w, stdlib::to_tsb<UnNamedTSB<Field<"a", TS<Int>>>>(w, a)};
            return wire<ctx_2251_>(w, a).as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("operators: a losing candidate with a REF field publishes no dereferenced name",
          "[operators][hgraph#2251]")
{
    // Ranking the port dereferenced the probed target outside the probe,
    // publishing "<name>_deref"; registering the name later with other
    // fields then failed to dereference.
    auto &registry = TypeRegistry::instance();

    constexpr fixed_string name{"hgraph2251RefLosingX"};
    register_overload<named_2251_<name>, ref_named_2251_node<name>>();
    register_overload<named_2251_<name>, single_v_2242_fallback>();
    CHECK_OUTPUT((eval_node<port_2251_graph<named_2251_<name>, Int>>(values<Int>(3))), values<Int>(2));
    CHECK(registry.named_tsb("hgraph2251RefLosingX") == nullptr);
    CHECK(registry.named_tsb("hgraph2251RefLosingX_deref") == nullptr);
    CHECK(registry.named_bundle("hgraph2251RefLosingX_deref") == nullptr);
    const auto *later = registry.tsb("hgraph2251RefLosingX", {{"a", registry.ref(ts_type<TS<Float>>())}});
    REQUIRE(later != nullptr);
    const TSValueTypeMetaData *dereferenced = nullptr;
    CHECK_NOTHROW(dereferenced = registry.dereference(later));
    CHECK(registry.named_tsb("hgraph2251RefLosingX_deref") == dereferenced);
}

TEST_CASE("operators: the first SIGNAL built in a registration probe publishes its name", "[operators][hgraph#2251]")
{
    // r31 finding 1: the memoized SIGNAL kept a staged alias the probe forgot.
    auto &registry = TypeRegistry::instance();
    REQUIRE(registry.time_series_type("SIGNAL") == nullptr);
    const auto *signal = registry.probe([&] { return registry.signal(); });
    REQUIRE(signal != nullptr);
    CHECK(registry.time_series_type("SIGNAL") == signal);
    CHECK(registry.signal() == signal);
}

TEST_CASE("operators: a REF field's dereferenced name the registry refuses: the port falls back",
          "[operators][hgraph#2251]")
{
    // r31 finding 2: the target interns, its "<name>_deref" does not, and
    // binding the port dereferences it.
    auto &registry = TypeRegistry::instance();

    constexpr fixed_string name{"hgraph2251RefDerefX"};
    register_overload<named_2251_<name>, ref_named_2251_node<name, true>>();
    register_overload<named_2251_<name>, single_v_2242_fallback>();
    REQUIRE(registry.tsb("hgraph2251RefDerefX_deref", {{"a", ts_type<TS<Float>>()}}) != nullptr);
    CHECK_OUTPUT((eval_node<port_2251_graph<named_2251_<name>, Int>>(values<Int>(3))), values<Int>(2));
    CHECK(registry.named_tsb("hgraph2251RefDerefX") == nullptr);
}

TEST_CASE("operators: a pack or context target the registry refuses: a typed Kwargs<> pack",
          "[operators][hgraph#2251]")
{
    auto &registry = TypeRegistry::instance();
    register_overload<kw_2251_, kw_2251_node, OperatorNodePack::KeywordOnly>();
    register_overload<kw_2251_, kw_2251_fallback, OperatorNodePack::KeywordOnly>();
    REQUIRE(registry.tsb("hgraph2251KwN", {{"a", ts_type<TS<Float>>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<kw_port_2251_graph>(values<Int>(3)), values<Int>(2));
}

TEST_CASE("operators: a pack or context target the registry refuses: a typed Kwargs<> pack with a free name",
          "[operators][hgraph#2251]")
{
    register_overload<kw_2251_, kw_2251_node, OperatorNodePack::KeywordOnly>();
    register_overload<kw_2251_, kw_2251_fallback, OperatorNodePack::KeywordOnly>();
    CHECK_OUTPUT(eval_node<kw_port_2251_graph>(values<Int>(3)), values<Int>(1));
    CHECK(TypeRegistry::instance().named_tsb("hgraph2251KwN") != nullptr);
}

TEST_CASE("operators: a pack or context target the registry refuses: an Args<> pack with no tail arguments",
          "[operators][hgraph#2251]")
{
    auto &registry = TypeRegistry::instance();
    register_overload<empty_pack_2251_, empty_pack_2251_node>();
    register_overload<empty_pack_2251_, empty_pack_2251_fallback>();
    REQUIRE(registry.tsb("hgraph2251EmptyN", {{"a", ts_type<TS<Float>>()}}) != nullptr);
    Wiring                       wiring;
    const std::vector<WiringArg> args;
    CHECK_NOTHROW(wire_operator(wiring, "hgraph2251_empty_pack", std::span<const WiringArg>{args}, true));
    CHECK(registry.named_tsb("hgraph2251EmptyN")->fields()[0].type == ts_type<TS<Float>>());
}

TEST_CASE("operators: a pack or context target the registry refuses: a context input", "[operators][hgraph#2251]")
{
    auto &registry = TypeRegistry::instance();
    register_overload<ctx_2251_, ctx_2251_node>();
    register_overload<ctx_2251_, single_v_2242_fallback>();
    REQUIRE(registry.tsb("hgraph2251CtxN", {{"a", ts_type<TS<Float>>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<ctx_2251_graph>(values<Int>(3)), values<Int>(2));
}

TEST_CASE("operators: a named input name the registry refuses: a TSB registered with a REF field",
          "[operators][hgraph#2251]")
{
    // Before hgraph#2251 the narrow node won selection here and then threw
    // in its generated wiring; the scalar and the port both fall back now.
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});

    constexpr fixed_string name{"hgraph2251RefX"};
    register_named_2251<name>();
    REQUIRE(registry.tsb("hgraph2251RefX", {{"a", registry.ref(ts_type<TS<Int>>())}}) != nullptr);
    CHECK_OUTPUT(eval_node<named_2251_<name>>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<named_2251_<name>, Int>>(values<Int>(3))), values<Int>(2));
}

TEST_CASE("operators: a named input name the registry refuses: only a value Bundle of other fields registered",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});

    constexpr fixed_string name{"hgraph2251ValueX"};
    register_named_2251<name>();
    REQUIRE(registry.bundle("hgraph2251ValueX", ValueFields2251{{"a", scalar_type<Float>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<named_2251_<name>>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<named_2251_<name>, Int>>(values<Int>(3))), values<Int>(2));
    CHECK(registry.named_tsb("hgraph2251ValueX") == nullptr);
}

TEST_CASE("operators: a named input name the registry refuses: a compatible registration still wires the narrow node",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});

    constexpr fixed_string name{"hgraph2251GoodX"};
    register_named_2251<name>();
    const auto *registered = registry.tsb("hgraph2251GoodX", {{"a", ts_type<TS<Int>>()}});
    CHECK_OUTPUT(eval_node<named_2251_<name>>(int_a), values<Int>(1));
    CHECK_OUTPUT((eval_node<port_2251_graph<named_2251_<name>, Int>>(values<Int>(3))), values<Int>(1));
    CHECK(registry.named_tsb("hgraph2251GoodX") == registered);
}

TEST_CASE("operators: a named input name the registry refuses: an unused name wires the narrow node, which registers it",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});

    constexpr fixed_string name{"hgraph2251FreeX"};
    register_named_2251<name>();
    CHECK_OUTPUT(eval_node<named_2251_<name>>(int_a), values<Int>(1));
    CHECK(registry.named_tsb("hgraph2251FreeX") != nullptr);
}

TEST_CASE("operators: a named input name the registry refuses: a losing candidate leaves the name free",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});

    constexpr fixed_string name{"hgraph2251LosingX"};
    register_named_2251<name, false>();
    CHECK_OUTPUT(eval_node<named_2251_<name>>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<named_2251_<name>, Int>>(values<Int>(3))), values<Int>(2));
    CHECK(registry.named_tsb("hgraph2251LosingX") == nullptr);
    CHECK(registry.named_bundle("hgraph2251LosingX") == nullptr);
    CHECK(registry.tsb("hgraph2251LosingX", {{"a", ts_type<TS<Float>>()}}) != nullptr);
}

TEST_CASE("operators: nested input names the registry refuses: the outer value Bundle has other fields",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value nested   = bundle_2251("inner", bundle_2251("a", Value{Int{1}}));
    const Value wrapped  = bundle_2251("inner", bundle_2251("sub", bundle_2251("a", Value{Int{1}})));

    constexpr fixed_string outer{"hgraph2251Outer"};
    register_nested_2251<outer, Outer2251TS<outer, "hgraph2251Inner">>();
    REQUIRE(registry.bundle("hgraph2251Outer", ValueFields2251{{"inner", scalar_type<Float>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<named_2251_<outer>>(nested), values<Int>(2));
    // Wiring the narrow node would have registered the inner name first.
    CHECK(registry.named_tsb("hgraph2251Inner") == nullptr);
    CHECK(registry.named_bundle("hgraph2251Inner") == nullptr);
}

TEST_CASE("operators: nested input names the registry refuses: through a structural wrapper",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value nested   = bundle_2251("inner", bundle_2251("a", Value{Int{1}}));
    const Value wrapped  = bundle_2251("inner", bundle_2251("sub", bundle_2251("a", Value{Int{1}})));

    constexpr fixed_string outer{"hgraph2251OuterB"};
    register_nested_2251<outer, WrappedOuter2251TS<outer, "hgraph2251InnerB">>();
    REQUIRE(registry.bundle("hgraph2251OuterB", ValueFields2251{{"inner", scalar_type<Float>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<named_2251_<outer>>(wrapped), values<Int>(2));
    CHECK(registry.named_tsb("hgraph2251InnerB") == nullptr);
}

TEST_CASE("operators: nested input names the registry refuses: free names wire the narrow node",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value nested   = bundle_2251("inner", bundle_2251("a", Value{Int{1}}));
    const Value wrapped  = bundle_2251("inner", bundle_2251("sub", bundle_2251("a", Value{Int{1}})));

    constexpr fixed_string outer{"hgraph2251OuterFree"};
    register_nested_2251<outer, Outer2251TS<outer, "hgraph2251InnerFree">>();
    CHECK_OUTPUT(eval_node<named_2251_<outer>>(nested), values<Int>(1));
    CHECK(registry.named_tsb("hgraph2251InnerFree") != nullptr);
    CHECK(registry.named_tsb("hgraph2251OuterFree") != nullptr);
}

TEST_CASE("operators: nested input names the registry refuses: a losing candidate leaves both names free",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value nested   = bundle_2251("inner", bundle_2251("a", Value{Int{1}}));
    const Value wrapped  = bundle_2251("inner", bundle_2251("sub", bundle_2251("a", Value{Int{1}})));

    constexpr fixed_string outer{"hgraph2251OuterLosing"};
    register_nested_2251<outer, Outer2251TS<outer, "hgraph2251InnerLosing">, false>();
    CHECK_OUTPUT(eval_node<named_2251_<outer>>(nested), values<Int>(2));
    CHECK(registry.named_tsb("hgraph2251InnerLosing") == nullptr);
    CHECK(registry.named_bundle("hgraph2251InnerLosing") == nullptr);
    CHECK(registry.named_tsb("hgraph2251OuterLosing") == nullptr);
    CHECK(registry.named_bundle("hgraph2251OuterLosing") == nullptr);
}

TEST_CASE("operators: a generic instantiation the registry refuses: a PairBox instantiation registered as a TSB with a REF field",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});
    const Value bool_a   = bundle_2251("a", Value{Bool{true}});
    const auto  int_name = std::string{scalar_type<Int>()->name()};

    register_single_2251<pair_box_2251_, pair_box_2251_node<>>();
    const std::string name = fmt::format("tests.hgraph2242::PairBox[{}]", scalar_type<Bool>()->name());
    REQUIRE(registry.tsb(name, {{"a", registry.ref(ts_type<TS<Bool>>())}}) != nullptr);
    CHECK_OUTPUT(eval_node<pair_box_2251_>(bool_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<pair_box_2251_, Bool>>(values<Bool>(true))), values<Int>(2));
}

TEST_CASE("operators: a generic instantiation the registry refuses: an instantiation registered without its generic arguments",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});
    const Value bool_a   = bundle_2251("a", Value{Bool{true}});
    const auto  int_name = std::string{scalar_type<Int>()->name()};

    register_single_2251<occupied_2251_, occupied_2251_node<>>();
    REQUIRE(registry.tsb("tests.hgraph2251::Occupied[" + int_name + "]", {{"a", ts_type<TS<Int>>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<occupied_2251_>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<occupied_2251_, Int>>(values<Int>(3))), values<Int>(2));
}

TEST_CASE("operators: a generic instantiation the registry refuses: an empty-namespace origin",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});
    const Value bool_a   = bundle_2251("a", Value{Bool{true}});
    const auto  int_name = std::string{scalar_type<Int>()->name()};

    register_single_2251<local_2251_, local_2251_node<>>();
    REQUIRE(registry.bundle("Local2251[" + int_name + "]", ValueFields2251{{"a", scalar_type<Float>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<local_2251_>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<local_2251_, Int>>(values<Int>(3))), values<Int>(2));
}

TEST_CASE("operators: a generic instantiation the registry refuses: free instantiations wire the narrow node",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});
    const Value bool_a   = bundle_2251("a", Value{Bool{true}});
    const auto  int_name = std::string{scalar_type<Int>()->name()};

    register_single_2251<occupied_2251_, occupied_2251_node<>>();
    register_single_2251<local_2251_, local_2251_node<>>();
    CHECK_OUTPUT(eval_node<occupied_2251_>(int_a), values<Int>(1));
    CHECK_OUTPUT(eval_node<local_2251_>(int_a), values<Int>(1));
    CHECK(registry.named_bundle("tests.hgraph2251::Occupied[" + int_name + "]") != nullptr);
    CHECK(registry.named_bundle("Local2251[" + int_name + "]") != nullptr);
}

TEST_CASE("operators: a generic instantiation the registry refuses: a losing candidate leaves the instantiation free",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});
    const Value bool_a   = bundle_2251("a", Value{Bool{true}});
    const auto  int_name = std::string{scalar_type<Int>()->name()};

    register_single_2251<occupied_2251_, occupied_2251_node<false>>();
    CHECK_OUTPUT(eval_node<occupied_2251_>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<occupied_2251_, Int>>(values<Int>(3))), values<Int>(2));
    CHECK(registry.named_bundle("tests.hgraph2251::Occupied[" + int_name + "]") == nullptr);
}

TEST_CASE("operators: a projected origin the registry refuses: the ordinary origin is registered with other fields",
          "[operators][hgraph#2251]")
{
    auto              &registry = TypeRegistry::instance();
    const Value        int_a    = bundle_2251("a", Value{Int{1}});
    const std::string  name     = fmt::format("tests.hgraph2251::HeldBad[{}]", scalar_type<Int>()->name());

    register_single_2251<held_bad_2251_, held_bad_2251_node<>>();
    REQUIRE(registry.bundle(name, ValueFields2251{{"a", scalar_type<Float>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<held_bad_2251_>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<held_bad_2251_, Int>>(values<Int>(3))), values<Int>(2));
}

TEST_CASE("operators: a projected origin the registry refuses: a free origin wires the narrow node",
          "[operators][hgraph#2251]")
{
    auto              &registry = TypeRegistry::instance();
    const Value        int_a    = bundle_2251("a", Value{Int{1}});
    const std::string  name     = fmt::format("tests.hgraph2251::HeldBad[{}]", scalar_type<Int>()->name());

    register_single_2251<held_bad_2251_, held_bad_2251_node<>>();
    CHECK_OUTPUT(eval_node<held_bad_2251_>(int_a), values<Int>(1));
    CHECK(registry.named_bundle(name) != nullptr);
}

TEST_CASE("operators: a projected origin the registry refuses: a losing candidate leaves the origin free",
          "[operators][hgraph#2251]")
{
    auto              &registry = TypeRegistry::instance();
    const Value        int_a    = bundle_2251("a", Value{Int{1}});
    const std::string  name     = fmt::format("tests.hgraph2251::HeldBad[{}]", scalar_type<Int>()->name());

    register_single_2251<held_bad_2251_, held_bad_2251_node<false>>();
    CHECK_OUTPUT(eval_node<held_bad_2251_>(int_a), values<Int>(2));
    CHECK_OUTPUT((eval_node<port_2251_graph<held_bad_2251_, Int>>(values<Int>(3))), values<Int>(2));
    CHECK(registry.named_bundle(name) == nullptr);
    CHECK(registry.bundle(name, ValueFields2251{{"a", scalar_type<Float>()}}) != nullptr);
}

TEST_CASE("operators: a pack element name the registry refuses: an Args<> node pack", "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});

    constexpr fixed_string name{"hgraph2251PackX"};
    register_overload<named_pack_2251_<name>, named_pack_2251_node<name>>();
    register_overload<named_pack_2251_<name>, named_pack_2251_fallback>();
    REQUIRE(registry.tsb("hgraph2251PackX", {{"a", ts_type<TS<Float>>()}}) != nullptr);
    CHECK_OUTPUT(eval_node<named_pack_2251_<name>>(int_a, int_a), values<Int>(2));
}

TEST_CASE("operators: a pack element name the registry refuses: an Args<> node pack over a free name",
          "[operators][hgraph#2251]")
{
    const Value int_a    = bundle_2251("a", Value{Int{1}});

    constexpr fixed_string name{"hgraph2251PackFree"};
    register_overload<named_pack_2251_<name>, named_pack_2251_node<name>>();
    register_overload<named_pack_2251_<name>, named_pack_2251_fallback>();
    CHECK_OUTPUT(eval_node<named_pack_2251_<name>>(int_a, int_a), values<Int>(1));
}

TEST_CASE("operators: a pack element name the registry refuses: a concrete graph VarIn", "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});
    const auto  args     = [&] { return std::vector<WiringArg>{auto_const_arg(int_a), auto_const_arg(int_a)}; };

    constexpr fixed_string name{"hgraph2251VarInX"};
    register_graph_overload<named_varin_2251_<name>, named_varin_2251_concrete<name>>();
    register_graph_overload<named_varin_2251_<name>, named_varin_2251_generic>();
    REQUIRE(registry.tsb("hgraph2251VarInX", {{"a", ts_type<TS<Float>>()}}) != nullptr);
    const auto call = resolve_auto_const("hgraph2251VarInX", args());
    REQUIRE(call.impl != nullptr);
    CHECK(call.impl->label.find("named_varin_2251_generic") != std::string::npos);
    Wiring                 wiring;
    std::vector<WiringArg> wiring_args = args();
    CHECK_NOTHROW(wire_operator(wiring, "hgraph2251VarInX", std::span<const WiringArg>{wiring_args}, false));
}

TEST_CASE("operators: a pack element name the registry refuses: a concrete graph VarIn over a free name",
          "[operators][hgraph#2251]")
{
    auto       &registry = TypeRegistry::instance();
    const Value int_a    = bundle_2251("a", Value{Int{1}});
    const auto  args     = [&] { return std::vector<WiringArg>{auto_const_arg(int_a), auto_const_arg(int_a)}; };

    constexpr fixed_string name{"hgraph2251VarInFree"};
    register_graph_overload<named_varin_2251_<name>, named_varin_2251_concrete<name>>();
    register_graph_overload<named_varin_2251_<name>, named_varin_2251_generic>();
    const auto call = resolve_auto_const("hgraph2251VarInFree", args());
    REQUIRE(call.impl != nullptr);
    CHECK(call.impl->label.find("named_varin_2251_concrete") != std::string::npos);
    CHECK(registry.named_tsb("hgraph2251VarInFree") == nullptr);
}

TEST_CASE("operators: sink operators return void and do not expose a null output port")
{
    register_overload<sink_, sink_any>();

    auto ex = run_graph<SinkGraph>(
        [](const GlobalStateView &gs) { set_replay_values<Int>(gs, "a", {1, 2, 3}); });
    static_cast<void>(ex);
}

TEST_CASE("operators: parameter shape distinguishes fixed and generic inputs")
{
    register_overload<route_shape_, route_shape_any>();
    register_overload<route_shape_, route_shape_labeled>();

    const auto shape = OperatorRegistry::instance().parameter_shape("route_shape");
    REQUIRE(shape.has_value());
    CHECK_FALSE(shape->variadic);
    REQUIRE(shape->parameters.size() == 3);

    const OperatorParameterShape &condition = shape->parameters[0];
    CHECK(condition.name == "condition");
    CHECK(condition.kind == ParamPattern::Kind::Input);
    CHECK_FALSE(condition.type_variable);
    CHECK(condition.fixed_ts == ts_type<TS<Bool>>());

    const OperatorParameterShape &ts = shape->parameters[1];
    CHECK(ts.name == "ts");
    CHECK(ts.kind == ParamPattern::Kind::Input);
    CHECK(ts.type_variable);
    CHECK(ts.fixed_ts == nullptr);

    const OperatorParameterShape &pulse = shape->parameters[2];
    CHECK(pulse.name == "pulse");
    CHECK(pulse.kind == ParamPattern::Kind::Input);
    CHECK_FALSE(pulse.type_variable);
    CHECK(pulse.fixed_ts == nullptr);
}

TEST_CASE("operators: overload signature inspection preserves the complete public call shape")
{
    register_overload<route_shape_, route_shape_any>();
    register_overload<route_shape_, route_shape_labeled>();

    const auto signatures = OperatorRegistry::instance().overload_signatures("route_shape");
    REQUIRE(signatures.size() == 2);

    const OperatorOverloadSignature &signature = signatures.front();
    CHECK_FALSE(signature.variadic);
    CHECK_FALSE(signature.has_kwargs);
    CHECK_FALSE(signature.has_output);
    CHECK_FALSE(signature.output_pattern.has_value());
    CHECK(signature.positional_params == signature.parameters.size());
    REQUIRE(signature.parameters.size() == 3);
    CHECK(signature.parameters[0].name == "condition");
    CHECK(signature.parameters[0].kind == ParamPattern::Kind::Input);
    CHECK(signature.parameters[0].type_pattern == "TS[bool]");
    CHECK_FALSE(signature.parameters[0].has_default);
    CHECK(signature.parameters[1].name == "ts");
    CHECK_FALSE(signature.parameters[1].type_pattern.empty());
    CHECK(signature.parameters[2].name == "pulse");
    CHECK(signature.parameters[2].type_pattern == "SIGNAL");

    const OperatorOverloadSignature &defaulted = signatures.back();
    REQUIRE(defaulted.parameters.size() == 4);
    CHECK(defaulted.parameters.back().name == "label");
    CHECK(defaulted.parameters.back().kind == ParamPattern::Kind::Scalar);
    CHECK(defaulted.parameters.back().type_pattern == "str");
    CHECK(defaulted.parameters.back().has_default);

    CHECK(OperatorRegistry::instance().overload_signatures("not_registered").empty());
}

TEST_CASE("operators: wired callable parameter inspection reports names and positions")
{
    stdlib::register_standard_operators();

    const auto parameters =
        OperatorRegistry::instance().wired_fn_parameters("zero");
    CHECK(parameters.names == std::vector<std::string>{"op"});
    // zero(tp, op), released hgraph's order (parity #818 item 2.1).
    CHECK(parameters.positions == std::vector<std::size_t>{1});
    CHECK(OperatorRegistry::instance()
              .wired_fn_parameters("not_registered")
              .names.empty());
    CHECK(OperatorRegistry::instance()
              .wired_fn_parameters("until_true")
              .names.empty());
    CHECK(OperatorRegistry::instance()
              .wired_fn_parameters("until_true")
              .positions.empty());
}

TEST_CASE("operators: fixed output inspection does not perform overload resolution")
{
    stdlib::register_standard_operators();
    register_overload<route_shape_, route_shape_any>();

    CHECK(OperatorRegistry::instance().fixed_output_schema("schedule") == ts_type<TS<Bool>>());
    CHECK(OperatorRegistry::instance().fixed_output_schema("mean") == nullptr);
    CHECK(OperatorRegistry::instance().fixed_output_schema("route_shape") == nullptr);
    CHECK(OperatorRegistry::instance().fixed_output_schema("not_registered") == nullptr);
}

TEST_CASE("operators: graph implementations can be registered as overloads")
{
    register_graph_overload<double_, double_graph>();

    CHECK_OUTPUT(eval_node<double_>(values<Int>(1, 2, 3)), values<Int>(2, 4, 6));
}

TEST_CASE("operators: graph implementations preserve a concrete schema through "
          "a window wildcard") {
    stdlib::register_standard_operators();
    register_graph_overload<any_window_mean_, any_window_mean_graph>();

    Wiring wiring;
    auto   window = wire<stdlib::replay_impl, TSW<Float, 3, 1>>(wiring, std::string{"window"});
    auto   result = wire<any_window_mean_>(wiring, window);

    CHECK(result.erased().schema == schema_descriptor<TS<Float>>::ts_meta());
    CHECK_NOTHROW(std::move(wiring).finish());
}

TEST_CASE("operators: SIGNAL node overloads accept any time-series input")
{
    register_overload<count_signal_, count_signal_node>();

    CHECK_OUTPUT(eval_node<count_signal_>(values<Int>(1, none, 2)), values<Int>(1, none, 2));
}

TEST_CASE("operators: SIGNAL graph overloads accept any time-series input")
{
    register_graph_overload<count_signal_graph_, count_signal_graph>();

    CHECK_OUTPUT(eval_node<count_signal_graph_>(values<Int>(1, none, 2)), values<Int>(1, none, 2));
}

TEST_CASE("operators: requires_ can inspect named scalar arguments")
{
    register_overload<choose_, choose_lhs>();
    register_overload<choose_, choose_rhs>();

    // The "side" scalar selects the rhs implementation via its requires_ predicate.
    CHECK_OUTPUT(eval_node<choose_>(values<Int>(1, 2, 3), values<Int>(10, 20, 30), Str{"rhs"}),
                 values<Int>(10, 20, 30));
}

TEST_CASE("operators: repeated generic variables rank ahead of independent variables")
{
    register_overload<rank_, rank_independent>();
    register_overload<rank_, rank_aligned>();

    std::array<WiringArg, 2> args{ts_arg(ts_type<TS<Int>>()), ts_arg(ts_type<TS<Int>>())};
    auto [impl, map, call_args, call_kwargs] = OperatorRegistry::instance().resolve("rank", std::span<const WiringArg>{args});
    REQUIRE(impl != nullptr);
    CHECK(impl->label.find("rank_aligned") != std::string::npos);
}

TEST_CASE("operators: exact fixed graph overload ranks ahead of a variadic fallback")
{
    register_graph_overload<variadic_rank_, variadic_rank_fallback>();
    register_graph_overload<variadic_rank_, variadic_rank_fixed>();

    std::array<WiringArg, 3> args{ts_arg(ts_type<TS<Int>>()),
                                  ts_arg(ts_type<TS<Int>>()),
                                  ts_arg(ts_type<TS<Int>>())};
    auto [impl, map, call_args, call_kwargs] = OperatorRegistry::instance().resolve("variadic_rank", std::span<const WiringArg>{args});
    REQUIRE(impl != nullptr);
    CHECK(impl->label.find("variadic_rank_fixed") != std::string::npos);
}

TEST_CASE("operators: graph variadic packs enforce cardinality before matching") {
    register_graph_overload<variadic_rank_, variadic_rank_fallback, OperatorPackCardinality{2, 2}>();

    std::array<WiringArg, 3> accepted{ts_arg(ts_type<TS<Int>>()), ts_arg(ts_type<TS<Int>>()), ts_arg(ts_type<TS<Int>>())};
    CHECK(OperatorRegistry::instance().resolve("variadic_rank", std::span<const WiringArg>{accepted}).impl != nullptr);

    std::array<WiringArg, 2> rejected{ts_arg(ts_type<TS<Int>>()), ts_arg(ts_type<TS<Int>>())};
    REQUIRE_THROWS_AS(OperatorRegistry::instance().resolve("variadic_rank", std::span<const WiringArg>{rejected}),
                      OperatorResolutionError);
}

TEST_CASE("operators: packed VarIn tails prefer variadic overloads over converted TSL overloads")
{
    register_graph_overload<packed_varin_prefer_, packed_varin_prefer_tsl>();
    register_graph_overload<packed_varin_prefer_, packed_varin_prefer_variadic>();

    const TSValueTypeMetaData *element = ts_type<TS<Int>>();
    std::vector<WiringPortRef> children{
        WiringPortRef::null_source(element),
        WiringPortRef::null_source(element),
    };

    WiringArg packed;
    packed.kind               = WiringArg::Kind::TimeSeries;
    packed.from_variadic_tail = true;
    const auto *schema = TypeRegistry::instance().tsl(element, children.size());
    packed.port = WiringPortRef::structural_source(schema, std::move(children));

    std::array<WiringArg, 1> args{std::move(packed)};
    auto [impl, map, call_args, call_kwargs] =
        OperatorRegistry::instance().resolve("packed_varin_prefer", std::span<const WiringArg>{args});
    REQUIRE(impl != nullptr);
    CHECK(impl->label.find("packed_varin_prefer_variadic") != std::string::npos);
    CHECK(call_args.size() == 2);
}

TEST_CASE("operators: scalar variable constraints reject unsupported scalar types")
{
    register_overload<constrained_, constrained_int>();

    std::array<WiringArg, 1> int_args{ts_arg(ts_type<TS<Int>>())};
    auto [impl, map, call_args, call_kwargs] = OperatorRegistry::instance().resolve("constrained", std::span<const WiringArg>{int_args});
    CHECK(impl != nullptr);
    CHECK(map.find_scalar("T") == scalar_type<Int>());

    std::array<WiringArg, 1> float_args{ts_arg(ts_type<TS<Float>>())};
    REQUIRE_THROWS_AS(OperatorRegistry::instance().resolve("constrained", std::span<const WiringArg>{float_args}),
                      OperatorResolutionError);

    ResolutionMap late_constraint;
    REQUIRE(ts_pattern_match(to_pattern<TS<ScalarVar<"T">>>(), ts_type<TS<Float>>(), late_constraint));
    CHECK_FALSE(ts_pattern_match(to_pattern<TS<ScalarVar<"T", Int>>>(), ts_type<TS<Float>>(), late_constraint));
}

TEST_CASE("operators: a constrained array size refuses other sizes (hgraph#2287)")
{
    auto       &registry = TypeRegistry::instance();
    const auto *number   = scalar_type<Float>();
    const auto  array    = [&](std::size_t size) { return registry.ts(registry.array(number, size)); };

    register_overload<sized_array_, sized_array_impl>();
    std::array<WiringArg, 1> three{ts_arg(array(3))};
    CHECK_NOTHROW(OperatorRegistry::instance().resolve("sized_array", std::span<const WiringArg>{three}));
    std::array<WiringArg, 1> five{ts_arg(array(5))};
    CHECK_THROWS_AS(OperatorRegistry::instance().resolve("sized_array", std::span<const WiringArg>{five}),
                    OperatorResolutionError);

    using Sized = TS<ArrayOf<Float, SIZE<"N", 2, 3>>>;
    // The static unifier and the runtime matcher agree, also when the size
    // was bound before (WIR-11).
    ResolutionMap statically;
    CHECK_NOTHROW(ts_unifier<Sized>::unify(array(3), statically));
    CHECK_THROWS(ts_unifier<Sized>::unify(array(5), statically));
    ResolutionMap bound;
    bound.bind_size("N", 5);
    CHECK_FALSE(ts_pattern_match(to_pattern<Sized>(), array(5), bound));

    // Renaming the size variable keeps its constraints.
    const TypePattern renamed = substitute_size_patterns(to_pattern<Sized>(), {{"N", DimensionPattern::var("M")}});
    ResolutionMap     renamed_map;
    CHECK_FALSE(ts_pattern_match(renamed, array(5), renamed_map));
    REQUIRE(ts_pattern_match(renamed, array(2), renamed_map));
    CHECK(renamed_map.find_size("M") == 2);

    // Coverage: only sizes held within the constraints.
    CHECK(ts_pattern_covers(to_pattern<Sized>(), to_pattern<TS<ArrayOf<Float, SIZE<"M", 2>>>>()));
    CHECK(ts_pattern_covers(to_pattern<TS<ArrayOf<Float, SIZE<"M">>>>(), to_pattern<Sized>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<Sized>(), to_pattern<TS<ArrayOf<Float, SIZE<"M">>>>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<Sized>(), to_pattern<TS<ArrayOf<Float, SIZE<"M", 2, 5>>>>()));
    CHECK(ts_pattern_covers(to_pattern<TS<ArrayOf<ScalarVar<"T">, SIZE<"N", 2, 3>>>>(),
                            to_pattern<TS<ArrayOf<ScalarVar<"U">, 3>>>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<TS<ArrayOf<ScalarVar<"T">, SIZE<"N", 2, 3>>>>(),
                                  to_pattern<TS<ArrayOf<ScalarVar<"U">, 5>>>()));
}

TEST_CASE("operators: a constrained TSB schema variable refuses other bundles (hgraph#2287)")
{
    stdlib::register_standard_operators();
    register_overload<constrained_pack_, constrained_pack_impl>();
    const auto resolves = [](const TSValueTypeMetaData *schema) {
        std::array<WiringArg, 1> args{ts_arg(schema)};
        (void)OperatorRegistry::instance().resolve("constrained_pack", std::span<const WiringArg>{args});
    };
    CHECK_NOTHROW(resolves(ts_type<AllowedPack>()));
    CHECK_NOTHROW(resolves(ts_type<RefPack>()));  // an input is compared through its references
    CHECK_THROWS_AS(resolves(ts_type<OtherPack>()), OperatorResolutionError);

    // wire<X> agrees.
    Wiring wiring;
    auto   allowed = wire<stdlib::replay_impl, AllowedPack>(wiring, std::string{"allowed"});
    CHECK_NOTHROW(wire<constrained_pack_impl>(wiring, allowed));
    auto refs = wire<stdlib::replay_impl, RefPack>(wiring, std::string{"refs"});
    CHECK_NOTHROW(wire<constrained_pack_impl>(wiring, refs));
    auto other = wire<stdlib::replay_impl, OtherPack>(wiring, std::string{"other"});
    CHECK_THROWS(wire<constrained_pack_impl>(wiring, other));

    // Both spellings of the variable, bound before, and as a requested output.
    using Pack  = UnNamedTSB<TsVar<"P", AllowedPack>>;
    using Named = TSB<"ConstrainedPack", TsVar<"P", AllowedPack>>;
    const auto agree = []<typename S>(std::type_identity<S>, const TSValueTypeMetaData *schema, bool input, bool output) {
        ResolutionMap in_runtime, in_static, out_runtime, out_static;
        CHECK(input_ts_pattern_match(to_pattern<S>(), schema, in_runtime) == input);
        CHECK(output_ts_pattern_match(to_pattern<S>(), schema, out_runtime) == output);
        if (input) { CHECK_NOTHROW(ts_unifier<S>::unify(schema, in_static)); }
        else { CHECK_THROWS(ts_unifier<S>::unify(schema, in_static)); }
        if (output) { CHECK_NOTHROW(ts_output_unifier<S>::unify(schema, out_static)); }
        else { CHECK_THROWS(ts_output_unifier<S>::unify(schema, out_static)); }
        ResolutionMap bound_runtime, bound_static;
        bound_runtime.bind_ts("P", schema);
        bound_static.bind_ts("P", schema);
        CHECK(input_ts_pattern_match(to_pattern<S>(), schema, bound_runtime) == input);
        CHECK(output_ts_pattern_match(to_pattern<S>(), schema, bound_runtime) == output);
        if (input) { CHECK_NOTHROW(ts_unifier<S>::unify(schema, bound_static)); }
        else { CHECK_THROWS(ts_unifier<S>::unify(schema, bound_static)); }
    };
    agree(std::type_identity<Pack>{}, ts_type<AllowedPack>(), true, true);
    agree(std::type_identity<Pack>{}, ts_type<OtherPack>(), false, false);
    agree(std::type_identity<Named>{}, ts_type<AllowedPack>(), true, true);
    agree(std::type_identity<Named>{}, ts_type<OtherPack>(), false, false);
    // A requested output states its references, so they count there.
    agree(std::type_identity<Pack>{}, ts_type<RefPack>(), true, false);

    // Coverage: only another variable held within the constraints.
    CHECK(ts_pattern_covers(to_pattern<Pack>(), to_pattern<UnNamedTSB<TsVar<"Q", AllowedPack>>>()));
    CHECK(ts_pattern_covers(to_pattern<UnNamedTSB<TsVar<"Q">>>(), to_pattern<Pack>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<Pack>(), to_pattern<UnNamedTSB<TsVar<"Q">>>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<Pack>(), to_pattern<UnNamedTSB<TsVar<"Q", OtherPack>>>()));
}

TEST_CASE("operators: constrained scalar inputs promote subclasses to their matching constraint")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    REQUIRE(integer != nullptr);
    const auto *base = registry.bundle(
        "tests.constraint", "Base", {{"id", integer}}, {}, true);
    const auto *derived = registry.bundle(
        "tests.constraint", "Derived", {{"id", integer}, {"rank", integer}}, {base});
    const auto *alternative = registry.bundle(
        "tests.constraint", "Alternative", {{"id", integer}});

    const TypePattern pattern = TypePattern::ts(
        ScalarPattern::var("T", {base, alternative}));
    ResolutionMap resolution;

    REQUIRE(input_ts_pattern_match(pattern, registry.ts(derived), resolution));
    CHECK(resolution.find_scalar("T") == base);
    CHECK(ts_pattern_resolve(pattern, resolution) == registry.ts(base));
}

TEST_CASE("operators: TypePattern matches generic TSW and TSB structures")
{
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    {
        const TypePattern pattern = to_pattern<TSW<ScalarVar<"T">, 3, 1>>();
        ResolutionMap map;
        REQUIRE(ts_pattern_match(pattern, ts_type<TSW<Int, 3, 1>>(), map));
        CHECK(map.find_scalar("T") == scalar_type<Int>());
        ResolutionMap other;
        CHECK_FALSE(ts_pattern_match(pattern, ts_type<TSW<Int, 4, 1>>(), other));
    }

    {
        const auto *duration_window =
            TypeRegistry::instance().tsw_duration(scalar_type<Int>(), TimeDelta{10}, TimeDelta{2});
        const TypePattern any_window = to_pattern<TSWAny<ScalarVar<"T">>>();

        ResolutionMap tick_map;
        REQUIRE(ts_pattern_match(any_window, ts_type<TSW<Int, 3, 1>>(), tick_map));
        CHECK(tick_map.find_scalar("T") == scalar_type<Int>());

        ResolutionMap duration_map;
        REQUIRE(ts_pattern_match(any_window, duration_window, duration_map));
        CHECK(duration_map.find_scalar("T") == scalar_type<Int>());
        CHECK(ts_pattern_resolve(any_window, duration_map) == nullptr);
        CHECK(ts_pattern_to_string(any_window) == "TSW[~T, *]");

        ResolutionMap concrete_window;
        CHECK_FALSE(ts_pattern_match(to_pattern<TSW<ScalarVar<"T">, 3, 1>>(), duration_window, concrete_window));
    }

    {
        using GenericBundle = UnNamedTSB<Field<"x", TS<ScalarVar<"T">>>,
                                         Field<"w", TSW<ScalarVar<"T">, 3, 1>>>;
        using ConcreteBundle = UnNamedTSB<Field<"x", TS<Int>>, Field<"w", TSW<Int, 3, 1>>>;
        const TypePattern pattern = to_pattern<GenericBundle>();
        ResolutionMap map;
        REQUIRE(ts_pattern_match(pattern, ts_type<ConcreteBundle>(), map));
        CHECK(map.find_scalar("T") == scalar_type<Int>());

        const TypePattern renamed = substitute_scalar_patterns(
            pattern,
            {{"T", ScalarPattern::var("U")}});
        ResolutionMap renamed_map;
        REQUIRE(ts_pattern_match(renamed, ts_type<ConcreteBundle>(), renamed_map));
        CHECK(renamed_map.find_scalar("T") == nullptr);
        CHECK(renamed_map.find_scalar("U") == scalar_type<Int>());

        const TypePattern specialized = substitute_scalar_patterns(
            pattern,
            {{"T", ScalarPattern::concrete(scalar_type<Int>())}});
        CHECK(ts_pattern_resolve(specialized, ResolutionMap{}) == ts_type<ConcreteBundle>());
    }

    {
        // A partly specialised schema: the time-series argument is replaced
        // while the key variable stays open.
        const TypePattern open = to_pattern<TSD<ScalarVar<"K">, TsVar<"V">>>();
        const TypePattern partly = substitute_ts_patterns(open, {{"V", to_pattern<TS<Int>>()}});
        CHECK(ts_pattern_to_string(partly) == "TSD[~K, TS[int]]");
        ResolutionMap match;
        CHECK(ts_pattern_match(partly, ts_type<TSD<Str, TS<Int>>>(), match));
        ResolutionMap mismatch;
        CHECK_FALSE(ts_pattern_match(partly, ts_type<TSD<Str, TS<Str>>>(), mismatch));

        // A bundle schema variable is replaced in the same way.
        const TypePattern schema = substitute_ts_patterns(TypePattern::tsb_var("S"), {{"S", to_pattern<TS<Int>>()}});
        CHECK(ts_pattern_to_string(schema) == "TS[int]");
    }
}

TEST_CASE("operators: generic Bundle patterns retain nominal origin and bind arguments")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *text = registry.value_type("str");
    REQUIRE(integer != nullptr);
    REQUIRE(text != nullptr);

    const auto *integer_box = registry.bundle(
        "tests.pattern", "Box[int]", {{"value", integer}}, {}, false, "__type__", {integer});
    const auto *text_box = registry.bundle(
        "tests.pattern", "Box[str]", {{"value", text}}, {}, false, "__type__", {text});
    const auto *integer_other = registry.bundle(
        "tests.pattern", "Other[int]", {{"value", integer}}, {}, false, "__type__", {integer});

    const ScalarPattern pattern = ScalarPattern::bundle_generic(
        "__box", "tests.pattern::Box", {ScalarPattern::var("T")});
    ResolutionMap integer_map;
    REQUIRE(scalar_pattern_match(pattern, integer_box, integer_map));
    CHECK(integer_map.find_scalar("T") == integer);
    CHECK(scalar_pattern_resolve(pattern, integer_map) == integer_box);

    ResolutionMap text_map;
    REQUIRE(scalar_pattern_match(pattern, text_box, text_map));
    CHECK(text_map.find_scalar("T") == text);

    ResolutionMap other_map;
    CHECK_FALSE(scalar_pattern_match(pattern, integer_other, other_map));
    CHECK(scalar_pattern_to_string(pattern) == "tests.pattern::Box[~T]");

    const auto *request = registry.bundle(
        "tests.pattern", "Request", {{"url", text}}, {}, true);
    const auto *create = registry.bundle(
        "tests.pattern", "Create", {{"url", text}, {"value", integer}}, {request});
    stdlib::register_conversion_operators();
    std::array<WiringArg, 1> args{ts_arg(registry.ts(create))};
    const auto resolved = OperatorRegistry::instance().resolve(
        "convert", std::span<const WiringArg>{args}, true, registry.ts(request));
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label.find("convert_bundle_upcast") != std::string::npos);

    Wiring wiring{WiringKind::SubGraph};
    const auto source = WiringPortRef::boundary_source(0, {}, registry.ts(create));
    const auto adapted = graph_wiring_detail::adapt_source_for_input(
        wiring, registry.ts(request), source);
    CHECK(adapted.schema == registry.ts(request));
    CHECK(adapted.is_peered_source());
}

TEST_CASE("operators: generic nominal TSB patterns retain their Bundle origin")
{
    using GenericBox = NominalBundle<"tests.pattern", "Box", false, BundleParents<>, BundleArguments<ScalarVar<"T">>,
                                     Field<"value", ScalarVar<"T">>>;
    using IntegerBox =
        NominalBundle<"tests.pattern", "Box", false, BundleParents<>, BundleArguments<Int>, Field<"value", Int>>;
    using IntegerOther =
        NominalBundle<"tests.pattern", "Other", false, BundleParents<>, BundleArguments<Int>, Field<"value", Int>>;
    using GenericBoxTS = NominalTSB<GenericBox, Field<"value", TS<ScalarVar<"T">>>>;
    using IntegerBoxTS = NominalTSB<IntegerBox, Field<"value", TS<Int>>>;
    using IntegerOtherTS = NominalTSB<IntegerOther, Field<"value", TS<Int>>>;

    const TypePattern pattern = to_pattern<GenericBoxTS>();
    ResolutionMap map;
    REQUIRE(input_ts_pattern_match(pattern, ts_type<IntegerBoxTS>(), map));
    CHECK(map.find_scalar("T") == scalar_type<Int>());
    CHECK(ts_pattern_resolve(pattern, map) == ts_type<IntegerBoxTS>());
    CHECK(ts_pattern_to_string(pattern).find("tests.pattern::Box[~T]") != std::string::npos);

    ResolutionMap other_map;
    CHECK_FALSE(input_ts_pattern_match(pattern, ts_type<IntegerOtherTS>(), other_map));
}

TEST_CASE("operators: convert resolves a derived tuple against a base TSS output")
{
    auto &registry = TypeRegistry::instance();
    const auto *text = registry.value_type("str");
    REQUIRE(text != nullptr);

    const auto *instrument = registry.bundle(
        "tests.operator.tuple_to_tss", "Instrument", {{"symbol", text}}, {}, true);
    const auto *future = registry.bundle(
        "tests.operator.tuple_to_tss", "Future",
        {{"symbol", text}, {"expiry", scalar_type<Int>()}}, {instrument});
    const auto *future_tuple = registry.list(future, 0, true);
    const auto *instrument_tuple = registry.list(instrument, 0, true);

    REQUIRE(registry.value_is_a(future_tuple, instrument_tuple));
    stdlib::register_conversion_operators();

    std::array<WiringArg, 1> args{ts_arg(registry.ts(future_tuple))};
    const auto resolved = OperatorRegistry::instance().resolve(
        "convert", std::span<const WiringArg>{args}, true, registry.tss(instrument));
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label.find("convert_tuple_to_tss") != std::string::npos);
    CHECK(resolved.map.find_scalar("K") == instrument);

    Wiring wiring{WiringKind::SubGraph};
    args[0].port = WiringPortRef::boundary_source(0, {}, registry.ts(future_tuple));
    const auto converted = wire_operator(
        wiring, "convert", std::span<const WiringArg>{args}, true, registry.tss(instrument));
    REQUIRE(converted.has_output);
    CHECK(converted.output.erased().schema == registry.tss(instrument));
}

TEST_CASE("operators: typed Series and Frame patterns preserve their scalar structure")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_type<Int>();
    const auto *text = scalar_type<Str>();
    const auto *row = registry.bundle("tests.pattern", "Row", {{"value", integer}});

    const ScalarPattern series_pattern = to_scalar_pattern<SeriesOf<ScalarVar<"T">>>();
    ResolutionMap series_map;
    REQUIRE(scalar_pattern_match(series_pattern, registry.series(integer), series_map));
    CHECK(series_map.find_scalar("T") == integer);
    CHECK(scalar_pattern_resolve(series_pattern, series_map) == registry.series(integer));
    CHECK_FALSE(scalar_pattern_match(series_pattern, registry.frame(row), series_map));
    CHECK(scalar_pattern_to_string(series_pattern) == "Series[~T]");

    const ScalarPattern frame_pattern = to_scalar_pattern<FrameOf<ScalarVar<"S">>>();
    ResolutionMap frame_map;
    REQUIRE(scalar_pattern_match(frame_pattern, registry.frame(row), frame_map));
    CHECK(frame_map.find_scalar("S") == row);
    CHECK(scalar_pattern_resolve(frame_pattern, frame_map) == registry.frame(row));
    CHECK_FALSE(scalar_pattern_match(frame_pattern, registry.series(text), frame_map));
    CHECK(scalar_pattern_to_string(frame_pattern) == "Frame[~S]");

    CHECK(scalar_type<SeriesOf<Int>>() == registry.series(integer));
    CHECK(scalar_type<FrameOf<Bundle<"tests.pattern::Row", Field<"value", Int>>>>() ==
          registry.frame(registry.bundle("tests.pattern::Row", {{"value", integer}})));

    const auto *metadata = registry.bundle("tests.pattern::Metadata", {{"version", integer}});
    const ScalarPattern metadata_frame_pattern =
        to_scalar_pattern<FrameOf<ScalarVar<"ROWS">, ScalarVar<"META">>>();
    ResolutionMap metadata_frame_map;
    const auto *typed_frame = registry.frame(row, metadata);
    REQUIRE(scalar_pattern_match(metadata_frame_pattern, typed_frame, metadata_frame_map));
    CHECK(metadata_frame_map.find_scalar("ROWS") == row);
    CHECK(metadata_frame_map.find_scalar("META") == metadata);
    CHECK(scalar_pattern_resolve(metadata_frame_pattern, metadata_frame_map) == typed_frame);
    CHECK(scalar_pattern_to_string(metadata_frame_pattern) == "Frame[~ROWS, ~META]");
    CHECK_FALSE(scalar_pattern_match(frame_pattern, typed_frame, frame_map));
    CHECK_THROWS_AS(registry.frame(row, integer), std::invalid_argument);
}

TEST_CASE("operators: shaped Array patterns resolve element and dimension variables")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_type<Int>();
    const auto *matrix = registry.array(integer, std::vector<std::size_t>{3, 2});

    const ScalarPattern pattern =
        to_scalar_pattern<ArrayOf<ScalarVar<"T">, SIZE<"ROWS">, 2>>();
    ResolutionMap resolution;
    REQUIRE(scalar_pattern_match(pattern, matrix, resolution));
    CHECK(resolution.find_scalar("T") == integer);
    CHECK(resolution.find_size("ROWS") == 3);
    CHECK(scalar_pattern_resolve(pattern, resolution) == matrix);
    CHECK(scalar_pattern_to_string(pattern) == "Array[~T, ~ROWS, 2]");

    ResolutionMap mismatch;
    CHECK_FALSE(scalar_pattern_match(
        pattern, registry.array(integer, std::vector<std::size_t>{3, 4}), mismatch));
}

TEST_CASE("operators: shaped dimensions can be specialized before resolution")
{
    const TypePattern pattern = TypePattern::ts(ScalarPattern::array(
        ScalarPattern::var("T"), {DimensionPattern::var("N")}));
    const TypePattern specialized = substitute_size_patterns(
        pattern, {{"N", DimensionPattern::fixed(4)}});
    ResolutionMap resolution;
    resolution.bind_scalar("T", scalar_descriptor<Int>::value_meta());
    CHECK(ts_pattern_resolve(specialized, resolution) ==
          TypeRegistry::instance().ts(
              TypeRegistry::instance().array(scalar_descriptor<Int>::value_meta(), 4)));
}

TEST_CASE("operators: typed Frame generics are first-class C++ overloads")
{
    auto &registry = TypeRegistry::instance();
    const auto *row = registry.bundle("tests.pattern", "FrameRow", {{"value", scalar_type<Int>()}});
    const auto *frame_ts = registry.ts(registry.frame(row));

    register_overload<frame_identity_, frame_identity_impl>();
    std::array<WiringArg, 1> args{ts_arg(frame_ts)};
    auto resolved = OperatorRegistry::instance().resolve(
        "frame_identity", std::span<const WiringArg>{args});

    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.map.find_scalar("S") == row);
    CHECK(ts_pattern_resolve(resolved.impl->output, resolved.map) == frame_ts);
}

TEST_CASE("operators: composition candidates may resolve output-only variables")
{
    OperatorImpl composed;
    composed.name = "composition_resolves_output";
    composed.label = "composed";
    composed.has_output = true;
    composed.output = TypePattern::ts(ScalarPattern::var("R"));
    composed.compose_resolves_output = true;
    OperatorRegistry::instance().register_overload(std::move(composed));

    const auto resolved = OperatorRegistry::instance().resolve(
        "composition_resolves_output", std::span<const WiringArg>{}, true);
    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.map.find_scalar("R") == nullptr);

    OperatorImpl strict;
    strict.name = "node_requires_resolved_output";
    strict.label = "strict";
    strict.has_output = true;
    strict.output = TypePattern::ts(ScalarPattern::var("R"));
    OperatorRegistry::instance().register_overload(std::move(strict));

    REQUIRE_THROWS_AS(
        OperatorRegistry::instance().resolve(
            "node_requires_resolved_output", std::span<const WiringArg>{}, true),
        OperatorResolutionError);
}

TEST_CASE("operators: argument normalizers mutate only their candidate call")
{
    const auto *integer = scalar_descriptor<Int>::value_meta();
    const auto *string = scalar_descriptor<Str>::value_meta();

    OperatorImpl fallback;
    fallback.name = "candidate_argument_normalizer";
    fallback.label = "original string";
    fallback.params.push_back(ParamPattern{
        .kind = ParamPattern::Kind::Scalar,
        .name = "value",
        .scalar = ScalarPattern::concrete(string),
    });
    fallback.rank = 10;
    bool fallback_saw_string = false;
    fallback.requires_predicate = [&](const ResolutionMap &, OperatorCallContext context) {
        fallback_saw_string = context.scalar_as<Str>("value") != nullptr;
        return true;
    };
    OperatorRegistry::instance().register_overload(std::move(fallback));

    OperatorImpl normalized;
    normalized.name = "candidate_argument_normalizer";
    normalized.label = "normalized integer";
    normalized.params.push_back(ParamPattern{
        .kind = ParamPattern::Kind::Scalar,
        .name = "value",
        .scalar = ScalarPattern::concrete(integer),
    });
    normalized.argument_normalizer = [](std::span<WiringArg> args) {
        args[0].scalar_value = Value{Int{7}};
        args[0].scalar_meta = args[0].scalar_value.schema();
    };
    OperatorRegistry::instance().register_overload(std::move(normalized));

    std::array<WiringArg, 1> args{};
    args[0].kind = WiringArg::Kind::Scalar;
    args[0].scalar_value = Value{Str{"input"}};
    args[0].scalar_meta = args[0].scalar_value.schema();
    const auto resolved = OperatorRegistry::instance().resolve(
        "candidate_argument_normalizer", std::span<const WiringArg>{args}, false);

    REQUIRE(resolved.impl != nullptr);
    CHECK(resolved.impl->label == "normalized integer");
    CHECK(fallback_saw_string);
    REQUIRE(resolved.args[0].scalar_value.try_as<Int>() != nullptr);
    CHECK(*resolved.args[0].scalar_value.try_as<Int>() == 7);
    CHECK(args[0].scalar_value.try_as<Str>() != nullptr);
}

TEST_CASE("operators: explicit output schemas participate in operator resolution")
{
    // zero_int composes const_, so the conversion family supplies both.
    stdlib::register_conversion_operators();

    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Int>>(arg<"op">(fn<stdlib::add_>()))), values<Int>(0));
    // A positional operation passes over the defaulted type argument onto op
    // (RFC 0033 call normalisation, amended 2026-09-24).
    CHECK_OUTPUT((eval_node<stdlib::zero_, TS<Int>>(fn<stdlib::add_>())), values<Int>(0));
}

TEST_CASE("operators: caller-supplied type bindings seed resolution")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *text = registry.value_type("str");

    OperatorImpl impl;
    impl.name = "explicit_type_binding";
    impl.label = "explicit_type_binding";
    impl.params.push_back(ParamPattern{
        .kind = ParamPattern::Kind::Input,
        .name = "value",
        .ts = to_pattern<TS<ScalarVar<"IN">>>(),
    });
    impl.has_output = true;
    impl.output = to_pattern<TS<ScalarVar<"OUT">>>();
    impl.rank = operator_dispatch_detail::operator_rank(impl.params);
    OperatorRegistry::instance().register_overload(std::move(impl));

    ResolutionMap initial;
    initial.bind_scalar("OUT", text);
    std::array<WiringArg, 1> args{ts_arg(registry.ts(integer))};
    const auto resolved = OperatorRegistry::instance().resolve(
        "explicit_type_binding", std::span<const WiringArg>{args}, true,
        nullptr, {}, {}, nullptr, &initial);

    CHECK(resolved.map.find_scalar("IN") == integer);
    CHECK(resolved.map.find_scalar("OUT") == text);
    CHECK(ts_pattern_resolve(resolved.impl->output, resolved.map) == registry.ts(text));
}

TEST_CASE("operators: explicit collection output schema drives scalar auto-const matching")
{
    register_overload<echo_, stdlib::pass_through_node>();

    auto ex = run_graph<EchoSetGraph>([](const GlobalStateView &) {});
    const auto out = get_recorded_deltas(ex.view().graph().global_state(), "out");
    REQUIRE(out.size() == 1);
    REQUIRE(out[0].has_value());
    CHECK(out[0]->equals(set_delta<Int>({1, 2}, {})));
}

TEST_CASE("operators: a bound schema projection does not require an inverse")
{
    const auto *integer = scalar_type<Int>();
    const auto *shape = ts_type<TS<Int>>();
    ScalarPattern pattern;
    pattern.kind = ScalarPattern::Kind::SchemaProjection;
    pattern.projected = std::make_shared<const TypePattern>(to_pattern<TsVar<"ProjectionSource">>());
    pattern.project_source = [](const ValueTypeMetaData *) -> const TSValueTypeMetaData * { return nullptr; };
    pattern.project_value = [](const TSValueTypeMetaData *source) { return source->value_schema; };
    ResolutionMap unresolved;
    CHECK_FALSE(scalar_pattern_match(pattern, integer, unresolved));
    ResolutionMap known;
    REQUIRE(output_ts_pattern_match(*pattern.projected, shape, known));
    CHECK(scalar_pattern_match(pattern, integer, known));
    CHECK_FALSE(scalar_pattern_match(pattern, scalar_type<Str>(), known));
}

namespace
{
    // A generic nominal bundle of the empty namespace, given a NAMED port of
    // one instantiation: its registry name is ``Local2286[int]``.
    template <typename A>
    using Local2286 =
        NominalBundle<"", "Local2286", false, BundleParents<>, BundleArguments<A>, Field<"a", A>>;
    template <typename A>
    using Local2286TS = NominalTSB<Local2286<A>, Field<"a", TS<A>>>;

    struct start_2286
    {
        static constexpr auto name              = "start_2286";
        static constexpr bool schedule_on_start = true;
        static void           eval(Out<TS<Int>>) {}
    };
    template <typename S>
    struct source_2286
    {
        static constexpr auto name = "source_2286";
        static void           eval(In<"start", TS<Int>>, Out<S>) {}
    };
    template <typename S>
    struct narrow_2286
    {
        static constexpr auto name = "narrow_2286";
        static void           eval(In<"v", S>, Out<TS<ScalarVar<"T">>>) {}
    };
    struct wide_2286
    {
        static constexpr auto name = "wide_2286";
        static void           eval(In<"v", TsVar<"S">>, Out<TS<Str>>) {}
    };
    template <fixed_string Name>
    struct op_2286 : Operator<Name, In<"v", TsVar<"S">>, Out<TsVar<"O">>>
    {
    };

    template <typename X, typename S>
    const TSValueTypeMetaData *wired_schema_2286()
    {
        Wiring w;
        auto   source = wire<source_2286<S>>(w, wire<start_2286>(w));
        return wire<X>(w, Port<void>{w, source.erased()}).erased().schema;
    }

    template <fixed_string Name, typename Pattern, typename Concrete>
    void check_2286()
    {
        CHECK(wired_schema_2286<narrow_2286<Pattern>, Concrete>() == ts_type<TS<Int>>());
        register_overload<op_2286<Name>, narrow_2286<Pattern>>();
        CHECK(wired_schema_2286<op_2286<Name>, Concrete>() == ts_type<TS<Int>>());
        register_overload<op_2286<Name>, wide_2286>();
        CHECK(wired_schema_2286<op_2286<Name>, Concrete>() == ts_type<TS<Int>>());
    }
}  // namespace

TEST_CASE("operators: a generic nominal bundle in the empty namespace matches a named port", "[operators][hgraph#2286]")
{
    check_2286<"hgraph2286_ts", TS<Local2286<ScalarVar<"T">>>, TS<Local2286<Int>>>();
    check_2286<"hgraph2286_tsb", Local2286TS<ScalarVar<"T">>, Local2286TS<Int>>();
}
