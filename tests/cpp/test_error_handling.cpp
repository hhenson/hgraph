#include <catch2/catch_test_macros.hpp>

#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/mock_runtime.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/node_error.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>

#include <array>
#include <stdexcept>
#include <string>
#include <typeindex>

using namespace std::string_literals;

namespace
{
    using namespace hgraph;

    // A compute node that throws when its input is negative; otherwise doubles.
    struct ThrowOnNegative
    {
        static constexpr auto name = "throw_on_negative";
        static void           eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (x.value() < 0) { throw std::runtime_error("negative input"); }
            out.set(x.value() * 2);
        }
    };

    // Sub-graph form of the above (for try_except over a graph).
    struct DoublerOrThrowG
    {
        static constexpr auto name = "doubler_or_throw_g";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> x) { return wire<ThrowOnNegative>(w, x); }
    };

    struct ThrowUnknownOnNegative
    {
        static constexpr auto name = "throw_unknown_on_negative";
        static void           eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (x.value() < 0) { throw 7; }
            out.set(x.value() * 3);
        }
    };

    struct TriplerOrUnknownG
    {
        static constexpr auto name = "tripler_or_unknown_g";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> x) { return wire<ThrowUnknownOnNegative>(w, x); }
    };

    // A sink node that throws when its input is negative (no output).
    struct SinkOrThrow
    {
        static constexpr auto name = "sink_or_throw";
        static void           eval(In<"x", TS<Int>> x)
        {
            if (x.value() < 0) { throw std::runtime_error("sink negative"); }
        }
    };

    struct SinkOrThrowG
    {
        static constexpr auto name = "sink_or_throw_g";
        static void           compose(Wiring &w, Port<TS<Int>> x) { wire<SinkOrThrow>(w, x); }
    };

    struct PauseOnceTag
    {
    };

    bool pause_once_evaluate_impl(const void *, const NodeView &view, DateTime evaluation_time)
    {
        const Int count = view.state().checked_as<Int>();
        if (count == Int{0})
        {
            view.replace_state(Value{Int{1}});
            return false;
        }

        auto root = view.input(evaluation_time);
        auto bundle = root.as_bundle();
        auto input = bundle[0];
        testing::set_output_value(view, evaluation_time, input.value().checked_as<Int>() * Int{2});
        return true;
    }

    NodeBuilder pause_once_node_builder()
    {
        const auto *ts_int = ts_type<TS<Int>>();

        NodeTypeMetaData meta;
        meta.display_name  = "pause_once";
        meta.input_schema  = TypeRegistry::instance().un_named_tsb({{"x", ts_int}});
        meta.output_schema = ts_int;
        meta.state_schema  = ts_int->value_schema;

        NodeTypeDescriptor descriptor;
        descriptor.schema = std::move(meta);
        descriptor.callbacks.start = [](const NodeView &view, DateTime) {
            view.replace_state(Value{Int{0}});
        };
        descriptor.ops.evaluate_impl = &pause_once_evaluate_impl;
        return NodeBuilder::from_descriptor(std::move(descriptor));
    }

    struct PauseOnceG
    {
        static constexpr auto name = "pause_once_g";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            const std::array<WiringPortRef, 1> inputs{x.erased()};
            WiringPortRef out = w.add_node(std::type_index(typeid(PauseOnceTag)),
                                           pause_once_node_builder(),
                                           std::span<const WiringPortRef>{inputs.data(), inputs.size()},
                                           Value{});
            return Port<TS<Int>>{w, std::move(out)};
        }
    };

    // Extracts the ``error_msg`` field out of a TS<NodeError> as a string.
    struct ErrorMsgOf
    {
        static constexpr auto name = "error_msg_of";
        static void           eval(In<"e", TS<NodeError>> e, Out<TS<Str>> out)
        {
            out.set(e.base().value().as_bundle().at("error_msg").checked_as<Str>());
        }
    };

    struct ErrorTraceOf
    {
        static constexpr auto name = "error_trace_of";
        static void           eval(In<"e", TS<NodeError>> e, Out<TS<Str>> out)
        {
            out.set(e.base().value().as_bundle().at("activation_back_trace").checked_as<Str>());
        }
    };

    struct DivideOrThrow
    {
        static constexpr auto name = "divide_or_throw";

        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            if (rhs.value() == 0) { throw std::runtime_error("division by zero"); }
            out.set(lhs.value() / rhs.value());
        }
    };

    struct DivideOrThrowG
    {
        static constexpr auto name = "divide_or_throw_g";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return wire<DivideOrThrow>(w, lhs, rhs);
        }
    };

    struct UncaughtErrorGraph
    {
        static constexpr auto name = "uncaught_error_graph";

        static void compose(Wiring &w)
        {
            auto value = wire<stdlib::replay_impl, TS<Int>>(w, Str{"input"});
            wire<stdlib::null_sink>(w, wire<ThrowOnNegative>(w, value));
        }
    };

    struct ErrorMsgG
    {
        static constexpr auto name = "error_msg_g";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<NodeError>> error)
        {
            return wire<ErrorMsgOf>(w, error);
        }
    };

    struct ErrorTraceG
    {
        static constexpr auto name = "error_trace_g";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<NodeError>> error)
        {
            return wire<ErrorTraceOf>(w, error);
        }
    };

    struct MappedErrorMessagesGraph
    {
        static constexpr auto name = "mapped_error_messages_graph";

        static Port<TSD<Int, TS<Str>>> compose(Wiring &w,
                                               Port<TSD<Int, TS<Int>>> lhs,
                                               Port<TSD<Int, TS<Int>>> rhs)
        {
            auto mapped = wire<stdlib::map_>(w, fn<DivideOrThrowG>(), lhs, rhs)
                              .as<TSD<Int, TS<Int>>>();
            Port<TSD<Int, TS<NodeError>>> errors = exception_time_series(mapped);
            return wire<stdlib::map_>(w, fn<ErrorMsgG>(), errors).as<TSD<Int, TS<Str>>>();
        }
    };

    struct MappedErrorTracesGraph
    {
        static constexpr auto name = "mapped_error_traces_graph";

        static Port<TSD<Int, TS<Str>>> compose(Wiring &w,
                                               Port<TSD<Int, TS<Int>>> lhs,
                                               Port<TSD<Int, TS<Int>>> rhs)
        {
            auto mapped = wire<stdlib::map_>(w, fn<DivideOrThrowG>(), lhs, rhs)
                              .as<TSD<Int, TS<Int>>>();
            auto errors = exception_time_series(
                mapped, ErrorCaptureOptions{.trace_back_depth = 2, .capture_values = true});
            return wire<stdlib::map_>(w, fn<ErrorTraceG>(), errors).as<TSD<Int, TS<Str>>>();
        }
    };

    struct FailOnAlarm
    {
        static void eval(In<"input", TS<Int>> input, NodeScheduler scheduler, Out<TS<Int>> out)
        {
            if (scheduler.is_scheduled_now()) { throw std::runtime_error("alarm failure"); }
            scheduler.schedule(3 * MIN_TD);
            out.set(input.value());
        }
    };

    struct CountAlarmCallbacks
    {
        static void eval(In<"trigger", TS<Int>> trigger, NodeScheduler scheduler,
                         State<Int> calls, Out<TS<Int>> out)
        {
            if (trigger.modified()) { scheduler.schedule(5 * MIN_TD); }
            else { CHECK(scheduler.is_scheduled_now()); }
            calls.set(calls.get() + 1);
            out.set(calls.get());
        }
    };

    struct ChildWithTwoAlarms
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> input)
        {
            // The dependency ranks the second alarm after the failing node.
            return wire<CountAlarmCallbacks>(w, wire<FailOnAlarm>(w, input));
        }
    };

    using MappedAlarmResult = UnNamedTSB<Field<"out", TSD<Int, TS<Int>>>,
                                         Field<"errors", TSD<Int, TS<Str>>>>;

    struct MappedAlarmAfterFailure
    {
        static Port<MappedAlarmResult> compose(Wiring &w, Port<TSD<Int, TS<Int>>> input)
        {
            auto values = wire<stdlib::map_>(w, fn<ChildWithTwoAlarms>(), input).as<TSD<Int, TS<Int>>>();
            auto errors = wire<stdlib::map_>(w, fn<ErrorMsgG>(), exception_time_series(values)).as<TSD<Int, TS<Str>>>();
            return stdlib::to_tsb<MappedAlarmResult>(w, values, errors);
        }
    };

    using TryIntResult = UnNamedTSB<Field<"exception", TS<NodeError>>, Field<"out", TS<Int>>>;
    using TryStructuralPair =
        UnNamedTSB<Field<"value", TS<Int>>, Field<"offset", TS<Int>>>;
    using TryStructuralResult =
        UnNamedTSB<Field<"exception", TS<NodeError>>,
                   Field<"out", TryStructuralPair>>;

    using CanonicalIntResult =
        UnNamedTSB<Field<"value", TS<Int>>, Field<"error", TS<CanonicalError>>>;

    struct CheckedNumber
    {
        static constexpr auto name = "checked_number";
        static NodeResult<void> eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (x.value() < 0) {
                return std::unexpected{CanonicalError{.code = "numeric.out_of_range", .message = "negative", .context = {}}};
            }
            out.set(x.value());
            return {};
        }
    };

    struct CheckedGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<CheckedNumber>(w, x); }
    };

    struct ObserveCapture
    {
        static void eval(In<"result", CanonicalIntResult, InputValidity::Unchecked> r, Out<TS<Str>> out)
        {
            auto value = r.field<"value">();
            auto error = r.field<"error">();
            if (error.modified()) {
                const auto &diagnostic = error.value();
                REQUIRE(diagnostic.context);
                CHECK(diagnostic.context->node.find("checked_number") != std::string::npos);
                CHECK(diagnostic.context->phase == "evaluate");
                CHECK_FALSE(value.modified());
                out.set(diagnostic.code.value_or(""));
            } else {
                REQUIRE(value.modified());
                out.set(std::to_string(value.value()) + (error.valid() ? " retained" : " clean"));
            }
        }
    };

    struct CanonicalValueGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto result = try_except_<CheckedGraph>(w, ErrorCaptureOptions{.canonical_errors = true}, x);
            return wire<ObserveCapture>(w, result.as<CanonicalIntResult>());
        }
    };

    struct CanonicalSinkGraph
    {
        static Port<TS<CanonicalError>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return try_except_<SinkOrThrowG>(w, ErrorCaptureOptions{.canonical_errors = true}, x)
                .as<TS<CanonicalError>>();
        }
    };

    struct CompiledSinkCapture
    {
        static Port<TS<CanonicalError>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto error = compiled::try_except_(w, std::array{x.erased()}, compile_subgraph<SinkOrThrowG>(w),
                                               {.canonical_errors = true});
            return Port<void>{w, std::move(error)}.as<TS<CanonicalError>>();
        }
    };

    struct BoundaryKeySetG
    {
        static constexpr auto name = "boundary_key_set_g";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d)
        {
            return wire<stdlib::keys_>(w, d).as<TSS<Str>>();
        }
    };

    struct BoundaryKeySetWithThrowG
    {
        static constexpr auto name = "boundary_key_set_with_throw_g";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d, Port<TS<Int>> x)
        {
            wire<SinkOrThrow>(w, x);
            return wire<stdlib::keys_>(w, d).as<TSS<Str>>();
        }
    };

    using TryDictHolder = UnNamedTSB<Field<"d", TSD<Str, TS<Int>>>>;

    struct BoundaryBundleKeySetG
    {
        static constexpr auto name = "boundary_bundle_key_set_g";

        static Port<TSS<Str>> compose(Wiring &w, Port<TryDictHolder> bundle)
        {
            auto d = wire<stdlib::getitem_>(w, bundle, Str{"d"}).as<TSD<Str, TS<Int>>>();
            return wire<stdlib::keys_>(w, d).as<TSS<Str>>();
        }
    };

    struct BoundaryBundleIdentityG
    {
        static constexpr auto name = "boundary_bundle_identity_g";

        static Port<TryStructuralPair> compose(Wiring &, Port<TryStructuralPair> bundle)
        {
            return bundle;
        }
    };

    struct SelectDictReference
    {
        static constexpr auto name = "select_dict_reference";

        static void eval(In<"choice", TS<Int>> choice,
                         In<"a", REF<TSD<Str, TS<Int>>>> a,
                         In<"b", REF<TSD<Str, TS<Int>>>> b,
                         Out<REF<TSD<Str, TS<Int>>>> out)
        {
            const Int selected = choice.value();
            if (selected == 0) { out.set(a.value()); }
            else if (selected == 1) { out.set(b.value()); }
            else { out.set(TimeSeriesReference::empty(schema_descriptor<TSD<Str, TS<Int>>>::ts_meta())); }
        }
    };

    using TryKeySetDefaultResult =
        UnNamedTSB<Field<"exception", TS<NodeError>>, Field<"out", TSS<Str>>>;

    using TryKeySetCanonicalResult =
        UnNamedTSB<Field<"value", TSS<Str>>, Field<"error", TS<CanonicalError>>>;

    struct CompiledTryKeySetDefaultGraph
    {
        static constexpr auto name = "compiled_try_key_set_default_graph";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d)
        {
            auto res = Port<void>{w, compiled::try_except_(w, std::array{d.erased()},
                                                           compile_subgraph<BoundaryKeySetG>(w))}
                           .as<TryKeySetDefaultResult>();
            return wire<stdlib::getitem_>(w, res, Str{"out"}).as<TSS<Str>>();
        }
    };

    struct CompiledTryKeySetCanonicalGraph
    {
        static constexpr auto name = "compiled_try_key_set_canonical_graph";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d)
        {
            auto res = Port<void>{w, compiled::try_except_(w, std::array{d.erased()},
                                                           compile_subgraph<BoundaryKeySetG>(w),
                                                           {.canonical_errors = true})}
                           .as<TryKeySetCanonicalResult>();
            return wire<stdlib::getitem_>(w, res, Str{"value"}).as<TSS<Str>>();
        }
    };

    struct CompiledTryKeySetWithErrorGraph
    {
        static constexpr auto name = "compiled_try_key_set_with_error_graph";

        static Port<TryKeySetCanonicalResult> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d, Port<TS<Int>> x)
        {
            const std::array inputs{d.erased(), x.erased()};
            return Port<void>{w, compiled::try_except_(w, inputs, compile_subgraph<BoundaryKeySetWithThrowG>(w),
                                                       {.canonical_errors = true})}
                .as<TryKeySetCanonicalResult>();
        }
    };

    struct CompiledTryKeySetWithErrorValuesGraph
    {
        static constexpr auto name = "compiled_try_key_set_with_error_values_graph";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d, Port<TS<Int>> x)
        {
            auto res = wire<CompiledTryKeySetWithErrorGraph>(w, d, x);
            return wire<stdlib::getitem_>(w, res, Str{"value"}).as<TSS<Str>>();
        }
    };

    struct ExtractCanonicalMessage
    {
        static constexpr auto name = "extract_canonical_message";
        static void eval(In<"err", TS<CanonicalError>> e, Out<TS<Str>> out) { out.set(e.value().message); }
    };

    struct CompiledTryKeySetWithErrorMessagesGraph
    {
        static constexpr auto name = "compiled_try_key_set_with_error_messages_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d, Port<TS<Int>> x)
        {
            auto res = wire<CompiledTryKeySetWithErrorGraph>(w, d, x);
            auto err = wire<stdlib::getitem_>(w, res, Str{"error"}).as<TS<CanonicalError>>();
            return wire<ExtractCanonicalMessage>(w, err);
        }
    };

    struct TryRefKeySetGraph
    {
        static constexpr auto name = "try_ref_key_set_graph";

        static Port<TSS<Str>> compose(Wiring &w, Port<TS<Int>> choice,
                                      Port<TSD<Str, TS<Int>>> a, Port<TSD<Str, TS<Int>>> b)
        {
            auto selected = wire<SelectDictReference>(w, choice, a, b);
            auto res = Port<void>{w, compiled::try_except_(w, std::array{selected.erased()},
                                                           compile_subgraph<BoundaryKeySetG>(w),
                                                           {.canonical_errors = true})}
                           .as<TryKeySetCanonicalResult>();
            return wire<stdlib::getitem_>(w, res, Str{"value"}).as<TSS<Str>>();
        }
    };

    struct NestedBundleKeySetGraph
    {
        static constexpr auto name = "nested_bundle_key_set_graph";

        static Port<TSS<Str>> compose(Wiring &w, Port<TryDictHolder> bundle)
        {
            return nested_<BoundaryBundleKeySetG>(w, bundle);
        }
    };

    struct TryStructuralBundleKeySetGraph
    {
        static constexpr auto name = "try_structural_bundle_key_set_graph";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> d)
        {
            auto bundle = stdlib::to_tsb<TryDictHolder>(w, d);
            auto res = try_except_<BoundaryBundleKeySetG>(w, bundle).as<TryKeySetDefaultResult>();
            return wire<stdlib::getitem_>(w, res, Str{"out"}).as<TSS<Str>>();
        }
    };

    struct NestedStructuralBundleIdentityGraph
    {
        static constexpr auto name = "nested_structural_bundle_identity_graph";

        static Port<TryStructuralPair> compose(Wiring &w, Port<TS<Int>> value, Port<TS<Int>> offset)
        {
            auto bundle = stdlib::to_tsb<TryStructuralPair>(w, value, offset);
            return nested_<BoundaryBundleIdentityG>(w, bundle);
        }
    };

    struct SelectBundleReference
    {
        static constexpr auto name = "select_bundle_reference";

        static void eval(In<"choice", TS<Int>> choice,
                         In<"a", REF<TryDictHolder>> a,
                         In<"b", REF<TryDictHolder>> b,
                         Out<REF<TryDictHolder>> out)
        {
            const Int selected = choice.value();
            if (selected == 0) { out.set(a.value()); }
            else if (selected == 1) { out.set(b.value()); }
            else { out.set(TimeSeriesReference::empty(schema_descriptor<TryDictHolder>::ts_meta())); }
        }
    };

    struct TryRefBundleKeySetGraph
    {
        static constexpr auto name = "try_ref_bundle_key_set_graph";

        static Port<TSS<Str>> compose(Wiring &w, Port<TS<Int>> choice,
                                      Port<TryDictHolder> a, Port<TryDictHolder> b)
        {
            auto selected = wire<SelectBundleReference>(w, choice, a, b);
            auto res = Port<void>{w, compiled::try_except_(w, std::array{selected.erased()},
                                                           compile_subgraph<BoundaryBundleKeySetG>(w),
                                                           {.canonical_errors = true})}
                           .as<TryKeySetCanonicalResult>();
            return wire<stdlib::getitem_>(w, res, Str{"value"}).as<TSS<Str>>();
        }
    };

    struct TryStructuralPairG
    {
        static constexpr auto name = "try_structural_pair_g";

        static Port<TryStructuralPair> compose(
            Wiring &w, Port<TS<Int>> value)
        {
            using namespace hgraph::stdlib::syntax;
            auto offset = (value + Int{1}).as<TS<Int>>();
            return stdlib::to_tsb<TryStructuralPair>(w, value, offset);
        }
    };

    [[nodiscard]] Port<TS<Int>> try_structural_value(
        Wiring &w, Port<TryStructuralResult> result)
    {
        auto out = wire<stdlib::getitem_>(w, result, Str{"out"})
                       .as<TryStructuralPair>();
        return wire<stdlib::getitem_>(w, out, Str{"value"}).as<TS<Int>>();
    }

    struct StaticTryStructuralGraph
    {
        static constexpr auto name = "static_try_structural_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            return try_structural_value(
                w, try_except_<TryStructuralPairG>(w, value)
                       .as<TryStructuralResult>());
        }
    };

    struct DynamicTryStructuralGraph
    {
        static constexpr auto name = "dynamic_try_structural_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            return try_structural_value(
                w, wire<stdlib::try_except>(
                       w, fn<TryStructuralPairG>(), value)
                       .as<TryStructuralResult>());
        }
    };

    struct PendingTryStructuralPairG
    {
        static constexpr auto name = "pending_try_structural_pair_g";

        static Port<TryStructuralPair> compose(Wiring &w, Port<TS<Str>>)
        {
            return stdlib::to_tsb<TryStructuralPair>(
                w,
                wire<stdlib::const_, TS<Int>>(w, Int{-1}),
                wire<stdlib::const_, TS<Int>>(w, Int{-2}));
        }
    };

    struct ReadyTryStructuralPairG
    {
        static constexpr auto name = "ready_try_structural_pair_g";

        static Port<TryStructuralPair> compose(Wiring &w, Port<TS<Str>>)
        {
            return stdlib::to_tsb<TryStructuralPair>(
                w,
                wire<stdlib::const_, TS<Int>>(w, Int{5}),
                wire<stdlib::const_, TS<Int>>(w, Int{6}));
        }
    };

    struct SwitchingTryStructuralPairG
    {
        static constexpr auto name = "switching_try_structural_pair_g";

        static Port<TryStructuralPair> compose(Wiring &w, Port<TS<Str>> key)
        {
            return wire<stdlib::switch_, TryStructuralPair>(
                       w, key,
                       stdlib::switch_cases(
                           {{Value{Str{"pending"}}, fn<PendingTryStructuralPairG>()},
                            {Value{Str{"ready"}}, fn<ReadyTryStructuralPairG>()}}),
                       key)
                .as<TryStructuralPair>();
        }
    };

    struct TrySwitchStructuralGraph
    {
        static constexpr auto name = "try_switch_structural_graph";

        static Port<TryStructuralPair> compose(Wiring &w, Port<TS<Str>> key)
        {
            auto result = try_except_<SwitchingTryStructuralPairG>(w, key)
                              .as<TryStructuralResult>();
            return wire<stdlib::getitem_>(w, result, Str{"out"})
                .as<TryStructuralPair>();
        }
    };

    // Splits the try_except TSB result: the ``out`` value when it ticks.
    struct TryOutValue
    {
        static constexpr auto name = "try_out_value";
        static void           eval(In<"r", TryIntResult, InputValidity::Unchecked> r, Out<TS<Int>> out)
        {
            auto field = r.template field<"out">();
            if (field.valid() && field.modified()) { out.set(field.value()); }
        }
    };

    // Splits the try_except TSB result: the exception's error_msg when it ticks.
    struct TryExcMsg
    {
        static constexpr auto name = "try_exc_msg";
        static void           eval(In<"r", TryIntResult, InputValidity::Unchecked> r, Out<TS<Str>> out)
        {
            auto field = r.template field<"exception">();
            if (field.valid() && field.modified())
            {
                out.set(field.base().value().as_bundle().at("error_msg").checked_as<Str>());
            }
        }
    };

    struct TryExcTrace
    {
        static constexpr auto name = "try_exc_trace";
        static void           eval(In<"r", TryIntResult, InputValidity::Unchecked> r, Out<TS<Str>> out)
        {
            auto field = r.template field<"exception">();
            if (field.valid() && field.modified())
            {
                out.set(field.base().value().as_bundle().at("activation_back_trace").checked_as<Str>());
            }
        }
    };

    // --- whole-graph wrappers (the agreed lightweight-graph testing pattern) ---

    struct PerNodeCaptureGraph
    {
        static constexpr auto name = "per_node_capture_graph";
        static void           compose(Wiring &w)
        {
            auto x       = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
            auto doubled = wire<ThrowOnNegative>(w, x);
            auto err     = exception_time_series(doubled);
            wire<stdlib::dense_record_impl>(w, doubled, Str{"out"});
            wire<stdlib::dense_record_impl>(w, wire<ErrorMsgOf>(w, err), Str{"err"});
        }
    };

    struct TryExceptValueGraph
    {
        static constexpr auto name = "try_except_value_graph";
        static void           compose(Wiring &w)
        {
            auto x      = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
            auto result = try_except_<DoublerOrThrowG>(w, x).as<TryIntResult>();
            wire<stdlib::dense_record_impl>(w, wire<TryOutValue>(w, result), Str{"out"});
            wire<stdlib::dense_record_impl>(w, wire<TryExcMsg>(w, result), Str{"err"});
        }
    };

    struct PerNodeUnknownCaptureGraph
    {
        static constexpr auto name = "per_node_unknown_capture_graph";
        static void           compose(Wiring &w)
        {
            auto x       = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
            auto tripled = wire<ThrowUnknownOnNegative>(w, x);
            auto err     = exception_time_series(tripled);
            wire<stdlib::dense_record_impl>(w, tripled, Str{"out"});
            wire<stdlib::dense_record_impl>(w, wire<ErrorMsgOf>(w, err), Str{"err"});
        }
    };

    struct TryExceptUnknownGraph
    {
        static constexpr auto name = "try_except_unknown_graph";
        static void           compose(Wiring &w)
        {
            auto x      = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
            auto result = try_except_<TriplerOrUnknownG>(w, x).as<TryIntResult>();
            wire<stdlib::dense_record_impl>(w, wire<TryOutValue>(w, result), Str{"out"});
            wire<stdlib::dense_record_impl>(w, wire<TryExcMsg>(w, result), Str{"err"});
        }
    };

    struct TryExceptSinkGraph
    {
        static constexpr auto name = "try_except_sink_graph";
        static void           compose(Wiring &w)
        {
            auto x   = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
            auto err = try_except_<SinkOrThrowG>(w, x).as<TS<NodeError>>();
            wire<stdlib::dense_record_impl>(w, wire<ErrorMsgOf>(w, err), Str{"err"});
        }
    };

    struct TryExceptPauseGraph
    {
        static constexpr auto name = "try_except_pause_graph";
        static void           compose(Wiring &w)
        {
            auto x      = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
            auto result = try_except_<PauseOnceG>(w, x).as<TryIntResult>();
            wire<stdlib::dense_record_impl>(w, wire<TryOutValue>(w, result), Str{"out"});
        }
    };

    struct ErasedTryValueGraph
    {
        static constexpr auto name = "erased_try_value_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto result = wire<stdlib::try_except>(w, fn<DoublerOrThrowG>(), x)
                              .as<TryIntResult>();
            return wire<TryOutValue>(w, result);
        }
    };

    struct ErasedTryErrorGraph
    {
        static constexpr auto name = "erased_try_error_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto result = wire<stdlib::try_except>(w, fn<DoublerOrThrowG>(), x)
                              .as<TryIntResult>();
            return wire<TryExcMsg>(w, result);
        }
    };

    struct ErasedTrySinkGraph
    {
        static constexpr auto name = "erased_try_sink_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto error = wire<stdlib::try_except>(w, fn<SinkOrThrowG>(), x)
                             .as<TS<NodeError>>();
            return wire<ErrorMsgOf>(w, error);
        }
    };

    struct DirectCaptureValueGraph
    {
        static constexpr auto name = "direct_capture_value_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto output = wire<ThrowOnNegative>(w, x);
            (void)exception_time_series(output);
            return output;
        }
    };

    struct DirectCaptureErrorGraph
    {
        static constexpr auto name = "direct_capture_error_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto output = wire<ThrowOnNegative>(w, x);
            return wire<ErrorMsgOf>(w, exception_time_series(output));
        }
    };

    struct LiftedCaptureErrorGraph
    {
        static constexpr auto name = "lifted_capture_error_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto output = wire<stdlib::div_>(w, lhs, rhs);
            return wire<ErrorMsgOf>(w, exception_time_series(output));
        }
    };

    struct DirectCaptureTraceGraph
    {
        static constexpr auto name = "direct_capture_trace_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto output = wire<ThrowOnNegative>(w, x);
            auto error = exception_time_series(
                output, ErrorCaptureOptions{.trace_back_depth = 2, .capture_values = true});
            return wire<ErrorTraceOf>(w, error);
        }
    };

    struct ErasedTryTraceGraph
    {
        static constexpr auto name = "erased_try_trace_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto result = wire<stdlib::try_except>(
                              w, fn<DoublerOrThrowG>(), x,
                              arg<"__trace_back_depth__">(Int{2}),
                              arg<"__capture_values__">(Bool{true}))
                              .as<TryIntResult>();
            return wire<TryExcTrace>(w, result);
        }
    };

    using TracePair = TSB<"TracePair",
                          Field<"lhs", TS<Int>>,
                          Field<"rhs", TS<Int>>>;

    struct ThrowOnZeroBundle
    {
        static constexpr auto name = "throw_on_zero_bundle";

        static void eval(In<"values", TracePair> values, Out<TS<Int>> out)
        {
            auto lhs = values.template field<"lhs">();
            auto rhs = values.template field<"rhs">();
            if (rhs.value() == 0) { throw std::runtime_error("bundle zero"); }
            out.set(lhs.value() / rhs.value());
        }
    };

    struct StructuredBundleCaptureTraceGraph
    {
        static constexpr auto name = "structured_bundle_capture_trace_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto output = wire<ThrowOnZeroBundle>(w, {{"lhs", lhs}, {"rhs", rhs}});
            auto error = exception_time_series(
                output, ErrorCaptureOptions{.trace_back_depth = 2, .capture_values = true});
            return wire<ErrorTraceOf>(w, error);
        }
    };

    struct ThrowOnZeroList
    {
        static constexpr auto name = "throw_on_zero_list";

        static void eval(In<"values", TSL<TS<Int>, 2>> values, Out<TS<Int>> out)
        {
            if (values[1].value() == 0) { throw std::runtime_error("list zero"); }
            out.set(values[0].value() / values[1].value());
        }
    };

    struct StructuredListCaptureTraceGraph
    {
        static constexpr auto name = "structured_list_capture_trace_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto output = wire<ThrowOnZeroList>(w, {lhs, rhs});
            auto error = exception_time_series(
                output, ErrorCaptureOptions{.trace_back_depth = 2, .capture_values = true});
            return wire<ErrorTraceOf>(w, error);
        }
    };

    struct DirectCaptureDepthZeroGraph
    {
        static constexpr auto name = "direct_capture_depth_zero_graph";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto output = wire<ThrowOnNegative>(w, x);
            auto error = exception_time_series(
                output, ErrorCaptureOptions{.trace_back_depth = 0});
            return wire<ErrorTraceOf>(w, error);
        }
    };
}  // namespace

TEST_CASE("uncaught errors use the executor diagnostic policy")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    stdlib::register_standard_operators();
    GraphBuilder graph = build_graph<UncaughtErrorGraph>();
    set_replay_values<Int>(graph.global_state(), "input", values<Int>(-3));

    GraphExecutorBuilder builder;
    builder.graph_builder(std::move(graph))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{2})
        .error_capture_options(ErrorCaptureOptions{
            .trace_back_depth = 2,
            .capture_values = true,
        });

    GraphExecutorValue executor = builder.make_executor();
    const ErrorCaptureOptions expected_options{
        .trace_back_depth = 2,
        .capture_values = true,
    };
    CHECK(executor.view().error_capture_options() == expected_options);
    try
    {
        executor.view().run();
        FAIL("the throwing node did not fail the graph run");
    }
    catch (const std::runtime_error &error)
    {
        const std::string message{error.what()};
        CHECK(message.find("negative input") != std::string::npos);
        CHECK(message.find("Activation Back Trace") != std::string::npos);
        CHECK(message.find("throw_on_negative") != std::string::npos);
        CHECK(message.find("value=-3") != std::string::npos);
        CHECK(message.find("replay") != std::string::npos);
    }
}

TEST_CASE("NodeError: a value-layer bundle with the reference fields")
{
    using namespace hgraph;

    REQUIRE(node_error_ts_meta() != nullptr);

    NodeErrorFields fields;
    fields.signature_name = "my_node";
    fields.error_msg      = "boom";
    Value error = make_node_error_value(fields);

    auto bundle = error.as_bundle();
    CHECK(bundle.at("signature_name").checked_as<Str>() == "my_node");
    CHECK(bundle.at("error_msg").checked_as<Str>() == "boom");
    CHECK(bundle.at("label").checked_as<Str>().empty());
    CHECK_FALSE(bundle.at("additional_context").valid());
}

TEST_CASE("error handling: exception_time_series captures a node throw")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    GraphBuilder gb = build_graph<PerNodeCaptureGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5, -3, 7));

    GraphExecutorValue ex = run_graph(std::move(gb), MIN_ST, MAX_ET);
    auto               gs = ex.view().graph().global_state();

    // The throw cycle (x=-3) ticks the error. This node throws before writing
    // output; write-then-throw output is deliberately unspecified.
    CHECK_OUTPUT(get_recorded_values<Int>(gs, "out"), values<Int>(10, none, 14));
    CHECK_OUTPUT(get_recorded_values<Str>(gs, "err"), values<Str>(none, "negative input"s));
}

TEST_CASE("error handling: exception_time_series catches non-standard exceptions as unknown errors")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    GraphBuilder gb = build_graph<PerNodeUnknownCaptureGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5, -3, 7));

    GraphExecutorValue ex = run_graph(std::move(gb), MIN_ST, MAX_ET);
    auto gs = ex.view().graph().global_state();

    CHECK_OUTPUT(get_recorded_values<Int>(gs, "out"), values<Int>(15, none, 21));
    CHECK_OUTPUT(get_recorded_values<Str>(gs, "err"), values<Str>(none, "unknown error"s));
}

TEST_CASE("error handling: mapped child errors are keyed and erased with child lifetime")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    stdlib::register_standard_operators();

    const auto lhs = values<Value>(
        dict_delta<Int, TS<Int>>({{0, 10}}),
        dict_delta<Int, TS<Int>>({{1, 9}}),
        dict_delta<Int, TS<Int>>({{2, 8}}),
        dict_delta<Int, TS<Int>>({}, {1}));
    const auto rhs = values<Value>(
        dict_delta<Int, TS<Int>>({{0, 2}}),
        dict_delta<Int, TS<Int>>({{1, 0}}),
        dict_delta<Int, TS<Int>>({{2, 4}}),
        dict_delta<Int, TS<Int>>({}, {1}));

    CHECK_OUTPUT(eval_node<MappedErrorMessagesGraph>(lhs, rhs),
                 values<Value>(none,
                               dict_delta<Int, TS<Str>>({{1, "division by zero"s}}),
                               none,
                               dict_delta<Int, TS<Str>>({}, {1})));

    const auto traces = eval_node<MappedErrorTracesGraph>(lhs, rhs);
    REQUIRE(traces[1].has_value());
    const std::string trace_delta = traces[1]->to_string();
    CHECK(trace_delta.find("divide_or_throw") != std::string::npos);
    CHECK(trace_delta.find("*rhs*: value=0, delta=0") != std::string::npos);
}

TEST_CASE("error handling: a captured map child failure preserves a later node's alarm")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    stdlib::register_standard_operators();

    const auto result = eval_node<MappedAlarmAfterFailure>(values<Value>(dict_delta<Int, TS<Int>>({{17, 42}})));
    REQUIRE(result.size() == 6);
    REQUIRE(result[0].has_value());
    REQUIRE(result[3].has_value());
    REQUIRE(result[5].has_value());
    CHECK(result[0]->as_bundle().at("out").equals(dict_delta<Int, TS<Int>>({{17, 1}}).view()));
    CHECK(result[3]->as_bundle().at("errors").equals(dict_delta<Int, TS<Str>>({{17, "alarm failure"s}}).view()));
    CHECK(result[5]->as_bundle().at("out").equals(dict_delta<Int, TS<Int>>({{17, 2}}).view()));
    CHECK_FALSE(result[1]);
    CHECK_FALSE(result[2]);
    CHECK_FALSE(result[4]);
}

TEST_CASE("error handling: a clean run never ticks the error output")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    GraphBuilder gb = build_graph<PerNodeCaptureGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(1, 2, 3));

    GraphExecutorValue ex = run_graph(std::move(gb), MIN_ST, MAX_ET);
    auto gs = ex.view().graph().global_state();

    CHECK_OUTPUT(get_recorded_values<Int>(gs, "out"), values<Int>(2, 4, 6));
    CHECK_OUTPUT(get_recorded_values<Str>(gs, "err"), values<Str>());
}

TEST_CASE("error handling: try_except over a sub-graph routes value and exception")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    GraphBuilder gb = build_graph<TryExceptValueGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5, -3, 7));

    GraphExecutorValue ex = run_graph(std::move(gb), MIN_ST, MAX_ET);
    auto gs = ex.view().graph().global_state();

    CHECK_OUTPUT(get_recorded_values<Int>(gs, "out"), values<Int>(10, none, 14));
    CHECK_OUTPUT(get_recorded_values<Str>(gs, "err"), values<Str>(none, "negative input"s));
}

TEST_CASE("error handling: static and dynamic try_except preserve structural child outputs")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    const auto input = values<Int>(1, 2, 3);
    CHECK_OUTPUT(eval_node<StaticTryStructuralGraph>(input), input);
    CHECK_OUTPUT(eval_node<DynamicTryStructuralGraph>(input), input);
}

TEST_CASE("error handling: try_except follows a structural child terminal across switch branches")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<TrySwitchStructuralGraph>(
            values<Str>(Str{"pending"}, Str{"ready"})),
        values<Value>(
            tsb_delta<TryStructuralPair>(Int{-1}, Int{-2}),
            tsb_delta<TryStructuralPair>(Int{5}, Int{6})));
}

TEST_CASE("error handling: try_except catches non-standard exceptions as unknown errors")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    GraphBuilder gb = build_graph<TryExceptUnknownGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5, -3, 7));

    GraphExecutorValue ex = run_graph(std::move(gb), MIN_ST, MAX_ET);
    auto gs = ex.view().graph().global_state();

    CHECK_OUTPUT(get_recorded_values<Int>(gs, "out"), values<Int>(15, none, 21));
    CHECK_OUTPUT(get_recorded_values<Str>(gs, "err"), values<Str>(none, "unknown error"s));
}

TEST_CASE("error handling: try_except over a sink sub-graph yields just the error series")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    GraphBuilder gb = build_graph<TryExceptSinkGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5, -3, 7));

    GraphExecutorValue ex = run_graph(std::move(gb), MIN_ST, MAX_ET);
    auto gs = ex.view().graph().global_state();

    CHECK_OUTPUT(get_recorded_values<Str>(gs, "err"), values<Str>(none, "sink negative"s));
}

TEST_CASE("error handling: typed try_except publishes canonical errors and retains their provenance")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    const auto input = values<Int>(5, -3, 7);
    CHECK_OUTPUT(eval_node<CanonicalValueGraph>(input),
                 values<Str>("5 clean"s, "numeric.out_of_range"s, "7 retained"s));
    const auto errors = eval_node<CanonicalSinkGraph>(input);
    REQUIRE(errors.size() == 3);
    CHECK_FALSE(errors[0].has_value());
    REQUIRE(errors[1].has_value());
    CHECK(errors[1]->message == "sink negative");
    REQUIRE(errors[1]->context);
    CHECK(errors[1]->context->phase == "evaluate");
    CHECK_FALSE(errors[2].has_value());
}

TEST_CASE("compiled try_except: sink errors use the parent input and each call owns its child")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    const auto input = values<Int>(5, -3, 7);
    const auto expected = eval_node<CanonicalSinkGraph>(input);
    CHECK_OUTPUT(eval_node<CompiledSinkCapture>(input), expected);

    stdlib::register_standard_operators();
    Wiring w;
    REQUIRE_THROWS_AS(compiled::try_except_(w, {}, compile_subgraph<SinkOrThrowG>(w)), std::invalid_argument);
    const std::array wrong{wire<stdlib::const_, TS<Str>>(w, Str{"wrong"}).erased()};
    REQUIRE_THROWS_AS(compiled::try_except_(w, wrong, compile_subgraph<SinkOrThrowG>(w)), std::invalid_argument);
    const std::array args{wire<stdlib::const_, TS<Int>>(w, Int{1}).erased()};
    const auto first = compiled::try_except_(w, args, compile_subgraph<SinkOrThrowG>(w));
    const auto second = compiled::try_except_(w, args, compile_subgraph<SinkOrThrowG>(w));
    CHECK(first.peered_node() != second.peered_node());
    CHECK(first.schema == node_error_ts_meta());
}

TEST_CASE("error handling: typed capture options participate in wiring identity")
{
    using namespace hgraph;
    Wiring w;
    auto x = wire<stdlib::replay_impl, TS<Int>>(w, Str{"x"});
    const auto plain = try_except_<DoublerOrThrowG>(w, x);
    CHECK(plain.node() == try_except_<DoublerOrThrowG>(w, ErrorCaptureOptions{}, x).node());
    const ErrorCaptureOptions detailed{.trace_back_depth = 3, .capture_values = true};
    const auto traced = try_except_<DoublerOrThrowG>(w, detailed, x);
    CHECK(plain.node() != traced.node());
    CHECK(traced.node() == try_except_<DoublerOrThrowG>(w, detailed, x).node());
}

TEST_CASE("error handling: registered try_except wires value graphs and sinks")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    stdlib::register_standard_operators();

    const auto input = values<Int>(5, -3, 7);
    CHECK_OUTPUT(eval_node<ErasedTryValueGraph>(input), values<Int>(10, none, 14));
    CHECK_OUTPUT(eval_node<ErasedTryErrorGraph>(input), values<Str>(none, "negative input"s, none));
    CHECK_OUTPUT(eval_node<ErasedTrySinkGraph>(input), values<Str>(none, "sink negative"s, none));
    CHECK_OUTPUT(eval_node<DirectCaptureValueGraph>(input), values<Int>(10, none, 14));
    CHECK_OUTPUT(eval_node<DirectCaptureErrorGraph>(input), values<Str>(none, "negative input"s, none));
    CHECK_OUTPUT(eval_node<LiftedCaptureErrorGraph>(values<Int>(4, 4), values<Int>(2, 0)),
                 values<Str>(none, "div_: division by zero"s));
}

TEST_CASE("error handling: capture options include the failed node and input values")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    stdlib::register_standard_operators();

    const auto direct = eval_node<DirectCaptureTraceGraph>(values<Int>(-3));
    REQUIRE(direct[0].has_value());
    CHECK(direct[0]->find("throw_on_negative") != std::string::npos);
    CHECK(direct[0]->find("*x*: value=-3, delta=-3") != std::string::npos);

    const auto nested = eval_node<ErasedTryTraceGraph>(values<Int>(-5));
    REQUIRE(nested[0].has_value());
    CHECK(nested[0]->find("throw_on_negative") != std::string::npos);
    CHECK(nested[0]->find("*x*: value=-5, delta=-5") != std::string::npos);

    const auto depth_zero = eval_node<DirectCaptureDepthZeroGraph>(values<Int>(-7));
    REQUIRE(depth_zero[0].has_value());
    CHECK(depth_zero[0]->find("throw_on_negative") != std::string::npos);
    CHECK(depth_zero[0]->find("*x*") == std::string::npos);
}

TEST_CASE("error handling: activation traces traverse structurally wired endpoint inputs")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    const auto bundle = eval_node<StructuredBundleCaptureTraceGraph>(
        values<Int>(9), values<Int>(0));
    REQUIRE(bundle[0].has_value());
    CHECK(bundle[0]->find("throw_on_zero_bundle") != std::string::npos);
    CHECK(bundle[0]->find("*values*: value={'lhs': 9, 'rhs': 0}") != std::string::npos);
    CHECK(bundle[0]->find("replay") != std::string::npos);

    const auto list = eval_node<StructuredListCaptureTraceGraph>(
        values<Int>(9), values<Int>(0));
    REQUIRE(list[0].has_value());
    CHECK(list[0]->find("throw_on_zero_list") != std::string::npos);
    CHECK(list[0]->find("*values*: value=[9, 0]") != std::string::npos);
    CHECK(list[0]->find("replay") != std::string::npos);
}

TEST_CASE("error handling: try_except propagates child graph pauses")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    GraphBuilder gb = build_graph<TryExceptPauseGraph>();
    set_replay_values<Int>(gb.global_state(), "x", values<Int>(5));

    MockRootGraph root{gb, MIN_ST, MAX_ET};
    auto          graph = root.graph();
    graph.start(MIN_ST);

    NodeView try_node;
    for (std::size_t index = 0; index < graph.node_count(); ++index)
    {
        auto node = graph.node_at(index);
        if (node.is<SingleNestedGraphNodeView>())
        {
            try_node = std::move(node);
            break;
        }
    }
    REQUIRE(try_node.valid());
    auto forwarded_out = walk_forwarding_target_path(try_node.output(MIN_ST), {1});
    CHECK(forwarded_out.forwarding());
    CHECK(forwarded_out.forwarding_bound());

    CHECK_FALSE(graph.evaluate(MIN_ST));
    CHECK(graph.evaluate(MIN_ST));
    graph.stop();

    CHECK_OUTPUT(get_recorded_values<Int>(graph.global_state(), "out"), values<Int>(10));
}

TEST_CASE("try_except_ and nested_: forward a boundary TSD key-set projection as output (hgraph#2004)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    // 1. Direct boundary TSD key-set pass-through under default and canonical try_except_.
    {
        const auto dicts = values<Value>(
            dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
            dict_delta<Str, TS<Int>>({{"a"s, 10}}),
            dict_delta<Str, TS<Int>>({{"c"s, 3}}, {"b"s}),
            dict_delta<Str, TS<Int>>({}, {"a"s, "c"s}));
        const auto expected = values<Value>(
            set_delta<Str>({"a"s, "b"s}, {}),
            none,
            set_delta<Str>({"c"s}, {"b"s}),
            set_delta<Str>({}, {"a"s, "c"s}));
        CHECK_OUTPUT(eval_node<CompiledTryKeySetDefaultGraph>(dicts), expected);
        CHECK_OUTPUT(eval_node<CompiledTryKeySetCanonicalGraph>(dicts), expected);
        CHECK_OUTPUT(eval_node<TryStructuralBundleKeySetGraph>(dicts), expected);
    }

    // 2. Sibling node throws inside try_except_ while boundary TSD key-set output still forwards.
    {
        const auto dicts = values<Value>(
            dict_delta<Str, TS<Int>>({{"a"s, 1}}),
            dict_delta<Str, TS<Int>>({{"b"s, 2}}),
            dict_delta<Str, TS<Int>>({}, {"a"s}));
        const auto trigger = values<Int>(1, -5, 2);
        CHECK_OUTPUT(eval_node<CompiledTryKeySetWithErrorValuesGraph>(dicts, trigger),
                     values<Value>(
                         set_delta<Str>({"a"s}, {}),
                         set_delta<Str>({"b"s}, {}),
                         set_delta<Str>({}, {"a"s})));
        CHECK_OUTPUT(eval_node<CompiledTryKeySetWithErrorMessagesGraph>(dicts, trigger),
                     values<Str>(none, "sink negative"s, none));
    }

    // 3. Retargeting REF<TSD> through try_except_ key-set pass-through (switch dicts, empty ref, switch back).
    {
        const auto choice = values<Int>(0, 1, 2, 0);
        const auto a = values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}));
        const auto b = values<Value>(dict_delta<Str, TS<Int>>({{"b"s, 2}}));
        CHECK_OUTPUT(eval_node<TryRefKeySetGraph>(choice, a, b),
                     values<Value>(
                         set_delta<Str>({"a"s}, {}),
                         set_delta<Str>({"b"s}, {"a"s}),
                         set_delta<Str>({}, {"b"s}),
                         set_delta<Str>({"a"s}, {})));
    }

    // 4. Peered TSB containing a TSD projected to its key set through nested_.
    {
        const auto bundles = values<Value>(
            tsb_delta<TryDictHolder>(dict_delta<Str, TS<Int>>({{"k1"s, 1}})),
            tsb_delta<TryDictHolder>(dict_delta<Str, TS<Int>>({{"k1"s, 2}})),
            tsb_delta<TryDictHolder>(dict_delta<Str, TS<Int>>({{"k2"s, 3}}, {"k1"s})));
        CHECK_OUTPUT(eval_node<NestedBundleKeySetGraph>(bundles),
                     values<Value>(
                         set_delta<Str>({"k1"s}, {}),
                         none,
                         set_delta<Str>({"k2"s}, {"k1"s})));
    }

    // 5. Structurally assembled (non-peered) TSB boundary passed through nested_ unchanged.
    {
        CHECK_OUTPUT(
            eval_node<NestedStructuralBundleIdentityGraph>(values<Int>(1, 2), values<Int>(10, 20)),
            values<Value>(
                tsb_delta<TryStructuralPair>(Int{1}, Int{10}),
                tsb_delta<TryStructuralPair>(Int{2}, Int{20})));
    }

    // 6. Retargeting REF<TSB[d: TSD]> projected to its key set through compiled::try_except_.
    {
        const auto choice = values<Int>(0, 1, 2, 0);
        const auto a = values<Value>(tsb_delta<TryDictHolder>(dict_delta<Str, TS<Int>>({{"a"s, 1}})));
        const auto b = values<Value>(tsb_delta<TryDictHolder>(dict_delta<Str, TS<Int>>({{"b"s, 2}})));
        CHECK_OUTPUT(eval_node<TryRefBundleKeySetGraph>(choice, a, b),
                     values<Value>(
                         set_delta<Str>({"a"s}, {}),
                         set_delta<Str>({"b"s}, {"a"s}),
                         set_delta<Str>({}, {"b"s}),
                         set_delta<Str>({"a"s}, {})));
    }
}
