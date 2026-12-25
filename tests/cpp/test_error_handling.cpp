#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/mock_runtime.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>  // mesh_ref
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/runtime/map_node.h>
#include <hgraph/runtime/mesh_node.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/nested_graph_node.h>
#include <hgraph/runtime/ordered_reduce_node.h>
#include <hgraph/runtime/reduce_node.h>
#include <hgraph/runtime/tsl_map_node.h>
#include <hgraph/types/compiled_subgraph.h>
#include <hgraph/types/context_wiring.h>
#include <hgraph/runtime/node_error.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>

#include <array>
#include <cstdint>
#include <map>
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

    struct ErrorSignatureOf
    {
        static constexpr auto name = "error_signature_of";
        static void           eval(In<"e", TS<NodeError>> e, Out<TS<Str>> out)
        {
            out.set(e.base().value().as_bundle().at("signature_name").checked_as<Str>());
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

    struct ErrorSignatureG
    {
        static constexpr auto name = "error_signature_g";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<NodeError>> error)
        {
            return wire<ErrorSignatureOf>(w, error);
        }
    };

    // The mapped child holds the throwing node one graph down, behind a nested_.
    struct NestedDivideG
    {
        static constexpr auto name = "nested_divide_g";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return nested_<DivideOrThrowG>(w, lhs, rhs);
        }
    };

    struct MappedNestedErrorSignaturesGraph
    {
        static constexpr auto name = "mapped_nested_error_signatures_graph";

        static Port<TSD<Int, TS<Str>>> compose(Wiring &w,
                                               Port<TSD<Int, TS<Int>>> lhs,
                                               Port<TSD<Int, TS<Int>>> rhs)
        {
            auto mapped = wire<stdlib::map_>(w, fn<NestedDivideG>(), lhs, rhs).as<TSD<Int, TS<Int>>>();
            return wire<stdlib::map_>(w, fn<ErrorSignatureG>(), exception_time_series(mapped))
                .as<TSD<Int, TS<Str>>>();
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

// hgraph#2252: a captured failure that ends a pass before a nested child is
// reached must retire the child's due alarm without running it and keep the
// child's later alarm. The shapes follow the HGL reproducer in
// hgl-compiler#2135: a reminder asks for tagged wakes at 1us and 3us on start,
// and the price it reads fails at 1us in the enclosing captured graph.
namespace wake_2252
{
    using namespace hgraph;

    // Keep, replace or cancel the 3us wake on the first call; Only asks for
    // the 3us wake alone.
    enum class LaterWake { Keep, Replace, Cancel, Only };

    struct Trace
    {
        std::vector<Int> reminder;   // the offset of every reminder handler call
        std::vector<Int> sibling;    // the same for a scheduled sibling in the child
        std::vector<Int> parent;     // the same for a scheduled node beside the child
        int              starts{0};
        int              stops{0};
        DateTime         failure_at{MIN_ST + MIN_TD};
        std::string      failure_node{"wake_quote"};
        // Every canonical diagnostic the capture published: the throwing
        // instance's context.node (name and instance identity) and its tick.
        std::vector<std::string> nodes;
        std::vector<DateTime>    node_times;
        // The instance_identity() of each node that threw, read just before the
        // throw, in throw order: the exact instance each diagnostic must name.
        std::vector<std::uint64_t> thrown;
        // Ask the keyed host above a quoting node, and the keyed hosts beside a
        // report, whether a child has failed (hgraph#2259).
        bool        probe{false};
        std::size_t probed{0};          // evaluations that asked their parent host
        std::size_t probed_failed{0};   // ... and were told a child had failed
        std::size_t hosts_seen{0};      // keyed hosts a report looked at after the capture
        std::size_t retired_failed{0};  // ... that still named a failed child

        // A legacy NodeError the outer capture published (hgraph#2253).
        struct Legacy
        {
            std::string signature_name;
            std::string label;
            std::string wiring_path;
            std::string error_msg;
            std::string back_trace;
            DateTime    at{MIN_DT};
        };
        std::vector<Legacy> legacy;
    };

    inline Trace trace;

    // The failing node is wake_quote at every depth, including a failure
    // inside an uncaptured nested_ (hgraph#2253).
    inline void reset(int /*depth*/, DateTime failure_at = MIN_ST + MIN_TD)
    {
        trace = {};
        trace.failure_at = failure_at;
    }

    [[nodiscard]] inline Int offset_of(DateTime when) { return (when - MIN_ST) / MIN_TD; }

    // The failed child graph a keyed host reports, for each host kind covered.
    [[nodiscard]] inline bool is_keyed_host(const NodeView &node)
    {
        return node.is<MapNodeView>() || node.is<MeshNodeView>() || node.is<ReduceNodeView>() ||
               node.is<OrderedReduceNodeView>() || node.is<TslMapNodeView>();
    }

    [[nodiscard]] inline bool names_failed_child(const NodeView &host)
    {
        if (host.is<MapNodeView>()) { return host.as<MapNodeView>().failed_child_graph().valid(); }
        if (host.is<MeshNodeView>()) { return host.as<MeshNodeView>().failed_child_graph().valid(); }
        if (host.is<ReduceNodeView>()) { return host.as<ReduceNodeView>().failed_child_graph().valid(); }
        if (host.is<OrderedReduceNodeView>()) { return host.as<OrderedReduceNodeView>().failed_child_graph().valid(); }
        if (host.is<TslMapNodeView>()) { return host.as<TslMapNodeView>().failed_child_graph().valid(); }
        return false;
    }

    // A node inside a keyed host's child asks its parent host. Every such
    // evaluation is healthy or about to throw, so no child has failed yet.
    inline void probe_parent_host(const NodeView &self)
    {
        if (!trace.probe) { return; }
        ++trace.probed;
        if (names_failed_child(self.graph().as_nested().parent_node())) { ++trace.probed_failed; }
    }

    // A report beside the capture asks the keyed hosts inside it, after the
    // capture has cleaned the failed pass up. Their evaluating-child record is
    // still set, but the failure is over.
    inline void probe_hosts_after_capture(const NodeView &self)
    {
        if (!trace.probe) { return; }
        const GraphView outer = self.graph();
        for (std::size_t index = 0; index < outer.node_count(); ++index)
        {
            const NodeView capture = outer.node_at(index);
            if (!capture.is<SingleNestedGraphNodeView>()) { continue; }
            const GraphView inner = capture.as<SingleNestedGraphNodeView>().child_graph();
            for (std::size_t child = 0; child < inner.node_count(); ++child)
            {
                const NodeView host = inner.node_at(child);
                if (!is_keyed_host(host)) { continue; }
                ++trace.hosts_seen;
                if (names_failed_child(host)) { ++trace.retired_failed; }
            }
        }
    }

    struct Quote
    {
        static constexpr auto name = "wake_quote";
        static void eval(In<"x", TS<Int>> x, Out<TS<Int>> out, NodeView self)
        {
            probe_parent_host(self);
            if (x.value() == 0)
            {
                trace.thrown.push_back(self.instance_identity());
                throw std::runtime_error("quote divides by zero");
            }
            out.set(12 / x.value());
        }
    };

    template <LaterWake Later>
    struct Reminder
    {
        static constexpr auto name = "wake_reminder";
        static void start(NodeScheduler scheduler)
        {
            ++trace.starts;
            if constexpr (Later != LaterWake::Only) { REQUIRE(scheduler.schedule(MIN_TD, std::string{"first"})); }
            REQUIRE(scheduler.schedule(MIN_TD * 3, std::string{"next"}));
        }

        static void stop() { ++trace.stops; }

        static void eval(In<"price", TS<Int>, InputValidity::Unchecked> price, NodeScheduler scheduler,
                         State<Int> fired, Out<TS<Int>> out)
        {
            const auto at = offset_of(scheduler.now());
            trace.reminder.push_back(at);
            if (at == 0)
            {
                if constexpr (Later == LaterWake::Replace) { REQUIRE(scheduler.schedule(MIN_TD * 5, std::string{"next"})); }
                if constexpr (Later == LaterWake::Cancel) { scheduler.un_schedule("next"); }
            }
            if (scheduler.is_scheduled_now())
            {
                // The state counts deliveries: a retried or restarted wake shows here.
                fired.set(fired.get() + 1);
                out.set(price.valid() ? price.value() * 10 + fired.get() : -100 - fired.get());
            }
        }
    };

    // Independent work beside the reminder, due at the failing time and later.
    template <std::vector<Int> Trace::*Log>
    struct Alarm
    {
        static constexpr auto name = "wake_alarm";
        static void start(NodeScheduler scheduler)
        {
            REQUIRE(scheduler.schedule(MIN_TD));
            REQUIRE(scheduler.schedule(MIN_TD * 2));
        }

        static void eval(In<"price", TS<Int>, InputValidity::Unchecked>, NodeScheduler scheduler)
        {
            if (scheduler.is_scheduled_now()) { (trace.*Log).push_back(offset_of(scheduler.now())); }
        }
    };

    template <LaterWake Later, bool Independent>
    struct ReminderG
    {
        static constexpr auto name = "wake_reminder_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> price)
        {
            if constexpr (Independent) { wire<Alarm<&Trace::sibling>>(w, price); }
            return wire<Reminder<Later>>(w, price);
        }
    };

    using Result = UnNamedTSB<Field<"exception", TS<NodeError>>, Field<"out", TS<Int>>>;

    struct OutValue
    {
        static constexpr auto name = "wake_out_value";
        static void eval(In<"r", Result, InputValidity::Unchecked> r, Out<TS<Int>> out)
        {
            auto field = r.template field<"out">();
            if (field.valid() && field.modified()) { out.set(field.value()); }
        }
    };

    struct MapKeys
    {
        static constexpr auto name = "wake_map_keys";
        static Port<TSS<Int>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSS<Int>>(w, stdlib::make_set<Int>({Int{7}}));
        }
    };

    // Depth counts the graphs between the failed graph and the reminder's:
    // 1 is a capture around the reminder, 2 adds a nested_ inside it, and 3
    // holds the reminder in one keyed map_ child instead.
    template <LaterWake Later, bool Independent, int Depth>
    struct ChildG
    {
        static constexpr auto name = "wake_child_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> price)
        {
            if constexpr (Depth == 0) { return ReminderG<Later, Independent>::compose(w, price); }
            else if constexpr (Depth == 1)
            {
                return wire<OutValue>(w, try_except_<ReminderG<Later, Independent>>(w, price).template as<Result>());
            }
            else if constexpr (Depth == 2)
            {
                return nested_<ChildG<Later, Independent, Depth - 1>>(w, price);
            }
            else
            {
                auto mapped = wire<stdlib::map_>(w, fn<ReminderG<Later, Independent>>(), price,
                                                 arg<"__keys__">(MapKeys::compose(w)))
                                  .template as<TSD<Int, TS<Int>>>();
                return wire<stdlib::getitem_>(w, mapped, Int{7}).template as<TS<Int>>();
            }
        }
    };

    // Depth -1: the price fails inside an uncaptured nested_ that also holds
    // the reminder, so the failed pass ends in a graph below the capture.
    template <LaterWake Later, bool Independent>
    struct FailInsideG
    {
        static constexpr auto name = "wake_fail_inside_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return ChildG<Later, Independent, 0>::compose(w, wire<Quote>(w, x));
        }
    };

    // The graph the outer capture wraps. Depth 0 is the single-boundary control.
    template <LaterWake Later, bool Independent, int Depth>
    struct CapturedG
    {
        static constexpr auto name = "wake_captured_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            if constexpr (Depth < 0)
            {
                auto out = nested_<FailInsideG<Later, Independent>>(w, x);
                // Ranked after the failed host, as the other depths rank it after the price.
                if constexpr (Independent) { wire<Alarm<&Trace::parent>>(w, out); }
                return out;
            }
            else
            {
                auto price = wire<Quote>(w, x);
                if constexpr (Independent) { wire<Alarm<&Trace::parent>>(w, price); }
                return ChildG<Later, Independent, Depth>::compose(w, price);
            }
        }
    };

    using CanonicalResult = UnNamedTSB<Field<"value", TS<Int>>, Field<"error", TS<CanonicalError>>>;

    // Report the outer capture once per pass: -1 for the error, else the value.
    struct Report
    {
        static constexpr auto name = "wake_report";
        static void eval(In<"result", CanonicalResult, InputValidity::Unchecked> r, Out<TS<Int>> out, NodeView self)
        {
            probe_hosts_after_capture(self);
            auto value = r.field<"value">();
            auto error = r.field<"error">();
            if (error.modified())
            {
                const auto &diagnostic = error.value();
                REQUIRE(diagnostic.context);
                CAPTURE(diagnostic.context->node);
                CHECK(diagnostic.message == "quote divides by zero");
                CHECK(diagnostic.context->node.find(trace.failure_node) != std::string::npos);
                // Never the host of the failed graph (hgraph#2253).
                if (!trace.failure_node.empty()) { CHECK(diagnostic.context->node.find("_g@") == std::string::npos); }
                CHECK(diagnostic.context->phase == "evaluate");
                trace.nodes.push_back(diagnostic.context->node);
                trace.node_times.push_back(diagnostic.context->evaluation_time);
                if (trace.failure_at != MAX_DT) { CHECK(diagnostic.context->evaluation_time == trace.failure_at); }
                out.set(Int{-1});
            }
            else if (value.modified()) { out.set(value.value()); }
        }
    };

    template <LaterWake Later, bool Independent, int Depth>
    struct OuterG
    {
        static constexpr auto name = "wake_outer_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto result = try_except_<CapturedG<Later, Independent, Depth>>(
                w, ErrorCaptureOptions{.canonical_errors = true}, x);
            return wire<Report>(w, result.template as<CanonicalResult>());
        }
    };

    // The legacy capture of the same failure: the NodeError names the node
    // that raised, with its message, at the failure tick (hgraph#2253).
    struct LegacyReport
    {
        static constexpr auto name = "wake_legacy_report";
        static void eval(In<"result", Result, InputValidity::Unchecked> r, NodeScheduler scheduler, Out<TS<Int>> out,
                         NodeView self)
        {
            probe_hosts_after_capture(self);
            auto value = r.template field<"out">();
            auto exception = r.template field<"exception">();
            if (exception.modified())
            {
                const auto error = exception.base().value().as_bundle();
                trace.legacy.push_back({std::string{error.at("signature_name").template checked_as<Str>()},
                                        std::string{error.at("label").template checked_as<Str>()},
                                        std::string{error.at("wiring_path").template checked_as<Str>()},
                                        std::string{error.at("error_msg").template checked_as<Str>()},
                                        std::string{error.at("activation_back_trace").template checked_as<Str>()},
                                        scheduler.now()});
                out.set(Int{-1});
            }
            else if (value.modified()) { out.set(value.value()); }
        }
    };

    template <LaterWake Later, bool Independent, int Depth>
    struct LegacyOuterG
    {
        static constexpr auto name = "wake_legacy_outer_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto result = try_except_<CapturedG<Later, Independent, Depth>>(w, x);
            return wire<LegacyReport>(w, result.template as<Result>());
        }
    };

    // Keyed hosts whose own pass an exception interrupts (hgraph#2252 r5).
    // Each child computes a price and reminds on it; the child of key 1
    // fails at 1us, before the host reaches the next due child.
    struct KeyedChildG
    {
        static constexpr auto name = "wake_keyed_child_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return ReminderG<LaterWake::Keep, false>::compose(w, wire<Quote>(w, x));
        }
    };

    using Prices = TSD<Int, TS<Int>>;

    template <bool Mesh>
    struct KeyedHostG
    {
        static constexpr auto name = "wake_keyed_host_g";
        static Port<TS<Int>> compose(Wiring &w, Port<Prices> xs)
        {
            auto mapped = [&] {
                if constexpr (Mesh) { return wire<stdlib::mesh_>(w, fn<KeyedChildG>(), xs).template as<Prices>(); }
                else { return wire<stdlib::map_>(w, fn<KeyedChildG>(), xs).template as<Prices>(); }
            }();
            return wire<stdlib::getitem_>(w, mapped, Int{2}).template as<TS<Int>>();
        }
    };

    // A combiner with its own alarms that fails on a new zero operand. It
    // publishes only when an operand changes, so an alarm alone wakes no
    // other combiner.
    struct Combiner
    {
        static constexpr auto name = "wake_combiner";
        static void start(NodeScheduler scheduler)
        {
            REQUIRE(scheduler.schedule(MIN_TD, std::string{"first"}));
            REQUIRE(scheduler.schedule(MIN_TD * 3, std::string{"next"}));
        }

        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, NodeScheduler scheduler, Out<TS<Int>> out,
                         NodeView self)
        {
            probe_parent_host(self);
            if ((lhs.modified() && lhs.value() == 0) || (rhs.modified() && rhs.value() == 0))
            {
                trace.thrown.push_back(self.instance_identity());
                throw std::runtime_error("quote divides by zero");
            }
            if (scheduler.is_scheduled_now()) { trace.reminder.push_back(offset_of(scheduler.now())); }
            if (lhs.modified() || rhs.modified()) { out.set(lhs.value() + rhs.value()); }
        }
    };

    template <bool Ordered>
    struct ReduceHostG
    {
        static constexpr auto name = "wake_reduce_host_g";
        static Port<TS<Int>> compose(Wiring &w, Port<Prices> xs)
        {
            if constexpr (Ordered)
            {
                auto zero = wire<stdlib::const_, TS<Int>>(w, Int{100});
                return wire<stdlib::reduce_>(w, fn<Combiner>(), xs, zero, Bool{false}).template as<TS<Int>>();
            }
            else { return wire<stdlib::reduce_>(w, fn<Combiner>(), xs).template as<TS<Int>>(); }
        }
    };

    // The legacy capture of a keyed host, with the throwing node's input
    // values in its activation back trace.
    template <typename G, typename Input>
    struct LegacyCaptureOf
    {
        static constexpr auto name = "wake_legacy_capture_of";
        static Port<TS<Int>> compose(Wiring &w, Port<Input> x)
        {
            auto result = try_except_<G>(w, ErrorCaptureOptions{.capture_values = true}, x);
            return wire<LegacyReport>(w, result.template as<Result>());
        }
    };

    template <typename G, typename Input>
    struct CaptureOf
    {
        static constexpr auto name = "wake_capture_of";
        static Port<TS<Int>> compose(Wiring &w, Port<Input> x)
        {
            auto result = try_except_<G>(w, ErrorCaptureOptions{.canonical_errors = true}, x);
            return wire<Report>(w, result.template as<CanonicalResult>());
        }
    };

    // A child with one distant alarm, notified by every tick of x. The price
    // ranks the map after the quote, which fails on each zero.
    struct DistantAlarm
    {
        static constexpr auto name = "wake_distant_alarm";
        static void start(NodeScheduler scheduler)
        {
            ++trace.starts;
            REQUIRE(scheduler.schedule(MIN_TD * 50));
        }

        static void stop() { ++trace.stops; }

        static void eval(In<"x", TS<Int>> x, In<"price", TS<Int>, InputValidity::Unchecked> price,
                         NodeScheduler scheduler, Out<TS<Int>> out)
        {
            static_cast<void>(x);
            if (scheduler.is_scheduled_now())
            {
                trace.reminder.push_back(offset_of(scheduler.now()));
                out.set(price.value() * 10 + 1);
            }
        }
    };

    struct DistantMapG
    {
        static constexpr auto name = "wake_distant_map_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto price = wire<Quote>(w, x);
            auto mapped = wire<stdlib::map_>(w, fn<DistantAlarm>(), x, price, arg<"__keys__">(MapKeys::compose(w)))
                              .template as<Prices>();
            return wire<stdlib::getitem_>(w, mapped, Int{7}).template as<TS<Int>>();
        }
    };

    // DistantMapG with its keys as an input, so a test can remove and re-add
    // the key of a child a failed pass skipped.
    struct KeyedDistantMapG
    {
        static constexpr auto name = "wake_keyed_distant_map_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x, Port<TSS<Int>> keys)
        {
            auto price = wire<Quote>(w, x);
            auto mapped = wire<stdlib::map_>(w, fn<DistantAlarm>(), x, price, arg<"__keys__">(keys))
                              .template as<Prices>();
            return wire<stdlib::getitem_>(w, mapped, Int{7}).template as<TS<Int>>();
        }
    };

    struct CaptureKeyedDistantMapG
    {
        static constexpr auto name = "wake_capture_keyed_distant_map_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x, Port<TSS<Int>> keys)
        {
            auto result = try_except_<KeyedDistantMapG>(w, ErrorCaptureOptions{.canonical_errors = true}, x, keys);
            return wire<Report>(w, result.template as<CanonicalResult>());
        }
    };

    // A dynamic-TSL map_ whose per-index children quote the element, summed
    // so the capture has a TS<Int> to wrap.
    using PriceList = TSL<TS<Int>>;

    struct QuoteChild
    {
        static constexpr auto name = "wake_quote_child";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<Quote>(w, x); }
    };

    struct SumQuotes
    {
        static constexpr auto name = "wake_sum_quotes";
        static void eval(In<"l", PriceList, InputValidity::Unchecked> l, Out<TS<Int>> out)
        {
            Int total = 0;
            for (std::size_t index = 0; index < l.size(); ++index)
            {
                if (l[index].valid()) { total += l[index].value(); }
            }
            out.set(total);
        }
    };

    struct ListHostG
    {
        static constexpr auto name = "wake_list_host_g";
        static Port<TS<Int>> compose(Wiring &w, Port<PriceList> xs)
        {
            DeferredSubGraph child;
            child.boundary = boundary_of<QuoteChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<QuoteChild>(live); };
            child.checkpoint_signature = "wake-list-host-v1";
            return wire<SumQuotes>(w, Port<PriceList>{w, compiled::map_(w, xs.erased(), {}, std::move(child))});
        }
    };

    // A keyed host inside a mesh instance, whose child pauses on a peer
    // instance and throws once resumed (hgraph#2269). An operand of 1000 or
    // more names a peer: instance 1001 answers 0, any other answers 2. A
    // smaller operand is its own value, and its request is the settled peer 1000.
    struct PeerOf
    {
        static constexpr auto name = "wake_peer_of";
        static void eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            const Int peer = x.value() >= 1000 ? x.value() : 1000;
            if (!out.valid() || out.value().checked_as<Int>() != peer) { out.set(peer); }
        }
    };

    struct Resolve
    {
        static constexpr auto name = "wake_resolve";
        static void eval(In<"x", TS<Int>> x, In<"peer", TS<Int>> peer, Out<TS<Int>> out)
        {
            if (x.value() >= 1000) { out.set(peer.value()); }
            else if (x.modified()) { out.set(x.value()); }
        }
    };

    struct OperandG
    {
        static constexpr auto name = "wake_operand_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return wire<Resolve>(w, x, stdlib::mesh_ref<TS<Int>>(w, wire<PeerOf>(w, x)));
        }
    };

    struct PausingChildG
    {
        static constexpr auto name = "wake_pausing_child_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return KeyedChildG::compose(w, OperandG::compose(w, x));
        }
    };

    // A reduction whose combiner reads an outer input keeps its due combiners
    // in a heap of their own.
    template <bool Captured>
    struct PausingCombinerG
    {
        static constexpr auto name = "wake_pausing_combiner_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto operand = OperandG::compose(w, rhs);
            if constexpr (Captured)
            {
                operand = wire<stdlib::add_>(w, operand, context::get<TS<Int>>(w, "wake_bias")).template as<TS<Int>>();
            }
            return wire<Combiner>(w, lhs, operand);
        }
    };

    enum class PausingHost { Map, ListMap, Reduce, CapturedReduce, OrderedReduce };

    struct SumPrices
    {
        static constexpr auto name = "wake_sum_prices";
        static void eval(In<"d", Prices, InputValidity::Unchecked> d, Out<TS<Int>> out)
        {
            Int total = 0;
            for (const auto &[key, child] : d.valid_items()) { total += child.value(); }
            out.set(total);
        }
    };

    // A peer instance answers from its key, every other from its host.
    struct InstanceValue
    {
        static constexpr auto name = "wake_instance_value";
        static void eval(In<"key", TS<Int>> key, In<"own", TS<Int>, InputValidity::Unchecked> own, Out<TS<Int>> out)
        {
            if (key.value() >= 1000)
            {
                if (key.modified()) { out.set(key.value() == 1001 ? 0 : 2); }
            }
            else if (own.valid() && own.modified()) { out.set(own.value()); }
        }
    };

    template <PausingHost Host>
    using PausingInput = std::conditional_t<Host == PausingHost::ListMap, PriceList, Prices>;

    template <PausingHost Host>
    struct PausingInstanceG
    {
        static constexpr auto name = "wake_pausing_instance_g";
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<PausingInput<Host>> xs)
        {
            auto own = [&]() -> Port<TS<Int>> {
                if constexpr (Host == PausingHost::Map)
                {
                    return wire<SumPrices>(w, wire<stdlib::map_>(w, fn<PausingChildG>(), xs).template as<Prices>());
                }
                else if constexpr (Host == PausingHost::ListMap)
                {
                    return wire<SumQuotes>(
                        w, Port<PriceList>{w, compiled::map_(w, xs.erased(), {}, compile_subgraph<PausingChildG>(w))});
                }
                else if constexpr (Host == PausingHost::Reduce)
                {
                    return wire<stdlib::reduce_>(w, fn<PausingCombinerG<false>>(), xs).template as<TS<Int>>();
                }
                else if constexpr (Host == PausingHost::CapturedReduce)
                {
                    context::scope<"wake_bias"> bias{w, wire<stdlib::const_, TS<Int>>(w, Int{0})};
                    return Port<TS<Int>>{w, compiled::reduce_(w, xs.erased(), compile_subgraph<PausingCombinerG<true>>(w))};
                }
                else
                {
                    auto zero = wire<stdlib::const_, TS<Int>>(w, Int{100});
                    return wire<stdlib::reduce_>(w, fn<PausingCombinerG<false>>(), xs, zero, Bool{false}).template as<TS<Int>>();
                }
            }();
            return wire<InstanceValue>(w, key, own);
        }
    };

    template <PausingHost Host>
    struct PausingMeshG
    {
        static constexpr auto name = "wake_pausing_mesh_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, PausingInput<Host>>> xs)
        {
            auto mesh = wire<stdlib::mesh_>(w, fn<PausingInstanceG<Host>>(), xs).template as<Prices>();
            return wire<stdlib::getitem_>(w, mesh, Int{1}).template as<TS<Int>>();
        }
    };
}  // namespace wake_2252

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

TEST_CASE("error handling: a captured map child failure names the node that raised, not a nested_ host (hgraph#2259)")
{
    using namespace hgraph;
    using namespace hgraph::testing;

    stdlib::register_standard_operators();

    // Key 1 fails inside a nested_ in its child graph; key 0 evaluates
    // healthily at another tick and key 2 beside the failure.
    const auto lhs = values<Value>(dict_delta<Int, TS<Int>>({{0, 10}}),
                                   dict_delta<Int, TS<Int>>({{1, 9}, {2, 8}}));
    const auto rhs = values<Value>(dict_delta<Int, TS<Int>>({{0, 2}}),
                                   dict_delta<Int, TS<Int>>({{1, 0}, {2, 4}}));

    CHECK_OUTPUT(eval_node<MappedNestedErrorSignaturesGraph>(lhs, rhs),
                 values<Value>(none, dict_delta<Int, TS<Str>>({{1, "divide_or_throw"s}})));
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

TEST_CASE("error handling: a captured failure keeps a skipped nested child's later wake (hgraph#2252)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::LaterWake;
    using wake_2252::OuterG;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    const auto input = values<Int>(2, 0);
    const auto run = [&]<LaterWake Later, bool Independent, int Depth>() {
        wake_2252::reset(Depth);
        const auto result = eval_node<OuterG<Later, Independent, Depth>>(input);
        // The child is started once and kept: no retry, restart or extra stop.
        CHECK(trace.starts == 1);
        CHECK(trace.stops == 1);
        return result;
    };

    // Depth 0 is the single-boundary control: the reminder sits in the
    // failed graph itself. Depth 1 is the HGL two-boundary case and depth 2
    // relays the deadline through one more enclosing graph. Depth -1 fails
    // inside an uncaptured nested_ that also holds the reminder.
    const auto keep = [&]<int Depth>() {
        CAPTURE(Depth);
        // The 1us alarm is retired without a call; the 3us alarm runs once
        // with the last good price (6) and the first delivery count.
        CHECK_OUTPUT((run.template operator()<LaterWake::Keep, false, Depth>()), values<Int>(none, -1, none, 61));
        CHECK(trace.reminder == std::vector<Int>{0, 3});
    };
    keep.template operator()<-1>();
    keep.template operator()<0>();
    keep.template operator()<1>();
    keep.template operator()<2>();
    keep.template operator()<3>();

    const auto independent = [&]<int Depth>() {
        CAPTURE(Depth);
        CHECK_OUTPUT((run.template operator()<LaterWake::Keep, true, Depth>()), values<Int>(none, -1, none, 61));
        CHECK(trace.reminder == std::vector<Int>{0, 3});
        // A scheduled sibling inside the child and a scheduled node beside
        // it each lose only the alarm due on the failed pass.
        CHECK(trace.sibling == std::vector<Int>{2});
        CHECK(trace.parent == std::vector<Int>{2});
    };
    independent.template operator()<-1>();
    independent.template operator()<0>();
    independent.template operator()<1>();
    independent.template operator()<2>();
    independent.template operator()<3>();

    const auto replaced = [&]<int Depth>() {
        CAPTURE(Depth);
        CHECK_OUTPUT((run.template operator()<LaterWake::Replace, false, Depth>()),
                     values<Int>(none, -1, none, none, none, 61));
        CHECK(trace.reminder == std::vector<Int>{0, 5});
    };
    replaced.template operator()<-1>();
    replaced.template operator()<0>();
    replaced.template operator()<1>();
    replaced.template operator()<2>();
    replaced.template operator()<3>();

    const auto cancelled = [&]<int Depth>() {
        CAPTURE(Depth);
        // Nothing is left to wake: the run ends with the failed pass.
        CHECK_OUTPUT((run.template operator()<LaterWake::Cancel, false, Depth>()), values<Int>(none, -1));
        CHECK(trace.reminder == std::vector<Int>{0});
    };
    cancelled.template operator()<-1>();
    cancelled.template operator()<0>();
    cancelled.template operator()<1>();
    cancelled.template operator()<2>();
    cancelled.template operator()<3>();
}

TEST_CASE("error handling: a legacy capture names the node that raised, at any nested depth (hgraph#2253)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::LaterWake;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    const auto input = values<Int>(2, 0);
    const auto run = [&]<int Depth>() {
        CAPTURE(Depth);
        wake_2252::reset(Depth);
        // Depth 0 is the direct-child control; -1 fails inside an uncaptured nested_.
        CHECK_OUTPUT((eval_node<wake_2252::LegacyOuterG<LaterWake::Keep, false, Depth>>(input)),
                     values<Int>(none, -1, none, 61));
        REQUIRE(trace.legacy.size() == 1);
        const auto &error = trace.legacy.front();
        CHECK(error.signature_name == "wake_quote");
        CHECK(error.wiring_path.find("wake_quote") != std::string::npos);
        CHECK(error.error_msg == "quote divides by zero");
        CHECK(error.at == MIN_ST + MIN_TD);
        // The #2252 wake assertions hold: one start and stop, the 3us wake kept.
        CHECK(trace.starts == 1);
        CHECK(trace.stops == 1);
        CHECK(trace.reminder == std::vector<Int>{0, 3});
    };
    run.template operator()<0>();
    run.template operator()<-1>();
    run.template operator()<2>();
}

TEST_CASE("error handling: a captured failure between a nested child's deadlines keeps both (hgraph#2252)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::LaterWake;
    using wake_2252::OuterG;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    const auto between = [&]<int Depth>() {
        CAPTURE(Depth);
        wake_2252::reset(Depth, MIN_ST + MIN_TD * 2);
        // The 1us wake runs before the failure, the 3us wake after it.
        CHECK_OUTPUT((eval_node<OuterG<LaterWake::Keep, true, Depth>>(values<Int>(2, none, 0))),
                     values<Int>(none, 61, -1, 62));
        CHECK(trace.reminder == std::vector<Int>{0, 1, 3});
        CHECK(trace.sibling == std::vector<Int>{1});
        CHECK(trace.parent == std::vector<Int>{1});
        CHECK(trace.starts == 1);
        CHECK(trace.stops == 1);
    };
    between.template operator()<-1>();
    between.template operator()<0>();
    between.template operator()<1>();
    between.template operator()<2>();
    between.template operator()<3>();
}

TEST_CASE("error handling: a captured failure keeps a future-only wake and a coincident input (hgraph#2252)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::LaterWake;
    using wake_2252::OuterG;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    const auto check = [&]<int Depth>() {
        CAPTURE(Depth);
        // Core #665's shape: the only wake is in the future when the first
        // price fails, so nothing is due on the failed pass. The reminder
        // runs once at 3us and sees no price. A map_ skipped on its first
        // pass has created no child yet, so depth 3 has no reminder here.
        // At depths 1 and 2 the reminder is in a nested graph that the failed
        // pass never ran, and its start scheduled a first evaluation, which
        // accepts an unset price: it is kept one step (hgraph#2434).
        if constexpr (Depth != 3)
        {
            wake_2252::reset(Depth, MIN_ST);
            CHECK_OUTPUT((eval_node<OuterG<LaterWake::Only, false, Depth>>(values<Int>(0))),
                         values<Int>(-1, none, none, -101));
            CHECK(trace.reminder == (Depth > 0 ? std::vector<Int>{1, 3} : std::vector<Int>{3}));
            CHECK(trace.starts == 1);
            CHECK(trace.stops == 1);

            // With no failure the same first evaluation runs at once.
            wake_2252::reset(Depth, MIN_ST);
            static_cast<void>(eval_node<OuterG<LaterWake::Only, false, Depth>>(values<Int>(1)));
            CHECK(trace.reminder == std::vector<Int>{0, 3});
        }

        // A new price at the later deadline: one call delivers both.
        wake_2252::reset(Depth);
        CHECK_OUTPUT((eval_node<OuterG<LaterWake::Keep, false, Depth>>(values<Int>(2, 0, none, 3))),
                     values<Int>(none, -1, none, 41));
        CHECK(trace.reminder == std::vector<Int>{0, 3});
        CHECK(trace.starts == 1);
        CHECK(trace.stops == 1);
    };
    check.template operator()<-1>();
    check.template operator()<0>();
    check.template operator()<1>();
    check.template operator()<2>();
    check.template operator()<3>();
}

TEST_CASE("error handling: an interrupted keyed host keeps its unreached children's later wakes (hgraph#2252)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    // The failure is raised inside a host's child; the capture names that
    // child's node, not the host (hgraph#2259).
    const auto reset = [](std::string node = "wake_quote") {
        trace = {};
        trace.failure_node = std::move(node);
    };
    const auto prices = [](std::initializer_list<std::pair<Int, Int>> first,
                           std::initializer_list<std::pair<Int, Int>> second, std::size_t gap = 1) {
        std::vector<std::optional<Value>> ticks{dict_delta<Int, TS<Int>>(first)};
        for (std::size_t index = 1; index < gap; ++index) { ticks.emplace_back(); }
        ticks.emplace_back(dict_delta<Int, TS<Int>>(second));
        return ticks;
    };

    SECTION("map_ and mesh_")
    {
        // Key 1's child fails at 1us. The host had drained key 2's due entry
        // and never reached it; both children run once at 3us.
        const auto input = prices({{1, 2}, {2, 2}}, {{1, 0}});
        reset();
        CHECK_OUTPUT((eval_node<wake_2252::CaptureOf<wake_2252::KeyedHostG<false>, wake_2252::Prices>>(input)),
                     values<Int>(none, -1, none, 61));
        CHECK(trace.reminder == std::vector<Int>{0, 0, 3, 3});
        CHECK(trace.starts == 2);
        CHECK(trace.stops == 2);
        reset();
        CHECK_OUTPUT((eval_node<wake_2252::CaptureOf<wake_2252::KeyedHostG<true>, wake_2252::Prices>>(input)),
                     values<Int>(none, -1, none, 61));
        CHECK(trace.reminder == std::vector<Int>{0, 0, 3, 3});
        CHECK(trace.starts == 2);
        CHECK(trace.stops == 2);
    }

    SECTION("associative reduce with a sparse tick at the later deadline")
    {
        // Leaf 2 fails its combiner at 1us before the deeper-first pass
        // reaches the other leaf pair. At 3us only leaf 3 ticks, yet every
        // combiner's alarm is delivered once.
        auto input = prices({{0, 1}, {1, 1}, {2, 1}, {3, 1}}, {{2, 0}});
        input.emplace_back();
        input.emplace_back(dict_delta<Int, TS<Int>>({{3, 5}}));
        reset("wake_combiner");
        CHECK_OUTPUT((eval_node<wake_2252::CaptureOf<wake_2252::ReduceHostG<false>, wake_2252::Prices>>(input)),
                     values<Int>(4, -1, none, 7));
        CHECK(trace.reminder == std::vector<Int>{3, 3, 3});
    }

    SECTION("ordered reduce")
    {
        // Link 1 fails at 1us after link 0 took its alarm; links 2 and 3 are
        // not reached. Every link takes its 3us alarm once, the failed link too.
        const auto input = prices({{0, 1}, {1, 1}, {2, 1}, {3, 1}}, {{1, 0}});
        reset("wake_combiner");
        CHECK_OUTPUT((eval_node<wake_2252::CaptureOf<wake_2252::ReduceHostG<true>, wake_2252::Prices>>(input)),
                     values<Int>(104, -1));
        CHECK(trace.reminder == std::vector<Int>{1, 3, 3, 3, 3});
    }
}

TEST_CASE("error handling: a keyed host's failure names the child instance that raised (hgraph#2259)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    const auto tick = [](std::initializer_list<std::pair<Int, Int>> changes) {
        return std::optional<Value>{dict_delta<Int, TS<Int>>(changes)};
    };

    // Two failures, one pass each, in different children. Each is raised
    // beside a sibling that took a healthy evaluation at the same time, so a
    // lookup that picked a child by time rather than by what failed would
    // name the wrong instance. The canonical diagnostic and the legacy
    // NodeError both name the instance that threw, with the original message,
    // the phase and the failure tick.
    const auto check = [&]<typename G, typename Input = wake_2252::Prices>(
                           const std::vector<std::optional<Value>> &input, const std::string &node,
                           const std::string &first_input, const std::string &second_input) {
        CAPTURE(node);
        // No evaluation is told a child failed while it runs or just before it
        // throws, and after the capture has cleaned up no host still reports a
        // failed child, though each still holds its evaluating-child record.
        const auto no_stale_failure = [] {
            CHECK(trace.probed > 0);
            CHECK(trace.probed_failed == 0);
            CHECK(trace.hosts_seen > 0);
            CHECK(trace.retired_failed == 0);
        };

        wake_2252::reset(1);
        trace.failure_at = MAX_DT;  // each failure is checked against its own tick below
        trace.failure_node = node;
        trace.probe = true;
        static_cast<void>(eval_node<wake_2252::CaptureOf<G, Input>>(input));
        REQUIRE(trace.nodes.size() == 2);
        CHECK(trace.node_times == std::vector<DateTime>{MIN_ST + MIN_TD, MIN_ST + MIN_TD * 2});
        // The diagnostic of each tick names the exact instance that threw on it,
        // read from the same run: not just the right name, nor the other instance.
        REQUIRE(trace.thrown.size() == 2);
        CHECK(trace.thrown[0] != trace.thrown[1]);
        CHECK(trace.nodes[0] == node + "@" + std::to_string(trace.thrown[0]));
        CHECK(trace.nodes[1] == node + "@" + std::to_string(trace.thrown[1]));
        no_stale_failure();

        wake_2252::reset(1);
        trace.probe = true;
        static_cast<void>(eval_node<wake_2252::LegacyCaptureOf<G, Input>>(input));
        no_stale_failure();
        REQUIRE(trace.legacy.size() == 2);
        const std::vector<std::string> inputs{first_input, second_input};
        for (std::size_t index = 0; index < 2; ++index)
        {
            CAPTURE(index);
            const auto &error = trace.legacy[index];
            CHECK(error.signature_name == node);
            CHECK(error.wiring_path.find(node) != std::string::npos);
            CHECK(error.error_msg == "quote divides by zero");
            CHECK(error.at == MIN_ST + MIN_TD * static_cast<Int>(index + 1));
            // The back trace starts at the node that raised and shows the
            // zero it was handed, which no healthy sibling held.
            CHECK(error.back_trace.rfind(node + "[", 0) == 0);
            CHECK(error.back_trace.find(inputs[index]) != std::string::npos);
        }
    };

    SECTION("map_ and mesh_")
    {
        // Key 2 fails after key 1 evaluated; then key 1 fails before key 2.
        std::vector<std::optional<Value>> input{tick({{1, 2}, {2, 2}}), tick({{1, 3}, {2, 0}}), tick({{1, 0}, {2, 5}})};
        check.template operator()<wake_2252::KeyedHostG<false>>(input, "wake_quote", "*x*: value=0", "*x*: value=0");
        check.template operator()<wake_2252::KeyedHostG<true>>(input, "wake_quote", "*x*: value=0", "*x*: value=0");
    }

    SECTION("dynamic list map_")
    {
        const auto list = [](std::initializer_list<std::pair<std::size_t, Int>> changes) {
            return std::optional<Value>{dynamic_list_delta<TS<Int>>(changes, {}, 2)};
        };
        std::vector<std::optional<Value>> input{list({{0, 2}, {1, 2}}), list({{0, 3}, {1, 0}}), list({{0, 0}, {1, 5}})};
        check.template operator()<wake_2252::ListHostG, wake_2252::PriceList>(input, "wake_quote", "*x*: value=0",
                                                                              "*x*: value=0");
    }

    SECTION("associative reduce")
    {
        // The pair (2, 3) fails on its lhs, then the pair (0, 1) on its rhs.
        std::vector<std::optional<Value>> input{tick({{0, 1}, {1, 1}, {2, 1}, {3, 1}}), tick({{0, 2}, {2, 0}}),
                                                tick({{1, 0}, {3, 7}})};
        check.template operator()<wake_2252::ReduceHostG<false>>(input, "wake_combiner", "*lhs*: value=0",
                                                                 "*rhs*: value=0");
    }

    SECTION("ordered reduce")
    {
        // Link 1 fails, then link 2.
        std::vector<std::optional<Value>> input{tick({{0, 1}, {1, 1}, {2, 1}, {3, 1}}), tick({{1, 0}}), tick({{2, 0}})};
        check.template operator()<wake_2252::ReduceHostG<true>>(input, "wake_combiner", "*rhs*: value=0",
                                                                "*rhs*: value=0");
    }
}

TEST_CASE("error handling: repeated failed passes deliver a skipped map child's deadline once (hgraph#2252)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    // Every tick after the first notifies the child and fails before the map
    // runs. The child's one deadline at 50us is delivered once, and the run
    // ends there.
    for (const std::size_t failures : {1U, 10U, 40U})
    {
        CAPTURE(failures);
        std::vector<std::optional<Int>> input{Int{2}};
        input.resize(failures + 1, Int{0});
        wake_2252::reset(1);
        trace.failure_at = MAX_DT;  // one failure on every pass
        const auto result =
            eval_node<wake_2252::CaptureOf<wake_2252::DistantMapG, TS<Int>>>(input);
        std::vector<std::optional<Int>> expected(failures + 1);
        for (std::size_t index = 1; index <= failures; ++index) { expected[index] = Int{-1}; }
        expected.resize(51);
        expected[50] = Int{61};
        CHECK_OUTPUT(result, expected);
        CHECK(trace.reminder == std::vector<Int>{50});
        CHECK(trace.starts == 1);
        CHECK(trace.stops == 1);
    }
}

TEST_CASE("error handling: a skipped child's registration retires with its key and its slot is reused (hgraph#2252)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    // A failure at 1us skips the map, and cleanup registers key 7's child
    // again at its 50us deadline. Removing the key at 3us stops the child; the
    // root expires the retired graph's outputs at the next cycle (4us), found
    // from its header alone. Re-adding the key at 5us builds a new child in
    // the same slot, whose own deadline (55us) is the only one delivered.
    const auto x = values<Int>(2, 0, none, none, 3, 3);
    const auto keys = values<Value>(set_delta<Int>({Int{7}}, {}), none, none, set_delta<Int>({}, {Int{7}}), none,
                                    set_delta<Int>({Int{7}}, {}));
    wake_2252::reset(1);
    const auto result = eval_node<wake_2252::CaptureKeyedDistantMapG>(x, keys);
    REQUIRE(result.size() == 56);
    CHECK(result[1] == std::optional<Int>{-1});
    CHECK(result[55] == std::optional<Int>{41});
    CHECK(trace.reminder == std::vector<Int>{55});
    CHECK(trace.starts == 2);
    CHECK(trace.stops == 2);
}

namespace abandoned_pass
{
    using namespace hgraph;

    using Dict = TSD<Int, TS<Int>>;

    struct Risky
    {
        static constexpr auto name = "abandoned_risky";
        static void eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (x.value() < 0) { throw std::runtime_error("negative"); }
            out.set(x.value());
        }
    };

    struct Add
    {
        static constexpr auto name = "abandoned_add";
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    struct Digits
    {
        static constexpr auto name = "abandoned_digits";
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() * 10 + rhs.value());
        }
    };

    enum class Host { Map, Mesh, Reduce, Ordered };

    // The keyed host ranks after ``risky``, so it is skipped when that raises.
    template <Host H>
    struct SkippedG
    {
        static constexpr auto name = "abandoned_skipped_g";
        static auto compose(Wiring &w, Port<TS<Int>> x, Port<Dict> d)
        {
            auto risky = wire<Risky>(w, x);
            if constexpr (H == Host::Map) { return wire<stdlib::map_>(w, fn<Add>(), d, risky).template as<Dict>(); }
            else if constexpr (H == Host::Mesh)
            {
                return wire<stdlib::mesh_>(w, fn<Add>(), d, risky).template as<Dict>();
            }
            else if constexpr (H == Host::Reduce)
            {
                return wire<stdlib::reduce_>(w, fn<Add>(), d, risky).template as<TS<Int>>();
            }
            else { return wire<stdlib::reduce_>(w, fn<Digits>(), d, risky, Bool{false}).template as<TS<Int>>(); }
        }
    };

    struct PickDict
    {
        static constexpr auto name = "abandoned_pick_dict";
        static void eval(In<"first", TS<Bool>> first, In<"a", REF<Dict>> a, In<"b", REF<Dict>> b, Out<REF<Dict>> out)
        {
            out.set(first.value() ? a.value() : b.value());
        }
    };

    struct RiskyMapG
    {
        static constexpr auto name = "abandoned_risky_map_g";
        static Port<Dict> compose(Wiring &w, Port<TS<Bool>> first, Port<Dict> a, Port<Dict> b)
        {
            return wire<stdlib::map_>(w, fn<Risky>(), wire<PickDict>(w, first, a, b)).template as<Dict>();
        }
    };

    struct RiskyExprFn
    {
        static constexpr auto name = "abandoned_risky_expr_fn";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val, Port<TS<Int>> link)
        {
            auto dep  = stdlib::mesh_ref<TS<Int>>(w, link);
            auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
            auto base = wire<stdlib::default_>(w, dep, zero).as<TS<Int>>();
            return wire<Add>(w, wire<Risky>(w, val), base);
        }
    };

    struct RiskyMeshG
    {
        static constexpr auto name = "abandoned_risky_mesh_g";
        static Port<Dict> compose(Wiring &w, Port<Dict> val, Port<Dict> link, Port<TSS<Int>> keys)
        {
            return wire<stdlib::mesh_>(w, fn<RiskyExprFn>(), val, link, arg<"__keys__">(keys)).template as<Dict>();
        }
    };

    // Pass a value on, after ``earlier`` has had its turn in the cycle.
    struct LinkAfter
    {
        static constexpr auto name = "abandoned_link_after";
        static void eval(In<"earlier", TS<Int>, InputActivity::Passive>, In<"link", TS<Int>> link, Out<TS<Int>> out)
        {
            out.set(link.value());
        }
    };
    struct RiskyAfter
    {
        static constexpr auto name = "abandoned_risky_after";
        static void eval(In<"earlier", TS<Int>, InputActivity::Passive>, In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (x.value() < 0) { throw std::runtime_error("negative"); }
            out.set(x.value());
        }
    };

    // ``RiskyExprFn`` with two links. ``InTurn``: ``val`` is checked after the
    // first is read and before the second is.
    template <bool InTurn>
    struct RiskyTwoLinkFn
    {
        static constexpr auto name = "abandoned_risky_two_link_fn";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            auto       zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
            const auto read = [&](Port<TS<Int>> link) {
                return wire<stdlib::default_>(w, stdlib::mesh_ref<TS<Int>>(w, link), zero).template as<TS<Int>>();
            };
            auto first = read(a);
            if constexpr (InTurn)
            {
                auto risky = wire<RiskyAfter>(w, first, val);
                return wire<Add>(w, wire<Add>(w, risky, first), read(wire<LinkAfter>(w, risky, b)));
            }
            else { return wire<Add>(w, wire<Add>(w, wire<Risky>(w, val), first), read(b)); }
        }
    };

    template <bool InTurn>
    struct RiskyTwoLinkMeshG
    {
        static constexpr auto name = "abandoned_risky_two_link_mesh_g";
        static Port<Dict> compose(Wiring &w, Port<Dict> val, Port<Dict> a, Port<Dict> b, Port<TSS<Int>> keys)
        {
            return wire<stdlib::mesh_>(w, fn<RiskyTwoLinkFn<InTurn>>(), val, a, b, arg<"__keys__">(keys))
                .template as<Dict>();
        }
    };

    // Field 0 of the capture is its error, field 1 the output of ``G``.
    template <typename G, std::size_t Field, typename Out, typename... In>
    struct CapturedField
    {
        static constexpr auto name = "abandoned_captured_field";
        static Port<Out> compose(Wiring &w, Port<In>... in)
        {
            const WiringPortRef captured = try_except_<G>(w, in...).erased();
            return Port<Out>{w, subgraph_wiring_detail::tsb_field_ref(captured, Field, ts_type<Out>())};
        }
    };

    struct CountTicks
    {
        static constexpr auto name = "abandoned_count_ticks";
        static void eval(In<"error", TS<NodeError>>, State<Int> count, Out<TS<Int>> out)
        {
            count.set(count.get() + 1);
            out.set(count.get());
        }
    };

    // The number of errors the capture has published, at each one.
    template <typename G, typename... In>
    struct CapturedErrorCount
    {
        static constexpr auto name = "abandoned_captured_error_count";
        static Port<TS<Int>> compose(Wiring &w, Port<In>... in)
        {
            return wire<CountTicks>(w, CapturedField<G, 0, TS<NodeError>, In...>::compose(w, in...));
        }
    };

    // Acts only on a new value, so its first evaluation counts only if the
    // input reads as sampled then.
    struct FreshOnly
    {
        static constexpr auto name = "abandoned_fresh_only";
        static void eval(In<"x", TS<Int>> x, Out<TS<Int>> out)
        {
            if (!x.modified()) { return; }
            if (x.value() < 0) { throw std::runtime_error("negative"); }
            out.set(x.value());
        }
    };

    struct FreshAdd
    {
        static constexpr auto name = "abandoned_fresh_add";
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            if (!lhs.modified() && !rhs.modified()) { return; }
            if (lhs.value() < 0 || rhs.value() < 0) { throw std::runtime_error("negative"); }
            out.set(lhs.value() + rhs.value());
        }
    };

    struct FreshDigits
    {
        static constexpr auto name = "abandoned_fresh_digits";
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            if (!lhs.modified() && !rhs.modified()) { return; }
            if (rhs.value() < 0) { throw std::runtime_error("negative"); }
            out.set(lhs.value() * 10 + rhs.value());
        }
    };

    // The sum of the members it was told were added.
    struct AddedSum
    {
        static constexpr auto name = "abandoned_added_sum";
        static void eval(In<"x", TSS<Int>> x, Out<TS<Int>> out)
        {
            Int total = 0;
            for (const Int member : x.added()) { total += member; }
            if (total < 0) { throw std::runtime_error("negative"); }
            out.set(total);
        }
    };

    // Publishes only on the alarm that its start asks for.
    struct StartAlarm
    {
        static constexpr auto name = "abandoned_start_alarm";
        static void start(NodeScheduler scheduler)
        {
            REQUIRE(scheduler.schedule(scheduler.now(), std::string{"first"}));
            REQUIRE(scheduler.schedule(scheduler.now() + MIN_TD * 2, std::string{"second"}));
        }
        static void eval(In<"x", TS<Int>> x, NodeScheduler scheduler, Out<TS<Int>> out)
        {
            if (x.value() < 0) { throw std::runtime_error("negative"); }
            if (scheduler.is_scheduled_now()) { out.set(x.value() + (out.valid() ? Int{100} : Int{0})); }
        }
    };

    struct FreshChildG
    {
        static constexpr auto name = "abandoned_fresh_child_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<FreshOnly>(w, x); }
    };

    struct GuardedFresh
    {
        static constexpr auto name = "abandoned_guarded_fresh";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto guarded = try_except_<FreshChildG>(w, x).erased();
            auto value   = Port<TS<Int>>{w, subgraph_wiring_detail::tsb_field_ref(guarded, 1, ts_type<TS<Int>>())};
            return wire<Add>(w, wire<Risky>(w, x), value);
        }
    };

    template <typename Child, typename In_ = Dict>
    struct MapOf
    {
        static constexpr auto name = "abandoned_map_of";
        static Port<Dict> compose(Wiring &w, Port<In_> d)
        {
            return wire<stdlib::map_>(w, fn<Child>(), d).template as<Dict>();
        }
    };

    using Sets = TSD<Int, TSS<Int>>;

    struct PickSets
    {
        static constexpr auto name = "abandoned_pick_sets";
        static void eval(In<"first", TS<Bool>> first, In<"a", REF<Sets>> a, In<"b", REF<Sets>> b, Out<REF<Sets>> out)
        {
            out.set(first.value() ? a.value() : b.value());
        }
    };

    struct MapOfPickedSets
    {
        static constexpr auto name = "abandoned_map_of_picked_sets";
        static Port<Dict> compose(Wiring &w, Port<TS<Bool>> first, Port<Sets> a, Port<Sets> b)
        {
            return wire<stdlib::map_>(w, fn<AddedSum>(), wire<PickSets>(w, first, a, b)).template as<Dict>();
        }
    };

    struct MeshOfFresh
    {
        static constexpr auto name = "abandoned_mesh_of_fresh";
        static Port<Dict> compose(Wiring &w, Port<Dict> d)
        {
            return wire<stdlib::mesh_>(w, fn<FreshOnly>(), d).template as<Dict>();
        }
    };

    struct ReduceOfFresh
    {
        static constexpr auto name = "abandoned_reduce_of_fresh";
        static Port<TS<Int>> compose(Wiring &w, Port<Dict> d)
        {
            return wire<stdlib::reduce_>(w, fn<FreshAdd>(), d).template as<TS<Int>>();
        }
    };

    struct OrderedOfFresh
    {
        static constexpr auto name = "abandoned_ordered_of_fresh";
        static Port<TS<Int>> compose(Wiring &w, Port<Dict> d)
        {
            auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
            return wire<stdlib::reduce_>(w, fn<FreshDigits>(), d, zero, Bool{false}).template as<TS<Int>>();
        }
    };

    using List = TSL<TS<Int>>;

    struct ListTotal
    {
        static constexpr auto name = "abandoned_list_total";
        static void eval(In<"l", List, InputValidity::Unchecked> l, Out<TS<Int>> out)
        {
            Int total = 0;
            for (std::size_t index = 0; index < l.size(); ++index)
            {
                if (l[index].valid()) { total += l[index].value(); }
            }
            out.set(total);
        }
    };

    struct ListOfFresh
    {
        static constexpr auto name = "abandoned_list_of_fresh";
        static Port<TS<Int>> compose(Wiring &w, Port<List> l)
        {
            auto mapped = compiled::map_(w, l.erased(), {}, compile_subgraph<FreshChildG>(w));
            return wire<ListTotal>(w, Port<List>{w, std::move(mapped)});
        }
    };

    // Raises on ``Bad``. It ranks after ``after``, and runs only for ``x``.
    template <Int Bad>
    struct RaiseOn
    {
        static constexpr auto name = "abandoned_raise_on";
        static void eval(In<"x", TS<Int>> x, In<"after", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>,
                         Out<TS<Int>> out)
        {
            if (x.value() == Bad) { throw std::runtime_error("bad"); }
            out.set(x.value());
        }
    };

    // Copies its input, and ranks after ``after``.
    struct Third
    {
        static constexpr auto name = "abandoned_third";
        static void eval(In<"x", TS<Int>> x, In<"after", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>,
                         Out<TS<Int>> out)
        {
            if (x.modified()) { out.set(x.value()); }
        }
    };

    struct Relay
    {
        static constexpr auto name = "abandoned_relay";
        static void eval(In<"x", TS<Int>> x, Out<TS<Int>> out) { out.set(x.value()); }
    };

    // The set {x, 100}, then {x', 100}.
    struct Members
    {
        static constexpr auto name = "abandoned_members";
        static void eval(In<"x", TS<Int>> x, Out<TSS<Int>> out)
        {
            std::vector<Value> old;
            for (const auto &member : out.values()) { old.emplace_back(member); }
            auto mutation = out.begin_mutation(out.evaluation_time());
            for (const Value &member : old) { if (member.view().checked_as<Int>() != 100) { (void)mutation.remove(member.view()); } }
            (void)mutation.add(Value{x.value()}.view());
            (void)mutation.add(Value{Int{100}}.view());
        }
    };

    struct ThirdSum
    {
        static constexpr auto name = "abandoned_third_sum";
        static void eval(In<"x", TSS<Int>> x, In<"after", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>,
                         Out<TS<Int>> out)
        {
            Int total = 0;
            for (const Int member : x.added()) { total += member; }
            out.set(total);
        }
    };

    // Asks at its start for an alarm now and one two steps later.
    struct ThirdAlarm
    {
        static constexpr auto name = "abandoned_third_alarm";
        static void start(NodeScheduler scheduler)
        {
            REQUIRE(scheduler.schedule(scheduler.now(), std::string{"first"}));
            REQUIRE(scheduler.schedule(scheduler.now() + MIN_TD * 2, std::string{"second"}));
        }
        static void eval(In<"x", TS<Int>> x, In<"after", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>,
                         NodeScheduler scheduler, Out<TS<Int>> out)
        {
            if (scheduler.is_scheduled_now()) { out.set(x.value() + (out.valid() ? Int{100} : Int{0})); }
        }
    };

    template <typename Last>
    struct Partial
    {
        static constexpr auto name = "abandoned_partial";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<Last>(w, x, wire<RaiseOn<-2>>(w, x, x)); }
    };

    template <typename Before, typename Last>
    struct PartialAfter
    {
        static constexpr auto name = "abandoned_partial_after";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            auto before = wire<Before>(w, x);
            auto ranked = wire<stdlib::valid>(w, before);
            auto after  = wire<stdlib::convert, TS<Int>>(w, ranked).template as<TS<Int>>();
            return wire<Last>(w, before, wire<RaiseOn<-2>>(w, x, after));
        }
    };

    struct NeverSet
    {
        static constexpr auto name = "abandoned_never_set";
        static void eval(In<"x", TS<Int>>, Out<TS<Int>>) {}
    };

    // Runs on any wake, also while ``x`` has no value.
    struct ThirdUnchecked
    {
        static constexpr auto name = "abandoned_third_unchecked";
        static void eval(In<"x", TS<Int>, InputActivity::Active, InputValidity::Unchecked> x,
                         In<"after", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>, Out<TS<Int>> out)
        {
            out.set(x.valid() ? x.value() : Int{-100});
        }
    };

    // The cycles in which each node of each mesh instance ran, by node name.
    struct InstanceRuns : LifecycleObserver
    {
        std::map<const void *, std::map<std::string, std::vector<Int>>> graphs;

        void on_before_node_evaluation(const NodeView &node) override
        {
            const auto graph = node.graph();
            if (graph.is_root() || !graph.as_nested().parent_node().is<MeshNodeView>()) { return; }
            graphs[graph.data()][std::string{node.schema()->name()}].push_back((graph.evaluation_time() - MIN_ST) / MIN_TD + 1);
        }
    };

    struct TwoRaise
    {
        static constexpr auto name = "abandoned_two_raise";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return wire<Third>(w, x, wire<RaiseOn<-2>>(w, x, wire<RaiseOn<-2>>(w, x, x)));
        }
    };

    struct MapOfLate
    {
        static constexpr auto name = "abandoned_map_of_late";
        struct Child
        {
            static constexpr auto name = "abandoned_late_child";
            static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>, Port<TS<Int>> late)
            {
                return wire<Third>(w, late, wire<RaiseOn<-2>>(w, late, late));
            }
        };
        static Port<Dict> compose(Wiring &w, Port<Dict> d, Port<TS<Int>> late)
        {
            return wire<stdlib::map_>(w, fn<Child>(), d, late).template as<Dict>();
        }
    };

    struct SwitchOfPartial
    {
        static constexpr auto name = "abandoned_switch_of_partial";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> x)
        {
            return wire<stdlib::switch_, TS<Int>>(
                       w, key, stdlib::switch_cases({{Value{Int{1}}, fn<Relay>()}}, fn<Partial<Third>>()), x)
                .template as<TS<Int>>();
        }
    };
}  // namespace abandoned_pass

TEST_CASE("error handling: a keyed host skipped by a captured failure sees the keys it missed (hgraph#2377)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace abandoned_pass;

    stdlib::register_standard_operators();
    const auto tick = [](std::initializer_list<std::pair<Int, Int>> changes, std::initializer_list<Int> removed = {}) {
        return std::optional<Value>{dict_delta<Int, TS<Int>>(changes, removed)};
    };

    SECTION("map_ and mesh_")
    {
        // Cycle 2 raises, adds key 2 and removes key 9. In cycle 3 the key set
        // changes again, so its own delta cannot name what was missed.
        const auto x = values<Int>(0, -1, 0, none);
        const std::vector<std::optional<Value>> d{tick({{1, 1}, {9, 9}}), tick({{2, 2}}, {9}), tick({{1, 5}, {3, 3}}),
                                                  tick({{2, 4}})};
        const auto expected = values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {9, 9}}), none,
                                            dict_delta<Int, TS<Int>>({{1, 5}, {2, 2}, {3, 3}}, {9}),
                                            dict_delta<Int, TS<Int>>({{2, 4}}));
        CHECK_OUTPUT((eval_node<CapturedField<SkippedG<Host::Map>, 1, Dict, TS<Int>, Dict>>(x, d)), expected);
        CHECK_OUTPUT((eval_node<CapturedField<SkippedG<Host::Mesh>, 1, Dict, TS<Int>, Dict>>(x, d)), expected);
    }

    SECTION("map_: the source erased the removed key's slot before the next pass")
    {
        const auto x = values<Int>(0, -1, -1, 0);
        const std::vector<std::optional<Value>> d{tick({{1, 1}, {9, 9}}), tick({}, {9}), tick({{3, 3}}), tick({{4, 4}})};
        CHECK_OUTPUT((eval_node<CapturedField<SkippedG<Host::Map>, 1, Dict, TS<Int>, Dict>>(x, d)),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {9, 9}}), none, none,
                                   dict_delta<Int, TS<Int>>({{1, 1}, {3, 3}, {4, 4}}, {9})));
    }

    SECTION("reduce")
    {
        const std::vector<std::optional<Value>> d{tick({{1, 1}, {8, 8}, {9, 9}}), tick({{2, 2}}, {9}), tick({{1, 5}}),
                                                  tick({{2, 3}})};
        CHECK_OUTPUT((eval_node<CapturedField<SkippedG<Host::Reduce>, 1, TS<Int>, TS<Int>, Dict>>(
                         values<Int>(0, -1, none, none), d)),
                     values<Int>(18, none, 15, 16));
    }

    SECTION("ordered reduce, woken by its zero alone")
    {
        const std::vector<std::optional<Value>> grown{tick({{0, 1}, {1, 2}}), tick({{2, 3}})};
        CHECK_OUTPUT((eval_node<CapturedField<SkippedG<Host::Ordered>, 1, TS<Int>, TS<Int>, Dict>>(
                         values<Int>(0, -1, 0, 7), grown)),
                     values<Int>(12, none, 123, 7123));
        const std::vector<std::optional<Value>> shrunk{tick({{0, 1}, {1, 2}, {2, 3}}), tick({}, {2})};
        CHECK_OUTPUT((eval_node<CapturedField<SkippedG<Host::Ordered>, 1, TS<Int>, TS<Int>, Dict>>(
                         values<Int>(0, -1, 0, 7), shrunk)),
                     values<Int>(123, none, 12, 712));
    }
}

TEST_CASE("error handling: a map_ interrupted while its source moves rebinds every child (hgraph#2376)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace abandoned_pass;

    stdlib::register_standard_operators();
    // Cycle 2 moves the map from a to b. Key 1 raises there before key 2 is
    // rebound. Key 2 then follows b and ignores a, and the failure is not repeated.
    const auto first = values<Bool>(true, false, none, none);
    const auto a = values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}), none, none, dict_delta<Int, TS<Int>>({{2, 3}}));
    const auto b = values<Value>(dict_delta<Int, TS<Int>>({{1, -1}, {2, 20}}), none, dict_delta<Int, TS<Int>>({{2, 21}}), none);
    CHECK_OUTPUT((eval_node<CapturedField<RiskyMapG, 1, Dict, TS<Bool>, Dict, Dict>>(first, a, b)),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}), none, dict_delta<Int, TS<Int>>({{2, 21}}), none));
    CHECK_OUTPUT((eval_node<CapturedErrorCount<RiskyMapG, TS<Bool>, Dict, Dict>>(first, a, b)), values<Int>(none, 1, none, none));
}

TEST_CASE("error handling: a mesh_ requester runs again after its dependency failed (hgraph#2267)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace abandoned_pass;

    stdlib::register_standard_operators();
    // Cycle 2: 1 requests 2 for the first time and waits; 2 raises and then has
    // nothing to do (its key is published with no value). Cycle 3 ticks 1 alone. Cycle 4 moves 1 to a healthy key.
    const auto val = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}), dict_delta<Int, TS<Int>>({{2, -1}}),
                                   dict_delta<Int, TS<Int>>({{1, 20}}), dict_delta<Int, TS<Int>>({{3, 5}}));
    const auto link = values<Value>(dict_delta<Int, TS<Int>>({}), dict_delta<Int, TS<Int>>({{1, 2}}), none,
                                    dict_delta<Int, TS<Int>>({{1, 3}}));
    const auto keys = values<Value>(set_delta<Int>({1}, {}), none, none, none);
    CHECK_OUTPUT((eval_node<CapturedField<RiskyMeshG, 1, Dict, Dict, Dict, TSS<Int>>>(val, link, keys)),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}), dict_delta<Int, TS<Int>>({}),
                               dict_delta<Int, TS<Int>>({{1, 20}}), dict_delta<Int, TS<Int>>({{1, 25}, {3, 5}})));
    CHECK_OUTPUT((eval_node<CapturedErrorCount<RiskyMeshG, Dict, Dict, TSS<Int>>>(val, link, keys)), values<Int>(none, 1, none, none));
}

TEST_CASE("error handling: a mesh_ wait and a half-made link do not outlive the failed pass (hgraph#2267, hgraph#2375)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace abandoned_pass;

    stdlib::register_standard_operators();
    const auto dict = [](std::initializer_list<std::pair<Int, Int>> changes) {
        return dict_delta<Int, TS<Int>>(changes);
    };
    const auto check = [](const auto &val, const auto &link, const auto &keys, const auto &expected) {
        CHECK_OUTPUT((eval_node<CapturedField<RiskyMeshG, 1, Dict, Dict, Dict, TSS<Int>>>(val, link, keys)), expected);
        CHECK_OUTPUT((eval_node<CapturedErrorCount<RiskyMeshG, Dict, Dict, TSS<Int>>>(val, link, keys)),
                     val.size() == 3 ? values<Int>(none, 1, none) : values<Int>(none, 1, none, none));
    };

    SECTION("a tick of another key, and then of the dependency")
    {
        // Cycle 2: 1 moves to 2, which is new, and waits; 2 raises. Cycle 3
        // ticks 4 alone. Cycle 4 gives 2 a value, which 1 follows.
        check(values<Value>(dict({{1, 10}, {4, 40}}), dict({{2, -1}}), dict({{4, 41}}), dict({{2, 7}})),
              values<Value>(dict({}), dict({{1, 2}}), none, none),
              values<Value>(set_delta<Int>({1, 4}, {}), none, none, none),
              values<Value>(dict({{1, 10}, {4, 40}}), dict({}), dict({{4, 41}}), dict({{2, 7}, {1, 17}})));
    }
    SECTION("a link corrected after a real cycle")
    {
        // Cycle 2: 2 asks for 1, which reads it, and that raises. Cycle 3
        // corrects 2, which must not first wait for 1.
        check(values<Value>(dict({{1, 100}, {2, 10}, {3, 1}}), none, none),
              values<Value>(dict({{1, 2}}), dict({{2, 1}}), dict({{2, 3}})),
              values<Value>(set_delta<Int>({1, 2, 3}, {}), none, none),
              values<Value>(dict({{1, 110}, {2, 10}, {3, 1}}), none, dict({{1, 111}, {2, 11}})));
    }
    SECTION("a link asked for in the failed pass, and reversed after it")
    {
        // Cycle 2: 1 asks for 2 and waits, and 2 raises. In cycle 3, 2 asks for
        // 1, which must not still be waiting for 2.
        check(values<Value>(dict({{0, 0}, {1, 10}, {2, 20}}), dict({{2, -1}}), dict({{2, 7}})),
              values<Value>(dict({}), dict({{1, 2}}), dict({{1, 0}, {2, 1}})),
              values<Value>(set_delta<Int>({0, 1, 2}, {}), none, none),
              values<Value>(dict({{0, 0}, {1, 10}, {2, 20}}), none, dict({{1, 10}, {2, 17}})));
    }
    SECTION("links that were being reversed")
    {
        // Cycle 2: 1 -> 2 becomes 2 -> 1. 2 asks for 1, which sets 1's old link
        // aside; 3 then raises, before 1 has run. Cycle 3 ticks 3 alone.
        // Cycle 4 ticks 1, which no longer reads 2, and 2 follows it.
        check(values<Value>(dict({{0, 0}, {1, 10}, {2, 20}, {3, 30}}), dict({{3, -1}}), dict({{3, 31}}), dict({{1, 11}})),
              values<Value>(dict({{1, 2}}), dict({{1, 0}, {2, 1}}), none, none),
              values<Value>(set_delta<Int>({0, 1, 2, 3}, {}), none, none, none),
              values<Value>(dict({{0, 0}, {1, 30}, {2, 20}, {3, 30}}), none, dict({{1, 10}, {2, 30}, {3, 31}}),
                            dict({{1, 11}, {2, 31}})));
    }
}

TEST_CASE("error handling: each read a mesh_ instance has of one key is asked again after a failed pass (hgraph#2498)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace abandoned_pass;

    stdlib::register_standard_operators();
    const auto dict = [](std::initializer_list<std::pair<Int, Int>> changes) {
        return dict_delta<Int, TS<Int>>(changes);
    };
    const auto run = []<bool InTurn>(std::bool_constant<InTurn>, const auto &val, const auto &a, const auto &b,
                                     const auto &keys) {
        return eval_node<CapturedField<RiskyTwoLinkMeshG<InTurn>, 1, Dict, Dict, Dict, Dict, TSS<Int>>>(val, a, b, keys);
    };

    SECTION("both were being reversed")
    {
        // Cycle 2: both links from 1 to 2 move to 0, and 2 asks for 1, which
        // sets them aside. 3 then raises, before 1 has run.
        CHECK_OUTPUT(run(std::false_type{},
                         values<Value>(dict({{0, 0}, {1, 10}, {2, 20}, {3, 30}}), dict({{3, -1}}), dict({{3, 31}}),
                                       dict({{1, 11}})),
                         values<Value>(dict({{1, 2}}), dict({{1, 0}, {2, 1}})),
                         values<Value>(dict({{1, 2}}), dict({{1, 0}})), values<Value>(set_delta<Int>({0, 1, 2, 3}, {}))),
                     values<Value>(dict({{0, 0}, {1, 50}, {2, 20}, {3, 30}}), none, dict({{1, 10}, {2, 30}, {3, 31}}),
                                   dict({{1, 11}, {2, 31}})));
    }
    SECTION("one was answered in the next pass, which failed before the other")
    {
        // Cycle 2: 1's second link moves to the new key 4 and waits, and 4
        // raises. Cycle 3: its first link moves to 4 too and reads it, and then
        // 1 raises. Cycle 4 ticks 1 alone.
        CHECK_OUTPUT(run(std::true_type{},
                         values<Value>(dict({{1, 10}, {2, 20}}), dict({{4, -1}}), dict({{1, -1}, {4, 7}}), dict({{1, 11}})),
                         values<Value>(dict({{1, 2}}), none, dict({{1, 4}})),
                         values<Value>(dict({{1, 2}}), dict({{1, 4}})), values<Value>(set_delta<Int>({1, 2}, {}))),
                     values<Value>(dict({{1, 50}, {2, 20}}), dict({}), dict({{4, 7}}), dict({{1, 25}})));
    }
}

TEST_CASE("error handling: a resumed child that throws leaves its keyed host's next pass a fresh one (hgraph#2269)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using wake_2252::PausingHost;
    using wake_2252::trace;

    stdlib::register_standard_operators();
    // At 1us an earlier child takes its alarm, a later one pauses on peer
    // 1001, the peer settles, and the later child throws on its answer. The
    // capture is outside the mesh. At 3us every child's alarm runs once.
    const auto run = [&]<PausingHost Host>(const std::vector<std::optional<Value>> &input, std::string node) {
        using Input = TSD<Int, wake_2252::PausingInput<Host>>;
        trace = {};
        trace.failure_node = std::move(node);
        static_cast<void>(eval_node<wake_2252::CaptureOf<wake_2252::PausingMeshG<Host>, Input>>(input));
        CHECK(trace.nodes.size() == 1);
    };
    const auto prices = [](std::initializer_list<std::pair<Int, Int>> changes) {
        return std::optional<Value>{dict_delta<Int, wake_2252::Prices>({{1, dict_delta<Int, TS<Int>>(changes)}})};
    };

    SECTION("map_")
    {
        run.operator()<PausingHost::Map>({prices({{1, 3}, {2, 3}}), prices({{2, 1001}})}, "wake_quote");
        CHECK(trace.reminder == std::vector<Int>{0, 0, 1, 3, 3});
        CHECK(trace.starts == 2);
        CHECK(trace.stops == 2);
    }

    SECTION("map_ reconciles a key added after the failure")
    {
        run.operator()<PausingHost::Map>({prices({{1, 3}, {2, 3}}), prices({{2, 1001}}), prices({{3, 4}})}, "wake_quote");
        // Key 3 starts at 2us and takes its own alarms at 3us and 5us.
        CHECK(trace.reminder == std::vector<Int>{0, 0, 1, 2, 3, 3, 3, 5});
        CHECK(trace.starts == 3);
        CHECK(trace.stops == 3);
    }

    SECTION("dynamic list map_")
    {
        const auto list = [](std::initializer_list<std::pair<std::size_t, Int>> changes) {
            return std::optional<Value>{
                dict_delta<Int, wake_2252::PriceList>({{1, dynamic_list_delta<TS<Int>>(changes, {}, 2)}})};
        };
        run.operator()<PausingHost::ListMap>({list({{0, 3}, {1, 3}}), list({{1, 1001}})}, "wake_quote");
        CHECK(trace.reminder == std::vector<Int>{0, 0, 1, 3, 3});
        CHECK(trace.starts == 2);
        CHECK(trace.stops == 2);
    }

    SECTION("associative reduce")
    {
        // The pair (2, 3) runs first and takes its alarm; the pair (0, 1) throws.
        run.operator()<PausingHost::Reduce>({prices({{0, 1}, {1, 1}, {2, 1}, {3, 1}}), prices({{1, 1001}})},
                                            "wake_combiner");
        CHECK(trace.reminder == std::vector<Int>{1, 3, 3, 3});
    }

    SECTION("associative reduce with a captured input")
    {
        run.operator()<PausingHost::CapturedReduce>({prices({{0, 1}, {1, 1}, {2, 1}, {3, 1}}), prices({{1, 1001}})},
                                                    "wake_combiner");
        CHECK(trace.reminder == std::vector<Int>{1, 3, 3, 3});
    }

    SECTION("ordered reduce")
    {
        // Link 0 takes its alarm; link 1 throws before links 2 and 3 run.
        run.operator()<PausingHost::OrderedReduce>({prices({{0, 1}, {1, 1}, {2, 1}, {3, 1}}), prices({{1, 1001}})},
                                                   "wake_combiner");
        CHECK(trace.reminder == std::vector<Int>{1, 3, 3, 3, 3});
    }
}

TEST_CASE("error handling: the nodes that a graph's failed first pass never reached run one step later (hgraph#2454)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace abandoned_pass;

    stdlib::register_standard_operators();
    const auto tick = [](std::initializer_list<std::pair<Int, Int>> changes, std::initializer_list<Int> removed = {}) {
        return std::optional<Value>{dict_delta<Int, TS<Int>>(changes, removed)};
    };
    const auto out = [](std::initializer_list<std::pair<Int, Int>> changes) { return dict_delta<Int, TS<Int>>(changes); };
    // Child 2 is new in cycle 2, where a node before its last one raises.
    const std::vector<std::optional<Value>> fresh{tick({{1, 1}}), tick({{2, -2}}), none, none};
    const auto kept = values<Value>(out({{1, 1}}), out({}), out({{2, -2}}), none);

    SECTION("map_: the last node reads the child's own input")
    {
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<Partial<Third>>, 1, Dict, Dict>>(fresh)), kept);
        CHECK_OUTPUT((eval_node<CapturedErrorCount<MapOf<Partial<Third>>, Dict>>(fresh)), values<Int>(none, 1, none, none));
    }

    SECTION("map_: the last node was due only because an earlier node published")
    {
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<PartialAfter<Relay, Third>>, 1, Dict, Dict>>(fresh)), kept);
        // The earlier node publishes again in the cycle of the kept evaluation.
        const std::vector<std::optional<Value>> again{tick({{1, 1}}), tick({{2, -2}}), tick({{2, 5}}), none};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<PartialAfter<Relay, Third>>, 1, Dict, Dict>>(again)),
                     values<Value>(out({{1, 1}}), out({}), out({{2, 5}}), none));
    }

    SECTION("map_: the last node follows the changes of a set that an earlier node publishes")
    {
        using G = MapOf<PartialAfter<Members, ThirdSum>>;
        CHECK_OUTPUT((eval_node<CapturedField<G, 1, Dict, Dict>>(fresh)),
                     values<Value>(out({{1, 101}}), out({}), out({{2, 98}}), none));
        const std::vector<std::optional<Value>> again{tick({{1, 1}}), tick({{2, -2}}), tick({{2, 5}}), none};
        CHECK_OUTPUT((eval_node<CapturedField<G, 1, Dict, Dict>>(again)),
                     values<Value>(out({{1, 101}}), out({}), out({{2, 105}}), none));
    }

    SECTION("map_: the kept pass fails too, at a node between the two")
    {
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<TwoRaise>, 1, Dict, Dict>>(fresh)),
                     values<Value>(out({{1, 1}}), out({}), none, out({{2, -2}})));
        CHECK_OUTPUT((eval_node<CapturedErrorCount<MapOf<TwoRaise>, Dict>>(fresh)), values<Int>(none, 1, 2, none));
    }

    SECTION("map_: an earlier node raises again in the kept pass")
    {
        // Cycle 3 ticks the first node, which raises again. No pass has
        // reached the second or the last, so both are kept again.
        const std::vector<std::optional<Value>> d{tick({{1, 1}}), tick({{2, -2}}), tick({{2, -2}}), none, none};
        CHECK_OUTPUT((eval_node<CapturedErrorCount<MapOf<TwoRaise>, Dict>>(d)), values<Int>(none, 1, 2, 3, none));
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<TwoRaise>, 1, Dict, Dict>>(d)),
                     values<Value>(out({{1, 1}}), out({}), none, none, out({{2, -2}})));
    }

    SECTION("map_: a graph that has completed a pass keeps nothing")
    {
        const std::vector<std::optional<Value>> d{tick({{1, 1}}), tick({{1, -2}}), none, tick({{1, 3}})};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<PartialAfter<Relay, Third>>, 1, Dict, Dict>>(d)),
                     values<Value>(out({{1, 1}}), none, none, out({{1, 3}})));
    }

    SECTION("map_: a node that was not due, because its input has no value, does not run")
    {
        // Child 2 raises before its last node. The pass never comes to child 3.
        const std::vector<std::optional<Value>> d{tick({{1, 1}}), tick({{2, -2}, {3, 3}}), none, none};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<PartialAfter<NeverSet, ThirdUnchecked>>, 1, Dict, Dict>>(d)),
                     values<Value>(out({}), out({}), none, none));
    }

    SECTION("map_: the alarms that the last node's start asked for")
    {
        // The due one is kept for one step later. The other keeps its time.
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<Partial<ThirdAlarm>>, 1, Dict, Dict>>(
                         std::vector<std::optional<Value>>{tick({{2, -2}}), none, none, none})),
                     values<Value>(out({}), out({{2, -2}}), out({{2, 98}}), none));
    }

    SECTION("map_: the first pass comes later than the start")
    {
        // Both children start in cycle 1 with nothing to do. In cycle 2 child 1
        // raises, and its last node is kept. The pass never comes to child 2,
        // which loses the tick (hgraph#2252).
        CHECK_OUTPUT((eval_node<CapturedField<MapOfLate, 1, Dict, Dict, TS<Int>>>(
                         std::vector<std::optional<Value>>{tick({{1, 10}, {2, 20}})}, values<Int>(none, -2, none, none))),
                     values<Value>(out({}), none, out({{1, -2}}), none));
    }

    SECTION("a new switch_ branch")
    {
        CHECK_OUTPUT((eval_node<CapturedField<SwitchOfPartial, 1, TS<Int>, TS<Int>, TS<Int>>>(
                         values<Int>(1, 2, none, none), values<Int>(7, -2, none, none))),
                     values<Int>(7, none, -2, none));
    }

    SECTION("the first cycle of a try_except_ child")
    {
        CHECK_OUTPUT((eval_node<CapturedField<Partial<Third>, 1, TS<Int>, TS<Int>>>(values<Int>(-2, none, none))),
                     values<Int>(none, -2, none));
    }

    SECTION("a new mesh_ instance that waits when the pass fails")
    {
        // Cycle 2: 5 is new and waits for 6, which raises. In cycle 3, 5 has two
        // reasons to run: its kept evaluation, and the end of its wait. It must
        // run once, also when 6 has work there and 5 has to follow it.
        const bool ticks = GENERATE(false, true);
        CAPTURE(ticks);
        InstanceRuns runs;
        CHECK_OUTPUT((eval_node_with_options<CapturedField<RiskyMeshG, 1, Dict, Dict, Dict, TSS<Int>>>(
                         {.observer = &runs},
                         values<Value>(out({{1, 10}}), out({{5, 50}, {6, -1}}), ticks ? out({{6, 7}}) : out({}), none),
                         values<Value>(out({}), out({{5, 6}}), none, none),
                         values<Value>(set_delta<Int>({1}, {}), set_delta<Int>({5}, {}), none, none))),
                     values<Value>(out({{1, 10}}), out({}), ticks ? out({{5, 57}, {6, 7}}) : out({{5, 50}}), none));
        // Only 5 has a link, so only its requesting node ever runs.
        std::size_t requesters = 0;
        for (auto &[graph, nodes] : runs.graphs)
        {
            if (!nodes.contains("mesh_subscribe")) { continue; }
            ++requesters;
            CHECK(nodes["abandoned_risky"] == std::vector<Int>{2});
            CHECK(nodes["mesh_subscribe"] == std::vector<Int>{2, 3});
            CHECK(nodes["abandoned_add"] == std::vector<Int>{3});
        }
        CHECK(requesters == 1);
    }
}

TEST_CASE("error handling: a child that a failed pass created and never ran runs one step later (hgraph#2434)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace abandoned_pass;

    stdlib::register_standard_operators();
    const auto tick = [](std::initializer_list<std::pair<Int, Int>> changes, std::initializer_list<Int> removed = {}) {
        return std::optional<Value>{dict_delta<Int, TS<Int>>(changes, removed)};
    };
    const auto out = [](std::initializer_list<std::pair<Int, Int>> changes) { return dict_delta<Int, TS<Int>>(changes); };
    // Cycle 2: child 1 raises, child 3 was due, and child 2 is new. Child 2
    // runs in cycle 3, in which nothing ticks. Child 3 has run before, so its
    // wake is retired with the pass.
    const std::vector<std::optional<Value>> one_failure{tick({{1, 1}, {3, 3}}), tick({{1, -1}, {2, 2}, {3, 9}}), none,
                                                        tick({{3, 4}})};
    const auto expected = values<Value>(out({{1, 1}, {3, 3}}), out({}), out({{2, 2}}),
                                        out({{3, 4}}));

    SECTION("map_")
    {
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<FreshOnly>, 1, Dict, Dict>>(one_failure)), expected);
        CHECK_OUTPUT((eval_node<CapturedErrorCount<MapOf<FreshOnly>, Dict>>(one_failure)), values<Int>(none, 1, none, none));
    }

    SECTION("mesh_") { CHECK_OUTPUT((eval_node<CapturedField<MeshOfFresh, 1, Dict, Dict>>(one_failure)), expected); }

    SECTION("map_: the next pass fails too")
    {
        const std::vector<std::optional<Value>> d{tick({{1, 1}}), tick({{1, -1}, {2, 2}}), tick({{1, -2}}), none, none};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<FreshOnly>, 1, Dict, Dict>>(d)),
                     values<Value>(out({{1, 1}}), out({}), none, out({{2, 2}}), none));
    }

    SECTION("map_: the key leaves before the child runs")
    {
        const std::vector<std::optional<Value>> d{tick({{1, 1}}), tick({{1, -1}, {2, 2}}), tick({{1, 5}}, {2}), none};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<FreshOnly>, 1, Dict, Dict>>(d)),
                     values<Value>(out({{1, 1}}), out({}), out({{1, 5}}), none));
    }

    SECTION("map_: a child that follows a set by its changes is told every member")
    {
        const auto sets = [](std::initializer_list<std::pair<Int, Value>> changes) {
            return std::optional<Value>{dict_delta<Int, TSS<Int>>(changes)};
        };
        const std::vector<std::optional<Value>> d{sets({{1, set_delta<Int>({1}, {})}}),
                                                  sets({{1, set_delta<Int>({-5}, {})}, {2, set_delta<Int>({3, 4}, {})}}),
                                                  sets({{2, set_delta<Int>({6}, {4})}}), none};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<AddedSum, Sets>, 1, Dict, Sets>>(d)),
                     values<Value>(out({{1, 1}}), out({}), out({{2, 9}}), none));
        // The map moves to another source in the cycle in which child 2 runs.
        const std::vector<std::optional<Value>> other{sets({{1, set_delta<Int>({1}, {})}, {2, set_delta<Int>({4, 8}, {})}})};
        CHECK_OUTPUT((eval_node<CapturedField<MapOfPickedSets, 1, Dict, TS<Bool>, Sets, Sets>>(
                         values<Bool>(true, none, false), std::vector<std::optional<Value>>{d[0], d[1]}, other)),
                     values<Value>(out({{1, 1}}), out({}),
                                   out({{1, 0}, {2, 12}})));
    }

    SECTION("map_: the alarms that the child's start asked for")
    {
        // The due one is kept for one step later. The other keeps its time.
        const std::vector<std::optional<Value>> d{tick({{1, 1}}), none, none, tick({{1, -1}, {2, 2}}), none, none};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<StartAlarm>, 1, Dict, Dict>>(d)),
                     values<Value>(out({{1, 1}}), none, out({{1, 101}}),
                                   out({}), out({{2, 2}}),
                                   out({{2, 102}})));
    }

    SECTION("map_: a graph nested in the child")
    {
        const std::vector<std::optional<Value>> d{tick({{1, 1}}), tick({{1, -1}, {2, 2}}), none};
        CHECK_OUTPUT((eval_node<CapturedField<MapOf<GuardedFresh>, 1, Dict, Dict>>(d)),
                     values<Value>(out({{1, 2}}), out({}), out({{2, 4}})));
    }

    SECTION("dynamic list map_")
    {
        const std::vector<std::optional<Value>> l{std::optional<Value>{dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1)},
                                                  std::optional<Value>{dynamic_list_delta<TS<Int>>({{0, -1}, {1, 2}}, {}, 2)},
                                                  none};
        CHECK_OUTPUT((eval_node<CapturedField<ListOfFresh, 1, TS<Int>, List>>(l)), values<Int>(1, none, 3));
    }

    SECTION("reduce")
    {
        // Leaf 6 needs a new combiner above the pair (4, 5), which raises first.
        const std::vector<std::optional<Value>> d{tick({{0, 1}, {1, 1}, {2, 1}, {3, 1}, {4, 1}, {5, 1}}),
                                                  tick({{6, 7}, {4, -1}}), none};
        CHECK_OUTPUT((eval_node<CapturedField<ReduceOfFresh, 1, TS<Int>, Dict>>(d)), values<Int>(6, none, 13));
    }

    SECTION("ordered reduce")
    {
        const std::vector<std::optional<Value>> d{tick({{0, 1}, {1, 2}}), tick({{1, -1}, {2, 3}}), none};
        CHECK_OUTPUT((eval_node<CapturedField<OrderedOfFresh, 1, TS<Int>, Dict>>(d)), values<Int>(12, none, 123));
    }
}
