#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_STREAM_IMPL_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_STREAM_IMPL_H

#include <hgraph/types/value/value_hash.h>
#include <hgraph/lib/std/lifted_kernels.h>
#include <hgraph/lib/std/operators/stream.h>
#include <hgraph/types/operator_type_resolution.h>
#include <hgraph/lib/std/operators/arithmetic.h>    // sub_ / div_ (rolling_average)
#include <hgraph/lib/std/operators/collection.h>
#include <hgraph/lib/std/operators/comparison.h>    // min_ / eq_ (rolling_average)
#include <hgraph/lib/std/operators/control.h>       // if_then_else (rolling_average)
#include <hgraph/lib/std/operators/conversion.h>    // const_ / default_ / cast_ (rolling_average)
#include <hgraph/lib/std/operators/impl/tsl_itemwise_impl.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/lib/std/value_util.h>  // ResolvedBindings (start-resolved)
#include <hgraph/types/primitive_types.h>
#include <hgraph/types/static_node.h>
#include <hgraph/runtime/checkpoint_scalars.h>
#include <hgraph/runtime/service_node.h>
#include <hgraph/runtime/node_checkpoint.h>
#include <hgraph/manifest/schema_descriptor.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value_callable.h>

#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <cmath>
#include <deque>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    namespace stream_impl_detail
    {
        /** Stream position counters are LOOPBACK state — they decide which
            future ticks pass — so they are RecordableState: replay restarting
            them at zero changed which ticks passed (audit 2026-08-15). */
        [[nodiscard]] inline Int recorded_index(const RecordableState<TS<Int>> &seen)
        {
            return seen.valid() ? seen.value().checked_as<Int>() : Int{0};
        }

        // Endpoint state and the scheduler image contain the complete progress
        // of every schedule overload. Scalar configuration is part of identity.
        inline const NodeCheckpointOps &schedule_checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{
                .supported = true,
                .signature_impl = +[](const NodeBuilder &builder) {
                    manifest::CanonicalWriter writer;
                    writer.varint(1);
                    sign_scalar_configuration(writer, builder);
                    const auto &bytes = writer.bytes();
                    return std::string{reinterpret_cast<const char *>(bytes.data()), bytes.size()};
                },
            };
            return ops;
        }

        // ----- TSW: to_window + window aggregates --------------------------

        /** to_window(ts, period, min_window_period): push each tick into a
            size-based TSW (the TSW data layer handles eviction + validity). */
        struct to_window_impl
        {
            static constexpr auto name = "to_window";

            static auto defaults() { return std::tuple{arg<"min_window_period">(Int{0})}; }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return time_series_arg_matches<AnyTS>(context, 0);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *schema = time_series_schema_at_as<AnyTS>(context, 0);
                const Int  *period = context.scalar_as<Int>("period");
                if (schema == nullptr || period == nullptr) { return; }
                const Int *min_period = context.scalar_as<Int>("min_window_period");
                if (*period <= 0)
                {
                    throw std::invalid_argument("to_window: period must be positive");
                }
                if (min_period != nullptr && (*min_period < 0 || *min_period > *period))
                {
                    throw std::invalid_argument(
                        "to_window: min_window_period must be between zero and period");
                }
                // hgraph: an unset minimum IS the period - the window's value
                // stays invalid until it holds a full period of ticks.
                const auto minimum = min_period != nullptr && *min_period > 0
                                         ? static_cast<std::size_t>(*min_period)
                                         : static_cast<std::size_t>(*period);
                bind_output(resolution,
                            TypeRegistry::instance().tsw(schema->value_schema,
                                                         static_cast<std::size_t>(*period), minimum));
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Scalar<"period", Int>,
                             Scalar<"min_window_period", Int>, Out<TsVar<"__out__">> out)
            {
                const auto &erased   = static_cast<const TSOutputView &>(out);
                auto        window   = erased.as_window();
                auto        mutation = window.begin_mutation(erased.evaluation_time());
                mutation.push(ts.base().value());
            }
        };

        /**
         * Resettable tick-count TSW. Reset is processed before a simultaneous
         * source tick, so the resulting window begins with the current value.
         */
        struct to_window_reset_impl : to_window_impl
        {
            static constexpr auto name = "to_window_reset";

            static void eval(In<"ts", TS<ScalarVar<"T">>, InputValidity::Unchecked> ts,
                             Scalar<"period", Int>,
                             Scalar<"min_window_period", Int>,
                             In<"reset", SIGNAL, InputValidity::Unchecked> reset,
                             Out<TsVar<"__out__">> out)
            {
                const auto &erased   = static_cast<const TSOutputView &>(out);
                auto        window   = erased.as_window();
                auto        mutation = window.begin_mutation(erased.evaluation_time());
                if (reset.modified()) { mutation.clear(); }
                if (ts.modified() && ts.valid()) { mutation.push(ts.base().value()); }
            }
        };

        /** Window readiness: size windows need min_period elements, duration
            windows need the newest-oldest span to reach min_time_range
            (mirrors the data layer's all_valid). */
        [[nodiscard]] inline bool tsw_ready(const TSWDataView &window)
        {
            if (window.size() == 0) { return false; }
            if (window.time_based())
            {
                const auto min_range = window.min_time_range();
                if (min_range <= TimeDelta{0}) { return true; }
                return window.time_at(window.size() - 1) - window.time_at(0) >= min_range;
            }
            return window.size() >= window.min_period();
        }

        /** to_window(ts, timedelta[, timedelta]): the DURATION window form -
            ticks within the trailing time range; ready once the span reaches
            the minimum (defaults to the full range, hgraph parity). */
        struct to_window_duration_impl
        {
            static constexpr auto name = "to_window_duration";

            static auto defaults() { return std::tuple{arg<"min_window_period">(TimeDelta{0})}; }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return time_series_arg_matches<AnyTS>(context, 0) &&
                       context.scalar_as<TimeDelta>("period") != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *schema = time_series_schema_at_as<AnyTS>(context, 0);
                const auto *period = context.scalar_as<TimeDelta>("period");
                if (schema == nullptr || period == nullptr) { return; }
                const auto *minimum_arg = context.scalar("min_window_period");
                const auto *min_period = minimum_arg ? minimum_arg->scalar_value.try_as<TimeDelta>() : nullptr;
                if (*period <= TimeDelta{})
                {
                    throw std::invalid_argument("to_window: period must be positive");
                }
                if (min_period != nullptr &&
                    (*min_period < TimeDelta{} || *min_period > *period))
                {
                    throw std::invalid_argument(
                        "to_window: min_window_period must be between zero and period");
                }
                const TimeDelta min_range =
                    min_period != nullptr && !minimum_arg->from_default ? *min_period : *period;
                bind_output(
                    resolution, TypeRegistry::instance().tsw_duration(schema->value_schema, *period, min_range));
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Scalar<"period", TimeDelta>,
                             Scalar<"min_window_period", TimeDelta>, Out<TsVar<"__out__">> out)
            {
                const auto &erased   = static_cast<const TSOutputView &>(out);
                auto        window   = erased.as_window();
                auto        mutation = window.begin_mutation(erased.evaluation_time());
                mutation.push(ts.base().value());
            }
        };

        /** Resettable duration TSW with the same reset-before-source ordering. */
        struct to_window_duration_reset_impl : to_window_duration_impl
        {
            static constexpr auto name = "to_window_duration_reset";

            static void eval(In<"ts", TS<ScalarVar<"T">>, InputValidity::Unchecked> ts,
                             Scalar<"period", TimeDelta>,
                             Scalar<"min_window_period", TimeDelta>,
                             In<"reset", SIGNAL, InputValidity::Unchecked> reset,
                             Out<TsVar<"__out__">> out)
            {
                const auto &erased   = static_cast<const TSOutputView &>(out);
                auto        window   = erased.as_window();
                auto        mutation = window.begin_mutation(erased.evaluation_time());
                if (reset.modified()) { mutation.clear(); }
                if (ts.modified() && ts.valid()) { mutation.push(ts.base().value()); }
            }
        };

        /** abs_ over a TSW: elementwise on the arriving tick - the output is
            a window of the same shape whose newest element is |newest|. The
            element type is a template parameter (typed kernel, selected at
            node-selection time). */
        template <typename T>
        struct abs_tsw_impl
        {
            static constexpr auto name = std::same_as<T, Int> ? "abs_tsw_int" : "abs_tsw_float";
            static constexpr bool replays_output_events = true;

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTSW>(context, 0);
                return schema != nullptr &&
                       schema->value_schema->element_type == scalar_descriptor<T>::value_meta();
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *schema = time_series_schema_at_as<AnyTSW>(context, 0);
                if (schema == nullptr) { return; }
                bind_output(resolution, schema);
            }

            static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                const TSWInputView window_input{ts.base().borrowed_ref()};
                auto window = window_input.data_view();
                const DateTime now = erased.evaluation_time();
                auto out_window = erased.as_window();
                auto mutation = out_window.begin_mutation(now);
                if (ts.base().delta_is_sampled_rebind() || window.replaced(now))
                {
                    ListBuilder values{window.layout().element_binding};
                    std::vector<DateTime> times;
                    times.reserve(window.size());
                    for (std::size_t i = 0; i < window.size(); ++i)
                    {
                        values.push_back(Value{lifted_kernel_detail::wrapping_abs(window.at(i).checked_as<T>())});
                        times.push_back(window.time_at(i));
                    }
                    mutation.replace_samples(values.build().view(), times);
                    return;
                }

                const auto arrival = window.delta_value(now);
                Value added;
                if (arrival.has_value()) { added = Value{lifted_kernel_detail::wrapping_abs(arrival.checked_as<T>())}; }
                const auto removals = window.removed_values(now);
                // The common append needs no transient delta materialization. A
                // delayed input may still retain a sample past its local deadline.
                const auto retained = out_window.data_view();
                const bool would_evict = !retained.empty() &&
                    (retained.time_based() ? retained.time_at(0) < now - retained.time_range() : retained.full());
                const bool ordinary_roll = retained.size_based() && retained.full() && removals.limit == 1 &&
                    *window.removed_value_times(now).begin() == retained.time_at(0);
                if (added.has_value() && !window.cleared(now) &&
                    ((removals.limit == 0 && !would_evict) || ordinary_roll))
                {
                    mutation.push(added.view());
                    return;
                }

                // Apply the source's exact departures, even if it was replayed
                // at a different time. Each removed value undergoes the same
                // transform as its original arrival.
                const auto change = window.base().layout().canonical_delta_binding;
                const auto sample_type = compact_element_binding(BundleBuilder{change}.field_binding("removed"));
                ListBuilder removed{sample_type};
                const auto times = window.removed_value_times(now);
                auto time = times.begin();
                for (const auto value : removals)
                {
                    BundleBuilder sample{sample_type};
                    sample.set("value", Value{lifted_kernel_detail::wrapping_abs(value.checked_as<T>())});
                    sample.set("time", Value{*time});
                    removed.push_back(sample.build());
                    ++time;
                }
                mutation.apply_delta(window.cleared(now), added.view(), removed.build().as_indexed_view());
            }
        };

        /** min_/max_ over a TSW: full-window recompute, fully ERASED via
            Value::compare. Recompute EMITS every window tick (no dedup: a
            sliding window re-ticks the same extremum as it slides). */
        template <bool Min>
        struct tsw_extremum_impl
        {
            static constexpr auto name = Min ? "min_tsw" : "max_tsw";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return time_series_arg_matches<AnyTSW>(context, 0);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *schema = time_series_schema_at_as<AnyTSW>(context, 0);
                if (schema == nullptr) { return; }
                bind_output(
                    resolution, TypeRegistry::instance().ts(schema->value_schema->element_type));
            }

            static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                if (!ts.valid()) { return; }
                const TSWInputView window_input{ts.base().borrowed_ref()};
                // A LIVE local data view: ranges/at() borrow its storage.
                auto window = window_input.data_view();
                if (!tsw_ready(window)) { return; }

                std::optional<Value> best;
                for (std::size_t index = 0; index < window.size(); ++index)
                {
                    const ValueView value  = window.at(index);
                    const bool      better = !best.has_value() ||
                                        (Min ? value.compare(best->view()) == std::partial_ordering::less
                                             : value.compare(best->view()) == std::partial_ordering::greater);
                    if (better) { best.emplace(value); }
                }
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(*best)));
            }
        };

        /** sum_/mean over a NUMERIC TSW. The element type is a TEMPLATE
            parameter selected at node-selection time (requires_ gates on the
            element meta) - the per-tick path never branches on type. */
        template <bool Mean, typename T>
        /* Cost: O(1) per window tick beyond the TSW's own bookkeeping -- the
       sufficient-statistics form, over the element the window just took and
       the one it evicted.

       The 2026-08-15 audit kept an O(W) full recompute here instead, for
       bit-exact Float results without a compensation scheme. That reading was
       reversed on 2026-09-15 (parity #925/#927): upstream's sum_tsw and
       mean_tsw are both recurrences, so a recompute answers a DIFFERENT
       number, and a user's float window totals moved on the port. Parity wins
       over accuracy here -- the drift is upstream's, and it is what released
       hgraph's answers already carry. */
    struct tsw_numeric_aggregate_impl
        {
            static constexpr auto name = Mean ? (std::same_as<T, Int> ? "mean_tsw_int" : "mean_tsw_float")
                                              : (std::same_as<T, Int> ? "sum_tsw_int" : "sum_tsw_float");

            [[nodiscard]] static bool matches(OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTSW>(context, 0);
                return schema != nullptr &&
                       schema->value_schema->element_type == scalar_descriptor<T>::value_meta();
            }

            static bool requires_(const ResolutionMap &, OperatorCallContext context) { return matches(context); }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                if (!matches(context)) { return; }
                auto &registry = TypeRegistry::instance();
                bind_output(
                    resolution,
                    registry.ts(Mean ? scalar_descriptor<Float>::value_meta() : scalar_descriptor<T>::value_meta()));
            }

            static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                if (!ts.valid()) { return; }
                const TSWInputView window_input{ts.base().borrowed_ref()};
                auto window = window_input.data_view();
                // ``mean`` waits for the minimum window -- an average over
                // fewer points than were asked for is not the average that was
                // asked for, and upstream's mean_tsw carries all_valid=("ts",)
                // to say so. ``sum_`` does NOT: upstream's sum_tsw has no such
                // gate and maintains a RUNNING total from the first tick, so
                // it answers 1 for a window holding just [1] even when the
                // minimum is 2 (parity #857). Partial contents are readable
                // either way -- ``tsw_ready`` is a separate gate, not a bound
                // on what the view exposes.
                if constexpr (Mean)
                {
                    if (!tsw_ready(window)) { return; }
                }

                // Both aggregates are RECURRENCES upstream: the previous
                // answer, plus the element the window just took, less the one
                // it evicted. A full recompute is a different number once the
                // additions stop associating -- released hgraph's sum can even
                // reach an exact zero a recompute cannot (parity #925/#927) --
                // so the recurrence is the answer, not an optimisation of it.
                // The seed is the only recompute: upstream's mean_tsw takes
                // np.mean over the whole window on its first evaluation, and
                // sum_tsw starts from an implicit zero.
                const auto        now     = erased.evaluation_time();
                const auto       &output  = erased.data_view();
                const std::size_t size    = window.size();
                const auto        arrival = window.delta_value(now);
                const auto        removals = window.removed_values(now);
                if constexpr (!Mean)
                {
                    // A duration window's final departure publishes its empty sum.
                    // A reset or an empty window with no departures stays silent.
                    if (size == 0 && (!window.time_based() || window.cleared(now) || removals.limit == 0)) { return; }
                }
                const bool        evicted = removals.limit == 1;
                // The recurrence is only the answer where the previous answer
                // DESCRIBES the window this tick appended to. That holds for a
                // push and nothing else, and this runtime has two ways a
                // window can move that upstream does not: ``to_window``'s
                // reset, and a wholesale replacement from a Python-authored
                // TSW. Both leave contents the standing aggregate never saw.
                //
                // A push stamps the current time on the element it adds and
                // leaves every earlier one alone, so the element BELOW the
                // newest carries the time of the push that last wrote this
                // output. A replacement stamps them all with now, and a reset
                // breaks the chain, so both fail that test and reseed. The one
                // window with no element below the newest is a capacity of
                // one, where an eviction is itself proof of a roll -- and it
                // has to take the recurrence, because 1.0 + x - 1.0 reaching
                // an exact zero is the reduced case of parity #925.
                const bool rolled_single = size == 1 && evicted;
                const bool appended_onto =
                    size >= 2 && window.time_at(size - 2) == erased.last_modified_time();
                const bool seeded = output.has_current_value() && window.modified(now) &&
                                    !window.cleared(now) && !window.replaced(now) && arrival.has_value() &&
                                    removals.limit <= 1 && (rolled_single || appended_onto);

                if constexpr (Mean)
                {
                    Float mean_value{};
                    if (seeded)
                    {
                        // The previous mean covered one fewer element unless
                        // this tick also evicted one, in which case the count
                        // did not move.
                        const std::size_t previous_size = evicted ? size : size - 1;
                        Float total = erased.value().checked_as<Float>() *
                                      static_cast<Float>(previous_size);
                        total += static_cast<Float>(arrival.checked_as<T>());
                        if (evicted)
                        {
                            total -= static_cast<Float>(window.removed_value(now).checked_as<T>());
                        }
                        mean_value = total / static_cast<Float>(size);
                    }
                    else
                    {
                        Float total{};
                        for (std::size_t index = 0; index < size; ++index)
                        {
                            total += static_cast<Float>(window.at(index).checked_as<T>());
                        }
                        mean_value = total / static_cast<Float>(size);
                    }
                    auto mutation = output.begin_mutation(now);
                    static_cast<void>(mutation.move_value_from(Value{mean_value}));
                }
                else
                {
                    T total{};
                    if (seeded)
                    {
                        total = lifted_kernel_detail::wrapping_add(erased.value().checked_as<T>(), arrival.checked_as<T>());
                        if (evicted)
                        {
                            total = lifted_kernel_detail::wrapping_subtract(total,
                                                                            window.removed_value(now).checked_as<T>());
                        }
                    }
                    else
                    {
                        for (std::size_t index = 0; index < size; ++index)
                        {
                            total = lifted_kernel_detail::wrapping_add(total, window.at(index).checked_as<T>());
                        }
                    }
                    auto mutation = output.begin_mutation(now);
                    static_cast<void>(mutation.move_value_from(Value{total}));
                }
            }
        };

        /** std over a NUMERIC TSW. The no-ddof overload uses the population
            divisor; the explicit overload uses N - ddof. */
        template <typename T>
        struct tsw_std_impl
        {
            static constexpr auto name = std::same_as<T, Int> ? "std_tsw_int" : "std_tsw_float";

            [[nodiscard]] static bool matches(OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTSW>(context, 0);
                return schema != nullptr &&
                       schema->value_schema->element_type == scalar_descriptor<T>::value_meta();
            }

            static bool requires_(const ResolutionMap &, OperatorCallContext context) { return matches(context); }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                if (!matches(context)) { return; }
                bind_output(resolution,
                            TypeRegistry::instance().ts(scalar_descriptor<Float>::value_meta()));
            }

            static void eval_with_ddof(
                const In<"ts", TsVar<"S">> &ts, Int ddof,
                const Out<TsVar<"__out__">> &out)
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                if (!ts.valid()) { return; }
                const TSWInputView window_input{ts.base().borrowed_ref()};
                auto window = window_input.data_view();
                if (!tsw_ready(window)) { return; }

                const auto size = window.size();
                Float      total{};
                for (std::size_t index = 0; index < size; ++index)
                {
                    total += static_cast<Float>(window.at(index).checked_as<T>());
                }
                const Float mean_value = total / static_cast<Float>(size);
                Float       squares{};
                for (std::size_t index = 0; index < size; ++index)
                {
                    const Float delta = static_cast<Float>(window.at(index).checked_as<T>()) - mean_value;
                    squares += delta * delta;
                }
                const Float divisor =
                    static_cast<Float>(size) - static_cast<Float>(ddof);
                const Float variance =
                    divisor > 0.0
                        ? squares / divisor
                        : std::numeric_limits<Float>::quiet_NaN();
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(
                    Value{std::sqrt(variance)}));
            }

            static void eval(In<"ts", TsVar<"S">> ts,
                             Out<TsVar<"__out__">> out)
            {
                eval_with_ddof(ts, 0, out);
            }
        };

        template <typename T>
        struct tsw_std_ddof_impl : tsw_std_impl<T>
        {
            static constexpr auto name =
                std::same_as<T, Int> ? "std_tsw_ddof_int" : "std_tsw_ddof_float";

            static void eval(In<"ts", TsVar<"S">> ts,
                             Scalar<"ddof", Int> ddof,
                             Out<TsVar<"__out__">> out)
            {
                tsw_std_impl<T>::eval_with_ddof(ts, ddof.value(), out);
            }
        };

        /** min_/max_ over a TSW with a default while the window is below its
            minimum period (hgraph's default_value kwarg; a separate variant -
            the extremum_tss_default pattern). */
        template <bool Min>
        struct tsw_extremum_default_impl
        {
            static constexpr auto name = Min ? "min_tsw_default" : "max_tsw_default";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return time_series_arg_matches<AnyTSW>(context, 0);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *schema = time_series_schema_at_as<AnyTSW>(context, 0);
                if (schema == nullptr) { return; }
                bind_output(
                    resolution, TypeRegistry::instance().ts(schema->value_schema->element_type));
            }

            static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                             Scalar<"default_value", ScalarVar<"D">> default_value,
                             Out<TsVar<"__out__">> out)
            {
                if (!ts.modified()) { return; }
                const auto &erased = static_cast<const TSOutputView &>(out);
                const auto publish = [&](const ValueView &value) {
                    // Recompute EMITS every tick (no dedup - the aggregate rule).
                    auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                    static_cast<void>(mutation.copy_value_from(value));
                };

                if (!ts.valid())
                {
                    // A DURATION window still filling its span default-fills;
                    // a tick window below its minimum stays silent (hgraph:
                    // that input is simply invalid).
                    const auto *schema = ts.base().schema();
                    if (schema->kind == TSTypeKind::TSW && schema->data.tsw.is_duration_based)
                    {
                        publish(default_value.value());
                    }
                    return;
                }
                const TSWInputView window_input{ts.base().borrowed_ref()};
                auto window = window_input.data_view();
                if (!tsw_ready(window))
                {
                    // The default fills DURATION windows still reaching their
                    // minimum span; a size window below minimum is an INVALID
                    // input (never evaluated), so no default fires there.
                    if (window.time_based()) { publish(default_value.value()); }
                    return;
                }
                std::optional<Value> best;
                for (std::size_t index = 0; index < window.size(); ++index)
                {
                    const ValueView value = window.at(index);
                    const bool better = !best.has_value() ||
                                        (Min ? value.compare(best->view()) == std::partial_ordering::less
                                             : value.compare(best->view()) == std::partial_ordering::greater);
                    if (better) { best.emplace(value); }
                }
                publish(best->view());
            }
        };

        struct DeltaQueueState
        {
            std::deque<Value> buffer{};
        };

        struct BufferedDelta
        {
            DateTime source_time;
            Value change;

            explicit BufferedDelta(const TSInputView &input)
                : source_time(input.evaluation_time()), change(capture_change_to_forward(input)) {}
        };

        // One window delta can add at most one observation. Fold a group on
        // the original source clock, then publish its final history once.
        // Other output shapes retain their ordinary ordered-delta behaviour.
        struct BufferedWindowHistory
        {
            std::unique_ptr<TSOutput> source;

            BufferedWindowHistory() = default;
            BufferedWindowHistory(const BufferedWindowHistory &other)
                : source(other.source ? std::make_unique<TSOutput>(*other.source) : nullptr) {}
            BufferedWindowHistory(BufferedWindowHistory &&) noexcept = default;
            BufferedWindowHistory &operator=(BufferedWindowHistory other) noexcept
            {
                source.swap(other.source);
                return *this;
            }

            void prepare(const TSOutputView &out)
            {
                if (out.schema()->contains_window()) { source = std::make_unique<TSOutput>(out.type_ref()); }
            }

            void remember(const BufferedDelta &event)
            {
                if (source) { apply_delta(source->view(event.source_time), event.change.view()); }
            }

            void publish(const TSOutputView &out, const BufferedDelta &event, bool resync = false)
            {
                remember(event);
                if (source && resync)
                    reconcile_current_state(out, source->data_view(), {TSCurrentReconcileScope::Full, true, true});
                else { apply_delta(out, event.change.view()); }
            }

            template <typename It, typename Select>
            void publish_group(const TSOutputView &out, It first, It last, Select select)
            {
                if (first == last) { return; }
                const auto final = std::prev(last);
                for (auto it = first; it != final; ++it)
                {
                    if (source) { remember(select(*it)); }
                    else { apply_delta(out, select(*it).change.view()); }
                }
                publish(out, select(*final), first != final);
            }
        };

        struct TimedDeltaQueueState
        {
            static constexpr const char *alarm = "lag";

            // Arrival time and change, in arrival order.
            std::deque<std::pair<DateTime, Value>> buffer{};

            /** Release the oldest change once it has waited ``period``, and wake
                for the next. One change per cycle: two in one cycle would leave
                only the last visible, so overdue changes follow one by one. */
            void release_next(const TSOutputView &out, const NodeScheduler &scheduler, TimeDelta period)
            {
                const DateTime now = scheduler.now();
                if (!buffer.empty() && now - buffer.front().first >= period)
                {
                    apply_delta(out, buffer.front().second.view());
                    buffer.pop_front();
                }
                // A change that is due after the last representable time waits
                // for a shorter period.
                if (buffer.empty() || period > MAX_DT - buffer.front().first)
                {
                    scheduler.un_schedule(alarm);
                    return;
                }
                const DateTime wake = std::max(buffer.front().first + period, now + MIN_TD);
                if (scheduler.tag_time(alarm) != wake) { scheduler.schedule(wake, alarm); }
            }
        };

        struct GateState
        {
            std::deque<BufferedDelta> buffer{};
            BufferedWindowHistory history{};
            bool dropped_prefix{false};
        };

        /** batch: the queued deltas and the output list bindings (element
            binding + interned list type), resolved once at start. */
        struct BatchState
        {
            std::deque<Value> buffer{};
            ResolvedBindings  bindings{};
        };

        /** The window's {buffer, index} result bindings: the value list and
            the time list (element binding + interned list type each) and
            the bundle, resolved once at start (lock-free per-tick ruling). */
        struct WindowResultBindings
        {
            ResolvedBindings values{};
            ResolvedBindings times{};
            ValueTypeRef     bundle{nullptr};
        };

        struct WindowState
        {
            std::deque<std::pair<DateTime, Value>> buffer{};
            WindowResultBindings                   bindings{};
        };

        struct LagProxyState
        {
            // Deltas captured per proxy count, replayed (in arrival order,
            // so container deltas net) when the LAGGED count reaches it.
            ankerl::unordered_dense::map<Int, std::deque<BufferedDelta>> cache{};
            BufferedWindowHistory history{};
        };

        struct ThrottleReleaseOps;
        [[nodiscard]] const ThrottleReleaseOps &throttle_ordered_release_ops() noexcept;

        struct ThrottleState
        {
            TimeDelta period{MIN_TD};
            bool      has_period{false};
            // Selected once at node start from the resolved output schema.
            // Evaluation dispatches through this passive table and never
            // reinterprets the representation kind of the output.
            const ThrottleReleaseOps *release_ops{&throttle_ordered_release_ops()};
            // Deltas accumulated while a throttle window is open; applied in
            // arrival order on release so container deltas MERGE (dict ticks
            // within one window emit as one combined delta).
            std::deque<BufferedDelta> pending{};
            BufferedWindowHistory history{};
            // A TSS output nets its pending deltas into one {added, removed}
            // bundle on release: the set element binding and result type
            // (primary / result) and the delta bundle binding, resolved once
            // at start (lock-free per-tick ruling).
            ResolvedBindings set_bindings{};
            ValueTypeRef     delta_bundle_binding{nullptr};
        };

        inline void require_positive(Int value, const char *name)
        {
            if (value <= 0) { throw std::invalid_argument(std::string{name} + " must be positive"); }
        }

        inline void require_positive(TimeDelta value, const char *name)
        {
            if (value <= TimeDelta{}) { throw std::invalid_argument(std::string{name} + " must be positive"); }
        }

        /** Whether the output holds all that its source has reported. False
            before the first forwarded tick of a run, and after a tick that was
            not forwarded or a source that lost its value. */
        struct ForwardState
        {
            bool in_step{false};
        };

        /** Forward the source's current tick: its change when the output is in
            step, else the whole state. The whole state is also due from
            another source, because what the old one held is in no delta when
            the input had none in between. A lost set or dictionary source
            takes all its members along (hgraph#2466). */
        inline void forward_tick(const TSOutputView &out, const TSInputView &in, State<ForwardState> &state)
        {
            const bool in_step = std::exchange(state.modify().in_step, in.valid());
            if (in_step && out.valid() && !in.delta_is_sampled_rebind()) { forward_delta(out, in); }
            else if (in.valid()) { reconcile_current_state(out, in, {TSCurrentReconcileScope::Sample}); }
            else { forward_change(out, in); }
        }

        /** Record a tick that is not forwarded. */
        inline void skip_tick(State<ForwardState> &state) { state.modify().in_step = false; }

        /** Net a queue of canonical set deltas ({added, removed} bundles) into
            the change they make to ``out``. The last change to an element
            wins, and counts only if ``out`` does not already agree with it.
            An add cannot be taken to mean that ``out`` lacks the element: the
            queue may have removed it first, and a source that comes back
            lists all its members as added (hgraph#2290). An empty optional
            means the queue cancels out and nothing should be emitted. The
            bindings are the throttle's start-resolved TSS delta bindings. */
        inline std::optional<Value> net_set_deltas(std::deque<BufferedDelta> &pending, const ThrottleState &state,
                                                   const TSOutputView &out)
        {
            // Hashed, because every element of every queued delta asks "is this
            // already pending the other way?" -- answering from a list, and
            // erasing from its middle, made a burst of n elements cost n * n.
            // The results only fill set builders, so their order is immaterial.
            using PendingValues = ankerl::unordered_dense::set<Value, ValueHash, ValueEqual>;
            PendingValues added;
            PendingValues removed;
            const auto move_to = [](PendingValues &to, PendingValues &from, const ValueView &value) {
                from.erase(value);
                if (!to.contains(value)) { to.emplace(value); }
            };

            for (const auto &event : pending)
            {
                const auto bundle = event.change.view().as_bundle();
                // Canonical order inside one delta is remove-before-add.
                const auto gone = bundle.field("removed").as_indexed_view();
                for (std::size_t i = 0; i < gone.size(); ++i)
                {
                    move_to(removed, added, gone.at(i));
                }
                const auto fresh = bundle.field("added").as_indexed_view();
                for (std::size_t i = 0; i < fresh.size(); ++i)
                {
                    move_to(added, removed, fresh.at(i));
                }
            }

            const auto published = out.as_set();
            bool       changed   = false;
            const auto keep_changes = [&](SetBuilder &builder, const PendingValues &values, bool present) {
                for (const Value &value : values)
                {
                    if (published.contains(value.view()) == present) { continue; }
                    static_cast<void>(builder.insert(value.view()));
                    changed = true;
                }
            };
            SetBuilder added_builder{state.set_bindings.primary};
            keep_changes(added_builder, added, true);
            SetBuilder removed_builder{state.set_bindings.primary};
            keep_changes(removed_builder, removed, false);
            if (!changed) { return std::nullopt; }

            BundleBuilder bundle{state.delta_bundle_binding};
            bundle.set("added", finish_set(added_builder, state.set_bindings));
            bundle.set("removed", finish_set(removed_builder, state.set_bindings));
            return bundle.build();
        }

        struct ThrottleReleaseOps
        {
            bool (*release)(ThrottleState &state, const TSOutputView &out){nullptr};
        };

        [[nodiscard]] inline bool throttle_release_ordered(ThrottleState &state, const TSOutputView &out)
        {
            state.history.publish_group(out, state.pending.begin(), state.pending.end(), std::identity{});
            return true;
        }

        [[nodiscard]] inline bool throttle_release_set(ThrottleState &state, const TSOutputView &out)
        {
            auto net = net_set_deltas(state.pending, state, out);
            if (!net.has_value()) { return false; }
            apply_delta(out, net->view());
            return true;
        }

        [[nodiscard]] inline const ThrottleReleaseOps &throttle_ordered_release_ops() noexcept
        {
            static const ThrottleReleaseOps ops{&throttle_release_ordered};
            return ops;
        }

        [[nodiscard]] inline const ThrottleReleaseOps &throttle_set_release_ops() noexcept
        {
            static const ThrottleReleaseOps ops{&throttle_release_set};
            return ops;
        }

        [[nodiscard]] inline const ThrottleReleaseOps &throttle_release_ops_for(TSTypeKind kind) noexcept
        {
            return kind == TSTypeKind::TSS ? throttle_set_release_ops() : throttle_ordered_release_ops();
        }
    }  // namespace stream_impl_detail
}  // namespace hgraph::stdlib

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<stdlib::stream_impl_detail::DeltaQueueState>
    {
        static constexpr std::string_view value{"stdlib.delta_queue_state"};
    };

    template <>
    struct scalar_name<stdlib::stream_impl_detail::GateState>
    {
        static constexpr std::string_view value{"stdlib.gate_state"};
    };

    template <>
    struct scalar_name<stdlib::stream_impl_detail::ForwardState>
    {
        static constexpr std::string_view value{"stdlib.forward_state"};
    };

    template <>
    struct scalar_name<stdlib::stream_impl_detail::TimedDeltaQueueState>
    {
        static constexpr std::string_view value{"stdlib.timed_delta_queue_state"};
    };

    template <>
    struct scalar_name<stdlib::stream_impl_detail::ThrottleState>
    {
        static constexpr std::string_view value{"stdlib.throttle_state"};
    };

    template <>
    struct scalar_name<stdlib::stream_impl_detail::WindowState>
    {
        static constexpr std::string_view value{"stdlib.window_state"};
    };

    template <>
    struct scalar_name<stdlib::stream_impl_detail::BatchState>
    {
        static constexpr std::string_view value{"stdlib.batch_state"};
    };

    template <>
    struct scalar_name<stdlib::stream_impl_detail::LagProxyState>
    {
        static constexpr std::string_view value{"stdlib.lag_proxy_state"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    namespace stream_impl_detail
    {
        /** Internal running tick count used by core stream compositions.
            The public analytical ``count`` contract lives in hgraph-analytics;
            this marker is deliberately not part of the core operator surface. */
        struct tick_count : Operator<"__tick_count", In<"ts", SIGNAL>, Out<TS<Int>>>
        {
        };

        struct tick_count_impl
        {
            static void eval(In<"ts", SIGNAL> ts, Out<TS<Int>> out)
            {
                static_cast<void>(ts);
                // The output IS the count — replay/restore resumes it for
                // free (the sum_unary pattern; audit 2026-08-15).
                out.set((out.valid() ? out.value().checked_as<Int>() : Int{0}) + 1);
            }
        };
    }  // namespace stream_impl_detail

    struct sample_impl
    {
        static constexpr bool replays_output_events = true;
        static void eval(In<"signal", SIGNAL> signal,
                         In<"ts", TsVar<"S">, InputActivity::Passive, InputValidity::Unchecked> ts,
                         Out<TsVar<"S">> out)
        {
            static_cast<void>(signal);
            if (ts.valid()) { reconcile_current_state(out, ts.base(), {TSCurrentReconcileScope::Sample}); }
        }
    };

    struct filter_impl
    {
        static constexpr bool replays_output_events = true;
        static void eval(In<"condition", TS<Bool>, InputValidity::Unchecked> condition,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         RecordableState<TS<Bool>> last_condition,
                         Out<TsVar<"S">> out)
        {
            const bool condition_true = condition.valid() && condition.value();
            const bool was_true = last_condition.valid() && last_condition.value().checked_as<Bool>();
            if (condition_true && ts.valid())
            {
                if (!was_true)
                {
                    // Re-opened: re-sync the FULL value (per-key diff apply);
                    // skip when nothing ticked while blocked.
                    const auto &erased = static_cast<const TSOutputView &>(out);
                    if (erased.data_view().last_modified_time() < ts.base().last_modified_time())
                    {
                        // Full resync preserves structural child validity;
                        // the current-state policy owns each representation.
                        //
                        // sample_all republishes every live child, including
                        // ones whose value did not change while the filter was
                        // shut. That is upstream's copy_from_input, and it is
                        // what makes a reopen hand the consumer the COMPLETE
                        // state rather than only what moved (issue #812).
                        // Suppressing the unchanged ones lost accumulated
                        // state. The separate correction -- removing a key
                        // that went invalid, which upstream's own test flags
                        // as a defect -- is owned by the scope field and is
                        // deliberately unaffected.
                        reconcile_current_state(
                            erased, ts.base(),
                            TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, true});
                    }
                }
                else if (ts.modified())
                {
                    // Open and flowing: forward the DELTA (a whole-value
                    // apply would re-publish unchanged container entries).
                    forward_delta(out, ts.base());
                }
            }
            else if (condition_true && was_true && ts.modified())
            {
                // Invalid structural removals and pre-valid window ticks are
                // representation-owned observable events.
                Value delta = capture_delta(ts.base());
                if (delta_is_observable(ts.base(), delta.view()))
                {
                    apply_delta(out, delta.view());
                }
            }
            else if (condition_true && !ts.valid() && (!was_true || has_change_to_forward(ts.base())))
            {
                // The source went while the filter was shut, or a bundle or
                // list lost it now and reads unmodified. The next one lists its
                // members as added and removes none (hgraph#2466, hgraph#2490).
                forward_change(out, ts.base());
            }
            last_condition.set(condition_true);
        }
    };

    struct lag_tick_impl
    {
        static constexpr bool replays_output_events = true;
        static constexpr auto name = "lag_tick";
        static void start(Scalar<"period", Int> period)
        {
            stream_impl_detail::require_positive(period.value(), "period");
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         Scalar<"period", Int> period,
                         State<stream_impl_detail::DeltaQueueState> state,
                         Out<TsVar<"S">> out)
        {
            if (!has_change_to_forward(ts.base())) { return; }
            auto &current = state.modify();
            current.buffer.push_back(capture_change_to_forward(ts.base()));

            const auto delay = static_cast<std::size_t>(period.value());
            if (current.buffer.size() > delay)
            {
                Value delta = std::move(current.buffer.front());
                current.buffer.pop_front();
                apply_delta(out, delta.view());
            }

        }
    };

    /** lag(ts, period: TS[timedelta]) — the TIME lag with a live period. A
        change is due at its arrival plus the CURRENT period, so a new period
        also applies to the changes already waiting. Changes that arrive before
        the first period wait for it. */
    struct lag_time_ts_impl
    {
        static constexpr bool replays_output_events = true;
        static constexpr auto name = "lag_time_ts";

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"period", TS<TimeDelta>, InputValidity::Unchecked> period,
                         NodeScheduler scheduler,
                         State<stream_impl_detail::TimedDeltaQueueState> state,
                         Out<TsVar<"S">> out)
        {
            auto &current = state.modify();
            if (has_change_to_forward(ts.base()))
            {
                current.buffer.emplace_back(scheduler.now(), capture_change_to_forward(ts.base()));
            }
            if (current.buffer.empty() || !period.valid()) { return; }

            stream_impl_detail::require_positive(period.value(), "period");
            current.release_next(out, scheduler, period.value());
        }
    };

    /** ``__lag_proxy``: one erased node for hgraph's whole _lag_proxy family -
        each ``ts`` tick's delta is cached under the live proxy count and
        replayed when the LAGGED count reaches it (deltas apply in arrival
        order, so whole-value kinds keep the last and container deltas net).
        ``lag_c`` starts passive and is activated/passivated at runtime as the
        cache fills and drains (upstream's make_active/make_passive dance). */
    struct lag_proxy_node_impl
    {
        static constexpr bool replays_output_events = true;
        static constexpr auto name = "lag_tsd_proxy";
        static void start(State<stream_impl_detail::LagProxyState> state, Out<TsVar<"S">> out)
        {
            state.modify().history.prepare(out);
        }

        static void eval(In<"ts", TsVar<"S">, InputActivity::Active, InputValidity::Unchecked> ts,
                         In<"c", TS<Int>, InputActivity::Passive> c,
                         In<"lag_c", TS<Int>, InputActivity::Passive, InputValidity::Unchecked> lag_c,
                         State<stream_impl_detail::LagProxyState> state,
                         Out<TsVar<"S">> out)
        {
            auto &current = state.modify();
            if (has_change_to_forward(ts.base()))
            {
                lag_c.make_active();
                current.cache[c.value()].emplace_back(ts.base());
            }
            if (lag_c.modified() && lag_c.valid())
            {
                if (auto entry = current.cache.find(lag_c.value()); entry != current.cache.end())
                {
                    current.history.publish_group(out, entry->second.begin(), entry->second.end(), std::identity{});
                    current.cache.erase(entry);
                }
                if (current.cache.empty()) { lag_c.make_passive(); }
            }
        }
    };

    namespace stream_impl_detail
    {
        /** Shared requires_ gate for the ``lag(ts, period, proxy)`` overloads:
            three arguments, a tick-count period, a time-series proxy, and the
            first argument of the given kind class. */
        [[nodiscard]] inline bool lag_proxy_args_match(OperatorCallContext context)
        {
            return context.args.size() == 3 && context.args[0].kind == WiringArg::Kind::TimeSeries &&
                   context.args[0].port.schema != nullptr && context.scalar_as<Int>("period") != nullptr &&
                   context.args[2].kind == WiringArg::Kind::TimeSeries;
        }

        /** ``lag`` preserves the input shape. */
        inline void bind_lag_proxy_output(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            if (context.args.empty() || context.args[0].kind != WiringArg::Kind::TimeSeries) { return; }
            bind_output(resolution, context.args[0].port.schema);
        }
    }  // namespace stream_impl_detail

    /** ``lag(ts, period, proxy)`` over a leaf kind: count the proxy, tick-lag
        the count, replay through ``__lag_proxy``. */
    struct lag_proxy_compose
    {
        static constexpr auto name = "lag_proxy";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            if (!stream_impl_detail::lag_proxy_args_match(context)) { return false; }
            const auto kind = context.args[0].port.schema->kind;
            return kind != TSTypeKind::TSD && kind != TSTypeKind::TSB && kind != TSTypeKind::TSL;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            stream_impl_detail::bind_lag_proxy_output(resolution, context);
        }

        static auto compose(Wiring &w, NamedPort<"ts", TsVar<"S">> ts, Scalar<"period", Int> period,
                            NamedPort<"proxy", SIGNAL> proxy)
        {
            auto ticks  = wire<stream_impl_detail::tick_count>(w, proxy);
            auto lagged = wire<lag>(w, ticks, period.value());
            return wire<lag_proxy_node>(w, ts, ticks, lagged);
        }
    };

    /** ``lag(ts, period, proxy)`` over a TSD: keys follow
        ``union(lag(keys, period, proxy), keys)`` so entries stay alive until
        their lagged values flush; per-key values lag via ``map_`` (upstream's
        lag_proxy_tsd). */
    struct lag_proxy_tsd_compose
    {
        static constexpr auto name = "lag_proxy_tsd";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return stream_impl_detail::lag_proxy_args_match(context) &&
                   context.args[0].port.schema->kind == TSTypeKind::TSD;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            stream_impl_detail::bind_lag_proxy_output(resolution, context);
        }

        static auto compose(Wiring &w, NamedPort<"ts", TSD<ScalarVar<"K">, TsVar<"V">>> ts,
                            Scalar<"period", Int> period, NamedPort<"proxy", SIGNAL> proxy)
        {
            // ONE shared count/lagged-count pair broadcast into every keyed
            // child (upstream wires the chain per key and dedups to this).
            auto ticks       = wire<stream_impl_detail::tick_count>(w, proxy);
            auto lagged      = wire<lag>(w, ticks, period.value());
            auto keys        = wire<keys_>(w, ts);
            auto lagged_keys = wire<union_>(w, wire<lag>(w, keys, period.value(), proxy), keys);
            return wire<map_>(w, fn<lag_proxy_node>(), ts, ticks, lagged, arg<"__keys__">(lagged_keys));
        }
    };

    /** ``lag(ts, period, proxy)`` over a fixed TSL: recursively dispatch lag
        for every element so nested structural kinds retain their specialised
        lifecycle semantics. */
    struct lag_proxy_tsl_compose
    {
        static constexpr auto name = "lag_proxy_tsl";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return stream_impl_detail::lag_proxy_args_match(context) &&
                   fixed_tsl_arg(context, 0) != nullptr;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            stream_impl_detail::bind_lag_proxy_output(resolution, context);
        }

        static WiringPortRef compose(Wiring &w, NamedPort<"ts", TSL<TsVar<"V">>> ts,
                                     Scalar<"period", Int> period,
                                     NamedPort<"proxy", SIGNAL> proxy)
        {
            WiringPortRef source = ts.erased();
            const auto   *schema = source.schema;
            std::vector<WiringPortRef> children;
            children.reserve(schema->fixed_size());
            for (std::size_t index = 0; index < schema->fixed_size(); ++index)
            {
                WiringPortRef element = subgraph_wiring_detail::tsl_element_ref(
                    source, index, schema->element_ts());
                Port<void> lagged_element = wire<lag>(
                    w, Port<void>{w, std::move(element)}, period.value(), proxy);
                children.push_back(lagged_element.erased());
            }
            return WiringPortRef::structural_source(schema, std::move(children));
        }
    };

    /** ``lag(ts, period, proxy)`` over a TSB: recursively dispatch lag for
        every field and assemble the SAME named bundle shape (upstream's
        lag_proxy_tsb). */
    struct lag_proxy_tsb_compose
    {
        static constexpr auto name = "lag_proxy_tsb";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return stream_impl_detail::lag_proxy_args_match(context) &&
                   context.args[0].port.schema->kind == TSTypeKind::TSB;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            stream_impl_detail::bind_lag_proxy_output(resolution, context);
        }

        static WiringPortRef compose(Wiring &w, NamedPort<"ts", TsVar<"S">> ts, Scalar<"period", Int> period,
                                     NamedPort<"proxy", SIGNAL> proxy)
        {
            WiringPortRef source = ts.erased();
            const auto *schema = source.schema;
            std::vector<WiringPortRef> children;
            children.reserve(schema->field_count());
            for (std::size_t index = 0; index < schema->field_count(); ++index)
            {
                WiringPortRef field =
                    subgraph_wiring_detail::tsb_field_ref(source, index, schema->fields()[index].type);
                Port<void> lagged_field =
                    wire<lag>(w, Port<void>{w, std::move(field)}, period.value(), proxy);
                children.push_back(lagged_field.erased());
            }
            return WiringPortRef::structural_source(schema, std::move(children));
        }
    };

    /** lag(ts, timedelta): the TIME lag - each tick's delta re-emits
        ``period`` later (scheduler-driven deferred-delta buffer; the tick
        variant above is the count form). */
    struct lag_time_impl
    {
        static constexpr bool replays_output_events = true;
        static constexpr auto name = "lag_time";

        static void start(Scalar<"period", TimeDelta> period)
        {
            stream_impl_detail::require_positive(period.value(), "period");
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         Scalar<"period", TimeDelta> period,
                         Scalar<"on_wall_clock", Bool> on_wall_clock,
                         NodeScheduler scheduler,
                         State<stream_impl_detail::TimedDeltaQueueState> state,
                         Out<TsVar<"S">> out)
        {
            auto &current = state.modify();
            if (has_change_to_forward(ts.base()))
            {
                // The wait is measured on the requested clock. A late real-time
                // graph can find several changes due in one cycle.
                current.buffer.emplace_back(scheduler.scheduling_time(on_wall_clock.value()), capture_change_to_forward(ts.base()));
            }
            current.release_next(out, scheduler, period.value());
        }

        static auto defaults() { return std::tuple{arg<"on_wall_clock">(false)}; }
    };

    struct until_true_bool_impl
    {
        static void eval(In<"ts", TS<Bool>> ts, Out<TS<Bool>> out)
        {
            out.set(ts.value());
            if (ts.value()) { ts.make_passive(); }
        }
    };

    /** ``until_true(predicate, ts)`` with a runtime VALUE callable. Unlike a
        WiredFn, the predicate evaluates inside the node and passivating the
        input also stops subsequent callable invocations. */
    struct until_true_value_callable_impl
    {
        static constexpr auto name = "until_true_value_callable";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.args.size() == 2 &&
                   context.scalar_as<ValueCallable>("predicate") != nullptr &&
                   context.args[1].kind == WiringArg::Kind::TimeSeries;
        }

        static void eval(Scalar<"predicate", ValueCallable> predicate,
                         In<"ts", TsVar<"S">> ts, Out<TS<Bool>> out)
        {
            const ValueCallArg argument{ts.base().value()};
            Value result = predicate.value().invoke(
                std::span<const ValueCallArg>{&argument, 1},
                scalar_descriptor<Bool>::value_meta());
            const Bool stop = result.view().checked_as<Bool>();
            out.set(stop);
            if (stop) { ts.make_passive(); }
        }
    };

    /** ``until_true(predicate, ts)`` with a WIRED-FUNCTION predicate — the
        C++ form of hgraph's callable predicate (``fn<Op>()`` or a lifted
        kernel): the predicate inlines over ``ts`` and the boolean primitive
        passivates the flag once true. */
    struct until_true_fn_compose
    {
        static constexpr auto name = "until_true_fn";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.args.size() == 2 && context.scalar_as<WiredFn>("predicate") != nullptr &&
                   context.args[1].kind == WiringArg::Kind::TimeSeries;
        }

        // The output is always TS[bool], as until_true declares (runtime spec WIR-23).
        static Port<TS<Bool>> compose(Wiring &w, Scalar<"predicate", WiredFn> predicate, NamedPort<"ts", TsVar<"S">> ts)
        {
            const WiringPortRef args[]{ts.erased()};
            WiringPortRef       flag = predicate.value().wire(w, {args, 1});
            return Port<void>{w, wire<until_true>(w, Port<void>{w, std::move(flag)}).erased()}.as<TS<Bool>>();
        }
    };

    /** ``freeze(predicate, ts)`` with a wired-function predicate — hgraph's
        freeze_predicate: freeze once ``until_true(predicate, ts)`` fires. */
    struct freeze_fn_compose
    {
        static constexpr auto name = "freeze_fn";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.args.size() == 2 && context.scalar_as<WiredFn>("predicate") != nullptr &&
                   context.args[1].kind == WiringArg::Kind::TimeSeries;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            if (context.args.size() < 2 || context.args[1].kind != WiringArg::Kind::TimeSeries) { return; }
            bind_output(resolution, context.args[1].port.schema);
        }

        static auto compose(Wiring &w, Scalar<"predicate", WiredFn> predicate, NamedPort<"ts", TsVar<"S">> ts)
        {
            auto flag = wire<until_true>(w, predicate.value(), ts);
            return wire<freeze>(w, flag, ts);
        }
    };

    /** ``freeze(predicate, ts)`` with a runtime value callable. */
    struct freeze_value_callable_compose
    {
        static constexpr auto name = "freeze_value_callable";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.args.size() == 2 &&
                   context.scalar_as<ValueCallable>("predicate") != nullptr &&
                   context.args[1].kind == WiringArg::Kind::TimeSeries;
        }

        static void resolve_default_types(ResolutionMap &resolution,
                                          OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            if (context.args.size() < 2 ||
                context.args[1].kind != WiringArg::Kind::TimeSeries)
            {
                return;
            }
            bind_output(resolution, context.args[1].port.schema);
        }

        static auto compose(Wiring &w, Scalar<"predicate", ValueCallable> predicate,
                            NamedPort<"ts", TsVar<"S">> ts)
        {
            auto flag = wire<until_true>(w, predicate.value(), ts);
            return wire<freeze>(w, flag, ts);
        }
    };

    struct freeze_impl
    {
        static constexpr bool replays_output_events = true;
        static void eval(In<"predicate", TS<Bool>> predicate,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         Out<TsVar<"S">> out)
        {
            if (predicate.value())
            {
                if (ts.valid()) { reconcile_current_state(out, ts.base(), {TSCurrentReconcileScope::Sample}); }
                else if (has_change_to_forward(ts.base())) { forward_change(out, ts.base()); }
                predicate.make_passive();
                ts.make_passive();
                return;
            }

            if (has_change_to_forward(ts.base())) { forward_change(out, ts.base()); }
        }
    };

    struct schedule_impl
    {
        // O(1) work and storage per emission; the counter is semantic history.
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            return stream_impl_detail::schedule_checkpoint_ops();
        }

        static void start(Scalar<"delay", TimeDelta> delay, Scalar<"initial_delay", Bool> initial_delay,
                          Scalar<"max_ticks", Int> max_ticks, Scalar<"use_wall_clock", Bool> use_wall_clock,
                          NodeScheduler scheduler, RecordableState<TS<Int>> ticks)
        {
            stream_impl_detail::require_positive(delay.value(), "delay");
            if (stream_impl_detail::recorded_index(ticks) >= max_ticks.value()) { return; }
            scheduler.schedule(initial_delay.value() ? delay.value() : TimeDelta{}, std::nullopt,
                               use_wall_clock.value());
        }

        static void eval(Scalar<"delay", TimeDelta> delay, Scalar<"initial_delay", Bool>,
                         Scalar<"max_ticks", Int> max_ticks, Scalar<"use_wall_clock", Bool> use_wall_clock,
                         NodeScheduler scheduler,
                         RecordableState<TS<Int>> ticks, Out<TS<Bool>> out)
        {
            const Int previous = stream_impl_detail::recorded_index(ticks);
            if (previous >= max_ticks.value()) { return; }
            out.set(true);
            const Int emitted = previous + 1;
            ticks.set(emitted);
            if (emitted < max_ticks.value())
            {
                scheduler.schedule(delay.value(), std::nullopt, use_wall_clock.value());
            }
        }

        static auto defaults()
        {
            return std::tuple{arg<"initial_delay">(true),
                              arg<"max_ticks">(std::numeric_limits<Int>::max()),
                              arg<"use_wall_clock">(false)};
        }
    };

    struct request_id_impl
    {
        static constexpr bool schedule_on_start = true;

        static void eval(Scalar<"hash", Int>, Out<TS<Int>> out)
        {
            out.set(next_request_id());
        }
    };

    namespace stream_impl_detail
    {
        /* The shared body of the TS-delay ``schedule`` overloads (hgraph's
           schedule_ts): reschedules on a delay/start tick or a due alarm; emits on the
           schedule firing (or immediately when the delay ticks and
           ``initial_delay`` is off); a ``start`` tick re-bases the grid and
           resets the tick budget. */
        template <typename StartIn>
        inline void schedule_ts_eval(In<"delay", TS<TimeDelta>> &delay, StartIn *start, bool initial_delay,
                                     Int max_ticks, bool use_wall_clock, const NodeScheduler &scheduler,
                                     RecordableState<TS<Int>> &ticks, DateTime now, Out<TS<Bool>> &out)
        {
            const bool start_modified = start != nullptr && start->modified();
            if (max_ticks <= 0 || (recorded_index(ticks) >= max_ticks && !start_modified)) { return; }  // no remaining budget
            // A fresh start replaces the old grid, including an alarm due now.
            const bool scheduled = !start_modified && scheduler.is_scheduled_now();
            if (!start_modified && !delay.modified() && !scheduled) { return; }
            // The alarms are untagged: a new delay replaces the pending one too.
            if (start_modified || delay.modified()) { scheduler.reset(); }
            require_positive(delay.value(), "delay");

            if (start != nullptr && start->valid())
            {
                const DateTime start_at = start->value();
                if (now < start_at && !initial_delay)
                {
                    scheduler.schedule(start_at, std::nullopt, use_wall_clock);
                }
                else
                {
                    const auto elapsed = std::max(now, start_at) - start_at;
                    scheduler.schedule(start_at + delay.value() * (1 + elapsed / delay.value()),
                                       std::nullopt, use_wall_clock);
                }
                if (start->modified()) { ticks.set(Int{0}); }
            }
            else { scheduler.schedule(delay.value(), std::nullopt, use_wall_clock); }

            if ((delay.modified() && !initial_delay) || (scheduled && !delay.modified()))
            {
                if (recorded_index(ticks) < max_ticks)
                {
                    ticks.set(recorded_index(ticks) + 1);
                    out.set(true);
                    // An exhausted budget has no future work to recover.
                    if (recorded_index(ticks) >= max_ticks) { scheduler.reset(); }
                }
            }
        }
    }  // namespace stream_impl_detail

    struct schedule_ts_impl
    {
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            return stream_impl_detail::schedule_checkpoint_ops();
        }

        static void eval(In<"delay", TS<TimeDelta>> delay, Scalar<"initial_delay", Bool> initial_delay,
                         Scalar<"max_ticks", Int> max_ticks, Scalar<"use_wall_clock", Bool> use_wall_clock,
                         NodeScheduler scheduler, RecordableState<TS<Int>> ticks, Out<TS<Bool>> out)
        {
            const DateTime now = scheduler.scheduling_time(use_wall_clock.value());
            stream_impl_detail::schedule_ts_eval<In<"start", TS<DateTime>>>(
                delay, nullptr, initial_delay.value(), max_ticks.value(), use_wall_clock.value(), scheduler,
                ticks, now, out);
        }

        static auto defaults()
        {
            return std::tuple{arg<"initial_delay">(true),
                              arg<"max_ticks">(std::numeric_limits<Int>::max()),
                              arg<"use_wall_clock">(false)};
        }
    };

    struct schedule_ts_start_impl
    {
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            return stream_impl_detail::schedule_checkpoint_ops();
        }

        static void eval(In<"delay", TS<TimeDelta>> delay, In<"start", TS<DateTime>, InputValidity::Unchecked> start,
                         Scalar<"initial_delay", Bool> initial_delay, Scalar<"max_ticks", Int> max_ticks,
                         Scalar<"use_wall_clock", Bool> use_wall_clock, NodeScheduler scheduler,
                         RecordableState<TS<Int>> ticks, Out<TS<Bool>> out)
        {
            const DateTime now = scheduler.scheduling_time(use_wall_clock.value());
            stream_impl_detail::schedule_ts_eval(delay, &start, initial_delay.value(), max_ticks.value(),
                                                 use_wall_clock.value(), scheduler, ticks, now, out);
        }

        static auto defaults()
        {
            return std::tuple{arg<"initial_delay">(true),
                              arg<"max_ticks">(std::numeric_limits<Int>::max()),
                              arg<"use_wall_clock">(false)};
        }
    };

    struct resample_impl
    {
        static constexpr bool replays_output_events = true;
        static void start(Scalar<"period", TimeDelta> period, NodeScheduler scheduler)
        {
            stream_impl_detail::require_positive(period.value(), "period");
            scheduler.schedule(period.value());
        }

        static void eval(In<"ts", TsVar<"S">, InputActivity::Passive, InputValidity::Unchecked> ts,
                         Scalar<"period", TimeDelta> period,
                         NodeScheduler scheduler,
                         Out<TsVar<"S">> out)
        {
            if (ts.valid()) { reconcile_current_state(out, ts.base(), {TSCurrentReconcileScope::Sample}); }
            scheduler.schedule(period.value());
        }
    };

    struct gate_impl
    {
        static constexpr bool replays_output_events = true;
        static void start(Scalar<"buffer_length", Int> buffer_length, State<stream_impl_detail::GateState> state,
                          Out<TsVar<"S">> out)
        {
            // Negative = keep only the newest |n| queued deltas (hgraph's
            // gate(..., -1) keeps the latest value); zero is meaningless.
            if (buffer_length.value() < 0) { state.modify().history.prepare(out); }
            else
            {
                stream_impl_detail::require_positive(buffer_length.value(), "buffer_length");
            }
        }

        static void eval(In<"condition", TS<Bool>, InputValidity::Unchecked> condition,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         Scalar<"buffer_length", Int> buffer_length,
                         NodeScheduler scheduler,
                         State<stream_impl_detail::GateState> state,
                         Out<TsVar<"S">> out)
        {
            auto       &current        = state.modify();
            const bool keep_newest    = buffer_length.value() < 0;
            const auto limit          = static_cast<std::size_t>(
                keep_newest ? -buffer_length.value() : buffer_length.value());
            const bool condition_true = condition.valid() && condition.value();
            bool       emitted        = false;

            if (has_change_to_forward(ts.base()))
            {
                stream_impl_detail::BufferedDelta event{ts.base()};
                if (condition_true && current.buffer.empty())
                {
                    current.history.publish(out, event);
                    emitted = true;
                }
                else if (keep_newest)
                {
                    if (current.buffer.size() >= limit)
                    {
                        current.history.remember(current.buffer.front());
                        current.buffer.pop_front();
                        current.dropped_prefix = true;
                    }
                    current.buffer.push_back(std::move(event));
                }
                else
                {
                    if (current.buffer.size() >= limit) { throw std::overflow_error("gate buffer length exceeded"); }
                    current.buffer.push_back(std::move(event));
                }
            }

            if (!emitted && condition_true && !current.buffer.empty())
            {
                current.history.publish(out, current.buffer.front(), current.dropped_prefix);
                current.buffer.pop_front();
                current.dropped_prefix = false;
                emitted = true;
            }

            if (condition_true && !current.buffer.empty()) { scheduler.schedule(MIN_TD); }
        }

        static auto defaults()
        {
            return std::tuple{arg<"buffer_length">(std::numeric_limits<Int>::max())};
        }
    };

    namespace stream_impl_detail
    {
        /** The window() result meta: a WindowResult[T] specialization with
            {buffer: TS[tuple[T,...]], index: TS[tuple[datetime,...]]}.

            TSB names are process-global nominal identities. The element type
            therefore participates in the name: a graph may wire windows over
            multiple value types without asking one ``WindowResult`` name to
            describe incompatible field schemas. */
        inline const TSValueTypeMetaData *window_result_meta(const ValueTypeMetaData *element)
        {
            auto &registry = TypeRegistry::instance();
            const auto *buffer = registry.list(element, 0, true);
            const auto *index  = registry.list(scalar_descriptor<DateTime>::value_meta(), 0, true);
            std::string name{"WindowResult["};
            name.append(element->name());
            name.push_back(']');
            return registry.tsb(name, {{"buffer", registry.ts(buffer)}, {"index", registry.ts(index)}});
        }

        [[nodiscard]] inline WindowResultBindings resolve_window_result_bindings(const TSOutputView &out)
        {
            // The bundle is the output's portable value; its two list fields
            // are the bundle's field bindings.
            const auto bundle = output_value_binding(out);
            const BundleBuilder fields{bundle};
            return WindowResultBindings{
                .values = collection_bindings_of(fields.field_binding("buffer")),
                .times  = collection_bindings_of(fields.field_binding("index")),
                .bundle = bundle,
            };
        }

        /** Refuse a negative window period while wiring. Zero is a window of the current value alone
            (duration form) or of nothing (tick form). */
        template <typename Period>
        inline void require_window_period(OperatorCallContext context)
        {
            const auto *period = context.scalar_as<Period>("period");
            if (period != nullptr && *period < Period{})
            {
                throw std::invalid_argument("window: period must not be negative");
            }
        }

        /** ``min_window_period`` of a ``window`` call that does not give one: the
            window then waits for the full period. Any given minimum is used as it
            is, so zero is ready on the first tick (hgraph#2494). */
        inline constexpr Int       omitted_window_minimum_ticks = std::numeric_limits<Int>::min();
        inline constexpr TimeDelta omitted_window_minimum_span  = TimeDelta::min();

        /** Emit the {buffer, index} bundle for the queued (time, value) entries. */
        inline void emit_window_result(const TSOutputView &out, const WindowState &state)
        {
            const auto *meta     = out.schema()->value_schema;
            const auto &bindings = state.bindings;
            ListBuilder values{bindings.values.primary, *meta->fields[0].type};
            ListBuilder times{bindings.times.primary, *meta->fields[1].type};
            for (const auto &[time, value] : state.buffer)
            {
                values.push_back(value.view());
                times.push_back_copy(&time);
            }
            BundleBuilder bundle{bindings.bundle};
            bundle.set("buffer", finish_list(values, bindings.values));
            bundle.set("index", finish_list(times, bindings.times));
            auto mutation = out.data_view().begin_mutation(out.evaluation_time());
            static_cast<void>(mutation.move_value_from(bundle.build()));
        }
    }  // namespace stream_impl_detail

    /** window(ts, period[, min_window_period]) — the deprecated cyclic-buffer
        window emitting a {buffer, index} bundle each tick (hgraph parity;
        prefer to_window). Tick-count form. */
    struct window_tick_impl
    {
        static constexpr auto name = "window_tick";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            stream_impl_detail::require_window_period<Int>(context);
            if (output_bound(resolution)) { return; }
            const auto *schema = time_series_schema_at_as<AnyTS>(context, 0);
            if (schema == nullptr || context.scalar_as<Int>("period") == nullptr) { return; }
            bind_output(resolution, stream_impl_detail::window_result_meta(schema->value_schema));
        }

        static void start(State<stream_impl_detail::WindowState> state, Out<TsVar<"__out__">> out)
        {
            state.modify().bindings =
                stream_impl_detail::resolve_window_result_bindings(static_cast<const TSOutputView &>(out));
        }

        static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Scalar<"period", Int> period,
                         Scalar<"min_window_period", Int> min_window_period,
                         State<stream_impl_detail::WindowState> state,
                         DateTime now, Out<TsVar<"__out__">> out)
        {
            auto &current = state.modify();
            current.buffer.emplace_back(now, Value{ts.base().value()});
            while (current.buffer.size() > static_cast<std::size_t>(period.value()))
            {
                current.buffer.pop_front();
            }
            const Int minimum = min_window_period.value() == stream_impl_detail::omitted_window_minimum_ticks
                                    ? period.value()
                                    : min_window_period.value();
            if (std::cmp_greater_equal(current.buffer.size(), minimum))
            {
                stream_impl_detail::emit_window_result(static_cast<const TSOutputView &>(out), current);
            }
        }

        static auto defaults()
        {
            return std::tuple{arg<"min_window_period">(stream_impl_detail::omitted_window_minimum_ticks)};
        }
    };

    /** window(ts, timedelta[, timedelta]) — the duration form. */
    struct window_time_impl
    {
        static constexpr auto name = "window_time";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            stream_impl_detail::require_window_period<TimeDelta>(context);
            if (output_bound(resolution)) { return; }
            const auto *schema = time_series_schema_at_as<AnyTS>(context, 0);
            if (schema == nullptr || context.scalar_as<TimeDelta>("period") == nullptr) { return; }
            bind_output(resolution, stream_impl_detail::window_result_meta(schema->value_schema));
        }

        static void start(State<stream_impl_detail::WindowState> state, Out<TsVar<"__out__">> out)
        {
            state.modify().bindings =
                stream_impl_detail::resolve_window_result_bindings(static_cast<const TSOutputView &>(out));
        }

        static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Scalar<"period", TimeDelta> period,
                         Scalar<"min_window_period", TimeDelta> min_window_period,
                         State<stream_impl_detail::WindowState> state,
                         DateTime now, Out<TsVar<"__out__">> out)
        {
            auto &current = state.modify();
            current.buffer.emplace_back(now, Value{ts.base().value()});
            while (!current.buffer.empty() && current.buffer.front().first < now - period.value())
            {
                current.buffer.pop_front();
            }
            const TimeDelta minimum =
                min_window_period.value() == stream_impl_detail::omitted_window_minimum_span
                    ? period.value()
                    : min_window_period.value();
            if (now - current.buffer.front().first >= minimum)
            {
                stream_impl_detail::emit_window_result(static_cast<const TSOutputView &>(out), current);
            }
        }

        static auto defaults()
        {
            return std::tuple{arg<"min_window_period">(stream_impl_detail::omitted_window_minimum_span)};
        }
    };

    struct batch_impl
    {
        /* hgraph's batch: buffer ts values while blocked; a true condition
           releases them as ONE tuple - immediately on the condition tick,
           else ``delay`` after the last data tick. */
        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const auto *schema = time_series_schema_at_as<AnyTS>(context, 1);
            if (schema == nullptr) { return; }
            auto &registry = TypeRegistry::instance();
            bind_output(resolution, registry.ts(registry.list(schema->value_schema, 0, true)));
        }

        static void start(State<stream_impl_detail::BatchState> state, Out<TsVar<"__out__">> out)
        {
            state.modify().bindings = resolve_list_bindings(static_cast<const TSOutputView &>(out));
        }

        static void eval(In<"condition", TS<Bool>, InputValidity::Unchecked> condition,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         Scalar<"delay", TimeDelta> delay,
                         Scalar<"buffer_length", Int> buffer_length,
                         Scalar<"use_wall_clock", Bool> use_wall_clock,
                         NodeScheduler scheduler,
                         State<stream_impl_detail::BatchState> state,
                         Out<TsVar<"__out__">> out)
        {
            auto &current = state.modify();
            if (ts.modified() && ts.valid())
            {
                if (std::cmp_greater_equal(current.buffer.size(), buffer_length.value()))
                {
                    throw std::overflow_error("batch buffer length exceeded");
                }
                current.buffer.push_back(capture_delta(ts.base()));
            }

            const bool condition_true = condition.valid() && condition.value();
            if (condition_true)
            {
                const bool scheduled = scheduler.is_scheduled() || scheduler.is_scheduled_now();
                if (!scheduled && !condition.modified())
                {
                    scheduler.schedule(delay.value(), std::nullopt, use_wall_clock.value());
                }
                if ((scheduler.is_scheduled_now() || condition.modified()) && !current.buffer.empty())
                {
                    const auto &erased = static_cast<const TSOutputView &>(out);
                    ListBuilder builder{current.bindings.primary, *erased.schema()->value_schema};
                    for (Value &value : current.buffer) { builder.push_back(value.view()); }
                    current.buffer.clear();
                    Value result   = finish_list(builder, current.bindings);
                    auto  mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                    static_cast<void>(mutation.move_value_from(std::move(result)));
                }
            }
        }

        static auto defaults()
        {
            return std::tuple{arg<"buffer_length">(std::numeric_limits<Int>::max()),
                              arg<"use_wall_clock">(false)};
        }
    };

    struct throttle_impl
    {
        static constexpr bool replays_output_events = true;
        /* hgraph's model: an open throttle window IS a pending scheduler
           event. Ticks inside the window accumulate; the window closing
           releases them merged. ``delay_first_tick`` buffers the tick that
           would otherwise pass straight through on a closed window. */
        static void start(State<stream_impl_detail::ThrottleState> state,
                          Out<TsVar<"S">> out)
        {
            auto &current = state.modify();
            const auto &erased = static_cast<const TSOutputView &>(out);
            const auto *schema = erased.schema();
            current.release_ops = &stream_impl_detail::throttle_release_ops_for(schema->kind);
            current.history.prepare(erased);
            if (schema->kind == TSTypeKind::TSS)
            {
                // The netted release builds {added, removed} as the output's
                // canonical delta (its layout records it); the set element
                // binding comes off the delta's set field.
                current.delta_bundle_binding = erased.data_view().layout().canonical_delta_binding;
                if (current.delta_bundle_binding == nullptr)
                {
                    throw std::logic_error("throttle: the TSS output records no canonical delta binding");
                }
                const BundleBuilder fields{current.delta_bundle_binding};
                current.set_bindings = collection_bindings_of(fields.field_binding("added"));
            }
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"period", TS<TimeDelta>, InputValidity::Unchecked> period,
                         Scalar<"delay_first_tick", Bool> delay_first_tick,
                         Scalar<"use_wall_clock", Bool> use_wall_clock,
                         NodeScheduler scheduler,
                         State<stream_impl_detail::ThrottleState> state,
                         Out<TsVar<"S">> out)
        {
            auto &current = state.modify();
            if (period.modified() && period.valid())
            {
                stream_impl_detail::require_positive(period.value(), "period");
                current.period     = period.value();
                current.has_period = true;
            }

            if (has_change_to_forward(ts.base()))
            {
                if (!current.has_period) { throw std::invalid_argument("throttle requires a valid period"); }

                stream_impl_detail::BufferedDelta event{ts.base()};
                if (scheduler.is_scheduled() || scheduler.is_scheduled_now())
                {
                    current.pending.push_back(std::move(event));
                }
                else if (delay_first_tick.value())
                {
                    current.pending.push_back(std::move(event));
                    scheduler.schedule(current.period, std::nullopt, use_wall_clock.value());
                }
                else
                {
                    current.history.publish(out, event);
                    scheduler.schedule(current.period, std::nullopt, use_wall_clock.value());
                }
            }

            if (scheduler.is_scheduled_now() && !current.pending.empty())
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                const bool emitted = current.release_ops->release(current, erased);
                current.pending.clear();
                if (emitted) { scheduler.schedule(current.period, std::nullopt, use_wall_clock.value()); }
            }

        }

        static auto defaults()
        {
            return std::tuple{arg<"delay_first_tick">(false), arg<"use_wall_clock">(false)};
        }
    };

    namespace stream_impl_detail
    {
        /** Shared take lifecycle: passivation is DERIVED from the recordable
            counter — activation is not recorded, so a restored (recovered)
            exhausted take must come up passive rather than forwarding. */
        template <typename TsSelector>
        void take_start(TsSelector &ts, Int limit, RecordableState<TS<Int>> &seen)
        {
            if (limit <= 0 || recorded_index(seen) >= limit) { ts.make_passive(); }
        }

        /** Shared take counting: forward while the counter allows, passivate
            at (or past — a restored counter) the limit. ``forward`` supplies
            the overload-selected forwarding (scalar whole-value vs container
            delta) — resolved at wiring, never branched per tick. */
        template <typename TsSelector, typename Forward>
        void take_eval(TsSelector &ts, Int limit, RecordableState<TS<Int>> &seen,
                       Forward &&forward)
        {
            const Int index = recorded_index(seen) + 1;
            if (limit <= 0 || index > limit)
            {
                // Exhausted (a restored counter can arrive here before the
                // start-derived passivation lands): never forward past count.
                ts.make_passive();
                return;
            }
            seen.set(index);
            if (index >= limit) { ts.make_passive(); }
            forward();
        }
        /** Shared take-by-time lifecycle: the window opens at the SOURCE'S
            FIRST TICK rather than at graph start, and the source passivates
            once it moves beyond the span (upstream's ``take_by_time``). The
            first tick is always inside the window, whatever the span, because
            the span is measured from it. */
        template <typename TsSelector, typename Forward>
        void take_time_eval(TsSelector &ts, TimeDelta span,
                            RecordableState<TS<DateTime>> &opened, Forward &&forward)
        {
            // A source that is gone has no time of its own (hgraph#2608).
            const DateTime now = ts.valid() ? ts.base().last_modified_time() : ts.base().evaluation_time();
            if (!opened.valid()) { opened.set(now); }
            if (now - opened.value().template checked_as<DateTime>() > span)
            {
                ts.make_passive();
                return;
            }
            forward();
        }
    }  // namespace stream_impl_detail

    /** take(ts, timedelta) over a SCALAR TS: the duration form of the count
        overload below, and the only spelling released hgraph offers besides
        the count (parity #818 item 2.4). */
    struct take_by_time_scalar_impl
    {
        static constexpr auto name = "take_by_time_scalar";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return time_series_arg_matches<AnyTS>(context, 0) &&
                   context.scalar_as<TimeDelta>("count") != nullptr;
        }

        static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Scalar<"count", TimeDelta> count,
                         RecordableState<TS<DateTime>> opened, Out<TS<ScalarVar<"T">>> out)
        {
            stream_impl_detail::take_time_eval(ts, count.value(), opened,
                                               [&] { out.apply(ts.base().value()); });
        }
    };

    /** The duration limit uses the same live changes as count-based take. */
    struct take_by_time_impl
    {
        static constexpr bool replays_output_events = true;
        static constexpr auto name = "take_by_time_delta";

        // The validity that checkpoints sign (component_recovery_plan.md,
        // hgraph#2608). ``eval`` applies its own.
        using signature_args = std::tuple<In<"ts", TsVar<"S">>, Scalar<"count", TimeDelta>,
                                          RecordableState<TS<DateTime>>, Out<TsVar<"S">>>;

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.scalar_as<TimeDelta>("count") != nullptr;
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts, Scalar<"count", TimeDelta> count,
                         RecordableState<TS<DateTime>> opened, Out<TsVar<"S">> out)
        {
            if (!has_change_to_forward(ts.base())) { return; }
            stream_impl_detail::take_time_eval(
                ts, count.value(), opened,
                [&] { forward_change(out, ts.base()); });
        }
    };

    /** take over a SCALAR TS: whole-value forwarding — a scalar's delta IS
        its value, so the general overload's owned-delta capture would be
        pure overhead. Selected by the typed signature (concrete outranks
        the ~S generic). */
    struct take_scalar_impl
    {
        static constexpr auto name = "take_scalar";

        static auto defaults() { return std::tuple{arg<"count">(Int{1})}; }

        static void start(In<"ts", TS<ScalarVar<"T">>, InputValidity::Unchecked> ts,
                          Scalar<"count", Int> count, RecordableState<TS<Int>> seen)
        {
            stream_impl_detail::take_start(ts, count.value(), seen);
        }

        static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Scalar<"count", Int> count,
                         RecordableState<TS<Int>> seen, Out<TS<ScalarVar<"T">>> out)
        {
            stream_impl_detail::take_eval(ts, count.value(), seen,
                                          [&] { out.apply(ts.base().value()); });
        }
    };

    /** Forward live changes until the count is exhausted. */
    struct take_impl
    {
        static constexpr bool replays_output_events = true;
        static constexpr auto name = "take_delta";

        // As for take_by_time_impl.
        using signature_args = std::tuple<In<"ts", TsVar<"S">>, Scalar<"count", Int>,
                                          RecordableState<TS<Int>>, Out<TsVar<"S">>>;

        static auto defaults() { return std::tuple{arg<"count">(Int{1})}; }

        static void start(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                          Scalar<"count", Int> count, RecordableState<TS<Int>> seen)
        {
            stream_impl_detail::take_start(ts, count.value(), seen);
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts, Scalar<"count", Int> count,
                         RecordableState<TS<Int>> seen, Out<TsVar<"S">> out)
        {
            if (!has_change_to_forward(ts.base())) { return; }
            stream_impl_detail::take_eval(
                ts, count.value(), seen,
                [&] { forward_change(out, ts.base()); });
        }
    };

    /** drop over a SCALAR TS: whole-value forwarding throughout. */
    struct drop_scalar_impl
    {
        static constexpr auto name = "drop_scalar";

        static auto defaults() { return std::tuple{arg<"count">(Int{1})}; }

        static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Scalar<"count", Int> count,
                         RecordableState<TS<Int>> seen, Out<TS<ScalarVar<"T">>> out)
        {
            const Int index = stream_impl_detail::recorded_index(seen);
            if (index >= count.value()) { out.apply(ts.base().value()); }
            seen.set(index + 1);
        }
    };

    /** drop over any other shape: whole-value sync on the first forwarded
        tick (the dropped prefix's deltas were skipped), deltas thereafter. */
    struct drop_impl
    {
        static constexpr bool replays_output_events = true;
        static constexpr auto name = "drop_delta";

        // As for take_by_time_impl.
        using signature_args = std::tuple<In<"ts", TsVar<"S">>, Scalar<"count", Int>,
                                          RecordableState<TS<Int>>, Out<TsVar<"S">>>;

        static auto defaults() { return std::tuple{arg<"count">(Int{1})}; }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts, Scalar<"count", Int> count,
                         RecordableState<TS<Int>> seen, Out<TsVar<"S">> out)
        {
            if (!has_change_to_forward(ts.base())) { return; }
            const Int index = stream_impl_detail::recorded_index(seen);
            if (index > count.value()) { forward_change(out, ts.base()); }
            // A source lost at this point leaves nothing to publish; the next
            // one lists all its members as added.
            else if (index == count.value() && ts.valid())
            {
                reconcile_current_state(out, ts.base(), {TSCurrentReconcileScope::Sample});
            }
            seen.set(index + 1);
        }
    };

    struct take_reset_impl
    {
        static constexpr bool replays_output_events = true;
        /* ``take(ts, reset, count)``: forward the first ``count`` ticks, then
           passivate ts; a reset tick re-arms the counter and reactivates. */
        static auto defaults() { return std::tuple{arg<"count">(Int{1})}; }

        static void start(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                          Scalar<"count", Int> count, RecordableState<TS<Int>> seen)
        {
            // Same derivation as take: a restored exhausted counter comes up
            // passive; a later reset tick re-arms via make_active in eval.
            const Int limit = count.value();
            if (limit <= 0 || stream_impl_detail::recorded_index(seen) >= limit)
            {
                ts.make_passive();
            }
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", SIGNAL, InputValidity::Unchecked> reset,
                         Scalar<"count", Int> count, RecordableState<TS<Int>> seen,
                         State<stream_impl_detail::ForwardState> forwarded, Out<TsVar<"S">> out)
        {
            const Int limit = count.value();
            if (reset.modified())
            {
                seen.set(Int{0});
                stream_impl_detail::skip_tick(forwarded);  // the ticks since the count ran out
                // Re-arm only when there is something to take: reactivating a
                // zero-count take resurrects a node that can never emit.
                if (limit > 0) { ts.make_active(); }
            }
            if (!has_change_to_forward(ts.base()) || limit <= 0)
            {
                if (!ts.valid()) { stream_impl_detail::skip_tick(forwarded); }
                return;
            }
            const Int index = stream_impl_detail::recorded_index(seen) + 1;
            if (index > limit)
            {
                // A restored counter at (or past) count: >= keeps the guard
                // exact where the old == test forwarded indefinitely.
                ts.make_passive();
                return;
            }
            seen.set(index);
            if (index >= limit) { ts.make_passive(); }
            stream_impl_detail::forward_tick(out, ts.base(), forwarded);
        }
    };

    struct drop_time_impl
    {
        static constexpr bool replays_output_events = true;
        /* ``drop(ts, period)``: drop ticks until ``period`` has elapsed since
           the first tick, then forward the rest.

           The gate OPENS on a schedule, not on an input tick. A sparse series
           whose last tick falls inside the window would otherwise stay
           suppressed until it ticked again, so the value it held when the
           window expired was never published at all -- released hgraph emits
           it at the boundary cycle (issue #810 item 7.1). That is the same
           reopen rule ``filter_`` follows: when a gate opens, the current
           value is news. */
        /** Tagged so re-arming replaces the pending alarm rather than adding
            another: an untagged repeat would fire again after the gate opened
            and republish the current value at a cycle nothing ticked. */
        static constexpr auto boundary_alarm = "drop-window-boundary";

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         Scalar<"period", TimeDelta> period,
                         RecordableState<TS<DateTime>> first,
                         State<stream_impl_detail::ForwardState> forwarded, NodeScheduler scheduler,
                         DateTime now, Out<TsVar<"S">> out)
        {
            if (!ts.valid() && (!first.valid() || !has_change_to_forward(ts.base())))
            {
                stream_impl_detail::skip_tick(forwarded);
                return;
            }
            if (!first.valid()) { first.set(now); }
            const auto opened_at = first.value().checked_as<DateTime>();
            if (now - opened_at > period.value())
            {
                stream_impl_detail::forward_tick(out, ts.base(), forwarded);
                return;
            }
            // The gate is still closed, so make sure we wake at the boundary
            // whether this is the first value or a RESTORED state resuming
            // mid-window. Arming only on first sight left a recovered node
            // with no alarm, and a sparse source then never reached the
            // boundary at all -- the very defect this operator was fixed for.
            scheduler.schedule(opened_at + period.value() + MIN_TD, boundary_alarm);
        }
    };

    struct step_impl
    {
        static constexpr bool replays_output_events = true;
        static void start(Scalar<"step_size", Int> step_size)
        {
            stream_impl_detail::require_positive(step_size.value(), "step_size");
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts, Scalar<"step_size", Int> step_size,
                         RecordableState<TS<Int>> seen, State<stream_impl_detail::ForwardState> forwarded,
                         Out<TsVar<"S">> out)
        {
            if (!has_change_to_forward(ts.base()))
            {
                stream_impl_detail::skip_tick(forwarded);
                return;
            }
            const Int index = stream_impl_detail::recorded_index(seen);
            if (index % step_size.value() == 0) { stream_impl_detail::forward_tick(out, ts.base(), forwarded); }
            else { stream_impl_detail::skip_tick(forwarded); }
            seen.set(index + 1);
        }
    };

    struct slice_impl
    {
        static constexpr bool replays_output_events = true;
        static void start(Scalar<"step_size", Int> step_size)
        {
            stream_impl_detail::require_positive(step_size.value(), "step_size");
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts, Scalar<"start", Int> start,
                         Scalar<"stop", Int> stop, Scalar<"step_size", Int> step_size,
                         RecordableState<TS<Int>> seen, State<stream_impl_detail::ForwardState> forwarded,
                         Out<TsVar<"S">> out)
        {
            if (!has_change_to_forward(ts.base()))
            {
                stream_impl_detail::skip_tick(forwarded);
                return;
            }
            const Int index = stream_impl_detail::recorded_index(seen);
            seen.set(index + 1);

            if (start.value() < 0) { return; }
            if (index < start.value()) { return; }
            if (stop.value() >= 0 && index >= stop.value()) { return; }
            if ((index - start.value()) % step_size.value() == 0)
            {
                stream_impl_detail::forward_tick(out, ts.base(), forwarded);
            }
            else { stream_impl_detail::skip_tick(forwarded); }
        }
    };

    /** rolling_average(ts, period[, min_window_period]) — the TICK form
        (hgraph's window helper): ``(sum(ts) - sum(lag(ts, period)))`` over
        the full period, with partial-window denominators from
        ``min_window_period`` onward. */
    struct rolling_average_tick_compose
    {
        static constexpr auto name = "rolling_average_tick";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.scalar_as<Int>("period") != nullptr;
        }

        static Port<TS<Float>> compose(Wiring &w, NamedPort<"ts", TS<ScalarVar<"T">>> ts, Scalar<"period", Int> period,
                            Scalar<"min_window_period", Int> min_window_period)
        {
            auto current = wire<sum_>(w, ts);
            auto delayed = wire<sum_>(w, wire<lag>(w, ts, period.value()));
            if (min_window_period.value() <= 0)
            {
                auto denom = wire<const_, TS<Float>>(w, Float(period.value()));
                return wire<div_>(w, wire<sub_>(w, current, delayed), denom).as<TS<Float>>();
            }
            // The early window: ticks counted from min_window_period up to
            // period cap the denominator, and the missing lagged sum is a
            // sampled zero (upstream's if_then_else/count/take/drop shape).
            auto counted = wire<drop>(w, wire<stream_impl_detail::tick_count>(w, wire<take>(w, ts, period.value())),
                                      min_window_period.value() - 1);
            auto capped  = wire<min_>(w, counted, wire<const_, TS<Int>>(w, Int{period.value()}));
            const auto *element =
                time_series_schema_as<AnyTS>(ts.erased().schema)->value_schema;
            Value zero{ValuePlanFactory::instance().type_for(element)};
            auto fallback     = wire<sample>(w, counted, wire<const_>(w, std::move(zero)));
            auto safe_delayed = wire<default_>(w, delayed, fallback);
            return wire<div_>(w, wire<sub_>(w, current, safe_delayed), capped).as<TS<Float>>();
        }

        static auto defaults()
        {
            return std::tuple{arg<"min_window_period">(Int{0})};
        }
    };

    /** rolling_average(ts, timedelta[, timedelta]) — the DURATION form:
        the tick-count denominator is the covered window's tick delta, NaN
        while empty. */
    struct rolling_average_time_compose
    {
        static constexpr auto name = "rolling_average_time";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.scalar_as<TimeDelta>("period") != nullptr;
        }

        static Port<TS<Float>> compose(Wiring &w, NamedPort<"ts", TS<ScalarVar<"T">>> ts,
                                       Scalar<"period", TimeDelta> period,
                                       Scalar<"min_window_period", TimeDelta> min_window_period)
        {
            auto lagged        = wire<lag>(w, ts, period.value());
            auto current       = wire<sum_>(w, ts);
            auto delayed       = wire<sum_>(w, lagged);
            auto delayed_count = wire<stream_impl_detail::tick_count>(w, lagged);
            if (min_window_period.value() > TimeDelta{0})
            {
                delayed_count =
                    wire<default_>(w, delayed_count, wire<const_, TS<Int>>(w, Int{0}, arg<"delay">(period.value())));
            }
            auto delta_ticks = wire<sub_>(w, wire<stream_impl_detail::tick_count>(w, ts), delayed_count);
            auto empty       = wire<eq_>(w, delta_ticks, wire<const_, TS<Int>>(w, Int{0}));
            auto nan   = wire<const_, TS<Float>>(w, std::numeric_limits<Float>::quiet_NaN());
            auto denom = wire<if_then_else>(w, empty, nan, wire<convert, TS<Float>>(w, delta_ticks));
            return wire<div_>(w, wire<convert, TS<Float>>(w, wire<sub_>(w, current, delayed)), denom).as<TS<Float>>();
        }

        static auto defaults()
        {
            return std::tuple{arg<"min_window_period">(TimeDelta{0})};
        }
    };

    struct dedup_scalar_impl
    {
        static void eval(In<"ts", TS<ScalarVar<"T">>> ts,
                         RecordableState<TS<ScalarVar<"T">>> last,
                         Out<TS<ScalarVar<"T">>> out)
        {
            const ValueView value = ts.base().value();
            if (!last.valid() || !last.value().equals(value)) { out.apply(value); }
            last.apply(value);
        }
    };

    /** dedup over a TSD: per-element dedup via map_ — unchanged element
        values do not tick, key removals forward (hgraph's type-directed
        dedup_default for dicts). */
    struct dedup_tsd_map
    {
        static constexpr auto name = "dedup_tsd_map";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            tsl_itemwise_impl_detail::resolve_map_output<dedup>(resolution, context);
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return context.args.size() == 1 && time_series_schema_at_as<AnyTSD>(context, 0) != nullptr;
        }

        static auto compose(Wiring &w, NamedPort<"ts", TSD<ScalarVar<"K">, TsVar<"V">>> ts)
        {
            return wire<map_>(w, fn<dedup>(), ts);
        }
    };

    /**
     * TSS deltas are already canonical membership changes: applying an add
     * for a present key or a remove for an absent key does not tick.
     * Reapplying only that canonical delta filters empty replay ticks while
     * preserving real additions and removals.
     *
     * A set that arrives after a time without a source lists every member as
     * added and none as removed, so the members only the old source had are
     * found by comparing with the output (hgraph#2451). While there is no
     * source the output is empty (hgraph#2461).
     */
    struct dedup_tss_impl
    {
        // As for take_by_time_impl.
        using signature_args = std::tuple<In<"ts", TSS<ScalarVar<"K">>>, Out<TSS<ScalarVar<"K">>>>;

        static void eval(In<"ts", TSS<ScalarVar<"K">>, InputValidity::Unchecked> ts,
                         Out<TSS<ScalarVar<"K">>> out)
        {
            if (!ts.valid())
            {
                forward_change(out.base(), ts.base());
                return;
            }
            const TSSInputView &set = ts;
            std::vector<Value>  stale;
            if (ts.base().delta_is_sampled_rebind())
            {
                for (const ValueView &key : out.values())
                {
                    if (!set.contains(key)) { stale.emplace_back(key); }
                }
            }
            auto mutation = out.begin_mutation(out.evaluation_time());
            for (const Value &key : stale) { (void)mutation.remove(key.view()); }
            for (const ValueView &key : set.removed()) { (void)mutation.remove(key); }
            for (const ValueView &key : set.added()) { (void)mutation.add(key); }
        }
    };

    struct dedup_float_tol_impl
    {
        /* ``dedup(ts, abs_tol=...)``: floats within ``abs_tol`` of the last
           emitted value count as duplicates. The default matches upstream's
           float overload (abs_tol=1e-15), so a plain ``dedup(TS[float])``
           is tolerance-based, not exact (parity issue #69). */
        static auto defaults()
        {
            return std::tuple{arg<"abs_tol">(Float{1e-15})};
        }

        static void eval(In<"ts", TS<Float>> ts, In<"abs_tol", TS<Float>> abs_tol,
                         RecordableState<TS<Float>> last, Out<TS<Float>> out)
        {
            const Float value = ts.value();
            if (last.valid())
            {
                const Float difference = value - last.value().checked_as<Float>();
                const Float tolerance  = abs_tol.value();
                if (-tolerance < difference && difference < tolerance) { return; }
            }
            out.set(value);
            last.set(value);
        }
    };

    // One translation unit per group (stream_impl_<group>.cpp); see
    // "Registration translation units" in the operators developer guide.
    void register_stream_flow_overloads();
    void register_stream_window_overloads();
    void register_stream_operators();
}  // namespace hgraph::stdlib

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_STREAM_IMPL_H
