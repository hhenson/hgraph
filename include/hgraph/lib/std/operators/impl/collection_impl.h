#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_COLLECTION_IMPL_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_COLLECTION_IMPL_H

/**
 * Collection-operator overloads (catalogue: ``operators/collection.h``).
 *
 * This header holds the templated/static-node bodies for collection views,
 * scalar map transforms, TSS/TSD/TSL aggregates, set algebra, partitioning,
 * and the combine-to-TSD family. Registration lives in
 * ``src/hgraph/lib/std/operators/collection_impl.cpp``.
 */

#include <functional>
#include <hgraph/lib/std/lifted_kernels.h>
#include <hgraph/lib/std/value_util.h>              // ResolvedBindings + finish_* helpers
#include <hgraph/lib/std/operators/arithmetic.h>
#include <hgraph/lib/std/operators/collection.h>
#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/operators/comparison.h>
#include <hgraph/lib/std/operators/impl/collection_input_semantics.h>
#include <hgraph/types/operator_type_resolution.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/lib/std/operators/impl/tsb_itemwise_impl.h>
#include <hgraph/lib/std/operators/impl/tsl_itemwise_impl.h>
#include <hgraph/lib/std/operators/logical.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/lift.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/ts_delta.h>   // reconcile_current_state
#include <hgraph/types/value/value_hash.h>

#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <compare>
#include <cmath>
#include <limits>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

namespace hgraph::stdlib
{
    namespace collection_impl_detail
    {
        /** Two-level map kernels (partition / flip_keys / uncollapse) cache
            the inner AND outer map bindings; single-level kernels use inner
            only. Resolved once in start (lock-free per-tick ruling). */
        struct MapKernelBindings
        {
            ResolvedBindings inner{};
            ResolvedBindings outer{};
        };

        /** combine_cs's start-resolved bindings, and for each field of its
            input TSB the target field it sets. The fields are matched by name
            once, in start; searching the target per input field on every tick
            cost the square of the field count per tick. */
        struct CombineCsBindings
        {
            /// An input field without a name, which is not part of the value.
            static constexpr std::size_t unnamed = std::numeric_limits<std::size_t>::max();

            ResolvedBindings resolved{};
            /// Per input field: its target field, `unnamed`, or the target's
            /// field count when the target has no field of that name.
            std::vector<std::size_t> targets{};
        };

        /** The storage each input of a ``tss_binary`` or ``tsd_binary``
            operator read at its last evaluation, null while that input had no
            value, and the time of that evaluation. */
        struct OperandSources
        {
            const void *lhs{nullptr};
            const void *rhs{nullptr};
            DateTime    evaluated{MIN_DT};

            bool operator==(const OperandSources &) const = default;

            /** True when what ``lhs`` and ``rhs`` report for this cycle is all
                that happened to them since ``previous``. A passive input does
                not run the node, so it may have changed unseen. */
            template <typename Input>
            [[nodiscard]] bool follows(const OperandSources &previous, const Input &lhs_input,
                                       const Input &rhs_input) const
            {
                const auto moved = [](const Input &input) {
                    if constexpr (requires { input.key_set_sampled(); }) { return input.key_set_sampled(); }
                    else { return input.sampled(); }
                };
                const auto followed = [&](const Input &input) {
                    return !moved(input) && (input.active() || input.last_modified_time() <= previous.evaluated);
                };
                return lhs == previous.lhs && rhs == previous.rhs && followed(lhs_input) && followed(rhs_input);
            }
        };

        /** When each operand of a dictionary ``union`` was last re-pointed. */
        struct OperandSamples
        {
            DateTime lhs{MIN_DT};
            DateTime rhs{MIN_DT};
            /** An operand may have been re-pointed before this time without a
                record of it here: the node restored a checkpoint that did not
                say (hgraph#2572). ``MIN_DT`` when nothing is missing. */
            DateTime unknown_before{MIN_DT};
        };

        /** The state of a ``tsd_binary`` operator. */
        struct DictSources
        {
            OperandSources operands{};
            /** For ``union``: the samples from before a restore, which the
                restored inputs do not report. Never per-tick state. */
            OperandSamples restored_samples{};
            /** Set by a restore, so that the start that follows keeps it. */
            bool restored{false};
            /** For ``union``: whether the output's collection child of a key
                follows lhs (or else rhs). It holds only keys that both
                operands had when one of them ticked; a key without an entry
                takes the whole child once. */
            ankerl::unordered_dense::map<Value, bool, ValueHash, ValueEqual> follows_lhs{};
        };

        /**
         * Inner map builders grouped by label, in order of first appearance.
         * The label index is what keeps grouping n items linear: finding the
         * group by searching the list made it n times the number of groups.
         */
        struct GroupedMapBuilders
        {
            std::vector<std::pair<Value, MapBuilder>> groups{};
            ankerl::unordered_dense::map<Value, std::size_t, ValueHash, ValueEqual> positions{};

            template <typename Make> [[nodiscard]] MapBuilder &at(const ValueView &label, Make &&make)
            {
                if (const auto found = positions.find(label); found != positions.end())
                {
                    return groups[found->second].second;
                }
                positions.emplace(Value{label}, groups.size());
                groups.emplace_back(Value{label}, make());
                return groups.back().second;
            }
        };
    }  // namespace collection_impl_detail
}  // namespace hgraph::stdlib

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<stdlib::collection_impl_detail::MapKernelBindings>
    {
        static constexpr std::string_view value{"stdlib.map_kernel_bindings"};
    };

    template <>
    struct scalar_name<stdlib::collection_impl_detail::CombineCsBindings>
    {
        static constexpr std::string_view value{"stdlib.combine_cs_bindings"};
    };

    template <>
    struct scalar_name<stdlib::collection_impl_detail::OperandSources>
    {
        static constexpr std::string_view value{"stdlib.operand_sources"};
    };

    template <>
    struct scalar_name<stdlib::collection_impl_detail::DictSources>
    {
        static constexpr std::string_view value{"stdlib.dict_sources"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    namespace collection_impl_detail
    {
        inline void apply_tss_delta(TSSOutputView &out, const std::vector<Value> &removed,
                                    const std::vector<Value> &added)
        {
            if (removed.empty() && added.empty())
            {
                // An evaluated set expression has a current value even when
                // that value is empty. Do not emit repeated empty ticks once
                // the identity has been published.
                if (!out.valid())
                {
                    auto mutation = out.begin_mutation(out.evaluation_time());
                    mutation.touch();
                }
                return;
            }

            auto mutation = out.begin_mutation(out.evaluation_time());
            for (const Value &member : removed) { (void)mutation.remove(member.view()); }
            for (const Value &member : added) { (void)mutation.add(member.view()); }
        }

        /**
         * ``keys_(tsd) -> TSS[K]`` — the dictionary's key set as a ZERO-COPY
         * projection over the same output (``TSDOutputView::key_set``): no
         * node is wired; the returned port addresses the dict's key-set view
         * via the ``ts_key_set_path_component`` path sentinel. This is the
         * C++ analogue of Python's ``keys_tsd_as_tss`` REF.
         */
        /** keys_[OUT: TS[Set[K]]](tsd): the key set as a VALUE snapshot
            (hgraph's keys_ TS[Set] overload) - the full set on every key
            change, not the TSS projection. */
        struct keys_tsd_as_set
        {
            static constexpr auto name = "keys_tsd_as_set";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
            {
                // The output pattern TS<ScalarVar<"S">> binds S from the
                // REQUESTED output (keys_[OUT: TS[Set[K]]]).
                const auto *element = resolution.find_scalar("S");
                if (element == nullptr || element->value_kind() != ValueTypeKind::Set) { return false; }
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                return schema != nullptr && schema->key_type() == element->element_type;
            }

            static void start(State<ResolvedBindings> bindings, Out<TS<ScalarVar<"S">>> out)
            {
                bindings.set(resolve_set_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             State<ResolvedBindings> bindings, Out<TS<ScalarVar<"S">>> out)
            {
                const TSDInputView &dict     = ts;
                const auto         &erased   = static_cast<const TSOutputView &>(out);
                const auto          resolved = bindings.get();
                SetBuilder builder{resolved.primary};
                for (const auto key : dict.keys()) { (void)builder.insert(key); }
                Value set = finish_set(builder, resolved);
                if (erased.data_view().has_current_value() && erased.value().equals(set.view())) { return; }
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(set)));
            }
        };

        /** values_[TSS[V]](tsd): the dictionary's VALUES as a TSS (hgraph's
            values_tsd_to_tss - own-output reconciliation; expensive on a
            large dict by design). */
        struct values_tsd_as_tss
        {
            static constexpr auto name = "values_tsd_as_tss";

            static void start(State<ResolvedBindings> bindings, Out<TSS<ScalarVar<"E">>> out)
            {
                // TSS value schema = Set[element]; the element binding builds it.
                TSSOutputView &erased = out;
                bindings.set(resolve_set_bindings(erased.base()));
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<ScalarVar<"E">>>> ts,
                             State<ResolvedBindings> bindings, Out<TSS<ScalarVar<"E">>> out)
            {
                const TSDInputView  &dict     = ts;
                const auto           resolved = bindings.get();
                SetBuilder union_builder{resolved.primary};
                for (auto &&[key, child] : dict.items())
                {
                    if (child.valid()) { (void)union_builder.insert(child.value()); }
                }
                Value current = finish_set(union_builder, resolved);
                auto  current_set = current.view().as_set();

                std::vector<Value> removed;
                for (const ValueView &value : out.values())
                {
                    if (!current_set.contains(value)) { removed.emplace_back(value); }
                }
                std::vector<Value> added;
                for (const ValueView &value : current_set.values())
                {
                    if (!out.contains(value)) { added.emplace_back(value); }
                }
                apply_tss_delta(out, removed, added);
            }
        };

        struct keys_tsd
        {
            static constexpr auto name = "keys_tsd";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                // The zero-copy TSS projection serves TSS requests only; a
                // requested TS[Set[K]] snapshot goes to keys_tsd_as_set.
                const auto *requested = resolution.find_ts("__out__");
                return requested == nullptr || requested->kind == TSTypeKind::TSS;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (resolution.find_ts("__out__") != nullptr) { return; }
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                if (schema == nullptr) { return; }
                resolution.bind_ts("__out__", TypeRegistry::instance().tss(schema->key_type()));
            }

            static WiringPortRef compose(Wiring &, NamedPort<"ts", TSD<ScalarVar<"K">, TsVar<"V">>> ts)
            {
                return subgraph_wiring_detail::tsd_key_set_ref(ts.erased());
            }
        };

        [[nodiscard]] inline bool tss_equal(const TSSInputView &lhs, const TSSInputView &rhs)
        {
            if (lhs.size() != rhs.size()) { return false; }
            for (const ValueView &key : lhs.values())
            {
                if (!rhs.contains(key)) { return false; }
            }
            return true;
        }

        struct not_tss
        {
            static constexpr auto name = "not_tss";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<ScalarVar<"K">>, InputValidity::Unchecked> ts, Out<TS<Bool>> out)
            {
                if (!collection_input_semantics::has_bound_source(ts)) { return; }
                // hgraph parity: ticks only when the answer CHANGES.
                const Bool value = ts.empty();
                if (!out.valid() || out.value().checked_as<Bool>() != value) { out.set(value); }
            }
        };

        struct not_tsd
        {
            static constexpr auto name = "not_tsd";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             Out<TS<Bool>> out)
            {
                if (!collection_input_semantics::has_bound_source(ts)) { return; }
                // hgraph parity: ticks only when the answer CHANGES.
                const Bool value = ts.empty();
                if (!out.valid() || out.value().checked_as<Bool>() != value) { out.set(value); }
            }
        };

        struct and_tss
        {
            static constexpr auto name = "and_tss";

            static void eval(In<"lhs", TSS<ScalarVar<"K">>> lhs, In<"rhs", TSS<ScalarVar<"K">>> rhs,
                             Out<TS<Bool>> out)
            {
                out.set(!lhs.empty() && !rhs.empty());
            }
        };

        struct or_tss
        {
            static constexpr auto name = "or_tss";

            static void eval(In<"lhs", TSS<ScalarVar<"K">>> lhs, In<"rhs", TSS<ScalarVar<"K">>> rhs,
                             Out<TS<Bool>> out)
            {
                out.set(!lhs.empty() || !rhs.empty());
            }
        };

        struct eq_tss
        {
            static constexpr auto name = "eq_tss";

            static void eval(In<"lhs", TSS<ScalarVar<"K">>> lhs, In<"rhs", TSS<ScalarVar<"K">>> rhs,
                             Out<TS<Bool>> out)
            {
                out.set(tss_equal(lhs, rhs));
            }
        };

        /** eq_(tsd, tsd, epsilon=ts): float dictionaries compare within a
            ticking tolerance (hgraph's epsilon comparison). */
        struct eq_tsd_epsilon
        {
            static constexpr auto name = "eq_tsd_epsilon";

            static void eval(In<"lhs", TSD<ScalarVar<"K">, TS<Float>>> lhs,
                             In<"rhs", TSD<ScalarVar<"K">, TS<Float>>> rhs, In<"epsilon", TS<Float>> epsilon,
                             Out<TS<Bool>> out)
            {
                const TSDInputView &lhs_dict = lhs;
                const TSDInputView &rhs_dict = rhs;
                const Float         eps      = epsilon.value();

                bool equal = lhs_dict.size() == rhs_dict.size();
                if (equal)
                {
                    for (auto &&[key, child] : lhs_dict.items())
                    {
                        if (!rhs_dict.contains(key)) { equal = false; break; }
                        auto other = rhs_dict.at(key);
                        if (!child.valid() || !other.valid()) { equal = false; break; }
                        const Float a = child.value().checked_as<Float>();
                        const Float b = other.value().checked_as<Float>();
                        const Float diff = a > b ? a - b : b - a;
                        if (diff > eps) { equal = false; break; }
                    }
                }
                out.set(equal);
            }
        };

        struct min_tss_unary
        {
            static constexpr auto name = "min_tss_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<ScalarVar<"K">>> ts,
                             Out<TS<ScalarVar<"K">>> out)
            {
                const TSSInputView &set = ts;
                std::optional<Value> best;
                for (const ValueView &key : set.values())
                {
                    if (!best.has_value() || key.compare(best->view()) == std::partial_ordering::less)
                    {
                        best.emplace(key);
                    }
                }
                if (best.has_value()) { out.apply(best->view()); }
            }
        };

        struct max_tss_unary
        {
            static constexpr auto name = "max_tss_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<ScalarVar<"K">>> ts,
                             Out<TS<ScalarVar<"K">>> out)
            {
                const TSSInputView &set = ts;
                std::optional<Value> best;
                for (const ValueView &key : set.values())
                {
                    if (!best.has_value() || key.compare(best->view()) == std::partial_ordering::greater)
                    {
                        best.emplace(key);
                    }
                }
                if (best.has_value()) { out.apply(best->view()); }
            }
        };

        /** min_/max_ over a TSS with a default for the EMPTY set. */
        template <bool Min>
        struct extremum_tss_default
        {
            static constexpr auto name = Min ? "min_tss_default" : "max_tss_default";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<ScalarVar<"K">>> ts,
                             In<"default_value", TS<ScalarVar<"K">>, InputValidity::Unchecked> default_value,
                             Out<TS<ScalarVar<"K">>> out)
            {
                const TSSInputView  &set = ts;
                std::optional<Value> best;
                for (const ValueView &key : set.values())
                {
                    if (!best.has_value() ||
                        (Min ? key.compare(best->view()) == std::partial_ordering::less
                             : key.compare(best->view()) == std::partial_ordering::greater))
                    {
                        best.emplace(key);
                    }
                }
                if (best.has_value())
                {
                    out.apply(best->view());
                    return;
                }
                if (default_value.valid()) { out.apply(default_value.base().value()); }
            }
        };

        struct min_tsd_unary
        {
            static constexpr auto name = "min_tsd_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<ScalarVar<"V">>>> ts,
                             Out<TS<ScalarVar<"V">>> out)
            {
                const TSDInputView &dict = ts;
                std::optional<Value> best;
                for (const TSInputView &child : dict.valid_values())
                {
                    const ValueView value = child.value();
                    if (!best.has_value() || value.compare(best->view()) == std::partial_ordering::less)
                    {
                        best.emplace(value);
                    }
                }
                if (best.has_value()) { out.apply(best->view()); }
            }
        };

        struct max_tsd_unary
        {
            static constexpr auto name = "max_tsd_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<ScalarVar<"V">>>> ts,
                             Out<TS<ScalarVar<"V">>> out)
            {
                const TSDInputView &dict = ts;
                std::optional<Value> best;
                for (const TSInputView &child : dict.valid_values())
                {
                    const ValueView value = child.value();
                    if (!best.has_value() || value.compare(best->view()) == std::partial_ordering::greater)
                    {
                        best.emplace(value);
                    }
                }
                if (best.has_value()) { out.apply(best->view()); }
            }
        };

        struct min_tsl_unary
        {
            static constexpr auto name = "min_tsl_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<ScalarVar<"V">>, SIZE<"N">>> ts,
                             Out<TS<ScalarVar<"V">>> out)
            {
                std::optional<Value> best;
                for (std::size_t i = 0; i < ts.size(); ++i)
                {
                    auto child = ts[i];
                    if (!child.valid()) { continue; }
                    const ValueView value = child.base().value();
                    if (!best.has_value() || value.compare(best->view()) == std::partial_ordering::less)
                    {
                        best.emplace(value);
                    }
                }
                if (best.has_value()) { out.apply(best->view()); }
            }
        };

        struct max_tsl_unary
        {
            static constexpr auto name = "max_tsl_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<ScalarVar<"V">>, SIZE<"N">>> ts,
                             Out<TS<ScalarVar<"V">>> out)
            {
                std::optional<Value> best;
                for (std::size_t i = 0; i < ts.size(); ++i)
                {
                    auto child = ts[i];
                    if (!child.valid()) { continue; }
                    const ValueView value = child.base().value();
                    if (!best.has_value() || value.compare(best->view()) == std::partial_ordering::greater)
                    {
                        best.emplace(value);
                    }
                }
                if (best.has_value()) { out.apply(best->view()); }
            }
        };

        template <typename T>
        struct sum_tss_unary
        {
            static constexpr auto name = "sum_tss_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<T>> ts, Out<TS<T>> out)
            {
                T total{};
                for (const T &key : ts.values()) { total = lifted_kernel_detail::wrapping_add(total, key); }
                out.set(total);
            }
        };

        template <typename T, auto N>
        [[nodiscard]] inline std::tuple<Float, std::size_t, std::size_t> tsl_sum_valid_and_size(
            const In<"ts", TSL<TS<T>, N>> &ts)
        {
            Float       total       = 0.0;
            std::size_t valid_count = 0;
            const auto  size        = ts.size();
            for (std::size_t i = 0; i < size; ++i)
            {
                auto child = ts[i];
                if (!child.valid()) { continue; }
                total += static_cast<Float>(child.value());
                ++valid_count;
            }
            return {total, valid_count, size};
        }

        template <typename T>
        struct sum_tsl_unary
        {
            static constexpr auto name = "sum_tsl_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<T>, SIZE<"N">>> ts, Out<TS<T>> out)
            {
                T total{};
                for (std::size_t i = 0; i < ts.size(); ++i)
                {
                    auto child = ts[i];
                    if (child.valid()) { total = lifted_kernel_detail::wrapping_add(total, child.value()); }
                }
                out.set(total);
            }
        };

        template <typename T>
        struct mean_tsl_unary
        {
            static constexpr auto name = "mean_tsl_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<T>, SIZE<"N">>> ts, Out<TS<Float>> out)
            {
                const auto [total, _, size] = tsl_sum_valid_and_size(ts);
                static_cast<void>(_);
                out.set(size == 0 ? std::numeric_limits<Float>::quiet_NaN()
                                  : total / static_cast<Float>(size));
            }
        };

        template <typename T>
        struct var_tsl_unary
        {
            static constexpr auto name = "var_tsl_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<T>, SIZE<"N">>> ts, Out<TS<Float>> out)
            {
                const auto [total, valid_count, _] = tsl_sum_valid_and_size(ts);
                static_cast<void>(_);
                if (valid_count <= 1)
                {
                    out.set(0.0);
                    return;
                }

                const Float mean_value = total / static_cast<Float>(valid_count);
                Float       sum_sq     = 0.0;
                for (std::size_t i = 0; i < ts.size(); ++i)
                {
                    auto child = ts[i];
                    if (!child.valid()) { continue; }
                    const Float delta = static_cast<Float>(child.value()) - mean_value;
                    sum_sq += delta * delta;
                }
                out.set(sum_sq / static_cast<Float>(valid_count - 1));
            }
        };

        template <typename T>
        struct std_tsl_unary
        {
            static constexpr auto name = "std_tsl_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSL<TS<T>, SIZE<"N">>> ts, Out<TS<Float>> out)
            {
                const auto [total, valid_count, _] = tsl_sum_valid_and_size(ts);
                static_cast<void>(_);
                if (valid_count <= 1)
                {
                    out.set(0.0);
                    return;
                }

                const Float mean_value = total / static_cast<Float>(valid_count);
                Float       sum_sq     = 0.0;
                for (std::size_t i = 0; i < ts.size(); ++i)
                {
                    auto child = ts[i];
                    if (!child.valid()) { continue; }
                    const Float delta = static_cast<Float>(child.value()) - mean_value;
                    sum_sq += delta * delta;
                }
                out.set(std::sqrt(sum_sq / static_cast<Float>(valid_count - 1)));
            }
        };

        template <typename T>
        [[nodiscard]] inline std::pair<Float, std::size_t> tss_sum_and_count(
            const In<"ts", TSS<T>> &ts)
        {
            Float       total = 0.0;
            std::size_t count = 0;
            for (const T &key : ts.values())
            {
                total += static_cast<Float>(key);
                ++count;
            }
            return {total, count};
        }

        template <typename T>
        struct mean_tss_unary
        {
            static constexpr auto name = "mean_tss_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<T>> ts, Out<TS<Float>> out)
            {
                const auto [total, count] = tss_sum_and_count(ts);
                out.set(count == 0 ? std::numeric_limits<Float>::quiet_NaN() : total / static_cast<Float>(count));
            }
        };

        template <typename T>
        struct var_tss_unary
        {
            static constexpr auto name = "var_tss_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<T>> ts, Out<TS<Float>> out)
            {
                const auto [total, count] = tss_sum_and_count(ts);
                if (count <= 1)
                {
                    out.set(0.0);
                    return;
                }

                const Float mean_value = total / static_cast<Float>(count);
                Float       sum_sq     = 0.0;
                for (const T &key : ts.values())
                {
                    const Float delta = static_cast<Float>(key) - mean_value;
                    sum_sq += delta * delta;
                }
                out.set(sum_sq / static_cast<Float>(count - 1));
            }
        };

        template <typename T>
        struct std_tss_unary
        {
            static constexpr auto name = "std_tss_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSS<T>> ts, Out<TS<Float>> out)
            {
                const auto [total, count] = tss_sum_and_count(ts);
                if (count <= 1)
                {
                    out.set(0.0);
                    return;
                }

                const Float mean_value = total / static_cast<Float>(count);
                Float       sum_sq     = 0.0;
                for (const T &key : ts.values())
                {
                    const Float delta = static_cast<Float>(key) - mean_value;
                    sum_sq += delta * delta;
                }
                out.set(std::sqrt(sum_sq / static_cast<Float>(count - 1)));
            }
        };

        template <typename T>
        struct sum_tsd_unary
        {
            static constexpr auto name = "sum_tsd_unary";

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<T>>> ts, Out<TS<T>> out)
            {
                T total{};
                for (const auto child : ts.valid_values())
                {
                    total = lifted_kernel_detail::wrapping_add(total, child.value());
                }
                out.set(total);
            }
        };

        template <typename Input>
        [[nodiscard]] inline std::pair<Float, std::size_t> tsd_sum_and_count(const Input &ts)
        {
            Float       total = 0.0;
            std::size_t count = 0;
            for (const auto child : ts.valid_values())
            {
                total += static_cast<Float>(child.value());
                ++count;
            }
            return {total, count};
        }

        template <typename T>
        struct mean_tsd_unary
        {
            static constexpr auto name = "mean_tsd_unary";
            static constexpr bool schedule_on_start = true;

            // Unchecked by contract: released hgraph's mean over a dictionary is
            // default(div_(sum_, len_), NaN), so a never-valid dictionary's
            // mean is NaN (runtime spec operators.md, "Admission and nil").
            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<T>>, InputValidity::Unchecked> ts,
                             Out<TS<Float>> out)
            {
                const auto [total, count] = tsd_sum_and_count(ts);
                out.set(count == 0 ? std::numeric_limits<Float>::quiet_NaN() : total / static_cast<Float>(count));
            }
        };

        template <typename T>
        struct var_tsd_unary
        {
            static constexpr auto name = "var_tsd_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<T>>> ts,
                             Out<TS<Float>> out)
            {
                const auto [total, count] = tsd_sum_and_count(ts);
                if (count <= 1)
                {
                    out.set(0.0);
                    return;
                }

                const Float mean_value = total / static_cast<Float>(count);
                Float       sum_sq     = 0.0;
                for (const auto child : ts.valid_values())
                {
                    const Float delta = static_cast<Float>(child.value()) - mean_value;
                    sum_sq += delta * delta;
                }
                out.set(sum_sq / static_cast<Float>(count - 1));
            }
        };

        template <typename T>
        struct std_tsd_unary
        {
            static constexpr auto name = "std_tsd_unary";
            static constexpr bool schedule_on_start = true;

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<T>>> ts,
                             Out<TS<Float>> out)
            {
                const auto [total, count] = tsd_sum_and_count(ts);
                if (count <= 1)
                {
                    out.set(0.0);
                    return;
                }

                const Float mean_value = total / static_cast<Float>(count);
                Float       sum_sq     = 0.0;
                for (const auto child : ts.valid_values())
                {
                    const Float delta = static_cast<Float>(child.value()) - mean_value;
                    sum_sq += delta * delta;
                }
                out.set(std::sqrt(sum_sq / static_cast<Float>(count - 1)));
            }
        };

        /**
         * A binary TSS set operator — the fold step. The flags are the
         * operator: whether a member that only ``lhs`` holds, only ``rhs``
         * holds, or both hold is in the result.
         *
         * A tick reads only the members its inputs added and removed. Either
         * change can add a member to the result or remove one, so each changed
         * member is decided again from what the inputs hold now. The whole
         * membership is reconciled when those changes do not tell the whole
         * story: on the first evaluation, when an input was re-pointed, lost
         * its value or gained one, and when a passive input changed since the
         * last evaluation. Such a change does not run the node, so it can be
         * from a cycle this node never saw (hgraph#2505).
         */
        template <bool LhsOnly, bool RhsOnly, bool Both>
        struct tss_binary
        {
            // The state is derived: a restored node starts without it and
            // reconciles in full once.
            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{.supported = true};
                return ops;
            }

            static void start(State<OperandSources> sources) { sources.set(OperandSources{}); }

            static void eval(In<"lhs", TSS<ScalarVar<"K">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TSS<ScalarVar<"K">>, InputValidity::Unchecked> rhs,
                             State<OperandSources> sources, Out<TSS<ScalarVar<"K">>> out)
            {
                reconcile(lhs, rhs, sources, out);
            }

          protected:
            static void reconcile(const TSSInputView &lhs, const TSSInputView &rhs, State<OperandSources> &sources,
                                  TSSOutputView &out)
            {
                auto lhs_set = lhs.data_view();
                auto rhs_set = rhs.data_view();

                const OperandSources current{lhs.valid() ? lhs_set.base().data() : nullptr,
                                         rhs.valid() ? rhs_set.base().data() : nullptr, out.evaluation_time()};
                // Cleared until the output is written: a failed evaluation
                // must not leave the next one trusting the changes alone.
                const OperandSources previous = std::exchange(sources.modify(), OperandSources{});
                const bool incremental = out.valid() && current.follows(previous, lhs, rhs);

                const auto holds_from_lhs = [&](const ValueView &key) {
                    if constexpr (LhsOnly == Both) { return Both; }
                    else { return rhs_set.contains(key) ? Both : LhsOnly; }
                };
                const auto holds = [&](const ValueView &key) {
                    if (lhs_set.contains(key)) { return holds_from_lhs(key); }
                    if constexpr (RhsOnly) { return rhs_set.contains(key); }
                    else { return false; }
                };

                std::vector<Value> removed;
                std::vector<Value> added;
                if (incremental)
                {
                    const auto decide = [&](const Range<ValueView> &changed) {
                        for (const ValueView &key : changed)
                        {
                            const bool held = holds(key);
                            if (held != out.contains(key)) { (held ? added : removed).emplace_back(key); }
                        }
                    };
                    decide(lhs.removed());
                    decide(rhs.removed());
                    decide(lhs.added());
                    decide(rhs.added());
                }
                else
                {
                    for (const ValueView &key : out.values())
                    {
                        if (!holds(key)) { removed.emplace_back(key); }
                    }
                    for (const ValueView &key : lhs_set.values())
                    {
                        if (holds_from_lhs(key) && !out.contains(key)) { added.emplace_back(key); }
                    }
                    if constexpr (RhsOnly)
                    {
                        for (const ValueView &key : rhs_set.values())
                        {
                            if (!lhs_set.contains(key) && !out.contains(key)) { added.emplace_back(key); }
                        }
                    }
                }

                apply_tss_delta(out, removed, added);
                sources.set(current);
            }
        };

        /** Removal semantics mirror Python's ``union_multiple_tss``: an
            element leaves the union only when no input still holds it. */
        struct union_tss_binary : tss_binary<true, true, true>
        {
            static constexpr auto name = "union_tss";
        };

        struct intersection_tss_binary : tss_binary<false, false, true>
        {
            static constexpr auto name = "intersection_tss";
        };

        struct difference_tss_binary : tss_binary<true, false, false>
        {
            static constexpr auto name = "difference_tss";

            // hgraph gating: BOTH inputs must be valid (test: lhs valid
            // before rhs emits NOTHING until rhs arrives). ``eval`` applies
            // the gate itself: it has to see an input that lost its value,
            // because the other one's changes go unread until it is back.
            using signature_args =
                std::tuple<In<"lhs", TSS<ScalarVar<"K">>>, In<"rhs", TSS<ScalarVar<"K">>>, State<OperandSources>,
                           Out<TSS<ScalarVar<"K">>>>;

            static void eval(In<"lhs", TSS<ScalarVar<"K">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TSS<ScalarVar<"K">>, InputValidity::Unchecked> rhs,
                             State<OperandSources> sources, Out<TSS<ScalarVar<"K">>> out)
            {
                if (lhs.valid() && rhs.valid()) { reconcile(lhs, rhs, sources, out); }
                else { sources.set(OperandSources{}); }
            }
        };

        struct symmetric_difference_tss_binary : tss_binary<true, true, false>
        {
            static constexpr auto name = "symmetric_difference_tss";
        };

        /** TSS +/- a SCALAR element (hgraph's add_tss_and_scalar /
            sub_tss_and_scalar): reconcile own output against
            lhs u {rhs} / lhs \ {rhs}. */
        template <bool Add>
        struct tss_scalar_adjust
        {
            static constexpr auto name = Add ? "add_tss_scalar" : "sub_tss_scalar";

            // The validity that checkpoints sign (component_recovery_plan.md,
            // hgraph#2608). ``eval`` applies its own.
            using signature_args = std::tuple<In<"lhs", TSS<ScalarVar<"K">>>, In<"rhs", TS<ScalarVar<"K">>>,
                                              State<OperandSources>, RecordableState<TSS<ScalarVar<"K">>>,
                                              Out<TSS<ScalarVar<"K">>>>;

            // ``source`` is derived: a restored node starts without it and
            // reconciles with a passive lhs in full once.
            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{.supported = true};
                return ops;
            }

            static void start(State<OperandSources> source) { source.set(OperandSources{}); }

            /** ``adjusted`` holds, for a passive lhs only, the elements in which
                past scalars made the output differ from lhs: those lhs does not
                hold (Add), or those it holds (sub). lhs can change in a cycle
                that does not run the node, and the output is then compared with
                lhs; ``adjusted`` tells what to leave alone (hgraph#2512). */
            static void eval(In<"lhs", TSS<ScalarVar<"K">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TS<ScalarVar<"K">>> rhs, State<OperandSources> source,
                             RecordableState<TSS<ScalarVar<"K">>> adjusted, Out<TSS<ScalarVar<"K">>> out)
            {
                // Once there is a result, an lhs that loses its source counts
                // as empty until the next one (hgraph#2461).
                if (!lhs.valid() && !out.valid()) { return; }
                // hgraph parity (add_tss_and_scalar / sub_tss_and_scalar):
                // forward lhs's DELTA, adjusted for the scalar - elements
                // added by PAST scalar ticks persist unless lhs removes them.
                // The first result has no past: it starts from all of lhs,
                // which may have ticked before the scalar did.
                const auto          scalar = rhs.base().value();
                const TSSInputView &set    = lhs;   // erased delta accessors
                const bool          quiet  = !set.active();
                // Cleared until the output is written: see tss_binary.
                const OperandSources previous = std::exchange(source.modify(), OperandSources{});
                const OperandSources current{.lhs       = set.valid() ? set.data_view().base().data() : nullptr,
                                             .evaluated = out.evaluation_time()};
                // The time of a set does not tell that it lost its source.
                const bool missed = quiet && (previous.evaluated == MIN_DT || current.lhs != previous.lhs ||
                                              set.last_modified_time() > previous.evaluated);

                std::vector<Value> added;
                std::vector<Value> removed;
                if (out.valid() && missed) { compare(set, scalar, adjusted, out, added, removed); }
                else { forward(set, scalar, out, added, removed); }
                if (Add)
                {
                    if (!out.contains(scalar)) { added.emplace_back(Value{scalar}); }
                }
                else
                {
                    if (out.contains(scalar)) { removed.emplace_back(Value{scalar}); }
                }
                apply_tss_delta(out, removed, added);

                if (quiet && set.contains(scalar) != Add && !adjusted.contains(scalar))
                {
                    apply_tss_delta(adjusted, {}, {Value{scalar}});
                }
                source.set(current);
            }

          private:
            /** What lhs did in this cycle; on the first evaluation, all of it. */
            static void forward(const TSSInputView &set, const ValueView &scalar, const TSSOutputView &out,
                                std::vector<Value> &added, std::vector<Value> &removed)
            {
                for (const ValueView &key : out.valid() ? set.added() : set.values())
                {
                    // The scalar's membership is decided by the caller, not by lhs.
                    if (key.equals(scalar)) { continue; }
                    added.emplace_back(key);
                }
                bool lhs_removed = false;
                for (const ValueView &key : set.removed())
                {
                    lhs_removed = true;
                    if (Add && key.equals(scalar)) { continue; }   // the scalar keeps it alive
                    removed.emplace_back(key);
                }
                // An lhs that had no source removes nothing when it gets one,
                // so the output is compared with it instead. Elements of past
                // scalars cannot be told from the old source's, and go too
                // (hgraph#2451).
                if (!lhs_removed && set.valid() && set.base().delta_is_sampled_rebind() && all_added(set))
                {
                    for (const ValueView &key : out.values())
                    {
                        if (!set.contains(key) && !key.equals(scalar)) { removed.emplace_back(key); }
                    }
                }
            }

            /** What it takes to make the output lhs again, except for the
                elements that past scalars decided. */
            static void compare(const TSSInputView &set, const ValueView &scalar, TSSOutputView &adjusted,
                                const TSSOutputView &out, std::vector<Value> &added, std::vector<Value> &removed)
            {
                std::vector<Value> settled;
                if (adjusted.valid())
                {
                    for (const ValueView &key : adjusted.values())
                    {
                        if (set.contains(key) == Add) { settled.emplace_back(key); }
                    }
                }
                if (!settled.empty()) { apply_tss_delta(adjusted, settled, {}); }

                for (const ValueView &key : set.values())
                {
                    if (key.equals(scalar) || out.contains(key)) { continue; }
                    if (Add || !adjusted.contains(key)) { added.emplace_back(key); }
                }
                for (const ValueView &key : out.values())
                {
                    if (key.equals(scalar) || set.contains(key)) { continue; }
                    if (!Add || !adjusted.contains(key)) { removed.emplace_back(key); }
                }
            }

            [[nodiscard]] static bool all_added(const TSSInputView &set)
            {
                std::size_t count = 0;
                for ([[maybe_unused]] const ValueView &key : set.added()) { ++count; }
                return count == set.size();
            }
        };

        template <typename Keep>
        inline void erase_tsd_keys_not_matching(TSDDataMutationView &mutation, const TSDOutputView &out, Keep keep)
        {
            std::vector<Value> removed;
            for (const ValueView &key : out.keys())
            {
                if (!keep(key)) { removed.emplace_back(key); }
            }
            for (const Value &key : removed) { (void)mutation.erase(key.view()); }
        }

        inline void copy_tsd_child_if_changed(TSDDataMutationView &mutation, const TSDOutputView &out,
                                              const ValueView &key, const TSInputView &source)
        {
            if (!source.valid()) { return; }

            TSOutputView current = out.at(key);
            if (current.valid() && current.value().equals(source.value())) { return; }
            mutation.set(key, source.value());
        }

        /** Reconcile the output child at ``key`` with a collection-valued
            ``source``, mirroring its membership exactly: in full when the
            child is new, else only what changed, so an unchanged inner child
            is never republished. A forwarded tick
            republishes every visited value and publishes the child even when
            only its structure moved, as a reference to ``source`` would tick;
            a derived change of source elides what is already equal.
            ``followed`` is false when the node may have missed an earlier
            change of ``source`` (it is passive): the child then takes the
            current state before it forwards the tick (hgraph#2505). */
        inline void reconcile_tsd_child(TSDDataMutationView &mutation, const TSDOutputView &out_dict,
                                        const ValueView &key, const TSInputView &source, bool forwarded,
                                        bool followed)
        {
            const TSOutputView &out = out_dict.base();
            TSOutputView child{out.output(), mutation.at(key), out.evaluation_time()};
            const bool fresh = !child.data_view().has_current_value();
            const auto scope = fresh || !forwarded ? TSCurrentReconcileScope::Full
                                                   : TSCurrentReconcileScope::Incremental;
            if (scope == TSCurrentReconcileScope::Incremental && !followed)
            {
                reconcile_current_state(child, source,
                                        TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false, true});
            }
            reconcile_current_state(child, source, TSCurrentReconcileOptions{scope, forwarded, true});
            if (forwarded && !child.modified())
            {
                child.data_view().begin_mutation(out.evaluation_time()).mark_modified();
            }
        }

        /** Forward a source child's tick to the output child (runtime spec
            OP-4): the tick is the news, so an equal value is published again.
            A collection child forwards its own changes, not a copy of its
            whole value, which would re-tick every unchanged inner child.
            ``adopt_tsd_child`` is the DERIVED counterpart, for a child that
            changes source without its new source ticking. ``followed`` says
            that the input which holds ``source`` is active. */
        inline void forward_tsd_child(TSDDataMutationView &mutation, const TSDOutputView &out_dict,
                                      const ValueView &key, const TSInputView &source, bool followed)
        {
            if (!source.valid()) { return; }
            if (source.schema()->is_collection())
            {
                reconcile_tsd_child(mutation, out_dict, key, source, true, followed);
                return;
            }
            mutation.set(key, source.value());
        }

        /** A derived change of a set operator's output child: it takes
            ``source``'s current state, eliding what is already equal, so a
            collection child publishes only the inner children that differ. */
        inline void adopt_tsd_child(TSDDataMutationView &mutation, const TSDOutputView &out_dict,
                                    const ValueView &key, const TSInputView &source)
        {
            if (!source.valid()) { return; }
            if (source.schema()->is_collection())
            {
                reconcile_tsd_child(mutation, out_dict, key, source, false, true);
                return;
            }
            copy_tsd_child_if_changed(mutation, out_dict, key, source);
        }

        inline void copy_value_if_changed(TSDDataMutationView &mutation, const TSDOutputView &out,
                                          const ValueView &key, const ValueView &value)
        {
            TSOutputView current = out.at(key);
            if (current.valid() && current.value().equals(value)) { return; }
            mutation.set(key, value);
        }

        /** ``forward_tsd_child`` (the source ticked) or ``adopt_tsd_child`` (it
            moved here without ticking), one dictionary level down. */
        inline void set_nested_tsd_child(TSDDataMutationView &outer_mutation, const TSDOutputView &out,
                                         const ValueView &outer_key, const ValueView &inner_key,
                                         const TSInputView &source, bool forwarded, bool followed)
        {
            if (!source.valid()) { return; }

            const TSOutputView &outer = out.base();
            TSOutputView        inner{outer.output(), outer_mutation.at(outer_key), outer.evaluation_time()};
            const auto          inner_dict     = inner.as_dict();
            auto                inner_mutation = inner_dict.begin_mutation(outer.evaluation_time());
            if (forwarded) { forward_tsd_child(inner_mutation, inner_dict, inner_key, source, followed); }
            else { adopt_tsd_child(inner_mutation, inner_dict, inner_key, source); }
        }

        inline void erase_nested_tsd_child(TSDDataMutationView &outer_mutation, DateTime evaluation_time,
                                           const ValueView &outer_key, const ValueView &inner_key)
        {
            TSDataView       inner = outer_mutation.at(outer_key);
            TSDDataView      inner_dict = inner.as_dict();
            auto             inner_mutation = inner_dict.begin_mutation(evaluation_time);
            (void)inner_mutation.erase(inner_key);
        }

        using FlippedPreviousIndex = ankerl::unordered_dense::map<Value, Value, ValueHash, ValueEqual>;

        inline FlippedPreviousIndex build_flipped_previous_index(const TSDOutputView &out)
        {
            FlippedPreviousIndex previous;
            previous.reserve(out.size());
            for (const auto [flipped_key, source_key] : out.valid_items())
            {
                previous.insert_or_assign(Value{source_key.value()}, Value{flipped_key});
            }
            return previous;
        }

        /** True when ``ts`` held ``source_key`` before this cycle and still
            does, so the target ``rekey`` recorded for it is its own to remove.
            A source outside ``ts`` keeps its mapping but has already given up
            its target, which another source may own by now; one that joins in
            this cycle has not written its target yet (hgraph#2460). */
        inline bool rekey_source_owns_target(const TSDInputView &ts, const ValueView &source_key)
        {
            const std::size_t slot = ts.find_slot(source_key);
            return slot != TS_DATA_NO_CHILD_ID && !ts.slot_added(slot);
        }

        /** True when a passive ``input`` changed after ``evaluated``, the last
            evaluation of the node: possibly in a cycle that did not run it, so
            that no delta it reads tells of the change (hgraph#2512). */
        inline bool changed_unseen(const TSInputView &input, DateTime evaluated)
        {
            return !input.active() && input.last_modified_time() > evaluated;
        }

        /** Make ``previous``, the mapping of each source key that ``rekey`` and
            ``partition`` recorded, equal to what ``mapping`` holds now. */
        inline void renew_mapping(const TSDOutputView &previous, TSDDataMutationView &previous_mutation,
                                  const TSDInputView &mapping)
        {
            erase_tsd_keys_not_matching(previous_mutation, previous,
                                        [&](const ValueView &key) { return mapping.at(key).valid(); });
            for (const auto [key, target] : mapping.items())
            {
                if (target.valid()) { copy_tsd_child_if_changed(previous_mutation, previous, key, target); }
            }
        }

        /** The targets that sources of ``rekey`` give up in this cycle. A key
            one source leaves may be the key another source takes: such a
            target stays and takes the state of its new source, because a
            target removed and added again starts empty and would publish
            unchanged inner children again (hgraph#2448). So they are
            collected first, ``keep`` takes out those that have a new source,
            and ``erase_rest`` removes the others. */
        class ReleasedTargets
        {
          public:
            void release(const ValueView &target) { targets_.emplace(target); }

            /** True when ``target`` was given up and is kept now. */
            bool keep(const ValueView &target) { return !targets_.empty() && targets_.erase(Value{target}) != 0; }

            void erase_rest(TSDDataMutationView &mutation) const
            {
                for (const Value &target : targets_) { (void)mutation.erase(target.view()); }
            }

          private:
            ankerl::unordered_dense::set<Value, ValueHash, ValueEqual> targets_;
        };

        /** Write what a changed mapping moved, for both forms of ``rekey``.
            ``each_target(source_key, visit)`` visits the targets that the
            recorded mapping, already renewed, gives a source. A source that
            ticks may join ``ts`` under a mapping recorded before, and so take a
            released target without a change of its mapping: it is reconciled in
            full here, before the caller forwards its tick. */
        template <typename EachTarget>
        inline void move_rekeyed_targets(ReleasedTargets &released, TSDDataMutationView &mutation,
                                         const TSDOutputView &out, const TSDInputView &ts,
                                         const TSDInputView &new_keys, EachTarget each_target)
        {
            for (const auto [source_key, mapping] : new_keys.modified_items())
            {
                if (!mapping.valid() || !ts.at(source_key).valid()) { continue; }
                each_target(source_key, [&](const ValueView &target) { (void)released.keep(target); });
            }
            for (const auto [source_key, source] : ts.modified_items())
            {
                if (!source.valid()) { continue; }
                each_target(source_key, [&](const ValueView &target) {
                    if (released.keep(target)) { adopt_tsd_child(mutation, out, target, source); }
                });
            }
            released.erase_rest(mutation);
            for (const auto [source_key, mapping] : new_keys.modified_items())
            {
                if (!mapping.valid()) { continue; }
                const TSInputView source = ts.at(source_key);
                each_target(source_key,
                            [&](const ValueView &target) { adopt_tsd_child(mutation, out, target, source); });
            }
        }

        /** Rebuild the output of ``rekey`` from what ``ts`` and the recorded
            mapping hold now: a target that no source has is erased, and each
            other one takes the current state of its source, of several the one
            that changed last. A source that ticked in this cycle is left to
            the caller, which forwards the tick. ``each_target(source_key,
            visit)`` visits the targets of a source. */
        template <typename EachTarget>
        inline void rebuild_rekeyed(TSDDataMutationView &mutation, const TSDOutputView &out, const TSDInputView &ts,
                                    EachTarget each_target)
        {
            struct Source
            {
                std::size_t slot{0};
                DateTime    changed{MIN_DT};
            };
            ankerl::unordered_dense::map<Value, Source, ValueHash, ValueEqual> sources;
            for (const ValueView &source_key : ts.keys())
            {
                const std::size_t slot   = ts.find_slot(source_key);
                const TSInputView source = ts.at_slot(slot);
                const Source      entry{slot, source.valid() ? source.last_modified_time() : MIN_DT};
                each_target(source_key, [&](const ValueView &target) {
                    const auto [found, added] = sources.try_emplace(Value{target}, entry);
                    if (!added && entry.changed >= found->second.changed) { found->second = entry; }
                });
            }
            erase_tsd_keys_not_matching(mutation, out, [&](const ValueView &key) { return sources.contains(key); });
            for (const auto &[target, entry] : sources)
            {
                const TSInputView source = ts.at_slot(entry.slot);
                if (!source.modified()) { adopt_tsd_child(mutation, out, target.view(), source); }
            }
        }

        struct rekey_tsd_scalar
        {
            static constexpr auto name = "rekey_tsd_scalar";

            // ``evaluated`` is derived: a restored node starts without it and
            // rebuilds its output from a passive input once.
            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{.supported = true};
                return ops;
            }

            static void start(State<DateTime> evaluated) { evaluated.set(MIN_DT); }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             In<"new_keys", TSD<ScalarVar<"K">, TS<ScalarVar<"K1">>>, InputValidity::Unchecked> new_keys,
                             RecordableState<TSD<ScalarVar<"K">, TS<ScalarVar<"K1">>>> previous,
                             State<DateTime> evaluated,
                             Out<TSD<ScalarVar<"K1">, TsVar<"V">>> out)
            {
                TSDOutputView          &out_dict = out;
                TSDOutputView          &prev     = previous;
                auto                    out_mutation = out_dict.begin_mutation(out_dict.evaluation_time());
                auto                    prev_mutation = prev.begin_mutation(prev.evaluation_time());

                const bool missed = changed_unseen(ts.base(), evaluated.get()) ||
                                    changed_unseen(new_keys.base(), evaluated.get());
                // Until the output is written: a failed evaluation must not
                // leave the next one trusting the changes alone.
                evaluated.set(MIN_DT);
                if (missed)
                {
                    renew_mapping(prev, prev_mutation, new_keys);
                    rebuild_rekeyed(out_mutation, out_dict, ts, [&](const ValueView &source_key, auto &&visit) {
                        each_target(prev, source_key, visit);
                    });
                }
                else { follow_changes(ts, new_keys, prev, prev_mutation, out_dict, out_mutation); }

                for (const auto [source_key, source] : ts.modified_items())
                {
                    TSOutputView mapped_key = prev.at(source_key);
                    if (mapped_key.valid())
                    {
                        forward_tsd_child(out_mutation, out_dict, mapped_key.value(), source, !missed);
                    }
                }
                evaluated.set(out_dict.evaluation_time());
            }

          private:
            /** Visit the target that the recorded mapping gives ``source_key``. */
            template <typename Visit>
            static void each_target(const TSDOutputView &prev, const ValueView &source_key, Visit &&visit)
            {
                TSOutputView mapped_key = prev.at(source_key);
                if (mapped_key.valid()) { visit(mapped_key.value()); }
            }

            /** Apply what this cycle removed from ``ts`` and changed in the mapping. */
            static void follow_changes(const TSDInputView &ts, const TSDInputView &new_keys, const TSDOutputView &prev,
                                       TSDDataMutationView &prev_mutation, const TSDOutputView &out_dict,
                                       TSDDataMutationView &out_mutation)
            {
                const auto each_mapped = [&](const ValueView &source_key, auto &&visit) {
                    each_target(prev, source_key, visit);
                };
                ReleasedTargets released;

                for (const ValueView &source_key : ts.removed_keys())
                {
                    each_mapped(source_key, [&](const ValueView &target) { released.release(target); });
                }

                for (const ValueView &source_key : new_keys.removed_keys())
                {
                    if (rekey_source_owns_target(ts, source_key))
                    {
                        each_mapped(source_key, [&](const ValueView &target) { released.release(target); });
                    }
                    (void)prev_mutation.erase(source_key);
                }

                for (const auto [source_key, new_key] : new_keys.modified_items())
                {
                    each_mapped(source_key, [&](const ValueView &target) {
                        if ((!new_key.valid() || !target.equals(new_key.value())) &&
                            rekey_source_owns_target(ts, source_key))
                        {
                            released.release(target);
                        }
                    });
                    if (new_key.valid()) { prev_mutation.set(source_key, new_key.value()); }
                    else { (void)prev_mutation.erase(source_key); }
                }

                move_rekeyed_targets(released, out_mutation, out_dict, ts, new_keys, each_mapped);
            }
        };

        inline void publish_tsd_refs(const TSOutputView &out,
                                      const std::vector<std::pair<Value, Value>> &pairs);   // defined below

        // ----- key pivots (collapse / uncollapse / flip_keys) --------------

        /** The nested-TSD key components of ``schema`` down to the non-TSD
            leaf: TSD[K, TSD[K1, V]] -> {K, K1}, leaf V. */
        inline void nested_tsd_key_path(const TSValueTypeMetaData *schema,
                                        std::vector<const ValueTypeMetaData *> &keys,
                                        const TSValueTypeMetaData *&leaf)
        {
            // ``schema`` is the argument as a value consumer observes it; each
            // level's element is observed by value too.
            auto &registry = TypeRegistry::instance();
            const auto *current = schema;
            while (const auto *tsd = time_series_schema_as<AnyTSD>(current))
            {
                keys.push_back(tsd->key_type());
                current = registry.value_element_ts(tsd);
            }
            leaf = current;
        }

        /** collapse_keys(TSD[K, TSD[K1, ...]]) -> TSD[(K, K1, ...), REF[leaf]]
            (hgraph's collapse_keys_tsd; ANY nesting depth in one erased walk -
            the runtime can recurse schemas where python needed type-level
            composition). Elements are REFERENCES to the leaves. */
        struct collapse_keys_tsd
        {
            static constexpr auto name = "collapse_keys_tsd";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                const auto *element = schema != nullptr ? time_series_schema_as<AnyTSD>(schema->element_ts())
                                                        : nullptr;
                return element != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (resolution.find_ts("__out__") != nullptr) { return; }
                std::vector<const ValueTypeMetaData *> keys;
                const TSValueTypeMetaData             *leaf = nullptr;
                nested_tsd_key_path(time_series_schema_at(context, 0), keys, leaf);
                if (keys.size() < 2 || leaf == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                resolution.bind_ts("__out__", registry.tsd(registry.tuple(keys), registry.ref(leaf)));
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                // The TSD output's key binding, as its layout realized it.
                const auto &erased = static_cast<const TSOutputView &>(out);
                bindings.set(ResolvedBindings{
                    .primary = value_owning_type(erased.data_view().as_dict().layout().key_binding)});
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                const auto &erased   = static_cast<const TSOutputView &>(out);
                auto        dict_out = erased.data_view().as_dict();
                const auto  evaluation_time = erased.evaluation_time();
                auto        mutation = dict_out.begin_mutation(evaluation_time);
                const auto *tuple_meta = erased.schema()->key_type();
                const auto tuple_binding = bindings.get().primary;
                const std::size_t depth = tuple_meta->field_count;

                // Removed SUBTREES erase every output tuple-key with the
                // matching prefix (own-output reconciliation - the removed
                // child's keys are no longer readable). The prefixes are
                // collected first and the output is swept ONCE, before anything
                // is published: sweeping it per removed key made a removal tick
                // cost removed keys times output keys. Order is preserved,
                // because a level's removals always precede the descent that
                // could republish under the same prefix.
                using Prefix = std::vector<Value>;
                struct PrefixProbe
                {
                    const IndexedValueView *components;
                    std::size_t             length;
                };
                struct PrefixHash
                {
                    using is_transparent = void;
                    [[nodiscard]] static std::size_t mix(std::size_t seed, std::size_t value) noexcept
                    {
                        return seed * 0x9e3779b97f4a7c15ULL + value;
                    }
                    [[nodiscard]] std::size_t operator()(const Prefix &prefix) const
                    {
                        std::size_t result = prefix.size();
                        for (const Value &component : prefix) { result = mix(result, ValueHash{}(component)); }
                        return result;
                    }
                    [[nodiscard]] std::size_t operator()(const PrefixProbe &probe) const
                    {
                        std::size_t result = probe.length;
                        for (std::size_t index = 0; index < probe.length; ++index)
                            result = mix(result, ValueHash{}(probe.components->at(index)));
                        return result;
                    }
                };
                struct PrefixEqual
                {
                    using is_transparent = void;
                    [[nodiscard]] bool operator()(const Prefix &lhs, const Prefix &rhs) const
                    {
                        if (lhs.size() != rhs.size()) { return false; }
                        for (std::size_t index = 0; index < lhs.size(); ++index)
                            if (!lhs[index].equals(rhs[index])) { return false; }
                        return true;
                    }
                    [[nodiscard]] bool operator()(const PrefixProbe &probe, const Prefix &prefix) const
                    {
                        if (probe.length != prefix.size()) { return false; }
                        for (std::size_t index = 0; index < probe.length; ++index)
                            if (!probe.components->at(index).equals(prefix[index].view())) { return false; }
                        return true;
                    }
                    [[nodiscard]] bool operator()(const Prefix &prefix, const PrefixProbe &probe) const
                    {
                        return (*this)(probe, prefix);
                    }
                };
                ankerl::unordered_dense::set<Prefix, PrefixHash, PrefixEqual> removed_prefixes;
                std::vector<std::uint8_t> removed_lengths(depth + 1, 0);   // not vector<bool>: GCC 14 array-bounds
                // After the input moves to another source, a level below the
                // root lists every key as added and none as removed. The sweep
                // then looks each output key up in the input (hgraph#2452).
                bool levels_resampled = false;

                const std::function<void(const TSDInputView &, Prefix &)> collect_removed =
                    [&](const TSDInputView &level, Prefix &path) {
                        levels_resampled = levels_resampled || level.base().sampled_through_ancestor();
                        for (const ValueView &removed : level.removed_keys())
                        {
                            path.emplace_back(removed);
                            removed_lengths[path.size()] = 1;
                            removed_prefixes.insert(path);
                            path.pop_back();
                        }
                        if (path.size() + 1 >= depth) { return; }
                        for (const auto [key, child] : level.modified_items())
                        {
                            if (!child.valid()) { continue; }
                            path.emplace_back(key);
                            collect_removed(TSDInputView{child.borrowed_ref()}, path);
                            path.pop_back();
                        }
                    };

                const std::function<bool(const TSDInputView &, const IndexedValueView &, std::size_t)> has_leaf =
                    [&](const TSDInputView &level, const IndexedValueView &components, std::size_t index) {
                        const auto component = components.at(index);
                        if (!level.contains(component)) { return false; }
                        if (index + 1 == depth) { return true; }
                        const TSInputView child = level.at(component);
                        return child.valid() && has_leaf(TSDInputView{child.borrowed_ref()}, components, index + 1);
                    };

                const auto erase_removed_prefixes = [&](const TSDInputView &root) {
                    if (removed_prefixes.empty() && !levels_resampled) { return; }
                    std::vector<Value> stale;
                    for (const auto [key, child] : dict_out.items())
                    {
                        const auto components = key.as_indexed_view();
                        if (levels_resampled && !has_leaf(root, components, 0))
                        {
                            stale.emplace_back(key);
                            continue;
                        }
                        for (std::size_t length = 1; length <= depth; ++length)
                        {
                            if (removed_lengths[length] != 0 &&
                                removed_prefixes.contains(PrefixProbe{&components, length}))
                            {
                                stale.emplace_back(key);
                                break;
                            }
                        }
                    }
                    for (const Value &key : stale) { (void)mutation.erase(key.view()); }
                };

                const auto make_tuple_key = [&](const std::vector<Value> &components) {
                    BundleBuilder builder{tuple_binding};
                    for (std::size_t index = 0; index < components.size(); ++index)
                    {
                        builder.set(index, Value{components[index].view()});
                    }
                    return builder.build();
                };

                // Recursive delta walk: modified children descend; at the leaf
                // level the element's REFERENCE publishes under the full tuple
                // key. Removed prefixes were swept above.
                const std::function<void(const TSDInputView &, std::vector<Value> &)> walk =
                    [&](const TSDInputView &level, std::vector<Value> &path) {
                        for (const auto [key, child] : level.modified_items())
                        {
                            path.emplace_back(key);
                            if (path.size() == depth)
                            {
                                if (child.valid())
                                {
                                    Value tuple_key = make_tuple_key(path);
                                    auto  element   = mutation.at(tuple_key.view());
                                    Value reference{child.reference()};
                                    if (!(element.has_current_value() &&
                                          element.value().checked_as<TimeSeriesReference>().repeats(
                                              reference.view().checked_as<TimeSeriesReference>())))
                                    {
                                        auto element_mutation =
                                            TSOutputView{erased.output(), element, evaluation_time}
                                                .begin_mutation(evaluation_time);
                                        static_cast<void>(element_mutation.move_value_from(std::move(reference)));
                                    }
                                }
                            }
                            else if (child.valid())
                            {
                                walk(TSDInputView{child.borrowed_ref()}, path);
                            }
                            path.pop_back();
                        }
                    };

                const TSDInputView &root = ts;
                std::vector<Value>  path;
                collect_removed(root, path);
                erase_removed_prefixes(root);
                walk(root, path);
            }
        };

        /** uncollapse_keys(TSD[(K, K1, ...), REF[V]]) -> TSD[K, TSD[K1, ...]]
            (hgraph's uncollapse_keys_tsd; ANY tuple arity in one erased
            walk). ``remove_empty`` erases a group whose members all left. */
        struct uncollapse_keys_tsd
        {
            static constexpr auto name = "uncollapse_keys_tsd";

            static auto defaults() { return std::tuple{arg<"remove_empty">(Bool{true})}; }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                if (schema == nullptr || schema->key_type() == nullptr)
                {
                    return false;
                }
                const auto *key = schema->key_type();
                return key->value_kind() == ValueTypeKind::Tuple && key->field_count >= 2;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (resolution.find_ts("__out__") != nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                if (schema == nullptr) { return; }
                const auto *key = schema->key_type();
                if (key == nullptr || key->value_kind() != ValueTypeKind::Tuple || key->field_count < 2) { return; }
                const TSValueTypeMetaData *out = registry.ref(registry.value_element_ts(schema));
                for (std::size_t index = key->field_count; index-- > 0;)
                {
                    out = registry.tsd(key->fields[index].type, out);
                }
                resolution.bind_ts("__out__", out);
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             Scalar<"remove_empty", Bool> remove_empty, Out<TsVar<"__out__">> out)
            {
                const auto &erased          = static_cast<const TSOutputView &>(out);
                const auto  evaluation_time = erased.evaluation_time();
                auto        root_dict       = erased.data_view().as_dict();
                auto        root_mutation   = root_dict.begin_mutation(evaluation_time);
                const std::size_t depth     = erased.schema() != nullptr ? 0 : 0;
                (void)depth;

                // Descend to the group holding the tuple's LAST component,
                // creating intermediate dictionaries as needed.
                const auto leaf_group = [&](const ValueView &tuple_key, auto &&fn) {
                    auto components = tuple_key.as_indexed_view();
                    TSDataView current;
                    for (std::size_t index = 0; index + 1 < components.size(); ++index)
                    {
                        if (index == 0) { current = root_mutation.at(components.at(0)); }
                        else
                        {
                            auto dict = current.as_dict();
                            auto mut  = dict.begin_mutation(evaluation_time);
                            current   = mut.at(components.at(index));
                        }
                    }
                    auto dict = current.as_dict();
                    auto mut  = dict.begin_mutation(evaluation_time);
                    fn(mut, components.at(components.size() - 1));
                };

                const TSDInputView &source = ts;
                for (const ValueView &tuple_key : source.removed_keys())
                {
                    leaf_group(tuple_key, [&](TSDDataMutationView &group, const ValueView &leaf_key) {
                        (void)group.erase(leaf_key);
                    });
                }

                for (const auto [tuple_key, child] : source.modified_items())
                {
                    if (!child.valid()) { continue; }
                    leaf_group(tuple_key, [&](TSDDataMutationView &group, const ValueView &leaf_key) {
                        auto element = group.at(leaf_key);
                        Value reference{child.reference()};
                        if (element.has_current_value() &&
                            element.value().checked_as<TimeSeriesReference>().repeats(
                                reference.view().checked_as<TimeSeriesReference>()))
                        {
                            return;
                        }
                        auto element_mutation = TSOutputView{erased.output(), element, evaluation_time}
                                                    .begin_mutation(evaluation_time);
                        static_cast<void>(element_mutation.move_value_from(std::move(reference)));
                    });
                }

                if (remove_empty.value())
                {
                    // Erase groups (recursively) whose members all left.
                    const std::function<bool(TSDDataMutationView &)> prune =
                        [&](TSDDataMutationView &mutation) -> bool {
                        std::vector<Value> empty_keys;
                        auto               mutation_view = mutation.view();
                        {
                            for (auto &&[key, child] : mutation_view.items())
                            {
                                if (child.schema() != nullptr && child.schema()->kind == TSTypeKind::TSD)
                                {
                                    auto child_dict = child.as_dict();
                                    auto child_mut  = child_dict.begin_mutation(evaluation_time);
                                    if (prune(child_mut)) { empty_keys.emplace_back(key); }
                                }
                            }
                        }
                        for (const Value &key : empty_keys) { (void)mutation.erase(key.view()); }
                        return mutation_view.size() == 0;
                    };
                    (void)prune(root_mutation);
                }
            }
        };

        /** filter_tsd_by_matches(ts, matches): entries whose match is TRUE
            as references (hgraph's _filter_by_tsd; stateless own-output
            reconciliation - matches drive membership, ts drives values). */
        struct filter_tsd_by_matches_impl
        {
            static constexpr auto name = "filter_tsd_by_matches";

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (resolution.find_ts("__out__") != nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                if (schema == nullptr) { return; }
                const auto *element = registry.value_element_ts(schema);
                resolution.bind_ts("__out__", registry.tsd(schema->key_type(), registry.ref(element)));
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             In<"matches", TSD<ScalarVar<"K">, TS<Bool>>, InputValidity::Unchecked> matches,
                             Out<TsVar<"__out__">> out)
            {
                const TSDInputView &dict      = ts;
                const TSDInputView &match_map = matches;

                std::vector<std::pair<Value, Value>> pairs;
                for (auto &&[key, match] : match_map.items())
                {
                    if (!match.valid() || !match.value().checked_as<Bool>()) { continue; }
                    const std::size_t slot = dict.find_slot(key);
                    if (slot == TS_DATA_NO_CHILD_ID) { continue; }
                    pairs.emplace_back(Value{key}, Value{dict.at_slot(slot).reference()});
                }
                publish_tsd_refs(static_cast<const TSOutputView &>(out), pairs);
            }
        };

        /** flip_keys(TSD[K, TSD[K1, REF]]) -> TSD[K1, TSD[K, REF]] - the
            pivot (hgraph's flip_keys_tsd): rebuild the desired mapping from
            the FULL input and reconcile against own output. */
        struct flip_keys_tsd
        {
            static constexpr auto name = "flip_keys_tsd";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                const auto *element = schema != nullptr ? time_series_schema_as<AnyTSD>(schema->element_ts())
                                                        : nullptr;
                return element != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (resolution.find_ts("__out__") != nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *schema = time_series_schema_at_as<AnyTSD>(context, 0);
                if (schema == nullptr) { return; }
                const auto *element = time_series_schema_as<AnyTSD>(schema->element_ts());
                if (element == nullptr) { return; }
                const auto *leaf = registry.value_element_ts(element);
                resolution.bind_ts("__out__", registry.tsd(element->key_type(),
                                                           registry.tsd(schema->key_type(), registry.ref(leaf))));
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             Out<TsVar<"__out__">> out)
            {
                const auto &erased          = static_cast<const TSOutputView &>(out);
                const auto  evaluation_time = erased.evaluation_time();
                auto        root_dict       = erased.data_view().as_dict();

                // The desired pivot: inner key -> {outer key -> leaf ref}.
                using Members = std::vector<std::pair<Value, Value>>;
                ankerl::unordered_dense::map<Value, Members, ValueHash, ValueEqual> desired;
                const TSDInputView &source = ts;
                for (auto &&[outer_key, child] : source.items())
                {
                    if (!child.valid()) { continue; }
                    TSDInputView inner{child.borrowed_ref()};
                    for (auto &&[inner_key, leaf] : inner.items())
                    {
                        if (!leaf.valid()) { continue; }
                        desired[Value{inner_key}].emplace_back(Value{outer_key}, Value{leaf.reference()});
                    }
                }

                auto root_mutation = root_dict.begin_mutation(evaluation_time);

                std::vector<Value> stale_groups;
                for (const auto [group_key, group] : root_dict.items())
                {
                    if (!desired.contains(Value{group_key})) { stale_groups.emplace_back(group_key); }
                }
                for (const Value &group_key : stale_groups) { (void)root_mutation.erase(group_key.view()); }

                for (const auto &[group_key, members] : desired)
                {
                    // READ-side compare first (the flip lesson): only touch
                    // groups whose membership or references changed.
                    std::vector<Value> gone;
                    bool               changes = false;
                    if (root_dict.contains(group_key.view()))
                    {
                        auto current      = root_dict.at(group_key.view());
                        auto current_dict = current.as_dict();
                        // One set per group: searching ``members`` for each current
                        // member cost the square of every group's size per evaluation.
                        BorrowedValueSet wanted_members;
                        wanted_members.reserve(members.size());
                        for (const auto &entry : members) { wanted_members.insert(&entry.first); }
                        for (const auto [member_key, member] : current_dict.items())
                        {
                            if (!wanted_members.contains(member_key)) { gone.emplace_back(member_key); }
                        }
                        for (const auto &[member_key, reference] : members)
                        {
                            if (!current_dict.contains(member_key.view())) { changes = true; break; }
                            auto element = current_dict.at(member_key.view());
                            if (!element.valid() || !element.has_current_value() ||
                                !element.value().checked_as<TimeSeriesReference>().repeats(
                                    reference.view().checked_as<TimeSeriesReference>()))
                            {
                                changes = true;
                                break;
                            }
                        }
                    }
                    else { changes = true; }
                    if (gone.empty() && !changes) { continue; }

                    auto group          = root_mutation.at(group_key.view());
                    auto group_dict     = group.as_dict();
                    auto group_mutation = group_dict.begin_mutation(evaluation_time);
                    for (const Value &member_key : gone) { (void)group_mutation.erase(member_key.view()); }
                    for (const auto &[member_key, reference] : members)
                    {
                        auto element = group_mutation.at(member_key.view());
                        if (element.has_current_value() &&
                            element.value().checked_as<TimeSeriesReference>().repeats(
                                reference.view().checked_as<TimeSeriesReference>()))
                        {
                            continue;
                        }
                        auto element_mutation = TSOutputView{erased.output(), element, evaluation_time}
                                                    .begin_mutation(evaluation_time);
                        static_cast<void>(element_mutation.move_value_from(Value{reference.view()}));
                    }
                }
            }
        };

        /** rekey(ts, new_keys: TSD[K, TSS[K1]]): each source key maps to a
            SET of output keys (hgraph's rekey with set-valued mappings). */
        struct rekey_tsd_set
        {
            static constexpr auto name = "rekey_tsd_set";

            // ``evaluated`` is derived: a restored node starts without it and
            // rebuilds its output from a passive input once.
            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{.supported = true};
                return ops;
            }

            static void start(State<DateTime> evaluated) { evaluated.set(MIN_DT); }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             In<"new_keys", TSD<ScalarVar<"K">, TSS<ScalarVar<"K1">>>,
                                InputValidity::Unchecked> new_keys,
                             RecordableState<TSD<ScalarVar<"K">, TSS<ScalarVar<"K1">>>> previous,
                             State<DateTime> evaluated,
                             Out<TSD<ScalarVar<"K1">, TsVar<"V">>> out)
            {
                TSDOutputView &out_dict = out;
                TSDOutputView &prev     = previous;
                auto           out_mutation  = out_dict.begin_mutation(out_dict.evaluation_time());
                auto           prev_mutation = prev.begin_mutation(prev.evaluation_time());

                const bool missed = changed_unseen(ts.base(), evaluated.get()) ||
                                    changed_unseen(new_keys.base(), evaluated.get());
                evaluated.set(MIN_DT);   // as in rekey_tsd_scalar
                const auto each_mapped = [&](const ValueView &source_key, auto &&visit) {
                    each_target(prev, source_key, visit);
                };
                if (missed)
                {
                    renew_mapping(prev, prev_mutation, new_keys);
                    rebuild_rekeyed(out_mutation, out_dict, ts, each_mapped);
                }
                else { follow_changes(ts, new_keys, prev, prev_mutation, out_dict, out_mutation); }

                for (const auto [source_key, source] : ts.modified_items())
                {
                    each_mapped(source_key, [&](const ValueView &target) {
                        forward_tsd_child(out_mutation, out_dict, target, source, !missed);
                    });
                }
                evaluated.set(out_dict.evaluation_time());
            }

          private:
            template <typename Visit>
            static void each_target(const TSDOutputView &prev, const ValueView &source_key, Visit &&visit)
            {
                TSOutputView mapped = prev.at(source_key);
                if (!mapped.valid()) { return; }
                auto mapped_set = mapped.data_view().as_set();
                for (const ValueView &target : mapped_set.values()) { visit(target); }
            }

            /** Apply what this cycle removed from ``ts`` and changed in the mapping. */
            static void follow_changes(const TSDInputView &ts, const TSDInputView &new_keys, const TSDOutputView &prev,
                                       TSDDataMutationView &prev_mutation, const TSDOutputView &out_dict,
                                       TSDDataMutationView &out_mutation)
            {
                const auto each_mapped = [&](const ValueView &source_key, auto &&visit) {
                    each_target(prev, source_key, visit);
                };
                ReleasedTargets released;

                for (const ValueView &source_key : ts.removed_keys())
                {
                    each_mapped(source_key, [&](const ValueView &target) { released.release(target); });
                }

                for (const ValueView &source_key : new_keys.removed_keys())
                {
                    if (rekey_source_owns_target(ts, source_key))
                    {
                        each_mapped(source_key, [&](const ValueView &target) { released.release(target); });
                    }
                    (void)prev_mutation.erase(source_key);
                }

                for (const auto [source_key, mapping] : new_keys.modified_items())
                {
                    if (!mapping.valid())
                    {
                        if (rekey_source_owns_target(ts, source_key))
                        {
                            each_mapped(source_key, [&](const ValueView &target) { released.release(target); });
                        }
                        (void)prev_mutation.erase(source_key);
                        continue;
                    }

                    const auto new_set  = mapping.value();
                    auto       new_view = new_set.as_set();
                    if (rekey_source_owns_target(ts, source_key))
                    {
                        each_mapped(source_key, [&](const ValueView &target) {
                            if (!new_view.contains(target)) { released.release(target); }
                        });
                    }
                    prev_mutation.set(source_key, new_set);
                }

                move_rekeyed_targets(released, out_mutation, out_dict, ts, new_keys, each_mapped);
            }
        };

        struct flip_tsd_unique
        {
            static constexpr auto name = "flip_tsd_unique";

            static auto defaults() { return std::tuple{arg<"unique">(Bool{true})}; }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const Bool *unique = context.scalar_as<Bool>("unique");
                return unique == nullptr || *unique;
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<ScalarVar<"K1">>>, InputValidity::Unchecked> ts,
                             Scalar<"unique", Bool>,
                             Out<TSD<ScalarVar<"K1">, TS<ScalarVar<"K">>>> out)
            {
                TSDOutputView &out_dict = out;
                auto           previous = build_flipped_previous_index(out_dict);
                auto           out_mutation = out_dict.begin_mutation(out_dict.evaluation_time());

                for (const ValueView &source_key : ts.removed_keys())
                {
                    auto old_value = previous.find(Value{source_key});
                    if (old_value != previous.end()) { (void)out_mutation.erase(old_value->second.view()); }
                }

                // Every old value goes before any new one is written: a value
                // one key leaves may be the value another key takes.
                for (const auto [source_key, value] : ts.modified_items())
                {
                    auto old_value = previous.find(Value{source_key});
                    if (old_value != previous.end() &&
                        (!value.valid() || !old_value->second.equals(value.base().value())))
                    {
                        (void)out_mutation.erase(old_value->second.view());
                    }
                }

                for (const auto [source_key, value] : ts.modified_items())
                {
                    if (!value.valid()) { continue; }

                    const TSInputView &value_base = value.base();
                    copy_value_if_changed(out_mutation, out_dict, value_base.value(), source_key);
                }
            }
        };

        /** flip(ts, unique=False): GROUP source keys by value - the output
            is TSD[V, TSS[K]]; empty groups REMOVE (hgraph's non-unique
            flip). Full own-output reconciliation, no node state. */
        struct flip_tsd_non_unique
        {
            static constexpr auto name = "flip_tsd_non_unique";

            static auto defaults() { return std::tuple{arg<"unique">(Bool{true})}; }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const Bool *unique = context.scalar_as<Bool>("unique");
                return unique != nullptr && !*unique;
            }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TS<ScalarVar<"K1">>>, InputValidity::Unchecked> ts,
                             Scalar<"unique", Bool>,
                             Out<TSD<ScalarVar<"K1">, TSS<ScalarVar<"K">>>> out)
            {
                TSDOutputView &out_dict = out;
                const auto     evaluation_time = out_dict.evaluation_time();
                const TSDInputView &dict = ts;

                ankerl::unordered_dense::map<Value, std::vector<Value>, ValueHash, ValueEqual> groups;
                for (auto &&[key, child] : dict.items())
                {
                    if (child.valid()) { groups[Value{child.value()}].emplace_back(key); }
                }

                auto out_mutation = out_dict.begin_mutation(evaluation_time);

                std::vector<Value> stale;
                for (const auto [group_key, members] : out_dict.items())
                {
                    if (!groups.contains(Value{group_key})) { stale.emplace_back(group_key); }
                }
                for (const Value &group_key : stale) { (void)out_mutation.erase(group_key.view()); }

                for (const auto &[group_key, members] : groups)
                {
                    // Compare on the READ side first: mutation.at() marks the
                    // key modified, so an unchanged group must not reach it.
                    std::vector<Value> gone;
                    bool               additions = false;
                    {
                        TSOutputView current = out_dict.at(group_key.view());
                        if (current.valid())
                        {
                            auto current_set = current.data_view().as_set();
                            // One set per group, as in flip_keys_tsd above.
                            BorrowedValueSet wanted_members;
                            wanted_members.reserve(members.size());
                            for (const Value &candidate : members) { wanted_members.insert(&candidate); }
                            for (const ValueView &member : current_set.values())
                            {
                                if (!wanted_members.contains(member)) { gone.emplace_back(member); }
                            }
                            for (const Value &member : members)
                            {
                                if (!current_set.contains(member.view()))
                                {
                                    additions = true;
                                    break;
                                }
                            }
                        }
                        else { additions = true; }
                        if (gone.empty() && !additions) { continue; }
                    }

                    auto inner          = out_mutation.at(group_key.view());
                    auto inner_set      = inner.as_set();
                    auto inner_mutation = inner_set.begin_mutation(evaluation_time);
                    for (const Value &member : gone) { (void)inner_mutation.remove(member.view()); }
                    for (const Value &member : members) { (void)inner_mutation.add(member.view()); }
                }
            }
        };

        struct partition_tsd_scalar
        {
            static constexpr auto name = "partition_tsd_scalar";

            // ``evaluated`` is derived: a restored node starts without it and
            // rebuilds its output from a passive input once.
            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{.supported = true};
                return ops;
            }

            static void start(State<DateTime> evaluated) { evaluated.set(MIN_DT); }

            static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                             In<"partitions", TSD<ScalarVar<"K">, TS<ScalarVar<"K1">>>,
                                InputValidity::Unchecked> partitions,
                             RecordableState<TSD<ScalarVar<"K">, TS<ScalarVar<"K1">>>> previous,
                             State<DateTime> evaluated,
                             Out<TSD<ScalarVar<"K1">, TSD<ScalarVar<"K">, TsVar<"V">>>> out)
            {
                TSDOutputView &out_dict = out;
                TSDOutputView &prev     = previous;
                const auto     evaluation_time = out_dict.evaluation_time();
                auto           out_mutation = out_dict.begin_mutation(evaluation_time);
                auto           prev_mutation = prev.begin_mutation(prev.evaluation_time());

                const bool missed = changed_unseen(ts.base(), evaluated.get()) ||
                                    changed_unseen(partitions.base(), evaluated.get());
                evaluated.set(MIN_DT);   // as in rekey_tsd_scalar
                if (missed)
                {
                    renew_mapping(prev, prev_mutation, partitions);
                    rebuild(ts, prev, out_dict, out_mutation);
                }
                else { follow_changes(ts, partitions, prev, prev_mutation, out_dict, out_mutation); }

                for (const auto [source_key, source] : ts.modified_items())
                {
                    TSOutputView partition = prev.at(source_key);
                    if (partition.valid())
                    {
                        set_nested_tsd_child(out_mutation, out_dict, partition.value(), source_key, source, true,
                                             !missed);
                    }
                }
                evaluated.set(evaluation_time);
            }

          private:
            /** Rebuild the output from what ``ts`` and the recorded mapping hold
                now, as ``rebuild_rekeyed`` does for ``rekey``. A partition that
                loses its last key stays, empty, as it does otherwise. */
            static void rebuild(const TSDInputView &ts, const TSDOutputView &prev, const TSDOutputView &out_dict,
                                TSDDataMutationView &out_mutation)
            {
                std::vector<std::pair<Value, Value>> gone;
                for (const auto [partition, inner] : out_dict.items())
                {
                    const auto inner_dict = inner.as_dict();
                    for (const ValueView &source_key : inner_dict.keys())
                    {
                        TSOutputView mapped = prev.at(source_key);
                        if (!ts.contains(source_key) || !mapped.valid() || !mapped.value().equals(partition))
                        {
                            gone.emplace_back(Value{partition}, Value{source_key});
                        }
                    }
                }
                for (const auto &[partition, source_key] : gone)
                {
                    erase_nested_tsd_child(out_mutation, out_dict.evaluation_time(), partition.view(),
                                           source_key.view());
                }
                for (const auto [source_key, source] : ts.items())
                {
                    TSOutputView mapped = prev.at(source_key);
                    if (mapped.valid() && !source.modified())
                    {
                        set_nested_tsd_child(out_mutation, out_dict, mapped.value(), source_key, source, false, true);
                    }
                }
            }

            /** Apply what this cycle removed from ``ts`` and changed in the mapping. */
            static void follow_changes(const TSDInputView &ts, const TSDInputView &partitions,
                                       const TSDOutputView &prev, TSDDataMutationView &prev_mutation,
                                       const TSDOutputView &out_dict,
                                       TSDDataMutationView &out_mutation)
            {
                const auto evaluation_time = out_dict.evaluation_time();
                for (const ValueView &source_key : ts.removed_keys())
                {
                    TSOutputView old_partition = prev.at(source_key);
                    if (old_partition.valid())
                    {
                        erase_nested_tsd_child(out_mutation, evaluation_time, old_partition.value(), source_key);
                    }
                }

                for (const ValueView &source_key : partitions.removed_keys())
                {
                    TSOutputView old_partition = prev.at(source_key);
                    if (old_partition.valid())
                    {
                        erase_nested_tsd_child(out_mutation, evaluation_time, old_partition.value(), source_key);
                    }
                    (void)prev_mutation.erase(source_key);
                }

                for (const auto [source_key, partition] : partitions.modified_items())
                {
                    if (!partition.valid())
                    {
                        TSOutputView old_partition = prev.at(source_key);
                        if (old_partition.valid())
                        {
                            erase_nested_tsd_child(out_mutation, evaluation_time, old_partition.value(), source_key);
                        }
                        (void)prev_mutation.erase(source_key);
                        continue;
                    }

                    TSOutputView       old_partition = prev.at(source_key);
                    const bool         partition_changed =
                        !old_partition.valid() || !old_partition.value().equals(partition.value());

                    if (old_partition.valid() && partition_changed)
                    {
                        erase_nested_tsd_child(out_mutation, evaluation_time, old_partition.value(), source_key);
                    }

                    prev_mutation.set(source_key, partition.value());
                    if (partition_changed)
                    {
                        TSInputView source = ts.at(source_key);
                        set_nested_tsd_child(out_mutation, out_dict, partition.value(), source_key, source, false,
                                             true);
                    }
                }
            }
        };

        /**
         * ``unpartition(TSD[K1, TSD[K, V]]) -> TSD[K, REF[V]]`` (runtime spec
         * OP-12). The partition that last published an inner key owns it; a
         * removed partition takes the keys it owns with it (owner ruling
         * 2026-09-26). Ownership is recordable: ``owners`` maps each flattened
         * key to its partition and ``members`` each partition to the keys it
         * owns, kept equal to that inverse so removing a partition costs its
         * own keys, never the size of the output.
         */
        using UnpartitionOwnership =
            UnNamedTSB<Field<"owners", TSD<ScalarVar<"K">, TS<ScalarVar<"K1">>>>,
                       Field<"members", TSD<ScalarVar<"K1">, TSS<ScalarVar<"K">>>>>;

        struct unpartition_tsd
        {
            static constexpr auto name = "unpartition_tsd";

            static void eval(In<"ts", TSD<ScalarVar<"K1">, TSD<ScalarVar<"K">, TsVar<"V">>>,
                                InputValidity::Unchecked> ts,
                             RecordableState<UnpartitionOwnership> ownership,
                             Out<TSD<ScalarVar<"K">, REF<TsVar<"V">>>> out)
            {
                const auto    &erased = out.base();
                TSDOutputView &out_dict = out;
                const auto     owners_field  = ownership.template field<"owners">();
                const auto     members_field = ownership.template field<"members">();
                const TSDOutputView &owner_dict  = owners_field;
                const TSDOutputView &member_dict = members_field;
                const auto     evaluation_time = out_dict.evaluation_time();
                const auto     state_time      = owner_dict.evaluation_time();
                auto           out_mutation    = out_dict.begin_mutation(evaluation_time);
                auto           owner_mutation  = owner_dict.begin_mutation(state_time);
                auto           member_mutation = member_dict.begin_mutation(state_time);

                const auto owner_of = [&](const ValueView &inner_key) -> std::optional<Value> {
                    if (!owner_dict.contains(inner_key)) { return std::nullopt; }
                    TSOutputView owner = owner_dict.at(inner_key);
                    if (!owner.valid()) { return std::nullopt; }
                    return Value{owner.value()};
                };
                // Take an inner key out of its owner's member set (O(1)).
                const auto disown = [&](const ValueView &inner_key) {
                    const std::optional<Value> owner = owner_of(inner_key);
                    if (!owner || !member_dict.contains(owner->view())) { return; }
                    auto element = member_mutation.at(owner->view());
                    auto members = element.as_set();
                    auto members_mutation = members.begin_mutation(state_time);
                    (void)members_mutation.remove(inner_key);
                };

                // The keys a partition owns, copied: the caller changes the set.
                const auto owned_by = [&](const ValueView &outer_key) {
                    std::vector<Value> owned;
                    if (!member_dict.contains(outer_key)) { return owned; }
                    TSOutputView members = member_dict.at(outer_key);
                    if (!members.valid()) { return owned; }
                    // Held in locals: the range must not outlive its views
                    // (GCC 14 -Wdangling-reference).
                    const auto &member_data = members.data_view();
                    const auto  member_set  = member_data.as_set();
                    for (const ValueView &inner_key : member_set.values()) { owned.emplace_back(inner_key); }
                    return owned;
                };

                // The outer key is deliberately absent from the result, so a
                // removed partition's flattened keys are found through its
                // member set: the cost is the partition's own keys.
                for (const ValueView &outer_key : ts.removed_keys())
                {
                    if (!member_dict.contains(outer_key)) { continue; }
                    for (const Value &inner_key : owned_by(outer_key))
                    {
                        const std::optional<Value> owner = owner_of(inner_key.view());
                        if (!owner || !owner->view().equals(outer_key)) { continue; }
                        (void)out_mutation.erase(inner_key.view());
                        (void)owner_mutation.erase(inner_key.view());
                    }
                    (void)member_mutation.erase(outer_key);
                }

                // Apply removals before additions, matching the legacy
                // removed|modified delta merge when several partitions tick.
                for (const auto [outer_key, inner] : ts.modified_items())
                {
                    const TSDInputView &inner_dict = inner;
                    for (const ValueView &inner_key : inner_dict.removed_keys())
                    {
                        disown(inner_key);
                        (void)out_mutation.erase(inner_key);
                        (void)owner_mutation.erase(inner_key);
                    }
                    // After the input moves to another source, a partition in
                    // both lists every key as added and none as removed
                    // (hgraph#2452).
                    if (!inner.base().sampled_through_ancestor()) { continue; }
                    for (const Value &inner_key : owned_by(outer_key))
                    {
                        if (inner_dict.contains(inner_key.view())) { continue; }
                        disown(inner_key.view());
                        (void)out_mutation.erase(inner_key.view());
                        (void)owner_mutation.erase(inner_key.view());
                    }
                }

                for (const auto [outer_key, inner] : ts.modified_items())
                {
                    const TSDInputView &inner_dict = inner;
                    for (const auto [inner_key, child] : inner_dict.modified_items())
                    {
                        if (!child.valid()) { continue; }

                        Value reference{child.reference()};
                        auto  element = out_mutation.at(inner_key);
                        if (!(element.has_current_value() &&
                              element.value().checked_as<TimeSeriesReference>().repeats(
                                  reference.view().checked_as<TimeSeriesReference>())))
                        {
                            auto element_mutation =
                                TSOutputView{erased.output(), element, evaluation_time}.begin_mutation(evaluation_time);
                            static_cast<void>(element_mutation.move_value_from(std::move(reference)));
                        }
                        const std::optional<Value> owner = owner_of(inner_key);
                        if (owner && owner->view().equals(outer_key)) { continue; }
                        disown(inner_key);
                        owner_mutation.set(inner_key, outer_key);
                        auto partition = member_mutation.at(outer_key);
                        auto members   = partition.as_set();
                        auto members_mutation = members.begin_mutation(state_time);
                        (void)members_mutation.add(inner_key);
                    }
                }
            }
        };

        /** What a ``tsd_binary`` output child forwards for a key that both
            operands hold (runtime spec OP-5). */
        enum class SharedKey : std::uint8_t
        {
            Dropped,   ///< The key is not in the result.
            Lhs,       ///< Always lhs.
            Latest,    ///< The operand whose child ticked most recently, lhs on a tie.
        };

        /**
         * A binary TSD set operator. The flags are the operator: whether a key
         * that only ``lhs`` or only ``rhs`` holds is in the result, and which
         * operand supplies a key that both hold.
         *
         * An operand's tick is forwarded, equal or not (OP-4); a key that
         * changes operand without a tick takes the new operand's current value
         * where it differs. Each key is decided again from what the operands
         * hold now when this cycle's changes do not tell the whole story: on
         * the first evaluation, when an operand was re-pointed, lost its value
         * or gained one, and when a passive operand changed since the last
         * evaluation (hgraph#2512).
         */
        template <bool LhsOnly, bool RhsOnly, SharedKey Shared>
        struct tsd_binary
        {
            // The state is derived: a restored node starts without it and
            // reconciles in full once.
            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{.supported = true};
                return ops;
            }

            static void start(State<DictSources> sources)
            {
                if (!std::exchange(sources.modify().restored, false)) { sources.set(DictSources{}); }
            }

          protected:
            static void reconcile(const TSDInputView &lhs, const TSDInputView &rhs, State<DictSources> &sources,
                                  const TSDOutputView &out)
            {
                const DateTime now     = out.evaluation_time();
                const auto     storage = [](const TSDInputView &input) -> const void * {
                    return input.valid() ? input.data_view().base().data() : nullptr;
                };
                const OperandSources current{storage(lhs), storage(rhs), now};
                // Cleared until the output is written: see tss_binary.
                const OperandSamples samples = sources.ref().restored_samples;
                DictSources previous    = std::exchange(sources.modify(), DictSources{.restored_samples = samples});
                auto       &follows_lhs = previous.follows_lhs;
                const bool  incremental = out.valid() && current.follows(previous.operands, lhs, rhs);
                if (!incremental) { follows_lhs.clear(); }

                // A re-pointed operand changed in all its children then.
                const auto changed_at = [&](bool is_lhs, const TSInputView &child) {
                    return child.modified() ? now
                                            : std::max(child.last_modified_time(), is_lhs ? samples.lhs : samples.rhs);
                };
                // Whether no operand changed a key after its output child was
                // written, so that the child already shows the operand that
                // supplies it. Asked only where the times of the operands may
                // not tell which one that is. A passive operand's later change
                // has not reached the output, and its own time does tell.
                const auto settled = [&](const ValueView &key, DateTime latest) {
                    if (!out.contains(key)) { return false; }
                    const TSOutputView child = out.at(key);
                    return child.valid() && latest <= child.last_modified_time();
                };
                // Whether the output child of a key takes this operand, whose
                // valid child changed at ``changed``.
                const auto supplies = [&](bool is_lhs, const ValueView &key, DateTime changed) {
                    const TSDInputView &other = is_lhs ? rhs : lhs;
                    const std::size_t   slot  = other.find_slot(key);
                    if (slot == TS_DATA_NO_CHILD_ID) { return is_lhs ? LhsOnly : RhsOnly; }
                    if constexpr (Shared == SharedKey::Latest)
                    {
                        const TSInputView rival = other.at_slot(slot);
                        if (!rival.valid()) { return true; }
                        const DateTime rival_changed = changed_at(!is_lhs, rival);
                        const DateTime latest        = std::max(changed, rival_changed);
                        if (latest < samples.unknown_before && settled(key, latest)) { return false; }
                        return is_lhs ? changed >= rival_changed : changed > rival_changed;
                    }
                    else { return is_lhs && Shared == SharedKey::Lhs; }
                };
                // Whether a collection child already followed this operand, so
                // that the operand's changes are all it needs. Without that it
                // would keep what only the other operand held (hgraph#2513).
                const auto followed = [&](bool is_lhs, const ValueView &key, const TSInputView &child) {
                    if constexpr (Shared == SharedKey::Latest)
                    {
                        if (child.schema()->is_collection() && (is_lhs ? rhs : lhs).contains(key))
                        {
                            const auto found = follows_lhs.find(key);
                            if (found == follows_lhs.end())
                            {
                                follows_lhs.emplace(Value{key}, is_lhs);
                                return false;
                            }
                            if (std::exchange(found->second, is_lhs) != is_lhs) { return false; }
                        }
                    }
                    return incremental;
                };

                auto mutation = out.begin_mutation(now);
                erase_tsd_keys_not_matching(mutation, out, [&](const ValueView &key) {
                    if (!lhs.contains(key)) { return RhsOnly && rhs.contains(key); }
                    return rhs.contains(key) ? Shared != SharedKey::Dropped : LhsOnly;
                });

                const auto forward = [&](bool is_lhs) {
                    for (const auto [key, child] : (is_lhs ? lhs : rhs).modified_items())
                    {
                        if (!child.valid() || !supplies(is_lhs, key, now)) { continue; }
                        forward_tsd_child(mutation, out, key, child, followed(is_lhs, key, child));
                    }
                };
                forward(true);
                if constexpr (RhsOnly) { forward(false); }

                const auto adopt = [&](const Range<ValueView> &keys, const TSDInputView &source) {
                    for (const ValueView &key : keys)
                    {
                        if constexpr (Shared == SharedKey::Latest) { follows_lhs.erase(key); }
                        if (source.contains(key)) { adopt_tsd_child(mutation, out, key, source.at(key)); }
                    }
                };
                if constexpr (Shared == SharedKey::Lhs) { adopt(rhs.added_keys(), lhs); }
                if constexpr (RhsOnly) { adopt(lhs.removed_keys(), rhs); }
                if constexpr (LhsOnly) { adopt(rhs.removed_keys(), lhs); }

                if (!incremental)
                {
                    // A child that ticked in this cycle is forwarded above.
                    const auto adopt_all = [&](bool is_lhs) {
                        for (const auto [key, child] : (is_lhs ? lhs : rhs).items())
                        {
                            if (!child.valid() || child.modified()) { continue; }
                            if (supplies(is_lhs, key, changed_at(is_lhs, child)))
                            {
                                adopt_tsd_child(mutation, out, key, child);
                            }
                        }
                    };
                    adopt_all(true);
                    if constexpr (RhsOnly) { adopt_all(false); }
                }

                // The first admitted result is a value even when it is empty
                // (OP-5, owner ruling 2026-09-24), so it validates the output:
                // a three-operand fold whose first two operands cancel would
                // otherwise never publish. Touch last, and only to validate: an
                // unconditional touch re-ticked the output (empty delta) on
                // every upstream tick (audit 2026-08-15).
                if (!out.valid() && (lhs.valid() || rhs.valid())) { mutation.touch(); }
                previous.operands = current;
                sources.set(std::move(previous));
            }
        };

        /** A ``tsd_binary`` that has a result only while both operands are valid
            (OP-6): a never-ticked operand is nil, not the empty dictionary
            (parity #959). ``eval`` applies the gate itself, as
            ``difference_tss_binary`` does and for the same reason. */
        template <bool LhsOnly, bool RhsOnly, SharedKey Shared>
        struct strict_tsd_binary : tsd_binary<LhsOnly, RhsOnly, Shared>
        {
            using signature_args =
                std::tuple<In<"lhs", TSD<ScalarVar<"K">, TsVar<"V">>>, In<"rhs", TSD<ScalarVar<"K">, TsVar<"V">>>,
                           State<DictSources>, Out<TSD<ScalarVar<"K">, TsVar<"V">>>>;

            static void eval(In<"lhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> rhs,
                             State<DictSources> sources, Out<TSD<ScalarVar<"K">, TsVar<"V">>> out)
            {
                if (lhs.valid() && rhs.valid()) { strict_tsd_binary::reconcile(lhs, rhs, sources, out); }
                else { sources.set(DictSources{}); }
            }
        };

        struct difference_tsd_binary : strict_tsd_binary<true, false, SharedKey::Dropped>
        {
            static constexpr auto name = "difference_tsd";

            // Once there is a result, an operand that loses its source counts
            // as empty until the next one (hgraph#2461). Only the first result
            // waits for both (OP-6).
            static void eval(In<"lhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> rhs,
                             State<DictSources> sources, Out<TSD<ScalarVar<"K">, TsVar<"V">>> out)
            {
                if (out.valid() || (lhs.valid() && rhs.valid())) { reconcile(lhs, rhs, sources, out); }
                else { sources.set(DictSources{}); }
            }
        };

        struct intersection_tsd_binary : strict_tsd_binary<false, false, SharedKey::Lhs>
        {
            static constexpr auto name = "intersection_tsd";
        };

        struct symmetric_difference_tsd_binary : strict_tsd_binary<true, true, SharedKey::Dropped>
        {
            static constexpr auto name = "symmetric_difference_tsd";
        };

        struct union_tsd_binary : tsd_binary<true, true, SharedKey::Latest>
        {
            static constexpr auto name = "union_tsd";

            /**
             * The state is derived but for one thing: when an operand was
             * re-pointed. It decides which operand supplies a key that both
             * hold, and a restored input does not know it: the link of a node
             * input is not in the image at all (hgraph#2544). So the image
             * holds that time for each operand, read from the inputs when the
             * checkpoint is taken.
             *
             * An image without it, from before this was recorded, does not say
             * who supplied a shared key. The restored output does show the
             * result, so it stays until a child of that key changes
             * (hgraph#2572). The images that follow say up to when the record
             * is missing.
             */
            static const NodeCheckpointOps &checkpoint_ops() noexcept
            {
                static const NodeCheckpointOps ops{
                    .supported = true, .capture_impl = &capture, .restore_impl = &restore};
                return ops;
            }

            static void eval(In<"lhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> rhs,
                             State<DictSources> sources, Out<TSD<ScalarVar<"K">, TsVar<"V">>> out)
            {
                reconcile(lhs, rhs, sources, out);
            }

          private:
            /** The version, then the time of lhs and of rhs. */
            static constexpr Int image_version = 1;
            /** As above, then the time before which the record is missing. */
            static constexpr Int incomplete_image_version = 2;

            static NodeCheckpointState capture(const NodeView &node, const CaptureGraphCheckpoint &)
            {
                const auto  input    = node.input(node.graph().evaluation_time());
                const auto &restored = node.state().checked_as<DictSources>().restored_samples;
                const auto  lhs      = std::max(input.indexed_child_at(0).last_sample_time(), restored.lhs);
                const auto  rhs      = std::max(input.indexed_child_at(1).last_sample_time(), restored.rhs);
                const bool  complete = restored.unknown_before == MIN_DT;
                NodeCheckpointState image;
                ListBuilder         fields{TypeRegistry::instance().scalar_type<Int>()};
                const auto          push_time = [&](DateTime time) {
                    fields.push_back(static_cast<Int>(time.time_since_epoch().count()));
                };
                // Written also when no operand was re-pointed: an absent
                // payload means that it is not known.
                fields.push_back(Int{complete ? image_version : incomplete_image_version});
                push_time(lhs);
                push_time(rhs);
                if (!complete) { push_time(restored.unknown_before); }
                image.payload = fields.build();
                return image;
            }

            static void restore(const NodeView &node, const NodeCheckpointState &image, DateTime start,
                                const RestoreGraphCheckpoint &)
            {
                OperandSamples samples{.unknown_before = start};
                if (image.payload.has_value())
                {
                    const auto fields   = image.payload.view().as_list();
                    const Int  version  = fields.size() == 0 ? Int{0} : fields.at(0).checked_as<Int>();
                    const bool complete = version == image_version;
                    if ((!complete && version != incomplete_image_version) || fields.size() != (complete ? 3 : 4))
                    {
                        throw std::invalid_argument("component checkpoint: union image version is unknown");
                    }
                    const auto time_at = [&](std::size_t index) {
                        const DateTime time{DateTime::duration{fields.at(index).checked_as<Int>()}};
                        if (time < MIN_DT || time >= start)
                        {
                            throw std::invalid_argument("component checkpoint: union operand sample is outside the cut");
                        }
                        return time;
                    };
                    samples = {.lhs            = time_at(1),
                               .rhs            = time_at(2),
                               .unknown_before = complete ? MIN_DT : time_at(3)};
                }
                State<DictSources>{node.state()}.set(DictSources{.restored_samples = samples, .restored = true});
            }
        };

        /** The TSD spellings of the named set operators. Released hgraph
            registers the whole family over dictionaries as well as sets, and
            only the BITWISE spellings reached the TSD binaries here, so
            ``union``/``intersection``/``symmetric_difference``/``difference``
            over two dictionaries were rejected at wiring (parity #818 item
            2.3). The fold is pairwise, which is what upstream's answers show
            for three inputs. */
        [[nodiscard]] inline bool all_args_are_tsd(OperatorCallContext context)
        {
            if (context.args.empty()) { return false; }
            for (std::size_t index = 0; index < context.args.size(); ++index)
            {
                if (!time_series_arg_matches<AnyTSD>(context, index)) { return false; }
            }
            return true;
        }

        [[nodiscard]] inline bool all_args_are_tss(OperatorCallContext context)
        {
            if (context.args.empty()) { return false; }
            for (std::size_t index = 0; index < context.args.size(); ++index)
            {
                if (!time_series_arg_matches<AnyTSS>(context, index)) { return false; }
            }
            return true;
        }

        inline void resolve_output_to_first_arg(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            bind_output_like_arg(resolution, context, 0, "O");
        }

        /** ``union(*ts)`` — n-ary TSS union, folded pairwise at wiring time. */
        struct union_tss_fold
        {
            static constexpr auto name = "union_fold";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return all_args_are_tss(context);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                resolve_output_to_first_arg(resolution, context);
            }

            static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"S">> ts)
            {
                if (ts.empty()) { throw std::invalid_argument("union: requires at least one input"); }
                Port<void> acc{w, ts[0]};
                for (std::size_t i = 1; i < ts.size(); ++i)
                {
                    acc = wire<collection_impl_detail::union_tss_binary>(w, acc, Port<void>{w, ts[i]});
                }
                return acc.erased();
            }
        };

        /** ``intersection(*ts)`` — n-ary TSS intersection, folded pairwise at wiring time. */
        struct intersection_tss_fold
        {
            static constexpr auto name = "intersection_fold";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return all_args_are_tss(context);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                resolve_output_to_first_arg(resolution, context);
            }

            static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"S">> ts)
            {
                if (ts.empty()) { throw std::invalid_argument("intersection: requires at least one input"); }
                Port<void> acc{w, ts[0]};
                for (std::size_t i = 1; i < ts.size(); ++i)
                {
                    acc = wire<collection_impl_detail::intersection_tss_binary>(w, acc, Port<void>{w, ts[i]});
                }
                return acc.erased();
            }
        };

        /** ``union(*ts)`` / ``intersection(*ts)`` /
            ``symmetric_difference(*ts)`` over DICTIONARIES, folded pairwise
            like their TSS siblings. */
        template <typename Binary, fixed_string OperatorName, fixed_string NodeName>
        struct tsd_set_fold
        {
            static constexpr auto name = NodeName.value;

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return all_args_are_tsd(context);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                resolve_output_to_first_arg(resolution, context);
            }

            static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"S">> ts)
            {
                if (ts.empty())
                {
                    throw std::invalid_argument(
                        std::string{OperatorName.value} + ": requires at least one input");
                }
                Port<void> acc{w, ts[0]};
                for (std::size_t i = 1; i < ts.size(); ++i)
                {
                    acc = wire<Binary>(w, acc, Port<void>{w, ts[i]});
                }
                return acc.erased();
            }
        };

        /** ``difference(lhs, rhs)`` over dictionaries: BINARY only, which is
            the arity released hgraph supports ("Difference between multiple
            items is not supported"). */
        struct difference_tsd_fold
        {
            static constexpr auto name = "difference_tsd_fold";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return all_args_are_tsd(context);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                resolve_output_to_first_arg(resolution, context);
            }

            static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"S">> ts)
            {
                if (ts.empty()) { throw std::invalid_argument("difference: requires at least one input"); }
                if (ts.size() == 1) { return ts[0]; }
                if (ts.size() > 2) { throw std::invalid_argument("difference: more than two inputs is not supported"); }
                Port<void> out = wire<collection_impl_detail::difference_tsd_binary>(
                    w, Port<void>{w, ts[0]}, Port<void>{w, ts[1]});
                return out.erased();
            }
        };

        /** ``difference(lhs, rhs)`` — binary TSS set difference. */
        struct difference_tss_fold
        {
            static constexpr auto name = "difference_fold";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return all_args_are_tss(context);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                resolve_output_to_first_arg(resolution, context);
            }

            static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"S">> ts)
            {
                if (ts.empty()) { throw std::invalid_argument("difference: requires at least one input"); }
                if (ts.size() == 1) { return ts[0]; }
                if (ts.size() > 2) { throw std::invalid_argument("difference: more than two inputs is not supported"); }
                Port<void> out = wire<collection_impl_detail::difference_tss_binary>(
                    w, Port<void>{w, ts[0]}, Port<void>{w, ts[1]});
                return out.erased();
            }
        };

        /** ``symmetric_difference(*ts)`` — n-ary TSS symmetric difference, folded pairwise. */
        struct symmetric_difference_tss_fold
        {
            static constexpr auto name = "symmetric_difference_fold";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return all_args_are_tss(context);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                resolve_output_to_first_arg(resolution, context);
            }

            static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"S">> ts)
            {
                if (ts.empty())
                {
                    throw std::invalid_argument("symmetric_difference: requires at least one input");
                }
                Port<void> acc{w, ts[0]};
                for (std::size_t i = 1; i < ts.size(); ++i)
                {
                    acc = wire<collection_impl_detail::symmetric_difference_tss_binary>(w, acc,
                                                                                        Port<void>{w, ts[i]});
                }
                return acc.erased();
            }
        };
        // -------------------------------------------------------------
        // MAP-SCALAR transforms: per-tick operations over TS[frozendict]
        // values (hgraph's frozendict operator family). Erased and
        // kind-gated; the TSD forms coexist via requires_ (TSD-kind
        // schemas reject these, TS-over-Map schemas reject those).
        // -------------------------------------------------------------

        [[nodiscard]] inline const ValueTypeMetaData *ts_map_meta(const TSValueTypeMetaData *ts) noexcept
        {
            return ts_map_value_schema(ts);
        }

        inline void publish_value(const TSOutputView &out, Value &&value)
        {
            auto mutation = out.begin_mutation(out.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(value)));
        }

        /** keys_ over a map scalar -> TS[frozenset[K]] (default) or TSS[K]. */
        struct keys_map_scalar
        {
            static constexpr auto name = "keys_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                if (ts_map_meta(resolution.find_ts("S")) == nullptr) { return false; }
                const auto *out = resolution.find_ts("O");
                if (out == nullptr) { return true; }
                if (out->kind == TSTypeKind::TSS) { return true; }
                return out->kind == TSTypeKind::TS && out->value_schema != nullptr &&
                       out->value_schema->value_kind() == ValueTypeKind::Set;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *map_meta = ts_map_meta(resolution.find_ts("S"));
                if (map_meta == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(resolution, registry.ts(registry.set(map_meta->key_type)), "O");
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                bindings.set(resolve_set_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                             Out<TsVar<"O">> out)
            {
                auto map = ts.base().value().as_map();
                const auto resolved = bindings.get();
                SetBuilder builder{resolved.primary};
                for (const auto key : map.keys()) { builder.insert(key); }
                publish_value(static_cast<const TSOutputView &>(out), finish_set(builder, resolved));
            }
        };

        /** values_ over a map scalar -> TS[tuple[V, ...]] (iteration order). */
        struct values_map_scalar
        {
            static constexpr auto name = "values_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                return ts_map_meta(resolution.find_ts("S")) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *map_meta = ts_map_meta(resolution.find_ts("S"));
                if (map_meta == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(
                    resolution, registry.ts(registry.list(map_meta->element_type, 0, true)), "O");
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                             Out<TsVar<"O">> out)
            {
                auto map = ts.base().value().as_map();
                const auto *output_meta =
                    static_cast<const TSOutputView &>(out).schema()->value_schema;
                const auto resolved = bindings.get();
                ListBuilder builder{resolved.primary, *output_meta};
                for (const auto [key, item] : map) { builder.push_back(item); }
                publish_value(static_cast<const TSOutputView &>(out), finish_list(builder, resolved));
            }
        };

        /** rekey(ts, new_keys) over map scalars: out[new_keys[k]] = ts[k]. */
        struct rekey_map_scalar
        {
            static constexpr auto name = "rekey_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *ts = ts_map_meta(resolution.find_ts("S"));
                const auto *keys = ts_map_meta(resolution.find_ts("K"));
                return ts != nullptr && keys != nullptr && keys->key_type == ts->key_type;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *ts   = ts_map_meta(resolution.find_ts("S"));
                const auto *keys = ts_map_meta(resolution.find_ts("K"));
                if (ts == nullptr || keys == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(
                    resolution, registry.ts(registry.map(keys->element_type, ts->element_type)), "O");
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">> ts, In<"new_keys", TsVar<"K">> new_keys,
                             State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                auto data = ts.base().value().as_map();
                auto mapping = new_keys.base().value().as_map();
                const auto resolved = bindings.get();
                auto builder = map_builder_for(resolved);
                for (const auto [key, item] : data)
                {
                    if (!mapping.contains(key)) { continue; }
                    builder.set_item(mapping.at(key), item);
                }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved));
            }
        };

        /** flip over a map scalar: {v: k}. */
        struct flip_map_scalar
        {
            static constexpr auto name = "flip_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                return ts_map_meta(resolution.find_ts("S")) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *ts = ts_map_meta(resolution.find_ts("S"));
                if (ts == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(
                    resolution, registry.ts(registry.map(ts->element_type, ts->key_type)), "O");
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                             Out<TsVar<"O">> out)
            {
                auto map = ts.base().value().as_map();
                const auto resolved = bindings.get();
                auto builder = map_builder_for(resolved);
                for (const auto [key, item] : map) { builder.set_item(item, key); }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved));
            }
        };

        /** partition(ts, partitions) over map scalars: group by partition label. */
        struct partition_map_scalar
        {
            static constexpr auto name = "partition_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *ts = ts_map_meta(resolution.find_ts("S"));
                const auto *parts = ts_map_meta(resolution.find_ts("P"));
                return ts != nullptr && parts != nullptr && parts->key_type == ts->key_type;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *ts    = ts_map_meta(resolution.find_ts("S"));
                const auto *parts = ts_map_meta(resolution.find_ts("P"));
                if (ts == nullptr || parts == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *inner = registry.map(ts->key_type, ts->element_type);
                bind_local_output(
                    resolution, registry.ts(registry.map(parts->element_type, inner)), "O");
            }

            static void start(State<collection_impl_detail::MapKernelBindings> bindings,
                              Out<TsVar<"O">> out)
            {
                // The inner map is the outer map's value type.
                const auto outer = resolve_map_bindings(static_cast<const TSOutputView &>(out));
                bindings.set(collection_impl_detail::MapKernelBindings{
                    .inner = map_bindings_of(outer.secondary), .outer = outer});
            }

            static void eval(In<"ts", TsVar<"S">> ts, In<"partitions", TsVar<"P">> partitions,
                             State<collection_impl_detail::MapKernelBindings> bindings,
                             Out<TsVar<"O">> out)
            {
                auto data = ts.base().value().as_map();
                auto labels = partitions.base().value().as_map();
                const auto resolved = bindings.get();

                // label -> inner builder (ordered by first appearance)
                collection_impl_detail::GroupedMapBuilders grouped;
                for (const auto [key, item] : data)
                {
                    if (!labels.contains(key)) { continue; }
                    grouped.at(labels.at(key), [&] { return map_builder_for(resolved.inner); }).set_item(key, item);
                }
                auto builder = map_builder_for(resolved.outer);
                for (auto &[label, inner] : grouped.groups)
                {
                    Value built = finish_map(inner, resolved.inner);
                    builder.set_item(label.view(), built.view());
                }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved.outer));
            }
        };

        [[nodiscard]] inline const ValueTypeMetaData *nested_map_meta(const ValueTypeMetaData *meta) noexcept
        {
            if (meta == nullptr || meta->try_value_kind() != ValueTypeKind::Map) { return nullptr; }
            const auto *inner = meta->element_type;
            return inner != nullptr && inner->try_value_kind() == ValueTypeKind::Map ? inner : nullptr;
        }

        /** flip_keys over a NESTED map scalar: {k: {k1: v}} -> {k1: {k: v}}. */
        struct flip_keys_map_scalar
        {
            static constexpr auto name = "flip_keys_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *ts = ts_map_meta(resolution.find_ts("S"));
                return ts != nullptr && nested_map_meta(ts) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *ts    = ts_map_meta(resolution.find_ts("S"));
                const auto *inner = nested_map_meta(ts);
                if (ts == nullptr || inner == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *flipped_inner = registry.map(ts->key_type, inner->element_type);
                bind_local_output(
                    resolution, registry.ts(registry.map(inner->key_type, flipped_inner)), "O");
            }

            static void start(State<collection_impl_detail::MapKernelBindings> bindings,
                              Out<TsVar<"O">> out)
            {
                // The inner map is the outer map's value type.
                const auto outer = resolve_map_bindings(static_cast<const TSOutputView &>(out));
                bindings.set(collection_impl_detail::MapKernelBindings{
                    .inner = map_bindings_of(outer.secondary), .outer = outer});
            }

            static void eval(In<"ts", TsVar<"S">> ts,
                             State<collection_impl_detail::MapKernelBindings> bindings,
                             Out<TsVar<"O">> out)
            {
                const auto resolved = bindings.get();

                collection_impl_detail::GroupedMapBuilders grouped;
                const auto outer_values = ts.base().value().as_map();
                for (const auto [outer_key, inner_value] : outer_values)
                {
                    const auto inner_values = inner_value.as_map();
                    for (const auto [inner_key, item] : inner_values)
                    {
                        grouped.at(inner_key, [&] { return map_builder_for(resolved.inner); })
                            .set_item(outer_key, item);
                    }
                }
                auto builder = map_builder_for(resolved.outer);
                for (auto &[label, group] : grouped.groups)
                {
                    Value built = finish_map(group, resolved.inner);
                    builder.set_item(label.view(), built.view());
                }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved.outer));
            }
        };

        /** collapse_keys over a NESTED map scalar: {k: {k1: v}} -> {(k, k1): v}. */
        struct collapse_keys_map_scalar
        {
            static constexpr auto name = "collapse_keys_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *ts = ts_map_meta(resolution.find_ts("S"));
                return ts != nullptr && nested_map_meta(ts) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *ts    = ts_map_meta(resolution.find_ts("S"));
                const auto *inner = nested_map_meta(ts);
                if (ts == nullptr || inner == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *pair = registry.tuple({ts->key_type, inner->key_type});
                bind_local_output(
                    resolution, registry.ts(registry.map(pair, inner->element_type)), "O");
            }

            static void start(State<collection_impl_detail::MapKernelBindings> bindings,
                              Out<TsVar<"O">> out)
            {
                // inner.primary carries the pair-tuple binding; outer is the
                // output map. Both read off the bound output (the pair IS the
                // out key).
                const auto outer = resolve_map_bindings(static_cast<const TSOutputView &>(out));
                bindings.set(collection_impl_detail::MapKernelBindings{
                    .inner = ResolvedBindings{.primary = outer.primary}, .outer = outer});
            }

            static void eval(In<"ts", TsVar<"S">> ts,
                             State<collection_impl_detail::MapKernelBindings> bindings,
                             Out<TsVar<"O">> out)
            {
                const auto resolved     = bindings.get();
                const auto pair_binding = resolved.inner.primary;

                auto builder = map_builder_for(resolved.outer);
                const auto outer_values = ts.base().value().as_map();
                for (const auto [outer_key, inner_value] : outer_values)
                {
                    const auto inner_values = inner_value.as_map();
                    for (const auto [inner_key, item] : inner_values)
                    {
                        BundleBuilder key_builder{pair_binding};
                        key_builder.set(0, Value{outer_key});
                        key_builder.set(1, Value{inner_key});
                        Value pair_key = key_builder.build();
                        builder.set_item(pair_key.view(), item);
                    }
                }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved.outer));
            }
        };

        /** uncollapse_keys over a map scalar with TUPLE keys: {(k, k1): v} -> {k: {k1: v}}. */
        struct uncollapse_keys_map_scalar
        {
            static constexpr auto name = "uncollapse_keys_map_scalar";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *ts = ts_map_meta(resolution.find_ts("S"));
                return ts != nullptr && ts->key_type != nullptr &&
                       ts->key_type->value_kind() == ValueTypeKind::Tuple && ts->key_type->field_count == 2;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *ts = ts_map_meta(resolution.find_ts("S"));
                if (ts == nullptr || ts->key_type == nullptr || ts->key_type->value_kind() != ValueTypeKind::Tuple ||
                    ts->key_type->field_count != 2) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *inner = registry.map(ts->key_type->fields[1].type, ts->element_type);
                bind_local_output(
                    resolution, registry.ts(registry.map(ts->key_type->fields[0].type, inner)), "O");
            }

            static void start(State<collection_impl_detail::MapKernelBindings> bindings,
                              Out<TsVar<"O">> out)
            {
                // The inner map is the outer map's value type.
                const auto outer = resolve_map_bindings(static_cast<const TSOutputView &>(out));
                bindings.set(collection_impl_detail::MapKernelBindings{
                    .inner = map_bindings_of(outer.secondary), .outer = outer});
            }

            static void eval(In<"ts", TsVar<"S">> ts,
                             State<collection_impl_detail::MapKernelBindings> bindings,
                             Out<TsVar<"O">> out)
            {
                const auto resolved = bindings.get();

                collection_impl_detail::GroupedMapBuilders grouped;
                const auto values = ts.base().value().as_map();
                for (const auto [key, item] : values)
                {
                    auto pair = key.as_indexed_view();
                    grouped.at(pair.at(0), [&] { return map_builder_for(resolved.inner); })
                        .set_item(pair.at(1), item);
                }
                auto builder = map_builder_for(resolved.outer);
                for (auto &[label, group] : grouped.groups)
                {
                    Value built = finish_map(group, resolved.inner);
                    builder.set_item(label.view(), built.view());
                }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved.outer));
            }
        };
        /** combine_map from a single (key, value) TS pair. */
        struct combine_map_pair
        {
            static constexpr auto name = "combine_map_pair";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *keys   = ts_value_schema(resolution.find_ts("A"));
                const auto *values = ts_value_schema(resolution.find_ts("B"));
                return keys != nullptr && values != nullptr && keys->value_kind() != ValueTypeKind::List &&
                       values->value_kind() != ValueTypeKind::List;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *keys   = ts_value_schema(resolution.find_ts("A"));
                const auto *values = ts_value_schema(resolution.find_ts("B"));
                if (keys == nullptr || values == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(resolution, registry.ts(registry.map(keys, values)), "O");
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"keys", TsVar<"A">> keys, In<"values", TsVar<"B">> values,
                             State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                auto key = keys.base().value();
                auto item = values.base().value();
                const auto resolved = bindings.get();
                auto builder = map_builder_for(resolved);
                builder.set_item(key, item);
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved));
            }
        };

        /** combine_map from two same-length TUPLE scalars (zip). */
        struct combine_map_tuples
        {
            static constexpr auto name = "combine_map_tuples";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *keys   = ts_value_schema(resolution.find_ts("A"));
                const auto *values = ts_value_schema(resolution.find_ts("B"));
                return keys != nullptr && values != nullptr && keys->value_kind() == ValueTypeKind::List &&
                       values->value_kind() == ValueTypeKind::List;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *keys   = ts_value_schema(resolution.find_ts("A"));
                const auto *values = ts_value_schema(resolution.find_ts("B"));
                if (keys == nullptr || values == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(
                    resolution, registry.ts(registry.map(keys->element_type, values->element_type)), "O");
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"keys", TsVar<"A">> keys, In<"values", TsVar<"B">> values,
                             State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                auto key_list  = keys.base().value().as_indexed_view();
                auto item_list = values.base().value().as_indexed_view();
                if (key_list.size() != item_list.size())
                {
                    throw std::invalid_argument("combine_map: keys and values must have the same length");
                }
                const auto resolved = bindings.get();
                auto builder = map_builder_for(resolved);
                for (std::size_t index = 0; index < key_list.size(); ++index)
                {
                    builder.set_item(key_list.at(index), item_list.at(index));
                }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved));
            }
        };

        /** combine_map from two fixed TSLs (zip; every element must be valid). */
        struct combine_map_tsls
        {
            static constexpr auto name = "combine_map_tsls";

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *keys   = time_series_schema_as<AnyTSL>(resolution.find_ts("A"));
                const auto *values = time_series_schema_as<AnyTSL>(resolution.find_ts("B"));
                if (keys == nullptr || values == nullptr) { return; }
                const auto *key_element   = time_series_schema_as<AnyTS>(keys->element_ts());
                const auto *value_element = time_series_schema_as<AnyTS>(values->element_ts());
                if (key_element == nullptr || value_element == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(
                    resolution,
                    registry.ts(registry.map(key_element->value_schema, value_element->value_schema)),
                    "O");
            }

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *keys   = time_series_schema_as<AnyTSL>(resolution.find_ts("A"));
                const auto *values = time_series_schema_as<AnyTSL>(resolution.find_ts("B"));
                return keys != nullptr && values != nullptr && keys->fixed_size() == values->fixed_size() &&
                       !keys->is_unbounded_tsl();
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"keys", TsVar<"A">> keys, In<"values", TsVar<"B">> values,
                             State<ResolvedBindings> bindings, Out<TsVar<"O">> out)
            {
                const auto resolved = bindings.get();
                auto builder = map_builder_for(resolved);
                const auto  size = keys.base().schema()->fixed_size();
                for (std::size_t index = 0; index < size; ++index)
                {
                    auto key_child  = keys.base().indexed_child_at(index);
                    auto item_child = values.base().indexed_child_at(index);
                    if (!key_child.valid() || !item_child.valid()) { continue; }
                    builder.set_item(key_child.value(), item_child.value());
                }
                publish_value(static_cast<const TSOutputView &>(out), finish_map(builder, resolved));
            }
        };
        // ----- combine_tsd (hgraph's combine[TSD] family) -----------------

        /** Write ``mapping`` into the owned TSD-of-REF output: apply each
            pair's reference (same-ref dedup keeps unchanged elements silent),
            erase keys no longer present. */
        inline void publish_tsd_refs(const TSOutputView &out,
                                     const std::vector<std::pair<Value, Value>> &pairs)
        {
            auto dict_out = out.data_view().as_dict();
            auto mutation = dict_out.begin_mutation(out.evaluation_time());

            // Asked once per key already in the output, so the wanted keys are
            // a set: searching ``pairs`` for each made every evaluation cost
            // output keys times wanted keys.
            BorrowedValueSet wanted;
            wanted.reserve(pairs.size());
            for (const auto &pair : pairs) { wanted.insert(&pair.first); }

            std::vector<Value> stale;
            for (auto &&[key, child] : dict_out.items())
            {
                if (!wanted.contains(key)) { stale.emplace_back(key); }
            }
            for (const Value &key : stale) { (void)mutation.erase(key.view()); }

            for (const auto &[key, reference] : pairs)
            {
                auto element = mutation.at(key.view());
                // SAME-REFERENCE dedup (the getitem_ lesson): re-applying an
                // unchanged reference must not record modified.
                if (element.has_current_value() &&
                    element.value().checked_as<TimeSeriesReference>().repeats(
                        reference.view().checked_as<TimeSeriesReference>()))
                {
                    continue;
                }
                auto element_mutation =
                    TSOutputView{out.output(), element, out.evaluation_time()}.begin_mutation(out.evaluation_time());
                static_cast<void>(element_mutation.move_value_from(Value{reference.view()}));
            }
            // Touch LAST: the once-per-time notification rides the FIRST
            // record - it must carry the real slot changes (derived
            // structures such as the from-REF proxy sync on it); the trailing
            // touch ONLY validates an otherwise-empty first tick — repeated
            // unconditional touches woke every consumer per cycle (audit
            // 2026-08-15).
            if (!out.valid()) { mutation.touch(); }
        }

        /** combine_tsd(keys TSL[TS[K]], values TSL[REF[V]]): zip valid key
            elements to value references; keys vanished from the zip erase
            (hgraph's combine_tsd_from_tsl_and_tsl). */
        struct combine_tsd_tsls
        {
            static constexpr auto name = "combine_tsd_tsls";
            // The value side is reference topology. Its references are bound
            // before graph start and do not produce a data tick merely because
            // the input becomes active, so publish the initial topology
            // explicitly in the start cycle.
            static constexpr bool schedule_on_start = true;

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *keys   = time_series_schema_as<AnyTSL>(resolution.find_ts("A"));
                const auto *values = time_series_schema_as<AnyTSL>(resolution.find_ts("B"));
                return keys != nullptr && values != nullptr && keys->fixed_size() == values->fixed_size() &&
                       !keys->is_unbounded_tsl() &&
                       time_series_schema_as<AnyTS>(keys->element_ts()) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *keys   = time_series_schema_as<AnyTSL>(resolution.find_ts("A"));
                const auto *values = time_series_schema_as<AnyTSL>(resolution.find_ts("B"));
                const auto *key_element = keys != nullptr ? time_series_schema_as<AnyTS>(keys->element_ts())
                                                          : nullptr;
                if (keys == nullptr || values == nullptr || key_element == nullptr) { return; }
                auto       &registry = TypeRegistry::instance();
                const auto *element  = registry.value_element_ts(values);
                bind_local_output(
                    resolution, registry.tsd(key_element->value_schema, registry.ref(element)), "O");
            }

            static auto defaults() { return std::tuple{arg<"__strict__">(Bool{true})}; }

            static void eval(In<"keys", TsVar<"A">, InputValidity::Unchecked> keys,
                             In<"values", TsVar<"B">, InputValidity::Unchecked> values,
                             Scalar<"__strict__", Bool> strict, Out<TsVar<"O">> out)
            {
                const auto size = keys.base().schema()->fixed_size();
                std::vector<std::pair<Value, Value>> pairs;
                pairs.reserve(size);
                for (std::size_t index = 0; index < size; ++index)
                {
                    auto key_child  = keys.base().indexed_child_at(index);
                    auto item_child = values.base().indexed_child_at(index);
                    if (!key_child.valid() || !item_child.valid())
                    {
                        if (strict.value()) { return; }   // strict: wait for the full zip
                        continue;
                    }
                    pairs.emplace_back(Value{key_child.value()}, Value{item_child.reference()});
                }
                publish_tsd_refs(static_cast<const TSOutputView &>(out), pairs);
            }
        };

        /** combine_tsd(keys tuple scalar, values TSL[REF[V]]): the static
            key set (hgraph's combine_tsd_from_tuple_and_tsl; the TSD.from_ts
            shape - the variadic values collect through the graph overload). */
        struct combine_tsd_tuple_values
        {
            static constexpr auto name = "combine_tsd_tuple_values";
            static constexpr bool schedule_on_start = true;

            [[nodiscard]] static const ValueTypeMetaData *keys_meta(OperatorCallContext context)
            {
                const WiringArg *arg = context.scalar("keys");
                return arg != nullptr ? arg->scalar_value.schema() : nullptr;
            }

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
            {
                const auto *values = time_series_schema_as<AnyTSL>(resolution.find_ts("B"));
                const auto *keys   = keys_meta(context);
                return values != nullptr && !values->is_unbounded_tsl() &&
                       keys != nullptr && keys->value_kind() == ValueTypeKind::List;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *values = time_series_schema_as<AnyTSL>(resolution.find_ts("B"));
                const auto *keys   = keys_meta(context);
                if (values == nullptr || keys == nullptr) { return; }
                auto       &registry = TypeRegistry::instance();
                const auto *element  = registry.value_element_ts(values);
                bind_local_output(
                    resolution, registry.tsd(keys->element_type, registry.ref(element)), "O");
            }

            static auto defaults() { return std::tuple{arg<"__strict__">(Bool{true})}; }

            static void eval(Scalar<"keys", ScalarVar<"KS">> keys,
                             In<"values", TsVar<"B">, InputValidity::Unchecked> values,
                             Scalar<"__strict__", Bool> strict, Out<TsVar<"O">> out)
            {
                auto       key_list = keys.value().as_indexed_view();
                const auto size     = values.base().schema()->fixed_size();
                if (key_list.size() != size)
                {
                    throw std::invalid_argument("combine_tsd: keys and values must have the same length");
                }
                std::vector<std::pair<Value, Value>> pairs;
                pairs.reserve(size);
                for (std::size_t index = 0; index < size; ++index)
                {
                    auto item_child = values.base().indexed_child_at(index);
                    if (!item_child.valid())
                    {
                        if (strict.value()) { return; }
                        continue;
                    }
                    pairs.emplace_back(Value{key_list.at(index)}, Value{item_child.reference()});
                }
                publish_tsd_refs(static_cast<const TSOutputView &>(out), pairs);
            }
        };

        /** The VARIADIC calling shape combine_tsd(keys_tuple, ts1, ts2, ...):
            collect the element ports into a structural TSL (the race collect
            pattern) and re-dispatch onto combine_tsd_tuple_values. */
        struct combine_tsd_variadic
        {
            static constexpr auto name = "combine_tsd_variadic";

            static auto defaults() { return std::tuple{arg<"__strict__">(Bool{true})}; }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                if (context.args.size() < 2 || context.args[0].kind != WiringArg::Kind::Scalar) { return; }
                const auto *keys = context.args[0].scalar_value.schema();
                if (keys == nullptr || keys->value_kind() != ValueTypeKind::List) { return; }
                // The VarIn tail normalises LAST (after fixed params + the
                // injected __strict__ default): the first VALUE port is the
                // first TimeSeries argument from the back-half.
                const WiringArg *first_value = nullptr;
                for (const WiringArg &arg : context.args.subspan(1))
                {
                    if (arg.kind == WiringArg::Kind::TimeSeries) { first_value = &arg; break; }
                }
                if (first_value == nullptr) { return; }
                auto       &registry = TypeRegistry::instance();
                const auto *element  = time_series_schema(*first_value);
                if (element == nullptr) { return; }
                bind_output(resolution, registry.tsd(keys->element_type, registry.ref(element)));
            }

            static WiringPortRef compose(Wiring &w, Scalar<"keys", ScalarVar<"KS">> keys,
                                         VarIn<"values", TsVar<"V">> values, Scalar<"__strict__", Bool> strict)
            {
                if (values.empty()) { throw std::invalid_argument("combine_tsd requires at least one value"); }

                auto       &registry   = TypeRegistry::instance();
                // A VarIn element is already observed by binding (value_argument).
                const auto *target     = values[0].schema;
                const auto *ref_schema = registry.ref(target);
                std::vector<WiringPortRef> children;
                children.reserve(values.size());
                for (const WiringPortRef &port : values)
                {
                    children.push_back(graph_wiring_detail::adapt_source_for_input(w, ref_schema, port));
                }
                WiringPortRef packed = WiringPortRef::structural_source(registry.tsl(ref_schema, values.size()),
                                                                        std::move(children));

                std::array<WiringArg, 3> args{};
                args[0].kind         = WiringArg::Kind::Scalar;
                args[0].scalar_value = Value{keys.value()};
                args[0].scalar_meta  = args[0].scalar_value.schema();
                args[1].kind         = WiringArg::Kind::TimeSeries;
                args[1].port         = packed;
                args[2].kind         = WiringArg::Kind::Scalar;
                args[2].scalar_value = Value{strict.value()};
                args[2].scalar_meta  = args[2].scalar_value.schema();
                args[2].name         = "__strict__";
                auto result = wire_operator(w, "combine_tsd", {args.data(), args.size()}, true);
                return result.output.erased();
            }
        };

        /** combine_tsd(keys TS[tuple[K,...]], values TS[tuple[V,...]]):
            VALUE elements diffed against own output (hgraph's
            combine_tsd_from_tuple_and_tuple). */
        struct combine_tsd_tuples
        {
            static constexpr auto name = "combine_tsd_tuples";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *keys   = ts_value_schema(resolution.find_ts("A"));
                const auto *values = ts_value_schema(resolution.find_ts("B"));
                return keys != nullptr && values != nullptr && keys->value_kind() == ValueTypeKind::List &&
                       values->value_kind() == ValueTypeKind::List;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *keys   = ts_value_schema(resolution.find_ts("A"));
                const auto *values = ts_value_schema(resolution.find_ts("B"));
                if (keys == nullptr || values == nullptr) { return; }
                auto &registry = TypeRegistry::instance();
                bind_local_output(
                    resolution, registry.tsd(keys->element_type, registry.ts(values->element_type)), "O");
            }

            static void eval(In<"keys", TsVar<"A">> keys, In<"values", TsVar<"B">> values, Out<TsVar<"O">> out)
            {
                auto key_list  = keys.base().value().as_indexed_view();
                auto item_list = values.base().value().as_indexed_view();
                if (key_list.size() != item_list.size())
                {
                    throw std::invalid_argument("combine_tsd: keys and values must have the same length");
                }

                const auto &erased   = static_cast<const TSOutputView &>(out);
                auto        dict_out = erased.data_view().as_dict();
                auto        mutation = dict_out.begin_mutation(erased.evaluation_time());

                // Asked once per key already in the output, so the keys are a set.
                const IndexedValueKeySet wanted{key_list};
                std::vector<Value> stale;
                for (auto &&[key, child] : dict_out.items())
                {
                    if (!wanted.contains(key)) { stale.emplace_back(key); }
                }
                for (const Value &key : stale) { (void)mutation.erase(key.view()); }

                for (std::size_t index = 0; index < key_list.size(); ++index)
                {
                    auto element = mutation.at(key_list.at(index));
                    auto element_mutation = TSOutputView{erased.output(), element, erased.evaluation_time()}
                                                .begin_mutation(erased.evaluation_time());
                    static_cast<void>(element_mutation.copy_value_from(item_list.at(index)));
                }
                if (!erased.valid()) { mutation.touch(); }  // LAST (see publish_tsd_refs)
            }
        };

        // ----- TS[tuple-scalar] operator family (hgraph tuple ops) ---------

        [[nodiscard]] inline const ValueTypeMetaData *ts_list_meta(OperatorCallContext context, std::size_t index)
        {
            const auto *schema = time_series_schema_at_as<AnyTS>(context, index);
            if (schema == nullptr ||
                schema->value_schema == nullptr ||
                schema->value_schema->value_kind() != ValueTypeKind::List)
            {
                return nullptr;
            }
            return schema->value_schema;
        }

        /** mul_(tuple, n): python tuple repetition. */
        struct mul_tuple_int
        {
            static constexpr auto name = "mul_tuple_int";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return ts_list_meta(context, 0) != nullptr &&
                       time_series_arg_matches<AnyTS>(context, 1);
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().ts(list));
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<Int>> rhs,
                             State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                const auto  value = lhs.base().value();
                auto        items = value.as_indexed_view();
                const auto  resolved = bindings.get();
                ListBuilder builder{resolved.primary, *value.schema()};
                const auto  repeats = rhs.value();
                for (Int r = 0; r < repeats; ++r)
                {
                    for (std::size_t index = 0; index < items.size(); ++index)
                    {
                        push_back_or_unset(builder, items.at(index));
                    }
                }
                const auto &erased = static_cast<const TSOutputView &>(out);
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(finish_list(builder, resolved)));
            }
        };

        /** getitem_(tuple, ts_index). */
        struct getitem_ts_list
        {
            static constexpr auto name = "getitem_ts_list";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const WiringArg *key = scalar_arg_at(context, 1);
                return ts_list_meta(context, 0) != nullptr &&
                       (time_series_arg_matches<AnyTS>(context, 1) ||
                        (key != nullptr && key->scalar_value.try_as<Int>() != nullptr));
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().ts(list->element_type));
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts, In<"key", TS<Int>> key, Out<TsVar<"__out__">> out)
            {
                const auto value = ts.base().value();
                auto       items = value.as_indexed_view();
                Int        index = key.value();
                if (index < 0) { index += static_cast<Int>(items.size()); }
                if (index < 0 || static_cast<std::size_t>(index) >= items.size()) { return; }
                const auto &erased  = static_cast<const TSOutputView &>(out);
                const auto  element = items.at(static_cast<std::size_t>(index));
                if (erased.data_view().has_current_value() && erased.value().equals(element)) { return; }
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.copy_value_from(element));
            }
        };

        /** index_of(tuple, item): first index or -1. */
        struct index_of_ts_list
        {
            static constexpr auto name = "index_of_ts_list";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return ts_list_meta(context, 0) != nullptr;
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts, In<"item", TS<ScalarVar<"E">>> item,
                             Out<TS<Int>> out)
            {
                const auto value  = ts.base().value();
                auto       items  = value.as_indexed_view();
                const auto needle = item.base().value();
                Int found = -1;
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    if (items.at(index).equals(needle)) { found = static_cast<Int>(index); break; }
                }
                const auto &erased = static_cast<const TSOutputView &>(out);
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                Value result{found};
                static_cast<void>(mutation.move_value_from(std::move(result)));
            }
        };

        /** getitem_ over a FIXED (composite) homogeneous tuple value. */
        struct getitem_ts_fixed_tuple
        {
            static constexpr auto name = "getitem_ts_fixed_tuple";

            [[nodiscard]] static const ValueTypeMetaData *homogeneous_tuple(OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTS>(context, 0);
                if (schema == nullptr ||
                    schema->value_schema == nullptr ||
                    schema->value_schema->value_kind() != ValueTypeKind::Tuple || schema->value_schema->field_count == 0)
                {
                    return nullptr;
                }
                const auto *element = schema->value_schema->fields[0].type;
                for (std::size_t index = 1; index < schema->value_schema->field_count; ++index)
                {
                    if (schema->value_schema->fields[index].type != element) { return nullptr; }
                }
                return element;
            }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const WiringArg *key = scalar_arg_at(context, 1);
                return homogeneous_tuple(context) != nullptr &&
                       (time_series_arg_matches<AnyTS>(context, 1) ||
                        (key != nullptr && key->scalar_value.try_as<Int>() != nullptr));
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *element = homogeneous_tuple(context);
                if (element == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().ts(element));
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts, In<"key", TS<Int>> key, Out<TsVar<"__out__">> out)
            {
                const auto value = ts.base().value();
                auto       items = value.as_indexed_view();
                Int        index = key.value();
                if (index < 0) { index += static_cast<Int>(items.size()); }
                if (index < 0 || static_cast<std::size_t>(index) >= items.size()) { return; }
                const auto &erased  = static_cast<const TSOutputView &>(out);
                const auto  element = items.at(static_cast<std::size_t>(index));
                if (erased.data_view().has_current_value() && erased.value().equals(element)) { return; }
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.copy_value_from(element));
            }
        };

        /** getitem_ over a fixed tuple with a wiring-time scalar index. Unlike
            dynamic indexing, the selected field may have a distinct type. */
        struct getitem_ts_fixed_tuple_scalar
        {
            static constexpr auto name = "getitem_ts_fixed_tuple_scalar";

            [[nodiscard]] static const ValueTypeMetaData *selected_element(
                OperatorCallContext context)
            {
                const auto *schema = time_series_schema_at_as<AnyTS>(context, 0);
                const WiringArg *key = scalar_arg_at(context, 1);
                const Int *index = key != nullptr
                                       ? key->scalar_value.try_as<Int>()
                                       : nullptr;
                if (schema == nullptr || schema->value_schema == nullptr ||
                    schema->value_schema->value_kind() != ValueTypeKind::Tuple ||
                    index == nullptr)
                {
                    return nullptr;
                }

                const auto size = static_cast<Int>(schema->value_schema->field_count);
                const Int normalized = *index < 0 ? *index + size : *index;
                if (normalized < 0 || normalized >= size) { return nullptr; }
                return schema->value_schema->fields[static_cast<std::size_t>(normalized)].type;
            }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return selected_element(context) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution,
                                              OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *element = selected_element(context);
                if (element != nullptr)
                {
                    bind_output(resolution, TypeRegistry::instance().ts(element));
                }
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts,
                             Scalar<"key", Int> key, Out<TsVar<"__out__">> out)
            {
                const auto value = ts.base().value();
                auto items = value.as_indexed_view();
                Int index = key.value();
                if (index < 0) { index += static_cast<Int>(items.size()); }
                const auto element = items.at(static_cast<std::size_t>(index));
                const auto &erased = static_cast<const TSOutputView &>(out);
                if (erased.data_view().has_current_value() && erased.value().equals(element))
                {
                    return;
                }
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.copy_value_from(element));
            }
        };

        /** contains_(tuple, element). */
        struct contains_ts_list
        {
            static constexpr auto name = "contains_ts_list";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return ts_list_meta(context, 0) != nullptr;
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts, In<"item", TS<ScalarVar<"E">>> item,
                             Out<TS<Bool>> out)
            {
                const auto value = ts.base().value();
                auto       items = value.as_indexed_view();
                const auto needle = item.base().value();
                bool found = false;
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    if (items.at(index).equals(needle)) { found = true; break; }
                }
                out.set(found);
            }
        };

        /** min_/max_ over N same-typed LIST-valued TS: whole-value ordering
            via Value::compare (tuples compare lexicographically); an erased
            node over the packed TSL (numeric kernels keep the scalar space). */
        template <bool Min>
        struct extremum_ts_list_node
        {
            static constexpr auto name = Min ? "min_ts_list" : "max_ts_list";

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *tsl = fixed_tsl_arg(context, 0);
                if (tsl == nullptr) { return; }
                const auto *element = time_series_schema_as<AnyTS>(tsl->element_ts());
                if (element == nullptr) { return; }
                bind_output(resolution, element);
            }

            static void eval(In<"tsl", TSL<TS<ScalarVar<"T">>, SIZE<"N">>> tsl, Out<TsVar<"__out__">> out)
            {
                std::optional<Value> best;
                for (std::size_t index = 0; index < tsl.size(); ++index)
                {
                    auto child = tsl[index];
                    if (!child.valid()) { return; }   // strict: every input
                    const auto value = child.base().value();
                    const bool better =
                        !best.has_value() ||
                        (Min ? value.compare(best->view()) == std::partial_ordering::less
                             : value.compare(best->view()) == std::partial_ordering::greater);
                    if (better) { best.emplace(value); }
                }
                const auto &erased = static_cast<const TSOutputView &>(out);
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(*best)));
            }
        };

        /** The min_/max_ graph overload gating LIST-valued TS args: collect
            and wire the packed node. */
        template <bool Min>
        struct extremum_ts_list_graph
        {
            static constexpr auto name = Min ? "min_ts_list_graph" : "max_ts_list_graph";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                if (context.args.empty()) { return false; }
                for (std::size_t index = 0; index < context.args.size(); ++index)
                {
                    if (context.args[index].kind != WiringArg::Kind::TimeSeries ||
                        ts_list_meta(context, index) == nullptr)
                    {
                        return false;
                    }
                }
                return true;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().ts(list));
            }

            static WiringPortRef compose(Wiring &w, VarIn<"tsl", TS<ScalarVar<"T">>> ts)
            {
                if (ts.empty()) { throw std::invalid_argument("min_/max_ requires at least one input"); }
                auto &registry = TypeRegistry::instance();
                std::vector<WiringPortRef> children{ts.begin(), ts.end()};
                WiringPortRef packed =
                    WiringPortRef::structural_source(registry.tsl(ts[0].schema, ts.size()), std::move(children));
                std::array<WiringArg, 1> args{};
                args[0].kind = WiringArg::Kind::TimeSeries;
                args[0].port = packed;
                auto result = wire_operator(w, Min ? "min_ts_list" : "max_ts_list", {args.data(), args.size()}, true);
                return result.output.erased();
            }
        };

        /** add_(tuple, tuple) = concat; non-strict emits whichever sides are
            valid. add_(tuple, scalar) = append. sub_(tuple, scalar) = remove
            every matching element. */
        struct add_ts_list_concat
        {
            static constexpr auto name = "add_ts_list_concat";

            static auto defaults() { return std::tuple{arg<"__strict__">(Bool{true})}; }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return ts_list_meta(context, 0) != nullptr && ts_list_meta(context, 1) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().ts(list));
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TS<ScalarVar<"T">>, InputValidity::Unchecked> rhs,
                             Scalar<"__strict__", Bool> strict,
                             State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                if (strict.value() && (!lhs.valid() || !rhs.valid())) { return; }
                if (!lhs.valid() && !rhs.valid()) { return; }
                const auto *list_meta =
                    static_cast<const TSOutputView &>(out).schema()->value_schema;
                const auto  resolved = bindings.get();
                ListBuilder builder{resolved.primary, *list_meta};
                const auto push_all = [&](const ValueView &value) {
                    auto items = value.as_indexed_view();
                    for (std::size_t index = 0; index < items.size(); ++index)
                    {
                        push_back_or_unset(builder, items.at(index));
                    }
                };
                if (lhs.valid()) { push_all(lhs.base().value()); }
                if (rhs.valid()) { push_all(rhs.base().value()); }
                const auto &erased = static_cast<const TSOutputView &>(out);
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(finish_list(builder, resolved)));
            }
        };

        struct add_ts_list_scalar
        {
            static constexpr auto name = "add_ts_list_scalar";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr || ts_list_meta(context, 1) != nullptr) { return false; }
                const auto *rhs = time_series_schema_at_as<AnyTS>(context, 1);
                return rhs != nullptr && rhs->value_schema == list->element_type;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().ts(list));
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"E">>> rhs,
                             State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                const auto value = lhs.base().value();
                auto       items = value.as_indexed_view();
                const auto resolved = bindings.get();
                ListBuilder builder{resolved.primary, *value.schema()};
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    push_back_or_unset(builder, items.at(index));
                }
                builder.push_back(rhs.base().value());
                const auto &erased = static_cast<const TSOutputView &>(out);
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(finish_list(builder, resolved)));
            }
        };

        struct sub_ts_list_scalar
        {
            static constexpr auto name = "sub_ts_list_scalar";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr || ts_list_meta(context, 1) != nullptr) { return false; }
                const auto *rhs = time_series_schema_at_as<AnyTS>(context, 1);
                return rhs != nullptr && rhs->value_schema == list->element_type;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *list = ts_list_meta(context, 0);
                if (list == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().ts(list));
            }

            static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"E">>> rhs,
                             State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
            {
                const auto value  = lhs.base().value();
                auto       items  = value.as_indexed_view();
                const auto needle = rhs.base().value();
                const auto resolved = bindings.get();
                ListBuilder builder{resolved.primary, *value.schema()};
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    if (!items.at(index).equals(needle)) { push_back_or_unset(builder, items.at(index)); }
                }
                const auto &erased = static_cast<const TSOutputView &>(out);
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(finish_list(builder, resolved)));
            }
        };

        /** combine[TS[CompoundScalar]](a=..., b=...): assemble a BUNDLE
            value from field ports by NAME - valid inputs set their fields,
            the rest stay UNSET (CS IS a Bundle value; py from_ts wires a
            structural TSB into this node). */
        /** start-resolved target/assembly bindings for combine_cs: the
            exact_type_for lookup locks the realization snapshot's mutex, so
            it runs once per node lifetime (lock-free per-tick ruling). */
        inline ResolvedBindings resolve_cs_bindings(const TSOutputView &erased)
        {
            const auto *target = erased.schema()->value_schema;
            const auto *snapshot = active_type_realization();
            const auto target_binding = snapshot != nullptr
                                            ? snapshot->exact_type_for(target)
                                            : ValuePlanFactory::instance().type_for(target);
            const bool policy_materialization =
                target_binding.ops_ref().has_source_materialization_policy();
            const auto assembly_binding = policy_materialization
                                              ? BundleBuilder::assembly_type(target_binding)
                                              : target_binding;
            return ResolvedBindings{.primary = target_binding, .result = assembly_binding};
        }

        inline CombineCsBindings resolve_cs_fields(const TSInputView &fields, const TSOutputView &erased)
        {
            CombineCsBindings result{.resolved = resolve_cs_bindings(erased)};
            const auto *target = erased.schema()->value_schema;
            ankerl::unordered_dense::map<std::string_view, std::size_t> by_name;
            by_name.reserve(target->field_count);
            for (std::size_t index = 0; index < target->field_count; ++index)
            {
                if (target->fields[index].name != nullptr) { by_name.try_emplace(target->fields[index].name, index); }
            }
            const auto *input_schema = fields.schema();
            result.targets.reserve(input_schema->field_count());
            for (std::size_t index = 0; index < input_schema->field_count(); ++index)
            {
                const char *field_name = input_schema->fields()[index].name;
                if (field_name == nullptr)
                {
                    result.targets.push_back(CombineCsBindings::unnamed);
                    continue;
                }
                const auto found = by_name.find(field_name);
                result.targets.push_back(found != by_name.end() ? found->second : target->field_count);
            }
            return result;
        }

        template <bool Strict, bool AllowMaterializableMissing = false>
        void combine_cs_from_fields_eval(const TSInputView &fields, const CombineCsBindings &bindings,
                                         const TSOutputView &erased)
        {
            const auto *target = erased.schema()->value_schema;
            const auto target_binding = bindings.resolved.primary;
            const bool policy_materialization =
                target_binding.ops_ref().has_source_materialization_policy();
            const auto assembly_binding = bindings.resolved.result;
            BundleBuilder builder{assembly_binding};

            for (std::size_t index = 0; index < bindings.targets.size(); ++index)
            {
                const std::size_t target_index = bindings.targets[index];
                if (target_index == CombineCsBindings::unnamed) { continue; }
                auto child = fields.indexed_child_at(index);
                if constexpr (Strict)
                {
                    if (!child.valid())
                    {
                        // Strict combine requires every supplied field. A
                        // converter may instead rely on constructor defaults.
                        if constexpr (!AllowMaterializableMissing) { return; }
                        continue;
                    }
                }
                else if (!child.valid()) { continue; }
                if (target_index < target->field_count) { builder.set(target_index, child.value()); }
            }
            Value source = builder.build();
            if constexpr (AllowMaterializableMissing)
            {
                if (!fields.all_valid() && !policy_materialization) { return; }
            }
            if (policy_materialization &&
                !target_binding.ops_ref().can_materialize_source(source.binding(), source.view().data()))
            {
                return;
            }

            Value bundle;
            if (assembly_binding == target_binding)
            {
                bundle = std::move(source);
            }
            else
            {
                bundle = Value{target_binding};
                target_binding.ops_ref().move_assign_from(
                    target_binding, const_cast<void *>(bundle.view().data()),
                    source.binding(), const_cast<void *>(source.view().data()));
            }
            if (erased.data_view().has_current_value() && erased.value().equals(bundle.view())) { return; }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(bundle)));
        }

        template <bool Strict>
        struct combine_cs_from_fields;

        template <>
        struct combine_cs_from_fields<true>
        {
            static constexpr auto name = "combine_cs_from_fields";

            static void start(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                              State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_cs_fields(ts, static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                             State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                combine_cs_from_fields_eval<true>(ts, bindings.ref(),
                                                  static_cast<const TSOutputView &>(out));
            }
        };

        template <>
        struct combine_cs_from_fields<false>
        {
            static constexpr auto name = "combine_cs_from_fields_lenient";

            static void start(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                              State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_cs_fields(ts, static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                             Scalar<"__strict__", Bool>,
                             State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                combine_cs_from_fields_eval<false>(ts, bindings.ref(),
                                                   static_cast<const TSOutputView &>(out));
            }
        };

        inline void make_tsd_eval(const TSInputView &key, const TSInputView &value,
                                  const TSInputView *remove_key, const TSOutputView &out)
        {
            const bool remove = remove_key != nullptr && remove_key->valid() &&
                                remove_key->value().checked_as<Bool>() &&
                                (remove_key->modified() || key.modified());
            const bool publish = !remove && key.valid() && value.valid() &&
                                 (key.modified() || value.modified());
            // A value that lost its source takes its members out of the element.
            const bool withdraw = !remove && !publish && key.valid() && has_change_to_forward(value) &&
                                  out.as_dict().contains(key.value());
            if (!remove && !publish && !withdraw) { return; }

            auto dict = out.as_dict();
            auto mutation = dict.begin_mutation(out.evaluation_time());
            const auto key_value = key.value();
            if (remove)
            {
                if (dict.contains(key_value)) { static_cast<void>(mutation.erase(key_value)); }
                return;
            }

            auto element = mutation.at(key_value);
            TSOutputView child{out.output(), element, out.evaluation_time()};
            if (publish && (key.modified() || !element.has_current_value()))
            {
                apply_current_value(child, value.value());
            }
            else
            {
                const Value delta = capture_change_to_forward(value);
                apply_delta(child, delta.view());
            }
        }

        struct make_tsd_impl
        {
            static constexpr auto name = "make_tsd";

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *key_value = resolution.find_scalar("K");
                const auto *value = resolution.find_ts("V");
                if (key_value == nullptr)
                {
                    const auto *key = time_series_schema_at_as<AnyTS>(context, 0);
                    key_value = key != nullptr ? key->value_schema : nullptr;
                }
                if (value == nullptr) { value = time_series_schema_at(context, 1); }
                if (key_value == nullptr || value == nullptr) { return; }
                bind_output(resolution, TypeRegistry::instance().tsd(key_value, value));
            }

            static void eval(In<"key", TS<ScalarVar<"K">>> key,
                             In<"value", TsVar<"V">, InputValidity::Unchecked> value,
                             Out<TsVar<"__out__">> out)
            {
                make_tsd_eval(key.base(), value.base(), nullptr,
                              static_cast<const TSOutputView &>(out));
            }
        };

        struct make_tsd_with_remove_impl
        {
            static constexpr auto name = "make_tsd_with_remove";

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                make_tsd_impl::resolve_default_types(resolution, context);
            }

            static void eval(In<"key", TS<ScalarVar<"K">>> key,
                             In<"value", TsVar<"V">, InputValidity::Unchecked> value,
                             In<"remove_key", TS<Bool>, InputValidity::Unchecked> remove_key,
                             Out<TsVar<"__out__">> out)
            {
                const auto &remove = remove_key.base();
                make_tsd_eval(key.base(), value.base(), &remove,
                              static_cast<const TSOutputView &>(out));
            }
        };

        /** convert[TS[CS]](tsb): the whole-bundle VALUE of a TSB. Ordinary
            composite Bundles remain all-fields-valid. An erased owning
            representation may declare that an incomplete indexed source is
            constructible (for example a Python dataclass with defaults or
            init=False fields). */
        struct convert_tsb_to_cs_impl
        {
            static constexpr auto name = "convert_tsb_to_cs";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
            {
                const auto *out = time_series_schema_at_as<AnyTSB>(context, 0);
                const auto *requested = resolution.find_ts("__out__");
                if (out == nullptr || requested == nullptr ||
                    requested->kind != TSTypeKind::TS)
                {
                    return false;
                }
                const auto *bundle_value = requested->value_schema;
                return bundle_value != nullptr && bundle_value->value_kind() == ValueTypeKind::Bundle;
            }

            static void start(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                              State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_cs_fields(ts, static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                             State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                combine_cs_from_fields_eval<true, true>(
                    ts.base(), bindings.ref(), static_cast<const TSOutputView &>(out));
            }
        };

        /** The lenient (__strict__=False) TSB->CS variant: partial fields
            emit with UNSET holes. */
        struct convert_tsb_to_cs_lenient_impl
        {
            static constexpr auto name = "convert_tsb_to_cs_lenient";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
            {
                return convert_tsb_to_cs_impl::requires_(resolution, context);
            }

            static void start(In<"ts", TsVar<"S">> ts,
                              State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                bindings.set(resolve_cs_fields(ts, static_cast<const TSOutputView &>(out)));
            }

            static void eval(In<"ts", TsVar<"S">> ts, Scalar<"__strict__", Bool>,
                             State<CombineCsBindings> bindings, Out<TsVar<"__out__">> out)
            {
                combine_cs_from_fields_eval<false>(
                    ts.base(), bindings.ref(), static_cast<const TSOutputView &>(out));
            }
        };

        /** convert[TSB](ts_cs): distribute a whole-bundle VALUE onto the TSB
            output's fields. */
        struct convert_cs_to_tsb_impl
        {
            static constexpr auto name = "convert_cs_to_tsb";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
            {
                const auto *requested = resolution.find_ts("__out__");
                const auto *in        = time_series_schema_at_as<AnyTS>(context, 0);
                return requested != nullptr && requested->kind == TSTypeKind::TSB &&
                       in != nullptr && in->value_schema != nullptr &&
                       in->value_schema->value_kind() == ValueTypeKind::Bundle;
            }

            static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
            {
                const auto &erased  = static_cast<const TSOutputView &>(out);
                auto        mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.copy_value_from(ts.base().value()));
            }
        };

        // ----- TSB aggregates (homogeneous field bundles) -------------------

        [[nodiscard]] inline const TSValueTypeMetaData *homogeneous_tsb(OperatorCallContext context,
                                                                        std::size_t index = 0)
        {
            const auto *schema = time_series_schema_at_as<AnyTSB>(context, index);
            if (schema == nullptr || schema->field_count() == 0) { return nullptr; }
            const auto *field = schema->fields()[0].type;
            if (field == nullptr || field->kind != TSTypeKind::TS) { return nullptr; }
            for (std::size_t i = 1; i < schema->field_count(); ++i)
            {
                if (schema->fields()[i].type != field) { return nullptr; }
            }
            return schema;
        }

        enum class TsbAggregate : std::uint8_t
        {
            Sum,
            Mean,
            Std,
            Min,
            Max,
        };

        /** min_/max_ over the VALID fields of a HOMOGENEOUS bundle: fully
            ERASED via Value::compare - no numeric kernel needed. A field that
            has never ticked has no value and takes no part. */
        template <TsbAggregate Op>
        struct tsb_extremum_impl
        {
            static_assert(Op == TsbAggregate::Min || Op == TsbAggregate::Max);
            static constexpr auto name = Op == TsbAggregate::Min ? "min_tsb" : "max_tsb";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return context.args.size() == 1 && homogeneous_tsb(context) != nullptr;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                const auto *schema = homogeneous_tsb(context);
                if (schema == nullptr) { return; }
                bind_output(
                    resolution, TypeRegistry::instance().ts(schema->fields()[0].type->value_schema));
            }

            static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
            {
                const auto        &erased = static_cast<const TSOutputView &>(out);
                const TSInputView &bundle = ts;
                const std::size_t  count  = bundle.schema()->field_count();

                std::optional<Value> best;
                for (std::size_t index = 0; index < count; ++index)
                {
                    auto child = bundle.indexed_child_at(index);
                    if (!child.valid()) { continue; }
                    const ValueView value  = child.value();
                    const bool      better = !best.has_value() ||
                                             (Op == TsbAggregate::Min
                                                  ? value.compare(best->view()) == std::partial_ordering::less
                                                  : value.compare(best->view()) == std::partial_ordering::greater);
                    if (better) { best.emplace(value); }
                }
                if (!best.has_value()) { return; }
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(*best)));
            }
        };

        /** sum_/mean/std over the VALID fields of a HOMOGENEOUS NUMERIC
            bundle: a field that has never ticked is neither added nor counted.
            The element type is a TEMPLATE parameter selected at node-selection
            time (requires_ gates on the element meta) - the per-tick path never
            branches on type. */
        template <TsbAggregate Op, typename T>
        struct tsb_numeric_aggregate_impl
        {
            static_assert(Op == TsbAggregate::Sum || Op == TsbAggregate::Mean || Op == TsbAggregate::Std);

            static constexpr auto name = Op == TsbAggregate::Sum    ? (std::same_as<T, Int> ? "sum_tsb_int" : "sum_tsb_float")
                                         : Op == TsbAggregate::Mean ? (std::same_as<T, Int> ? "mean_tsb_int" : "mean_tsb_float")
                                                                    : (std::same_as<T, Int> ? "std_tsb_int" : "std_tsb_float");

            [[nodiscard]] static bool matches(OperatorCallContext context)
            {
                if (context.args.size() != 1) { return false; }
                const auto *schema = homogeneous_tsb(context);
                return schema != nullptr &&
                       schema->fields()[0].type->value_schema == scalar_descriptor<T>::value_meta();
            }

            static bool requires_(const ResolutionMap &, OperatorCallContext context) { return matches(context); }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                if (!matches(context)) { return; }
                auto &registry = TypeRegistry::instance();
                const auto *element = Op == TsbAggregate::Sum ? scalar_descriptor<T>::value_meta()
                                                              : scalar_descriptor<Float>::value_meta();
                bind_output(resolution, registry.ts(element));
            }

            static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
            {
                const auto        &erased = static_cast<const TSOutputView &>(out);
                const TSInputView &bundle = ts;
                const std::size_t  count  = bundle.schema()->field_count();

                const auto publish = [&](Value &&value) {
                    auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                    static_cast<void>(mutation.move_value_from(std::move(value)));
                };

                T           total{};
                std::size_t valid_count = 0;
                for (std::size_t index = 0; index < count; ++index)
                {
                    auto child = bundle.indexed_child_at(index);
                    if (!child.valid()) { continue; }
                    total = lifted_kernel_detail::wrapping_add(total, child.value().checked_as<T>());
                    ++valid_count;
                }
                if (valid_count == 0) { return; }
                if constexpr (Op == TsbAggregate::Sum) { publish(Value{total}); }
                else if constexpr (Op == TsbAggregate::Mean)
                {
                    publish(Value{static_cast<Float>(total) / static_cast<Float>(valid_count)});
                }
                else
                {
                    const Float mean     = static_cast<Float>(total) / static_cast<Float>(valid_count);
                    Float       variance = 0.0;
                    for (std::size_t index = 0; index < count; ++index)
                    {
                        auto child = bundle.indexed_child_at(index);
                        if (!child.valid()) { continue; }
                        const auto x = static_cast<Float>(child.value().checked_as<T>());
                        variance += (x - mean) * (x - mean);
                    }
                    // hgraph uses the SAMPLE standard deviation (ddof=1).
                    publish(Value{valid_count > 1 ? std::sqrt(variance / static_cast<Float>(valid_count - 1)) : 0.0});
                }
            }
        };

        /** sub_ over strings is a WIRING error (hgraph's str overload raises;
            the itemwise TSB sub_ then reports it during composition). */
        struct sub_str_invalid
        {
            static constexpr auto name = "sub_str_invalid";
            static constexpr bool compose_noreturn = true;

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                auto &registry = TypeRegistry::instance();
                const auto *str_meta = registry.value_type("str");
                return ts_value_schema_at(context, 0) == str_meta &&
                       ts_value_schema_at(context, 1) == str_meta;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                if (output_bound(resolution)) { return; }
                bind_output_like_arg(resolution, context, 0);
            }

            [[noreturn]] static WiringPortRef compose(Wiring &, NamedPort<"lhs", TS<Str>>, NamedPort<"rhs", TS<Str>>)
            {
                throw std::invalid_argument("Cannot subtract one string from another");
            }
        };

        /** combine(orig, delta) over BUNDLE scalars: recursive right-over-
            left merge honouring FIELD VALIDITY - delta's UNSET fields keep
            the original (hgraph's combine_compound_scalars; C++-first
            ruling 2026-07-06: CompoundScalar IS a C++ Bundle value). */
        struct combine_bundles_impl
        {
            static constexpr auto name = "combine_bundles";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *orig  = ts_value_schema(resolution.find_ts("A"));
                const auto *delta = ts_value_schema(resolution.find_ts("B"));
                return orig != nullptr && delta != nullptr && orig->value_kind() == ValueTypeKind::Bundle &&
                       delta->value_kind() == ValueTypeKind::Bundle;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext)
            {
                if (local_output_bound(resolution, "O")) { return; }
                const auto *orig = resolution.find_ts("A");
                bind_local_output(resolution, orig, "O");
            }

            static Value merge(const ValueView &orig, const ValueView &delta)
            {
                const auto *meta = orig.schema();
                // The original value already carries its realized binding —
                // reuse it (lock-free) instead of re-realizing the schema at
                // every recursion level on every tick.
                BundleBuilder builder{orig.binding()};
                auto orig_fields  = orig.as_indexed_view();
                auto delta_fields = delta.as_indexed_view();
                for (std::size_t index = 0; index < meta->field_count; ++index)
                {
                    auto original = orig_fields.at(index);
                    auto update   = delta_fields.at(index);
                    if (!update.valid())
                    {
                        if (original.valid()) { builder.set(index, Value{original}); }
                        continue;
                    }
                    if (original.valid() && meta->fields[index].type->value_kind() == ValueTypeKind::Bundle)
                    {
                        builder.set(index, merge(original, update));
                        continue;
                    }
                    builder.set(index, Value{update});
                }
                return builder.build();
            }

            static void eval(In<"orig", TsVar<"A">> orig, In<"delta", TsVar<"B">, InputValidity::Unchecked> delta,
                             Out<TsVar<"O">> out)
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                Value result = delta.base().valid() ? merge(orig.base().value(), delta.base().value())
                                                    : Value{orig.base().value()};
                auto mutation = erased.begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(result)));
            }
        };
    }  // namespace collection_impl_detail

    template <typename Operator, template <typename...> class Kernel>
    inline void register_numeric_binary_collection_overloads()
    {
        register_overload<Operator, lift<Kernel<Int, Int>>>();
        register_overload<Operator, lift<Kernel<Float, Float>>>();
        register_overload<Operator, lift<Kernel<Int, Float>>>();
        register_overload<Operator, lift<Kernel<Float, Int>>>();
    }

    template <typename Operator, template <typename...> class Kernel>
    inline void register_numeric_binary_tsl_lifted_maps()
    {
        using tsl_itemwise_impl_detail::tsl_binary_lifted_map;
        register_graph_overload<Operator, tsl_binary_lifted_map<lift<Kernel<Int, Int>>>>();
        register_graph_overload<Operator, tsl_binary_lifted_map<lift<Kernel<Float, Float>>>>();
        register_graph_overload<Operator, tsl_binary_lifted_map<lift<Kernel<Int, Float>>>>();
        register_graph_overload<Operator, tsl_binary_lifted_map<lift<Kernel<Float, Int>>>>();
    }

    // One translation unit per group (collection_impl_<group>.cpp); see
    // "Registration translation units" in the operators developer guide.
    void register_collection_mapping_overloads();
    void register_collection_sequence_overloads();
    void register_collection_aggregate_overloads();
    void register_collection_set_overloads();
    void register_collection_operators();
}  // namespace hgraph::stdlib

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_COLLECTION_IMPL_H
