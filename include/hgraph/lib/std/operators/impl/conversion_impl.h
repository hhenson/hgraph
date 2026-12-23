#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_CONVERSION_IMPL_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_CONVERSION_IMPL_H

#include <hgraph/types/impl/default_wiring.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/types/operator_type_resolution.h>
#include <hgraph/lib/std/value_util.h>              // ResolvedBindings (start-cached)
#include <hgraph/lib/std/operators/arithmetic.h>    // add_ / mul_ (zero_ op mapping)
#include <hgraph/lib/std/operators/collection.h>    // sum_     (zero_ op mapping)
#include <hgraph/lib/std/operators/comparison.h>    // min_ / max_ (zero_ op mapping)
#include <hgraph/lib/std/operators/conversion.h>    // const_ / zero_ / default_
#include <hgraph/runtime/node_scheduler.h>          // SingleShotScheduler
#include <hgraph/runtime/node_checkpoint.h>
#include <hgraph/manifest/schema_descriptor.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/ts_delta.h>  // reconcile_current_state
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/primitive_types.h>
#include <hgraph/types/series.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/type_resolution.h>
#include <hgraph/types/wired_fn.h>
#include <hgraph/types/value/table_codec.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/value_conversion.h>
#include <hgraph/util/date_time.h>

#include <arrow/array.h>

#include <hgraph/types/temporal.h>

#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <deque>
#include <stdexcept>
#include <string_view>

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    namespace conversion_detail
    {
        [[nodiscard]] HGRAPH_EXPORT bool valid_utf8(std::string_view text) noexcept;

        /** The scalar numeric/bool conversion shared by the typed and erased
            paths. ``Float`` to ``Int`` truncates and raises where the result
            does not fit. */
        template <typename From, typename To>
        [[nodiscard]] To convert_numeric(From value)
        {
            if constexpr (std::same_as<To, Bool>) { return value != From{}; }
            else
            {
                if constexpr (std::same_as<From, Float> && std::same_as<To, Int>)
                {
                    if (std::isnan(value)) { throw std::invalid_argument("cannot convert float NaN to int"); }
                    if (!truncates_to_int(value))
                    {
                        throw std::overflow_error("float is outside the 64-bit int range");
                    }
                }
                return static_cast<To>(value);
            }
        }

        /** Retype a value only where its runtime structure proves the target.

            Homogeneous Python tuples enter Any as VariadicTuple[T], because
            schema-free conversion cannot know whether their positions have
            distinct meanings. A later fixed-tuple downcast supplies that
            missing contract. Rebuild it after checking arity and every child;
            recurse so tuple[tuple[T, T], ...] is handled without enabling
            unrelated value conversions. */
        [[nodiscard]] inline std::optional<Value> checked_narrow_value(
            const ValueView &source, const ValueTypeMetaData *target)
        {
            if (!source.valid() || target == nullptr) { return std::nullopt; }
            if (TypeRegistry::instance().value_is_a(source.schema(), target))
            {
                return Value{source};
            }

            const auto *source_schema = source.schema();
            if (source_schema == nullptr ||
                source_schema->try_value_kind() != ValueTypeKind::List ||
                !source_schema->has(ValueTypeFlags::VariadicTuple))
            {
                return std::nullopt;
            }
            const ListView values = source.as_list();
            const auto target_kind = target->try_value_kind();
            if (target_kind == ValueTypeKind::Tuple)
            {
                if (values.size() != target->field_count) { return std::nullopt; }
                BundleBuilder builder{ValuePlanFactory::instance().type_for(target)};
                for (std::size_t index = 0; index < values.size(); ++index)
                {
                    auto narrowed = checked_narrow_value(
                        values.at(index), target->fields[index].type);
                    if (!narrowed.has_value()) { return std::nullopt; }
                    builder.set(index, std::move(*narrowed));
                }
                return builder.build();
            }
            if (target_kind == ValueTypeKind::List &&
                target->has(ValueTypeFlags::VariadicTuple) &&
                target->element_type != nullptr)
            {
                ListBuilder builder{
                    ValuePlanFactory::instance().type_for(target->element_type),
                    *target};
                for (const ValueView &value : values)
                {
                    auto narrowed = checked_narrow_value(value, target->element_type);
                    if (!narrowed.has_value()) { return std::nullopt; }
                    builder.push_back(std::move(*narrowed));
                }
                return builder.build();
            }
            return std::nullopt;
        }
    }

    namespace convert_detail
    {
        /** downcast_'s last-seen concrete leaf + verdict. Admissibility of a
            leaf against the wiring-fixed derived target is immutable, so the
            registry hierarchy walk runs on leaf CHANGES only; the steady
            state is a pointer compare (lock-free per-tick ruling). */
        struct BundleLeafCheckState
        {
            const ValueTypeMetaData *leaf{nullptr};
            bool                     admissible{false};
        };
    }  // namespace convert_detail
}  // namespace hgraph::stdlib

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<stdlib::convert_detail::BundleLeafCheckState>
    {
        static constexpr std::string_view value{"stdlib.bundle_leaf_check_state"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    /**
     * Implementations + registration for the conversion / utility operators. The abstract
     * markers are in ``<hgraph/lib/std/operators/conversion.h>``; this file provides the
     * concrete overloads and ``register_conversion_operators`` to register them. Only the
     * additive-zero source (``zero_``) and the constant source (``const_``) are implemented
     * so far.
     */

    /**
     * Shared output-type resolution for the ``const_`` overloads. The value type is a
     * ``ScalarVar`` inferred from the configured value; without an explicit output schema the
     * output resolves to ``TS<T>``, and with one the configured value's schema must match
     * that output's value schema.
     */
    inline void const_resolve_output(ResolutionMap &resolution)
    {
        const auto *value_schema  = resolution.scalar("T");
        const auto *output_schema = resolution.find_ts("S");
        if (output_schema == nullptr)
        {
            resolution.bind_ts("S", TypeRegistry::instance().ts(value_schema));
            return;
        }
        // The configured value may be the output's current-value shape OR its
        // canonical DELTA shape (partial initialisation - python's const of
        // a partial dict over a TSL/TSD); out.apply handles both.
        if (value_schema == nullptr ||
            (!current_value_schema_compatible(*output_schema, *value_schema) &&
             value_schema != output_schema->delta_value_schema))
        {
            throw std::logic_error("const: configured value schema does not match the resolved output value schema");
        }
    }

    /** Apply a configured const value: the current-value shape copies in
        whole; the canonical DELTA shape (partial initialisation) applies as
        the initial tick. */
    inline void const_apply(const ValueView &value, const TSOutputView &out)
    {
        const auto *schema = out.schema();
        if (schema != nullptr && value.schema() == schema->delta_value_schema &&
            schema->delta_value_schema != schema->value_schema)
        {
            apply_delta(out, value);
            return;
        }
        apply_current_value(out, value);
    }

    /**
     * ``const_`` implementation — ``const(value)``: a single generic source that ticks the
     * configured ``value`` once at the start cycle (declared via ``schedule_on_start``).
     */
    struct const_source
    {
        static constexpr auto name              = "const";
        static constexpr bool schedule_on_start = true;

        // The owned output is the complete state of this one-shot source.
        // The coordinator restores it and clears the historical start schedule.
        // Delayed constants retain their separate, unsupported scheduler policy.
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{
                .supported = true,
                .signature_impl = +[](const NodeBuilder &builder) {
                    manifest::CanonicalWriter writer;
                    writer.varint(1);
                    manifest::encode_manifest_scalar(writer, builder.scalars().view());
                    const auto &bytes = writer.bytes();
                    return std::string{reinterpret_cast<const char *>(bytes.data()), bytes.size()};
                },
            };
            return ops;
        }

        static void resolve_default_types(ResolutionMap &resolution) { const_resolve_output(resolution); }

        // ``tp`` is the 0.5 signature's type argument at position 1
        // (``const(value, tp=AUTO_RESOLVE, delay=MIN_TD)``): supplied, it
        // binds ``S`` before the resolver runs; omitted, it materialises from
        // ``S`` after it (RFC 0033).
        static void eval(Scalar<"value", ScalarVar<"T">> value, TypeArg<"tp", TsVar<"S">, AutoResolve>,
                         Out<TsVar<"S">> out)
        {
            const_apply(value.value(), out);  // erased copy of the configured value
        }
    };

    /**
     * ``const_`` implementation — ``const(value, delay)``: as ``const_source`` but the single
     * tick is delayed to ``start_time + delay``. The ``delay`` drives the one-shot schedule in
     * ``start``; ``eval`` applies the value (matching Python's ``yield start_time + delay, value``).
     */
    struct const_delayed
    {
        static constexpr auto name = "const";

        static void resolve_default_types(ResolutionMap &resolution) { const_resolve_output(resolution); }

        // ``delay`` defaults like the 0.5 signature (``delay=MIN_TD``): a
        // parameter after the defaulted ``tp`` must itself be defaultable.
        // ``const(value)`` still selects ``const_source`` (fewer defaults).
        static auto defaults() { return std::tuple{arg<"delay">(MIN_TD)}; }

        static void start(Scalar<"delay", TimeDelta> delay, SingleShotScheduler sched)
        {
            sched.schedule(delay.value());   // now + delay (now == start_time during start)
        }

        static void eval(Scalar<"value", ScalarVar<"T">> value, TypeArg<"tp", TsVar<"S">, AutoResolve>,
                         Scalar<"delay", TimeDelta> delay, Out<TsVar<"S">> out)
        {
            static_cast<void>(delay);   // delay drives the start schedule; eval just applies the value
            const_apply(value.value(), out);
        }
    };

    /**
     * ``zero_`` implementations — op-aware zero sources, mirroring Python
     * ``_impl/_operators/_zero.py``: the zero value depends on both the output
     * type and the operation (``add_``/``sum_`` -> identity of addition,
     * ``mul_`` -> identity of multiplication, ``min_``/``max_`` -> the
     * saturating bound). An unmapped operation is a wiring-time error, like
     * Python's ``KeyError``.
     */
    struct zero_int
    {
        static constexpr auto name = "zero_int";

        static Port<TS<Int>> compose(Wiring &w, TypeArg<"tp", TS<Int>, AutoResolve>, Scalar<"op", WiredFn> op)
        {
            const WiredFn &f = op.value();
            Int            value{};
            if (f == fn<add_>() || f == fn<sum_>()) { value = Int{0}; }
            else if (f == fn<min_>()) { value = std::numeric_limits<Int>::max(); }
            else if (f == fn<max_>()) { value = std::numeric_limits<Int>::lowest(); }
            else if (f == fn<mul_>()) { value = Int{1}; }
            else { throw std::invalid_argument("zero: no TS<Int> zero value registered for the supplied operation"); }
            return wire<const_, TS<Int>>(w, value);
        }
    };

    struct zero_float
    {
        static constexpr auto name = "zero_float";

        static Port<TS<Float>> compose(Wiring &w, TypeArg<"tp", TS<Float>, AutoResolve>, Scalar<"op", WiredFn> op)
        {
            const WiredFn &f = op.value();
            Float          value{};
            if (f == fn<add_>() || f == fn<sum_>()) { value = Float{0}; }
            else if (f == fn<min_>()) { value = std::numeric_limits<Float>::infinity(); }
            else if (f == fn<max_>()) { value = -std::numeric_limits<Float>::infinity(); }
            else if (f == fn<mul_>()) { value = Float{1}; }
            else
            {
                throw std::invalid_argument("zero: no TS<Float> zero value registered for the supplied operation");
            }
            return wire<const_, TS<Float>>(w, value);
        }
    };

    struct zero_str
    {
        static constexpr auto name = "zero_str";

        static Port<TS<Str>> compose(Wiring &w, TypeArg<"tp", TS<Str>, AutoResolve>, Scalar<"op", WiredFn> op)
        {
            const WiredFn &f = op.value();
            if (f == fn<add_>() || f == fn<sum_>() || f == fn<mul_>())
            {
                return wire<const_, TS<Str>>(w, Str{});
            }
            throw std::invalid_argument("zero: no TS<Str> zero value registered for the supplied operation");
        }
    };

    /** A TSD identity is the correctly typed, permanently invalid source. */
    struct zero_tsd
    {
        static constexpr auto name = "zero_tsd";

        static void eval(TypeArg<"tp", TSD<ScalarVar<"K">, TsVar<"V">>, AutoResolve>, Scalar<"op", WiredFn> op,
                         Out<TSD<ScalarVar<"K">, TsVar<"V">>> out)
        {
            static_cast<void>(op);
            static_cast<void>(out);
        }
    };

    /** Preserve the active-reference/value split of Python hgraph's
        ``default_impl``. The REF input observes endpoint rebinds while the
        dereferenced value input may remain passive after becoming valid. */
    struct default_impl
    {
        static constexpr auto name = "default";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (const auto *source = time_series_schema_at(context, 0); source != nullptr)
            {
                resolution.bind_ts("__out__", source);
            }
        }

        static WiringPortRef compose(Wiring &w, NamedPort<"ts", TsVar<"S">> ts,
                                     NamedPort<"default_value", TsVar<"S">> default_value)
        {
            return wire_default_sources(w, ts.erased(), default_value.erased());
        }
    };

    /** convert(ts, to=SAME) - identical schemas return the port itself, so
        its ticks and delta are the source's own (as Python's does). */
    struct convert_identity_impl
    {
        static constexpr auto name = "convert_identity";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            return out != nullptr &&
                   time_series_schema_at(context, 0) == out;
        }

        static WiringPortRef compose(Wiring &, NamedPort<"ts", TsVar<"S">> ts) { return ts.erased(); }
    };

    /** Convert a concrete nominal value to one of its registered base types.

        The output's graph-scoped realization owns the closed-union storage;
        copying the concrete input value selects the corresponding leaf. */
    struct convert_bundle_upcast_impl
    {
        static constexpr auto name = "convert_bundle_upcast";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *input = time_series_schema_at(context, 0);
            const auto *in = ts_value_schema_at(context, 0);
            if (out == nullptr || out->kind != TSTypeKind::TS || input == nullptr || input->kind != TSTypeKind::TS)
            {
                return false;
            }
            // How either side is stored is not part of its type: a derived
            // value held behind ``Owned`` or ``Shared`` is upcast as well.
            const auto *derived = value_schema_without_storage(in);
            const auto *base    = value_schema_without_storage(out->value_schema);
            return derived != nullptr && base != nullptr && derived != base &&
                   TypeRegistry::instance().value_is_a(derived, base);
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.copy_value_from(ts.base().value()));
        }
    };

    /** RFC 0050: a ``TS[T]`` as a ``TS[Optional[T]]``. Each tick is
        published as a value that holds it; the output is never unset. This
        explicit conversion materializes a nullable output; ordinary binding
        uses a borrowed view instead. */
    struct convert_to_optional_impl
    {
        static constexpr auto name = "convert_to_optional";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *input = time_series_schema_at(context, 0);
            const auto *in = ts_value_schema_at(context, 0);
            return out != nullptr && out->kind == TSTypeKind::TS &&
                   input != nullptr && input->kind == TSTypeKind::TS &&
                   in != nullptr && out->value_schema != nullptr &&
                   out->value_schema->is_optional() && !in->is_optional() &&
                   out->value_schema->element_type == in;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            // In place where the output's storage is the value's own, as
            // ``Out<TS<Optional<T>>>::set`` writes.
            if (auto destination = mutation.mutable_value(); destination.valid())
            {
                destination.as_mutable_optional().emplace(ts.base().value());
                mutation.mark_modified();
                return;
            }
            Value held{mutation.value().binding()};
            held.view().as_optional().begin_mutation().emplace(ts.base().value());
            static_cast<void>(mutation.move_value_from(std::move(held)));
        }
    };

    /** Lift a keyed stream whose values use a concrete nominal schema into
        the corresponding keyed stream of a registered base schema. */
    struct convert_tsd_nominal_upcast_impl
    {
        static constexpr auto name = "convert_tsd_nominal_upcast";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = time_series_schema_as<AnyTSD>(output_schema(resolution));
            const auto *in = time_series_schema_at_as<AnyTSD>(context, 0);
            if (out == nullptr || in == nullptr ||
                value_schema_without_storage(out->key_type()) != value_schema_without_storage(in->key_type()))
                return false;

            const auto *out_element = time_series_schema_as<AnyTS>(out->element_ts());
            const auto *in_element = time_series_schema_as<AnyTS>(in->element_ts());
            return out_element != nullptr && in_element != nullptr &&
                   out_element->value_schema != nullptr && in_element->value_schema != nullptr &&
                   !time_series_schema_equivalent(out_element, in_element) &&
                   TypeRegistry::instance().value_is_a(
                       value_schema_without_storage(in_element->value_schema),
                       value_schema_without_storage(out_element->value_schema));
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const TSDInputView input{ts.base().borrowed_ref()};
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto output = erased.as_dict();
            auto mutation = output.begin_mutation(erased.evaluation_time());

            for (const ValueView &key : input.removed_keys())
            {
                static_cast<void>(mutation.erase(key));
            }
            // TS-19 membership is independent of the child's publication.
            for (const auto key : input.added_keys()) { static_cast<void>(mutation.at(key)); }
            if (input.structure_modified())
            {
                const auto data = input.data_view();
                for (const auto key : data.removed_keys())
                {
                    if (input.contains(key))
                    {
                        static_cast<void>(mutation.at(key).begin_mutation(erased.evaluation_time()).invalidate());
                    }
                }
            }
            for (const auto [key, child] : input.modified_items())
            {
                if (child.valid()) { mutation.set(key, child.value()); }
                else { static_cast<void>(mutation.at(key).begin_mutation(erased.evaluation_time()).invalidate()); }
            }
            if (!erased.valid() || (input.modified() && !erased.modified())) { mutation.touch(); }
        }
    };

    /** Narrow an Any-storage opaque value to a registered derived annotation.

        Both schemas use the same Python-owned Any representation, so the
        conversion preserves the retained object while restoring the narrower
        nominal wiring contract. */
    struct convert_opaque_downcast_impl
    {
        static constexpr auto name = "convert_opaque_downcast";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *input = time_series_schema_at(context, 0);
            const auto *in = ts_value_schema_at(context, 0);
            return out != nullptr && out->kind == TSTypeKind::TS &&
                   input != nullptr && input->kind == TSTypeKind::TS &&
                   input != out &&
                   in != nullptr && in->is_opaque_python() &&
                   out->value_schema != nullptr && out->value_schema->is_opaque_python() &&
                   TypeRegistry::instance().value_is_a(out->value_schema, in);
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.copy_value_from(ts.base().value()));
        }
    };

    /** Materialize the active leaf of a closed Bundle union as a derived TS.

        Dispatch selects the branch from the same active type before this node
        runs. The check remains here so ``downcast_`` is also safe when wired
        directly: a mismatched runtime leaf fails instead of interpreting the
        base union's storage as the requested derived Bundle. The target may be
        a sibling of the input type where some registered Bundle is both
        (hgraph#2367). */
    struct downcast_bundle_impl
    {
        static constexpr auto name = "downcast_bundle";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            return converts(resolution, context, &TypeRegistry::bundles_share_leaf);
        }

        /** Whether both ends are named Bundles and ``related`` holds for them. */
        static bool converts(const ResolutionMap &resolution, OperatorCallContext context,
                             bool (TypeRegistry::*related)(const ValueTypeMetaData *, const ValueTypeMetaData *) const)
        {
            const auto *out = output_schema(resolution);
            const auto *in = value_schema_without_storage(ts_value_schema_at(context, 0));
            const auto *target = out != nullptr
                                     ? value_schema_without_storage(out->value_schema)
                                     : nullptr;
            return out != nullptr && output_matches<AnyTS>(resolution) && in != nullptr &&
                   target != nullptr && in->is_named_bundle() && target->is_named_bundle() &&
                   (TypeRegistry::instance().*related)(target, in);
        }

        static void eval(In<"ts", TsVar<"S">> ts, State<convert_detail::BundleLeafCheckState> cache,
                         Out<TsVar<"__out__">> out)
        {
            const auto &erased   = static_cast<const TSOutputView &>(out);
            auto        concrete = ts.base().value().concrete();
            const auto *leaf     = concrete ? concrete.schema() : nullptr;
            auto        checked  = cache.get();
            if (leaf == nullptr || leaf != checked.leaf)
            {
                // The hierarchy walk (registry mutex + allocations) runs on
                // leaf CHANGES only; the steady state is a pointer compare.
                checked = {.leaf       = leaf,
                           .admissible = leaf != nullptr &&
                                         TypeRegistry::instance().value_is_a(
                                             leaf, erased.schema()->value_schema)};
                cache.set(checked);
            }
            if (!checked.admissible)
            {
                throw std::invalid_argument(
                    "downcast_: active Bundle value does not match the requested derived type");
            }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.copy_value_from(concrete));
        }
    };

    /** Conversion leaves identical schemas to convert_identity. The explicit
        downcast_ operator still accepts a Bundle's own schema. */
    struct convert_bundle_downcast_impl : downcast_bundle_impl
    {
        static constexpr auto name = "convert_bundle_downcast";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            return time_series_schema_at(context, 0) != output_schema(resolution) &&
                   downcast_bundle_impl::converts(resolution, context, &TypeRegistry::value_is_a);
        }
    };

    /** Re-label a reference with the requested target schema without
        inspecting the referenced value. The endpoint is unchanged; callers
        are responsible for selecting a compatible derived target. */
    struct downcast_ref_impl
    {
        static constexpr auto name = "downcast_ref";

        static void eval(In<"ts", REF<TsVar<"S">>, InputValidity::Unchecked> ts,
                         Out<REF<TsVar<"O">>> out)
        {
            const auto *output_schema = static_cast<const TSOutputView &>(out).schema();
            const auto *target_schema = output_schema != nullptr ? output_schema->referenced_ts() : nullptr;
            if (target_schema == nullptr)
            {
                throw std::logic_error("downcast_ref requires a resolved REF output schema");
            }
            out.set(ts.value().with_target_schema_unchecked(target_schema));
        }
    };

    /** Numeric/bool scalar conversions: TYPED kernels selected at node-
        selection time (the typed-kernel rule - no per-tick type branch). */
    template <typename From, typename To>
    struct convert_numeric_impl
    {
        static_assert(!std::same_as<From, To>);
        static constexpr auto name = "convert_numeric";

        // The concrete Out<TS<To>> is gated by the dispatcher's requested-
        // output match; requires_ only checks the INPUT.
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return ts_value_schema_at(context, 0) ==
                   scalar_descriptor<From>::value_meta();
        }

        static void eval(In<"ts", TS<From>> ts, Out<TS<To>> out)
        {
            out.set(conversion_detail::convert_numeric<From, To>(ts.value()));
        }
    };

    namespace parse_detail
    {
        [[nodiscard]] inline std::string_view trimmed(std::string_view text) noexcept
        {
            const auto is_space = [](char c) {
                return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' ||
                       c == '\v';
            };
            while (!text.empty() && is_space(text.front())) { text.remove_prefix(1); }
            while (!text.empty() && is_space(text.back())) { text.remove_suffix(1); }
            return text;
        }

        /** Python allows a single underscore BETWEEN digits and nowhere else.
            Returns false for any other placement, which Python rejects too. */
        [[nodiscard]] inline bool strip_underscores(std::string_view text, std::string &out)
        {
            out.clear();
            out.reserve(text.size());
            bool previous_digit = false;
            for (std::size_t index = 0; index < text.size(); ++index)
            {
                const char c = text[index];
                if (c != '_')
                {
                    out.push_back(c);
                    previous_digit = c >= '0' && c <= '9';
                    continue;
                }
                const bool next_digit =
                    index + 1 < text.size() && text[index + 1] >= '0' && text[index + 1] <= '9';
                if (!previous_digit || !next_digit) { return false; }
                previous_digit = false;
            }
            return true;
        }
    }  // namespace parse_detail

    /** convert[TS[Int]] / convert[TS[Float]] over a TS[Str]: Python's
        ``int()`` and ``float()`` parsing.

        ``cast_(int, ts)`` lowers to ``convert``, and released hgraph spells
        the body ``tp(ts.value)``, so the accepted text is Python's: optional
        surrounding whitespace and sign, underscores only between digits, and
        for a float the ``inf``/``nan`` spellings. Anything else raises, which
        it already did on both sides -- only the PARSING overload was missing
        (parity #818 item 2.5).

        A number too large for the machine word is the one place the two part
        company, and it is the RULED deviation rather than a gap here:
        released hgraph reads ``int("9223372036854775808")`` into a Python
        unbounded integer, and this runtime raises rather than carry Python
        integer semantics into the value layer (issue #810 item 4.7,
        parity_matrix.rst). A float saturates instead, as Python's does. */
    template <typename To>
    struct convert_parse_impl
    {
        static_assert(std::same_as<To, Int> || std::same_as<To, Float>);
        static constexpr auto name =
            std::same_as<To, Int> ? "convert_parse_int" : "convert_parse_float";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return ts_value_schema_at(context, 0) == scalar_descriptor<Str>::value_meta();
        }

        [[nodiscard]] static To parse(std::string_view source)
        {
            const std::string_view text = parse_detail::trimmed(source);
            std::string            body;
            const auto             reject = [&] {
                throw std::invalid_argument(
                    fmt::format("could not convert string to {}: '{}'",
                                std::same_as<To, Int> ? "int" : "float", source));
            };
            if (text.empty() || !parse_detail::strip_underscores(text, body)) { reject(); }

            std::string_view digits{body};
            bool             negative = false;
            if (!digits.empty() && (digits.front() == '+' || digits.front() == '-'))
            {
                negative = digits.front() == '-';
                digits.remove_prefix(1);
            }
            if (digits.empty()) { reject(); }

            if constexpr (std::same_as<To, Float>)
            {
                std::string lowered{digits};
                for (char &c : lowered) { c = static_cast<char>(std::tolower(static_cast<unsigned char>(c))); }
                if (lowered == "inf" || lowered == "infinity")
                {
                    return negative ? -std::numeric_limits<Float>::infinity()
                                    : std::numeric_limits<Float>::infinity();
                }
                if (lowered == "nan") { return std::numeric_limits<Float>::quiet_NaN(); }
                // The remainder must be a plain decimal or exponent form with
                // EVERY character consumed -- which is what rejects Python's
                // "0x10" and a trailing tail. The leading sign and the
                // "inf"/"nan" spellings are handled above.
                if (digits.front() < '0' || digits.front() > '9')
                {
                    if (digits.front() != '.') { reject(); }
                }
                // strtod rather than from_chars: libc++ marks the floating
                // point from_chars unavailable before macOS 26 and the wheel
                // targets 15. It is also the parser that SATURATES the way
                // Python's does -- float("1e400") is inf and float("1e-400")
                // is 0.0, both representable, where from_chars reports a
                // range error and leaves the value unset (review).
                const std::string terminated{digits};
                // strtod takes a hex float and Python's float() does not; the
                // leading-character guard above lets "0x10" through because
                // it starts with a digit.
                if (terminated.find_first_of("xX") != std::string::npos) { reject(); }
                char       *parsed_end = nullptr;
                const Float value      = std::strtod(terminated.c_str(), &parsed_end);
                if (parsed_end != terminated.c_str() + terminated.size()) { reject(); }
                return negative ? -value : value;
            }
            else
            {
                for (const char c : digits)
                {
                    if (c < '0' || c > '9') { reject(); }
                }
                // Parse the SIGNED text, never the magnitude and then negate:
                // the most negative Int has no positive counterpart, so
                // "-9223372036854775808" -- which Python and TS[Int] both
                // hold -- would overflow before the negation (review).
                const std::string signed_digits =
                    negative ? "-" + std::string{digits} : std::string{digits};
                Int        value{};
                const auto result = std::from_chars(
                    signed_digits.data(), signed_digits.data() + signed_digits.size(), value, 10);
                if (result.ec != std::errc{} ||
                    result.ptr != signed_digits.data() + signed_digits.size())
                {
                    reject();
                }
                return value;
            }
        }

        static void eval(In<"ts", TS<Str>> ts, Out<TS<To>> out) { out.set(parse(ts.value())); }
    };

    /** convert[TS[Bool]] over a TS[Str]: Python's ``bool(s)``, which is
        emptiness. Registered beside the numeric parsers because
        ``cast_(bool, ts)`` is the same released spelling and was rejected for
        the same reason -- no overload (parity #818 item 2.5). */
    struct convert_str_to_bool_impl
    {
        static constexpr auto name = "convert_str_to_bool";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return ts_value_schema_at(context, 0) == scalar_descriptor<Str>::value_meta();
        }

        static void eval(In<"ts", TS<Str>> ts, Out<TS<Bool>> out)
        {
            out.set(!ts.value().empty());
        }
    };

    /** UTF-8 text/binary conversions matching Python's str.encode() and
        bytes.decode() defaults. Str storage is already UTF-8, so these
        kernels only change the scalar schema and preserve the byte payload. */
    template <typename From, typename To>
    struct convert_text_bytes_impl
    {
        static_assert((std::same_as<From, Str> && std::same_as<To, Bytes>) ||
                      (std::same_as<From, Bytes> && std::same_as<To, Str>));
        static constexpr auto name = "convert_text_bytes";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return ts_value_schema_at(context, 0) ==
                   scalar_descriptor<From>::value_meta();
        }

        static void eval(In<"ts", TS<From>> ts, Out<TS<To>> out)
        {
            if constexpr (std::same_as<From, Str>) { out.set(Bytes{ts.value()}); }
            else
            {
                if (!conversion_detail::valid_utf8(ts.value().data))
                {
                    throw std::invalid_argument("bytes value is not valid UTF-8");
                }
                out.set(Str{ts.value().data});
            }
        }
    };

    /** Python-style str() conversions (py parity: 0.0 -> "0.0",
        True -> "True", tuples print as "(1, 2)"). */
    template <typename From>
    struct convert_to_str_impl
    {
        static constexpr auto name = "convert_to_str";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return ts_value_schema_at(context, 0) ==
                   scalar_descriptor<From>::value_meta();
        }

        static void eval(In<"ts", TS<From>> ts, Out<TS<Str>> out)
        {
            if constexpr (std::same_as<From, Bool>) { out.set(Str{ts.value() ? "True" : "False"}); }
            else if constexpr (std::same_as<From, Float>)
            {
                const Float value = ts.value();
                std::string text  = fmt::format("{}", value);
                if (text.find('.') == std::string::npos && text.find('e') == std::string::npos &&
                    text.find("inf") == std::string::npos && text.find("nan") == std::string::npos)
                {
                    text += ".0";   // python float repr always shows the point
                }
                out.set(Str{std::move(text)});
            }
            else { out.set(Str{fmt::format("{}", ts.value())}); }
        }
    };

    /** str() of a LIST-valued TS: python TUPLE style - "(1, 2)", "(1,)". */
    struct convert_list_to_str_impl
    {
        static constexpr auto name = "convert_list_to_str";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const auto *in = ts_value_schema_at(context, 0);
            return in != nullptr && in->value_kind() == ValueTypeKind::List;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TS<Str>> out)
        {
            const auto  value = ts.base().value();
            auto        items = value.as_indexed_view();
            std::string text  = "(";
            for (std::size_t index = 0; index < items.size(); ++index)
            {
                if (index != 0) { text += ", "; }
                text += items.at(index).to_string();
            }
            text += items.size() == 1 ? ",)" : ")";
            out.set(Str{std::move(text)});
        }
    };

    /** bool() of a LIST-valued TS: python truthiness (non-empty). */
    struct convert_list_to_bool_impl
    {
        static constexpr auto name = "convert_list_to_bool";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const auto *in = ts_value_schema_at(context, 0);
            return in != nullptr && in->value_kind() == ValueTypeKind::List;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TS<Bool>> out)
        {
            out.set(ts.base().value().as_indexed_view().size() > 0);
        }
    };

    /** date -> datetime (midnight). */
    struct convert_date_to_datetime_impl
    {
        static constexpr auto name = "convert_date_to_datetime";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return ts_value_schema_at(context, 0) ==
                   scalar_descriptor<Date>::value_meta();
        }

        static void eval(In<"ts", TS<Date>> ts, Out<TS<DateTime>> out)
        {
            out.set(DateTime{std::chrono::sys_days{ts.value()}});
        }
    };

    /** datetime -> date: the calendar-date component (the day floor). The
        companion of convert_date_to_datetime. */
    struct convert_datetime_to_date_impl
    {
        static constexpr auto name = "convert_datetime_to_date";

        // Concrete Out<TS<Date>> is gated by the dispatcher's requested-
        // output match; requires_ checks the INPUT only (the dispatch rule).
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return ts_value_schema_at(context, 0) ==
                   scalar_descriptor<DateTime>::value_meta();
        }

        static void eval(In<"ts", TS<DateTime>> ts, Out<TS<Date>> out)
        {
            out.set(date_of(ts.value()));
        }
    };

    /** Box a concrete scalar TS into the native Any value. */
    struct convert_to_any_impl
    {
        static constexpr auto name = "convert_to_any";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            static_cast<void>(resolution);
            const auto *in = time_series_schema_at(context, 0);
            return in != nullptr && in->kind == TSTypeKind::TS &&
                   in->value_schema != TypeRegistry::instance().any();
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TS<AnyValue>> out)
        {
            out.set(ts.base().value());
        }
    };

    /** Convert the concrete value contained by Any using the native runtime
        conversion table. */
    struct convert_from_any_impl
    {
        static constexpr auto name = "convert_from_any";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *in = time_series_schema_at(context, 0);
            const auto *out = ts_value_schema(resolution.find_ts("O"));
            return in != nullptr && in->kind == TSTypeKind::TS &&
                   in->value_schema == TypeRegistry::instance().any() &&
                   out != nullptr && out != TypeRegistry::instance().any();
        }

        static void eval(In<"ts", TS<AnyValue>> ts, Out<TsVar<"O">> out)
        {
            const ValueView inner = ts.contained_value();
            const auto &erased = static_cast<const TSOutputView &>(out);
            Value converted = ValueConversionRegistry::instance().convert(
                inner, erased.schema()->value_schema);
            auto mutation = erased.begin_mutation(erased.evaluation_time());
            if (!mutation.move_value_from(std::move(converted)))
            {
                throw std::logic_error("convert from Any failed to apply the converted value");
            }
        }
    };

    /** Checked narrowing of a runtime-typed Any value.

        Unlike convert_from_any, this does not invoke conversion rules. The
        contained value must already have the requested schema, a registered
        nominal subtype, or a recursively compatible tuple shape, preserving
        downcast_'s type-checking semantics for values exposed as Python
        ``object``. */
    struct downcast_from_any_impl
    {
        static constexpr auto name = "downcast_from_any";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *in = time_series_schema_at(context, 0);
            const auto *out = ts_value_schema(resolution.find_ts("O"));
            return in != nullptr && in->kind == TSTypeKind::TS &&
                   in->value_schema == TypeRegistry::instance().any() &&
                   out != nullptr && out != TypeRegistry::instance().any();
        }

        static void eval(In<"ts", TS<AnyValue>> ts, Out<TsVar<"O">> out)
        {
            const ValueView inner = ts.contained_value();
            const auto &erased = static_cast<const TSOutputView &>(out);
            const auto *target = erased.schema()->value_schema;
            auto narrowed = conversion_detail::checked_narrow_value(inner, target);
            if (!narrowed.has_value())
            {
                throw std::invalid_argument(
                    "downcast_: contained Any value does not match the requested type");
            }
            auto mutation = erased.begin_mutation(erased.evaluation_time());
            if (!mutation.copy_value_from(narrowed->view()))
            {
                throw std::logic_error("downcast from Any failed to copy the contained value");
            }
        }
    };

    /** convert TS[T] -> TS[Set[T]] / TS[tuple[T,...]]: the SINGLETON
        collection value. */
    struct convert_ts_to_collection_impl
    {
        static constexpr auto name = "convert_ts_to_collection";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *in  = ts_value_schema_at(context, 0);
            return collection_element_schema(out) == in && in != nullptr;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            // Resolved once, from the bound output: its portable value type
            // and, off that compact type's plan, the element binding.
            bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            const auto &erased   = static_cast<const TSOutputView &>(out);
            const auto *meta     = erased.schema()->value_schema;
            const auto  value    = ts.base().value();
            const auto  resolved = bindings.get();
            Value       result;
            if (meta->value_kind() == ValueTypeKind::Set)
            {
                SetBuilder builder{resolved.primary};
                static_cast<void>(builder.insert(value));
                SetStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            else
            {
                ListBuilder builder{resolved.primary, *meta};
                builder.push_back(value);
                ListStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(result)));
        }
    };

    /** convert between COLLECTION-VALUED TS: tuple <-> set (same element). */
    struct convert_collection_to_collection_impl
    {
        static constexpr auto name = "convert_collection_to_collection";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out         = output_ts_value_schema(resolution);
            const auto *in          = ts_value_schema_at(context, 0);
            const auto *out_element = collection_element_schema(out);
            const auto *in_element  = collection_element_schema(in);
            if (in_element == nullptr) { in_element = tuple_element_schema(in); }
            return out != nullptr && in != nullptr && out != in &&
                   out_element != nullptr && out_element == in_element;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            const auto &erased   = static_cast<const TSOutputView &>(out);
            const auto *meta     = erased.schema()->value_schema;
            const auto  value    = ts.base().value();
            auto        items    = value.as_indexed_view();
            const auto  resolved = bindings.get();
            Value       result;
            if (meta->value_kind() == ValueTypeKind::Set)
            {
                SetBuilder builder{resolved.primary};
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    static_cast<void>(builder.insert(items.at(index)));
                }
                SetStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            else
            {
                ListBuilder builder{resolved.primary, *meta};
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    push_back_or_unset(builder, items.at(index));
                }
                ListStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(result)));
        }
    };

    /** ``convert[TS[tuple[T, ...]]](series)`` copies one Arrow column into
        the native compact variadic-tuple storage. Arrow nulls remain unset
        tuple elements and therefore bridge back to Python as ``None``. */
    struct convert_series_to_tuple_impl
    {
        static constexpr auto name = "convert_series_to_tuple";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *in  = ts_value_schema_at(context, 0);
            return out != nullptr && in != nullptr &&
                   out->has(ValueTypeFlags::VariadicTuple) &&
                   TypeRegistry::instance().is_series(in) &&
                   out->element_type != nullptr && out->element_type == in->element_type;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            // Element binding in primary, the output's list type in secondary
            // (this kernel's convention); both read off the bound output.
            const auto resolved = resolve_list_bindings(static_cast<const TSOutputView &>(out));
            bindings.set(ResolvedBindings{.primary = resolved.primary, .secondary = resolved.result});
        }

        static void eval(In<"ts", TS<ScalarVar<"S">>> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            const auto &erased       = static_cast<const TSOutputView &>(out);
            const auto *output_meta  = erased.schema()->value_schema;
            const auto *element_meta = output_meta->element_type;
            const auto  resolved     = bindings.get();
            const auto  series_value = ts.base().value();
            const auto &series       = series_value.checked_as<Series>();

            ListBuilder builder{resolved.primary, *output_meta};
            if (series.has_value())
            {
                for (std::int64_t index = 0; index < series.array->length(); ++index)
                {
                    Value value = array_cell(*series.array, element_meta, index);
                    if (value.has_value()) { builder.push_back(value.view()); }
                    else { builder.push_back_unset(); }
                }
            }

            ListStorage storage = builder.build_storage();
            Value result{resolved.secondary, &storage};
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(result)));
        }
    };

    /** convert TSS[T] -> TS[Set[T]] / TS[tuple[T,...]]: the full membership
        as a scalar collection each tick. */
    struct convert_tss_to_collection_impl
    {
        static constexpr auto name = "convert_tss_to_collection";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out_element = collection_element_schema(output_ts_value_schema(resolution));
            const auto *in          = time_series_schema_at_as<AnyTSS>(context, 0);
            return out_element != nullptr &&
                   in != nullptr &&
                   out_element == in->value_schema->element_type;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            const auto  &erased   = static_cast<const TSOutputView &>(out);
            const auto  *meta     = erased.schema()->value_schema;
            TSSInputView set_input{ts.base().borrowed_ref()};
            auto         set      = set_input.data_view();
            const auto   resolved = bindings.get();
            Value        result;
            if (meta->value_kind() == ValueTypeKind::Set)
            {
                SetBuilder builder{resolved.primary};
                for (const ValueView &element : set.values())
                {
                    static_cast<void>(builder.insert(element));
                }
                SetStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            else
            {
                ListBuilder builder{resolved.primary, *meta};
                for (const ValueView &element : set.values()) { builder.push_back(element); }
                ListStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(result)));
        }
    };

    inline void reconcile_collection_to_tss(const ValueView &value,
                                            TSSDataMutationView &mutation)
    {
        auto items = value.as_indexed_view();

        // Asked once per existing element, so the desired elements are a set.
        const IndexedValueKeySet desired{items};
        std::vector<Value> stale;
        const auto mutation_view = mutation.view();
        for (const ValueView &element : mutation_view.values())
        {
            if (!desired.contains(element)) { stale.emplace_back(element); }
        }
        for (const Value &element : stale) { static_cast<void>(mutation.remove(element.view())); }
        for (std::size_t index = 0; index < items.size(); ++index)
        {
            static_cast<void>(mutation.add(items.at(index)));
        }
    }

    /** convert TS[Set[T]] / TS[tuple[T,...]] -> TSS[T]: desired-membership
        writes (adds + removals fall out of the diff). */
    struct convert_collection_to_tss_impl
    {
        static constexpr auto name = "convert_collection_to_tss";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = ts_value_schema_at(context, 0);
            return output_matches<AnyTSS>(resolution) &&
                   collection_element_schema(in) == out->value_schema->element_type;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        set     = erased.as_set();
            auto        mutation = set.begin_mutation(erased.evaluation_time());
            reconcile_collection_to_tss(ts.base().value(), mutation);
            if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
        }
    };

    /** Typed tuple conversion whose shared element variable allows the
        requested TSS output to select a base type and normal input adaptation
        to upcast a narrower tuple before evaluation. */
    struct convert_tuple_to_tss_impl
    {
        static constexpr auto name = "convert_tuple_to_tss";

        static void eval(In<"ts", TS<HomogeneousTuple<ScalarVar<"K">>>> ts,
                         Out<TSS<ScalarVar<"K">>> out)
        {
            auto mutation = out.begin_mutation(out.evaluation_time());
            reconcile_collection_to_tss(ts.base().value(), mutation);
            if (!out.valid()) { mutation.touch(); }  // an empty first value is still a value
        }
    };

    /** convert TSD[K, TS[V]] -> TS[Mapping[K, V]]: the full dictionary as a
        scalar map each tick. */
    struct convert_tsd_to_map_impl
    {
        static constexpr auto name = "convert_tsd_to_map";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *in  = time_series_schema_at_as<AnyTSD>(context, 0);
            if (out == nullptr ||
                in == nullptr ||
                out->value_kind() != ValueTypeKind::Map)
            {
                return false;
            }
            const auto *element = time_series_schema_as<AnyTS>(in->element_ts());
            return element != nullptr &&
                   out->key_type == in->key_type() && out->element_type == element->value_schema;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            const auto  &erased = static_cast<const TSOutputView &>(out);
            const TSDInputView dict{ts.base().borrowed_ref()};
            const auto  resolved = bindings.get();
            MapBuilder  builder{resolved.primary, resolved.secondary};
            for (auto &&[key, child] : dict.items())
            {
                if (!child.valid()) { continue; }
                builder.set_item(key, child.value());
            }
            MapStorage map_storage = builder.build_storage();
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(Value{resolved.result, &map_storage}));
        }
    };

    /** convert TS[Mapping[K, V]] -> TSD[K, TS[V]]: desired-map writes. */
    struct convert_map_to_tsd_impl
    {
        static constexpr auto name = "convert_map_to_tsd";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = ts_value_schema_at(context, 0);
            if (!output_matches<AnyTSD>(resolution) ||
                in == nullptr || in->value_kind() != ValueTypeKind::Map)
            {
                return false;
            }
            const auto *element = time_series_schema_as<AnyTS>(out->element_ts());
            return element != nullptr &&
                   out->key_type() == in->key_type && element->value_schema == in->element_type;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto        dict   = erased.as_dict();
            auto        mutation = dict.begin_mutation(erased.evaluation_time());
            const auto  value  = ts.base().value();
            auto        map    = value.as_map();

            // Erase keys no longer present, then write every desired entry
            // (equal values dedup before the write - READ-side compare, the
            // flip_keys lesson).
            std::vector<Value> stale;
            const auto mutation_view = mutation.view();
            for (const ValueView &key : mutation_view.keys())
            {
                if (!map.contains(key)) { stale.emplace_back(key); }
            }
            for (const Value &key : stale) { static_cast<void>(mutation.erase(key.view())); }
            for (const auto [key, entry_value] : map)
            {
                auto element = mutation.at(key);
                if (element.has_current_value() && element.value().equals(entry_value)) { continue; }
                auto element_mutation = element.begin_mutation(erased.evaluation_time());
                static_cast<void>(element_mutation.copy_value_from(entry_value));
            }
            if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
        }
    };

    /** convert TS[T] -> TSS[T]: the tick value becomes the SINGLETON set
        (write-desired semantics produce add-new/remove-old deltas). */
    struct convert_ts_to_tss_impl
    {
        static constexpr auto name = "convert_ts_to_tss";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = time_series_schema_at_as<AnyTS>(context, 0);
            return output_matches<AnyTSS>(resolution) &&
                   in != nullptr &&
                   out->value_schema->element_type == in->value_schema;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto        set    = erased.as_set();
            auto        mutation = set.begin_mutation(erased.evaluation_time());
            const auto  value  = ts.base().value();
            // Desired = {value}: remove everything else, insert the value.
            std::vector<Value> stale;
            const auto mutation_view = mutation.view();
            for (const ValueView &element : mutation_view.values())
            {
                if (!element.equals(value)) { stale.emplace_back(element); }
            }
            for (const Value &element : stale) { static_cast<void>(mutation.remove(element.view())); }
            static_cast<void>(mutation.add(value));
        }
    };

    /** convert[TSD](keys, value): the desired dictionary {current keys ->
        current value}; previous keys drop out. Keys may arrive as a scalar
        TS[K], a set-valued TS[Set[K]], or a TSS[K] membership. */
    struct convert_kv_to_tsd_impl
    {
        static constexpr auto name = "convert_kv_to_tsd";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            if (!output_matches<AnyTSD>(resolution)) { return false; }
            // Upstream declares the value as REF[TIME_SERIES_TYPE] and the
            // output as TSD[K, REF[TIME_SERIES_TYPE]], so ANY time series may
            // be the entry -- a nested TSD included (parity #818 item 2.7).
            // Requiring an AnyTS element rejected everything but a leaf, and
            // the fuzzer that found it had to route around through map_.
            const auto *value_ts = time_series_schema_at(context, 1);
            if (value_ts == nullptr || out->element_ts() != value_ts) { return false; }
            const auto *keys = time_series_schema_at(context, 0);
            if (keys == nullptr) { return false; }
            if (const auto *key_set = time_series_schema_as<AnyTSS>(keys))
            {
                return key_set->value_schema->element_type == out->key_type();
            }
            const auto *key_ts = time_series_schema_as<AnyTS>(keys);
            if (key_ts == nullptr) { return false; }
            const auto *key_value = key_ts->value_schema;
            if (key_value->value_kind() == ValueTypeKind::Set) { return key_value->element_type == out->key_type(); }
            return key_value == out->key_type();
        }

        static void eval(In<"key", TsVar<"K">> key,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         Out<TsVar<"__out__">> out)
        {
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        dict    = erased.as_dict();
            std::vector<Value> desired;
            {
                auto mutation = dict.begin_mutation(erased.evaluation_time());

                // The desired key set for THIS cycle.
                const auto *key_schema = key.base().schema();
                if (key_schema->kind == TSTypeKind::TSS)
                {
                    const TSSInputView set_input{key.base().borrowed_ref()};
                    auto data = set_input.data_view();
                    for (const ValueView &element : data.values()) { desired.emplace_back(element); }
                }
                else
                {
                    const auto value = key.base().value();
                    if (value.schema()->value_kind() == ValueTypeKind::Set)
                    {
                        auto items = value.as_indexed_view();
                        for (std::size_t index = 0; index < items.size(); ++index)
                        {
                            desired.emplace_back(items.at(index));
                        }
                    }
                    else { desired.emplace_back(value); }
                }

                // Asked once per existing key; ``desired`` is complete, so its
                // keys can be borrowed. Searching it per key was quadratic.
                BorrowedValueSet wanted;
                wanted.reserve(desired.size());
                for (const Value &want : desired) { wanted.insert(&want); }
                std::vector<Value> stale;
                const auto mutation_view = mutation.view();
                for (const ValueView &existing : mutation_view.keys())
                {
                    if (!wanted.contains(existing)) { stale.emplace_back(existing); }
                }
                for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }

                // The dictionary's STRUCTURE follows the KEYS: a key appears as soon
                // as the key input says so, and its entry fills in when the value
                // arrives. That is why ``ts`` is unchecked -- upstream reaches the
                // same behaviour by taking the value as a ``REF``, which is valid
                // before the output it references has ever ticked, so the node runs
                // on a key tick alone. Requiring the value valid instead made the
                // key set wait for a value it does not describe, and the whole
                // dictionary stayed invalid (parity #852 and siblings). So the
                // structure is settled here, before any entry is written.
                for (const Value &want : desired) { static_cast<void>(mutation.at(want.view())); }
            }
            if (!ts.base().valid()) { return; }

            // Upstream keeps a REF to ``ts`` in every entry, so an entry ticks
            // exactly when the referenced output does -- a re-send of the value
            // it already holds included (parity #909 and siblings), and it
            // reads ``ts``'s time-series state, not a value-layer copy of it.
            // A value copy cannot say that a child is invalid, so a nested
            // dictionary entry published a default ``0`` for a child that had
            // never ticked (parity #963-#965). Each entry therefore reconciles
            // with ``ts`` through the representation's current-state ops, with
            // exact membership and child validity: in full when the entry has
            // nothing yet, incrementally -- forwarding every change, equal or
            // not (runtime spec OP-4) -- when ``ts`` ticked. A key change while
            // ``ts`` stood still leaves the existing entries alone.
            // Reconciling copies structure without publishing it, so an entry
            // whose new state is only membership -- keys whose children have not
            // ticked -- is then published explicitly: the entry ticks whenever
            // it is filled or ``ts`` ticks, as a reference to ``ts`` would.
            const bool ts_ticked = ts.modified();
            for (const Value &want : desired)
            {
                TSOutputView entry = dict.at(want.view());
                if (!entry.data_view().has_current_value())
                {
                    reconcile_current_state(entry, ts.base(),
                                            TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, true, true});
                }
                else if (ts_ticked)
                {
                    reconcile_current_state(entry, ts.base(),
                                            TSCurrentReconcileOptions{TSCurrentReconcileScope::Incremental, true, true});
                }
                else { continue; }
                if (!entry.modified())
                {
                    entry.data_view().begin_mutation(erased.evaluation_time()).mark_modified();
                }
            }
        }
    };

    // ----- combine over date/time scalars ---------------------------------

    /** combine[TS[date]](year=, month=, day=). Raises when there is no such date. */
    struct combine_date_impl
    {
        static constexpr auto name = "combine_date";

        static void eval(In<"year", TS<Int>> year, In<"month", TS<Int>> month, In<"day", TS<Int>> day,
                         Out<TS<Date>> out)
        {
            const std::optional<Date> date = date_from_fields(year.value(), month.value(), day.value());
            if (!date)
            {
                throw std::invalid_argument(fmt::format("combine: year {}, month {}, day {} is not a date",
                                                        year.value(), month.value(), day.value()));
            }
            out.set(*date);
        }
    };

    /** combine[TS[timedelta]](weeks=, days=, ..., microseconds=): every
        component optional (the py bridge fills absent ones with const 0).
        STRICT is the default validity (all supplied inputs valid); the
        lenient variant treats not-yet-valid components as zero. Raises where
        the components, added in the order weeks to microseconds, leave the
        range of 64-bit microseconds (hgraph#2494). */
    template <bool Strict>
    struct combine_timedelta_impl_base
    {
        static constexpr auto name = Strict ? "combine_timedelta" : "combine_timedelta_lenient";
        static constexpr InputValidity validity = Strict ? InputValidity::Valid : InputValidity::Unchecked;

        [[nodiscard]] static Int value_or_zero(const auto &input)
        {
            if constexpr (Strict) { return input.value(); }
            else { return input.valid() ? input.value() : Int{0}; }
        }

        static void compute(const auto &weeks, const auto &days, const auto &hours, const auto &minutes,
                            const auto &seconds, const auto &milliseconds, const auto &microseconds,
                            Out<TS<TimeDelta>> &out)
        {
            TimeDelta  total{};
            const auto add = [&total](TimeDelta unit, Int count) {
                total = checked_add(total, checked_multiply(unit, count));
            };
            add(std::chrono::weeks{1}, value_or_zero(weeks));
            add(std::chrono::days{1}, value_or_zero(days));
            add(std::chrono::hours{1}, value_or_zero(hours));
            add(std::chrono::minutes{1}, value_or_zero(minutes));
            add(std::chrono::seconds{1}, value_or_zero(seconds));
            add(std::chrono::milliseconds{1}, value_or_zero(milliseconds));
            add(std::chrono::microseconds{1}, value_or_zero(microseconds));
            out.set(total);
        }

    };

    template <bool Strict>
    struct combine_timedelta_impl;

    template <>
    struct combine_timedelta_impl<true> : combine_timedelta_impl_base<true>
    {
        using base = combine_timedelta_impl_base<true>;

        static void eval(In<"weeks", TS<Int>, validity> weeks,
                         In<"days", TS<Int>, validity> days,
                         In<"hours", TS<Int>, validity> hours,
                         In<"minutes", TS<Int>, validity> minutes,
                         In<"seconds", TS<Int>, validity> seconds,
                         In<"milliseconds", TS<Int>, validity> milliseconds,
                         In<"microseconds", TS<Int>, validity> microseconds,
                         Out<TS<TimeDelta>> out)
        {
            base::compute(weeks, days, hours, minutes, seconds, milliseconds, microseconds, out);
        }
    };

    template <>
    struct combine_timedelta_impl<false> : combine_timedelta_impl_base<false>
    {
        using base = combine_timedelta_impl_base<false>;

        // The lenient variant carries the __strict__ scalar so dispatch can
        // tell the otherwise-identical signatures apart.
        static void eval(In<"weeks", TS<Int>, validity> weeks,
                         In<"days", TS<Int>, validity> days,
                         In<"hours", TS<Int>, validity> hours,
                         In<"minutes", TS<Int>, validity> minutes,
                         In<"seconds", TS<Int>, validity> seconds,
                         In<"milliseconds", TS<Int>, validity> milliseconds,
                         In<"microseconds", TS<Int>, validity> microseconds,
                         Scalar<"__strict__", Bool>,
                         Out<TS<TimeDelta>> out)
        {
            base::compute(weeks, days, hours, minutes, seconds, milliseconds, microseconds, out);
        }
    };

    /** combine[TS[datetime]](date=, time=). */
    struct combine_datetime_impl
    {
        static constexpr auto name = "combine_datetime";

        static void eval(In<"date", TS<Date>> date, In<"time", TS<Time>> time, Out<TS<DateTime>> out)
        {
            out.set(DateTime{std::chrono::sys_days{date.value()}} +
                    TimeDelta{time.value().microseconds});
        }
    };

    /** convert[TS[Mapping]](k, v): the SINGLETON mapping {k: v}. */
    struct convert_kv_to_map_impl
    {
        static constexpr auto name = "convert_kv_to_map";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *k   = ts_value_schema_at(context, 0);
            const auto *v   = ts_value_schema_at(context, 1);
            return out != nullptr && out->value_kind() == ValueTypeKind::Map && k != nullptr && v != nullptr &&
                   out->key_type == k && out->element_type == v;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"key", TsVar<"K">> key, In<"ts", TsVar<"S">> ts,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            const auto &erased   = static_cast<const TSOutputView &>(out);
            const auto  resolved = bindings.get();
            MapBuilder  builder{resolved.primary, resolved.secondary};
            builder.set_item(key.base().value(), ts.base().value());
            MapStorage map_storage = builder.build_storage();
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(Value{resolved.result, &map_storage}));
        }
    };

    /** convert[TS[tuple[V,...]]](tsl): the VALID children of a fixed TSL as
        an ordered tuple (all-valid gated so a partial TSL stays invalid,
        hgraph parity). */
    template <bool Strict>
    struct convert_tsl_to_tuple_impl_base
    {
        static constexpr auto name = Strict ? "convert_tsl_to_tuple" : "convert_tsl_to_tuple_lenient";
        static constexpr InputValidity validity = Strict ? InputValidity::AllValid : InputValidity::Unchecked;

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out_meta = output_ts_value_schema(resolution);
            const auto *out      = tuple_element_schema(out_meta);
            const auto *in       = fixed_tsl_arg(context, 0);
            if (out == nullptr || in == nullptr) { return false; }
            if (out_meta->value_kind() == ValueTypeKind::Tuple && out_meta->field_count != in->fixed_size())
            {
                return false;
            }
            if (out_meta->value_kind() == ValueTypeKind::List && !out_meta->admits_list_length(in->fixed_size()))
            {
                return false;
            }
            const auto *element = time_series_schema_as<AnyTS>(in->element_ts());
            return element != nullptr && element->value_schema == out;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            // Fixed tuple caches the BUNDLE binding; the variadic tuple
            // caches the element binding + the list type — both read off the
            // bound output.
            const auto &erased = static_cast<const TSOutputView &>(out);
            if (erased.schema()->value_schema->value_kind() == ValueTypeKind::Tuple)
            {
                bindings.set(ResolvedBindings{.primary = output_value_binding(erased)});
            }
            else { bindings.set(resolve_list_bindings(erased)); }
        }

        static void eval_impl(const TSInputView &tsl, const ResolvedBindings &resolved,
                              const TSOutputView &erased)
        {
            const auto *meta = erased.schema()->value_schema;
            if (meta->value_kind() == ValueTypeKind::Tuple)
            {
                // FIXED tuple: per-slot validity survives (lenient holes).
                BundleBuilder builder{resolved.primary};
                for (std::size_t index = 0; index < tsl.schema()->fixed_size(); ++index)
                {
                    auto child = tsl.indexed_child_at(index);
                    if (child.valid()) { builder.set(index, Value{child.value()}); }
                }
                publish(erased, builder.build());
            }
            else
            {
                // Dynamic LIST (variadic tuple): invalid children become
                // HOLES via element validity (unknown-size nullability - the
                // sul-style bitset on the compact list). Strict is all-valid
                // gated, so it never holes.
                ListBuilder builder{resolved.primary, *meta};
                for (std::size_t index = 0; index < tsl.schema()->fixed_size(); ++index)
                {
                    auto child = tsl.indexed_child_at(index);
                    if (child.valid()) { builder.push_back(child.value()); }
                    else { builder.push_back_unset(); }
                }
                ListStorage storage = builder.build_storage();
                publish(erased, Value{resolved.result, &storage});
            }
        }

        static void publish(const TSOutputView &erased, Value &&tuple)
        {
            if (erased.data_view().has_current_value() && erased.value().equals(tuple.view())) { return; }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(tuple)));
        }

    };

    template <bool Strict>
    struct convert_tsl_to_tuple_impl;

    template <>
    struct convert_tsl_to_tuple_impl<true> : convert_tsl_to_tuple_impl_base<true>
    {
        static void eval(In<"ts", TsVar<"S">, validity> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            eval_impl(ts, bindings.get(), static_cast<const TSOutputView &>(out));
        }
    };

    template <>
    struct convert_tsl_to_tuple_impl<false> : convert_tsl_to_tuple_impl_base<false>
    {
        static void eval(In<"ts", TsVar<"S">, validity> ts, Scalar<"__strict__", Bool>,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            eval_impl(ts, bindings.get(), static_cast<const TSOutputView &>(out));
        }
    };

    /** combine[TSS](a, b, ...): a TSS whose membership is the set of the
        CURRENT values of the valid scalar inputs (desired-membership
        reconciliation - adds/removes fall out of the diff). */
    struct combine_tss_scalars_impl
    {
        static constexpr auto name = "combine_tss_scalars";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            if (!output_matches<AnyTSS>(resolution) ||
                context.args.empty())
            {
                return false;
            }
            const auto *element = out->value_schema->element_type;
            for (std::size_t index = 0; index < context.args.size(); ++index)
            {
                const auto *arg = time_series_schema_at_as<AnyTS>(context, index);
                if (arg == nullptr || arg->value_schema != element) { return false; }
            }
            return true;
        }

        static WiringPortRef compose(Wiring &w, VarIn<"ts", TS<ScalarVar<"T">>> ts)
        {
            if (ts.empty()) { throw std::invalid_argument("combine[TSS] requires at least one input"); }
            auto &registry = TypeRegistry::instance();
            std::vector<WiringPortRef> children{ts.begin(), ts.end()};
            WiringPortRef packed =
                WiringPortRef::structural_source(registry.tsl(ts[0].schema, ts.size()), std::move(children));
            std::array<WiringArg, 1> args{};
            args[0].kind = WiringArg::Kind::TimeSeries;
            args[0].port = packed;
            auto result = wire_operator(w, "combine_tss_from_tsl", {args.data(), args.size()}, true);
            return result.output.erased();
        }
    };

    /** The packed-TSL kernel behind combine[TSS]: reconcile the desired
        membership from the valid children each tick. */
    struct combine_tss_from_tsl_impl
    {
        static constexpr auto name = "combine_tss_from_tsl";

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const auto *tsl = fixed_tsl_arg(context, 0);
            if (tsl == nullptr) { return; }
            const auto *element = time_series_schema_as<AnyTS>(tsl->element_ts());
            if (element == nullptr) { return; }
            bind_output(resolution, TypeRegistry::instance().tss(element->value_schema));
        }

        static void eval(In<"ts", TSL<TS<ScalarVar<"T">>, SIZE<"N">>> tsl, Out<TsVar<"__out__">> out)
        {
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        set     = erased.as_set();
            auto        mutation = set.begin_mutation(erased.evaluation_time());

            std::vector<Value> desired;
            for (std::size_t index = 0; index < tsl.size(); ++index)
            {
                auto child = tsl[index];
                if (child.valid()) { desired.emplace_back(child.base().value()); }
            }
            const auto wanted = [&](const ValueView &candidate) {
                for (const Value &d : desired) { if (d.view().equals(candidate)) { return true; } }
                return false;
            };
            std::vector<Value> stale;
            const auto mutation_view = mutation.view();
            for (const ValueView &element : mutation_view.values())
            {
                if (!wanted(element)) { stale.emplace_back(element); }
            }
            for (const Value &element : stale) { static_cast<void>(mutation.remove(element.view())); }
            for (const Value &d : desired) { static_cast<void>(mutation.add(d.view())); }
        }
    };

    /** convert[TSD](tsl): enumerate fixed TSL elements into a desired TSD.
        This is a graph-level adapter over combine_tsd so the dictionary
        reference/value semantics stay in one implementation. */
    struct convert_tsl_to_tsd_impl
    {
        static constexpr auto name = "convert_tsl_to_tsd";

        static auto defaults() { return std::tuple{arg<"__strict__">(Bool{false})}; }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = fixed_tsl_arg(context, 0);
            if (!output_matches<AnyTSD>(resolution) ||
                in == nullptr)
            {
                return false;
            }
            auto &registry = TypeRegistry::instance();
            if (out->key_type() != registry.value_type("int")) { return false; }
            const auto *out_element = time_series_schema_as<AnyTS>(out->element_ts());
            const auto *in_element  = time_series_schema_as<AnyTS>(in->element_ts());
            return out_element != nullptr && out_element == in_element;
        }

        static WiringPortRef compose(Wiring &w, NamedPort<"ts", TsVar<"S">> ts,
                                     Scalar<"__strict__", Bool> strict)
        {
            auto       &registry = TypeRegistry::instance();
            const auto *schema   = time_series_schema_as<AnyTSL>(ts.erased().schema);
            if (schema == nullptr || schema->is_unbounded_tsl())
            {
                throw std::invalid_argument("convert[TSD](tsl) requires a fixed-size TSL input");
            }

            ListBuilder keys{ValuePlanFactory::instance().type_for(registry.value_type("int"))};
            for (std::size_t index = 0; index < schema->fixed_size(); ++index)
            {
                keys.push_back(static_cast<Int>(index));
            }

            std::vector<WiringArg> args;
            args.reserve(schema->fixed_size() + 2);
            WiringArg keys_arg;
            keys_arg.kind         = WiringArg::Kind::Scalar;
            keys_arg.scalar_value = keys.build();
            keys_arg.scalar_meta  = keys_arg.scalar_value.schema();
            args.push_back(std::move(keys_arg));

            for (std::size_t index = 0; index < schema->fixed_size(); ++index)
            {
                WiringArg value_arg;
                value_arg.kind = WiringArg::Kind::TimeSeries;
                value_arg.port = subgraph_wiring_detail::tsl_element_ref(ts.erased(), index, schema->element_ts());
                args.push_back(std::move(value_arg));
            }

            WiringArg strict_arg;
            strict_arg.kind         = WiringArg::Kind::Scalar;
            strict_arg.scalar_value = Value{strict.value()};
            strict_arg.scalar_meta  = strict_arg.scalar_value.schema();
            strict_arg.name         = "__strict__";
            args.push_back(std::move(strict_arg));

            auto result = wire_operator(w, "combine_tsd", {args.data(), args.size()}, true);
            return result.output.erased();
        }
    };

    /** convert[TSD](k_tuple_ts, v_tuple_ts): ZIP two TS[tuple] into a desired
        dictionary each tick (previous keys drop). */
    struct convert_zip_to_tsd_impl
    {
        static constexpr auto name = "convert_zip_to_tsd";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *k   = ts_value_schema_at(context, 0);
            const auto *v   = ts_value_schema_at(context, 1);
            if (!output_matches<AnyTSD>(resolution) ||
                k == nullptr || v == nullptr || k->value_kind() != ValueTypeKind::List ||
                v->value_kind() != ValueTypeKind::List)
            {
                return false;
            }
            const auto *element = time_series_schema_as<AnyTS>(out->element_ts());
            return out->key_type() == k->element_type && element != nullptr &&
                   element->value_schema == v->element_type;
        }

        static void eval(In<"key", TsVar<"K">, InputValidity::Unchecked> key,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts, Out<TsVar<"__out__">> out)
        {
            if (!key.modified() && !ts.modified()) { return; }
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        dict    = erased.as_dict();
            auto        mutation = dict.begin_mutation(erased.evaluation_time());
            auto        keys    = key.valid() ? std::optional{key.base().value().as_indexed_view()} : std::nullopt;
            auto        values  = ts.valid() ? std::optional{ts.base().value().as_indexed_view()} : std::nullopt;
            const std::size_t count = (keys && values) ? std::min(keys->size(), values->size()) : 0;

            // Asked once per existing key, so the wanted keys are a set.
            const std::optional<IndexedValueKeySet> wanted_keys =
                count != 0 ? std::optional<IndexedValueKeySet>{std::in_place, *keys, count} : std::nullopt;
            const auto wanted = [&](const ValueView &candidate) {
                return wanted_keys.has_value() && wanted_keys->contains(candidate);
            };
            std::vector<Value> stale;
            const auto mutation_view = mutation.view();
            for (const ValueView &existing : mutation_view.keys())
            {
                if (!wanted(existing)) { stale.emplace_back(existing); }
            }
            for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
            for (std::size_t index = 0; index < count; ++index)
            {
                auto element = mutation.at(keys->at(index));
                if (element.has_current_value() && element.value().equals(values->at(index))) { continue; }
                auto element_mutation = element.begin_mutation(erased.evaluation_time());
                static_cast<void>(element_mutation.copy_value_from(values->at(index)));
            }
            // An empty first pair is still a value; one side alone is not a pair.
            if (keys && values && !erased.valid()) { mutation.touch(); }
        }
    };

    /** convert[TS[Mapping]](k_tuple, v_tuple): ZIP the paired tuples into a
        mapping value. */
    struct convert_zip_to_map_impl
    {
        static constexpr auto name = "convert_zip_to_map";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *k   = ts_value_schema_at(context, 0);
            const auto *v   = ts_value_schema_at(context, 1);
            return out != nullptr && out->value_kind() == ValueTypeKind::Map && k != nullptr && v != nullptr &&
                   k->value_kind() == ValueTypeKind::List && v->value_kind() == ValueTypeKind::List &&
                   out->key_type == k->element_type && out->element_type == v->element_type;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"key", TsVar<"K">> key, In<"ts", TsVar<"S">> ts,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            const auto &erased   = static_cast<const TSOutputView &>(out);
            auto        keys     = key.base().value().as_indexed_view();
            auto        values   = ts.base().value().as_indexed_view();
            const auto  resolved = bindings.get();
            MapBuilder  builder{resolved.primary, resolved.secondary};
            const std::size_t count = std::min(keys.size(), values.size());
            for (std::size_t index = 0; index < count; ++index)
            {
                builder.set_item(keys.at(index), values.at(index));
            }
            MapStorage map_storage = builder.build_storage();
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(Value{resolved.result, &map_storage}));
        }
    };

    /** convert[TS[Mapping[int, V]]](tsl): {index: element} over the VALID
        elements of a fixed TSL. */
    struct convert_tsl_to_map_impl
    {
        static constexpr auto name = "convert_tsl_to_map";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *in  = fixed_tsl_arg(context, 0);
            if (out == nullptr || out->value_kind() != ValueTypeKind::Map || in == nullptr) { return false; }
            auto       &registry = TypeRegistry::instance();
            const auto *element  = time_series_schema_as<AnyTS>(in->element_ts());
            return out->key_type == registry.value_type("int") && element != nullptr &&
                   element->value_schema == out->element_type;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            const auto  &erased   = static_cast<const TSOutputView &>(out);
            const TSInputView &tsl = ts;
            const auto   resolved = bindings.get();
            MapBuilder   builder{resolved.primary, resolved.secondary};
            for (std::size_t index = 0; index < tsl.schema()->fixed_size(); ++index)
            {
                auto child = tsl.indexed_child_at(index);
                if (!child.valid()) { continue; }
                Value key{static_cast<Int>(index)};
                builder.set_item(key.view(), child.value());
            }
            MapStorage map_storage = builder.build_storage();
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(Value{resolved.result, &map_storage}));
        }
    };

    /** convert[TS[Mapping[str, V]]](tsb): {field name: current value} over the
        VALID fields of a homogeneous bundle. Collection-valued fields are
        supported through their declared current-value schemas. */
    struct convert_tsb_to_map_impl
    {
        static constexpr auto name = "convert_tsb_to_map";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *in  = time_series_schema_at_as<AnyTSB>(context, 0);
            if (out == nullptr || out->value_kind() != ValueTypeKind::Map ||
                in == nullptr ||
                in->field_count() == 0)
            {
                return false;
            }
            auto &registry = TypeRegistry::instance();
            if (out->key_type != registry.value_type("str")) { return false; }
            for (std::size_t index = 0; index < in->field_count(); ++index)
            {
                const auto *field = in->fields()[index].type;
                const auto *value = field != nullptr ? field->value_schema : nullptr;
                if (value == nullptr ||
                    (out->element_type != registry.any() &&
                     value != out->element_type &&
                     !registry.value_is_a(value, out->element_type)))
                {
                    return false;
                }
            }
            return true;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"ts", TsVar<"S">> ts, State<ResolvedBindings> bindings,
                         Out<TsVar<"__out__">> out)
        {
            const auto        &erased   = static_cast<const TSOutputView &>(out);
            const TSInputView &bundle   = ts;
            const auto         resolved = bindings.get();
            MapBuilder         builder{resolved.primary, resolved.secondary};
            for (std::size_t index = 0; index < bundle.schema()->field_count(); ++index)
            {
                auto child = bundle.indexed_child_at(index);
                if (!child.valid()) { continue; }
                Value key{Str{bundle.schema()->fields()[index].name}};
                const ValueView value = child.value();
                if (resolved.secondary.ops_ref().accepts_source(
                        resolved.secondary, value.binding()))
                {
                    builder.set_item(key.view(), value);
                }
                else
                {
                    Value boxed{resolved.secondary};
                    boxed.as_any().begin_mutation().set(value);
                    builder.set_item(key.view(), boxed.view());
                }
            }
            MapStorage map_storage = builder.build_storage();
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(Value{resolved.result, &map_storage}));
        }
    };

    /** collect[TS[Mapping]](k_tuple, v_tuple, reset=...): zip-accumulate. */
    /** ``combine(a=..., b=..., __strict__=True)``: the structural bundle
        GATED until every field is valid - the first emission is the full
        snapshot, deltas follow (hgraph's strict unnamed-TSB combine). */
    struct combine_tsb_strict_impl
    {
        static constexpr auto name = "combine_tsb_strict";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const auto *in     = time_series_schema_at(context, 0);
            const auto *strict = context.scalar_as<Bool>("__strict__");
            return in != nullptr && in->kind == TSTypeKind::TSB && strict != nullptr && *strict;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const auto *in = time_series_schema_at(context, 0);
            if (in != nullptr) { bind_output(resolution, in); }
        }

        // The state is derived: a restored node starts without it and takes
        // every field's current state once.
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{.supported = true};
            return ops;
        }

        static void start(State<Bool> followed) { followed.set(false); }

        // ``followed`` is false after a cycle that published nothing because a
        // field had no value: what the other fields did then is in no later
        // delta. A passive field's changes can be missed in any cycle
        // (hgraph#2505).
        static void eval(In<"ts", TsVar<"S">> ts, Scalar<"__strict__", Bool> strict, State<Bool> followed,
                         Out<TsVar<"__out__">> out)
        {
            static_cast<void>(strict);
            const bool followed_all = followed.get();
            followed.set(false);
            if (!ts.base().all_valid()) { return; }
            const auto &erased     = static_cast<const TSOutputView &>(out);
            const bool  first_emit = !erased.valid();
            auto        bundle_in  = const_cast<TSInputView &>(ts.base()).as_bundle();
            auto        bundle_out = erased.as_bundle();
            for (std::size_t index = 0; index < bundle_in.size(); ++index)
            {
                auto child = bundle_in.at(index);
                if (first_emit)
                {
                    apply_current_value(bundle_out.at(index), child.value());
                    continue;
                }
                const bool ticked = child.modified();
                if (!followed_all || (ticked && !ts.base().active() && !child.active()))
                {
                    reconcile_current_state(bundle_out.at(index), child,
                                            TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false, true});
                }
                if (ticked)
                {
                    // The field forwards its own changes (runtime spec OP-4).
                    reconcile_current_state(bundle_out.at(index), child,
                                            TSCurrentReconcileOptions{TSCurrentReconcileScope::Incremental, true, true});
                }
            }
            followed.set(true);
        }
    };

    struct collect_map_zip_impl
    {
        static constexpr auto name = "collect_map_zip";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{})};
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *k   = ts_value_schema_at(context, 0);
            const auto *v   = ts_value_schema_at(context, 1);
            return out != nullptr && out->value_kind() == ValueTypeKind::Map && k != nullptr && v != nullptr &&
                   k->value_kind() == ValueTypeKind::List && v->value_kind() == ValueTypeKind::List &&
                   out->key_type == k->element_type && out->element_type == v->element_type;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"key", TsVar<"K">, InputValidity::Unchecked> key,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            const bool fresh  = reset.valid() && reset.modified() && reset.value();
            const bool ticked = key.valid() && ts.valid() && (key.modified() || ts.modified());
            if (!fresh && !ticked) { return; }
            const auto &erased   = static_cast<const TSOutputView &>(out);
            const auto  resolved = bindings.get();
            MapBuilder  builder{resolved.primary, resolved.secondary};
            if (!fresh && erased.data_view().has_current_value())
            {
                const auto current = erased.value().as_map();
                for (const auto [k, v] : current) { builder.set_item(k, v); }
            }
            if (ticked)
            {
                auto keys   = key.base().value().as_indexed_view();
                auto values = ts.base().value().as_indexed_view();
                const std::size_t count = std::min(keys.size(), values.size());
                for (std::size_t index = 0; index < count; ++index)
                {
                    builder.set_item(keys.at(index), values.at(index));
                }
            }
            MapStorage map_storage = builder.build_storage();
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(Value{resolved.result, &map_storage}));
        }
    };

    /** combine[TS[Tuple]](a, b, ...): the FIXED tuple of the packed fields
        (heterogeneous allowed). Strict default; lenient fills None-slots...
        (hgraph relaxed = emit with whatever is valid; fixed tuples cannot
        hold holes, so lenient requires ALL-valid too but re-emits per tick). */
    template <bool Strict>
    struct combine_tuple_impl_base
    {
        static constexpr auto name = Strict ? "combine_tuple" : "combine_tuple_lenient";

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(ResolvedBindings{.primary = output_value_binding(static_cast<const TSOutputView &>(out))});
        }

        static void eval_impl(const TSInputView &fields, const ValueTypeRef &binding,
                              const TSOutputView &erased)
        {
            BundleBuilder builder{binding};
            for (std::size_t index = 0; index < fields.schema()->field_count(); ++index)
            {
                auto child = fields.indexed_child_at(index);
                if (!child.valid())
                {
                    if constexpr (Strict) { return; }
                    continue;
                }
                builder.set(index, Value{child.value()});
            }
            Value tuple = builder.build();
            if (erased.data_view().has_current_value() && erased.value().equals(tuple.view())) { return; }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(tuple)));
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
        {
            const auto *out = output_ts_value_schema(resolution);
            return out != nullptr && out->value_kind() == ValueTypeKind::Tuple;
        }

    };

    template <bool Strict>
    struct combine_tuple_impl;

    template <>
    struct combine_tuple_impl<true> : combine_tuple_impl_base<true>
    {
        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            eval_impl(ts, bindings.get().primary, static_cast<const TSOutputView &>(out));
        }
    };

    template <>
    struct combine_tuple_impl<false> : combine_tuple_impl_base<false>
    {
        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts, Scalar<"__strict__", Bool>,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            eval_impl(ts, bindings.get().primary, static_cast<const TSOutputView &>(out));
        }
    };

    /** convert[TSL[TS[T], Size[N]]](tuple_ts): distribute the tuple's
        elements onto the fixed TSL's children. */
    struct convert_list_to_tsl_impl
    {
        static constexpr auto name = "convert_list_to_tsl";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = ts_value_schema_at(context, 0);
            if (!output_matches<AnyTSL>(resolution) ||
                out->is_unbounded_tsl() || in == nullptr)
            {
                return false;
            }
            if (in->value_kind() == ValueTypeKind::Tuple && in->field_count != out->fixed_size()) { return false; }
            const ValueTypeMetaData *source_element = tuple_element_schema(in);
            if (source_element == nullptr) { return false; }
            const auto *element = time_series_schema_as<AnyTS>(out->element_ts());
            return element != nullptr && element->value_schema == source_element;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased = static_cast<const TSOutputView &>(out);
            auto        items  = ts.base().value().as_indexed_view();
            const std::size_t size = erased.schema()->fixed_size();
            if (size == 0)
            {
                if (items.size() == 0 && !erased.valid())
                {
                    erased.data_view().begin_mutation(erased.evaluation_time()).mark_empty_delta();
                }
                return;
            }
            auto        list   = erased.as_list();
            const std::size_t count = std::min(items.size(), size);
            for (std::size_t index = 0; index < count; ++index)
            {
                auto child = list.at(index);
                if (child.data_view().has_current_value() && child.value().equals(items.at(index))) { continue; }
                auto mutation = child.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.copy_value_from(items.at(index)));
            }
        }
    };

    /** convert[TS[bool]](tsb): python truthiness of a bundle - True once
        ANY field is valid (hgraph parity). */
    struct convert_tsb_to_bool_impl
    {
        static constexpr auto name = "convert_tsb_to_bool";

        // Concrete Out<TS<Bool>> is gated by the dispatcher's requested-
        // output match; requires_ checks the INPUT only (the dispatch rule).
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return time_series_arg_matches<AnyTSB>(context, 0);
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TS<Bool>> out)
        {
            const TSInputView &bundle = ts;
            bool any = false;
            for (std::size_t index = 0; index < bundle.schema()->field_count(); ++index)
            {
                if (bundle.indexed_child_at(index).valid()) { any = true; break; }
            }
            out.set(any);
        }
    };

    /** convert[TSD[str, TS[V]]](tsb[, keys=...]): the bundle's VALID fields
        as a string-keyed dictionary (an optional keys tuple restricts). */
    template <bool WithKeys>
    struct convert_tsb_to_tsd_impl_base
    {
        static constexpr auto name = WithKeys ? "convert_tsb_to_tsd_keys" : "convert_tsb_to_tsd";

        [[nodiscard]] static bool shape_ok(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = time_series_schema_at_as<AnyTSB>(context, 0);
            if (!output_matches<AnyTSD>(resolution) || in == nullptr) { return false; }
            auto &registry = TypeRegistry::instance();
            if (out->key_type() != registry.value_type("str")) { return false; }
            const auto *element = time_series_schema_as<AnyTS>(out->element_ts());
            if (element == nullptr) { return false; }
            if constexpr (WithKeys)
            {
                // Only the SELECTED keys' fields must match the value type;
                // other fields (e.g. an extra bool) are simply not exported.
                const auto *keys = context.scalar_as<Str>("keys") == nullptr
                                       ? scalar_arg_at(context, 1)
                                       : nullptr;
                if (keys == nullptr) { return true; }   // presence checked at eval
                auto key_list = keys->scalar_value.view().as_indexed_view();
                for (std::size_t k = 0; k < key_list.size(); ++k)
                {
                    const auto  wanted = key_list.at(k).template checked_as<Str>();
                    const auto  index  = container_impl_detail_find(in, wanted);
                    if (!index.has_value()) { return false; }
                    const auto *field  = time_series_schema_as<AnyTS>(in->fields()[*index].type);
                    if (field == nullptr || field->value_schema != element->value_schema) { return false; }
                }
                return true;
            }
            else
            {
                for (std::size_t index = 0; index < in->field_count(); ++index)
                {
                    const auto *field = time_series_schema_as<AnyTS>(in->fields()[index].type);
                    if (field == nullptr || field->value_schema != element->value_schema) { return false; }
                }
                return true;
            }
        }

        [[nodiscard]] static std::optional<std::size_t> container_impl_detail_find(
            const TSValueTypeMetaData *bundle, const Str &field_name)
        {
            for (std::size_t index = 0; index < bundle->field_count(); ++index)
            {
                if (bundle->fields()[index].name != nullptr && field_name == bundle->fields()[index].name)
                {
                    return index;
                }
            }
            return std::nullopt;
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            return shape_ok(resolution, context);
        }

        template <typename KeyFilter>
        static void eval_impl(const TSInputView &bundle, const TSOutputView &erased, KeyFilter &&wanted)
        {
            auto dict     = erased.as_dict();
            auto mutation = dict.begin_mutation(erased.evaluation_time());
            for (std::size_t index = 0; index < bundle.schema()->field_count(); ++index)
            {
                const char *field_name = bundle.schema()->fields()[index].name;
                if (field_name == nullptr || !wanted(field_name)) { continue; }
                auto child = bundle.indexed_child_at(index);
                if (!child.valid() || !child.modified()) { continue; }
                Value key{Str{field_name}};
                auto  element = mutation.at(key.view());
                if (element.has_current_value() && element.value().equals(child.value())) { continue; }
                auto element_mutation = element.begin_mutation(erased.evaluation_time());
                static_cast<void>(element_mutation.copy_value_from(child.value()));
            }
        }

    };

    template <bool WithKeys>
    struct convert_tsb_to_tsd_impl;

    template <>
    struct convert_tsb_to_tsd_impl<false> : convert_tsb_to_tsd_impl_base<false>
    {
        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            eval_impl(ts, static_cast<const TSOutputView &>(out), [](const char *) { return true; });
        }
    };

    template <>
    struct convert_tsb_to_tsd_impl<true> : convert_tsb_to_tsd_impl_base<true>
    {
        static void eval(In<"ts", TsVar<"S">> ts, Scalar<"keys", ScalarVar<"KS">> keys,
                         Out<TsVar<"__out__">> out)
        {
            auto key_list = keys.value().as_indexed_view();
            eval_impl(ts, static_cast<const TSOutputView &>(out), [&](const char *field_name) {
                for (std::size_t index = 0; index < key_list.size(); ++index)
                {
                    if (key_list.at(index).template checked_as<Str>() == field_name) { return true; }
                }
                return false;
            });
        }
    };

    // ----- collect / emit ------------------------------------------------

    /** collect[TS[Set/Tuple]](ts, reset=...): accumulate ticks into a
        growing collection; a True reset clears BEFORE that cycle's tick.
        A collection-valued tick unions ALL its elements in. */
    struct collect_collection_impl
    {
        static constexpr auto name = "collect_collection";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{})};
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out_element = collection_element_schema(output_ts_value_schema(resolution));
            const auto *in_element  = collection_element_or_self_schema(ts_value_schema_at(context, 0));
            return out_element != nullptr && out_element == in_element;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_list_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            if (!ts.modified() && !(reset.valid() && reset.modified())) { return; }
            const auto &erased = static_cast<const TSOutputView &>(out);
            const auto *meta   = erased.schema()->value_schema;
            const bool  fresh  = reset.valid() && reset.modified() && reset.value();

            const auto add_all = [&](auto &builder) {
                if (!fresh && erased.data_view().has_current_value())
                {
                    auto prior = erased.value().as_indexed_view();
                    for (std::size_t index = 0; index < prior.size(); ++index)
                    {
                        add_one(builder, prior.at(index));
                    }
                }
                if (ts.valid() && ts.modified())
                {
                    const auto value = ts.base().value();
                    const auto *in_meta = value.schema();
                    if (collection_element_schema(in_meta) != nullptr)
                    {
                        auto items = value.as_indexed_view();
                        for (std::size_t index = 0; index < items.size(); ++index)
                        {
                            add_one(builder, items.at(index));
                        }
                    }
                    else { add_one(builder, value); }
                }
            };

            const auto resolved = bindings.get();
            Value      result;
            if (meta->value_kind() == ValueTypeKind::Set)
            {
                SetBuilder builder{resolved.primary};
                add_all(builder);
                SetStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            else
            {
                ListBuilder builder{resolved.primary, *meta};
                add_all(builder);
                ListStorage storage = builder.build_storage();
                result = Value{resolved.result, &storage};
            }
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(std::move(result)));
        }

      private:
        static void add_one(SetBuilder &builder, const ValueView &value)
        {
            static_cast<void>(builder.insert(value));
        }
        static void add_one(ListBuilder &builder, const ValueView &value)
        {
            push_back_or_unset(builder, value);
        }
    };

    /** collect[TS[Mapping]](k, v, reset=...): accumulate key/value pairs. */
    struct collect_map_impl
    {
        static constexpr auto name = "collect_map";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{})};
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_ts_value_schema(resolution);
            const auto *k   = ts_value_schema_at(context, 0);
            const auto *v   = ts_value_schema_at(context, 1);
            return out != nullptr && out->value_kind() == ValueTypeKind::Map && k != nullptr && v != nullptr &&
                   out->key_type == k && out->element_type == v;
        }

        static void start(State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            bindings.set(resolve_map_bindings(static_cast<const TSOutputView &>(out)));
        }

        static void eval(In<"key", TsVar<"K">, InputValidity::Unchecked> key,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         State<ResolvedBindings> bindings, Out<TsVar<"__out__">> out)
        {
            const bool ticked = (key.modified() || ts.modified()) && key.valid() && ts.valid();
            if (!ticked && !(reset.valid() && reset.modified())) { return; }
            const auto &erased = static_cast<const TSOutputView &>(out);
            const bool  fresh  = reset.valid() && reset.modified() && reset.value();

            const auto resolved = bindings.get();
            MapBuilder builder{resolved.primary, resolved.secondary};
            if (!fresh && erased.data_view().has_current_value())
            {
                const auto current = erased.value().as_map();
                for (const auto [k, v] : current) { builder.set_item(k, v); }
            }
            if (ticked)
            {
                builder.set_item(key.base().value(), ts.base().value());
            }
            MapStorage map_storage = builder.build_storage();
            auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
            static_cast<void>(mutation.move_value_from(Value{resolved.result, &map_storage}));
        }
    };

    /** collect[TSD](k, v, reset=...): accumulate into an owned dictionary. */
    struct collect_tsd_impl
    {
        static constexpr auto name = "collect_tsd";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{})};
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *k   = ts_value_schema_at(context, 0);
            const auto *v   = ts_value_schema_at(context, 1);
            if (!output_matches<AnyTSD>(resolution) ||
                k == nullptr || v == nullptr)
            {
                return false;
            }
            const auto *element = time_series_schema_as<AnyTS>(out->element_ts());
            return out->key_type() == k && element != nullptr &&
                   element->value_schema == v;
        }

        static void eval(In<"key", TsVar<"K">, InputValidity::Unchecked> key,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         Out<TsVar<"__out__">> out)
        {
            const bool ticked = (key.modified() || ts.modified()) && key.valid() && ts.valid();
            const bool fresh  = reset.valid() && reset.modified() && reset.value();
            if (!ticked && !fresh) { return; }
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        dict    = erased.as_dict();
            auto        mutation = dict.begin_mutation(erased.evaluation_time());

            if (fresh)
            {
                std::vector<Value> stale;
                const auto key_value = key.base().value();
                const auto mutation_view = mutation.view();
                for (const ValueView &existing : mutation_view.keys())
                {
                    if (!(ticked && existing.equals(key_value))) { stale.emplace_back(existing); }
                }
                for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
            }
            if (ticked)
            {
                auto element          = mutation.at(key.base().value());
                auto element_mutation = element.begin_mutation(erased.evaluation_time());
                static_cast<void>(element_mutation.copy_value_from(ts.base().value()));
            }
        }
    };

    /** collect[TSS](ts, reset=...): accumulate elements into an owned TSS.
        Scalar ticks add one; collection/TSS ticks add all their elements
        (TSS ticks add the DELTA additions). A True reset clears first. */
    struct collect_tss_impl
    {
        static constexpr auto name = "collect_tss";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{})};
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            if (!output_matches<AnyTSS>(resolution))
            {
                return false;
            }
            const auto *element = out->value_schema->element_type;
            const auto *surface = time_series_schema_at(context, 0);
            if (surface == nullptr) { return false; }
            if (const auto *tss = time_series_schema_as<AnyTSS>(surface))
            {
                return tss->value_schema->element_type == element;
            }
            const auto *ts = time_series_schema_as<AnyTS>(surface);
            return ts != nullptr && collection_element_or_self_schema(ts->value_schema) == element;
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         Out<TsVar<"__out__">> out)
        {
            const bool fresh = reset.valid() && reset.modified() && reset.value();
            if (!ts.modified() && !fresh) { return; }
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        set     = erased.as_set();
            auto        mutation = set.begin_mutation(erased.evaluation_time());
            if (fresh)
            {
                std::vector<Value> stale;
                const auto mutation_view = mutation.view();
                for (const ValueView &element : mutation_view.values()) { stale.emplace_back(element); }
                for (const Value &element : stale) { static_cast<void>(mutation.remove(element.view())); }
            }
            if (!ts.valid() || !ts.modified()) { return; }
            const auto *surface = ts.base().schema();
            if (surface->kind == TSTypeKind::TSS)
            {
                // A reset cleared the accumulator above; this cycle's own
                // additions then seed the fresh set (hgraph parity - reset
                // keeps only the current-cycle contribution, not the full
                // input membership).
                const TSSInputView in_set{ts.base().borrowed_ref()};
                auto data = in_set.data_view();
                for (const ValueView &element : data.added()) { static_cast<void>(mutation.add(element)); }
                if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
                return;
            }
            const auto value = ts.base().value();
            if (collection_element_schema(value.schema()) != nullptr)
            {
                auto items = value.as_indexed_view();
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    static_cast<void>(mutation.add(items.at(index)));
                }
                if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
            }
            else { static_cast<void>(mutation.add(value)); }
        }
    };

    /** convert[TSD[int, TS[V]]](TS[tuple[V,...]]): the ENUMERATED desired
        dictionary {index: element}; a shorter tuple drops the tail keys. */
    struct convert_list_to_enumerated_tsd_impl
    {
        static constexpr auto name = "convert_list_to_enumerated_tsd";

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = ts_value_schema_at(context, 0);
            if (!output_matches<AnyTSD>(resolution) ||
                in == nullptr || in->value_kind() != ValueTypeKind::List)
            {
                return false;
            }
            auto       &registry = TypeRegistry::instance();
            const auto *element  = time_series_schema_as<AnyTS>(out->element_ts());
            return out->key_type() == registry.value_type("int") && element != nullptr &&
                   element->value_schema == in->element_type;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"__out__">> out)
        {
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        dict    = erased.as_dict();
            auto        mutation = dict.begin_mutation(erased.evaluation_time());
            auto        items   = ts.base().value().as_indexed_view();

            std::vector<Value> stale;
            const auto mutation_view = mutation.view();
            for (const ValueView &existing : mutation_view.keys())
            {
                if (existing.checked_as<Int>() >= static_cast<Int>(items.size()))
                {
                    stale.emplace_back(existing);
                }
            }
            for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
            for (std::size_t index = 0; index < items.size(); ++index)
            {
                Value key{static_cast<Int>(index)};
                auto  element = mutation.at(key.view());
                if (element.has_current_value() && element.value().equals(items.at(index))) { continue; }
                auto element_mutation = element.begin_mutation(erased.evaluation_time());
                static_cast<void>(element_mutation.copy_value_from(items.at(index)));
            }
            if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
        }
    };

    /** collect[TSD](k_tuple, v_tuple, reset=...): ZIP the paired tuples into
        the accumulated dictionary. */
    struct collect_tsd_zip_impl
    {
        static constexpr auto name = "collect_tsd_zip";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{})};
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *k   = ts_value_schema_at(context, 0);
            const auto *v   = ts_value_schema_at(context, 1);
            if (!output_matches<AnyTSD>(resolution) ||
                k == nullptr || v == nullptr || k->value_kind() != ValueTypeKind::List ||
                v->value_kind() != ValueTypeKind::List)
            {
                return false;
            }
            const auto *element = time_series_schema_as<AnyTS>(out->element_ts());
            return out->key_type() == k->element_type && element != nullptr &&
                   element->value_schema == v->element_type;
        }

        static void eval(In<"key", TsVar<"K">, InputValidity::Unchecked> key,
                         In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         Out<TsVar<"__out__">> out)
        {
            const bool fresh  = reset.valid() && reset.modified() && reset.value();
            const bool ticked = key.valid() && ts.valid() && (key.modified() || ts.modified());
            if (!fresh && !ticked) { return; }
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        dict    = erased.as_dict();
            auto        mutation = dict.begin_mutation(erased.evaluation_time());
            if (!ticked)
            {
                // Only an input that ticks with the reset survives it.
                std::vector<Value> stale;
                const auto mutation_view = mutation.view();
                for (const ValueView &existing : mutation_view.keys()) { stale.emplace_back(existing); }
                for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
                return;
            }
            auto        keys    = key.base().value().as_indexed_view();
            auto        values  = ts.base().value().as_indexed_view();
            const std::size_t count = std::min(keys.size(), values.size());

            if (fresh)
            {
                // Asked once per existing key, so the kept keys are a set.
                const IndexedValueKeySet kept{keys, count};
                const auto keeps = [&](const ValueView &candidate) { return kept.contains(candidate); };
                std::vector<Value> stale;
                const auto mutation_view = mutation.view();
                for (const ValueView &existing : mutation_view.keys())
                {
                    if (!keeps(existing)) { stale.emplace_back(existing); }
                }
                for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
            }
            for (std::size_t index = 0; index < count; ++index)
            {
                auto element = mutation.at(keys.at(index));
                // A reset cycle RE-PUBLISHES surviving entries (hgraph's
                // delta contract); otherwise equal values dedup.
                if (!fresh && element.has_current_value() && element.value().equals(values.at(index)))
                {
                    continue;
                }
                auto element_mutation = element.begin_mutation(erased.evaluation_time());
                static_cast<void>(element_mutation.copy_value_from(values.at(index)));
            }
            if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
        }
    };

    /** collect[TSD](mapping_ts, reset=...): accumulate mapping entries. */
    struct collect_tsd_from_map_impl
    {
        static constexpr auto name = "collect_tsd_from_map";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{})};
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = ts_value_schema_at(context, 0);
            if (!output_matches<AnyTSD>(resolution) ||
                in == nullptr || in->value_kind() != ValueTypeKind::Map)
            {
                return false;
            }
            const auto *element = time_series_schema_as<AnyTS>(out->element_ts());
            return out->key_type() == in->key_type && element != nullptr &&
                   element->value_schema == in->element_type;
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         Out<TsVar<"__out__">> out)
        {
            const bool fresh = reset.valid() && reset.modified() && reset.value();
            if (!fresh && !ts.modified()) { return; }
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        dict    = erased.as_dict();
            auto        mutation = dict.begin_mutation(erased.evaluation_time());
            // Only an input that ticks with the reset survives it.
            auto        map     = ts.modified() && ts.valid() ? std::optional{ts.base().value().as_map()} : std::nullopt;

            if (fresh)
            {
                std::vector<Value> stale;
                const auto mutation_view = mutation.view();
                for (const ValueView &existing : mutation_view.keys())
                {
                    if (!map.has_value() || !map->contains(existing)) { stale.emplace_back(existing); }
                }
                for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
            }
            if (!map.has_value()) { return; }
            for (const auto [k, v] : *map)
            {
                auto element = mutation.at(k);
                if (!fresh && element.has_current_value() && element.value().equals(v)) { continue; }
                auto element_mutation = element.begin_mutation(erased.evaluation_time());
                static_cast<void>(element_mutation.copy_value_from(v));
            }
            if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
        }
    };

    /** collect[TSD](tsd, exclude=tss): accumulate a dictionary's DELTA
        entries; keys in the exclude set never enter (and drop on exclusion). */
    struct collect_tsd_from_tsd_impl
    {
        static constexpr auto name = "collect_tsd_from_tsd";

        static auto defaults()
        {
            // None defaults: null sources - the inputs stay unwired.
            return std::tuple{arg<"reset">(Value{}), arg<"exclude">(Value{})};
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            // A defaulted (unwired) exclude still needs its type variable:
            // the natural exclude set is TSS over the input's key.
            if (resolution.find_ts("E") != nullptr) { return; }
            const auto *in = time_series_schema_at(context, 0);
            if (in == nullptr || in->kind != TSTypeKind::TSD) { return; }
            resolution.bind_ts("E", TypeRegistry::instance().tss(in->key_type()));
        }

        static bool requires_(const ResolutionMap &resolution, OperatorCallContext context)
        {
            const auto *out = output_schema(resolution);
            const auto *in  = time_series_schema_at_as<AnyTSD>(context, 0);
            return output_matches<AnyTSD>(resolution) &&
                   in != nullptr &&
                   in == out;
        }

        static void eval(In<"ts", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> ts,
                         In<"reset", TS<Bool>, InputValidity::Unchecked> reset,
                         In<"exclude", TsVar<"E">, InputValidity::Unchecked> exclude,
                         Out<TsVar<"__out__">> out)
        {
            const bool fresh = reset.valid() && reset.modified() && reset.value();
            if (!ts.modified() && !exclude.modified() && !fresh) { return; }
            const auto &erased  = static_cast<const TSOutputView &>(out);
            auto        dict    = erased.as_dict();
            auto        mutation = dict.begin_mutation(erased.evaluation_time());

            const auto excluded = [&](const ValueView &candidate) {
                if (!exclude.valid()) { return false; }
                const TSSInputView set_input{exclude.base().borrowed_ref()};
                return set_input.data_view().contains(candidate);
            };

            if (fresh)
            {
                std::vector<Value> stale;
                const auto mutation_view = mutation.view();
                for (const ValueView &existing : mutation_view.keys()) { stale.emplace_back(existing); }
                for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
            }
            if (exclude.modified() && exclude.valid())
            {
                const TSSInputView set_input{exclude.base().borrowed_ref()};
                const auto         set_data = set_input.data_view();
                std::vector<Value> stale;
                for (const ValueView &added : set_data.added())
                {
                    if (mutation.view().contains(added)) { stale.emplace_back(added); }
                }
                for (const Value &existing : stale) { static_cast<void>(mutation.erase(existing.view())); }
            }
            if (ts.modified() && ts.valid())
            {
                // What ticked, and every key when the input was re-pointed: the
                // cost of a tick is that of its changes (hgraph#2367).
                const TSDInputView in_dict{ts.base().borrowed_ref()};
                for (auto &&[k, child] : in_dict.modified_items())
                {
                    if (!child.valid() || excluded(k)) { continue; }
                    auto element = mutation.at(k);
                    if (!fresh && element.has_current_value() && element.value().equals(child.value()))
                    {
                        continue;
                    }
                    auto element_mutation = element.begin_mutation(erased.evaluation_time());
                    static_cast<void>(element_mutation.copy_value_from(child.value()));
                }
                if (!erased.valid()) { mutation.touch(); }  // an empty first value is still a value
            }
        }
    };

    namespace convert_detail
    {
        struct EmitQueueState
        {
            std::deque<Value> buffer{};
            // emit_map's wiring-fixed publish plan, resolved once in start
            // (compact-vs-structural and the bundle binding both depend only
            // on the output schema; resolution locks the type-system mutex).
            ValueTypeRef bundle_binding{nullptr};
            bool         compact{false};
        };
    }  // namespace convert_detail

}  // namespace hgraph::stdlib

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<stdlib::convert_detail::EmitQueueState>
    {
        static constexpr std::string_view value{"stdlib.emit_queue_state"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    /** emit(TS[Set/Tuple]): drain the collection ONE ELEMENT PER CYCLE
        (scheduler-driven; a new tick appends its elements). */
    /** emit(TSL[TS[T], N]): drain the MODIFIED elements one per cycle (the
        structural counterpart to emit over a scalar collection). */
    struct emit_tsl_impl
    {
        static constexpr auto name = "emit_tsl";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return fixed_tsl_arg(context, 0) != nullptr;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const auto *tsl = fixed_tsl_arg(context, 0);
            if (tsl == nullptr) { return; }
            const auto *element = time_series_schema_as<AnyTS>(tsl->element_ts());
            if (element == nullptr) { return; }
            bind_output(resolution, TypeRegistry::instance().ts(element->value_schema));
        }

        static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                         NodeScheduler scheduler,
                         State<convert_detail::EmitQueueState> state,
                         Out<TsVar<"__out__">> out)
        {
            auto &current = state.modify();
            if (ts.modified())
            {
                const TSInputView &tsl = ts;
                for (std::size_t index = 0; index < tsl.schema()->fixed_size(); ++index)
                {
                    auto child = tsl.indexed_child_at(index);
                    if (child.modified() && child.valid()) { current.buffer.emplace_back(child.value()); }
                }
            }
            if (!current.buffer.empty())
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                Value       next   = std::move(current.buffer.front());
                current.buffer.pop_front();
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(next)));
                if (!current.buffer.empty()) { scheduler.schedule(MIN_TD); }
            }
        }
    };

    struct emit_tss_impl
    {
        static constexpr auto name = "emit_tss";

        static void eval(In<"ts", TSS<ScalarVar<"K">>> ts,
                         NodeScheduler scheduler,
                         State<convert_detail::EmitQueueState> state,
                         Out<TS<ScalarVar<"K">>> out)
        {
            auto &current = state.modify();
            if (ts.modified())
            {
                const TSSInputView in_set{ts.base().borrowed_ref()};
                auto data = in_set.data_view();
                for (const ValueView &element : data.added()) { current.buffer.emplace_back(element); }
            }
            if (!current.buffer.empty())
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                Value       next   = std::move(current.buffer.front());
                current.buffer.pop_front();
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(next)));
                if (!current.buffer.empty()) { scheduler.schedule(MIN_TD); }
            }
        }
    };

    struct emit_collection_impl
    {
        static constexpr auto name = "emit_collection";

        [[nodiscard]] static const ValueTypeMetaData *element_of(OperatorCallContext context)
        {
            const auto *surface = time_series_schema_at(context, 0);
            if (surface == nullptr) { return nullptr; }
            const auto *ts    = time_series_schema_as<AnyTS>(surface);
            const auto *value = ts != nullptr ? ts->value_schema : nullptr;
            return collection_element_schema(value);
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return element_of(context) != nullptr;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {
            if (output_bound(resolution)) { return; }
            const auto *element = element_of(context);
            if (element == nullptr) { return; }
            bind_output(resolution, TypeRegistry::instance().ts(element));
        }

        static void eval(In<"ts", TsVar<"S">> ts,
                         NodeScheduler scheduler,
                         State<convert_detail::EmitQueueState> state,
                         Out<TsVar<"__out__">> out)
        {
            auto &current = state.modify();
            if (ts.modified())
            {
                auto items = ts.base().value().as_indexed_view();
                for (std::size_t index = 0; index < items.size(); ++index)
                {
                    current.buffer.emplace_back(items.at(index));
                }
            }
            if (!current.buffer.empty())
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                Value       next   = std::move(current.buffer.front());
                current.buffer.pop_front();
                auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                static_cast<void>(mutation.move_value_from(std::move(next)));
                if (!current.buffer.empty()) { scheduler.schedule(MIN_TD); }
            }
        }
    };

    /** emit(TS[Mapping]) / emit(TSD): drain key/value PAIRS one per cycle
        into a {key, value} bundle (hgraph's KeyValue shape). A TSD input
        enqueues its DELTA entries; a mapping tick enqueues all entries. */
    struct emit_map_impl
    {
        static constexpr auto name = "emit_map";

        [[nodiscard]] static std::pair<const ValueTypeMetaData *, const ValueTypeMetaData *> kv_of(
            OperatorCallContext context)
        {
            const auto *surface = time_series_schema_at(context, 0);
            if (surface == nullptr) { return {nullptr, nullptr}; }
            if (const auto *tsd = time_series_schema_as<AnyTSD>(surface))
            {
                const auto *element = time_series_schema_as<AnyTS>(tsd->element_ts());
                if (element == nullptr) { return {nullptr, nullptr}; }
                return {tsd->key_type(), element->value_schema};
            }
            const auto *ts    = time_series_schema_as<AnyTS>(surface);
            const auto *value = ts != nullptr ? ts->value_schema : nullptr;
            if (value == nullptr || value->value_kind() != ValueTypeKind::Map) { return {nullptr, nullptr}; }
            return {value->key_type, value->element_type};
        }

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return kv_of(context).first != nullptr;
        }

        static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
        {

            const auto [k, v] = kv_of(context);
            if (k == nullptr) { return; }
            auto &registry = TypeRegistry::instance();
            bind_output(
                resolution, registry.un_named_tsb({{"key", registry.ts(k)}, {"value", registry.ts(v)}}));
        }

        static void start(State<convert_detail::EmitQueueState> state, Out<TsVar<"__out__">> out)
        {
            // A KeyValue with only scalar-TS fields is a COMPACT bundle
            // (whole-value write); a non-scalar field (TSL/TSD/TSB value)
            // makes it STRUCTURAL (per-field write). Both the decision and
            // the bundle binding are output-schema facts, fixed at wiring.
            const auto *out_schema = static_cast<const TSOutputView &>(out).schema();
            auto        &current    = state.modify();
            current.compact        = out_schema->value_schema != nullptr &&
                              out_schema->value_schema->value_kind() == ValueTypeKind::Bundle;
            for (std::size_t index = 0; current.compact && index < out_schema->field_count(); ++index)
            {
                if (out_schema->fields()[index].type->kind != TSTypeKind::TS) { current.compact = false; }
            }
            if (current.compact)
            {
                // The canonical schema plan cannot accept a concrete
                // polymorphic leaf (for example Event <- CreateEvent), while
                // the graph-local output binding is a TS storage view rather
                // than the portable owning value we enqueue — the value the
                // storage's binding materialises to (its published owner).
                current.bundle_binding = output_value_binding(static_cast<const TSOutputView &>(out));
            }
        }

        static void eval(In<"ts", TsVar<"S">> ts,
                         NodeScheduler scheduler,
                         State<convert_detail::EmitQueueState> state,
                         Out<TsVar<"__out__">> out)
        {
            auto &current = state.modify();
            if (ts.modified())
            {
                const auto *surface = ts.base().schema();
                if (surface->kind == TSTypeKind::TSD)
                {
                    const TSDInputView dict{ts.base().borrowed_ref()};
                    for (auto &&[key, child] : dict.items())
                    {
                        if (!child.modified() || !child.valid()) { continue; }
                        current.buffer.emplace_back(key);
                        current.buffer.emplace_back(child.value());
                    }
                }
                else
                {
                    const auto values = ts.base().value().as_map();
                    for (const auto [key, value] : values)
                    {
                        current.buffer.emplace_back(key);
                        current.buffer.emplace_back(value);
                    }
                }
            }
            if (current.buffer.size() >= 2)
            {
                const auto &erased = static_cast<const TSOutputView &>(out);
                Value key   = std::move(current.buffer.front());
                current.buffer.pop_front();
                Value value = std::move(current.buffer.front());
                current.buffer.pop_front();
                if (current.compact)
                {
                    // COMPACT (whole-value) bundle output: the owning-value
                    // binding was resolved once in start.
                    BundleBuilder builder{current.bundle_binding};
                    builder.set(0, std::move(key));
                    builder.set(1, std::move(value));
                    auto mutation = erased.data_view().begin_mutation(erased.evaluation_time());
                    static_cast<void>(mutation.move_value_from(builder.build()));
                }
                else
                {
                    // STRUCTURAL bundle (e.g. a TSL-valued KeyValue): write
                    // the fields individually.
                    auto bundle = erased.as_bundle();
                    {
                        auto field    = bundle.at(0);
                        auto mutation = field.data_view().begin_mutation(erased.evaluation_time());
                        static_cast<void>(mutation.copy_value_from(key.view()));
                    }
                    {
                        auto field = bundle.at(1);
                        if (field.schema() != nullptr && field.schema()->kind == TSTypeKind::TSL)
                        {
                            // The value is a tuple/list scalar distributed
                            // across the TSL field's slots.
                            auto items = value.view().as_indexed_view();
                            auto list  = field.as_list();
                            for (std::size_t index = 0;
                                 index < items.size() && index < field.schema()->fixed_size(); ++index)
                            {
                                auto slot     = list.at(index);
                                auto mutation = slot.data_view().begin_mutation(erased.evaluation_time());
                                static_cast<void>(mutation.copy_value_from(items.at(index)));
                            }
                        }
                        else
                        {
                            auto mutation = field.data_view().begin_mutation(erased.evaluation_time());
                            static_cast<void>(mutation.copy_value_from(value.view()));
                        }
                    }
                }
                if (!current.buffer.empty()) { scheduler.schedule(MIN_TD); }
            }
        }
    };

    struct str_impl
    {
        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            // Fixed TSLs print tuple-style via str_tsl_impl.
            return fixed_tsl_arg(context, 0) == nullptr;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TS<Str>> out)
        {
            // format_string, not to_string: the USER-facing spelling, which
            // renders a bool as True/False and quotes a string inside a
            // container. to_string stays the diagnostic form, so the ~180 C++
            // assertions on diagnostic text -- and JSON, which writes its own
            // lowercase booleans -- are untouched (issue #819).
            // Through the DATA VIEW, so a representation that differs at the
            // time-series level -- a TSB renders as a dictionary where its
            // CompoundScalar twin renders constructor-style -- is chosen by
            // the endpoint that owns it. python_str applies the one top-level
            // string exception on top.
            out.set(python_str(ts.base().data_view()));
        }
    };

    /** str_ over a fixed TSL prints TUPLE style - "(a, b)" not "[a, b]"
        (hgraph's python repr of the TSL value). */
    struct str_tsl_impl
    {
        static constexpr auto name = "str_tsl";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            return fixed_tsl_arg(context, 0) != nullptr;
        }

        static void eval(In<"ts", TsVar<"S">> ts, Out<TS<Str>> out)
        {
            const auto  value  = ts.value();
            auto        fields = value.as_indexed_view();
            std::string text   = "(";
            for (std::size_t index = 0; index < fields.size(); ++index)
            {
                if (index != 0) { text += ", "; }
                text += fields.at(index).to_string();
            }
            text += fields.size() == 1 ? ",)" : ")";
            out.set(Str{std::move(text)});
        }
    };

    /**
     * ``nothing`` implementation — a generic source of the requested output type that
     * **never ticks** (no inputs, not scheduled on start, ``eval`` never runs, so the
     * output stays perpetually invalid). Used as the rebindable placeholder for the
     * ``mesh_subscribe`` value input.
     */
    struct nothing_source
    {
        static constexpr auto name = "nothing";

        // There is no cursor, schedule or hidden state to recover. Capturing
        // the ordinary invalid output preserves this source's complete state;
        // mesh subscription placeholders rely on its stable endpoint identity.
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{
                .supported = true,
                .signature_impl = +[](const NodeBuilder &builder) {
                    manifest::CanonicalWriter writer;
                    writer.varint(1);
                    if (builder.scalars().has_value())
                    {
                        manifest::encode_manifest_scalar(writer, builder.scalars().view());
                    }
                    const auto &bytes = writer.bytes();
                    return std::string{reinterpret_cast<const char *>(bytes.data()), bytes.size()};
                },
            };
            return ops;
        }

        // ``nothing(tp)``: the type argument IS the output type.
        static void eval(TypeArg<"tp", TsVar<"O">, AutoResolve>, Out<TsVar<"O">> out)
        {
            static_cast<void>(out);  // never ticks
        }
    };

    // One translation unit per group (conversion_impl_<group>.cpp); see
    // "Registration translation units" in the operators developer guide.
    void register_conversion_scalar_overloads();
    void register_conversion_collection_overloads();
    void register_conversion_combine_overloads();

    /** Register the conversion / utility operator overloads. */
    void register_conversion_operators();
}  // namespace hgraph::stdlib

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_CONVERSION_IMPL_H
