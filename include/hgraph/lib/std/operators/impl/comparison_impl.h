#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_COMPARISON_IMPL_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_COMPARISON_IMPL_H

#include <hgraph/lib/std/lifted_kernels.h>
#include <hgraph/lib/std/operators/comparison.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>   // eq_ / ne_ / lt_ / ...
#include <hgraph/types/operator_type_resolution.h>
#include <hgraph/lib/std/operators/control.h>
#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/operators/higher_order.h>
#include <hgraph/lib/std/operators/json.h>
#include <hgraph/lib/std/operators/impl/tsb_itemwise_impl.h>
#include <hgraph/lib/std/operators/impl/tsl_itemwise_impl.h>
#include <hgraph/lib/std/operators/logical.h>
#include <hgraph/types/detail/active_usage.h>
#include <hgraph/types/detail/declared_source.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/lift.h>
#include <hgraph/types/subgraph_wiring.h>
#include <cmath>
#include <limits>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph::stdlib
{
    using namespace hgraph::operator_type_resolution;

    /**
     * Implementations + registration for the comparison operators. The abstract markers
     * are in ``<hgraph/lib/std/operators/comparison.h>``; this file provides the concrete
     * overloads and ``register_comparison_operators`` to register them.
     */

    template <typename Operator, template <typename...> class Kernel>
    inline void register_ordered_same_scalar_comparisons()
    {
        register_overload<Operator, lift<Kernel<Int>>>();
        register_overload<Operator, lift<Kernel<Float>>>();
        register_overload<Operator, lift<Kernel<Str>>>();
        register_overload<Operator, lift<Kernel<Date>>>();
        register_overload<Operator, lift<Kernel<DateTime>>>();
        register_overload<Operator, lift<Kernel<TimeDelta>>>();
    }

    template <typename Operator, template <typename...> class Kernel>
    inline void register_mixed_numeric_comparisons()
    {
        register_overload<Operator, lift<Kernel<Int, Float>>>();
        register_overload<Operator, lift<Kernel<Float, Int>>>();
    }

    template <typename L, typename R>
    struct eq_numeric_epsilon
    {
        static constexpr auto name = "eq_numeric_epsilon";

        static auto defaults()
        {
            return std::tuple{arg<"epsilon">(Float{1e-10})};
        }

        static void eval(In<"lhs", TS<L>> lhs, In<"rhs", TS<R>> rhs, Scalar<"epsilon", Float> epsilon,
                         Out<TS<Bool>> out)
        {
            const Float diff = static_cast<Float>(rhs.value()) - static_cast<Float>(lhs.value());
            const Float eps  = epsilon.value();
            out.set(-eps <= diff && diff <= eps);
        }
    };

    namespace comparison_impl_detail
    {
        /** One element pair of a structural ``eq_``. A dictionary that has
            never ticked compares as an empty one, as in released hgraph, so a
            pair of dictionaries always has an answer. */
        [[nodiscard]] inline WiringArg element_equality(Wiring &w, Port<TS<Bool>> equal,
                                                        const TSValueTypeMetaData *element)
        {
            if (element != nullptr && element->kind == TSTypeKind::TSD)
            {
                equal = wire<default_>(w, equal, wire<const_, TS<Bool>>(w, Bool{true})).template as<TS<Bool>>();
            }
            WiringArg arg;
            arg.kind = WiringArg::Kind::TimeSeries;
            arg.port = equal.erased();
            return arg;
        }

        /** Released hgraph's ``all_(*(eq_(a, b) for ...))``: no result until one
            pair has both sides, and from then on a pair without a result, on
            one side or on both, counts as unequal (hgraph#2473). */
        [[nodiscard]] inline Port<TS<Bool>> all_elements_equal(Wiring &w, const std::vector<WiringArg> &equalities)
        {
            return wire_operator(w, all_::name, {equalities.data(), equalities.size()}, true)
                .output.template as<TS<Bool>>();
        }

        struct eq_tsl
        {
            static constexpr auto name = "eq_tsl";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return same_fixed_tsl_size(context, 0, 1);
            }

            static Port<TS<Bool>> compose(Wiring &w,
                                          NamedPort<"lhs", TSL<TsVar<"L">, SIZE<"N">>> lhs,
                                          NamedPort<"rhs", TSL<TsVar<"R">, SIZE<"N">>> rhs)
            {
                const TSValueTypeMetaData *schema = time_series_schema(lhs.erased());
                const WiringPortRef pairs = wire<map_>(w, fn<eq_>(), lhs, rhs).erased();
                std::vector<WiringArg> equalities;
                equalities.reserve(schema->fixed_size());
                for (std::size_t index = 0; index < schema->fixed_size(); ++index)
                {
                    equalities.push_back(element_equality(
                        w,
                        Port<TS<Bool>>{w, subgraph_wiring_detail::tsl_element_ref(pairs, index, ts_type<TS<Bool>>())},
                        schema->element_ts()));
                }
                return all_elements_equal(w, equalities);
            }
        };

        struct ne_tsl
        {
            static constexpr auto name = "ne_tsl";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return same_fixed_tsl_size(context, 0, 1);
            }

            static Port<TS<Bool>> compose(Wiring &w,
                                          NamedPort<"lhs", TSL<TsVar<"L">, SIZE<"N">>> lhs,
                                          NamedPort<"rhs", TSL<TsVar<"R">, SIZE<"N">>> rhs)
            {
                return wire<not_, TS<Bool>>(w, wire<eq_, TS<Bool>>(w, lhs, rhs));
            }
        };

        /** ``eq_`` over two TSBs of one schema, field by field. */
        struct eq_tsb
        {
            static constexpr auto name = "eq_tsb_fields";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return tsb_itemwise_impl_detail::compares_by_field(context);
            }

            static Port<TS<Bool>> compose(Wiring &w, NamedPort<"lhs", TsVar<"L">> lhs, NamedPort<"rhs", TsVar<"R">> rhs)
            {
                using graph_wiring_detail::declared_source;
                using tsb_itemwise_impl_detail::project_field;
                const WiringPortRef        left   = lhs.erased();
                const WiringPortRef        right  = rhs.erased();
                const TSValueTypeMetaData *schema = time_series_schema(left);
                std::vector<WiringArg>     equalities;
                equalities.reserve(schema->field_count());
                for (std::size_t index = 0; index < schema->field_count(); ++index)
                {
                    // A field of an assembled bundle has the type of the port it was
                    // assembled from: compare the types the bundle declares (hgraph#2553).
                    const TSValueTypeMetaData *field = time_series_schema(schema->fields()[index].type);
                    WiringPortRef left_field  = declared_source(w, field, project_field(w, left, *schema, index));
                    WiringPortRef right_field = declared_source(w, field, project_field(w, right, *schema, index));
                    // A pair that is passive() on both sides must still be compared: its
                    // result is what the other fields then sample.
                    const bool passive = left_field.is_passive_usage() && right_field.is_passive_usage();
                    if (passive)
                    {
                        left_field  = active_usage(std::move(left_field));
                        right_field = active_usage(std::move(right_field));
                    }
                    auto equal = wire<eq_, TS<Bool>>(w, Port<void>{w, std::move(left_field)},
                                                     Port<void>{w, std::move(right_field)});
                    WiringArg equality = element_equality(w, equal, field);
                    if (passive) { equality.port = equality.port.with_arg_tag(WiringPortRef::ArgTag::Passive); }
                    equalities.push_back(std::move(equality));
                }
                return all_elements_equal(w, equalities);
            }
        };

        /** ``ne_`` over two TSBs of one schema: the negation of ``eq_tsb``. */
        struct ne_tsb
        {
            static constexpr auto name = "ne_tsb";

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                return tsb_itemwise_impl_detail::compares_by_field(context);
            }

            static Port<TS<Bool>> compose(Wiring &w, NamedPort<"lhs", TsVar<"L">> lhs, NamedPort<"rhs", TsVar<"R">> rhs)
            {
                return wire<not_, TS<Bool>>(w, wire<eq_, TS<Bool>>(w, lhs, rhs));
            }
        };
    }  // namespace comparison_impl_detail

    namespace comparison_impl_detail
    {
        /**
         * The GENERIC same-schema comparisons over erased value equality /
         * ordering (the value ops' equals/compare) — the fallback that
         * covers container scalars (tuple / frozenset / map / ...). Typed
         * overloads outrank these (~T generics rank below concrete).
         */
        struct eq_any_impl
        {
            static constexpr auto name = "eq_any";

            static void start(In<"lhs", TS<ScalarVar<"T">>, InputValidity::Unchecked> lhs,
                              State<Bool> is_json)
            {
                // is_json_ts probes TypeRegistry::json() behind the counted
                // registry mutex; the schema is wiring-fixed, so resolve the
                // branch once (lock-free per-tick ruling).
                is_json.set(Bool{json_tree::is_json_ts(lhs.base().schema())});
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"T">>> rhs,
                             State<Bool> is_json, Out<TS<Bool>> out)
            {
                if (is_json.get())
                {
                    out.set(json_tree::equals(lhs.base().value(), rhs.base().value()));
                    return;
                }
                out.set(lhs.base().value().equals(rhs.base().value()));
            }
        };

        struct ne_any_impl
        {
            static constexpr auto name = "ne_any";

            static void start(In<"lhs", TS<ScalarVar<"T">>, InputValidity::Unchecked> lhs,
                              State<Bool> is_json)
            {
                // is_json_ts probes TypeRegistry::json() behind the counted
                // registry mutex; the schema is wiring-fixed, so resolve the
                // branch once (lock-free per-tick ruling).
                is_json.set(Bool{json_tree::is_json_ts(lhs.base().schema())});
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"T">>> rhs,
                             State<Bool> is_json, Out<TS<Bool>> out)
            {
                if (is_json.get())
                {
                    out.set(!json_tree::equals(lhs.base().value(), rhs.base().value()));
                    return;
                }
                out.set(!lhs.base().value().equals(rhs.base().value()));
            }
        };

        struct cmp_any_impl
        {
            static constexpr auto name = "cmp_any";

            static void start(In<"lhs", TS<ScalarVar<"T">>, InputValidity::Unchecked> lhs,
                              State<Bool> is_json)
            {
                // is_json_ts probes TypeRegistry::json() behind the counted
                // registry mutex; the schema is wiring-fixed, so resolve the
                // branch once (lock-free per-tick ruling).
                is_json.set(Bool{json_tree::is_json_ts(lhs.base().schema())});
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"T">>> rhs,
                             State<Bool> is_json, Out<TS<CmpResult>> out)
            {
                if (is_json.get())
                {
                    if (json_tree::equals(lhs.base().value(), rhs.base().value()))
                    {
                        out.set(CmpResult::EQ);
                        return;
                    }
                    const auto order = json_tree::compare(lhs.base().value(), rhs.base().value());
                    out.set(order == std::partial_ordering::less ? CmpResult::LT : CmpResult::GT);
                    return;
                }
                // equals() first: container compare may report equivalence
                // for unequal values (e.g. same-size maps).
                if (lhs.base().value().equals(rhs.base().value()))
                {
                    out.set(CmpResult::EQ);
                    return;
                }
                const auto order = lhs.base().value().compare(rhs.base().value());
                out.set(order == std::partial_ordering::less ? CmpResult::LT : CmpResult::GT);
            }
        };
    }  // namespace comparison_impl_detail

    namespace comparison_impl_detail
    {
        /** Running (unary) extremum: ticks only when the running value improves. */
        template <bool Min>
        struct running_extremum_impl
        {
            static constexpr auto name = Min ? "min_unary" : "max_unary";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                // Container scalars take the PER-TICK collection aggregate
                // (min over the container's values), not the running form.
                const auto *meta = resolution.find_scalar("T");
                if (meta == nullptr) { return false; }
                switch (meta->value_kind())
                {
                    case ValueTypeKind::Map:
                    case ValueTypeKind::Set:
                    case ValueTypeKind::List:
                    case ValueTypeKind::Tuple: return false;
                    default: return true;
                }
            }

            static void eval(In<"ts", TS<ScalarVar<"T">>> ts, Out<TS<ScalarVar<"T">>> out)
            {
                const ValueView value = ts.base().value();
                if (!out.valid())
                {
                    out.apply(value);
                    return;
                }
                const auto order = value.compare(out.value());
                if ((Min && order == std::partial_ordering::less) ||
                    (!Min && order == std::partial_ordering::greater))
                {
                    out.apply(value);
                }
            }
        };

        /** STRICT binary extremum over ENUM scalars: ordering follows the
            members' ASSIGNED values (the enum ops' compare — hgraph's
            min_enum_binary; typed numeric kernels own the other scalars). */
        template <bool Min>
        struct enum_extremum_impl
        {
            static constexpr auto name = Min ? "min_enum" : "max_enum";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *meta = resolution.find_scalar("T");
                return meta != nullptr && meta->is_enum();
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"T">>> rhs,
                             Out<TS<ScalarVar<"T">>> out)
            {
                const auto order    = lhs.base().value().compare(rhs.base().value());
                const bool pick_lhs = Min ? order != std::partial_ordering::greater
                                          : order != std::partial_ordering::less;
                out.apply(pick_lhs ? lhs.base().value() : rhs.base().value());
            }
        };

        /** Ordering comparisons over ENUM scalars (assigned-value order). */
        template <int Op>   // 0 lt, 1 le, 2 gt, 3 ge
        struct enum_ordering_impl
        {
            static constexpr auto name = Op == 0   ? "lt_enum"
                                         : Op == 1 ? "le_enum"
                                         : Op == 2 ? "gt_enum"
                                                   : "ge_enum";

            static bool requires_(const ResolutionMap &resolution, OperatorCallContext)
            {
                const auto *meta = resolution.find_scalar("T");
                return meta != nullptr && meta->is_enum();
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>> lhs, In<"rhs", TS<ScalarVar<"T">>> rhs,
                             Out<TS<Bool>> out)
            {
                const auto order = lhs.base().value().compare(rhs.base().value());
                switch (Op)
                {
                    case 0: out.set(order == std::partial_ordering::less); break;
                    case 1: out.set(order != std::partial_ordering::greater); break;
                    case 2: out.set(order == std::partial_ordering::greater); break;
                    default: out.set(order != std::partial_ordering::less); break;
                }
            }
        };

        /** NON-STRICT binary extremum: a single valid side passes through. */
        template <bool Min>
        struct nonstrict_extremum_impl
        {
            static constexpr auto name = Min ? "min_nonstrict" : "max_nonstrict";

            static auto defaults()
            {
                return std::tuple{arg<"__strict__">(Bool{true})};
            }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                const auto *strict = context.scalar_as<Bool>("__strict__");
                return strict != nullptr && !*strict;
            }

            static void eval(In<"lhs", TS<ScalarVar<"T">>, InputValidity::Unchecked> lhs,
                             In<"rhs", TS<ScalarVar<"T">>, InputValidity::Unchecked> rhs,
                             Scalar<"__strict__", Bool> strict, Out<TS<ScalarVar<"T">>> out)
            {
                static_cast<void>(strict);
                const bool lhs_ok = lhs.valid();
                const bool rhs_ok = rhs.valid();
                if (!lhs_ok && !rhs_ok) { return; }
                if (lhs_ok && rhs_ok)
                {
                    const auto order = lhs.base().value().compare(rhs.base().value());
                    const bool pick_lhs = Min ? order != std::partial_ordering::greater
                                              : order != std::partial_ordering::less;
                    out.apply(pick_lhs ? lhs.base().value() : rhs.base().value());
                    return;
                }
                out.apply(lhs_ok ? lhs.base().value() : rhs.base().value());
            }
        };

        /** N-ary extremum (>2 args): a fold of binary applications. */
        template <bool Min>
        struct multi_extremum_impl
        {
            static constexpr auto name = Min ? "min_multi" : "max_multi";

            static auto defaults()
            {
                return std::tuple{arg<"__strict__">(Bool{true})};
            }

            static bool requires_(const ResolutionMap &, OperatorCallContext context)
            {
                // Count TIME-SERIES args only (normalisation injects the
                // defaulted kw-only scalar): binary overloads own pairs.
                std::size_t ts_count = 0;
                for (const WiringArg &arg : context.args)
                {
                    if (arg.kind == WiringArg::Kind::TimeSeries) { ++ts_count; }
                }
                return ts_count > 2;
            }

            static void resolve_default_types(ResolutionMap &resolution, OperatorCallContext context)
            {
                // The result type is the (shared) argument type - the FIRST
                // time-series arg (normalisation places defaulted kw-only
                // scalars ahead of the variadic tail).
                for (const WiringArg &arg : context.args)
                {
                    if (arg.kind == WiringArg::Kind::TimeSeries)
                    {
                        higher_order_impl_detail::bind_graph_output(resolution, arg.port.schema, "O");
                        break;
                    }
                }
            }

            static WiringPortRef compose(Wiring &w, VarIn<"ts", TsVar<"TS">> ts, Scalar<"__strict__", Bool> strict)
            {
                constexpr std::string_view op = Min ? "min_" : "max_";
                WiringPortRef acc = ts[0];
                for (std::size_t index = 1; index < ts.size(); ++index)
                {
                    WiringArg lhs_arg;
                    lhs_arg.kind = WiringArg::Kind::TimeSeries;
                    lhs_arg.port = acc;
                    WiringArg rhs_arg;
                    rhs_arg.kind = WiringArg::Kind::TimeSeries;
                    rhs_arg.port = ts[index];
                    if (strict.value())
                    {
                        std::array<WiringArg, 2> pair{lhs_arg, rhs_arg};
                        acc = wire_operator(w, op, pair).output.erased();
                    }
                    else
                    {
                        WiringArg strict_arg;
                        strict_arg.kind         = WiringArg::Kind::Scalar;
                        strict_arg.scalar_value = Value{Bool{false}};
                        strict_arg.scalar_meta  = strict_arg.scalar_value.schema();
                        strict_arg.name         = "__strict__";
                        std::array<WiringArg, 3> triple{lhs_arg, rhs_arg, strict_arg};
                        acc = wire_operator(w, op, triple).output.erased();
                    }
                }
                return acc;
            }
        };
    }  // namespace comparison_impl_detail

    // One translation unit per group (comparison_impl_<group>.cpp); see
    // "Registration translation units" in the operators developer guide.
    void register_comparison_equality_overloads();
    void register_comparison_ordering_overloads();
    void register_comparison_extremum_overloads();

    /** Register the comparison operator overloads. */
    void register_comparison_operators();
}  // namespace hgraph::stdlib

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_COMPARISON_IMPL_H
