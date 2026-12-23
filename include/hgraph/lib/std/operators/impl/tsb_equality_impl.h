#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_TSB_EQUALITY_IMPL_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_TSB_EQUALITY_IMPL_H

#include <hgraph/lib/std/operators/comparison.h>
#include <hgraph/lib/std/operators/impl/collection_impl.h>
#include <hgraph/lib/std/operators/json.h>
#include <hgraph/lib/std/operators/logical.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/operator_type_resolution.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>

#include <algorithm>
#include <cstddef>
#include <optional>
#include <string_view>
#include <vector>

/**
 * ``eq_`` / ``ne_`` over bundles.
 *
 * One node compares the two bundles member by member. It is not a graph of one
 * ``eq_`` per field on purpose (hgraph#2553): binding the bundle whole is what
 * makes the fields the declared types, whatever ports it was assembled from
 * (an unnamed or reordered bundle, ``TS[T]`` for ``TS[Optional[T]]``, a
 * ``REF``), and what lets a ``passive()`` member be sampled when another member
 * ticks. A field wired on its own has neither.
 */
namespace hgraph::stdlib::tsb_equality_detail
{
    using namespace hgraph::operator_type_resolution;

    /** How one pair of time-series compares. Built once at start: the per-tick
        path neither inspects schemas nor touches the registry. */
    struct PairPlan
    {
        enum class Kind
        {
            Members,     ///< a bundle or fixed list: every member pair
            Dictionary,
            Float,       ///< within the tolerance of ``eq_`` over floats
            Json,
            Value,       ///< the whole value
        };

        Kind                  kind{Kind::Value};
        std::vector<PairPlan> members{};
    };

    [[nodiscard]] inline bool is_fixed_list(const TSValueTypeMetaData &schema) noexcept
    {
        return schema.kind == TSTypeKind::TSL && !schema.is_unbounded_tsl();
    }

    /** Whether ``eq_`` compares two time-series of ``schema``. It does not
        compare windows, signals and growing lists, nor fixed lists of them. */
    [[nodiscard]] inline bool has_equality(const TSValueTypeMetaData &schema) noexcept
    {
        const TSValueTypeMetaData *type = &schema;
        while (is_fixed_list(*type)) { type = type->element_ts(); }
        return type->kind != TSTypeKind::TSW && type->kind != TSTypeKind::SIGNAL && type->kind != TSTypeKind::TSL;
    }

    /** A bundle compares by member when every field has an ``eq_``; otherwise
        its whole value is compared, where a field missing on both sides is
        equal (parity_matrix.rst). */
    [[nodiscard]] inline bool compares_by_member(const TSValueTypeMetaData &bundle) noexcept
    {
        for (std::size_t index = 0; index < bundle.field_count(); ++index)
        {
            if (!has_equality(*bundle.fields()[index].type)) { return false; }
        }
        return true;
    }

    [[nodiscard]] inline PairPlan make_plan(const TSValueTypeMetaData &schema)
    {
        PairPlan plan;
        switch (schema.kind)
        {
            case TSTypeKind::TSB:
                if (!compares_by_member(schema)) { return plan; }
                plan.kind = PairPlan::Kind::Members;
                plan.members.reserve(schema.field_count());
                for (std::size_t index = 0; index < schema.field_count(); ++index)
                {
                    plan.members.push_back(make_plan(*schema.fields()[index].type));
                }
                return plan;
            case TSTypeKind::TSL:
                if (!has_equality(schema)) { return plan; }
                plan.kind = PairPlan::Kind::Members;
                plan.members.assign(schema.fixed_size(), make_plan(*schema.element_ts()));
                return plan;
            case TSTypeKind::TSD: plan.kind = PairPlan::Kind::Dictionary; return plan;
            case TSTypeKind::TS:
                if (schema.value_schema == scalar_descriptor<Float>::value_meta()) { plan.kind = PairPlan::Kind::Float; }
                else if (json_tree::is_json_ts(&schema)) { plan.kind = PairPlan::Kind::Json; }
                return plan;
            default: return plan;
        }
    }

    /** Whether a comparison of ``schema`` has an answer before anything ticks:
        a dictionary that has never ticked compares as an empty one. */
    [[nodiscard]] inline bool answers_at_start(const TSValueTypeMetaData &schema) noexcept
    {
        if (schema.kind == TSTypeKind::TSD) { return true; }
        if (is_fixed_list(schema)) { return schema.fixed_size() > 0 && answers_at_start(*schema.element_ts()); }
        if (schema.kind != TSTypeKind::TSB || !compares_by_member(schema)) { return false; }
        for (std::size_t index = 0; index < schema.field_count(); ++index)
        {
            if (answers_at_start(*schema.fields()[index].type)) { return true; }
        }
        return false;
    }

    /** The answer for one pair, empty when it has none: a side is unbound or
        has no value, or no member pair has both sides. Once one member pair has
        an answer, a pair without one, on one side or on both, is a difference
        (hgraph#2473). */
    [[nodiscard]] inline std::optional<bool> compare(const PairPlan &plan, const TSInputView &lhs,
                                                     const TSInputView &rhs)
    {
        const bool left = lhs.valid(), right = rhs.valid();
        switch (plan.kind)
        {
            case PairPlan::Kind::Members:
            {
                // An unbound side has no members to read (hgraph#2561).
                if (!lhs.bound() || !rhs.bound()) { return std::nullopt; }
                bool answered = false, equal = true;
                for (std::size_t index = 0; index < plan.members.size(); ++index)
                {
                    const auto member = compare(plan.members[index], lhs.indexed_child_at(index),
                                                rhs.indexed_child_at(index));
                    answered = answered || member.has_value();
                    equal    = equal && member.value_or(false);
                    if (answered && !equal) { return false; }
                }
                if (!answered) { return std::nullopt; }
                return equal;
            }
            case PairPlan::Kind::Dictionary:
                if (!left && !right) { return true; }
                return collection_impl_detail::tsd_equal(lhs.as_dict(), rhs.as_dict());
            case PairPlan::Kind::Float:
            {
                if (!left || !right) { return std::nullopt; }
                const Float a = lhs.value().checked_as<Float>(), b = rhs.value().checked_as<Float>();
                const Float diff = a - b;
                return a == b || (-1e-10 <= diff && diff <= 1e-10);
            }
            case PairPlan::Kind::Json:
                if (!left || !right) { return std::nullopt; }
                return json_tree::equals(lhs.value(), rhs.value());
            case PairPlan::Kind::Value:
                if (!left || !right) { return std::nullopt; }
                return lhs.value().equals(rhs.value());
        }
        return std::nullopt;
    }
}  // namespace hgraph::stdlib::tsb_equality_detail

namespace hgraph::static_schema_detail
{
    template <>
    struct scalar_name<stdlib::tsb_equality_detail::PairPlan>
    {
        static constexpr std::string_view value{"stdlib.tsb_equality_plan"};
    };
}  // namespace hgraph::static_schema_detail

namespace hgraph::stdlib::tsb_equality_detail
{
    [[nodiscard]] inline bool compares_bundles(OperatorCallContext context)
    {
        return context.args.size() == 2 && time_series_arg_matches<AnyTSB>(context, 0) &&
               time_series_arg_matches<AnyTSB>(context, 1);
    }

    /**
     * ``eq_`` over two TSBs. Bundles of different schemas are never equal.
     * Each evaluation reads every member until a difference is found, so it is
     * linear in the size of the bundle. ``AtStart`` evaluates once at start as
     * well, for the bundles that have an answer before anything ticks.
     */
    template <bool AtStart>
    struct eq_tsb
    {
        static constexpr auto name              = AtStart ? "eq_tsb_with_dictionary" : "eq_tsb";
        static constexpr bool schedule_on_start = AtStart;

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            if (!compares_bundles(context)) { return false; }
            const TSValueTypeMetaData *lhs = time_series_schema_at(context, 0);
            return (lhs == time_series_schema_at(context, 1) && answers_at_start(*lhs)) == AtStart;
        }

        // The plan is derived: ``start`` makes it from the schema again, so a
        // checkpoint has nothing to save for this node (hgraph#2568).
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{.supported = true};
            return ops;
        }

        static void start(In<"lhs", TsVar<"L">, InputValidity::Unchecked> lhs, State<PairPlan> plan)
        {
            const TSInputView &left = lhs;
            plan.set(make_plan(*left.schema()));
        }

        static void eval(In<"lhs", TsVar<"L">, InputValidity::Unchecked> lhs,
                         In<"rhs", TsVar<"R">, InputValidity::Unchecked> rhs, State<PairPlan> plan, Out<TS<Bool>> out)
        {
            const TSInputView &left  = lhs;
            const TSInputView &right = rhs;
            if (left.schema() != right.schema())
            {
                if (left.valid() && right.valid()) { out.set(false); }
                return;
            }
            if (const auto equal = compare(plan.get(), left, right)) { out.set(*equal); }
        }
    };

    /** ``ne_`` over two TSBs: the negation of ``eq_``. */
    struct ne_tsb
    {
        static constexpr auto name = "ne_tsb";

        static bool requires_(const ResolutionMap &, OperatorCallContext context) { return compares_bundles(context); }

        static Port<TS<Bool>> compose(Wiring &w, NamedPort<"lhs", TsVar<"L">> lhs, NamedPort<"rhs", TsVar<"R">> rhs)
        {
            return wire<not_, TS<Bool>>(w, wire<eq_, TS<Bool>>(w, lhs, rhs));
        }
    };
}  // namespace hgraph::stdlib::tsb_equality_detail

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_TSB_EQUALITY_IMPL_H
