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

#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <cstddef>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <vector>

/**
 * ``eq_`` / ``ne_`` over bundles, and ``eq_`` over dictionaries, whose elements
 * compare by the same rule (hgraph#2489).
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
            Dictionary,  ///< the keys, and the pair of elements under each key
            Float,       ///< within the tolerance of ``eq_`` over floats
            Json,
            Value,       ///< the whole value
        };

        Kind kind{Kind::Value};
        /// One plan per member, or the one plan of a dictionary's elements.
        std::vector<PairPlan> members{};
        /// The position on the right of each member, where the two bundles have
        /// their fields in different orders; empty where the positions agree.
        std::vector<std::size_t> rhs_positions{};
        /// The members stand for one whole value: a member that is missing on
        /// both sides is equal.
        bool whole{false};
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
            case TSTypeKind::TSD:
                plan.kind = PairPlan::Kind::Dictionary;
                plan.members.push_back(make_plan(*schema.element_ts()));
                return plan;
            case TSTypeKind::TS:
                if (schema.value_schema == scalar_descriptor<Float>::value_meta()) { plan.kind = PairPlan::Kind::Float; }
                else if (json_tree::is_json_ts(&schema)) { plan.kind = PairPlan::Kind::Json; }
                return plan;
            default: return plan;
        }
    }

    /** For each field of ``lhs`` the position of the field of that name in
        ``rhs``, empty when they are the same positions. */
    [[nodiscard]] inline std::vector<std::size_t> positions_by_name(const TSValueTypeMetaData &lhs,
                                                                    const TSValueTypeMetaData &rhs)
    {
        if (lhs.field_count() != rhs.field_count())
        {
            throw std::invalid_argument("eq_: two bundles of one declared type have different fields");
        }
        ankerl::unordered_dense::map<std::string_view, std::size_t> by_name;
        for (std::size_t index = 0; index < rhs.field_count(); ++index)
        {
            by_name.emplace(rhs.fields()[index].name, index);
        }
        std::vector<std::size_t> positions;
        positions.reserve(lhs.field_count());
        bool same = true;
        for (std::size_t index = 0; index < lhs.field_count(); ++index)
        {
            const auto found = by_name.find(lhs.fields()[index].name);
            if (found == by_name.end())
            {
                throw std::invalid_argument("eq_: two bundles of one declared type have different fields");
            }
            positions.push_back(found->second);
            same = same && found->second == index;
        }
        if (same) { positions.clear(); }
        return positions;
    }

    /** The plan for two schemas that a declaration makes one type. They can
        differ in the names of their bundles and the order of the fields, which
        pair by name. ``whole``: inside a value that is compared whole. */
    [[nodiscard]] inline PairPlan make_plan_by_name(const TSValueTypeMetaData &lhs, const TSValueTypeMetaData &rhs,
                                                    bool whole = false)
    {
        if (&lhs == &rhs) { return whole ? PairPlan{} : make_plan(lhs); }
        PairPlan plan;
        switch (lhs.kind)
        {
            case TSTypeKind::TSB:
                plan.kind          = PairPlan::Kind::Members;
                plan.whole         = whole || !compares_by_member(lhs);
                plan.rhs_positions = positions_by_name(lhs, rhs);
                plan.members.reserve(lhs.field_count());
                for (std::size_t index = 0; index < lhs.field_count(); ++index)
                {
                    const auto position = plan.rhs_positions.empty() ? index : plan.rhs_positions[index];
                    plan.members.push_back(
                        make_plan_by_name(*lhs.fields()[index].type, *rhs.fields()[position].type, plan.whole));
                }
                return plan;
            case TSTypeKind::TSL:
                if (!is_fixed_list(lhs)) { return plan; }
                plan.kind  = PairPlan::Kind::Members;
                plan.whole = whole || !has_equality(lhs);
                plan.members.assign(lhs.fixed_size(),
                                    make_plan_by_name(*lhs.element_ts(), *rhs.element_ts(), plan.whole));
                return plan;
            case TSTypeKind::TSD:
                plan.kind = PairPlan::Kind::Dictionary;
                plan.members.push_back(make_plan_by_name(*lhs.element_ts(), *rhs.element_ts(), whole));
                return plan;
            default: return whole ? plan : make_plan(lhs);
        }
    }

    [[nodiscard]] inline std::optional<bool> compare(const PairPlan &plan, const TSInputView &lhs,
                                                     const TSInputView &rhs);

    /** Whether two dictionaries have the same keys and equal elements under
        each. A pair of elements without an answer is a difference, as released
        hgraph's ``default(eq_(l, r), False)`` per key makes it (hgraph#2489).
        Linear in the size of the dictionary. */
    [[nodiscard]] inline bool dictionaries_equal(const PairPlan &element, const TSDInputView &lhs,
                                                 const TSDInputView &rhs)
    {
        if (lhs.size() != rhs.size()) { return false; }
        for (const auto [key, lhs_child] : lhs.items())
        {
            const auto slot = rhs.find_slot(key);
            if (slot == TS_DATA_NO_CHILD_ID) { return false; }
            if (!compare(element, lhs_child, rhs.at_slot(slot)).value_or(false)) { return false; }
        }
        return true;
    }

    /** The answer for one pair, empty when it has none: a side is unbound or
        has no value, or no member pair has both sides. A pair without members,
        such as two zero-length lists, is equal. Once one member pair has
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
                // No member can be missing or differ: two published ones are equal (hgraph#2600).
                if (plan.members.empty()) { return left && right ? std::optional{true} : std::nullopt; }
                if (plan.whole && (!left || !right)) { return std::nullopt; }
                bool answered = plan.whole, equal = true;
                for (std::size_t index = 0; index < plan.members.size(); ++index)
                {
                    const auto lhs_member = lhs.indexed_child_at(index);
                    const auto rhs_member =
                        rhs.indexed_child_at(plan.rhs_positions.empty() ? index : plan.rhs_positions[index]);
                    if (plan.whole && !lhs_member.valid() && !rhs_member.valid()) { continue; }
                    const auto member = compare(plan.members[index], lhs_member, rhs_member);
                    answered = answered || member.has_value();
                    equal    = equal && member.value_or(false);
                    if (answered && !equal) { return false; }
                }
                if (!answered) { return std::nullopt; }
                return equal;
            }
            case PairPlan::Kind::Dictionary:
                if (!left && !right) { return true; }
                return dictionaries_equal(plan.members.front(), lhs.as_dict(), rhs.as_dict());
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
     * There is no result while either operand has no value: one behind an empty
     * reference, or one that never ticked, dictionary fields or not
     * (hgraph#2565). Each evaluation reads every member until a difference is
     * found, so it is linear in the size of the bundle.
     */
    struct eq_tsb
    {
        static constexpr auto name = "eq_tsb";

        static bool requires_(const ResolutionMap &, OperatorCallContext context) { return compares_bundles(context); }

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

        static void eval(In<"lhs", TsVar<"L">> lhs, In<"rhs", TsVar<"R">> rhs, State<PairPlan> plan, Out<TS<Bool>> out)
        {
            const TSInputView &left  = lhs;
            const TSInputView &right = rhs;
            if (left.schema() != right.schema())
            {
                out.set(false);
                return;
            }
            if (const auto equal = compare(plan.get(), left, right)) { out.set(*equal); }
        }
    };

    /**
     * ``eq_`` over two TSBs that a list declares as one type, such as an unnamed
     * bundle beside a named one (hgraph#2549). It binds each bundle as the type
     * it has and pairs the fields by name. Checkpoints sign a node's name and
     * the types it binds, so with those of ``eq_tsb`` an image of 0.9.41, which
     * had ``eq_tsb`` here, still loads (hgraph#2634): do not change either.
     */
    struct eq_tsb_by_name
    {
        static constexpr auto name = eq_tsb::name;

        static const NodeCheckpointOps &checkpoint_ops() noexcept { return eq_tsb::checkpoint_ops(); }

        static void start(In<"lhs", TsVar<"L">, InputValidity::Unchecked> lhs,
                          In<"rhs", TsVar<"R">, InputValidity::Unchecked> rhs, State<PairPlan> plan)
        {
            const TSInputView &left  = lhs;
            const TSInputView &right = rhs;
            plan.set(make_plan_by_name(*left.schema(), *right.schema()));
        }

        static void eval(In<"lhs", TsVar<"L">> lhs, In<"rhs", TsVar<"R">> rhs, State<PairPlan> plan, Out<TS<Bool>> out)
        {
            if (const auto equal = compare(plan.get(), lhs, rhs)) { out.set(*equal); }
        }
    };

    /**
     * ``eq_`` over two TSDs. There is no result until one of them has ticked,
     * possibly to empty; one that never ticked then compares as an empty one.
     */
    struct eq_tsd
    {
        static constexpr auto name = "eq_tsd";
        static constexpr bool schedule_on_start = true;

        // As for eq_tsb: ``start`` makes the plan again.
        static const NodeCheckpointOps &checkpoint_ops() noexcept { return eq_tsb::checkpoint_ops(); }

        static void start(In<"lhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> lhs,
                          State<PairPlan> plan)
        {
            const TSDInputView &left = lhs;
            plan.set(make_plan(*left.schema()));
        }

        static void eval(In<"lhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> lhs,
                         In<"rhs", TSD<ScalarVar<"K">, TsVar<"V">>, InputValidity::Unchecked> rhs,
                         State<PairPlan> plan, Out<TS<Bool>> out)
        {
            if (!lhs.valid() && !rhs.valid()) { return; }
            out.set(dictionaries_equal(plan.get().members.front(), lhs, rhs));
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
