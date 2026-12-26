// A reference whose target has expired compares as empty (TS-16, TS-23), so a
// publisher that compares before it writes can lose the withdrawal. Each case
// here publishes a reference, lets its target expire, then withdraws it: the
// follower must hear of the withdrawal once (hgraph#2124, hgl_spec#475).

#include <catch2/catch_test_macros.hpp>

#include <hgraph/lib/std/operators/collection.h>
#include <hgraph/lib/std/operators/container.h>
#include <hgraph/lib/std/operators/control.h>
#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/operators/higher_order.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/compiled_subgraph.h>
#include <hgraph/types/time_series_reference.h>

#include <array>
#include <concepts>
#include <string>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using Number   = TS<Int>;
    using Numbers  = TSD<Int, Number>;
    using RefList  = TSL<REF<Number>, 2>;
    using Growing  = TSL<REF<Number>>;
    using Refs     = TSD<Int, REF<Number>>;
    using Quote    = UnNamedTSB<Field<"bid", Number>, Field<"ask", Number>>;
    using Quotes   = TSD<Int, REF<Quote>>;

    /** Step 0 publishes the source's reference; step 1 withdraws it. The
        source's own ticks are ignored, so its target can expire in between. */
    template <typename Out_> struct Designate
    {
        static void eval(In<"source", REF<Number>, InputValidity::Unchecked> source, In<"other", REF<Number>> other,
                         In<"step", TS<Int>> step, Out<Out_> out)
        {
            if (!step.modified()) { return; }
            const auto reference = step.value() == 0 ? source.value() : TimeSeriesReference::empty(ts_type<Number>());
            if constexpr (std::same_as<Out_, REF<Number>>) { out.set(reference); }
            else if constexpr (std::same_as<Out_, RefList> || std::same_as<Out_, Growing>) { out[0].set(reference); }
            else if constexpr (std::same_as<Out_, Refs>) { out.at(Int{1}).set(reference); }
            else
            {
                static_assert(std::same_as<Out_, Quotes>);
                out.at(Int{1}).set(TimeSeriesReference::non_peered(ts_type<Quote>(), {reference, other.value()}));
            }
        }
    };

    void describe(const TSInputView &view, Str &text)
    {
        if (view.schema()->kind == TSTypeKind::TSD)
        {
            const auto dict = view.as_dict();
            for (const auto [key, child] : dict.modified_items()) { describe(child, text); }
            return;
        }
        if (view.schema()->kind == TSTypeKind::TSL)
        {
            const auto first = view.indexed_child_at(0);
            if (first.modified()) { describe(first, text); }
            return;
        }
        if (!text.empty()) { text += ","; }
        const auto  value     = view.value();
        const auto &reference = value.checked_as<TimeSeriesReference>();
        text += (reference.is_non_peered() ? reference[0] : reference).is_empty() ? "none" : "ref";
    }

    /** Evaluates only when its input ticks: what each modified reference names. */
    template <typename S> struct Follow
    {
        static void eval(In<"ts", S> ts, Out<TS<Str>> out)
        {
            Str text;
            describe(ts.base(), text);
            out.set(text);
        }
    };

    template <typename S> Port<TS<Str>> follow(Wiring &w, Port<void> ts) { return wire<Follow<S>>(w, ts.template as<S>()); }

    struct PassReference
    {
        static constexpr auto name = "withdrawal_pass_reference";
        static void eval(In<"ts", REF<Number>> ts, Out<REF<Number>> out) { out.set(ts.value()); }
    };
    struct PassBranch
    {
        static Port<REF<Number>> compose(Wiring &w, Port<REF<Number>> ts) { return wire<PassReference>(w, ts); }
    };

    /** Key 0 until step 1, which leaves the key with no value. */
    struct KeyUntilStep
    {
        static void eval(In<"step", TS<Int>> step, Out<TS<Int>> out)
        {
            if (step.value() == 0) { out.set(Int{0}); }
            else { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
        }
    };

    struct PassParts
    {
        static constexpr auto name = "withdrawal_pass_parts";
        static void eval(In<"ts", REF<TSL<Number, 2>>> ts, Out<REF<TSL<Number, 2>>> out) { out.set(ts.value()); }
    };

    template <typename S> Port<S> designate(Wiring &w, Port<Numbers> values, Port<Number> other, Port<TS<Int>> step)
    {
        auto keyed = wire<stdlib::getitem_>(w, values, Int{1}).template as<REF<Number>>();
        return wire<Designate<S>>(w, keyed, other, step);
    }

    enum class Publisher
    {
        StructuralParts, Dereference, Switch, SwitchKeyLost, ElementByIndex, ElementByPort, GetItemList, GetItemKey,
        GetAttr, IfThenElse, IfCmp,
    };

    template <Publisher P> struct Withdrawal
    {
        static Port<TS<Str>> compose(Wiring &w, Port<Numbers> values, Port<TS<Int>> step, Port<Number> other,
                                     Port<TS<Int>> zero, Port<TS<Int>> index, Port<TS<Int>> key, Port<TS<Bool>> yes)
        {
            if constexpr (P == Publisher::StructuralParts || P == Publisher::Dereference)
            {
                auto parts = stdlib::to_tsl(w, designate<REF<Number>>(w, values, other, step), wire<PassReference>(w, other));
                if constexpr (P == Publisher::StructuralParts) { return wire<Follow<REF<TSL<Number, 2>>>>(w, parts); }
                else
                {
                    auto whole = wire<PassParts>(w, parts);
                    return wire<Follow<RefList>>(w, wire<stdlib::dereference>(w, whole).template as<RefList>());
                }
            }
            else if constexpr (P == Publisher::Switch || P == Publisher::SwitchKeyLost)
            {
                constexpr bool key_lost  = P == Publisher::SwitchKeyLost;
                auto           reference = designate<REF<Number>>(w, values, other, key_lost ? zero : step);
                auto           selector  = key_lost ? wire<KeyUntilStep>(w, step) : zero;
                std::vector<SwitchBranchGraph> branches{{Value{Int{0}}, compile_subgraph<PassBranch>(w)}};
                auto selected = compiled::switch_(w, selector.erased(), std::array{reference.erased()}, std::move(branches));
                return follow<REF<Number>>(w, Port<void>{w, std::move(selected)});
            }
            else if constexpr (P == Publisher::ElementByIndex || P == Publisher::ElementByPort)
            {
                auto list = designate<Growing>(w, values, other, step);
                auto item = [&] {
                    if constexpr (P == Publisher::ElementByIndex) { return compiled::tsl_element(w, list.erased(), 0); }
                    else { return compiled::tsl_element(w, list.erased(), zero.erased()); }
                }();
                return follow<REF<Number>>(w, Port<void>{w, std::move(item)});
            }
            else if constexpr (P == Publisher::GetItemList)
            {
                auto list = designate<RefList>(w, values, other, step);
                return follow<REF<Number>>(w, wire<stdlib::getitem_>(w, list, index));
            }
            else if constexpr (P == Publisher::GetItemKey)
            {
                auto dict = designate<Refs>(w, values, other, step);
                return follow<REF<Number>>(w, wire<stdlib::getitem_>(w, dict, key));
            }
            else if constexpr (P == Publisher::GetAttr)
            {
                // It reads values, so the ask's tick wakes it, not the withdrawal.
                auto dict = designate<Quotes>(w, values, other, step);
                return follow<Refs>(w, wire<stdlib::getattr_>(w, dict, Str{"bid"}));
            }
            else if constexpr (P == Publisher::IfThenElse)
            {
                auto reference = designate<REF<Number>>(w, values, other, step);
                return follow<REF<Number>>(w, wire<stdlib::if_then_else>(w, yes, reference, other));
            }
            else
            {
                auto reference = designate<REF<Number>>(w, values, other, step);
                auto compared  = wire<stdlib::cmp_>(w, zero, zero);
                return follow<REF<Number>>(w, wire<stdlib::if_cmp>(w, compared, other, reference, other));
            }
        }
    };

    template <Publisher P> void check_withdrawn_once()
    {
        stdlib::register_standard_operators();
        // Key 1 leaves in cycle 2 and its slot is reclaimed in cycle 3, so the
        // published reference has expired before it is withdrawn in cycle 4.
        const auto source = values<Value>(dict_delta<Int, Number>({{1, 10}}), dict_delta<Int, Number>({}, {1}),
                                          dict_delta<Int, Number>({{2, 20}}), none, none, none);
        CHECK_OUTPUT(eval_node<Withdrawal<P>>(source, values<Int>(0, none, none, 1, 1, 1),
                                              values<Int>(7, none, none, 8, 9), values<Int>(0),
                                              values<Int>(0, none, none, 0), values<Int>(1, none, none, 1),
                                              values<Bool>(true)),
                     values<Str>("ref", none, none, "none", none, none));
    }
}  // namespace

TEST_CASE("a reference made of separate parts publishes an expired part's withdrawal once", "[reference][withdrawal]")
{
    SECTION("the reference") { check_withdrawn_once<Publisher::StructuralParts>(); }
    SECTION("dereference") { check_withdrawn_once<Publisher::Dereference>(); }
}

TEST_CASE("switch_ publishes an expired reference's withdrawal once", "[reference][withdrawal]")
{
    SECTION("the branch withdraws it") { check_withdrawn_once<Publisher::Switch>(); }
    SECTION("the key loses its value") { check_withdrawn_once<Publisher::SwitchKeyLost>(); }
}

TEST_CASE("list element nodes publish an expired reference's withdrawal once", "[reference][withdrawal]")
{
    SECTION("compiled, fixed index") { check_withdrawn_once<Publisher::ElementByIndex>(); }
    SECTION("compiled, ticking index") { check_withdrawn_once<Publisher::ElementByPort>(); }
    SECTION("getitem_") { check_withdrawn_once<Publisher::GetItemList>(); }
}

TEST_CASE("dictionary reads publish an expired reference's withdrawal once", "[reference][withdrawal]")
{
    SECTION("getitem_") { check_withdrawn_once<Publisher::GetItemKey>(); }
    SECTION("getattr_") { check_withdrawn_once<Publisher::GetAttr>(); }
}

TEST_CASE("value selectors publish an expired reference's withdrawal once", "[reference][withdrawal]")
{
    SECTION("if_then_else") { check_withdrawn_once<Publisher::IfThenElse>(); }
    SECTION("if_cmp") { check_withdrawn_once<Publisher::IfCmp>(); }
}
