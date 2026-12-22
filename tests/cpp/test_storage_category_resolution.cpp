// ``Owned<>`` and ``Shared<>`` say how a value is stored and are not part of its
// type. ``wire<X>`` (the static unifier) and an operator overload (the runtime
// matcher) must therefore resolve a stored payload as its type, and agree
// (hgraph#2285; writing_nodes.rst, "The matcher and unifier contract").

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>

#include <type_traits>

namespace
{
    using namespace hgraph;

    using Base    = NominalBundle<"tests.hgraph2285", "Base", false, BundleParents<>, BundleArguments<>, Field<"x", Int>>;
    using Derived = NominalBundle<"tests.hgraph2285", "Derived", false, BundleParents<Base>, BundleArguments<>, Field<"x", Int>>;
    template <typename A>
    using Box = NominalBundle<"tests.hgraph2285", "Box", false, BundleParents<>, BundleArguments<A>, Field<"a", A>>;
    using T   = ScalarVar<"T">;

    struct start_node
    {
        static constexpr auto name              = "start_node";
        static constexpr bool schedule_on_start = true;
        static void           eval(Out<TS<Int>>) {}
    };
    template <typename S>
    struct source_node
    {
        static constexpr auto name = "source_node";
        static void           eval(In<"start", TS<Int>>, Out<S>) {}
    };
    template <typename TIn, typename TOut>
    struct unary_node
    {
        static constexpr auto name = "unary_node";
        static void           eval(In<"a", TIn>, Out<TOut>) {}
    };
    template <typename TLhs, typename TRhs, typename TOut>
    struct binary_node
    {
        static constexpr auto name = "binary_node";
        static void           eval(In<"a", TLhs>, In<"b", TRhs>, Out<TOut>) {}
    };
    struct unary_op : Operator<"hgraph2285_unary", In<"a", TsVar<"A">>, Out<TsVar<"O">>>
    {
    };
    struct binary_op : Operator<"hgraph2285_binary", In<"a", TsVar<"A">>, In<"b", TsVar<"B">>, Out<TsVar<"O">>>
    {
    };

    template <typename X, typename... TPorts>
    const TSValueTypeMetaData *wired_schema()
    {
        Wiring w;
        auto   start = wire<start_node>(w);
        return wire<X>(w, Port<void>{w, wire<source_node<TPorts>>(w, start).erased()}...).erased().schema;
    }

    // One node, wired directly and as the only overload of an operator.
    template <typename X, typename TDirect, typename TOperator, typename... TPorts>
    void check_each()
    {
        // A derived payload is wired through the standard ``convert``.
        OperatorRegistry::instance().reset();
        stdlib::register_standard_operators();
        CHECK(wired_schema<X, TPorts...>() == ts_type<TDirect>());
        using Op = std::conditional_t<sizeof...(TPorts) == 1, unary_op, binary_op>;
        register_overload<Op, X>();
        CHECK(wired_schema<Op, TPorts...>() == ts_type<TOperator>());
    }
    template <typename X, typename TExpected, typename... TPorts>
    void check_both()
    {
        check_each<X, TExpected, TExpected, TPorts...>();
    }

    // Runtime: a stored payload read through inputs resolved as its type.
    template <typename S>
    struct emit_node
    {
        static constexpr auto name = "emit_node";
        static void           eval(In<"x", TS<Int>> x, Out<TS<S>> out)
        {
            auto         &plans = ValuePlanFactory::instance();
            BundleBuilder builder{plans.type_for(scalar_descriptor<Base>::value_meta())};
            const Value   field{x.value()};
            builder.set(0, field.view());
            const Value plain = builder.build();
            if constexpr (std::is_same_v<S, Base>) { out.apply(plain.view()); }
            else { out.apply(Value{plans.type_for(scalar_descriptor<S>::value_meta()), plain.view()}.view()); }
        }
    };
    struct second_node
    {
        static constexpr auto name = "second_node";
        static void           eval(In<"a", TS<T>>, In<"b", TS<T>> b, Out<TS<T>> out) { out.apply(b.base().value()); }
    };
    struct read_node
    {
        static constexpr auto name = "read_node";
        static void           eval(In<"v", TS<Base>> v, Out<TS<Int>> out)
        {
            out.set(v.base().value().concrete().as_bundle().at(0).checked_as<Int>());
        }
    };
    template <typename X, typename TLhs, typename TRhs>
    struct second_graph
    {
        static constexpr auto name = "second_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            auto second = wire<X>(w, Port<void>{w, wire<emit_node<TLhs>>(w, a).erased()},
                                  Port<void>{w, wire<emit_node<TRhs>>(w, b).erased()});
            return wire<read_node>(w, Port<void>{w, second.erased()});
        }
    };

    struct owned_storage
    {
        template <typename V>
        using type = Owned<V>;
    };
    struct shared_storage
    {
        template <typename V>
        using type = Shared<V>;
    };
}  // namespace

TEMPLATE_TEST_CASE("type resolution ignores the storage category of a TS payload", "[type_resolution][hgraph#2285]",
                   owned_storage, shared_storage)
{
    using StoredBase    = typename TestType::template type<Base>;
    using StoredDerived = typename TestType::template type<Derived>;
    using StoredBox     = typename TestType::template type<Box<Int>>;
    // Where every use is shared, wire<X> keeps the storage it was given
    // (hgraph#2444).
    using Kept = std::conditional_t<std::is_same_v<TestType, shared_storage>, StoredBase, Base>;

    SECTION("a variable used twice, in every order")
    {
        using Same = binary_node<TS<T>, TS<T>, TS<T>>;
        check_both<Same, TS<Base>, TS<Base>, TS<StoredBase>>();
        check_both<Same, TS<Base>, TS<StoredBase>, TS<Base>>();
        check_each<Same, TS<Kept>, TS<Base>, TS<StoredBase>, TS<StoredBase>>();
    }
    SECTION("a variable binds the type underneath")
    {
        check_each<unary_node<TS<T>, TS<T>>, TS<Kept>, TS<Base>, TS<StoredBase>>();
        using Constrained = ScalarVar<"T", Base>;
        check_each<unary_node<TS<Constrained>, TS<Constrained>>, TS<Kept>, TS<Base>, TS<StoredBase>>();
    }
    SECTION("a concrete input")
    {
        check_both<unary_node<TS<Base>, TS<Int>>, TS<Int>, TS<StoredBase>>();
        check_both<unary_node<TS<Base>, TS<Int>>, TS<Int>, TS<StoredDerived>>();
        check_both<unary_node<TS<StoredBase>, TS<Int>>, TS<Int>, TS<StoredBase>>();
        check_both<unary_node<TS<StoredBase>, TS<Int>>, TS<Int>, TS<Base>>();
        check_both<binary_node<TS<Base>, TS<T>, TS<T>>, TS<Int>, TS<StoredBase>, TS<Int>>();
    }
    SECTION("a generic nominal input")
    {
        check_both<unary_node<TS<Box<T>>, TS<T>>, TS<Int>, TS<StoredBox>>();
    }
    SECTION("a stored payload is read through the resolved inputs")
    {
        using testing::values;
        register_overload<binary_op, second_node>();
        const auto a = values<Int>(1, 2);
        const auto b = values<Int>(3, 4);
        CHECK_OUTPUT((testing::eval_node<second_graph<second_node, Base, StoredBase>>(a, b)), values<Int>(3, 4));
        CHECK_OUTPUT((testing::eval_node<second_graph<second_node, StoredBase, Base>>(a, b)), values<Int>(3, 4));
        CHECK_OUTPUT((testing::eval_node<second_graph<binary_op, Base, StoredBase>>(a, b)), values<Int>(3, 4));
        CHECK_OUTPUT((testing::eval_node<second_graph<binary_op, StoredBase, StoredBase>>(a, b)), values<Int>(3, 4));
    }
    SECTION("the nearest overload wins for a stored derived value")
    {
        OperatorRegistry::instance().reset();
        register_overload<unary_op, unary_node<TS<Base>, TS<Int>>>();
        register_overload<unary_op, unary_node<TS<Derived>, TS<Str>>>();
        CHECK(wired_schema<unary_op, TS<StoredDerived>>() == ts_type<TS<Str>>());
        CHECK(wired_schema<unary_op, TS<StoredBase>>() == ts_type<TS<Int>>());
    }
}

TEST_CASE("type resolution ignores the storage category of a TSS element, a TSD key and a TSW element",
          "[type_resolution][hgraph#2285]")
{
    check_both<unary_node<TSS<T>, TS<T>>, TS<Int>, TSS<Owned<Int>>>();
    check_both<unary_node<TSD<T, TS<Int>>, TS<T>>, TS<Int>, TSD<Owned<Int>, TS<Int>>>();
    check_both<unary_node<TSW<T, 3, 1>, TS<T>>, TS<Int>, TSW<Owned<Int>, 3, 1>>();
}
