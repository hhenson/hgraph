// A stored type inside a payload, such as ``tuple[Owned[B], ...]``. A variable
// binds ``B`` at every depth, and the input takes the port as it is: the same
// layout, read in place (hgraph#2444; writing_nodes.rst, "The matcher and
// unifier contract").

#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace
{
    using namespace hgraph;

    using Base = NominalBundle<"tests.hgraph2444", "Base", false, BundleParents<>, BundleArguments<>, Field<"x", Int>>;
    using Derived =
        NominalBundle<"tests.hgraph2444", "Derived", false, BundleParents<Base>, BundleArguments<>, Field<"x", Int>>;
    template <typename A>
    using Box = NominalBundle<"tests.hgraph2444", "Box", false, BundleParents<>, BundleArguments<A>, Field<"a", A>>;
    using T = ScalarVar<"T">;
    using O = Owned<Base>;
    using S = Shared<Base>;

    template <typename E>
    using Tup = TS<HomogeneousTuple<E>>;
    template <typename E>
    using Dict = TS<Map<Str, E>>;

    struct start_node
    {
        static constexpr auto name              = "start_node";
        static constexpr bool schedule_on_start = true;
        static void           eval(Out<TS<Int>>) {}
    };
    template <typename P>
    struct source_node
    {
        static constexpr auto name = "source_node";
        static void           eval(In<"start", TS<Int>>, Out<P>) {}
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
    struct unary_op : Operator<"hgraph2444_unary", In<"a", TsVar<"A">>, Out<TsVar<"O">>>
    {
    };
    struct binary_op : Operator<"hgraph2444_binary", In<"a", TsVar<"A">>, In<"b", TsVar<"B">>, Out<TsVar<"O">>>
    {
    };

    struct Wired
    {
        const TSValueTypeMetaData *output;
        const TSValueTypeMetaData *first_input;
    };

    template <typename X, typename TOut, typename... TPorts>
    Wired wired()
    {
        Wiring     w;
        auto       start = wire<start_node>(w);
        const auto port  = [&] {
            if constexpr (std::is_void_v<TOut>)
            {
                return wire<X>(w, Port<void>{w, wire<source_node<TPorts>>(w, start).erased()}...).erased();
            }
            else { return wire<X, TOut>(w, Port<void>{w, wire<source_node<TPorts>>(w, start).erased()}...).erased(); }
        }();
        const auto *node = port.peered_node()->builder.type().schema();
        return {node->output_schema, node->input_schema->fields()[0].type};
    }

    template <std::size_t N>
    using op_of = std::conditional_t<N == 1, unary_op, binary_op>;

    // One node, wired directly and as the only overload of an operator. The
    // first input must resolve to exactly the type of its port.
    template <typename X, typename TExpected, typename TPort, typename... TPorts>
    void check_as_supplied()
    {
        const Wired direct = wired<X, void, TPort, TPorts...>();
        CHECK(direct.output == ts_type<TExpected>());
        CHECK(direct.first_input == ts_type<TPort>());
        OperatorRegistry::instance().reset();
        using Op = op_of<1 + sizeof...(TPorts)>;
        register_overload<Op, X>();
        const Wired dispatched = wired<Op, void, TPort, TPorts...>();
        CHECK(dispatched.output == ts_type<TExpected>());
        CHECK(dispatched.first_input == ts_type<TPort>());
    }

    // As above, for a call whose input resolves to a type stored in another way.
    template <typename X, typename TExpected, typename... TPorts>
    void check_wires()
    {
        CHECK(wired<X, void, TPorts...>().output == ts_type<TExpected>());
        OperatorRegistry::instance().reset();
        using Op = op_of<sizeof...(TPorts)>;
        register_overload<Op, X>();
        CHECK(wired<Op, void, TPorts...>().output == ts_type<TExpected>());
    }

    template <typename X, typename... TPorts>
    void check_refused()
    {
        CHECK_THROWS((wired<X, void, TPorts...>()));
        OperatorRegistry::instance().reset();
        using Op = op_of<sizeof...(TPorts)>;
        register_overload<Op, X>();
        CHECK_THROWS((wired<Op, void, TPorts...>()));
    }

    // ---- runtime ----
    template <typename E>
    Value element(Int x)
    {
        auto         &plans = ValuePlanFactory::instance();
        BundleBuilder builder{plans.type_for(scalar_descriptor<Base>::value_meta())};
        const Value   field{x};
        builder.set(0, field.view());
        const Value plain = builder.build();
        if constexpr (std::is_same_v<E, Base>) { return Value{plain.view()}; }
        else { return Value{plans.type_for(scalar_descriptor<E>::value_meta()), plain.view()}; }
    }

    template <typename P>
    struct emit;
    template <typename E>
    struct emit<TS<E>>
    {
        static constexpr auto name = "emit_value";
        static void           eval(In<"x", TS<Int>> x, Out<TS<E>> out) { out.apply(element<E>(x.value()).view()); }
    };
    template <typename E>
    struct emit<TS<HomogeneousTuple<E>>>
    {
        static constexpr auto name = "emit_tuple";
        static void           eval(In<"x", TS<Int>> x, Out<Tup<E>> out)
        {
            const auto *schema = scalar_descriptor<HomogeneousTuple<E>>::value_meta();
            ListBuilder builder{ValuePlanFactory::instance().type_for(schema->element_type), *schema};
            const Value value = element<E>(x.value());
            builder.push_back(value.view());
            out.apply(builder.build().view());
        }
    };
    template <typename E>
    struct emit<TS<Map<Str, E>>>
    {
        static constexpr auto name = "emit_map";
        static void           eval(In<"x", TS<Int>> x, Out<Dict<E>> out)
        {
            auto       &plans = ValuePlanFactory::instance();
            MapBuilder  builder{plans.type_for(scalar_descriptor<Str>::value_meta()),
                               plans.type_for(scalar_descriptor<E>::value_meta())};
            const Value key{Str{"a"}};
            const Value value = element<E>(x.value());
            builder.set_item(key.view(), value.view());
            out.apply(builder.build().view());
        }
    };
    template <typename E>
    struct emit<TS<Set<E>>>
    {
        static constexpr auto name = "emit_set";
        static void           eval(In<"x", TS<Int>> x, Out<TS<Set<E>>> out)
        {
            SetBuilder  builder{ValuePlanFactory::instance().type_for(scalar_descriptor<E>::value_meta())};
            const Value value = element<E>(x.value());
            static_cast<void>(builder.insert(value.view()));
            out.apply(builder.build().view());
        }
    };
    template <typename E>
    struct emit<TSS<E>>
    {
        static constexpr auto name = "emit_tss";
        static void           eval(In<"x", TS<Int>> x, Out<TSS<E>> out)
        {
            auto        mutation = out.begin_mutation(out.evaluation_time());
            const Value value    = element<E>(x.value());
            static_cast<void>(mutation.add(value.view()));
        }
    };

    ValueView only_element(const ValueView &value)
    {
        if (value.schema()->value_kind() == ValueTypeKind::Map)
        {
            const Value key{Str{"a"}};
            return value.as_map().at(key.view());
        }
        if (value.schema()->value_kind() == ValueTypeKind::Set) { return *value.as_set().begin(); }
        return value.as_list().at(0);
    }

    template <typename P>
    struct only_node
    {
        static constexpr auto name = "only_node";
        static void           eval(In<"m", P> m, Out<TS<T>> out) { out.apply(only_element(m.base().value())); }
    };
    template <typename P>
    struct only_or_node
    {
        static constexpr auto name = "only_or_node";
        static void eval(In<"m", P> m, In<"d", TS<T>>, Out<TS<T>> out) { out.apply(only_element(m.base().value())); }
    };
    template <typename P>
    struct echo_node
    {
        static constexpr auto name = "echo_node";
        static void           eval(In<"a", P> a, Out<P> out) { out.apply(a.base().value()); }
    };
    template <typename P>
    struct to_tss_node
    {
        static constexpr auto name = "to_tss_node";
        static void           eval(In<"a", P> a, Out<TSS<T>> out)
        {
            auto mutation = out.begin_mutation(out.evaluation_time());
            static_cast<void>(mutation.add(only_element(a.base().value())));
        }
    };

    // Each element goes to a time-series of its own.
    struct to_tsd_node
    {
        static constexpr auto name = "to_tsd_node";
        static void           eval(In<"a", Dict<T>> a, Out<TSD<Str, TS<T>>> out)
        {
            const Value key{Str{"a"}};
            auto        mutation = out.begin_mutation(out.evaluation_time());
            auto        element  = mutation.at(key.view());
            static_cast<void>(element.begin_mutation(out.evaluation_time()).copy_value_from(only_element(a.base().value())));
        }
    };

    Int x_of(const ValueView &value) { return value.concrete().as_bundle().at(0).checked_as<Int>(); }

    template <typename P>
    struct read;
    template <typename E>
    struct read<TS<E>>
    {
        static constexpr auto name = "read_value";
        static void           eval(In<"v", TS<E>> v, Out<TS<Int>> out) { out.set(x_of(v.base().value())); }
    };
    template <typename C>
        requires(!std::is_same_v<C, Base> && !std::is_same_v<C, O> && !std::is_same_v<C, S>)
    struct read<TS<C>>
    {
        static constexpr auto name = "read_container";
        static void           eval(In<"v", TS<C>> v, Out<TS<Int>> out) { out.set(x_of(only_element(v.base().value()))); }
    };
    template <typename E>
    struct read<TSD<Str, TS<E>>>
    {
        static constexpr auto name = "read_tsd";
        static void           eval(In<"v", TSD<Str, TS<E>>> v, Out<TS<Int>> out)
        {
            out.set(x_of(only_element(v.base().value())));
        }
    };
    // The set grows by one element each tick; the largest is the newest.
    template <typename E>
    struct read<TSS<E>>
    {
        static constexpr auto name = "read_tss";
        static void           eval(In<"v", TSS<E>> v, Out<TS<Int>> out)
        {
            Int newest = 0;
            const auto members = v.base().value().as_set();
            for (const auto item : members) { newest = std::max(newest, x_of(item)); }
            out.set(newest);
        }
    };

    template <typename X, typename TReader, typename... TPorts>
    struct through
    {
        static constexpr auto name = "through";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> x)
        {
            auto out = wire<X>(w, Port<void>{w, wire<emit<TPorts>>(w, x).erased()}...);
            return wire<read<TReader>>(w, Port<void>{w, out.erased()});
        }
    };

    template <typename X, typename TReader, typename... TPorts>
    void check_runs()
    {
        using testing::values;
        CHECK_OUTPUT((testing::eval_node<through<X, TReader, TPorts...>>(values<Int>(3, 4))), values<Int>(3, 4));
        OperatorRegistry::instance().reset();
        using Op = op_of<sizeof...(TPorts)>;
        register_overload<Op, X>();
        CHECK_OUTPUT((testing::eval_node<through<Op, TReader, TPorts...>>(values<Int>(3, 4))), values<Int>(3, 4));
    }

    // Where a node reads its input (the container), or its only element's payload.
    template <typename P, bool Payload>
    struct address_node
    {
        static constexpr auto name = "address_node";
        static void           eval(In<"v", P> v, Out<TS<Int>> out)
        {
            const ValueView value = v.base().value();
            const void     *where = value.data();
            if constexpr (Payload)
            {
                const auto kind = value.schema()->value_kind();
                where = kind == ValueTypeKind::List ? value.as_list().at(0).concrete().data() : value.concrete().data();
            }
            out.set(static_cast<Int>(reinterpret_cast<std::uintptr_t>(where)));
        }
    };
    struct same_node
    {
        static constexpr auto name = "same_node";
        static void eval(In<"a", TS<Int>> a, In<"b", TS<Int>> b, Out<TS<Int>> out) { out.set(a.value() == b.value() ? 1 : 0); }
    };
    // Two readers of one port, the second declared with another storage.
    struct read_in_place
    {
        static constexpr auto name = "read_in_place";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> x)
        {
            auto port     = wire<emit<Tup<O>>>(w, x);
            auto supplied = wire<address_node<Tup<O>, false>>(w, Port<void>{w, port.erased()});
            auto plain    = wire<address_node<Tup<Base>, false>>(w, Port<void>{w, port.erased()});
            auto generic  = wire<address_node<Tup<T>, false>>(w, Port<void>{w, port.erased()});
            auto first    = wire<same_node>(w, supplied, plain);
            auto second   = wire<same_node>(w, supplied, generic.template as<TS<Int>>());
            return wire<same_node>(w, first, second);
        }
    };
    // The payload of a shared element, before and after a node passes it on.
    template <typename X>
    struct shares_payload
    {
        static constexpr auto name = "shares_payload";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> x)
        {
            auto port   = wire<emit<Tup<S>>>(w, x);
            auto passed = wire<X>(w, Port<void>{w, port.erased()});
            auto before = wire<address_node<Tup<S>, true>>(w, Port<void>{w, port.erased()});
            auto after  = wire<address_node<TS<S>, true>>(w, Port<void>{w, passed.erased()});
            return wire<same_node>(w, before, after);
        }
    };
}  // namespace

TEST_CASE("a variable binds the type inside a stored element, and the input keeps the port's type",
          "[type_resolution][hgraph#2444]")
{
    check_as_supplied<unary_node<Tup<T>, TS<T>>, TS<Base>, Tup<O>>();
    check_as_supplied<unary_node<Dict<T>, TS<T>>, TS<Base>, Dict<O>>();
    check_as_supplied<unary_node<TS<Set<T>>, TS<T>>, TS<Base>, TS<Set<O>>>();
    check_as_supplied<unary_node<TS<FixedTuple<Int, T>>, TS<T>>, TS<Base>, TS<FixedTuple<Int, O>>>();
    check_as_supplied<unary_node<TS<Box<T>>, TS<T>>, TS<Int>, TS<Box<Owned<Int>>>>();
    check_as_supplied<unary_node<Dict<HomogeneousTuple<T>>, TS<T>>, TS<Base>, Dict<HomogeneousTuple<O>>>();
    // A container built from the variable has the layout of the one supplied.
    check_as_supplied<unary_node<Tup<T>, Tup<T>>, Tup<O>, Tup<O>>();
    check_as_supplied<unary_node<Tup<T>, TSS<T>>, TSS<O>, Tup<O>>();
    // Inside a key or a set element too, where the layouts must agree.
    check_as_supplied<unary_node<TSS<FixedTuple<Int, T>>, TS<T>>, TS<Base>, TSS<FixedTuple<Int, O>>>();
}

TEST_CASE("one variable used inside a container and beside it", "[type_resolution][hgraph#2444]")
{
    check_as_supplied<binary_node<Dict<T>, TS<T>, TS<T>>, TS<Base>, Dict<O>, TS<O>>();
    check_as_supplied<binary_node<TS<T>, Dict<T>, TS<T>>, TS<Base>, TS<Base>, Dict<Base>>();
    check_as_supplied<binary_node<Tup<T>, TSS<T>, TS<T>>, TS<Base>, Tup<O>, TSS<O>>();
    check_as_supplied<binary_node<Tup<T>, Tup<T>, TS<T>>, TS<Base>, Tup<O>, Tup<O>>();
    check_wires<binary_node<TS<T>, Dict<T>, TS<T>>, TS<Base>, TS<O>, Dict<O>>();
    // Supplied in different ways: the input is plain and reads the port in place.
    check_wires<binary_node<Dict<T>, TS<T>, TS<T>>, TS<Base>, Dict<O>, TS<Base>>();
    check_wires<binary_node<TS<T>, Dict<T>, TS<T>>, TS<Base>, TS<Base>, Dict<O>>();
    check_wires<binary_node<Tup<T>, Tup<T>, TS<T>>, TS<Base>, Tup<O>, Tup<Base>>();
    check_wires<binary_node<Tup<T>, Tup<T>, TS<T>>, TS<Base>, Tup<Base>, Tup<O>>();
}

TEST_CASE("a derived payload beside a stored element", "[type_resolution][hgraph#2284][hgraph#2444]")
{
    using Bounded = ScalarVar<"T", Base>;
    // A whole value may derive from what the element bound; it needs the
    // standard ``convert``, so test_wiring_contract.cpp covers it.
    check_as_supplied<unary_node<Tup<Bounded>, TS<Bounded>>, TS<Base>, Tup<O>>();
    // A stored element may not: no conversion reaches inside a container.
    check_refused<unary_node<Tup<Bounded>, TS<Bounded>>, Tup<Owned<Derived>>>();
    check_refused<unary_node<Tup<Bounded>, TS<Bounded>>, Tup<Shared<Derived>>>();
    check_refused<binary_node<TS<T>, Tup<T>, TS<T>>, TS<Base>, Tup<Owned<Derived>>>();
    check_refused<binary_node<Dict<T>, TS<T>, TS<T>>, Dict<Owned<Derived>>, TS<Base>>();
}

TEST_CASE("a stated output beside a stored element", "[type_resolution][hgraph#2444]")
{
    using X = unary_node<Tup<T>, TS<T>>;
    CHECK(wired<X, TS<O>, Tup<O>>().output == ts_type<TS<Base>>());
    CHECK(wired<X, TS<Base>, Tup<O>>().output == ts_type<TS<Base>>());
    OperatorRegistry::instance().reset();
    register_overload<unary_op, X>();
    CHECK(wired<unary_op, TS<O>, Tup<O>>().output == ts_type<TS<Base>>());
    CHECK(wired<unary_op, TS<Base>, Tup<O>>().output == ts_type<TS<Base>>());
}

TEST_CASE("a concrete input accepts a container that differs only in owners", "[type_resolution][hgraph#2444]")
{
    check_wires<unary_node<Tup<Base>, TS<Int>>, TS<Int>, Tup<O>>();
    check_wires<unary_node<Tup<O>, TS<Int>>, TS<Int>, Tup<O>>();
    check_wires<unary_node<Tup<O>, TS<Int>>, TS<Int>, Tup<Base>>();
    check_wires<unary_node<Dict<Base>, TS<Int>>, TS<Int>, Dict<O>>();
    check_wires<unary_node<Dict<O>, TS<Int>>, TS<Int>, Dict<Base>>();
    check_wires<unary_node<TS<Box<Int>>, TS<Int>>, TS<Int>, TS<Box<Owned<Int>>>>();

    check_refused<unary_node<Tup<Derived>, TS<Int>>, Tup<O>>();
    check_refused<unary_node<Tup<Base>, TS<Int>>, Tup<Owned<Derived>>>();
    check_refused<unary_node<Tup<Base>, TS<Int>>, Dict<O>>();
}

TEST_CASE("a call that names or keeps the storage still wires", "[type_resolution][hgraph#2285][hgraph#2444]")
{
    using Constrained = ScalarVar<"T", O>;
    check_wires<unary_node<TS<Constrained>, TS<Constrained>>, TS<Base>, TS<O>>();
    check_as_supplied<unary_node<Tup<Constrained>, TS<Constrained>>, TS<Base>, Tup<O>>();
    // A set element and a key keep the layout wire<X> was given.
    CHECK(wired<unary_node<TSS<T>, TSS<T>>, void, TSS<O>>().first_input == ts_type<TSS<O>>());
    CHECK(wired<unary_node<TSS<T>, TSS<T>>, void, TSS<O>>().output == ts_type<TSS<O>>());
    CHECK(wired<unary_node<TSD<T, TS<Int>>, TS<T>>, void, TSD<O, TS<Int>>>().first_input ==
          ts_type<TSD<O, TS<Int>>>());

    // So does a time-series inside another.
    using Echo = unary_node<TSD<Str, TS<T>>, TSD<Str, TS<T>>>;
    CHECK(wired<Echo, void, TSD<Str, TS<O>>>().first_input == ts_type<TSD<Str, TS<O>>>());
    CHECK(wired<Echo, void, TSD<Str, TS<O>>>().output == ts_type<TSD<Str, TS<O>>>());

    // Overloads that differ only in storage: the port's own storage wins.
    OperatorRegistry::instance().reset();
    register_overload<unary_op, unary_node<TS<O>, TS<Int>>>();
    register_overload<unary_op, unary_node<TS<Base>, TS<Str>>>();
    CHECK(wired<unary_op, void, TS<O>>().output == ts_type<TS<Int>>());
    CHECK(wired<unary_op, void, TS<Base>>().output == ts_type<TS<Str>>());
    OperatorRegistry::instance().reset();
    register_overload<unary_op, unary_node<Tup<Base>, TS<Str>>>();
    register_overload<unary_op, unary_node<Tup<O>, TS<Int>>>();
    CHECK(wired<unary_op, void, Tup<O>>().output == ts_type<TS<Int>>());
    CHECK(wired<unary_op, void, Tup<Base>>().output == ts_type<TS<Str>>());
}

TEST_CASE("nodes run over stored elements", "[type_resolution][hgraph#2444]")
{
    check_runs<only_node<Tup<T>>, TS<Base>, Tup<O>>();
    check_runs<only_node<Dict<T>>, TS<O>, Dict<O>>();
    check_runs<only_node<TS<Set<T>>>, TS<Base>, TS<Set<O>>>();
    check_runs<only_or_node<Dict<T>>, TS<Base>, Dict<O>, TS<O>>();
    check_runs<only_or_node<Dict<T>>, TS<Base>, Dict<O>, TS<Base>>();
    check_runs<only_or_node<Tup<T>>, TS<Base>, Tup<O>, TS<O>>();
    check_runs<echo_node<Tup<T>>, Tup<O>, Tup<O>>();
    check_runs<echo_node<Tup<T>>, Tup<Base>, Tup<O>>();
    check_runs<echo_node<Dict<T>>, Dict<O>, Dict<O>>();
    check_runs<echo_node<Dict<T>>, Dict<Base>, Dict<O>>();
    check_runs<echo_node<TS<Set<T>>>, TS<Set<O>>, TS<Set<O>>>();
    check_runs<to_tsd_node, TSD<Str, TS<O>>, Dict<O>>();
    check_runs<to_tsd_node, TSD<Str, TS<Base>>, Dict<O>>();
    check_runs<to_tss_node<Tup<T>>, TSS<O>, Tup<O>>();
    check_runs<to_tss_node<Tup<T>>, TSS<Base>, Tup<O>>();
}

TEST_CASE("an input reads a container of owners in place", "[type_resolution][hgraph#2444]")
{
    using testing::values;
    CHECK_OUTPUT((testing::eval_node<read_in_place>(values<Int>(3, 4))), values<Int>(1, 1));
}

TEST_CASE("a shared element is still shared, never copied", "[type_resolution][hgraph#2444]")
{
    using testing::values;
    using Pick = only_node<Tup<T>>;
    CHECK(wired<Pick, void, Tup<S>>().output == ts_type<TS<S>>());
    CHECK_OUTPUT((testing::eval_node<shares_payload<Pick>>(values<Int>(3, 4))), values<Int>(1, 1));
    // The whole value, through wire<X>: the output keeps the handle.
    CHECK(wired<unary_node<TS<T>, TS<T>>, void, TS<S>>().output == ts_type<TS<S>>());

    OperatorRegistry::instance().reset();
    register_overload<unary_op, Pick>();
    CHECK(wired<unary_op, void, Tup<S>>().output == ts_type<TS<S>>());
    CHECK_OUTPUT((testing::eval_node<shares_payload<unary_op>>(values<Int>(3, 4))), values<Int>(1, 1));

    // These would have to copy it, so they stay refused.
    check_refused<unary_node<Tup<Base>, TS<Int>>, Tup<S>>();
    check_refused<binary_node<Dict<T>, TS<T>, TS<T>>, Dict<S>, TS<Base>>();
    check_refused<binary_node<TS<T>, Tup<T>, TS<T>>, TS<Base>, Tup<S>>();
    CHECK_THROWS((wired<Pick, TS<Base>, Tup<S>>()));
}
