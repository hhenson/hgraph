// The runtime specification's wiring cases through native C++ wiring
// (external/hgraph_spec/runtime/cases_wiring.md; rules in wiring.md). Each case
// mirrors one in validation/wiring/cases.py, which checks the same
// expectations through the Python surface: a graph records the types wiring
// decided, and eval_node observes what its nodes see.

#include <hgraph/lib/std/lifted_kernels.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/lift.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/type_pattern.h>
#include <hgraph/types/time_series/ts_delta.h>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <string>
#include <type_traits>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    // What a graph's wiring decided, read after eval_node wires it.
    struct Seen
    {
        const TSValueTypeMetaData *source{nullptr};
        const TSValueTypeMetaData *bound{nullptr};
        const TSValueTypeMetaData *other{nullptr};
    };
    Seen captured_shape_snapshot;

    /** A generic node that publishes its input: its output type is what its
        variable bound (WIR-7). */
    struct Identity
    {
        static constexpr auto name = "wiring_contract_identity";

        static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"S">> out)
        {
            const Value delta = capture_delta(ts.base());
            apply_delta(out, delta.view());
        }
    };

    struct ToRef
    {
        static constexpr auto name = "wiring_contract_to_ref";

        static void eval(In<"ts", REF<TS<Int>>> ts, Out<REF<TS<Int>>> out) { out.set(ts.value()); }
    };

    /** A variable beneath a declared reference (WIR-10). */
    struct RefIdentity
    {
        static constexpr auto name = "wiring_contract_ref_identity";

        static void eval(In<"ts", REF<TsVar<"S">>> ts, Out<REF<TsVar<"S">>> out) { out.set(ts.value()); }
    };

    struct HoldsReference
    {
        static constexpr auto name = "wiring_contract_holds_reference";

        static void eval(In<"ts", REF<TsVar<"S">>> ts, Out<TS<Bool>> out) { out.set(!ts.value().is_empty()); }
    };

    struct Same
    {
        static constexpr auto name = "wiring_contract_same";

        static void eval(In<"a", TsVar<"S">>, In<"b", TsVar<"S">>, Out<TS<Bool>> out) { out.set(true); }
    };

    using RefFields = TSB<"WiringContractRefFields", Field<"routed", REF<TS<Int>>>, Field<"plain", TS<Int>>>;

    struct MakeRefFields
    {
        static constexpr auto name = "wiring_contract_ref_fields";

        static void eval(In<"routed", REF<TS<Int>>> routed, In<"plain", TS<Int>> plain, Out<RefFields> out)
        {
            out.field<"routed">().set(routed.value());
            out.field<"plain">().set(plain.value());
        }
    };

    /** WIRE-GENERIC-DEPTH: a map of references, as combine_tsd publishes it. */
    struct GenericDepthGraph
    {
        static constexpr auto name = "wiring_contract_generic_depth";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b, Port<TS<Int>> c)
        {
            auto routed  = wire<stdlib::combine_tsd>(w, stdlib::make_list<Str>({Str{"a"}, Str{"b"}, Str{"c"}}), a, b, c);
            captured_shape_snapshot.source  = routed.erased().schema;
            auto through = wire<Identity>(w, routed);
            captured_shape_snapshot.bound   = through.erased().schema;
            return through.as<TSD<Str, TS<Int>>>();
        }
    };

    /** WIRE-GENERIC-TOP. */
    struct GenericTopGraph
    {
        static constexpr auto name = "wiring_contract_generic_top";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            auto routed  = wire<ToRef>(w, value);
            captured_shape_snapshot.source  = routed.erased().schema;
            auto through = wire<Identity>(w, routed);
            captured_shape_snapshot.bound   = through.erased().schema;
            return through.as<TS<Int>>();
        }
    };

    /** WIRE-REF-PATTERN. */
    struct RefPatternGraph
    {
        static constexpr auto name = "wiring_contract_ref_pattern";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            auto routed = wire<stdlib::combine_tsd>(w, stdlib::make_list<Str>({Str{"a"}, Str{"b"}}), a, b);
            captured_shape_snapshot.bound  = wire<RefIdentity>(w, routed).erased().schema;
            return wire<HoldsReference>(w, a).as<TS<Bool>>();
        }
    };

    /** WIRE-REQUESTED: nothing's output is a bare variable. */
    struct RequestedGraph
    {
        static constexpr auto name = "wiring_contract_requested";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            captured_shape_snapshot.source = wire<stdlib::nothing>(w, ts_type<TSD<Str, REF<TS<Int>>>>()).erased().schema;
            captured_shape_snapshot.bound  = wire<stdlib::nothing>(w, ts_type<REF<TS<Int>>>()).erased().schema;
            captured_shape_snapshot.other  = wire<stdlib::nothing>(w, ts_type<TSD<Str, TS<Int>>>()).erased().schema;
            return value;
        }
    };

    /** WIRE-PROJECTION: getitem_ and getattr_ on a bundle with a REF field. */
    struct ProjectionGraph
    {
        static constexpr auto name = "wiring_contract_projection";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            auto fields = wire<MakeRefFields>(w, wire<ToRef>(w, value), value);
            auto by_key = wire<stdlib::getitem_>(w, fields, Str{"routed"});
            captured_shape_snapshot.source = by_key.erased().schema;
            captured_shape_snapshot.bound  = wire<stdlib::getattr_>(w, fields, Str{"routed"}).erased().schema;
            captured_shape_snapshot.other  = wire<stdlib::getitem_>(w, fields, Str{"plain"}).erased().schema;
            return wire<Identity>(w, by_key).as<TS<Int>>();
        }
    };

    /** WIRE-PROJECTION-THROUGH-REF: if_ publishes a bundle of references. */
    struct ProjectionThroughRefGraph
    {
        static constexpr auto name = "wiring_contract_projection_through_ref";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> condition, Port<TS<Int>> value)
        {
            auto field  = wire<stdlib::getitem_>(w, wire<stdlib::if_>(w, condition, value), Str{"true"});
            captured_shape_snapshot.source = field.erased().schema;
            return wire<Identity>(w, field).as<TS<Int>>();
        }
    };

    /** WIRE-REPEATED. */
    struct RepeatedGraph
    {
        static constexpr auto name = "wiring_contract_repeated";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> value)
        {
            return wire<Same>(w, wire<ToRef>(w, value), value).as<TS<Bool>>();
        }
    };

    struct RepeatedMismatchGraph
    {
        static constexpr auto name = "wiring_contract_repeated_mismatch";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> i, Port<TS<Float>> f)
        {
            return wire<Same>(w, i, f).as<TS<Bool>>();
        }
    };

    // WIRE-BUNDLE-IDENTITY: two named bundles and an unnamed one, all with
    // the single field a: TS[int].
    using Foo     = TSB<"WiringContractFoo", Field<"a", TS<Int>>>;
    using Bar     = TSB<"WiringContractBar", Field<"a", TS<Int>>>;
    using Unnamed = UnNamedTSB<Field<"a", TS<Int>>>;

    template <typename Bundle>
    struct MakeBundle
    {
        static constexpr auto name = "wiring_contract_make_bundle";

        static void eval(In<"v", TS<Int>> v, Out<Bundle> out) { out.template field<"a">().set(v.value()); }
    };

    template <typename Bundle>
    struct TakesBundle
    {
        static constexpr auto name = "wiring_contract_takes_bundle";

        static void eval(In<"b", Bundle> b, Out<TS<Int>> out) { out.set(b.template field<"a">().value()); }
    };

    // A generic named bundle pattern (dispatched through the runtime matcher)
    // and a constrained variable (static unifier) apply WIR-15 too.
    using FooOf = TSB<"WiringContractFoo", Field<"a", TS<ScalarVar<"T">>>>;
    struct takes_foo_ : Operator<"wiring_contract_takes_foo", In<"b", TsVar<"S">>, Out<TS<Bool>>>
    {
    };
    struct TakesFooOf
    {
        static void eval(In<"b", FooOf>, Out<TS<Bool>> out) { out.set(true); }
    };
    struct TakesUnnamedConstrained
    {
        static constexpr auto name = "wiring_contract_takes_unnamed_constrained";
        static void eval(In<"b", TsVar<"S", Unnamed>>, Out<TS<Bool>> out) { out.set(true); }
    };

    template <typename Supplied>
    struct TakesFooOfGraph
    {
        static constexpr auto name = "wiring_contract_takes_foo_of";
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> v)
        {
            return wire<takes_foo_>(w, wire<MakeBundle<Supplied>>(w, v)).template as<TS<Bool>>();
        }
    };

    struct ConstrainedGraph
    {
        static constexpr auto name = "wiring_contract_constrained";
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> v)
        {
            return wire<TakesUnnamedConstrained>(w, wire<MakeBundle<Foo>>(w, v)).as<TS<Bool>>();
        }
    };

    template <typename Left, typename Right>
    struct SameBundlesGraph
    {
        static constexpr auto name = "wiring_contract_same_bundles";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> v)
        {
            return wire<Same>(w, wire<MakeBundle<Left>>(w, v), wire<MakeBundle<Right>>(w, v)).template as<TS<Bool>>();
        }
    };

    template <typename Declared, typename Supplied>
    struct TakesBundleGraph
    {
        static constexpr auto name = "wiring_contract_takes_bundle_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> v)
        {
            // An erased port: the supplied bundle is matched against the
            // declared input when the call is wired, not at compile time.
            const Port<void> supplied{w, wire<MakeBundle<Supplied>>(w, v).erased()};
            return wire<TakesBundle<Declared>>(w, supplied);
        }
    };

    // WIRE-SPECIFICITY and WIRE-FAILURES: operators registered for these cases.
    struct pick_ : Operator<"wiring_contract_pick", In<"ts", TsVar<"S">>, Out<TS<Str>>>
    {
    };
    struct PickInt
    {
        static void eval(In<"ts", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"int"}); }
    };
    struct PickGeneric
    {
        static void eval(In<"ts", TsVar<"S">>, Out<TS<Str>> out) { out.set(Str{"generic"}); }
    };
    struct PickList
    {
        static void eval(In<"ts", TSL<TsVar<"E">, SIZE<"N">>>, Out<TS<Str>> out) { out.set(Str{"tsl-generic"}); }
    };

    struct tied_ : Operator<"wiring_contract_tied", In<"ts", TsVar<"S">>, Out<TS<Str>>>
    {
    };
    struct TiedA
    {
        static void eval(In<"ts", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"a"}); }
    };
    struct TiedB
    {
        static void eval(In<"ts", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"b"}); }
    };

    struct only_int_ : Operator<"wiring_contract_only_int", In<"ts", TsVar<"S">>, Out<TS<Str>>>
    {
    };
    struct OnlyInt
    {
        static void eval(In<"ts", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"int"}); }
    };

    // WIRE-OPERATOR-CONTRACT: a candidate may add a parameter (WIR-22) and
    // refine a declared type (WIR-23).
    struct declares_generic_ : Operator<"wiring_contract_declares_generic", In<"ts", TsVar<"S">>, Out<TS<Str>>>
    {
    };
    struct WithExtra
    {
        static auto defaults() { return std::tuple{arg<"scale">(Int{2})}; }
        static void eval(In<"ts", TS<Int>>, Scalar<"scale", Int> scale, Out<TS<Str>> out)
        {
            out.set(Str{"extra " + std::to_string(scale.value())});
        }
    };
    struct refinable_ : Operator<"wiring_contract_refinable", In<"ts", TsVar<"S">>, Out<TS<Str>>>
    {
    };
    struct Refined
    {
        static void eval(In<"ts", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"refined"}); }
    };

    // A candidate whose extra parameter has no default matches only a call
    // that supplies it (WIR-22).
    struct needs_extra_ : Operator<"wiring_contract_needs_extra", In<"ts", TsVar<"S">>, Out<TS<Str>>>
    {
    };
    struct NeedsExtraFallback
    {
        static void eval(In<"ts", TsVar<"S">>, Out<TS<Str>> out) { out.set(Str{"fallback"}); }
    };
    struct NeedsExtraScaled
    {
        static void eval(In<"ts", TS<Int>>, Scalar<"scale", Int> scale, Out<TS<Str>> out)
        {
            out.set(Str{"scaled " + std::to_string(scale.value())});
        }
    };
    struct ExtraMissingGraph
    {
        static constexpr auto name = "wiring_contract_extra_missing";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v) { return wire<needs_extra_>(w, v).as<TS<Str>>(); }
    };
    struct ExtraSuppliedGraph
    {
        static constexpr auto name = "wiring_contract_extra_supplied";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v)
        {
            return wire<needs_extra_>(w, v, arg<"scale">(Int{3})).as<TS<Str>>();
        }
    };

    struct DefaultUsedGraph
    {
        static constexpr auto name = "wiring_contract_default_used";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v) { return wire<declares_generic_>(w, v).as<TS<Str>>(); }
    };
    struct ExtraPassedGraph
    {
        static constexpr auto name = "wiring_contract_extra_passed";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v)
        {
            return wire<declares_generic_>(w, v, arg<"scale">(Int{5})).as<TS<Str>>();
        }
    };
    struct RefinedGraph
    {
        static constexpr auto name = "wiring_contract_refined";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v) { return wire<refinable_>(w, v).as<TS<Str>>(); }
    };

    // WIR-24: registration rejects a candidate without the operator's shape.
    struct declares_int_ : Operator<"wiring_contract_declares_int", In<"ts", TS<Int>>, Out<TS<Str>>>
    {
    };
    struct Wider
    {
        static void eval(In<"ts", TsVar<"S">>, Out<TS<Str>> out) { out.set(Str{"wider"}); }
    };
    struct declares_pair_ : Operator<"wiring_contract_declares_pair", In<"lhs", TsVar<"L">>, In<"rhs", TsVar<"R">>,
                                     Out<TS<Str>>>
    {
    };
    struct declares_optional_rhs_ : Operator<"wiring_contract_declares_optional_rhs", In<"lhs", TsVar<"L">>,
                                             In<"rhs", TsVar<"R">>, Out<TS<Str>>>
    {
        static auto defaults() { return std::tuple{arg<"rhs">(Value{})}; }
    };
    struct UnaryOnly
    {
        static void eval(In<"lhs", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"unary"}); }
    };
    // A declared type argument is part of the shape, as a parameter is.
    struct declares_type_arg_ : Operator<"wiring_contract_declares_type_arg",
                                         TypeArg<"tp", TS<ScalarVar<"T", Int, Float>>>, Out<TS<Str>>>
    {
    };
    struct NoTypeArg
    {
        static void eval(Out<TS<Str>> out) { out.set(Str{"none"}); }
    };
    struct WiderTypeArg
    {
        static void eval(TypeArg<"tp", TsVar<"S">>, Out<TS<Str>> out) { out.set(Str{"wider"}); }
    };
    struct NarrowerTypeArg
    {
        static void eval(TypeArg<"tp", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"int"}); }
    };
    // A scalar refines a declared input (a scalar argument lifts to a const
    // source); an input for a declared scalar widens it.
    struct ScalarNamedTs
    {
        static void eval(Scalar<"ts", Int>, Out<TS<Str>> out) { out.set(Str{"scalar"}); }
    };
    struct StrScalarNamedTs
    {
        static void eval(Scalar<"ts", Str>, Out<TS<Str>> out) { out.set(Str{"str"}); }
    };
    struct declares_scalar_ : Operator<"wiring_contract_declares_scalar", In<"ts", TS<Int>>, Scalar<"n", Int>,
                                       Out<TS<Str>>>
    {
    };
    struct InputNamedN
    {
        static void eval(In<"ts", TS<Int>>, In<"n", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"input"}); }
    };
    // A variable the operator repeats must get one type from a candidate.
    struct declares_same_ : Operator<"wiring_contract_declares_same", In<"lhs", TsVar<"S">>, In<"rhs", TsVar<"S">>,
                                     Out<TS<Str>>>
    {
    };
    struct SameInts
    {
        static void eval(In<"lhs", TS<Int>>, In<"rhs", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"same"}); }
    };
    struct IntAndFloat
    {
        static void eval(In<"lhs", TS<Int>>, In<"rhs", TS<Float>>, Out<TS<Str>> out) { out.set(Str{"mixed"}); }
    };
    struct TwoVariables
    {
        static void eval(In<"lhs", TsVar<"A">>, In<"rhs", TsVar<"B">>, Out<TS<Str>> out) { out.set(Str{"any"}); }
    };
    // A pack takes declared inputs only up to its maximum cardinality.
    struct ArgsOnly
    {
        static void eval(In<"values", Args<TS<Int>>, InputValidity::Unchecked>, Out<TS<Str>> out)
        {
            out.set(Str{"args"});
        }
    };
    // One candidate parameter cannot satisfy two declared ones.
    struct OnlyRhs
    {
        static void eval(In<"rhs", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"rhs"}); }
    };

    void register_case_operators()
    {
        register_overload<pick_, PickInt>();
        register_overload<pick_, PickGeneric>();
        register_overload<pick_, PickList>();
        register_overload<tied_, TiedA>();
        register_overload<tied_, TiedB>();
        register_overload<only_int_, OnlyInt>();
        register_overload<declares_generic_, WithExtra>();
        register_overload<refinable_, Refined>();
        register_overload<needs_extra_, NeedsExtraFallback>();
        register_overload<needs_extra_, NeedsExtraScaled>();
        register_overload<takes_foo_, TakesFooOf>();
    }

    struct PickIntGraph
    {
        static constexpr auto name = "wiring_contract_pick_int";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v) { return wire<pick_>(w, v).as<TS<Str>>(); }
    };
    struct PickFloatGraph
    {
        static constexpr auto name = "wiring_contract_pick_float";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Float>> v) { return wire<pick_>(w, v).as<TS<Str>>(); }
    };
    struct PickListGraph
    {
        static constexpr auto name = "wiring_contract_pick_list";
        static Port<TS<Str>> compose(Wiring &w, Port<TSL<TS<Int>, 2>> v) { return wire<pick_>(w, v).as<TS<Str>>(); }
    };
    struct PickRefGraph
    {
        static constexpr auto name = "wiring_contract_pick_ref";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v)
        {
            return wire<pick_>(w, wire<ToRef>(w, v)).as<TS<Str>>();
        }
    };
    struct TiedGraph
    {
        static constexpr auto name = "wiring_contract_tied_graph";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> v) { return wire<tied_>(w, v).as<TS<Str>>(); }
    };
    struct NoCandidateGraph
    {
        static constexpr auto name = "wiring_contract_no_candidate";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> v) { return wire<only_int_>(w, v).as<TS<Str>>(); }
    };
}  // namespace

TEST_CASE("wiring contract: WIRE-GENERIC-DEPTH binds with every reference removed (WIR-7, WIR-8)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT((eval_node<GenericDepthGraph>(values<Int>(1, none), values<Int>(2, 30), values<Int>(3, none))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}}),
                               dict_delta<Str, TS<Int>>({{"b"s, 30}})));
    CHECK(captured_shape_snapshot.source == ts_type<TSD<Str, REF<TS<Int>>>>());
    CHECK(captured_shape_snapshot.bound == ts_type<TSD<Str, TS<Int>>>());
}

TEST_CASE("wiring contract: WIRE-GENERIC-TOP follows a top-level reference (WIR-7, WIR-8)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<GenericTopGraph>(values<Int>(1, 2)), values<Int>(1, 2));
    CHECK(captured_shape_snapshot.source == ts_type<REF<TS<Int>>>());
    CHECK(captured_shape_snapshot.bound == ts_type<TS<Int>>());
}

TEST_CASE("wiring contract: WIRE-REF-PATTERN binds beneath a declared reference (WIR-10)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<RefPatternGraph>(values<Int>(1), values<Int>(2)), values<Bool>(true));
    CHECK(captured_shape_snapshot.bound == ts_type<REF<TSD<Str, TS<Int>>>>());
}

TEST_CASE("wiring contract: WIRE-REQUESTED keeps a requested reference (WIR-12)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<RequestedGraph>(values<Int>(1)), values<Int>(1));
    CHECK(captured_shape_snapshot.source == ts_type<TSD<Str, REF<TS<Int>>>>());
    CHECK(captured_shape_snapshot.bound == ts_type<REF<TS<Int>>>());
    CHECK(captured_shape_snapshot.other == ts_type<TSD<Str, TS<Int>>>());
}

TEST_CASE("wiring contract: WIRE-PROJECTION keeps a reference field (WIR-5, WIR-13)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ProjectionGraph>(values<Int>(1, 2)), values<Int>(1, 2));
    CHECK(captured_shape_snapshot.source == ts_type<REF<TS<Int>>>());
    CHECK(captured_shape_snapshot.bound == ts_type<REF<TS<Int>>>());
    CHECK(captured_shape_snapshot.other == ts_type<TS<Int>>());
}

TEST_CASE("wiring contract: WIRE-PROJECTION-THROUGH-REF publishes a reference to the field (WIR-5)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ProjectionThroughRefGraph>(values<Bool>(true, false), values<Int>(1, 2)),
                 values<Int>(1, none));
    CHECK(captured_shape_snapshot.source == ts_type<REF<TS<Int>>>());
}

TEST_CASE("wiring contract: WIRE-REPEATED binds a repeated variable once, dereferenced (WIR-7, WIR-17)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<RepeatedGraph>(values<Int>(1)), values<Bool>(true));
    CHECK_THROWS(eval_node<RepeatedMismatchGraph>(values<Int>(1), values<Float>(1.0)));
}

TEST_CASE("wiring contract: WIRE-BUNDLE-IDENTITY counts names only when both bundles are named (WIR-15, WIR-17)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT((eval_node<SameBundlesGraph<Foo, Unnamed>>(values<Int>(1))), values<Bool>(true));
    CHECK_OUTPUT((eval_node<SameBundlesGraph<Foo, Foo>>(values<Int>(1))), values<Bool>(true));
    CHECK_THROWS((eval_node<SameBundlesGraph<Foo, Bar>>(values<Int>(1))));
    CHECK_OUTPUT((eval_node<TakesBundleGraph<Foo, Unnamed>>(values<Int>(1))), values<Int>(1));
    CHECK_OUTPUT((eval_node<TakesBundleGraph<Unnamed, Foo>>(values<Int>(1))), values<Int>(1));
    CHECK_THROWS((eval_node<TakesBundleGraph<Foo, Bar>>(values<Int>(1))));
    // Through a generic named pattern and a constrained variable too.
    register_case_operators();
    CHECK_OUTPUT((eval_node<TakesFooOfGraph<Unnamed>>(values<Int>(1))), values<Bool>(true));
    CHECK_OUTPUT((eval_node<TakesFooOfGraph<Foo>>(values<Int>(1))), values<Bool>(true));
    CHECK_THROWS((eval_node<TakesFooOfGraph<Bar>>(values<Int>(1))));
    CHECK_OUTPUT(eval_node<ConstrainedGraph>(values<Int>(1)), values<Bool>(true));
}

namespace
{
    // WIRE-BUNDLE-IDENTITY, field order: fields pair by name (WIR-15).
    using Pair      = TSB<"WiringContractPair", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using Riap      = TSB<"WiringContractRiap", Field<"b", TS<Int>>, Field<"a", TS<Int>>>;
    using UnnamedBA = UnNamedTSB<Field<"b", TS<Int>>, Field<"a", TS<Int>>>;

    template <typename Bundle>
    struct MakeAB
    {
        static constexpr auto name = "wiring_contract_make_ab";

        static void eval(In<"v", TS<Int>> v, Out<Bundle> out)
        {
            out.template field<"a">().set(v.value());
            out.template field<"b">().set(v.value() + 1);
        }
    };

    template <typename Bundle>
    struct TakesAB
    {
        static constexpr auto name = "wiring_contract_takes_ab";

        static void eval(In<"p", Bundle> p, Out<TS<Int>> out)
        {
            out.set(p.template field<"a">().value() * 10 + p.template field<"b">().value());
        }
    };

    template <typename Declared, typename Supplied>
    struct TakesABGraph
    {
        static constexpr auto name = "wiring_contract_takes_ab_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> v)
        {
            const Port<void> supplied{w, wire<MakeAB<Supplied>>(w, v).erased()};
            return wire<TakesAB<Declared>>(w, supplied);
        }
    };
}  // namespace

TEST_CASE("wiring contract: bundles pair fields by name; different names never bind (WIR-15)")
{
    stdlib::register_standard_operators();
    const auto *pair       = schema_descriptor<Pair>::ts_meta();
    const auto *riap       = schema_descriptor<Riap>::ts_meta();
    const auto *unnamed_ba = schema_descriptor<UnnamedBA>::ts_meta();
    // Names conflict only when both bundles are named, at any depth.
    CHECK(time_series_bundle_names_conflict(pair, riap));
    CHECK_FALSE(time_series_bundle_names_conflict(pair, unnamed_ba));
    CHECK_FALSE(time_series_bundle_names_conflict(pair, pair));
    CHECK(time_series_bundle_names_conflict(schema_descriptor<TSL<Pair, 2>>::ts_meta(),
                                            schema_descriptor<TSL<Riap, 2>>::ts_meta()));
    CHECK(time_series_bundle_names_conflict(schema_descriptor<REF<Pair>>::ts_meta(), riap));
    // Wiring refuses them whatever alternative could carry the value.
    CHECK_FALSE(graph_wiring_detail::input_accepts_output_schema(pair, riap));
    CHECK_THROWS((eval_node<TakesABGraph<Pair, Riap>>(values<Int>(1))));
    // A reordered unnamed bundle pairs by name: a * 10 + b is 12.
    CHECK_OUTPUT((eval_node<TakesABGraph<Pair, UnnamedBA>>(values<Int>(1))), values<Int>(12));
    CHECK_OUTPUT((eval_node<TakesABGraph<UnnamedBA, Pair>>(values<Int>(1))), values<Int>(12));
}

TEST_CASE("wiring contract: WIRE-SPECIFICITY selects the most specific candidate (WIR-16, WIR-18)")
{
    stdlib::register_standard_operators();
    register_case_operators();
    CHECK_OUTPUT(eval_node<PickIntGraph>(values<Int>(1)), values<Str>("int"s));
    CHECK_OUTPUT(eval_node<PickFloatGraph>(values<Float>(1.0)), values<Str>("generic"s));
    CHECK_OUTPUT(eval_node<PickListGraph>(values<Value>(list_delta<TS<Int>>({{0, 1}, {1, 2}}))), values<Str>("tsl-generic"s));
    CHECK_OUTPUT(eval_node<PickRefGraph>(values<Int>(1)), values<Str>("int"s));
}

TEST_CASE("wiring contract: WIRE-OPERATOR-CONTRACT allows a superset and a refinement (WIR-21 to WIR-23)")
{
    stdlib::register_standard_operators();
    register_case_operators();
    CHECK_OUTPUT(eval_node<DefaultUsedGraph>(values<Int>(1)), values<Str>("extra 2"s));
    CHECK_OUTPUT(eval_node<ExtraPassedGraph>(values<Int>(1)), values<Str>("extra 5"s));
    CHECK_OUTPUT(eval_node<RefinedGraph>(values<Int>(1)), values<Str>("refined"s));
    // An extra parameter without a default: no match without it, a match with it.
    CHECK_OUTPUT(eval_node<ExtraMissingGraph>(values<Int>(1)), values<Str>("fallback"s));
    CHECK_OUTPUT(eval_node<ExtraSuppliedGraph>(values<Int>(1)), values<Str>("scaled 3"s));
}

TEST_CASE("wiring contract: registration rejects a candidate without its operator's shape (WIR-22 to WIR-24)")
{
    stdlib::register_standard_operators();
    // Wider than the declared TS[int].
    CHECK_THROWS_WITH((register_overload<declares_int_, Wider>()),
                      Catch::Matchers::ContainsSubstring("widens 'ts'"));
    // Lacks the required declared 'rhs'.
    CHECK_THROWS_WITH((register_overload<declares_pair_, UnaryOnly>()),
                      Catch::Matchers::ContainsSubstring("lacks the declared parameter 'rhs'"));
    // May omit a declared optional parameter.
    CHECK_NOTHROW((register_overload<declares_optional_rhs_, UnaryOnly>()));
    // A declared type argument: required, never widened, and may be refined.
    CHECK_THROWS_WITH((register_overload<declares_type_arg_, NoTypeArg>()),
                      Catch::Matchers::ContainsSubstring("lacks the declared parameter 'tp'"));
    CHECK_THROWS_WITH((register_overload<declares_type_arg_, WiderTypeArg>()),
                      Catch::Matchers::ContainsSubstring("widens 'tp'"));
    CHECK_NOTHROW((register_overload<declares_type_arg_, NarrowerTypeArg>()));
    // A scalar refines a declared input it lifts into, and widens one it does not.
    CHECK_NOTHROW((register_overload<declares_int_, ScalarNamedTs>()));
    CHECK_THROWS_WITH((register_overload<declares_int_, StrScalarNamedTs>()),
                      Catch::Matchers::ContainsSubstring("widens 'ts': declared TS[int], candidate scalar str"));
    // A repeated variable: one type throughout, never two.
    CHECK_NOTHROW((register_overload<declares_same_, SameInts>()));
    CHECK_THROWS_WITH((register_overload<declares_same_, IntAndFloat>()),
                      Catch::Matchers::ContainsSubstring("repeated variable 'S' two types: TS[int] and TS[float]"));
    CHECK_THROWS_WITH((register_overload<declares_same_, TwoVariables>()),
                      Catch::Matchers::ContainsSubstring("repeated variable 'S'"));
    // A parameter named after another declaration does not fill this one by position.
    CHECK_THROWS_WITH((register_overload<declares_pair_, OnlyRhs>()),
                      Catch::Matchers::ContainsSubstring("lacks the declared parameter 'lhs'"));
    // A pack bounded at one argument cannot take two declared inputs.
    CHECK_THROWS_WITH((register_overload<declares_pair_, ArgsOnly, OperatorNodePack::Infer, OperatorPackCardinality{0, 1}>()),
                      Catch::Matchers::ContainsSubstring("takes at most 1 argument(s) but must take 2"));
    CHECK_NOTHROW((register_overload<declares_pair_, ArgsOnly, OperatorNodePack::Infer, OperatorPackCardinality{0, 2}>()));
    // A lifted candidate is checked as a node is.
    CHECK_THROWS_WITH((register_overload<declares_int_, lift<stdlib::scalar_add<Int>>>()),
                      Catch::Matchers::ContainsSubstring("widens the output"));
    // An input where the operator declares a scalar is another kind of parameter.
    CHECK_THROWS_WITH((register_overload<declares_scalar_, InputNamedN>()),
                      Catch::Matchers::ContainsSubstring("declares 'n' as a time-series input, the operator as a scalar"));
}

TEST_CASE("wiring contract: a pattern covers what it accepts, never more (WIR-23)")
{
    stdlib::register_standard_operators();
    // A constrained variable covers its members and nothing else.
    const TypePattern date_or_datetime = to_pattern<TS<ScalarVar<"D", Date, DateTime>>>();
    CHECK(ts_pattern_covers(date_or_datetime, to_pattern<TS<Date>>()));
    CHECK(ts_pattern_covers(date_or_datetime, to_pattern<TS<DateTime>>()));
    CHECK_FALSE(ts_pattern_covers(date_or_datetime, to_pattern<TS<Time>>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<TS<Date>>(), to_pattern<TS<ScalarVar<"T">>>()));
    // A bare variable covers anything; a structure never covers a bare variable.
    CHECK(ts_pattern_covers(to_pattern<TsVar<"S">>(), to_pattern<TSL<TS<Int>, 2>>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<TSL<TsVar<"E">, SIZE<"N">>>(), to_pattern<TsVar<"S">>()));
    // References are transparent (WIR-6).
    CHECK(ts_pattern_covers(to_pattern<TS<Int>>(), to_pattern<REF<TS<Int>>>()));
    // A frame whose metadata may be absent covers both frame forms.
    const TypePattern any_frame = to_pattern<TS<FrameOf<ScalarVar<"R">, OptionalFrameMetadata<ScalarVar<"M">>>>>();
    CHECK(ts_pattern_covers(any_frame, to_pattern<TS<FrameOf<ScalarVar<"R">>>>()));
    CHECK(ts_pattern_covers(any_frame, to_pattern<TS<FrameOf<ScalarVar<"R">, ScalarVar<"M">>>>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<TS<FrameOf<ScalarVar<"R">>>>(),
                                  to_pattern<TS<FrameOf<ScalarVar<"R">, ScalarVar<"M">>>>()));
    // Bundle names count only when both are named (WIR-15).
    using CoverFoo     = TSB<"WiringContractCoverFoo", Field<"a", TS<Int>>>;
    using CoverBar     = TSB<"WiringContractCoverBar", Field<"a", TS<Int>>>;
    using CoverUnnamed = UnNamedTSB<Field<"a", TS<Int>>>;
    CHECK(ts_pattern_covers(to_pattern<CoverUnnamed>(), to_pattern<CoverFoo>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<CoverFoo>(), to_pattern<CoverBar>()));
    // An unnamed candidate also takes other named bundles: wider than a named one.
    CHECK_FALSE(ts_pattern_covers(to_pattern<CoverFoo>(), to_pattern<CoverUnnamed>()));
    // Fields pair by name, in any order.
    CHECK(ts_pattern_covers(to_pattern<UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<ScalarVar<"T">>>>>(),
                            to_pattern<UnNamedTSB<Field<"b", TS<Float>>, Field<"a", TS<Int>>>>()));
    // A finite scalar variable domain can refine a concrete configuration.
    const auto integer_config = to_scalar_pattern<Int>();
    CHECK(scalar_pattern_covers(integer_config, to_scalar_pattern<ScalarVar<"Config", Int>>()));
    CHECK(scalar_pattern_covers(integer_config, to_scalar_pattern<ScalarVar<"Config", Int>>(), PatternCoverageMode::TypeCarrier));
    CHECK_FALSE(scalar_pattern_covers(integer_config, to_scalar_pattern<ScalarVar<"Config", Float>>()));
    CHECK_FALSE(scalar_pattern_covers(integer_config, to_scalar_pattern<ScalarVar<"Config", Int, Float>>()));
    CHECK_FALSE(scalar_pattern_covers(integer_config, to_scalar_pattern<ScalarVar<"Config">>()));
    // A nominal subtype refines its base, as input matching accepts it.
    {
        auto &registry = TypeRegistry::instance();
        const auto *integer = registry.value_type("int");
        const auto *base    = registry.bundle("tests.wiring_contract", "CoverBase", {{"a", integer}});
        const auto *derived = registry.bundle("tests.wiring_contract", "CoverDerived", {{"a", integer}, {"b", integer}}, {base});
        CHECK(scalar_pattern_covers(ScalarPattern::concrete(base), ScalarPattern::concrete(derived)));
        CHECK_FALSE(scalar_pattern_covers(ScalarPattern::concrete(derived), ScalarPattern::concrete(base)));
        CHECK(scalar_pattern_covers(ScalarPattern::concrete(base), ScalarPattern::var("Config", {derived})));
        CHECK_FALSE(scalar_pattern_covers(ScalarPattern::concrete(base), ScalarPattern::var("Config", {derived}),
                                          PatternCoverageMode::TypeCarrier));
        CHECK_FALSE(scalar_pattern_covers(ScalarPattern::concrete(derived), ScalarPattern::var("Config", {base})));
    }
    // A generic nominal bundle covers only its own origin.
    ScalarPattern origin_a = ScalarPattern::bundle();
    origin_a.bundle_origin = "WiringContractGenericA";
    ScalarPattern origin_b = origin_a;
    origin_b.bundle_origin = "WiringContractGenericB";
    CHECK(scalar_pattern_covers(origin_a, origin_a));
    CHECK_FALSE(scalar_pattern_covers(origin_a, origin_b));
    // A constrained list size covers a size variable within its constraints.
    CHECK(ts_pattern_covers(to_pattern<TSL<TS<Int>, SIZE<"N", 2, 3>>>(), to_pattern<TSL<TS<Int>, SIZE<"M", 2>>>()));
    CHECK_FALSE(ts_pattern_covers(to_pattern<TSL<TS<Int>, SIZE<"N", 2>>>(), to_pattern<TSL<TS<Int>, SIZE<"M">>>()));
    // Array shapes: rank, fixed extents and repeated variables count.
    const ScalarPattern matrix = to_scalar_pattern<ArrayOf<ScalarVar<"T">, SIZE<"R">, SIZE<"C">>>();
    const ScalarPattern square = to_scalar_pattern<ArrayOf<ScalarVar<"T">, SIZE<"N">, SIZE<"N">>>();
    CHECK(scalar_pattern_covers(matrix, square));
    CHECK(scalar_pattern_covers(matrix, to_scalar_pattern<ArrayOf<ScalarVar<"U">, 2, 3>>()));
    CHECK_FALSE(scalar_pattern_covers(square, matrix));
    CHECK_FALSE(scalar_pattern_covers(square, to_scalar_pattern<ArrayOf<ScalarVar<"U">, 2, 3>>()));
    CHECK(scalar_pattern_covers(square, to_scalar_pattern<ArrayOf<ScalarVar<"U">, SIZE<"M">, SIZE<"M">>>()));
    CHECK_FALSE(scalar_pattern_covers(to_scalar_pattern<ArrayOf<ScalarVar<"T">, 2>>(),
                                      to_scalar_pattern<ArrayOf<ScalarVar<"U">, 3>>()));
    CHECK_FALSE(scalar_pattern_covers(to_scalar_pattern<ArrayOf<ScalarVar<"T">, 2>>(),
                                      to_scalar_pattern<ArrayOf<ScalarVar<"U">, SIZE<"N">>>()));
    CHECK_FALSE(scalar_pattern_covers(matrix, to_scalar_pattern<ArrayOf<ScalarVar<"U">, SIZE<"N">>>()));
}

TEST_CASE("wiring contract: WIRE-FAILURES fails a tie and a call with no candidate (WIR-4, WIR-16)")
{
    stdlib::register_standard_operators();
    register_case_operators();
    CHECK_THROWS(eval_node<TiedGraph>(values<Int>(1)));
    CHECK_THROWS(eval_node<NoCandidateGraph>(values<Str>("x"s)));
}

namespace
{
    struct requires_ref_carrier_ : Operator<"wiring_contract_ref_carrier", In<"tick", TS<Int>>,
                                            TypeArg<"tp", REF<TS<Int>>>, Out<TS<Str>>> {};
    struct ValueCarrierCandidate
    {
        static void eval(In<"tick", TS<Int>>, TypeArg<"tp", TS<Int>>, Out<TS<Str>> out) { out.set(Str{"value"}); }
    };
    struct RefCarrierCandidate
    {
        static void eval(In<"tick", TS<Int>>, TypeArg<"tp", REF<TS<Int>>>, Out<TS<Str>> out) { out.set(Str{"ref"}); }
    };
    struct RefCarrierGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> tick)
        {
            return wire<requires_ref_carrier_>(w, tick, TypeCarrier::of_ts(ts_type<REF<TS<Int>>>())).as<TS<Str>>();
        }
    };
    struct accepts_unknown_tuple_ : Operator<"wiring_contract_unknown_tuple", In<"tick", TS<Int>>,
                                               Scalar<"values", UnknownTuple<ScalarVar<"T">>>, Out<TS<Str>>> {};
    struct accepts_any_tuple_ : Operator<"wiring_contract_any_tuple", In<"tick", TS<Int>>,
                                           Scalar<"values", UnknownTuple<>>, Out<TS<Str>>> {};
    struct HomogeneousTupleCandidate
    {
        static void eval(In<"tick", TS<Int>>, Scalar<"values", HomogeneousTuple<ScalarVar<"T">>>, Out<TS<Str>> out)
        { out.set(Str{"homogeneous"}); }
    };
    struct FixedTupleCandidate
    {
        static void eval(In<"tick", TS<Int>>, Scalar<"values", Tuple<ScalarVar<"A">, ScalarVar<"B">>>, Out<TS<Str>> out)
        { out.set(Str{"fixed"}); }
    };

}

TEST_CASE("wiring contract: type carriers use exact carried-type coverage")
{
    stdlib::register_standard_operators();
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_descriptor<Int>::value_meta();
    const auto *base = registry.bundle("tests.carried_coverage", "Base", {{"value", integer}});
    const auto *derived = registry.bundle("tests.carried_coverage", "Derived", {{"value", integer}}, {base});
    const auto base_pattern = ScalarPattern::concrete(base);
    const auto derived_pattern = ScalarPattern::concrete(derived);
    CHECK(scalar_pattern_covers(base_pattern, derived_pattern));
    CHECK_FALSE(scalar_pattern_covers(base_pattern, derived_pattern, PatternCoverageMode::TypeCarrier));
    CHECK(scalar_pattern_covers(base_pattern, base_pattern, PatternCoverageMode::TypeCarrier));
    CHECK_FALSE(scalar_pattern_covers(ScalarPattern::unknown_tuple(base_pattern),
                                     ScalarPattern::homogeneous_tuple(base_pattern)));
    CHECK_FALSE(scalar_pattern_covers(ScalarPattern::unknown_tuple(base_pattern),
                                     ScalarPattern::unknown_tuple(derived_pattern)));
    CHECK(scalar_pattern_covers(ScalarPattern::unknown_tuple(ScalarPattern::var("T")),
                               ScalarPattern::homogeneous_tuple(base_pattern)));
    CHECK(scalar_pattern_covers(ScalarPattern::unknown_tuple(base_pattern),
                               ScalarPattern::homogeneous_tuple(base_pattern), PatternCoverageMode::TypeCarrier));
    CHECK_FALSE(ts_pattern_covers(TypePattern::ts(base_pattern), TypePattern::concrete(registry.ts(derived)),
                                 PatternCoverageMode::TypeCarrier));
    CHECK_THROWS_WITH((register_overload<requires_ref_carrier_, ValueCarrierCandidate>()),
                      Catch::Matchers::ContainsSubstring("widens 'tp'"));
    CHECK_NOTHROW((register_overload<requires_ref_carrier_, RefCarrierCandidate>()));
    CHECK_OUTPUT(eval_node<RefCarrierGraph>(values<Int>(1)), values<Str>(Str{"ref"}));
}

TEST_CASE("wiring contract: compatible tuple forms refine operator declarations")
{
    stdlib::register_standard_operators();
    const auto unknown = to_scalar_pattern<UnknownTuple<ScalarVar<"T">>>();
    const auto homogeneous = to_scalar_pattern<HomogeneousTuple<ScalarVar<"U">>>();
    CHECK(scalar_pattern_covers(unknown, homogeneous));
    CHECK(scalar_pattern_covers(homogeneous, unknown));
    CHECK(scalar_pattern_covers(to_scalar_pattern<UnknownTuple<>>(), homogeneous));
    CHECK(scalar_pattern_covers(to_scalar_pattern<UnknownTuple<>>(), to_scalar_pattern<Tuple<ScalarVar<"A">, ScalarVar<"B">>>()));
    CHECK(scalar_pattern_covers(unknown, to_scalar_pattern<Tuple<ScalarVar<"U">, ScalarVar<"U">>>()));
    CHECK_FALSE(scalar_pattern_covers(unknown, to_scalar_pattern<Tuple<ScalarVar<"A">, ScalarVar<"B">>>()));
    CHECK_FALSE(scalar_pattern_covers(unknown, to_scalar_pattern<UnknownTuple<>>()));
    CHECK_FALSE(scalar_pattern_covers(unknown, to_scalar_pattern<Tuple<UnknownTuple<>, UnknownTuple<>>>()));
    CHECK_FALSE(scalar_pattern_covers(to_scalar_pattern<Tuple<ScalarVar<"A">>>(), homogeneous));
    CHECK_NOTHROW((register_overload<accepts_unknown_tuple_, HomogeneousTupleCandidate>()));
    CHECK_NOTHROW((register_overload<accepts_any_tuple_, FixedTupleCandidate>()));
    CHECK_THROWS((register_overload<accepts_unknown_tuple_, FixedTupleCandidate>()));
}


namespace
{
    // WIR-4: the error says where: the call, and the graphs that led to it.
    struct FailingInnerGraph
    {
        static constexpr auto name = "wiring_contract_failing_inner";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> v) { return wire<only_int_>(w, v).as<TS<Str>>(); }
    };
    struct FailingOuterGraph
    {
        static constexpr auto name = "wiring_contract_failing_outer";
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> v) { return wire<FailingInnerGraph>(w, v); }
    };
}  // namespace

TEST_CASE("wiring contract: a failure names the operator, the reasons and the wiring path (WIR-4)")
{
    stdlib::register_standard_operators();
    register_case_operators();
    CHECK_THROWS_WITH(eval_node<FailingOuterGraph>(values<Str>("x"s)),
                      Catch::Matchers::ContainsSubstring("no matching overload for operator 'wiring_contract_only_int'") &&
                          Catch::Matchers::ContainsSubstring("does not match TS[int]") &&
                          Catch::Matchers::ContainsSubstring(
                              "wiring path: wiring_contract_failing_outer -> wiring_contract_failing_inner"));
    // A compiled child graph (nested_, compile_subgraph) names itself too.
    CHECK_THROWS_WITH(compile_subgraph<FailingInnerGraph>(),
                      Catch::Matchers::ContainsSubstring("wiring path: wiring_contract_failing_inner"));
}

namespace
{
    // A C++ operator supplied to map_ compiles as a child graph.
    struct MapsOnlyIntGraph
    {
        static constexpr auto name = "wiring_contract_maps_only_int";
        static Port<TSD<Str, TS<Str>>> compose(Wiring &w)
        {
            auto v = wire<stdlib::nothing, TSD<Str, TS<Str>>>(w);
            return wire<stdlib::map_>(w, fn<only_int_>(), v).as<TSD<Str, TS<Str>>>();
        }
    };
}  // namespace

TEST_CASE("wiring contract: a callable's child graph names itself when unobserved (WIR-4)")
{
    stdlib::register_standard_operators();
    register_case_operators();
    // The callable's own failure is on its path, and the call that supplied it
    // on the calling graph's.
    CHECK_THROWS_WITH(eval_node<MapsOnlyIntGraph>(),
                      Catch::Matchers::ContainsSubstring("wiring path: wiring_contract_only_int") &&
                          Catch::Matchers::ContainsSubstring("wiring path: wiring_contract_maps_only_int"));
}

namespace
{
    void defer_wiring_failure(Wiring &w)
    {
        w.register_pre_rank_finalizer([](Wiring &target) {
            auto text = wire<stdlib::const_>(target, Str{"wrong type"});
            static_cast<void>(wire<only_int_>(target, text));
        });
    }

    struct DeferredOutputGraph
    {
        static constexpr auto name = "deferred_output_graph";
        static Port<TS<Int>> compose(Wiring &w)
        {
            defer_wiring_failure(w);
            return wire<stdlib::const_>(w, Int{1}).as<TS<Int>>();
        }
    };
    struct DeferredSinkGraph
    {
        static constexpr auto name = "deferred_sink_graph";
        static void compose(Wiring &w) { defer_wiring_failure(w); }
    };
}

TEST_CASE("wiring contract: compiled children retain their path through finalization")
{
    stdlib::register_standard_operators();
    register_case_operators();
    CHECK_THROWS_WITH(compile_subgraph<DeferredOutputGraph>(),
                      Catch::Matchers::ContainsSubstring("wiring path: deferred_output_graph"));
    CHECK_THROWS_WITH(compile_subgraph<DeferredSinkGraph>(),
                      Catch::Matchers::ContainsSubstring("wiring path: deferred_sink_graph"));
    CHECK_THROWS_WITH(eval_node<DeferredOutputGraph>(),
                      Catch::Matchers::ContainsSubstring("wiring path: deferred_output_graph"));
    CHECK_THROWS_WITH(build_graph<DeferredSinkGraph>(),
                      Catch::Matchers::ContainsSubstring("wiring path: deferred_sink_graph"));
}

TEST_CASE("wiring contract: finishing a labelled root restores its closed composition path")
{
    stdlib::register_standard_operators();
    register_case_operators();
    for (bool snapshot : {false, true})
    {
        // Front ends close composition before finishing the labelled wiring.
        Wiring w;
        w.label("deferred_root");
        defer_wiring_failure(w);
        CHECK_THROWS_WITH(snapshot ? w.snapshot() : std::move(w).finish(),
                          Catch::Matchers::ContainsSubstring("wiring path: deferred_root"));
        CHECK(w.current_wiring_path().empty());
    }
}

namespace
{
    // wire<X> of a generic node and dispatch to it as a candidate take the
    // same derived payloads (hgraph#2284).
    using Base2284 = NominalBundle<"tests.hgraph2284", "Base", false, BundleParents<>, BundleArguments<>, Field<"x", Int>>;
    using Middle2284 = NominalBundle<"tests.hgraph2284", "Middle", false, BundleParents<Base2284>, BundleArguments<>, Field<"x", Int>>;
    using Derived2284 = NominalBundle<"tests.hgraph2284", "Derived", false, BundleParents<Middle2284>, BundleArguments<>, Field<"x", Int>>;
    using Other2284 = NominalBundle<"tests.hgraph2284", "Other", false, BundleParents<>, BundleArguments<>, Field<"x", Int>>;

    template <typename Schema>
    struct Make2284
    {
        static constexpr auto name = "make_2284";
        static void eval(In<"v", TS<Int>>, Out<Schema>) {}
    };
    struct Plain2284
    {
        static constexpr auto name = "plain_2284";
        static void eval(In<"a", TS<Base2284>>, Out<TS<Int>>) {}
    };
    struct Generic2284
    {
        static constexpr auto name = "generic_2284";
        static void eval(In<"a", TS<Base2284>>, In<"b", TS<ScalarVar<"T">>>, Out<TS<Int>>) {}
    };
    template <typename... Constraints>
    struct Bounded2284
    {
        static constexpr auto name = "bounded_2284";
        static void eval(In<"a", TS<ScalarVar<"T", Constraints...>>>, Out<TS<ScalarVar<"T", Constraints...>>>) {}
    };
    struct Repeated2284
    {
        static constexpr auto name = "repeated_2284";
        static void eval(In<"a", TS<ScalarVar<"T">>>, In<"b", TS<ScalarVar<"T">>>, Out<TS<ScalarVar<"T">>>) {}
    };
    template <typename Key>
    struct Keyed2284
    {
        static constexpr auto name = "keyed_2284";
        static void eval(In<"a", TSD<Key, TS<Base2284>>>, In<"b", TS<ScalarVar<"T">>>, Out<TS<Int>>) {}
    };
    struct Set2284
    {
        static constexpr auto name = "set_2284";
        static void eval(In<"a", TSS<Base2284>>, In<"b", TS<ScalarVar<"T">>>, Out<TS<Int>>) {}
    };
    template <typename Declared>
    struct Produces2284
    {
        static constexpr auto name = "produces_2284";
        static void eval(In<"b", TS<ScalarVar<"U">>>, Out<Declared>) {}
    };

    // One operator per row, so each has a single candidate.
    template <fixed_string Name>
    struct Op2284 : Operator<Name, In<"a", TsVar<"A">>, Out<TsVar<"O">>> {};
    template <fixed_string Name>
    struct Op2284B : Operator<Name, In<"a", TsVar<"A">>, In<"b", TsVar<"B">>, Out<TsVar<"O">>> {};

    /** The output schema the call wires with; it throws when it is refused. */
    template <typename X, typename... Supplied>
    const TSValueTypeMetaData *wired()
    {
        Wiring w;
        const auto v = wire<stdlib::const_>(w, Int{1}).template as<TS<Int>>();
        // Erased ports, so the call is checked when it is wired and not when it is compiled.
        return wire<X>(w, Port<void>{w, wire<Make2284<Supplied>>(w, v).erased()}...).erased().schema;
    }
    template <fixed_string Row, typename X, typename... Supplied>
    void check_each(const TSValueTypeMetaData *direct, const TSValueTypeMetaData *dispatched)
    {
        using Op = std::conditional_t<sizeof...(Supplied) == 1, Op2284<Row>, Op2284B<Row>>;
        register_overload<Op, X>();
        CHECK((wired<X, Supplied...>()) == direct);
        CHECK((wired<Op, Supplied...>()) == dispatched);
    }
    template <fixed_string Row, typename X, typename... Supplied>
    void check_both(const TSValueTypeMetaData *expected)
    {
        check_each<Row, X, Supplied...>(expected, expected);
    }
    template <fixed_string Row, typename X, typename... Supplied>
    void check_neither()
    {
        using Op = std::conditional_t<sizeof...(Supplied) == 1, Op2284<Row>, Op2284B<Row>>;
        register_overload<Op, X>();
        CHECK_THROWS((wired<X, Supplied...>()));
        CHECK_THROWS((wired<Op, Supplied...>()));
    }
}  // namespace

TEST_CASE("wiring: wire<X> and dispatch accept the same derived bundles", "[hgraph#2284]")
{
    stdlib::register_standard_operators();
    const auto *integer = ts_type<TS<Int>>();
    const auto *base    = ts_type<TS<Base2284>>();
    const auto *middle  = ts_type<TS<Middle2284>>();
    CHECK((wired<Plain2284, TS<Derived2284>>()) == integer);
    check_both<"accept_2284_generic", Generic2284, TS<Derived2284>, TS<Int>>(integer);
    check_both<"accept_2284_bounded", Bounded2284<Base2284>, TS<Derived2284>>(base);
    // The nearest constraint wins, whatever the declaration order.
    check_both<"accept_2284_nearest", Bounded2284<Base2284, Middle2284>, TS<Derived2284>>(middle);
    check_both<"accept_2284_nearest_reversed", Bounded2284<Middle2284, Base2284>, TS<Derived2284>>(middle);
    // A repeated variable accepts what derives from its first binding.
    check_both<"accept_2284_repeated", Repeated2284, TS<Base2284>, TS<Derived2284>>(base);
    check_both<"accept_2284_keyed", Keyed2284<Int>, TSD<Int, TS<Derived2284>>, TS<Int>>(integer);
}

TEST_CASE("wiring: wire<X> and dispatch refuse the same bundles", "[hgraph#2284]")
{
    stdlib::register_standard_operators();
    check_neither<"refuse_2284_generic", Generic2284, TS<Other2284>, TS<Int>>();
    check_neither<"refuse_2284_bounded", Bounded2284<Base2284>, TS<Other2284>>();
    check_neither<"refuse_2284_repeated", Repeated2284, TS<Derived2284>, TS<Base2284>>();
    // Keys and set elements are exact.
    check_neither<"refuse_2284_key", Keyed2284<Base2284>, TSD<Derived2284, TS<Base2284>>, TS<Int>>();
    check_neither<"refuse_2284_set", Set2284, TSS<Derived2284>, TS<Int>>();
}

TEST_CASE("wiring: a requested output is matched exactly", "[hgraph#2284]")
{
    stdlib::register_standard_operators();
    Wiring     w;
    const auto v = wire<stdlib::const_>(w, Int{1}).as<TS<Int>>();
    CHECK_THROWS((wire<Produces2284<TS<Base2284>>, TS<Derived2284>>(w, v)));
    CHECK_THROWS((wire<Produces2284<TS<ScalarVar<"T", Base2284>>>, TS<Derived2284>>(w, v)));
    CHECK_NOTHROW((wire<Produces2284<TS<ScalarVar<"T", Base2284>>>, TS<Base2284>>(w, v)));
}

namespace
{
    // The storage category takes no part in type resolution, through wire<X>
    // and dispatch alike (hgraph#2285). The nodes are those of hgraph#2284.
    template <typename T>
    using Box2285 = NominalBundle<"tests.hgraph2285", "Box", false, BundleParents<>, BundleArguments<T>, Field<"v", T>>;

    template <typename Declared>
    struct Takes2285
    {
        static constexpr auto name = "takes_2285";
        static void eval(In<"a", Declared>, Out<TS<Int>>) {}
    };
    template <typename Declared>
    struct TakesBoth2285
    {
        static constexpr auto name = "takes_both_2285";
        static void eval(In<"a", Declared>, In<"b", TS<ScalarVar<"U">>>, Out<TS<Int>>) {}
    };
    struct Unbox2285
    {
        static constexpr auto name = "unbox_2285";
        static void eval(In<"a", TS<Box2285<ScalarVar<"T">>>>, Out<TS<ScalarVar<"T">>>) {}
    };
    template <typename Schema>
    struct Pass2285
    {
        static constexpr auto name = "pass_2285";
        static void eval(In<"a", Schema> a, Out<Schema> out) { apply_delta(out, capture_delta(a.base()).view()); }
    };
    struct ReadX2285
    {
        static constexpr auto name = "read_x_2285";
        static void eval(In<"a", TS<Base2284>> a, Out<TS<Int>> out)
        {
            out.set(a.base().value().as_bundle().at(0).checked_as<Int>());
        }
    };
    struct Rank2285 : Operator<"rank_2285", In<"a", TsVar<"A">>, Out<TsVar<"O">>> {};
    struct RankBase2285
    {
        static constexpr auto name = "rank_base_2285";
        static void eval(In<"a", TS<Base2284>>, Out<TS<Base2284>>) {}
    };
    struct RankMiddle2285
    {
        static constexpr auto name = "rank_middle_2285";
        static void eval(In<"a", TS<Middle2284>>, Out<TS<Middle2284>>) {}
    };
    template <typename Declared>
    struct EmitX2285
    {
        static constexpr auto name = "emit_x_2285";
        static void eval(In<"v", TS<Int>> v, Out<TS<Declared>> out)
        {
            auto         &plans = ValuePlanFactory::instance();
            BundleBuilder builder{plans.type_for(scalar_descriptor<Base2284>::value_meta())};
            builder.set("x", Value{Int{v.value()}});
            const Value plain = builder.build();
            apply_delta(out, Value{plans.type_for(scalar_descriptor<Declared>::value_meta()), plain.view()}.view());
        }
    };
    template <typename Declared>
    struct ReadStored2285
    {
        static auto compose(Wiring &w, Port<TS<Int>> v) -> Port<TS<Int>>
        {
            const Port<void> stored{w, wire<EmitX2285<Declared>>(w, v).erased()};
            const Port<void> passed{w, wire<Pass2285<TS<ScalarVar<"T">>>>(w, stored).erased()};
            return wire<ReadX2285>(w, passed);
        }
    };

    template <std::size_t A, std::size_t B>
    consteval fixed_string<A + B - 1> row_name(const fixed_string<A> &prefix, const char (&suffix)[B])
    {
        char joined[A + B - 1]{};
        for (std::size_t i = 0; i + 1 < A; ++i) { joined[i] = prefix.value[i]; }
        for (std::size_t i = 0; i < B; ++i) { joined[A - 1 + i] = suffix[i]; }
        return fixed_string<A + B - 1>{joined};
    }
    template <template <typename> typename Stored, fixed_string Row>
    void check_storage_is_not_compared()
    {
        const auto *integer = ts_type<TS<Int>>();
        const auto *base    = ts_type<TS<Base2284>>();
        const auto *middle  = ts_type<TS<Middle2284>>();
        // Where every use of the variable is shared, wire<X> keeps the storage
        // it was given (hgraph#2444).
        const auto *kept = std::is_same_v<Stored<Base2284>, Shared<Base2284>> ? ts_type<TS<Shared<Base2284>>>() : base;
        // A repeated variable, in both orders, and one that is used once.
        check_both<row_name(Row, "_plain_stored"), Repeated2284, TS<Base2284>, TS<Stored<Base2284>>>(base);
        check_both<row_name(Row, "_stored_plain"), Repeated2284, TS<Stored<Base2284>>, TS<Base2284>>(base);
        check_each<row_name(Row, "_stored_stored"), Repeated2284, TS<Stored<Base2284>>, TS<Stored<Base2284>>>(kept, base);
        check_each<row_name(Row, "_single"), Bounded2284<>, TS<Stored<Base2284>>>(kept, base);
        // Concrete, generic nominal and constrained parameters, derived payloads included.
        check_both<row_name(Row, "_concrete"), Takes2285<TS<Base2284>>, TS<Stored<Base2284>>>(integer);
        check_both<row_name(Row, "_generic_node"), Generic2284, TS<Stored<Derived2284>>, TS<Int>>(integer);
        check_both<row_name(Row, "_box"), Unbox2285, TS<Stored<Box2285<Int>>>>(integer);
        check_both<row_name(Row, "_nearest"), Bounded2284<Base2284, Middle2284>, TS<Stored<Derived2284>>>(middle);
        // The parameter can name the category itself.
        check_both<row_name(Row, "_declared"), TakesBoth2285<TS<Stored<Base2284>>>, TS<Stored<Base2284>>, TS<Int>>(integer);
        check_both<row_name(Row, "_declared_plain"), TakesBoth2285<TS<Stored<Base2284>>>, TS<Base2284>, TS<Int>>(integer);
        check_both<row_name(Row, "_constraint"), Bounded2284<Stored<Base2284>>, TS<Base2284>>(base);
        check_neither<row_name(Row, "_other"), Generic2284, TS<Stored<Other2284>>, TS<Int>>();
        check_neither<row_name(Row, "_wider"), Repeated2284, TS<Stored<Derived2284>>, TS<Base2284>>();
    }
}  // namespace

TEST_CASE("wiring: a storage category takes no part in type resolution", "[hgraph#2285]")
{
    stdlib::register_standard_operators();
    check_storage_is_not_compared<Owned, "owned_2285">();
    check_storage_is_not_compared<Shared, "shared_2285">();
}

TEST_CASE("wiring: wire<X> accepts a storage category below another scalar", "[hgraph#2285][hgraph#2444]")
{
    stdlib::register_standard_operators();
    // The variable binds the bare element type, and the input keeps the layout
    // the port has. test_nested_storage_resolution.cpp covers what it resolves to.
    const auto *integer = ts_type<TS<Int>>();
    CHECK((wired<Takes2285<TS<Set<ScalarVar<"T">>>>, TS<Set<Owned<Int>>>>()) == integer);
    CHECK((wired<Takes2285<TS<Map<Int, ScalarVar<"T">>>>, TS<Map<Int, Owned<Base2284>>>>()) == integer);
    CHECK((wired<Takes2285<TS<HomogeneousTuple<ScalarVar<"T">>>>, TS<HomogeneousTuple<Owned<Base2284>>>>()) == integer);
}

TEST_CASE("wiring: a stored payload ranks candidates as its type does", "[hgraph#2285]")
{
    stdlib::register_standard_operators();
    register_overload<Rank2285, RankBase2285>();
    register_overload<Rank2285, RankMiddle2285>();
    CHECK((wired<Rank2285, TS<Derived2284>>()) == ts_type<TS<Middle2284>>());
    CHECK((wired<Rank2285, TS<Owned<Derived2284>>>()) == ts_type<TS<Middle2284>>());
    CHECK((wired<Rank2285, TS<Shared<Derived2284>>>()) == ts_type<TS<Middle2284>>());
}

TEST_CASE("wiring: a stored payload reaches a generic node's output", "[hgraph#2285]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT((eval_node<ReadStored2285<Base2284>>(values<Int>(7, 8))), values<Int>(7, 8));
    CHECK_OUTPUT((eval_node<ReadStored2285<Owned<Base2284>>>(values<Int>(7, 8))), values<Int>(7, 8));
    CHECK_OUTPUT((eval_node<ReadStored2285<Shared<Base2284>>>(values<Int>(7, 8))), values<Int>(7, 8));
}

namespace
{
    // The standard operators over a container whose elements are stored, as a
    // Python field of a recursive base class is (hgraph#2444).
    struct Beside2444
    {
        static constexpr auto name = "beside_2444";
        static void eval(In<"a", TS<HomogeneousTuple<ScalarVar<"T">>>>, In<"b", TS<ScalarVar<"T">>>, Out<TS<ScalarVar<"T">>>)
        {
        }
    };
    template <typename Element>
    Value element_2444(Int x)
    {
        auto         &plans = ValuePlanFactory::instance();
        BundleBuilder builder{plans.type_for(scalar_descriptor<Base2284>::value_meta())};
        builder.set("x", Value{x});
        const Value plain = builder.build();
        return Value{plans.type_for(scalar_descriptor<Element>::value_meta()), plain.view()};
    }
    template <typename Element>
    struct EmitTuple2444
    {
        static constexpr auto name = "emit_tuple_2444";
        static void eval(In<"v", TS<Int>> v, Out<TS<HomogeneousTuple<Element>>> out)
        {
            const auto *schema = scalar_descriptor<HomogeneousTuple<Element>>::value_meta();
            ListBuilder builder{ValuePlanFactory::instance().type_for(schema->element_type), *schema};
            const Value value = element_2444<Element>(v.value());
            builder.push_back(value.view());
            out.apply(builder.build().view());
        }
    };
    template <typename Element>
    struct EmitMap2444
    {
        static constexpr auto name = "emit_map_2444";
        static void eval(In<"v", TS<Int>> v, Out<TS<Map<Str, Element>>> out)
        {
            auto       &plans = ValuePlanFactory::instance();
            MapBuilder  builder{plans.type_for(scalar_descriptor<Str>::value_meta()),
                               plans.type_for(scalar_descriptor<Element>::value_meta())};
            const Value key{Str{"a"}};
            const Value value = element_2444<Element>(v.value());
            builder.set_item(key.view(), value.view());
            out.apply(builder.build().view());
        }
    };
    struct NewestX2444
    {
        static constexpr auto name = "newest_x_2444";
        static void eval(In<"s", TSS<Base2284>> s, Out<TS<Int>> out)
        {
            Int newest = 0;
            const auto members = s.base().value().as_set();
            for (const auto item : members)
            {
                newest = std::max(newest, item.concrete().as_bundle().at(0).checked_as<Int>());
            }
            out.set(newest);
        }
    };
    template <typename Element>
    struct MapItem2444
    {
        static auto compose(Wiring &w, Port<TS<Int>> v) -> Port<TS<Int>>
        {
            const auto item = wire<stdlib::getitem_>(w, wire<EmitMap2444<Element>>(w, v), Str{"a"});
            return wire<ReadX2285>(w, Port<void>{w, item.erased()});
        }
    };
    template <typename Element>
    struct TupleItem2444
    {
        static auto compose(Wiring &w, Port<TS<Int>> v) -> Port<TS<Int>>
        {
            const auto item = wire<stdlib::getitem_>(w, wire<EmitTuple2444<Element>>(w, v), Int{0});
            return wire<ReadX2285>(w, Port<void>{w, item.erased()});
        }
    };
    template <typename Element>
    struct TupleToSet2444
    {
        static auto compose(Wiring &w, Port<TS<Int>> v) -> Port<TS<Int>>
        {
            const auto set = wire<stdlib::convert, TSS<Base2284>>(w, wire<EmitTuple2444<Element>>(w, v));
            return wire<NewestX2444>(w, Port<void>{w, set.erased()});
        }
    };
    template <typename Element>
    void check_standard_operators_2444()
    {
        CHECK_OUTPUT((eval_node<MapItem2444<Element>>(values<Int>(7, 8))), values<Int>(7, 8));
        CHECK_OUTPUT((eval_node<TupleItem2444<Element>>(values<Int>(7, 8))), values<Int>(7, 8));
        CHECK_OUTPUT((eval_node<TupleToSet2444<Element>>(values<Int>(7, 8))), values<Int>(7, 8));
    }
}  // namespace

TEST_CASE("wiring: the standard operators take a container of stored elements", "[hgraph#2444]")
{
    stdlib::register_standard_operators();
    SECTION("plain") { check_standard_operators_2444<Base2284>(); }
    SECTION("owned") { check_standard_operators_2444<Owned<Base2284>>(); }
}

TEST_CASE("wiring: a derived payload is taken beside a stored element", "[hgraph#2284][hgraph#2444]")
{
    stdlib::register_standard_operators();
    using Elements = TS<HomogeneousTuple<Owned<Base2284>>>;
    const auto *base = ts_type<TS<Base2284>>();
    check_both<"beside_2444_derived", Beside2444, Elements, TS<Derived2284>>(base);
    check_both<"beside_2444_owned", Beside2444, Elements, TS<Owned<Derived2284>>>(base);
}

namespace
{
    // WIR-15 through operator dispatch: the supplied bundle has the declared
    // fields in another order (hgraph#2319). a * 10 + b is 12.
    template <typename Element>
    using ABOf        = UnNamedTSB<Field<"a", TS<Element>>, Field<"b", TS<Element>>>;
    using GenericAB   = ABOf<ScalarVar<"T">>;
    using SuppliedBA  = UnNamedTSB<Field<"b", TS<Int>>, Field<"a", TS<Int>>>;
    using WrongNameBC = UnNamedTSB<Field<"b", TS<Int>>, Field<"c", TS<Int>>>;
    using WrongTypeBA = UnNamedTSB<Field<"b", TS<Str>>, Field<"a", TS<Int>>>;

    struct reordered_ : Operator<"wiring_contract_reordered", In<"p", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct reordered_int_ : Operator<"wiring_contract_reordered_int", In<"p", TsVar<"S">>, Out<TS<Int>>>
    {
    };

    template <typename Bundle>
    Int read_ab(const Bundle &p)
    {
        return p.template field<"a">().base().value().template checked_as<Int>() * 10 +
               p.template field<"b">().base().value().template checked_as<Int>();
    }

    struct ReorderedInt
    {
        static void eval(In<"p", ABOf<Int>> p, Out<TS<Int>> out)
        {
            out.set(p.field<"a">().value() * 10 + p.field<"b">().value());
        }
    };
    struct ReorderedGeneric
    {
        static void eval(In<"p", GenericAB> p, Out<TS<Int>> out) { out.set(read_ab(p)); }
    };
    struct ReorderedNested
    {
        static void eval(In<"p", UnNamedTSB<Field<"x", TS<Int>>, Field<"q", GenericAB>>> p, Out<TS<Int>> out)
        {
            out.set(p.field<"x">().value() * 100 + read_ab(p.field<"q">()));
        }
    };
    struct ReorderedInList
    {
        static void eval(In<"p", TSL<GenericAB, 2>> p, Out<TS<Int>> out) { out.set(read_ab(p[1])); }
    };
    struct ReorderedInDict
    {
        static void eval(In<"p", TSD<Int, GenericAB>> p, Out<TS<Int>> out) { out.set(read_ab(p[Int{7}])); }
    };

    template <typename Bundle>
    struct MakeReordered
    {
        static constexpr auto name = "wiring_contract_make_reordered";
        static void eval(In<"v", TS<Int>> v, Out<Bundle> out)
        {
            out.template field<"a">().set(v.value());
            out.template field<"b">().set(v.value() + 1);
        }
    };
    struct MakeReorderedNested
    {
        static constexpr auto name = "wiring_contract_make_reordered_nested";
        static void eval(In<"v", TS<Int>> v, Out<UnNamedTSB<Field<"q", SuppliedBA>, Field<"x", TS<Int>>>> out)
        {
            out.field<"x">().set(Int{3});
            out.field<"q">().field<"a">().set(v.value());
            out.field<"q">().field<"b">().set(v.value() + 1);
        }
    };

    template <typename Op, typename Make>
    struct ReorderedGraph
    {
        static constexpr auto name = "wiring_contract_reordered_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> v)
        {
            return wire<Op>(w, wire<Make>(w, v)).template as<TS<Int>>();
        }
    };
    struct ReorderedListGraph
    {
        static constexpr auto name = "wiring_contract_reordered_list_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> v)
        {
            const auto item = wire<MakeReordered<SuppliedBA>>(w, v).erased();
            const Port<void> list{w, WiringPortRef::structural_source(schema_descriptor<TSL<SuppliedBA, 2>>::ts_meta(),
                                                                      {item, item})};
            return wire<reordered_>(w, list).as<TS<Int>>();
        }
    };
    // The bundle is a structure of two ports, with no node of its own.
    template <typename Op>
    struct ReorderedStructureGraph
    {
        static constexpr auto name = "wiring_contract_reordered_structure_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            const Port<void> supplied{w, WiringPortRef::structural_source(schema_descriptor<SuppliedBA>::ts_meta(),
                                                                          {b.erased(), a.erased()})};
            return wire<Op>(w, supplied).template as<TS<Int>>();
        }
    };

    // A scalar Bundle value lifted to the parameter's TSB, its fields in the
    // other order.
    template <typename Element>
    using ValueBA = UnNamedBundle<Field<"b", Element>, Field<"a", Int>>;

    template <typename Schema, typename... Fields>
    Value bundle_value(Fields &&...fields)
    {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(scalar_descriptor<Schema>::value_meta())};
        std::size_t   index = 0;
        (builder.set(index++, Value{std::forward<Fields>(fields)}), ...);
        return builder.build();
    }
    Value value_ba() { return bundle_value<ValueBA<Int>>(Int{2}, Int{1}); }

    struct reordered_named_ : Operator<"wiring_contract_reordered_named", In<"p", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    // A named target is matched without interning its name.
    struct ReorderedNamed
    {
        static void eval(In<"p", TSB<"WiringContractReorderedAB", Field<"a", TS<ScalarVar<"T">>>,
                                     Field<"b", TS<ScalarVar<"T">>>>> p,
                         Out<TS<Int>> out)
        {
            out.set(read_ab(p));
        }
    };

    struct reordered_list_ : Operator<"wiring_contract_reordered_list", In<"p", TsVar<"S">>, Out<TS<Int>>>
    {
    };
    struct ReorderedInGrowingList
    {
        static void eval(In<"p", TSL<GenericAB>> p, Out<TS<Int>> out) { out.set(read_ab(p[1])); }
    };

    template <typename Op, Value (*Supplied)()>
    struct LiftedValueGraph
    {
        static constexpr auto name = "wiring_contract_lifted_value_graph";
        static Port<TS<Int>> compose(Wiring &w) { return wire<Op>(w, Supplied()).template as<TS<Int>>(); }
    };
    struct ConstValueGraph
    {
        static constexpr auto name = "wiring_contract_const_value_graph";
        static Port<TS<Int>> compose(Wiring &w)
        {
            return wire<ReorderedInt>(w, wire<stdlib::const_>(w, value_ba(), schema_descriptor<ABOf<Int>>::ts_meta()))
                .as<TS<Int>>();
        }
    };
    Value value_nested()
    {
        return bundle_value<UnNamedBundle<Field<"q", ValueBA<Int>>, Field<"x", Int>>>(value_ba(), Int{3});
    }
    Value value_list()
    {
        const Value item = value_ba();
        ListBuilder builder{ValuePlanFactory::instance().type_for(scalar_descriptor<ValueBA<Int>>::value_meta())};
        builder.push_back(item.view());
        builder.push_back(item.view());
        return builder.build();
    }
    Value value_wrong_name() { return bundle_value<UnNamedBundle<Field<"b", Int>, Field<"c", Int>>>(Int{2}, Int{1}); }
    Value value_wrong_type() { return bundle_value<ValueBA<Str>>("x"s, Int{1}); }

    void register_reordered_operators()
    {
        stdlib::register_standard_operators();
        register_overload<reordered_, ReorderedGeneric>();
        register_overload<reordered_, ReorderedNested>();
        register_overload<reordered_, ReorderedInList>();
        register_overload<reordered_, ReorderedInDict>();
        register_overload<reordered_int_, ReorderedInt>();
        register_overload<reordered_named_, ReorderedNamed>();
        register_overload<reordered_list_, ReorderedInGrowingList>();
    }
}  // namespace

TEST_CASE("wiring contract: a candidate accepts a bundle's fields in any order (WIR-15)", "[hgraph#2319]")
{
    register_reordered_operators();
    CHECK_OUTPUT((eval_node<ReorderedGraph<reordered_, MakeReordered<SuppliedBA>>>(values<Int>(1))), values<Int>(12));
    CHECK_OUTPUT((eval_node<ReorderedGraph<reordered_int_, MakeReordered<SuppliedBA>>>(values<Int>(1))), values<Int>(12));
    CHECK_OUTPUT((eval_node<ReorderedGraph<reordered_, MakeReorderedNested>>(values<Int>(1))), values<Int>(312));
}

TEST_CASE("wiring contract: a reordered bundle inside a list or a dictionary (WIR-15)", "[hgraph#2319]")
{
    register_reordered_operators();
    CHECK_OUTPUT(eval_node<ReorderedListGraph>(values<Int>(1)), values<Int>(12));
    ResolutionMap map;
    CHECK(input_ts_pattern_match(to_pattern<TSD<Int, GenericAB>>(), schema_descriptor<TSD<Int, SuppliedBA>>::ts_meta(), map));
    CHECK(map.find_scalar("T") == scalar_descriptor<Int>::value_meta());
    ResolutionMap strict;
    CHECK(ts_pattern_match(to_pattern<TSD<Int, GenericAB>>(), schema_descriptor<TSD<Int, SuppliedBA>>::ts_meta(), strict));
}

TEST_CASE("wiring contract: a reordered structure of ports reads each field by name (WIR-15)", "[hgraph#2319]")
{
    register_reordered_operators();
    CHECK_OUTPUT((eval_node<ReorderedStructureGraph<reordered_>>(values<Int>(1), values<Int>(2))), values<Int>(12));
    CHECK_OUTPUT((eval_node<ReorderedStructureGraph<ReorderedInt>>(values<Int>(1), values<Int>(2))), values<Int>(12));
}

namespace
{
    template <typename Bundle>
    struct ForwardRef2556
    {
        static constexpr auto name = "forward_ref_2556";
        static void eval(In<"p", REF<Bundle>> p, Out<REF<Bundle>> out) { out.set(p.value()); }
    };
    using Outer2556     = UnNamedTSB<Field<"q", ABOf<Int>>, Field<"x", TS<Int>>>;
    using OuterList2556 = UnNamedTSB<Field<"q", TSL<ABOf<Int>, 1>>, Field<"x", TS<Int>>>;
    struct ReadOuter2556
    {
        static constexpr auto name = "read_outer_2556";
        static void eval(In<"p", Outer2556> p, Out<TS<Int>> out)
        {
            out.set(p.field<"x">().value() * 100 + read_ab(p.field<"q">()));
        }
    };
    struct ReadOuterList2556
    {
        static constexpr auto name = "read_outer_list_2556";
        static void eval(In<"p", OuterList2556> p, Out<TS<Int>> out)
        {
            out.set(p.field<"x">().value() * 100 + read_ab(p.field<"q">()[0]));
        }
    };
    // The supplied bundle is a member of an assembled one, read through a REF.
    template <bool SourceIsRef, bool InList>
    struct ReferencedMemberGraph2556
    {
        static constexpr auto name = "referenced_member_graph_2556";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> v)
        {
            WiringPortRef item = wire<MakeReordered<SuppliedBA>>(w, v).erased();
            if constexpr (SourceIsRef) { item = wire<ForwardRef2556<SuppliedBA>>(w, Port<void>{w, item}).erased(); }
            if constexpr (InList)
            {
                item = WiringPortRef::structural_source(ts_type<TSL<ABOf<Int>, 1>>(), {item});
            }
            using Outer  = std::conditional_t<InList, OuterList2556, Outer2556>;
            using Reader = std::conditional_t<InList, ReadOuterList2556, ReadOuter2556>;
            const Port<void> outer{w, WiringPortRef::structural_source(ts_type<Outer>(), {item, v.erased()})};
            return wire<Reader>(w, wire<ForwardRef2556<Outer>>(w, outer));
        }
    };
}  // namespace

TEST_CASE("wiring contract: a reordered member read through a REF pairs by name (WIR-15)", "[hgraph#2556]")
{
    stdlib::register_standard_operators();
    // x * 100 + a * 10 + b, with a = x and b = x + 1.
    CHECK_OUTPUT((eval_node<ReferencedMemberGraph2556<false, false>>(values<Int>(1, 2))), values<Int>(112, 223));
    CHECK_OUTPUT((eval_node<ReferencedMemberGraph2556<true, false>>(values<Int>(1, 2))), values<Int>(112, 223));
    CHECK_OUTPUT((eval_node<ReferencedMemberGraph2556<false, true>>(values<Int>(1, 2))), values<Int>(112, 223));
    CHECK_OUTPUT((eval_node<ReferencedMemberGraph2556<true, true>>(values<Int>(1, 2))), values<Int>(112, 223));
}

TEST_CASE("wiring contract: a reordered bundle with a wrong field is refused (WIR-15)", "[hgraph#2319]")
{
    for (const auto *supplied : {schema_descriptor<WrongNameBC>::ts_meta(), schema_descriptor<WrongTypeBA>::ts_meta()})
    {
        for (const auto &pattern : {to_pattern<GenericAB>(), to_pattern<ABOf<Int>>()})
        {
            ResolutionMap input, strict;
            CHECK_FALSE(input_ts_pattern_match(pattern, supplied, input));
            CHECK_FALSE(ts_pattern_match(pattern, supplied, strict));
        }
    }
}

TEST_CASE("wiring contract: a lifted Bundle value reads each field by name (WIR-15)", "[hgraph#2319]")
{
    register_reordered_operators();
    CHECK_OUTPUT((eval_node<LiftedValueGraph<reordered_, value_ba>>()), values<Int>(12));
    CHECK_OUTPUT((eval_node<LiftedValueGraph<reordered_int_, value_ba>>()), values<Int>(12));
    CHECK_OUTPUT((eval_node<LiftedValueGraph<reordered_named_, value_ba>>()), values<Int>(12));
    CHECK_OUTPUT((eval_node<LiftedValueGraph<reordered_, value_nested>>()), values<Int>(312));
    CHECK_OUTPUT((eval_node<LiftedValueGraph<reordered_list_, value_list>>()), values<Int>(12));
    CHECK_OUTPUT(eval_node<ConstValueGraph>(), values<Int>(12));
}

TEST_CASE("wiring contract: a lifted Bundle value with a wrong field is refused (WIR-15)", "[hgraph#2319]")
{
    register_reordered_operators();
    CHECK_THROWS_AS((eval_node<LiftedValueGraph<reordered_, value_wrong_name>>()), OperatorResolutionError);
    CHECK_THROWS_AS((eval_node<LiftedValueGraph<reordered_, value_wrong_type>>()), OperatorResolutionError);
    CHECK_THROWS_AS((eval_node<LiftedValueGraph<reordered_int_, value_wrong_type>>()), OperatorResolutionError);
    CHECK_THROWS_AS((eval_node<LiftedValueGraph<reordered_named_, value_wrong_name>>()), OperatorResolutionError);
}

namespace
{
    struct Upcast2444 : Operator<"upcast_2444", In<"a", TsVar<"A">>, Out<TsVar<"O">>> {};
    // Takes the base type and adds 100, so a result says which overload ran.
    template <typename Declared>
    struct UpcastRead2444
    {
        static constexpr auto name = "upcast_read_2444";
        static void eval(In<"a", Declared> a, Out<TS<Int>> out)
        {
            out.set(a.base().value().as_bundle().at(0).template checked_as<Int>() + 100);
        }
    };
    struct UpcastAny2444
    {
        static constexpr auto name = "upcast_any_2444";
        static void eval(In<"a", TsVar<"Q">>, Out<TS<Int>> out) { out.set(-1); }
    };
    template <typename Declared>
    struct ForwardReference2444
    {
        static constexpr auto name = "forward_reference_2444";
        static void eval(In<"a", REF<Declared>> a, Out<REF<Declared>> out) { out.set(a.value()); }
    };
    template <typename Stored>
    struct EmitDerived2444
    {
        static constexpr auto name = "emit_derived_2444";
        static void eval(In<"v", TS<Int>> v, Out<TS<Stored>> out)
        {
            auto         &plans = ValuePlanFactory::instance();
            BundleBuilder builder{plans.type_for(scalar_descriptor<Derived2284>::value_meta())};
            builder.set("x", Value{Int{v.value()}});
            const Value plain = builder.build();
            apply_delta(out, Value{plans.type_for(scalar_descriptor<Stored>::value_meta()), plain.view()}.view());
        }
    };
    template <typename X, typename Stored, bool ThroughReference>
    struct UpcastGraph2444
    {
        static auto compose(Wiring &w, Port<TS<Int>> v) -> Port<TS<Int>>
        {
            Port<void> source{w, wire<EmitDerived2444<Stored>>(w, v).erased()};
            if constexpr (ThroughReference)
            {
                source = Port<void>{w, wire<ForwardReference2444<TsVar<"Q">>>(w, source).erased()};
            }
            const Port<void> result{w, wire<X>(w, source).erased()};
            if (result.erased().schema == ts_type<TS<Int>>()) { return Port<TS<Int>>{w, result.erased()}; }
            return wire<UpcastRead2444<TS<Base2284>>>(w, result);
        }
    };
    template <typename X, typename Stored>
    void check_upcast_runs_2444()
    {
        CHECK_OUTPUT((eval_node<UpcastGraph2444<X, Stored, false>>(values<Int>(7, 8))), values<Int>(107, 108));
        CHECK_OUTPUT((eval_node<UpcastGraph2444<X, Stored, true>>(values<Int>(7, 8))), values<Int>(107, 108));
        // An operator must not select a node that then fails to bind when a
        // more general one would run.
        OperatorRegistry::instance().reset();
        stdlib::register_standard_operators();
        register_overload<Upcast2444, X>();
        register_overload<Upcast2444, UpcastAny2444>();
        CHECK_OUTPUT((eval_node<UpcastGraph2444<Upcast2444, Stored, false>>(values<Int>(7, 8))), values<Int>(107, 108));
        CHECK_OUTPUT((eval_node<UpcastGraph2444<Upcast2444, Stored, true>>(values<Int>(7, 8))), values<Int>(107, 108));
    }

    struct SamePayload2444
    {
        static constexpr auto name = "same_payload_2444";
        static void eval(In<"a", TS<Base2284>> a, In<"b", TS<Base2284>> b, Out<TS<Bool>> out)
        {
            out.set(a.base().value().data() == b.base().value().data());
        }
    };
    struct RepeatedReference2444
    {
        static constexpr auto name = "repeated_reference_2444";
        using Reference = REF<TS<ScalarVar<"T">>>;
        static void eval(In<"a", Reference> a, In<"b", Reference>, Out<Reference> out) { out.set(a.value()); }
    };
    struct RepeatedReferenceOp2444
        : Operator<"repeated_reference_2444", In<"a", TsVar<"A">>, In<"b", TsVar<"B">>, Out<TsVar<"O">>>
    {
    };
    template <typename X, typename Beside>
    struct ForwardShared2444
    {
        static auto compose(Wiring &w, Port<TS<Int>> v) -> Port<TS<Bool>>
        {
            const Port<void> shared{w, wire<EmitX2285<Shared<Base2284>>>(w, v).erased()};
            const Port<void> beside{w, wire<EmitX2285<Beside>>(w, v).erased()};
            return wire<SamePayload2444>(w, shared, Port<void>{w, wire<X>(w, shared, beside).erased()});
        }
    };
}  // namespace

TEMPLATE_TEST_CASE("wiring: a derived value runs where its base is declared, however it is stored",
                   "[hgraph#2284][hgraph#2285][hgraph#2444]", Derived2284, Owned<Derived2284>, Shared<Derived2284>)
{
    using Bounded = ScalarVar<"T", Base2284>;
    stdlib::register_standard_operators();
    SECTION("a concrete input") { check_upcast_runs_2444<UpcastRead2444<TS<Base2284>>, TestType>(); }
    SECTION("a constrained variable") { check_upcast_runs_2444<UpcastRead2444<TS<Bounded>>, TestType>(); }
    SECTION("a reference") { check_upcast_runs_2444<ForwardReference2444<TS<Base2284>>, TestType>(); }
    SECTION("a reference to a variable") { check_upcast_runs_2444<ForwardReference2444<TS<Bounded>>, TestType>(); }
}

TEST_CASE("wiring: a shared value passed on by reference is not copied", "[hgraph#2285][hgraph#2444]")
{
    stdlib::register_standard_operators();
    register_overload<RepeatedReferenceOp2444, RepeatedReference2444>();
    const auto input = values<Int>(7, 8);
    const auto same  = values<Bool>(true, true);
    CHECK_OUTPUT((eval_node<ForwardShared2444<RepeatedReference2444, Shared<Base2284>>>(input)), same);
    CHECK_OUTPUT((eval_node<ForwardShared2444<RepeatedReference2444, Base2284>>(input)), same);
    CHECK_OUTPUT((eval_node<ForwardShared2444<RepeatedReferenceOp2444, Shared<Base2284>>>(input)), same);
    CHECK_OUTPUT((eval_node<ForwardShared2444<RepeatedReferenceOp2444, Base2284>>(input)), same);
}
