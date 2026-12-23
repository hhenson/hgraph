#include <catch2/catch_test_macros.hpp>
#include <hgraph/lib/std/operators/impl/control_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>

#include <limits>

using namespace hgraph;

TEST_CASE("race over structural TSLs: output schema is REF<TSL>")
{
    stdlib::register_standard_operators();
    Wiring w;
    auto  a1 = wire<stdlib::const_, TS<Int>>(w, Int{21});
    auto  a2 = wire<stdlib::const_, TS<Int>>(w, Int{22});
    auto  b1 = wire<stdlib::const_, TS<Int>>(w, Int{31});
    auto  b2 = wire<stdlib::const_, TS<Int>>(w, Int{32});
    auto &registry = TypeRegistry::instance();
    const auto *tsl_schema = registry.tsl(registry.ts(scalar_descriptor<Int>::value_meta()), 2);

    WiringPortRef tsl_a = WiringPortRef::structural_source(tsl_schema, {a1.erased(), a2.erased()});
    WiringPortRef tsl_b = WiringPortRef::structural_source(tsl_schema, {b1.erased(), b2.erased()});

    WiringArg lhs;
    lhs.kind = WiringArg::Kind::TimeSeries;
    lhs.port = tsl_a;
    WiringArg rhs;
    rhs.kind = WiringArg::Kind::TimeSeries;
    rhs.port = tsl_b;
    std::array<WiringArg, 2> args{lhs, rhs};
    auto result = wire_operator(w, "race", args);
    const auto *schema = result.output.erased().schema;
    REQUIRE(schema != nullptr);
    INFO("out kind " << static_cast<int>(schema->kind));
    CHECK(schema->kind == TSTypeKind::REF);
    REQUIRE(schema->referenced_ts() != nullptr);
    INFO("referenced kind " << static_cast<int>(schema->referenced_ts()->kind));
    CHECK(schema->referenced_ts()->kind == TSTypeKind::TSL);
}

namespace
{
    using namespace hgraph::stdlib;

    // The hgraph revocation scenario (test_race_tsls): candidate 1 goes
    // INVALID (if_ stops publishing on the false branch) - race must re-race
    // to candidate 2 and the consumer must tick the new winner's value.
    struct RaceRevokeGraph
    {
        static constexpr auto name = "race_revoke_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> invalidate)
        {
            auto v11  = wire<if_, UnNamedTSB<Field<"true", REF<TS<Int>>>, Field<"false", REF<TS<Int>>>>>(
                            w, invalidate, wire<const_, TS<Int>>(w, Int{11}));
            auto v21 = wire<const_, TS<Int>>(w, Int{21});
            auto item = wire<getitem_>(w, v11, Str{"false"});
            std::array<WiringArg, 2> args{};
            args[0].kind = WiringArg::Kind::TimeSeries;
            args[0].port = item.erased();
            args[1].kind = WiringArg::Kind::TimeSeries;
            args[1].port = v21.erased();
            auto raced = wire_operator(w, "race", args);
            return Port<void>{w, raced.output.erased()}.as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("race re-races when the winner goes invalid")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    CHECK_OUTPUT(eval_node<RaceRevokeGraph>(values<Bool>(false, true)),
                 values<Int>(11, 21));
}

namespace
{
    /** The EXACT python test_race_tsls shape: race over two structural TSLs
        (candidate 1's elements are if_ false-branch refs), then [0]. */
    struct RaceTslRevokeGraph
    {
        static constexpr auto name = "race_tsl_revoke_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> invalidate)
        {
            using IfBundle = UnNamedTSB<Field<"true", REF<TS<Int>>>, Field<"false", REF<TS<Int>>>>;
            auto &registry = TypeRegistry::instance();
            const auto *tsl_schema = registry.tsl(registry.ts(scalar_descriptor<Int>::value_meta()), 2);

            auto v11 = wire<getitem_>(w, wire<if_, IfBundle>(w, invalidate, wire<const_, TS<Int>>(w, Int{11})),
                                      Str{"false"});
            auto v12 = wire<getitem_>(w, wire<if_, IfBundle>(w, invalidate, wire<const_, TS<Int>>(w, Int{12})),
                                      Str{"false"});
            WiringPortRef tsl1 = WiringPortRef::structural_source(tsl_schema, {v11.erased(), v12.erased()});

            auto v21 = wire<const_, TS<Int>>(w, Int{21});
            auto v22 = wire<const_, TS<Int>>(w, Int{22});
            WiringPortRef tsl2 = WiringPortRef::structural_source(tsl_schema, {v21.erased(), v22.erased()});

            std::array<WiringArg, 2> args{};
            args[0].kind = WiringArg::Kind::TimeSeries;
            args[0].port = tsl1;
            args[1].kind = WiringArg::Kind::TimeSeries;
            args[1].port = tsl2;
            auto raced = wire_operator(w, "race", args);

            std::array<WiringArg, 2> item_args{};
            item_args[0].kind = WiringArg::Kind::TimeSeries;
            item_args[0].port = raced.output.erased();
            item_args[1].kind = WiringArg::Kind::TimeSeries;
            item_args[1].port = wire<const_, TS<Int>>(w, Int{0}).erased();
            auto item = wire_operator(w, "getitem_", item_args);
            return Port<void>{w, item.output.erased()}.as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("race over TSLs re-races when the winner goes invalid")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    CHECK_OUTPUT(eval_node<RaceTslRevokeGraph>(values<Bool>(false, true)),
                 values<Int>(11, 21));
}

namespace
{
    /** The python test_race_tsbs shape: race over two structural TSBs. */
    struct RaceTsbRevokeGraph
    {
        static constexpr auto name = "race_tsb_revoke_graph";
        using PairBundle = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;

        static Port<PairBundle> compose(Wiring &w, Port<TS<Bool>> invalidate)
        {
            using IfBundle = UnNamedTSB<Field<"true", REF<TS<Int>>>, Field<"false", REF<TS<Int>>>>;
            const auto *tsb_schema = schema_descriptor<PairBundle>::ts_meta();

            auto v11 = wire<getitem_>(w, wire<if_, IfBundle>(w, invalidate, wire<const_, TS<Int>>(w, Int{11})),
                                      Str{"false"});
            auto v12 = wire<getitem_>(w, wire<if_, IfBundle>(w, invalidate, wire<const_, TS<Int>>(w, Int{12})),
                                      Str{"false"});
            WiringPortRef tsb1 = WiringPortRef::structural_source(tsb_schema, {v11.erased(), v12.erased()});

            auto v21 = wire<const_, TS<Int>>(w, Int{21});
            auto v22 = wire<const_, TS<Int>>(w, Int{22});
            WiringPortRef tsb2 = WiringPortRef::structural_source(tsb_schema, {v21.erased(), v22.erased()});

            std::array<WiringArg, 2> args{};
            args[0].kind = WiringArg::Kind::TimeSeries;
            args[0].port = tsb1;
            args[1].kind = WiringArg::Kind::TimeSeries;
            args[1].port = tsb2;
            auto raced = wire_operator(w, "race", args);
            return Port<void>{w, raced.output.erased()}.as<PairBundle>();
        }
    };

    struct RaceDirectBundleTsdGraph
    {
        static constexpr auto name = "race_direct_bundle_tsd_graph";
        using PairBundle = RaceTsbRevokeGraph::PairBundle;

        static Port<PairBundle> compose(Wiring &w, Port<TSD<Int, PairBundle>> tsd)
        {
            return wire<stdlib::reduce_tsd_of_bundles_with_race>(w, tsd).template as<PairBundle>();
        }
    };

    using RaceSourceBundle =
        UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>, Field<"active", TS<Bool>>>;

    struct RaceStructuralBundleTerminal
    {
        static Port<RaceTsbRevokeGraph::PairBundle> compose(
            Wiring &, Port<REF<RaceTsbRevokeGraph::PairBundle>> bundle)
        {
            return bundle.template as<RaceTsbRevokeGraph::PairBundle>();
        }
    };

    struct RaceLiveBundleBranch
    {
        static Port<RaceTsbRevokeGraph::PairBundle> compose(
            Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b, Port<TS<Bool>>)
        {
            auto bundle = stdlib::to_tsb<RaceTsbRevokeGraph::PairBundle>(w, a, b);
            return wire<RaceStructuralBundleTerminal>(w, bundle);
        }
    };

    struct RaceInvalidBundleBranch
    {
        static Port<RaceTsbRevokeGraph::PairBundle> compose(
            Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b, Port<TS<Bool>> active)
        {
            auto bundle = stdlib::to_tsb<RaceTsbRevokeGraph::PairBundle>(w, a, b);
            return wire<stdlib::filter_>(w, active, bundle)
                .template as<RaceTsbRevokeGraph::PairBundle>();
        }
    };

    struct RaceMappedSwitchBody
    {
        static Port<RaceTsbRevokeGraph::PairBundle> compose(
            Wiring &w, Port<RaceSourceBundle> source)
        {
            auto a = wire<stdlib::getitem_>(w, source, Str{"a"}).template as<TS<Int>>();
            auto b = wire<stdlib::getitem_>(w, source, Str{"b"}).template as<TS<Int>>();
            auto active = wire<stdlib::getitem_>(w, source, Str{"active"}).template as<TS<Bool>>();
            return wire<stdlib::switch_>(
                       w, active,
                       stdlib::switch_cases(
                           {{Value{true}, fn<RaceLiveBundleBranch>()},
                            {Value{false}, fn<RaceInvalidBundleBranch>()}})
                           .reload(),
                       a, b, active)
                .template as<RaceTsbRevokeGraph::PairBundle>();
        }
    };

    struct RaceMappedSwitchGraph
    {
        static Port<RaceTsbRevokeGraph::PairBundle> compose(
            Wiring &w, Port<TSD<Int, RaceSourceBundle>> source)
        {
            auto mapped = wire<stdlib::map_>(w, fn<RaceMappedSwitchBody>(), source)
                              .template as<TSD<Int, RaceTsbRevokeGraph::PairBundle>>();
            return wire<stdlib::reduce_tsd_of_bundles_with_race>(w, mapped)
                .template as<RaceTsbRevokeGraph::PairBundle>();
        }
    };
}  // namespace

TEST_CASE("race over TSBs delivers the re-raced winner's values")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    auto pair_delta = [](Int a, Int b) {
        const auto *schema = schema_descriptor<RaceTsbRevokeGraph::PairBundle>::ts_meta();
        BundleBuilder builder{ValuePlanFactory::instance().type_for(schema->delta_value_schema)};
        builder.set("a", Value{a});
        builder.set("b", Value{b});
        return builder.build();
    };
    CHECK_OUTPUT(eval_node<RaceTsbRevokeGraph>(values<Bool>(false, true)),
                 values<Value>(pair_delta(11, 12), pair_delta(21, 22)));
}

TEST_CASE("race over a TSD of direct bundles exposes bundle references")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    using PairBundle = RaceDirectBundleTsdGraph::PairBundle;

    CHECK_OUTPUT(
        eval_node<RaceDirectBundleTsdGraph>(
            values<Value>(dict_delta<Int, PairBundle>(
                              {{1, tsb_delta<PairBundle>(Int{11}, Int{12})},
                               {2, tsb_delta<PairBundle>(Int{21}, Int{22})}}),
                          dict_delta<Int, PairBundle>({}, {1}))),
        values<Value>(tsb_delta<PairBundle>(Int{11}, Int{12}),
                      tsb_delta<PairBundle>(Int{21}, Int{22})));
}

namespace
{
    /** hgraph#2344: one field is still a bundle, raced and published as one. */
    struct RaceOneFieldBundleGraph
    {
        static constexpr auto name = "race_one_field_bundle_graph";
        using OneField = UnNamedTSB<Field<"a", TS<Int>>>;

        static Port<OneField> compose(Wiring &w, Port<TSD<Int, OneField>> tsd)
        {
            return wire<stdlib::reduce_tsd_of_bundles_with_race>(w, tsd).template as<OneField>();
        }
    };
}  // namespace

TEST_CASE("race over a TSD of one-field bundles publishes a bundle reference", "[hgraph#2344]")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    using OneField = RaceOneFieldBundleGraph::OneField;

    CHECK_OUTPUT(
        eval_node<RaceOneFieldBundleGraph>(
            values<Value>(dict_delta<Int, OneField>(
                              {{1, tsb_delta<OneField>(Int{11})}, {2, tsb_delta<OneField>(Int{21})}}),
                          dict_delta<Int, OneField>({}, {1}))),
        values<Value>(tsb_delta<OneField>(Int{11}), tsb_delta<OneField>(Int{21})));
}

namespace
{
    /** Publishes one reference per key while ``drop`` is 0, then removes the
        key ``drop`` names. The references do not tick with their targets. */
    struct RaceKeyedReferences
    {
        static constexpr auto name = "race_keyed_references";
        using Candidate = REF<TS<Int>>;

        static void eval(In<"drop", TS<Int>> drop, In<"a", Candidate, InputValidity::Unchecked> a,
                         In<"b", Candidate, InputValidity::Unchecked> b,
                         In<"c", Candidate, InputValidity::Unchecked> c, Out<TSD<Int, Candidate>> out)
        {
            if (drop.value() != 0) { static_cast<void>(out.erase(drop.value())); return; }
            out.set(Int{1}, a.value());
            out.set(Int{2}, b.value());
            out.set(Int{3}, c.value());
        }
    };

    struct RaceKeyedReferencesGraph
    {
        static constexpr auto name = "race_keyed_references_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> drop, Port<TS<Int>> a, Port<TS<Int>> b,
                                     Port<TS<Int>> c)
        {
            auto candidates = wire<RaceKeyedReferences>(w, drop, a, b, c);
            return wire<stdlib::reduce_tsd_with_race>(w, candidates).template as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("a keyed race falls back to the key that became valid first", "[hgraph#2343]")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;

    // Key 3 becomes valid before key 2, both while key 1 is winning.
    CHECK_OUTPUT(eval_node<RaceKeyedReferencesGraph>(values<Int>(0, none, none, 1), values<Int>(10, none, none, none),
                                                     values<Int>(none, none, 20, none),
                                                     values<Int>(none, 30, none, none)),
                 values<Int>(10, none, none, 30));
    // The other order, so that a fixed choice of either key fails.
    CHECK_OUTPUT(eval_node<RaceKeyedReferencesGraph>(values<Int>(0, none, none, 1), values<Int>(10, none, none, none),
                                                     values<Int>(none, 20, none, none),
                                                     values<Int>(none, none, 30, none)),
                 values<Int>(10, none, none, 20));
}

TEST_CASE("race over mapped switches falls back when the winning bundle becomes invalid")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    using PairBundle = RaceTsbRevokeGraph::PairBundle;

    CHECK_OUTPUT(
        eval_node<RaceMappedSwitchGraph>(values<Value>(
            dict_delta<Int, RaceSourceBundle>(
                {{1, tsb_delta<RaceSourceBundle>(Int{11}, Int{12}, true)},
                 {2, tsb_delta<RaceSourceBundle>(Int{21}, Int{22}, true)}}),
            dict_delta<Int, RaceSourceBundle>(
                {{1, tsb_delta<RaceSourceBundle>(none, none, false)}}))),
        values<Value>(tsb_delta<PairBundle>(Int{11}, Int{12}),
                      tsb_delta<PairBundle>(Int{21}, Int{22})));
}

namespace
{
    /** Publishes a positive step and invalidates its output on zero. */
    struct PublishOrInvalidate
    {
        static constexpr auto name = "publish_or_invalidate";

        static void eval(In<"step", TS<Int>> step, Out<TS<Int>> out)
        {
            const Int value = step.value();
            if (value > 0) { out.set(value); }
            else { static_cast<void>(out.data_view().begin_mutation(out.evaluation_time()).invalidate()); }
        }
    };

    /** hgraph#2071: the winning candidate is a structural TSL whose elements
        all become invalid while its references stay set. A composite
        candidate is valid only while some element is valid (runtime spec
        time_series.md "Common state", TS-9), so race re-races to candidate 2
        and [0] ticks its value. */
    struct RaceInvalidatedTslGraph
    {
        static constexpr auto name = "race_invalidated_tsl_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto &registry = TypeRegistry::instance();
            const auto *tsl_schema = registry.tsl(registry.ts(scalar_descriptor<Int>::value_meta()), 2);

            auto lhs = wire<PublishOrInvalidate>(w, step);
            auto rhs = wire<PublishOrInvalidate>(w, step);
            auto fallback = wire<const_, TS<Int>>(w, Int{21});
            WiringPortRef first  = WiringPortRef::structural_source(tsl_schema, {lhs.erased(), rhs.erased()});
            WiringPortRef second = WiringPortRef::structural_source(tsl_schema, {fallback.erased(), fallback.erased()});

            std::array<WiringArg, 2> args{};
            args[0].kind = WiringArg::Kind::TimeSeries;
            args[0].port = first;
            args[1].kind = WiringArg::Kind::TimeSeries;
            args[1].port = second;
            auto raced = wire_operator(w, "race", args);

            std::array<WiringArg, 2> item_args{};
            item_args[0].kind = WiringArg::Kind::TimeSeries;
            item_args[0].port = raced.output.erased();
            item_args[1].kind = WiringArg::Kind::TimeSeries;
            item_args[1].port = wire<const_, TS<Int>>(w, Int{0}).erased();
            auto item = wire_operator(w, "getitem_", item_args);
            return Port<void>{w, item.output.erased()}.as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("race over TSLs re-races when every element of the winner is invalidated", "[hgraph#2071]")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    CHECK_OUTPUT(eval_node<RaceInvalidatedTslGraph>(values<Int>(1, 0)), values<Int>(1, 21));
}

namespace
{
    /** hgraph#2071: valid over a composite REF follows its leaves. The
        designation stays set while both elements invalidate, so only live
        leaf validity can make valid fall back to false. */
    struct ValidOfInvalidatedTslRefGraph
    {
        static constexpr auto name = "valid_of_invalidated_tsl_ref_graph";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto &registry = TypeRegistry::instance();
            const auto *tsl_schema = registry.tsl(registry.ts(scalar_descriptor<Int>::value_meta()), 2);

            auto lhs = wire<PublishOrInvalidate>(w, step);
            auto rhs = wire<PublishOrInvalidate>(w, step);
            WiringPortRef composite = WiringPortRef::structural_source(tsl_schema, {lhs.erased(), rhs.erased()});
            WiringPortRef reference =
                graph_wiring_detail::adapt_source_for_input(w, registry.ref(tsl_schema), composite);

            std::array<WiringArg, 1> args{};
            args[0].kind = WiringArg::Kind::TimeSeries;
            args[0].port = reference;
            auto result = wire_operator(w, "valid", args);
            return Port<void>{w, result.output.erased()}.as<TS<Bool>>();
        }
    };
}  // namespace

TEST_CASE("valid over a composite REF follows the validity of its elements", "[hgraph#2071]")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    CHECK_OUTPUT(eval_node<ValidOfInvalidatedTslRefGraph>(values<Int>(1, 0, 2)),
                 values<Bool>(true, false, true));
}

namespace
{
    /** Edits a dictionary of references one step at a time. A NaN key is
        unequal to itself, so each ``set`` of one adds an entry. */
    template <typename Element>
    struct RaceNanKeyedReferences
    {
        static constexpr auto name = "race_nan_keyed_references";
        using Candidate = REF<Element>;

        static void eval(In<"step", TS<Int>> step, In<"a", Candidate, InputValidity::Unchecked> a,
                         In<"b", Candidate, InputValidity::Unchecked> b,
                         In<"c", Candidate, InputValidity::Unchecked> c, Out<TSD<Float, Candidate>> out)
        {
            if (!step.modified()) { return; }
            const Float nan = std::numeric_limits<Float>::quiet_NaN();
            switch (step.value())
            {
                case 1: out.set(nan, a.value()); break;
                case 2: out.set(Float{1.0}, b.value()); break;
                case 3: out.set(Float{2.0}, c.value()); break;
                case 4: static_cast<void>(out.erase(Float{1.0})); break;
                case 5:
                {
                    // clear() erases by key, which never finds a NaN;
                    // replacing the whole value removes entries by slot.
                    auto dict = out.data_view();
                    static_cast<void>(dict.begin_mutation(out.evaluation_time())
                                          .move_value_from(Value{dict.layout().value_binding}));
                    break;
                }
                case 6: out.set(nan, c.value()); break;
                case 7:
                    out.set(Float{1.0}, b.value());
                    out.set(nan, a.value());
                    break;
                default: break;
            }
        }
    };

    struct RaceNanKeyGraph
    {
        static constexpr auto name = "race_nan_key_graph";

        /** Zero invalidates a candidate. */
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step, Port<TS<Int>> a, Port<TS<Int>> b,
                                     Port<TS<Int>> c)
        {
            auto candidates = wire<RaceNanKeyedReferences<TS<Int>>>(
                w, step, wire<PublishOrInvalidate>(w, a), wire<PublishOrInvalidate>(w, b),
                wire<PublishOrInvalidate>(w, c));
            return wire<stdlib::reduce_tsd_with_race>(w, candidates).template as<TS<Int>>();
        }
    };

    struct RaceNanKeyBundleGraph
    {
        static constexpr auto name = "race_nan_key_bundle_graph";
        using PairBundle = RaceTsbRevokeGraph::PairBundle;

        static Port<PairBundle> compose(Wiring &w, Port<TS<Int>> step, Port<PairBundle> a, Port<PairBundle> b,
                                        Port<PairBundle> c)
        {
            auto candidates = wire<RaceNanKeyedReferences<PairBundle>>(w, step, a, b, c);
            return wire<stdlib::reduce_tsd_of_bundles_with_race>(w, candidates).template as<PairBundle>();
        }
    };
}  // namespace

TEST_CASE("a keyed race follows a NaN key", "[hgraph#2508]")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;

    SECTION("a sole candidate wins, and keeps winning when the dictionary is read again")
    {
        CHECK_OUTPUT(eval_node<RaceNanKeyGraph>(values<Int>(1, none, 2, none), values<Int>(10, 11, none, 12),
                                                values<Int>(20, none, none, none), values<Int>(none)),
                     values<Int>(10, 11, none, 12));
    }

    SECTION("a waiting candidate keeps the time it became valid when the dictionary is read again")
    {
        CHECK_OUTPUT(eval_node<RaceNanKeyGraph>(values<Int>(2, 1, 3, 4), values<Int>(10, none, none, none),
                                                values<Int>(20, none, none, none),
                                                values<Int>(30, none, none, none)),
                     values<Int>(20, none, none, 10));
    }

    SECTION("an invalidated winner gives way")
    {
        CHECK_OUTPUT(eval_node<RaceNanKeyGraph>(values<Int>(1, 2, none), values<Int>(10, none, 0),
                                                values<Int>(20, none, none), values<Int>(none)),
                     values<Int>(10, none, 20));
    }

    SECTION("a removed winner is forgotten, and a later NaN key is a new candidate")
    {
        CHECK_OUTPUT(eval_node<RaceNanKeyGraph>(values<Int>(1, 5, 2, 6, 4), values<Int>(10, none, none, none, none),
                                                values<Int>(20, none, none, none, none),
                                                values<Int>(30, none, none, none, none)),
                     values<Int>(10, none, 20, none, 30));
    }

    SECTION("two NaN keys are two candidates")
    {
        CHECK_OUTPUT(eval_node<RaceNanKeyGraph>(values<Int>(1, 6, none, none), values<Int>(10, none, 11, 0),
                                                values<Int>(none), values<Int>(30, none, none, none)),
                     values<Int>(10, none, 11, 30));
    }

    SECTION("an ordered key wins a tie")
    {
        CHECK_OUTPUT(eval_node<RaceNanKeyGraph>(values<Int>(7), values<Int>(10), values<Int>(20), values<Int>(none)),
                     values<Int>(20));
    }
}

TEST_CASE("a keyed race of bundles follows a NaN key", "[hgraph#2508]")
{
    stdlib::register_standard_operators();
    using namespace hgraph::testing;
    using PairBundle = RaceNanKeyBundleGraph::PairBundle;

    SECTION("a sole candidate wins, and keeps winning when the dictionary is read again")
    {
        CHECK_OUTPUT(eval_node<RaceNanKeyBundleGraph>(
                         values<Int>(1, 2, none),
                         values<Value>(tsb_delta<PairBundle>(Int{11}, Int{12}), none,
                                       tsb_delta<PairBundle>(Int{13}, Int{14})),
                         values<Value>(tsb_delta<PairBundle>(Int{21}, Int{22}), none, none), values<Value>(none)),
                     values<Value>(tsb_delta<PairBundle>(Int{11}, Int{12}), none,
                                   tsb_delta<PairBundle>(Int{13}, Int{14})));
    }

    SECTION("each field keeps its own order")
    {
        // The NaN key has only ``a``; ``b`` comes from key 1.
        CHECK_OUTPUT(eval_node<RaceNanKeyBundleGraph>(
                         values<Int>(1, 2, none),
                         values<Value>(tsb_delta<PairBundle>(Int{11}, none), none,
                                       tsb_delta<PairBundle>(Int{13}, Int{14})),
                         values<Value>(tsb_delta<PairBundle>(Int{21}, Int{22}), none, none), values<Value>(none)),
                     values<Value>(tsb_delta<PairBundle>(Int{11}, none), tsb_delta<PairBundle>(none, Int{22}),
                                   tsb_delta<PairBundle>(Int{13}, none)));
    }
}
