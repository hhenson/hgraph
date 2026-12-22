#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/lift.h>
#include <hgraph/types/native_value.h>
#include <hgraph/types/utils/counted_mutex.h>

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cmath>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

// Standard containers held as native value kinds (hgraph#2000,
// static_schema.rst "Standard containers").

namespace
{
    using namespace hgraph;

    struct Leg {
        Int qty;
        Str venue;
        bool operator==(const Leg &) const = default;
    };

    // One member names the C++ container, the other the schema marker the
    // field declares; both spellings map to the same native field.
    struct Basket {
        std::vector<Int> weights;
        std::array<Float, 2> band;
        std::vector<Leg> legs;
        std::optional<std::set<Str>> tags;
        bool operator==(const Basket &) const = default;
    };
}

namespace
{
    // A mapped aggregate with no operator==: native_bundle does not need one,
    // and nothing may instantiate C++ equality for a container of it.
    struct Plain {
        Int x;
    };
}

template <> struct hgraph::native_bundle<Plain> {
    using schema = NominalBundle<"test.native", "Plain", false, BundleParents<>, BundleArguments<>, Field<"x", Int>>;
    static constexpr auto members = std::tuple{&Plain::x};
};

template <> struct hgraph::native_bundle<Leg> {
    using schema = NominalBundle<"test.native", "Leg", false, BundleParents<>, BundleArguments<>,
                                 Field<"qty", Int>, Field<"venue", Str>>;
    static constexpr auto members = std::tuple{&Leg::qty, &Leg::venue};
};

template <> struct hgraph::native_bundle<Basket> {
    using schema = NominalBundle<"test.native", "Basket", false, BundleParents<>, BundleArguments<>,
                                 Field<"weights", HomogeneousTuple<Int>>, Field<"band", std::array<Float, 2>>,
                                 Field<"legs", std::vector<Leg>>, Field<"tags", Optional<Set<Str>>>>;
    static constexpr auto members = std::tuple{&Basket::weights, &Basket::band, &Basket::legs, &Basket::tags};
};

namespace
{
    struct DerivedSet : std::set<Int> {};

    struct CompareByDecade {
        bool operator()(Int lhs, Int rhs) const { return lhs / 10 < rhs / 10; }
    };

    struct HashByDecade {
        std::size_t operator()(Int key) const { return std::hash<Int>{}(key / 10); }
    };

    struct EqualByDecade {
        bool operator()(Int lhs, Int rhs) const { return lhs / 10 == rhs / 10; }
    };

    template <typename T>
    T round_trip(const T &value)
    {
        const Value boxed{value};
        REQUIRE(boxed.schema() == scalar_descriptor<T>::value_meta());
        return boxed.view().checked_as<T>();
    }

    // ---- nodes ----------------------------------------------------------

    struct Repeat {
        static void eval(In<"n", TS<Int>> n, Out<TS<std::vector<Int>>> out)
        {
            out.set(std::vector<Int>(static_cast<std::size_t>(n.value()), n.value()));
        }
    };

    struct SumList {
        static void eval(In<"xs", TS<std::vector<Int>>> xs, Out<TS<Int>> out)
        {
            Int total = 0;
            for (const Int x : xs.value()) { total += x; }
            out.set(total);
        }
    };

    struct Sum3 {
        static void eval(In<"a", TS<Int>> a, In<"b", TS<Int>> b, In<"c", TS<Int>> c, Out<TS<Int>> out)
        {
            out.set(a.value() * 100 + b.value() * 10 + c.value());
        }
    };

    struct RepeatThenSum {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> n) { return wire<SumList>(w, wire<Repeat>(w, n)); }
    };

    struct ConfiguredLookup {
        static void eval(In<"key", TS<Str>> key, Scalar<"table", std::map<Str, std::vector<Int>>> table,
                         Scalar<"bounds", std::tuple<Int, Int>> bounds, Scalar<"pair", std::pair<Str, Int>> pair,
                         Scalar<"fixed", std::array<Int, 3>> fixed, Scalar<"allowed", std::unordered_set<Str>> allowed,
                         Out<TS<Int>> out)
        {
            if (!allowed.value().contains(key.value())) {
                out.set(-1);
                return;
            }
            Int total = std::get<0>(bounds.value()) + std::get<1>(bounds.value()) + fixed.value()[2];
            if (key.value() == pair.value().first) { total += pair.value().second; }
            for (const Int x : table.value().at(key.value())) { total += x; }
            REQUIRE(table.view().is_map());
            out.set(total);
        }
    };

    struct History {
        static void eval(In<"x", TS<Int>> x, State<std::map<Int, std::vector<Str>>> seen, Out<TS<Int>> out)
        {
            auto value = seen.get();
            value[x.value() % 2].push_back(std::to_string(x.value()));
            seen.set(value);
            const auto again = seen.get();
            out.set(static_cast<Int>(again.at(x.value() % 2).size()));
        }
    };

    struct PublishPairs {
        static void eval(In<"x", TS<Int>> x, Out<TSS<std::tuple<Int, Str>>> out)
        {
            out.add(std::tuple<Int, Str>{x.value(), "k"});
            if (x.value() > 1) { out.remove(std::tuple<Int, Str>{x.value() - 1, "k"}); }
        }
    };

    struct CountPairs {
        static void eval(In<"pairs", TSS<std::tuple<Int, Str>>> pairs, In<"x", TS<Int>, InputActivity::Passive> x,
                         Out<TS<Int>> out)
        {
            REQUIRE(pairs.contains(std::tuple<Int, Str>{x.value(), "k"}));
            REQUIRE_FALSE(pairs.contains(std::tuple<Int, Str>{x.value(), "other"}));
            const auto values = pairs.values();
            out.set(static_cast<Int>(values.size()) * 10 + std::get<0>(values.front()));
        }
    };

    struct PairSet {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return wire<CountPairs>(w, wire<PublishPairs>(w, x), x);
        }
    };

    using PairKey = std::pair<Int, Int>;

    struct PublishGrid {
        static void eval(In<"x", TS<Int>> x, Out<TSD<PairKey, TS<Int>>> out)
        {
            out.set(PairKey{x.value(), -x.value()}, x.value() * 100);
            if (x.value() > 1) { REQUIRE(out.erase(PairKey{x.value() - 1, 1 - x.value()})); }
            REQUIRE(out.contains(PairKey{x.value(), -x.value()}));
        }
    };

    struct ReadGrid {
        static void eval(In<"grid", TSD<PairKey, TS<Int>>> grid, In<"x", TS<Int>, InputActivity::Passive> x,
                         Out<TS<Int>> out)
        {
            const PairKey key{x.value(), -x.value()};
            REQUIRE(grid.contains(key));
            REQUIRE_FALSE(grid.contains(PairKey{x.value(), x.value()}));
            out.set(grid.at(key).value() + static_cast<Int>(grid.find_slot(key) != grid.find_slot(PairKey{0, 0})));
        }
    };

    struct Grid {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<ReadGrid>(w, wire<PublishGrid>(w, x), x); }
    };

    struct PublishBasket {
        static void eval(In<"x", TS<Int>> x, Out<NativeTSB<Basket>> out)
        {
            out.set(Basket{{x.value(), 2 * x.value()}, {0.5, 1.5}, {Leg{x.value(), "XLON"}},
                           x.value() > 1 ? std::optional<std::set<Str>>{{"a", "b"}} : std::nullopt});
        }
    };

    struct ReadBasket {
        static void eval(In<"basket", NativeTSB<Basket>, InputValidity::AllValid> basket, Out<TS<Int>> out)
        {
            const Basket value = basket.value();
            const std::vector<Int> weights = basket.field<"weights">().value();
            REQUIRE(weights == value.weights);
            REQUIRE(value.band == std::array<Float, 2>{0.5, 1.5});
            out.set(value.weights[0] + value.weights[1] + value.legs.front().qty +
                    static_cast<Int>(value.tags ? value.tags->size() * 1000 : 0));
        }
    };

    struct BasketGraph {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<ReadBasket>(w, wire<PublishBasket>(w, x)); }
    };

    struct LiftRange {
        static std::vector<Int> apply(Int n)
        {
            std::vector<Int> out;
            for (Int i = 0; i < n; ++i) { out.push_back(i); }
            return out;
        }
    };

    struct LiftCount {
        static Int apply(const std::vector<Int> &xs) { return static_cast<Int>(xs.size()); }
    };

    struct LiftedRange {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> n)
        {
            const WiredFn range = lift<LiftRange>();
            const WiredFn count = lift<LiftCount>();
            const std::array<WiringPortRef, 1> ns{n.erased()};
            const std::array<WiringPortRef, 1> ranges{range.wire(w, ns)};
            return Port<TS<Int>>{w, count.wire(w, ranges)};
        }
    };

    // Counts the type-system locks typed conversions take after the first tick.
    struct LockFreeTick {
        inline static int ticks = 0;
        inline static std::uint64_t locks_after_first = 0;

        static void eval(In<"xs", TS<std::vector<Int>>> xs, Scalar<"table", std::map<Str, Int>> table,
                         State<std::set<Int>> seen, Out<TS<std::vector<Int>>> out)
        {
            const auto before = type_system_lock_count();
            auto values = xs.value();
            auto known = seen.get();
            known.insert(static_cast<Int>(values.size()));
            seen.set(known);
            values.push_back(table.value().at("a") + static_cast<Int>(seen.get().size()));
            out.set(values);
            if (ticks++ > 0) { locks_after_first += type_system_lock_count() - before; }
        }
    };

    struct LockFreeGraph {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> n)
        {
            return wire<SumList>(w, wire<LockFreeTick>(w, wire<Repeat>(w, n), std::map<Str, Int>{{"a", 100}}));
        }
    };

    // ---- review r7 fixtures ----------------------------------------------

    struct LiftPlains {
        static std::vector<Plain> apply(Int n)
        {
            std::vector<Plain> out;
            for (Int i = 1; i <= n; ++i) { out.push_back(Plain{i}); }
            return out;
        }
    };

    struct LiftPlainSum {
        static Int apply(const std::vector<Plain> &xs)
        {
            Int total = 0;
            for (const Plain &x : xs) { total += x.x; }
            return total;
        }
    };

    struct LiftedPlains {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> n)
        {
            const WiredFn plains = lift<LiftPlains>();
            const WiredFn sum = lift<LiftPlainSum>();
            const std::array<WiringPortRef, 1> ns{n.erased()};
            const std::array<WiringPortRef, 1> lists{plains.wire(w, ns)};
            return Port<TS<Int>>{w, sum.wire(w, lists)};
        }
    };

    struct OrderedSet {
        static void eval(In<"x", TS<Int>> x, Out<TS<std::set<Int>>> out) { out.set(std::set<Int>{x.value(), 0}); }
    };

    struct HashedSize {
        static void eval(In<"xs", TS<std::unordered_set<Int>>> xs, Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(xs.value().size()));
        }
    };

    // The consumer spells the payload as the schema marker, wrapped optional.
    struct OptionalListSize {
        static void eval(In<"xs", TS<Optional<HomogeneousTuple<Int>>>> xs, Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(xs.value().value().as_list().size()));
        }
    };

    using SchemaSpelledBasket =
        NominalTSB<native_bundle<Basket>::schema, Field<"weights", TS<HomogeneousTuple<Int>>>,
                   Field<"band", TS<std::array<Float, 2>>>, Field<"legs", TS<std::vector<Leg>>>,
                   Field<"tags", TS<Optional<Set<Str>>>>>;

    struct ReadSchemaSpelledBasket {
        static void eval(In<"basket", SchemaSpelledBasket, InputValidity::AllValid> basket, Out<TS<Int>> out)
        {
            out.set(static_cast<Int>(basket.field<"band">().value()[1] * 10));
        }
    };

    struct CrossSpellings {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            const auto hashed = wire<HashedSize>(w, wire<OrderedSet>(w, x));
            const auto optional = wire<OptionalListSize>(w, wire<Repeat>(w, x));
            const auto basket = wire<ReadSchemaSpelledBasket>(w, wire<PublishBasket>(w, x));
            return wire<Sum3>(w, hashed, optional, basket);
        }
    };

    // Typed writes of optional container payloads, directly and as a field.
    struct PublishTags {
        static void eval(In<"x", TS<Int>> x, Out<TS<Optional<std::vector<Int>>>> out)
        {
            if (x.value() == 0) { out.set(Null); }
            else { out.set(std::vector<Int>(static_cast<std::size_t>(x.value()), 7)); }
        }
    };

    struct ReadTags {
        static void eval(In<"xs", TS<Optional<std::vector<Int>>>> xs, Out<TS<Int>> out)
        {
            const auto held = xs.value();
            out.set(held.has_value() ? static_cast<Int>(held.value().checked_as<std::vector<Int>>().size()) : -1);
        }
    };

    struct TagRoundTrip {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x) { return wire<ReadTags>(w, wire<PublishTags>(w, x)); }
    };

    struct PublishBasketFields {
        static void eval(In<"x", TS<Int>> x, Out<NativeTSB<Basket>> out)
        {
            out.field<"weights">().set(std::vector<Int>{x.value(), 2 * x.value()});
            out.field<"band">().set(std::array<Float, 2>{0.5, 1.5});
            out.field<"legs">().set(std::vector<Leg>{Leg{x.value(), "V"}});
            out.field<"tags">().set(std::set<Str>{"a", "b", "c"});
        }
    };

    struct BasketFieldsGraph {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return wire<ReadBasket>(w, wire<PublishBasketFields>(w, x));
        }
    };

    struct ConfiguredDivisors {
        static constexpr bool schedule_on_start = true;
        static void eval(Scalar<"divisors", std::vector<Float>> divisors, Out<TS<Float>> out)
        {
            out.set(1.0 / divisors.value().front());
        }
    };

    struct ConfiguredWeights {
        static constexpr bool schedule_on_start = true;
        static void eval(Scalar<"weights", std::map<Str, Float>> weights, Out<TS<Float>> out)
        {
            out.set(1.0 / weights.value().begin()->second);
        }
    };
}

TEST_CASE("standard containers resolve to the native value schemas", "[native-containers]")
{
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = scalar_descriptor<Int>::value_meta();
    const auto *str_meta = scalar_descriptor<Str>::value_meta();
    CHECK(scalar_descriptor<std::vector<Int>>::value_meta() == registry.list(int_meta, 0, true));
    CHECK(scalar_descriptor<std::vector<Int>>::value_meta() == scalar_descriptor<HomogeneousTuple<Int>>::value_meta());
    CHECK(scalar_descriptor<std::array<Int, 3>>::value_meta() == registry.fixed_list(int_meta, 3));
    CHECK(scalar_descriptor<std::array<Int, 0>>::value_meta() == registry.fixed_list(int_meta, 0));
    CHECK(scalar_descriptor<std::tuple<Int, Str>>::value_meta() == registry.tuple({int_meta, str_meta}));
    CHECK(scalar_descriptor<std::pair<Int, Str>>::value_meta() == registry.tuple({int_meta, str_meta}));
    CHECK(scalar_descriptor<std::set<Str>>::value_meta() == registry.set(str_meta));
    CHECK(scalar_descriptor<std::unordered_set<Str>>::value_meta() == registry.set(str_meta));
    CHECK(scalar_descriptor<std::map<Str, Int>>::value_meta() == registry.map(str_meta, int_meta));
    CHECK(scalar_descriptor<std::unordered_map<Str, Int>>::value_meta() == registry.map(str_meta, int_meta));
    CHECK(scalar_descriptor<std::vector<Leg>>::value_meta() ==
          registry.list(scalar_descriptor<Leg>::value_meta(), 0, true));
    CHECK(schema_descriptor<TS<std::vector<Int>>>::ts_meta() == registry.ts(registry.list(int_meta, 0, true)));
    static_assert(NativeContainerValue<std::vector<Int>> && !NativeContainerValue<Int> && NativeMappedValue<Leg>);
    // Ordered containers are recognised by shape: a unique ordered set or map
    // maps; a multiset, a multimap or a class merely derived from std::set does not.
    static_assert(NativeOrderedSet<std::set<Int>> && NativeOrderedMap<std::map<Str, Int>>);
    static_assert(NativeOrderedSet<std::set<Int, std::greater<Int>>>);
    static_assert(!NativeOrderedMap<std::set<Int>> && !NativeOrderedSet<std::map<Str, Int>>);
    static_assert(!NativeContainerValue<std::multiset<Int>> && !NativeContainerValue<std::multimap<Int, Int>>);
    static_assert(!NativeContainerValue<DerivedSet> && !NativeContainerValue<Str>);
    CHECK(scalar_descriptor<std::set<Int, std::greater<Int>>>::value_meta() == registry.set(int_meta));
}

TEST_CASE("standard containers round trip through their native values", "[native-containers]")
{
    CHECK(round_trip(std::vector<Int>{3, 1, 2}) == std::vector<Int>{3, 1, 2});
    CHECK(round_trip(std::vector<Int>{}).empty());
    CHECK(round_trip(std::vector<bool>{true, false, true}) == std::vector<bool>{true, false, true});
    CHECK(round_trip(std::array<Float, 3>{1.5, -0.0, 2.0}) == std::array<Float, 3>{1.5, -0.0, 2.0});
    CHECK(std::signbit(round_trip(std::array<Float, 3>{1.5, -0.0, 2.0})[1]));
    CHECK(round_trip(std::tuple<Int, Str, bool>{1, "a", true}) == std::tuple<Int, Str, bool>{1, "a", true});
    CHECK(round_trip(std::pair<Str, Int>{"b", 2}) == std::pair<Str, Int>{"b", 2});
    CHECK(round_trip(std::set<Str>{"x", "y"}) == std::set<Str>{"x", "y"});
    CHECK(round_trip(std::set<Int, std::greater<Int>>{1, 3, 2}) == std::set<Int, std::greater<Int>>{1, 2, 3});
    CHECK(round_trip(std::unordered_set<Int>{4, 5}) == std::unordered_set<Int>{4, 5});
    CHECK(round_trip(std::map<Str, Int>{{"a", 1}, {"b", 2}}) == std::map<Str, Int>{{"a", 1}, {"b", 2}});
    CHECK(round_trip(std::unordered_map<Int, Str>{{1, "a"}}) == std::unordered_map<Int, Str>{{1, "a"}});

    // Nested containers and mapped aggregates as elements.
    const std::map<Str, std::vector<std::tuple<Int, std::set<Str>>>> nested{
        {"k", {{1, {"p", "q"}}, {2, {}}}}, {"m", {}}};
    CHECK(round_trip(nested) == nested);
    const std::vector<Leg> legs{{1, "A"}, {2, "B"}};
    CHECK(round_trip(legs) == legs);
    const std::map<std::pair<Int, Int>, Leg> keyed{{{1, 2}, {3, "C"}}};
    CHECK(round_trip(keyed) == keyed);

    // A wrong schema, or the right shape with a different element, throws.
    const Value ints{std::vector<Int>{1}};
    CHECK_THROWS_AS(ints.view().checked_as<std::vector<Str>>(), std::logic_error);
    using OneInt = std::array<Int, 1>;
    CHECK_THROWS_AS(ints.view().checked_as<OneInt>(), std::logic_error);
    CHECK_THROWS_AS(Value{Int{1}}.view().checked_as<std::vector<Int>>(), std::logic_error);
}

TEST_CASE("typed set reads reject equivalent destination keys", "[native-containers]")
{
    using Ordered = std::set<Int, CompareByDecade>;
    using Unordered = std::unordered_set<Int, HashByDecade, EqualByDecade>;
    const Value source{std::set<Int>{11, 12}};

    CHECK_THROWS_AS(source.view().checked_as<Ordered>(), std::logic_error);
    CHECK_THROWS_AS(source.view().checked_as<Unordered>(), std::logic_error);
    CHECK(source.view().checked_as<std::set<Int>>() == std::set<Int>{11, 12});

    const Value distinct{std::set<Int>{11, 21}};
    CHECK(distinct.view().checked_as<Ordered>() == Ordered{11, 21});
    CHECK(distinct.view().checked_as<Unordered>() == Unordered{11, 21});
}

TEST_CASE("typed map reads reject equivalent destination keys", "[native-containers]")
{
    using Ordered = std::map<Int, Str, CompareByDecade>;
    using Unordered = std::unordered_map<Int, Str, HashByDecade, EqualByDecade>;
    const std::map<Int, Str> entries{{11, "first"}, {12, "second"}};
    const Value source{entries};

    CHECK_THROWS_AS(source.view().checked_as<Ordered>(), std::logic_error);
    CHECK_THROWS_AS(source.view().checked_as<Unordered>(), std::logic_error);
    CHECK(source.view().checked_as<std::map<Int, Str>>() == entries);

    const Value distinct{std::map<Int, Str>{{11, "first"}, {21, "second"}}};
    CHECK(distinct.view().checked_as<Ordered>() == Ordered{{11, "first"}, {21, "second"}});
    CHECK(distinct.view().checked_as<Unordered>() == Unordered{{11, "first"}, {21, "second"}});
}

TEST_CASE("standard containers use the native hash and equality of their value kind", "[native-containers]")
{
    const Value a{std::vector<Int>{1, 2, 3}}, b{std::vector<Int>{1, 2, 3}}, c{std::vector<Int>{3, 2, 1}};
    CHECK(a.equals(b));
    CHECK(a.hash() == b.hash());
    CHECK_FALSE(a.equals(c));

    // The same value built through the erased builder is the same value.
    ListBuilder erased{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta()),
                       *scalar_descriptor<std::vector<Int>>::value_meta()};
    for (const Int x : {1, 2, 3}) { erased.push_back(Value{x}.view()); }
    const Value built = erased.build();
    CHECK(built.equals(a));
    CHECK(built.hash() == a.hash());

    // Set and map identity does not depend on the C++ container's order.
    const Value ordered{std::set<Int>{1, 2, 3}}, unordered{std::unordered_set<Int>{3, 2, 1}};
    CHECK(ordered.equals(unordered));
    CHECK(ordered.hash() == unordered.hash());
    const Value m1{std::map<Str, Int>{{"a", 1}, {"b", 2}}}, m2{std::unordered_map<Str, Int>{{"b", 2}, {"a", 1}}};
    CHECK(m1.equals(m2));
    CHECK(m1.hash() == m2.hash());

}

TEST_CASE("container scalar arguments keep the sign of zero in node identity", "[native-containers]")
{
    Wiring w;
    const auto plus = wire<ConfiguredDivisors>(w, std::vector<Float>{0.0});
    const auto minus = wire<ConfiguredDivisors>(w, std::vector<Float>{-0.0});
    CHECK(plus.node() != minus.node());
    CHECK(plus.node() == wire<ConfiguredDivisors>(w, std::vector<Float>{0.0}).node());
    CHECK(minus.node() == wire<ConfiguredDivisors>(w, std::vector<Float>{-0.0}).node());

    const auto plus_map = wire<ConfiguredWeights>(w, std::map<Str, Float>{{"a", 0.0}});
    const auto minus_map = wire<ConfiguredWeights>(w, std::map<Str, Float>{{"a", -0.0}});
    CHECK(plus_map.node() != minus_map.node());
    CHECK(plus_map.node() == wire<ConfiguredWeights>(w, std::map<Str, Float>{{"a", 0.0}}).node());
}

TEST_CASE("container time series, scalars and state read and write typed values", "[native-containers]")
{
    using namespace hgraph::testing;
    CHECK_OUTPUT(eval_node<RepeatThenSum>({1, 2, 3}), {1, 4, 9});
    CHECK_OUTPUT(eval_node<ConfiguredLookup>(values<Str>("a", "b", "z"),
                                             std::map<Str, std::vector<Int>>{{"a", {1, 2}}, {"b", {}}},
                                             std::tuple<Int, Int>{10, 20}, std::pair<Str, Int>{"b", 5},
                                             std::array<Int, 3>{0, 0, 7}, std::unordered_set<Str>{"a", "b"}),
                 {40, 42, -1});
    CHECK_OUTPUT(eval_node<History>({1, 2, 3, 5}), {1, 1, 2, 3});
    static_cast<void>(scalar_descriptor<WiredFn>::value_meta());
    CHECK_OUTPUT(eval_node<LiftedRange>({0, 3}), {0, 3});
}

TEST_CASE("container keys of sets and dicts are converted, not reinterpreted", "[native-containers]")
{
    using namespace hgraph::testing;
    CHECK_OUTPUT(eval_node<PairSet>({1, 2, 3}), {11, 12, 13});
    CHECK_OUTPUT(eval_node<Grid>({1, 2}), {101, 201});
}

TEST_CASE("native_bundle members may be standard containers", "[native-containers]")
{
    using namespace hgraph::testing;
    const Basket basket{{1, 2}, {0.25, 0.75}, {Leg{3, "X"}}, std::set<Str>{"t"}};
    CHECK(round_trip(basket) == basket);
    CHECK(round_trip(Basket{{}, {}, {}, std::nullopt}) == Basket{{}, {}, {}, std::nullopt});
    const Value boxed{basket};
    CHECK(boxed.view().as_bundle().at("weights").checked_as<std::vector<Int>>() == basket.weights);

    GlobalState store;
    store.view().set("basket", boxed);
    store.view().set("weights", Value{basket.weights});
    CHECK(store.view().get_as<Basket>("basket") == basket);
    CHECK(store.view().get_as<std::vector<Int>>("weights") == basket.weights);

    CHECK_OUTPUT(eval_node<BasketGraph>({1, 2}), {1 + 2 + 1, 2 + 4 + 2 + 2000});
}

TEST_CASE("typed container conversions take no type-system lock once resolved", "[native-containers]")
{
    using namespace hgraph::testing;
    const std::map<Str, std::vector<std::tuple<Int, std::set<Str>>>> nested{{"k", {{1, {"p"}}}}};
    const std::unordered_map<Int, std::array<Float, 2>> arrays{{1, {0.5, -0.0}}};
    const std::pair<Str, std::vector<Leg>> legs{"x", {{1, "A"}}};
    const Basket basket{{1}, {0.0, 1.0}, {Leg{2, "B"}}, std::set<Str>{"t"}};
    const auto convert = [&] {
        CHECK(Value{nested}.view().checked_as<std::remove_cvref_t<decltype(nested)>>() == nested);
        CHECK(Value{arrays}.view().checked_as<std::unordered_map<Int, std::array<Float, 2>>>() == arrays);
        CHECK(Value{legs}.view().checked_as<std::pair<Str, std::vector<Leg>>>() == legs);
        CHECK(Value{basket}.view().checked_as<Basket>() == basket);
        Value cell{std::vector<Int>{}};
        cell.view().set(std::vector<Int>{4, 5});
        CHECK(cell.view().checked_as<std::vector<Int>>() == std::vector<Int>{4, 5});
    };
    convert();  // resolves each type on this thread
    const auto probe = type_system_lock_count();
    static_cast<void>(scalar_descriptor<std::vector<Int>>::value_meta());
    REQUIRE(type_system_lock_count() > probe);  // a registry lookup is counted
    const auto before = type_system_lock_count();
    convert();
    CHECK(type_system_lock_count() == before);

    LockFreeTick::ticks = 0;
    LockFreeTick::locks_after_first = 0;
    CHECK_OUTPUT(eval_node<LockFreeGraph>({1, 2, 3}), {1 + 101, 4 + 102, 9 + 103});
    CHECK(LockFreeTick::ticks == 3);
    CHECK(LockFreeTick::locks_after_first == 0);
}

TEST_CASE("containers of an aggregate without operator== convert and lift", "[native-containers]")
{
    using namespace hgraph::testing;
    const std::vector<std::vector<Plain>> nested{{Plain{1}, Plain{2}}, {}};
    const auto back = round_trip(nested);
    REQUIRE(back.size() == 2);
    REQUIRE(back[0].size() == 2);
    REQUIRE(back[1].empty());
    CHECK(back[0][0].x == 1);
    CHECK(back[0][1].x == 2);
    const auto keyed = round_trip(std::map<Int, std::vector<Plain>>{{3, {Plain{4}}}});
    REQUIRE(keyed.size() == 1);
    REQUIRE(keyed.contains(3));
    REQUIRE(keyed.at(3).size() == 1);
    CHECK(keyed.at(3).front().x == 4);
    static_cast<void>(scalar_descriptor<WiredFn>::value_meta());
    CHECK_OUTPUT(eval_node<LiftedPlains>({1, 3}), {1, 6});
}

TEST_CASE("wiring accepts every spelling of one container schema", "[native-containers]")
{
    using namespace hgraph::testing;
    using graph_wiring_detail::statically_accepts_output_v;
    static_assert(statically_accepts_output_v<TS<HomogeneousTuple<Int>>, TS<std::vector<Int>>>);
    static_assert(statically_accepts_output_v<TS<std::vector<Int>>, TS<HomogeneousTuple<Int>>>);
    static_assert(statically_accepts_output_v<TS<std::unordered_set<Int>>, TS<std::set<Int>>>);
    static_assert(statically_accepts_output_v<TS<Set<Int>>, TS<std::set<Int>>>);
    static_assert(statically_accepts_output_v<TS<std::tuple<Int, Str>>, TS<std::pair<Int, Str>>>);
    static_assert(statically_accepts_output_v<TS<FixedTuple<Int, Str>>, TS<std::pair<Int, Str>>>);
    static_assert(statically_accepts_output_v<TS<Map<Str, Int>>, TS<std::unordered_map<Str, Int>>>);
    static_assert(statically_accepts_output_v<TS<Leg>, TS<native_bundle<Leg>::schema>>);
    static_assert(statically_accepts_output_v<TSS<FixedTuple<Int, Str>>, TSS<std::tuple<Int, Str>>>);
    static_assert(statically_accepts_output_v<TSD<FixedTuple<Int, Int>, TS<Int>>, TSD<std::pair<Int, Int>, TS<Int>>>);
    static_assert(statically_accepts_output_v<REF<TS<std::vector<Int>>>, TS<HomogeneousTuple<Int>>>);
    static_assert(statically_accepts_output_v<TS<Optional<HomogeneousTuple<Int>>>, TS<std::vector<Int>>>);
    static_assert(statically_accepts_output_v<SchemaSpelledBasket, NativeTSB<Basket>>);
    static_assert(statically_accepts_output_v<NativeTSB<Basket>, SchemaSpelledBasket>);
    static_assert(!statically_accepts_output_v<TS<std::vector<Str>>, TS<std::vector<Int>>>);
    static_assert(!statically_accepts_output_v<TS<std::array<Int, 2>>, TS<std::vector<Int>>>);
    static_assert(!statically_accepts_output_v<TS<Optional<std::vector<Str>>>, TS<std::vector<Int>>>);

    // set {x, 0} has size 2, the list has size x, band[1] * 10 == 15.
    CHECK_OUTPUT(eval_node<CrossSpellings>({1, 2}), {200 + 10 + 15, 200 + 20 + 15});
}

TEST_CASE("optional container payloads take typed writes", "[native-containers]")
{
    using namespace hgraph::testing;
    CHECK_OUTPUT(eval_node<TagRoundTrip>({2, 0, 3}), {2, -1, 3});
    CHECK_OUTPUT(eval_node<BasketFieldsGraph>({4}), {4 + 8 + 4 + 3000});
}

TEST_CASE("mutable child access still refuses an unset element", "[native-containers]")
{
    const auto binding =
        ValuePlanFactory::instance().type_for(TypeRegistry::instance().mutable_list(scalar_descriptor<Int>::value_meta()));
    Value list{binding};
    auto mutation = list.view().as_list().begin_mutation();
    mutation.push_back_unset();
    CHECK_THROWS_AS(mutation.at(0), std::logic_error);
}

TEST_CASE("const wiring Scalar exposes read-only views for directly supplied and borrowed values",
          "[native-containers]")
{
    using namespace hgraph::testing;
    using Table = std::map<Str, std::vector<Int>>;

    struct InspectScalarViewNode
    {
        static void eval(In<"x", TS<Int>> x, Scalar<"table", Table> table, Out<TS<Int>> out)
        {
            const ValueView view = table.view();
            CHECK(view.is_map());
            CHECK_FALSE(view.writable_payload());
            CHECK_FALSE(view.can_begin_mutation());
            CHECK_THROWS_AS(view.begin_mutation(), std::logic_error);
            out.set(x.value() + static_cast<Int>(table.value().at("a").size()));
        }
    };

    struct InspectDirectScalarGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x, Scalar<"table", Table> table)
        {
            const ValueView view = table.view();
            CHECK(view.is_map());
            CHECK_FALSE(view.writable_payload());
            CHECK_FALSE(view.can_begin_mutation());
            CHECK_THROWS_AS(view.begin_mutation(), std::logic_error);
            return wire<InspectScalarViewNode>(w, x, table.value());
        }
    };

    const Table sample{{"a", {1, 2}}, {"b", {3}}};

    const Scalar<"table", Table> direct{sample};
    const ValueView direct_view = direct.view();
    CHECK(direct_view.is_map());
    CHECK_FALSE(direct_view.writable_payload());
    CHECK_FALSE(direct_view.can_begin_mutation());
    CHECK_THROWS_AS(direct_view.begin_mutation(), std::logic_error);

    const Value boxed{sample};
    const Scalar<"table", Table> borrowed{boxed.view()};
    const ValueView borrowed_view = borrowed.view();
    CHECK(borrowed_view.is_map());
    CHECK_FALSE(borrowed_view.writable_payload());
    CHECK_FALSE(borrowed_view.can_begin_mutation());
    CHECK_THROWS_AS(borrowed_view.begin_mutation(), std::logic_error);

    CHECK_OUTPUT(eval_node<InspectDirectScalarGraph>(values<Int>(10), sample), values<Int>(12));
}

TEST_CASE("delta builders convert native containers used as values and keys", "[native-containers]")
{
    using Row = std::vector<Int>;

    const Value dict = dict_delta<Str, TS<Row>>({{"a", {1, 2}}});
    CHECK(dict.view().as_bundle().at("modified").as_map().at(Value{Str{"a"}}.view()).checked_as<Row>() == Row{1, 2});

    const Value list = list_delta<TS<Row>>({{0, {1, 2}}});
    CHECK(list.view().as_bundle().at("modified").as_map().at(Value{Int{0}}.view()).checked_as<Row>() == Row{1, 2});

    const Value keyed = dict_delta<Row, TS<Int>>({{{1, 2}, 7}}, {{3, 4}});
    CHECK(keyed.view().as_bundle().at("modified").as_map().at(Value{Row{1, 2}}.view()).checked_as<Int>() == 7);
    CHECK(keyed.view().as_bundle().at("removed").as_set().contains(Value{Row{3, 4}}.view()));
}

TEST_CASE("delta builders refuse a child delta of another type", "[native-containers]")
{
    CHECK_THROWS_AS((dict_delta<Str, TSS<Int>>({{"a", Value{Int{7}}}})), std::logic_error);
    CHECK_THROWS_AS((list_delta<TSS<Int>>({{0, Value{Int{7}}}})), std::logic_error);
    CHECK_NOTHROW((dict_delta<Str, TSS<Int>>({{"a", set_delta<Int>({7}, {})}})));
}
