#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <catch2/catch_test_macros.hpp>

namespace {
using namespace hgraph;
using namespace hgraph::testing;
template<Int V> struct ConstantBody {
    static Port<TS<Int>> compose(Wiring &w) {
        return wire<stdlib::const_>(w, Int{V}).template as<TS<Int>>();
    }
};
template<Int V> struct ConstantComponent {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>) {
        return stdlib::component<ConstantBody<V>>(w, "constant");
    }
};

using Settings = Bundle<"tests.constant_checkpoint::Settings", Field<"a", Int>, Field<"b", Int>>;

// ``b`` below zero leaves the field unset.
template<Int B> struct SettingsBody {
    struct Read {
        static constexpr auto name = "read_settings";
        static void eval(In<"ts", TS<Int>> ts, In<"settings", TS<Settings>> settings, Out<TS<Int>> out) {
            const auto value = settings.base().value().as_bundle();
            const auto b = value.at("b");
            out.set(ts.value() + 10 * value.at("a").checked_as<Int>() + 100 * (b.valid() ? b.checked_as<Int>() : 9));
        }
    };
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts) {
        BundleBuilder settings{ValuePlanFactory::instance().type_for(scalar_descriptor<Settings>::value_meta())};
        settings.set("a", Value{Int{2}});
        if constexpr (B >= 0) { settings.set("b", Value{B}); }
        return wire<Read>(w, ts, wire<stdlib::const_, TS<Settings>>(w, settings.build()));
    }
};
template<Int B> struct SettingsComponent {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts) {
        return stdlib::component<SettingsBody<B>>(w, "settings", ts);
    }
};
}

TEST_CASE("component constant restores without a bootstrap tick and validates its scalar", "[checkpoint][constant]") {
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> saved;
    std::size_t commits = 0;
    configure_component_recovery(context.state().view(), {
        .component_id = "constant", .load = [&] { return saved; },
        .commit = [&](const auto &image) { saved = image; ++commits; }});
    const auto cut = MIN_ST + MIN_TD;
    CHECK_OUTPUT(eval_node_with_options<ConstantComponent<3>>({.start_time = MIN_ST, .end_time = cut}, values<Int>(none)), values<Int>(3));
    REQUIRE(saved);
    auto resumed = eval_node_with_options<ConstantComponent<3>>({.start_time = cut, .end_time = cut + MIN_TD}, values<Int>(none));
    REQUIRE(resumed.size() <= 1);
    resumed.resize(1);
    CHECK_OUTPUT(resumed, values<Int>(none));
    REQUIRE(commits == 2);
    REQUIRE_THROWS(eval_node_with_options<ConstantComponent<4>>({.start_time = cut + MIN_TD, .end_time = cut + MIN_TD * 2}, values<Int>(none)));
    CHECK(commits == 2);
}

TEST_CASE("component constant with an unset field restores and validates which field is unset", "[checkpoint][constant]") {
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> saved;
    std::size_t commits = 0;
    configure_component_recovery(context.state().view(), {
        .component_id = "settings", .load = [&] { return saved; },
        .commit = [&](const auto &image) { saved = image; ++commits; }});
    const auto cut = MIN_ST + MIN_TD;
    CHECK_OUTPUT(eval_node_with_options<SettingsComponent<-1>>({.start_time = MIN_ST, .end_time = cut}, values<Int>(1)), values<Int>(921));
    REQUIRE(saved);
    // The restored constant does not tick again; the field is still unset.
    CHECK_OUTPUT(eval_node_with_options<SettingsComponent<-1>>({.start_time = cut, .end_time = cut + MIN_TD}, values<Int>(2)), values<Int>(922));
    REQUIRE(commits == 2);
    // An unset field is not a zero one.
    REQUIRE_THROWS(eval_node_with_options<SettingsComponent<0>>({.start_time = cut + MIN_TD, .end_time = cut + MIN_TD * 2}, values<Int>(3)));
    CHECK(commits == 2);
}
