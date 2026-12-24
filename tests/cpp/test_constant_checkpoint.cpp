#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/manifest/canonical.h>
#include <hgraph/manifest/released_forms.h>
#include <hgraph/manifest/schema_descriptor.h>
#include <hgraph/runtime/node_checkpoint.h>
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

// The constant V, which 0.9.41 read as Released.
template<Int V, Int Released> struct RereadBody {
    static Port<TS<Int>> compose(Wiring &w) {
        manifest::ReleasedForms forms;
        forms.add(Value{V}.view(), Value{Released}.view());
        const manifest::ReleasedFormsScope released{forms};
        return wire<stdlib::const_>(w, Int{V}).template as<TS<Int>>();
    }
};
template<Int V, Int Released> struct RereadComponent {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>) {
        return stdlib::component<RereadBody<V, Released>>(w, "constant");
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
// A scalar the canonical manifest has no encoding for.
struct Unsignable {
    int value{0};
    bool operator==(const Unsignable &) const = default;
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

TEST_CASE("a constant that 0.9.41 read another way loads its image, and a new image tells the two apart",
          "[checkpoint][constant]") {
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> saved;
    configure_component_recovery(context.state().view(), {
        .component_id = "constant", .load = [&] { return saved; },
        .commit = [&](const auto &image) { saved = image; }});
    const auto day = [](Int index) {
        return EvalNodeRunOptions{.start_time = MIN_ST + MIN_TD * index, .end_time = MIN_ST + MIN_TD * (index + 1)};
    };
    const auto resume = [&]<typename Component>(std::type_identity<Component>, Int index) {
        auto result = eval_node_with_options<Component>(day(index), values<Int>(none));
        result.resize(1);
        CHECK_OUTPUT(result, values<Int>(none));
    };

    using Reread = RereadComponent<4, 3>;
    // An image that signs 3, as one of 0.9.41 does for this constant.
    CHECK_OUTPUT(eval_node_with_options<ConstantComponent<3>>(day(0), values<Int>(none)), values<Int>(3));
    const auto released = saved;
    using Other = RereadComponent<4, 2>;
    REQUIRE_THROWS(eval_node_with_options<Other>(day(1), values<Int>(none)));
    resume(std::type_identity<Reread>{}, 1);
    // The next image has the present signature, and loads too.
    REQUIRE(saved->graph_signature != released->graph_signature);
    resume(std::type_identity<Reread>{}, 2);
    REQUIRE_THROWS(eval_node_with_options<ConstantComponent<3>>(day(3), values<Int>(none)));

    // Fresh, the constant has its present value.
    saved.reset();
    CHECK_OUTPUT(eval_node_with_options<Reread>(day(0), values<Int>(none)), values<Int>(4));
    REQUIRE_THROWS(eval_node_with_options<ConstantComponent<3>>(day(1), values<Int>(none)));

    // Nothing differs: the image is that of any other constant.
    saved = released;
    resume(std::type_identity<RereadComponent<3, 3>>{}, 1);
    CHECK(saved->graph_signature == released->graph_signature);
}

TEST_CASE("a released form is signed at any depth of a scalar, and only by a node of a component", "[checkpoint][constant]") {
    const auto signed_value = [](const Value &value) {
        manifest::CanonicalWriter writer;
        manifest::encode_manifest_scalar(writer, value.view());
        return writer.bytes();
    };
    const auto settings = [](Int a, Int b) {
        BundleBuilder builder{ValuePlanFactory::instance().type_for(scalar_descriptor<Settings>::value_meta())};
        builder.set("a", Value{a});
        builder.set("b", Value{b});
        return builder.build();
    };
    manifest::ReleasedForms outer, inner;
    outer.add(Value{Int{4}}.view(), Value{Int{3}}.view());
    outer.add(Value{Int{6}}.view(), Value{Int{5}}.view());
    inner.add(Value{Int{6}}.view(), Value{Int{7}}.view());
    // What was recorded first is kept.
    inner.add(Value{Int{6}}.view(), Value{Int{8}}.view());

    const manifest::ReleasedForms      none;
    const manifest::ReleasedFormsScope outer_scope{outer};
    const manifest::ReleasedFormsScope inner_scope{inner};
    const manifest::ReleasedFormsScope none_scope{none};
    CHECK(manifest::active_released_forms() == &inner_scope);
    const auto present = signed_value(settings(4, 6));
    {
        const manifest::ReleasedSigningScope signing{true};
        CHECK(signed_value(settings(4, 6)) != present);
        const auto released = signed_value(settings(4, 6));
        const auto other = signed_value(settings(1, 6));
        // Neither 3, 7 nor 1 has a form of its own, so these sign as they are.
        CHECK(released == signed_value(settings(3, 7)));
        CHECK(other == signed_value(settings(1, 7)));
    }
    CHECK(signed_value(settings(4, 6)) == present);
    CHECK(signed_value(settings(3, 7)) != present);

    // The forms of its own scope leave the parts of a scalar that was read alike
    // alone. Those of the scopes around it do not.
    manifest::ReleasedForms whole;
    const Value kept = settings(9, 6);
    whole.add(kept.view(), kept.view());
    whole.add(Value{Int{9}}.view(), Value{Int{8}}.view());
    whole.add(Value{Int{6}}.view(), Value{Int{8}}.view());
    const auto as_read = signed_value(settings(9, 6));
    const auto by_enclosing = signed_value(settings(9, 7));
    const manifest::ReleasedFormsScope   whole_scope{whole};
    const manifest::ReleasedSigningScope signing{true};
    CHECK(signed_value(settings(9, 6)) != as_read);
    CHECK(signed_value(settings(9, 6)) == by_enclosing);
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

TEST_CASE("sign_scalar_configuration writes what the manifest does and refuses what it cannot", "[checkpoint][constant]") {
    stdlib::register_standard_operators();
    Wiring w;
    wire<stdlib::null_sink>(w, wire<stdlib::const_>(w, Int{3}));
    const auto graph = std::move(w).finish();
    REQUIRE(graph.nodes().size() == 2);
    auto builder = graph.nodes()[0];
    REQUIRE(builder.scalars().has_value());

    // The bytes are part of every saved checkpoint identity.
    manifest::CanonicalWriter expected, written;
    manifest::encode_manifest_scalar(expected, builder.scalars().view());
    sign_scalar_configuration(written, builder);
    CHECK_FALSE(written.bytes().empty());
    CHECK(written.bytes() == expected.bytes());

    manifest::CanonicalWriter nothing;
    builder.scalars(Value{});
    sign_scalar_configuration(nothing, builder);
    CHECK(nothing.bytes().empty());

    static_cast<void>(TypeRegistry::instance().register_scalar<Unsignable>("tests.constant_checkpoint.Unsignable"));
    builder.scalars(Value{Unsignable{1}});
    manifest::CanonicalWriter refused;
    std::string message;
    try { sign_scalar_configuration(refused, builder); }
    catch (const std::invalid_argument &error) { message = error.what(); }
    CHECK(message.find("node '" + std::string{builder.type().schema()->name()} + "'") != std::string::npos);
    CHECK(message.find("cannot be recovered") != std::string::npos);
    CHECK(message.find("cannot be recovered") == message.rfind("cannot be recovered"));
}
