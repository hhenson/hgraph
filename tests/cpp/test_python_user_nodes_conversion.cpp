/**
 * RFC 0035 acceptance criterion 3: a standalone ``python-user-nodes`` build
 * (``HGRAPH_ENABLE_PYTHON_USER_NODES=ON``, ``HGRAPH_BUILD_PYTHON_BINDINGS=OFF``)
 * converts a scalar, a compact list, a TSB and a TSD through the provider
 * table the bridge unit registers at load, with no ``_hgraph`` module.
 *
 * The executable embeds its own interpreter the way a standalone host
 * does: an isolated configuration (no environment, no ``site``), the
 * configured interpreter's site-packages appended for the third-party
 * modules the bridge's Python surface uses (``numpy`` for the dense list
 * export), then ``attach_embedded_interpreter``. Every case ends by
 * checking that neither ``hgraph`` nor ``_hgraph`` was imported. This file
 * is compiled only under the preset (``tests/cpp/CMakeLists.txt``); see
 * ``python_integration.rst``, "Standalone conversions".
 */
#include "../../src/hgraph/types/time_series/ts_data/deferred_publish.h"

#include <hgraph/lib/std/operators/arithmetic.h>
#include <hgraph/lib/testing/mock_runtime.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/python/bridge_state.h>
#include <hgraph/python/conversion.h>
#include <hgraph/python/ts_data_conversion.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/primitive_types.h>
#include <hgraph/types/python_ops.h>
#include <hgraph/types/time_series/ts_data/checkpoint.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/value/value.h>
#include <hgraph/util/date_time.h>
#include <hgraph/util/scope.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>
#include <nanobind/nanobind.h>
#include <nanobind/stl/string.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <vector>

namespace
{
    namespace nb = nanobind;
    using hgraph::DateTime;
    using hgraph::Int;
    using hgraph::MIN_ST;
    using hgraph::Str;
    using hgraph::TSOutput;
    using hgraph::TypeRegistry;
    using hgraph::Value;
    using hgraph::ValuePlanFactory;
    using hgraph::ValueStorageVariant;
    using hgraph::python_bridge::apply_python_result;
    using hgraph::python_bridge::bundle_class_info_registry;
    using hgraph::python_bridge::delta_value_to_python;
    using hgraph::python_bridge::from_python;
    using hgraph::python_bridge::to_python;
    using hgraph::python_bridge::tsb_compound_value_registry;
    using hgraph::python_bridge::value_to_python;

    /**
     * The process's one embedded interpreter. Isolated: no environment
     * variables, no ``site``, the stdlib located through the home the build
     * configured from the interpreter it links; the configured interpreter's
     * site-packages appended afterwards. The interpreter stays alive across
     * the native registry resets between test cases.
     */
    void ensure_interpreter()
    {
        static const bool started = [] {
            if (Py_IsInitialized() == 0)
            {
                PyConfig config;
                PyConfig_InitIsolatedConfig(&config);
                config.site_import             = 0;
                config.install_signal_handlers = 0;
#ifdef HGRAPH_TEST_PYTHON_HOME
                PyConfig_SetBytesString(&config, &config.home, HGRAPH_TEST_PYTHON_HOME);
#endif
                const PyStatus status = Py_InitializeFromConfig(&config);
                PyConfig_Clear(&config);
                if (PyStatus_Exception(status) != 0)
                {
                    throw std::runtime_error(std::string{"the embedded interpreter failed to start: "} +
                                             (status.err_msg != nullptr ? status.err_msg : "unknown error"));
                }
#ifdef HGRAPH_TEST_PYTHON_SITE
                nb::module_::import_("sys").attr("path").attr("append")(HGRAPH_TEST_PYTHON_SITE);
#endif
            }
            hgraph::python_bridge::attach_embedded_interpreter();
            return true;
        }();
        REQUIRE(started);
    }

    // The standalone host installs its own Python associations. Both maps
    // borrow schema addresses, which Catch2's native registry reset can
    // recycle for unrelated bundles (hgraph#2204). Check for leaks on each
    // section entry so the regression doesn't depend on allocator reuse.
    [[nodiscard]] auto scoped_bundle_registrations()
    {
        REQUIRE(bundle_class_info_registry().empty());
        REQUIRE(tsb_compound_value_registry().empty());
        return hgraph::make_scope_exit([] {
            tsb_compound_value_registry().clear();
            bundle_class_info_registry().clear();
        });
    }

    bool module_loaded(const char *name) { return PyDict_GetItemString(PyImport_GetModuleDict(), name) != nullptr; }

    bool importable(const char *name)
    {
        const nb::object module = nb::steal(PyImport_ImportModule(name));
        if (module.is_valid()) { return true; }
        PyErr_Clear();
        return false;
    }

    DateTime tick(int count) { return MIN_ST + std::chrono::microseconds{count}; }

    /** ``key in container`` for a dict, set or frozenset. */
    bool contains(nb::handle container, nb::handle key)
    {
        const int result = PySequence_Contains(container.ptr(), key.ptr());
        if (result < 0) { throw nb::python_error(); }
        return result == 1;
    }

    const hgraph::ValueTypeMetaData *int_meta() { return TypeRegistry::instance().register_scalar<Int>("int"); }
    const hgraph::ValueTypeMetaData *str_meta() { return TypeRegistry::instance().register_scalar<Str>("str"); }
}  // namespace

TEST_CASE("python-user-nodes: the provider is registered at load and the process has no _hgraph module",
          "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();

    // Linking the bridge unit registered the table (RFC 0035, "Registered
    // whenever, before the first conversion"); no module initializer ran.
    REQUIRE(hgraph::python_ops() != nullptr);
    CHECK_FALSE(module_loaded("_hgraph"));
    CHECK_FALSE(module_loaded("hgraph"));
    // Attaching again is harmless (a host cannot know whether it is first).
    CHECK_NOTHROW(hgraph::python_bridge::attach_embedded_interpreter());
    CHECK_FALSE(module_loaded("_hgraph"));
    // The bridge's Python surface for a dense scalar list is a numpy array
    // (same surface as the module); the host supplies numpy.
    REQUIRE(importable("numpy"));
}

TEST_CASE("python-user-nodes: a scalar round-trips through the registered table",
          "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();

    Value count{ValuePlanFactory::instance().type_for(int_meta())};
    from_python(count, nb::int_{42});
    CHECK(nb::cast<std::int64_t>(to_python(count)) == 42);

    Value label{ValuePlanFactory::instance().type_for(str_meta())};
    from_python(label, nb::str{"forty-two"});
    CHECK(nb::cast<std::string>(to_python(label)) == "forty-two");

    // ``None`` resets: an empty value reads back as ``None``.
    from_python(count, nb::none());
    CHECK(to_python(count).is_none());

    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a compact list round-trips through the registered table",
          "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();

    Value numbers{ValuePlanFactory::instance().type_for(TypeRegistry::instance().list(int_meta()))};
    nb::list source;
    source.append(1);
    source.append(2);
    source.append(3);
    from_python(numbers, source);

    // Dense, buffer-compatible elements export as the array the module
    // exports (nanobind's ndarray: the path that needs the attached state).
    const nb::object exported = to_python(numbers);
    CHECK(nb::cast<std::string>(exported.type().attr("__module__")) == "numpy");
    CHECK(nb::cast<std::string>(exported.type().attr("__name__")) == "ndarray");
    REQUIRE(nb::len(exported) == 3);
    CHECK(nb::cast<std::int64_t>(exported[0]) == 1);
    CHECK(nb::cast<std::int64_t>(exported[2]) == 3);

    // Elements without a buffer form export element by element.
    Value labels{ValuePlanFactory::instance().type_for(TypeRegistry::instance().list(str_meta()))};
    nb::list words;
    words.append("one");
    words.append("two");
    from_python(labels, words);
    const nb::object exported_words = to_python(labels);
    REQUIRE(nb::isinstance<nb::list>(exported_words));
    REQUIRE(nb::len(exported_words) == 2);
    CHECK(nb::cast<std::string>(exported_words[1]) == "two");

    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a variadic tuple exports native Python scalars",
          "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();

    const auto *tuple_meta = TypeRegistry::instance().list(
        int_meta(), 0, true);
    Value numbers{ValuePlanFactory::instance().type_for(tuple_meta)};
    nb::tuple source = nb::make_tuple(1, 2, 3);
    from_python(numbers, source);

    const nb::object exported = to_python(numbers);
    REQUIRE(nb::isinstance<nb::tuple>(exported));
    REQUIRE(nb::len(exported) == 3);
    CHECK(PyLong_CheckExact(exported[0].ptr()) != 0);
    CHECK(PyLong_CheckExact(exported[2].ptr()) != 0);
    CHECK(nb::cast<std::int64_t>(exported[0]) == 1);
    CHECK(nb::cast<std::int64_t>(exported[2]) == 3);

    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a TSB output converts through the registered table",
          "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();
    auto       &registry = TypeRegistry::instance();
    const auto *bundle =
        registry.tsb("PythonUserNodesProbe", {{"count", registry.ts(int_meta())}, {"label", registry.ts(str_meta())}});
    TSOutput output{*bundle};

    const DateTime t1 = tick(1);
    nb::dict       first;
    first["count"] = 3;
    first["label"] = "three";
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(from_python(mutation, first));
    }
    // No CompoundScalar class is registered for the schema (that is the
    // module's doing), so the value is the plain field mapping.
    nb::object value = value_to_python(output.view(t1).data_view());
    REQUIRE(nb::isinstance<nb::dict>(value));
    CHECK(nb::cast<std::int64_t>(value["count"]) == 3);
    CHECK(nb::cast<std::string>(value["label"]) == "three");

    const DateTime t2 = tick(2);
    nb::dict       partial;
    partial["count"] = 4;
    {
        auto mutation = output.view(t2).begin_mutation(t2);
        REQUIRE(from_python(mutation, partial));
    }
    const nb::object delta = delta_value_to_python(output.view(t2).data_view(), t2);
    REQUIRE(nb::isinstance<nb::dict>(delta));
    CHECK(nb::len(delta) == 1);
    CHECK(nb::cast<std::int64_t>(delta["count"]) == 4);
    const auto data = output.data_view();
    const auto captured = hgraph::detail::capture_current_delta(data, t2);
    const auto projected = to_python(data.current_delta_value());
    REQUIRE_FALSE(projected.is_none());
    CHECK(PyObject_RichCompareBool(projected.ptr(), to_python(captured.view()).ptr(), Py_EQ) == 1);
    value = value_to_python(output.view(t2).data_view());
    CHECK(nb::cast<std::int64_t>(value["count"]) == 4);
    CHECK(nb::cast<std::string>(value["label"]) == "three");

    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a structural TSB materializes its associated Python scalar",
          "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();
    auto       &registry = TypeRegistry::instance();
    const auto *weights = registry.tsd(str_meta(), registry.ts(int_meta()));
    const auto *bundle = registry.tsb(
        "PythonUserNodesStreamProbe", {{"weights", weights}});
    const auto *scalar = registry.bundle(
        "PythonUserNodesStreamProbeValue",
        {{"weights", registry.map(str_meta(), int_meta())}});

    nb::list scalar_fields;
    scalar_fields.append("weights");
    nb::object scalar_type =
        nb::module_::import_("dataclasses").attr("make_dataclass")(
            "StreamSnapshot", scalar_fields);

    {
        const auto registrations = scoped_bundle_registrations();
        auto &class_info = bundle_class_info_registry()[scalar];
        class_info.type = std::move(scalar_type);
        class_info.field_names = {nb::str{"weights"}};
        class_info.field_overrides = {nb::object{}};
        class_info.constructor_fields = {true};
        class_info.defaulted_constructor_fields = {false};
        class_info.requires_constructor = true;
        tsb_compound_value_registry()[bundle] = scalar;

        TSOutput output{*bundle};
        nb::dict values;
        values["front"] = 7;
        nb::dict source;
        source["weights"] = values;
        const DateTime t1 = tick(1);
        {
            auto mutation = output.view(t1).begin_mutation(t1);
            REQUIRE(from_python(mutation, source));
        }

        const nb::object value = value_to_python(output.view(t1).data_view());
        CHECK(value.type().is(class_info.type));
        CHECK(nb::cast<std::int64_t>(value.attr("weights")["front"]) == 7);

        // Delta conversion remains structural: only complete values materialize
        // the associated scalar object.
        const nb::object delta = delta_value_to_python(output.view(t1).data_view(), t1);
        REQUIRE(nb::isinstance<nb::dict>(delta));
    }
    CHECK(tsb_compound_value_registry().empty());
    CHECK(bundle_class_info_registry().empty());
    CHECK_FALSE(module_loaded("_hgraph"));
    CHECK_FALSE(module_loaded("hgraph"));
}

TEST_CASE("python-user-nodes: a sampled list move and vacant shrink clear the prior position",
          "[python_user_nodes][non-keyed-forwarding]")
{
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();
    bool clear_prior = false;
    bool retarget_hole = false;
    bool clear_published = false;
    SECTION("the previous producer stays published") {}
    SECTION("the previous producer is invalidated between reads") { clear_prior = true; }
    SECTION("a hole in the previous producer changes route before the whole clear")
    {
        clear_prior = true;
        retarget_hole = true;
        SECTION("the other position stays published until the whole clear") {}
        SECTION("the other position already observed a clear") { clear_published = true; }
    }
    const auto *scalar = registry.ts(int_meta());
    const auto *inner = registry.tsl(scalar, hgraph::unbounded_tsl_size);
    const auto *outer = registry.tsl(inner, hgraph::unbounded_tsl_size);
    TSOutput published{scalar}, u{scalar}, v{scalar};
    TSOutput sibling{inner}, second{inner};
    TSOutput first = retarget_hole
        ? TSOutput{hgraph::TSEndpointSchema::non_peered_list(inner, hgraph::TSEndpointSchema::peered(scalar))}
        : TSOutput{inner};
    TSOutput list{hgraph::TSEndpointSchema::non_peered_list(outer, hgraph::TSEndpointSchema::peered(inner))};
    const auto start = tick(1);
    auto initial = list.view(start);
    auto items = initial.as_list();
    items.resize(2);
    items.at(0).bind_forwarding_target(sibling.view(start));
    items.at(1).bind_forwarding_target(first.view(start));
    const auto publish = [&](TSOutput &source, std::size_t size, std::size_t position) {
        auto output = source.view(start);
        auto values = output.as_list();
        values.resize(size);
        hgraph::apply_delta(values.at(position), Value{Int{9}}.view());
    };
    publish(sibling, 2, 0);
    if (retarget_hole) {
        auto old = first.view(start);
        auto positions = old.as_list();
        positions.resize(2);
        positions.at(0).bind_forwarding_target(published.view(start));
        positions.at(1).bind_forwarding_target(u.view(start));
        hgraph::apply_delta(published.view(start), Value{Int{7}}.view());
    } else {
        publish(first, 2, 0);
    }
    publish(second, 3, 2);

    const auto now = tick(2);
    auto output = list.view(now);
    auto current = output.as_list();
    auto next = second.view(now);
    current.at(1).bind_forwarding_target_sampled(next);
    next.as_list().resize(2);
    const nb::object first_delta = delta_value_to_python(output);
    const nb::object before = first_delta["modified"][nb::int_{1}];
    CHECK(nb::cast<Int>(before["size_modified"]) == 2);
    CHECK(contains(before["removed"], nb::int_{0}));
    CHECK_FALSE(contains(before["removed"], nb::int_{1}));

    if (clear_prior) {
        auto old = first.view(now);
        if (retarget_hole) {
            auto positions = old.as_list();
            positions.at(1).bind_forwarding_target(v.view(now));
            if (clear_published) {
                auto source = published.view(now);
                REQUIRE(source.begin_mutation(now).invalidate());
            }
        }
        REQUIRE(old.begin_mutation(now).invalidate());
        const nb::object after_clear = delta_value_to_python(output);
        const nb::object retained = after_clear["modified"][nb::int_{1}];
        CHECK(nb::cast<Int>(retained["size_modified"]) == 2);
        const nb::object removals = retained["removed"];
        CHECK(nb::len(removals) == 1);
        CHECK(contains(removals, nb::int_{0}));
        CHECK_FALSE(contains(removals, nb::int_{1}));
    }
    next.as_list().resize(1);
    const nb::object delta = delta_value_to_python(output);
    const nb::object edit = delta["modified"][nb::int_{1}];
    CHECK(nb::cast<Int>(edit["size_modified"]) == 1);
    const nb::object modified = edit["modified"];
    CHECK(nb::len(modified) == 0);
    CHECK(contains(edit["removed"], nb::int_{0}));
    CHECK(contains(edit["removed"], nb::int_{1}));
    CHECK(nb::cast<Int>(before["size_modified"]) == 2);
    CHECK_FALSE(contains(before["removed"], nb::int_{1}));
    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a TSD output converts through the registered table",
          "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();
    auto    &registry = TypeRegistry::instance();
    TSOutput output{*registry.tsd(int_meta(), registry.ts(str_meta()))};

    const DateTime t1 = tick(1);
    nb::dict       first;
    first[nb::int_{1}] = "one";
    first[nb::int_{2}] = "two";
    {
        auto mutation = output.view(t1).begin_mutation(t1);
        REQUIRE(from_python(mutation, first));
    }
    nb::object value = value_to_python(output.view(t1).data_view());
    REQUIRE(nb::isinstance<nb::dict>(value));
    CHECK(nb::len(value) == 2);
    CHECK(nb::cast<std::string>(value[nb::int_{2}]) == "two");

    // A plain mapping is a replacement: key 1 leaves, key 3 arrives.
    const DateTime t2 = tick(2);
    nb::dict       replacement;
    replacement[nb::int_{2}] = "two";
    replacement[nb::int_{3}] = "three";
    {
        auto mutation = output.view(t2).begin_mutation(t2);
        REQUIRE(from_python(mutation, replacement));
    }
    value = value_to_python(output.view(t2).data_view());
    CHECK(nb::len(value) == 2);
    CHECK(nb::cast<std::string>(value[nb::int_{3}]) == "three");
    CHECK_FALSE(contains(value, nb::int_{1}));

    const nb::object delta = delta_value_to_python(output.view(t2).data_view(), t2);
    REQUIRE(nb::isinstance<nb::dict>(delta));
    const nb::object removed  = delta["removed"];
    const nb::object modified = delta["modified"];
    CHECK(nb::len(removed) == 1);
    CHECK(contains(removed, nb::int_{1}));
    // A replacement writes every listed child, so both keys are modified.
    CHECK(nb::len(modified) == 2);
    CHECK(nb::cast<std::string>(modified[nb::int_{3}]) == "three");
    CHECK(nb::cast<std::string>(modified[nb::int_{2}]) == "two");

    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a whole-value import removes exactly the keys it does not list",
          "[python_user_nodes][rfc0035]")
{
    // The removals are decided by one set of the listed keys, not a search of
    // the list per live key. Pin what that decision has to get right: a key
    // kept, a key dropped, a key arriving, and the same for a set.
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();

    TSOutput       dict{*registry.tsd(int_meta(), registry.ts(int_meta()))};
    const DateTime t1 = tick(1), t2 = tick(2);
    nb::dict       first, second;
    for (int key = 0; key < 64; ++key) { first[nb::int_{key}] = key; }
    for (int key = 32; key < 96; ++key) { second[nb::int_{key}] = key * 10; }
    {
        auto mutation = dict.view(t1).begin_mutation(t1);
        REQUIRE(from_python(mutation, first));
    }
    {
        auto mutation = dict.view(t2).begin_mutation(t2);
        REQUIRE(from_python(mutation, second));
    }
    nb::object value = value_to_python(dict.view(t2).data_view());
    REQUIRE(nb::len(value) == 64);
    for (int key = 0; key < 32; ++key) { CHECK_FALSE(contains(value, nb::int_{key})); }
    for (int key = 32; key < 96; ++key) { CHECK(nb::cast<std::int64_t>(value[nb::int_{key}]) == key * 10); }
    const nb::object delta   = delta_value_to_python(dict.view(t2).data_view(), t2);
    const nb::object removed = delta["removed"];
    CHECK(nb::len(removed) == 32);

    TSOutput set{*registry.tss(int_meta())};
    nb::set  members, replacement;
    for (int key = 0; key < 64; ++key) { members.add(nb::int_{key}); }
    for (int key = 32; key < 96; ++key) { replacement.add(nb::int_{key}); }
    {
        auto mutation = set.view(t1).begin_mutation(t1);
        REQUIRE(from_python(mutation, members));
    }
    {
        auto mutation = set.view(t2).begin_mutation(t2);
        REQUIRE(from_python(mutation, replacement));
    }
    value = value_to_python(set.view(t2).data_view());
    REQUIRE(nb::len(value) == 64);
    CHECK_FALSE(contains(value, nb::int_{31}));
    CHECK(contains(value, nb::int_{32}));
    CHECK(contains(value, nb::int_{95}));
}

TEST_CASE("python-user-nodes: a restoring TSS import keeps the parent delta and wake in sync")
{
    using namespace hgraph;
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();
    const auto *members = registry.tss(int_meta());
    const auto *bundle = registry.tsb("SetImportProbe", {{"members", members}, {"count", registry.ts(int_meta())}});
    const auto *dict = registry.tsd(int_meta(), members);
    const auto t1 = tick(1), t2 = tick(2);

    struct Subscriber final : Notifiable
    {
        std::vector<DateTime> times;
        void notify(DateTime now) override { times.push_back(now); }
    };

    enum class Order { restore_first, sibling_first, restore_only, fresh };
    const auto check = [&](const TSValueTypeMetaData *schema, bool patch) {
        const bool named = schema == bundle;
        const nb::object key = named ? nb::object(nb::str("members")) : nb::object(nb::int_(0));
        const nb::object sibling = named ? nb::object(nb::str("count")) : nb::object(nb::int_(1));
        nb::set five, one, two;
        five.add(nb::int_(5));
        one.add(nb::int_(1));
        two.add(nb::int_(2));
        nb::dict initial;
        initial[key] = five;
        initial[sibling] = named ? nb::object(nb::int_(1)) : nb::object(one);
        for (auto order : {Order::restore_first, Order::sibling_first, Order::restore_only, Order::fresh})
        {
            CAPTURE(static_cast<int>(order));
            NodeTypeMetaData meta;
            meta.display_name = "set_import";
            meta.output_schema = schema;
            meta.node_kind = NodeKind::PullSource;
            GraphBuilder builder;
            builder.add_node(NodeBuilder::native(std::move(meta)));
            testing::MockRootGraph graph{builder};
            auto node = graph.graph().node_at(0);
            REQUIRE(from_python(node.output(t1).begin_mutation(t1), initial));
            auto out = node.output(t2);
            const auto &data = out.data_view();
            Subscriber subscriber;
            data.subscribe(&subscriber);
            auto unsubscribe = make_scope_exit([&] { data.unsubscribe(&subscriber); });
            const bool changed = order != Order::restore_only;
            {
                detail::DeferredTSDNotificationScope evaluation{node.data(), t2};
                if (order != Order::fresh)
                {
                    auto child = [&] {
                        if (named) { auto fields = data.as_bundle(); return fields.at("members"); }
                        if (schema == dict) { return data.as_dict().at(Value{Int{0}}.view()); }
                        auto list = data.as_list();
                        return list.at(0);
                    }();
                    REQUIRE(child.as_set().begin_mutation(t2).add(Value{Int{8}}.view()));
                    REQUIRE(out.modified());
                }

                nb::dict update;
                if (order == Order::restore_first || order == Order::restore_only) { update[key] = five; }
                if (changed) { update[sibling] = named ? nb::object(nb::int_(2)) : nb::object(two); }
                else if (schema == dict && !patch) { update[sibling] = one; }
                if (order == Order::sibling_first || (order == Order::fresh && schema == dict && !patch))
                {
                    update[key] = five;
                }
                nb::dict source;
                if (patch) { source["modified"] = update; }
                else { source = update; }
                static_cast<void>(from_python(out.begin_mutation(t2), source));
                CHECK(subscriber.times.empty());
                CHECK(out.modified() == changed);
                CHECK(out.last_modified_time() == (changed ? t2 : t1));
            }
            CHECK(subscriber.times == (changed ? std::vector<DateTime>{t2} : std::vector<DateTime>{}));
            const auto delta = delta_value_to_python(data, t2);
            if (!changed) { CHECK(delta.is_none()); continue; }
            REQUIRE_FALSE(delta.is_none());
            const nb::object modified = named ? delta : nb::object(delta["modified"]);
            REQUIRE(nb::len(modified) == 1);
            REQUIRE(contains(modified, sibling));
            if (named) { CHECK(nb::cast<Int>(modified[sibling]) == 2); }
            else
            {
                CHECK(contains(modified[sibling]["added"], nb::int_(2)));
                CHECK(contains(modified[sibling]["removed"], nb::int_(1)));
            }
        }
    };

    SECTION("bundle") { check(bundle, false); }
    SECTION("fixed list") { check(registry.tsl(members, 2), false); }
    SECTION("dynamic list") { check(registry.tsl(members), false); }
    SECTION("dictionary replacement") { check(dict, false); }
    SECTION("dictionary patch") { check(dict, true); }
    CHECK_FALSE(module_loaded("hgraph"));
    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: empty dictionary replacements distinguish first validity from explicit touch")
{
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();
    const auto t1 = tick(1), t2 = tick(2), t3 = tick(3);
    nb::dict empty;
    for (const bool touch : {false, true})
    {
        CAPTURE(touch);
        TSOutput output{*registry.tsd(int_meta(), registry.ts(int_meta()))};
        REQUIRE(from_python(output.view(t1).begin_mutation(t1), empty));
        REQUIRE(output.view(t1).valid());
        CHECK(output.view(t1).data_view().as_dict().key_set().modified(t1));
        CHECK_FALSE(from_python(output.view(t2).begin_mutation(t2), empty));
        CHECK(output.view(t2).last_modified_time() == t1);

        // Restoring the empty dictionary cancels the insertion. Only an
        // explicit touch between the writes should leave an empty tick.
        auto out = output.view(t3);
        auto dict = out.data_view().as_dict();
        dict.begin_mutation(t3).set(Value{Int{0}}.view(), Value{Int{5}}.view());
        REQUIRE(out.modified());
        if (touch) { dict.begin_mutation(t3).touch(); }
        CHECK_FALSE(from_python(out.begin_mutation(t3), empty));
        CHECK(dict.empty());
        CHECK(out.modified() == touch);
        CHECK(out.last_modified_time() == (touch ? t3 : t1));
        CHECK(delta_value_to_python(out.data_view(), t3).is_none() == !touch);
    }
    CHECK_FALSE(module_loaded("hgraph"));
    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: an empty dictionary patch initializes both checkpoint clocks once")
{
    using namespace hgraph;
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.tsd(int_meta(), registry.ts(int_meta()));
    const auto t1 = tick(1), t2 = tick(2);
    TSOutput output{schema};
    auto data = output.data_view();
    auto keys = data.as_dict().key_set();
    struct Subscriber final : Notifiable
    {
        std::vector<DateTime> times;
        void notify(DateTime now) override { times.push_back(now); }
    } parent, membership;
    data.subscribe(&parent);
    keys.subscribe(&membership);
    auto unsubscribe = make_scope_exit([&] {
        keys.unsubscribe(&membership);
        data.unsubscribe(&parent);
    });

    nb::dict patch;
    patch["modified"] = nb::dict{};
    patch["removed"] = nb::list{};
    REQUIRE(from_python(output.view(t1).begin_mutation(t1), patch));
    CHECK(data.modified(t1));
    CHECK(keys.modified(t1));

    SECTION("whole replacement") { CHECK_FALSE(from_python(output.view(t2).begin_mutation(t2), nb::dict{})); }
    SECTION("repeated patch") { CHECK_FALSE(from_python(output.view(t2).begin_mutation(t2), patch)); }
    CHECK(data.last_modified_time() == t1);
    CHECK(keys.last_modified_time() == t1);
    CHECK(parent.times == std::vector<DateTime>{t1});
    CHECK(membership.times == std::vector<DateTime>{t1});
    CHECK(delta_value_to_python(data, t2).is_none());

    TSOutput restored{schema};
    auto restored_data = restored.data_view();
    restore_ts_checkpoint(restored_data, capture_ts_checkpoint(data));
    CHECK(restored_data.as_dict().empty());
    CHECK(restored_data.last_modified_time() == t1);
    CHECK(restored_data.as_dict().key_set().last_modified_time() == t1);
    CHECK_FALSE(module_loaded("hgraph"));
    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: cancelling TSS imports rewind the output")
{
    ensure_interpreter();
    const auto t1 = tick(1), t2 = tick(2), t3 = tick(3);
    nb::set initial;
    initial.add(nb::int_{5});
    nb::dict removal;
    removal["removed"] = nb::make_tuple(8);
    nb::object restore;
    SECTION("whole replacement") { restore = initial; }
    SECTION("named removal") { restore = removal; }

    for (const auto repeat_time : {t3, t2})
    {
        CAPTURE(repeat_time == t3);
        TSOutput set{*TypeRegistry::instance().tss(int_meta())};
        REQUIRE(from_python(set.view(t1).begin_mutation(t1), initial));
        auto out = set.view(t3);
        REQUIRE(out.data_view().as_set().begin_mutation(t3).add(Value{Int{8}}.view()));
        REQUIRE(out.modified());

        // Restore membership, then repeat the import at the current or a
        // stale time. Neither write should leave a pending publication.
        for (const auto time : {t3, repeat_time})
        {
            CHECK_FALSE(from_python(out.begin_mutation(time), restore));
            CHECK_FALSE(out.modified());
            CHECK(out.last_modified_time() == t1);
            CHECK(delta_value_to_python(out.data_view(), t3).is_none());
            CHECK(nb::len(value_to_python(out.data_view())) == 1);
        }

        nb::dict addition;
        addition["added"] = nb::make_tuple(9);
        CHECK(from_python(out.begin_mutation(t3), addition));
        CHECK(out.modified());
        CHECK(contains(delta_value_to_python(out.data_view(), t3)["added"], nb::int_{9}));
    }
    CHECK_FALSE(module_loaded("hgraph"));
    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: an empty TSS import establishes validity once")
{
    ensure_interpreter();
    TSOutput set{*TypeRegistry::instance().tss(int_meta())};
    const auto t1 = tick(1), t2 = tick(2);
    nb::set empty;
    REQUIRE(from_python(set.view(t1).begin_mutation(t1), empty));
    REQUIRE(set.view(t1).valid());
    CHECK_FALSE(from_python(set.view(t2).begin_mutation(t2), empty));
    CHECK(set.view(t2).last_modified_time() == t1);
    CHECK(delta_value_to_python(set.view(t2).data_view(), t2).is_none());
    CHECK_FALSE(module_loaded("hgraph"));
    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: whole-value import scaling", "[.][from-python-scaling]")
{
    // The doubling check CLAUDE.md asks for (guardrail iv): replace n live keys
    // with n others, half of them shared, and print the cost per key. It has to
    // stay flat from n to 8n; searching the listed keys per live key doubled it
    // with every doubling of n.
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();
    const auto run = [&](const char *label, bool keyed) {
        for (const int n : {5'000, 10'000, 20'000, 40'000})
        {
            TSOutput output{keyed ? *registry.tsd(int_meta(), registry.ts(int_meta())) : *registry.tss(int_meta())};
            nb::object first, second;
            if (keyed)
            {
                nb::dict a, b;
                for (int key = 0; key < n; ++key) { a[nb::int_{key}] = key; }
                for (int key = n / 2; key < n + n / 2; ++key) { b[nb::int_{key}] = key; }
                first = std::move(a);
                second = std::move(b);
            }
            else
            {
                nb::set a, b;
                for (int key = 0; key < n; ++key) { a.add(nb::int_{key}); }
                for (int key = n / 2; key < n + n / 2; ++key) { b.add(nb::int_{key}); }
                first = std::move(a);
                second = std::move(b);
            }
            const DateTime t1 = tick(1), t2 = tick(2);
            {
                auto mutation = output.view(t1).begin_mutation(t1);
                REQUIRE(from_python(mutation, first));
            }
            const auto start = std::chrono::steady_clock::now();
            {
                auto mutation = output.view(t2).begin_mutation(t2);
                REQUIRE(from_python(mutation, second));
            }
            const auto micros = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count();
            std::printf("from_python %s n=%6d  %9.1f ms  %7.3f us/key\n", label, n, micros / 1000.0, micros / n);
        }
    };
    run("TSS", false);
    run("TSD", true);
}

TEST_CASE("python-user-nodes: the stdlib enums' conversions stay the module's", "[python_user_nodes][rfc0035]")
{
    ensure_interpreter();

    // Their Python values are the hgraph package's Enum classes, which this
    // process does not have, so the standalone table has no conversion for
    // them and the forwarder says so (RFC 0035, "Unresolved questions").
    // The operators register the enum scalars, as the module does.
    hgraph::stdlib::register_standard_operators();
    const Value policy{hgraph::stdlib::DivideByZero::Nan};
    CHECK_THROWS_WITH(to_python(policy), Catch::Matchers::ContainsSubstring("no Python conversion is registered"));

    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a failed composite conversion leaves the published output unchanged",
          "[python_user_nodes][conversion]")
{
    // hgraph#2043: both atomic write routes convert into the published slot
    // and record the modification afterwards, so a conversion that fails part
    // way must not have written anything.
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();
    for (const auto *value_schema : {registry.tuple({int_meta(), int_meta()}), registry.fixed_list(int_meta(), 2)})
    {
        for (const auto storage : {ValueStorageVariant::Native, ValueStorageVariant::NativeWithPythonCache})
        {
            CAPTURE(value_schema->is_fixed_size(), static_cast<int>(storage));
            TSOutput       output{*registry.ts(value_schema), storage};
            const DateTime t1 = tick(1), t2 = tick(2), t3 = tick(3), t4 = tick(4);
            apply_python_result(output.view(t1), nb::make_tuple(1, 2));

            const auto check_published = [&](DateTime now) {
                const auto view = output.view(now);
                CHECK(view.data_view().last_modified_time() == t1);
                CHECK_FALSE(view.modified());
                // The native payload, then the (possibly retained) Python read.
                const nb::object native = to_python(view.data_view().value());
                CHECK(nb::cast<std::int64_t>(native[0]) == 1);
                CHECK(nb::cast<std::int64_t>(native[1]) == 2);
                const nb::object read = value_to_python(view.data_view());
                CHECK(nb::cast<std::int64_t>(read[0]) == 1);
                CHECK(nb::cast<std::int64_t>(read[1]) == 2);
            };

            // The first field converts and the second does not.
            const nb::tuple bad = nb::make_tuple(3, "four");

            // The result-apply route (the native atomic tier).
            CHECK_THROWS(apply_python_result(output.view(t2), bad));
            check_published(t2);

            // The mutation route (``from_python_impl``).
            CHECK_THROWS([&] {
                auto mutation = output.view(t3).begin_mutation(t3);
                static_cast<void>(from_python(mutation, bad));
            }());
            check_published(t3);

            apply_python_result(output.view(t4), nb::make_tuple(5, 6));
            CHECK(output.view(t4).data_view().last_modified_time() == t4);
            CHECK(nb::cast<std::int64_t>(value_to_python(output.view(t4).data_view())[1]) == 6);
        }
    }

    CHECK_FALSE(module_loaded("_hgraph"));
}

TEST_CASE("python-user-nodes: a failed Python window replacement leaves published TSW contents intact",
          "[python_user_nodes][conversion][hgraph#2094]")
{
    ensure_interpreter();
    auto &registry = TypeRegistry::instance();
    const auto *size_window = registry.tsw(int_meta(), 3, 1);
    const auto *duration_window =
        registry.tsw_duration(int_meta(), hgraph::TimeDelta{10}, hgraph::TimeDelta{1});

    for (const auto *schema : {size_window, duration_window})
    {
        CAPTURE(schema->is_duration_based());
        TSOutput       output{*schema};
        const DateTime t1 = tick(1), t2 = tick(2), t3 = tick(3), t4 = tick(4);
        {
            auto mutation = output.view(t1).begin_mutation(t1);
            REQUIRE(from_python(mutation, nb::make_tuple(1, 2)));
        }

        const auto check_published = [&](DateTime now) {
            const auto view = output.view(now);
            CHECK(view.data_view().last_modified_time() == t1);
            CHECK_FALSE(view.modified());
            const auto window = view.data_view().as_window();
            REQUIRE(window.size() == 2);
            CHECK(window.at(0).checked_as<std::int64_t>() == 1);
            CHECK(window.at(1).checked_as<std::int64_t>() == 2);
            const nb::object read = value_to_python(view.data_view());
            REQUIRE(nb::len(read) == 2);
            CHECK(nb::cast<std::int64_t>(read[0]) == 1);
            CHECK(nb::cast<std::int64_t>(read[1]) == 2);
        };

        // First element converts, second element fails conversion or is None.
        nb::list bad_type;
        bad_type.append(3);
        bad_type.append("four");
        CHECK_THROWS([&] {
            auto mutation = output.view(t2).begin_mutation(t2);
            static_cast<void>(from_python(mutation, bad_type));
        }());
        check_published(t2);

        const nb::tuple bad_none = nb::make_tuple(3, nb::none());
        CHECK_THROWS([&] {
            auto mutation = output.view(t3).begin_mutation(t3);
            static_cast<void>(from_python(mutation, bad_none));
        }());
        check_published(t3);

        // A valid replacement afterwards still succeeds.
        {
            auto mutation = output.view(t4).begin_mutation(t4);
            REQUIRE(from_python(mutation, nb::make_tuple(5, 6, 7)));
        }
        const auto updated = output.view(t4);
        CHECK(updated.data_view().last_modified_time() == t4);
        CHECK(updated.modified());
        const auto window = updated.data_view().as_window();
        REQUIRE(window.size() == 3);
        CHECK(window.at(0).checked_as<std::int64_t>() == 5);
        CHECK(window.at(1).checked_as<std::int64_t>() == 6);
        CHECK(window.at(2).checked_as<std::int64_t>() == 7);

        // Exceeding fixed period after staging (for size windows) also leaves published contents intact.
        if (!schema->is_duration_based())
        {
            const DateTime t5 = tick(5);
            CHECK_THROWS([&] {
                auto mutation = output.view(t5).begin_mutation(t5);
                static_cast<void>(from_python(mutation, nb::make_tuple(8, 9, 10, 11)));
            }());
            const auto after_overflow = output.view(t5);
            CHECK(after_overflow.data_view().last_modified_time() == t4);
            CHECK_FALSE(after_overflow.modified());
            REQUIRE(after_overflow.data_view().as_window().size() == 3);
            CHECK(after_overflow.data_view().as_window().at(0).checked_as<std::int64_t>() == 5);
            CHECK(after_overflow.data_view().as_window().at(2).checked_as<std::int64_t>() == 7);
        }
    }

    // Non-trivial heap-backed element type (Str): element 0 succeeds, element 1 fails.
    const auto *str_size_window = registry.tsw(str_meta(), 3, 1);
    const auto *str_duration_window =
        registry.tsw_duration(str_meta(), hgraph::TimeDelta{10}, hgraph::TimeDelta{1});
    for (const auto *schema : {str_size_window, str_duration_window})
    {
        TSOutput       output{*schema};
        const DateTime t1 = tick(1), t2 = tick(2), t3 = tick(3);
        {
            auto mutation = output.view(t1).begin_mutation(t1);
            REQUIRE(from_python(mutation, nb::make_tuple("alpha-published-long-string", "beta-published-long-string")));
        }
        CHECK_THROWS([&] {
            auto mutation = output.view(t2).begin_mutation(t2);
            static_cast<void>(from_python(mutation, nb::make_tuple("staged-heap-element-zero", 99)));
        }());
        const auto preserved = output.view(t2);
        CHECK(preserved.data_view().last_modified_time() == t1);
        CHECK_FALSE(preserved.modified());
        REQUIRE(preserved.data_view().as_window().size() == 2);
        CHECK(preserved.data_view().as_window().at(0).checked_as<Str>() == "alpha-published-long-string");
        CHECK(preserved.data_view().as_window().at(1).checked_as<Str>() == "beta-published-long-string");

        auto mutation = output.view(t3).begin_mutation(t3);
        REQUIRE(from_python(mutation, nb::make_tuple("gamma-replaced")));
        REQUIRE(output.view(t3).data_view().as_window().size() == 1);
        CHECK(output.view(t3).data_view().as_window().at(0).checked_as<Str>() == "gamma-replaced");
    }

    CHECK_FALSE(module_loaded("_hgraph"));
}

namespace
{
    /** A pooled polymorphic CompoundScalar family with Python classes: the
        declared ``Event`` is realized as a pooled union under graph storage,
        so its graph-local binding is not the owning one. */
    struct PooledEventFamily
    {
        decltype(scoped_bundle_registrations()) registrations{scoped_bundle_registrations()};
        const hgraph::ValueTypeMetaData *event{nullptr};
        const hgraph::ValueTypeMetaData *heartbeat{nullptr};
        const hgraph::ValueTypeMetaData *created{nullptr};
        nb::object                       heartbeat_class;
        nb::object                       created_class;
    };

    void register_class(const hgraph::ValueTypeMetaData *schema, const nb::object &type,
                        const std::vector<const char *> &names)
    {
        auto &info = hgraph::python_bridge::bundle_class_info_registry()[schema];
        info.type  = type;
        info.field_names.clear();
        for (const char *name : names) { info.field_names.push_back(nb::str{name}); }
        info.field_overrides.assign(names.size(), nb::object{});
        info.constructor_fields.assign(names.size(), true);
        info.defaulted_constructor_fields.assign(names.size(), false);
        info.requires_constructor = true;
    }

    PooledEventFamily pooled_event_family()
    {
        auto       &registry = TypeRegistry::instance();
        const auto *text     = str_meta();
        PooledEventFamily family;
        family.event     = registry.bundle("tests.python_user_nodes_pooled", "Event", {{"event_id", text}}, {}, true);
        family.heartbeat = registry.bundle("tests.python_user_nodes_pooled", "Heartbeat", {{"event_id", text}},
                                           {family.event});
        const std::vector<const char *> created_names{"event_id", "payload", "a", "b", "c", "d"};
        family.created = registry.bundle(
            "tests.python_user_nodes_pooled", "Created",
            {{"event_id", text}, {"payload", text}, {"a", text}, {"b", text}, {"c", text}, {"d", text}},
            {family.event});

        const nb::object make = nb::module_::import_("dataclasses").attr("make_dataclass");
        const auto       build = [&](const char *name, const std::vector<const char *> &names) {
            nb::list fields;
            for (const char *field : names)
            {
                fields.append(nb::make_tuple(field, nb::module_::import_("builtins").attr("str")));
            }
            nb::dict options;
            options["frozen"] = true;
            return nb::borrow<nb::object>(make(name, fields, **options));
        };
        family.heartbeat_class = build("PooledHeartbeat", {"event_id"});
        family.created_class   = build("PooledCreated", created_names);
        register_class(family.heartbeat, family.heartbeat_class, {"event_id"});
        register_class(family.created, family.created_class, created_names);
        return family;
    }

    nb::object heartbeat_object(const PooledEventFamily &family, const char *id)
    {
        return family.heartbeat_class(id);
    }

    nb::object created_object(const PooledEventFamily &family, const char *id)
    {
        return family.created_class(id, "payload", "a", "b", "c", "d");
    }
}  // namespace

TEST_CASE("python-user-nodes: a typed-null import converts through the allocated destination's binding",
          "[python_user_nodes][conversion]")
{
    // hgraph#2042: ``Value{binding}`` allocates the *owning* representation,
    // which is not a pooled graph-local binding's. Importing into a typed-null
    // Value of the graph binding must convert through the allocated storage.
    ensure_interpreter();
    const auto family      = pooled_event_family();
    const auto realization = hgraph::TypeRealizationSnapshot::capture(
        TypeRegistry::instance(), hgraph::TypeRealizationOptions{
                                      .polymorphic_compound_storage =
                                          hgraph::PolymorphicCompoundStoragePolicy::Pooled});
    hgraph::TypeRealizationScope        realization_scope{realization.get()};
    const hgraph::GraphValueRealizationScope graph_storage;
    REQUIRE(realization->inspect(family.event).representation == hgraph::GraphValueRepresentation::PooledUnion);

    const auto graph_binding = realization->graph_type_for(family.event);
    REQUIRE(graph_binding);
    REQUIRE(hgraph::value_owning_type(graph_binding) != graph_binding);

    for (const auto &source : {heartbeat_object(family, "h"), created_object(family, "c")})
    {
        Value value = Value::typed_null(graph_binding);
        REQUIRE_FALSE(value.has_value());
        from_python(value, source);
        REQUIRE(value.has_value());
        const nb::object read = to_python(value);
        CHECK(read.type().is(source.type()));
        CHECK(read.equal(source));
    }

    // None keeps resetting the typed-null Value.
    Value value = Value::typed_null(graph_binding);
    from_python(value, heartbeat_object(family, "h"));
    from_python(value, nb::none());
    CHECK_FALSE(value.has_value());
}

TEST_CASE("python-user-nodes: a keyed TSD update with pooled keys lands on the keys it names",
          "[python_user_nodes][conversion]")
{
    // hgraph#2042: the keyed importer converted each key into an owning
    // scratch Value through the pooled graph binding.
    ensure_interpreter();
    const auto family      = pooled_event_family();
    const auto realization = hgraph::TypeRealizationSnapshot::capture(
        TypeRegistry::instance(), hgraph::TypeRealizationOptions{
                                      .polymorphic_compound_storage =
                                          hgraph::PolymorphicCompoundStoragePolicy::Pooled});
    hgraph::TypeRealizationScope        realization_scope{realization.get()};
    const hgraph::GraphValueRealizationScope graph_storage;

    auto &registry = TypeRegistry::instance();
    TSOutput output{*registry.tsd(family.event, registry.ts(int_meta()))};

    const nb::object heartbeat = heartbeat_object(family, "h");
    const nb::object created   = created_object(family, "c");

    nb::dict first;
    first[heartbeat] = 1;
    first[created]   = 2;
    const DateTime t1 = tick(1);
    apply_python_result(output.view(t1), first);

    nb::object value = value_to_python(output.view(t1).data_view());
    REQUIRE(nb::isinstance<nb::dict>(value));
    CHECK(nb::len(value) == 2);
    CHECK(nb::cast<std::int64_t>(value[heartbeat]) == 1);
    CHECK(nb::cast<std::int64_t>(value[created]) == 2);

    // A sparse update to an existing key and a new value for the other.
    nb::dict second;
    second[heartbeat] = 5;
    const DateTime t2 = tick(2);
    apply_python_result(output.view(t2), second);
    value = value_to_python(output.view(t2).data_view());
    CHECK(nb::len(value) == 2);
    CHECK(nb::cast<std::int64_t>(value[heartbeat]) == 5);
    CHECK(nb::cast<std::int64_t>(value[created]) == 2);
}

TEST_CASE("python-user-nodes: a composite or fixed list with pooled polymorphic children stages in its own layout",
          "[python_user_nodes][conversion]")
{
    // hgraph#2042: the staged copy of a multi-child import was allocated as
    // ``Value{binding}``, the owning representation, while the fill used the
    // graph realization's offsets and child bindings and the commit moved it
    // through the graph plan. The atomic import of a tuple, a bundle or a fixed
    // list holding a pooled polymorphic child therefore wrote one layout and
    // read another.
    ensure_interpreter();
    const auto family      = pooled_event_family();
    const auto realization = hgraph::TypeRealizationSnapshot::capture(
        TypeRegistry::instance(), hgraph::TypeRealizationOptions{
                                      .polymorphic_compound_storage =
                                          hgraph::PolymorphicCompoundStoragePolicy::Pooled});
    hgraph::TypeRealizationScope             realization_scope{realization.get()};
    const hgraph::GraphValueRealizationScope graph_storage;

    auto &registry = TypeRegistry::instance();
    const auto *tuple_schema  = registry.tuple({family.event, int_meta()});
    const auto *bundle_schema = registry.bundle("PooledEventEnvelope", {{"item", family.event}, {"count", int_meta()}});
    const auto *list_schema   = registry.fixed_list(family.event, 2);

    // The realization must differ from the owning one, or the case proves nothing.
    for (const auto *schema : {tuple_schema, bundle_schema, list_schema})
    {
        const auto graph = realization->graph_type_for(schema);
        REQUIRE(graph);
        REQUIRE(hgraph::value_owning_type(graph) != graph);
    }

    const nb::object heartbeat = heartbeat_object(family, "h");
    const nb::object created   = created_object(family, "c");

    const auto check_event = [](const nb::object &read, const nb::object &expected) {
        CHECK(read.type().is(expected.type()));
        CHECK(read.equal(expected));
    };

    SECTION("tuple")
    {
        TSOutput output{*registry.ts(tuple_schema)};
        const DateTime t1 = tick(1), t2 = tick(2);
        apply_python_result(output.view(t1), nb::make_tuple(created, 7));
        nb::object read = value_to_python(output.view(t1).data_view());
        check_event(read[0], created);
        CHECK(nb::cast<std::int64_t>(read[1]) == 7);
        apply_python_result(output.view(t2), nb::make_tuple(heartbeat, 8));
        read = value_to_python(output.view(t2).data_view());
        check_event(read[0], heartbeat);
        CHECK(nb::cast<std::int64_t>(read[1]) == 8);
    }

    SECTION("bundle")
    {
        TSOutput output{*registry.ts(bundle_schema)};
        const DateTime t1 = tick(1);
        nb::dict       source;
        source["item"]  = created;
        source["count"] = 3;
        apply_python_result(output.view(t1), source);
        const nb::object read = value_to_python(output.view(t1).data_view());
        check_event(read["item"], created);
        CHECK(nb::cast<std::int64_t>(read["count"]) == 3);
    }

    SECTION("fixed list")
    {
        TSOutput output{*registry.ts(list_schema)};
        const DateTime t1 = tick(1), t2 = tick(2);
        apply_python_result(output.view(t1), nb::make_tuple(created, heartbeat));
        nb::object read = value_to_python(output.view(t1).data_view());
        check_event(read[0], created);
        check_event(read[1], heartbeat);
        // A failed conversion leaves the published value untouched.
        CHECK_THROWS(apply_python_result(output.view(t2), nb::make_tuple(heartbeat, 5)));
        read = value_to_python(output.view(t2).data_view());
        check_event(read[0], created);
        check_event(read[1], heartbeat);
    }
}

TEST_CASE("python-user-nodes: null conversion slot results preserve pending Python exceptions",
          "[python_user_nodes][conversion]")
{
    // hgraph#2045: a conversion slot returning null while CPython has set an
    // exception must propagate that exception as nb::python_error; only a null
    // result with no pending exception raises std::logic_error.
    ensure_interpreter();
    using hgraph::PyNewRef;
    using hgraph::ValueOps;
    using hgraph::python_bridge::take;

    SECTION("take propagates a pending Python exception on null")
    {
        PyErr_SetString(PyExc_ValueError, "conversion slot failed");
        bool caught_python_error = false;
        try
        {
            static_cast<void>(take(PyNewRef{nullptr}));
        }
        catch (const nb::python_error &error)
        {
            caught_python_error = true;
            CHECK(error.matches(PyExc_ValueError));
            CHECK_THAT(error.what(), Catch::Matchers::ContainsSubstring("conversion slot failed"));
        }
        CHECK(caught_python_error);
        CHECK(PyErr_Occurred() == nullptr);
    }

    SECTION("to_python propagates a pending Python exception from a ValueOps slot")
    {
        ValueOps ops{};
        ops.to_python_impl = [](const void *, const void *) -> PyNewRef {
            PyErr_SetString(PyExc_KeyError, "value slot failed");
            return PyNewRef{nullptr};
        };

        bool caught_python_error = false;
        try
        {
            static_cast<void>(to_python(ops, nullptr));
        }
        catch (const nb::python_error &error)
        {
            caught_python_error = true;
            CHECK(error.matches(PyExc_KeyError));
            CHECK_THAT(error.what(), Catch::Matchers::ContainsSubstring("value slot failed"));
        }
        CHECK(caught_python_error);
        CHECK(PyErr_Occurred() == nullptr);
    }

    SECTION("take raises std::logic_error when null has no pending Python exception")
    {
        REQUIRE(PyErr_Occurred() == nullptr);
        CHECK_THROWS_AS(take(PyNewRef{nullptr}), std::logic_error);
        CHECK_THROWS_WITH(take(PyNewRef{nullptr}),
                          Catch::Matchers::ContainsSubstring("a Python conversion slot returned no object and no error"));
        CHECK(PyErr_Occurred() == nullptr);
    }

    SECTION("to_python raises std::logic_error when a ValueOps slot returns null without an exception")
    {
        ValueOps ops{};
        ops.to_python_impl = [](const void *, const void *) -> PyNewRef { return PyNewRef{nullptr}; };

        REQUIRE(PyErr_Occurred() == nullptr);
        CHECK_THROWS_AS(to_python(ops, nullptr), std::logic_error);
        CHECK_THROWS_WITH(to_python(ops, nullptr),
                          Catch::Matchers::ContainsSubstring("a Python conversion slot returned no object and no error"));
        CHECK(PyErr_Occurred() == nullptr);
    }

    CHECK_FALSE(module_loaded("_hgraph"));
}
