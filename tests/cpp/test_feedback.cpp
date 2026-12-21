#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/value/compact_container_ops.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>

#include <sstream>

namespace polymorphic_feedback_repro
{
    struct Event
    {
    };
}

namespace hgraph
{
    template <>
    struct scalar_descriptor<polymorphic_feedback_repro::Event>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.feedback", "Event", {{"event_id", registry.value_type("str")}}, {}, true);
        }
    };
}

namespace hgraph::testing
{
    template <>
    struct ts_harness<TS<polymorphic_feedback_repro::Event>>
        : bundle_ts_harness<TS<polymorphic_feedback_repro::Event>>
    {
    };
}

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using PolymorphicEvent = polymorphic_feedback_repro::Event;

    struct PolymorphicFeedbackSchemas
    {
        const ValueTypeMetaData *event{nullptr};
        const ValueTypeMetaData *heartbeat_event{nullptr};
        const ValueTypeMetaData *create_event{nullptr};
    };

    [[nodiscard]] PolymorphicFeedbackSchemas polymorphic_feedback_schemas()
    {
        auto       &registry = TypeRegistry::instance();
        const auto *text = registry.value_type("str");
        const auto *event = scalar_descriptor<PolymorphicEvent>::value_meta();
        const auto *heartbeat_event = registry.bundle(
            "tests.feedback", "HeartbeatEvent", {{"event_id", text}}, {event});
        const auto *order_event = registry.bundle(
            "tests.feedback", "OrderEvent",
            {{"event_id", text}, {"order_id", text}}, {event}, true);
        const auto *create_event = registry.bundle(
            "tests.feedback", "CreateEvent",
            {{"event_id", text}, {"order_id", text}, {"payload", text},
             {"details_a", text}, {"details_b", text},
             {"details_c", text}, {"details_d", text}},
            {order_event});
        return PolymorphicFeedbackSchemas{
            .event = event,
            .heartbeat_event = heartbeat_event,
            .create_event = create_event,
        };
    }

    [[nodiscard]] Value realize_polymorphic_event(
        const TypeRealizationSnapshot &realization,
        const ValueTypeMetaData        *event,
        const Value                    &concrete)
    {
        const auto event_binding = realization.type_for(event);
        Value      event_value{event_binding};
        event_binding.ops_ref().copy_assign_from(
            event_binding, event_value.begin_mutation().mutable_data(),
            concrete.binding(), concrete.view().data());
        return event_value;
    }

    [[nodiscard]] Value heartbeat_event_value(
        const TypeRealizationSnapshot    &realization,
        const PolymorphicFeedbackSchemas &schemas)
    {
        BundleBuilder heartbeat{
            ValuePlanFactory::instance().type_for(schemas.heartbeat_event)};
        heartbeat.set("event_id", Value{Str{"heartbeat"}});
        const Value concrete = heartbeat.build();
        return realize_polymorphic_event(realization, schemas.event, concrete);
    }

    [[nodiscard]] Value create_event_value(
        const TypeRealizationSnapshot    &realization,
        const PolymorphicFeedbackSchemas &schemas)
    {
        BundleBuilder create{
            ValuePlanFactory::instance().type_for(schemas.create_event)};
        create.set("event_id", Value{Str{"event"}});
        create.set("order_id", Value{Str{"order"}});
        create.set("payload", Value{Str{"created"}});
        create.set("details_a", Value{Str{"a"}});
        create.set("details_b", Value{Str{"b"}});
        create.set("details_c", Value{Str{"c"}});
        create.set("details_d", Value{Str{"d"}});
        const Value concrete = create.build();
        return realize_polymorphic_event(realization, schemas.event, concrete);
    }

    void check_polymorphic_event(
        const Value &actual, const ValueTypeMetaData *expected_schema,
        std::initializer_list<std::pair<std::string_view, std::string_view>> expected_fields)
    {
        const auto concrete = actual.view().concrete();
        CHECK(concrete.schema() == expected_schema);
        const auto bundle = concrete.as_bundle();
        for (const auto &[name, expected] : expected_fields)
        {
            CAPTURE(name);
            CHECK(bundle.field(name).checked_as<Str>() == Str{expected});
        }
    }

    [[nodiscard]] Value immutable_int_tuple()
    {
        const auto *meta = scalar_descriptor<HomogeneousTuple<Int>>::value_meta();
        const auto binding =
            ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
        ListBuilder builder{binding};
        builder.push_back(Int{1});
        builder.push_back(Int{2});
        ListStorage storage = builder.build_storage();
        return Value{compact_list_type(binding, *meta), &storage};
    }

    struct AddInts
    {
        static constexpr auto name = "feedback_add_ints";

        static void eval(In<"lhs", TS<Int>> lhs,
                         In<"rhs", TS<Int>> rhs,
                         Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    struct IndependentFeedbackGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> left, Port<TS<Int>> right)
        {
            auto left_feedback  = stdlib::feedback<TS<Int>>(w, Int{0});
            auto right_feedback = stdlib::feedback<TS<Int>>(w, Int{0});

            left_feedback(left);
            right_feedback(right);

            return wire<AddInts>(w, left_feedback(), right_feedback());
        }
    };

    struct NoDefaultFeedbackGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            auto feedback = stdlib::feedback<TS<Int>>(w);
            feedback(value);
            return feedback();
        }
    };

    struct PolymorphicFeedbackGraph
    {
        static Port<TS<PolymorphicEvent>> compose(
            Wiring &w, Port<TS<PolymorphicEvent>> value)
        {
            auto feedback = stdlib::feedback<TS<PolymorphicEvent>>(w);
            feedback(value);
            return feedback();
        }
    };

    struct PolymorphicDefaultFeedbackGraph
    {
        static Port<TS<PolymorphicEvent>> compose(
            Wiring &w, Port<TS<PolymorphicEvent>> value,
            Scalar<"initial_delta", Value> initial_delta)
        {
            auto feedback = stdlib::feedback<TS<PolymorphicEvent>>(
                w, initial_delta.value().clone());
            feedback(value);
            return feedback();
        }
    };

    struct ImmutableDefaultFeedbackGraph
    {
        static Port<TS<HomogeneousTuple<Int>>> compose(Wiring &w)
        {
            auto feedback = stdlib::feedback<TS<HomogeneousTuple<Int>>>(
                w, immutable_int_tuple());
            return feedback();
        }
    };

    struct FibStep
    {
        static constexpr auto name = "feedback_fib_step";

        static void start(State<Int> remaining) { remaining.set(Int{0}); }

        static void eval(In<"count", TS<Int>> count,
                         In<"a", TS<Int>> a,
                         In<"b", TS<Int>> b,
                         State<Int> remaining,
                         Out<TS<Int>> out)
        {
            Int steps_left = remaining.get();
            if (count.modified()) { steps_left = count.value(); }

            out.set(a.value() + b.value());

            if (steps_left > Int{0}) { --steps_left; }
            remaining.set(steps_left);
            if (steps_left == Int{0})
            {
                a.make_passive();
                b.make_passive();
            }
        }
    };

    struct FeedbackFibonacciGraph
    {
        static Port<TS<Int>> compose(Wiring &w)
        {
            auto a = stdlib::feedback<TS<Int>>(w, Int{0});
            auto b = stdlib::feedback<TS<Int>>(w, Int{1});

            auto count = wire<stdlib::const_, TS<Int>>(w, Int{5});
            auto c = wire<FibStep>(w, count, a(), b());
            a(b());
            b(c);
            return c;
        }
    };
}  // namespace

TEST_CASE("stdlib feedback creates independent source nodes for identical schemas")
{
    CHECK_OUTPUT(hgraph::testing::eval_node<IndependentFeedbackGraph>(
                     hgraph::testing::values<hgraph::Int>(7),
                     hgraph::testing::values<hgraph::Int>(11)),
                 hgraph::testing::values<hgraph::Int>(0, 18));
}

TEST_CASE("stdlib feedback without a default is initially silent")
{
    CHECK_OUTPUT(hgraph::testing::eval_node<NoDefaultFeedbackGraph>(
                     hgraph::testing::values<hgraph::Int>(7, 11)),
                 hgraph::testing::values<hgraph::Int>(hgraph::testing::none, 7, 11));
}

TEST_CASE("stdlib feedback preserves concrete Bundle alternatives")
{
    const auto schemas = polymorphic_feedback_schemas();
    const auto realization = hgraph::TypeRealizationSnapshot::capture(
        hgraph::TypeRegistry::instance());
    hgraph::TypeRealizationScope realization_scope{realization.get()};
    const hgraph::Value heartbeat = heartbeat_event_value(*realization, schemas);
    const hgraph::Value created = create_event_value(*realization, schemas);

    const auto actual = hgraph::testing::eval_node<PolymorphicFeedbackGraph>(
        hgraph::testing::values<hgraph::Value>(heartbeat, created));

    REQUIRE(actual.size() == 3);
    CHECK_FALSE(actual.front().has_value());
    REQUIRE(actual[1].has_value());
    check_polymorphic_event(
        *actual[1], schemas.heartbeat_event, {{"event_id", "heartbeat"}});
    REQUIRE(actual[2].has_value());
    check_polymorphic_event(
        *actual[2], schemas.create_event,
        {{"event_id", "event"}, {"order_id", "order"},
         {"payload", "created"}, {"details_a", "a"},
         {"details_b", "b"}, {"details_c", "c"}, {"details_d", "d"}});
}

TEST_CASE("stdlib feedback preserves concrete Bundle alternatives after its default")
{
    const auto schemas = polymorphic_feedback_schemas();
    const auto realization = hgraph::TypeRealizationSnapshot::capture(
        hgraph::TypeRegistry::instance());
    hgraph::TypeRealizationScope realization_scope{realization.get()};
    const hgraph::Value heartbeat = heartbeat_event_value(*realization, schemas);
    const hgraph::Value created = create_event_value(*realization, schemas);

    const auto actual = hgraph::testing::eval_node<PolymorphicDefaultFeedbackGraph>(
        hgraph::testing::values<hgraph::Value>(heartbeat, created), created);

    REQUIRE(actual.size() == 3);
    REQUIRE(actual[0].has_value());
    check_polymorphic_event(
        *actual[0], schemas.create_event,
        {{"event_id", "event"}, {"order_id", "order"},
         {"payload", "created"}, {"details_a", "a"},
         {"details_b", "b"}, {"details_c", "c"}, {"details_d", "d"}});
    REQUIRE(actual[1].has_value());
    check_polymorphic_event(
        *actual[1], schemas.heartbeat_event, {{"event_id", "heartbeat"}});
    REQUIRE(actual[2].has_value());
    check_polymorphic_event(
        *actual[2], schemas.create_event,
        {{"event_id", "event"}, {"order_id", "order"},
         {"payload", "created"}, {"details_a", "a"},
         {"details_b", "b"}, {"details_c", "c"}, {"details_d", "d"}});
}

TEST_CASE("stdlib feedback preserves concrete Bundle alternatives in pooled graph storage")
{
    auto &registry = hgraph::TypeRegistry::instance();
    const auto schemas = polymorphic_feedback_schemas();

    const hgraph::TypeRealizationOptions options{
        .polymorphic_compound_storage =
            hgraph::PolymorphicCompoundStoragePolicy::Pooled,
    };
    const auto realization =
        hgraph::TypeRealizationSnapshot::capture(registry, options);
    static_cast<void>(realization->graph_type_for(schemas.event));
    const auto inspection = realization->inspect(schemas.event);
    INFO("feedback pooled realization size range " << inspection.minimum_leaf_size
                                                     << ".." << inspection.maximum_leaf_size);
    REQUIRE(inspection.representation ==
            hgraph::GraphValueRepresentation::PooledUnion);

    hgraph::GlobalState graph_state;
    hgraph::set_pooled_compound_scalar_storage(graph_state.view());
    hgraph::GlobalContext graph_context{graph_state};
    hgraph::TypeRealizationScope realization_scope{realization.get()};
    const hgraph::Value heartbeat = heartbeat_event_value(*realization, schemas);
    const hgraph::Value created = create_event_value(*realization, schemas);

    const auto delayed = hgraph::testing::eval_node<PolymorphicFeedbackGraph>(
        hgraph::testing::values<hgraph::Value>(heartbeat, created));
    REQUIRE(delayed.size() == 3);
    CHECK_FALSE(delayed.front().has_value());
    REQUIRE(delayed[1].has_value());
    check_polymorphic_event(
        *delayed[1], schemas.heartbeat_event, {{"event_id", "heartbeat"}});
    REQUIRE(delayed[2].has_value());
    check_polymorphic_event(
        *delayed[2], schemas.create_event,
        {{"event_id", "event"}, {"order_id", "order"},
         {"payload", "created"}, {"details_a", "a"},
         {"details_b", "b"}, {"details_c", "c"}, {"details_d", "d"}});

    const auto from_default =
        hgraph::testing::eval_node<PolymorphicDefaultFeedbackGraph>(
            hgraph::testing::values<hgraph::Value>(heartbeat, created), created);
    REQUIRE(from_default.size() == 3);
    REQUIRE(from_default[0].has_value());
    check_polymorphic_event(
        *from_default[0], schemas.create_event,
        {{"event_id", "event"}, {"order_id", "order"},
         {"payload", "created"}, {"details_a", "a"},
         {"details_b", "b"}, {"details_c", "c"}, {"details_d", "d"}});
    REQUIRE(from_default[1].has_value());
    check_polymorphic_event(
        *from_default[1], schemas.heartbeat_event, {{"event_id", "heartbeat"}});
    REQUIRE(from_default[2].has_value());
    check_polymorphic_event(
        *from_default[2], schemas.create_event,
        {{"event_id", "event"}, {"order_id", "order"},
         {"payload", "created"}, {"details_a", "a"},
         {"details_b", "b"}, {"details_c", "c"}, {"details_d", "d"}});
}

TEST_CASE("stdlib feedback accepts an immutable compact initial value")
{
    CHECK_OUTPUT(hgraph::testing::eval_node<ImmutableDefaultFeedbackGraph>(),
                 hgraph::testing::values<hgraph::Value>(
                     immutable_int_tuple()));
}

TEST_CASE("stdlib feedback supports canonical Fibonacci-style wiring")
{
    hgraph::stdlib::register_standard_operators();

    CHECK_OUTPUT(hgraph::testing::eval_node<FeedbackFibonacciGraph>(),
                 hgraph::testing::values<hgraph::Int>(1, 2, 3, 5, 8));
}

namespace
{
    struct PassiveFeedbackAccumulator
    {
        [[maybe_unused]] static constexpr auto name = "passive_feedback_accumulator";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            auto fb    = stdlib::feedback<TS<Int>>(w, Int{0});
            auto total = wire<stdlib::add_>(w, ts, passive(fb())).as<TS<Int>>();
            fb(total);
            return total;
        }
    };
}  // namespace

TEST_CASE("feedback: passive consumption lets the loop quiesce naturally")
{
    stdlib::register_standard_operators();
    // No end-time bound: the adder only fires on live ticks because the
    // feedback read is passive, so the simulation ends when the inputs do.
    CHECK_OUTPUT(hgraph::testing::eval_node<PassiveFeedbackAccumulator>(
                     hgraph::testing::values<Int>(1, 2, 3)),
                 hgraph::testing::values<Int>(1, 3, 6));
}

namespace
{
    using CountWindow = TSW<Int, 2, 1>;
    using DurationWindow = TSWDuration<Int, 2, 0>;
    template <typename Window> using WindowDict = TSD<Int, Window>;
    constexpr Int window_key = 1;

    template <typename Window>
    struct AppendWindowSample
    {
        static void eval(In<"sample", TS<Int>> sample, Out<Window> out)
        {
            out.push(sample.value());
        }
    };

    template <typename Window>
    struct AppendKeyedWindowSample
    {
        static void eval(In<"sample", TS<Int>> sample, Out<WindowDict<Window>> out)
        {
            out[window_key].push(sample.value());
        }
    };

    Str window_contents(const TSWInputView &window)
    {
        std::ostringstream text;
        text << '[';
        for (std::size_t i = 0; i < window.size(); ++i)
        {
            if (i != 0) { text << ", "; }
            text << window.at(i).checked_as<Int>();
        }
        text << ']';
        if (window.has_removed_value()) { text << " removed " << window.removed_value().checked_as<Int>(); }
        return text.str();
    }

    template <typename Window>
    struct ReadWindow
    {
        static void eval(In<"window", Window, InputValidity::Unchecked> window, Out<TS<Str>> out)
        {
            REQUIRE(window.modified());
            out.set(window_contents(window));
        }
    };

    template <typename Window, bool CheckReadiness = false>
    struct ReadKeyedWindow
    {
        static void eval(In<"dict", WindowDict<Window>> dict, Out<TS<Str>> out)
        {
            REQUIRE(dict.modified());
            REQUIRE(dict.contains(window_key));
            auto window = dict[window_key];
            const auto delta = dict.base().delta_value().as_bundle();
            CHECK(delta.at("removed").as_set().size() == 0);
            const auto modified = delta.at("modified").as_map();
            CHECK(window.modified());
            CHECK(window.base().delta_value().has_value() == (modified.size() == 1));
            auto contents = window_contents(window) + " keys " + std::to_string(modified.size());
            if constexpr (CheckReadiness)
            {
                contents += window.all_valid() ? " ready" : " warming";
            }
            out.set(std::move(contents));
        }
    };

    template <typename Window, bool Keyed = false>
    struct WindowFeedbackGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> samples)
        {
            if constexpr (Keyed)
            {
                auto near = wire<AppendKeyedWindowSample<Window>>(w, samples);
                return wire<ReadKeyedWindow<Window>>(w, stdlib::feedback(near)());
            }
            else
            {
                auto near = wire<AppendWindowSample<Window>>(w, samples);
                return wire<ReadWindow<Window>>(w, stdlib::feedback(near)());
            }
        }
    };

    bool named_node(const NodeView &node, std::string_view expected)
    {
        const auto *schema = node.schema();
        return schema != nullptr && schema->display_name != nullptr && schema->display_name == expected;
    }

    struct ObserveFeedbackCycles : LifecycleObserver
    {
        std::vector<DateTime> cycles;
        std::vector<DateTime> deliveries;
        std::optional<DateTime> inspect_retired_expiry;

        void on_before_graph_evaluation(const GraphView &graph) override
        {
            cycles.push_back(graph.evaluation_time());
        }

        void on_before_node_evaluation(const NodeView &node) override
        {
            if (named_node(node, "feedback_source"))
            {
                deliveries.push_back(node.evaluation_clock().evaluation_time());
            }
        }

        void on_before_stop_graph(const GraphView &graph) override
        {
            if (!inspect_retired_expiry) { return; }
            for (std::size_t i = 0; i < graph.node_count(); ++i)
            {
                const auto node = graph.node_at(i);
                if (!named_node(node, "feedback_source")) { continue; }
                const auto output = node.output(*inspect_retired_expiry);
                CHECK(output.delta_value().as_bundle().at("modified").as_map().size() == 0);
            }
        }
    };

    template <typename Window>
    struct JoinHeldWindow
    {
        static void eval(In<"join", SIGNAL>,
                         In<"window", Window, InputActivity::Passive> window,
                         Out<WindowDict<REF<Window>>> out)
        {
            out[window_key].set(window.base().reference());
        }
    };

    template <typename Window, bool CheckReadiness = false>
    struct LateKeyFeedbackGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> samples, Port<SIGNAL> join)
        {
            auto held = wire<AppendWindowSample<Window>>(w, samples);
            auto refs = wire<JoinHeldWindow<Window>>(w, join, held);
            auto near = Port<WindowDict<Window>>{w, refs.erased()};
            return wire<ReadKeyedWindow<Window, CheckReadiness>>(w, stdlib::feedback(near)());
        }
    };

    struct ObserveLateWindowJoin : LifecycleObserver
    {
        std::optional<bool> sampled_rebind;

        void on_before_node_evaluation(const NodeView &node) override
        {
            const auto now = node.evaluation_clock().evaluation_time();
            if (now != MIN_ST + 2 * MIN_TD || !named_node(node, "feedback_sink"))
            {
                return;
            }
            auto input = node.input(now);
            auto bundle = input.as_bundle();
            auto source = bundle[0];
            auto dict = source.as_dict();
            sampled_rebind = dict.at(Value{window_key}.view()).delta_is_sampled_rebind();
        }
    };

    struct ProjectedWindowDeltaGraph
    {
        using Window = TSWDuration<Int, 3, 0>;
        using AdaptedSource = TSD<Owned<Int>, Window>;

        static void write(TSWDataMutationView window, Int sample)
        {
            if (sample < 0) { window.clear(); }
            else { window.push(Value{sample}.view()); }
        }

        struct WriteReferenced
        {
            static void eval(In<"sample", TS<Int>> sample, Out<Window> out)
            {
                write(out.begin_mutation(out.evaluation_time()), sample.value());
            }
        };

        struct WriteAdapted
        {
            static void eval(In<"sample", TS<Int>> sample, Out<AdaptedSource> out)
            {
                const Value key{window_key};
                auto edit = out.begin_mutation(out.evaluation_time());
                const Value owned_key{edit.layout().key_binding, key.view()};
                auto child = edit.at(owned_key.view());
                write(child.as_window().begin_mutation(out.evaluation_time()), sample.value());
            }
        };

        struct Read
        {
            static void eval(In<"dict", WindowDict<Window>> dict,
                             In<"probe", SIGNAL, InputValidity::Unchecked> probe, Out<TS<Str>> out)
            {
                const Value key{window_key};
                const auto window = dict[window_key];
                const auto now = dict.evaluation_time();
                REQUIRE(dict.contains(window_key));
                if (probe.modified())
                {
                    // The previous tick's expiry payload has been retired.
                    const auto &data = dict.base().data_view();
                    const auto delta = data.delta_value(now - MIN_TD).as_bundle();
                    const auto modified = delta.at("modified").as_map();
                    CHECK(modified.empty());
                    CHECK_FALSE(modified.contains(key.view()));
                    CHECK(modified.begin() == modified.end());
                    CHECK(modified.key_set().size() == 0);
                    return;
                }

                REQUIRE(dict.modified());
                REQUIRE(window.modified());
                const auto delta = dict.base().delta_value().as_bundle();
                const auto modified = delta.at("modified").as_map();
                const bool cleared = window.data_view().cleared(now);
                const bool published = window.base().delta_value().has_value() || cleared;
                CAPTURE(now, published);
                CHECK(delta.at("removed").as_set().size() == 0);
                CHECK(modified.size() == static_cast<std::size_t>(published));
                CHECK(modified.contains(key.view()) == published);
                CHECK(modified.key_set().size() == modified.size());
                CHECK(modified.key_set().contains(key.view()) == published);
                CHECK((modified.keys().begin() != modified.keys().end()) == published);
                CHECK((modified.begin() != modified.end()) == published);
                if (published) { CHECK(modified.at(key.view()).has_value()); }
                else { CHECK_THROWS_AS(modified.at(key.view()), std::out_of_range); }
                if (window.has_removed_value() || cleared)
                {
                    const Value captured = capture_delta(dict.base());
                    const auto changed = captured.as_bundle().at("modified").as_map();
                    REQUIRE(changed.contains(key.view()));
                    CHECK(changed.at(key.view()).as_bundle().at("cleared").checked_as<bool>() == cleared);
                }
                out.set(window_contents(window) + " keys " + std::to_string(modified.size()));
            }
        };

        template <bool AdaptKey>
        struct Graph
        {
            static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> samples, Port<SIGNAL> join, Port<SIGNAL> probe)
            {
                if constexpr (AdaptKey)
                {
                    return wire<Read>(w, wire<WriteAdapted>(w, samples), probe);
                }
                else
                {
                    auto held = wire<WriteReferenced>(w, samples);
                    auto refs = wire<JoinHeldWindow<Window>>(w, join, held);
                    return wire<Read>(w, Port<WindowDict<Window>>{w, refs.erased()}, probe);
                }
            }
        };

        struct Retarget
        {
            static void eval(In<"select", TS<Bool>> select,
                             In<"left", REF<Window>, InputActivity::Passive> left,
                             In<"right", REF<Window>, InputActivity::Passive> right,
                             Out<WindowDict<REF<Window>>> out)
            {
                out[window_key].set(select.value() ? left.value() : right.value());
            }
        };

        struct DesignateProjected
        {
            static void eval(In<"dict", WindowDict<Window>> dict, Out<REF<WindowDict<Window>>> out)
            {
                out.set(dict.base().reference());
            }
        };

        // Reads the producer's book and the input's own child. The input
        // child keeps a per-key rebind read (hgraph#2248) but has no delta
        // on the cycle its whole dictionary is first designated (TYPE-11,
        // hgraph#2240); "-" marks a child that has no delta.
        template <typename Dictionary>
        struct ReadBoundWindow
        {
            static void eval(In<"dict", Dictionary> dict, Out<TS<Str>> out)
            {
                const TSInputView &input = dict.base();
                const auto &data = input.data_view();
                const auto book = data.as_dict();
                const Value plain_key{window_key};
                const Value key{book.layout().key_binding, plain_key.view()};
                const auto child = book.at(key.view());
                const auto window = child.as_window();
                const auto now = input.evaluation_time();
                const auto modified = book.delta_value(now).as_bundle().at("modified").as_map();
                REQUIRE(modified.contains(key.view()));
                const auto change = modified.at(key.view()).as_bundle();
                const auto added = change.at("added").as_indexed_view();
                const auto arrival = window.delta_value(now);
                const auto input_arrival = input.as_dict().at(key.view()).delta_value();
                const std::string read =
                    input_arrival.has_value() ? std::to_string(input_arrival.checked_as<Int>()) : std::string{"-"};
                CHECK(change.at("cleared").checked_as<bool>() == window.cleared(now));
                if (window.cleared(now))
                {
                    CHECK_FALSE(arrival.has_value());
                    CHECK(added.size() == 0);
                    out.set(Str{"cleared input " + read});
                }
                else
                {
                    REQUIRE(added.size() == 1);
                    REQUIRE(arrival.has_value());
                    CHECK(added.at(0).equals(arrival));
                    if (input_arrival.has_value()) { CHECK(input_arrival.equals(arrival)); }
                    out.set(Str{std::to_string(arrival.checked_as<Int>()) + " input " + read});
                }
            }
        };

        template <bool AdaptKey>
        struct RetargetGraph
        {
            static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> select, Port<TS<Int>> left, Port<TS<Int>> right)
            {
                auto links = wire<Retarget>(w, select, wire<WriteReferenced>(w, left), wire<WriteReferenced>(w, right));
                if constexpr (AdaptKey)
                {
                    return wire<ReadBoundWindow<AdaptedSource>>(w, wire<DesignateProjected>(w, links));
                }
                else
                {
                    return wire<ReadBoundWindow<WindowDict<Window>>>(w, links);
                }
            }
        };
    };

    // A selector designates a whole dictionary of windows after some keys
    // already hold history (hgraph#2240). The sampled binding publishes the
    // removed keys and no window update; later cycles publish arrivals.
    struct SampledWholeWindowDictGraph
    {
        using Window = TSWDuration<Int, 10, 0>;
        using Dict = WindowDict<Window>;
        using AdaptedSource = TSD<Owned<Int>, Window>;

        struct WritePlain
        {
            static void eval(In<"key", TS<Int>> key, In<"sample", TS<Int>> sample, Out<Dict> out)
            {
                out[key.value()].push(sample.value());
            }
        };

        struct WriteAdapted
        {
            static void eval(In<"key", TS<Int>> key, In<"sample", TS<Int>> sample, Out<AdaptedSource> out)
            {
                const Value plain_key{key.value()};
                auto edit = out.begin_mutation(out.evaluation_time());
                const Value owned_key{edit.layout().key_binding, plain_key.view()};
                auto child = edit.at(owned_key.view());
                child.as_window().begin_mutation(out.evaluation_time()).push(Value{sample.value()}.view());
            }
        };

        template <Int Key>
        struct WriteWindow
        {
            static void eval(In<"key", TS<Int>> key, In<"sample", TS<Int>> sample, Out<Window> out)
            {
                if (key.value() == Key) { out.push(sample.value()); }
            }
        };

        struct JoinWindows
        {
            static void eval(In<"one", REF<Window>> one, In<"two", REF<Window>> two, Out<WindowDict<REF<Window>>> out)
            {
                if (one.modified()) { out[1].set(one.value()); }
                if (two.modified()) { out[2].set(two.value()); }
            }
        };

        template <typename Source>
        struct Choose
        {
            static void eval(In<"select", TS<Bool>>, In<"dict", Source, InputActivity::Passive> dict,
                             Out<REF<Source>> out)
            {
                out.set(dict.base().reference());
            }
        };

        static void describe_change(std::ostringstream &text, const ValueView &change)
        {
            const auto fields = change.as_bundle();
            const auto added = fields.at("added").as_indexed_view();
            text << " delta";
            for (std::size_t i = 0; i < added.size(); ++i) { text << ' ' << added.at(i).checked_as<Int>(); }
            if (fields.at("replacement").has_value()) { text << " replacement"; }
            if (fields.at("cleared").checked_as<bool>()) { text << " cleared"; }
        }

        struct Retarget
        {
            static void eval(In<"select", TS<Bool>> select, In<"left", Dict, InputActivity::Passive> left,
                             In<"right", Dict, InputActivity::Passive> right, Out<REF<Dict>> out)
            {
                out.set(select.value() ? left.base().reference() : right.base().reference());
            }
        };

        struct Read
        {
            static void eval(In<"dict", Dict> dict, Out<TS<Str>> out)
            {
                const auto now = dict.evaluation_time();
                REQUIRE(dict.modified());
                const auto delta = dict.base().delta_value();
                REQUIRE(delta.has_value());
                const auto removed = delta.as_bundle().at("removed").as_set();
                const auto modified = delta.as_bundle().at("modified").as_map();
                std::ostringstream text;
                std::size_t listed = 0;
                for (const Int key : {Int{1}, Int{2}, Int{3}})
                {
                    const Value public_key{key};
                    if (removed.contains(public_key.view())) { text << (listed++ == 0 ? "" : "; ") << "-" << key; }
                }
                for (const Int key : {Int{1}, Int{2}, Int{3}})
                {
                    const Value public_key{key};
                    if (!dict.contains(key)) { continue; }
                    const auto window = dict[key];
                    const auto arrival = window.base().delta_value();
                    text << (listed++ == 0 ? "" : "; ") << key << ' ' << window_contents(window);
                    if (arrival.has_value()) { text << " arrival " << arrival.checked_as<Int>(); }
                    // A window reports an arrival only to a reader already
                    // following it. A sampled window has no delta, even for
                    // a value arriving in this cycle (TYPE-11).
                    CHECK(modified.contains(public_key.view()) == arrival.has_value());
                    if (dict.base().delta_is_sampled_rebind()) { CHECK_FALSE(arrival.has_value()); }
                    if (modified.contains(public_key.view())) { describe_change(text, modified.at(public_key.view())); }
                }
                CHECK(modified.key_set().size() == modified.size());
                // The link's own delta is the same public change.
                const auto link = dict.base().input_data_view();
                if (link.ops().is_target_link) { CHECK(link.delta_value(now) == delta); }
                // Canonical capture still replicates held history on a sampled bind.
                if (dict.base().delta_is_sampled_rebind())
                {
                    const Value captured = capture_delta(dict.base());
                    CHECK(captured.as_bundle().at("modified").as_map().size() == dict.size());
                }
                text << " keys " << modified.size();
                out.set(text.str());
            }
        };

        // A SIGNAL bound to the selected dictionary reads its own delta.
        struct ReadSignal
        {
            static void eval(In<"signal", SIGNAL> signal, Out<TS<Bool>> out)
            {
                static_cast<void>(signal.base().delta_value());
                out.set(true);
            }
        };

        struct SignalGraph
        {
            static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> select, Port<TS<Int>> keys, Port<TS<Int>> samples)
            {
                auto chosen = wire<Choose<Dict>>(w, select, wire<WritePlain>(w, keys, samples));
                return wire<ReadSignal>(w, Port<SIGNAL>{w, chosen.erased()});
            }
        };

        enum class Shape { Plain, Proxy, KeyAdapted };

        struct RetargetGraph
        {
            static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> select, Port<TS<Int>> left_keys,
                                         Port<TS<Int>> left_samples, Port<TS<Int>> right_keys,
                                         Port<TS<Int>> right_samples)
            {
                return wire<Read>(w, wire<Retarget>(w, select, wire<WritePlain>(w, left_keys, left_samples),
                                                    wire<WritePlain>(w, right_keys, right_samples)));
            }
        };

        template <Shape S>
        struct Graph
        {
            static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> select, Port<TS<Int>> keys, Port<TS<Int>> samples)
            {
                if constexpr (S == Shape::Plain)
                {
                    return wire<Read>(w, wire<Choose<Dict>>(w, select, wire<WritePlain>(w, keys, samples)));
                }
                else if constexpr (S == Shape::Proxy)
                {
                    auto refs = wire<JoinWindows>(w, wire<WriteWindow<1>>(w, keys, samples),
                                                  wire<WriteWindow<2>>(w, keys, samples));
                    return wire<Read>(w, wire<Choose<Dict>>(w, select, Port<Dict>{w, refs.erased()}));
                }
                else
                {
                    auto source = wire<WriteAdapted>(w, keys, samples);
                    return wire<Read>(w, wire<Choose<AdaptedSource>>(w, select, source));
                }
            }
        };
    };

    // The same sample one level down (hgraph#2240): a whole dictionary of
    // dictionaries of windows has no window update at any depth, on the
    // outer link's delta and on each inner dictionary's own.
    struct SampledNestedWindowDictGraph
    {
        using Window = SampledWholeWindowDictGraph::Window;
        using Inner = WindowDict<Window>;
        using Outer = WindowDict<Inner>;

        struct Write
        {
            static void eval(In<"sample", TS<Int>> sample, Out<Outer> out) { out[1][1].push(sample.value()); }
        };

        struct Read
        {
            static void eval(In<"dict", Outer> dict, Out<TS<Str>> out)
            {
                const Value key{Int{1}};
                const auto outer = dict.base().delta_value().as_bundle().at("modified").as_map();
                const auto inner = dict[1];
                const auto inner_delta = inner.base().delta_value();
                const auto arrival = inner[1].base().delta_value();
                std::ostringstream text;
                text << window_contents(inner[1]) << " outer " << outer.size();
                if (outer.contains(key.view()))
                {
                    text << " nested " << outer.at(key.view()).as_bundle().at("modified").as_map().size();
                }
                if (inner_delta.has_value())
                {
                    text << " inner " << inner_delta.as_bundle().at("modified").as_map().size();
                }
                if (arrival.has_value()) { text << " arrival " << arrival.checked_as<Int>(); }
                // Canonical capture still replicates the held history.
                if (dict.base().delta_is_sampled_rebind())
                {
                    const Value captured = capture_delta(dict.base());
                    const auto nested = captured.as_bundle().at("modified").as_map().at(key.view());
                    CHECK(nested.as_bundle().at("modified").as_map().size() == 1);
                }
                out.set(text.str());
            }
        };

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> select, Port<TS<Int>> samples)
        {
            return wire<Read>(
                w, wire<SampledWholeWindowDictGraph::Choose<Outer>>(w, select, wire<Write>(w, samples)));
        }
    };

    // The same sample through a list or bundle inside the dictionary
    // (hgraph#2240): each position's own delta agrees with the root's, which
    // omits the window at any depth.
    enum class MixedPath { List, Bundle, ListOfDict };

    template <MixedPath P>
    struct SampledMixedWindowPathGraph
    {
        using Window = SampledWholeWindowDictGraph::Window;
        using Bundle = UnNamedTSB<Field<"a", Window>, Field<"b", TS<Int>>>;
        using Element = std::conditional_t<P == MixedPath::List, TSL<Window, 1>,
                                           std::conditional_t<P == MixedPath::Bundle, Bundle,
                                                              TSL<WindowDict<Window>, 1>>>;
        using Outer = WindowDict<Element>;

        template <typename Cursor>
        static auto window_of(Cursor &&element)
        {
            if constexpr (P == MixedPath::List) { return element[0]; }
            else if constexpr (P == MixedPath::Bundle) { return element.template field<"a">(); }
            else { return element[0][3]; }
        }

        struct Write
        {
            static void eval(In<"sample", TS<Int>> sample, Out<Outer> out)
            {
                window_of(out[2]).push(sample.value());
                if constexpr (P == MixedPath::Bundle) { out[2].template field<"b">().set(sample.value()); }
            }
        };

        // The window's entry in an element's delta: "-" when absent.
        static std::string describe(const ValueView &element)
        {
            if (!element.has_value()) { return "none"; }
            if constexpr (P == MixedPath::Bundle)
            {
                const auto fields = element.as_bundle();
                return std::string{fields.at("a").has_value() ? "a" : "-"} + (fields.at("b").has_value() ? "b" : "-");
            }
            else
            {
                const auto modified = element.as_bundle().at("modified").as_map();
                if constexpr (P == MixedPath::List) { return std::to_string(modified.size()); }
                else
                {
                    const Value index{Int{0}};
                    if (!modified.contains(index.view())) { return "-"; }
                    return std::to_string(
                        modified.at(index.view()).as_bundle().at("modified").as_map().size());
                }
            }
        }

        struct Read
        {
            static void eval(In<"dict", Outer> dict, Out<TS<Str>> out)
            {
                const Value key{Int{2}};
                const auto root = dict.base().delta_value().as_bundle().at("modified").as_map();
                REQUIRE(root.contains(key.view()));
                const auto element = dict[2];
                std::ostringstream text;
                text << "root " << describe(root.at(key.view())) << " position "
                     << describe(element.base().delta_value());
                if constexpr (P == MixedPath::ListOfDict)
                {
                    const auto inner = element[0].base().delta_value();
                    text << " inner " << inner.as_bundle().at("modified").as_map().size();
                }
                const auto arrival = window_of(element).base().delta_value();
                text << " window " << (arrival.has_value() ? std::to_string(arrival.template checked_as<Int>()) : std::string{"-"});
                out.set(text.str());
            }
        };

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> select, Port<TS<Int>> samples)
        {
            return wire<Read>(
                w, wire<SampledWholeWindowDictGraph::Choose<Outer>>(w, select, wire<Write>(w, samples)));
        }
    };

    using WindowList = TSL<DurationWindow, 1>;
    using WindowBundle = UnNamedTSB<Field<"window", DurationWindow>, Field<"scalar", TS<Int>>>;
    using WindowDictOfDict = WindowDict<WindowDict<DurationWindow>>;
    using WindowDictOfBundle = WindowDict<WindowBundle>;

    template <typename Cursor>
    auto nested_window(Cursor &cursor)
    {
        using Schema = typename Cursor::schema;
        if constexpr (std::same_as<Schema, WindowBundle>) { return cursor.template field<"window">(); }
        else if constexpr (std::same_as<Schema, WindowList>) { return cursor[0]; }
        else if constexpr (std::same_as<Schema, WindowDictOfBundle>)
        {
            return cursor[window_key].template field<"window">();
        }
        else { return cursor[window_key][window_key]; }
    }

    template <typename Shape>
    struct NestedWindowFeedbackGraph
    {
        struct Append
        {
            static void eval(In<"sample", TS<Int>> sample, Out<Shape> out)
            {
                nested_window(out).push(sample.value());
                if constexpr (std::same_as<Shape, WindowBundle>)
                {
                    out.template field<"scalar">().set(sample.value() + 1);
                }
            }
        };

        struct Read
        {
            static void eval(In<"container", Shape> in, Out<TS<Str>> out)
            {
                const auto window = nested_window(in);
                REQUIRE(window.modified());
                if constexpr (std::same_as<Shape, WindowBundle>)
                {
                    CHECK(in.template field<"scalar">().value() == 8);
                }
                out.set(window_contents(window));
            }
        };

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> samples)
        {
            auto near = wire<Append>(w, samples);
            return wire<Read>(w, stdlib::feedback(near)());
        }
    };

    struct ClearWindowFeedbackGraph
    {
        struct Write
        {
            static void eval(In<"sample", TS<Int>> sample, Out<CountWindow> out)
            {
                auto mutation = out.begin_mutation(out.evaluation_time());
                if (sample.value() < 0) { mutation.clear(); }
                if (sample.value() != -1)
                {
                    mutation.push(Value{sample.value() == -2 ? Int{9} : sample.value()}.view());
                }
            }
        };

        struct Read
        {
            static void eval(In<"window", CountWindow, InputValidity::Unchecked> window, Out<TS<Str>> out)
            {
                auto contents = window_contents(window);
                for (const auto time : window.removed_value_times())
                {
                    contents += " departure from " + std::to_string((time - MIN_ST) / MIN_TD);
                }
                out.set(std::move(contents));
            }
        };

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> samples)
        {
            auto near = wire<Write>(w, samples);
            return wire<Read>(w, stdlib::feedback(near)());
        }
    };
}

TEST_CASE("tick-count window feedback shifts values and overflow by one cycle", "[window-feedback]")
{
    CHECK_OUTPUT(eval_node<WindowFeedbackGraph<CountWindow>>(values<Int>(4, 7, 9)),
                 values<Str>(none, "[4]", "[4, 7]", "[7, 9] removed 4"));
    CHECK_OUTPUT((eval_node<WindowFeedbackGraph<CountWindow, true>>(values<Int>(4, 7, 9))),
                 values<Str>(none, "[4] keys 1", "[4, 7] keys 1", "[7, 9] removed 4 keys 1"));
}

TEST_CASE("duration window feedback delivers the arrival and expires on the far clock", "[window-feedback]")
{
    const auto arrival = MIN_ST + MIN_TD;
    const auto near_exit = MIN_ST + 3 * MIN_TD;
    const auto far_exit = MIN_ST + 4 * MIN_TD;
    const std::vector<DateTime> cycles{MIN_ST, arrival, near_exit, far_exit};
    const std::vector<DateTime> deliveries{arrival};
    ObserveFeedbackCycles observer;
    const EvalNodeRunOptions options{.observer = &observer};

    SECTION("standalone")
    {
        CHECK_OUTPUT(eval_node_with_options<WindowFeedbackGraph<DurationWindow>>(options, values<Int>(7)),
                     values<Str>(none, "[7]", none, none, "[] removed 7"));
    }
    SECTION("dictionary entry")
    {
        observer.inspect_retired_expiry = far_exit;
        CHECK_OUTPUT((eval_node_with_options<WindowFeedbackGraph<DurationWindow, true>>(options, values<Int>(7))),
                     values<Str>(none, "[7] keys 1", none, none, "[] removed 7 keys 0"));
    }

    CHECK(observer.cycles == cycles);
    CHECK(observer.deliveries == deliveries);
}

TEST_CASE("a run ending before the far window expires does not evaluate the expiry cycle", "[window-feedback]")
{
    ObserveFeedbackCycles observer;
    const EvalNodeRunOptions options{.end_time = MIN_ST + 4 * MIN_TD, .observer = &observer};
    CHECK_OUTPUT(eval_node_with_options<WindowFeedbackGraph<DurationWindow>>(options, values<Int>(7)),
                 values<Str>(none, "[7]"));
    CHECK(observer.cycles == std::vector<DateTime>{MIN_ST, MIN_ST + MIN_TD, MIN_ST + 3 * MIN_TD});
    CHECK(observer.deliveries == std::vector<DateTime>{MIN_ST + MIN_TD});
}

TEST_CASE("window feedback observes a dictionary key that joins between arrivals", "[window-feedback]")
{
    ObserveLateWindowJoin observer;
    CHECK_OUTPUT(eval_node_with_options<LateKeyFeedbackGraph<CountWindow>>(
                     {.observer = &observer}, values<Int>(4, 7, none, none, 9), values<Bool>(none, none, true)),
                 values<Str>(none, none, none, "[4, 7] keys 0", none, "[7, 9] removed 4 keys 1"));
    CHECK(observer.sampled_rebind == true);
}

TEST_CASE("a window arriving on its join cycle publishes its arrival through feedback", "[window-feedback]")
{
    CHECK_OUTPUT(eval_node<LateKeyFeedbackGraph<CountWindow>>(values<Int>(4, 7, 9),
                                                            values<Bool>(none, none, true)),
                 values<Str>(none, none, none, "[7, 9] keys 1"));
}

TEST_CASE("sampled duration windows expire on the far clock", "[window-feedback]")
{
    using Window = TSWDuration<Int, 3, 0>;
    CHECK_OUTPUT(eval_node<LateKeyFeedbackGraph<Window>>(values<Int>(4, 7), values<Bool>(none, none, true)),
                 values<Str>(none, none, none, "[4, 7] keys 0", none, "[7] removed 4 keys 0",
                             "[] removed 7 keys 0"));
}

TEST_CASE("Projected dictionaries publish window arrivals and clears but omit quiet updates", "[dict_delta][window]")
{
    const auto samples = values<Int>(4, none, 7, none, none, none, none, 9, -1);
    const auto join = values<Bool>(none, true);
    const auto probe = values<Bool>(none, none, none, none, none, true);
    SECTION("referenced windows")
    {
        CHECK_OUTPUT(eval_node<ProjectedWindowDeltaGraph::Graph<false>>(samples, join, probe),
                     values<Str>(none, "[4] keys 0", "[4, 7] keys 1", none, "[7] removed 4 keys 0",
                                 none, "[] removed 7 keys 0", "[9] keys 1", "[] keys 1"));
    }
    SECTION("adapted keys")
    {
        CHECK_OUTPUT(eval_node<ProjectedWindowDeltaGraph::Graph<true>>(samples, join, probe),
                     values<Str>("[4] keys 1", none, "[4, 7] keys 1", none, "[7] removed 4 keys 0",
                                 none, "[] removed 7 keys 0", "[9] keys 1", "[] keys 1"));
    }
}

TEST_CASE("Projected dictionary windows publish the change on same-cycle binding", "[dict_delta][window]")
{
    // A key that changes its own reference keeps the window's arrival on the
    // input child (hgraph#2248). Through a designated, key-adapted
    // dictionary, the first designation samples the whole dictionary, so
    // the input child has no delta on that cycle (TYPE-11, hgraph#2240).
    const auto check = []<bool AdaptKey>(Str first) {
        using Graph = ProjectedWindowDeltaGraph::RetargetGraph<AdaptKey>;
        const EvalNodeRunOptions join{.end_time = MIN_ST + 2 * MIN_TD};
        CHECK_OUTPUT(eval_node_with_options<Graph>(join, values<Bool>(none, true), values<Int>(4, 7), values<Int>(6)),
                     values<Str>(none, first));
        CHECK_OUTPUT(eval_node_with_options<Graph>(join, values<Bool>(none, true), values<Int>(4, -1), values<Int>(6)),
                     values<Str>(none, "cleared input -"));
        CHECK_OUTPUT(eval_node<Graph>(values<Bool>(true, false, true), values<Int>(4, none, -1), values<Int>(6, 7)),
                     values<Str>(AdaptKey ? "4 input -" : "4 input 4", "7 input 7", "cleared input -"));
    };
    SECTION("referenced windows") { check.operator()<false>("7 input 7"); }
    SECTION("adapted keys over referenced windows") { check.operator()<true>("7 input -"); }
}

TEST_CASE("Sampled nested window dictionaries publish no window delta at any depth", "[dict_delta][window]")
{
    // hgraph#2240, TYPE-11: the rule applies at any depth. The outer key is
    // modified with no update for its windows; a later arrival is published.
    const EvalNodeRunOptions run{.end_time = MIN_ST + 3 * MIN_TD};
    CHECK_OUTPUT(eval_node_with_options<SampledNestedWindowDictGraph>(run, values<Bool>(none, true), values<Int>(4, 7, 8)),
                 values<Str>(none, "[4, 7] outer 1 nested 0 inner 0", "[4, 7, 8] outer 1 nested 1 inner 1 arrival 8"));
}

TEST_CASE("Sampled whole dictionaries omit windows through lists and bundles", "[dict_delta][window]")
{
    // hgraph#2240, TYPE-11 at any depth, through list indices and bundle
    // fields: each position's own delta agrees with the root's.
    const EvalNodeRunOptions run{.end_time = MIN_ST + 3 * MIN_TD};
    const auto select = values<Bool>(none, true);
    const auto samples = values<Int>(4, 7, 8);
    SECTION("list")
    {
        CHECK_OUTPUT(eval_node_with_options<SampledMixedWindowPathGraph<MixedPath::List>>(run, select, samples),
                     values<Str>(none, "root 0 position 0 window -", "root 1 position 1 window 8"));
    }
    SECTION("bundle")
    {
        CHECK_OUTPUT(eval_node_with_options<SampledMixedWindowPathGraph<MixedPath::Bundle>>(run, select, samples),
                     values<Str>(none, "root -b position -b window -", "root ab position ab window 8"));
    }
    SECTION("dictionary in a list")
    {
        CHECK_OUTPUT(
            eval_node_with_options<SampledMixedWindowPathGraph<MixedPath::ListOfDict>>(run, select, samples),
            values<Str>(none, "root 0 position 0 inner 0 window -", "root 1 position 1 inner 1 window 8"));
    }
}

TEST_CASE("Sampled whole-dictionary window bindings publish no window delta", "[dict_delta][window]")
{
    // hgraph#2240, TIME-10 and TYPE-11: the cycle that designates the whole
    // dictionary samples every window. A sample has no delta, even for a
    // value arriving in that cycle; readers already following get arrivals.
    using Graph = SampledWholeWindowDictGraph;
    const auto select = values<Bool>(none, true);
    const auto keys = values<Int>(1, 2, 2, 1);
    const auto samples = values<Int>(4, 5, 6, 8);
    // Stop before the windows start to expire.
    const EvalNodeRunOptions run{.end_time = MIN_ST + 4 * MIN_TD};
    const auto expected = values<Str>(none, "1 [4]; 2 [5] keys 0", "1 [4]; 2 [5, 6] arrival 6 delta 6 keys 1",
                                      "1 [4, 8] arrival 8 delta 8; 2 [5, 6] keys 1");
    SECTION("slot-backed dictionary")
    {
        CHECK_OUTPUT(eval_node_with_options<Graph::Graph<Graph::Shape::Plain>>(run, select, keys, samples), expected);
    }
    SECTION("dictionary of referenced windows")
    {
        CHECK_OUTPUT(eval_node_with_options<Graph::Graph<Graph::Shape::Proxy>>(run, select, keys, samples), expected);
    }
    SECTION("adapted keys")
    {
        CHECK_OUTPUT(eval_node_with_options<Graph::Graph<Graph::Shape::KeyAdapted>>(run, select, keys, samples),
                     expected);
    }
    SECTION("a coincident arrival on the selected key is sampled, the next one is a delta")
    {
        CHECK_OUTPUT(eval_node_with_options<Graph::Graph<Graph::Shape::Plain>>(
                         run, select, values<Int>(1, 1, 1), values<Int>(4, 7, 8)),
                     values<Str>(none, "1 [4, 7] keys 0", "1 [4, 7, 8] arrival 8 delta 8 keys 1"));
    }
    SECTION("a quiet sampled bind publishes no window key")
    {
        CHECK_OUTPUT(eval_node_with_options<Graph::Graph<Graph::Shape::Plain>>(
                         run, select, values<Int>(1, none, 1), values<Int>(4, none, 7)),
                     values<Str>(none, "1 [4] keys 0", "1 [4, 7] arrival 7 delta 7 keys 1"));
    }
    SECTION("a re-point keeps the removals and samples the new dictionary")
    {
        const EvalNodeRunOptions repoint{.end_time = MIN_ST + 2 * MIN_TD};
        CHECK_OUTPUT(eval_node_with_options<Graph::RetargetGraph>(repoint, values<Bool>(false, true), values<Int>(1, 2),
                                                                  values<Int>(4, 5), values<Int>(3), values<Int>(9)),
                     values<Str>("3 [9] keys 0", "-3; 1 [4]; 2 [5] keys 0"));
        CHECK_OUTPUT(eval_node_with_options<Graph::RetargetGraph>(repoint, values<Bool>(false, true), values<Int>(1),
                                                                  values<Int>(4), values<Int>(3), values<Int>(9)),
                     values<Str>("3 [9] keys 0", "-3; 1 [4] keys 0"));
    }
    SECTION("a SIGNAL bound to the selection reads its delta")
    {
        CHECK_OUTPUT(eval_node_with_options<Graph::SignalGraph>(run, select, values<Int>(1), values<Int>(4)),
                     values<Bool>(none, true));
    }
}

TEST_CASE("sampled duration windows preserve the source's readiness span", "[window-feedback]")
{
    using Window = TSWDuration<Int, 10, 10>;
    CHECK_OUTPUT((eval_node<LateKeyFeedbackGraph<Window, true>>(
                     values<Int>(4, none, none, none, none, none, none, none, none, 7),
                     values<Bool>(none, none, none, none, none, true))),
                 values<Str>(none, none, none, none, none, none, "[4] keys 0 warming", none, none, none,
                             "[4, 7] keys 1 warming", none, "[7] removed 4 keys 0 warming",
                             none, none, none, none, none, none, none, none, "[] removed 7 keys 0 warming"));
}

TEST_CASE("nested window feedback delivers arrivals and lets its windows expire", "[window-feedback]")
{
    ObserveFeedbackCycles observer;
    const EvalNodeRunOptions options{.observer = &observer};
    const auto expected = values<Str>(none, "[7]", none, none, "[] removed 7");
    SECTION("list")
    {
        CHECK_OUTPUT(eval_node_with_options<NestedWindowFeedbackGraph<WindowList>>(options, values<Int>(7)), expected);
    }
    SECTION("bundle with a scalar sibling")
    {
        CHECK_OUTPUT(eval_node_with_options<NestedWindowFeedbackGraph<WindowBundle>>(options, values<Int>(7)), expected);
    }
    SECTION("nested dictionary")
    {
        CHECK_OUTPUT(eval_node_with_options<NestedWindowFeedbackGraph<WindowDictOfDict>>(options, values<Int>(7)), expected);
    }
    SECTION("dictionary of bundles")
    {
        CHECK_OUTPUT(eval_node_with_options<NestedWindowFeedbackGraph<WindowDictOfBundle>>(options, values<Int>(7)), expected);
    }
    CHECK(observer.deliveries == std::vector<DateTime>{MIN_ST + MIN_TD});
}

TEST_CASE("clearing feedback windows records departures with far sample times", "[window-feedback]")
{
    CHECK_OUTPUT(eval_node<ClearWindowFeedbackGraph>(values<Int>(7, none, -1)),
                 values<Str>(none, "[7]", none, "[] departure from 1"));
    CHECK_OUTPUT(eval_node<ClearWindowFeedbackGraph>(values<Int>(7, none, -2)),
                 values<Str>(none, "[7]", none, "[9] departure from 1"));
}
