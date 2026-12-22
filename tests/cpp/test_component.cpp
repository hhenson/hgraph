#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/record_replay.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <array>
#include <cstddef>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

// Step 5 of the record/replay/table design record: component<G> - Python's
// @component as a wiring function over the mode scope + the record/replay
// operators (whatever backend the active model selects).

namespace polymorphic_record_replay_repro
{
    struct Event
    {};
}

namespace hgraph
{
    template <>
    struct scalar_descriptor<polymorphic_record_replay_repro::Event>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }
        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            auto &registry = TypeRegistry::instance();
            return registry.bundle(
                "tests.record_replay", "Event",
                {{"event_id", registry.value_type("str")}}, {}, true);
        }
    };
}

namespace hgraph::testing
{
    template <>
    struct ts_harness<TS<polymorphic_record_replay_repro::Event>>
        : bundle_ts_harness<TS<polymorphic_record_replay_repro::Event>>
    {};
}

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using record_replay::Mode;
    using PolymorphicEvent = polymorphic_record_replay_repro::Event;

    struct PolymorphicEventIdentityGraph
    {
        [[maybe_unused]] static constexpr auto name = "polymorphic_event_identity_graph";

        static Port<TS<PolymorphicEvent>> compose(
            Wiring &, NamedPort<"events", TS<PolymorphicEvent>> events)
        {
            return events;
        }
    };

    struct PolymorphicEventComponentHarness
    {
        [[maybe_unused]] static constexpr auto name = "polymorphic_event_component_harness";

        static Port<TS<PolymorphicEvent>> compose(
            Wiring &w, Port<TS<PolymorphicEvent>> events)
        {
            return stdlib::component<PolymorphicEventIdentityGraph>(
                w, "polymorphic_events", events);
        }
    };

    struct SumGraph
    {
        [[maybe_unused]] static constexpr auto name = "component_sum_graph";

        static Port<TS<Int>> compose(Wiring &w, NamedPort<"lhs", TS<Int>> lhs, NamedPort<"rhs", TS<Int>> rhs)
        {
            return wire<stdlib::add_>(w, lhs, rhs).as<TS<Int>>();
        }
    };

    struct RecordingHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_record_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            record_replay::scope mode{Mode::Record};
            return stdlib::component<SumGraph>(w, "calc", lhs, rhs);
        }
    };

    struct ReplayHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_replay_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            // Live inputs are wired but REPLACED by the recordings.
            record_replay::scope mode{Mode::Replay};
            return stdlib::component<SumGraph>(w, "calc", lhs, rhs);
        }
    };

    struct ReplayOutputHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_replay_output_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            record_replay::scope mode{Mode::ReplayOutput};
            return stdlib::component<SumGraph>(w, "calc", lhs, rhs);
        }
    };

    struct InnerDouble
    {
        [[maybe_unused]] static constexpr auto name = "component_inner_double";

        static Port<TS<Int>> compose(Wiring &w, NamedPort<"ts", TS<Int>> ts)
        {
            return wire<stdlib::add_>(w, ts, ts).as<TS<Int>>();
        }
    };

    struct OuterGraph
    {
        [[maybe_unused]] static constexpr auto name = "component_outer_graph";

        static Port<TS<Int>> compose(Wiring &w, NamedPort<"ts", TS<Int>> ts)
        {
            return stdlib::component<InnerDouble>(w, "inner", Port<TS<Int>>{ts});
        }
    };

    struct NestedHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_nested_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            record_replay::scope mode{Mode::Record};
            return stdlib::component<OuterGraph>(w, "outer", ts);
        }
    };

    struct RecoverHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_recover_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            record_replay::scope mode{Mode::Recover};
            return stdlib::component<SumGraph>(w, "calc", lhs, rhs);
        }
    };

    // The same shape as SumGraph but a DIFFERENT computation - the
    // regression a Compare run must catch.
    struct ProductGraph
    {
        [[maybe_unused]] static constexpr auto name = "component_product_graph";

        static Port<TS<Int>> compose(Wiring &w, NamedPort<"lhs", TS<Int>> lhs, NamedPort<"rhs", TS<Int>> rhs)
        {
            return wire<stdlib::mul_>(w, lhs, rhs).as<TS<Int>>();
        }
    };

    template <typename G>
    struct CompareHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_compare_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            record_replay::scope mode{Mode::Compare};
            return stdlib::component<G>(w, "calc", lhs, rhs);
        }
    };

    struct RecoverReplacedInputsHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_recover_replaced_inputs_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs, Scalar<"mode", Int> mode)
        {
            record_replay::scope ambient{static_cast<Mode>(mode.value()) | Mode::Recover};
            return stdlib::component<SumGraph>(w, "calc", lhs, rhs);
        }
    };

    struct ClearOnNegative
    {
        static void eval(In<"command", TS<Int>> command, Out<TS<Int>> out, DateTime now)
        {
            if (command.value() < 0) { static_cast<void>(out.begin_mutation(now).invalidate()); }
            else { out.set(command.value()); }
        }
    };

    struct CompareWithdrawals
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs_command, Port<TS<Int>> rhs_command)
        {
            auto lhs = wire<ClearOnNegative>(w, lhs_command);
            auto rhs = wire<ClearOnNegative>(w, rhs_command);
            wire<stdlib::compare>(w, lhs, lhs, arg<"recordable_id">(Str{"self"}));
            wire<stdlib::compare>(w, lhs, rhs, arg<"recordable_id">(Str{"independent"}));
            return lhs;
        }
    };

    struct DirectCompareGraph
    {
        [[maybe_unused]] static constexpr auto name = "direct_compare_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            wire<stdlib::compare>(w, lhs, rhs, arg<"recordable_id">(Str{"sided"}));
            return lhs;
        }
    };

    /** compare(lhs, rhs) with no id: released hgraph's spelling (#818 5.4). */
    struct BareCompareGraph
    {
        [[maybe_unused]] static constexpr auto name = "bare_compare_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            wire<stdlib::compare>(w, lhs, rhs);
            return lhs;
        }
    };

    /** The same spelling under a recordable id trait takes that id. */
    struct TraitCompareGraph
    {
        [[maybe_unused]] static constexpr auto name = "trait_compare_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            w.set_trait(std::string{record_replay::RECORDABLE_ID_TRAIT}, Value{Str{"desk"}});
            wire<stdlib::compare>(w, lhs, rhs);
            return lhs;
        }
    };

    struct NoIdHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_no_id_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            record_replay::scope mode{Mode::Record};   // no id anywhere
            return stdlib::component<SumGraph>(w, "", lhs, rhs);
        }
    };

    struct PlainHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_plain_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            // No ambient mode: the component is a plain wire<G>.
            return stdlib::component<SumGraph>(w, "calc", lhs, rhs);
        }
    };

    using DedupState = TSB<"ComponentDedupState", Field<"last", TS<Int>>>;

    struct DedupNode
    {
        static constexpr auto name = "component_dedup_node";

        static void eval(In<"ts", TS<Int>> ts,
                         RecordableState<DedupState> state,
                         Out<TS<Int>> out)
        {
            auto last = state.field<"last">();
            if (!last.valid() || last.value().checked_as<Int>() != ts.value())
            {
                last.set(ts.value());
                out.set(ts.value());
            }
        }
    };

    struct DedupGraph
    {
        static constexpr auto name = "component_dedup_graph";

        static Port<TS<Int>> compose(Wiring &w, NamedPort<"ts", TS<Int>> ts)
        {
            return wire<DedupNode>(w, ts);
        }
    };

    struct DedupHarness
    {
        static constexpr auto name = "component_dedup_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return stdlib::component<DedupGraph>(w, "dedup", ts);
        }
    };
}  // namespace

TEST_CASE("component: C++ recordable state works through eval_node")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<DedupHarness>(values<Int>(1, 2, 3, 3, 4)),
                 values<Int>(1, 2, 3, none, 4));
}

TEST_CASE("component: a recording exists from the recorder's start (runtime spec OP-11)")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    record_replay::set_config(
        context.state().view(),
        record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});

    // Parity #1315: inputs that never tick leave EMPTY recordings, not none.
    {
        record_replay::scope mode{Mode::Record};
        CHECK_OUTPUT(eval_node<RecordingHarness>(values<Int>(none, none), values<Int>(none, none)),
                     values<Int>(none, none));
    }
    const auto state = context.state().view();
    REQUIRE(state.contains(":memory:calc.lhs"));
    REQUIRE(state.contains(":memory:calc.rhs"));
    CHECK(state.get(":memory:calc.lhs").as_list().size() == 0);
    CHECK(state.get(":memory:calc.rhs").as_list().size() == 0);
}

TEST_CASE("component: in-memory mode records timestamped values and replays them")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    record_replay::set_config(
        context.state().view(),
        record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});

    {
        record_replay::scope mode{Mode::Record};
        CHECK_OUTPUT(
            eval_node<RecordingHarness>(
                values<Int>(1, none, 3), values<Int>(10, 20, none)),
            values<Int>(11, 21, 23));
    }

    const auto state = context.state().view();
    REQUIRE(state.contains(":memory:calc.lhs"));
    REQUIRE(state.contains(":memory:calc.rhs"));
    REQUIRE(state.contains(":memory:calc.__out__"));
    CHECK(state.get(":memory:calc.lhs").as_list().size() == 2);
    CHECK(state.get(":memory:calc.rhs").as_list().size() == 2);
    CHECK(state.get(":memory:calc.__out__").as_list().size() == 3);

    {
        record_replay::scope mode{Mode::Replay};
        CHECK_OUTPUT(
            eval_node<ReplayHarness>(values<Int>(), values<Int>()),
            values<Int>(11, 21, 23));
    }

    // A matching compare publishes the SAME core-neutral summary shape the
    // frame backend publishes (RFC 0025): every tick compared, none missed.
    (void)eval_node<CompareHarness<SumGraph>>(values<Int>(), values<Int>());
    {
        const auto matched =
            record_replay::comparison_summary(context.state().view(), "calc.__compare__");
        REQUIRE(matched.has_value());
        CHECK(matched->compared == 3);
        CHECK(matched->mismatches == 0);
    }

    CHECK_THROWS_AS(
        (void)eval_node<CompareHarness<ProductGraph>>(
            values<Int>(), values<Int>()),
        std::runtime_error);
    // The mismatching tick is published before the throw, but eval_node
    // merges the run's GlobalState back only on successful completion, so
    // the ambient state still holds the last successful run's summary.
    // (In a real run the GlobalState is shared, not copied, and the failing
    // tick's summary is what the caller reads after the raise.)
    {
        const auto after =
            record_replay::comparison_summary(context.state().view(), "calc.__compare__");
        REQUIRE(after.has_value());
        CHECK(after->compared == 3);
        CHECK(after->mismatches == 0);
    }
}

TEST_CASE("component: in-memory recording preserves changing polymorphic event leaves")
{
    stdlib::register_standard_operators();

    auto       &registry = TypeRegistry::instance();
    const auto *text = registry.value_type("str");
    // Materialize the public base before registering its transitive leaves,
    // matching extension/client import order.
    const auto *event = scalar_descriptor<PolymorphicEvent>::value_meta();
    const auto *heartbeat_event = registry.bundle(
        "tests.record_replay", "HeartbeatEvent",
        {{"event_id", text}}, {event});
    const auto *order_event = registry.bundle(
        "tests.record_replay", "OrderEvent",
        {{"event_id", text}, {"order_id", text}}, {event}, true);
    const auto *create_event = registry.bundle(
        "tests.record_replay", "CreateEvent",
        {{"event_id", text},
         {"order_id", text},
         {"payload", text},
         {"details_a", text},
         {"details_b", text},
         {"details_c", text},
         {"details_d", text}},
        {order_event});

    BundleBuilder heartbeat_builder{ValuePlanFactory::instance().type_for(heartbeat_event)};
    heartbeat_builder.set("event_id", Value{Str{"heartbeat"}});
    const Value heartbeat = heartbeat_builder.build();

    BundleBuilder create_builder{ValuePlanFactory::instance().type_for(create_event)};
    create_builder.set("event_id", Value{Str{"event"}});
    create_builder.set("order_id", Value{Str{"order"}});
    create_builder.set("payload", Value{Str{"created"}});
    create_builder.set("details_a", Value{Str{"a"}});
    create_builder.set("details_b", Value{Str{"b"}});
    create_builder.set("details_c", Value{Str{"c"}});
    create_builder.set("details_d", Value{Str{"d"}});
    const Value created = create_builder.build();

    const std::array sequences{
        values<Value>(heartbeat, created, heartbeat),
        values<Value>(created, heartbeat, created),
    };
    const std::array expected_leaves{
        std::array{heartbeat_event, create_event, heartbeat_event},
        std::array{create_event, heartbeat_event, create_event},
    };

    for (const bool pooled : {false, true})
    {
        for (std::size_t sequence_index = 0; sequence_index < sequences.size(); ++sequence_index)
        {
            GlobalContext context;
            record_replay::set_config(
                context.state().view(),
                record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});
            if (pooled) { set_pooled_compound_scalar_storage(context.state().view()); }

            {
                record_replay::scope mode{Mode::Record};
                const auto actual =
                    eval_node<PolymorphicEventComponentHarness>(sequences[sequence_index]);
                CHECK_OUTPUT(actual, sequences[sequence_index]);
            }

            const auto recording = context.state().view()
                                       .get(":memory:polymorphic_events.events")
                                       .as_list();
            REQUIRE(recording.size() == sequences[sequence_index].size());
            for (std::size_t i = 0; i < recording.size(); ++i)
            {
                const auto entry = recording.at(i).as_indexed_view();
                CHECK(entry.at(1).concrete().schema() == expected_leaves[sequence_index][i]);
            }

            auto replay_expected = sequences[sequence_index];
            const Value replacement_source =
                sequence_index == 0 ? Value{created} : Value{heartbeat};
            const auto *replacement_leaf =
                sequence_index == 0 ? create_event : heartbeat_event;
            const auto recorded_delta_binding =
                recording.at(0).as_indexed_view().at(1).binding();
            Value replacement_delta{recorded_delta_binding};
            recorded_delta_binding.ops_ref().copy_assign_from(
                recorded_delta_binding,
                replacement_delta.begin_mutation().mutable_data(),
                replacement_source.binding(), replacement_source.view().data());
            Value replacement = testing::make_sparse_entry(
                event, MIN_ST, Value{replacement_delta});
            recording.begin_mutation().set(0, replacement.view());
            replay_expected[0] = replacement_delta;
            CHECK(recording.at(0).as_indexed_view().at(1).concrete().schema() ==
                  replacement_leaf);

            {
                record_replay::scope mode{Mode::Replay};
                const auto replayed = eval_node<PolymorphicEventComponentHarness>(values<Value>());
                CHECK_OUTPUT(replayed, replay_expected);
            }
        }
    }
}

TEST_CASE("component: no ambient mode wires plainly; active mode without an id throws")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<PlainHarness>(values<Int>(2), values<Int>(3)), values<Int>(5));
    CHECK_THROWS_AS((void)eval_node<NoIdHarness>(values<Int>(1), values<Int>(1)), std::invalid_argument);
}

TEST_CASE("component: Recover is rejected with every mode that reads a recording back")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    record_replay::set_config(
        context.state().view(),
        record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});
    CHECK_OUTPUT(eval_node<RecordingHarness>(values<Int>(1, none, none, none, 5), values<Int>(2)),
                 values<Int>(3, none, none, none, 7));

    for (const Mode mode : {Mode::Replay, Mode::ReplayOutput, Mode::Compare, Mode::Compare | Mode::Record})
    {
        CAPTURE(static_cast<int>(mode));
        CHECK_THROWS_WITH(
            eval_node<RecoverReplacedInputsHarness>(values<Int>(), values<Int>(), static_cast<Int>(mode)),
            Catch::Matchers::ContainsSubstring("cannot recover and replay at the same time"));
    }
}

TEST_CASE("compare: a fresh memory compare run zeroes the published summary")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    record_replay::set_config(
        context.state().view(),
        record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});

    // Simulate a previous run's summary surviving in the shared state; a
    // rerun that receives no ticks must report 0/0 (the frame compare's
    // stop publishes exactly that), never these stale counts.
    record_replay::publish_comparison_summary(
        context.state().view(), "sided.__compare__",
        record_replay::ComparisonSummary{.compared = 9, .mismatches = 9});

    (void)eval_node<DirectCompareGraph>(values<Int>(), values<Int>());

    const auto summary =
        record_replay::comparison_summary(context.state().view(), "sided.__compare__");
    REQUIRE(summary.has_value());
    CHECK(summary->compared == 0);
    CHECK(summary->mismatches == 0);
}

TEST_CASE("compare: simultaneous withdrawal adds no comparison")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    record_replay::set_config(context.state().view(),
                              record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});

    // Distinct input sequences recover at the same time; only lhs repeats the clear.
    (void)eval_node<CompareWithdrawals>(values<Int>(7, -1, -1, 7, 7), values<Int>(7, -1, none, 7, 7));
    for (const char *key : {"self.__compare__", "independent.__compare__"})
    {
        const auto summary = record_replay::comparison_summary(context.state().view(), key);
        REQUIRE(summary.has_value());
        CHECK(summary->compared == 3);
        CHECK(summary->mismatches == 0);
    }

    CHECK_THROWS_WITH((void)eval_node<CompareWithdrawals>(values<Int>(7, -1), values<Int>(7, none)),
                      Catch::Matchers::ContainsSubstring("record/replay comparison failed"));
}

TEST_CASE("compare: recordable_id defaults to the enclosing recordable id")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    record_replay::set_config(
        context.state().view(),
        record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});

    // Released hgraph's compare(lhs, rhs) wires on the memory backend too and
    // takes the id from the recordable trait (ruling 2026-09-24, #818 5.4).
    (void)eval_node<TraitCompareGraph>(values<Int>(1, 2), values<Int>(1, 2));
    const auto summary =
        record_replay::comparison_summary(context.state().view(), "desk.__compare__");
    REQUIRE(summary.has_value());
    CHECK(summary->compared == 2);
    CHECK(summary->mismatches == 0);

    // With neither an id nor a trait it wires, then fails at start, as the
    // frame backend does (released hgraph fails at stop).
    CHECK_THROWS_WITH((void)eval_node<BareCompareGraph>(values<Int>(1), values<Int>(1)),
                      Catch::Matchers::ContainsSubstring("no recordable id provided"));
}

TEST_CASE("compare: an unrecognised backend matches no core overload")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    // Backend selection is OPEN (RFC 0025): every core compare guard names
    // exactly the ids it serves, so an identifier no installed
    // implementation recognises is the documented no-match wiring error —
    // never a silent fall-through into the built-in frame compare.
    record_replay::set_config(context.state().view(),
                              record_replay::RecordReplayConfig{.backend = "acme.custom"});
    CHECK_THROWS_AS((void)eval_node<DirectCompareGraph>(values<Int>(1), values<Int>(1)),
                    OperatorResolutionError);
}

namespace
{
    /** Two components claiming the SAME recordable id in one wiring. */
    struct DuplicateIdHarness
    {
        [[maybe_unused]] static constexpr auto name = "component_duplicate_id_harness";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            auto first  = stdlib::component<SumGraph>(w, "calc", lhs, rhs);
            auto second = stdlib::component<SumGraph>(w, "calc", lhs, rhs);
            return wire<stdlib::add_>(w, first, second).template as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("component: a duplicate recordable id in one wiring throws (python parity)")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    // Mode-independent: the id claim is structural, not a record/replay
    // concern (upstream raises on the duplicate wiring itself).
    CHECK_THROWS_AS((void)eval_node<DuplicateIdHarness>(values<Int>(1), values<Int>(2)),
                    std::invalid_argument);
}

namespace
{
    // Two commands drive one component input of each shape: a positive command
    // publishes on its side and a negative one clears that side.
    using RecoveredPair = TSB<"RecoveredPair", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using RecoveredDict = TSD<Int, TS<Int>>;

    void drive(const TSOutputView &out, const TSInputView &command)
    {
        if (!command.modified()) { return; }
        const Int value    = command.value().checked_as<Int>();
        auto      mutation = out.begin_mutation(out.evaluation_time());
        if (value < 0) { static_cast<void>(mutation.invalidate()); }
        else { static_cast<void>(mutation.move_value_from(Value{value})); }
    }

    struct OwnedPair
    {
        static void eval(In<"a", TS<Int>, InputValidity::Unchecked> a, In<"b", TS<Int>, InputValidity::Unchecked> b,
                         Out<RecoveredPair> out)
        {
            drive(out.base().indexed_child_at(0), a.base());
            drive(out.base().indexed_child_at(1), b.base());
        }
    };

    struct OwnedDict
    {
        static void eval(In<"a", TS<Int>, InputValidity::Unchecked> a, In<"b", TS<Int>, InputValidity::Unchecked> b,
                         Out<RecoveredDict> out)
        {
            auto       mutation = out.base().as_dict().begin_mutation(out.evaluation_time());
            const auto put      = [&](Int key, const TSInputView &command) {
                if (!command.modified()) { return; }
                const Value held{key};
                drive(TSOutputView{out.base().output(), mutation.at(held.view()), out.evaluation_time()}, command);
            };
            put(1, a.base());
            put(2, b.base());
        }
    };

    struct ScalarSource
    {
        using schema = TS<Int>;
        static Port<schema> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>>) { return wire<ClearOnNegative>(w, a); }
    };
    struct OwnedPairSource
    {
        using schema = RecoveredPair;
        static Port<schema> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b) { return wire<OwnedPair>(w, a, b); }
    };
    struct AssembledPairSource
    {
        using schema = RecoveredPair;
        static Port<schema> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return stdlib::to_tsb<schema>(w, wire<ClearOnNegative>(w, a), wire<ClearOnNegative>(w, b));
        }
    };
    struct DictSource
    {
        using schema = RecoveredDict;
        static Port<schema> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b) { return wire<OwnedDict>(w, a, b); }
    };

    /** What the body sees each cycle: ``-`` for a part without a value. */
    template <typename S> struct DescribeInput
    {
        static std::string text(const TSInputView &view)
        {
            return view.valid() ? std::to_string(view.value().checked_as<Int>()) : std::string{"-"};
        }
        static void eval(In<"ts", S, InputValidity::Unchecked> ts, In<"cycle", TS<Int>>, Out<TS<Str>> out)
        {
            const auto &view = ts.base();
            if constexpr (std::is_same_v<S, TS<Int>>) { out.set(Str{text(view)}); }
            else if constexpr (std::is_same_v<S, RecoveredDict>)
            {
                const auto dict = view.as_dict();
                std::string seen;
                for (const Int key : {Int{1}, Int{2}})
                {
                    const Value held{key};
                    seen += dict.contains(held.view()) ? text(dict.at(held.view())) : std::string{"."};
                }
                out.set(Str{seen});
            }
            else { out.set(Str{text(view.indexed_child_at(0)) + text(view.indexed_child_at(1))}); }
        }
    };
    template <typename S> struct DescribeBody
    {
        static Port<TS<Str>> compose(Wiring &w, NamedPort<"ts", S> ts, NamedPort<"cycle", TS<Int>> cycle)
        {
            return wire<DescribeInput<S>>(w, ts, cycle);
        }
    };
    template <typename Source, Mode Selected> struct DescribeHarness
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b, Port<TS<Int>> cycle)
        {
            auto ts = Source::compose(w, a, b);
            record_replay::scope mode{Selected};
            return stdlib::component<DescribeBody<typename Source::schema>>(w, "calc", ts, cycle);
        }
    };

    using Commands = std::vector<std::optional<Int>>;

    void use_memory(GlobalContext &context)
    {
        record_replay::set_config(context.state().view(),
                                  record_replay::RecordReplayConfig{.backend = std::string{record_replay::MEMORY}});
    }
    Commands every_cycle(std::size_t count)
    {
        Commands cycles;
        for (std::size_t i = 0; i < count; ++i) { cycles.emplace_back(static_cast<Int>(i)); }
        return cycles;
    }

    template <typename Source> void check_recover_matches_plain(const Commands &a, const Commands &b)
    {
        const auto cycles = every_cycle(a.size());
        constexpr auto recording = static_cast<Mode>(static_cast<int>(Mode::Recover) | static_cast<int>(Mode::Record));
        std::vector<std::optional<Str>> plain;
        Value plain_recording;
        {
            GlobalContext context;
            use_memory(context);
            plain = eval_node<DescribeHarness<Source, Mode::Record>>(a, b, cycles);
            plain_recording = Value{context.state().view().get(":memory:calc.ts")};
        }
        GlobalContext context;
        use_memory(context);
        CHECK(eval_node<DescribeHarness<Source, Mode::Recover>>(a, b, cycles) == plain);
        CHECK(eval_node<DescribeHarness<Source, recording>>(a, b, cycles) == plain);
        CHECK(context.state().view().get(":memory:calc.ts").equals(plain_recording.view()));
    }

    /** Record a day that publishes 5 and 6, then recover on a later one. */
    template <typename Source> std::vector<std::optional<Str>> recover_seeded(const Commands &a, const Commands &b)
    {
        GlobalContext context;
        use_memory(context);
        (void)eval_node<DescribeHarness<Source, Mode::Record>>(values<Int>(5), values<Int>(6), every_cycle(1));
        const EvalNodeRunOptions later{.start_time = MIN_ST + MIN_TD * 10,
                                       .end_time   = MIN_ST + MIN_TD * static_cast<Int>(10 + a.size())};
        return eval_node_with_options<DescribeHarness<Source, Mode::Recover>>(later, a, b, every_cycle(a.size()));
    }
}  // namespace

TEST_CASE("component: Recover shows the body what the live producer cleared", "[component][recover]")
{
    stdlib::register_standard_operators();
    const auto a = values<Int>(5, none, -1, none, 8, none);
    const auto b = values<Int>(6, none, none, -1, none, 9);
    SECTION("scalar") { check_recover_matches_plain<ScalarSource>(a, b); }
    SECTION("owned bundle") { check_recover_matches_plain<OwnedPairSource>(a, b); }
    SECTION("assembled bundle") { check_recover_matches_plain<AssembledPairSource>(a, b); }
    SECTION("dictionary") { check_recover_matches_plain<DictSource>(a, b); }
}

TEST_CASE("component: a clear overrides the recorded seed only where the live input ticked", "[component][recover]")
{
    stdlib::register_standard_operators();
    const auto quiet = values<Int>(none, none, none, none);
    const auto clear = values<Int>(none, 7, -1, none);
    CHECK(recover_seeded<ScalarSource>(quiet, quiet) == values<Str>("5", "5", "5", "5"));
    CHECK(recover_seeded<ScalarSource>(clear, quiet) == values<Str>("5", "7", "-", "-"));
    CHECK(recover_seeded<ScalarSource>(values<Int>(7, -1), values<Int>(none, none)) == values<Str>("7", "-"));
    CHECK(recover_seeded<OwnedPairSource>(quiet, quiet) == values<Str>("56", "56", "56", "56"));
    CHECK(recover_seeded<OwnedPairSource>(clear, quiet) == values<Str>("56", "76", "-6", "-6"));
    CHECK(recover_seeded<AssembledPairSource>(quiet, quiet) == values<Str>("56", "56", "56", "56"));
    CHECK(recover_seeded<AssembledPairSource>(clear, quiet) == values<Str>("56", "76", "-6", "-6"));
    CHECK(recover_seeded<DictSource>(quiet, quiet) == values<Str>("56", "56", "56", "56"));
    CHECK(recover_seeded<DictSource>(clear, quiet) == values<Str>("56", "76", "-6", "-6"));
}
