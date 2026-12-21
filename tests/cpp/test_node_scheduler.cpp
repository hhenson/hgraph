// Unit tests for the NodeScheduler value/view split.
//
// NodeSchedulerState is the persistent per-node footprint; NodeScheduler is the
// on-demand borrowing view that carries the behaviour. These tests drive the
// view directly against a standalone state (with a null graph, so scheduling
// only mutates the state and does not try to re-arm a graph) to pin the full
// 2603-aligned interface: schedule (absolute / delta / tagged / immediate),
// query (is_scheduled / next_scheduled_time / has_tag / tag_time), cancel
// (pop_tag / un_schedule / reset), the post-eval advance, and the throw paths
// (missing state and wall-clock fallback without realtime support).

#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/lifecycle_observer.h>
#include <hgraph/util/date_time.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <array>
#include <span>
#include <stdexcept>
#include <vector>

namespace
{
    using namespace hgraph;

    const DateTime           base = MIN_ST;  // MIN_ST is runtime-initialised
    constexpr TimeDelta one  = TimeDelta{1};

    struct SchedulerDrainNode
    {
        static void eval(In<"count", TS<Int>> count, NodeScheduler scheduler,
                         State<Int> fired, Out<TS<Int>> out)
        {
            if (count.modified())
            {
                for (Int i = 1; i <= count.value(); ++i) { scheduler.schedule(MIN_TD * i); }
                out.set(Int{0});
            }
            else if (scheduler.is_scheduled_now())
            {
                fired.set(fired.get() + 1);
                out.set(fired.get());
            }
        }
    };

    template <bool CancelNext>
    struct PendingWakeNode
    {
        static void start(NodeScheduler scheduler)
        {
            for (const Int offset : {1, 3, 5}) { scheduler.schedule(offset * MIN_TD); }
        }

        static void eval(In<"pulse", TS<Int>> pulse, NodeScheduler scheduler, Out<TS<Int>> out)
        {
            if constexpr (CancelNext)
            {
                if (scheduler.now() == MIN_ST + MIN_TD) { scheduler.un_schedule(); }
            }
            if (scheduler.is_scheduled_now())
            {
                out.set(scheduler.is_scheduled() ? (scheduler.next_scheduled_time() - MIN_ST) / MIN_TD : -1);
            }
            else if (pulse.modified()) { out.set(-2); }  // an independent input
        }
    };

    // hgraph#2001: a single-shot wake requested before an input-driven
    // evaluation must still fire. The input ticks at offsets 0 and 1; the wake
    // is for offset 3, so both input evaluations come first.
    template <bool FromStart>
    struct SingleShotAcrossInputNode
    {
        static void start(SingleShotScheduler scheduler)
        {
            if constexpr (FromStart) { CHECK(scheduler.schedule(TimeDelta{MIN_TD * 3})); }
        }

        static void eval(In<"ts", TS<Int>> ts, SingleShotScheduler scheduler, Out<TS<Int>> out)
        {
            if (ts.modified())
            {
                if constexpr (!FromStart)
                {
                    if (ts.value() == 10) { CHECK(scheduler.schedule(MIN_ST + MIN_TD * 3)); }
                }
                out.set(ts.value());
            }
            else { out.set(Int{-1}); }  // the single-shot wake
        }
    };

    // A start-cycle single-shot request is a plain graph mark, not a pending
    // scheduler delivery: the first eval does not see is_scheduled_now.
    struct StartCycleSingleShotNode
    {
        static void start(SingleShotScheduler single) { CHECK(single.schedule_now()); }

        static void eval(NodeScheduler scheduler, Out<TS<Int>> out)
        {
            out.set(scheduler.is_scheduled_now() ? Int{1} : Int{0});
        }
    };

    // A start-cycle single-shot mark followed, still in start, by a future
    // request (single-shot or NodeScheduler): both wakes fire.
    template <bool ViaNodeScheduler>
    struct StartCycleThenFutureNode
    {
        static void start(SingleShotScheduler single, NodeScheduler scheduler)
        {
            CHECK(single.schedule_now());
            if constexpr (ViaNodeScheduler) { CHECK(scheduler.schedule(MIN_TD * 3)); }
            else { CHECK(single.schedule(MIN_TD * 3)); }
        }

        static void eval(State<Int> fired, Out<TS<Int>> out)
        {
            fired.set(fired.get() + 1);
            out.set(fired.get());
        }
    };

    // hgraph#2001: a source that asks for a time that is not in the future is
    // told so instead of silently waiting for ever.
    struct PastWakeSource
    {
        static constexpr bool schedule_on_start = true;

        static void eval(NodeScheduler scheduler, SingleShotScheduler single, State<Int> ticks, Out<TS<Int>> out)
        {
            ticks.set(ticks.get() + 1);
            // Bit 0: the current time; bit 1: a past time; bit 2: a past
            // single-shot time; bit 3: the future wake that keeps it going.
            Int report = 0;
            if (!scheduler.schedule(scheduler.now())) { report |= 1; }
            if (!scheduler.schedule(scheduler.now() - MIN_TD, std::string{"past"})) { report |= 2; }
            if (!single.schedule_now()) { report |= 4; }
            if (ticks.get() < 2 && scheduler.schedule(MIN_TD)) { report |= 8; }
            out.set(report);
        }
    };

    struct WithdrawWakeSource
    {
        static constexpr bool schedule_on_start = true;

        static void eval(NodeView node, NodeScheduler scheduler, Scalar<"action", Str> action,
                         Scalar<"independent", Int> independent, Out<TS<Int>> out)
        {
            const auto offset = (scheduler.now() - MIN_ST) / MIN_TD;
            const bool replace = action.value() == "replace";
            if (offset == 0)
            {
                const auto original = scheduler.now() + MIN_TD * 3;
                REQUIRE(scheduler.schedule(original, "alarm"));
                REQUIRE(scheduler.has_tag("alarm"));
                REQUIRE(scheduler.tag_time("alarm") == original);
                if (independent.value() > 0)
                {
                    node.graph().schedule_node(node.node_index(), scheduler.now() + MIN_TD * independent.value());
                }
                if (replace) { REQUIRE(scheduler.schedule(MIN_TD * 5, "alarm")); }
                else if (action.value() == "pop") { CHECK(scheduler.pop_tag("alarm") == original); }
                else if (action.value() == "tag") { scheduler.un_schedule("alarm"); }
                else if (action.value() == "next") { scheduler.un_schedule(); }
                else { scheduler.reset(); }
            }
            const auto deadline = MIN_ST + MIN_TD * 5;
            CHECK(scheduler.has_tag("alarm") == (replace && offset <= 5));
            CHECK(scheduler.tag_time("alarm") == (replace && offset <= 5 ? deadline : MIN_DT));
            CHECK(scheduler.tag_is_scheduled_now("alarm") == (replace && offset == 5));
            CHECK(scheduler.is_scheduled_now() == (replace && offset == 5));
            CHECK(scheduler.next_scheduled_time() == (replace && offset < 5 ? deadline : MIN_DT));
            out.set(offset);
        }
    };

    struct ReplaceStartWakeSource
    {
        static void start(NodeScheduler scheduler)
        {
            REQUIRE(scheduler.schedule(scheduler.now(), "alarm"));
            REQUIRE(scheduler.schedule(MIN_TD * 2, "alarm"));
        }

        static void eval(NodeScheduler scheduler, Out<TS<Int>> out)
        {
            CHECK(scheduler.tag_is_scheduled_now("alarm"));
            out.set((scheduler.now() - MIN_ST) / MIN_TD);
        }
    };

    struct AlarmTrigger
    {
        static constexpr bool schedule_on_start = true;
        static void eval(Out<TS<Int>> out) { out.set(Int{1}); }
    };

    struct AlarmOnInput
    {
        static void eval(In<"trigger", TS<Int>> trigger, NodeScheduler scheduler, Out<TS<Int>> out)
        {
            if (trigger.modified()) { REQUIRE(scheduler.schedule(MIN_TD * 3, "alarm")); }
            out.set((scheduler.now() - MIN_ST) / MIN_TD);
        }
    };

    struct InspectAlarmAfterNode : LifecycleObserver
    {
        std::vector<std::pair<DateTime, DateTime>> observations;

        void on_after_node_evaluation(const NodeView &node) override
        {
            if (!node.has_scheduler()) { return; }
            const auto graph = node.graph();
            observations.emplace_back(graph.evaluation_time(), graph.node_scheduled_time(node.node_index()));
        }
    };

    NodeBuilder record_schedule_callbacks(std::vector<DateTime> &calls, bool uses_scheduler,
                                          std::span<GraphView> children = {})
    {
        NodeTypeMetaData schema;
        schema.display_name = uses_scheduler ? "record_child_alarm" : "record_parent_wake";
        schema.node_kind = NodeKind::PullSource;
        schema.output_schema = ts_type<TS<Int>>();
        schema.uses_scheduler = uses_scheduler;
        NodeCallbacks callbacks;
        callbacks.evaluate = [&calls, children](const NodeView &, DateTime now) {
            calls.push_back(now);
            for (const auto &child : children)
                if (child.next_scheduled_time() == now) { REQUIRE(child.evaluate(now)); }
        };
        return NodeBuilder::native(std::move(schema), std::move(callbacks));
    }
}  // namespace

TEST_CASE("node scheduler: withdrawing an alarm preserves independent graph wakes", "[scheduler]")
{
    using testing::values;
    auto run = [](const Str &action, Int independent) {
        return testing::eval_node<WithdrawWakeSource>(arg<"action">(action), arg<"independent">(independent));
    };
    CHECK_OUTPUT(run("replace", 0), values<Int>(0, std::nullopt, std::nullopt, std::nullopt, std::nullopt, 5));
    CHECK_OUTPUT(run("replace", 3), values<Int>(0, std::nullopt, std::nullopt, 3, std::nullopt, 5));
    CHECK_OUTPUT(run("replace", 6), values<Int>(0, std::nullopt, std::nullopt, std::nullopt, std::nullopt, 5, 6));
    for (const char *action : {"pop", "tag", "next", "reset"})
    {
        CAPTURE(action);
        CHECK_OUTPUT(run(action, 0), values<Int>(0));
        CHECK_OUTPUT(run(action, 3), values<Int>(0, std::nullopt, std::nullopt, 3));
        CHECK_OUTPUT(run(action, 5), values<Int>(0, std::nullopt, std::nullopt, std::nullopt, std::nullopt, 5));
    }
}

TEST_CASE("node scheduler: replacing a tagged start-cycle alarm withdraws the first wake", "[scheduler]")
{
    CHECK_OUTPUT(testing::eval_node<ReplaceStartWakeSource>(), testing::values<Int>(std::nullopt, std::nullopt, 2));
}

TEST_CASE("node scheduler: after-evaluation mutations preserve the next live deadline", "[scheduler]")
{
    const auto original = base + MIN_TD * 3;
    const auto replacement = base + MIN_TD * 5;
    for (const bool cancel : {false, true})
    {
        CAPTURE(cancel);
        InspectAlarmAfterNode observer;
        GraphBuilder graph_builder;
        graph_builder.add_node(NodeBuilder{}.implementation<AlarmTrigger>())
            .add_node(NodeBuilder{}.implementation<AlarmOnInput>())
            .add_edge(GraphEdge{.source_node = 0, .target_node = 1, .target_path = {0}});
        GraphExecutorBuilder builder;
        auto executor = builder.graph_builder(std::move(graph_builder)).mode(GraphExecutorMode::ExternallyDriven)
            .end_time(base + MIN_TD * 10).add_lifecycle_observer(&observer).make_executor();
        const auto engine = executor.view();
        engine.start_external(base);
        const auto graph = engine.graph();
        REQUIRE(graph.next_scheduled_time() == base);
        engine.engine_control().add_after_evaluation_notification([&] {
            const auto node = graph.node_at(1);
            NodeScheduler scheduler{node.scheduler_state(), node.graph_value(), node.node_index(), base};
            REQUIRE(scheduler.tag_time("alarm") == original);
            if (cancel) { scheduler.un_schedule("alarm"); }
            else { REQUIRE(scheduler.schedule(replacement, "alarm")); }
        });

        REQUIRE(engine.step(base));
        REQUIRE(graph.next_scheduled_time() == (cancel ? MAX_DT : replacement));
        REQUIRE(observer.observations == std::vector{std::pair{base, original}});
        if (!cancel)
        {
            REQUIRE(engine.step(replacement));
            CHECK(observer.observations.back() == std::pair{replacement, MIN_DT});
        }
        CHECK(observer.observations.size() == (cancel ? 1 : 2));
        CHECK(graph.next_scheduled_time() == MAX_DT);
        engine.stop_external();
    }
}

TEST_CASE("node scheduler: idle child withdrawal preserves parent and sibling wakes", "[scheduler]")
{
    const auto original = base + MIN_TD * 3;
    const auto replacement = base + MIN_TD * 5;
    for (const bool cancel : {false, true})
    {
        // Exercise each source of independent work and the scheduler-only case.
        for (const bool parent_wake : {false, true})
        for (const bool sibling_wake : {false, true})
        {
            CAPTURE(cancel, parent_wake, sibling_wake);
            std::vector<DateTime> parent_calls, child_calls, sibling_calls;
            std::array<GraphView, 2> children;
            GraphBuilder graph_builder;
            graph_builder.add_node(record_schedule_callbacks(parent_calls, false, children));
            GraphExecutorBuilder builder;
            auto executor = builder.graph_builder(std::move(graph_builder)).mode(GraphExecutorMode::ExternallyDriven)
                .end_time(base + MIN_TD * 10).make_executor();
            const auto engine = executor.view();
            engine.start_external(base);
            const auto graph = engine.graph();
            const auto owner = graph.node_at(0);
            GraphBuilder child_builder, sibling_builder;
            child_builder.add_node(record_schedule_callbacks(child_calls, true));
            sibling_builder.add_node(record_schedule_callbacks(sibling_calls, true));
            auto child = child_builder.make_nested_graph(owner.pointer());
            auto sibling = sibling_builder.make_nested_graph(owner.pointer());
            children = {child.view(), sibling.view()};
            for (const auto &nested : children) { nested.start(base); }
            const auto alarm_node = children[0].node_at(0);
            const auto sibling_node = children[1].node_at(0);
            NodeScheduler alarm{alarm_node.scheduler_state(), &child, 0, base};
            NodeScheduler sibling_alarm{sibling_node.scheduler_state(), &sibling, 0, base};

            REQUIRE(alarm.schedule(original, "alarm"));
            REQUIRE(graph.next_scheduled_time() == original);
            if (parent_wake) { graph.schedule_node(owner.node_index(), original); }
            if (sibling_wake) { REQUIRE(sibling_alarm.schedule(original, "sibling")); }
            if (cancel) { alarm.un_schedule("alarm"); }
            else { REQUIRE(alarm.schedule(replacement, "alarm")); }
            const auto next = cancel ? MAX_DT : replacement;
            REQUIRE(children[0].next_scheduled_time() == next);
            REQUIRE(graph.next_scheduled_time() == (parent_wake || sibling_wake ? original : next));

            std::vector<DateTime> expected_parent;
            if (parent_wake || sibling_wake)
            {
                REQUIRE(engine.step(original));
                expected_parent.push_back(original);
            }
            if (!cancel)
            {
                REQUIRE(engine.step(replacement));
                expected_parent.push_back(replacement);
            }
            CHECK(parent_calls == expected_parent);
            CHECK(child_calls == (cancel ? std::vector<DateTime>{} : std::vector{replacement}));
            CHECK(sibling_calls == (sibling_wake ? std::vector{original} : std::vector<DateTime>{}));
            CHECK(graph.next_scheduled_time() == MAX_DT);
            for (const auto &nested : children) { nested.stop(); }
            engine.stop_external();
        }
    }
}

TEST_CASE("node scheduler: a default (state-less) view is empty and refuses mutation")
{
    NodeScheduler sched;  // no state, no graph

    CHECK_FALSE(sched.is_scheduled());
    CHECK_FALSE(sched.is_scheduled_now());
    CHECK(sched.next_scheduled_time() == MIN_DT);
    CHECK_FALSE(sched.has_tag("x"));
    CHECK(sched.tag_time("x", base) == base);

    // Mutating operations require live state and must throw rather than no-op.
    CHECK_THROWS_AS(sched.schedule(base + one), std::logic_error);
    CHECK_THROWS_AS(sched.pop_tag("x"), std::logic_error);
    CHECK_THROWS_AS(sched.un_schedule(), std::logic_error);
    CHECK_THROWS_AS(sched.un_schedule("x"), std::logic_error);
    CHECK_THROWS_AS(sched.reset(), std::logic_error);
}

TEST_CASE("node scheduler: absolute and delta schedules track the earliest pending time")
{
    NodeSchedulerState state;
    NodeScheduler      sched{state, nullptr, 0, base};

    sched.schedule(base + TimeDelta{5});
    CHECK(sched.is_scheduled());
    CHECK(sched.next_scheduled_time() == base + TimeDelta{5});
    CHECK_FALSE(sched.is_scheduled_now());  // 5 ticks in the future

    // A delta is measured from the current evaluation time; the earlier event wins.
    sched.schedule(TimeDelta{3});
    CHECK(sched.next_scheduled_time() == base + TimeDelta{3});

    // Scheduling in the past / current cycle is ignored.
    sched.schedule(base);
    sched.schedule(base - one);
    CHECK(sched.next_scheduled_time() == base + TimeDelta{3});
}

TEST_CASE("node scheduler: a tag replaces its prior event and can be queried and popped")
{
    NodeSchedulerState state;
    NodeScheduler      sched{state, nullptr, 0, base};

    sched.schedule(base + TimeDelta{10}, "alarm");
    CHECK(sched.has_tag("alarm"));
    CHECK(sched.tag_time("alarm") == base + TimeDelta{10});

    // Re-scheduling the same tag moves it (does not add a second event).
    sched.schedule(base + TimeDelta{20}, "alarm");
    CHECK(sched.tag_time("alarm") == base + TimeDelta{20});
    CHECK(sched.next_scheduled_time() == base + TimeDelta{20});

    // pop_tag returns the time and removes both the event and the tag.
    CHECK(sched.pop_tag("alarm") == base + TimeDelta{20});
    CHECK_FALSE(sched.has_tag("alarm"));
    CHECK_FALSE(sched.is_scheduled());

    // popping an unknown tag returns the supplied default.
    CHECK(sched.pop_tag("missing", base + one) == base + one);
}

TEST_CASE("node scheduler: invalid tagged replacement leaves the previous event intact")
{
    NodeSchedulerState state;
    NodeScheduler      sched{state, nullptr, 0, base};

    sched.schedule(base + TimeDelta{10}, "alarm");

    sched.schedule(base, "alarm");
    CHECK(sched.has_tag("alarm"));
    CHECK(sched.tag_time("alarm") == base + TimeDelta{10});
    CHECK(sched.next_scheduled_time() == base + TimeDelta{10});

    sched.schedule(base - one, "alarm");
    CHECK(sched.has_tag("alarm"));
    CHECK(sched.tag_time("alarm") == base + TimeDelta{10});
    CHECK(sched.pop_tag("alarm") == base + TimeDelta{10});
}

TEST_CASE("node scheduler: start-time view can schedule the current cycle but not earlier")
{
    NodeSchedulerState state;
    NodeScheduler      sched{state, nullptr, 0, base, /*started=*/false};

    sched.schedule(base, "source");
    CHECK(sched.has_tag("source"));
    CHECK(sched.tag_time("source") == base);
    CHECK(sched.next_scheduled_time() == base);
    CHECK(sched.tag_is_scheduled_now("source"));

    sched.schedule(base - one, "source");
    CHECK(sched.has_tag("source"));
    CHECK(sched.tag_time("source") == base);
}

TEST_CASE("node scheduler: is_scheduled_now is true only when the earliest event is exactly now")
{
    NodeSchedulerState state;
    {
        NodeScheduler sched{state, nullptr, 0, base};
        sched.schedule(base + TimeDelta{3}, "tick");
    }

    // A view before the event: pending but not due this cycle.
    NodeScheduler before{state, nullptr, 0, base};
    CHECK(before.is_scheduled());
    CHECK_FALSE(before.is_scheduled_now());
    CHECK_FALSE(before.tag_is_scheduled_now("tick"));

    // A view positioned exactly at the event time (as the engine would be when it
    // fires the node): scheduled for this cycle. Matches Python's `== now`.
    NodeScheduler at_event{state, nullptr, 0, base + TimeDelta{3}};
    CHECK(at_event.is_scheduled_now());
    CHECK(at_event.tag_is_scheduled_now("tick"));
}

TEST_CASE("node scheduler: un_schedule cancels a tag or the earliest event; reset clears all")
{
    NodeSchedulerState state;
    NodeScheduler      sched{state, nullptr, 0, base};

    sched.schedule(base + TimeDelta{5}, "a");
    sched.schedule(base + TimeDelta{8}, "b");

    sched.un_schedule("a");  // cancel by tag
    CHECK_FALSE(sched.has_tag("a"));
    CHECK(sched.next_scheduled_time() == base + TimeDelta{8});

    sched.schedule(base + TimeDelta{3}, "c");
    sched.un_schedule();  // cancel the earliest (c at +3)
    CHECK_FALSE(sched.has_tag("c"));
    CHECK(sched.next_scheduled_time() == base + TimeDelta{8});

    sched.reset();
    CHECK_FALSE(sched.is_scheduled());
    CHECK_FALSE(sched.has_tag("b"));
}

TEST_CASE("node scheduler: advance consumes fired events up to the current time")
{
    NodeSchedulerState state;
    {
        NodeScheduler sched{state, nullptr, 0, base};
        sched.schedule(base + TimeDelta{2}, "early");
        sched.schedule(base + TimeDelta{5}, "late");
    }

    // A later view (now = base+2) consumes the fired "early" event and leaves "late".
    NodeScheduler at_two{state, nullptr, 0, base + TimeDelta{2}};
    at_two.advance();
    CHECK_FALSE(at_two.has_tag("early"));
    CHECK(at_two.has_tag("late"));
    CHECK(at_two.next_scheduled_time() == base + TimeDelta{5});

    // A view past all events consumes everything.
    NodeScheduler at_ten{state, nullptr, 0, base + TimeDelta{10}};
    at_ten.advance();
    CHECK_FALSE(at_ten.is_scheduled());
}

TEST_CASE("node scheduler: multiple untagged events accumulate and advance in time order")
{
    NodeSchedulerState state;
    {
        NodeScheduler sched{state, nullptr, 0, base};
        sched.schedule(base + TimeDelta{4});  // untagged
        sched.schedule(base + TimeDelta{2});  // untagged, earlier
        // Untagged schedules accumulate (they are not indexed by tag, so they do
        // not overwrite each other); the earliest wins.
        CHECK(sched.next_scheduled_time() == base + TimeDelta{2});
    }

    // Consume the first untagged event; the later one survives intact.
    NodeScheduler at_two{state, nullptr, 0, base + TimeDelta{2}};
    at_two.advance();
    CHECK(at_two.is_scheduled());
    CHECK(at_two.next_scheduled_time() == base + TimeDelta{4});

    // A tagged event coexisting with untagged ones is still queryable by tag.
    at_two.schedule(base + TimeDelta{6}, "named");
    CHECK(at_two.has_tag("named"));
    CHECK(at_two.tag_time("named") == base + TimeDelta{6});
    NodeScheduler at_five{state, nullptr, 0, base + TimeDelta{5}};
    at_five.advance();  // consumes the +4 untagged, leaves the +6 tag
    CHECK(at_five.has_tag("named"));
    CHECK(at_five.next_scheduled_time() == base + TimeDelta{6});
}

TEST_CASE("node scheduler: identical schedules collapse to one event and the store stays ordered")
{
    // The pending-event store is a sorted, unique vector (not a std::set); the
    // scheduler API must keep both invariants across interleaved inserts,
    // tagged replacement and cancellation.
    NodeSchedulerState state;
    {
        NodeScheduler sched{state, nullptr, 0, base};
        sched.schedule(base + TimeDelta{3});
        sched.schedule(base + TimeDelta{3});  // identical untagged event: not duplicated
        sched.schedule(base + TimeDelta{1});
        sched.schedule(base + TimeDelta{2}, "b");
        sched.schedule(base + TimeDelta{2}, "a");  // same time, different tag: distinct
        sched.schedule(base + TimeDelta{2}, "a");  // re-arming an identical tag: no-op
        REQUIRE(state.events.size() == 4);
        CHECK(std::is_sorted(state.events.begin(), state.events.end()));
        CHECK(state.events.front() == NodeSchedulerState::Event{base + TimeDelta{1}, std::nullopt});
        CHECK(state.events.back() == NodeSchedulerState::Event{base + TimeDelta{3}, std::nullopt});
        CHECK(sched.next_scheduled_time() == base + TimeDelta{1});

        // Moving a tag re-sorts it; cancelling a tag removes exactly its event.
        sched.schedule(base + TimeDelta{5}, "a");
        CHECK(std::is_sorted(state.events.begin(), state.events.end()));
        CHECK(state.events.back() == NodeSchedulerState::Event{base + TimeDelta{5}, "a"});
        sched.un_schedule("b");
        REQUIRE(state.events.size() == 3);
        CHECK(std::is_sorted(state.events.begin(), state.events.end()));
        CHECK_FALSE(sched.has_tag("b"));
    }

    // Advancing past every pending time drains the store exactly once.
    NodeScheduler at_five{state, nullptr, 0, base + TimeDelta{5}};
    at_five.advance();
    CHECK_FALSE(at_five.is_scheduled());
    CHECK(state.events.empty());
    CHECK(state.tags.empty());
}

TEST_CASE("node scheduler: draining many deadlines moves only a linear number of survivors")
{
    constexpr Int count = 4096;
    NodeSchedulerState state;
    NodeScheduler sched{state, nullptr, 0, base};
    for (Int i = 1; i <= count; ++i) { sched.schedule(base + one * i); }
    const auto capacity = state.events.capacity();
    std::size_t moved = 0;
    for (Int i = 1; i <= count; ++i)
    {
        const auto pending_before = state.pending_events();
        const auto *first = pending_before.data();
        NodeScheduler at_event{state, nullptr, 0, base + one * i};
        REQUIRE(at_event.is_scheduled_now());
        at_event.advance();
        REQUIRE(state.pending_events().size() == static_cast<std::size_t>(count - i));
        if (!state.pending_events().empty())
        {
            if (state.events_head == 0) { moved += state.pending_events().size(); }
            else { CHECK(state.pending_events().data() == first + 1); }
            CHECK(at_event.next_scheduled_time() == base + one * (i + 1));
        }
    }
    CHECK(moved < static_cast<std::size_t>(count));
    CHECK(state.events.empty());
    CHECK(state.events.capacity() == capacity);

    // The common one-event re-arming path reuses that allocation after draining.
    for (Int i = 1; i <= 100; ++i)
    {
        sched.schedule(base + one * i);
        sched.un_schedule();
        CHECK(state.events_head == 0);
        CHECK(state.events.capacity() == capacity);
    }
}

TEST_CASE("node scheduler: a consumed prefix survives insertion cancellation and checkpointing")
{
    NodeSchedulerState state;
    NodeScheduler sched{state, nullptr, 0, base};
    for (Int i = 1; i <= 8; ++i) { sched.schedule(base + one * i, std::to_string(i)); }
    NodeScheduler at_two{state, nullptr, 0, base + one * 2};
    at_two.advance();
    REQUIRE(state.events_head == 2);
    CHECK_FALSE(at_two.has_tag("1"));
    CHECK_FALSE(at_two.has_tag("2"));
    // Even a checkpoint cut before the consumed prefix must not revive it.
    const auto image = at_two.capture_checkpoint(base);
    REQUIRE(image.events.size() == 6);
    CHECK(image.events.front().first == base + one * 3);
    NodeSchedulerState restored;
    NodeScheduler recovered{restored, nullptr, 0, base + one * 3};
    recovered.restore_checkpoint(image);
    CHECK(recovered.is_scheduled_now());
    CHECK(restored.events_head == 0);
    CHECK_FALSE(recovered.has_tag("1"));

    sched.schedule(base + one * 3);  // insert before the live tagged event
    sched.schedule(base + one * 3);  // duplicate untagged event
    REQUIRE(state.pending_events().size() == 7);
    CHECK_FALSE(state.pending_events().front().second.has_value());
    sched.un_schedule();
    CHECK(sched.pop_tag("4") == base + one * 4);
    sched.schedule(base + one * 9, "5");  // replace a non-front event
    CHECK(std::is_sorted(state.pending_events().begin(), state.pending_events().end()));
    CHECK(sched.tag_time("5") == base + one * 9);
    sched.un_schedule("3");
    CHECK(sched.next_scheduled_time() == base + one * 6);
    NodeScheduler at_nine{state, nullptr, 0, base + one * 9};
    at_nine.advance();
    CHECK(state.pending_events().empty());
    CHECK(state.tags.empty());
    CHECK(state.events_head == 0);
}

TEST_CASE("node scheduler: reset clears a consumed prefix before reuse")
{
    NodeSchedulerState state;
    NodeScheduler sched{state, nullptr, 0, base};
    for (Int i = 1; i <= 8; ++i) { sched.schedule(base + one * i); }
    sched.un_schedule();
    REQUIRE(state.events_head == 1);
    const auto capacity = state.events.capacity();
    sched.reset();
    CHECK(state.events_head == 0);
    CHECK(state.events.capacity() == capacity);
    CHECK_FALSE(sched.is_scheduled());
    sched.schedule(base + one, "reused");
    CHECK(sched.next_scheduled_time() == base + one);
    CHECK(sched.has_tag("reused"));
}

TEST_CASE("node scheduler: many pending alarms fire through public node evaluation")
{
    constexpr Int count = 1024;
    const auto result = testing::eval_node<SchedulerDrainNode>({count});
    REQUIRE(result.size() == static_cast<std::size_t>(count + 1));
    for (Int i = 0; i <= count; ++i) { CHECK(result[static_cast<std::size_t>(i)] == i); }
}

TEST_CASE("node scheduler: a delivered wake observes and can cancel only later pending times")
{
    using testing::values;
    const auto pulse = values<Int>(0, std::nullopt, std::nullopt, 3);
    CHECK_OUTPUT(testing::eval_node<PendingWakeNode<false>>(pulse), values<Int>(-2, 3, std::nullopt, 5, std::nullopt, -1));
    CHECK_OUTPUT(testing::eval_node<PendingWakeNode<true>>(pulse), values<Int>(-2, 5, std::nullopt, -2, std::nullopt, -1));
    CHECK_OUTPUT(testing::eval_node<PendingWakeNode<true>>({0}), values<Int>(-2, 5, std::nullopt, std::nullopt, std::nullopt, -1));
}

TEST_CASE("node scheduler: all simultaneous deliveries are distinct from future tagged and untagged requests")
{
    NodeSchedulerState state;
    NodeScheduler start{state, nullptr, 0, base, false};
    start.schedule(base, "a");
    start.schedule(base, "b");
    start.schedule(base);
    start.schedule(base + one, "next");
    start.schedule(base + one * 2);
    REQUIRE(start.next_scheduled_time() == base);

    NodeScheduler now{state, nullptr, 0, base};
    REQUIRE(now.tag_is_scheduled_now("a"));
    REQUIRE(now.tag_is_scheduled_now("b"));
    REQUIRE(now.next_scheduled_time() == base + one);
    now.un_schedule();
    CHECK_FALSE(now.has_tag("next"));
    CHECK(now.tag_is_scheduled_now("b"));
    CHECK(now.next_scheduled_time() == base + one * 2);
    now.un_schedule("b");
    CHECK(now.is_scheduled_now());
    now.schedule(base + 3 * one, "a");
    now.advance();
    CHECK(now.tag_time("a") == base + 3 * one);
    CHECK_FALSE(now.is_scheduled_now());

    NodeScheduler last{state, nullptr, 0, base + 2 * one};
    last.reset();
    CHECK(last.is_scheduled_now());
    CHECK_FALSE(last.is_scheduled());
    CHECK(last.next_scheduled_time() == MIN_DT);
    last.advance();
    CHECK(state.pending_events().empty());
}

TEST_CASE("node scheduler: wall-clock alarms fall back to graph time in simulation")
{
    NodeSchedulerState state;
    NodeScheduler      sched{state, nullptr, 0, base};

    CHECK(sched.scheduling_time(/*on_wall_clock=*/true) == base);
    sched.schedule(base + one, "wc", /*on_wall_clock=*/true);
    CHECK(sched.tag_time("wc") == base + one);
    sched.schedule(one * 2, "wc", /*on_wall_clock=*/true);
    CHECK(sched.tag_time("wc") == base + one * 2);

    state = {};
    NodeScheduler realtime{state,
                           nullptr,
                           0,
                           base,
                           /*started=*/true,
                           EvaluationClockView{},
                           /*supports_wall_clock=*/true};

    realtime.schedule(base + one, "wc", /*on_wall_clock=*/true);
    CHECK(realtime.has_tag("wc"));
    CHECK(realtime.tag_time("wc") == base + one);

    realtime.schedule(one * 2, "wc", /*on_wall_clock=*/true);
    CHECK(realtime.tag_time("wc") == base + one * 2);
}

TEST_CASE("node scheduler: checkpoint rebuilds tag indexes and rejects malformed images", "[checkpoint][scheduler]")
{
    NodeSchedulerState state;
    NodeScheduler scheduler{state, nullptr, 0, base};
    scheduler.schedule(one, "replaced");
    scheduler.schedule(one * 3, "replaced");
    scheduler.schedule(one * 2);
    scheduler.schedule(one * 2, "same-time");
    scheduler.schedule(one * 4, "cancelled");
    scheduler.un_schedule("cancelled");
    const auto image = scheduler.capture_checkpoint(base + one);
    REQUIRE(image.events.size() == 3);
    NodeSchedulerState restored;
    NodeScheduler recovered{restored, nullptr, 0, base + one * 2};
    recovered.restore_checkpoint(image);
    CHECK(recovered.is_scheduled_now());
    CHECK(recovered.tag_time("replaced") == base + one * 3);
    CHECK(recovered.pop_tag("same-time") == base + one * 2);
    recovered.advance();
    CHECK(recovered.next_scheduled_time() == base + one * 3);
    auto malformed = image;
    malformed.events.push_back(image.events.back());
    CHECK_THROWS(recovered.restore_checkpoint(malformed));
    CHECK(recovered.tag_time("replaced") == base + one * 3);
    malformed = image;
    malformed.events.emplace_back(base + one * 4, "replaced");
    CHECK_THROWS(recovered.restore_checkpoint(malformed));
    CHECK_THROWS(NodeScheduler::validate_checkpoint(image, base + one * 3));
    recovered.restore_checkpoint({});
    CHECK_FALSE(recovered.is_scheduled());
    CHECK(restored.tags.empty());
    // MAX_DT is accepted by ordinary scheduling and must round-trip too.
    scheduler.reset();
    scheduler.schedule(MAX_DT, "sentinel");
    recovered.restore_checkpoint(scheduler.capture_checkpoint(base));
    CHECK(recovered.tag_time("sentinel") == MAX_DT);
}

TEST_CASE("node scheduler: the empty string is a tag distinct from an untagged event", "[scheduler]")
{
    NodeSchedulerState state;
    NodeScheduler sched{state, nullptr, 0, base};

    CHECK(sched.schedule(base + one * 3));        // untagged
    CHECK(sched.schedule(base + one * 3, ""));    // the empty tag, at the same time
    REQUIRE(state.pending_events().size() == 2);  // two events, not one
    CHECK(sched.has_tag(""));
    CHECK(sched.tag_time("") == base + one * 3);

    // The empty tag is replaced like any other tag.
    CHECK(sched.schedule(base + one * 5, std::string{}));
    CHECK(sched.tag_time("") == base + one * 5);
    REQUIRE(state.pending_events().size() == 2);

    // Cancelling it leaves the untagged event alone.
    sched.un_schedule("");
    CHECK_FALSE(sched.has_tag(""));
    REQUIRE(state.pending_events().size() == 1);
    CHECK(sched.next_scheduled_time() == base + one * 3);

    // pop_tag finds it too, and advance consumes it.
    sched.schedule(base + one * 4, "");
    CHECK(sched.pop_tag("") == base + one * 4);
    CHECK_FALSE(sched.has_tag(""));
    sched.schedule(base + one * 4, "");
    NodeScheduler at_four{state, nullptr, 0, base + one * 4};
    at_four.advance();
    CHECK_FALSE(at_four.has_tag(""));
    CHECK_FALSE(at_four.is_scheduled());

    // The empty tag and an untagged event survive a checkpoint distinctly.
    NodeScheduler at_five{state, nullptr, 0, base + one * 5};
    at_five.schedule(base + one * 7);
    at_five.schedule(base + one * 7, "");
    const auto image = at_five.capture_checkpoint(base + one * 5);
    REQUIRE(image.events.size() == 2);
    CHECK_FALSE(image.events.front().second.has_value());
    CHECK(image.events.back().second == std::optional<std::string>{""});
    NodeSchedulerState restored;
    NodeScheduler recovered{restored, nullptr, 0, base + one * 6};
    recovered.restore_checkpoint(image);
    CHECK(recovered.tag_time("") == base + one * 7);
    recovered.un_schedule("");
    CHECK(recovered.next_scheduled_time() == base + one * 7);
    CHECK_FALSE(recovered.has_tag(""));
}

TEST_CASE("node scheduler: a wake that is not in the future is reported, not kept", "[scheduler]")
{
    NodeSchedulerState state;
    NodeScheduler sched{state, nullptr, 0, base + one * 10};

    CHECK_FALSE(sched.schedule(base + one * 10));        // the current time
    CHECK_FALSE(sched.schedule(base + one * 9));         // the past
    CHECK_FALSE(sched.schedule(TimeDelta{0}));           // a zero delta
    CHECK_FALSE(sched.schedule(-one));                   // a negative delta
    CHECK_FALSE(sched.is_scheduled());
    CHECK(sched.schedule(base + one * 11));

    // A dropped tagged request leaves the tag's earlier request in place.
    CHECK(sched.schedule(base + one * 12, "keep"));
    CHECK_FALSE(sched.schedule(base + one * 9, "keep"));
    CHECK(sched.tag_time("keep") == base + one * 12);
    CHECK_FALSE(sched.schedule(base + one * 9, "never"));
    CHECK_FALSE(sched.has_tag("never"));

    // During start the start time is allowed; only an earlier time is dropped.
    NodeSchedulerState starting_state;
    NodeScheduler starting{starting_state, nullptr, 0, base, /*started=*/false};
    CHECK(starting.schedule(base));
    CHECK_FALSE(starting.schedule(base - one));

    // A default view (no state) refuses as before; a default single-shot
    // view has nothing to schedule into and reports that.
    CHECK_FALSE(SingleShotScheduler{}.schedule(base + one));
    CHECK_FALSE(SingleShotScheduler{}.schedule_now());
}

TEST_CASE("node scheduler: a source learns that its past wake was dropped", "[scheduler]")
{
    // Cycle 0 (the start cycle) and cycle 1: every past request is reported
    // (1 | 2 | 4); cycle 0 also arms cycle 1 (8). Nothing else is pending.
    CHECK_OUTPUT(testing::eval_node<PastWakeSource>(), testing::values<Int>(1 | 2 | 4 | 8, 1 | 2 | 4));
}

TEST_CASE("single-shot scheduler: a wake survives an earlier input-driven evaluation", "[scheduler]")
{
    using testing::values;
    const auto ticks = values<Int>(10, 11);
    // The wake at offset 3 still fires after the inputs at offsets 0 and 1.
    CHECK_OUTPUT(testing::eval_node<SingleShotAcrossInputNode<true>>(ticks),
                 values<Int>(10, 11, std::nullopt, -1));
    CHECK_OUTPUT(testing::eval_node<SingleShotAcrossInputNode<false>>(ticks),
                 values<Int>(10, 11, std::nullopt, -1));
}

TEST_CASE("single-shot scheduler: a start-cycle request is not a scheduler delivery", "[scheduler]")
{
    CHECK_OUTPUT(testing::eval_node<StartCycleSingleShotNode>(), testing::values<Int>(0));
}

TEST_CASE("single-shot scheduler: a start-cycle mark survives a later future request in start", "[scheduler]")
{
    using testing::values;
    CHECK_OUTPUT(testing::eval_node<StartCycleThenFutureNode<false>>(), values<Int>(1, std::nullopt, std::nullopt, 2));
    CHECK_OUTPUT(testing::eval_node<StartCycleThenFutureNode<true>>(), values<Int>(1, std::nullopt, std::nullopt, 2));
}

TEST_CASE("node scheduler: failure cleanup retires skipped children without calling their observers (hgraph#2252)",
          "[scheduler]")
{
    // The owner fails at 1us before it evaluates either child. Cleanup keeps
    // each child's later alarm and calls no schedule observer, so one that
    // throws cannot end the process from noexcept cleanup.
    const auto first = base + MIN_TD;
    const auto sibling_next = base + MIN_TD * 2;
    const auto child_next = base + MIN_TD * 3;
    std::vector<DateTime> parent_calls, child_calls, sibling_calls;
    std::array<GraphView, 2> children;
    NodeTypeMetaData schema;
    schema.display_name = "failing_owner";
    schema.node_kind = NodeKind::PullSource;
    schema.output_schema = ts_type<TS<Int>>();
    NodeCallbacks callbacks;
    callbacks.evaluate = [&](const NodeView &, DateTime now) {
        parent_calls.push_back(now);
        if (now == first) { throw std::runtime_error("owner fails"); }
        for (const auto &child : children)
            if (child.next_scheduled_time() == now) { REQUIRE(child.evaluate(now)); }
    };
    GraphBuilder graph_builder;
    graph_builder.add_node(NodeBuilder::native(std::move(schema), std::move(callbacks)));
    GraphExecutorBuilder builder;
    auto executor = builder.graph_builder(std::move(graph_builder)).mode(GraphExecutorMode::ExternallyDriven)
        .end_time(base + MIN_TD * 10).make_executor();
    const auto engine = executor.view();
    engine.start_external(base);
    const auto graph = engine.graph();
    const auto owner = graph.node_at(0);
    GraphBuilder child_builder, sibling_builder;
    child_builder.add_node(record_schedule_callbacks(child_calls, true));
    sibling_builder.add_node(record_schedule_callbacks(sibling_calls, true));
    auto child = child_builder.make_nested_graph(owner.pointer());
    auto sibling = sibling_builder.make_nested_graph(owner.pointer());
    children = {child.view(), sibling.view()};
    for (const auto &nested : children) { nested.start(base); }
    NodeScheduler alarm{children[0].node_at(0).scheduler_state(), &child, 0, base};
    NodeScheduler sibling_alarm{children[1].node_at(0).scheduler_state(), &sibling, 0, base};
    REQUIRE(alarm.schedule(first, "first"));
    REQUIRE(alarm.schedule(child_next, "next"));
    REQUIRE(sibling_alarm.schedule(first, "first"));
    REQUIRE(sibling_alarm.schedule(sibling_next, "next"));
    int observed = 0;
    for (const auto &nested : children)
    {
        nested.set_child_schedule_observer(
            [](void *count, DateTime, bool) {
                ++*static_cast<int *>(count);
                throw std::runtime_error("observer fails");
            },
            &observed);
    }
    REQUIRE(graph.next_scheduled_time() == first);

    CHECK_THROWS_WITH(engine.step(first), Catch::Matchers::ContainsSubstring("owner fails"));
    graph.finish_failed_evaluation();
    CHECK(observed == 0);
    CHECK(children[0].next_scheduled_time() == child_next);
    CHECK(children[1].next_scheduled_time() == sibling_next);
    CHECK(graph.next_scheduled_time() == sibling_next);
    CHECK(NodeScheduler{children[0].node_at(0).scheduler_state(), &child, 0, first}.tag_time("next") == child_next);
    CHECK_FALSE(NodeScheduler{children[0].node_at(0).scheduler_state(), &child, 0, first}.has_tag("first"));
    CHECK(child_calls.empty());
    CHECK(sibling_calls.empty());
    for (const auto &nested : children) { nested.set_child_schedule_observer(nullptr, nullptr); }
    for (const auto &nested : children) { nested.stop(); }
    engine.stop_external();
}
