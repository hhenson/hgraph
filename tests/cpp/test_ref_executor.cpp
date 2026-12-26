#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/mock_runtime.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/types/generated.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/utils/counted_mutex.h>

#include <array>
#include <vector>
#include <catch2/catch_test_macros.hpp>

// User-visible REF ports through the full executor (closes the review gap:
// prior REF coverage was view/binding-level plus std operators). A
// user-authored node publishes ``Out<REF<TS<Int>>>`` retargeting between two
// INDEPENDENT upstream producers mid-run; an ordinary ``TS<Int>`` consumer
// follows the reference (REF-transparent input adaptation + alternative-store
// rebinds) across executor cycles.

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    struct RefSelector
    {
        static constexpr auto name = "ref_selector";

        static void eval(In<"pick_rhs", TS<Bool>> pick_rhs,
                         In<"lhs", TS<Int>, InputValidity::Unchecked> lhs,
                         In<"rhs", TS<Int>, InputValidity::Unchecked> rhs,
                         Out<REF<TS<Int>>> out)
        {
            if (!pick_rhs.modified()) { return; }  // retarget only on a selection change
            out.set(pick_rhs.value() ? rhs.reference() : lhs.reference());
        }
    };

    struct RefSelectGraph
    {
        [[maybe_unused]] static constexpr auto name = "ref_select_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> pick_rhs, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            // The REF<TS<Int>> port is consumed as a plain TS<Int> — the
            // REF-transparent binding dereferences whatever output the
            // reference currently designates.
            return wire<RefSelector>(w, pick_rhs, lhs, rhs).as<TS<Int>>();
        }
    };

    struct ForwardDowncastRefGraph
    {
        static constexpr auto name = "forward_downcast_ref_graph";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> source)
        {
            auto source_ref = source.template as<REF<TS<Int>>>();
            return wire<stdlib::downcast_ref, REF<TS<Int>>>(w, source_ref).template as<TS<Int>>();
        }
    };

    struct NestedStructuralRefProbe
    {
        static constexpr auto name = "nested_structural_ref_probe";

        static void eval(In<"refs", TSL<REF<TSL<TS<Int>, 2>>, 2>> refs,
                         Out<TS<Bool>> out)
        {
            const auto first = refs[0].value();
            const auto second = refs[1].value();
            const auto *target = schema_descriptor<TSL<TS<Int>, 2>>::ts_meta();
            out.set(first.is_non_peered() && second.is_non_peered() &&
                    time_series_schema_equivalent(first.target_schema(), target) &&
                    time_series_schema_equivalent(second.target_schema(), target) &&
                    first.items().size() == 2 && second.items().size() == 2);
        }
    };

    struct NestedStructuralRefGraph
    {
        static constexpr auto name = "nested_structural_ref_graph";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b,
                                      Port<TS<Int>> c, Port<TS<Int>> d)
        {
            auto lhs = stdlib::to_tsl<TSL<TS<Int>, 2>>(w, a, b);
            auto rhs = stdlib::to_tsl<TSL<TS<Int>, 2>>(w, c, d);
            auto refs = stdlib::to_tsl<TSL<TSL<TS<Int>, 2>, 2>>(w, lhs, rhs);
            return wire<NestedStructuralRefProbe>(w, refs);
        }
    };

    std::size_t   owned_export_evaluations{0};
    std::uint64_t pair_delta_locks{0};

    struct OwnedExportValue
    {
        static constexpr auto name = "owned_export_value";
        static void           eval(In<"value", TS<Int>, InputValidity::Unchecked> value, Out<TS<Int>> out) {
            ++owned_export_evaluations;
            if (value.valid() && value.modified()) { out.set(value.value()); }
        }
    };

    struct ExportReference
    {
        static constexpr auto name = "export_reference";
        static void           eval(In<"value", REF<TS<Int>>, InputValidity::Unchecked> value, Out<REF<TS<Int>>> out) {
            if (value.valid() && value.modified()) { out.set(value.value()); }
        }
    };

    struct ExportFirstOwned
    {
        static Port<REF<TS<Int>>> compose(Wiring &w, Port<TS<Int>> first, Port<TS<Int>>) {
            auto child = wire<OwnedExportValue>(w, first);
            return wire<ExportReference>(w, child.as<REF<TS<Int>>>());
        }
    };

    struct ExportSecondOwned
    {
        static Port<REF<TS<Int>>> compose(Wiring &w, Port<TS<Int>>, Port<TS<Int>> second) {
            auto child = wire<OwnedExportValue>(w, second);
            return wire<ExportReference>(w, child.as<REF<TS<Int>>>());
        }
    };

    struct FollowOwnedExport
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> first, Port<TS<Int>> second) {
            auto selected = wire<stdlib::switch_>(
                w, enabled, stdlib::switch_cases({{Value{true}, fn<ExportFirstOwned>()}, {Value{false}, fn<ExportSecondOwned>()}}),
                first, second);
            return wire<OwnedExportValue>(w, selected.as<TS<Int>>());
        }
    };

    struct HoldFirstExport
    {
        static void eval(In<"value", REF<TS<Int>>> value, State<Bool> captured, Out<REF<TS<Int>>> out) {
            if (!captured.get()) {
                captured.set(true);
                out.set(value.value());
            }
        }
    };

    struct ObserveHeldExport
    {
        static void eval(In<"held", TS<Int>, InputValidity::Unchecked> held, In<"step", TS<Int>> step, Out<TS<Int>> out) {
            if (step.modified()) { out.set(held.valid() ? held.value() : Int{-1}); }
        }
    };

    struct PublishSavedExportLater
    {
        static void eval(In<"held", REF<TS<Int>>, InputValidity::Unchecked> held, In<"step", TS<Int>> step,
                         Scalar<"begin", Int> begin, Out<REF<TS<Int>>> out) {
            if (step.modified() && step.value() >= begin.value() && held.valid()) { out.set(held.value()); }
        }
    };

    struct ObserveLateOwnedExport
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> first, Port<TS<Int>> second,
                                     Port<TS<Int>> step, Scalar<"begin", Int> begin) {
            auto selected = wire<stdlib::switch_>(
                w, enabled, stdlib::switch_cases({{Value{true}, fn<ExportFirstOwned>()}, {Value{false}, fn<ExportSecondOwned>()}}),
                first, second);
            auto held = wire<HoldFirstExport>(w, selected.as<REF<TS<Int>>>());
            auto late = wire<PublishSavedExportLater>(w, held, step, begin);
            return wire<ObserveHeldExport>(w, late.as<TS<Int>>(), step);
        }
    };

    struct ObserveOwnedExport
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> first, Port<TS<Int>> second,
                                     Port<TS<Int>> step) {
            auto selected = wire<stdlib::switch_>(
                w, enabled, stdlib::switch_cases({{Value{true}, fn<ExportFirstOwned>()}, {Value{false}, fn<ExportSecondOwned>()}}),
                first, second);
            auto held = wire<HoldFirstExport>(w, selected.as<REF<TS<Int>>>());
            return wire<ObserveHeldExport>(w, held.as<TS<Int>>(), step);
        }
    };

    std::vector<Int>    manual_values{};
    TimeSeriesReference manual_saved{};
    struct ReuseExportSource
    {
        static constexpr bool schedule_on_start = true;
        static void           eval(Out<TS<Int>> out) { out.set(Int{73}); }
    };
    struct SaveManualValue
    {
        static void eval(In<"value", TS<Int>> value) { manual_values.push_back(value.value()); }
    };
    struct SaveManualReference
    {
        static void eval(In<"held", REF<TS<Int>>> held) { manual_saved = held.value(); }
    };
    struct ManualObserveOwnedExport
    {
        static void compose(Wiring &w) {
            auto enabled  = wire<stdlib::replay_impl, TS<Bool>>(w, Str{"enabled"});
            auto first    = wire<stdlib::replay_impl, TS<Int>>(w, Str{"first"});
            auto second   = wire<stdlib::replay_impl, TS<Int>>(w, Str{"second"});
            auto step     = wire<stdlib::replay_impl, TS<Int>>(w, Str{"step"});
            auto selected = wire<stdlib::switch_>(
                w, enabled, stdlib::switch_cases({{Value{true}, fn<ExportFirstOwned>()}, {Value{false}, fn<ExportSecondOwned>()}}),
                first, second);
            auto held = wire<HoldFirstExport>(w, selected.as<REF<TS<Int>>>());
            wire<SaveManualReference>(w, held);
            wire<SaveManualValue>(w, wire<ObserveHeldExport>(w, held.as<TS<Int>>(), step));
        }
    };

    struct ExportFirstParent
    {
        static Port<REF<TS<Int>>> compose(Wiring &w, Port<TS<Int>> first, Port<TS<Int>>) {
            return wire<ExportReference>(w, first.as<REF<TS<Int>>>());
        }
    };

    struct ExportSecondParent
    {
        static Port<REF<TS<Int>>> compose(Wiring &w, Port<TS<Int>>, Port<TS<Int>> second) {
            return wire<ExportReference>(w, second.as<REF<TS<Int>>>());
        }
    };

    struct FollowHeldParentExport
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Int>> first, Port<TS<Int>> second) {
            auto selected = wire<stdlib::switch_>(
                w, enabled,
                stdlib::switch_cases({{Value{true}, fn<ExportFirstParent>()}, {Value{false}, fn<ExportSecondParent>()}}), first,
                second);
            return wire<OwnedExportValue>(w, wire<HoldFirstExport>(w, selected.as<REF<TS<Int>>>()).as<TS<Int>>());
        }
    };

    using ExportPair = UnNamedTSB<Field<"left", TS<Int>>, Field<"right", TS<Int>>>;
    struct ExportPairReference
    {
        static void eval(In<"value", REF<ExportPair>> value, Out<REF<ExportPair>> out) {
            if (value.modified()) { out.set(value.value()); }
        }
    };
    struct ExportDuplicatePair
    {
        static Port<REF<ExportPair>> compose(Wiring &w, Port<TS<Int>> left, Port<TS<Int>>) {
            return wire<ExportPairReference>(w, stdlib::to_tsb<ExportPair>(w, left, left));
        }
    };
    struct ExportSeparatePair
    {
        static Port<REF<ExportPair>> compose(Wiring &w, Port<TS<Int>> left, Port<TS<Int>> right) {
            return wire<ExportPairReference>(w, stdlib::to_tsb<ExportPair>(w, left, right));
        }
    };
    struct FollowPairRight
    {
        static void eval(In<"value", ExportPair, InputValidity::Unchecked> value, Out<TS<Int>> out) {
            const auto right = value.field<"right">();
            if (right.valid() && right.modified()) { out.set(right.value()); }
        }
    };
    struct ForwardPairDelta
    {
        static void eval(In<"value", TsVar<"S">, InputValidity::Unchecked> value, Out<TsVar<"S">> out) {
            const auto before = type_system_lock_count();
            if (value.modified() && value.valid()) { apply_delta(out, value.delta_value()); }
            pair_delta_locks += type_system_lock_count() - before;
        }
    };
    struct FollowChangedPairExport
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> duplicate_left, Port<TS<Int>> left, Port<TS<Int>> right) {
            auto selected = wire<stdlib::switch_>(
                w, duplicate_left,
                stdlib::switch_cases({{Value{true}, fn<ExportDuplicatePair>()}, {Value{false}, fn<ExportSeparatePair>()}}), left,
                right);
            return wire<FollowPairRight>(w, wire<ForwardPairDelta>(w, selected.as<ExportPair>()).as<ExportPair>());
        }
    };
    template <bool First> struct ExportOwnedPair
    {
        static Port<REF<ExportPair>> compose(Wiring &w, Port<TS<Bool>> duplicate_left, Port<TS<Int>> first_left,
                                             Port<TS<Int>> first_right, Port<TS<Int>> second_left, Port<TS<Int>> second_right) {
            auto left  = wire<OwnedExportValue>(w, First ? first_left : second_left);
            auto right = wire<OwnedExportValue>(w, First ? first_right : second_right);
            return wire<stdlib::switch_>(
                       w, duplicate_left,
                       stdlib::switch_cases({{Value{true}, fn<ExportDuplicatePair>()}, {Value{false}, fn<ExportSeparatePair>()}}),
                       left, right)
                .as<REF<ExportPair>>();
        }
    };
    struct FollowChangedOwnedPairExport
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> enabled, Port<TS<Bool>> duplicate_left, Port<TS<Int>> first_left,
                                     Port<TS<Int>> first_right, Port<TS<Int>> second_left, Port<TS<Int>> second_right) {
            auto selected = wire<stdlib::switch_>(
                w, enabled,
                stdlib::switch_cases({{Value{true}, fn<ExportOwnedPair<true>>()}, {Value{false}, fn<ExportOwnedPair<false>>()}}),
                duplicate_left, first_left, first_right, second_left, second_right);
            return wire<FollowPairRight>(w, wire<ForwardPairDelta>(w, selected.as<ExportPair>()).as<ExportPair>());
        }
    };
}  // namespace

TEST_CASE("REF owner export: following a changed branch samples its actual child endpoint") {
    stdlib::register_standard_operators();
    for (int run = 0; run < 2; ++run) {
        CHECK_OUTPUT(eval_node<FollowOwnedExport>(values<Bool>(true, true, false, false, true, none),
                                                  values<Int>(7, 8, 9, 10, 11, 12), values<Int>(20, none, none, 21, none, none)),
                     values<Int>(7, 8, 20, 21, 11, 12));
    }
}

TEST_CASE("REF owner export: stopped targets survive the removal cycle and expire before the next") {
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ObserveOwnedExport>(values<Bool>(true, true, false, false, true, true, false, true, none),
                                               values<Int>(7, 8, 9, 10, 11, 12, 13, 14, 15),
                                               values<Int>(20, none, none, 21, none, none, 22, none, 23),
                                               values<Int>(1, 1, 1, 1, 1, 1, 1, 1, 1)),
                 values<Int>(7, 8, 8, -1, -1, -1, -1, -1, -1));
}

TEST_CASE("REF owner export: stopping a forwarding owner preserves the captured parent endpoint") {
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<FollowHeldParentExport>(values<Bool>(true, true, false, false, true, true, false, true, none),
                                                   values<Int>(7, 8, 9, 10, 11, 12, 13, 14, 15),
                                                   values<Int>(20, none, none, 21, none, none, 22, none, 23)),
                 values<Int>(7, 8, 9, 10, 11, 12, 13, 14, 15));
}

TEST_CASE("REF owner export: binding a saved stopped designation obeys the cycle boundary") {
    stdlib::register_standard_operators();
    const auto run = [](Int begin) {
        return eval_node<ObserveLateOwnedExport>(values<Bool>(true, true, false, false, true, none),
                                                 values<Int>(7, 8, 9, 10, 11, 12), values<Int>(20, none, none, 21, none, none),
                                                 values<Int>(1, 2, 3, 4, 5, 6), begin);
    };
    CHECK_OUTPUT(run(3), values<Int>(-1, -1, 8, -1, -1, -1));
    CHECK_OUTPUT(run(4), values<Int>(-1, -1, -1, -1, -1, -1));
}

TEST_CASE("REF owner export: changing a tree designation samples its changed child") {
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<FollowChangedPairExport>(values<Bool>(false, none, none, true, none, false, none),
                                                    values<Int>(7, 8, none, none, 9, none, none),
                                                    values<Int>(20, none, 21, none, none, none, 22)),
                 values<Int>(20, none, 21, 8, 9, 21, 22));
}

TEST_CASE("REF owner export: a composed owned tree samples a changed retained child") {
    stdlib::register_standard_operators();
    pair_delta_locks = 0;
    CHECK_OUTPUT(
        eval_node<FollowChangedOwnedPairExport>(values<Bool>(true, none, none, none, none, false, none, true, none, none),
                                                values<Bool>(false, none, none, true, none, false, none, false, none, none),
                                                values<Int>(7, 8, none, none, 9, 10, none, 7, none, none),
                                                values<Int>(20, none, 21, none, none, 22, none, 30, 31, none),
                                                values<Int>(9, none, none, none, none, 9, 10, none, none, none),
                                                values<Int>(40, none, none, none, none, 40, none, none, none)),
        values<Int>(20, none, 21, 8, 9, 40, none, 30, 31, none));
    CHECK(pair_delta_locks == 0);
}

TEST_CASE("REF owner export: an independently awakened consumer reads an idle owned endpoint") {
    stdlib::register_standard_operators();
    for (int run = 0; run < 2; ++run) {
        owned_export_evaluations = 0;
        CHECK_OUTPUT(eval_node<ObserveOwnedExport>(values<Bool>(true, none, none, none), values<Int>(7, none, none, none),
                                                   values<Int>(20, none, none, none), values<Int>(1, 1, 1, 1)),
                     values<Int>(7, 7, 7, 7));
        CHECK(owned_export_evaluations == 1);
    }
}

TEST_CASE("REF owner export: manual root cycles expire retired owners and teardown cancels pending work") {
    stdlib::register_standard_operators();
    for (const auto cycle_count : {3, 4}) {
        manual_values.clear();
        manual_saved = TimeSeriesReference{};
        {
            auto builder = build_graph<ManualObserveOwnedExport>();
            set_replay_values<Bool>(builder.global_state(), "enabled", values<Bool>(true, true, false, false));
            set_replay_values<Int>(builder.global_state(), "first", values<Int>(7, 8, 9, 10));
            set_replay_values<Int>(builder.global_state(), "second", values<Int>(20, none, none, 21));
            set_replay_values<Int>(builder.global_state(), "step", values<Int>(1, 1, 1, 1));
            MockRootGraph root{builder};
            auto          graph = root.graph();
            REQUIRE(graph.node_count() != 0);
            graph.start(MIN_ST);
            const std::array<Int, 4> expected{7, 8, 8, -1};
            for (int cycle = 0; cycle < cycle_count; ++cycle) {
                const auto time = MIN_ST + MIN_TD * cycle;
                REQUIRE(graph.evaluate(time));
                CHECK(root.executor().evaluation_clock().evaluation_time() == time);
                REQUIRE(manual_values.size() == static_cast<std::size_t>(cycle + 1));
                CHECK(manual_values.back() == expected[cycle]);
            }
            const auto time = MIN_ST + MIN_TD * (cycle_count - 1);
            graph.stop(time);
            CHECK(manual_saved.has_output() == (cycle_count == 3));
        }
        CHECK_FALSE(manual_saved.has_output());
    }
}

TEST_CASE("REF owner export: repeated same-time root cycles preserve queued expiry") {
    NodeBuilder source;
    source.implementation<ReuseExportSource>();
    GraphBuilder builder;
    builder.add_node(source);
    MockRootGraph root{builder};
    auto          parent = root.graph();
    parent.start(MIN_ST);
    REQUIRE(parent.evaluate(MIN_ST));
    auto child   = builder.make_nested_graph(parent.node_at(0).pointer());
    auto sibling = builder.make_nested_graph(parent.node_at(0).pointer());
    child.view().start(MIN_ST);
    sibling.view().start(MIN_ST);
    REQUIRE(child.view().evaluate(MIN_ST));
    REQUIRE(sibling.view().evaluate(MIN_ST));
    TimeSeriesReference retired{child.view().node_at(0).output(MIN_ST)};
    TimeSeriesReference live{sibling.view().node_at(0).output(MIN_ST)};
    child.view().stop(MIN_ST);
    for (int repeat = 0; repeat < 4; ++repeat) {
        REQUIRE(parent.evaluate(MIN_ST));
        CHECK(retired.is_valid(MIN_ST));
        CHECK(live.is_valid(MIN_ST));
    }
    REQUIRE(parent.evaluate(MIN_ST + MIN_TD));
    CHECK(retired.is_empty());
    CHECK(live.is_valid(MIN_ST + MIN_TD));
    sibling.view().stop(MIN_ST + MIN_TD);
    parent.stop(MIN_ST + MIN_TD);
    auto &queues = mock_runtime_detail::mock_executor_storage(const_cast<void *>(root.executor().data()));
    CHECK(queues.before_evaluation_notifications.empty());
    CHECK(queues.after_evaluation_notifications.empty());
}

TEST_CASE("REF owner export: root stop drains same-time expiry without retaining callbacks") {
    for (const bool move_to_before : {false, true}) {
        NodeBuilder source;
        source.implementation<ReuseExportSource>();
        GraphBuilder builder;
        builder.add_node(source);
        MockRootGraph root{builder};
        auto          parent = root.graph();
        parent.start(MIN_ST);
        REQUIRE(parent.evaluate(MIN_ST));
        auto child = builder.make_nested_graph(parent.node_at(0).pointer());
        child.view().start(MIN_ST);
        REQUIRE(child.view().evaluate(MIN_ST));
        child.view().stop(MIN_ST);
        if (move_to_before) { REQUIRE(parent.evaluate(MIN_ST)); }
        parent.stop(MIN_ST);
        auto &queues = mock_runtime_detail::mock_executor_storage(const_cast<void *>(root.executor().data()));
        CHECK(queues.before_evaluation_notifications.empty());
        CHECK(queues.after_evaluation_notifications.empty());
    }
}

TEST_CASE("REF owner export: same-address reconstruction cancels copied expiry at either queue boundary") {
    for (const bool arm_before_queue : {false, true}) {
        for (const bool copy_notification : {false, true}) {
            CAPTURE(arm_before_queue, copy_notification);
            NodeBuilder source;
            source.implementation<ReuseExportSource>();
            GraphBuilder builder;
            builder.add_node(source);
            MockRootGraph root{builder};
            auto          parent = root.graph();
            parent.start(MIN_ST);
            REQUIRE(parent.evaluate(MIN_ST));

            const auto layout         = builder.nested_storage_layout();
            const auto release_memory = [layout](void *memory) { MemoryUtils::allocator().deallocate_storage(memory, layout); };
            std::unique_ptr<void, decltype(release_memory)> memory{MemoryUtils::allocator().allocate_storage(layout),
                                                                   release_memory};
            auto child   = builder.make_nested_graph(parent.node_at(0).pointer(), memory.get(), layout);
            auto sibling = builder.make_nested_graph(parent.node_at(0).pointer());
            child.view().start(MIN_ST);
            sibling.view().start(MIN_ST);
            REQUIRE(child.view().evaluate(MIN_ST));
            REQUIRE(sibling.view().evaluate(MIN_ST));
            TimeSeriesReference retired{child.view().node_at(0).output(MIN_ST)};
            TimeSeriesReference unaffected{sibling.view().node_at(0).output(MIN_ST)};
            child.view().stop(MIN_ST);
            CHECK(retired.is_valid(MIN_ST));
            if (arm_before_queue) { REQUIRE(parent.evaluate(MIN_ST)); }

            // std::function's public copy/move contract must preserve the
            // private non-owning observer, including destruction of its old copy.
            if (copy_notification) {
                auto &state = mock_runtime_detail::mock_executor_storage(const_cast<void *>(root.executor().data()));
                auto &queue = arm_before_queue ? state.before_evaluation_notifications : state.after_evaluation_notifications;
                REQUIRE(queue.size() == 1);
                auto copy     = queue.front();
                queue.front() = std::move(copy);
            }
            child = GraphValue{};
            CHECK(retired.is_empty());
            child = builder.make_nested_graph(parent.node_at(0).pointer(), memory.get(), layout);
            CHECK(child.view().data() == memory.get());
            child.view().start(MIN_ST);
            REQUIRE(child.view().evaluate(MIN_ST));
            TimeSeriesReference current{child.view().node_at(0).output(MIN_ST)};

            for (const auto time : {MIN_ST + MIN_TD, MIN_ST + MIN_TD * 2}) {
                REQUIRE(parent.evaluate(time));
                CHECK(retired.is_empty());
                CHECK(current.is_valid(time));
                CHECK(current.target_output().view(time).value().checked_as<Int>() == Int{73});
                CHECK(unaffected.is_valid(time));
            }
            child.view().stop(MIN_ST + MIN_TD * 2);
            sibling.view().stop(MIN_ST + MIN_TD * 2);
            parent.stop(MIN_ST + MIN_TD * 2);
        }
    }
}

TEST_CASE("REF owner export: children retired in one cycle share one expiry callback and expire together") {
    NodeBuilder source;
    source.implementation<ReuseExportSource>();
    GraphBuilder builder;
    builder.add_node(source);
    MockRootGraph root{builder};
    auto          parent = root.graph();
    parent.start(MIN_ST);
    REQUIRE(parent.evaluate(MIN_ST));
    auto &queues = mock_runtime_detail::mock_executor_storage(const_cast<void *>(root.executor().data()));

    std::vector<GraphValue>          children;
    std::vector<TimeSeriesReference> retired;
    children.reserve(5);
    retired.reserve(5);
    for (int index = 0; index < 5; ++index) {
        children.push_back(builder.make_nested_graph(parent.node_at(0).pointer()));
        children.back().view().start(MIN_ST);
        REQUIRE(children.back().view().evaluate(MIN_ST));
        retired.emplace_back(children.back().view().node_at(0).output(MIN_ST));
    }
    auto survivor = builder.make_nested_graph(parent.node_at(0).pointer());
    survivor.view().start(MIN_ST);
    REQUIRE(survivor.view().evaluate(MIN_ST));
    TimeSeriesReference live{survivor.view().node_at(0).output(MIN_ST)};

    for (auto &child : children) { child.view().stop(MIN_ST); }
    // One callback stands for every graph retired in the cycle.
    CHECK(queues.after_evaluation_notifications.size() == 1);
    CHECK(queues.before_evaluation_notifications.empty());
    for (const auto &reference : retired) { CHECK(reference.is_valid(MIN_ST)); }

    // Disposing one retired child before the boundary leaves the others pending.
    children[2] = GraphValue{};
    CHECK(retired[2].is_empty());

    REQUIRE(parent.evaluate(MIN_ST));
    CHECK(queues.after_evaluation_notifications.empty());
    CHECK(queues.before_evaluation_notifications.size() == 1);
    for (const int index : {0, 1, 3, 4}) { CHECK(retired[index].is_valid(MIN_ST)); }

    // A child retired while the callback already waits joins the same drain.
    auto late = builder.make_nested_graph(parent.node_at(0).pointer());
    late.view().start(MIN_ST);
    REQUIRE(late.view().evaluate(MIN_ST));
    TimeSeriesReference late_retired{late.view().node_at(0).output(MIN_ST)};
    late.view().stop(MIN_ST);
    CHECK(queues.after_evaluation_notifications.empty());
    CHECK(queues.before_evaluation_notifications.size() == 1);

    REQUIRE(parent.evaluate(MIN_ST + MIN_TD));
    for (const int index : {0, 1, 3, 4}) { CHECK(retired[index].is_empty()); }
    CHECK(late_retired.is_empty());
    CHECK(live.is_valid(MIN_ST + MIN_TD));
    CHECK(queues.before_evaluation_notifications.empty());
    CHECK(queues.after_evaluation_notifications.empty());

    survivor.view().stop(MIN_ST + MIN_TD);
    CHECK(queues.after_evaluation_notifications.size() == 1);
    parent.stop(MIN_ST + MIN_TD);
    CHECK(queues.before_evaluation_notifications.empty());
    CHECK(queues.after_evaluation_notifications.empty());
}

TEST_CASE("REF executor: a user REF output retargets between independent producers mid-run")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<RefSelectGraph>(values<Bool>(true, none, false, none, none),
                                           values<Int>(1, 2, none, 4, none),
                                           values<Int>(10, none, 30, none, 50)),
                 // cycle 0: ref -> rhs, sees 10. cycle 1: rhs silent (lhs's 2
                 // is not observed — the ref points at rhs). cycle 2: retarget
                 // to lhs, whose current value (2) is observed on rebind.
                 // cycle 3: lhs ticks 4. cycle 4: rhs's 50 is not observed.
                 values<Int>(10, none, 2, 4, none));
}

TEST_CASE("REF executor: a reference retarget to an already-valid producer samples its current value")
{
    stdlib::register_standard_operators();

    // lhs ticks only at cycle 0; the retarget at cycle 2 must still deliver
    // that value to the consumer (rebind-time sampling, matching the Python
    // REF semantics), not wait for the producer's next tick.
    CHECK_OUTPUT(eval_node<RefSelectGraph>(values<Bool>(true, none, false, none),
                                           values<Int>(7, none, none, none),
                                           values<Int>(10, 20, none, none)),
                 values<Int>(10, 20, 7, none));
}

TEST_CASE("downcast_ref: C++ wiring still forwards the referenced output")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<ForwardDowncastRefGraph>(values<Int>(1, 2, 3)),
                 values<Int>(1, 2, 3));
}

TEST_CASE("REF executor: nested structural sources adapt to fixed REF children")
{
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<NestedStructuralRefGraph>(values<Int>(1, 10), values<Int>(2, 20),
                                                      values<Int>(3, 30), values<Int>(4, 40)),
                 values<Bool>(true, none));
}

namespace
{
    using IntRef = REF<TS<Int>>;
    using NumberPair = TSL<TS<Int>, 2>;
    using PositionRefs = TSL<IntRef, 2>;

    template<typename Input>
    Str read_selected_value(const Input &value)
    {
        if (value.valid()) { return std::to_string(value.value()); }
        CHECK_FALSE(value.modified());
        CHECK(value.last_modified_time() == MIN_DT);
        return "invalid";
    }

    struct ReadSelectedValue
    {
        static void eval(In<"value", TS<Int>, InputValidity::Unchecked> value, Out<TS<Str>> out)
        {
            out.set(read_selected_value(value));
        }
    };

    struct ProbeSelectedValue
    {
        static void eval(In<"probe", SIGNAL>, In<"value", TS<Int>, InputActivity::Passive, InputValidity::Unchecked> value,
                         Out<TS<Str>> out)
        {
            out.set(read_selected_value(value));
        }
    };

    struct SelectReference
    {
        static void eval(In<"command", TS<Str>> command,
                         In<"a", IntRef, InputActivity::Passive, InputValidity::Unchecked> a,
                         In<"b", IntRef, InputActivity::Passive, InputValidity::Unchecked> b,
                         Out<IntRef> out)
        {
            const auto &action = command.value();
            if (action == "clear") { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
            else if (action == "empty") { out.set(TimeSeriesReference{}); }
            else if (action == "write both") { out.set(a.value()); out.set(b.value()); }
            else { out.set(action == "a" ? a.value() : b.value()); }
        }
    };

    struct FollowSelectedValue
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> command, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return wire<ReadSelectedValue>(w, wire<SelectReference>(w, command, a, b));
        }
    };

    struct ProbePassiveRoute
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> command, Port<TS<Int>> a, Port<TS<Int>> b,
                                     Port<TS<Bool>> probe)
        {
            return wire<ProbeSelectedValue>(w, probe, wire<SelectReference>(w, command, a, b));
        }
    };

    struct ReadAssembledList
    {
        static void eval(In<"clock", TS<Int>>, In<"items", NumberPair, InputActivity::Passive, InputValidity::Unchecked> items,
                         Out<TS<Str>> out)
        {
            if (items.valid()) {
                REQUIRE(items[0].valid());
                out.set(std::to_string(items[0].value()));
            } else {
                CHECK_FALSE(items.modified());
                CHECK(items.last_modified_time() == MIN_DT);
                CHECK_FALSE(items.delta_value().has_value());
                out.set("invalid");
            }
        }
    };

    struct ObserveAssembledList
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> clock, Port<TS<Str>> command, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            auto selected = wire<SelectReference>(w, command, a, b);
            return wire<ReadAssembledList>(w, clock, stdlib::to_tsl<PositionRefs>(w, selected, selected));
        }
    };

    struct MakeNumberPair
    {
        static void eval(In<"value", TS<Int>> value, Out<NumberPair> out)
        {
            out[0].set(value.value());
            out[1].set(-value.value());
        }
    };

    struct SelectNumberPair
    {
        static void eval(In<"right", TS<Bool>> right,
                         In<"a", REF<NumberPair>, InputActivity::Passive, InputValidity::Unchecked> a,
                         In<"b", REF<NumberPair>, InputActivity::Passive, InputValidity::Unchecked> b,
                         Out<REF<NumberPair>> out)
        {
            out.set(right.value() ? b.value() : a.value());
        }
    };

    Port<REF<NumberPair>> selected_pair(Wiring &w, Port<TS<Bool>> right, Port<TS<Int>> a, Port<TS<Int>> b)
    {
        return wire<SelectNumberPair>(w, right, wire<MakeNumberPair>(w, a), wire<MakeNumberPair>(w, b));
    }

    struct SavePosition
    {
        static void eval(In<"index", TS<Int>> index,
                         In<"items", PositionRefs, InputActivity::Passive, InputValidity::Unchecked> items,
                         Out<IntRef> out)
        {
            out.set(items[index.value()].value());
        }
    };

    struct FollowSavedPosition
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> index, Port<TS<Bool>> right,
                                     Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return wire<ReadSelectedValue>(w, wire<SavePosition>(w, index, selected_pair(w, right, a, b)));
        }
    };

    struct CountDesignations
    {
        static void eval(In<"position", IntRef>, State<Int> count, Out<TS<Int>> out)
        {
            out.set(++count.modify());
        }
    };

    struct CountFirstPosition
    {
        static Port<TS<Int>> compose(Wiring &w, Port<NumberPair> items)
        {
            return wire<CountDesignations>(w, tsl_element(items, 0));
        }
    };

    template<bool ThroughParameter>
    struct CountPositionChanges
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Bool>> right, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            auto items = selected_pair(w, right, a, b);
            if constexpr (ThroughParameter) { return wire<CountFirstPosition>(w, items); }
            else { return wire<CountDesignations>(w, wire<stdlib::getitem_>(w, items, Int{0})); }
        }
    };
}

TEST_CASE("REF rebinding: losing a valid route wakes once and detaches its old value")
{
    for (const Str withdrawal : {"empty", "clear", "b"}) {
        CAPTURE(withdrawal);
        CHECK_OUTPUT(eval_node<FollowSelectedValue>(values<Str>("a", withdrawal, withdrawal, none, "a"),
                                                   values<Int>(7, none, none, 8), values<Int>()),
                     values<Str>("7", "invalid", none, none, "8"));
    }
}

TEST_CASE("REF rebinding: two writes select the final route before a value reader evaluates")
{
    CHECK_OUTPUT(eval_node<FollowSelectedValue>(values<Str>("write both"), values<Int>(1, 2, none),
                                               values<Int>(10, none, 11)),
                 values<Str>("10", none, "11"));
}

TEST_CASE("REF rebinding: a passive follower reports withdrawal on an independent wake")
{
    for (const Str withdrawal : {"empty", "clear", "b"}) {
        CAPTURE(withdrawal);
        CHECK_OUTPUT(eval_node<ProbePassiveRoute>(values<Str>("a", withdrawal, withdrawal, "a", none, withdrawal, none),
                                                 values<Int>(7, none, 8, none, 9), values<Int>(),
                                                 values<Bool>(true, true, none, none, true, none, true)),
                     values<Str>("7", "invalid", none, none, "9", none, "invalid"));
    }
}

TEST_CASE("REF rebinding: a saved position follows the fixed list while its selector stays quiet")
{
    CHECK_OUTPUT(eval_node<FollowSavedPosition>(values<Int>(1), values<Bool>(true, none, false),
                                               values<Int>(3, none, none, none, 4), values<Int>(10, none, none, 11)),
                 values<Str>("-10", none, "-3", none, "-4"));
}

TEST_CASE("REF rebinding: withdrawing the last child clears the assembled list observations")
{
    // Both positions follow one REF. An independent clock inspects the
    // whole list on withdrawal, one quiet cycle later, and on recovery.
    CHECK_OUTPUT(eval_node<ObserveAssembledList>(values<Int>(1, 1, 1, 1), values<Str>("a", "clear", none, "a"),
                                                values<Int>(7), values<Int>()),
                 values<Str>("7", "invalid", "invalid", "7"));
}

TEST_CASE("REF rebinding: a position reader observes designation changes through a value graph parameter")
{
    stdlib::register_standard_operators();
    const auto right = values<Bool>(true, none, false, false);
    const auto a = values<Int>(3, 4, none, 5);
    const auto b = values<Int>(10, 11);
    const auto expected = values<Int>(1, none, 2, none);
    CHECK_OUTPUT(eval_node<CountPositionChanges<false>>(right, a, b), expected);
    CHECK_OUTPUT(eval_node<CountPositionChanges<true>>(right, a, b), expected);
}

namespace
{
    using Book = TSD<Int, TS<Int>>;
    using BookRef = REF<Book>;

    struct SelectBook
    {
        static void eval(In<"command", TS<Str>> command,
                         In<"a", BookRef, InputActivity::Passive, InputValidity::Unchecked> a,
                         In<"b", BookRef, InputActivity::Passive, InputValidity::Unchecked> b,
                         Out<BookRef> out)
        {
            const auto &action = command.value();
            if (action == "empty") { out.set(TimeSeriesReference{}); }
            else { out.set(action == "a" ? a.value() : b.value()); }
        }
    };

    struct ObserveBookSignal
    {
        static void eval(In<"signal", SIGNAL, InputValidity::Unchecked> signal, Out<TS<Str>> out)
        {
            out.set(Str{signal.valid() ? "valid" : "invalid"} + (signal.modified() ? " modified" : " unmodified"));
        }
    };

    struct ObserveBookAlternative
    {
        static void eval(In<"book", Book, InputValidity::Unchecked> book, Out<TS<Str>> out)
        {
            out.set(Str{book.valid() ? "valid" : "invalid"} + (book.modified() ? " modified" : " unmodified"));
        }
    };

    struct ObserveBookParameter
    {
        static Port<TS<Str>> compose(Wiring &w, Port<Book> book) { return wire<ObserveBookSignal>(w, book); }
    };

    enum class BookObserver { Direct, Parameter, Alternative };

    template<BookObserver Observer>
    struct ObserveSelectedBook
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> command, Port<Book> a, Port<Book> b)
        {
            auto selected = wire<SelectBook>(w, command, a, b);
            if constexpr (Observer == BookObserver::Direct) { return wire<ObserveBookSignal>(w, selected); }
            else if constexpr (Observer == BookObserver::Parameter) { return wire<ObserveBookParameter>(w, selected); }
            else { return wire<ObserveBookAlternative>(w, selected); }
        }
    };
}

// TS-18, REF-WITHDRAWAL: a SIGNAL offered a REF stays bound to its alternative
// output and is modified exactly when that output is, a re-point's sample
// included. On withdrawal it reads invalid and unmodified (the output shows no
// value; removals belong to a dictionary follower) and wakes once.
TEST_CASE("REF rebinding: a SIGNAL on a dictionary reference reads the alternative output on withdrawal")
{
    stdlib::register_standard_operators();
    const auto command = values<Str>("a", none, "b", none, "empty", none, "a", "empty");
    const auto a = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}), dict_delta<Int, TS<Int>>({{1, 11}}));
    const auto b = values<Value>(dict_delta<Int, TS<Int>>({{5, 50}}), none, none, dict_delta<Int, TS<Int>>({{5, 51}}));
    const auto signal = values<Str>("valid modified", "valid modified", "valid modified", "valid modified",
                                    "invalid unmodified", none, "valid modified", "invalid unmodified");
    CHECK_OUTPUT(eval_node<ObserveSelectedBook<BookObserver::Direct>>(command, a, b), signal);
    CHECK_OUTPUT(eval_node<ObserveSelectedBook<BookObserver::Parameter>>(command, a, b), signal);
}

// The third withdrawal action: moving to a dictionary that has not published
// shows no value, so a SIGNAL reads it as it reads an empty or invalid REF.
TEST_CASE("REF rebinding: a SIGNAL moved to an unpublished dictionary wakes once and reads unmodified")
{
    stdlib::register_standard_operators();
    const auto command = values<Str>("a", none, "b", "b", none, "a", "b");
    const auto a = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}));
    const auto b = values<Value>();
    const auto signal = values<Str>("valid modified", none, "invalid unmodified", none, none,
                                    "valid modified", "invalid unmodified");
    CHECK_OUTPUT(eval_node<ObserveSelectedBook<BookObserver::Direct>>(command, a, b), signal);
    CHECK_OUTPUT(eval_node<ObserveSelectedBook<BookObserver::Parameter>>(command, a, b), signal);
}

namespace
{
    // A negative action invalidates the owning output in place.
    struct OwnBook
    {
        static void eval(In<"action", TS<Int>> action, Out<Book> out)
        {
            if (action.value() < 0) { static_cast<void>(out.TSOutputTypedView<TSDOutputView>::begin_mutation(out.evaluation_time()).invalidate()); }
            else { out.at(action.value()).set(Int{7}); }
        }
    };

    struct OwnKeys
    {
        static void eval(In<"action", TS<Int>> action, Out<TSS<Int>> out)
        {
            if (action.value() < 0) { static_cast<void>(out.TSOutputTypedView<TSSOutputView>::begin_mutation(out.evaluation_time()).invalidate()); }
            else { out.add(action.value()); }
        }
    };

    template<typename Keyed>
    struct SelectKeyedOwner
    {
        static void eval(In<"command", TS<Str>> command,
                         In<"a", REF<Keyed>, InputActivity::Passive, InputValidity::Unchecked> a,
                         In<"b", REF<Keyed>, InputActivity::Passive, InputValidity::Unchecked> b,
                         Out<REF<Keyed>> out)
        {
            out.set(command.value() == "a" ? a.value() : b.value());
        }
    };

    template<typename Keyed>
    struct ObserveKeyedParameter
    {
        static Port<TS<Str>> compose(Wiring &w, Port<Keyed> keyed) { return wire<ObserveBookSignal>(w, keyed); }
    };

    template<typename Owner, typename Keyed, bool Parameter>
    struct ObserveOwnedSignal
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> command, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            auto selected = wire<SelectKeyedOwner<Keyed>>(w, command, wire<Owner>(w, a), wire<Owner>(w, b));
            if constexpr (Parameter) { return wire<ObserveKeyedParameter<Keyed>>(w, selected); }
            else { return wire<ObserveBookSignal>(w, selected); }
        }
    };
}

TEST_CASE("REF rebinding: a SIGNAL reads a keyed owner's in-place invalidation as unmodified")
{
    stdlib::register_standard_operators();
    const auto command = values<Str>("a");
    const auto a = values<Int>(1, none, -1, -1, 2);
    const auto b = values<Int>(5);
    const auto expected = values<Str>("valid modified", none, "invalid unmodified", none, "valid modified");
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnBook, Book, false>>(command, a, b)), expected);
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnBook, Book, true>>(command, a, b)), expected);
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnKeys, TSS<Int>, false>>(command, a, b)), expected);
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnKeys, TSS<Int>, true>>(command, a, b)), expected);
}

TEST_CASE("REF rebinding: a SIGNAL moved onto a concurrently invalidated keyed owner reads unmodified")
{
    stdlib::register_standard_operators();
    const auto command = values<Str>("a", "b", none, "a");
    const auto a = values<Int>(1);
    const auto b = values<Int>(5, -1);
    const auto expected = values<Str>("valid modified", "invalid unmodified", none, "valid modified");
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnBook, Book, false>>(command, a, b)), expected);
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnBook, Book, true>>(command, a, b)), expected);
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnKeys, TSS<Int>, false>>(command, a, b)), expected);
    CHECK_OUTPUT((eval_node<ObserveOwnedSignal<OwnKeys, TSS<Int>, true>>(command, a, b)), expected);
}

namespace
{
    using ChildRefs = TSD<Int, REF<TS<Int>>>;

    struct PublishChildRefs
    {
        static void eval(In<"child", REF<TS<Int>>> child, Out<ChildRefs> out) { out.at(Int{1}).set(child.value()); }
    };

    struct WithdrawChildRefs
    {
        static void eval(In<"present", TS<Bool>> present,
                         In<"refs", REF<ChildRefs>, InputActivity::Passive, InputValidity::Unchecked> refs,
                         Out<REF<ChildRefs>> out)
        {
            out.set(present.value() ? refs.value() : TimeSeriesReference{});
        }
    };

    struct ObserveChildRefs
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Bool>> present, Port<TS<Int>> child)
        {
            return wire<ObserveBookSignal>(w, wire<WithdrawChildRefs>(w, present, wire<PublishChildRefs>(w, child)));
        }
    };
}

TEST_CASE("REF rebinding: a SIGNAL on a reference to a dictionary of references follows child ticks and withdrawal")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ObserveChildRefs>(values<Bool>(true, none, false, none, none, true),
                                             values<Int>(7, 8, none, none, 9)),
                 values<Str>("valid modified", "valid modified", "invalid unmodified", none, none,
                             "valid modified"));
}

TEST_CASE("REF rebinding: a dictionary follower reports a withdrawal as a modification")
{
    stdlib::register_standard_operators();
    const auto command = values<Str>("a", none, "b", none, "empty", none, "a", "empty");
    const auto a = values<Value>(dict_delta<Int, TS<Int>>({{1, 10}}), dict_delta<Int, TS<Int>>({{1, 11}}));
    const auto b = values<Value>(dict_delta<Int, TS<Int>>({{5, 50}}), none, none, dict_delta<Int, TS<Int>>({{5, 51}}));
    CHECK_OUTPUT(eval_node<ObserveSelectedBook<BookObserver::Alternative>>(command, a, b),
                 values<Str>("valid modified", "valid modified", "valid modified", "valid modified",
                             "invalid modified", none, "valid modified", "invalid modified"));
}

namespace
{
    using ClearedWindow = TSW<Int, 3, 1>;

    // A negative action clears the owning window in place.
    struct OwnClearedWindow
    {
        static void eval(In<"action", TS<Int>> action, Out<ClearedWindow> out)
        {
            if (action.value() < 0)
            {
                static_cast<void>(out.TSOutputTypedView<TSWOutputView>::begin_mutation(out.evaluation_time()).invalidate());
            }
            else { out.push(action.value()); }
        }
    };

    struct PublishClearedWindow
    {
        static void eval(In<"window", REF<ClearedWindow>> window, Out<REF<ClearedWindow>> out)
        {
            if (window.modified()) { out.set(window.value()); }
        }
    };

    struct ForwardClearedWindow
    {
        static Port<ClearedWindow> compose(Wiring &, Port<ClearedWindow> window) { return window; }
    };

    // The window reaches the SIGNAL through an optional REF and Hops nested
    // switch_ outputs, each a forwarding link of its own.
    template<int Hops, bool Reference>
    struct ObserveClearedWindow
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> action)
        {
            auto window = wire<OwnClearedWindow>(w, action);
            if constexpr (Reference) {
                window = wire<PublishClearedWindow>(w, window.as<REF<ClearedWindow>>()).as<ClearedWindow>();
            }
            for (int hop = 0; hop < Hops; ++hop) {
                window = wire<stdlib::switch_>(
                             w, wire<stdlib::const_, TS<Int>>(w, Int{0}),
                             stdlib::switch_cases({{Value{Int{0}}, fn<ForwardClearedWindow>()}}), window)
                             .as<ClearedWindow>();
            }
            return wire<ObserveBookSignal>(w, window);
        }
    };
}

// TS-7: a window cleared in place keeps reporting that clear to a SIGNAL,
// however many forwarding outputs lie between them; a link's own tracking
// never records the clear, so the read ends at the output the chain ends at.
TEST_CASE("REF rebinding: a SIGNAL reads a window cleared in place through every forwarding hop")
{
    stdlib::register_standard_operators();
    const auto actions = values<Int>(1, 2, -1, 3, -1);
    const auto expected = values<Str>("valid modified", "valid modified", "invalid modified", "valid modified",
                                      "invalid modified");
    // An owning output that is cleared keeps its own reading (TS-18).
    CHECK_OUTPUT((eval_node<ObserveClearedWindow<0, false>>(actions)),
                 values<Str>("valid modified", "valid modified", "invalid unmodified", "valid modified",
                             "invalid unmodified"));
    CHECK_OUTPUT((eval_node<ObserveClearedWindow<1, false>>(actions)), expected);
    CHECK_OUTPUT((eval_node<ObserveClearedWindow<2, false>>(actions)), expected);
    CHECK_OUTPUT((eval_node<ObserveClearedWindow<0, true>>(actions)), expected);
    CHECK_OUTPUT((eval_node<ObserveClearedWindow<1, true>>(actions)), expected);
    CHECK_OUTPUT((eval_node<ObserveClearedWindow<2, true>>(actions)), expected);
}

namespace
{
    using SeedPair = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
    using NestedSeed = UnNamedTSB<Field<"inner", SeedPair>, Field<"x", TS<Int>>>;
    using DictBundle = UnNamedTSB<Field<"d", TSD<Int, TS<Int>>>, Field<"x", TS<Int>>>;
    using FixedIntPair = TSL<TS<Int>, 2>;

    template<typename T>
    struct SelectRef3
    {
        static void eval(In<"choice", TS<Int>> choice,
                         In<"left", REF<T>, InputActivity::Passive, InputValidity::Unchecked> left,
                         In<"right", REF<T>, InputActivity::Passive, InputValidity::Unchecked> right,
                         Out<REF<T>> out)
        {
            switch (choice.value())
            {
                case 0: out.set(left.value()); break;
                case 1: out.set(right.value()); break;
                default: out.set(TimeSeriesReference::empty()); break;
            }
        }
    };

    template<typename Acc>
    struct PassThroughAcc
    {
        static Port<Acc> compose(Wiring &, Port<Acc> acc, Port<TS<Int>>) { return acc; }
    };

    enum class ChildAccessMode { Indexed, Bundle, List };

    template<int Tag, ChildAccessMode Mode, typename Container = SeedPair>
    struct ManualChildActiveConsumer
    {
        static TSInputView child_at_zero(const TSInputView &container)
        {
            if constexpr (Mode == ChildAccessMode::Indexed) { return container.indexed_child_at(0); }
            else if constexpr (Mode == ChildAccessMode::Bundle)
            {
                const auto bundle = container.as_bundle();
                return bundle.at(0);
            }
            else
            {
                const auto list = container.as_list();
                return list.at(0);
            }
        }

        static void start(In<"seed", Container, InputActivity::Passive, InputValidity::Unchecked> seed)
        {
            child_at_zero(seed.base()).make_active();
        }

        static void eval(In<"seed", Container, InputActivity::Passive, InputValidity::Unchecked> seed,
                         Out<TS<Int>> out)
        {
            auto child = child_at_zero(seed.base());
            if (child.valid()) { out.set(child.value().template checked_as<Int>() + Tag); }
        }
    };

    template<ChildAccessMode Mode, typename Container = SeedPair>
    struct TwoIdenticalChildConsumers
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> choice, Port<Container> left, Port<Container> right)
        {
            const auto ref = wire<SelectRef3<Container>>(w, choice, left, right).template as<REF<Container>>();
            const auto c1 = wire<ManualChildActiveConsumer<0, Mode, Container>>(w, ref).template as<TS<Int>>();
            const auto c2 = wire<ManualChildActiveConsumer<0, Mode, Container>>(w, ref).template as<TS<Int>>();
            return wire<stdlib::add_>(w, c1, c2).template as<TS<Int>>();
        }
    };

    template<ChildAccessMode Mode, typename Container = SeedPair>
    struct TwoDistinctChildConsumers
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> choice, Port<Container> left, Port<Container> right)
        {
            const auto ref = wire<SelectRef3<Container>>(w, choice, left, right).template as<REF<Container>>();
            const auto c1 = wire<ManualChildActiveConsumer<1, Mode, Container>>(w, ref).template as<TS<Int>>();
            const auto c2 = wire<ManualChildActiveConsumer<2, Mode, Container>>(w, ref).template as<TS<Int>>();
            return wire<stdlib::add_>(w, c1, c2).template as<TS<Int>>();
        }
    };

    template<ChildAccessMode Mode>
    struct TwoDistinctOnOrderedReduceBundle
    {
        static Port<TS<Int>> compose(Wiring &w, Port<Book> book, Port<SeedPair> zero)
        {
            const Port<SeedPair> res{w, compiled::reduce_(w, book.erased(), compile_subgraph<PassThroughAcc<SeedPair>>(w),
                                                          zero.erased(), compiled::ReduceOrder::Ordered)};
            const auto c1 = wire<ManualChildActiveConsumer<1, Mode, SeedPair>>(w, res).template as<TS<Int>>();
            const auto c2 = wire<ManualChildActiveConsumer<2, Mode, SeedPair>>(w, res).template as<TS<Int>>();
            return wire<stdlib::add_>(w, c1, c2).template as<TS<Int>>();
        }
    };

    struct TogglePassiveChildConsumer
    {
        static void start(In<"seed", SeedPair, InputActivity::Passive, InputValidity::Unchecked> seed)
        {
            seed.base().indexed_child_at(0).make_active();
        }

        static void eval(In<"mute", TS<Bool>, InputActivity::Active, InputValidity::Unchecked> mute,
                         In<"seed", SeedPair, InputActivity::Passive, InputValidity::Unchecked> seed,
                         Out<TS<Int>> out)
        {
            auto child = seed.base().indexed_child_at(0);
            if (mute.modified() && mute.valid() && mute.value())
            {
                child.make_passive();
                CHECK_FALSE(child.active());
                return;
            }
            if (child.valid()) { out.set(child.value().checked_as<Int>()); }
        }
    };

    struct PassiveToggleIsolationGraph
    {
        struct CombineLatest
        {
            static void eval(In<"c1", TS<Int>, InputValidity::Unchecked> c1,
                             In<"c2", TS<Int>, InputValidity::Unchecked> c2,
                             Out<TS<Str>> out)
            {
                const auto fmt = [](const auto &in) -> Str {
                    if (!in.valid()) { return "-"; }
                    return std::to_string(in.value()) + (in.modified() ? "!" : "");
                };
                out.set(fmt(c1) + "/" + fmt(c2));
            }
        };

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> choice, Port<TS<Bool>> mute,
                                     Port<SeedPair> left, Port<SeedPair> right)
        {
            const auto ref = wire<SelectRef3<SeedPair>>(w, choice, left, right).as<REF<SeedPair>>();
            const auto c1 = wire<ManualChildActiveConsumer<0, ChildAccessMode::Indexed, SeedPair>>(w, ref).as<TS<Int>>();
            const auto c2 = wire<TogglePassiveChildConsumer>(w, mute, ref).as<TS<Int>>();
            return wire<CombineLatest>(w, c1, c2);
        }
    };

    template<ChildAccessMode Mode>
    struct CheckChildBoundOutputAndParent
    {
        static void eval(In<"clock", TS<Int>> clock,
                         In<"seed", SeedPair, InputActivity::Passive, InputValidity::Unchecked> seed,
                         Out<TS<Bool>> out)
        {
            static_cast<void>(clock);
            const auto child = [&]() -> TSInputView {
                if constexpr (Mode == ChildAccessMode::Indexed) { return seed.base().indexed_child_at(0); }
                else
                {
                    const auto bundle = seed.base().as_bundle();
                    return bundle.at(0);
                }
            }();
            const auto bo = child.bound_output();
            CHECK(child.has_parent_input());
            CHECK(child.parent_input().is_bindable());
            out.set(bo.bound() && bo.forwarding());
        }
    };

    template<ChildAccessMode Mode>
    struct RunChildBoundOutputCheck
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> clock, Port<TS<Int>> choice,
                                      Port<SeedPair> left, Port<SeedPair> right)
        {
            const auto ref = wire<SelectRef3<SeedPair>>(w, choice, left, right).as<REF<SeedPair>>();
            return wire<CheckChildBoundOutputAndParent<Mode>>(w, clock, ref);
        }
    };

    struct ActiveChildWithdrawalObserver
    {
        static void start(In<"seed", SeedPair, InputActivity::Passive, InputValidity::Unchecked> seed)
        {
            seed.base().indexed_child_at(0).make_active();
        }

        static void eval(In<"seed", SeedPair, InputActivity::Passive, InputValidity::Unchecked> seed,
                         Out<TS<Str>> out)
        {
            const auto a = seed.base().indexed_child_at(0);
            if (!a.valid())
            {
                CHECK_FALSE(a.modified());
                CHECK(a.last_modified_time() == MIN_DT);
                out.set("invalid");
                return;
            }
            CHECK(a.modified());
            CHECK(a.delta_value().checked_as<Int>() == a.value().checked_as<Int>());
            out.set(std::to_string(a.value().checked_as<Int>()));
        }
    };

    struct ObserveChildWithdrawal
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> choice, Port<SeedPair> left, Port<SeedPair> right)
        {
            const auto ref = wire<SelectRef3<SeedPair>>(w, choice, left, right).as<REF<SeedPair>>();
            return wire<ActiveChildWithdrawalObserver>(w, ref);
        }
    };

    struct EphemeralBranchConsumer
    {
        static Port<TS<Int>> compose(Wiring &w, Port<SeedPair> seed)
        {
            return wire<ManualChildActiveConsumer<100, ChildAccessMode::Indexed, SeedPair>>(w, seed).as<TS<Int>>();
        }
    };

    struct IdleBranch
    {
        static Port<TS<Int>> compose(Wiring &w, Port<SeedPair>)
        {
            return wire<stdlib::const_, TS<Int>>(w, Int{0});
        }
    };

    struct DestroyedConsumerSurvivalGraph
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> branch, Port<TS<Int>> choice,
                                     Port<SeedPair> left, Port<SeedPair> right)
        {
            const auto ref = wire<SelectRef3<SeedPair>>(w, choice, left, right).as<REF<SeedPair>>();
            const auto survivor = wire<ManualChildActiveConsumer<1, ChildAccessMode::Indexed, SeedPair>>(w, ref).as<TS<Int>>();
            const auto switched = wire<stdlib::switch_>(
                                      w, branch,
                                      stdlib::switch_cases({{Value{Int{0}}, fn<EphemeralBranchConsumer>()},
                                                            {Value{Int{1}}, fn<IdleBranch>()}}),
                                      ref)
                                      .as<TS<Int>>();
            return wire<stdlib::add_>(w, survivor, switched).as<TS<Int>>();
        }
    };

    template<int Tag>
    struct NestedSeedActiveConsumer
    {
        static void start(In<"outer", NestedSeed, InputActivity::Passive, InputValidity::Unchecked> outer)
        {
            outer.base().indexed_child_at(0).indexed_child_at(0).make_active();
        }

        static void eval(In<"outer", NestedSeed, InputActivity::Passive, InputValidity::Unchecked> outer,
                         Out<TS<Int>> out)
        {
            const auto a = outer.base().indexed_child_at(0).indexed_child_at(0);
            const auto bo = a.bound_output();
            CHECK(bo.bound());
            CHECK(bo.forwarding());
            CHECK(a.has_parent_input());
            CHECK(a.parent_input().has_parent_input());
            if (a.valid()) { out.set(a.value().checked_as<Int>() + Tag); }
        }
    };

    struct TwoDistinctNestedSeedConsumers
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> choice, Port<NestedSeed> left, Port<NestedSeed> right)
        {
            const auto ref = wire<SelectRef3<NestedSeed>>(w, choice, left, right).as<REF<NestedSeed>>();
            const auto c1 = wire<NestedSeedActiveConsumer<1>>(w, ref).as<TS<Int>>();
            const auto c2 = wire<NestedSeedActiveConsumer<2>>(w, ref).as<TS<Int>>();
            return wire<stdlib::add_>(w, c1, c2).as<TS<Int>>();
        }
    };

    template<int Tag>
    struct DictBundleFieldObserver
    {
        static void start(In<"bundle", DictBundle, InputActivity::Passive, InputValidity::Unchecked> bundle)
        {
            const auto b = bundle.base().as_bundle();
            b.at("d").make_structural_active();
        }

        static void eval(In<"bundle", DictBundle, InputActivity::Passive, InputValidity::Unchecked> bundle,
                         Out<TS<Str>> out)
        {
            const auto b = bundle.base().as_bundle();
            const auto d_view = b.at("d");
            const auto d = d_view.as_dict();
            Str summary = std::to_string(Tag) + ":";
            for (const auto key : d.removed_keys()) { summary += "-" + std::to_string(key.checked_as<Int>()); }
            for (const auto key : d.added_keys())
            {
                const auto val = d.at(key);
                CHECK(val.modified());
                summary += "+" + std::to_string(key.checked_as<Int>()) + "=" +
                           std::to_string(val.delta_value().checked_as<Int>());
            }
            out.set(summary);
        }
    };

    struct TwoDistinctDictBundleObservers
    {
        struct Join
        {
            static void eval(In<"a", TS<Str>> a, In<"b", TS<Str>> b, Out<TS<Str>> out)
            {
                out.set(a.value() + "|" + b.value());
            }
        };

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> choice, Port<DictBundle> left, Port<DictBundle> right)
        {
            const auto ref = wire<SelectRef3<DictBundle>>(w, choice, left, right).as<REF<DictBundle>>();
            const auto c1 = wire<DictBundleFieldObserver<1>>(w, ref).as<TS<Str>>();
            const auto c2 = wire<DictBundleFieldObserver<2>>(w, ref).as<TS<Str>>();
            return wire<Join>(w, c1, c2);
        }
    };
}

TEST_CASE("REF<TSB> and REF<TSL> child activation isolates per-consumer target paths and follows retargets",
          "[ref-child-target-path]")
{
    stdlib::register_standard_operators();
    const auto left = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}), tsb_delta<SeedPair>(Int{15}, none));
    const auto right = values<Value>(tsb_delta<SeedPair>(Int{30}, Int{40}));

    // Identical (deduplicated) consumers via indexed_child_at and as_bundle().at (ADV-2d).
    CHECK_OUTPUT((eval_node<TwoIdenticalChildConsumers<ChildAccessMode::Indexed>>(values<Int>(0, none, 1), left, right)),
                 values<Int>(20, 30, 60));
    CHECK_OUTPUT((eval_node<TwoIdenticalChildConsumers<ChildAccessMode::Bundle>>(values<Int>(0, none, 1), left, right)),
                 values<Int>(20, 30, 60));

    // Distinct consumers on shared REF<SeedPair> (ADV-9b).
    CHECK_OUTPUT((eval_node<TwoDistinctChildConsumers<ChildAccessMode::Indexed>>(values<Int>(0, none, 1), left, right)),
                 values<Int>(23, 33, 63));
    CHECK_OUTPUT((eval_node<TwoDistinctChildConsumers<ChildAccessMode::Bundle>>(values<Int>(0, none, 1), left, right)),
                 values<Int>(23, 33, 63));

    // Distinct consumers on shared ordered_reduce SeedPair output (ADV-9a).
    const auto empty = values<Value>(dict_delta<Int, TS<Int>>({}));
    const auto zero = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}),
                                    tsb_delta<SeedPair>(Int{15}, none),
                                    tsb_delta<SeedPair>(Int{25}, none));
    CHECK_OUTPUT((eval_node<TwoDistinctOnOrderedReduceBundle<ChildAccessMode::Indexed>>(empty, zero)),
                 values<Int>(23, 33, 53));
    CHECK_OUTPUT((eval_node<TwoDistinctOnOrderedReduceBundle<ChildAccessMode::Bundle>>(empty, zero)),
                 values<Int>(23, 33, 53));

    // Distinct consumers on shared REF<TSL<TS<Int>, 2>> via indexed_child_at and as_list().at.
    const auto list_left = values<Value>(list_delta<TS<Int>>({{0, 10}, {1, 20}}), list_delta<TS<Int>>({{0, 15}}));
    const auto list_right = values<Value>(list_delta<TS<Int>>({{0, 30}, {1, 40}}));
    CHECK_OUTPUT((eval_node<TwoDistinctChildConsumers<ChildAccessMode::Indexed, FixedIntPair>>(
                     values<Int>(0, none, 1), list_left, list_right)),
                 values<Int>(23, 33, 63));
    CHECK_OUTPUT((eval_node<TwoDistinctChildConsumers<ChildAccessMode::List, FixedIntPair>>(
                     values<Int>(0, none, 1), list_left, list_right)),
                 values<Int>(23, 33, 63));
}

TEST_CASE("REF<TSB> child make_passive and consumer teardown do not disturb sibling consumers",
          "[ref-child-target-path]")
{
    stdlib::register_standard_operators();
    const auto left = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}),
                                    tsb_delta<SeedPair>(Int{15}, none),
                                    none,
                                    tsb_delta<SeedPair>(Int{25}, none));
    const auto right = values<Value>(tsb_delta<SeedPair>(Int{30}, Int{40}));

    // c2 goes passive at cycle 1; c1 keeps tracking both left ticks and retarget to right.
    CHECK_OUTPUT(eval_node<PassiveToggleIsolationGraph>(
                     values<Int>(0, none, 1, 0), values<Bool>(none, true, none, none), left, right),
                 values<Str>("10!/10!", "15!/10", "30!/10", "25!/10"));

    // Ephemeral branch consumer activates in start() at cycle 0, ticks alongside survivor at cycle 1 (16 + 115 = 131),
    // and is destroyed at cycle 2; survivor stays active across retargets with no UAF.
    CHECK_OUTPUT(eval_node<DestroyedConsumerSurvivalGraph>(
                     values<Int>(0, none, 1, none), values<Int>(0, none, 1, 0), left, right),
                 values<Int>(none, 131, 31, 26));
}

TEST_CASE("REF<TSB> child bound_output preserves from-REF forwarding leaf and parent link",
          "[ref-child-target-path]")
{
    stdlib::register_standard_operators();
    const auto left = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}));
    const auto right = values<Value>(tsb_delta<SeedPair>(Int{30}, Int{40}));

    // ADV-2e: bound_output() remains bound && forwarding across bound (choice=0) and empty (choice=2) cycles.
    CHECK_OUTPUT(eval_node<RunChildBoundOutputCheck<ChildAccessMode::Indexed>>(
                     values<Int>(0, 1), values<Int>(0, 2), left, right),
                 values<Bool>(true, true));
    CHECK_OUTPUT(eval_node<RunChildBoundOutputCheck<ChildAccessMode::Bundle>>(
                     values<Int>(0, 1), values<Int>(0, 2), left, right),
                 values<Bool>(true, true));
}

TEST_CASE("REF<TSB> child activation obeys TS-17 withdrawal and supports nested bundles and dict fields",
          "[ref-child-target-path]")
{
    stdlib::register_standard_operators();
    const auto left = values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}));
    const auto unpublished_right = values<Value>();

    // Cycle 0: bind left -> 10; Cycle 1: withdraw to empty -> wakes once, invalid & unmodified;
    // Cycle 2: stay empty -> silent; Cycle 3: rebind left -> 10;
    // Cycle 4: retarget to unpublished right -> wakes once, invalid & unmodified;
    // Cycle 5: unpublished -> empty -> silent (no phantom wake).
    CHECK_OUTPUT(eval_node<ObserveChildWithdrawal>(
                     values<Int>(0, 2, 2, 0, 1, 2), left, unpublished_right),
                 values<Str>("10", "invalid", none, "10", "invalid", none));

    // Nested TSB<inner: SeedPair, x: TS<Int>> behind REF.
    const auto nested_left = values<Value>(
        tsb_delta<NestedSeed>(tsb_delta<SeedPair>(Int{10}, Int{20}), Int{1}),
        tsb_delta<NestedSeed>(tsb_delta<SeedPair>(Int{15}, none), none));
    const auto nested_right = values<Value>(
        tsb_delta<NestedSeed>(tsb_delta<SeedPair>(Int{30}, Int{40}), Int{2}));
    CHECK_OUTPUT(eval_node<TwoDistinctNestedSeedConsumers>(values<Int>(0, none, 1), nested_left, nested_right),
                 values<Int>(23, 33, 63));

    // DictBundle TSB<d: TSD<Int, TS<Int>>, x: TS<Int>> behind REF: two structural consumers observe
    // retarget removals and newly sampled child deltas without clobbering each other.
    const auto dict_left = values<Value>(
        tsb_delta<DictBundle>(dict_delta<Int, TS<Int>>({{1, 10}}), Int{0}));
    const auto dict_right = values<Value>(
        tsb_delta<DictBundle>(dict_delta<Int, TS<Int>>({{2, 20}}), Int{0}));
    CHECK_OUTPUT(eval_node<TwoDistinctDictBundleObservers>(values<Int>(0, 1, 2), dict_left, dict_right),
                 values<Str>("1:+1=10|2:+1=10", "1:-1+2=20|2:-1+2=20", "1:-2|2:-2"));
}

namespace
{
    struct AddOneToFieldA
    {
        static Port<TS<Int>> compose(Wiring &w, Port<SeedPair> seed)
        {
            const auto a = wire<stdlib::getitem_>(w, seed, Str{"a"}).as<TS<Int>>();
            return wire<stdlib::add_>(w, a, wire<stdlib::const_, TS<Int>>(w, Int{1})).as<TS<Int>>();
        }
    };

    struct SwitchReadsRefBundleField
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> sel, Port<TS<Int>> choice,
                                     Port<SeedPair> left, Port<SeedPair> right)
        {
            const auto ref = wire<SelectRef3<SeedPair>>(w, choice, left, right).as<REF<SeedPair>>();
            return wire<stdlib::switch_>(w, sel, stdlib::switch_cases({{Value{Int{0}}, fn<AddOneToFieldA>()}}), ref)
                .as<TS<Int>>();
        }
    };
}

TEST_CASE("switch_ branch reading single field of REF<TSB> follows retargets", "[ref-child-target-path]")
{
    stdlib::register_standard_operators();
    const auto left =
        values<Value>(tsb_delta<SeedPair>(Int{10}, Int{20}), none, none, tsb_delta<SeedPair>(Int{15}, none));
    const auto right =
        values<Value>(tsb_delta<SeedPair>(Int{30}, Int{40}), none, tsb_delta<SeedPair>(Int{35}, none));

    // ADV-2a first case: retarget left -> right (30) -> right updates to 35 -> retarget left (15).
    CHECK_OUTPUT(eval_node<SwitchReadsRefBundleField>(values<Int>(0), values<Int>(0, 1, none, 0), left, right),
                 values<Int>(11, 31, 36, 16));

    // ADV-2a second case (ruled expectation): cycle 2 retargets to right on the same cycle right.a updates
    // to 35 (giving 36), and cycle 3 stays quiet while only deselected left ticks.
    CHECK_OUTPUT(eval_node<SwitchReadsRefBundleField>(values<Int>(0), values<Int>(2, 0, 1), left, right),
                 values<Int>(none, 11, 36, none));
}

namespace
{
    using RetargetedRefs = TSD<Int, REF<TS<Int>>>;

    // Command 0 publishes key 1 -> lhs. Command 1 retargets key 1 to rhs, then
    // removes and re-adds it in the same evaluation: the retained slot comes
    // back holding nothing (hgraph#2448). Command 2 also writes the returned
    // key, which then holds the rhs reference (GitHub issue #2066).
    struct ResurrectRetargetedRef
    {
        static void eval(In<"command", TS<Int>> command,
                         In<"lhs", REF<TS<Int>>, InputActivity::Passive, InputValidity::Unchecked> lhs,
                         In<"rhs", REF<TS<Int>>, InputActivity::Passive, InputValidity::Unchecked> rhs,
                         Out<RetargetedRefs> out)
        {
            if (command.value() == 0)
            {
                out.at(Int{1}).set(lhs.value());
                return;
            }
            out.at(Int{1}).set(rhs.value());
            REQUIRE(out.erase(Int{1}));
            auto returned = out.at(Int{1});
            if (command.value() == 2) { returned.set(rhs.value()); }
        }
    };

    struct DescribeDereferencedDelta
    {
        static void eval(In<"dict", TSD<Int, TS<Int>>> dict, Out<TS<Str>> out)
        {
            Str description;
            for (const auto &[key, child] : dict.modified_items())
            {
                if (!description.empty()) { description += ","; }
                description += std::to_string(key.checked_as<Int>()) + "=" + std::to_string(child.value());
            }
            out.set(description);
        }
    };

    struct ResurrectRetargetedRefGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> command, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return wire<DescribeDereferencedDelta>(w, wire<ResurrectRetargetedRef>(w, command, lhs, rhs));
        }
    };
}

TEST_CASE("REF rebinding: a key retargeted, removed and re-added in one cycle reports the new target")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ResurrectRetargetedRefGraph>(values<Int>(0, none, 2),
                                                        values<Int>(10),
                                                        values<Int>(20)),
                 values<Str>("1=10", none, "1=20"));
}

TEST_CASE("REF rebinding: a key removed and re-added without a write shows no target (hgraph#2448)")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ResurrectRetargetedRefGraph>(values<Int>(0, none, 1),
                                                        values<Int>(10),
                                                        values<Int>(20)),
                 values<Str>("1=10", none, ""));
}

namespace
{
    // Command 0 publishes key 1 = 10. Command 1 writes 11, then removes and
    // re-adds key 1 in the same evaluation (GitHub issue #2066, to-REF view).
    struct ResurrectWrittenValue
    {
        static void eval(In<"command", TS<Int>> command, Out<TSD<Int, TS<Int>>> out)
        {
            out.at(Int{1}).set(Int{command.value() == 0 ? 10 : 11});
            if (command.value() == 0) { return; }
            REQUIRE(out.erase(Int{1}));
            static_cast<void>(out.at(Int{1}));
        }
    };

    struct DescribeReferenceDelta
    {
        static void eval(In<"dict", TSD<Int, REF<TS<Int>>>> dict, Out<TS<Str>> out)
        {
            Str description;
            for (const auto &[key, child] : dict.modified_items())
            {
                if (!description.empty()) { description += ","; }
                description += std::to_string(key.checked_as<Int>()) + (child.valid() ? "=ref" : "=none");
            }
            out.set(description);
        }
    };

    struct ResurrectWrittenValueGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> command)
        {
            return wire<DescribeReferenceDelta>(w, wire<ResurrectWrittenValue>(w, command));
        }
    };
}

TEST_CASE("REF rebinding: a key removed and re-added in one cycle ticks its reference view in that cycle")
{
    // The retained reference is unchanged, so nothing is modified; the
    // resurrection still ticks the view, as it does when the removal is
    // delivered before the re-add.
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<ResurrectWrittenValueGraph>(values<Int>(0, none, 1)),
                 values<Str>("1=ref", none, ""));
}

namespace
{
    // A reference to a TSL or TSB made of separate ports (hgraph#2578).
    using StartList = TSL<TS<Int>, 2>;
    using StartPair = UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TS<Int>>>;

    [[nodiscard]] Str describe_start_reference(bool valid, const auto &ref, DateTime now)
    {
        if (!valid) { return "none"; }
        const auto &reference = ref.value();
        Str text = reference.is_empty() ? "empty" : reference.is_non_peered() ? "separate" : "output";
        return text + (reference.is_valid(now) ? " valid" : " unset");
    }

    template <typename S> struct ReadPassiveReference
    {
        static void eval(In<"clock", TS<Int>> clock,
                         In<"ref", REF<S>, InputActivity::Passive, InputValidity::Unchecked> ref, Out<TS<Str>> out)
        {
            static_cast<void>(clock);
            out.set(describe_start_reference(ref.valid(), ref, out.evaluation_time()));
        }
    };

    template <typename S> struct ReadActiveReference
    {
        static void eval(In<"ref", REF<S>, InputValidity::Unchecked> ref, Out<TS<Str>> out)
        {
            out.set(describe_start_reference(ref.valid(), ref, out.evaluation_time()));
        }
    };

    template <typename S> struct SingleOutput
    {
        static void eval(In<"a", TS<Int>, InputValidity::Unchecked> a, In<"b", TS<Int>, InputValidity::Unchecked> b,
                         Out<S> out)
        {
            if constexpr (std::same_as<S, StartList>)
            {
                if (a.modified()) { out[0].set(a.value()); }
                if (b.modified()) { out[1].set(b.value()); }
            }
            else
            {
                if (a.modified()) { out.template field<"a">().set(a.value()); }
                if (b.modified()) { out.template field<"b">().set(b.value()); }
            }
        }
    };

    template <typename S> Port<S> separate_ports(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
    {
        if constexpr (std::same_as<S, StartList>) { return stdlib::to_tsl(w, a, b).template as<S>(); }
        else { return stdlib::to_tsb<S>(w, a, b); }
    }

    template <typename S> struct PassiveSeparate
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> clock, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return wire<ReadPassiveReference<S>>(w, clock, separate_ports<S>(w, a, b));
        }
    };

    template <typename S> struct PassiveSingle
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> clock, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return wire<ReadPassiveReference<S>>(w, clock, wire<SingleOutput<S>>(w, a, b));
        }
    };

    template <typename S> struct ActiveSeparate
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return wire<ReadActiveReference<S>>(w, separate_ports<S>(w, a, b));
        }
    };

    template <typename S> struct PassiveSeparateInBranch
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> key, Port<TS<Int>> clock, Port<TS<Int>> a, Port<TS<Int>> b)
        {
            return wire<stdlib::switch_>(
                       w, key,
                       stdlib::switch_cases(
                           {{Value{Int{1}}, fn<PassiveSeparate<S>>()}, {Value{Int{2}}, fn<PassiveSeparate<S>>()}}),
                       clock, a, b)
                .template as<TS<Str>>();
        }
    };

    template <typename S> void check_reference_from_the_start()
    {
        stdlib::register_standard_operators();
        const auto clock = values<Int>(1, 2, 3, 4);
        const auto a = values<Int>(none, 5, 6, none);
        const auto b = values<Int>(none, none, none, 7);

        CHECK_OUTPUT(eval_node<PassiveSeparate<S>>(clock, a, b),
                     values<Str>("separate unset", "separate valid", "separate valid", "separate valid"));
        CHECK_OUTPUT(eval_node<PassiveSingle<S>>(clock, a, b),
                     values<Str>("output unset", "output valid", "output valid", "output valid"));
        // One evaluation at the start; a part that ticks does not change the reference.
        CHECK_OUTPUT(eval_node<ActiveSeparate<S>>(a, b), values<Str>("separate unset", none, none, none));
        CHECK_OUTPUT(eval_node<PassiveSeparateInBranch<S>>(values<Int>(1, none, 2, none), clock,
                                                           values<Int>(none, none, none, 5), values<Int>()),
                     values<Str>("separate unset", "separate unset", "separate unset", "separate valid"));
    }
}

TEST_CASE("REF executor: a list made of separate ports has its reference from the start")
{
    check_reference_from_the_start<StartList>();
}

TEST_CASE("REF executor: a bundle made of separate ports has its reference from the start")
{
    check_reference_from_the_start<StartPair>();
}
