#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/time_series_reference.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

namespace {
using namespace hgraph;
using namespace hgraph::testing;

struct SelectReference {
    static void eval(In<"pick", TS<Int>> pick,
                     In<"left", TS<Int>, InputValidity::Unchecked> left,
                     In<"right", TS<Int>, InputValidity::Unchecked> right,
                     Out<REF<TS<Int>>> out) {
        if (!pick.modified()) { return; }
        out.set(pick.value() < 0 ? TimeSeriesReference::empty(schema_descriptor<TS<Int>>::ts_meta())
                               : pick.value() == 0 ? left.reference() : right.reference());
    }
};
struct CopyValue {
    static void eval(In<"ts", TS<Int>> ts, Out<TS<Int>> out) { out.set(ts.value()); }
};
struct RememberReference {
    static void eval(In<"trigger", TS<Int>> trigger, In<"ts", TS<Int>, InputValidity::Unchecked> ts,
                     Out<REF<TS<Int>>> out) {
        if (trigger.modified()) { out.set(ts.reference()); }
    }
};
struct SelectorBody {
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        return wire<CopyValue>(w, wire<SelectReference>(w, pick, left, right));
    }
};
struct MovingAliasBody {
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        auto selected = wire<SelectReference>(w, pick, left, right);
        auto once = wire<stdlib::const_>(w, Int{1}).as<TS<Int>>();
        return wire<CopyValue>(w, wire<RememberReference>(w, once, selected));
    }
};
using SavedReference = TSB<"CheckpointReferenceState", Field<"selected", REF<TS<Int>>>>;
struct SelectRecordedReference {
    static void eval(In<"pick", TS<Int>> pick,
                     In<"left", TS<Int>, InputValidity::Unchecked> left,
                     In<"right", TS<Int>, InputValidity::Unchecked> right,
                     RecordableState<SavedReference> state, Out<REF<TS<Int>>> out) {
        auto selected = state.field<"selected">();
        if (pick.modified()) { selected.set(pick.value() == 0 ? left.reference() : right.reference()); }
        if (selected.valid()) { out.set(selected.value().checked_as<TimeSeriesReference>()); }
    }
};
struct RecordedBody {
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        return wire<CopyValue>(w, wire<SelectRecordedReference>(w, pick, left, right));
    }
};
using ReferencePair = TSB<"ReferenceCheckpointPair", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
template<typename S> struct SelectAggregate {
    static void eval(In<"pick", TS<Int>> pick, In<"lhs", REF<S>> lhs, In<"rhs", REF<S>> rhs,
                     Out<REF<S>> out) {
        if (pick.modified()) { out.set(pick.value() == 0 ? lhs.value() : rhs.value()); }
    }
};
template<typename S> struct ObserveAggregate {
    static void eval(In<"ts", S, InputValidity::Unchecked> ts, Out<TS<Int>> out) {
        auto a = ts.base().indexed_child_at(0);
        auto b = ts.base().indexed_child_at(1);
        // Encode values, validity and independent child modification flags in
        // the observable trace, including a partially valid aggregate.
        out.set((a.valid() ? a.value().template checked_as<Int>() : 0) +
                (b.valid() ? b.value().template checked_as<Int>() * 100 : 0) +
                (a.valid() ? 10000 : 0) + (b.valid() ? 20000 : 0) +
                (a.modified() ? 40000 : 0) + (b.modified() ? 80000 : 0));
    }
};
using ReferenceList = TSL<TS<Int>, 2>;
struct RememberListPosition {
    static void eval(In<"once", TS<Int>> once,
                     In<"items", TSL<REF<TS<Int>>, 2>, InputActivity::Passive, InputValidity::Unchecked> items,
                     Out<REF<TS<Int>>> out) {
        if (once.modified()) { out.set(items[0].value()); }
    }
};
struct SavedPositionBody {
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                 NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        auto a = stdlib::to_tsl<ReferenceList>(w, left, right);
        auto b = stdlib::to_tsl<ReferenceList>(w, right, left);
        auto selected = wire<SelectAggregate<ReferenceList>>(w, pick, a, b);
        auto once = wire<stdlib::const_>(w, Int{1}).as<TS<Int>>();
        return wire<CopyValue>(w, wire<RememberListPosition>(w, once, selected));
    }
};
template<bool Bundle> struct AggregateBody {
    using S = std::conditional_t<Bundle, ReferencePair, TSL<TS<Int>, 2>>;
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        const auto combine = [&](Port<TS<Int>> a, Port<TS<Int>> b) {
            if constexpr (Bundle) { return stdlib::to_tsb<S>(w, a, b); }
            else { return stdlib::to_tsl<S>(w, a, b); }
        };
        return wire<ObserveAggregate<S>>(w, wire<SelectAggregate<S>>(w, pick, combine(left, right), combine(right, left)));
    }
};
// Each branch returns field 0 of a node's larger output, so its terminal has to be
// preserved and the switch_ forwards to it instead of owning its output.
template<typename S, Int K> struct MakeNested {
    static void eval(In<"left", TS<Int>, InputValidity::Unchecked> left,
                     In<"right", TS<Int>, InputValidity::Unchecked> right,
                     Out<TSL<S, 1>> out) {
        auto pair = out.base().indexed_child_at(0);
        const auto put = [&](std::size_t index, Int value) {
            auto child = pair.indexed_child_at(index);
            static_cast<void>(child.begin_mutation(out.evaluation_time()).move_value_from(Value{value}));
        };
        if (left.modified()) { put(0, left.value() + K); }
        if (right.modified()) { put(1, right.value() + K); }
    }
};
template<typename S, Int K> struct ForwardingBranch {
    static Port<S> compose(Wiring &w, Port<TS<Int>> left, Port<TS<Int>> right) {
        auto nested = wire<MakeNested<S, K>>(w, left, right);
        return Port<S>{w, nested.node(), {0}};
    }
};
using ReferenceFields = UnNamedTSB<Field<"a", REF<TS<Int>>>, Field<"b", REF<TS<Int>>>>;
template<typename S> struct TakeFirst {
    static void eval(In<"items", S> items, Out<REF<TS<Int>>> out) {
        out.set(items.base().indexed_child_at(0).value().template checked_as<TimeSeriesReference>());
    }
};
template<bool Bundle> struct ForwardingSwitchBody {
    using S = std::conditional_t<Bundle, ReferencePair, ReferenceList>;
    using Refs = std::conditional_t<Bundle, ReferenceFields, TSL<REF<TS<Int>>, 2>>;
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        auto selected = wire<stdlib::switch_, S>(
            w, pick, stdlib::switch_cases({{Value{Int{0}}, fn<ForwardingBranch<S, 100>>()},
                                           {Value{Int{1}}, fn<ForwardingBranch<S, 200>>()}}),
            left, right);
        return wire<CopyValue>(w, wire<TakeFirst<Refs>>(w, Port<void>{w, selected.erased()}));
    }
};
// A union of a re-pointed dictionary with a fixed one that holds the same key.
using KeyedValues = TSD<Int, TS<Int>>;
struct KeyedValue {
    // One later value goes under its own key, so that key 1 stands still.
    static void eval(In<"ts", TS<Int>> ts, Out<KeyedValues> out) { out[ts.value() == 7 ? Int{2} : Int{1}].set(ts.value()); }
};
struct SumOfValues {
    static void eval(In<"values", KeyedValues> values, Out<TS<Int>> out) {
        Int total = 0;
        for (auto &&[key, child] : values.valid_items()) { total += key.checked_as<Int>() * 1000 + child.value(); }
        out.set(total);
    }
};
struct UnionBody {
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        auto a = wire<KeyedValue>(w, left);
        auto b = wire<KeyedValue>(w, right);
        auto moving = wire<SelectAggregate<KeyedValues>>(w, pick, a, b);
        return wire<SumOfValues>(w, wire<stdlib::bit_or>(w, moving, b).as<KeyedValues>());
    }
};
// merge of a re-pointed input, one that stands still and one that ticks last and
// then loses its value. ``pick`` drives the last: 2 sets it and 3 clears it.
struct MoveOnly {
    static void eval(In<"pick", TS<Int>> pick, Out<TS<Int>> out) { if (pick.value() < 2) { out.set(pick.value()); } }
};
template<typename S> const TSOutputView &erased_output(const Out<S> &out) {
    if constexpr (requires { out.base(); }) { return out.base(); }
    else { return out; }
}
template<typename S> void set_only(const TSOutputView &view, Int value) {
    const auto put = [&](const TSOutputView &target) {
        static_cast<void>(target.data_view().begin_mutation(view.evaluation_time()).move_value_from(Value{value}));
    };
    if constexpr (std::is_same_v<S, TS<Int>>) { put(view); }
    else { put(view.indexed_child_at(0)); }
}
template<typename S> struct MergeSource {
    static void eval(In<"ts", TS<Int>> ts, Out<S> out) { set_only<S>(erased_output(out), ts.value()); }
};
template<typename S> struct Withdrawn {
    static void eval(In<"pick", TS<Int>> pick, Out<S> out) {
        const TSOutputView &view = erased_output(out);
        if (pick.value() == 2) { set_only<S>(view, 99); }
        else if (pick.value() == 3) {
            const auto cleared = [&](const TSOutputView &target) {
                static_cast<void>(target.data_view().begin_mutation(view.evaluation_time()).invalidate());
            };
            if constexpr (std::is_same_v<S, TS<Int>>) { cleared(view); }
            else { cleared(view.indexed_child_at(0)); }
        }
    }
};
template<typename S> struct MergeBody {
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"pick", TS<Int>> pick,
                                NamedPort<"left", TS<Int>> left, NamedPort<"right", TS<Int>> right) {
        auto a = wire<MergeSource<S>>(w, left);
        auto b = wire<MergeSource<S>>(w, right);
        auto moving = wire<SelectAggregate<S>>(w, wire<MoveOnly>(w, pick), a, b);
        auto merged = wire<stdlib::merge>(w, moving, b, wire<Withdrawn<S>>(w, pick)).template as<S>();
        if constexpr (std::is_same_v<S, TS<Int>>) { return wire<CopyValue>(w, merged); }
        else { return wire<stdlib::sum_>(w, merged).template as<TS<Int>>(); }
    }
};
template<typename Body> struct ReferenceComponent {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> pick, Port<TS<Int>> left, Port<TS<Int>> right) {
        return stdlib::component<Body>(w, "references", pick, left, right);
    }
};
EvalNodeRunOptions interval(std::size_t begin, std::size_t end) {
    return {.start_time = MIN_ST + MIN_TD * static_cast<Int>(begin),
            .end_time = MIN_ST + MIN_TD * static_cast<Int>(end)};
}
template<typename Body>
void compare_restarts(const std::vector<std::optional<Int>> &pick,
                      const std::vector<std::optional<Int>> &left = values<Int>(none, 2, none, 4, none, none, 7, none),
                      const std::vector<std::optional<Int>> &right = values<Int>(10, none, 30, none, 50, none, none, 80)) {
    std::vector<std::optional<Int>> expected;
    {
        GlobalContext context;
        expected = eval_node_with_options<ReferenceComponent<Body>>(interval(0, pick.size()), pick, left, right);
        expected.resize(pick.size());
    }
    for (std::size_t cut = 1; cut <= pick.size(); ++cut) {
        CAPTURE(cut);
        std::optional<ComponentCheckpoint> saved;
        std::vector<std::optional<Int>> actual;
        std::size_t begin = 0;
        while (begin < pick.size()) {
            const auto end = cut == pick.size() ? begin + 1 : begin == 0 ? cut : pick.size();
            const auto slice = [&](const auto &input) {
                return std::vector<std::optional<Int>>(input.begin() + begin, input.begin() + end);
            };
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "references", .load = [&] { return saved; },
                .commit = [&](const auto &image) { saved = image; }});
            auto result = eval_node_with_options<ReferenceComponent<Body>>(interval(begin, end), slice(pick), slice(left), slice(right));
            result.resize(end - begin);
            actual.insert(actual.end(), result.begin(), result.end());
            begin = end;
        }
        REQUIRE(actual.size() == expected.size());
        for (std::size_t index = 0; index < actual.size(); ++index) {
            CAPTURE(index, actual[index].value_or(-99999), expected[index].value_or(-99999));
            CHECK(actual[index] == expected[index]);
        }
    }
}
}

TEST_CASE("component reference recovery preserves retargeting and quiet resume", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    compare_restarts<SelectorBody>(values<Int>(1, none, 0, none, 1, none, 0, none));
}

TEST_CASE("component reference recovery preserves typed empty and invalid targets", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    compare_restarts<SelectorBody>(values<Int>(0, none, -1, none, 1, -1, 0, none));
}

TEST_CASE("component reference recovery preserves moving adapter identity", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    compare_restarts<MovingAliasBody>(values<Int>(1, none, 0, none, 1, none, 0, none));
}

TEST_CASE("component reference recovery keeps a saved position on a moving list", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    compare_restarts<SavedPositionBody>(values<Int>(1, none, 0, none, 1, none, 0, none));
}

TEST_CASE("component reference recovery restores references in recorded state", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    compare_restarts<RecordedBody>(values<Int>(1, none, 0, none, 1, none, 0, none));
}

TEST_CASE("component reference recovery preserves composite child clocks and validity", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    SECTION("non-peered fixed list") {
        compare_restarts<AggregateBody<false>>(values<Int>(1, none, 0, none, 1, none, 0, none));
    }
    SECTION("non-peered bundle") {
        compare_restarts<AggregateBody<true>>(values<Int>(1, none, 0, none, 1, none, 0, none));
    }
}

TEST_CASE("component reference recovery follows a forwarding switch through reference elements", "[checkpoint][reference][switch]") {
    stdlib::register_standard_operators();
    // The branch changes on both sides of most cuts, and is quiet around others.
    SECTION("fixed list") {
        compare_restarts<ForwardingSwitchBody<false>>(values<Int>(1, none, 0, none, 1, none, 0, none));
    }
    SECTION("bundle") {
        compare_restarts<ForwardingSwitchBody<true>>(values<Int>(1, none, 0, none, 1, none, 0, none));
    }
}

TEST_CASE("component reference recovery keeps the operand a union took from a move", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    // At index 5 the union moves to ``left``, whose key 1 is older than that of
    // ``right``, and takes it. At index 6 only key 2 changes (hgraph#2544).
    compare_restarts<UnionBody>(values<Int>(1, none, none, none, none, 0, none, none));
}

TEST_CASE("component reference recovery keeps the input merge falls back to", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    // At index 3 the first input moves to ``left``, whose own tick is older than
    // that of ``right``. When the last input is cleared, at 5 and again at 8, the
    // first is the latest of the rest (hgraph#2550).
    const auto pick  = values<Int>(1, none, none, 0, 2, 3, none, 2, 3);
    const auto left  = values<Int>(none, 2, none, none, none, none, none, none, none);
    const auto right = values<Int>(10, none, 30, none, none, none, none, none, none);
    {
        GlobalContext context;
        CHECK_OUTPUT(eval_node<ReferenceComponent<MergeBody<TS<Int>>>>(pick, left, right),
                     values<Int>(10, none, 30, 2, 99, 2, none, 99, 2));
    }
    SECTION("scalar") { compare_restarts<MergeBody<TS<Int>>>(pick, left, right); }
    SECTION("fixed list") { compare_restarts<MergeBody<TSL<TS<Int>, 1>>>(pick, left, right); }
}

TEST_CASE("component reference recovery loads a merge image without its input times", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    using Body = ReferenceComponent<MergeBody<TS<Int>>>;
    std::optional<ComponentCheckpoint> saved;
    const auto run = [&](std::size_t begin, const auto &pick, const auto &left, const auto &right) {
        GlobalContext context;
        configure_component_recovery(context.state().view(), {
            .component_id = "references", .load = [&] { return saved; },
            .commit = [&](const auto &image) { saved = image; }});
        return eval_node_with_options<Body>(interval(begin, begin + 3), pick, left, right);
    };
    CHECK_OUTPUT(run(0, values<Int>(1, none, none), values<Int>(none, 2, none), values<Int>(10, none, 30)),
                 values<Int>(10, none, 30));

    // The image as 0.9.39 wrote it: no payload on the merge node.
    REQUIRE(saved.has_value());
    std::size_t stripped = 0;
    for (auto &node : saved->graph.nodes) {
        if (node.signature.find("merge_list") == std::string::npos || !node.custom.payload.has_value()) { continue; }
        node.custom.payload = Value{};
        ++stripped;
    }
    REQUIRE(stripped == 1);
    CHECK_OUTPUT(run(3, values<Int>(2, 3, none), values<Int>(none, none, none), values<Int>(none, none, 31)),
                 values<Int>(99, 30, 31));
}

TEST_CASE("component reference recovery rejects a missing node before starting", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> saved;
    std::size_t commits = 0;
    configure_component_recovery(context.state().view(), {
        .component_id = "references", .load = [&] { return saved; },
        .commit = [&](const auto &image) { saved = image; ++commits; }});
    (void)eval_node_with_options<ReferenceComponent<SelectorBody>>(interval(0, 1),
        values<Int>(1), values<Int>(2), values<Int>(3));
    REQUIRE(saved);
    bool corrupted = false;
    for (auto &node : saved->graph.nodes) {
        if (node.output && node.output->reference && node.output->reference->target) {
            node.output->reference->target->node = saved->graph.nodes.size();
            corrupted = true;
        }
    }
    REQUIRE(corrupted);
    REQUIRE_THROWS_WITH(eval_node_with_options<ReferenceComponent<SelectorBody>>(interval(1, 2),
        values<Int>(none), values<Int>(4), values<Int>(5)),
        Catch::Matchers::ContainsSubstring("reference graph or node ordinal is invalid"));
    CHECK(commits == 1);
}

TEST_CASE("component reference recovery rejects incomplete and malformed adapter inventories", "[checkpoint][reference]") {
    stdlib::register_standard_operators();
    for (int corruption = 0; corruption < 4; ++corruption) {
        CAPTURE(corruption);
        GlobalContext context;
        std::optional<ComponentCheckpoint> saved;
        std::size_t commits = 0;
        configure_component_recovery(context.state().view(), {
            .component_id = "references", .load = [&] { return saved; },
            .commit = [&](const auto &image) { saved = image; ++commits; }});
        (void)eval_node_with_options<ReferenceComponent<SelectorBody>>(interval(0, 1),
            values<Int>(1), values<Int>(2), values<Int>(3));
        REQUIRE(saved);
        bool corrupted = false;
        for (auto &node : saved->graph.nodes) {
            if (node.alternatives.empty()) { continue; }
            switch (corruption) {
                case 0: node.alternatives.clear(); break;
                case 1: node.alternatives.push_back(node.alternatives.front()); break;
                case 2: node.alternatives.front().binding.bindings.front().requested_schema = nullptr; break;
                case 3: node.alternatives.front().binding.endpoint = 99; break;
            }
            corrupted = true;
            break;
        }
        REQUIRE(corrupted);
        REQUIRE_THROWS_WITH(eval_node_with_options<ReferenceComponent<SelectorBody>>(interval(1, 2),
            values<Int>(none), values<Int>(4), values<Int>(5)), Catch::Matchers::ContainsSubstring("checkpoint"));
        CHECK(commits == 1);
    }
}
