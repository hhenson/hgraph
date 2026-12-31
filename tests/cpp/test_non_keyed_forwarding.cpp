#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/types/generated.h>
#include <hgraph/types/node_delta_builders.h>
#include <hgraph/types/time_series/ts_delta.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;

    using N       = TS<Int>;
    using DynList = TSL<N>;  // dynamic list of scalars

    /** A scalar passthrough published as an explicit forwarding endpoint, so
        each hop of the chain is a real link even when ``switch_`` returns an
        argument unchanged. */
    struct ForwardingScalar
    {
        static Port<N> compose(Wiring &w, Port<N> source)
        {
            const auto      *scalar  = ts_type<N>();
            const auto      *inputs  = TypeRegistry::instance().un_named_tsb({{"source", scalar}});
            NodeTypeMetaData meta;
            meta.display_name           = "forward_scalar_source";
            meta.input_schema           = inputs;
            meta.output_schema          = scalar;
            meta.output_endpoint_schema = TSEndpointSchema::peered(scalar);
            NodeCallbacks callbacks;
            callbacks.start = [](const NodeView &node, DateTime time) {
                auto input     = node.input(time);
                auto arguments = input.as_bundle();
                node.output(time).bind_forwarding_target_sampled(arguments.at(0).bound_output());
            };
            callbacks.stop = [](const NodeView &node, DateTime) {
                node.output(MIN_DT).clear_forwarding_target();
            };
            const std::array arguments{source.erased()};
            auto             builder = NodeBuilder::native(std::move(meta), std::move(callbacks),
                                                           TSEndpointSchema::non_peered(inputs, {TSEndpointSchema::peered(scalar)}));
            return {w, w.add_node(typeid(ForwardingScalar), std::move(builder), arguments, Value{})};
        }
    };

    struct DirectScalarSwitch
    {
        struct First
        {
            static Port<N> compose(Wiring &w, Port<N> a, Port<N>) { return ForwardingScalar::compose(w, a); }
        };
        struct Second
        {
            static Port<N> compose(Wiring &w, Port<N>, Port<N> b) { return ForwardingScalar::compose(w, b); }
        };
        static Port<N> compose(Wiring &w, Port<N> choose, Port<N> a, Port<N> b)
        {
            std::vector<SwitchBranchGraph> cases{
                {Value{Int{0}}, compile_subgraph<First>(w)},
                {Value{Int{1}}, compile_subgraph<Second>(w)},
            };
            const std::array arguments{a.erased(), b.erased()};
            return {w, compiled::switch_(w, choose.erased(), arguments, std::move(cases))};
        }
    };

    /** ``length`` chained scalar switches; every hop is a forwarding endpoint. */
    struct ScalarSwitchChain
    {
        static Port<N> compose(Wiring &w, Port<N> select, Port<N> first, Port<N> alternate,
                               Scalar<"length", Int> length)
        {
            const auto fixed  = wire<stdlib::const_, N>(w, Int{0});
            auto       output = DirectScalarSwitch::compose(w, select, first, alternate);
            for (Int link = 1; link < length.value(); ++link)
            {
                output = DirectScalarSwitch::compose(w, fixed, output, alternate);
            }
            return output;
        }
    };

    /** The issue's combiner: ``if_then_else`` whose condition always selects
        the accumulator, so each link publishes a forwarding endpoint bound to
        the link before it. */
    struct PassAccumulator
    {
        static Port<N> compose(Wiring &w, Port<N> accumulator, Port<N>)
        {
            const auto condition = wire<stdlib::const_, TS<Bool>>(w, Bool{true});
            return wire<stdlib::if_then_else>(w, condition, accumulator, accumulator).as<N>();
        }
    };

    /** Ordered reduce over a dynamic list with a stable scalar zero. */
    struct OrderedListChain
    {
        static Port<N> compose(Wiring &w, Port<DynList> values, Port<N> zero)
        {
            return wire<stdlib::reduce_>(w, fn<PassAccumulator>(), values, zero, Bool{false}).as<N>();
        }
    };

    struct SelectOrderedReduceZero
    {
        static void eval(In<"select_right", TS<Bool>> select_right,
                         In<"left", N> left, In<"right", N> right,
                         Out<REF<N>> out)
        {
            if (select_right.modified())
            {
                out.set(select_right.value() ? right.reference() : left.reference());
            }
        }
    };

    /** Ordered reduce over a dynamic list whose zero re-points on each
        selection tick: a move of the zero reaches the tail through every
        link of the chain. */
    struct OrderedListChainRefZero
    {
        static Port<N> compose(Wiring &w, Port<DynList> values, Port<N> left, Port<N> right,
                               Port<TS<Bool>> select_right)
        {
            auto zero = wire<SelectOrderedReduceZero>(w, select_right, left, right);
            return wire<stdlib::reduce_>(w, fn<PassAccumulator>(), values, zero, Bool{false}).as<N>();
        }
    };

    [[nodiscard]] Value list_of(Int count)
    {
        std::vector<std::optional<Int>> elements(static_cast<std::size_t>(count));
        for (Int index = 0; index < count; ++index)
        {
            elements[static_cast<std::size_t>(index)] = Int{index + 100};
        }
        return dynamic_list_delta<N>(std::move(elements), {}, static_cast<std::size_t>(count));
    }

    TEST_CASE("Direct scalar switch-chain growth, tick and move scale with link count",
              "[.][non-keyed-forwarding-scaling]")
    {
        stdlib::register_standard_operators();
        using Clock                       = std::chrono::steady_clock;
        constexpr Int  iterations         = 256;
        const auto     idle_choice        = values<Int>(0);
        const auto     idle_values        = values<Int>(1);
        const auto     alternate_values   = values<Int>(2);
        std::vector<std::optional<Int>> moving_choice{0};
        std::vector<std::optional<Int>> ticking_values{1};
        for (Int i = 0; i < iterations; ++i)
        {
            moving_choice.emplace_back((i + 1) % 2);
            ticking_values.emplace_back(Int{5 + i});
        }
        const auto elapsed = [&](Int links, const auto &choices, const auto &left, std::size_t expected) {
            const auto   start  = Clock::now();
            const auto   result = eval_node<ScalarSwitchChain>(choices, left, alternate_values, links);
            const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
            REQUIRE(result.size() == expected);
            REQUIRE(result.back().has_value());
            return ns;
        };
        for (const Int links : {100, 200, 400, 800, 1600})
        {
            const auto   n      = static_cast<double>(links);
            const double growth = elapsed(links, idle_choice, idle_values, 1);
            const double ticks  = elapsed(links, idle_choice, ticking_values, ticking_values.size());
            const double moves  = elapsed(links, moving_choice, idle_values, moving_choice.size());
            std::cout << "scalar_switch_chain links=" << links
                      << " growth_us_per_link=" << growth / (1000.0 * n)
                      << " tick_ns_per_link=" << (ticks - growth) / (iterations * n)
                      << " move_ns_per_link=" << (moves - growth) / (iterations * n) << '\n';
        }
    }

    TEST_CASE("Ordered dynamic-list chain growth, tick and move scale with link count",
              "[.][non-keyed-forwarding-scaling]")
    {
        stdlib::register_standard_operators();
        using Clock                       = std::chrono::steady_clock;
        constexpr Int  iterations         = 256;
        const auto     idle_zero          = values<Int>(0);
        const auto     idle_left          = values<Int>(1);
        const auto     idle_right         = values<Int>(2);
        std::vector<std::optional<Value>> growth_lists;
        std::vector<std::optional<Bool>>  moving_choice{false};
        for (Int i = 0; i < iterations; ++i)
        {
            moving_choice.emplace_back((i + 1) % 2 != 0);
        }
        const std::size_t cycles = moving_choice.size();
        // A tick of the zero reaches every link: the zero re-publishes its
        // value each cycle, and each link of the pass-through chain wakes on
        // the tick of the link before it (P10: one notification per link).
        const std::vector<std::optional<Int>> ticking_zero(cycles, Int{0});
        const auto elapsed = [&](const auto &lists, const auto &zero, std::size_t expected) {
            const auto   start  = Clock::now();
            const auto   result = eval_node<OrderedListChain>(lists, zero);
            const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
            REQUIRE(result.size() == expected);
            // Spec TS-16: every growth cycle re-points the tail to the new
            // last link, but the tail shows the same output (the zero) before
            // and after the cycle — not a move. Only the initial publish
            // records; the chain's value stays 0 and unmodified.
            REQUIRE(result.front().has_value());
            REQUIRE(*result.front() == Int{0});
            for (std::size_t i = 1; i < result.size(); ++i)
            {
                REQUIRE_FALSE(result[i].has_value());
            }
            return ns;
        };
        // The tick driver republishes the zero every cycle; each link
        // observes the tick of the output it shows (TS-16), so every cycle
        // records the value.
        const auto elapsed_tick = [&](const auto &lists, const auto &zero, std::size_t expected) {
            const auto   start  = Clock::now();
            const auto   result = eval_node<OrderedListChain>(lists, zero);
            const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
            REQUIRE(result.size() == expected);
            REQUIRE(result.back().has_value());
            for (const auto &entry : result)
            {
                REQUIRE(entry.has_value());
                REQUIRE(*entry == Int{0});
            }
            return ns;
        };
        // A move of the zero's reference reaches every link (P3): each cycle
        // the chain re-points to the newly selected output and records it.
        const auto elapsed_move = [&](const auto &lists, const auto &choices, std::size_t expected) {
            const auto   start  = Clock::now();
            const auto   result = eval_node<OrderedListChainRefZero>(lists, idle_left, idle_right, choices);
            const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
            REQUIRE(result.size() == expected);
            REQUIRE(result.front().has_value());
            REQUIRE(*result.front() == Int{1});
            REQUIRE(result[1].has_value());
            REQUIRE(*result[1] == Int{2});
            REQUIRE(result.back().has_value());
            return ns;
        };
        // Untimed idle baselines: the same runs without the per-cycle tick or
        // move, so the tick/move cost per link is the marginal chain work.
        const auto timed_idle = [&](const auto &lists, const auto &zero) {
            const auto   start  = Clock::now();
            const auto   result = eval_node<OrderedListChain>(lists, zero);
            const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
            REQUIRE(result.size() == lists.size());
            return ns;
        };
        const auto timed_idle_move = [&](const auto &lists, const auto &choices) {
            const auto   start  = Clock::now();
            const auto   result = eval_node<OrderedListChainRefZero>(lists, idle_left, idle_right, choices);
            const double ns     = std::chrono::duration<double, std::nano>(Clock::now() - start).count();
            REQUIRE(result.size() == lists.size());
            return ns;
        };
        for (const Int links : {100, 200, 400, 800, 1600})
        {
            // Build the input values before timing: what is measured is the
            // runtime's chain work, not the harness's value construction.
            growth_lists.clear();
            growth_lists.reserve(static_cast<std::size_t>(links));
            for (Int i = 0; i < links; ++i) { growth_lists.emplace_back(list_of(i + 1)); }
            const Value full = list_of(links);
            const auto idle_lists = std::vector<std::optional<Value>>(cycles, full);
            const auto   n        = static_cast<double>(links);
            const double growth   = elapsed(growth_lists, idle_zero, growth_lists.size());
            const double ticks    = (elapsed_tick(idle_lists, ticking_zero, cycles) -
                                  timed_idle(idle_lists, idle_zero)) /
                                 (iterations * n);
            // A designation that never changes gives the run without the moves.
            const std::vector<std::optional<Bool>> static_choice(cycles, Bool{false});
            const double moves = (elapsed_move(idle_lists, moving_choice, cycles) -
                                  timed_idle_move(idle_lists, static_choice)) /
                                 (iterations * n);
            std::cout << "ordered_list_chain links=" << links
                      << " growth_us_per_link=" << growth / (1000.0 * n)
                      << " tick_ns_per_link=" << ticks
                      << " move_ns_per_link=" << moves << '\n';
        }
    }

    struct WithdrawnChild
    {
        const char                *name;
        const TSValueTypeMetaData *schema;
        Value                      first;
        Value                      second;
    };

    [[nodiscard]] std::vector<WithdrawnChild> withdrawn_children()
    {
        using Fixed     = TSL<N, 2>;
        using KeyedList = TSL<TSD<Int, N>, 1>;
        auto       &registry = TypeRegistry::instance();
        const auto *scalar   = ts_type<N>();
        const auto *bundle   = registry.tsb("WithdrawnChildPoint", {{"x", scalar}, {"y", scalar}});
        const auto  point    = [&](Int x, Int y) {
            BundleBuilder builder{ValuePlanFactory::instance().type_for(bundle->delta_value_schema)};
            builder.set(0, Value{x});
            builder.set(1, Value{y});
            return builder.build();
        };
        std::vector<WithdrawnChild> children;
        children.push_back({"scalar", scalar, Value{Int{1}}, Value{Int{2}}});
        children.push_back({"window", ts_type<TSW<Int, 3, 1>>(), window_delta<Int>(1), window_delta<Int>(2)});
        children.push_back({"growing list", ts_type<DynList>(), list_of(2), list_of(3)});
        children.push_back({"fixed list", ts_type<Fixed>(), list_delta<N>({{0, 1}, {1, 2}}),
                            list_delta<N>({{0, 3}, {1, 4}})});
        children.push_back({"bundle", bundle, point(1, 2), point(3, 4)});
        // TS-17: no removals pass through a withdrawn fixed list.
        children.push_back({"fixed list of dictionaries", ts_type<KeyedList>(),
                            list_delta<TSD<Int, N>>({{0, dict_delta<Int, N>({{1, 10}})}}),
                            list_delta<TSD<Int, N>>({{0, dict_delta<Int, N>({{2, 20}})}})});
        return children;
    }

    /** The positions a list's ``modified`` map reports, after
        checking that every reading of the delta names the same positions. */
    [[nodiscard]] std::vector<Int> modified_positions(const auto &list)
    {
        const BundleView delta    = list.delta_value().as_bundle();
        const auto       modified = delta.at("modified").as_map();
        std::vector<Int> positions;
        for (const auto &[key, value] : modified)
        {
            REQUIRE(value.has_value());
            positions.push_back(key.checked_as<Int>());
        }
        CHECK(modified.size() == positions.size());

        const Value snapshot{delta.at("modified")};
        const auto  snapshot_map = snapshot.view().as_map();
        CHECK(snapshot_map.size() == positions.size());
        const Value keys{modified.key_set()};
        CHECK(keys.view().as_set().size() == positions.size());
        for (Int index = 0; index < 2; ++index)
        {
            const Value key{index};
            const bool  reported = std::ranges::find(positions, index) != positions.end();
            CHECK(modified.contains(key.view()) == reported);
            CHECK(snapshot_map.contains(key.view()) == reported);
            CHECK(keys.view().as_set().contains(key.view()) == reported);
        }
        return positions;
    }

    struct ForwardingWakeCounter final : Notifiable
    {
        void notify(DateTime) override { ++calls; }
        int calls{0};
    };

    TEST_CASE("Restoring a relay and its follower is quiet in either list order", "[non-keyed-forwarding]")
    {
        const std::size_t relay = GENERATE(0u, 1u);
        const auto follower = 1 - relay;
        const bool staged = GENERATE(false, true);
        CAPTURE(relay, staged);
        ForwardingWakeCounter wakes;
        TSOutput producer{ts_type<N>()};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<DynList>(), TSEndpointSchema::peered(ts_type<N>()))};
        apply_delta(producer.view(MIN_ST), Value{Int{11}}.view());
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(relay).bind_forwarding_target(producer.view(MIN_ST));
        initial.at(follower).bind_forwarding_target(initial.at(relay));
        REQUIRE(initial.at(follower).value().checked_as<Int>() == 11);
        initial.at(follower).subscribe(&wakes);

        const auto now = MIN_ST + MIN_TD;
        auto current = list.view(now);
        auto positions = current.as_list();
        positions.resize(0);
        if (staged)
        {
            positions.resize(1, TSLRegrowth::Keep);
            REQUIRE(positions.at(0).valid());
            CHECK(positions.at(0).value().checked_as<Int>() == 11);
            CHECK(wakes.calls == 0);
        }
        positions.resize(2, TSLRegrowth::Keep);
        CHECK(wakes.calls == 0);
        CHECK_FALSE(positions.at(follower).modified());
        CHECK(positions.at(relay).last_modified_time() == MIN_ST);
        CHECK(positions.at(follower).last_modified_time() == MIN_ST);
        CHECK(positions.at(follower).value().checked_as<Int>() == 11);
        CHECK(current.delta_value().equals(dynamic_list_delta<N>({}).view()));

        const auto later = now + MIN_TD;
        apply_delta(producer.view(later), Value{Int{22}}.view());
        CHECK(wakes.calls == 1);
        CHECK(list.view(later).indexed_child_at(follower).value().checked_as<Int>() == 22);
        positions.at(follower).unsubscribe(&wakes);
    }

    TEST_CASE("A follower and its relay return in two growing lists", "[non-keyed-forwarding][hgraph#2692]")
    {
        enum class Relay { Kept, Moved, Reset, Cleared };
        const auto relay = GENERATE(Relay::Kept, Relay::Moved, Relay::Reset, Relay::Cleared);
        const bool follower_cut_first = GENERATE(false, true);
        CAPTURE(relay, follower_cut_first);
        const auto peer = TSEndpointSchema::peered(ts_type<N>());
        ForwardingWakeCounter wakes;
        std::optional<TSOutput> first{std::in_place, ts_type<N>()};
        TSOutput second{ts_type<N>()}, hub{peer};
        TSOutput relays{TSEndpointSchema::non_peered_list(ts_type<DynList>(), peer)};
        TSOutput followers{TSEndpointSchema::non_peered_list(ts_type<DynList>(), peer)};
        apply_delta(first->view(MIN_ST), Value{Int{11}}.view());
        apply_delta(second.view(MIN_ST), Value{Int{22}}.view());
        hub.view(MIN_ST).bind_forwarding_target(first->view(MIN_ST));
        auto relay_start = relays.view(MIN_ST);
        relay_start.as_list().resize(1);
        relay_start.indexed_child_at(0).bind_forwarding_target(hub.view(MIN_ST));
        auto follower_start = followers.view(MIN_ST);
        follower_start.as_list().resize(1);
        follower_start.indexed_child_at(0).bind_forwarding_target(relay_start.indexed_child_at(0));
        follower_start.indexed_child_at(0).subscribe(&wakes);

        const auto now = MIN_ST + MIN_TD;
        auto relay_view = relays.view(now);
        auto relay_list = relay_view.as_list();
        auto follower_view = followers.view(now);
        auto follower_list = follower_view.as_list();
        if (follower_cut_first) { follower_list.resize(0); }
        relay_list.resize(0);
        if (!follower_cut_first) { follower_list.resize(0); }
        if (relay == Relay::Moved) { hub.view(now).bind_forwarding_target_sampled(second.view(now)); }

        if (relay == Relay::Cleared)
        {
            // The old value cannot come back, whatever the relay does.
            hub.view(now).clear_forwarding_target_sampled();
            first.reset();
            follower_list.resize(1, TSLRegrowth::Keep);
            CHECK(wakes.calls == 1);
            CHECK_FALSE(follower_list.at(0).valid());
            relay_list.resize(1, TSLRegrowth::Keep);
            CHECK(wakes.calls == 1);
            CHECK_FALSE(follower_list.at(0).valid());
            follower_list.at(0).unsubscribe(&wakes);
            return;
        }

        // The relay may still return, so nothing has changed for the follower.
        follower_list.resize(1, TSLRegrowth::Keep);
        CHECK(wakes.calls == 0);
        REQUIRE(follower_list.at(0).valid());
        CHECK(follower_list.at(0).value().checked_as<Int>() == 11);

        relay_list.resize(1, relay == Relay::Reset ? TSLRegrowth::Reset : TSLRegrowth::Keep);
        if (relay == Relay::Kept)
        {
            CHECK(wakes.calls == 0);
            CHECK_FALSE(follower_list.at(0).modified());
            CHECK(follower_list.at(0).last_modified_time() == MIN_ST);
            CHECK(follower_view.delta_value().equals(dynamic_list_delta<N>({}).view()));
            const auto later = now + MIN_TD;
            apply_delta(first->view(later), Value{Int{33}}.view());
            CHECK(followers.view(later).indexed_child_at(0).modified());
            CHECK(followers.view(later).indexed_child_at(0).value().checked_as<Int>() == 33);
        }
        else if (relay == Relay::Moved)
        {
            CHECK(wakes.calls == 1);
            CHECK(follower_list.at(0).value().checked_as<Int>() == 22);
            CHECK(modified_positions(follower_view) == std::vector<Int>{0});
        }
        else
        {
            CHECK(wakes.calls == 1);
            CHECK_FALSE(follower_list.at(0).valid());
        }
        follower_list.at(0).unsubscribe(&wakes);
    }

    TEST_CASE("A follower kept on a cut relay withdraws when the relay is replaced or lost its value before the end",
              "[non-keyed-forwarding][hgraph#2692]")
    {
        const bool follower_first = GENERATE(false, true);
        // The producer ends, or an endpoint on the way to it does and the
        // producer lives on. HubLate ends after a follower that returns first.
        enum class End { Never, BeforeReset, AfterReset, Hub, HubLate, HubAfterClear, HubBeforeClear };
        const auto end = GENERATE(End::Never, End::BeforeReset, End::AfterReset, End::Hub, End::HubLate,
                                  End::HubAfterClear, End::HubBeforeClear);
        // A saved view can also replace the producer while the relay is cut.
        enum class Relay { Reset, Rebound, Kept };
        const auto relay = GENERATE(Relay::Reset, Relay::Rebound, Relay::Kept);
        // The relay's endpoint ends, or the one behind it.
        const bool behind = GENERATE(false, true);
        CAPTURE(follower_first, end, relay, behind);
        const bool hubbed = end >= End::Hub;
        // A relay that returns to a live producer withdraws nothing.
        if (!hubbed && (behind || relay == Relay::Kept)) { return; }
        // An end that comes before the replacement has already taken the value, quietly.
        const int expected = end == End::Never || end == End::AfterReset || end == End::HubAfterClear ? 1 : 0;
        const auto peer = TSEndpointSchema::peered(ts_type<N>());
        ForwardingWakeCounter wakes;
        std::optional<TSOutput> producer{std::in_place, ts_type<N>()};
        TSOutput vacant{ts_type<N>()};
        std::optional<TSOutput> far_hub{std::in_place, peer}, hub{std::in_place, peer};
        TSOutput relays{TSEndpointSchema::non_peered_list(ts_type<TSL<DynList>>(),
                                                          TSEndpointSchema::non_peered_list(ts_type<DynList>(), peer))};
        TSOutput followers{TSEndpointSchema::non_peered_list(ts_type<DynList>(), peer)};
        apply_delta(producer->view(MIN_ST), Value{Int{11}}.view());
        auto relay_start = relays.view(MIN_ST);
        relay_start.as_list().resize(1);
        auto row_start = relay_start.indexed_child_at(0);
        row_start.as_list().resize(1);
        far_hub->view(MIN_ST).bind_forwarding_target(producer->view(MIN_ST));
        hub->view(MIN_ST).bind_forwarding_target(far_hub->view(MIN_ST));
        row_start.indexed_child_at(0).bind_forwarding_target(hubbed ? hub->view(MIN_ST) : producer->view(MIN_ST));
        auto follower_start = followers.view(MIN_ST);
        follower_start.as_list().resize(1);
        follower_start.indexed_child_at(0).bind_forwarding_target(row_start.indexed_child_at(0));
        follower_start.indexed_child_at(0).subscribe(&wakes);

        const auto now = MIN_ST + MIN_TD;
        auto relay_view = relays.view(now);
        auto rows = relay_view.as_list();
        auto row = rows.at(0);
        auto follower_view = followers.view(now);
        auto follower_list = follower_view.as_list();
        auto saved_relay = row.indexed_child_at(0);
        row.as_list().resize(0);
        follower_list.resize(0);
        const auto clear = [&] { REQUIRE(producer->view(now).begin_mutation(now).invalidate()); };
        const auto end_hub = [&] { (behind ? far_hub : hub).reset(); };
        if (end == End::HubAfterClear) { clear(); }
        if (hubbed && end != End::HubLate) { end_hub(); }
        if (end == End::HubBeforeClear) { clear(); }
        if (follower_first)
        {
            follower_list.resize(1, TSLRegrowth::Keep);
            // The relay shows nothing once its own way to the producer has ended.
            const bool shown = !hubbed || end == End::HubLate;
            CHECK(wakes.calls == (end == End::HubAfterClear ? 1 : 0));
            REQUIRE(follower_list.at(0).valid() == shown);
            if (shown) { CHECK(follower_list.at(0).value().checked_as<Int>() == 11); }
        }
        if (end == End::HubLate) { end_hub(); }
        if (end == End::BeforeReset) { producer.reset(); }
        if (relay == Relay::Kept) { row.as_list().resize(1, TSLRegrowth::Keep); }
        else if (relay == Relay::Rebound) { saved_relay.bind_forwarding_target_sampled(vacant.view(now)); }
        else
        {
            rows.resize(0);
            rows.resize(1, TSLRegrowth::Reset);
        }
        if (end == End::AfterReset) { producer.reset(); }
        if (!follower_first) { follower_list.resize(1, TSLRegrowth::Keep); }

        // A replaced inner list never grows again: the replacement alone ends the route.
        CHECK(wakes.calls == expected);
        CHECK_FALSE(follower_list.at(0).valid());
        const auto later = now + MIN_TD;
        if (producer) { apply_delta(producer->view(later), Value{Int{22}}.view()); }
        CHECK(wakes.calls == expected);
        CHECK_FALSE(followers.view(later).indexed_child_at(0).valid());
        CHECK_FALSE(followers.view(later).modified());
        follower_list.at(0).unsubscribe(&wakes);
    }

    TEST_CASE("A kept position withdraws an ended producer's value only if it was withdrawn before the end",
              "[non-keyed-forwarding][hgraph#2692]")
    {
        // The position that is never cut is the reference for the kept one.
        const bool cut = GENERATE(false, true);
        // What comes before an end decides whether the readers wake.
        enum class Change { None, Move, MoveBeforeCut, MoveAndEnd, Clear, ClearValue, ClearValueWithoutRelay };
        const auto change = GENERATE(Change::None, Change::Move, Change::MoveBeforeCut, Change::MoveAndEnd,
                                     Change::Clear, Change::ClearValue, Change::ClearValueWithoutRelay);
        // The relay, or the hub that it follows, can end as well, before or
        // after the change. A change after that end no longer reaches the position.
        enum class End { None, RelayBefore, RelayAfter, HubBefore, HubAfter };
        const auto end = GENERATE(End::None, End::RelayBefore, End::RelayAfter, End::HubBefore, End::HubAfter);
        const bool producer_ends = GENERATE(true, false);
        CAPTURE(cut, change, end, producer_ends);
        // Something ends in each case.
        if (end == End::None && !producer_ends) { return; }
        // These ends are combined with a clear, and with a move if the relay can still make one.
        if (end != End::None && change != Change::ClearValue &&
            (change != Change::Move || end == End::RelayBefore)) { return; }
        const bool hubbed = end == End::HubBefore || end == End::HubAfter;
        const bool unreached = end == End::RelayBefore || end == End::HubBefore;
        const bool relayed = change != Change::ClearValueWithoutRelay;
        const auto peer = TSEndpointSchema::peered(ts_type<N>());
        ForwardingWakeCounter wakes;
        TSOutput sibling{ts_type<N>()};
        std::optional<TSOutput> hub{std::in_place, peer}, relay{std::in_place, peer};
        std::optional<TSOutput> first{std::in_place, ts_type<N>()}, second{std::in_place, ts_type<N>()};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<DynList>(), peer)};
        apply_delta(sibling.view(MIN_ST), Value{Int{4}}.view());
        apply_delta(first->view(MIN_ST), Value{Int{11}}.view());
        if (change == Change::MoveBeforeCut) { apply_delta(second->view(MIN_ST), Value{Int{22}}.view()); }
        hub->view(MIN_ST).bind_forwarding_target(first->view(MIN_ST));
        relay->view(MIN_ST).bind_forwarding_target(hubbed ? hub->view(MIN_ST) : first->view(MIN_ST));
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(sibling.view(MIN_ST));
        initial.at(1).bind_forwarding_target(relayed ? relay->view(MIN_ST) : first->view(MIN_ST));
        initial.at(1).subscribe(&wakes);

        const auto now = MIN_ST + MIN_TD;
        auto current = list.view(now);
        auto positions = current.as_list();
        if (change == Change::MoveBeforeCut)
        {
            relay->view(now).bind_forwarding_target_sampled(second->view(now));
            REQUIRE(wakes.calls == 1);
        }
        if (cut) { positions.resize(1); }
        if (end == End::RelayBefore) { relay.reset(); }
        if (end == End::HubBefore) { hub.reset(); }
        if (change == Change::Move || change == Change::MoveAndEnd)
        {
            (end == End::HubAfter ? hub : relay)->view(now).bind_forwarding_target_sampled(second->view(now));
        }
        if (change == Change::Clear) { relay->view(now).clear_forwarding_target_sampled(); }
        if (change == Change::ClearValue || change == Change::ClearValueWithoutRelay)
        {
            REQUIRE(first->view(now).begin_mutation(now).invalidate());
        }
        if (end == End::RelayAfter) { relay.reset(); }
        if (end == End::HubAfter) { hub.reset(); }
        if (producer_ends) { first.reset(); }
        if (change == Change::MoveBeforeCut || change == Change::MoveAndEnd) { second.reset(); }
        if (cut) { positions.resize(2, TSLRegrowth::Keep); }

        CHECK_FALSE(positions.at(1).valid());
        // An end alone is quiet, also after an earlier move.
        CHECK(wakes.calls == (change == Change::None || unreached ? 0 : 1));
        if (change == Change::None)
        {
            CHECK(positions.at(1).data_view().tracking().last_modified_time == MIN_ST);
        }
        if (end == End::None && (change == Change::Move || change == Change::Clear))
        {
            CHECK(current.modified());
            // A relay's move to a vacant producer is no edit in the list's delta.
            CHECK(current.delta_value().equals(dynamic_list_delta<N>({}).view()));
        }
        if (relayed && relay)
        {
            const auto later = now + MIN_TD;
            relay->view(later).bind_forwarding_target_sampled(sibling.view(later));
            CHECK(list.view(later).indexed_child_at(1).value().checked_as<Int>() == 4);
        }
        positions.at(1).unsubscribe(&wakes);
    }

    TEST_CASE("A kept position samples a producer selected by its relay during truncation", "[non-keyed-forwarding]")
    {
        const auto peer = TSEndpointSchema::peered(ts_type<N>());
        TSOutput sibling{ts_type<N>()}, first{ts_type<N>()}, second{ts_type<N>()}, relay{peer};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<DynList>(), peer)};
        TSOutput replica{ts_type<DynList>()};
        // Keep the aggregate valid even when both relay producers clear.
        apply_delta(sibling.view(MIN_ST), Value{Int{4}}.view());
        apply_delta(first.view(MIN_ST), Value{Int{11}}.view());
        apply_delta(second.view(MIN_ST), Value{Int{22}}.view());
        relay.view(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(sibling.view(MIN_ST));
        initial.at(1).bind_forwarding_target(relay.view(MIN_ST));
        apply_delta(replica.view(MIN_ST), start.delta_value());
        REQUIRE(replica.view(MIN_ST).indexed_child_at(1).value().checked_as<Int>() == 11);

        const auto now = MIN_ST + MIN_TD;
        auto current = list.view(now);
        auto positions = current.as_list();
        positions.resize(1);
        enum class Clear { None, BeforeMove, AfterMove };
        const auto clear = GENERATE(Clear::None, Clear::BeforeMove, Clear::AfterMove);
        const bool clear_detached = GENERATE(false, true);
        CAPTURE(clear, clear_detached);
        if (clear == Clear::BeforeMove) { REQUIRE(second.view(now).begin_mutation(now).invalidate()); }
        relay.view(now).bind_forwarding_target_sampled(second.view(now));
        if (clear == Clear::AfterMove) { REQUIRE(second.view(now).begin_mutation(now).invalidate()); }
        if (clear_detached) { REQUIRE(first.view(now).begin_mutation(now).invalidate()); }
        positions.resize(2, TSLRegrowth::Keep);
        apply_delta(replica.view(now), current.delta_value());
        if (clear != Clear::None)
        {
            CHECK_FALSE(positions.at(1).valid());
            auto replay = replica.view(now);
            REQUIRE(replay.as_list().size() == 2);
            auto replayed = replay.indexed_child_at(1);
            if (clear == Clear::BeforeMove)
            {
                CHECK(current.delta_value().equals(dynamic_list_delta<N>({}).view()));
                CHECK(replayed.value().checked_as<Int>() == 11);
            }
            else
            {
                CHECK(current.delta_value().equals(dynamic_list_delta<N>({}, {1}).view()));
                CHECK_FALSE(replayed.valid());
            }
            return;
        }
        CHECK(positions.at(1).modified());
        CHECK(modified_positions(current) == std::vector<Int>{1});
        CHECK(replica.view(now).indexed_child_at(1).value().checked_as<Int>() == 22);
        const auto later = now + MIN_TD;
        apply_delta(second.view(later), Value{Int{33}}.view());
        CHECK(list.view(later).indexed_child_at(1).modified());
    }

    TEST_CASE("Growing list forwarding forgets notifications when a relay expires", "[non-keyed-forwarding]")
    {
        const bool two_hops = GENERATE(false, true);
        CAPTURE(two_hops);
        ForwardingWakeCounter wakes;
        TSOutput sibling{ts_type<N>()}, first{ts_type<N>()}, second{ts_type<N>()};
        TSOutput surviving{TSEndpointSchema::peered(ts_type<N>())};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<DynList>(), TSEndpointSchema::peered(ts_type<N>()))};
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(sibling.view(MIN_ST));
        apply_delta(sibling.view(MIN_ST), Value{Int{4}}.view());
        apply_delta(second.view(MIN_ST), Value{Int{15}}.view());

        const auto now = MIN_ST + MIN_TD;
        auto output = list.view(now);
        auto items = output.as_list();
        {
            TSOutput relay{TSEndpointSchema::peered(ts_type<N>())};
            relay.view(MIN_ST).bind_forwarding_target(first.view(MIN_ST));
            if (two_hops) { surviving.view(MIN_ST).bind_forwarding_target(relay.view(MIN_ST)); }
            initial.at(1).bind_forwarding_target((two_hops ? surviving : relay).view(MIN_ST));
            output.subscribe(&wakes);
            apply_delta(first.view(now), Value{Int{9}}.view());
            REQUIRE(wakes.calls == 1);
            REQUIRE(items.at(1).valid());
            REQUIRE(modified_positions(output) == std::vector<Int>{1});
            items.at(1).subscribe(&wakes);
        }
        items.at(1).unsubscribe(&wakes);
        output.unsubscribe(&wakes);
        CHECK(wakes.calls == 1);
        REQUIRE_FALSE(items.at(1).valid());
        REQUIRE(first.view(now).valid());
        REQUIRE(items.at(0).valid());
        CHECK(items.at(0).value().checked_as<Int>() == 4);
        CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({}).view()));
        CHECK(modified_positions(output).empty());
        if (two_hops)
        {
            SECTION("the surviving relay quietly rebinds after the gap was read")
            {
                const bool sibling_tick = GENERATE(false, true);
                const bool original = GENERATE(false, true);
                CAPTURE(sibling_tick, original);
                if (sibling_tick)
                {
                    apply_delta(sibling.view(now), Value{Int{5}}.view());
                    REQUIRE(modified_positions(output) == std::vector<Int>{0});
                }
                surviving.view(now).bind_forwarding_target((original ? first : second).view(now));
                const Int expected = original ? 9 : 15;
                REQUIRE(items.at(1).valid());
                CHECK(items.at(1).value().checked_as<Int>() == expected);
                CHECK(modified_positions(output) == (sibling_tick ? std::vector<Int>{1, 0} : std::vector<Int>{1}));
                const Value delta = sibling_tick ? dynamic_list_delta<N>({{0, 5}, {1, expected}})
                                                : dynamic_list_delta<N>({{1, expected}});
                CHECK(Value{output.delta_value()}.view().equals(delta.view()));
            }
        }
        auto next = second.view(now);
        SECTION("the new producer cleared before binding")
        {
            REQUIRE(next.begin_mutation(now).invalidate());
            items.at(1).bind_forwarding_target(next);
            CHECK(modified_positions(output).empty());
            CHECK(output.delta_value().as_bundle().at("removed").as_set().empty());
            CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({}).view()));
        }
        SECTION("the new producer cleared after binding")
        {
            items.at(1).bind_forwarding_target(next);
            REQUIRE(items.at(1).valid());
            REQUIRE(next.begin_mutation(now).invalidate());
            CHECK(modified_positions(output).empty());
            CHECK(output.delta_value().as_bundle().at("removed").as_set().contains(Value{Int{1}}.view()));
            CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({}, {1}).view()));
        }
        CHECK(items.at(0).valid());
        CHECK(items.size() == 2);
    }

    /** A growing list whose position 1 follows a dictionary producer through
        one or two peered dictionary relays (#2209). The farther relay is
        destroyed after the list's modified-position snapshot was primed. */
    TEST_CASE("Growing list forwarding forgets a dictionary position when a structural relay expires",
              "[non-keyed-forwarding][hgraph#2209]")
    {
        using Dict     = TSD<Int, N>;
        using DictList = TSL<Dict>;
        const bool two_hops = GENERATE(false, true);
        CAPTURE(two_hops);
        ForwardingWakeCounter wakes;
        TSOutput sibling{ts_type<Dict>()}, producer{ts_type<Dict>()};
        TSOutput surviving{TSEndpointSchema::peered(ts_type<Dict>())};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<DictList>(), TSEndpointSchema::peered(ts_type<Dict>()))};
        auto start   = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(sibling.view(MIN_ST));
        apply_delta(sibling.view(MIN_ST), dict_delta<Int, N>({{1, 4}}).view());

        const auto now    = MIN_ST + MIN_TD;
        auto       output = list.view(now);
        auto       items  = output.as_list();
        {
            TSOutput relay{TSEndpointSchema::peered(ts_type<Dict>())};
            relay.view(MIN_ST).bind_forwarding_target(producer.view(MIN_ST));
            if (two_hops) { surviving.view(MIN_ST).bind_forwarding_target(relay.view(MIN_ST)); }
            initial.at(1).bind_forwarding_target((two_hops ? surviving : relay).view(MIN_ST));
            output.subscribe(&wakes);
            apply_delta(producer.view(now), dict_delta<Int, N>({{2, 9}}).view());
            REQUIRE(wakes.calls == 1);
            REQUIRE(items.at(1).valid());
            REQUIRE(modified_positions(output) == std::vector<Int>{1});
            items.at(1).subscribe(&wakes);
        }
        items.at(1).unsubscribe(&wakes);
        output.unsubscribe(&wakes);
        CHECK(wakes.calls == 1);
        // Keyed lookup, count, iteration and the materialized delta agree.
        CHECK_FALSE(items.at(1).valid());
        CHECK(producer.view(now).valid());
        CHECK(items.at(0).valid());
        CHECK(items.size() == 2);
        CHECK(modified_positions(output).empty());
        CHECK(output.delta_value().as_bundle().at("removed").as_set().empty());
        CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<Dict>({}).view()));
    }

    /** A growing list whose position 1 follows an owned scalar producer,
        directly or through one or two live relays. The producer is destroyed
        after the list's modified-position snapshot was primed (#2208). */
    TEST_CASE("Growing list forwarding forgets a scalar position when its producer is destroyed",
              "[non-keyed-forwarding][hgraph#2208]")
    {
        const int hops = GENERATE(0, 1, 2);
        CAPTURE(hops);
        ForwardingWakeCounter wakes;
        TSOutput sibling{ts_type<N>()};
        TSOutput near_relay{TSEndpointSchema::peered(ts_type<N>())};
        TSOutput far_relay{TSEndpointSchema::peered(ts_type<N>())};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<DynList>(), TSEndpointSchema::peered(ts_type<N>()))};
        auto start   = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(sibling.view(MIN_ST));
        apply_delta(sibling.view(MIN_ST), Value{Int{4}}.view());

        const auto now    = MIN_ST + MIN_TD;
        auto       output = list.view(now);
        auto       items  = output.as_list();
        {
            TSOutput producer{ts_type<N>()};
            if (hops >= 1) { near_relay.view(MIN_ST).bind_forwarding_target(producer.view(MIN_ST)); }
            if (hops >= 2) { far_relay.view(MIN_ST).bind_forwarding_target(near_relay.view(MIN_ST)); }
            initial.at(1).bind_forwarding_target((hops == 0 ? producer : hops == 1 ? near_relay : far_relay).view(MIN_ST));
            output.subscribe(&wakes);
            apply_delta(producer.view(now), Value{Int{9}}.view());
            REQUIRE(wakes.calls == 1);
            REQUIRE(items.at(1).valid());
            REQUIRE(modified_positions(output) == std::vector<Int>{1});
            REQUIRE(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({{1, 9}}).view()));
            items.at(1).subscribe(&wakes);
        }
        items.at(1).unsubscribe(&wakes);
        output.unsubscribe(&wakes);
        CHECK(wakes.calls == 1);
        // Keyed lookup, count, iteration and the materialized delta agree.
        CHECK_FALSE(items.at(1).valid());
        CHECK(items.at(0).valid());
        CHECK(items.at(0).value().checked_as<Int>() == 4);
        CHECK(items.size() == 2);
        CHECK(modified_positions(output).empty());
        CHECK(output.delta_value().as_bundle().at("removed").as_set().empty());
        CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({}).view()));
    }

    TEST_CASE("Growing list forwarding refreshes a previously read delta within one evaluation", "[non-keyed-forwarding]")
    {
        TSOutput first{ts_type<N>()}, second{ts_type<N>()}, third{ts_type<N>()};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<DynList>(), TSEndpointSchema::peered(ts_type<N>()))};
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(first.view(MIN_ST));
        initial.at(1).bind_forwarding_target(second.view(MIN_ST));
        apply_delta(first.view(MIN_ST), Value{Int{4}}.view());
        apply_delta(second.view(MIN_ST), Value{Int{9}}.view());

        const auto now = MIN_ST + MIN_TD;
        auto output = list.view(now);
        auto child = second.view(now);
        SECTION("only clears observed on the current route remove a position")
        {
            apply_delta(third.view(MIN_ST), Value{Int{15}}.view());
            auto items = output.as_list();
            auto next  = third.view(now);
            const Value seed{start.delta_value()};
            const auto check_clear = [&] {
                CHECK(modified_positions(output).empty());
                CHECK(output.delta_value().as_bundle().at("removed").as_set().contains(Value{Int{1}}.view()));
                const Value copy{output.delta_value()};
                CHECK(copy.view().equals(dynamic_list_delta<N>({}, {1}).view()));
                TSOutput replay{ts_type<DynList>()};
                apply_delta(replay.view(MIN_ST), seed.view());
                apply_delta(replay.view(now), copy.view());
                auto result = replay.view(now);
                auto restored = result.as_list();
                CHECK(restored.size() == 2);
                CHECK_FALSE(restored.at(1).valid());
            };
            SECTION("clear before retarget")
            {
                REQUIRE(next.begin_mutation(now).invalidate());
                items.at(1).bind_forwarding_target(next);
                CHECK(modified_positions(output).empty());
                CHECK(output.delta_value().as_bundle().at("removed").as_set().size() == 0);
                CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({}).view()));
            }
            SECTION("clear after retarget")
            {
                items.at(1).bind_forwarding_target(next);
                REQUIRE(modified_positions(output) == std::vector<Int>{1});
                REQUIRE(next.begin_mutation(now).invalidate());
                SECTION("read immediately") { check_clear(); }
                SECTION("re-offer the same timeless source")
                {
                    items.at(1).bind_forwarding_target(third.view());
                    check_clear();
                }
            }
            SECTION("a cancelled sampled round trip retains the original producer's clear")
            {
                REQUIRE(child.begin_mutation(now).invalidate());
                items.at(1).bind_forwarding_target_sampled(next);
                REQUIRE(modified_positions(output) == std::vector<Int>{1});
                items.at(1).bind_forwarding_target_sampled(child);
                check_clear();
            }
        }
        SECTION("a synchronous read during clear cannot cache a missing payload")
        {
            struct Reader final : Notifiable
            {
                TSOutput *list{};
                std::vector<std::size_t> sizes;
                void notify(DateTime time) override
                {
                    sizes.push_back(list->view(time).delta_value().as_bundle().at("modified").as_map().size());
                }
            } reader;
            reader.list = &list;
            output.subscribe(&reader);
            const bool cleared = child.begin_mutation(now).invalidate();
            output.unsubscribe(&reader);
            REQUIRE(cleared);
            CHECK(reader.sizes == std::vector<std::size_t>{0});
            const auto delta = output.delta_value().as_bundle();
            CHECK_FALSE(delta.at("modified").as_map().contains(Value{Int{1}}.view()));
            CHECK(delta.at("modified").as_map().size() == 0);
            CHECK(delta.at("removed").as_set().contains(Value{Int{1}}.view()));
            CHECK(modified_positions(output).empty());
            CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({}, {1}).view()));
        }
        SECTION("write then clear")
        {
            apply_delta(child, Value{Int{10}}.view());
            REQUIRE(modified_positions(output) == std::vector<Int>{1});
            REQUIRE(child.begin_mutation(now).invalidate());
            CHECK(modified_positions(output).empty());
            CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({}, {1}).view()));
        }
        SECTION("clear then publish")
        {
            REQUIRE(child.begin_mutation(now).invalidate());
            REQUIRE(modified_positions(output).empty());
            apply_delta(child, Value{Int{12}}.view());
            CHECK(modified_positions(output) == std::vector<Int>{1});
            CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({{1, 12}}).view()));
        }
        SECTION("unbind while the sibling publishes")
        {
            auto items = output.as_list();
            items.at(1).clear_forwarding_target();
            apply_delta(first.view(now), Value{Int{5}}.view());
            CHECK(modified_positions(output) == std::vector<Int>{0});
            CHECK(Value{output.delta_value()}.view().equals(dynamic_list_delta<N>({{0, 5}}).view()));
        }
    }

    struct ClearReader final : Notifiable
    {
        explicit ClearReader(const TSOutputView &view) : source(view) { source.subscribe(this); }
        ~ClearReader() override { source.unsubscribe(this); }
        void notify(DateTime time) override { clears.push_back(source.data_view().tracking().cleared_at(time)); }

        const TSOutputView &source;
        std::vector<bool> clears;
    };

    /** Read the growing list during its first wake of a later evaluation.
        A synchronous read populates the same delta cache used after dispatch. */
    template <typename Child>
    void check_synchronous_clear(const TSOutputView &producer, const TSOutputView &to_clear, const Value &seed)
    {
        using List = TSL<Child>;
        TSOutput first{ts_type<Child>()};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<List>(), TSEndpointSchema::peered(ts_type<Child>()))};
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(first.view(MIN_ST));
        initial.at(1).bind_forwarding_target(producer);
        apply_delta(first.view(MIN_ST), seed.view());
        apply_delta(producer, seed.view());
        REQUIRE(initial.at(1).valid());

        const auto now = MIN_ST + MIN_TD;
        auto output = list.view(now);
        ClearReader wakes{producer};
        struct Reader final : Notifiable
        {
            TSOutput *list{};
            std::vector<std::size_t> sizes;
            bool removed{};
            void notify(DateTime time) override
            {
                const auto delta = list->view(time).delta_value().as_bundle();
                sizes.push_back(delta.at("modified").as_map().size());
                removed = delta.at("removed").as_set().contains(Value{Int{1}}.view());
            }
        } reader;
        reader.list = &list;
        output.subscribe(&reader);
        const bool cleared = to_clear.begin_mutation(now).invalidate();
        output.unsubscribe(&reader);
        REQUIRE(cleared);
        CHECK(wakes.clears == std::vector<bool>{true});
        CHECK(reader.sizes == std::vector<std::size_t>{0});
        CHECK(reader.removed);
        auto items = output.as_list();
        CHECK(items.size() == 2);
        CHECK(items.at(0).valid());
        CHECK_FALSE(items.at(1).valid());
        CHECK(modified_positions(output).empty());
        const auto delta = output.delta_value().as_bundle();
        CHECK(delta.at("modified").as_map().size() == 0);
        CHECK(delta.at("removed").as_set().contains(Value{Int{1}}.view()));
        const Value copy{output.delta_value()};
        CHECK(copy.view().equals(dynamic_list_delta<Child>({}, {1}).view()));
    }

    template <typename Child>
    void check_synchronous_producer_clear(const Value &seed)
    {
        const auto now = MIN_ST + MIN_TD;
        SECTION("root output")
        {
            TSOutput root{ts_type<Child>()};
            auto producer = root.view(MIN_ST);
            check_synchronous_clear<Child>(producer, producer, seed);
        }
        SECTION("bundle field")
        {
            using Holder = UnNamedTSB<Field<"v", Child>, Field<"w", N>>;
            TSOutput holder{ts_type<Holder>()};
            auto start = holder.view(MIN_ST);
            auto fields = start.as_bundle();
            auto field = fields.at("v");
            check_synchronous_clear<Child>(field, field, seed);
            CHECK(holder.view(now).modified());
        }
        SECTION("dictionary slot")
        {
            TSOutput holder{ts_type<TSD<Int, Child>>()};
            auto start = holder.view(MIN_ST);
            auto dict = start.as_dict();
            const Value key{Int{7}};
            static_cast<void>(dict.begin_mutation(MIN_ST).at(key.view()));
            auto slot = dict.at(key.view());
            SECTION("clear the slot")
            {
                check_synchronous_clear<Child>(slot, slot, seed);
                auto current = holder.view(now);
                auto retained = current.as_dict();
                CHECK(current.modified());
                REQUIRE(retained.contains(key.view()));
                CHECK_FALSE(retained.key_set().modified());
                CHECK_FALSE(retained.at(key.view()).valid());
                // A relay needs the changed slot to withdraw the value at a retained key.
                CHECK(retained.slot_modified(retained.find_slot(key.view())));
            }
            SECTION("clear the dictionary")
            {
                check_synchronous_clear<Child>(slot, start, seed);
                CHECK_FALSE(holder.view(now).valid());
                CHECK(dict.empty());
            }
        }
    }

    TEST_CASE("Growing list forwarding drops a position whose producer is cleared synchronously",
              "[non-keyed-forwarding]")
    {
        using Bundle = UnNamedTSB<Field<"x", N>>;
        SECTION("scalar") { check_synchronous_producer_clear<N>(Value{Int{9}}); }
        SECTION("set") { check_synchronous_producer_clear<TSS<Int>>(set_delta<Int>({1, 2}, {})); }
        SECTION("window") { check_synchronous_producer_clear<TSW<Int, 3, 1>>(Value{Int{9}}); }
        SECTION("bundle") { check_synchronous_producer_clear<Bundle>(tsb_delta<Bundle>(Int{9})); }
        SECTION("fixed list") { check_synchronous_producer_clear<TSL<N, 2>>(list_delta<N>({{0, 4}, {1, 9}})); }
        SECTION("growing list")
        {
            check_synchronous_producer_clear<DynList>(dynamic_list_delta<N>({{0, 4}, {1, 9}}, {}, 2));
        }
        SECTION("dictionary") { check_synchronous_producer_clear<TSD<Int, N>>(dict_delta<Int, N>({{1, 9}})); }
        SECTION("dictionary with a nested bundle in a slot")
        {
            check_synchronous_producer_clear<TSD<Int, Bundle>>(dict_delta<Int, Bundle>({{1, tsb_delta<Bundle>(Int{9})}}));
        }
    }

    TEST_CASE("Clearing a growing list field wakes a vacant fixed list only when it loses child extents",
              "[non-keyed-forwarding]")
    {
        using Fixed = TSL<DynList, 2>;
        using Holder = UnNamedTSB<Field<"v", TSL<Fixed>>>;
        TSOutput holder{ts_type<Holder>()};
        auto start = holder.view(MIN_ST);
        auto fields = start.as_bundle();
        auto field = fields.at("v");
        auto rows = field.as_list();
        rows.resize(2);
        auto vacant = rows.at(0);
        auto untouched = rows.at(1);
        auto children = vacant.as_list();
        auto first = children.at(0);
        auto second = children.at(1);
        first.as_list().resize(1);
        second.as_list().resize(2);
        REQUIRE_FALSE(vacant.valid());
        REQUIRE_FALSE(untouched.valid());

        ClearReader row_reader{vacant}, untouched_reader{untouched}, field_reader{field};
        const auto now = MIN_ST + MIN_TD;
        REQUIRE(field.begin_mutation(now).invalidate());

        CHECK(row_reader.clears == std::vector<bool>{true});
        CHECK(untouched_reader.clears.empty());
        CHECK(field_reader.clears == std::vector<bool>{true});
        CHECK(first.as_list().empty());
        CHECK(second.as_list().empty());
        CHECK(rows.empty());
    }

    TEST_CASE("Growing list forwarding retains a nested shrink to a vacant extent", "[non-keyed-forwarding]")
    {
        using Nested = TSL<DynList>;
        TSOutput sibling{ts_type<DynList>()}, nested{ts_type<DynList>()};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<Nested>(), TSEndpointSchema::peered(ts_type<DynList>()))};
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(sibling.view(MIN_ST));
        initial.at(1).bind_forwarding_target(nested.view(MIN_ST));
        apply_delta(sibling.view(MIN_ST), dynamic_list_delta<N>({{0, 4}}, {}, 1).view());
        apply_delta(nested.view(MIN_ST), dynamic_list_delta<N>({{1, 9}}, {}, 2).view());
        TSOutput replay{ts_type<Nested>()};
        apply_delta(replay.view(MIN_ST), start.delta_value());

        const auto now = MIN_ST + MIN_TD;
        const bool cut = GENERATE(false, true);
        auto output = list.view(now);
        if (cut) { output.as_list().resize(1); }
        auto child = nested.view(now);
        child.as_list().resize(1);
        REQUIRE_FALSE(child.valid());
        if (cut) { output.as_list().resize(2, TSLRegrowth::Keep); }
        REQUIRE(modified_positions(output) == std::vector<Int>{1});
        const auto modified = output.delta_value().as_bundle().at("modified").as_map();
        const auto edit = modified.at(Value{Int{1}}.view()).as_bundle();
        CHECK(edit.at("size_modified").checked_as<Int>() == 1);
        CHECK(edit.at("removed").as_set().contains(Value{Int{1}}.view()));
        const auto shrink = dynamic_list_delta<N>({}, {1}, 1);
        const auto expected = dynamic_list_delta<DynList>({{1, shrink}});
        CHECK(output.delta_value().equals(expected.view()));
        const Value copy{output.delta_value()};
        CHECK(copy.view().equals(expected.view()));
        apply_delta(replay.view(now), copy.view());
        auto result = replay.view(now);
        auto items = result.as_list();
        auto inner = items.at(1);
        CHECK(inner.as_list().size() == 1);
        CHECK_FALSE(inner.valid());
    }

    TEST_CASE("Growing list forwarding replays a sampled move followed by a vacant shrink", "[non-keyed-forwarding]")
    {
        using Nested = TSL<DynList>;
        std::size_t prior_size = 2;
        std::size_t next_size = 2;
        bool prior_shrank = false;
        bool clear_prior = false;
        bool retarget_hole = false;
        bool clear_published = false;
        bool update_before_bind = false;
        bool shrink_before_bind = false;
        SECTION("the next producer already woke before the sampled move (#2202)")
        {
            update_before_bind = true;
            SECTION("a shrink before binding does not belong to the new route") { shrink_before_bind = true; }
            SECTION("a shrink after binding reaches the first read and replay") {}
        }
        SECTION("two vacant shrinks at the same timestamp") { next_size = 3; }
        SECTION("the previous producer is invalidated between reads")
        {
            next_size = 3;
            clear_prior = true;
        }
        SECTION("a hole in the previous producer changes route before the whole clear")
        {
            next_size = 3;
            clear_prior = true;
            retarget_hole = true;
            SECTION("the other position stays published until the whole clear") {}
            SECTION("the other position already observed a clear") { clear_published = true; }
        }
        SECTION("the previous producer already truncated its tail") { prior_shrank = true; }
        SECTION("both producers start at size two") { prior_size = 2; }
        SECTION("only the new producer had a tail") { prior_size = 1; }

        TSOutput published{ts_type<N>()}, u{ts_type<N>()}, v{ts_type<N>()};
        TSOutput sibling{ts_type<DynList>()}, second{ts_type<DynList>()};
        TSOutput first = retarget_hole
            ? TSOutput{TSEndpointSchema::non_peered_list(ts_type<DynList>(), TSEndpointSchema::peered(ts_type<N>()))}
            : TSOutput{ts_type<DynList>()};
        TSOutput list{TSEndpointSchema::non_peered_list(ts_type<Nested>(), TSEndpointSchema::peered(ts_type<DynList>()))};
        auto start = list.view(MIN_ST);
        auto initial = start.as_list();
        initial.resize(2);
        initial.at(0).bind_forwarding_target(sibling.view(MIN_ST));
        initial.at(1).bind_forwarding_target(first.view(MIN_ST));
        apply_delta(sibling.view(MIN_ST), dynamic_list_delta<N>({{0, 4}}, {}, 1).view());
        if (retarget_hole) {
            auto old = first.view(MIN_ST);
            auto positions = old.as_list();
            positions.resize(prior_size);
            positions.at(0).bind_forwarding_target(published.view(MIN_ST));
            positions.at(1).bind_forwarding_target(u.view(MIN_ST));
            apply_delta(published.view(MIN_ST), Value{Int{7}}.view());
        } else {
            apply_delta(first.view(MIN_ST), dynamic_list_delta<N>({{0, 7}}, {}, prior_size).view());
        }
        apply_delta(second.view(MIN_ST), dynamic_list_delta<N>({{next_size - 1, 9}}, {}, next_size).view());
        const Value seed{start.delta_value()};

        const auto now = MIN_ST + MIN_TD;
        auto output = list.view(now);
        auto items = output.as_list();
        auto next = second.view(now);
        if (update_before_bind) { apply_delta(next, dynamic_list_delta<N>({{1, 10}}).view()); }
        if (shrink_before_bind) {
            next.as_list().resize(1);
            items.at(1).bind_forwarding_target_sampled(next);
            CHECK(modified_positions(output).empty());
            CHECK(output.delta_value().as_bundle().at("removed").as_set().empty());
            REQUIRE(items.at(1).resample_forwarding_target());
            CHECK(modified_positions(output).empty());
            CHECK(output.delta_value().as_bundle().at("removed").as_set().empty());
            return;
        }
        if (prior_shrank) {
            auto old = first.view(now);
            old.as_list().resize(1);
        }
        items.at(1).bind_forwarding_target_sampled(next);
        const auto inner_edit = [](const ValueView &delta) {
            return delta.as_bundle().at("modified").as_map().at(Value{Int{1}}.view()).as_bundle();
        };
        if (next_size == 3) {
            next.as_list().resize(2);
            const auto first_read = output.delta_value();
            const auto edit = inner_edit(first_read);
            const auto size = edit.at("size_modified");
            const auto removed = edit.at("removed").as_set();
            CHECK(size.checked_as<Int>() == 2);
            CHECK(removed.contains(Value{Int{0}}.view()));
            REQUIRE(removed.size() == 1);
            const auto key = *removed.begin();
            const auto modified = edit.at("modified").as_map();
            const Value snapshot{first_read};

            if (clear_prior) {
                auto old = first.view(now);
                if (retarget_hole) {
                    auto positions = old.as_list();
                    positions.at(1).bind_forwarding_target(v.view(now));
                    REQUIRE(modified_positions(old).empty());
                    REQUIRE(old.delta_value().as_bundle().at("removed").as_set().empty());
                    if (clear_published) {
                        auto source = published.view(now);
                        REQUIRE(source.begin_mutation(now).invalidate());
                    }
                }
                REQUIRE(old.begin_mutation(now).invalidate());
                const Value after_clear{output.delta_value()};
                CHECK(inner_edit(after_clear.view()).at("size_modified").checked_as<Int>() == 2);
                const auto copied_removals = inner_edit(after_clear.view()).at("removed").as_set();
                CHECK(copied_removals.size() == 1);
                CHECK(copied_removals.contains(Value{Int{0}}.view()));
                CHECK(removed.size() == 1);
                CHECK(removed.contains(Value{Int{0}}.view()));
                CHECK_FALSE(removed.contains(Value{Int{1}}.view()));
            }
            next.as_list().resize(1);
            const Value refreshed{output.delta_value()};
            CHECK(inner_edit(refreshed.view()).at("size_modified").checked_as<Int>() == 1);
            CHECK(size.checked_as<Int>() == 1);
            CHECK(removed.size() == 2);
            CHECK(key.checked_as<Int>() == 0);
            CHECK(modified.empty());
            CHECK(inner_edit(snapshot.view()).at("size_modified").checked_as<Int>() == 2);
            CHECK(inner_edit(snapshot.view()).at("removed").as_set().size() == 1);
        } else {
            next.as_list().resize(1);
        }
        const auto borrowed = output.delta_value();
        const Value copy{borrowed};
        REQUIRE_FALSE(items.at(1).valid());
        REQUIRE(next.as_list().size() == 1);
        const auto check_replay = [&](const ValueView &delta) {
            TSOutput replay{ts_type<Nested>()};
            apply_delta(replay.view(MIN_ST), seed.view());
            apply_delta(replay.view(now), delta);
            auto result = replay.view(now);
            auto restored = result.as_list();
            CHECK(restored.at(0).valid());
            auto inner = restored.at(1);
            CHECK(inner.as_list().size() == 1);
            CHECK_FALSE(inner.valid());
            REQUIRE(delta.as_bundle().at("modified").as_map().contains(Value{Int{1}}.view()));
            const auto edit = inner_edit(delta);
            CHECK(edit.at("size_modified").checked_as<Int>() == 1);
            CHECK(edit.at("removed").as_set().contains(Value{Int{0}}.view()));
            CHECK(edit.at("removed").as_set().contains(Value{Int{1}}.view()) == (prior_size == 2));
            CHECK(edit.at("removed").as_set().size() == prior_size);
        };
        check_replay(copy.view());
        check_replay(borrowed);
        REQUIRE(modified_positions(output) == std::vector<Int>{1});
    }

    TEST_CASE("Assembled fixed-list delta omits a withdrawn non-keyed child", "[non-keyed-forwarding]")
    {
        // hgraph#2058: a non-keyed follower that loses its value reads
        // unmodified with no delta (TS-17), so its parent's delta has no entry
        // for it. The link's withdrawal stamp used to add an unset one.
        auto      &registry = TypeRegistry::instance();
        const auto next     = MIN_ST + MIN_TD;
        for (const auto &kind : withdrawn_children())
        {
            CAPTURE(kind.name);
            const auto endpoint = TSEndpointSchema::peered(kind.schema);
            const auto *list    = registry.tsl(kind.schema, 2);
            const auto *root    = registry.un_named_tsb({{"items", list}});
            TSOutput first{kind.schema}, second{kind.schema}, sibling{kind.schema}, unpublished{kind.schema};
            apply_delta(first.view(MIN_ST), kind.first.view());
            apply_delta(second.view(MIN_ST), kind.second.view());
            apply_delta(sibling.view(MIN_ST), kind.first.view());

            TSInput input{TSInputBuilderFactory::checked_builder_for(
                *root, TSEndpointSchema::non_peered(root, {TSEndpointSchema::non_peered_list(list, endpoint)}))};
            const auto items = [&](DateTime time) {
                const auto parent = input.view(nullptr, time);
                const auto bundle = parent.as_bundle();
                return bundle.field("items");
            };
            const auto bind = [&](std::size_t index, TSOutput &output, DateTime time) {
                const auto view     = items(time);
                const auto children = view.as_list();
                children[index].bind_output_sampled(output.view(time), time);
            };
            bind(0, first, MIN_ST);
            bind(1, sibling, MIN_ST);
            REQUIRE(modified_positions(items(MIN_ST)) == std::vector<Int>{0, 1});

            SECTION(std::string{kind.name} + ": withdrawn alone")
            {
                bind(0, unpublished, next);
                const auto view     = items(next);
                const auto children = view.as_list();
                REQUIRE_FALSE(children[0].valid());
                REQUIRE_FALSE(children[0].modified());
                CHECK(modified_positions(view).empty());
            }
            SECTION(std::string{kind.name} + ": withdrawn while its sibling ticks")
            {
                bind(0, unpublished, next);
                apply_delta(sibling.view(next), kind.second.view());
                const auto view = items(next);
                REQUIRE(modified_positions(view) == std::vector<Int>{1});
                const Value one{Int{1}};
                CHECK(view.delta_value().as_bundle().at("modified").as_map().at(one.view()).has_value());
            }
            SECTION(std::string{kind.name} + ": moved to a published output")
            {
                bind(0, second, next);
                CHECK(modified_positions(items(next)) == std::vector<Int>{0});
            }
            SECTION(std::string{kind.name} + ": withdrawn, then moved to a published output")
            {
                bind(0, unpublished, next);
                bind(0, second, next);
                CHECK(modified_positions(items(next)) == std::vector<Int>{0});
            }
            SECTION(std::string{kind.name} + ": the new output publishes in the withdrawal cycle")
            {
                bind(0, unpublished, next);
                apply_delta(unpublished.view(next), kind.second.view());
                CHECK(modified_positions(items(next)) == std::vector<Int>{0});
            }
        }
    }

    /** Publishes a list of references whose first position designates either
        source, whether or not it has published. The follower's list gets one
        link per position, and each link binds its designation directly. */
    struct SelectedReferenceList
    {
        static void eval(In<"select_right", TS<Bool>> select_right,
                         In<"left", N, InputActivity::Passive, InputValidity::Unchecked> left,
                         In<"right", N, InputActivity::Passive, InputValidity::Unchecked> right,
                         In<"sibling", N, InputActivity::Passive, InputValidity::Unchecked> sibling,
                         Out<TSL<REF<N>, 2>> out)
        {
            out[0].set(select_right.value() ? right.reference() : left.reference());
            out[1].set(sibling.reference());
        }
    };

    /** ``to_json(delta=True)`` writes an assembled list's delta as it reads. */
    struct SelectedListDeltaJson
    {
        static Port<TS<Str>> compose(Wiring &w, Port<N> left, Port<N> right, Port<TS<Bool>> select_right,
                                     Port<N> sibling)
        {
            const auto items = wire<SelectedReferenceList>(w, select_right, left, right, sibling);
            return wire<stdlib::to_json>(w, items, Bool{true}).as<TS<Str>>();
        }
    };

    TEST_CASE("A reference moved to an unpublished output leaves no entry in a list delta", "[non-keyed-forwarding]")
    {
        stdlib::register_standard_operators();
        // Cycle 2 selects ``right`` before it has published; cycle 3 is its
        // first publication.
        CHECK_OUTPUT(eval_node<SelectedListDeltaJson>(values<Int>(1), values<Int>(none, none, 3),
                                                      values<Bool>(false, true), values<Int>(5, 6)),
                     values<Str>(Str{"{\"removed\": [], \"modified\": {\"0\": 1, \"1\": 5}}"}, Str{"{\"removed\": [], \"modified\": {\"1\": 6}}"},
                                 Str{"{\"removed\": [], \"modified\": {\"0\": 3}}"}));
    }

    template <typename Child> struct SelectedReferenceListOf
    {
        static void eval(In<"select_right", TS<Bool>> select_right,
                         In<"left", Child, InputActivity::Passive, InputValidity::Unchecked> left,
                         In<"right", Child, InputActivity::Passive, InputValidity::Unchecked> right,
                         In<"sibling", Child, InputActivity::Passive, InputValidity::Unchecked> sibling,
                         Out<TSL<REF<Child>, 2>> out)
        {
            out[0].set(select_right.value() ? right.base().reference() : left.base().reference());
            out[1].set(sibling.base().reference());
        }
    };

    template <typename Child> struct SelectedListOfDeltaJson
    {
        static Port<TS<Str>> compose(Wiring &w, Port<Child> left, Port<Child> right, Port<TS<Bool>> select_right,
                                     Port<Child> sibling)
        {
            const auto items = wire<SelectedReferenceListOf<Child>>(w, select_right, left, right, sibling);
            return wire<stdlib::to_json>(w, items, Bool{true}).template as<TS<Str>>();
        }
    };

    template <typename Child> struct SelectedReferenceBundleOf
    {
        using PairRef = UnNamedTSB<Field<"child", REF<Child>>, Field<"sibling", REF<N>>>;

        static void eval(In<"select_right", TS<Bool>> select_right,
                         In<"left", Child, InputActivity::Passive, InputValidity::Unchecked> left,
                         In<"right", Child, InputActivity::Passive, InputValidity::Unchecked> right,
                         In<"sibling", N, InputActivity::Passive, InputValidity::Unchecked> sibling,
                         Out<PairRef> out)
        {
            out.template field<"child">().set(
                select_right.value() ? right.base().reference() : left.base().reference());
            out.template field<"sibling">().set(sibling.reference());
        }
    };

    struct InspectSampledListAndBundleDelta
    {
        using PairList   = TSL<N, 2>;
        using PairBund   = UnNamedTSB<Field<"num", N>, Field<"text", TS<Str>>>;
        using ParentList = TSL<PairList, 2>;
        using ParentBund = UnNamedTSB<Field<"child", PairBund>, Field<"sibling", N>>;

        static Port<N> compose(Wiring &w, Port<PairList> left_list, Port<PairList> right_list,
                               Port<PairBund> left_bund, Port<PairBund> right_bund,
                               Port<TS<Bool>> select_right, Port<PairList> sibling_list, Port<N> sibling_num)
        {
            struct ReadDeltas
            {
                static void eval(In<"lists", ParentList> lists, In<"bund", ParentBund> bund, Out<N> out)
                {
                    Int total{0};
                    const Value k0{Int{0}};
                    const Value k1{Int{1}};
                    if (lists.modified())
                    {
                        const auto list_delta = lists.delta_value().as_indexed();
                        const auto mod_map    = list_delta.at(1).as_map();
                        if (mod_map.contains(k0.view()))
                        {
                            const auto child_mod = mod_map.at(k0.view()).as_indexed().at(1).as_map();
                            if (child_mod.contains(k0.view())) { total += child_mod.at(k0.view()).template checked_as<Int>(); }
                            if (child_mod.contains(k1.view())) { total += child_mod.at(k1.view()).template checked_as<Int>(); }
                        }
                        if (mod_map.contains(k1.view()))
                        {
                            const auto child_mod = mod_map.at(k1.view()).as_indexed().at(1).as_map();
                            if (child_mod.contains(k0.view())) { total += Int{10} * child_mod.at(k0.view()).template checked_as<Int>(); }
                            if (child_mod.contains(k1.view())) { total += Int{10} * child_mod.at(k1.view()).template checked_as<Int>(); }
                        }
                    }
                    if (bund.modified())
                    {
                        const auto bund_delta = bund.delta_value().as_indexed();
                        if (bund_delta.element_valid(0))
                        {
                            const auto child_bund = bund_delta.at(0).as_indexed();
                            if (child_bund.element_valid(0)) { total += child_bund.at(0).template checked_as<Int>(); }
                        }
                        if (bund_delta.element_valid(1))
                        {
                            total += bund_delta.at(1).template checked_as<Int>();
                        }
                    }
                    out.set(total);
                }
            };

            const auto ref_list = wire<SelectedReferenceListOf<PairList>>(w, select_right, left_list, right_list, sibling_list);
            const auto ref_bund = wire<SelectedReferenceBundleOf<PairBund>>(w, select_right, left_bund, right_bund, sibling_num);
            return wire<ReadDeltas>(w, ref_list.template as<ParentList>(), ref_bund.template as<ParentBund>());
        }
    };

    TEST_CASE("Sampled list, growing-list, bundle, dict and set children keep delta values in TSL and TSB deltas",
              "[non-keyed-forwarding][hgraph#2089]")
    {
        using namespace std::string_literals;
        stdlib::register_standard_operators();

        using FixedChild = TSL<N, 2>;
        CHECK_OUTPUT(
            eval_node<SelectedListOfDeltaJson<FixedChild>>(
                values<Value>(list_delta<N>({{0, 1}, {1, 2}})),
                values<Value>(list_delta<N>({{0, 10}, {1, 20}}), list_delta<N>({{0, 11}})),
                values<Bool>(false, true),
                values<Value>(list_delta<N>({{0, 3}, {1, 4}}), list_delta<N>({{0, 5}, {1, 6}}))),
            values<Str>(
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [], \"modified\": {\"0\": 1, \"1\": 2}}, \"1\": {\"removed\": [], \"modified\": {\"0\": 3, \"1\": 4}}}}"},
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [], \"modified\": {\"0\": 11, \"1\": 20}}, \"1\": {\"removed\": [], \"modified\": {\"0\": 5, \"1\": 6}}}}"}));

        using GrowingChild = TSL<N>;
        CHECK_OUTPUT(
            eval_node<SelectedListOfDeltaJson<GrowingChild>>(
                values<Value>(dynamic_list_delta<N>({{0, 1}, {1, 2}}, {}, std::size_t{2})),
                values<Value>(dynamic_list_delta<N>({{0, 7}, {1, 8}}, {}, std::size_t{2})),
                values<Bool>(false, true),
                values<Value>(dynamic_list_delta<N>({{0, 3}}, {}, std::size_t{1}),
                              dynamic_list_delta<N>({{0, 4}}, {}, std::size_t{1}))),
            values<Str>(
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [], \"modified\": {\"0\": 1, \"1\": 2}, \"size_modified\": 2}, \"1\": {\"removed\": [], \"modified\": {\"0\": 3}, \"size_modified\": 1}}}"},
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [], \"modified\": {\"0\": 7, \"1\": 8}, \"size_modified\": 2}, \"1\": {\"removed\": [], \"modified\": {\"0\": 4}}}}"}));

        using DictChild = TSD<Str, N>;
        CHECK_OUTPUT(
            eval_node<SelectedListOfDeltaJson<DictChild>>(
                values<Value>(dict_delta<Str, N>({{"a"s, 1}})),
                values<Value>(dict_delta<Str, N>({{"b"s, 9}})),
                values<Bool>(false, true),
                values<Value>(dict_delta<Str, N>({{"c"s, 2}}), dict_delta<Str, N>({{"c"s, 3}}))),
            values<Str>(
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [], \"modified\": {\"a\": 1}}, \"1\": {\"removed\": [], \"modified\": {\"c\": 2}}}}"},
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [\"a\"], \"modified\": {\"b\": 9}}, \"1\": {\"removed\": [], \"modified\": {\"c\": 3}}}}"}));

        using SetChild = TSS<Int>;
        CHECK_OUTPUT(
            eval_node<SelectedListOfDeltaJson<SetChild>>(
                values<Value>(set_delta<Int>({1}, {})),
                values<Value>(set_delta<Int>({9}, {})),
                values<Bool>(false, true),
                values<Value>(set_delta<Int>({2}, {}), set_delta<Int>({3}, {}))),
            values<Str>(
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"added\": [1], \"removed\": []}, \"1\": {\"added\": [2], \"removed\": []}}}"},
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"added\": [9], \"removed\": [1]}, \"1\": {\"added\": [3], \"removed\": []}}}"}));

        using PairBund = InspectSampledListAndBundleDelta::PairBund;
        CHECK_OUTPUT(
            eval_node<InspectSampledListAndBundleDelta>(
                values<Value>(list_delta<N>({{0, 1}, {1, 2}})),
                values<Value>(list_delta<N>({{0, 10}, {1, 20}}), list_delta<N>({{0, 11}})),
                values<Value>(tsb_delta<PairBund>(100, "x"s)),
                values<Value>(tsb_delta<PairBund>(200, "y"s)),
                values<Bool>(false, true),
                values<Value>(list_delta<N>({{0, 3}, {1, 4}}), list_delta<N>({{0, 5}, {1, 6}}),
                              list_delta<N>({{0, 9}, {1, 10}})),
                values<Int>(7, 8)),
            // Cycle 0: (1 + 2) + 10*(3 + 4) + 100 + 7 = 180
            // Cycle 1: (11 + 20) + 10*(5 + 6) + 200 + 8 = 349
            // Cycle 2: only outer index 1 ticks -> 10*(9 + 10) = 190
            values<Int>(180, 349, 190));

        // Sampled TSD with one valid key and one live, unpublished scalar child
        // skips the unpublished child when capturing its sampled delta.
        struct MakeDictWithLiveUnpublishedChild
        {
            static void eval(In<"cmd", N> cmd, Out<DictChild> out)
            {
                if (cmd.value() == 0)
                {
                    out.set(Str{"good"}, Int{10});
                    static_cast<void>(out.at(Str{"empty"}));
                    return;
                }
                if (cmd.value() == 1)
                {
                    out.set(Str{"good"}, Int{20});
                }
            }
        };
        struct SamplePartialDict
        {
            static Port<TS<Str>> compose(Wiring &w, Port<N> left_cmd, Port<N> right_cmd, Port<TS<Bool>> select_right,
                                         Port<DictChild> sibling)
            {
                const auto left  = wire<MakeDictWithLiveUnpublishedChild>(w, left_cmd);
                const auto right = wire<MakeDictWithLiveUnpublishedChild>(w, right_cmd);
                const auto items = wire<SelectedReferenceListOf<DictChild>>(w, select_right, left, right, sibling);
                return wire<stdlib::to_json>(w, items, Bool{true}).template as<TS<Str>>();
            }
        };
        CHECK_OUTPUT(
            eval_node<SamplePartialDict>(
                values<Int>(0),
                values<Int>(0, 1),
                values<Bool>(false, true),
                values<Value>(dict_delta<Str, N>({{"s"s, 1}}), dict_delta<Str, N>({{"s"s, 2}}))),
            values<Str>(
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [], \"modified\": {\"good\": 10}}, \"1\": {\"removed\": [], \"modified\": {\"s\": 1}}}}"},
                Str{"{\"removed\": [], \"modified\": {\"0\": {\"removed\": [], \"modified\": {\"good\": 20}}, \"1\": {\"removed\": [], \"modified\": {\"s\": 2}}}}"}));
    }
}  // namespace
