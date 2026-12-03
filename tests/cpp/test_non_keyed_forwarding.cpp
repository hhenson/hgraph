#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/types/generated.h>
#include <hgraph/types/time_series/ts_delta.h>

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>
#include <iostream>
#include <optional>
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
}  // namespace
