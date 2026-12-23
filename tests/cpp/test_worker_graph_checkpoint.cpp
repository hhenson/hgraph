// Whole-graph recovery of a stepped graph (RFC 0039, "Whole-graph coordinator").
//
// A worker-hosted graph is captured between two steps and a fresh graph is
// started from that image. The one property worth having is that the break is
// invisible: every test that restores compares the interrupted run, cycle for
// cycle, with a run that was never interrupted.
//
// The image crosses the break as BYTES, because that is how it will cross a
// worker channel -- an image that survives only as an owned object proves
// nothing about the transport form.

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/component.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/checkpoint_codec.h>
#include <hgraph/runtime/distributed_child.h>
#include <hgraph/runtime/executor.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/static_schema.h>

#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <cstdint>
#include <optional>
#include <random>
#include <string>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::distributed;
    using namespace hgraph::testing;
    using Catch::Matchers::ContainsSubstring;

    using KeyedInts    = TSD<Int, TS<Int>>;
    using RunningState = TSB<"worker_checkpoint_state", Field<"total", TS<Int>>>;

    /** Per-key state that a lost, repeated or re-ticked cycle changes. */
    struct Accumulate
    {
        static constexpr auto name = "worker_checkpoint_accumulate";
        static void eval(In<"ts", TS<Int>> ts, RecordableState<RunningState> state, Out<TS<Int>> out)
        {
            auto      total = state.field<"total">();
            const Int value = (total.valid() ? total.value().checked_as<Int>() : 0) + ts.value();
            total.set(value);
            out.set(value);
        }
    };
    struct AccumulateG
    {
        static constexpr auto name = "worker_checkpoint_accumulate_g";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<Accumulate>(w, ts).as<TS<Int>>();
        }
    };

    /** The mask names the live keys: a set bit ticks its key, a clear one removes it. */
    struct Spread
    {
        static constexpr auto name = "worker_checkpoint_spread";
        static void           eval(In<"in", TS<Int>> in, Out<KeyedInts> out)
        {
            const Int mask = in.value();
            for (Int key = 0; key < 8; ++key)
            {
                if ((mask & (Int{1} << key)) != 0) { out[key].set(key + 1); }
                else { (void)out.erase(key); }
            }
        }
    };

    /**
     * Key-sensitive, so two keys that swapped totals do not cancel.
     *
     * ``scale`` comes from a ``const_``, which schedules itself on start. A
     * restored start that let that bootstrap schedule survive would re-tick the
     * constant and evaluate this node on a cycle nothing was staged for.
     */
    struct Digest
    {
        static constexpr auto name = "worker_checkpoint_digest";
        static void           eval(In<"d", KeyedInts> d, In<"scale", TS<Int>> scale, Out<TS<Int>> out)
        {
            Int total = 0;
            for (auto &&[key, child] : d.valid_items()) { total += (key.checked_as<Int>() + 1) * child.value(); }
            out.set(total * scale.value());
        }
    };

    /** The shape a ``dmap_`` worker hosts: staged in, a keyed ``map_``, read out. */
    template <fixed_string Slot> struct KeyedWorker
    {
        static constexpr auto name = "worker_checkpoint_keyed_graph";
        static void           compose(Wiring &w)
        {
            const auto enclosing = w.checkpoint_component("worker");
            auto       in        = wire<boundary_source_impl, TS<Int>>(w, Str{Slot.sv()});
            auto       dict      = wire<Spread>(w, in).template as<KeyedInts>();
            auto       totals    = wire<stdlib::map_>(w, fn<AccumulateG>(), dict).template as<KeyedInts>();
            auto       scale     = wire<stdlib::const_>(w, Int{2}).template as<TS<Int>>();
            wire<boundary_sink_impl>(w, wire<Digest>(w, totals, scale), Str{"out"});
            (void)w.checkpoint_component(enclosing);
        }
    };
    using Worker = KeyedWorker<"in">;

    /**
     * Arms a ``NodeScheduler`` alarm in ``start``, as a ``dmap_`` owner does.
     * The alarm lives twice: in the graph's schedule slot and in the node's
     * own scheduler state.
     */
    struct ArmedAtStart
    {
        static constexpr auto name = "worker_checkpoint_armed_at_start";
        static const NodeCheckpointOps &checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{.supported = true};
            return ops;
        }
        static void start(NodeScheduler scheduler) { scheduler.schedule(scheduler.now()); }
        static void eval(In<"ts", TS<Int>, InputValidity::Unchecked> ts, NodeScheduler, Out<TS<Int>> out)
        {
            if (ts.modified()) { out.set(ts.value()); }
        }
    };
    struct ArmedWorker
    {
        static constexpr auto name = "worker_checkpoint_armed_graph";
        static void           compose(Wiring &w)
        {
            const auto enclosing = w.checkpoint_component("worker");
            auto       in        = wire<boundary_source_impl, TS<Int>>(w, Str{"in"});
            wire<boundary_sink_impl>(w, wire<ArmedAtStart>(w, in), Str{"out"});
            (void)w.checkpoint_component(enclosing);
        }
    };

    struct CountReferenceObservations
    {
        static constexpr auto name = "worker_checkpoint_count_reference_observations";
        static void           eval(In<"ts", REF<TS<Int>>> ts, In<"values", TS<Int>, InputValidity::Unchecked> values,
                                   RecordableState<RunningState> state, Out<TS<Int>> out) {
            if (!ts.modified() && !values.modified()) { return; }
            auto      total = state.field<"total">();
            const Int count = (total.valid() ? total.value().checked_as<Int>() : 0) + 1;
            total.set(count);
            out.set(count);
        }
    };
    struct ReferenceObservationWorker
    {
        static constexpr auto name = "worker_checkpoint_reference_observation_graph";
        static void           compose(Wiring &w) {
            const auto enclosing = w.checkpoint_component("worker");
            auto       input     = wire<boundary_source_impl, TS<Int>>(w, Str{"in"});
            wire<boundary_sink_impl>(w, wire<CountReferenceObservations>(w, input, input), Str{"out"});
            (void)w.checkpoint_component(enclosing);
        }
    };
    struct SelectedReferenceObservationWorker
    {
        static constexpr auto name = "worker_checkpoint_selected_reference_observation_graph";
        static void           compose(Wiring &w) {
            for (const auto component : {"saved", "fresh"}) {
                const auto enclosing = w.checkpoint_component(component);
                auto       input     = wire<boundary_source_impl, TS<Int>>(w, Str{component} + "_in");
                wire<boundary_sink_impl>(w, wire<CountReferenceObservations>(w, input, input), Str{component} + "_out");
                (void)w.checkpoint_component(enclosing);
            }
        }
    };
    struct ReferenceObservationBody
    {
        static Port<TS<Int>> compose(Wiring &w, NamedPort<"ts", TS<Int>> input) {
            return wire<CountReferenceObservations>(w, input, input);
        }
    };
    struct ImmediateReferenceInput
    {
        static void start(Scalar<"value", Int> value, Out<TS<Int>> out) { out.set(value.value()); }
        static void eval(Scalar<"value", Int>, Out<TS<Int>>) {}
    };
    template <Int Value> struct ImmediateReferenceComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>) {
            return stdlib::component<ReferenceObservationBody>(w, "reference_observations",
                                                               wire<ImmediateReferenceInput>(w, Int{Value}));
        }
    };

    /** The same graph outside any checkpoint scope: its nodes have no identity. */
    struct UnscopedWorker
    {
        static constexpr auto name = "worker_checkpoint_unscoped_graph";
        static void           compose(Wiring &w)
        {
            auto in = wire<boundary_source_impl, TS<Int>>(w, Str{"in"});
            wire<boundary_sink_impl>(w, wire<Accumulate>(w, in), Str{"out"});
        }
    };

    /** One change of a dictionary per cycle at most, from four bits of the
        input: a key 0..3 and whether to erase it, or no tick for zero. */
    template <int Shift> struct Change
    {
        static constexpr auto name = "worker_checkpoint_change";
        static void           eval(In<"in", TS<Int>> in, Out<KeyedInts> out)
        {
            const Int part = (in.value() >> Shift) & 0xF;
            if (part == 0) { return; }
            const Int key = part & 3;
            if ((part & 8) != 0) { (void)out.erase(key); }
            else { out[key].set(in.value()); }
        }
    };
    struct KeysOf
    {
        static constexpr auto name = "worker_checkpoint_keys_of";
        static void           eval(In<"d", KeyedInts> d, Out<TSS<Int>> out)
        {
            for (const ValueView &key : d.added_keys()) { (void)out.add(key.checked_as<Int>()); }
            for (const ValueView &key : d.removed_keys()) { (void)out.remove(key.checked_as<Int>()); }
        }
    };
    struct SetDigest
    {
        static constexpr auto name = "worker_checkpoint_set_digest";
        static void           eval(In<"s", TSS<Int>> s, Out<TS<Int>> out)
        {
            Int total = 0;
            for (const Int key : s.values()) { total += Int{1} << key; }
            out.set(total);
        }
    };
    struct LargestKey
    {
        static constexpr auto name = "worker_checkpoint_largest_key";
        static void           eval(In<"d", KeyedInts> d, Out<TS<Int>> out)
        {
            Int largest = 4;
            for (const ValueView &key : d.keys()) { largest = std::max(largest, key.checked_as<Int>() + 5); }
            out.set(largest);
        }
    };

    struct UnionOfPassive
    {
        static Port<TS<Int>> compose(Wiring &w, Port<KeyedInts> active, Port<KeyedInts> quiet)
        {
            auto joined = wire<stdlib::bit_or>(w, active, passive(quiet)).template as<KeyedInts>();
            return wire<Digest>(w, joined, wire<stdlib::const_>(w, Int{2}).template as<TS<Int>>()).template as<TS<Int>>();
        }
    };
    struct RekeyOfPassive
    {
        static Port<TS<Int>> compose(Wiring &w, Port<KeyedInts> active, Port<KeyedInts> quiet)
        {
            auto keyed = wire<stdlib::rekey>(w, passive(quiet), active).template as<KeyedInts>();
            return wire<Digest>(w, keyed, wire<stdlib::const_>(w, Int{2}).template as<TS<Int>>()).template as<TS<Int>>();
        }
    };
    struct AdjustPassive
    {
        static Port<TS<Int>> compose(Wiring &w, Port<KeyedInts> active, Port<KeyedInts> quiet)
        {
            auto members = wire<KeysOf>(w, quiet).template as<TSS<Int>>();
            auto scalar  = wire<LargestKey>(w, active).template as<TS<Int>>();
            return wire<SetDigest>(w, wire<stdlib::add_>(w, passive(members), scalar).template as<TSS<Int>>())
                .template as<TS<Int>>();
        }
    };

    /** ``Body`` over two dictionaries that change in different cycles. */
    template <typename Body> struct TwoDictWorker
    {
        static constexpr auto name = "worker_checkpoint_two_dict_graph";
        static void           compose(Wiring &w)
        {
            const auto enclosing = w.checkpoint_component("worker");
            auto       in        = wire<boundary_source_impl, TS<Int>>(w, Str{"in"});
            auto       active    = wire<Change<0>>(w, in).template as<KeyedInts>();
            auto       quiet     = wire<Change<4>>(w, in).template as<KeyedInts>();
            wire<boundary_sink_impl>(w, Body::compose(w, active, quiet), Str{"out"});
            (void)w.checkpoint_component(enclosing);
        }
    };

    /** The selector of ``MovingDictWorker``: bits 12 and 13 say which operand
        to take from now on, or no tick for zero. */
    struct Selection
    {
        static constexpr auto name = "worker_checkpoint_selection";
        static void           eval(In<"in", TS<Int>> in, Out<TS<Int>> out)
        {
            const Int part = (in.value() >> 12) & 3;
            if (part != 0) { out.set(part & 1); }
        }
    };
    struct IsFirst
    {
        static constexpr auto name = "worker_checkpoint_is_first";
        static void           eval(In<"pick", TS<Int>> pick, Out<TS<Bool>> out) { out.set(pick.value() == 1); }
    };

    using IntsPort = Port<KeyedInts>;
    IntsPort select_dict(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort second)
    {
        auto condition = wire<IsFirst>(w, pick).as<TS<Bool>>();
        return wire<stdlib::if_then_else>(w, condition, first, second).as<KeyedInts>();
    }
    template <typename L, typename R> IntsPort union_of(Wiring &w, L lhs, R rhs)
    {
        return wire<stdlib::bit_or>(w, lhs, rhs).template as<KeyedInts>();
    }

    struct MovingLhs
    {
        static IntsPort compose(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort second, IntsPort other)
        {
            return union_of(w, select_dict(w, pick, first, second), other);
        }
    };
    struct MovingRhs
    {
        static IntsPort compose(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort second, IntsPort other)
        {
            return union_of(w, other, select_dict(w, pick, first, second));
        }
    };
    struct MovingBoth
    {
        static IntsPort compose(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort second, IntsPort other)
        {
            auto lhs = select_dict(w, pick, first, second);
            return union_of(w, lhs, select_dict(w, pick, other, lhs));
        }
    };
    struct MovingPassive
    {
        static IntsPort compose(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort second, IntsPort other)
        {
            return union_of(w, passive(select_dict(w, pick, first, second)), other);
        }
    };
    struct MovingBesidePassive
    {
        static IntsPort compose(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort second, IntsPort other)
        {
            return union_of(w, select_dict(w, pick, first, second), passive(other));
        }
    };
    using NestedInts = TSD<Int, KeyedInts>;
    /** ``d`` in two groups, odd and even keys. A union takes the whole of a
        group from one operand, and a group can stand still. */
    struct Nest
    {
        static constexpr auto name = "worker_checkpoint_nest";
        static void           eval(In<"d", KeyedInts> d, Out<NestedInts> out)
        {
            for (const ValueView &key : d.removed_keys())
            {
                const Int value = key.checked_as<Int>();
                (void)out[value & 1].erase(value);
            }
            for (auto &&[key, child] : d.modified_items())
            {
                const Int value = key.checked_as<Int>();
                out[value & 1][value].set(child.value());
            }
        }
    };
    struct Unnest
    {
        static constexpr auto name = "worker_checkpoint_unnest";
        static void           eval(In<"d", NestedInts> d, Out<KeyedInts> out)
        {
            std::vector<std::pair<Int, Int>> held;
            for (auto &&[outer, inner] : d.valid_items())
            {
                for (auto &&[key, child] : inner.valid_items())
                {
                    held.emplace_back(key.checked_as<Int>(), child.value());
                }
            }
            for (Int key = 0; key < 4; ++key)
            {
                if (std::ranges::none_of(held, [&](const auto &item) { return item.first == key; }))
                {
                    (void)out.erase(key);
                }
            }
            for (const auto &[key, value] : held) { out[key].set(value); }
        }
    };
    struct MovingNested
    {
        static IntsPort compose(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort second, IntsPort other)
        {
            const auto nest      = [&](IntsPort d) { return wire<Nest>(w, d).template as<NestedInts>(); };
            auto       condition = wire<IsFirst>(w, pick).as<TS<Bool>>();
            auto       moving =
                wire<stdlib::if_then_else>(w, condition, nest(first), nest(second)).template as<NestedInts>();
            auto joined = wire<stdlib::bit_or>(w, moving, nest(other)).template as<NestedInts>();
            return wire<Unnest>(w, joined).template as<KeyedInts>();
        }
    };
    /** The operands do not move, but a new branch samples both of them. */
    template <bool Swap> struct UnionBranch
    {
        static constexpr auto name = "worker_checkpoint_union_branch";
        static IntsPort       compose(Wiring &w, IntsPort lhs, IntsPort rhs)
        {
            return Swap ? union_of(w, rhs, lhs) : union_of(w, lhs, rhs);
        }
    };
    struct UnionInSwitch
    {
        static IntsPort compose(Wiring &w, Port<TS<Int>> pick, IntsPort first, IntsPort, IntsPort other)
        {
            return wire<stdlib::switch_, KeyedInts>(
                w, pick, stdlib::switch_cases({{Value{Int{0}}, fn<UnionBranch<false>>()},
                                               {Value{Int{1}}, fn<UnionBranch<true>>()}}),
                first, other);
        }
    };

    /** ``Body`` over three dictionaries and a selector that moves an operand. */
    template <typename Body> struct MovingDictWorker
    {
        static constexpr auto name = "worker_checkpoint_moving_dict_graph";
        static void           compose(Wiring &w)
        {
            const auto enclosing = w.checkpoint_component("worker");
            auto       in        = wire<boundary_source_impl, TS<Int>>(w, Str{"in"});
            auto       pick      = wire<Selection>(w, in).template as<TS<Int>>();
            auto       first     = wire<Change<0>>(w, in).template as<KeyedInts>();
            auto       second    = wire<Change<4>>(w, in).template as<KeyedInts>();
            auto       other     = wire<Change<8>>(w, in).template as<KeyedInts>();
            auto       scale     = wire<stdlib::const_>(w, Int{2}).template as<TS<Int>>();
            auto       joined    = Body::compose(w, pick, first, second, other);
            wire<boundary_sink_impl>(w, wire<Digest>(w, joined, scale), Str{"out"});
            (void)w.checkpoint_component(enclosing);
        }
    };

    const DateTime test_end = MIN_ST + TimeDelta{1000};

    using Collected = std::vector<std::optional<Int>>;

    DateTime cycle_time(std::size_t cycle) { return MIN_ST + MIN_TD * static_cast<std::int64_t>(cycle); }

    /** One caller cycle: stage, step at the caller's time, read back. */
    void drive(DistributedChildHost &host, std::size_t cycle, Int mask, Collected &collected)
    {
        host.stage("in", Value{mask}.view());
        REQUIRE(host.step(cycle_time(cycle)));
        Value out = host.collect("out");
        collected.push_back(out.has_value() ? std::optional<Int>{out.view().checked_as<Int>()} : std::nullopt);
    }

    template <typename Graph = Worker> Collected run_uninterrupted(const std::vector<Int> &masks)
    {
        DistributedChildHost host{build_graph<Graph>(), test_end};
        host.start(MIN_ST);
        Collected collected;
        for (std::size_t cycle = 0; cycle < masks.size(); ++cycle) { drive(host, cycle, masks[cycle], collected); }
        host.stop();
        return collected;
    }

    /** Run ``split`` cycles, and leave the worker's image as the bytes a channel would carry. */
    template <typename Graph = Worker>
    std::string run_until(const std::vector<Int> &masks, std::size_t split, Collected &collected)
    {
        DistributedChildHost host{build_graph<Graph>(), test_end};
        host.start(MIN_ST);
        for (std::size_t cycle = 0; cycle < split; ++cycle) { drive(host, cycle, masks[cycle], collected); }
        std::string bytes;
        encode_graph_checkpoint(host.capture(), bytes, cycle_time(split));
        host.stop();
        return bytes;
    }

    /** Which images of a run lose what a union records in them. */
    enum class Unrecorded { None, First, All };

    /** Make ``image`` one that an earlier release took, whose ``union`` of
        dictionaries recorded nothing beside its output (hgraph#2572). */
    std::size_t forget_union_samples(GraphCheckpointImage &image)
    {
        std::size_t forgotten = 0;
        for (auto &node : image.nodes)
        {
            if (node.signature.find("union_tsd") != std::string::npos)
            {
                node.custom.payload = Value{};
                ++forgotten;
            }
            for (auto &child : node.custom.children) { forgotten += forget_union_samples(*child.graph); }
        }
        return forgotten;
    }

    /** Each generation restores the one before, so an image of a RESTORED graph
        has to be as good as an image of one that ran from nothing. */
    template <typename Graph = Worker>
    Collected run_with_every_break(const std::vector<Int> &masks, Unrecorded unrecorded = Unrecorded::None)
    {
        Collected   collected;
        std::string bytes = run_until<Graph>(masks, 1, collected);
        for (std::size_t cycle = 1; cycle < masks.size(); ++cycle)
        {
            auto image = decode_graph_checkpoint(bytes);
            if (unrecorded == Unrecorded::All || (unrecorded == Unrecorded::First && cycle == 1))
            {
                REQUIRE(forget_union_samples(image) != 0);
            }
            DistributedChildHost host{build_graph<Graph>(), test_end};
            host.start_restored(cycle_time(cycle), image);
            drive(host, cycle, masks[cycle], collected);
            bytes.clear();
            encode_graph_checkpoint(host.capture(), bytes, cycle_time(cycle + 1));
            host.stop();
        }
        return collected;
    }

    /** Changes for a ``MovingDictWorker``. */
    std::vector<std::vector<Int>> moving_dict_runs()
    {
        // From the right, one digit each for ``first``, ``second`` and ``other``;
        // the fourth selects (1: ``first``, 2: ``second``).
        std::vector<std::vector<Int>> runs{
            // The issue: x in all three, the move, then a tick of another key.
            {0x1055, 0x0500, 0x2000, 0x0600, 0x0060, 0x1000, 0x0700},
            // The re-pointed operand is not the latest any more.
            {0x1055, 0x0500, 0x2000, 0x0500, 0x0600, 0x0006, 0x0060, 0x0700},
        };
        for (std::uint32_t seed = 1; seed <= 6; ++seed)
        {
            std::minstd_rand random{seed};
            std::vector<Int> run{0x1655};
            while (run.size() < 16)
            {
                // At most two of the four change, so that a key often stands still.
                Int change = 0;
                for (int count = 0; count < 2; ++count)
                {
                    const auto digit = random() % 4;
                    change |= static_cast<Int>(digit == 3 ? 1 + random() % 2 : 4 + random() % 8) << (4 * digit);
                }
                run.push_back(change);
            }
            runs.push_back(std::move(run));
        }
        return runs;
    }

    /** Compare a run without a break with one that breaks once, at each cycle,
        and with one that breaks at every cycle. */
    template <typename Graph> void check_every_break(Unrecorded unrecorded)
    {
        const auto runs = moving_dict_runs();
        for (std::size_t index = 0; index < runs.size(); ++index)
        {
            const auto &changes  = runs[index];
            const auto  expected = run_uninterrupted<Graph>(changes);
            for (std::size_t split = 1; split < changes.size(); ++split)
            {
                CAPTURE(index, split);
                Collected collected;
                auto      image = decode_graph_checkpoint(run_until<Graph>(changes, split, collected));
                if (unrecorded != Unrecorded::None) { REQUIRE(forget_union_samples(image) != 0); }
                DistributedChildHost resumed{build_graph<Graph>(), test_end};
                resumed.start_restored(cycle_time(split), image);
                for (std::size_t cycle = split; cycle < changes.size(); ++cycle)
                {
                    drive(resumed, cycle, changes[cycle], collected);
                }
                resumed.stop();
                CHECK(collected == expected);
            }
            CAPTURE(index);
            CHECK(run_with_every_break<Graph>(changes, unrecorded) == expected);
        }
    }

    void register_types()
    {
        (void)TypeRegistry::instance().register_scalar<Int>("int");
        stdlib::register_standard_operators();
    }

    // Keys arrive, accumulate, leave and come back, so the image has to carry
    // membership, slot placement and per-key recordable state. Key 0 lives
    // through every cycle and keys 4 and 5 through most: a removed key's child
    // is destroyed, so a boundary that no accumulated key crosses would be
    // invisible to a worker that had simply lost everything.
    const std::vector<Int> churn{0b00001111, 0b00110011, 0b10110001, 0b00110101, 0b11110001, 0b00010101};
}  // namespace

TEST_CASE("worker graph checkpoint: a break at any cycle boundary is invisible", "[checkpoint][worker]")
{
    register_types();
    const auto expected = run_uninterrupted(churn);
    // Pinned so the comparison cannot pass on empty output: cycle 0 ticks keys
    // 0..3 with 1..4, and the key-weighted digest is 1 + 4 + 9 + 16, scaled by 2.
    REQUIRE(expected.size() == churn.size());
    REQUIRE(expected.front() == std::optional<Int>{60});

    for (std::size_t split = 1; split < churn.size(); ++split)
    {
        CAPTURE(split);
        Collected  collected;
        const auto bytes = run_until(churn, split, collected);
        const auto image = decode_graph_checkpoint(bytes);

        DistributedChildHost resumed{build_graph<Worker>(), test_end};
        resumed.start_restored(cycle_time(split), image);
        auto amnesiac = collected;
        for (std::size_t cycle = split; cycle < churn.size(); ++cycle) { drive(resumed, cycle, churn[cycle], collected); }
        resumed.stop();
        CHECK(collected == expected);

        // The control: a worker that starts from nothing at the same boundary
        // must be visibly wrong, or the comparison above proves nothing.
        DistributedChildHost fresh{build_graph<Worker>(), test_end};
        fresh.start(cycle_time(split));
        for (std::size_t cycle = split; cycle < churn.size(); ++cycle) { drive(fresh, cycle, churn[cycle], amnesiac); }
        fresh.stop();
        CHECK(amnesiac != expected);
    }
}

// These operators keep state about their last evaluation. A restored node must
// neither lose a change that a passive input made on either side of the break
// nor publish what it had published before.
TEMPLATE_TEST_CASE("worker graph checkpoint: a break is invisible to an operator with a passive input",
                   "[checkpoint][worker]", UnionOfPassive, RekeyOfPassive, AdjustPassive)
{
    register_types();
    using Graph = TwoDictWorker<TestType>;
    // The low four bits change the active dictionary, the next four the passive
    // one: both have keys, keys pass from one to the other, and cycles in which
    // only the passive one changes lie before, between and after the others.
    const std::vector<Int> changes{0x155, 0x260, 0x305, 0x470, 0x5D6, 0x640, 0x707, 0x8E0, 0x95D, 0xA06, 0xB50, 0xC04};
    const auto             expected = run_uninterrupted<Graph>(changes);
    REQUIRE(std::ranges::count_if(expected, [](const auto &value) { return value.has_value(); }) >= 5);
    for (std::size_t split = 1; split < changes.size(); ++split)
    {
        CAPTURE(split);
        Collected            collected;
        const auto           image = decode_graph_checkpoint(run_until<Graph>(changes, split, collected));
        DistributedChildHost resumed{build_graph<Graph>(), test_end};
        resumed.start_restored(cycle_time(split), image);
        for (std::size_t cycle = split; cycle < changes.size(); ++cycle) { drive(resumed, cycle, changes[cycle], collected); }
        resumed.stop();
        CHECK(collected == expected);
    }
}

// A union takes the operand that changed last, and an operand that was
// re-pointed changed then. A restored union must still know it (hgraph#2544).
TEMPLATE_TEST_CASE("worker graph checkpoint: a break is invisible to a union whose operand was re-pointed",
                   "[checkpoint][worker]", MovingLhs, MovingRhs, MovingBoth, MovingPassive, MovingBesidePassive,
                   MovingNested, UnionInSwitch)
{
    register_types();
    using Graph = MovingDictWorker<TestType>;
    check_every_break<Graph>(Unrecorded::None);
}

// An image from before the union recorded when an operand was re-pointed loads.
// The restored union cannot tell who supplied a shared key, so it leaves the
// output as it is until one of the two ticks (hgraph#2572). A passive operand
// that was re-pointed is absent here: no run of the union saw that move.
TEMPLATE_TEST_CASE("worker graph checkpoint: a union keeps its output when the image does not say who supplied it",
                   "[checkpoint][worker]", MovingLhs, MovingRhs, MovingBoth, MovingBesidePassive, MovingNested,
                   UnionInSwitch)
{
    register_types();
    using Graph = MovingDictWorker<TestType>;
    // What the first image did not say, the later ones must say is unknown.
    check_every_break<Graph>(Unrecorded::First);
    check_every_break<Graph>(Unrecorded::All);
}

TEST_CASE("worker graph checkpoint: a break at every cycle boundary is invisible", "[checkpoint][worker]")
{
    register_types();
    CHECK(run_with_every_break(churn) == run_uninterrupted(churn));
}

TEST_CASE("worker graph checkpoint: starting from an image ticks nothing", "[checkpoint][worker]")
{
    register_types();
    Collected  before;
    const auto image = decode_graph_checkpoint(run_until(churn, 3, before));

    DistributedChildHost resumed{build_graph<Worker>(), test_end};
    resumed.start_restored(cycle_time(3), image);
    // The sources hold their baselines and no bootstrap schedule survives, so
    // the graph wants nothing and a cycle with nothing staged produces nothing.
    CHECK(resumed.next_scheduled_time() == MAX_DT);
    REQUIRE(resumed.step(cycle_time(3)));
    CHECK_FALSE(resumed.collect("out").has_value());
    resumed.stop();
}

TEST_CASE("worker graph checkpoint: restored REF observations do not repeat the pre-cut event", "[checkpoint][worker][reference]") {
    register_types();
    std::string bytes;
    {
        DistributedChildHost host{build_graph<ReferenceObservationWorker>(), test_end};
        host.start(MIN_ST);
        host.stage("in", Value{Int{7}}.view());
        REQUIRE(host.step(cycle_time(0)));
        const auto first = host.collect("out");
        REQUIRE(first.has_value());
        CHECK(first.view().checked_as<Int>() == 1);
        encode_graph_checkpoint(host.capture(), bytes, cycle_time(1));
        host.stop();
    }
    DistributedChildHost resumed{build_graph<ReferenceObservationWorker>(), test_end};
    resumed.start_restored(cycle_time(1), decode_graph_checkpoint(bytes));
    CHECK(resumed.next_scheduled_time() == MAX_DT);
    std::size_t observed = 0;
    for (std::size_t index = 0; index < resumed.graph().node_count(); ++index) {
        const auto node = resumed.graph().node_at(index);
        if (!node.has_recordable_state()) { continue; }
        ++observed;
        const auto reference = node.input(cycle_time(1)).indexed_child_at(0);
        CHECK(reference.last_modified_time() == cycle_time(0));
        CHECK_FALSE(reference.modified());
    }
    CHECK(observed == 1);
    REQUIRE(resumed.step(cycle_time(1)));
    CHECK_FALSE(resumed.collect("out").has_value());
    resumed.stage("in", Value{Int{9}}.view());
    REQUIRE(resumed.step(cycle_time(2)));
    const auto next = resumed.collect("out");
    REQUIRE(next.has_value());
    CHECK(next.view().checked_as<Int>() == 2);
    resumed.stop();

    // A newly constructed graph still observes its first designation at
    // activation, including an initially invalid ordinary producer.
    DistributedChildHost fresh{build_graph<ReferenceObservationWorker>(), test_end};
    fresh.start(cycle_time(1));
    REQUIRE(fresh.step(cycle_time(1)));
    const auto initial = fresh.collect("out");
    REQUIRE(initial.has_value());
    CHECK(initial.view().checked_as<Int>() == 1);
    fresh.stop();
}

TEST_CASE("component checkpoint: restored REF consumers preserve a new start-boundary publication",
          "[checkpoint][component][reference]") {
    register_types();
    GlobalContext                      context;
    std::optional<ComponentCheckpoint> saved;
    configure_component_recovery(context.state().view(), {.component_id = "reference_observations",
                                                          .load         = [&] { return saved; },
                                                          .commit       = [&](const auto &image) { saved = image; }});
    CHECK_OUTPUT(eval_node_with_options<ImmediateReferenceComponent<7>>({.start_time = cycle_time(0), .end_time = cycle_time(1)},
                                                                        values<Int>(none)),
                 values<Int>(1));
    REQUIRE(saved);
    CHECK_OUTPUT(eval_node_with_options<ImmediateReferenceComponent<9>>({.start_time = cycle_time(1), .end_time = cycle_time(2)},
                                                                        values<Int>(none)),
                 values<Int>(2));
}

TEST_CASE("worker graph checkpoint: an image of another graph is refused and nothing starts",
          "[checkpoint][worker]")
{
    register_types();
    Collected  before;
    const auto image = decode_graph_checkpoint(run_until(churn, 2, before));

    // Same nodes, another boundary slot: only the contract signature differs.
    GraphExecutorBuilder eb;
    eb.graph_builder(build_graph<KeyedWorker<"other">>())
        .mode(GraphExecutorMode::ExternallyDriven).start_time(MIN_ST).end_time(test_end);
    GraphExecutorValue executor = eb.make_executor();
    auto               view     = executor.view();
    REQUIRE_THROWS_WITH(view.start_external_restored(cycle_time(2), image), ContainsSubstring("incompatible node"));
    CHECK_FALSE(view.graph().started());
}

TEST_CASE("worker graph checkpoint: REF sampling suppression follows the selected component", "[checkpoint][worker][reference]") {
    register_types();
    const auto  selection = GraphCheckpointSelection::owned_by("saved");
    std::string bytes;
    {
        DistributedChildHost host{build_graph<SelectedReferenceObservationWorker>(), test_end};
        host.start(MIN_ST);
        host.stage("saved_in", Value{Int{7}}.view());
        host.stage("fresh_in", Value{Int{8}}.view());
        REQUIRE(host.step(cycle_time(0)));
        CHECK(host.collect("saved_out").view().checked_as<Int>() == 1);
        CHECK(host.collect("fresh_out").view().checked_as<Int>() == 1);
        encode_graph_checkpoint(host.capture(selection), bytes, cycle_time(1));
        host.stop();
    }
    DistributedChildHost resumed{build_graph<SelectedReferenceObservationWorker>(), test_end};
    resumed.start_restored(cycle_time(1), decode_graph_checkpoint(bytes), selection);
    REQUIRE(resumed.step(cycle_time(1)));
    CHECK_FALSE(resumed.collect("saved_out").has_value());
    const auto fresh = resumed.collect("fresh_out");
    REQUIRE(fresh.has_value());
    CHECK(fresh.view().checked_as<Int>() == 1);
    resumed.stage("saved_in", Value{Int{9}}.view());
    REQUIRE(resumed.step(cycle_time(2)));
    const auto saved = resumed.collect("saved_out");
    REQUIRE(saved.has_value());
    CHECK(saved.view().checked_as<Int>() == 2);
    CHECK_FALSE(resumed.collect("fresh_out").has_value());
    resumed.stop();
}

TEST_CASE("worker graph checkpoint: restored state must precede the start", "[checkpoint][worker]")
{
    register_types();
    Collected  before;
    const auto image = decode_graph_checkpoint(run_until(churn, 3, before));

    // The last captured cycle ran at cycle_time(2); starting there again would
    // put restored timestamps inside the first evaluation.
    DistributedChildHost resumed{build_graph<Worker>(), test_end};
    REQUIRE_THROWS_WITH(resumed.start_restored(cycle_time(2), image), ContainsSubstring("exceeds the completed cut"));
    CHECK_FALSE(resumed.graph().started());
}

TEST_CASE("worker graph checkpoint: a graph wired outside a checkpoint scope is refused",
          "[checkpoint][worker]")
{
    register_types();
    DistributedChildHost host{build_graph<UnscopedWorker>(), test_end};
    host.start(MIN_ST);
    REQUIRE_THROWS_WITH(host.capture(), ContainsSubstring("has no checkpoint identity"));
    host.stop();
}

TEST_CASE("worker graph checkpoint: the verbs belong to the stepped mode, and capture to a started graph",
          "[checkpoint][worker]")
{
    register_types();
    {
        GraphExecutorBuilder eb;
        eb.graph_builder(build_graph<Worker>()).start_time(MIN_ST).end_time(test_end);
        GraphExecutorValue executor = eb.make_executor();
        CHECK_THROWS_AS(executor.view().capture_external(), std::logic_error);
        CHECK_THROWS_AS(executor.view().start_external_restored(MIN_ST, GraphCheckpointImage{}), std::logic_error);
    }
    GraphExecutorBuilder eb;
    eb.graph_builder(build_graph<Worker>())
        .mode(GraphExecutorMode::ExternallyDriven).start_time(MIN_ST).end_time(test_end);
    GraphExecutorValue executor = eb.make_executor();
    REQUIRE_THROWS_WITH(executor.view().capture_external(), ContainsSubstring("requires a started graph"));
}

TEST_CASE("worker graph checkpoint: work still due at the cut is refused, not captured unevaluated",
          "[checkpoint][worker]")
{
    register_types();
    // The constant schedules itself on start. Captured before its first step
    // it would be saved invalid, and a restored start discards bootstrap
    // schedules -- so it would stay invalid for good.
    DistributedChildHost host{build_graph<Worker>(), test_end};
    host.start(MIN_ST);
    REQUIRE(host.next_scheduled_time() == MIN_ST);
    REQUIRE_THROWS_WITH(host.capture(), ContainsSubstring("work is still due at the cut"));
    Collected collected;
    drive(host, 0, churn[0], collected);
    CHECK_NOTHROW(host.capture());
    host.stop();
}

TEST_CASE("worker graph checkpoint: a worker that sat out a quiet day is captured without a step",
          "[checkpoint][worker]")
{
    register_types();
    // A dmap_ owner steps its workers only when it evaluates. On a day with no
    // input a restored worker is never stepped, and its day still has to end
    // in an image as good as the one it started from.
    const std::size_t split = 3;
    Collected         collected;
    auto              bytes = run_until(churn, split, collected);
    {
        DistributedChildHost quiet{build_graph<Worker>(), test_end};
        quiet.start_restored(cycle_time(split), decode_graph_checkpoint(bytes));
        bytes.clear();
        encode_graph_checkpoint(quiet.capture(), bytes, cycle_time(split));
        quiet.stop();
    }
    // The quiet day took a slot on the clock, so the remaining cycles run one later.
    DistributedChildHost resumed{build_graph<Worker>(), test_end};
    resumed.start_restored(cycle_time(split + 1), decode_graph_checkpoint(bytes));
    for (std::size_t cycle = split; cycle < churn.size(); ++cycle)
    {
        resumed.stage("in", Value{churn[cycle]}.view());
        REQUIRE(resumed.step(cycle_time(cycle + 1)));
        Value out = resumed.collect("out");
        collected.push_back(out.has_value() ? std::optional<Int>{out.view().checked_as<Int>()} : std::nullopt);
    }
    resumed.stop();
    CHECK(collected == run_uninterrupted(churn));
}

TEST_CASE("worker graph checkpoint: a restored node's bootstrap alarm is discarded whole", "[checkpoint][worker]")
{
    register_types();
    std::string bytes;
    {
        DistributedChildHost host{build_graph<ArmedWorker>(), test_end};
        host.start(MIN_ST);
        host.stage("in", Value{Int{1}}.view());
        REQUIRE(host.step(cycle_time(0)));
        REQUIRE(host.collect("out").has_value());
        encode_graph_checkpoint(host.capture(), bytes, cycle_time(1));
        host.stop();
    }
    DistributedChildHost resumed{build_graph<ArmedWorker>(), test_end};
    resumed.start_restored(cycle_time(1), decode_graph_checkpoint(bytes));
    // A quiet first cycle leaves the start-time alarm unconsumed. Discarding
    // only the graph's slot left it in the node's scheduler state, to be
    // re-armed after the next evaluation -- in the past, which the graph
    // refuses.
    REQUIRE(resumed.step(cycle_time(1)));
    CHECK_FALSE(resumed.collect("out").has_value());
    resumed.stage("in", Value{Int{2}}.view());
    REQUIRE(resumed.step(cycle_time(2)));
    const Value out = resumed.collect("out");
    REQUIRE(out.has_value());
    CHECK(out.view().checked_as<Int>() == 2);
    resumed.stop();
}
