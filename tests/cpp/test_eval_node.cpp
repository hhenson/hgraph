// Tests for the eval_node harness: feed a node a per-cycle input sequence and
// read back its per-cycle outputs (wiring replay -> node -> record internally).

#include <hgraph/lib/std/operators/collection.h>
#include <hgraph/lib/std/operators/registration.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/static_node.h>

#include <catch2/catch_test_macros.hpp>

#include <cstdint>

#include <algorithm>
#include <concepts>
#include <initializer_list>
#include <map>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;  // `none`

    struct AddOne
    {
        static constexpr auto name = "add_one";
        static void           eval(In<"in", TS<Int>> in, Out<TS<Int>> out) { out.set(in.value() + 1); }
    };

    struct TimedAddOneGraph
    {
        static constexpr auto name = "timed_add_one_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> input)
        {
            return wire<AddOne>(w, input);
        }
    };

    struct ConstantSource
    {
        static constexpr auto name              = "eval_node_constant_source";
        static constexpr bool schedule_on_start = true;
        static void           eval(Out<TS<Int>> out) { out.set(Int{41}); }
    };

    struct ConfiguredSource
    {
        static constexpr auto name              = "eval_node_configured_source";
        static constexpr bool schedule_on_start = true;
        static void           eval(Scalar<"value", Int> value, Out<TS<Int>> out) { out.set(value.value()); }
    };

    // A stateful node: a running sum, to show state persists across cycles.
    struct RunningSum
    {
        static constexpr auto name = "running_sum";
        static void           eval(In<"in", TS<Int>> in, State<Int> total, Out<TS<Int>> out)
        {
            total.set(total.get() + in.value());
            out.set(total.get());
        }
    };

    struct NodeSelfProbe
    {
        static constexpr auto name = "node_self_probe";

        static void eval(NodeView node, In<"in", TS<Int>> in, Out<TS<Bool>> out)
        {
            out.set(node.valid() && node.started() && node.node_kind() == NodeKind::Compute &&
                    node.has_input() && node.has_output() && node.label() == name &&
                    in.value() > 0);
        }
    };

    struct NodeSelfSource
    {
        static constexpr auto name = "node_self_source";

        static void start(NodeView node)
        {
            node.graph().schedule_node(node.node_index(), MIN_ST);
        }

        static void eval(NodeView node, Out<TS<Int>> out)
        {
            if (node.started() && node.node_kind() == NodeKind::PullSource) { out.set(Int{42}); }
        }
    };

    // In + Scalar config: shifts each input by a fixed delta.
    struct Shift
    {
        static constexpr auto name = "eval_node_shift";
        static void           eval(In<"in", TS<Int>> in, Scalar<"delta", Int> delta, Out<TS<Int>> out)
        {
            out.set(in.value() + delta.value());
        }
    };

    struct DefaultShift
    {
        static constexpr auto name = "eval_node_default_shift";
        static auto           defaults() { return std::tuple{arg<"delta">(Int{5})}; }
        static void           eval(In<"in", TS<Int>> in, Scalar<"delta", Int> delta, Out<TS<Int>> out)
        {
            out.set(in.value() + delta.value());
        }
    };

    // Two time-series inputs: sums them (uses the persisted value when one input
    // does not tick on a given cycle).
    struct Sum
    {
        static constexpr auto name = "eval_node_sum";
        static void           eval(In<"lhs", TS<Int>> lhs, In<"rhs", TS<Int>> rhs, Out<TS<Int>> out)
        {
            out.set(lhs.value() + rhs.value());
        }
    };

    // Emits each input, then schedules one extra "echo" of value+100 a cycle later
    // — so it produces MORE output ticks than there are inputs.
    struct EchoOnce
    {
        static constexpr auto name = "echo_once";
        static void           eval(In<"in", TS<Int>> in, NodeScheduler sched, State<Int> echo, Out<TS<Int>> out)
        {
            if (in.modified())
            {
                out.set(in.value());
                echo.set(in.value() + 100);
                sched.schedule(MIN_TD);   // emit the echo on the next cycle
            }
            else
            {
                out.set(echo.get());      // the scheduled echo (no input this cycle)
            }
        }
    };

    // TS<Int> in -> TSS<Int> out: each ticked value is added to the set (the
    // per-cycle delta is therefore {added: {value}}). Exercises a TSS *output*.
    struct AccumulateSet
    {
        static constexpr auto name = "eval_accumulate_set";
        static void           eval(In<"in", TS<Int>> in, Out<TSS<Int>> out) { out.add(in.value()); }
    };

    // TSS<Int> in -> TS<Int> out: emits the cumulative set size. Exercises a TSS
    // *input* (the first, braced, parameter).
    struct SetSizeNode
    {
        static constexpr auto name = "eval_set_size";
        static void           eval(In<"s", TSS<Int>> s, Out<TS<Int>> out) { out.set(static_cast<Int>(s.size())); }
    };

    // TSS<Int> in -> TSS<Int> out: re-applies this cycle's delta (remove then add),
    // so the output delta mirrors the input. Exercises TSS on both ends.
    struct MirrorSet
    {
        static constexpr auto name = "eval_mirror_set";
        static void           eval(In<"s", TSS<Int>> s, Out<TSS<Int>> out)
        {
            for (Int r : s.removed()) { out.remove(r); }
            for (Int a : s.added()) { out.add(a); }
        }
    };

    struct MutateOwnSetOutput
    {
        static constexpr auto name = "eval_mutate_own_set_output";
        static void eval(In<"trigger", TS<Bool>>, Out<TSS<Int>> out)
        {
            REQUIRE(out.add(Int{1}));
            REQUIRE(out.add(Int{2}));
            REQUIRE(out.remove(Int{1}));
        }
    };

    struct AddThenEraseDict
    {
        static constexpr auto name = "eval_add_then_erase_dict";
        static void eval(In<"trigger", TS<Bool>>, Out<TSD<Str, TS<Int>>> out)
        {
            out.set(Str{"a"}, Int{1});
            REQUIRE(out.erase(Str{"a"}));
            REQUIRE_FALSE(out.contains(Str{"a"}));
            auto removed = out.removed_keys();
            REQUIRE(removed.begin() == removed.end());
        }
    };

    struct AddThenClearDict
    {
        static constexpr auto name = "eval_add_then_clear_dict";
        static void eval(In<"trigger", TS<Bool>>, Out<TSD<Str, TS<Int>>> out)
        {
            out.set(Str{"a"}, Int{1});
            out.clear();
            REQUIRE_FALSE(out.contains(Str{"a"}));
            auto removed = out.removed_keys();
            REQUIRE(removed.begin() == removed.end());
        }
    };

    struct CreateInvalidThenEraseDict
    {
        static constexpr auto name = "eval_create_invalid_then_erase_dict";
        static void eval(In<"erase", TS<Bool>> erase, Out<TSD<Str, TS<Int>>> out)
        {
            static_cast<void>(out.at(Str{"a"}));
            REQUIRE(out.contains(Str{"a"}));
            if (erase.value())
            {
                REQUIRE(out.erase(Str{"a"}));
                REQUIRE_FALSE(out.contains(Str{"a"}));
                auto removed = out.removed_keys();
                // TS-19: the key was present in the preceding cycle even though
                // its child never published a value.
                REQUIRE(removed.begin() != removed.end());
                REQUIRE((*removed.begin()).checked_as<Str>() == "a");
            }
        }
    };

    struct SetEraseRestoreDict
    {
        static constexpr auto name = "eval_set_erase_restore_dict";
        static void           eval(In<"command", TS<Int>> command, Out<TSD<Str, TS<Int>>> out)
        {
            if (command.value() == 1)
            {
                out.set(Str{"held"}, Int{10});
                return;
            }

            // A new key written, erased and restored in one evaluation.
            out.set(Str{"new"}, Int{1});
            REQUIRE(out.erase(Str{"new"}));
            out.set(Str{"new"}, Int{2});

            // A held key erased and restored twice in one evaluation.
            REQUIRE(out.erase(Str{"held"}));
            out.set(Str{"held"}, Int{11});
            REQUIRE(out.erase(Str{"held"}));
            out.set(Str{"held"}, Int{12});
        }
    };

    // Downstream consumer: reports what a wired input sees through the public
    // view surface, so the producer's publication is checked across the edge.
    struct ObserveDictDelta
    {
        static constexpr auto name = "eval_observe_dict_delta";
        static void           eval(In<"dict", TSD<Str, TS<Int>>> dict, Out<TS<Str>> out)
        {
            std::vector<Str> added;
            for (const ValueView key : dict.added_keys()) { added.push_back(key.checked_as<Str>()); }
            std::sort(added.begin(), added.end());

            std::vector<Str> removed;
            for (const ValueView key : dict.removed_keys()) { removed.push_back(key.checked_as<Str>()); }
            std::sort(removed.begin(), removed.end());

            std::map<Str, Int> modified;
            for (const auto &[key, child] : dict.modified_items())
            {
                modified.emplace(key.checked_as<Str>(), child.value());
            }

            const auto delta = dict.delta_value().as_bundle();
            // Named: GCC 14's -Wdangling-reference reads the chained
            // ``at(...).as_set()`` as a reference into a temporary.
            const auto removed_value = delta.at("removed");
            std::vector<Str> delta_removed;
            for (const ValueView key : removed_value.as_set())
            {
                delta_removed.push_back(key.checked_as<Str>());
            }
            std::sort(delta_removed.begin(), delta_removed.end());
            const auto modified_value = delta.at("modified");
            std::map<Str, Int> delta_modified;
            for (const auto entry : modified_value.as_map())
            {
                delta_modified.emplace(entry.first.checked_as<Str>(), entry.second.checked_as<Int>());
            }

            const auto join_keys = [](const std::vector<Str> &keys) {
                std::string text = "[";
                for (std::size_t index = 0; index < keys.size(); ++index)
                {
                    if (index != 0) { text += ","; }
                    text += keys[index];
                }
                text += "]";
                return text;
            };
            const auto join_items = [](const std::map<Str, Int> &items) {
                std::string text = "[";
                bool        first = true;
                for (const auto &[key, value] : items)
                {
                    if (!first) { text += ","; }
                    first = false;
                    text += key;
                    text += "=";
                    text += std::to_string(value);
                }
                text += "]";
                return text;
            };

            out.set("added=" + join_keys(added) + ";removed=" + join_keys(removed) + ";modified=" +
                    join_items(modified) + ";delta_removed=" + join_keys(delta_removed) + ";delta_modified=" +
                    join_items(delta_modified));
        }
    };

    struct SetEraseRestoreDictGraph
    {
        static constexpr auto name = "eval_set_erase_restore_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> command)
        {
            return wire<ObserveDictDelta>(w, wire<SetEraseRestoreDict>(w, command));
        }
    };

    struct CancelDictWrites
    {
        static constexpr auto name = "eval_cancel_dict_writes";
        static void           eval(In<"step", TS<Int>> step, Out<TSD<Str, TS<Int>>> out)
        {
            switch (step.value())
            {
            case 1:
                out.set(Str{"held"}, Int{10});
                return;
            case 2:
                out.set(Str{"tmp"}, Int{1});
                REQUIRE(out.erase(Str{"tmp"}));
                return;
            case 3:
                out.set(Str{"a"}, Int{1});
                out.set(Str{"b"}, Int{2});
                REQUIRE(out.erase(Str{"a"}));
                REQUIRE(out.erase(Str{"b"}));
                return;
            case 4:
                out.set(Str{"held"}, Int{20});
                out.set(Str{"tmp"}, Int{3});
                REQUIRE(out.erase(Str{"tmp"}));
                return;
            case 5:
                out.set(Str{"tmp"}, Int{4});
                REQUIRE(out.erase(Str{"tmp"}));
                out.set(Str{"tmp"}, Int{5});
                REQUIRE(out.erase(Str{"tmp"}));
                return;
            default:
                return;
            }
        }
    };

    struct DictWakeProbe
    {
        static constexpr auto name = "eval_dict_wake_probe";
        static void           eval(In<"dict", TSD<Str, TS<Int>>, InputValidity::Unchecked> dict,
                                   State<Int> wakes, Out<TS<Int>> out)
        {
            wakes.set(wakes.get() + 1);
            REQUIRE(dict.valid());
            REQUIRE(dict.modified());
            out.set(wakes.get());
        }
    };

    struct KeySetWakeProbe
    {
        static constexpr auto name = "eval_key_set_wake_probe";
        static void           eval(In<"dict", TSD<Str, TS<Int>>, InputActivity::Structural, InputValidity::Unchecked> dict,
                                   State<Int> wakes, Out<TS<Int>> out)
        {
            wakes.set(wakes.get() + 1);
            REQUIRE(dict.valid());
            REQUIRE(dict.data_view().key_set().modified(dict.evaluation_time()));
            out.set(wakes.get());
        }
    };

    struct ObserveCancelDictWakeGraph
    {
        static constexpr auto name = "eval_observe_cancel_dict_wake_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<DictWakeProbe>(w, wire<CancelDictWrites>(w, step));
        }
    };

    struct ObserveCancelKeySetWakeGraph
    {
        static constexpr auto name = "eval_observe_cancel_key_set_wake_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<KeySetWakeProbe>(w, wire<CancelDictWrites>(w, step));
        }
    };

    using Fill  = Bundle<"tests.eval_node::Fill", Field<"quantity", Int>>;
    using Fills = TSD<Int, TS<Fill>>;
    using FillEntries = std::initializer_list<std::pair<Int, Int>>;

    Value fill_map(FillEntries entries)
    {
        const auto key_type  = ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
        const auto fill_type = delta_value_binding<TS<Fill>>();
        MapBuilder fills{key_type, fill_type};
        for (const auto &[key, quantity] : entries)
        {
            BundleBuilder fill{fill_type};
            fill.set("quantity", Value{quantity});
            fills.set_item(Value{key}.view(), fill.build().view());
        }
        return fills.build();
    }

    Value fill_delta(FillEntries updates, std::initializer_list<Int> removals = {})
    {
        SetBuilder removed{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())};
        for (const auto key : removals) { removed.insert(key); }
        BundleBuilder delta{delta_value_binding<Fills>()};
        delta.set("removed", removed.build());
        delta.set("modified", fill_map(updates));
        return delta.build();
    }

    struct WholeThenDelta
    {
        static constexpr auto name = "eval_whole_then_delta";
        static void eval(In<"step", TS<Int>> step, Out<Fills> out)
        {
            const auto prior      = out.last_modified_time();
            const auto prior_keys = out.key_set().last_modified_time();
            switch (step.value())
            {
            case 1:
                apply_current_value(out.base(), fill_map({}).view());
                break;
            case 2:
                apply_current_value(out.base(), fill_map({{1, 10}}).view());
                apply_delta(out.base(), fill_delta({}, {1}).view());
                CHECK(out.valid());
                CHECK(out.empty());
                CHECK_FALSE(out.modified());
                CHECK_FALSE(out.base().delta_value().has_value());
                CHECK(out.last_modified_time() == prior);
                CHECK(out.key_set().last_modified_time() == prior_keys);
                break;
            case 3:
                apply_current_value(out.base(), fill_map({{1, 10}}).view());
                break;
            case 4:
                apply_current_value(out.base(), fill_map({}).view());
                apply_delta(out.base(), fill_delta({{1, 11}}).view());
                CHECK(out.modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                break;
            case 5:
                apply_current_value(out.base(), fill_map({{1, 12}, {2, 20}}).view());
                apply_delta(out.base(), fill_delta({}, {2}).view());
                break;
            case 6:
                apply_current_value(out.base(), fill_map({}).view());
                apply_delta(out.base(), fill_delta({{2, 21}}).view());
                break;
            }
        }
    };

    template <typename S> struct CountWakes
    {
        static constexpr auto name = "eval_count_wakes";
        static void eval(In<"input", S, InputValidity::Unchecked> input, State<Int> wakes, Out<TS<Int>> out)
        {
            CHECK(input.modified());
            wakes.set(wakes.get() + 1);
            out.set(wakes.get());
        }
    };

    template <typename S> struct ObserveWholeThenDelta
    {
        static constexpr auto name = "eval_observe_whole_then_delta";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step)
        {
            const auto dict = wire<WholeThenDelta>(w, step);
            if constexpr (std::same_as<S, Fills>) { return wire<CountWakes<S>>(w, dict); }
            else { return wire<CountWakes<S>>(w, wire<stdlib::keys_>(w, dict).as<TSS<Int>>()); }
        }
    };

    template <typename ValueSchema> Value make_entry_value(Int v)
    {
        if constexpr (std::same_as<ValueSchema, TS<Int>>) { return Value{v}; }
        else
        {
            BundleBuilder fill{delta_value_binding<ValueSchema>()};
            fill.set("quantity", Value{v});
            return fill.build();
        }
    }

    template <typename ValueSchema> void set_entry(Out<TSD<Int, ValueSchema>> &out, Int key, Int value)
    {
        if constexpr (std::same_as<ValueSchema, TS<Int>>) { out.set(key, value); }
        else
        {
            const auto now = out.evaluation_time();
            out.base().as_dict().begin_mutation(now).set(Value{key}.view(), make_entry_value<ValueSchema>(value).view());
        }
    }

    template <typename ValueSchema> struct InvalidateDictSeq
    {
        using Dict = TSD<Int, ValueSchema>;
        static constexpr auto name = "eval_invalidate_dict_seq";
        static void           eval(In<"step", TS<Int>> step, Out<Dict> out)
        {
            const auto now        = out.evaluation_time();
            const auto prior_keys = out.key_set().last_modified_time();
            switch (step.value())
            {
            case 1:
                // Starting unset, add key 8 then invalidate in the same evaluation.
                set_entry(out, Int{8}, Int{80});
                CHECK(out.valid());
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.valid());
                CHECK_FALSE(out.modified());
                CHECK_FALSE(out.base().delta_value().has_value());
                CHECK_FALSE(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK_FALSE(out.base().data_view().tracking().cleared_at(now));
                CHECK_FALSE(out.key_set().data_view().tracking().cleared_at(now));
                return;
            case 2:
                set_entry(out, Int{1}, Int{10});
                return;
            case 3:
                // Invalidate and republish key 1 with a different value.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                set_entry(out, Int{1}, Int{20});
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                return;
            case 4:
                // Genuine transition from valid to invalid.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.valid());
                CHECK(out.base().data_view().tracking().cleared_at(now));
                CHECK(out.key_set().data_view().tracking().cleared_at(now));
                return;
            case 5:
                // Starting invalid again, add key 8 then invalidate in the same evaluation.
                set_entry(out, Int{8}, Int{81});
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.valid());
                CHECK_FALSE(out.modified());
                CHECK_FALSE(out.base().delta_value().has_value());
                CHECK_FALSE(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK_FALSE(out.base().data_view().tracking().cleared_at(now));
                CHECK_FALSE(out.key_set().data_view().tracking().cleared_at(now));
                return;
            case 6:
                set_entry(out, Int{2}, Int{30});
                return;
            case 7:
                // Invalidate and republish a different key: key set must wake.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                set_entry(out, Int{3}, Int{40});
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().modified());
                return;
            case 8:
                REQUIRE(out.erase(Int{3}));
                return;
            case 9:
                // Genuine transition from valid empty dict to invalid.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.valid());
                CHECK(out.base().data_view().tracking().cleared_at(now));
                CHECK(out.key_set().data_view().tracking().cleared_at(now));
                return;
            case 10:
                // Starting invalid, touch then invalidate in the same evaluation.
                out.base().as_dict().begin_mutation(now).touch();
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.valid());
                CHECK_FALSE(out.modified());
                CHECK_FALSE(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK_FALSE(out.base().data_view().tracking().cleared_at(now));
                CHECK_FALSE(out.key_set().data_view().tracking().cleared_at(now));
                return;
            case 11:
                set_entry(out, Int{4}, Int{50});
                return;
            case 12:
                // Invalidate, republish key 4, plus add+erase transient key 9.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                set_entry(out, Int{4}, Int{60});
                set_entry(out, Int{9}, Int{90});
                REQUIRE(out.erase(Int{9}));
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                return;
            default:
                return;
            }
        }
    };

    template <typename S> struct InvalidateWakeProbe
    {
        static constexpr auto name = "eval_invalidate_wake_probe";
        static void           eval(In<"input", S, InputValidity::Unchecked> input, State<Int> wakes, Out<TS<Str>> out)
        {
            wakes.set(wakes.get() + 1);
            if (input.valid())
            {
                CHECK(input.modified());
                out.set(Str{"v" + std::to_string(wakes.get())});
            }
            else
            {
                CHECK_FALSE(input.modified());
                CHECK(input.data_view().base().tracking().cleared_at(input.evaluation_time()));
                out.set(Str{"i" + std::to_string(wakes.get())});
            }
        }
    };

    template <typename ValueSchema, typename Observed> struct ObserveInvalidateDictGraph
    {
        using Dict = TSD<Int, ValueSchema>;
        static constexpr auto name = "eval_observe_invalidate_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            const auto dict = wire<InvalidateDictSeq<ValueSchema>>(w, step);
            if constexpr (std::same_as<Observed, Dict>) { return wire<InvalidateWakeProbe<Observed>>(w, dict); }
            else { return wire<InvalidateWakeProbe<Observed>>(w, wire<stdlib::keys_>(w, dict).template as<TSS<Int>>()); }
        }
    };

    using NestedIntDict = TSD<Int, TSD<Int, TS<Int>>>;

    struct EmptyTouchDictSeq
    {
        using Dict = TSD<Int, TS<Int>>;
        static constexpr auto name = "eval_empty_touch_dict_seq";
        static void           eval(In<"step", TS<Int>> step, Out<Dict> out)
        {
            const auto now        = out.evaluation_time();
            const auto prior_keys = out.key_set().last_modified_time();
            switch (step.value())
            {
            case 1:
                // Initial empty validation must wake both dictionary and key set.
                out.base().as_dict().begin_mutation(now).touch();
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK(out.key_set().modified());
                return;
            case 2:
                // Valid empty -> invalidate -> republish {}: dict wakes, key set stays quiet.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                out.base().as_dict().begin_mutation(now).touch();
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                return;
            case 3:
                out.set(Int{1}, Int{10});
                return;
            case 4:
                // Valid {1} -> invalidate -> touch -> restore key 1: dict wakes, key set stays quiet.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                out.base().as_dict().begin_mutation(now).touch();
                out.set(Int{1}, Int{20});
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                return;
            case 5:
                // Valid {1} -> invalidate -> touch (now {}): membership changed, both wake.
                static_cast<void>(out.base().begin_mutation(now).invalidate());
                out.base().as_dict().begin_mutation(now).touch();
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().modified());
                return;
            default:
                return;
            }
        }
    };

    template <typename Observed> struct ObserveEmptyTouchDictGraph
    {
        using Dict = TSD<Int, TS<Int>>;
        static constexpr auto name = "eval_observe_empty_touch_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            const auto dict = wire<EmptyTouchDictSeq>(w, step);
            if constexpr (std::same_as<Observed, Dict>) { return wire<InvalidateWakeProbe<Observed>>(w, dict); }
            else { return wire<InvalidateWakeProbe<Observed>>(w, wire<stdlib::keys_>(w, dict).template as<TSS<Int>>()); }
        }
    };

    struct GenericMarkThenInvalidateSeq
    {
        using Dict = TSD<Int, TS<Int>>;
        static constexpr auto name = "eval_generic_mark_then_invalidate_seq";
        static void           eval(In<"step", TS<Int>> step, Out<Dict> out)
        {
            const auto now        = out.evaluation_time();
            const auto prior_keys = out.key_set().last_modified_time();
            switch (step.value())
            {
            case 1:
            {
                auto m = out.base().begin_mutation(now);
                m.mark_modified();
                static_cast<void>(m.invalidate());
                CHECK_FALSE(out.valid());
                CHECK_FALSE(out.modified());
                CHECK_FALSE(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK_FALSE(out.base().data_view().tracking().cleared_at(now));
                CHECK_FALSE(out.key_set().data_view().tracking().cleared_at(now));
                return;
            }
            case 2:
            {
                auto m = out.base().begin_mutation(now);
                m.mark_empty_delta();
                static_cast<void>(m.invalidate());
                CHECK_FALSE(out.valid());
                CHECK_FALSE(out.modified());
                CHECK_FALSE(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK_FALSE(out.base().data_view().tracking().cleared_at(now));
                CHECK_FALSE(out.key_set().data_view().tracking().cleared_at(now));
                return;
            }
            case 3:
            {
                // Absent-key erase opens the delta window before mark_modified().
                CHECK_FALSE(out.erase(Int{99}));
                auto m = out.base().begin_mutation(now);
                m.mark_modified();
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK(out.key_set().modified());
                return;
            }
            case 4:
            {
                auto m = out.base().begin_mutation(now);
                m.mark_modified();
                static_cast<void>(m.invalidate());
                CHECK_FALSE(out.valid());
                CHECK(out.base().data_view().tracking().cleared_at(now));
                CHECK(out.key_set().data_view().tracking().cleared_at(now));
                return;
            }
            case 5:
            {
                // Absent-key erase opens the delta window before mark_empty_delta().
                CHECK_FALSE(out.erase(Int{99}));
                auto m = out.base().begin_mutation(now);
                m.mark_empty_delta();
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK(out.key_set().modified());
                return;
            }
            case 6:
            {
                // Valid empty -> invalidate -> mark_modified(): matches touch().
                auto m = out.base().begin_mutation(now);
                static_cast<void>(m.invalidate());
                m.mark_modified();
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                return;
            }
            case 7:
            {
                // Valid empty -> invalidate -> mark_empty_delta(): matches touch().
                auto m = out.base().begin_mutation(now);
                static_cast<void>(m.invalidate());
                m.mark_empty_delta();
                CHECK(out.valid());
                CHECK(out.modified());
                CHECK(out.key_set().valid());
                CHECK_FALSE(out.key_set().modified());
                CHECK(out.key_set().last_modified_time() == prior_keys);
                return;
            }
            default:
                return;
            }
        }
    };

    template <typename Observed> struct ObserveGenericMarkDictGraph
    {
        using Dict = TSD<Int, TS<Int>>;
        static constexpr auto name = "eval_observe_generic_mark_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            const auto dict = wire<GenericMarkThenInvalidateSeq>(w, step);
            if constexpr (std::same_as<Observed, Dict>) { return wire<InvalidateWakeProbe<Observed>>(w, dict); }
            else { return wire<InvalidateWakeProbe<Observed>>(w, wire<stdlib::keys_>(w, dict).template as<TSS<Int>>()); }
        }
    };

    struct CancelUnsetNestedDictChildSeq
    {
        static constexpr auto name = "eval_cancel_unset_nested_dict_child_seq";
        static void           eval(In<"step", TS<Int>> step, Out<NestedIntDict> out)
        {
            const auto now = out.evaluation_time();
            switch (step.value())
            {
            case 1:
                // Create key 5 with an unset inner TSD, plus key 6 for sibling writes.
                static_cast<void>(out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view()));
                out[Int{6}][Int{1}].set(Int{10});
                return;
            case 2:
            {
                // Write into the previously unset inner TSD and cancel it without sibling edits.
                out[Int{5}][Int{8}].set(Int{80});
                auto inner = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                static_cast<void>(inner.begin_mutation(now).invalidate());
                CHECK_FALSE(inner.has_current_value());
                const auto outer = out.base().as_dict().data_view();
                const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                CHECK_FALSE(outer.slot_added(slot5));
                CHECK_FALSE(outer.slot_modified(slot5));
                CHECK_FALSE(outer.slot_removed(slot5));
                CHECK_FALSE(out.modified());
                return;
            }
            case 3:
            {
                // Write and cancel key 5 alongside a surviving sibling edit on key 6.
                out[Int{5}][Int{8}].set(Int{81});
                out[Int{6}][Int{1}].set(Int{20});
                auto inner = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                static_cast<void>(inner.begin_mutation(now).invalidate());
                CHECK_FALSE(inner.has_current_value());
                const auto outer = out.base().as_dict().data_view();
                const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                CHECK_FALSE(outer.slot_added(slot5));
                CHECK_FALSE(outer.slot_modified(slot5));
                CHECK_FALSE(outer.slot_removed(slot5));
                CHECK(out.modified());
                return;
            }
            case 4:
                out[Int{5}][Int{9}].set(Int{90});
                return;
            default:
                return;
            }
        }
    };

    struct UnsetNestedDictWakeProbe
    {
        static constexpr auto name = "eval_unset_nested_dict_wake_probe";
        static void           eval(In<"input", NestedIntDict, InputValidity::Unchecked> input,
                                   State<Int> wakes, Out<TS<Str>> out)
        {
            wakes.set(wakes.get() + 1);
            CHECK(input.valid());
            CHECK(input.modified());
            const auto dict  = input.data_view();
            const auto slot5 = dict.find_slot(Value{Int{5}}.view());
            const auto slot6 = dict.find_slot(Value{Int{6}}.view());
            if (wakes.get() == 2)
            {
                CHECK_FALSE(dict.slot_added(slot5));
                CHECK_FALSE(dict.slot_modified(slot5));
                CHECK_FALSE(dict.at_slot(slot5).has_current_value());
                CHECK(dict.slot_modified(slot6));
            }
            else if (wakes.get() == 3)
            {
                CHECK(dict.at_slot(slot5).has_current_value());
            }
            out.set(Str{"v" + std::to_string(wakes.get())});
        }
    };

    struct ObserveCancelUnsetNestedDictGraph
    {
        static constexpr auto name = "eval_observe_cancel_unset_nested_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<UnsetNestedDictWakeProbe>(w, wire<CancelUnsetNestedDictChildSeq>(w, step));
        }
    };

    using DictInBundle = TSB<"tests.eval_node::DictInBundle",
                             Field<"d", TSD<Int, TS<Int>>>,
                             Field<"x", TS<Int>>,
                             Field<"keep", TS<Int>>>;

    struct CancelDictChildInBundleSeq
    {
        static constexpr auto name = "eval_cancel_dict_child_in_bundle_seq";
        static void           eval(In<"step", TS<Int>> step, Out<DictInBundle> out)
        {
            const auto now = out.evaluation_time();
            switch (step.value())
            {
            case 1:
                out.field<"x">().set(Int{1});
                out.field<"keep">().set(Int{10});
                return;
            case 2:
                out.field<"d">().set(Int{8}, Int{80});
                static_cast<void>(out.field<"d">().base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.field<"d">().valid());
                CHECK_FALSE(out.modified());
                return;
            case 3:
                out.field<"d">().set(Int{8}, Int{81});
                out.field<"x">().set(Int{2});
                static_cast<void>(out.field<"d">().base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.field<"d">().valid());
                CHECK(out.modified());
                return;
            case 4:
                // Genuine sibling clear alongside a cancelled dict child, with "keep" still valid.
                out.field<"d">().set(Int{8}, Int{82});
                static_cast<void>(out.field<"x">().begin_mutation(now).invalidate());
                static_cast<void>(out.field<"d">().base().begin_mutation(now).invalidate());
                CHECK_FALSE(out.field<"d">().valid());
                CHECK_FALSE(out.field<"x">().valid());
                CHECK(out.field<"keep">().valid());
                CHECK(out.modified());
                return;
            default:
                return;
            }
        }
    };

    struct DictInBundleWakeProbe
    {
        static constexpr auto name = "eval_dict_in_bundle_wake_probe";
        static void           eval(In<"input", DictInBundle, InputValidity::Unchecked> input,
                                   State<Int> wakes, Out<TS<Str>> out)
        {
            wakes.set(wakes.get() + 1);
            CHECK(input.valid());
            CHECK(input.modified());
            CHECK_FALSE(input.field<"d">().valid());
            out.set(Str{"v" + std::to_string(wakes.get())});
        }
    };

    struct ObserveCancelDictChildInBundleGraph
    {
        static constexpr auto name = "eval_observe_cancel_dict_child_in_bundle_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<DictInBundleWakeProbe>(w, wire<CancelDictChildInBundleSeq>(w, step));
        }
    };

    using DictOfBundles = TSD<Int, DictInBundle>;

    struct CancelBundleInDictSeq
    {
        static constexpr auto name = "eval_cancel_bundle_in_dict_seq";
        static void           eval(In<"step", TS<Int>> step, Out<DictOfBundles> out)
        {
            const auto now = out.evaluation_time();
            switch (step.value())
            {
            case 1:
                static_cast<void>(out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view()));
                return;
            case 2:
            {
                auto slot_view = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                auto fields    = slot_view.as_bundle();
                auto d_field   = fields.at(0);
                auto dict_mut  = d_field.as_dict().begin_mutation(now);
                dict_mut.set(Value{Int{8}}.view(), Value{Int{80}}.view());
                static_cast<void>(d_field.begin_mutation(now).invalidate());
                CHECK_FALSE(slot_view.has_current_value());
                const auto outer = out.base().as_dict().data_view();
                const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                CHECK_FALSE(outer.slot_added(slot5));
                CHECK_FALSE(outer.slot_modified(slot5));
                CHECK_FALSE(outer.slot_removed(slot5));
                CHECK_FALSE(out.modified());
                return;
            }
            case 3:
            {
                auto slot_view = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                auto fields    = slot_view.as_bundle();
                static_cast<void>(fields.at(1).begin_mutation(now).copy_value_from(Value{Int{7}}.view()));
                const auto outer = out.base().as_dict().data_view();
                const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                CHECK(outer.slot_added(slot5));
                CHECK(outer.slot_modified(slot5));
                CHECK(out.modified());
                return;
            }
            default:
                return;
            }
        }
    };

    struct BundleInDictWakeProbe
    {
        static constexpr auto name = "eval_bundle_in_dict_wake_probe";
        static void           eval(In<"input", DictOfBundles, InputValidity::Unchecked> input,
                                   State<Int> wakes, Out<TS<Str>> out)
        {
            wakes.set(wakes.get() + 1);
            CHECK(input.valid());
            CHECK(input.modified());
            const auto dict  = input.data_view();
            const auto slot5 = dict.find_slot(Value{Int{5}}.view());
            if (wakes.get() == 1)
            {
                CHECK_FALSE(dict.at_slot(slot5).has_current_value());
            }
            else if (wakes.get() == 2)
            {
                CHECK(dict.slot_added(slot5));
                CHECK(dict.slot_modified(slot5));
                CHECK(dict.at_slot(slot5).has_current_value());
            }
            out.set(Str{"v" + std::to_string(wakes.get())});
        }
    };

    struct ObserveCancelBundleInDictGraph
    {
        static constexpr auto name = "eval_observe_cancel_bundle_in_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<BundleInDictWakeProbe>(w, wire<CancelBundleInDictSeq>(w, step));
        }
    };

    using DynamicListOfDicts = TSL<TSD<Int, TS<Int>>>;
    using DictOfDynamicLists = TSD<Int, DynamicListOfDicts>;

    struct CancelDynamicListInDictSeq
    {
        static constexpr auto name = "eval_cancel_dynamic_list_in_dict_seq";
        static void           eval(In<"step", TS<Int>> step, Out<DictOfDynamicLists> out)
        {
            const auto now = out.evaluation_time();
            switch (step.value())
            {
            case 1:
            {
                auto slot_view = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                auto list_view = slot_view.as_list();
                list_view.resize(2, now);
                return;
            }
            case 2:
            {
                auto slot_view = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                auto list_view = slot_view.as_list();
                auto elem0     = list_view.at(0);
                elem0.as_dict().begin_mutation(now).set(Value{Int{8}}.view(), Value{Int{80}}.view());
                static_cast<void>(elem0.begin_mutation(now).invalidate());
                CHECK_FALSE(elem0.has_current_value());
                CHECK_FALSE(slot_view.has_current_value());
                const auto outer = out.base().as_dict().data_view();
                const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                CHECK_FALSE(outer.slot_added(slot5));
                CHECK_FALSE(outer.slot_modified(slot5));
                CHECK_FALSE(outer.slot_removed(slot5));
                CHECK_FALSE(out.modified());
                return;
            }
            case 3:
            {
                auto slot_view = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                auto list_view = slot_view.as_list();
                auto elem1     = list_view.at(1);
                elem1.as_dict().begin_mutation(now).set(Value{Int{9}}.view(), Value{Int{90}}.view());
                const auto outer = out.base().as_dict().data_view();
                const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                CHECK(outer.slot_added(slot5));
                CHECK(outer.slot_modified(slot5));
                CHECK(out.modified());
                return;
            }
            case 4:
            {
                // Cancelling position 0 alongside a surviving sibling edit in position 1 must wake.
                auto slot_view = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                auto list_view = slot_view.as_list();
                auto elem0     = list_view.at(0);
                auto elem1     = list_view.at(1);
                elem0.as_dict().begin_mutation(now).set(Value{Int{8}}.view(), Value{Int{81}}.view());
                elem1.as_dict().begin_mutation(now).set(Value{Int{9}}.view(), Value{Int{91}}.view());
                static_cast<void>(elem0.begin_mutation(now).invalidate());
                CHECK_FALSE(elem0.has_current_value());
                CHECK(elem1.has_current_value());
                CHECK(out.modified());
                return;
            }
            case 5:
            {
                // Cancelling position 0 alongside a list resize must preserve the size change
                // while leaving a vacant list unpublished in the outer dictionary.
                auto slot_view = out.base().as_dict().begin_mutation(now).at(Value{Int{5}}.view());
                auto list_view = slot_view.as_list();
                list_view.resize(3, now);
                auto elem0 = list_view.at(0);
                elem0.as_dict().begin_mutation(now).set(Value{Int{8}}.view(), Value{Int{82}}.view());
                static_cast<void>(elem0.begin_mutation(now).invalidate());
                CHECK_FALSE(elem0.has_current_value());
                CHECK(list_view.size() == 3);
                CHECK(out.modified());
                if (!slot_view.has_current_value())
                {
                    const auto outer = out.base().as_dict().data_view();
                    const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                    CHECK_FALSE(outer.slot_added(slot5));
                    CHECK(outer.slot_modified(slot5));
                    CHECK_FALSE(outer.slot_removed(slot5));
                    CHECK_FALSE(outer.key_set().modified(now));
                }
                return;
            }
            case 6:
            {
                // Cancelling position 0 after TSLOutputView::resize() has already
                // stamped both the vacant list and the enclosing dictionary.
                auto slot_out = out.base().as_dict().at(Value{Int{5}}.view());
                slot_out.as_list().resize(3);
                const auto &slot_view = slot_out.data_view();
                auto        list_view = slot_view.as_list();
                auto        elem0     = list_view.at(0);
                elem0.as_dict().begin_mutation(now).set(Value{Int{8}}.view(), Value{Int{83}}.view());
                static_cast<void>(elem0.begin_mutation(now).invalidate());
                CHECK_FALSE(elem0.has_current_value());
                CHECK_FALSE(slot_view.has_current_value());
                CHECK(list_view.size() == 3);
                CHECK(out.modified());
                const auto outer = out.base().as_dict().data_view();
                const auto slot5 = outer.find_slot(Value{Int{5}}.view());
                CHECK_FALSE(outer.slot_added(slot5));
                CHECK(outer.slot_modified(slot5));
                CHECK_FALSE(outer.slot_removed(slot5));
                CHECK_FALSE(outer.key_set().modified(now));
                return;
            }
            default:
                return;
            }
        }
    };

    template <bool VacantResizeFirst = false> struct DynamicListInDictWakeProbe
    {
        static constexpr auto name = "eval_dynamic_list_in_dict_wake_probe";
        static void           eval(In<"input", DictOfDynamicLists, InputValidity::Unchecked> input,
                                   State<Int> wakes, Out<TS<Str>> out)
        {
            wakes.set(wakes.get() + 1);
            CHECK(input.valid());
            CHECK(input.modified());
            const auto dict  = input.data_view();
            const auto slot5 = dict.find_slot(Value{Int{5}}.view());
            if constexpr (VacantResizeFirst)
            {
                auto slot_view = dict.at_slot(slot5);
                if (wakes.get() == 1)
                {
                    CHECK_FALSE(slot_view.has_current_value());
                    CHECK(slot_view.as_list().size() == 2);
                    CHECK_FALSE(dict.slot_added(slot5));
                    CHECK_FALSE(dict.slot_modified(slot5));
                    CHECK_FALSE(dict.slot_removed(slot5));
                    CHECK(dict.key_set().modified(input.evaluation_time()));
                }
                else if (wakes.get() == 2)
                {
                    CHECK_FALSE(slot_view.has_current_value());
                    CHECK(slot_view.as_list().size() == 3);
                    CHECK_FALSE(dict.slot_added(slot5));
                    CHECK(dict.slot_modified(slot5));
                    CHECK_FALSE(dict.slot_removed(slot5));
                    CHECK_FALSE(dict.key_set().modified(input.evaluation_time()));
                }
                else if (wakes.get() == 3)
                {
                    CHECK(slot_view.has_current_value());
                    CHECK(slot_view.as_list().size() == 3);
                    CHECK(dict.slot_added(slot5));
                    CHECK(dict.slot_modified(slot5));
                    CHECK_FALSE(dict.slot_removed(slot5));
                    CHECK_FALSE(dict.key_set().modified(input.evaluation_time()));
                }
            }
            else
            {
                if (wakes.get() == 1)
                {
                    CHECK_FALSE(dict.at_slot(slot5).has_current_value());
                }
                else if (wakes.get() == 2)
                {
                    CHECK(dict.slot_added(slot5));
                    CHECK(dict.slot_modified(slot5));
                    CHECK_FALSE(dict.slot_removed(slot5));
                    CHECK(dict.at_slot(slot5).has_current_value());
                }
                else if (wakes.get() == 4)
                {
                    auto slot_view = dict.at_slot(slot5);
                    CHECK(slot_view.as_list().size() == 3);
                    CHECK(slot_view.has_current_value());
                    CHECK_FALSE(dict.slot_added(slot5));
                    CHECK(dict.slot_modified(slot5));
                    CHECK_FALSE(dict.slot_removed(slot5));
                    CHECK_FALSE(dict.key_set().modified(input.evaluation_time()));
                }
            }
            out.set(Str{"v" + std::to_string(wakes.get())});
        }
    };

    template <typename Observed, bool VacantResizeFirst = false> struct ObserveCancelDynamicListInDictGraph
    {
        static constexpr auto name = "eval_observe_cancel_dynamic_list_in_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            const auto dict = wire<CancelDynamicListInDictSeq>(w, step);
            if constexpr (std::same_as<Observed, DictOfDynamicLists>)
            {
                return wire<DynamicListInDictWakeProbe<VacantResizeFirst>>(w, dict);
            }
            else
            {
                return wire<InvalidateWakeProbe<Observed>>(w, wire<stdlib::keys_>(w, dict).template as<TSS<Int>>());
            }
        }
    };

    struct CancelNestedDictWrites
    {
        static constexpr auto name = "eval_cancel_nested_dict_writes";
        static void           eval(In<"step", TS<Int>> step, Out<NestedIntDict> out)
        {
            switch (step.value())
            {
            case 1:
                out[Int{5}][Int{1}].set(Int{3});
                return;
            case 2:
                out[Int{5}][Int{8}].set(Int{2});
                REQUIRE(out[Int{5}].erase(Int{8}));
                return;
            case 3:
                out[Int{9}][Int{1}].set(Int{10});
                REQUIRE(out.erase(Int{9}));
                return;
            case 4:
                out[Int{5}][Int{1}].set(Int{3});
                out[Int{5}][Int{8}].set(Int{2});
                REQUIRE(out[Int{5}].erase(Int{8}));
                return;
            default:
                return;
            }
        }
    };

    struct NestedDictWakeProbe
    {
        static constexpr auto name = "eval_nested_dict_wake_probe";
        static void           eval(In<"dict", NestedIntDict, InputValidity::Unchecked> dict,
                                   State<Int> wakes, Out<TS<Int>> out)
        {
            wakes.set(wakes.get() + 1);
            REQUIRE(dict.valid());
            REQUIRE(dict.modified());
            out.set(wakes.get());
        }
    };

    struct ObserveCancelNestedDictWakeGraph
    {
        static constexpr auto name = "eval_observe_cancel_nested_dict_wake_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<NestedDictWakeProbe>(w, wire<CancelNestedDictWrites>(w, step));
        }
    };

    using DictCarrierBundle = TSB<"DictCarrierBundle",
                                  Field<"book", TSD<Str, TS<Int>>>,
                                  Field<"count", TS<Int>>>;

    struct CancelBundleDictWrites
    {
        static constexpr auto name = "eval_cancel_bundle_dict_writes";
        static void           eval(In<"step", TS<Int>> step, Out<DictCarrierBundle> out)
        {
            switch (step.value())
            {
            case 1:
                out.field<"book">().set(Str{"held"}, Int{10});
                out.field<"count">().set(Int{1});
                return;
            case 2:
                out.field<"book">().set(Str{"tmp"}, Int{1});
                REQUIRE(out.field<"book">().erase(Str{"tmp"}));
                return;
            case 3:
                out.field<"book">().set(Str{"tmp"}, Int{2});
                REQUIRE(out.field<"book">().erase(Str{"tmp"}));
                out.field<"count">().set(Int{2});
                return;
            default:
                return;
            }
        }
    };

    struct BundleDictWakeProbe
    {
        static constexpr auto name = "eval_bundle_dict_wake_probe";
        static void           eval(In<"bundle", DictCarrierBundle, InputValidity::Unchecked> bundle,
                                   Out<TS<Str>> out)
        {
            REQUIRE(bundle.valid());
            REQUIRE(bundle.modified());
            out.set(Str{bundle.field<"book">().modified() ? "book+" : "book-"} +
                    Str{bundle.field<"count">().modified() ? "count+" : "count-"});
        }
    };

    struct ObserveCancelBundleDictGraph
    {
        static constexpr auto name = "eval_observe_cancel_bundle_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<BundleDictWakeProbe>(w, wire<CancelBundleDictWrites>(w, step));
        }
    };

    using FixedDictList   = TSL<TSD<Str, TS<Int>>, 2>;
    using DynamicDictList = TSL<TSD<Str, TS<Int>>>;

    struct CancelFixedListDictWrites
    {
        static constexpr auto name = "eval_cancel_fixed_list_dict_writes";
        static void           eval(In<"step", TS<Int>> step, Out<FixedDictList> out)
        {
            switch (step.value())
            {
            case 1:
                out[0].set(Str{"held"}, Int{10});
                out[1].set(Str{"keep"}, Int{1});
                return;
            case 2:
                out[0].set(Str{"tmp"}, Int{1});
                REQUIRE(out[0].erase(Str{"tmp"}));
                return;
            case 3:
                out[0].set(Str{"tmp"}, Int{2});
                REQUIRE(out[0].erase(Str{"tmp"}));
                out[1].set(Str{"keep"}, Int{2});
                return;
            default:
                return;
            }
        }
    };

    struct FixedListDictWakeProbe
    {
        static constexpr auto name = "eval_fixed_list_dict_wake_probe";
        static void           eval(In<"list", FixedDictList, InputValidity::Unchecked> list,
                                   Out<TS<Str>> out)
        {
            REQUIRE(list.valid());
            REQUIRE(list.modified());
            out.set(Str{list[0].modified() ? "0+" : "0-"} + Str{list[1].modified() ? "1+" : "1-"});
        }
    };

    struct ObserveCancelFixedListDictGraph
    {
        static constexpr auto name = "eval_observe_cancel_fixed_list_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<FixedListDictWakeProbe>(w, wire<CancelFixedListDictWrites>(w, step));
        }
    };

    struct CancelDynamicListDictWrites
    {
        static constexpr auto name = "eval_cancel_dynamic_list_dict_writes";
        static void           eval(In<"step", TS<Int>> step, Out<DynamicDictList> out)
        {
            switch (step.value())
            {
            case 1:
                out[0].set(Str{"held"}, Int{10});
                out[1].set(Str{"keep"}, Int{1});
                return;
            case 2:
                out[0].set(Str{"tmp"}, Int{1});
                REQUIRE(out[0].erase(Str{"tmp"}));
                return;
            case 3:
                out[0].set(Str{"tmp"}, Int{2});
                REQUIRE(out[0].erase(Str{"tmp"}));
                out[1].set(Str{"keep"}, Int{2});
                return;
            default:
                return;
            }
        }
    };

    struct DynamicListDictWakeProbe
    {
        static constexpr auto name = "eval_dynamic_list_dict_wake_probe";
        static void           eval(In<"list", DynamicDictList, InputValidity::Unchecked> list,
                                   Out<TS<Str>> out)
        {
            REQUIRE(list.valid());
            REQUIRE(list.modified());
            out.set(Str{list[0].modified() ? "0+" : "0-"} + Str{list[1].modified() ? "1+" : "1-"});
        }
    };

    struct ObserveCancelDynamicListDictGraph
    {
        static constexpr auto name = "eval_observe_cancel_dynamic_list_dict_graph";
        static Port<TS<Str>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<DynamicListDictWakeProbe>(w, wire<CancelDynamicListDictWrites>(w, step));
        }
    };

    using OutputAccessBundle = TSB<"OutputAccessBundle",
                                   Field<"p1", TS<Int>>,
                                   Field<"p2", TS<Str>>>;

    struct ReadOwnBundleOutput
    {
        static constexpr auto name = "eval_read_own_bundle_output";
        static void eval(In<"value", OutputAccessBundle> value, Out<OutputAccessBundle> out)
        {
            auto previous = out.field<"p1">();
            if (!previous.valid() || value.field<"p1">().value() != previous.value().checked_as<Int>())
            {
                apply_delta(out.base(), value.delta());
            }
        }
    };

    using LiftedPriceValue =
        Bundle<"LiftedPriceValue", Field<"price", Float>, Field<"currency", Str>>;
    using LiftedPriceBundle = TSBFromScalar<LiftedPriceValue>;
    using LiftedOrderState = TSB<"LiftedOrderState",
                                 Field<"requested", LiftedPriceBundle>,
                                 Field<"confirmed", LiftedPriceBundle>>;

    struct PassThroughLiftedPrice
    {
        static constexpr auto name = "eval_pass_through_lifted_price";
        static void eval(In<"price", LiftedPriceBundle> price, Out<LiftedPriceBundle> out)
        {
            apply_delta(out.base(), price.delta());
        }
    };

    struct PassThroughLiftedOrderState
    {
        static constexpr auto name = "eval_pass_through_lifted_order_state";
        static void eval(In<"state", LiftedOrderState> state, Out<LiftedOrderState> out)
        {
            apply_delta(out.base(), state.delta());
        }
    };
}  // namespace

TEST_CASE("eval_node: maps each input tick through a compute node")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // A skipped input cycle (none) stays skipped in the output.
    CHECK_OUTPUT(testing::eval_node<AddOne>({1, none, 3}), {2, none, 4});
}

TEST_CASE("eval_node: drives a source node without time-series inputs")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    CHECK_OUTPUT(testing::eval_node<ConstantSource>(), {Int{41}});
}

TEST_CASE("eval_node: source node scalar args accept keyword wrappers")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    CHECK_OUTPUT(testing::eval_node<ConfiguredSource>(arg<"value">(Int{12})), {Int{12}});
}

TEST_CASE("eval_node: node state persists across cycles")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    CHECK_OUTPUT(testing::eval_node<RunningSum>({1, 2, 3, 4}), {1, 3, 6, 10});
}

TEST_CASE("eval_node: an all-empty input produces no output ticks")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    CHECK_OUTPUT(testing::eval_node<AddOne>({none, none}), {none, none});
}

TEST_CASE("eval_node: output longer than the input is not truncated")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // One input (5) produces two output cycles: 5, then the echo 105.
    CHECK_OUTPUT(testing::eval_node<EchoOnce>({5}), {5, 105});
}

TEST_CASE("eval_node: passes scalar inputs to the node-under-test")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // The time-series input is braced; the scalar arg (delta = 5) follows.
    CHECK_OUTPUT(testing::eval_node<Shift>({1, 2, 3}, 5), {6, 7, 8});
    CHECK_OUTPUT(testing::eval_node<Shift>(arg<"in">(values<Int>(1, 2, 3)), arg<"delta">(Int{5})),
                 values<Int>(6, 7, 8));
    CHECK_OUTPUT(testing::eval_node<Shift>(arg<"delta">(Int{5}), arg<"in">(values<Int>(1, 2, 3))),
                 values<Int>(6, 7, 8));
}

TEST_CASE("eval_node: uses defaulted scalar parameters")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    CHECK_OUTPUT(testing::eval_node<DefaultShift>(values<Int>(1, 2, 3)), values<Int>(6, 7, 8));
}

TEST_CASE("eval_node: drives a node with multiple time-series inputs")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // First input braced; later inputs as named vectors. rhs ticks every cycle, so
    // at cycle 1 lhs's persisted value (1) is summed with rhs (20) -> 21.
    const std::vector<std::optional<Int>> rhs{10, 20, 30};
    CHECK_OUTPUT(testing::eval_node<Sum>({1, none, 3}, rhs), {11, 21, 33});
    CHECK_OUTPUT(testing::eval_node<Sum>(arg<"lhs">(values<Int>(1, none, 3)),
                                         arg<"rhs">(values<Int>(10, 20, 30))),
                 values<Int>(11, 21, 33));
    CHECK_OUTPUT(testing::eval_node<Sum>(arg<"rhs">(values<Int>(10, 20, 30)),
                                         arg<"lhs">(values<Int>(1, none, 3))),
                 values<Int>(11, 21, 33));
}

TEST_CASE("eval_node: a TSS output is read back as a per-cycle SetDelta")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // Each cycle adds one element, so each delta is {added: {value}}.
    CHECK_OUTPUT(testing::eval_node<AccumulateSet>({1, 2, 3}),
                 {set_delta<Int>({1}, {}), set_delta<Int>({2}, {}), set_delta<Int>({3}, {})});
}

TEST_CASE("eval_node: a TSS input is fed from a per-cycle SetDelta sequence")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    // {1,2} -> +3 -1 -> {2,3} -> -2 -3 -> {}; cumulative sizes 2, 2, 0.
    CHECK_OUTPUT(testing::eval_node<SetSizeNode>(
                     {set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {1}), set_delta<Int>({}, {2, 3})}),
                 {2, 2, 0});
}

TEST_CASE("eval_node: TSS on both input and output round-trips the delta")
{
    using namespace hgraph;
    (void)TypeRegistry::instance().register_scalar<Int>("int");

    const std::vector<std::optional<Value>> deltas{
        set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {1}), set_delta<Int>({}, {2, 3})};
    CHECK_OUTPUT(testing::eval_node<MirrorSet>(deltas), deltas);
}

TEST_CASE("eval_node: NodeView is a transparent node-self injectable")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<NodeSelfProbe>(values<Int>(1, none, 2)),
                 values<Bool>(true, none, true));
}

TEST_CASE("eval_node: NodeView can schedule a pull source from start")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<NodeSelfSource>(), values<Int>(42));
}

TEST_CASE("eval_node: a TSS output supports direct same-cycle mutation")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<MutateOwnSetOutput>(values<Bool>(true)),
                 values<Value>(set_delta<Int>({2}, {})));
}

TEST_CASE("eval_node: TSD output cancels an add followed by erase in the same cycle")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<AddThenEraseDict>(values<Bool>(true)),
                 values<Value>(dict_delta<Str, TS<Int>>({})));
}

TEST_CASE("eval_node: TSD output clear cancels same-cycle additions")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<AddThenClearDict>(values<Bool>(true)),
                 values<Value>(dict_delta<Str, TS<Int>>({})));
}

TEST_CASE("eval_node: TSD output can create and remove an invalid child")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<CreateInvalidThenEraseDict>(values<Bool>(false, true)),
                 values<Value>(dict_delta<Str, TS<Int>>({}), dict_delta<Str, TS<Int>>({})));
}

TEST_CASE("eval_node: TSD key written, erased and restored in one cycle reaches a downstream input modified")
{
    using namespace hgraph;

    // Cycle 1 establishes the held key. Cycle 2 writes a new key and restores
    // it after an erase, then erases and restores the held key twice (GitHub
    // issue #1922). Both keys are live carrying this cycle's final value, so
    // the dictionary reports them modified and never removed, and the wired
    // input sees the same added/modified/removed sets and canonical delta as
    // the producer.
    CHECK_OUTPUT(testing::eval_node<SetEraseRestoreDictGraph>(values<Int>(1, 2)),
                 values<Str>(Str{"added=[held];removed=[];modified=[held=10];"
                                 "delta_removed=[];delta_modified=[held=10]"},
                             Str{"added=[new];removed=[];modified=[held=12,new=2];"
                                 "delta_removed=[];delta_modified=[held=12,new=2]"}));
}

TEST_CASE("eval_node: TSD output whose writes cancel in one evaluation does not tick or wake consumers")
{
    using namespace hgraph;

    CHECK_OUTPUT(testing::eval_node<CancelDictWrites>(values<Int>(1, 2, 3, 4, 5)),
                 values<Value>(dict_delta<Str, TS<Int>>({{Str{"held"}, Int{10}}}),
                               none,
                               none,
                               dict_delta<Str, TS<Int>>({{Str{"held"}, Int{20}}}),
                               none));

    CHECK_OUTPUT(testing::eval_node<ObserveCancelDictWakeGraph>(values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(1, none, none, 2, none));

    CHECK_OUTPUT(testing::eval_node<ObserveCancelKeySetWakeGraph>(values<Int>(1, 2, 3, 4, 5)),
                 values<Int>(1, none, none, none, none));
}

TEST_CASE("eval_node: a whole TSD write followed by a delta publishes only surviving changes")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto steps = values<Int>(1, 2, 3, 4, 5, 6);
    CHECK_OUTPUT(testing::eval_node<WholeThenDelta>(steps),
                 values<Value>(fill_delta({}), none, fill_delta({{1, 10}}), fill_delta({{1, 11}}),
                               fill_delta({{1, 12}}), fill_delta({{2, 21}}, {1})));
    CHECK_OUTPUT(testing::eval_node<ObserveWholeThenDelta<Fills>>(steps), values<Int>(1, none, 2, 3, 4, 5));
    CHECK_OUTPUT(testing::eval_node<ObserveWholeThenDelta<TSS<Int>>>(steps), values<Int>(1, none, 2, none, none, 3));
}

TEST_CASE("eval_node: TSD invalidation defers dictionary and key-set notifications until writes settle")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto steps    = values<Int>(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12);
    const auto exp_dict = values<Str>(none,
                                      Str{"v1"},
                                      Str{"v2"},
                                      Str{"i3"},
                                      none,
                                      Str{"v4"},
                                      Str{"v5"},
                                      Str{"v6"},
                                      Str{"i7"},
                                      none,
                                      Str{"v8"},
                                      Str{"v9"});
    const auto exp_keys = values<Str>(none,
                                      Str{"v1"},
                                      none,
                                      Str{"i2"},
                                      none,
                                      Str{"v3"},
                                      Str{"v4"},
                                      Str{"v5"},
                                      Str{"i6"},
                                      none,
                                      Str{"v7"},
                                      none);

    using ScalarDict      = TSD<Int, TS<Int>>;
    using ScalarDictProbe = ObserveInvalidateDictGraph<TS<Int>, ScalarDict>;
    using ScalarKeysProbe = ObserveInvalidateDictGraph<TS<Int>, TSS<Int>>;
    using FillDictProbe   = ObserveInvalidateDictGraph<TS<Fill>, Fills>;
    using FillKeysProbe   = ObserveInvalidateDictGraph<TS<Fill>, TSS<Int>>;

    CHECK_OUTPUT(testing::eval_node<ScalarDictProbe>(steps), exp_dict);
    CHECK_OUTPUT(testing::eval_node<ScalarKeysProbe>(steps), exp_keys);

    CHECK_OUTPUT(testing::eval_node<FillDictProbe>(steps), exp_dict);
    CHECK_OUTPUT(testing::eval_node<FillKeysProbe>(steps), exp_keys);

    const auto touch_steps = values<Int>(1, 2, 3, 4, 5);
    using EmptyDictProbe   = ObserveEmptyTouchDictGraph<ScalarDict>;
    using EmptyKeysProbe   = ObserveEmptyTouchDictGraph<TSS<Int>>;
    CHECK_OUTPUT(testing::eval_node<EmptyDictProbe>(touch_steps),
                 values<Str>(Str{"v1"}, Str{"v2"}, Str{"v3"}, Str{"v4"}, Str{"v5"}));
    CHECK_OUTPUT(testing::eval_node<EmptyKeysProbe>(touch_steps),
                 values<Str>(Str{"v1"}, none, Str{"v2"}, none, Str{"v3"}));

    const auto mark_steps = values<Int>(1, 2, 3, 4, 5, 6, 7);
    using MarkDictProbe   = ObserveGenericMarkDictGraph<ScalarDict>;
    using MarkKeysProbe   = ObserveGenericMarkDictGraph<TSS<Int>>;
    CHECK_OUTPUT(testing::eval_node<MarkDictProbe>(mark_steps),
                 values<Str>(none, none, Str{"v1"}, Str{"i2"}, Str{"v3"}, Str{"v4"}, Str{"v5"}));
    CHECK_OUTPUT(testing::eval_node<MarkKeysProbe>(mark_steps),
                 values<Str>(none, none, Str{"v1"}, Str{"i2"}, Str{"v3"}, none, none));

    CHECK_OUTPUT(testing::eval_node<ObserveCancelUnsetNestedDictGraph>(values<Int>(1, 2, 3, 4)),
                 values<Str>(Str{"v1"}, none, Str{"v2"}, Str{"v3"}));
    CHECK_OUTPUT(testing::eval_node<ObserveCancelDictChildInBundleGraph>(values<Int>(1, 2, 3, 4)),
                 values<Str>(Str{"v1"}, none, Str{"v2"}, Str{"v3"}));
    // Initially unset bundle (omitting step 1 so x and keep were never set).
    CHECK_OUTPUT(testing::eval_node<ObserveCancelDictChildInBundleGraph>(values<Int>(2, 3)),
                 values<Str>(none, Str{"v1"}));
    CHECK_OUTPUT(testing::eval_node<ObserveCancelBundleInDictGraph>(values<Int>(1, 2, 3)),
                 values<Str>(Str{"v1"}, none, Str{"v2"}));
    using DynamicListDictProbe       = ObserveCancelDynamicListInDictGraph<DictOfDynamicLists, false>;
    using DynamicListKeysProbe       = ObserveCancelDynamicListInDictGraph<TSS<Int>, false>;
    using VacantDynamicListDictProbe = ObserveCancelDynamicListInDictGraph<DictOfDynamicLists, true>;
    using VacantDynamicListKeysProbe = ObserveCancelDynamicListInDictGraph<TSS<Int>, true>;
    CHECK_OUTPUT(testing::eval_node<DynamicListDictProbe>(values<Int>(1, 2, 3, 4, 5)),
                 values<Str>(Str{"v1"}, none, Str{"v2"}, Str{"v3"}, Str{"v4"}));
    CHECK_OUTPUT(testing::eval_node<DynamicListKeysProbe>(values<Int>(1, 2, 3, 4, 5)),
                 values<Str>(Str{"v1"}, none, none, none, none));
    CHECK_OUTPUT(testing::eval_node<VacantDynamicListDictProbe>(values<Int>(1, 5, 3)),
                 values<Str>(Str{"v1"}, Str{"v2"}, Str{"v3"}));
    CHECK_OUTPUT(testing::eval_node<VacantDynamicListKeysProbe>(values<Int>(1, 5, 3)),
                 values<Str>(Str{"v1"}, none, none));
    CHECK_OUTPUT(testing::eval_node<VacantDynamicListDictProbe>(values<Int>(1, 6, 3)),
                 values<Str>(Str{"v1"}, Str{"v2"}, Str{"v3"}));
    CHECK_OUTPUT(testing::eval_node<VacantDynamicListKeysProbe>(values<Int>(1, 6, 3)),
                 values<Str>(Str{"v1"}, none, none));
}

TEST_CASE("eval_node: nested TSD and TSB-of-TSD cancellation does not tick or wake consumers")
{
    using namespace hgraph;

    const auto d1 = dict_delta<Int, TSD<Int, TS<Int>>>({{Int{5}, dict_delta<Int, TS<Int>>({{Int{1}, Int{3}}})}});
    CHECK_OUTPUT(testing::eval_node<CancelNestedDictWrites>(values<Int>(1, 2, 3, 4)),
                 values<Value>(d1, none, none, d1));
    CHECK_OUTPUT(testing::eval_node<ObserveCancelNestedDictWakeGraph>(values<Int>(1, 2, 3, 4)),
                 values<Int>(1, none, none, 2));

    CHECK_OUTPUT(testing::eval_node<ObserveCancelBundleDictGraph>(values<Int>(1, 2, 3)),
                 values<Str>(Str{"book+count+"}, none, Str{"book-count+"}));

    CHECK_OUTPUT(testing::eval_node<ObserveCancelFixedListDictGraph>(values<Int>(1, 2, 3)),
                 values<Str>(Str{"0+1+"}, none, Str{"0-1+"}));

    CHECK_OUTPUT(testing::eval_node<ObserveCancelDynamicListDictGraph>(values<Int>(1, 2, 3)),
                 values<Str>(Str{"0+1+"}, none, Str{"0-1+"}));
}

TEST_CASE("eval_node: a node can inspect its prior TSB output before emitting a delta")
{
    using namespace hgraph;
    CHECK_OUTPUT(testing::eval_node<ReadOwnBundleOutput>(
                     values<Value>(tsb_delta<OutputAccessBundle>(Int{1}, Str{"a"}),
                                   tsb_delta<OutputAccessBundle>(Int{1}, Str{"b"}),
                                   tsb_delta<OutputAccessBundle>(Int{2}, Str{"c"}))),
                 values<Value>(tsb_delta<OutputAccessBundle>(Int{1}, Str{"a"}), none,
                               tsb_delta<OutputAccessBundle>(Int{2}, Str{"c"})));
}

TEST_CASE("eval_node: TSBFromScalar is a first-class native wiring schema")
{
    using namespace hgraph;
    CHECK_OUTPUT(
        testing::eval_node<PassThroughLiftedPrice>(
            values<Value>(tsb_delta<LiftedPriceBundle>(Float{1.25}, Str{"USD"}),
                          tsb_delta<LiftedPriceBundle>(Float{2.5}, Str{"EUR"}))),
        values<Value>(tsb_delta<LiftedPriceBundle>(Float{1.25}, Str{"USD"}),
                      tsb_delta<LiftedPriceBundle>(Float{2.5}, Str{"EUR"})));
}

TEST_CASE("eval_node: scalar-lifted TSBs compose inside a native bundle schema")
{
    using namespace hgraph;
    const auto requested = tsb_delta<LiftedPriceBundle>(Float{1.25}, Str{"USD"});
    const auto confirmed = tsb_delta<LiftedPriceBundle>(Float{1.5}, Str{"USD"});
    const auto state = tsb_delta<LiftedOrderState>(
        Value{requested.view()}, Value{confirmed.view()});

    CHECK_OUTPUT(testing::eval_node<PassThroughLiftedOrderState>(values<Value>(state)),
                 values<Value>(state));
}

TEST_CASE("eval_node: explicit simulation bounds align output to the supplied start")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    const DateTime start = MIN_ST + std::chrono::days{1};
    CHECK_OUTPUT(
        eval_node_with_options<TimedAddOneGraph>(
            {.start_time = start, .end_time = start + 2 * MIN_TD},
            values<Int>(3, none, 8)),
        values<Int>(4, none));
    CHECK_THROWS_AS(
        eval_node_with_options<TimedAddOneGraph>(
            {.start_time = start, .end_time = start}, values<Int>(1)),
        std::invalid_argument);
}
