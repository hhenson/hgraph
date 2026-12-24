// The ``map_`` higher-order OPERATOR (lib/std/operators/higher_order.h).
//
// map_ owns one child graph instance per key of its multiplexed TSD inputs:
// added keys instantiate an element in the owned TSD<K, OUT> output and
// build/bind/start a fresh child whose terminal forwarding output writes that
// element directly (no copy); removed keys destroy the child and remove the
// element. func is a WiredFn (graph, node, or operator) and may take the key
// when its first parameter is named "key" (or the configured __key_arg__). TSD
// inputs multiplex when the child parameter accepts their element;
// whole-time-series type variables multiplex the first TSD and later same-key
// TSDs, while concrete whole-TSD parameters receive the collection directly.
// See *Nested Graphs*.

#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/map_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/debug_descriptor.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/utils/key_slot_store.h>
#include <hgraph/types/wired_fn.h>

#include "../../src/hgraph/runtime/mapped_key_source.h"
#include "../../src/hgraph/runtime/retired_map_generation.h"
#include "nested_lifecycle_test_support.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <optional>
#include <algorithm>
#include <span>
#include <stdexcept>
#include <string>
#include <typeindex>
#include <vector>

namespace hgraph::testing
{
    template <>
    struct ts_harness<TS<Map<Str, Map<Int, Float>>>>
        : bundle_ts_harness<TS<Map<Str, Map<Int, Float>>>>
    {
    };
}

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    struct MappedLifetimeNotifier final : Notifiable
    {
        void notify(DateTime modified_time) override { notifications.push_back(modified_time); }
        std::vector<DateTime> notifications{};
    };

    struct AddOneG
    {
        static constexpr auto name = "add_one_g";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (ts + Int{1}).as<TS<Int>>();
        }
    };

    using CheckpointMapState = TSB<"CheckpointMapState", Field<"total", TS<Int>>,
                                   Field<"key_time", TS<DateTime>>>;

    struct CheckpointMapAccumulator
    {
        static constexpr auto name = "checkpoint_map_accumulator";

        static void eval(In<"key", TS<Str>> key, In<"ts", TS<Int>> ts,
                         RecordableState<CheckpointMapState> state,
                         Out<TS<Int>> out)
        {
            auto key_time = state.field<"key_time">();
            if (key_time.valid())
            {
                if (key_time.value().checked_as<DateTime>() != key.base().last_modified_time())
                {
                    throw std::runtime_error("checkpoint changed the mapped key creation time");
                }
            }
            else { key_time.set(key.base().last_modified_time()); }
            auto total = state.field<"total">();
            const Int previous = total.valid() ? total.value().checked_as<Int>() : Int{0};
            total.set(previous + ts.value());
            out.set(previous + ts.value());
        }
    };

    struct CheckpointMapBody
    {
        static constexpr auto name = "checkpoint_map_body";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, NamedPort<"values", TSD<Str, TS<Int>>> values)
        {
            return wire<stdlib::map_>(w, fn<CheckpointMapAccumulator>(), values)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct CheckpointMapHarness
    {
        static constexpr auto name = "checkpoint_map_harness";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> values)
        {
            return stdlib::component<CheckpointMapBody>(w, "mapped_strategy", values);
        }
    };

    using CheckpointMapStopState = TSB<"CheckpointMapStopState", Field<"key", TS<Str>>,
                                      Field<"fail", TS<Bool>>>;
    std::vector<Str> checkpoint_map_stops;
    struct CheckpointMapStopFailure
    {
        static constexpr auto name = "checkpoint_map_stop_failure";
        static void eval(In<"key", TS<Str>> key, In<"ts", TS<Int>> input,
                         RecordableState<CheckpointMapStopState> state, Out<TS<Int>> out)
        {
            state.field<"key">().set(key.value());
            state.field<"fail">().set(input.value() < 0);
            out.set(input.value());
        }
        static void stop(RecordableState<CheckpointMapStopState> state)
        {
            auto key = state.field<"key">();
            if (!key.valid()) { return; }
            checkpoint_map_stops.push_back(key.value().checked_as<Str>());
            if (state.field<"fail">().value().checked_as<Bool>())
                throw std::runtime_error("keyed map child stop failed");
        }
    };
    struct CheckpointMapStopBody
    {
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, NamedPort<"values", TSD<Str, TS<Int>>> input)
        {
            return wire<stdlib::map_>(w, fn<CheckpointMapStopFailure>(), input).as<TSD<Str, TS<Int>>>();
        }
    };
    struct CheckpointMapStopHarness
    {
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> input)
        {
            return stdlib::component<CheckpointMapStopBody>(w, "mapped-stop-strategy", input);
        }
    };

    inline std::size_t counted_map_child_wirings = 0;

    struct CountedMapChildG
    {
        static constexpr auto name = "counted_map_child_g";
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ts)
        {
            ++counted_map_child_wirings;
            return ts;
        }
    };

    struct MapOverloadMarkerG
    {
        static constexpr auto name = "map_overload_marker_g";
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ts) { return ts; }
    };

    struct MapTimesTenG
    {
        static constexpr auto name = "map_times_ten_g";
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (ts * Int{10}).as<TS<Int>>();
        }
    };

    struct MapIdentitySpecialization
    {
        static constexpr auto name = "map_identity_specialization";

        static bool requires_(const ResolutionMap &, OperatorCallContext context)
        {
            const WiredFn *func = context.scalar_as<WiredFn>("func");
            return func != nullptr && *func == fn<MapOverloadMarkerG>();
        }

        static Port<TSD<Str, TS<Int>>> compose(
            Wiring &w, Scalar<"func", WiredFn>, Port<TSD<Str, TS<Int>>> values)
        {
            return wire<stdlib::map_>(w, fn<MapTimesTenG>(), values)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    // Key-consuming functions are name-detected (the Python rule): the first
    // parameter must be named "key" (TSD maps / switch_) or "ndx" (TSL maps).
    struct AddKeyG
    {
        static constexpr auto name = "add_key_g";
        static Port<TS<Int>>  compose(Wiring &, NamedPort<"key", TS<Int>> key, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (key + ts).as<TS<Int>>();
        }
    };

    struct UnusedKeyG
    {
        static constexpr auto name = "unused_key_g";
        static Port<TS<Int>> compose(Wiring &, NamedPort<"key", TS<Int>>, Port<TS<Int>> ts)
        {
            return ts;
        }
    };

    inline std::vector<std::pair<Int, Int>> mapped_sink_values;
    inline std::vector<Int>                 mapped_key_sink_values;
    inline Int                              mapped_sink_starts{0};
    inline Int                              mapped_sink_stops{0};

    struct MappedSinkNode
    {
        static constexpr auto name = "mapped_sink_node";

        static void start() { ++mapped_sink_starts; }
        static void stop() { ++mapped_sink_stops; }
        static void eval(In<"key", TS<Int>> key, In<"ts", TS<Int>> ts)
        {
            mapped_sink_values.emplace_back(key.value(), ts.value());
        }
    };

    struct MappedKeySinkNode
    {
        static constexpr auto name = "mapped_key_sink_node";
        static void eval(In<"key", TS<Int>> key) { mapped_key_sink_values.push_back(key.value()); }
    };

    struct MappedSinkG
    {
        static constexpr auto name = "mapped_sink_g";

        static void compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<TS<Int>> ts)
        {
            wire<MappedSinkNode>(w, key, ts);
        }
    };

    struct CompiledMapSink
    {
        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> collection)
        {
            compiled::map_sink_(w, collection.erased(), {}, compile_subgraph<MappedSinkG>(w), MapKeyArg::First);
            return collection;
        }
    };

    struct WithdrawNegative
    {
        static void eval(In<"value", TS<Int>> value, Out<TS<Int>> out)
        {
            if (value.value() < 0) { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
            else { out.set(value.value()); }
        }
    };

    struct MappedWithdrawNegative
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value) { return wire<WithdrawNegative>(w, value); }
    };

    struct ClockedMappedValues
    {
        static void eval(In<"clock", TS<Int>>,
                         In<"values", TSL<TS<Int>>, InputActivity::Passive, InputValidity::Unchecked> values,
                         Out<TS<Str>> out)
        {
            Str result = std::to_string(values.size());
            for (std::size_t i = 0; i < values.size(); ++i)
                result += values[i].valid() ? ":" + std::to_string(values[i].value()) : ":invalid";
            out.set(result);
        }
    };

    struct ReadCompiledMappedValues
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TSL<TS<Int>>> values, Port<TS<Int>> clock)
        {
            auto mapped = compiled::map_(w, values.erased(), {}, compile_subgraph<MappedWithdrawNegative>(w));
            return wire<ClockedMappedValues>(w, clock, Port<TSL<TS<Int>>>{w, std::move(mapped)});
        }
    };

    struct SumIndexNode
    {
        static void eval(In<"index", TS<Int>> index, In<"value", TS<Int>> value,
                         In<"offset", TS<Int>> offset, Out<TS<Int>> out)
        {
            out.set(index.value() + value.value() + offset.value());
        }
    };
    struct SumListChild
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> index, Port<TS<Int>> value, Port<TS<Int>> offset)
        {
            return wire<SumIndexNode>(w, index, value, offset);
        }
    };
    struct CompiledListMap
    {
        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> collection, Port<TS<Int>> offset)
        {
            return Port<TSL<TS<Int>>>{w, compiled::map_(w, collection.erased(), std::array{offset.erased()},
                                               compile_subgraph<SumListChild>(w), MapKeyArg::First)};
        }
    };

    using DynamicIntList = TSL<TS<Int>>;

    struct ResizeDynamicList
    {
        static constexpr auto name = "resize_dynamic_list";

        static void eval(In<"value", TS<Int>> value, Out<DynamicIntList> out)
        {
            out.resize(static_cast<std::size_t>(value.value()));
            for (std::size_t index = 0; index < out.size(); ++index)
            {
                out[index].set(value.value() + static_cast<Int>(index));
            }
        }
    };

    struct ResizeDynamicListChild
    {
        static Port<DynamicIntList> compose(Wiring &w, Port<TS<Int>> value)
        {
            return wire<ResizeDynamicList>(w, value);
        }
    };

    struct CompiledNestedDynamicListMap
    {
        static Port<TSL<DynamicIntList>> compose(Wiring &w, Port<TSL<TS<Int>>> collection)
        {
            return Port<TSL<DynamicIntList>>{
                w, compiled::map_(w, collection.erased(), {}, compile_subgraph<ResizeDynamicListChild>(w))};
        }
    };

    struct CompiledKeyedDynamicListMap
    {
        static Port<TSD<Int, DynamicIntList>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> collection)
        {
            return Port<TSD<Int, DynamicIntList>>{
                w, compiled::map_(w, collection.erased(), {}, compile_subgraph<ResizeDynamicListChild>(w))};
        }
    };

    struct ResizeDynamicListAction
    {
        static constexpr auto name = "resize_dynamic_list_action";

        static void eval(In<"value", TS<Int>> value, Out<DynamicIntList> out)
        {
            switch (value.value())
            {
                case -1:
                    static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate());
                    return;
                case -2:
                    static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate());
                    out.resize(0);
                    return;
                case 99:
                    out.resize(2);
                    out[0].set(20);
                    out[1].set(21);
                    return;
                case 98:
                    out.resize(2);
                    if (out[0].valid() || out[1].valid())
                    {
                        throw std::logic_error("regrown dynamic list retained removed elements");
                    }
                    out[0].set(50);
                    out[1].set(51);
                    return;
                default: out.resize(static_cast<std::size_t>(value.value())); return;
            }
        }
    };

    struct ResizeDynamicListActionChild
    {
        static Port<DynamicIntList> compose(Wiring &w, Port<TS<Int>> value)
        {
            return wire<ResizeDynamicListAction>(w, value);
        }
    };

    struct CompiledNestedDynamicListActionMap
    {
        static Port<TSL<DynamicIntList>> compose(Wiring &w, Port<TSL<TS<Int>>> collection)
        {
            return Port<TSL<DynamicIntList>>{
                w, compiled::map_(w, collection.erased(), {}, compile_subgraph<ResizeDynamicListActionChild>(w))};
        }
    };

    struct CompiledKeyedDynamicListActionMap
    {
        static Port<TSD<Int, DynamicIntList>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> collection)
        {
            return Port<TSD<Int, DynamicIntList>>{
                w, compiled::map_(w, collection.erased(), {}, compile_subgraph<ResizeDynamicListActionChild>(w))};
        }
    };

    struct RecordMappedDictWakes
    {
        static inline std::vector<std::size_t> cycles{};
        static void eval(In<"mapped", TSD<Int, DynamicIntList>, InputValidity::Unchecked>, DateTime now)
        {
            cycles.push_back(static_cast<std::size_t>((now - MIN_ST) / MIN_TD));
        }
    };

    struct ObservedKeyedDynamicListActionMap
    {
        static Port<TSD<Int, DynamicIntList>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> collection)
        {
            auto mapped = CompiledKeyedDynamicListActionMap::compose(w, collection);
            wire<RecordMappedDictWakes>(w, mapped);
            return mapped;
        }
    };

    using FixedIntList = TSL<TS<Int>, 2>;

    struct WriteFixedIntList
    {
        static void eval(In<"value", TS<Int>> value, Out<FixedIntList> out)
        {
            out[0].set(value.value());
            out[1].set(value.value() + 1);
        }
    };

    struct ResizeFixedIntList
    {
        static void eval(In<"value", TS<Int>>, Out<FixedIntList> out) { out.resize(0); }
    };

    struct WriteFixedIntListChild
    {
        static Port<FixedIntList> compose(Wiring &w, Port<TS<Int>> value) { return wire<WriteFixedIntList>(w, value); }
    };

    struct ResizeFixedIntListChild
    {
        static Port<FixedIntList> compose(Wiring &w, Port<TS<Int>> value) { return wire<ResizeFixedIntList>(w, value); }
    };

    struct CompiledFixedIntListMap
    {
        static Port<TSL<FixedIntList>> compose(Wiring &w, Port<TSL<TS<Int>>> collection)
        {
            return Port<TSL<FixedIntList>>{
                w, compiled::map_(w, collection.erased(), {}, compile_subgraph<WriteFixedIntListChild>(w))};
        }
    };

    struct CompiledFixedIntListResizeMap
    {
        static Port<TSL<FixedIntList>> compose(Wiring &w, Port<TSL<TS<Int>>> collection)
        {
            return Port<TSL<FixedIntList>>{
                w, compiled::map_(w, collection.erased(), {}, compile_subgraph<ResizeFixedIntListChild>(w))};
        }
    };

    struct PublishOrWithdrawList
    {
        static void eval(In<"value", TS<Int>> value, Out<TSL<TS<Int>>> out)
        {
            if (value.value() < 0) { static_cast<void>(out.begin_mutation(out.evaluation_time()).invalidate()); }
            else if (value.value() == 0) { out.resize(0); }
            else { out[0].set(value.value()); }
        }
    };

    struct ObserveMappedListValidity
    {
        static void eval(In<"mapped", TSL<TS<Int>>, InputValidity::Unchecked> mapped, Out<TS<Bool>> out)
        {
            out.set(mapped.valid());
        }
    };

    struct CompiledListMapValidity
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> value)
        {
            auto source = wire<PublishOrWithdrawList>(w, value);
            auto mapped = compiled::map_(w, source.erased(), {}, compile_subgraph<MappedWithdrawNegative>(w));
            return wire<ObserveMappedListValidity>(w, Port<TSL<TS<Int>>>{w, std::move(mapped)});
        }
    };

    using GrowingIntList = TSL<TS<Int>>;

    struct LiftedNegateList
    {
        static Port<GrowingIntList> compose(Wiring &w, Port<GrowingIntList> source)
        {
            return wire<stdlib::map_>(w, fn<stdlib::neg_>(), source).as<GrowingIntList>();
        }
    };

    struct LiftedListMapValidity
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> value)
        {
            return wire<ObserveMappedListValidity>(w, LiftedNegateList::compose(w, wire<PublishOrWithdrawList>(w, value)));
        }
    };

    struct ChooseGrowingListReference
    {
        static void eval(In<"connected", TS<Bool>> connected,
                         In<"source", REF<GrowingIntList>, InputActivity::Passive, InputValidity::Unchecked> source,
                         Out<REF<GrowingIntList>> out)
        {
            out.set(connected.value() ? source.value() : TimeSeriesReference::empty_reference());
        }
    };

    struct CompiledReferencedListMapValidity
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> connected, Port<GrowingIntList> source)
        {
            auto reference = wire<ChooseGrowingListReference>(w, connected, source);
            auto mapped = compiled::map_(w, reference.erased(), {}, compile_subgraph<MappedWithdrawNegative>(w));
            return wire<ObserveMappedListValidity>(w, Port<GrowingIntList>{w, std::move(mapped)});
        }
    };

    template <bool Connected> struct GrowingListSwitchBranch
    {
        static Port<GrowingIntList> compose(Wiring &, Port<GrowingIntList> source, Port<GrowingIntList> absent)
        {
            if constexpr (Connected) { return source; }
            return absent;
        }
    };

    struct CompiledSwitchedListMapValidity
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> connected, Port<GrowingIntList> source,
                                     Port<GrowingIntList> absent)
        {
            auto switched = compiled::switch_(w, connected.erased(), std::array{source.erased(), absent.erased()},
                {{Value{true}, compile_subgraph<GrowingListSwitchBranch<true>>(w)},
                 {Value{false}, compile_subgraph<GrowingListSwitchBranch<false>>(w)}});
            if (switched.schema->kind != TSTypeKind::REF) {
                throw std::logic_error("compiled switch must expose the selected list reference");
            }
            auto mapped = compiled::map_(w, std::move(switched), {}, compile_subgraph<MappedWithdrawNegative>(w));
            return wire<ObserveMappedListValidity>(w, Port<GrowingIntList>{w, std::move(mapped)});
        }
    };

    /** Selects between two live lists through a REF output (#1947). */
    template <typename List> struct SelectListReference
    {
        static void eval(In<"pick_b", TS<Bool>> pick_b,
                         In<"a", REF<List>, InputActivity::Passive, InputValidity::Unchecked> a,
                         In<"b", REF<List>, InputActivity::Passive, InputValidity::Unchecked> b,
                         Out<REF<List>> out)
        {
            out.set(pick_b.value() ? b.value() : a.value());
        }
    };

    struct NegateIntChild
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value)
        {
            return wire<stdlib::neg_>(w, value).as<TS<Int>>();
        }
    };

    template <typename List> struct LiftedRetargetedListMap
    {
        static Port<List> compose(Wiring &w, Port<TS<Bool>> pick_b, Port<List> a, Port<List> b)
        {
            auto reference = wire<SelectListReference<List>>(w, pick_b, a, b);
            return wire<stdlib::map_>(w, fn<stdlib::neg_>(), reference).template as<List>();
        }
    };

    template <typename List> struct CompiledRetargetedListMap
    {
        static Port<List> compose(Wiring &w, Port<TS<Bool>> pick_b, Port<List> a, Port<List> b)
        {
            auto reference = wire<SelectListReference<List>>(w, pick_b, a, b);
            return Port<List>{w, compiled::map_(w, reference.erased(), {}, compile_subgraph<NegateIntChild>(w))};
        }
    };

    struct CompiledDynamicListIdentityChild
    {
        static constexpr auto name = "compiled_dynamic_list_identity_child";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> value) { return value; }
    };

    struct CompiledDynamicListIndexPassThroughChild
    {
        static constexpr auto name = "compiled_dynamic_list_index_pass_through_child";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ndx, Port<TS<Int>>) { return ndx; }
    };

    struct CompiledDynamicListSecondPassThroughChild
    {
        static constexpr auto name = "compiled_dynamic_list_second_pass_through_child";

        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>>, Port<TS<Int>> second) { return second; }
    };

    struct CompiledDynamicListKeySetChild
    {
        static constexpr auto name = "compiled_dynamic_list_key_set_child";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> dict)
        {
            return wire<stdlib::keys_>(w, dict).as<TSS<Str>>();
        }
    };

    struct CompiledDynamicListBroadcastKeySetChild
    {
        static constexpr auto name = "compiled_dynamic_list_broadcast_key_set_child";

        static Port<TSS<Str>> compose(Wiring &w, Port<TS<Int>>, Port<TSD<Str, TS<Int>>> dict)
        {
            return wire<stdlib::keys_>(w, dict).as<TSS<Str>>();
        }
    };

    struct CompiledDynamicListIdentityMap
    {
        static constexpr auto name = "compiled_dynamic_list_identity_map";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> values)
        {
            return Port<TSL<TS<Int>>>{
                w, compiled::map_(w, values.erased(), {}, compile_subgraph<CompiledDynamicListIdentityChild>(w))};
        }
    };

    struct CompiledDynamicListIndexPassThroughMap
    {
        static constexpr auto name = "compiled_dynamic_list_index_pass_through_map";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> values)
        {
            return Port<TSL<TS<Int>>>{
                w, compiled::map_(w, values.erased(), {},
                                  compile_subgraph<CompiledDynamicListIndexPassThroughChild>(w),
                                  MapKeyArg::First)};
        }
    };

    struct CompiledDynamicListBroadcastPassThroughMap
    {
        static constexpr auto name = "compiled_dynamic_list_broadcast_pass_through_map";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> values, Port<TS<Int>> broadcast)
        {
            return Port<TSL<TS<Int>>>{
                w, compiled::map_(w, values.erased(), std::array{broadcast.erased()},
                                  compile_subgraph<CompiledDynamicListSecondPassThroughChild>(w))};
        }
    };

    struct CompiledDynamicListTwoListsSecondPassThroughMap
    {
        static constexpr auto name = "compiled_dynamic_list_two_lists_second_pass_through_map";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> lhs, Port<TSL<TS<Int>>> rhs)
        {
            const std::array inputs{lhs.erased(), rhs.erased()};
            constexpr std::array<std::size_t, 2> mux{0, 1};
            return Port<TSL<TS<Int>>>{
                w, compiled::map_(w, inputs, mux,
                                  compile_subgraph<CompiledDynamicListSecondPassThroughChild>(w))};
        }
    };

    struct CompiledDynamicListRetargetedIdentityMap
    {
        static constexpr auto name = "compiled_dynamic_list_retargeted_identity_map";

        static Port<GrowingIntList> compose(Wiring &w, Port<TS<Bool>> pick_b,
                                            Port<GrowingIntList> a, Port<GrowingIntList> b)
        {
            auto reference = wire<SelectListReference<GrowingIntList>>(w, pick_b, a, b);
            return Port<GrowingIntList>{
                w, compiled::map_(w, reference.erased(), {},
                                  compile_subgraph<CompiledDynamicListIdentityChild>(w))};
        }
    };

    struct CheckRetargetedListDelta
    {
        static void eval(In<"mapped", GrowingIntList> mapped)
        {
            const auto delta = mapped.delta_value();
            const auto updates = delta.as_bundle().at("modified").as_map();
            if (!mapped[1].valid())
            {
                CHECK(std::ranges::empty(mapped.removed_positions()));
                CHECK_FALSE(mapped.size_modified());
                REQUIRE_FALSE(updates.contains(Value{Int{1}}.view()));
                REQUIRE(updates.size() == 1);
            }
            CHECK(Value{delta}.view().equals(capture_delta(mapped.base()).view()));
        }
    };

    struct ObservedRetargetedList
    {
        static Port<GrowingIntList> compose(Wiring &w, Port<TS<Bool>> pick_b,
                                            Port<GrowingIntList> a, Port<GrowingIntList> b)
        {
            auto mapped = CompiledDynamicListRetargetedIdentityMap::compose(w, pick_b, a, b);
            wire<CheckRetargetedListDelta>(w, mapped);
            return mapped;
        }
    };

    struct CompiledDynamicListKeySetMap
    {
        static constexpr auto name = "compiled_dynamic_list_key_set_map";

        static Port<TSL<TSS<Str>>> compose(Wiring &w, Port<TSL<TSD<Str, TS<Int>>>> dicts)
        {
            return Port<TSL<TSS<Str>>>{
                w, compiled::map_(w, dicts.erased(), {}, compile_subgraph<CompiledDynamicListKeySetChild>(w))};
        }
    };

    struct CompiledDynamicListBroadcastKeySetMap
    {
        static constexpr auto name = "compiled_dynamic_list_broadcast_key_set_map";

        static Port<TSL<TSS<Str>>> compose(Wiring &w, Port<TSL<TS<Int>>> values, Port<TSD<Str, TS<Int>>> dict)
        {
            return Port<TSL<TSS<Str>>>{
                w, compiled::map_(w, values.erased(), std::array{dict.erased()},
                                  compile_subgraph<CompiledDynamicListBroadcastKeySetChild>(w))};
        }
    };

    struct DynamicListProjectedKeySetChild
    {
        static constexpr auto name = "dynamic_list_projected_key_set_child";

        static Port<TSS<Str>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> dict)
        {
            auto copied = wire<stdlib::pass_through_node>(w, dict).as<TSD<Str, TS<Int>>>();
            return wire<stdlib::keys_>(w, copied).as<TSS<Str>>();
        }
    };

    struct CompiledDynamicListProjectedChildTerminalMap
    {
        static constexpr auto name = "compiled_dynamic_list_projected_child_terminal_map";

        static Port<TSL<TSS<Str>>> compose(Wiring &w, Port<TSL<TSD<Str, TS<Int>>>> dicts)
        {
            return Port<TSL<TSS<Str>>>{
                w, compiled::map_(w, dicts.erased(), {},
                                  compile_subgraph<DynamicListProjectedKeySetChild>(w))};
        }
    };

    struct SelectGrowingListOrEmptyReference
    {
        static constexpr auto name = "select_growing_list_or_empty_reference";

        static void eval(In<"choice", TS<Int>> choice,
                         In<"a", REF<GrowingIntList>> a,
                         In<"b", REF<GrowingIntList>> b,
                         Out<REF<GrowingIntList>> out)
        {
            const Int selected = choice.value();
            if (selected == 0) { out.set(a.value()); }
            else if (selected == 1) { out.set(b.value()); }
            else { out.set(TimeSeriesReference::empty(schema_descriptor<GrowingIntList>::ts_meta())); }
        }
    };

    struct CompiledDynamicListRetargetOrEmptyIdentityMap
    {
        static constexpr auto name = "compiled_dynamic_list_retarget_or_empty_identity_map";

        static Port<GrowingIntList> compose(Wiring &w, Port<TS<Int>> choice,
                                            Port<GrowingIntList> a, Port<GrowingIntList> b)
        {
            auto reference = wire<SelectGrowingListOrEmptyReference>(w, choice, a, b);
            return Port<GrowingIntList>{
                w, compiled::map_(w, reference.erased(), {},
                                  compile_subgraph<CompiledDynamicListIdentityChild>(w))};
        }
    };

    struct PartitionedDynamicIdentityMap
    {
        static constexpr auto name = "partitioned_dynamic_identity_map";

        static Port<GrowingIntList> compose(Wiring &w, Port<GrowingIntList> values)
        {
            return Port<GrowingIntList>{
                w, stdlib::higher_order_impl_detail::wire_map_tsl(
                       w, fn<CompiledDynamicListIdentityChild>(), "ndx", false,
                       {values.erased()}, true, TslMapPartition{.group = 1, .count = 2})};
        }
    };

    struct MapSinkGraph
    {
        static constexpr auto name = "map_sink_graph";

        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> ts)
        {
            wire<stdlib::map_sink_>(w, fn<MappedSinkG>(), ts);
            return ts;
        }
    };

    struct MapKeySinkGraph
    {
        static constexpr auto name = "map_key_sink_graph";

        static Port<TSS<Int>> compose(Wiring &w, Port<TSS<Int>> keys)
        {
            wire<stdlib::map_sink_>(w, fn<MappedKeySinkNode>(), arg<"__keys__">(keys));
            return keys;
        }
    };

    struct AddNdxG
    {
        static constexpr auto name = "add_ndx_g";
        static Port<TS<Int>>  compose(Wiring &, NamedPort<"ndx", TS<Int>> ndx, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (ndx + ts).as<TS<Int>>();
        }
    };

    // Broadcast function: (element, offset) — the offset binds whole per child.
    struct AddOffsetG
    {
        static constexpr auto name = "add_offset_g";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> ts, Port<TS<Int>> offset)
        {
            using namespace hgraph::stdlib::syntax;
            return (ts + offset).as<TS<Int>>();
        }
    };

    struct MapScalarOffsetG
    {
        static constexpr auto name = "map_scalar_offset_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> ts)
        {
            return wire<stdlib::map_>(w, fn<AddOffsetG>(), ts, Int{100})
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct IdentityG
    {
        static constexpr auto name = "identity_g";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> ts) { return ts; }
    };

    struct IdentitySetG
    {
        static constexpr auto name = "identity_set_g";
        static Port<TSS<Int>> compose(Wiring &, Port<TSS<Int>> ts) { return ts; }
    };

    using LookupMappedBundle =
        UnNamedTSB<Field<"value", TS<Int>>, Field<"label", TS<Str>>>;

    using DereferencedMappedBundle =
        UnNamedTSB<Field<"value", TS<Int>>>;
    using DereferencedMappedReferenceBundle =
        UnNamedTSB<Field<"value", REF<TS<Int>>>>;

    using ProjectedLookupBaseKey =
        NominalBundle<"tests.projected_lookup", "BaseKey", false,
                      BundleParents<>, BundleArguments<>, Field<"key", Str>>;
    using ProjectedLookupDerivedKey =
        NominalBundle<"tests.projected_lookup", "DerivedKey", false,
                      BundleParents<ProjectedLookupBaseKey>, BundleArguments<>,
                      Field<"key", Str>, Field<"qualifier", Int>>;
    using ProjectedLookupFactor =
        TSB<"ProjectedLookupFactor", Field<"value", TS<Float>>>;

    struct ApplyProjectedPolymorphicFactorG
    {
        static constexpr auto name = "apply_projected_polymorphic_factor_g";

        static Port<TS<Float>> compose(
            Wiring &w, NamedPort<"key", TS<ProjectedLookupBaseKey>> key,
            Port<TS<Float>> value,
            Port<TSD<ProjectedLookupBaseKey, TS<Float>>> factors)
        {
            using namespace hgraph::stdlib::syntax;
            auto factor = wire<stdlib::getitem_>(w, factors, key).as<TS<Float>>();
            factor = wire<stdlib::default_>(w, factor, Float{1.0}).as<TS<Float>>();
            return (value * factor).as<TS<Float>>();
        }
    };

    struct ProjectedPolymorphicKeyLookupG
    {
        static constexpr auto name = "projected_polymorphic_key_lookup_g";

        static Port<TS<Float>> compose(
            Wiring &w,
            Port<TSD<ProjectedLookupBaseKey, ProjectedLookupFactor>> factors,
            Port<TSD<ProjectedLookupBaseKey, TS<Float>>> values)
        {
            auto projected = wire<stdlib::getattr_>(w, factors, Str{"value"})
                                 .as<TSD<ProjectedLookupBaseKey, REF<TS<Float>>>>();
            auto mapped = wire<stdlib::map_>(
                              w, fn<ApplyProjectedPolymorphicFactorG>(), values,
                              stdlib::pass_through(projected))
                              .as<TSD<ProjectedLookupBaseKey, TS<Float>>>();
            return wire<stdlib::sum_>(w, mapped).as<TS<Float>>();
        }
    };

    Value projected_lookup_key()
    {
        static_cast<void>(scalar_descriptor<ProjectedLookupDerivedKey>::value_meta());
        const auto *base = scalar_descriptor<ProjectedLookupBaseKey>::value_meta();
        BundleBuilder builder{ValuePlanFactory::instance().type_for(base)};
        builder.set("key", Value{Str{"value"}});
        return builder.build();
    }

    Value projected_lookup_dict_delta(const Value &key, const Value &element_delta)
    {
        auto &registry = TypeRegistry::instance();
        const auto *key_schema = scalar_descriptor<ProjectedLookupBaseKey>::value_meta();
        const auto *removed_schema = registry.set(key_schema);
        const auto *modified_schema = registry.map(key_schema, element_delta.schema());
        const auto *delta_schema = registry.un_named_bundle(
            {{"removed", removed_schema}, {"modified", modified_schema}});

        SetBuilder removed{key.binding()};
        MapBuilder modified{key.binding(), element_delta.binding()};
        modified.set_item_copy(key.view().data(), element_delta.view().data());

        BundleBuilder delta{ValuePlanFactory::instance().type_for(delta_schema)};
        delta.set("removed", removed.build());
        delta.set("modified", modified.build());
        return delta.build();
    }

    Value projected_lookup_factor_delta(const Value &key)
    {
        return projected_lookup_dict_delta(
            key, tsb_delta<ProjectedLookupFactor>(Float{0.5}));
    }

    struct DereferenceMappedBundleG
    {
        static constexpr auto name = "dereference_mapped_bundle_g";

        static Port<DereferencedMappedReferenceBundle> compose(
            Wiring &w, Port<DereferencedMappedBundle> params)
        {
            return wire<stdlib::dereference>(w, params)
                .as<DereferencedMappedReferenceBundle>();
        }
    };

    struct MapDereferencedBundleG
    {
        static constexpr auto name = "map_dereferenced_bundle_g";

        static Port<TSD<Str, DereferencedMappedBundle>> compose(
            Wiring &w,
            Port<TSD<Str, DereferencedMappedBundle>> params)
        {
            return wire<stdlib::map_>(w, fn<DereferenceMappedBundleG>(), params)
                .as<TSD<Str, DereferencedMappedBundle>>();
        }
    };

    using MappedKeywordParams =
        UnNamedTSB<Field<"flag", TS<Bool>>, Field<"limit", TS<Int>>>;
    using MappedKeywordParamRefs =
        UnNamedTSB<Field<"flag", REF<TS<Bool>>>,
                     Field<"limit", REF<TS<Int>>>>;

    struct MappedKeywordParamsChildG
    {
        static constexpr auto name = "mapped_keyword_params_child_g";

        static Port<TS<Int>> compose(
            Wiring &w, NamedPort<"value", TS<Int>> value,
            NamedPort<"params", MappedKeywordParams> params)
        {
            using namespace hgraph::stdlib::syntax;
            auto resolved = wire<stdlib::dereference>(w, params)
                                .as<MappedKeywordParamRefs>();
            auto flag = wire<stdlib::getattr_>(w, resolved, Str{"flag"})
                            .as<REF<TS<Bool>>>();
            auto limit = wire<stdlib::getattr_>(w, resolved, Str{"limit"})
                             .as<REF<TS<Int>>>();
            auto accepted = (value + limit).as<TS<Int>>();
            auto rejected = (value - limit).as<TS<Int>>();
            return wire<stdlib::if_then_else>(w, flag, accepted, rejected)
                .as<TS<Int>>();
        }
    };

    struct MapBundledKeywordParamsG
    {
        static constexpr auto name = "map_bundled_keyword_params_g";

        static Port<TSD<Str, TS<Int>>> compose(
            Wiring &w, Port<TSD<Str, TS<Int>>> values,
            Port<TS<Bool>> flag, Port<TS<Int>> limit, Port<TSS<Str>> keys)
        {
            auto params = stdlib::to_tsb<MappedKeywordParams>(w, flag, limit);
            return wire<stdlib::map_>(
                       w, fn<MappedKeywordParamsChildG>(),
                       arg<"value">(values), arg<"params">(params),
                       arg<"__keys__">(keys))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapPassiveBundledKeywordParamsG
    {
        static constexpr auto name = "map_passive_bundled_keyword_params_g";

        static Port<TSD<Str, TS<Int>>> compose(
            Wiring &w, Port<TSD<Str, TS<Int>>> values,
            Port<TS<Bool>> flag, Port<TS<Int>> limit, Port<TSS<Str>> keys)
        {
            auto params = passive(
                stdlib::to_tsb<MappedKeywordParams>(w, flag, limit));
            return wire<stdlib::map_>(
                       w, fn<MappedKeywordParamsChildG>(),
                       arg<"value">(values), arg<"params">(params),
                       arg<"__keys__">(keys))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    using CapturedMapReferenceBundle =
        UnNamedTSB<Field<"status", REF<TS<Bool>>>,
                     Field<"rejected", REF<TS<Bool>>>>;
    using CapturedMapBundle =
        UnNamedTSB<Field<"status", TS<Bool>>,
                     Field<"rejected", TS<Bool>>>;

    struct CombineCapturedMapFieldsG
    {
        static constexpr auto name = "combine_captured_map_fields_g";

        static Port<CapturedMapReferenceBundle> compose(
            Wiring &w, NamedPort<"key", TS<Str>> key,
            Port<TSD<Str, TS<Bool>>> statuses,
            Port<TSD<Str, TS<Bool>>> rejects)
        {
            auto status = wire<stdlib::getitem_>(w, statuses, key)
                              .as<REF<TS<Bool>>>();
            auto rejected = wire<stdlib::getitem_>(w, rejects, key)
                                .as<REF<TS<Bool>>>();
            return stdlib::to_tsb<CapturedMapReferenceBundle>(w, status,
                                                               rejected);
        }
    };

    struct MapCapturedReferenceFieldsG
    {
        static constexpr auto name = "map_captured_reference_fields_g";

        static Port<TSD<Str, CapturedMapBundle>> compose(
            Wiring &w, Port<TSD<Str, TS<Bool>>> statuses,
            Port<TSD<Str, TS<Bool>>> rejects, Port<TSS<Str>> keys)
        {
            return wire<stdlib::map_>(
                       w, fn<CombineCapturedMapFieldsG>(),
                       stdlib::pass_through(statuses),
                       stdlib::pass_through(rejects), arg<"__keys__">(keys))
                .as<TSD<Str, CapturedMapBundle>>();
        }
    };

    /** A typed graph whose public C++ return type is TSB, while its actual
        terminal is the REF[TSB] produced by a dynamic TSD lookup. */
    struct LookupMappedBundleG
    {
        static constexpr auto name = "lookup_mapped_bundle_g";

        static Port<LookupMappedBundle> compose(
            Wiring &w, Port<TS<Str>> lookup,
            Port<TSD<Str, LookupMappedBundle>> values)
        {
            return wire<stdlib::getitem_>(w, values, lookup)
                .as<LookupMappedBundle>();
        }
    };

    struct MapLookupMappedBundleG
    {
        static constexpr auto name = "map_lookup_mapped_bundle_g";

        static Port<TS<Int>> compose(
            Wiring &w, Port<TSD<Str, TS<Str>>> lookups,
            Port<TSD<Str, LookupMappedBundle>> values)
        {
            auto mapped = wire<stdlib::map_>(
                w, fn<LookupMappedBundleG>(), lookups,
                stdlib::pass_through(values));
            if (mapped.erased().schema !=
                ts_type<TSD<Str, REF<LookupMappedBundle>>>())
            {
                throw std::logic_error(
                    "map_ erased the typed graph's REF[TSB] terminal");
            }
            auto selected = wire<stdlib::getitem_>(w, mapped, Str{"left"})
                                .as<REF<LookupMappedBundle>>();
            return wire<stdlib::getattr_>(w, selected, Str{"value"})
                .as<TS<Int>>();
        }
    };

    struct RemovedLookupCountNode
    {
        static constexpr auto name = "removed_lookup_count";

        static void eval(In<"values", TSD<Str, REF<LookupMappedBundle>>> values,
                         In<"source", TSD<Str, LookupMappedBundle>>,
                         Out<TS<Int>> out)
        {
            Int count{0};
            for ([[maybe_unused]] const ValueView &key : values.removed_keys())
            {
                ++count;
            }
            out.set(count);
        }
    };

    struct MapLookupRemovalCountG
    {
        static constexpr auto name = "map_lookup_removal_count_g";

        static Port<TS<Int>> compose(
            Wiring &w, Port<TSD<Str, TS<Str>>> lookups,
            Port<TSD<Str, LookupMappedBundle>> values)
        {
            auto mapped = wire<stdlib::map_>(
                w, fn<LookupMappedBundleG>(), lookups,
                stdlib::pass_through(values));
            return wire<RemovedLookupCountNode>(w, mapped, values).as<TS<Int>>();
        }
    };

    struct ExplicitKeySetMapG
    {
        static constexpr auto name = "explicit_key_set_map_g";

        static Port<TSD<Str, TSS<Int>>> compose(Wiring &w, Port<TSS<Str>> keys,
                                                Port<TSD<Str, TSS<Int>>> values)
        {
            return wire<stdlib::map_>(w, fn<IdentitySetG>(), values,
                                      arg<"__keys__">(keys))
                .as<TSD<Str, TSS<Int>>>();
        }
    };

    struct ExplicitKeySetMapContainsG
    {
        static constexpr auto name = "explicit_key_set_map_contains_g";

        static Port<TS<Bool>> compose(Wiring &w, Port<TSS<Str>> keys,
                                      Port<TSD<Str, TSS<Int>>> values)
        {
            auto mapped = ExplicitKeySetMapG::compose(w, keys, values);
            auto selected = wire<stdlib::getitem_>(w, mapped, Str{"a"}).as<TSS<Int>>();
            return wire<stdlib::contains_>(w, selected, Int{1}).as<TS<Bool>>();
        }
    };

    struct ExplicitKeySetMapIsEmptyG
    {
        static constexpr auto name = "explicit_key_set_map_is_empty_g";

        static Port<TS<Bool>> compose(Wiring &w, Port<TSS<Str>> keys,
                                      Port<TSD<Str, TSS<Int>>> values)
        {
            auto mapped = ExplicitKeySetMapG::compose(w, keys, values);
            auto selected = wire<stdlib::getitem_>(w, mapped, Str{"a"}).as<TSS<Int>>();
            return wire<stdlib::is_empty>(w, selected).as<TS<Bool>>();
        }
    };

    struct ExplicitKeySetMapNotG
    {
        static constexpr auto name = "explicit_key_set_map_not_g";

        static Port<TS<Bool>> compose(Wiring &w, Port<TSS<Str>> keys,
                                      Port<TSD<Str, TSS<Int>>> values)
        {
            auto mapped = ExplicitKeySetMapG::compose(w, keys, values);
            auto selected = wire<stdlib::getitem_>(w, mapped, Str{"a"}).as<TSS<Int>>();
            return wire<stdlib::not_>(w, selected).as<TS<Bool>>();
        }
    };

    struct LookupLateMappedIdentityG
    {
        static constexpr auto name = "lookup_late_mapped_identity_g";

        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Str>> keys,
                                     Port<TSD<Str, TS<Int>>> values)
        {
            auto mapped = wire<stdlib::map_>(w, fn<IdentityG>(), values,
                                             arg<"__keys__">(keys))
                              .as<TSD<Str, TS<Int>>>();
            return wire<stdlib::getitem_>(w, mapped, Str{"key"}).as<TS<Int>>();
        }
    };

    struct ChainedLateMappedIdentityG
    {
        static constexpr auto name = "chained_late_mapped_identity_g";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSS<Str>> keys,
                                                Port<TSD<Str, TS<Int>>> values)
        {
            auto first = wire<stdlib::map_>(w, fn<IdentityG>(), values,
                                            arg<"__keys__">(keys))
                             .as<TSD<Str, TS<Int>>>();
            return wire<stdlib::map_>(w, fn<AddOneG>(), first,
                                      arg<"__keys__">(keys))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct ReducedChainedLateMappedIdentityG
    {
        static constexpr auto name = "reduced_chained_late_mapped_identity_g";

        struct SumG
        {
            static constexpr auto name = "reduced_chained_late_mapped_sum_g";

            static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> lhs,
                                         Port<TS<Int>> rhs)
            {
                using namespace hgraph::stdlib::syntax;
                return (lhs + rhs).as<TS<Int>>();
            }
        };

        static Port<TS<Int>> compose(Wiring &w, Port<TSS<Str>> keys,
                                     Port<TSD<Str, TS<Int>>> values)
        {
            auto mapped = ChainedLateMappedIdentityG::compose(w, keys, values);
            return wire<stdlib::reduce_>(w, fn<SumG>(), mapped, Int{0})
                .as<TS<Int>>();
        }
    };

    using IfIntRefBundle = UnNamedTSB<Field<"true", REF<TS<Int>>>,
                                      Field<"false", REF<TS<Int>>>>;

    struct EvenOrEmptyG
    {
        static constexpr auto name = "even_or_empty_g";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            auto even = ((ts % Int{2}) == Int{0}).as<TS<Bool>>();
            auto routed = wire<stdlib::if_, IfIntRefBundle>(w, even, ts).as<IfIntRefBundle>();
            return wire<stdlib::getitem_>(w, routed, Str{"true"}).as<TS<Int>>();
        }
    };

    struct FilterMappedEvenGraph
    {
        static constexpr auto name = "filter_mapped_even_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Bool>> condition,
                                               Port<TSD<Str, TS<Int>>> ts)
        {
            auto mapped = wire<stdlib::map_, TSD<Str, TS<Int>>>(w, fn<EvenOrEmptyG>(), ts);
            return wire<stdlib::filter_>(w, condition, mapped).as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapEvenOrEmptyGraph
    {
        static constexpr auto name = "map_even_or_empty_graph";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> ts)
        {
            return wire<stdlib::map_, TSD<Str, TS<Int>>>(w, fn<EvenOrEmptyG>(), ts);
        }
    };

    struct ConstLeftDict
    {
        static constexpr auto             name = "const_left_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({{Str{"a"}, Int{1}}, {Str{"b"}, Int{2}}}));
        }
    };

    struct ConstRightDict
    {
        static constexpr auto             name = "const_right_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({{Str{"b"}, Int{20}}, {Str{"c"}, Int{30}}}));
        }
    };

    struct NeverDictNode
    {
        static constexpr auto name = "never_dict";
        static void eval(Out<TSD<Str, TS<Int>>>) {}
    };

    struct NoDict
    {
        static constexpr auto             name = "no_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w) { return wire<NeverDictNode>(w); }
    };

    struct MapSwitchedDictGraph
    {
        static constexpr auto             name = "map_switched_dict_graph";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Str>> select)
        {
            auto source = wire<stdlib::switch_>(
                              w, select,
                              stdlib::switch_cases({{Value{Str{"left"}}, fn<ConstLeftDict>()},
                                                     {Value{Str{"right"}}, fn<ConstRightDict>()},
                                                     {Value{Str{"none"}}, fn<NoDict>()}}))
                              .as<TSD<Str, TS<Int>>>();
            return wire<stdlib::map_>(w, fn<AddOneG>(), source).as<TSD<Str, TS<Int>>>();
        }
    };

    struct ConstTenOffset
    {
        static constexpr auto name = "const_ten_offset";
        static Port<TS<Int>>  compose(Wiring &w) { return wire<stdlib::const_, TS<Int>>(w, Int{10}); }
    };

    struct ConstHundredOffset
    {
        static constexpr auto name = "const_hundred_offset";
        static Port<TS<Int>>  compose(Wiring &w) { return wire<stdlib::const_, TS<Int>>(w, Int{100}); }
    };

    struct MapBroadcastRepointGraph
    {
        static constexpr auto             name = "map_broadcast_repoint_graph";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                               Port<TS<Str>> select,
                                               Port<TSD<Str, TS<Int>>> source)
        {
            auto offset = wire<stdlib::switch_>(
                              w, select,
                              stdlib::switch_cases({{Value{Str{"ten"}}, fn<ConstTenOffset>()},
                                                     {Value{Str{"hundred"}}, fn<ConstHundredOffset>()}}))
                              .as<TS<Int>>();
            return wire<stdlib::map_>(w, fn<AddOffsetG>(), source, offset)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    // A stateful NODE function: counts its element's ticks (per-key isolation
    // and fresh-rebuild checks).
    struct CounterNode
    {
        static constexpr auto name = "tick_counter";
        static void eval(In<"ts", TS<Int>>, State<Int> count, Out<TS<Int>> out)
        {
            count.set(count.get() + 1);
            out.set(count.get());
        }
    };

    struct MapActiveCountRecorderTag
    {
    };

    void wire_map_active_count_recorder(Wiring &w,
                                        const WiringPortRef &map_output,
                                        std::span<const WiringPortRef> triggers,
                                        std::vector<std::size_t> &counts,
                                        std::vector<std::size_t> *constructed_counts = nullptr,
                                        std::vector<NestedLifecycleSnapshot> *lifecycle = nullptr,
                                        std::vector<std::size_t> *slot_block_counts = nullptr)
    {
        std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
        fields.reserve(1 + triggers.size());
        fields.emplace_back("map", map_output.schema);
        for (std::size_t i = 0; i < triggers.size(); ++i)
        {
            fields.emplace_back("trigger" + std::to_string(i), triggers[i].schema);
        }
        const auto *input_schema = TypeRegistry::instance().un_named_tsb(fields);

        std::vector<TSEndpointSchema> endpoint_fields;
        endpoint_fields.reserve(fields.size());
        endpoint_fields.push_back(TSEndpointSchema::peered(map_output.schema));
        for (const WiringPortRef &trigger : triggers)
        {
            endpoint_fields.push_back(TSEndpointSchema::peered(trigger.schema));
        }

        NodeTypeMetaData meta;
        meta.display_name = "map_active_count_recorder";
        meta.input_schema = input_schema;
        meta.node_kind    = NodeKind::Sink;
        meta.valid_inputs = std::vector<std::size_t>{};

        NodeCallbacks callbacks;
        callbacks.evaluate = [&counts, constructed_counts, lifecycle, slot_block_counts](const NodeView &view, DateTime) {
            auto graph = view.graph();
            for (std::size_t i = 0; i < graph.node_count(); ++i) {
                auto node = graph.node_at(i);
                if (node.is<MapNodeView>()) {
                    auto map = node.as<MapNodeView>();
                    counts.push_back(map.active_count());
                    if (constructed_counts != nullptr) { constructed_counts->push_back(map.child_graph_count()); }
                    if (lifecycle != nullptr) { lifecycle->push_back(NestedLifecycleCounters::snapshot()); }
                    return;
                }
                if (node.is<TslMapNodeView>()) {
                    auto map = node.as<TslMapNodeView>();
                    if (!map.child_graphs_use_in_place_storage()) {
                        throw std::logic_error("dynamic TSL map child graph is not stored in place");
                    }
                    counts.push_back(map.active_count());
                    if (constructed_counts != nullptr) { constructed_counts->push_back(map.child_graph_count()); }
                    if (slot_block_counts != nullptr) { slot_block_counts->push_back(map.child_slot_block_count()); }
                    return;
                }
            }
            throw std::logic_error("map_active_count_recorder could not find a map node");
        };

        NodeBuilder builder = NodeBuilder::native(std::move(meta), std::move(callbacks),
                                                  TSEndpointSchema::non_peered(input_schema, std::move(endpoint_fields)));

        std::vector<WiringPortRef> inputs;
        inputs.reserve(1 + triggers.size());
        inputs.push_back(map_output);
        inputs.insert(inputs.end(), triggers.begin(), triggers.end());
        static_cast<void>(w.add_node(std::type_index(typeid(MapActiveCountRecorderTag)), std::move(builder),
                                     std::span<const WiringPortRef>{inputs.data(), inputs.size()}, Value{}));
    }

// ---- hgraph#2359: a reference published after its key appears ----
inline std::vector<std::string> late_events;

struct LateRef {
  static constexpr auto name = "late_ref";
  static void eval(In<"key", TS<Int>> key, In<"v", REF<TS<Int>>> v, In<"t", TS<Int>> t, Out<REF<TS<Int>>> out) {
    if (key.value() == 2 || t.value() >= 3) { out.apply(v.base().value()); }
  }
};

struct LateG {
  static constexpr auto name = "late_g";
  static Port<REF<TS<Int>>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, NamedPort<"v", TS<Int>> v) {
    return wire<LateRef>(w, key, v, v);
  }
};

struct LateChild {
  static constexpr auto name = "late_child";
  static void eval(In<"key", TS<Int>> key, In<"v", TS<Int>, InputValidity::Unchecked> v, State<Int> k) {
    k.set(key.value());
    late_events.push_back(std::to_string(key.value()) + "=" + (v.valid() ? std::to_string(v.value()) : "unset"));
  }
  static void stop(State<Int> k) { late_events.push_back("stop " + std::to_string(k.get())); }
};

struct LateKeys {
  static constexpr auto name = "late_keys";
  static void eval(In<"k", TSS<Int>, InputValidity::Unchecked> k) {
    std::string e = "keys";
    for (Int a : k.added()) { e += " +" + std::to_string(a); }
    for (Int r : k.removed()) { e += " -" + std::to_string(r); }
    late_events.push_back(e);
  }
};

struct LateInner {
  static constexpr auto name = "late_inner";
  static void compose(Wiring &w, Port<TSD<Int, TS<Int>>> d) {
    wire<LateKeys>(w, Port<TSS<Int>>{w, subgraph_wiring_detail::tsd_key_set_ref(d.erased())});
    wire<stdlib::map_sink_>(w, fn<LateChild>(), d);
  }
};

struct LateMapG {
  static constexpr auto name = "late_map_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> source) {
    nested_<LateInner>(w, wire<stdlib::map_>(w, fn<LateG>(), source).as<TSD<Int, TS<Int>>>());
    return source;
  }
};

struct LateRefBranch {
  static constexpr auto name = "late_ref_branch";
  static Port<TSD<Int, REF<TS<Int>>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> source) {
    return wire<stdlib::map_>(w, fn<LateG>(), source).as<TSD<Int, REF<TS<Int>>>>();
  }
};

struct LateSwitchG {
  static constexpr auto name = "late_switch_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> source) {
    nested_<LateInner>(w, wire<stdlib::switch_>(w, wire<stdlib::const_, TS<Int>>(w, Int{1}),
                                                stdlib::switch_cases({{Value{Int{1}}, fn<LateRefBranch>()}}), source)
                              .as<TSD<Int, TS<Int>>>());
    return source;
  }
};
}  // namespace

TEST_CASE("map_: keys add, update, and remove drive per-key children and the TSD output")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>>(
                     fn<AddOneG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                                   dict_delta<Str, TS<Int>>({}, {"b"s})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 11}}),
                               dict_delta<Str, TS<Int>>({}, {"b"s})));
}

TEST_CASE("map_: component checkpoints restore untouched keys and per-key state", "[checkpoint]")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> checkpoint;
    std::size_t commits = 0;
    configure_component_recovery(context.state().view(), ComponentRecoveryConfig{
        .component_id = "mapped_strategy",
        .load = [&] { return checkpoint; },
        .commit = [&](const ComponentCheckpoint &image) { checkpoint = image; ++commits; },
    });

    const DateTime second_start = MIN_ST + 2 * MIN_TD;
    const DateTime third_start = second_start + 3 * MIN_TD;
    CHECK_OUTPUT(
        eval_node_with_options<CheckpointMapHarness>(
            {.start_time = MIN_ST, .end_time = second_start},
            values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 10}}),
                          dict_delta<Str, TS<Int>>({{"a"s, 2}}))),
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 10}}),
                      dict_delta<Str, TS<Int>>({{"a"s, 3}})));
    REQUIRE(checkpoint.has_value());
    CHECK(commits == 1);
    bool captured_membership = false;
    for (const auto &node : checkpoint->graph.nodes)
    {
        if (!node.custom.children.empty())
        {
            CHECK(node.custom.children.size() == 2);
            captured_membership = true;
        }
    }
    REQUIRE(captured_membership);

    CHECK_OUTPUT(
        eval_node_with_options<CheckpointMapHarness>(
            {.start_time = second_start, .end_time = third_start},
            values<Value>(none, dict_delta<Str, TS<Int>>({{"b"s, 1}}),
                          dict_delta<Str, TS<Int>>({}, {"a"s}))),
        values<Value>(none, dict_delta<Str, TS<Int>>({{"b"s, 11}}),
                      dict_delta<Str, TS<Int>>({}, {"a"s})));
    CHECK(commits == 2);

    // Removal at the previous cut must not resurrect a's old accumulator;
    // b remains present even though only a is supplied on this run's first tick.
    CHECK_OUTPUT(
        eval_node_with_options<CheckpointMapHarness>(
            {.start_time = third_start, .end_time = third_start + 2 * MIN_TD},
            values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 5}}),
                          dict_delta<Str, TS<Int>>({{"b"s, 2}}))),
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 5}}),
                      dict_delta<Str, TS<Int>>({{"b"s, 13}})));
    CHECK(commits == 3);

    for (auto &node : checkpoint->graph.nodes)
    {
        if (!node.custom.children.empty())
        {
            node.custom.children.front().slot = KeySlotStore::npos;
            break;
        }
    }
    const DateTime fourth_start = third_start + 2 * MIN_TD;
    CHECK_THROWS_WITH(
        eval_node_with_options<CheckpointMapHarness>(
            {.start_time = fourth_start, .end_time = fourth_start + MIN_TD}, values<Value>(none)),
        Catch::Matchers::ContainsSubstring("map child slot or key is inconsistent"));
    CHECK(commits == 3);
}

TEST_CASE("map_: failed removal and final stop clean every child without committing", "[checkpoint]")
{
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> checkpoint;
    std::size_t commits{};
    configure_component_recovery(context.state().view(), {
        .component_id = "mapped-stop-strategy", .load = [&] { return checkpoint; },
        .commit = [&](const auto &image) { checkpoint = image; ++commits; }});
    CHECK_OUTPUT(eval_node_with_options<CheckpointMapStopHarness>(
        {.start_time = MIN_ST, .end_time = MIN_ST + MIN_TD},
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}}))),
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}})));
    REQUIRE(checkpoint);
    const auto previous_cut = checkpoint->cut;
    checkpoint_map_stops.clear();
    auto failed_input = values<Value>(dict_delta<Str, TS<Int>>({{"a"s, -1}, {"b"s, -2}}));
    SECTION("at final stop") {}
    SECTION("while removing two failed children")
    {
        failed_input.push_back(dict_delta<Str, TS<Int>>({}, {"a"s, "b"s}));
    }
    const auto next_start = MIN_ST + MIN_TD;
    CHECK_THROWS_WITH(eval_node_with_options<CheckpointMapStopHarness>(
        {.start_time = next_start, .end_time = next_start + MIN_TD * static_cast<Int>(failed_input.size())},
        failed_input), Catch::Matchers::ContainsSubstring("keyed map child stop failed"));
    CHECK(commits == 1);
    CHECK(checkpoint->cut == previous_cut);
    std::sort(checkpoint_map_stops.begin(), checkpoint_map_stops.end());
    CHECK(checkpoint_map_stops == std::vector<Str>{"a", "b", "c"});
    CHECK_OUTPUT(eval_node_with_options<CheckpointMapStopHarness>(
        {.start_time = next_start, .end_time = next_start + MIN_TD},
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 4}}))),
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 4}})));
    CHECK(commits == 2);
}

TEST_CASE("map_: a typed child is compiled once while wiring")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    counted_map_child_wirings = 0;
    Wiring wiring{WiringKind::SubGraph};
    Port<TSD<Str, TS<Int>>> values{
        wiring,
        WiringPortRef::boundary_source(0, {}, ts_type<TSD<Str, TS<Int>>>()),
    };

    static_cast<void>(wire<stdlib::map_>(
        wiring, fn<CountedMapChildG>(), values));

    CHECK(counted_map_child_wirings == 1);
}

TEST_CASE("mapped key sources expose their exact Output role record")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *key_schema = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_key = registry.ts(key_schema);
    Value key{std::int32_t{17}};
    const auto time = MIN_ST + TimeDelta{17};

    runtime_detail::MappedKeySource source;
    source.bind(*ts_key, key, time);
    auto view = source.view(time);
    const auto type = view.type_ref();

    REQUIRE(view.bound());
    REQUIRE(view.storage_type().record() == type.record());
    REQUIRE(type);
    REQUIRE(type.valid());
    REQUIRE(type.record()->role == TypeRole::Output);
    REQUIRE(type.schema() == ts_key);
    REQUIRE(type.plan() == &MemoryUtils::plan_for<runtime_detail::MappedKeySourceStorage>());
    REQUIRE(type.ops() == view.storage_type().ops());
    REQUIRE(view.handle().type_ref() == type);
    REQUIRE(view.valid());
    REQUIRE(view.modified());
    REQUIRE(view.value().checked_as<std::int32_t>() == 17);
    REQUIRE(view.delta_value().checked_as<std::int32_t>() == 17);
}

TEST_CASE("mapped key source teardown invalidates passive and active direct inputs")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *ts_key = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    Value key{std::int32_t{17}};
    const auto time = MIN_ST + TimeDelta{17};

    for (const bool active : {false, true})
    {
        CAPTURE(active);
        TSInput input{
            TSInputBuilderFactory::checked_builder_for(*ts_key, TSEndpointSchema::peered(ts_key))};
        MappedLifetimeNotifier scheduling;
        auto in = input.view(&scheduling, time);
        std::optional<runtime_detail::MappedKeySource> source;
        source.emplace();
        source->bind(*ts_key, key, time);
        in.bind_output(source->view(time));
        if (active) { in.make_active(); }

        REQUIRE(in.bound());
        REQUIRE(in.active() == active);
        REQUIRE(source->view(time).data_view().observer_count() == 1);
        scheduling.notifications.clear();

        source.reset();
        REQUIRE_FALSE(in.bound());
        REQUIRE(in.active() == active);
        REQUIRE(scheduling.notifications.empty());
    }
}

TEST_CASE("mapped key source has no observers after input-first teardown")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *ts_key = registry.ts(registry.register_scalar<std::int32_t>("int32"));
    Value key{std::int32_t{23}};
    const auto time = MIN_ST + TimeDelta{23};
    runtime_detail::MappedKeySource source;
    source.bind(*ts_key, key, time);

    for (const bool active : {false, true})
    {
        CAPTURE(active);
        {
            TSInput input{
                TSInputBuilderFactory::checked_builder_for(*ts_key, TSEndpointSchema::peered(ts_key))};
            MappedLifetimeNotifier scheduling;
            auto in = input.view(&scheduling, time);
            in.bind_output(source.view(time));
            if (active) { in.make_active(); }
            REQUIRE(source.view(time).data_view().observer_count() == 1);
        }
        REQUIRE(source.view(time).data_view().observer_count() == 0);
    }
}

TEST_CASE("map_: each key owns an isolated child instance (independent state)")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // a ticks twice, b once: the counters do not share state.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>>(
                     fn<CounterNode>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 5}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 2}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 1}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 2}})));
}

TEST_CASE("map_: the function may consume the key as its first argument")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Int, TS<Int>>>(
                     fn<AddKeyG>(),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                                   dict_delta<Int, TS<Int>>({{2, 200}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 11}, {2, 22}}),
                               dict_delta<Int, TS<Int>>({{2, 202}})));
}

TEST_CASE("map_: a declared key argument may be unused by the compiled child")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Int, TS<Int>>>(
                     fn<UnusedKeyG>(),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                                   dict_delta<Int, TS<Int>>({{2, 200}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                               dict_delta<Int, TS<Int>>({{2, 200}})));
}

TEST_CASE("map_: sink children follow keyed lifecycle without allocating an output")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    mapped_sink_values.clear();
    mapped_sink_starts = 0;
    mapped_sink_stops  = 0;

    const auto inputs = values<Value>(
        dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
        dict_delta<Int, TS<Int>>({{2, 200}}),
        dict_delta<Int, TS<Int>>({}, {1}),
        dict_delta<Int, TS<Int>>({{1, 7}}));
    CHECK_OUTPUT(eval_node<MapSinkGraph>(inputs), inputs);
    CHECK(mapped_sink_values ==
          std::vector<std::pair<Int, Int>>{{1, 10}, {2, 20}, {2, 200}, {1, 7}});
    CHECK(mapped_sink_starts == 3);
    CHECK(mapped_sink_stops == 3);
}

TEST_CASE("map_: a key-only sink map takes its key type from explicit __keys__")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    mapped_key_sink_values.clear();

    const auto inputs = values<Value>(set_delta<Int>({1, 2}, {}),
                                      set_delta<Int>({}, {1}),
                                      set_delta<Int>({3}, {}));
    CHECK_OUTPUT(eval_node<MapKeySinkGraph>(inputs), inputs);
    CHECK(mapped_key_sink_values == std::vector<Int>{1, 2, 3});
}

TEST_CASE("map_: a broadcast argument binds whole to every child")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // The offset re-tick re-evaluates every child with its held element.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>>(
                     fn<AddOffsetG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 5}}),
                                   none),
                     values<Int>(100, none, 200))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 101}, {"b"s, 102}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 105}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 205}, {"b"s, 202}})));
}

TEST_CASE("map_: a trailing scalar argument promotes to a broadcast const source")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<MapScalarOffsetG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 101}, {"b"s, 102}})));
}

TEST_CASE("map_: a broadcast source re-point refreshes existing child bindings")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<MapBroadcastRepointGraph>(
                     values<Str>(Str{"ten"}, Str{"hundred"}),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none)),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 11}, {"b"s, 12}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 101}, {"b"s, 102}})));
}

TEST_CASE("map_: a removed key re-added later gets a fresh child instance")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>>(
                     fn<CounterNode>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 2}}),
                                   dict_delta<Str, TS<Int>>({}, {"a"s}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 3}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 2}}),
                               dict_delta<Str, TS<Int>>({}, {"a"s}),
                               dict_delta<Str, TS<Int>>({{"a"s, 1}})));
}

TEST_CASE("map_: a mapped source retarget reconciles keys and clears when the input goes invalid")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<MapSwitchedDictGraph>(
                     values<Str>(Str{"left"}, Str{"right"}, Str{"none"})),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                               dict_delta<Str, TS<Int>>({{"b"s, 21}, {"c"s, 31}}, {"a"s}),
                               dict_delta<Str, TS<Int>>({}, {"b"s, "c"s})));
}

TEST_CASE("map_: unnamed arity-plus-one function does not consume the key")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // AddOffsetG has two ordinary TS inputs. Its first parameter is not named
    // "key", so one supplied TSD leaves a func parameter missing instead of
    // treating the Int map key as input 0.
    REQUIRE_THROWS_AS((eval_node<stdlib::map_, TSD<Int, TS<Int>>>(
                          fn<AddOffsetG>(),
                          values<Value>(dict_delta<Int, TS<Int>>({{1, 10}})))),
                      OperatorResolutionError);
}

TEST_CASE("map_: a pass-through child output forwards the mapped element")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>>(
                     fn<IdentityG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                                   dict_delta<Str, TS<Int>>({}, {"b"s})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                               dict_delta<Str, TS<Int>>({}, {"b"s})));
}

TEST_CASE("map_: EMPTY-REF child outputs remove once and can become valid again")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapEvenOrEmptyGraph>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                                   dict_delta<Str, TS<Int>>({{"b"s, 4}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 6}}),
                                   dict_delta<Str, TS<Int>>({}, {"b"s}),
                                   dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                                   dict_delta<Str, TS<Int>>({}, {"a"s})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}}),
                               dict_delta<Str, TS<Int>>({{"b"s, 4}}),
                               dict_delta<Str, TS<Int>>({}, {"a"s}),
                               dict_delta<Str, TS<Int>>({{"a"s, 6}}),
                               dict_delta<Str, TS<Int>>({}, {"b"s}),
                               dict_delta<Str, TS<Int>>({}, {"a"s}),
                               dict_delta<Str, TS<Int>>({})));
}

TEST_CASE("map_: EMPTY-REF child removals propagate through a filtered map")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<FilterMappedEvenGraph>(
                     values<Bool>(true, false, none, true),
                     values<Value>(
                         dict_delta<Str, TS<Int>>({{"1"s, 2}, {"2"s, 3}, {"3"s, 4},
                                                           {"4"s, 5}, {"5"s, 6}, {"6"s, 7},
                                                           {"7"s, 8}, {"8"s, 9}, {"9"s, 10}}),
                         none,
                         dict_delta<Str, TS<Int>>({{"1"s, 2}, {"5"s, 6}, {"7"s, 8}, {"9"s, 10}},
                                                  {"2"s, "3"s, "4"s, "6"s, "8"s}),
                         dict_delta<Str, TS<Int>>({{"1"s, 1}}),
                         none,
                         dict_delta<Str, TS<Int>>({}, {"1"s}))),
                 values<Value>(
                     dict_delta<Str, TS<Int>>({{"1"s, 2}, {"3"s, 4}, {"5"s, 6},
                                                       {"7"s, 8}, {"9"s, 10}}),
                     none,
                     none,
                     // Reopen hands back the COMPLETE live state: 5/7/9 are
                     // republished though they did not change while shut
                     // (issue #812). Released hgraph traces exactly
                     // {5: 6, 7: 8, 9: 10, 3: REMOVE} here. The extra "1" in
                     // removed is the one deviation this note still covers --
                     // upstream never removes a key that went invalid, and
                     // its own test calls that a feature needing re-thinking.
                     dict_delta<Str, TS<Int>>({{"5"s, 6}, {"7"s, 8}, {"9"s, 10}},
                                              {"1"s, "3"s}),
                     none,
                     none));
}

// ---------------------------------------------------------------------------
// map_ over a fixed-size TSL: a wiring-time expansion (Python _map_no_index)
// — one inline application of func per index, key = the Int index, output a
// structural TSL. No runtime node.
// ---------------------------------------------------------------------------

TEST_CASE("map_ over TSL: applies func per index, partial ticks stay element-wise")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSL<TS<Int>, 3>>(
                     fn<AddOneG>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3}),
                                   list_delta<TS<Int>>({none, 20, none})))),
                 values<Value>(list_delta<TS<Int>>({2, 3, 4}),
                               list_delta<TS<Int>>({none, 21, none})));
}

namespace
{
    struct DriveFixedEmpty
    {
        static constexpr auto name = "map_drive_fixed_empty";
        static void eval(hgraph::In<"step", hgraph::TS<hgraph::Int>> step, hgraph::DateTime now,
                         hgraph::Out<hgraph::TSL<hgraph::TS<hgraph::Int>, 0>> out)
        {
            if (step.value() == 0 || step.value() == 3)
            {
                out.base().data_view().begin_mutation(now).mark_empty_delta();
            }
            else if (step.value() == 2)
            {
                CHECK(out.base().begin_mutation(now).invalidate());
            }
        }
    };

    struct ValidGatedFixedEmptyConsumer
    {
        static constexpr auto name = "map_fixed_empty_valid_consumer";
        static void eval(hgraph::In<"items", hgraph::TSL<hgraph::TS<hgraph::Int>, 0>> items,
                         hgraph::In<"step", hgraph::TS<hgraph::Int>> step,
                         hgraph::Out<hgraph::TS<hgraph::Int>> out)
        {
            CHECK(items.valid());
            CHECK(items.size() == 0);
            out.set(step.value() * 10 + (items.modified() ? 1 : 0));
        }
    };

    struct MappedFixedEmptyConsumerG
    {
        static constexpr auto name = "map_fixed_empty_consumer_g";
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(hgraph::Wiring &w,
                                                             hgraph::Port<hgraph::TS<hgraph::Int>> step)
        {
            auto source = hgraph::wire<DriveFixedEmpty>(w, step);
            auto mapped = hgraph::wire<hgraph::stdlib::map_>(w, hgraph::fn<AddOneG>(), source)
                              .as<hgraph::TSL<hgraph::TS<hgraph::Int>, 0>>();
            return hgraph::wire<ValidGatedFixedEmptyConsumer>(w, mapped, step);
        }
    };
}  // namespace

TEST_CASE("map_ over TSL: a fixed-empty input propagates validity, stays quiet on repeat, and propagates invalidation")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto empty = list_delta<TS<Int>>({});
    // Non-lifted graph map_ over TSL<TS<Int>, 0>: publishes empty once, stays quiet on repeat.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSL<TS<Int>, 0>>(
                     fn<AddOneG>(), values<Value>(empty, empty, none))),
                 values<Value>(empty, none, none));

    // Lifted operator fast path over TSL<TS<Int>, 0> with a broadcast scalar.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSL<TS<Int>, 0>>(
                     fn<stdlib::add_>(), values<Value>(empty, empty), values<Int>(10, 20))),
                 values<Value>(empty, none));

    // Step 0: valid+modified (1); Step 1: still valid, unmodified (10);
    // Step 2: source invalidated -> mapped invalidated -> valid-gated consumer skipped (none);
    // Step 3: source re-published -> mapped valid+modified (31).
    CHECK_OUTPUT(eval_node<MappedFixedEmptyConsumerG>(values<Int>(0, 1, 2, 3)),
                 values<Int>(1, 10, none, 31));
}

TEST_CASE("map_ over TSL: the function may consume the Int index as its first argument")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSL<TS<Int>, 3>>(
                     fn<AddNdxG>(),
                     values<Value>(list_delta<TS<Int>>({10, 20, 30})))),
                 values<Value>(list_delta<TS<Int>>({10, 21, 32})));
}

TEST_CASE("map_ over TSL: a broadcast argument feeds every index")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSL<TS<Int>, 2>>(
                     fn<AddOffsetG>(),
                     values<Value>(list_delta<TS<Int>>({1, 2}), none),
                     values<Int>(100, 200))),
                 values<Value>(list_delta<TS<Int>>({101, 102}),
                               list_delta<TS<Int>>({201, 202})));
}

namespace
{
    // Two broadcast args: (element, offset1, offset2).
    struct AddTwoOffsetsG
    {
        static constexpr auto name = "add_two_offsets_g";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> ts, Port<TS<Int>> o1, Port<TS<Int>> o2)
        {
            using namespace hgraph::stdlib::syntax;
            return ((ts + o1).as<TS<Int>>() + o2).as<TS<Int>>();
        }
    };

    // TSL key + element + broadcast: the first parameter is named "ndx".
    struct KeyOffsetG
    {
        static constexpr auto name = "key_offset_g";
        static Port<TS<Int>>  compose(Wiring &, NamedPort<"ndx", TS<Int>> key, Port<TS<Int>> ts, Port<TS<Int>> offset)
        {
            using namespace hgraph::stdlib::syntax;
            return ((key + ts).as<TS<Int>>() + offset).as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("map_ over TSD: variadic broadcast arguments feed every child")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>>(
                     fn<AddTwoOffsetsG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none),
                     values<Int>(10, none),
                     values<Int>(100, 200))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 111}, {"b"s, 112}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 211}, {"b"s, 212}})));
}

TEST_CASE("merge over TSDs is per-key (map_ with a lifted variadic operator)")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // hgraph's merge_tsd: merge(tsd1, tsd2) == map_(merge, tsd1, tsd2) - the
    // union key set, per-key leftmost-modified value.
    CHECK_OUTPUT((eval_node<stdlib::merge, TSD<Str, TS<Int>>, TSD<Str, TS<Int>>>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}), none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"b"s, 6}}), dict_delta<Str, TS<Int>>({{"a"s, 9}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 6}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 9}})));   // leftmost MODIFIED wins
}

TEST_CASE("merge over TSDs falls back when the leading source removes a surviving key")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::merge, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                                   none,
                                   dict_delta<Int, TS<Int>>({}, {1}),
                                   none),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 5}, {3, 6}}),
                                   dict_delta<Int, TS<Int>>({{3, 8}, {2, 4}}),
                                   none,
                                   dict_delta<Int, TS<Int>>({}, {1})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}, {3, 6}}),
                               dict_delta<Int, TS<Int>>({{2, 4}, {3, 8}}),
                               dict_delta<Int, TS<Int>>({{1, 5}}),
                               dict_delta<Int, TS<Int>>({}, {1})));
}

TEST_CASE("variadic WiredFn compilation does not copy an active global-state seed")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    GlobalState seed;
    seed.view().set("configured", Value{Bool{true}});
    GlobalContext context{seed};

    const auto *element = schema_descriptor<TS<Int>>::ts_meta();
    std::array<const TSValueTypeMetaData *, 2> inputs{element, element};
    CompiledSubGraph compiled = fn<stdlib::merge>().compile(inputs);

    CHECK(compiled.output_schema == element);
    CHECK(compiled.graph_builder.global_state().size() == 0);
}

TEST_CASE("merge over NESTED TSDs recurses per key (embedding)")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    using Inner = TSD<Int, TS<Int>>;

    CHECK_OUTPUT((eval_node<stdlib::merge, TSD<Str, Inner>, TSD<Str, Inner>>(
                     values<Value>(dict_delta<Str, Inner>({{"a"s, dict_delta<Int, TS<Int>>({{1, 1}})}}), none),
                     values<Value>(dict_delta<Str, Inner>({{"a"s, dict_delta<Int, TS<Int>>({{2, 6}})}}), none))),
                 values<Value>(dict_delta<Str, Inner>({{"a"s, dict_delta<Int, TS<Int>>({{1, 1}, {2, 6}})}}), none));
}

TEST_CASE("map_ over TSL: ndx key plus broadcast")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSL<TS<Int>, 3>>(
                     fn<KeyOffsetG>(),
                     values<Value>(list_delta<TS<Int>>({10, 20, 30})),
                     values<Int>(100))),
                 values<Value>(list_delta<TS<Int>>({110, 121, 132})));
}

// ---------------------------------------------------------------------------
// Multi-multiplexed inputs: each TSD whose child parameter accepts its element
// demultiplexes by key — the live key set is the UNION; a key absent from one
// TSD leaves that child input invalid until it appears. Same-size TSLs
// multiplex per index in the TSL form.
// ---------------------------------------------------------------------------

namespace
{
    // Two multiplexed elements (both must be valid before it emits).
    struct AddPairG
    {
        static constexpr auto name = "add_pair_g";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            using namespace hgraph::stdlib::syntax;
            return (lhs + rhs).as<TS<Int>>();
        }
    };

    // Two multiplexed elements plus a broadcast offset.
    struct AddPairOffsetG
    {
        static constexpr auto name = "add_pair_offset_g";
        static Port<TS<Int>>  compose(Wiring &, Port<TS<Int>> lhs, Port<TS<Int>> rhs, Port<TS<Int>> offset)
        {
            using namespace hgraph::stdlib::syntax;
            return ((lhs + rhs).as<TS<Int>>() + offset).as<TS<Int>>();
        }
    };

    // Emits from the second mux and treats the first mux as optional. This
    // exposes lifecycle bugs where an invalidating mux must remove a key that
    // existed only in that mux while another mux remains valid.
    struct OptionalLeftRightNode
    {
        static constexpr auto name = "optional_left_right";

        static void eval(In<"lhs", TS<Int>, InputValidity::Unchecked> lhs,
                         In<"rhs", TS<Int>, InputValidity::Unchecked> rhs,
                         Out<TS<Int>> out)
        {
            if (!rhs.valid()) { return; }
            out.set((lhs.valid() ? lhs.value() : Int{0}) + rhs.value());
        }
    };

    struct OptionalLeftRightG
    {
        static constexpr auto name = "optional_left_right_g";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> lhs, Port<TS<Int>> rhs)
        {
            return wire<OptionalLeftRightNode>(w, lhs, rhs);
        }
    };

    struct ConstLeftOnlyDict
    {
        [[maybe_unused]] static constexpr auto name = "const_left_only_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({{Str{"left"}, Int{1}}}));
        }
    };

    struct ConstRightOnlyDict
    {
        static constexpr auto             name = "const_right_only_dict";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSD<Str, TS<Int>>>(
                w, stdlib::make_map<Str, Int>({{Str{"right"}, Int{7}}}));
        }
    };

    struct MapSecondMuxInvalidGraph
    {
        static constexpr auto             name = "map_second_mux_invalid_graph";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Str>> select)
        {
            auto left = wire<ConstLeftOnlyDict>(w);
            auto right = wire<stdlib::switch_>(
                             w, select,
                             stdlib::switch_cases({{Value{Str{"right"}}, fn<ConstRightOnlyDict>()},
                                                    {Value{Str{"none"}}, fn<NoDict>()}}))
                             .as<TSD<Str, TS<Int>>>();
            return wire<stdlib::map_>(w, fn<OptionalLeftRightG>(), left, right)
                .as<TSD<Str, TS<Int>>>();
        }
    };
}  // namespace

TEST_CASE("map_ over two TSDs: union key set, per-key pairing, absent keys stay pending")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // t0: union {a, b}; only a is in both -> {a: 11}; b waits for tsd2.
    // t1: b appears in tsd2 -> {b: 22}.
    // t2: a leaves tsd1 only -> a stays live in the union, nothing emits.
    // t3: a leaves tsd2 too -> the union drops a: child destroyed, key removed.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>, TSD<Str, TS<Int>>>(
                     fn<AddPairG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                                   none,
                                   dict_delta<Str, TS<Int>>({}, {"a"s}),
                                   none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                                   dict_delta<Str, TS<Int>>({{"b"s, 20}}),
                                   none,
                                   dict_delta<Str, TS<Int>>({}, {"a"s})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 11}}),
                               dict_delta<Str, TS<Int>>({{"b"s, 22}}),
                               none,
                               dict_delta<Str, TS<Int>>({}, {"a"s})));
}

TEST_CASE("map_ over two TSDs plus a broadcast: positions map straight onto func parameters")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>, TSD<Str, TS<Int>>>(
                     fn<AddPairOffsetG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 2}})),
                     values<Int>(100))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 103}})));
}

TEST_CASE("map_ removes keys from an invalidated mux while another mux remains valid")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(eval_node<MapSecondMuxInvalidGraph>(values<Str>(Str{"right"}, Str{"none"})),
                 values<Value>(dict_delta<Str, TS<Int>>({{"right"s, 7}}),
                               dict_delta<Str, TS<Int>>({}, {"right"s})));
}

TEST_CASE("map_ over two same-size TSLs: pairs multiplex per index")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSL<TS<Int>, 3>, TSL<TS<Int>, 3>>(
                     fn<AddPairG>(),
                     values<Value>(list_delta<TS<Int>>({1, 2, 3})),
                     values<Value>(list_delta<TS<Int>>({10, 20, 30})))),
                 values<Value>(list_delta<TS<Int>>({11, 22, 33})));
}

// ---------------------------------------------------------------------------
// Keyword arguments forward onto the mapped FUNCTION's parameters (Python's
// map_(func, **kwargs)): the function names its ports with NamedPort and the
// kwargs resolve by name, regardless of call order.
// ---------------------------------------------------------------------------

namespace
{
    struct NamedPairFn
    {
        static constexpr auto name = "named_pair_fn";
        static Port<TS<Int>>  compose(Wiring &, NamedPort<"lhs", TS<Int>> lhs, NamedPort<"rhs", TS<Int>> rhs)
        {
            using namespace hgraph::stdlib::syntax;
            return (lhs - rhs).as<TS<Int>>();
        }
    };

    struct NamedTsdThenTslFn
    {
        static constexpr auto name = "named_tsd_then_tsl_fn";
        static void eval(In<"lhs", TS<Int>> lhs, In<"rhs", TSL<TS<Int>, 2>> rhs, Out<TS<Int>> out)
        {
            if (lhs.valid() && rhs[0].valid() && rhs[1].valid())
            {
                out.set(lhs.value() + rhs[0].value() + rhs[1].value());
            }
        }
    };

    struct MapKwargsMixedCollectionGraph
    {
        static constexpr auto name = "map_kwargs_mixed_collection_graph";
        static void           compose(Wiring &w)
        {
            auto lhs = wire<stdlib::replay_impl, TSD<Str, TS<Int>>>(w, Str{"lhs"});
            auto rhs = wire<stdlib::replay_impl, TSL<TS<Int>, 2>>(w, Str{"rhs"});
            // Raw call order sees the TSL first, but func parameter order sees
            // the TSD first. The TSD kernel must win.
            wire<stdlib::dense_record_impl>(w, wire<stdlib::map_>(w, fn<NamedTsdThenTslFn>(),
                                                        arg<"rhs">(rhs), arg<"lhs">(lhs)),
                                  Str{"out"});
        }
    };
}  // namespace

TEST_CASE("map_: keyword arguments resolve onto the function's named ports")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // All-keyword call, deliberately rhs-first: names must win — lhs=a,
    // rhs=b, so x -> 10 - 3 = 7; y waits for b. (Schema template args follow
    // the sequences in CALL order: rhs first.)
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>, TSD<Str, TS<Int>>>(
                     fn<NamedPairFn>(),
                     arg<"rhs">(values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 3}}))),
                     arg<"lhs">(values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}, {"y"s, 100}}))))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 7}})));
}

TEST_CASE("map_: kwargs select the kernel from function parameter order")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    GraphBuilder gb = build_graph<MapKwargsMixedCollectionGraph>();
    set_replay_deltas(gb.global_state(), "lhs",
                      values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}})));
    set_replay_deltas(gb.global_state(), "rhs",
                      values<Value>(list_delta<TS<Int>>({1, 2})));

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 13}})));
}

// ---------------------------------------------------------------------------
// __keys__: an explicit TSS[K] key set drives the child lifecycle (Python's
// map_(func, ..., __keys__=tss)) — the multiplexed dicts only feed elements.
// ---------------------------------------------------------------------------

TEST_CASE("map_: __keys__ restricts the children to the explicit key set")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // tsd holds a, b, c but only a and c are in __keys__: b never maps.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>, TSS<Str>>(
                     fn<AddOneG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}})),
                     arg<"__keys__">(values<Value>(set_delta<Str>({"a"s, "c"s}, {}))))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"c"s, 4}})));
}

TEST_CASE("map_: __keys__ additions and removals drive the lifecycle, not the dict")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // t0: keys {a} -> only a maps. t1: keys add b (the dict held b all along:
    // the fresh child samples it). t2: keys remove a while the dict still has
    // it -> the output drops a.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>, TSS<Str>>(
                     fn<AddOneG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none, none),
                     arg<"__keys__">(values<Value>(set_delta<Str>({"a"s}, {}),
                                                   set_delta<Str>({"b"s}, {}),
                                                   set_delta<Str>({}, {"a"s}))))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}}),
                               dict_delta<Str, TS<Int>>({{"b"s, 3}}),
                               dict_delta<Str, TS<Int>>({}, {"a"s})));
}

TEST_CASE("map_: an independent key set keeps child state when its dictionary element is replaced")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Both inputs begin with key a. Only the dictionary removes it. When a
    // returns the same child must bind the new element and advance its counter.
    const auto source = values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                                      dict_delta<Str, TS<Int>>({}, {"a"s}),
                                      dict_delta<Str, TS<Int>>({{"a"s, 20}}));
    const auto keys = values<Value>(set_delta<Str>({"a"s}, {}), none, none);
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>, TSS<Str>>(
                     fn<CounterNode>(), source, arg<"__keys__">(keys))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}), none,
                               dict_delta<Str, TS<Int>>({{"a"s, 2}})));
}

TEST_CASE("map_: explicit keys do not publish an uninitialized collection child")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto populated =
        dict_delta<Str, TSS<Int>>({{"a"s, set_delta<Int>({1}, {})}});
    CHECK_OUTPUT(
        eval_node<ExplicitKeySetMapG>(
            values<Value>(set_delta<Str>({"a"s}, {}), none),
            values<Value>(none, populated)),
        values<Value>(dict_delta<Str, TSS<Int>>({}), populated));
}

TEST_CASE("map_: an unbound collection child stays silent through feature operators")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto keys = values<Value>(set_delta<Str>({"a"s}, {}), none);
    const auto populated =
        dict_delta<Str, TSS<Int>>({{"a"s, set_delta<Int>({1}, {})}});
    const auto source = values<Value>(none, populated);

    CHECK_OUTPUT(eval_node<ExplicitKeySetMapContainsG>(keys, source),
                 values<Bool>(none, true));
    CHECK_OUTPUT(eval_node<ExplicitKeySetMapIsEmptyG>(keys, source),
                 values<Bool>(none, false));
    CHECK_OUTPUT(eval_node<ExplicitKeySetMapNotG>(keys, source),
                 values<Bool>(none, false));
}

TEST_CASE("map_: removed children stop before their source slot erases")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    NestedLifecycleCounters::reset();

    std::vector<std::size_t> active_counts;
    std::vector<std::size_t> constructed_counts;
    std::vector<NestedLifecycleSnapshot> lifecycle;
    Wiring                   w;
    auto source = wire<stdlib::replay_impl, TSD<Str, TS<Int>>>(w, Str{"source"});
    auto keys   = wire<stdlib::replay_impl, TSS<Str>>(w, Str{"keys"});
    auto mapped = wire<stdlib::map_>(w, fn<NestedLifecycleNode>(), source, arg<"__keys__">(keys))
                      .as<TSD<Str, TS<Int>>>();

    const std::array<WiringPortRef, 2> triggers{keys.erased(), source.erased()};
    wire_map_active_count_recorder(w, mapped.erased(), triggers, active_counts,
                                   &constructed_counts, &lifecycle);

    GraphBuilder gb = std::move(w).finish();
    set_replay_deltas(
        gb.global_state(), "source",
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                      dict_delta<Str, TS<Int>>({{"a"s, 3}}),
                      dict_delta<Str, TS<Int>>({{"b"s, 4}}),
                      dict_delta<Str, TS<Int>>({{"b"s, 5}})));
    set_replay_deltas(gb.global_state(), "keys",
                      values<Value>(set_delta<Str>({"a"s}, {}),
                                    set_delta<Str>({"b"s}, {}),
                                    set_delta<Str>({}, {"a"s}),
                                    set_delta<Str>({}, {"b"s})));

    {
        GraphExecutorBuilder eb;
        eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
        GraphExecutorValue ex = eb.make_executor();
        ex.view().run();

        CHECK(lifecycle == std::vector<NestedLifecycleSnapshot>{
                               {1, 1, 1, 0, 0},
                               {2, 2, 2, 0, 0},
                               {2, 2, 2, 1, 0},
                               {2, 1, 2, 2, 1},
                           });
    }

    CHECK(active_counts == std::vector<std::size_t>{1, 2, 1, 0});
    CHECK(constructed_counts == std::vector<std::size_t>{1, 2, 2, 1});
    CHECK(NestedLifecycleCounters::snapshot() == NestedLifecycleSnapshot{2, 0, 2, 2, 2});
}

TEST_CASE("map_: __keys__ creates children for keys missing from the multiplexed dict")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    std::vector<std::size_t> counts;
    Wiring                   w;
    auto source = wire<stdlib::replay_impl, TSD<Str, TS<Int>>>(w, Str{"source"});
    auto keys   = wire<stdlib::replay_impl, TSS<Str>>(w, Str{"keys"});
    auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), source, arg<"__keys__">(keys))
                      .as<TSD<Str, TS<Int>>>();

    const std::array<WiringPortRef, 2> triggers{keys.erased(), source.erased()};
    wire_map_active_count_recorder(w, mapped.erased(), triggers, counts);

    GraphBuilder gb = std::move(w).finish();
    set_replay_deltas(gb.global_state(), "source", values<Value>(none));
    set_replay_deltas(gb.global_state(), "keys",
                      values<Value>(set_delta<Str>({"ghost"s}, {})));

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK(counts == std::vector<std::size_t>{1});
}

TEST_CASE("map_: keyed lookup follows a child that becomes valid after its slot is created")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<LookupLateMappedIdentityG>(
            values<Value>(set_delta<Str>({"key"s}, {}), none),
            values<Value>(none, dict_delta<Str, TS<Int>>({{"key"s, 42}}))),
        values<Int>(none, 42));
}

TEST_CASE("projected TSD lookup finds a concrete polymorphic base key")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const Value key = projected_lookup_key();
    CHECK_OUTPUT(
        eval_node<ProjectedPolymorphicKeyLookupG>(
            values<Value>(projected_lookup_factor_delta(key)),
            values<Value>(projected_lookup_dict_delta(key, Value{Float{100.0}}))),
        values<Float>(50.0));
}

TEST_CASE("map_: a typed graph preserves its keyed REF[TSB] terminal")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<MapLookupMappedBundleG>(
            values<Value>(dict_delta<Str, TS<Str>>(
                {{"left"s, "a"s}, {"right"s, "b"s}})),
            values<Value>(dict_delta<Str, LookupMappedBundle>(
                {{"a"s, tsb_delta<LookupMappedBundle>(Int{1}, Str{"one"})},
                 {"b"s, tsb_delta<LookupMappedBundle>(Int{2}, Str{"two"})}}))),
        values<Int>(1));
}

TEST_CASE("map_: a direct TSB child boundary can be dereferenced")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<MapDereferencedBundleG>(
            values<Value>(
                dict_delta<Str, DereferencedMappedBundle>(
                    {{"left"s,
                      tsb_delta<DereferencedMappedBundle>(Int{1})}}),
                dict_delta<Str, DereferencedMappedBundle>(
                    {{"left"s,
                      tsb_delta<DereferencedMappedBundle>(Int{2})}}),
                dict_delta<Str, DereferencedMappedBundle>(
                    {{"right"s,
                      tsb_delta<DereferencedMappedBundle>(Int{3})}}),
                dict_delta<Str, DereferencedMappedBundle>({}, {"left"s}))),
        values<Value>(
            dict_delta<Str, DereferencedMappedBundle>(
                {{"left"s,
                  tsb_delta<DereferencedMappedBundle>(Int{1})}}),
            dict_delta<Str, DereferencedMappedBundle>(
                {{"left"s,
                  tsb_delta<DereferencedMappedBundle>(Int{2})}}),
            dict_delta<Str, DereferencedMappedBundle>(
                {{"right"s,
                  tsb_delta<DereferencedMappedBundle>(Int{3})}}),
            dict_delta<Str, DereferencedMappedBundle>({}, {"left"s})));
}

TEST_CASE("map_: a structural TSB broadcast binds through a named child parameter")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<MapBundledKeywordParamsG>(
            values<Value>(
                dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}), none),
            values<Bool>(true, false), values<Int>(10, 5),
            values<Value>(set_delta<Str>({"a"s, "b"s}, {}), none)),
        values<Value>(
            dict_delta<Str, TS<Int>>({{"a"s, 12}, {"b"s, 13}}),
            dict_delta<Str, TS<Int>>({{"a"s, -3}, {"b"s, -2}})));
}

TEST_CASE("map_: a passive structural TSB broadcast materializes before child binding")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<MapPassiveBundledKeywordParamsG>(
            values<Value>(
                dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}})),
            values<Bool>(true, false), values<Int>(10, 5),
            values<Value>(set_delta<Str>({"a"s, "b"s}, {}), none)),
        values<Value>(
            dict_delta<Str, TS<Int>>({{"a"s, 12}, {"b"s, 13}}),
            dict_delta<Str, TS<Int>>({{"a"s, -1}, {"b"s, 0}})));
}

TEST_CASE("map_: a structural child preserves captured REF fields")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<MapCapturedReferenceFieldsG>(
            values<Value>(
                dict_delta<Str, TS<Bool>>({{"left"s, true}}),
                dict_delta<Str, TS<Bool>>({{"right"s, false}}),
                dict_delta<Str, TS<Bool>>({{"left"s, false}}),
                dict_delta<Str, TS<Bool>>({}, {"left"s})),
            values<Value>(
                dict_delta<Str, TS<Bool>>({{"left"s, false}}),
                dict_delta<Str, TS<Bool>>({{"right"s, true}}),
                none, none),
            values<Value>(
                set_delta<Str>({"left"s}, {}),
                set_delta<Str>({"right"s}, {}), none,
                set_delta<Str>({}, {"left"s}))),
        values<Value>(
            dict_delta<Str, CapturedMapBundle>(
                {{"left"s,
                  tsb_delta<CapturedMapBundle>(Bool{true}, Bool{false})}}),
            dict_delta<Str, CapturedMapBundle>(
                {{"right"s,
                  tsb_delta<CapturedMapBundle>(Bool{false}, Bool{true})}}),
            dict_delta<Str, CapturedMapBundle>(
                {{"left"s,
                  tsb_delta<CapturedMapBundle>(Bool{false}, std::nullopt)}}),
            dict_delta<Str, CapturedMapBundle>({}, {"left"s})));
}

TEST_CASE("map_: a removed REF[TSB] child is not repeated on a sibling update")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<MapLookupRemovalCountG>(
            values<Value>(
                dict_delta<Str, TS<Str>>(
                    {{"extra"s, "b"s}, {"right"s, "b"s}}),
                dict_delta<Str, TS<Str>>({}, {"extra"s}),
                none),
            values<Value>(
                dict_delta<Str, LookupMappedBundle>(
                    {{"b"s, tsb_delta<LookupMappedBundle>(
                                  Int{2}, Str{"beta"})}}),
                none,
                dict_delta<Str, LookupMappedBundle>(
                    {{"b"s, tsb_delta<LookupMappedBundle>(
                                  Int{3}, Str{"updated"})}}))),
        values<Int>(0, 1, 0));
}

TEST_CASE("map_: a downstream map binds when an upstream phantom slot becomes valid")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        eval_node<ChainedLateMappedIdentityG>(
            values<Value>(set_delta<Str>({"key"s}, {}), none),
            values<Value>(none, dict_delta<Str, TS<Int>>({{"key"s, 42}}))),
        values<Value>(dict_delta<Str, TS<Int>>({}),
                      dict_delta<Str, TS<Int>>({{"key"s, 43}})));
}

TEST_CASE("map_: reduce publishes explicit zero before a chained phantom becomes valid")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Reduction is over currently-valid values. The first mapped slot is only
    // a forwarding placeholder, so the explicit zero publishes until its
    // child terminal acquires 43.
    CHECK_OUTPUT(
        eval_node<ReducedChainedLateMappedIdentityG>(
            values<Value>(set_delta<Str>({"key"s}, {}), none),
            values<Value>(none, dict_delta<Str, TS<Int>>({{"key"s, 42}}))),
        values<Int>(0, 43));
}

TEST_CASE("map_: reduce observes multiple phantom slots becoming valid together")
{
    using namespace hgraph;
    using namespace std::string_literals;
    stdlib::register_standard_operators();

    // Both forwarding placeholders are initially invalid, so their valid
    // subset is empty and the supplied identity publishes.
    CHECK_OUTPUT(
        eval_node<ReducedChainedLateMappedIdentityG>(
            values<Value>(
                set_delta<Str>({"first"s, "second"s}, {}),
                none),
            values<Value>(
                none,
                dict_delta<Str, TS<Int>>(
                    {{"first"s, 42}, {"second"s, 43}}))),
        values<Int>(0, 87));
}

TEST_CASE("map_: multiplexed dict add and remove rebind existing explicit-key children")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    std::vector<std::size_t> counts;
    Wiring                   w;
    auto source = wire<stdlib::replay_impl, TSD<Str, TS<Int>>>(w, Str{"source"});
    auto keys   = wire<stdlib::replay_impl, TSS<Str>>(w, Str{"keys"});
    auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), source, arg<"__keys__">(keys))
                      .as<TSD<Str, TS<Int>>>();
    wire<stdlib::dense_record_impl>(w, mapped, Str{"out"});

    const std::array<WiringPortRef, 2> triggers{keys.erased(), source.erased()};
    wire_map_active_count_recorder(w, mapped.erased(), triggers, counts);

    GraphBuilder gb = std::move(w).finish();
    set_replay_deltas(gb.global_state(), "source",
                      values<Value>(none,
                                    dict_delta<Str, TS<Int>>({{"x"s, 10}}),
                                    dict_delta<Str, TS<Int>>({}, {"x"s})));
    set_replay_deltas(gb.global_state(), "keys",
                      values<Value>(set_delta<Str>({"x"s}, {}), none, none));

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK(counts == std::vector<std::size_t>{1, 1, 1});
    const auto out = get_recorded_deltas(ex.view().graph().global_state(), "out");
    REQUIRE(out.size() >= 2);
    REQUIRE(out[1].has_value());
    CHECK(out[1]->equals(dict_delta<Str, TS<Int>>({{"x"s, 11}})));
}

namespace
{
    struct ConstABKeys
    {
        static constexpr auto name = "const_ab_keys";
        static Port<TSS<Str>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSS<Str>>(w,
                                                  stdlib::make_set<Str>({Str{"a"}, Str{"b"}}));
        }
    };

    struct ConstCKeys
    {
        static constexpr auto name = "const_c_keys";
        static Port<TSS<Str>> compose(Wiring &w)
        {
            return wire<stdlib::const_, TSS<Str>>(w, stdlib::make_set<Str>({Str{"c"}}));
        }
    };

    struct MapGenerationCounts
    {
        std::vector<std::size_t> active;
        std::vector<std::size_t> constructed;
    };

    struct MapWithReplacingKeys
    {
        static constexpr auto name = "map_with_replacing_keys";

        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TS<Bool>> select, Port<TS<Int>> pulse,
                                                Scalar<"counts", MapGenerationCounts *> counts)
        {
            auto keys = wire<stdlib::if_then_else>(w, select, ConstABKeys::compose(w), ConstCKeys::compose(w))
                            .as<TSS<Str>>();
            auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), pulse, arg<"__keys__">(keys)).as<TSD<Str, TS<Int>>>();
            const std::array triggers{pulse.erased()};
            wire_map_active_count_recorder(w, mapped.erased(), triggers, counts.value()->active,
                                           &counts.value()->constructed);
            return mapped;
        }
    };

    /** ``Child`` mapped over ``a`` or ``b``, whichever ``select`` names. */
    template <typename Child, typename Source, typename Result>
    struct MapOverMovingSource
    {
        static constexpr auto name = "map_over_moving_source";

        static Port<Result> compose(Wiring &w, Port<TS<Bool>> select, Port<Source> a, Port<Source> b,
                                    Port<TS<Int>> pulse, Scalar<"counts", MapGenerationCounts *> counts)
        {
            auto source = wire<stdlib::if_then_else>(w, select, a, b).template as<Source>();
            auto mapped = wire<stdlib::map_>(w, fn<Child>(), source).template as<Result>();
            const std::array triggers{pulse.erased()};
            wire_map_active_count_recorder(w, mapped.erased(), triggers, counts.value()->active,
                                           &counts.value()->constructed);
            return mapped;
        }
    };

    struct LagByThreeG
    {
        static constexpr auto name = "lag_by_three_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return wire<stdlib::lag>(w, ts, MIN_TD * 3).as<TS<Int>>();
        }
    };

    struct NeverKeysNode
    {
        static constexpr auto name = "never_keys";
        static void eval(Out<TSS<Str>>) {}
    };

    struct NoKeys
    {
        static constexpr auto name = "no_keys";
        static Port<TSS<Str>> compose(Wiring &w) { return wire<NeverKeysNode>(w); }
    };
}  // namespace

TEST_CASE("map_: __keys__ source repoint rebuilds children from the new slot layout")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    std::vector<std::size_t> counts;
    std::vector<std::size_t> constructed_counts;
    Wiring                   w;
    auto source = wire<stdlib::replay_impl, TSD<Str, TS<Int>>>(w, Str{"source"});
    auto select = wire<stdlib::replay_impl, TS<Str>>(w, Str{"select"});
    auto keys = wire<stdlib::switch_>(
                    w, select,
                    stdlib::switch_cases({{Value{Str{"ab"}}, fn<ConstABKeys>()},
                                           {Value{Str{"c"}}, fn<ConstCKeys>()}}))
                    .as<TSS<Str>>();
    auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), source, arg<"__keys__">(keys))
                      .as<TSD<Str, TS<Int>>>();
    wire<stdlib::dense_record_impl>(w, mapped, Str{"out"});

    const std::array<WiringPortRef, 2> triggers{keys.erased(), source.erased()};
    wire_map_active_count_recorder(w, mapped.erased(), triggers, counts,
                                   &constructed_counts);

    GraphBuilder gb = std::move(w).finish();
    set_replay_deltas(gb.global_state(), "source",
                      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}}),
                                    none,
                                    dict_delta<Str, TS<Int>>({{"c"s, 4}}),
                                    dict_delta<Str, TS<Int>>({{"c"s, 5}})));
    set_replay_values(gb.global_state(), "select",
                      values<Str>(Str{"ab"}, Str{"c"}, none, none));

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                               dict_delta<Str, TS<Int>>({{"c"s, 4}}, {"a"s, "b"s}),
                               dict_delta<Str, TS<Int>>({{"c"s, 5}}),
                               dict_delta<Str, TS<Int>>({{"c"s, 6}})));
    CHECK(counts == std::vector<std::size_t>{2, 1, 1, 1});
    CHECK(constructed_counts == std::vector<std::size_t>{2, 3, 3, 3});
}

TEST_CASE("map_: a replaced key source retains its children only through the replacement cycle")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    MapGenerationCounts counts;
    (void)eval_node<MapWithReplacingKeys>(values<Bool>(true, false, none, none, true, none),
                                          values<Int>(0, 1, 2, 3, 4, 5), arg<"counts">(&counts));

    CHECK(counts.active == std::vector<std::size_t>{2, 1, 1, 1, 2, 2});
    CHECK(counts.constructed == std::vector<std::size_t>{2, 3, 1, 1, 3, 2});
}

TEST_CASE("map_: a key in both sources keeps its child when its slot moves")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // hgraph#2483. y is the second key of the first source and the only one, or
    // the first one, of the next. Its child goes on counting; z gets a new one.
    using Dict = TSD<Str, TS<Int>>;
    const auto first = values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}}), none, none);
    const auto run = [&](Value second, auto expected, std::vector<std::size_t> active, std::vector<std::size_t> constructed) {
        MapGenerationCounts counts;
        CHECK_OUTPUT((eval_node<MapOverMovingSource<CounterNode, Dict, Dict>>(
                         values<Bool>(true, false, none), first, values<Value>(std::move(second), none, none),
                         values<Int>(0, 1, 2), arg<"counts">(&counts))),
                     expected);
        CHECK(counts.active == active);
        CHECK(counts.constructed == constructed);
    };
    const auto start = dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 1}});
    run(dict_delta<Str, TS<Int>>({{"y"s, 5}}),
        values<Value>(start, dict_delta<Str, TS<Int>>({{"y"s, 2}}, {"x"s}), none), {2, 1, 1}, {2, 2, 2});
    run(dict_delta<Str, TS<Int>>({{"y"s, 5}, {"z"s, 6}}),
        values<Value>(start, dict_delta<Str, TS<Int>>({{"y"s, 2}, {"z"s, 1}}, {"x"s}), none), {2, 2, 2}, {2, 3, 3});
}

TEST_CASE("map_: a set result reports the change of a key whose slot moves")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    using Dict = TSD<Str, TSS<Int>>;
    MapGenerationCounts counts;
    CHECK_OUTPUT((eval_node<MapOverMovingSource<stdlib::pass_through_node, Dict, Dict>>(
                     values<Bool>(true, false, true),
                     values<Value>(dict_delta<Str, TSS<Int>>({{"x"s, set_delta<Int>({4}, {})},
                                                             {"y"s, set_delta<Int>({1, 2}, {})}}), none, none),
                     values<Value>(dict_delta<Str, TSS<Int>>({{"y"s, set_delta<Int>({2, 3}, {})}}), none, none),
                     values<Int>(0, 1, 2), arg<"counts">(&counts))),
                 values<Value>(dict_delta<Str, TSS<Int>>({{"x"s, set_delta<Int>({4}, {})},
                                                         {"y"s, set_delta<Int>({1, 2}, {})}}),
                               dict_delta<Str, TSS<Int>>({{"y"s, set_delta<Int>({3}, {1})}}, {"x"s}),
                               dict_delta<Str, TSS<Int>>({{"x"s, set_delta<Int>({4}, {})},
                                                         {"y"s, set_delta<Int>({1}, {3})}})));
}

TEST_CASE("map_: a waiting child keeps its deadline when its slot moves")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    using Dict = TSD<Str, TS<Int>>;
    MapGenerationCounts counts;
    CHECK_OUTPUT((eval_node<MapOverMovingSource<LagByThreeG, Dict, Dict>>(
                     values<Bool>(true, false, none, none, none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}}), none, none, none, none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"y"s, 5}}), none, none, none, none),
                     values<Int>(0, none, none, none, none), arg<"counts">(&counts))),
                 // x goes in cycle 1 without ever having had a value.
                 values<Value>(dict_delta<Str, TS<Int>>({}), dict_delta<Str, TS<Int>>({}), none,
                               dict_delta<Str, TS<Int>>({{"y"s, 2}}),
                               dict_delta<Str, TS<Int>>({{"y"s, 5}})));
}

TEST_CASE("map_: a drained generation receives no further slot queries")
{
    using namespace hgraph;
    struct CountingBank
    {
        std::size_t queries{}, drains{};
        bool has_entries() noexcept { ++queries; return true; }
        void destroy_all() noexcept { ++drains; }
    } bank;
    std::optional<DateTime> retired_at;
    const auto tick = [&](DateTime now) {
        runtime_detail::destroy_retired_map_entries_before(bank, retired_at, now);
    };

    tick(MIN_ST);
    retired_at = MIN_ST;
    tick(MIN_ST);
    CHECK(bank.drains == 0);
    tick(MIN_ST + MIN_TD);
    for (int cycle = 2; cycle < 100; ++cycle) { tick(MIN_ST + MIN_TD * cycle); }
    CHECK(bank.drains == 1);
    CHECK(bank.queries == 0);
    CHECK_FALSE(retired_at.has_value());
}

TEST_CASE("map_: invalid __keys__ source clears children and output")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    std::vector<std::size_t> counts;
    Wiring                   w;
    auto source = wire<stdlib::replay_impl, TSD<Str, TS<Int>>>(w, Str{"source"});
    auto select = wire<stdlib::replay_impl, TS<Str>>(w, Str{"select"});
    auto keys = wire<stdlib::switch_>(
                    w, select,
                    stdlib::switch_cases({{Value{Str{"ab"}}, fn<ConstABKeys>()},
                                           {Value{Str{"none"}}, fn<NoKeys>()}}))
                    .as<TSS<Str>>();
    auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), source, arg<"__keys__">(keys))
                      .as<TSD<Str, TS<Int>>>();
    wire<stdlib::dense_record_impl>(w, mapped, Str{"out"});

    const std::array<WiringPortRef, 2> triggers{keys.erased(), source.erased()};
    wire_map_active_count_recorder(w, mapped.erased(), triggers, counts);

    GraphBuilder gb = std::move(w).finish();
    set_replay_deltas(gb.global_state(), "source",
                      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none));
    set_replay_values(gb.global_state(), "select",
                      values<Str>(Str{"ab"}, Str{"none"}));

    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb)).start_time(MIN_ST).end_time(MIN_ST + TimeDelta{10});
    GraphExecutorValue ex = eb.make_executor();
    ex.view().run();

    CHECK_OUTPUT(get_recorded_deltas(ex.view().graph().global_state(), "out"),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                               dict_delta<Str, TS<Int>>({}, {"a"s, "b"s})));
    CHECK(counts == std::vector<std::size_t>{2, 0});
}

TEST_CASE("map_: __keys__ on a TSL map is rejected")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS_AS((eval_node<stdlib::map_, TSL<TS<Int>, 2>, TSS<Str>>(
                          fn<AddOneG>(),
                          values<Value>(list_delta<TS<Int>>({1, 2})),
                          arg<"__keys__">(values<Value>(set_delta<Str>({"a"s}, {}))))),
                      std::invalid_argument);
}

// ---------------------------------------------------------------------------
// Name-based key detection (the Python rule): the first parameter named
// "key" (TSD) / "ndx" (TSL) consumes the operator key; __key_arg__ renames,
// "" disables. Keyword-only: __key_arg__ can only be passed by name.
// ---------------------------------------------------------------------------

namespace
{
    struct AddInstrumentG
    {
        static constexpr auto name = "add_instrument_g";
        static Port<TS<Int>>  compose(Wiring &, NamedPort<"instrument", TS<Int>> instrument, Port<TS<Int>> ts)
        {
            using namespace hgraph::stdlib::syntax;
            return (instrument + ts).as<TS<Int>>();
        }
    };
}  // namespace

TEST_CASE("map_: __key_arg__ renames the key parameter")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Int, TS<Int>>>(
                     fn<AddInstrumentG>(),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}})),
                     arg<"__key_arg__">(Str{"instrument"}))),
                 values<Value>(dict_delta<Int, TS<Int>>({{1, 11}, {2, 22}})));
}

TEST_CASE("map_: an empty __key_arg__ disables key consumption by name")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // AddKeyG's first parameter is named "key", but with __key_arg__="" it is
    // an ordinary input: two multiplexed dicts pair per key.
    CHECK_OUTPUT((eval_node<stdlib::map_, TSD<Str, TS<Int>>, TSD<Str, TS<Int>>>(
                     fn<AddKeyG>(),
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 2}})),
                     arg<"__key_arg__">(Str{""}))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 3}})));
}

TEST_CASE("map_: __key_arg__ is keyword-only")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS_AS((eval_node<stdlib::map_, TSD<Int, TS<Int>>>(
                          fn<AddInstrumentG>(),
                          values<Value>(dict_delta<Int, TS<Int>>({{1, 10}})),
                          Str{"instrument"})),
                      OperatorResolutionError);
}

// ---------------------------------------------------------------------------
// pass_through / no_key (Python's wrappers): wiring-time argument tags.
// pass_through(x) -> x binds whole (broadcast) whatever its kind;
// no_key(x) -> x demultiplexes as usual but is excluded from key inference.
// The tags adorn Ports, so each test wraps the map_ call in a lightweight
// graph that applies the tag inside compose — eval_node drives the rest.
// ---------------------------------------------------------------------------

namespace
{
    // Reads a whole TSD. pass_through explicitly forces the direct binding;
    // signature-directed classification also binds a matching TSD parameter whole.
    struct ElemPlusDictSizeNode
    {
        static constexpr auto name = "elem_plus_dict_size";
        static void eval(In<"ts", TS<Int>> ts, In<"d", TSD<Str, TS<Int>>> d, Out<TS<Int>> out)
        {
            out.set(ts.value() + static_cast<Int>(d.size()));
        }
    };

    struct ElemPlusDictSizeG
    {
        static constexpr auto name = "elem_plus_dict_size_g";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> ts, Port<TSD<Str, TS<Int>>> d)
        {
            return wire<ElemPlusDictSizeNode>(w, ts, d);
        }
    };

    struct MapPassThroughDictG
    {
        static constexpr auto             name = "map_pass_through_dict_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> mux,
                                               Port<TSD<Str, TS<Int>>> whole)
        {
            return wire<stdlib::map_>(w, fn<ElemPlusDictSizeG>(), mux,
                                      stdlib::pass_through(whole))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct SharedLookupCounterG
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> lookup,
                                     Port<TSD<Str, TS<Int>>> shared)
        {
            auto selected = wire<stdlib::getitem_>(w, shared, lookup);
            return wire<CounterNode>(w, selected);
        }
    };

    struct MapSharedLookupCounterG
    {
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Str>>> lookups,
                                               Port<TSD<Str, TS<Int>>> shared)
        {
            return wire<stdlib::map_>(w, fn<SharedLookupCounterG>(), lookups,
                                      stdlib::pass_through(shared)).as<TSD<Str, TS<Int>>>();
        }
    };

    struct ElemPlusGenericDictSizeG
    {
        static constexpr auto name = "elem_plus_generic_dict_size_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value, Port<void> whole)
        {
            using namespace hgraph::stdlib::syntax;
            return (value + wire<stdlib::len_>(w, whole).as<TS<Int>>()).as<TS<Int>>();
        }
    };

    struct AddOneGenericG
    {
        static constexpr auto name = "add_one_generic_g";
        static Port<TS<Int>> compose(Wiring &, Port<void> value)
        {
            using namespace hgraph::stdlib::syntax;
            return (value.as<TS<Int>>() + Int{1}).as<TS<Int>>();
        }
    };

    struct MapFirstGenericTsdG
    {
        static constexpr auto name = "map_first_generic_tsd_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> tsd)
        {
            return wire<stdlib::map_>(w, fn<AddOneGenericG>(), tsd)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct AddTwoGenericsG
    {
        static constexpr auto name = "add_two_generics_g";
        static Port<TS<Int>> compose(Wiring &, Port<void> lhs, Port<void> rhs)
        {
            using namespace hgraph::stdlib::syntax;
            return (lhs.as<TS<Int>>() + rhs.as<TS<Int>>()).as<TS<Int>>();
        }
    };

    struct MapSameKeyGenericsG
    {
        static constexpr auto name = "map_same_key_generics_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                               Port<TSD<Str, TS<Int>>> lhs,
                                               Port<TSD<Str, TS<Int>>> rhs)
        {
            return wire<stdlib::map_>(w, fn<AddTwoGenericsG>(), lhs, rhs)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct AddGenericOffsetG
    {
        static constexpr auto name = "add_generic_offset_g";
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> value, Port<void> offset)
        {
            using namespace hgraph::stdlib::syntax;
            return (value + offset.as<TS<Int>>()).as<TS<Int>>();
        }
    };

    struct MapGenericOffsetG
    {
        static constexpr auto name = "map_generic_offset_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                               Port<TSD<Str, TS<Int>>> mux,
                                               Port<TS<Int>> offset)
        {
            return wire<stdlib::map_>(w, fn<AddGenericOffsetG>(), mux, offset)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapGenericDictAfterMuxG
    {
        static constexpr auto name = "map_generic_dict_after_mux_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                               Port<TSD<Str, TS<Int>>> mux,
                                               Port<TSD<Int, TS<Int>>> whole)
        {
            return wire<stdlib::map_>(w, fn<ElemPlusGenericDictSizeG>(), mux, whole)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct ElemPlusConcreteDictSizeG
    {
        static constexpr auto name = "elem_plus_concrete_dict_size_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> whole,
                                     Port<TS<Int>> value)
        {
            using namespace hgraph::stdlib::syntax;
            return (value + wire<stdlib::len_>(w, whole).as<TS<Int>>()).as<TS<Int>>();
        }
    };

    struct MapConcreteDictBeforeMuxG
    {
        static constexpr auto name = "map_concrete_dict_before_mux_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                               Port<TSD<Int, TS<Int>>> whole,
                                               Port<TSD<Str, TS<Int>>> mux)
        {
            return wire<stdlib::map_>(w, fn<ElemPlusConcreteDictSizeG>(), whole, mux)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapNoKeyG
    {
        static constexpr auto             name = "map_no_key_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> lhs,
                                               Port<TSD<Str, TS<Int>>> rhs)
        {
            return wire<stdlib::map_>(w, fn<AddPairG>(), lhs, stdlib::no_key(rhs))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct ReturnRightG
    {
        static constexpr auto name = "return_right_g";
        static Port<TS<Int>> compose(Wiring &, Port<TS<Int>>, Port<TS<Int>> rhs)
        {
            return rhs;
        }
    };

    struct MapNoKeyUnionG
    {
        static constexpr auto name = "map_no_key_union_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                               Port<TSD<Str, TS<Int>>> keys_source,
                                               Port<TSD<Str, TS<Int>>> values)
        {
            return wire<stdlib::map_>(w, fn<ReturnRightG>(), keys_source,
                                      stdlib::no_key(values))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct WholeDictSizeG
    {
        static constexpr auto name = "whole_dict_size_g";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>,
                                     Port<TSD<Str, TS<Int>>> whole)
        {
            return wire<stdlib::len_>(w, whole).as<TS<Int>>();
        }
    };

    struct MapPassThroughUnionG
    {
        static constexpr auto name = "map_pass_through_union_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                               Port<TSD<Str, TS<Int>>> keys_source,
                                               Port<TSD<Str, TS<Int>>> whole)
        {
            return wire<stdlib::map_>(w, fn<WholeDictSizeG>(), keys_source,
                                      stdlib::pass_through(whole))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapMismatchedKeyTypesG
    {
        static constexpr auto name = "map_mismatched_key_types_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                                Port<TSD<Str, TS<Int>>> lhs,
                                                Port<TSD<Int, TS<Int>>> rhs)
        {
            return wire<stdlib::map_>(w, fn<AddPairG>(), lhs, rhs)
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapAllNoKeyG
    {
        static constexpr auto             name = "map_all_no_key_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> mux)
        {
            return wire<stdlib::map_>(w, fn<AddOneG>(), stdlib::no_key(mux))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapAllNoKeyExplicitKeysG
    {
        static constexpr auto             name = "map_all_no_key_explicit_keys_g";
        static Port<TSD<Str, TS<Int>>> compose(Wiring &w, Port<TSD<Str, TS<Int>>> mux,
                                               Port<TSS<Str>> keys)
        {
            return wire<stdlib::map_>(w, fn<AddOneG>(), stdlib::no_key(mux),
                                      arg<"__keys__">(keys))
                .as<TSD<Str, TS<Int>>>();
        }
    };

    struct MapBroadcastExplicitKeysG
    {
        static constexpr auto             name = "map_broadcast_explicit_keys_g";
        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TS<Int>> value,
                                                Port<TSS<Int>> keys)
        {
            return wire<stdlib::map_>(w, fn<IdentityG>(), value, arg<"__keys__">(keys))
                .as<TSD<Int, TS<Int>>>();
        }
    };

    using DelayedMappedSetBundle =
        TSB<"DelayedMappedSetBundle", Field<"values", TSS<Int>>>;

    struct MaterializeMappedSetG
    {
        static constexpr auto name = "materialize_mapped_set_g";
        static Port<DelayedMappedSetBundle> compose(Wiring &w,
                                                    Port<TSS<Int>> values)
        {
            return wire<stdlib::pass_through_node>(
                       w, stdlib::to_tsb<DelayedMappedSetBundle>(w, values))
                .as<DelayedMappedSetBundle>();
        }
    };

    struct MapDelayedStructuredElementG
    {
        static constexpr auto name = "map_delayed_structured_element_g";
        static Port<TSD<Str, DelayedMappedSetBundle>>
        compose(Wiring &w, Port<TSD<Str, TSS<Int>>> values,
                Port<TSS<Str>> keys)
        {
            return wire<stdlib::map_>(w, fn<MaterializeMappedSetG>(), values,
                                      arg<"__keys__">(keys))
                .as<TSD<Str, DelayedMappedSetBundle>>();
        }
    };

    struct MaterializeMappedSetStructuralG
    {
        static constexpr auto name = "materialize_mapped_set_structural_g";
        static Port<DelayedMappedSetBundle> compose(Wiring &w,
                                                    Port<TSS<Int>> values)
        {
            return stdlib::to_tsb<DelayedMappedSetBundle>(w, values);
        }
    };

    struct MapDelayedStructuralElementG
    {
        static Port<TSD<Str, DelayedMappedSetBundle>>
        compose(Wiring &w, Port<TSD<Str, TSS<Int>>> values,
                Port<TSS<Str>> keys)
        {
            return wire<stdlib::map_>(w, fn<MaterializeMappedSetStructuralG>(), values,
                                      arg<"__keys__">(keys))
                .as<TSD<Str, DelayedMappedSetBundle>>();
        }
    };

    struct DelayedMappedBundleContainsG
    {
        static constexpr auto name = "delayed_mapped_bundle_contains_g";

        static Port<TS<Bool>> compose(Wiring &w, Port<TSS<Str>> keys,
                                      Port<TSD<Str, TSS<Int>>> values)
        {
            auto mapped = MapDelayedStructuralElementG::compose(w, values, keys);
            auto bundle = wire<stdlib::getitem_>(w, mapped, Str{"a"})
                              .as<DelayedMappedSetBundle>();
            auto set = wire<stdlib::getitem_>(w, bundle, Str{"values"}).as<TSS<Int>>();
            return wire<stdlib::contains_>(w, set, Int{1}).as<TS<Bool>>();
        }
    };

    using RemovalMapValue = TS<Map<Int, Float>>;
    using RemovalInner = TSD<Int, TS<Float>>;
    using RemovalPartition = TSB<"RemovalPartition", Field<"raw", RemovalInner>, Field<"kept", TS<Int>>>;

    Value removal_map(std::initializer_list<std::pair<Int, Float>> entries)
    {
        auto &factory = ValuePlanFactory::instance();
        MapBuilder builder{factory.type_for(scalar_descriptor<Int>::value_meta()),
                           factory.type_for(scalar_descriptor<Float>::value_meta())};
        for (const auto &[key, value] : entries) { builder.set_item(key, value); }
        return builder.build();
    }

    Value removal_partitions(std::optional<Value> inner)
    {
        auto &factory = ValuePlanFactory::instance();
        MapBuilder builder{factory.type_for(scalar_descriptor<Str>::value_meta()),
                           factory.type_for(scalar_descriptor<Map<Int, Float>>::value_meta())};
        if (inner)
        {
            const Value key{Str{"A"}};
            builder.set_item(key.view(), inner->view());
        }
        return builder.build();
    }

    struct KeepRemovalValueG
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Float>>)
        {
            return wire<stdlib::const_, TS<Bool>>(w, true);
        }
    };

    struct RemovalPartitionG
    {
        static Port<RemovalPartition> compose(Wiring &w, Port<RemovalMapValue> input)
        {
            auto empty = wire<stdlib::const_, RemovalMapValue>(w, removal_map({}));
            auto current = wire<stdlib::default_>(w, input, empty);
            auto dict = wire<stdlib::convert, RemovalInner>(w, current);
            auto matches = wire<stdlib::map_>(w, fn<KeepRemovalValueG>(), dict);
            auto raw = wire<stdlib::filter_tsd_by_matches>(w, dict, matches);
            return stdlib::to_tsb<RemovalPartition>(
                w, raw, wire<stdlib::const_, TS<Int>>(w, Int{1}));
        }
    };

    struct RemovalRawG
    {
        static Port<RemovalInner> compose(Wiring &w, Port<RemovalPartition> value)
        {
            return wire<stdlib::getattr_>(w, value, Str{"raw"}).as<RemovalInner>();
        }
    };

    struct ProjectedRemovedCount
    {
        static void eval(In<"dict", TSD<Str, RemovalInner>> dict, Out<TS<Int>> out)
        {
            auto inner = dict.at(Str{"A"});
            std::vector<Int> keys;
            for (const auto key : inner.removed_keys()) { keys.push_back(key.checked_as<Int>()); }
            std::vector<Int> item_keys;
            for (const auto [key, child] : inner.removed_items())
            {
                static_cast<void>(child);
                item_keys.push_back(key.checked_as<Int>());
            }
            CHECK(item_keys == keys);
            std::size_t value_count = 0;
            for ([[maybe_unused]] const auto child : inner.removed_values()) { ++value_count; }
            CHECK(value_count == keys.size());
            out.set(static_cast<Int>(keys.size()));
        }
    };

    enum class RemovalProjection { Mapped, Attribute };

    template <RemovalProjection Projection, bool ObserveRemovals>
    struct ProjectRemovalG
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Map<Str, Map<Int, Float>>>> snapshots)
        {
            auto input = wire<stdlib::convert, TSD<Str, RemovalMapValue>>(w, snapshots);
            auto keys = wire<stdlib::const_, TSS<Str>>(w, set_delta<Str>({"A"s}, {}));
            auto partitions = wire<stdlib::map_>(w, fn<RemovalPartitionG>(), input,
                                                arg<"__keys__">(keys));
            Port<void> projected = [&]() -> Port<void>
            {
                if constexpr (Projection == RemovalProjection::Attribute)
                {
                    return wire<stdlib::getattr_>(w, partitions, Str{"raw"});
                }
                else { return wire<stdlib::map_>(w, fn<RemovalRawG>(), partitions); }
            }();
            if constexpr (ObserveRemovals) { return wire<ProjectedRemovedCount>(w, projected); }
            else { return wire<stdlib::len_>(w, wire<stdlib::collapse_keys>(w, projected)).as<TS<Int>>(); }
        }
    };

    using MappedDictBundle =
        TSB<"MappedDictBundle", Field<"direct", TSD<Str, TS<Int>>>,
            Field<"copy", TSD<Str, TS<Int>>>>;

    struct MaterializeMappedDictBundleG
    {
        static constexpr auto name = "materialize_mapped_dict_bundle_g";

        static Port<MappedDictBundle> compose(Wiring &w,
                                              Port<TSD<Str, TS<Int>>> values)
        {
            return stdlib::to_tsb<MappedDictBundle>(w, values, values);
        }
    };

    struct TakeMappedDictBundleG
    {
        static constexpr auto name = "take_mapped_dict_bundle_g";

        static Port<TSD<Str, MappedDictBundle>>
        compose(Wiring &w, Port<TSD<Str, TSD<Str, TS<Int>>>> branches)
        {
            auto mapped = wire<stdlib::map_>(w, fn<MaterializeMappedDictBundleG>(), branches)
                              .as<TSD<Str, MappedDictBundle>>();
            return wire<stdlib::take>(w, mapped, Int{1})
                .as<TSD<Str, MappedDictBundle>>();
        }
    };

    struct NestedExplicitKeysMapBodyG
    {
        static constexpr auto name = "nested_explicit_keys_map_body_g";
        static Port<TSD<Int, TS<Int>>> compose(Wiring &w, NamedPort<"key", TS<Int>> key,
                                                Port<TSS<Int>> inner_keys)
        {
            return wire<stdlib::map_>(w, fn<IdentityG>(), key,
                                      arg<"__keys__">(inner_keys))
                .as<TSD<Int, TS<Int>>>();
        }
    };

    struct NestedExplicitKeysMapG
    {
        static constexpr auto name = "nested_explicit_keys_map_g";
        static Port<TSD<Int, TSD<Int, TS<Int>>>> compose(Wiring &w, Port<TSS<Int>> keys)
        {
            return wire<stdlib::map_>(w, fn<NestedExplicitKeysMapBodyG>(),
                                      stdlib::pass_through(keys), arg<"__keys__">(keys))
                .as<TSD<Int, TSD<Int, TS<Int>>>>();
        }
    };

    using NestedMapSwitchBundle =
        UnNamedTSB<Field<"a", TS<Int>>, Field<"b", TSD<Int, TSD<Int, TS<Int>>>>>;

    template <Int Value>
    struct NestedMapSwitchBranchG
    {
        static constexpr auto name = "nested_map_switch_branch_g";
        static Port<NestedMapSwitchBundle> compose(Wiring &w,
                                                    Port<TSD<Int, TSD<Int, TS<Int>>>> nested)
        {
            auto a = wire<stdlib::const_, TS<Int>>(w, Value);
            auto bundle = stdlib::to_tsb<NestedMapSwitchBundle>(w, a, nested);
            return wire<stdlib::pass_through_node>(w, bundle).as<NestedMapSwitchBundle>();
        }
    };

    struct NestedExplicitKeysMapSwitchG
    {
        static constexpr auto name = "nested_explicit_keys_map_switch_g";
        static Port<NestedMapSwitchBundle> compose(Wiring &w, Port<TSS<Int>> keys,
                                                    Port<TS<Int>> selector)
        {
            auto nested = wire<stdlib::map_>(w, fn<NestedExplicitKeysMapBodyG>(),
                                             stdlib::pass_through(keys), arg<"__keys__">(keys))
                              .as<TSD<Int, TSD<Int, TS<Int>>>>();
            return wire<stdlib::switch_, NestedMapSwitchBundle>(
                       w, selector,
                       stdlib::switch_cases({{Value{Int{0}}, fn<NestedMapSwitchBranchG<0>>()},
                                             {Value{Int{1}}, fn<NestedMapSwitchBranchG<1>>()}}),
                       nested)
                .as<NestedMapSwitchBundle>();
        }
    };

    // Reads a whole fixed TSL: in the TSL form a same-size TSL would
    // otherwise multiplex per index — pass_through keeps it whole.
    struct ElemPlusListSumNode
    {
        static constexpr auto name = "elem_plus_list_sum";
        static void eval(In<"ts", TS<Int>> ts, In<"l", TSL<TS<Int>, 3>> l, Out<TS<Int>> out)
        {
            Int total = ts.value();
            for (std::size_t i = 0; i < 3; ++i) { total += l[i].value(); }
            out.set(total);
        }
    };

    struct ElemPlusListSumG
    {
        static constexpr auto name = "elem_plus_list_sum_g";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> ts, Port<TSL<TS<Int>, 3>> l)
        {
            return wire<ElemPlusListSumNode>(w, ts, l);
        }
    };

    struct MapTslPassThroughG
    {
        static constexpr auto              name = "map_tsl_pass_through_g";
        static Port<TSL<TS<Int>, 3>> compose(Wiring &w, Port<TSL<TS<Int>, 3>> mux,
                                             Port<TSL<TS<Int>, 3>> whole)
        {
            return wire<stdlib::map_>(w, fn<ElemPlusListSumG>(), mux,
                                      stdlib::pass_through(whole))
                .as<TSL<TS<Int>, 3>>();
        }
    };

    struct MapTslNoKeyG
    {
        static constexpr auto              name = "map_tsl_no_key_g";
        static Port<TSL<TS<Int>, 3>> compose(Wiring &w, Port<TSL<TS<Int>, 3>> mux)
        {
            return wire<stdlib::map_>(w, fn<AddOneG>(), stdlib::no_key(mux))
                .as<TSL<TS<Int>, 3>>();
        }
    };

    struct MapLiftedAddTslG
    {
        static constexpr auto name = "map_lifted_add_tsl_g";

        static Port<TSL<TS<Int>, 3>> compose(Wiring &w,
                                             Port<TSL<TS<Int>, 3>> lhs,
                                             Port<TSL<TS<Int>, 3>> rhs)
        {
            return wire<stdlib::map_>(w, lift<stdlib::scalar_add<Int>>(), lhs, rhs)
                .as<TSL<TS<Int>, 3>>();
        }
    };

    struct MapLiftedDynamicAddTslG
    {
        static constexpr auto name = "map_lifted_dynamic_add_tsl_g";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> lhs, Port<TSL<TS<Int>>> rhs) {
            return wire<stdlib::map_>(w, lift<stdlib::scalar_add<Int>>(), lhs, rhs).as<TSL<TS<Int>>>();
        }
    };

    struct AddDynamicPairOffsetNdxG
    {
        static constexpr auto name = "add_dynamic_pair_offset_ndx_g";

        static Port<TS<Int>> compose(Wiring &, NamedPort<"ndx", TS<Int>> ndx, Port<TS<Int>> lhs, Port<TS<Int>> rhs,
                                     Port<TS<Int>> offset) {
            using namespace hgraph::stdlib::syntax;
            return (((lhs + rhs) + offset) + ndx).as<TS<Int>>();
        }
    };

    struct MapDynamicPairOffsetNdxG
    {
        static constexpr auto name = "map_dynamic_pair_offset_ndx_g";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> lhs, Port<TSL<TS<Int>>> rhs, Port<TS<Int>> offset) {
            return wire<stdlib::map_>(w, fn<AddDynamicPairOffsetNdxG>(), lhs, rhs, offset).as<TSL<TS<Int>>>();
        }
    };

    using DynamicStructuralPair =
        UnNamedTSB<Field<"value", TS<Int>>, Field<"offset", TS<Int>>>;

    struct DynamicStructuralPairG
    {
        static constexpr auto name = "dynamic_structural_pair_g";

        static Port<DynamicStructuralPair> compose(
            Wiring &w, Port<TS<Int>> value)
        {
            using namespace hgraph::stdlib::syntax;
            auto offset = (value + Int{100}).as<TS<Int>>();
            return stdlib::to_tsb<DynamicStructuralPair>(w, value, offset);
        }
    };

    struct MapDynamicStructuralPairG
    {
        static constexpr auto name = "map_dynamic_structural_pair_g";

        static Port<TSL<DynamicStructuralPair>> compose(
            Wiring &w, Port<TSL<TS<Int>>> values)
        {
            return wire<stdlib::map_>(w, fn<DynamicStructuralPairG>(), values)
                .as<TSL<DynamicStructuralPair>>();
        }
    };

    struct MapDynamicLookupMappedBundleG
    {
        static constexpr auto name = "map_dynamic_lookup_mapped_bundle_g";

        static Port<TSL<TS<Str>>> compose(
            Wiring &w, Port<TSL<TS<Str>>> lookups,
            Port<TSD<Str, LookupMappedBundle>> values)
        {
            auto mapped = wire<stdlib::map_>(
                w, fn<LookupMappedBundleG>(), lookups,
                stdlib::pass_through(values));
            if (mapped.erased().schema !=
                ts_type<TSL<REF<LookupMappedBundle>>>())
            {
                throw std::logic_error(
                    "dynamic TSL map_ erased the child REF[TSB] terminal");
            }
            return lookups;
        }
    };

    struct MapDynamicCounterG
    {
        static constexpr auto name = "map_dynamic_counter_g";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> ts) {
            return wire<stdlib::map_>(w, fn<CounterNode>(), ts).as<TSL<TS<Int>>>();
        }
    };

    inline std::vector<std::size_t> dynamic_tsl_active_counts;
    inline std::vector<std::size_t> dynamic_tsl_constructed_counts;
    inline std::vector<std::size_t> dynamic_tsl_slot_block_counts;

    struct CheckListPassThrough
    {
        static void eval(In<"source", TSL<TS<Int>>> source, In<"mapped", TSL<TS<Int>>> mapped)
        {
            REQUIRE(mapped.size() == source.size());
            CHECK(mapped.size_modified() == source.size_modified());
            CHECK(std::ranges::equal(mapped.removed_positions(), source.removed_positions()));
            CHECK(mapped[0].value() == 4);
            if (mapped.size() == 2) { CHECK(mapped[1].valid() == source[1].valid()); }
            const auto updates = mapped.delta_value().as_bundle().at("modified").as_map();
            CHECK(updates.contains(Value{Int{1}}.view()) == (mapped.size() == 2 && mapped[1].valid()));
            REQUIRE(updates.size() == source.delta_value().as_bundle().at("modified").as_map().size());
            CHECK(Value{mapped.delta_value()}.view().equals(source.delta_value()));
        }
    };

    struct ObservedListPassThrough
    {
        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> source)
        {
            auto mapped = CompiledDynamicListIdentityMap::compose(w, source);
            wire<CheckListPassThrough>(w, source, mapped);
            const std::array<WiringPortRef, 1> triggers{source.erased()};
            wire_map_active_count_recorder(w, mapped.erased(), triggers, dynamic_tsl_active_counts);
            return mapped;
        }
    };

    struct MapDynamicCounterObservedG
    {
        static constexpr auto name = "map_dynamic_counter_observed_g";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> ts) {
            auto                               mapped = wire<stdlib::map_>(w, fn<CounterNode>(), ts).as<TSL<TS<Int>>>();
            const std::array<WiringPortRef, 1> triggers{ts.erased()};
            wire_map_active_count_recorder(w, mapped.erased(), triggers, dynamic_tsl_active_counts,
                                           &dynamic_tsl_constructed_counts, nullptr,
                                           &dynamic_tsl_slot_block_counts);
            return mapped;
        }
    };

    inline std::vector<std::pair<Int, Int>> dynamic_tsl_sink_values;
    inline std::vector<Int> dynamic_tsl_sink_stops;

    struct DynamicTslSinkNode
    {
        static constexpr auto name = "dynamic_tsl_sink_node";

        static void eval(In<"ndx", TS<Int>> ndx, In<"ts", TS<Int>> ts, State<Int> first) {
            if (first.get() == 0) { first.set(ts.value()); }
            dynamic_tsl_sink_values.emplace_back(ndx.value(), ts.value());
        }
        static void stop(State<Int> first) { dynamic_tsl_sink_stops.push_back(first.get()); }
    };

    struct MapDynamicSinkG
    {
        static constexpr auto name = "map_dynamic_sink_g";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> ts) {
            wire<stdlib::map_sink_>(w, fn<DynamicTslSinkNode>(), ts);
            return ts;
        }
    };

    struct MapFixedTslSinkG
    {
        static constexpr auto name = "map_fixed_tsl_sink_g";

        static Port<TSL<TS<Int>, 2>> compose(Wiring &w, Port<TSL<TS<Int>, 2>> ts) {
            wire<stdlib::map_sink_>(w, fn<DynamicTslSinkNode>(), ts);
            return ts;
        }
    };

    struct StringTslSinkNode
    {
        static constexpr auto name = "string_tsl_sink_node";

        static void eval(In<"ndx", TS<Int>>, In<"ts", TS<Str>>) {}
    };

    struct MapMismatchedTslSinkG
    {
        static constexpr auto name = "map_mismatched_tsl_sink_g";

        static Port<TSL<TS<Int>, 2>> compose(Wiring &w, Port<TSL<TS<Int>, 2>> ts) {
            wire<stdlib::map_sink_>(w, fn<StringTslSinkNode>(), ts);
            return ts;
        }
    };

    struct ElemPlusDynamicListSizeNode
    {
        static constexpr auto name = "elem_plus_dynamic_list_size_node";

        static void eval(In<"ts", TS<Int>> ts, In<"whole", TSL<TS<Int>>> whole, Out<TS<Int>> out) {
            out.set(ts.value() + static_cast<Int>(whole.size()));
        }
    };

    struct ElemPlusDynamicListSizeG
    {
        static constexpr auto name = "elem_plus_dynamic_list_size_g";

        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts, Port<TSL<TS<Int>>> whole) {
            return wire<ElemPlusDynamicListSizeNode>(w, ts, whole);
        }
    };

    struct MapDynamicPassThroughG
    {
        static constexpr auto name = "map_dynamic_pass_through_g";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> source, Port<TSL<TS<Int>>> whole) {
            return wire<stdlib::map_>(w, fn<ElemPlusDynamicListSizeG>(), source, stdlib::pass_through(whole)).as<TSL<TS<Int>>>();
        }
    };

    struct MapDynamicIdentityG
    {
        static constexpr auto name = "map_dynamic_identity_g";

        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> ts) {
            return wire<stdlib::map_>(w, fn<IdentityG>(), ts).as<TSL<TS<Int>>>();
        }
    };

    struct MapLiftedAddBroadcastG
    {
        static constexpr auto name = "map_lifted_add_broadcast_g";

        static Port<TSL<TS<Int>, 3>> compose(Wiring &w, Port<TSL<TS<Int>, 3>> lhs, Port<TS<Int>> rhs) {
            return wire<stdlib::map_>(w, lift<stdlib::scalar_add<Int>>(), lhs, rhs).as<TSL<TS<Int>, 3>>();
        }
    };

    struct MapLiftedSubTslG
    {
        static constexpr auto name = "map_lifted_sub_tsl_g";

        static Port<TSL<TS<Int>, 3>> compose(Wiring &w, Port<TSL<TS<Int>, 3>> lhs, Port<TSL<TS<Int>, 3>> rhs) {
            return wire<stdlib::map_>(w, lift<stdlib::scalar_sub<Int>>(), lhs, rhs)
                .as<TSL<TS<Int>, 3>>();
        }
    };

    struct MapLiftedDivTslG
    {
        static constexpr auto name = "map_lifted_div_tsl_g";

        static Port<TSL<TS<Float>, 3>> compose(Wiring &w,
                                               Port<TSL<TS<Int>, 3>> lhs,
                                               Port<TSL<TS<Int>, 3>> rhs)
        {
            return wire<stdlib::map_>(w, lift<stdlib::scalar_div<Int>>(), lhs, rhs)
                .as<TSL<TS<Float>, 3>>();
        }
    };

    struct MapOperatorDivTslG
    {
        static constexpr auto name = "map_operator_div_tsl_g";

        static Port<TSL<TS<Float>, 3>> compose(Wiring &w,
                                               Port<TSL<TS<Int>, 3>> lhs,
                                               Port<TSL<TS<Int>, 3>> rhs)
        {
            return wire<stdlib::map_>(w, fn<stdlib::div_>(), lhs, rhs)
                .as<TSL<TS<Float>, 3>>();
        }
    };

    struct MapLiftedMinBroadcastG
    {
        static constexpr auto name = "map_lifted_min_broadcast_g";

        static Port<TSL<TS<Int>, 3>> compose(Wiring &w, Port<TSL<TS<Int>, 3>> lhs, Port<TS<Int>> rhs)
        {
            return wire<stdlib::map_>(w, lift<stdlib::scalar_min<Int>>(), lhs, rhs)
                .as<TSL<TS<Int>, 3>>();
        }
    };

    struct MapLiftedAddConstG
    {
        static constexpr auto name = "map_lifted_add_const_g";

        static Port<TSL<TS<Int>, 3>> compose(Wiring &w)
        {
            auto lhs = wire<stdlib::const_, TSL<TS<Int>, 3>>(
                w, stdlib::make_list<Int>({Int{1}, Int{2}, Int{3}}));
            auto rhs = wire<stdlib::const_, TSL<TS<Int>, 3>>(
                w, stdlib::make_list<Int>({Int{10}, Int{20}, Int{30}}));
            return wire<stdlib::map_>(w, lift<stdlib::scalar_add<Int>>(), lhs, rhs)
                .as<TSL<TS<Int>, 3>>();
        }
    };

    struct MapOperatorSubConstG
    {
        static constexpr auto name = "map_operator_sub_const_g";

        static Port<TSL<TS<Int>, 3>> compose(Wiring &w)
        {
            auto lhs = wire<stdlib::const_, TSL<TS<Int>, 3>>(
                w, stdlib::make_list<Int>({Int{10}, Int{20}, Int{30}}));
            auto rhs = wire<stdlib::const_, TSL<TS<Int>, 3>>(
                w, stdlib::make_list<Int>({Int{1}, Int{2}, Int{3}}));
            return wire<stdlib::map_>(w, fn<stdlib::sub_>(), lhs, rhs)
                .as<TSL<TS<Int>, 3>>();
        }
    };
}  // namespace

TEST_CASE("map_: pass_through binds a TSD whole to every child")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Each child sees the WHOLE second dict (size 3); its keys {p,q,r} do not
    // join the lifecycle key set — only {a,b} from the multiplexed dict map.
    CHECK_OUTPUT((eval_node<MapPassThroughDictG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"p"s, 10}, {"q"s, 20}, {"r"s, 30}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}})));
}

TEST_CASE("map_: shared dictionary lookups schedule only selected consumers", "[map][sparse]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    CHECK_OUTPUT((eval_node<MapSharedLookupCounterG>(
        values<Value>(dict_delta<Str, TS<Str>>({{"a"s, "x"s}, {"b"s, "y"s}, {"c"s, "x"s}}),
                      none, none, dict_delta<Str, TS<Str>>({{"a"s, "y"s}}),
                      dict_delta<Str, TS<Str>>({}, {"c"s}), none,
                      dict_delta<Str, TS<Str>>({{"c"s, "x"s}})),
        values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}, {"z"s, 3}}),
                      dict_delta<Str, TS<Int>>({{"x"s, 4}}),
                      dict_delta<Str, TS<Int>>({{"z"s, 5}}), none, none,
                      dict_delta<Str, TS<Int>>({{"x"s, 6}}), none))),
        values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 1}, {"c"s, 1}}),
                      dict_delta<Str, TS<Int>>({{"a"s, 2}, {"c"s, 2}}), none,
                      dict_delta<Str, TS<Int>>({{"a"s, 3}}),
                      dict_delta<Str, TS<Int>>({}, {"c"s}), none,
                      dict_delta<Str, TS<Int>>({{"c"s, 1}})));
}

TEST_CASE("map_: a broadcast TSD update reaches every existing child")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapPassThroughDictG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none),
                     values<Value>(dict_delta<Str, TS<Int>>({{"p"s, 10}, {"q"s, 20}, {"r"s, 30}}),
                                   dict_delta<Str, TS<Int>>({{"s"s, 40}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 5}, {"b"s, 6}})));
}

TEST_CASE("map_: the first TSD passed to a generic child parameter multiplexes")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapFirstGenericTsdG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}})));
}

TEST_CASE("map_: a later same-key TSD passed to a generic child parameter multiplexes")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapSameKeyGenericsG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 10}, {"b"s, 20}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 11}, {"b"s, 22}})));
}

TEST_CASE("map_: a later different-key TSD passed to a generic child parameter is direct")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapGenericDictAfterMuxG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                                   dict_delta<Int, TS<Int>>({{3, 30}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 3}, {"b"s, 4}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}})));
}

TEST_CASE("map_: a non-TSD passed to a generic child parameter is direct")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapGenericOffsetG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none),
                     values<Int>(10, 20))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 11}, {"b"s, 12}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 21}, {"b"s, 22}})));
}

TEST_CASE("map_: a whole-TSD child parameter before the first multiplexed input is direct")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapConcreteDictBeforeMuxG>(
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                                   dict_delta<Int, TS<Int>>({{3, 30}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 3}, {"b"s, 4}}),
                               dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}})));
}

TEST_CASE("map_: no_key demultiplexes but is excluded from key inference")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Keys come from lhs only: {x, y}. x pairs (1 + 10); y's rhs element is
    // absent so its child stays pending; rhs's z never creates a child.
    CHECK_OUTPUT((eval_node<MapNoKeyG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}, {"z"s, 30}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 11}})));
}

TEST_CASE("map_: no_key keys are observably excluded from the inferred union")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // ReturnRightG can publish rhs independently of lhs. If the no_key input
    // contributed to the inferred union, its z key would therefore emit.
    CHECK_OUTPUT((eval_node<MapNoKeyUnionG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}})),
                     values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}, {"z"s, 30}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}})));
}

TEST_CASE("map_: pass_through keys are observably excluded from the inferred union")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // WholeDictSizeG does not depend on keys_source's value. If the
    // pass-through input contributed keys, p/q/r would therefore emit.
    CHECK_OUTPUT((eval_node<MapPassThroughUnionG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})),
                     values<Value>(dict_delta<Str, TS<Int>>(
                         {{"p"s, 10}, {"q"s, 20}, {"r"s, 30}})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 3}, {"b"s, 3}})));
}

TEST_CASE("map_: mismatched multiplexed key types retain the classifier diagnostic")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS_WITH(
        (eval_node<MapMismatchedKeyTypesG>(
            values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}})),
            values<Value>(dict_delta<Int, TS<Int>>({{1, 2}})))),
        Catch::Matchers::ContainsSubstring(
            "map_: every multiplexed TSD must share the same key type"));
}

TEST_CASE("map_: every multiplexed input no_key requires an explicit __keys__")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS_AS((eval_node<MapAllNoKeyG>(
                          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}})))),
                      std::invalid_argument);
}

TEST_CASE("map_: no_key with an explicit __keys__ drives the lifecycle from the key set")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapAllNoKeyExplicitKeysG>(
                     values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}})),
                     values<Value>(set_delta<Str>({"a"s, "c"s}, {})))),
                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"c"s, 4}})));
}

TEST_CASE("map_: explicit __keys__ drives children whose inputs are all broadcast")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapBroadcastExplicitKeysG>(
                     values<Int>(7, 8),
                     values<Value>(set_delta<Int>({0, 1}, {}), none))),
                 values<Value>(dict_delta<Int, TS<Int>>({{0, 7}, {1, 7}}),
                               dict_delta<Int, TS<Int>>({{0, 8}, {1, 8}})));
}

TEST_CASE("map_: a late explicit key samples a structured element")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapDelayedStructuredElementG>(
                     values<Value>(dict_delta<Str, TSS<Int>>(
                                       {{"a"s, set_delta<Int>({1, 2}, {})}}),
                                   none),
                     values<Value>(none, set_delta<Str>({"a"s}, {})))),
                 values<Value>(
                     none,
                     dict_delta<Str, DelayedMappedSetBundle>(
                         {{"a"s, tsb_delta<DelayedMappedSetBundle>(
                                      set_delta<Int>({1, 2}, {}))}})));
}

TEST_CASE("map_: a projected collection waits for its mapped bundle source")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<DelayedMappedBundleContainsG>(
                     values<Value>(set_delta<Str>({"a"s}, {}), none),
                     values<Value>(none,
                                   dict_delta<Str, TSS<Int>>(
                                       {{"a"s, set_delta<Int>({1}, {})}})))),
                 values<Bool>(none, true));
}

TEST_CASE("map_: a fixed structural child output can be copied as a whole value")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto inner = dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}});
    CHECK_OUTPUT((eval_node<TakeMappedDictBundleG>(
                     values<Value>(dict_delta<Str, TSD<Str, TS<Int>>>(
                         {{"branch"s, inner}})))),
                 values<Value>(dict_delta<Str, MappedDictBundle>(
                     {{"branch"s,
                       tsb_delta<MappedDictBundle>(
                           dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}}),
                           dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}}))}})));
}

TEST_CASE("map_: nested explicit-key maps resolve and execute through public wiring")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<NestedExplicitKeysMapG>(
                     values<Value>(set_delta<Int>({0, 1}, {})))),
                 values<Value>(dict_delta<Int, TSD<Int, TS<Int>>>(
                     {{0, dict_delta<Int, TS<Int>>({{0, 0}, {1, 0}})},
                      {1, dict_delta<Int, TS<Int>>({{0, 1}, {1, 1}})}})));
}

TEST_CASE("map_: a switch samples an unchanged nested map into its new branch")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<NestedExplicitKeysMapSwitchG>(
                     values<Value>(set_delta<Int>({0}, {}), none), values<Int>(0, 1))),
                 values<Value>(tsb_delta<NestedMapSwitchBundle>(
                                   Int{0}, dict_delta<Int, TSD<Int, TS<Int>>>(
                                               {{0, dict_delta<Int, TS<Int>>({{0, 0}})}})),
                               tsb_delta<NestedMapSwitchBundle>(
                                   Int{1}, dict_delta<Int, TSD<Int, TS<Int>>>(
                                               {{0, dict_delta<Int, TS<Int>>({{0, 0}})}}))));
}

TEST_CASE("map_ over TSL: pass_through keeps a same-size TSL whole")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Without the tag the second TSL would pair per index (11, 22, 33); with
    // pass_through every index adds the whole list's sum (60).
    CHECK_OUTPUT((eval_node<MapTslPassThroughG>(
                     values<Value>(list_delta<TS<Int>>({1, 2, 3})),
                     values<Value>(list_delta<TS<Int>>({10, 20, 30})))),
                 values<Value>(list_delta<TS<Int>>({61, 62, 63})));
}

TEST_CASE("map_ over TSL: lifted scalar add uses one specialised vector node")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapLiftedAddTslG>(
                     values<Value>(list_delta<TS<Int>>({1, 2, 3})),
                     values<Value>(list_delta<TS<Int>>({10, 20, 30})))),
                 values<Value>(list_delta<TS<Int>>({11, 22, 33})));

    CHECK_OUTPUT((eval_node<MapLiftedAddBroadcastG>(
                     values<Value>(list_delta<TS<Int>>({1, 2, 3})),
                     values<Int>(10))),
                 values<Value>(list_delta<TS<Int>>({11, 12, 13})));

    GraphBuilder gb = compile_subgraph<MapLiftedAddConstG>().graph_builder;
    CHECK(gb.node_count() == 3);   // two const sources + one lifted TSL map node

    GraphBuilder operator_fn_gb = compile_subgraph<MapOperatorSubConstG>().graph_builder;
    CHECK(operator_fn_gb.node_count() == 3);   // two const sources + one lifted TSL map node via fn<sub_>
}

TEST_CASE("map_ over dynamic TSL: lifted scalar kernels follow grow-only runtime length")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<MapLiftedDynamicAddTslG>(
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 2}}, {}, 2), dynamic_list_delta<TS<Int>>({{0, 3}})),
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 20}}, {}, 2), dynamic_list_delta<TS<Int>>({{0, 100}})))),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 11}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 22}}, {}, 2), dynamic_list_delta<TS<Int>>({{0, 103}})));
}

TEST_CASE("map_ over dynamic TSL: a shrinking source retires child graphs and truncates the output")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // Three indices, then the sources shrink to one. The map output must
    // truncate with them and report the removed indices (RFC 0031); the
    // surviving child keeps its own state, and a later re-grow builds a
    // fresh child (its counter restarts).
    CHECK_OUTPUT(
        (eval_node<MapDynamicCounterG>(values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
            dynamic_list_delta<TS<Int>>({{0, 4}}, {1, 2}, 1),
            dynamic_list_delta<TS<Int>>({{0, 5}, {1, 6}}, {}, 2)))),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 1}, {2, 1}}, {}, 3),
                      dynamic_list_delta<TS<Int>>({{0, 2}}, {1, 2}, 1),
                      dynamic_list_delta<TS<Int>>({{0, 3}, {1, 1}}, {}, 2)));
}

TEST_CASE("map_ over dynamic TSL: a lifted kernel truncates its output with the source")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<MapLiftedDynamicAddTslG>(
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2),
                          dynamic_list_delta<TS<Int>>({}, {1}, 1)),
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2),
                          dynamic_list_delta<TS<Int>>({}, {1}, 1)))),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 11}, {1, 22}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({}, {1}, 1)));
}

TEST_CASE("map_ over dynamic TSL: arbitrary graphs grow stable children and "
          "bind peers by index") {
    using namespace hgraph;
    stdlib::register_standard_operators();

    // lhs creates indices 0 and 1 immediately. rhs initially has only index
    // 0, so child 1 remains pending until rhs grows on the next cycle. The
    // scalar offset broadcasts to every child and ndx is an entry-owned TS.
    CHECK_OUTPUT(
        (eval_node<MapDynamicPairOffsetNdxG>(
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2), none, dynamic_list_delta<TS<Int>>({{0, 5}})),
            values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 20}}, {}, 2), none), values<Int>(100, none, 200))),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 111}}, {}, 2), dynamic_list_delta<TS<Int>>({{1, 123}}), dynamic_list_delta<TS<Int>>({{0, 215}, {1, 223}})));
}

TEST_CASE("map_ over dynamic TSL: composed structural child results retain their element schema")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<MapDynamicStructuralPairG>(values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{1, 2}}, {}, 2),
            dynamic_list_delta<TS<Int>>({{0, 3}})))),
        values<Value>(
            dynamic_list_delta<DynamicStructuralPair>(
                {{0, tsb_delta<DynamicStructuralPair>(Int{1}, Int{101})}}, {}, 1),
            dynamic_list_delta<DynamicStructuralPair>(
                {{1, tsb_delta<DynamicStructuralPair>(Int{2}, Int{102})}}, {}, 2),
            dynamic_list_delta<DynamicStructuralPair>(
                {{0, tsb_delta<DynamicStructuralPair>(Int{3}, Int{103})}})));
}

TEST_CASE("map_ over dynamic TSL: a typed graph preserves its keyed REF[TSB] terminal")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<MapDynamicLookupMappedBundleG>(
            values<Value>(dynamic_list_delta<TS<Str>>({{0, Str{"a"}}}, {}, 1)),
            values<Value>(dict_delta<Str, LookupMappedBundle>(
                {{"a"s, tsb_delta<LookupMappedBundle>(Int{1}, Str{"one"})}})))),
        values<Value>(dynamic_list_delta<TS<Str>>({{0, Str{"a"}}}, {}, 1)));
}

TEST_CASE("map_ over dynamic TSL: each index preserves isolated child state") {
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapDynamicCounterG>(
                     values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 2}}, {}, 2), dynamic_list_delta<TS<Int>>({{0, 3}})))),
                 values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 1}}, {}, 2), dynamic_list_delta<TS<Int>>({{0, 2}})));
}

TEST_CASE("map_ over dynamic TSL: child graphs use stable in-place slots") {
    using namespace hgraph;
    stdlib::register_standard_operators();
    dynamic_tsl_active_counts.clear();
    dynamic_tsl_constructed_counts.clear();
    dynamic_tsl_slot_block_counts.clear();

    CHECK_OUTPUT((eval_node<MapDynamicCounterObservedG>(
                     values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3), dynamic_list_delta<TS<Int>>({{0, 4}})))),
                 values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 1}, {2, 1}}, {}, 3), dynamic_list_delta<TS<Int>>({{0, 2}})));
    CHECK(dynamic_tsl_active_counts == std::vector<std::size_t>{3, 3});
    CHECK(dynamic_tsl_constructed_counts == std::vector<std::size_t>{3, 3});
    CHECK(dynamic_tsl_slot_block_counts == std::vector<std::size_t>{1, 1});
}

TEST_CASE("map_ over dynamic TSL: sink functions use the same indexed child "
          "runtime") {
    using namespace hgraph;
    stdlib::register_standard_operators();
    dynamic_tsl_sink_values.clear();

    const auto input =
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 20}}, {}, 2), dynamic_list_delta<TS<Int>>({{0, 30}}));
    CHECK_OUTPUT(eval_node<MapDynamicSinkG>(input), input);
    CHECK(dynamic_tsl_sink_values == std::vector<std::pair<Int, Int>>{{0, 10}, {1, 20}, {0, 30}});
}

TEST_CASE("map_ over a growing list stops dropped sink children and starts fresh ones on regrowth") {
    using namespace hgraph;
    stdlib::register_standard_operators();
    dynamic_tsl_sink_stops.clear();
    dynamic_tsl_sink_values.clear();
    const auto input = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}, {2, 30}}, {}, 3),
                                     dynamic_list_delta<TS<Int>>({}, {1, 2}, 1),
                                     dynamic_list_delta<TS<Int>>({{1, 40}}, {}, 2),
                                     dynamic_list_delta<TS<Int>>({{0, 50}}));
    CHECK_OUTPUT(eval_node<MapDynamicSinkG>(input), input);
    std::sort(dynamic_tsl_sink_values.begin(), dynamic_tsl_sink_values.end());
    CHECK(dynamic_tsl_sink_values == std::vector<std::pair<Int, Int>>{{0, 10}, {0, 50}, {1, 20}, {1, 40}, {2, 30}});
    // The first value identifies a child across evaluations. Siblings may stop in either order.
    REQUIRE(dynamic_tsl_sink_stops.size() == 4);
    std::sort(dynamic_tsl_sink_stops.begin(), dynamic_tsl_sink_stops.begin() + 2);
    std::sort(dynamic_tsl_sink_stops.begin() + 2, dynamic_tsl_sink_stops.end());
    CHECK(dynamic_tsl_sink_stops == std::vector<Int>{20, 30, 10, 40});
}

TEST_CASE("map_ over fixed TSL: sink functions expand once per index") {
    using namespace hgraph;
    stdlib::register_standard_operators();
    dynamic_tsl_sink_values.clear();

    const auto input = values<Value>(list_delta<TS<Int>>({10, 20}), list_delta<TS<Int>>({{1, 30}}));
    CHECK_OUTPUT(eval_node<MapFixedTslSinkG>(input), input);
    CHECK(dynamic_tsl_sink_values == std::vector<std::pair<Int, Int>>{{0, 10}, {1, 20}, {1, 30}});
}

TEST_CASE("map_ over a fixed TSL validates the sink input schema") {
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS(eval_node<MapMismatchedTslSinkG>(values<Value>(list_delta<TS<Int>>({1, 2}))));
}

TEST_CASE("map_ over dynamic TSL: pass_through broadcasts the whole peer list") {
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT(
        (eval_node<MapDynamicPassThroughG>(values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1), none),
                                           values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2), dynamic_list_delta<TS<Int>>({{2, 30}}, {}, 3)))),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 3}}, {}, 1), dynamic_list_delta<TS<Int>>({{0, 4}})));
}

TEST_CASE("map_ over dynamic TSL: pass-through child outputs forward elements (hgraph#2004)") {
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto input = values<Value>(
        dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2),
        dynamic_list_delta<TS<Int>>({{0, 10}}),
        dynamic_list_delta<TS<Int>>({{2, 30}}, {}, 3),
        dynamic_list_delta<TS<Int>>({}, {1, 2}, 1),
        dynamic_list_delta<TS<Int>>({}, {0}, 0),
        dynamic_list_delta<TS<Int>>({{0, 40}}, {}, 1));
    CHECK_OUTPUT(eval_node<MapDynamicIdentityG>(input), input);
}

TEST_CASE("map_ over TSL: lifted standard kernels cover subtraction division and min") {
    using namespace hgraph;
    stdlib::register_standard_operators();

    CHECK_OUTPUT((eval_node<MapLiftedSubTslG>(values<Value>(list_delta<TS<Int>>({10, 20, 30})),
                                              values<Value>(list_delta<TS<Int>>({1, 2, 3})))),
                 values<Value>(list_delta<TS<Int>>({9, 18, 27})));

    CHECK_OUTPUT((eval_node<MapLiftedDivTslG>(values<Value>(list_delta<TS<Int>>({10, 20, 30})),
                                              values<Value>(list_delta<TS<Int>>({2, 5, 4})))),
                 values<Value>(list_delta<TS<Float>>({Float{5.0}, Float{4.0}, Float{7.5}})));

    CHECK_OUTPUT((eval_node<MapOperatorDivTslG>(
                     values<Value>(list_delta<TS<Int>>({10, 20, 30})),
                     values<Value>(list_delta<TS<Int>>({2, 5, 4})))),
                 values<Value>(list_delta<TS<Float>>({Float{5.0}, Float{4.0}, Float{7.5}})));

    CHECK_OUTPUT((eval_node<MapLiftedMinBroadcastG>(
                     values<Value>(list_delta<TS<Int>>({10, 2, 30})),
                     values<Int>(5))),
                 values<Value>(list_delta<TS<Int>>({5, 2, 5})));
}

TEST_CASE("map_ over TSL: no_key is rejected (TSD maps only)")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    REQUIRE_THROWS_AS((eval_node<MapTslNoKeyG>(values<Value>(list_delta<TS<Int>>({1, 2, 3})))),
                      std::invalid_argument);
}

TEST_CASE("map_ publishes keyed nested-graph debugger navigation")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    GraphBuilder builder = build_graph<MapKwargsMixedCollectionGraph>();
    bool found = false;
    for (const NodeBuilder &node : builder.nodes())
    {
        const DebugDescriptor *debug = node.type().record()->debug;
        if (node.type().schema()->node_kind != NodeKind::Nested || debug == nullptr ||
            debug->dynamic_layout == nullptr)
            continue;
        REQUIRE(debug->layout == DebugLayoutKind::Node);
        REQUIRE(debug->key_type != nullptr);
        REQUIRE(debug->element_type != nullptr);
        REQUIRE(debug->dynamic_layout->kind == DebugDynamicKind::StableSlots);
        REQUIRE(has_flag(debug->dynamic_layout->flags, DebugDynamicFlags::HasSlotState));
        REQUIRE(has_flag(debug->dynamic_layout->flags, DebugDynamicFlags::ElementsArePointers));
        REQUIRE(has_flag(debug->dynamic_layout->flags, DebugDynamicFlags::KeysAreOwners));
        found = true;
    }
    REQUIRE(found);
}

TEST_CASE("map_: a user overload may select on the wired function identity")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    register_graph_overload<stdlib::map_, MapIdentitySpecialization>();

    const auto input = values<Value>(
        dict_delta<Str, TS<Int>>({{Str{"a"}, 1}, {Str{"b"}, 2}}));
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSD<Str, TS<Int>>>(
            fn<MapOverloadMarkerG>(), input)),
        values<Value>(dict_delta<Str, TS<Int>>(
            {{Str{"a"}, 10}, {Str{"b"}, 20}})));
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSD<Str, TS<Int>>>(fn<AddOneG>(), input)),
        values<Value>(dict_delta<Str, TS<Int>>(
            {{Str{"a"}, 2}, {Str{"b"}, 3}})));
}

TEST_CASE("map_: projected dictionary removals survive an unchanged bundle field endpoint")
{
    stdlib::register_standard_operators();
    const auto input = values<Value>(
        removal_partitions(removal_map({{1, 1.0}, {2, 2.0}})),
        removal_partitions(removal_map({{2, 2.0}})),
        removal_partitions(std::nullopt),
        removal_partitions(removal_map({{1, 3.0}})),
        removal_partitions(std::nullopt));
    SECTION("mapped projection")
    {
        CHECK_OUTPUT((eval_node<ProjectRemovalG<RemovalProjection::Mapped, false>>(input)),
                     values<Int>(2, 1, 0, 1, 0));
        CHECK_OUTPUT((eval_node<ProjectRemovalG<RemovalProjection::Mapped, true>>(input)),
                     values<Int>(0, 1, 1, 0, 1));
    }
    SECTION("attribute projection")
    {
        CHECK_OUTPUT((eval_node<ProjectRemovalG<RemovalProjection::Attribute, false>>(input)),
                     values<Int>(2, 1, 0, 1, 0));
        CHECK_OUTPUT((eval_node<ProjectRemovalG<RemovalProjection::Attribute, true>>(input)),
                     values<Int>(0, 1, 1, 0, 1));
    }
}

namespace
{
    struct PartitionListSummary
    {
        static constexpr auto name = "partition_list_summary";
        static void eval(In<"ts", TSL<TS<Int>>> ts, Out<TS<Str>> out)
        {
            Str value = std::to_string(ts.size());
            for (std::size_t i = 0; i < ts.size(); ++i)
                if (ts[i].valid()) value += ":" + std::to_string(i) + "=" + std::to_string(ts[i].value());
            out.set(value);
        }
    };

    template<std::size_t Group, std::size_t Count>
    struct PartitionDynamicCounter
    {
        static constexpr auto name = "partition_dynamic_counter";
        static Port<TS<Str>> compose(Wiring &w, Port<TSL<TS<Int>>> ts)
        {
            auto mapped = stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<CounterNode>(), "ndx", false, {ts.erased()}, true, {Group, Count});
            const std::array<WiringPortRef, 1> triggers{ts.erased()};
            wire_map_active_count_recorder(w, mapped, triggers, dynamic_tsl_active_counts,
                                           &dynamic_tsl_constructed_counts);
            return wire<PartitionListSummary>(w, Port<TSL<TS<Int>>>{w, mapped});
        }
    };

    struct PartitionDynamicPair
    {
        static constexpr auto name = "partition_dynamic_pair";
        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> lhs,
                                         Port<TSL<TS<Int>>> rhs, Port<TS<Int>> offset)
        {
            return Port<TSL<TS<Int>>>{w, stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<AddDynamicPairOffsetNdxG>(), "ndx", true,
                {lhs.erased(), rhs.erased(), offset.erased()}, true, {1, 2})};
        }
    };

    struct PartitionDynamicBroadcast
    {
        static constexpr auto name = "partition_dynamic_broadcast";
        static Port<TSL<TS<Int>>> compose(Wiring &w, Port<TSL<TS<Int>>> ts,
                                         Port<TSL<TS<Int>>> whole)
        {
            return Port<TSL<TS<Int>>>{w, stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<ElemPlusDynamicListSizeG>(), "ndx", false,
                {ts.erased(), stdlib::pass_through(whole).erased()}, true, {1, 2})};
        }
    };

    template <std::size_t Size>
    struct PartitionFixedIdentity
    {
        static constexpr auto name = "partition_fixed_identity";
        static Port<TSL<TS<Int>, Size>> compose(Wiring &w, Port<TSL<TS<Int>, Size>> ts)
        {
            return Port<TSL<TS<Int>, Size>>{w, stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<IdentityG>(), "ndx", false, {ts.erased()}, true, {1, 2})};
        }
    };

    template <std::size_t Size>
    struct PartitionTslSink
    {
        static constexpr auto name = "partition_tsl_sink";
        static Port<TSL<TS<Int>, Size>> compose(Wiring &w, Port<TSL<TS<Int>, Size>> ts)
        {
            (void)stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<DynamicTslSinkNode>(), "ndx", true, {ts.erased()}, false, {1, 2});
            return ts;
        }
    };
}

TEST_CASE("partitioned TSL map allocates only owned children and preserves logical indices", "[map][partition]")
{
    stdlib::register_standard_operators();
    dynamic_tsl_active_counts.clear();
    dynamic_tsl_constructed_counts.clear();
    CHECK_OUTPUT((eval_node<PartitionDynamicCounter<1, 3>>(values<Value>(
        dynamic_list_delta<TS<Int>>({{0, 10}, {1, 11}, {2, 12}, {3, 13}, {4, 14}}, {}, 5),
        dynamic_list_delta<TS<Int>>({{1, 21}}, {2, 3, 4}, 2),
        dynamic_list_delta<TS<Int>>({{1, 31}, {2, 32}, {3, 33}, {4, 34}}, {}, 5)))),
        values<Str>("5:1=1:4=1", "2:1=2", "5:1=3:4=1"));
    CHECK(dynamic_tsl_active_counts == std::vector<std::size_t>{2, 1, 2});
    CHECK(dynamic_tsl_constructed_counts == std::vector<std::size_t>{2, 1, 2});
}

TEST_CASE("partitioned TSL map preserves ndx and phantom peers", "[map][partition]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<PartitionDynamicPair>(
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2), none),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 20}}, {}, 2)),
        values<Int>(100, none)),
        values<Value>(none, dynamic_list_delta<TS<Int>>({{1, 123}})));
}

TEST_CASE("partitioned TSL map keeps whole pass-through lists", "[map][partition]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<PartitionDynamicBroadcast>(
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2), none),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1), dynamic_list_delta<TS<Int>>({{1, 20}}, {}, 2))),
        values<Value>(dynamic_list_delta<TS<Int>>({{1, 3}}, {}, 2), dynamic_list_delta<TS<Int>>({{1, 4}})));
}

TEST_CASE("partitioned fixed TSL map supports identity and empty partitions", "[map][partition]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<PartitionFixedIdentity<3>>(values<Value>(list_delta<TS<Int>>({10, 20, 30}))),
                 values<Value>(list_delta<TS<Int>>({none, 20, none})));
    CHECK_OUTPUT(eval_node<PartitionFixedIdentity<1>>(values<Value>(list_delta<TS<Int>>({10}))),
                 values<Value>(none));
}

TEST_CASE("partitioned fixed and dynamic TSL sinks execute only assigned indices", "[map][partition]")
{
    stdlib::register_standard_operators();
    dynamic_tsl_sink_values.clear();
    const auto fixed = values<Value>(list_delta<TS<Int>>({10, 20, 30, 40}));
    CHECK_OUTPUT(eval_node<PartitionTslSink<4>>(fixed), fixed);
    CHECK(dynamic_tsl_sink_values == std::vector<std::pair<Int, Int>>{{1, 20}, {3, 40}});
    dynamic_tsl_sink_values.clear();
    const auto dynamic = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}, {2, 30}, {3, 40}}, {}, 4));
    CHECK_OUTPUT(eval_node<PartitionTslSink<unbounded_tsl_size>>(dynamic), dynamic);
    CHECK(dynamic_tsl_sink_values == std::vector<std::pair<Int, Int>>{{1, 20}, {3, 40}});
}

namespace
{
    template <std::size_t Size, bool PassThrough>
    struct PartitionFixedBroadcast
    {
        static constexpr auto name = "partition_fixed_broadcast";
        static Port<TSL<TS<Int>, Size>> compose(Wiring &w, Port<TSL<TS<Int>, Size>> ts,
                                               Port<TSL<TS<Int>, 3>> whole)
        {
            auto peer = whole.erased();
            if constexpr (PassThrough) peer = peer.with_arg_tag(WiringPortRef::ArgTag::PassThrough);
            return Port<TSL<TS<Int>, Size>>{w, stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<ElemPlusListSumG>(), "ndx", false, {ts.erased(), peer}, true, {1, 2})};
        }
    };

    struct JoinPartitionSummaries
    {
        static constexpr auto name = "join_partition_summaries";
        static void eval(In<"lhs", TS<Str>> lhs, In<"rhs", TS<Str>> rhs, Out<TS<Str>> out)
        {
            out.set(lhs.value() + ";" + rhs.value());
        }
    };

    struct BothDynamicPartitions
    {
        static constexpr auto name = "both_dynamic_partitions";
        static Port<TS<Str>> compose(Wiring &w, Port<TSL<TS<Int>>> ts)
        {
            auto first = stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<CounterNode>(), "ndx", false, {ts.erased()}, true, {0, 2});
            auto second = stdlib::higher_order_impl_detail::wire_map_tsl(
                w, fn<CounterNode>(), "ndx", false, {ts.erased()}, true, {1, 2});
            return wire<JoinPartitionSummaries>(w,
                wire<PartitionListSummary>(w, Port<TSL<TS<Int>>>{w, first}),
                wire<PartitionListSummary>(w, Port<TSL<TS<Int>>>{w, second}));
        }
    };
}

TEST_CASE("partitioned fixed TSL broadcasts different-size and explicitly tagged lists", "[map][partition]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT((eval_node<PartitionFixedBroadcast<2, false>>(
        values<Value>(list_delta<TS<Int>>({10, 20})),
        values<Value>(list_delta<TS<Int>>({1, 2, 3})))),
        values<Value>(list_delta<TS<Int>>({none, 26})));
    CHECK_OUTPUT((eval_node<PartitionFixedBroadcast<3, true>>(
        values<Value>(list_delta<TS<Int>>({10, 20, 30})),
        values<Value>(list_delta<TS<Int>>({1, 2, 3})))),
        values<Value>(list_delta<TS<Int>>({none, 26, none})));
}

TEST_CASE("partitioned TSL map interning keeps distinct worker assignments", "[map][partition]")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<BothDynamicPartitions>(values<Value>(
        dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}, {2, 30}}, {}, 3))),
        values<Str>("3:0=1:2=1;2:1=1"));
}

TEST_CASE("partitioned TSL map rejects invalid worker assignments", "[map][partition]")
{
    stdlib::register_standard_operators();
    const auto input = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1));
    REQUIRE_THROWS_WITH((eval_node<PartitionDynamicCounter<0, 0>>(input)),
                        Catch::Matchers::ContainsSubstring("invalid list partition"));
    REQUIRE_THROWS_WITH((eval_node<PartitionDynamicCounter<2, 2>>(input)),
                        Catch::Matchers::ContainsSubstring("invalid list partition"));
}

namespace {
    struct PublishSelectedReference {
        static void eval(In<"ts", TS<Int>, InputActivity::Passive> ts,
                         In<"publish", TS<Bool>> publish, Out<REF<TS<Int>>> out) {
            if (publish.value()) { out.set(ts.base().reference()); }
        }
    };
    struct TwoLateReferenceLookups {
        static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> ts, Port<TS<Bool>> publish) {
            auto mapped = wire<stdlib::map_>(w, fn<PublishSelectedReference>(), ts, publish)
                              .as<TSD<Int, TS<Int>>>();
            return wire<stdlib::add_>(w, wire<stdlib::getitem_>(w, mapped, Int{0}),
                                        wire<stdlib::getitem_>(w, mapped, Int{1})).as<TS<Int>>();
        }
    };
}
TEST_CASE("map_: keyed lookups observe every late reference binding in one tick", "[map][keyed]") {
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<TwoLateReferenceLookups>(
        values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 10}}),
                      dict_delta<Int, TS<Int>>({{0, 2}, {1, 20}})),
        values<Bool>(false, true)), values<Int>(none, 22));
}


TEST_CASE("compiled map: a keyed sink starts fresh on reinsertion")
{
    using namespace hgraph;
    mapped_sink_values.clear();
    mapped_sink_starts = mapped_sink_stops = 0;
    const auto inputs = values<Value>(
        dict_delta<Int, TS<Int>>({{1, 10}}), dict_delta<Int, TS<Int>>({{2, 20}}),
        dict_delta<Int, TS<Int>>({{1, 30}}), dict_delta<Int, TS<Int>>({}, {1}),
        dict_delta<Int, TS<Int>>({{1, 7}}));
    CHECK_OUTPUT(eval_node<CompiledMapSink>(inputs), inputs);
    CHECK(mapped_sink_values == std::vector<std::pair<Int, Int>>{{1, 10}, {2, 20}, {1, 30}, {1, 7}});
    CHECK(mapped_sink_starts == 3);
    CHECK(mapped_sink_stops == 3);
}

TEST_CASE("compiled map: dynamic lists broadcast whole ports and pass their index")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<CompiledListMap>(
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2), none), values<Int>(2, 3)),
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 12}, {1, 23}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({{0, 13}, {1, 24}})));
}

TEST_CASE("compiled map: a child resizes its dynamic list output through a list element", "[map]")
{
    using namespace hgraph;
    CHECK_OUTPUT(
        eval_node<CompiledNestedDynamicListMap>(values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 2}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{0, 1}}),
            dynamic_list_delta<TS<Int>>({{1, 3}}, {}, 2))),
        values<Value>(
            dynamic_list_delta<DynamicIntList>(
                {{0, dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2)}}, {}, 1),
            dynamic_list_delta<DynamicIntList>(
                {{0, dynamic_list_delta<TS<Int>>({{0, 1}}, {1}, 1)}}),
            dynamic_list_delta<DynamicIntList>(
                {{1, dynamic_list_delta<TS<Int>>({{0, 3}, {1, 4}, {2, 5}}, {}, 3)}}, {}, 2)));
}

TEST_CASE("compiled map: a child resizes its dynamic list output through a dictionary element", "[map]")
{
    using namespace hgraph;
    CHECK_OUTPUT(
        eval_node<CompiledKeyedDynamicListMap>(values<Value>(
            dict_delta<Int, TS<Int>>({{4, 2}}),
            dict_delta<Int, TS<Int>>({{4, 1}}),
            dict_delta<Int, TS<Int>>({{7, 3}}))),
        values<Value>(
            dict_delta<Int, DynamicIntList>(
                {{4, dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2)}}),
            dict_delta<Int, DynamicIntList>(
                {{4, dynamic_list_delta<TS<Int>>({{0, 1}}, {1}, 1)}}),
            dict_delta<Int, DynamicIntList>(
                {{7, dynamic_list_delta<TS<Int>>({{0, 3}, {1, 4}, {2, 5}}, {}, 3)}})));
}

TEST_CASE("compiled map: dynamic child resize matches standalone empty and truncation semantics", "[map]")
{
    using namespace hgraph;
    const auto actions = values<Int>(0, 0, 99, -2, 99, -1, 0, 99, 1, 0, 98);
    const auto expected = eval_node<ResizeDynamicListAction>(actions);
    std::vector<std::optional<Value>> list_inputs;
    std::vector<std::optional<Value>> dict_inputs;
    std::vector<std::optional<Value>> list_expected;
    std::vector<std::optional<Value>> dict_expected;
    for (std::size_t index = 0; index < actions.size(); ++index)
    {
        const Int action = actions[index].value();
        list_inputs.push_back(index == 0 ? dynamic_list_delta<TS<Int>>({{0, action}}, {}, 1)
                                         : dynamic_list_delta<TS<Int>>({{0, action}}));
        dict_inputs.push_back(dict_delta<Int, TS<Int>>({{4, action}}));
        if (!expected[index].has_value())
        {
            list_expected.push_back(std::nullopt);
            // TS-7: a bare child invalidation marks the owning dictionary
            // modified, with no valid child to report. Every other quiet
            // standalone cycle must also be quiet on the dictionary.
            if (action == -1) { dict_expected.push_back(dict_delta<Int, DynamicIntList>({})); }
            else { dict_expected.push_back(std::nullopt); }
            continue;
        }
        const auto &delta = expected[index].value();
        list_expected.push_back(dynamic_list_delta<DynamicIntList>(
            {{0, delta}}, {}, index == 0 ? std::optional<std::size_t>{1} : std::nullopt));
        dict_expected.push_back(dict_delta<Int, DynamicIntList>({{4, delta}}));
    }
    CHECK_OUTPUT(eval_node<CompiledNestedDynamicListActionMap>(list_inputs), list_expected);
    // Cycle 1 repeats the resize to zero: nothing is published and a consumer
    // of the mapped dictionary does not wake.
    REQUIRE_FALSE(expected[1].has_value());
    RecordMappedDictWakes::cycles.clear();
    CHECK_OUTPUT(eval_node<ObservedKeyedDynamicListActionMap>(dict_inputs), dict_expected);
    CHECK(RecordMappedDictWakes::cycles == std::vector<std::size_t>{0, 2, 3, 4, 5, 6, 7, 8, 9, 10});
}

TEST_CASE("compiled map: fixed child lists still write and reject resize", "[map]")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<CompiledFixedIntListMap>(values<Value>(dynamic_list_delta<TS<Int>>({{0, 7}}, {}, 1))),
                 values<Value>(dynamic_list_delta<FixedIntList>(
                     {{0, list_delta<TS<Int>>({{0, 7}, {1, 8}})}}, {}, 1)));
    REQUIRE_THROWS_WITH(
        eval_node<CompiledFixedIntListResizeMap>(values<Value>(dynamic_list_delta<TS<Int>>({{0, 7}}, {}, 1))),
        Catch::Matchers::ContainsSubstring("TSLOutputView::resize requires a dynamic TSL output"));
}

TEST_CASE("compiled map: a published empty dynamic list produces a valid empty result", "[map]")
{
    using namespace hgraph;
    const auto empty = dynamic_list_delta<TS<Int>>({}, {}, 0);
    CHECK_OUTPUT(eval_node<CompiledListMap>(
        values<Value>(none, empty, empty, dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2), empty),
        values<Int>(2, 2, 2, 2, 2)),
        values<Value>(none, dynamic_list_delta<TS<Int>>({}), none,
                      dynamic_list_delta<TS<Int>>({{0, 4}, {1, 6}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({}, {0, 1}, 0)));
}

TEST_CASE("compiled map: withdrawing a dynamic list withdraws the mapped result", "[map]")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<CompiledListMapValidity>(values<Int>(none, 0, -1, -1, 0, 3, -1, 0)),
                 values<Bool>(none, true, false, none, true, true, false, true));
}

TEST_CASE("lifted map: empty dynamic lists publish and withdrawn lists become invalid", "[map]")
{
    stdlib::register_standard_operators();
    const auto empty = dynamic_list_delta<TS<Int>>({}, {}, 0);
    CHECK_OUTPUT(eval_node<LiftedNegateList>(values<Value>(
                     none, empty, empty, dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2), empty)),
                 values<Value>(none, dynamic_list_delta<TS<Int>>({}), none,
                               dynamic_list_delta<TS<Int>>({{0, -2}, {1, -3}}, {}, 2),
                               dynamic_list_delta<TS<Int>>({}, {0, 1}, 0)));
    CHECK_OUTPUT(eval_node<LiftedListMapValidity>(values<Int>(none, 0, 0, 2, 0, -1, -1, 0, 2, -1)),
                 values<Bool>(none, true, none, true, true, false, none, true, true, false));
}

TEST_CASE("compiled map: dynamic list references can withdraw and reconnect", "[map]")
{
    const auto connected = values<Bool>(true, false, none, true);
    const auto expected = values<Bool>(true, false, none, true);
    for (const auto &initial : {dynamic_list_delta<TS<Int>>({}, {}, 0),
                                dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2)}) {
        const auto source = values<Value>(initial);
        CHECK_OUTPUT(eval_node<CompiledReferencedListMapValidity>(connected, source), expected);
        CHECK_OUTPUT(eval_node<CompiledSwitchedListMapValidity>(connected, source, values<Value>(none)), expected);
    }
}


TEST_CASE("compiled map preserves a growing position when its producer withdraws")
{
    using namespace hgraph;
    CHECK_OUTPUT(eval_node<ReadCompiledMappedValues>(
        values<Value>(dynamic_list_delta<TS<Int>>({{0, 7}, {1, 42}}, {}, 2),
                      dynamic_list_delta<TS<Int>>({{0, -1}}), none, dynamic_list_delta<TS<Int>>({{0, 11}})),
        values<Int>(0, 1, 2, 3)),
        values<Str>("2:7:42", "2:invalid:42", "2:invalid:42", "2:11:42"));
}

TEST_CASE("map_ over dynamic TSL: a REF retarget between populated lists recomputes (#1947)", "[map]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();
    const auto pick_b = values<Bool>(false, true, true);
    {
        const auto a = values<Value>(dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2));
        const auto b = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2));
        const auto expected = values<Value>(dynamic_list_delta<TS<Int>>({{0, -2}, {1, -3}}, {}, 2),
                                            dynamic_list_delta<TS<Int>>({{0, -10}, {1, -20}}), none);
        CHECK_OUTPUT(eval_node<CompiledRetargetedListMap<GrowingIntList>>(pick_b, a, b), expected);
        CHECK_OUTPUT(eval_node<LiftedRetargetedListMap<GrowingIntList>>(pick_b, a, b), expected);
    }
    {
        // The retarget coincides with a tick in the NEW target: the list has a
        // delta, yet the untouched element must still follow the new list.
        const auto a = values<Value>(dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2));
        // Same-target control (#1958): with ``b`` still selected, a later tick
        // on ``b[0]`` alone updates only index 0.
        const auto b = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2),
                                     dynamic_list_delta<TS<Int>>({{0, 11}}),
                                     dynamic_list_delta<TS<Int>>({{0, 12}}));
        const auto expected = values<Value>(dynamic_list_delta<TS<Int>>({{0, -2}, {1, -3}}, {}, 2),
                                            dynamic_list_delta<TS<Int>>({{0, -11}, {1, -20}}),
                                            dynamic_list_delta<TS<Int>>({{0, -12}}));
        CHECK_OUTPUT(eval_node<CompiledRetargetedListMap<GrowingIntList>>(pick_b, a, b), expected);
        CHECK_OUTPUT(eval_node<LiftedRetargetedListMap<GrowingIntList>>(pick_b, a, b), expected);
    }
    {
        // ... and with a tick in the list being left.
        const auto a = values<Value>(dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2),
                                     dynamic_list_delta<TS<Int>>({{1, 4}}));
        const auto b = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2));
        const auto expected = values<Value>(dynamic_list_delta<TS<Int>>({{0, -2}, {1, -3}}, {}, 2),
                                            dynamic_list_delta<TS<Int>>({{0, -10}, {1, -20}}), none);
        CHECK_OUTPUT(eval_node<CompiledRetargetedListMap<GrowingIntList>>(pick_b, a, b), expected);
        CHECK_OUTPUT(eval_node<LiftedRetargetedListMap<GrowingIntList>>(pick_b, a, b), expected);
    }
    {
        const auto a = values<Value>(list_delta<TS<Int>>({2, 3}));
        const auto b = values<Value>(list_delta<TS<Int>>({10, 20}), list_delta<TS<Int>>({11, none}));
        const auto expected = values<Value>(list_delta<TS<Int>>({-2, -3}), list_delta<TS<Int>>({-11, -20}), none);
        CHECK_OUTPUT(eval_node<LiftedRetargetedListMap<FixedIntList>>(pick_b, a, b), expected);
    }
    {
        const auto a = values<Value>(list_delta<TS<Int>>({2, 3}));
        const auto b = values<Value>(list_delta<TS<Int>>({10, 20}));
        const auto expected = values<Value>(list_delta<TS<Int>>({-2, -3}), list_delta<TS<Int>>({-10, -20}), none);
        CHECK_OUTPUT(eval_node<LiftedRetargetedListMap<FixedIntList>>(pick_b, a, b), expected);
    }
}

TEST_CASE("compiled map forwards in-range removals and republication without retiring a growing list child", "[map]")
{
    dynamic_tsl_active_counts.clear();
    const auto input = values<Value>(
        dynamic_list_delta<TS<Int>>({{0, 4}, {1, 9}}, {}, 2),
        dynamic_list_delta<TS<Int>>({}, {1}),
        dynamic_list_delta<TS<Int>>({{1, 12}}),
        dynamic_list_delta<TS<Int>>({}, {1}, 1));
    CHECK_OUTPUT(eval_node<ObservedListPassThrough>(input), input);
    CHECK(dynamic_tsl_active_counts == std::vector<std::size_t>{2, 2, 2, 1});
}

TEST_CASE("compiled map omits a vacant position when retargeting a growing list", "[map]")
{
    const auto a = dynamic_list_delta<TS<Int>>({{0, 4}, {1, 9}}, {}, 2);
    for (const bool previously_published : {false, true})
    {
        CAPTURE(previously_published);
        const auto b = previously_published ? dynamic_list_delta<TS<Int>>({{0, 10}, {1, 11}}, {}, 2)
                                            : dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 2);
        const auto publish = dynamic_list_delta<TS<Int>>({{1, 12}});
        auto edits = values<Value>(b, none, none, publish);
        if (previously_published) { edits[1] = dynamic_list_delta<TS<Int>>({}, {1}); }
        CHECK_OUTPUT(eval_node<ObservedRetargetedList>(values<Bool>(false, none, true, none), values<Value>(a), edits),
                     values<Value>(a, none, dynamic_list_delta<TS<Int>>({{0, 10}}), publish));
    }
}

TEST_CASE("compiled map forwards a growing dictionary position's key-set clear and republication", "[map]")
{
    stdlib::register_standard_operators();
    using Dict = TSD<Str, TS<Int>>;
    const auto input = values<Value>(
        dynamic_list_delta<Dict>({{0, dict_delta<Str, TS<Int>>({{"a"s, 4}})},
                                  {1, dict_delta<Str, TS<Int>>({{"b"s, 9}})}}, {}, 2),
        dynamic_list_delta<Dict>({}, {1}),
        dynamic_list_delta<Dict>({{1, dict_delta<Str, TS<Int>>({{"c"s, 12}})}}));
    CHECK_OUTPUT(eval_node<CompiledDynamicListKeySetMap>(input),
                 values<Value>(dynamic_list_delta<TSS<Str>>({{0, set_delta<Str>({"a"s}, {})},
                                                              {1, set_delta<Str>({"b"s}, {})}}, {}, 2),
                               dynamic_list_delta<TSS<Str>>({}, {1}),
                               dynamic_list_delta<TSS<Str>>({{1, set_delta<Str>({"c"s}, {})}})));
}

TEST_CASE("compiled::map_ over dynamic TSL: pass-through boundary outputs forward elements, indices, broadcasts, and key sets (hgraph#2004)",
          "[map]")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    // 1. Direct element pass-through: grow, update, grow, shrink, empty, regrow.
    {
        const auto input = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2),
            dynamic_list_delta<TS<Int>>({{0, 10}}),
            dynamic_list_delta<TS<Int>>({{2, 30}}, {}, 3),
            dynamic_list_delta<TS<Int>>({}, {1, 2}, 1),
            dynamic_list_delta<TS<Int>>({}, {0}, 0),
            dynamic_list_delta<TS<Int>>({{0, 40}}, {}, 1));
        CHECK_OUTPUT(eval_node<CompiledDynamicListIdentityMap>(input), input);
    }

    // 2. Leading index (ndx) pass-through: quiet on element updates, emits on grow/shrink.
    {
        const auto input = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2),
            dynamic_list_delta<TS<Int>>({{0, 99}}),
            dynamic_list_delta<TS<Int>>({{2, 30}}, {}, 3),
            dynamic_list_delta<TS<Int>>({}, {1, 2}, 1));
        CHECK_OUTPUT(eval_node<CompiledDynamicListIndexPassThroughMap>(input),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({{0, 0}, {1, 1}}, {}, 2),
                         none,
                         dynamic_list_delta<TS<Int>>({{2, 2}}, {}, 3),
                         dynamic_list_delta<TS<Int>>({}, {1, 2}, 1)));
    }

    // 3. Broadcast pass-through: new slots sample an already-valid broadcast; broadcast ticks reach all live slots.
    {
        const auto input = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{1, 2}}, {}, 2),
            none,
            dynamic_list_delta<TS<Int>>({}, {1}, 1));
        const auto broadcast = values<Int>(100, none, 200, none);
        CHECK_OUTPUT(eval_node<CompiledDynamicListBroadcastPassThroughMap>(input, broadcast),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({{0, 100}}, {}, 1),
                         dynamic_list_delta<TS<Int>>({{1, 100}}, {}, 2),
                         dynamic_list_delta<TS<Int>>({{0, 200}, {1, 200}}),
                         dynamic_list_delta<TS<Int>>({}, {1}, 1)));
    }

    // 4. Two dynamic TSLs of differing lengths returning the second element:
    //    slot 1 binds when rhs grows and unbinds cleanly when rhs shrinks while lhs stays length 2.
    {
        const auto lhs = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, 2),
            none,
            none,
            none);
        const auto rhs = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{1, 20}}, {}, 2),
            dynamic_list_delta<TS<Int>>({}, {1}, 1),
            dynamic_list_delta<TS<Int>>({{1, 30}}, {}, 2));
        CHECK_OUTPUT(eval_node<CompiledDynamicListTwoListsSecondPassThroughMap>(lhs, rhs),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 2),
                         dynamic_list_delta<TS<Int>>({{1, 20}}),
                         none,
                         dynamic_list_delta<TS<Int>>({{1, 30}})));
    }

    // 5. Retargeting REF<TSL<TS<Int>>> with a pass-through child (same length, shrink, empty, regrow).
    {
        const auto pick_b = values<Bool>(false, true, true);
        const auto a = values<Value>(dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2));
        const auto b = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, 2),
                                     dynamic_list_delta<TS<Int>>({{0, 11}}),
                                     dynamic_list_delta<TS<Int>>({{0, 12}}));
        CHECK_OUTPUT(eval_node<CompiledDynamicListRetargetedIdentityMap>(pick_b, a, b),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2),
                         dynamic_list_delta<TS<Int>>({{0, 11}, {1, 20}}),
                         dynamic_list_delta<TS<Int>>({{0, 12}})));
    }
    {
        // Retarget between differing lengths (2 -> 1 -> empty REF -> 2).
        const auto choice = values<Int>(0, 1, 2, 0);
        const auto a = values<Value>(dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2));
        const auto b = values<Value>(dynamic_list_delta<TS<Int>>({{0, 10}}, {}, 1));
        CHECK_OUTPUT(eval_node<CompiledDynamicListRetargetOrEmptyIdentityMap>(choice, a, b),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2),
                         dynamic_list_delta<TS<Int>>({{0, 10}}, {1}, 1),
                         none,
                         dynamic_list_delta<TS<Int>>({{0, 2}, {1, 3}}, {}, 2)));
    }

    // 5b. Empty dynamic list start, quiet repeat, grow, shrink back to empty, quiet repeat.
    {
        const auto input = values<Value>(
            dynamic_list_delta<TS<Int>>({}),
            dynamic_list_delta<TS<Int>>({}),
            dynamic_list_delta<TS<Int>>({{0, 7}}, {}, 1),
            dynamic_list_delta<TS<Int>>({}, {0}, 0),
            dynamic_list_delta<TS<Int>>({}));
        CHECK_OUTPUT(eval_node<CompiledDynamicListIdentityMap>(input),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({}),
                         none,
                         dynamic_list_delta<TS<Int>>({{0, 7}}, {}, 1),
                         dynamic_list_delta<TS<Int>>({}, {0}, 0),
                         none));
    }

    // 5c. Partitioned dynamic TSL pass-through (odd indices only).
    {
        const auto input = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}, {2, 30}, {3, 40}}, {}, 4),
            dynamic_list_delta<TS<Int>>({{0, 11}, {1, 21}}),
            dynamic_list_delta<TS<Int>>({}, {2, 3}, 2),
            dynamic_list_delta<TS<Int>>({}, {1}, 1),
            dynamic_list_delta<TS<Int>>({{1, 99}}, {}, 2));
        CHECK_OUTPUT(eval_node<PartitionedDynamicIdentityMap>(input),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({{1, 20}, {3, 40}}, {}, 4),
                         dynamic_list_delta<TS<Int>>({{1, 21}}),
                         dynamic_list_delta<TS<Int>>({}, {2, 3}, 2),
                         none,
                         dynamic_list_delta<TS<Int>>({{1, 99}}, {}, 2)));
    }

    // 6. Element TSD key-set projection pass-through: value-only updates stay quiet;
    //    key adds/removes and list resizes propagate.
    {
        const auto dicts = values<Value>(
            dynamic_list_delta<TSD<Str, TS<Int>>>({{0, dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})}}, {}, 1),
            dynamic_list_delta<TSD<Str, TS<Int>>>({{0, dict_delta<Str, TS<Int>>({{"a"s, 10}})}}),
            dynamic_list_delta<TSD<Str, TS<Int>>>(
                {{0, dict_delta<Str, TS<Int>>({}, {"b"s})},
                 {1, dict_delta<Str, TS<Int>>({{"c"s, 3}})}},
                {}, 2),
            dynamic_list_delta<TSD<Str, TS<Int>>>({}, {1}, 1),
            dynamic_list_delta<TSD<Str, TS<Int>>>({}, {0}, 0));
        const auto expected = values<Value>(
            dynamic_list_delta<TSS<Str>>({{0, set_delta<Str>({"a"s, "b"s}, {})}}, {}, 1),
            none,
            dynamic_list_delta<TSS<Str>>(
                {{0, set_delta<Str>({}, {"b"s})},
                 {1, set_delta<Str>({"c"s}, {})}},
                {}, 2),
            dynamic_list_delta<TSS<Str>>({}, {1}, 1),
            dynamic_list_delta<TSS<Str>>({}, {0}, 0));
        CHECK_OUTPUT(eval_node<CompiledDynamicListKeySetMap>(dicts), expected);
        // Projected child terminal (ChildOutput with ts_key_set_path_component) matches too.
        CHECK_OUTPUT(eval_node<CompiledDynamicListProjectedChildTerminalMap>(dicts), expected);
    }

    // 7. Broadcast TSD key-set projection pass-through.
    {
        const auto values_in = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{1, 2}}, {}, 2),
            none,
            none);
        const auto dict_in = values<Value>(
            dict_delta<Str, TS<Int>>({{"x"s, 1}}),
            none,
            dict_delta<Str, TS<Int>>({{"x"s, 2}}),
            dict_delta<Str, TS<Int>>({{"y"s, 3}}, {"x"s}));
        CHECK_OUTPUT(eval_node<CompiledDynamicListBroadcastKeySetMap>(values_in, dict_in),
                     values<Value>(
                         dynamic_list_delta<TSS<Str>>({{0, set_delta<Str>({"x"s}, {})}}, {}, 1),
                         dynamic_list_delta<TSS<Str>>({{1, set_delta<Str>({"x"s}, {})}}, {}, 2),
                         none,
                         dynamic_list_delta<TSS<Str>>(
                             {{0, set_delta<Str>({"y"s}, {"x"s})},
                              {1, set_delta<Str>({"y"s}, {"x"s})}})));
    }
}

namespace
{
    using FixedEmptyIntTSL = TSL<TS<Int>, 0>;
    using FixedEmptyWithFlagTSB =
        UnNamedTSB<Field<"mapped", FixedEmptyIntTSL>, Field<"flag", TS<Int>>>;
    using FixedEmptyOnlyTSB = UnNamedTSB<Field<"mapped", FixedEmptyIntTSL>>;
    using FixedEmptyWithPortTSB =
        UnNamedTSB<Field<"mapped", FixedEmptyIntTSL>,
                   Field<"empty_port", FixedEmptyIntTSL>,
                   Field<"flag", TS<Int>>>;
    using FixedPairOfEmptyTSL = TSL<FixedEmptyIntTSL, 2>;

    struct MapFixedEmptyDirectChildG
    {
        static constexpr auto name = "map_fixed_empty_direct_child_g";

        static Port<FixedEmptyIntTSL> compose(Wiring &w, Port<FixedEmptyIntTSL> items)
        {
            return wire<stdlib::map_>(w, fn<AddOneG>(), items).as<FixedEmptyIntTSL>();
        }
    };

    struct MapFixedEmptyLiftedChildG
    {
        static constexpr auto name = "map_fixed_empty_lifted_child_g";

        static Port<FixedEmptyIntTSL> compose(Wiring &w, Port<FixedEmptyIntTSL> items)
        {
            return wire<stdlib::map_>(w, fn<stdlib::add_>(), items, wire<stdlib::const_, TS<Int>>(w, Int{10}))
                .as<FixedEmptyIntTSL>();
        }
    };

    struct MapFixedEmptyStructuralWithFlagChildG
    {
        static constexpr auto name = "map_fixed_empty_structural_with_flag_child_g";

        static Port<FixedEmptyWithFlagTSB> compose(Wiring &w, Port<FixedEmptyIntTSL> items)
        {
            auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), items).as<FixedEmptyIntTSL>();
            auto flag = wire<stdlib::const_, TS<Int>>(w, Int{7});
            return stdlib::to_tsb<FixedEmptyWithFlagTSB>(w, mapped, flag);
        }
    };

    struct MapFixedEmptyStructuralWithFlag2ChildG
    {
        static constexpr auto name = "map_fixed_empty_structural_with_flag2_child_g";

        static Port<FixedEmptyWithFlagTSB> compose(Wiring &w, Port<FixedEmptyIntTSL> items)
        {
            auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), items).as<FixedEmptyIntTSL>();
            auto flag = wire<stdlib::const_, TS<Int>>(w, Int{2});
            return stdlib::to_tsb<FixedEmptyWithFlagTSB>(w, mapped, flag);
        }
    };

    struct MapFixedEmptyStructuralOnlyChildG
    {
        static constexpr auto name = "map_fixed_empty_structural_only_child_g";

        static Port<FixedEmptyOnlyTSB> compose(Wiring &w, Port<FixedEmptyIntTSL> items)
        {
            auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), items).as<FixedEmptyIntTSL>();
            return stdlib::to_tsb<FixedEmptyOnlyTSB>(w, mapped);
        }
    };

    struct MapFixedEmptyStructuralWithPortChildG
    {
        static constexpr auto name = "map_fixed_empty_structural_with_port_child_g";

        static Port<FixedEmptyWithPortTSB> compose(Wiring &w, Port<FixedEmptyIntTSL> items)
        {
            auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), items).as<FixedEmptyIntTSL>();
            auto empty_port = stdlib::to_tsl<FixedEmptyIntTSL>(w);
            auto flag = wire<stdlib::const_, TS<Int>>(w, Int{9});
            return stdlib::to_tsb<FixedEmptyWithPortTSB>(w, mapped, empty_port, flag);
        }
    };

    struct MapFixedEmptyStructuralPairChildG
    {
        static constexpr auto name = "map_fixed_empty_structural_pair_child_g";

        static Port<FixedPairOfEmptyTSL> compose(Wiring &w, Port<FixedEmptyIntTSL> items)
        {
            auto mapped = wire<stdlib::map_>(w, fn<AddOneG>(), items).as<FixedEmptyIntTSL>();
            auto lifted = wire<stdlib::map_>(w, fn<stdlib::add_>(), items, wire<stdlib::const_, TS<Int>>(w, Int{5}))
                              .as<FixedEmptyIntTSL>();
            return stdlib::to_tsl<FixedPairOfEmptyTSL>(w, mapped, lifted).as<FixedPairOfEmptyTSL>();
        }
    };

    struct DriveDynamicFixedEmptySource
    {
        static constexpr auto name = "drive_dynamic_fixed_empty_source";

        static void eval(In<"step", TS<Int>> step, DateTime now, Out<TSL<FixedEmptyIntTSL>> out)
        {
            auto list = out.base().as_list();
            switch (step.value())
            {
                case 0:
                    // Valid empty dynamic list.
                    list.resize(0);
                    break;
                case 1:
                    // Grow to size 1 with valid fixed-empty element 0.
                    list.resize(1);
                    list[0].data_view().begin_mutation(now).mark_empty_delta();
                    break;
                case 2:
                    // Repeat valid fixed-empty at element 0 (no-op / quiet).
                    break;
                case 3:
                    // Grow to size 2 with valid fixed-empty element 1.
                    list.resize(2);
                    list[1].data_view().begin_mutation(now).mark_empty_delta();
                    break;
                case 4:
                    // Invalidate element 0 while element 1 remains valid.
                    CHECK(list[0].begin_mutation(now).invalidate());
                    break;
                case 5:
                    // Invalidate element 1 as well -> outer list becomes invalid.
                    CHECK(list[1].begin_mutation(now).invalidate());
                    break;
                case 6:
                    // Re-publish element 0 -> outer list becomes valid again.
                    list[0].data_view().begin_mutation(now).mark_empty_delta();
                    break;
                case 7:
                    // Shrink back to valid empty dynamic list.
                    list.resize(0);
                    break;
                case 8:
                    // Invalidate outer dynamic list.
                    CHECK(out.base().begin_mutation(now).invalidate());
                    break;
                default: break;
            }
        }
    };

    struct InspectDynamicFixedEmpty
    {
        static constexpr auto name = "inspect_dynamic_fixed_empty";

        static void eval(In<"step", TS<Int>> step,
                         In<"items", TSL<FixedEmptyIntTSL>, InputActivity::Passive, InputValidity::Unchecked> items,
                         Out<TS<Str>> out)
        {
            Str summary = std::to_string(step.value()) + ":v=" + (items.valid() ? "1" : "0") +
                          ":m=" + (items.modified() ? "1" : "0") + ":n=" + std::to_string(items.size());
            for (std::size_t i = 0; i < items.size(); ++i)
            {
                auto elem = items[i];
                summary += ":[" + std::to_string(i) + "=" + (elem.valid() ? "V" : "I") +
                           (elem.modified() ? "*" : "") + "]";
            }
            out.set(summary);
        }
    };

    struct InspectDynamicFixedEmptyWithFlag
    {
        static constexpr auto name = "inspect_dynamic_fixed_empty_with_flag";

        static void eval(In<"step", TS<Int>> step,
                         In<"items", TSL<FixedEmptyWithFlagTSB>, InputActivity::Passive, InputValidity::Unchecked> items,
                         Out<TS<Str>> out)
        {
            Str summary = std::to_string(step.value()) + ":v=" + (items.valid() ? "1" : "0") +
                          ":m=" + (items.modified() ? "1" : "0") + ":n=" + std::to_string(items.size());
            for (std::size_t i = 0; i < items.size(); ++i)
            {
                auto elem = items[i];
                auto mapped = elem.at(0);
                auto flag = elem.at(1);
                summary += ":[" + std::to_string(i) + "=" + (mapped.valid() ? "V" : "I") +
                           (mapped.modified() ? "*" : "") + "/" +
                           (flag.valid() ? std::to_string(flag.value().checked_as<Int>()) : Str{"I"}) + "]";
            }
            out.set(summary);
        }
    };

    struct InspectDynamicFixedEmptyOnly
    {
        static constexpr auto name = "inspect_dynamic_fixed_empty_only";

        static void eval(In<"step", TS<Int>> step,
                         In<"items", TSL<FixedEmptyOnlyTSB>, InputActivity::Passive, InputValidity::Unchecked> items,
                         Out<TS<Str>> out)
        {
            Str summary = std::to_string(step.value()) + ":v=" + (items.valid() ? "1" : "0") +
                          ":m=" + (items.modified() ? "1" : "0") + ":n=" + std::to_string(items.size());
            for (std::size_t i = 0; i < items.size(); ++i)
            {
                auto elem = items[i];
                auto mapped = elem.at(0);
                summary += ":[" + std::to_string(i) + "=" + (elem.valid() ? "V" : "I") + "/" +
                           (mapped.valid() ? "V" : "I") + (mapped.modified() ? "*" : "") + "]";
            }
            out.set(summary);
        }
    };

    struct InspectDynamicFixedEmptyWithPort
    {
        static constexpr auto name = "inspect_dynamic_fixed_empty_with_port";

        static void eval(In<"step", TS<Int>> step,
                         In<"items", TSL<FixedEmptyWithPortTSB>, InputActivity::Passive, InputValidity::Unchecked> items,
                         Out<TS<Str>> out)
        {
            Str summary = std::to_string(step.value()) + ":v=" + (items.valid() ? "1" : "0") +
                          ":n=" + std::to_string(items.size());
            for (std::size_t i = 0; i < items.size(); ++i)
            {
                auto elem = items[i];
                auto flag = elem.at(2);
                summary += ":[" + std::to_string(i) + "=" +
                           (elem.at(0).valid() ? "V" : "I") + "," +
                           (elem.at(1).valid() ? "V" : "I") + "," +
                           (flag.valid() ? std::to_string(flag.value().checked_as<Int>()) : Str{"I"}) +
                           "]";
            }
            out.set(summary);
        }
    };

    template <typename ChildG, typename InspectN>
    struct DriveDynamicFixedEmptyMapG
    {
        static constexpr auto name = "drive_dynamic_fixed_empty_map_g";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>> step)
        {
            auto source = wire<DriveDynamicFixedEmptySource>(w, step);
            auto mapped = wire<stdlib::map_>(w, fn<ChildG>(), source);
            return wire<InspectN>(w, step, mapped);
        }
    };

    struct SwitchFixedEmptyLeafG
    {
        static constexpr auto name = "switch_fixed_empty_leaf_g";

        static Port<FixedEmptyWithFlagTSB> compose(Wiring &w, Port<TS<Int>> selector, Port<FixedEmptyIntTSL> items)
        {
            return wire<stdlib::switch_>(
                       w, selector,
                       stdlib::switch_cases({{Value{Int{1}}, fn<MapFixedEmptyStructuralWithFlagChildG>()},
                                             {Value{Int{2}}, fn<MapFixedEmptyStructuralWithFlag2ChildG>()}}),
                       items)
                .as<FixedEmptyWithFlagTSB>();
        }
    };
}  // namespace

TEST_CASE("map_ over dynamic TSL and TSD: direct fixed-empty child terminal publishes, stays quiet on repeat, and invalidates")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto empty = list_delta<TS<Int>>({});

    // Direct dynamic TSL child terminal (non-lifted map_ over fixed-empty TSL).
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSL<FixedEmptyIntTSL>>(
            fn<MapFixedEmptyDirectChildG>(),
            values<Value>(
                dynamic_list_delta<FixedEmptyIntTSL>({}, {}, 0),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}, {}, 1),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}),
                dynamic_list_delta<FixedEmptyIntTSL>({{1, empty}}, {}, 2),
                dynamic_list_delta<FixedEmptyIntTSL>({}, {0, 1}, 0)))),
        values<Value>(
            dynamic_list_delta<FixedEmptyIntTSL>({}, {}),
            dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}, {}, 1),
            none,
            dynamic_list_delta<FixedEmptyIntTSL>({{1, empty}}, {}, 2),
            dynamic_list_delta<FixedEmptyIntTSL>({}, {0, 1}, 0)));

    // Direct dynamic TSL child terminal (lifted map_ over fixed-empty TSL).
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSL<FixedEmptyIntTSL>>(
            fn<MapFixedEmptyLiftedChildG>(),
            values<Value>(
                dynamic_list_delta<FixedEmptyIntTSL>({}, {}, 0),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}, {}, 1),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}),
                dynamic_list_delta<FixedEmptyIntTSL>({{1, empty}}, {}, 2)))),
        values<Value>(
            dynamic_list_delta<FixedEmptyIntTSL>({}, {}),
            dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}, {}, 1),
            none,
            dynamic_list_delta<FixedEmptyIntTSL>({{1, empty}}, {}, 2)));

    // Full publication, quiet repeat, element invalidation, re-publication, shrink, and outer invalidation.
    const auto steps = values<Int>(0, 1, 2, 3, 4, 5, 6, 7, 8);
    const auto expected_direct = values<Str>(
        "0:v=1:m=1:n=0",
        "1:v=1:m=1:n=1:[0=V*]",
        "2:v=1:m=0:n=1:[0=V]",
        "3:v=1:m=1:n=2:[0=V]:[1=V*]",
        "4:v=1:m=1:n=2:[0=I]:[1=V]",
        "5:v=0:m=0:n=2:[0=I]:[1=I]",
        "6:v=1:m=1:n=2:[0=V*]:[1=I]",
        "7:v=1:m=1:n=0",
        "8:v=0:m=0:n=0");
    CHECK_OUTPUT((eval_node<DriveDynamicFixedEmptyMapG<MapFixedEmptyDirectChildG, InspectDynamicFixedEmpty>>(steps)),
                 expected_direct);
    CHECK_OUTPUT((eval_node<DriveDynamicFixedEmptyMapG<MapFixedEmptyLiftedChildG, InspectDynamicFixedEmpty>>(steps)),
                 expected_direct);

    // Direct TSD map child terminal over fixed-empty TSL values.
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSD<Str, FixedEmptyIntTSL>>(
            fn<MapFixedEmptyDirectChildG>(),
            values<Value>(
                dict_delta<Str, FixedEmptyIntTSL>({{"a"s, empty}}),
                dict_delta<Str, FixedEmptyIntTSL>({{"a"s, empty}}),
                dict_delta<Str, FixedEmptyIntTSL>({{"b"s, empty}}),
                dict_delta<Str, FixedEmptyIntTSL>({}, {"a"s})))),
        values<Value>(
            dict_delta<Str, FixedEmptyIntTSL>({{"a"s, empty}}),
            none,
            dict_delta<Str, FixedEmptyIntTSL>({{"b"s, empty}}),
            dict_delta<Str, FixedEmptyIntTSL>({}, {"a"s})));
}

TEST_CASE("map_ over dynamic TSL and TSD: structural child output with a fixed-empty leaf publishes, stays quiet on repeat, and invalidates")
{
    using namespace hgraph;
    stdlib::register_standard_operators();

    const auto empty = list_delta<TS<Int>>({});

    // Dynamic TSL map child returning TSB{mapped: TSL<TS<Int>, 0>, flag: TS<Int>}.
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSL<FixedEmptyIntTSL>>(
            fn<MapFixedEmptyStructuralWithFlagChildG>(),
            values<Value>(
                dynamic_list_delta<FixedEmptyIntTSL>({}, {}, 0),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}, {}, 1),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}),
                dynamic_list_delta<FixedEmptyIntTSL>({{1, empty}}, {}, 2),
                dynamic_list_delta<FixedEmptyIntTSL>({}, {0, 1}, 0)))),
        values<Value>(
            dynamic_list_delta<FixedEmptyWithFlagTSB>({}, {}),
            dynamic_list_delta<FixedEmptyWithFlagTSB>(
                {{0, tsb_delta<FixedEmptyWithFlagTSB>(Value{empty}, Int{7})}}, {}, 1),
            none,
            dynamic_list_delta<FixedEmptyWithFlagTSB>(
                {{1, tsb_delta<FixedEmptyWithFlagTSB>(Value{empty}, Int{7})}}, {}, 2),
            dynamic_list_delta<FixedEmptyWithFlagTSB>({}, {0, 1}, 0)));

    // Dynamic TSL map child returning fixed-size TSL<TSL<TS<Int>, 0>, 2>.
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSL<FixedEmptyIntTSL>>(
            fn<MapFixedEmptyStructuralPairChildG>(),
            values<Value>(
                dynamic_list_delta<FixedEmptyIntTSL>({}, {}, 0),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}, {}, 1),
                dynamic_list_delta<FixedEmptyIntTSL>({{0, empty}}),
                dynamic_list_delta<FixedEmptyIntTSL>({{1, empty}}, {}, 2)))),
        values<Value>(
            dynamic_list_delta<FixedPairOfEmptyTSL>({}, {}),
            dynamic_list_delta<FixedPairOfEmptyTSL>(
                {{0, list_delta<FixedEmptyIntTSL>({empty, empty})}}, {}, 1),
            none,
            dynamic_list_delta<FixedPairOfEmptyTSL>(
                {{1, list_delta<FixedEmptyIntTSL>({empty, empty})}}, {}, 2)));

    // Full invalidation and re-publication for TSB{mapped, flag} (flag keeps bundle valid while mapped invalidates).
    const auto steps = values<Int>(0, 1, 2, 3, 4, 5, 6, 7, 8);
    CHECK_OUTPUT(
        (eval_node<DriveDynamicFixedEmptyMapG<MapFixedEmptyStructuralWithFlagChildG, InspectDynamicFixedEmptyWithFlag>>(steps)),
        values<Str>(
            "0:v=1:m=1:n=0",
            "1:v=1:m=1:n=1:[0=V*/7]",
            "2:v=1:m=0:n=1:[0=V/7]",
            "3:v=1:m=1:n=2:[0=V/7]:[1=V*/7]",
            "4:v=1:m=1:n=2:[0=I/7]:[1=V/7]",
            "5:v=1:m=1:n=2:[0=I/7]:[1=I/7]",
            "6:v=1:m=1:n=2:[0=V*/7]:[1=I/7]",
            "7:v=1:m=1:n=0",
            "8:v=0:m=0:n=0"));

    // Fixed-empty-only TSB{mapped}: invalidating both elements invalidates the outer dynamic list.
    CHECK_OUTPUT(
        (eval_node<DriveDynamicFixedEmptyMapG<MapFixedEmptyStructuralOnlyChildG, InspectDynamicFixedEmptyOnly>>(steps)),
        values<Str>(
            "0:v=1:m=1:n=0",
            "1:v=1:m=1:n=1:[0=V/V*]",
            "2:v=1:m=0:n=1:[0=V/V]",
            "3:v=1:m=1:n=2:[0=V/V]:[1=V/V*]",
            "4:v=1:m=1:n=2:[0=I/I]:[1=V/V]",
            "5:v=0:m=0:n=2:[0=I/I]:[1=I/I]",
            "6:v=1:m=1:n=2:[0=V/V*]:[1=I/I]",
            "7:v=1:m=1:n=0",
            "8:v=0:m=0:n=0"));

    // Structural TSB containing a non-peered zero-port to_tsl<TSL<TS<Int>, 0>> leaf stays cleanly invalid.
    CHECK_OUTPUT(
        (eval_node<DriveDynamicFixedEmptyMapG<MapFixedEmptyStructuralWithPortChildG, InspectDynamicFixedEmptyWithPort>>(
            values<Int>(0, 1, 4, 6))),
        values<Str>(
            "0:v=1:n=0",
            "1:v=1:n=1:[0=V,I,9]",
            "4:v=1:n=1:[0=I,I,9]",
            "6:v=1:n=1:[0=V,I,9]"));

    // TSD map child returning TSB{mapped: TSL<TS<Int>, 0>, flag: TS<Int>}.
    CHECK_OUTPUT(
        (eval_node<stdlib::map_, TSD<Str, FixedEmptyIntTSL>>(
            fn<MapFixedEmptyStructuralWithFlagChildG>(),
            values<Value>(
                dict_delta<Str, FixedEmptyIntTSL>({{"a"s, empty}}),
                dict_delta<Str, FixedEmptyIntTSL>({{"a"s, empty}}),
                dict_delta<Str, FixedEmptyIntTSL>({{"b"s, empty}}),
                dict_delta<Str, FixedEmptyIntTSL>({}, {"a"s})))),
        values<Value>(
            dict_delta<Str, FixedEmptyWithFlagTSB>({{"a"s, tsb_delta<FixedEmptyWithFlagTSB>(Value{empty}, Int{7})}}),
            none,
            dict_delta<Str, FixedEmptyWithFlagTSB>({{"b"s, tsb_delta<FixedEmptyWithFlagTSB>(Value{empty}, Int{7})}}),
            dict_delta<Str, FixedEmptyWithFlagTSB>({}, {"a"s})));

    // switch_ returning a structural TSB with a fixed-empty leaf also forwards cleanly across branch switches.
    CHECK_OUTPUT(
        eval_node<SwitchFixedEmptyLeafG>(
            values<Int>(1, 1, 2),
            values<Value>(empty, empty, none)),
        values<Value>(
            tsb_delta<FixedEmptyWithFlagTSB>(Value{empty}, Int{7}),
            none,
            tsb_delta<FixedEmptyWithFlagTSB>(Value{empty}, Int{2})));
}

TEST_CASE("map_: a nested map_ over a switch_ of references follows keys without a value", "[hgraph#2359]") {
  // The switch_ output is a forwarding link, so the proxy's source is a link.
  stdlib::register_standard_operators();
  late_events.clear();
  static_cast<void>(eval_node<LateSwitchG>(values<Value>(
      dict_delta<Int, TS<Int>>({{2, 1}}), dict_delta<Int, TS<Int>>({{3, 2}}), dict_delta<Int, TS<Int>>({{3, 3}}),
      dict_delta<Int, TS<Int>>({{4, 1}}, {3}), dict_delta<Int, TS<Int>>({}, {4}))));
  CHECK(late_events == std::vector<std::string>{"keys +2", "2=1", "keys +3", "3=unset", "3=3", "keys +4 -3", "stop 3",
                                                "4=unset", "keys -4", "stop 4", "stop 2"});
}

TEST_CASE("map_: a nested map_ creates a child for a key whose reference is published later", "[hgraph#2359]") {
  stdlib::register_standard_operators();
  late_events.clear();
  static_cast<void>(eval_node<LateMapG>(values<Value>(
      dict_delta<Int, TS<Int>>({{2, 1}}), dict_delta<Int, TS<Int>>({{3, 2}}), dict_delta<Int, TS<Int>>({{3, 3}}),
      dict_delta<Int, TS<Int>>({{2, 4}}), dict_delta<Int, TS<Int>>({}, {3}))));
  CHECK(late_events == std::vector<std::string>{"keys +2", "2=1", "keys +3", "3=unset", "3=3", "2=4", "keys -3",
                                                "stop 3", "stop 2"});
}

TEST_CASE("map_: a nested map_ stops the child of a key removed before its reference is published", "[hgraph#2359]") {
  stdlib::register_standard_operators();
  late_events.clear();
  static_cast<void>(eval_node<LateMapG>(values<Value>(
      dict_delta<Int, TS<Int>>({{2, 1}}), dict_delta<Int, TS<Int>>({{3, 2}}), dict_delta<Int, TS<Int>>({}, {3}),
      dict_delta<Int, TS<Int>>({{2, 4}}))));
  CHECK(late_events == std::vector<std::string>{"keys +2", "2=1", "keys +3", "3=unset", "keys -3", "stop 3", "2=4",
                                                "stop 2"});
}
