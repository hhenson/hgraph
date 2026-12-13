#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/checkpoint_codec.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/runtime/graph_checkpoint_coordinator.h>
#include <hgraph/runtime/map_node.h>
#include <hgraph/runtime/tsl_map_node.h>
#include <hgraph/types/compiled_subgraph.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/subgraph_wiring.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <array>
#include <cstddef>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using namespace std::string_literals;

    using IntDict = TSD<Str, TS<Int>>;
    using IntList = TSL<TS<Int>>;
    using PairBundle = TSB<"deferred_map_pair", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;

    template <Int Extra>
    struct AddExtraNode
    {
        static constexpr auto name = "deferred_map_add_extra";
        static void eval(In<"x", TS<Int>> x, Out<TS<Int>> out) { out.set(x.value() + Extra); }
    };

    template <Int Extra>
    struct AddExtraGraph
    {
        static constexpr auto name = "deferred_map_add_extra_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return wire<AddExtraNode<Extra>>(w, x);
        }
    };

    struct VisitShapedChild
    {
        static constexpr auto name = "deferred_map_visit_shaped";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            if (visits == 0) { return wire<AddExtraNode<100>>(w, x); }
            if (visits == 1) { return wire<AddExtraNode<200>>(w, x); }
            return wire<AddExtraNode<300>>(w, x);
        }
    };

    struct DeferredDictMapGraph
    {
        static Port<IntDict> compose(Wiring &w, Port<IntDict> input)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            DeferredSubGraph child;
            child.boundary = boundary_of<VisitShapedChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<VisitShapedChild>(live); };
            child.checkpoint_signature = "visit-shaped-dict-v1";
            return Port<IntDict>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
        }
    };

    struct DeferredListMapGraph
    {
        static Port<IntList> compose(Wiring &w, Port<IntList> input)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            DeferredSubGraph child;
            child.boundary = boundary_of<VisitShapedChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<VisitShapedChild>(live); };
            child.checkpoint_signature = "visit-shaped-list-v1";
            return Port<IntList>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
        }
    };

    struct AppendStoreLogNode
    {
        static constexpr auto name = "deferred_map_append_store_log";
        static void eval(In<"key", TS<Str>> key, In<"val", TS<Int>> val, In<"offset", TS<Int>> offset,
                         Scalar<"order", Int> order, GlobalStateView state)
        {
            auto log = state.get_as<Str>("log");
            if (!log.empty()) { log += ","; }
            log += key.value() + ":" + std::to_string(order.value()) + ":" + std::to_string(val.value() + offset.value());
            state.set("log", Value{std::move(log)});
        }
    };

    struct DeferredDictSinkChild
    {
        static constexpr auto name = "deferred_map_dict_sink_child";
        static void compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> val, Port<TS<Int>> offset)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            wire<AppendStoreLogNode>(w, key, val, offset, visits);
        }
    };

    struct ReadStoreLogNode
    {
        static constexpr auto name = "deferred_map_read_store_log";
        static void eval(In<"probe", TS<Int>>, GlobalStateView state, Out<TS<Str>> out)
        {
            out.set(std::to_string(state.get_as<Int>("visits")) + "|" + state.get_as<Str>("log"));
        }
    };

    struct DeferredDictSinkGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<IntDict> input, Port<TS<Int>> offset, Port<TS<Int>> probe)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            if (!w.global_state().contains("log")) { w.global_state().set("log", Value{Str{}}); }
            DeferredSubGraph child;
            child.boundary = boundary_of<DeferredDictSinkChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<DeferredDictSinkChild>(live); };
            child.checkpoint_signature = "dict-sink-v1";
            compiled::map_sink_(w, input.erased(), std::array{offset.erased()}, std::move(child), MapKeyArg::First);
            return wire<ReadStoreLogNode>(w, probe);
        }
    };

    struct AppendIndexStoreLogNode
    {
        static constexpr auto name = "deferred_map_append_index_store_log";
        static void eval(In<"ndx", TS<Int>> ndx, In<"val", TS<Int>> val, In<"offset", TS<Int>> offset,
                         Scalar<"order", Int> order, GlobalStateView state)
        {
            auto log = state.get_as<Str>("log");
            if (!log.empty()) { log += ","; }
            log += std::to_string(ndx.value()) + ":" + std::to_string(order.value()) + ":" +
                   std::to_string(val.value() + offset.value());
            state.set("log", Value{std::move(log)});
        }
    };

    struct DeferredListSinkChild
    {
        static constexpr auto name = "deferred_map_list_sink_child";
        static void compose(Wiring &w, Port<TS<Int>> ndx, Port<TS<Int>> val, Port<TS<Int>> offset)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            wire<AppendIndexStoreLogNode>(w, ndx, val, offset, visits);
        }
    };

    struct DeferredListSinkGraph
    {
        static Port<TS<Str>> compose(Wiring &w, Port<IntList> input, Port<TS<Int>> offset, Port<TS<Int>> probe)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            if (!w.global_state().contains("log")) { w.global_state().set("log", Value{Str{}}); }
            DeferredSubGraph child;
            child.boundary = boundary_of<DeferredListSinkChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<DeferredListSinkChild>(live); };
            child.checkpoint_signature = "list-sink-v1";
            compiled::map_sink_(w, input.erased(), std::array{offset.erased()}, std::move(child), MapKeyArg::First);
            return wire<ReadStoreLogNode>(w, probe);
        }
    };

    struct MultiInputAddNode
    {
        static constexpr auto name = "deferred_map_multi_add";
        static void eval(In<"a", TS<Int>> a, In<"b", TS<Int>> b, In<"scale", TS<Int>> scale,
                         Scalar<"bonus", Int> bonus, Out<TS<Int>> out)
        {
            out.set((a.value() + b.value()) * scale.value() + bonus.value());
        }
    };

    struct DeferredMultiInputChild
    {
        static constexpr auto name = "deferred_map_multi_input_child";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> a, Port<TS<Int>> scale, Port<TS<Int>> b)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            return wire<MultiInputAddNode>(w, a, b, scale, visits * 10);
        }
    };

    struct DeferredMultiDictMapGraph
    {
        static Port<IntDict> compose(Wiring &w, Port<IntDict> left, Port<TS<Int>> scale, Port<IntDict> right,
                                     Port<TSS<Str>> keys)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            DeferredSubGraph child;
            child.boundary = boundary_of<DeferredMultiInputChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<DeferredMultiInputChild>(live); };
            child.checkpoint_signature = "multi-dict-v1";
            const std::array inputs{left.erased(), scale.erased(), right.erased()};
            const std::array<std::size_t, 2> mux{0, 2};
            return Port<IntDict>{w, compiled::map_(w, inputs, mux, std::move(child), MapKeyArg::None, keys.erased())};
        }
    };

    struct DeferredMultiListMapGraph
    {
        static Port<IntList> compose(Wiring &w, Port<IntList> left, Port<TS<Int>> scale, Port<IntList> right)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            DeferredSubGraph child;
            child.boundary = boundary_of<DeferredMultiInputChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<DeferredMultiInputChild>(live); };
            child.checkpoint_signature = "multi-list-v1";
            const std::array inputs{left.erased(), scale.erased(), right.erased()};
            const std::array<std::size_t, 2> mux{0, 2};
            return Port<IntList>{w, compiled::map_(w, inputs, mux, std::move(child), MapKeyArg::None)};
        }
    };

    struct SetFailFlagNode
    {
        static constexpr auto name = "deferred_map_set_fail_flag";
        static void eval(In<"flag", TS<Bool>> flag, GlobalStateView state, Out<TS<Bool>> out)
        {
            state.set("fail", Value{flag.value()});
            out.set(flag.value());
        }
    };

    struct FallibleChild
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            if (w.global_state().get_as<Bool>("fail"))
            {
                throw std::runtime_error("convert.invalid: negative activation");
            }
            return wire<AddExtraNode<10>>(w, x);
        }
    };

    struct FallibleSinkChild
    {
        static constexpr auto name = "deferred_map_fallible_sink_child";
        static void compose(Wiring &w, Port<TS<Int>>)
        {
            if (w.global_state().get_as<Bool>("fail"))
            {
                throw std::runtime_error("convert.invalid: sink activation failed");
            }
        }
    };

    struct FallibleDictMapInnerGraph
    {
        static Port<IntDict> compose(Wiring &w, Port<TS<Bool>> fail_flag, Port<IntDict> input)
        {
            auto armed = wire<SetFailFlagNode>(w, fail_flag);
            struct GuardedFallibleChild
            {
                static Port<TS<Int>> compose(Wiring &live, Port<TS<Int>> x, Port<TS<Bool>>)
                {
                    return FallibleChild::compose(live, x);
                }
            };
            DeferredSubGraph child;
            child.boundary = boundary_of<GuardedFallibleChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<GuardedFallibleChild>(live); };
            child.checkpoint_signature = "fallible-dict-v1";
            return Port<IntDict>{w, compiled::map_(w, input.erased(), std::array{armed.erased()}, std::move(child))};
        }
    };

    struct FallibleDictMapGraph
    {
        static Port<IntDict> compose(Wiring &w, Port<TS<Bool>> fail_flag, Port<IntDict> input)
        {
            w.global_state().set("fail", Value{Bool{false}});
            return FallibleDictMapInnerGraph::compose(w, fail_flag, input);
        }
    };

    struct FallibleListMapGraph
    {
        static Port<IntList> compose(Wiring &w, Port<TS<Bool>> fail_flag, Port<IntList> input)
        {
            w.global_state().set("fail", Value{Bool{false}});
            auto armed = wire<SetFailFlagNode>(w, fail_flag);
            struct GuardedFallibleChild
            {
                static Port<TS<Int>> compose(Wiring &live, Port<TS<Int>> x, Port<TS<Bool>>)
                {
                    return FallibleChild::compose(live, x);
                }
            };
            DeferredSubGraph child;
            child.boundary = boundary_of<GuardedFallibleChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<GuardedFallibleChild>(live); };
            child.checkpoint_signature = "fallible-list-v1";
            return Port<IntList>{w, compiled::map_(w, input.erased(), std::array{armed.erased()}, std::move(child))};
        }
    };

    struct FallibleDictSinkGraph
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> fail_flag, Port<IntDict> input)
        {
            w.global_state().set("fail", Value{Bool{false}});
            auto armed = wire<SetFailFlagNode>(w, fail_flag);
            struct GuardedSink
            {
                static void compose(Wiring &live, Port<TS<Int>> x, Port<TS<Bool>>)
                {
                    FallibleSinkChild::compose(live, x);
                }
            };
            DeferredSubGraph child;
            child.boundary = boundary_of<GuardedSink>();
            child.compose = [](Wiring &live) { return compile_subgraph<GuardedSink>(live); };
            child.checkpoint_signature = "fallible-dict-sink-v1";
            compiled::map_sink_(w, input.erased(), std::array{armed.erased()}, std::move(child));
            return armed;
        }
    };

    struct FallibleListSinkGraph
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> fail_flag, Port<IntList> input)
        {
            w.global_state().set("fail", Value{Bool{false}});
            auto armed = wire<SetFailFlagNode>(w, fail_flag);
            struct GuardedSink
            {
                static void compose(Wiring &live, Port<TS<Int>> x, Port<TS<Bool>>)
                {
                    FallibleSinkChild::compose(live, x);
                }
            };
            DeferredSubGraph child;
            child.boundary = boundary_of<GuardedSink>();
            child.compose = [](Wiring &live) { return compile_subgraph<GuardedSink>(live); };
            child.checkpoint_signature = "fallible-list-sink-v1";
            compiled::map_sink_(w, input.erased(), std::array{armed.erased()}, std::move(child));
            return armed;
        }
    };

    struct HasConvertInvalidErrorNode
    {
        static constexpr auto name = "deferred_map_has_error";
        static void eval(In<"err", TS<CanonicalError>> err, Out<TS<Bool>> out)
        {
            out.set(err.value().message.find("convert.invalid") != std::string::npos);
        }
    };

    struct TryExceptFallibleDictMapGraph
    {
        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> fail_flag, Port<IntDict> input)
        {
            w.global_state().set("fail", Value{Bool{false}});
            auto captured = compiled::try_except_(
                w, std::array{fail_flag.erased(), input.erased()},
                compile_subgraph<FallibleDictMapInnerGraph>(w),
                ErrorCaptureOptions{.canonical_errors = true});
            auto err = subgraph_wiring_detail::tsb_field_ref(captured, 1, ts_type<TS<CanonicalError>>());
            return wire<HasConvertInvalidErrorNode>(w, Port<TS<CanonicalError>>{w, std::move(err)});
        }
    };

    // Mixed forwarding + pass-through + plain local child selected by live GlobalState.
    struct MixedTopologyChild
    {
        static constexpr auto name = "deferred_map_mixed_topology";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x, Port<TS<Bool>> pick)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            if (visits == 0)
            {
                // Pass-through ParentInput
                return x;
            }
            if (visits == 1)
            {
                // Plain local compute node
                return wire<AddExtraNode<100>>(w, x);
            }
            // Nested forwarding switch_ terminal
            std::vector<SwitchBranchGraph> branches;
            branches.push_back(SwitchBranchGraph{Value{Bool{true}}, compile_subgraph<AddExtraGraph<200>>(w)});
            branches.push_back(SwitchBranchGraph{Value{Bool{false}}, compile_subgraph<AddExtraGraph<300>>(w)});
            return Port<TS<Int>>{w, compiled::switch_(w, pick.erased(), std::array{x.erased()}, std::move(branches))};
        }
    };

    template <typename Collection, bool PreserveTerminal>
    struct MixedTopologyMapGraph
    {
        static Port<Collection> compose(Wiring &w, Port<Collection> input, Port<TS<Bool>> pick)
        {
            w.global_state().set("visits", Value{Int{0}});
            DeferredSubGraph child;
            child.boundary = boundary_of<MixedTopologyChild>();
            child.boundary.preserve_terminal = PreserveTerminal;
            child.compose = [](Wiring &live) { return compile_subgraph<MixedTopologyChild>(live); };
            child.checkpoint_signature = "mixed-topology-v1";
            return Port<Collection>{w, compiled::map_(w, input.erased(), std::array{pick.erased()}, std::move(child))};
        }
    };

    struct ComposedBundleChild
    {
        static constexpr auto name = "deferred_map_composed_bundle";
        static Port<PairBundle> compose(Wiring &w, Port<TS<Int>> x)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            auto a = visits == 0 ? wire<AddExtraNode<1>>(w, x) : wire<AddExtraNode<2>>(w, x);
            auto b = wire<AddExtraNode<10>>(w, x);
            return Port<PairBundle>{w, WiringPortRef::structural_source(
                                           ts_type<PairBundle>(), {a.erased(), b.erased()})};
        }
    };

    template <typename Collection, bool PreserveTerminal>
    struct ComposedBundleMapGraph
    {
        using OutCollection = std::conditional_t<std::is_same_v<Collection, IntDict>,
                                                 TSD<Str, PairBundle>,
                                                 TSL<PairBundle>>;
        static Port<OutCollection> compose(Wiring &w, Port<Collection> input)
        {
            w.global_state().set("visits", Value{Int{0}});
            DeferredSubGraph child;
            child.boundary = boundary_of<ComposedBundleChild>();
            child.boundary.preserve_terminal = PreserveTerminal;
            child.compose = [](Wiring &live) { return compile_subgraph<ComposedBundleChild>(live); };
            child.checkpoint_signature = "composed-bundle-v1";
            return Port<OutCollection>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
        }
    };

    struct RefOutputChild
    {
        static constexpr auto name = "deferred_map_ref_output";
        static Port<REF<TS<Int>>> compose(Wiring &w, Port<TS<Int>> x)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            auto computed = visits == 0 ? wire<AddExtraNode<50>>(w, x) : wire<AddExtraNode<60>>(w, x);
            return Port<REF<TS<Int>>>{w, graph_wiring_detail::adapt_source_for_input(
                                             w, ts_type<REF<TS<Int>>>(), computed.erased())};
        }
    };

    template <typename Collection>
    struct RefOutputMapGraph
    {
        using OutCollection = std::conditional_t<std::is_same_v<Collection, IntDict>,
                                                 TSD<Str, REF<TS<Int>>>,
                                                 TSL<REF<TS<Int>>>>;
        static Port<OutCollection> compose(Wiring &w, Port<Collection> input)
        {
            w.global_state().set("visits", Value{Int{0}});
            DeferredSubGraph child;
            child.boundary = boundary_of<RefOutputChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<RefOutputChild>(live); };
            child.checkpoint_signature = "ref-output-v1";
            return Port<OutCollection>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
        }
    };

    template <int Mode>
    struct AggregateReadChild
    {
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            const std::size_t entries = [&] {
                if constexpr (Mode == 0) { return w.global_state().size(); }
                else if constexpr (Mode == 1) { return w.global_state().as_value().view().as_map().size(); }
                else if constexpr (Mode == 2) { return w.global_state().is_prepared("visits") ? std::size_t{1} : std::size_t{0}; }
                else
                {
                    GlobalState empty;
                    w.global_state().copy_from(empty.view());
                    return w.global_state().size();
                }
            }();
            if (entries != 0) { return wire<AddExtraNode<100>>(w, x); }
            return wire<AddExtraNode<200>>(w, x);
        }
    };

    template <typename Collection, int Mode>
    struct AggregateReadMapGraph
    {
        static Port<Collection> compose(Wiring &w, Port<Collection> input)
        {
            w.global_state().set("visits", Value{Int{0}});
            DeferredSubGraph child;
            child.boundary = boundary_of<AggregateReadChild<Mode>>();
            child.compose = [](Wiring &live) { return compile_subgraph<AggregateReadChild<Mode>>(live); };
            child.checkpoint_signature = "aggregate-read-v1";
            return Port<Collection>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
        }
    };

    // Checkpoint/recovery strategies (TSD and dynamic TSL) with RecordableState + downstream consumer.
    using MapRecoveryState = TSB<"deferred_map_rec_state", Field<"acc", TS<Int>>>;

    template <Int Extra>
    struct AccumulateWithExtraNode
    {
        static constexpr auto name = "deferred_map_acc_extra";
        static void eval(In<"x", TS<Int>> x, RecordableState<MapRecoveryState> state, Out<TS<Int>> out)
        {
            auto acc = state.field<"acc">();
            const Int next = (acc.valid() ? acc.value().checked_as<Int>() : 0) + x.value();
            acc.set(next);
            out.set(next + Extra);
        }
    };

    template <Int Extra>
    struct AccumulateWithExtraGraph
    {
        static constexpr auto name = "deferred_map_acc_extra_graph";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            return wire<AccumulateWithExtraNode<Extra>>(w, x);
        }
    };

    struct VisitShapedRecoveryChild
    {
        static constexpr auto name = "deferred_map_visit_shaped_recovery";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            const Int visits = w.global_state().get_as<Int>("visits");
            w.global_state().set("visits", Value{visits + 1});
            if (visits == 0) { return wire<AccumulateWithExtraNode<100>>(w, x); }
            if (visits == 1) { return wire<AccumulateWithExtraNode<200>>(w, x); }
            return wire<AccumulateWithExtraNode<300>>(w, x);
        }
    };

    struct SumDictAndBonusNode
    {
        static constexpr auto name = "deferred_map_sum_dict_bonus";
        static void eval(In<"d", IntDict, InputValidity::Unchecked> d, In<"bonus", TS<Int>> bonus, Out<TS<Int>> out)
        {
            Int total = bonus.value();
            if (d.valid())
            {
                for (const auto &[k, v] : d.valid_items())
                {
                    static_cast<void>(k);
                    total += v.value();
                }
            }
            out.set(total);
        }
    };

    struct SumListAndBonusNode
    {
        static constexpr auto name = "deferred_map_sum_list_bonus";
        static void eval(In<"l", IntList, InputValidity::Unchecked> l, In<"bonus", TS<Int>> bonus, Out<TS<Int>> out)
        {
            Int total = bonus.value();
            if (l.valid())
            {
                for (std::size_t i = 0; i < l.size(); ++i)
                {
                    auto elem = l[i];
                    if (elem.valid()) { total += elem.value(); }
                }
            }
            out.set(total);
        }
    };

    template <bool Deferred, bool AltSignature = false>
    struct DictRecoveryStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<IntDict> input, Port<TS<Int>> bonus)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            WiringPortRef mapped;
            if constexpr (Deferred)
            {
                DeferredSubGraph child;
                child.boundary = boundary_of<VisitShapedRecoveryChild>();
                child.compose = [](Wiring &live) { return compile_subgraph<VisitShapedRecoveryChild>(live); };
                child.checkpoint_signature = AltSignature ? "dict-rec-v2" : "dict-rec-v1";
                mapped = compiled::map_(w, input.erased(), {}, std::move(child));
            }
            else
            {
                mapped = compiled::map_(w, input.erased(), {}, compile_subgraph<AccumulateWithExtraGraph<100>>(w));
            }
            return wire<SumDictAndBonusNode>(w, Port<IntDict>{w, std::move(mapped)}, bonus);
        }
    };

    template <bool Deferred, bool AltSignature = false>
    struct DictRecoveryComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<IntDict> input, Port<TS<Int>> bonus)
        {
            return stdlib::component<DictRecoveryStrategy<Deferred, AltSignature>>(
                w, "deferred-dict-map", input, bonus);
        }
    };

    template <bool Deferred, bool AltSignature = false>
    struct ListRecoveryStrategy
    {
        static Port<TS<Int>> compose(Wiring &w, Port<IntList> input, Port<TS<Int>> bonus)
        {
            if (!w.global_state().contains("visits")) { w.global_state().set("visits", Value{Int{0}}); }
            WiringPortRef mapped;
            if constexpr (Deferred)
            {
                DeferredSubGraph child;
                child.boundary = boundary_of<VisitShapedRecoveryChild>();
                child.compose = [](Wiring &live) { return compile_subgraph<VisitShapedRecoveryChild>(live); };
                child.checkpoint_signature = AltSignature ? "list-rec-v2" : "list-rec-v1";
                mapped = compiled::map_(w, input.erased(), {}, std::move(child));
            }
            else
            {
                mapped = compiled::map_(w, input.erased(), {}, compile_subgraph<AccumulateWithExtraGraph<100>>(w));
            }
            return wire<SumListAndBonusNode>(w, Port<IntList>{w, std::move(mapped)}, bonus);
        }
    };

    template <bool Deferred, bool AltSignature = false>
    struct ListRecoveryComponent
    {
        static Port<TS<Int>> compose(Wiring &w, Port<IntList> input, Port<TS<Int>> bonus)
        {
            return stdlib::component<ListRecoveryStrategy<Deferred, AltSignature>>(
                w, "deferred-list-map", input, bonus);
        }
    };

    struct PreparedEntryChild
    {
        static constexpr auto name = "deferred_map_prepared_entry_child";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
        {
            w.prepare_global_entry("prep_map_key", value_type_for_wiring(scalar_descriptor<Int>::value_meta()));
            return wire<AddExtraNode<0>>(w, x);
        }
    };

    template <typename Collection>
    struct PreparedEntryMapStrategy
    {
        static Port<Collection> compose(Wiring &w, Port<Collection> input)
        {
            DeferredSubGraph child;
            child.boundary = boundary_of<PreparedEntryChild>();
            child.compose = [](Wiring &live) { return compile_subgraph<PreparedEntryChild>(live); };
            child.checkpoint_signature = "prepared-map-v1";
            return Port<Collection>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
        }
    };

    template <typename Collection>
    struct PreparedEntryMapComponent
    {
        static Port<Collection> compose(Wiring &w, Port<Collection> input)
        {
            return stdlib::component<PreparedEntryMapStrategy<Collection>>(w, "prepared-map", input);
        }
    };

    EvalNodeRunOptions map_run_window(std::size_t begin, std::size_t end)
    {
        return {.start_time = MIN_ST + MIN_TD * static_cast<Int>(begin),
                .end_time = MIN_ST + MIN_TD * static_cast<Int>(end)};
    }

    template <typename T>
    std::vector<std::optional<T>> input_slice(const std::vector<std::optional<T>> &input,
                                              std::size_t begin, std::size_t end)
    {
        return {input.begin() + static_cast<std::ptrdiff_t>(begin),
                input.begin() + static_cast<std::ptrdiff_t>(end)};
    }
}  // namespace

TEST_CASE("compiled map_: deferred TSD children compose per key against live global state", "[map][deferred]")
{
    stdlib::register_standard_operators();

    // Empty start -> compose never runs; "a" gets +100; tick "a" keeps +100;
    // "b" gets +200; remove "a" then re-insert "a" -> recomposes fresh with +300.
    const auto input = values<Value>(
        dict_delta<Str, TS<Int>>({}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{2}}}),
        dict_delta<Str, TS<Int>>({{"b"s, Int{3}}}),
        dict_delta<Str, TS<Int>>({}, {"a"s}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{4}}}));
    const auto expected = values<Value>(
        dict_delta<Str, TS<Int>>({}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{101}}}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{102}}}),
        dict_delta<Str, TS<Int>>({{"b"s, Int{203}}}),
        dict_delta<Str, TS<Int>>({}, {"a"s}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{304}}}));

    CHECK_OUTPUT(eval_node<DeferredDictMapGraph>(input), expected);

    // Verify dynamic child storage ownership through MapNodeView.
    Wiring w;
    auto replay = wire<stdlib::replay_impl, IntDict>(w, Str{"in"});
    auto out = DeferredDictMapGraph::compose(w, replay);
    wire<stdlib::null_sink>(w, out);
    GraphBuilder builder = std::move(w).finish();
    set_replay_values(builder.global_state(), "in",
                      values<Value>(dict_delta<Str, TS<Int>>({}), dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})));

    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + MIN_TD * 2);
    auto executor = executor_builder.make_executor();
    auto graph = executor.view().graph();
    graph.start(MIN_ST);
    NodeView map_node_view;
    for (std::size_t i = 0; i < graph.node_count(); ++i)
    {
        auto node = graph.node_at(i);
        if (node.is<MapNodeView>()) { map_node_view = std::move(node); break; }
    }
    REQUIRE(map_node_view.valid());
    auto typed = map_node_view.as<MapNodeView>();
    REQUIRE(graph.evaluate(MIN_ST));
    CHECK(typed.active_count() == 0);
    CHECK(graph.global_state().get_as<Int>("visits") == 0);
    REQUIRE(graph.evaluate(MIN_ST + MIN_TD));
    CHECK(typed.active_count() == 1);
    CHECK(graph.global_state().get_as<Int>("visits") == 1);
    CHECK_FALSE(typed.child_graphs_use_in_place_storage());
    graph.stop();
}

TEST_CASE("compiled map_: deferred dynamic TSL children compose per index against live global state",
          "[map][deferred]")
{
    stdlib::register_standard_operators();

    // Empty -> grow to 1 (index 0: +100) -> grow to 2 (index 1: +200) ->
    // shrink to 1 (retires index 1) -> re-grow to 2 (index 1 recomposes fresh: +300).
    const auto input = values<Value>(
        dynamic_list_delta<TS<Int>>({}, {}, 0),
        dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1),
        dynamic_list_delta<TS<Int>>({{1, Int{2}}}, {}, 2),
        dynamic_list_delta<TS<Int>>({}, {1}, 1),
        dynamic_list_delta<TS<Int>>({{0, Int{5}}, {1, Int{6}}}, {}, 2));
    const auto expected = values<Value>(
        dynamic_list_delta<TS<Int>>({}),
        dynamic_list_delta<TS<Int>>({{0, Int{101}}}, {}, 1),
        dynamic_list_delta<TS<Int>>({{1, Int{202}}}, {}, 2),
        dynamic_list_delta<TS<Int>>({}, {1}, 1),
        dynamic_list_delta<TS<Int>>({{0, Int{105}}, {1, Int{306}}}, {}, 2));

    CHECK_OUTPUT(eval_node<DeferredListMapGraph>(input), expected);

    // Verify dynamic child storage ownership through TslMapNodeView.
    Wiring w;
    auto replay = wire<stdlib::replay_impl, IntList>(w, Str{"in"});
    auto out = DeferredListMapGraph::compose(w, replay);
    wire<stdlib::null_sink>(w, out);
    GraphBuilder builder = std::move(w).finish();
    set_replay_values(builder.global_state(), "in",
                      values<Value>(dynamic_list_delta<TS<Int>>({}, {}, 0),
                                    dynamic_list_delta<TS<Int>>({{0, Int{7}}}, {}, 1)));

    GraphExecutorBuilder executor_builder;
    executor_builder.graph_builder(std::move(builder))
        .start_time(MIN_ST)
        .end_time(MIN_ST + MIN_TD * 2);
    auto executor = executor_builder.make_executor();
    auto graph = executor.view().graph();
    graph.start(MIN_ST);
    NodeView tsl_node_view;
    for (std::size_t i = 0; i < graph.node_count(); ++i)
    {
        auto node = graph.node_at(i);
        if (node.is<TslMapNodeView>()) { tsl_node_view = std::move(node); break; }
    }
    REQUIRE(tsl_node_view.valid());
    auto typed = tsl_node_view.as<TslMapNodeView>();
    REQUIRE(graph.evaluate(MIN_ST));
    CHECK(typed.active_count() == 0);
    CHECK(graph.global_state().get_as<Int>("visits") == 0);
    REQUIRE(graph.evaluate(MIN_ST + MIN_TD));
    CHECK(typed.active_count() == 1);
    CHECK(graph.global_state().get_as<Int>("visits") == 1);
    CHECK_FALSE(typed.child_graphs_use_in_place_storage());
    graph.stop();
}

TEST_CASE("compiled map_sink_ and multi-input map_: deferred children support key/index, broadcasts, and multiplex",
          "[map][deferred]")
{
    stdlib::register_standard_operators();

    SECTION("TSD map_sink_ with key and broadcast")
    {
        GlobalContext context;
        const auto input = values<Value>(
            dict_delta<Str, TS<Int>>({}), none,
            dict_delta<Str, TS<Int>>({{"a"s, Int{5}}}), none,
            dict_delta<Str, TS<Int>>({{"b"s, Int{7}}}), none);
        // Probe one tick after each collection update to observe the completed sink work.
        CHECK_OUTPUT(eval_node<DeferredDictSinkGraph>(input, values<Int>(10), values<Int>(none, 1, none, 2, none, 3)),
                     values<Str>(none, "0|", none, "1|a:0:15", none, "2|a:0:15,b:1:17"));
        CHECK(context.state().view().get_as<Int>("visits") == 2);
        CHECK(context.state().view().get_as<Str>("log") == "a:0:15,b:1:17");
    }

    SECTION("Dynamic TSL map_sink_ with index and broadcast")
    {
        GlobalContext context;
        const auto input = values<Value>(
            dynamic_list_delta<TS<Int>>({}, {}, 0), none,
            dynamic_list_delta<TS<Int>>({{0, Int{5}}}, {}, 1), none,
            dynamic_list_delta<TS<Int>>({{1, Int{7}}}, {}, 2), none);
        CHECK_OUTPUT(eval_node<DeferredListSinkGraph>(input, values<Int>(10), values<Int>(none, 1, none, 2, none, 3)),
                     values<Str>(none, "0|", none, "1|0:0:15", none, "2|0:0:15,1:1:17"));
        CHECK(context.state().view().get_as<Int>("visits") == 2);
        CHECK(context.state().view().get_as<Str>("log") == "0:0:15,1:1:17");
    }

    SECTION("Multi-dictionary multiplexed map_ with explicit keys")
    {
        const auto left = values<Value>(
            dict_delta<Str, TS<Int>>({{"a"s, Int{2}}}),
            dict_delta<Str, TS<Int>>({{"b"s, Int{3}}}));
        const auto right = values<Value>(
            dict_delta<Str, TS<Int>>({{"a"s, Int{4}}}),
            dict_delta<Str, TS<Int>>({{"b"s, Int{5}}}));
        const auto keys = values<Value>(
            set_delta<Str>({"a"s}, {}),
            set_delta<Str>({"b"s}, {}));
        // "a" (visits=0 -> bonus=0): (2+4)*2+0 = 12; "b" (visits=1 -> bonus=10): (3+5)*2+10 = 26.
        CHECK_OUTPUT(eval_node<DeferredMultiDictMapGraph>(left, values<Int>(2, none), right, keys),
                     values<Value>(
                         dict_delta<Str, TS<Int>>({{"a"s, Int{12}}}),
                         dict_delta<Str, TS<Int>>({{"b"s, Int{26}}})));
    }

    SECTION("Multi-list multiplexed map_")
    {
        const auto left = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, Int{2}}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{1, Int{3}}}, {}, 2));
        const auto right = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, Int{4}}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{1, Int{5}}}, {}, 2));
        CHECK_OUTPUT(eval_node<DeferredMultiListMapGraph>(left, values<Int>(2, none), right),
                     values<Value>(
                         dynamic_list_delta<TS<Int>>({{0, Int{12}}}, {}, 1),
                         dynamic_list_delta<TS<Int>>({{1, Int{26}}}, {}, 2)));
    }
}

TEST_CASE("compiled map_: fallible ordinary computation in deferred compose fails only on key/index activation",
          "[map][deferred]")
{
    stdlib::register_standard_operators();

    SECTION("empty TSD does not invoke fallible compose")
    {
        CHECK_OUTPUT(
            eval_node<FallibleDictMapGraph>(values<Bool>(true), values<Value>(dict_delta<Str, TS<Int>>({}))),
            values<Value>(dict_delta<Str, TS<Int>>({})));
        CHECK_OUTPUT(
            eval_node<FallibleDictSinkGraph>(values<Bool>(true), values<Value>(dict_delta<Str, TS<Int>>({}))),
            values<Bool>(true));
    }

    SECTION("empty dynamic TSL does not invoke fallible compose")
    {
        CHECK_OUTPUT(
            eval_node<FallibleListMapGraph>(values<Bool>(true),
                                            values<Value>(dynamic_list_delta<TS<Int>>({}, {}, 0))),
            values<Value>(dynamic_list_delta<TS<Int>>({})));
        CHECK_OUTPUT(
            eval_node<FallibleListSinkGraph>(values<Bool>(true),
                                             values<Value>(dynamic_list_delta<TS<Int>>({}, {}, 0))),
            values<Bool>(true));
    }

    SECTION("mid-run TSD activation failure throws at that key's cycle and unwinds cleanly")
    {
        CHECK_THROWS_WITH(
            eval_node<FallibleDictMapGraph>(
                values<Bool>(false, true),
                values<Value>(dict_delta<Str, TS<Int>>({{"ok"s, Int{5}}}),
                              dict_delta<Str, TS<Int>>({{"bad"s, Int{6}}}))),
            Catch::Matchers::ContainsSubstring("convert.invalid"));
        CHECK_THROWS_WITH(
            eval_node<FallibleDictSinkGraph>(
                values<Bool>(false, true),
                values<Value>(dict_delta<Str, TS<Int>>({{"ok"s, Int{5}}}),
                              dict_delta<Str, TS<Int>>({{"bad"s, Int{6}}}))),
            Catch::Matchers::ContainsSubstring("convert.invalid"));
    }

    SECTION("mid-run dynamic TSL activation failure throws at that index's cycle and unwinds cleanly")
    {
        CHECK_THROWS_WITH(
            eval_node<FallibleListMapGraph>(
                values<Bool>(false, true),
                values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{5}}}, {}, 1),
                              dynamic_list_delta<TS<Int>>({{1, Int{6}}}, {}, 2))),
            Catch::Matchers::ContainsSubstring("convert.invalid"));
        CHECK_THROWS_WITH(
            eval_node<FallibleListSinkGraph>(
                values<Bool>(false, true),
                values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{5}}}, {}, 1),
                              dynamic_list_delta<TS<Int>>({{1, Int{6}}}, {}, 2))),
            Catch::Matchers::ContainsSubstring("convert.invalid"));
    }

    SECTION("enclosing try_except_ captures activation-time failure")
    {
        CHECK_OUTPUT(
            eval_node<TryExceptFallibleDictMapGraph>(
                values<Bool>(false, true),
                values<Value>(dict_delta<Str, TS<Int>>({{"ok"s, Int{5}}}),
                              dict_delta<Str, TS<Int>>({{"bad"s, Int{6}}}))),
            values<Bool>(none, true));
    }
}

TEST_CASE("compiled map_: deferred forwarding and pass-through outputs require preserve_terminal",
          "[map][deferred]")
{
    stdlib::register_standard_operators();

    SECTION("TSD without preserve_terminal rejects pass-through and composed structural adapter")
    {
        CHECK_THROWS_WITH(
            (eval_node<MixedTopologyMapGraph<IntDict, false>>(
                values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})),
                values<Bool>(true))),
            Catch::Matchers::ContainsSubstring("preserve_terminal"));
        CHECK_THROWS_WITH(
            (eval_node<ComposedBundleMapGraph<IntDict, false>>(
                values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})))),
            Catch::Matchers::ContainsSubstring("preserve_terminal"));
    }

    SECTION("Dynamic TSL without preserve_terminal rejects pass-through and composed structural adapter")
    {
        CHECK_THROWS_WITH(
            (eval_node<MixedTopologyMapGraph<IntList, false>>(
                values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1)),
                values<Bool>(true))),
            Catch::Matchers::ContainsSubstring("preserve_terminal"));
        CHECK_THROWS_WITH(
            (eval_node<ComposedBundleMapGraph<IntList, false>>(
                values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1)))),
            Catch::Matchers::ContainsSubstring("preserve_terminal"));
    }

    SECTION("TSD with preserve_terminal mixes pass-through, plain local, and nested switch_ across keys")
    {
        const auto input = values<Value>(
            dict_delta<Str, TS<Int>>({{"pass"s, Int{1}}}),
            dict_delta<Str, TS<Int>>({{"local"s, Int{2}}}),
            dict_delta<Str, TS<Int>>({{"sw"s, Int{3}}}),
            dict_delta<Str, TS<Int>>({{"pass"s, Int{10}}, {"local"s, Int{20}}, {"sw"s, Int{30}}}),
            dict_delta<Str, TS<Int>>({}, {"sw"s, "pass"s}));
        const auto pick = values<Bool>(true, none, none, false, none);
        CHECK_OUTPUT(
            (eval_node<MixedTopologyMapGraph<IntDict, true>>(input, pick)),
            values<Value>(
                dict_delta<Str, TS<Int>>({{"pass"s, Int{1}}}),
                dict_delta<Str, TS<Int>>({{"local"s, Int{102}}}),
                dict_delta<Str, TS<Int>>({{"sw"s, Int{203}}}),
                dict_delta<Str, TS<Int>>({{"pass"s, Int{10}}, {"local"s, Int{120}}, {"sw"s, Int{330}}}),
                dict_delta<Str, TS<Int>>({}, {"sw"s, "pass"s})));
    }

    SECTION("Dynamic TSL with preserve_terminal mixes pass-through, plain local, and nested switch_ across resize")
    {
        const auto input = values<Value>(
            dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1),
            dynamic_list_delta<TS<Int>>({{1, Int{2}}}, {}, 2),
            dynamic_list_delta<TS<Int>>({{2, Int{3}}}, {}, 3),
            dynamic_list_delta<TS<Int>>({{0, Int{10}}, {1, Int{20}}, {2, Int{30}}}),
            dynamic_list_delta<TS<Int>>({}, {1, 2}, 1),
            dynamic_list_delta<TS<Int>>({{1, Int{4}}}, {}, 2));
        const auto pick = values<Bool>(true, none, none, false, none, true);
        // Index 0: visits=0 (pass), index 1: visits=1 (+100), index 2: visits=2 (switch: true=+200, false=+300),
        // after shrink & re-grow index 1: visits=3 (switch: true=+200).
        CHECK_OUTPUT(
            (eval_node<MixedTopologyMapGraph<IntList, true>>(input, pick)),
            values<Value>(
                dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1),
                dynamic_list_delta<TS<Int>>({{1, Int{102}}}, {}, 2),
                dynamic_list_delta<TS<Int>>({{2, Int{203}}}, {}, 3),
                dynamic_list_delta<TS<Int>>({{0, Int{10}}, {1, Int{120}}, {2, Int{330}}}),
                dynamic_list_delta<TS<Int>>({}, {1, 2}, 1),
                dynamic_list_delta<TS<Int>>({{1, Int{204}}}, {}, 2)));
    }

    SECTION("TSD and dynamic TSL composed TSB with preserve_terminal")
    {
        CHECK_OUTPUT(
            (eval_node<ComposedBundleMapGraph<IntDict, true>>(
                values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{5}}}),
                              dict_delta<Str, TS<Int>>({{"b"s, Int{7}}})))),
            values<Value>(
                dict_delta<Str, PairBundle>({{"a"s, tsb_delta<PairBundle>(Int{6}, Int{15})}}),
                dict_delta<Str, PairBundle>({{"b"s, tsb_delta<PairBundle>(Int{9}, Int{17})}})));

        CHECK_OUTPUT(
            (eval_node<ComposedBundleMapGraph<IntList, true>>(
                values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{5}}}, {}, 1),
                              dynamic_list_delta<TS<Int>>({{1, Int{7}}}, {}, 2),
                              dynamic_list_delta<TS<Int>>({}, {1}, 1)))),
            values<Value>(
                dynamic_list_delta<PairBundle>({{0, tsb_delta<PairBundle>(Int{6}, Int{15})}}, {}, 1),
                dynamic_list_delta<PairBundle>({{1, tsb_delta<PairBundle>(Int{9}, Int{17})}}, {}, 2),
                dynamic_list_delta<PairBundle>({}, {1}, 1)));
    }

    SECTION("REF declared output schema forwards automatically")
    {
        struct ReadDictRefs
        {
            static Port<IntDict> compose(Wiring &w, Port<IntDict> input)
            {
                auto refs = RefOutputMapGraph<IntDict>::compose(w, input);
                return Port<IntDict>{w, graph_wiring_detail::adapt_source_for_input(
                                            w, ts_type<IntDict>(), refs.erased())};
            }
        };
        CHECK_OUTPUT(
            eval_node<ReadDictRefs>(
                values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}),
                              dict_delta<Str, TS<Int>>({{"b"s, Int{2}}}))),
            values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{51}}}),
                          dict_delta<Str, TS<Int>>({{"b"s, Int{62}}})));

        struct ReadListRefs
        {
            static Port<IntList> compose(Wiring &w, Port<IntList> input)
            {
                auto refs = RefOutputMapGraph<IntList>::compose(w, input);
                return Port<IntList>{w, compiled::map_(w, refs.erased(), {}, compile_subgraph<AddExtraGraph<0>>(w))};
            }
        };
        CHECK_OUTPUT(
            eval_node<ReadListRefs>(
                values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1),
                              dynamic_list_delta<TS<Int>>({{1, Int{2}}}, {}, 2),
                              dynamic_list_delta<TS<Int>>({}, {1}, 1))),
            values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{51}}}, {}, 1),
                          dynamic_list_delta<TS<Int>>({{1, Int{62}}}, {}, 2),
                          dynamic_list_delta<TS<Int>>({}, {1}, 1)));
    }

    SECTION("Projected child output requires preserve_terminal and works when declared")
    {
        struct ProducePairNode
        {
            static void eval(In<"x", TS<Int>> x, Out<PairBundle> out)
            {
                out.field<"a">().set(x.value() + 10);
                out.field<"b">().set(x.value() + 20);
            }
        };
        struct ProjectedFieldChild
        {
            static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x)
            {
                const Int visits = w.global_state().get_as<Int>("visits");
                w.global_state().set("visits", Value{visits + 1});
                auto pair = wire<ProducePairNode>(w, x);
                auto field = subgraph_wiring_detail::tsb_field_ref(
                    pair.erased(), visits == 0 ? 0 : 1, ts_type<TS<Int>>());
                return Port<TS<Int>>{w, std::move(field)};
            }
        };
        struct ProjectedDictReject
        {
            static Port<IntDict> compose(Wiring &w, Port<IntDict> input)
            {
                w.global_state().set("visits", Value{Int{0}});
                DeferredSubGraph child;
                child.boundary = boundary_of<ProjectedFieldChild>();
                child.compose = [](Wiring &live) { return compile_subgraph<ProjectedFieldChild>(live); };
                child.checkpoint_signature = "proj-reject-v1";
                return Port<IntDict>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
            }
        };
        struct ProjectedDictAccept
        {
            static Port<IntDict> compose(Wiring &w, Port<IntDict> input)
            {
                w.global_state().set("visits", Value{Int{0}});
                DeferredSubGraph child;
                child.boundary = boundary_of<ProjectedFieldChild>();
                child.boundary.preserve_terminal = true;
                child.compose = [](Wiring &live) { return compile_subgraph<ProjectedFieldChild>(live); };
                child.checkpoint_signature = "proj-accept-v1";
                return Port<IntDict>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
            }
        };
        struct ProjectedListAccept
        {
            static Port<IntList> compose(Wiring &w, Port<IntList> input)
            {
                w.global_state().set("visits", Value{Int{0}});
                DeferredSubGraph child;
                child.boundary = boundary_of<ProjectedFieldChild>();
                child.boundary.preserve_terminal = true;
                child.compose = [](Wiring &live) { return compile_subgraph<ProjectedFieldChild>(live); };
                child.checkpoint_signature = "proj-list-accept-v1";
                return Port<IntList>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
            }
        };

        CHECK_THROWS_WITH(
            eval_node<ProjectedDictReject>(values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}))),
            Catch::Matchers::ContainsSubstring("preserve_terminal"));
        CHECK_OUTPUT(
            eval_node<ProjectedDictAccept>(
                values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}),
                              dict_delta<Str, TS<Int>>({{"b"s, Int{2}}}))),
            values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{11}}}),
                          dict_delta<Str, TS<Int>>({{"b"s, Int{22}}})));
        CHECK_OUTPUT(
            eval_node<ProjectedListAccept>(
                values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1),
                              dynamic_list_delta<TS<Int>>({{1, Int{2}}}, {}, 2),
                              dynamic_list_delta<TS<Int>>({}, {1}, 1))),
            values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{11}}}, {}, 1),
                          dynamic_list_delta<TS<Int>>({{1, Int{22}}}, {}, 2),
                          dynamic_list_delta<TS<Int>>({}, {1}, 1)));
    }

    SECTION("Nested deferred switch_ inside deferred map_ shares root GlobalState")
    {
        struct NestedDeferredSwitchChild
        {
            static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> x, Port<TS<Bool>> mode)
            {
                const Int map_count = w.global_state().get_as<Int>("map_visits");
                w.global_state().set("map_visits", Value{map_count + 1});
                SwitchBranchGraph on_true;
                on_true.key = Value{Bool{true}};
                on_true.boundary = boundary_of<VisitShapedChild>();
                on_true.compose = [](Wiring &live) { return compile_subgraph<VisitShapedChild>(live); };
                on_true.checkpoint_signature = "nested-sw-true-v1";
                SwitchBranchGraph on_false;
                on_false.key = Value{Bool{false}};
                on_false.graph = compile_subgraph<AddExtraGraph<0>>(w);
                std::vector<SwitchBranchGraph> branches;
                branches.push_back(std::move(on_true));
                branches.push_back(std::move(on_false));
                return Port<TS<Int>>{
                    w, compiled::switch_(w, mode.erased(), std::array{x.erased()}, std::move(branches))};
            }
        };
        struct NestedDeferredMapGraph
        {
            static Port<IntDict> compose(Wiring &w, Port<IntDict> input, Port<TS<Bool>> mode)
            {
                w.global_state().set("map_visits", Value{Int{0}});
                w.global_state().set("visits", Value{Int{0}});
                DeferredSubGraph child;
                child.boundary = boundary_of<NestedDeferredSwitchChild>();
                child.boundary.preserve_terminal = true;
                child.compose = [](Wiring &live) { return compile_subgraph<NestedDeferredSwitchChild>(live); };
                child.checkpoint_signature = "nested-map-v1";
                return Port<IntDict>{w, compiled::map_(w, input.erased(), std::array{mode.erased()}, std::move(child))};
            }
        };
        CHECK_OUTPUT(
            eval_node<NestedDeferredMapGraph>(
                values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}),
                              dict_delta<Str, TS<Int>>({{"b"s, Int{2}}}),
                              dict_delta<Str, TS<Int>>({{"a"s, Int{3}}})),
                values<Bool>(false, true, true)),
            // t0: mode=false -> "a" uses +0 (1), visits still 0.
            // t1: mode=true -> "a" activates true branch (visits 0->1, +100 -> 101), "b" activates true branch (visits 1->2, +200 -> 202).
            // t2: "a"=3 -> 103.
            values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}),
                          dict_delta<Str, TS<Int>>({{"a"s, Int{101}}, {"b"s, Int{202}}}),
                          dict_delta<Str, TS<Int>>({{"a"s, Int{103}}})));
    }
}

TEST_CASE("compiled map_: deferred validation rejects invalid boundaries, captures, and aggregate store reads",
          "[map][deferred]")
{
    stdlib::register_standard_operators();

    SECTION("wiring-time contract checks")
    {
        Wiring w;
        auto dict = wire<stdlib::replay_impl, IntDict>(w, Str{"d"});

        DeferredSubGraph no_compose;
        no_compose.boundary = boundary_of<VisitShapedChild>();
        no_compose.checkpoint_signature = "sig-v1";
        CHECK_THROWS_WITH(compiled::map_(w, dict.erased(), {}, std::move(no_compose)),
                          Catch::Matchers::ContainsSubstring("compose callback"));

        DeferredSubGraph no_sig;
        no_sig.boundary = boundary_of<VisitShapedChild>();
        no_sig.compose = [](Wiring &live) { return compile_subgraph<VisitShapedChild>(live); };
        CHECK_THROWS_WITH(compiled::map_(w, dict.erased(), {}, std::move(no_sig)),
                          Catch::Matchers::ContainsSubstring("checkpoint_signature"));

        DeferredSubGraph wrong_arity;
        wrong_arity.boundary.input_schemas = {ts_type<TS<Int>>(), ts_type<TS<Int>>()};
        wrong_arity.boundary.output_schema = ts_type<TS<Int>>();
        wrong_arity.compose = [](Wiring &live) { return compile_subgraph<VisitShapedChild>(live); };
        wrong_arity.checkpoint_signature = "wrong-arity-v1";
        CHECK_THROWS_WITH(compiled::map_(w, dict.erased(), {}, std::move(wrong_arity)),
                          Catch::Matchers::ContainsSubstring("different number of inputs"));

        DeferredSubGraph wrong_schema;
        wrong_schema.boundary.input_schemas = {ts_type<TS<Str>>()};
        wrong_schema.boundary.output_schema = ts_type<TS<Int>>();
        wrong_schema.compose = [](Wiring &live) { return compile_subgraph<VisitShapedChild>(live); };
        wrong_schema.checkpoint_signature = "wrong-schema-v1";
        CHECK_THROWS_WITH(compiled::map_(w, dict.erased(), {}, std::move(wrong_schema)),
                          Catch::Matchers::ContainsSubstring("cannot bind"));

        DeferredSubGraph sink_for_value;
        sink_for_value.boundary = boundary_of<FallibleSinkChild>();
        sink_for_value.compose = [](Wiring &live) { return compile_subgraph<FallibleSinkChild>(live); };
        sink_for_value.checkpoint_signature = "sink-v1";
        CHECK_THROWS_WITH(compiled::map_(w, dict.erased(), {}, std::move(sink_for_value)),
                          Catch::Matchers::ContainsSubstring("must produce an output"));

        DeferredSubGraph value_for_sink;
        value_for_sink.boundary = boundary_of<VisitShapedChild>();
        value_for_sink.compose = [](Wiring &live) { return compile_subgraph<VisitShapedChild>(live); };
        value_for_sink.checkpoint_signature = "val-v1";
        CHECK_THROWS_WITH(compiled::map_sink_(w, dict.erased(), {}, std::move(value_for_sink)),
                          Catch::Matchers::ContainsSubstring("must be a sink"));
    }

    SECTION("activation-time output mismatch is rejected")
    {
        struct BadOutputChild
        {
            static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>>)
            {
                return wire<stdlib::const_, TS<Str>>(w, Str{"wrong"});
            }
        };
        struct BadOutputMapGraph
        {
            static Port<IntDict> compose(Wiring &w, Port<IntDict> input)
            {
                DeferredSubGraph child;
                child.boundary = boundary_of<VisitShapedChild>();
                child.compose = [](Wiring &live) { return compile_subgraph<BadOutputChild>(live); };
                child.checkpoint_signature = "bad-output-v1";
                return Port<IntDict>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
            }
        };
        CHECK_THROWS_WITH(
            eval_node<BadOutputMapGraph>(values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}))),
            Catch::Matchers::ContainsSubstring("differs from its declared boundary"));
    }

    SECTION("activation-time outer port capture is rejected")
    {
        struct CapturedOuterMapGraph
        {
            static Port<IntDict> compose(Wiring &w, Port<IntDict> input, Port<TS<Int>> outer)
            {
                DeferredSubGraph child;
                child.boundary = boundary_of<VisitShapedChild>();
                WiringPortRef captured = outer.erased();
                child.compose = [captured](Wiring &live) {
                    CompiledSubGraph compiled = compile_subgraph<AddExtraGraph<1>>(live);
                    compiled.captured_inputs.push_back(captured);
                    compiled.input_schemas.push_back(captured.schema);
                    return compiled;
                };
                child.checkpoint_signature = "capture-v1";
                return Port<IntDict>{w, compiled::map_(w, input.erased(), {}, std::move(child))};
            }
        };
        CHECK_THROWS_WITH(
            eval_node<CapturedOuterMapGraph>(values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})),
                                             values<Int>(1)),
            Catch::Matchers::ContainsSubstring("cannot capture outer ports"));
    }

    SECTION("aggregate GlobalState reads are rejected for TSD and dynamic TSL")
    {
        const auto d_in = values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}));
        const auto l_in = values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1));

        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntDict, 0>>(d_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntDict, 1>>(d_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntDict, 2>>(d_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntDict, 3>>(d_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));

        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntList, 0>>(l_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntList, 1>>(l_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntList, 2>>(l_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
        CHECK_THROWS_WITH((eval_node<AggregateReadMapGraph<IntList, 3>>(l_in)),
                          Catch::Matchers::ContainsSubstring("aggregate GlobalState"));
    }
}

TEST_CASE("compiled map_: deferred TSD checkpoints recover every activation cut with downstream consumers",
          "[checkpoint][map][deferred]")
{
    stdlib::register_standard_operators();

    // t0: empty (sum=0+0=0)
    // t1: add "a"=1 (visits 0->1, +100 -> 101) + bonus 0 = 101
    // t2: add "b"=2 (visits 1->2, +200 -> 202), "a" stays 101 + bonus 5 = 308
    // t3: tick "a"=3 (acc=4 -> 104), "b" stays 202 + bonus 0 = 306
    // t4: remove "a" -> only "b"=202 + bonus 0 = 202
    // t5: re-add "a"=4 (visits 2->3, +300 -> 304), "b"=202 + bonus 1 = 507
    const auto input = values<Value>(
        dict_delta<Str, TS<Int>>({}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}),
        dict_delta<Str, TS<Int>>({{"b"s, Int{2}}}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{3}}}),
        dict_delta<Str, TS<Int>>({}, {"a"s}),
        dict_delta<Str, TS<Int>>({{"a"s, Int{4}}}));
    const auto bonus = values<Int>(0, 0, 5, 0, 0, 1);
    const auto expected = values<Int>(0, 101, 308, 306, 202, 507);

    for (std::size_t cut = 1; cut < input.size(); ++cut)
    {
        INFO("checkpoint after input index " << cut - 1);
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        std::size_t commits = 0;
        configure_component_recovery(context.state().view(), {
            .component_id = "deferred-dict-map",
            .load = [&] { return completed; },
            .commit = [&](const auto &image) {
                std::string bytes;
                encode_component_checkpoint(image, bytes);
                completed = decode_component_checkpoint(bytes);
                ++commits;
            }});

        CHECK_OUTPUT(eval_node_with_options<DictRecoveryComponent<true>>(
                         map_run_window(0, cut),
                         input_slice(input, 0, cut),
                         input_slice(bonus, 0, cut)),
                     input_slice(expected, 0, cut));
        REQUIRE(completed);
        CHECK_OUTPUT(eval_node_with_options<DictRecoveryComponent<true>>(
                         map_run_window(cut, input.size()),
                         input_slice(input, cut, input.size()),
                         input_slice(bonus, cut, bonus.size())),
                     input_slice(expected, cut, expected.size()));
        CHECK(commits == 2);
    }
}

TEST_CASE("compiled map_: deferred dynamic TSL checkpoints recover every activation cut with downstream consumers",
          "[checkpoint][map][deferred]")
{
    stdlib::register_standard_operators();

    // t0: empty (sum=0)
    // t1: grow to 1, [0]=1 (visits 0->1, +100 -> 101) + bonus 0 = 101
    // t2: grow to 2, [1]=2 (visits 1->2, +200 -> 202), [0]=101 + bonus 5 = 308
    // t3: tick [0]=3 (acc=4 -> 104), [1]=202 + bonus 0 = 306
    // t4: shrink to 1 -> only [0]=104 + bonus 0 = 104
    // t5: re-grow to 2, [1]=4 (visits 2->3, +300 -> 304), [0]=104 + bonus 1 = 409
    const auto input = values<Value>(
        dynamic_list_delta<TS<Int>>({}, {}, 0),
        dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1),
        dynamic_list_delta<TS<Int>>({{1, Int{2}}}, {}, 2),
        dynamic_list_delta<TS<Int>>({{0, Int{3}}}),
        dynamic_list_delta<TS<Int>>({}, {1}, 1),
        dynamic_list_delta<TS<Int>>({{1, Int{4}}}, {}, 2));
    const auto bonus = values<Int>(0, 0, 5, 0, 0, 1);
    const auto expected = values<Int>(0, 101, 308, 306, 104, 409);

    for (std::size_t cut = 1; cut < input.size(); ++cut)
    {
        INFO("checkpoint after input index " << cut - 1);
        GlobalContext context;
        std::optional<ComponentCheckpoint> completed;
        std::size_t commits = 0;
        configure_component_recovery(context.state().view(), {
            .component_id = "deferred-list-map",
            .load = [&] { return completed; },
            .commit = [&](const auto &image) {
                std::string bytes;
                encode_component_checkpoint(image, bytes);
                completed = decode_component_checkpoint(bytes);
                ++commits;
            }});

        CHECK_OUTPUT(eval_node_with_options<ListRecoveryComponent<true>>(
                         map_run_window(0, cut),
                         input_slice(input, 0, cut),
                         input_slice(bonus, 0, cut)),
                     input_slice(expected, 0, cut));
        REQUIRE(completed);
        CHECK_OUTPUT(eval_node_with_options<ListRecoveryComponent<true>>(
                         map_run_window(cut, input.size()),
                         input_slice(input, cut, input.size()),
                         input_slice(bonus, cut, bonus.size())),
                     input_slice(expected, cut, expected.size()));
        CHECK(commits == 2);
    }
}

TEST_CASE("compiled map_: deferred recovery replays prepared entries and preserves fresh live store",
          "[checkpoint][map][deferred]")
{
    stdlib::register_standard_operators();

    SECTION("TSD prepared entries replay onto fresh recovery context")
    {
        const auto run = [](std::size_t begin, const std::vector<std::optional<Value>> &dicts) {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntDict>(w, Str{"in"});
            auto out = PreparedEntryMapComponent<IntDict>::compose(w, in);
            wire<stdlib::null_sink>(w, out);
            GraphBuilder builder = std::move(w).finish();
            set_replay_values(builder.global_state(), "in", dicts);
            GraphExecutorBuilder executor_builder;
            executor_builder.graph_builder(std::move(builder))
                .start_time(MIN_ST + MIN_TD * static_cast<Int>(begin))
                .end_time(MIN_ST + MIN_TD * static_cast<Int>(begin + dicts.size()));
            auto executor = executor_builder.make_executor();
            executor.view().run();
            CHECK(executor.view().graph().global_state().is_prepared("prep_map_key"));
        };
        std::optional<ComponentCheckpoint> completed;
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "prepared-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            run(0, values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{7}}})));
        }
        REQUIRE(completed);
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "prepared-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            run(1, values<Value>(none));
        }
    }

    SECTION("Dynamic TSL prepared entries replay onto fresh recovery context")
    {
        const auto run = [](std::size_t begin, const std::vector<std::optional<Value>> &lists) {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntList>(w, Str{"in"});
            auto out = PreparedEntryMapComponent<IntList>::compose(w, in);
            wire<stdlib::null_sink>(w, out);
            GraphBuilder builder = std::move(w).finish();
            set_replay_values(builder.global_state(), "in", lists);
            GraphExecutorBuilder executor_builder;
            executor_builder.graph_builder(std::move(builder))
                .start_time(MIN_ST + MIN_TD * static_cast<Int>(begin))
                .end_time(MIN_ST + MIN_TD * static_cast<Int>(begin + lists.size()));
            auto executor = executor_builder.make_executor();
            executor.view().run();
            CHECK(executor.view().graph().global_state().is_prepared("prep_map_key"));
        };
        std::optional<ComponentCheckpoint> completed;
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "prepared-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            run(0, values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{7}}}, {}, 1)));
        }
        REQUIRE(completed);
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "prepared-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            run(1, values<Value>(none));
        }
    }

    SECTION("Fresh context replay does not mutate live store; new post-recovery key reads fresh live store")
    {
        std::optional<ComponentCheckpoint> completed;
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-dict-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            CHECK_OUTPUT(eval_node_with_options<DictRecoveryComponent<true>>(
                             map_run_window(0, 1),
                             values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})),
                             values<Int>(0)),
                         values<Int>(101));
        }
        REQUIRE(completed);
        {
            GlobalContext context;
            // Caller seeds visits=2 in the fresh recovery context; replaying "a" must NOT bump it to 3.
            context.state().view().set("visits", Value{Int{2}});
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-dict-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            CHECK_OUTPUT(eval_node_with_options<DictRecoveryComponent<true>>(
                             map_run_window(1, 2),
                             values<Value>(dict_delta<Str, TS<Int>>({{"b"s, Int{2}}})),
                             values<Int>(0)),
                         // "a" stays 101 (+100), "b" sees visits=2 (+300 -> 302) => 403.
                         values<Int>(403));
            CHECK(context.state().view().get_as<Int>("visits") == 3);
        }
        // A second recovery from the checkpoint written after the first recovery preserves both "a" (+100) and "b" (+300).
        REQUIRE(completed);
        {
            GlobalContext context;
            context.state().view().set("visits", Value{Int{0}});
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-dict-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            CHECK_OUTPUT(eval_node_with_options<DictRecoveryComponent<true>>(
                             map_run_window(2, 3),
                             values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{5}}, {"b"s, Int{6}}})),
                             values<Int>(0)),
                         // "a" acc=1+5=6 -> 106, "b" acc=2+6=8 -> 308 => 414.
                         values<Int>(414));
            CHECK(context.state().view().get_as<Int>("visits") == 0);
        }
    }
}

TEST_CASE("compiled map_: deferred checkpoint signatures and custom payloads are validated",
          "[checkpoint][map][deferred]")
{
    stdlib::register_standard_operators();

    SECTION("TSD signature mismatch when checkpoint_signature changes")
    {
        std::optional<ComponentCheckpoint> completed;
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-dict-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            CHECK_OUTPUT((eval_node_with_options<DictRecoveryComponent<true, false>>(
                             map_run_window(0, 1),
                             values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})),
                             values<Int>(0))),
                         values<Int>(101));
        }
        REQUIRE(completed);
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-dict-map",
                .load = [&] { return completed; },
                .commit = [](const auto &) {}});
            CHECK_THROWS_WITH((eval_node_with_options<DictRecoveryComponent<true, true>>(
                                  map_run_window(1, 2), values<Value>(none), values<Int>(0))),
                              Catch::Matchers::ContainsSubstring("incompatible component"));
        }
    }

    SECTION("Dynamic TSL signature mismatch when checkpoint_signature changes")
    {
        std::optional<ComponentCheckpoint> completed;
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-list-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            CHECK_OUTPUT((eval_node_with_options<ListRecoveryComponent<true, false>>(
                             map_run_window(0, 1),
                             values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1)),
                             values<Int>(0))),
                         values<Int>(101));
        }
        REQUIRE(completed);
        {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-list-map",
                .load = [&] { return completed; },
                .commit = [](const auto &) {}});
            CHECK_THROWS_WITH((eval_node_with_options<ListRecoveryComponent<true, true>>(
                                  map_run_window(1, 2), values<Value>(none), values<Int>(0))),
                              Catch::Matchers::ContainsSubstring("incompatible component"));
        }
    }

    SECTION("TSD malformed custom checkpoint payloads are rejected")
    {
        const auto capture = []<bool Deferred> {
            GlobalContext context;
            std::optional<ComponentCheckpoint> completed;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-dict-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            CHECK_OUTPUT(eval_node_with_options<DictRecoveryComponent<Deferred>>(
                             map_run_window(0, 1),
                             values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})),
                             values<Int>(0)),
                         values<Int>(101));
            REQUIRE(completed);
            return completed;
        };
        const auto mutate_map = [](ComponentCheckpoint &cp, auto &&fn) {
            for (auto &node : cp.graph.nodes)
            {
                if (!node.custom.children.empty()) { fn(node.custom); return; }
            }
            FAIL("map checkpoint node not found");
        };
        const auto restore_expect_error = []<bool Deferred>(const std::optional<ComponentCheckpoint> &cp,
                                                            std::string_view expected) {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-dict-map",
                .load = [&] { return cp; },
                .commit = [](const auto &) {}});
            CHECK_THROWS_WITH(eval_node_with_options<DictRecoveryComponent<Deferred>>(
                                  map_run_window(1, 2), values<Value>(none), values<Int>(0)),
                              Catch::Matchers::ContainsSubstring(std::string{expected}));
        };

        auto deferred_cp = capture.operator()<true>();
        auto bad_non_list = deferred_cp;
        mutate_map(*bad_non_list, [](NodeCheckpointState &state) { state.payload = Value{Int{1}}; });
        restore_expect_error.operator()<true>(bad_non_list, "deferred checkpoint payload");

        auto precompiled_cp = capture.operator()<false>();
        auto deferred_given_precompiled = deferred_cp;
        Value precompiled_payload;
        mutate_map(*precompiled_cp, [&](NodeCheckpointState &state) { precompiled_payload = Value{state.payload.view()}; });
        mutate_map(*deferred_given_precompiled,
                   [&](NodeCheckpointState &state) { state.payload = Value{precompiled_payload.view()}; });
        restore_expect_error.operator()<true>(deferred_given_precompiled, "composition-state count");

        Value deferred_payload;
        mutate_map(*deferred_cp, [&](NodeCheckpointState &state) { deferred_payload = Value{state.payload.view()}; });
        auto precompiled_given_deferred = precompiled_cp;
        mutate_map(*precompiled_given_deferred,
                   [&](NodeCheckpointState &state) { state.payload = Value{deferred_payload.view()}; });
        restore_expect_error.operator()<false>(precompiled_given_deferred, "membership metadata differs");
    }

    SECTION("Dynamic TSL malformed custom checkpoint payloads are rejected")
    {
        const auto capture = []<bool Deferred> {
            GlobalContext context;
            std::optional<ComponentCheckpoint> completed;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-list-map",
                .load = [&] { return completed; },
                .commit = [&](const auto &image) { completed = image; }});
            CHECK_OUTPUT(eval_node_with_options<ListRecoveryComponent<Deferred>>(
                             map_run_window(0, 1),
                             values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1)),
                             values<Int>(0)),
                         values<Int>(101));
            REQUIRE(completed);
            return completed;
        };
        const auto mutate_map = [](ComponentCheckpoint &cp, auto &&fn) {
            for (auto &node : cp.graph.nodes)
            {
                if (!node.custom.children.empty()) { fn(node.custom); return; }
            }
            FAIL("dynamic list map checkpoint node not found");
        };
        const auto restore_expect_error = []<bool Deferred>(const std::optional<ComponentCheckpoint> &cp,
                                                            std::string_view expected) {
            GlobalContext context;
            configure_component_recovery(context.state().view(), {
                .component_id = "deferred-list-map",
                .load = [&] { return cp; },
                .commit = [](const auto &) {}});
            CHECK_THROWS_WITH(eval_node_with_options<ListRecoveryComponent<Deferred>>(
                                  map_run_window(1, 2), values<Value>(none), values<Int>(0)),
                              Catch::Matchers::ContainsSubstring(std::string{expected}));
        };

        auto deferred_cp = capture.operator()<true>();
        auto bad_scalar = deferred_cp;
        mutate_map(*bad_scalar, [](NodeCheckpointState &state) { state.payload = Value{Int{1}}; });
        restore_expect_error.operator()<true>(bad_scalar, "deferred checkpoint payload");

        auto precompiled_cp = capture.operator()<false>();
        Value deferred_payload;
        mutate_map(*deferred_cp, [&](NodeCheckpointState &state) { deferred_payload = Value{state.payload.view()}; });
        auto precompiled_given_deferred = precompiled_cp;
        mutate_map(*precompiled_given_deferred,
                   [&](NodeCheckpointState &state) { state.payload = Value{deferred_payload.view()}; });
        restore_expect_error.operator()<false>(precompiled_given_deferred, "invalid membership state");
    }
}

TEST_CASE("direct deferred map_node and tsl_map_node validate callback child bindings on activation and restore",
          "[map][tsl][deferred][checkpoint]")
{
    stdlib::register_standard_operators();

    enum class BadChildShape
    {
        Valid,
        EmptyInputSourcePath,
        OutOfRangeInputOrdinal,
        OutOfRangeInputTargetNode,
        MissingOutputBinding,
        OutOfRangeOutputSourceNode,
        IncompatibleOutputSchema,
    };

    struct WrongOutputChild
    {
        static Port<TS<Str>> compose(Wiring &w, Port<TS<Int>>)
        {
            return wire<stdlib::const_, TS<Str>>(w, Str{"bad"});
        }
    };

    struct DirectSinkNode
    {
        static void eval(In<"x", TS<Int>>) {}
    };

    struct DirectSinkChild
    {
        static void compose(Wiring &w, Port<TS<Int>> x) { wire<DirectSinkNode>(w, x); }
    };

    const auto make_direct_child = [](GlobalStateView state, BadChildShape shape,
                                      std::string_view component = {}) -> SingleNestedGraphNodeSpec {
        Wiring live = Wiring::live_subgraph(state);
        if (!component.empty()) { static_cast<void>(live.checkpoint_component(std::string{component})); }
        CompiledSubGraph compiled = [&] {
            if (shape == BadChildShape::MissingOutputBinding) { return compile_subgraph<DirectSinkChild>(live); }
            if (shape == BadChildShape::IncompatibleOutputSchema) { return compile_subgraph<WrongOutputChild>(live); }
            return compile_subgraph<AddExtraGraph<10>>(live);
        }();
        SingleNestedGraphNodeSpec result;
        result.graph_builder = std::move(compiled.graph_builder);
        result.input_bindings = std::move(compiled.input_bindings);
        result.output_binding = std::move(compiled.output_binding);
        if (result.output_binding.has_value() && shape != BadChildShape::IncompatibleOutputSchema)
        {
            result.graph_builder.node_at(result.output_binding->source.node)
                .output_endpoint(forwarding_output_endpoint_schema(ts_type<TS<Int>>()));
        }
        switch (shape)
        {
            case BadChildShape::Valid:
            case BadChildShape::MissingOutputBinding:
            case BadChildShape::IncompatibleOutputSchema:
                break;
            case BadChildShape::EmptyInputSourcePath:
                result.input_bindings.front().source_path = std::vector<std::size_t>{};
                break;
            case BadChildShape::OutOfRangeInputOrdinal:
                result.input_bindings.front().source_path = {99};
                break;
            case BadChildShape::OutOfRangeInputTargetNode:
                result.input_bindings.front().target.node = result.graph_builder.node_count() + 1;
                break;
            case BadChildShape::OutOfRangeOutputSourceNode:
                result.output_binding->source.node = result.graph_builder.node_count() + 1;
                break;
        }
        return result;
    };

    struct DirectMapSite {};
    struct DirectTslMapSite {};

    const auto wire_direct_map = [&](Wiring &w, Port<IntDict> dict, BadChildShape shape,
                                     std::string checkpoint_sig = {}) -> Port<IntDict> {
        auto &registry = TypeRegistry::instance();
        const auto *dict_schema = ts_type<IntDict>();
        const auto *keys_schema = ts_type<TSS<Str>>();
        const auto *input_schema = registry.un_named_tsb({{"x", dict_schema}, {"__keys__", keys_schema}});
        WiringPortRef keys_ref = subgraph_wiring_detail::tsd_key_set_ref(dict.erased());
        std::vector<WiringPortRef> inputs{dict.erased(), std::move(keys_ref)};

        NodeTypeMetaData meta;
        meta.display_name = "direct_deferred_map";
        meta.input_schema = input_schema;
        meta.output_schema = dict_schema;

        MapNodeSpec spec;
        spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
        spec.multiplexed_inputs = {0};
        spec.keys_input_index = 1;
        spec.deferred = true;
        spec.deferred_input_schemas = {ts_type<TS<Int>>()};
        spec.deferred_output_schema = ts_type<TS<Int>>();
        spec.checkpoint_signature = std::move(checkpoint_sig);
        const std::string component{w.checkpoint_component()};
        spec.compose = [&, shape, component](GlobalStateView state) {
            return make_direct_child(state, shape, component);
        };

        NodeBuilder builder = map_node(std::move(meta), std::move(spec));
        builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
            input_schema, std::span<const WiringPortRef>{inputs}));
        Value scalars = builder.scalars();
        return Port<IntDict>{
            w, w.add_unique_node(typeid(DirectMapSite), std::move(builder),
                                 std::span<const WiringPortRef>{inputs}, std::move(scalars))};
    };

    const auto wire_direct_tsl_map = [&](Wiring &w, Port<IntList> list, BadChildShape shape,
                                         std::string checkpoint_sig = {}) -> Port<IntList> {
        auto &registry = TypeRegistry::instance();
        const auto *list_schema = ts_type<IntList>();
        const auto *input_schema = registry.un_named_tsb({{"x", list_schema}});
        std::vector<WiringPortRef> inputs{list.erased()};

        NodeTypeMetaData meta;
        meta.display_name = "direct_deferred_tsl_map";
        meta.input_schema = input_schema;
        meta.output_schema = list_schema;

        TslMapNodeSpec spec;
        spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
        spec.multiplexed_inputs = {0};
        spec.deferred = true;
        spec.deferred_input_schemas = {ts_type<TS<Int>>()};
        spec.deferred_output_schema = ts_type<TS<Int>>();
        spec.checkpoint_signature = std::move(checkpoint_sig);
        const std::string component{w.checkpoint_component()};
        spec.compose = [&, shape, component](GlobalStateView state) {
            return make_direct_child(state, shape, component);
        };

        NodeBuilder builder = tsl_map_node(std::move(meta), std::move(spec));
        builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
            input_schema, std::span<const WiringPortRef>{inputs}));
        Value scalars = builder.scalars();
        return Port<IntList>{
            w, w.add_unique_node(typeid(DirectTslMapSite), std::move(builder),
                                 std::span<const WiringPortRef>{inputs}, std::move(scalars))};
    };

    SECTION("direct map_node activation rejects invalid callback bindings")
    {
        for (const auto shape : {BadChildShape::EmptyInputSourcePath, BadChildShape::OutOfRangeInputOrdinal,
                                 BadChildShape::OutOfRangeInputTargetNode, BadChildShape::MissingOutputBinding,
                                 BadChildShape::OutOfRangeOutputSourceNode, BadChildShape::IncompatibleOutputSchema})
        {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntDict>(w, Str{"in"});
            auto out = wire_direct_map(w, in, shape);
            wire<stdlib::null_sink>(w, out);
            GraphBuilder builder = std::move(w).finish();
            set_replay_values(builder.global_state(), "in",
                              values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}})));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            CHECK_THROWS_WITH(executor.view().run(), Catch::Matchers::ContainsSubstring("map_node child "));
        }
    }

    SECTION("direct tsl_map_node activation rejects invalid callback bindings")
    {
        for (const auto shape : {BadChildShape::EmptyInputSourcePath, BadChildShape::OutOfRangeInputOrdinal,
                                 BadChildShape::OutOfRangeInputTargetNode, BadChildShape::MissingOutputBinding,
                                 BadChildShape::OutOfRangeOutputSourceNode, BadChildShape::IncompatibleOutputSchema})
        {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntList>(w, Str{"in"});
            auto out = wire_direct_tsl_map(w, in, shape);
            wire<stdlib::null_sink>(w, out);
            GraphBuilder builder = std::move(w).finish();
            set_replay_values(builder.global_state(), "in",
                              values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1)));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            CHECK_THROWS_WITH(executor.view().run(), Catch::Matchers::ContainsSubstring("tsl_map_node child "));
        }
    }

    SECTION("direct map_node and tsl_map_node restore reject invalid callback bindings")
    {
        // Direct map_node restore rejection
        {
            static BadChildShape current_map_shape = BadChildShape::Valid;
            static const std::function<Port<IntDict>(Wiring &, Port<IntDict>, BadChildShape, std::string)>
                *wire_map_ptr = nullptr;
            const std::function<Port<IntDict>(Wiring &, Port<IntDict>, BadChildShape, std::string)> wire_map_fn =
                wire_direct_map;
            wire_map_ptr = &wire_map_fn;

            struct DirectMapBody
            {
                static Port<IntDict> compose(Wiring &w, Port<IntDict> dict)
                {
                    return (*wire_map_ptr)(w, dict, current_map_shape, "direct-map-v1");
                }
            };
            struct DirectMapComponent
            {
                static Port<IntDict> compose(Wiring &w, Port<IntDict> dict)
                {
                    return stdlib::component<DirectMapBody>(w, "direct-map-restore", dict);
                }
            };

            std::optional<ComponentCheckpoint> completed;
            {
                GlobalContext context;
                configure_component_recovery(context.state().view(), {
                    .component_id = "direct-map-restore",
                    .load = [&] { return completed; },
                    .commit = [&](const auto &image) { completed = image; }});
                current_map_shape = BadChildShape::Valid;
                CHECK_OUTPUT(eval_node_with_options<DirectMapComponent>(
                                 map_run_window(0, 1),
                                 values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{1}}}))),
                             values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{11}}})));
            }
            REQUIRE(completed);
            for (const auto shape : {BadChildShape::EmptyInputSourcePath, BadChildShape::MissingOutputBinding,
                                     BadChildShape::OutOfRangeInputTargetNode, BadChildShape::IncompatibleOutputSchema})
            {
                GlobalContext context;
                configure_component_recovery(context.state().view(), {
                    .component_id = "direct-map-restore",
                    .load = [&] { return completed; },
                    .commit = [](const auto &) {}});
                current_map_shape = shape;
                CHECK_THROWS_WITH(
                    eval_node_with_options<DirectMapComponent>(map_run_window(1, 2), values<Value>(none)),
                    Catch::Matchers::ContainsSubstring("map_node child "));
            }
        }

        // Direct tsl_map_node restore rejection
        {
            static BadChildShape current_tsl_shape = BadChildShape::Valid;
            static const std::function<Port<IntList>(Wiring &, Port<IntList>, BadChildShape, std::string)>
                *wire_tsl_ptr = nullptr;
            const std::function<Port<IntList>(Wiring &, Port<IntList>, BadChildShape, std::string)> wire_tsl_fn =
                wire_direct_tsl_map;
            wire_tsl_ptr = &wire_tsl_fn;

            struct DirectTslBody
            {
                static Port<IntList> compose(Wiring &w, Port<IntList> list)
                {
                    return (*wire_tsl_ptr)(w, list, current_tsl_shape, "direct-tsl-map-v1");
                }
            };
            struct DirectTslComponent
            {
                static Port<IntList> compose(Wiring &w, Port<IntList> list)
                {
                    return stdlib::component<DirectTslBody>(w, "direct-tsl-map-restore", list);
                }
            };

            std::optional<ComponentCheckpoint> completed;
            {
                GlobalContext context;
                configure_component_recovery(context.state().view(), {
                    .component_id = "direct-tsl-map-restore",
                    .load = [&] { return completed; },
                    .commit = [&](const auto &image) { completed = image; }});
                current_tsl_shape = BadChildShape::Valid;
                CHECK_OUTPUT(eval_node_with_options<DirectTslComponent>(
                                 map_run_window(0, 1),
                                 values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{1}}}, {}, 1))),
                             values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{11}}}, {}, 1)));
            }
            REQUIRE(completed);
            for (const auto shape : {BadChildShape::EmptyInputSourcePath, BadChildShape::MissingOutputBinding,
                                     BadChildShape::OutOfRangeInputTargetNode, BadChildShape::IncompatibleOutputSchema})
            {
                GlobalContext context;
                configure_component_recovery(context.state().view(), {
                    .component_id = "direct-tsl-map-restore",
                    .load = [&] { return completed; },
                    .commit = [](const auto &) {}});
                current_tsl_shape = shape;
                CHECK_THROWS_WITH(
                    eval_node_with_options<DirectTslComponent>(map_run_window(1, 2), values<Value>(none)),
                    Catch::Matchers::ContainsSubstring("tsl_map_node child "));
            }
        }
    }

    SECTION("direct deferred map_node and tsl_map_node require stable checkpoint_signature for capture while preserving non-checkpoint use")
    {
        // Non-checkpoint use with empty checkpoint_signature works for map_node and tsl_map_node.
        {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntDict>(w, Str{"in"});
            auto out = wire_direct_map(w, in, BadChildShape::Valid, "");
            wire<stdlib::dense_record_impl>(w, out, Str{"out"});
            GraphBuilder builder = std::move(w).finish();
            set_replay_values(builder.global_state(), "in",
                              values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{5}}})));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            executor.view().run();
            const auto recorded =
                get_recorded_deltas(executor.view().graph().global_state(), "out", DenseBufferLayout::Typed);
            REQUIRE(recorded.size() == 1);
            REQUIRE(recorded[0].has_value());
            CHECK(recorded[0]->equals(dict_delta<Str, TS<Int>>({{"a"s, Int{15}}})));
        }
        {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntList>(w, Str{"in"});
            auto out = wire_direct_tsl_map(w, in, BadChildShape::Valid, "");
            wire<stdlib::dense_record_impl>(w, out, Str{"out"});
            GraphBuilder builder = std::move(w).finish();
            set_replay_values(builder.global_state(), "in",
                              values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{5}}}, {}, 1)));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            executor.view().run();
            const auto recorded =
                get_recorded_deltas(executor.view().graph().global_state(), "out", DenseBufferLayout::Typed);
            REQUIRE(recorded.size() == 1);
            REQUIRE(recorded[0].has_value());
            CHECK(recorded[0]->equals(dynamic_list_delta<TS<Int>>({{0, Int{15}}}, {}, 1)));
        }

        // Checkpoint wiring rejects empty checkpoint_signature even with no active child.
        {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntDict>(w, Str{"in"});
            static_cast<void>(w.checkpoint_component("unsigned-direct-map"));
            CHECK_THROWS_WITH(wire_direct_map(w, in, BadChildShape::Valid, ""),
                              Catch::Matchers::ContainsSubstring("checkpoint_signature"));
        }
        {
            Wiring w;
            auto in = wire<stdlib::replay_impl, IntList>(w, Str{"in"});
            static_cast<void>(w.checkpoint_component("unsigned-direct-tsl-map"));
            CHECK_THROWS_WITH(wire_direct_tsl_map(w, in, BadChildShape::Valid, ""),
                              Catch::Matchers::ContainsSubstring("checkpoint_signature"));
        }

        // Direct GraphCheckpointCoordinator capture with no active child also rejects empty checkpoint_signature.
        {
            auto &registry = TypeRegistry::instance();
            const auto *dict_schema = ts_type<IntDict>();
            const auto *keys_schema = ts_type<TSS<Str>>();
            NodeTypeMetaData meta;
            meta.display_name = "unsigned_direct_map";
            meta.input_schema = registry.un_named_tsb({{"x", dict_schema}, {"__keys__", keys_schema}});
            meta.output_schema = dict_schema;
            MapNodeSpec spec;
            spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
            spec.multiplexed_inputs = {0};
            spec.keys_input_index = 1;
            spec.deferred = true;
            spec.deferred_output_schema = ts_type<TS<Int>>();
            spec.compose = [&](GlobalStateView state) { return make_direct_child(state, BadChildShape::Valid); };
            NodeBuilder node = map_node(std::move(meta), std::move(spec));
            node.checkpoint_identity({.component = "direct", .id = "map0", .signature = "manual"});
            GraphBuilder graph_builder;
            graph_builder.add_node(std::move(node));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(graph_builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            auto graph = executor.view().graph();
            graph.start(MIN_ST);
            GraphCheckpointCoordinator coordinator{GraphCheckpointSelection::whole_graph()};
            CHECK_THROWS_WITH(coordinator.capture(graph),
                              Catch::Matchers::ContainsSubstring("checkpoint_signature"));
            graph.stop(MIN_ST);
        }
        {
            auto &registry = TypeRegistry::instance();
            const auto *list_schema = ts_type<IntList>();
            NodeTypeMetaData meta;
            meta.display_name = "unsigned_direct_tsl_map";
            meta.input_schema = registry.un_named_tsb({{"x", list_schema}});
            meta.output_schema = list_schema;
            TslMapNodeSpec spec;
            spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
            spec.multiplexed_inputs = {0};
            spec.deferred = true;
            spec.deferred_output_schema = ts_type<TS<Int>>();
            spec.compose = [&](GlobalStateView state) { return make_direct_child(state, BadChildShape::Valid); };
            NodeBuilder node = tsl_map_node(std::move(meta), std::move(spec));
            node.checkpoint_identity({.component = "direct", .id = "tsl0", .signature = "manual"});
            GraphBuilder graph_builder;
            graph_builder.add_node(std::move(node));
            GraphExecutorBuilder exec_builder;
            exec_builder.graph_builder(std::move(graph_builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
            auto executor = exec_builder.make_executor();
            auto graph = executor.view().graph();
            graph.start(MIN_ST);
            GraphCheckpointCoordinator coordinator{GraphCheckpointSelection::whole_graph()};
            CHECK_THROWS_WITH(coordinator.capture(graph),
                              Catch::Matchers::ContainsSubstring("checkpoint_signature"));
            graph.stop(MIN_ST);
        }
    }

    SECTION("direct deferred map_node and tsl_map_node validate declared input boundaries against parent sources even for SIGNAL or unused child inputs")
    {
        struct SignalTickNode
        {
            static void eval(In<"x", SIGNAL>, Out<TS<Int>> out) { out.set(Int{1}); }
        };
        struct SignalChildGraph
        {
            static Port<TS<Int>> compose(Wiring &w, Port<SIGNAL> x) { return wire<SignalTickNode>(w, x); }
        };
        struct UnusedInputChildGraph
        {
            static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>)
            {
                return wire<stdlib::const_, TS<Int>>(w, Int{42});
            }
        };

        const auto make_child = [](GlobalStateView state, bool signal_child) -> SingleNestedGraphNodeSpec {
            Wiring live = Wiring::live_subgraph(state);
            CompiledSubGraph compiled =
                signal_child ? compile_subgraph<SignalChildGraph>(live)
                             : compile_subgraph<UnusedInputChildGraph>(live);
            SingleNestedGraphNodeSpec result;
            result.graph_builder = std::move(compiled.graph_builder);
            result.input_bindings = std::move(compiled.input_bindings);
            result.output_binding = std::move(compiled.output_binding);
            result.graph_builder.node_at(result.output_binding->source.node)
                .output_endpoint(forwarding_output_endpoint_schema(ts_type<TS<Int>>()));
            return result;
        };

        auto &registry = TypeRegistry::instance();
        using StrDict = TSD<Str, TS<Str>>;
        using StrList = TSL<TS<Str>>;

        // Direct map_node: mismatched parent source (TS<Str>) vs declared boundary (TS<Int>)
        // must be rejected for both permissive SIGNAL and unused child inputs, plus arity mismatch.
        for (const bool signal_child : {true, false})
        {
            NodeTypeMetaData meta;
            meta.display_name = "mismatched_direct_map";
            meta.input_schema = registry.un_named_tsb(
                {{"x", ts_type<StrDict>()}, {"__keys__", ts_type<TSS<Str>>()}});
            meta.output_schema = ts_type<IntDict>();

            MapNodeSpec spec;
            spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
            spec.multiplexed_inputs = {0};
            spec.keys_input_index = 1;
            spec.deferred = true;
            spec.deferred_input_schemas = {ts_type<TS<Int>>()};
            spec.deferred_output_schema = ts_type<TS<Int>>();
            spec.compose = [&, signal_child](GlobalStateView state) { return make_child(state, signal_child); };

            CHECK_THROWS_WITH(map_node(meta, spec),
                              Catch::Matchers::ContainsSubstring("cannot bind the supplied source schema"));

            spec.deferred_input_schemas = {ts_type<TS<Str>>(), ts_type<TS<Int>>()};
            CHECK_THROWS_WITH(map_node(meta, spec),
                              Catch::Matchers::ContainsSubstring("input boundary count"));
        }

        // Direct tsl_map_node: mismatched parent source (TS<Str>) vs declared boundary (TS<Int>)
        // must be rejected for both permissive SIGNAL and unused child inputs, plus arity mismatch.
        for (const bool signal_child : {true, false})
        {
            NodeTypeMetaData meta;
            meta.display_name = "mismatched_direct_tsl_map";
            meta.input_schema = registry.un_named_tsb({{"x", ts_type<StrList>()}});
            meta.output_schema = ts_type<IntList>();

            TslMapNodeSpec spec;
            spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
            spec.multiplexed_inputs = {0};
            spec.deferred = true;
            spec.deferred_input_schemas = {ts_type<TS<Int>>()};
            spec.deferred_output_schema = ts_type<TS<Int>>();
            spec.compose = [&, signal_child](GlobalStateView state) { return make_child(state, signal_child); };

            CHECK_THROWS_WITH(tsl_map_node(meta, spec),
                              Catch::Matchers::ContainsSubstring("cannot bind the supplied source schema"));

            spec.deferred_input_schemas = {ts_type<TS<Str>>(), ts_type<TS<Int>>()};
            CHECK_THROWS_WITH(tsl_map_node(meta, spec),
                              Catch::Matchers::ContainsSubstring("input boundary count"));
        }

        // Matching controls: TS<Int> source with TS<Int> declared boundary works for SIGNAL and unused children.
        for (const bool signal_child : {true, false})
        {
            const Int expected = signal_child ? 1 : 42;
            {
                Wiring w;
                auto in = wire<stdlib::replay_impl, IntDict>(w, Str{"in"});
                const auto *input_schema =
                    registry.un_named_tsb({{"x", ts_type<IntDict>()}, {"__keys__", ts_type<TSS<Str>>()}});
                WiringPortRef keys_ref = subgraph_wiring_detail::tsd_key_set_ref(in.erased());
                std::vector<WiringPortRef> inputs{in.erased(), std::move(keys_ref)};
                NodeTypeMetaData meta;
                meta.display_name = "matching_direct_map";
                meta.input_schema = input_schema;
                meta.output_schema = ts_type<IntDict>();
                MapNodeSpec spec;
                spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
                spec.multiplexed_inputs = {0};
                spec.keys_input_index = 1;
                spec.deferred = true;
                spec.deferred_input_schemas = {ts_type<TS<Int>>()};
                spec.deferred_output_schema = ts_type<TS<Int>>();
                spec.compose = [&, signal_child](GlobalStateView state) { return make_child(state, signal_child); };
                NodeBuilder builder = map_node(std::move(meta), std::move(spec));
                builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
                    input_schema, std::span<const WiringPortRef>{inputs}));
                Value scalars = builder.scalars();
                Port<IntDict> out{w, w.add_unique_node(typeid(DirectMapSite), std::move(builder),
                                                       std::span<const WiringPortRef>{inputs}, std::move(scalars))};
                wire<stdlib::dense_record_impl>(w, out, Str{"out"});
                GraphBuilder graph_builder = std::move(w).finish();
                set_replay_values(graph_builder.global_state(), "in",
                                  values<Value>(dict_delta<Str, TS<Int>>({{"a"s, Int{9}}})));
                GraphExecutorBuilder exec_builder;
                exec_builder.graph_builder(std::move(graph_builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
                auto executor = exec_builder.make_executor();
                executor.view().run();
                const auto recorded =
                    get_recorded_deltas(executor.view().graph().global_state(), "out", DenseBufferLayout::Typed);
                REQUIRE(recorded.size() == 1);
                REQUIRE(recorded[0].has_value());
                CHECK(recorded[0]->equals(dict_delta<Str, TS<Int>>({{"a"s, expected}})));
            }
            {
                Wiring w;
                auto in = wire<stdlib::replay_impl, IntList>(w, Str{"in"});
                const auto *input_schema = registry.un_named_tsb({{"x", ts_type<IntList>()}});
                std::vector<WiringPortRef> inputs{in.erased()};
                NodeTypeMetaData meta;
                meta.display_name = "matching_direct_tsl_map";
                meta.input_schema = input_schema;
                meta.output_schema = ts_type<IntList>();
                TslMapNodeSpec spec;
                spec.args = {MapArgSource{.kind = MapArgSourceKind::Element, .outer_index = 0}};
                spec.multiplexed_inputs = {0};
                spec.deferred = true;
                spec.deferred_input_schemas = {ts_type<TS<Int>>()};
                spec.deferred_output_schema = ts_type<TS<Int>>();
                spec.compose = [&, signal_child](GlobalStateView state) { return make_child(state, signal_child); };
                NodeBuilder builder = tsl_map_node(std::move(meta), std::move(spec));
                builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
                    input_schema, std::span<const WiringPortRef>{inputs}));
                Value scalars = builder.scalars();
                Port<IntList> out{w, w.add_unique_node(typeid(DirectTslMapSite), std::move(builder),
                                                       std::span<const WiringPortRef>{inputs}, std::move(scalars))};
                wire<stdlib::dense_record_impl>(w, out, Str{"out"});
                GraphBuilder graph_builder = std::move(w).finish();
                set_replay_values(graph_builder.global_state(), "in",
                                  values<Value>(dynamic_list_delta<TS<Int>>({{0, Int{9}}}, {}, 1)));
                GraphExecutorBuilder exec_builder;
                exec_builder.graph_builder(std::move(graph_builder)).start_time(MIN_ST).end_time(MIN_ST + MIN_TD);
                auto executor = exec_builder.make_executor();
                executor.view().run();
                const auto recorded =
                    get_recorded_deltas(executor.view().graph().global_state(), "out", DenseBufferLayout::Typed);
                REQUIRE(recorded.size() == 1);
                REQUIRE(recorded[0].has_value());
                CHECK(recorded[0]->equals(dynamic_list_delta<TS<Int>>({{0, expected}}, {}, 1)));
            }
        }
    }
}
