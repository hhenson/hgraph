// The ``mesh_`` higher-order operator (lib/std/operators/higher_order.h).
//
// mesh_ is like map_ over a TSD, but per-key instances may read each other's
// outputs (mesh_(func)[k]), create instances on demand, and evaluate in
// dependency-rank order within a cycle. See *Mesh*.
//
// With no cross-instance access, mesh_ is observably identical to map_ (same
// keyed children, same TSD<K, OUT> output).

#include <hgraph/lib/std/operators/impl/higher_order_impl.h> // mesh_ref (mesh_(func)[k])
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/wired_fn.h>

#include "nested_lifecycle_test_support.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <iostream>
#include <map>
#include <chrono>
#include <array>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace {
using namespace hgraph;
using namespace hgraph::testing;
using namespace std::string_literals;

struct AddOneG {
  static constexpr auto name = "mesh_add_one_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ts) {
    using namespace hgraph::stdlib::syntax;
    return (ts + Int{1}).as<TS<Int>>();
  }
};

struct MeshOverloadMarkerG {
  static constexpr auto name = "mesh_overload_marker_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ts) { return ts; }
};

struct MeshTimesTenG {
  static constexpr auto name = "mesh_times_ten_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ts) {
    using namespace hgraph::stdlib::syntax;
    return (ts * Int{10}).as<TS<Int>>();
  }
};

struct MeshIdentitySpecialization {
  static constexpr auto name = "mesh_identity_specialization";

  static bool requires_(const ResolutionMap &, OperatorCallContext context) {
    const WiredFn *func = context.scalar_as<WiredFn>("func");
    return func != nullptr && *func == fn<MeshOverloadMarkerG>();
  }

  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Scalar<"func", WiredFn>,
          Port<TSD<Str, TS<Int>>> values) {
    return wire<stdlib::map_>(w, fn<MeshTimesTenG>(), values)
        .as<TSD<Str, TS<Int>>>();
  }
};

// A key-consuming function (first parameter named "key", the Python rule).
struct AddKeyG {
  static constexpr auto name = "mesh_add_key_g";
  static Port<TS<Int>> compose(Wiring &, NamedPort<"key", TS<Int>> key,
                               Port<TS<Int>> ts) {
    using namespace hgraph::stdlib::syntax;
    return (key + ts).as<TS<Int>>();
  }
};

struct IdentityG {
  static constexpr auto name = "mesh_identity_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> ts) { return ts; }
};

struct KeyIdentityG {
  static constexpr auto name = "mesh_key_identity_g";
  static Port<TS<Int>> compose(Wiring &, NamedPort<"key", TS<Int>> key) {
    return key;
  }
};

struct AddPairG {
  static constexpr auto name = "mesh_add_pair_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> lhs,
                               Port<TS<Int>> rhs) {
    using namespace hgraph::stdlib::syntax;
    return (lhs + rhs).as<TS<Int>>();
  }
};

struct AddOneGenericG {
  static constexpr auto name = "mesh_add_one_generic_g";
  static Port<TS<Int>> compose(Wiring &, Port<void> value) {
    using namespace hgraph::stdlib::syntax;
    return (value.as<TS<Int>>() + Int{1}).as<TS<Int>>();
  }
};

struct MeshFirstGenericTsdG {
  static constexpr auto name = "mesh_first_generic_tsd_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> values) {
    return wire<stdlib::mesh_>(w, fn<AddOneGenericG>(), values)
        .as<TSD<Str, TS<Int>>>();
  }
};

struct AddTwoGenericsG {
  static constexpr auto name = "mesh_add_two_generics_g";
  static Port<TS<Int>> compose(Wiring &, Port<void> lhs, Port<void> rhs) {
    using namespace hgraph::stdlib::syntax;
    return (lhs.as<TS<Int>>() + rhs.as<TS<Int>>()).as<TS<Int>>();
  }
};

struct MeshSameKeyGenericsG {
  static constexpr auto name = "mesh_same_key_generics_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> lhs,
          Port<TSD<Str, TS<Int>>> rhs) {
    return wire<stdlib::mesh_>(w, fn<AddTwoGenericsG>(), lhs, rhs)
        .as<TSD<Str, TS<Int>>>();
  }
};

struct NestedGenericDictSizeG {
  static constexpr auto name = "mesh_nested_generic_dict_size_g";
  static Port<TS<Int>>
  compose(Wiring &w, Port<TS<Int>>,
          Port<TSD<Str, TsVar<"V">>> nested) {
    return wire<stdlib::len_>(w, nested).as<TS<Int>>();
  }
};

struct GenericNestedIdentityG {
  static constexpr auto name = "mesh_generic_nested_identity_g";
  static Port<TSD<Str, TsVar<"V">>>
  compose(Wiring &, Port<TSD<Str, TsVar<"V">>> value) {
    return value;
  }
};

struct GenericDictSizeG {
  static constexpr auto name = "mesh_generic_dict_size_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value,
                               Port<void> whole) {
    using namespace hgraph::stdlib::syntax;
    return (value + wire<stdlib::len_>(w, whole).as<TS<Int>>())
        .as<TS<Int>>();
  }
};

struct MeshGenericDictAfterMuxG {
  static constexpr auto name = "mesh_generic_dict_after_mux_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> mux,
          Port<TSD<Int, TS<Int>>> whole) {
    return wire<stdlib::mesh_>(w, fn<GenericDictSizeG>(), mux, whole)
        .as<TSD<Str, TS<Int>>>();
  }
};

struct GenericOffsetG {
  static constexpr auto name = "mesh_generic_offset_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> value,
                               Port<void> offset) {
    using namespace hgraph::stdlib::syntax;
    return (value + offset.as<TS<Int>>()).as<TS<Int>>();
  }
};

struct MeshGenericOffsetG {
  static constexpr auto name = "mesh_generic_offset_wrapper_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> mux, Port<TS<Int>> offset) {
    return wire<stdlib::mesh_>(w, fn<GenericOffsetG>(), mux, offset)
        .as<TSD<Str, TS<Int>>>();
  }
};

using MeshKeywordParams =
    UnNamedTSB<Field<"flag", TS<Bool>>, Field<"limit", TS<Int>>>;
using MeshKeywordParamRefs =
    UnNamedTSB<Field<"flag", REF<TS<Bool>>>,
               Field<"limit", REF<TS<Int>>>>;

struct MeshKeywordParamsChildG {
  static constexpr auto name = "mesh_keyword_params_child_g";

  static Port<TS<Int>>
  compose(Wiring &w, NamedPort<"value", TS<Int>> value,
          NamedPort<"params", MeshKeywordParams> params) {
    using namespace hgraph::stdlib::syntax;
    auto resolved = wire<stdlib::dereference>(w, params)
                        .as<MeshKeywordParamRefs>();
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

struct MeshBundledKeywordParamsG {
  static constexpr auto name = "mesh_bundled_keyword_params_g";

  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> values,
          Port<TS<Bool>> flag, Port<TS<Int>> limit,
          Port<TSS<Str>> keys) {
    auto params = stdlib::to_tsb<MeshKeywordParams>(w, flag, limit);
    return wire<stdlib::mesh_>(w, fn<MeshKeywordParamsChildG>(),
                               arg<"value">(values),
                               arg<"params">(params),
                               arg<"__keys__">(keys))
        .as<TSD<Str, TS<Int>>>();
  }
};

struct MeshPassiveBundledKeywordParamsG {
  static constexpr auto name = "mesh_passive_bundled_keyword_params_g";

  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> values,
          Port<TS<Bool>> flag, Port<TS<Int>> limit,
          Port<TSS<Str>> keys) {
    auto params = passive(stdlib::to_tsb<MeshKeywordParams>(w, flag, limit));
    return wire<stdlib::mesh_>(w, fn<MeshKeywordParamsChildG>(),
                               arg<"value">(values),
                               arg<"params">(params),
                               arg<"__keys__">(keys))
        .as<TSD<Str, TS<Int>>>();
  }
};

struct ConcreteDictSizeG {
  static constexpr auto name = "mesh_concrete_dict_size_g";
  static Port<TS<Int>> compose(Wiring &w,
                               Port<TSD<Int, TS<Int>>> whole,
                               Port<TS<Int>> value) {
    using namespace hgraph::stdlib::syntax;
    return (value + wire<stdlib::len_>(w, whole).as<TS<Int>>())
        .as<TS<Int>>();
  }
};

struct MeshConcreteDictBeforeMuxG {
  static constexpr auto name = "mesh_concrete_dict_before_mux_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Int, TS<Int>>> whole,
          Port<TSD<Str, TS<Int>>> mux) {
    return wire<stdlib::mesh_>(w, fn<ConcreteDictSizeG>(), whole, mux)
        .as<TSD<Str, TS<Int>>>();
  }
};

struct MeshMismatchedKeyTypesG {
  static constexpr auto name = "mesh_mismatched_key_types_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> lhs,
          Port<TSD<Int, TS<Int>>> rhs) {
    return wire<stdlib::mesh_>(w, fn<AddPairG>(), lhs, rhs)
        .as<TSD<Str, TS<Int>>>();
  }
};

struct ReturnRightG {
  static constexpr auto name = "mesh_return_right_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>>, Port<TS<Int>> rhs) {
    return rhs;
  }
};

struct MeshNoKeyUnionG {
  static constexpr auto name = "mesh_no_key_union_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> keys_source,
          Port<TSD<Str, TS<Int>>> values) {
    return wire<stdlib::mesh_>(w, fn<ReturnRightG>(), keys_source,
                               stdlib::no_key(values))
        .as<TSD<Str, TS<Int>>>();
  }
};

struct WholeDictSizeG {
  static constexpr auto name = "mesh_whole_dict_size_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>,
                               Port<TSD<Str, TS<Int>>> whole) {
    return wire<stdlib::len_>(w, whole).as<TS<Int>>();
  }
};

struct MeshPassThroughUnionG {
  static constexpr auto name = "mesh_pass_through_union_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> keys_source,
          Port<TSD<Str, TS<Int>>> whole) {
    return wire<stdlib::mesh_>(w, fn<WholeDictSizeG>(), keys_source,
                               stdlib::pass_through(whole))
        .as<TSD<Str, TS<Int>>>();
  }
};

struct MeshAllNoKeyG {
  static constexpr auto name = "mesh_all_no_key_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> values) {
    return wire<stdlib::mesh_>(w, fn<AddOneG>(), stdlib::no_key(values))
        .as<TSD<Str, TS<Int>>>();
  }
};

struct MeshAllNoKeyExplicitKeysG {
  static constexpr auto name = "mesh_all_no_key_explicit_keys_g";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> values,
          Port<TSS<Str>> keys) {
    return wire<stdlib::mesh_>(w, fn<AddOneG>(), stdlib::no_key(values),
                               arg<"__keys__">(keys))
        .as<TSD<Str, TS<Int>>>();
  }
};

struct CounterNode {
  static constexpr auto name = "mesh_tick_counter";
  static void eval(In<"ts", TS<Int>>, State<Int> count, Out<TS<Int>> out) {
    count.set(count.get() + 1);
    out.set(count.get());
  }
};

struct ContainsNamedMeshKeysG {
  static constexpr auto name = "mesh_contains_named_keys_g";
  static Port<TS<Bool>> compose(Wiring &w, Port<TS<Str>> probe) {
    auto keys = stdlib::mesh_keys_ref<Str>(w, "named_mesh");
    return wire<stdlib::contains_>(w, keys, probe).as<TS<Bool>>();
  }
};

struct ConstABKeys {
  static constexpr auto name = "mesh_const_ab_keys";
  static Port<TSS<Str>> compose(Wiring &w) {
    return wire<stdlib::const_, TSS<Str>>(
        w, stdlib::make_set<Str>({Str{"a"}, Str{"b"}}));
  }
};

struct ConstBCKeys {
  static constexpr auto name = "mesh_const_bc_keys";
  static Port<TSS<Str>> compose(Wiring &w) {
    return wire<stdlib::const_, TSS<Str>>(
        w, stdlib::make_set<Str>({Str{"b"}, Str{"c"}}));
  }
};

struct NeverKeysNode {
  static constexpr auto name = "mesh_never_keys";
  static void eval(Out<TSS<Str>>) {}
};

struct NoKeys {
  static constexpr auto name = "mesh_no_keys";
  static Port<TSS<Str>> compose(Wiring &w) { return wire<NeverKeysNode>(w); }
};

struct MeshInvalidKeysGraph {
  static constexpr auto name = "mesh_invalid_keys_graph";
  static Port<TSD<Str, TS<Int>>>
  compose(Wiring &w, Port<TSD<Str, TS<Int>>> source, Port<TS<Str>> select) {
    auto keys = wire<stdlib::switch_>(
                    w, select,
                    stdlib::switch_cases({{Value{Str{"ab"}}, fn<ConstABKeys>()},
                                          {Value{Str{"bc"}}, fn<ConstBCKeys>()},
                                          {Value{Str{"none"}}, fn<NoKeys>()}}))
                    .as<TSS<Str>>();
    return wire<stdlib::mesh_>(w, fn<AddOneG>(), source, arg<"__keys__">(keys))
        .as<TSD<Str, TS<Int>>>();
  }
};

struct SwitchDoubleG {
  static constexpr auto name = "mesh_switch_double_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> value) {
    using namespace hgraph::stdlib::syntax;
    return (value * Int{2}).as<TS<Int>>();
  }
};

struct SwitchNegateG {
  static constexpr auto name = "mesh_switch_negate_g";
  static Port<TS<Int>> compose(Wiring &, Port<TS<Int>> value) {
    using namespace hgraph::stdlib::syntax;
    return (value * Int{-1}).as<TS<Int>>();
  }
};

struct SwitchInMeshG {
  static constexpr auto name = "switch_in_mesh_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Str>> mode,
                               Port<TS<Int>> value) {
    return wire<stdlib::switch_>(
               w, mode,
               stdlib::switch_cases(
                   {{Value{Str{"double"}}, fn<SwitchDoubleG>()},
                    {Value{Str{"negate"}}, fn<SwitchNegateG>()}}),
               value)
        .as<TS<Int>>();
  }
};

struct InvalidSwitchInMeshG {
  static constexpr auto name = "invalid_switch_in_mesh_g";

  static Port<TS<Int>> compose(Wiring &w,
                               NamedPort<"key", TS<Str>> key,
                               Port<TS<Str>> mode) {
    auto size = wire<stdlib::len_>(w, key).as<TS<Int>>();
    return wire<stdlib::switch_>(
               w, mode,
               stdlib::switch_cases(
                   {{Value{Str{"double"}}, fn<SwitchDoubleG>()},
                    {Value{Str{"negate"}}, fn<SwitchNegateG>()}}),
               size)
        .as<TS<Int>>();
  }
};

struct ReduceInvalidSwitchMeshG {
  static constexpr auto name = "reduce_invalid_switch_mesh_g";

  static Port<TS<Int>> compose(Wiring &w, Port<TSS<Str>> keys,
                               Port<TS<Str>> mode) {
    auto meshed =
        wire<stdlib::mesh_>(w, fn<InvalidSwitchInMeshG>(), mode,
                            arg<"__keys__">(keys))
            .as<TSD<Str, TS<Int>>>();
    return wire<stdlib::reduce_>(w, fn<stdlib::add_>(), meshed, Int{0})
        .as<TS<Int>>();
  }
};

struct MeshSwitchZeroG {
  static constexpr auto name = "mesh_switch_zero_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>) {
    return wire<stdlib::const_, TS<Int>>(w, Int{10});
  }
};

struct MeshSwitchRefG {
  static constexpr auto name = "mesh_switch_ref_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>) {
    auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    return stdlib::mesh_ref<TS<Int>>(w, zero);
  }
};

struct SwitchWithMeshRefG {
  static constexpr auto name = "switch_with_mesh_ref_g";
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key) {
    return wire<stdlib::switch_>(
               w, key,
               stdlib::switch_cases({{Value{Int{0}}, fn<MeshSwitchZeroG>()}},
                                    fn<MeshSwitchRefG>()),
               key)
        .as<TS<Int>>();
  }
};

using MeshBundle = UnNamedTSB<Field<"value", TS<Int>>, Field<"other", TS<Int>>>;

struct MeshBundleFromValueG {
  static constexpr auto name = "mesh_bundle_from_value_g";
  static Port<MeshBundle> compose(Wiring &w, Port<TS<Int>> value) {
    using namespace hgraph::stdlib::syntax;
    auto bundle =
        stdlib::to_tsb<MeshBundle>(w, value, (value + Int{10}).as<TS<Int>>());
    return wire<stdlib::pass_through_node>(w, bundle).as<MeshBundle>();
  }
};

struct MeshBundleZeroG {
  static constexpr auto name = "mesh_bundle_zero_g";
  static Port<MeshBundle> compose(Wiring &w, Port<TS<Int>>) {
    auto value = stdlib::to_tsb<MeshBundle>(
        w, wire<stdlib::const_, TS<Int>>(w, Int{10}),
        wire<stdlib::const_, TS<Int>>(w, Int{20}));
    return wire<stdlib::pass_through_node>(w, value).as<MeshBundle>();
  }
};

struct MeshBundleRefG {
  static constexpr auto name = "mesh_bundle_ref_g";
  static Port<MeshBundle> compose(Wiring &w, Port<TS<Int>>) {
    auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    auto peer = stdlib::mesh_ref<MeshBundle>(w, zero);
    auto value = wire<stdlib::getitem_>(w, peer, Str{"value"}).as<TS<Int>>();
    auto other = wire<stdlib::getitem_>(w, peer, Str{"other"}).as<TS<Int>>();
    auto result = stdlib::to_tsb<MeshBundle>(w, value, other);
    return wire<stdlib::pass_through_node>(w, result).as<MeshBundle>();
  }
};

struct SwitchWithMeshBundleRefG {
  static constexpr auto name = "switch_with_mesh_bundle_ref_g";
  static Port<MeshBundle> compose(Wiring &w, NamedPort<"key", TS<Int>> key) {
    return wire<stdlib::switch_, MeshBundle>(
               w, key,
               stdlib::switch_cases({{Value{Int{0}}, fn<MeshBundleZeroG>()}},
                                    fn<MeshBundleRefG>()),
               key)
        .as<MeshBundle>();
  }
};

// A mesh whose instance graph contains a map_: each instance maps
// mesh_(F)[peer] over its per-key ``group`` (a TSD of peer keys) and sums the
// resolved siblings. The map child pauses on mesh_ref, so the MAP must
// propagate the pause (its per-child cursor) up to the mesh, which resolves the
// sibling and resumes. result = base + sum(siblings); an empty group sums to
// default 0.
struct MapInMeshG {
  static constexpr auto name = "mesh_map_in_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> peer) {
    return stdlib::mesh_ref<TS<Int>>(w, peer);
  }
};
struct MapInMeshF {
  static constexpr auto name = "mesh_map_in_f";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> base,
                               Port<TSD<Str, TS<Int>>> group) {
    using namespace hgraph::stdlib::syntax;
    Port<TSD<Str, TS<Int>>> mapped =
        wire<stdlib::map_>(w, fn<MapInMeshG>(), group).as<TSD<Str, TS<Int>>>();
    Port<TS<Int>> total = wire<stdlib::sum_>(w, mapped).as<TS<Int>>();
    Port<TS<Int>> zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    Port<TS<Int>> base_total =
        wire<stdlib::default_>(w, total, zero).as<TS<Int>>();
    return (base + base_total).as<TS<Int>>();
  }
};

struct WallClockProbe {
  static inline std::vector<std::chrono::steady_clock::time_point> ticks{};
};

// Passes its input on, and records when it starts and when it is done.
template <typename Schema> struct ProbedPassThrough {
  static constexpr auto name = "mesh_probed_pass_through";
  static void eval(In<"value", Schema> value, Out<Schema> out) {
    WallClockProbe::ticks.push_back(std::chrono::steady_clock::now());
    apply_delta(out.base(), value.delta_value());
    WallClockProbe::ticks.push_back(std::chrono::steady_clock::now());
  }
};

struct KeyedMapInMeshG {
  static constexpr auto name = "mesh_keyed_map_in_g";
  static Port<TSD<Int, TS<Int>>>
  compose(Wiring &w, Port<TSD<Int, TS<Int>>> base,
          Port<TSD<Int, TSD<Str, TS<Int>>>> group, Port<TSS<Int>> keys) {
    auto probed = wire<ProbedPassThrough<TSD<Int, TSD<Str, TS<Int>>>>>(w, group);
    auto result = wire<stdlib::mesh_>(w, fn<MapInMeshF>(), base, probed,
                                      arg<"__keys__">(keys))
                      .as<TSD<Int, TS<Int>>>();
    return wire<ProbedPassThrough<TSD<Int, TS<Int>>>>(w, result);
  }
};

// A cross-instance chain: instance ``key`` depends on instance ``link`` (the
// per-key value of the multiplexed ``link`` TSD) and returns ``key +
// result(link)``. Keys with no link entry have an invalid ``link`` element, so
// mesh_(func)[link] stays invalid and default(.., 0) supplies the base.
// Exercises on-demand creation (the base key is created from inside another
// instance), dependency ranking, and same-cycle pause/resume.
struct ChainFn {
  static constexpr auto name = "mesh_chain_fn";
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key,
                               Port<TS<Int>> link) {
    using namespace hgraph::stdlib::syntax;
    Port<TS<Int>> dep = stdlib::mesh_ref<TS<Int>>(w, link);
    Port<TS<Int>> zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    Port<TS<Int>> base = wire<stdlib::default_>(w, dep, zero).as<TS<Int>>();
    return (key + base).as<TS<Int>>();
  }
};

// result = val + result(link). With a changing ``val`` this exercises
// cross-cycle re-propagation: when an instance's output ticks, its dependents
// (subscribed to self[link] via the dynamic value input) re-evaluate the same
// cycle, in rank order.
struct ExprFn {
  static constexpr auto name = "mesh_expr_fn";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val,
                               Port<TS<Int>> link) {
    using namespace hgraph::stdlib::syntax;
    Port<TS<Int>> dep = stdlib::mesh_ref<TS<Int>>(w, link);
    Port<TS<Int>> zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    Port<TS<Int>> base = wire<stdlib::default_>(w, dep, zero).as<TS<Int>>();
    return (val + base).as<TS<Int>>();
  }
};

// val + what each of two links reads.
struct TwoLinkFn {
  static constexpr auto name = "mesh_two_link_fn";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val, Port<TS<Int>> a,
                               Port<TS<Int>> b) {
    using namespace hgraph::stdlib::syntax;
    Port<TS<Int>> zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    const auto read = [&](Port<TS<Int>> link) {
      return wire<stdlib::default_>(w, stdlib::mesh_ref<TS<Int>>(w, link), zero).as<TS<Int>>();
    };
    return ((val + read(a)).as<TS<Int>>() + read(b)).as<TS<Int>>();
  }
};

// ``TwoLinkFn`` that leaves out a link which is not valid.
struct AddValidPeers {
  static constexpr auto name = "mesh_add_valid_peers";
  static void eval(In<"value", TS<Int>> value, In<"a", TS<Int>, InputValidity::Unchecked> a,
                   In<"b", TS<Int>, InputValidity::Unchecked> b, Out<TS<Int>> out) {
    out.set(value.value() + (a.valid() ? a.value() : 0) + (b.valid() ? b.value() : 0));
  }
};
struct TwoOptionalLinkFn {
  static constexpr auto name = "mesh_two_optional_link_fn";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val, Port<TS<Int>> a,
                               Port<TS<Int>> b) {
    return wire<AddValidPeers>(w, val, stdlib::mesh_ref<TS<Int>>(w, a),
                               stdlib::mesh_ref<TS<Int>>(w, b));
  }
};

// Either of them over explicit keys, so what the links name can be on demand.
template <typename Fn> struct KeyedTwoLinkG {
  static constexpr auto name = "mesh_keyed_two_link_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> val,
                                         Port<TSD<Int, TS<Int>>> a,
                                         Port<TSD<Int, TS<Int>>> b,
                                         Port<TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<Fn>(), val, a, b,
                               arg<"__keys__">(keys))
        .template as<TSD<Int, TS<Int>>>();
  }
};

// ``ExprFn`` whose output does not tick when the result is unchanged.
struct DedupExprFn {
  static constexpr auto name = "mesh_dedup_expr_fn";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val,
                               Port<TS<Int>> link) {
    return wire<stdlib::dedup>(w, ExprFn::compose(w, val, link)).as<TS<Int>>();
  }
};

// ``ExprFn`` over explicit keys, so ``val`` can hold a value for an instance
// that only exists on demand.
struct KeyedExprG {
  static constexpr auto name = "mesh_keyed_expr_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> val,
                                         Port<TSD<Int, TS<Int>>> link,
                                         Port<TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<ExprFn>(), val, link,
                               arg<"__keys__">(keys))
        .as<TSD<Int, TS<Int>>>();
  }
};

// ``ExprFn`` accumulated by its terminal node, which reads its own output.
struct RunningSumExprFn {
  static constexpr auto name = "mesh_running_sum_expr_fn";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val,
                               Port<TS<Int>> link) {
    return wire<stdlib::sum_>(w, ExprFn::compose(w, val, link)).as<TS<Int>>();
  }
};

// ``ExprFn`` that publishes nothing while its result is negative.
struct PositiveExprFn {
  static constexpr auto name = "mesh_positive_expr_fn";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> val,
                               Port<TS<Int>> link) {
    using namespace hgraph::stdlib::syntax;
    auto result = ExprFn::compose(w, val, link);
    auto positive = (result > Int{0}).as<TS<Bool>>();
    return wire<stdlib::filter_>(w, positive, result).as<TS<Int>>();
  }
};

template <typename Child> struct KeyedG {
  static constexpr auto name = "mesh_keyed_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> val,
                                         Port<TSD<Int, TS<Int>>> link,
                                         Port<TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<Child>(), val, link, arg<"__keys__">(keys))
        .template as<TSD<Int, TS<Int>>>();
  }
};

// Instance 0 counts the keys of the mesh; every other one adds up two peers.
struct KeyCountG {
  static constexpr auto name = "mesh_key_count_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>, Port<TS<Int>>) {
    return wire<stdlib::len_>(w, stdlib::mesh_keys_ref<Int>(w)).as<TS<Int>>();
  }
};
struct AddTwoPeersG {
  static constexpr auto name = "mesh_add_two_peers_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> link1,
                               Port<TS<Int>> link2) {
    using namespace hgraph::stdlib::syntax;
    auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    auto first = wire<stdlib::default_>(w, stdlib::mesh_ref<TS<Int>>(w, link1), zero)
                     .as<TS<Int>>();
    auto second = wire<stdlib::default_>(w, stdlib::mesh_ref<TS<Int>>(w, link2), zero)
                      .as<TS<Int>>();
    return (first + second).as<TS<Int>>();
  }
};
struct KeyCountOrPeersFn {
  static constexpr auto name = "mesh_key_count_or_peers_fn";
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key,
                               Port<TS<Int>> link1, Port<TS<Int>> link2) {
    return wire<stdlib::switch_>(
               w, key,
               stdlib::switch_cases({{Value{Int{0}}, fn<KeyCountG>()}},
                                    fn<AddTwoPeersG>()),
               link1, link2)
        .as<TS<Int>>();
  }
};
struct KeyCountOrPeersG {
  static constexpr auto name = "mesh_key_count_or_peers_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w,
                                         Port<TSD<Int, TS<Int>>> link1,
                                         Port<TSD<Int, TS<Int>>> link2,
                                         Port<TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<KeyCountOrPeersFn>(), link1, link2,
                               arg<"__keys__">(keys))
        .as<TSD<Int, TS<Int>>>();
  }
};

// Each instance publishes a dictionary: its own ``group``, and the number of
// entries in the instance it links to.
struct GroupSizeFn {
  static constexpr auto name = "mesh_group_size_fn";
  static Port<TSD<Str, TS<Int>>> compose(Wiring &w,
                                         Port<TSD<Str, TS<Int>>> group,
                                         Port<TS<Int>> link) {
    auto peer = stdlib::mesh_ref<TSD<Str, TS<Int>>>(w, link);
    auto size = wire<stdlib::default_>(w, wire<stdlib::len_>(w, peer),
                                       wire<stdlib::const_, TS<Int>>(w, Int{0}))
                    .as<TS<Int>>();
    return wire<stdlib::map_>(w, fn<stdlib::add_>(), group,
                              size)
        .as<TSD<Str, TS<Int>>>();
  }
};

struct KeyedGroupSizeG {
  static constexpr auto name = "mesh_keyed_group_size_g";
  static Port<TSD<Int, TSD<Str, TS<Int>>>>
  compose(Wiring &w, Port<TSD<Int, TSD<Str, TS<Int>>>> group,
          Port<TSD<Int, TS<Int>>> link, Port<TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<GroupSizeFn>(), group, link,
                               arg<"__keys__">(keys))
        .as<TSD<Int, TSD<Str, TS<Int>>>>();
  }
};

// Writes the set named by ``cmd``: nothing when negative, one more member below
// 100, the whole of {base, base + 1} from 200, and from 300 the member ``base``
// written, removed again and followed by ``base + 1``.
struct WriteMeshSet {
  static constexpr auto name = "mesh_write_set";
  static void eval(In<"cmd", TS<Int>> cmd, Out<TSS<Int>> out) {
    const Int value = cmd.value();
    if (value < 0) { return; }
    if (value < 100) {
      static_cast<void>(out.add(value));
      return;
    }
    if (value < 300) {
      const Int base = value - Int{200};
      SetBuilder members{TypeRegistry::instance().scalar_type<Int>()};
      members.insert(base);
      members.insert(base + Int{1});
      const Value target = members.build();
      static_cast<void>(out.base().begin_mutation(out.evaluation_time())
                            .copy_value_from(target.view()));
      return;
    }
    const Int base = value - Int{300};
    static_cast<void>(out.add(base));
    static_cast<void>(out.remove(base));
    static_cast<void>(out.add(base + Int{1}));
  }
};

// ``ExprFn`` for a set: the command is ``val`` plus the size of the linked set.
struct SetExprFn {
  static constexpr auto name = "mesh_set_expr_fn";
  static Port<TSS<Int>> compose(Wiring &w, Port<TS<Int>> val,
                                Port<TS<Int>> link) {
    using namespace hgraph::stdlib::syntax;
    auto peer = stdlib::mesh_ref<TSS<Int>>(w, link);
    auto size = wire<stdlib::default_>(w, wire<stdlib::len_>(w, peer),
                                       wire<stdlib::const_, TS<Int>>(w, Int{0}))
                    .as<TS<Int>>();
    return wire<WriteMeshSet>(w, (val + size).as<TS<Int>>());
  }
};

using MeshSets = TSD<Int, TSS<Int>>;

// Holds only what the deltas of ``live`` told it.
struct ReplayMeshSets {
  static constexpr auto name = "mesh_replay_sets";
  static void eval(In<"live", MeshSets, InputActivity::Active,
                      InputValidity::Unchecked> live,
                   Out<MeshSets> out) {
    if (live.valid() && live.modified()) {
      apply_delta(out.base(), capture_delta(live.base()).view());
    }
  }
};

template <typename Sets> [[nodiscard]] Str mesh_sets_text(const Sets &sets) {
  std::map<Int, std::vector<Int>> rows;
  if (sets.valid()) {
    for (auto &&[key, child] : sets.valid_items()) {
      auto &row = rows[key.template checked_as<Int>()];
      for (const auto &member : child.values()) {
        if constexpr (std::is_same_v<std::decay_t<decltype(member)>, Int>) {
          row.push_back(member);
        } else {
          row.push_back(member.template checked_as<Int>());
        }
      }
      std::ranges::sort(row);
    }
  }
  Str text;
  for (const auto &[key, row] : rows) {
    text += (text.empty() ? "" : " ") + std::to_string(key) + ":";
    for (const Int member : row) { text += "," + std::to_string(member); }
  }
  return text;
}

struct CompareMeshSets {
  static constexpr auto name = "mesh_compare_sets";
  static void eval(In<"live", MeshSets, InputActivity::Active,
                      InputValidity::Unchecked> live,
                   In<"copy", MeshSets, InputActivity::Active,
                      InputValidity::Unchecked> copy,
                   Out<TS<Str>> out) {
    const Str held = mesh_sets_text(live), replayed = mesh_sets_text(copy);
    out.set(held == replayed ? held : held + " != " + replayed);
  }
};

struct MeshSetReplayG {
  static constexpr auto name = "mesh_set_replay_g";
  static Port<TS<Str>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> val,
                               Port<TSD<Int, TS<Int>>> link,
                               Port<TSS<Int>> keys) {
    auto live = wire<stdlib::mesh_>(w, fn<SetExprFn>(), val, link,
                                    arg<"__keys__">(keys))
                    .as<MeshSets>();
    return wire<CompareMeshSets>(w, live, wire<ReplayMeshSets>(w, live));
  }
};

// What instance 1 of a mesh sees, by cycle (from 1): its alarms, and, as
// cycle * 100 + size, the mesh's key set each time a reader of it runs.
struct LateKeyTrace {
  static inline std::vector<Int> alarms{};
  static inline std::vector<Int> sizes{};
  static Int cycle(DateTime now) { return (now - MIN_ST) / MIN_TD + 1; }
};

struct LateKeyAlarm {
  static constexpr auto name = "mesh_late_key_alarm";
  static void eval(In<"key", TS<Int>> key, In<"link", TS<Int>> link, NodeScheduler scheduler, DateTime now) {
    if (key.value() != 1) { return; }
    if (scheduler.is_scheduled_now()) { LateKeyTrace::alarms.push_back(LateKeyTrace::cycle(now)); }
    if (link.modified()) { scheduler.schedule(MIN_TD * 3); }
  }
};

struct LateKeySize {
  static constexpr auto name = "mesh_late_key_size";
  static void eval(In<"key", TS<Int>> key, In<"keys", TSS<Int>> keys,
                   In<"after", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>, DateTime now) {
    if (key.value() != 1) { return; }
    LateKeyTrace::sizes.push_back(LateKeyTrace::cycle(now) * 100 + static_cast<Int>(keys.values().size()));
  }
};

struct LateKeyNoneG {
  static constexpr auto name = "mesh_late_key_none_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>) { return wire<stdlib::const_, TS<Int>>(w, Int{0}); }
};

struct LateKeyPeerG {
  static constexpr auto name = "mesh_late_key_peer_g";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> link) { return stdlib::mesh_ref<TS<Int>>(w, link); }
};

// The key-set reader ranks before the peer reference, or after it.
template <bool ReaderLast>
struct LateKeyFn {
  static constexpr auto name = ReaderLast ? "mesh_late_key_reader_last_fn" : "mesh_late_key_reader_first_fn";
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<TS<Int>> link) {
    using namespace hgraph::stdlib::syntax;
    auto keys = stdlib::mesh_keys_ref<Int>(w, "late_key_mesh");
    wire<LateKeyAlarm>(w, key, link);
    // The two sums put the switch at a higher rank than a reader without ``after``.
    auto to   = ((link + Int{0}).template as<TS<Int>>() + Int{0}).template as<TS<Int>>();
    auto peer = wire<stdlib::switch_, TS<Int>>(
                    w, to, stdlib::switch_cases({{Value{Int{0}}, fn<LateKeyNoneG>()}}, fn<LateKeyPeerG>()), to)
                    .template as<TS<Int>>();
    if constexpr (ReaderLast) { wire<LateKeySize>(w, key, keys, peer); }
    else { wire<LateKeySize>(w, key, keys, link); }
    return peer;
  }
};

// What the readers of the mesh's own key set see. An entry of ``log`` is named
// for its reader and instance ("early 1") and reads "cycle +added -removed".
struct MissedKeys {
  static inline std::map<std::string, std::vector<std::string>> log{};

  template <typename Keys>
  static std::string join(const Keys &keys) {
    std::vector<Int> sorted;
    for (const auto &key : keys) { sorted.push_back(key.template checked_as<Int>()); }
    std::ranges::sort(sorted);
    std::string text;
    for (const Int key : sorted) { text += (text.empty() ? "" : ",") + std::to_string(key); }
    return text;
  }
  static void add(std::string_view reader, Int instance, DateTime now, const std::string &text) {
    log[std::string{reader} + " " + std::to_string(instance)].push_back(
        std::to_string(LateKeyTrace::cycle(now)) + " " + text);
  }
};

template <int Reader>
struct MissedKeysRead {
  static constexpr auto name = "mesh_missed_keys_read";
  static constexpr std::array labels{"early", "late", "passed", "own"};
  static void eval(In<"key", TS<Int>> key, In<"keys", TSS<Int>> keys,
                   In<"after", TS<Int>, InputActivity::Passive, InputValidity::Unchecked>, DateTime now) {
    MissedKeys::add(labels[Reader], key.value(), now,
                    "+" + MissedKeys::join(keys.base().as_set().added()) + " -" +
                        MissedKeys::join(keys.base().as_set().removed()));
  }
};

// Its key ticks once for each time a child is started for it.
struct MissedKeysChildStart {
  static constexpr auto name = "mesh_missed_keys_child_start";
  static void eval(In<"key", TS<Int>> key, In<"owner", TS<Int>, InputActivity::Passive> owner, DateTime now,
                   Out<TS<Int>> out) {
    MissedKeys::add("start", owner.value(), now, std::to_string(key.value()));
    out.set(key.value());
  }
};

struct MissedKeysChildG {
  static constexpr auto name = "mesh_missed_keys_child_g";
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<TS<Int>> owner) {
    return wire<MissedKeysChildStart>(w, key, owner);
  }
};

struct MissedKeysMapped {
  static constexpr auto name = "mesh_missed_keys_mapped";
  static void eval(In<"key", TS<Int>> key, In<"mapped", TSD<Int, TS<Int>>> mapped, DateTime now) {
    const auto dict = mapped.base().as_dict();
    MissedKeys::add("mapped", key.value(), now, MissedKeys::join(dict.keys()));
  }
};

template <bool Nested>
struct MissedKeysFn {
  static constexpr auto name = Nested ? "mesh_missed_keys_nested_fn" : "mesh_missed_keys_fn";

  // Reads the key set it is given, and the one it asks the mesh for.
  struct ReaderChildG {
    static constexpr auto name = "mesh_missed_keys_reader_child_g";
    static void compose(Wiring &w, Port<TS<Int>> owner, Port<TSS<Int>> given) {
      wire<MissedKeysRead<2>>(w, owner, given, owner);
      wire<MissedKeysRead<3>>(w, owner, stdlib::mesh_keys_ref<Int>(w, "late_key_mesh"), owner);
    }
  };

  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<TS<Int>> link) {
    using namespace hgraph::stdlib::syntax;
    auto keys = stdlib::mesh_keys_ref<Int>(w, "late_key_mesh");
    wire<LateKeyAlarm>(w, key, link);
    wire<MissedKeysRead<0>>(w, key, keys, link);
    if constexpr (Nested) {
      auto only = wire<stdlib::const_, TSS<Int>>(w, stdlib::make_set<Int>({0}));
      wire<stdlib::map_sink_>(w, fn<ReaderChildG>(), key, stdlib::pass_through(keys), arg<"__keys__">(only));
    } else {
      auto mapped = wire<stdlib::map_>(w, fn<MissedKeysChildG>(), key, arg<"__keys__">(keys));
      wire<MissedKeysMapped>(w, key, mapped.template as<TSD<Int, TS<Int>>>());
    }
    auto to   = ((link + Int{0}).template as<TS<Int>>() + Int{0}).template as<TS<Int>>();
    auto peer = wire<stdlib::switch_, TS<Int>>(
                    w, to, stdlib::switch_cases({{Value{Int{0}}, fn<LateKeyNoneG>()}}, fn<LateKeyPeerG>()), to)
                    .template as<TS<Int>>();
    wire<MissedKeysRead<1>>(w, key, keys, peer);
    return peer;
  }
};

// One child per group entry. It reads the key set, then its peer in the mesh.
struct MissedKeysGroupFn {
  static constexpr auto name = "mesh_missed_keys_group_fn";
  struct ChildG {
    static constexpr auto name = "mesh_missed_keys_group_child_g";
    static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<TS<Int>> link) {
      using namespace hgraph::stdlib::syntax;
      wire<MissedKeysRead<3>>(w, key, stdlib::mesh_keys_ref<Int>(w, "late_key_mesh"), link);
      auto to = ((link + Int{0}).template as<TS<Int>>() + Int{0}).template as<TS<Int>>();
      return wire<stdlib::switch_, TS<Int>>(
                 w, to, stdlib::switch_cases({{Value{Int{0}}, fn<LateKeyNoneG>()}}, fn<LateKeyPeerG>()), to)
          .template as<TS<Int>>();
    }
  };
  static Port<TS<Int>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> group) {
    auto mapped = wire<stdlib::map_>(w, fn<ChildG>(), group).template as<TSD<Int, TS<Int>>>();
    return wire<stdlib::len_>(w, mapped).template as<TS<Int>>();
  }
};

// The first node of the instance waits for a peer. The reader of the mesh's key
// set comes after it, and is also due when ``group`` ticks.
struct FirstNodeReader {
  static constexpr auto name = "mesh_first_node_reader";
  static void eval(In<"key", TS<Int>> key, In<"group", TSD<Int, TS<Int>>> group, In<"keys", TSS<Int>> keys,
                   DateTime now) {
    MissedKeys::add("reader", key.value(), now,
                    "+" + MissedKeys::join(keys.base().as_set().added()) + (group.modified() ? " group" : ""));
  }
};

template <bool Map>
struct FirstNodeWaitsFn {
  static constexpr auto name = Map ? "mesh_first_node_map_fn" : "mesh_first_node_switch_fn";
  struct ChildG {
    static constexpr auto name = "mesh_first_node_child_g";
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> link) {
      return wire<stdlib::switch_, TS<Int>>(
                 w, link, stdlib::switch_cases({{Value{Int{0}}, fn<LateKeyNoneG>()}}, fn<LateKeyPeerG>()), link)
          .template as<TS<Int>>();
    }
  };
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<TSD<Int, TS<Int>>> group,
                               Port<TS<Int>> link) {
    const auto read = [&] {
      wire<FirstNodeReader>(w, key, group, stdlib::mesh_keys_ref<Int>(w, "late_key_mesh"));
    };
    if constexpr (Map) {
      auto mapped = wire<stdlib::map_>(w, fn<ChildG>(), group).template as<TSD<Int, TS<Int>>>();
      read();
      return wire<stdlib::len_>(w, mapped).template as<TS<Int>>();
    } else {
      auto peer = ChildG::compose(w, link);
      read();
      return peer;
    }
  }
};

template <bool Map>
struct FirstNodeWaitsG {
  static constexpr auto name = "mesh_first_node_waits_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TSD<Int, TS<Int>>>> group,
                                         Port<TSD<Int, TS<Int>>> link) {
    return wire<stdlib::mesh_>(w, fn<FirstNodeWaitsFn<Map>>(), group, link, arg<"__name__">(Str{"late_key_mesh"}))
        .template as<TSD<Int, TS<Int>>>();
  }
};

// Graph evaluations begun and not yet ended.
struct GraphEvaluationBalance : LifecycleObserver {
  int open{0};
  void on_before_graph_evaluation(const GraphView &) override { ++open; }
  void on_after_graph_evaluation(const GraphView &) override { --open; }
};

// Only ``keys`` are requested; every other link of the chain is created on
// demand by the instance above it.
struct TopDownChainG {
  static constexpr auto name = "mesh_top_down_chain_g";
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> links,
                                         Port<TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<ChainFn>(), links, arg<"__keys__">(keys))
        .as<TSD<Int, TS<Int>>>();
  }
};

struct OncePerCyclePassThrough {
  static constexpr auto name = "mesh_once_per_cycle_pass_through";

  static void start(State<DateTime> last_evaluation) {
    last_evaluation.set(MIN_DT);
  }

  static void eval(In<"value", TS<Int>> value, DateTime evaluation_time,
                   State<DateTime> last_evaluation, Out<TS<Int>> out) {
    if (last_evaluation.get() == evaluation_time) {
      throw std::logic_error("mesh child evaluated twice in one cycle");
    }
    last_evaluation.set(evaluation_time);
    out.set(value.value());
  }
};

// A dependency can itself acquire dependencies while its dependent is already
// selected for the cycle. The dependent must wait for that complete chain to
// settle; evaluating it with the dependency's previous value would make its
// output stale for the rest of the cycle.
struct StagedDependencyFn {
  static constexpr auto name = "mesh_staged_dependency_fn";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value,
                               Port<TS<Int>> link1,
                               Port<TS<Int>> link2) {
    using namespace hgraph::stdlib::syntax;
    auto zero = wire<stdlib::const_, TS<Int>>(w, Int{0});
    auto dep1 = wire<stdlib::default_>(
                    w, stdlib::mesh_ref<TS<Int>>(w, link1), zero)
                    .as<TS<Int>>();
    auto dep2 = wire<stdlib::default_>(
                    w, stdlib::mesh_ref<TS<Int>>(w, link2), zero)
                    .as<TS<Int>>();
    auto result = (value + dep1 + dep2).as<TS<Int>>();
    return wire<OncePerCyclePassThrough>(w, result);
  }
};

struct MeshLifecycleRecorderTag {};

struct ScheduleParentOnStop {
  static constexpr auto name = "mesh_schedule_parent_on_stop";

  static void eval(In<"value", TS<Int>>) {}

  static void stop(NodeView node, DateTime evaluation_time) {
    NodeView mesh = node.graph().as_nested().parent_node();
    GraphView parent = mesh.graph();
    const std::size_t target = parent.node_count() - 1;
    if (target <= mesh.node_index()) {
      throw std::logic_error("mesh retirement test has no later parent node");
    }
    parent.schedule_node(target, evaluation_time);
  }
};

struct ScheduleParentOnStopG {
  static constexpr auto name = "mesh_schedule_parent_on_stop_g";

  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value) {
    wire<ScheduleParentOnStop>(w, value);
    return value;
  }
};

void wire_mesh_lifecycle_recorder(
    Wiring &w, const WiringPortRef &mesh_output,
    std::span<const WiringPortRef> triggers,
    std::vector<std::size_t> &active_counts,
    std::vector<std::size_t> &constructed_counts,
    std::vector<NestedLifecycleSnapshot> *lifecycle = nullptr) {
  std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
  fields.reserve(1 + triggers.size());
  fields.emplace_back("mesh", mesh_output.schema);
  for (std::size_t i = 0; i < triggers.size(); ++i) {
    fields.emplace_back("trigger" + std::to_string(i), triggers[i].schema);
  }
  const auto *input_schema = TypeRegistry::instance().un_named_tsb(fields);

  std::vector<TSEndpointSchema> endpoints;
  endpoints.reserve(fields.size());
  endpoints.push_back(TSEndpointSchema::peered(mesh_output.schema));
  for (const WiringPortRef &trigger : triggers) {
    endpoints.push_back(TSEndpointSchema::peered(trigger.schema));
  }

  NodeTypeMetaData meta;
  meta.display_name = "mesh_lifecycle_recorder";
  meta.input_schema = input_schema;
  meta.node_kind = NodeKind::Sink;
  meta.valid_inputs = std::vector<std::size_t>{};

  NodeCallbacks callbacks;
  callbacks.evaluate = [&active_counts, &constructed_counts,
                        lifecycle](const NodeView &view, DateTime) {
    auto graph = view.graph();
    for (std::size_t i = 0; i < graph.node_count(); ++i) {
      auto node = graph.node_at(i);
      if (node.is<MeshNodeView>()) {
        auto mesh = node.as<MeshNodeView>();
        active_counts.push_back(mesh.active_count());
        constructed_counts.push_back(mesh.child_graph_count());
        if (lifecycle != nullptr) {
          lifecycle->push_back(NestedLifecycleCounters::snapshot());
        }
        return;
      }
    }
    throw std::logic_error(
        "mesh_lifecycle_recorder could not find a mesh node");
  };

  NodeBuilder builder = NodeBuilder::native(
      std::move(meta), std::move(callbacks),
      TSEndpointSchema::non_peered(input_schema, std::move(endpoints)));

  std::vector<WiringPortRef> inputs;
  inputs.reserve(1 + triggers.size());
  inputs.push_back(mesh_output);
  inputs.insert(inputs.end(), triggers.begin(), triggers.end());
  static_cast<void>(
      w.add_node(std::type_index(typeid(MeshLifecycleRecorderTag)),
                 std::move(builder), inputs, Value{}));
}
} // namespace

TEST_CASE("mesh_: with no cross-instance access a mesh is observably map_") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Int>>>(
          fn<AddOneG>(),
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                        dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                        dict_delta<Str, TS<Int>>({}, {"b"s})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                    dict_delta<Str, TS<Int>>({{"a"s, 11}}),
                    dict_delta<Str, TS<Int>>({}, {"b"s})));
}

TEST_CASE("mesh_: the first TSD passed to a generic child parameter multiplexes") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<MeshFirstGenericTsdG>(values<Value>(
          dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}})));
}

TEST_CASE(
    "mesh_: a later same-key TSD passed to a generic child parameter multiplexes") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<MeshSameKeyGenericsG>(
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})),
          values<Value>(
              dict_delta<Str, TS<Int>>({{"a"s, 10}, {"b"s, 20}})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 11}, {"b"s, 22}})));
}

TEST_CASE(
    "mesh_: a later same-key nested TSD matching a generic pattern multiplexes") {
  using namespace hgraph;

  const std::array schemas{
      schema_descriptor<TSD<Str, TS<Int>>>::ts_meta(),
      schema_descriptor<TSD<Str, TSD<Str, TS<Int>>>>::ts_meta()};
  const std::array<std::uint8_t, 2> tags{};
  const auto classified =
      stdlib::higher_order_impl_detail::classify_map_args(
          fn<NestedGenericDictSizeG>(), false, schemas, tags);

  REQUIRE(classified.is_multiplexed.size() == 2);
  CHECK(classified.is_multiplexed[0]);
  CHECK(classified.is_multiplexed[1]);
  CHECK(classified.child_schemas[0] ==
        schema_descriptor<TS<Int>>::ts_meta());
  CHECK(classified.child_schemas[1] ==
        schema_descriptor<TSD<Str, TS<Int>>>::ts_meta());
}

TEST_CASE("mesh_: a generic declared output resolves without compiling the child") {
  using namespace hgraph;

  const WiredFn func = fn<GenericNestedIdentityG>();
  REQUIRE(func.output_schema() == nullptr);
  const std::array inputs{
      schema_descriptor<TSD<Str, TS<Int>>>::ts_meta()};

  CHECK(stdlib::higher_order_impl_detail::resolve_declared_wired_fn_output(
            func, inputs) ==
        schema_descriptor<TSD<Str, TS<Int>>>::ts_meta());
}

TEST_CASE(
    "mesh_: a later different-key TSD passed to a generic child parameter is direct") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<MeshGenericDictAfterMuxG>(
          values<Value>(
              dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none),
          values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                        dict_delta<Int, TS<Int>>({{3, 30}})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 3}, {"b"s, 4}}),
                    dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}})));
}

TEST_CASE("mesh_: a non-TSD passed to a generic child parameter is direct") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<MeshGenericOffsetG>(
          values<Value>(
              dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none),
          values<Int>(10, 20))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 11}, {"b"s, 12}}),
                    dict_delta<Str, TS<Int>>({{"a"s, 21}, {"b"s, 22}})));
}

TEST_CASE("mesh_: a structural TSB broadcast binds through a named child parameter") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      eval_node<MeshBundledKeywordParamsG>(
          values<Value>(
              dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}), none),
          values<Bool>(true, false), values<Int>(10, 5),
          values<Value>(set_delta<Str>({"a"s, "b"s}, {}), none)),
      values<Value>(
          dict_delta<Str, TS<Int>>({{"a"s, 12}, {"b"s, 13}}),
          dict_delta<Str, TS<Int>>({{"a"s, -3}, {"b"s, -2}})));
}

TEST_CASE("mesh_: a passive structural TSB broadcast materializes before child binding") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      eval_node<MeshPassiveBundledKeywordParamsG>(
          values<Value>(
              dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
              dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}})),
          values<Bool>(true, false), values<Int>(10, 5),
          values<Value>(set_delta<Str>({"a"s, "b"s}, {}), none)),
      values<Value>(
          dict_delta<Str, TS<Int>>({{"a"s, 12}, {"b"s, 13}}),
          dict_delta<Str, TS<Int>>({{"a"s, -1}, {"b"s, 0}})));
}

TEST_CASE(
    "mesh_: a whole-TSD child parameter before the first multiplexed input is direct") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<MeshConcreteDictBeforeMuxG>(
          values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 20}}),
                        dict_delta<Int, TS<Int>>({{3, 30}})),
          values<Value>(
              dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 3}, {"b"s, 4}}),
                    dict_delta<Str, TS<Int>>({{"a"s, 4}, {"b"s, 5}})));
}

TEST_CASE(
    "mesh_: mismatched multiplexed key types retain the classifier diagnostic") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  REQUIRE_THROWS_WITH(
      (eval_node<MeshMismatchedKeyTypesG>(
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}})),
          values<Value>(dict_delta<Int, TS<Int>>({{1, 2}})))),
      Catch::Matchers::ContainsSubstring(
          "mesh_: every multiplexed TSD must share the same key type"));
}

TEST_CASE("mesh_: no_key keys are observably excluded from the inferred union") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // ReturnRightG can publish values independently of keys_source. If the
  // no_key input contributed to the inferred union, its z key would emit.
  CHECK_OUTPUT(
      (eval_node<MeshNoKeyUnionG>(
          values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 1}, {"y"s, 2}})),
          values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}, {"z"s, 30}})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"x"s, 10}})));
}

TEST_CASE(
    "mesh_: pass_through keys are observably excluded from the inferred union") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // WholeDictSizeG does not depend on keys_source's value. If the
  // pass-through input contributed keys, p/q/r would therefore emit.
  CHECK_OUTPUT(
      (eval_node<MeshPassThroughUnionG>(
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}})),
          values<Value>(dict_delta<Str, TS<Int>>(
              {{"p"s, 10}, {"q"s, 20}, {"r"s, 30}})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 3}, {"b"s, 3}})));
}

TEST_CASE("mesh_: every multiplexed input no_key requires explicit __keys__") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  REQUIRE_THROWS_WITH(
      (eval_node<MeshAllNoKeyG>(
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}})))),
      Catch::Matchers::ContainsSubstring(
          "mesh_: every multiplexed input is no_key"));
}

TEST_CASE("mesh_: no_key with explicit __keys__ uses that lifecycle") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<MeshAllNoKeyExplicitKeysG>(
          values<Value>(
              dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}, {"c"s, 3}})),
          values<Value>(set_delta<Str>({"a"s, "c"s}, {})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"c"s, 4}})));
}

TEST_CASE("mesh_: a peer-instantiation func may consume the key") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // key + value, no cross-instance references: identical to map_ with a key
  // arg.
  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
                   fn<AddKeyG>(), values<Value>(dict_delta<Int, TS<Int>>(
                                      {{1, 10}, {2, 20}})))),
               values<Value>(dict_delta<Int, TS<Int>>({{1, 11}, {2, 22}})));
}

TEST_CASE("mesh_: a switch_ terminal writes through to the mesh element") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Str>>, TSD<Str, TS<Int>>>(
          fn<SwitchInMeshG>(),
          values<Value>(
              dict_delta<Str, TS<Str>>({{"a"s, "double"s}, {"b"s, "negate"s}})),
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 3}, {"b"s, 4}})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 6}, {"b"s, -4}})));
}

TEST_CASE(
    "mesh_: reduce publishes an explicit zero while switch children are invalid") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      eval_node<ReduceInvalidSwitchMeshG>(
          values<Value>(set_delta<Str>({Str{"k"}}, {}), none, none,
                        set_delta<Str>({}, {Str{"k"}})),
          values<Str>(none, Str{"double"}, Str{"negate"}, none)),
      values<Int>(0, 2, -1, 0));
}

TEST_CASE("mesh_: a pass-through child output forwards the mapped element") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Int>>>(
          fn<IdentityG>(),
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                        dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                        dict_delta<Str, TS<Int>>({}, {"b"s})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                    dict_delta<Str, TS<Int>>({{"a"s, 10}}),
                    dict_delta<Str, TS<Int>>({}, {"b"s})));
}

TEST_CASE("mesh_: invalid explicit keys clear children and output") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<MeshInvalidKeysGraph>(
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}), none),
          values<Str>(Str{"ab"}, Str{"none"}))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                    dict_delta<Str, TS<Int>>({}, {"a"s, "b"s})));
}

TEST_CASE("mesh_: never-valid keys never tick the output") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // issues #128/#132/#151: a mesh whose __keys__ NEVER validates must not
  // touch-validate its owned output — released hgraph emits nothing, and a
  // valid empty dict at start is an observable extra tick. (Keys that
  // BECOME invalid after publishing still clear with removals — the cases
  // around this one pin that.)
  CHECK_OUTPUT((eval_node<MeshInvalidKeysGraph>(
                   values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}), none),
                   values<Str>(Str{"none"}, none))),
               values<Value>(none, none));
}

TEST_CASE(
    "mesh_: replacing the explicit key-set source reconciles full membership") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT((eval_node<MeshInvalidKeysGraph>(
                   values<Value>(dict_delta<Str, TS<Int>>(
                                     {{"a"s, 1}, {"b"s, 2}, {"c"s, 3}}),
                                 none),
                   values<Str>(Str{"ab"}, Str{"bc"}))),
               values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 2}, {"b"s, 3}}),
                             dict_delta<Str, TS<Int>>({{"c"s, 4}}, {"a"s})));
}

TEST_CASE("mesh_: a removed key re-added later gets a fresh child instance") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Str, TS<Int>>>(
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

TEST_CASE("mesh_: removed instances stop for one cycle before slot erase") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  NestedLifecycleCounters::reset();

  std::vector<std::size_t> active_counts;
  std::vector<std::size_t> constructed_counts;
  std::vector<NestedLifecycleSnapshot> lifecycle;
  Wiring w;
  auto source = wire<stdlib::replay_impl, TSD<Str, TS<Int>>>(w, Str{"source"});
  auto keys = wire<stdlib::replay_impl, TSS<Str>>(w, Str{"keys"});
  auto mesh = wire<stdlib::mesh_>(w, fn<NestedLifecycleNode>(), source,
                                  arg<"__keys__">(keys))
                  .as<TSD<Str, TS<Int>>>();

  const std::array<WiringPortRef, 2> triggers{keys.erased(), source.erased()};
  wire_mesh_lifecycle_recorder(w, mesh.erased(), triggers, active_counts,
                               constructed_counts, &lifecycle);

  GraphBuilder gb = std::move(w).finish();
  set_replay_deltas(
      gb.global_state(), "source",
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                    dict_delta<Str, TS<Int>>({{"a"s, 3}}),
                    dict_delta<Str, TS<Int>>({{"b"s, 4}}),
                    dict_delta<Str, TS<Int>>({{"b"s, 5}})));
  set_replay_deltas(
      gb.global_state(), "keys",
      values<Value>(set_delta<Str>({"a"s}, {}), set_delta<Str>({"b"s}, {}),
                    set_delta<Str>({}, {"a"s}), set_delta<Str>({}, {"b"s})));

  {
    GraphExecutorBuilder eb;
    eb.graph_builder(std::move(gb))
        .start_time(MIN_ST)
        .end_time(MIN_ST + TimeDelta{10});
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
  CHECK(NestedLifecycleCounters::snapshot() ==
        NestedLifecycleSnapshot{2, 0, 2, 2, 2});
}

TEST_CASE("mesh_: retiring a child stops it at the parent evaluation time") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Int>>>(
          fn<ScheduleParentOnStopG>(),
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                        dict_delta<Str, TS<Int>>({}, {"a"s})))),
      values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                    dict_delta<Str, TS<Int>>({}, {"a"s})));
}

TEST_CASE("mesh_: named key-set access forwards the mesh output key set") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Str>>>(
          fn<ContainsNamedMeshKeysG>(),
          values<Value>(dict_delta<Str, TS<Str>>({{"a"s, "b"s}, {"b"s, "x"s}})),
          arg<"__name__">(Str{"named_mesh"}))),
      values<Value>(dict_delta<Str, TS<Bool>>({{"a"s, true}, {"b"s, false}})));
}

TEST_CASE("mesh_: a key created after an instance has run does not cost it an alarm", "[hgraph#2432]") {
  using namespace hgraph;
  using Cycles = std::vector<Int>;
  stdlib::register_standard_operators();
  const auto run = []<bool ReaderLast>(std::bool_constant<ReaderLast>, std::vector<std::optional<Value>> links) {
    LateKeyTrace::alarms.clear();
    LateKeyTrace::sizes.clear();
    static_cast<void>(eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
        fn<LateKeyFn<ReaderLast>>(), links, arg<"__name__">(Str{"late_key_mesh"})));
  };
  const auto links = [](std::initializer_list<std::pair<Int, Int>> changes) {
    return std::optional<Value>{dict_delta<Int, TS<Int>>(changes)};
  };
  constexpr std::bool_constant<false> reader_first{};
  constexpr std::bool_constant<true>  reader_last{};

  SECTION("the instance has finished, and ticks again later") {
    // Cycle 7: 1 re-arms its alarm for 10 and finishes; then 2 creates 3.
    run(reader_first, {none, links({{1, 0}, {2, 0}}), none, none, none, none, links({{1, 0}, {2, 3}}), none, none, none,
                       none, none, none, links({{1, 0}})});
    CHECK(LateKeyTrace::alarms == Cycles{5, 10, 17});
    CHECK(LateKeyTrace::sizes == Cycles{202, 803});
  }
  SECTION("the instance is paused past the reader") {
    // Cycle 7: 1 waits for 5, and 5 creates 6.
    run(reader_first, {none, links({{1, 0}, {5, 0}}), none, none, none, none, links({{1, 5}, {5, 6}})});
    CHECK(LateKeyTrace::alarms == Cycles{5, 10});
    CHECK(LateKeyTrace::sizes == Cycles{202, 803});
  }
  SECTION("the instance is paused before the reader") {
    run(reader_last, {none, links({{1, 0}, {5, 0}}), none, none, none, none, links({{1, 5}, {5, 6}})});
    CHECK(LateKeyTrace::alarms == Cycles{5, 10});
    CHECK(LateKeyTrace::sizes == Cycles{202, 703});
  }
}

TEST_CASE("mesh_: an instance that has run sees a later key change in the next cycle", "[hgraph#2334]") {
  using namespace hgraph;
  using Log = std::vector<std::string>;
  stdlib::register_standard_operators();
  auto &log = MissedKeys::log;
  const auto run = []<typename Fn>(std::type_identity<Fn>, std::vector<std::optional<Value>> links) {
    MissedKeys::log.clear();
    LateKeyTrace::alarms.clear();
    static_cast<void>(eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
        fn<Fn>(), links, arg<"__name__">(Str{"late_key_mesh"})));
  };
  const auto links = [](std::initializer_list<std::pair<Int, Int>> changes) {
    return std::optional<Value>{dict_delta<Int, TS<Int>>(changes)};
  };
  constexpr std::type_identity<MissedKeysFn<false>> plain{};
  constexpr std::type_identity<MissedKeysFn<true>>  nested{};

  SECTION("the key set had already ticked in the cycle") {
    // Cycle 2: 1 runs, then 2 creates 3.
    run(plain, {none, links({{1, 0}, {2, 3}})});
    CHECK(log["early 1"] == Log{"2 +1,2 -", "3 +1,2,3 -"});
    CHECK(log["late 1"] == Log{"2 +1,2 -", "3 +1,2,3 -"});
    CHECK(log["early 2"] == Log{"2 +1,2 -", "3 +1,2,3 -"});
    // These two run after the change, so they have nothing to catch up on.
    CHECK(log["late 2"] == Log{"2 +1,2,3 -"});
    CHECK(log["early 3"] == Log{"2 +1,2,3 -"});
    CHECK(log["mapped 1"] == Log{"2 1,2", "3 1,2,3"});
    CHECK(log["start 1"] == Log{"2 1", "2 2", "3 3"});
    CHECK(LateKeyTrace::alarms == std::vector<Int>{5});
  }
  SECTION("the instance has finished") {
    run(plain, {none, links({{1, 0}, {2, 0}}), none, none, none, none, links({{1, 0}, {2, 3}})});
    CHECK(log["early 1"] == Log{"2 +1,2 -", "8 +1,2,3 -"});
    CHECK(log["late 2"] == Log{"2 +1,2 -", "7 +3 -"});
    CHECK(log["mapped 1"] == Log{"2 1,2", "8 1,2,3"});
    CHECK(log["start 1"] == Log{"2 1", "2 2", "8 3"});
    CHECK(LateKeyTrace::alarms == std::vector<Int>{5, 10});
  }
  SECTION("the instance is paused between its readers") {
    // Cycle 7: 1 waits for 5, and 5 creates 6.
    run(plain, {none, links({{1, 0}, {5, 0}}), none, none, none, none, links({{1, 5}, {5, 6}})});
    CHECK(log["early 1"] == Log{"2 +1,5 -", "8 +1,5,6 -"});
    CHECK(log["late 1"] == Log{"2 +1,5 -", "7 +6 -"});
    CHECK(log["start 1"] == Log{"2 1", "2 5", "8 6"});
    CHECK(LateKeyTrace::alarms == std::vector<Int>{5, 10});
  }
  SECTION("several keys are created after it has run") {
    // Cycle 2: 2 creates 3, and 4 creates 5.
    run(plain, {none, links({{1, 0}, {2, 3}, {4, 5}})});
    CHECK(log["early 1"] == Log{"2 +1,2,4 -", "3 +1,2,3,4,5 -"});
    CHECK(log["start 1"] == Log{"2 1", "2 2", "2 4", "3 3", "3 5"});
  }
  SECTION("a key is removed after it has run") {
    // Cycle 5: 2 drops 3, which goes once every instance has settled.
    run(plain, {none, links({{1, 0}, {2, 3}}), none, none, links({{1, 0}, {2, 0}})});
    CHECK(log["early 1"] == Log{"2 +1,2 -", "3 +1,2,3 -", "6 +1,2 -"});
    CHECK(log["mapped 1"] == Log{"2 1,2", "3 1,2,3", "6 1,2"});
    CHECK(log["start 1"] == Log{"2 1", "2 2", "3 3"});
  }
  SECTION("a key is removed and the instance has not run") {
    run(plain, {none, links({{1, 0}, {2, 3}}), none, none, none, links({{2, 0}})});
    CHECK(log["early 1"] == Log{"2 +1,2 -", "3 +1,2,3 -", "6 + -3"});
    CHECK(log["mapped 1"] == Log{"2 1,2", "3 1,2,3", "6 1,2"});
  }
  SECTION("a key is removed, and added again before the reader runs") {
    run(plain, {none, links({{1, 0}, {2, 3}}), none, none, links({{1, 0}, {2, 0}}), links({{3, 0}})});
    CHECK(log["early 1"] == Log{"2 +1,2 -", "3 +1,2,3 -", "6 +1,2,3 -"});
    CHECK(log["mapped 1"].back() == "6 1,2,3");
    CHECK(log["start 1"] == Log{"2 1", "2 2", "3 3", "6 3"});
  }
  SECTION("a key is removed, and another takes its place before the reader runs") {
    run(plain, {none, links({{1, 0}, {2, 3}}), none, none, links({{1, 0}, {2, 0}}), links({{9, 0}})});
    CHECK(log["early 1"].back() == "6 +1,2,9 -");
    CHECK(log["mapped 1"].back() == "6 1,2,9");
    CHECK(log["start 1"] == Log{"2 1", "2 2", "3 3", "6 9"});
  }
  SECTION("the reader is in a graph nested in the instance") {
    run(nested, {none, links({{1, 0}, {2, 0}}), none, none, none, none, links({{1, 0}, {2, 3}})});
    CHECK(log["passed 1"] == Log{"2 +1,2 -", "8 +1,2,3 -"});
    CHECK(log["own 1"] == Log{"2 +1,2 -", "8 +1,2,3 -"});
    CHECK(LateKeyTrace::alarms == std::vector<Int>{5, 10});
    run(nested, {none, links({{1, 0}, {2, 3}})});
    CHECK(log["passed 1"] == Log{"2 +1,2 -", "3 +1,2,3 -"});
    CHECK(log["own 1"] == Log{"2 +1,2 -", "3 +1,2,3 -"});
  }
}

TEST_CASE("mesh_: a key asked for by one map_ child reaches its siblings", "[hgraph#2334]") {
  using namespace hgraph;
  using Log = std::vector<std::string>;
  stdlib::register_standard_operators();
  const auto group = [](std::initializer_list<std::pair<Int, Int>> links) {
    return std::optional<Value>{dict_delta<Int, TSD<Int, TS<Int>>>({{Int{7}, dict_delta<Int, TS<Int>>(links)}})};
  };
  // Cycle 4: one child asks for key 9. Its sibling has nothing else to do.
  for (const Int asking : {Int{1}, Int{2}}) {
    CAPTURE(asking);
    MissedKeys::log.clear();
    static_cast<void>(eval_node<stdlib::mesh_, TSD<Int, TSD<Int, TS<Int>>>>(
        fn<MissedKeysGroupFn>(),
        std::vector<std::optional<Value>>{none, group({{1, 0}, {2, 0}}), none, group({{asking, 9}})},
        arg<"__name__">(Str{"late_key_mesh"})));
    CHECK(MissedKeys::log["own " + std::to_string(asking)] == Log{"2 +7 -", "5 +7,9 -"});
    CHECK(MissedKeys::log["own " + std::to_string(3 - asking)] == Log{"2 +7 -", "4 +9 -"});
  }
}

TEST_CASE("mesh_: an instance paused at its first node keeps what is due after it", "[hgraph#2613]") {
  using namespace hgraph;
  using Log = std::vector<std::string>;
  stdlib::register_standard_operators();
  const auto run = []<bool Map>(std::bool_constant<Map>) {
    const auto group = [](Int one, Int five) {
      return std::optional<Value>{dict_delta<Int, TSD<Int, TS<Int>>>(
          {{Int{1}, dict_delta<Int, TS<Int>>({{Int{1}, one}})}, {Int{5}, dict_delta<Int, TS<Int>>({{Int{1}, five}})}})};
    };
    const auto link = [](Int one, Int five) {
      return std::optional<Value>{dict_delta<Int, TS<Int>>({{Int{1}, one}, {Int{5}, five}})};
    };
    MissedKeys::log.clear();
    GraphEvaluationBalance evaluations;
    // Cycle 4: 1 waits for 5, and 5 creates 6. That is the cycle's first key change.
    static_cast<void>(eval_node_with_options<FirstNodeWaitsG<Map>>(
        EvalNodeRunOptions{.observer = &evaluations},
        std::vector<std::optional<Value>>{none, group(0, 0), none, group(5, 6)},
        std::vector<std::optional<Value>>{none, link(0, 0), none, link(5, 6)}));
    CHECK(MissedKeys::log["reader 1"] == Log{"2 +1,5 group", "4 +6 group"});
    // A resumed pass is the same pass: it does not begin again.
    CHECK(evaluations.open == 0);
  };
  SECTION("a map_") { run(std::true_type{}); }
  SECTION("a switch_") { run(std::false_type{}); }
}

TEST_CASE("mesh_: explicit keys can drive a key-only function") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSS<Int>>(
                   fn<KeyIdentityG>(),
                   arg<"__keys__">(values<Value>(set_delta<Int>({1, 2}, {}),
                                                 set_delta<Int>({3}, {1}))))),
               values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}),
                             dict_delta<Int, TS<Int>>({{3, 3}}, {1})));
}

TEST_CASE(
    "mesh_: mesh_ref inside a switch branch preserves the dynamic terminal") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Requested key 1 selects the mesh-ref branch, which creates key 0 on
  // demand. The switch must preserve mesh_ref's forwarding endpoint while
  // the mesh pauses key 1, evaluates key 0, and resumes the branch.
  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSS<Int>>(
                   fn<SwitchWithMeshRefG>(),
                   arg<"__keys__">(values<Value>(set_delta<Int>({1}, {}))))),
               values<Value>(dict_delta<Int, TS<Int>>({{0, 10}, {1, 10}})));
}

TEST_CASE("mesh_: structured mesh_ref outputs expose stable field endpoints") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSS<Int>>(
                   fn<SwitchWithMeshBundleRefG>(),
                   arg<"__keys__">(values<Value>(set_delta<Int>({1}, {}))))),
               values<Value>(dict_delta<Int, MeshBundle>(
                   {{0, tsb_delta<MeshBundle>(Int{10}, Int{20})},
                    {1, tsb_delta<MeshBundle>(Int{10}, Int{20})}})));
}

TEST_CASE("mesh_: forwarded structured child outputs publish later updates") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Int>>>(
          fn<MeshBundleFromValueG>(),
          values<Value>(dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                        dict_delta<Str, TS<Int>>({{"a"s, 2}})))),
      values<Value>(
          dict_delta<Str, MeshBundle>(
              {{"a"s, tsb_delta<MeshBundle>(Int{1}, Int{11})}}),
          dict_delta<Str, MeshBundle>(
              {{"a"s, tsb_delta<MeshBundle>(Int{2}, Int{12})}})));
}

TEST_CASE(
    "mesh_: cross-instance access settles a dependency chain in one cycle") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // link = {1:0, 2:1, 3:2}: __keys__ derives {1,2,3}; key 0 is created on
  // demand as the base (no link entry → default 0). result[k] = k +
  // result[link[k]]:
  //   0: 0;  1: 1 + result[0]=0 -> 1;  2: 2 + result[1]=1 -> 3;  3: 3 +
  //   result[2]=3 -> 6.
  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
                   fn<ChainFn>(), values<Value>(dict_delta<Int, TS<Int>>(
                                      {{1, 0}, {2, 1}, {3, 2}})))),
               values<Value>(
                   dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 3}, {3, 6}})));
}

TEST_CASE(
    "mesh_: a map_ inside a mesh instance propagates child pause/resume") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // base = {1:1, 2:2, 3:3}; group chains 3 -> 2 -> 1 (1 depends on nothing).
  // result[k] = base[k] + sum(mesh[peers]):
  //   1: 1 + 0;  2: 2 + result[1]=1 -> 3;  3: 3 + result[2]=3 -> 6.
  // The per-instance map child reads mesh_(F)[peer] and pauses; the map node
  // propagates that pause (its slot cursor) so the mesh resolves the sibling
  // and resumes.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TSD<Str, TS<Int>>>>(
          fn<MapInMeshF>(),
          values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}, {3, 3}})),
          values<Value>(dict_delta<Int, TSD<Str, TS<Int>>>(
              {{1, dict_delta<Str, TS<Int>>({})},
               {2, dict_delta<Str, TS<Int>>({{"p"s, 1}})},
               {3, dict_delta<Str, TS<Int>>({{"p"s, 2}})}})))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}, {3, 6}})));
}

TEST_CASE("mesh_: a dependency cycle is a runtime error") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // link = {1:2, 2:1}: instance 1 depends on 2 and 2 depends on 1 — a cycle.
  REQUIRE_THROWS((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
      fn<ChainFn>(),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 2}, {2, 1}})))));
}

TEST_CASE("mesh_: links reversed in one cycle are not a dependency cycle", "[hgraph#2375]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  const auto run = [](std::initializer_list<std::pair<Int, Int>> before,
                      std::initializer_list<std::pair<Int, Int>> after) {
    return eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
        fn<ChainFn>(), values<Value>(dict_delta<Int, TS<Int>>(before), dict_delta<Int, TS<Int>>(after)));
  };

  SECTION("a pair, from either end") {
    CHECK_OUTPUT(run({{1, 2}, {2, 0}}, {{1, 0}, {2, 1}}),
                 values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 3}, {2, 2}}),
                               dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}})));
    CHECK_OUTPUT(run({{2, 1}, {1, 0}}, {{2, 0}, {1, 2}}),
                 values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 3}}),
                               dict_delta<Int, TS<Int>>({{1, 3}, {2, 2}})));
  }
  SECTION("a chain of three") {
    CHECK_OUTPUT(run({{1, 2}, {2, 3}, {3, 0}}, {{1, 0}, {2, 1}, {3, 2}}),
                 values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 6}, {2, 5}, {3, 3}}),
                               dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}, {3, 6}})));
  }
  SECTION("both links of one instance, each from its other end") {
    // 1 reads 2 and 3; then 2 and 3 both read 1.
    CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     fn<TwoLinkFn>(),
                     values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 20}, {3, 300}}), none),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 2}}),
                                   dict_delta<Int, TS<Int>>({{1, 0}, {2, 1}, {3, 1}})),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 3}}), dict_delta<Int, TS<Int>>({{1, 0}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 321}, {2, 20}, {3, 300}}),
                               dict_delta<Int, TS<Int>>({{1, 1}, {2, 21}, {3, 301}})));
  }
  SECTION("an old link that stays is still waited for") {
    // 1 -> 2 -> 3 becomes 3 -> 1 -> 2 -> 0. The link 1 -> 2 is on the old path
    // from 1 to 3 and stays, while 1's own value ticks.
    CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
                     fn<ExprFn>(),
                     values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 2}, {3, 3}}),
                                   dict_delta<Int, TS<Int>>({{1, 10}})),
                     values<Value>(dict_delta<Int, TS<Int>>({{1, 2}, {2, 3}}),
                                   dict_delta<Int, TS<Int>>({{2, 0}, {3, 1}})))),
                 values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 6}, {2, 5}, {3, 3}}),
                               dict_delta<Int, TS<Int>>({{1, 12}, {2, 2}, {3, 15}})));
  }
}

TEST_CASE("mesh_: an old link that stays still closes a dependency cycle", "[hgraph#2375]") {
  using namespace hgraph;
  using Catch::Matchers::ContainsSubstring;
  stdlib::register_standard_operators();
  const auto run = [](std::initializer_list<std::pair<Int, Int>> val, std::initializer_list<std::pair<Int, Int>> link) {
    return eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
        fn<ExprFn>(),
        values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 2}}), dict_delta<Int, TS<Int>>(val)),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 2}, {2, 0}}), dict_delta<Int, TS<Int>>(link)));
  };
  // 1 reads 2 throughout: with nothing to do, with only its value ticking, and
  // asking for 2 again.
  CHECK_THROWS_WITH(run({}, {{2, 1}}), ContainsSubstring("mesh_ has a dependency cycle"));
  CHECK_THROWS_WITH(run({{1, 10}}, {{2, 1}}), ContainsSubstring("mesh_ has a dependency cycle"));
  CHECK_THROWS_WITH(run({}, {{1, 2}, {2, 1}}), ContainsSubstring("mesh_ has a dependency cycle"));
}

TEST_CASE("mesh_: removing a key tears its instance down") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Cycle 1: link={1:0, 2:1} -> keys {1,2} + on-demand base 0 -> {0:0, 1:1,
  // 2:3}. Cycle 2: remove key 2 from the key set; 2 has no dependents, so it is
  // removed.
  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
                   fn<ChainFn>(),
                   values<Value>(dict_delta<Int, TS<Int>>({{1, 0}, {2, 1}}),
                                 dict_delta<Int, TS<Int>>({}, {2})))),
               values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 3}}),
                             dict_delta<Int, TS<Int>>({}, {2})));
}

TEST_CASE(
    "mesh_: retargeting a dependency removes the old on-demand instance") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Cycle 1: key 2 depends on on-demand key 1 -> {1:1, 2:3}.
  // Cycle 2: key 2 retargets to on-demand key 0. The old 2->1 edge is
  // retracted, so key 1 is removed in the same mesh evaluation.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
          fn<ChainFn>(), values<Value>(dict_delta<Int, TS<Int>>({{2, 1}}),
                                       dict_delta<Int, TS<Int>>({{2, 0}})))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}}),
                    dict_delta<Int, TS<Int>>({{0, 0}, {2, 2}}, {1})));
}

TEST_CASE("mesh_: removing the last requester removes on-demand dependencies") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Cycle 1: link={1:0, 2:1} -> on-demand base 0 plus requested keys 1 and 2.
  // Cycle 2: key 2 is removed; key 1 still depends on on-demand key 0.
  // Cycle 3: key 1 is removed; its outgoing 1->0 edge is retracted, so 0 is
  // no longer kept alive by the reverse dependency table.
  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
                   fn<ChainFn>(),
                   values<Value>(dict_delta<Int, TS<Int>>({{1, 0}, {2, 1}}),
                                 dict_delta<Int, TS<Int>>({}, {2}),
                                 dict_delta<Int, TS<Int>>({}, {1})))),
               values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 3}}),
                             dict_delta<Int, TS<Int>>({}, {2}),
                             dict_delta<Int, TS<Int>>({}, {0, 1})));
}

TEST_CASE(
    "mesh_: an invalid requested key stops forwarding the old dependency") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // key 2 initially reads key 1. Removing link[2] while key 2 evaluates makes
  // the requested peer invalid; mesh_ref should clear its forwarding link, so
  // the old dependency is not forwarded as a stale key-2 tick.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
          fn<ExprFn>(),
          values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 2}}),
                        dict_delta<Int, TS<Int>>({{2, 3}})),
          values<Value>(dict_delta<Int, TS<Int>>({{2, 1}}),
                        dict_delta<Int, TS<Int>>({}, {2})))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 12}}), none));
}

TEST_CASE("mesh_: a key read twice by one instance stays until its last read moves",
          "[hgraph#2498]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  using Delta = std::optional<Value>;
  const auto delta = [](std::initializer_list<std::pair<Int, Int>> modified,
                        std::initializer_list<Int> removed = {}) {
    return dict_delta<Int, TS<Int>>(modified, removed);
  };
  const auto run = [](std::vector<Delta> val, std::vector<Delta> a,
                      std::vector<Delta> b, std::initializer_list<Int> keys) {
    return eval_node<KeyedTwoLinkG<TwoLinkFn>>(val, a, b,
                                               values<Value>(set_delta<Int>(keys, {})));
  };
  const auto first = delta({{1, 10}, {2, 5}, {3, 0}});
  const auto both_read_1 = delta({{1, 10}, {3, 20}});

  SECTION("one read moves, and the other still follows the key") {
    const auto val = values<Value>(first, none, delta({{1, 11}}));
    const auto stays = values<Value>(delta({{3, 1}}));
    const auto moves = values<Value>(delta({{3, 1}}), delta({{3, 2}}));
    const auto expected = values<Value>(both_read_1, delta({{2, 5}, {3, 15}}),
                                        delta({{1, 11}, {3, 16}}));
    CHECK_OUTPUT(run(val, stays, moves, {3}), expected);
    CHECK_OUTPUT(run(val, moves, stays, {3}), expected);
  }
  SECTION("the key goes when the second read moves too") {
    CHECK_OUTPUT(run(values<Value>(first, none, none, delta({{1, 11}, {2, 6}})),
                     values<Value>(delta({{3, 1}}), none, delta({{3, 2}})),
                     values<Value>(delta({{3, 1}}), delta({{3, 2}})), {3}),
                 values<Value>(both_read_1, delta({{2, 5}, {3, 15}}),
                               delta({{3, 10}}, {1}), delta({{2, 6}, {3, 12}})));
  }
  SECTION("the key goes when both reads move at once") {
    CHECK_OUTPUT(run(values<Value>(first, none), values<Value>(delta({{3, 1}}), delta({{3, 2}})),
                     values<Value>(delta({{3, 1}}), delta({{3, 2}})), {3}),
                 values<Value>(both_read_1, delta({{2, 5}, {3, 10}}, {1})));
  }
  SECTION("one read moves away and back") {
    CHECK_OUTPUT(run(values<Value>(first, none, none, delta({{1, 11}})),
                     values<Value>(delta({{3, 1}})),
                     values<Value>(delta({{3, 1}}), delta({{3, 2}}), delta({{3, 1}})), {3}),
                 values<Value>(both_read_1, delta({{2, 5}, {3, 15}}),
                               delta({{3, 20}}, {2}), delta({{1, 11}, {3, 22}})));
  }
  SECTION("the reader still waits for a requested key") {
    // In cycle 3 instance 1 has to wait for 4, while 3 has work of its own.
    CHECK_OUTPUT(run(values<Value>(delta({{1, 10}, {2, 5}, {3, 0}, {4, 7}}), none,
                                   delta({{3, 100}})),
                     values<Value>(delta({{3, 1}}), none, delta({{1, 4}})),
                     values<Value>(delta({{3, 1}}), delta({{3, 2}})), {1, 3, 4}),
                 values<Value>(delta({{1, 10}, {3, 20}, {4, 7}}), delta({{2, 5}, {3, 15}}),
                               delta({{1, 17}, {3, 122}})));
  }
}

TEST_CASE("mesh_: a key read twice by one instance stays until its last read is invalid",
          "[hgraph#2498]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  const auto delta = [](std::initializer_list<std::pair<Int, Int>> modified,
                        std::initializer_list<Int> removed = {}) {
    return dict_delta<Int, TS<Int>>(modified, removed);
  };
  const auto val = values<Value>(delta({{1, 10}, {3, 0}}), none, delta({{1, 11}}), none,
                                 delta({{1, 12}, {3, 1}}));
  const auto leaves_first = values<Value>(delta({{3, 1}}), delta({}, {3}));
  const auto leaves_last = values<Value>(delta({{3, 1}}), none, none, delta({}, {3}));
  const auto keys = values<Value>(set_delta<Int>({3}, {}));
  const auto expected = values<Value>(delta({{1, 10}, {3, 20}}), delta({{3, 10}}),
                                      delta({{1, 11}, {3, 11}}), delta({{3, 0}}, {1}),
                                      delta({{3, 1}}));
  using Mesh = KeyedTwoLinkG<TwoOptionalLinkFn>;
  CHECK_OUTPUT(eval_node<Mesh>(val, leaves_first, leaves_last, keys), expected);
  CHECK_OUTPUT(eval_node<Mesh>(val, leaves_last, leaves_first, keys), expected);
}

TEST_CASE("mesh_: a key read by two map_ children of one instance outlives one of them",
          "[hgraph#2498]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  using Group = TSD<Str, TS<Int>>;
  const auto delta = [](std::initializer_list<std::pair<Int, Int>> modified,
                        std::initializer_list<Int> removed = {}) {
    return dict_delta<Int, TS<Int>>(modified, removed);
  };
  const auto group = [](std::initializer_list<std::pair<Str, Int>> modified,
                        std::initializer_list<Str> removed = {}) {
    return dict_delta<Int, Group>({{1, dict_delta<Str, TS<Int>>(modified, removed)}});
  };
  CHECK_OUTPUT(eval_node<KeyedMapInMeshG>(
                   values<Value>(delta({{1, 1}, {5, 50}, {6, 6}}), none, none, delta({{5, 60}}), none),
                   values<Value>(group({{"a"s, 5}, {"b"s, 5}, {"c"s, 5}}), group({{"b"s, 6}}),
                                 group({}, {"c"s}), none, group({{"a"s, 6}})),
                   values<Value>(set_delta<Int>({1}, {}))),
               values<Value>(delta({{1, 151}, {5, 50}}), delta({{1, 107}, {6, 6}}),
                             delta({{1, 57}}), delta({{1, 67}, {5, 60}}), delta({{1, 13}}, {5})));
}

TEST_CASE("mesh_: every read of a key must move before its link stops closing a cycle",
          "[hgraph#2498]") {
  using namespace hgraph;
  using Catch::Matchers::ContainsSubstring;
  stdlib::register_standard_operators();
  // 1 reads 2 twice, then 2 reads 1.
  const auto run = [](std::initializer_list<std::pair<Int, Int>> a,
                      std::initializer_list<std::pair<Int, Int>> b) {
    return eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
        fn<TwoLinkFn>(),
        values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 2}})),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 2}}), dict_delta<Int, TS<Int>>(a)),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 2}}), dict_delta<Int, TS<Int>>(b)));
  };
  CHECK_THROWS_WITH(run({{2, 1}}, {{1, 0}}), ContainsSubstring("mesh_ has a dependency cycle"));
  CHECK_THROWS_WITH(run({{1, 0}, {2, 1}}, {}), ContainsSubstring("mesh_ has a dependency cycle"));
  CHECK_OUTPUT(run({{1, 0}, {2, 1}}, {{1, 0}}),
               values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 5}, {2, 2}}),
                             dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}})));
}

TEST_CASE("mesh_: a changed input re-propagates through the dependency graph") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // val gives each key's base; link = {2:1, 3:2} chains 3 -> 2 -> 1. Cycle 1
  // settles {1:10, 2:10, 3:10}. Cycle 2 changes only val[1]=20; the tick
  // re-propagates the SAME cycle to 2 and 3 via the dynamic value subscription
  // -> {1:20, 2:20, 3:20}.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
          fn<ExprFn>(),
          values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 0}, {3, 0}}),
                        dict_delta<Int, TS<Int>>({{1, 20}})),
          values<Value>(dict_delta<Int, TS<Int>>({{2, 1}, {3, 2}}),
                        dict_delta<Int, TS<Int>>({})))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 10}, {3, 10}}),
                    dict_delta<Int, TS<Int>>({{1, 20}, {2, 20}, {3, 20}})));
}

TEST_CASE("mesh_: a dependent waits while its dependency expands") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Cycle 1: key 0 reads keys 1 and 2, producing 0 + 10 + 2 = 12.
  // Cycle 2: key 1 acquires dependencies 11 and 12 while key 0 also ticks.
  // Key 0 must evaluate once, after key 1 settles to 10 + 12 + 13 = 35,
  // and produce 1 + 35 + 3 = 39. Using key 1's previous value would produce
  // 14.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>,
                 TSD<Int, TS<Int>>>(
          fn<StagedDependencyFn>(),
          values<Value>(
              dict_delta<Int, TS<Int>>({{0, 0}, {1, 10}, {2, 2}}),
              dict_delta<Int, TS<Int>>({{0, 1}, {2, 3}, {11, 12}, {12, 13}})),
          values<Value>(dict_delta<Int, TS<Int>>({{0, 1}}),
                        dict_delta<Int, TS<Int>>({{1, 11}})),
          values<Value>(dict_delta<Int, TS<Int>>({{0, 2}}),
                        dict_delta<Int, TS<Int>>({{1, 12}})))),
      values<Value>(
          dict_delta<Int, TS<Int>>({{0, 12}, {1, 10}, {2, 2}}),
          dict_delta<Int, TS<Int>>(
              {{0, 39}, {1, 35}, {2, 3}, {11, 12}, {12, 13}})));
}

TEST_CASE("mesh_: a dependent waits when its dependency is itself parked",
          "[hgraph#2372]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // 0 reads 1 and 1 reads 2. In cycle 2 instance 2 moves to the new key 9
  // while 0's own value ticks, so 1 is parked, not due, when 0 is offered.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
          fn<ExprFn>(),
          values<Value>(dict_delta<Int, TS<Int>>({{0, 100}, {1, 10}, {2, 1}}),
                        dict_delta<Int, TS<Int>>({{0, 200}, {9, 5}})),
          values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}}),
                        dict_delta<Int, TS<Int>>({{2, 9}})))),
      values<Value>(
          dict_delta<Int, TS<Int>>({{0, 111}, {1, 11}, {2, 1}}),
          dict_delta<Int, TS<Int>>({{0, 216}, {1, 16}, {2, 6}, {9, 5}})));
}

TEST_CASE("mesh_: a chain of parked dependencies settles from its base",
          "[hgraph#2372]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
          fn<ExprFn>(),
          values<Value>(
              dict_delta<Int, TS<Int>>({{0, 100}, {1, 10}, {2, 1}, {3, 0}}),
              dict_delta<Int, TS<Int>>({{0, 200}, {9, 5}})),
          values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}, {2, 3}}),
                        dict_delta<Int, TS<Int>>({{3, 9}})))),
      values<Value>(
          dict_delta<Int, TS<Int>>({{0, 111}, {1, 11}, {2, 1}, {3, 0}}),
          dict_delta<Int, TS<Int>>(
              {{0, 216}, {1, 16}, {2, 6}, {3, 5}, {9, 5}})));
}

TEST_CASE("mesh_: a parked dependency that turns out to have no work releases "
          "its waiters",
          "[hgraph#2372]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Instance 2 re-evaluates to the same value, so instance 1 is woken but
  // never becomes due. Instance 0 must still run.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>, TSD<Int, TS<Int>>>(
          fn<DedupExprFn>(),
          values<Value>(dict_delta<Int, TS<Int>>({{0, 100}, {1, 10}, {2, 1}}),
                        dict_delta<Int, TS<Int>>({{0, 200}, {9, 0}})),
          values<Value>(dict_delta<Int, TS<Int>>({{0, 1}, {1, 2}}),
                        dict_delta<Int, TS<Int>>({{2, 9}})))),
      values<Value>(dict_delta<Int, TS<Int>>({{0, 111}, {1, 11}, {2, 1}}),
                    dict_delta<Int, TS<Int>>({{0, 211}, {9, 0}})));
}

TEST_CASE("mesh_: retargeting onto an instance whose own dependency is "
          "expanding waits for it",
          "[hgraph#2372]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Instance 0 starts at the top of its own chain, so it already outranks
  // instance 1. In cycle 2 it moves to 1 while the base of 1's chain moves to
  // the new on-demand key 9. Nothing else selects 1 for evaluation, so 0 is
  // the first to ask for it.
  SECTION("the dependency reads the expanding instance directly") {
    CHECK_OUTPUT(
        (eval_node<KeyedExprG>(
            values<Value>(dict_delta<Int, TS<Int>>({{0, 100}, {1, 10}, {2, 1},
                                                    {3, 0}, {4, 0}, {5, 0},
                                                    {9, 5}}),
                          dict_delta<Int, TS<Int>>({{0, 200}})),
            values<Value>(
                dict_delta<Int, TS<Int>>({{0, 3}, {3, 4}, {4, 5}, {1, 2}}),
                dict_delta<Int, TS<Int>>({{0, 1}, {2, 9}})),
            values<Value>(set_delta<Int>({0, 1, 2, 3, 4, 5}, {}), none))),
        values<Value>(
            dict_delta<Int, TS<Int>>(
                {{0, 100}, {1, 11}, {2, 1}, {3, 0}, {4, 0}, {5, 0}}),
            dict_delta<Int, TS<Int>>({{0, 216}, {1, 16}, {2, 6}, {9, 5}})));
  }
  SECTION("another idle instance sits between them") {
    CHECK_OUTPUT(
        (eval_node<KeyedExprG>(
            values<Value>(dict_delta<Int, TS<Int>>({{0, 100}, {1, 10}, {2, 1},
                                                    {3, 0}, {4, 0}, {5, 0},
                                                    {6, 0}, {7, 0}, {9, 5}}),
                          dict_delta<Int, TS<Int>>({{0, 200}})),
            values<Value>(dict_delta<Int, TS<Int>>({{0, 3}, {3, 4}, {4, 5},
                                                    {5, 7}, {1, 6}, {6, 2}}),
                          dict_delta<Int, TS<Int>>({{0, 1}, {2, 9}})),
            values<Value>(set_delta<Int>({0, 1, 2, 3, 4, 5, 6, 7}, {}), none))),
        values<Value>(
            dict_delta<Int, TS<Int>>({{0, 100}, {1, 11}, {2, 1}, {3, 0}, {4, 0},
                                      {5, 0}, {6, 1}, {7, 0}}),
            dict_delta<Int, TS<Int>>(
                {{0, 216}, {1, 16}, {2, 6}, {6, 6}, {9, 5}})));
  }
}

TEST_CASE("mesh_: a reader waits again for a dependency that becomes due after "
          "it was found idle",
          "[hgraph#2372]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Instance 0 counts the mesh's keys. In cycle 2 instance 1 first finds 0
  // idle, then creates 5 on demand, which makes 0 due. It must read the new
  // count when it resumes.
  CHECK_OUTPUT(
      (eval_node<KeyCountOrPeersG>(
          values<Value>(dict_delta<Int, TS<Int>>({{1, 0}}), none),
          values<Value>(dict_delta<Int, TS<Int>>({}),
                        dict_delta<Int, TS<Int>>({{1, 5}})),
          values<Value>(set_delta<Int>({0, 1}, {}), none))),
      values<Value>(dict_delta<Int, TS<Int>>({{0, 2}, {1, 2}}),
                    dict_delta<Int, TS<Int>>({{0, 3}, {1, 3}, {5, 0}})));
}

TEST_CASE("mesh_: a reader waits for an idle dependency when something further "
          "down becomes due",
          "[hgraph#2372]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Instance 0 counts the mesh's keys, and 6 reads it through 2 and 1. In cycle
  // 2 all four are found idle. Instance 3 then creates 9 on demand, which makes
  // 0 due while the other three still look idle. 5 moves from 6 onto 2 after
  // that, and must read the new count.
  CHECK_OUTPUT(
      (eval_node<KeyCountOrPeersG>(
          values<Value>(
              dict_delta<Int, TS<Int>>({{1, 0}, {2, 1}, {3, 2}, {6, 2}, {5, 6}}),
              dict_delta<Int, TS<Int>>({{3, 9}, {5, 2}})),
          values<Value>(dict_delta<Int, TS<Int>>({}), none),
          values<Value>(set_delta<Int>({0, 1, 2, 3, 5, 6}, {}), none))),
      values<Value>(
          dict_delta<Int, TS<Int>>({{0, 6}, {1, 6}, {2, 6}, {3, 6}, {5, 6}, {6, 6}}),
          dict_delta<Int, TS<Int>>(
              {{0, 7}, {1, 7}, {2, 7}, {3, 0}, {5, 7}, {6, 7}, {9, 0}})));
}

TEST_CASE("mesh_: a reader that moves its links one at a time reads every new "
          "target",
          "[hgraph#2372]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Instance 0 moves four links in cycle 2. 5 and 7 tick, so they have settled
  // by then. 6 looks idle but reads 9, which ticks, and 8 is idle.
  using Group = TSD<Str, TS<Int>>;
  CHECK_OUTPUT(
      (eval_node<KeyedMapInMeshG>(
          values<Value>(
              dict_delta<Int, TS<Int>>({{0, 1}, {1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5},
                                        {6, 6}, {7, 7}, {8, 8}, {9, 9}}),
              dict_delta<Int, TS<Int>>({{5, 50}, {7, 70}, {9, 90}})),
          values<Value>(
              dict_delta<Int, Group>(
                  {{0, dict_delta<Str, TS<Int>>(
                           {{"a"s, 1}, {"b"s, 2}, {"c"s, 3}, {"d"s, 4}})},
                   {6, dict_delta<Str, TS<Int>>({{"p"s, 9}})}}),
              dict_delta<Int, Group>(
                  {{0, dict_delta<Str, TS<Int>>(
                           {{"a"s, 5}, {"b"s, 6}, {"c"s, 7}, {"d"s, 8}})}})),
          values<Value>(set_delta<Int>({0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, {}), none))),
      values<Value>(
          dict_delta<Int, TS<Int>>({{0, 11}, {1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5},
                                    {6, 15}, {7, 7}, {8, 8}, {9, 9}}),
          dict_delta<Int, TS<Int>>(
              {{0, 225}, {5, 50}, {6, 96}, {7, 70}, {9, 90}})));
}

TEST_CASE("mesh_: retargeting onto an existing quiescent instance settles "
          "without a pause loop") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Cycle 1: link={1:0, 2:0} -> keys {1,2}, on-demand base 0: {0:0, 1:1, 2:2}.
  // Cycle 2: retarget 2's link from 0 to 1. Instance 1 already EXISTS and has
  // nothing to do this cycle (quiescent); its current output is its settled
  // result, so mesh_ref(1) must read it directly rather than pausing for a
  // same-cycle evaluation that will never come (the settle loop only runs
  // due-or-paused instances). Regression: this deadlocked the settle loop
  // ("mesh_ failed to settle within the cycle").
  CHECK_OUTPUT((eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
                   fn<ChainFn>(),
                   values<Value>(dict_delta<Int, TS<Int>>({{1, 0}, {2, 0}}),
                                 dict_delta<Int, TS<Int>>({{2, 1}})))),
               values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 2}}),
                             dict_delta<Int, TS<Int>>({{2, 3}})));
}

TEST_CASE("mesh_: a re-ticked link to a quiescent dependency re-reads its "
          "settled result") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Cycle 1: link={1:0, 2:1} -> {0:0, 1:1, 2:3}. Cycle 2 re-ticks link[2]=1
  // (same target): the subscribe node re-runs its dependency registration
  // against instance 1, which is quiescent this cycle. Same regression shape
  // as above via the re-tick (rather than retarget) path — the bench's churn
  // scenario reduces to this after a source-key removal rebinds a dependent.
  // The re-tick itself produces NO output tick (same target, dependency value
  // unchanged); pre-fix this deadlocked the settle loop instead.
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(
          fn<ChainFn>(),
          values<Value>(dict_delta<Int, TS<Int>>({{1, 0}, {2, 1}}),
                        dict_delta<Int, TS<Int>>({{2, 1}})))),
      values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 3}}), none));
}

TEST_CASE("mesh_: an instance removed and requested again in one cycle is "
          "rebuilt",
          "[hgraph#2373]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  const auto val =
      values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 1}, {3, 1}}), none,
                    dict_delta<Int, TS<Int>>({{1, 20}}));
  SECTION("on demand: its only reader leaves as another arrives") {
    CHECK_OUTPUT(
        (eval_node<KeyedExprG>(
            val,
            values<Value>(dict_delta<Int, TS<Int>>({{2, 1}, {3, 1}}), none,
                          none),
            values<Value>(set_delta<Int>({2}, {}), set_delta<Int>({3}, {2}),
                          none))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 11}}),
                      dict_delta<Int, TS<Int>>({{1, 10}, {3, 11}}, {2}),
                      dict_delta<Int, TS<Int>>({{1, 20}, {3, 21}})));
  }
  SECTION("requested: it leaves __keys__ as another instance starts reading "
          "it") {
    CHECK_OUTPUT(
        (eval_node<KeyedExprG>(
            val,
            values<Value>(dict_delta<Int, TS<Int>>({}),
                          dict_delta<Int, TS<Int>>({{2, 1}}), none),
            values<Value>(set_delta<Int>({1, 2}, {}), set_delta<Int>({}, {1}),
                          none))),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 1}}),
                      dict_delta<Int, TS<Int>>({{1, 10}, {2, 11}}),
                      dict_delta<Int, TS<Int>>({{1, 20}, {2, 21}})));
  }
}

TEST_CASE("mesh_: a rebuilt instance does not inherit its predecessor's output",
          "[hgraph#2373]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // As above: reader 2 leaves and reader 3 arrives, so key 1 is removed and
  // requested again in cycle 2.
  const auto link =
      values<Value>(dict_delta<Int, TS<Int>>({{2, 1}, {3, 1}}), none, none);
  const auto keys = values<Value>(set_delta<Int>({2}, {}),
                                  set_delta<Int>({3}, {2}), none);
  SECTION("a terminal that reads its own output starts again") {
    CHECK_OUTPUT(
        (eval_node<KeyedG<RunningSumExprFn>>(
            values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 1}, {3, 1}}),
                          none, dict_delta<Int, TS<Int>>({{1, 20}})),
            link, keys)),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 11}}),
                      dict_delta<Int, TS<Int>>({{1, 10}, {3, 11}}, {2}),
                      dict_delta<Int, TS<Int>>({{1, 30}, {3, 42}})));
  }
  SECTION("a replacement that publishes nothing withdraws the old value") {
    CHECK_OUTPUT(
        (eval_node<KeyedG<PositiveExprFn>>(
            values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 1}, {3, 1}}),
                          dict_delta<Int, TS<Int>>({{1, -5}}),
                          dict_delta<Int, TS<Int>>({{1, 20}})),
            link, keys)),
        values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 11}}),
                      dict_delta<Int, TS<Int>>({{3, 1}}, {1, 2}),
                      dict_delta<Int, TS<Int>>({{1, 20}, {3, 21}})));
  }
  SECTION("a dictionary drops the entries only the old instance published") {
    using Group = TSD<Str, TS<Int>>;
    CHECK_OUTPUT(
        (eval_node<KeyedGroupSizeG>(
            values<Value>(
                dict_delta<Int, Group>(
                    {{1, dict_delta<Str, TS<Int>>({{"p"s, 1}, {"q"s, 2}})},
                     {2, dict_delta<Str, TS<Int>>({{"x"s, 10}})},
                     {3, dict_delta<Str, TS<Int>>({{"y"s, 20}})}}),
                dict_delta<Int, Group>(
                    {{1, dict_delta<Str, TS<Int>>({}, {"p"s})}}),
                none),
            link, keys)),
        values<Value>(
            dict_delta<Int, Group>(
                {{1, dict_delta<Str, TS<Int>>({{"p"s, 1}, {"q"s, 2}})},
                 {2, dict_delta<Str, TS<Int>>({{"x"s, 12}})}}),
            dict_delta<Int, Group>(
                {{1, dict_delta<Str, TS<Int>>({{"q"s, 2}}, {"p"s})},
                 {3, dict_delta<Str, TS<Int>>({{"y"s, 21}})}},
                {2}),
            none));
  }
}

TEST_CASE("mesh_: a rebuilt set that publishes later sends every member",
          "[hgraph#2509]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Reader 2 leaves and reader 3 arrives in cycle 2, so key 1 is rebuilt. Where
  // the new instance is silent the mesh withdraws key 1, and a copy built from
  // the deltas drops it with everything it held.
  const auto link =
      values<Value>(dict_delta<Int, TS<Int>>({{2, 1}, {3, 1}}), none, none, none);
  const auto keys = values<Value>(set_delta<Int>({2}, {}),
                                  set_delta<Int>({3}, {2}), none, none);
  const auto run = [&](Int first, Int second, Int third, Int fourth) {
    return eval_node<MeshSetReplayG>(
        values<Value>(dict_delta<Int, TS<Int>>({{1, first}, {2, 10}, {3, 10}}),
                      dict_delta<Int, TS<Int>>({{1, second}}),
                      dict_delta<Int, TS<Int>>({{1, third}}),
                      dict_delta<Int, TS<Int>>({{1, fourth}})),
        link, keys);
  };
  SECTION("the same member returns") {
    CHECK_OUTPUT(run(7, -9, 7, 8),
                 values<Str>("1:,7 2:,11", "3:,10", "1:,7 3:,10,11",
                             "1:,7,8 3:,10,11,12"));
  }
  SECTION("some of the members return") {
    CHECK_OUTPUT(run(207, -9, 208, 20),
                 values<Str>("1:,7,8 2:,12", "3:,10", "1:,8,9 3:,10,12",
                             "1:,8,9,20 3:,10,12,13"));
  }
  SECTION("every member returns") {
    CHECK_OUTPUT(run(207, -9, 207, 20),
                 values<Str>("1:,7,8 2:,12", "3:,10", "1:,7,8 3:,10,12",
                             "1:,7,8,20 3:,10,12,13"));
  }
  SECTION("a returning member is removed again before the publication") {
    CHECK_OUTPUT(run(207, -9, 307, 7),
                 values<Str>("1:,7,8 2:,12", "3:,10", "1:,8 3:,10,11",
                             "1:,7,8 3:,10,11,12"));
  }
  SECTION("publishing in the handover cycle still drops the old members") {
    CHECK_OUTPUT(run(207, 208, 20, 21),
                 values<Str>("1:,7,8 2:,12", "1:,8,9 3:,12",
                             "1:,8,9,20 3:,12,13", "1:,8,9,20,21 3:,12,13,14"));
  }
}

TEST_CASE("mesh_: removing the last requester removes the whole on-demand "
          "chain",
          "[hgraph#2374]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  CHECK_OUTPUT(
      (eval_node<TopDownChainG>(
          values<Value>(dict_delta<Int, TS<Int>>(
                            {{6, 5}, {5, 4}, {4, 3}, {3, 2}, {2, 1}}),
                        none, none),
          values<Value>(set_delta<Int>({6}, {}), set_delta<Int>({}, {6}),
                        none))),
      values<Value>(
          dict_delta<Int, TS<Int>>(
              {{1, 1}, {2, 3}, {3, 6}, {4, 10}, {5, 15}, {6, 21}}),
          dict_delta<Int, TS<Int>>({}, {1, 2, 3, 4, 5, 6}), none));
}

TEST_CASE("mesh_: the base of a removed chain survives a handover to a new "
          "reader",
          "[hgraph#2373][hgraph#2374]") {
  using namespace hgraph;
  stdlib::register_standard_operators();

  // Reader 5 leaves and reader 6 arrives in cycle 2, reading key 1 at the base
  // of 5's old chain. Key 1's own input ticks in cycle 3.
  CHECK_OUTPUT(
      (eval_node<KeyedExprG>(
          values<Value>(dict_delta<Int, TS<Int>>(
                            {{1, 1}, {2, 1}, {3, 1}, {4, 1}, {5, 1}, {6, 1}}),
                        none, dict_delta<Int, TS<Int>>({{1, 100}})),
          values<Value>(dict_delta<Int, TS<Int>>(
                            {{5, 4}, {4, 3}, {3, 2}, {2, 1}, {6, 1}}),
                        none, none),
          values<Value>(set_delta<Int>({5}, {}), set_delta<Int>({6}, {5}),
                        none))),
      values<Value>(
          dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}}),
          dict_delta<Int, TS<Int>>({{1, 1}, {6, 2}}, {2, 3, 4, 5}),
          dict_delta<Int, TS<Int>>({{1, 100}, {6, 101}})));
}

TEST_CASE("mesh_: a user overload may select on the wired function identity") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  register_graph_overload<stdlib::mesh_, MeshIdentitySpecialization>();

  const auto input = values<Value>(
      dict_delta<Str, TS<Int>>({{Str{"a"}, 1}, {Str{"b"}, 2}}));
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Int>>>(
          fn<MeshOverloadMarkerG>(), input)),
      values<Value>(dict_delta<Str, TS<Int>>(
          {{Str{"a"}, 10}, {Str{"b"}, 20}})));
  CHECK_OUTPUT(
      (eval_node<stdlib::mesh_, TSD<Str, TS<Int>>>(fn<AddOneG>(), input)),
      values<Value>(dict_delta<Str, TS<Int>>(
          {{Str{"a"}, 2}, {Str{"b"}, 3}})));
}

// Explicitly selected; normal correctness gates do not run timing work.
//   hgraph_unit_tests '[mesh-scaling]'
// Only the TOP of a chain n deep is requested: instance n is created, asks for
// n - 1, which is created on demand and asks for n - 2, and so on, all inside
// one cycle. Every pass used to retry every instance already paused above the
// one being created, so the chain cost n * n child evaluations. The
// per-instance figure must stay flat as the chain deepens.
TEST_CASE("mesh_: a chain created on demand from its top settles in linear time",
          "[.][mesh-scaling]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  for (const Int depth : {Int{125}, Int{250}, Int{500}, Int{1000}}) {
    MapBuilder modified{TypeRegistry::instance().scalar_type<Int>(),
                        TypeRegistry::instance().scalar_type<Int>()};
    for (Int key = 1; key <= depth; ++key) { modified.set_item(key, key - 1); }
    const auto empty_delta = dict_delta<Int, TS<Int>>({});
    BundleBuilder delta{ValuePlanFactory::instance().type_for(empty_delta.schema())};
    delta.set("removed", Value{empty_delta.as_bundle().at("removed")});
    delta.set("modified", modified.build());

    const auto started = std::chrono::steady_clock::now();
    const auto result = eval_node<TopDownChainG>(
        values<Value>(delta.build()), values<Value>(set_delta<Int>({depth}, {})));
    const auto elapsed_ms = std::chrono::duration<double, std::milli>(
                                std::chrono::steady_clock::now() - started)
                                .count();
    REQUIRE(result.size() == 1);
    std::cout << "mesh_top_down_chain depth=" << depth << " run_ms=" << elapsed_ms
              << " us_per_instance=" << elapsed_ms * 1000.0 / static_cast<double>(depth)
              << '\n';
  }
}

// As above, for the way out: removing the one requested key removes all n
// instances in that cycle. Read the difference from the creation-only figures.
TEST_CASE("mesh_: a chain created and removed from its top scales linearly",
          "[.][mesh-scaling]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  for (const Int depth : {Int{125}, Int{250}, Int{500}, Int{1000}}) {
    MapBuilder modified{TypeRegistry::instance().scalar_type<Int>(),
                        TypeRegistry::instance().scalar_type<Int>()};
    for (Int key = 1; key <= depth; ++key) { modified.set_item(key, key - 1); }
    const auto empty_delta = dict_delta<Int, TS<Int>>({});
    BundleBuilder delta{ValuePlanFactory::instance().type_for(empty_delta.schema())};
    delta.set("removed", Value{empty_delta.as_bundle().at("removed")});
    delta.set("modified", modified.build());

    const auto started = std::chrono::steady_clock::now();
    const auto result = eval_node<TopDownChainG>(
        values<Value>(delta.build(), none),
        values<Value>(set_delta<Int>({depth}, {}), set_delta<Int>({}, {depth})));
    const auto elapsed_ms = std::chrono::duration<double, std::milli>(
                                std::chrono::steady_clock::now() - started)
                                .count();
    REQUIRE(result.size() == 2);
    REQUIRE(result[1].has_value());
    CHECK(result[1]->view().as_bundle().at("removed").as_set().size() ==
          static_cast<std::size_t>(depth) + 1);
    std::cout << "mesh_chain_create_and_remove depth=" << depth
              << " run_ms=" << elapsed_ms << " us_per_instance="
              << elapsed_ms * 1000.0 / static_cast<double>(depth) << '\n';
  }
}

// A chain n deep whose links are all reversed in cycle 2 (hgraph#2375). Each
// instance asks for the one that still reads it. ``us_per_instance`` is the cost
// of cycle 2 alone.
TEST_CASE("mesh_: a chain reversed in one cycle settles in linear time",
          "[.][mesh-scaling]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  const auto chain = [](Int depth, bool down) {
    MapBuilder modified{TypeRegistry::instance().scalar_type<Int>(),
                        TypeRegistry::instance().scalar_type<Int>()};
    for (Int key = 1; key <= depth; ++key) {
      modified.set_item(key, down ? key - 1 : (key == depth ? 0 : key + 1));
    }
    const auto empty_delta = dict_delta<Int, TS<Int>>({});
    BundleBuilder delta{ValuePlanFactory::instance().type_for(empty_delta.schema())};
    delta.set("removed", Value{empty_delta.as_bundle().at("removed")});
    delta.set("modified", modified.build());
    return delta.build();
  };
  for (const bool down : {true, false}) {
    for (const Int depth : {Int{125}, Int{250}, Int{500}, Int{1000}}) {
      double elapsed_ms[2];
      for (const bool reverse : {false, true}) {
        std::vector<std::optional<Value>> links{chain(depth, down)};
        if (reverse) { links.emplace_back(chain(depth, !down)); }
        const auto started = std::chrono::steady_clock::now();
        const auto result = eval_node<stdlib::mesh_, TSD<Int, TS<Int>>>(fn<ChainFn>(), links);
        elapsed_ms[reverse] = std::chrono::duration<double, std::milli>(
                                  std::chrono::steady_clock::now() - started)
                                  .count();
        REQUIRE(result.size() == links.size());
      }
      std::cout << "mesh_chain_reversed down=" << down << " depth=" << depth << " us_per_instance="
                << (elapsed_ms[1] - elapsed_ms[0]) * 1000.0 / static_cast<double>(depth) << '\n';
    }
  }
}

// One instance reads ``width`` others; what it reads, or who reads it, changes
// in cycle 2. The instances it reads are idle in that cycle, and each is
// offered only because the reader waits for it, so the reader is woken once per
// dependency. Rechecking all of them on every wake cost the square of the
// width. ``us_per_dependency`` is the cost of cycle 2 alone.
TEST_CASE("mesh_: an instance that reads many others settles in linear time",
          "[.][mesh-scaling]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  using Group = TSD<Str, TS<Int>>;

  const auto group_of = [](Int first, Int count, Int removed) {
    MapBuilder modified{TypeRegistry::instance().scalar_type<Str>(),
                        TypeRegistry::instance().scalar_type<Int>()};
    for (Int key = first; key < first + count; ++key) {
      modified.set_item(Str{std::to_string(key)}, key);
    }
    const auto empty_delta = dict_delta<Str, TS<Int>>({});
    SetBuilder gone{TypeRegistry::instance().scalar_type<Str>()};
    for (Int key = 1; key <= removed; ++key) { gone.insert(Str{std::to_string(key)}); }
    BundleBuilder delta{ValuePlanFactory::instance().type_for(empty_delta.schema())};
    delta.set("removed", gone.build());
    delta.set("modified", modified.build());
    return delta.build();
  };

  const Int reader = -1, wide = -2;
  const auto no_base = [](Int) { return std::optional<Value>{}; };
  const auto run = [&](std::string_view shape, bool leaves_exist, auto cycle1, auto cycle2,
                       auto later_base) {
    for (const Int width : {Int{250}, Int{500}, Int{1000}, Int{2000}}) {
      std::vector<Int> requested{reader, wide};
      if (leaves_exist) {
        for (Int key = 1; key <= 2 * width; ++key) { requested.push_back(key); }
      }
      SetBuilder added{TypeRegistry::instance().scalar_type<Int>()};
      for (const Int key : requested) { added.insert(key); }
      const auto empty_keys = set_delta<Int>({}, {});
      BundleBuilder keys{ValuePlanFactory::instance().type_for(empty_keys.schema())};
      keys.set("removed", Value{empty_keys.as_bundle().at("removed")});
      keys.set("added", added.build());
      const Value key_delta = keys.build();

      auto base = values<Value>(dict_delta<Int, TS<Int>>({{reader, 1}, {wide, 1}}), none);
      if (auto later = later_base(width); later.has_value()) { base[1] = std::move(*later); }

      WallClockProbe::ticks.clear();
      const auto result = eval_node<KeyedMapInMeshG>(
          base,
          values<Value>(cycle1(width), cycle2(width)),
          values<Value>(key_delta, none));
      REQUIRE(result.size() == 2);
      REQUIRE(result[1].has_value());
      // Two for the group before the mesh and two for its result after it, in
      // each cycle.
      const auto &ticks = WallClockProbe::ticks;
      REQUIRE(ticks.size() == 8);
      std::cout << "mesh_wide shape=" << shape << " width=" << width
                << " us_per_dependency="
                << std::chrono::duration<double, std::micro>(ticks[6] - ticks[5]).count() /
                       static_cast<double>(width)
                << '\n';
    }
  };

  const auto one = [&](Int key, Value group) {
    return dict_delta<Int, Group>({{key, std::move(group)}});
  };
  SECTION("another instance moves onto it") {
    run("reader_moves", true,
        [&](Int width) { return one(wide, group_of(1, width, 0)); },
        [&](Int) { return one(reader, dict_delta<Str, TS<Int>>({{"p"s, wide}})); },
        no_base);
  }
  SECTION("it starts to read them") {
    run("reads_existing", true,
        [&](Int) { return one(wide, group_of(1, 1, 0)); },
        [&](Int width) { return one(wide, group_of(2, width, 0)); },
        no_base);
  }
  SECTION("it replaces all of them") {
    run("replaces", true,
        [&](Int width) { return one(wide, group_of(1, width, 0)); },
        [&](Int width) { return one(wide, group_of(width + 1, width, width)); },
        no_base);
  }
  // Every other new one has ticked and settled before the reader asks for it.
  // The rest are idle, so the reader waits for each of those in turn.
  SECTION("it moves each of its links to another, settled and idle in turn") {
    const auto links = [](Int width, Int offset) {
      std::map<Str, Int> items;
      for (Int key = 1; key <= width; ++key) {
        items[std::to_string(1'000'000 + key)] = key + offset;
      }
      return static_node_detail::build_dict_delta<Str, TS<Int>>(items, {});
    };
    run("moves_links", true, [&](Int width) { return one(wide, links(width, 0)); },
        [&](Int width) { return one(wide, links(width, width)); },
        [](Int width) {
          std::map<Int, Int> ticks;
          for (Int key = 1; key <= width; key += 2) { ticks[width + key] = 1; }
          return std::optional<Value>{
              static_node_detail::build_dict_delta<Int, TS<Int>>(ticks, {})};
        });
  }
  SECTION("its links all read one key, and move to another") {
    const auto links = [](Int width, Int target) {
      std::map<Str, Int> items;
      for (Int key = 1; key <= width; ++key) { items[std::to_string(1'000'000 + key)] = target; }
      return static_node_detail::build_dict_delta<Str, TS<Int>>(items, {});
    };
    run("shares_key", true, [&](Int width) { return one(wide, links(width, 1)); },
        [&](Int width) { return one(wide, links(width, 2)); }, no_base);
  }
  SECTION("it creates them on demand") {
    run("creates", false,
        [&](Int) { return one(wide, group_of(1, 1, 0)); },
        [&](Int width) { return one(wide, group_of(2, width, 0)); },
        no_base);
  }
}

// The same with a chain as deep as the reader is wide, evaluated in the same
// cycle. The chain unwinds one instance at a time, in turn with the reader's
// dependencies, so work that repeats for one on every step of the other costs
// the square of the size.
TEST_CASE("mesh_: a deep chain beside an instance that reads many others settles "
          "in linear time",
          "[.][mesh-scaling]") {
  using namespace hgraph;
  stdlib::register_standard_operators();
  using Group = TSD<Str, TS<Int>>;
  using IntItems = std::map<Int, Int>;
  using GroupItems = std::map<Int, Value>;
  const Int reader = -1, wide = -2, created = -3, chain = 1'000'000;

  const auto reads = [](Int key) { return dict_delta<Str, TS<Int>>({{"p"s, key}}); };
  const auto ints = [](const IntItems &items) {
    return static_node_detail::build_dict_delta<Int, TS<Int>>(items, {});
  };
  const auto groups = [](const GroupItems &items) {
    return static_node_detail::build_dict_delta<Int, Group>(items, {});
  };
  // Keys 1 to ``size`` are what ``wide`` reads. ``chain + 1`` reads key 1, and
  // each later one reads the one before it.
  const auto run = [&](std::string_view shape, auto later_base, auto later_groups) {
    for (const Int size : {Int{250}, Int{500}, Int{1000}, Int{2000}}) {
      IntItems base{{reader, 1}, {wide, 1}, {created, 5}};
      GroupItems group;
      std::map<Str, Int> leaves;
      SetBuilder added{TypeRegistry::instance().scalar_type<Int>()};
      added.insert(reader);
      added.insert(wide);
      for (Int index = 1; index <= size; ++index) {
        base[index] = 1;
        base[chain + index] = 1;
        leaves[Str{std::to_string(index)}] = index;
        group.emplace(chain + index, reads(index == 1 ? Int{1} : chain + index - 1));
        added.insert(index);
        added.insert(chain + index);
      }
      group.emplace(wide, static_node_detail::build_dict_delta<Str, TS<Int>>(leaves, {}));
      const auto empty_keys = set_delta<Int>({}, {});
      BundleBuilder keys{ValuePlanFactory::instance().type_for(empty_keys.schema())};
      keys.set("removed", Value{empty_keys.as_bundle().at("removed")});
      keys.set("added", added.build());

      WallClockProbe::ticks.clear();
      const auto result = eval_node<KeyedMapInMeshG>(
          values<Value>(ints(base), ints({{chain + size, 2}}), ints(later_base(size))),
          values<Value>(groups(group), none, groups(later_groups(size))),
          values<Value>(keys.build(), none, none));
      REQUIRE(result.size() == 3);
      REQUIRE(result[2].has_value());
      // The last cycle ends with two for the group and two for the result.
      const auto &ticks = WallClockProbe::ticks;
      REQUIRE(ticks.size() == 10);
      std::cout << "mesh_chain_and_wide shape=" << shape << " size=" << size
                << " us_per_instance="
                << std::chrono::duration<double, std::micro>(ticks[8] - ticks[7]).count() /
                       static_cast<double>(size)
                << '\n';
    }
  };

  // Cycle 2 ticks the top of the chain alone, so every other link is found idle
  // in it. Cycle 3 selects the top again.
  SECTION("the chain expands at its base as a reader moves onto the wide instance") {
    run("expanding_chain", [&](Int size) { return IntItems{{chain + size, 3}}; },
        [&](Int) {
          return GroupItems{{reader, reads(wide)}, {chain + 1, reads(created)}};
        });
  }
  SECTION("only the base of the chain is selected") {
    run("base_ticks", [&](Int) { return IntItems{{chain + 1, 3}}; },
        [&](Int) { return GroupItems{{reader, reads(1)}}; });
  }
  // The wide instance and all it reads are found idle in the first pass, and the
  // chain then takes a pass for each link.
  SECTION("the base of the chain ticks as a reader moves onto the wide instance") {
    run("base_ticks_beside_idle", [&](Int) { return IntItems{{chain + 1, 3}}; },
        [&](Int) { return GroupItems{{reader, reads(wide)}}; });
  }
}
