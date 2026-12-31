// The runtime, type-erased delta machinery `capture_delta(const TSInputView&)
// -> Value` / `apply_delta(const TSOutputView&, const ValueView&)` —
// schema-as-data, dispatched through the live endpoint's TSDataOps table. This
// suite drives them directly through hand-authored probe source/sink nodes and
// shows the cycle-aligned buffers round-trip identically (against the canonical
// delta builders) for TS / SIGNAL / TSS / TSD / TSL / TSB / TSW.

#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/lib/std/operators/impl/record_replay_memory_impl.h>
#include <hgraph/lib/std/operators/higher_order.h>
#include <hgraph/lib/std/operators/registration.h>
#include <hgraph/lib/std/operators/stream.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/record_replay.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/runtime/registry_snapshot.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/ts_data/checkpoint.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/output_mutation.h>
#include <hgraph/types/utils/counted_mutex.h>
#include <hgraph/types/utils/key_slot_store.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/binary_codec.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <array>
#include <concepts>
#include <cstdint>
#include <map>
#include <set>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

namespace {
using namespace hgraph;
using namespace hgraph::testing; // none,
                                 // make_buffer/make_any/empty_any/cycle_offset,
                                 // set_replay_*, get_recorded_*
using Quote = TSB<"DeltaQuote", Field<"bid", TS<Int>>, Field<"ask", TS<Int>>>;
using QuoteWithSet =
    TSB<"DeltaQuoteWithSet", Field<"levels", TSS<Int>>, Field<"last", TS<Int>>>;

// The erased free functions take the base TSInputView / TSOutputView. A typed
// `In<Name,S>` reaches it uniformly via `base()`; a typed `Out<S>` is the base
// itself only for the scalar case (`Out<TS<T>> : TSOutputView`), while the
// container outputs compose one (reached via `base()`). (Phase 2's `Out<TsVar>`
// *is* a TSOutputView, so this asymmetry disappears for the real erased nodes.)
template <typename S> const TSOutputView &out_view(const Out<S> &out) {
  if constexpr (std::is_base_of_v<TSOutputView, Out<S>>) {
    return out;
  } else {
    return out.base();
  }
}

// A `record` clone whose eval captures the per-cycle delta with the runtime
// `capture_delta` instead of `ts_delta<S>::capture`. `ts` (an In<"ts", S>)
// slices to the erased `TSInputView` the function takes.
template <typename S> struct ProbeRecord {
  static constexpr auto name = "ts_delta_probe_record";
  static void start(Scalar<"key", Str> key, GlobalStateView gs) {
    gs.set(key.value(), make_buffer());
  }
  static void eval(In<"ts", S> ts, Scalar<"key", Str> key, GlobalStateView gs,
                   DateTime now) {
    const std::size_t offset = cycle_offset(now);
    const ValueView buffer = gs.get(key.value());
    auto list = buffer.as_list();
    std::size_t size = list.size();
    auto mutation = list.begin_mutation();
    while (size < offset) {
      mutation.push_back(empty_any().view());
      ++size;
    }
    mutation.push_back(make_any(capture_delta(ts.base())).view());
  }
};

// Capture a canonical full-state delta on each input tick. This is the
// transport snapshot form: fields that did not tick in the current cycle are
// still represented from their current values.
template <typename S> struct ProbeCurrentRecord {
  static constexpr auto name = "ts_delta_probe_current_record";
  static void start(Scalar<"key", Str> key, GlobalStateView gs) {
    gs.set(key.value(), make_buffer());
  }
  static void eval(In<"ts", S> ts, Scalar<"key", Str> key, GlobalStateView gs,
                   DateTime now) {
    const std::size_t offset = cycle_offset(now);
    auto list = gs.get(key.value()).as_list();
    auto mutation = list.begin_mutation();
    std::size_t size = list.size();
    while (size < offset) {
      mutation.push_back(empty_any().view());
      ++size;
    }
    mutation.push_back(make_any(capture_current_delta(ts.base())).view());
  }
};

// A `replay` clone whose eval re-creates ticks with the runtime `apply_delta`
// instead of `ts_delta<S>::apply`. `out` (an Out<S>) slices to the erased
// `TSOutputView` the function takes.
template <typename S> struct ProbeReplay {
  static constexpr auto name = "ts_delta_probe_replay";
  static constexpr bool schedule_on_start = true;
  static void eval(Scalar<"key", Str> key, GlobalStateView gs,
                   NodeScheduler sched, State<Int> index, Out<S> out) {
    const ValueView buffer = gs.get(key.value());
    if (!buffer.valid()) {
      return;
    }
    const auto list = buffer.as_list();
    const Int i = index.get();
    const std::size_t size = list.size();
    if (i >= Int{0} && static_cast<std::size_t>(i) < size) {
      const auto element = list.at(static_cast<std::size_t>(i)).as_any();
      if (element.has_value()) {
        apply_delta(out_view(out), element.get());
      }
    }
    const Int next = i + Int{1};
    index.set(next);
    if (next >= Int{0} && static_cast<std::size_t>(next) < size) {
      sched.schedule(MIN_TD);
    }
  }
};

// capture parity: replay (ts_delta::apply) -> ProbeRecord (capture_delta).
template <typename S> struct CaptureGraph {
  static constexpr auto name = "ts_delta_capture_graph";
  static void compose(Wiring &w) {
    auto src = wire<stdlib::replay_impl, S>(w, Str{"in"});
    wire<ProbeRecord<S>>(w, src, Str{"out"});
  }
};

// apply parity: ProbeReplay (apply_delta) -> record (ts_delta::capture).
template <typename S> struct ApplyGraph {
  static constexpr auto name = "ts_delta_apply_graph";
  static void compose(Wiring &w) {
    auto src = wire<ProbeReplay<S>>(w, Str{"in"});
    wire<stdlib::dense_record_impl>(w, src, Str{"out"});
  }
};

// both new functions: ProbeReplay (apply_delta) -> ProbeRecord (capture_delta).
template <typename S> struct RoundTripGraph {
  static constexpr auto name = "ts_delta_roundtrip_graph";
  static void compose(Wiring &w) {
    auto src = wire<ProbeReplay<S>>(w, Str{"in"});
    wire<ProbeRecord<S>>(w, src, Str{"out"});
  }
};

template <typename S> struct CurrentCaptureGraph {
  static constexpr auto name = "ts_delta_current_capture_graph";
  static void compose(Wiring &w) {
    auto src = wire<stdlib::replay_impl, S>(w, Str{"in"});
    wire<ProbeCurrentRecord<S>>(w, src, Str{"out"});
  }
};

template <typename Graph, typename Seed> auto run_graph(Seed seed) {
  GraphBuilder gb = build_graph<Graph>();
  seed(gb.global_state());
  GraphExecutorBuilder eb;
  eb.graph_builder(std::move(gb))
      .start_time(MIN_ST)
      .end_time(MIN_ST + TimeDelta{10});
  GraphExecutorValue ex = eb.make_executor();
  ex.view().run();
  return ex;
}

using HeldSamples = TSL<TS<Int>, 2>;
using HeldBook = TSD<Int, TS<Int>>;
struct HeldListSource {
  static constexpr auto name = "held_list_source";
  static void eval(In<"action", TS<Int>> action, Out<HeldSamples> out) {
    if (action.value() == 1) { out.set(0, Int{7}); out.set(1, Int{100}); }
    if (action.value() == 2) { invalidate(out, 0); }
    if (action.value() == 3) { out.set(0, Int{9}); }
  }
};
struct HeldMapSource {
  static constexpr auto name = "held_map_source";
  static void eval(In<"action", TS<Int>> action, Out<HeldBook> out) {
    if (action.value() == 1) { out.set(Int{1}, Int{7}); out.set(Int{2}, Int{100}); }
    if (action.value() == 2) { invalidate(out, Int{1}); }
    if (action.value() == 3) { out.set(Int{1}, Int{9}); }
  }
};
template <typename S> struct HeldCollectionObserver {
  static constexpr auto name = "held_collection_observer";
  static void eval(In<"step", TS<Int>>, In<"value", S, InputActivity::Passive, InputValidity::Unchecked> value,
                   Out<TS<Bool>> out) {
    const auto before = type_system_lock_count();
    Value snapshot{value.base().value()};
    REQUIRE(type_system_lock_count() == before);
    if constexpr (std::is_same_v<S, HeldSamples>) {
      REQUIRE(snapshot.view().as_list().size() == 2);
      REQUIRE(snapshot.view().as_list().at(1).checked_as<Int>() == 100);
      const bool live = snapshot.view().as_list().at(0).has_value();
      REQUIRE(live == value[0].valid());
      out.set(live);
    } else {
      Value key{Int{1}};
      REQUIRE(snapshot.view().as_map().contains(key.view()));
      const bool live = snapshot.view().as_map().at(key.view()).has_value();
      REQUIRE(live == value[Int{1}].valid());
      out.set(live);
    }
  }
};
template <typename Source, typename S> struct HeldCollectionGraph {
  static constexpr auto name = "held_collection_graph";
  static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> action, Port<TS<Int>> step) {
    return wire<HeldCollectionObserver<S>>(w, step, wire<Source>(w, action));
  }
};
template <typename Source, typename S> struct SampleHeldCollection {
  static Port<TS<Bool>> compose(Wiring &w, Port<TS<Int>> action, Port<TS<Int>> trigger, Port<TS<Int>> clock) {
    auto value = wire<Source>(w, action);
    auto sampled = wire<stdlib::sample>(w, trigger, value).template as<S>();
    return wire<HeldCollectionObserver<S>>(w, clock, sampled);
  }
};
// Retained and projected values have one semantic hash, including typed holes.
void check_held_hash_lookup(const ValueView &observed, const ValueView &retained) {
  REQUIRE(observed.equals(retained));
  REQUIRE(retained.equals(observed));
  CHECK(observed.hash() == retained.hash());
  KeySlotStore keys{retained.binding()};
  const auto inserted = keys.insert(retained);
  REQUIRE(inserted.inserted);
  CHECK(keys.find_slot(observed) == inserted.slot);
  CHECK_FALSE(keys.insert(observed).inserted);
  CHECK(keys.size() == 1);
}
} // namespace

TEST_CASE("public C++ wiring observes invalid collection children on an independent step", "[held-child-validity]") {
  const auto actions = values<Int>(1, none, 2, none, none, 3, none);
  const auto steps = values<Int>(none, 1, none, 1, 1, none, 1);
  const auto expected = values<Bool>(none, true, none, false, false, none, true);
  CHECK_OUTPUT((eval_node<HeldCollectionGraph<HeldListSource, HeldSamples>>(actions, steps)), expected);
  CHECK_OUTPUT((eval_node<HeldCollectionGraph<HeldMapSource, HeldBook>>(actions, steps)), expected);
}

TEST_CASE("Sampling lists and dictionaries holds child validity until the next trigger") {
  stdlib::register_standard_operators();
  const auto actions = values<Int>(1, 2, none, 3, none);
  const auto triggers = values<Int>(1, none, 2, none, 3);
  const auto clock = values<Int>(0, 1, 2, 3, 4);
  const auto expected = values<Bool>(true, true, false, false, true);
  CHECK_OUTPUT((eval_node<SampleHeldCollection<HeldMapSource, HeldBook>>(actions, triggers, clock)), expected);
  CHECK_OUTPUT((eval_node<SampleHeldCollection<HeldListSource, HeldSamples>>(actions, triggers, clock)), expected);
}

TEST_CASE("TSData realizations select a non-missing current-state policy") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::array schemas{
      schema_descriptor<TS<Int>>::ts_meta(),
      schema_descriptor<TSS<Int>>::ts_meta(),
      schema_descriptor<TSD<Int, TS<Int>>>::ts_meta(),
      schema_descriptor<TSL<TS<Int>, 2>>::ts_meta(),
      schema_descriptor<TSL<TS<Int>>>::ts_meta(),
      schema_descriptor<TSW<Int, 3, 1>>::ts_meta(),
      schema_descriptor<Quote>::ts_meta(),
      schema_descriptor<REF<TS<Int>>>::ts_meta(),
      schema_descriptor<SIGNAL>::ts_meta(),
  };

  for (const auto *schema : schemas) {
    CAPTURE(schema->name());
    const auto type = TSDataPlanFactory::instance().data_type_for(schema);
    REQUIRE(type);
    REQUIRE(type.ops_ref().current_state_ops != nullptr);
    REQUIRE(type.ops_ref().current_state_ops !=
            &ts_current_state_detail::missing_current_state_ops());
  }
}

struct PublishGrowingList {
  static void eval(In<"whole", TS<Bool>> whole, Out<TSL<TS<Int>>> out) {
    if (whole.value()) {
      auto empty = ListBuilder{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())}.build();
      apply_current_value(out.base(), empty.view());
    } else {
      out.resize(0);
    }
  }
};

struct GrowingListIdentity {
  static Port<TSL<TS<Int>>> compose(Wiring &, Port<TSL<TS<Int>>> items) { return items; }
};

TEST_CASE("whole and sparse zero-length growing list writes initialize once") {
  auto empty = dynamic_list_delta<TS<Int>>({});
  auto zero = dynamic_list_delta<TS<Int>>({}, {}, 0);
  CHECK_OUTPUT(eval_node<PublishGrowingList>(values<Bool>(true, false, true, true)),
               values<Value>(empty, none, none, none));
  // Raw C++ replay inputs are authored edits. They have no observed-event provenance.
  CHECK_OUTPUT(eval_node<GrowingListIdentity>(values<Value>(zero, empty, zero)),
               values<Value>(empty, none, none));
}

TEST_CASE("owned lists derive validity from live positions and a published zero-length growing extent") {
  using Growing = TSL<TS<Int>>;
  TSOutput growing{schema_descriptor<Growing>::ts_meta()};
  const auto zero = dynamic_list_delta<TS<Int>>({}, {}, 0);
  auto first = growing.view(MIN_ST);
  CHECK_FALSE(first.valid());
  apply_delta(first, zero.view());
  CHECK(first.valid());
  CHECK(first.all_valid());
  CHECK(first.modified());
  auto second = growing.view(MIN_ST + MIN_TD);
  apply_delta(second, zero.view());
  CHECK_FALSE(second.modified());

  const auto empty = ListBuilder{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())}.build();
  for (Int step : {2, 3}) {
    auto view = growing.view(MIN_ST + step * MIN_TD);
    apply_current_value(view, empty.view());
    CHECK(view.valid());
    CHECK(view.all_valid());
    CHECK_FALSE(view.modified());
    CHECK(view.last_modified_time() == MIN_ST);
    CHECK_FALSE(view.as_list().size_modified().has_value());
  }
  auto sized = growing.view(MIN_ST + 4 * MIN_TD);
  auto list = sized.as_list();
  list.resize(2);
  CHECK(list.size() == 2);
  CHECK_FALSE(sized.valid());
  CHECK_FALSE(sized.modified());
  CHECK(sized.last_modified_time() == MIN_DT);
  CHECK_FALSE(sized.value().has_value());
  CHECK_FALSE(sized.delta_value().has_value());
  CHECK(list.size_modified() == 2);
  CHECK_FALSE(sized.all_valid());
  CHECK_FALSE(list.at(0).valid());
  CHECK_FALSE(list.at(1).valid());

  auto check_clear = [](TSOutput &owner) {
    auto filled = owner.view(MIN_ST + 5 * MIN_TD);
    apply_delta(filled, list_delta<TS<Int>>({10, 20}).view());
    REQUIRE(filled.all_valid());
    auto cleared = owner.view(MIN_ST + 6 * MIN_TD);
    apply_delta(cleared, dynamic_list_delta<TS<Int>>({}, {0, 1}).view());
    auto positions = cleared.as_list();
    CHECK_FALSE(cleared.valid());
    CHECK_FALSE(cleared.modified());
    CHECK(cleared.last_modified_time() == MIN_DT);
    CHECK_FALSE(cleared.value().has_value());
    CHECK_FALSE(cleared.delta_value().has_value());
    CHECK_FALSE(cleared.all_valid());
    CHECK(positions.size() == 2);
    CHECK_FALSE(positions.at(0).valid());
    CHECK_FALSE(positions.at(1).valid());
    auto removed = positions.removed_positions();
    CHECK(std::vector<std::size_t>(removed.begin(), removed.end()) == std::vector<std::size_t>{0, 1});
  };
  check_clear(growing);
  TSOutput fixed{schema_descriptor<TSL<TS<Int>, 2>>::ts_meta()};
  check_clear(fixed);
  auto restored = fixed.view(MIN_ST + 7 * MIN_TD);
  apply_delta(restored, list_delta<TS<Int>>({{1, 4}}).view());
  CHECK(restored.valid());
  CHECK_FALSE(restored.all_valid());
  CHECK(restored.modified());
  CHECK(restored.last_modified_time() == restored.evaluation_time());

  auto shrunk = growing.view(MIN_ST + 7 * MIN_TD);
  apply_current_value(shrunk, empty.view());
  auto final = shrunk.as_list();
  CHECK(shrunk.valid());
  CHECK(shrunk.all_valid());
  CHECK(final.size_modified() == 0);
  auto removed = final.removed_indices();
  CHECK(std::vector<std::size_t>(removed.begin(), removed.end()) == std::vector<std::size_t>{0, 1});
}

TEST_CASE("owned list vacancy follows same-cycle child rewrites and checkpoint restores") {
  auto &registry = TypeRegistry::instance();
  const auto *scalar = schema_descriptor<TS<Int>>::ts_meta();
  for (const auto *schema : {registry.tsl(scalar, 8), registry.tsl(scalar)}) {
    TSOutput owner{schema};
    auto root = owner.view(MIN_ST);
    auto list = root.as_list();
    if (schema->is_unbounded_tsl()) { list.resize(8); }
    CHECK_FALSE(root.valid());
    auto tail = list.at(7);
    apply_delta(tail, Value{Int{7}}.view());
    CHECK(root.valid());
    REQUIRE(tail.begin_mutation(MIN_ST).invalidate());
    CHECK_FALSE(root.valid());
    CHECK_FALSE(root.modified());
    apply_delta(list.at(4), Value{Int{4}}.view());
    CHECK(root.valid());
    CHECK(root.modified());

    // Restoring into fresh storage is silent and builds validity from held
    // children, including a sparse slot away from the beginning of the list.
    TSOutput restored{schema};
    auto read = restored.view(MIN_ST + MIN_TD);
    CHECK_FALSE(read.valid());
    restore_ts_checkpoint(read.data_view(), capture_ts_checkpoint(root.data_view()));
    CHECK(read.valid());
    CHECK_FALSE(read.all_valid());
    CHECK_FALSE(read.modified());
    CHECK(read.last_modified_time() == MIN_ST);
    auto restored_list = read.as_list();
    REQUIRE(restored_list.at(4).begin_mutation(read.evaluation_time()).invalidate());
    CHECK_FALSE(read.valid());
    CHECK(read.last_modified_time() == MIN_DT);
  }
}

TEST_CASE("held collection observations preserve invalid child holes", "[held-child-validity]") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  SECTION("fixed list retains positions without retained invalid payloads") {
    using Samples = TSL<TS<Int>, 2>;
    TSOutput source{schema_descriptor<Samples>::ts_meta()};
    Value initial = list_delta<TS<Int>>({{0, 7}, {1, 100}});
    apply_delta(source.view(MIN_ST), initial.view());
    const auto next = MIN_ST + MIN_TD;
    auto output = source.view(next);
    auto samples = output.as_list();
    auto first = samples.at(0);
    REQUIRE(first.begin_mutation(next).invalidate());
    REQUIRE_FALSE(first.valid());
    REQUIRE(output.valid());
    const auto observed = output.value();
    REQUIRE(observed.as_indexed_view().size() == 2);
    REQUIRE_FALSE(observed.as_indexed_view().at(0).has_value());
    REQUIRE(observed.as_indexed_view().at(1).checked_as<Int>() == 100);
    Value retained{observed};
    check_held_hash_lookup(observed, retained.view());
    REQUIRE_FALSE(retained.view().as_indexed_view().at(0).has_value());
    REQUIRE(retained.view().as_indexed_view().at(1).checked_as<Int>() == 100);
    REQUIRE(retained.schema() == observed.schema());
    Value replacement{Int{9}};
    REQUIRE(first.begin_mutation(next + MIN_TD).copy_value_from(replacement.view()));
    REQUIRE_FALSE(retained.view().as_indexed_view().at(0).has_value());
  }
  SECTION("growing list retains live positions and their holes") {
    using Samples = TSL<TS<Int>>;
    TSOutput source{schema_descriptor<Samples>::ts_meta()};
    Value initial = dynamic_list_delta<TS<Int>>({{0, 7}, {1, 100}});
    apply_delta(source.view(MIN_ST), initial.view());
    const auto next = MIN_ST + MIN_TD;
    auto output = source.view(next);
    auto samples = output.as_list();
    auto first = samples.at(0);
    REQUIRE(first.begin_mutation(next).invalidate());
    REQUIRE(output.valid());
    const auto observed = output.value();
    REQUIRE(observed.as_list().size() == 2);
    REQUIRE_FALSE(observed.as_list().at(0).has_value());
    Value retained{observed};
    check_held_hash_lookup(observed, retained.view());
    REQUIRE(retained.schema() == observed.schema());
    REQUIRE_FALSE(retained.view().as_list().at(0).has_value());
    REQUIRE(retained.view().as_list().at(1).checked_as<Int>() == 100);
  }
  SECTION("map retains invalid live membership as a hole") {
    using Book = TSD<Int, TS<Int>>;
    TSOutput source{schema_descriptor<Book>::ts_meta()};
    Value initial = dict_delta<Int, TS<Int>>({{1, 7}, {2, 100}});
    apply_delta(source.view(MIN_ST), initial.view());
    const auto next = MIN_ST + MIN_TD;
    auto output = source.view(next);
    Value key{Int{1}};
    auto first = output.as_dict().at(key.view());
    REQUIRE(first.begin_mutation(next).invalidate());
    REQUIRE_FALSE(first.valid());
    REQUIRE(output.valid());
    const auto observed = output.value();
    REQUIRE(observed.as_map().contains(key.view()));
    REQUIRE_FALSE(observed.as_map().at(key.view()).has_value());
    Value retained{observed};
    check_held_hash_lookup(observed, retained.view());
    REQUIRE(retained.view().as_map().contains(key.view()));
    REQUIRE_FALSE(retained.view().as_map().at(key.view()).has_value());
    REQUIRE(retained.schema() == observed.schema());
    const auto capture_before = type_system_lock_count();
    const auto before = runtime_registry_snapshot();
    const auto capture_cost = before.type_system_lock_acquisitions - capture_before;
    for (int repeat = 0; repeat < 10; ++repeat) {
      Value repeated{observed};
      REQUIRE_FALSE(repeated.view().as_map().at(key.view()).has_value());
    }
    REQUIRE(type_system_lock_count() == before.type_system_lock_acquisitions);
    const auto after = runtime_registry_snapshot();
    // Registry snapshot capture itself acquires cold-path registry locks.
    REQUIRE(after.type_system_lock_acquisitions - before.type_system_lock_acquisitions == capture_cost);
    REQUIRE(after.type_records == before.type_records);
    Value absent{Int{3}};
    REQUIRE_THROWS_AS(observed.as_map().at(absent.view()), std::out_of_range);
    Value sibling{Int{2}};
    REQUIRE(retained.view().as_map().at(sibling.view()).checked_as<Int>() == 100);
    Value replacement{Int{9}};
    REQUIRE(first.begin_mutation(next + MIN_TD).copy_value_from(replacement.view()));
    REQUIRE_FALSE(retained.view().as_map().at(key.view()).has_value());
  }
}

TEST_CASE("held collection retention keeps nested fixed-list holes", "[held-child-validity]") {
  using Child = TSL<TS<Int>, 2>;
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const auto partial = list_delta<TS<Int>>({{0, 7}});
  const auto full = list_delta<TS<Int>>({{0, 100}, {1, 200}});
  SECTION("fixed list child") {
    using Outer = TSL<Child, 2>;
    TSOutput source{schema_descriptor<Outer>::ts_meta()};
    const auto initial = list_delta<Child>({{0, partial}, {1, full}});
    apply_delta(source.view(MIN_ST), initial.view());
    const auto observed = source.view(MIN_ST).value();
    Value snapshot{observed};
    check_held_hash_lookup(observed, snapshot.view());
    const auto nested = snapshot.view().as_list().at(0).as_list();
    REQUIRE(nested.at(0).checked_as<Int>() == 7);
    REQUIRE_FALSE(nested.at(1).has_value());
    REQUIRE(snapshot.view().as_list().at(1).as_list().at(1).checked_as<Int>() == 200);
    auto output = source.view(MIN_ST + MIN_TD);
    auto list = output.as_list();
    auto first = list.at(0);
    REQUIRE(first.begin_mutation(MIN_ST + MIN_TD).invalidate());
    REQUIRE_FALSE(output.value().as_list().at(0).has_value());
    REQUIRE(nested.at(0).checked_as<Int>() == 7);
    REQUIRE_FALSE(nested.at(1).has_value());
  }
  SECTION("growing list child") {
    using Outer = TSL<Child>;
    TSOutput source{schema_descriptor<Outer>::ts_meta()};
    const auto initial = dynamic_list_delta<Child>({{0, partial}, {1, full}});
    apply_delta(source.view(MIN_ST), initial.view());
    const auto observed = source.view(MIN_ST).value();
    Value snapshot{observed};
    check_held_hash_lookup(observed, snapshot.view());
    REQUIRE_FALSE(snapshot.view().as_list().at(0).as_list().at(1).has_value());
  }
  SECTION("dictionary member") {
    using Outer = TSD<Int, Child>;
    TSOutput source{schema_descriptor<Outer>::ts_meta()};
    const auto initial = dict_delta<Int, Child>({{1, partial}, {2, full}});
    apply_delta(source.view(MIN_ST), initial.view());
    const auto observed = source.view(MIN_ST).value();
    Value snapshot{observed};
    check_held_hash_lookup(observed, snapshot.view());
    Value key{Int{1}};
    const auto nested = snapshot.view().as_map().at(key.view()).as_list();
    REQUIRE(nested.at(0).checked_as<Int>() == 7);
    REQUIRE_FALSE(nested.at(1).has_value());
    auto output = source.view(MIN_ST + MIN_TD);
    auto first = output.as_dict().at(key.view());
    REQUIRE(first.begin_mutation(MIN_ST + MIN_TD).invalidate());
    REQUIRE(output.value().as_map().contains(key.view()));
    REQUIRE_FALSE(output.value().as_map().at(key.view()).has_value());
    REQUIRE(nested.at(0).checked_as<Int>() == 7);
    REQUIRE_FALSE(nested.at(1).has_value());
  }
}

TEST_CASE("A retained bundle value sees a withdrawal through its source field") {
  const auto *schema = schema_descriptor<Quote>::ts_meta();
  TSOutput source{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));
  apply_delta(source.view(MIN_ST), tsb_delta<Quote>(7, 42).view());
  Value before{input.view(nullptr, MIN_ST).value()};
  const auto now = MIN_ST + MIN_TD;
  auto current = source.view(now);
  auto fields = current.as_bundle();
  auto bid = fields.at(0);
  REQUIRE(bid.begin_mutation(now).invalidate());
  Value after{input.view(nullptr, now).value()};
  CHECK_FALSE(after.view().as_bundle().at("bid").has_value());
  CHECK(after.view().as_bundle().at("ask").checked_as<Int>() == 42);
  CHECK(before.view().as_bundle().at("bid").checked_as<Int>() == 7);
}

TEST_CASE("current-state reconciliation preserves fixed-structure child validity") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const auto *schema = schema_descriptor<Quote>::ts_meta();
  TSOutput source{schema};
  TSOutput target{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(
      *schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));

  Value first = tsb_delta<Quote>(1, std::nullopt);
  apply_delta(source.view(MIN_ST), first.view());
  reconcile_current_state(
      target.view(MIN_ST), input.view(nullptr, MIN_ST),
      TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false});

  auto initial_view = target.view(MIN_ST);
  auto initial = initial_view.as_bundle();
  REQUIRE(initial.at(0).valid());
  REQUIRE(initial.at(0).value().checked_as<Int>() == 1);
  REQUIRE_FALSE(initial.at(1).valid());

  const DateTime t2 = MIN_ST + MIN_TD;
  Value second = tsb_delta<Quote>(std::nullopt, 2);
  apply_delta(source.view(t2), second.view());
  reconcile_current_state(
      target.view(t2), input.view(nullptr, t2),
      TSCurrentReconcileOptions{TSCurrentReconcileScope::Incremental, false});
  auto updated_view = target.view(t2);
  auto updated = updated_view.as_bundle();
  REQUIRE(updated.at(0).value().checked_as<Int>() == 1);
  REQUIRE(updated.at(1).value().checked_as<Int>() == 2);

  const DateTime t3 = t2 + MIN_TD;
  {
    auto source_view = source.view(t3);
    auto source_bundle = source_view.as_bundle();
    auto child = source_bundle.at(0);
    auto mutation = child.begin_mutation(t3);
    REQUIRE(mutation.invalidate());
  }
  reconcile_current_state(
      target.view(t3), input.view(nullptr, t3),
      TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false});
  auto invalidated_view = target.view(t3);
  auto invalidated = invalidated_view.as_bundle();
  REQUIRE_FALSE(invalidated.at(0).valid());
  REQUIRE(invalidated.at(1).value().checked_as<Int>() == 2);

  const DateTime t4 = t3 + MIN_TD;
  reconcile_current_state(
      target.view(t4), input.view(nullptr, t4),
      TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false});
  REQUIRE_FALSE(target.view(t4).modified());
}

TEST_CASE("current-state reconciliation rejects incompatible TS topology") {
  auto &registry = TypeRegistry::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *text = registry.register_scalar<Str>("str");
  const auto *list_value = registry.list(integer);
  const auto *atomic_list = registry.ts(list_value);
  const auto *structural_list = registry.tsl(registry.ts(integer));

  // These expose the same Python/current-value shape, but one is an atomic
  // TS[List[Int]] and the other is an indexed TSL[TS[Int]]. Dispatching the
  // target's indexed strategy over the atomic source is never valid.
  REQUIRE(atomic_list->value_schema == structural_list->value_schema);
  TSOutput atomic_source{atomic_list};
  TSOutput list_target{structural_list};
  REQUIRE_THROWS_AS(
      reconcile_current_state(
          list_target.view(MIN_ST), atomic_source.data_view(),
          TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false}),
      std::invalid_argument);

  // The same distinction must be preserved recursively when the mismatched
  // child topology is hidden below an otherwise-compatible TSD root.
  const auto *atomic_dict = registry.tsd(text, atomic_list);
  const auto *structural_dict = registry.tsd(text, structural_list);
  REQUIRE(atomic_dict->value_schema == structural_dict->value_schema);
  TSOutput nested_source{atomic_dict};
  TSOutput nested_target{structural_dict};
  REQUIRE_THROWS_AS(
      reconcile_current_state(
          nested_target.view(MIN_ST), nested_source.data_view(),
          TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false}),
      std::invalid_argument);
}

TEST_CASE("full current-state reconciliation truncates a dynamic TSL to the source") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  using DynamicList = TSL<TS<Int>>;
  const auto *schema = schema_descriptor<DynamicList>::ts_meta();
  TSOutput source{schema};
  TSOutput target{schema};

  Value source_delta = dynamic_list_delta<TS<Int>>({{0, 1}});
  Value target_delta = dynamic_list_delta<TS<Int>>({{0, 10}, {1, 20}});
  apply_delta(source.view(MIN_ST), source_delta.view());
  apply_delta(target.view(MIN_ST), target_delta.view());

  // RFC 0031: a full reconciliation replaces the list, so a shorter source
  // truncates the target instead of being rejected.
  const DateTime next = MIN_ST + MIN_TD;
  reconcile_current_state(
      target.view(next), source.data_view(),
      TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false});

  auto target_view = target.view(next);
  auto reconciled = target_view.as_list();
  REQUIRE(reconciled.size() == 1);
  REQUIRE(reconciled.at(0).value().checked_as<Int>() == 1);
  REQUIRE(std::vector<std::size_t>(reconciled.removed_indices().begin(),
                                   reconciled.removed_indices().end()) ==
          std::vector<std::size_t>{1});
}

TEST_CASE("withdrawing the last fixed-list position preserves its structural edit without publishing an aggregate delta") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  using One = TSL<TS<Int>, 1>;
  const auto *schema = schema_descriptor<One>::ts_meta();
  TSOutput source{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(
      *schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));

  Value first = list_delta<TS<Int>>({{0, 1}});
  apply_delta(source.view(MIN_ST), first.view());

  const DateTime t2 = MIN_ST + MIN_TD;
  {
    auto source_view = source.view(t2);
    auto source_list = source_view.as_list();
    auto child = source_list.at(0);
    auto mutation = child.begin_mutation(t2);
    REQUIRE(mutation.invalidate());
  }
  auto source_input = input.view(nullptr, t2);
  REQUIRE_FALSE(source_input.modified());
  REQUIRE_FALSE(source_input.delta_value().has_value());
  Value delta = capture_delta(source_input);
  REQUIRE(delta.view().as_bundle().at("modified").as_map().empty());
  REQUIRE(delta.view().as_bundle().at("removed").as_set().contains(Value{Int{0}}.view()));
  REQUIRE_FALSE(delta_is_observable(source_input, delta.view()));
}

TEST_CASE(
    "ts_delta: capture_delta matches ts_delta<S>::capture for a scalar TS") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  auto ex = run_graph<CaptureGraph<TS<Int>>>([](const GlobalStateView &gs) {
    set_replay_values<Int>(gs, "in", {1, none, 3});
  });
  CHECK_OUTPUT(
      get_recorded_values<Int>(ex.view().graph().global_state(), "out"),
      {1, none, 3});
}

TEST_CASE("ts_delta: an input bound to an owned layout captures the output's value") {
  // A recursive field is laid out behind an owner (TS[Owned[Node]]) while a
  // consumer declares the logical type (TS[Node]); a storage category is a
  // layout detail, so the binding is legal and the capture must not refuse it.
  auto &registry = TypeRegistry::instance();
  auto &value_factory = ValuePlanFactory::instance();
  auto &ts_factory = TSDataPlanFactory::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *node = registry.bundle("TsDeltaOwnedNode", {{"value", integer}});
  const auto *ts_node = registry.ts(node);
  const auto *ts_owned_node = registry.ts(registry.owned(node));

  TSOutput output{ts_factory.output_type_for(ts_owned_node)};
  TSInput input{TSInputBuilderFactory::checked_builder_for(
      *ts_node, TSEndpointSchema::peered(ts_node))};
  input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));

  Value source{value_factory.type_for(registry.owned(node))};
  source.as_bundle().begin_mutation().at("value").checked_mutable_as<Int>() = 7;
  REQUIRE(output.view(MIN_ST).begin_mutation(MIN_ST).copy_value_from(source.view()));

  const Value captured = capture_delta(input.view(nullptr, MIN_ST));
  CHECK(captured.view().equals(source.view()));
  // The delta has the consumer's declared type, not the producer's storage:
  // a recorder typed from the input (List[Node]) accepts it.
  CHECK(captured.view().schema() == node);

  // An empty owner (a null allocation) has nothing to project: it crosses as
  // a typed null of the consumer's type.
  const Value empty{value_factory.type_for(registry.owned(node))};
  REQUIRE(output.view(MIN_ST + MIN_TD).begin_mutation(MIN_ST + MIN_TD).copy_value_from(empty.view()));
  const Value captured_empty = capture_delta(input.view(nullptr, MIN_ST + MIN_TD));
  CHECK(captured_empty.view().schema() == node);
}

TEST_CASE("ts_delta: atomic capture constructs an immutable canonical owner") {
  auto &registry = TypeRegistry::instance();
  auto &value_factory = ValuePlanFactory::instance();
  auto &ts_factory = TSDataPlanFactory::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *ts_integer = registry.ts(integer);
  const auto canonical = value_factory.type_for(integer);

  // Model a graph-local representation whose portable owner is immutable,
  // as with a realized Python-object hierarchy. The interned TypeRecords retain
  // pointers to these ops tables for the process lifetime, so give them static
  // storage matching production ValueOps tables.
  static ValueOps graph_ops{};
  static ValueOps owner_ops{};
  graph_ops = canonical.ops_ref();
  owner_ops = canonical.ops_ref();
  owner_ops.allows_mutation = false;
  const auto graph_binding =
      intern_value_type(*integer, canonical.checked_plan(), graph_ops);
  const auto owner_binding =
      intern_value_type(*integer, canonical.checked_plan(), owner_ops);
  register_value_owning_type(graph_binding, owner_binding);

  TSOutput output{
      ts_factory.output_type_for(ts_integer, graph_binding)};
  TSInput input{TSInputBuilderFactory::checked_builder_for(
      *ts_integer, TSEndpointSchema::peered(ts_integer))};
  input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));

  Value source{Int{42}};
  REQUIRE(output.view(MIN_ST)
              .begin_mutation(MIN_ST)
              .copy_value_from(source.view()));
  REQUIRE(input.view(nullptr, MIN_ST).value().binding() == graph_binding);
  REQUIRE_FALSE(owner_binding.ops_ref().can_begin_mutation());

  const Value captured = capture_delta(input.view(nullptr, MIN_ST));
  REQUIRE(captured.binding() == owner_binding);
  REQUIRE(*static_cast<const Int *>(captured.view().data()) == 42);
}

TEST_CASE("ts_delta: apply_delta matches ts_delta<S>::apply for a scalar TS") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  auto ex = run_graph<ApplyGraph<TS<Int>>>([](const GlobalStateView &gs) {
    set_replay_values<Int>(gs, "in", {4, none, 6});
  });
  CHECK_OUTPUT(
      get_recorded_values<Int>(ex.view().graph().global_state(), "out"),
      {4, none, 6});
}

TEST_CASE("ts_delta: capture/apply round-trip a TSS set delta") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{set_delta<Int>({1, 2}, {}),
                                                 set_delta<Int>({3}, {1}),
                                                 set_delta<Int>({}, {2, 3})};

  // capture parity
  auto cap = run_graph<CaptureGraph<TSS<Int>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(cap.view().graph().global_state(), "out"),
               {set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {1}),
                set_delta<Int>({}, {2, 3})});

  // apply parity
  auto app = run_graph<ApplyGraph<TSS<Int>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(app.view().graph().global_state(), "out"),
               {set_delta<Int>({1, 2}, {}), set_delta<Int>({3}, {1}),
                set_delta<Int>({}, {2, 3})});
}

TEST_CASE(
    "ts_delta: capture/apply round-trip a fixed-TSL-of-scalar list delta") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{
      list_delta<TS<Int>>({{0, 1}, {1, 2}}), list_delta<TS<Int>>({{0, 5}}),
      list_delta<TS<Int>>({{1, 9}})};

  // both new functions together: ProbeReplay -> ProbeRecord must reproduce the
  // input.
  auto rt = run_graph<RoundTripGraph<TSL<TS<Int>, 2>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(rt.view().graph().global_state(), "out"),
               {list_delta<TS<Int>>({{0, 1}, {1, 2}}),
                list_delta<TS<Int>>({{0, 5}}), list_delta<TS<Int>>({{1, 9}})});
}

TEST_CASE(
    "ts_delta: capture/apply round-trip a dynamic TSL-of-scalar list delta") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{
      dynamic_list_delta<TS<Int>>({{0, 1}}),
      dynamic_list_delta<TS<Int>>({{0, 5}, {1, 9}}),
      dynamic_list_delta<TS<Int>>({{1, 11}}),
  };

  auto rt = run_graph<RoundTripGraph<TSL<TS<Int>>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(rt.view().graph().global_state(), "out"),
               {dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1),
                dynamic_list_delta<TS<Int>>({{0, 5}, {1, 9}}, {}, 2),
                dynamic_list_delta<TS<Int>>({{1, 11}})});
}

TEST_CASE(
    "ts_delta: capture/apply round-trip a dynamic TSL truncation") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  // Grow to three, truncate to one (also modifying the survivor), then grow
  // back. A captured truncation must replay to the same length (RFC 0031).
  const std::vector<std::optional<Value>> deltas{
      dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}),
      dynamic_list_delta<TS<Int>>({{0, 7}}, {1, 2}, 1),
      dynamic_list_delta<TS<Int>>({{1, 8}}),
  };

  auto rt = run_graph<RoundTripGraph<TSL<TS<Int>>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(rt.view().graph().global_state(), "out"),
               {dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3),
                dynamic_list_delta<TS<Int>>({{0, 7}}, {1, 2}, 1),
                dynamic_list_delta<TS<Int>>({{1, 8}}, {}, 2)});
}

TEST_CASE("ts_delta: capture/apply round-trip a TSD-of-scalar dict delta") {
  using namespace std::string_literals;

  (void)TypeRegistry::instance().register_scalar<Int>("int");
  (void)TypeRegistry::instance().register_scalar<Str>("str");
  const std::vector<std::optional<Value>> deltas{
      dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
      dict_delta<Str, TS<Int>>({{"a"s, 5}}, {"b"s}),
      dict_delta<Str, TS<Int>>({{"b"s, 9}}),
  };

  auto rt = run_graph<RoundTripGraph<TSD<Str, TS<Int>>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(rt.view().graph().global_state(), "out"),
               {dict_delta<Str, TS<Int>>({{"a"s, 1}, {"b"s, 2}}),
                dict_delta<Str, TS<Int>>({{"a"s, 5}}, {"b"s}),
                dict_delta<Str, TS<Int>>({{"b"s, 9}})});
}

TEST_CASE("ts_delta: TSD lenient removals tick only when a key exists") {
  using namespace std::string_literals;

  (void)TypeRegistry::instance().register_scalar<Int>("int");
  (void)TypeRegistry::instance().register_scalar<Str>("str");
  const std::vector<std::optional<Value>> deltas{
      dict_delta<Str, TS<Int>>({}, {"missing"s}),
      dict_delta<Str, TS<Int>>({}),
      dict_delta<Str, TS<Int>>({{"a"s, 1}}),
      dict_delta<Str, TS<Int>>({}, {"a"s}),
      dict_delta<Str, TS<Int>>({}, {"a"s}),
      dict_delta<Str, TS<Int>>({{"b"s, 2}}),
  };

  auto app = run_graph<ApplyGraph<TSD<Str, TS<Int>>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(app.view().graph().global_state(), "out"),
               {none, dict_delta<Str, TS<Int>>({}),
                dict_delta<Str, TS<Int>>({{"a"s, 1}}),
                dict_delta<Str, TS<Int>>({}, {"a"s}), none,
                dict_delta<Str, TS<Int>>({{"b"s, 2}})});
}

TEST_CASE("TSD output slots use the graph's closed Bundle realization") {
  auto &registry = TypeRegistry::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *text = registry.register_scalar<Str>("str");
  const auto *base = registry.bundle("tests.tsd.realization", "Request",
                                     {{"id", integer}}, {}, true);
  const auto *leaf = registry.bundle("tests.tsd.realization", "PostRequest",
                                     {{"id", integer}, {"body", text}}, {base});
  const auto *base_ts = registry.ts(base);
  const auto *dict_schema = registry.tsd(integer, base_ts);

  const auto snapshot = TypeRealizationSnapshot::capture(registry);
  TypeRealizationScope scope{snapshot.get()};
  TSOutput output{*dict_schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(
      *dict_schema, TSEndpointSchema::peered(dict_schema))};
  input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));

  Value request{ValuePlanFactory::instance().type_for(leaf)};
  auto request_fields = request.as_bundle().begin_mutation();
  request_fields["id"].set(Int{7});
  request_fields["body"].set(Str{"payload"});

  Value key{Int{1}};
  auto output_view = output.view(MIN_ST);
  auto dict = output_view.as_dict();
  {
    auto mutation = dict.begin_mutation(MIN_ST);
    mutation.set(key.view(), request.view());
  }

  const auto stored = dict.at(key.view()).value().concrete();
  REQUIRE(stored.schema() == leaf);
  REQUIRE(stored.as_bundle()["body"].checked_as<Str>() == "payload");

  const Value captured = capture_delta(input.view(nullptr, MIN_ST));
  const auto modified = captured.view().as_bundle()["modified"].as_map();
  const auto captured_request = modified.at(key.view()).concrete();
  REQUIRE(captured_request.schema() == leaf);
  REQUIRE(captured_request.as_bundle()["body"].checked_as<Str>() == "payload");

  const Value current = capture_current_delta(input.view(nullptr, MIN_ST));
  const auto current_modified =
      current.view().as_bundle()["modified"].as_map();
  const auto current_request = current_modified.at(key.view()).concrete();
  REQUIRE(current_request.schema() == leaf);
  REQUIRE(current_request.as_bundle()["body"].checked_as<Str>() == "payload");
}

TEST_CASE("apply_current_value accepts a concrete closed Bundle alternative") {
  auto &registry = TypeRegistry::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *text = registry.register_scalar<Str>("str");
  const auto *base = registry.bundle("tests.current_value", "Unit",
                                     {{"id", integer}}, {}, true);
  const auto *leaf = registry.bundle("tests.current_value", "NamedUnit",
                                     {{"id", integer}, {"name", text}}, {base});
  const auto *base_ts = registry.ts(base);

  const auto snapshot = TypeRealizationSnapshot::capture(registry);
  TypeRealizationScope scope{snapshot.get()};
  TSOutput output{*base_ts};

  Value concrete{ValuePlanFactory::instance().type_for(leaf)};
  auto fields = concrete.as_bundle().begin_mutation();
  fields["id"].set(Int{7});
  fields["name"].set(Str{"kg"});

  apply_current_value(output.view(MIN_ST), concrete.view());

  const auto stored = output.view(MIN_ST).value().concrete();
  REQUIRE(stored.schema() == leaf);
  REQUIRE(stored.as_bundle()["name"].checked_as<Str>() == "kg");
}

TEST_CASE("capture_delta realizes an atomic Bundle owner for a derived source") {
  auto &registry = TypeRegistry::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *text = registry.register_scalar<Str>("str");
  const auto *base = registry.bundle("tests.atomic.delta", "Instrument",
                                     {{"id", integer}}, {}, true);
  const auto *leaf = registry.bundle("tests.atomic.delta", "Future",
                                     {{"id", integer}, {"symbol", text}}, {base});
  const auto *base_ts = registry.ts(base);

  const auto snapshot = TypeRealizationSnapshot::capture(registry);
  TypeRealizationScope scope{snapshot.get()};
  TSOutput source{*base_ts};
  TSInput input{TSInputBuilderFactory::checked_builder_for(
      *base_ts, TSEndpointSchema::peered(base_ts))};
  input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));

  Value future{ValuePlanFactory::instance().type_for(leaf)};
  auto fields = future.as_bundle().begin_mutation();
  fields["id"].set(Int{7});
  fields["symbol"].set(Str{"EDZ6"});
  REQUIRE(source.view(MIN_ST).begin_mutation(MIN_ST).copy_value_from(future.view()));

  const Value captured = capture_delta(input.view(nullptr, MIN_ST));
  REQUIRE(captured.binding() == snapshot->type_for(base));
  const auto concrete = captured.view().concrete();
  REQUIRE(concrete.schema() == leaf);
  REQUIRE(concrete.as_bundle()["symbol"].checked_as<Str>() == "EDZ6");
}

TEST_CASE(
    "TSD output slots realize polymorphic values nested in TSB elements") {
  auto &registry = TypeRegistry::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *text = registry.register_scalar<Str>("str");
  const auto *base = registry.bundle("tests.tsd.tsb.realization", "Instrument",
                                     {{"id", integer}}, {}, true);
  const auto *leaf =
      registry.bundle("tests.tsd.tsb.realization", "Future",
                      {{"id", integer}, {"symbol", text}}, {base});
  const auto *base_ts = registry.ts(base);
  const auto *element =
      registry.tsb("TSDRealizedBundleElement", {{"instrument", base_ts}});
  const auto *dict_schema = registry.tsd(integer, element);

  const auto snapshot = TypeRealizationSnapshot::capture(registry);
  TypeRealizationScope scope{snapshot.get()};
  TSOutput output{*dict_schema};

  Value instrument{ValuePlanFactory::instance().type_for(leaf)};
  auto instrument_fields = instrument.as_bundle().begin_mutation();
  instrument_fields["id"].set(Int{7});
  instrument_fields["symbol"].set(Str{"EDZ6"});

  Value key{Int{1}};
  auto output_view = output.view(MIN_ST);
  auto dict = output_view.as_dict();
  {
    auto dict_mutation = dict.begin_mutation(MIN_ST);
    auto element_output = dict_mutation[key.view()];
    auto element_bundle = element_output.as_bundle();
    auto instrument_output = element_bundle.field("instrument");
    auto instrument_mutation = instrument_output.begin_mutation(MIN_ST);
    REQUIRE(instrument_mutation.copy_value_from(instrument.view()));
  }

  const auto stored_element = dict.at(key.view());
  const auto stored_bundle = stored_element.as_bundle();
  const auto stored_instrument = stored_bundle.field("instrument");
  const auto stored = stored_instrument.value().concrete();
  REQUIRE(stored.schema() == leaf);
  REQUIRE(stored.as_bundle()["symbol"].checked_as<Str>() == "EDZ6");
}

TEST_CASE("TSB output fields use the graph's closed Bundle realization") {
  auto &registry = TypeRegistry::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *text = registry.register_scalar<Str>("str");
  const auto *base = registry.bundle("tests.tsb.realization", "Response",
                                     {{"id", integer}}, {}, true);
  const auto *leaf =
      registry.bundle("tests.tsb.realization", "DeleteResponse",
                      {{"id", integer}, {"reason", text}}, {base});
  const auto *base_ts = registry.ts(base);
  const auto *keyed = registry.tsd(integer, base_ts);
  const auto *bundle =
      registry.tsb("TSBRealizedResponseFields",
                   {{"response", base_ts}, {"responses", keyed}});

  const auto snapshot = TypeRealizationSnapshot::capture(registry);
  TypeRealizationScope scope{snapshot.get()};
  TSOutput output{*bundle};

  Value response{ValuePlanFactory::instance().type_for(leaf)};
  auto response_fields = response.as_bundle().begin_mutation();
  response_fields["id"].set(Int{7});
  response_fields["reason"].set(Str{"deleted"});

  auto output_view = output.view(MIN_ST);
  auto output_bundle = output_view.as_bundle();
  {
    auto mutation = output_bundle.field("response").begin_mutation(MIN_ST);
    REQUIRE(mutation.copy_value_from(response.view()));
  }
  Value key{Int{1}};
  auto responses = output_bundle.field("responses");
  auto response_dict = responses.as_dict();
  {
    auto mutation = response_dict.begin_mutation(MIN_ST);
    mutation.set(key.view(), response.view());
  }

  const auto stored = output_bundle.field("response").value().concrete();
  REQUIRE(stored.schema() == leaf);
  REQUIRE(stored.as_bundle()["reason"].checked_as<Str>() == "deleted");
  const auto keyed_stored = response_dict.at(key.view()).value().concrete();
  REQUIRE(keyed_stored.schema() == leaf);
  REQUIRE(keyed_stored.as_bundle()["reason"].checked_as<Str>() == "deleted");

  Value copied_value{responses.value()};
  const auto copied_stored = copied_value.as_map().at(key.view()).concrete();
  REQUIRE(copied_stored.schema() == leaf);
  REQUIRE(copied_stored.as_bundle()["reason"].checked_as<Str>() == "deleted");

  Value copied_delta{responses.delta_value()};
  const auto copied_modified =
      copied_delta.as_bundle()["modified"].as_map().at(key.view()).concrete();
  REQUIRE(copied_modified.schema() == leaf);
  REQUIRE(copied_modified.as_bundle()["reason"].checked_as<Str>() == "deleted");
}

TEST_CASE("ts_delta: capture/apply round-trip a TSB sparse field delta") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{
      tsb_delta<Quote>(1, 10),
      tsb_delta<Quote>(std::nullopt, 20),
      tsb_delta<Quote>(3, std::nullopt),
  };

  auto rt = run_graph<RoundTripGraph<Quote>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(rt.view().graph().global_state(), "out"),
               {tsb_delta<Quote>(1, 10), tsb_delta<Quote>(std::nullopt, 20),
                tsb_delta<Quote>(3, std::nullopt)});
}

TEST_CASE("ts_delta: capture/apply round-trip a TSD of TSB values") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{
      dict_delta<Int, Quote>({{1, tsb_delta<Quote>(10, 20)}}),
      dict_delta<Int, Quote>({{1, tsb_delta<Quote>(11, std::nullopt)}}),
      dict_delta<Int, Quote>({{2, tsb_delta<Quote>(30, 40)}}, {1}),
  };

  auto rt = run_graph<RoundTripGraph<TSD<Int, Quote>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(
      get_recorded_deltas(rt.view().graph().global_state(), "out"),
      {dict_delta<Int, Quote>({{1, tsb_delta<Quote>(10, 20)}}),
       dict_delta<Int, Quote>({{1, tsb_delta<Quote>(11, std::nullopt)}}),
       dict_delta<Int, Quote>({{2, tsb_delta<Quote>(30, 40)}}, {1})});
}

TEST_CASE(
    "ts_delta: capture/apply round-trip a TSB with a container field delta") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{
      tsb_delta<QuoteWithSet>(set_delta<Int>({1, 2}, {}), std::nullopt),
      tsb_delta<QuoteWithSet>(std::nullopt, 5),
      tsb_delta<QuoteWithSet>(set_delta<Int>({3}, {1}), 6),
  };

  auto rt = run_graph<RoundTripGraph<QuoteWithSet>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(
      get_recorded_deltas(rt.view().graph().global_state(), "out"),
      {tsb_delta<QuoteWithSet>(set_delta<Int>({1, 2}, {}), std::nullopt),
       tsb_delta<QuoteWithSet>(std::nullopt, 5),
       tsb_delta<QuoteWithSet>(set_delta<Int>({3}, {1}), 6)});
}

TEST_CASE("ts_delta: partial TSB capture preserves an omitted collection field") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");

  const Value partial =
      tsb_delta<QuoteWithSet>(std::nullopt, Int{5});
  const auto authored = partial.view().as_bundle();
  REQUIRE_FALSE(authored.at(0).has_value());
  REQUIRE(authored.at(1).checked_as<Int>() == 5);

  const auto *schema = schema_descriptor<QuoteWithSet>::ts_meta();
  TSOutput output{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(
      *schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
  apply_delta(output.view(MIN_ST), partial.view());

  const Value captured = capture_delta(input.view(nullptr, MIN_ST));
  const auto delta = captured.view().as_bundle();
  REQUIRE_FALSE(delta.at(0).has_value());
  REQUIRE(delta.at(1).checked_as<Int>() == 5);

  const Value explicit_empty = tsb_delta<QuoteWithSet>(
      set_delta<Int>({}, {}), std::nullopt);
  REQUIRE(explicit_empty.view().as_bundle().at(0).has_value());
}

TEST_CASE("ts_delta: capture_current_delta includes unchanged scalar and collection fields") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{
      tsb_delta<QuoteWithSet>(set_delta<Int>({1, 2}, {}), 5),
      tsb_delta<QuoteWithSet>(std::nullopt, 6),
  };

  auto captured = run_graph<CurrentCaptureGraph<QuoteWithSet>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(
      get_recorded_deltas(captured.view().graph().global_state(), "out"),
      {tsb_delta<QuoteWithSet>(set_delta<Int>({1, 2}, {}), 5),
       tsb_delta<QuoteWithSet>(set_delta<Int>({1, 2}, {}), 6)});
}

TEST_CASE("ts_delta: legacy window arrivals capture as canonical deltas") {
  const std::vector<std::optional<Value>> samples{Value{Int{1}}, Value{Int{2}}, Value{Int{3}}};
  auto rt = run_graph<RoundTripGraph<TSW<Int, 2, 1>>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", samples); });
  CHECK_OUTPUT(get_recorded_deltas(rt.view().graph().global_state(), "out"),
               {window_delta<Int>(1), window_delta<Int>(2), window_delta<Int>(3, {{1, MIN_ST}})});
}

TEST_CASE("captured duration change and local expiry drop their common prefix once") {
  const auto *schema = schema_descriptor<TSWDuration<Int, 2, 0>>::ts_meta();
  TSOutput output{schema};
  const auto now = MIN_ST + 3 * MIN_TD;
  apply_delta(output.view(MIN_ST), window_delta<Int>(7).view());
  apply_delta(output.view(MIN_ST + MIN_TD), window_delta<Int>(8).view());
  auto data = output.data_view();
  auto window = data.as_window();
  REQUIRE(window.begin_mutation(now).expire());

  SECTION("the captured prefix includes the already expired sample") {
    const auto change = window_delta<Int>(9, {{7, MIN_ST}, {8, MIN_ST + MIN_TD}});
    apply_delta(output.view(now), change.view());
    CHECK(capture_window_delta(window, now).equals(change));
    REQUIRE(window.size() == 1);
    CHECK(window.at(0).checked_as<Int>() == 9);
  }
  SECTION("an arrival-only change retains the local removal") {
    apply_delta(output.view(now), window_delta<Int>(9).view());
    CHECK(capture_window_delta(window, now).equals(window_delta<Int>(9, {{7, MIN_ST}})));
    REQUIRE(window.size() == 2);
    CHECK(window.at(0).checked_as<Int>() == 8);
  }
}

TEST_CASE("an authoritative removal consumes the window's one replay write") {
  const auto *schema = schema_descriptor<TSWDuration<Int, 2, 0>>::ts_meta();
  TSOutput output{schema};
  apply_delta(output.view(MIN_ST), window_delta<Int>(7).view());
  const auto now = MIN_ST + MIN_TD;
  const auto removal = window_delta<Int>(std::nullopt, {{7, MIN_ST}});
  apply_delta(output.view(now), removal.view());
  CHECK_THROWS_AS(apply_delta(output.view(now), removal.view()), std::logic_error);
  auto data = output.data_view();
  auto window = data.as_window();
  ListBuilder empty{ValuePlanFactory::instance().type_for(schema->value_type)};
  CHECK_THROWS_AS(window.begin_mutation(now).replace_samples(empty.build().view(), {}), std::logic_error);
  CHECK(capture_window_delta(window, now).equals(removal));
}

TEST_CASE("duration window deadlines saturate at the runtime time limit") {
  const auto *schema = schema_descriptor<TSWDuration<Int, 2, 0>>::ts_meta();
  TSOutput output{schema};
  auto data = output.data_view();
  auto window = data.as_window();
  CHECK(window.next_expiry_time() == MAX_DT);
  const auto arrival = MAX_ET - 3 * MIN_TD;
  window.begin_mutation(arrival).push(Value{Int{7}}.view());
  CHECK(window.next_expiry_time() == MAX_ET);
  auto last = window.begin_mutation(MAX_ET);
  REQUIRE(last.expire());
  last.push(Value{Int{8}}.view());
  CHECK(window.next_expiry_time() == MAX_DT);
}

TEST_CASE("ts_delta: clear and mixed window edits survive codec and delayed apply") {
  const auto *schema = schema_descriptor<TSWDuration<Int, 2, 0>>::ts_meta();
  TSOutput source{schema}, target{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));
  auto replay = [&](Int offset, const Value &expected) {
    const auto time = MIN_ST + offset * MIN_TD;
    const auto captured = capture_delta(input.view(nullptr, time));
    REQUIRE(captured.equals(expected));
    const auto decoded = from_binary_string(schema->delta_value_schema, to_binary_string(captured.view()));
    const auto later = time + 100 * MIN_TD;
    apply_delta(target.view(later), decoded.view());
    auto data = target.data_view();
    CHECK(capture_window_delta(data.as_window(), later).equals(expected));
  };
  auto data = source.data_view();
  auto window = data.as_window();
  window.begin_mutation(MIN_ST).push(Value{Int{10}}.view());
  replay(0, window_delta<Int>(10));
  window.begin_mutation(MIN_ST + MIN_TD).push(Value{Int{20}}.view());
  replay(1, window_delta<Int>(20));
  {
    auto mutate = window.begin_mutation(MIN_ST + 2 * MIN_TD);
    mutate.clear();
    mutate.push(Value{Int{30}}.view());
  }
  replay(2, window_delta<Int>(30, {{10, MIN_ST}, {20, MIN_ST + MIN_TD}}, true));
  window.begin_mutation(MIN_ST + 3 * MIN_TD).clear();
  replay(3, window_delta<Int>(std::nullopt, {{30, MIN_ST + 2 * MIN_TD}}, true));
  window.begin_mutation(MIN_ST + 4 * MIN_TD).clear();
  replay(4, window_delta<Int>(std::nullopt, {}, true));
}

TEST_CASE("ts_delta: whole-window snapshots retain repeated timestamps and empty replacement") {
  const auto *schema = schema_descriptor<TSWDuration<Int, 3, 0>>::ts_meta();
  TSOutput source{schema}, target{schema};
  auto source_data = source.data_view();
  auto window = source_data.as_window();
  const auto apply_snapshot = [&](const std::vector<Int> &samples, Int offset) {
    ListBuilder list{ValuePlanFactory::instance().type_for(schema->value_type)};
    for (const Int sample : samples) { list.push_back(sample); }
    const std::vector<DateTime> times(samples.size(), MIN_ST);
    const auto time = MIN_ST + offset * MIN_TD;
    window.begin_mutation(time).replace_samples(list.build().view(), times);
    const auto delta = capture_window_delta(window, time);
    const auto fields = delta.view().as_bundle();
    REQUIRE(fields.at(3).has_value());
    CHECK(fields.at(3).as_indexed_view().size() == samples.size());
    CHECK(fields.at(1).as_indexed_view().size() == 0);
    const auto decoded = from_binary_string(schema->delta_value_schema, to_binary_string(delta.view()));
    const auto later = time + 10 * MIN_TD;
    apply_delta(target.view(later), decoded.view());
    auto target_data = target.data_view();
    auto result = target_data.as_window();
    REQUIRE(result.size() == samples.size());
    for (std::size_t i = 0; i < samples.size(); ++i) {
      CHECK(result.at(i).checked_as<Int>() == samples[i]);
      CHECK(result.time_at(i) == MIN_ST);
    }
    CHECK(capture_window_delta(result, later).equals(delta));
  };
  apply_snapshot({8, 13}, 1);
  apply_snapshot({}, 2);
}

TEST_CASE("ts_delta: a window-shaped sample remains one authored arrival") {
  // A window can hold values whose type is itself a window change set.
  // The declared element schema, not the presence of fields, selects the interpretation.
  const auto sample = window_delta<Int>(7);
  const auto *schema = TypeRegistry::instance().tsw(sample.schema(), 2, 1);
  TSOutput target{schema};
  apply_delta(target.view(MIN_ST), sample.view());
  auto data = target.data_view();
  auto window = data.as_window();
  REQUIRE(window.size() == 1);
  CHECK(window.front().equals(sample.view()));
  const auto change = capture_window_delta(window, MIN_ST);
  const auto added = change.view().as_bundle().field("added").as_indexed_view();
  REQUIRE(added.size() == 1);
  CHECK(added.at(0).equals(sample.view()));
}

TEST_CASE("ts_delta: reconciling held window history keeps source times") {
  const auto *schema = schema_descriptor<TSW<Int, 2, 1>>::ts_meta();
  TSOutput source{schema}, target{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));
  auto data = source.data_view();
  auto window = data.as_window();
  window.begin_mutation(MIN_ST).push(Value{Int{5}}.view());
  const auto sampled = MIN_ST + 5 * MIN_TD;
  reconcile_current_state(target.view(sampled), input.view(nullptr, sampled));
  auto output = target.data_view();
  auto result = output.as_window();
  REQUIRE(result.size() == 1);
  CHECK(result.time_at(0) == MIN_ST);

  const auto next = sampled + MIN_TD;
  auto edit = window.begin_mutation(next);
  edit.clear();
  edit.push(Value{Int{5}}.view());
  // Same scalar contents, different observation time.
  reconcile_current_state(target.view(next), data);
  CHECK(result.time_at(0) == next);
}

TEST_CASE("ts_delta: a growing list truncated this cycle cannot grow back until the next") {
  using Growing = TSL<TS<Int>>;
  TSOutput output{schema_descriptor<Growing>::ts_meta()};
  apply_delta(output.view(MIN_ST), dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3).view());

  const auto shrink = dynamic_list_delta<TS<Int>>({}, {}, 1);
  const auto edit = dynamic_list_delta<TS<Int>>({{0, 7}});
  const auto grow = dynamic_list_delta<TS<Int>>({{2, 9}}, {}, 3);
  auto now = output.view(MIN_ST + MIN_TD);
  CHECK_FALSE(delta_conflicts(now, shrink.view()));
  apply_delta(now, shrink.view());
  CHECK_FALSE(delta_conflicts(now, edit.view()));
  CHECK(delta_conflicts(now, grow.view()));

  auto next = output.view(MIN_ST + 2 * MIN_TD);
  CHECK_FALSE(delta_conflicts(next, grow.view()));
  apply_delta(next, grow.view());
  const auto list = next.as_list();
  REQUIRE(list.size() == 3);
  CHECK_FALSE(list.at(1).valid());
}

TEST_CASE("ts_delta: any growth into a tail truncated this cycle conflicts") {
  using Growing = TSL<TS<Int>>;
  const auto shrink = dynamic_list_delta<TS<Int>>({}, {}, 1);
  const auto now_time = MIN_ST + MIN_TD;
  TSOutput output{schema_descriptor<Growing>::ts_meta()};

  SECTION("a position past the end grows the list without a size") {
    apply_delta(output.view(MIN_ST), dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3).view());
    auto now = output.view(now_time);
    apply_delta(now, shrink.view());
    CHECK(delta_conflicts(now, dynamic_list_delta<TS<Int>>({{2, 9}}).view()));
  }

  SECTION("the list ends the truncation at the length it started the cycle with") {
    apply_delta(output.view(MIN_ST), dynamic_list_delta<TS<Int>>({{0, 1}}, {}, 1).view());
    auto now = output.view(now_time);
    const auto grow = dynamic_list_delta<TS<Int>>({{1, 2}}, {}, 3);
    CHECK_FALSE(delta_conflicts(now, grow.view()));
    apply_delta(now, grow.view());
    apply_delta(now, shrink.view());
    CHECK(delta_conflicts(now, dynamic_list_delta<TS<Int>>({{2, 9}}, {}, 3).view()));
    CHECK_FALSE(delta_conflicts(now, dynamic_list_delta<TS<Int>>({{0, 9}}).view()));
  }

  auto next = output.view(now_time + MIN_TD);
  const auto regrow = dynamic_list_delta<TS<Int>>({{2, 9}});
  CHECK_FALSE(delta_conflicts(next, regrow.view()));
  apply_delta(next, regrow.view());
  const auto list = next.as_list();
  REQUIRE(list.size() == 3);
  CHECK_FALSE(list.at(1).valid());
}

TEST_CASE("ts_delta: asking an unbound output about conflicts is reported") {
  CHECK_THROWS_AS(delta_conflicts(TSOutputView{}, Value{Int{1}}.view()), std::logic_error);
}

TEST_CASE("ts_delta: a delta conflicts through nested keys only where a window already ticked") {
  using Books = TSD<Int, TSD<Int, TSW<Int, 3, 1>>>;
  const auto sample = [](Int outer, Int inner, Int value) {
    using Inner = TSD<Int, TSW<Int, 3, 1>>;
    return dict_delta<Int, Inner>({{outer, dict_delta<Int, TSW<Int, 3, 1>>({{inner, window_delta<Int>(value)}})}});
  };
  TSOutput output{schema_descriptor<Books>::ts_meta()};
  auto now = output.view(MIN_ST);
  CHECK_FALSE(delta_conflicts(now, sample(1, 1, 5).view()));
  apply_delta(now, sample(1, 1, 5).view());
  CHECK(delta_conflicts(now, sample(1, 1, 6).view()));
  CHECK_FALSE(delta_conflicts(now, sample(1, 2, 6).view()));
  CHECK_FALSE(delta_conflicts(now, sample(2, 1, 6).view()));
  CHECK_FALSE(delta_conflicts(output.view(MIN_ST + MIN_TD), sample(1, 1, 6).view()));
}

TEST_CASE("ts_delta: capture/apply round-trip a SIGNAL tick delta") {
  (void)TypeRegistry::instance().register_scalar<bool>("bool");
  const std::vector<std::optional<Value>> deltas{Value{true}, Value{true},
                                                 Value{true}};

  auto rt = run_graph<RoundTripGraph<SIGNAL>>(
      [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
  CHECK_OUTPUT(get_recorded_deltas(rt.view().graph().global_state(), "out"),
               {Value{true}, Value{true}, Value{true}});
}

// ABI 16: every layout records the portable delta type it was built for, and
// the empty / captured deltas are built as that type without touching the
// realization snapshot (python_bridge.rst, "Delta capture is registry-free").
TEST_CASE("ts_delta: layouts record the canonical delta binding and empty deltas are built as it") {
  auto &registry = TypeRegistry::instance();
  auto &factory = TSDataPlanFactory::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *scalar = registry.ts(integer);
  const std::vector<const TSValueTypeMetaData *> schemas{
      scalar,
      registry.tss(integer),
      registry.tsd(integer, scalar),
      registry.tsl(scalar, 2),
      registry.tsl(scalar),
      registry.tsb("DeltaBindingProbe", {{"value", scalar}, {"keys", registry.tss(integer)}}),
  };
  for (const auto *schema : schemas) {
    CAPTURE(schema->name());
    const auto type = factory.data_type_for(schema).as_role();
    REQUIRE(type);
    const auto &ops = type.ops_ref();
    const auto *layout = ops.layout_impl(ops.context);
    REQUIRE(layout != nullptr);
    REQUIRE(layout->canonical_delta_binding);
    CHECK(layout->canonical_delta_binding.schema() == schema->delta_value_schema);

    // Warm once (the first call may publish), then the empty delta of a
    // realized type is a pure build over the layout: no type-system lock.
    static_cast<void>(ops.empty_delta_impl(type));
    const auto before = type_system_lock_count();
    const Value empty = ops.empty_delta_impl(type);
    CHECK(type_system_lock_count() == before);
    CHECK(empty.binding() == layout->canonical_delta_binding);
    if (schema->kind != TSTypeKind::TS) { CHECK(empty.has_value()); }
  }
}

// The capture path itself: a probe that counts the type-system locks taken
// inside capture_delta alone (the recording harness around it is not the
// per-tick path). After a warm run, replaying three set deltas must capture
// each one without a lock.
namespace {
std::uint64_t g_capture_locks = 0;

template <typename S> struct ProbeCaptureLocks {
  static constexpr auto name = "ts_delta_probe_capture_locks";
  static void eval(In<"ts", S> ts) {
    const auto before = type_system_lock_count();
    const Value delta = capture_delta(ts.base());
    static_cast<void>(delta);
    g_capture_locks += type_system_lock_count() - before;
  }
};

template <typename S> struct CaptureLocksGraph {
  static constexpr auto name = "ts_delta_capture_locks_graph";
  static void compose(Wiring &w) {
    auto src = wire<stdlib::replay_impl, S>(w, Str{"in"});
    wire<ProbeCaptureLocks<S>>(w, src);
  }
};
} // namespace

TEST_CASE("ts_delta: capture_delta acquires no type-system lock per tick") {
  (void)TypeRegistry::instance().register_scalar<Int>("int");
  const std::vector<std::optional<Value>> deltas{set_delta<Int>({1, 2}, {}),
                                                 set_delta<Int>({3}, {1}),
                                                 set_delta<Int>({}, {2, 3})};
  const auto run = [&]() {
    g_capture_locks = 0;
    auto ex = run_graph<CaptureLocksGraph<TSS<Int>>>(
        [&](const GlobalStateView &gs) { set_replay_deltas(gs, "in", deltas); });
    static_cast<void>(ex);
    return g_capture_locks;
  };
  static_cast<void>(run());  // warm: the first capture may publish once
  CHECK(run() == 0);
}

TEST_CASE("ts_delta: explicit empty sparse patches validate only their target", "[empty-delta]") {
  auto &registry = TypeRegistry::instance();
  const auto *integer = registry.register_scalar<Int>("int");
  const auto *scalar = registry.ts(integer);
  const std::vector<const TSValueTypeMetaData *> schemas{
      registry.tss(integer), registry.tsd(integer, scalar),
      registry.tsl(scalar, 2), registry.tsl(scalar), registry.tsl(scalar, 0),
      registry.tsb("EmptyDeltaUnit", {}),
      registry.tsb("EmptyDeltaChildren", {{"list", registry.tsl(scalar, 2)}, {"scalar", scalar}})};
  for (const auto *schema : schemas) {
    CAPTURE(schema->name());
    TSOutput output{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
    const auto type = TSDataPlanFactory::instance().data_type_for(schema).as_role();
    const auto empty = type.ops_ref().empty_delta_impl(type);
    REQUIRE(empty.has_value());
    CHECK_FALSE(output.view(MIN_ST).valid());
    const auto before = type_system_lock_count();
    apply_delta(output.view(MIN_ST), empty.view());
    CHECK(type_system_lock_count() == before);
    if (schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl() && schema->fixed_size() != 0) {
      CHECK_FALSE(output.view(MIN_ST).valid());
      CHECK_FALSE(output.view(MIN_ST).modified());
      CHECK(output.view(MIN_ST).last_modified_time() == MIN_DT);
      CHECK_FALSE(output.view(MIN_ST).delta_value().has_value());
      continue;
    }
    CHECK(output.view(MIN_ST).valid());
    CHECK(output.view(MIN_ST).modified());
    auto captured = capture_delta(input.view(nullptr, MIN_ST));
    CHECK((captured.view() == empty.view()));
    CHECK(delta_is_observable(input.view(nullptr, MIN_ST), captured.view()));
    apply_delta(output.view(MIN_ST), empty.view());
    CHECK(output.view(MIN_ST).modified());
    const auto later = MIN_ST + MIN_TD;
    apply_delta(output.view(later), empty.view());
    CHECK(output.view(later).valid());
    CHECK_FALSE(output.view(later).modified());
    CHECK(output.view(later).last_modified_time() == MIN_ST);
    auto later_view = output.view(later);
    if (schema->kind == TSTypeKind::TSB) {
      auto bundle = later_view.as_bundle();
      for (std::size_t index = 0; index < schema->field_count(); ++index) {
        CHECK_FALSE(bundle.at(index).valid());
      }
      CHECK(output.view(later).all_valid() == (schema->field_count() == 0));
    } else {
      CHECK(output.view(later).all_valid());
    }
    CHECK(output.view(later).data_view().begin_mutation(later).invalidate());
    const auto again = later + MIN_TD;
    apply_delta(output.view(again), empty.view());
    CHECK(output.view(again).valid());
    CHECK(output.view(again).modified());
    CHECK((capture_delta(input.view(nullptr, again)).view() == empty.view()));
  }
}

TEST_CASE("ts_delta: nested empty patches publish only effective children", "[empty-delta]") {
  using Child = TSL<TS<Int>>;
  using Bundle = TSB<"EmptyNestedBundle", Field<"child", Child>, Field<"other", TS<Int>>>;
  const Value empty = list_delta<TS<Int>>(std::initializer_list<std::pair<std::size_t, Int>>{});
  const auto verify = [&](const TSValueTypeMetaData *schema, const Value &patch) {
    TSOutput output{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
    apply_delta(output.view(MIN_ST), patch.view());
    CHECK(output.view(MIN_ST).valid());
    CHECK(output.view(MIN_ST).modified());
    CHECK((capture_delta(input.view(nullptr, MIN_ST)).view() == patch.view()));
    const auto later = MIN_ST + MIN_TD;
    apply_delta(output.view(later), patch.view());
    CHECK_FALSE(output.view(later).modified());
    CHECK(output.view(later).last_modified_time() == MIN_ST);
  };
  verify(schema_descriptor<Bundle>::ts_meta(), tsb_delta<Bundle>(Value{empty.view()}, std::nullopt));
  verify(schema_descriptor<TSD<Int, Child>>::ts_meta(), dict_delta<Int, Child>({{7, empty}}));
  verify(schema_descriptor<TSL<Child, 2>>::ts_meta(), list_delta<Child>({{0, empty}}));
  verify(schema_descriptor<TSL<Child>>::ts_meta(), dynamic_list_delta<Child>({{0, empty}}, {}, 1));
}

TEST_CASE("ts_delta: an authored member with no update is added once and then left alone") {
  // hgraph#2336: {"a": {"b": None}} names "a" and ticks nothing under it.
  using Child = TSD<Int, TS<Int>>;
  using Dict = TSD<Int, Child>;
  const auto *schema = schema_descriptor<Dict>::ts_meta();
  const Value authored = [&] {
    BundleBuilder delta{value_type_for_active_realization(schema->authored_delta_schema)};
    const auto *map = schema->authored_delta_schema->fields[1].type;
    const auto keys = value_type_for_active_realization(map->key_type);
    SetBuilder removed{keys};
    SetBuilder strict{keys};
    MapBuilder modified{keys, value_type_for_active_realization(map->element_type)};
    const Int key{7};
    modified.set_item_unset(&key);
    delta.set("removed", removed.build());
    delta.set("modified", modified.build());
    delta.set("removed_strict", strict.build());
    return delta.build();
  }();

  TSOutput output{*schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
  const Value key{Int{7}};
  // Absent, held without a value, or held with one.
  const auto member = [&](TSOutput &owner, DateTime at) -> std::string {
    const auto view = owner.view(at);
    const auto dict = view.as_dict();
    if (!dict.contains(key.view())) { return "absent"; }
    return dict.at(key.view()).valid() ? "valid" : "unset";
  };

  apply_delta(output.view(MIN_ST), authored.view());
  CHECK(output.view(MIN_ST).modified());
  CHECK(member(output, MIN_ST) == "unset");

  // An observed capture omits the member; the replay capture carries it.
  const auto observed = [&](DateTime at) { return input.view(nullptr, at); };
  CHECK((capture_delta(observed(MIN_ST)).view() == dict_delta<Int, Child>({}).view()));
  const Value replayed = capture_delta_with_members(observed(MIN_ST));
  TSOutput copy{*schema};
  apply_delta(copy.view(MIN_ST), replayed.view());
  CHECK(member(copy, MIN_ST) == "unset");

  // So does the removal of a member that never had a value.
  TSOutput brief{*schema};
  TSInput brief_input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  brief_input.view(nullptr, MIN_ST).bind_output(brief.view(MIN_ST));
  apply_delta(brief.view(MIN_ST), authored.view());
  const auto next = MIN_ST + MIN_TD;
  apply_delta(brief.view(next), dict_delta<Int, Child>({}, {7}).view());
  apply_delta(copy.view(next), capture_delta_with_members(brief_input.view(nullptr, next)).view());
  CHECK(member(copy, next) == "absent");

  // On a live member it neither ticks nor withdraws what is there.
  auto at = MIN_ST + MIN_TD;
  apply_delta(output.view(at), authored.view());
  CHECK_FALSE(output.view(at).modified());
  at += MIN_TD;
  apply_delta(output.view(at), dict_delta<Int, Child>({{7, dict_delta<Int, TS<Int>>({{1, 5}})}}).view());
  at += MIN_TD;
  apply_delta(output.view(at), authored.view());
  CHECK_FALSE(output.view(at).modified());
  CHECK(member(output, at) == "valid");
}

TEST_CASE("capturing list-valued dictionary membership distinguishes vacant, removed and reinserted keys") {
  using Child = TSL<TS<Int>>;
  const auto *schema = schema_descriptor<TSD<Int, Child>>::ts_meta();
  TSOutput source{schema}, replay{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(source.view(MIN_ST));
  const Value key{Int{7}};
  const auto holes = dynamic_list_delta<TS<Int>>({}, {}, 2);
  const auto remove_key = dict_delta<Int, Child>({}, {7});

  const auto transport = [&](DateTime time) {
    const auto delta = capture_delta(input.view(nullptr, time));
    apply_observed_delta(replay.view(time), delta.view());
    return delta;
  };
  apply_delta(source.view(MIN_ST), dict_delta<Int, Child>({{7, holes}}).view());
  transport(MIN_ST);
  auto first_root = replay.view(MIN_ST);
  auto first = first_root.as_dict();
  REQUIRE(first.contains(key.view()));
  REQUIRE_FALSE(first.at(key.view()).valid());

  const auto cancel = MIN_ST + MIN_TD;
  apply_delta(source.view(cancel), remove_key.view());
  apply_delta(source.view(cancel), dict_delta<Int, Child>({{7, holes}}).view());
  const auto retained = transport(cancel);
  CHECK(retained.view().as_bundle().at("removed").as_set().empty());
  auto retained_root = replay.view(cancel);
  auto retained_book = retained_root.as_dict();
  REQUIRE(retained_book.contains(key.view()));
  auto held = retained_book.at(key.view());
  CHECK_FALSE(held.valid());
  CHECK(held.as_list().size() == 2);

  const auto erase = cancel + MIN_TD;
  apply_delta(source.view(erase), remove_key.view());
  const auto removed = transport(erase);
  CHECK(removed.view().as_bundle().at("removed").as_set().contains(key.view()));
  auto removed_root = replay.view(erase);
  CHECK_FALSE(removed_root.as_dict().contains(key.view()));
  const auto later = erase + MIN_TD;
  apply_delta(source.view(later), remove_key.view());
  CHECK_FALSE(source.view(later).modified());

  const auto reinsert = later + MIN_TD;
  const auto valued = dynamic_list_delta<TS<Int>>({{0, 5}}, {}, 1);
  apply_delta(source.view(reinsert), dict_delta<Int, Child>({{7, valued}}).view());
  transport(reinsert);
  auto restored_root = replay.view(reinsert);
  auto fresh = restored_root.as_dict().at(key.view());
  REQUIRE(fresh.valid());
  auto positions = fresh.as_list();
  CHECK(positions.size() == 1);
  CHECK(positions.at(0).value().checked_as<Int>() == 5);
}

TEST_CASE("ts_delta: cancelled producer tick is applied by consumer validity", "[empty-delta]") {
  const auto *schema = schema_descriptor<TSS<Int>>::ts_meta();
  TSOutput producer{schema}, fresh{schema}, held{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(producer.view(MIN_ST));
  const auto first = set_delta<Int>({9}, {});
  apply_delta(held.view(MIN_ST), first.view());
  const auto now = MIN_ST + MIN_TD;
  {
    auto producer_view = producer.view(now);
    auto mutation = producer_view.as_set().begin_mutation(now);
    const Value member{Int{7}};
    CHECK(mutation.add(member.view()));
    CHECK(mutation.remove(member.view()));
  }
  REQUIRE(producer.view(now).modified());
  const auto cancelled = capture_delta(input.view(nullptr, now));
  const auto empty = set_delta<Int>({}, {});
  CHECK((cancelled.view() == empty.view()));
  apply_delta(fresh.view(now), cancelled.view());
  CHECK(fresh.view(now).valid());
  CHECK(fresh.view(now).modified());
  apply_delta(held.view(now), cancelled.view());
  CHECK_FALSE(held.view(now).modified());
  CHECK(held.view(now).last_modified_time() == MIN_ST);
  auto held_view = held.view(now);
  CHECK(held_view.as_set().contains(Value{Int{9}}.view()));
}

TEST_CASE("ts_delta: empty publication markers preserve same-cycle ticks and list invalidations", "[empty-delta]") {
  const auto verify = [&](const TSValueTypeMetaData *schema, const Value &patch) {
    TSOutput output{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
    const auto type = TSDataPlanFactory::instance().data_type_for(schema).as_role();
    const auto empty = type.ops_ref().empty_delta_impl(type);
    apply_delta(output.view(MIN_ST), empty.view());
    apply_delta(output.view(MIN_ST), patch.view());
    const auto invalidate_child = [&](DateTime time) {
      auto view = output.view(time);
      auto child = view.data_view().indexed_child_at(0);
      CHECK(child.begin_mutation(time).invalidate());
    };
    invalidate_child(MIN_ST);
    auto delta = capture_delta(input.view(nullptr, MIN_ST));
    CHECK((delta.view() == (schema->kind == TSTypeKind::TSL ? list_delta<TS<Int>>({}, {0}) : empty).view()));
    CHECK(delta_is_observable(input.view(nullptr, MIN_ST), delta.view()) == (schema->kind == TSTypeKind::TSB));
    const auto later = MIN_ST + MIN_TD;
    apply_delta(output.view(later), patch.view());
    invalidate_child(later);
    delta = capture_delta(input.view(nullptr, later));
    CHECK((delta.view() == (schema->kind == TSTypeKind::TSL ? list_delta<TS<Int>>({}, {0}) : empty).view()));
    CHECK_FALSE(delta_is_observable(input.view(nullptr, later), delta.view()));
    apply_delta(output.view(later), empty.view());
    CHECK_FALSE(delta_is_observable(input.view(nullptr, later), delta.view()));
  };
  verify(schema_descriptor<TSL<TS<Int>, 1>>::ts_meta(), list_delta<TS<Int>>({{0, 1}}));
  verify(schema_descriptor<Quote>::ts_meta(), tsb_delta<Quote>(Int{1}, std::nullopt));
}

TEST_CASE("ts_delta: sampled rebinds retain previously empty fixed and bundle publications", "[empty-delta][sampled]") {
  auto &registry = TypeRegistry::instance();
  const auto *scalar = schema_descriptor<TS<Int>>::ts_meta();
  const std::vector<const TSValueTypeMetaData *> schemas{
      registry.tsl(scalar), registry.tsl(scalar, 0), registry.tsl(scalar, 2),
      registry.tsb("SampledEmptyUnit", {}),
      registry.tsb("SampledEmptyFields", {{"value", scalar}})};
  for (const auto *schema : schemas) {
    CAPTURE(schema->name());
    const auto type = TSDataPlanFactory::instance().data_type_for(schema).as_role();
    const auto empty = type.ops_ref().empty_delta_impl(type);
    TSOutput first{schema}, second{schema}, invalid{schema};
    apply_delta(first.view(MIN_ST), empty.view());
    apply_delta(second.view(MIN_ST), empty.view());
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    const auto sample_time = MIN_ST + MIN_TD;
    input.view(nullptr, sample_time).bind_output(first.view(sample_time));
    CHECK_FALSE(input.view(nullptr, sample_time).modified());
    CHECK_FALSE(input.view(nullptr, MIN_DT).delta_is_sampled_rebind());
    input.view(nullptr, sample_time).bind_output_sampled(second.view(sample_time), sample_time);
    auto sampled = input.view(nullptr, sample_time);
    if (schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl() && schema->fixed_size() != 0) {
      CHECK_FALSE(sampled.valid());
      CHECK_FALSE(sampled.modified());
      CHECK(sampled.last_modified_time() == MIN_DT);
      continue;
    }
    REQUIRE(sampled.valid());
    REQUIRE(sampled.modified());
    CHECK(sampled.last_modified_time() == sample_time);
    CHECK(second.view(sample_time).last_modified_time() == MIN_ST);
    const auto captured = capture_delta(sampled);
    CHECK((captured.view() == empty.view()));
    CHECK(delta_is_observable(sampled, captured.view()));
    const auto later = sample_time + MIN_TD;
    CHECK_FALSE(input.view(nullptr, later).modified());
    CHECK_FALSE(delta_is_observable(input.view(nullptr, later), captured.view()));
    input.view(nullptr, later).bind_output_sampled(invalid.view(later), later);
    CHECK_FALSE(input.view(nullptr, later).valid());
    CHECK_FALSE(delta_is_observable(input.view(nullptr, later), captured.view()));
  }
}

TEST_CASE("ts_delta: sampling an invalidated child notification publishes the valid empty parent", "[empty-delta][sampled]") {
  const auto verify = [&](const TSValueTypeMetaData *schema, const Value &patch) {
    TSOutput output{schema};
    TSInput ordinary{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    TSInput sample{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    ordinary.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
    apply_delta(output.view(MIN_ST), patch.view());
    const auto now = MIN_ST + MIN_TD;
    auto producer = output.view(now);
    auto child = producer.data_view().indexed_child_at(0);
    REQUIRE(child.begin_mutation(now).invalidate());
    if (schema->kind == TSTypeKind::TSL) {
      CHECK_FALSE(producer.valid());
      CHECK_FALSE(producer.modified());
      sample.view(nullptr, now).bind_output_sampled(producer, now);
      const auto sampled = sample.view(nullptr, now);
      CHECK_FALSE(sampled.valid());
      CHECK_FALSE(sampled.modified());
      CHECK(sampled.last_modified_time() == MIN_DT);
      return;
    }
    REQUIRE(producer.valid());
    REQUIRE(producer.modified());
    auto direct = ordinary.view(nullptr, now);
    const auto empty = capture_delta(direct);
    CHECK(delta_is_observable(direct, empty.view()) == (schema->kind == TSTypeKind::TSL));
    sample.view(nullptr, now).bind_output_sampled(producer, now);
    auto sampled = sample.view(nullptr, now);
    REQUIRE(sampled.valid());
    REQUIRE(sampled.modified());
    REQUIRE(sampled.last_modified_time() == producer.last_modified_time());
    CHECK(sampled.delta_is_sampled_rebind());
    const auto captured = capture_delta(sampled);
    CHECK((captured.view() == empty.view()));
    CHECK(delta_is_observable(sampled, captured.view()));
    CHECK(delta_is_observable(direct, empty.view()) == (schema->kind == TSTypeKind::TSL));
    apply_delta(output.view(now), patch.view());
    REQUIRE(child.begin_mutation(now).invalidate());
    const auto after_update = capture_delta(sampled);
    CHECK((after_update.view() == empty.view()));
    CHECK(delta_is_observable(sampled, after_update.view()));
    CHECK(delta_is_observable(direct, empty.view()) == (schema->kind == TSTypeKind::TSL));
    CHECK_FALSE(delta_is_observable(sample.view(nullptr, now + MIN_TD), captured.view()));
  };
  verify(schema_descriptor<TSL<TS<Int>, 1>>::ts_meta(), list_delta<TS<Int>>({{0, 1}}));
  verify(schema_descriptor<Quote>::ts_meta(), tsb_delta<Quote>(Int{1}, std::nullopt));
}

TEST_CASE("TSL positional deltas survive capture and replay independently of length") {
  using namespace hgraph;
  for (bool growing : {false, true}) {
    CAPTURE(growing);
    const auto *schema = growing ? schema_descriptor<TSL<TS<Int>>>::ts_meta()
                                 : schema_descriptor<TSL<TS<Int>, 3>>::ts_meta();
    TSOutput original{schema}, replay{schema};
    TSInput observer{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    TSInput replay_observer{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    observer.view(nullptr, MIN_ST).bind_output(original.view(MIN_ST));
    replay_observer.view(nullptr, MIN_ST).bind_output(replay.view(MIN_ST));
    std::vector<Value> recording;
    auto now = MIN_ST;
    auto tick = [&](const Value &authored, const Value &expected) {
      apply_delta(original.view(now), authored.view());
      const auto in = observer.view(nullptr,now);
      REQUIRE(in.modified());
      recording.push_back(capture_delta(in));
      CHECK(recording.back().equals(expected));
      CHECK(Value{original.view(now).delta_value()}.equals(expected));
      now += MIN_TD;
    };
    const auto initial = list_delta<TS<Int>>({{0,10},{1,20},{2,30}});
    tick(initial, growing ? list_delta<TS<Int>>({{0,10},{1,20},{2,30}}, {}, 3) : initial);
    const auto clear = list_delta<TS<Int>>({}, {1});
    tick(clear,clear);
    auto held_output = original.view(now);
    auto held = held_output.as_list();
    CHECK(held.size() == 3);
    CHECK_FALSE(held.at(1).valid());
    CHECK(held.at(2).value().checked_as<Int>() == 30);
    if (growing) {
      tick(list_delta<TS<Int>>({}, {}, 1), list_delta<TS<Int>>({}, {1,2}, 1));
      auto grow = list_delta<TS<Int>>({}, {}, 3);
      tick(grow,grow);
      const auto update = list_delta<TS<Int>>({{2,31}});
      tick(update,update);
      tick(list_delta<TS<Int>>({}, {}, 0), list_delta<TS<Int>>({}, {0,1,2}, 0));
    }
    now = MIN_ST;
    for (const auto &captured : recording) {
      apply_delta(replay.view(now), captured.view());
      REQUIRE(capture_delta(replay_observer.view(nullptr,now)).equals(captured));
      now += MIN_TD;
    }
  }
}

TEST_CASE("TSL replay reads the positional maps and two-field deltas from earlier recordings") {
  const auto *schema = schema_descriptor<TSL<TS<Int>>>::ts_meta();
  TSOutput output{schema};
  auto first = list_delta<TS<Int>>({{0,10},{1,20},{2,30}});
  apply_delta(output.view(MIN_ST),first.view().as_bundle().at("modified"));
  const auto clear = list_delta<TS<Int>>({}, {1,2});
  const auto parts = clear.view().as_bundle();
  const auto *old_type = TypeRegistry::instance().un_named_bundle({
      {"removed",parts.at("removed").schema()}, {"modified",parts.at("modified").schema()}});
  BundleBuilder old{ValuePlanFactory::instance().type_for(old_type)};
  old.set("removed",parts.at("removed"));
  old.set("modified",parts.at("modified"));
  const auto retained = old.build();
  auto later = output.view(MIN_ST + MIN_TD);
  apply_delta(later,retained.view());
  CHECK(later.as_list().size_modified() == 1);
  auto after = later.as_list();
  CHECK(after.at(0).value().checked_as<Int>() == 10);
}

namespace {
struct WholeSetPublisher {
  static constexpr auto name = "whole_set_publisher";
  static void eval(In<"step", TS<Int>> step, Out<TSS<Int>> out) {
    if (step.value() == 2) {
      apply_delta(out.base(), set_delta<Int>({1}, {}).view());
      return;
    }
    SetBuilder whole{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())};
    if (step.value() < 2) { whole.insert(Int{1}); }
    apply_current_value(out.base(), whole.build().view());
  }
};

struct CountChangedMembers {
  static constexpr auto name = "count_changed_members";
  static void eval(In<"members", TSS<Int>> members, Out<TS<Int>> out) {
    out.set(static_cast<Int>(members.added().size() + members.removed().size()));
  }
};

struct SetPublicationGraph {
  static constexpr auto name = "set_publication_graph";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step) {
    return wire<CountChangedMembers>(w, wire<WholeSetPublisher>(w, step));
  }
};

struct ReplaySetWrites {
  static constexpr auto name = "replay_set_writes";
  static void eval(In<"step", TS<Int>> step, Out<TSS<Int>> out) {
    const auto publish_five = [&] {
      SetBuilder whole{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())};
      whole.insert(Int{5});
      apply_current_value(out.base(), whole.build().view());
    };
    switch (step.value()) {
    case 1:
      publish_five();
      break;
    case 2:
      apply_delta(out.base(), set_delta<Int>({8}, {}).view());
      apply_delta(out.base(), set_delta<Int>({}, {8}).view());
      break;
    case 3:
      apply_delta(out.base(), set_delta<Int>({}, {5}).view());
      apply_delta(out.base(), set_delta<Int>({5}, {}).view());
      break;
    case 4:
      apply_delta(out.base(), set_delta<Int>({8}, {}).view());
      publish_five();
      break;
    case 5:
      apply_delta(out.base(), set_delta<Int>({8}, {}).view());
      apply_delta(out.base(), set_delta<Int>({9}, {8}).view());
      break;
    case 6:
      // The redundant addition comes after the removal cancels the edit.
      apply_delta(out.base(), set_delta<Int>({8}, {}).view());
      apply_delta(out.base(), set_delta<Int>({5}, {8}).view());
      break;
    case 7: case 8: case 9:
    case 10: case 11: case 12: {
      const auto publish_empty = [&] {
        if (step.value() < 10) { out.begin_mutation(out.evaluation_time()).touch(); }
        else { apply_observed_delta(out.base(), set_delta<Int>({}, {}).view()); }
      };
      const auto position = (step.value() - 7) % 3;
      if (position == 0) { publish_empty(); }
      out.add(8);
      if (position == 1) { publish_empty(); }
      out.remove(8);
      if (position == 2) { publish_empty(); }
      break;
    }
    case 13:
      out.add(8);
      apply_delta(out.base(), set_delta<Int>({}, {}).view());
      out.remove(8);
      break;
    case 14: case 15: {
      auto stale = out.begin_mutation(out.evaluation_time() - TimeDelta{1});
      out.add(8);
      REQUIRE(stale.remove(Value{Int{8}}.view()));
      CHECK_FALSE(out.modified());
      if (step.value() == 15) { REQUIRE(stale.add(Value{Int{9}}.view())); }
      break;
    }
    case 16:
      out.add(8);
      out.clear();
      break;
    case 17: case 18: {
      const auto prior = out.last_modified_time();
      REQUIRE(out.remove(5));
      if (step.value() == 17) { out.clear(); }
      else { out.begin_mutation(out.evaluation_time()).touch(); }
      REQUIRE(out.add(5));
      if (step.value() == 17) {
        CHECK_FALSE(out.modified());
        CHECK(out.last_modified_time() == prior);
      }
      break;
    }
    case 19:
      out.clear();
      break;
    case 20: {
      const auto prior = out.last_modified_time();
      const Value five{Int{5}};
      REQUIRE(out.empty());
      out.clear();
      CHECK_FALSE(out.modified());
      CHECK(out.last_modified_time() == prior);
      CHECK(std::ranges::empty(out.data_view().removed()));
      CHECK(out.data_view().find_stored_slot(five.view()) == TS_DATA_NO_CHILD_ID);
      REQUIRE(out.begin_mutation(prior).add(five.view()));
      CHECK(out.modified());
      CHECK(out.last_modified_time() == out.evaluation_time());
      break;
    }
    case 21: {
      // A stale touch joins the window an inverse pair opened and cancelled.
      // The writer reads the joined tick before deferred delivery.
      const auto prior = out.last_modified_time();
      const auto now = out.evaluation_time();
      const auto stale_time = now - TimeDelta{1};
      REQUIRE(prior < stale_time);
      REQUIRE(out.add(8));
      REQUIRE(out.remove(8));
      CHECK_FALSE(out.modified());
      CHECK(out.last_modified_time() == prior);
      out.begin_mutation(stale_time).touch();
      CHECK(out.modified());
      CHECK(out.last_modified_time() == now);
      CHECK(std::ranges::empty(out.added()));
      CHECK(std::ranges::empty(out.removed()));
      break;
    }
    case 22: case 23: {
      // A generic mark publishes the window an inverse pair opened and
      // cancelled. The writer reads the tick at once (hgraph#2241).
      REQUIRE(out.add(8));
      REQUIRE(out.remove(8));
      CHECK_FALSE(out.modified());
      auto mutation = out.base().begin_mutation(out.evaluation_time());
      if (step.value() == 22) { mutation.mark_modified(); }
      else { mutation.mark_empty_delta(); }
      CHECK(out.modified());
      CHECK(out.last_modified_time() == out.evaluation_time());
      break;
    }
    case 26: case 27: {
      // A generic mark at a new time opens a fresh, empty window. It never
      // republishes the previous cycle's membership (hgraph#2245).
      auto mutation = out.base().begin_mutation(out.evaluation_time());
      if (step.value() == 26) { mutation.mark_modified(); }
      else { mutation.mark_empty_delta(); }
      CHECK(out.modified());
      CHECK(std::ranges::empty(out.added()));
      CHECK(std::ranges::empty(out.removed()));
      break;
    }
    case 25: {
      // A stale touch between inverse edits still publishes the window.
      const auto stale_time = out.evaluation_time() - TimeDelta{1};
      REQUIRE(out.last_modified_time() < stale_time);
      REQUIRE(out.add(8));
      out.begin_mutation(stale_time).touch();
      REQUIRE(out.remove(8));
      CHECK(out.modified());
      CHECK(out.last_modified_time() == out.evaluation_time());
      break;
    }
    case 24: {
      REQUIRE(out.base().begin_mutation(out.evaluation_time()).invalidate());
      CHECK_FALSE(out.valid());
      CHECK_FALSE(out.modified());
      CHECK(out.last_modified_time() == MIN_DT);
      break;
    }
    }
  }
};

struct ForwardedSetWrites {
  static Port<TSS<Int>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step) {
    return wire<stdlib::switch_>(w, key, stdlib::switch_cases({{Value{Str{"a"}}, fn<ReplaySetWrites>()}}), step)
        .as<TSS<Int>>();
  }
};

// The dictionary counterpart of ReplaySetWrites, for the generic publication
// paths a forwarded dictionary routes through its target (hgraph#2241).
struct ReplayDictWrites {
  static constexpr auto name = "replay_dict_writes";
  static void eval(In<"step", TS<Int>> step, Out<TSD<Int, TS<Int>>> out) {
    const auto now = out.evaluation_time();
    switch (step.value()) {
    case 1:
      out.set(1, Int{5});
      break;
    case 2: case 3: {
      auto mutation = out.base().begin_mutation(now);
      if (step.value() == 2) { mutation.mark_modified(); }
      else { mutation.mark_empty_delta(); }
      CHECK(out.modified());
      CHECK(out.last_modified_time() == now);
      CHECK(std::ranges::empty(out.modified_keys()));
      break;
    }
    case 4: {
      REQUIRE(out.base().begin_mutation(now).invalidate());
      CHECK_FALSE(out.valid());
      CHECK_FALSE(out.modified());
      CHECK(out.last_modified_time() == MIN_DT);
      break;
    }
    case 5: {
      // A stale touch joins the window an inverse pair opened and cancelled.
      const auto prior = out.last_modified_time();
      const auto stale_time = now - TimeDelta{1};
      REQUIRE(prior < stale_time);
      out.set(8, Int{1});
      REQUIRE(out.erase(8));
      CHECK_FALSE(out.modified());
      CHECK(out.last_modified_time() == prior);
      out.begin_mutation(stale_time).touch();
      CHECK(out.modified());
      CHECK(out.last_modified_time() == now);
      CHECK(std::ranges::empty(out.added_keys()));
      CHECK(std::ranges::empty(out.removed_keys()));
      break;
    }
    case 6: {
      // A stale touch between inverse edits still publishes the window.
      const auto stale_time = now - TimeDelta{1};
      REQUIRE(out.last_modified_time() < stale_time);
      out.set(8, Int{1});
      out.begin_mutation(stale_time).touch();
      REQUIRE(out.erase(8));
      CHECK(out.modified());
      CHECK(out.last_modified_time() == now);
      break;
    }
    }
  }
};

struct ForwardedDictWrites {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TS<Str>> key, Port<TS<Int>> step) {
    return wire<stdlib::switch_>(w, key, stdlib::switch_cases({{Value{Str{"a"}}, fn<ReplayDictWrites>()}}), step)
        .as<TSD<Int, TS<Int>>>();
  }
};

struct WatchSetWrites {
  static constexpr auto name = "watch_set_writes";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step) {
    return wire<CountChangedMembers>(w, wire<ReplaySetWrites>(w, step));
  }
};

struct EditNestedSet {
  static constexpr auto name = "edit_nested_set";
  static void eval(In<"step", TS<Int>> step, Out<TSD<Int, TSS<Int>>> out) {
    auto members = out[1];
    if (step.value() == 1) {
      members.add(5);
      return;
    }
    if (step.value() == 3) { out[2].add(9); }
    members.remove(5);
    members.add(5);
    CHECK_FALSE(members.modified());
  }
};

using PublicationBook = TSD<Int, Quote>;
using PublicationShelf = TSB<"PublicationShelf", Field<"tag", TS<Int>>, Field<"book", PublicationBook>,
                             Field<"members", TSS<Int>>>;

struct ReadShelf {
  static constexpr auto name = "read_publication_shelf";
  static void eval(In<"shelf", PublicationShelf> shelf, Out<TS<Int>> out) {
    auto book = shelf.field<"book">();
    REQUIRE(shelf.field<"tag">().value() == 9);
    REQUIRE(shelf.field<"members">().size() == 1);
    for (const auto &[key, quote] : book.items()) { REQUIRE(quote.valid()); }
    out.set(static_cast<Int>(book.size()));
  }
};

using OwnedCollections = TSB<"OwnedPublicationCollections",
    Field<"book", TSD<Int, TS<Int>>>, Field<"members", TSS<Int>>, Field<"readings", TSL<TS<Int>>>>;

struct WriteCollections {
  static constexpr auto name = "write_publication_collections";
  static void eval(In<"step", TS<Int>> step, Out<OwnedCollections> out) {
    auto book = out.field<"book">();
    auto members = out.field<"members">();
    auto readings = out.field<"readings">();
    if (step.value() == 1 || step.value() == 3) {
      auto now = out.evaluation_time();
      REQUIRE(book.base().begin_mutation(now).invalidate());
      REQUIRE(members.base().begin_mutation(now).invalidate());
      REQUIRE(readings.base().begin_mutation(now).invalidate());
      if (step.value() == 1) { return; }
    }
    book.set(step.value(), Int{5});
    members.add(step.value());
    readings.set(0, Int{5});
    if (step.value() == 0) { readings.set(1, Int{6}); }
  }
};

struct ReadCollections {
  static constexpr auto name = "read_publication_collections";
  static void eval(In<"clock", TS<Int>> clock,
                   In<"collections", OwnedCollections, InputActivity::Passive, InputValidity::Unchecked> collections,
                   Out<TS<Int>> out) {
    auto book = collections.field<"book">();
    auto members = collections.field<"members">();
    auto readings = collections.field<"readings">();
    if (clock.value() == 1) {
      for (const auto *endpoint : {&book.base(), &members.base(), &readings.base()}) {
        CHECK_FALSE(endpoint->valid());
        CHECK_FALSE(endpoint->modified());
        CHECK(endpoint->last_modified_time() == MIN_DT);
      }
    } else {
      CHECK(book.contains(clock.value()));
      CHECK(members.contains(clock.value()));
      CHECK(readings[0].value() == 5);
    }
    out.set(static_cast<Int>(book.size() + members.size() + readings.size()));
  }
};

struct CollectionInvalidationGraph {
  static constexpr auto name = "collection_invalidation_graph";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step) {
    return wire<ReadCollections>(w, step, wire<WriteCollections>(w, step));
  }
};
} // namespace

TEST_CASE("collection publication: whole sets tick only on initialization and membership changes") {
  CHECK_OUTPUT(eval_node<SetPublicationGraph>(values<Int>(0, 1, 2, 3, 4)), values<Int>(1, none, none, 1, none));
}

TEST_CASE("collection publication: cancelling TSS writes do not wake a direct subscriber") {
  // Add/remove an unheld member, remove/restore a held one, then restore
  // the whole set. The final pair of deltas still adds 9.
  const auto steps = values<Int>(1, 2, 3, 4, 5);
  CHECK_OUTPUT(eval_node<ReplaySetWrites>(steps),
               values<Value>(set_delta<Int>({5}, {}), none, none, none, set_delta<Int>({9}, {})));
  CHECK_OUTPUT(eval_node<WatchSetWrites>(steps), values<Int>(1, none, none, none, 1));

  // An unset set becomes valid and empty once. Repeating the pair is silent.
  CHECK_OUTPUT(eval_node<ReplaySetWrites>(values<Int>(2, 2)), values<Value>(set_delta<Int>({}, {}), none));
  CHECK_OUTPUT(eval_node<WatchSetWrites>(values<Int>(2, 2)), values<Int>(0, none));

  // Explicit empty publications survive before, between and after inverse edits.
  // An authored no-effect delta between the edits does not request a publication.
  CHECK_OUTPUT(eval_node<WatchSetWrites>(values<Int>(1, 6, 7, 8, 9, 10, 11, 12, 13)),
               values<Int>(1, none, 0, 0, 0, 0, 0, 0, none));
  CHECK_OUTPUT(eval_node<WatchSetWrites>(values<Int>(1, 14, 15)), values<Int>(1, none, 1));
  CHECK_OUTPUT(eval_node<WatchSetWrites>(values<Int>(16, 16)), values<Int>(0, none));

  // A redundant clear between inverse edits is silent. Only an explicit
  // touch requests an empty tick. Clear still validates and removes members.
  CHECK_OUTPUT(eval_node<WatchSetWrites>(values<Int>(1, 17, 18)), values<Int>(1, none, 0));
  CHECK_OUTPUT(eval_node<WatchSetWrites>(values<Int>(19, 19, 1, 19, 19)), values<Int>(0, none, 1, 1, none));

  // The silent clear retires the previous removal before an older replay joins this window.
  const auto replay = values<Int>(1, 19, 20);
  const auto expected = values<Value>(set_delta<Int>({5}, {}), set_delta<Int>({}, {5}), set_delta<Int>({5}, {}));
  CHECK_OUTPUT(eval_node<ReplaySetWrites>(replay), expected);
  CHECK_OUTPUT(eval_node<WatchSetWrites>(replay), values<Int>(1, 1, 1));
  stdlib::register_standard_operators();
  CHECK_OUTPUT(eval_node<ForwardedSetWrites>(values<Str>(Str{"a"}, none, none), replay), expected);
  CHECK_OUTPUT(eval_node<ForwardedSetWrites>(values<Str>(Str{"a"}, none), values<Int>(16, 16)),
               values<Value>(set_delta<Int>({}, {}), none));

  // A stale touch joining an open, cancelled window publishes one empty
  // tick at the window's time, directly and through a forwarded set.
  const auto stale_touch = values<Int>(1, none, 21);
  const auto stale_touch_expected = values<Value>(set_delta<Int>({5}, {}), none, set_delta<Int>({}, {}));
  CHECK_OUTPUT(eval_node<ReplaySetWrites>(stale_touch), stale_touch_expected);
  CHECK_OUTPUT(eval_node<WatchSetWrites>(stale_touch), values<Int>(1, none, 0));
  CHECK_OUTPUT(eval_node<ForwardedSetWrites>(values<Str>(Str{"a"}, none, none), stale_touch), stale_touch_expected);
}

TEST_CASE("collection publication: forwarded TSS and TSD generic writes keep the link on the target's clock") {
  // hgraph#2241: mark_modified, mark_empty_delta, invalidate and a stale
  // touch on a forwarded collection publish what the direct output does,
  // and the writer reads the result before deferred delivery.
  stdlib::register_standard_operators();
  const auto keys = values<Str>(Str{"a"}, none, none, none, none, none, none, none, none);

  const auto set_steps = values<Int>(1, 22, 23, 24, 1, none, 21, none, 25);
  const auto set_expected = values<Value>(set_delta<Int>({5}, {}), set_delta<Int>({}, {}), set_delta<Int>({}, {}),
                                          none, set_delta<Int>({5}, {}), none, set_delta<Int>({}, {}), none,
                                          set_delta<Int>({}, {}));
  CHECK_OUTPUT(eval_node<ReplaySetWrites>(set_steps), set_expected);
  CHECK_OUTPUT(eval_node<ForwardedSetWrites>(keys, set_steps), set_expected);

  const auto fresh_marks = values<Int>(1, 26, 1, 27);
  const auto fresh_expected = values<Value>(set_delta<Int>({5}, {}), set_delta<Int>({}, {}), none,
                                            set_delta<Int>({}, {}));
  CHECK_OUTPUT(eval_node<ReplaySetWrites>(fresh_marks), fresh_expected);
  CHECK_OUTPUT(eval_node<ForwardedSetWrites>(values<Str>(Str{"a"}, none, none, none), fresh_marks), fresh_expected);

  const auto dict_steps = values<Int>(1, 2, 3, 4, 1, none, 5, none, 6);
  const auto dict_expected = values<Value>(dict_delta<Int, TS<Int>>({{1, 5}}), dict_delta<Int, TS<Int>>({}),
                                           dict_delta<Int, TS<Int>>({}), none,
                                           dict_delta<Int, TS<Int>>({{1, 5}}), none, dict_delta<Int, TS<Int>>({}),
                                           none, dict_delta<Int, TS<Int>>({}));
  CHECK_OUTPUT(eval_node<ReplayDictWrites>(dict_steps), dict_expected);
  CHECK_OUTPUT(eval_node<ForwardedDictWrites>(keys, dict_steps), dict_expected);
}

TEST_CASE("collection publication: an empty clear preserves a sampled TSS removal") {
  const auto *schema = schema_descriptor<TSS<Int>>::ts_meta();
  TSOutput first{schema}, empty{schema}, forwarded{TSEndpointSchema::peered(schema)};
  const auto t1 = MIN_ST, t2 = t1 + MIN_TD;
  const Value five{Int{5}};
  apply_delta(first.view(t1), set_delta<Int>({5}, {}).view());
  apply_observed_delta(empty.view(t1), set_delta<Int>({}, {}).view());
  forwarded.view(t1).bind_forwarding_target(first.view(t1));

  auto out = forwarded.view(t2);
  out.bind_forwarding_target_sampled(empty.view(t2));
  const auto check_removal = [&] {
    CHECK(out.modified());
    CHECK(out.last_modified_time() == t2);
    CHECK_FALSE(std::ranges::empty(out.as_set().removed()));
    const auto delta = out.delta_value();
    REQUIRE(delta.has_value());
    CHECK(delta.as_bundle().at("added").as_set().empty());
    CHECK(delta.as_bundle().at("removed").as_set().contains(five.view()));
  };
  check_removal();
  auto mutation = out.as_set().begin_mutation(t2);
  SECTION("clear only advances the empty producer's window") {
    mutation.clear();
  }
  SECTION("clear cancels a temporary producer addition") {
    const Value eight{Int{8}};
    REQUIRE(mutation.add(eight.view()));
    REQUIRE(out.delta_value().as_bundle().at("added").as_set().contains(eight.view()));
    mutation.clear();
  }
  CHECK_FALSE(empty.view(t2).modified());
  CHECK(empty.view(t2).last_modified_time() == t1);
  check_removal();
}

TEST_CASE("collection publication: cancelling nested TSS writes preserve a sibling's delta") {
  const auto first = dict_delta<Int, TSS<Int>>({{1, set_delta<Int>({5}, {})}});
  const auto sibling = dict_delta<Int, TSS<Int>>({{2, set_delta<Int>({9}, {})}});
  CHECK_OUTPUT(eval_node<EditNestedSet>(values<Int>(1, 2, 3)), values<Value>(first, none, sibling));
}

TEST_CASE("collection publication: whole set and dictionary assignments preserve first and changed writes") {
  const auto integer = ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
  const Int key = 1, price = 7;
  SetBuilder members{integer};
  members.insert(key);
  MapBuilder entries{integer, integer};
  entries.set_item_copy(&key, &price);
  const auto populated_set = members.build(), populated_dict = entries.build();
  const auto check = [&](const TSValueTypeMetaData *schema, const Value &populated, bool equal_child_ticks) {
    const Value empty{ValuePlanFactory::instance().type_for(schema->value_schema)};
    enum class Write { current, copy, move };
    for (auto mode : {Write::current, Write::copy, Write::move}) {
      TSOutput owner{schema};
      DateTime last = MIN_DT;
      for (Int step = 0; step < 6; ++step) {
        const auto now = MIN_ST + step * MIN_TD;
        auto out = owner.view(now);
        Value value{step == 2 || step == 3 ? populated : empty};
        const bool expected = step == 0 || step == 2 || (step == 3 && equal_child_ticks) || step == 4;
        CAPTURE(schema->kind, static_cast<int>(mode), step);
        if (mode == Write::current) {
          apply_current_value(out, value.view());
        } else if (mode == Write::copy) {
          CHECK(out.begin_mutation(now).copy_value_from(value.view()) == expected);
        } else if (schema->kind == TSTypeKind::TSD) {
          auto mutation = out.data_view().as_dict().begin_mutation(now);
          CHECK(mutation.move_value_from(std::move(value)) == expected);
        } else {
          CHECK(out.begin_mutation(now).move_value_from(std::move(value)) == expected);
        }
        if (expected) { last = now; }
        CHECK(out.valid());
        CHECK(out.modified() == expected);
        CHECK(out.last_modified_time() == last);
      }
    }
  };
  check(schema_descriptor<TSS<Int>>::ts_meta(), populated_set, false);
  check(schema_descriptor<TSD<Int, TS<Int>>>::ts_meta(), populated_dict, true);
}

TEST_CASE("collection publication: sparse bundle fields update only effective dictionary children") {
  const auto empty_quote = [] { return tsb_delta<Quote>(std::nullopt, std::nullopt); };
  const auto new_quote = [&] { return dict_delta<Int, Quote>({{1, empty_quote()}}); };
  const auto remove_first = [] { return dict_delta<Int, Quote>({}, {1}); };
  const auto no_membership_change = [] { return set_delta<Int>({}, {}); };

  for (const bool named : {false, true}) {
    CAPTURE(named);
    const auto book_patch = [&](Value child) {
      if (!named) { return tsb_delta<PublicationShelf>(std::nullopt, std::move(child), std::nullopt); }
      BundleBuilder patch{ValuePlanFactory::instance().type_for(schema_descriptor<PublicationShelf>::ts_meta()->delta_value_schema)};
      patch.set("book", std::move(child));
      return patch.build();
    };
    const auto first = tsb_delta<PublicationShelf>(Int{9}, new_quote(), set_delta<Int>({4}, {}));
    const auto empty_set_patch = tsb_delta<PublicationShelf>(std::nullopt, std::nullopt, no_membership_change());
    CHECK_OUTPUT(eval_node<ReadShelf>(values<Value>(first, book_patch(new_quote()), empty_set_patch,
                    book_patch(dict_delta<Int, Quote>({{2, empty_quote()}})), book_patch(remove_first()), book_patch(remove_first()))),
                 values<Int>(1, none, none, 2, 1, none));
  }
}

TEST_CASE("collection publication: invalidation discards owned keys members and growing positions") {
  CHECK_OUTPUT(eval_node<CollectionInvalidationGraph>(values<Int>(0, 1, 2, 3)), values<Int>(4, 0, 3, 3));
}

TEST_CASE("collection publication: whole invalidation preserves removal-cycle child references") {
  const auto exercise = []<typename S>() {
    const auto *schema = schema_descriptor<S>::ts_meta();
    TSOutput output{schema};
    TSInput observer{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    const auto start = MIN_ST;
    observer.view(nullptr, start).bind_output(output.view(start));
    const auto now = start + MIN_TD;
    const auto later = now + MIN_TD;
    const auto write = [&](DateTime at, Int key, Int value) {
      if constexpr (std::is_same_v<S, HeldBook>) {
        apply_delta(output.view(at), dict_delta<Int, TS<Int>>({{key, value}}).view());
      } else {
        apply_delta(output.view(at), dynamic_list_delta<TS<Int>>({{static_cast<std::size_t>(key), value}}).view());
      }
    };
    const auto child = [&](DateTime at, Int key) {
      auto parent = output.view(at);
      if constexpr (std::is_same_v<S, HeldBook>) {
        auto dict = parent.as_dict();
        return dict.at(Value{key}.view());
      } else {
        auto list = parent.as_list();
        return list.at(static_cast<std::size_t>(key));
      }
    };
    write(start, 0, 10);
    write(start, 1, 20);
    auto first = child(now, 0);
    auto second = child(now, 1);
    const TimeSeriesReference first_ref{first}, second_ref{second};

    if constexpr (std::is_same_v<S, HeldBook>) {
      apply_delta(output.view(now), dict_delta<Int, TS<Int>>({}, {1}).view());
    } else {
      auto parent = output.view(now);
      parent.as_list().resize(1);
    }
    REQUIRE(output.view(now).begin_mutation(now).invalidate());
    CHECK_FALSE(first_ref.is_valid(now));
    REQUIRE(second_ref.is_valid(now));
    CHECK(second.value().template checked_as<Int>() == 20);
    CHECK(second.last_modified_time() == start);

    write(now, 0, 30);
    const auto delta = capture_delta(observer.view(nullptr, now));
    if constexpr (std::is_same_v<S, HeldBook>) {
      CHECK((delta.view() == dict_delta<Int, TS<Int>>({{0, 30}}, {1}).view()));
    } else {
      CHECK((delta.view() == dynamic_list_delta<TS<Int>>({{0, 30}}, {1}, 1).view()));
    }
    REQUIRE(first_ref.is_valid(now));
    CHECK(first.value().template checked_as<Int>() == 30);
    CHECK(second_ref.is_valid(now));
    CHECK_FALSE(second_ref.is_valid(later));
    write(later, 1, 40);
    CHECK_FALSE(second_ref.is_valid(later));
    CHECK(child(later, 1).value().template checked_as<Int>() == 40);
  };
  SECTION("dictionary") { exercise.template operator()<HeldBook>(); }
  SECTION("growing list") { exercise.template operator()<TSL<TS<Int>>>(); }
}

namespace {
using RetainedBook = TSD<Int, Quote>;
using RetainedRows = TSL<Quote>;

template <typename S> struct WriteRetainedQuote {
  static constexpr auto name = "write_retained_quote";
  static void eval(In<"step", TS<Int>> step, Out<S> out) {
    const auto now = out.evaluation_time();
    const auto write_quote = [&](Int index, Value quote) {
      if constexpr (std::is_same_v<S, RetainedBook>) {
        apply_delta(out.base(), dict_delta<Int, Quote>({{index, std::move(quote)}}).view());
      } else {
        apply_delta(out.base(), dynamic_list_delta<Quote>({{static_cast<std::size_t>(index), std::move(quote)}}).view());
      }
    };
    const auto remove_second = [&] {
      if constexpr (std::is_same_v<S, RetainedBook>) {
        apply_delta(out.base(), dict_delta<Int, Quote>({}, {1}).view());
      } else {
        out.resize(1);
      }
    };
    if (step.value() == 0) {
      write_quote(0, tsb_delta<Quote>(Int{10}, std::nullopt));
      write_quote(1, tsb_delta<Quote>(Int{20}, std::nullopt));
      return;
    }
    remove_second();
    auto removed = out.removed_items();
    auto entry = *removed.begin();
    auto retained = entry.second.as_bundle();
    auto bid = retained.at("bid");
    REQUIRE(bid.valid());
    const auto saved_price = bid.value().template checked_as<Int>();
    const auto saved_time = bid.last_modified_time();

    REQUIRE(out.base().begin_mutation(now).invalidate());
    CHECK_FALSE(out.base().begin_mutation(now).invalidate());
    CHECK_FALSE(out.valid());
    CHECK_FALSE(out.modified());
    CHECK(bid.value().template checked_as<Int>() == saved_price);
    CHECK(bid.last_modified_time() == saved_time);

    write_quote(0, tsb_delta<Quote>(std::nullopt, Int{7}));
    if constexpr (std::is_same_v<S, RetainedBook>) {
      CHECK_FALSE(out[1].valid());
      auto removed_values = out.base().delta_value().as_bundle().at("removed").as_set();
      CHECK(removed_values.contains(Value{Int{1}}.view()));
    }
    write_quote(1, tsb_delta<Quote>(std::nullopt, std::nullopt));
    REQUIRE(out[1].valid());
    CHECK_FALSE(out[1].template field<"bid">().valid());
    if (step.value() == 1) {
      write_quote(1, tsb_delta<Quote>(Int{25}, std::nullopt));
      remove_second();
      write_quote(1, tsb_delta<Quote>(std::nullopt, std::nullopt));
      // Any return starts empty, with or without a reset (hgraph#2448).
      CHECK_FALSE(out[1].template field<"bid">().valid());
      write_quote(1, tsb_delta<Quote>(Int{30}, std::nullopt));
    }
  }
};

template <typename S> struct ReadRetainedQuote {
  static constexpr auto name = "read_retained_quote";
  static void eval(In<"quotes", S> quotes, Out<TS<Int>> out) {
    auto bid = quotes[1].template field<"bid">();
    out.set(bid.valid() ? bid.value() : Int{-1});
  }
};

template <typename S> struct RetainedQuoteGraph {
  static constexpr auto name = "retained_quote_graph";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step) {
    return wire<ReadRetainedQuote<S>>(w, wire<WriteRetainedQuote<S>>(w, step));
  }
};
} // namespace

TEST_CASE("collection publication: whole-owner invalidation resets previously removed children only upon revival") {
  const auto steps = values<Int>(0, 1, 2);
  CHECK_OUTPUT(eval_node<RetainedQuoteGraph<RetainedBook>>(steps), values<Int>(20, 30, -1));
  CHECK_OUTPUT(eval_node<RetainedQuoteGraph<RetainedRows>>(steps), values<Int>(20, 30, -1));
}

namespace {
template <typename S> struct WriteOwnedWindows {
  static constexpr auto name = "write_recreated_windows";
  static void eval(In<"step", TS<Int>> step, Out<S> out) {
    const auto now = out.evaluation_time();
    if (step.value() == 0) {
      out[0].push(Int{1});
    } else if (step.value() == 1) {
      if constexpr (std::is_same_v<S, TSL<TSWDuration<Int, 4, 0>>>) {
        out.resize(1);
      } else {
        static_cast<void>(out.erase(Int{1}));
      }
      auto removed = out.removed_items();
      auto entry = *removed.begin();
      auto retained = entry.second.as_window();
      REQUIRE(out.base().begin_mutation(now).invalidate());
      CHECK(retained.at(0).template checked_as<Int>() == 20);
      CHECK(retained.time_at(0) == now - MIN_TD);
    } else {
      REQUIRE(out.base().begin_mutation(now).invalidate());
    }
    out[1].push(Int{20} + step.value());
  }
};

template <typename S> struct ReadOwnedWindow {
  static constexpr auto name = "read_recreated_window";
  static void eval(In<"items", S> items, Out<TS<Int>> out) {
    auto window = items[1];
    if (window.empty()) { out.set(Int{-1}); return; }
    REQUIRE(window.size() == 1);
    CHECK(window.time_at(0) == items.evaluation_time());
    out.set(window.at(0));
  }
};

template <typename S> struct RecreatedWindowGraph {
  static constexpr auto name = "recreated_window_graph";
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> step) {
    return wire<ReadOwnedWindow<S>>(w, wire<WriteOwnedWindows<S>>(w, step));
  }
};
} // namespace

TEST_CASE("collection publication: recreated count and duration window children start with fresh history") {
  using CountBook = TSD<Int, TSW<Int, 4, 0>>;
  using DurationRows = TSL<TSWDuration<Int, 4, 0>>;
  const auto steps = values<Int>(0, 1, 2, none, none, none, none, none);
  CHECK_OUTPUT(eval_node<RecreatedWindowGraph<CountBook>>(steps), values<Int>(20, 21, 22, none, none, none, none, none));
  CHECK_OUTPUT(eval_node<RecreatedWindowGraph<DurationRows>>(steps), values<Int>(20, 21, 22, none, none, none, none, -1));
}

TEST_CASE("fixed TSL of size zero: empty publication, quiet repeats, invalidation and bounds") {
  auto &registry = TypeRegistry::instance();
  const auto *int_meta = scalar_descriptor<Int>::value_meta();
  const auto *ts_int = schema_descriptor<TS<Int>>::ts_meta();
  const auto *schema = schema_descriptor<TSL<TS<Int>, 0>>::ts_meta();
  REQUIRE(schema == registry.tsl(ts_int, 0));
  REQUIRE_FALSE(schema->is_unbounded_tsl());
  REQUIRE(schema->fixed_size() == 0);
  REQUIRE(schema->value_schema->is_fixed_size());

  const Value empty_list{ValuePlanFactory::instance().type_for(schema->value_schema)};
  const Value empty_patch = list_delta<TS<Int>>({});
  const auto one_elem_schema = registry.fixed_list(int_meta, 1);
  const Value one_elem_list{ValuePlanFactory::instance().type_for(one_elem_schema)};

  enum class Write { current, copy, move, delta };
  for (auto mode : {Write::current, Write::copy, Write::move, Write::delta}) {
    CAPTURE(static_cast<int>(mode));
    TSOutput output{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));

    // Fresh fixed size-0 list starts invalid and empty.
    auto fresh_out = output.view(MIN_ST);
    CHECK(fresh_out.as_list().empty());
    CHECK(fresh_out.as_list().size() == 0);
    CHECK_FALSE(fresh_out.valid());
    CHECK_FALSE(fresh_out.all_valid());
    CHECK_FALSE(fresh_out.modified());
    CHECK(fresh_out.last_modified_time() == MIN_DT);

    const auto write_empty = [&](DateTime now) {
      auto out = output.view(now);
      if (mode == Write::current) {
        apply_current_value(out, empty_list.view());
      } else if (mode == Write::copy) {
        static_cast<void>(out.begin_mutation(now).copy_value_from(empty_list.view()));
      } else if (mode == Write::move) {
        Value copy{empty_list};
        static_cast<void>(out.begin_mutation(now).move_value_from(std::move(copy)));
      } else {
        apply_delta(out, empty_patch.view());
      }
    };

    // First empty publication validates and ticks.
    write_empty(MIN_ST);
    {
      auto out = output.view(MIN_ST);
      auto in = input.view(nullptr, MIN_ST);
      CHECK(out.valid());
      CHECK(out.all_valid());
      CHECK(out.modified());
      CHECK(out.last_modified_time() == MIN_ST);
      CHECK(out.value().as_list().empty());
      CHECK(in.valid());
      CHECK(in.all_valid());
      CHECK(in.modified());
      CHECK(in.as_list().size() == 0);
      CHECK(in.as_list().empty());
      const Value captured = capture_delta(in);
      CHECK(captured.view().equals(empty_patch.view()));
      CHECK(delta_is_observable(in, captured.view()));
    }

    // Repeated empty write stays quiet.
    const auto t1 = MIN_ST + MIN_TD;
    write_empty(t1);
    CHECK(output.view(t1).valid());
    CHECK(output.view(t1).all_valid());
    CHECK_FALSE(output.view(t1).modified());
    CHECK(output.view(t1).last_modified_time() == MIN_ST);
    CHECK_FALSE(input.view(nullptr, t1).modified());

    // Observed replay ticks even when already valid.
    const auto t2 = t1 + MIN_TD;
    apply_observed_delta(output.view(t2), empty_patch.view());
    CHECK(output.view(t2).valid());
    CHECK(output.view(t2).modified());
    CHECK(output.view(t2).last_modified_time() == t2);
    CHECK(delta_is_observable(input.view(nullptr, t2), capture_delta(input.view(nullptr, t2)).view()));

    // Invalidation clears validity, and a subsequent empty publication re-validates.
    const auto t3 = t2 + MIN_TD;
    CHECK(output.view(t3).begin_mutation(t3).invalidate());
    CHECK_FALSE(output.view(t3).valid());
    CHECK_FALSE(output.view(t3).all_valid());
    CHECK_FALSE(output.view(t3).modified());
    CHECK(output.view(t3).last_modified_time() == MIN_DT);

    const auto t4 = t3 + MIN_TD;
    write_empty(t4);
    CHECK(output.view(t4).valid());
    CHECK(output.view(t4).modified());
    CHECK(output.view(t4).last_modified_time() == t4);
  }

  // Bounds enforcement on fixed TSL of size 0.
  TSOutput output{schema};
  TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
  input.view(nullptr, MIN_ST).bind_output(output.view(MIN_ST));
  auto out = output.view(MIN_ST);
  auto in = input.view(nullptr, MIN_ST);
  auto list_out = out.as_list();
  auto list_in = in.as_list();

  CHECK_THROWS_AS(list_out.at(0), std::out_of_range);
  CHECK_THROWS_AS(list_out[0], std::out_of_range);
  CHECK_THROWS_AS(list_in.at(0), std::out_of_range);
  CHECK_THROWS_AS(list_in[0], std::out_of_range);
  CHECK_THROWS_AS(list_out.resize(0), std::logic_error);
  CHECK_THROWS_AS(list_out.resize(1), std::logic_error);
  CHECK_THROWS_AS(apply_delta(out, list_delta<TS<Int>>({{0, 1}}).view()), std::out_of_range);
  CHECK_THROWS_AS(apply_delta(out, list_delta<TS<Int>>({}, {0}).view()), std::out_of_range);
  CHECK_THROWS_AS(apply_delta(out, dynamic_list_delta<TS<Int>>({}, {}, 0).view()), std::invalid_argument);
  CHECK_THROWS_AS(apply_delta(out, dynamic_list_delta<TS<Int>>({}, {}, 1).view()), std::invalid_argument);
  CHECK_THROWS_AS(apply_current_value(out, one_elem_list.view()), std::invalid_argument);
  CHECK_THROWS_AS(out.begin_mutation(MIN_ST).copy_value_from(one_elem_list.view()), std::invalid_argument);
  Value bad_copy{one_elem_list};
  CHECK_THROWS_AS(out.begin_mutation(MIN_ST).move_value_from(std::move(bad_copy)), std::invalid_argument);
}

namespace {
using CopyInner = TSD<Int, TS<Int>>;
using CopyRow = TSB<"CopyRow", Field<"a", TS<Int>>, Field<"d", CopyInner>>;

TSDataView copy_entry(const TSDataView &dict, Int key, DateTime now) {
  auto view = dict.as_dict();
  auto mutation = view.begin_mutation(now);
  return mutation.at(Value{key}.view());
}

void copy_put(const TSDataView &dict, Int key, Int value, DateTime now) {
  static_cast<void>(copy_entry(dict, key, now).begin_mutation(now).copy_value_from(Value{value}.view()));
}
} // namespace

TEST_CASE("whole dictionary copy keeps a key whose value is unset (hgraph#2369)") {
  const auto *schema = schema_descriptor<CopyInner>::ts_meta();
  TSOutput source{schema}, target{schema};
  const auto from = source.data_view(), to = target.data_view();
  const auto copy = [&](DateTime now) { return to.begin_mutation(now).copy_value_from(from.value()); };
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD, t3 = t2 + MIN_TD, t4 = t3 + MIN_TD, t5 = t4 + MIN_TD;

  copy_put(from, 7, 1, t1);
  CHECK(copy(t1));

  copy_put(from, 7, 2, t2);
  static_cast<void>(copy_entry(from, 8, t2));
  CHECK(copy(t2));
  CHECK(to.value().equals(from.value()));
  CHECK(to.as_dict().contains(Value{Int{8}}.view()));
  CHECK_FALSE(copy_entry(to, 8, t2).has_current_value());

  copy_put(from, 8, 5, t3);
  CHECK(copy(t3));
  CHECK(copy_entry(to, 8, t3).value().checked_as<Int>() == 5);

  CHECK(copy_entry(from, 8, t4).begin_mutation(t4).invalidate());
  CHECK(copy(t4));
  CHECK(to.as_dict().contains(Value{Int{8}}.view()));
  CHECK_FALSE(copy_entry(to, 8, t4).has_current_value());

  // A key that is held and unset on both sides publishes nothing.
  TSOutput hole{schema}, held{schema};
  static_cast<void>(copy_entry(hole.data_view(), 8, t4));
  CHECK(held.data_view().begin_mutation(t4).copy_value_from(hole.data_view().value()));
  CHECK_FALSE(held.data_view().begin_mutation(t5).copy_value_from(hole.data_view().value()));
  CHECK_FALSE(held.data_view().modified(t5));
}

TEST_CASE("whole bundle and list copies replace a nested dictionary (hgraph#2325)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  auto &registry = TypeRegistry::instance();
  const auto *inner = schema_descriptor<CopyInner>::ts_meta();
  for (const auto *schema : {schema_descriptor<CopyRow>::ts_meta(), registry.tsl(inner, 2), registry.tsl(inner)}) {
    CAPTURE(schema->name());
    TSData source{TSDataPlanFactory::instance().data_type_for(schema)};
    TSData target{TSDataPlanFactory::instance().data_type_for(schema)};
    const auto from = source.view(), to = target.view();
    if (schema->is_unbounded_tsl()) { from.as_list().resize(2, t1); }
    copy_put(from.indexed_child_at(1), 7, 1, t1);
    copy_put(from.indexed_child_at(1), 9, 9, t1);

    CHECK(to.begin_mutation(t1).copy_value_from(from.value()));
    CHECK(to.modified(t1));
    CHECK(to.indexed_child_at(1).modified(t1));
    CHECK(to.value().equals(from.value()));

    copy_put(from.indexed_child_at(1), 7, 2, t2);
    {
      const auto child = from.indexed_child_at(1);
      auto dict = child.as_dict();
      CHECK(dict.begin_mutation(t2).erase(Value{Int{9}}.view()));
    }
    CHECK(to.begin_mutation(t2).copy_value_from(from.value()));
    CHECK(to.value().equals(from.value()));
    const auto copied = to.indexed_child_at(1);
    CHECK_FALSE(copied.as_dict().contains(Value{Int{9}}.view()));
  }
}

TEST_CASE("whole list and bundle writes skip a position that is unset in the source (hgraph#2325)") {
  using Pair = TSB<"CopyPair", Field<"a", TS<Int>>, Field<"b", TS<Int>>>;
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD, t3 = t2 + MIN_TD;
  auto &registry = TypeRegistry::instance();
  const auto *element = schema_descriptor<TS<Int>>::ts_meta();
  for (const auto *schema : {schema_descriptor<Pair>::ts_meta(), registry.tsl(element, 2), registry.tsl(element)}) {
    for (const bool move : {false, true}) {
      CAPTURE(schema->name(), move);
      TSData source{TSDataPlanFactory::instance().data_type_for(schema)};
      TSData target{TSDataPlanFactory::instance().data_type_for(schema)};
      const auto from = source.view(), to = target.view();
      const auto put = [&](std::size_t index, Int value, DateTime now) {
        static_cast<void>(from.indexed_child_at(index).begin_mutation(now).copy_value_from(Value{value}.view()));
      };
      const auto write = [&](DateTime now) {
        if (!move) { return to.begin_mutation(now).copy_value_from(from.value()); }
        return to.begin_mutation(now).move_value_from(Value{from.value()});
      };
      if (schema->is_unbounded_tsl()) { from.as_list().resize(2, t1); }

      // A position that neither side has set stays unset.
      put(1, 1, t1);
      CHECK(write(t1));
      CHECK_FALSE(to.indexed_child_at(0).has_current_value());
      CHECK(to.value().equals(from.value()));

      put(0, 2, t2);
      CHECK(write(t2));
      CHECK(to.value().equals(from.value()));

      // A position that the source has lost keeps its value and does not tick.
      CHECK(from.indexed_child_at(0).begin_mutation(t3).invalidate());
      put(1, 3, t3);
      CHECK(write(t3));
      CHECK(to.indexed_child_at(0).value().checked_as<Int>() == 2);
      CHECK_FALSE(to.indexed_child_at(0).modified(t3));
      CHECK(to.indexed_child_at(1).value().checked_as<Int>() == 3);
      CHECK(to.indexed_child_at(1).modified(t3));
    }
  }
}

namespace {
// Keys named by the live, then by each ``valid_*`` range of a dictionary, on
// the input and on the data view beneath it, as digits.
template <typename List> struct ObserveValidRanges {
  static constexpr auto name = "observe_valid_ranges";
  static void eval(In<"d", TSD<Int, List>, InputValidity::Unchecked> d,
                   Out<TS<Str>> out) {
    const auto dict = d.base().as_dict();
    const auto &data = dict.data_view();
    std::string text;
    const auto close = [&](std::vector<Int> keys) {
      std::ranges::sort(keys);
      for (const Int key : keys) { text += std::to_string(key); }
      text += '|';
    };
    const auto keys = [&](auto range) {
      std::vector<Int> found;
      for (const auto &key : range) { found.push_back(key.template checked_as<Int>()); }
      close(std::move(found));
    };
    const auto items = [&](auto range) {
      std::vector<Int> found;
      for (const auto &[key, child] : range) { found.push_back(key.template checked_as<Int>()); }
      close(std::move(found));
    };
    const auto count = [&](auto range) {
      Int found = 0;
      for ([[maybe_unused]] const auto &child : range) { ++found; }
      close({found});
    };
    keys(dict.keys());
    keys(dict.valid_keys());
    items(dict.valid_items());
    count(dict.valid_values());
    keys(data.valid_keys());
    items(data.valid_items());
    count(data.valid_values());
    out.set(text);
  }
};

template <typename List> void check_valid_ranges() {
  // Two list children; child 1 loses every element, then regains one.
  std::optional<std::size_t> size;
  if constexpr (std::same_as<List, TSL<TS<Int>>>) { size = 2; }
  CHECK_OUTPUT((eval_node<ObserveValidRanges<List>>(
                   testing::values<Value>(
                       dict_delta<Int, List>({{1, list_delta<TS<Int>>({{0, 10}, {1, 20}}, {}, size)},
                                              {2, list_delta<TS<Int>>({{0, 1}, {1, 2}}, {}, size)}}),
                       dict_delta<Int, List>({{1, list_delta<TS<Int>>({}, {0, 1})}}),
                       dict_delta<Int, List>({{1, list_delta<TS<Int>>({{1, 5}})}})))),
               testing::values<Str>(Str{"12|12|12|2|12|12|2|"}, Str{"12|2|2|1|2|2|1|"},
                                    Str{"12|12|12|2|12|12|2|"}));
}
} // namespace

TEST_CASE("ts_data: a dictionary's valid ranges agree once a list child loses every element (hgraph#2324)") {
  check_valid_ranges<TSL<TS<Int>, 2>>();
  check_valid_ranges<TSL<TS<Int>>>();
}

namespace
{
    using hgraph::Int;
    using SetByKey = hgraph::TSD<Int, hgraph::TSS<Int>>;
    using DictByKey = hgraph::TSD<Int, hgraph::TSD<Int, hgraph::TS<Int>>>;

    template <typename Range>
    std::string sorted_ints(const Range &range)
    {
        std::vector<Int> members;
        for (const auto &member : range) { members.push_back(member.template checked_as<Int>()); }
        std::ranges::sort(members);
        return fmt::format("[{}]", fmt::join(members, ","));
    }

    /** What a node reads on the set under each key, and what a capture of the whole input holds for it. */
    struct ReadInnerSets
    {
        static constexpr auto name = "read_inner_sets";
        static void eval(hgraph::In<"d", SetByKey> d, hgraph::Out<hgraph::TS<hgraph::Str>> out)
        {
            std::map<Int, std::string> entries;
            const auto dict = d.base().as_dict();
            const auto delta = hgraph::capture_delta(d.base());
            const auto modified = delta.view().as_bundle().at("modified").as_map();
            for (const auto [key, child] : dict.items())
            {
                if (!modified.contains(key)) { continue; }
                const auto set = child.as_set();
                std::size_t added_slots = 0, asked = 0;
                for (std::size_t slot = 0; slot < set.slot_capacity(); ++slot)
                {
                    added_slots += set.slot_live(slot) && set.slot_added(slot);
                    asked += set.slot_live(slot) && set.was_added(set.at_slot(slot));
                }
                const auto change = modified.at(key).as_bundle();
                CHECK(sorted_ints(set.added()) == sorted_ints(change.at("added").as_set()));
                CHECK(sorted_ints(set.removed()) == sorted_ints(change.at("removed").as_set()));
                CHECK(sorted_ints(set.added_values()) == sorted_ints(set.added()));
                CHECK(sorted_ints(set.removed_values()) == sorted_ints(set.removed()));
                entries[key.template checked_as<Int>()] = fmt::format(
                    "+{} -{} n{}{}", sorted_ints(set.added()), sorted_ints(set.removed()), added_slots, asked);
            }
            std::string text;
            for (const auto &[key, entry] : entries) { text += fmt::format("{}:{} ", key, entry); }
            out.set(text);
        }
    };

    /** The members under each key of a copy built from each tick's captured change. */
    struct ShowCopiedSets
    {
        static constexpr auto name = "show_copied_sets";
        static void eval(hgraph::In<"d", SetByKey> d, hgraph::State<std::map<Int, std::set<Int>>> copy,
                         hgraph::Out<hgraph::TS<hgraph::Str>> out)
        {
            auto held = copy.get();
            const auto delta = hgraph::capture_delta(d.base());
            const auto fields = delta.view().as_bundle();
            const auto gone = fields.at("removed").as_set();
            const auto changes = fields.at("modified").as_map();
            for (const auto &key : gone) { held.erase(key.template checked_as<Int>()); }
            for (const auto &[key, change] : changes)
            {
                auto &members = held[key.template checked_as<Int>()];
                const auto change_fields = change.as_bundle();
                const auto added = change_fields.at("added").as_set();
                const auto removed = change_fields.at("removed").as_set();
                for (const auto &value : added) { members.insert(value.template checked_as<Int>()); }
                for (const auto &value : removed) { members.erase(value.template checked_as<Int>()); }
            }
            std::string text;
            for (const auto &[key, members] : held) { text += fmt::format("{}:[{}] ", key, fmt::join(members, ",")); }
            copy.set(std::move(held));
            out.set(text);
        }
    };

    struct ReadInnerDicts
    {
        static constexpr auto name = "read_inner_dicts";
        static void eval(hgraph::In<"d", DictByKey> d, hgraph::Out<hgraph::TS<hgraph::Str>> out)
        {
            const hgraph::Value seven{Int{7}};
            const auto dict = d.base().as_dict();
            const auto child = dict.at(seven.view());
            const auto inner = child.as_dict();
            std::string added, removed;
            for (const auto [key, value] : inner.added_items())
            {
                added += fmt::format("{}={} ", key.template checked_as<Int>(), value.value().template checked_as<Int>());
            }
            for (const auto [key, value] : inner.removed_items())
            {
                removed += fmt::format("{}={} ", key.template checked_as<Int>(), value.value().template checked_as<Int>());
            }
            CHECK(std::ranges::distance(inner.removed_values().begin(), inner.removed_values().end()) ==
                  std::ranges::distance(inner.removed_keys().begin(), inner.removed_keys().end()));
            out.set(fmt::format("+{}{} -{}{} ~{}", sorted_ints(inner.added_keys()), added, sorted_ints(inner.removed_keys()),
                                removed, sorted_ints(inner.modified_keys())));
        }
    };

    template <typename Input, typename Reader>
    struct ReadSelected
    {
        static constexpr auto name = "read_selected";
        static hgraph::Port<hgraph::TS<hgraph::Str>> compose(hgraph::Wiring &w, hgraph::Port<hgraph::TS<hgraph::Bool>> first,
                                                             hgraph::Port<Input> a, hgraph::Port<Input> b)
        {
            return hgraph::wire<Reader>(w, hgraph::wire<hgraph::stdlib::if_then_else>(w, first, a, b).template as<Input>());
        }
    };
}  // namespace

TEST_CASE("ts delta: a set or dictionary under a key reports its change when the outer source moves (hgraph_spec#195)")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();

    SECTION("sets, a key only the new source has, and an ordinary tick after the move")
    {
        const auto sets = [](std::initializer_list<std::pair<Int, Value>> changes) {
            return dict_delta<Int, TSS<Int>>(changes);
        };
        const auto a = values<Value>(sets({{7, set_delta<Int>({1, 2}, {})}}));
        const auto b = values<Value>(sets({{7, set_delta<Int>({2, 3}, {})}, {8, set_delta<Int>({1}, {})}}), none, none,
                                     sets({{7, set_delta<Int>({4}, {3})}}));
        CHECK_OUTPUT((eval_node<ReadSelected<SetByKey, ReadInnerSets>>(values<Bool>(true, none, false, none), a, b)),
                     values<Str>(Str{"7:+[1,2] -[] n22 "}, none, Str{"7:+[3] -[1] n11 8:+[1] -[] n11 "},
                                 Str{"7:+[4] -[3] n11 "}));
    }

    SECTION("sets, the new source holds the keys in the other order")
    {
        using Change = std::pair<Int, Value>;
        const auto tick = [](std::initializer_list<Change> changes) { return dict_delta<Int, TSS<Int>>(changes); };
        const auto one = set_delta<Int>({1}, {}), both = set_delta<Int>({1, 2}, {});
        // One key a tick, so each source gives its slots in the order written.
        const auto a = values<Value>(tick({{7, one}}), tick({{8, both}}));
        const auto b = values<Value>(tick({{8, both}}), tick({{7, both}}));
        const auto first = values<Bool>(true, none, none, false);
        CHECK_OUTPUT((eval_node<ReadSelected<SetByKey, ReadInnerSets>>(first, a, b)),
                     values<Str>(Str{"7:+[1] -[] n11 "}, Str{"8:+[1,2] -[] n22 "}, none,
                                 Str{"7:+[2] -[] n11 8:+[] -[] n00 "}));
        CHECK_OUTPUT((eval_node<ReadSelected<SetByKey, ShowCopiedSets>>(first, a, b)),
                     values<Str>(Str{"7:[1] "}, Str{"7:[1] 8:[1,2] "}, none, Str{"7:[1,2] 8:[1,2] "}));
    }

    SECTION("dictionaries")
    {
        const auto inner = [](std::initializer_list<std::pair<Int, Int>> changes) { return dict_delta<Int, TS<Int>>(changes); };
        const auto a = values<Value>(dict_delta<Int, TSD<Int, TS<Int>>>({{7, inner({{1, 10}, {2, 20}})}}));
        const auto b = values<Value>(dict_delta<Int, TSD<Int, TS<Int>>>({{7, inner({{2, 20}, {3, 30}})}}));
        CHECK_OUTPUT((eval_node<ReadSelected<DictByKey, ReadInnerDicts>>(values<Bool>(true, none, false), a, b)),
                     values<Str>(Str{"+[1,2]1=10 2=20  -[] ~[1,2]"}, none, Str{"+[3]3=30  -[1]1=10  ~[2,3]"}));
    }
}

namespace {
using WriteRow = TSB<"WriteRow", Field<"b", TS<Int>>, Field<"d", CopyInner>>;
using WriteNested = TSB<"WriteNested", Field<"a", TS<Int>>, Field<"in", WriteRow>>;
template <std::int64_t Period>
using WriteWindow = UnNamedTSB<Field<"a", TS<Int>>, Field<"w", TSW<Int, Period, 1>>>;

TSData write_data(const TSValueTypeMetaData *schema) {
  return TSData{TSDataPlanFactory::instance().data_type_for(schema)};
}

void write_put(const TSDataView &target, Int value, DateTime now) {
  static_cast<void>(target.begin_mutation(now).copy_value_from(Value{value}.view()));
}

void write_push(const TSDataView &target, std::initializer_list<Int> values, DateTime now) {
  for (Int value : values) {
    auto window = target.as_window();
    window.begin_mutation(now).push(Value{value}.view());
    now += MIN_TD;
  }
}

/** A list of samples; an empty optional is an unset sample. */
Value write_samples(std::initializer_list<std::optional<Int>> samples) {
  ListBuilder builder{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())};
  for (const auto &sample : samples) {
    if (sample) { builder.push_back(*sample); }
    else { builder.push_back_unset(); }
  }
  return builder.build();
}

/** The write throws, and the target keeps its value and does not tick. */
template <typename Exception, typename Write>
void check_refused(const TSDataView &target, DateTime now, Write &&write) {
  const Value before{target.value()};
  const auto modified = target.last_modified_time();
  CHECK_THROWS_AS(write(), Exception);
  CHECK(target.value().equals(before.view()));
  CHECK(target.last_modified_time() == modified);
  CHECK_FALSE(target.modified(now));
}
} // namespace

TEST_CASE("a window that refuses its samples leaves the enclosing value unchanged (hgraph#2430)") {
  const DateTime t1 = MIN_ST, t2 = t1 + 10 * MIN_TD;
  auto &registry = TypeRegistry::instance();
  const auto *narrow = schema_descriptor<WriteWindow<2>>::ts_meta();
  const auto *wide = schema_descriptor<WriteWindow<4>>::ts_meta();
  REQUIRE(narrow->value_schema == wide->value_schema);
  const auto *key = scalar_descriptor<Int>::value_meta();

  const auto fill = [&](const TSDataView &row, Int a, std::initializer_list<Int> samples) {
    write_put(row.indexed_child_at(0), a, t1);
    write_push(row.indexed_child_at(1), samples, t1);
  };
  enum class Shape { Bundle, FixedList, GrowingList, Dictionary };
  for (const auto shape : {Shape::Bundle, Shape::FixedList, Shape::GrowingList, Shape::Dictionary}) {
    for (const bool move : {false, true}) {
      CAPTURE(static_cast<int>(shape), move);
      const auto outer = [&](const TSValueTypeMetaData *row) {
        switch (shape) {
        case Shape::FixedList: return registry.tsl(row, 2);
        case Shape::GrowingList: return registry.tsl(row);
        case Shape::Dictionary: return registry.tsd(key, row);
        default: return row;
        }
      };
      TSData source = write_data(outer(wide)), target = write_data(outer(narrow));
      const auto from = source.view(), to = target.view();
      const auto row = [&](const TSDataView &data, Int index) {
        if (shape == Shape::Bundle) { return TSDataView{data.storage_type(), data.data()}; }
        if (shape == Shape::Dictionary) { return copy_entry(data, index, t1); }
        if (shape == Shape::GrowingList && data.indexed_child_count() <= static_cast<std::size_t>(index)) {
          data.as_list().resize(static_cast<std::size_t>(index) + 1, t1);
        }
        return data.indexed_child_at(static_cast<std::size_t>(index));
      };
      // The first row is accepted, and the row after it is not.
      const Int last = shape == Shape::Bundle ? 0 : 1;
      if (last == 1) { fill(row(from, 0), 8, {7}); }
      fill(row(from, last), 9, {4, 5, 6});
      fill(row(to, 0), 1, {1});

      check_refused<std::length_error>(to, t2, [&] {
        if (move) { static_cast<void>(to.begin_mutation(t2).move_value_from(Value{from.value()})); }
        else { static_cast<void>(to.begin_mutation(t2).copy_value_from(from.value())); }
      });
      if (shape == Shape::Dictionary) { CHECK(to.as_dict().size() == 1); }
      if (shape == Shape::GrowingList) { CHECK(to.indexed_child_count() == 1); }
    }
  }
}

TEST_CASE("a window refuses an unset sample before it drops its history (hgraph#2430)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  for (const auto *schema : {schema_descriptor<TSW<Int, 2, 1>>::ts_meta(),
                             schema_descriptor<TSWDuration<Int, 1'000'000, 1>>::ts_meta()}) {
    for (const bool move : {false, true}) {
      CAPTURE(schema->name(), move);
      TSData target = write_data(schema);
      const auto to = target.view();
      write_push(to, {1}, t1);
      Value holed = write_samples({5, std::nullopt});
      check_refused<std::invalid_argument>(to, t2, [&] {
        if (move) { static_cast<void>(to.begin_mutation(t2).move_value_from(std::move(holed))); }
        else { static_cast<void>(to.begin_mutation(t2).copy_value_from(holed.view())); }
      });

      CHECK(to.begin_mutation(t2).copy_value_from(write_samples({5, 6}).view()));
      CHECK(to.value().equals(write_samples({5, 6}).view()));
    }
  }
}

TEST_CASE("a whole move reaches a dictionary at any depth (hgraph#2430)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  auto &registry = TypeRegistry::instance();
  const auto *row = schema_descriptor<WriteRow>::ts_meta();
  const auto *nested = schema_descriptor<WriteNested>::ts_meta();
  const auto *keyed = registry.tsd(scalar_descriptor<Int>::value_meta(), row);

  const auto fill_row = [](const TSDataView &data, Int value, DateTime now) {
    write_put(data.indexed_child_at(0), value, now);
    copy_put(data.indexed_child_at(1), 7, value, now);
  };
  // `count` is the number of rows: a growing list or a dictionary gains one.
  const auto fill = [&](const TSDataView &data, Int value, Int count, DateTime now) {
    if (data.schema() == row) { fill_row(data, value, now); }
    else if (data.schema() == nested) {
      write_put(data.indexed_child_at(0), value, now);
      fill_row(data.indexed_child_at(1), value, now);
    } else {
      if (data.schema()->is_unbounded_tsl()) { data.as_list().resize(static_cast<std::size_t>(count), now); }
      for (Int index = 0; index < count; ++index) {
        if (data.schema() == keyed) { fill_row(copy_entry(data, index, now), value, now); }
        else { fill_row(data.indexed_child_at(static_cast<std::size_t>(index)), value, now); }
      }
    }
  };
  for (const auto *schema : {row, nested, registry.tsl(row, 2), registry.tsl(row), keyed}) {
    CAPTURE(schema->name());
    TSData source = write_data(schema), target = write_data(schema);
    const auto from = source.view(), to = target.view();
    const bool fixed = schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl();
    fill(from, 2, 2, t1);
    fill(to, 1, fixed ? 2 : 1, t1);

    CHECK(to.begin_mutation(t2).move_value_from(Value{from.value()}));
    CHECK(to.modified(t2));
    CHECK(to.value().equals(from.value()));
  }
}

TEST_CASE("a bundle checks an unbound scalar link before ticking its first field (hgraph#2430)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto *number = schema_descriptor<TS<Int>>::ts_meta();
  const auto *row = TypeRegistry::instance().un_named_tsb({{"a", number}, {"b", number}});
  TSData source = write_data(row);
  const auto from = source.view();
  write_put(from.indexed_child_at(0), 2, t1);
  write_put(from.indexed_child_at(1), 3, t1);
  TSOutput target{TSEndpointSchema::non_peered(
      row, {TSEndpointSchema::local(number), TSEndpointSchema::peered(number)})};
  const auto to = target.data_view();
  const auto first = to.indexed_child_at(0);
  write_put(first, 1, t1);
  const auto unbound = Catch::Matchers::ContainsSubstring("requires a bound target output");
  CHECK_THROWS_WITH(to.begin_mutation(t2).copy_value_from(from.value()), unbound);
  CHECK_THROWS_WITH(to.begin_mutation(t2).move_value_from(Value{from.value()}), unbound);
  CHECK(first.last_modified_time() == t1);
  CHECK(first.value().checked_as<Int>() == 1);
  CHECK_FALSE(to.modified(t2));
}

TEST_CASE("a saved list child written during truncation contributes to the replayed delta") {
  const auto *schema = schema_descriptor<TSL<TS<Int>>>::ts_meta();
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  for (bool rewrite : {false, true}) {
    CAPTURE(rewrite);
    TSOutput source{schema}, replica{schema};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, t1).bind_output(source.view(t1));
    const auto initial = dynamic_list_delta<TS<Int>>({{0, 11}}, {}, 1);
    apply_delta(source.view(t1), initial.view());
    apply_delta(replica.view(t1), initial.view());

    auto current = source.view(t2);
    auto list = current.as_list();
    auto saved = list.at(0);
    list.resize(0);
    REQUIRE(saved.begin_mutation(t2).copy_value_from(Value{Int{22}}.view()));
    CHECK(current.delta_value().as_bundle().at("modified").as_map().empty());
    list.resize(1, TSLRegrowth::Keep);
    if (rewrite) {
      static_cast<void>(list.at(0).begin_mutation(t2).copy_value_from(Value{Int{33}}.view()));
    }
    const auto delta = capture_delta(input.view(nullptr, t2));
    CHECK(delta.view().as_bundle().at("removed").as_set().size() == 0);
    CHECK(delta.view().as_bundle().at("modified").as_map().size() == 1);
    apply_delta(replica.view(t2), delta.view());
    CHECK(replica.view(t2).indexed_child_at(0).value().checked_as<Int>() == (rewrite ? 33 : 22));
  }
}

TEST_CASE("keeping a growing list position reconnects direct and nested forwarding children") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD, t3 = t2 + MIN_TD;
  const auto *scalar = schema_descriptor<TS<Int>>::ts_meta();
  const auto *row = schema_descriptor<TSL<TS<Int>, 2>>::ts_meta();
  const auto peer = TSEndpointSchema::peered(scalar);
  for (bool nested : {false, true}) {
    CAPTURE(nested);
    const auto *schema = TypeRegistry::instance().tsl(nested ? row : scalar);
    TSOutput producer{scalar}, sibling{scalar};
    TSOutput output{TSEndpointSchema::non_peered_list(
        schema, nested ? TSEndpointSchema::non_peered_list(row, peer) : peer)};
    auto leaf = [&](DateTime time) {
      auto child = output.view(time).indexed_child_at(0);
      if (nested) { return child.indexed_child_at(0); }
      return child;
    };
    apply_delta(producer.view(t1), Value{Int{11}}.view());
    auto initial = output.view(t1);
    initial.as_list().resize(1);
    leaf(t1).bind_forwarding_target(producer.view(t1));
    if (nested) {
      apply_delta(sibling.view(t1), Value{Int{77}}.view());
      initial.indexed_child_at(0).indexed_child_at(1).bind_forwarding_target(sibling.view(t1));
    }
    REQUIRE(leaf(t1).valid());
    auto current = output.view(t2);
    auto list = current.as_list();
    list.resize(0);
    list.resize(1, TSLRegrowth::Keep);
    REQUIRE(leaf(t2).forwarding_bound());
    CHECK(leaf(t2).value().checked_as<Int>() == 11);
    CHECK(leaf(t2).last_modified_time() == t1);
    if (nested) {
      CHECK(current.indexed_child_at(0).indexed_child_at(1).value().checked_as<Int>() == 77);
    }
    CHECK(current.delta_value().as_bundle().at("modified").as_map().empty());
    apply_delta(producer.view(t3), Value{Int{22}}.view());
    CHECK(leaf(t3).modified());
    CHECK(leaf(t3).value().checked_as<Int>() == 22);
    CHECK(output.view(t3).modified());
  }
}

TEST_CASE("keeping a forwarded scalar replays a clear before or during the cut") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto *schema = schema_descriptor<TSL<TS<Int>>>::ts_meta();
  const auto peer = TSEndpointSchema::peered(schema->element_ts());
  for (bool clear_first : {false, true}) {
    CAPTURE(clear_first);
    TSOutput producer{schema->element_ts()}, replica{schema};
    TSOutput source{TSEndpointSchema::non_peered_list(schema, peer)};
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::peered(schema))};
    input.view(nullptr, t1).bind_output(source.view(t1));
    apply_delta(producer.view(t1), Value{Int{11}}.view());
    auto start = source.view(t1);
    start.as_list().resize(1);
    start.indexed_child_at(0).bind_forwarding_target(producer.view(t1));
    apply_delta(replica.view(t1), dynamic_list_delta<TS<Int>>({{0, 11}}, {}, 1).view());

    auto current = source.view(t2);
    auto list = current.as_list();
    if (clear_first) { REQUIRE(producer.view(t2).begin_mutation(t2).invalidate()); }
    list.resize(0);
    if (!clear_first) { REQUIRE(producer.view(t2).begin_mutation(t2).invalidate()); }
    list.resize(1, TSLRegrowth::Keep);
    REQUIRE(list.at(0).forwarding_bound());
    CHECK_FALSE(list.at(0).valid());
    const auto delta = capture_delta(input.view(nullptr, t2));
    CHECK(delta.view().equals(dynamic_list_delta<TS<Int>>({}, {0}).view()));
    apply_delta(replica.view(t2), delta.view());
    auto replay = replica.view(t2);
    REQUIRE(replay.as_list().size() == 1);
    CHECK_FALSE(replay.indexed_child_at(0).valid());
  }
}

TEST_CASE("keeping a sampled dictionary move replays removals from the previous producer") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto *dict = schema_descriptor<CopyInner>::ts_meta();
  const auto *schema = TypeRegistry::instance().tsl(dict);
  TSOutput first{dict}, second{dict}, replica{schema};
  copy_put(first.data_view(), 7, 11, t1);
  copy_put(second.data_view(), 8, 22, t1);
  TSOutput relay{TSEndpointSchema::peered(dict)};
  TSOutput source{TSEndpointSchema::non_peered_list(schema, TSEndpointSchema::peered(dict))};
  auto start = source.view(t1);
  start.as_list().resize(1);
  apply_delta(replica.view(t1), dynamic_list_delta<CopyInner>(
      {{0, dict_delta<Int, TS<Int>>({{7, 11}})}}, {}, 1).view());

  auto current = source.view(t2);
  auto list = current.as_list();
  SECTION("sample before the cut") {
    start.indexed_child_at(0).bind_forwarding_target(first.view(t1));
    list.at(0).bind_forwarding_target_sampled(second.view(t2));
    list.resize(0);
  }
  SECTION("a relay moves while the position is absent") {
    relay.view(t1).bind_forwarding_target(first.view(t1));
    start.indexed_child_at(0).bind_forwarding_target(relay.view(t1));
    list.resize(0);
    relay.view(t2).bind_forwarding_target_sampled(second.view(t2));
  }
  list.resize(1, TSLRegrowth::Keep);
  const Value delta{current.delta_value()};
  apply_delta(replica.view(t2), delta.view());
  auto child = replica.view(t2).indexed_child_at(0);
  CHECK_FALSE(child.as_dict().contains(Value{Int{7}}.view()));
  CHECK(child.value().equals(second.view(t2).value()));
}

TEST_CASE("nested growing lists keep or discard a forwarding route together (hgraph#2692)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD, t3 = t2 + MIN_TD;
  const auto *inner = schema_descriptor<TSL<TS<Int>>>::ts_meta();
  const auto *outer = TypeRegistry::instance().tsl(inner);
  TSOutput producer{inner->element_ts()};
  TSOutput output{TSEndpointSchema::non_peered_list(outer,
      TSEndpointSchema::non_peered_list(inner, TSEndpointSchema::peered(inner->element_ts())))};
  apply_delta(producer.view(t1), Value{Int{11}}.view());
  auto start = output.view(t1);
  start.as_list().resize(1);
  auto row = start.indexed_child_at(0);
  row.as_list().resize(1);
  row.indexed_child_at(0).bind_forwarding_target(producer.view(t1));
  REQUIRE(row.indexed_child_at(0).valid());

  auto current = output.view(t2);
  auto rows = current.as_list();
  auto saved = rows.at(0);
  auto positions = saved.as_list();
  bool kept = false;
  SECTION("the inner list resets through a saved view") {
    rows.resize(0);
    positions.resize(0);
    positions.resize(1, TSLRegrowth::Reset);
    rows.resize(1, TSLRegrowth::Keep);
  }
  SECTION("the outer list resets after an inner cut") {
    positions.resize(0);
    rows.resize(0);
    rows.resize(1, TSLRegrowth::Reset);
    positions.resize(1, TSLRegrowth::Keep);
  }
  SECTION("both lists keep, whichever is cut or grows first") {
    const bool inner_cut_first = GENERATE(false, true);
    const bool inner_grows_first = GENERATE(false, true);
    CAPTURE(inner_cut_first, inner_grows_first);
    kept = true;
    if (inner_cut_first) { positions.resize(0); }
    rows.resize(0);
    if (!inner_cut_first) { positions.resize(0); }
    if (inner_grows_first) {
      positions.resize(1, TSLRegrowth::Keep);
      // The outer list still holds the position back.
      CHECK_FALSE(positions.at(0).forwarding_bound());
    }
    rows.resize(1, TSLRegrowth::Keep);
    if (!inner_grows_first) { positions.resize(1, TSLRegrowth::Keep); }
  }

  CHECK(positions.at(0).forwarding_bound() == kept);
  REQUIRE(positions.at(0).valid() == kept);
  if (kept) {
    CHECK(positions.at(0).value().checked_as<Int>() == 11);
    CHECK(positions.at(0).last_modified_time() == t1);
  }
  apply_delta(producer.view(t3), Value{Int{22}}.view());
  auto later = output.view(t3);
  CHECK(later.modified() == kept);
  auto leaf = later.indexed_child_at(0).indexed_child_at(0);
  REQUIRE(leaf.valid() == kept);
  if (kept) { CHECK(leaf.value().checked_as<Int>() == 22); }
}

TEST_CASE("resetting an outer position discards owned values that an inner list had cut (hgraph#2692)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto *outer = TypeRegistry::instance().tsl(schema_descriptor<TSL<TS<Int>>>::ts_meta());
  TSOutput output{outer};
  auto start = output.view(t1);
  start.as_list().resize(1);
  auto row = start.indexed_child_at(0);
  row.as_list().resize(1);
  apply_delta(row.indexed_child_at(0), Value{Int{11}}.view());

  auto current = output.view(t2);
  auto rows = current.as_list();
  auto saved = rows.at(0);
  auto positions = saved.as_list();
  positions.resize(0);
  rows.resize(0);
  rows.resize(1, TSLRegrowth::Reset);
  positions.resize(1, TSLRegrowth::Keep);
  CHECK_FALSE(positions.at(0).valid());
}

TEST_CASE("keeping a forwarding dictionary publishes key edits made during the cut (hgraph#2692)") {
  struct Watcher final : Notifiable {
    void notify(DateTime) override { ++calls; }
    int calls{0};
  };
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto *dict = schema_descriptor<CopyInner>::ts_meta();
  const auto *schema = TypeRegistry::instance().tsl(dict);
  const bool before = GENERATE(false, true);
  const bool during = GENERATE(false, true);
  CAPTURE(before, during);
  const bool edited = before || during;
  const Value unchanged{Int{7}}, early{Int{8}}, late{Int{9}};
  Watcher set_watcher, unchanged_watcher, early_watcher, late_watcher;
  TSOutput producer{dict};
  copy_put(producer.data_view(), 7, 11, t1);
  TSOutput output{TSEndpointSchema::non_peered_list(schema, TSEndpointSchema::peered(dict))};
  auto start = output.view(t1);
  start.as_list().resize(1);
  auto first = start.indexed_child_at(0);
  first.bind_forwarding_target(producer.view(t1));
  auto first_dict = first.as_dict();
  auto first_keys = first_dict.key_set();
  REQUIRE(first_keys.last_modified_time() == t1);
  first_keys.subscribe(&set_watcher);
  first_keys.data_view().subscribe_key(unchanged.view(), &unchanged_watcher);
  first_keys.data_view().subscribe_key(early.view(), &early_watcher);
  first_keys.data_view().subscribe_key(late.view(), &late_watcher);

  auto current = output.view(t2);
  auto list = current.as_list();
  if (before) { copy_put(producer.data_view(), 8, 22, t2); }
  CHECK(early_watcher.calls == (before ? 1 : 0));
  list.resize(0);
  if (during) { copy_put(producer.data_view(), 9, 33, t2); }
  CHECK(late_watcher.calls == 0);
  list.resize(1, TSLRegrowth::Keep);

  auto child = list.at(0);
  auto child_dict = child.as_dict();
  auto keys = child_dict.key_set();
  CHECK(child_dict.contains(early.view()) == before);
  CHECK(child_dict.contains(late.view()) == during);
  CHECK(keys.modified() == edited);
  CHECK(keys.last_modified_time() == (edited ? t2 : t1));
  CHECK(keys.delta_value().has_value() == edited);
  // Each edit wakes its own key once, and the set wakes once in a cycle.
  CHECK(set_watcher.calls == (edited ? 1 : 0));
  CHECK(unchanged_watcher.calls == 0);
  CHECK(early_watcher.calls == (before ? 1 : 0));
  CHECK(late_watcher.calls == (during ? 1 : 0));
  if (edited) {
    auto set = keys.as_set();
    CHECK(set.was_added(early.view()) == before);
    CHECK(set.was_added(late.view()) == during);
    CHECK_FALSE(set.was_added(unchanged.view()));
  }
  keys.data_view().unsubscribe_key(late.view(), &late_watcher);
  keys.data_view().unsubscribe_key(early.view(), &early_watcher);
  keys.data_view().unsubscribe_key(unchanged.view(), &unchanged_watcher);
  keys.unsubscribe(&set_watcher);
}

TEST_CASE("keeping a forwarding dictionary wakes a key restored after a clear (hgraph#2692)") {
  struct Watcher final : Notifiable {
    void notify(DateTime) override { ++calls; }
    int calls{0};
  };
  // The position that is never cut is the reference for the kept one.
  const bool cut = GENERATE(false, true);
  const bool restored = GENERATE(false, true);
  CAPTURE(cut, restored);
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto *dict = schema_descriptor<CopyInner>::ts_meta();
  const auto *schema = TypeRegistry::instance().tsl(dict);
  const Value returning{Int{7}}, absent{Int{8}};
  Watcher returning_watcher, absent_watcher;
  TSOutput producer{dict};
  copy_put(producer.data_view(), 7, 11, t1);
  copy_put(producer.data_view(), 8, 22, t1);
  TSOutput output{TSEndpointSchema::non_peered_list(schema, TSEndpointSchema::peered(dict))};
  auto start = output.view(t1);
  start.as_list().resize(1);
  auto first = start.indexed_child_at(0);
  first.bind_forwarding_target(producer.view(t1));
  auto first_dict = first.as_dict();
  auto first_keys = first_dict.key_set();
  first_keys.data_view().subscribe_key(returning.view(), &returning_watcher);
  first_keys.data_view().subscribe_key(absent.view(), &absent_watcher);

  auto current = output.view(t2);
  auto list = current.as_list();
  REQUIRE(producer.view(t2).begin_mutation(t2).invalidate());
  REQUIRE(returning_watcher.calls > 0);
  REQUIRE(absent_watcher.calls > 0);
  // Only what follows the clear is of interest.
  returning_watcher.calls = absent_watcher.calls = 0;
  if (cut) { list.resize(0); }
  if (restored) { copy_put(producer.data_view(), 7, 33, t2); }
  if (cut) { list.resize(1, TSLRegrowth::Keep); }

  auto child = list.at(0);
  auto child_dict = child.as_dict();
  auto keys = child_dict.key_set();
  CHECK(child_dict.contains(returning.view()) == restored);
  CHECK_FALSE(child_dict.contains(absent.view()));
  CHECK(returning_watcher.calls == (restored ? 1 : 0));
  CHECK(absent_watcher.calls == 0);
  keys.data_view().unsubscribe_key(absent.view(), &absent_watcher);
  keys.data_view().unsubscribe_key(returning.view(), &returning_watcher);
}

TEST_CASE("keeping a forwarding dictionary restores its producer only while it is alive") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD, t3 = t2 + MIN_TD;
  const auto *dict = schema_descriptor<CopyInner>::ts_meta();
  const auto *schema = TypeRegistry::instance().tsl(dict);
  std::optional<TSOutput> producer{std::in_place, dict};
  copy_put(producer->data_view(), 7, 11, t1);
  TSOutput output{TSEndpointSchema::non_peered_list(schema, TSEndpointSchema::peered(dict))};
  auto initial = output.view(t1);
  auto children = initial.as_list();
  children.resize(1);
  children.at(0).bind_forwarding_target(producer->view(t1));
  auto current = output.view(t2);
  auto list = current.as_list();
  list.resize(0);
  SECTION("live producer") {
    list.resize(1, TSLRegrowth::Keep);
    REQUIRE(list.at(0).forwarding_bound());
    CHECK(list.at(0).value().equals(producer->view(t2).value()));
    CHECK_FALSE(list.at(0).modified());
    copy_put(producer->data_view(), 8, 22, t3);
    CHECK(output.view(t3).indexed_child_at(0).modified());
  }
  SECTION("expired producer") {
    producer.reset();
    list.resize(1, TSLRegrowth::Keep);
    CHECK_FALSE(list.at(0).forwarding_bound());
  }
  SECTION("default growth") {
    list.resize(1);
    CHECK_FALSE(list.at(0).forwarding_bound());
  }
}

TEST_CASE("a whole list write checks forwarding dictionaries before writing or resizing (hgraph#2430)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto *dict = schema_descriptor<CopyInner>::ts_meta();
  const auto *deep = schema_descriptor<TSD<Int, CopyInner>>::ts_meta();
  for (const auto *child : {dict, deep}) {
    CAPTURE(child->name());
    const auto *schema = TypeRegistry::instance().tsl(child);
    const auto fill = [&](const TSDataView &data, Int value) {
      if (child == dict) { copy_put(data, 7, value, t1); }
      else { copy_put(copy_entry(data, 1, t1), 7, value, t1); }
    };
    TSData source = write_data(schema);
    const auto from = source.view();
    from.as_list().resize(2, t1);
    fill(from.indexed_child_at(0), 2);
    fill(from.indexed_child_at(1), 3);
    TSOutput first{child}, second{child};
    fill(first.data_view(), 1);
    TSOutput target{TSEndpointSchema::non_peered_list(schema, TSEndpointSchema::peered(child))};
    auto output = target.view(t1);
    auto list = output.as_list();
    list.resize(1);
    list.at(0).bind_forwarding_target(first.view(t1));
    const auto to = target.data_view();
    const Value before{first.data_view().value()};
    const auto unchanged = [&] {
      CHECK(first.data_view().value().equals(before.view()));
      CHECK_FALSE(first.data_view().modified(t2));
      CHECK_FALSE(to.modified(t2));
    };
    // A position created by the write would start with no bound producer.
    CHECK_THROWS_AS(to.begin_mutation(t2).copy_value_from(from.value()), std::logic_error);
    CHECK(to.indexed_child_count() == 1);
    unchanged();
    list.resize(2);
    CHECK_THROWS_AS(to.begin_mutation(t2).copy_value_from(from.value()), std::logic_error);
    CHECK_THROWS_AS(to.begin_mutation(t2).move_value_from(Value{from.value()}), std::logic_error);
    unchanged();
    list.at(1).bind_forwarding_target(second.view(t1));
    if (child == deep) {
      CHECK_THROWS_WITH(to.begin_mutation(t2).move_value_from(Value{from.value()}),
                        Catch::Matchers::ContainsSubstring("cannot relocate non-movable child"));
      unchanged();
      CHECK_FALSE(second.data_view().modified(t2));
    } else {
      REQUIRE(to.begin_mutation(t2).move_value_from(Value{from.value()}));
      CHECK(first.data_view().value().equals(from.indexed_child_at(0).value()));
      CHECK(second.data_view().value().equals(from.indexed_child_at(1).value()));
    }
  }
}

TEST_CASE("nested dictionary writes follow an existing entry's forwarding link (hgraph#2430)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD, t3 = t2 + MIN_TD;
  const auto *number = schema_descriptor<TS<Int>>::ts_meta();
  const auto *inner = schema_descriptor<CopyInner>::ts_meta();
  const auto *outer = schema_descriptor<TSD<Int, CopyInner>>::ts_meta();
  const auto endpoint = TSEndpointSchema::non_peered_dict(
      outer, TSEndpointSchema::non_peered_dict(inner, TSEndpointSchema::peered(number)));
  const Value one{Int{1}}, two{Int{2}};
  TSData source = write_data(outer);
  const auto from = source.view();
  const auto row = copy_entry(from, 1, t1);
  copy_put(row, 2, 42, t1);

  for (const bool set_entry : {false, true}) {
    CAPTURE(set_entry);
    TSOutput leaf{number}, target{endpoint};
    const auto to = target.data_view();
    const auto nested = copy_entry(to, 1, t1);
    static_cast<void>(copy_entry(nested, 2, t1));
    const auto write = [&](DateTime now) {
      if (set_entry) { to.as_dict().begin_mutation(now).set(one.view(), row.value()); }
      else { static_cast<void>(to.begin_mutation(now).copy_value_from(from.value())); }
    };
    CHECK_THROWS_WITH(write(t2), Catch::Matchers::ContainsSubstring("requires a bound target output"));
    CHECK_FALSE(to.modified(t2));
    CHECK_FALSE(nested.modified(t2));
    CHECK_FALSE(nested.as_dict().at(two.view()).has_current_value());

    auto output = target.view(t3);
    auto child = output.as_dict().at(one.view());
    child.as_dict().at(two.view()).bind_forwarding_target(leaf.view(t3));
    CHECK_NOTHROW(write(t3));
    CHECK(leaf.data_view().modified(t3));
    CHECK(leaf.data_view().value().equals(Value{Int{42}}.view()));
  }
}

TEST_CASE("a move that a deeper dictionary refuses leaves the target unchanged (hgraph#2430)") {
  using DeepRow = TSB<"WriteDeepRow", Field<"b", TS<Int>>, Field<"d", TSD<Int, CopyInner>>>;
  using Deep = TSB<"WriteDeep", Field<"a", TS<Int>>, Field<"in", DeepRow>>;
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  const auto fill = [&](const TSDataView &data, Int value) {
    write_put(data.indexed_child_at(0), value, t1);
    const auto inner = data.indexed_child_at(1);
    write_put(inner.indexed_child_at(0), value, t1);
    copy_put(copy_entry(inner.indexed_child_at(1), 1, t1), 7, value, t1);
  };
  TSData source = write_data(schema_descriptor<Deep>::ts_meta()), target = write_data(schema_descriptor<Deep>::ts_meta());
  const auto from = source.view(), to = target.view();
  fill(from, 2);
  fill(to, 1);
  check_refused<std::logic_error>(
      to, t2, [&] { static_cast<void>(to.begin_mutation(t2).move_value_from(Value{from.value()})); });
}

TEST_CASE("a dictionary entry that refuses its value adds no key (hgraph#2430)") {
  const DateTime t1 = MIN_ST, t2 = t1 + MIN_TD;
  auto &registry = TypeRegistry::instance();
  TSData target = write_data(registry.tsd(scalar_descriptor<Int>::value_meta(), schema_descriptor<TSW<Int, 2, 1>>::ts_meta()));
  const auto to = target.view();
  const auto set = [&](Int key, const Value &value, DateTime now) {
    auto dict = to.as_dict();
    dict.begin_mutation(now).set(Value{key}.view(), value.view());
  };
  set(1, write_samples({1}), t1);
  check_refused<std::length_error>(to, t2, [&] { set(2, write_samples({1, 2, 3}), t2); });
  CHECK(to.as_dict().size() == 1);
  set(2, write_samples({3, 4}), t2);
  CHECK(to.as_dict().size() == 2);
}
