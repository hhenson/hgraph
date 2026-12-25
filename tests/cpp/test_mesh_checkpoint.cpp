#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/operators/impl/higher_order_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/types/utils/key_slot_store.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>

namespace {
using namespace hgraph;
using namespace hgraph::testing;

using MeshState = TSB<"CheckpointMeshState", Field<"total", TS<Int>>,
                      Field<"key_time", TS<DateTime>>>;

struct MeshAccumulator {
  static constexpr auto name = "checkpoint_mesh_accumulator";
  static void eval(In<"key", TS<Int>> key, In<"value", TS<Int>> input,
                   RecordableState<MeshState> state, Out<TS<Int>> output) {
    auto clock = state.field<"key_time">();
    if (clock.valid() && clock.value().checked_as<DateTime>() != key.base().last_modified_time()) {
      throw std::runtime_error("mesh key clock changed during recovery");
    }
    if (!clock.valid()) { clock.set(key.base().last_modified_time()); }
    auto total = state.field<"total">();
    const Int next = (total.valid() ? total.value().checked_as<Int>() : 0) + input.value();
    total.set(next);
    output.set(next);
  }
};

struct AccumulatingMesh {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, NamedPort<"values", TSD<Int, TS<Int>>> values) {
    return wire<stdlib::mesh_>(w, fn<MeshAccumulator>(), values).as<TSD<Int, TS<Int>>>();
  }
};
struct AccumulatingComponent {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> values) {
    return stdlib::component<AccumulatingMesh>(w, "mesh_strategy", values);
  }
};

// The optional peer remains invalid for base instances. This ordinary compute
// node makes the mesh terminal owned while mesh_ref owns the dynamic alias.
struct AddOptionalPeer {
  static constexpr auto name = "checkpoint_mesh_add_peer";
  static void eval(In<"value", TS<Int>> input, In<"peer", TS<Int>, InputValidity::Unchecked> peer, Out<TS<Int>> output) {
    output.set(input.value() + (peer.valid() ? peer.value() : 0));
  }
};
struct RememberMeshPeerReference {
  static void eval(In<"key", TS<Int>>,
      In<"peer", REF<TS<Int>>, InputActivity::Passive, InputValidity::Unchecked> peer,
      Out<REF<TS<Int>>> output) {
    // Retain the moving mesh subscription through an ordinary REF endpoint.
    // Only the immutable child key activates this node; later retargeting must
    // flow through the recovered reference instead of recomputing its value.
    output.set(peer.value());
  }
};
struct RecursiveAccumulator {
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key,
                               Port<TS<Int>> value, Port<TS<Int>> link) {
    auto total = wire<MeshAccumulator>(w, key, value);
    auto peer = stdlib::mesh_ref<TS<Int>>(w, link);
    return wire<AddOptionalPeer>(w, total, wire<RememberMeshPeerReference>(w, key, peer));
  }
};
struct RecursiveMesh {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w,
      NamedPort<"values", TSD<Int, TS<Int>>> values,
      NamedPort<"links", TSD<Int, TS<Int>>> links) {
    return wire<stdlib::mesh_>(w, fn<RecursiveAccumulator>(), values, links)
        .as<TSD<Int, TS<Int>>>();
  }
};
struct RecursiveComponent {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> values,
                                        Port<TSD<Int, TS<Int>>> links) {
    return stdlib::component<RecursiveMesh>(w, "mesh_strategy", values, links);
  }
};

// Two links of one instance, which can name the same key.
struct TwoPeers {
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value, Port<TS<Int>> a, Port<TS<Int>> b) {
    auto first = wire<AddOptionalPeer>(w, value, stdlib::mesh_ref<TS<Int>>(w, a));
    return wire<AddOptionalPeer>(w, first, stdlib::mesh_ref<TS<Int>>(w, b));
  }
};
struct TwoPeerMesh {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, NamedPort<"values", TSD<Int, TS<Int>>> values,
      NamedPort<"a", TSD<Int, TS<Int>>> a, NamedPort<"b", TSD<Int, TS<Int>>> b,
      NamedPort<"keys", TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<TwoPeers>(), values, a, b, arg<"__keys__">(keys))
        .as<TSD<Int, TS<Int>>>();
  }
};
struct TwoPeerComponent {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> values,
      Port<TSD<Int, TS<Int>>> a, Port<TSD<Int, TS<Int>>> b, Port<TSS<Int>> keys) {
    return stdlib::component<TwoPeerMesh>(w, "mesh_strategy", values, a, b, keys);
  }
};

struct KeyChain {
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>> key, Port<TS<Int>> link) {
    return wire<AddOptionalPeer>(w, key, stdlib::mesh_ref<TS<Int>>(w, link));
  }
};
struct DemandMesh {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, NamedPort<"links", TSD<Int, TS<Int>>> links) {
    return wire<stdlib::mesh_>(w, fn<KeyChain>(), links).as<TSD<Int, TS<Int>>>();
  }
};
struct DemandComponent {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> links) {
    return stdlib::component<DemandMesh>(w, "mesh_strategy", links);
  }
};

struct KeyCount {
  static void eval(In<"keys", TSS<Int>> keys, Out<TS<Int>> output) {
    output.set(static_cast<Int>(keys.size()));
  }
};
struct KeySetChild {
  static Port<TS<Int>> compose(Wiring &w, NamedPort<"key", TS<Int>>) {
    return wire<KeyCount>(w, stdlib::mesh_keys_ref<Int>(w));
  }
};
struct KeySetMesh {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, NamedPort<"keys", TSS<Int>> keys) {
    return wire<stdlib::mesh_>(w, fn<KeySetChild>(), arg<"__keys__">(keys)).as<TSD<Int, TS<Int>>>();
  }
};
struct KeySetComponent {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSS<Int>> keys) {
    return stdlib::component<KeySetMesh>(w, "mesh_strategy", keys);
  }
};

Int stopped_children = 0;
struct FailingStopAccumulator {
  static void eval(In<"value", TS<Int>> input, RecordableState<MeshState> state, Out<TS<Int>> out) {
    auto total = state.field<"total">();
    const Int next = (total.valid() ? total.value().checked_as<Int>() : 0) + input.value();
    total.set(next);
    out.set(next);
  }
  static void stop(RecordableState<MeshState> state) {
    ++stopped_children;
    if (state.field<"total">().value().checked_as<Int>() < 0) {
      throw std::runtime_error("mesh child stop failed");
    }
  }
};
struct FailingStopMesh {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, NamedPort<"values", TSD<Int, TS<Int>>> values) {
    return wire<stdlib::mesh_>(w, fn<FailingStopAccumulator>(), values).as<TSD<Int, TS<Int>>>();
  }
};
struct FailingStopComponent {
  static Port<TSD<Int, TS<Int>>> compose(Wiring &w, Port<TSD<Int, TS<Int>>> values) {
    return stdlib::component<FailingStopMesh>(w, "mesh_strategy", values);
  }
};

struct NeverTicks {
  static Port<TS<Int>> compose(Wiring &w) {
    return wire<stdlib::nothing, TS<Int>>(w);
  }
};
struct NeverTicksComponent {
  static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>>) {
    return stdlib::component<NeverTicks>(w, "mesh_strategy");
  }
};

void configure(GlobalContext &context, std::optional<ComponentCheckpoint> &checkpoint) {
  configure_component_recovery(context.state().view(), ComponentRecoveryConfig{
      .component_id = "mesh_strategy",
      .load = [&checkpoint] { return checkpoint; },
      .commit = [&checkpoint](const ComponentCheckpoint &image) { checkpoint = image; },
  });
}
} // namespace

TEST_CASE("mesh checkpoint restores state and key clocks across membership churn", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + 2 * MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<AccumulatingComponent>(
      {.start_time = MIN_ST, .end_time = second},
      values<Value>(dict_delta<Int, TS<Int>>({{1, 2}, {2, 10}}), dict_delta<Int, TS<Int>>({{1, 3}}))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 2}, {2, 10}}), dict_delta<Int, TS<Int>>({{1, 5}})));
  REQUIRE(image.has_value());
  CHECK_OUTPUT(eval_node_with_options<AccumulatingComponent>(
      {.start_time = second, .end_time = second + 3 * MIN_TD},
      values<Value>(none, dict_delta<Int, TS<Int>>({{2, 1}}, {1}), dict_delta<Int, TS<Int>>({{1, 7}}))),
      values<Value>(none, dict_delta<Int, TS<Int>>({{2, 11}}, {1}), dict_delta<Int, TS<Int>>({{1, 7}})));
  const auto third = second + 3 * MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<AccumulatingComponent>(
      {.start_time = third, .end_time = third + MIN_TD},
      values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 1}}))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 8}, {2, 12}})));
}

TEST_CASE("mesh checkpoint restores recursive dependencies and subscriptions without replay", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<RecursiveComponent>(
      {.start_time = MIN_ST, .end_time = second},
      values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 2}, {3, 3}})),
      values<Value>(dict_delta<Int, TS<Int>>({{2, 1}, {3, 2}}))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 12}, {3, 15}})));
  CHECK_OUTPUT(eval_node_with_options<RecursiveComponent>(
      {.start_time = second, .end_time = second + 3 * MIN_TD},
      values<Value>(none, dict_delta<Int, TS<Int>>({{1, 5}}), none),
      values<Value>(none, none, dict_delta<Int, TS<Int>>({{3, 1}}))),
      values<Value>(none, dict_delta<Int, TS<Int>>({{1, 15}, {2, 17}, {3, 20}}),
                    dict_delta<Int, TS<Int>>({{3, 18}})));
}

TEST_CASE("mesh checkpoint restores generic references to recursive subscriptions at every cut", "[checkpoint][mesh][reference]") {
  stdlib::register_standard_operators();
  const auto inputs = values<Value>(none, dict_delta<Int, TS<Int>>({{1, 10}, {2, 2}, {3, 3}}),
      dict_delta<Int, TS<Int>>({{1, 5}}), none, dict_delta<Int, TS<Int>>({{2, 1}}), none,
      dict_delta<Int, TS<Int>>({{3, 4}}), none);
  const auto links = values<Value>(none, dict_delta<Int, TS<Int>>({{2, 1}, {3, 2}}), none, none,
      dict_delta<Int, TS<Int>>({{3, 1}}), dict_delta<Int, TS<Int>>({}, {2}), none, none);
  const auto interval = [](std::size_t begin, std::size_t end) {
    return EvalNodeRunOptions{.start_time = MIN_ST + MIN_TD * static_cast<Int>(begin),
                             .end_time = MIN_ST + MIN_TD * static_cast<Int>(end)};
  };
  std::vector<std::optional<Value>> expected;
  {
    GlobalContext context;
    expected = eval_node_with_options<RecursiveComponent>(interval(0, inputs.size()), inputs, links);
    expected.resize(inputs.size());
  }
  REQUIRE_FALSE(expected[3]);
  for (std::size_t cut = 1; cut <= inputs.size(); ++cut) {
    CAPTURE(cut);
    std::optional<ComponentCheckpoint> image;
    for (std::size_t begin = 0; begin < inputs.size();) {
      const auto end = cut == inputs.size() ? begin + 1 : begin == 0 ? cut : inputs.size();
      const auto slice = [&](const auto &values) {
        return std::vector<std::optional<Value>>(values.begin() + begin, values.begin() + end);
      };
      GlobalContext context;
      configure(context, image);
      CHECK_OUTPUT(eval_node_with_options<RecursiveComponent>(interval(begin, end), slice(inputs), slice(links)),
                   slice(expected));
      REQUIRE(image);
      begin = end;
    }
  }
}

TEST_CASE("mesh checkpoint restores every read one instance has of a key", "[checkpoint][mesh][hgraph#2498]") {
  stdlib::register_standard_operators();
  using Steps = std::vector<std::optional<Value>>;
  const auto delta = [](std::initializer_list<std::pair<Int, Int>> modified,
                        std::initializer_list<Int> removed = {}) {
    return dict_delta<Int, TS<Int>>(modified, removed);
  };
  // Runs the steps with a restart after each number of them in turn, and
  // after every one.
  const auto check_every_cut = [](const Steps &inputs, const Steps &a, const Steps &b, const Steps &expected) {
    const Steps keys{set_delta<Int>({3}, {})};
    const auto count = expected.size();
    for (std::size_t cut = 1; cut <= count; ++cut) {
      CAPTURE(cut);
      std::optional<ComponentCheckpoint> image;
      for (std::size_t begin = 0; begin < count;) {
        const auto end = cut == count ? begin + 1 : begin == 0 ? cut : count;
        const auto slice = [&](Steps steps) {
          steps.resize(count);
          return Steps(steps.begin() + begin, steps.begin() + end);
        };
        GlobalContext context;
        configure(context, image);
        CHECK_OUTPUT(eval_node_with_options<TwoPeerComponent>(
            {.start_time = MIN_ST + MIN_TD * static_cast<Int>(begin),
             .end_time = MIN_ST + MIN_TD * static_cast<Int>(end)},
            slice(inputs), slice(a), slice(b), slice(keys)), slice(expected));
        REQUIRE(image);
        begin = end;
      }
    }
  };
  const auto first = delta({{1, 10}, {2, 5}, {3, 0}});
  const auto both_read_1 = delta({{1, 10}, {3, 20}});

  SECTION("the reads move away one at a time") {
    check_every_cut(
        values<Value>(first, none, none, delta({{1, 11}}), none, delta({{1, 12}, {2, 6}})),
        values<Value>(delta({{3, 1}}), none, none, none, delta({{3, 2}}), none),
        values<Value>(delta({{3, 1}}), none, delta({{3, 2}}), none, none, none),
        values<Value>(both_read_1, none, delta({{2, 5}, {3, 15}}), delta({{1, 11}, {3, 16}}),
                      delta({{3, 10}}, {1}), delta({{2, 6}, {3, 12}})));
  }
  SECTION("the reads become invalid one at a time") {
    check_every_cut(
        values<Value>(first, none, none, delta({{1, 11}}), none, delta({{1, 12}, {3, 1}})),
        values<Value>(delta({{3, 1}}), none, none, none, delta({}, {3}), none),
        values<Value>(delta({{3, 1}}), none, delta({}, {3}), none, none, none),
        values<Value>(both_read_1, none, delta({{3, 10}}), delta({{1, 11}, {3, 11}}),
                      delta({{3, 0}}, {1}), delta({{3, 1}})));
  }
}

TEST_CASE("mesh checkpoint restores both reads of a link that closes a cycle", "[checkpoint][mesh][hgraph#2498]") {
  stdlib::register_standard_operators();
  const auto links = [](std::initializer_list<std::pair<Int, Int>> modified) {
    return values<Value>(dict_delta<Int, TS<Int>>(modified));
  };
  // 3 reads 1 twice. After the restore 1 reads 3, and one read of 1 moves.
  for (const bool first_moves : {false, true}) {
    CAPTURE(first_moves);
    GlobalContext context;
    std::optional<ComponentCheckpoint> image;
    configure(context, image);
    const auto second = MIN_ST + MIN_TD;
    CHECK_OUTPUT(eval_node_with_options<TwoPeerComponent>(
        {.start_time = MIN_ST, .end_time = second}, links({{1, 10}, {2, 5}, {3, 0}}),
        links({{3, 1}}), links({{3, 1}}), values<Value>(set_delta<Int>({1, 3}, {}))),
        links({{1, 10}, {3, 20}}));
    REQUIRE(image);
    CHECK_THROWS_WITH(eval_node_with_options<TwoPeerComponent>(
        {.start_time = second, .end_time = second + MIN_TD}, values<Value>(none),
        first_moves ? links({{1, 3}, {3, 2}}) : links({{1, 3}}),
        first_moves ? values<Value>(none) : links({{3, 2}}), values<Value>(none)),
        Catch::Matchers::ContainsSubstring("mesh_ has a dependency cycle"));
  }
}

TEST_CASE("mesh checkpoint retains on-demand instances and removes retired dependency chains", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<DemandComponent>(
      {.start_time = MIN_ST, .end_time = second},
      values<Value>(dict_delta<Int, TS<Int>>({{1, 0}, {2, 1}}))),
      values<Value>(dict_delta<Int, TS<Int>>({{0, 0}, {1, 1}, {2, 3}})));
  CHECK_OUTPUT(eval_node_with_options<DemandComponent>(
      {.start_time = second, .end_time = second + 3 * MIN_TD},
      values<Value>(none, dict_delta<Int, TS<Int>>({{2, 0}}), dict_delta<Int, TS<Int>>({}, {1, 2}))),
      values<Value>(none, dict_delta<Int, TS<Int>>({{2, 2}}), dict_delta<Int, TS<Int>>({}, {0, 1, 2})));
  const auto third = second + 3 * MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<DemandComponent>(
      {.start_time = third, .end_time = third + MIN_TD},
      values<Value>(dict_delta<Int, TS<Int>>({{2, 1}}))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 1}, {2, 3}})));
}

TEST_CASE("mesh checkpoint restores key-set subscriptions quietly", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<KeySetComponent>(
      {.start_time = MIN_ST, .end_time = second}, values<Value>(set_delta<Int>({1, 2}, {}))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 2}, {2, 2}})));
  CHECK_OUTPUT(eval_node_with_options<KeySetComponent>(
      {.start_time = second, .end_time = second + 2 * MIN_TD},
      values<Value>(none, set_delta<Int>({3}, {1}))),
      values<Value>(none, dict_delta<Int, TS<Int>>({{2, 2}, {3, 2}}, {1})));
}

TEST_CASE("mesh checkpoint refuses malformed instance topology before evaluation", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  (void)eval_node_with_options<AccumulatingComponent>(
      {.start_time = MIN_ST, .end_time = second}, values<Value>(dict_delta<Int, TS<Int>>({{1, 2}})));
  REQUIRE(image.has_value());
  bool changed = false;
  for (auto &node : image->graph.nodes) {
    if (!node.custom.children.empty()) {
      node.custom.children.front().slot = KeySlotStore::npos;
      changed = true;
      break;
    }
  }
  REQUIRE(changed);
  CHECK_THROWS_WITH(eval_node_with_options<AccumulatingComponent>(
      {.start_time = second, .end_time = second + MIN_TD}, values<Value>(none)),
      Catch::Matchers::ContainsSubstring("mesh child slot, key or rank is inconsistent"));
}

TEST_CASE("mesh checkpoint restores dependency order independently of child image order", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<RecursiveComponent>(
      {.start_time = MIN_ST, .end_time = second},
      values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 2}, {3, 3}, {4, 40}})),
      values<Value>(dict_delta<Int, TS<Int>>({{2, 1}, {3, 2}}))),
      values<Value>(dict_delta<Int, TS<Int>>({{1, 10}, {2, 12}, {3, 15}, {4, 40}})));
  REQUIRE(image);
  bool reordered{};
  for (auto &node : image->graph.nodes) {
    if (node.custom.children.empty()) { continue; }
    const auto metadata = node.custom.payload.as_list();
    const auto free_count = static_cast<std::size_t>(metadata.at(4).checked_as<Int>());
    const auto rank_offset = 6 + free_count;
    const auto child_count = node.custom.children.size();
    REQUIRE(child_count == 4);
    // Ranks accompany child images, while dependency edges and reference
    // locators name stable slots. Reordering the inventory changes no topology.
    ListBuilder shuffled{TypeRegistry::instance().scalar_type<Int>()};
    for (std::size_t i = 0; i < metadata.size(); ++i) {
      const auto source = i >= rank_offset && i < rank_offset + child_count
          ? rank_offset + child_count - 1 - (i - rank_offset) : i;
      shuffled.push_back(metadata.at(source));
    }
    node.custom.payload = shuffled.build();
    std::reverse(node.custom.children.begin(), node.custom.children.end());
    reordered = true;
    break;
  }
  REQUIRE(reordered);
  CHECK_OUTPUT(eval_node_with_options<RecursiveComponent>(
      {.start_time = second, .end_time = second + 2 * MIN_TD},
      values<Value>(none, dict_delta<Int, TS<Int>>({{1, 5}, {4, 2}})), values<Value>(none, none)),
      values<Value>(none, dict_delta<Int, TS<Int>>({{1, 15}, {2, 17}, {3, 20}, {4, 42}})));
}

TEST_CASE("mesh checkpoint keeps previous completion when resumed dependencies form a cycle", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  (void)eval_node_with_options<DemandComponent>(
      {.start_time = MIN_ST, .end_time = second},
      values<Value>(dict_delta<Int, TS<Int>>({{1, 0}, {2, 1}})));
  REQUIRE(image.has_value());
  const auto saved_cut = image->cut;
  CHECK_THROWS_WITH(eval_node_with_options<DemandComponent>(
      {.start_time = second, .end_time = second + MIN_TD},
      values<Value>(dict_delta<Int, TS<Int>>({{0, 2}}))),
      Catch::Matchers::ContainsSubstring("mesh_ has a dependency cycle"));
  CHECK(image->cut == saved_cut);
}

TEST_CASE("mesh checkpoint resumes a never-initialized empty mesh", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<AccumulatingComponent>(
      {.start_time = MIN_ST, .end_time = second}, values<Value>(none)), values<Value>(none));
  REQUIRE(image.has_value());
  CHECK_OUTPUT(eval_node_with_options<AccumulatingComponent>(
      {.start_time = second, .end_time = second + MIN_TD},
      values<Value>(dict_delta<Int, TS<Int>>({{4, 8}}))),
      values<Value>(dict_delta<Int, TS<Int>>({{4, 8}})));
}

TEST_CASE("mesh checkpoint bootstrap nothing source remains invalid after recovery", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  CHECK_OUTPUT(eval_node_with_options<NeverTicksComponent>(
      {.start_time = MIN_ST, .end_time = second}, values<Int>(1)), values<Int>(none));
  REQUIRE(image.has_value());
  CHECK_OUTPUT(eval_node_with_options<NeverTicksComponent>(
      {.start_time = second, .end_time = second + MIN_TD}, values<Int>(2)), values<Int>(none));
}

TEST_CASE("mesh checkpoint never commits a failed child stop and completes other teardown", "[checkpoint][mesh]") {
  stdlib::register_standard_operators();
  GlobalContext context;
  std::optional<ComponentCheckpoint> image;
  configure(context, image);
  const auto second = MIN_ST + MIN_TD;
  (void)eval_node_with_options<FailingStopComponent>(
      {.start_time = MIN_ST, .end_time = second},
      values<Value>(dict_delta<Int, TS<Int>>({{1, 2}, {2, 3}})));
  REQUIRE(image.has_value());
  const auto saved_cut = image->cut;
  stopped_children = 0;
  SECTION("completed day teardown") {
    CHECK_THROWS_WITH(eval_node_with_options<FailingStopComponent>(
        {.start_time = second, .end_time = second + MIN_TD},
        values<Value>(dict_delta<Int, TS<Int>>({{1, -10}, {2, 4}}))),
        Catch::Matchers::ContainsSubstring("mesh child stop failed"));
  }
  SECTION("membership removal teardown") {
    CHECK_THROWS_WITH(eval_node_with_options<FailingStopComponent>(
        {.start_time = second, .end_time = second + 2 * MIN_TD},
        values<Value>(dict_delta<Int, TS<Int>>({{1, -10}, {2, 4}}), dict_delta<Int, TS<Int>>({}, {1}))),
        Catch::Matchers::ContainsSubstring("mesh child stop failed"));
  }
  CHECK(image->cut == saved_cut);
  CHECK(stopped_children == 2);
}
