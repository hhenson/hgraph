#include <hgraph/runtime/graph.h>

#include "../types/time_series/ts_data/ownership.h"
#include "window_expiry_subscriptions.h"
#include "registry_snapshot_detail.h"
#include "root_evaluation_step.h"
#include "window_expiry_service.h"
#include "window_removals.h"

#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>

#include <hgraph/runtime/executor.h>
#include <hgraph/runtime/lifecycle_observer.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/types/metadata/debug_descriptor.h>
#include <hgraph/types/metadata/type_record_registry.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace hgraph {
namespace { class WindowRemovalQueue; }

// The four low address bits also carry tick flags in the storage-side handle.
struct alignas(16) WindowRemovalRegistration {
  WindowRemovalQueue *queue{};
  void *window{};
  SetWindowRemovalRegistration set_registration{};
  DateTime time{MIN_DT};
};

namespace {
// Keep the first removal inline for the common single count-window roll.
// Concurrently removing windows occupy a dense array. Its indices never
// escape: when the array moves, the registered windows receive their new slot.
class WindowRemovalQueue {
public:
  ~WindowRemovalQueue() {
    if (first_.window) { retire(first_); }
    while (!more_.empty()) { retire(more_.back()); }
  }

  WindowRemovalRegistration *add(void *window, DateTime time, SetWindowRemovalRegistration set_registration) {
    WindowRemovalRegistration entry{this, window, set_registration, time};
    if (!first_.window) {
      first_ = entry;
      return &first_;
    }
    const bool growing = more_.size() == more_.capacity();
    // The mutation has already formed the change. If the array cannot grow,
    // retire the untracked payload as the allocation failure propagates.
    auto rollback = make_scope_exit([&] noexcept { set_registration(window, nullptr); });
    more_.push_back(entry);
    rollback.release();
    if (growing) {
      for (std::size_t i = 0; i + 1 < more_.size(); ++i) { rebind(more_[i]); }
    }
    return &more_.back();
  }

  void cancel(WindowRemovalRegistration &entry) noexcept {
    if (&entry == &first_) { first_ = {}; return; }
    if (&entry != &more_.back()) {
      entry = more_.back();
      rebind(entry);
    }
    more_.pop_back();
  }

  void retire_before(DateTime time, bool inclusive) noexcept {
    const auto due = [=](const auto &entry) { return entry.time < time || (inclusive && entry.time == time); };
    if (first_.window && due(first_)) { retire(first_); }
    // Ordinarily every entry is due. Popping from the end avoids rewriting
    // a peer's registration on each retirement. A payload destructor may
    // dispose another registered owner, so the current size bounds the cursor.
    for (std::size_t i = more_.size(); i != 0;) {
      if (due(more_[--i])) {
        retire(more_[i]);
        i = std::min(i, more_.size());
      }
    }
    // A caller explicitly releasing a completed step may never drive another.
    // Ordinary clock advances keep the allocation for the next batch.
    if (inclusive && more_.empty()) { std::vector<WindowRemovalRegistration>{}.swap(more_); }
  }

private:
  static void rebind(WindowRemovalRegistration &entry) noexcept {
    entry.set_registration(entry.window, &entry);
  }
  void retire(WindowRemovalRegistration &entry) noexcept {
    const auto copy = entry;
    cancel(entry);
    copy.set_registration(copy.window, nullptr);
  }
  WindowRemovalRegistration first_{};
  std::vector<WindowRemovalRegistration> more_;
};

constexpr std::size_t invalid_cursor = std::numeric_limits<std::size_t>::max();

[[nodiscard]] GlobalState initial_graph_builder_state() {
  if (const GlobalState *state = GlobalContext::active_state()) {
    return *state;
  }
  return GlobalState{};
}

/** "node[3 'my_label']" — the identity prefix used in diagnostics. */
[[nodiscard]] std::string node_identity(const NodeView &node,
                                        std::size_t index) {
  std::string id = "node[" + std::to_string(index);
  std::string_view name{};
  if (node.valid()) {
    name = node.label();
    if (name.empty() && node.schema() != nullptr &&
        node.schema()->display_name != nullptr) {
      name = node.schema()->display_name;
    }
  }
  if (!name.empty()) {
    id += " '";
    id.append(name);
    id += '\'';
  }
  id += ']';
  return id;
}

/**
 * Re-throw the in-flight exception annotated with the throwing node's
 * identity. Applied only at the ROOT graph boundary: exceptions inside
 * nested graphs must reach ``try_except_`` / per-node error capture
 * unmodified (``NodeError.error_msg`` is the original ``what()``), so
 * the annotation happens exactly once — where an exception would
 * otherwise leave the runtime with no clue which node threw.
 */
[[noreturn]] void rethrow_with_node_identity(const NodeView &node,
                                             std::size_t index,
                                             const char *phase) {
  const std::string prefix =
      node_identity(node, index) + ' ' + phase + " failed: ";
  const auto active = std::current_exception();
  const auto message = fallback_on_exception(std::optional<std::string>{}, [&]() -> std::optional<std::string> {
    try { std::rethrow_exception(active); }
    catch (const std::exception &failure) {
      std::string owned_message = prefix + failure.what();
      static_cast<void>(fallback_on_exception(false, [&] {
        const ErrorCaptureOptions options =
            node.graph().root().executor().error_capture_options();
        const NodeErrorFields details = capture_node_error(
            node, node.graph().evaluation_time(), failure.what(), options);
        if (!details.activation_back_trace.empty()) {
          owned_message += "\nActivation Back Trace:\n";
          owned_message += details.activation_back_trace;
        }
        return true;
      }));
      return owned_message;
    }
  });
  if (!message) { throw std::runtime_error(prefix + "unknown error"); }
  std::throw_with_nested(std::runtime_error(*message));
}

/** Render a graph-schedule entry for dump(): sentinels by name, else raw ticks.
 */
[[nodiscard]] std::string schedule_to_string(DateTime when) {
  if (when == MIN_DT) {
    return "-";
  }
  if (when == MAX_DT) {
    return "MAX_DT";
  }
  return std::to_string(when.time_since_epoch().count());
}

[[nodiscard]] TSOutputView
output_at_path(TSOutputView view, const std::vector<std::size_t> &path) {
  for (const std::size_t component : path) {
    if (view.schema() == nullptr) {
      throw std::logic_error("Graph output path requires a typed output view");
    }
    // Any structural hop through a REF source resolves via its from-REF
    // alternative first (key-set hops, field projections of REF[TSB], ...).
    view = view.through_reference();
    if (component == ts_key_set_path_component) {
      view = view.as_dict().key_set();
      continue;
    }
    view = view.indexed_child_at(component);
  }
  return view;
}

[[nodiscard]] TSOutputView edge_source_root(NodeView view,
                                            DateTime evaluation_time,
                                            GraphEdgeSourceKind source_kind) {
  switch (source_kind) {
  case GraphEdgeSourceKind::Output:
    return view.output(evaluation_time);
  case GraphEdgeSourceKind::ErrorOutput:
    return view.error_output(evaluation_time);
  case GraphEdgeSourceKind::RecordableState:
    return view.recordable_state(evaluation_time);
  }
  throw std::logic_error("Graph edge source kind is invalid");
}

[[nodiscard]] TSInputView input_at_path(TSInputView view,
                                        const std::vector<std::size_t> &path) {
  for (const std::size_t component : path) {
    if (view.schema() == nullptr) {
      throw std::logic_error("Graph input path requires a typed input view");
    }
    if (component == ts_key_set_path_component) {
      throw std::invalid_argument(
          "Graph input path cannot address a TSD key set");
    }
    view = view.indexed_child_at(component);
  }
  return view;
}

struct NestedGraphRuntimeStorage;
using ChildWakes = std::multimap<std::pair<std::size_t, DateTime>, NestedGraphRuntimeStorage *>;

struct GraphRuntimeBaseStorage {
  GraphRuntimeBaseStorage() = default;

  GraphRuntimeBaseStorage(const GraphRuntimeBaseStorage &) = delete;
  GraphRuntimeBaseStorage &operator=(const GraphRuntimeBaseStorage &) = delete;
  GraphRuntimeBaseStorage(GraphRuntimeBaseStorage &&) noexcept = default;
  GraphRuntimeBaseStorage &
  operator=(GraphRuntimeBaseStorage &&) noexcept = default;
  ~GraphRuntimeBaseStorage() = default;

  DateTime next_scheduled_time{MAX_DT};
  DateTime evaluation_time{MIN_DT};
  // The node that the pass at ``evaluation_time`` is at. While the graph is
  // idle, a cursor on a node means that the pass is paused there (or failed
  // there), the first node included. A pass that is over leaves the cursor
  // past the last node. ``invalid_cursor`` until a pass reaches a node
  // (hgraph#2613).
  std::size_t evaluation_cursor{invalid_cursor};
  // The first pass of a started graph: a failure moves the evaluation of each
  // due node it did not reach one step on, instead of retiring it. Nodes from
  // this index on have not been reached yet. ``invalid_cursor`` once a pass has
  // completed (hgraph#2434, hgraph#2454).
  std::size_t first_pass_from{invalid_cursor};
  bool started{false};
  bool starting{false};
  bool stopping{false};
  bool evaluating{false};
  bool evaluation_failed{false};
  bool first_pass_deferred{false};
  // Graphs with scheduled children keep one registration per child, ordered
  // by owner and deadline. Leaf graphs do not construct the tree.
  std::optional<ChildWakes> child_wakes{};
  // Restore-only cold state: marked before start so activation cannot
  // overwrite a selected node's saved REF observation clocks.
  std::vector<bool> restored_reference_nodes{};
  /** Graph traits (parent-chained key-value metadata; GraphView::trait_or).
      The same value-layer ``Map<string, Any>`` store as GlobalState. */
  // Most graphs have no local traits. Keep that case allocation-free: a
  // GlobalState owns a mutable map, so default-constructing one for every
  // short-lived nested graph would allocate even though trait lookup simply
  // bubbles to the parent.
  std::optional<GlobalState> traits{};
  std::unique_ptr<WindowExpirySubscriptions> window_subscriptions{};
  /** The executor-owned lifecycle observer list, cached once at construction
      (root: from the root executor; nested: one hop to the parent graph's own
      cached pointer) so the hot path never walks the nested-parent chain. */
  LifecycleObserverList *lifecycle_observers{nullptr};
  /** Borrowed from executor storage; nested graphs copy their parent's pointer.
   */
  spdlog::logger *logger{nullptr};
  /** Selected with ``logger`` and cached through nested graphs in O(1). */
  const LoggerOps *logger_ops{nullptr};
  const TypeRealizationSnapshot *type_realization{nullptr};
  /** Opaque extension/module state. The graph header is destroyed after node
      storage, so code-bearing leases outlive every callback which can use it. */
  std::vector<std::shared_ptr<void>> retained_extension_state{};
};

struct GraphRuntimeContext;

/** Which engine queue currently holds a root's retired-graph expiry callback. */
enum class RetiredExpiryQueue : std::uint8_t { None, After, Before };

// Configuration is copied into and out of an execution. Runtime-only root
// references use typed slots alongside it and never enter that value map.
struct RootGraphGlobalState {
  GlobalState configuration{};
  std::shared_ptr<WindowExpiryService> window_expiry{};
  WindowRemovalQueue window_removals{};
  std::shared_ptr<WindowRemovalClock> ring_removal_clock{};
  void close_ring_removal_clock() noexcept {
    if (ring_removal_clock) { ring_removal_clock->step = nullptr; ring_removal_clock.reset(); }
  }
};

struct RootGraphRuntimeStorage : GraphRuntimeBaseStorage {
  RootGraphRuntimeStorage() = default;
  ~RootGraphRuntimeStorage();

  [[nodiscard]] GraphExecutorView root_executor() noexcept {
    return GraphExecutorView{root_executor_ptr};
  }

  RootGraphGlobalState global_state{};
  RootStepInspection step_inspection{};
  ExecutorPtr root_executor_ptr{};
  /** Nested graphs stopped under this root whose TS-23 expiry is still
      pending: an intrusive list through their own headers, so a stop
      allocates nothing, drained by one cycle-boundary callback per root
      (``expire_retired_nested_graphs``). */
  NestedGraphRuntimeStorage *retired_head{nullptr};
  NestedGraphRuntimeStorage *retired_tail{nullptr};
  /** The drain's next entry; unlinking keeps it valid if an invalidation
      callback disposes a sibling mid-walk. */
  NestedGraphRuntimeStorage *retired_cursor{nullptr};
  RetiredExpiryQueue retired_expiry_queue{RetiredExpiryQueue::None};
};

struct NestedGraphRuntimeStorage : GraphRuntimeBaseStorage {
  NestedGraphRuntimeStorage() = default;
  // Disposal unlinks a pending expiry before the header's address may be
  // used by another graph incarnation.
  ~NestedGraphRuntimeStorage();

  [[nodiscard]] NodeView parent_node() { return NodeView{parent_node_ptr}; }

  NodePtr parent_node_ptr{};
  /** This graph's shape, set once at construction. With the header's own
      address it locates the graph's memory (nested_graph_memory), so code
      holding only the header reaches the graph: a parent's failure cleanup
      from a wake registration (hgraph#2252) and the root's retired-graph
      expiry. The context is interned and outlives every instance. */
  const GraphRuntimeContext *runtime_context{nullptr};
  std::optional<ChildWakes::iterator> parent_wake{};
  // Retain the tree allocation across idle periods and same-cycle deliveries.
  ChildWakes::node_type detached_parent_wake{};
  /** Keyed-parent hook: out-of-band child schedules report (context, when)
      so the parent can track WHICH child is due without scanning slots. */
  void (*child_schedule_observer)(void *, DateTime, bool) = nullptr;
  void *child_schedule_observer_context = nullptr;
  /** Set while this stopped graph waits in its root's retired list; the
      context and memory locate its owned endpoints at expiry. */
  RootGraphRuntimeStorage *retired_root{nullptr};
  NestedGraphRuntimeStorage *retired_prev{nullptr};
  NestedGraphRuntimeStorage *retired_next{nullptr};
  DateTime retired_at{MIN_DT};
};

void unlink_retired(NestedGraphRuntimeStorage &graph) noexcept {
  auto *root = graph.retired_root;
  if (root == nullptr) {
    return;
  }
  if (root->retired_cursor == &graph) {
    root->retired_cursor = graph.retired_next;
  }
  (graph.retired_prev != nullptr ? graph.retired_prev->retired_next : root->retired_head) = graph.retired_next;
  (graph.retired_next != nullptr ? graph.retired_next->retired_prev : root->retired_tail) = graph.retired_prev;
  graph.retired_root = nullptr;
  graph.retired_prev = nullptr;
  graph.retired_next = nullptr;
}

RootGraphRuntimeStorage::~RootGraphRuntimeStorage() {
  global_state.close_ring_removal_clock();
  // Node storage, and with it every nested header, is destroyed before the
  // root header, so the list is normally empty here; never leave an entry
  // pointing at a destroyed root.
  while (retired_head != nullptr) {
    unlink_retired(*retired_head);
  }
}

NestedGraphRuntimeStorage::~NestedGraphRuntimeStorage() { unlink_retired(*this); }

inline constexpr std::string_view graph_header_field_name{"header"};
inline constexpr std::string_view graph_nodes_field_name{"nodes"};
inline constexpr std::string_view graph_schedule_field_name{"schedule"};

struct GraphNodeRuntimeLocation {
  NodeTypeRef type{};
  std::size_t offset{0};
};

struct GraphRuntimeStorageLayout {
  std::size_t node_count{0};
  std::size_t header_offset{0};
  std::size_t schedule_offset{0};
  std::size_t schedule_stride{0};
};

struct GraphRuntimeContext {
  GraphRuntimeStorageLayout layout{};
  std::vector<GraphNodeRuntimeLocation> node_locations{};
  std::vector<WindowExpiryPath> window_expiry_paths{};
  std::vector<GraphEdge>                                   initial_reference_edges{};
  std::vector<std::pair<std::size_t, GraphEdgeSourceKind>> owned_outputs{};
};

[[nodiscard]] const GraphRuntimeContext &graph_context(const void *context) {
  if (context == nullptr) {
    throw std::logic_error("Graph runtime context is null");
  }
  return *static_cast<const GraphRuntimeContext *>(context);
}

[[nodiscard]] const MemoryUtils::StoragePlan &
graph_nodes_plan_for(const std::vector<NodeBuilder> &nodes) {
  auto builder = MemoryUtils::tuple();
  builder.reserve(nodes.size());
  for (const NodeBuilder &node : nodes) {
    builder.add_plan(node.type().checked_plan());
  }
  return builder.build();
}

[[nodiscard]] const MemoryUtils::StoragePlan &
graph_storage_plan_for(const MemoryUtils::StoragePlan &header_plan,
                       const std::vector<NodeBuilder> &nodes) {
  auto builder = MemoryUtils::named_tuple();
  builder.reserve(3);
  builder.add_field(graph_header_field_name, header_plan);
  builder.add_field(graph_nodes_field_name, graph_nodes_plan_for(nodes));
  builder.add_field(graph_schedule_field_name,
                    MemoryUtils::array_plan<GraphNodeSchedule>(nodes.size()));
  return builder.build();
}

template <typename Header>
[[nodiscard]] const MemoryUtils::StoragePlan &
graph_storage_plan_for(const std::vector<NodeBuilder> &nodes) {
  return graph_storage_plan_for(MemoryUtils::plan_for<Header>(), nodes);
}

[[nodiscard]] GraphRuntimeContext graph_runtime_context_for(const MemoryUtils::StoragePlan &plan,
                                                            const std::vector<NodeBuilder> &node_builders,
                                                            const std::vector<GraphEdge>   &edges,
                                                            const std::vector<const TSValueTypeMetaData *> &source_views) {
    const auto &header       = plan.component(graph_header_field_name);
    const auto &node_storage = plan.component(graph_nodes_field_name);
    const auto &schedule     = plan.component(graph_schedule_field_name);
    if (!node_storage.plan->is_tuple() || node_storage.plan->component_count() != node_builders.size()) {
        throw std::logic_error("Graph storage plan has an invalid node storage tuple");
    }
    if (!schedule.plan->is_array() || schedule.plan->array_count() != node_builders.size()) {
        throw std::logic_error("Graph storage plan has an invalid schedule array");
    }

    GraphRuntimeContext context;
    context.layout = GraphRuntimeStorageLayout{
        .node_count      = node_builders.size(),
        .header_offset   = header.offset,
        .schedule_offset = schedule.offset,
        .schedule_stride = schedule.plan->array_stride(),
    };
    context.node_locations.reserve(node_builders.size());
    for (std::size_t index = 0; index < node_builders.size(); ++index) {
        const auto  node_type      = node_builders[index].type();
        const auto &node_component = node_storage.plan->component(index);
        if (node_component.plan != node_type.plan()) {
            throw std::logic_error("Graph storage plan node component does not match node type");
        }
        context.node_locations.push_back(GraphNodeRuntimeLocation{
            .type   = node_type,
            .offset = node_storage.offset + node_component.offset,
        });
        plan_window_expiry(context.window_expiry_paths, node_builders[index], index);
        const auto *schema = node_builders[index].type().schema();
        if (schema->output_schema != nullptr) { context.owned_outputs.emplace_back(index, GraphEdgeSourceKind::Output); }
        if (schema->error_output_schema != nullptr) { context.owned_outputs.emplace_back(index, GraphEdgeSourceKind::ErrorOutput); }
        if (schema->recordable_state_schema != nullptr) {
            context.owned_outputs.emplace_back(index, GraphEdgeSourceKind::RecordableState);
        }
    }
    const auto schema_at_path = [](const TSValueTypeMetaData *schema, const std::vector<std::size_t> &path, bool output) {
        for (const auto component : path) {
            if (output) {
                while (schema != nullptr && schema->kind == TSTypeKind::REF) { schema = schema->referenced_ts(); }
            }
            if (schema == nullptr) { return schema; }
            if (output && component == ts_key_set_path_component) {
                schema = schema->kind == TSTypeKind::TSD ? TypeRegistry::instance().tss(schema->key_type()) : nullptr;
            } else if (schema->kind == TSTypeKind::TSB) {
                schema = component < schema->field_count() ? schema->fields()[component].type : nullptr;
            } else {
                schema = schema->element_ts();
            }
        }
        return schema;
    };
    for (std::size_t ordinal = 0; ordinal < edges.size(); ++ordinal) {
        const auto &edge = edges[ordinal];
        const auto *source_view = source_views.empty() ? nullptr : source_views.at(ordinal);
        const auto source_node = graph_edge_source_node(edge.source_node);
        if (source_node >= node_builders.size() || edge.target_node >= node_builders.size()) { continue; }
        const auto                *source_meta = node_builders[source_node].type().schema();
        const auto                *target_meta = node_builders[edge.target_node].type().schema();
        const TSValueTypeMetaData *source      = nullptr;
        switch (graph_edge_source_kind(edge.source_node)) {
            case GraphEdgeSourceKind::Output: source = source_meta->output_schema; break;
            case GraphEdgeSourceKind::ErrorOutput: source = source_meta->error_output_schema; break;
            case GraphEdgeSourceKind::RecordableState: source = source_meta->recordable_state_schema; break;
        }
        source             = schema_at_path(source, edge.source_path, true);
        if (source_view != nullptr && source_view->kind != TSTypeKind::SIGNAL)
        {
            if (!TSOutput::binding_compatible(source, *source_view))
            {
                throw std::invalid_argument("Graph edge declared source view is incompatible with its producer");
            }
        }
        const auto *target = schema_at_path(target_meta->input_schema, edge.target_path, false);
        if (source != nullptr && target != nullptr && source->kind != TSTypeKind::REF && target->kind == TSTypeKind::REF) {
            context.initial_reference_edges.push_back(edge);
        }
    }
    return context;
}

template <typename Header>
[[nodiscard]] Header &graph_header(const GraphRuntimeContext &context,
                                   void *memory) {
  return *MemoryUtils::cast<Header>(
      MemoryUtils::advance(memory, context.layout.header_offset));
}

template <typename Header>
[[nodiscard]] const Header &graph_header(const GraphRuntimeContext &context,
                                         const void *memory) {
  return *MemoryUtils::cast<Header>(
      MemoryUtils::advance(memory, context.layout.header_offset));
}

/** The memory of the graph whose header this is: the header lies at the
    context's ``header_offset`` within it, and graph storage never moves. */
[[nodiscard]] void *nested_graph_memory(NestedGraphRuntimeStorage &header) noexcept {
  return static_cast<std::byte *>(static_cast<void *>(&header)) - header.runtime_context->layout.header_offset;
}

[[nodiscard]] void *graph_node_memory(const GraphRuntimeContext &context,
                                      void *memory, std::size_t index) {
  return MemoryUtils::advance(memory, context.node_locations[index].offset);
}

[[nodiscard]] NodeView graph_node_view(const GraphRuntimeContext &context,
                                       void *memory, std::size_t index) {
  const auto &location = context.node_locations[index];
  return NodeView{location.type, MemoryUtils::advance(memory, location.offset)};
}

[[nodiscard]] GraphNodeSchedule &graph_schedule(const GraphRuntimeContext &context,
                                                void *memory, std::size_t index) {
  return *MemoryUtils::cast<GraphNodeSchedule>(
      MemoryUtils::advance(memory, context.layout.schedule_offset +
                                       index * context.layout.schedule_stride));
}

[[nodiscard]] DateTime next_child_wake(const GraphRuntimeBaseStorage &state, std::size_t index,
                                      DateTime from) noexcept {
  if (!state.child_wakes) { return MAX_DT; }
  const auto &wakes = *state.child_wakes;
  const auto it = wakes.lower_bound({index, from});
  return it != wakes.end() && it->first.first == index ? it->first.second : MAX_DT;
}

[[nodiscard]] DateTime next_node_wake(const GraphRuntimeBaseStorage &state, const GraphNodeSchedule &schedule,
                                     std::size_t index, DateTime from) noexcept {
  const auto children = schedule.children >= from ? schedule.children : next_child_wake(state, index, from);
  return std::min({schedule.notification >= from ? schedule.notification : MAX_DT,
                   schedule.scheduler >= from ? schedule.scheduler : MAX_DT, children});
}

[[nodiscard]] DateTime next_graph_wake(const GraphRuntimeContext &runtime, const GraphRuntimeBaseStorage &state,
                                      void *memory, DateTime from) noexcept {
  DateTime next = MAX_DT;
  for (std::size_t index = 0; index < runtime.layout.node_count; ++index) {
    next = std::min(next, next_node_wake(state, graph_schedule(runtime, memory, index), index, from));
  }
  return next;
}

void consume_node_wake(GraphRuntimeBaseStorage &state, GraphNodeSchedule &schedule, std::size_t index) noexcept {
  const auto now = state.evaluation_time;
  if (schedule.notification == now) { schedule.notification = MIN_DT; }
  if (schedule.children > now || !state.child_wakes) { return; }
  auto &wakes = *state.child_wakes;
  auto it = wakes.lower_bound({index, MIN_DT});
  while (it != wakes.end() && it->first.first == index && it->first.second <= now) {
    const auto wake = it++;
    auto &child = *wake->second;
    child.parent_wake.reset();
    child.detached_parent_wake = wakes.extract(wake);
  }
  schedule.children = it != wakes.end() && it->first.first == index ? it->first.second : MAX_DT;
}

void bind_edges(const GraphRuntimeContext &context, void *memory,
                const std::vector<GraphEdge> &edges,
                const std::vector<const TSValueTypeMetaData *> &source_views) {
  const auto path_label = [](const std::vector<std::size_t> &path) {
    std::string label;
    for (const auto component : path) {
      if (!label.empty()) {
        label += '.';
      }
      label += std::to_string(component);
    }
    return label;
  };
  for (std::size_t ordinal = 0; ordinal < edges.size(); ++ordinal) {
    const auto &edge = edges[ordinal];
    const auto *declared_source_schema = source_views.empty() ? nullptr : source_views.at(ordinal);
    const std::size_t source_node = graph_edge_source_node(edge.source_node);
    if (source_node >= context.layout.node_count ||
        edge.target_node >= context.layout.node_count) {
      throw std::out_of_range("Graph edge references a missing node");
    }

    auto source_view = graph_node_view(context, memory, source_node);
    auto target_view = graph_node_view(context, memory, edge.target_node);
    TSOutputView source;
    TSInputView target;
    try {
      auto source_root =
          edge_source_root(graph_node_view(context, memory, source_node),
                           MIN_DT, graph_edge_source_kind(edge.source_node));
      source = output_at_path(std::move(source_root), edge.source_path);
      target = input_at_path(
          graph_node_view(context, memory, edge.target_node).input(MIN_DT),
          edge.target_path);
      if (target.schema()->kind == TSTypeKind::SIGNAL)
      {
          source = declared_source_view(std::move(source), declared_source_schema);
      }
    } catch (const std::exception &error) {
      throw std::invalid_argument(
          "Graph edge from " + node_identity(source_view, source_node) +
          " path [" + path_label(edge.source_path) + "] to " +
          node_identity(target_view, edge.target_node) + " path [" +
          path_label(edge.target_path) + "] is invalid: " + error.what());
    }
    target.bind_output(source);
  }
}

/**
 * Stop-time subscription teardown — the dual of ``bind_edges``.
 *
 * Lifecycle contract: ``stop`` tears the subscriptions down while every
 * producer's storage is still alive; by dispose time no references may
 * remain. This matters because boundary machinery (services/adaptors)
 * retargets edge-established links at runtime to outputs the ranker
 * never saw, so a link may point at a HIGHER-ranked node — and storage
 * destruction runs in reverse rank, freeing that producer before the
 * consumer's link storage is destroyed. Unbinding here (all storage
 * alive, ``MIN_DT`` so no notifier side effects) leaves the destructor
 * unbind as a no-op backstop. Best-effort per edge: teardown must not
 * throw.
 */
void unbind_edges(const GraphRuntimeContext &context, void *memory,
                  const std::vector<GraphEdge> &edges) noexcept {
  for (const auto &edge : edges) {
    static_cast<void>(fallback_on_exception(false, [&] {
      if (edge.target_node >= context.layout.node_count) {
        return false;
      }
      auto target = input_at_path(
          graph_node_view(context, memory, edge.target_node).input(MIN_DT),
          edge.target_path);
      if (target.is_bindable() && target.bound()) {
        target.unbind_output();
      }
      return true;
    }));
  }
}

/**
 * Stop-time release of output alternative-store subscriptions — the
 * second half of the teardown contract (see unbind_edges). REF
 * alternatives subscribe to their source output and hold links to the
 * currently referenced output, which teardown order may free first;
 * releasing them at stop leaves their destructors nothing to touch.
 */
void release_alternative_subscriptions(const GraphRuntimeContext &context,
                                       void *memory,
                                       DateTime release_time) noexcept {
  for (std::size_t index = 0; index < context.layout.node_count; ++index) {
    auto node = graph_node_view(context, memory, index);
    const auto release = [&](TSOutputView view) {
      if (view.output() != nullptr) {
        view.output()->release_alternative_subscriptions(release_time);
      }
    };

    // These are optional node surfaces, not exceptional conditions.
    // Probe their explicit capabilities before constructing a view;
    // throwing once per absent surface made nested graph stop
    // disproportionately expensive under keyed churn.
    if (node.has_output()) {
      static_cast<void>(fallback_on_exception(false, [&] {
        release(node.output(MIN_DT));
        return true;
      }));
    }
    if (node.has_error_output()) {
      static_cast<void>(fallback_on_exception(false, [&] {
        release(node.error_output(MIN_DT));
        return true;
      }));
    }
    if (node.has_recordable_state()) {
      static_cast<void>(fallback_on_exception(false, [&] {
        release(node.recordable_state(MIN_DT));
        return true;
      }));
    }
  }
}

void unbind_checkpoint_input(TSInputView input) {
  if (input.is_bindable()) {
    if (input.bound()) { input.unbind_output(); }
    return;
  }
  const auto *schema = input.schema();
  const auto count = schema != nullptr && schema->kind == TSTypeKind::TSB
      ? schema->field_count()
      : schema != nullptr && schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl()
          ? schema->fixed_size() : 0;
  for (std::size_t i = 0; i < count; ++i) {
    static_cast<void>(fallback_on_exception(false, [&] {
      unbind_checkpoint_input(input.indexed_child_at(i));
      return true;
    }));
  }
}

void discard_checkpoint_output(TSOutputView output, DateTime time) noexcept {
  static_cast<void>(fallback_on_exception(false, [&] {
    if (!output.bound()) { return true; }
    if (output.output() != nullptr) { output.output()->release_alternative_subscriptions(MIN_DT); }
    if (output.forwarding()) {
      output.clear_forwarding_target();
      return true;
    }
    const auto *schema = output.schema();
    if (schema != nullptr && schema->kind == TSTypeKind::TSD) {
      auto dict = output.as_dict();
      for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
        if (dict.slot_occupied(slot)) { discard_checkpoint_output(dict.at_slot(slot), time); }
    } else {
      const auto count = output.data_view().indexed_child_count();
      for (std::size_t i = 0; i < count; ++i)
        discard_checkpoint_output(output.indexed_child_at(i), time);
    }
    return true;
  }));
}

template <typename Header>
void destroy_constructed_graph_parts(
    const GraphRuntimeContext &context, void *memory, bool graph_complete,
    bool header_constructed, std::size_t constructed_nodes,
    std::size_t constructed_schedule,
    const MemoryUtils::StoragePlan &graph_plan) noexcept {
  if (graph_complete) {
    graph_plan.destroy(memory);
    return;
  }

  const auto &schedule_plan = MemoryUtils::plan_for<GraphNodeSchedule>();
  for (std::size_t index = constructed_schedule; index > 0; --index) {
    schedule_plan.destroy(&graph_schedule(context, memory, index - 1));
  }

  for (std::size_t index = constructed_nodes; index > 0; --index) {
    const auto &location = context.node_locations[index - 1];
    location.type.destroy_at(MemoryUtils::advance(memory, location.offset));
  }

  if (header_constructed) {
    MemoryUtils::plan_for<Header>().destroy(
        MemoryUtils::advance(memory, context.layout.header_offset));
  }
}

template <typename Header, typename InitHeader>
void construct_graph_storage(GraphTypeRef type, const GraphBuilder &builder,
                             void *memory, InitHeader &&init_header) {
  const auto &context = graph_context(type.ops_ref().context);
  const auto &plan = type.checked_plan();
  bool graph_complete = false;
  bool header_constructed = false;
  std::size_t constructed_nodes = 0;
  std::size_t constructed_schedule = 0;
  auto rollback = make_scope_exit([&]() noexcept {
    destroy_constructed_graph_parts<Header>(
        context, memory, graph_complete, header_constructed,
        constructed_nodes, constructed_schedule, plan);
  });

  std::construct_at(&graph_header<Header>(context, memory));
  header_constructed = true;
  if constexpr (std::is_same_v<Header, NestedGraphRuntimeStorage>) {
    graph_header<Header>(context, memory).runtime_context = &context;
  }
  std::forward<InitHeader>(init_header)(graph_header<Header>(context, memory));

  for (std::size_t index = 0; index < context.layout.node_count; ++index) {
    builder.nodes()[index].construct_node_storage(
        graph_node_memory(context, memory, index), index);
    ++constructed_nodes;
  }
  for (std::size_t index = 0; index < context.layout.node_count; ++index) {
    std::construct_at(&graph_schedule(context, memory, index));
    ++constructed_schedule;
  }
  graph_complete = true;
  bind_edges(context, memory, builder.edges(), builder.edge_source_views());
  rollback.release();
}

[[nodiscard]] std::size_t
compute_push_source_nodes_end(const GraphBuilder &builder) {
  std::size_t prefix = 0;
  bool seen_non_push_source = false;

  for (const NodeBuilder &node : builder.nodes()) {
    const NodeKind kind = node.type().schema()->node_kind;
    if (kind == NodeKind::PushSource) {
      if (seen_non_push_source) {
        throw std::invalid_argument(
            "Push source nodes must occupy the graph node prefix");
      }
      ++prefix;
    } else {
      seen_non_push_source = true;
    }
  }

  return prefix;
}

template <typename Storage>
void attach_nodes_impl(const void *context, void *memory, GraphValue *graph) {
  static_cast<void>(sizeof(Storage));
  const auto &runtime = graph_context(context);
  for (std::size_t index = 0; index < runtime.layout.node_count; ++index) {
    auto node = graph_node_view(runtime, memory, index);
    const auto node_type = node.type();
    const auto &ops = node_type.ops_ref();
    ops.attach_graph_impl(ops.context, node.data(), graph, index);
  }
}

template <typename Storage>
bool started_impl(const void *context, const void *memory) noexcept {
  return graph_header<Storage>(graph_context(context), memory).started;
}

template <typename Storage>
bool starting_impl(const void *context, const void *memory) noexcept {
  return graph_header<Storage>(graph_context(context), memory).starting;
}

template <typename Storage>
bool stopping_impl(const void *context, const void *memory) noexcept {
  return graph_header<Storage>(graph_context(context), memory).stopping;
}

template <typename Storage>
bool evaluating_impl(const void *context, const void *memory) noexcept {
  return graph_header<Storage>(graph_context(context), memory).evaluating;
}

template <typename Storage>
DateTime evaluation_time_impl(const void *context,
                              const void *memory) noexcept {
  return graph_header<Storage>(graph_context(context), memory).evaluation_time;
}

template <typename Storage>
DateTime next_scheduled_time_impl(const void *context,
                                  const void *memory) noexcept {
  const auto &state = graph_header<Storage>(graph_context(context), memory);
  if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
    if (state.global_state.window_expiry) {
      return std::min(state.next_scheduled_time, state.global_state.window_expiry->next_time(state.evaluation_time));
    }
  }
  return state.next_scheduled_time;
}

template <typename Storage>
std::size_t node_count_impl(const void *context, const void *memory) noexcept {
  static_cast<void>(sizeof(Storage));
  static_cast<void>(memory);
  return graph_context(context).layout.node_count;
}

template <typename Storage>
NodeView node_at_impl(const void *context, void *memory, std::size_t index) {
  static_cast<void>(sizeof(Storage));
  const auto &runtime = graph_context(context);
  if (index >= runtime.layout.node_count) {
    throw std::out_of_range("Graph node index is out of range");
  }
  return graph_node_view(runtime, memory, index);
}

template <typename Storage>
NodeView failed_node_impl(const void *context, void *memory) noexcept {
  const auto &runtime = graph_context(context);
  const auto &state = graph_header<Storage>(runtime, memory);
  return state.evaluation_failed &&
                 state.evaluation_cursor < runtime.layout.node_count
             ? graph_node_view(runtime, memory, state.evaluation_cursor)
             : NodeView{};
}

void retire_failed_pass(const GraphRuntimeContext &runtime, GraphRuntimeBaseStorage &state, void *memory,
                        DateTime now) noexcept;

/** Retire the due children of a node that a failed pass did not finish
    (hgraph#2252). Each child that was due at ``now`` gives up that work
    without evaluating, then registers its next deadline with this graph
    again, so a later wake of a child the pass never reached is kept. A node
    with no due child costs nothing: its cached earliest child deadline says
    so. Otherwise each due child costs one extraction and at most one
    reinsertion, which lies after ``now`` and so after every due entry the
    walk has still to visit. Keyed hosts keep their own record of which child
    is due (nested_graphs.rst, "A failed pass"), so no observer is called
    here: cleanup runs ``noexcept`` and an observer may allocate. */
void retire_due_children(GraphRuntimeBaseStorage &state, GraphNodeSchedule &schedule, std::size_t index,
                         DateTime now) noexcept {
  if (schedule.children > now || !state.child_wakes) { return; }
  auto &wakes = *state.child_wakes;
  DateTime earliest = MAX_DT;
  auto it = wakes.lower_bound({index, MIN_DT});
  while (it != wakes.end() && it->first.first == index && it->first.second <= now) {
    auto &child = *it->second;
    child.parent_wake.reset();
    child.detached_parent_wake = wakes.extract(it++);
    retire_failed_pass(*child.runtime_context, child, nested_graph_memory(child), now);
    const DateTime next = child.started && !child.stopping ? child.next_scheduled_time : MAX_DT;
    if (next == MAX_DT) { continue; }
    child.detached_parent_wake.key().second = next;
    child.parent_wake = wakes.insert(std::move(child.detached_parent_wake));
    earliest = std::min(earliest, next);
  }
  const DateTime remaining = it != wakes.end() && it->first.first == index ? it->first.second : MAX_DT;
  schedule.children = std::min(earliest, remaining);
}

/** Sample the inputs that have a value. One without must stay as it is: the
    sample would wake a node that was not due. */
void sample_inputs(TSInputView input) {
  const auto *schema = input.schema();
  if (schema == nullptr || !input.valid() || input.sample_afresh() || input.is_bindable()) { return; }
  const std::size_t children = schema->kind == TSTypeKind::TSB   ? schema->field_count()
                               : schema->kind == TSTypeKind::TSL ? schema->fixed_size()
                                                                 : 0;
  for (std::size_t index = 0; index < children; ++index) {
    sample_inputs(input.indexed_child_at(index));
  }
}

/** The nodes from ``first`` on run for the first time only now, in a later
    cycle, because a failed pass never reached them. Sample their valid inputs,
    so that they read what they would if the graph had started in this cycle. */
void sample_first_evaluation(const GraphRuntimeContext &runtime, void *memory, std::size_t first, DateTime now) {
  for (std::size_t index = first; index < runtime.layout.node_count; ++index) {
    const auto node = graph_node_view(runtime, memory, index);
    if (node.has_input()) { sample_inputs(node.input(now)); }
  }
}

/** End a pass at ``now`` that a failure stopped, in this graph and in every
    nested graph it left with work due: nodes the pass never reached lose
    their due alarms and notifications without running, keep their later
    ones, and the graph's next wake is rebuilt from what remains. In a graph's
    first pass, what was due at the nodes it never reached becomes due one step
    later instead. A paused node has not finished its evaluation, so it counts
    as not reached. */
void retire_failed_pass(const GraphRuntimeContext &runtime, GraphRuntimeBaseStorage &state, void *memory,
                        DateTime now) noexcept {
  const DateTime next_step = now + MIN_TD;
  if (state.evaluation_time == now && state.evaluation_cursor != invalid_cursor) {
    // A cursor past the last node says nothing of what this pass reached: the
    // graph was retired before in this cycle.
    if (state.first_pass_from != invalid_cursor && state.evaluation_cursor < runtime.layout.node_count) {
      state.first_pass_from =
          std::max(state.first_pass_from, state.evaluation_cursor + (state.evaluation_failed ? 1U : 0U));
    }
    state.evaluation_cursor = runtime.layout.node_count;
  }
  // A graph that this pass never came to keeps only what its start, or an
  // earlier failed pass, made due now.
  const bool first_pass = state.evaluation_time == now || state.first_pass_deferred;
  const std::size_t first_kept = first_pass ? state.first_pass_from : invalid_cursor;
  state.evaluation_failed = false;
  state.first_pass_deferred = false;
  state.next_scheduled_time = MAX_DT;
  for (std::size_t index = 0; index < runtime.layout.node_count; ++index) {
    auto &scheduled = graph_schedule(runtime, memory, index);
    auto node = graph_node_view(runtime, memory, index);
    const bool due = next_node_wake(state, scheduled, index, now) == now;
    const bool keep = due && index >= first_kept;
    if (const auto abandoned = node.type().ops_ref().pass_abandoned_impl; abandoned != nullptr && due) { abandoned(node); }
    if (node.has_scheduler()) {
      NodeScheduler scheduler{node.scheduler_state(), nullptr, index, now};
      if (keep) { scheduler.defer_due(next_step); }
      else { scheduler.advance(); }
      scheduled.scheduler = scheduler.next_scheduled_time();
    }
    if (scheduled.notification <= now) {
      scheduled.notification = keep && scheduled.notification == now ? next_step : MIN_DT;
    }
    state.first_pass_deferred = state.first_pass_deferred || keep;
    retire_due_children(state, scheduled, index, now);
    state.next_scheduled_time = std::min(state.next_scheduled_time,
        next_node_wake(state, scheduled, index, next_step));
  }
}

template <typename Storage>
void finish_failed_evaluation_impl(const void *context, void *memory) noexcept {
  const auto &runtime = graph_context(context);
  auto &state = graph_header<Storage>(runtime, memory);
  retire_failed_pass(runtime, state, memory, state.evaluation_time);
}

template <typename Storage>
ValueView graph_trait_impl(const void *context, void *memory,
                           std::string_view name) noexcept {
  auto &traits = graph_header<Storage>(graph_context(context), memory).traits;
  return traits.has_value() ? traits->view().get(name) : ValueView{};
}

GlobalStateView root_global_state_impl(const void *context, void *memory) {
  return graph_header<RootGraphRuntimeStorage>(graph_context(context), memory)
      .global_state.configuration.view();
}

GlobalStateView nested_global_state_impl(const void *context, void *memory) {
  auto parent =
      graph_header<NestedGraphRuntimeStorage>(graph_context(context), memory)
          .parent_node();
  if (!parent.valid()) {
    throw std::logic_error("Nested graph is missing its parent node");
  }
  return parent.graph().root().global_state();
}

GraphExecutorView root_graph_executor_impl(const void *context, void *memory) {
  auto executor =
      graph_header<RootGraphRuntimeStorage>(graph_context(context), memory)
          .root_executor();
  if (!executor.valid()) {
    throw std::logic_error("Root graph is missing its graph executor");
  }
  return executor;
}

GraphExecutorView nested_graph_executor_impl(const void *context,
                                             void *memory) {
  auto parent =
      graph_header<NestedGraphRuntimeStorage>(graph_context(context), memory)
          .parent_node();
  if (!parent.valid()) {
    throw std::logic_error("Nested graph is missing its parent node");
  }
  return parent.graph().executor();
}

NodeView root_parent_node_impl(const void *, void *) {
  throw std::logic_error("GraphView::as_nested requires a nested graph");
}

NodeView nested_parent_node_impl(const void *context, void *memory) {
  auto parent =
      graph_header<NestedGraphRuntimeStorage>(graph_context(context), memory)
          .parent_node();
  if (!parent.valid()) {
    throw std::logic_error("Nested graph is missing its parent node");
  }
  return parent;
}

RootGraphView root_graph_root_impl(const void *, const GraphView &graph) {
  return RootGraphView{GraphView{graph.pointer()}};
}

RootGraphView nested_graph_root_impl(const void *context,
                                     const GraphView &graph) {
  auto parent = graph_header<NestedGraphRuntimeStorage>(graph_context(context),
                                                        graph.data())
                    .parent_node();
  if (!parent.valid()) {
    throw std::logic_error("Nested graph is missing its parent node");
  }
  return parent.graph().root();
}

template <typename Storage>
void schedule_node_impl(const void *context, const GraphView &graph,
                        std::size_t node_index, DateTime when) {
  const auto &runtime = graph_context(context);
  auto &state = graph_header<Storage>(runtime, graph.data());
  if (node_index >= runtime.layout.node_count) {
    throw std::out_of_range("Graph schedule node index is out of range");
  }

  const DateTime current = state.evaluation_time;
  if (when < current) {
    throw std::runtime_error("Graph cannot schedule a node in the past");
  }

  auto &scheduled = graph_schedule(runtime, graph.data(), node_index).notification;
  // A slot at the current time is stale once the graph runs (the node has
  // already been dispatched). Before the graph has started it
  // is a live start-cycle wake that a later future request must not
  // overwrite (hgraph#2001); restart is not supported, so no earlier run
  // can have left it there.
  const bool stale = scheduled < current || (scheduled == current && state.started);
  if (stale || when < scheduled) {
    scheduled = when;
    if (when > current && when < state.next_scheduled_time) {
      state.next_scheduled_time = when;
    }
  }
}

void update_graph_next_wake(const GraphRuntimeContext &runtime, GraphRuntimeBaseStorage &state,
                            void *memory, DateTime from, DateTime previous, DateTime next) noexcept {
  if (next > previous && previous == state.next_scheduled_time) {
    state.next_scheduled_time = next_graph_wake(runtime, state, memory, from);
  } else {
    state.next_scheduled_time = std::min(state.next_scheduled_time, next);
  }
}

template <typename Storage>
void set_scheduler_wake_impl(const void *context, const GraphView &graph,
                             std::size_t node_index, DateTime when) {
  const auto &runtime = graph_context(context);
  auto &state = graph_header<Storage>(runtime, graph.data());
  if (node_index >= runtime.layout.node_count) {
    throw std::out_of_range("Graph schedule node index is out of range");
  }
  if (when != MIN_DT && when < state.evaluation_time) {
    throw std::runtime_error("Graph cannot schedule a node in the past");
  }

  auto &schedule = graph_schedule(runtime, graph.data(), node_index);
  if (schedule.scheduler == when) { return; }
  const DateTime from = state.evaluating ? state.evaluation_time + MIN_TD : state.evaluation_time;
  const DateTime old_next = next_node_wake(state, schedule, node_index, from);
  schedule.scheduler = when;
  update_graph_next_wake(runtime, state, graph.data(), from, old_next,
                         next_node_wake(state, schedule, node_index, from));
}

void observe_child_schedule(NestedGraphRuntimeStorage &state, DateTime when, DateTime parent_time) {
  if (when != MAX_DT && state.child_schedule_observer != nullptr) {
    state.child_schedule_observer(state.child_schedule_observer_context, when, when == parent_time);
  }
}

void propagate_nested_parent_schedule(NestedGraphRuntimeStorage &state, bool notify = false);

void set_parent_child_wake(NestedGraphRuntimeStorage &child, const GraphView &parent_graph,
                           std::size_t parent_index, DateTime when) {
  const DateTime previous = child.parent_wake ? (*child.parent_wake)->first.second : MAX_DT;
  if (previous == when) { return; }

  const auto &ops = parent_graph.type().ops_ref();
  const auto &runtime = graph_context(ops.context);
  auto *nested = ops.parent_kind == GraphParentKind::Nested
      ? &graph_header<NestedGraphRuntimeStorage>(runtime, parent_graph.data()) : nullptr;
  GraphRuntimeBaseStorage &state = nested != nullptr ? static_cast<GraphRuntimeBaseStorage &>(*nested)
      : graph_header<RootGraphRuntimeStorage>(runtime, parent_graph.data());
  auto &schedule = graph_schedule(runtime, parent_graph.data(), parent_index);
  const DateTime from = state.evaluating ? state.evaluation_time + MIN_TD : state.evaluation_time;
  const DateTime old_next = next_node_wake(state, schedule, parent_index, from);

  auto &wakes = state.child_wakes ? *state.child_wakes : state.child_wakes.emplace();
  if (child.parent_wake) {
    child.detached_parent_wake = wakes.extract(*child.parent_wake);
    child.parent_wake.reset();
  }
  if (when != MAX_DT) {
    if (child.detached_parent_wake.empty()) {
      child.parent_wake = wakes.emplace(std::pair{parent_index, when}, &child);
    } else {
      child.detached_parent_wake.key().second = when;
      child.parent_wake = wakes.insert(std::move(child.detached_parent_wake));
    }
  }
  schedule.children = next_child_wake(state, parent_index, MIN_DT);

  const DateTime previous_graph_wake = state.next_scheduled_time;
  update_graph_next_wake(runtime, state, parent_graph.data(), from, old_next,
                         next_node_wake(state, schedule, parent_index, from));
  if (nested != nullptr && state.started && !state.evaluating && !state.stopping &&
      state.next_scheduled_time != previous_graph_wake) {
    propagate_nested_parent_schedule(*nested, true);
  }
}

void propagate_nested_parent_schedule(NestedGraphRuntimeStorage &state, bool notify) {
  const auto next = state.started && !state.stopping ? state.next_scheduled_time : MAX_DT;
  if (next == MAX_DT && !state.parent_wake) { return; }
  const auto parent = state.parent_node();
  const auto parent_graph = parent.graph();
  const auto parent_time = parent_graph.evaluation_time();
  const auto when = std::max(next, parent_time);
  if (notify) { observe_child_schedule(state, when, parent_time); }
  set_parent_child_wake(state, parent_graph, parent.node_index(), when);
}

/** ``node_passed_in_cycle`` for node ``index`` of the nested graph ``state``. */
[[nodiscard]] bool pass_has_gone_by(NestedGraphRuntimeStorage &nested, std::size_t index, DateTime now) {
  NestedGraphRuntimeStorage *state = &nested;
  while (state->started && !state->stopping) {
    if (state->evaluation_time == now && state->evaluation_cursor != invalid_cursor) {
      // It runs, or is paused, at its cursor. A completed pass is past them all.
      return index < state->evaluation_cursor;
    }
    const auto host = state->parent_node();
    const auto graph = host.graph();
    const auto &ops = graph.type().ops_ref();
    if (ops.parent_kind != GraphParentKind::Nested) { return false; }
    index = host.node_index();
    state = &graph_header<NestedGraphRuntimeStorage>(graph_context(ops.context), graph.data());
  }
  return false;
}

// The **push** half of nested scheduling delegation (the RFC clock
// invariant, executor-ops style): any schedule recorded on a child graph
// immediately wakes the parent node no later than that time. The **pull**
// half (publishing after start or evaluation)
// covers schedules created while the parent is already driving the child,
// so the push is gated to out-of-band calls only — a notification or
// scheduler arriving while the child is idle (``started && !evaluating``).
// Multi-level nesting recurses up to the root naturally.
void nested_schedule_node_impl(const void *context, const GraphView &graph,
                               std::size_t node_index, DateTime when) {
  const auto &runtime = graph_context(context);
  auto &state = graph_header<NestedGraphRuntimeStorage>(runtime, graph.data());
  auto parent = state.parent_node();
  // Resolved once: this runs on every notification that reaches an idle
  // nested node (each child tick of a keyed map), and NodeView::graph() goes
  // through the node ops table each time. The bake-off profile of a 200-key
  // dense map put this function at about 17% of the run; it used to resolve
  // the parent graph twice (clamp, then schedule).
  const GraphView parent_graph = parent.graph();

  // An idle child retains the time of its last evaluation while its
  // parent may already be processing a later cycle. A cross-boundary
  // notification (notably a REF rebind that samples an older target)
  // must run in the parent's current cycle, never schedule either
  // graph back at the child's stale clock.
  const DateTime parent_time = parent_graph.evaluation_time();
  when = std::max(when, parent_time);

  // A child that has run at ``when`` takes no second pass in that cycle: it
  // has completed, or it is paused and resumes at its cursor. The nodes it has
  // passed are committed, so their notification is for the next cycle, as
  // feedback is (mesh.rst, "pause / resume"). So is one for a child that its
  // own host's graph has passed. Recorded for now it would replace a later
  // wake and then be discarded unserved (hgraph#2432).
  if (state.started && !state.evaluating && !state.stopping && when == parent_time) {
    if (when == state.evaluation_time && node_index >= state.evaluation_cursor) {
      // Still ahead of the pause: the resumed pass finds the node due. The
      // cached next wake holds only later times and must stay that way.
      schedule_node_impl<NestedGraphRuntimeStorage>(context, graph, node_index, when);
      return;
    }
    if (pass_has_gone_by(state, node_index, when)) { when += MIN_TD; }
  }
  schedule_node_impl<NestedGraphRuntimeStorage>(context, graph, node_index,
                                                when);

  // An idle child can receive a current-cycle schedule immediately
  // after startup. The per-node entry is authoritative, but keyed
  // parents use this cache to decide which children are due. Graph
  // startup normally rebuilds the cache after node start hooks; this
  // post-start path must maintain the same invariant explicitly.
  if (state.started && !state.evaluating && !state.stopping && when < state.next_scheduled_time) {
    state.next_scheduled_time = when;
  }

  if (!state.started || state.evaluating || state.stopping) {
    return;
  }
  observe_child_schedule(state, when, parent_time);
  set_parent_child_wake(state, parent_graph, parent.node_index(), std::max(state.next_scheduled_time, parent_time));
}

void nested_set_scheduler_wake_impl(const void *context, const GraphView &graph,
                                    std::size_t node_index, DateTime when) {
  auto &state = graph_header<NestedGraphRuntimeStorage>(graph_context(context), graph.data());
  if (!state.started || state.evaluating || state.stopping) {
    set_scheduler_wake_impl<NestedGraphRuntimeStorage>(context, graph, node_index, when);
    return;
  }
  const auto parent = state.parent_node();
  const auto parent_graph = parent.graph();
  const auto parent_time = parent_graph.evaluation_time();
  const auto previous = state.next_scheduled_time;
  set_scheduler_wake_impl<NestedGraphRuntimeStorage>(context, graph, node_index,
      when == MIN_DT ? MIN_DT : std::max(when, parent_time));
  if (state.next_scheduled_time != previous) {
    const auto next = std::max(state.next_scheduled_time, parent_time);
    observe_child_schedule(state, next, parent_time);
    set_parent_child_wake(state, parent_graph, parent.node_index(), next);
  }
}

void nested_set_child_schedule_observer_impl(const void *context, void *memory,
                                             void (*observer)(void *, DateTime, bool),
                                             void *observer_context) {
  auto &state =
      graph_header<NestedGraphRuntimeStorage>(graph_context(context), memory);
  state.child_schedule_observer = observer;
  state.child_schedule_observer_context = observer_context;
}

// TS-23: a stopped nested graph's endpoints stay readable through the stop
// cycle and their routes are withdrawn before the first root evaluation at a
// later time. Each root keeps the graphs awaiting that boundary in an
// intrusive list and one callback per root walks the engine's after and
// before queues on behalf of all of them: a cycle that retires a thousand map
// entries queues one callback, not a thousand, and a stop neither allocates
// nor subscribes anything. Disposing a retired header unlinks it, so storage
// reused by a fresh incarnation never meets a stale expiry.
void queue_retired_expiry(GraphPtr root, const EngineControlView &engine, bool before);

void expire_retired_nested_graphs(GraphPtr root_ptr) {
  const GraphView root{root_ptr};
  auto &state = graph_header<RootGraphRuntimeStorage>(graph_context(root.type().ops_ref().context), root.data());
  if (root.is_stopping() || !root.started()) {
    // Root teardown owns the remaining headers; each unlinks on disposal.
    state.retired_expiry_queue = RetiredExpiryQueue::None;
    return;
  }
  const auto engine = root.executor().engine_control();
  if (state.retired_expiry_queue == RetiredExpiryQueue::After) {
    // Bridge to the next cycle's before queue. A before queue drains new
    // before callbacks immediately, so the bridge always goes through after.
    queue_retired_expiry(root_ptr, engine, true);
    state.retired_expiry_queue = RetiredExpiryQueue::Before;
    return;
  }
  const DateTime now = engine.evaluation_clock().evaluation_time();
  for (auto *entry = state.retired_head; entry != nullptr; entry = state.retired_cursor) {
    state.retired_cursor = entry->retired_next;
    if (entry->retired_at < now) {
      unlink_retired(*entry);
      const auto &runtime = *entry->runtime_context;
      void *memory = nested_graph_memory(*entry);
      for (const auto &[index, kind] : runtime.owned_outputs) {
        auto output = edge_source_root(graph_node_view(runtime, memory, index), entry->retired_at, kind);
        // Owned-tree invalidation also releases followers of forwarding
        // endpoints whose producers survived the stopped graph.
        detail::invalidate_owned_ts_data_tree(output.data_view().borrowed_ref());
      }
    }
  }
  state.retired_cursor = nullptr;
  if (state.retired_head != nullptr) {
    // Same-time continuations keep the removal-cycle observation readable;
    // come back at the next boundary.
    queue_retired_expiry(root_ptr, engine, false);
    state.retired_expiry_queue = RetiredExpiryQueue::After;
  } else {
    state.retired_expiry_queue = RetiredExpiryQueue::None;
  }
}

void queue_retired_expiry(GraphPtr root, const EngineControlView &engine, bool before) {
  std::function<void()> callback{[root] { expire_retired_nested_graphs(root); }};
  if (before) {
    engine.add_before_evaluation_notification(std::move(callback));
  } else {
    engine.add_after_evaluation_notification(std::move(callback));
  }
}

template <typename Storage>
void start_impl(const void *context, const GraphView &graph,
                DateTime start_time) {
  const auto &runtime = graph_context(context);
  auto &state = graph_header<Storage>(runtime, graph.data());
  if (state.started) {
    return;
  }

  state.starting = true;
  auto clear_starting = make_scope_exit([&] noexcept { state.starting = false; });

  auto release_window_expiry_on_failure = UnwindCleanupGuard([&] {
    if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
      state.global_state.window_expiry.reset();
    }
  });
  if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
    state.global_state.close_ring_removal_clock();
    if (state.step_inspection.time != MIN_DT) {
      state.global_state.window_removals.retire_before(MAX_DT, true);
      state.step_inspection = {};
    }
  }
  auto graph_start_failed = UnwindCleanupGuard(
      [&] { state.lifecycle_observers->notify_start_graph_failed(graph); });
  state.lifecycle_observers->notify_before_start_graph(graph);

  state.evaluation_time = start_time;
  state.first_pass_from = 0;
  state.first_pass_deferred = false;
  // Not run yet at this time, whatever an earlier incarnation left here.
  state.evaluation_cursor = invalid_cursor;
  // Fresh ordinary-to-REF adaptations have a designation before start.
  // Sample its first input observation at activation, preserving every
  // producer timestamp and leaving already-REF sources alone.
  for (const auto &edge : runtime.initial_reference_edges) {
      if (!state.restored_reference_nodes.empty() && state.restored_reference_nodes[edge.target_node]) { continue; }
      auto source =
          output_at_path(edge_source_root(graph_node_view(runtime, graph.data(), graph_edge_source_node(edge.source_node)),
                                          start_time, graph_edge_source_kind(edge.source_node)),
                         edge.source_path);
      auto target = input_at_path(graph_node_view(runtime, graph.data(), edge.target_node).input(start_time), edge.target_path);
      target.bind_output_sampled(source, start_time);
  }
  std::size_t started_nodes = 0;
  auto rollback = UnwindCleanupGuard([&] {
    for (std::size_t index = started_nodes; index > 0; --index) {
      NodeView node_view = graph_node_view(runtime, graph.data(), index - 1);
      bool notify_after = false;
      auto after_notify = make_scope_exit<true>([&] {
        if (notify_after) {
          state.lifecycle_observers->notify_after_stop_node(node_view);
        }
      });
      auto failed_notify = UnwindCleanupGuard([&] {
        state.lifecycle_observers->notify_stop_node_failed(node_view);
      });
      state.lifecycle_observers->notify_before_stop_node(node_view);
      // HideExceptions: a buggy observer must not mask the rollback itself,
      // nor terminate() by throwing a second exception during unwind.
      notify_after = true;
      node_view.stop(state.evaluation_time);
      failed_notify.release();
    }
    state.next_scheduled_time = MAX_DT;
    state.started = false;
    if constexpr (std::is_same_v<Storage, NestedGraphRuntimeStorage>) {
      propagate_nested_parent_schedule(state);
    }
  });

  // NOTE: edge subscriptions are established at construction and torn
  // down at stop (see unbind_edges). Restart is NOT supported by
  // design: stop is a step toward erase (cleanup before disposal),
  // so no rebind pass exists here — a blanket bind_edges() would
  // reset REF-adapted bindings that construction set up.

  // Nodes are NOT scheduled by default. A node that needs an initial
  // evaluation schedules itself in its ``start`` (a source does
  // ``schedule(now())``); compute/sink nodes are driven by input
  // notifications. This mirrors 2603, where the node-kind ``start``
  // (e.g. GeneratorNodeImpl.start) does the initial scheduling rather
  // than the graph blanket-scheduling everything.
  for (std::size_t index = 0; index < runtime.layout.node_count; ++index) {
    NodeView node_view = graph_node_view(runtime, graph.data(), index);
    auto node_start_failed = UnwindCleanupGuard([&] {
      state.lifecycle_observers->notify_start_node_failed(node_view);
    });
    state.lifecycle_observers->notify_before_start_node(node_view);
    // Plain sequential (no "after" on throw): a node that fails to start
    // never really started, so no matching after-start notification fires.
    // The rollback above still stops (and notifies) whatever DID start.
    if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
      annotate_on_exception(
          [&] { node_view.start(state.evaluation_time); },
          [&] { rethrow_with_node_identity(node_view, index, "start"); });
    } else {
      node_view.start(state.evaluation_time);
    }
    // A throwing post-start hook still owns a started node. Include it in
    // rollback before invoking observers (checkpoint child restore can fail).
    ++started_nodes;
    state.lifecycle_observers->notify_after_start_node(node_view);
    node_start_failed.release();
  }

  for (const auto &edge : runtime.initial_reference_edges) {
      auto input  = graph_node_view(runtime, graph.data(), edge.target_node).input(start_time);
      bool active = input.active();
      for (const auto component : edge.target_path) {
          input  = input.indexed_child_at(component);
          active = active || input.active();
      }
      if (active && input.valid() && input.modified()) { graph.schedule_node(edge.target_node, start_time); }
  }
  // This marker is only a startup recipe; activity restoration and genuine
  // boundary publications already determine the live schedule above.
  state.restored_reference_nodes.clear();
  state.next_scheduled_time = next_graph_wake(runtime, state, graph.data(), state.evaluation_time);
  // A start hook can silently restore its owned history. Register against
  // the final state before observers see this graph as started, including
  // when a nested graph starts between root evaluations.
  state.window_subscriptions = attach_window_expiry(graph, runtime.window_expiry_paths, start_time);
  auto detach_windows_on_failure = UnwindCleanupGuard([&] { state.window_subscriptions.reset(); });
  state.started = true;
  state.lifecycle_observers->notify_after_start_graph(graph);
  if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
    if (auto source = state.global_state.window_expiry) { source->refresh(); }
  }
  rollback.release();
  detach_windows_on_failure.release();
  release_window_expiry_on_failure.release();
  graph_start_failed.release();
}

template <typename Storage>
void stop_impl(const void *context, const GraphView &graph,
               DateTime stop_time) {
  const auto &runtime = graph_context(context);
  auto &state = graph_header<Storage>(runtime, graph.data());
  if (!state.started) {
    return;
  }
  if (stop_time < state.evaluation_time) {
    throw std::invalid_argument("Graph cannot stop in the past");
  }
  state.stopping = true;
  auto clear_stopping = make_scope_exit([&] noexcept { state.stopping = false; });
  state.evaluation_time = stop_time;
  if constexpr (std::is_same_v<Storage, NestedGraphRuntimeStorage>) {
    propagate_nested_parent_schedule(state);
  }

  auto graph_stop_failed = UnwindCleanupGuard(
      [&] { state.lifecycle_observers->notify_stop_graph_failed(graph); });
  state.lifecycle_observers->notify_before_stop_graph(graph);
  state.window_subscriptions.reset();

  FirstExceptionRecorder exceptions;
  for (std::size_t index = runtime.layout.node_count; index > 0; --index) {
    exceptions.capture([&] {
      NodeView node_view = graph_node_view(runtime, graph.data(), index - 1);
      bool notify_after = false;
      auto after_notify = make_scope_exit<true>([&] {
        if (notify_after) {
          state.lifecycle_observers->notify_after_stop_node(node_view);
        }
      });
      auto failed_notify = UnwindCleanupGuard([&] {
        state.lifecycle_observers->notify_stop_node_failed(node_view);
      });
      state.lifecycle_observers->notify_before_stop_node(node_view);
      // Best-effort: every node gets a stop attempt (FirstExceptionRecorder
      // defers the throw), so "after" fires even when stop() itself throws.
      // HideExceptions guards against a buggy observer masking that throw or
      // terminate()-ing during its unwind.
      notify_after = true;
      if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
        annotate_on_exception(
            [&] { node_view.stop(state.evaluation_time); },
            [&] { rethrow_with_node_identity(node_view, index - 1, "stop"); });
      } else {
        node_view.stop(state.evaluation_time);
      }
      failed_notify.release();
    });
  }
  // Tear down the edge subscriptions and alternative-store links
  // while every node's storage is still alive (see unbind_edges /
  // release_alternative_subscriptions); dispose must find no
  // references.
  if (graph.schema() != nullptr) {
    unbind_edges(runtime, graph.data(), graph.schema()->edges);
  }
  // A nested graph can stop while its consumers still have to evaluate, and
  // they report their change against what it showed. Nothing evaluates after
  // the root stops.
  release_alternative_subscriptions(
      runtime, graph.data(),
      std::is_same_v<Storage, NestedGraphRuntimeStorage> ? state.evaluation_time : MIN_DT);
  state.started = false;
  if constexpr (std::is_same_v<Storage, NestedGraphRuntimeStorage>) {
      // TS-23 separates logical removal from lazy storage reclamation. Keep
      // endpoints readable through the stop cycle, then withdraw their routes
      // before the next root evaluation (expire_retired_nested_graphs).
      // Owned-tree traversal never follows REF values or input target links
      // into a captured parent producer.
      // One walk up the parent chain: the root's executor is the graph's.
      const auto root   = graph.root();
      const auto engine = root.executor().engine_control();
      if (engine.valid() && !root.is_stopping() && state.retired_root == nullptr) {
          auto &root_state = graph_header<RootGraphRuntimeStorage>(graph_context(root.type().ops_ref().context), root.data());
          state.retired_at      = stop_time;
          state.retired_prev    = root_state.retired_tail;
          state.retired_next    = nullptr;
          (root_state.retired_tail != nullptr ? root_state.retired_tail->retired_next : root_state.retired_head) = &state;
          root_state.retired_tail = &state;
          state.retired_root      = &root_state;
          if (root_state.retired_expiry_queue == RetiredExpiryQueue::None) {
              queue_retired_expiry(root.pointer(), engine, false);
              root_state.retired_expiry_queue = RetiredExpiryQueue::After;
          }
      }
  }
  if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
    state.global_state.window_expiry.reset();
  }
  if (exceptions.has_exception()) {
    state.lifecycle_observers->notify_stop_graph_failed(graph);
  }
  // Fires even when one or more nodes failed to stop: the graph as a whole
  // completed its (best-effort) stop attempt before the deferred throw below.
  state.lifecycle_observers->notify_after_stop_graph(graph);
  graph_stop_failed.release();
  exceptions.rethrow_if_any();
}

template <typename Storage>
DateTime node_scheduled_time_impl(const void *context, const void *memory,
                                  std::size_t index) noexcept {
  const auto &runtime = graph_context(context);
  if (index >= runtime.layout.node_count) {
    return MIN_DT;
  }
  const auto &schedule = graph_schedule(runtime, const_cast<void *>(memory), index);
  const auto &state = graph_header<Storage>(runtime, memory);
  const auto next = next_node_wake(state, schedule, index, state.evaluation_time);
  return next == MAX_DT ? MIN_DT : next;
}

template <typename Storage>
LifecycleObserverList *lifecycle_observers_impl(const void *context,
                                                const void *memory) noexcept {
  const auto &runtime = graph_context(context);
  return graph_header<Storage>(runtime, memory).lifecycle_observers;
}

template <typename Storage>
void clear_restored_schedule_impl(const void *context, const GraphView &graph, std::size_t index) {
  const auto &runtime = graph_context(context);
  if (index >= runtime.layout.node_count) { throw std::out_of_range("Restored node index out of range"); }
  auto &state = graph_header<Storage>(runtime, graph.data());
  if (graph.evaluating()) { throw std::logic_error("Cannot restore a schedule during evaluation"); }
  if (!runtime.initial_reference_edges.empty()) {
    if (state.restored_reference_nodes.empty()) { state.restored_reference_nodes.resize(runtime.layout.node_count, false); }
    state.restored_reference_nodes[index] = true;
  }
  auto &schedule = graph_schedule(runtime, graph.data(), index);
  schedule.notification = MIN_DT;
  schedule.scheduler = MIN_DT;
  state.first_pass_from = invalid_cursor;
  state.first_pass_deferred = false;
  // Recovery clears one node at a time from its post-start hook. start_impl
  // takes the minimum over every schedule once the last node has started, so
  // recomputing it here as well made restoring V nodes cost V * V.
  if (!state.started) { return; }
  state.next_scheduled_time = next_graph_wake(runtime, state, graph.data(), state.evaluation_time);
}

template <typename Storage>
spdlog::logger *logger_impl(const void *context, const void *memory) noexcept {
  const auto &runtime = graph_context(context);
  return graph_header<Storage>(runtime, memory).logger;
}

template <typename Storage>
const LoggerOps *logger_ops_impl(const void *context,
                                 const void *memory) noexcept {
  const auto &runtime = graph_context(context);
  return graph_header<Storage>(runtime, memory).logger_ops;
}

template <typename Storage>
const TypeRealizationSnapshot *
type_realization_impl(const void *context, const void *memory) noexcept {
  return graph_header<Storage>(graph_context(context), memory).type_realization;
}

template <typename Storage>
bool evaluate_nodes(const void *context, const GraphView &graph,
                   DateTime evaluation_time) {
  const auto &runtime = graph_context(context);
  auto &state = graph_header<Storage>(runtime, graph.data());
  if (!state.started) {
    throw std::logic_error("Graph must be started before evaluation");
  }

  // The node loop drives state.evaluation_cursor (the node_id) directly so a
  // pause can resume mid-cycle. When a node returns false it has requested a
  // pause: the cursor is already sitting on that node, we return false, and the
  // next evaluate at the same time continues from there WITHOUT redoing the
  // per-cycle setup (next_scheduled accumulation / push-source pass). A
  // completed cycle leaves the cursor past the last node, so it is on a node
  // only after a pause or a failure, and a failed pass is not resumed.
  const bool resuming = state.evaluation_cursor < runtime.layout.node_count && !state.evaluation_failed;

  state.evaluation_time = evaluation_time;
  state.evaluation_failed = false;
  state.evaluating = true;
  auto reset = make_scope_exit([&] noexcept { state.evaluating = false; });

  // Fires once this cycle either genuinely completes or an exception escapes
  // the node loop below — never on a pause (return false mid-cycle, suppressed
  // via `paused`). HideExceptions: a buggy observer must not mask the real
  // evaluation failure or terminate() by throwing during its unwind.
  bool paused = false;
  auto after_eval_notify = make_scope_exit<true>([&] {
    if (!paused) {
      state.lifecycle_observers->notify_after_graph_evaluation(graph);
    }
  });

  std::size_t first_normal_node = 0;
  if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
    first_normal_node = graph.schema()->push_source_nodes_end;
  }

  if (!resuming) {
    state.evaluation_cursor = invalid_cursor; // no node reached yet
    state.lifecycle_observers->notify_before_graph_evaluation(graph);
    if (std::exchange(state.first_pass_deferred, false)) {
      sample_first_evaluation(runtime, graph.data(), state.first_pass_from, evaluation_time);
    }
    state.next_scheduled_time = MAX_DT;

    if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
      if (first_normal_node > 0) {
        PushQueueEngineView push_queue =
            graph.root().executor().push_queue_engine();
        const bool push_update_pending = push_queue.reset_push_update_pending();
        bool push_phase_evaluated = push_update_pending;
        for (std::size_t index = 0; index < first_normal_node; ++index) {
          auto &scheduled = graph_schedule(runtime, graph.data(), index);
          const bool scheduled_now = next_node_wake(state, scheduled, index, evaluation_time) == evaluation_time;
          if (push_update_pending || scheduled_now) {
            push_phase_evaluated = true;
            if (scheduled.notification == evaluation_time) { scheduled.notification = MIN_DT; }
            state.evaluation_cursor = index;
            NodeView node_view = graph_node_view(runtime, graph.data(), index);
            state.lifecycle_observers->notify_before_node_evaluation(node_view);
            auto node_after_notify = make_scope_exit<true>([&] {
              state.lifecycle_observers->notify_after_node_evaluation(
                  node_view);
            });
            annotate_on_exception([&] { node_view.evaluate(evaluation_time); },
                                  [&] {
                                    state.evaluation_cursor = index;
                                    state.evaluation_failed = true;
                                    rethrow_with_node_identity(node_view, index,
                                                               "evaluate");
                                  });
          }
          state.next_scheduled_time = std::min(state.next_scheduled_time,
              next_node_wake(state, scheduled, index, evaluation_time + MIN_TD));
        }
        if (push_phase_evaluated) {
          state.lifecycle_observers->notify_after_graph_push_nodes_evaluation(
              graph);
        }
      }
      // This root-owned pull source occupies the first normal rank. Its due
      // nested consumers can still schedule their owning hosts in this cycle.
      if (auto source = state.global_state.window_expiry) { source->evaluate(evaluation_time); }
    }
    state.evaluation_cursor = first_normal_node;
  }

  for (; state.evaluation_cursor < runtime.layout.node_count;
       ++state.evaluation_cursor) {
    auto &scheduled =
        graph_schedule(runtime, graph.data(), state.evaluation_cursor);
    if (next_node_wake(state, scheduled, state.evaluation_cursor, evaluation_time) == evaluation_time) {
      bool completed = true;
      NodeView node_view =
          graph_node_view(runtime, graph.data(), state.evaluation_cursor);
      state.lifecycle_observers->notify_before_node_evaluation(node_view);
      // Best-effort: the node did run once, so a matching "after" fires
      // regardless of a pause or a thrown exception (unlike the graph-level
      // notification above, which is about the whole CYCLE completing).
      auto node_after_notify = make_scope_exit<true>([&] {
        state.lifecycle_observers->notify_after_node_evaluation(node_view);
      });
      if constexpr (std::is_same_v<Storage, RootGraphRuntimeStorage>) {
        completed = annotate_on_exception(
            [&] { return node_view.evaluate(state.evaluation_time); },
            [&] {
              state.evaluation_failed = true;
              rethrow_with_node_identity(node_view, state.evaluation_cursor,
                                         "evaluate");
            });
      } else {
        completed = annotate_on_exception(
            [&] { return node_view.evaluate(state.evaluation_time); },
            [&] { state.evaluation_failed = true; });
      }
      if (!completed) {
        // Pause requested: hold the cursor on this node and propagate upward
        // (the enclosing mesh node resolves the dependency and resumes us).
        paused = true;
        return false;
      }
      consume_node_wake(state, scheduled, state.evaluation_cursor);
    }
    state.next_scheduled_time = std::min(state.next_scheduled_time,
        next_node_wake(state, scheduled, state.evaluation_cursor, evaluation_time + MIN_TD));
  }

  // Completed: the loop left the cursor past the last node.
  state.first_pass_from = invalid_cursor;

  return true;
}

bool evaluate_nested_impl(const void *context, const GraphView &graph, DateTime evaluation_time) {
  const bool completed = evaluate_nodes<NestedGraphRuntimeStorage>(context, graph, evaluation_time);
  if (completed) {
    propagate_nested_parent_schedule(
        graph_header<NestedGraphRuntimeStorage>(graph_context(context), graph.data()));
  }
  return completed;
}

bool evaluate_root_impl(const void *context, const GraphView &root, DateTime now) {
  RootEvaluationStep step{root, now};
  step.retire_previous();
  const bool completed = evaluate_nodes<RootGraphRuntimeStorage>(context, root, now);
  if (completed) { finish_root_window_expiry(root, now); }
  step.finish(completed);
  return completed;
}

void release_completed_root_step(const void *context, const GraphView &root) {
  auto &state = graph_header<RootGraphRuntimeStorage>(graph_context(context), root.data());
  auto &step = state.step_inspection;
  if (step.status == StepInspection::Released || step.status == StepInspection::Releasing) { return; }
  if (step.status != StepInspection::Completed || state.starting || state.stopping) {
    throw std::logic_error("release_completed_step requires a completed root evaluation");
  }
  if (state.started && root.next_scheduled_time() <= step.time) {
    throw std::logic_error("release_completed_step cannot close a time with pending work");
  }
  step.status = StepInspection::Releasing;
  state.global_state.window_removals.retire_before(step.time, true);
  step.status = StepInspection::Released;
}

struct GraphRuntimeRegistry {
  struct Entry {
    GraphTypeMetaData schema{};
    std::vector<DebugGraphPorts> debug_ports;
    std::vector<DebugGraphEdge> debug_edges;
    GraphRuntimeContext root_context{};
    GraphRuntimeContext nested_context{};
    GraphOps root_ops{};
    GraphOps nested_ops{};
    GraphTypeRef root_type{};
    GraphTypeRef nested_type{};
  };

  struct Types {
    GraphTypeRef root{};
    GraphTypeRef nested{};
  };

  [[nodiscard]] static std::size_t combine_hash(std::size_t seed,
                                                std::size_t value) noexcept {
    return seed ^ (value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U));
  }

  [[nodiscard]] static std::size_t hash_builder(const GraphBuilder &builder) {
    std::size_t result = std::hash<std::string_view>{}(builder.label());
    result = combine_hash(
        result, builder.type_realization()->pooled_compound_storage_enabled());
    for (const NodeBuilder &node : builder.nodes()) {
      result = combine_hash(result, std::hash<NodeTypeRef>{}(node.type()));
    }
    for (std::size_t ordinal = 0; ordinal < builder.edges().size(); ++ordinal) {
      const auto &edge = builder.edges()[ordinal];
      const auto *source_view = builder.edge_source_views().empty() ? nullptr : builder.edge_source_views()[ordinal];
      result = combine_hash(result, edge.source_node);
      for (const std::size_t component : edge.source_path) {
        result = combine_hash(result, component);
      }
      result = combine_hash(result, std::hash<const TSValueTypeMetaData *>{}(source_view));
      result = combine_hash(result, edge.target_node);
      for (const std::size_t component : edge.target_path) {
        result = combine_hash(result, component);
      }
    }
    return result;
  }

  [[nodiscard]] static bool edges_equivalent(const GraphEdge &lhs,
                                             const GraphEdge &rhs) noexcept {
    return lhs.source_node == rhs.source_node &&
           lhs.source_path == rhs.source_path &&
           lhs.target_node == rhs.target_node &&
           lhs.target_path == rhs.target_path;
  }

  [[nodiscard]] static bool entry_equivalent(const Entry &entry,
                                             const GraphBuilder &builder) {
    if (entry.schema.name() != builder.label() ||
        entry.schema.nodes.size() != builder.nodes().size() ||
        entry.schema.edges.size() != builder.edges().size() ||
        entry.schema.edge_source_views != builder.edge_source_views() ||
        entry.schema.push_source_nodes_end !=
            compute_push_source_nodes_end(builder)) {
      return false;
    }
    for (std::size_t index = 0; index < builder.nodes().size(); ++index) {
      if (entry.root_context.node_locations[index].type !=
          builder.nodes()[index].type()) {
        return false;
      }
    }
    for (std::size_t index = 0; index < builder.edges().size(); ++index) {
      if (!edges_equivalent(entry.schema.edges[index],
                            builder.edges()[index])) {
        return false;
      }
    }
    return true;
  }

  GraphTypeMetaData make_meta(const GraphBuilder &builder) {
    GraphTypeMetaData meta;
    names.push_back(
        std::make_unique<std::string>(std::string{builder.label()}));
    if (!names.back()->empty()) {
      meta.display_name = names.back()->c_str();
    }
    meta.header = SchemaHeader{TypeFamily::Graph, TYPE_KIND_NONE,
                               meta.display_name != nullptr &&
                                       meta.display_name[0] != '\0'
                                   ? meta.display_name
                                   : "graph"};

    meta.nodes.reserve(builder.nodes().size());
    for (std::size_t index = 0; index < builder.nodes().size(); ++index) {
      meta.nodes.push_back(
          GraphNodeEntry{builder.nodes()[index].type().schema(), index});
    }
    meta.edges = builder.edges();
    meta.edge_source_views = builder.edge_source_views();
    meta.push_source_nodes_end = compute_push_source_nodes_end(builder);

    return meta;
  }

  Types make_types(const GraphBuilder &builder) {
    const std::size_t key = hash_builder(builder);
    if (const auto found = canonical_entries.find(key);
        found != canonical_entries.end()) {
      for (const Entry *candidate : found->second) {
        if (entry_equivalent(*candidate, builder)) {
          return Types{candidate->root_type, candidate->nested_type};
        }
      }
    }

    entries.push_back({});
    auto &entry = entries.back();
    entry.schema = make_meta(builder);
    // All backing storage lives in this immutable registry entry. Root and
    // nested instances share wiring but have distinct graph allocation layouts.
    entry.debug_edges.reserve(entry.schema.edges.size());
    for (const auto &edge : entry.schema.edges) {
      entry.debug_edges.push_back({graph_edge_source_node(edge.source_node), graph_edge_source_kind(edge.source_node),
                                   edge.source_path.data(), edge.source_path.size(), edge.target_node,
                                   edge.target_path.data(), edge.target_path.size()});
    }
    entry.debug_ports.reserve(builder.node_count());
    for (const auto &node : builder.nodes()) {
      const auto owner = [&](const char *name, DebugTSStorageOffsets fields) -> DebugTSStorageOffsets {
        const auto *component = node.type().plan()->find_component(name);
        if (!component) { return {}; }
        return {component->offset + fields.type_offset, component->offset + fields.data_offset};
      };
      const auto output = TSOutput::debug_storage_offsets();
      entry.debug_ports.push_back({owner("input", TSInput::debug_storage_offsets()), owner("output", output),
                                   owner("error_output", output), owner("recordable_state", output)});
    }
    entry.schema.debug_wiring = {.version = 1,
                                 .nodes = entry.debug_ports.data(),
                                 .node_count = entry.debug_ports.size(),
                                 .edges = entry.debug_edges.data(),
                                 .edge_count = entry.debug_edges.size()};

    const auto &root_plan =
        graph_storage_plan_for<RootGraphRuntimeStorage>(builder.nodes());
    entry.root_context = graph_runtime_context_for(root_plan, builder.nodes(), builder.edges(), builder.edge_source_views());
    entry.root_ops = make_root_ops(&entry.root_context);
    entry.root_type = intern_graph_type(entry.schema, root_plan, entry.root_ops,
                                        "hgraph.graph.root");

    if (entry.schema.push_source_nodes_end == 0) {
      const auto &nested_plan =
          graph_storage_plan_for<NestedGraphRuntimeStorage>(builder.nodes());
      entry.nested_context = graph_runtime_context_for(nested_plan, builder.nodes(), builder.edges(), builder.edge_source_views());
      entry.nested_ops = make_nested_ops(&entry.nested_context);
      entry.nested_type = intern_graph_type(
          entry.schema, nested_plan, entry.nested_ops, "hgraph.graph.nested");
    }
    canonical_entries[key].push_back(&entry);
    return Types{entry.root_type, entry.nested_type};
  }

  static GraphOps make_root_ops(const GraphRuntimeContext *context) {
    return GraphOps{
        .context = context,
        .parent_kind = GraphParentKind::Root,
        .attach_nodes_impl = &attach_nodes_impl<RootGraphRuntimeStorage>,
        .start_impl = &start_impl<RootGraphRuntimeStorage>,
        .stop_impl = &stop_impl<RootGraphRuntimeStorage>,
        .evaluate_impl = &evaluate_root_impl,
        .schedule_node_impl = &schedule_node_impl<RootGraphRuntimeStorage>,
        .started_impl = &started_impl<RootGraphRuntimeStorage>,
        .starting_impl = &starting_impl<RootGraphRuntimeStorage>,
        .stopping_impl = &stopping_impl<RootGraphRuntimeStorage>,
        .evaluating_impl = &evaluating_impl<RootGraphRuntimeStorage>,
        .evaluation_time_impl = &evaluation_time_impl<RootGraphRuntimeStorage>,
        .next_scheduled_time_impl =
            &next_scheduled_time_impl<RootGraphRuntimeStorage>,
        .node_count_impl = &node_count_impl<RootGraphRuntimeStorage>,
        .node_at_impl = &node_at_impl<RootGraphRuntimeStorage>,
        .finish_failed_evaluation_impl = &finish_failed_evaluation_impl<RootGraphRuntimeStorage>,
        .failed_node_impl = &failed_node_impl<RootGraphRuntimeStorage>,
        .node_scheduled_time_impl =
            &node_scheduled_time_impl<RootGraphRuntimeStorage>,
        .clear_restored_schedule_impl = &clear_restored_schedule_impl<RootGraphRuntimeStorage>,
        .global_state_impl = &root_global_state_impl,
        .trait_impl = &graph_trait_impl<RootGraphRuntimeStorage>,
        .root_impl = &root_graph_root_impl,
        .graph_executor_impl = &root_graph_executor_impl,
        .parent_node_impl = &root_parent_node_impl,
        .lifecycle_observers_impl =
            &lifecycle_observers_impl<RootGraphRuntimeStorage>,
        .type_realization_impl =
            &type_realization_impl<RootGraphRuntimeStorage>,
        .logger_impl = &logger_impl<RootGraphRuntimeStorage>,
        .logger_ops_impl = &logger_ops_impl<RootGraphRuntimeStorage>,
        .release_completed_step_impl = &release_completed_root_step,
    };
  }

  static GraphOps make_nested_ops(const GraphRuntimeContext *context) {
    return GraphOps{
        .context = context,
        .parent_kind = GraphParentKind::Nested,
        .attach_nodes_impl = &attach_nodes_impl<NestedGraphRuntimeStorage>,
        .start_impl = &start_impl<NestedGraphRuntimeStorage>,
        .stop_impl = &stop_impl<NestedGraphRuntimeStorage>,
        .evaluate_impl = &evaluate_nested_impl,
        .schedule_node_impl = &nested_schedule_node_impl,
        .started_impl = &started_impl<NestedGraphRuntimeStorage>,
        .starting_impl = &starting_impl<NestedGraphRuntimeStorage>,
        .stopping_impl = &stopping_impl<NestedGraphRuntimeStorage>,
        .evaluating_impl = &evaluating_impl<NestedGraphRuntimeStorage>,
        .evaluation_time_impl =
            &evaluation_time_impl<NestedGraphRuntimeStorage>,
        .next_scheduled_time_impl =
            &next_scheduled_time_impl<NestedGraphRuntimeStorage>,
        .node_count_impl = &node_count_impl<NestedGraphRuntimeStorage>,
        .node_at_impl = &node_at_impl<NestedGraphRuntimeStorage>,
        .finish_failed_evaluation_impl = &finish_failed_evaluation_impl<NestedGraphRuntimeStorage>,
        .failed_node_impl = &failed_node_impl<NestedGraphRuntimeStorage>,
        .node_scheduled_time_impl =
            &node_scheduled_time_impl<NestedGraphRuntimeStorage>,
        .clear_restored_schedule_impl = &clear_restored_schedule_impl<NestedGraphRuntimeStorage>,
        .global_state_impl = &nested_global_state_impl,
        .trait_impl = &graph_trait_impl<NestedGraphRuntimeStorage>,
        .root_impl = &nested_graph_root_impl,
        .graph_executor_impl = &nested_graph_executor_impl,
        .parent_node_impl = &nested_parent_node_impl,
        .set_child_schedule_observer_impl =
            &nested_set_child_schedule_observer_impl,
        .lifecycle_observers_impl =
            &lifecycle_observers_impl<NestedGraphRuntimeStorage>,
        .type_realization_impl =
            &type_realization_impl<NestedGraphRuntimeStorage>,
        .logger_impl = &logger_impl<NestedGraphRuntimeStorage>,
        .logger_ops_impl = &logger_ops_impl<NestedGraphRuntimeStorage>,
    };
  }

  std::deque<Entry> entries{};
  std::vector<std::unique_ptr<std::string>> names{};
  std::unordered_map<std::size_t, std::vector<const Entry *>>
      canonical_entries{};

  void clear() noexcept {
    canonical_entries.clear();
    entries.clear();
    names.clear();
  }
};

GraphRuntimeRegistry &graph_runtime_registry() {
  static GraphRuntimeRegistry registry;
  return registry;
}

} // namespace

RootEvaluationStep::RootEvaluationStep(const GraphView &root, DateTime now)
    : inspection_(graph_header<RootGraphRuntimeStorage>(
          graph_context(root.type().ops_ref().context), root.data()).step_inspection), root_(root), time_(now) {
  if (!root.started() || root.is_stopping()) {
    throw std::logic_error("Graph must be started before evaluation");
  }
  if (inspection_.status == StepInspection::Evaluating || inspection_.status == StepInspection::Releasing) {
    throw std::logic_error("Root evaluation is already in progress");
  }
  if ((inspection_.status == StepInspection::Released && now == inspection_.time) || now < inspection_.time) {
    throw std::invalid_argument("Cannot evaluate a released or earlier root time");
  }
  if (inspection_.status == StepInspection::Paused && now != inspection_.time) {
    throw std::logic_error("A paused root must resume at the same evaluation time");
  }
  inspection_.status = StepInspection::Evaluating;
}

void RootEvaluationStep::retire_previous() const {
  if (time_ != inspection_.time) {
    inspection_.time = time_;
    auto &state = graph_header<RootGraphRuntimeStorage>(graph_context(root_.type().ops_ref().context), root_.data());
    state.global_state.window_removals.retire_before(time_, false);
  }
}

bool evaluate_root_nodes(const GraphView &root, DateTime now) {
  TypeRealizationScope scope{root.type_realization()};
  return evaluate_nodes<RootGraphRuntimeStorage>(root.type().ops_ref().context, root, now);
}

void finish_root_window_expiry(const GraphView &root, DateTime now) {
  auto &state = graph_header<RootGraphRuntimeStorage>(graph_context(root.type().ops_ref().context), root.data());
  if (auto source = state.global_state.window_expiry) { source->finish_cycle(now); }
}

namespace {
RootGraphRuntimeStorage *removal_owner(const TSParentLink &parent) {
  auto link = parent;
  while (link.has_ts_data_parent()) { link = link.parent_link(); }
  auto graph = link.parent_graph();
  if (!graph.valid()) { return nullptr; }
  const auto &ops = graph.type().ops_ref();
  if (ops.release_completed_step_impl != &release_completed_root_step) {
    if (!ops.root_impl) { return nullptr; }
    graph = graph.root();
    if (!graph.valid() || graph.type().ops_ref().release_completed_step_impl != &release_completed_root_step) {
      return nullptr;
    }
  }
  return &graph_header<RootGraphRuntimeStorage>(graph_context(graph.type().ops_ref().context), graph.data());
}

} // namespace

void observe_window_removal(const TSParentLink &parent, std::shared_ptr<const WindowRemovalClock> &clock) {
  auto *state = removal_owner(parent);
  if (!state) { clock.reset(); return; }
  auto &run = state->global_state.ring_removal_clock;
  if (!run) { run = std::make_shared<WindowRemovalClock>(&state->step_inspection); }
  if (clock.get() != run.get()) { clock = run; }
}

bool window_removals_closed(const TSParentLink &parent, DateTime time) {
  const auto *state = removal_owner(parent);
  return state && WindowRemovalClock{&state->step_inspection}.closed(time);
}

WindowRemovalRegistration *track_window_removals(const TSParentLink &parent, DateTime time,
                                                void *window, SetWindowRemovalRegistration set_registration) {
  auto *state = removal_owner(parent);
  if (!state) { return nullptr; }
  if (WindowRemovalClock{&state->step_inspection}.closed(time)) {
    set_registration(window, nullptr);
    return nullptr;
  }
  return state->global_state.window_removals.add(window, time, set_registration);
}

void cancel_window_removals(WindowRemovalRegistration *registration) noexcept {
  registration->queue->cancel(*registration);
}

void relocate_window_removals(WindowRemovalRegistration *registration, void *window) noexcept {
  registration->window = window;
}

std::weak_ptr<WindowExpiryService> root_window_expiry_service(const GraphView &graph) {
  const auto root = graph.root();
  auto &state = graph_header<RootGraphRuntimeStorage>(graph_context(root.type().ops_ref().context), root.data());
  if (state.stopping) { throw std::logic_error("Cannot attach a duration window to a stopping root"); }
  auto &source = state.global_state.window_expiry;
  if (!source) { source = std::make_shared<WindowExpiryService>(); }
  return source;
}

namespace {
void validate_graph_record(const TypeRecord &record) {
  if (!record.valid() || record.schema->family != TypeFamily::Graph ||
      record.role != TypeRole::Runtime ||
      record.schema->kind != TYPE_KIND_NONE) {
    throw std::invalid_argument(
        "GraphTypeRef requires a Graph/Runtime TypeRecord");
  }
  if (record.ops_abi_version != GRAPH_OPS_ABI_VERSION ||
      record.ops == nullptr) {
    throw std::invalid_argument("GraphTypeRef requires graph ops ABI version " +
                                std::to_string(GRAPH_OPS_ABI_VERSION));
  }
  if (record.capabilities != graph_type_capabilities(*record.plan)) {
    throw std::invalid_argument(
        "GraphTypeRef capabilities do not match its storage plan");
  }
}
} // namespace

TypeCapabilities graph_type_capabilities(const MemoryUtils::StoragePlan &plan) {
  TypeCapabilities result =
      TypeCapabilities::Viewable | TypeCapabilities::Mutable;
  if (plan.can_default_construct())
    result |= TypeCapabilities::Constructible;
  if (plan.trivially_destructible || plan.lifecycle.can_destroy())
    result |= TypeCapabilities::Destructible;
  if (plan.can_copy_construct())
    result |= TypeCapabilities::Copyable;
  if (plan.can_move_construct())
    result |= TypeCapabilities::Movable;
  return result;
}

GraphTypeRef intern_graph_type(const GraphTypeMetaData &schema,
                               const MemoryUtils::StoragePlan &plan,
                               const GraphOps &ops,
                               std::string_view implementation_label) {
  if (!schema.header.valid() || schema.header.family != TypeFamily::Graph ||
      schema.header.kind != TYPE_KIND_NONE) {
    throw std::invalid_argument(
        "intern_graph_type requires a valid graph schema header");
  }
  const auto &runtime = graph_context(ops.context);
  std::vector<DebugField> debug_fields;
  debug_fields.reserve(runtime.node_locations.size());
  for (const GraphNodeRuntimeLocation &node : runtime.node_locations) {
    debug_fields.push_back(DebugField{
        .offset = node.offset,
        .type = node.type.record(),
    });
  }
  const auto &debug = intern_structured_debug_descriptor(
      schema.header, plan, DebugLayoutKind::Graph,
      debug_fields.empty() ? nullptr : debug_fields.data(),
      debug_fields.size());
  const TypeRecordDefinition definition{
      .key = TypeRecordKey{.schema = &schema.header,
                           .role = TypeRole::Runtime,
                           .plan = &plan,
                           .ops = &ops,
                           .debug = &debug,
                           .implementation_label = implementation_label},
      .ops_abi_version = GRAPH_OPS_ABI_VERSION,
      .capabilities = graph_type_capabilities(plan),
  };
  return GraphTypeRef{&TypeRecordRegistry::instance().intern(definition)};
}

GraphTypeRef GraphTypeRef::checked(AnyPtr pointer) {
  if (pointer.is_unbound())
    return {};
  if (!pointer.well_formed() || pointer.record() == nullptr)
    throw std::invalid_argument("GraphTypeRef requires a well-formed pointer");
  validate_graph_record(*pointer.record());
  return GraphTypeRef{pointer.record()};
}

bool GraphTypeRef::valid() const noexcept {
  if (record_ == nullptr)
    return false;
  return fallback_on_exception(false, [&] {
    validate_graph_record(*record_);
    return true;
  });
}

const GraphTypeMetaData *GraphTypeRef::schema() const noexcept {
  return record_ != nullptr
             ? reinterpret_cast<const GraphTypeMetaData *>(record_->schema)
             : nullptr;
}

const MemoryUtils::StoragePlan &GraphTypeRef::checked_plan() const {
  if (plan() == nullptr)
    throw std::logic_error("GraphTypeRef is unbound");
  return *plan();
}

GraphPtr GraphTypeRef::typed_null() const noexcept {
  return GraphPtr{AnyPtr{record_, nullptr, AccessMode::ReadOnly},
                  GraphPtr::UncheckedTag{}};
}

GraphPtr GraphTypeRef::read_only(const void *data) const noexcept {
  return GraphPtr{AnyPtr{record_, data, AccessMode::ReadOnly},
                  GraphPtr::UncheckedTag{}};
}

GraphPtr GraphTypeRef::writable(void *data) const noexcept {
  return GraphPtr{AnyPtr{record_, data, AccessMode::Writable},
                  GraphPtr::UncheckedTag{}};
}

std::string_view GraphTypeMetaData::name() const noexcept {
  return display_name != nullptr ? std::string_view{display_name}
                                 : std::string_view{};
}

GraphView::GraphView() noexcept = default;

GraphView::GraphView(GraphPtr pointer) noexcept : pointer_(pointer) {}

GraphView::GraphView(GraphTypeRef type, void *memory) noexcept
    : pointer_(type && memory != nullptr ? type.writable(memory) : GraphPtr{}) {
}

bool GraphView::valid() const noexcept { return pointer_.valid(); }
GraphTypeRef GraphView::type() const noexcept {
  return GraphTypeRef{pointer_.record()};
}
GraphPtr GraphView::pointer() const noexcept { return pointer_; }
const GraphTypeMetaData *GraphView::schema() const noexcept {
  return type().schema();
}
void *GraphView::data() const noexcept {
  return const_cast<void *>(pointer_.data());
}

bool GraphView::started() const noexcept {
  return valid() && ops().started_impl(ops().context, data());
}
bool GraphView::is_starting() const noexcept {
  return valid() && ops().starting_impl(ops().context, data());
}
bool GraphView::is_stopping() const noexcept {
  return valid() && ops().stopping_impl(ops().context, data());
}
bool GraphView::evaluating() const noexcept {
  return valid() && ops().evaluating_impl(ops().context, data());
}
DateTime GraphView::evaluation_time() const noexcept {
  return valid() ? ops().evaluation_time_impl(ops().context, data()) : MIN_DT;
}
DateTime GraphView::next_scheduled_time() const noexcept {
  return valid() ? ops().next_scheduled_time_impl(ops().context, data())
                 : MAX_DT;
}
std::size_t GraphView::node_count() const noexcept {
  return valid() ? ops().node_count_impl(ops().context, data()) : 0;
}

NodeView GraphView::node_at(std::size_t index) const {
  return ops().node_at_impl(ops().context, data(), index);
}

void GraphView::finish_failed_evaluation() const noexcept {
  if (valid() && ops().finish_failed_evaluation_impl) {
    ops().finish_failed_evaluation_impl(ops().context, data());
  }
}

NodeView GraphView::failed_node() const noexcept {
  if (!valid() || ops().failed_node_impl == nullptr) {
    return NodeView{};
  }
  return ops().failed_node_impl(ops().context, data());
}

DateTime GraphView::node_scheduled_time(std::size_t node_index) const noexcept {
  if (!valid() || ops().node_scheduled_time_impl == nullptr) {
    return MIN_DT;
  }
  return ops().node_scheduled_time_impl(ops().context, data(), node_index);
}

void GraphView::clear_restored_schedule(std::size_t node_index) const {
  ops().clear_restored_schedule_impl(ops().context, *this, node_index);
}

std::string GraphView::dump() const {
  if (!valid()) {
    return "<invalid graph>";
  }

  std::string out = "graph";
  const auto *meta = schema();
  if (meta != nullptr && meta->display_name != nullptr &&
      *meta->display_name != '\0') {
    out += " '";
    out += meta->display_name;
    out += '\'';
  }
  const std::size_t count = node_count();
  out += started() ? " [started" : " [stopped";
  out += " nodes=" + std::to_string(count);
  out += " evaluation_time=" + schedule_to_string(evaluation_time());
  out += " next_scheduled=" + schedule_to_string(next_scheduled_time());
  out += "]\n";

  for (std::size_t index = 0; index < count; ++index) {
    out += "  " + node_identity(node_at(index), index);
    out += " scheduled=" + schedule_to_string(node_scheduled_time(index));
    out += '\n';
  }
  return out;
}

GlobalStateView GraphView::global_state() const {
  return ops().global_state_impl(ops().context, data());
}

ValueView GraphView::trait_or(std::string_view name) const noexcept {
  // This graph's OWN entry only (Python get_trait_or) — no bubbling.
  if (!valid() || ops().trait_impl == nullptr) {
    return ValueView{};
  }
  return ops().trait_impl(ops().context, data(), name);
}

ValueView GraphView::trait(std::string_view name) const noexcept {
  // Chained lookup (Python get_trait): own entry first, then BUBBLE UP
  // the nested parent chain (each hop is one graph; terminates at root).
  const GraphView *graph = this;
  GraphView parent_holder;
  while (graph != nullptr && graph->valid()) {
    if (graph->ops().trait_impl != nullptr) {
      if (ValueView entry = graph->ops().trait_impl(graph->ops().context,
                                                    graph->data(), name);
          entry.valid()) {
        return entry;
      }
    }
    if (!graph->is_nested()) {
      break;
    }
    GraphValue *parent = graph->as_nested().parent_node().graph_value();
    if (parent == nullptr) {
      break;
    }
    parent_holder = parent->view();
    graph = &parent_holder;
  }
  return ValueView{};
}

GraphParentKind GraphView::parent_kind() const { return ops().parent_kind; }

bool GraphView::is_root() const {
  return parent_kind() == GraphParentKind::Root;
}

bool GraphView::is_nested() const {
  return parent_kind() == GraphParentKind::Nested;
}

RootGraphView GraphView::as_root() const {
  return RootGraphView{GraphView{pointer()}};
}

NestedGraphView GraphView::as_nested() const {
  return NestedGraphView{GraphView{pointer()}};
}

GraphExecutorView GraphView::executor() const {
  return ops().graph_executor_impl(ops().context, data());
}

RootGraphView GraphView::root() const {
  return ops().root_impl(ops().context, *this);
}

LifecycleObserverList &GraphView::lifecycle_observers() const {
  auto *list = ops().lifecycle_observers_impl == nullptr
                   ? nullptr
                   : ops().lifecycle_observers_impl(ops().context, data());
  if (list == nullptr) {
    throw std::logic_error("Graph is missing its lifecycle observer list");
  }
  return *list;
}

spdlog::logger *GraphView::logger() const noexcept {
  if (!valid()) {
    return nullptr;
  }
  const auto &table = ops();
  return table.logger_impl != nullptr ? table.logger_impl(table.context, data())
                                      : nullptr;
}

const LoggerOps *GraphView::logger_ops() const noexcept {
  if (!valid()) {
    return nullptr;
  }
  const auto &table = ops();
  return table.logger_ops_impl != nullptr
             ? table.logger_ops_impl(table.context, data())
             : nullptr;
}

const TypeRealizationSnapshot *GraphView::type_realization() const noexcept {
  if (!valid()) {
    return nullptr;
  }
  const auto &table = ops();
  return table.type_realization_impl != nullptr
             ? table.type_realization_impl(table.context, data())
             : nullptr;
}

void GraphView::start(DateTime start_time) const {
  TypeRealizationScope scope{type_realization()};
  ops().start_impl(ops().context, *this, start_time);
}
void GraphView::stop() const {
  TypeRealizationScope scope{type_realization()};
  ops().stop_impl(ops().context, *this, evaluation_time());
}
void GraphView::stop(DateTime stop_time) const {
  TypeRealizationScope scope{type_realization()};
  ops().stop_impl(ops().context, *this, stop_time);
}
void GraphView::discard_checkpoint_preparation(DateTime time) const noexcept {
  for (std::size_t i = 0; i < node_count(); ++i) {
    const auto node = node_at(i);
    if (!node.has_input()) { continue; }
    static_cast<void>(fallback_on_exception(false, [&] {
      auto input = node.input(MIN_DT);
      // Activity includes positions below a peered link, where unbinding stops.
      static_cast<void>(fallback_on_exception(false, [&] {
        if (input.input_ != nullptr) { input.input_->make_all_passive(); }
        return true;
      }));
      unbind_checkpoint_input(std::move(input));
      return true;
    }));
  }
  for (std::size_t i = 0; i < node_count(); ++i) {
    const auto node = node_at(i);
    if (node.has_output()) { discard_checkpoint_output(node.output(MIN_DT), time); }
    if (node.has_error_output()) { discard_checkpoint_output(node.error_output(MIN_DT), time); }
    if (node.has_recordable_state()) { discard_checkpoint_output(node.recordable_state(MIN_DT), time); }
    static_cast<void>(fallback_on_exception(false, [&] {
      node.checkpoint_ops().visit_endpoints_impl(node, [&](std::size_t, const TSOutputHandle &endpoint) {
        discard_checkpoint_output(endpoint.view(MIN_DT), time);
      });
      return true;
    }));
  }
}
bool GraphView::evaluate(DateTime evaluation_time) const {
  TypeRealizationScope scope{type_realization()};
  return ops().evaluate_impl(ops().context, *this, evaluation_time);
}
void GraphView::schedule_node(std::size_t node_index, DateTime when) const {
  ops().schedule_node_impl(ops().context, *this, node_index, when);
}
void GraphView::set_scheduler_wake(std::size_t node_index, DateTime when) const {
  const auto &operation = ops();
  if (operation.parent_kind == GraphParentKind::Nested) {
    nested_set_scheduler_wake_impl(operation.context, *this, node_index, when);
  } else {
    set_scheduler_wake_impl<RootGraphRuntimeStorage>(operation.context, *this, node_index, when);
  }
}

bool GraphView::has_child_wake(std::size_t node_index, DateTime when) const {
  const auto &operation = ops();
  const auto &runtime = graph_context(operation.context);
  const GraphRuntimeBaseStorage &state = operation.parent_kind == GraphParentKind::Nested
      ? static_cast<const GraphRuntimeBaseStorage &>(graph_header<NestedGraphRuntimeStorage>(runtime, data()))
      : graph_header<RootGraphRuntimeStorage>(runtime, data());
  return state.child_wakes && state.child_wakes->contains({node_index, when});
}

void GraphView::set_child_schedule_observer(void (*observer)(void *, DateTime, bool),
                                            void *observer_context) const {
  if (ops().set_child_schedule_observer_impl == nullptr) {
    throw std::logic_error(
        "set_child_schedule_observer requires a nested child graph");
  }
  ops().set_child_schedule_observer_impl(ops().context, data(), observer,
                                         observer_context);
}

const GraphOps &GraphView::ops() const { return type().ops_ref(); }

RootGraphView::RootGraphView() noexcept : GraphView() {}

RootGraphView::RootGraphView(GraphView graph) : GraphView(graph.pointer()) {
  if (!graph.valid()) {
    throw std::logic_error("GraphView::as_root requires a live graph");
  }
  if (graph.parent_kind() != GraphParentKind::Root) {
    throw std::logic_error("GraphView::as_root requires a root graph");
  }
}

GraphExecutorView RootGraphView::executor() const {
  auto executor = GraphView::executor();
  if (!executor.valid()) {
    throw std::logic_error("Root graph is missing its graph executor");
  }
  return executor;
}

void RootGraphView::release_completed_step() const {
  if (!valid()) { throw std::logic_error("release_completed_step requires a live root"); }
  ops().release_completed_step_impl(ops().context, *this);
}

NestedGraphView::NestedGraphView() noexcept : GraphView() {}

NestedGraphView::NestedGraphView(GraphView graph) : GraphView(graph.pointer()) {
  if (!graph.valid()) {
    throw std::logic_error("GraphView::as_nested requires a live graph");
  }
  if (graph.parent_kind() != GraphParentKind::Nested) {
    throw std::logic_error("GraphView::as_nested requires a nested graph");
  }
}

NodeView NestedGraphView::parent_node() const {
  return ops().parent_node_impl(ops().context, data());
}

bool node_passed_in_cycle(const NodeView &node, DateTime now) {
  const auto graph = node.graph();
  const auto &ops = graph.type().ops_ref();
  return ops.parent_kind == GraphParentKind::Nested &&
         pass_has_gone_by(graph_header<NestedGraphRuntimeStorage>(graph_context(ops.context), graph.data()),
                          node.node_index(), now);
}

void NestedGraphView::propagate_schedule() const {
  auto &state = graph_header<NestedGraphRuntimeStorage>(graph_context(ops().context), data());
  propagate_nested_parent_schedule(state);
}

GraphValue::GraphValue() noexcept = default;

GraphValue::GraphValue(const GraphBuilder &builder, ExecutorPtr root_executor) {
  const auto snapshot = builder.type_realization();
  TypeRealizationScope realization_scope{snapshot.get()};
  GraphValueRealizationScope graph_value_scope{};
  const auto type = builder.root_type();
  storage_ = storage_type::owning_constructed(*type.record(), [&](void *dst) {
    // GraphValue is a friend of GraphBuilder, so we read the owning
    // GlobalState directly to seed this graph's copy.
    construct_graph_storage<RootGraphRuntimeStorage>(
        type, builder, dst, [&](RootGraphRuntimeStorage &state) {
          if (!root_executor.has_value()) {
            throw std::invalid_argument(
                "Root graph construction requires a live executor parent");
          }
          state.global_state.configuration = builder.global_state_;
          if (builder.traits_.as_value().view().as_map().size() != 0) {
            state.traits.emplace(builder.traits_);
          }
          state.root_executor_ptr = root_executor;
          state.lifecycle_observers =
              &GraphExecutorView{root_executor}.lifecycle_observers();
          state.logger = GraphExecutorView{root_executor}.logger();
          state.logger_ops = GraphExecutorView{root_executor}.logger_ops();
          state.type_realization = snapshot.get();
          state.retained_extension_state = builder.retained_state_;
        });
  });
  pointer_ = type.writable(storage_.data());
  attach_nodes();
}

GraphValue::GraphValue(const GraphBuilder &builder, NodePtr parent_node) {
  if (!parent_node.has_value()) {
    throw std::invalid_argument(
        "Nested graph construction requires a live node parent");
  }
  const auto *active_snapshot = active_type_realization();
  const auto snapshot =
      active_snapshot == nullptr ? builder.type_realization() : nullptr;
  const auto *effective_snapshot =
      active_snapshot != nullptr ? active_snapshot : snapshot.get();
  TypeRealizationScope realization_scope{effective_snapshot};
  GraphValueRealizationScope graph_value_scope{};
  const auto type = builder.nested_type();
  storage_ = storage_type::owning_constructed(*type.record(), [&](void *dst) {
    construct_graph_storage<NestedGraphRuntimeStorage>(
        type, builder, dst, [&](NestedGraphRuntimeStorage &state) {
          if (builder.traits_.as_value().view().as_map().size() != 0) {
            state.traits.emplace(builder.traits_);
          }
          state.parent_node_ptr = parent_node;
          // One hop to the parent graph's own cached pointer (already populated
          // during its construction) — O(1) regardless of nesting depth.
          state.lifecycle_observers =
              &NodeView{parent_node}.graph().lifecycle_observers();
          state.logger = NodeView{parent_node}.graph().logger();
          state.logger_ops = NodeView{parent_node}.graph().logger_ops();
          state.type_realization = effective_snapshot;
          state.retained_extension_state = builder.retained_state_;
        });
  });
  pointer_ = type.writable(storage_.data());
  attach_nodes();
}

GraphValue::GraphValue(const GraphBuilder &builder, NodePtr parent_node,
                       void *external_memory,
                       MemoryUtils::StorageLayout available_layout) {
  if (!parent_node.has_value()) {
    throw std::invalid_argument(
        "Nested graph construction requires a live node parent");
  }
  const auto *active_snapshot = active_type_realization();
  const auto snapshot =
      active_snapshot == nullptr ? builder.type_realization() : nullptr;
  const auto *effective_snapshot =
      active_snapshot != nullptr ? active_snapshot : snapshot.get();
  TypeRealizationScope realization_scope{effective_snapshot};
  GraphValueRealizationScope graph_value_scope{};
  const auto type = builder.nested_type();
  const auto required = type.checked_plan().layout;
  if (external_memory == nullptr) {
    throw std::invalid_argument(
        "Nested graph external storage requires live memory");
  }
  if (available_layout.size < required.size ||
      available_layout.alignment < required.alignment ||
      reinterpret_cast<std::uintptr_t>(external_memory) % required.alignment !=
          0) {
    throw std::invalid_argument(
        "Nested graph external storage does not satisfy its graph layout");
  }

  construct_graph_storage<NestedGraphRuntimeStorage>(
      type, builder, external_memory, [&](NestedGraphRuntimeStorage &state) {
        if (builder.traits_.as_value().view().as_map().size() != 0) {
          state.traits.emplace(builder.traits_);
        }
        state.parent_node_ptr = parent_node;
        state.lifecycle_observers =
            &NodeView{parent_node}.graph().lifecycle_observers();
        state.logger = NodeView{parent_node}.graph().logger();
        state.logger_ops = NodeView{parent_node}.graph().logger_ops();
        state.type_realization = effective_snapshot;
        state.retained_extension_state = builder.retained_state_;
      });
  auto rollback =
      make_scope_exit([&]() noexcept { type.destroy_at(external_memory); });
  pointer_ = type.writable(external_memory);
  attach_nodes();
  rollback.release();
}

GraphValue::~GraphValue() { reset(); }

void GraphValue::reset() noexcept {
  // Lifecycle contract: subscriptions are torn down at stop, while every
  // producer's storage is alive; disposal must find no references. A
  // graph destroyed while still started would skip that teardown, so
  // stop it here (best-effort — a destructor must not throw).
  if (pointer_.has_value()) {
    const GraphView graph = view();
    if (graph.valid() && graph.started()) {
      if (!fallback_on_exception(false, [&] {
            graph.stop();
            return true;
          })) {
        // A before-stop observer can throw before stop_impl detaches the
        // collection observers. Dispose them while all slot stores are alive.
        const auto &context = graph_context(graph.type().ops_ref().context);
        if (graph.is_root())
          graph_header<RootGraphRuntimeStorage>(context, graph.data()).window_subscriptions.reset();
        else
          graph_header<NestedGraphRuntimeStorage>(context, graph.data()).window_subscriptions.reset();
      }
    }
  }
  if (uses_external_storage()) {
    type().destroy_at(const_cast<void *>(pointer_.data()));
  } else {
    storage_.reset();
  }
  pointer_ = {};
}

GraphValue::GraphValue(GraphValue &&other) noexcept
    : pointer_(std::exchange(other.pointer_, {})),
      storage_(std::move(other.storage_)) {
  if (storage_.has_value()) {
    pointer_ = GraphTypeRef{storage_.binding()}.writable(storage_.data());
  }
  attach_nodes();
}

GraphValue &GraphValue::operator=(GraphValue &&other) noexcept {
  if (this != &other) {
    reset();
    pointer_ = std::exchange(other.pointer_, {});
    storage_ = std::move(other.storage_);
    if (storage_.has_value()) {
      pointer_ = GraphTypeRef{storage_.binding()}.writable(storage_.data());
    }
    attach_nodes();
  }
  return *this;
}

bool GraphValue::has_value() const noexcept { return pointer_.has_value(); }
bool GraphValue::uses_external_storage() const noexcept {
  return pointer_.has_value() && !storage_.has_value();
}
GraphTypeRef GraphValue::type() const noexcept {
  return GraphTypeRef{pointer_.record()};
}
const GraphTypeMetaData *GraphValue::schema() const noexcept {
  return type().schema();
}

GraphView GraphValue::view() { return GraphView{pointer_}; }

GraphView GraphValue::view() const { return GraphView{pointer_}; }

void GraphValue::schedule_node(std::size_t node_index, DateTime when) {
  view().schedule_node(node_index, when);
}

void GraphValue::attach_nodes() {
  if (!has_value()) {
    return;
  }
  const auto graph_type = type();
  const auto &table = graph_type.ops_ref();
  table.attach_nodes_impl(table.context, const_cast<void *>(pointer_.data()),
                          this);
}

GraphBuilder::GraphBuilder()
    : global_state_(initial_graph_builder_state()) {}

GraphBuilder &GraphBuilder::label(std::string label) {
  label_ = std::move(label);
  invalidate_types();
  return *this;
}

GraphBuilder &GraphBuilder::add_node(NodeBuilder node) {
  node.refresh_input_builder();
  nodes_.push_back(std::move(node));
  invalidate_types();
  return *this;
}

GraphBuilder &GraphBuilder::add_edge(GraphEdge edge) {
  return add_edge(std::move(edge), nullptr);
}

GraphBuilder &GraphBuilder::add_edge(GraphEdge edge, const TSValueTypeMetaData *source_view_schema) {
  edges_.push_back(std::move(edge));
  if (source_view_schema != nullptr || !edge_source_views_.empty()) {
    if (edge_source_views_.empty()) { edge_source_views_.resize(edges_.size(), nullptr); }
    else { edge_source_views_.push_back(nullptr); }
    edge_source_views_.back() = source_view_schema;
  }
  invalidate_types();
  return *this;
}

GlobalStateView GraphBuilder::global_state() noexcept {
  invalidate_types();
  return global_state_.view();
}

ValueView TraitsView::trait(std::string_view name) const noexcept {
  if (!graph_.bound()) {
    return ValueView{};
  }
  return GraphView{graph_}.trait(name);
}

ValueView TraitsView::trait_or(std::string_view name) const noexcept {
  if (!graph_.bound()) {
    return ValueView{};
  }
  return GraphView{graph_}.trait_or(name);
}

GraphBuilder &GraphBuilder::trait(std::string_view name,
                                  const ValueView &value) {
  if (name.empty()) {
    throw std::invalid_argument("graph trait name must not be empty");
  }
  traits_.view().set(name, value);
  return *this;
}

GraphBuilder &GraphBuilder::trait(std::string_view name, Value &&value) {
  if (name.empty()) {
    throw std::invalid_argument("graph trait name must not be empty");
  }
  traits_.view().set(name, std::move(value));
  return *this;
}

GlobalStateView GraphBuilder::traits() noexcept { return traits_.view(); }

GraphBuilder &GraphBuilder::global_state(GlobalState state) {
  global_state_ = std::move(state);
  invalidate_types();
  return *this;
}

GraphBuilder &GraphBuilder::type_realization(
    std::shared_ptr<const TypeRealizationSnapshot> snapshot) {
  if (!snapshot) {
    throw std::invalid_argument(
        "graph type realization snapshot must not be null");
  }
  type_realization_ = std::move(snapshot);
  return *this;
}

GraphBuilder &
GraphBuilder::retain_extension_state(std::shared_ptr<void> state) {
  if (state == nullptr) {
    throw std::invalid_argument(
        "graph builder extension state must not be null");
  }
  retained_state_.push_back(std::move(state));
  return *this;
}

std::shared_ptr<const TypeRealizationSnapshot>
GraphBuilder::type_realization() const {
  if (!type_realization_) {
    type_realization_ = TypeRealizationSnapshot::capture(
        TypeRegistry::instance(),
        type_realization_options(
            const_cast<GlobalState &>(global_state_).view()));
  }
  return type_realization_;
}

std::string_view GraphBuilder::label() const noexcept { return label_; }
std::size_t GraphBuilder::node_count() const noexcept { return nodes_.size(); }
const std::vector<NodeBuilder> &GraphBuilder::nodes() const noexcept {
  return nodes_;
}
bool GraphBuilder::requires_phase_runner() const noexcept {
  return std::ranges::any_of(nodes_, [](const NodeBuilder &node) {
    const auto *schema = node.type().schema();
    return schema != nullptr && schema->requires_phase_runner;
  });
}
const std::vector<GraphEdge> &GraphBuilder::edges() const noexcept {
  return edges_;
}

const std::vector<const TSValueTypeMetaData *> &GraphBuilder::edge_source_views() const noexcept {
  return edge_source_views_;
}


NodeBuilder &GraphBuilder::node_at(std::size_t index) {
  if (index >= nodes_.size()) {
    throw std::out_of_range("GraphBuilder node index is out of range");
  }
  invalidate_types();
  return nodes_[index];
}

GraphTypeRef GraphBuilder::type() const { return root_type(); }

MemoryUtils::StorageLayout GraphBuilder::nested_storage_layout() const {
  return nested_type().checked_plan().layout;
}

GraphTypeRef GraphBuilder::root_type() const {
  if (!types_compiled_) {
    const auto types = graph_runtime_registry().make_types(*this);
    root_type_ = types.root;
    nested_type_ = types.nested;
    types_compiled_ = true;
  }
  return root_type_;
}

GraphTypeRef GraphBuilder::nested_type() const {
  static_cast<void>(root_type());
  if (!nested_type_) {
    throw std::invalid_argument(
        "Nested graphs do not support push source nodes");
  }
  return nested_type_;
}

void GraphBuilder::invalidate_types() noexcept {
  root_type_ = {};
  nested_type_ = {};
  types_compiled_ = false;
  type_realization_.reset();
}

GraphValue GraphBuilder::make_root_graph(ExecutorPtr root_executor) const {
  return GraphValue{*this, root_executor};
}

GraphValue GraphBuilder::make_nested_graph(NodePtr parent_node) const {
  return GraphValue{*this, parent_node};
}

GraphValue GraphBuilder::make_nested_graph(
    NodePtr parent_node, void *external_memory,
    MemoryUtils::StorageLayout available_layout) const {
  return GraphValue{*this, parent_node, external_memory, available_layout};
}

void clear_graph_runtime_types() noexcept {
  clear_debug_descriptors(TypeFamily::Graph);
  graph_runtime_registry().clear();
}

std::size_t detail::graph_program_count() noexcept {
  return graph_runtime_registry().entries.size();
}

std::size_t detail::graph_runtime_type_count() noexcept {
  std::size_t count = 0;
  for (const auto &entry : graph_runtime_registry().entries) {
    count += entry.root_type ? 1U : 0U;
    count += entry.nested_type ? 1U : 0U;
  }
  return count;
}

} // namespace hgraph
