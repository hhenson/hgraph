#include "checkpoint_signature.h"
#include <hgraph/runtime/mesh_node.h>

#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/nested_graph_storage.h>
#include <hgraph/runtime/node_checkpoint.h>
#include <hgraph/manifest/canonical.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/utils/key_slot_store.h>
#include <hgraph/types/utils/slot_bitmap.h>
#include <hgraph/types/value/impl/graph_local_value.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/util/date_time.h>
#include <hgraph/util/scope.h>

#include "mapped_child_bindings.h"
#include "mapped_key_source.h"
#include "failed_child_graph.h"
#include "../types/time_series/ts_data/ownership.h"

#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <functional>
#include <memory>
#include <limits>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph {
namespace {
constexpr std::string_view mesh_storage_field_name{"mesh"};
constexpr std::string_view mesh_subscribe_storage_field_name{"mesh_subscribe"};
constexpr std::string_view mesh_key_set_storage_field_name{"mesh_key_set"};

using ValueSet =
    ankerl::unordered_dense::set<Value, ValueHash, ValueEqual>;

/**
 * The ``mesh_subscribe`` nodes of one instance that read the same dependency.
 * Nearly always there is one, so only the others cost an allocation. Adding or
 * removing one does not depend on how many there are.
 */
class MeshLinkReaders {
public:
  [[nodiscard]] bool empty() const noexcept { return first_.is_unbound(); }

  void insert(NodePtr reader) {
    if (empty()) {
      first_ = reader;
    } else if (!Same{}(first_, reader)) {
      if (others_ == nullptr) { others_ = std::make_unique<Others>(); }
      others_->insert(reader);
    }
  }

  void erase(NodePtr reader) {
    if (empty()) { return; }
    if (!Same{}(first_, reader)) {
      if (others_ != nullptr) { others_->erase(reader); }
    } else if (others_ == nullptr || others_->empty()) {
      first_ = {};
    } else {
      first_ = others_->values().back();
      others_->erase(first_);
    }
  }

  template <typename Visit> void for_each(const Visit &visit) const {
    if (empty()) { return; }
    visit(NodeView{first_});
    if (others_ == nullptr) { return; }
    for (const NodePtr &reader : *others_) { visit(NodeView{reader}); }
  }

private:
  struct Hash {
    using is_avalanching = void;
    [[nodiscard]] std::uint64_t operator()(const NodePtr &node) const noexcept {
      return ankerl::unordered_dense::hash<const void *>{}(node.data());
    }
  };
  struct Same {
    [[nodiscard]] bool operator()(const NodePtr &lhs, const NodePtr &rhs) const noexcept {
      return lhs.data() == rhs.data();
    }
  };
  using Others = ankerl::unordered_dense::set<NodePtr, Hash, Same>;

  NodePtr first_{};
  std::unique_ptr<Others> others_{};
};

/** A requester's link to one dependency, shared by all its nodes that read it. */
struct MeshLink {
  enum class State : std::uint8_t {
    Waiting,  // asked for, and not answered yet
    Ranked,   // answered: the requester ranks above the dependency
    SetAside, // left from an earlier cycle and in the way of a newer link: its
              // readers are to ask again, and nothing waits for it until then
    Refused,  // it closed a dependency cycle, which was raised
  };

  MeshLinkReaders readers{}; // the link lasts until the last of them leaves
  State state{State::Waiting};

  /** A reader is still to bind it, or to ask for it again. */
  [[nodiscard]] bool unanswered() const noexcept {
    return state == State::Waiting || state == State::SetAside;
  }
  /** Whether the requester runs only after the dependency has resolved. */
  [[nodiscard]] bool orders() const noexcept {
    return state == State::Waiting || state == State::Ranked;
  }
};

struct MeshNodeStorage;

/** Stable per-instance context for the out-of-band child schedule observer. */
struct MeshChildScheduleContext {
  MeshNodeStorage *storage{nullptr};
  std::size_t slot{0};
  // Coalesce repeated pull observations of the same retained child deadline.
  // Push observations remain distinct because one child graph may schedule
  // multiple internal nodes.
  DateTime pulled_when{MAX_DT};
};

struct MeshChildSchedule {
  DateTime when{MAX_DT};
  std::size_t slot{0};
  bool pulled{false};

  [[nodiscard]] bool operator>(const MeshChildSchedule &other) const noexcept {
    if (when != other.when) {
      return when > other.when;
    }
    if (slot != other.slot) {
      return slot > other.slot;
    }
    return pulled > other.pulled;
  }
};

// One mesh instance. Declaration order is load-bearing (reverse
// destruction): the child graph (a subscriber to key_source) tears down
// before the key source it observes and the schedule-observer context it
// references.
struct MeshEntry {
  explicit MeshEntry(Value key_) : key(std::move(key_)) {}

  Value key{};
  runtime_detail::MappedKeySource key_source{};
  MeshChildScheduleContext schedule_context{};
  GraphValue graph{};
  // Cached dict slot of this instance's output element (see MapKeyEntry).
  std::size_t output_slot{runtime_detail::mapped_output_slot_unknown};
  int rank{0};
  // Pause/resume settle state, per cycle:
  bool paused{false};            // paused this cycle, awaiting a dependency
  DateTime settled_time{MIN_DT}; // completed (no pause) at this evaluation time
  // Offered at this evaluation time, with every dependency resolved, and found
  // to have no work. Not being due is not enough: a dependency further down may
  // still tick and make it due.
  DateTime quiescent_time{MIN_DT};
  // Dependency-aware wake-up. An instance that pauses on a dependency which
  // will settle this cycle is PARKED on it: it leaves the candidate set and is
  // offered again only when that dependency resolves or is removed. Retrying
  // every paused instance on every pass made a chain of depth D discovered in
  // one cycle cost D * D child evaluations.
  std::size_t awaiting_slot{KeySlotStore::npos}; // the dependency parked on, if any
  std::vector<std::size_t> waiters{};            // instances parked on this one
  // Key-set nodes with a reader this instance has not reached yet in this
  // cycle: a later key change must look at them again once it resumes.
  std::vector<std::size_t> unread_key_sets{};
};

/** One ``mesh_key_set`` node inside an instance, while it is started. */
struct MeshKeySetReader {
  NodePtr node{};
  std::size_t instance_slot{KeySlotStore::npos};
};

// The instances one requester reads, and how many of them it need not check
// again in this cycle. A requester is offered again each time an instance it
// waits for resolves; checking all it reads every time cost the square of their
// number.
struct MeshDependencies {
  ankerl::unordered_dense::map<Value, MeshLink, ValueHash, ValueEqual> links{};
  // The first ``resolved_count`` links were found resolved, or set aside, at
  // ``resolved_time``. ``reopened`` holds the slots of those that have to be
  // checked again (see ``erase``, MeshNodeStorage::reopen and add_dependency).
  // It is empty when a cycle starts to check.
  std::size_t resolved_count{0};
  DateTime resolved_time{MIN_DT};
  std::vector<std::size_t> reopened{};

  void begin_cycle(DateTime evaluation_time) {
    if (resolved_time == evaluation_time) { return; }
    resolved_time = evaluation_time;
    resolved_count = 0;
    reopened.clear();
  }

  /** ``key`` in ``slot`` is no longer resolved in this cycle. */
  void reopen(const Value &key, std::size_t slot, DateTime evaluation_time) {
    if (resolved_time != evaluation_time) { return; }
    const auto it = links.find(key);
    if (it != links.end() &&
        static_cast<std::size_t>(it - links.begin()) < resolved_count) {
      reopened.push_back(slot);
    }
  }

  /** Drop ``key``. ``slot_of`` gives the slot of another key's instance. */
  template <typename SlotOf> void erase(const Value &key, const SlotOf &slot_of) {
    const auto it = links.find(key);
    if (it == links.end()) { return; }
    const auto index = static_cast<std::size_t>(it - links.begin());
    links.erase(it);
    if (index >= resolved_count) { return; }
    if (resolved_count > links.size()) {
      // Every link was resolved, so the last one, now in the gap, was too.
      resolved_count = links.size();
      return;
    }
    // The last key moved into the gap from beyond the count. Check that one
    // again and keep the count: dropping back to the gap made a reader that
    // moves its dependencies one at a time cost the square of their number.
    reopened.push_back(slot_of(links.values()[index].first));
  }
};

struct MeshNodeStorage final : SlotObserver {
  struct RequestedKeysObserver final : SlotObserver {
    explicit RequestedKeysObserver(MeshNodeStorage &owner_) noexcept
        : owner(owner_) {}

    void on_capacity(std::size_t, std::size_t new_capacity) override {
      if (owner.instance_keys.has_value()) {
        owner.instance_keys->reserve_to(new_capacity);
      }
    }

    void on_insert(std::size_t) override {}
    void on_remove(std::size_t) override {}
    void on_erase(std::size_t) override {}
    void on_clear() override { owner.requested_keys_source_cleared = true; }

    MeshNodeStorage &owner;
  };

  MeshNodeStorage() : requested_keys_observer(*this) {}
  MeshNodeStorage(const MeshNodeStorage &) = delete;
  MeshNodeStorage &operator=(const MeshNodeStorage &) = delete;
  MeshNodeStorage(MeshNodeStorage &&) = delete;
  MeshNodeStorage &operator=(MeshNodeStorage &&) = delete;

  ~MeshNodeStorage() override {
    unsubscribe_requested_keys_noexcept();
    if (instance_keys.has_value()) {
      instance_keys->remove_slot_observer(this);
    }
    stop_all_noexcept();
  }

  // Authoritative instance keys are a superset of __keys__: on-demand
  // dependency keys use the same delayed-remove slot protocol.
  std::optional<KeySlotStore> instance_keys{};
  InPlaceGraphSlotStore<MeshEntry> entries{};
  RequestedKeysObserver requested_keys_observer;
  TSOutputHandle observed_requested_keys_source{};
  bool observing_requested_keys{false};
  bool requested_keys_source_cleared{false};
  // Cached effective outer sources detect forwarding/repoint changes that
  // require every surviving child boundary to be rebound.
  std::vector<TSOutputHandle> outer_sources{};
  bool refresh_all_bindings{false};
  // A captured failure abandoned the last pass. Its waits belong to a cycle
  // that is over, and this cycle's deltas do not say what changed since the
  // instances were last reconciled (hgraph#2267, hgraph#2377).
  bool pass_abandoned{false};
  // depends_on -> set of keys that depend on it (reverse edges).
  ankerl::unordered_dense::map<Value, ValueSet, ValueHash, ValueEqual>
      dependents{};
  // requester -> its link to each key it depends on: the mirror of ``dependents``, so that
  // removing an instance visits its own edges rather than every dependency in
  // the mesh. The two maps change together, and only through add_edge,
  // remove_reader and remove_requester_edges.
  ankerl::unordered_dense::map<Value, MeshDependencies, ValueHash, ValueEqual>
      dependencies{};
  // Work list of ``reopen``, kept for its capacity.
  std::vector<std::size_t> reopening{};

  /**
   * The instance in ``slot`` was found to have no work in this cycle, and now
   * has some. It is not resolved after all, and neither is an instance found to
   * have no work on the strength of it, however far up: any of them may still
   * change. Each of their readers has to check that one dependency again.
   *
   * An instance already reopened ends the walk, so one found idle once is
   * visited once however many of the instances below it become due.
   */
  void reopen(std::size_t slot, DateTime evaluation_time) {
    reopening.assign(1, slot);
    while (!reopening.empty()) {
      const std::size_t current = reopening.back();
      reopening.pop_back();
      MeshEntry *entry =
          current == KeySlotStore::npos ? nullptr : entries.entry_at(current);
      if (entry == nullptr || entry->quiescent_time != evaluation_time) {
        continue;
      }
      entry->quiescent_time = MIN_DT;
      const auto readers = dependents.find(entry->key);
      if (readers == dependents.end()) {
        continue;
      }
      for (const Value &reader : readers->second) {
        if (auto recorded = dependencies.find(reader);
            recorded != dependencies.end()) {
          recorded->second.reopen(entry->key, current, evaluation_time);
        }
        reopening.push_back(find_slot(reader.view()));
      }
    }
  }

  MeshLink &add_edge(const Value &depends_on, const Value &requester) {
    dependents[depends_on].insert(requester);
    return dependencies[requester].links[depends_on];
  }

  /** The link of a recorded edge. */
  [[nodiscard]] MeshLink &link(const Value &requester, const Value &depends_on) {
    return dependencies.at(requester).links.at(depends_on);
  }

  /**
   * ``reader``, a node of ``requester``, no longer reads ``depends_on``. The
   * edge goes with its last reader. True when ``depends_on`` lost its last
   * dependent with that and left the map.
   */
  bool remove_reader(const ValueView &depends_on, const ValueView &requester,
                     NodePtr reader) {
    auto forward = dependencies.find(requester);
    if (forward == dependencies.end()) { return false; }
    const Value dependency = value_impl::graph_local_value(depends_on);
    const auto recorded = forward->second.links.find(dependency);
    if (recorded == forward->second.links.end()) { return false; }
    MeshLinkReaders &readers = recorded->second.readers;
    readers.erase(reader);
    if (!readers.empty()) { return false; }

    forward->second.erase(
        dependency, [this](const Value &key) { return find_slot(key.view()); });
    if (forward->second.links.empty()) { dependencies.erase(forward); }
    auto it = dependents.find(dependency);
    if (it == dependents.end()) { return false; }
    it->second.erase(value_impl::graph_local_value(requester));
    if (!it->second.empty()) { return false; }
    dependents.erase(it);
    return true;
  }

  std::vector<Value>
      graphs_to_remove{}; // lost a dependent; remove if unreferenced
  // Ordinary input notifications and internal child schedules identify a
  // sparse worklist. Only those slots need dependency-rank ordering.
  SlotBitmap evaluation_candidates{};
  // The candidate set expanded through already-recorded dependency edges.
  // Known dependencies must have their outer inputs rebound before a
  // dependent decides that their current value is quiescent.
  SlotBitmap evaluation_closure{};
  std::vector<std::pair<int, std::size_t>> evaluation_order{};
  // Set by add_dependency when the evaluating instance should park on a
  // dependency rather than simply be retried; read by the settle loop when that
  // evaluation pauses.
  std::size_t pause_dependency_slot{KeySlotStore::npos};
  // The key-set nodes in the instances, by registration index. A key created or
  // removed while the instances run is missed by the readers that have already
  // run (publish_missed_keys). ``fresh_key_sets`` names the nodes whose readers
  // may have run since the last such change, so each change looks only at
  // those. An index in it may be stale: looking at a node again is harmless.
  std::vector<MeshKeySetReader> key_set_readers{};
  std::vector<std::size_t> free_key_set_readers{};
  std::vector<std::size_t> fresh_key_sets{};
  DateTime missed_keys_time{MIN_DT};
  // Instances currently parked. Non-zero when the settle loop runs dry means a
  // dependency never settled, which is the failure the pass guard reports.
  std::size_t parked_count{0};
  // Min-heap of child wake-ups, fed by the nested out-of-band observer and by
  // the pull after mesh-driven child evaluation.
  std::vector<MeshChildSchedule> child_schedule_queue{};
  // Requested instances start high so that a dependency created on demand can
  // take the rank just below its requester. Putting every new dependency at
  // rank zero forced the whole chain above it up by one each time, so a chain
  // discovered from its top cost the square of its depth in re-ranking alone.
  // Ranks stay non-negative, which the checkpoint image requires.
  static constexpr int base_rank = 1 << 30;
  int max_rank{base_rank};
  bool primed{false};
  // The instance whose child graph is currently being evaluated; a
  // mesh_subscribe inside it reads this as its "my_key" (the requester).
  ValuePtr current_eval_key{};
  // The slot of the instance being evaluated. Still set after an exception,
  // it names the instance that raised so a capture can report that child's
  // failing node rather than the mesh (hgraph#2259).
  std::size_t evaluating_slot_plus_one{0};
  DateTime retirement_time{MIN_DT};
  FirstExceptionRecorder removal_exceptions{};

  void push_child_schedule(MeshChildSchedule schedule) {
    child_schedule_queue.push_back(schedule);
    std::push_heap(child_schedule_queue.begin(), child_schedule_queue.end(),
                   std::greater<>{});
  }

  void push_observed_child_schedule(DateTime when, bool due_now,
                                    const MeshChildScheduleContext &schedule) {
    if (schedule.storage != this) {
      return;
    }
    if (due_now) {
      // Current-cycle notifications already identify their slot. Recording
      // them directly avoids two heap operations per child on broadcast
      // ticks while future deadlines still use the priority queue.
      evaluation_candidates.set(schedule.slot);
      reopen(schedule.slot, when);
      return;
    }
    push_child_schedule(MeshChildSchedule{when, schedule.slot, false});
  }

  void push_pulled_child_schedule(DateTime when,
                                  MeshChildScheduleContext &schedule) {
    if (schedule.storage != this || schedule.pulled_when == when) {
      return;
    }
    schedule.pulled_when = when;
    push_child_schedule(MeshChildSchedule{when, schedule.slot, true});
  }

  void initialise(const ValueTypeRef &key_binding,
                  MemoryUtils::StorageLayout graph_layout) {
    entries.bind_graph_layout(graph_layout);
    if (instance_keys.has_value()) {
      return;
    }
    instance_keys.emplace(key_binding);
    instance_keys->add_slot_observer(this);
  }

  [[nodiscard]] bool observe_requested_keys_source(TSOutputHandle source) {
    if (source.same_as(observed_requested_keys_source) &&
        !requested_keys_source_cleared) {
      return false;
    }

    unsubscribe_requested_keys_noexcept();
    observed_requested_keys_source = source;
    requested_keys_source_cleared = false;
    if (source.bound()) {
      auto data = source.data_view();
      auto set = data.as_set();
      instance_keys->reserve_to(set.slot_capacity());
      set.subscribe_slot_observer(&requested_keys_observer);
      observing_requested_keys = true;
    }
    return true;
  }

  void unsubscribe_requested_keys_noexcept() noexcept {
    if (observing_requested_keys) {
      static_cast<void>(fallback_on_exception(false, [&] {
        auto data = observed_requested_keys_source.data_view();
        if (data.valid()) {
          data.as_set().unsubscribe_slot_observer(&requested_keys_observer);
        }
        return true;
      }));
    }
    observed_requested_keys_source.reset();
    observing_requested_keys = false;
  }

  void stop_all_noexcept() noexcept {
    for (std::size_t slot = 0; slot < entries.slot_capacity(); ++slot) {
      MeshEntry *entry = entries.entry_at(slot);
      if (entry != nullptr && entry->graph.has_value()) {
        static_cast<void>(fallback_on_exception(false, [&] {
          if (entry->graph.view().started()) {
            entry->graph.view().stop();
          }
          return true;
        }));
      }
    }
    entries.destroy_all();
    dependents.clear();
    dependencies.clear();
    graphs_to_remove.clear();
    outer_sources.clear();
    refresh_all_bindings = false;
    pass_abandoned = false;
    evaluation_candidates.reset();
    evaluation_closure.reset();
    parked_count = 0;
    pause_dependency_slot = KeySlotStore::npos;
    evaluation_order.clear();
    child_schedule_queue.clear();
    max_rank = base_rank;
    primed = false;
    current_eval_key = {};
    retirement_time = MIN_DT;
    requested_keys_source_cleared = false;
  }

  [[nodiscard]] std::size_t active_count() const noexcept {
    return instance_keys.has_value() ? instance_keys->size() : 0;
  }

  [[nodiscard]] std::size_t find_slot(const ValueView &key) const {
    if (!instance_keys.has_value() || !key.has_value()) {
      return KeySlotStore::npos;
    }
    return instance_keys->find_slot(key);
  }

  [[nodiscard]] MeshEntry *find(const ValueView &key) noexcept {
    const std::size_t slot = find_slot(key);
    return slot == KeySlotStore::npos ? nullptr : entries.entry_at(slot);
  }

  void retire_slot(std::size_t slot, DateTime evaluation_time) {
    if (!instance_keys.has_value() || !instance_keys->slot_live(slot)) {
      return;
    }
    if (MeshEntry *entry = entries.entry_at(slot); entry != nullptr) {
      entry->schedule_context.pulled_when = MAX_DT;
    }
    evaluation_candidates.reset(slot);
    retirement_time = evaluation_time;
    static_cast<void>(instance_keys->remove_slot(slot));
    // Slot observers run before the store finishes its pending-erase
    // bookkeeping. Surface stop failures only after that transition commits.
    auto exceptions = std::exchange(removal_exceptions, FirstExceptionRecorder{});
    exceptions.rethrow_if_any();
  }

  void erase_retired_before(DateTime evaluation_time) noexcept {
    if (!instance_keys.has_value() || !instance_keys->has_pending_erase() ||
        retirement_time == MIN_DT || retirement_time >= evaluation_time) {
      return;
    }
    instance_keys->erase_pending();
    retirement_time = MIN_DT;
  }

  void on_capacity(std::size_t, std::size_t new_capacity) override {
    entries.reserve_to(new_capacity);
    evaluation_candidates.resize(new_capacity);
    evaluation_closure.resize(new_capacity);
  }

  void on_insert(std::size_t) override {}

  void on_remove(std::size_t slot) override {
    MeshEntry *entry = entries.entry_at(slot);
    evaluation_candidates.reset(slot);
    evaluation_closure.reset(slot);
    if (entry != nullptr) {
      entry->schedule_context.pulled_when = MAX_DT;
    }
    if (entry != nullptr && entry->graph.has_value() &&
        entry->graph.view().started()) {
      removal_exceptions.capture(
          [&] { entry->graph.view().stop(retirement_time); });
    }
  }

  void on_erase(std::size_t slot) override { entries.destroy_at(slot); }
  void on_clear() override {
    evaluation_candidates.reset();
    evaluation_closure.reset();
    parked_count = 0;
    entries.destroy_all();
  }
};

struct MeshNodeContext {
  MeshNodeSpec spec{};
  runtime_detail::MappedChildAccessPlan access{};
  std::size_t storage_offset{0};
  ValueTypeRef key_binding{nullptr};
  MemoryUtils::StorageLayout graph_layout{};
};

void initialise_mesh_storage(MeshNodeStorage &storage,
                             const MeshNodeContext &context,
                             ValueTypeRef key_binding) {
  if (!key_binding || key_binding.schema() != context.key_binding.schema()) {
    throw std::logic_error("mesh_ has no resolved key binding");
  }
  storage.initialise(key_binding, context.graph_layout);
}

struct MeshSubscribeStorage {
  Value requester{};
  Value dependency{};
  bool has_dependency{false};
  bool owns_output_binding{false};
};

struct MeshSubscribeContext {
  std::size_t storage_offset{0};
};

struct MeshKeySetStorage {
  bool owns_output_binding{false};
  // Where this node is registered with the enclosing mesh.
  MeshNodeStorage *mesh{nullptr};
  std::size_t reader_index{KeySlotStore::npos};
};

struct MeshKeySetContext {
  std::size_t storage_offset{0};
};

// Program-lifetime, intentionally-leaked context storage.
[[nodiscard]] std::vector<std::unique_ptr<MeshNodeContext>> &
mesh_node_contexts() noexcept {
  static auto *contexts = new std::vector<std::unique_ptr<MeshNodeContext>>;
  return *contexts;
}

[[nodiscard]] const MeshNodeContext *
register_mesh_node_context(MeshNodeSpec spec,
                           runtime_detail::MappedChildAccessPlan access,
                           std::size_t storage_offset,
                           const ValueTypeRef &key_binding,
                           MemoryUtils::StorageLayout graph_layout) {
  auto context = std::make_unique<MeshNodeContext>(MeshNodeContext{
      .spec = std::move(spec),
      .access = std::move(access),
      .storage_offset = storage_offset,
      .key_binding = key_binding,
      .graph_layout = graph_layout,
  });
  const auto *result = context.get();
  mesh_node_contexts().push_back(std::move(context));
  return result;
}

[[nodiscard]] NodeStorageMetrics mesh_storage_metrics(
    const void *raw_context, const void *memory) noexcept {
  const auto &context = *static_cast<const MeshNodeContext *>(raw_context);
  const auto &storage = *MemoryUtils::cast<const MeshNodeStorage>(
      MemoryUtils::advance(memory, context.storage_offset));
  return NodeStorageMetrics{
      .nested_graph_count = storage.entries.entry_count(),
      .nested_graph_capacity = storage.entries.slot_capacity(),
      .nested_graph_blocks = storage.entries.block_count(),
      .dynamic_live_bytes = storage.entries.live_bytes(),
      .dynamic_reserved_bytes = storage.entries.reserved_bytes(),
  };
}

void visit_mesh_child(const void *raw_context, const NodeBuilder &,
                      void *visitor_context, ChildGraphVisitor visitor) {
  const auto &context = *static_cast<const MeshNodeContext *>(raw_context);
  visitor(visitor_context, ChildGraphInspectionView{
                               .graph = &context.spec.child.graph_builder,
                               .output_binding = context.spec.child.output_binding
                                                     ? &*context.spec.child.output_binding
                                                     : nullptr,
                           });
}

[[nodiscard]] std::vector<std::unique_ptr<MeshSubscribeContext>> &
mesh_subscribe_contexts() noexcept {
  static auto *contexts =
      new std::vector<std::unique_ptr<MeshSubscribeContext>>;
  return *contexts;
}

[[nodiscard]] const MeshSubscribeContext &
register_mesh_subscribe_context(std::size_t storage_offset) {
  auto context = std::make_unique<MeshSubscribeContext>(MeshSubscribeContext{
      .storage_offset = storage_offset,
  });
  const auto *result = context.get();
  mesh_subscribe_contexts().push_back(std::move(context));
  return *result;
}

[[nodiscard]] std::vector<std::unique_ptr<MeshKeySetContext>> &
mesh_key_set_contexts() noexcept {
  static auto *contexts = new std::vector<std::unique_ptr<MeshKeySetContext>>;
  return *contexts;
}

[[nodiscard]] const MeshKeySetContext &
register_mesh_key_set_context(std::size_t storage_offset) {
  auto context = std::make_unique<MeshKeySetContext>(MeshKeySetContext{
      .storage_offset = storage_offset,
  });
  const auto *result = context.get();
  mesh_key_set_contexts().push_back(std::move(context));
  return *result;
}

MeshNodeStorage &storage_of(const NodeView &view,
                            const MeshNodeContext &context) {
  return *MemoryUtils::cast<MeshNodeStorage>(
      MemoryUtils::advance(view.data(), context.storage_offset));
}

[[nodiscard]] bool update_mesh_source_handles(const TSInputView &root_input,
                                              MeshNodeStorage &storage,
                                              std::size_t keys_input_index) {
  const std::size_t outer_count = root_input.as_bundle().size();
  const bool initialized = storage.outer_sources.size() == outer_count;
  storage.outer_sources.resize(outer_count);

  bool changed = false;
  for (std::size_t index = 0; index < outer_count; ++index) {
    TSOutputHandle current = effective_output_handle(
        root_input.indexed_child_at(index).bound_output());
    if (!current.same_as(storage.outer_sources[index])) {
      storage.outer_sources[index] = current;
      if (initialized && index != keys_input_index) {
        changed = true;
      }
    }
  }
  return changed;
}

void add_mesh_evaluation_slot(MeshNodeStorage &storage, std::size_t slot) {
  if (!storage.instance_keys.has_value() || slot == KeySlotStore::npos ||
      !storage.instance_keys->slot_live(slot) ||
      storage.entries.entry_at(slot) == nullptr) {
    return;
  }
  storage.evaluation_candidates.set(slot);
}

void collect_all_mesh_evaluation_slots(MeshNodeStorage &storage) {
  if (!storage.instance_keys.has_value()) {
    return;
  }
  for (std::size_t slot = 0; slot < storage.instance_keys->slot_capacity();
       ++slot) {
    add_mesh_evaluation_slot(storage, slot);
  }
}

[[nodiscard]] bool drain_due_mesh_schedules(MeshNodeStorage &storage,
                                            DateTime evaluation_time) {
  bool added = false;
  while (!storage.child_schedule_queue.empty() &&
         storage.child_schedule_queue.front().when <= evaluation_time) {
    std::pop_heap(storage.child_schedule_queue.begin(),
                  storage.child_schedule_queue.end(), std::greater<>{});
    const MeshChildSchedule schedule = storage.child_schedule_queue.back();
    storage.child_schedule_queue.pop_back();

    MeshEntry *entry = storage.entries.entry_at(schedule.slot);
    if (entry == nullptr || !storage.instance_keys.has_value() ||
        !storage.instance_keys->slot_live(schedule.slot)) {
      continue;
    }
    if (schedule.pulled) {
      if (entry->schedule_context.pulled_when != schedule.when) {
        continue;
      }
      entry->schedule_context.pulled_when = MAX_DT;
    }
    add_mesh_evaluation_slot(storage, schedule.slot);
    added = true;
  }
  return added;
}

/** True when the instance's output is its final result for this cycle. */
[[nodiscard]] bool resolved_this_cycle(const MeshEntry &entry,
                                       DateTime evaluation_time) {
  if (entry.settled_time == evaluation_time) {
    return true;
  }
  return entry.quiescent_time == evaluation_time && !entry.paused &&
         entry.awaiting_slot == KeySlotStore::npos && entry.graph.has_value() &&
         entry.graph.view().next_scheduled_time() > evaluation_time;
}

void materialize_mesh_evaluation_order(MeshNodeStorage &storage,
                                       DateTime evaluation_time) {
  auto &order = storage.evaluation_order;
  order.clear();
  order.reserve(storage.evaluation_candidates.count());
  storage.evaluation_closure.reset();

  auto include_slot = [&](std::size_t slot) {
    if (slot == KeySlotStore::npos || !storage.instance_keys.has_value() ||
        !storage.instance_keys->slot_live(slot) ||
        storage.evaluation_closure.test(slot)) {
      return;
    }
    // A resolved instance has nothing to do, and neither has anything it reads:
    // if something below it had become due, it would have been reopened. A chain
    // that ticks from its base takes a pass for each instance, so offering the
    // resolved ones each time cost the square of the size.
    if (MeshEntry *entry = storage.entries.entry_at(slot);
        entry != nullptr && !resolved_this_cycle(*entry, evaluation_time)) {
      storage.evaluation_closure.set(slot);
      order.emplace_back(entry->rank, slot);
    }
  };

  for (std::size_t word_index = 0;
       word_index < storage.evaluation_candidates.word_count(); ++word_index) {
    std::uint64_t word = storage.evaluation_candidates.words[word_index];
    while (word != 0) {
      const auto bit = static_cast<std::size_t>(std::countr_zero(word));
      const std::size_t slot = word_index * SlotBitmap::bits_per_word + bit;
      include_slot(slot);
      word &= word - 1;
    }
  }

  // Binding a dependency's sampled outer inputs can make an apparently
  // quiescent child due. Include the full recorded closure so that happens
  // before its dependent is offered the dependency's current value.
  for (std::size_t index = 0; index < order.size(); ++index) {
    const MeshEntry *entry = storage.entries.entry_at(order[index].second);
    if (entry == nullptr) {
      continue;
    }
    const auto dependencies = storage.dependencies.find(entry->key);
    if (dependencies == storage.dependencies.end()) {
      continue;
    }
    for (const auto &[dependency, link] : dependencies->second.links) {
      include_slot(storage.find_slot(dependency.view()));
    }
  }

  std::sort(order.begin(), order.end(), [](const auto &a, const auto &b) {
    if (a.first != b.first) {
      return a.first < b.first;
    }
    return a.second < b.second;
  });
}

void prepare_mesh_evaluation_candidates(const NodeView &view,
                                        const MeshNodeContext &context,
                                        MeshNodeStorage &storage,
                                        DateTime evaluation_time,
                                        bool recovering) {
  auto root_input = view.input(evaluation_time);
  bool input_event = false;
  storage.refresh_all_bindings =
      update_mesh_source_handles(root_input.borrowed_ref(), storage,
                                 context.spec.keys_input_index) ||
      recovering;

  const auto root_bundle = root_input.as_bundle();
  for (std::size_t index = 0; index < root_bundle.size(); ++index) {
    auto input = root_input.indexed_child_at(index);
    if (!input.modified()) {
      continue;
    }
    input_event = true;
  }

  for (const auto &arg : context.access.args) {
    if (arg.source.kind != MapArgSourceKind::OuterInput) {
      continue;
    }
    auto input = root_input.indexed_child_at(arg.source.outer_index);
    if (!input.modified()) {
      continue;
    }
    if (arg.refreshes_projected_children) {
      // A structured forwarding boundary may preserve its root handle while
      // projected leaf endpoints move.
      storage.refresh_all_bindings = true;
    }
  }

  // Multiplexed membership changes can replace or remove an element endpoint.
  // Explicitly select those keys so their child boundaries are rebound even
  // if the old element produced no notification.
  for (const std::size_t mux_index : context.spec.multiplexed_inputs) {
    if (mux_index >= storage.outer_sources.size()) {
      continue;
    }
    const TSOutputHandle &source = storage.outer_sources[mux_index];
    if (!source.bound()) {
      continue;
    }
    auto source_data = source.data_view();
    if (!source_data.valid()) {
      if (root_input.indexed_child_at(mux_index).modified()) {
        storage.refresh_all_bindings = true;
      }
      continue;
    }
    auto dict = source_data.as_dict();
    if (!dict.modified(evaluation_time)) {
      continue;
    }
    for (const ValueView &key : dict.modified_keys(evaluation_time)) {
      add_mesh_evaluation_slot(storage, storage.find_slot(key));
    }
    for (const ValueView &key : dict.added_keys()) {
      add_mesh_evaluation_slot(storage, storage.find_slot(key));
    }
    for (const ValueView &key : dict.removed_keys()) {
      add_mesh_evaluation_slot(storage, storage.find_slot(key));
    }
  }

  static_cast<void>(drain_due_mesh_schedules(storage, evaluation_time));

  if (storage.refresh_all_bindings ||
      (!input_event && !storage.evaluation_candidates.any())) {
    collect_all_mesh_evaluation_slots(storage);
  }
}

const MeshSubscribeContext &mesh_subscribe_context_of(const NodeView &view) {
  const NodeTypeRef type = view.type();
  if (!type) {
    throw std::logic_error("mesh_subscribe: node has no type");
  }
  const void *context = type.ops_ref().extended_view_context;
  if (context == nullptr) {
    throw std::logic_error("mesh_subscribe: missing typed storage context");
  }
  return *static_cast<const MeshSubscribeContext *>(context);
}

MeshSubscribeStorage &mesh_subscribe_storage_of(const NodeView &view) {
  const auto &context = mesh_subscribe_context_of(view);
  return *MemoryUtils::cast<MeshSubscribeStorage>(
      MemoryUtils::advance(view.data(), context.storage_offset));
}

const MeshKeySetContext &mesh_key_set_context_of(const NodeView &view) {
  const NodeTypeRef type = view.type();
  if (!type) {
    throw std::logic_error("mesh_key_set: node has no type");
  }
  const void *context = type.ops_ref().extended_view_context;
  if (context == nullptr) {
    throw std::logic_error("mesh_key_set: missing typed storage context");
  }
  return *static_cast<const MeshKeySetContext *>(context);
}

MeshKeySetStorage &mesh_key_set_storage_of(const NodeView &view) {
  const auto &context = mesh_key_set_context_of(view);
  return *MemoryUtils::cast<MeshKeySetStorage>(
      MemoryUtils::advance(view.data(), context.storage_offset));
}

void queue_graph_removal(MeshNodeStorage &storage, const ValueView &key) {
  storage.graphs_to_remove.push_back(value_impl::graph_local_value(key));
}

/** Offer every instance parked on ``dependency`` again. */
void wake_waiters(MeshNodeStorage &storage, MeshEntry &dependency,
                  std::size_t dependency_slot) {
  for (const std::size_t waiter : dependency.waiters) {
    MeshEntry *requester = storage.entries.entry_at(waiter);
    // A waiter re-selected for another reason has already left this list in
    // all but name; only one still parked on this slot is woken.
    if (requester == nullptr || requester->awaiting_slot != dependency_slot) {
      continue;
    }
    requester->awaiting_slot = KeySlotStore::npos;
    --storage.parked_count;
    storage.evaluation_candidates.set(waiter);
    // Join the pass in progress. The order is a worklist, not a snapshot: a
    // woken instance handled only on the NEXT pass made a chain of depth D
    // take D passes to unwind, one instance each.
    storage.evaluation_order.emplace_back(requester->rank, waiter);
  }
  dependency.waiters.clear();
}

/** Park ``requester`` until ``dependency`` settles in this cycle. */
void park_on_dependency(MeshNodeStorage &storage, MeshEntry &requester,
                        std::size_t requester_slot,
                        std::size_t dependency_slot) {
  MeshEntry *dependency = storage.entries.entry_at(dependency_slot);
  if (dependency == nullptr || dependency_slot == requester_slot ||
      !storage.instance_keys->slot_live(dependency_slot) ||
      !dependency->graph.has_value()) {
    return;
  }

  requester.awaiting_slot = dependency_slot;
  dependency->waiters.push_back(requester_slot);
  ++storage.parked_count;
  storage.evaluation_candidates.reset(requester_slot);

  // Make sure what the requester waits for is handled in this pass unless it
  // is itself parked further down the dependency chain.
  if (dependency->awaiting_slot == KeySlotStore::npos) {
    storage.evaluation_candidates.set(dependency_slot);
    storage.evaluation_order.emplace_back(dependency->rank, dependency_slot);
  }
}

/** Return a recorded dependency which is not yet resolved in this cycle. */
[[nodiscard]] std::size_t dependency_to_await(
    MeshNodeStorage &storage, const MeshEntry &requester,
    DateTime evaluation_time) {
  const auto recorded = storage.dependencies.find(requester.key);
  if (recorded == storage.dependencies.end()) {
    return KeySlotStore::npos;
  }

  MeshDependencies &dependencies = recorded->second;
  dependencies.begin_cycle(evaluation_time);
  while (!dependencies.reopened.empty()) {
    const std::size_t slot = dependencies.reopened.back();
    if (slot == KeySlotStore::npos) {
      throw std::logic_error("mesh_ dependency has no live instance");
    }
    const MeshEntry *dependency = storage.instance_keys->slot_live(slot)
                                      ? storage.entries.entry_at(slot)
                                      : nullptr;
    // The requester may have dropped the dependency since. A link set aside is
    // not waited for: the dependency waits for this requester, which asks again
    // for it, or for another, when it runs.
    if (dependency != nullptr) {
      const auto it = dependencies.links.find(dependency->key);
      if (it != dependencies.links.end() && it->second.orders() &&
          !resolved_this_cycle(*dependency, evaluation_time)) {
        return slot;
      }
    }
    dependencies.reopened.pop_back();
  }
  // Links are held in insertion order and a new one goes last, so this resumes
  // where the previous check stopped.
  for (; dependencies.resolved_count < dependencies.links.size();
       ++dependencies.resolved_count) {
    const auto &[dependency_key, link] =
        dependencies.links.values()[dependencies.resolved_count];
    if (!link.orders()) { continue; } // asking again reopens it
    const std::size_t slot = storage.find_slot(dependency_key.view());
    if (slot == KeySlotStore::npos) {
      throw std::logic_error("mesh_ dependency has no live instance");
    }
    const MeshEntry *dependency = storage.entries.entry_at(slot);
    if (dependency == nullptr || !dependency->graph.has_value()) {
      throw std::logic_error("mesh_ dependency has no child graph");
    }
    if (!resolved_this_cycle(*dependency, evaluation_time)) {
      return slot;
    }
  }
  return KeySlotStore::npos;
}

/** A parked instance chosen for evaluation anyway is no longer parked. */
void unpark(MeshNodeStorage &storage, MeshEntry &entry) {
  if (entry.awaiting_slot == KeySlotStore::npos) { return; }
  entry.awaiting_slot = KeySlotStore::npos;
  --storage.parked_count;
}

/** Set ``link`` aside and have all its readers ask again in this cycle. Any of
    them may be about to leave, and the link counts only for those that stay. */
void set_aside(MeshLink &link, DateTime evaluation_time) {
  link.state = MeshLink::State::SetAside;
  link.readers.for_each([&](const NodeView &reader) {
    reader.graph().schedule_node(reader.node_index(), evaluation_time);
  });
}

/** Drop the waits of an abandoned pass. They hold within one cycle only: what
    an instance waited for then may have nothing to do now. A reader that was
    still unanswered lost the wake that would have completed its link, and its
    instance would stay without one, so it asks again now. Another reader of the
    same link may have had its answer. */
void expire_waits(MeshNodeStorage &storage, DateTime evaluation_time) {
  for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot) {
    if (MeshEntry *entry = storage.entries.entry_at(slot); entry != nullptr) {
      entry->paused = false;
      entry->awaiting_slot = KeySlotStore::npos;
      entry->waiters.clear();
      entry->unread_key_sets.clear();
    }
  }
  storage.parked_count = 0;
  storage.fresh_key_sets.clear();
  for (auto &[requester, dependencies] : storage.dependencies) {
    for (auto &[dependency, link] : dependencies.links) {
      if (link.unanswered()) {
        set_aside(link, evaluation_time);
      } else if (link.state == MeshLink::State::Ranked) {
        link.readers.for_each([&](const NodeView &reader) {
          if (mesh_subscribe_storage_of(reader).owns_output_binding) { return; }
          reader.graph().schedule_node(reader.node_index(), evaluation_time);
        });
      }
    }
  }
}

// Walks the requester's own edges. Sweeping every dependency in the mesh for
// it made removing k instances cost k times the number of dependencies.
void remove_requester_edges(MeshNodeStorage &storage,
                            const ValueView &requester) {
  auto forward = storage.dependencies.find(requester);
  if (forward == storage.dependencies.end()) { return; }
  const auto depends_on = std::move(forward->second.links);
  storage.dependencies.erase(forward);
  const Value local_requester = value_impl::graph_local_value(requester);
  for (const auto &[dependency, link] : depends_on) {
    auto it = storage.dependents.find(dependency);
    if (it == storage.dependents.end()) { continue; }
    it->second.erase(local_requester);
    if (it->second.empty()) {
      queue_graph_removal(storage, it->first.view());
      storage.dependents.erase(it);
    }
  }
}

// ---- readers of the mesh's own key set ----

/**
 * Give the key set again, in the next cycle, to each reader inside an instance
 * that had already run when its keys changed. Only that reader's input is
 * sampled, as on a rebind: ``added()`` lists every current member. The key set
 * does not tick again, so no other reader sees anything (hgraph#2334).
 *
 * The first change of a cycle looks at every registered node, which is no more
 * than the notification it sends. Later ones are silent, because the key set
 * has ticked, and look only at nodes evaluated or resumed since the last one.
 */
void publish_missed_keys(MeshNodeStorage &storage, DateTime evaluation_time) {
  auto &fresh = storage.fresh_key_sets;
  if (storage.missed_keys_time != evaluation_time) {
    storage.missed_keys_time = evaluation_time;
    fresh.resize(storage.key_set_readers.size());
    std::iota(fresh.begin(), fresh.end(), std::size_t{0});
  }
  std::erase_if(fresh, [&](std::size_t index) {
    const MeshKeySetReader reader = storage.key_set_readers[index];
    if (reader.node.data() == nullptr) { return true; }
    const NodeView node{reader.node};
    const bool unread = node.output(evaluation_time)
                            .resample_forwarding_readers(evaluation_time + MIN_TD, &node_passed_in_cycle);
    // A node still to run in this cycle reports itself when it does.
    if (!unread || !node_passed_in_cycle(node, evaluation_time)) { return true; }
    // A node restored from a checkpoint has no slot until it first runs.
    if (reader.instance_slot == KeySlotStore::npos) { return false; }
    if (MeshEntry *entry = storage.entries.entry_at(reader.instance_slot); entry != nullptr) {
      entry->unread_key_sets.push_back(index);
    }
    return true;
  });
}

/** ``view`` is about to forward the key set to its readers in this cycle. */
void note_key_set_reader(const NodeView &view, MeshKeySetStorage &node, MeshNodeStorage &mesh) {
  if (node.mesh == nullptr) {
    if (mesh.free_key_set_readers.empty()) {
      node.reader_index = mesh.key_set_readers.size();
      mesh.key_set_readers.emplace_back();
    } else {
      node.reader_index = mesh.free_key_set_readers.back();
      mesh.free_key_set_readers.pop_back();
    }
    node.mesh = &mesh;
  }
  mesh.key_set_readers[node.reader_index] =
      MeshKeySetReader{view.pointer(), mesh.evaluating_slot_plus_one - 1};
  mesh.fresh_key_sets.push_back(node.reader_index);
}

void forget_key_set_reader(MeshKeySetStorage &node) {
  if (node.mesh == nullptr) { return; }
  node.mesh->key_set_readers[node.reader_index] = {};
  node.mesh->free_key_set_readers.push_back(node.reader_index);
  node.mesh = nullptr;
}

// ---- instance lifecycle ----

void bind_instance_inputs(const NodeView &view, const MeshNodeContext &context,
                          MeshEntry &entry, DateTime evaluation_time,
                          bool sampled = false) {
  const MeshNodeSpec &spec = context.spec;
  const TSOutputView key_source = entry.key_source.bound()
                                      ? entry.key_source.view(evaluation_time)
                                      : TSOutputView{};
  runtime_detail::bind_mapped_child_inputs(
      view, entry.graph.view(), evaluation_time, spec.child, context.access,
      entry.key.view(), key_source, std::nullopt, false, sampled);
}

void bind_instance_output(const NodeView &view, const MeshNodeContext &context,
                          MeshEntry &entry, DateTime evaluation_time) {
  const MeshNodeSpec &spec = context.spec;
  const TSOutputView key_source = entry.key_source.bound()
                                      ? entry.key_source.view(evaluation_time)
                                      : TSOutputView{};
  runtime_detail::bind_mapped_child_output(
      view, entry.graph.view(), evaluation_time, spec.child.output_binding,
      context.access, entry.key.view(), key_source, spec.output_binding_mode);
}

void clear_instance_output_binding(const NodeView &view,
                                   const MeshNodeContext &context,
                                   const MeshEntry &entry,
                                   DateTime evaluation_time) {
  runtime_detail::clear_mapped_output_element_binding(
      view, evaluation_time, entry.key.view(),
      context.access.output,
      context.spec.output_binding_mode);
}

/**
 * Discard what a removed instance published under ``key``, before the key
 * returns to the output in the same cycle.
 *
 * The output dictionary keeps a removed element until the next cycle, and the
 * returning key gets it back. The new instance's terminal writes into that
 * element, so without this it would start from the stopped instance's result,
 * or leave that in place by publishing nothing. Discarding it while the key is
 * still removed keeps the removal in the cycle's delta until the new instance
 * publishes. An element that forwards to the child's own terminal was unbound
 * when the instance was removed, and holds nothing.
 */
void discard_retired_output(const MeshNodeContext &context,
                            const TSDOutputView &output, const ValueView &key,
                            DateTime evaluation_time) {
  if (context.spec.output_binding_mode !=
      MapOutputBindingMode::ChildTerminalWritesElement) {
    return;
  }
  const std::size_t slot = output.data_view().find_stored_slot(key);
  if (slot == TS_DATA_NO_CHILD_ID || output.slot_live(slot)) {
    return;
  }
  detail::invalidate_replaced_value(output.at_slot(slot).data_view(),
                                    evaluation_time,
                                    /*publish_replacement=*/true);
}

void stop_and_clear_all_instances(const NodeView &view,
                                  const MeshNodeContext &context,
                                  MeshNodeStorage &storage,
                                  DateTime evaluation_time) {
  FirstExceptionRecorder exceptions;
  if (storage.instance_keys.has_value()) {
    for (std::size_t slot = 0; slot < storage.instance_keys->slot_capacity();
         ++slot) {
      if (!storage.instance_keys->slot_live(slot)) {
        continue;
      }
      MeshEntry *entry = storage.entries.entry_at(slot);
      if (entry != nullptr) {
        exceptions.capture([&] {
          clear_instance_output_binding(view, context, *entry, evaluation_time);
        });
      }
      exceptions.capture([&] {
        storage.retire_slot(slot, evaluation_time);
      });
    }
  }
  storage.dependents.clear();
  storage.dependencies.clear();
  storage.graphs_to_remove.clear();
  storage.evaluation_candidates.reset();
  storage.evaluation_closure.reset();
  storage.parked_count = 0;
  storage.pause_dependency_slot = KeySlotStore::npos;
  storage.evaluation_order.clear();
  storage.child_schedule_queue.clear();
  storage.refresh_all_bindings = false;
  storage.max_rank = MeshNodeStorage::base_rank;
  storage.primed = false;
  storage.current_eval_key = {};
  exceptions.rethrow_if_any();
}

MeshEntry &create_instance(const NodeView &view, const MeshNodeContext &context,
                           MeshNodeStorage &storage, const ValueView &key_view,
                           int rank, DateTime evaluation_time) {
  const MeshNodeSpec &spec = context.spec;
  if (!storage.instance_keys.has_value()) {
    throw std::logic_error("mesh_ instance storage is not initialized");
  }

  // A key removed earlier in this cycle still holds its slot, with its stopped
  // graph readable until the slot is erased. A stopped graph is terminal, so
  // the key gets a new slot and a new graph rather than the old ones back.
  const bool replaces_retired =
      storage.instance_keys->find_stored_slot(key_view) != KeySlotStore::npos;
  const auto inserted = storage.instance_keys->insert_fresh(key_view);
  const std::size_t slot = inserted.slot;
  if (!inserted.inserted) {
    MeshEntry *existing = storage.entries.entry_at(slot);
    if (existing == nullptr) {
      throw std::logic_error("mesh_ live key has no instance entry");
    }
    return *existing;
  }

  auto key_rollback =
      UnwindCleanupGuard([&] { storage.retire_slot(slot, evaluation_time); });
  auto &entry = storage.entries.construct_at(
      slot, value_impl::graph_local_value(key_view));
  entry.rank = rank;
  entry.paused = true;

  auto output = view.output(evaluation_time);
  auto output_dict = output.as_dict();
  auto output_mutation = output_dict.begin_mutation(evaluation_time);

  auto rollback = UnwindCleanupGuard([&] {
    clear_instance_output_binding(view, context, entry, evaluation_time);
    if (entry.graph.has_value() && entry.graph.view().started()) {
      entry.graph.view().stop();
    }
    (void)output_mutation.erase(entry.key.view());
    storage.retire_slot(slot, evaluation_time);
  });
  key_rollback.release();

  entry.graph = spec.child.graph_builder.make_nested_graph(
      view.pointer(), storage.entries.graph_memory(slot),
      context.graph_layout);
  if (spec.key_output_schema != nullptr) {
    entry.key_source.bind(*spec.key_output_schema, entry.key, evaluation_time);
  }

  if (replaces_retired) {
    discard_retired_output(context, output_dict, key_view, evaluation_time);
  }
  (void)output_mutation[key_view];

  bind_instance_inputs(view, context, entry, evaluation_time, true);
  bind_instance_output(view, context, entry, evaluation_time);
  entry.schedule_context =
      MeshChildScheduleContext{&storage, slot};
  entry.graph.view().set_child_schedule_observer(
      [](void *raw_context, DateTime when, bool due_now) {
        auto *schedule = static_cast<MeshChildScheduleContext *>(raw_context);
        if (schedule->storage != nullptr) {
          schedule->storage->push_observed_child_schedule(when, due_now, *schedule);
        }
      },
      &entry.schedule_context);
  entry.graph.view().start(evaluation_time);
  schedule_sampled_input_consumers(entry.graph.view(), evaluation_time,
                                   spec.child.input_bindings);
  entry.graph.view().as_nested().propagate_schedule();
  add_mesh_evaluation_slot(storage, slot);
  rollback.release();

  storage.max_rank = std::max(storage.max_rank, rank);
  return entry;
}

void remove_instance(const NodeView &view, const MeshNodeContext &context,
                     MeshNodeStorage &storage, const ValueView &key_view,
                     DateTime evaluation_time) {
  const std::size_t slot = storage.find_slot(key_view);
  if (slot == KeySlotStore::npos) {
    return;
  }
  MeshEntry *entry = storage.entries.entry_at(slot);
  if (entry == nullptr) {
    throw std::logic_error("mesh_ live key has no instance entry");
  }

  clear_instance_output_binding(view, context, *entry, evaluation_time);
  wake_waiters(storage, *entry, slot);
  unpark(storage, *entry);

  auto output = view.output(evaluation_time);
  auto output_dict = output.as_dict();
  auto output_mutation = output_dict.begin_mutation(evaluation_time);
  (void)output_mutation.erase(key_view);

  remove_requester_edges(storage, key_view);
  if (auto dep_it = storage.dependents.find(key_view);
      dep_it != storage.dependents.end() && dep_it->second.empty()) {
    storage.dependents.erase(dep_it);
  }
  storage.retire_slot(slot, evaluation_time);
}

// ---- ranking ----

[[nodiscard]] bool keys_contains(const NodeView &view,
                                 const MeshNodeContext &context,
                                 const ValueView &key,
                                 DateTime evaluation_time) {
  auto keys_input = view.input(evaluation_time)
                        .indexed_child_at(context.spec.keys_input_index);
  if (!keys_input.valid()) {
    return false;
  }
  return keys_input.as_set().contains(key);
}

/** Returns whether a key was removed. */
bool process_graphs_to_remove(const NodeView &view,
                              const MeshNodeContext &context,
                              MeshNodeStorage &storage,
                              DateTime evaluation_time) {
  // Removing an instance can queue the ones it read, so repeat until nothing is
  // queued: a whole chain goes in this evaluation, not one level per call. It
  // ends because each removal takes out a live instance and queues only the keys
  // that instance depended on.
  bool removed = false;
  std::vector<Value> to_remove;
  while (!storage.graphs_to_remove.empty()) {
    to_remove.clear();
    to_remove.swap(storage.graphs_to_remove);
    for (const Value &k : to_remove) {
      auto it = storage.dependents.find(k);
      const bool has_dependents =
          it != storage.dependents.end() && !it->second.empty();
      if (!has_dependents &&
          !keys_contains(view, context, k.view(), evaluation_time)) {
        removed = storage.find_slot(k.view()) != KeySlotStore::npos || removed;
        remove_instance(view, context, storage, k.view(), evaluation_time);
      }
    }
  }
  return removed;
}

void reconcile_requested_keys(const NodeView &view,
                              const MeshNodeContext &context,
                              MeshNodeStorage &storage,
                              const TSSInputView &key_set,
                              DateTime evaluation_time) {
  std::vector<Value> removed;
  removed.reserve(storage.active_count());
  for (std::size_t slot = 0; slot < storage.instance_keys->slot_capacity();
       ++slot) {
    if (!storage.instance_keys->slot_live(slot)) {
      continue;
    }
    MeshEntry *entry = storage.entries.entry_at(slot);
    if (entry == nullptr) {
      throw std::logic_error("mesh_ live key has no instance entry");
    }
    if (key_set.contains(entry->key.view())) {
      continue;
    }

    auto it = storage.dependents.find(entry->key);
    const bool has_dependents =
        it != storage.dependents.end() && !it->second.empty();
    if (!has_dependents) {
      removed.push_back(entry->key);
    }
  }
  for (const Value &key : removed) {
    remove_instance(view, context, storage, key.view(), evaluation_time);
  }

  for (const ValueView &key : key_set.values()) {
    if (storage.find(key) == nullptr) {
      create_instance(view, context, storage, key, storage.max_rank,
                      evaluation_time);
    }
  }
  storage.primed = true;
}

/**
 * Whether ``requester``, which waits for nothing yet, would wait for itself if
 * it waited for ``dependency``. A parked instance waits for exactly one other,
 * so every deadlock is a cycle of waits, and the last wait closes it.
 *
 * Follows what the dependency waits for and, in step, what waits for the
 * requester, and stops with the shorter of the two. Following one alone would
 * cost the depth of the chain for each instance that joins its end.
 */
[[nodiscard]] bool closes_wait_cycle(const MeshNodeStorage &storage,
                                     std::size_t requester,
                                     std::size_t dependency) {
  std::vector<std::pair<std::size_t, std::size_t>> above; // slot, next waiter
  above.emplace_back(requester, 0);
  std::size_t below = dependency;
  while (true) {
    if (below == requester) { return true; }
    below = storage.entries.entry_at(below)->awaiting_slot;
    if (below == KeySlotStore::npos) { return false; }

    auto &[slot, next] = above.back();
    const auto &waiters = storage.entries.entry_at(slot)->waiters;
    if (next == waiters.size()) {
      above.pop_back();
      if (above.empty()) { return false; }
      continue;
    }
    const std::size_t waiter = waiters[next++];
    const MeshEntry *entry = storage.entries.entry_at(waiter);
    if (entry == nullptr || entry->awaiting_slot != slot) { continue; }
    if (waiter == dependency) { return true; }
    above.emplace_back(waiter, 0);
  }
}

/**
 * Break the cycle of waits that ``requester`` waiting for ``dependency`` closes.
 *
 * A link left from an earlier cycle may have to go in this one, if its
 * requester has not started. Each such link is set aside and its readers ask
 * again, so the requester runs without waiting: they all drop the link, or one
 * asks for it again and meets the cycle. With no such link the cycle is real and raises.
 * A requester with nothing due is asked too: a captured failure may have
 * dropped the wake that would have moved its link. All of them are set aside
 * together, because trying one at a time would walk the cycle once for each
 * (hgraph#2375).
 */
void break_wait_cycle(MeshNodeStorage &storage, std::size_t requester,
                      std::size_t dependency, DateTime evaluation_time) {
  const auto for_each_wait = [&](const auto &visit) {
    std::size_t waiting = requester;
    std::size_t awaited = dependency;
    do {
      MeshEntry &entry = *storage.entries.entry_at(waiting);
      const std::size_t next = storage.entries.entry_at(awaited)->awaiting_slot;
      visit(waiting, entry,
            storage.link(entry.key, storage.entries.entry_at(awaited)->key));
      waiting = awaited;
      awaited = next;
    } while (waiting != requester);
  };

  bool broken = false;
  for_each_wait([&](std::size_t slot, MeshEntry &entry, MeshLink &link) {
    if (link.state != MeshLink::State::Ranked || link.readers.empty() ||
        entry.paused || slot + 1 == storage.evaluating_slot_plus_one) {
      return;
    }
    broken = true;
    set_aside(link, evaluation_time);
    if (entry.awaiting_slot != KeySlotStore::npos) {
      unpark(storage, entry);
      storage.evaluation_candidates.set(slot);
      storage.evaluation_order.emplace_back(entry.rank, slot);
    }
  });
  if (broken) { return; }

  // What was asked for in this cycle has had its answer. It is not waited for
  // again, so a corrected link gets through in a later cycle.
  for_each_wait([](std::size_t, MeshEntry &, MeshLink &link) {
    if (link.state == MeshLink::State::Waiting) { link.state = MeshLink::State::Refused; }
  });
  throw std::runtime_error("mesh_ has a dependency cycle");
}

/**
 * Rank ``key`` above ``depends_on``, and what depends on ``key`` above it.
 *
 * Only an answered link is ranked. A requester that still waits is ranked when
 * it resumes, by which time its dependency has its place; moving it with every
 * change below it made a chain formed in one cycle cost the square of its
 * depth. ``on_stack`` holds the keys of the re-ranking in progress. It is a
 * set: scanning a list cost the depth of the recursion for every edge visited.
 */
void re_rank(MeshNodeStorage &storage, const ValueView &key,
             const ValueView &depends_on, ValueSet &on_stack) {
  MeshEntry *key_entry = storage.find(key);
  MeshEntry *dep_entry = storage.find(depends_on);
  if (key_entry == nullptr || dep_entry == nullptr) {
    return;
  }
  if (key_entry->rank > dep_entry->rank) {
    return;
  }

  key_entry->rank = dep_entry->rank + 1;
  storage.max_rank = std::max(storage.max_rank, key_entry->rank);

  const Value local_key = value_impl::graph_local_value(key);
  on_stack.insert(local_key);
  // Re-rank everything that depends on ``key``.
  if (auto it = storage.dependents.find(key); it != storage.dependents.end()) {
    for (const Value &dependent : it->second) {
      if (storage.link(dependent, local_key).state != MeshLink::State::Ranked) { continue; }
      if (on_stack.contains(dependent)) {
        throw std::runtime_error("mesh_ has a dependency cycle");
      }
      re_rank(storage, dependent.view(), key, on_stack);
    }
  }
  on_stack.erase(local_key);
}

// ---- evaluation ----

// The mesh node is the pause BOUNDARY: it resolves its instances' pauses
// internally (the settle loop) and always completes, so it returns true.
bool mesh_evaluate_impl(const void *, const NodeView &view,
                        DateTime evaluation_time) {
  if (!view.started()) {
    return true;
  }

  auto mesh_view = view.as<MeshNodeView>();
  const auto &context =
      *static_cast<const MeshNodeContext *>(mesh_view.internal_context());
  auto &storage = storage_of(view, context);
  const auto &spec = context.spec;
  auto output = view.output(evaluation_time);
  const auto runtime_key_binding =
      output.as_dict().data_view().layout().key_binding;
  initialise_mesh_storage(storage, context, runtime_key_binding);
  storage.erase_retired_before(evaluation_time);
  const bool recovering = std::exchange(storage.pass_abandoned, false);
  if (recovering) { expire_waits(storage, evaluation_time); }

  auto root_input = view.input(evaluation_time);
  auto keys_input = root_input.indexed_child_at(spec.keys_input_index);

  // 1. __keys__ key-set membership drives instance create/remove.
  if (!keys_input.valid()) {
    storage.unsubscribe_requested_keys_noexcept();
    // Only tear down what was ever published: clear() on a never-valid
    // dict would touch-VALIDATE it (the empty-tick rule), making a mesh
    // whose __keys__ never validated tick a valid empty dict at start
    // where released hgraph stays silent (issues #128/#132/#151).
    if (output.valid()) {
      auto output_dict = output.as_dict();
      auto output_mutation = output_dict.begin_mutation(evaluation_time);
      stop_and_clear_all_instances(view, context, storage, evaluation_time);
      output_mutation.clear();
    } else {
      stop_and_clear_all_instances(view, context, storage, evaluation_time);
    }
    return true;
  }

  {
    auto key_set = keys_input.as_set();
    const TSOutputHandle requested_keys_source =
        effective_output_handle(keys_input.bound_output());
    const bool source_changed =
        storage.observe_requested_keys_source(requested_keys_source);
    // A sampled key set does not name the members that left.
    if (!storage.primed || source_changed || recovering ||
        keys_input.delta_is_sampled_rebind()) {
      reconcile_requested_keys(view, context, storage, key_set,
                               evaluation_time);
    } else if (keys_input.modified()) {
      for (const ValueView &k : key_set.added()) {
        if (storage.find(k) == nullptr) {
          create_instance(view, context, storage, k, storage.max_rank,
                          evaluation_time);
        }
      }
      for (const ValueView &k : key_set.removed()) {
        auto it = storage.dependents.find(k);
        const bool has_dependents =
            it != storage.dependents.end() && !it->second.empty();
        if (!has_dependents) {
          remove_instance(view, context, storage, k, evaluation_time);
        }
      }
    }
  }

  // 2. Removals queued because a dependent went away (remove_dependency).
  static_cast<void>(process_graphs_to_remove(view, context, storage, evaluation_time));

  // 3. Settle loop (pause/resume). Only children selected by an input
  //    notification, creation, pause, or internal schedule enter the worklist.
  //    Those candidates still evaluate in dependency-rank order, and a pause
  //    can add/rank a missing dependency for the next pass.
  prepare_mesh_evaluation_candidates(view, context, storage, evaluation_time,
                                     recovering);

  const auto unsettled_detail = [&] {
    std::string detail;
    for (std::size_t slot = 0; slot < storage.instance_keys->slot_capacity();
         ++slot) {
      if (!storage.instance_keys->slot_live(slot)) {
        continue;
      }
      const MeshEntry *entry = storage.entries.entry_at(slot);
      if (entry == nullptr || !entry->graph.has_value()) {
        continue;
      }
      const auto child = entry->graph.view();
      if (entry->settled_time == evaluation_time ||
          (!entry->paused && child.next_scheduled_time() > evaluation_time)) {
        continue;
      }
      if (!detail.empty()) {
        detail.append(", ");
      }
      detail.append(entry->key.view().to_string());
      detail.append(fmt::format("[rank={}, paused={}, settled={}, next={}]",
                                entry->rank, entry->paused,
                                entry->settled_time == evaluation_time,
                                child.next_scheduled_time()
                                    .time_since_epoch()
                                    .count()));
    }
    return detail;
  };

  std::size_t guard = 0;
  while (true) {
    static_cast<void>(drain_due_mesh_schedules(storage, evaluation_time));
    // Snapshot candidate slots by rank. add_dependency can create or re-rank
    // instances mid-pass, so the next pass rematerializes this order.
    materialize_mesh_evaluation_order(storage, evaluation_time);
    bool evaluated = false;

    // A worklist, not a snapshot: an instance woken by a dependency that
    // settles, or a dependency created on demand, is appended and handled in
    // this same pass. Rank order is a heuristic that avoids needless pauses;
    // correctness rests on parking, so an appended instance out of rank order
    // merely parks and is woken in its turn. ``ranked`` is copied because the
    // worklist may reallocate while its entry is being handled.
    for (std::size_t position = 0; position < storage.evaluation_order.size(); ++position) {
      const auto ranked = storage.evaluation_order[position];
      MeshEntry *entry = storage.entries.entry_at(ranked.second);
      if (!storage.instance_keys->slot_live(ranked.second)) {
        continue;
      }
      if (entry == nullptr || !entry->graph.has_value()) {
        continue;
      }
      if (entry->settled_time == evaluation_time) {
        continue;
      } // already done this cycle
      if (entry->awaiting_slot != KeySlotStore::npos) {
        continue;
      } // parked: it runs when what it waits for settles, not before

      std::size_t awaited = dependency_to_await(storage, *entry, evaluation_time);
      while (awaited != KeySlotStore::npos &&
             closes_wait_cycle(storage, ranked.second, awaited)) {
        break_wait_cycle(storage, ranked.second, awaited, evaluation_time);
        // If its own link was set aside, it may have another to wait for.
        awaited = dependency_to_await(storage, *entry, evaluation_time);
      }
      if (awaited != KeySlotStore::npos) {
        park_on_dependency(storage, *entry, ranked.second, awaited);
        continue;
      }

      bind_instance_inputs(view, context, *entry, evaluation_time);
      bind_instance_output(view, context, *entry, evaluation_time);

      auto child = entry->graph.view();
      const DateTime child_next = child.next_scheduled_time();
      const bool due = child_next <= evaluation_time;
      if (!due && !entry->paused) {
        if (child_next != MAX_DT) {
          storage.push_pulled_child_schedule(child_next,
                                             entry->schedule_context);
        } else {
          entry->schedule_context.pulled_when = MAX_DT;
        }
        // Its dependencies are resolved and it has no work, so its current
        // output is final. Whoever waits for it can run.
        entry->quiescent_time = evaluation_time;
        // The schedule observer selects it again if it becomes due after all.
        storage.evaluation_candidates.reset(ranked.second);
        wake_waiters(storage, *entry, ranked.second);
        continue;
      }

      const ValueView entry_key = entry->key.view();
      storage.current_eval_key = entry_key.type().read_only(entry_key.data());
      auto clear_current_key = make_scope_exit(
          [&storage]() noexcept { storage.current_eval_key = {}; });
      entry->paused = false;
      storage.pause_dependency_slot = KeySlotStore::npos;
      storage.evaluating_slot_plus_one = ranked.second + 1;
      storage.fresh_key_sets.insert(storage.fresh_key_sets.end(), entry->unread_key_sets.begin(),
                                    entry->unread_key_sets.end());
      entry->unread_key_sets.clear();
      const bool completed = child.evaluate(evaluation_time);
      storage.evaluating_slot_plus_one = 0;
      if (completed) {
        entry->settled_time = evaluation_time;
        // Settled instances are skipped for the rest of the cycle, so stop
        // offering them: every later pass re-sorted and re-visited them.
        storage.evaluation_candidates.reset(ranked.second);
        wake_waiters(storage, *entry, ranked.second);
        runtime_detail::finalize_mapped_child_output(
            view, evaluation_time, spec.child.output_binding,
            context.access.output,
            entry->key.view(), &entry->output_slot);
      } else {
        entry->paused = true;
        // Park on the dependency it asked for, if that dependency is going to
        // settle this cycle; otherwise it stays a candidate and is retried.
        const std::size_t awaited = storage.pause_dependency_slot;
        MeshEntry *dependency = awaited == KeySlotStore::npos
                                    ? nullptr
                                    : storage.entries.entry_at(awaited);
        if (dependency != nullptr && awaited != ranked.second &&
            storage.instance_keys->slot_live(awaited) &&
            dependency->graph.has_value() &&
            dependency->settled_time != evaluation_time) {
          park_on_dependency(storage, *entry, ranked.second, awaited);
        }
      } // a dependency was created / ranked; re-scan
      storage.pause_dependency_slot = KeySlotStore::npos;
      evaluated = true;

      if (const DateTime next = child.next_scheduled_time();
          next != MAX_DT && next > evaluation_time) {
        storage.push_pulled_child_schedule(next, entry->schedule_context);
      } else {
        entry->schedule_context.pulled_when = MAX_DT;
      }
    }

    if (++guard > storage.active_count() + 64) {
      throw std::runtime_error(fmt::format(
          "mesh_ failed to settle within the cycle: {}", unsettled_detail()));
    }

    // Output propagation or an input rebind may have scheduled another child
    // while this rank snapshot was being processed. Pull those callbacks into
    // the next pass even when no prior candidate evaluated.
    const bool added_during_pass =
        drain_due_mesh_schedules(storage, evaluation_time);
    if (!evaluated && !added_during_pass) {
      if (storage.parked_count != 0 || storage.graphs_to_remove.empty()) { break; }
      // The instances have settled, so an unreferenced one can go. An instance
      // that has not run in this cycle still can, and sees the key leave.
      if (!process_graphs_to_remove(view, context, storage, evaluation_time)) { break; }
      publish_missed_keys(storage, evaluation_time);
    }
  }
  // Nothing is left to evaluate. An instance still parked is waiting for a
  // dependency that never settled -- the failure the pass guard used to reach
  // by retrying it until the guard tripped.
  if (storage.parked_count != 0) {
    throw std::runtime_error(fmt::format(
        "mesh_ failed to settle within the cycle: {}", unsettled_detail()));
  }
  storage.current_eval_key = {};
  storage.fresh_key_sets.clear();
  storage.evaluation_candidates.reset();
  storage.evaluation_order.clear();
  storage.refresh_all_bindings = false;

  // Current-cycle observer callbacks can arrive after the queue was drained at
  // the start of a pass (for example while a new child samples valid config).
  // Purge them before returning. Child deadlines are tracked by the graph.
  static_cast<void>(drain_due_mesh_schedules(storage, evaluation_time));
  storage.evaluation_candidates.reset();
  return true;
}

void mesh_pass_abandoned(const NodeView &view) noexcept {
  MemoryUtils::cast<MeshNodeStorage>(view.as<MeshNodeView>().internal_storage())
      ->pass_abandoned = true;
}

// ---- mesh_subscribe node (inside an instance: mesh_(func)[item]) ----
//
// Simplified shape: the only wired input is ``item`` (the requested key). The
// mesh's own TSD output (``self``) and the requester's key (``my_key``) come
// from the enclosing mesh node via the ``parent_node()`` walk at runtime, not
// from boundary inputs. The node "takes a key and returns the element type":
// it forwards ``self[item]`` to its output, pausing (returning false) until the
// dependency is created, ranked below the requester, and evaluated this cycle.
constexpr std::size_t subscribe_item_field =
    0; // TS<K> (active) — the requested key
constexpr std::size_t subscribe_value_field =
    1; // OUT — seeded with nothing<OUT>, rebound at
       // runtime to self[item] (reads it + makes us
       // reactive to the sibling's ticks)
constexpr std::size_t key_set_value_field =
    0; // TSS<K> seeded with nothing<TSS<K>>, rebound to
       // self.key_set() for scheduling.

[[nodiscard]] std::optional<MeshNodeView>
resolve_mesh_node(const NodeView &view) {
  GraphView graph = view.graph();
  while (graph.is_nested()) {
    NodeView parent = graph.as_nested().parent_node();
    if (parent.is<MeshNodeView>()) {
      return parent.as<MeshNodeView>();
    }
    if (!parent.valid()) {
      break;
    }
    graph = parent.graph();
  }
  return std::nullopt;
}

void forget_subscribe_dependency(MeshSubscribeStorage &storage) noexcept {
  storage.requester = Value{};
  storage.dependency = Value{};
  storage.has_dependency = false;
}

void remove_subscribe_dependency(const NodeView &view,
                                 MeshSubscribeStorage &storage) {
  if (!storage.has_dependency) {
    return;
  }
  if (std::optional<MeshNodeView> mesh = resolve_mesh_node(view);
      mesh.has_value()) {
    mesh->remove_dependency(storage.requester.view(),
                            storage.dependency.view(), view);
  }
  forget_subscribe_dependency(storage);
}

void unbind_subscribe_value_input(const NodeView &view,
                                  DateTime evaluation_time) {
  if (!view.has_input()) {
    return;
  }
  auto input = view.input(evaluation_time);
  auto bundle = input.as_bundle();
  auto value = bundle.at(subscribe_value_field);
  if (value.is_bindable() && value.bound()) {
    value.unbind_output();
  }
}

void passivate_subscribe_value_input(const NodeView &view,
                                     DateTime evaluation_time) {
  if (!view.has_input()) {
    return;
  }
  auto input = view.input(evaluation_time);
  auto bundle = input.as_bundle();
  auto value = bundle.at(subscribe_value_field);
  if (value.active()) {
    value.make_passive();
  }
}

void clear_subscribe_output(const NodeView &view, MeshSubscribeStorage &storage,
                            DateTime evaluation_time) {
  if (!view.has_output()) {
    return;
  }
  auto output = view.output(evaluation_time);
  if (storage.owns_output_binding) {
    static_cast<void>(clear_forwarding_output_tree(std::move(output)));
  }
  storage.owns_output_binding = false;
}

void clear_subscribe_runtime_links(const NodeView &view,
                                   MeshSubscribeStorage &storage,
                                   DateTime evaluation_time) {
  unbind_subscribe_value_input(view, evaluation_time);
  clear_subscribe_output(view, storage, evaluation_time);
}

[[nodiscard]] bool
same_subscribe_dependency(const MeshSubscribeStorage &storage,
                          const ValueView &requester,
                          const ValueView &dependency) {
  return storage.has_dependency && storage.requester.has_value() &&
         storage.dependency.has_value() &&
         storage.requester.equals(requester) &&
         storage.dependency.equals(dependency);
}

void publish_subscribe_source(const NodeView &view,
                              MeshSubscribeStorage &storage,
                              const TSOutputView &source,
                              DateTime evaluation_time) {
  auto output = view.output(evaluation_time);
  bool changed = false;
  if (source.bound()) {
    changed =
        bind_forwarding_output_tree_to_source(output.borrowed_ref(), source);
    storage.owns_output_binding = true;
  } else {
    changed = clear_forwarding_output_tree(output.borrowed_ref());
    storage.owns_output_binding = false;
  }

  if (source.bound() && source.valid() && changed) {
    output.begin_mutation(evaluation_time).mark_modified();
  }
}

void passivate_key_set_value_input(const NodeView &view,
                                   DateTime evaluation_time) {
  if (!view.has_input()) {
    return;
  }
  auto input = view.input(evaluation_time);
  auto bundle = input.as_bundle();
  auto value = bundle.at(key_set_value_field);
  if (value.active()) {
    value.make_passive();
  }
}

void publish_key_set_source(const NodeView &view, MeshKeySetStorage &storage,
                            const TSOutputView &source,
                            DateTime evaluation_time) {
  auto output = view.output(evaluation_time);
  if (!output.forwarding()) {
    throw std::logic_error("mesh_key_set output must be a forwarding endpoint");
  }

  const TSOutputHandle before = output.forwarding_target();
  if (source.bound()) {
    bind_forwarding_output_to_source(output, source);
    storage.owns_output_binding = output.forwarding_bound();
  } else if (output.forwarding_bound()) {
    output.clear_forwarding_target();
    storage.owns_output_binding = false;
  }

  if (source.bound() && source.valid() &&
      !output.forwarding_target().same_as(before)) {
    output.begin_mutation(evaluation_time).mark_modified();
  }
}

bool mesh_key_set_evaluate_impl(const void *, const NodeView &view,
                                DateTime evaluation_time) {
  if (!view.started()) {
    return true;
  }

  auto &storage = mesh_key_set_storage_of(view);
  std::optional<MeshNodeView> mesh = resolve_mesh_node(view);
  if (!mesh.has_value()) {
    throw std::logic_error(
        "mesh_key_set: not evaluated inside a mesh instance");
  }

  auto input = view.input(evaluation_time);
  auto bundle = input.as_bundle();
  auto self = mesh->node().output(evaluation_time);
  auto source = self.as_dict().key_set();
  bind_input_to_source(bundle.at(key_set_value_field), source);
  publish_key_set_source(view, storage, source, evaluation_time);
  note_key_set_reader(view, storage, *MemoryUtils::cast<MeshNodeStorage>(mesh->internal_storage()));
  return true;
}

bool mesh_subscribe_evaluate_impl(const void *, const NodeView &view,
                                  DateTime evaluation_time) {
  if (!view.started()) {
    return true;
  }

  auto input = view.input(evaluation_time);
  auto bundle = input.as_bundle();
  auto item_in = bundle.at(subscribe_item_field);
  auto &storage = mesh_subscribe_storage_of(view);
  if (!item_in.valid()) {
    remove_subscribe_dependency(view, storage);
    clear_subscribe_runtime_links(view, storage, evaluation_time);
    return true;
  }

  std::optional<MeshNodeView> mesh = resolve_mesh_node(view);
  if (!mesh.has_value()) {
    throw std::logic_error(
        "mesh_subscribe: not evaluated inside a mesh instance");
  }

  const ValueView my_key = mesh->current_key();
  const Value item = value_impl::graph_local_value(item_in.value());
  if (!my_key.has_value()) {
    remove_subscribe_dependency(view, storage);
    clear_subscribe_runtime_links(view, storage, evaluation_time);
    return true;
  }

  if (!same_subscribe_dependency(storage, my_key, item.view())) {
    remove_subscribe_dependency(view, storage);
    clear_subscribe_runtime_links(view, storage, evaluation_time);
    storage.requester = value_impl::graph_local_value(my_key);
    storage.dependency = item;
    storage.has_dependency = true;
  }

  // Register the dependency (creating / ranking the target on demand). If the
  // target is not yet available this cycle, PAUSE: the mesh resolves it in rank
  // order and re-evaluates this instance to resume from here.
  if (!mesh->add_dependency(my_key, item.view(), view)) {
    return false;
  }

  // Available — (re)bind our dynamic ``value`` input to self[item] so we
  // forward it AND become reactive to its future ticks (a sibling tick
  // reschedules us via the input notification). Binding is idempotent when
  // already pointed at it.
  auto self = mesh->node().output(evaluation_time);
  auto dict = self.as_dict();
  if (dict.contains(item.view())) {
    auto source = dict.at(item.view());
    bind_input_to_source(bundle.at(subscribe_value_field), source);
    publish_subscribe_source(view, storage, source, evaluation_time);
  } else {
    clear_subscribe_runtime_links(view, storage, evaluation_time);
  }
  return true;
}

void mesh_subscribe_stop(const NodeView &view, DateTime evaluation_time) {
  auto &storage = mesh_subscribe_storage_of(view);
  remove_subscribe_dependency(view, storage);
  passivate_subscribe_value_input(view, evaluation_time);
  storage.owns_output_binding = false;
}

void mesh_key_set_stop(const NodeView &view, DateTime evaluation_time) {
  auto &storage = mesh_key_set_storage_of(view);
  passivate_key_set_value_input(view, evaluation_time);
  forget_key_set_reader(storage);
  storage.owns_output_binding = false;
}

// Checkpoint payloads contain only portable integers and child-owned keys.
// Slots name mesh instances, never process addresses. The owner recreates all
// instance storage before a child restores its cross-instance subscriptions.
[[nodiscard]] Value mesh_checkpoint_numbers(const std::vector<Int> &numbers) {
  ListBuilder builder{ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta())};
  for (Int number : numbers) { builder.push_back(Value{number}); }
  return builder.build();
}

class MeshCheckpointReader {
public:
  explicit MeshCheckpointReader(const Value &payload)
      : values_(payload.view().as_list()) {}

  [[nodiscard]] std::size_t next() {
    if (position_ == values_.size()) {
      throw std::invalid_argument("component checkpoint: truncated mesh state");
    }
    const Int value = values_.at(position_++).checked_as<Int>();
    if (value < 0 || static_cast<std::uint64_t>(value) >
                         std::numeric_limits<std::size_t>::max()) {
      throw std::invalid_argument("component checkpoint: invalid mesh state index");
    }
    return static_cast<std::size_t>(value);
  }

  [[nodiscard]] std::size_t remaining() const { return values_.size() - position_; }
  void finish() const {
    if (remaining() != 0) {
      throw std::invalid_argument("component checkpoint: unexpected mesh state fields");
    }
  }

private:
  ListView values_;
  std::size_t position_{0};
};

void validate_mesh_checkpoint_mode(const MeshNodeContext &context) {
  if (context.spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement) {
    throw std::invalid_argument(
        "component checkpoint: mesh requires a computed child terminal with owned output");
  }
}

[[nodiscard]] std::string mesh_checkpoint_signature(const NodeBuilder &builder) {
  const auto &context = *static_cast<const MeshNodeContext *>(
      builder.type().ops_ref().extended_view_context);
  validate_mesh_checkpoint_mode(context);
  const auto &spec = context.spec;
  manifest::CanonicalWriter writer;
  writer.varint(1);
  writer.varint(static_cast<std::uint8_t>(spec.output_binding_mode));
  writer.varint(spec.keys_input_index);
  writer.varint(spec.key_output_schema != nullptr);
  writer.varint(spec.args.size());
  for (const auto &arg : spec.args) {
    writer.varint(static_cast<std::uint8_t>(arg.kind));
    writer.varint(arg.outer_index);
  }
  writer.varint(spec.multiplexed_inputs.size());
  for (auto index : spec.multiplexed_inputs) { writer.varint(index); }
  node_checkpoint_detail::append_input_bindings(writer, spec.child.graph_builder, spec.child.input_bindings);
  const auto &bytes = writer.bytes();
  return {reinterpret_cast<const char *>(bytes.data()), bytes.size()};
}

[[nodiscard]] NodeCheckpointState capture_mesh_checkpoint(
    const NodeView &view, const CaptureGraphCheckpoint &capture_graph) {
  auto mesh = view.as<MeshNodeView>();
  const auto &context = *static_cast<const MeshNodeContext *>(mesh.internal_context());
  const auto &storage = *MemoryUtils::cast<const MeshNodeStorage>(mesh.internal_storage());
  validate_mesh_checkpoint_mode(context);
  if (!storage.current_eval_key.is_unbound()) {
    throw std::logic_error("component checkpoint: mesh evaluation is incomplete");
  }
  NodeCheckpointState result;
  const auto capacity = storage.instance_keys ? storage.instance_keys->slot_capacity() : 0;
  const auto free = storage.instance_keys ? storage.instance_keys->checkpoint_free_slots()
                                          : std::vector<std::size_t>{};
  std::vector<Int> state{1, storage.primed ? 1 : 0,
                         static_cast<Int>(capacity), storage.max_rank,
                         static_cast<Int>(free.size())};
  for (auto slot : free) { state.push_back(static_cast<Int>(slot)); }
  state.push_back(static_cast<Int>(storage.active_count()));
  for (std::size_t slot = 0; slot < capacity; ++slot) {
    if (!storage.instance_keys->slot_live(slot)) { continue; }
    const auto *entry = storage.entries.entry_at(slot);
    if (!entry || !entry->graph.has_value() || !entry->graph.view().started() ||
        entry->paused || entry->graph.view().failed_node().valid()) {
      throw std::logic_error("component checkpoint: mesh child evaluation is incomplete");
    }
    if (!capture_graph) {
      throw std::logic_error("component checkpoint: mesh requires child capture");
    }
    state.push_back(entry->rank);
    ChildGraphCheckpoint child;
    child.slot = slot;
    child.key = Value{entry->key.view()};
    if (entry->key_source.bound()) {
      child.key_last_modified_time = entry->key_source.view(view.graph().evaluation_time()).last_modified_time();
    }
    child.graph = capture_graph(entry->graph.view());
    if (!child.graph) { throw std::logic_error("component checkpoint: missing mesh child image"); }
    result.children.push_back(std::move(child));
  }
  std::vector<std::pair<std::size_t, std::size_t>> edges;
  for (const auto &[dependency, requesters] : storage.dependents) {
    for (const auto &requester : requesters) {
      const auto dependency_slot = storage.find_slot(dependency.view());
      const auto requester_slot = storage.find_slot(requester.view());
      if (dependency_slot == KeySlotStore::npos || requester_slot == KeySlotStore::npos) {
        throw std::logic_error("component checkpoint: mesh dependency has no live instance");
      }
      edges.emplace_back(dependency_slot, requester_slot);
    }
  }
  std::sort(edges.begin(), edges.end());
  state.push_back(static_cast<Int>(edges.size()));
  for (auto [dependency, requester] : edges) {
    state.push_back(static_cast<Int>(dependency));
    state.push_back(static_cast<Int>(requester));
  }
  std::vector<std::size_t> pending;
  for (const auto &key : storage.graphs_to_remove) {
    const auto slot = storage.find_slot(key.view());
    if (slot != KeySlotStore::npos) { pending.push_back(slot); }
  }
  state.push_back(static_cast<Int>(pending.size()));
  for (auto slot : pending) { state.push_back(static_cast<Int>(slot)); }
  result.payload = mesh_checkpoint_numbers(state);
  return result;
}

void prepare_mesh_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                             DateTime time, const PrepareGraphCheckpoint &prepare_graph) {
  auto mesh = view.as<MeshNodeView>();
  const auto &context = *static_cast<const MeshNodeContext *>(mesh.internal_context());
  auto &storage = *MemoryUtils::cast<MeshNodeStorage>(mesh.internal_storage());
  validate_mesh_checkpoint_mode(context);
  if (!image.endpoints.empty()) {
    throw std::invalid_argument("component checkpoint: unexpected mesh-owned endpoints");
  }
  if (storage.instance_keys || storage.entries.has_entries() || storage.primed) {
    throw std::logic_error("component checkpoint: mesh restore requires a fresh instance");
  }
  MeshCheckpointReader reader{image.payload};
  if (reader.next() != 1) { throw std::invalid_argument("component checkpoint: unknown mesh state version"); }
  const auto primed = reader.next();
  const auto capacity = reader.next();
  const auto max_rank = reader.next();
  const auto free_count = reader.next();
  if (primed > 1 || max_rank > static_cast<std::size_t>(std::numeric_limits<int>::max()) ||
      free_count > reader.remaining() || capacity < image.children.size() ||
      free_count != capacity - image.children.size() || (!primed && !image.children.empty())) {
    throw std::invalid_argument("component checkpoint: inconsistent mesh membership state");
  }
  std::vector<std::size_t> free;
  free.reserve(free_count);
  for (std::size_t i = 0; i < free_count; ++i) { free.push_back(reader.next()); }
  if (reader.next() != image.children.size()) {
    throw std::invalid_argument("component checkpoint: mesh child count differs");
  }
  auto output = view.output(time);
  auto dict = output.as_dict();
  const auto key_binding = dict.data_view().layout().key_binding;
  KeySlotStore validated_keys{key_binding};
  std::vector<int> ranks(capacity, -1);
  std::vector<std::size_t> live_slots;
  live_slots.reserve(image.children.size());
  for (const auto &child : image.children) {
    const auto rank = reader.next();
    if (child.slot >= capacity || ranks[child.slot] != -1 || !child.key.has_value() ||
        !child.graph || rank > max_rank || !dict.contains(child.key.view()) ||
        (context.spec.key_output_schema && child.key_last_modified_time == MIN_DT)) {
      throw std::invalid_argument("component checkpoint: mesh child slot, key or rank is inconsistent");
    }
    live_slots.push_back(child.slot);
    ranks[child.slot] = static_cast<int>(rank);
  }
  validated_keys.prepare_checkpoint_restore(live_slots, free);
  for (const auto &child : image.children) { validated_keys.restore_key_at_slot(child.slot, child.key.view()); }
  validated_keys.restore_free_slots(free);
  if (dict.size() != image.children.size()) {
    throw std::invalid_argument("component checkpoint: mesh output membership differs");
  }
  const auto edge_count = reader.next();
  if (edge_count > reader.remaining() / 2) {
    throw std::invalid_argument("component checkpoint: truncated mesh dependencies");
  }
  std::vector<std::pair<std::size_t, std::size_t>> edges;
  for (std::size_t i = 0; i < edge_count; ++i) {
    const auto dependency = reader.next();
    const auto requester = reader.next();
    if (dependency >= capacity || requester >= capacity || ranks[dependency] < 0 ||
        ranks[requester] <= ranks[dependency] ||
        (!edges.empty() && edges.back() >= std::pair{dependency, requester})) {
      throw std::invalid_argument("component checkpoint: invalid mesh dependency ranks");
    }
    edges.emplace_back(dependency, requester);
  }
  const auto pending_count = reader.next();
  if (pending_count > reader.remaining()) {
    throw std::invalid_argument("component checkpoint: truncated mesh removals");
  }
  std::vector<std::size_t> pending;
  for (std::size_t i = 0; i < pending_count; ++i) {
    const auto slot = reader.next();
    if (slot >= capacity || ranks[slot] < 0) {
      throw std::invalid_argument("component checkpoint: invalid pending mesh removal");
    }
    pending.push_back(slot);
  }
  reader.finish();
  if (!image.children.empty() && !prepare_graph) {
    throw std::logic_error("component checkpoint: mesh requires child restore");
  }
  initialise_mesh_storage(storage, context, key_binding);
  storage.instance_keys->prepare_checkpoint_restore(live_slots, free);
  for (const auto &child : image.children) {
    storage.instance_keys->restore_key_at_slot(child.slot, child.key.view());
    auto &entry = storage.entries.construct_at(child.slot, value_impl::graph_local_value(child.key.view()));
    entry.rank = ranks[child.slot];
    entry.graph = context.spec.child.graph_builder.make_nested_graph(
        view.pointer(), storage.entries.graph_memory(child.slot), context.graph_layout);
    if (context.spec.key_output_schema) {
      entry.key_source.bind(*context.spec.key_output_schema, entry.key, child.key_last_modified_time);
    }
    const auto key_source = entry.key_source.bound() ? entry.key_source.view(time) : TSOutputView{};
    runtime_detail::bind_mapped_child_output(view, entry.graph.view(), time, context.spec.child.output_binding,
        context.access, entry.key.view(), key_source, context.spec.output_binding_mode, true);
    entry.schedule_context = MeshChildScheduleContext{&storage, child.slot};
    entry.graph.view().set_child_schedule_observer(
        [](void *raw, DateTime when, bool due_now) {
          auto &schedule = *static_cast<MeshChildScheduleContext *>(raw);
          schedule.storage->push_observed_child_schedule(when, due_now, schedule);
        }, &entry.schedule_context);
  }
  storage.instance_keys->restore_free_slots(free);
  for (auto [dependency, requester] : edges) {
    storage.add_edge(storage.entries.entry_at(dependency)->key,
                     storage.entries.entry_at(requester)->key).state = MeshLink::State::Ranked;
  }
  for (auto slot : pending) { storage.graphs_to_remove.push_back(storage.entries.entry_at(slot)->key); }
  storage.max_rank = static_cast<int>(max_rank);
  storage.primed = primed != 0;
  // All aliases and instance slots now exist. Restore dependency providers
  // before consumers, without evaluating any historical input.
  std::vector<const ChildGraphCheckpoint *> order;
  for (const auto &child : image.children) { order.push_back(&child); }
  std::sort(order.begin(), order.end(), [&](const auto *lhs, const auto *rhs) {
    return std::pair{ranks[lhs->slot], lhs->slot} < std::pair{ranks[rhs->slot], rhs->slot};
  });
  for (const auto *child : order) {
    prepare_graph(storage.entries.entry_at(child->slot)->graph.view(), *child->graph, time);
  }
}

std::vector<std::size_t> restored_mesh_order(const MeshNodeStorage &storage) {
  std::vector<std::size_t> slots;
  for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
    if (storage.entries.entry_at(slot) != nullptr) { slots.push_back(slot); }
  std::sort(slots.begin(), slots.end(), [&](const auto lhs, const auto rhs) {
    return std::pair{storage.entries.entry_at(lhs)->rank, lhs} <
           std::pair{storage.entries.entry_at(rhs)->rank, rhs};
  });
  return slots;
}

void restore_mesh_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                             DateTime time, const RestoreGraphCheckpoint &restore_graph) {
  const auto typed = view.as<MeshNodeView>();
  const auto &context = *static_cast<const MeshNodeContext *>(typed.internal_context());
  auto &storage = *MemoryUtils::cast<MeshNodeStorage>(typed.internal_storage());
  auto root_input = view.input(time);
  auto keys_input = root_input.indexed_child_at(context.spec.keys_input_index);
  if (storage.primed && !keys_input.valid())
    throw std::invalid_argument("component checkpoint: restored requested mesh keys are invalid");
  if (storage.primed && keys_input.valid()) {
    const auto requested_keys = keys_input.as_set().values();
    for (const auto key : requested_keys)
      if (!storage.instance_keys->contains(key))
        throw std::invalid_argument("component checkpoint: requested mesh key has no child");
  }
  static_cast<void>(update_mesh_source_handles(root_input.borrowed_ref(), storage,
                                               context.spec.keys_input_index));
  if (keys_input.valid())
    static_cast<void>(storage.observe_requested_keys_source(effective_output_handle(keys_input.bound_output())));
  for (const auto &child : image.children) {
    auto &entry = *storage.entries.entry_at(child.slot);
    const auto key_source = entry.key_source.bound() ? entry.key_source.view(time) : TSOutputView{};
    runtime_detail::bind_mapped_child_inputs(view, entry.graph.view(), time, context.spec.child,
        context.access, entry.key.view(), key_source, std::nullopt, true, false);
  }
  // Sort references to the saved children once. Looking up each sorted slot
  // again in the saved vector made this cold path quadratic in mesh size.
  std::vector<const ChildGraphCheckpoint *> order;
  order.reserve(image.children.size());
  for (const auto &child : image.children) { order.push_back(&child); }
  std::sort(order.begin(), order.end(), [&](const auto *lhs, const auto *rhs) {
    return std::pair{storage.entries.entry_at(lhs->slot)->rank, lhs->slot} <
           std::pair{storage.entries.entry_at(rhs->slot)->rank, rhs->slot};
  });
  for (const auto *child : order) {
    restore_graph(storage.entries.entry_at(child->slot)->graph.view(), *child->graph, time);
  }
}

void start_restored_mesh(const NodeView &view, DateTime time) {
  auto &storage = *MemoryUtils::cast<MeshNodeStorage>(view.as<MeshNodeView>().internal_storage());
  for (const auto slot : restored_mesh_order(storage))
    storage.entries.entry_at(slot)->graph.view().start(time);
  storage.child_schedule_queue.clear();
  storage.evaluation_candidates.reset();
  for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot) {
    auto *entry = storage.entries.entry_at(slot);
    if (entry == nullptr) { continue; }
    const auto next = entry->graph.view().next_scheduled_time();
    entry->graph.view().as_nested().propagate_schedule();
    if (next <= time) { storage.evaluation_candidates.set(slot); }
    else if (next != MAX_DT) { storage.push_pulled_child_schedule(next, entry->schedule_context); }
  }
}

// What the restored start found still to do: a child with work due now, or the
// earliest one queued. A transient sink is outside even a whole image, so it
// starts fresh in a restored child and its start-time alarm is live work.
[[nodiscard]] DateTime live_mesh_schedule(const NodeView &view) {
  const auto &storage = *MemoryUtils::cast<MeshNodeStorage>(view.as<MeshNodeView>().internal_storage());
  if (storage.evaluation_candidates.any()) { return MIN_DT; }
  return storage.child_schedule_queue.empty() ? MAX_DT : storage.child_schedule_queue.front().when;
}

void visit_mesh_checkpoint_endpoints(const NodeView &view, const VisitCheckpointEndpoint &visit) {
  const auto &storage = *MemoryUtils::cast<MeshNodeStorage>(view.as<MeshNodeView>().internal_storage());
  for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
    if (const auto *entry = storage.entries.entry_at(slot); entry != nullptr && entry->key_source.bound())
      visit(slot, entry->key_source.view(MIN_DT).handle());
}

[[nodiscard]] const NodeCheckpointOps &mesh_checkpoint_ops() noexcept {
  static const NodeCheckpointOps ops{
      .supported = true,
      .capture_impl = &capture_mesh_checkpoint,
      .prepare_restore_impl = &prepare_mesh_checkpoint,
      .restore_impl = &restore_mesh_checkpoint,
      .start_restored_impl = &start_restored_mesh,
      .live_schedule_impl = &live_mesh_schedule,
      .visit_endpoints_impl = &visit_mesh_checkpoint_endpoints,
      .signature_impl = &mesh_checkpoint_signature,
  };
  return ops;
}

[[nodiscard]] NodeCheckpointState capture_mesh_subscribe_checkpoint(
    const NodeView &view, const CaptureGraphCheckpoint &) {
  const auto &storage = mesh_subscribe_storage_of(view);
  NodeCheckpointState image;
  image.endpoints.push_back(view.output(view.graph().evaluation_time()).checkpoint_forwarding());
  if (!storage.has_dependency) { image.payload = mesh_checkpoint_numbers({0}); return image; }
  const auto mesh = resolve_mesh_node(view);
  if (!mesh) { throw std::logic_error("component checkpoint: mesh subscription has no owner"); }
  const auto &owner = *MemoryUtils::cast<const MeshNodeStorage>(mesh->internal_storage());
  const auto requester = owner.find_slot(storage.requester.view());
  const auto dependency = owner.find_slot(storage.dependency.view());
  if (requester == KeySlotStore::npos || dependency == KeySlotStore::npos) {
    throw std::logic_error("component checkpoint: mesh subscription has no live instance");
  }
  image.payload = mesh_checkpoint_numbers({1, static_cast<Int>(requester), static_cast<Int>(dependency)});
  return image;
}

void restore_mesh_subscribe_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                       DateTime time, const RestoreGraphCheckpoint &) {
  auto &storage = mesh_subscribe_storage_of(view);
  if (image.endpoints.size() != 1 || !image.children.empty()) {
    throw std::invalid_argument("component checkpoint: invalid mesh subscription endpoints");
  }
  auto output = view.output(time);
  output.validate_checkpoint_forwarding(image.endpoints.front());
  MeshCheckpointReader reader{image.payload};
  const auto present = reader.next();
  if (present == 0) {
    reader.finish();
    output.restore_checkpoint_forwarding(TSOutputView{}, image.endpoints.front());
    return;
  }
  if (present != 1) { throw std::invalid_argument("component checkpoint: invalid mesh subscription"); }
  const auto requester_slot = reader.next();
  const auto dependency_slot = reader.next();
  reader.finish();
  const auto mesh = resolve_mesh_node(view);
  if (!mesh) { throw std::logic_error("component checkpoint: mesh subscription has no owner"); }
  auto &owner = *MemoryUtils::cast<MeshNodeStorage>(mesh->internal_storage());
  const auto *requester = owner.entries.entry_at(requester_slot);
  const auto *dependency = owner.entries.entry_at(dependency_slot);
  if (!requester || !dependency) {
    throw std::invalid_argument("component checkpoint: missing mesh subscription instance");
  }
  auto requester_graph = view.graph();
  while (requester_graph.is_nested() &&
         requester_graph.as_nested().parent_node().data() != mesh->node().data()) {
    requester_graph = requester_graph.as_nested().parent_node().graph();
  }
  if (requester_graph.data() != requester->graph.view().data()) {
    throw std::invalid_argument("component checkpoint: mesh subscription requester differs");
  }
  const auto edge = owner.dependents.find(dependency->key);
  if (edge == owner.dependents.end() || !edge->second.contains(requester->key)) {
    throw std::invalid_argument("component checkpoint: mesh subscription dependency differs");
  }
  owner.link(requester->key, dependency->key).readers.insert(view.pointer());
  storage.requester = requester->key;
  storage.dependency = dependency->key;
  storage.has_dependency = true;
  auto self = mesh->node().output(time);
  auto source = self.as_dict().at(dependency->key.view());
  auto input = view.input(time);
  auto bundle = input.as_bundle();
  rebind_input_to_source_silent(bundle.at(subscribe_value_field), source);
  output.restore_checkpoint_forwarding(source, image.endpoints.front());
  storage.owns_output_binding = true;
}

[[nodiscard]] const NodeCheckpointOps &mesh_subscribe_checkpoint_ops() noexcept {
  static const NodeCheckpointOps ops{
      .supported = true,
      .captures_output = false,
      .capture_impl = &capture_mesh_subscribe_checkpoint,
      .restore_impl = &restore_mesh_subscribe_checkpoint,
  };
  return ops;
}

[[nodiscard]] NodeCheckpointState capture_mesh_key_set_checkpoint(
    const NodeView &view, const CaptureGraphCheckpoint &) {
  NodeCheckpointState image;
  image.payload = Value{mesh_key_set_storage_of(view).owns_output_binding};
  image.endpoints.push_back(view.output(view.graph().evaluation_time()).checkpoint_forwarding());
  return image;
}

void restore_mesh_key_set_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                     DateTime time, const RestoreGraphCheckpoint &) {
  if (image.endpoints.size() != 1 || !image.children.empty()) {
    throw std::invalid_argument("component checkpoint: invalid mesh key-set endpoints");
  }
  auto output = view.output(time);
  output.validate_checkpoint_forwarding(image.endpoints.front());
  if (!image.payload.view().checked_as<Bool>()) {
    output.restore_checkpoint_forwarding(TSOutputView{}, image.endpoints.front());
    return;
  }
  const auto mesh = resolve_mesh_node(view);
  if (!mesh) { throw std::logic_error("component checkpoint: mesh key set has no owner"); }
  auto self = mesh->node().output(time);
  auto source = self.as_dict().key_set();
  auto input = view.input(time);
  auto bundle = input.as_bundle();
  rebind_input_to_source_silent(bundle.at(key_set_value_field), source);
  output.restore_checkpoint_forwarding(source, image.endpoints.front());
  auto &storage = mesh_key_set_storage_of(view);
  note_key_set_reader(view, storage, *MemoryUtils::cast<MeshNodeStorage>(mesh->internal_storage()));
  storage.owns_output_binding = true;
}

[[nodiscard]] const NodeCheckpointOps &mesh_key_set_checkpoint_ops() noexcept {
  static const NodeCheckpointOps ops{
      .supported = true,
      .captures_output = false,
      .capture_impl = &capture_mesh_key_set_checkpoint,
      .restore_impl = &restore_mesh_key_set_checkpoint,
  };
  return ops;
}

void mesh_node_stop(const NodeView &view, DateTime evaluation_time) {
  auto mesh_view = view.as<MeshNodeView>();
  auto &storage = storage_of(view, *static_cast<const MeshNodeContext *>(
                                       mesh_view.internal_context()));

  // Release the upstream subscription while its source is still alive. The
  // owning map can retain this stopped graph until a later slot erase, after
  // the source has already been detached or replaced.
  storage.unsubscribe_requested_keys_noexcept();

  auto output = view.output(evaluation_time);
  auto output_dict = output.as_dict();
  auto output_mutation = output_dict.begin_mutation(evaluation_time);

  FirstExceptionRecorder exceptions;
  exceptions.capture([&] {
    stop_and_clear_all_instances(
        view, *static_cast<const MeshNodeContext *>(mesh_view.internal_context()),
        storage, evaluation_time);
  });
  exceptions.capture([&] { output_mutation.clear(); });
  exceptions.rethrow_if_any();
}
} // namespace

// ---- MeshNodeView ----

const void *MeshNodeView::node_view_type_id() noexcept {
  static const char token{};
  return &token;
}

MeshNodeView MeshNodeView::from_node(NodeView view, const void *context) {
  if (context == nullptr) {
    throw std::logic_error("MeshNodeView requires a typed view context");
  }
  const auto &typed_context = *static_cast<const MeshNodeContext *>(context);
  void *storage =
      MemoryUtils::advance(view.data(), typed_context.storage_offset);
  return MeshNodeView{std::move(view), context, storage};
}

const NodeView &MeshNodeView::node() const noexcept { return view_; }

std::size_t MeshNodeView::active_count() const noexcept {
  return MemoryUtils::cast<MeshNodeStorage>(storage_)->active_count();
}

GraphView MeshNodeView::failed_child_graph() const {
  const auto &storage = *MemoryUtils::cast<MeshNodeStorage>(storage_);
  if (storage.evaluating_slot_plus_one == 0) { return {}; }
  const auto *entry = storage.entries.entry_at(storage.evaluating_slot_plus_one - 1);
  return entry != nullptr && entry->graph.has_value()
             ? runtime_detail::failed_child_of(view_, entry->graph.view())
             : GraphView{};
}

std::size_t MeshNodeView::child_graph_count() const noexcept {
  const auto &storage = *MemoryUtils::cast<MeshNodeStorage>(storage_);
  std::size_t count = 0;
  for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot) {
    const auto *entry = storage.entries.entry_at(slot);
    if (entry != nullptr && entry->graph.has_value()) {
      ++count;
    }
  }
  return count;
}

bool MeshNodeView::child_graphs_use_in_place_storage() const noexcept {
  const auto &storage = *MemoryUtils::cast<MeshNodeStorage>(storage_);
  for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot) {
    const auto *entry = storage.entries.entry_at(slot);
    if (entry != nullptr && entry->graph.has_value() &&
        !entry->graph.uses_external_storage()) {
      return false;
    }
  }
  return true;
}

ValueView MeshNodeView::current_key() const {
  const ValuePtr pointer =
      MemoryUtils::cast<MeshNodeStorage>(storage_)->current_eval_key;
  return pointer.is_unbound()
             ? ValueView{}
             : ValueView{ValueTypeRef::checked(pointer), pointer.data()};
}

bool MeshNodeView::add_dependency(const ValueView &key,
                                  const ValueView &depends_on,
                                  const NodeView &reader) const {
  if (key.equals(depends_on)) {
    throw std::runtime_error("mesh_ has a dependency cycle");
  }

  auto &storage = *MemoryUtils::cast<MeshNodeStorage>(storage_);
  const auto &context = *static_cast<const MeshNodeContext *>(context_);
  const DateTime t = view_.graph().evaluation_time();

  const Value requester = value_impl::graph_local_value(key);
  const Value dependency = value_impl::graph_local_value(depends_on);
  MeshLink &link = storage.add_edge(dependency, requester);
  if (!link.orders()) {
    // It was passed over as if resolved, and is waited for again from here.
    storage.dependencies.find(requester)->second.reopen(
        dependency, storage.find_slot(depends_on), t);
  }
  link.readers.insert(reader.pointer());
  link.state = MeshLink::State::Waiting;

  MeshEntry *key_entry = storage.find(key);
  if (key_entry == nullptr) {
    return false;
  } // defensive: we should be evaluating it

  MeshEntry *dep_entry = storage.find(depends_on);
  if (dep_entry == nullptr) {
    // Create the dependency on demand, same cycle, ranked just below the
    // requester if there is room.
    create_instance(view_, context, storage, depends_on,
                    key_entry->rank > 0 ? key_entry->rank - 1 : 0, t);
    publish_missed_keys(storage, t);
    // The new instance is evaluated next pass; wait for it.
    storage.pause_dependency_slot = storage.find_slot(depends_on);
    return false;
  }

  // The dependency is available once this cycle has resolved it: it settled, or
  // it was offered and had no work. An instance nobody selected this cycle has
  // not been offered yet, and something it depends on may be about to tick, so
  // its current output cannot be trusted on sight. Parking on it makes the
  // settle loop offer it, and in turn its own dependencies, before this
  // requester resumes and asks again.
  if (!resolved_this_cycle(*dep_entry, t)) {
    const std::size_t slot = storage.find_slot(key);
    const std::size_t awaited = storage.find_slot(depends_on);
    if (closes_wait_cycle(storage, slot, awaited)) {
      break_wait_cycle(storage, slot, awaited, t);
    }
    storage.pause_dependency_slot = awaited;
    return false;
  }

  link.state = MeshLink::State::Refused; // unless it can be ranked
  ValueSet on_stack;
  re_rank(storage, key, depends_on, on_stack);
  link.state = MeshLink::State::Ranked;
  return true;
}

void MeshNodeView::remove_dependency(const ValueView &key,
                                     const ValueView &depends_on,
                                     const NodeView &reader) const {
  auto &storage = *MemoryUtils::cast<MeshNodeStorage>(storage_);
  // Copy it before the edge goes: ``depends_on`` may be the map's own key.
  const Value dependency = value_impl::graph_local_value(depends_on);
  if (storage.remove_reader(dependency.view(), key, reader.pointer())) {
    queue_graph_removal(storage, dependency.view());
  }
}

MeshNodeView::MeshNodeView(NodeView view, const void *context,
                           void *storage) noexcept
    : view_(std::move(view)), context_(context), storage_(storage) {}

NodeBuilder mesh_node(NodeTypeMetaData meta, MeshNodeSpec spec) {
  meta.requires_phase_runner =
      meta.requires_phase_runner || spec.child.graph_builder.requires_phase_runner();
  meta.node_kind = NodeKind::Nested;
  meta.valid_inputs = std::vector<std::size_t>{};
  if (meta.output_schema == nullptr ||
      meta.output_schema->kind != TSTypeKind::TSD) {
    throw std::invalid_argument("mesh_node requires a TSD output schema");
  }
  if (spec.output_binding_mode !=
      MapOutputBindingMode::ChildTerminalWritesElement) {
    if (meta.output_schema == nullptr ||
        meta.output_schema->kind != TSTypeKind::TSD ||
        meta.output_schema->element_ts() == nullptr) {
      throw std::invalid_argument(
          "mesh_node forwarding-element output requires a TSD output schema");
    }
    meta.output_endpoint_schema = TSEndpointSchema::non_peered_dict(
        meta.output_schema,
        forwarding_output_endpoint_schema(meta.output_schema->element_ts()));
  }

  const TSEndpointSchema *output_element_endpoint =
      spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement
          ? &meta.output_endpoint_schema.child(0)
          : nullptr;
  auto access = runtime_detail::compile_mapped_child_access_plan(
      spec.args, TSTypeKind::TSD, meta.input_schema, meta.output_schema,
      output_element_endpoint);

  const auto key_binding =
      ValuePlanFactory::instance().type_for(meta.output_schema->key_type());
  if (!key_binding) {
    throw std::logic_error("mesh_node could not resolve its key binding");
  }
  const MemoryUtils::StorageLayout graph_layout =
      spec.child.graph_builder.nested_storage_layout();
  const GraphTypeRef child_graph_type = spec.child.graph_builder.nested_type();
  if (!child_graph_type) {
    throw std::logic_error("mesh_node could not resolve its child graph type");
  }

  NodeTypeDescriptor descriptor;
  descriptor.schema = std::move(meta);

  const std::array fields{NodeStorageField{
      .name = mesh_storage_field_name,
      .plan = &MemoryUtils::plan_for<MeshNodeStorage>(),
  }};
  // The mesh field destroys BEFORE the owned TSD output: instance children
  // forward into it (and read it as their self-context).
  descriptor.storage_plan =
      &node_storage_plan_for(descriptor.schema, {}, fields);

  descriptor.callbacks.stop = &mesh_node_stop;
  descriptor.ops.evaluate_impl = &mesh_evaluate_impl;
  descriptor.ops.pass_abandoned_impl = &mesh_pass_abandoned;
  descriptor.ops.checkpoint_ops = &mesh_checkpoint_ops();
  descriptor.ops.storage_metrics_impl = &mesh_storage_metrics;
  descriptor.ops.extended_view_type_id = MeshNodeView::node_view_type_id();
  MeshNodeStorage debug_exemplar;
  debug_exemplar.entries.bind_graph_layout(graph_layout);
  const std::size_t entries_offset = static_cast<std::size_t>(
      reinterpret_cast<const std::byte *>(&debug_exemplar.entries) -
      reinterpret_cast<const std::byte *>(&debug_exemplar));
  MeshEntry debug_entry{Value{key_binding}};
  const std::size_t graph_pointer_offset =
      static_cast<std::size_t>(
          reinterpret_cast<const std::byte *>(&debug_entry.graph) -
          reinterpret_cast<const std::byte *>(&debug_entry)) +
      GraphValue::debug_pointer_offset();
  descriptor.dynamic_debug = NodeTypeDescriptor::DynamicDebug{
      .key_type = key_binding.record(),
      .element_type = child_graph_type.record(),
      .layout = debug_exemplar.entries.debug_layout(
          descriptor.storage_plan->component(mesh_storage_field_name).offset +
              entries_offset,
          graph_pointer_offset, true),
  };
  const auto *context = register_mesh_node_context(
      std::move(spec),
      std::move(access),
      descriptor.storage_plan->component(mesh_storage_field_name).offset,
      key_binding, graph_layout);
  descriptor.ops.extended_view_context = context;
  descriptor.ops.child_graph_inspection = ChildGraphInspectionOps{
      .context = context,
      .visit_impl = &visit_mesh_child,
  };

  return NodeBuilder::from_descriptor(std::move(descriptor));
}

NodeBuilder mesh_subscribe_node(NodeTypeMetaData meta) {
  meta.node_kind = NodeKind::Compute;
  meta.output_endpoint_schema =
      forwarding_output_endpoint_schema(meta.output_schema);

  NodeTypeDescriptor descriptor;
  descriptor.schema = std::move(meta);

  const std::array fields{NodeStorageField{
      .name = mesh_subscribe_storage_field_name,
      .plan = &MemoryUtils::plan_for<MeshSubscribeStorage>(),
  }};
  descriptor.storage_plan = &node_storage_plan_for(descriptor.schema, fields);

  const auto &context = register_mesh_subscribe_context(
      descriptor.storage_plan->component(mesh_subscribe_storage_field_name)
          .offset);

  descriptor.callbacks.stop = &mesh_subscribe_stop;
  descriptor.ops.evaluate_impl = &mesh_subscribe_evaluate_impl;
  descriptor.ops.checkpoint_ops = &mesh_subscribe_checkpoint_ops();
  descriptor.ops.extended_view_context = &context;
  return NodeBuilder::from_descriptor(std::move(descriptor));
}

NodeBuilder mesh_key_set_node(NodeTypeMetaData meta) {
  meta.node_kind = NodeKind::Compute;
  meta.schedule_on_start = true;
  meta.output_endpoint_schema = TSEndpointSchema::peered(meta.output_schema);

  NodeTypeDescriptor descriptor;
  descriptor.schema = std::move(meta);

  const std::array fields{NodeStorageField{
      .name = mesh_key_set_storage_field_name,
      .plan = &MemoryUtils::plan_for<MeshKeySetStorage>(),
  }};
  descriptor.storage_plan = &node_storage_plan_for(descriptor.schema, fields);

  const auto &context = register_mesh_key_set_context(
      descriptor.storage_plan->component(mesh_key_set_storage_field_name)
          .offset);

  descriptor.callbacks.stop = &mesh_key_set_stop;
  descriptor.ops.evaluate_impl = &mesh_key_set_evaluate_impl;
  descriptor.ops.checkpoint_ops = &mesh_key_set_checkpoint_ops();
  descriptor.ops.extended_view_context = &context;
  return NodeBuilder::from_descriptor(std::move(descriptor));
}
} // namespace hgraph
