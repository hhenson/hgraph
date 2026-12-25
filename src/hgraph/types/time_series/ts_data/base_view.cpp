#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/util/scope.h>

#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/node.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/value.h>

#include "../detail/ts_input_seams.h"
#include "deferred_publish.h"
#include "ownership.h"
#include "whole_value_write.h"

#include <stdexcept>
#include <string>
#include <utility>

namespace hgraph {
namespace {
DynamicStorageMetrics observer_storage_metrics(const TSDataView &view) noexcept {
  if (!view.valid()) {
    return {};
  }
  return fallback_on_exception(DynamicStorageMetrics{}, [&] {
    DynamicStorageMetrics result =
        view.tracking().observers.dynamic_storage_metrics();
    const auto &table = view.ops();
    const auto *ownership = table.ownership_ops;
    if (ownership == nullptr) {
      return result;
    }

    const std::size_t child_count =
        ownership->child_count(table.context, view.data());
    for (std::size_t index = 0; index < child_count; ++index) {
      const auto child = ownership->child_at(
          table.context, const_cast<void *>(view.data()), index);
      if (!child.type || child.data == nullptr) {
        continue;
      }
      result += observer_storage_metrics(TSDataView{child.type, child.data});
    }
    return result;
  });
}
} // namespace

const TSParentLink &TSDataView::parent_link() const {
  return tracking().parent;
}

std::size_t TSDataView::child_id() const {
  const auto &link = tracking().parent;
  return link.has_parent() ? link.child_id : TS_DATA_NO_CHILD_ID;
}

bool TSDataView::has_parent() const { return tracking().parent.has_parent(); }

std::vector<std::size_t> TSDataView::path_from_root() const {
  return tracking().parent.path_from_root();
}

TSDataView TSDataView::root_view() const {
  const auto &link = tracking().parent;
  return link.has_ts_data_parent() ? link.root_view() : borrowed_ref();
}

TSParentLink TSDataView::root_endpoint_owner() const noexcept {
  if (!valid()) {
    return {};
  }

  auto current = borrowed_ref();
  for (std::size_t depth = 0; current.valid() && depth < 256; ++depth) {
    const auto &link = current.parent_link();
    if (link.has_endpoint_parent()) {
      return link;
    }
    if (!link.has_ts_data_parent()) {
      return {};
    }
    current = TSDataView{link.parent_storage_type(), link.parent_data()};
  }
  return {};
}

NodeView TSDataView::owner_node() const {
  return root_endpoint_owner().parent_node();
}

GraphView TSDataView::owner_graph() const {
  return root_endpoint_owner().parent_graph();
}

void *TSDataView::mutable_data() const {
  const auto type = type_ref();
  if (type && !has_capability(type.capabilities(), TypeCapabilities::Mutable))
    throw std::logic_error(
        "TSDataView::mutable_data requires a mutable time-series role");
  if (!ops().allows_mutation) {
    throw std::logic_error(
        "TSDataView::mutable_data requires mutable TSData ops");
  }
  return storage_.data();
}

const TSDataOps &TSDataView::ops() const { return storage_.ops(); }

const TSDataLayout &TSDataView::layout() const {
  const auto &table = ops();
  return *table.layout_impl(table.context);
}

const TSDataTracking &TSDataView::tracking() const {
  const auto &table = ops();
  return *table.tracking_impl(table.context, data());
}

ValueView TSDataView::value() const {
  const auto &table = ops();
  if (table.value_view_impl != nullptr) {
    return table.value_view_impl(table.context, data());
  }
  const auto *data_layout = table.layout_impl(table.context);
  return ValueView{data_layout->value_binding,
                   table.value_memory_impl(table.context, data())}
      .concrete();
}

std::string TSDataView::to_string() const {
  return ops().to_string_impl(*this);
}

const void *TSDataView::try_native_value_memory(const void *expected_value_ops) const noexcept {
  if (!storage_.has_value()) { return nullptr; }
  const auto &table = ops();
  if (!table.direct_native_value || table.value_view_impl != nullptr) { return nullptr; }
  const auto *data_layout = table.layout_impl(table.context);
  if (data_layout->value_binding.ops() != expected_value_ops) { return nullptr; }
  return table.value_memory_impl(table.context, data());
}

ValueView TSDataView::current_delta_value() const {
  if (!storage_.bound()) { return {}; }
  const auto &table = storage_type().ops_ref();
  const bool present = valid() && has_current_value();
  if (table.current_delta_view_impl != nullptr) {
    return table.current_delta_view_impl(table.context, present ? data() : nullptr);
  }
  // Whole-value scalar sources (including synthetic mapped keys).
  return present ? value() : ValueView{table.layout_impl(table.context)->value_binding, nullptr};
}

ValueView TSDataView::delta_value(DateTime evaluation_time) const {
  const auto &table = ops();
  if (table.delta_view_impl != nullptr) {
    return table.delta_view_impl(table.context, data(), evaluation_time);
  }
  const auto *data_layout = table.layout_impl(table.context);
  if (!modified(evaluation_time)) {
    return ValueView{data_layout->delta_binding, nullptr};
  }
  return ValueView{data_layout->delta_binding,
                   table.delta_memory_impl(table.context, data())}
      .concrete();
}


namespace {
// A target link that currently shows no value (unbound, cleared, moved to an
// unpublished producer, or bound to a producer invalidated in place) reads
// unmodified with time never, EXCEPT for a keyed structural transition whose
// removals remain observable to TSInput followers (TS-15), or an in-place
// window clear on a still-designated target (TS-18). Forwarding outputs
// suppress keyed withdrawal state at the TSOutputView and output-delta
// boundaries (TS-7, TS-17, hgraph#2114).
bool withdrawn_link(const TSDataView &view) {
  const auto *link = detail::target_link_storage(view);
  if (link == nullptr) { return false; }
  const auto producer = link->producer_view();
  if (producer.valid() && producer.has_current_value()) { return false; }
  if (link->tracks_keyed_producer() && link->structural_transition_active()) {
    return false;
  }
  if (producer.valid() && producer.ops().kind == TSTypeKind::TSW &&
      producer.tracking().cleared_at(link->tracking.last_modified_time) &&
      !(link->structural_transition_active() &&
        link->structural_transition_time() == link->tracking.last_modified_time &&
        !link->sampled_structural_transition())) {
    return false;
  }
  return !producer.valid() || producer.last_modified_time() == MIN_DT;
}
}  // namespace

DateTime TSDataView::last_modified_time() const {
  const auto &table = ops();
  const DateTime stamp = table.tracking_impl(table.context, data())->last_modified_time;
  if (stamp == MIN_DT) { return MIN_DT; }
  // An assembled input or owned list may keep structural notifications
  // after losing its last value. A target link also tracks REF withdrawals.
  if (table.is_target_link && withdrawn_link(*this)) { return MIN_DT; }
  if ((table.is_input_binding || (table.kind == TSTypeKind::TSL && !table.is_target_link)) &&
      !table.has_current_value_impl(table.context, data())) { return MIN_DT; }
  return stamp;
}

bool TSDataView::modified(DateTime evaluation_time) const {
  const auto &table = ops();
  if (evaluation_time == MIN_DT ||
      table.tracking_impl(table.context, data())->last_modified_time != evaluation_time) { return false; }
  if (table.is_target_link) { return !withdrawn_link(*this); }
  return (!table.is_input_binding && table.kind != TSTypeKind::TSL) ||
         table.has_current_value_impl(table.context, data());
}

bool TSDataView::invalidated(DateTime evaluation_time) const {
  if (evaluation_time == MIN_DT || !valid()) { return false; }
  const auto &table = ops();
  if (table.kind != TSTypeKind::TS || table.is_target_link) { return false; }
  const auto &state = *table.tracking_impl(table.context, data());
  return state.cleared_at(evaluation_time);
}

void TSDataView::subscribe_key(const ValueView &key, Notifiable *observer) const {
  mutable_tracking().observers.subscribe_key(key, observer);
}
void TSDataView::unsubscribe_key(const ValueView &key, Notifiable *observer) const {
  mutable_tracking().observers.unsubscribe_key(key, observer);
}
void TSDataView::replace_key_observer(const ValueView &key, Notifiable *observer, Notifiable *replacement) const {
  mutable_tracking().observers.replace_key_observer(key, observer, replacement);
}
void TSDataView::subscribe_key_relay(KeyedNotifiable *observer) const {
  mutable_tracking().observers.subscribe_key_relay(observer);
}
void TSDataView::unsubscribe_key_relay(KeyedNotifiable *observer) const {
  mutable_tracking().observers.unsubscribe_key_relay(observer);
}

void TSDataView::subscribe(Notifiable *observer) const {
  require_live("TSDataView::subscribe");
  mutable_tracking().observers.subscribe(observer);
}

void TSDataView::unsubscribe(Notifiable *observer) const {
  require_live("TSDataView::unsubscribe");
  mutable_tracking().observers.unsubscribe(observer);
}

void TSDataView::replace_observer(Notifiable *observer,
                                  Notifiable *replacement) const {
  require_live("TSDataView::replace_observer");
  mutable_tracking().observers.replace(observer, replacement);
}

bool TSDataView::has_observers() const { return !tracking().observers.empty(); }

std::size_t TSDataView::observer_count() const {
  return tracking().observers.size();
}

bool TSDataView::has_current_value() const {
  const auto &table = ops();
  return table.has_current_value_impl(table.context, data());
}

bool TSDataView::all_valid() const {
  const auto &table = ops();
  if (!table.has_current_value_impl(table.context, data())) {
    return false;
  }
  return table.all_valid_impl(table.context, data());
}

DynamicStorageMetrics TSDataView::dynamic_storage_metrics() const noexcept {
  if (!valid()) {
    return {};
  }
  return fallback_on_exception(DynamicStorageMetrics{}, [&] {
    const auto &table = ops();
    return table.dynamic_storage_metrics_impl(table.context, data()) +
           observer_storage_metrics(*this);
  });
}

std::size_t TSDataView::indexed_child_count() const {
  const auto &table = ops();
  return table.indexed_child_count_impl(table.context, data());
}

TSDataView TSDataView::indexed_child_at(std::size_t index) const {
  const auto &table = ops();
  const auto child_count =
      table.indexed_child_count_impl(table.context, data());
  if (index >= child_count) {
    throw std::out_of_range(
        "TSDataView::indexed_child_at index " + std::to_string(index) +
        " is out of range for schema '" +
        (schema() != nullptr ? std::string{schema()->name()}
                             : std::string{"<untyped>"}) +
        "' with " + std::to_string(child_count) + " children");
  }

  const auto element_type =
      table.indexed_child_binding_impl(table.context, data(), index);
  if (!element_type) {
    throw std::logic_error(
        "TSDataView::indexed_child_at element binding is not resolved");
  }

  const auto *element_memory =
      table.indexed_child_memory_impl(table.context, data(), index);
  if (element_memory == nullptr) {
    return TSDataView{element_type, element_memory};
  }

  auto parent = borrowed_ref();
  if (!table.allows_mutation) {
    return TSDataView{element_type, element_memory};
  }
  return TSDataView{element_type, element_memory, parent, index};
}

TSDataView TSDataView::ensure_indexed_child_at(std::size_t index) const {
  const auto &table = ops();
  if (index >= table.indexed_child_count_impl(table.context, data())) {
    if (!table.indexed_child_growth) {
      throw std::out_of_range(
          "TSDataView::ensure_indexed_child_at index out of range");
    }
    static_cast<void>(table.mutable_indexed_child_memory_impl(
        table.context, mutable_data(), index));
  }
  return indexed_child_at(index);
}

TSDataView TSDataView::ensure_indexed_child_at(std::size_t index,
                                               DateTime modified_time) const {
  const auto &table = ops();
  if (index >= table.indexed_child_count_impl(table.context, data())) {
    if (!table.indexed_child_growth) {
      throw std::out_of_range(
          "TSDataView::ensure_indexed_child_at index out of range");
    }
    // `indexed_child_growth` is only installed by the dynamic-list strategies,
    // whose tables are always IndexedTSDataOps (the ops structs are PODs, so
    // this is the discriminator, not RTTI).
    const auto &indexed = static_cast<const IndexedTSDataOps &>(table);
    if (indexed.resize_impl != nullptr) {
      indexed.resize_impl(table.context, mutable_data(), index + 1,
                          modified_time);
      return indexed_child_at(index);
    }
    static_cast<void>(table.mutable_indexed_child_memory_impl(
        table.context, mutable_data(), index));
  }
  return indexed_child_at(index);
}

bool TSDataView::clear_collection(DateTime modified_time) const {
  const auto &table = ops();
  return table.clear_collection_impl(borrowed_ref(), modified_time);
}

TSSDataView TSDataView::as_set() & { return TSSDataView{borrowed_ref()}; }

TSSDataView TSDataView::as_set() const & { return TSSDataView{borrowed_ref()}; }

TSDDataView TSDataView::as_dict() & { return TSDDataView{borrowed_ref()}; }

TSDDataView TSDataView::as_dict() const & {
  return TSDDataView{borrowed_ref()};
}

TSBDataView TSDataView::as_bundle() & { return TSBDataView{borrowed_ref()}; }

TSBDataView TSDataView::as_bundle() const & {
  return TSBDataView{borrowed_ref()};
}

TSLDataView TSDataView::as_list() & { return TSLDataView{borrowed_ref()}; }

TSLDataView TSDataView::as_list() const & {
  return TSLDataView{borrowed_ref()};
}

TSWDataView TSDataView::as_window() & { return TSWDataView{borrowed_ref()}; }

TSWDataView TSDataView::as_window() const & {
  return TSWDataView{borrowed_ref()};
}

TSDataMutationView TSDataView::begin_mutation(DateTime evaluation_time) const {
  return TSDataMutationView{borrowed_ref(), evaluation_time};
}

TSDataView::TSDataView(TSRoleTypeRef type, void *data, const TSDataView &parent,
                       std::size_t child_id)
    : storage_(type, data) {
  bind_parent(parent, child_id);
}

TSDataView::TSDataView(TSRoleTypeRef type, const void *data,
                       const TSDataView &parent, std::size_t child_id)
    : storage_(type, data) {
  bind_parent(parent, child_id);
}

void TSDataView::require_live(const char *what) const {
  if (!valid()) {
    throw std::logic_error(std::string{what} + " requires a live view");
  }
}

TSDataTracking &TSDataView::mutable_tracking() const {
  if (!valid()) {
    throw std::logic_error("TSDataView::mutable_tracking requires a live view");
  }
  const auto &table = ops();
  return *table.mutable_tracking_impl(table.context, storage_.data());
}

void TSDataView::bind_parent(const TSDataView &parent,
                             std::size_t child_id) const {
  if (!valid()) {
    throw std::logic_error("TSDataView child requires a live view");
  }
  if (!parent.valid()) {
    throw std::logic_error("TSDataView child requires a live parent view");
  }
  if (!parent.ops().allows_mutation) {
    throw std::logic_error(
        "TSDataView child requires mutable parent TSData ops");
  }
  // NOTE (audit O10, falsified 2026-08-16): skipping this store when the
  // existing link already matches segfaults map/context wiring — slot
  // stores run destroy-only lifecycles, so a reused slot's tracking bytes
  // are not safe to probe before the re-stamp. The unconditional store is
  // load-bearing; do not "optimise" it again without a failing test first.
  auto &mutable_parent = mutable_tracking().parent;
  // hgraph#1936: a storage a node or endpoint owns keeps that identity —
  // the checkpoint ingress walks the parent chain to the node, and a
  // from-REF child view (the restore's read-only projection) must not
  // re-parent it away. The tag test never dereferences the stored link.
  if (mutable_parent.has_endpoint_parent()) { return; }
  // hgraph#2062: a target-link alias owns no children. Its projected child
  // memory belongs to the producer, whose parent link (the producer's own
  // container or endpoint) is the only route modification propagation may
  // use. Stamping the alias here would misroute the producer's bubbling and
  // leave a dangling parent once the input storage is unbound, rebound or
  // destroyed. Projection through an alias is non-owning for every view
  // flavour (const, mutable, indexed, dictionary); this is the one place
  // that enforces it.
  if (parent.ops().is_target_link) { return; }
  mutable_parent = TSParentLink{parent.storage_type(), parent.data(), child_id};
}

void TSDataView::bind_parent(const NodeView &parent,
                             TSEndpointOwnerPort port) const {
  if (!valid()) {
    throw std::logic_error("TSDataView child requires a live view");
  }
  if (!parent.valid()) {
    throw std::logic_error(
        "TSDataView node endpoint requires a live node view");
  }
  mutable_tracking().parent = TSParentLink{parent.pointer(), port};
}

void TSDataView::bind_parent(TSInput &parent, std::size_t child_id) const {
  if (!valid()) {
    throw std::logic_error("TSDataView child requires a live view");
  }
  mutable_tracking().parent = TSParentLink{parent, child_id};
}

void TSDataView::bind_parent(TSOutput &parent, std::size_t child_id) const {
  if (!valid()) {
    throw std::logic_error("TSDataView child requires a live view");
  }
  mutable_tracking().parent = TSParentLink{parent, child_id};
}

TSDataMutationView::TSDataMutationView(TSDataView view,
                                       DateTime evaluation_time)
    : storage_(view.storage_ref()), mutation_time_(evaluation_time) {
  validate_mutation_view();
}

TSDataMutationView::TSDataMutationView(TSDataMutationView &&other) noexcept
    : storage_(std::exchange(other.storage_, TSDataStorageRef<>{})),
      mutation_time_(std::exchange(other.mutation_time_, MIN_DT)) {}

TSDataMutationView::~TSDataMutationView() noexcept = default;

TSDataView TSDataMutationView::view() const noexcept {
  return TSDataView{storage_};
}

const TSDataOps &TSDataMutationView::ops() const { return view().ops(); }

void *TSDataMutationView::mutable_data() const {
  require_active_mutation();
  return storage_.data();
}

ValueView TSDataMutationView::value() const { return view().value(); }

ValueView TSDataMutationView::mutable_value() const {
  require_active_mutation();
  const auto &table = ops();
  if (!table.direct_native_value) {
    return {};
  }
  const auto *data_layout = table.layout_impl(table.context);
  const ValueView writable{data_layout->value_binding,
                           table.mutable_value_memory_impl(table.context,
                                                           storage_.data())};
  // The void* constructor yields Writable access, but typed writes
  // (try_mutable_as) require the explicit Mutation transition — without it
  // the fast path never engages and every caller pays a failed probe
  // (caught in review). The transition is a pointer re-tag; ops that do not
  // opt in fall back to the erased copy path.
  if (!writable.can_begin_mutation()) {
    return {};
  }
  return writable.begin_mutation_trusted();
}

ValueView TSDataMutationView::delta_value(DateTime evaluation_time) const {
  return view().delta_value(evaluation_time);
}

bool TSDataMutationView::modified(DateTime evaluation_time) const {
  const auto &table = ops();
  // A link keeps its withdrawal stamp for delivery but reads it as the view
  // does: invalid and unmodified (TS-7, hgraph#2241).
  if (table.is_target_link) {
    require_active_mutation();
    return view().modified(evaluation_time);
  }
  return modified(table, evaluation_time);
}

namespace {
void prepare_dict_generic_publication(TSDataMutationView &mutation,
                                      const TSDataOps &table,
                                      DateTime mutation_time) {
  // Capture opening validity and reconcile the key-set projection before
  // generic stamping advances tracking_.last_modified_time, even when a delta
  // window is already open (e.g. after invalidate() or an absent-key erase()).
  // A set rolls its window too, and a stale mark joins a newer open window
  // at that window's time instead of publishing a historical tick
  // (hgraph#2241, hgraph#2245).
  if (table.is_target_link) {
    return;
  }
  if (table.kind == TSTypeKind::TSD) {
    const auto &dict_ops = static_cast<const TSDDataOps &>(table);
    if (dict_ops.touch_impl == nullptr) {
      return;
    }
    static_cast<void>(
        dict_ops.touch_impl(dict_ops.context, mutation.mutable_data(), mutation_time));
  } else if (table.kind == TSTypeKind::TSS) {
    const auto &set_ops = static_cast<const TSSDataOps &>(table);
    if (set_ops.touch_impl == nullptr) {
      return;
    }
    static_cast<void>(
        set_ops.touch_impl(set_ops.context, mutation.mutable_data(), mutation_time));
  }
}
} // namespace

namespace {
// A nested writer's link shares storage with the output it represents. A
// generic publication lands on that target, then the link re-reads the
// target's clock at once: the target's own notification may be deferred
// until the writing node finishes (hgraph#2241).
[[nodiscard]] detail::TSInputTargetLinkStorage *writing_link(const TSDataView &view) {
  auto *link = detail::mutable_target_link_storage(view);
  return link != nullptr && link->state_.writes_parent_output ? link : nullptr;
}

[[nodiscard]] TSOutputView writing_link_target(const detail::TSInputTargetLinkStorage &link, DateTime mutation_time) {
  const auto &target = link.target_output();
  if (!target.bound()) {
    throw std::logic_error("TSInput target-link write-through requires a bound target output");
  }
  return target.view(mutation_time);
}
} // namespace

void TSDataMutationView::mark_modified() {
  require_active_mutation();
  const auto &table = ops();
  // Only the keyed kinds reconcile a link clock here. Forwarded TSB/TSL
  // links are hgraph#2196.
  if (table.is_target_link && (table.kind == TSTypeKind::TSD || table.kind == TSTypeKind::TSS)) {
    if (const auto *link = writing_link(view())) {
      const auto target = writing_link_target(*link, mutation_time_);
      target.begin_mutation(mutation_time_).mark_modified();
      ts_input_seams::sync_target_link_after_write(view(), target.data_view(), mutation_time_);
      return;
    }
  }
  prepare_dict_generic_publication(*this, table, mutation_time_);
  mark_modified(table);
}

void TSDataMutationView::mark_empty_delta() {
  require_active_mutation();
  if (const auto *link = writing_link(view())) {
    const auto target = writing_link_target(*link, mutation_time_);
    target.begin_mutation(mutation_time_).mark_empty_delta();
    ts_input_seams::sync_target_link_after_write(view(), target.data_view(), mutation_time_);
    return;
  }
  const auto &table = ops();
  prepare_dict_generic_publication(*this, table, mutation_time_);
  auto &state = *table.mutable_tracking_impl(table.context, storage_.data());
  // A stale mark on a collection has joined the newer open window above.
  // Its explicit publication belongs to that window, so a later inverse
  // pair cannot cancel it (hgraph#2241).
  const bool collection = table.kind == TSTypeKind::TSS || table.kind == TSTypeKind::TSD;
  state.last_empty_delta_time =
      collection ? std::max(mutation_time_, state.last_modified_time) : mutation_time_;
  if (state.record_modified(mutation_time_)) {
    state.parent.notify_child_modified(mutation_time_);
  }
}

namespace {
// These kinds write a value in parts, so a refusal must come before the first
// part. Every other kind checks its source in the write op itself.
[[nodiscard]] bool written_in_parts(TSTypeKind kind) noexcept {
  return kind == TSTypeKind::TSB || kind == TSTypeKind::TSL || kind == TSTypeKind::TSW || kind == TSTypeKind::TSD;
}
} // namespace

bool TSDataMutationView::copy_value_from(const ValueView &source) {
  require_active_mutation();
  if (written_in_parts(ops().kind)) {
    detail::WholeValueWrite::require_accepted(view(), source, detail::WholeValueWrite::Mode::Copy);
  }
  return write_accepted(source, false);
}

bool TSDataMutationView::move_value_from(Value &&source) {
  return move_value_from(source.view());
}

bool TSDataMutationView::move_value_from(ValueView source) {
  require_active_mutation();
  if (!source.writable_payload()) {
    throw std::invalid_argument(
        "TSDataMutationView::move_value_from requires writable source storage");
  }
  if (written_in_parts(ops().kind)) {
    detail::WholeValueWrite::require_accepted(view(), source, detail::WholeValueWrite::Mode::Move);
  }
  return write_accepted(source, true);
}

bool TSDataMutationView::write_accepted(const ValueView &source, bool move) {
  require_active_mutation();

  // A dictionary's whole-value write is a VIEW-layer algorithm -- set every
  // entry the source names, erase the rest -- so that its child
  // notifications run through TSParentLink. The ops thunk cannot express
  // that and refuses outright, which previously made every caller ask what
  // kind of time series it was holding before it could copy into it. The
  // erased contract is what nodes are written against, so the dispatch
  // belongs here and nowhere else (review, PR #950).
  const auto &table = ops();
  if (table.kind == TSTypeKind::TSD) {
    TSDDataMutationView dict{view(), mutation_time_};
    return move ? dict.move_accepted(source) : dict.copy_accepted(source);
  }

  const bool repointed = table.kind == TSTypeKind::REF && modified(table, mutation_time_) &&
                         !value().equals(source);
  const bool newly_modified =
      move ? table.move_value_from_impl(table.context, storage_.data(),
                                        ValueView{source.binding(), const_cast<void *>(source.data())}, mutation_time_)
           : table.copy_value_from_impl(table.context, storage_.data(), source, mutation_time_);
  if (newly_modified) {
    // The modification may already be recorded for this cycle — e.g.
    // the storage was structurally created earlier in the same dict
    // mutation (which marks it), or a write-through forwarding link
    // landed on pre-marked storage. Recording is idempotent; parents
    // are notified only by the first recording.
    mark_modified(table);
  } else if (repointed) {
    // Routing observers follow every different designation. The graph still
    // coalesces node evaluations and the parent's delta at this time.
    view().tracking().observers.notify(mutation_time_);
  }
  return newly_modified;
}

namespace {
enum class RetainedHistory { Preserve, Discard, PublishReplacement };

bool invalidate_value(TSDataMutationView &mutation, RetainedHistory history,
                      void *clearing_parent = nullptr) {
  void *memory = mutation.mutable_data();
  TSDataView current = mutation.view();
  const DateTime now = mutation.current_mutation_time();
  const bool was_valid = current.has_current_value();
  const auto &table = current.ops();
  const bool drop_extent = table.kind == TSTypeKind::TSL && !table.is_target_link &&
      current.as_list().supports_resize() && current.as_list().size() != 0;
  if (!was_valid && history == RetainedHistory::Preserve && !drop_extent) {
    return false;
  }

  auto &state = *table.mutable_tracking_impl(table.context, memory);

  // A dictionary records an in-place clear against the slot's prior
  // publication, before the children below withdraw it: a fixed list has no
  // value once its elements clear. REF slots report the cleared designation.
  const auto parent_type = state.parent.parent_storage_type();
  const bool dictionary_slot = parent_type && parent_type.ops_ref().kind == TSTypeKind::TSD &&
                               table.kind != TSTypeKind::REF;
  auto *const parent = const_cast<void *>(state.parent.parent_data());
  bool recorded = dictionary_slot && was_valid &&
                  detail::record_live_child_modified(parent_type.ops_ref(), parent, state.parent.child_id, now);

  bool child_clear_pending = false;
  bool publish_clear = true;
  if (const auto *ownership = table.ownership_ops; ownership != nullptr) {
    // Every owner publishes its own clear below. Descendant edits must
    // update its bookkeeping without waking observers partway through.
    const auto child_history = history == RetainedHistory::Preserve && ownership->discard_contents != nullptr
        ? RetainedHistory::Discard : history;
    const std::size_t children =
        ownership->child_count(table.context, current.data());
    for (std::size_t index = 0; index < children; ++index) {
      const auto child_ref =
          ownership->child_at(table.context, memory, index);
      if (!child_ref.type || child_ref.data == nullptr || child_ref.retained_after_removal) {
        continue;
      }
      // Unattached projection children (a dictionary's key set) share the
      // owner's storage and are cleared and notified by discard_contents.
      if (!child_ref.attach_parent && ownership->discard_contents != nullptr &&
          (was_valid || drop_extent)) {
        continue;
      }
      // A structural alternative can expose borrowed input-role
      // children beneath a mutable root. Invalidating the root must
      // not mutate those upstream sources.
      if (!has_capability(child_ref.type.capabilities(),
                          TypeCapabilities::Mutable)) {
        continue;
      }
      TSDataMutationView child{TSDataView{child_ref.type, child_ref.data},
                               now};
      const bool child_cleared = invalidate_value(child, child_history, memory);
      if (child_cleared && child_ref.attach_parent) {
        child_clear_pending = true;
      }
    }
    if (history != RetainedHistory::Preserve && ownership->discard_child_history != nullptr) {
      ownership->discard_child_history(table.context, memory, now, history == RetainedHistory::PublishReplacement);
    }
    if ((was_valid || drop_extent) && ownership->discard_contents != nullptr) {
      publish_clear = ownership->discard_contents(table.context, memory, now, history == RetainedHistory::PublishReplacement);
    }
  }

  // A vacant fixed list can still lose a growing child's extent. Publish
  // once for any child clears kept local above, even without a current value.
  if (!was_valid && !drop_extent && !child_clear_pending) { return false; }

  // A synchronous follower can cache a containing list's delta on the
  // first wake. Both the producer and its owner must publish the final state.
  state.last_modified_time = MIN_DT;
  state.last_empty_delta_time = (!table.is_target_link && publish_clear) ? now : MIN_DT;
  // A vacant list slot only drops its extent, which the dictionary reads
  // from the clear itself.
  if (dictionary_slot && !was_valid) {
    recorded = detail::record_live_child_modified(parent_type.ops_ref(), parent, state.parent.child_id, now);
  }
  if (!publish_clear) {
    detail::DeferredTSDNotificationScope::sync_cancelled_writer(state, now);
    if (parent != nullptr && state.parent.parent_data() == parent) {
      // Reconcile parent publication/validity bits after clearing the child
      // back to invalid, then propagate cancellation without waking observers.
      static_cast<void>(detail::record_live_child_modified(
          parent_type.ops_ref(), parent, state.parent.child_id, now));
      if (parent != clearing_parent && state.parent.parent_data() == parent) {
        state.parent.notify_child_cancelled(now);
      }
    }
    return true;
  }
  if (!detail::DeferredTSDNotificationScope::try_defer_tracking(state, now)) {
    state.observers.notify(now);
  }
  if (dictionary_slot) {
    if (recorded && parent != clearing_parent && state.parent.parent_data() == parent) {
      detail::publish_recorded_child_modified(parent_type.ops_ref(), parent, now);
    }
  } else if (clearing_parent != nullptr && state.parent.parent_data() == clearing_parent) {
    static_cast<void>(detail::record_live_child_modified(
        parent_type.ops_ref(), clearing_parent, state.parent.child_id, now));
  } else {
    state.parent.notify_child_modified(now);
  }
  return true;
}
} // namespace

bool TSDataMutationView::invalidate() {
  if (auto *link = writing_link(view()); link != nullptr && link->target_output().bound()) {
    const auto target = writing_link_target(*link, mutation_time_);
    if (!target.begin_mutation(mutation_time_).invalidate()) { return false; }
    // A published withdrawal wakes the target's observers, this link among
    // them, unless the evaluating node defers it. Record it on the link now,
    // as that notification would (TS-7: the link reads invalid, unmodified).
    // A cancelled first write publishes nothing and has already rewound
    // the link (TIME-7).
    const auto &data = target.data_view();
    const auto kind = data.ops().kind;
    if ((kind == TSTypeKind::TSD || kind == TSTypeKind::TSS) && data.tracking().cleared_at(mutation_time_)) {
      link->record_target_modified(mutation_time_);
    }
    return true;
  }
  return invalidate_value(*this, RetainedHistory::Preserve);
}

void detail::invalidate_replaced_value(const TSDataView &view, DateTime now, bool publish_replacement) {
  auto mutation = view.begin_mutation(now);
  static_cast<void>(invalidate_value(mutation,
      publish_replacement ? RetainedHistory::PublishReplacement : RetainedHistory::Discard));
}

void detail::prepare_retired_clone(const TSDataView &source, const TSDataView &scratch, DateTime cycle_time) {
  const auto &table = source.ops();
  const auto *ownership = table.ownership_ops;
  if (ownership == nullptr) { return; }
  if (ownership->prepare_retired_clone != nullptr) {
    ownership->prepare_retired_clone(table.context, source.data(), scratch.mutable_data(), cycle_time);
    return;
  }
  const std::size_t children = ownership->child_count(table.context, source.data());
  for (std::size_t index = 0; index < children; ++index) {
    const auto src_child = ownership->child_at(table.context, const_cast<void *>(source.data()), index);
    if (!src_child.type || src_child.data == nullptr || src_child.retained_after_removal ||
        !has_capability(src_child.type.capabilities(), TypeCapabilities::Mutable)) {
      continue;
    }
    const auto dst_child = ownership->child_at(table.context, scratch.mutable_data(), index);
    if (!dst_child.type || dst_child.data == nullptr) { continue; }
    prepare_retired_clone(TSDataView{src_child.type, src_child.data},
                          TSDataView{dst_child.type, dst_child.data}, cycle_time);
  }
}


void TSDataMutationView::record_reported_modification() {
  require_active_mutation();
  const auto &table = ops();
  auto &state = *table.mutable_tracking_impl(table.context, storage_.data());
  if (!state.record_modified(mutation_time_)) {
    throw std::logic_error("TSDataMutationView: an erased write reported a new "
                           "modification that was already recorded");
  }
  state.parent.notify_child_modified(mutation_time_);
}

void TSDataMutationView::validate_mutation_view() const {
  // The one validation per mutation scope (audit 2026-08-16). Everything a
  // write used to re-derive per call — liveness, concrete time, the record's
  // Mutable capability, the ops table's allows_mutation — is proven here
  // once; storage_ and mutation_time_ are immutable for the view's
  // lifetime, so downstream entry points assert instead of re-checking.
  if (mutation_time_ == MIN_DT) {
    throw std::invalid_argument(
        "TSDataMutationView requires a concrete evaluation time");
  }
  if (!storage_.has_value()) {
    throw std::logic_error("TSData mutation requires an active mutation scope");
  }
  const auto type = storage_.type_ref();
  if (type && !has_capability(type.capabilities(), TypeCapabilities::Mutable)) {
    throw std::logic_error(
        "TSDataView::mutable_data requires a mutable time-series role");
  }
  if (!storage_.ops().allows_mutation) {
    throw std::logic_error(
        "TSDataView::mutable_data requires mutable TSData ops");
  }
}

bool TSDataMutationView::record_modified_local() const {
  return record_modified_local(ops());
}

void TSDataMutationView::notify_parent_modified() const {
  notify_parent_modified(ops());
}

void apply_slot_mutation_result(TSDataMutationView &mutation,
                                const SlotTSDataMutationResult &result) {
  if (!result.changed || result.cancelled) {
    return;
  }
  // Slot mutations already opened the delta window and reconciled key-set
  // tracking; avoid routing them through generic publication (touch_impl).
  mutation.mark_modified(mutation.ops());
}
} // namespace hgraph
