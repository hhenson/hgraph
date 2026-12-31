#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/switch_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/util/scope.h>

#include "../types/time_series/ts_data/ownership.h"
#include "checkpoint_signature.h"
#include "deferred_composition.h"
#include "nested_output_writer.h"

#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

namespace hgraph {
namespace {
constexpr std::string_view switch_storage_field_name{"switch"};
constexpr std::string_view switch_graph_memory_field_name{
    "switch_graph_memory"};

// Both handles borrow the active child. Remember the physical cursor as well
// as its nullable alternative so a changed source gets a fresh binding.
struct SwitchTerminalBinding {
  TSOutputHandle source{};
  TSOutputHandle endpoint{};

  TSOutputView resolve(const GraphView &child, const SingleNestedGraphNodeSpec &spec,
                       const TSOutputView &output, SwitchOutputMode mode) {
    const auto &location = spec.output_binding->source;
    const auto time = output.evaluation_time();
    auto terminal = walk_ts_path(child.node_at(location.node).output(time), location.path);
    if (mode == SwitchOutputMode::Local ||
        (mode == SwitchOutputMode::RefCopy && spec.output_terminal_is_reference)) {
      // An actual REF terminal supplies a live token, not a value to widen.
      return terminal;
    }
    const auto current = terminal.handle();
    if (!source.same_as(current)) {
      const auto *target = mode == SwitchOutputMode::RefCopy
                               ? output.schema()->referenced_ts()
                               : output.schema();
      const bool widen = terminal.schema() != target &&
                         graph_wiring_detail::binding_adapts_to_optional(target, terminal.schema());
      endpoint = widen ? terminal.binding_for(*target) : current;
      source = current;
    }
    return endpoint.view(time);
  }
};

struct SwitchNodeStorage {
  std::array<GraphValue, 2> graphs{};
  SwitchTerminalBinding terminal{};
  std::array<SingleNestedGraphNodeSpec, 2> specs{};
  std::array<Value, 2> composition_states{};
  std::optional<std::size_t> active_slot{};
  std::optional<std::size_t> previous_slot{};
  Value active_key{};
  const SingleNestedGraphNodeSpec *active_spec{nullptr};
  // A REF switch replaces its published token once per cycle: set while a
  // newly selected branch has not yet supplied its token, so the previous
  // token stays published until the end of the cycle rather than passing
  // through an empty reference that consumers would re-point to.
  bool output_token_pending{false};

  [[nodiscard]] GraphValue *active_graph() noexcept {
    return active_slot.has_value() ? &graphs[*active_slot] : nullptr;
  }
};

struct SwitchNodeContext {
  SwitchNodeSpec spec{};
  std::size_t storage_offset{0};
  std::size_t graph_memory_offset{0};
  std::size_t graph_slot_stride{0};
  MemoryUtils::StorageLayout graph_slot_layout{};
};

// Two slots per switch, each holding the whole child layout, double the memory
// with every nested switch. So only a branch without a nested graph of its own
// is placed in the switch's fixed slots; any other allocates when it starts.
[[nodiscard]] bool branch_owns_graph_storage(const SwitchBranch &branch) {
  return branch.compose ||
         std::ranges::any_of(
             branch.spec.graph_builder.nodes(), [](const NodeBuilder &node) {
               const auto *schema = node.type().schema();
               return schema != nullptr &&
                      schema->node_kind == NodeKind::Nested;
             });
}

[[nodiscard]] MemoryUtils::StorageLayout
switch_graph_slot_layout(const SwitchNodeSpec &spec) {
  MemoryUtils::StorageLayout layout{.size = 1, .alignment = 1};
  const auto include_layout = [&](const SwitchBranch &branch) {
    if (branch.compose) {
      return;
    }
    // Compiles the nested type of every precompiled branch while wiring: a
    // graph that cannot be nested is refused here, and the copies made at
    // activation start with the compiled type.
    const auto branch_layout =
        branch.spec.graph_builder.nested_storage_layout();
    if (branch.owns_graph_storage) {
      return;
    }
    layout.size = std::max(layout.size, branch_layout.size);
    layout.alignment = std::max(layout.alignment, branch_layout.alignment);
  };
  for (const SwitchBranch &branch : spec.branches) {
    include_layout(branch);
  }
  if (spec.default_branch.has_value()) {
    include_layout(*spec.default_branch);
  }
  return layout;
}

// Program-lifetime, intentionally-leaked context storage — same rationale
// as single_nested_graph_contexts (see nested_graph_node.cpp): contexts
// own GraphBuilders referencing interned registries, and a static
// container's destruction order against those registries is undefined.
[[nodiscard]] std::vector<std::unique_ptr<SwitchNodeContext>> &
switch_node_contexts() noexcept {
  static auto *contexts = new std::vector<std::unique_ptr<SwitchNodeContext>>;
  return *contexts;
}

[[nodiscard]] const SwitchNodeContext *
register_switch_node_context(SwitchNodeSpec spec, std::size_t storage_offset,
                             std::size_t graph_memory_offset,
                             std::size_t graph_slot_stride,
                             MemoryUtils::StorageLayout graph_slot_layout) {
  auto context = std::make_unique<SwitchNodeContext>(SwitchNodeContext{
      .spec = std::move(spec),
      .storage_offset = storage_offset,
      .graph_memory_offset = graph_memory_offset,
      .graph_slot_stride = graph_slot_stride,
      .graph_slot_layout = graph_slot_layout,
  });
  const auto *result = context.get();
  switch_node_contexts().push_back(std::move(context));
  return result;
}

[[nodiscard]] NodeStorageMetrics switch_storage_metrics(
    const void *raw_context, const void *memory) noexcept {
  const auto &context = *static_cast<const SwitchNodeContext *>(raw_context);
  const auto &storage = *MemoryUtils::cast<const SwitchNodeStorage>(
      MemoryUtils::advance(memory, context.storage_offset));
  NodeStorageMetrics result{.nested_graph_capacity = storage.graphs.size()};
  for (const GraphValue &graph : storage.graphs) {
    if (!graph.has_value()) {
      continue;
    }
    ++result.nested_graph_count;
    if (!graph.uses_external_storage()) {
      // The fixed slots are part of the parent's plan; this graph is not.
      const std::size_t bytes = graph.type().checked_plan().layout.size;
      ++result.nested_graph_blocks;
      result.dynamic_live_bytes += bytes;
      result.dynamic_reserved_bytes += bytes;
    }
  }
  return result;
}

void visit_switch_children(const void *raw_context, const NodeBuilder &,
                           void *visitor_context, ChildGraphVisitor visitor) {
  const auto &context = *static_cast<const SwitchNodeContext *>(raw_context);
  for (const SwitchBranch &branch : context.spec.branches) {
    if (!branch.compose) {
      visitor(visitor_context, ChildGraphInspectionView{
                                   .graph = &branch.spec.graph_builder,
                                   .output_binding = branch.spec.output_binding
                                                         ? &*branch.spec.output_binding
                                                         : nullptr,
                               });
    }
  }
  if (context.spec.default_branch.has_value() && !context.spec.default_branch->compose) {
    const auto &branch = *context.spec.default_branch;
    visitor(visitor_context, ChildGraphInspectionView{
                                 .graph = &branch.spec.graph_builder,
                                 .output_binding = branch.spec.output_binding
                                                       ? &*branch.spec.output_binding
                                                       : nullptr,
                             });
  }
}

[[nodiscard]] void *switch_graph_memory(const NodeView &view,
                                        const SwitchNodeContext &context,
                                        std::size_t slot) noexcept {
  return MemoryUtils::advance(view.data(),
                              context.graph_memory_offset +
                                  slot * context.graph_slot_stride);
}

[[nodiscard]] GraphValue make_branch_graph(const NodeView &view,
                                           const SwitchNodeContext &context,
                                           const SwitchBranch &branch,
                                           const SingleNestedGraphNodeSpec &spec,
                                           std::size_t slot) {
  if (branch.owns_graph_storage) {
    return spec.graph_builder.make_nested_graph(view.pointer());
  }
  return spec.graph_builder.make_nested_graph(
      view.pointer(), switch_graph_memory(view, context, slot),
      context.graph_slot_layout);
}

void bind_branch_inputs(const NodeView &view,
                        const SingleNestedGraphNodeSpec &spec,
                        const GraphView &child, DateTime evaluation_time,
                        bool sampled = false) {
  if (spec.input_bindings.empty()) {
    return;
  }
  auto root_input = view.input(evaluation_time);
  for (const NestedGraphInputBinding &binding : spec.input_bindings) {
    auto target =
        walk_ts_path(child.node_at(binding.target.node).input(evaluation_time),
                     binding.target.path);
    if (!binding.source_path.empty() &&
        binding.source_path.back() == ts_key_set_path_component) {
      auto source =
          detail::declared_source_view(target, walk_source_to_output(root_input.borrowed_ref(), binding.source_path),
                                       binding.source_view_schema);
      if (sampled) {
        bind_sampled_input_to_source(std::move(target), source,
                                     evaluation_time);
      } else {
        bind_input_to_source(std::move(target), source);
      }
    } else {
      TSInputView source = annotate_on_exception<std::out_of_range>(
          [&] {
            return walk_ts_path(root_input.borrowed_ref(), binding.source_path);
          },
          [&](const std::out_of_range &error) {
            std::string path;
            for (const auto component : binding.source_path) {
              if (!path.empty()) {
                path += ".";
              }
              path += std::to_string(component);
            }
            throw std::out_of_range(
                "switch_: failed to bind branch input source path [" + path +
                "] to child node " + std::to_string(binding.target.node) +
                ": " + error.what());
          });
      bind_nested_input_to_source(std::move(target), std::move(source),
                                  evaluation_time, sampled, binding.source_view_schema);
    }
  }
}

// Returns false only when a REF switch could not take the branch terminal's
// token yet (the terminal is not valid); every other path leaves the switch
// output describing the active branch.
bool bind_branch_output(const NodeView &view, const SwitchNodeContext &context,
                        const SingleNestedGraphNodeSpec &spec,
                        const GraphView &child, SwitchTerminalBinding &terminal,
                        DateTime evaluation_time,
                        bool sampled = false) {
  if (!spec.output_binding.has_value()) {
    return true;
  }

  const NestedGraphOutputBinding &binding = *spec.output_binding;

  if (binding.kind != NestedGraphOutputBinding::Kind::ChildOutput) {
    throw std::logic_error("switch_ branches must terminate at a child output");
  }

  auto switch_output =
      walk_ts_path(view.output(evaluation_time), binding.target_path);
  const bool copy_ref = context.spec.output_mode == SwitchOutputMode::RefCopy;
  auto branch_terminal = terminal.resolve(child, spec, switch_output, context.spec.output_mode);

  if (copy_ref && branch_terminal.schema() != nullptr) {
    if (spec.output_terminal_is_reference && !branch_terminal.valid()) {
      return false;
    }
    const TimeSeriesReference reference =
        spec.output_terminal_is_reference
            ? branch_terminal.value().checked_as<TimeSeriesReference>()
            : TimeSeriesReference::peered(branch_terminal);
    if (switch_output.valid() &&
        switch_output.value().checked_as<TimeSeriesReference>().repeats(reference)) {
      return true;
    }

    Value value{reference};
    static_cast<void>(switch_output.begin_mutation(evaluation_time)
                          .move_value_from(std::move(value)));
    return true;
  }

  if (context.spec.output_mode == SwitchOutputMode::Forwarding) {
    static_cast<void>(bind_forwarding_output_tree_to_source(
        std::move(switch_output), branch_terminal, sampled,
        ForwardingSourceMode::PreserveEndpoint));
    return true;
  }

  runtime_detail::bind_nested_output_writer(branch_terminal, switch_output);
  return true;
}

void clear_branch_output(const NodeView &view, const SwitchNodeContext &context,
                         const SingleNestedGraphNodeSpec &spec,
                         DateTime evaluation_time) {
  if (!spec.output_binding.has_value()) {
    return;
  }

  const NestedGraphOutputBinding &binding = *spec.output_binding;
  if (binding.kind != NestedGraphOutputBinding::Kind::ChildOutput) {
    return;
  }

  if (context.spec.output_mode == SwitchOutputMode::RefCopy) {
    // A REF switch owns the reference token that preserves the selected
    // terminal. The terminal itself retains responsibility for its
    // forwarding lifecycle.
    return;
  }
  if (context.spec.output_mode == SwitchOutputMode::Forwarding) {
    auto output =
        walk_ts_path(view.output(evaluation_time), binding.target_path);
    static_cast<void>(clear_forwarding_output_tree(std::move(output)));
    return;
  }

  auto switch_view = view.as<SwitchNodeView>();
  auto &storage =
      *MemoryUtils::cast<SwitchNodeStorage>(switch_view.internal_storage());
  GraphValue *active = storage.active_graph();
  if (active == nullptr || !active->has_value()) {
    return;
  }

  auto terminal = walk_ts_path(
      active->view().node_at(binding.source.node).output(evaluation_time),
      binding.source.path);
  if (terminal.forwarding_bound()) {
    terminal.clear_forwarding_target();
  }
}

void reset_switch_output(const NodeView &view, const SwitchNodeContext &context,
                         DateTime evaluation_time) {
  if (!view.has_output()) {
    return;
  }
  auto output = view.output(evaluation_time);
  if (!output.bound()) {
    return;
  }

  if (context.spec.output_mode == SwitchOutputMode::RefCopy) {
    // With no token published there is nothing to withdraw. A token whose peer
    // has expired reads as empty, and its withdrawal is still to be published.
    if (!output.valid()) {
      return;
    }
    const auto value = output.value();
    const auto &published = value.checked_as<TimeSeriesReference>();
    if (published.is_empty() && !published.holds_expired_peer()) {
      return;
    }
    Value empty{TimeSeriesReference{}};
    auto mutation = output.begin_mutation(evaluation_time);
    static_cast<void>(mutation.move_value_from(std::move(empty)));
    return;
  }
  // A local switch may itself write into a containing map or switch.
  auto destination = resolve_forwarding_source(std::move(output));
  if (destination.bound()) {
    detail::invalidate_replaced_value(destination.data_view(), evaluation_time, /*publish_replacement=*/true);
  }
}

[[nodiscard]] const SwitchBranch *
select_branch(const SwitchNodeContext &context, const Value &key) {
  for (const SwitchBranch &branch : context.spec.branches) {
    if (branch.key.equals(key)) {
      return &branch;
    }
  }
  if (context.spec.default_branch.has_value()) {
    return &*context.spec.default_branch;
  }
  return nullptr;
}

void switch_teardown(const NodeView &view, const SwitchNodeContext &context,
                     SwitchNodeStorage &storage, DateTime evaluation_time,
                     bool reset_output = true) {
  GraphValue *active = storage.active_graph();
  if (active == nullptr || !active->has_value()) {
    return;
  }
  if (storage.active_spec != nullptr) {
    clear_branch_output(view, context, *storage.active_spec, evaluation_time);
  }
  storage.terminal = {};
  active->view().stop(evaluation_time);
  if (reset_output) {
    reset_switch_output(view, context, evaluation_time);
  }
  storage.previous_slot = storage.active_slot;
  storage.active_slot.reset();
  storage.active_key = Value{};
  storage.active_spec = nullptr;
}

[[nodiscard]] runtime_detail::DeferredCompositionResult compose_switch_branch(
    const NodeView &view, const SwitchBranch &branch,
    const Value *restored_state = nullptr) {
  if (!branch.compose) {
    if (restored_state != nullptr && restored_state->has_value()) {
      throw std::invalid_argument(
          "component checkpoint: precompiled switch child has unexpected composition state");
    }
    return runtime_detail::DeferredCompositionResult{
        .spec = branch.spec,
        .composition_state = Value{},
    };
  }
  return runtime_detail::compose_deferred_child(view, branch.compose, "switch",
                                                restored_state);
}

void validate_switch_branch_spec(const NodeTypeMetaData &meta,
                                 const SwitchNodeSpec &node_spec,
                                 const SwitchBranch &branch,
                                 const SingleNestedGraphNodeSpec &spec) {
  const bool has_output = meta.output_schema != nullptr;
  if (spec.output_binding.has_value() != has_output) {
    throw std::invalid_argument(
        "switch_node branch output binding must be present exactly when the "
        "node has an output schema");
  }

  const std::size_t child_node_count = spec.graph_builder.node_count();
  if (spec.output_binding.has_value()) {
    const auto &binding = *spec.output_binding;
    if (binding.kind != NestedGraphOutputBinding::Kind::ChildOutput) {
      throw std::invalid_argument(
          "switch_node branches must terminate at a child output");
    }
    if (!binding.target_path.empty()) {
      throw std::invalid_argument(
          "switch_node currently supports forwarding only at the output root");
    }
    if (binding.source.node >= child_node_count) {
      throw std::invalid_argument(
          "switch_node branch output source node is out of range");
    }
    const NodeTypeMetaData *terminal_meta =
        spec.graph_builder.nodes()[binding.source.node].type().schema();
    const TSValueTypeMetaData *terminal_schema =
        terminal_meta != nullptr
            ? runtime_detail::walk_schema_path(terminal_meta->output_schema,
                                               binding.source.path, true)
            : nullptr;
    if (terminal_schema == nullptr) {
      throw std::invalid_argument(
          "switch_node branch output binding does not resolve to an output schema");
    }
    if (node_spec.output_mode == SwitchOutputMode::RefCopy &&
        spec.output_terminal_is_reference &&
        terminal_schema->referenced_ts() == nullptr) {
      throw std::invalid_argument(
          "switch_node branch reference output terminal must have a REF schema");
    }
    const auto output_compatible = [&](const TSValueTypeMetaData *expected,
                                      const TSValueTypeMetaData *actual) {
      return expected == nullptr ||
             time_series_schema_equivalent(expected, actual) ||
             time_series_value_equivalent(expected, actual) ||
             (node_spec.output_mode != SwitchOutputMode::Local &&
              graph_wiring_detail::binding_adapts_to_optional(expected, actual));
    };
    if (branch.compose && branch.deferred_output_schema != nullptr &&
        !output_compatible(branch.deferred_output_schema, terminal_schema)) {
      throw std::invalid_argument(
          "switch_node branch output schema differs from its declared deferred boundary");
    }
    if (!output_compatible(meta.output_schema, terminal_schema)) {
      throw std::invalid_argument(
          "switch_node branch output schema is incompatible with the switch output");
    }
  }

  for (const NestedGraphInputBinding &binding : spec.input_bindings) {
    if (binding.source_path.empty()) {
      throw std::invalid_argument(
          "switch_node branch input binding requires a source path");
    }
    const TSValueTypeMetaData *source_schema =
        runtime_detail::walk_input_source_schema_path(meta.input_schema,
                                                      binding.source_path);
    if (source_schema == nullptr) {
      throw std::invalid_argument(
          "switch_node branch input binding source path is out of range");
    }
    if (binding.target.node >= child_node_count) {
      throw std::invalid_argument(
          "switch_node branch input target node is out of range");
    }
    const NodeTypeMetaData *target_meta =
        spec.graph_builder.nodes()[binding.target.node].type().schema();
    const TSValueTypeMetaData *target_schema =
        target_meta != nullptr
            ? runtime_detail::walk_schema_path(target_meta->input_schema,
                                               binding.target.path, false)
            : nullptr;
    if (target_schema == nullptr) {
      throw std::invalid_argument(
          "switch_node branch input binding target path is out of range");
    }
    if (binding.source_view_schema != nullptr &&
        binding.source_view_schema->kind != TSTypeKind::SIGNAL &&
        !TSOutput::binding_compatible(source_schema, *binding.source_view_schema)) {
      throw std::invalid_argument(
          "switch_node branch input binding declared source view is incompatible with the switch input");
    }
    const TSValueTypeMetaData *effective_source =
        binding.source_view_schema != nullptr ? binding.source_view_schema
                                              : source_schema;
    if (!graph_wiring_detail::input_binds_output_schema(target_schema,
                                                        effective_source)) {
      throw std::invalid_argument(
          "switch_node branch input binding source schema is incompatible with target input");
    }
    if (branch.compose && !branch.deferred_input_schemas.empty()) {
      const std::size_t offset = branch.takes_key ? 0U : 1U;
      if (binding.source_path[0] < offset ||
          binding.source_path[0] - offset >= branch.deferred_input_schemas.size()) {
        throw std::invalid_argument(
            "switch_node branch input binding source ordinal is outside its declared deferred boundary");
      }
      const TSValueTypeMetaData *declared_root =
          branch.deferred_input_schemas[binding.source_path[0] - offset];
      if (declared_root != nullptr) {
        const TSValueTypeMetaData *declared_source =
            runtime_detail::walk_input_source_schema_path(
                declared_root, std::span<const std::size_t>{binding.source_path}.subspan(1));
        if (declared_source == nullptr ||
            !graph_wiring_detail::input_binds_output_schema(target_schema,
                                                            declared_source)) {
          throw std::invalid_argument(
              "switch_node branch input binding violates its declared deferred input boundary");
        }
      }
    }
  }
}

void validate_switch_checkpoint_mode(const SwitchNodeContext &context) {
  for (const SwitchBranch &branch : context.spec.branches) {
    if (branch.compose && branch.checkpoint_signature.empty()) {
      throw std::invalid_argument(
          "component checkpoint: deferred switch branch requires a stable checkpoint_signature");
    }
  }
  if (context.spec.default_branch.has_value() &&
      context.spec.default_branch->compose &&
      context.spec.default_branch->checkpoint_signature.empty()) {
    throw std::invalid_argument(
        "component checkpoint: deferred switch branch requires a stable checkpoint_signature");
  }
}

void activate_branch(const NodeView &view, const SwitchNodeContext &context,
                     SwitchNodeStorage &storage,
                     const SwitchBranch &branch, Value key,
                     DateTime evaluation_time) {
  // With no active branch the retired one, if any, is replaced: a key that
  // lost its value can have stopped a branch in either slot.
  const std::size_t next_slot = storage.active_slot.has_value()
                                    ? 1U - *storage.active_slot
                                    : storage.previous_slot.value_or(0U);

  // This slot contains the graph retired on the previous switch. Its
  // stop phase has already completed, so it can now be destructed and
  // its slot reused for the new branch.
  if (storage.previous_slot.has_value() &&
      *storage.previous_slot != next_slot) {
    throw std::logic_error(
        "switch_ previous graph does not occupy the reusable slot");
  }
  auto composed = compose_switch_branch(view, branch);
  if (branch.compose) {
    validate_switch_branch_spec(*view.schema(), context.spec, branch,
                                composed.spec);
  }
  // Slot reuse can give an unrelated terminal the same physical address.
  storage.terminal = {};
  storage.graphs[next_slot] = GraphValue{};
  storage.previous_slot.reset();
  storage.specs[next_slot] = std::move(composed.spec);
  storage.composition_states[next_slot] = std::move(composed.composition_state);
  const auto &spec = storage.specs[next_slot];
  storage.graphs[next_slot] =
      make_branch_graph(view, context, branch, spec, next_slot);

  auto next = storage.graphs[next_slot].view();
  auto construction_rollback =
      UnwindCleanupGuard([&] { storage.graphs[next_slot] = GraphValue{}; });
  bind_branch_inputs(view, spec, next, evaluation_time, true);
  construction_rollback.release();

  if (context.spec.output_mode == SwitchOutputMode::Forwarding) {
    GraphValue *active = storage.active_graph();
    bind_branch_output(view, context, spec, next, storage.terminal, evaluation_time, true);
    if (active != nullptr && active->has_value()) {
      active->view().stop(evaluation_time);
    }
    storage.previous_slot = storage.active_slot;
    storage.active_slot.reset();
    storage.active_key = Value{};
    storage.active_spec = nullptr;
  } else {
    // A REF switch publishes one token transition per cycle: the previous
    // token stays until the new branch's terminal is valid (see
    // switch_evaluate), so consumers never re-point through an empty
    // reference in between (#650). A value-owning switch clears as before.
    GraphValue *previous = storage.active_graph();
    const bool retiring_token = context.spec.output_mode == SwitchOutputMode::RefCopy &&
                                previous != nullptr && previous->has_value();
    switch_teardown(view, context, storage, evaluation_time, !retiring_token);
    storage.output_token_pending = retiring_token;
  }
  storage.active_slot = next_slot;
  storage.active_key = std::move(key);
  storage.active_spec = &spec;

  if (context.spec.output_mode != SwitchOutputMode::Forwarding) {
    if (bind_branch_output(view, context, spec, next, storage.terminal, evaluation_time)) {
      storage.output_token_pending = false;
    }
  }
  // Selecting a branch samples the current boundary values once.
  // This is an explicit switch_ lifecycle operation: activating an
  // input only subscribes it and must never synthesize scheduling or
  // modification state.
  next.start(evaluation_time);
  schedule_sampled_input_consumers(next, evaluation_time, spec.input_bindings);
}

// Single active child: propagate its pause directly. On resume, re-binding is
// idempotent and the active child resumes from its own cursor.
bool switch_evaluate(const NodeView &view, DateTime evaluation_time) {
  if (!view.started()) {
    return true;
  }

  auto switch_view = view.as<SwitchNodeView>();
  const auto &context =
      *static_cast<const SwitchNodeContext *>(switch_view.internal_context());
  auto &storage =
      *MemoryUtils::cast<SwitchNodeStorage>(switch_view.internal_storage());

  auto root_input = view.input(evaluation_time);
  auto root_bundle = root_input.as_bundle();
  auto key_input = root_bundle[0];

  if (!key_input.valid()) {
    // A key with no value selects no branch: stop the active one and withdraw
    // its result. The next value selects afresh, even if it is the old one.
    // Key loss can retire a second branch without an intervening activation
    // to reclaim the first one. Only the most recent branch must stay alive.
    if (storage.active_slot.has_value() && storage.previous_slot.has_value()) {
      const auto retired = *storage.previous_slot;
      storage.graphs[retired] = GraphValue{};
      storage.specs[retired] = {};
      storage.composition_states[retired] = Value{};
    }
    switch_teardown(view, context, storage, evaluation_time);
    storage.output_token_pending = false;
    return true;
  }

  if (key_input.modified() || !storage.active_slot.has_value()) {
    Value key_value{key_input.value()};
    const bool same_key = storage.active_slot.has_value() &&
                          storage.active_key.has_value() &&
                          key_value.equals(storage.active_key);

    if (!storage.active_slot.has_value() || context.spec.reload_on_ticked ||
        !same_key) {
      const SwitchBranch *branch = select_branch(context, key_value);
      if (branch == nullptr) {
        throw std::runtime_error(
            "switch_: no branch is registered for key " +
            key_value.to_string() + " (and no default branch)");
      }

      activate_branch(view, context, storage, *branch, std::move(key_value),
                      evaluation_time);
    }
  }

  if (GraphValue *active = storage.active_graph();
      active != nullptr && active->has_value()) {
    // Re-bind boundaries each cycle (cheap no-op when stable; absorbs
    // upstream REF re-points). The nested graph evaluator propagates
    // its cached next scheduled time back to this node before returning.
    const SingleNestedGraphNodeSpec &spec = *storage.active_spec;
    bind_branch_inputs(view, spec, active->view(), evaluation_time);
    const auto bind_output = [&] {
      return bind_branch_output(view, context, spec, active->view(),
                                storage.terminal, evaluation_time);
    };
    bool bound = bind_output();
    const bool complete = active->view().evaluate(evaluation_time);
    if (context.spec.output_mode == SwitchOutputMode::RefCopy) {
      // A REF terminal can become valid or repoint while evaluating the
      // child. Refresh the copied token after that mutation; value terminals
      // propagate through their forwarding endpoints without a second bind.
      bound = bind_output() || bound;
    }
    if (storage.output_token_pending && (bound || complete)) {
      // The newly selected branch supplied no token this cycle: only now is
      // the previous token retired, as the single transition of the cycle.
      // A paused child gets another chance to publish before that retirement.
      if (!bound) {
        reset_switch_output(view, context, evaluation_time);
      }
      storage.output_token_pending = false;
    }
    return complete;
  }
  return true;
}

bool switch_evaluate_impl(const void *, const NodeView &view,
                          DateTime evaluation_time) {
  return switch_evaluate(view, evaluation_time);
}

void switch_node_stop(const NodeView &view, DateTime evaluation_time) {
  auto switch_view = view.as<SwitchNodeView>();
  const auto &context =
      *static_cast<const SwitchNodeContext *>(switch_view.internal_context());
  auto &storage =
      *MemoryUtils::cast<SwitchNodeStorage>(switch_view.internal_storage());
  switch_teardown(view, context, storage, evaluation_time, false);
}

[[nodiscard]] NodeCheckpointState capture_switch_checkpoint(
    const NodeView &view, const CaptureGraphCheckpoint &capture_graph) {
  auto typed = view.as<SwitchNodeView>();
  const auto &context =
      *static_cast<const SwitchNodeContext *>(typed.internal_context());
  validate_switch_checkpoint_mode(context);
  auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(typed.internal_storage());
  NodeCheckpointState image;
  if (!storage.active_slot.has_value()) {
    return image;
  }
  const std::size_t slot = *storage.active_slot;
  const auto &graph = storage.graphs[slot];
  if (!graph.has_value() || !graph.view().started()) {
    throw std::logic_error("component checkpoint: switch active child is not started");
  }
  if (graph.view().failed_node().valid()) {
    throw std::logic_error("component checkpoint: switch child has a failed evaluation");
  }
  if (!capture_graph) {
    throw std::logic_error("component checkpoint: switch requires a child capture callback");
  }
  ChildGraphCheckpoint child;
  child.slot = slot;
  child.key = Value{storage.active_key.view()};
  child.key_last_modified_time =
      view.input(view.graph().evaluation_time()).indexed_child_at(0).last_modified_time();
  child.graph = capture_graph(graph.view());
  if (!child.graph) {
    throw std::logic_error("component checkpoint: switch child capture returned an empty image");
  }
  image.children.push_back(std::move(child));
  if (context.spec.output_mode == SwitchOutputMode::Forwarding) {
    image.endpoints.push_back(view.output(view.graph().evaluation_time()).checkpoint_forwarding());
  }
  if (storage.composition_states[slot].has_value()) {
    image.payload = Value{storage.composition_states[slot].view()};
  }
  return image;
}

void prepare_switch_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                               DateTime time, const PrepareGraphCheckpoint &prepare_graph) {
  auto typed = view.as<SwitchNodeView>();
  const auto &context =
      *static_cast<const SwitchNodeContext *>(typed.internal_context());
  validate_switch_checkpoint_mode(context);
  auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(typed.internal_storage());
  if (storage.active_slot.has_value() || storage.graphs[0].has_value() ||
      storage.graphs[1].has_value()) {
    throw std::logic_error("component checkpoint: switch restore requires a fresh instance");
  }
  const std::size_t expected_endpoints =
      !image.children.empty() && context.spec.output_mode == SwitchOutputMode::Forwarding ? 1U : 0U;
  if (image.endpoints.size() != expected_endpoints) {
    throw std::invalid_argument("component checkpoint: switch image has unexpected endpoints");
  }
  if (image.children.size() > 1) {
    throw std::invalid_argument("component checkpoint: switch image has multiple active children");
  }
  if (image.children.empty()) {
    if (image.payload.has_value()) {
      throw std::invalid_argument("component checkpoint: switch state has no active child");
    }
    return;
  }
  if (!prepare_graph) {
    throw std::logic_error("component checkpoint: switch requires child preparation");
  }
  const auto &saved = image.children.front();
  if (saved.slot >= storage.graphs.size() || !saved.key.has_value() || !saved.graph) {
    throw std::invalid_argument("component checkpoint: switch child slot or key is inconsistent");
  }
  const SwitchBranch *branch = select_branch(context, saved.key);
  if (branch == nullptr) {
    throw std::invalid_argument("component checkpoint: switch saved key has no registered branch");
  }
  auto composed = compose_switch_branch(view, *branch, &image.payload);
  if (branch->compose) {
    validate_switch_branch_spec(*view.schema(), context.spec, *branch,
                                composed.spec);
    runtime_detail::apply_deferred_prepared_entries(view, composed.spec);
  }
  storage.specs[saved.slot] = std::move(composed.spec);
  storage.composition_states[saved.slot] = std::move(composed.composition_state);
  const auto &spec = storage.specs[saved.slot];
  storage.graphs[saved.slot] =
      make_branch_graph(view, context, *branch, spec, saved.slot);
  storage.active_slot = saved.slot;
  storage.active_key = Value{saved.key.view()};
  storage.active_spec = &spec;
  storage.output_token_pending = false;
  prepare_graph(storage.graphs[saved.slot].view(), *saved.graph, time);
}

void restore_switch_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                               DateTime time, const RestoreGraphCheckpoint &restore_graph) {
  if (image.children.empty()) {
    return;
  }
  auto typed = view.as<SwitchNodeView>();
  const auto &context =
      *static_cast<const SwitchNodeContext *>(typed.internal_context());
  auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(typed.internal_storage());
  const auto &saved = image.children.front();
  auto &graph = storage.graphs[saved.slot];
  bind_branch_inputs(view, *storage.active_spec, graph.view(), time);
  restore_graph(graph.view(), *saved.graph, time);
  if (context.spec.output_mode == SwitchOutputMode::Local) {
    static_cast<void>(bind_branch_output(view, context, *storage.active_spec, graph.view(),
                                         storage.terminal, time));
  } else if (storage.active_spec->output_binding.has_value()) {
    const auto &binding = *storage.active_spec->output_binding;
    auto output = walk_ts_path(view.output(time), binding.target_path);
    // Rebuild the borrowed view without publishing the restored REF again.
    auto terminal = storage.terminal.resolve(graph.view(), *storage.active_spec, output,
                                             context.spec.output_mode);
    if (context.spec.output_mode == SwitchOutputMode::Forwarding) {
      output.restore_checkpoint_forwarding(terminal, image.endpoints.front());
    }
  }
}

void start_restored_switch(const NodeView &view, DateTime time) {
  auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(
      view.as<SwitchNodeView>().internal_storage());
  if (GraphValue *active = storage.active_graph(); active != nullptr && active->has_value()) {
    active->view().start(time);
    active->view().as_nested().propagate_schedule();
  }
}

[[nodiscard]] DateTime live_switch_schedule(const NodeView &view) {
  auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(
      view.as<SwitchNodeView>().internal_storage());
  const GraphValue *active = storage.active_graph();
  return active != nullptr && active->has_value()
             ? active->view().next_scheduled_time()
             : MAX_DT;
}

[[nodiscard]] std::string switch_checkpoint_signature(const NodeBuilder &builder) {
  const auto &context = *static_cast<const SwitchNodeContext *>(
      builder.type().ops_ref().extended_view_context);
  validate_switch_checkpoint_mode(context);
  manifest::CanonicalWriter signature;
  signature.varint(2);
  signature.varint(static_cast<std::uint8_t>(context.spec.output_mode));
  signature.varint(context.spec.reload_on_ticked);
  signature.varint(context.spec.branches.size());
  const auto append = [&](const SwitchBranch &branch, bool is_default) {
    signature.varint(is_default);
    if (!is_default) { signature.string_field(branch.key.to_string()); }
    signature.varint(static_cast<bool>(branch.compose));
    if (branch.compose) {
      signature.string_field(branch.checkpoint_signature);
      signature.varint(branch.takes_key);
      signature.varint(branch.deferred_input_schemas.size());
      for (const auto *schema : branch.deferred_input_schemas) {
        manifest::append_ts_descriptor(signature, schema);
      }
      manifest::append_ts_descriptor(signature, branch.deferred_output_schema);
      signature.varint(branch.preserve_terminal);
      return;
    }
    node_checkpoint_detail::append_input_bindings(
        signature, branch.spec.graph_builder, branch.spec.input_bindings);
    if (branch.spec.output_binding) {
      node_checkpoint_detail::append_output_binding(
          signature, branch.spec.graph_builder, *branch.spec.output_binding);
    }
  };
  for (const auto &branch : context.spec.branches) { append(branch, false); }
  if (context.spec.default_branch) { append(*context.spec.default_branch, true); }
  const auto &bytes = signature.bytes();
  return {reinterpret_cast<const char *>(bytes.data()), bytes.size()};
}

[[nodiscard]] bool switch_captures_output(const NodeView &view) {
  const auto &context = *static_cast<const SwitchNodeContext *>(
      view.as<SwitchNodeView>().internal_context());
  return context.spec.output_mode != SwitchOutputMode::Forwarding;
}

[[nodiscard]] const NodeCheckpointOps &switch_checkpoint_ops() noexcept {
  static const NodeCheckpointOps ops{
      .supported = true,
      .captures_output = false,
      .captures_output_impl = &switch_captures_output,
      .capture_impl = &capture_switch_checkpoint,
      .prepare_restore_impl = &prepare_switch_checkpoint,
      .restore_impl = &restore_switch_checkpoint,
      .start_restored_impl = &start_restored_switch,
      .live_schedule_impl = &live_switch_schedule,
      .signature_impl = &switch_checkpoint_signature,
  };
  return ops;
}
} // namespace

const void *SwitchNodeView::node_view_type_id() noexcept {
  static const char token{};
  return &token;
}

SwitchNodeView SwitchNodeView::from_node(NodeView view, const void *context) {
  if (context == nullptr) {
    throw std::logic_error("SwitchNodeView requires a typed view context");
  }
  const auto &typed_context = *static_cast<const SwitchNodeContext *>(context);
  void *storage =
      MemoryUtils::advance(view.data(), typed_context.storage_offset);
  return SwitchNodeView{std::move(view), context, storage};
}

const NodeView &SwitchNodeView::node() const noexcept { return view_; }

bool SwitchNodeView::has_active_branch() const noexcept {
  return MemoryUtils::cast<SwitchNodeStorage>(storage_)
      ->active_slot.has_value();
}

GraphValue &SwitchNodeView::active_graph_value() const noexcept {
  auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(storage_);
  return storage.graphs[*storage.active_slot];
}

const Value &SwitchNodeView::active_key() const noexcept {
  return MemoryUtils::cast<SwitchNodeStorage>(storage_)->active_key;
}

std::size_t SwitchNodeView::stored_graph_count() const noexcept {
  const auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(storage_);
  return static_cast<std::size_t>(storage.graphs[0].has_value()) +
         static_cast<std::size_t>(storage.graphs[1].has_value());
}

bool SwitchNodeView::child_graphs_use_in_place_storage() const noexcept {
  const auto &storage = *MemoryUtils::cast<SwitchNodeStorage>(storage_);
  for (const GraphValue &graph : storage.graphs) {
    if (graph.has_value() && !graph.uses_external_storage()) {
      return false;
    }
  }
  return true;
}

SwitchNodeView::SwitchNodeView(NodeView view, const void *context,
                               void *storage) noexcept
    : view_(std::move(view)), context_(context), storage_(storage) {}

NodeBuilder switch_node(NodeTypeMetaData meta, SwitchNodeSpec spec) {
  if (spec.branches.empty() && !spec.default_branch.has_value()) {
    throw std::invalid_argument("switch_node requires at least one branch");
  }
  if (meta.input_schema == nullptr || meta.input_schema->kind != TSTypeKind::TSB ||
      meta.input_schema->field_count() == 0) {
    throw std::invalid_argument("switch_node requires a non-empty TSB input schema");
  }

  const bool has_precompiled_branch =
      std::ranges::any_of(spec.branches, [](const SwitchBranch &branch) {
        return !branch.compose;
      }) ||
      (spec.default_branch.has_value() && !spec.default_branch->compose);

  const auto validate_branch = [&](const SwitchBranch &branch) {
    if (branch.deferred && !branch.compose) {
      throw std::invalid_argument(
          "switch_node deferred branch requires a compose callback");
    }
    const bool has_output = branch.compose
        ? branch.deferred_output_schema != nullptr
        : branch.spec.output_binding.has_value();
    if (has_output != (meta.output_schema != nullptr)) {
      throw std::invalid_argument(
          "switch_node branches must all produce an output exactly when the "
          "node has an output schema");
    }
    if (branch.compose && meta.output_schema != nullptr &&
        !time_series_schema_equivalent(meta.output_schema,
                                       branch.deferred_output_schema) &&
        !time_series_value_equivalent(meta.output_schema,
                                      branch.deferred_output_schema)) {
      throw std::invalid_argument(
          "switch_node deferred output schema is incompatible with the switch output");
    }
    if (branch.compose && !branch.deferred_input_schemas.empty()) {
      const std::size_t offset = branch.takes_key ? 0U : 1U;
      const std::size_t available_inputs = meta.input_schema->field_count() - offset;
      if (has_precompiled_branch
              ? branch.deferred_input_schemas.size() > available_inputs
              : branch.deferred_input_schemas.size() != available_inputs) {
        throw std::invalid_argument(
            "switch_node deferred branch input boundary count does not match the switch inputs");
      }
      const auto *input_fields = meta.input_schema->fields();
      for (std::size_t index = 0; index < branch.deferred_input_schemas.size(); ++index) {
        const TSValueTypeMetaData *declared = branch.deferred_input_schemas[index];
        const TSValueTypeMetaData *source = input_fields[offset + index].type;
        if (declared == nullptr || source == nullptr ||
            !graph_wiring_detail::input_binds_output_schema(declared, source)) {
          throw std::invalid_argument(
              "switch_node deferred branch input " + std::to_string(index) +
              " cannot bind the supplied source schema");
        }
      }
    }
    if (!branch.compose) {
      validate_switch_branch_spec(meta, spec, branch, branch.spec);
    }
  };
  for (const SwitchBranch &branch : spec.branches) {
    validate_branch(branch);
  }
  if (spec.default_branch.has_value()) {
    validate_branch(*spec.default_branch);
  }

  meta.requires_phase_runner =
      meta.requires_phase_runner ||
      std::ranges::any_of(spec.branches, [](const SwitchBranch &branch) {
        return branch.compose || branch.spec.graph_builder.requires_phase_runner();
      }) ||
      (spec.default_branch.has_value() &&
       (spec.default_branch->compose ||
        spec.default_branch->spec.graph_builder.requires_phase_runner()));
  meta.node_kind = NodeKind::Nested;
  if (meta.output_schema != nullptr) {
    const bool forwards_output =
        spec.output_mode == SwitchOutputMode::Forwarding;
    meta.output_endpoint_schema =
        forwards_output
            ? forwarding_output_endpoint_schema(meta.output_schema)
            : TSEndpointSchema::local(meta.output_schema);
  }

  NodeTypeDescriptor descriptor;
  descriptor.schema = std::move(meta);

  for (SwitchBranch &branch : spec.branches) {
    branch.owns_graph_storage = branch_owns_graph_storage(branch);
  }
  if (spec.default_branch.has_value()) {
    spec.default_branch->owns_graph_storage =
        branch_owns_graph_storage(*spec.default_branch);
  }
  const MemoryUtils::StorageLayout graph_slot_layout =
      switch_graph_slot_layout(spec);
  const auto &graph_slot_plan =
      MemoryUtils::raw_storage_plan(graph_slot_layout);
  const auto &graph_memory_plan = MemoryUtils::array_plan(graph_slot_plan, 2);
  const std::array fields{
      NodeStorageField{
          .name = switch_graph_memory_field_name,
          .plan = &graph_memory_plan,
      },
      NodeStorageField{
          .name = switch_storage_field_name,
          .plan = &MemoryUtils::plan_for<SwitchNodeStorage>(),
      },
  };
  descriptor.storage_plan = &node_storage_plan_for(descriptor.schema, fields);
  SwitchNodeStorage debug_exemplar;
  const std::size_t debug_graphs_offset = static_cast<std::size_t>(
      reinterpret_cast<const std::byte *>(&debug_exemplar.graphs) -
      reinterpret_cast<const std::byte *>(&debug_exemplar));
  descriptor.debug_fields.push_back(DebugField{
      .name = "graph[0]",
      .offset =
          descriptor.storage_plan->component(switch_storage_field_name).offset +
          debug_graphs_offset + GraphValue::debug_pointer_offset(),
      .flags = DebugFieldFlags::EmbeddedPointer,
  });
  descriptor.debug_fields.push_back(DebugField{
      .name = "graph[1]",
      .offset =
          descriptor.storage_plan->component(switch_storage_field_name).offset +
          debug_graphs_offset + sizeof(GraphValue) +
          GraphValue::debug_pointer_offset(),
      .flags = DebugFieldFlags::EmbeddedPointer,
  });

  descriptor.callbacks.stop = &switch_node_stop;
  descriptor.ops.evaluate_impl = &switch_evaluate_impl;
  descriptor.ops.storage_metrics_impl = &switch_storage_metrics;
  descriptor.ops.checkpoint_ops = &switch_checkpoint_ops();
  descriptor.ops.extended_view_type_id = SwitchNodeView::node_view_type_id();
  const auto *context = register_switch_node_context(
      std::move(spec),
      descriptor.storage_plan->component(switch_storage_field_name).offset,
      descriptor.storage_plan->component(switch_graph_memory_field_name).offset,
      graph_memory_plan.array_stride(), graph_slot_layout);
  descriptor.ops.extended_view_context = context;
  descriptor.ops.child_graph_inspection = ChildGraphInspectionOps{
      .context = context,
      .visit_impl = &visit_switch_children,
  };

  return NodeBuilder::from_descriptor(std::move(descriptor));
}
} // namespace hgraph
