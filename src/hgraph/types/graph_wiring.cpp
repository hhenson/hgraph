#include "../runtime/checkpoint_signature.h"
#include "detail/active_usage.h"
#include "detail/field_pairing.h"
#include "wiring_scalar_comparison.h"
#include <hgraph/runtime/map_node.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/manifest/schema_descriptor.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/prepared_graph.h>
#include <hgraph/types/operator_dispatch.h> // context scope stack (OperatorRegistry)
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/time_series/ts_input/impl/reference_publication.h>
#include <hgraph/types/detail/reference_child_projection.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <typeindex>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace hgraph {
namespace {
std::atomic<std::uint64_t> next_wiring_identity{1};

// Interning key: node definition identity (typeid of the static node type)
// + input edges by (producing instance, source path, target path) + the scalar
// configuration values. The output schema is implied by the node + path, so it
// is not part of the key. ``scalars`` is empty for a node with no scalar
// inputs. The node's resolved schema identity (``WiringNodeSchema``) enters the
// key because for a GENERIC node two wirings of one definition resolve to
// different schemas (e.g. const_ over int vs double) and must not dedup.
// (The NodeTypeMetaData object itself is freshly built per builder, so it
// cannot be used as identity.)
[[nodiscard]] WiringNodeSchema resolved_schema_of(const NodeBuilder &builder) {
  const auto *tm = builder.type().schema();
  if (tm == nullptr) {
    return WiringNodeSchema{};
  }
  return WiringNodeSchema{tm->input_schema,        tm->output_schema,
                          tm->error_output_schema, tm->recordable_state_schema,
                          tm->scalar_schema,       tm->state_schema};
}

struct SourceKey {
  WiringPortRef::SourceKind kind{WiringPortRef::SourceKind::Unbound};
  GraphEdgeSourceKind peered_output_kind{GraphEdgeSourceKind::Output};
  const WiringInstance *peered_node{nullptr};
  std::vector<std::size_t> peered_path{};
  const TSValueTypeMetaData *schema{nullptr};
  const TSValueTypeMetaData *observation_schema{nullptr};
  std::vector<SourceKey> structural_children{};
  std::size_t boundary_arg{static_cast<std::size_t>(-1)};
  std::vector<std::size_t> boundary_path{};
  bool captured_boundary{false};
  bool passive_member{false}; // a structural child tagged by passive()
  const WiringDelayedBindingState *delayed_state{nullptr};
  std::vector<std::size_t> delayed_path{};

  bool operator==(const SourceKey &) const noexcept = default;
};

struct InputKey {
  SourceKey source{};
  std::vector<std::size_t> target_path{};
  bool rank_dependency{true};
  // ``passive(ts)`` changes when the node runs, not its schema, so the key
  // records it per input.
  bool passive{false};

  bool operator==(const InputKey &) const noexcept = default;
};

struct InstanceKey {
  std::type_index def;
  WiringNodeSchema schema;
  std::vector<InputKey> inputs;
  Value scalars;
  std::string component{};
  // The scalars as 0.9.41 read them, where it read them another way.
  Value released_scalars{};
};

[[nodiscard]] bool same_scalars(const wiring_detail::ScalarComparison &observable, const Value &lhs, const Value &rhs) {
  if (lhs.has_value() != rhs.has_value()) { return false; }
  return !lhs.has_value() || (lhs.equals(rhs) && observable.equal(lhs, rhs));
}

// ``scalars`` with ``released`` for the field ``value``; nothing if that field
// is the same.
[[nodiscard]] Value released_scalars_of(const Value &scalars, const Value &released) {
  const auto bundle = scalars.view().as_bundle();
  std::vector<std::pair<std::string, const ValueTypeMetaData *>> fields;
  std::vector<Value> values;
  bool replaced = false;
  for (std::size_t index = 0; index < scalars.schema()->field_count; ++index) {
    const std::string_view name = scalars.schema()->fields[index].name;
    const auto field = bundle.at(index);
    const bool replace = name == "value" && field.valid() && !field.equals(released.view());
    values.push_back(replace ? Value{released} : Value{field});
    fields.emplace_back(name, replace ? released.schema() : scalars.schema()->fields[index].type);
    replaced |= replace;
  }
  if (!replaced) { return {}; }
  BundleBuilder result{ValuePlanFactory::instance().type_for(TypeRegistry::instance().un_named_bundle(fields))};
  for (std::size_t index = 0; index < values.size(); ++index) {
    if (values[index].has_value()) { result.set(index, std::move(values[index])); }
  }
  return result.build();
}

struct InstanceKeyEqual {
  wiring_detail::ScalarComparison observable_scalars;

  bool operator()(const InstanceKey &key, const InstanceKey &other) const {
    const auto &[def, schema, inputs, scalars, component, released_scalars] = key;
    if (component != other.component || def != other.def || !(schema == other.schema) ||
        inputs != other.inputs) {
      return false;
    }
    return same_scalars(observable_scalars, scalars, other.scalars) &&
           same_scalars(observable_scalars, released_scalars, other.released_scalars);
  }
};

struct InstanceKeyHash {
  std::size_t operator()(const InstanceKey &key) const {
    std::size_t h = std::hash<std::type_index>{}(key.def);
    combine(h, std::hash<std::string>{}(key.component));
    combine(h, std::hash<const void *>{}(key.schema.input));
    combine(h, std::hash<const void *>{}(key.schema.output));
    combine(h, std::hash<const void *>{}(key.schema.error_output));
    combine(h, std::hash<const void *>{}(key.schema.recordable_state));
    combine(h, std::hash<const void *>{}(key.schema.scalar));
    combine(h, std::hash<const void *>{}(key.schema.state));
    for (const auto &input : key.inputs) {
      hash_source(input.source, h);
      for (std::size_t p : input.target_path) {
        combine(h, std::hash<std::size_t>{}(p));
      }
      combine(h, std::hash<bool>{}(input.rank_dependency));
      combine(h, std::hash<bool>{}(input.passive));
      combine(h, 0xA7A7A7A7ULL); // target-path separator
    }
    combine(h, key.scalars.has_value() ? key.scalars.hash() : std::size_t{0});
    return h;
  }

private:
  static void combine(std::size_t &h, std::size_t v) noexcept {
    h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
  }

  static void hash_source(const SourceKey &source, std::size_t &h) noexcept {
    combine(h, std::hash<int>{}(static_cast<int>(source.kind)));
    combine(h, std::hash<int>{}(static_cast<int>(source.peered_output_kind)));
    combine(h, std::hash<const void *>{}(source.peered_node));
    combine(h, std::hash<const void *>{}(source.schema));
    combine(h, std::hash<const void *>{}(source.observation_schema));
    for (std::size_t p : source.peered_path) {
      combine(h, std::hash<std::size_t>{}(p));
    }
    combine(h, 0xF1F1F1F1ULL); // path separator
    for (const SourceKey &child : source.structural_children) {
      hash_source(child, h);
    }
    combine(h, 0xC8C8C8C8ULL); // children separator
    combine(h, std::hash<std::size_t>{}(source.boundary_arg));
    for (std::size_t p : source.boundary_path) {
      combine(h, std::hash<std::size_t>{}(p));
    }
    combine(h, std::hash<bool>{}(source.captured_boundary));
    combine(h, 0xB0B0B0B0ULL); // boundary separator
    combine(h, std::hash<const void *>{}(source.delayed_state));
    for (std::size_t p : source.delayed_path) {
      combine(h, std::hash<std::size_t>{}(p));
    }
    combine(h, 0xD3D3D3D3ULL); // delayed-path separator
    combine(h, std::hash<bool>{}(source.passive_member));
  }
};

[[nodiscard]] SourceKey source_key_for(const WiringPortRef &source) {
  SourceKey key{.kind = source.source_kind(), .schema = source.schema,
                .observation_schema = source.observation_schema};
  if (source.is_peered_source()) {
    key.peered_node = source.peered_node();
    key.peered_path = source.peered_path();
    key.peered_output_kind = source.peered_output_kind();
  } else if (source.is_structural_source()) {
    const auto &children = source.structural_children();
    key.structural_children.reserve(children.size());
    for (const WiringPortRef &child : children) {
      key.structural_children.push_back(source_key_for(child));
      key.structural_children.back().passive_member =
          child.arg_tag == WiringPortRef::ArgTag::Passive;
    }
  } else if (source.is_boundary_source()) {
    key.boundary_arg = source.is_captured_boundary_source()
                           ? source.boundary_capture_index()
                           : source.boundary_arg_index();
    key.boundary_path = source.boundary_path();
    key.captured_boundary = source.is_captured_boundary_source();
  } else if (source.is_delayed_source()) {
    key.delayed_state = source.delayed_state().get();
    key.delayed_path = source.delayed_path();
  }
  return key;
}

void collect_passive_members(const WiringPortRef &source,
                             std::vector<std::size_t> path,
                             std::vector<std::vector<std::size_t>> &members) {
  if (source.is_passive_usage()) {
    members.push_back(std::move(path));
    return;
  }
  if (!source.is_structural_source()) { return; }
  path.push_back(0);
  for (const WiringPortRef &child : source.structural_children()) {
    collect_passive_members(child, path, members);
    ++path.back();
  }
}

[[nodiscard]] InstanceKey make_key(std::type_index def, WiringNodeSchema schema,
                                   std::span<const WiringInputRef> inputs,
                                   const Value &scalars) {
  InstanceKey key{def, schema, {}, scalars};
  key.inputs.reserve(inputs.size());
  for (std::size_t index = 0; index < inputs.size(); ++index) {
    const WiringInputRef &input = inputs[index];
    key.inputs.push_back(InputKey{
        .source = source_key_for(input.source),
        .target_path = input.target_path.empty()
                           ? std::vector<std::size_t>{index}
                           : input.target_path,
        .rank_dependency = input.rank_dependency,
        .passive = input.source.arg_tag == WiringPortRef::ArgTag::Passive,
    });
  }
  return key;
}

[[nodiscard]] const TSValueTypeMetaData *
output_schema_of(const WiringInstance &instance) {
  const auto *meta = instance.builder.type().schema();
  return meta != nullptr ? meta->output_schema : nullptr;
}

struct StructuralRefNodeTag {};

void start_structural_ref_node(const NodeView &view, DateTime evaluation_time) {
  auto root = view.input(evaluation_time);
  auto bundle = root.as_bundle();
  auto input = bundle.field("ts");
  auto &publisher = *static_cast<detail::PreparedReferencePublication *>(view.runtime_cache());
  publisher = detail::PreparedReferencePublication{input, view.output(evaluation_time), evaluation_time};
}

void stop_structural_ref_node(const NodeView &view, DateTime) {
  *static_cast<detail::PreparedReferencePublication *>(view.runtime_cache()) = {};
}

void evaluate_structural_ref_node(const NodeView &view,
                                  DateTime evaluation_time) {
  // The native state binding and every finite route/write slot were fixed at
  // start. Owning changed REF tokens retain their existing lifetime protocol.
  const auto &publisher = *static_cast<const detail::PreparedReferencePublication *>(view.runtime_cache());
  static_cast<void>(publisher.publish(evaluation_time));
}

/** The input type of one source of a structural REF. The source keeps its own
    type, and with it its REF-ness, unless its bundle fields are in another
    order than declared: a reference is read by the positions of its declared
    type, so it must name the adapter that pairs the fields by name (WIR-15),
    not the source (hgraph#2556). That adapter holds values, so it is asked for
    by the declared value type. */
[[nodiscard]] const TSValueTypeMetaData *
structural_ref_source_schema(const TSValueTypeMetaData *declared,
                             const TSValueTypeMetaData *source) {
  return time_series_reorders_bundle_fields(source, declared)
             ? TypeRegistry::instance().dereference(declared)
             : source;
}

/** The ts-input schema preserving the SOURCE children's REF-ness.
    A REF-typed child keeps its REF schema so an emptied reference is
    an ordinary VALUE tick on this node's input (hgraph parity:
    UNBIND IS SILENT, so notification must not depend on the deref'd
    write-through - linking_strategies.rst). A whole REF source keeps
    its REF schema for the same reason, and so the node republishes the
    upstream token itself: read through the value schema, the input would
    land on its from-REF alternative and the published reference would
    name that adapter instead. Falls back to the deref'd target schema
    when the source shape cannot be preserved. */
[[nodiscard]] const TSValueTypeMetaData *
structural_ref_input_ts_schema(const TSValueTypeMetaData *target_schema,
                               const WiringPortRef &source) {
  if (!source.is_structural_source()) {
    return source.schema != nullptr && source.schema->kind == TSTypeKind::REF
               ? structural_ref_source_schema(target_schema, source.schema)
               : target_schema;
  }
  const auto &children = source.structural_children();
  if (children.empty()) {
    return target_schema;
  }
  const bool is_list = target_schema->kind == TSTypeKind::TSL;
  if (!is_list && (target_schema->kind != TSTypeKind::TSB ||
                   children.size() != target_schema->field_count())) {
    return target_schema;
  }
  std::vector<const TSValueTypeMetaData *> schemas;
  schemas.reserve(children.size());
  for (std::size_t index = 0; index < children.size(); ++index) {
    if (children[index].schema == nullptr) {
      return target_schema;
    }
    schemas.push_back(structural_ref_source_schema(
        is_list ? target_schema->element_ts()
                : target_schema->fields()[index].type,
        children[index].schema));
  }
  auto &registry = TypeRegistry::instance();
  if (is_list) {
    return std::ranges::all_of(schemas, [&](const auto *schema) {
             return schema == schemas.front();
           })
               ? registry.tsl(schemas.front(), schemas.size())
               : target_schema;
  }
  std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
  fields.reserve(schemas.size());
  for (std::size_t index = 0; index < schemas.size(); ++index) {
    fields.emplace_back(target_schema->fields()[index].name, schemas[index]);
  }
  return registry.un_named_tsb(fields);
}

[[nodiscard]] NodeBuilder
structural_ref_node_builder(const TSValueTypeMetaData *target_schema,
                            const WiringPortRef &source) {
  if (target_schema == nullptr) {
    throw std::logic_error("structural REF node requires a target schema");
  }

  auto &registry = TypeRegistry::instance();
  const auto *ts_schema = structural_ref_input_ts_schema(target_schema, source);
  const auto *input_schema = registry.un_named_tsb({{"ts", ts_schema}});
  const auto *output_schema = registry.ref(target_schema);

  NodeTypeMetaData schema;
  schema.display_name = "structural_ref";
  schema.input_schema = input_schema;
  schema.output_schema = output_schema;
  schema.node_kind = NodeKind::Compute;
  // NO validity gating (an explicitly EMPTY required set - nullopt
  // would mean "all fields"): the node must re-evaluate when the
  // source goes INVALID too, so consumers observe the emptied
  // reference (race re-races on winner invalidation).
  schema.valid_inputs.emplace();

  NodeCallbacks callbacks;
  callbacks.start = &start_structural_ref_node;
  callbacks.stop = &stop_structural_ref_node;
  callbacks.evaluate = &evaluate_structural_ref_node;

  std::array<WiringPortRef, 1> inputs{source};
  const std::array<NodeStorageField, 1> cache_fields{{
      {node_runtime_cache_field, &MemoryUtils::plan_for<detail::PreparedReferencePublication>()}}};
  NodeTypeDescriptor descriptor;
  descriptor.storage_plan = &node_storage_plan_for(schema, cache_fields);
  descriptor.schema = std::move(schema);
  descriptor.callbacks = std::move(callbacks);
  static const int runtime_identity{0};
  NodeBuilder builder = NodeBuilder::from_canonical_descriptor(std::move(descriptor), &runtime_identity);
  builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
      input_schema,
      std::span<const WiringPortRef>{inputs.data(), inputs.size()}));
  builder.label("structural_ref");
  return builder;
}

[[nodiscard]] WiringPortRef make_delayed_port_tree(
    Wiring *wiring, const TSValueTypeMetaData *schema,
    std::vector<std::shared_ptr<WiringDelayedBindingState>> &leaves) {
  if (schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl()) {
    std::vector<WiringPortRef> children;
    children.reserve(schema->fixed_size());
    for (std::size_t index = 0; index < schema->fixed_size(); ++index) {
      children.push_back(
          make_delayed_port_tree(wiring, schema->element_ts(), leaves));
    }
    return WiringPortRef::structural_source(schema, std::move(children));
  }
  if (schema->kind == TSTypeKind::TSB) {
    std::vector<WiringPortRef> children;
    children.reserve(schema->field_count());
    for (std::size_t index = 0; index < schema->field_count(); ++index) {
      children.push_back(
          make_delayed_port_tree(wiring, schema->fields()[index].type, leaves));
    }
    return WiringPortRef::structural_source(schema, std::move(children));
  }

  auto state =
      std::make_shared<WiringDelayedBindingState>(WiringDelayedBindingState{
          .wiring = wiring,
          .schema = schema,
      });
  leaves.push_back(state);
  return WiringPortRef::delayed_source(std::move(state), {}, schema);
}

[[nodiscard]] WiringPortRef
project_source_component(const WiringPortRef &source, std::size_t index,
                         const TSValueTypeMetaData *schema) {
  if (source.is_structural_source()) {
    if (index >= source.structural_children().size()) {
      throw std::invalid_argument(
          "delayed_binding structural source has the wrong number of children");
    }
    return source.structural_children()[index];
  }
  if (source.is_peered_source()) {
    std::vector<std::size_t> path = source.peered_path();
    path.push_back(index);
    return WiringPortRef::peered_source(source.peered_node(), std::move(path),
                                        schema, source.peered_output_kind());
  }
  if (source.is_boundary_source()) {
    std::vector<std::size_t> path = source.boundary_path();
    path.push_back(index);
    return source.projected_boundary_source(std::move(path), schema);
  }
  if (source.is_delayed_source()) {
    std::vector<std::size_t> path = source.delayed_path();
    path.push_back(index);
    return source.projected_delayed_source(std::move(path), schema);
  }
  if (source.is_null_source()) {
    return WiringPortRef::null_source(schema);
  }
  throw std::invalid_argument("delayed_binding cannot bind an unbound source");
}

struct DelayedLeafBinding {
  std::shared_ptr<WiringDelayedBindingState> state{};
  WiringPortRef source{};
};

void collect_delayed_leaf_bindings(const WiringPortRef &placeholder,
                                   const WiringPortRef &source,
                                   std::vector<DelayedLeafBinding> &bindings) {
  if (placeholder.is_structural_source()) {
    const auto &children = placeholder.structural_children();
    if (source.is_structural_source() &&
        source.structural_children().size() != children.size()) {
      throw std::invalid_argument(
          "delayed_binding structural source has the wrong number of children");
    }
    for (std::size_t index = 0; index < children.size(); ++index) {
      collect_delayed_leaf_bindings(
          children[index],
          project_source_component(source, index, children[index].schema),
          bindings);
    }
    return;
  }

  if (!placeholder.is_delayed_source()) {
    throw std::logic_error(
        "delayed_binding placeholder tree contains a non-delayed leaf");
  }
  if (source.is_structural_source()) {
    throw std::invalid_argument(
        "a dynamic structural source must be materialized before "
        "delayed_binding can bind it");
  }
  if (source.is_delayed_source() &&
      source.delayed_state() == placeholder.delayed_state()) {
    throw std::runtime_error("delayed_binding cannot bind directly to itself");
  }
  bindings.push_back(DelayedLeafBinding{placeholder.delayed_state(), source});
}

[[nodiscard]] WiringPortRef
project_delayed_source(WiringPortRef source, const WiringPortRef &delayed) {
  const auto &path = delayed.delayed_path();
  if (source.is_structural_source()) {
    for (const std::size_t component : path) {
      if (!source.is_structural_source() ||
          component >= source.structural_children().size()) {
        throw std::logic_error("delayed_binding projection does not match the "
                               "bound structural source");
      }
      source = source.structural_children()[component];
    }
  } else if (source.is_peered_source()) {
    std::vector<std::size_t> source_path = source.peered_path();
    source_path.insert(source_path.end(), path.begin(), path.end());
    source = WiringPortRef::peered_source(
        source.peered_node(), std::move(source_path), delayed.schema,
        source.peered_output_kind());
  } else if (source.is_boundary_source()) {
    std::vector<std::size_t> source_path = source.boundary_path();
    source_path.insert(source_path.end(), path.begin(), path.end());
    source = source.projected_boundary_source(std::move(source_path),
                                              delayed.schema);
  } else if (source.is_null_source()) {
    source = WiringPortRef::null_source(delayed.schema);
  } else {
    throw std::logic_error(
        "delayed_binding resolved to an unsupported wiring source");
  }

  source.schema = delayed.schema;
  source.arg_tag = delayed.arg_tag;
  return source;
}

[[nodiscard]] WiringPortRef resolve_delayed_source_impl(
    const WiringPortRef &source,
    std::vector<const WiringDelayedBindingState *> &resolving) {
  if (!source.is_delayed_source()) {
    return source;
  }

  const auto &state = source.delayed_state();
  if (state == nullptr || !state->source.has_value()) {
    throw std::logic_error(
        "Wiring::finish encountered an unbound delayed_binding");
  }
  if (std::ranges::find(resolving, state.get()) != resolving.end()) {
    throw std::runtime_error(
        "Wiring::finish detected a cycle between delayed_binding placeholders");
  }

  resolving.push_back(state.get());
  auto pop = make_scope_exit([&] { resolving.pop_back(); });
  WiringPortRef resolved =
      resolve_delayed_source_impl(*state->source, resolving);
  return project_delayed_source(std::move(resolved), source);
}

[[nodiscard]] WiringPortRef
resolve_delayed_source(const WiringPortRef &source) {
  std::vector<const WiringDelayedBindingState *> resolving;
  return resolve_delayed_source_impl(source, resolving);
}

void collect_producers(
    const WiringPortRef &source, std::vector<const WiringInstance *> &producers,
    const std::unordered_set<const WiringInstance *> &owned) {
  if (source.is_delayed_source()) {
    collect_producers(resolve_delayed_source(source), producers, owned);
    return;
  }
  if (source.is_peered_source()) {
    // Foreign producers (outer captures) rank in the OUTER graph;
    // inside the child they behave as boundary inputs.
    if (owned.contains(source.peered_node())) {
      producers.push_back(source.peered_node());
    }
    return;
  }
  if (source.is_null_source() || source.is_boundary_source()) {
    return;
  }
  if (source.is_unbound_source()) {
    throw std::logic_error(
        "Wiring::finish encountered an unbound wiring source");
  }
  for (const WiringPortRef &child : source.structural_children()) {
    collect_producers(child, producers, owned);
  }
}

// Restoring an ingress baseline changes the source endpoint itself. Keep this
// ownership explicit: a source admitted by one component input cannot also
// feed an unrelated consumer or another independently restored input.
void validate_checkpoint_ingress_consumers(
    const std::vector<const WiringInstance *> &all,
    const std::unordered_set<const WiringInstance *> &owned,
    const std::unordered_set<const WiringInstance *> *escaped_outputs) {
  std::unordered_map<const WiringInstance *, const WiringInstance *> ingresses;
  for (const auto *instance : all) {
    if (instance->builder.checkpoint_identity().component.empty() ||
        !instance->builder.type().ops_ref().checkpoint_ops->boundary_input) {
      continue;
    }
    for (const auto &input : instance->inputs) {
      const auto *producer = input.source.peered_node_or_null();
      if (producer == nullptr || !producer->builder.checkpoint_identity().component.empty()) {
        continue;
      }
      if (!owned.contains(producer)) {
        throw std::invalid_argument("component checkpoint: ingress source must belong to the enclosing graph");
      }
      if (!ingresses.emplace(producer, instance).second) {
        throw std::invalid_argument("component checkpoint: sharing an ingress source between component inputs is unsupported");
      }
    }
  }
  for (const auto &[producer, boundary] : ingresses) {
    if (escaped_outputs != nullptr && escaped_outputs->contains(producer)) {
      throw std::invalid_argument("component checkpoint: ingress source cannot escape its component input");
    }
  }
  if (ingresses.empty()) { return; }
  // One pass over the edges, asking of each producer whether it is an ingress
  // source owned by a different input. Walking every edge again for each
  // ingress made this cost ingresses times edges.
  std::vector<const WiringInstance *> dependencies;
  for (const auto *consumer : all) {
    for (const auto &input : consumer->inputs) {
      dependencies.clear();
      collect_producers(input.source, dependencies, owned);
      for (const auto *producer : dependencies) {
        const auto ingress = ingresses.find(producer);
        if (ingress != ingresses.end() && ingress->second != consumer) {
          throw std::invalid_argument("component checkpoint: ingress source is consumed outside its selected component input");
        }
      }
    }
  }
}

// One edge emitter for both finish flavours. A boundary source is only
// legal when compiling a sub-graph (``boundary_bindings`` supplied): it
// becomes a nested-graph input binding (outer input root path =
// {arg} + boundary path) instead of an edge.
/**
 * Outer-port CAPTURES (nested_graphs.rst, "Outer-port capture"): a
 * peered source whose producer is not part of this wiring converts
 * to a fresh boundary argument appended after the declared inputs;
 * the outer refs are reported for the caller to bind.
 */
struct OuterCaptureCollector {
  std::size_t base_index{0};
  std::vector<WiringPortRef> captured{};
  std::vector<std::optional<std::size_t>> capture_remap{};
  bool frozen{false};

  [[nodiscard]] std::size_t index_for(const WiringPortRef &outer) {
    for (std::size_t index = 0; index < captured.size(); ++index) {
      if (captured[index].same_source_as(outer)) {
        return index;
      }
    }
    if (frozen) {
      throw std::logic_error("sub-graph discovered an outer capture after "
                             "boundary ordinals were finalized");
    }
    captured.push_back(outer);
    return captured.size() - 1;
  }

  [[nodiscard]] std::size_t
  boundary_ordinal(const WiringPortRef &source) const {
    if (!source.is_captured_boundary_source()) {
      return source.boundary_arg_index();
    }
    const std::size_t capture_index = source.boundary_capture_index();
    if (!capture_remap.empty()) {
      if (capture_index >= capture_remap.size() ||
          !capture_remap[capture_index].has_value()) {
        throw std::logic_error("sub-graph referenced a pruned outer capture");
      }
      return base_index + *capture_remap[capture_index];
    }
    if (capture_index >= captured.size()) {
      throw std::logic_error(
          "captured sub-graph boundary index is out of range");
    }
    return base_index + capture_index;
  }
};

[[nodiscard]] std::optional<std::size_t> structural_boundary_ordinal(
    const WiringPortRef &source, const OuterCaptureCollector &captures) {
  std::optional<std::size_t> ordinal;
  std::vector<std::size_t> expected_path;

  const auto matches_boundary = [&](const auto &self,
                                    const WiringPortRef &part) -> bool {
    if (part.is_null_source()) {
      return true;
    }
    if (part.is_boundary_source()) {
      if (part.boundary_path() != expected_path) {
        return false;
      }
      const std::size_t part_ordinal = captures.boundary_ordinal(part);
      if (ordinal.has_value() && *ordinal != part_ordinal) {
        return false;
      }
      ordinal = part_ordinal;
      return true;
    }
    if (!part.is_structural_source()) {
      return false;
    }

    const auto &children = part.structural_children();
    for (std::size_t index = 0; index < children.size(); ++index) {
      expected_path.push_back(index);
      const bool matches = self(self, children[index]);
      expected_path.pop_back();
      if (!matches) {
        return false;
      }
    }
    return true;
  };

  if (!source.is_structural_source() ||
      !matches_boundary(matches_boundary, source)) {
    return std::nullopt;
  }
  return ordinal;
}

/**
 * The external service endpoints of a sub-graph and the projections of them
 * that it reads. Each projection is a boundary argument of its own, as for an
 * outer capture: the enclosing wiring projects it with an ordinary edge, which
 * follows a REF endpoint. A path below the endpoint's own argument cannot.
 */
struct ExternalSources {
  using Key = std::tuple<const WiringInstance *, std::vector<std::size_t>,
                         const TSValueTypeMetaData *>;

  std::unordered_map<const WiringInstance *, std::size_t> endpoints{};
  std::map<Key, std::size_t> projections{};

  [[nodiscard]] static Key key_of(const WiringPortRef &source) {
    return {source.peered_node(), source.peered_path(), source.schema};
  }

  [[nodiscard]] std::optional<std::size_t>
  ordinal_of(const WiringPortRef &source) const {
    const auto endpoint = endpoints.find(source.peered_node());
    if (endpoint == endpoints.end()) {
      return std::nullopt;
    }
    return source.peered_path().empty() ? endpoint->second
                                        : projections.at(key_of(source));
  }
};

template <typename Visit>
void visit_external_projections(
    const WiringPortRef &source,
    const std::unordered_set<const WiringInstance *> &external,
    const Visit &visit) {
  if (source.is_delayed_source()) {
    visit_external_projections(resolve_delayed_source(source), external, visit);
  } else if (source.is_peered_source()) {
    if (!source.peered_path().empty() &&
        external.contains(source.peered_node())) {
      visit(source);
    }
  } else if (source.is_structural_source()) {
    for (const WiringPortRef &child : source.structural_children()) {
      visit_external_projections(child, external, visit);
    }
  }
}

void collect_outer_captures(
    const WiringPortRef &source,
    const std::unordered_set<const WiringInstance *> &owned,
    const std::unordered_set<const WiringInstance *> &external,
    OuterCaptureCollector &captures) {
  if (source.is_delayed_source()) {
    collect_outer_captures(resolve_delayed_source(source), owned, external,
                           captures);
    return;
  }
  if (source.is_peered_source()) {
    const auto *producer = source.peered_node();
    if (!owned.contains(producer) && !external.contains(producer)) {
      static_cast<void>(captures.index_for(source));
    }
    return;
  }
  if (!source.is_structural_source()) {
    return;
  }
  for (const WiringPortRef &child : source.structural_children()) {
    collect_outer_captures(child, owned, external, captures);
  }
}

void collect_child_captures(
    const std::vector<const WiringInstance *> &all,
    const std::optional<WiringPortRef> &output,
    const std::unordered_set<const WiringInstance *> &owned_instances,
    const std::unordered_set<const WiringInstance *> &external_instance_set,
    OuterCaptureCollector &captures) {
  for (const WiringInstance *instance : all) {
    for (const WiringInputRef &input : instance->inputs) {
      collect_outer_captures(input.source, owned_instances,
                             external_instance_set, captures);
    }
  }
  if (output.has_value()) {
    collect_outer_captures(*output, owned_instances, external_instance_set,
                           captures);
  }
  captures.frozen = true;
}

void emit_edges(
    const WiringPortRef &source, const std::vector<std::size_t> &target_path,
    const std::unordered_map<const WiringInstance *, std::size_t> &index_of,
    const ExternalSources *external_sources,
    GraphBuilder &graph_builder, std::size_t target_node,
    std::vector<NestedGraphInputBinding> *boundary_bindings,
    OuterCaptureCollector *captures) {
  if (source.is_delayed_source()) {
    emit_edges(resolve_delayed_source(source), target_path, index_of,
               external_sources, graph_builder, target_node, boundary_bindings,
               captures);
    return;
  }
  const auto *view_schema = source.declared_source_view();
  if (view_schema != nullptr && view_schema->kind == TSTypeKind::SIGNAL) {
    view_schema = nullptr;
  }
  if (source.is_peered_source()) {
    if (external_sources != nullptr) {
      const auto external = external_sources->ordinal_of(source);
      if (external.has_value()) {
        boundary_bindings->push_back(NestedGraphInputBinding{
            .source_path = {*external},
            .target =
                NestedGraphEndpoint{.node = target_node, .path = target_path},
            .source_view_schema = view_schema,
        });
        return;
      }
    }
    const auto it = index_of.find(source.peered_node());
    if (it == index_of.end()) {
      // A FOREIGN producer: an outer-wiring port referenced
      // inside a sub-graph compose (closure capture).
      if (boundary_bindings == nullptr || captures == nullptr) {
        throw std::logic_error(
            "Wiring::finish encountered a port from a different wiring; "
            "outer-port capture "
            "applies only inside a sub-graph compile (map_/switch_ child)");
      }
      boundary_bindings->push_back(NestedGraphInputBinding{
          .source_path = {captures->base_index + captures->index_for(source)},
          .target =
              NestedGraphEndpoint{.node = target_node, .path = target_path},
          .source_view_schema = view_schema,
      });
      return;
    }
    graph_builder.add_edge(GraphEdge{
        .source_node =
            make_graph_edge_source(it->second, source.peered_output_kind()),
        .source_path = source.peered_path(),
        .target_node = target_node,
        .target_path = target_path,
    }, view_schema);
    return;
  }
  if (source.is_null_source()) {
    return;
  }
  if (source.is_boundary_source()) {
    if (boundary_bindings == nullptr ||
        (source.is_captured_boundary_source() && captures == nullptr)) {
      throw std::logic_error("Wiring::finish encountered a sub-graph boundary "
                             "source; compile with finish_subgraph "
                             "instead");
    }
    std::vector<std::size_t> source_path;
    source_path.reserve(1 + source.boundary_path().size());
    source_path.push_back(captures != nullptr
                              ? captures->boundary_ordinal(source)
                              : source.boundary_arg_index());
    source_path.insert(source_path.end(), source.boundary_path().begin(),
                       source.boundary_path().end());
    boundary_bindings->push_back(NestedGraphInputBinding{
        .source_path = std::move(source_path),
        .target = NestedGraphEndpoint{.node = target_node, .path = target_path},
        .source_view_schema = view_schema,
    });
    return;
  }
  if (source.is_unbound_source()) {
    throw std::logic_error(
        "Wiring::finish encountered an unbound wiring source");
  }
  const auto &children = source.structural_children();
  for (std::size_t index = 0; index < children.size(); ++index) {
    std::vector<std::size_t> child_target_path = target_path;
    child_target_path.push_back(index);
    emit_edges(children[index], child_target_path, index_of, external_sources,
               graph_builder, target_node, boundary_bindings, captures);
  }
}

struct RankedGraphBuild {
  GraphBuilder graph_builder{};
  std::unordered_map<const WiringInstance *, std::size_t> index_of{};
};

struct OutputReaders {
  bool python{false};
  bool native{false};
};

[[nodiscard]] bool
supports_output_value_storage(const TSValueTypeMetaData *schema) noexcept {
  while (schema != nullptr && schema->kind == TSTypeKind::TSD) {
    schema = schema->element_ts();
  }
  return schema != nullptr && schema->kind == TSTypeKind::TS;
}

void collect_output_reader(
    const WiringPortRef &source, bool python_reader,
    const std::unordered_set<const WiringInstance *> &owned,
    std::unordered_map<const WiringInstance *, OutputReaders> &readers) {
  if (source.is_delayed_source()) {
    collect_output_reader(resolve_delayed_source(source), python_reader, owned,
                          readers);
    return;
  }
  if (source.is_peered_source()) {
    const WiringInstance *producer = source.peered_node();
    if (!owned.contains(producer) ||
        source.peered_output_kind() != GraphEdgeSourceKind::Output) {
      return;
    }
    auto &entry = readers[producer];
    // Child projections and other structural access can require native
    // value views even when the terminal callable is Python.
    const bool plain_root = source.peered_path().empty();
    if (python_reader && plain_root) {
      entry.python = true;
    } else {
      entry.native = true;
    }
    return;
  }
  if (!source.is_structural_source()) {
    return;
  }
  for (const WiringPortRef &child : source.structural_children()) {
    collect_output_reader(child, python_reader, owned, readers);
  }
}

void collect_escaped_output_producers(
    const WiringPortRef &source,
    const std::unordered_map<const WiringInstance *, std::size_t>
        &external_sources,
    std::unordered_set<const WiringInstance *> &escaped_outputs) {
  if (source.is_peered_source()) {
    if (source.peered_output_kind() == GraphEdgeSourceKind::Output &&
        !external_sources.contains(source.peered_node())) {
      escaped_outputs.insert(source.peered_node());
    }
    return;
  }
  if (!source.is_structural_source()) {
    return;
  }
  for (const WiringPortRef &child : source.structural_children()) {
    collect_escaped_output_producers(child, external_sources,
                                     escaped_outputs);
  }
}

void select_output_value_storage(
    std::deque<WiringInstance> &instances,
    const std::unordered_set<const WiringInstance *> &owned,
    const std::unordered_set<const WiringInstance *> *escaped_outputs) {
  std::unordered_map<const WiringInstance *, OutputReaders> readers;
  readers.reserve(owned.size());
  for (WiringInstance &instance : instances) {
    instance.builder.output_value_storage(ValueStorageVariant::Native);
    if (!owned.contains(&instance)) {
      continue;
    }
    const auto *consumer_schema = instance.builder.type().schema();
    const bool python_reader =
        consumer_schema != nullptr && consumer_schema->uses_python_values;
    for (const WiringInputRef &input : instance.inputs) {
      collect_output_reader(input.source, python_reader, owned, readers);
    }
  }
  if (escaped_outputs != nullptr) {
    for (const WiringInstance *producer : *escaped_outputs) {
      if (owned.contains(producer)) {
        readers[producer].native = true;
      }
    }
  }

  for (WiringInstance &instance : instances) {
    if (!owned.contains(&instance)) {
      continue;
    }
    const auto *producer_schema = instance.builder.type().schema();
    const auto found = readers.find(&instance);
    if (producer_schema == nullptr || !producer_schema->has_output() ||
        !supports_output_value_storage(producer_schema->output_schema) ||
        !instance.builder.output_endpoint().empty() ||
        found == readers.end() || !found->second.python) {
      continue;
    }
    const bool python_only =
        producer_schema->uses_python_values && !found->second.native;
    instance.builder.output_value_storage(
        python_only ? ValueStorageVariant::PythonOnly
                    : ValueStorageVariant::NativeWithPythonCache);
  }
}

[[nodiscard]] std::vector<const WiringInstance *> reachable_instances(
    const std::deque<WiringInstance> &instances,
    const std::unordered_set<const WiringInstance *> *escaped_outputs = nullptr,
    const std::unordered_set<const WiringInstance *> *external = nullptr) {
  std::unordered_set<const WiringInstance *> owned;
  for (const auto &instance : instances) {
    if (external == nullptr || !external->contains(&instance)) {
      owned.insert(&instance);
    }
  }

  std::unordered_set<const WiringInstance *> live;
  std::vector<const WiringInstance *> pending;
  const auto retain = [&](const WiringInstance *instance) {
    if (owned.contains(instance) && live.insert(instance).second) {
      pending.push_back(instance);
    }
  };
  for (const auto &instance : instances) {
    const auto *schema = instance.builder.type().schema();
    if (schema != nullptr && !schema->has_output()) {
      retain(&instance);
    }
  }
  if (escaped_outputs != nullptr) {
    for (const auto *instance : *escaped_outputs) {
      retain(instance);
    }
  }

  std::vector<const WiringInstance *> producers;
  while (!pending.empty()) {
    const auto *instance = pending.back();
    pending.pop_back();
    // Feedback/passive inputs still require their producers even when they
    // impose no topological ordering constraint.
    for (const auto &input : instance->inputs) {
      producers.clear();
      collect_producers(input.source, producers, owned);
      for (const auto *producer : producers) {
        retain(producer);
      }
    }
    for (const auto *producer : instance->rank_dependencies) {
      retain(producer);
    }
  }

  std::vector<const WiringInstance *> all;
  all.reserve(live.size());
  for (const auto &instance : instances) {
    if (live.contains(&instance)) {
      all.push_back(&instance);
    }
  }
  return all;
}

void prune_outer_captures(
    OuterCaptureCollector &captures,
    const std::vector<const WiringInstance *> &all,
    const std::optional<WiringPortRef> &output) {
  std::unordered_set<std::size_t> used;
  const auto collect = [&](const auto &self, const WiringPortRef &source) -> void {
    if (source.is_delayed_source()) {
      self(self, resolve_delayed_source(source));
    } else if (source.is_captured_boundary_source()) {
      used.insert(source.boundary_capture_index());
    } else if (source.is_structural_source()) {
      for (const auto &child : source.structural_children()) {
        self(self, child);
      }
    }
  };
  for (const auto *instance : all) {
    for (const auto &input : instance->inputs) {
      collect(collect, input.source);
    }
  }
  if (output.has_value()) {
    collect(collect, *output);
  }
  auto original = std::move(captures.captured);
  captures.captured.clear();
  captures.capture_remap.resize(original.size());
  for (std::size_t index = 0; index < original.size(); ++index) {
    if (used.contains(index)) {
      captures.capture_remap[index] = captures.captured.size();
      captures.captured.push_back(std::move(original[index]));
    }
  }
}

// The one rank-and-build pass behind both ``finish`` flavours: Kahn
// topological sort (an input edge is producer -> consumer; insertion
// order breaks ties), then nodes + edges into a GraphBuilder.
[[nodiscard]] RankedGraphBuild
build_ranked_graph(std::deque<WiringInstance> &instances,
                   const std::vector<const WiringInstance *> &all,
                   std::vector<NestedGraphInputBinding> *boundary_bindings,
                   OuterCaptureCollector *captures = nullptr,
                   const ExternalSources *external_sources = nullptr,
                   const std::unordered_set<const WiringInstance *>
                       *escaped_outputs = nullptr,
                   const std::unordered_map<const WiringInstance *, std::size_t>
                       *logical_ids = nullptr) {
  std::unordered_set<const WiringInstance *> owned{all.begin(), all.end()};
  validate_checkpoint_ingress_consumers(all, owned, escaped_outputs);
  select_output_value_storage(instances, owned, escaped_outputs);

  std::unordered_map<const WiringInstance *, std::size_t> indegree;
  std::unordered_map<const WiringInstance *,
                     std::vector<const WiringInstance *>>
      consumers;
  for (const WiringInstance *instance : all) {
    indegree.try_emplace(instance, 0);
  }
  for (const WiringInstance *instance : all) {
    for (const auto &input : instance->inputs) {
      if (!input.rank_dependency) {
        continue;
      }
      std::vector<const WiringInstance *> producers;
      collect_producers(input.source, producers, owned);
      for (const WiringInstance *producer : producers) {
        ++indegree[instance];
        consumers[producer].push_back(instance);
      }
    }
    for (const WiringInstance *producer : instance->rank_dependencies) {
      if (producer == nullptr || !owned.contains(producer)) {
        continue;
      }
      ++indegree[instance];
      consumers[producer].push_back(instance);
    }
  }

  const auto is_push_source = [](const WiringInstance *instance) {
    const auto *schema = instance->builder.type().schema();
    return schema != nullptr && schema->node_kind == NodeKind::PushSource;
  };

  std::deque<const WiringInstance *> ready_push_sources;
  std::deque<const WiringInstance *> ready;
  for (const WiringInstance *instance :
       all) // insertion order → stable tie-break
  {
    if (is_push_source(instance) && indegree[instance] != 0) {
      throw std::invalid_argument(
          "Push source nodes cannot have rank dependencies" +
          (logical_ids ? " (node " + std::to_string(logical_ids->at(instance)) + ")" : ""));
    }
    if (indegree[instance] == 0) {
      (is_push_source(instance) ? ready_push_sources : ready)
          .push_back(instance);
    }
  }

  std::vector<const WiringInstance *> ranked;
  ranked.reserve(all.size());
  while (!ready_push_sources.empty() || !ready.empty()) {
    auto &next = !ready_push_sources.empty() ? ready_push_sources : ready;
    const WiringInstance *instance = next.front();
    next.pop_front();
    ranked.push_back(instance);
    for (const WiringInstance *consumer : consumers[instance]) {
      if (--indegree[consumer] == 0) {
        (is_push_source(consumer) ? ready_push_sources : ready)
            .push_back(consumer);
      }
    }
  }

  if (ranked.size() != all.size()) {
    auto name_of = [logical_ids](const WiringInstance *instance) {
      if (logical_ids != nullptr) {
        return "node " + std::to_string(logical_ids->at(instance));
      }
      const auto &builder = instance->builder;
      std::string label = std::string{builder.label()};
      if (!label.empty()) {
        return label;
      }
      const auto *meta = builder.type().schema();
      return meta != nullptr && meta->display_name != nullptr
                 ? std::string{meta->display_name}
                 : std::string{"<unnamed>"};
    };

    // Follow one unresolved predecessor per blocked node. This identifies an
    // actual cycle, even if the first blocked node is merely downstream of one.
    std::unordered_map<const WiringInstance *, std::size_t> visited;
    std::vector<std::string> waits;
    const WiringInstance *current = *std::ranges::find_if(all, [&](const auto *item) {
      return indegree.at(item) != 0;
    });
    while (!visited.contains(current)) {
      visited.emplace(current, waits.size());
      const WiringInstance *previous = nullptr;
      std::string reason = " ordering";
      for (const auto &input : current->inputs) {
        if (!input.rank_dependency) {
          continue;
        }
        std::vector<const WiringInstance *> producers;
        collect_producers(input.source, producers, owned);
        const auto it = std::ranges::find_if(producers, [&](const auto *item) {
          return indegree.at(item) != 0;
        });
        if (it != producers.end()) {
          previous = *it;
          reason = " input";
          for (auto part : input.target_path) {
            reason += "[" + std::to_string(part) + "]";
          }
          break;
        }
      }
      if (!previous) {
        previous = *std::ranges::find_if(current->rank_dependencies, [&](const auto *item) {
          return owned.contains(item) && indegree.at(item) != 0;
        });
      }
      waits.push_back(name_of(current) + reason + " waits on " + name_of(previous));
      current = previous;
    }
    std::string message = logical_ids ? "prepared graph has a same-cycle loop"
                                      : "Wiring::finish detected a cycle in the wiring graph";
    for (std::size_t i = visited.at(current); i < waits.size(); ++i) {
      message += "; " + waits[i];
    }
    throw std::runtime_error(message);
  }

  RankedGraphBuild build;
  build.index_of.reserve(ranked.size());
  for (std::size_t i = 0; i < ranked.size(); ++i) {
    build.index_of.emplace(ranked[i], i);
  }

  for (const WiringInstance *instance : ranked) {
    build.graph_builder.add_node(instance->builder);
  }
  for (std::size_t i = 0; i < ranked.size(); ++i) {
    const WiringInstance *instance = ranked[i];
    for (std::size_t input_index = 0; input_index < instance->inputs.size();
         ++input_index) {
      const WiringInputRef &input = instance->inputs[input_index];
      std::vector<std::size_t> target_path =
          input.target_path.empty() ? std::vector<std::size_t>{input_index}
                                    : input.target_path;
      emit_edges(input.source, target_path, build.index_of, external_sources,
                 build.graph_builder, i, boundary_bindings, captures);
    }
  }
  return build;
}

void bind_ranked_output(
    CompiledSubGraph &compiled, const std::optional<WiringPortRef> &output,
    const TSValueTypeMetaData *logical_output_schema,
    const std::unordered_map<const WiringInstance *, std::size_t> &index_of,
    const ExternalSources &external_sources,
    OuterCaptureCollector &captures) {
  if (output.has_value()) {
    compiled.output_schema = logical_output_schema;
    // Boundary and projected endpoints already carry their physical schema.
    // A whole child-node output can expose a dereferenced logical view (for
    // example Port<TS<T>> over an operator whose declared output is
    // REF<TS<T>>), so replace this below from the terminal node metadata.
    compiled.terminal_output_schema = output->schema;
    if (output->is_boundary_source()) {
      // Pass-through: the sub-graph returns a boundary input directly
      // (alias_parent_input) — the outer output aliases the upstream
      // output the outer input is bound to.
      std::vector<std::size_t> parent_path;
      parent_path.reserve(1 + output->boundary_path().size());
      parent_path.push_back(captures.boundary_ordinal(*output));
      parent_path.insert(parent_path.end(), output->boundary_path().begin(),
                         output->boundary_path().end());
      auto &binding = compiled.output_binding.emplace();
      binding.kind = NestedGraphOutputBinding::Kind::ParentInput;
      binding.parent_source_path = std::move(parent_path);
    } else if (output->is_peered_source()) {
      const auto external = external_sources.ordinal_of(*output);
      if (external.has_value()) {
        auto &binding = compiled.output_binding.emplace();
        binding.kind = NestedGraphOutputBinding::Kind::ParentInput;
        binding.parent_source_path = {*external};
      } else {
        if (output->peered_output_kind() != GraphEdgeSourceKind::Output) {
          throw std::invalid_argument(
              "Wiring::finish_subgraph: error/recordable-state outputs cannot "
              "be a sub-graph output");
        }
        const auto it = index_of.find(output->peered_node());
        if (it == index_of.end()) {
          auto &binding = compiled.output_binding.emplace();
          binding.kind = NestedGraphOutputBinding::Kind::ParentInput;
          binding.parent_source_path = {captures.base_index + captures.index_for(*output)};
        } else {
          const NodeTypeMetaData *terminal_meta =
              compiled.graph_builder.node_at(it->second).type().schema();
          if (terminal_meta == nullptr || terminal_meta->output_schema == nullptr) {
            throw std::logic_error(
                "Wiring::finish_subgraph: child output terminal has no output schema");
          }
          if (output->peered_path().empty()) {
            compiled.terminal_output_schema = terminal_meta->output_schema;
            compiled.terminal_is_structural_adapter =
                output->peered_node()->definition ==
                std::type_index(typeid(StructuralRefNodeTag));
          }
          compiled.output_binding = NestedGraphOutputBinding{
              .source = NestedGraphEndpoint{.node = it->second,
                                            .path = output->peered_path()},
          };
        }
      }
    } else if (const auto ordinal =
                   structural_boundary_ordinal(*output, captures);
               ordinal.has_value() && *ordinal < compiled.input_schemas.size() &&
               compiled.input_schemas[*ordinal] == output->schema) {
      // A fixed TSB/TSL argument is represented by a structural root whose
      // leaves are boundary projections. Returning that argument directly is
      // the structural form of an ordinary parent-input pass-through.
      auto &binding = compiled.output_binding.emplace();
      binding.kind = NestedGraphOutputBinding::Kind::ParentInput;
      binding.parent_source_path = {*ordinal};
    } else {
      throw std::invalid_argument(
          "Wiring::finish_subgraph: the sub-graph output must be a node output "
          "or an unchanged boundary input");
    }
  }
}

// The compiler supplies identities instead of Wiring's interned node pointers.
// The translation lasts only for this call. No temporary pointer is returned.
PreparedChildResult finish_prepared(const PreparedGraph &plan,
                                    std::optional<std::size_t> arguments,
                                    const std::optional<PreparedSource> &output) {
  std::deque<WiringInstance> instances;
  std::unordered_map<std::size_t, WiringInstance *> local;
  std::unordered_map<const WiringInstance *, std::size_t> ids;
  for (const auto &[id, builder] : plan.nodes) {
    if (builder.type().schema() == nullptr) {
      throw std::invalid_argument("prepared node " + std::to_string(id) + " has no schema");
    }
    auto &instance = instances.emplace_back(WiringInstance{.builder = builder, .inputs = {}, .rank_dependencies = {}});
    if (!local.emplace(id, &instance).second) {
      throw std::invalid_argument("duplicate prepared node " + std::to_string(id));
    }
    ids.emplace(&instance, id);
  }
  const auto node = [&](std::size_t id) {
    const auto it = local.find(id);
    if (it == local.end()) {
      throw std::invalid_argument("unknown prepared node " + std::to_string(id));
    }
    return it->second;
  };

  // Separate identity space for enclosing outputs, even when IDs match locally.
  // Foreign sources are discovered, deduplicated and bound by the usual child pass.
  std::unordered_map<std::size_t, WiringInstance> outer_nodes;
  std::unordered_map<const WiringInstance *, std::size_t> outer_ids;
  const auto source_ref = [&](const PreparedSource &source) {
    if (const auto *out = std::get_if<PreparedOutput>(&source)) {
      return WiringPortRef::peered_source(node(out->node), out->path, out->view_schema, out->kind);
    }
    if (!arguments) {
      throw std::invalid_argument("a parent input or capture requires finish_child");
    }
    if (const auto *input = std::get_if<PreparedParentInput>(&source)) {
      if (input->argument >= *arguments) {
        throw std::invalid_argument("unknown prepared parent argument " + std::to_string(input->argument));
      }
      if (!input->view_schema) {
        throw std::invalid_argument("prepared parent argument " + std::to_string(input->argument) +
                                    " requires its projected schema");
      }
      return WiringPortRef::boundary_source(input->argument, input->path, input->view_schema);
    }
    const auto &capture = std::get<PreparedCapture>(source).outer;
    const auto *outer = &outer_nodes[capture.node];
    outer_ids.emplace(outer, capture.node);
    return WiringPortRef::peered_source(outer, capture.path, capture.view_schema, capture.kind);
  };
  for (const auto &connection : plan.connections) {
    auto *target = node(connection.target.node);
    if (connection.target.path.empty()) {
      throw std::invalid_argument("empty input path on prepared node " + std::to_string(connection.target.node));
    }
    target->inputs.push_back(WiringInputRef{
        .source = source_ref(connection.source),
        .target_path = connection.target.path,
        .rank_dependency = connection.timing == PreparedEdgeTiming::SameCycle,
    });
  }
  for (const auto &[before, after] : plan.ordering) {
    node(after)->rank_dependencies.push_back(node(before));
  }
  std::optional<WiringPortRef> terminal;
  std::unordered_set<const WiringInstance *> escaped;
  if (output) {
    terminal = source_ref(*output);
    if (const auto *out = std::get_if<PreparedOutput>(&*output);
        out && out->path.empty() && out->kind == GraphEdgeSourceKind::Output && !terminal->schema) {
      terminal->schema = output_schema_of(*node(out->node));
    }
    if (!terminal->schema) {
      throw std::invalid_argument("a projected or parent child result requires its view schema");
    }
    collect_escaped_output_producers(*terminal, {}, escaped);
  }
  const auto live = reachable_instances(instances, &escaped);
  std::unordered_set<const WiringInstance *> owned{live.begin(), live.end()};
  OuterCaptureCollector captures{.base_index = arguments.value_or(0)};
  if (arguments) {
    collect_child_captures(live, terminal, owned, {}, captures);
  }
  CompiledSubGraph compiled;
  const auto realization = compiled.graph_builder.type_realization();
  const TypeRealizationScope realization_scope{realization.get()};
  auto build = build_ranked_graph(instances, live,
                                  arguments ? &compiled.input_bindings : nullptr,
                                  &captures, nullptr, &escaped, &ids);
  if (arguments) {
    // Children inherit root state. Retain its realization policy, as finish_subgraph does.
    build.graph_builder.global_state(GlobalState{});
  }
  build.graph_builder.type_realization(realization);
  compiled.graph_builder = std::move(build.graph_builder);
  bind_ranked_output(compiled, terminal, terminal ? terminal->schema : nullptr, build.index_of, {}, captures);
  PreparedChildResult result;
  result.child = SingleNestedGraphNodeSpec{
      .graph_builder = std::move(compiled.graph_builder),
      .input_bindings = std::move(compiled.input_bindings),
      .output_binding = std::move(compiled.output_binding),
      .output_terminal_is_reference = compiled.terminal_output_schema != nullptr &&
                                      compiled.terminal_output_schema->kind == TSTypeKind::REF,
  };
  for (const auto &[instance, index] : build.index_of) {
    result.index_of.emplace(ids.at(instance), index);
  }
  for (const auto &capture : captures.captured) {
    result.captures.push_back(PreparedOutput{outer_ids.at(capture.peered_node()), capture.peered_path(),
                                             capture.schema, capture.peered_output_kind()});
  }
  return result;
}
} // namespace

PreparedGraphResult PreparedGraph::finish() const {
  auto result = finish_prepared(*this, std::nullopt, std::nullopt);
  return {std::move(result.child.graph_builder), std::move(result.index_of)};
}

PreparedChildResult PreparedGraph::finish_child(
    std::size_t declared_arguments, std::optional<PreparedSource> output) const {
  return finish_prepared(*this, declared_arguments, output);
}

namespace {
// ``value_consumer`` is true while the declared input being adapted asks for
// a value: it is cleared once adaptation descends inside a declared REF, so a
// reference-constructing node keeps its children's reference identity.
WiringPortRef adapt_source_for_input_impl(Wiring &w,
                                          const TSValueTypeMetaData *input_schema,
                                          WiringPortRef source,
                                          bool value_consumer);
} // namespace

void graph_wiring_detail::check_erased_input(const TSValueTypeMetaData *expected, const TSValueTypeMetaData *source) {
  if (!input_binds_output_schema(expected, source)) {
    throw std::logic_error("wire<T>: erased port schema mismatch from '" +
                           std::string{source ? source->name() : "<null>"} + "' to '" +
                           std::string{expected ? expected->name() : "<null>"} + "'");
  }
}

void graph_wiring_detail::check_port_cast(const TSValueTypeMetaData *expected, const TSValueTypeMetaData *source) {
  if (!input_accepts_output_schema(expected, source)) {
    throw std::logic_error("Port::as<Schema>: runtime port schema does not match the requested schema");
  }
}

Value graph_wiring_detail::make_concrete_scalars(Wiring &w, const ValueTypeMetaData *schema) {
  return Value{value_type_for_wiring(schema, w.realization_options())};
}

WiringPortRef graph_wiring_detail::add_concrete_node(
    Wiring &w, std::type_index definition, NodeBuilder builder,
    std::span<const WiringPortRef> inputs, Value scalars) {
  const auto *schema = builder.type().schema();
  builder.input_endpoint(input_endpoint_for_sources(schema == nullptr ? nullptr : schema->input_schema, inputs));
  return w.add_node(definition, std::move(builder), inputs, std::move(scalars));
}

WiringPortRef graph_wiring_detail::adapt_source_for_input(
    Wiring &w, const TSValueTypeMetaData *input_schema, WiringPortRef source) {
  return adapt_source_for_input_impl(w, input_schema, std::move(source), true);
}

NodeBuilder graph_wiring_detail::reference_terminal_builder(
    const TSValueTypeMetaData *schema, const WiringPortRef &source) {
  return structural_ref_node_builder(TypeRegistry::instance().dereference(schema),
                                     source);
}

namespace {

// A graph parameter can expose a REF producer as an ordinary value. Read the
// physical schema to find the first reference on a fixed path, then preserve
// the designation of each remaining position. Value readers keep their edge.
std::optional<WiringPortRef> reference_projection_for_path(Wiring &w, const WiringPortRef &source) {
  const auto &path = source.peered_path();
  const auto *schema = output_schema_of(*source.peered_node());
  std::optional<WiringPortRef> projected;
  for (auto position = path.begin(); schema != nullptr && position != path.end(); ++position) {
    const bool follows_reference = schema->kind == TSTypeKind::REF;
    const auto *parent = follows_reference ? schema->referenced_ts() : schema;
    const TSValueTypeMetaData *child = nullptr;
    if (parent != nullptr && parent->kind == TSTypeKind::TSL && !parent->is_unbounded_tsl() &&
        *position < parent->fixed_size()) {
      child = parent->element_ts();
    } else if (parent != nullptr && parent->kind == TSTypeKind::TSB && *position < parent->field_count()) {
      child = parent->fields()[*position].type;
    } else {
      return std::nullopt;
    }
    if (follows_reference) {
      if (!projected) {
        projected = WiringPortRef::peered_source(source.peered_node(), {path.begin(), position}, schema);
      }
      projected = graph_wiring_detail::project_reference_child(w, *projected, *position, child);
      schema = projected->schema;
    } else {
      schema = child;
    }
  }
  return projected;
}

// Wiring has already matched the dereferenced fields in order. Stop at
// physical REF positions: their designation selects the leaf binding.
bool projects_keys_before_ref(const TSValueTypeMetaData *source,
                              const TSValueTypeMetaData *requested) {
  if (source == requested || source->kind != requested->kind) { return false; }
  switch (source->kind) {
  case TSTypeKind::TSS:
    return !time_series_key_layouts_match(source, requested);
  case TSTypeKind::TSD:
    if (source->key_type() != requested->key_type()) { return true; }
    [[fallthrough]];
  case TSTypeKind::TSL:
    return projects_keys_before_ref(source->element_ts(), requested->element_ts());
  case TSTypeKind::TSB:
    for (std::size_t i = 0; i < source->field_count(); ++i) {
      if (projects_keys_before_ref(source->fields()[i].type,
                                   requested->fields()[i].type)) { return true; }
    }
    return false;
  default:
    return false;
  }
}

bool projects_forwarded_keys(const TSEndpointSchema &endpoint,
                             const TSValueTypeMetaData &requested) {
  const auto *source = endpoint.schema();
  if (!source || source->kind != requested.kind || endpoint.is_local()) {
    return false;
  }
  if (endpoint.is_peered()) {
    // A forwarded dictionary can still project keys inside its values.
    return source->kind == TSTypeKind::TSD
               ? source->key_type() != requested.key_type()
               : projects_keys_before_ref(source, &requested);
  }
  for (std::size_t i = 0; i < endpoint.child_count(); ++i) {
    const auto *child = requested.kind == TSTypeKind::TSB
                            ? requested.fields()[i].type
                            : requested.element_ts();
    if (projects_forwarded_keys(endpoint.child(i), *child)) { return true; }
  }
  return false;
}

WiringPortRef adapt_source_for_input_impl(Wiring &w,
                                          const TSValueTypeMetaData *input_schema,
                                          WiringPortRef source,
                                          const bool value_consumer) {
  using graph_wiring_detail::input_accepts_output_schema;
  using graph_wiring_detail::value_consumer_source;
  if (input_schema == nullptr) {
    return source;
  }
  // A SIGNAL is a value consumer for adaptation: it dereferences a REF
  // source like any input that does not declare REF (TS-18).
  const bool consumes_value =
      value_consumer && input_schema->kind != TSTypeKind::REF;

  auto &registry = TypeRegistry::instance();
  const auto *input = registry.dereference(input_schema);
  const auto *output = registry.dereference(source.schema);
  // Equivalent types can still require an unsupported key projection
  // beneath a growing list. Check before a REF edge loses its source type.
  if (input != output && time_series_schema_equivalent(input, output) &&
      !TSOutput::binding_compatible(output, *input)) {
    throw std::invalid_argument("wire<T>: unsupported growing-list key layout from '" +
                                std::string{source.schema->name()} + "' to '" +
                                std::string{input_schema->name()} + "'");
  }
  if (input != output && time_series_schema_equivalent(input, output) &&
      !time_series_key_layouts_match(input, output) && source.is_peered_source() &&
      source.peered_output_kind() == GraphEdgeSourceKind::Output) {
    const auto &builder = source.peered_node()->builder;
    const auto *endpoint = &builder.output_endpoint();
    if (endpoint->empty() && builder.type().schema()) {
      endpoint = &builder.type().schema()->output_endpoint_schema;
    }
    for (const auto index : source.peered_path()) {
      if (index >= endpoint->child_count()) {
        endpoint = nullptr;
        break;
      }
      endpoint = &endpoint->child(index);
    }
    if (endpoint && projects_forwarded_keys(*endpoint, *input)) {
      throw std::invalid_argument("wire<T>: cannot project keys from forwarding output '" +
                                  std::string{source.schema->name()} + "' to '" +
                                  std::string{input_schema->name()} + "' (#2166)");
    }
  }
  // A reference to a base type refers to the converted output: a reference to
  // the derived one cannot be bound to it. The storage category is not part of
  // the type, so a derived value held behind one is upcast as well.
  const bool nominal_upcast =
      (input_schema->kind == TSTypeKind::TS || input_schema->kind == TSTypeKind::REF) &&
      source.schema != nullptr && input != nullptr && output != nullptr && input->kind == TSTypeKind::TS &&
      output->kind == TSTypeKind::TS && input->value_schema != nullptr &&
      output->value_schema != nullptr &&
      TypeRegistry::instance().value_is_a(
          value_schema_without_storage(output->value_schema),
          value_schema_without_storage(input->value_schema));
  const bool keyed_nominal_upcast =
      input_schema->kind == TSTypeKind::TSD && source.schema != nullptr &&
      source.schema->kind == TSTypeKind::TSD &&
      value_schema_without_storage(input_schema->key_type()) ==
          value_schema_without_storage(source.schema->key_type()) &&
      input_schema->element_ts()->kind == TSTypeKind::TS &&
      source.schema->element_ts()->kind == TSTypeKind::TS &&
      input_accepts_output_schema(input_schema->element_ts(),
                                  source.schema->element_ts());
  if ((nominal_upcast || keyed_nominal_upcast) &&
      !time_series_value_equivalent(input_schema, source.schema)) {
    WiringArg arg;
    arg.kind = WiringArg::Kind::TimeSeries;
    arg.port = std::move(source);
    std::array<WiringArg, 1> args{std::move(arg)};
    return wire_operator(w, "convert", std::span<const WiringArg>{args}, true,
                         nominal_upcast ? input : input_schema)
        .output.erased();
  }

  if (input_schema->kind == TSTypeKind::REF && source.is_peered_source() &&
      !source.peered_path().empty() && source.peered_output_kind() == GraphEdgeSourceKind::Output) {
    if (auto projected = reference_projection_for_path(w, source)) { return *projected; }
  }

  if (!source.is_structural_source()) {
    // A value consumer observes the referenced value, never the REF token
    // used to reach it (writing_nodes.rst, "Where the rule is applied"). A
    // peered REFERENCE source is therefore described by the value schema, so
    // ordinary input binding installs the from-REF adaptation instead of
    // every hand-wired consumer dereferencing for itself (#649). Only the
    // declared REF at the current path keeps the token; other paths expose
    // the declared value schema. This matters for mixed bundles such as
    // ``{keep: REF<TS<Int>>, read: TS<Int>}``: a bundle-wide contains-REF
    // decision would incorrectly leave ``read`` described as a reference.
    if (consumes_value && source.schema != nullptr &&
        source.schema->kind == TSTypeKind::REF) {
      return value_consumer_source(std::move(source));
    }
    if (consumes_value && source.schema != nullptr &&
        TypeRegistry::contains_ref(source.schema)) {
      source.schema = input_schema;
    }
    return source;
  }

  if (input_schema->kind == TSTypeKind::REF) {
    const TSValueTypeMetaData *target_schema = input_schema->referenced_ts();
    if (!input_accepts_output_schema(input_schema, source.schema)) {
      throw std::logic_error(
          "wire<T>: structural source schema does not match REF input target");
    }

    // Inside a declared REF the children keep their reference identity. The
    // node below only assembles the reference: a passive() member must still
    // wake it, or the reader never gets that member (hgraph#2524).
    source = adapt_source_for_input_impl(w, target_schema,
                                         active_usage(std::move(source)), false);
    std::array<WiringPortRef, 1> inputs{std::move(source)};
    NodeBuilder builder = structural_ref_node_builder(target_schema, inputs[0]);
    return w.add_node(
        std::type_index(typeid(StructuralRefNodeTag)), std::move(builder),
        std::span<const WiringPortRef>{inputs.data(), inputs.size()}, Value{});
  }

  const auto &source_children = source.structural_children();
  std::vector<WiringPortRef> adapted;
  switch (input_schema->kind) {
  case TSTypeKind::TSL:
    if (input_schema->is_unbounded_tsl() ||
        source_children.size() != input_schema->fixed_size()) {
      return source;
    }
    adapted.reserve(source_children.size());
    for (const WiringPortRef &child : source_children) {
      adapted.push_back(adapt_source_for_input_impl(
          w, input_schema->element_ts(), child, consumes_value));
    }
    return WiringPortRef::structural_source(input_schema, std::move(adapted));

  case TSTypeKind::TSB:
    if (source_children.size() != input_schema->field_count()) {
      return source;
    }
    adapted.reserve(source_children.size());
    // The children follow the source's own field order, which can differ from
    // the input's: fields pair by name (WIR-15).
    if (const auto &source_fields =
            source.schema != nullptr && source.schema->kind == TSTypeKind::TSB
                ? *source.schema
                : *input_schema;
        !detail::pair_fields_by_name(
            input_schema->field_count(),
            [&](std::size_t i) { return detail::tsb_field_name(*input_schema, i); },
            source_fields.field_count(),
            [&](std::size_t i) { return detail::tsb_field_name(source_fields, i); },
            [&](std::size_t i, std::size_t child) {
              adapted.push_back(adapt_source_for_input_impl(
                  w, input_schema->fields()[i].type, source_children[child],
                  consumes_value));
              return true;
            })) {
      throw std::logic_error(
          "wire<T>: structural source fields do not match the TSB input");
    }
    return WiringPortRef::structural_source(input_schema, std::move(adapted));

  default:
    return source;
  }
}
} // namespace

WiringPortRef
graph_wiring_detail::resolve_context_source(Wiring &w, std::string_view name) {
  const auto *entry = OperatorRegistry::instance().resolve_context_scope(name);
  if (entry == nullptr) {
    throw std::logic_error("no enclosing context::scope publishes context '" +
                           std::string{name} + "' (required by a Context<\"" +
                           std::string{name} + "\", ...> input)");
  }
  if (entry->wiring != static_cast<const void *>(&w)) {
    return w.capture_outer_source(entry->port);
  }
  return entry->port;
}

bool graph_wiring_detail::has_context_source(const Wiring &w,
                                             std::string_view name) noexcept {
  (void)w;
  const auto *entry = OperatorRegistry::instance().resolve_context_scope(name);
  return entry != nullptr;
}

void graph_wiring_detail::push_context_source(const Wiring &w,
                                              std::string_view name,
                                              WiringPortRef port) {
  OperatorRegistry::instance().push_context_scope(
      name, std::move(port), static_cast<const void *>(&w));
}

void graph_wiring_detail::pop_context_source() noexcept {
  OperatorRegistry::instance().pop_context_scope();
}

struct WiringObserverRegistry {
  std::vector<WiringObserver *> observers{};
};

struct Wiring::Impl {
  const std::uint64_t identity{next_wiring_identity.fetch_add(
      1, std::memory_order_relaxed)};
  std::uint64_t root_identity{identity};
  std::unordered_set<std::string> component_ids; // claimed recordable ids
  // Open ``InlineRepeat`` scopes, innermost last. ``index`` is what the
  // current index has claimed, where a second claim is a duplicate; ``all`` is
  // everything the scope has claimed, which its enclosing index inherits when
  // it closes. ``inline_repeat_ids`` are the ids first claimed inside any open
  // scope: the only ones a later index may claim again.
  struct InlineRepeatClaims {
    std::unordered_set<std::string> index;
    std::unordered_set<std::string> all;
  };
  std::vector<InlineRepeatClaims> inline_repeats;
  std::unordered_set<std::string> inline_repeat_ids;

  explicit Impl(WiringKind wiring_kind,
                WiringOptions options,
                std::shared_ptr<WiringObserverRegistry> observer_registry = {},
                std::vector<std::string> observer_path = {})
      : observers(std::move(observer_registry)),
        wiring_path(std::move(observer_path)), kind(wiring_kind),
        is_realtime(options.is_realtime),
        allow_push_sources(options.allow_push_sources),
        inherit_global_context(options.inherit_global_context) {
    // The LIVE selected state, not a copy (ruling 2026-07-27): setters
    // invoked during wiring (set_record_replay_model, set_as_of, ...)
    // write into the selected GlobalState, and wiring-time reads must see
    // the same store — a construction-time copy silently ignored them.
    // A wiring BINDS the state selected by the active C++ authoring context
    // at construction (no per-call ambient read, no thread-local: ruling
    // 2026-09-05); the context nulls the binding if it exits before the
    // wiring is done, so reads fall back to the internal store and a
    // top-level build fails loudly. A directly constructed sub-graph wiring
    // reads the same seed for operator resolution and realization policy;
    // child_wiring() rebinds a child to its parent's seed. A bridge seeds
    // through Wiring(GlobalState &) instead and never touches the context.
    if (GlobalContext *context = GlobalContext::active(); inherit_global_context && context != nullptr) {
      seed = context->seed();
      live_seeded = kind == WiringKind::TopLevel;
    }
  }

  [[nodiscard]] GlobalState *seed_state() const noexcept {
    return seed ? seed->state() : nullptr;
  }

  /** Own an explicitly selected seed (a bridge's state): this wiring detaches
      the binding for every holder when it releases. */
  void own_seed(GlobalState &state) {
    seed = std::make_shared<GlobalSeedBinding>(&state);
    owns_seed = true;
    live_seeded = kind == WiringKind::TopLevel;
  }

  /** Drop the seed binding: the finished build fixed its copy, or the bridge
      released the state. An owned binding is detached for every holder
      (children, prepared executions); a context's binding is left to the
      context. */
  void release_seed() noexcept {
    if (owns_seed && seed) {
      seed->detach();
    }
    seed.reset();
    owns_seed = false;
  }

  struct ServiceImplementationScopeState {
    std::string description{};
    std::unordered_set<std::string> required_endpoints{};
    std::unordered_map<std::string, ResolutionMap> endpoint_resolutions{};
    std::unordered_set<std::string> used_endpoints{};
    std::shared_ptr<bool> boundary_dependency{std::make_shared<bool>(false)};
    bool require_all{true};
  };

  struct ServiceClientRank {
    std::string path{};
    std::string kind{};
    const WiringInstance *node{nullptr};
    bool receive{true};
  };

  struct ServiceClientIdentity {
    std::string kind{};
    std::string interface_name{};
    std::string specialization{};
  };

  struct ServiceImplementationCandidate {
    std::vector<std::string> paths{};
    std::string description{};
    std::function<void(Wiring &)> materialize{};
    std::function<void(Wiring &, std::string_view)> materialize_default{};
    std::vector<WiringDefaultServiceSelector> path_selectors{};
    bool catch_all{false};
    bool default_fallback{false};
    bool materialized{false};
    std::unordered_set<std::string> materialized_paths{};
  };

  /** A same-cycle boundary pairing: the capture must rank before the source. */
  struct SameCyclePair {
    const WiringInstance *capture{nullptr};
    const WiringInstance *source{nullptr};
  };

  // Pending diagnostic label (issue #247): applied by add_node to the next
  // builder whose schema name matches expected_label_operator, then cleared.
  // The operator-name guard keeps auxiliary nodes (const lifts) unlabeled.
  std::string pending_label{};
  // The next ``const`` as 0.9.41 read it (``pending_released_value``).
  std::optional<Value> pending_released{};
  std::string expected_label_operator{};

  std::deque<WiringInstance> instances{};
  std::string checkpoint_component{};
  bool checkpoint_records_refusals{false};
  std::unordered_map<std::string, std::size_t> checkpoint_component_starts{};
  std::unordered_map<std::string, std::size_t> checkpoint_node_counts{};
  std::unordered_map<std::string, std::unordered_set<std::string>> checkpoint_node_ids{};
  std::unordered_map<InstanceKey, WiringInstance *, InstanceKeyHash, InstanceKeyEqual> interned{};
  std::unordered_map<std::string, std::string> built_service_paths{};
  std::unordered_map<std::string, ServiceClientIdentity> client_service_paths{};
  std::unordered_map<std::string, const WiringInstance *>
      service_rank_anchors{};
  std::vector<ServiceClientRank> service_client_ranks{};
  // Every rank dependency already recorded, as (node, depends_on). A service
  // anchor collects one dependency per sending client, and the dependencies are
  // re-applied on every snapshot, so de-duplicating by searching the node's
  // own list made C clients of one service cost C * C each time.
  struct RankEdgeHash {
    [[nodiscard]] std::size_t operator()(
        const std::pair<const WiringInstance *, const WiringInstance *> &edge) const noexcept {
      return std::hash<const void *>{}(edge.first) * 0x9e3779b97f4a7c15ULL +
             std::hash<const void *>{}(edge.second);
    }
  };
  std::unordered_set<std::pair<const WiringInstance *, const WiringInstance *>, RankEdgeHash>
      rank_dependency_edges{};
  std::vector<ServiceImplementationCandidate> service_candidates{};
  std::unordered_map<std::string, std::size_t> service_candidate_paths{};
  std::unordered_map<std::string, std::size_t> default_service_candidates{};
  std::vector<SameCyclePair> same_cycle_pairs{};
  std::vector<WiringPortRef> captured_inputs{};
  GlobalState traits{}; // value-layer Map<string, Any>
  std::vector<ServiceImplementationScopeState> implementation_scopes{};
  bool building_services{false};
  std::string service_materialization_path{};
  GlobalState global_state{};  // stateless-wiring fallback (no seed bound)
  std::optional<GlobalStateView> live_global_state{};
  struct GlobalEntryDeclarations {
    PreparedGlobalTypes entries{};
    bool closed{false};
  };
  // Wiring-only shared declarations, never a shared runtime/seed store. Each
  // independent root gets a fresh plan; its statically known children join it.
  std::shared_ptr<GlobalEntryDeclarations> global_entries{std::make_shared<GlobalEntryDeclarations>()};
  GlobalSeed seed{};            // the shared, detachable binding to the live seed, if any
  bool owns_seed{false};        // an explicit seed: this wiring detaches it on release
  bool live_seeded{false};
  std::vector<std::shared_ptr<void>> extension_state{};
  std::unordered_map<std::type_index, std::shared_ptr<void>> keyed_extension_state{};
  std::vector<std::shared_ptr<void>> graph_state{};
  std::vector<std::function<void(Wiring &)>> pre_rank_finalizers{};
  std::shared_ptr<WiringObserverRegistry> observers{};
  std::vector<std::string> wiring_path{};
  std::string graph_label{};
  WiringKind kind{WiringKind::TopLevel};
  const bool is_realtime{false};
  const bool allow_push_sources{true};
  const bool inherit_global_context{true};

  void validate_node(const NodeBuilder &builder) const {
    const auto *schema = builder.type().schema();
    if (!allow_push_sources && schema != nullptr && schema->node_kind == NodeKind::PushSource) {
      throw std::invalid_argument("Wiring: push sources are disabled for this graph and its nested children");
    }
  }
};

Wiring::Wiring(WiringKind kind, WiringOptions options)
    : impl_(std::make_unique<Impl>(kind, options)) {}
Wiring::Wiring(GlobalState &seed, WiringOptions options)
    : impl_(std::make_unique<Impl>(WiringKind::TopLevel, options)) {
  if (impl_->seed) {
    throw std::logic_error(
        "Wiring: an explicit GlobalState seed cannot be combined with an active GlobalContext");
  }
  impl_->own_seed(seed);
}
Wiring::Wiring(WiringKind kind,
               WiringOptions options,
               std::shared_ptr<WiringObserverRegistry> observers,
               std::vector<std::string> path)
    : impl_(std::make_unique<Impl>(kind, options, std::move(observers),
                                  std::move(path))) {}

Wiring Wiring::live_subgraph(GlobalStateView state, WiringOptions options) {
  if (!state.valid()) {
    throw std::invalid_argument("Wiring::live_subgraph requires a valid GlobalState");
  }
  Wiring wiring{WiringKind::SubGraph, options};
  wiring.impl_->live_global_state = state;
  return wiring;
}

WiringObservationScope::WiringObservationScope(Wiring &wiring,
                                               WiringScopeEvent event) {
  wiring_ = &wiring;
  event_ = wiring.begin_observation(std::move(event));
  active_ = true;
}

WiringObservationScope::WiringObservationScope(
    WiringObservationScope &&other) noexcept
    : wiring_(std::exchange(other.wiring_, nullptr)),
      event_(std::move(other.event_)),
      active_(std::exchange(other.active_, false)) {}

WiringObservationScope &WiringObservationScope::operator=(
    WiringObservationScope &&other) noexcept {
  if (this == &other) {
    return *this;
  }
  cancel_noexcept();
  wiring_ = std::exchange(other.wiring_, nullptr);
  event_ = std::move(other.event_);
  active_ = std::exchange(other.active_, false);
  return *this;
}

WiringObservationScope::~WiringObservationScope() noexcept { cancel_noexcept(); }

void WiringObservationScope::complete() {
  if (!active_) {
    return;
  }
  active_ = false;
  wiring_->end_observation(event_, {});
}

void WiringObservationScope::fail(std::string_view error) {
  if (!active_) {
    return;
  }
  active_ = false;
  wiring_->end_observation(event_, error);
}

void WiringObservationScope::cancel_noexcept() noexcept {
  if (!active_) {
    return;
  }
  active_ = false;
  static_cast<void>(fallback_on_exception(false, [&] {
    wiring_->end_observation(event_, "wiring scope abandoned");
    return true;
  }));
}

void Wiring::add_wiring_observer(WiringObserver *observer) {
  if (observer == nullptr) {
    throw std::invalid_argument("wiring observer cannot be null");
  }
  if (impl_->observers == nullptr) {
    impl_->observers = std::make_shared<WiringObserverRegistry>();
  }
  auto &observers = impl_->observers->observers;
  if (std::find(observers.begin(), observers.end(), observer) == observers.end()) {
    observers.push_back(observer);
  }
}

bool Wiring::has_wiring_observers() const noexcept {
  return impl_->observers != nullptr && !impl_->observers->observers.empty();
}

Wiring Wiring::child_wiring() const {
  Wiring child{WiringKind::SubGraph,
               WiringOptions{.is_realtime = impl_->is_realtime,
                             .allow_push_sources = impl_->allow_push_sources,
                             .inherit_global_context = impl_->inherit_global_context},
               impl_->observers, impl_->wiring_path};
  child.share_root(*this);
  // A child reads the root's seed for operator resolution (record/replay
  // configuration and the like) through the SAME shared binding, so the
  // owner's detach reaches it too; it never copies the raw pointer out.
  child.impl_->seed = impl_->seed;
  child.impl_->owns_seed = false;
  child.impl_->live_global_state = impl_->live_global_state;
  child.impl_->global_entries = impl_->global_entries;
  // The boundary scope is for the runtime's own nodes. What one of them
  // contains -- the child template of a worker's map_ -- is the user's.
  child.impl_->checkpoint_component = impl_->checkpoint_component == worker_boundary_checkpoint_scope
      ? std::string{worker_checkpoint_scope} : impl_->checkpoint_component;
  child.impl_->checkpoint_records_refusals = impl_->checkpoint_records_refusals;
  return child;
}

GlobalState *Wiring::seed_state() const noexcept { return impl_->seed_state(); }

std::string Wiring::checkpoint_component(std::string component_id) {
  if (!component_id.empty()) {
    impl_->checkpoint_component_starts.try_emplace(component_id, impl_->instances.size());
  }
  return std::exchange(impl_->checkpoint_component, std::move(component_id));
}

bool Wiring::checkpoint_records_refusals() const noexcept { return impl_->checkpoint_records_refusals; }

void Wiring::refuse_checkpoint_component(std::string_view reason) {
  const auto &component = impl_->checkpoint_component;
  if (component.empty()) { return; }
  const auto start = impl_->checkpoint_component_starts.find(component);
  const auto begin = impl_->instances.begin() +
      (start != impl_->checkpoint_component_starts.end() ? start->second : 0);
  for (auto instance = begin; instance != impl_->instances.end(); ++instance) {
    auto identity = instance->builder.checkpoint_identity();
    const bool member = identity.component == component ||
        (identity.component.starts_with(component) && identity.component.size() > component.size() &&
         identity.component[component.size()] == '.');
    if (!member || !identity.refusal.empty()) { continue; }
    identity.refusal = reason;
    instance->builder.checkpoint_identity(std::move(identity));
  }
}

std::string_view Wiring::checkpoint_component() const noexcept {
  return impl_->checkpoint_component;
}

void Wiring::checkpoint_worker_graph() {
  if (!impl_->instances.empty() || !impl_->checkpoint_component.empty()) {
    throw std::logic_error("component checkpoint: a worker graph scope covers the whole graph");
  }
  impl_->checkpoint_component = worker_checkpoint_scope;
  impl_->checkpoint_records_refusals = true;
}

void Wiring::checkpoint_component_output(const WiringPortRef &output) {
  const auto &component = impl_->checkpoint_component;
  if (component.empty()) { return; }
  const auto belongs = [&](std::string_view owner) {
    return owner == component ||
           (owner.starts_with(component) && owner.size() > component.size() &&
            owner[component.size()] == '.');
  };
  const auto start = impl_->checkpoint_component_starts.find(component);
  const auto begin = impl_->instances.begin() +
      (start != impl_->checkpoint_component_starts.end() ? start->second : 0);
  const auto anchor = std::find_if(begin, impl_->instances.end(),
      [&](const WiringInstance &instance) {
        return belongs(instance.builder.checkpoint_identity().component);
      });
  if (anchor == impl_->instances.end()) {
    throw std::invalid_argument("component checkpoint: component output has no managed node");
  }

  manifest::CanonicalWriter signature;
  auto identity = anchor->builder.checkpoint_identity();
  signature.string_field("component-output-v1");
  signature.string_field(component);
  const auto append = [&](const auto &self, const WiringPortRef &source) -> void {
    signature.varint(static_cast<std::uint8_t>(source.source_kind()));
    manifest::append_ts_descriptor(signature, source.schema);
    if (const auto *producer = source.peered_node_or_null()) {
      const auto &producer_identity = producer->builder.checkpoint_identity();
      if (!belongs(producer_identity.component)) {
        throw std::invalid_argument("component checkpoint: output source is outside managed ownership");
      }
      signature.string_field(producer_identity.component);
      signature.string_field(producer_identity.id);
      signature.varint(static_cast<std::uint8_t>(source.peered_output_kind_or_default()));
      signature.varint(source.peered_path_or_empty().size());
      for (auto part : source.peered_path_or_empty()) { signature.varint(part); }
    } else if (source.is_structural_source()) {
      signature.varint(source.structural_children().size());
      for (const auto &child : source.structural_children()) { self(self, child); }
    } else if (!source.is_unbound_source() && !source.is_null_source()) {
      throw std::invalid_argument("component checkpoint: unsupported component output binding");
    }
  };
  append(append, output);
  const auto with_output = [&](std::string_view own) {
    manifest::CanonicalWriter whole;
    whole.string_field(own);
    std::string result{reinterpret_cast<const char *>(whole.bytes().data()), whole.size()};
    result.append(reinterpret_cast<const char *>(signature.bytes().data()), signature.size());
    return result;
  };
  identity.signature = with_output(identity.signature);
  if (!identity.present_signature.empty()) { identity.present_signature = with_output(identity.present_signature); }
  // Component close is still wiring time. Input identities name producer IDs,
  // so this metadata can be attached without rewriting any consumer or adding
  // a runtime output wrapper. Nested templates see it before their owner is built.
  anchor->builder.checkpoint_identity(std::move(identity));
}

void Wiring::assign_checkpoint_identity(NodeBuilder &builder, std::span<const WiringInputRef> inputs,
                                        const Value &released_scalars) {
  if (impl_->checkpoint_component.empty()) { return; }
  if (!impl_->checkpoint_records_refusals) {
    builder.checkpoint_identity(checkpoint_identity_for(builder, inputs, released_scalars));
    return;
  }
  // A worker graph: what a component scope refuses is recorded, so the graph
  // still wires and whoever tries to capture it is told why it cannot.
  // Only a REFUSAL is recorded, and every refusal is an ``invalid_argument``.
  // Anything else -- a logic error in a probe, a Python signature callback
  // that raised, an allocation failure -- is a defect in the wiring, and on a
  // node no image selects a recorded refusal is never read: it would vanish.
  try {
    builder.checkpoint_identity(checkpoint_identity_for(builder, inputs, released_scalars));
  } catch (const std::invalid_argument &error) {
    // The id still has to be this node's alone: it names the node in the
    // message that reports the refusal, beside ids the user chose.
    auto &count = impl_->checkpoint_node_counts[impl_->checkpoint_component];
    auto &taken = impl_->checkpoint_node_ids[impl_->checkpoint_component];
    std::string id = std::to_string(count++);
    while (!taken.insert(id).second) { id = std::to_string(count++); }
    builder.checkpoint_identity({.component = impl_->checkpoint_component, .id = std::move(id),
        .refusal = error.what()});
  }
}

NodeCheckpointIdentity Wiring::checkpoint_identity_for(NodeBuilder &builder, std::span<const WiringInputRef> inputs,
                                                       const Value &released_scalars) {
  manifest::CanonicalWriter signature;
  std::vector<std::string> input_components;
  const auto *schema = builder.type().schema();
  const auto &checkpoint_ops = *builder.type().ops_ref().checkpoint_ops;
  // A transient sink is inside the scope and outside the contract: no id to
  // consume an ordinal, nothing signed, nothing about it that can refuse.
  if (!checkpoint_ops.supported && schema->checkpoint_transient()) {
    return {.component = impl_->checkpoint_component, .transient = true};
  }
  if (schema->captures_errors) {
    throw std::invalid_argument("component checkpoint: error capture is unsupported; failed evaluations must abort the completed day");
  }
  if (checkpoint_ops.boundary_input &&
      (inputs.size() != 1 ||
       (!inputs.front().source.is_peered_source() && !inputs.front().source.is_boundary_source()))) {
    throw std::invalid_argument("component checkpoint: component inputs require direct endpoints");
  }
  if (!checkpoint_ops.supported && !schema->checkpoints_without_ops()) {
    throw std::invalid_argument("component checkpoint: unsupported node '" + std::string{schema->name()} +
        "': it holds local state, a source cursor or a runtime service and declares no checkpoint support");
  }
  // Validate even dormant mapped child templates. No lifecycle callback runs
  // when constructing this short-lived probe; endpoint strategy selection is
  // the same public builder operation used by the eventual graph instance.
  {
    // A closed component supplies the ownership context for REF images. The
    // wiring probe validates representation support; live target membership
    // is checked when the completed image is captured.
    const TSCheckpointContext checkpoint_context{};
    auto probe = builder.make_node();
    auto node = probe.view();
    if ((node.has_output() && node.owns_output() && captures_output(node, checkpoint_ops) &&
         !ts_checkpoint_eligible(node.output(MIN_DT).data_view(), &checkpoint_context)) ||
        (node.has_recordable_state() &&
         !ts_checkpoint_eligible(node.recordable_state(MIN_DT).data_view(), &checkpoint_context)) ||
        (node.has_error_output() &&
         !ts_checkpoint_eligible(node.error_output(MIN_DT).data_view(), &checkpoint_context))) {
      throw std::invalid_argument("component checkpoint: unsupported endpoint in node '" + std::string{schema->name()} + "'");
    }
  }
  signature.string_field(schema->name());
  manifest::append_ts_descriptor(signature, schema->input_schema);
  manifest::append_ts_descriptor(signature, schema->output_schema);
  manifest::append_ts_descriptor(signature, schema->recordable_state_schema);
  manifest::append_ts_descriptor(signature, schema->error_output_schema);
  signature.varint(static_cast<std::uint8_t>(schema->node_kind));
  const std::size_t configuration_begin = signature.size();
  signature.string_field(checkpoint_ops.signature_impl(builder));
  const std::size_t configuration_end = signature.size();
  signature.varint(schema->active_inputs.has_value());
  if (schema->active_inputs) {
    signature.varint(schema->active_inputs->size());
    for (auto slot : *schema->active_inputs) { signature.varint(slot); }
  }
  signature.varint(schema->valid_inputs.has_value());
  if (schema->valid_inputs) {
    signature.varint(schema->valid_inputs->size());
    for (auto slot : *schema->valid_inputs) { signature.varint(slot); }
  }
  signature.varint(schema->all_valid_inputs.size());
  for (auto slot : schema->all_valid_inputs) { signature.varint(slot); }
  signature.varint(schema->structural_inputs.size());
  for (auto slot : schema->structural_inputs) { signature.varint(slot); }
  // Written only when present: every other signature stays as it was.
  if (!schema->passive_members.empty()) {
    signature.string_field("passive_members");
    signature.varint(schema->passive_members.size());
    for (const auto &path : schema->passive_members) {
      signature.varint(path.size());
      for (auto index : path) { signature.varint(index); }
    }
  }
  // Concrete nested owners carry runtime-only scalar handles; their child
  // plans and typed custom checkpoint contract validate those independently.
  if (!builder.type().ops_ref().checkpoint_ops->supported) {
    sign_scalar_configuration(signature, builder);
  }
  // Empty maps still commit their complete child-plan contract. Otherwise an
  // incompatible strategy could hide behind an empty membership at the cut.
  builder.visit_child_graphs(&signature, [](void *context, ChildGraphInspectionView child) {
    auto &writer = *static_cast<manifest::CanonicalWriter *>(context);
    if (child.graph == nullptr) { throw std::invalid_argument("component checkpoint: missing child plan"); }
    // Transient sinks are no part of the contract, not even by their number.
    std::size_t signed_nodes = 0;
    for (const auto &node : child.graph->nodes()) { signed_nodes += !node.checkpoint_identity().transient; }
    writer.varint(signed_nodes);
    for (const auto &node : child.graph->nodes()) {
      const auto &identity = node.checkpoint_identity();
      if (identity.transient) { continue; }
      if (identity.component.empty()) { throw std::invalid_argument("component checkpoint: child outside managed ownership"); }
      writer.string_field(identity.component);
      writer.string_field(identity.id);
      writer.string_field(identity.signature);
    }
    if (child.output_binding == nullptr) { throw std::invalid_argument("component checkpoint: sink child is unsupported"); }
    node_checkpoint_detail::append_output_binding(writer, *child.graph, *child.output_binding);
  });
  const auto append_source = [&](const auto &self, const WiringPortRef &source) -> void {
    signature.varint(static_cast<std::uint8_t>(source.source_kind()));
    if (const auto *producer = source.peered_node_or_null()) {
      const auto &identity = producer->builder.checkpoint_identity();
      // Preserve cross-scope producers: a selected ancestor can restore both
      // ends, while an inner-only selection cannot. Runtime boundary scopes
      // are included by a hosted selection, rather than exempted here.
      const auto &scope = impl_->checkpoint_component;
      const bool in_component = impl_->checkpoint_records_refusals && scope != worker_checkpoint_scope &&
          scope != worker_boundary_checkpoint_scope;
      const bool inside = identity.component == scope ||
          (identity.component.starts_with(scope) && identity.component.size() > scope.size() &&
           identity.component[scope.size()] == '.');
      if (in_component && !inside &&
          std::find(input_components.begin(), input_components.end(), identity.component) == input_components.end()) {
        input_components.push_back(identity.component);
      }
      signature.varint(identity.component.empty());
      if (identity.component.empty()) {
        if (!checkpoint_ops.boundary_input) {
          throw std::invalid_argument("component checkpoint: external sources must enter through component inputs");
        }
        const auto *producer_schema = producer->builder.type().schema();
        auto probe = producer->builder.make_node();
        auto producer_node = probe.view();
        if (producer_schema->node_kind != NodeKind::PullSource ||
            source.peered_output_kind_or_default() != GraphEdgeSourceKind::Output ||
            !source.peered_path_or_empty().empty() || !producer_node.owns_output() ||
            !ts_checkpoint_eligible(producer_node.output(MIN_DT).data_view())) {
          throw std::invalid_argument("component checkpoint: external inputs require direct owned pull-source outputs");
        }
        // The caller supplies only future events on each run, so source
        // scalars/cursors are intentionally excluded. Its endpoint contract
        // and producer implementation remain part of compatibility identity.
        signature.string_field(producer_schema->name());
        signature.varint(static_cast<std::uint8_t>(producer_schema->node_kind));
        manifest::append_ts_descriptor(signature, producer_schema->output_schema);
        manifest::append_ts_descriptor(signature, source.schema);
      }
      signature.string_field(identity.component);
      signature.string_field(identity.id);
      signature.varint(static_cast<std::uint8_t>(source.peered_output_kind_or_default()));
      signature.varint(source.peered_path_or_empty().size());
      for (auto part : source.peered_path_or_empty()) { signature.varint(part); }
    } else if (source.is_boundary_source()) {
      if (source.is_captured_boundary_source()) {
        throw std::invalid_argument("component checkpoint: implicit captured inputs are unsupported");
      }
      signature.varint(source.boundary_arg_index());
      signature.varint(source.boundary_path().size());
      for (auto part : source.boundary_path()) { signature.varint(part); }
    } else if (source.is_structural_source()) {
      signature.varint(source.structural_children().size());
      for (const auto &child : source.structural_children()) { self(self, child); }
    } else if (source.is_null_source()) {
      // Statically bound to nothing, for good: the kind signed above is the
      // whole contract, and there is no endpoint to restore. A partitioned
      // fixed-size list gives each worker's boundary sink one of these for
      // every index another worker owns.
    } else {
      throw std::invalid_argument("component checkpoint: unsupported delayed input binding");
    }
  };
  signature.varint(inputs.size());
  for (const auto &input : inputs) {
    append_source(append_source, input.source);
    signature.varint(input.target_path.size());
    for (auto part : input.target_path) { signature.varint(part); }
  }
  const std::string_view bytes{reinterpret_cast<const char *>(signature.bytes().data()), signature.size()};
  std::string signed_form{bytes};
  std::string present_form;
  if (released_scalars.has_value()) {
    NodeBuilder released = builder;
    released.scalars(released_scalars);
    manifest::CanonicalWriter configuration;
    configuration.string_field(checkpoint_ops.signature_impl(released));
    signed_form.replace(configuration_begin, configuration_end - configuration_begin,
                        reinterpret_cast<const char *>(configuration.bytes().data()), configuration.size());
    if (signed_form != bytes) { present_form = bytes; }
  }
  auto id = checkpoint_ops.id_impl(builder);
  if (id.empty()) { id = std::to_string(impl_->checkpoint_node_counts[impl_->checkpoint_component]++); }
  if (!impl_->checkpoint_node_ids[impl_->checkpoint_component].insert(id).second) {
    throw std::invalid_argument("component checkpoint: duplicate node id '" + id + "'");
  }
  return {.component = impl_->checkpoint_component,
      .id = std::move(id),
      .signature = std::move(signed_form),
      .input_components = std::move(input_components),
      .present_signature = std::move(present_form)};
}

GlobalSeed Wiring::seed() const noexcept { return impl_->seed; }

void Wiring::release_seed() noexcept { impl_->release_seed(); }

TypeRealizationOptions Wiring::realization_options() const {
  if (const TypeRealizationSnapshot *active = active_type_realization()) {
    return active->options();
  }
  if (impl_->live_global_state.has_value()) {
    return type_realization_options(*impl_->live_global_state);
  }
  GlobalState *seed = impl_->seed_state();
  return seed != nullptr ? type_realization_options(seed->view())
                         : TypeRealizationOptions{};
}

std::vector<std::string> Wiring::current_wiring_path() const {
  return impl_->wiring_path;
}

WiringPathScope::WiringPathScope(Wiring &wiring, std::string label)
    : wiring_(&wiring) {
  wiring.impl_->wiring_path.push_back(label.empty() ? std::string{"<unnamed>"}
                                                    : std::move(label));
}

WiringPathScope::~WiringPathScope() noexcept {
  // The wiring may have been moved (finish / finish_subgraph) while the
  // scope was open; a moved-from wiring has no path left to pop.
  if (wiring_->impl_ != nullptr && !wiring_->impl_->wiring_path.empty()) {
    wiring_->impl_->wiring_path.pop_back();
  }
}

WiringScopeEvent Wiring::begin_observation(WiringScopeEvent event) {
  impl_->wiring_path.push_back(event.label.empty() ? "<unnamed>" : event.label);
  event.path = impl_->wiring_path;
  auto rollback_path = make_scope_exit([&] { impl_->wiring_path.pop_back(); });
  const auto observers = impl_->observers != nullptr
                             ? impl_->observers->observers
                             : std::vector<WiringObserver *>{};
  for (WiringObserver *observer : observers) {
    if (observer == nullptr) {
      continue;
    }
    switch (event.kind) {
    case WiringScopeKind::Graph:
      observer->on_enter_graph_wiring(event);
      break;
    case WiringScopeKind::NestedGraph:
      observer->on_enter_nested_graph_wiring(event);
      break;
    case WiringScopeKind::Node:
      observer->on_enter_node_wiring(event);
      break;
    }
  }
  rollback_path.release();
  return event;
}

void Wiring::end_observation(const WiringScopeEvent &event,
                             std::string_view error) {
  auto pop_path = make_scope_exit([&] {
    if (!impl_->wiring_path.empty()) {
      impl_->wiring_path.pop_back();
    }
  });
  const auto observers = impl_->observers != nullptr
                             ? impl_->observers->observers
                             : std::vector<WiringObserver *>{};
  for (WiringObserver *observer : observers) {
    if (observer == nullptr) {
      continue;
    }
    switch (event.kind) {
    case WiringScopeKind::Graph:
      observer->on_exit_graph_wiring(event, error);
      break;
    case WiringScopeKind::NestedGraph:
      observer->on_exit_nested_graph_wiring(event, error);
      break;
    case WiringScopeKind::Node:
      observer->on_exit_node_wiring(event, error);
      break;
    }
  }
}

void Wiring::notify_overload_resolution(
    const WiringResolutionEvent &event) const {
  const auto observers = impl_->observers->observers;
  for (WiringObserver *observer : observers) {
    if (observer != nullptr) {
      observer->on_overload_resolution(event);
    }
  }
}

bool Wiring::claim_component_id(std::string_view fq_recordable_id) {
  if (reserved_checkpoint_scope(fq_recordable_id)) {
    throw std::invalid_argument("component: recordable id uses the reserved @hgraph. namespace");
  }
  std::string id{fq_recordable_id};
  auto &repeats = impl_->inline_repeats;
  const bool first = impl_->component_ids.emplace(id).second;
  // An instance is a claim some EARLIER index made, in a repeat that is still
  // open. Claimed already by this index -- of any enclosing repeat -- it is a
  // second call site; claimed before any repeat opened, another component.
  const bool instance = !first && !repeats.empty() && impl_->inline_repeat_ids.contains(id) &&
      std::none_of(repeats.begin(), repeats.end(), [&](const auto &claims) { return claims.index.contains(id); });
  if (!first && !instance) {
    throw std::invalid_argument("component: duplicate recordable id '" + id + "' in one wiring");
  }
  if (!repeats.empty()) {
    repeats.back().index.insert(id);
    repeats.back().all.insert(id);
    impl_->inline_repeat_ids.insert(std::move(id));
  }
  return first;
}

Wiring::InlineRepeat::InlineRepeat(Wiring &wiring) : wiring_(wiring) {
  wiring_.impl_->inline_repeats.emplace_back();
  // The mapping ``child_wiring`` applies, for a function that gets no child wiring.
  if (wiring_.impl_->checkpoint_component == worker_boundary_checkpoint_scope) {
    scope_ = wiring_.checkpoint_component(std::string{worker_checkpoint_scope});
    rescoped_ = true;
  }
}

void Wiring::InlineRepeat::next_index() { wiring_.impl_->inline_repeats.back().index.clear(); }

Wiring::InlineRepeat::~InlineRepeat() {
  if (rescoped_) { (void)wiring_.checkpoint_component(std::move(scope_)); }
  auto &repeats = wiring_.impl_->inline_repeats;
  auto claimed = std::move(repeats.back().all);
  repeats.pop_back();
  if (repeats.empty()) { wiring_.impl_->inline_repeat_ids.clear(); return; }
  // To the enclosing index this whole repeat was ONE call site: a second map
  // of the same component beside it, in that index, is a duplicate.
  repeats.back().index.insert(claimed.begin(), claimed.end());
  repeats.back().all.merge(claimed);
}

Wiring::~Wiring() = default;
Wiring::Wiring(Wiring &&) noexcept = default;
Wiring &Wiring::operator=(Wiring &&) noexcept = default;

std::uint64_t Wiring::identity() const noexcept { return impl_->identity; }

std::uint64_t Wiring::root_identity() const noexcept { return impl_->root_identity; }

void Wiring::share_root(const Wiring &wiring) noexcept { impl_->root_identity = wiring.impl_->root_identity; }

void Wiring::retain_extension_state(std::shared_ptr<void> state) {
  if (state == nullptr) {
    throw std::invalid_argument("Wiring extension state must not be null");
  }
  impl_->extension_state.push_back(std::move(state));
}

void Wiring::retain_graph_state(std::shared_ptr<void> state) {
  if (state == nullptr) {
    throw std::invalid_argument("Wiring graph state must not be null");
  }
  impl_->graph_state.push_back(std::move(state));
}

std::shared_ptr<void> Wiring::acquire_extension_state(
    std::type_index key, std::function<std::shared_ptr<void>()> create) {
  if (const auto found = impl_->keyed_extension_state.find(key);
      found != impl_->keyed_extension_state.end()) {
    return found->second;
  }
  if (!create) {
    throw std::invalid_argument("Wiring extension state requires a factory");
  }
  std::shared_ptr<void> state = create();
  if (state == nullptr) {
    throw std::invalid_argument("Wiring extension state factory returned null");
  }
  impl_->keyed_extension_state.emplace(key, state);
  return state;
}

void Wiring::register_pre_rank_finalizer(
    std::function<void(Wiring &)> finalizer) {
  if (!finalizer) {
    throw std::invalid_argument("Wiring pre-rank finalizer must be callable");
  }
  impl_->pre_rank_finalizers.push_back(std::move(finalizer));
}

WiringKind Wiring::kind() const noexcept { return impl_->kind; }

bool Wiring::is_realtime() const noexcept { return impl_->is_realtime; }

WiringOptions Wiring::options() const noexcept {
  return {.is_realtime = impl_->is_realtime,
          .allow_push_sources = impl_->allow_push_sources,
          .inherit_global_context = impl_->inherit_global_context};
}

Wiring &Wiring::label(std::string label) {
  impl_->graph_label = std::move(label);
  return *this;
}

std::string_view Wiring::label() const noexcept { return impl_->graph_label; }

ErasedDelayedBindingWiringPort::ErasedDelayedBindingWiringPort(
    Wiring &wiring, const TSValueTypeMetaData *schema) {
  if (schema == nullptr) {
    throw std::invalid_argument(
        "delayed_binding requires a concrete time-series schema");
  }
  control_ = std::make_shared<WiringDelayedBindingControl>();
  control_->wiring = &wiring;
  control_->schema = schema;
  control_->port = make_delayed_port_tree(&wiring, schema, control_->leaves);
}

WiringDelayedBindingControl &ErasedDelayedBindingWiringPort::control() const {
  if (control_ == nullptr) {
    throw std::logic_error("delayed_binding is not initialized");
  }
  return *control_;
}

WiringPortRef ErasedDelayedBindingWiringPort::port() const {
  return control().port;
}

ErasedDelayedBindingWiringPort &
ErasedDelayedBindingWiringPort::bind(WiringPortRef source) {
  auto &c = control();
  if (c.bound) {
    throw std::logic_error("delayed_binding is already bound");
  }
  if (!graph_wiring_detail::input_accepts_output_schema(c.schema,
                                                        source.schema)) {
    throw std::invalid_argument(
        "delayed_binding output type does not match the port being bound");
  }

  std::vector<DelayedLeafBinding> bindings;
  bindings.reserve(c.leaves.size());
  collect_delayed_leaf_bindings(c.port, source, bindings);
  for (const auto &binding : bindings) {
    if (binding.state->source.has_value()) {
      throw std::logic_error("delayed_binding leaf is already bound");
    }
  }

  std::size_t assigned = 0;
  bool committed = false;
  auto rollback = make_scope_exit([&] {
    if (!committed) {
      for (std::size_t index = 0; index < assigned; ++index) {
        bindings[index].state->source.reset();
      }
    }
  });
  for (auto &binding : bindings) {
    binding.source.arg_tag = WiringPortRef::ArgTag::None;
    binding.state->source = std::move(binding.source);
    ++assigned;
  }
  c.bound = true;
  committed = true;
  return *this;
}

bool ErasedDelayedBindingWiringPort::bound() const { return control().bound; }

const TSValueTypeMetaData *ErasedDelayedBindingWiringPort::schema() const {
  return control().schema;
}

Wiring *ErasedDelayedBindingWiringPort::wiring() const {
  return control().wiring;
}

WiringPortRef Wiring::capture_outer_source(WiringPortRef source) {
  if (impl_->kind != WiringKind::SubGraph) {
    throw std::logic_error(
        "only a compiled sub-graph may capture an enclosing wiring source");
  }
  if (source.schema == nullptr) {
    throw std::logic_error("cannot capture an unbound enclosing wiring source");
  }

  const auto captured_shape = [](const WiringPortRef &outer,
                                 std::size_t capture_index) {
    const auto build = [&](auto &&self, const WiringPortRef &part,
                           std::vector<std::size_t> path) -> WiringPortRef {
      if (part.is_structural_source()) {
        std::vector<WiringPortRef> children;
        children.reserve(part.structural_children().size());
        for (std::size_t child_index = 0;
             child_index < part.structural_children().size(); ++child_index) {
          std::vector<std::size_t> child_path = path;
          child_path.push_back(child_index);
          children.push_back(self(self, part.structural_children()[child_index],
                                  std::move(child_path)));
        }
        return WiringPortRef::structural_source(part.schema,
                                                std::move(children));
      }
      if (part.is_null_source()) {
        return part;
      }
      return WiringPortRef::captured_boundary_source(
          capture_index, std::move(path), part.schema);
    };
    return build(build, outer, {});
  };

  for (std::size_t index = 0; index < impl_->captured_inputs.size(); ++index) {
    if (impl_->captured_inputs[index].same_source_as(source)) {
      return captured_shape(impl_->captured_inputs[index], index);
    }
  }

  const std::size_t index = impl_->captured_inputs.size();
  impl_->captured_inputs.push_back(std::move(source));
  return captured_shape(impl_->captured_inputs.back(), index);
}

namespace {
WiringScopeEvent make_node_wiring_event(
    std::type_index def, const NodeBuilder &builder,
    std::span<const WiringInputRef> inputs) {
  const NodeTypeMetaData *node_type = builder.type().schema();
  std::vector<WiringTypeHandle> input_types;
  std::vector<std::string> input_schemas;
  input_types.reserve(inputs.size());
  input_schemas.reserve(inputs.size());
  for (const WiringInputRef &input : inputs) {
    input_types.emplace_back(input.source.schema);
    input_schemas.push_back(input.source.schema != nullptr
                                ? std::string{input.source.schema->name()}
                                : std::string{"<unwired>"});
  }
  const TSValueTypeMetaData *output_type =
      node_type != nullptr ? node_type->output_schema : nullptr;
  return WiringScopeEvent{
      .kind = WiringScopeKind::Node,
      .label = !builder.label().empty()
                   ? std::string{builder.label()}
                   : (node_type != nullptr ? std::string{node_type->name()}
                                           : std::string{def.name()}),
      .signature = node_type != nullptr ? std::string{node_type->name()}
                                        : std::string{def.name()},
      .input_types = std::move(input_types),
      .input_schemas = std::move(input_schemas),
      .output_type = WiringTypeHandle{output_type},
      .output_schema = output_type != nullptr
                           ? std::string{output_type->name()}
                           : std::string{},
  };
}
} // namespace

void Wiring::set_pending_node_label(std::string expected_operator, std::string label) {
  impl_->expected_label_operator = std::move(expected_operator);
  impl_->pending_label = std::move(label);
}

void Wiring::apply_pending_node_label(std::string_view operator_alias,
                                      NodeBuilder &builder) {
  if (!impl_->pending_label.empty() &&
      operator_alias == impl_->expected_label_operator) {
    builder.label(impl_->pending_label);
    impl_->pending_label.clear();
    impl_->expected_label_operator.clear();
  }
}

void Wiring::clear_pending_node_label() noexcept {
  impl_->pending_label.clear();
  impl_->expected_label_operator.clear();
}

void Wiring::pending_released_value(std::optional<Value> value) noexcept {
  impl_->pending_released = std::move(value);
}

WiringPortRef Wiring::add_node(std::type_index def, NodeBuilder builder,
                               std::span<const WiringInputRef> inputs,
                               Value scalars) {
  impl_->validate_node(builder);
  Value released_scalars;
  if (impl_->pending_released.has_value() && !impl_->checkpoint_component.empty() &&
      builder.type().schema()->name() == "const" && scalars.has_value()) {
    released_scalars = released_scalars_of(scalars, *std::exchange(impl_->pending_released, std::nullopt));
  }
  // Diagnostic label hint (issue #247): consumed before the wiring-observer
  // event so wiring-trace sees the label too.
  if (!impl_->pending_label.empty()) {
    const auto *node_type = builder.type().schema();
    if ((node_type != nullptr &&
         node_type->name() == impl_->expected_label_operator) ||
        builder.label() == impl_->expected_label_operator) {
      builder.label(impl_->pending_label);
      impl_->pending_label.clear();
      impl_->expected_label_operator.clear();
    }
  }
  auto add = [&]() -> WiringPortRef {
  // The passive marker (Python's ``passive(ts)``): a Passive-tagged
  // source removes the receiving slot from THIS node's active list.
  // The resolved schema does not show this; ``make_key`` records the tag.
  // A tagged MEMBER of an assembled input (a variadic argument) leaves the
  // slot active and is excluded on its own.
  std::vector<std::size_t> passive_slots;
  std::vector<std::vector<std::size_t>> passive_members;
  for (std::size_t slot = 0; slot < inputs.size(); ++slot) {
    if (inputs[slot].source.is_passive_usage()) {
      passive_slots.push_back(slot);
    } else {
      collect_passive_members(inputs[slot].source, {slot}, passive_members);
    }
  }
  if (!passive_slots.empty()) {
    builder = builder.with_passive_inputs(
        {passive_slots.data(), passive_slots.size()});
  }
  if (!passive_members.empty()) {
    builder = builder.with_passive_members(std::move(passive_members));
  }

  const WiringNodeSchema schema = resolved_schema_of(builder);

  // Output-less (sink / side-effecting) nodes are never deduped: two identical
  // sinks must stay distinct runtime nodes so each performs its side effect,
  // matching Python where node calls are not common-subexpression-eliminated.
  // Only value-producing nodes are interned, where an identical
  // (def, schema, inputs, scalars) genuinely is one shared subexpression.
  const bool interns = schema.output != nullptr;

  InstanceKey key = make_key(def, schema, inputs, scalars);
  key.component = impl_->checkpoint_component;
  key.released_scalars = released_scalars;
  if (interns) {
    if (auto it = impl_->interned.find(key); it != impl_->interned.end()) {
      const WiringInstance *existing = it->second;
      return WiringPortRef::peered_source(existing, {},
                                          output_schema_of(*existing));
    }
  }

  if (!builder.scalars().has_value()) {
    builder.scalars(std::move(scalars));
  }
  assign_checkpoint_identity(builder, inputs, released_scalars);

  WiringInstance &instance = impl_->instances.emplace_back();
  instance.definition = def;
  instance.builder = std::move(builder);
  instance.inputs.assign(inputs.begin(), inputs.end());
  if (interns) {
    impl_->interned.emplace(std::move(key), &instance);
  }

  return WiringPortRef::peered_source(&instance, {},
                                      output_schema_of(instance));
  };
  if (!has_wiring_observers()) {
    return add();
  }
  return observe(make_node_wiring_event(def, builder, inputs), add);
}

WiringPortRef Wiring::add_node(std::type_index def, NodeBuilder builder,
                               std::span<const WiringPortRef> inputs,
                               Value scalars) {
  std::vector<WiringInputRef> input_refs;
  input_refs.reserve(inputs.size());
  for (const WiringPortRef &input : inputs) {
    input_refs.push_back(WiringInputRef{.source = input});
  }
  return add_node(
      def, std::move(builder),
      std::span<const WiringInputRef>{input_refs.data(), input_refs.size()},
      std::move(scalars));
}

WiringPortRef Wiring::add_unique_node(std::type_index def, NodeBuilder builder,
                                      std::span<const WiringInputRef> inputs,
                                      Value scalars) {
  impl_->validate_node(builder);
  auto add = [&]() -> WiringPortRef {
    if (!builder.scalars().has_value()) {
      builder.scalars(std::move(scalars));
    }
    assign_checkpoint_identity(builder, inputs);

    WiringInstance &instance = impl_->instances.emplace_back();
    instance.definition = def;
    instance.builder = std::move(builder);
    instance.inputs.assign(inputs.begin(), inputs.end());

    return WiringPortRef::peered_source(&instance, {},
                                        output_schema_of(instance));
  };
  if (!has_wiring_observers()) {
    return add();
  }
  return observe(make_node_wiring_event(def, builder, inputs), add);
}

WiringPortRef Wiring::add_unique_node(std::type_index def, NodeBuilder builder,
                                      std::span<const WiringPortRef> inputs,
                                      Value scalars) {
  std::vector<WiringInputRef> input_refs;
  input_refs.reserve(inputs.size());
  for (const WiringPortRef &input : inputs) {
    input_refs.push_back(WiringInputRef{.source = input});
  }
  return add_unique_node(
      def, std::move(builder),
      std::span<const WiringInputRef>{input_refs.data(), input_refs.size()},
      std::move(scalars));
}

void Wiring::add_rank_dependency(const WiringInstance *node,
                                 const WiringInstance *depends_on) {
  if (node == nullptr || depends_on == nullptr) {
    throw std::invalid_argument("rank dependency requires nodes");
  }
  if (node == depends_on) {
    throw std::invalid_argument("rank dependency cannot target the same node");
  }

  if (impl_->rank_dependency_edges.emplace(node, depends_on).second) {
    const_cast<WiringInstance *>(node)->rank_dependencies.push_back(depends_on);
  }
}

void Wiring::set_trait(std::string_view name, const ValueView &value) {
  if (name.empty()) {
    throw std::invalid_argument("graph trait name must not be empty");
  }
  impl_->traits.view().set(name, value);
}

void Wiring::set_trait(std::string_view name, Value &&value) {
  if (name.empty()) {
    throw std::invalid_argument("graph trait name must not be empty");
  }
  impl_->traits.view().set(name, std::move(value));
}

void Wiring::add_same_cycle_pair(const WiringInstance *capture,
                                 const WiringInstance *source) {
  // A same-cycle boundary pairing (shared-output relays): the source is
  // rank-constrained after the capture, and finish() validates the final
  // order so the RUNTIME can trust it unconditionally — the capture
  // schedules the source for the current evaluation time with no checks
  // on the hot path (wiring-time validation over run-time cost).
  add_rank_dependency(source, capture);
  impl_->same_cycle_pairs.push_back(Impl::SameCyclePair{capture, source});
}

void Wiring::validate_same_cycle_pairs(
    const std::unordered_map<const WiringInstance *, std::size_t> &index_of)
    const {
  auto name_of = [](const WiringInstance *instance) {
    if (instance == nullptr) {
      return std::string{"<null>"};
    }
    std::string label = std::string{instance->builder.label()};
    if (!label.empty()) {
      return label;
    }
    const auto *meta = instance->builder.type().schema();
    return meta != nullptr && meta->display_name != nullptr
               ? std::string{meta->display_name}
               : std::string{"<unnamed>"};
  };

  for (const auto &pair : impl_->same_cycle_pairs) {
    const auto capture = index_of.find(pair.capture);
    const auto source = index_of.find(pair.source);
    // A relay source with no consumers is pruned; its capture can remain a
    // live sink. A retained source must still retain and follow its capture.
    if (source == index_of.end()) {
      continue;
    }
    if (capture == index_of.end()) {
      throw std::logic_error(
          "Wiring::finish lost a same-cycle boundary pair node ('" +
          name_of(pair.capture) + "' / '" + name_of(pair.source) + "')");
    }
    if (capture->second >= source->second) {
      throw std::logic_error(
          "Wiring::finish rank violation: same-cycle boundary capture '" +
          name_of(pair.capture) + "' (rank " + std::to_string(capture->second) +
          ") must rank before its paired source '" + name_of(pair.source) +
          "' (rank " + std::to_string(source->second) + ")");
    }
  }
}

void Wiring::register_built_service_path(std::string path,
                                         std::string_view kind) {
  if (path.empty()) {
    throw std::invalid_argument(
        "service/adaptor implementation path must not be empty");
  }

  auto [it, inserted] =
      impl_->built_service_paths.try_emplace(path, std::string{kind});
  if (!inserted) {
    throw std::invalid_argument("duplicate " + std::string{kind} +
                                " implementation registration for '" + path +
                                "'; already registered as " + it->second);
  }
}

void Wiring::register_service_client_path(std::string path,
                                          std::string_view kind,
                                          std::string_view interface_name,
                                          std::string_view specialization) {
  if (path.empty()) {
    throw std::invalid_argument(
        "service/adaptor client path must not be empty");
  }
  for (auto &scope : impl_->implementation_scopes) {
    *scope.boundary_dependency = true;
  }
  auto [it, inserted] = impl_->client_service_paths.try_emplace(
      std::move(path), Impl::ServiceClientIdentity{
          .kind = std::string{kind},
          .interface_name = std::string{interface_name},
          .specialization = std::string{specialization},
      });
  if (!inserted) {
    if ((!kind.empty() && it->second.kind != kind) ||
        (!interface_name.empty() && !it->second.interface_name.empty() &&
         it->second.interface_name != interface_name) ||
        (!specialization.empty() && !it->second.specialization.empty() &&
         it->second.specialization != specialization)) {
      throw std::invalid_argument(
          "conflicting service/adaptor client identity for '" + it->first + "'");
    }
    if (!interface_name.empty() && it->second.interface_name.empty()) {
      it->second.interface_name = interface_name;
    }
    if (!specialization.empty() && it->second.specialization.empty()) {
      it->second.specialization = specialization;
    }
  }
}

void Wiring::register_service_rank_anchor(std::string path,
                                          const WiringInstance *node) {
  if (path.empty()) {
    throw std::invalid_argument(
        "service/adaptor rank anchor path must not be empty");
  }
  if (node == nullptr) {
    return;
  }

  auto [it, inserted] =
      impl_->service_rank_anchors.try_emplace(std::move(path), node);
  if (!inserted && it->second != node) {
    throw std::invalid_argument(
        "conflicting service/adaptor rank anchor for '" + it->first + "'");
  }
}

void Wiring::register_service_client_rank(std::string path,
                                          std::string_view kind,
                                          const WiringInstance *node,
                                          bool receive) {
  if (path.empty()) {
    throw std::invalid_argument(
        "service/adaptor client rank path must not be empty");
  }
  if (node == nullptr) {
    return;
  }

  impl_->service_client_ranks.push_back(Impl::ServiceClientRank{
      .path = std::move(path),
      .kind = std::string{kind},
      .node = node,
      .receive = receive,
  });
}

void Wiring::register_service_implementation_candidate(
    std::vector<std::string> paths, std::string description,
    std::function<void(Wiring &)> materialize) {
  if (impl_->kind == WiringKind::SubGraph) {
    throw std::logic_error(
        "service/adaptor implementations cannot be registered inside an isolated sub-graph");
  }
  if (paths.empty()) {
    throw std::invalid_argument(
        "service/adaptor implementation candidate requires at least one path");
  }
  if (!materialize) {
    throw std::invalid_argument(
        "service/adaptor implementation candidate is not materializable");
  }
  std::sort(paths.begin(), paths.end());
  paths.erase(std::unique(paths.begin(), paths.end()), paths.end());
  for (const auto &path : paths) {
    if (path.empty()) {
      throw std::invalid_argument(
          "service/adaptor implementation candidate path must not be empty");
    }
    if (const auto found = impl_->service_candidate_paths.find(path);
        found != impl_->service_candidate_paths.end()) {
      throw std::invalid_argument(
          "duplicate service/adaptor implementation candidate for '" + path +
          "'; already registered by '" +
          impl_->service_candidates[found->second].description + "'");
    }
  }
  const std::size_t index = impl_->service_candidates.size();
  impl_->service_candidates.push_back(Impl::ServiceImplementationCandidate{
      .paths = std::move(paths),
      .description = std::move(description),
      .materialize = std::move(materialize),
  });
  for (const auto &path : impl_->service_candidates.back().paths) {
    impl_->service_candidate_paths.emplace(path, index);
  }
}

void Wiring::register_default_service_implementation_candidate(
    std::string path_prefix, std::string path_suffix,
    std::string description,
    std::function<void(Wiring &, std::string_view)> materialize) {
  register_default_service_implementation_candidate(
      std::vector<std::pair<std::string, std::string>>{
          {std::move(path_prefix), std::move(path_suffix)}},
      std::move(description), std::move(materialize));
}

void Wiring::register_default_service_implementation_candidate(
    std::string path_prefix, std::string path_suffix,
    std::string specialization, std::string description,
    std::function<void(Wiring &, std::string_view)> materialize) {
  register_default_service_implementation_candidate(
      {WiringDefaultServiceSelector{
          std::move(path_prefix), std::move(path_suffix),
          std::move(specialization)}},
      std::move(description), std::move(materialize));
}

void Wiring::register_default_service_implementation_candidate(
    std::vector<std::pair<std::string, std::string>> path_selectors,
    std::string description,
    std::function<void(Wiring &, std::string_view)> materialize) {
  std::vector<WiringDefaultServiceSelector> selectors;
  selectors.reserve(path_selectors.size());
  for (auto &[prefix, suffix] : path_selectors) {
    selectors.push_back(WiringDefaultServiceSelector{
        std::move(prefix), std::move(suffix), std::nullopt});
  }
  register_default_service_implementation_candidate(
      std::move(selectors), std::move(description), std::move(materialize));
}

void Wiring::register_default_service_implementation_candidate(
    std::vector<WiringDefaultServiceSelector> path_selectors,
    std::string description,
    std::function<void(Wiring &, std::string_view)> materialize) {
  if (impl_->kind == WiringKind::SubGraph) {
    throw std::logic_error(
        "service/adaptor implementations cannot be registered inside an isolated sub-graph");
  }
  if (path_selectors.empty()) {
    throw std::invalid_argument(
        "default service/adaptor implementation candidate requires at least one path selector");
  }
  if (!materialize) {
    throw std::invalid_argument(
        "default service/adaptor implementation candidate is not materializable");
  }
  std::vector<std::string> selector_keys;
  selector_keys.reserve(path_selectors.size());
  for (const auto &[path_prefix, path_suffix, specialization] : path_selectors) {
    if (path_prefix.empty() || path_suffix.empty()) {
      throw std::invalid_argument(
          "default service/adaptor implementation candidate requires a path prefix and suffix");
    }
    std::string selector = path_prefix;
    selector.push_back('\0');
    selector.append(path_suffix);
    selector.push_back('\0');
    selector.push_back(specialization.has_value() ? '=' : '*');
    if (specialization.has_value()) {
      selector.append(*specialization);
    }
    if (const auto found = impl_->default_service_candidates.find(selector);
        found != impl_->default_service_candidates.end()) {
      throw std::invalid_argument(
          "duplicate default service/adaptor implementation candidate for '" +
          path_prefix + "*" + path_suffix + "'; already registered by '" +
          impl_->service_candidates[found->second].description + "'");
    }
    selector_keys.push_back(std::move(selector));
  }
  const std::size_t index = impl_->service_candidates.size();
  impl_->service_candidates.push_back(Impl::ServiceImplementationCandidate{
      .description = std::move(description),
      .materialize_default = std::move(materialize),
      .path_selectors = std::move(path_selectors),
      .default_fallback = true,
  });
  for (auto &selector : selector_keys) {
    impl_->default_service_candidates.emplace(std::move(selector), index);
  }
}

void Wiring::register_catch_all_service_implementation_candidate(
    std::string description, std::function<void(Wiring &)> materialize) {
  if (impl_->kind == WiringKind::SubGraph) {
    throw std::logic_error(
        "service/adaptor implementations cannot be registered inside an isolated sub-graph");
  }
  if (!materialize) {
    throw std::invalid_argument(
        "catch-all service/adaptor implementation candidate is not materializable");
  }
  impl_->service_candidates.push_back(Impl::ServiceImplementationCandidate{
      .description = std::move(description),
      .materialize = std::move(materialize),
      .catch_all = true,
  });
}

void Wiring::build_services() {
  if (impl_->building_services) {
    return;
  }
  impl_->building_services = true;
  const auto reset_building = [this] { impl_->building_services = false; };
  auto reset = make_scope_exit([&] { reset_building(); });
  bool progress = true;
  while (progress) {
  progress = false;

  // Ordinary exact-path candidates form the recursive fixed point. Mark a
  // candidate before invoking it so a recursively requested sibling cannot
  // materialize the same multi-interface implementation twice.
  for (std::size_t i = 0; i < impl_->service_candidates.size(); ++i) {
    auto &candidate = impl_->service_candidates[i];
    if (candidate.materialized || candidate.catch_all || candidate.default_fallback) {
      continue;
    }
    const bool requested = std::ranges::any_of(
        candidate.paths, [&](const std::string &path) {
          return impl_->client_service_paths.contains(path) &&
                 !impl_->built_service_paths.contains(path);
        });
    if (!requested) {
      continue;
    }
    candidate.materialized = true;
    auto materialize = candidate.materialize;
    materialize(*this);
    progress = true;
  }

  // Exact registrations take precedence. For every remaining concrete
  // request, materialize the matching interface-default candidate at that
  // requested path, once per path/specialization.
  const auto clients = service_client_paths();
  for (const auto &[path, _kind] : clients) {
    if (impl_->built_service_paths.contains(path) ||
        impl_->service_candidate_paths.contains(path)) {
      continue;
    }
    for (std::size_t i = 0; i < impl_->service_candidates.size(); ++i) {
      auto &candidate = impl_->service_candidates[i];
      if (!candidate.default_fallback) {
        continue;
      }
      const auto selector = std::ranges::find_if(
          candidate.path_selectors, [&](const auto &value) {
            const auto client = impl_->client_service_paths.find(path);
            return path.starts_with(value.path_prefix) &&
                   path.ends_with(value.path_suffix) &&
                   path.size() >= value.path_prefix.size() + value.path_suffix.size() &&
                   client != impl_->client_service_paths.end() &&
                   (!value.specialization.has_value() ||
                    client->second.specialization == *value.specialization);
          });
      if (selector == candidate.path_selectors.end()) { continue; }
      const std::string concrete_user_path = path.substr(
          selector->path_prefix.size(),
          path.size() - selector->path_prefix.size() - selector->path_suffix.size());
      if (candidate.materialized_paths.contains(concrete_user_path)) { continue; }
      for (const auto &sibling : candidate.path_selectors) {
        const std::string sibling_path = sibling.path_prefix +
                                         concrete_user_path + sibling.path_suffix;
        if (const auto exact = impl_->service_candidate_paths.find(sibling_path);
            exact != impl_->service_candidate_paths.end()) {
          throw std::invalid_argument(
              "default multi-interface implementation '" + candidate.description +
              "' overlaps exact implementation '" +
              impl_->service_candidates[exact->second].description +
              "' at '" + sibling_path + "'");
        }
      }
      candidate.materialized_paths.insert(concrete_user_path);
      auto materialize = candidate.materialize_default;
      impl_->service_materialization_path = path;
      auto clear_path =
          make_scope_exit([&] { impl_->service_materialization_path.clear(); });
      materialize(*this, path);
      progress = true;
      break;
    }
  }

  // Catch-all registrations are ordinary implementation graphs which inspect
  // the complete demand ledger themselves. Compose each once, matching the
  // reference engine; rewiring the same graph for later clients is invalid.
  for (std::size_t i = 0; i < impl_->service_candidates.size(); ++i) {
    auto &candidate = impl_->service_candidates[i];
    if (!candidate.catch_all || candidate.materialized) {
      continue;
    }
    candidate.materialized = true;
    auto materialize = candidate.materialize;
    materialize(*this);
    progress = true;
  }
  }
}

std::vector<std::pair<std::string, std::string>>
Wiring::service_client_paths() const {
  std::vector<std::pair<std::string, std::string>> result;
  result.reserve(impl_->client_service_paths.size());
  for (const auto &[path, identity] : impl_->client_service_paths) {
    result.emplace_back(path, identity.kind);
  }
  std::ranges::sort(result);
  return result;
}

std::vector<WiringServiceClientRecord> Wiring::service_client_records() const {
  std::vector<WiringServiceClientRecord> result;
  for (const auto &[base_path, identity] : impl_->client_service_paths) {
    bool has_rank = false;
    for (const auto &rank : impl_->service_client_ranks) {
      if (rank.path != base_path &&
          !(rank.path.size() > base_path.size() && rank.path.starts_with(base_path) &&
            rank.path[base_path.size()] == '/')) {
        continue;
      }
      has_rank = true;
      result.push_back(WiringServiceClientRecord{
          .base_path = base_path,
          .endpoint_path = rank.path,
          .kind = identity.kind,
          .interface_name = identity.interface_name,
          .specialization = identity.specialization,
          .receive = rank.receive,
      });
    }
    if (!has_rank) {
      result.push_back(WiringServiceClientRecord{
          .base_path = base_path,
          .endpoint_path = base_path,
          .kind = identity.kind,
          .interface_name = identity.interface_name,
          .specialization = identity.specialization,
          .receive = true,
      });
    }
  }
  std::ranges::sort(result, {}, [](const auto &record) {
    return std::tuple{record.base_path, record.endpoint_path, record.receive};
  });
  return result;
}

std::vector<std::pair<std::string, std::string>>
Wiring::built_service_paths() const {
  std::vector<std::pair<std::string, std::string>> result;
  result.reserve(impl_->built_service_paths.size());
  for (const auto &[path, kind] : impl_->built_service_paths) {
    result.emplace_back(path, kind);
  }
  std::ranges::sort(result);
  return result;
}

std::string_view Wiring::service_materialization_path() const noexcept {
  return impl_->service_materialization_path;
}

std::shared_ptr<const bool>
Wiring::service_implementation_boundary_dependency() const {
  if (impl_->implementation_scopes.empty()) {
    return {};
  }
  return impl_->implementation_scopes.back().boundary_dependency;
}

Wiring::ServiceImplementationScope::ServiceImplementationScope(
    Wiring &wiring, std::string description,
    std::vector<WiringServiceImplementationEndpoint> required_endpoints,
    bool require_all)
    : wiring_{&wiring} {
  wiring_->begin_service_implementation(std::move(description),
                                        std::move(required_endpoints), require_all);
  active_ = true;
}

Wiring::ServiceImplementationScope::ServiceImplementationScope(
    Wiring &wiring, std::string description,
    std::vector<std::string> required_endpoints)
    : wiring_{&wiring} {
  wiring_->begin_service_implementation(std::move(description),
                                        std::move(required_endpoints));
  active_ = true;
}

Wiring::ServiceImplementationScope::ServiceImplementationScope(
    ServiceImplementationScope &&other) noexcept
    : wiring_{std::exchange(other.wiring_, nullptr)},
      active_{std::exchange(other.active_, false)} {}

Wiring::ServiceImplementationScope &
Wiring::ServiceImplementationScope::operator=(
    ServiceImplementationScope &&other) noexcept {
  if (this != &other) {
    cancel_if_active();
    wiring_ = std::exchange(other.wiring_, nullptr);
    active_ = std::exchange(other.active_, false);
  }
  return *this;
}

Wiring::ServiceImplementationScope::~ServiceImplementationScope() noexcept {
  cancel_if_active();
}

void Wiring::ServiceImplementationScope::complete() {
  if (!active_) {
    return;
  }
  Wiring *wiring = wiring_;
  active_ = false;
  wiring_ = nullptr;
  wiring->end_service_implementation();
}

void Wiring::ServiceImplementationScope::cancel_if_active() noexcept {
  if (active_ && wiring_ != nullptr) {
    wiring_->cancel_service_implementation();
  }
  active_ = false;
  wiring_ = nullptr;
}

Wiring::ServiceImplementationScope Wiring::service_implementation_scope(
    std::string description,
    std::vector<WiringServiceImplementationEndpoint> required_endpoints,
    bool require_all) {
  return ServiceImplementationScope{*this, std::move(description),
                                    std::move(required_endpoints), require_all};
}

Wiring::ServiceImplementationScope Wiring::service_implementation_scope(
    std::string description, std::vector<std::string> required_endpoints) {
  return ServiceImplementationScope{*this, std::move(description),
                                    std::move(required_endpoints)};
}

void Wiring::begin_service_implementation(
    std::string description, std::vector<std::string> required_endpoints) {
  std::vector<WiringServiceImplementationEndpoint> endpoints;
  endpoints.reserve(required_endpoints.size());
  for (auto &endpoint : required_endpoints) {
    endpoints.push_back(WiringServiceImplementationEndpoint{std::move(endpoint),
                                                            ResolutionMap{}});
  }
  begin_service_implementation(std::move(description), std::move(endpoints), true);
}

void Wiring::begin_service_implementation(
    std::string description,
    std::vector<WiringServiceImplementationEndpoint> required_endpoints,
    bool require_all) {
  Impl::ServiceImplementationScopeState scope;
  scope.description = std::move(description);
  scope.require_all = require_all;
  scope.required_endpoints.reserve(required_endpoints.size());
  for (auto &endpoint : required_endpoints) {
    if (endpoint.endpoint.empty()) {
      throw std::invalid_argument(
          "service/adaptor implementation endpoint must not be empty");
    }
    scope.required_endpoints.insert(endpoint.endpoint);
    scope.endpoint_resolutions.emplace(std::move(endpoint.endpoint),
                                       std::move(endpoint.resolution));
  }
  impl_->implementation_scopes.push_back(std::move(scope));
}

std::vector<std::string> Wiring::service_implementation_used_endpoints() const {
  if (impl_->implementation_scopes.empty()) { return {}; }
  const auto &used = impl_->implementation_scopes.back().used_endpoints;
  return {used.begin(), used.end()};
}

void Wiring::register_service_implementation_stub(std::string endpoint,
                                                  std::string_view kind) {
  if (impl_->implementation_scopes.empty()) {
    throw std::invalid_argument(std::string{kind} +
                                " implementation stub may only be used inside "
                                "a registered implementation graph");
  }

  auto &scope = impl_->implementation_scopes.back();
  if (!scope.required_endpoints.empty() &&
      !scope.required_endpoints.contains(endpoint)) {
    throw std::invalid_argument(
        std::string{kind} + " implementation stub for '" + endpoint +
        "' is not part of active implementation '" + scope.description + "'");
  }
  scope.used_endpoints.insert(std::move(endpoint));
}

ResolutionMap Wiring::service_implementation_stub_resolution(
    const std::string &endpoint) const {
  if (impl_->implementation_scopes.empty()) {
    return ResolutionMap{};
  }
  const auto &scope = impl_->implementation_scopes.back();
  auto it = scope.endpoint_resolutions.find(endpoint);
  return it != scope.endpoint_resolutions.end() ? it->second : ResolutionMap{};
}

void Wiring::end_service_implementation() {
  if (impl_->implementation_scopes.empty()) {
    throw std::logic_error(
        "end_service_implementation called without an active implementation");
  }

  auto scope = std::move(impl_->implementation_scopes.back());
  impl_->implementation_scopes.pop_back();

  std::vector<std::string> missing;
  for (const auto &endpoint : scope.required_endpoints) {
    if (!scope.require_all) { break; }
    if (!scope.used_endpoints.contains(endpoint)) {
      missing.push_back(endpoint);
    }
  }
  if (!missing.empty()) {
    std::sort(missing.begin(), missing.end());
    std::string message =
        "implementation '" + scope.description + "' did not wire required stub";
    if (missing.size() != 1) {
      message.push_back('s');
    }
    message.append(": ");
    for (std::size_t i = 0; i < missing.size(); ++i) {
      if (i != 0) {
        message.append(", ");
      }
      message.append(missing[i]);
    }
    throw std::invalid_argument(message);
  }
}

void Wiring::cancel_service_implementation() noexcept {
  if (!impl_->implementation_scopes.empty()) {
    impl_->implementation_scopes.pop_back();
  }
}

WiringPortRef Wiring::add_node(std::type_index def,
                               const WiringNodeSchema &schema,
                               std::span<const WiringInputRef> inputs,
                               Value scalars,
                               std::function<NodeBuilder()> make_builder) {
  auto add = [&]() -> WiringPortRef {
    const bool interns = schema.output != nullptr;
    InstanceKey key = make_key(def, schema, inputs, scalars);
    key.component = impl_->checkpoint_component;
    if (interns) {
      if (auto it = impl_->interned.find(key); it != impl_->interned.end()) {
        const WiringInstance *existing = it->second;
        return WiringPortRef::peered_source(existing, {},
                                            output_schema_of(*existing));
      }
    }

    NodeBuilder builder = make_builder(); // intern miss: only now pay for (and
                                          // register) the builder
    impl_->validate_node(builder);
    // Deferred builders must consume the same one-shot diagnostic label as
    // ordinary builders.  Keyed nested nodes (map_/mesh_) use this overload,
    // so omitting it loses the enclosing user graph path even though the
    // erased operator call supplied the correct label.
    if (!impl_->pending_label.empty()) {
      const auto *node_type = builder.type().schema();
      if ((node_type != nullptr &&
           node_type->name() == impl_->expected_label_operator) ||
          builder.label() == impl_->expected_label_operator) {
        builder.label(impl_->pending_label);
        impl_->pending_label.clear();
        impl_->expected_label_operator.clear();
      }
    }
    // The supplied scalar participates in wiring interning. A specialised
    // builder may carry a different runtime-only value (for example a nested
    // graph context); preserve that explicit per-instance configuration.
    if (!builder.scalars().has_value()) {
      builder.scalars(std::move(scalars));
    }
    assign_checkpoint_identity(builder, inputs);

    WiringInstance &instance = impl_->instances.emplace_back();
    instance.definition = def;
    instance.builder = std::move(builder);
    instance.inputs.assign(inputs.begin(), inputs.end());
    if (interns) {
      impl_->interned.emplace(std::move(key), &instance);
    }

    return WiringPortRef::peered_source(&instance, {},
                                        output_schema_of(instance));
  };
  if (!has_wiring_observers()) {
    return add();
  }

  std::vector<WiringTypeHandle> input_types;
  std::vector<std::string> input_schemas;
  input_types.reserve(inputs.size());
  input_schemas.reserve(inputs.size());
  for (const WiringInputRef &input : inputs) {
    input_types.emplace_back(input.source.schema);
    input_schemas.push_back(input.source.schema != nullptr
                                ? std::string{input.source.schema->name()}
                                : std::string{"<unwired>"});
  }
  WiringScopeEvent event{
      .kind = WiringScopeKind::Node,
      .label = std::string{def.name()},
      .signature = std::string{def.name()},
      .input_types = std::move(input_types),
      .input_schemas = std::move(input_schemas),
      .output_type = WiringTypeHandle{schema.output},
      .output_schema = schema.output != nullptr
                           ? std::string{schema.output->name()}
                           : std::string{},
  };
  return observe(std::move(event), add);
}

WiringPortRef Wiring::add_node(std::type_index def,
                               const WiringNodeSchema &schema,
                               std::span<const WiringPortRef> inputs,
                               Value scalars,
                               std::function<NodeBuilder()> make_builder) {
  std::vector<WiringInputRef> input_refs;
  input_refs.reserve(inputs.size());
  for (const WiringPortRef &input : inputs) {
    input_refs.push_back(WiringInputRef{.source = input});
  }
  return add_node(
      def, schema,
      std::span<const WiringInputRef>{input_refs.data(), input_refs.size()},
      std::move(scalars), std::move(make_builder));
}

const TSValueTypeMetaData *
Wiring::activate_error_capture(const WiringInstance *node,
                               const TSValueTypeMetaData *error_schema,
                               ErrorCaptureOptions options) {
  if (node == nullptr) {
    throw std::invalid_argument("activate_error_capture: null node");
  }
  // The deque owns the instances (stable addresses); the const port ref
  // names one we own and may amend before finish.
  WiringInstance &instance = const_cast<WiringInstance &>(*node);
  if (!instance.builder.checkpoint_identity().component.empty()) {
    throw std::invalid_argument("component checkpoint: error capture is unsupported; failed evaluations must abort the completed day");
  }
  const NodeTypeMetaData *meta = instance.builder.type().schema();
  ErrorCaptureOptions merged = options;
  if (meta != nullptr && meta->captures_errors) {
    merged.trace_back_depth =
        std::max(merged.trace_back_depth, meta->error_capture.trace_back_depth);
    merged.capture_values =
        merged.capture_values || meta->error_capture.capture_values;
  }
  if (meta == nullptr || meta->error_output_schema == nullptr ||
      merged != meta->error_capture) {
    const NodeTypeRef node_type = instance.builder.type();
    const bool is_map_node = node_type.ops_ref().extended_view_type_id ==
                             MapNodeView::node_view_type_id();
    instance.builder =
        is_map_node ? map_node_with_error_capture(instance.builder,
                                                  error_schema, merged)
                    : instance.builder.with_error_capture(error_schema, merged);
  }
  return instance.builder.type().schema()->error_output_schema;
}

GlobalStateView Wiring::global_state() noexcept {
  if (impl_->live_global_state.has_value()) {
    return *impl_->live_global_state;
  }
  // The bound live seed while it is bound (a C++ context that exits early
  // nulls the binding, so nothing dangles); the internal store otherwise.
  if (GlobalState *seed = impl_->seed_state();
      impl_->kind == WiringKind::TopLevel && seed != nullptr) {
    return seed->view();
  }
  return impl_->global_state.view();
}

GlobalStateView Wiring::operator_state() noexcept {
  if (impl_->live_global_state.has_value()) {
    return *impl_->live_global_state;
  }
  if (GlobalState *seed = impl_->seed_state();
      impl_->kind == WiringKind::SubGraph && seed != nullptr) {
    return seed->view();
  }
  return global_state();
}

void Wiring::prepare_global_entry(std::string_view key, ValueTypeRef binding) {
  if (!binding) {
    throw std::invalid_argument("global-state declaration requires a concrete binding");
  }
  const std::string name{key};
  auto &declarations = *impl_->global_entries;
  const auto found = declarations.entries.find(name);
  if (found != declarations.entries.end() && found->second.schema() != binding.schema()) {
    throw std::invalid_argument("global-state type conflict for '" + name + "'");
  }
  if (found != declarations.entries.end() && found->second != binding) {
    throw std::invalid_argument("global-state storage binding conflict for '" + name + "'");
  }
  if (found == declarations.entries.end() && declarations.closed) {
    throw std::logic_error("global-state declarations are closed for this run");
  }
  const auto seed = operator_state().get(key);
  if (seed.has_value() && seed.schema() != binding.schema()) {
    throw std::invalid_argument("global-state seed type conflict for '" + name + "'");
  }
  declarations.entries.try_emplace(name, binding);
}

bool Wiring::has_global_entry(std::string_view key) const {
  return impl_->global_entries->entries.contains(std::string{key});
}

LoggerView Wiring::logger() const { return LoggerView{&log::logger()}; }

void Wiring::apply_service_rank_dependencies() {
  for (const auto &client : impl_->service_client_ranks) {
    auto anchor_it = impl_->service_rank_anchors.find(client.path);
    if (anchor_it == impl_->service_rank_anchors.end() ||
        anchor_it->second == nullptr) {
      continue;
    }

    const WiringInstance *anchor = anchor_it->second;
    if (anchor == client.node) {
      continue;
    }

    if (client.receive) {
      add_rank_dependency(client.node, anchor);
    } else {
      add_rank_dependency(anchor, client.node);
    }
  }
}

void Wiring::finalize_extensions() {
  // Finalizers are required to be idempotent because snapshot() may be called
  // repeatedly. Use an index so an extension registered by another finalizer
  // in this pass is also given a chance to complete before ranking.
  for (std::size_t index = 0; index < impl_->pre_rank_finalizers.size(); ++index) {
    impl_->pre_rank_finalizers[index](*this);
  }
}

GraphBuilder Wiring::finish_top_level(bool consume_state) {
  // A front end may have closed its composition scope before finish/snapshot.
  // Deferred service and extension wiring still belongs to the labelled root.
  std::optional<WiringPathScope> root_path;
  if (impl_->wiring_path.empty() && !label().empty()) {
    root_path.emplace(*this, std::string{label()});
  }
  if (!impl_->implementation_scopes.empty()) {
    throw std::logic_error("Wiring::finish encountered an unterminated "
                           "service/adaptor implementation scope");
  }
  build_services();
  for (const auto &[path, identity] : impl_->client_service_paths) {
    if (!impl_->built_service_paths.contains(path)) {
      throw std::invalid_argument("missing implementation for " + identity.kind + " '" +
                                  path + "'");
    }
  }

  finalize_extensions();
  apply_service_rank_dependencies(); // add_rank_dependency de-dupes: idempotent
  GlobalState *live = impl_->kind == WiringKind::TopLevel && impl_->live_seeded
                          ? impl_->seed_state()
                          : nullptr;
  if (impl_->live_seeded && live == nullptr) {
    throw std::logic_error(
        "Wiring: the selected GlobalState exited before wiring finished — "
        "the global state must span the wiring process");
  }
  const GlobalStateView selected_state =
      live != nullptr ? live->view() : impl_->global_state.view();
  const auto realization = TypeRealizationSnapshot::capture(
      TypeRegistry::instance(), type_realization_options(selected_state));
  TypeRealizationScope realization_scope{realization.get()};
  const auto all = reachable_instances(impl_->instances);
  RankedGraphBuild build = build_ranked_graph(impl_->instances, all, nullptr);
  validate_same_cycle_pairs(build.index_of);
  // The wiring end FIXES the seed (ruling 2026-07-27): a live-seeded wiring
  // copies the selected GlobalState as it stands NOW — wiring-time
  // configuration and entries included — into the graph as its initial
  // state; the user's state object stays theirs (results copy back at run
  // end). The selected state must span the wiring process. A stateless
  // wiring keeps the internal store: moved on the consuming finish() path,
  // copied on the snapshot() path so the wiring stays live.
  build.graph_builder.global_state(
      live != nullptr    ? GlobalState{*live}
      : consume_state    ? std::move(impl_->global_state)
                         : GlobalState{impl_->global_state});
  // The final seed can have changed since declaration. Validate every entry
  // on the isolation copy and reserve stable cells there, never in the live
  // owner state that receives copy-out after execution.
  for (const auto &[key, binding] : impl_->global_entries->entries) {
    (void)build.graph_builder.global_state().prepare(key, binding);
  }
  if (consume_state) { impl_->global_entries->closed = true; }
  build.graph_builder.type_realization(realization);
  if (!impl_->graph_label.empty()) {
    build.graph_builder.label(impl_->graph_label);
  }
  const ValueView traits_value = impl_->traits.as_value().view();
  const auto traits_map = traits_value.as_map();
  for (const auto [key, boxed] : traits_map) {
    build.graph_builder.trait(key.checked_as<Str>(), boxed.as_any().get());
  }
  for (const auto &state : impl_->graph_state) {
    build.graph_builder.retain_extension_state(state);
  }
  return std::move(build.graph_builder);
}

GraphBuilder Wiring::finish() && { return finish_top_level(true); }

GraphBuilder Wiring::snapshot() & { return finish_top_level(false); }

CompiledSubGraph Wiring::finish_subgraph(
    std::optional<WiringPortRef> output,
    std::vector<const TSValueTypeMetaData *> input_schemas) && {
  if (!impl_->implementation_scopes.empty()) {
    throw std::logic_error("Wiring::finish_subgraph encountered an "
                           "unterminated service/adaptor implementation scope");
  }
  finalize_extensions();

  // Keep the callable's logical result before materialising any child-only
  // terminal. CompiledSubGraph exposes this schema to every consumer and
  // records the physical terminal schema separately below.
  const TSValueTypeMetaData *logical_output_schema =
      output.has_value() ? output->schema : nullptr;

  // A composed TSB/TSL has no single endpoint of its own. Preserve its field
  // bindings through the structural-REF node instead of copying partial
  // values through a materializer. The compiled graph records that internal
  // REF terminal separately from the logical structural result type.
  // An unchanged structural boundary argument remains the zero-node alias
  // handled below.
  if (output.has_value() && output->is_structural_source()) {
    const OuterCaptureCollector output_captures{
        .base_index = input_schemas.size(),
        .captured = impl_->captured_inputs,
    };
    const auto boundary = structural_boundary_ordinal(*output, output_captures);
    const bool unchanged_boundary =
        boundary.has_value() && *boundary < input_schemas.size() &&
        input_schemas[*boundary] == output->schema;
    if (!unchanged_boundary) {
      auto &registry = TypeRegistry::instance();
      output = graph_wiring_detail::adapt_source_for_input(
          *this, registry.ref(output->schema), std::move(*output));
    }
  }

  apply_service_rank_dependencies();
  const TypeRealizationOptions realization_options =
      this->realization_options();
  const auto realization = TypeRealizationSnapshot::capture(
      TypeRegistry::instance(), realization_options);
  TypeRealizationScope realization_scope{realization.get()};
  CompiledSubGraph compiled;
  compiled.input_schemas = std::move(input_schemas);

  OuterCaptureCollector captures{
      .base_index = compiled.input_schemas.size(),
      .captured = std::move(impl_->captured_inputs),
  };

  struct ExternalServiceEndpoint {
    std::string_view path{};
    WiringPortRef::ArgTag arg_tag{WiringPortRef::ArgTag::None};
  };
  const auto endpoint_for =
      [](std::string_view label) -> std::optional<ExternalServiceEndpoint> {
    constexpr std::array prefixes{
        std::pair{std::string_view{"shared_output_source:"},
                  WiringPortRef::ArgTag::PassThrough},
        std::pair{std::string_view{"subscription_key_source:"},
                  WiringPortRef::ArgTag::Passive},
        std::pair{std::string_view{"request_input_source:"},
                  WiringPortRef::ArgTag::Passive},
    };
    for (const auto &[prefix, arg_tag] : prefixes) {
      if (label.starts_with(prefix)) {
        return ExternalServiceEndpoint{label.substr(prefix.size()), arg_tag};
      }
    }
    return std::nullopt;
  };
  const auto endpoint_belongs_to = [](std::string_view endpoint,
                                      std::string_view service_path) {
    return endpoint == service_path || (endpoint.size() > service_path.size() &&
                                        endpoint.starts_with(service_path) &&
                                        endpoint[service_path.size()] == '/');
  };

  std::vector<const WiringInstance *> external_instances;
  for (const auto &[service_path, service_identity] : impl_->client_service_paths) {
    if (impl_->built_service_paths.contains(service_path)) {
      continue;
    }

    bool found_endpoint = false;
    for (const WiringInstance &instance : impl_->instances) {
      const auto endpoint = endpoint_for(instance.builder.label());
      if (!endpoint.has_value() ||
          !endpoint_belongs_to(endpoint->path, service_path)) {
        continue;
      }

      found_endpoint = true;
      if (std::ranges::find(external_instances, &instance) !=
          external_instances.end()) {
        continue;
      }
      const auto *source_schema = output_schema_of(instance);
      if (source_schema == nullptr) {
        throw std::logic_error(
            "external service transport source has no output schema");
      }
      std::vector<NestedServiceRank> ranks;
      for (const auto &rank : impl_->service_client_ranks) {
        if (rank.node != &instance) {
          continue;
        }
        const auto duplicate = std::ranges::find_if(
            ranks, [&](const NestedServiceRank &existing) {
              return existing.path == rank.path && existing.receive == rank.receive;
            });
        if (duplicate == ranks.end()) {
          ranks.push_back(NestedServiceRank{
              .path = rank.path,
              .kind = rank.kind,
              .receive = rank.receive,
          });
        }
      }
      compiled.external_service_inputs.push_back(NestedServiceInput{
          .service_path = service_path,
          .service_kind = service_identity.kind,
          .interface_name = service_identity.interface_name,
          .specialization = service_identity.specialization,
          .definition = instance.definition,
          .builder = instance.builder,
          .source_schema = source_schema,
          .arg_tag = endpoint->arg_tag,
          .ranks = std::move(ranks),
      });
      external_instances.push_back(&instance);
    }
    if (!found_endpoint) {
      throw std::invalid_argument(
          "nested graph cannot externalize " + service_identity.kind + " '" +
          service_path +
          "': no supported service transport endpoint was wired");
    }
  }

  std::unordered_set<const WiringInstance *> owned_instances;
  owned_instances.reserve(impl_->instances.size());
  for (const WiringInstance &instance : impl_->instances) {
    owned_instances.insert(&instance);
  }
  std::unordered_set<const WiringInstance *> external_instance_set{
      external_instances.begin(), external_instances.end()};
  if (output.has_value() && output->is_delayed_source()) {
    output = resolve_delayed_source(*output);
  }
  std::unordered_set<const WiringInstance *> escaped_outputs;
  if (output.has_value()) {
    collect_escaped_output_producers(*output, {}, escaped_outputs);
  }
  const auto all = reachable_instances(impl_->instances, &escaped_outputs,
                                       &external_instance_set);
  prune_outer_captures(captures, all, output);
  collect_child_captures(all, output, owned_instances, external_instance_set, captures);
  ExternalSources external_sources;
  const std::size_t external_base =
      captures.base_index + captures.captured.size();
  for (std::size_t index = 0; index < external_instances.size(); ++index) {
    external_sources.endpoints.emplace(external_instances[index],
                                       external_base + index);
  }
  const auto add_projection = [&](const WiringPortRef &source) {
    auto &inputs = compiled.external_service_inputs;
    if (!external_sources.projections
             .try_emplace(ExternalSources::key_of(source),
                          external_base + inputs.size())
             .second) {
      return;
    }
    NestedServiceInput input =
        inputs[external_sources.endpoints.at(source.peered_node()) -
               external_base];
    input.ranks.clear(); // the endpoint's own entry registers them
    input.source_path = source.peered_path();
    input.source_schema = source.schema;
    inputs.push_back(std::move(input));
  };
  for (const WiringInstance *instance : all) {
    for (const WiringInputRef &input : instance->inputs) {
      visit_external_projections(input.source, external_instance_set,
                                 add_projection);
    }
  }
  if (output.has_value()) {
    visit_external_projections(*output, external_instance_set, add_projection);
  }

  RankedGraphBuild build = build_ranked_graph(
      impl_->instances, all, &compiled.input_bindings, &captures, &external_sources,
      &escaped_outputs);
  validate_same_cycle_pairs(build.index_of);
  // GraphBuilder's default construction honours an active top-level
  // GlobalContext. A compiled child must instead share its root graph's
  // runtime state, so discard that constructor-time seed here.
  build.graph_builder.global_state(GlobalState{});
  // Clearing the child's private seed must not clear representation policy:
  // nested runtime storage and values use the root's immutable realization.
  build.graph_builder.type_realization(realization);
  const ValueView traits_value = impl_->traits.as_value().view();
  const auto traits_map = traits_value.as_map();
  for (const auto [key, boxed] : traits_map) {
    build.graph_builder.trait(key.checked_as<Str>(), boxed.as_any().get());
  }
  for (const auto &state : impl_->graph_state) {
    build.graph_builder.retain_extension_state(state);
  }
  compiled.graph_builder = std::move(build.graph_builder);
  const auto &index_of = build.index_of;

  bind_ranked_output(compiled, output, logical_output_schema, index_of,
                     external_sources, captures);

  for (const WiringPortRef &outer : captures.captured) {
    compiled.input_schemas.push_back(outer.schema);
  }
  compiled.captured_inputs = std::move(captures.captured);
  for (const NestedServiceInput &input : compiled.external_service_inputs) {
    compiled.input_schemas.push_back(input.source_schema);
  }

  if (impl_->live_global_state.has_value()) {
    compiled.prepared_global_entries = impl_->global_entries->entries;
    for (const auto &[key, binding] : compiled.prepared_global_entries) {
      (void)impl_->live_global_state->prepare(key, binding);
    }
  } else if (impl_->global_state.as_value().view().as_map().size() != 0) {
    // An isolated child's private seed would be discarded: nested graphs
    // delegate global state to the root graph at runtime.
    throw std::invalid_argument(
        "Wiring::finish_subgraph: a sub-graph compose must not seed "
        "GlobalState (nested graphs share the "
        "root graph's state); seed it on the outer wiring");
  }

  return compiled;
}
} // namespace hgraph
