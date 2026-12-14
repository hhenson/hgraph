#include <hgraph/types/time_series/ts_output.h>

#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/node.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_output/alternative.h>

#include <stdexcept>
#include <utility>

namespace hgraph {
namespace {
// Fixed prefixes can host keyed endpoint projections. A growing list
// needs a wiring-time converter wherever it occurs in that prefix.
// The schemas are value-equivalent. Skip REF markers on either side
// without constructing dereferenced schemas on the runtime binding path.
[[nodiscard]] bool requires_growing_key_conversion(
    const TSValueTypeMetaData *source, const TSValueTypeMetaData *requested,
    bool in_growing_list = false) noexcept {
  if (source == requested) { return false; }
  if (source->kind == TSTypeKind::REF) { source = source->referenced_ts(); }
  if (requested->kind == TSTypeKind::REF) { requested = requested->referenced_ts(); }
  switch (requested->kind) {
  case TSTypeKind::TSL:
    return requires_growing_key_conversion(source->element_ts(), requested->element_ts(),
                                           in_growing_list || requested->is_unbounded_tsl());
  case TSTypeKind::TSD:
    return (in_growing_list && source->key_type() != requested->key_type()) ||
           requires_growing_key_conversion(source->element_ts(), requested->element_ts(), in_growing_list);
  case TSTypeKind::TSS:
    return in_growing_list && !time_series_key_layouts_match(source, requested);
  case TSTypeKind::TSB:
    for (std::size_t i = 0; i < requested->field_count(); ++i) {
      if (requires_growing_key_conversion(source->fields()[i].type, requested->fields()[i].type, in_growing_list)) {
        return true;
      }
    }
    return false;
  default:
    return false;
  }
}

// REF tokens have identical storage even when their targets require a
// converter. Check the designated lists before borrowing the raw handle.
[[nodiscard]] bool can_borrow_output(const TSValueTypeMetaData *source,
                                     const TSValueTypeMetaData *requested) noexcept {
  return source == requested ||
         (time_series_schema_equivalent(source, requested) &&
          time_series_key_layouts_match(source, requested) &&
          !requires_growing_key_conversion(source, requested));
}

[[nodiscard]] TSOutputTypeRef
realized_output_type_for(const TSValueTypeMetaData *schema,
                         const TypeRealizationSnapshot &snapshot,
                         ValueStorageVariant value_storage) {
  auto &factory = TSDataPlanFactory::instance();
  if (schema == nullptr) {
    return {};
  }

  if (schema->value_schema != nullptr &&
      (schema->kind == TSTypeKind::TS || schema->kind == TSTypeKind::TSB)) {
    const auto realized = active_graph_value_realization()
                              ? snapshot.graph_type_for(schema->value_schema)
                              : snapshot.type_for(schema->value_schema);
    if (schema->kind == TSTypeKind::TS &&
        (realized !=
             ValuePlanFactory::instance().type_for(schema->value_schema) ||
         value_storage != ValueStorageVariant::Native)) {
      return factory.output_type_for(schema, realized, value_storage);
    }
    if (realized !=
        ValuePlanFactory::instance().type_for(schema->value_schema)) {
      return factory.output_type_for(schema, realized,
                                     ValueStorageVariant::Native);
    }
  }

  if (schema->kind == TSTypeKind::TSD && schema->element_ts() != nullptr) {
    const auto realized_key = active_graph_value_realization()
                                  ? snapshot.graph_type_for(schema->key_type())
                                  : snapshot.type_for(schema->key_type());
    const auto canonical_key =
        ValuePlanFactory::instance().type_for(schema->key_type());
    const auto realized_element = realized_output_type_for(
        schema->element_ts(), snapshot, value_storage);
    const auto canonical_element =
        factory.output_type_for(schema->element_ts());
    if ((realized_key && realized_key != canonical_key) ||
        (realized_element && realized_element != canonical_element)) {
      return factory.keyed_output_type_for(schema, realized_key,
                                           realized_element.as_role());
    }
  }

  if (schema->kind == TSTypeKind::TSS && schema->value_schema != nullptr) {
    const auto *key_schema = schema->value_schema->element_type;
    const auto realized_key = active_graph_value_realization()
                                  ? snapshot.graph_type_for(key_schema)
                                  : snapshot.type_for(key_schema);
    const auto canonical_key =
        ValuePlanFactory::instance().type_for(key_schema);
    if (realized_key && realized_key != canonical_key) {
      return factory.keyed_output_type_for(schema, realized_key);
    }
  }

  return factory.output_type_for(schema, value_storage);
}
} // namespace

TSOutput::TSOutput() noexcept = default;
    DebugTSStorageOffsets TSOutput::debug_storage_offsets() noexcept
    {
        static const auto offsets = [] {
            const TSOutput sample;
            return sample.data_.debug_offsets(&sample);
        }();
        return offsets;
    }

TSOutput::TSOutput(TSOutputTypeRef type) : data_(type) { attach_root_parent(); }

TSOutput::TSOutput(const TSValueTypeMetaData &schema)
    : data_(checked_data_for(&schema)) {
  attach_root_parent();
}

TSOutput::TSOutput(const TSValueTypeMetaData *schema)
    : data_(checked_data_for(schema)) {
  attach_root_parent();
}

TSOutput::TSOutput(const TSValueTypeMetaData &schema,
                   ValueStorageVariant value_storage)
    : data_(checked_data_for(&schema, value_storage)) {
  attach_root_parent();
}

TSOutput::TSOutput(const TSValueTypeMetaData *schema,
                   ValueStorageVariant value_storage)
    : data_(checked_data_for(schema, value_storage)) {
  attach_root_parent();
}

TSOutput::TSOutput(const TSEndpointSchema &endpoint_schema)
    : data_(checked_data_for(endpoint_schema)) {
  attach_root_parent();
}

TSOutput::~TSOutput() noexcept { invalidate_observers(); }

TSOutput::TSOutput(const TSOutput &other) : data_(copyable_data(other)) {
  attach_root_parent();
}

TSOutput &TSOutput::operator=(const TSOutput &other) {
  if (this != &other) {
    invalidate_observers();
    alternatives_.reset();
    data_ = other.data_;
    attach_root_parent();
  }
  return *this;
}

TSOutput::TSOutput(TSOutput &&other) noexcept {
  other.invalidate_observers();
  other.alternatives_.reset();
  data_ = std::move(other.data_);
  attach_root_parent();
}

TSOutput &TSOutput::operator=(TSOutput &&other) noexcept {
  if (this != &other) {
    invalidate_observers();
    other.invalidate_observers();
    alternatives_.reset();
    other.alternatives_.reset();
    data_ = std::move(other.data_);
    attach_root_parent();
  }
  return *this;
}

bool TSOutput::has_value() const noexcept { return data_.has_value(); }

TSOutputTypeRef TSOutput::type_ref() const {
  const auto type = data_.type_ref();
  return type ? TSOutputTypeRef::checked(type) : TSOutputTypeRef{};
}

const TSValueTypeMetaData *TSOutput::schema() const noexcept {
  return data_.schema();
}

TSDataView TSOutput::data_view() { return data_.view(); }

TSDataView TSOutput::data_view() const { return data_.view(); }

void TSOutput::subscribe(Notifiable *observer) {
  if (!has_value()) {
    throw std::logic_error("TSOutput::subscribe requires a bound output");
  }
  data_view().subscribe(observer);
}

void TSOutput::unsubscribe(Notifiable *observer) {
  if (!has_value()) {
    throw std::logic_error("TSOutput::unsubscribe requires a bound output");
  }
  data_view().unsubscribe(observer);
}

TSOutputView TSOutput::view(DateTime evaluation_time) {
  return TSOutputView{this, data_view(), evaluation_time};
}

TSOutputView TSOutput::view(DateTime evaluation_time) const {
  return TSOutputView{this, data_view(), evaluation_time};
}

bool TSOutput::binding_compatible(
    const TSValueTypeMetaData *source_schema,
    const TSValueTypeMetaData &requested_schema) noexcept {
  if (time_series_schema_equivalent(source_schema, &requested_schema) ||
      time_series_value_equivalent(source_schema, &requested_schema)) {
    return !requires_growing_key_conversion(source_schema, &requested_schema);
  }
  return source_schema != nullptr &&
         detail::TSOutputAlternativeStore::can_bind(source_schema, requested_schema);
}

TSOutputHandle
TSOutput::binding_for(const TSOutputView &source,
                      const TSValueTypeMetaData &requested_schema) const {
  if (source.output() != this) {
    throw std::invalid_argument(
        "TSOutput::binding_for requires a view owned by this output");
  }
  const auto *source_schema = source.schema();
  if (source_schema == nullptr) {
    throw std::invalid_argument(
        "TSOutput::binding_for requires a typed output view");
  }

  if (can_borrow_output(source_schema, &requested_schema)) {
    return source.handle();
  }

  const bool signal_from_reference =
      requested_schema.kind == TSTypeKind::SIGNAL &&
      source_schema->kind == TSTypeKind::REF;
  if (!signal_from_reference &&
      !binding_compatible(source_schema, requested_schema)) {
    throw std::invalid_argument("TSOutput alternative binding requires "
                                "dereference-compatible schemas: source '" +
                                std::string{source_schema->name()} +
                                "', requested '" +
                                std::string{requested_schema.name()} + "'");
  }

  if (!alternatives_) {
    alternatives_ = std::make_unique<detail::TSOutputAlternativeStore>();
  }
  return alternatives_->binding_for(source, requested_schema);
}

std::optional<TSOutputAlternativeDescriptor> TSOutput::checkpoint_alternative(
    const TSOutputHandle &handle) const {
  if (handle.output() != this) {
    throw std::invalid_argument("checkpoint adapter cursor belongs to another output");
  }
  return alternatives_ ? alternatives_->checkpoint_alternative(handle) : std::nullopt;
}

void TSOutput::visit_checkpoint_alternative_endpoints(
    const std::function<void(const TSOutputHandle &, const TSOutputAlternativeDescriptor &)> &visitor) const {
  if (alternatives_) { alternatives_->visit_checkpoint_alternative_endpoints(visitor); }
}

std::vector<TSOutputAlternativeCheckpoint> TSOutput::capture_checkpoint_alternatives(
    const std::function<bool(const TSOutputHandle &)> &include_source) const {
  return alternatives_ ? alternatives_->capture_checkpoint_alternatives(include_source)
                       : std::vector<TSOutputAlternativeCheckpoint>{};
}

TSOutputHandle TSOutput::checkpoint_binding_for(const TSOutputView &source,
                                               const TSValueTypeMetaData &requested_schema) const {
  if (source.output() != this || source.schema() == nullptr) {
    throw std::invalid_argument("checkpoint adapter requires a typed cursor owned by this output");
  }
  if (can_borrow_output(source.schema(), &requested_schema)) { return source.handle(); }
  const bool signal_from_reference = requested_schema.kind == TSTypeKind::SIGNAL &&
                                     source.schema()->kind == TSTypeKind::REF;
  if (!signal_from_reference && !binding_compatible(source.schema(), requested_schema)) {
    throw std::invalid_argument("checkpoint adapter requires dereference-compatible schemas");
  }
  if (!alternatives_) { alternatives_ = std::make_unique<detail::TSOutputAlternativeStore>(); }
  return alternatives_->checkpoint_binding_for(source, requested_schema);
}

void TSOutput::restore_checkpoint_alternative(const TSOutputView &source,
    const TSValueTypeMetaData &requested_schema, const TSCheckpointImage &clocks,
    DateTime evaluation_time) const {
  if (source.output() != this || source.schema() == nullptr) {
    throw std::invalid_argument("checkpoint adapter restore requires this output's typed source");
  }
  if (can_borrow_output(source.schema(), &requested_schema)) {
    throw std::invalid_argument("checkpoint adapter restore requires a schema adaptation");
  }
  static_cast<void>(checkpoint_binding_for(source, requested_schema));
  alternatives_->restore_checkpoint_alternative(source, requested_schema, clocks, evaluation_time);
}

DynamicStorageMetrics TSOutput::dynamic_storage_metrics() const noexcept {
  DynamicStorageMetrics result = data_.has_value()
                                     ? data_.view().dynamic_storage_metrics()
                                     : DynamicStorageMetrics{};
  if (alternatives_) {
    result.live_bytes += sizeof(detail::TSOutputAlternativeStore);
    result.reserved_bytes += sizeof(detail::TSOutputAlternativeStore);
    result += alternatives_->dynamic_storage_metrics();
  }
  return result;
}

void TSOutput::release_alternative_subscriptions(
    DateTime release_time) const noexcept {
  if (alternatives_) {
    alternatives_->release_subscriptions(release_time);
  }
}

TSData TSOutput::checked_data_for(const TSValueTypeMetaData *schema) {
  return checked_data_for(schema, ValueStorageVariant::Native);
}

TSOutputTypeRef TSOutput::resolved_type_for(const TSValueTypeMetaData *schema,
                                            ValueStorageVariant value_storage) {
  if (schema == nullptr) {
    throw std::invalid_argument("TSOutput requires a time-series schema");
  }
  if (const auto *snapshot = active_type_realization(); snapshot != nullptr) {
    return realized_output_type_for(schema, *snapshot, value_storage);
  }
  return TSDataPlanFactory::instance().output_type_for(schema, value_storage);
}

TSData TSOutput::checked_data_for(const TSValueTypeMetaData *schema,
                                  ValueStorageVariant value_storage) {
  return TSData{resolved_type_for(schema, value_storage)};
}

TSOutputTypeRef detail::resolved_endpoint_output_type(const TSEndpointSchema &endpoint_schema) {
  if (endpoint_schema.empty() || endpoint_schema.schema() == nullptr) {
    throw std::invalid_argument(
        "TSOutput requires a non-empty output endpoint schema");
  }
  if (const auto *schema = endpoint_schema.schema();
      endpoint_schema.is_local()) {
    return TSOutput::resolved_type_for(schema, ValueStorageVariant::Native);
  }
  const auto type = detail::output_data_storage_type_for(endpoint_schema);
  if (!type) {
    throw std::logic_error(
        "TSOutput could not resolve output endpoint storage");
  }
  return TSOutputTypeRef::checked(type);
}

TSData TSOutput::checked_data_for(const TSEndpointSchema &endpoint_schema) {
  return TSData{detail::resolved_endpoint_output_type(endpoint_schema)};
}

const TSData &TSOutput::copyable_data(const TSOutput &other) {
  return other.data_;
}

void TSOutput::invalidate_observers() noexcept {
  if (!data_.has_value()) {
    return;
  }
  detail::invalidate_owned_ts_data_tree(data_.view());
}

void TSOutput::attach_root_parent() {
  if (has_value()) {
    auto root = data_view();
    root.bind_parent(*this, TS_DATA_NO_CHILD_ID);
    detail::attach_owned_ts_data_parents(root.borrowed_ref());
  }
}

void TSOutput::record_child_modified(std::size_t, DateTime) {
  // Root outputs have no parent to notify and no eager delta state to mark;
  // delta visibility is read-gated and reclamation is lazy (next mutation).
}

NodeView TSOutput::owner_node() const {
  return has_value() ? data_view().owner_node() : NodeView{};
}

GraphView TSOutput::owner_graph() const {
  return has_value() ? data_view().owner_graph() : GraphView{};
}

void TSOutput::bind_node_parent(const NodeView &node,
                                TSEndpointOwnerPort port) {
  if (has_value()) {
    data_view().bind_parent(node, port);
  }
}

void TSOutput::clear_node_parent() { attach_root_parent(); }

} // namespace hgraph
