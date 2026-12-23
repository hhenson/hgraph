#include "checkpoint_signature.h"
#include "failed_child_graph.h"
#include <hgraph/runtime/tsl_map_node.h>

#include <hgraph/runtime/nested_graph_storage.h>
#include <hgraph/runtime/node_checkpoint.h>
#include <hgraph/manifest/canonical.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/primitive_types.h>
#include <hgraph/util/scope.h>

#include "deferred_composition.h"
#include "mapped_child_bindings.h"
#include "mapped_key_source.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph
{
    namespace
    {
        constexpr std::string_view tsl_map_storage_field_name{"tsl_map"};

        struct TslMapEntry
        {
            explicit TslMapEntry(std::size_t index_) : index(static_cast<Int>(index_)) {}

            // The child subscribes to index_source, so reverse destruction
            // must tear the graph down before the source, its Value, and child_spec.
            Value                           index{};
            runtime_detail::MappedKeySource index_source{};
            SingleNestedGraphNodeSpec       child_spec{};
            Value                           composition_state{};
            GraphValue                      graph{};
        };

        struct TslMapNodeStorage
        {
            TslMapNodeStorage() = default;

            TslMapNodeStorage(const TslMapNodeStorage &)            = delete;
            TslMapNodeStorage &operator=(const TslMapNodeStorage &) = delete;
            TslMapNodeStorage(TslMapNodeStorage &&)                 = delete;
            TslMapNodeStorage &operator=(TslMapNodeStorage &&)      = delete;

            ~TslMapNodeStorage() { stop_and_destroy_noexcept(); }

            InPlaceGraphSlotStore<TslMapEntry> entries{};
            std::vector<TSOutputHandle>        outer_sources{};
            std::vector<std::size_t>           multiplexed_sizes{};
            std::size_t                        live_count{0};
            // The child being evaluated. Still set after an exception, it
            // names the child that raised so a capture can report that
            // child's failing node rather than this host (hgraph#2259).
            std::size_t                        evaluating_index_plus_one{0};

            static constexpr std::size_t npos = static_cast<std::size_t>(-1);
            std::size_t                  resume_index{npos};
            bool                         pass_abandoned{false};  // a captured failure ended the last pass

            [[nodiscard]] std::size_t active_count() const noexcept {
                std::size_t count = 0;
                for (std::size_t index = 0; index < live_count; ++index) {
                    const auto *entry = entries.entry_at(index);
                    if (entry != nullptr && entry->graph.has_value() && entry->graph.view().started()) { ++count; }
                }
                return count;
            }

            void stop_and_destroy_noexcept() noexcept {
                for (std::size_t index = 0; index < entries.slot_capacity(); ++index) {
                    auto *entry = entries.entry_at(index);
                    if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started()) { continue; }
                    static_cast<void>(fallback_on_exception(false, [&] {
                        entry->graph.view().stop();
                        return true;
                    }));
                }
                entries.destroy_all();
                outer_sources.clear();
                multiplexed_sizes.clear();
                live_count   = 0;
                resume_index = npos;
            }

            void stop_and_destroy(DateTime evaluation_time)
            {
                FirstExceptionRecorder failures;
                for (std::size_t index = 0; index < entries.slot_capacity(); ++index)
                {
                    auto *entry = entries.entry_at(index);
                    if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started()) { continue; }
                    failures.capture([&] { entry->graph.view().stop(evaluation_time); });
                }
                entries.destroy_all();
                outer_sources.clear();
                multiplexed_sizes.clear();
                live_count = 0;
                resume_index = npos;
                failures.rethrow_if_any();
            }
        };

        struct TslMapNodeContext
        {
            TslMapNodeSpec             spec{};
            runtime_detail::MappedChildAccessPlan access{};
            std::size_t                storage_offset{0};
            MemoryUtils::StorageLayout graph_layout{};
        };

        [[nodiscard]] std::vector<std::unique_ptr<TslMapNodeContext>> &tsl_map_node_contexts() noexcept {
            // Type-level contexts outlive all graphs and the registries their
            // builders reference; match the other nested node context stores.
            static auto *contexts = new std::vector<std::unique_ptr<TslMapNodeContext>>;
            return *contexts;
        }

        [[nodiscard]] const TslMapNodeContext *register_tsl_map_node_context(TslMapNodeSpec spec,
                                                                             runtime_detail::MappedChildAccessPlan access,
                                                                             std::size_t storage_offset,
                                                                             MemoryUtils::StorageLayout graph_layout) {
            auto        context = std::make_unique<TslMapNodeContext>(TslMapNodeContext{
                .spec           = std::move(spec),
                .access         = std::move(access),
                .storage_offset = storage_offset,
                .graph_layout   = graph_layout,
            });
            const auto *result  = context.get();
            tsl_map_node_contexts().push_back(std::move(context));
            return result;
        }

        [[nodiscard]] NodeStorageMetrics tsl_map_storage_metrics(
            const void *raw_context, const void *memory) noexcept {
            const auto &context = *static_cast<const TslMapNodeContext *>(raw_context);
            const auto &storage = *MemoryUtils::cast<const TslMapNodeStorage>(
                MemoryUtils::advance(memory, context.storage_offset));
            return NodeStorageMetrics{
                .nested_graph_count = storage.entries.entry_count(),
                .nested_graph_capacity = storage.entries.slot_capacity(),
                .nested_graph_blocks = storage.entries.block_count(),
                .dynamic_live_bytes = storage.entries.live_bytes(),
                .dynamic_reserved_bytes = storage.entries.reserved_bytes(),
            };
        }

        [[nodiscard]] const SingleNestedGraphNodeSpec &entry_child_spec(
            const TslMapNodeSpec &spec, const TslMapEntry &entry) noexcept
        {
            return spec.compose ? entry.child_spec : spec.child;
        }

        [[nodiscard]] MapOutputBindingMode entry_output_binding_mode(
            const TslMapNodeSpec &spec, const SingleNestedGraphNodeSpec &child_spec) noexcept
        {
            if (spec.output_binding_mode == MapOutputBindingMode::ChildTerminalWritesElement)
            {
                return MapOutputBindingMode::ChildTerminalWritesElement;
            }
            if (child_spec.output_binding.has_value() &&
                child_spec.output_binding->kind == NestedGraphOutputBinding::Kind::ParentInput)
            {
                return MapOutputBindingMode::OutputElementForwardsToParentSource;
            }
            return spec.output_binding_mode;
        }

        void visit_tsl_map_child(const void *raw_context,
                                 const NodeBuilder &,
                                 void *visitor_context,
                                 ChildGraphVisitor visitor)
        {
            const auto &context = *static_cast<const TslMapNodeContext *>(raw_context);
            if (context.spec.compose) { return; }
            visitor(visitor_context, ChildGraphInspectionView{
                                         .graph = &context.spec.child.graph_builder,
                                         .output_binding = context.spec.child.output_binding
                                                               ? &*context.spec.child.output_binding
                                                               : nullptr,
                                     });
        }


        struct TslMapSourceStatus
        {
            /** An outer source re-pointed: every child's boundary may have moved. */
            bool        bindings_changed{false};
            std::size_t runtime_size{0};
            bool        has_valid_empty_source{false};
            /** Logical indices some multiplexed source gained or lost this cycle.
                Only children at those indices see a different boundary -- an
                element that now exists, or no longer does -- so only they are
                rebound. Rebinding every child whenever any source changed
                length made a list grown an element at a time quadratic. */
            std::size_t resized_begin{static_cast<std::size_t>(-1)};
            std::size_t resized_end{0};
        };

        [[nodiscard]] TslMapSourceStatus update_tsl_map_sources(const TSInputView &root_input, TslMapNodeStorage &storage,
                                                                const TslMapNodeSpec &spec) {
            const std::size_t outer_count         = root_input.as_bundle().size();
            const bool        handles_initialized = storage.outer_sources.size() == outer_count;
            storage.outer_sources.resize(outer_count);

            TslMapSourceStatus status;
            for (std::size_t index = 0; index < outer_count; ++index) {
                TSOutputHandle current = effective_output_handle(root_input.indexed_child_at(index).bound_output());
                if (!current.same_as(storage.outer_sources[index])) {
                    storage.outer_sources[index] = current;
                    status.bindings_changed      = status.bindings_changed || handles_initialized;
                }
            }

            const bool sizes_initialized = storage.multiplexed_sizes.size() == spec.multiplexed_inputs.size();
            storage.multiplexed_sizes.resize(spec.multiplexed_inputs.size());
            for (std::size_t mux = 0; mux < spec.multiplexed_inputs.size(); ++mux) {
                const std::size_t outer_index = spec.multiplexed_inputs[mux];
                auto              source      = root_input.indexed_child_at(outer_index).bound_output();
                const std::size_t size        = source.bound() ? source.as_list().size() : 0;
                status.runtime_size           = std::max(status.runtime_size, size);
                status.has_valid_empty_source = status.has_valid_empty_source || (size == 0 && source.valid());
                if (sizes_initialized && size != storage.multiplexed_sizes[mux])
                {
                    status.resized_begin = std::min(status.resized_begin, std::min(size, storage.multiplexed_sizes[mux]));
                    status.resized_end   = std::max(status.resized_end, std::max(size, storage.multiplexed_sizes[mux]));
                }
                storage.multiplexed_sizes[mux] = size;
            }
            return status;
        }

        [[nodiscard]] const TSValueTypeMetaData *resolve_tsl_map_arg_source_schema(
            const NodeTypeMetaData &meta, const TslMapNodeSpec &spec, std::size_t arg_index) {
            if (arg_index >= spec.args.size()) { return nullptr; }
            const auto *input_fields = meta.input_schema->fields();
            const auto &arg = spec.args[arg_index];
            switch (arg.kind) {
                case MapArgSourceKind::Key:
                    return spec.index_output_schema;
                case MapArgSourceKind::Element: {
                    const auto *tsl_schema =
                        TypeRegistry::instance().dereference(input_fields[arg.outer_index].type);
                    if (tsl_schema == nullptr || tsl_schema->kind != TSTypeKind::TSL) { return nullptr; }
                    return tsl_schema->element_ts();
                }
                case MapArgSourceKind::OuterInput:
                    return input_fields[arg.outer_index].type;
            }
            return nullptr;
        }

        void validate_tsl_map_child_spec(const NodeTypeMetaData &meta, const TslMapNodeSpec &spec,
                                         const SingleNestedGraphNodeSpec &child, bool is_deferred) {
            const bool has_output = meta.output_schema != nullptr;
            if (child.output_binding.has_value() != has_output) {
                throw std::invalid_argument("tsl_map_node child output binding must be "
                                            "present exactly when the map has an output");
            }

            const auto resolve_arg_path = [&](std::span<const std::size_t> path) -> const TSValueTypeMetaData * {
                if (path.empty() || path[0] >= spec.args.size()) { return nullptr; }
                const TSValueTypeMetaData *root = resolve_tsl_map_arg_source_schema(meta, spec, path[0]);
                const auto suffix = path.subspan(1);
                return spec.args[path[0]].kind == MapArgSourceKind::OuterInput
                           ? runtime_detail::walk_input_source_schema_path(root, suffix)
                           : runtime_detail::walk_schema_path(root, suffix, true);
            };

            const std::size_t child_node_count = child.graph_builder.node_count();
            if (child.output_binding.has_value()) {
                const auto &binding = *child.output_binding;
                if (!binding.target_path.empty()) {
                    throw std::invalid_argument("tsl_map_node child output binding target path must be empty");
                }
                const TSValueTypeMetaData *expected_element =
                    is_deferred && spec.deferred_output_schema != nullptr
                        ? spec.deferred_output_schema
                        : meta.output_schema->element_ts();
                switch (binding.kind) {
                    case NestedGraphOutputBinding::Kind::ChildOutput: {
                        if (binding.source.node >= child_node_count) {
                            throw std::invalid_argument("tsl_map_node child output source node is out of range");
                        }
                        if (!binding.source.path.empty() &&
                            spec.output_binding_mode != MapOutputBindingMode::OutputElementForwardsToChildTerminal) {
                            throw std::invalid_argument(
                                "tsl_map_node projected child output binding requires child-terminal forwarding mode");
                        }
                        if (spec.output_binding_mode == MapOutputBindingMode::OutputElementForwardsToParentSource) {
                            throw std::invalid_argument(
                                "tsl_map_node child output cannot use parent-source forwarding mode");
                        }
                        const NodeTypeMetaData *terminal_meta =
                            child.graph_builder.nodes()[binding.source.node].type().schema();
                        const TSValueTypeMetaData *terminal_schema =
                            terminal_meta != nullptr
                                ? runtime_detail::walk_schema_path(
                                      terminal_meta->output_schema, binding.source.path, true)
                                : nullptr;
                        if (terminal_schema == nullptr) {
                            throw std::invalid_argument(
                                "tsl_map_node child output binding does not resolve to an output schema");
                        }
                        if (expected_element != nullptr &&
                            !time_series_schema_equivalent(expected_element, terminal_schema) &&
                            !time_series_value_equivalent(expected_element, terminal_schema)) {
                            throw std::invalid_argument(
                                "tsl_map_node child output schema is incompatible with the TSL output element");
                        }
                        break;
                    }
                    case NestedGraphOutputBinding::Kind::ParentInput: {
                        if (binding.parent_source_path.empty()) {
                            throw std::invalid_argument(
                                "tsl_map_node parent-input output binding requires a source ordinal");
                        }
                        if (binding.parent_source_path[0] >= spec.args.size()) {
                            throw std::invalid_argument(
                                "tsl_map_node parent-input output source ordinal is out of range");
                        }
                        if (is_deferred) {
                            if (spec.output_binding_mode == MapOutputBindingMode::ChildTerminalWritesElement) {
                                throw std::invalid_argument(
                                    "tsl_map_node parent-input output binding requires a forwarding output mode");
                            }
                        } else if (spec.output_binding_mode != MapOutputBindingMode::OutputElementForwardsToParentSource) {
                            throw std::invalid_argument(
                                "tsl_map_node parent-input output binding requires parent-source forwarding mode");
                        }
                        const TSValueTypeMetaData *source_schema = resolve_arg_path(binding.parent_source_path);
                        if (source_schema == nullptr) {
                            throw std::invalid_argument(
                                "tsl_map_node parent-input output source path is out of range");
                        }
                        if (expected_element != nullptr &&
                            !time_series_schema_equivalent(expected_element, source_schema) &&
                            !time_series_value_equivalent(expected_element, source_schema)) {
                            throw std::invalid_argument(
                                "tsl_map_node parent-input output schema is incompatible with the TSL output element");
                        }
                        break;
                    }
                }
            }

            for (const NestedGraphInputBinding &binding : child.input_bindings) {
                if (binding.source_path.empty() || binding.source_path[0] >= spec.args.size()) {
                    throw std::invalid_argument("tsl_map_node child input binding requires a "
                                                "valid boundary argument ordinal");
                }
                if (binding.target.node >= child_node_count) {
                    throw std::invalid_argument("tsl_map_node child input target node is out of range");
                }
                const TSValueTypeMetaData *source_schema = resolve_arg_path(binding.source_path);
                if (source_schema == nullptr) {
                    throw std::invalid_argument("tsl_map_node child input binding source path is out of range");
                }
                const NodeTypeMetaData *target_meta =
                    child.graph_builder.nodes()[binding.target.node].type().schema();
                const TSValueTypeMetaData *target_schema =
                    target_meta != nullptr
                        ? runtime_detail::walk_schema_path(target_meta->input_schema, binding.target.path, false)
                        : nullptr;
                if (target_schema == nullptr) {
                    throw std::invalid_argument("tsl_map_node child input binding target path is out of range");
                }
                if (!graph_wiring_detail::input_accepts_output_schema(target_schema, source_schema)) {
                    throw std::invalid_argument(
                        "tsl_map_node child input binding source schema is incompatible with target input");
                }
                if (is_deferred && !spec.deferred_input_schemas.empty()) {
                    if (binding.source_path[0] >= spec.deferred_input_schemas.size()) {
                        throw std::invalid_argument(
                            "tsl_map_node child input binding source ordinal is outside its declared deferred boundary");
                    }
                    const TSValueTypeMetaData *declared_root = spec.deferred_input_schemas[binding.source_path[0]];
                    if (declared_root != nullptr) {
                        const auto suffix = std::span<const std::size_t>{binding.source_path}.subspan(1);
                        const TSValueTypeMetaData *declared_source =
                            spec.args[binding.source_path[0]].kind == MapArgSourceKind::OuterInput
                                ? runtime_detail::walk_input_source_schema_path(declared_root, suffix)
                                : runtime_detail::walk_schema_path(declared_root, suffix, true);
                        if (declared_source == nullptr ||
                            !graph_wiring_detail::input_accepts_output_schema(target_schema, declared_source)) {
                            throw std::invalid_argument(
                                "tsl_map_node child input binding violates its declared deferred input boundary");
                        }
                    }
                }
            }
        }

        void create_tsl_map_entry(const NodeView &view, const TslMapNodeContext &context, TslMapNodeStorage &storage,
                                  std::size_t slot, DateTime evaluation_time) {
            const auto index = context.spec.partition.logical_index(slot);
            const TslMapNodeSpec &spec = context.spec;
            if (index > static_cast<std::size_t>(std::numeric_limits<Int>::max())) {
                throw std::length_error("tsl_map_node index exceeds int64 range");
            }
            if (storage.entries.entry_at(slot) != nullptr) {
                throw std::logic_error("tsl_map_node cannot reconstruct a live list index");
            }

            auto &entry    = storage.entries.construct_at(slot, index);
            auto  rollback = UnwindCleanupGuard([&] {
                if (view.has_output() &&
                    spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement)
                {
                    auto output = view.output(MIN_DT);
                    if (output.bound() && index < output.as_list().size())
                    {
                        static_cast<void>(clear_forwarding_output_tree(output.indexed_child_at(index)));
                    }
                }
                if (entry.graph.has_value() && entry.graph.view().started()) { entry.graph.view().stop(); }
                storage.entries.destroy_at(slot);
            });

            if (spec.compose) {
                auto composed = runtime_detail::compose_deferred_child(view, spec.compose, "map");
                validate_tsl_map_child_spec(*view.schema(), spec, composed.spec, /*is_deferred=*/true);
                entry.child_spec = std::move(composed.spec);
                entry.composition_state = std::move(composed.composition_state);
                entry.graph = entry.child_spec.graph_builder.make_nested_graph(view.pointer());
            } else {
                entry.graph = spec.child.graph_builder.make_nested_graph(view.pointer(), storage.entries.graph_memory(slot),
                                                                         context.graph_layout);
            }
            if (spec.index_output_schema != nullptr) {
                entry.index_source.bind(*spec.index_output_schema, entry.index, evaluation_time);
            }

            const auto &child_spec = entry_child_spec(spec, entry);
            const TSOutputView index_source =
                entry.index_source.bound() ? entry.index_source.view(evaluation_time) : TSOutputView{};
            runtime_detail::bind_mapped_child_inputs(view, entry.graph.view(), evaluation_time, child_spec, context.access,
                                                     entry.index.view(), index_source,
                                                     std::nullopt, false, true);
            runtime_detail::bind_mapped_child_output(view, entry.graph.view(), evaluation_time, child_spec.output_binding,
                                                     context.access, entry.index.view(), index_source,
                                                     entry_output_binding_mode(spec, child_spec));
            entry.graph.view().start(evaluation_time);
            schedule_sampled_input_consumers(entry.graph.view(), evaluation_time, child_spec.input_bindings);
            entry.graph.view().as_nested().propagate_schedule();
            rollback.release();
        }

        /**
         * Retire the child graphs for indices the source lists no longer have.
         *
         * Truncation is the dynamic-TSL removal shape (RFC 0031): the surplus
         * children are the tail, so they stop and destroy in reverse index
         * order before the owned output list is shortened or withdrawn. A later
         * re-grow constructs a fresh child, exactly as the keyed maps do on
         * re-insertion.
         */
        void retire_tsl_map_entries(const NodeView &view, const TslMapNodeSpec &spec, TslMapNodeStorage &storage,
                                    std::size_t child_count, const TslMapSourceStatus &sources, DateTime evaluation_time) {
            FirstExceptionRecorder failures;
            const bool output_forwards =
                spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement;
            for (std::size_t index = storage.live_count; index-- > child_count;) {
                auto *entry = storage.entries.entry_at(index);
                if (entry == nullptr) { continue; }
                if (entry->graph.has_value() && entry->graph.view().started())
                {
                    // Timed stop, as the keyed map's per-key removal does: the
                    // child is retired mid-cycle, not at node teardown.
                    failures.capture([&] { entry->graph.view().stop(evaluation_time); });
                }
                if (!output_forwards) { storage.entries.destroy_at(index); }
            }
            auto output = view.has_output() ? view.output(evaluation_time) : TSOutputView{};
            if (output.bound()) {
                failures.capture([&] {
                    if (sources.runtime_size != 0 || sources.has_valid_empty_source) {
                        output.as_list().resize(sources.runtime_size);
                    } else {
                        static_cast<void>(output.begin_mutation(evaluation_time).invalidate());
                    }
                });
            }
            if (output_forwards) {
                for (std::size_t index = storage.live_count; index-- > child_count;) {
                    storage.entries.destroy_at(index);
                }
            }
            storage.live_count = child_count;
            failures.rethrow_if_any();
        }

        /** Rebind the children in slots ``[first, last)``. */
        void refresh_tsl_map_bindings(const NodeView &view, const TslMapNodeContext &context, TslMapNodeStorage &storage,
                                      std::size_t first, std::size_t last, DateTime evaluation_time) {
            const auto &spec = context.spec;
            for (std::size_t index = first; index < last; ++index) {
                auto *entry = storage.entries.entry_at(index);
                if (entry == nullptr || !entry->graph.has_value()) { continue; }
                const auto &child_spec = entry_child_spec(spec, *entry);
                const TSOutputView index_source =
                    entry->index_source.bound() ? entry->index_source.view(evaluation_time) : TSOutputView{};
                runtime_detail::bind_mapped_child_inputs(view, entry->graph.view(), evaluation_time, child_spec,
                                                         context.access,
                                                         entry->index.view(), index_source);
                const auto mode = entry_output_binding_mode(spec, child_spec);
                if (mode == MapOutputBindingMode::OutputElementForwardsToParentSource) {
                    runtime_detail::bind_mapped_child_output(view, entry->graph.view(), evaluation_time,
                                                             child_spec.output_binding, context.access,
                                                             entry->index.view(), index_source, mode);
                }
            }
        }

        bool tsl_map_evaluate_impl(const void *, const NodeView &view, DateTime evaluation_time) {
            if (!view.started()) { return true; }

            auto        typed   = view.as<TslMapNodeView>();
            const auto &context = *static_cast<const TslMapNodeContext *>(typed.internal_context());
            auto       &storage = *MemoryUtils::cast<TslMapNodeStorage>(typed.internal_storage());
            storage.entries.bind_graph_layout(context.graph_layout);

            const bool resuming         = storage.resume_index != TslMapNodeStorage::npos;
            bool       bindings_changed = false;
            if (!resuming) {
                auto root_input                  = view.input(evaluation_time);
                const TslMapSourceStatus sources = update_tsl_map_sources(root_input, storage, context.spec);
                bindings_changed = std::exchange(storage.pass_abandoned, false) || sources.bindings_changed;
                if (!bindings_changed) {
                    for (const auto &arg : context.access.args) {
                        if (arg.source.kind == MapArgSourceKind::OuterInput &&
                            arg.refreshes_projected_children &&
                            root_input.indexed_child_at(arg.source.outer_index).modified()) {
                            bindings_changed = true;
                            break;
                        }
                    }
                }
                const auto child_count = context.spec.partition.child_count(sources.runtime_size);
                if (child_count < storage.live_count) {
                    retire_tsl_map_entries(view, context.spec, storage, child_count, sources, evaluation_time);
                } else if (sources.runtime_size == 0 && view.has_output()) {
                    auto output = view.output(evaluation_time);
                    auto list = output.as_list();
                    if (sources.has_valid_empty_source) {
                        // No child can publish the empty result. Repeating the resize is silent.
                        list.resize(0);
                    } else if (output.valid() || list.size() != 0) {
                        static_cast<void>(output.begin_mutation(evaluation_time).invalidate());
                    }
                }
                // Preserve ordinary grow-on-child-write behavior. A worker
                // that loses no child may still need to discard unowned tail
                // slots when the source shrinks. Never create a visible output
                // merely because another worker has a new input index.
                if (context.spec.partition.count != 1 && view.has_output()) {
                    auto root_output = view.output(evaluation_time);
                    auto output = root_output.as_list();
                    if (output.size() > sources.runtime_size) { output.resize(sources.runtime_size); }
                }
                // The slot store grows to exactly what it is asked for, copying its
                // slot table and allocating a block each time, so a list that
                // grows an element at a time has to ask geometrically.
                if (child_count > storage.entries.slot_capacity()) {
                    storage.entries.reserve_to(std::max(child_count, storage.entries.slot_capacity() * 2));
                }
                // Children that exist already; the ones created below are bound
                // as they are made.
                const std::size_t existing = storage.live_count;
                for (std::size_t index = storage.live_count; index < child_count; ++index) {
                    create_tsl_map_entry(view, context, storage, index, evaluation_time);
                    ++storage.live_count;
                }
                if (bindings_changed) {
                    refresh_tsl_map_bindings(view, context, storage, 0, existing, evaluation_time);
                } else if (sources.resized_begin < sources.resized_end) {
                    // Slot s holds logical index group + s * count, so the slots
                    // inside a logical range are one contiguous run.
                    const auto &partition = context.spec.partition;
                    refresh_tsl_map_bindings(view, context, storage,
                                             std::min(partition.child_count(sources.resized_begin), existing),
                                             std::min(partition.child_count(sources.resized_end), existing),
                                             evaluation_time);
                }
            }

            const std::size_t start_index = resuming ? storage.resume_index : 0;
            for (std::size_t index = start_index; index < storage.live_count; ++index) {
                auto *entry = storage.entries.entry_at(index);
                if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started()) { continue; }

                auto       child       = entry->graph.view();
                const bool resume_this = resuming && index == storage.resume_index;
                if (child.next_scheduled_time() <= evaluation_time || resume_this) {
                    storage.evaluating_index_plus_one = index + 1;
                    const bool completed = child.evaluate(evaluation_time);
                    storage.evaluating_index_plus_one = 0;
                    if (!completed) {
                        storage.resume_index = index;
                        return false;
                    }
                    // Direct-write terminals already notify the list through
                    // their re-homed output endpoint. Only a preserved child
                    // terminal needs the explicit final-state reconciliation;
                    // doing it for direct writes can expose a partially
                    // evaluated list to same-cycle downstream nodes.
                    if (context.spec.output_binding_mode !=
                        MapOutputBindingMode::ChildTerminalWritesElement)
                    {
                        runtime_detail::finalize_mapped_child_output(
                            view, evaluation_time,
                            entry_child_spec(context.spec, *entry).output_binding,
                            context.access.output,
                            entry->index.view());
                    }
                }
            }
            storage.resume_index = TslMapNodeStorage::npos;
            return true;
        }

        void tsl_map_pass_abandoned(const NodeView &view) noexcept {
            auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(view.as<TslMapNodeView>().internal_storage());
            storage.pass_abandoned = true;
            storage.resume_index   = TslMapNodeStorage::npos;
        }

        void tsl_map_node_stop(const NodeView &view, DateTime evaluation_time) {
            auto typed = view.as<TslMapNodeView>();
            const auto &context = *static_cast<const TslMapNodeContext *>(typed.internal_context());
            auto *storage = MemoryUtils::cast<TslMapNodeStorage>(typed.internal_storage());
            FirstExceptionRecorder failures;
            if (view.has_output() &&
                context.spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement)
            {
                auto output = view.output(MIN_DT);
                if (output.bound())
                {
                    const std::size_t output_size = output.as_list().size();
                    for (std::size_t slot = 0; slot < storage->live_count; ++slot)
                    {
                        const std::size_t index = context.spec.partition.logical_index(slot);
                        if (index < output_size)
                        {
                            failures.capture([&] {
                                static_cast<void>(clear_forwarding_output_tree(output.indexed_child_at(index)));
                            });
                        }
                    }
                }
            }
            failures.capture([&] { storage->stop_and_destroy(evaluation_time); });
            failures.rethrow_if_any();
        }

        void validate_tsl_map_checkpoint_mode(const TslMapNodeContext &context)
        {
            if (context.spec.partition.count != 1)
                throw std::invalid_argument("component checkpoint: partitioned list maps are not recoverable");
            if (context.spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement)
                throw std::invalid_argument(
                    "component checkpoint: dynamic list map forwarding outputs require reference recovery support");
            if (context.spec.compose && context.spec.checkpoint_signature.empty())
                throw std::invalid_argument(
                    "component checkpoint: deferred dynamic list map requires a stable checkpoint_signature");
        }

        [[nodiscard]] std::string tsl_map_checkpoint_signature(const NodeBuilder &builder)
        {
            const auto &context = *static_cast<const TslMapNodeContext *>(builder.type().ops_ref().extended_view_context);
            validate_tsl_map_checkpoint_mode(context);
            const auto &spec = context.spec;
            manifest::CanonicalWriter signature;
            signature.varint(2);
            signature.varint(static_cast<std::uint8_t>(spec.output_binding_mode));
            signature.varint(spec.index_output_schema != nullptr);
            signature.varint(spec.args.size());
            for (const auto &arg : spec.args)
            {
                signature.varint(static_cast<std::uint8_t>(arg.kind));
                signature.varint(arg.outer_index);
            }
            signature.varint(spec.multiplexed_inputs.size());
            for (const auto index : spec.multiplexed_inputs) { signature.varint(index); }
            signature.varint(static_cast<bool>(spec.compose));
            if (spec.compose)
            {
                signature.string_field(spec.checkpoint_signature);
                signature.varint(spec.deferred_input_schemas.size());
                for (const auto *schema : spec.deferred_input_schemas)
                {
                    manifest::append_ts_descriptor(signature, schema);
                }
                manifest::append_ts_descriptor(signature, spec.deferred_output_schema);
                signature.varint(spec.preserve_terminal);
            }
            else
            {
                node_checkpoint_detail::append_input_bindings(
                    signature, spec.child.graph_builder, spec.child.input_bindings);
            }
            const auto &bytes = signature.bytes();
            return {reinterpret_cast<const char *>(bytes.data()), bytes.size()};
        }

        [[nodiscard]] NodeCheckpointState capture_tsl_map_checkpoint(
            const NodeView &view, const CaptureGraphCheckpoint &capture_graph)
        {
            const auto typed = view.as<TslMapNodeView>();
            const auto &context = *static_cast<const TslMapNodeContext *>(typed.internal_context());
            validate_tsl_map_checkpoint_mode(context);
            const auto &storage = *MemoryUtils::cast<const TslMapNodeStorage>(typed.internal_storage());
            if (storage.resume_index != TslMapNodeStorage::npos)
                throw std::logic_error("component checkpoint: dynamic list map has incomplete child evaluation");
            if (storage.live_count > static_cast<std::size_t>(std::numeric_limits<Int>::max()))
                throw std::length_error("component checkpoint: dynamic list map exceeds supported index range");
            NodeCheckpointState image;
            std::vector<Value> composition_states;
            image.children.reserve(storage.live_count);
            for (std::size_t index = 0; index < storage.live_count; ++index)
            {
                const auto *entry = storage.entries.entry_at(index);
                if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started() ||
                    entry->graph.view().failed_node().valid())
                    throw std::logic_error("component checkpoint: dynamic list map child is not complete");
                if (!capture_graph)
                    throw std::logic_error("component checkpoint: dynamic list map requires child capture");
                ChildGraphCheckpoint child;
                child.slot = index;
                child.key = Value{entry->index.view()};
                if (entry->index_source.bound())
                    child.key_last_modified_time =
                        entry->index_source.view(view.graph().evaluation_time()).last_modified_time();
                child.graph = capture_graph(entry->graph.view());
                if (!child.graph)
                    throw std::logic_error("component checkpoint: dynamic list map child image is empty");
                image.children.push_back(std::move(child));
                if (context.spec.compose)
                {
                    composition_states.push_back(Value{entry->composition_state.view()});
                }
            }
            Value membership_payload{static_cast<Int>(storage.live_count)};
            image.payload = context.spec.compose
                                ? runtime_detail::encode_deferred_map_payload(
                                      std::move(membership_payload), std::move(composition_states))
                                : std::move(membership_payload);
            return image;
        }

        void prepare_tsl_map_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                        DateTime evaluation_time, const PrepareGraphCheckpoint &prepare_graph)
        {
            const auto typed = view.as<TslMapNodeView>();
            const auto &context = *static_cast<const TslMapNodeContext *>(typed.internal_context());
            validate_tsl_map_checkpoint_mode(context);
            auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(typed.internal_storage());
            if (storage.live_count != 0 || storage.entries.has_entries())
                throw std::logic_error("component checkpoint: dynamic list map restore requires a fresh instance");
            if (!image.payload.has_value() || !image.endpoints.empty())
                throw std::invalid_argument("component checkpoint: dynamic list map has invalid membership state");
            Value membership_holder{};
            std::vector<Value> composition_states;
            if (context.spec.compose)
            {
                auto decoded = runtime_detail::decode_deferred_map_payload(
                    image.payload, image.children.size(), "dynamic list map");
                membership_holder = std::move(decoded.membership);
                composition_states = std::move(decoded.composition_states);
            }
            const ValueView membership_value =
                context.spec.compose ? membership_holder.view() : image.payload.view();
            if (!membership_value.has_value() ||
                membership_value.schema() != scalar_descriptor<Int>::value_meta())
                throw std::invalid_argument("component checkpoint: dynamic list map has invalid membership state");
            const auto count = membership_value.checked_as<Int>();
            if (count < 0 || static_cast<std::uint64_t>(count) != image.children.size())
                throw std::invalid_argument("component checkpoint: dynamic list map child count mismatch");
            for (std::size_t index = 0; index < image.children.size(); ++index)
            {
                const auto &child = image.children[index];
                if (child.slot != index || !child.key.has_value() ||
                    child.key.schema() != scalar_descriptor<Int>::value_meta() ||
                    child.key.view().checked_as<Int>() != static_cast<Int>(index) || !child.graph ||
                    (context.spec.index_output_schema != nullptr && child.key_last_modified_time == MIN_DT))
                    throw std::invalid_argument("component checkpoint: dynamic list map child index is inconsistent");
            }
            if (!image.children.empty() && !prepare_graph)
                throw std::logic_error("component checkpoint: dynamic list map requires child restore");

            storage.entries.bind_graph_layout(context.graph_layout);
            storage.entries.reserve_to(image.children.size());
            for (std::size_t index = 0; index < image.children.size(); ++index)
            {
                const auto &child = image.children[index];
                std::optional<runtime_detail::DeferredCompositionResult> composed;
                if (context.spec.compose)
                {
                    composed = runtime_detail::compose_deferred_child(
                        view, context.spec.compose, "map", &composition_states[index]);
                    validate_tsl_map_child_spec(*view.schema(), context.spec, composed->spec, /*is_deferred=*/true);
                    runtime_detail::apply_deferred_prepared_entries(view, composed->spec);
                }
                auto &entry = storage.entries.construct_at(child.slot, child.slot);
                if (composed.has_value())
                {
                    entry.child_spec = std::move(composed->spec);
                    entry.composition_state = std::move(composed->composition_state);
                    entry.graph = entry.child_spec.graph_builder.make_nested_graph(view.pointer());
                }
                else
                {
                    entry.graph = context.spec.child.graph_builder.make_nested_graph(
                        view.pointer(), storage.entries.graph_memory(child.slot), context.graph_layout);
                }
                if (context.spec.index_output_schema != nullptr)
                    entry.index_source.bind(*context.spec.index_output_schema, entry.index, child.key_last_modified_time);
                const auto &child_spec = entry_child_spec(context.spec, entry);
                const TSOutputView index_source = entry.index_source.bound()
                    ? entry.index_source.view(evaluation_time) : TSOutputView{};
                runtime_detail::bind_mapped_child_output(
                    view, entry.graph.view(), evaluation_time, child_spec.output_binding,
                    context.access, entry.index.view(), index_source,
                    entry_output_binding_mode(context.spec, child_spec), true);
                ++storage.live_count;
            }
            for (const auto &child : image.children)
                prepare_graph(storage.entries.entry_at(child.slot)->graph.view(), *child.graph, evaluation_time);
        }


        void restore_tsl_map_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                        DateTime evaluation_time, const RestoreGraphCheckpoint &restore_graph)
        {
            const auto typed = view.as<TslMapNodeView>();
            const auto &context = *static_cast<const TslMapNodeContext *>(typed.internal_context());
            auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(typed.internal_storage());
            auto root_input = view.input(evaluation_time);
            std::size_t input_extent{};
            for (const auto index : context.spec.multiplexed_inputs)
            {
                const auto source = root_input.indexed_child_at(index).bound_output();
                input_extent = std::max(input_extent, source.bound() ? source.as_list().size() : 0);
            }
            const auto output = view.has_output() ? view.output(evaluation_time) : TSOutputView{};
            if (input_extent != image.children.size() ||
                (output.bound() && output.as_list().size() != input_extent))
                throw std::invalid_argument("component checkpoint: dynamic list map input/output extents disagree");
            static_cast<void>(update_tsl_map_sources(root_input, storage, context.spec));
            for (const auto &child : image.children)
            {
                auto &entry = *storage.entries.entry_at(child.slot);
                const auto &child_spec = entry_child_spec(context.spec, entry);
                const auto index_source = entry.index_source.bound()
                    ? entry.index_source.view(evaluation_time) : TSOutputView{};
                runtime_detail::bind_mapped_child_inputs(
                    view, entry.graph.view(), evaluation_time, child_spec, context.access,
                    entry.index.view(), index_source, std::nullopt, true, false);
                restore_graph(entry.graph.view(), *child.graph, evaluation_time);
            }
        }

        void start_restored_tsl_map(const NodeView &view, DateTime time)
        {
            auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(view.as<TslMapNodeView>().internal_storage());
            for (std::size_t slot = 0; slot < storage.live_count; ++slot) {
                const auto child = storage.entries.entry_at(slot)->graph.view();
                child.start(time);
                child.as_nested().propagate_schedule();
            }
        }

        [[nodiscard]] DateTime live_tsl_map_schedule(const NodeView &view)
        {
            const auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(view.as<TslMapNodeView>().internal_storage());
            DateTime next = MAX_DT;
            for (std::size_t slot = 0; slot < storage.live_count; ++slot)
                next = std::min(next, storage.entries.entry_at(slot)->graph.view().next_scheduled_time());
            return next;
        }

        void visit_tsl_map_checkpoint_endpoints(const NodeView &view, const VisitCheckpointEndpoint &visit)
        {
            const auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(view.as<TslMapNodeView>().internal_storage());
            for (std::size_t slot = 0; slot < storage.live_count; ++slot)
                if (const auto *entry = storage.entries.entry_at(slot); entry->index_source.bound())
                    visit(slot, entry->index_source.view(MIN_DT).handle());
        }

        [[nodiscard]] const NodeCheckpointOps &tsl_map_checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{
                .supported = true,
                .captures_output = true,
                .capture_impl = &capture_tsl_map_checkpoint,
                .prepare_restore_impl = &prepare_tsl_map_checkpoint,
                .restore_impl = &restore_tsl_map_checkpoint,
                .start_restored_impl = &start_restored_tsl_map,
                .live_schedule_impl = &live_tsl_map_schedule,
                .visit_endpoints_impl = &visit_tsl_map_checkpoint_endpoints,
                .signature_impl = &tsl_map_checkpoint_signature,
            };
            return ops;
        }

        void validate_tsl_map_node_spec(const NodeTypeMetaData &meta, const TslMapNodeSpec &spec) {
            spec.partition.validate();
            if (spec.deferred && !spec.compose) {
                throw std::invalid_argument("tsl_map_node deferred child requires a compose callback");
            }
            const bool is_deferred = static_cast<bool>(spec.compose);
            const bool has_output = meta.output_schema != nullptr;
            const bool child_has_output =
                is_deferred ? spec.deferred_output_schema != nullptr : spec.child.output_binding.has_value();
            if (child_has_output != has_output) {
                throw std::invalid_argument("tsl_map_node child output binding must be "
                                            "present exactly when the map has an output");
            }
            if (is_deferred && has_output &&
                !time_series_schema_equivalent(meta.output_schema->element_ts(), spec.deferred_output_schema)) {
                throw std::invalid_argument(
                    "tsl_map_node deferred output schema must match the TSL output element schema");
            }
            if (is_deferred &&
                spec.output_binding_mode == MapOutputBindingMode::OutputElementForwardsToParentSource) {
                throw std::invalid_argument(
                    "tsl_map_node deferred child cannot use parent-source forwarding mode at the node level");
            }
            if (meta.input_schema == nullptr || meta.input_schema->kind != TSTypeKind::TSB) {
                throw std::invalid_argument("tsl_map_node requires a TSB input schema");
            }
            if (has_output && (meta.output_schema->kind != TSTypeKind::TSL || !meta.output_schema->is_unbounded_tsl())) {
                throw std::invalid_argument("tsl_map_node output must be a dynamic TSL");
            }
            if (spec.multiplexed_inputs.empty()) {
                throw std::invalid_argument("tsl_map_node requires at least one multiplexed dynamic TSL");
            }

            const auto              *input_fields = meta.input_schema->fields();
            std::vector<std::size_t> seen_mux_inputs;
            seen_mux_inputs.reserve(spec.multiplexed_inputs.size());
            for (const std::size_t mux_index : spec.multiplexed_inputs) {
                if (mux_index >= meta.input_schema->field_count()) {
                    throw std::invalid_argument("tsl_map_node multiplexed input index is out of range");
                }
                if (std::find(seen_mux_inputs.begin(), seen_mux_inputs.end(), mux_index) != seen_mux_inputs.end()) {
                    throw std::invalid_argument("tsl_map_node multiplexed input indices must be unique");
                }
                seen_mux_inputs.push_back(mux_index);
                const auto *schema = input_fields[mux_index].type;
                if (schema == nullptr || schema->kind != TSTypeKind::TSL || !schema->is_unbounded_tsl()) {
                    throw std::invalid_argument("tsl_map_node multiplexed input index must "
                                                "select a dynamic TSL input field");
                }
            }

            bool index_source_seen   = false;
            bool element_source_seen = false;
            for (const MapArgSource &arg : spec.args) {
                switch (arg.kind) {
                    case MapArgSourceKind::Key: index_source_seen = true; break;
                    case MapArgSourceKind::Element:
                        element_source_seen = true;
                        if (arg.outer_index >= meta.input_schema->field_count() ||
                            std::find(spec.multiplexed_inputs.begin(), spec.multiplexed_inputs.end(), arg.outer_index) ==
                                spec.multiplexed_inputs.end()) {
                            throw std::invalid_argument("tsl_map_node element source must select a "
                                                        "multiplexed dynamic TSL");
                        }
                        break;
                    case MapArgSourceKind::OuterInput:
                        if (arg.outer_index >= meta.input_schema->field_count()) {
                            throw std::invalid_argument("tsl_map_node outer input source index is out of range");
                        }
                        break;
                }
            }
            if (!element_source_seen) { throw std::invalid_argument("tsl_map_node requires an element-sourced child argument"); }

            if (index_source_seen) {
                const auto *index_schema = spec.index_output_schema;
                if (index_schema == nullptr || index_schema->kind != TSTypeKind::TS ||
                    index_schema->value_schema != scalar_descriptor<Int>::value_meta()) {
                    throw std::invalid_argument("tsl_map_node index source must be TS<int64>");
                }
            } else if (spec.index_output_schema != nullptr) {
                throw std::invalid_argument("tsl_map_node index output schema was supplied "
                                            "but no index argument is bound");
            }

            if (is_deferred) {
                if (!spec.deferred_input_schemas.empty()) {
                    if (spec.deferred_input_schemas.size() != spec.args.size()) {
                        throw std::invalid_argument(
                            "tsl_map_node deferred input boundary count must match the map argument count");
                    }
                    for (std::size_t index = 0; index < spec.args.size(); ++index) {
                        const TSValueTypeMetaData *declared = spec.deferred_input_schemas[index];
                        const TSValueTypeMetaData *source = resolve_tsl_map_arg_source_schema(meta, spec, index);
                        if (declared == nullptr || source == nullptr ||
                            !graph_wiring_detail::input_binds_output_schema(declared, source)) {
                            throw std::invalid_argument(
                                "tsl_map_node deferred input " + std::to_string(index) +
                                " cannot bind the supplied source schema");
                        }
                    }
                }
            } else {
                validate_tsl_map_child_spec(meta, spec, spec.child, /*is_deferred=*/false);
            }
        }
    }  // namespace

    const void *TslMapNodeView::node_view_type_id() noexcept {
        static const char token{};
        return &token;
    }

    TslMapNodeView TslMapNodeView::from_node(NodeView view, const void *context) {
        if (context == nullptr) { throw std::logic_error("TslMapNodeView requires a typed view context"); }
        const auto &typed_context = *static_cast<const TslMapNodeContext *>(context);
        void       *storage       = MemoryUtils::advance(view.data(), typed_context.storage_offset);
        return TslMapNodeView{std::move(view), context, storage};
    }

    const NodeView &TslMapNodeView::node() const noexcept { return view_; }

    std::size_t TslMapNodeView::active_count() const noexcept {
        return MemoryUtils::cast<TslMapNodeStorage>(storage_)->active_count();
    }

    std::size_t TslMapNodeView::child_graph_count() const noexcept {
        return MemoryUtils::cast<TslMapNodeStorage>(storage_)->live_count;
    }

    std::size_t TslMapNodeView::child_slot_block_count() const noexcept {
        return MemoryUtils::cast<TslMapNodeStorage>(storage_)->entries.block_count();
    }

    GraphView TslMapNodeView::failed_child_graph() const {
        const auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(storage_);
        if (storage.evaluating_index_plus_one == 0) { return {}; }
        const auto *entry = storage.entries.entry_at(storage.evaluating_index_plus_one - 1);
        return entry != nullptr && entry->graph.has_value()
                   ? runtime_detail::failed_child_of(view_, entry->graph.view())
                   : GraphView{};
    }

    bool TslMapNodeView::child_graphs_use_in_place_storage() const noexcept {
        const auto &storage = *MemoryUtils::cast<TslMapNodeStorage>(storage_);
        for (std::size_t index = 0; index < storage.live_count; ++index) {
            const auto *entry = storage.entries.entry_at(index);
            if (entry != nullptr && entry->graph.has_value() && !entry->graph.uses_external_storage()) { return false; }
        }
        return true;
    }

    TslMapNodeView::TslMapNodeView(NodeView view, const void *context, void *storage) noexcept
        : view_(std::move(view)), context_(context), storage_(storage) {}

    NodeBuilder tsl_map_node(NodeTypeMetaData meta, TslMapNodeSpec spec) {
        validate_tsl_map_node_spec(meta, spec);

        const bool is_deferred = static_cast<bool>(spec.compose);
        meta.requires_phase_runner =
            meta.requires_phase_runner || is_deferred || spec.child.graph_builder.requires_phase_runner();
        meta.node_kind    = NodeKind::Nested;
        meta.valid_inputs = std::vector<std::size_t>{};
        if (meta.output_schema != nullptr &&
            spec.output_binding_mode !=
                MapOutputBindingMode::ChildTerminalWritesElement) {
            meta.output_endpoint_schema = TSEndpointSchema::non_peered_list(
                meta.output_schema,
                forwarding_output_endpoint_schema(
                    meta.output_schema->element_ts()));
        }

        const TSEndpointSchema *output_element_endpoint =
            meta.output_schema != nullptr &&
                    spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement
                ? &meta.output_endpoint_schema.child(0)
                : nullptr;
        auto access = runtime_detail::compile_mapped_child_access_plan(
            spec.args, TSTypeKind::TSL, meta.input_schema, meta.output_schema,
            output_element_endpoint);

        const GraphTypeRef child_graph_type =
            is_deferred ? GraphTypeRef{} : spec.child.graph_builder.nested_type();
        const ValueTypeRef index_type       = ValuePlanFactory::instance().type_for(scalar_descriptor<Int>::value_meta());
        if ((!is_deferred && !child_graph_type) || !index_type) { throw std::logic_error("tsl_map_node could not resolve debugger child types"); }

        NodeTypeDescriptor descriptor;
        descriptor.schema = std::move(meta);
        const std::array fields{NodeStorageField{
            .name = tsl_map_storage_field_name,
            .plan = &MemoryUtils::plan_for<TslMapNodeStorage>(),
        }};
        // The entry store destroys before the owned TSL output because child
        // terminal forwarding links point into output elements.
        descriptor.storage_plan = &node_storage_plan_for(descriptor.schema, {}, fields);

        descriptor.callbacks.stop            = &tsl_map_node_stop;
        descriptor.ops.evaluate_impl         = &tsl_map_evaluate_impl;
        descriptor.ops.pass_abandoned_impl   = &tsl_map_pass_abandoned;
        descriptor.ops.checkpoint_ops        = &tsl_map_checkpoint_ops();
        descriptor.ops.storage_metrics_impl  = &tsl_map_storage_metrics;
        descriptor.ops.extended_view_type_id = TslMapNodeView::node_view_type_id();

        const MemoryUtils::StorageLayout graph_layout =
            is_deferred ? MemoryUtils::StorageLayout{.size = 1, .alignment = 1}
                        : spec.child.graph_builder.nested_storage_layout();
        if (!is_deferred) {
            TslMapNodeStorage debug_exemplar;
            debug_exemplar.entries.bind_graph_layout(graph_layout);
            const std::size_t entries_offset = static_cast<std::size_t>(reinterpret_cast<const std::byte *>(&debug_exemplar.entries) -
                                                                        reinterpret_cast<const std::byte *>(&debug_exemplar));
            TslMapEntry       debug_entry{0};
            const std::size_t graph_pointer_offset = static_cast<std::size_t>(reinterpret_cast<const std::byte *>(&debug_entry.graph) -
                                                                              reinterpret_cast<const std::byte *>(&debug_entry)) +
                                                     GraphValue::debug_pointer_offset();
            descriptor.dynamic_debug               = NodeTypeDescriptor::DynamicDebug{
                .key_type     = index_type.record(),
                .element_type = child_graph_type.record(),
                .layout       = debug_exemplar.entries.debug_layout(
                    descriptor.storage_plan->component(tsl_map_storage_field_name).offset + entries_offset, graph_pointer_offset, true),
            };
        }
        const auto *context = register_tsl_map_node_context(
            std::move(spec), std::move(access),
            descriptor.storage_plan->component(tsl_map_storage_field_name).offset, graph_layout);
        descriptor.ops.extended_view_context = context;
        descriptor.ops.child_graph_inspection = ChildGraphInspectionOps{
            .context = context,
            .visit_impl = &visit_tsl_map_child,
        };

        return NodeBuilder::from_descriptor(std::move(descriptor));
    }
}  // namespace hgraph
