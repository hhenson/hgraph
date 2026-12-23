#include "checkpoint_signature.h"
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/nested_graph_storage.h>
#include <hgraph/runtime/prepared_input_routes.h>
#include <hgraph/runtime/reduce_node.h>
#include <hgraph/runtime/node_checkpoint.h>
#include <hgraph/manifest/canonical.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/wired_fn.h>
#include <hgraph/types/utils/slot_bitmap.h>
#include <hgraph/types/value/impl/graph_local_value.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/util/scope.h>

#include "mapped_key_source.h"
#include "failed_child_graph.h"
#include "reduce_capture_bindings.h"
#include "reduce_output_binding.h"

#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <memory>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph
{
    namespace
    {
        constexpr std::string_view reduce_storage_field_name{"reduce"};

        using runtime_detail::bind_reduce_output;
        using runtime_detail::reduce_output_endpoint_schema;

        struct ReduceNodeStorage;

        struct CombinerEntry
        {
            ReduceNodeStorage *owner{nullptr};
            std::size_t        position{0};
            GraphValue         graph{};
            TSOutputHandle     output{};
        };

        /**
         * Pointer-stable synthetic ``TS<K>`` leaf source for a live ``TSS<K>``
         * element. ``key`` precedes ``source`` so ``source`` invalidates its
         * observers before the key value destroys.
         */
        struct SetLeafSource
        {
            Value                           key{};
            runtime_detail::MappedKeySource source{};
        };

        /** Where an aggregate currently comes from, without materialising it. */
        struct Aggregate
        {
            enum class Kind : std::uint8_t { Empty, Leaf, Node };
            Kind        kind{Kind::Empty};
            std::size_t index{0};
        };

        /**
         * A dense leaf's resolved element as a prepared route (the stage-5
         * route idea applied to reduce leaves): the native value memory and
         * tracking record of a direct native atomic element of the kernel's
         * operand type, resolved when the leaf's source is recorded and
         * refreshed whenever that source changes. ``direct`` says the slot
         * output is that element itself (no forwarding link in between), so
         * its identity cannot move while the key lives and its validity is
         * its tracking record alone.
         */
        struct LeafRoute
        {
            const void           *native_value{nullptr};
            const TSDataTracking *tracking{nullptr};
            bool                  direct{false};

            [[nodiscard]] bool ready() const noexcept { return native_value != nullptr && tracking != nullptr; }
            [[nodiscard]] bool valid() const noexcept
            {
                return tracking != nullptr && tracking->last_modified_time != MIN_DT;
            }
        };

        struct ReduceNodeStorage
        {
            ReduceNodeStorage()                                     = default;
            ReduceNodeStorage(const ReduceNodeStorage &)            = delete;
            ReduceNodeStorage &operator=(const ReduceNodeStorage &) = delete;
            ReduceNodeStorage(ReduceNodeStorage &&)                 = delete;
            ReduceNodeStorage &operator=(ReduceNodeStorage &&)      = delete;

            ~ReduceNodeStorage()
            {
                // A stopped retired parent may still retain a target handle to
                // a surviving current combiner output. Destroy retired
                // subscribers before current producers; each generation is
                // still destroyed root-first internally. Synthetic TSS leaf
                // sources stay alive until every combiner has detached.
                destroy_previous_generation_combiners();
                destroy_combiners();
                retired_set_leaves.clear();
                dense_to_set_leaf.clear();
            }

            void initialise(MemoryUtils::StorageLayout graph_layout, bool lifted_kernel,
                            const ValueOps *operand_ops)
            {
                lifted         = lifted_kernel;
                leaf_value_ops = operand_ops;
                for (auto &bank : combiner_banks) { bank.bind_graph_layout(graph_layout); }
            }

            /** Captured targets can schedule a child without ticking the reduce input. */
            void observe(CombinerEntry &entry, std::size_t position)
            {
                entry.owner = this;
                entry.position = position;
                entry.graph.view().set_child_schedule_observer(
                    [](void *raw, DateTime, bool due_now) {
                        auto &entry = *static_cast<CombinerEntry *>(raw);
                        auto &storage = *entry.owner;
                        // Retired storage can survive a shape change through this cycle.
                        if (entry.position >= storage.combiners.size() ||
                            storage.combiners[entry.position] != &entry)
                        {
                            return;
                        }
                        if (due_now)
                        {
                            storage.scheduled_combiners.push_back(entry.position);
                            std::push_heap(storage.scheduled_combiners.begin(), storage.scheduled_combiners.end());
                        }
                        else
                        {
                            storage.has_future_combiner_schedule = true;
                        }
                    },
                    &entry);
            }

            // Root-first (ascending heap index) teardown: a parent combiner's
            // inputs link into its children's outputs — the subscriber must
            // unbind before its target dies. (A plain vector destructor would
            // destroy back-to-front: children first. See *Nested Graphs*.)
            void destroy_combiners() noexcept
            {
                auto &bank = combiner_banks[current_bank];
                for (std::size_t position = 0; position < combiners.size(); ++position)
                {
                    if (combiners[position] == nullptr) { continue; }
                    bank.destroy_at(position);
                    combiners[position] = nullptr;
                }
            }

            void destroy_previous_generation_combiners() noexcept
            {
                for (const auto &combiner : previous_generation)
                {
                    combiner_banks[combiner.bank].destroy_at(combiner.position);
                }
                previous_generation.clear();
            }

            void destroy_previous_generation() noexcept
            {
                destroy_previous_generation_combiners();
                retired_set_leaves.clear();
                previous_generation_time = MIN_DT;
            }

            void destroy_previous_generation_before(DateTime evaluation_time) noexcept
            {
                if ((!previous_generation.empty() || !retired_set_leaves.empty()) &&
                    previous_generation_time < evaluation_time)
                {
                    destroy_previous_generation();
                }
            }

            /** dense leaf -> key (the key↔leaf mappings; leaves are dense ``0..n-1``). */
            std::vector<Value> dense_to_key{};
            /** dense leaf -> source collection slot, avoiding repeated key lookup while binding the tree. */
            std::vector<std::size_t> dense_to_source_slot{};
            /** source collection slot -> dense leaf (npos = none): the inverse of
                ``dense_to_source_slot``, so a modified source slot names its leaf
                without hashing its key. A TSD slot is stable while its key lives
                and a TSL index is its own slot, so the map is exact; the key
                equality guard on use covers a slot reused between visits. */
            std::vector<std::size_t> source_slot_to_leaf{};
            /** Set when the reconcile pass already filled ``modified_leaves``
                for this tick, so the position pass does not walk the modified
                slots a second time. */
            bool modified_leaves_from_reconcile{false};
            /** TSL dense leaf -> effective child source, detecting same-slot re-points. */
            std::vector<TSOutputHandle> dense_to_source_handle{};
            /** TSS dense leaf -> pointer-stable synthetic ``TS<K>`` output (empty for TSD/TSL).
                Declared before ``combiner_banks`` so leaf sources outlive combiners on teardown. */
            std::vector<std::unique_ptr<SetLeafSource>> dense_to_set_leaf{};
            /** Removed TSS leaf sources kept alive through the retirement cycle alongside
                ``previous_generation`` so retired combiners and dynamic links stay valid. */
            std::vector<std::unique_ptr<SetLeafSource>> retired_set_leaves{};
            /** dense leaf -> prepared operand route (parallel to ``dense_to_key``
                for a lifted reduce; empty for a graph-combiner reduce, which
                never reads one). */
            std::vector<LeafRoute> leaf_routes{};
            /** The kernel operand's value ops a leaf route must match: set for a
                lifted reduce, null for a graph-combiner reduce. */
            const ValueOps *leaf_value_ops{nullptr};
            [[nodiscard]] bool keeps_leaf_routes() const noexcept { return leaf_value_ops != nullptr; }
            ankerl::unordered_dense::map<Value, std::size_t, ValueHash, ValueEqual> key_to_leaf{};

            /** Power-of-two tree width (monotonic; 0 until the first key). */
            std::size_t leaf_capacity{0};
            /** Heap-indexed internal combine points (size ``leaf_capacity - 1``); null = no live combiner. */
            std::vector<CombinerEntry *> combiners{};

            struct RetiredCombiner
            {
                std::size_t bank{0};
                std::size_t position{0};
            };

            // Capacity growth reshapes the entire tree. Build into the other
            // bank while retaining the stopped old bank through this cycle.
            std::array<InPlaceGraphSlotStore<CombinerEntry>, 2> combiner_banks{};
            std::size_t                                         current_bank{0};
            std::vector<RetiredCombiner>                        previous_generation{};
            DateTime                                            previous_generation_time{MIN_DT};

            bool primed{false};
            bool published{false};
            bool source_handles_initialised{false};
            TSOutputHandle collection_source{};
            TSOutputHandle zero_source{};
            std::vector<TSOutputHandle> capture_sources{};

            // Once a keyed root changes identity, publish through one stable
            // output for the rest of this node's lifetime. Downstream REF
            // values may retain child endpoint identities beyond the cycle in
            // which the re-point was sampled, so rotating temporary snapshots
            // would leave those references pointing at recycled slot storage.
            std::optional<TSOutput> publication_snapshot{};
            TSOutputHandle pending_publication_source{};
            TSOutputHandle pending_publication_producer{};
            bool publication_snapshot_active{false};
            bool publication_full_reconcile{false};
            bool publication_sample_all{false};

            // Ordinary collection ticks populate only the affected leaf-to-root
            // paths. Full scans remain the conservative path for structural
            // changes, repoints, and independently scheduled child graphs.
            std::vector<std::size_t> evaluation_positions{};
            SlotBitmap              evaluation_candidates{};
            std::vector<std::size_t> modified_leaves{};
            std::vector<std::size_t> structural_leaves{};
            std::vector<std::size_t> structural_positions{};
            /** Max-heap of due child positions for a reduction with captures. */
            std::vector<std::size_t> scheduled_combiners{};
            // A paused capture combiner saves its position; other graph
            // combiners save a cursor into evaluation_positions.
            std::size_t              resume_candidate_plus_one{0};
            // The combiner being evaluated. Still set after an exception, it
            // names the combiner that raised so a capture can report that
            // child's failing node rather than the reduce (hgraph#2259).
            std::size_t              evaluating_combiner_plus_one{0};
            bool                     has_future_combiner_schedule{false};
            // Set while a combiner pass runs. Still set when the next pass
            // prepares, it means an exception interrupted the last one, which
            // had cleared has_future_combiner_schedule and may not have
            // reached combiners with later deadlines (hgraph#2252).
            bool                     combiner_pass_unfinished{false};
            // A captured failure abandoned the last pass: this cycle's delta
            // does not say how the collection differs from the leaves.
            bool                     pass_abandoned{false};

            // RFC 0047: a lifted reduce keeps plain partial-sum cells in place
            // of combiner graphs. ``combiners`` still carries the tree width
            // (every entry null); the inventory is ``lifted_live`` and
            // ``lifted_valid`` says which cells hold a computed partial. The
            // banks stay empty. The root publishes through the always-active
            // ``publication_snapshot``: ``lifted_publication`` is its native
            // slot and tracking (the ``Out<TS<T>>::set`` commit route) and
            // the root record tells a re-point from an unchanged root.
            bool                      lifted{false};
            std::vector<Value>        lifted_cells{};
            std::vector<std::uint8_t> lifted_live{};
            std::vector<std::uint8_t> lifted_valid{};
            PreparedOutputRoute       lifted_publication{};
            bool                      lifted_root_dirty{false};
            bool                      lifted_root_recorded{false};
            Aggregate::Kind           lifted_root_kind{Aggregate::Kind::Empty};
            std::size_t               lifted_root_index{0};
        };

        struct ReduceNodeContext;

        struct ReduceCollectionOps
        {
            bool (*available)(const TSInputView &input);
            bool (*reconcile)(const ReduceNodeContext &context, ReduceNodeStorage &storage,
                              TSInputView &input, bool full);
            bool (*structure_modified)(const TSInputView &input, DateTime evaluation_time);
            void (*append_modified_leaves)(const ReduceNodeStorage &storage,
                                           TSInputView &input,
                                           std::vector<std::size_t> &leaves);
            TSOutputView (*leaf_output)(const ReduceNodeStorage &storage,
                                        TSInputView &input, TSOutputView source,
                                        std::size_t leaf, const Value &key,
                                        std::size_t source_slot);
            std::size_t (*valid_leaf_count)(TSInputView &input, TSOutputView source);
        };

        struct ReducePublicationOps
        {
            void (*begin)(TSOutputView output, const TSOutputView &source,
                          ReduceNodeStorage &storage, DateTime evaluation_time,
                          bool sample_all);
        };

        [[nodiscard]] bool reconcile_dict_collection(const ReduceNodeContext &context, ReduceNodeStorage &storage,
                                                     TSInputView &input, bool full);
        [[nodiscard]] bool reconcile_list_collection(const ReduceNodeContext &context, ReduceNodeStorage &storage,
                                                     TSInputView &input, bool full);
        [[nodiscard]] bool reconcile_set_collection(const ReduceNodeContext &context, ReduceNodeStorage &storage,
                                                    TSInputView &input, bool full);
        void append_modified_dict_leaves(const ReduceNodeStorage &storage, TSInputView &input,
                                         std::vector<std::size_t> &leaves);
        void append_modified_list_leaves(const ReduceNodeStorage &storage, TSInputView &input,
                                         std::vector<std::size_t> &leaves);
        void append_modified_set_leaves(const ReduceNodeStorage &storage, TSInputView &input,
                                        std::vector<std::size_t> &leaves);
        [[nodiscard]] TSOutputView dict_leaf_output(const ReduceNodeStorage &storage,
                                                    TSInputView &input, TSOutputView source,
                                                    std::size_t leaf, const Value &key,
                                                    std::size_t source_slot);
        [[nodiscard]] TSOutputView list_leaf_output(const ReduceNodeStorage &storage,
                                                    TSInputView &input, TSOutputView source,
                                                    std::size_t leaf, const Value &key,
                                                    std::size_t source_slot);
        [[nodiscard]] TSOutputView set_leaf_output(const ReduceNodeStorage &storage,
                                                   TSInputView &input, TSOutputView source,
                                                   std::size_t leaf, const Value &key,
                                                   std::size_t source_slot);

        struct ReduceNodeContext
        {
            ReduceNodeSpec spec{};
            std::size_t    storage_offset{0};
            MemoryUtils::StorageLayout graph_layout{};
            const ReduceCollectionOps *collection_ops{nullptr};
            const ReducePublicationOps *publication_ops{nullptr};
            /** The lifted kernel's result value type: what each partial-sum cell holds (RFC 0047). */
            ValueTypeRef cell_binding{};
            /** For a ``TSS<K>`` collection, the synthetic leaf schema ``TS<K>``; null otherwise. */
            const TSValueTypeMetaData *set_element_schema{nullptr};
        };

        using ReduceNodeContextPtr = std::shared_ptr<const ReduceNodeContext>;

        [[nodiscard]] ReduceNodeContextPtr make_reduce_node_context(
            ReduceNodeSpec spec, std::size_t storage_offset, MemoryUtils::StorageLayout graph_layout,
            const ReduceCollectionOps &collection_ops, const ReducePublicationOps &publication_ops,
            ValueTypeRef cell_binding, const TSValueTypeMetaData *set_element_schema)
        {
            return std::make_shared<ReduceNodeContext>(ReduceNodeContext{
                .spec               = std::move(spec),
                .storage_offset     = storage_offset,
                .graph_layout       = graph_layout,
                .collection_ops     = &collection_ops,
                .publication_ops    = &publication_ops,
                .cell_binding       = cell_binding,
                .set_element_schema = set_element_schema,
            });
        }

        [[nodiscard]] const ValueTypeMetaData *reduce_node_context_schema()
        {
            return TypeRegistry::instance().register_scalar<ReduceNodeContextPtr>(
                "hgraph.runtime.reduce_node_context");
        }

        [[nodiscard]] const ReduceNodeContext &reduce_node_context(const NodeView &view)
        {
            const ValueView scalar_context = view.scalars();
            const auto &context = scalar_context.checked_as<ReduceNodeContextPtr>();
            if (!context) { throw std::logic_error("reduce node has no runtime context"); }
            return *context;
        }

        [[nodiscard]] NodeStorageMetrics reduce_storage_metrics(
            const void *raw_context, const void *memory) noexcept
        {
            const auto &plan = *static_cast<const MemoryUtils::StoragePlan *>(raw_context);
            const auto &storage = *MemoryUtils::cast<const ReduceNodeStorage>(
                MemoryUtils::advance(memory, plan.component(reduce_storage_field_name).offset));
            NodeStorageMetrics result{};
            for (const auto &bank : storage.combiner_banks)
            {
                result.nested_graph_count += bank.entry_count();
                result.nested_graph_capacity += bank.slot_capacity();
                result.nested_graph_blocks += bank.block_count();
                result.dynamic_live_bytes += bank.live_bytes();
                result.dynamic_reserved_bytes += bank.reserved_bytes();
            }
            // A lifted reduce's partial-sum cells and inventory bytes (RFC 0047).
            result.dynamic_live_bytes += storage.lifted_cells.size() * sizeof(Value) +
                                         storage.lifted_live.size() + storage.lifted_valid.size() +
                                         storage.dense_to_set_leaf.size() * sizeof(SetLeafSource) +
                                         storage.retired_set_leaves.size() * sizeof(SetLeafSource);
            result.dynamic_reserved_bytes +=
                storage.lifted_cells.capacity() * sizeof(Value) +
                storage.lifted_live.capacity() + storage.lifted_valid.capacity() +
                storage.dense_to_set_leaf.capacity() * sizeof(std::unique_ptr<SetLeafSource>) +
                storage.dense_to_set_leaf.size() * sizeof(SetLeafSource) +
                storage.retired_set_leaves.capacity() * sizeof(std::unique_ptr<SetLeafSource>) +
                storage.retired_set_leaves.size() * sizeof(SetLeafSource);
            return result;
        }

        void visit_reduce_child(const void *,
                                const NodeBuilder &owner,
                                void *visitor_context,
                                ChildGraphVisitor visitor)
        {
            const ValueView scalar_context = owner.scalars().view();
            const auto &context_ptr = scalar_context.checked_as<ReduceNodeContextPtr>();
            if (!context_ptr) { throw std::logic_error("reduce node builder has no compiled child context"); }
            const auto &context = *context_ptr;
            visitor(visitor_context, ChildGraphInspectionView{
                                         .graph = &context.spec.child.graph_builder,
                                         .output_binding = context.spec.child.output_binding
                                                               ? &*context.spec.child.output_binding
                                                               : nullptr,
                                     });
        }

        // Tree layout: internal nodes are heap positions 0..capacity-2 (root =
        // 0, children of i at 2i+1 / 2i+2); leaves are logical positions
        // internal_count + dense_leaf.
        [[nodiscard]] std::size_t internal_count(const ReduceNodeStorage &storage) noexcept
        {
            return storage.leaf_capacity > 1 ? storage.leaf_capacity - 1 : 0;
        }

        [[nodiscard]] Aggregate resolve_aggregate(const ReduceNodeStorage &storage, std::size_t position)
        {
            const std::size_t internals = internal_count(storage);
            if (position >= internals)
            {
                const std::size_t leaf = position - internals;
                if (leaf < storage.dense_to_key.size()) { return {Aggregate::Kind::Leaf, leaf}; }
                return {Aggregate::Kind::Empty, 0};
            }

            // Live leaves occupy a dense prefix. Derive this heap position's
            // leaf interval directly instead of recursively walking its entire
            // subtree on every structural reconciliation.
            const std::size_t level_start = std::bit_floor(position + 1);
            const std::size_t depth = std::bit_width(level_start) - 1;
            std::size_t span = storage.leaf_capacity >> depth;
            const std::size_t first_leaf = (position + 1 - level_start) * span;
            const std::size_t live = storage.dense_to_key.size();
            if (first_leaf >= live) { return {Aggregate::Kind::Empty, 0}; }
            const std::size_t live_in_subtree = std::min(span, live - first_leaf);
            if (live_in_subtree == 1)
            {
                return {Aggregate::Kind::Leaf, first_leaf};
            }

            // A partially populated subtree may carry its aggregate through a
            // left descendant (for example, two live leaves in a capacity-four
            // root resolve to the left child combiner). Descend only that one
            // frontier; full subtrees resolve immediately.
            std::size_t aggregate_position = position;
            while (live_in_subtree <= span / 2)
            {
                aggregate_position = 2 * aggregate_position + 1;
                span /= 2;
            }
            return {Aggregate::Kind::Node, aggregate_position};
        }

        [[nodiscard]] bool uses_singleton_combiner(const ReduceNodeSpec &spec) noexcept
        {
            return spec.has_zero && spec.combine_singleton_with_zero;
        }

        [[nodiscard]] Aggregate root_aggregate(const ReduceNodeContext &context,
                                               const ReduceNodeStorage &storage)
        {
            const std::size_t live = storage.dense_to_key.size();
            if (live == 0) { return {Aggregate::Kind::Empty, 0}; }
            if (uses_singleton_combiner(context.spec) && live == 1 && !storage.combiners.empty())
            {
                return {Aggregate::Kind::Node, 0};
            }
            return resolve_aggregate(storage, 0);
        }

        void stop_combiner(CombinerEntry *entry)
        {
            if (entry == nullptr || !entry->graph.has_value()) { return; }
            entry->graph.view().stop();
        }

        void stop_combiner_noexcept(CombinerEntry *entry) noexcept
        {
            static_cast<void>(fallback_on_exception(false, [&] {
                stop_combiner(entry);
                return true;
            }));
        }

        void reset_combiner_noexcept(InPlaceGraphSlotStore<CombinerEntry> &bank,
                                     std::size_t position) noexcept
        {
            CombinerEntry *entry = bank.entry_at(position);
            stop_combiner_noexcept(entry);
            bank.destroy_at(position);
        }

        [[nodiscard]] TSOutputView capture_output(const NodeView &view, const ReduceNodeSpec &spec,
                                                  std::size_t argument, DateTime evaluation_time)
        {
            const std::size_t first_capture = spec.has_zero ? 2 : 1;
            return view.input(evaluation_time).indexed_child_at(first_capture + argument - 2).bound_output();
        }

        /** Resolve an aggregate to the output it aliases. ``source_mode``
            picks the identity an empty aggregate names: the zero endpoint
            (``PreserveEndpoint``, what a consumer binds so it follows a
            designation move through the link chain, T3) or the producer the
            zero currently shows (``ResolveCurrentTarget``, what the lifted
            publication compares so a re-point is seen and the snapshot
            reconciled, R4-F2). A from-REF zero keeps its root handle while
            its designation moves, so the endpoint is deliberately stable:
            the lifted identity must resolve, or a quiet move hides the root
            change (hgraph#1985 review). */
        [[nodiscard]] TSOutputView aggregate_output(const NodeView &view, const ReduceNodeContext &context,
                                                    const ReduceNodeStorage &storage, const Aggregate &aggregate,
                                                    DateTime evaluation_time, ForwardingSourceMode source_mode)
        {
            switch (aggregate.kind)
            {
                case Aggregate::Kind::Leaf:
                {
                    auto collection_input = view.input(evaluation_time).indexed_child_at(0);
                    TSOutputView collection = storage.collection_source.bound()
                                                  ? storage.collection_source.view(evaluation_time)
                                                  : TSOutputView{};
                    const Value &key = storage.dense_to_key[aggregate.index];
                    return context.collection_ops->leaf_output(
                        storage, collection_input, std::move(collection), aggregate.index, key,
                        storage.dense_to_source_slot[aggregate.index]);
                }
                case Aggregate::Kind::Node:
                {
                    const auto &output_binding = context.spec.child.output_binding;
                    if (output_binding->kind == NestedGraphOutputBinding::Kind::ParentInput)
                    {
                        const std::size_t argument = output_binding->parent_source_path[0];
                        auto output = argument < 2
                            ? aggregate_output(view, context, storage,
                                  resolve_aggregate(storage, 2 * aggregate.index + 1 + argument), evaluation_time,
                                  ForwardingSourceMode::PreserveEndpoint)
                            : capture_output(view, context.spec, argument, evaluation_time);
                        if (output.bound() && output_binding->parent_source_path.size() > 1)
                        {
                            output = walk_ts_path(
                                std::move(output),
                                std::span<const std::size_t>{output_binding->parent_source_path}.subspan(1));
                        }
                        return output;
                    }
                    const auto *entry = storage.combiners[aggregate.index];
                    if (entry == nullptr || !entry->graph.has_value()) { return TSOutputView{}; }
                    if (entry->output.bound()) { return entry->output.view(evaluation_time); }
                    return walk_ts_path(
                        entry->graph.view().node_at(output_binding->source.node).output(evaluation_time),
                        output_binding->source.path);
                }
                case Aggregate::Kind::Empty:
                {
                    if (!context.spec.has_zero) { return TSOutputView{}; }
                    if (source_mode == ForwardingSourceMode::PreserveEndpoint)
                    {
                        // The zero endpoint itself, not the producer it
                        // currently shows: a from-REF zero keeps its root
                        // handle while its designation moves, so a consumer
                        // bound through it follows a move between outputs
                        // that have not published (T3, hgraph#1974).
                        return view.input(evaluation_time).indexed_child_at(1).bound_output();
                    }
                    return storage.zero_source.bound()
                               ? storage.zero_source.view(evaluation_time)
                               : TSOutputView{};
                }
            }
            return TSOutputView{};
        }

        void bind_combiner_inputs(const NodeView &view, const ReduceNodeContext &context,
                                  const ReduceNodeStorage &storage, CombinerEntry &entry, const Aggregate &left,
                                  const Aggregate &right, DateTime evaluation_time, bool sampled)
        {
            auto child = entry.graph.view();
            for (const NestedGraphInputBinding &binding : context.spec.child.input_bindings)
            {
                const std::size_t argument = binding.source_path[0];
                auto source = argument < 2
                    ? aggregate_output(view, context, storage, argument == 0 ? left : right, evaluation_time,
                                       ForwardingSourceMode::PreserveEndpoint)
                    : capture_output(view, context.spec, argument, evaluation_time);
                if (!binding.source_path.empty() && binding.source_path.size() > 1 && source.bound())
                {
                    source = walk_ts_path(
                        std::move(source),
                        std::span<const std::size_t>{binding.source_path}.subspan(1));
                }
                auto target = walk_ts_path(child.node_at(binding.target.node).input(evaluation_time),
                                           binding.target.path);
                source = detail::declared_source_view(target, std::move(source), binding.source_view_schema);
                const bool same_source = argument < 2
                    ? target.bound() && source.bound() &&
                          target.bound_output().handle().same_as(source.handle())
                    : source.bound() && target.bound_to_source(source);
                if (same_source || (!target.bound() && !source.bound())) { continue; }

                if (sampled)
                {
                    bind_sampled_input_to_source(std::move(target), source, evaluation_time);
                }
                else { bind_input_to_source(std::move(target), source); }
            }
        }

        /** Whether an internal position holds a live combiner: a cell for a
            lifted reduce (RFC 0047), a combiner graph otherwise. */
        [[nodiscard]] bool combiner_live(const ReduceNodeStorage &storage, std::size_t position) noexcept
        {
            return storage.lifted ? storage.lifted_live[position] != 0 : storage.combiners[position] != nullptr;
        }

        /** The operand sources one lifted evaluation pass resolves once: the
            collection input projection and the collection output. */
        struct LiftedOperands
        {
            TSInputView  collection_input;
            TSOutputView collection;
        };

        [[nodiscard]] LiftedOperands lifted_operands(const NodeView &view, const ReduceNodeStorage &storage,
                                                     DateTime evaluation_time)
        {
            return LiftedOperands{
                .collection_input = view.input(evaluation_time).indexed_child_at(0),
                .collection       = storage.collection_source.bound()
                                        ? storage.collection_source.view(evaluation_time)
                                        : TSOutputView{},
            };
        }

        /** Resolve an aggregate to its current value for a lifted combiner:
            a cell's partial once computed, a live leaf's element, or the zero. */
        [[nodiscard]] ValueView lifted_aggregate_value(const ReduceNodeContext &context,
                                                       const ReduceNodeStorage &storage,
                                                       LiftedOperands &operands, const Aggregate &aggregate,
                                                       DateTime evaluation_time)
        {
            switch (aggregate.kind)
            {
                case Aggregate::Kind::Node:
                    return storage.lifted_valid[aggregate.index] != 0
                               ? storage.lifted_cells[aggregate.index].view()
                               : ValueView{};
                case Aggregate::Kind::Leaf:
                {
                    // The prepared route: the element's native memory and
                    // tracking record, resolved when the leaf's source was
                    // recorded, so the read is a validity test and a load.
                    if (const LeafRoute &route = storage.leaf_routes[aggregate.index]; route.ready())
                    {
                        return route.valid() ? ValueView{context.cell_binding, route.native_value} : ValueView{};
                    }
                    TSOutputView leaf = context.collection_ops->leaf_output(
                        storage, operands.collection_input, operands.collection.borrowed_ref(), aggregate.index,
                        storage.dense_to_key[aggregate.index], storage.dense_to_source_slot[aggregate.index]);
                    return leaf.valid() ? leaf.value() : ValueView{};
                }
                case Aggregate::Kind::Empty:
                {
                    if (!storage.zero_source.bound()) { return ValueView{}; }
                    TSOutputView zero = storage.zero_source.view(evaluation_time);
                    return zero.valid() ? zero.value() : ValueView{};
                }
            }
            return ValueView{};
        }

        /**
         * Evaluate one lifted combiner into its cell (RFC 0047): read both
         * operands as values and assign the kernel's result — no mutation
         * scope, no tracking, no observers below the root. Live collection
         * entries acquire a value when created, but an unset operand (a
         * future collection kind could expose one) leaves the cell as it
         * was, exactly as an unpublished combiner output would.
         */
        void evaluate_lifted_cell(const ReduceNodeContext &context, ReduceNodeStorage &storage,
                                  LiftedOperands &operands, std::size_t position, DateTime evaluation_time)
        {
            std::array<ValueView, 2> args{
                lifted_aggregate_value(context, storage, operands, resolve_aggregate(storage, 2 * position + 1),
                                       evaluation_time),
                lifted_aggregate_value(context, storage, operands, resolve_aggregate(storage, 2 * position + 2),
                                       evaluation_time)};
            if (!args[0].valid() || !args[1].valid()) { return; }
            // The trusted re-tag is proved once per node type: reduce_node()
            // checked that a cell of this binding can begin a mutation.
            ValueView cell = storage.lifted_cells[position].view().begin_mutation_trusted();
            context.spec.lifted_kernel->eval_assign(cell, std::span<const ValueView>{args.data(), args.size()});
            storage.lifted_valid[position] = 1;
            if (storage.lifted_root_kind == Aggregate::Kind::Node && position == storage.lifted_root_index)
            {
                storage.lifted_root_dirty = true;
            }
        }

        /** The snapshot's native slot and tracking, resolved once when it is
            constructed (the field-held output never moves). A non-native
            representation keeps the output pointer and stores erased. */
        void acquire_lifted_publication_route(ReduceNodeStorage &storage)
        {
            auto &route = storage.lifted_publication;
            route       = {};
            TSOutput &snapshot = *storage.publication_snapshot;
            const TSDataView data = snapshot.data_view();
            if (!data.valid()) { return; }
            route.output = &snapshot;
            const auto &table = data.ops();
            if (table.direct_native_value && table.value_view_impl == nullptr)
            {
                const auto *layout  = table.layout_impl(table.context);
                route.value_ops     = layout->value_binding.ops();
                route.value_binding = layout->value_binding;
                route.native_value  = table.mutable_value_memory_impl(table.context, data.mutable_data());
                route.tracking      = table.mutable_tracking_impl(table.context, data.mutable_data());
            }
        }

        /** Publish a root value into the snapshot: the typed store and
            ``record_modified`` commit when the representations agree, the
            erased copy otherwise. Either way the snapshot ticks. */
        void store_lifted_root(ReduceNodeStorage &storage, const ValueView &value, DateTime evaluation_time)
        {
            const auto &route = storage.lifted_publication;
            if (route.native() && value.binding() == route.value_binding)
            {
                route.value_binding.copy_assign_at(route.native_value, value.data());
                route.commit(evaluation_time);
                return;
            }
            auto mutation = storage.publication_snapshot->view(evaluation_time).begin_mutation(evaluation_time);
            static_cast<void>(mutation.copy_value_from(value));
        }

        void invalidate_lifted_root(ReduceNodeStorage &storage, DateTime evaluation_time)
        {
            auto mutation = storage.publication_snapshot->view(evaluation_time).begin_mutation(evaluation_time);
            static_cast<void>(mutation.invalidate());
        }

        /**
         * Root publication of a lifted reduce (RFC 0047): one identity for
         * every shape. The first publication constructs the snapshot and
         * points the node's forwarding output at it for the rest of the
         * node's lifetime; the empty, singleton and tree roots are all
         * copied into it, never aliased, so a downstream ``REF`` keeps its
         * target as the key count moves through zero and one. A root whose
         * identity changed (another leaf, a re-pointed zero, a tree in place
         * of a leaf) publishes its current value at the end of this cycle
         * even if nothing ticked — the sampled re-point contract.
         */
        void begin_lifted_reduce_publication(const NodeView &view, const ReduceNodeContext &context,
                                             ReduceNodeStorage &storage, const Aggregate &root,
                                             DateTime evaluation_time, bool capacity_changed)
        {
            if (!storage.publication_snapshot_active)
            {
                auto output = view.output(evaluation_time);
                storage.publication_snapshot.emplace(output.schema());
                acquire_lifted_publication_route(storage);
                // The snapshot is still invalid: binding it timelessly is not
                // a transition and publishes nothing.
                output.handle().view(MIN_DT).bind_forwarding_target(storage.publication_snapshot->view(MIN_DT));
                storage.publication_snapshot_active = true;
            }
            TSOutputHandle source{};
            if (root.kind != Aggregate::Kind::Node)
            {
                // The identity the snapshot reconciles against: the producer
                // the root currently shows, resolved through the whole
                // chain. The zero endpoint is stable across designation
                // moves (and the effective one-hop handle only follows the
                // first hop), so a quiet multi-hop move must resolve here to
                // be seen (T3, R4-F2, hgraph#1985 review).
                TSOutputView resolved = aggregate_output(view, context, storage, root, evaluation_time,
                                                         ForwardingSourceMode::ResolveCurrentTarget);
                if (resolved.bound())
                {
                    resolved = resolve_forwarding_source(resolved.borrowed_ref());
                    if (resolved.bound()) { source = resolved.handle(); }
                }
            }
            const bool same_root = storage.lifted_root_recorded && storage.lifted_root_kind == root.kind &&
                                   (root.kind == Aggregate::Kind::Node
                                        ? storage.lifted_root_index == root.index
                                        : source.same_as(storage.pending_publication_source));
            storage.publication_full_reconcile =
                storage.publication_full_reconcile || !same_root || capacity_changed;
            storage.lifted_root_kind           = root.kind;
            storage.lifted_root_index          = root.index;
            storage.lifted_root_recorded       = true;
            storage.pending_publication_source = source;
        }

        /** After the descending pass: the root cell on its write (or on an
            identity change), a leaf or zero root on its tick (or on an
            identity change), an unbound empty root as an invalidation. */
        void finish_lifted_reduce_publication(ReduceNodeStorage &storage, DateTime evaluation_time)
        {
            const bool full  = std::exchange(storage.publication_full_reconcile, false);
            const bool dirty = std::exchange(storage.lifted_root_dirty, false);
            storage.publication_sample_all = false;
            if (!storage.publication_snapshot_active) { return; }

            if (storage.lifted_root_kind == Aggregate::Kind::Node)
            {
                const std::size_t index = storage.lifted_root_index;
                const bool valid = index < storage.lifted_valid.size() && storage.lifted_valid[index] != 0;
                if (valid && (full || dirty))
                {
                    store_lifted_root(storage, storage.lifted_cells[index].view(), evaluation_time);
                }
                else if (!valid && full) { invalidate_lifted_root(storage, evaluation_time); }
                return;
            }
            if (storage.pending_publication_source.bound())
            {
                TSOutputView source = storage.pending_publication_source.view(evaluation_time);
                if (source.valid())
                {
                    if (full || source.modified()) { store_lifted_root(storage, source.value(), evaluation_time); }
                    return;
                }
            }
            if (full) { invalidate_lifted_root(storage, evaluation_time); }
        }

        inline constexpr std::size_t no_leaf = static_cast<std::size_t>(-1);

        void map_source_slot(ReduceNodeStorage &storage, std::size_t slot, std::size_t leaf)
        {
            if (slot >= storage.source_slot_to_leaf.size())
            {
                storage.source_slot_to_leaf.resize(std::max(slot + 1, storage.source_slot_to_leaf.size() * 2), no_leaf);
            }
            storage.source_slot_to_leaf[slot] = leaf;
        }

        [[nodiscard]] std::size_t leaf_for_source_slot(const ReduceNodeStorage &storage, std::size_t slot) noexcept
        {
            return slot < storage.source_slot_to_leaf.size() ? storage.source_slot_to_leaf[slot] : no_leaf;
        }

        /** The leaf a modified dict slot names: the slot map first, verified by
            key equality (a slot reused for another key between visits must
            not alias the old leaf), then the key index as the fallback. */
        [[nodiscard]] std::size_t leaf_for_dict_slot(const ReduceNodeStorage &storage, std::size_t slot,
                                                     const ValueView &key)
        {
            const std::size_t leaf = leaf_for_source_slot(storage, slot);
            if (leaf != no_leaf && leaf < storage.dense_to_key.size() &&
                storage.dense_to_source_slot[leaf] == slot && storage.dense_to_key[leaf].view() == key)
            {
                return leaf;
            }
            const auto found = storage.key_to_leaf.find(key);
            return found == storage.key_to_leaf.end() ? no_leaf : found->second;
        }

        /**
         * Record a leaf's resolved source: the handle the re-point check
         * compares, and — for a lifted reduce only — the route it reads the
         * operand through. ``direct`` is whether the slot output is the
         * resolved source itself. Callers size ``dense_to_source_handle``
         * (and, for a lifted reduce, ``leaf_routes``) first.
         */
        void record_leaf_source(ReduceNodeStorage &storage, std::size_t leaf, const TSOutputView &source,
                                bool direct)
        {
            storage.dense_to_source_handle[leaf] = source.handle();
            if (!storage.keeps_leaf_routes()) { return; }
            LeafRoute &route = storage.leaf_routes[leaf];
            route            = {};
            if (!source.bound()) { return; }
            const TSDataView &data   = source.data_view();
            const void       *native = data.try_native_value_memory(storage.leaf_value_ops);
            if (native == nullptr) { return; }
            route.native_value = native;
            route.tracking     = &data.tracking();
            route.direct       = direct;
        }

        void append_leaf_source(ReduceNodeStorage &storage, const TSOutputView &source, bool direct)
        {
            storage.dense_to_source_handle.emplace_back();
            if (storage.keeps_leaf_routes()) { storage.leaf_routes.emplace_back(); }
            record_leaf_source(storage, storage.dense_to_source_handle.size() - 1, source, direct);
        }

        void remove_leaf_at(ReduceNodeStorage &storage, std::size_t leaf)
        {
            const std::size_t last = storage.dense_to_key.size() - 1;
            storage.key_to_leaf.erase(storage.dense_to_key[leaf]);
            if (const std::size_t removed_slot = storage.dense_to_source_slot[leaf];
                removed_slot < storage.source_slot_to_leaf.size())
            {
                storage.source_slot_to_leaf[removed_slot] = no_leaf;
            }
            if (!storage.dense_to_set_leaf.empty())
            {
                if (storage.dense_to_set_leaf[leaf])
                {
                    storage.retired_set_leaves.push_back(std::move(storage.dense_to_set_leaf[leaf]));
                }
                if (leaf != last)
                {
                    storage.dense_to_set_leaf[leaf] = std::move(storage.dense_to_set_leaf[last]);
                }
                storage.dense_to_set_leaf.pop_back();
            }
            if (leaf != last)
            {
                storage.dense_to_key[leaf]                      = std::move(storage.dense_to_key[last]);
                storage.dense_to_source_slot[leaf]              = storage.dense_to_source_slot[last];
                storage.dense_to_source_handle[leaf]            = storage.dense_to_source_handle[last];
                if (!storage.leaf_routes.empty()) { storage.leaf_routes[leaf] = storage.leaf_routes[last]; }
                storage.key_to_leaf[storage.dense_to_key[leaf]] = leaf;
                map_source_slot(storage, storage.dense_to_source_slot[leaf], leaf);
            }
            storage.dense_to_key.pop_back();
            storage.dense_to_source_slot.pop_back();
            storage.dense_to_source_handle.pop_back();
            if (!storage.leaf_routes.empty()) { storage.leaf_routes.pop_back(); }
        }

        void clear_leaf_state(ReduceNodeStorage &storage)
        {
            for (auto &leaf : storage.dense_to_set_leaf)
            {
                if (leaf) { storage.retired_set_leaves.push_back(std::move(leaf)); }
            }
            storage.dense_to_set_leaf.clear();
            storage.dense_to_key.clear();
            storage.dense_to_source_slot.clear();
            storage.dense_to_source_handle.clear();
            storage.leaf_routes.clear();
            storage.key_to_leaf.clear();
            storage.source_slot_to_leaf.clear();
        }

        void record_removed_leaf_paths(ReduceNodeStorage &storage, std::size_t leaf)
        {
            const std::size_t last = storage.dense_to_key.size() - 1;
            storage.structural_leaves.push_back(leaf);
            if (leaf != last) { storage.structural_leaves.push_back(last); }
        }

        [[nodiscard]] bool reconcile_leaf_state(ReduceNodeStorage &storage,
                                                const TSDOutputView &output,
                                                const TSDDataView &dict, bool full)
        {
            if (full)
            {
                clear_leaf_state(storage);
                storage.dense_to_key.reserve(dict.size());
                storage.dense_to_source_slot.reserve(dict.size());
                storage.dense_to_source_handle.reserve(dict.size());
                if (storage.keeps_leaf_routes()) { storage.leaf_routes.reserve(dict.size()); }
                storage.key_to_leaf.reserve(dict.size());
                for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
                {
                    if (!dict.slot_live(slot)) { continue; }
                    // A map/mesh forwarding slot can be structurally live
                    // before its child terminal has a value. Reduction
                    // membership follows the resolved terminal, not the link
                    // endpoint that owns the slot.
                    TSOutputView slot_output = output.at_slot(slot);
                    const bool   direct      = !slot_output.forwarding();
                    TSOutputView source =
                        direct ? std::move(slot_output) : resolve_forwarding_source(slot_output.borrowed_ref());
                    if (!source.valid()) { continue; }
                    Value key = value_impl::graph_local_value(dict.key_at_slot(slot));
                    storage.key_to_leaf.emplace(key, storage.dense_to_key.size());
                    storage.dense_to_key.push_back(std::move(key));
                    storage.dense_to_source_slot.push_back(slot);
                    map_source_slot(storage, slot, storage.dense_to_source_slot.size() - 1);
                    append_leaf_source(storage, source, direct);
                }
                return true;
            }

            bool structural = false;
            const std::size_t first_removed_slot = dict.next_removed_slot();
            if (first_removed_slot != TS_DATA_NO_CHILD_ID && dict.slot_removed(first_removed_slot))
            {
                for (std::size_t slot = first_removed_slot; slot != TS_DATA_NO_CHILD_ID;
                     slot = dict.next_removed_slot(slot))
                {
                    const ValueView removed_key = dict.removed_key_at_slot(slot);
                    const auto found = storage.key_to_leaf.find(removed_key);
                    if (found == storage.key_to_leaf.end()) { continue; }
                    record_removed_leaf_paths(storage, found->second);
                    remove_leaf_at(storage, found->second);
                    structural = true;
                }
            }
            else if (first_removed_slot != TS_DATA_NO_CHILD_ID)
            {
                // Sampled forwarding transitions retain their own removed-key
                // value surface rather than keys in the current source slots.
                // Skip the empty filtered range; its iterator otherwise tests
                // every retained slot on an ordinary value-only update.
                for (const ValueView &removed_key : dict.removed_keys())
                {
                    const auto found = storage.key_to_leaf.find(removed_key);
                    if (found == storage.key_to_leaf.end()) { continue; }
                    record_removed_leaf_paths(storage, found->second);
                    remove_leaf_at(storage, found->second);
                    structural = true;
                }
            }

            for (std::size_t slot = dict.next_added_slot(); slot != TS_DATA_NO_CHILD_ID;
                 slot = dict.next_added_slot(slot))
            {
                TSOutputView slot_output = output.at_slot(slot);
                const bool   direct      = !slot_output.forwarding();
                TSOutputView source =
                    direct ? std::move(slot_output) : resolve_forwarding_source(slot_output.borrowed_ref());
                if (!source.valid()) { continue; }
                Value typed_key = value_impl::graph_local_value(dict.key_at_slot(slot));
                if (storage.key_to_leaf.find(typed_key) != storage.key_to_leaf.end()) { continue; }
                storage.structural_leaves.push_back(storage.dense_to_key.size());
                storage.key_to_leaf.emplace(typed_key, storage.dense_to_key.size());
                storage.dense_to_key.push_back(std::move(typed_key));
                storage.dense_to_source_slot.push_back(slot);
                map_source_slot(storage, slot, storage.dense_to_source_slot.size() - 1);
                append_leaf_source(storage, source, direct);
                structural = true;
            }

            // One walk of the modified slots serves both the structural
            // reconcile and the position pass: each live modified slot names
            // its leaf through the slot map (no key hash), and the leaf is
            // recorded for the evaluation paths here instead of being looked
            // up again by key afterwards.
            storage.modified_leaves.clear();
            for (std::size_t slot = dict.next_modified_slot(); slot != TS_DATA_NO_CHILD_ID;
                 slot = dict.next_modified_slot(slot))
            {
                if (!dict.slot_live(slot)) { continue; }
                const ValueView key = dict.key_at_slot(slot);
                std::size_t leaf = leaf_for_dict_slot(storage, slot, key);
                if (leaf != no_leaf && storage.keeps_leaf_routes())
                {
                    // A direct native element cannot re-point (its slot is
                    // its identity while the key lives) and its validity is
                    // its tracking record: no slot view, forwarding walk or
                    // alive-at chain for the common value tick.
                    if (const LeafRoute &route = storage.leaf_routes[leaf]; route.direct && route.valid())
                    {
                        storage.modified_leaves.push_back(leaf);
                        continue;
                    }
                }
                TSOutputView slot_output = output.at_slot(slot);
                const bool   direct      = !slot_output.forwarding();
                TSOutputView source =
                    direct ? std::move(slot_output) : resolve_forwarding_source(slot_output.borrowed_ref());
                if (!source.valid())
                {
                    if (leaf != no_leaf)
                    {
                        record_removed_leaf_paths(storage, leaf);
                        remove_leaf_at(storage, leaf);
                        structural = true;
                    }
                    continue;
                }

                if (leaf == no_leaf)
                {
                    leaf = storage.dense_to_key.size();
                    storage.structural_leaves.push_back(leaf);
                    Value typed_key = value_impl::graph_local_value(key);
                    storage.key_to_leaf.emplace(typed_key, leaf);
                    storage.dense_to_key.push_back(std::move(typed_key));
                    storage.dense_to_source_slot.push_back(slot);
                    map_source_slot(storage, slot, leaf);
                    append_leaf_source(storage, source, direct);
                    structural = true;
                    storage.modified_leaves.push_back(leaf);
                    continue;
                }

                if (!source.handle().same_as(storage.dense_to_source_handle[leaf]))
                {
                    storage.structural_leaves.push_back(leaf);
                    record_leaf_source(storage, leaf, source, direct);
                    structural = true;
                }
                storage.modified_leaves.push_back(leaf);
            }
            storage.modified_leaves_from_reconcile = true;

            return structural;
        }

        [[nodiscard]] bool reconcile_leaf_state(ReduceNodeStorage &storage, const TSLInputView &list_input,
                                                bool full)
        {
            bool structural = false;

            if (full)
            {
                // A TSL's shape includes slots which have not acquired a value.
                // Reduction is over its currently-valid children, not its static
                // capacity, so remove invalidated/repointed children first.
                std::size_t leaf = 0;
                while (leaf < storage.dense_to_key.size())
                {
                    const std::size_t source_slot = storage.dense_to_source_slot[leaf];
                    if (source_slot >= list_input.size() || !list_input[source_slot].valid())
                    {
                        record_removed_leaf_paths(storage, leaf);
                        remove_leaf_at(storage, leaf);
                        structural = true;
                        continue;
                    }
                    TSOutputView bound  = list_input[source_slot].bound_output();
                    const bool   direct = !bound.forwarding();
                    TSOutputView source = direct ? std::move(bound) : resolve_forwarding_source(bound.borrowed_ref());
                    if (!source.handle().same_as(storage.dense_to_source_handle[leaf]))
                    {
                        storage.structural_leaves.push_back(leaf);
                        record_leaf_source(storage, leaf, source, direct);
                        structural = true;
                    }
                    ++leaf;
                }

                for (std::size_t index = 0; index < list_input.size(); ++index)
                {
                    if (!list_input[index].valid()) { continue; }
                    Value key{static_cast<Int>(index)};
                    if (storage.key_to_leaf.find(key) != storage.key_to_leaf.end()) { continue; }
                    const std::size_t dense_leaf = storage.dense_to_key.size();
                    storage.structural_leaves.push_back(dense_leaf);
                    storage.key_to_leaf.emplace(key, dense_leaf);
                    storage.dense_to_key.push_back(std::move(key));
                    storage.dense_to_source_slot.push_back(index);
                    map_source_slot(storage, index, storage.dense_to_source_slot.size() - 1);
                    TSOutputView bound  = list_input[index].bound_output();
                    const bool   direct = !bound.forwarding();
                    append_leaf_source(storage,
                                       direct ? std::move(bound) : resolve_forwarding_source(bound.borrowed_ref()),
                                       direct);
                    structural = true;
                }
                return structural;
            }

            // Reduction tracks valid children. Both an in-place clear and a
            // truncated position retire the corresponding leaf.
            for (const std::size_t index : list_input.removed_positions())
            {
                const Value key{static_cast<Int>(index)};
                const auto  found = storage.key_to_leaf.find(key);
                if (found == storage.key_to_leaf.end()) { continue; }
                record_removed_leaf_paths(storage, found->second);
                remove_leaf_at(storage, found->second);
                structural = true;
            }

            // Ordinary value ticks cannot affect unmodified TSL children. Limit
            // validity and forwarding-handle checks to the current delta instead
            // of walking the retained list twice on every sparse update.
            auto list_data = list_input.data_view();
            for (const std::size_t index : list_data.modified_indices())
            {
                auto child = list_input[index];
                Value key{static_cast<Int>(index)};
                const auto found = storage.key_to_leaf.find(key);
                if (!child.valid())
                {
                    if (found != storage.key_to_leaf.end())
                    {
                        record_removed_leaf_paths(storage, found->second);
                        remove_leaf_at(storage, found->second);
                        structural = true;
                    }
                    continue;
                }

                if (found == storage.key_to_leaf.end())
                {
                    const std::size_t dense_leaf = storage.dense_to_key.size();
                    storage.structural_leaves.push_back(dense_leaf);
                    storage.key_to_leaf.emplace(key, dense_leaf);
                    storage.dense_to_key.push_back(std::move(key));
                    storage.dense_to_source_slot.push_back(index);
                    map_source_slot(storage, index, storage.dense_to_source_slot.size() - 1);
                    TSOutputView bound  = child.bound_output();
                    const bool   direct = !bound.forwarding();
                    append_leaf_source(storage,
                                       direct ? std::move(bound) : resolve_forwarding_source(bound.borrowed_ref()),
                                       direct);
                    structural = true;
                    continue;
                }

                TSOutputView bound  = child.bound_output();
                const bool   direct = !bound.forwarding();
                TSOutputView source = direct ? std::move(bound) : resolve_forwarding_source(bound.borrowed_ref());
                if (!source.handle().same_as(storage.dense_to_source_handle[found->second]))
                {
                    storage.structural_leaves.push_back(found->second);
                    record_leaf_source(storage, found->second, source, direct);
                    structural = true;
                }
            }
            return structural;
        }

        [[nodiscard]] bool reconcile_dict_collection(const ReduceNodeContext &, ReduceNodeStorage &storage,
                                                     TSInputView &input, bool full)
        {
            auto root = storage.collection_source.view(input.evaluation_time());
            auto output = root.as_dict();
            auto data = output.data_view();
            return reconcile_leaf_state(storage, output, data, full);
        }

        [[nodiscard]] bool list_owner_withdrawn(const TSInputView &input)
        {
            const auto &data = input.data_view();
            if (!data.valid() || input.evaluation_time() == MIN_DT) { return false; }
            const auto &tracking = data.tracking();
            return tracking.last_modified_time == MIN_DT &&
                   tracking.last_empty_delta_time == input.evaluation_time();
        }

        [[nodiscard]] bool reconcile_list_collection(const ReduceNodeContext &, ReduceNodeStorage &storage,
                                                     TSInputView &input, bool full)
        {
            // A whole-owner withdrawal has no positional delta. Its old child
            // routes must retire before a newly populated list can reuse a slot.
            return reconcile_leaf_state(storage, input.as_list(), full || list_owner_withdrawn(input));
        }

        [[nodiscard]] bool reconcile_set_collection(const ReduceNodeContext &context, ReduceNodeStorage &storage,
                                                    TSInputView &input, bool full)
        {
            const DateTime evaluation_time = input.evaluation_time();
            auto root = storage.collection_source.view(evaluation_time);
            auto output = root.as_set();
            auto set = output.data_view();

            auto append_set_leaf = [&](std::size_t slot, Value typed_key) {
                auto leaf_entry = std::make_unique<SetLeafSource>();
                leaf_entry->key = std::move(typed_key);
                leaf_entry->source.bind(*context.set_element_schema, leaf_entry->key, evaluation_time);
                TSOutputView leaf_view = leaf_entry->source.view(evaluation_time);
                const std::size_t leaf = storage.dense_to_key.size();
                storage.key_to_leaf.emplace(leaf_entry->key, leaf);
                storage.dense_to_key.push_back(leaf_entry->key);
                storage.dense_to_source_slot.push_back(slot);
                map_source_slot(storage, slot, leaf);
                storage.dense_to_set_leaf.push_back(std::move(leaf_entry));
                append_leaf_source(storage, leaf_view, true);
            };

            if (full)
            {
                clear_leaf_state(storage);
                storage.dense_to_key.reserve(set.size());
                storage.dense_to_source_slot.reserve(set.size());
                storage.dense_to_source_handle.reserve(set.size());
                storage.dense_to_set_leaf.reserve(set.size());
                if (storage.keeps_leaf_routes()) { storage.leaf_routes.reserve(set.size()); }
                storage.key_to_leaf.reserve(set.size());
                for (std::size_t slot = 0; slot < set.slot_capacity(); ++slot)
                {
                    if (!set.slot_live(slot)) { continue; }
                    append_set_leaf(slot, value_impl::graph_local_value(set.at_slot(slot)));
                }
                return true;
            }

            bool structural = false;
            const std::size_t first_removed_slot = set.next_removed_slot();
            if (first_removed_slot != TS_DATA_NO_CHILD_ID && set.slot_removed(first_removed_slot) &&
                set.slot_occupied(first_removed_slot))
            {
                for (std::size_t slot = first_removed_slot; slot != TS_DATA_NO_CHILD_ID;
                     slot = set.next_removed_slot(slot))
                {
                    const ValueView removed_key = set.at_slot(slot);
                    const auto found = storage.key_to_leaf.find(removed_key);
                    if (found == storage.key_to_leaf.end()) { continue; }
                    record_removed_leaf_paths(storage, found->second);
                    remove_leaf_at(storage, found->second);
                    structural = true;
                }
            }
            else if (first_removed_slot != TS_DATA_NO_CHILD_ID)
            {
                for (const ValueView &removed_key : set.removed())
                {
                    const auto found = storage.key_to_leaf.find(removed_key);
                    if (found == storage.key_to_leaf.end()) { continue; }
                    record_removed_leaf_paths(storage, found->second);
                    remove_leaf_at(storage, found->second);
                    structural = true;
                }
            }

            for (std::size_t slot = set.next_added_slot(); slot != TS_DATA_NO_CHILD_ID;
                 slot = set.next_added_slot(slot))
            {
                if (!set.slot_live(slot)) { continue; }
                Value typed_key = value_impl::graph_local_value(set.at_slot(slot));
                if (storage.key_to_leaf.find(typed_key) != storage.key_to_leaf.end()) { continue; }
                storage.structural_leaves.push_back(storage.dense_to_key.size());
                append_set_leaf(slot, std::move(typed_key));
                structural = true;
            }

            return structural;
        }

        [[nodiscard]] bool dict_structure_modified(const TSInputView &input, DateTime evaluation_time)
        {
            static_cast<void>(evaluation_time);
            // A live TSD slot can acquire or lose its first value without a
            // key-set change. Reduction is over currently-valid values, so
            // every dictionary tick needs the sparse add/remove/modified
            // reconciliation below; ordinary value updates return
            // ``structural == false`` and do not rebuild the combiner tree.
            return input.modified();
        }

        [[nodiscard]] bool set_structure_modified(const TSInputView &input, DateTime evaluation_time)
        {
            static_cast<void>(evaluation_time);
            return input.modified();
        }

        [[nodiscard]] bool list_structure_modified(const TSInputView &input, DateTime)
        {
            if (input.modified() || list_owner_withdrawn(input)) { return true; }
            // Clearing the last valid position leaves the list unmodified, but
            // its positional removals still retire the corresponding leaves.
            const auto list = input.as_list();
            const auto removed = list.removed_positions();
            return removed.begin() != removed.end();
        }

        void append_modified_dict_leaves(const ReduceNodeStorage &storage, TSInputView &input,
                                         std::vector<std::size_t> &leaves)
        {
            static_cast<void>(input);
            auto collection = storage.collection_source.data_view();
            auto dict = collection.as_dict();
            for (std::size_t slot = dict.next_modified_slot(); slot != TS_DATA_NO_CHILD_ID;
                 slot = dict.next_modified_slot(slot))
            {
                if (!dict.slot_live(slot)) { continue; }
                const std::size_t leaf = leaf_for_dict_slot(storage, slot, dict.key_at_slot(slot));
                if (leaf != no_leaf) { leaves.push_back(leaf); }
            }
        }

        void append_modified_list_leaves(const ReduceNodeStorage &storage, TSInputView &input,
                                         std::vector<std::size_t> &leaves)
        {
            auto list = input.as_list();
            auto list_data = list.data_view();
            for (const std::size_t index : list_data.modified_indices())
            {
                // A list leaf's source slot is its index, so the slot map is
                // exact; the key index remains the fallback for a dense leaf
                // added before the map covered the index.
                std::size_t leaf = leaf_for_source_slot(storage, index);
                if (leaf == no_leaf)
                {
                    const Value key{static_cast<Int>(index)};
                    const auto  found = storage.key_to_leaf.find(key);
                    leaf = found == storage.key_to_leaf.end() ? no_leaf : found->second;
                }
                if (leaf != no_leaf) { leaves.push_back(leaf); }
            }
        }

        void append_modified_set_leaves(const ReduceNodeStorage &, TSInputView &,
                                        std::vector<std::size_t> &)
        {
            // Set elements are immutable scalar keys; every change is an add or
            // remove handled structurally by ``reconcile_set_collection``.
        }

        [[nodiscard]] TSOutputView dict_leaf_output(const ReduceNodeStorage &,
                                                    TSInputView &, TSOutputView source, std::size_t,
                                                    const Value &, std::size_t source_slot)
        {
            auto dict = source.as_dict();
            return source_slot < dict.slot_capacity() && dict.slot_live(source_slot)
                       ? resolve_forwarding_source(dict.at_slot(source_slot))
                       : TSOutputView{};
        }

        [[nodiscard]] TSOutputView list_leaf_output(const ReduceNodeStorage &,
                                                    TSInputView &input, TSOutputView,
                                                    std::size_t, const Value &,
                                                    std::size_t source_slot)
        {
            auto list = input.as_list();
            if (source_slot >= list.size()) { return TSOutputView{}; }
            TSOutputHandle source = effective_output_handle(list[source_slot].bound_output());
            return source.bound() ? source.view(input.evaluation_time()) : TSOutputView{};
        }

        [[nodiscard]] TSOutputView set_leaf_output(const ReduceNodeStorage &storage,
                                                   TSInputView &input, TSOutputView,
                                                   std::size_t leaf, const Value &,
                                                   std::size_t)
        {
            if (leaf >= storage.dense_to_set_leaf.size() || !storage.dense_to_set_leaf[leaf])
            {
                return TSOutputView{};
            }
            return storage.dense_to_set_leaf[leaf]->source.view(input.evaluation_time());
        }

        [[nodiscard]] bool dict_collection_available(const TSInputView &input)
        {
            return input.valid();
        }

        [[nodiscard]] bool list_collection_available(const TSInputView &input)
        {
            return input.bound();
        }

        [[nodiscard]] bool set_collection_available(const TSInputView &input)
        {
            return input.valid();
        }

        [[nodiscard]] std::size_t dict_valid_leaf_count(TSInputView &, TSOutputView source)
        {
            if (!source.bound()) { return 0; }
            auto dict = source.as_dict();
            std::size_t count = 0;
            for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
            {
                if (dict.slot_live(slot) && resolve_forwarding_source(dict.at_slot(slot)).valid()) { ++count; }
            }
            return count;
        }

        [[nodiscard]] std::size_t list_valid_leaf_count(TSInputView &input, TSOutputView)
        {
            if (!input.bound()) { return 0; }
            auto list = input.as_list();
            std::size_t count = 0;
            for (std::size_t index = 0; index < list.size(); ++index)
            {
                if (list[index].valid()) { ++count; }
            }
            return count;
        }

        [[nodiscard]] std::size_t set_valid_leaf_count(TSInputView &input, TSOutputView source)
        {
            if (!input.valid() || !source.bound()) { return 0; }
            return source.as_set().size();
        }

        [[nodiscard]] const ReduceCollectionOps &reduce_collection_ops_for(
            const TSValueTypeMetaData &schema)
        {
            static const ReduceCollectionOps dict_ops{
                .available = &dict_collection_available,
                .reconcile = &reconcile_dict_collection,
                .structure_modified = &dict_structure_modified,
                .append_modified_leaves = &append_modified_dict_leaves,
                .leaf_output = &dict_leaf_output,
                .valid_leaf_count = &dict_valid_leaf_count,
            };
            static const ReduceCollectionOps list_ops{
                .available = &list_collection_available,
                .reconcile = &reconcile_list_collection,
                .structure_modified = &list_structure_modified,
                .append_modified_leaves = &append_modified_list_leaves,
                .leaf_output = &list_leaf_output,
                .valid_leaf_count = &list_valid_leaf_count,
            };
            static const ReduceCollectionOps set_ops{
                .available = &set_collection_available,
                .reconcile = &reconcile_set_collection,
                .structure_modified = &set_structure_modified,
                .append_modified_leaves = &append_modified_set_leaves,
                .leaf_output = &set_leaf_output,
                .valid_leaf_count = &set_valid_leaf_count,
            };
            if (schema.kind == TSTypeKind::TSD) { return dict_ops; }
            if (schema.kind == TSTypeKind::TSS) { return set_ops; }
            return list_ops;
        }

        void begin_direct_reduce_publication(TSOutputView output, const TSOutputView &source,
                                             ReduceNodeStorage &, DateTime evaluation_time,
                                             bool)
        {
            // The published root follows the endpoint it is given -- the zero,
            // a leaf element, or a combiner output -- never a producer resolved
            // now. A designation that moves between outputs that have not
            // published then reaches the output through the endpoint (P3,
            // R4-F2, TS-17, REF-WITHDRAWAL).
            bind_reduce_output(std::move(output), source, evaluation_time,
                               ForwardingSourceMode::PreserveEndpoint);
        }

        [[nodiscard]] TSOutputView adapt_keyed_publication_endpoint(
            const TSOutputView &output, const TSOutputView &source, DateTime evaluation_time)
        {
            TSOutputView endpoint = source.borrowed_ref();
            if (endpoint.bound() && endpoint.schema() != nullptr && output.schema() != nullptr &&
                time_series_schema_equivalent(endpoint.schema()->referenced_ts(), output.schema()))
            {
                endpoint = endpoint.binding_for(*output.schema()).view(evaluation_time);
            }
            return endpoint;
        }

        /**
         * Seed a fresh keyed publication snapshot with the cycle-start state
         * of ``source`` at ``seed_time`` (< ``evaluation_time``).
         *
         * When ``source`` already mutated earlier in ``evaluation_time`` (for
         * example, erasing a key or modifying a child value in place on the
         * same cycle that the reduce root moves), copying its current state
         * would drop same-cycle removals, include same-cycle additions, or
         * hide in-place value mutations. Reconstruct cycle-start membership
         * using the same rule as keyed forwarding transitions
         * (``target_link_ops.cpp``): live keys not added this cycle (including
         * children invalidated in place at ``evaluation_time``) plus keys
         * removed this cycle. Sets ``requires_sample_all`` when any retained
         * cycle-start child (live or removed) was modified or invalidated at
         * ``evaluation_time``.
         */
        [[nodiscard]] bool has_keyed_cycle_start_state(const TSDataView &source, DateTime evaluation_time)
        {
            if (detail::has_published_structural_state(source, evaluation_time)) { return true; }
            if (!source.valid() || !source.modified(evaluation_time)) { return false; }
            const auto *schema = source.schema();
            if (schema == nullptr || schema->kind != TSTypeKind::TSD) { return false; }
            auto dict = source.as_dict();
            const bool delta_current = dict.structural_delta_current(evaluation_time);
            for (std::size_t slot = 0; slot < dict.slot_capacity(); ++slot)
            {
                if (!dict.slot_occupied(slot) || (delta_current && dict.slot_added(slot))) { continue; }
                if (!dict.slot_live(slot)) { continue; }
                const TSDataView child = dict.at_slot(slot);
                if (child.valid() && !child.has_current_value() &&
                    child.tracking().last_empty_delta_time == evaluation_time)
                {
                    return true;
                }
            }
            return false;
        }

        void seed_keyed_cycle_start_state(const TSOutputView &target, const TSDataView &source,
                                          DateTime seed_time, DateTime evaluation_time,
                                          bool &requires_sample_all)
        {
            if (!source.valid()) { return; }
            if (!source.modified(evaluation_time))
            {
                reconcile_current_state(
                    target, source.borrowed_ref(),
                    TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false});
                return;
            }

            const auto *schema = target.schema();
            if (schema == nullptr) { return; }

            if (schema->kind == TSTypeKind::TSS)
            {
                auto prior_set = source.as_set();
                auto mutation = target.as_set().begin_mutation(seed_time);
                for (std::size_t slot = 0; slot < prior_set.slot_capacity(); ++slot)
                {
                    if (!prior_set.slot_occupied(slot) || prior_set.slot_added(slot)) { continue; }
                    if (prior_set.slot_live(slot) || prior_set.slot_removed(slot))
                    {
                        static_cast<void>(mutation.add(prior_set.at_slot(slot)));
                    }
                }
                if (!target.valid()) { mutation.touch(); }
                return;
            }

            if (schema->kind == TSTypeKind::TSD)
            {
                auto prior_dict = source.as_dict();
                const bool delta_current = prior_dict.structural_delta_current(evaluation_time);
                auto mutation = target.as_dict().begin_mutation(seed_time);
                const auto seed_child = [&](const ValueView &key, const TSDataView &child) {
                    auto target_child_data = mutation.at(key);
                    TSOutputView target_child{target.output(), target_child_data, seed_time};
                    if (child.valid() && child.has_current_value())
                    {
                        const auto *child_schema = target_child.schema();
                        if (child_schema != nullptr &&
                            (child_schema->kind == TSTypeKind::TSD || child_schema->kind == TSTypeKind::TSS))
                        {
                            seed_keyed_cycle_start_state(
                                target_child, child, seed_time, evaluation_time, requires_sample_all);
                        }
                        else
                        {
                            reconcile_current_state(
                                target_child, child.borrowed_ref(),
                                TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false});
                            if (child.modified(evaluation_time)) { requires_sample_all = true; }
                        }
                    }
                    else
                    {
                        auto child_mutation = target_child_data.begin_mutation(seed_time);
                        child_mutation.mark_modified();
                        requires_sample_all = true;
                    }
                };

                for (std::size_t slot = 0; slot < prior_dict.slot_capacity(); ++slot)
                {
                    if (!prior_dict.slot_occupied(slot)) { continue; }
                    if (delta_current && prior_dict.slot_added(slot)) { continue; }
                    if (delta_current && prior_dict.slot_removed(slot))
                    {
                        seed_child(prior_dict.removed_key_at_slot(slot), prior_dict.at_slot(slot));
                        continue;
                    }
                    if (prior_dict.slot_live(slot))
                    {
                        const TSDataView child = prior_dict.at_slot(slot);
                        const bool has_value = child.valid() && child.has_current_value();
                        const bool invalidated_this_cycle =
                            child.valid() && !has_value &&
                            child.tracking().last_empty_delta_time == evaluation_time;
                        if (!has_value && !invalidated_this_cycle) { continue; }
                        seed_child(prior_dict.key_at_slot(slot), child);
                    }
                }
                if (!target.valid()) { mutation.touch(); }
                return;
            }

            reconcile_current_state(
                target, source.borrowed_ref(),
                TSCurrentReconcileOptions{TSCurrentReconcileScope::Full, false});
        }

        void begin_keyed_reduce_publication(TSOutputView output, const TSOutputView &source,
                                            ReduceNodeStorage &storage, DateTime evaluation_time,
                                            bool sample_all)
        {
            const TSOutputView endpoint = adapt_keyed_publication_endpoint(output, source, evaluation_time);
            const TSOutputView resolved_source =
                endpoint.bound() ? resolve_forwarding_source(endpoint.borrowed_ref()) : TSOutputView{};
            const TSOutputHandle next_producer = resolved_source.bound()
                                                     ? resolved_source.handle()
                                                     : TSOutputHandle{};
            if (storage.publication_snapshot_active)
            {
                const TSOutputHandle next_endpoint = endpoint.bound()
                                                         ? endpoint.handle()
                                                         : TSOutputHandle{};
                const bool endpoint_changed = !next_endpoint.same_as(storage.pending_publication_source);
                const bool producer_changed = !next_producer.same_as(storage.pending_publication_producer);
                storage.publication_full_reconcile =
                    storage.publication_full_reconcile || endpoint_changed || producer_changed;
                storage.publication_sample_all = storage.publication_sample_all || sample_all;
                storage.pending_publication_source = next_endpoint;
                storage.pending_publication_producer = next_producer;
                return;
            }

            if (!endpoint.bound())
            {
                // No live source (e.g. omitted zero on withdrawal/emptying):
                // clear the forwarding link with a sampled structural unbind so
                // the retiring source stays alive as this cycle's prior producer
                // (preserving the withdrawal delta) while exposing invalidity.
                bind_reduce_output(std::move(output), endpoint, evaluation_time,
                                   ForwardingSourceMode::PreserveEndpoint);
                return;
            }

            const TSOutputHandle previous = output.forwarding() ? output.forwarding_target()
                                                                 : TSOutputHandle{};
            const bool changed = output.forwarding() && previous.bound() &&
                                 !previous.same_as(endpoint.handle());
            if (!changed)
            {
                // Keep the keyed forwarding output attached to the endpoint
                // itself (not the producer it currently shows) so a quiet
                // designation move between unpublished targets reaches the
                // output through the link chain without waking the reduce
                // (P3, T3, R4-F2, TS-17, REF-WITHDRAWAL, hgraph#1986).
                bind_reduce_output(std::move(output), endpoint, evaluation_time,
                                   ForwardingSourceMode::PreserveEndpoint);
                return;
            }

            // Snapshot from the cycle-boundary prior state: if the endpoint
            // ``output`` followed already moved earlier in this cycle, its
            // transition record preserves the prior producer while the endpoint
            // itself now shows the transient target (P4, P5).
            const auto *output_link = detail::target_link_storage(output.data_view());
            const bool moved_this_cycle =
                output_link != nullptr &&
                output_link->structural_transition_active() &&
                output_link->structural_transition_time() == evaluation_time;
            TSOutputView prior_view =
                moved_this_cycle
                    ? (output_link->previous_target_output().bound()
                           ? output_link->previous_target_output().view(evaluation_time)
                           : TSOutputView{})
                    : resolve_forwarding_source(previous.view(evaluation_time));
            if (!prior_view.valid() ||
                !has_keyed_cycle_start_state(prior_view.data_view(), evaluation_time))
            {
                bind_reduce_output(std::move(output), endpoint, evaluation_time,
                                   ForwardingSourceMode::PreserveEndpoint);
                return;
            }

            auto &snapshot = storage.publication_snapshot;
            const auto *schema = output.schema();
            snapshot.emplace(schema);
            DateTime snapshot_time = prior_view.last_modified_time();
            if (snapshot_time == MIN_DT || snapshot_time >= evaluation_time)
            {
                snapshot_time = evaluation_time > MIN_ST ? evaluation_time - MIN_TD : evaluation_time;
            }
            auto snapshot_view = snapshot->view(snapshot_time);
            bool requires_sample_all = false;
            seed_keyed_cycle_start_state(
                snapshot_view, prior_view.data_view(), snapshot_time, evaluation_time,
                requires_sample_all);

            // If ``output`` (and its followers) already moved transiently in
            // this cycle, round-trip back to the recorded cycle-start producer
            // first so P6 restores every link's prior clocks and clears the
            // transient transition before swapping onto the equal snapshot.
            if (moved_this_cycle)
            {
                output.bind_forwarding_target_sampled(prior_view);
            }

            // Move the forwarding endpoint timelessly to the equal, stable
            // snapshot without publishing a transition. The snapshot is updated
            // after the new combiner root evaluates, producing a minimal delta
            // while the retired source is free to stop immediately.
            auto timeless_output = output.handle().view(MIN_DT);
            timeless_output.bind_forwarding_target(snapshot->view(MIN_DT));
            storage.pending_publication_source = endpoint.handle();
            storage.pending_publication_producer = next_producer;
            storage.publication_snapshot_active = true;
            storage.publication_full_reconcile = true;
            storage.publication_sample_all = sample_all || requires_sample_all;
        }

        [[nodiscard]] const ReducePublicationOps &reduce_publication_ops_for(
            const TSValueTypeMetaData &schema) noexcept
        {
            static const ReducePublicationOps direct_ops{&begin_direct_reduce_publication};
            static const ReducePublicationOps keyed_ops{&begin_keyed_reduce_publication};
            return schema.kind == TSTypeKind::TSD || schema.kind == TSTypeKind::TSS
                       ? keyed_ops
                       : direct_ops;
        }

        void finish_reduce_publication(const NodeView &view, ReduceNodeStorage &storage,
                                       DateTime evaluation_time)
        {
            if (!storage.publication_snapshot_active) { return; }

            auto &snapshot = storage.publication_snapshot;
            if (!snapshot.has_value())
            {
                throw std::logic_error("reduce publication snapshot is not available");
            }

            TSOutputView source = storage.pending_publication_source.bound()
                                      ? resolve_forwarding_source(
                                            storage.pending_publication_source.view(evaluation_time))
                                      : TSOutputView{};
            const TSOutputHandle current_producer =
                source.bound() ? source.handle() : TSOutputHandle{};
            const bool producer_changed =
                !current_producer.same_as(storage.pending_publication_producer);
            storage.pending_publication_producer = current_producer;

            auto output = view.output(evaluation_time);
            if (!source.bound() || !source.valid())
            {
                // Detach from the stable snapshot so it serves as the prior
                // producer for this cycle's keyed removal delta while exposing
                // invalidity until a live source returns.
                if (output.forwarding() && output.forwarding_bound())
                {
                    output.clear_forwarding_target_sampled();
                }
                storage.publication_full_reconcile = false;
                storage.publication_sample_all = false;
                return;
            }

            const bool reattaching = output.forwarding() && !output.forwarding_bound();
            auto snapshot_view = snapshot->view(evaluation_time);
            reconcile_current_state(
                snapshot_view,
                source.data_view().borrowed_ref(),
                TSCurrentReconcileOptions{
                    (storage.publication_full_reconcile || reattaching || producer_changed)
                        ? TSCurrentReconcileScope::Full
                        : TSCurrentReconcileScope::Incremental,
                    storage.publication_sample_all});
            if (reattaching)
            {
                output.bind_forwarding_target_sampled(snapshot_view);
            }
            storage.publication_full_reconcile = false;
            storage.publication_sample_all = false;
        }

        /**
         * Recompute the internal structure after a structural event (key
         * add/remove or capacity growth) — value ticks never come through
         * here; the standing bindings carry them. Three phases, ordered so a
         * link is never bound to or unbound from a dead target:
         *
         * 1. **create** newly-needed combiners, deepest-first, and set aside
         *    no-longer-needed ones (alive, not yet destroyed);
         * 2. **bind** every live combiner's inputs (a same-handle bind is a
         *    no-op; a re-point samples) and publish the root — every old
         *    target is still alive while subscribers move off it;
         * 3. **retire** the set-aside combiners root-first (a doomed parent
         *    unbinds from its still-alive doomed child).
         */
        void append_structural_leaf_path(const ReduceNodeStorage &storage, std::size_t leaf,
                                         std::vector<std::size_t> &positions)
        {
            std::size_t position = internal_count(storage) + leaf;
            while (position > 0)
            {
                position = (position - 1) / 2;
                if (position < storage.combiners.size()) { positions.push_back(position); }
            }
        }

        /** The internal positions a structural event touches, deepest first:
            every position for a full rebuild, the paths of the structural
            leaves otherwise. */
        void collect_structural_positions(ReduceNodeStorage &storage, bool full_structure)
        {
            storage.structural_positions.clear();
            if (full_structure)
            {
                storage.structural_positions.reserve(storage.combiners.size());
                for (std::size_t position = storage.combiners.size(); position-- > 0;)
                {
                    storage.structural_positions.push_back(position);
                }
                return;
            }
            for (const std::size_t leaf : storage.structural_leaves)
            {
                append_structural_leaf_path(storage, leaf, storage.structural_positions);
            }
            std::ranges::sort(storage.structural_positions, std::greater{});
            const auto unique_end = std::ranges::unique(storage.structural_positions).begin();
            storage.structural_positions.erase(unique_end, storage.structural_positions.end());
        }

        /**
         * The lifted form of ``rebuild_structure`` (RFC 0047): the combiner
         * inventory is a byte per position and the partial sums are plain
         * cells, so there is nothing to construct, bind, start or retire and
         * no bank generation to keep alive. Capacity growth re-plans the
         * cells without copying: the full structural pass that follows
         * recomputes every live partial. Nothing here leaves a link on dead
         * storage, so the failure policy of the graph form (stop-safe after
         * an unwind) holds without a rollback guard.
         */
        void rebuild_lifted_structure(const NodeView &view, const ReduceNodeContext &context,
                                      ReduceNodeStorage &storage, DateTime evaluation_time,
                                      bool full_structure, std::size_t capacity)
        {
            const std::size_t live             = storage.dense_to_key.size();
            const bool        capacity_changed = capacity != storage.leaf_capacity;
            if (capacity_changed)
            {
                full_structure = true;
                const std::size_t  internals = capacity > 1 ? capacity - 1 : 0;
                std::vector<Value> cells;
                cells.reserve(internals);
                for (std::size_t position = 0; position < internals; ++position)
                {
                    cells.emplace_back(context.cell_binding);
                }
                storage.lifted_cells = std::move(cells);
                storage.lifted_live.assign(internals, 0);
                storage.lifted_valid.assign(internals, 0);
                storage.combiners.assign(internals, static_cast<CombinerEntry *>(nullptr));
                storage.leaf_capacity = capacity;
            }
            collect_structural_positions(storage, full_structure);
            for (const std::size_t position : storage.structural_positions)
            {
                const Aggregate left   = resolve_aggregate(storage, 2 * position + 1);
                const Aggregate right  = resolve_aggregate(storage, 2 * position + 2);
                const bool      needed = (position == 0 && uses_singleton_combiner(context.spec) && live == 1) ||
                                         (left.kind != Aggregate::Kind::Empty &&
                                          right.kind != Aggregate::Kind::Empty);
                auto &live_flag = storage.lifted_live[position];
                if (needed != (live_flag != 0))
                {
                    // A fresh combiner's cell is unset until it evaluates; a
                    // retired one must not be read back as a stale partial.
                    live_flag                      = needed ? 1 : 0;
                    storage.lifted_valid[position] = 0;
                }
            }
            begin_lifted_reduce_publication(view, context, storage, root_aggregate(context, storage),
                                            evaluation_time, capacity_changed);
            if (!storage.retired_set_leaves.empty()) { storage.previous_generation_time = evaluation_time; }
            storage.published = true;
        }

        void rebuild_structure(const NodeView &view, const ReduceNodeContext &context, ReduceNodeStorage &storage,
                               DateTime evaluation_time, bool full_structure)
        {
            const std::size_t old_capacity = storage.leaf_capacity;
            const std::size_t live = storage.dense_to_key.size();
            std::size_t       capacity = storage.leaf_capacity;
            // Only the explicit-zero form that combines singletons with zero
            // needs a singleton root combiner. Otherwise cardinality zero/one
            // stays free of combiner slots and grows to the ordinary tree when
            // a second value arrives.
            const std::size_t minimum_capacity = uses_singleton_combiner(context.spec) ? 2U : 0U;
            capacity = std::max(
                {capacity, minimum_capacity, live > 0 ? std::bit_ceil(live) : std::size_t{0}});

            if (context.spec.lifted_kernel != nullptr)
            {
                rebuild_lifted_structure(view, context, storage, evaluation_time, full_structure, capacity);
                return;
            }

            const std::size_t old_bank = storage.current_bank;
            std::vector<CombinerEntry *> retired_shape{};
            std::vector<std::pair<std::size_t, CombinerEntry *>> retired{};
            std::vector<std::size_t> created{};
            const bool bank_changed = capacity != storage.leaf_capacity;
            if (bank_changed)
            {
                full_structure = true;
                // Capacity growth changes the tree shape wholesale. Build the
                // replacement in the inactive bank and retain the stopped old
                // generation through this cycle.
                const std::size_t next_bank = 1U - storage.current_bank;
                auto &new_bank = storage.combiner_banks[next_bank];
                if (new_bank.has_entries())
                {
                    throw std::logic_error("reduce_ inactive combiner bank is still occupied");
                }
                const std::size_t next_combiner_count = capacity > 1 ? capacity - 1 : 0;
                new_bank.reserve_to(next_combiner_count);
                std::vector<CombinerEntry *> next_combiners(next_combiner_count, nullptr);

                retired_shape = std::move(storage.combiners);
                storage.combiners = std::move(next_combiners);
                storage.current_bank = next_bank;
                storage.leaf_capacity = capacity;
            }
            else
            {
                storage.combiner_banks[storage.current_bank].reserve_to(storage.combiners.size());
            }

            collect_structural_positions(storage, full_structure);
            auto rollback = UnwindCleanupGuard([&] {
                auto &current_bank = storage.combiner_banks[storage.current_bank];
                if (bank_changed)
                {
                    for (const std::size_t position : created)
                    {
                        reset_combiner_noexcept(current_bank, position);
                    }
                    storage.combiners    = std::move(retired_shape);
                    storage.leaf_capacity = old_capacity;
                    storage.current_bank = old_bank;
                    return;
                }

                for (const std::size_t position : created)
                {
                    if (position < storage.combiners.size())
                    {
                        reset_combiner_noexcept(current_bank, position);
                        storage.combiners[position] = nullptr;
                    }
                }
                for (auto &entry : retired)
                {
                    if (entry.first < storage.combiners.size() && storage.combiners[entry.first] == nullptr)
                    {
                        storage.combiners[entry.first] = std::move(entry.second);
                    }
                }
            });

            // Phase 1 — deepest-first so parents can reference fresh children.
            for (const std::size_t position : storage.structural_positions)
            {
                const Aggregate left   = resolve_aggregate(storage, 2 * position + 1);
                const Aggregate right  = resolve_aggregate(storage, 2 * position + 2);
                const bool      needed = (position == 0 && uses_singleton_combiner(context.spec) && live == 1) ||
                                         (left.kind != Aggregate::Kind::Empty &&
                                          right.kind != Aggregate::Kind::Empty);
                auto &entry = storage.combiners[position];

                if (needed && entry == nullptr)
                {
                    auto &bank = storage.combiner_banks[storage.current_bank];
                    entry = &bank.construct_at(position);
                    created.push_back(position);
                    entry->graph = context.spec.child.graph_builder.make_nested_graph(
                        view.pointer(),
                        bank.graph_memory(position), context.graph_layout);
                    if (!storage.capture_sources.empty()) { storage.observe(*entry, position); }
                    if (context.spec.child.output_binding->kind != NestedGraphOutputBinding::Kind::ParentInput)
                    {
                        entry->output = walk_ts_path(
                            entry->graph.view()
                                .node_at(context.spec.child.output_binding->source.node)
                                .output(evaluation_time),
                            context.spec.child.output_binding->source.path).handle();
                    }
                }
                else if (!needed && entry != nullptr)
                {
                    retired.emplace_back(position, std::exchange(entry, nullptr));
                }
            }

            // Phase 2 — bind every live combiner's child-graph inputs and
            // start the fresh graphs. (A lifted kernel never reaches this
            // function: its combiners are cells, see rebuild_lifted_structure.)
            // Sample freshly created combiners too: a live element or zero
            // published in an earlier cycle (for example after REF withdrawal
            // or capacity growth) must present its current value as a sampled
            // delta to delta-driven combiners such as dictionary union (TS-14).
            {
                for (auto position_it = storage.structural_positions.rbegin();
                     position_it != storage.structural_positions.rend(); ++position_it)
                {
                    const std::size_t position = *position_it;
                    auto &entry = storage.combiners[position];
                    if (entry == nullptr) { continue; }
                    const Aggregate left  = resolve_aggregate(storage, 2 * position + 1);
                    const Aggregate right = resolve_aggregate(storage, 2 * position + 2);
                    bind_combiner_inputs(view, context, storage, *entry, left, right, evaluation_time,
                                         true);
                }
                for (auto it = created.rbegin(); it != created.rend(); ++it)
                {
                    auto child = storage.combiners[*it]->graph.view();
                    child.start(evaluation_time);
                    child.as_nested().propagate_schedule();
                    schedule_sampled_input_consumers(
                        child, evaluation_time, context.spec.child.input_bindings);
                }
            }

            // Root publication: Empty -> the zero input's bound output (or
            // unbound), Leaf -> that element, Node -> the combiner output. A
            // re-point to an already-valid source is a tick of this output at
            // the publication time (the sampled contract): the aliased VALUE
            // changed even though the new target did not write this cycle.
            // Both direct and keyed publication keep the root endpoint (T3,
            // hgraph#1974, hgraph#1986); once the keyed snapshot is active, it
            // resolves through that endpoint on demand.
            const Aggregate root   = root_aggregate(context, storage);
            TSOutputView    source = aggregate_output(view, context, storage, root, evaluation_time,
                                                      ForwardingSourceMode::PreserveEndpoint);
            context.publication_ops->begin(view.output(evaluation_time), source, storage,
                                           evaluation_time, bank_changed);
            storage.published = true;

            // Phase 3 — stop root-first, but keep the retired graph storage
            // through this engine cycle. Dynamic target links may still read
            // the old aggregate later in the same cycle.
            const std::size_t retired_shape_count = static_cast<std::size_t>(
                std::count_if(retired_shape.begin(), retired_shape.end(),
                              [](const CombinerEntry *entry) { return entry != nullptr; }));
            storage.previous_generation.reserve(storage.previous_generation.size() + retired.size() +
                                                retired_shape_count);
            FirstExceptionRecorder stop_errors;
            for (auto it = retired.rbegin(); it != retired.rend(); ++it)
            {
                stop_errors.capture([&] { stop_combiner(it->second); });
                storage.previous_generation.push_back({storage.current_bank, it->first});
            }
            for (std::size_t position = 0; position < retired_shape.size(); ++position)
            {
                CombinerEntry *entry = retired_shape[position];
                stop_errors.capture([&] { stop_combiner(entry); });
                if (entry != nullptr) { storage.previous_generation.push_back({old_bank, position}); }
            }
            if (!storage.previous_generation.empty() || !storage.retired_set_leaves.empty())
            {
                storage.previous_generation_time = evaluation_time;
            }
            rollback.release();
            stop_errors.rethrow_if_any();
        }

        // Reconcile the leaf state + rebuild the combiner tree for this cycle (the
        // "setup"). Skipped on a pause/resume re-entry (the structure does not change
        // mid-cycle).
        [[nodiscard]] bool reduce_reconcile(const NodeView &view, const ReduceNodeContext &context,
                                            ReduceNodeStorage &storage, DateTime evaluation_time)
        {
            const bool recovering = std::exchange(storage.pass_abandoned, false);
            auto root_input = view.input(evaluation_time);
            auto collection_input = root_input.indexed_child_at(0);
            const bool captures_changed = runtime_detail::refresh_reduce_captures(
                root_input, context.spec.has_zero ? 2 : 1, storage.capture_sources);

            TSOutputHandle collection_source = effective_output_handle(collection_input.bound_output());
            TSOutputHandle zero_source{};
            if (context.spec.has_zero)
            {
                zero_source = effective_output_handle(root_input.indexed_child_at(1).bound_output());
            }
            const bool collection_repointed = storage.source_handles_initialised &&
                                              !collection_source.same_as(storage.collection_source);
            const bool zero_repointed = context.spec.has_zero && storage.source_handles_initialised &&
                                        !zero_source.same_as(storage.zero_source);
            storage.collection_source = collection_source;
            storage.zero_source = zero_source;
            storage.source_handles_initialised = true;

            storage.structural_leaves.clear();
            storage.structural_positions.clear();
            bool structural = false;
            bool full_structure = recovering || collection_repointed || !storage.published;
            const bool collection_available = context.collection_ops->available(collection_input);
            if (collection_available)
            {
                const bool full = recovering || !storage.primed || collection_repointed;
                if (full ||
                    context.collection_ops->structure_modified(collection_input, evaluation_time))
                {
                    structural = context.collection_ops->reconcile(
                                     context, storage, collection_input, full) ||
                                 structural;
                    full_structure = full_structure || !storage.primed;
                    storage.primed  = true;
                }
            }
            else if (storage.primed || !storage.dense_to_key.empty())
            {
                clear_leaf_state(storage);
                structural = true;
                full_structure = true;
                storage.primed = false;
            }

            // An empty collection publishes the zero itself. A structural zero
            // behind a reference (a bundle or fixed list) reaches the node as
            // the from-REF alternative: its root handle stays put while its
            // fields follow the reference, so the root comparison above never
            // sees a move. A tick of the zero re-resolves the published output
            // leaf by leaf, as the ordered reduce does (hgraph#1928); a bind to
            // the producer it already follows is a no-op, so a data tick of
            // the zero publishes nothing extra.
            const bool zero_fields_may_have_moved =
                context.spec.has_zero && storage.dense_to_key.empty() && storage.published &&
                root_input.indexed_child_at(1).modified();
            const bool singleton_combines_zero = uses_singleton_combiner(context.spec);
            const bool zero_affects_structure =
                (zero_repointed && storage.dense_to_key.size() <= (singleton_combines_zero ? 1U : 0U)) ||
                zero_fields_may_have_moved;
            const bool captures_affect_combiners =
                captures_changed && storage.dense_to_key.size() >= (singleton_combines_zero ? 1U : 2U);
            full_structure = full_structure || zero_affects_structure || captures_affect_combiners;
            if (structural || collection_repointed || zero_affects_structure || captures_affect_combiners ||
                !storage.published)
            {
                rebuild_structure(view, context, storage, evaluation_time, full_structure);
                return true;
            }
            return false;
        }

        void append_leaf_path(const ReduceNodeStorage &storage, std::size_t leaf,
                              SlotBitmap &positions)
        {
            std::size_t position = internal_count(storage) + leaf;
            while (position > 0)
            {
                position = (position - 1) / 2;
                if (position < storage.combiners.size() && combiner_live(storage, position))
                {
                    positions.set(position);
                }
            }
        }

        void materialize_descending(const SlotBitmap &candidates,
                                    std::vector<std::size_t> &positions)
        {
            for (std::size_t word_index = candidates.word_count(); word_index-- > 0;)
            {
                std::uint64_t word = candidates.words[word_index];
                while (word != 0)
                {
                    const auto bit = static_cast<std::size_t>(63U - std::countl_zero(word));
                    const std::size_t position = word_index * SlotBitmap::bits_per_word + bit;
                    if (position < candidates.size()) { positions.push_back(position); }
                    word &= ~(std::uint64_t{1} << bit);
                }
            }
        }

        void prepare_reduce_evaluation_positions(const NodeView &view, const ReduceNodeContext &context,
                                                  ReduceNodeStorage &storage, DateTime evaluation_time,
                                                  bool rebuilt)
        {
            storage.evaluation_positions.clear();
            storage.resume_candidate_plus_one = 0;
            storage.evaluation_candidates.resize(storage.combiners.size());
            storage.evaluation_candidates.reset();

            auto root_input = view.input(evaluation_time);
            auto collection_input = root_input.indexed_child_at(0);
            const bool collection_event = collection_input.modified();
            const bool zero_event = context.spec.has_zero &&
                                    root_input.indexed_child_at(1).modified();
            const bool input_event = collection_event || zero_event;
            bool full_scan = storage.has_future_combiner_schedule || storage.combiner_pass_unfinished ||
                             (!rebuilt && !input_event);

            // A structural delta may also modify existing leaves. Rebinding
            // the added/removed paths does not evaluate unaffected sibling
            // paths, so include value modifications even after a rebuild.
            if (!full_scan && collection_event &&
                context.collection_ops->available(collection_input))
            {
                if (!storage.modified_leaves_from_reconcile)
                {
                    storage.modified_leaves.clear();
                    context.collection_ops->append_modified_leaves(
                        storage, collection_input, storage.modified_leaves);
                }
                // A dense tick (half the leaves or more) touches nearly every
                // internal position; marking each leaf's ancestors would set
                // the same bits over and over, so take the full descending
                // list instead. An untouched cell recomputes the same partial
                // and an untouched graph combiner is gated by its own schedule.
                if (storage.modified_leaves.size() * 2 >= storage.dense_to_key.size() &&
                    storage.combiners.size() > 1)
                {
                    full_scan = true;
                }
                else
                {
                    for (const std::size_t leaf : storage.modified_leaves)
                    {
                        append_leaf_path(storage, leaf, storage.evaluation_candidates);
                    }
                }
            }
            storage.modified_leaves_from_reconcile = false;

            if (rebuilt && !full_scan)
            {
                for (const std::size_t position : storage.structural_positions)
                {
                    if (position < storage.combiners.size() && combiner_live(storage, position))
                    {
                        storage.evaluation_candidates.set(position);
                    }
                }
            }

            // The explicit zero is an operand only for a singleton when
            // singleton-zero combination is enabled. It must neither schedule
            // nor perturb a reduction containing 2+ values or an empty-only
            // singleton.
            if (!full_scan && zero_event && uses_singleton_combiner(context.spec) &&
                storage.dense_to_key.size() == 1 && !storage.combiners.empty() && combiner_live(storage, 0))
            {
                storage.evaluation_candidates.set(0);
            }

            if (full_scan)
            {
                storage.evaluation_positions.reserve(storage.combiners.size());
                for (std::size_t position = storage.combiners.size(); position-- > 0;)
                {
                    if (combiner_live(storage, position))
                    {
                        storage.evaluation_positions.push_back(position);
                    }
                }
            }
            else
            {
                materialize_descending(storage.evaluation_candidates, storage.evaluation_positions);
            }
            storage.has_future_combiner_schedule = false;
            storage.combiner_pass_unfinished = true;
        }

        bool evaluate_combiner(ReduceNodeStorage &storage, std::size_t position,
                               DateTime evaluation_time, bool resuming)
        {
            const auto *entry = storage.combiners[position];
            if (entry == nullptr || !entry->graph.has_value()) { return true; }
            const auto child = entry->graph.view();
            if (resuming || child.next_scheduled_time() <= evaluation_time)
            {
                storage.evaluating_combiner_plus_one = position + 1;
                const bool completed = child.evaluate(evaluation_time);
                storage.evaluating_combiner_plus_one = 0;
                if (!completed) { return false; }
            }
            if (const DateTime next = child.next_scheduled_time(); next != MAX_DT && next > evaluation_time)
            {
                storage.has_future_combiner_schedule = true;
            }
            return true;
        }

        bool evaluate_captured_combiners(ReduceNodeStorage &storage, DateTime evaluation_time)
        {
            if (storage.resume_candidate_plus_one != 0)
            {
                if (!evaluate_combiner(storage, storage.resume_candidate_plus_one - 1, evaluation_time, true))
                {
                    return false;
                }
                storage.resume_candidate_plus_one = 0;
            }
            auto &due = storage.scheduled_combiners;
            while (!due.empty())
            {
                const std::size_t position = due.front();
                do
                {
                    std::pop_heap(due.begin(), due.end());
                    due.pop_back();
                } while (!due.empty() && due.front() == position);
                // A child's output may schedule its parent during this call.
                // The observer adds it to the same heap at its lower index.
                if (!evaluate_combiner(storage, position, evaluation_time, false))
                {
                    storage.resume_candidate_plus_one = position + 1;
                    return false;
                }
            }
            return true;
        }

        // Evaluates the combiner tree, supporting pause/resume. A combiner that pauses (a
        // mesh nested in the reduce function needs a sibling) propagates the pause: save the
        // descending-position cursor and return false so the enclosing mesh resolves it and
        // re-evaluates us. On resume the reconciliation is skipped and the descending loop
        // continues from the saved position; completion resets the cursor.
        bool reduce_evaluate(const NodeView &view, DateTime evaluation_time)
        {
            if (!view.started()) { return true; }

            auto        reduce_view = view.as<ReduceNodeView>();
            const auto &context     = *static_cast<const ReduceNodeContext *>(reduce_view.internal_context());
            auto       &storage     = *MemoryUtils::cast<ReduceNodeStorage>(reduce_view.internal_storage());
            storage.initialise(context.graph_layout, context.spec.lifted_kernel != nullptr,
                               context.cell_binding ? context.cell_binding.ops() : nullptr);

            const bool resuming = storage.resume_candidate_plus_one != 0;
            if (!resuming)
            {
                storage.destroy_previous_generation_before(evaluation_time);
                const bool rebuilt = reduce_reconcile(view, context, storage, evaluation_time);
                prepare_reduce_evaluation_positions(view, context, storage, evaluation_time, rebuilt);
            }

            if (storage.lifted)
            {
                // RFC 0047: the due cells deepest-first, then the root once.
                // A cell never pauses, so there is no resume state to keep.
                if (!storage.evaluation_positions.empty())
                {
                    LiftedOperands operands = lifted_operands(view, storage, evaluation_time);
                    for (const std::size_t position : storage.evaluation_positions)
                    {
                        evaluate_lifted_cell(context, storage, operands, position, evaluation_time);
                    }
                }
                storage.evaluation_positions.clear();
                storage.combiner_pass_unfinished = false;
                finish_lifted_reduce_publication(storage, evaluation_time);
                return true;
            }

            if (!storage.capture_sources.empty())
            {
                if (!resuming)
                {
                    auto &due = storage.scheduled_combiners;
                    due.insert(due.end(), storage.evaluation_positions.begin(), storage.evaluation_positions.end());
                    std::make_heap(due.begin(), due.end());
                    storage.evaluation_positions.clear();
                }
                if (!evaluate_captured_combiners(storage, evaluation_time)) { return false; }
                storage.combiner_pass_unfinished = false;
                finish_reduce_publication(view, storage, evaluation_time);
                return true;
            }

            // Evaluate due combiners deepest-first (descending heap index): a leaf tick
            // schedules its combiner directly; that combiner's output tick schedules its
            // parent (lower index, processed later), so the cascade settles in one pass.
            // On resume, continue from the paused position downward (positions above it
            // already ran this cycle). Unevaluated children pull future schedules up to
            // this reduce node.
            const std::size_t start_candidate = resuming ? storage.resume_candidate_plus_one - 1 : 0;
            for (std::size_t candidate = start_candidate;
                 candidate < storage.evaluation_positions.size(); ++candidate)
            {
                const bool resume_this = resuming && candidate == start_candidate;
                if (!evaluate_combiner(storage, storage.evaluation_positions[candidate], evaluation_time,
                                       resume_this))
                {
                    storage.resume_candidate_plus_one = candidate + 1;
                    return false;
                }
            }
            storage.resume_candidate_plus_one = 0;
            storage.evaluation_positions.clear();
            storage.combiner_pass_unfinished = false;
            finish_reduce_publication(view, storage, evaluation_time);
            return true;
        }

        bool reduce_evaluate_impl(const void *, const NodeView &view, DateTime evaluation_time)
        {
            return reduce_evaluate(view, evaluation_time);
        }

        void reduce_pass_abandoned(const NodeView &view) noexcept
        {
            auto &storage = *MemoryUtils::cast<ReduceNodeStorage>(view.as<ReduceNodeView>().internal_storage());
            storage.pass_abandoned = true;
            // A paused pass will not be resumed: its cycle is over.
            storage.resume_candidate_plus_one = 0;
        }

        void reduce_node_stop(const NodeView &view, DateTime)
        {
            auto  reduce_view = view.as<ReduceNodeView>();
            auto &storage     = *MemoryUtils::cast<ReduceNodeStorage>(reduce_view.internal_storage());
            FirstExceptionRecorder errors;
            for (auto *entry : storage.combiners)
            {
                errors.capture([&] { stop_combiner(entry); });
            }
            storage.evaluation_positions.clear();
            storage.scheduled_combiners.clear();
            storage.modified_leaves.clear();
            storage.structural_leaves.clear();
            storage.structural_positions.clear();
            storage.resume_candidate_plus_one = 0;
            storage.has_future_combiner_schedule = false;
            storage.combiner_pass_unfinished = false;
            storage.lifted_root_dirty = false;
            errors.rethrow_if_any();
        }

        [[nodiscard]] std::string reduce_checkpoint_signature(const NodeBuilder &builder)
        {
            const auto scalar = builder.scalars().view();
            const auto &context = *scalar.checked_as<ReduceNodeContextPtr>();
            manifest::CanonicalWriter signature;
            signature.varint(1);
            signature.varint(context.spec.has_zero
                                 ? (uses_singleton_combiner(context.spec) ? 1U : 2U)
                                 : 0U);
            const auto *kernel = context.spec.lifted_kernel;
            signature.varint(kernel != nullptr);
            if (kernel != nullptr)
            {
                signature.string_field(kernel->name != nullptr ? kernel->name : "");
                signature.varint(kernel->arity);
                signature.varint(kernel->associative);
                signature.varint(kernel->commutative);
            }
            node_checkpoint_detail::append_input_bindings(
                signature, context.spec.child.graph_builder, context.spec.child.input_bindings);
            node_checkpoint_detail::append_output_binding(signature, context.spec.child.graph_builder,
                                                           *context.spec.child.output_binding);
            const auto &bytes = signature.bytes();
            return {reinterpret_cast<const char *>(bytes.data()), bytes.size()};
        }

        [[nodiscard]] const ValueTypeMetaData *reduce_checkpoint_key_schema(const NodeView &view)
        {
            const auto *collection = view.schema()->input_schema->fields()[0].type;
            if (collection->kind == TSTypeKind::TSD) { return collection->key_type(); }
            if (collection->kind == TSTypeKind::TSS) { return collection->value_type->element_type; }
            return scalar_descriptor<Int>::value_meta();
        }

        [[nodiscard]] NodeCheckpointState capture_reduce_checkpoint(
            const NodeView &view, const CaptureGraphCheckpoint &capture_graph)
        {
            const auto typed = view.as<ReduceNodeView>();
            const auto &context = *static_cast<const ReduceNodeContext *>(typed.internal_context());
            const auto &storage = *MemoryUtils::cast<const ReduceNodeStorage>(typed.internal_storage());
            if (storage.resume_candidate_plus_one != 0 || storage.has_future_combiner_schedule ||
                !storage.scheduled_combiners.empty() || storage.publication_full_reconcile ||
                storage.publication_sample_all ||
                storage.lifted_root_dirty)
            {
                throw std::invalid_argument("component checkpoint: reduce has unfinished work");
            }
            NodeCheckpointState image;
            image.endpoints.push_back(view.output(view.graph().evaluation_time()).checkpoint_forwarding());
            if (storage.publication_snapshot_active)
            {
                if (!storage.publication_snapshot) { throw std::logic_error("reduce checkpoint snapshot is missing"); }
                image.endpoints.push_back(capture_ts_checkpoint(storage.publication_snapshot->data_view()));
            }
            ListBuilder keys{ValuePlanFactory::instance().type_for(reduce_checkpoint_key_schema(view))};
            for (const auto &key : storage.dense_to_key) { keys.push_back(key.view()); }
            ListBuilder metadata{TypeRegistry::instance().scalar_type<Int>()};
            const auto append_size = [&](std::size_t size) {
                if (size > static_cast<std::size_t>(std::numeric_limits<Int>::max()))
                {
                    throw std::overflow_error("reduce checkpoint size exceeds the portable integer range");
                }
                metadata.push_back(static_cast<Int>(size));
            };
            // Image version 2 (RFC 0047): a lifted reduce stores no combiner
            // endpoints; its partial sums are recomputed on restore.
            metadata.push_back(Int{2});
            metadata.push_back(static_cast<Int>(storage.primed));
            metadata.push_back(static_cast<Int>(storage.published));
            metadata.push_back(static_cast<Int>(storage.source_handles_initialised));
            metadata.push_back(static_cast<Int>(storage.publication_snapshot_active));
            append_size(storage.leaf_capacity);
            append_size(storage.dense_to_key.size());
            for (auto slot : storage.dense_to_source_slot) { append_size(slot); }
            // The full occupancy mask preserves the exact historical tree width
            // and bounds allocation by the encoded image size on restore.
            for (std::size_t position = 0; position < storage.combiners.size(); ++position)
            {
                const bool live = combiner_live(storage, position);
                metadata.push_back(static_cast<Int>(live));
                if (!live || context.spec.lifted_kernel != nullptr) { continue; }
                const auto *entry = storage.combiners[position];
                if (!entry->graph.has_value() || entry->graph.view().failed_node().valid())
                {
                    throw std::invalid_argument("component checkpoint: reduce combiner is incomplete");
                }
                if (!entry->graph.view().started() || !capture_graph)
                {
                    throw std::invalid_argument("component checkpoint: reduce combiner has not started");
                }
                ChildGraphCheckpoint child;
                child.slot = position;
                child.key = Value{static_cast<Int>(position)};
                child.graph = capture_graph(entry->graph.view());
                image.children.push_back(std::move(child));
            }
            if (context.set_element_schema != nullptr)
            {
                if (storage.dense_to_set_leaf.size() != storage.dense_to_key.size())
                {
                    throw std::logic_error("reduce checkpoint set leaf inventory is inconsistent");
                }
                const DateTime eval_time = view.graph().evaluation_time();
                for (const auto &leaf_entry : storage.dense_to_set_leaf)
                {
                    if (!leaf_entry || !leaf_entry->source.bound())
                    {
                        throw std::logic_error("reduce checkpoint set leaf source is unbound");
                    }
                    const DateTime lmt = leaf_entry->source.view(eval_time).last_modified_time();
                    metadata.push_back(static_cast<Int>(lmt.time_since_epoch().count()));
                }
            }
            auto key_values = keys.build();
            auto meta_values = metadata.build();
            auto *schema = TypeRegistry::instance().tuple({key_values.schema(), meta_values.schema()});
            BundleBuilder tuple{ValuePlanFactory::instance().type_for(schema)};
            tuple.set(0, std::move(key_values));
            tuple.set(1, std::move(meta_values));
            image.payload = tuple.build();
            return image;
        }

        void prepare_reduce_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                       DateTime time, const PrepareGraphCheckpoint &prepare_graph)
        {
            const auto typed = view.as<ReduceNodeView>();
            const auto &context = *static_cast<const ReduceNodeContext *>(typed.internal_context());
            auto &storage = *MemoryUtils::cast<ReduceNodeStorage>(typed.internal_storage());
            if (storage.published || storage.primed || !storage.combiners.empty() || !image.payload.has_value())
            {
                throw std::invalid_argument("component checkpoint: reduce requires a fresh instance and complete image");
            }
            const auto tuple = image.payload.as_tuple();
            if (tuple.size() != 2) { throw std::invalid_argument("reduce checkpoint payload shape mismatch"); }
            const auto keys = tuple.at(0).as_list();
            const auto metadata = tuple.at(1).as_list();
            if (metadata.size() < 7 || keys.schema()->element_type != reduce_checkpoint_key_schema(view))
            {
                throw std::invalid_argument("reduce checkpoint key or metadata schema mismatch");
            }
            const auto size_at = [&](std::size_t index) -> std::size_t {
                const Int value = metadata.at(index).checked_as<Int>();
                if (value < 0 || static_cast<std::uint64_t>(value) > std::numeric_limits<std::size_t>::max())
                {
                    throw std::invalid_argument("reduce checkpoint has an invalid size");
                }
                return static_cast<std::size_t>(value);
            };
            const auto flag_at = [&](std::size_t index) {
                const auto value = size_at(index);
                if (value > 1) { throw std::invalid_argument("reduce checkpoint has an invalid flag"); }
                return value != 0;
            };
            const bool lifted  = context.spec.lifted_kernel != nullptr;
            const auto version = size_at(0);
            if (lifted && version == 1)
            {
                // A version-1 lifted image carries one endpoint per combiner
                // output; a REF locator recorded against one has no
                // counterpart in the cell layout (RFC 0047).
                throw std::invalid_argument(
                    "component checkpoint: reduce '" + std::string{view.schema()->name()} +
                    "' image version 1 predates partial-sum cells and cannot be restored; re-record the checkpoint");
            }
            if (version != 1 && version != 2)
            {
                throw std::invalid_argument("reduce checkpoint image version is unknown");
            }
            const bool is_set = context.set_element_schema != nullptr;
            const bool primed = flag_at(1), published = flag_at(2), handles = flag_at(3), snapshot = flag_at(4);
            const auto capacity = size_at(5), leaf_count = size_at(6);
            const auto internals = capacity > 1 ? capacity - 1 : 0;
            const auto set_time_count = is_set ? leaf_count : std::size_t{0};
            const auto remaining_metadata = metadata.size() - 7;
            if (leaf_count != keys.size() || leaf_count > capacity ||
                (capacity != 0 && !std::has_single_bit(capacity)) ||
                leaf_count > remaining_metadata ||
                set_time_count > remaining_metadata - leaf_count ||
                internals != remaining_metadata - leaf_count - set_time_count ||
                (!primed && leaf_count != 0) || (!published && (capacity != 0 || leaf_count != 0)) ||
                (!handles && (published || primed)) || (snapshot && !published) ||
                (lifted && published && !snapshot) || image.endpoints.size() < (snapshot ? 2U : 1U))
            {
                throw std::invalid_argument("reduce checkpoint topology is inconsistent");
            }
            auto output = view.output(time);
            output.validate_checkpoint_forwarding(image.endpoints[0]);
            storage.leaf_capacity = capacity;
            storage.dense_to_key.reserve(leaf_count);
            storage.dense_to_source_slot.reserve(leaf_count);
            storage.dense_to_source_handle.reserve(leaf_count);
            if (is_set) { storage.dense_to_set_leaf.reserve(leaf_count); }
            if (lifted) { storage.leaf_routes.reserve(leaf_count); }
            for (std::size_t leaf = 0; leaf < leaf_count; ++leaf)
            {
                const auto key = keys.at(leaf);
                const auto source_slot = size_at(7 + leaf);
                if (!storage.key_to_leaf.emplace(value_impl::graph_local_value(key), leaf).second)
                    throw std::invalid_argument("reduce checkpoint leaf key is duplicated");
                storage.dense_to_key.push_back(value_impl::graph_local_value(key));
                storage.dense_to_source_slot.push_back(source_slot);
                map_source_slot(storage, source_slot, storage.dense_to_source_slot.size() - 1);
                storage.dense_to_source_handle.emplace_back();
                if (lifted) { storage.leaf_routes.emplace_back(); }
                if (is_set)
                {
                    const Int raw_time = metadata.at(7 + leaf_count + internals + leaf).checked_as<Int>();
                    const DateTime lmt{TimeDelta{raw_time}};
                    if (lmt <= MIN_DT || lmt > time)
                    {
                        throw std::invalid_argument("reduce checkpoint set leaf time is invalid");
                    }
                    auto leaf_entry = std::make_unique<SetLeafSource>();
                    leaf_entry->key = storage.dense_to_key.back();
                    leaf_entry->source.bind(*context.set_element_schema, leaf_entry->key, lmt);
                    storage.dense_to_set_leaf.push_back(std::move(leaf_entry));
                }
            }
            std::vector<std::size_t> positions;
            for (std::size_t position = 0; position < internals; ++position)
            {
                const bool live = flag_at(7 + leaf_count + position);
                const auto left = resolve_aggregate(storage, 2 * position + 1);
                const auto right = resolve_aggregate(storage, 2 * position + 2);
                const bool needed = (position == 0 && uses_singleton_combiner(context.spec) && leaf_count == 1) ||
                    (left.kind != Aggregate::Kind::Empty && right.kind != Aggregate::Kind::Empty);
                if (live != needed) { throw std::invalid_argument("reduce checkpoint combiner topology differs"); }
                if (live) { positions.push_back(position); }
            }
            const auto owned_endpoints = snapshot ? 2U : 1U;
            if (image.endpoints.size() != owned_endpoints ||
                (lifted ? !image.children.empty() : image.children.size() != positions.size()))
            {
                throw std::invalid_argument("reduce checkpoint combiner inventory differs");
            }
            for (std::size_t i = 0; i < image.children.size(); ++i)
            {
                const auto &child = image.children[i];
                if (child.slot != positions[i] || !child.graph || !child.key.has_value() ||
                    child.key.view().checked_as<Int>() != static_cast<Int>(child.slot))
                {
                    throw std::invalid_argument("reduce checkpoint combiner identity differs");
                }
            }
            storage.initialise(context.graph_layout, lifted,
                               context.cell_binding ? context.cell_binding.ops() : nullptr);
            if (lifted)
            {
                // Cells are derived state: planned here, recomputed from the
                // restored leaves by start_restored_reduce (RFC 0047).
                std::vector<Value> cells;
                cells.reserve(internals);
                for (std::size_t position = 0; position < internals; ++position)
                {
                    cells.emplace_back(context.cell_binding);
                }
                storage.lifted_cells = std::move(cells);
                storage.lifted_live.assign(internals, 0);
                storage.lifted_valid.assign(internals, 0);
                storage.combiners.assign(internals, static_cast<CombinerEntry *>(nullptr));
                for (const auto position : positions) { storage.lifted_live[position] = 1; }
            }
            else
            {
                auto &bank = storage.combiner_banks[storage.current_bank];
                bank.reserve_to(internals);
                storage.combiners.resize(internals, nullptr);
                for (const auto position : positions)
                {
                    auto &entry = bank.construct_at(position);
                    storage.combiners[position] = &entry;
                    entry.graph = context.spec.child.graph_builder.make_nested_graph(
                        view.pointer(), bank.graph_memory(position), context.graph_layout);
                    if (context.spec.child.output_binding->kind != NestedGraphOutputBinding::Kind::ParentInput)
                    {
                        entry.output = walk_ts_path(entry.graph.view()
                            .node_at(context.spec.child.output_binding->source.node).output(time),
                            context.spec.child.output_binding->source.path).handle();
                    }
                }
                // Producers first: child inputs see restored current values, but no
                // sampled bootstrap evaluation is allowed to re-run their history.
                if (!prepare_graph && !positions.empty())
                {
                    throw std::logic_error("reduce checkpoint graph restore callback is missing");
                }
                for (std::size_t i = positions.size(); i-- > 0;)
                {
                    prepare_graph(storage.combiners[positions[i]]->graph.view(), *image.children[i].graph, time);
                }
            }
            if (snapshot)
            {
                storage.publication_snapshot.emplace(view.schema()->output_schema);
                restore_ts_checkpoint(storage.publication_snapshot->data_view(), image.endpoints[1]);
                if (lifted) { acquire_lifted_publication_route(storage); }
            }
            storage.primed = primed;
            storage.published = published;
            storage.source_handles_initialised = handles;
            storage.publication_snapshot_active = snapshot;
        }


        void restore_reduce_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                       DateTime time, const RestoreGraphCheckpoint &restore_graph)
        {
            const auto typed = view.as<ReduceNodeView>();
            const auto &context = *static_cast<const ReduceNodeContext *>(typed.internal_context());
            auto &storage = *MemoryUtils::cast<ReduceNodeStorage>(typed.internal_storage());
            auto inputs = view.input(time);
            auto collection_input = inputs.indexed_child_at(0);
            storage.collection_source = effective_output_handle(collection_input.bound_output());
            if (context.spec.has_zero)
            {
                storage.zero_source = effective_output_handle(inputs.indexed_child_at(1).bound_output());
            }
            (void)runtime_detail::refresh_reduce_captures(inputs, context.spec.has_zero ? 2 : 1,
                                                          storage.capture_sources);
            // Each saved leaf below must identify a distinct, valid input. An
            // equal live count makes that membership exhaustive as well: a
            // consistent-looking image must not silently omit an untouched key.
            if (context.collection_ops->valid_leaf_count(collection_input, storage.collection_source.view(time)) !=
                storage.dense_to_key.size())
            {
                throw std::invalid_argument("reduce checkpoint valid input membership differs");
            }
            const auto *collection_schema = collection_input.schema();
            for (std::size_t leaf = 0; leaf < storage.dense_to_key.size(); ++leaf)
            {
                const auto key = storage.dense_to_key[leaf].view();
                const auto source_slot = storage.dense_to_source_slot[leaf];
                bool direct = false;
                if (collection_schema->kind == TSTypeKind::TSD)
                {
                    auto source = storage.collection_source.view(time);
                    auto dict = source.as_dict();
                    if (source_slot >= dict.slot_capacity() || !dict.slot_live(source_slot) ||
                        !key.equals(dict.key_at_slot(source_slot)))
                        throw std::invalid_argument("reduce checkpoint leaf key and source slot disagree");
                    direct = !dict.at_slot(source_slot).forwarding();
                }
                else if (collection_schema->kind == TSTypeKind::TSS)
                {
                    auto source = storage.collection_source.view(time);
                    auto set = source.as_set();
                    if (source_slot >= set.slot_capacity() || !set.slot_live(source_slot) ||
                        !key.equals(set.at_slot(source_slot)))
                        throw std::invalid_argument("reduce checkpoint leaf key and source slot disagree");
                    direct = true;
                }
                else
                {
                    if (key.checked_as<Int>() != static_cast<Int>(source_slot))
                        throw std::invalid_argument("reduce checkpoint list leaf index disagrees");
                    auto list = collection_input.as_list();
                    direct    = !list[source_slot].bound_output().forwarding();
                }
                auto source = context.collection_ops->leaf_output(storage, collection_input,
                    storage.collection_source.view(time), leaf, Value{key}, source_slot);
                if (!source.valid())
                    throw std::invalid_argument("reduce checkpoint leaf is missing");
                record_leaf_source(storage, leaf, source, direct);
            }
            if (context.spec.lifted_kernel != nullptr)
            {
                // The snapshot is the published identity for every shape
                // (RFC 0047); the root record lets the next rebuild tell a
                // re-point from an unchanged root.
                const Aggregate root = root_aggregate(context, storage);
                TSOutputHandle  source{};
                if (storage.published && root.kind != Aggregate::Kind::Node)
                {
                    TSOutputView resolved = aggregate_output(view, context, storage, root, time,
                                                             ForwardingSourceMode::ResolveCurrentTarget);
                    if (resolved.bound())
                    {
                        resolved = resolve_forwarding_source(resolved.borrowed_ref());
                        if (resolved.bound()) { source = resolved.handle(); }
                    }
                }
                storage.lifted_root_kind           = root.kind;
                storage.lifted_root_index          = root.index;
                storage.lifted_root_recorded       = storage.published;
                storage.pending_publication_source = source;
                view.output(time).restore_checkpoint_forwarding(
                    storage.publication_snapshot_active ? storage.publication_snapshot->view(time) : TSOutputView{},
                    image.endpoints[0]);
                return;
            }
            // Fix the producer side of each chain before binding its consumer.
            for (std::size_t i = image.children.size(); i-- > 0;)
            {
                const auto &child = image.children[i];
                auto &entry = *storage.combiners[child.slot];
                bind_combiner_inputs(view, context, storage, entry,
                    resolve_aggregate(storage, 2 * child.slot + 1),
                    resolve_aggregate(storage, 2 * child.slot + 2), time, false);
                restore_graph(entry.graph.view(), *child.graph, time);
            }
            // Both direct forwarding and keyed publication keep the root
            // endpoint (T3, hgraph#1974, hgraph#1986); the keyed snapshot path
            // resolves through it on demand to track the live producer.
            auto output = view.output(time);
            TSOutputView source = storage.published
                ? aggregate_output(view, context, storage, root_aggregate(context, storage), time,
                                   ForwardingSourceMode::PreserveEndpoint)
                : TSOutputView{};
            if (storage.publication_snapshot_active)
            {
                source = adapt_keyed_publication_endpoint(output, source, time);
                storage.pending_publication_source = source.bound() ? source.handle() : TSOutputHandle{};
                TSOutputView resolved = source.bound()
                                            ? resolve_forwarding_source(source.borrowed_ref())
                                            : TSOutputView{};
                storage.pending_publication_producer = resolved.bound() ? resolved.handle() : TSOutputHandle{};
                source = (resolved.bound() && resolved.valid())
                             ? storage.publication_snapshot->view(time)
                             : TSOutputView{};
            }
            else if (output.forwarding() && source.bound())
            {
                source = adapt_keyed_publication_endpoint(output, source, time);
            }
            output.restore_checkpoint_forwarding(source, image.endpoints[0]);
        }

        void start_restored_reduce(const NodeView &view, DateTime time)
        {
            const auto typed = view.as<ReduceNodeView>();
            const auto &context = *static_cast<const ReduceNodeContext *>(typed.internal_context());
            auto &storage = *MemoryUtils::cast<ReduceNodeStorage>(typed.internal_storage());
            if (context.spec.lifted_kernel != nullptr)
            {
                // Partial sums are derived state (RFC 0047): recompute every
                // live cell from the restored leaves, deepest first, without
                // publishing — the restored snapshot already holds the root.
                if (!storage.combiners.empty())
                {
                    LiftedOperands operands = lifted_operands(view, storage, time);
                    for (std::size_t position = storage.combiners.size(); position-- > 0;)
                    {
                        if (storage.lifted_live[position] != 0)
                        {
                            evaluate_lifted_cell(context, storage, operands, position, time);
                        }
                    }
                }
                storage.lifted_root_dirty = false;
                return;
            }
            for (std::size_t position = storage.combiners.size(); position-- > 0;)
            {
                if (auto *entry = storage.combiners[position])
                {
                    const auto child = entry->graph.view();
                    if (!storage.capture_sources.empty()) { storage.observe(*entry, position); }
                    child.start(time);
                    child.as_nested().propagate_schedule();
                    if (!storage.capture_sources.empty() && child.next_scheduled_time() != MAX_DT)
                    {
                        storage.has_future_combiner_schedule = true;
                    }
                }
            }
        }

        // A combiner graph may hold a transient sink, which starts fresh. With no
        // input event and no rebuild the node scans every combiner for due work,
        // so being woken is all it needs.
        [[nodiscard]] DateTime live_reduce_schedule(const NodeView &view)
        {
            const auto typed = view.as<ReduceNodeView>();
            const auto &context = *static_cast<const ReduceNodeContext *>(typed.internal_context());
            if (context.spec.lifted_kernel != nullptr) { return MAX_DT; }
            const auto &storage = *MemoryUtils::cast<const ReduceNodeStorage>(typed.internal_storage());
            DateTime next = MAX_DT;
            for (const auto *entry : storage.combiners)
                if (entry != nullptr && entry->graph.has_value()) { next = std::min(next, entry->graph.view().next_scheduled_time()); }
            return next;
        }

        void visit_reduce_checkpoint_endpoints(const NodeView &view, const VisitCheckpointEndpoint &visit)
        {
            const auto typed = view.as<ReduceNodeView>();
            const auto &storage = *MemoryUtils::cast<ReduceNodeStorage>(typed.internal_storage());
            // Index 0 is the publication snapshot; indices 1..n are synthetic
            // TSS leaf sources (if any). A lifted reduce's partial sums are
            // cells, not outputs (RFC 0047), so nothing below the root carries
            // a reference identity.
            if (storage.publication_snapshot) { visit(0, storage.publication_snapshot->view(MIN_DT).handle()); }
            for (std::size_t leaf = 0; leaf < storage.dense_to_set_leaf.size(); ++leaf)
            {
                if (const auto &entry = storage.dense_to_set_leaf[leaf]; entry && entry->source.bound())
                {
                    visit(leaf + 1, entry->source.view(MIN_DT).handle());
                }
            }
        }

        [[nodiscard]] const NodeCheckpointOps &reduce_checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{
                .supported = true,
                .captures_output = false,
                .capture_impl = &capture_reduce_checkpoint,
                .prepare_restore_impl = &prepare_reduce_checkpoint,
                .restore_impl = &restore_reduce_checkpoint,
                .start_restored_impl = &start_restored_reduce,
                .live_schedule_impl = &live_reduce_schedule,
                .visit_endpoints_impl = &visit_reduce_checkpoint_endpoints,
                .signature_impl = &reduce_checkpoint_signature,
            };
            return ops;
        }

        void validate_reduce_node_spec(const NodeTypeMetaData &meta, const ReduceNodeSpec &spec)
        {
            if (!spec.child.output_binding.has_value())
            {
                throw std::invalid_argument("reduce_node requires a combiner output binding");
            }
            const std::size_t first_capture = spec.has_zero ? 2 : 1;
            if (meta.input_schema == nullptr || meta.input_schema->kind != TSTypeKind::TSB ||
                meta.input_schema->field_count() < first_capture)
            {
                throw std::invalid_argument(
                    "reduce_node requires input schema [ts], optional zero, then captures");
            }
            const std::size_t boundary_count = 2 + meta.input_schema->field_count() - first_capture;
            if (spec.lifted_kernel != nullptr && boundary_count != 2)
            {
                throw std::invalid_argument("reduce_node lifted combiner cannot take captured inputs");
            }
            const auto *fields = meta.input_schema->fields();
            if (fields[0].type == nullptr ||
                (fields[0].type->kind != TSTypeKind::TSD &&
                 fields[0].type->kind != TSTypeKind::TSL &&
                 fields[0].type->kind != TSTypeKind::TSS))
            {
                throw std::invalid_argument("reduce_node first input must be a TSD, TSL, or TSS");
            }
            if (fields[0].type->kind == TSTypeKind::TSS &&
                (fields[0].type->value_type == nullptr || fields[0].type->value_type->element_type == nullptr))
            {
                throw std::invalid_argument("reduce_node TSS input requires a concrete element type");
            }
            if (meta.output_schema == nullptr)
            {
                throw std::invalid_argument("reduce_node requires an output schema");
            }

            const std::size_t child_node_count = spec.child.graph_builder.node_count();
            const auto       &output_binding   = *spec.child.output_binding;
            if (!output_binding.target_path.empty())
            {
                throw std::invalid_argument("reduce_node combiner output binding must target the output root");
            }
            if (output_binding.kind == NestedGraphOutputBinding::Kind::ParentInput)
            {
                if (output_binding.parent_source_path.empty() ||
                    output_binding.parent_source_path[0] >= boundary_count)
                {
                    throw std::invalid_argument(
                        "reduce_node parent-input combiner output must select a combiner argument");
                }
                if (spec.lifted_kernel != nullptr)
                {
                    throw std::invalid_argument("reduce_node lifted combiner must publish its own output");
                }
            }
            else if (output_binding.source.node >= child_node_count)
            {
                throw std::invalid_argument("reduce_node combiner output source node is out of range");
            }

            for (const NestedGraphInputBinding &binding : spec.child.input_bindings)
            {
                if (binding.source_path.empty() || binding.source_path[0] >= boundary_count)
                {
                    throw std::invalid_argument("reduce_node combiner input source ordinal is out of range");
                }
                if (binding.target.node >= child_node_count)
                {
                    throw std::invalid_argument("reduce_node combiner input target node is out of range");
                }
            }
        }
    }  // namespace

    const void *ReduceNodeView::node_view_type_id() noexcept
    {
        static const char token{};
        return &token;
    }

    ReduceNodeView ReduceNodeView::from_node(NodeView view, const void *context)
    {
        static_cast<void>(context);
        const auto &typed_context = reduce_node_context(view);
        void       *storage = MemoryUtils::advance(view.data(), typed_context.storage_offset);
        return ReduceNodeView{std::move(view), &typed_context, storage};
    }

    const NodeView &ReduceNodeView::node() const noexcept { return view_; }

    std::size_t ReduceNodeView::leaf_count() const noexcept
    {
        return MemoryUtils::cast<ReduceNodeStorage>(storage_)->dense_to_key.size();
    }

    std::size_t ReduceNodeView::combiner_count() const noexcept
    {
        const auto &storage = *MemoryUtils::cast<ReduceNodeStorage>(storage_);
        std::size_t count   = 0;
        for (std::size_t position = 0; position < storage.combiners.size(); ++position)
        {
            if (combiner_live(storage, position)) { ++count; }
        }
        return count;
    }

    GraphView ReduceNodeView::failed_child_graph() const
    {
        const auto &storage = *MemoryUtils::cast<ReduceNodeStorage>(storage_);
        if (storage.evaluating_combiner_plus_one == 0 ||
            storage.evaluating_combiner_plus_one > storage.combiners.size()) { return {}; }
        const auto *entry = storage.combiners[storage.evaluating_combiner_plus_one - 1];
        return entry != nullptr && entry->graph.has_value()
                   ? runtime_detail::failed_child_of(view_, entry->graph.view())
                   : GraphView{};
    }

    bool ReduceNodeView::child_graphs_use_in_place_storage() const noexcept
    {
        const auto &combiners = MemoryUtils::cast<ReduceNodeStorage>(storage_)->combiners;
        for (const auto *entry : combiners)
        {
            if (entry != nullptr && entry->graph.has_value() && !entry->graph.uses_external_storage()) { return false; }
        }
        return true;
    }

    ReduceNodeView::ReduceNodeView(NodeView view, const void *context, void *storage) noexcept
        : view_(std::move(view)),
          context_(context),
          storage_(storage)
    {
    }

    NodeBuilder reduce_node(NodeTypeMetaData meta, ReduceNodeSpec spec)
    {
        validate_reduce_node_spec(meta, spec);

        if (meta.scalar_schema != nullptr)
        {
            throw std::invalid_argument("reduce_node reserves scalar configuration for its runtime context");
        }

        meta.requires_phase_runner =
            meta.requires_phase_runner || spec.child.graph_builder.requires_phase_runner();
        meta.node_kind              = NodeKind::Nested;
        meta.scalar_schema          = reduce_node_context_schema();
        meta.valid_inputs          = std::vector<std::size_t>{};
        meta.output_endpoint_schema = reduce_output_endpoint_schema(meta.output_schema);

        NodeTypeDescriptor descriptor;
        descriptor.schema = std::move(meta);

        const std::array fields{NodeStorageField{
            .name = reduce_storage_field_name,
            .plan = &MemoryUtils::plan_for<ReduceNodeStorage>(),
        }};
        // Default (before-output) placement: the node's forwarding output
        // links INTO field-held combiner outputs — the output (the link) must
        // destroy before the field (the nested_/switch_ direction).
        descriptor.storage_plan = &node_storage_plan_for(descriptor.schema, fields);

        const MemoryUtils::StorageLayout graph_layout = spec.child.graph_builder.nested_storage_layout();
        const auto *collection_schema = descriptor.schema.input_schema->fields()[0].type;
        const ReduceCollectionOps &collection_ops = reduce_collection_ops_for(*collection_schema);
        const ReducePublicationOps &publication_ops =
            reduce_publication_ops_for(*descriptor.schema.output_schema);
        const TSValueTypeMetaData *set_element_schema =
            collection_schema->kind == TSTypeKind::TSS
                ? TypeRegistry::instance().ts(collection_schema->value_type->element_type)
                : nullptr;
        // RFC 0047: the partial-sum cells hold the kernel's result value
        // type, planned once per node type.
        ValueTypeRef cell_binding{};
        if (spec.lifted_kernel != nullptr)
        {
            const auto *result_schema = spec.lifted_kernel->output_schema();
            if (result_schema == nullptr || result_schema->value_type == nullptr)
            {
                throw std::invalid_argument("reduce_node lifted combiner has no scalar result schema");
            }
            cell_binding = ValuePlanFactory::instance().type_for(result_schema->value_type);
            if (!cell_binding)
            {
                throw std::invalid_argument("reduce_node lifted combiner result type has no value plan");
            }
            // The per-evaluation cell write uses the trusted mutation re-tag;
            // prove its precondition once here for every cell of this binding.
            if (Value probe{cell_binding}; !probe.view().can_begin_mutation())
            {
                throw std::invalid_argument("reduce_node lifted combiner result type does not allow in-place mutation");
            }
        }

        descriptor.callbacks.stop            = &reduce_node_stop;
        descriptor.ops.evaluate_impl         = &reduce_evaluate_impl;
        descriptor.ops.pass_abandoned_impl   = &reduce_pass_abandoned;
        descriptor.ops.storage_metrics_impl  = &reduce_storage_metrics;
        descriptor.ops.extended_view_type_id = ReduceNodeView::node_view_type_id();
        descriptor.ops.checkpoint_ops = &reduce_checkpoint_ops();
        ReduceNodeContextPtr context = make_reduce_node_context(
            std::move(spec), descriptor.storage_plan->component(reduce_storage_field_name).offset,
            graph_layout, collection_ops, publication_ops, cell_binding, set_element_schema);
        descriptor.ops.extended_view_context = descriptor.storage_plan;
        descriptor.ops.child_graph_inspection = ChildGraphInspectionOps{
            .visit_impl = &visit_reduce_child,
        };

        static const std::byte runtime_type_id{};
        NodeBuilder builder = NodeBuilder::from_canonical_descriptor(std::move(descriptor), &runtime_type_id);
        builder.scalars(Value{std::move(context)});
        return builder;
    }
}  // namespace hgraph
