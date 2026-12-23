#include "checkpoint_signature.h"
#include <hgraph/runtime/map_node.h>
#include <hgraph/runtime/nested_bindings.h>
#include <hgraph/runtime/nested_graph_storage.h>
#include <hgraph/runtime/node_checkpoint.h>
#include <hgraph/runtime/node_error.h>
#include <hgraph/runtime/raising_node.h>
#include <hgraph/manifest/canonical.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/utils/slot_bitmap.h>
#include <hgraph/types/value/impl/graph_local_value.h>
#include <hgraph/util/scope.h>

#include "deferred_composition.h"
#include "failed_child_graph.h"
#include "mapped_child_bindings.h"
#include "mapped_key_source.h"
#include "retired_map_generation.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph
{
    namespace
    {
        constexpr std::string_view map_storage_field_name{"map"};

        struct MapNodeStorage;

        /** Stable per-entry context for the out-of-band child schedule
            observer: identifies WHICH slot became due (the nested hook only
            knows when). */
        struct MapChildScheduleContext
        {
            MapNodeStorage *storage{nullptr};
            std::size_t     slot{0};
            // The current PULL-side heap entry for this child. Repeated outer
            // input visits often observe the same future child deadline;
            // coalesce those observations instead of growing the lazy heap
            // per tick. Push-side observations remain distinct because one
            // child graph may schedule multiple internal nodes.
            DateTime pulled_when{MAX_DT};
        };

        struct MapChildSchedule
        {
            DateTime    when{MAX_DT};
            std::size_t slot{0};
            bool        pulled{false};

            [[nodiscard]] bool operator>(const MapChildSchedule &other) const noexcept
            {
                if (when != other.when) { return when > other.when; }
                if (slot != other.slot) { return slot > other.slot; }
                return pulled > other.pulled;
            }
        };

        struct MapKeyEntry
        {
            explicit MapKeyEntry(Value key_)
                : key(std::move(key_))
            {
            }

            // Declaration order is load-bearing: members destroy in reverse, and
            // the child graph's inputs are subscribed to ``key_source`` — the
            // graph (the subscriber) must tear down BEFORE the source it
            // observes (and before ``schedule_context``, which the graph's
            // installed observer points at, and before ``child_spec``).
            Value                          key{};
            runtime_detail::MappedKeySource key_source{};
            MapChildScheduleContext        schedule_context{};
            SingleNestedGraphNodeSpec      child_spec{};
            Value                          composition_state{};
            GraphValue                     graph{};
            // The parent output element's dict slot, resolved once when the
            // element is allocated and verified by key equality on use, so
            // finalising a child's output costs no hash lookup per tick.
            std::size_t                    output_slot{runtime_detail::mapped_output_slot_unknown};
        };

        /** The key-set slots named by one cycle's changed-key list. */
        struct ChangedKeySlots
        {
            SlotBitmap slots{};
            bool       any{false};

            /** One hash lookup per changed key; a key no longer in the set names no slot. */
            template <typename KeySet>
            void assign(const std::vector<Value> &keys, const KeySet &key_set)
            {
                clear();
                if (keys.empty()) { return; }
                slots.resize(key_set.slot_capacity());
                for (const Value &key : keys) { slots.set(key_set.find_slot(key.view())); }
                any = true;
            }

            /** Costs nothing on the common cycle that changed no membership. */
            void clear() noexcept
            {
                if (!any) { return; }
                slots.reset();
                any = false;
            }

            [[nodiscard]] bool test(std::size_t slot) const noexcept { return any && slots.test(slot); }
        };

        struct MapNodeStorage final : SlotObserver
        {
            MapNodeStorage() = default;

            MapNodeStorage(const MapNodeStorage &)            = delete;
            MapNodeStorage &operator=(const MapNodeStorage &) = delete;
            MapNodeStorage(MapNodeStorage &&)                 = delete;
            MapNodeStorage &operator=(MapNodeStorage &&)      = delete;

            ~MapNodeStorage() override
            {
                unsubscribe_keys_noexcept();
                destroy_entries_without_output_noexcept();
                // The banks can hold entries in each other's memory
                // (adopt_surviving_entries), so empty both before either goes.
                previous_entries.destroy_all();
            }

            // Slot ids and payload lifetime mirror the current __keys__ source:
            // logical removal stops the graph, while the source's later erase
            // callback destroys the entry in its stable slot.
            InPlaceGraphSlotStore<MapKeyEntry> entries{};
            // Source replacement may immediately reuse the same slot ids. The
            // inactive bank keeps the stopped old generation alive through the
            // replacement cycle.
            InPlaceGraphSlotStore<MapKeyEntry> previous_entries{};
            std::optional<DateTime> previous_entries_retired_at{};
            // Cached bound-output handles of the outer inputs (tsd + broadcast
            // sources). Entry input bindings are established at creation and
            // refreshed only when an upstream source re-points.
            std::vector<TSOutputHandle> outer_sources{};
            TSOutputHandle              observed_keys_source{};
            bool                        observing_keys{false};
            bool                        keys_source_cleared{false};
            bool primed{false};

            // Rebinding is required for a wholesale source repoint, or for a
            // specific key whose membership changed in a multiplexed input.
            // Retain this cycle state across a paused child evaluation.
            bool               refresh_all_bindings{false};
            // A captured failure abandoned the last pass, so this cycle's
            // deltas do not say what changed since the children were last
            // reconciled. The next pass compares whole state and rebinds.
            bool               pass_abandoned{false};
            // The kept children changed slots, so whatever named them by slot
            // was dropped and the next evaluation looks at every child.
            bool               entries_moved{false};
            bool               selective_repoint_bindings{false};
            std::vector<Value> membership_changed_keys{};
            std::vector<Value> repoint_modified_keys{};
            // The evaluation loop asks, for every candidate slot, whether that
            // child's key is in one of the lists above. Each list is resolved
            // to key-set slots once per cycle so the answer is a bit test:
            // comparing keys made a tick that adds n keys cost n * n equality
            // calls. A child's slot is its key's slot in the key set.
            ChangedKeySlots membership_changed_slots{};
            ChangedKeySlots repoint_modified_slots{};

            // A dense membership bitmap deduplicates a sparse list. Only
            // touched slots are cleared or visited on ordinary value ticks.
            // Source repoints still require all child bindings to be refreshed.
            SlotBitmap              evaluation_candidates{};
            std::vector<std::size_t> evaluation_slots{};
            std::size_t              resume_position_plus_one{0};
            // The child being evaluated. Still set after an exception, it
            // names the child that raised so a capture can report that
            // child's failing node rather than this host (hgraph#2259).
            std::size_t              evaluating_slot_plus_one{0};
            // Priority queue of (when, slot) child schedules — a min-heap
            // popped for due slots each evaluation, fed by the nested
            // out-of-band hook and the evaluation loop's future schedules.
            // Entries are LAZY: a stale (rescheduled, stopped, or removed)
            // slot pops harmlessly — the evaluation loop re-checks due-ness.
            std::vector<MapChildSchedule> child_schedule_queue{};
            // Children pushed for the parent's CURRENT cycle (a notification
            // reaching an idle child between map evaluations, e.g. every key
            // of a keyed source write). They need no ordering, only
            // membership: a bit per slot replaces a heap push and pop per
            // child per cycle, and repeated pushes for one child (several
            // inner nodes notified) collapse. Drained by the next map
            // evaluation; future deadlines keep using the heap.
            SlotBitmap due_now_slots{};
            std::vector<std::size_t> due_now_entries{};

            void clear_evaluation_slots() noexcept
            {
                for (const auto slot : evaluation_slots) { evaluation_candidates.reset(slot); }
                evaluation_slots.clear();
            }

            void clear_due_now_entries() noexcept
            {
                for (const auto slot : due_now_entries) { due_now_slots.reset(slot); }
                due_now_entries.clear();
            }

            void push_child_schedule(MapChildSchedule schedule)
            {
                child_schedule_queue.push_back(schedule);
                std::push_heap(child_schedule_queue.begin(), child_schedule_queue.end(),
                               std::greater<>{});
            }

            void mark_due_now(std::size_t slot)
            {
                if (slot >= due_now_slots.size())
                {
                    due_now_slots.resize(std::max(slot + 1, entries.slot_capacity()));
                }
                if (!due_now_slots.test(slot))
                {
                    due_now_entries.push_back(slot);
                    due_now_slots.set(slot);
                }
            }

            void clear_due_now(std::size_t slot) noexcept
            {
                due_now_slots.reset(slot);
            }

            void push_observed_child_schedule(DateTime when, bool due_now,
                                              const MapChildScheduleContext &schedule)
            {
                if (schedule.storage != this)
                {
                    return;
                }
                if (due_now)
                {
                    mark_due_now(schedule.slot);
                    return;
                }
                push_child_schedule(MapChildSchedule{when, schedule.slot, false});
            }

            void push_pulled_child_schedule(DateTime when,
                                            MapChildScheduleContext &schedule)
            {
                if (schedule.storage != this || schedule.pulled_when == when)
                {
                    return;
                }
                schedule.pulled_when = when;
                push_child_schedule(MapChildSchedule{when, schedule.slot, true});
            }

            [[nodiscard]] std::size_t active_count() const noexcept
            {
                std::size_t count = 0;
                for (std::size_t slot = 0; slot < entries.slot_capacity(); ++slot)
                {
                    const auto *entry = entries.entry_at(slot);
                    if (entry != nullptr && entry->graph.has_value() && entry->graph.view().started()) { ++count; }
                }
                return count;
            }

            [[nodiscard]] std::size_t child_graph_count() const noexcept
            {
                const auto count_bank = [](const auto &bank) {
                    std::size_t count = 0;
                    for (std::size_t slot = 0; slot < bank.slot_capacity(); ++slot)
                    {
                        const auto *entry = bank.entry_at(slot);
                        if (entry != nullptr && entry->graph.has_value()) { ++count; }
                    }
                    return count;
                };
                return count_bank(entries) + count_bank(previous_entries);
            }

            void retire_entries(DateTime evaluation_time)
            {
                if (previous_entries.has_entries())
                {
                    throw std::logic_error("map_ previous key-source generation is still occupied");
                }
                entries.swap(previous_entries);
                previous_entries_retired_at = evaluation_time;
            }

            /** Take the running children whose key is in ``keys_set`` back from
                the retired bank, each at the slot its key has there. Returns
                whether any child was kept. */
            [[nodiscard]] bool adopt_surviving_entries(const TSSDataView &keys_set)
            {
                entries.reserve_to(keys_set.slot_capacity());
                bool any = false;
                for (std::size_t slot = 0; slot < previous_entries.slot_capacity(); ++slot)
                {
                    auto *entry = previous_entries.entry_at(slot);
                    if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started()) { continue; }
                    const auto target = keys_set.find_slot(entry->key.view());
                    if (target >= keys_set.slot_capacity())
                    {
                        throw std::logic_error("map_ kept a child whose key left the key source");
                    }
                    previous_entries.move_entry_to(slot, entries, target);
                    entry->schedule_context.slot        = target;
                    entry->schedule_context.pulled_when = MAX_DT;
                    any = true;
                }
                clear_evaluation_slots();
                clear_due_now_entries();
                child_schedule_queue.clear();
                entries_moved = any;
                return any;
            }

            [[nodiscard]] MapKeyEntry *entry_at(std::size_t slot)
            {
                return entries.entry_at(slot);
            }

            [[nodiscard]] bool observe_keys_source(TSOutputHandle source)
            {
                if (source.same_as(observed_keys_source) && !keys_source_cleared) { return false; }

                unsubscribe_keys_noexcept();
                observed_keys_source = source;
                keys_source_cleared = false;
                if (source.bound())
                {
                    auto data = source.data_view();
                    auto set  = data.as_set();
                    entries.reserve_to(set.slot_capacity());
                    set.subscribe_slot_observer(this);
                    observing_keys = true;
                }
                return true;
            }

            void unsubscribe_keys_noexcept() noexcept
            {
                if (observing_keys)
                {
                    static_cast<void>(fallback_on_exception(false, [&] {
                        auto data = observed_keys_source.data_view();
                        if (data.valid()) { data.as_set().unsubscribe_slot_observer(this); }
                        return true;
                    }));
                }
                observed_keys_source.reset();
                observing_keys = false;
                keys_source_cleared = false;
            }

            void destroy_entries_without_output_noexcept() noexcept
            {
                for (std::size_t slot = 0; slot < entries.slot_capacity(); ++slot)
                {
                    auto *entry = entry_at(slot);
                    if (entry == nullptr || !entry->graph.has_value()) { continue; }
                    static_cast<void>(fallback_on_exception(false, [&] {
                        entry->graph.view().stop();
                        return true;
                    }));
                }
                entries.destroy_all();
                primed = false;
            }

            void on_capacity(std::size_t, std::size_t new_capacity) override
            {
                entries.reserve_to(new_capacity);
            }

            void on_insert(std::size_t) override {}
            // The scheduled reconciliation performs logical delete/stop while
            // the current source identity and output binding are available.
            // A forwarding source can repoint during its mutation, so acting on
            // this slot callback alone could stop an unrelated replacement key.
            void on_remove(std::size_t) override {}
            void on_erase(std::size_t slot) override { entries.destroy_at(slot); }
            // Reconciliation must stop children and publish their removals
            // before an erase callback performs destruction.
            void on_clear() override { keys_source_cleared = true; }
        };

        struct MapNodeContext
        {
            MapNodeSpec                spec{};
            runtime_detail::MappedChildAccessPlan access{};
            std::size_t                storage_offset{0};
            MemoryUtils::StorageLayout graph_layout{};
        };

        using MapNodeContextPtr = std::shared_ptr<const MapNodeContext>;

        struct SourceRepointStatus
        {
            bool mux_repointed{false};    ///< any MULTIPLEXED source re-pointed
            bool keys_repointed{false};   ///< the __keys__ source re-pointed
            bool broadcast_repointed{false};
        };

        [[nodiscard]] MapNodeContextPtr make_map_node_context(
            MapNodeSpec spec,
            runtime_detail::MappedChildAccessPlan access,
            std::size_t storage_offset,
            MemoryUtils::StorageLayout graph_layout)
        {
            return std::make_shared<MapNodeContext>(MapNodeContext{
                .spec           = std::move(spec),
                .access         = std::move(access),
                .storage_offset = storage_offset,
                .graph_layout   = graph_layout,
            });
        }

        [[nodiscard]] const ValueTypeMetaData *map_node_context_schema()
        {
            return TypeRegistry::instance().register_scalar<MapNodeContextPtr>(
                "hgraph.runtime.map_node_context");
        }

        [[nodiscard]] const MapNodeContext &map_node_context(const NodeView &view)
        {
            const ValueView scalar_context = view.scalars();
            const auto &context = scalar_context.checked_as<MapNodeContextPtr>();
            if (!context)
            {
                throw std::logic_error("map node has no runtime context");
            }
            return *context;
        }

        [[nodiscard]] const SingleNestedGraphNodeSpec &entry_child_spec(
            const MapNodeSpec &spec, const MapKeyEntry &entry) noexcept
        {
            return spec.compose ? entry.child_spec : spec.child;
        }

        [[nodiscard]] MapOutputBindingMode entry_output_binding_mode(
            const MapNodeSpec &spec, const SingleNestedGraphNodeSpec &child_spec) noexcept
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

        void visit_map_child(const void *, const NodeBuilder &owner,
                             void *visitor_context, ChildGraphVisitor visitor)
        {
            const ValueView scalar_context = owner.scalars().view();
            const auto &context = scalar_context.checked_as<MapNodeContextPtr>();
            if (!context)
            {
                throw std::logic_error("map node builder has no compiled child context");
            }
            if (context->spec.compose) { return; }
            visitor(visitor_context, ChildGraphInspectionView{
                                         .graph = &context->spec.child.graph_builder,
                                         .output_binding = context->spec.child.output_binding
                                                               ? &*context->spec.child.output_binding
                                                               : nullptr,
                                     });
        }

        [[nodiscard]] NodeStorageMetrics map_storage_metrics(
            const void *raw_context, const void *memory) noexcept
        {
            const auto &plan = *static_cast<const MemoryUtils::StoragePlan *>(raw_context);
            const auto &storage = *MemoryUtils::cast<const MapNodeStorage>(
                MemoryUtils::advance(
                    memory, plan.component(map_storage_field_name).offset));
            NodeStorageMetrics result{};
            for (const auto *bank : {&storage.entries, &storage.previous_entries})
            {
                result.nested_graph_count += bank->entry_count();
                result.nested_graph_capacity += bank->slot_capacity();
                result.nested_graph_blocks += bank->block_count();
                result.dynamic_live_bytes += bank->live_bytes();
                result.dynamic_reserved_bytes += bank->reserved_bytes();
            }
            return result;
        }

        [[nodiscard]] TSDDataView checked_dict_view(TSDataView data,
                                                    std::string_view stage,
                                                    std::size_t source_index)
        {
            if (!data.valid())
            {
                const auto *schema = data.schema();
                const auto storage_type = data.storage_type();
                const auto storage_name = storage_type.record() != nullptr
                                              ? storage_type.record()->implementation_name()
                                              : std::string_view{};
                throw std::logic_error(
                    "map_: " + std::string{stage} + " source[" +
                    std::to_string(source_index) + "] with schema '" +
                    (schema != nullptr ? std::string{schema->name()} : std::string{"<untyped>"}) +
                    "' uses storage '" +
                    (storage_name.empty() ? std::string{"<unbound>"} : std::string{storage_name}) +
                    "', not TSD storage");
            }
            return data.as_dict();
        }

        [[nodiscard]] std::optional<TSDDataMutationView> begin_map_output_mutation(
            const NodeView &view, DateTime evaluation_time)
        {
            if (!view.has_output()) { return std::nullopt; }
            auto output = view.output(evaluation_time);
            auto dict   = output.as_dict();
            return dict.begin_mutation(evaluation_time);
        }

        [[nodiscard]] std::optional<TSDDataMutationView> begin_map_error_mutation(
            const NodeView &view, DateTime evaluation_time)
        {
            if (!view.has_error_output()) { return std::nullopt; }
            auto output = view.error_output(evaluation_time);
            auto dict   = output.as_dict();
            return dict.begin_mutation(evaluation_time);
        }

        [[nodiscard]] SourceRepointStatus update_source_handles(const TSInputView &root_input,
                                                                MapNodeStorage &storage,
                                                                const std::vector<std::size_t> &multiplexed_inputs,
                                                                std::size_t keys_input_index)
        {
            const std::size_t outer_count = root_input.as_bundle().size();
            const bool        initialized = storage.outer_sources.size() == outer_count;
            storage.outer_sources.resize(outer_count);

            SourceRepointStatus status;
            for (std::size_t i = 0; i < outer_count; ++i)
            {
                TSOutputHandle current = effective_output_handle(root_input.indexed_child_at(i).bound_output());
                if (!current.same_as(storage.outer_sources[i]))
                {
                    storage.outer_sources[i] = current;
                    if (initialized)
                    {
                        const bool multiplexed =
                            std::find(multiplexed_inputs.begin(), multiplexed_inputs.end(), i) !=
                            multiplexed_inputs.end();
                        if (multiplexed) { status.mux_repointed = true; }
                        if (i == keys_input_index) { status.keys_repointed = true; }
                        else if (!multiplexed) { status.broadcast_repointed = true; }
                    }
                }
            }
            return status;
        }

        void clear_entry_output_binding(const NodeView &view, const MapNodeContext &context,
                                        const MapKeyEntry &entry, DateTime evaluation_time)
        {
            const auto &child_spec = entry_child_spec(context.spec, entry);
            if (!child_spec.output_binding.has_value()) { return; }
            runtime_detail::clear_mapped_output_element_binding(
                view, evaluation_time, entry.key.view(), context.access.output,
                entry_output_binding_mode(context.spec, child_spec),
                &const_cast<MapKeyEntry &>(entry).output_slot);
        }

        void remove_entry_at_slot(const NodeView &view, const MapNodeContext &context,
                                  MapNodeStorage &storage, TSDDataMutationView *output_mutation,
                                  TSDDataMutationView *error_mutation,
                                  std::size_t slot, DateTime evaluation_time)
        {
            auto *entry = storage.entries.entry_at(slot);
            if (entry == nullptr) { return; }

            FirstExceptionRecorder failures;
            if (entry->graph.has_value() && entry->graph.view().started()) {
                failures.capture([&] { entry->graph.view().stop(evaluation_time); });
            }
            entry->schedule_context.pulled_when = MAX_DT;
            storage.clear_due_now(slot);
            if (output_mutation != nullptr)
            {
                // Erasing the owned element stops its forwarding TSData tree.
                // Do this while the key is still published so the TSD records
                // the required removal delta; clearing a reference-bearing
                // forwarding tree first makes the element invalid and can
                // consume that transition before the key itself is erased.
                failures.capture([&] { (void)output_mutation->erase(entry->key.view()); });
            }
            else
            {
                failures.capture([&] {
                    clear_entry_output_binding(view, context, *entry, evaluation_time);
                });
            }
            if (error_mutation != nullptr && error_mutation->contains(entry->key.view()))
            {
                failures.capture([&] { (void)error_mutation->erase(entry->key.view()); });
            }
            failures.rethrow_if_any();
        }

        /** Erase published elements whose key left in an abandoned pass. The
            source may since have erased the slot, which destroyed the entry
            without publishing the removal. */
        void erase_departed_elements(TSDDataMutationView *mutation, const TSSDataView *keys_set)
        {
            if (mutation == nullptr) { return; }
            std::vector<Value> departed;
            for (const ValueView &key : mutation->keys())
            {
                if (keys_set == nullptr || !keys_set->contains(key))
                {
                    departed.push_back(value_impl::graph_local_value(key));
                }
            }
            for (const Value &key : departed) { (void)mutation->erase(key.view()); }
        }

        void remove_all_entries(const NodeView &view, const MapNodeContext &context,
                                MapNodeStorage &storage, TSDDataMutationView *output_mutation,
                                TSDDataMutationView *error_mutation,
                                DateTime evaluation_time)
        {
            FirstExceptionRecorder failures;
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
            {
                failures.capture([&] {
                    remove_entry_at_slot(view, context, storage, output_mutation, error_mutation,
                                         slot, evaluation_time);
                });
            }
            failures.rethrow_if_any();
        }

        /** Remove the children whose key ``keys_set`` does not hold. */
        void remove_departed_entries(const NodeView &view, const MapNodeContext &context, MapNodeStorage &storage,
                                     const TSSDataView &keys_set, DateTime evaluation_time)
        {
            auto output_mutation = begin_map_output_mutation(view, evaluation_time);
            auto error_mutation  = begin_map_error_mutation(view, evaluation_time);
            FirstExceptionRecorder failures;
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
            {
                const auto *entry = storage.entries.entry_at(slot);
                if (entry == nullptr || keys_set.contains(entry->key.view())) { continue; }
                failures.capture([&] {
                    remove_entry_at_slot(view, context, storage, output_mutation ? &*output_mutation : nullptr,
                                         error_mutation ? &*error_mutation : nullptr, slot, evaluation_time);
                });
            }
            failures.rethrow_if_any();
        }

        [[nodiscard]] const TSValueTypeMetaData *resolve_map_arg_source_schema(
            const NodeTypeMetaData &meta, const MapNodeSpec &spec, std::size_t arg_index)
        {
            if (arg_index >= spec.args.size()) { return nullptr; }
            const auto *input_fields = meta.input_schema->fields();
            const auto &arg = spec.args[arg_index];
            switch (arg.kind)
            {
                case MapArgSourceKind::Key:
                    return spec.key_output_schema;
                case MapArgSourceKind::Element:
                {
                    const auto *tsd_schema =
                        TypeRegistry::instance().dereference(input_fields[arg.outer_index].type);
                    if (tsd_schema == nullptr || tsd_schema->kind != TSTypeKind::TSD) { return nullptr; }
                    return tsd_schema->element_ts();
                }
                case MapArgSourceKind::OuterInput:
                    return input_fields[arg.outer_index].type;
            }
            return nullptr;
        }

        void validate_map_child_spec(const NodeTypeMetaData &meta, const MapNodeSpec &spec,
                                     const SingleNestedGraphNodeSpec &child, bool is_deferred)
        {
            const bool has_output = meta.output_schema != nullptr;
            if (child.output_binding.has_value() != has_output)
            {
                throw std::invalid_argument(
                    "map_node child output binding must be present exactly when the map has an output");
            }

            const auto resolve_arg_path = [&](std::span<const std::size_t> path) -> const TSValueTypeMetaData * {
                if (path.empty() || path[0] >= spec.args.size()) { return nullptr; }
                const TSValueTypeMetaData *root = resolve_map_arg_source_schema(meta, spec, path[0]);
                const auto suffix = path.subspan(1);
                return spec.args[path[0]].kind == MapArgSourceKind::OuterInput
                           ? runtime_detail::walk_input_source_schema_path(root, suffix)
                           : runtime_detail::walk_schema_path(root, suffix, true);
            };

            const std::size_t child_node_count = child.graph_builder.node_count();
            if (child.output_binding.has_value())
            {
                const auto &output_binding = *child.output_binding;
                if (!output_binding.target_path.empty())
                {
                    throw std::invalid_argument("map_node child output binding must target the map element root");
                }
                const TSValueTypeMetaData *expected_element =
                    is_deferred && spec.deferred_output_schema != nullptr
                        ? spec.deferred_output_schema
                        : meta.output_schema->element_ts();
                switch (output_binding.kind)
                {
                    case NestedGraphOutputBinding::Kind::ChildOutput:
                    {
                        if (output_binding.source.node >= child_node_count)
                        {
                            throw std::invalid_argument("map_node child output source node is out of range");
                        }
                        if (!output_binding.source.path.empty() &&
                            spec.output_binding_mode != MapOutputBindingMode::OutputElementForwardsToChildTerminal)
                        {
                            throw std::invalid_argument(
                                "map_node projected child output binding requires child-terminal forwarding mode");
                        }
                        if (spec.output_binding_mode == MapOutputBindingMode::OutputElementForwardsToParentSource)
                        {
                            throw std::invalid_argument(
                                "map_node child output binding cannot use parent-source forwarding mode");
                        }
                        const NodeTypeMetaData *terminal_meta =
                            child.graph_builder.nodes()[output_binding.source.node].type().schema();
                        const TSValueTypeMetaData *terminal_schema =
                            terminal_meta != nullptr
                                ? runtime_detail::walk_schema_path(
                                      terminal_meta->output_schema, output_binding.source.path, true)
                                : nullptr;
                        if (terminal_schema == nullptr)
                        {
                            throw std::invalid_argument(
                                "map_node child output binding does not resolve to an output schema");
                        }
                        if (expected_element != nullptr &&
                            !time_series_schema_equivalent(expected_element, terminal_schema) &&
                            !time_series_value_equivalent(expected_element, terminal_schema))
                        {
                            throw std::invalid_argument(
                                "map_node child output schema is incompatible with the map output element");
                        }
                        break;
                    }
                    case NestedGraphOutputBinding::Kind::ParentInput:
                    {
                        if (output_binding.parent_source_path.empty())
                        {
                            throw std::invalid_argument(
                                "map_node parent-input output binding requires a source ordinal");
                        }
                        if (output_binding.parent_source_path[0] >= spec.args.size())
                        {
                            throw std::invalid_argument(
                                "map_node parent-input output source ordinal is out of range");
                        }
                        if (is_deferred)
                        {
                            if (spec.output_binding_mode == MapOutputBindingMode::ChildTerminalWritesElement)
                            {
                                throw std::invalid_argument(
                                    "map_node parent-input output binding requires a forwarding output mode");
                            }
                        }
                        else if (spec.output_binding_mode != MapOutputBindingMode::OutputElementForwardsToParentSource)
                        {
                            throw std::invalid_argument(
                                "map_node parent-input output binding requires parent-source forwarding mode");
                        }
                        const TSValueTypeMetaData *source_schema =
                            resolve_arg_path(output_binding.parent_source_path);
                        if (source_schema == nullptr)
                        {
                            throw std::invalid_argument("map_node parent-input output source path is out of range");
                        }
                        if (expected_element != nullptr &&
                            !time_series_schema_equivalent(expected_element, source_schema) &&
                            !time_series_value_equivalent(expected_element, source_schema))
                        {
                            throw std::invalid_argument(
                                "map_node parent-input output schema is incompatible with the map output element");
                        }
                        break;
                    }
                }
            }

            for (const NestedGraphInputBinding &binding : child.input_bindings)
            {
                if (binding.source_path.empty())
                {
                    throw std::invalid_argument("map_node child input binding requires a boundary argument ordinal");
                }
                if (binding.source_path[0] >= spec.args.size())
                {
                    throw std::invalid_argument("map_node child input binding source ordinal is out of range");
                }
                if (binding.target.node >= child_node_count)
                {
                    throw std::invalid_argument("map_node child input target node is out of range");
                }
                const TSValueTypeMetaData *source_schema = resolve_arg_path(binding.source_path);
                if (source_schema == nullptr)
                {
                    throw std::invalid_argument("map_node child input binding source path is out of range");
                }
                const NodeTypeMetaData *target_meta =
                    child.graph_builder.nodes()[binding.target.node].type().schema();
                const TSValueTypeMetaData *target_schema =
                    target_meta != nullptr
                        ? runtime_detail::walk_schema_path(target_meta->input_schema, binding.target.path, false)
                        : nullptr;
                if (target_schema == nullptr)
                {
                    throw std::invalid_argument("map_node child input binding target path is out of range");
                }
                if (!graph_wiring_detail::input_accepts_output_schema(target_schema, source_schema))
                {
                    throw std::invalid_argument(
                        "map_node child input binding source schema is incompatible with target input");
                }
                if (is_deferred && !spec.deferred_input_schemas.empty())
                {
                    if (binding.source_path[0] >= spec.deferred_input_schemas.size())
                    {
                        throw std::invalid_argument(
                            "map_node child input binding source ordinal is outside its declared deferred boundary");
                    }
                    const TSValueTypeMetaData *declared_root = spec.deferred_input_schemas[binding.source_path[0]];
                    if (declared_root != nullptr)
                    {
                        const auto suffix = std::span<const std::size_t>{binding.source_path}.subspan(1);
                        const TSValueTypeMetaData *declared_source =
                            spec.args[binding.source_path[0]].kind == MapArgSourceKind::OuterInput
                                ? runtime_detail::walk_input_source_schema_path(declared_root, suffix)
                                : runtime_detail::walk_schema_path(declared_root, suffix, true);
                        if (declared_source == nullptr ||
                            !graph_wiring_detail::input_accepts_output_schema(target_schema, declared_source))
                        {
                            throw std::invalid_argument(
                                "map_node child input binding violates its declared deferred input boundary");
                        }
                    }
                }
            }
        }

        void create_entry_at_slot(const NodeView &view, const MapNodeContext &context, MapNodeStorage &storage,
                                  TSDDataMutationView *output_mutation, const TSSDataView &keys_set,
                                  std::size_t slot, DateTime evaluation_time)
        {
            const MapNodeSpec &spec     = context.spec;
            const ValueView    key_view = keys_set.at_slot(slot);
            // Normally already sized by the key set's capacity. When it is not, grow
            // geometrically: the store grows to exactly what it is asked for,
            // copying its slot table each time.
            if (slot >= storage.entries.slot_capacity())
            {
                storage.entries.reserve_to(std::max(slot + 1, storage.entries.slot_capacity() * 2));
            }
            MapKeyEntry *existing = storage.entries.entry_at(slot);
            auto &entry = existing != nullptr
                              ? *existing
                              : storage.entries.construct_at(
                                    slot, value_impl::graph_local_value(key_view));
            if (entry.graph.has_value() && entry.graph.view().started()) { return; }
            auto rollback = UnwindCleanupGuard([&] {
                clear_entry_output_binding(view, context, entry, evaluation_time);
                if (entry.graph.has_value() && entry.graph.view().started()) {
                    entry.graph.view().stop(evaluation_time);
                }
                if (output_mutation != nullptr) { (void)output_mutation->erase(entry.key.view()); }
                if (existing == nullptr) { storage.entries.destroy_at(slot); }
                else if (spec.compose) {
                    entry.graph = GraphValue{};
                    entry.child_spec = SingleNestedGraphNodeSpec{};
                    entry.composition_state = Value{};
                }
            });

            if (spec.compose)
            {
                if (entry.graph.has_value())
                {
                    entry.graph = GraphValue{};
                    entry.child_spec = SingleNestedGraphNodeSpec{};
                    entry.composition_state = Value{};
                }
                auto composed = runtime_detail::compose_deferred_child(view, spec.compose, "map");
                validate_map_child_spec(*view.schema(), spec, composed.spec, /*is_deferred=*/true);
                entry.child_spec = std::move(composed.spec);
                entry.composition_state = std::move(composed.composition_state);
                entry.graph = entry.child_spec.graph_builder.make_nested_graph(view.pointer());
            }
            else if (!entry.graph.has_value())
            {
                entry.graph = spec.child.graph_builder.make_nested_graph(
                    view.pointer(),
                    storage.entries.graph_memory(slot),
                    context.graph_layout);
            }
            if (spec.key_output_schema != nullptr)
            {
                entry.key_source.bind(*spec.key_output_schema, entry.key, evaluation_time);
            }

            // Output maps instantiate one stable parent element before binding
            // the child's terminal. Sink maps have no parent output.
            if (output_mutation != nullptr) { (void)(*output_mutation)[key_view]; }

            const auto &child_spec = entry_child_spec(spec, entry);
            const TSOutputView key_source = entry.key_source.bound()
                                                ? entry.key_source.view(evaluation_time)
                                                : TSOutputView{};
            runtime_detail::bind_mapped_child_inputs(view, entry.graph.view(), evaluation_time,
                                                     child_spec, context.access, entry.key.view(), key_source,
                                                     std::nullopt, false, true);
            runtime_detail::bind_mapped_child_output(view, entry.graph.view(), evaluation_time,
                                                     child_spec.output_binding, context.access, entry.key.view(),
                                                     key_source,
                                                     entry_output_binding_mode(spec, child_spec), false,
                                                     &entry.output_slot);
            entry.graph.view().start(evaluation_time);
            // Out-of-band child schedules (a notification or scheduler firing
            // while the child is idle between map evaluations) report into
            // the schedule queue so the input-event fast path knows the slot
            // is due (issue #175).
            entry.schedule_context = MapChildScheduleContext{&storage, slot};
            entry.graph.view().set_child_schedule_observer(
                [](void *context, DateTime when, bool due_now) {
                    auto *schedule = static_cast<MapChildScheduleContext *>(context);
                    schedule->storage->push_observed_child_schedule(when, due_now, *schedule);
                },
                &entry.schedule_context);
            schedule_sampled_input_consumers(
                entry.graph.view(), evaluation_time, child_spec.input_bindings);
            entry.graph.view().as_nested().propagate_schedule();
            rollback.release();
        }

        void create_live_key_entries(const NodeView &view, const MapNodeContext &context, MapNodeStorage &storage,
                                     TSDDataMutationView *output_mutation, const TSSDataView &keys_set,
                                     DateTime evaluation_time)
        {
            storage.entries.reserve_to(keys_set.slot_capacity());
            for (std::size_t slot = 0; slot < keys_set.slot_capacity(); ++slot)
            {
                if (keys_set.slot_live(slot))
                {
                    create_entry_at_slot(view, context, storage, output_mutation, keys_set, slot, evaluation_time);
                }
            }
        }

        [[nodiscard]] bool key_source_layout_compatible(const MapNodeStorage &storage,
                                                        const TSSDataView &keys_set)
        {
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
            {
                const MapKeyEntry *entry = storage.entries.entry_at(slot);
                if (entry == nullptr) { continue; }
                if (slot >= keys_set.slot_capacity() || !keys_set.slot_occupied(slot) ||
                    !entry->key.equals(keys_set.at_slot(slot)))
                {
                    return false;
                }
            }
            return true;
        }

        void reconcile_compatible_key_source(const NodeView &view, const MapNodeContext &context,
                                             MapNodeStorage &storage, const TSSDataView &keys_set,
                                             DateTime evaluation_time)
        {
            auto output_mutation = begin_map_output_mutation(view, evaluation_time);
            auto error_mutation  = begin_map_error_mutation(view, evaluation_time);
            auto *mutation       = output_mutation ? &*output_mutation : nullptr;
            auto *errors         = error_mutation ? &*error_mutation : nullptr;

            FirstExceptionRecorder failures;
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
            {
                if (storage.entries.entry_at(slot) == nullptr) { continue; }
                if (slot >= keys_set.slot_capacity() || !keys_set.slot_live(slot))
                {
                    failures.capture([&] {
                        remove_entry_at_slot(view, context, storage, mutation, errors,
                                             slot, evaluation_time);
                    });
                }
            }
            failures.rethrow_if_any();
            for (std::size_t slot = 0; slot < keys_set.slot_capacity(); ++slot)
            {
                if (!keys_set.slot_live(slot)) { continue; }
                const MapKeyEntry *entry = storage.entries.entry_at(slot);
                if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started())
                {
                    create_entry_at_slot(view, context, storage, mutation, keys_set,
                                         slot, evaluation_time);
                }
            }
        }

        /** The key set was sampled where it stands: every member reads as added
            and a member that left is not named (mesh.rst, hgraph#2334). Compare
            the children with the current set. A key this map already has keeps
            its child. A key whose slot was erased has lost its child already,
            and leaves its output element here. */
        void reconcile_sampled_keys(const NodeView &view, const MapNodeContext &context,
                                    MapNodeStorage &storage, const TSSDataView &keys_set,
                                    DateTime evaluation_time)
        {
            const auto erase_absent = [&](std::optional<TSDDataMutationView> mutation, const TSOutputView &output) {
                if (!mutation) { return; }
                std::vector<Value> absent;
                const auto dict = output.as_dict();
                for (const ValueView &key : dict.keys())
                {
                    if (!keys_set.contains(key)) { absent.push_back(value_impl::graph_local_value(key)); }
                }
                for (const Value &key : absent) { (void)mutation->erase(key.view()); }
            };
            reconcile_compatible_key_source(view, context, storage, keys_set, evaluation_time);
            if (view.has_output()) { erase_absent(begin_map_output_mutation(view, evaluation_time), view.output(evaluation_time)); }
            if (view.has_error_output())
            {
                erase_absent(begin_map_error_mutation(view, evaluation_time), view.error_output(evaluation_time));
            }
        }

        // Per-key lifecycle reconciliation (the cycle "setup"): re-point source handles,
        // create/remove children from the __keys__ set. Returns whether surviving children
        // need their inputs re-bound. Skipped on a pause/resume re-entry (the key set does
        // not change mid-cycle).
        [[nodiscard]] bool map_reconcile_keys(const NodeView &view, const MapNodeContext &context,
                                              MapNodeStorage &storage, DateTime evaluation_time,
                                              bool recovering)
        {
            const auto &spec       = context.spec;
            const auto  keys_index = *spec.keys_input_index;
            runtime_detail::destroy_retired_map_entries_before(
                storage.previous_entries, storage.previous_entries_retired_at, evaluation_time);
            storage.entries.bind_graph_layout(context.graph_layout);
            storage.previous_entries.bind_graph_layout(context.graph_layout);

            auto root_input = view.input(evaluation_time);
            SourceRepointStatus source_status =
                update_source_handles(root_input.borrowed_ref(), storage, spec.multiplexed_inputs, keys_index);
            bool bindings_need_refresh = recovering || source_status.mux_repointed ||
                                         source_status.broadcast_repointed;
            storage.selective_repoint_bindings = !recovering && source_status.mux_repointed &&
                                                  !source_status.broadcast_repointed;
            storage.repoint_modified_keys.clear();
            if (storage.selective_repoint_bindings)
            {
                for (const std::size_t mux_index : spec.multiplexed_inputs)
                {
                    auto mux_input = root_input.indexed_child_at(mux_index);
                    if (!mux_input.valid() || !mux_input.modified()) { continue; }
                    auto dict = mux_input.as_dict();
                    for (const ValueView &key : dict.modified_keys())
                    {
                        storage.repoint_modified_keys.push_back(
                            value_impl::graph_local_value(key));
                    }
                }
            }

            auto keys_input = root_input.indexed_child_at(keys_index);
            auto keys_source = keys_input.bound_output();
            const bool keys_handle_changed = !keys_source.handle().same_as(storage.observed_keys_source);
            const bool keys_source_replaced = keys_handle_changed || source_status.keys_repointed ||
                                              storage.keys_source_cleared;

            // Value ticks keep their stable element endpoint and must not
            // rebind every child. Only structural membership changes need a
            // per-key refresh (for example, one input of a multi-TSD map loses
            // a key while the union key set keeps that child alive).
            storage.membership_changed_keys.clear();
            for (const std::size_t mux_index : spec.multiplexed_inputs)
            {
                const TSOutputHandle &source = storage.outer_sources[mux_index];
                if (!source.bound()) { continue; }

                auto source_data = source.data_view();
                auto dict = checked_dict_view(std::move(source_data), "membership source", mux_index);
                if (!dict.modified(evaluation_time)) { continue; }

                const auto first_added_slot = dict.next_added_slot();
                const auto first_removed_slot = dict.next_removed_slot();
                if (first_added_slot == TS_DATA_NO_CHILD_ID && first_removed_slot == TS_DATA_NO_CHILD_ID) { continue; }

                // If this dictionary owns the lifecycle keys, creating a child
                // already binds it and removing a child stops it. A replacement
                // source can still require rebinding a surviving child.
                if (spec.multiplexed_inputs.size() == 1 && !source_status.mux_repointed &&
                    keys_input.valid() && (!storage.primed || (!keys_source_replaced && keys_input.modified())))
                {
                    const auto dict_keys = dict.key_set().base().storage_ref();
                    const auto map_keys = keys_input.data_view().storage_ref();
                    if (dict_keys.data() == map_keys.data() && dict_keys.type_ref() == map_keys.type_ref()) { continue; }
                }

                for (std::size_t slot = first_added_slot; slot != TS_DATA_NO_CHILD_ID;
                     slot = dict.next_added_slot(slot))
                {
                    storage.membership_changed_keys.push_back(
                        value_impl::graph_local_value(dict.key_at_slot(slot)));
                }
                if (first_removed_slot != TS_DATA_NO_CHILD_ID && dict.slot_removed(first_removed_slot))
                {
                    for (std::size_t slot = first_removed_slot; slot != TS_DATA_NO_CHILD_ID;
                         slot = dict.next_removed_slot(slot))
                    {
                        storage.membership_changed_keys.push_back(
                            value_impl::graph_local_value(dict.removed_key_at_slot(slot)));
                    }
                }
                else if (first_removed_slot != TS_DATA_NO_CHILD_ID)
                {
                    // A sampled forwarding transition owns its removed-key
                    // surface independently of the current source slots.
                    // No removed slot means the range is empty: beginning its
                    // filtered iterator would still scan every retained slot.
                    for (const ValueView &removed_key : dict.removed_keys())
                    {
                        storage.membership_changed_keys.push_back(
                            value_impl::graph_local_value(removed_key));
                    }
                }
            }

            // Explicit ``__keys__``: the TSS alone drives the lifecycle —
            // children exist exactly for its members. The multiplexed dicts
            // only feed elements; their membership changes re-bind surviving
            // entries through ``bindings_need_refresh`` above.
            bool preserve_compatible_entries = false;
            if (keys_source_replaced && storage.entries.has_entries() && keys_input.valid())
            {
                preserve_compatible_entries = key_source_layout_compatible(
                    storage, keys_input.data_view().as_set());
            }
            if (keys_source_replaced && storage.entries.has_entries() &&
                !preserve_compatible_entries)
            {
                if (keys_input.valid())
                {
                    // A key in both sources keeps its child, at the slot the new
                    // source gives it. A new child would write what it adds over
                    // the element of the old one, and lose its state
                    // (hgraph#2483).
                    const auto key_set = keys_input.data_view().as_set();
                    remove_departed_entries(view, context, storage, key_set, evaluation_time);
                    storage.unsubscribe_keys_noexcept();
                    storage.retire_entries(evaluation_time);
                    preserve_compatible_entries = storage.adopt_surviving_entries(key_set);
                }
                else
                {
                    auto output_mutation = begin_map_output_mutation(view, evaluation_time);
                    auto error_mutation  = begin_map_error_mutation(view, evaluation_time);
                    remove_all_entries(view, context, storage,
                                       output_mutation ? &*output_mutation : nullptr,
                                       error_mutation ? &*error_mutation : nullptr, evaluation_time);
                    storage.unsubscribe_keys_noexcept();
                    storage.retire_entries(evaluation_time);
                }
                storage.primed = preserve_compatible_entries;
            }
            const bool keys_observer_changed = storage.observe_keys_source(keys_source.handle());
            if (!keys_input.valid())
            {
                auto output_mutation = begin_map_output_mutation(view, evaluation_time);
                auto error_mutation  = begin_map_error_mutation(view, evaluation_time);
                remove_all_entries(view, context, storage,
                                   output_mutation ? &*output_mutation : nullptr,
                                   error_mutation ? &*error_mutation : nullptr, evaluation_time);
                storage.primed = false;
            }
            else
            {
                const auto &keys_data = keys_input.data_view();
                auto key_set = keys_data.as_set();
                storage.entries.reserve_to(key_set.slot_capacity());

                const bool rebuild = !storage.primed ||
                                     ((keys_source_replaced || keys_observer_changed) &&
                                      !preserve_compatible_entries);
                if (rebuild)
                {
                    const bool publish_initial_empty = key_set.empty() && view.has_output() &&
                                                       !view.output(evaluation_time).valid();
                    auto output_mutation = begin_map_output_mutation(view, evaluation_time);
                    auto error_mutation  = begin_map_error_mutation(view, evaluation_time);
                    auto *mutation       = output_mutation ? &*output_mutation : nullptr;
                    auto *errors         = error_mutation ? &*error_mutation : nullptr;
                    remove_all_entries(view, context, storage, mutation, errors, evaluation_time);
                    create_live_key_entries(view, context, storage, mutation, key_set, evaluation_time);
                    if (publish_initial_empty && output_mutation) { output_mutation->touch(); }
                    storage.primed = true;
                }
                else if (recovering || keys_source_replaced || keys_observer_changed)
                {
                    reconcile_compatible_key_source(view, context, storage, key_set,
                                                    evaluation_time);
                }
                else if (keys_input.delta_is_sampled_rebind())
                {
                    reconcile_sampled_keys(view, context, storage, key_set, evaluation_time);
                }
                else if (keys_input.modified())
                {
                    auto output_mutation = begin_map_output_mutation(view, evaluation_time);
                    auto error_mutation  = begin_map_error_mutation(view, evaluation_time);
                    auto *mutation       = output_mutation ? &*output_mutation : nullptr;
                    auto *errors         = error_mutation ? &*error_mutation : nullptr;

                    FirstExceptionRecorder failures;
                    for (std::size_t slot = key_set.next_removed_slot(); slot != TS_DATA_NO_CHILD_ID;
                         slot = key_set.next_removed_slot(slot))
                    {
                        failures.capture([&] {
                            remove_entry_at_slot(view, context, storage, mutation, errors,
                                                 slot, evaluation_time);
                        });
                    }
                    failures.rethrow_if_any();

                    for (std::size_t slot = key_set.next_added_slot(); slot != TS_DATA_NO_CHILD_ID;
                         slot = key_set.next_added_slot(slot))
                    {
                        create_entry_at_slot(view, context, storage, mutation, key_set, slot,
                                             evaluation_time);
                    }
                }
            }
            if (recovering)
            {
                auto output_mutation = begin_map_output_mutation(view, evaluation_time);
                auto error_mutation  = begin_map_error_mutation(view, evaluation_time);
                std::optional<TSSDataView> live_keys;
                if (keys_input.valid()) { live_keys.emplace(keys_input.data_view().as_set()); }
                for (auto *mutation : {output_mutation ? &*output_mutation : nullptr,
                                       error_mutation ? &*error_mutation : nullptr})
                {
                    erase_departed_elements(mutation, live_keys ? &*live_keys : nullptr);
                }
            }
            return bindings_need_refresh;
        }

        void add_map_evaluation_slot(MapNodeStorage &storage, std::size_t slot)
        {
            if (slot == TS_DATA_NO_CHILD_ID || storage.entry_at(slot) == nullptr) { return; }
            if (storage.evaluation_candidates.test(slot)) { return; }
            storage.evaluation_slots.push_back(slot);
            storage.evaluation_candidates.set(slot);
        }

        /** Move the current-cycle push set into the evaluation candidates. */
        void drain_due_now_slots(MapNodeStorage &storage)
        {
            for (const auto slot : storage.due_now_entries)
            {
                if (storage.due_now_slots.test(slot)) { add_map_evaluation_slot(storage, slot); }
            }
            storage.clear_due_now_entries();
        }

        /** Take the children notified while this pass was running. A child that
            has run is due in the next cycle, not now, so these have not: a
            sibling changed something they read (a key of the enclosing mesh). */
        [[nodiscard]] bool take_children_notified_in_pass(MapNodeStorage &storage)
        {
            if (storage.due_now_entries.empty()) { return false; }
            const std::size_t before = storage.evaluation_slots.size();
            for (const auto slot : storage.due_now_entries)
            {
                if (!storage.due_now_slots.test(slot) || storage.entry_at(slot) == nullptr) { continue; }
                storage.evaluation_slots.push_back(slot);
                storage.evaluation_candidates.set(slot);
            }
            storage.clear_due_now_entries();
            return storage.evaluation_slots.size() != before;
        }

        void materialize_map_evaluation_slots(MapNodeStorage &storage)
        {
            // Preserve the slot order used before sparse candidate collection.
            // Dense ticks retain linear bitmap enumeration; sparse ticks never
            // scan words belonging only to unrelated keys.
            if (storage.evaluation_slots.size() <= storage.evaluation_candidates.word_count())
            {
                std::sort(storage.evaluation_slots.begin(), storage.evaluation_slots.end());
                return;
            }
            storage.evaluation_slots.clear();
            for (std::size_t index = 0; index < storage.evaluation_candidates.word_count(); ++index)
            {
                auto word = storage.evaluation_candidates.words[index];
                while (word != 0)
                {
                    storage.evaluation_slots.push_back(index * SlotBitmap::bits_per_word + std::countr_zero(word));
                    word &= word - 1;
                }
            }
        }

        void collect_all_map_evaluation_slots(MapNodeStorage &storage)
        {
            storage.evaluation_slots.reserve(storage.entries.slot_capacity());
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
            {
                add_map_evaluation_slot(storage, slot);
            }
        }

        void prepare_map_evaluation_slots(const NodeView &view, const MapNodeContext &context,
                                          MapNodeStorage &storage, DateTime evaluation_time,
                                          bool was_primed)
        {
            // A completed pass clears its candidates and a paused one resumes
            // without preparing, so candidates left here belong to a pass an
            // exception interrupted. Keep them: that pass drained their due
            // queue entries, and a child it never reached has its later
            // deadline only in the graph (hgraph#2252). A kept slot whose
            // child is not due is only re-queued at its deadline.
            storage.evaluation_candidates.resize(storage.entries.slot_capacity());
            storage.resume_position_plus_one = 0;

            auto root_input = view.input(evaluation_time);
            auto keys_input = root_input.indexed_child_at(*context.spec.keys_input_index);
            bool full_scan = storage.refresh_all_bindings || !was_primed || storage.entries_moved;

            for (const auto &arg : context.access.args)
            {
                if (arg.source.kind != MapArgSourceKind::OuterInput) { continue; }
                auto input = root_input.indexed_child_at(arg.source.outer_index);
                if (input.modified())
                {
                    if (arg.refreshes_projected_children)
                    {
                        // A structured forwarding boundary can keep its root
                        // handle while a REF resolution changes the projected
                        // field endpoints. Existing children must follow those
                        // new leaf routes before they evaluate.
                        storage.refresh_all_bindings = true;
                        full_scan = true;
                    }
                }
            }

            storage.membership_changed_slots.clear();
            storage.repoint_modified_slots.clear();
            if (keys_input.valid())
            {
                const auto &keys_data = keys_input.data_view();
                auto keys = keys_data.as_set();
                const void *keys_storage = keys.base().storage_ref().data();
                storage.membership_changed_slots.assign(storage.membership_changed_keys, keys);
                storage.repoint_modified_slots.assign(storage.repoint_modified_keys, keys);
                if (keys_input.modified())
                {
                    for (std::size_t slot = keys.next_added_slot(); slot != TS_DATA_NO_CHILD_ID;
                         slot = keys.next_added_slot(slot))
                    {
                        add_map_evaluation_slot(storage, slot);
                    }
                }

                for (const std::size_t mux_index : context.spec.multiplexed_inputs)
                {
                    const TSOutputHandle &source = storage.outer_sources[mux_index];
                    if (!source.bound()) { continue; }
                    auto source_data = source.data_view();
                    auto dict = checked_dict_view(std::move(source_data), "modified source", mux_index);
                    if (!dict.modified(evaluation_time)) { continue; }
                    const bool shares_key_slots =
                        dict.key_set().base().storage_ref().data() == keys_storage;

                    for (std::size_t source_slot = dict.next_modified_slot();
                         source_slot != TS_DATA_NO_CHILD_ID;
                         source_slot = dict.next_modified_slot(source_slot))
                    {
                        add_map_evaluation_slot(
                            storage,
                            shares_key_slots ? source_slot : keys.find_slot(dict.key_at_slot(source_slot)));
                    }
                }

                for (const Value &key : storage.membership_changed_keys)
                {
                    add_map_evaluation_slot(storage, keys.find_slot(key.view()));
                }
            }

            // Children pushed for this cycle while idle (the keyed-source
            // broadcast case) are a bit set, not heap entries.
            drain_due_now_slots(storage);

            // Children DUE by their own internal schedules (a service
            // response delivery, a scheduler alarm) pop from the schedule
            // queue — the fast path must not starve them when an outer tick
            // coincides with the wake-up cycle (issue #175: a request-reply
            // response dropped when a new key arrived in the delivery
            // cycle). Stale entries pop harmlessly: the evaluation loop
            // re-checks each child's due-ness.
            while (!storage.child_schedule_queue.empty() &&
                   storage.child_schedule_queue.front().when <= evaluation_time)
            {
                std::pop_heap(storage.child_schedule_queue.begin(),
                              storage.child_schedule_queue.end(), std::greater<>{});
                const MapChildSchedule schedule =
                    storage.child_schedule_queue.back();
                storage.child_schedule_queue.pop_back();
                auto *entry = storage.entry_at(schedule.slot);
                if (entry == nullptr)
                {
                    continue;
                }
                if (schedule.pulled)
                {
                    if (entry->schedule_context.pulled_when != schedule.when)
                    {
                        continue;
                    }
                    entry->schedule_context.pulled_when = MAX_DT;
                }
                add_map_evaluation_slot(storage, schedule.slot);
            }

            // Every existing child reports its out-of-band schedule with its
            // slot identity. Broadcast ticks and independent child timers use
            // that same path; they do not require polling idle children.
            if (full_scan)
            {
                collect_all_map_evaluation_slots(storage);
            }
            materialize_map_evaluation_slots(storage);
        }

        void write_map_error(const NodeView &view, const NodeView &failed_node,
                             const ValueView &key, DateTime evaluation_time,
                             std::string error_msg)
        {
            const NodeTypeMetaData *schema = view.schema();
            const ErrorCaptureOptions options = schema != nullptr ? schema->error_capture : ErrorCaptureOptions{};
            NodeErrorFields fields = capture_node_error(
                failed_node.valid() ? failed_node : view, evaluation_time, std::move(error_msg), options);

            Value error_value = make_node_error_value(fields);
            auto  output      = view.error_output(evaluation_time);
            auto  error_dict  = output.as_dict();
            auto  errors      = error_dict.begin_mutation(evaluation_time);
            auto  child       = errors[key];
            auto  mutation    = child.begin_mutation(evaluation_time);
            (void)mutation.move_value_from(std::move(error_value));
        }

        /** Bind the running child at ``slot`` again when a source it reads moved. */
        void refresh_child_bindings(const NodeView &view, const MapNodeContext &context, MapNodeStorage &storage,
                                    std::size_t slot, DateTime evaluation_time)
        {
            const bool membership_changed = storage.membership_changed_slots.test(slot);
            if (!storage.refresh_all_bindings && !membership_changed) { return; }
            auto *entry = storage.entry_at(slot);
            if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started()) { return; }

            auto        child      = entry->graph.view();
            const auto &child_spec = entry_child_spec(context.spec, *entry);
            const bool silent_repoint = storage.selective_repoint_bindings && !membership_changed &&
                                        !storage.repoint_modified_slots.test(slot);
            const TSOutputView key_source = entry->key_source.bound() ? entry->key_source.view(evaluation_time)
                                                                      : TSOutputView{};
            runtime_detail::bind_mapped_child_inputs(view, child, evaluation_time, child_spec, context.access,
                                                     entry->key.view(), key_source, std::nullopt, silent_repoint);
            runtime_detail::bind_mapped_child_output(view, child, evaluation_time, child_spec.output_binding,
                                                     context.access, entry->key.view(), key_source,
                                                     entry_output_binding_mode(context.spec, child_spec),
                                                     silent_repoint);
        }

        // Evaluates the keyed children, supporting pause/resume: a child that pauses (a
        // mesh nested in the child needs a sibling) propagates the pause — we save the slot
        // cursor and return false so the enclosing mesh resolves the dependency and
        // re-evaluates us. On resume the key reconciliation is skipped and the loop
        // continues from the saved slot; completion resets the cursor.
        bool map_evaluate_impl(const void *, const NodeView &view, DateTime evaluation_time)
        {
            if (!view.started()) { return true; }

            auto        map_view = view.as<MapNodeView>();
            const auto &context  = *static_cast<const MapNodeContext *>(map_view.internal_context());
            auto       &storage  = *MemoryUtils::cast<MapNodeStorage>(map_view.internal_storage());
            const auto &spec     = context.spec;

            const bool resuming = storage.resume_position_plus_one != 0;
            if (!resuming)
            {
                const bool was_primed = storage.primed;
                storage.refresh_all_bindings =
                    map_reconcile_keys(view, context, storage, evaluation_time,
                                       std::exchange(storage.pass_abandoned, false));
                prepare_map_evaluation_slots(view, context, storage, evaluation_time, was_primed);
                if (storage.entries_moved)
                {
                    // A new child is bound when it is created. Bind the kept
                    // ones before any child runs too, so that one that raises
                    // leaves no other on the old source.
                    for (const auto slot : storage.evaluation_slots)
                    {
                        refresh_child_bindings(view, context, storage, slot, evaluation_time);
                    }
                    storage.refresh_all_bindings = false;
                    storage.membership_changed_slots.clear();
                    storage.entries_moved = false;
                }
            }
            const bool captures_errors = view.has_error_output() && view.schema() != nullptr &&
                                         view.schema()->captures_errors;

            // Due children write their TSD elements directly via their terminal forwarding
            // outputs (no post-evaluation collection). A child evaluation propagates its own
            // next scheduled time back to this node; unevaluated children pull theirs up.
            const std::size_t start_position = resuming ? storage.resume_position_plus_one - 1 : 0;
            for (std::size_t position = start_position;
                 position < storage.evaluation_slots.size() || take_children_notified_in_pass(storage); ++position)
            {
                const std::size_t slot = storage.evaluation_slots[position];
                auto *entry = storage.entry_at(slot);
                if (entry == nullptr || !entry->graph.has_value()) { continue; }

                auto child = entry->graph.view();
                // A removed key's child is stopped but its entry (and any
                // schedule enqueued before the stop) lingers this cycle —
                // stopped children never evaluate.
                if (!child.started()) { continue; }
                const auto &child_spec = entry_child_spec(spec, *entry);
                refresh_child_bindings(view, context, storage, slot, evaluation_time);

                const bool resume_this = resuming && position == start_position;
                if (child.next_scheduled_time() <= evaluation_time || resume_this)
                {
                    storage.evaluating_slot_plus_one = slot + 1;
                    const bool completed = captures_errors
                                               ? fallback_on_exception(
                                                     true,
                                                     [&] { return child.evaluate(evaluation_time); },
                                                     [&](const char *error) {
                                                         NodeView failed = raising_node(child.failed_node(), evaluation_time);
                                                         write_map_error(view, failed, entry->key.view(),
                                                                         evaluation_time, error);
                                                         // Rebuild the schedule, including nodes the failed scan did not reach.
                                                         child.finish_failed_evaluation();
                                                         child.as_nested().propagate_schedule();
                                                     })
                                               : child.evaluate(evaluation_time);
                    storage.evaluating_slot_plus_one = 0;
                    if (!completed)
                    {
                        storage.resume_position_plus_one = position + 1;
                        return false;
                    }
                    runtime_detail::finalize_mapped_child_output(
                        view, evaluation_time, child_spec.output_binding,
                        context.access.output,
                        entry->key.view(), &entry->output_slot);
                }
                if (const DateTime next = child.next_scheduled_time(); next != MAX_DT && next > evaluation_time)
                {
                    // The PULL half: schedules created while the map drove
                    // the child land in the queue here; the out-of-band
                    // observer covers schedules arriving between map
                    // evaluations.
                    storage.push_pulled_child_schedule(
                        next, entry->schedule_context);
                }
                else
                {
                    // Invalidate a lazy entry when the child consumed or
                    // cancelled its previous deadline.
                    entry->schedule_context.pulled_when = MAX_DT;
                }
            }
            storage.resume_position_plus_one = 0;
            storage.clear_evaluation_slots();
            storage.refresh_all_bindings = false;
            storage.selective_repoint_bindings = false;
            storage.membership_changed_keys.clear();
            storage.repoint_modified_keys.clear();
            storage.membership_changed_slots.clear();
            storage.repoint_modified_slots.clear();
            // Current-cycle observer callbacks can enqueue a due entry after
            // the queue was drained at the start of this evaluation (for
            // example while a newly created child samples a valid config
            // input). Do not let that stale minimum replace the future
            // deadline propagated by the child. The same applies to the
            // due-now bit set: bits raised during this evaluation name
            // children that already ran (or were created) this cycle.
            storage.clear_due_now_entries();
            while (!storage.child_schedule_queue.empty() &&
                   storage.child_schedule_queue.front().when <= evaluation_time)
            {
                std::pop_heap(storage.child_schedule_queue.begin(),
                              storage.child_schedule_queue.end(), std::greater<>{});
                const MapChildSchedule schedule =
                    storage.child_schedule_queue.back();
                storage.child_schedule_queue.pop_back();
                if (schedule.pulled)
                {
                    auto *entry = storage.entry_at(schedule.slot);
                    if (entry != nullptr &&
                        entry->schedule_context.pulled_when == schedule.when)
                    {
                        entry->schedule_context.pulled_when = MAX_DT;
                    }
                }
            }
            return true;
        }

        void map_pass_abandoned(const NodeView &view) noexcept
        {
            auto &storage = *MemoryUtils::cast<MapNodeStorage>(view.as<MapNodeView>().internal_storage());
            storage.pass_abandoned = true;
            // A paused pass will not be resumed: its cycle is over.
            storage.resume_position_plus_one = 0;
        }

        void map_node_stop(const NodeView &view, DateTime evaluation_time)
        {
            auto  map_view = view.as<MapNodeView>();
            auto &storage  = *MemoryUtils::cast<MapNodeStorage>(map_view.internal_storage());

            const auto &context  = *static_cast<const MapNodeContext *>(map_view.internal_context());
            // Graph shutdown is not a logical key removal and must not
            // publish erases. The terminal output may already have been
            // detached by its owning service or parent graph.
            FirstExceptionRecorder failures;
            failures.capture([&] {
                remove_all_entries(view, context, storage, nullptr, nullptr, evaluation_time);
            });
            storage.unsubscribe_keys_noexcept();
            storage.primed = false;
            storage.pass_abandoned = false;
            storage.refresh_all_bindings = false;
            storage.entries_moved = false;
            storage.selective_repoint_bindings = false;
            storage.membership_changed_keys.clear();
            storage.repoint_modified_keys.clear();
            storage.membership_changed_slots.clear();
            storage.repoint_modified_slots.clear();
            storage.clear_evaluation_slots();
            storage.resume_position_plus_one = 0;
            storage.child_schedule_queue.clear();
            storage.clear_due_now_entries();
            failures.rethrow_if_any();
        }

        void validate_map_checkpoint_mode(const MapNodeContext &context)
        {
            if (context.spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement)
            {
                throw std::invalid_argument(
                    "component checkpoint: map forwarding outputs require reference recovery support");
            }
            if (context.spec.compose && context.spec.checkpoint_signature.empty())
            {
                throw std::invalid_argument(
                    "component checkpoint: deferred map requires a stable checkpoint_signature");
            }
        }

        [[nodiscard]] std::string map_checkpoint_signature(const NodeBuilder &builder)
        {
            const auto scalar_context = builder.scalars().view();
            const auto &context = scalar_context.checked_as<MapNodeContextPtr>();
            if (!context) { throw std::logic_error("component checkpoint: map has no child plan"); }
            validate_map_checkpoint_mode(*context);
            const auto &spec = context->spec;
            manifest::CanonicalWriter signature;
            signature.varint(2); // Version 2 includes deferred per-key composition identity.
            signature.varint(static_cast<std::uint8_t>(spec.output_binding_mode));
            signature.varint(spec.keys_input_index.has_value());
            if (spec.keys_input_index) { signature.varint(*spec.keys_input_index); }
            signature.varint(spec.key_output_schema != nullptr);
            signature.varint(spec.args.size());
            for (const auto &arg : spec.args)
            {
                signature.varint(static_cast<std::uint8_t>(arg.kind));
                signature.varint(arg.outer_index);
            }
            signature.varint(spec.multiplexed_inputs.size());
            for (auto index : spec.multiplexed_inputs) { signature.varint(index); }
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

        struct MapCheckpointMembership
        {
            bool primed{false};
            std::size_t source_capacity{0};
            std::vector<std::size_t> free_slots{};
            std::vector<Value> composition_states{};
        };

        [[nodiscard]] MapCheckpointMembership decode_map_membership_value(
            const ValueView &membership_value, const NodeCheckpointState &image)
        {
            if (!membership_value.has_value() || !membership_value.is_list())
                throw std::invalid_argument("component checkpoint: map image has invalid membership state");
            const auto metadata = membership_value.as_list();
            if (metadata.size() < 4 ||
                metadata.at(0).schema() != scalar_descriptor<Int>::value_meta() ||
                metadata.at(0).checked_as<Int>() != 1)
                throw std::invalid_argument("component checkpoint: map membership metadata differs");
            const auto size_at = [&](std::size_t index) -> std::size_t {
                const auto value = metadata.at(index).checked_as<Int>();
                if (value < 0 || static_cast<std::uint64_t>(value) > std::numeric_limits<std::size_t>::max())
                    throw std::invalid_argument("component checkpoint: map membership has an invalid size");
                return static_cast<std::size_t>(value);
            };
            const auto primed = size_at(1);
            const auto capacity = size_at(2);
            const auto free_count = size_at(3);
            if (primed > 1 || free_count != metadata.size() - 4 || capacity < image.children.size() ||
                free_count != capacity - image.children.size() || (!primed && capacity != 0))
                throw std::invalid_argument("component checkpoint: map membership partition differs");

            // Capacity is bounded by the encoded partition before any slot bank
            // allocation. A lone corrupt child ordinal cannot request an
            // arbitrarily large graph-memory block.
            MapCheckpointMembership result{primed != 0, capacity, {}, {}};
            result.free_slots.reserve(free_count);
            std::vector<bool> occupied(capacity, false);
            for (const auto &child : image.children)
            {
                if (child.slot >= capacity || occupied[child.slot])
                    throw std::invalid_argument("component checkpoint: map child slot or key is inconsistent");
                occupied[child.slot] = true;
            }
            for (std::size_t i = 0; i < free_count; ++i)
            {
                const auto slot = size_at(4 + i);
                if (slot >= capacity || occupied[slot])
                    throw std::invalid_argument("component checkpoint: map free-slot partition differs");
                occupied[slot] = true;
                result.free_slots.push_back(slot);
            }
            return result;
        }

        [[nodiscard]] MapCheckpointMembership decode_map_membership(
            const NodeCheckpointState &image, bool deferred)
        {
            if (!image.payload.has_value() || !image.endpoints.empty())
                throw std::invalid_argument("component checkpoint: map image has invalid membership state");
            if (deferred)
            {
                auto decoded = runtime_detail::decode_deferred_map_payload(
                    image.payload, image.children.size(), "map");
                auto result = decode_map_membership_value(decoded.membership.view(), image);
                result.composition_states = std::move(decoded.composition_states);
                return result;
            }
            return decode_map_membership_value(image.payload.view(), image);
        }

        [[nodiscard]] NodeCheckpointState capture_map_checkpoint(
            const NodeView &view, const CaptureGraphCheckpoint &capture_graph)
        {
            const auto &context = map_node_context(view);
            validate_map_checkpoint_mode(context);
            const auto typed = view.as<MapNodeView>();
            const auto &storage = *MemoryUtils::cast<const MapNodeStorage>(typed.internal_storage());
            if (storage.resume_position_plus_one != 0)
            {
                throw std::logic_error("component checkpoint: map has an incomplete child evaluation");
            }

            NodeCheckpointState result;
            std::vector<Value> composition_states;
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
            {
                const MapKeyEntry *entry = storage.entries.entry_at(slot);
                // Removal already stopped the child. Pending erase carries
                // no future semantic state and is normalized away at the cut.
                if (entry == nullptr || !entry->graph.has_value() || !entry->graph.view().started())
                {
                    continue;
                }
                if (entry->graph.view().failed_node().valid())
                {
                    throw std::logic_error("component checkpoint: map child has a failed evaluation");
                }
                if (!capture_graph)
                {
                    throw std::logic_error("component checkpoint: map requires a child graph capture callback");
                }
                ChildGraphCheckpoint child;
                child.slot = slot;
                child.key = Value{entry->key.view()};
                if (entry->key_source.bound())
                {
                    child.key_last_modified_time =
                        entry->key_source.view(view.graph().evaluation_time()).last_modified_time();
                }
                child.graph = capture_graph(entry->graph.view());
                if (!child.graph)
                {
                    throw std::logic_error("component checkpoint: map child capture returned an empty image");
                }
                result.children.push_back(std::move(child));
                if (context.spec.compose)
                {
                    composition_states.push_back(Value{entry->composition_state.view()});
                }
            }
            MapCheckpointMembership membership;
            membership.primed = storage.primed;
            if (storage.primed)
            {
                const auto input = view.input(view.graph().evaluation_time());
                const auto keys_input = input.indexed_child_at(*context.spec.keys_input_index);
                const auto keys = keys_input.as_set();
                membership.source_capacity = keys.slot_capacity();
                // This inventory bounds and validates the map's slot bank.
                // The owning source checkpoint restores its allocator's exact
                // free-stack order; the map only records the inactive slots.
                for (std::size_t slot = 0; slot < membership.source_capacity; ++slot)
                    if (!keys.slot_live(slot)) { membership.free_slots.push_back(slot); }
            }
            ListBuilder metadata{TypeRegistry::instance().scalar_type<Int>()};
            const auto append_size = [&](std::size_t size) {
                if (size > static_cast<std::size_t>(std::numeric_limits<Int>::max()))
                    throw std::overflow_error("component checkpoint: map membership exceeds the portable size range");
                metadata.push_back(static_cast<Int>(size));
            };
            metadata.push_back(Int{1});
            metadata.push_back(static_cast<Int>(membership.primed));
            append_size(membership.source_capacity);
            append_size(membership.free_slots.size());
            for (const auto slot : membership.free_slots) { append_size(slot); }
            Value membership_payload = metadata.build();
            result.payload = context.spec.compose
                                 ? runtime_detail::encode_deferred_map_payload(
                                       std::move(membership_payload), std::move(composition_states))
                                 : std::move(membership_payload);
            static_cast<void>(decode_map_membership(result, static_cast<bool>(context.spec.compose)));
            return result;
        }

        void prepare_map_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                    DateTime time, const PrepareGraphCheckpoint &prepare_graph)
        {
            const auto &context = map_node_context(view);
            validate_map_checkpoint_mode(context);
            auto &storage = *MemoryUtils::cast<MapNodeStorage>(view.as<MapNodeView>().internal_storage());
            if (storage.entries.has_entries() || storage.previous_entries.has_entries() || storage.primed)
                throw std::logic_error("component checkpoint: map restore requires a fresh instance");
            const auto membership = decode_map_membership(image, static_cast<bool>(context.spec.compose));
            if (!image.children.empty() && !prepare_graph)
                throw std::logic_error("component checkpoint: map requires child preparation");
            for (const auto &child : image.children)
            {
                if (!child.key.has_value() || !child.graph ||
                    (context.spec.key_output_schema != nullptr && child.key_last_modified_time == MIN_DT))
                    throw std::invalid_argument("component checkpoint: map child slot or key is inconsistent");
            }
            storage.entries.bind_graph_layout(context.graph_layout);
            storage.previous_entries.bind_graph_layout(context.graph_layout);
            storage.entries.reserve_to(membership.source_capacity);
            // Materialize every sibling before recursively importing any child.
            // Input aliases may still depend on references awaiting global fixup.
            for (std::size_t index = 0; index < image.children.size(); ++index)
            {
                const auto &child = image.children[index];
                if (storage.entries.entry_at(child.slot) != nullptr)
                    throw std::invalid_argument("component checkpoint: duplicated map child slot");
                std::optional<runtime_detail::DeferredCompositionResult> composed;
                if (context.spec.compose)
                {
                    composed = runtime_detail::compose_deferred_child(
                        view, context.spec.compose, "map", &membership.composition_states[index]);
                    validate_map_child_spec(*view.schema(), context.spec, composed->spec, /*is_deferred=*/true);
                    runtime_detail::apply_deferred_prepared_entries(view, composed->spec);
                }
                auto &entry = storage.entries.construct_at(child.slot, value_impl::graph_local_value(child.key.view()));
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
                if (context.spec.key_output_schema != nullptr)
                    entry.key_source.bind(*context.spec.key_output_schema, entry.key, child.key_last_modified_time);
                const auto &child_spec = entry_child_spec(context.spec, entry);
                const auto key_source = entry.key_source.bound() ? entry.key_source.view(time) : TSOutputView{};
                runtime_detail::bind_mapped_child_output(
                    view, entry.graph.view(), time, child_spec.output_binding,
                    context.access, entry.key.view(), key_source,
                    entry_output_binding_mode(context.spec, child_spec), true);
                entry.schedule_context = MapChildScheduleContext{&storage, child.slot};
                entry.graph.view().set_child_schedule_observer(
                    [](void *raw, DateTime when, bool due_now) {
                        auto &schedule = *static_cast<MapChildScheduleContext *>(raw);
                        schedule.storage->push_observed_child_schedule(when, due_now, schedule);
                    }, &entry.schedule_context);
            }
            for (const auto &child : image.children)
                prepare_graph(storage.entries.entry_at(child.slot)->graph.view(), *child.graph, time);
            storage.primed = membership.primed;
        }

        void restore_map_checkpoint(const NodeView &view, const NodeCheckpointState &image,
                                    DateTime time, const RestoreGraphCheckpoint &restore_graph)
        {
            const auto &context = map_node_context(view);
            auto &storage = *MemoryUtils::cast<MapNodeStorage>(view.as<MapNodeView>().internal_storage());
            if (!storage.primed) { return; }
            auto root_input = view.input(time);
            auto keys_input = root_input.indexed_child_at(*context.spec.keys_input_index);
            if (!keys_input.valid())
                throw std::invalid_argument("component checkpoint: restored map key set is invalid");
            auto keys = keys_input.as_set();
            const auto membership = decode_map_membership(image, static_cast<bool>(context.spec.compose));
            if (keys.size() != image.children.size() || keys.slot_capacity() != membership.source_capacity)
                throw std::invalid_argument("component checkpoint: map membership does not match child images");
            for (const auto &child : image.children)
            {
                if (child.slot >= keys.slot_capacity() || !keys.slot_live(child.slot) ||
                    !child.key.equals(keys.at_slot(child.slot)))
                    throw std::invalid_argument("component checkpoint: map child slot or key is inconsistent");
                if (view.has_output())
                {
                    auto output = view.output(time);
                    if (!output.as_dict().contains(child.key.view()))
                        throw std::invalid_argument("component checkpoint: map output is missing a restored key");
                }
            }
            static_cast<void>(update_source_handles(root_input.borrowed_ref(), storage,
                context.spec.multiplexed_inputs, *context.spec.keys_input_index));
            static_cast<void>(storage.observe_keys_source(keys_input.bound_output().handle()));
            storage.entries.reserve_to(keys.slot_capacity());
            for (const auto &child : image.children)
            {
                auto &entry = *storage.entries.entry_at(child.slot);
                const auto &child_spec = entry_child_spec(context.spec, entry);
                const auto key_source = entry.key_source.bound() ? entry.key_source.view(time) : TSOutputView{};
                runtime_detail::bind_mapped_child_inputs(view, entry.graph.view(), time,
                    child_spec, context.access, entry.key.view(), key_source, std::nullopt, true, false);
                restore_graph(entry.graph.view(), *child.graph, time);
            }
        }

        void start_restored_map(const NodeView &view, DateTime time)
        {
            auto &storage = *MemoryUtils::cast<MapNodeStorage>(view.as<MapNodeView>().internal_storage());
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
                if (auto *entry = storage.entries.entry_at(slot); entry != nullptr && entry->graph.has_value())
                    entry->graph.view().start(time);
            storage.child_schedule_queue.clear();
            storage.clear_due_now_entries();
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
            {
                auto *entry = storage.entries.entry_at(slot);
                if (entry == nullptr || !entry->graph.has_value()) { continue; }
                // ``>=``: a child restored only in part (RFC 0039) starts its
                // other nodes fresh, and one of those may be due at the start.
                const auto next = entry->graph.view().next_scheduled_time();
                entry->graph.view().as_nested().propagate_schedule();
                if (next != MAX_DT && next >= time)
                    storage.push_pulled_child_schedule(next, entry->schedule_context);
            }
        }

        [[nodiscard]] DateTime live_map_schedule(const NodeView &view)
        {
            // Future child deadlines live in the heap. Due-now bits are not
            // a schedule of their own: the nested push that raised one also
            // scheduled this node in the graph table for that cycle, and the
            // bits are drained (or dropped) by the next evaluation.
            const auto &storage = *MemoryUtils::cast<MapNodeStorage>(view.as<MapNodeView>().internal_storage());
            return storage.child_schedule_queue.empty() ? MAX_DT : storage.child_schedule_queue.front().when;
        }

        void visit_map_checkpoint_endpoints(const NodeView &view, const VisitCheckpointEndpoint &visit)
        {
            const auto &storage = *MemoryUtils::cast<MapNodeStorage>(view.as<MapNodeView>().internal_storage());
            for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
                if (const auto *entry = storage.entries.entry_at(slot); entry != nullptr && entry->key_source.bound())
                    visit(slot, entry->key_source.view(MIN_DT).handle());
        }

        [[nodiscard]] const NodeCheckpointOps &map_checkpoint_ops() noexcept
        {
            static const NodeCheckpointOps ops{
                .supported = true,
                .captures_output = true,
                .capture_impl = &capture_map_checkpoint,
                .prepare_restore_impl = &prepare_map_checkpoint,
                .restore_impl = &restore_map_checkpoint,
                .start_restored_impl = &start_restored_map,
                .live_schedule_impl = &live_map_schedule,
                .visit_endpoints_impl = &visit_map_checkpoint_endpoints,
                .signature_impl = &map_checkpoint_signature,
            };
            return ops;
        }

        void validate_map_node_spec(const NodeTypeMetaData &meta, const MapNodeSpec &spec)
        {
            if (spec.deferred && !spec.compose)
            {
                throw std::invalid_argument("map_node deferred child requires a compose callback");
            }
            const bool is_deferred = static_cast<bool>(spec.compose);
            const bool has_output = meta.output_schema != nullptr;
            const bool child_has_output =
                is_deferred ? spec.deferred_output_schema != nullptr : spec.child.output_binding.has_value();
            if (child_has_output != has_output)
            {
                throw std::invalid_argument(
                    "map_node child output binding must be present exactly when the map has an output");
            }
            if (is_deferred && has_output &&
                !time_series_schema_equivalent(meta.output_schema->element_ts(), spec.deferred_output_schema))
            {
                throw std::invalid_argument(
                    "map_node deferred output schema must match the TSD output element schema");
            }
            if (is_deferred &&
                spec.output_binding_mode == MapOutputBindingMode::OutputElementForwardsToParentSource)
            {
                throw std::invalid_argument(
                    "map_node deferred child cannot use parent-source forwarding mode at the node level");
            }
            if (meta.input_schema == nullptr || meta.input_schema->kind != TSTypeKind::TSB)
            {
                throw std::invalid_argument("map_node requires a TSB input schema");
            }
            if (has_output && meta.output_schema->kind != TSTypeKind::TSD)
            {
                throw std::invalid_argument("map_node output must be a TSD");
            }
            const auto *input_fields = meta.input_schema->fields();

            if (!spec.keys_input_index.has_value())
            {
                throw std::invalid_argument(
                    "map_node requires a __keys__ input (the lifecycle is keys-driven; map_ wiring derives it "
                    "from the multiplexed inputs when not supplied)");
            }
            if (*spec.keys_input_index >= meta.input_schema->field_count())
            {
                throw std::invalid_argument("map_node __keys__ input index is out of range");
            }
            const auto *keys_schema =
                TypeRegistry::instance().dereference(input_fields[*spec.keys_input_index].type);
            if (keys_schema == nullptr || keys_schema->kind != TSTypeKind::TSS ||
                keys_schema->value_schema == nullptr || keys_schema->value_schema->element_type == nullptr)
            {
                throw std::invalid_argument("map_node __keys__ input must be a concrete TSS");
            }
            const ValueTypeMetaData *mapped_key_type = keys_schema->value_schema->element_type;
            if (has_output && meta.output_schema->key_type() != mapped_key_type)
            {
                throw std::invalid_argument("map_node output key type must match the __keys__ element type");
            }

            std::vector<std::size_t> seen_mux_inputs;
            seen_mux_inputs.reserve(spec.multiplexed_inputs.size());
            for (const std::size_t mux_index : spec.multiplexed_inputs)
            {
                if (mux_index >= meta.input_schema->field_count())
                {
                    throw std::invalid_argument("map_node multiplexed input index is out of range");
                }
                if (std::find(seen_mux_inputs.begin(), seen_mux_inputs.end(), mux_index) !=
                    seen_mux_inputs.end())
                {
                    throw std::invalid_argument("map_node multiplexed input indices must be unique");
                }
                seen_mux_inputs.push_back(mux_index);
                const auto *tsd_schema = TypeRegistry::instance().dereference(input_fields[mux_index].type);
                if (tsd_schema == nullptr || tsd_schema->kind != TSTypeKind::TSD)
                {
                    throw std::invalid_argument("map_node multiplexed input index must select a TSD input field");
                }
                if (tsd_schema->key_type() != mapped_key_type)
                {
                    throw std::invalid_argument(
                        "map_node __keys__ element type must match every multiplexed input key type");
                }
            }

            bool key_source_seen = false;
            bool element_source_seen = false;
            auto mark_source_arg = [&](const MapArgSource &arg) {
                switch (arg.kind)
                {
                    case MapArgSourceKind::Key:
                        key_source_seen = true;
                        break;
                    case MapArgSourceKind::Element:
                        element_source_seen = true;
                        if (arg.outer_index >= meta.input_schema->field_count())
                        {
                            throw std::invalid_argument("map_node element source index is out of range");
                        }
                        if (std::find(spec.multiplexed_inputs.begin(), spec.multiplexed_inputs.end(),
                                      arg.outer_index) == spec.multiplexed_inputs.end())
                        {
                            throw std::invalid_argument(
                                "map_node element source index must select a multiplexed TSD input");
                        }
                        break;
                    case MapArgSourceKind::OuterInput:
                        if (arg.outer_index >= meta.input_schema->field_count())
                        {
                            throw std::invalid_argument("map_node outer input source index is out of range");
                        }
                        break;
                }
            };

            // Validate declared sources independently of whether compilation
            // retained a binding for each one. Unused formal parameters are
            // valid and disappear from the compiled child graph.
            for (const MapArgSource &arg : spec.args) { mark_source_arg(arg); }

            if (!element_source_seen && !spec.multiplexed_inputs.empty())
            {
                throw std::invalid_argument("map_node requires one child argument sourced from the mapped TSD element");
            }

            if (key_source_seen)
            {
                if (spec.key_output_schema == nullptr)
                {
                    throw std::invalid_argument("map_node key argument requires a key output schema");
                }
                if (spec.key_output_schema->kind != TSTypeKind::TS ||
                    spec.key_output_schema->value_schema != mapped_key_type)
                {
                    throw std::invalid_argument("map_node key output schema must be TS<K> for the mapped key type");
                }
            }
            else if (spec.key_output_schema != nullptr)
            {
                throw std::invalid_argument("map_node key output schema was supplied but no key argument is bound");
            }

            if (is_deferred)
            {
                if (!spec.deferred_input_schemas.empty())
                {
                    if (spec.deferred_input_schemas.size() != spec.args.size())
                    {
                        throw std::invalid_argument(
                            "map_node deferred input boundary count must match the map argument count");
                    }
                    for (std::size_t index = 0; index < spec.args.size(); ++index)
                    {
                        const TSValueTypeMetaData *declared = spec.deferred_input_schemas[index];
                        const TSValueTypeMetaData *source = resolve_map_arg_source_schema(meta, spec, index);
                        if (declared == nullptr || source == nullptr ||
                            !graph_wiring_detail::input_binds_output_schema(declared, source))
                        {
                            throw std::invalid_argument(
                                "map_node deferred input " + std::to_string(index) +
                                " cannot bind the supplied source schema");
                        }
                    }
                }
            }
            else
            {
                validate_map_child_spec(meta, spec, spec.child, /*is_deferred=*/false);
            }
        }
    }  // namespace

    const void *MapNodeView::node_view_type_id() noexcept
    {
        static const char token{};
        return &token;
    }

    MapNodeView MapNodeView::from_node(NodeView view, const void *context)
    {
        static_cast<void>(context);
        const auto &typed_context = map_node_context(view);
        void       *storage = MemoryUtils::advance(view.data(), typed_context.storage_offset);
        return MapNodeView{std::move(view), &typed_context, storage};
    }

    const NodeView &MapNodeView::node() const noexcept { return view_; }

    std::size_t MapNodeView::active_count() const noexcept
    {
        return MemoryUtils::cast<MapNodeStorage>(storage_)->active_count();
    }

    std::size_t MapNodeView::child_graph_count() const noexcept
    {
        return MemoryUtils::cast<MapNodeStorage>(storage_)->child_graph_count();
    }

    GraphView MapNodeView::failed_child_graph() const
    {
        const auto &storage = *MemoryUtils::cast<MapNodeStorage>(storage_);
        if (storage.evaluating_slot_plus_one == 0) { return {}; }
        const auto *entry = storage.entries.entry_at(storage.evaluating_slot_plus_one - 1);
        return entry != nullptr && entry->graph.has_value()
                   ? runtime_detail::failed_child_of(view_, entry->graph.view())
                   : GraphView{};
    }

    bool MapNodeView::child_graphs_use_in_place_storage() const noexcept
    {
        const auto &storage = *MemoryUtils::cast<MapNodeStorage>(storage_);
        for (std::size_t slot = 0; slot < storage.entries.slot_capacity(); ++slot)
        {
            const auto *entry = storage.entries.entry_at(slot);
            if (entry != nullptr && entry->graph.has_value() && !entry->graph.uses_external_storage()) { return false; }
        }
        for (std::size_t slot = 0; slot < storage.previous_entries.slot_capacity(); ++slot)
        {
            const auto *entry = storage.previous_entries.entry_at(slot);
            if (entry != nullptr && entry->graph.has_value() && !entry->graph.uses_external_storage()) { return false; }
        }
        return true;
    }

    MapNodeView::MapNodeView(NodeView view, const void *context, void *storage) noexcept
        : view_(std::move(view)),
          context_(context),
          storage_(storage)
    {
    }

    NodeBuilder map_node(NodeTypeMetaData meta, MapNodeSpec spec)
    {
        validate_map_node_spec(meta, spec);

        if (meta.scalar_schema != nullptr)
        {
            throw std::invalid_argument(
                "map_node reserves scalar configuration for its runtime context");
        }

        const bool is_deferred = static_cast<bool>(spec.compose);
        meta.requires_phase_runner =
            meta.requires_phase_runner || is_deferred || spec.child.graph_builder.requires_phase_runner();
        meta.node_kind = NodeKind::Nested;
        meta.scalar_schema = map_node_context_schema();
        meta.valid_inputs = std::vector<std::size_t>{};
        if (meta.output_schema != nullptr &&
            spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement)
        {
            if (meta.output_schema->kind != TSTypeKind::TSD ||
                meta.output_schema->element_ts() == nullptr)
            {
                throw std::invalid_argument("map_node forwarding-element output requires a TSD output schema");
            }
            meta.output_endpoint_schema = TSEndpointSchema::non_peered_dict(
                meta.output_schema,
                forwarding_output_endpoint_schema(meta.output_schema->element_ts()));
        }

        const TSEndpointSchema *output_element_endpoint =
            meta.output_schema != nullptr &&
                    spec.output_binding_mode != MapOutputBindingMode::ChildTerminalWritesElement
                ? &meta.output_endpoint_schema.child(0)
                : nullptr;
        auto access = runtime_detail::compile_mapped_child_access_plan(
            spec.args, TSTypeKind::TSD, meta.input_schema, meta.output_schema,
            output_element_endpoint);

        const auto *keys_schema = TypeRegistry::instance().dereference(
            meta.input_schema->fields()[*spec.keys_input_index].type);
        const ValueTypeRef key_type = ValuePlanFactory::instance().type_for(
            keys_schema->value_schema->element_type);
        const GraphTypeRef child_graph_type =
            is_deferred ? GraphTypeRef{} : spec.child.graph_builder.nested_type();
        if (!key_type || (!is_deferred && !child_graph_type))
            throw std::logic_error("map_node could not resolve debugger child types");

        NodeTypeDescriptor descriptor;
        descriptor.schema = std::move(meta);

        const std::array fields{NodeStorageField{
            .name = map_storage_field_name,
            .plan = &MemoryUtils::plan_for<MapNodeStorage>(),
        }};
        // For output maps the field destroys before the owned TSD output: child
        // terminal forwarding outputs may hold links into it. Sink maps use the
        // same layout without an output component.
        descriptor.storage_plan = &node_storage_plan_for(descriptor.schema, {}, fields);

        descriptor.callbacks.stop            = &map_node_stop;
        descriptor.ops.evaluate_impl         = &map_evaluate_impl;
        descriptor.ops.pass_abandoned_impl   = &map_pass_abandoned;
        descriptor.ops.storage_metrics_impl  = &map_storage_metrics;
        descriptor.ops.extended_view_type_id = MapNodeView::node_view_type_id();
        descriptor.ops.checkpoint_ops = &map_checkpoint_ops();
        const MemoryUtils::StorageLayout graph_layout =
            is_deferred ? MemoryUtils::StorageLayout{.size = 1, .alignment = 1}
                        : spec.child.graph_builder.nested_storage_layout();
        if (!is_deferred)
        {
            MapNodeStorage debug_exemplar;
            debug_exemplar.entries.bind_graph_layout(graph_layout);
            const std::size_t entries_offset = static_cast<std::size_t>(
                reinterpret_cast<const std::byte *>(&debug_exemplar.entries) -
                reinterpret_cast<const std::byte *>(&debug_exemplar));
            MapKeyEntry debug_entry{Value{key_type}};
            const std::size_t graph_pointer_offset = static_cast<std::size_t>(
                reinterpret_cast<const std::byte *>(&debug_entry.graph) -
                reinterpret_cast<const std::byte *>(&debug_entry)) + GraphValue::debug_pointer_offset();
            descriptor.dynamic_debug = NodeTypeDescriptor::DynamicDebug{
                .key_type = key_type.record(),
                .element_type = child_graph_type.record(),
                .layout = debug_exemplar.entries.debug_layout(
                    descriptor.storage_plan->component(map_storage_field_name).offset + entries_offset,
                    graph_pointer_offset, true),
            };
        }
        MapNodeContextPtr context = make_map_node_context(
            std::move(spec),
            std::move(access),
            descriptor.storage_plan->component(map_storage_field_name).offset,
            graph_layout);
        descriptor.ops.extended_view_context = descriptor.storage_plan;
        descriptor.ops.child_graph_inspection = ChildGraphInspectionOps{
            .visit_impl = &visit_map_child,
        };

        static const std::byte runtime_type_id{};
        NodeBuilder builder = NodeBuilder::from_canonical_descriptor(
            std::move(descriptor), &runtime_type_id);
        builder.scalars(Value{std::move(context)});
        return builder;
    }

    NodeBuilder map_node_with_error_capture(const NodeBuilder &builder,
                                            const TSValueTypeMetaData *error_element_schema,
                                            ErrorCaptureOptions options)
    {
        if (error_element_schema == nullptr)
        {
            throw std::invalid_argument("map_node_with_error_capture requires an error element schema");
        }

        const NodeTypeRef type = builder.type();
        const NodeOps    &ops  = type.ops_ref();
        if (ops.extended_view_type_id != MapNodeView::node_view_type_id() ||
            ops.extended_view_context == nullptr)
        {
            throw std::invalid_argument("map_node_with_error_capture requires a TSD map node");
        }

        const ValueView scalar_context = builder.scalars().view();
        const auto &context = scalar_context.checked_as<MapNodeContextPtr>();
        if (!context)
        {
            throw std::logic_error(
                "map_node_with_error_capture requires a runtime context");
        }
        NodeTypeMetaData meta = *type.schema();
        meta.scalar_schema = nullptr;
        if (meta.output_schema == nullptr || meta.output_schema->kind != TSTypeKind::TSD)
        {
            throw std::invalid_argument("map_node_with_error_capture requires a TSD map output");
        }
        meta.error_output_schema = TypeRegistry::instance().tsd(
            meta.output_schema->key_type(), error_element_schema);
        if (meta.captures_errors)
        {
            options.trace_back_depth =
                std::max(meta.error_capture.trace_back_depth, options.trace_back_depth);
            options.capture_values = meta.error_capture.capture_values || options.capture_values;
        }
        meta.captures_errors = true;
        meta.error_capture = options;

        NodeBuilder result = map_node(std::move(meta), context->spec);
        result.input_endpoint(builder.input_endpoint());
        if (!builder.output_endpoint().empty()) { result.output_endpoint(builder.output_endpoint()); }
        result.label(std::string{builder.label()});
        result.scalars(Value{builder.scalars()});
        return result;
    }
}  // namespace hgraph
