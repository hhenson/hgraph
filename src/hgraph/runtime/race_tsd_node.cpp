#include <hgraph/runtime/race_tsd_node.h>

#include <hgraph/runtime/graph.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_input/base_view.h>
#include <hgraph/types/time_series/ts_input/bundle_view.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_input/dict_view.h>
#include <hgraph/types/time_series/ts_output/base_view.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/types/value/value_view.h>
#include <hgraph/util/date_time.h>
#include <hgraph/util/scope.h>

#include <ankerl/unordered_dense.h>

#include <algorithm>
#include <memory>
#include <stdexcept>
#include <vector>

namespace hgraph
{
    namespace
    {
        constexpr const char *race_tsd_storage_field_name = "race_tsd";
        struct RaceTsdStorage;

        /** One candidate: a key, for one raced field. It observes its own
            target, and stays observed whether or not it is winning: the time
            it became valid decides a later race, so a change while another
            key wins must be seen when it happens. */
        struct RaceTsdEntry final : Notifiable
        {
            struct Observed
            {
                const TSDataTracking *tracking{nullptr};
                TSOutputHandle        handle{};
            };

            RaceTsdEntry(RaceTsdStorage &storage_, std::size_t field_) noexcept : storage(&storage_), field(field_) {}
            RaceTsdEntry(const RaceTsdEntry &) = delete;
            RaceTsdEntry &operator=(const RaceTsdEntry &) = delete;
            ~RaceTsdEntry() override { unsubscribe(); }

            void notify(DateTime modified_time) override;
            void source_invalidated(const TSDataTracking *source) noexcept override;

            void unsubscribe() noexcept
            {
                for (Observed &source : observed)
                {
                    static_cast<void>(fallback_on_exception(false, [&] {
                        source.handle.data_view().unsubscribe(this);
                        return true;
                    }));
                }
                observed.clear();
            }

            RaceTsdStorage       *storage{nullptr};
            std::size_t           field{0};
            DateTime              first_valid{MAX_DT};
            TimeSeriesReference   source{};   // the key's reference
            TimeSeriesReference   item{};     // this field of it, while its target is valid
            std::vector<Observed> observed{};
            bool                  seen{false};
            bool                  changed{false};   // queued in RaceTsdStorage::changed
        };

        /** One race per FIELD (hgraph's reduce_tsd_of_bundles_with_race);
            a non-bundle OUT is the single-field degenerate case. */
        struct RaceFieldState
        {
            RaceFieldState() = default;
            RaceFieldState(const RaceFieldState &) = delete;
            RaceFieldState &operator=(const RaceFieldState &) = delete;
            RaceFieldState(RaceFieldState &&) = default;
            RaceFieldState &operator=(RaceFieldState &&) = default;

            // Entries are observers, so each keeps its address.
            ankerl::unordered_dense::map<Value, std::unique_ptr<RaceTsdEntry>, ValueHash, ValueEqual> entries{};
            // A key unequal to itself (NaN, or a composite holding one) is
            // never found by key, so its entry is known by its slot.
            ankerl::unordered_dense::map<std::size_t, std::unique_ptr<RaceTsdEntry>> slot_entries{};
            RaceTsdEntry *winner{nullptr};   // in one of the two maps

            /** The entry for the live ``key`` at ``slot``, made if missing. */
            [[nodiscard]] RaceTsdEntry &entry_for(RaceTsdStorage &storage, std::size_t field, const ValueView &key,
                                                  std::size_t slot)
            {
                if (const auto it = entries.find(key); it != entries.end()) { return *it->second; }
                Value owned{key};
                auto &entry = owned.equals(key) ? entries[std::move(owned)] : slot_entries[slot];
                if (entry == nullptr) { entry = std::make_unique<RaceTsdEntry>(storage, field); }
                return *entry;
            }

            template <typename Visitor> void for_each_entry(Visitor &&visitor)
            {
                for (auto &[key, entry] : entries) { visitor(*entry); }
                for (auto &[slot, entry] : slot_entries) { visitor(*entry); }
            }

            void erase_unseen()
            {
                const auto erase_from = [this](auto &map) {
                    for (auto it = map.begin(); it != map.end();)
                    {
                        if (it->second->seen) { ++it; continue; }
                        if (winner == it->second.get()) { winner = nullptr; }
                        it = map.erase(it);
                    }
                };
                erase_from(entries);
                erase_from(slot_entries);
            }

            /** The entry that became valid first of those still valid. On a
                tie the smallest key, then the lowest slot of the keys that
                have no order. */
            [[nodiscard]] RaceTsdEntry *first_valid_entry() const
            {
                RaceTsdEntry *best     = nullptr;
                const Value  *best_key = nullptr;
                for (const auto &[key, entry] : entries)
                {
                    if (entry->first_valid == MAX_DT) { continue; }
                    if (best == nullptr || entry->first_valid < best->first_valid ||
                        (entry->first_valid == best->first_valid &&
                         key.view().compare(best_key->view()) == std::partial_ordering::less))
                    {
                        best     = entry.get();
                        best_key = &key;
                    }
                }
                std::size_t best_slot = 0;   // of ``best``, once it is a slot entry
                for (const auto &[slot, entry] : slot_entries)
                {
                    if (entry->first_valid == MAX_DT) { continue; }
                    if (best == nullptr || entry->first_valid < best->first_valid ||
                        (entry->first_valid == best->first_valid && best_key == nullptr && slot < best_slot))
                    {
                        best      = entry.get();
                        best_key  = nullptr;
                        best_slot = slot;
                    }
                }
                return best;
            }
        };

        struct RaceTsdStorage
        {
            RaceTsdStorage() = default;
            RaceTsdStorage(const RaceTsdStorage &) = delete;
            RaceTsdStorage &operator=(const RaceTsdStorage &) = delete;

            GraphValue                 *graph{nullptr};
            std::size_t                 node_index{0};
            std::vector<RaceFieldState> fields{};
            // Candidates whose target ticked since the last evaluation. Only
            // these are read again, so a tick costs its own candidate and not
            // a walk over every key.
            std::vector<RaceTsdEntry *> changed{};
            bool                        scanned{false};   // entries match the dictionary
            TimeSeriesReference         published{};
            // Scratch for observe(): what the entry should observe now.
            std::vector<RaceTsdEntry::Observed>                    targets{};
            ankerl::unordered_dense::set<const TSDataTracking *>   visited{};

            void mark_changed(RaceTsdEntry &entry)
            {
                if (entry.changed) { return; }
                changed.push_back(&entry);
                entry.changed = true;
            }

            void unsubscribe_all() noexcept
            {
                for (auto &field : fields)
                {
                    field.for_each_entry([](RaceTsdEntry &entry) { entry.unsubscribe(); });
                }
                scanned = false;
            }
        };

        void RaceTsdEntry::notify(DateTime modified_time)
        {
            storage->mark_changed(*this);
            if (storage->graph == nullptr) { return; }
            const DateTime now = storage->graph->view().evaluation_time();
            storage->graph->schedule_node(storage->node_index,
                                          modified_time != MIN_DT ? std::max(modified_time, now) : now);
        }

        void RaceTsdEntry::source_invalidated(const TSDataTracking *source) noexcept
        {
            std::erase_if(observed, [&](const Observed &entry) { return entry.tracking == source; });
            static_cast<void>(fallback_on_exception(false, [&] {
                notify(MIN_DT);
                return true;
            }));
        }

        struct RaceTsdContext
        {
            std::size_t storage_offset{0};
            std::size_t field_count{1};
            bool        bundle{false};   // OUT is a TSB, raced field by field (one field included)
        };

        /** Collect ``handle``, what it forwards to and, with ``children``,
            every position below. Returns at a source already collected. */
        void collect_output(RaceTsdStorage &storage, TSOutputHandle handle, bool children)
        {
            if (!handle.bound()) { return; }
            const TSDataTracking *tracking = &handle.data_view().tracking();
            if (!storage.visited.insert(tracking).second) { return; }
            storage.targets.push_back({tracking, handle});

            auto view = handle.view(MIN_DT);
            if (view.forwarding())
            {
                if (view.forwarding_bound()) { collect_output(storage, view.forwarding_target(), children); }
                return;
            }
            if (!children) { return; }

            const auto *schema = handle.schema();
            const std::size_t child_count =
                schema != nullptr && schema->kind == TSTypeKind::TSB
                    ? schema->field_count()
                : schema != nullptr && schema->kind == TSTypeKind::TSL
                    ? (schema->is_unbounded_tsl() ? 0 : schema->fixed_size())
                    : 0;
            for (std::size_t index = 0; index < child_count; ++index)
            {
                auto data = handle.data_view();
                TSDataView child;
                if (detail::has_input_children(data))
                {
                    auto projection = detail::input_child_projection(data, index);
                    child = projection.target_link.valid()
                                ? std::move(projection.target_link)
                                : std::move(projection.visible);
                }
                else if (index < data.indexed_child_count())
                {
                    child = data.indexed_child_at(index);
                }
                if (child.valid()) { collect_output(storage, TSOutputHandle{handle.output(), child}, true); }
            }
        }

        /** Collect every endpoint inside ``reference``. */
        void collect_reference(RaceTsdStorage &storage, const TimeSeriesReference &reference)
        {
            if (reference.is_empty()) { return; }
            if (reference.is_peered())
            {
                collect_output(storage, reference.target_output(), true);
                return;
            }
            for (const TimeSeriesReference &item : reference.items()) { collect_reference(storage, item); }
        }

        /** Observe the endpoints of ``item``. The subscriptions change only
            when the endpoints do, which an ordinary tick does not cause. */
        void observe(RaceTsdStorage &storage, RaceTsdEntry &entry, const TimeSeriesReference &item, bool bundle)
        {
            storage.targets.clear();
            storage.visited.clear();
            collect_reference(storage, item);
            // A field is found through its bundle, so a bundle that forwards
            // elsewhere is watched as well.
            if (bundle && entry.source.is_peered())
            {
                collect_output(storage, entry.source.target_output(), false);
            }

            if (std::ranges::equal(entry.observed, storage.targets, [](const auto &lhs, const auto &rhs) {
                    return lhs.tracking == rhs.tracking && lhs.handle.same_as(rhs.handle);
                }))
            {
                return;
            }
            entry.unsubscribe();
            entry.observed.reserve(storage.targets.size());
            for (const auto &target : storage.targets)
            {
                target.handle.data_view().subscribe(&entry);
                entry.observed.push_back(target);
            }
        }

        void publish_reference(const NodeView &view, DateTime evaluation_time, const TimeSeriesReference &reference)
        {
            Value value{reference};
            auto  output   = view.output(evaluation_time);
            auto  mutation = output.begin_mutation(evaluation_time);
            if (!mutation.move_value_from(std::move(value)))
            {
                throw std::logic_error("race_tsd failed to publish the winner reference");
            }
        }

        struct RaceTsdView
        {
            NodeView    view;
            void       *storage{nullptr};
            const void *context{nullptr};

            [[nodiscard]] static const void *node_view_type_id() noexcept
            {
                static const char token{};
                return &token;
            }

            [[nodiscard]] static RaceTsdView from_node(NodeView view, const void *context)
            {
                const auto &typed = *static_cast<const RaceTsdContext *>(context);
                void       *storage = MemoryUtils::advance(view.data(), typed.storage_offset);
                return RaceTsdView{std::move(view), storage, context};
            }
        };

        /** The per-key FIELD reference: peered TSB refs project the field
            child; non-peered refs index their items. Whole (non-bundle)
            mode passes the reference through. */
        [[nodiscard]] TimeSeriesReference field_item(const TimeSeriesReference &reference, std::size_t field,
                                                     bool bundle)
        {
            if (!bundle) { return reference; }
            if (reference.is_empty()) { return TimeSeriesReference{}; }
            if (reference.is_non_peered())
            {
                return field < reference.items().size() ? reference[field] : TimeSeriesReference{};
            }
            // Peered TSB reference: the field child of the target output.
            const TSOutputHandle &target = reference.target_output();
            auto data = target.data_view();
            TSDataView child_data;
            if (detail::has_input_children(data))
            {
                auto projection = detail::input_child_projection(data, field);
                child_data = projection.target_link.valid()
                                 ? std::move(projection.target_link)
                                 : std::move(projection.visible);
            }
            else
            {
                if (field >= data.indexed_child_count()) { return TimeSeriesReference{}; }
                child_data = data.indexed_child_at(field);
            }
            TSOutputHandle child{target.output(), child_data};
            return child.bound()
                       ? TimeSeriesReference{std::move(child)}
                       : TimeSeriesReference::empty(
                             data.schema()->fields()[field].type);
        }

        /** Read a candidate again: a key keeps the time it became valid for
            as long as it stays valid, also when its reference moves. */
        void refresh_entry(RaceTsdStorage &storage, RaceTsdEntry &entry, DateTime evaluation_time, bool bundle)
        {
            TimeSeriesReference item  = field_item(entry.source, entry.field, bundle);
            const bool          valid = !item.is_empty() && item.is_valid(evaluation_time);
            if (!valid) { entry.first_valid = MAX_DT; }
            else if (entry.first_valid == MAX_DT) { entry.first_valid = evaluation_time; }
            observe(storage, entry, item, bundle);
            entry.item = valid ? std::move(item) : TimeSeriesReference{};
        }

        /** Match the entries to the dictionary and read every candidate. */
        void scan_entries(RaceTsdStorage &storage, const TSDInputView &tsd, DateTime evaluation_time, bool bundle)
        {
            for (auto &field : storage.fields)
            {
                field.for_each_entry([](RaceTsdEntry &entry) { entry.seen = false; });
            }

            const auto items = tsd.items();
            for (auto it = items.begin(); it != items.end(); ++it)
            {
                const auto [key, child] = *it;
                const TimeSeriesReference reference =
                    child.valid() ? child.value().checked_as<TimeSeriesReference>() : TimeSeriesReference{};
                for (std::size_t f = 0; f < storage.fields.size(); ++f)
                {
                    RaceTsdEntry &entry = storage.fields[f].entry_for(storage, f, key, it.index);
                    entry.seen   = true;
                    entry.source = reference;
                    refresh_entry(storage, entry, evaluation_time, bundle);
                }
            }

            for (auto &field : storage.fields) { field.erase_unseen(); }
            storage.scanned = true;
        }

        bool race_tsd_evaluate(const NodeView &view, DateTime evaluation_time, RaceTsdStorage &storage,
                               const RaceTsdContext &context)
        {
            const std::size_t field_count = context.field_count;
            auto  root    = view.input(evaluation_time);
            auto  bundle  = root.as_bundle();
            auto  tsd_ts  = bundle[0];

            if (storage.fields.size() != field_count) { storage.fields.resize(field_count); }

            // A tick of the dictionary re-reads every key; a tick of a target
            // re-reads the candidates it belongs to.
            if (!storage.scanned || !tsd_ts.valid() || tsd_ts.modified())
            {
                for (RaceTsdEntry *entry : storage.changed) { entry->changed = false; }
                storage.changed.clear();
                scan_entries(storage, tsd_ts.as_dict(), evaluation_time, context.bundle);
            }
            else
            {
                for (RaceTsdEntry *entry : storage.changed)
                {
                    entry->changed = false;
                    refresh_entry(storage, *entry, evaluation_time, context.bundle);
                }
                storage.changed.clear();
            }

            // Per-field winners: keep a still-valid winner; else the key that
            // became valid first of those still valid (smallest key on ties).
            for (auto &field : storage.fields)
            {
                if (field.winner != nullptr && field.winner->first_valid != MAX_DT) { continue; }
                field.winner = field.first_valid_entry();
            }

            // Assemble + publish (same-reference dedup: an unchanged assembly
            // must not re-tick consumers - rebinds sample every field).
            TimeSeriesReference assembled{};
            if (!context.bundle)
            {
                auto &field = storage.fields[0];
                if (field.winner != nullptr) { assembled = field.winner->item; }
            }
            else
            {
                std::vector<TimeSeriesReference> items;
                items.reserve(field_count);
                bool any = false;
                for (auto &field : storage.fields)
                {
                    if (field.winner != nullptr)
                    {
                        items.push_back(field.winner->item);
                        any = true;
                    }
                    else { items.push_back(TimeSeriesReference{}); }
                }
                if (any)
                {
                    const auto *out_schema = view.schema()->output_schema;
                    assembled = TimeSeriesReference::non_peered(
                        out_schema != nullptr ? out_schema->referenced_ts() : nullptr, std::move(items));
                }
            }

            if (!assembled.is_empty() && !(assembled == storage.published))
            {
                storage.published = assembled;
                publish_reference(view, evaluation_time, assembled);
            }
            return true;
        }

        // Contexts intern by (offset, field-count, bundle) - node builders are
        // long-lived registry artifacts (immortal).
        const RaceTsdContext &intern_race_context(std::size_t offset, std::size_t field_count, bool bundle)
        {
            static auto *contexts = new std::vector<RaceTsdContext *>{};
            for (const auto *context : *contexts)
            {
                if (context->storage_offset == offset && context->field_count == field_count &&
                    context->bundle == bundle)
                {
                    return *context;
                }
            }
            auto *context = new RaceTsdContext{offset, field_count, bundle};
            contexts->push_back(context);
            return *context;
        }

        bool race_tsd_evaluate_impl(const void *, const NodeView &view, DateTime evaluation_time)
        {
            auto typed = view.as<RaceTsdView>();
            const auto &context = *static_cast<const RaceTsdContext *>(typed.context);
            return race_tsd_evaluate(view, evaluation_time, *MemoryUtils::cast<RaceTsdStorage>(typed.storage),
                                     context);
        }

        void race_tsd_start(const NodeView &view, DateTime)
        {
            auto typed = view.as<RaceTsdView>();
            auto &storage = *MemoryUtils::cast<RaceTsdStorage>(typed.storage);
            storage.graph      = view.graph_value();
            storage.node_index = view.node_index();
        }

        void race_tsd_stop(const NodeView &view, DateTime)
        {
            auto typed = view.as<RaceTsdView>();
            MemoryUtils::cast<RaceTsdStorage>(typed.storage)->unsubscribe_all();
        }
    }  // namespace

    NodeBuilder make_race_tsd_node(const TSValueTypeMetaData &tsd_schema)
    {
        if (tsd_schema.kind != TSTypeKind::TSD || tsd_schema.element_ts() == nullptr)
        {
            throw std::invalid_argument("race_tsd requires a TSD input schema");
        }

        auto       &registry       = TypeRegistry::instance();
        const auto *element        = tsd_schema.element_ts();
        const auto *out_target     = registry.value_element_ts(&tsd_schema);
        // The race publishes a reference to one element. ref is idempotent
        // (RFC 0036): a dict that already holds references is raced as
        // declared; otherwise its elements are reached through references.
        const auto *output_schema   = registry.ref(element);
        const auto *race_tsd_schema = output_schema == element
                                          ? &tsd_schema
                                          : registry.tsd(tsd_schema.key_type(), output_schema);
        const auto *input_schema = registry.un_named_tsb({{"tsd", race_tsd_schema}});

        NodeTypeMetaData schema;
        schema.display_name  = "reduce_tsd_with_race";
        schema.input_schema  = input_schema;
        schema.output_schema = output_schema;
        schema.node_kind     = NodeKind::Compute;
        schema.active_inputs = std::vector<std::size_t>{0};
        // NO validity gating: an empty/invalid dict still races (to none).
        schema.valid_inputs.emplace();

        NodeTypeDescriptor descriptor;
        descriptor.schema = std::move(schema);

        const std::array fields{NodeStorageField{
            .name = race_tsd_storage_field_name,
            .plan = &MemoryUtils::plan_for<RaceTsdStorage>(),
        }};
        descriptor.storage_plan = &node_storage_plan_for(descriptor.schema, fields);

        const bool        bundle      = out_target != nullptr && out_target->kind == TSTypeKind::TSB;
        const std::size_t field_count = bundle ? out_target->field_count() : 1;
        const auto &context = intern_race_context(
            descriptor.storage_plan->component(race_tsd_storage_field_name).offset, field_count, bundle);

        descriptor.callbacks.start          = &race_tsd_start;
        descriptor.callbacks.stop           = &race_tsd_stop;
        descriptor.ops.evaluate_impl        = &race_tsd_evaluate_impl;
        descriptor.ops.extended_view_type_id = RaceTsdView::node_view_type_id();
        descriptor.ops.extended_view_context = &context;

        return NodeBuilder::from_descriptor(std::move(descriptor));
    }
}  // namespace hgraph
