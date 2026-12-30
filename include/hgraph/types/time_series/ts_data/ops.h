#ifndef HGRAPH_CPP_TS_DATA_OPS_H
#define HGRAPH_CPP_TS_DATA_OPS_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/storage_metrics.h>
#include <hgraph/types/time_series/ts_data/current_state_ops.h>
#include <hgraph/types/time_series/ts_data/types.h>
#include <hgraph/types/utils/slot_observer.h>
#include <hgraph/types/value/value_range.h>
#include <hgraph/types/python_object.h>

#include <cstdint>
#include <hgraph/types/value/value_view.h>
#include <cstddef>
#include <span>
#include <stdexcept>
#include <string>

namespace hgraph
{
    class TSInputView;
    class TSOutputView;
    class TSDataView;
    class Value;
    struct TSSDataOps;
    struct TSDDataOps;
    struct IndexedTSDataOps;
    struct TSWDataOps;
    struct TSCheckpointOps;

    namespace ts_checkpoint_detail
    {
        [[nodiscard]] HGRAPH_EXPORT const TSCheckpointOps &unsupported_checkpoint_ops() noexcept;
    }

    namespace detail
    {
        struct TSDataOwnershipOps;
    }

    class TSOutputView;

    /**
     * Python-authoring policy attached to one realized TSData strategy (RFC
     * 0035: opaque references, so the table is the type layer's while every
     * entry is the bridge's).
     *
     * ``from_python_impl`` on ``TSDataOps`` imports a replacement/current
     * value into live storage. These operations are deliberately separate:
     * an authored delta and a Python compute-node result have
     * collection-specific semantics (for example TSS set-vs-frozenset and
     * strict TSD removals) that are not replacement assignment.
     *
     * A concrete TSData factory records which table it uses as its
     * ``python_family``; the bridge maps the family to the table
     * (``python_ts_data_ops_for``) and dispatches through it, never
     * reconstructing a TS shape by switching on ``TSTypeKind``. A strategy
     * that recorded no family answers the canonical throwing table, so
     * callers dispatch without null branching.
     */
    /** Which of the bridge's Python-authoring tables a TSData strategy uses
        (RFC 0035): recorded by the factory, mapped to the table by the bridge.
        ``none`` keeps the canonical throwing table. */
    enum class PythonTSDataFamily : std::uint8_t
    {
        none = 0,
        atomic,
        ref,
        set,
        dict,
        list,
        bundle,
        window,
        target_link,
    };

    struct PythonTSDataOps
    {
        /** True when this authored value (including nested children) needs
            the wider authored-delta schema. */
        bool (*requires_authored_delta_impl)(TSRoleTypeRef type, PyRef source);
        /** Build the delta in the schema selected by the preceding query. */
        Value (*delta_from_python_impl)(TSRoleTypeRef type, PyRef source, bool authored);
        void (*apply_result_impl)(const TSOutputView &output, PyRef result);
        /** Optional public projection for a recorded canonical change. The default
            uses the value's normal Python conversion. */
        PyNewRef (*present_recorded_impl)(TSRoleTypeRef, const ValueView &) = nullptr;
    };

    namespace ts_data_detail
    {
        /** Throw the standard missing-operation exception used by default ops thunks. */
        [[noreturn]] void missing_ts_data_op(const char *name);

        // These thunks are referenced by the default member initializers of
        // public ops tables. They are consequently part of the installed DLL
        // SDK: downstream extensions must be able to construct an ops table.
        [[nodiscard]] HGRAPH_EXPORT const TSDataLayout *missing_layout(const void *);
        [[nodiscard]] HGRAPH_EXPORT const TSDataTracking *missing_tracking(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT TSDataTracking *missing_mutable_tracking(const void *, void *);
        [[nodiscard]] HGRAPH_EXPORT bool missing_has_current_value(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT bool missing_all_valid(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT const void *missing_value_memory(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT void *missing_mutable_value_memory(const void *, void *);
        [[nodiscard]] HGRAPH_EXPORT const void *missing_delta_memory(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT void *missing_mutable_delta_memory(const void *, void *);
        HGRAPH_EXPORT void noop_record_child_modified(const void *, void *, std::size_t, DateTime);
        [[nodiscard]] HGRAPH_EXPORT std::size_t default_indexed_child_count(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT TSRoleTypeRef default_indexed_child_binding(const void *, const void *,
                                                                                std::size_t);
        [[nodiscard]] HGRAPH_EXPORT const void *default_indexed_child_memory(const void *, const void *,
                                                                             std::size_t);
        [[nodiscard]] inline DynamicStorageMetrics no_dynamic_storage_metrics(const void *, const void *) noexcept
        {
            return {};
        }
        [[nodiscard]] HGRAPH_EXPORT bool missing_copy_value_from(const void *, void *, const ValueView &, DateTime);
        [[nodiscard]] HGRAPH_EXPORT bool missing_move_value_from(const void *, void *, ValueView, DateTime);
        [[nodiscard]] HGRAPH_EXPORT Value missing_empty_delta(const TSRoleTypeRef &);
        [[nodiscard]] HGRAPH_EXPORT Value missing_capture_delta(const TSInputView &);
        [[nodiscard]] HGRAPH_EXPORT bool missing_delta_has_effect(const TSOutputView &, const ValueView &);
        HGRAPH_EXPORT void missing_apply_delta(const TSOutputView &, const ValueView &);
        /** Canonical throwing Python-authoring table for representations without Python authoring support. */
        [[nodiscard]] HGRAPH_EXPORT const PythonTSDataOps &missing_python_ts_data_ops() noexcept;
        [[nodiscard]] HGRAPH_EXPORT bool missing_from_python(const void *, void *, PyRef, DateTime);
        [[nodiscard]] HGRAPH_EXPORT PyNewRef missing_to_python(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT PyNewRef missing_delta_to_python(const void *, const void *, DateTime);
        [[nodiscard]] HGRAPH_EXPORT PyNewRef missing_moved_delta_to_python(const detail::SampledMove &);
        [[nodiscard]] HGRAPH_EXPORT std::string default_to_string(const TSDataView &view);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_indexed_size(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT TSRoleTypeRef missing_indexed_element_binding(
            const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT const void *missing_indexed_element_memory(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT void *missing_mutable_indexed_element_memory(const void *, void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT bool noop_clear_collection(const TSDataView &, DateTime) noexcept;
        [[nodiscard]] bool clear_tss_collection(const TSDataView &, DateTime);
        [[nodiscard]] bool clear_tsd_collection(const TSDataView &, DateTime);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_slot_size(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_slot_capacity(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT bool missing_slot_predicate(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT bool no_structural_delta(const void *, const void *, DateTime) noexcept;
        [[nodiscard]] HGRAPH_EXPORT ValueView missing_key_at_slot(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT bool missing_contains_key(const void *, const void *, const ValueView &);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_find_key_slot(const void *, const void *, const ValueView &);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_next_delta_slot(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_next_modified_slot(const void *, const void *, std::size_t, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT Range<ValueView> missing_value_range(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT KeyValueRange<ValueView, TSDataView> missing_ts_data_kv_range(
            const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT Range<TSDataView> missing_ts_data_range(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT SlotTSDataMutationResult missing_insert_key(const void *, void *, const ValueView &,
                                                                                DateTime);
        [[nodiscard]] HGRAPH_EXPORT SlotTSDataMutationResult missing_insert_key_move(
            const void *, void *, const ValueView &, DateTime);
        [[nodiscard]] HGRAPH_EXPORT SlotTSDataMutationResult missing_remove_key(const void *, void *, const ValueView &,
                                                                                DateTime);
        [[nodiscard]] HGRAPH_EXPORT SlotTSDataMutationResult missing_remove_slot(const void *, void *, std::size_t,
                                                                                 DateTime);
        [[nodiscard]] HGRAPH_EXPORT bool missing_touch_slots(const void *, void *, DateTime);
        HGRAPH_EXPORT void missing_reserve_slots(const void *, void *, std::size_t);
        HGRAPH_EXPORT void missing_subscribe_slot_observer(const void *, void *, SlotObserver *);
        HGRAPH_EXPORT void missing_unsubscribe_slot_observer(const void *, void *, SlotObserver *);
        [[nodiscard]] HGRAPH_EXPORT const void *missing_child_at_slot(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_window_size(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT ValueView missing_window_element(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT DateTime missing_window_time(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT ValueView missing_window_time_element(const void *, const void *, std::size_t);
        [[nodiscard]] HGRAPH_EXPORT std::size_t missing_window_capacity(const void *, const void *);
        [[nodiscard]] HGRAPH_EXPORT bool missing_window_full(const void *, const void *);
        HGRAPH_EXPORT void missing_window_push(const void *, void *, const ValueView &, DateTime);
        [[nodiscard]] HGRAPH_EXPORT bool missing_window_expire(const void *, void *, DateTime);
        HGRAPH_EXPORT void missing_window_apply_delta(const void *, void *, bool, const ValueView &,
                                                       const IndexedValueView &, DateTime);
        HGRAPH_EXPORT void missing_window_clear(const void *, void *, DateTime);
        HGRAPH_EXPORT void missing_window_replace_samples(const void *, void *, const ValueView &,
                                                           std::span<const DateTime>, DateTime);

        [[nodiscard]] Value empty_delta_atomic(const TSRoleTypeRef &binding);
        [[nodiscard]] Value empty_delta_tss(const TSRoleTypeRef &binding);
        [[nodiscard]] Value empty_delta_tsd(const TSRoleTypeRef &binding);
        [[nodiscard]] Value empty_delta_tsl(const TSRoleTypeRef &binding);
        [[nodiscard]] Value empty_delta_tsb(const TSRoleTypeRef &binding);

        [[nodiscard]] const TSDataOps &default_ts_data_ops() noexcept;

        // No-value sentinel tables for the DERIVED families: an unbound
        // typed view dispatches into these and every read answers the
        // empty/never-ticked value (size 0, predicates false, empty ranges,
        // TS_DATA_NO_CHILD_ID cursors); mutations keep the throwing
        // defaults. This is the "has-no-value ops responds appropriately"
        // half of the sentinel design (access-path audit, 2026-08-16) — the
        // base default_ts_data_ops() is its scalar twin.
        [[nodiscard]] HGRAPH_EXPORT const TSSDataOps &default_tss_data_ops() noexcept;
        [[nodiscard]] HGRAPH_EXPORT const TSDDataOps &default_tsd_data_ops() noexcept;
        [[nodiscard]] HGRAPH_EXPORT const IndexedTSDataOps &default_indexed_ts_data_ops() noexcept;
        [[nodiscard]] HGRAPH_EXPORT const TSWDataOps &default_tsw_data_ops() noexcept;

        [[nodiscard]] Value capture_delta_ts(const TSInputView &in);
        [[nodiscard]] Value capture_delta_signal(const TSInputView &in);
        [[nodiscard]] Value capture_delta_tsw(const TSInputView &in);
        [[nodiscard]] Value capture_delta_tss(const TSInputView &in);
        [[nodiscard]] Value capture_delta_tsd(const TSInputView &in);
        [[nodiscard]] Value capture_delta_tsl(const TSInputView &in);
        [[nodiscard]] Value capture_delta_tsb(const TSInputView &in);

        [[nodiscard]] bool delta_has_effect_atomic(const TSOutputView &out, const ValueView &delta);
        [[nodiscard]] bool delta_has_effect_tss(const TSOutputView &out, const ValueView &delta);
        [[nodiscard]] bool delta_has_effect_tsd(const TSOutputView &out, const ValueView &delta);
        [[nodiscard]] bool delta_has_effect_tsl(const TSOutputView &out, const ValueView &delta);
        [[nodiscard]] bool delta_has_effect_tsb(const TSOutputView &out, const ValueView &delta);

        void apply_delta_atomic(const TSOutputView &out, const ValueView &delta);
        void apply_delta_tsw(const TSOutputView &out, const ValueView &delta);
        void apply_delta_tss(const TSOutputView &out, const ValueView &delta);
        void apply_delta_tsd(const TSOutputView &out, const ValueView &delta);
        void apply_delta_tsl(const TSOutputView &out, const ValueView &delta);
        void apply_delta_tsb(const TSOutputView &out, const ValueView &delta);

    }  // namespace ts_data_detail

    /** One debugger-visible structural field published by a TSData strategy. */
    struct TSDataInspectionField
    {
        const char   *name{nullptr};
        std::size_t   data_offset{0};
        TSRoleTypeRef type{};
    };

    /**
     * Cold-path data-only inspection contract for representation fields.
     *
     * Concrete layouts stay private to their strategy. Type interning and
     * debugger metadata consume this table instead of downcasting the common
     * ``TSDataLayout`` to a built-in representation.
     */
    struct TSDataInspectionOps
    {
        std::size_t (*field_count_impl)(const void *context) noexcept;
        TSDataInspectionField (*field_at_impl)(const void *context,
                                               std::size_t index);
    };

    namespace ts_data_detail
    {
        [[nodiscard]] HGRAPH_EXPORT const TSDataInspectionOps &empty_inspection_ops() noexcept;

        /** The portable delta type for ``schema`` in the current realization
            scope (the active snapshot's realization, else the plan factory's
            canonical one): what ``TSDataLayout::canonical_delta_binding``
            records when a layout is built. Build-time only (it may lock). */
        [[nodiscard]] HGRAPH_EXPORT ValueTypeRef canonical_delta_binding_for(const TSValueTypeMetaData &schema);
        /** The same resolution for a value schema (an atomic delta is its value). */
        [[nodiscard]] HGRAPH_EXPORT ValueTypeRef canonical_value_binding_for(const ValueTypeMetaData *schema);
    }

    /**
     * Type-erased operation table over a TSData memory region.
     *
     * This is intentionally a passive table of function pointers plus context.
     * Generic read, mutation, delta, and parent-propagation policy lives on
     * TSDataView / TSDataMutationView.
     */
    struct TSDataOps
    {
        const void *context{nullptr};
        TSTypeKind  kind{TSTypeKind::TS};
        bool        allows_mutation{false};
        // True when the current value is a PURE native slot: assigning it in
        // place (inside an active mutation, followed by mark_modified) keeps
        // every representation invariant. Python-cached / python-owned
        // storages and structural kinds leave this false so writes go through
        // copy_value_from_impl, which owns their invalidation rules. Gates
        // TSDataMutationView::mutable_value() — the typed fast-write path.
        bool        direct_native_value{false};
        // True only for the input-side target-link alias tables, which own no
        // payload and forward to the bound target. The explicit flag is the
        // discriminator target_link_context_for_ops keys on; it replaced a
        // fragile ownership-ops pointer-identity comparison (audit finding,
        // 2026-08-16).
        bool        is_target_link{false};
        // True only for non-peered structural INPUT binding tables. The
        // discriminator input_context_for keys on — the same pointer-identity
        // cure as is_target_link (audit O9, 2026-08-16).
        bool        is_input_binding{false};
        const detail::TSDataOwnershipOps *ownership_ops{nullptr};
        const TSDataInspectionOps *inspection_ops{
            &ts_data_detail::empty_inspection_ops()};
        // Current-state transfer is a separately selected, non-null erased
        // policy. Semantic consumers must dispatch through it rather than
        // recover a representation from ``kind``.
        const TSCurrentStateOps *current_state_ops{
            &ts_current_state_detail::missing_current_state_ops()};
        /** Quiet checkpoint policy selected by the concrete owning strategy. */
        const TSCheckpointOps *checkpoint_ops{
            &ts_checkpoint_detail::unsupported_checkpoint_ops()};

        const TSDataLayout *(*layout_impl)(const void *context) = &ts_data_detail::missing_layout;
        const TSDataTracking *(*tracking_impl)(const void *context,
                                               const void *memory) = &ts_data_detail::missing_tracking;
        TSDataTracking *(*mutable_tracking_impl)(const void *context,
                                                 void *memory) = &ts_data_detail::missing_mutable_tracking;
        bool (*has_current_value_impl)(const void *context,
                                       const void *memory) = &ts_data_detail::missing_has_current_value;
        bool (*all_valid_impl)(const void *context, const void *memory) = &ts_data_detail::missing_all_valid;
        // Cold-path attribution for heap storage owned by this TSData root.
        DynamicStorageMetrics (*dynamic_storage_metrics_impl)(const void *context,
                                                               const void *memory) noexcept =
            &ts_data_detail::no_dynamic_storage_metrics;
        // Optional whole-view projection for aliases whose runtime value
        // binding cannot be represented by this table's fixed layout.
        ValueView (*value_view_impl)(const void *context, const void *memory) = nullptr;
        ValueView (*delta_view_impl)(const void *context,
                                     const void *memory,
                                     DateTime evaluation_time) = nullptr;
        // Project present producer state recursively. Null memory requests
        // the typed null surface for an absent producer.
        ValueView (*current_delta_view_impl)(const void *context, const void *memory) = nullptr;
        const void *(*value_memory_impl)(const void *context,
                                         const void *memory) = &ts_data_detail::missing_value_memory;
        void *(*mutable_value_memory_impl)(const void *context,
                                           void *memory) = &ts_data_detail::missing_mutable_value_memory;
        const void *(*delta_memory_impl)(const void *context,
                                         const void *memory) = &ts_data_detail::missing_delta_memory;
        void *(*mutable_delta_memory_impl)(const void *context,
                                           void *memory) = &ts_data_detail::missing_mutable_delta_memory;
        void (*record_child_modified_impl)(const void *context,
                                           void *memory,
                                           std::size_t child_id,
                                           DateTime modified_time) = &ts_data_detail::noop_record_child_modified;
        // Value-assignment hooks for mutating live TSData in place. These do
        // not grant permission to copy/move the TSData storage object itself;
        // slot-backed TSData plans must keep storage lifecycle copy/move hooks
        // absent so published child addresses remain stable.
        bool (*copy_value_from_impl)(const void *context, void *memory, const ValueView &source,
                                     DateTime modified_time) = &ts_data_detail::missing_copy_value_from;
        bool (*move_value_from_impl)(const void *context, void *memory, ValueView source,
                                     DateTime modified_time) = &ts_data_detail::missing_move_value_from;
        Value (*empty_delta_impl)(const TSRoleTypeRef &binding) = &ts_data_detail::missing_empty_delta;
        Value (*capture_delta_impl)(const TSInputView &in) = &ts_data_detail::missing_capture_delta;
        bool (*delta_has_effect_impl)(const TSOutputView &out,
                                      const ValueView &delta) = &ts_data_detail::missing_delta_has_effect;
        void (*apply_delta_impl)(const TSOutputView &out, const ValueView &delta) =
            &ts_data_detail::missing_apply_delta;
        bool (*clear_collection_impl)(const TSDataView &view,
                                      DateTime modified_time) = &ts_data_detail::noop_clear_collection;
        std::size_t (*indexed_child_count_impl)(const void *context,
                                                const void *memory) = &ts_data_detail::missing_indexed_size;
        TSRoleTypeRef (*indexed_child_binding_impl)(
            const void *context,
            const void *memory,
            std::size_t index) = &ts_data_detail::missing_indexed_element_binding;
        const void *(*indexed_child_memory_impl)(
            const void *context,
            const void *memory,
            std::size_t index) = &ts_data_detail::missing_indexed_element_memory;
        void *(*mutable_indexed_child_memory_impl)(
            const void *context,
            void *memory,
            std::size_t index) = &ts_data_detail::missing_mutable_indexed_element_memory;
        bool indexed_child_growth{false};
        /** Whether a reader that newly samples this strategy's current value
            reads a delta from it. A window answers false: its sample has no
            delta, even for a value arriving in that cycle (TYPE-11,
            hgraph#2240). Lets a caller choose a window's sampled read without
            exporting the value first. */
        bool sample_has_delta{true};
        /** The bridge's Python-authoring table for this strategy (RFC 0035);
            ``none`` answers the throwing default. */
        PythonTSDataFamily python_family{PythonTSDataFamily::none};
        // Required for every representation that can reach a Python-authored
        // node. Structural strategies recurse through each child's TSDataOps;
        // Python facades must never reconstruct shapes by switching on kind.
        // Opaque references (RFC 0035): the type layer forwards them, the
        // bridge converts them; the defaults throw the missing-op error.
        bool (*from_python_impl)(const void *context, void *memory, PyRef source,
                                 DateTime modified_time) = &ts_data_detail::missing_from_python;
        PyNewRef (*to_python_impl)(const void *context,
                                   const void *memory) = &ts_data_detail::missing_to_python;
        PyNewRef (*delta_to_python_impl)(const void *context,
                                         const void *memory,
                                         DateTime evaluation_time) = &ts_data_detail::missing_delta_to_python;
        // The CURRENT VALUE in the form a delta of it has (RFC 0050). A
        // bound input's delta is sometimes its target's current value and
        // not the target's own delta: a sampled rebind, where the target
        // last ticked in an earlier cycle. The live endpoint says how that
        // value reads as a delta. Null means "as ``to_python_impl`` gives
        // it", which holds wherever the two forms agree. An atomic TS
        // installs its own: the value of a tick whose Optional is unset
        // reads ``None``, and its delta reads ``Null``. A strategy with
        // children installs its own too, exporting each child through the
        // child's, so that a sampled aggregate keeps the form all the way
        // down. A window installs one that gives ``None``: a sampled window
        // has no delta, even for a value arriving in that cycle, and its
        // parent has no update for it (TYPE-11, hgraph#2240). A ``None``
        // child is no update in an aggregate's delta form.
        PyNewRef (*value_as_delta_to_python_impl)(const void *context, const void *memory) = nullptr;
        // The delta of a position whose link, or a link above it, re-pointed
        // in this cycle (TS-15): ``move`` holds this strategy's view and what
        // the input showed there before. Asked only of a strategy that is or
        // contains a set or dictionary; everything else reads its sampled
        // value. A strategy with children hands each child's own pair to the
        // child's operation (hgraph#2620).
        PyNewRef (*moved_delta_to_python_impl)(const detail::SampledMove &move) =
            &ts_data_detail::missing_moved_delta_to_python;
        // User-facing rendering owned by this live TSData strategy. The
        // canonical implementation delegates to the current value's ValueOps
        // table. Structurally distinct TS representations that share a value
        // schema (notably TS[CompoundScalar] and TSB[TimeSeriesSchema]) can
        // install their own spelling without kind branches in semantic
        // consumers.
        std::string (*to_string_impl)(const TSDataView &view) =
            &ts_data_detail::default_to_string;
    };

    struct TSSDataOps : TSDataOps
    {
        std::size_t (*size_impl)(const void *context, const void *memory) = &ts_data_detail::missing_slot_size;
        std::size_t (*slot_capacity_impl)(const void *context,
                                          const void *memory) = &ts_data_detail::missing_slot_capacity;
        bool (*slot_occupied_impl)(const void *context, const void *memory,
                                   std::size_t slot) = &ts_data_detail::missing_slot_predicate;
        bool (*slot_live_impl)(const void *context, const void *memory,
                               std::size_t slot) = &ts_data_detail::missing_slot_predicate;
        bool (*slot_added_impl)(const void *context, const void *memory,
                                std::size_t slot) = &ts_data_detail::missing_slot_predicate;
        bool (*slot_removed_impl)(const void *context, const void *memory,
                                  std::size_t slot) = &ts_data_detail::missing_slot_predicate;
        /** Return the first added/removed slot after ``previous``; ``TS_DATA_NO_CHILD_ID`` starts iteration. */
        std::size_t (*next_added_slot_impl)(const void *context, const void *memory,
                                            std::size_t previous) =
            &ts_data_detail::missing_next_delta_slot;
        std::size_t (*next_removed_slot_impl)(const void *context, const void *memory,
                                              std::size_t previous) =
            &ts_data_detail::missing_next_delta_slot;
        // The binding and address are one projection contract. Aliases must
        // never re-label target storage using their own fixed layout.
        ValueView (*key_at_slot_impl)(const void *context, const void *memory,
                                      std::size_t slot) = &ts_data_detail::missing_key_at_slot;
        bool (*contains_impl)(const void *context, const void *memory,
                              const ValueView &key) = &ts_data_detail::missing_contains_key;
        std::size_t (*find_slot_impl)(const void *context, const void *memory,
                                      const ValueView &key) = &ts_data_detail::missing_find_key_slot;
        /** The slot holding ``key`` whether it is live or removed and awaiting
            erase; ``TS_DATA_NO_CHILD_ID`` when the key is not stored at all.
            ``find_slot_impl`` deliberately sees live keys only, so a consumer
            that must recognise a key removed this cycle -- a target link
            deciding what a re-point added -- had to search the removed slots
            for it, once per key. The key store already answers this by hash. */
        std::size_t (*find_stored_slot_impl)(const void *context, const void *memory,
                                             const ValueView &key) = &ts_data_detail::missing_find_key_slot;
        /** Whether this cycle's change removed ``key``, the membership of
            ``make_removed_values_range_impl``. Null when ``slot_removed_impl``
            answers it for the stored slot; a target link that changed source
            has no slot for a key only its previous source held. */
        bool (*key_removed_impl)(const void *context, const void *memory, const ValueView &key) = nullptr;
        Range<ValueView> (*make_values_range_impl)(const void *context,
                                                   const void *memory) = &ts_data_detail::missing_value_range;
        Range<ValueView> (*make_added_values_range_impl)(const void *context,
                                                         const void *memory) = &ts_data_detail::missing_value_range;
        Range<ValueView> (*make_removed_values_range_impl)(const void *context,
                                                           const void *memory) = &ts_data_detail::missing_value_range;
        SlotTSDataMutationResult (*insert_key_impl)(const void *context, void *memory, const ValueView &key,
                                                    DateTime modified_time) = &ts_data_detail::missing_insert_key;
        SlotTSDataMutationResult (*insert_key_move_impl)(const void *context, void *memory, const ValueView &key,
                                                         DateTime modified_time) =
            &ts_data_detail::missing_insert_key_move;
        SlotTSDataMutationResult (*remove_key_impl)(const void *context, void *memory, const ValueView &key,
                                                    DateTime modified_time) = &ts_data_detail::missing_remove_key;
        SlotTSDataMutationResult (*remove_slot_impl)(const void *context, void *memory, std::size_t slot,
                                                     DateTime modified_time) = &ts_data_detail::missing_remove_slot;
        bool (*touch_impl)(const void *context, void *memory,
                           DateTime modified_time) = &ts_data_detail::missing_touch_slots;
        void (*reserve_impl)(const void *context, void *memory,
                             std::size_t capacity) = &ts_data_detail::missing_reserve_slots;
        void (*subscribe_slot_observer_impl)(const void *context,
                                             void *memory,
                                             SlotObserver *observer) =
            &ts_data_detail::missing_subscribe_slot_observer;
        void (*unsubscribe_slot_observer_impl)(const void *context,
                                               void *memory,
                                               SlotObserver *observer) =
            &ts_data_detail::missing_unsubscribe_slot_observer;
    };

    struct TSDDataOps : TSSDataOps
    {
        /** Membership deltas include keys whose children are invalid; the
         * inherited added/removed surface describes value publication. */
        bool (*membership_slot_added_impl)(const void *, const void *, std::size_t) =
            &ts_data_detail::missing_slot_predicate;
        bool (*membership_slot_removed_impl)(const void *, const void *, std::size_t) =
            &ts_data_detail::missing_slot_predicate;
        std::size_t (*next_membership_added_slot_impl)(const void *, const void *, std::size_t) =
            &ts_data_detail::missing_next_delta_slot;
        std::size_t (*next_membership_removed_slot_impl)(const void *, const void *, std::size_t) =
            &ts_data_detail::missing_next_delta_slot;
        /** True when the dictionary's structural delta window belongs to the supplied evaluation time. */
        bool (*structural_delta_current_impl)(const void *context, const void *memory,
                                              DateTime evaluation_time) =
            &ts_data_detail::no_structural_delta;
        /** True when the slot has supplied a value to downstream consumers.
            Representations with teardown-sensitive children may preserve this
            independently of the child's current validity. */
        bool (*slot_published_impl)(const void *context, const void *memory,
                                    std::size_t slot) = nullptr;
        TSRoleTypeRef (*child_binding_at_slot_impl)(const void *context, const void *memory,
                                                    std::size_t slot) = nullptr;
        const void *(*child_at_slot_impl)(const void *context, const void *memory,
                                          std::size_t slot) = &ts_data_detail::missing_child_at_slot;
        bool (*slot_modified_impl)(const void *context, const void *memory,
                                   std::size_t slot) = &ts_data_detail::missing_slot_predicate;
        /** Return the first modified slot after ``previous`` and below ``limit``; ``TS_DATA_NO_CHILD_ID`` starts iteration. */
        std::size_t (*next_modified_slot_impl)(const void *context, const void *memory,
                                               std::size_t previous, std::size_t limit) =
            &ts_data_detail::missing_next_modified_slot;
        Range<TSDataView> (*make_ts_values_range_impl)(const void *context,
                                                       const void *memory) = &ts_data_detail::missing_ts_data_range;
        Range<ValueView> (*make_valid_keys_range_impl)(const void *context,
                                                       const void *memory) = &ts_data_detail::missing_value_range;
        Range<TSDataView> (*make_valid_ts_values_range_impl)(
            const void *context,
            const void *memory) = &ts_data_detail::missing_ts_data_range;
        Range<ValueView> (*make_modified_keys_range_impl)(const void *context,
                                                          const void *memory) = &ts_data_detail::missing_value_range;
        Range<TSDataView> (*make_modified_ts_values_range_impl)(
            const void *context,
            const void *memory) = &ts_data_detail::missing_ts_data_range;
        Range<TSDataView> (*make_added_ts_values_range_impl)(
            const void *context,
            const void *memory) = &ts_data_detail::missing_ts_data_range;
        Range<TSDataView> (*make_removed_ts_values_range_impl)(
            const void *context,
            const void *memory) = &ts_data_detail::missing_ts_data_range;
        KeyValueRange<ValueView, TSDataView> (*make_ts_kv_range_impl)(const void *context,
                                                                      const void *memory) =
            &ts_data_detail::missing_ts_data_kv_range;
        KeyValueRange<ValueView, TSDataView> (*make_valid_ts_kv_range_impl)(const void *context,
                                                                            const void *memory) =
            &ts_data_detail::missing_ts_data_kv_range;
        KeyValueRange<ValueView, TSDataView> (*make_modified_ts_kv_range_impl)(const void *context,
                                                                               const void *memory) =
            &ts_data_detail::missing_ts_data_kv_range;
        KeyValueRange<ValueView, TSDataView> (*make_added_ts_kv_range_impl)(const void *context,
                                                                            const void *memory) =
            &ts_data_detail::missing_ts_data_kv_range;
        KeyValueRange<ValueView, TSDataView> (*make_removed_ts_kv_range_impl)(const void *context,
                                                                              const void *memory) =
            &ts_data_detail::missing_ts_data_kv_range;
    };

    /**
     * Reset every mutating entry point of a cloned set-surface table back to
     * its throwing default, making the clone a strictly read-only projection
     * (over and above the ``allows_mutation`` gate). This is THE single
     * enumeration of the family's mutators: a new mutating member MUST be
     * stripped here, or every read-only projection cloned from a live table
     * silently keeps it callable — the fail-open hazard the 2026-08-16 audit
     * flagged (the previous inline strip already missed move_value_from,
     * clear_collection, mutable_indexed_child_memory, and reserve).
     * Tracking hooks are deliberately untouched: projections keep dedicated
     * tracking and subscription wiring.
     */
    HGRAPH_EXPORT void strip_to_read_only(TSSDataOps &ops) noexcept;

    /**
     * Live-size window describing an indexed shape's open structural delta.
     *
     * Dynamic ``TSL`` removal is tail truncation (RFC 0031), so the whole
     * structural delta is two lengths: indices in ``[previous_size, size)``
     * were added this cycle and indices in ``[size, previous_size)`` were
     * removed. At most one of the two ranges is non-empty.
     */
    struct IndexedStructuralDelta
    {
        DateTime    time{MIN_DT};      ///< Window time; MIN_DT when no window is open.
        std::size_t previous_size{0};  ///< Live size when the window opened.
        std::size_t size{0};           ///< Live size now.
    };

    /**
     * Extension ops for TSData shapes with indexed element access.
     *
     * Fixed and dynamic TSL can share this view-facing surface while keeping
     * separate storage-specific implementations underneath.
     */
    struct IndexedTSDataOps : TSDataOps
    {
        std::size_t (*size_impl)(const void *context, const void *memory) = &ts_data_detail::missing_indexed_size;
        /** Optional dense delta index surface. Null retains the generic child-time scan. */
        std::size_t (*modified_index_count_impl)(const void *context, const void *memory) = nullptr;
        std::size_t (*modified_index_at_impl)(const void *context, const void *memory,
                                              std::size_t ordinal) = nullptr;
        TSRoleTypeRef (*element_binding_impl)(
            const void *context,
            const void *memory,
            std::size_t index) = &ts_data_detail::missing_indexed_element_binding;
        const void *(*element_memory_impl)(
            const void *context,
            const void *memory,
            std::size_t index) = &ts_data_detail::missing_indexed_element_memory;
        void *(*mutable_element_memory_impl)(
            const void *context,
            void *memory,
            std::size_t index) = &ts_data_detail::missing_mutable_indexed_element_memory;

        // Optional dynamic-list surface (RFC 0031). Null is the fixed-shape
        // answer: no structural delta, no retained tail, and no resize. Same
        // nullable-hook idiom as the dense delta index surface above.

        /** Open structural-delta window, or a default when the shape has none. */
        IndexedStructuralDelta (*structural_delta_impl)(const void *context,
                                                        const void *memory) = nullptr;
        /** Element memory for a live OR retained (removed this cycle) index. */
        const void *(*retained_element_memory_impl)(const void *context, const void *memory,
                                                    std::size_t index) = nullptr;
        /** Grow or truncate the live list at ``modified_time``. */
        void (*resize_impl)(const void *context, void *memory, std::size_t size,
                            DateTime modified_time, TSLRegrowth regrowth) = nullptr;
        /** Positions invalidated in place or truncated in the current cycle. */
        Range<std::size_t> (*removed_positions_impl)(const void *, const void *) = nullptr;
    };

    struct TSWDataOps : TSDataOps
    {
        void (*replace_samples_impl)(const void *, void *, const ValueView &,
                                      std::span<const DateTime>, DateTime) =
            &ts_data_detail::missing_window_replace_samples;
        // Required window surface: defaults throw with the member's name so a
        // strategy that forgets an install fails loudly instead of crashing
        // through a null fn-ptr (audit finding, 2026-08-16).
        std::size_t (*size_impl)(const void *context,
                                 const void *memory) = &ts_data_detail::missing_window_size;
        // As with keyed slots, a projected window value's binding and address
        // are one contract. Forwarding strategies must preserve both.
        ValueView (*element_at_impl)(const void *context, const void *memory,
                                     std::size_t index) = &ts_data_detail::missing_window_element;
        DateTime (*time_at_impl)(const void *context, const void *memory,
                                 std::size_t index) = &ts_data_detail::missing_window_time;
        ValueView (*time_element_at_impl)(const void *context, const void *memory,
                                          std::size_t index) = &ts_data_detail::missing_window_time_element;
        std::size_t (*capacity_impl)(const void *context,
                                     const void *memory) = &ts_data_detail::missing_window_capacity;
        bool (*full_impl)(const void *context, const void *memory) = &ts_data_detail::missing_window_full;
        void (*push_impl)(const void *context, void *memory, const ValueView &source,
                          DateTime modified_time) = &ts_data_detail::missing_window_push;
        void (*clear_impl)(const void *context, void *memory,
                           DateTime modified_time) = &ts_data_detail::missing_window_clear;
        // Optional capabilities: null means the strategy does not track the
        // fact, and the window views degrade gracefully (no cleared/evicted
        // reporting). Same null-slot idiom as ValueOps optional hooks.
        DateTime (*cleared_time_impl)(const void *context, const void *memory) = nullptr;
        // The element most recently evicted by overflow or expiry (hgraph's
        // removed_value): the time it fell out plus its value memory
        // (nullptr when nothing has been evicted yet).
        DateTime (*evicted_time_impl)(const void *context, const void *memory) = nullptr;
        ValueView (*evicted_element_impl)(const void *context, const void *memory) = nullptr;
        /** Drop duration samples outside the closed window. Fixed-count windows return false. */
        bool (*expire_impl)(const void *context, void *memory, DateTime modified_time) =
            &ts_data_detail::missing_window_expire;
        DateTime (*replaced_time_impl)(const void *, const void *) = nullptr;
        // Borrow a canonical child change, including a full snapshot on a sampled bind.
        ValueView (*change_view_impl)(const void *, const void *, DateTime, bool snapshot) = nullptr;
        void (*apply_window_delta_impl)(const void *, void *, bool, const ValueView &, const IndexedValueView &,
                                        DateTime) = &ts_data_detail::missing_window_apply_delta;
        Range<ValueView> (*removed_values_impl)(const void *, const void *, DateTime) =
            [](const void *, const void *, DateTime) -> Range<ValueView> { return {}; };
        Range<DateTime> (*removed_value_times_impl)(const void *, const void *, DateTime) =
            [](const void *, const void *, DateTime) -> Range<DateTime> { return {}; };
    };
}  // namespace hgraph

#endif  // HGRAPH_CPP_TS_DATA_OPS_H
