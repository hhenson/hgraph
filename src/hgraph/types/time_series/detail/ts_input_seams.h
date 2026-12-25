#ifndef HGRAPH_TYPES_TIME_SERIES_DETAIL_TS_INPUT_SEAMS_H
#define HGRAPH_TYPES_TIME_SERIES_DETAIL_TS_INPUT_SEAMS_H

#include <hgraph/types/time_series/ts_data/base_view.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_type_ref.h>
#include <hgraph/types/value/value_type_ref.h>

#include <cstddef>
#include <cstdint>

/**
 * Private seams of the TS input facades (RFC 0035, PR 5): what the bridge's
 * ``ts_input_conversions.cpp`` needs from a non-peered TSB / TSL input
 * binding and from a target link, with no Python in it. The binding context
 * and the link storage stay private to ``ts_input.cpp`` and
 * ``ts_input/target_link_ops.cpp``; the bridge converts what the seams
 * answer. Private to ``hgraph_runtime``.
 */
namespace hgraph
{
    class TSOutputView;
    struct TSValueTypeMetaData;
}  // namespace hgraph

namespace hgraph::ts_input_seams
{
    // -- non-peered TSB / TSL input bindings (ts_input.cpp) ---------------------
    // ``context`` is the binding context the facade's ops carry. Children are
    // reached through their own erased TSDataOps (``input_child_type``); a
    // bound target-link child answers the producer's storage type and
    // memory, an owned child its local storage.
    [[nodiscard]] const TSValueTypeMetaData &input_schema(const void *context) noexcept;
    /** The endpoint-shape table (its ``to_python`` / ``delta_to_python`` slots). */
    [[nodiscard]] const detail::TSInputEndpointOps &input_endpoint_ops(const void *context) noexcept;
    /** The value-projection binding (what the ``to_python`` value slot converts). */
    [[nodiscard]] ValueTypeRef input_value_binding(const void *context) noexcept;
    /** The delta-projection binding (the TSB delta bundle / TSL delta map). */
    [[nodiscard]] ValueTypeRef input_delta_binding(const void *context) noexcept;
    [[nodiscard]] std::size_t input_child_count(const void *context) noexcept;
    [[nodiscard]] TSRoleTypeRef input_child_type(const void *context, const void *memory, std::size_t index) noexcept;
    [[nodiscard]] const void *input_child_memory(const void *context, const void *memory, std::size_t index) noexcept;
    /** Keyed children retain their link facade for sampled and withdrawal deltas. */
    [[nodiscard]] TSDataView input_child_delta_source(const void *context, const void *memory, std::size_t index) noexcept;
    /** True when child ``index`` was modified at the parent's last modified time. */
    [[nodiscard]] bool input_child_modified(const void *context, const void *memory, std::size_t index);
    /** The TSL delta's ordinal key for child ``index``. */
    [[nodiscard]] std::int64_t input_list_ordinal_key(const void *context, std::size_t index) noexcept;

    // -- target links (ts_input/target_link_ops.cpp) ----------------------------
    /** The bound target output's data view, or an empty view when unbound. */
    [[nodiscard]] TSDataView target_link_target_view(const void *context, const void *memory);
    [[nodiscard]] bool target_link_sampled(const void *context, const void *memory, DateTime time);
    [[nodiscard]] bool target_link_transition(const void *context, const void *memory, DateTime time);
    /** The producer this link showed before its current transition (P5). */
    [[nodiscard]] TSDataView target_link_previous_target_view(const void *context, const void *memory);
    /** The producer this link shows now (P1); empty when unbound. */
    [[nodiscard]] TSDataView target_link_producer_view(const void *context, const void *memory);
    /** An edit a vacant producer still contributes to a containing list. */
    enum class VacantEdit { None, Clear, List };
    [[nodiscard]] VacantEdit target_link_vacant_edit(const void *context, const void *memory,
                                                     const TSDataView &producer, DateTime time);
    /** The aggregate edit including any sampled change of producer. */
    [[nodiscard]] ValueView target_link_collection_delta(const void *context, const void *memory, DateTime time);
    [[nodiscard]] Range<ValueView> target_link_removed_keys(const void *context, const void *memory);
    [[nodiscard]] TSDataView target_link_set_target_view(const void *context, const void *memory);
    [[nodiscard]] Range<ValueView> target_link_added_set_keys(const void *context, const void *memory);
    [[nodiscard]] Range<ValueView> target_link_removed_set_keys(const void *context, const void *memory);
    /** The target output a delta applied through the link lands on (the
        write-through of ``apply_delta``); throws when the link is unbound. */
    [[nodiscard]] TSOutputView target_link_delta_target(const void *context, const TSOutputView &output);
    /** Reconcile the clocks of every link between ``output`` and ``target`` after a
        delta or result wrote directly to the producer. */
    void sync_target_link_after_write(const TSOutputView &output, const TSOutputView &target);
    /** The same for a link's data view: a generic mark or clear written
        through a nested writer's link onto its target (hgraph#2241). */
    void sync_target_link_after_write(const TSDataView &link_view, const TSDataView &target, DateTime modified_time);
    /** Reconcile a link that follows a dictionary, bundle or list after a nested child cancels. */
    void sync_cancelled_link(Notifiable &observer, const TSDataTracking &producer, DateTime modified_time);
}  // namespace hgraph::ts_input_seams

#endif  // HGRAPH_TYPES_TIME_SERIES_DETAIL_TS_INPUT_SEAMS_H
