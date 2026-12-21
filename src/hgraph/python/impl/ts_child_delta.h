#pragma once

#include <hgraph/python/conversion.h>

namespace hgraph::python_bridge
{
    /** True while exporting a TSOutputView delta (suppresses withdrawn forwarding outputs). */
    [[nodiscard]] bool exporting_output_delta() noexcept;

    /** A dictionary whose children are windows. */
    [[nodiscard]] bool is_window_dictionary(const TSDataView &view) noexcept;

    /** The modified map a sampled dictionary of windows publishes: each window
        that arrives or clears on this cycle, as its arrival (None for a clear).
        Held history is not an arrival and a quiet window has no key
        (hgraph#2240). */
    [[nodiscard]] nb::dict sampled_window_dict_modified(const TSDataView &view, DateTime evaluation_time);

    /** A window's arrival on this cycle, or None. */
    [[nodiscard]] nb::object window_arrival_to_python(const TSDataView &window, DateTime evaluation_time);

    /** A sampled binding's delta: the target's value in the form a delta has
        (RFC 0050), except that a dictionary of windows publishes only its
        windows' changes on this cycle. */
    [[nodiscard]] nb::object sampled_value_as_delta_to_python(const TSDataView &view, DateTime evaluation_time);

    /** An absent handle means the child has no public update. A valid child
        that changed this cycle can explicitly project Python None. The
        enclosing collection selects which children publish a delta. */
    inline nb::object published_child_delta(const TSDataOps &ops, const void *child, DateTime now)
    {
        auto result = take(ops.delta_to_python_impl(ops.context, child, now));
        if (!result.is_none()) { return result; }
        const auto *tracking = ops.tracking_impl(ops.context, child);
        if (tracking && tracking->last_modified_time == now && ops.has_current_value_impl(ops.context, child))
            return result;
        return {};
    }
}
