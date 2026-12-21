#pragma once

#include <hgraph/python/conversion.h>

namespace hgraph::python_bridge
{
    /** True while exporting a TSOutputView delta (suppresses withdrawn forwarding outputs). */
    [[nodiscard]] bool exporting_output_delta() noexcept;

    /** A sampled endpoint's own delta: its value in the form a delta has
        (RFC 0050). Where that form has no update, as for a window, the
        endpoint keeps its value, the direct rebind contract. A collection
        exports its children through ``value_as_delta_to_python`` instead,
        so a sampled window inside it has no update (TYPE-11, hgraph#2240). */
    [[nodiscard]] nb::object sampled_endpoint_delta_to_python(const TSDataView &view);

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
