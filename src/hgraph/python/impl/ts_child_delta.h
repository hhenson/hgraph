#pragma once

#include <hgraph/python/conversion.h>
#include <hgraph/types/time_series/ts_input/target_link.h>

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

    /** A child's entry in a collection's value-as-delta form (RFC 0050).
        A child that holds a value but whose delta form is None, as a
        sampled window's is, has no update: the handle is absent and the
        collection omits the child (TYPE-11, hgraph#2240). A child without a
        value exports None, as in the value form, so a bundle keeps every
        field its scalar needs. */
    inline nb::object sampled_child_update(const TSDataOps &ops, const void *child)
    {
        if (!ops.has_current_value_impl(ops.context, child)) { return nb::none(); }
        auto result = current_value_to_python(ops, child, ValueForm::Delta);
        if (result.is_none()) { return {}; }
        return result;
    }

    /** The delta of a position whose link, or a link above it, re-pointed in
        this cycle: a set or dictionary at any depth reports its change against
        what the input showed there before (TS-15). An absent handle means no
        update. */
    [[nodiscard]] nb::object sampled_move_delta_to_python(const hgraph::detail::SampledMove &move);

    /** ``sampled_child_update`` for data that may hold no value. */
    inline nb::object sampled_child_update_or_absent(const TSDataView &data)
    {
        if (!data.has_current_value()) { return {}; }
        return sampled_child_update(data.ops(), data.data());
    }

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
