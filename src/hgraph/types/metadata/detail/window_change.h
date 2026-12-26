#pragma once

#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_range.h>
#include <hgraph/util/date_time.h>

namespace hgraph
{
    class TSInputView;
    class TSOutputView;

    namespace ts_data_detail
    {
        // A window can stage another representation of its element schema
        // and any concrete alternative of its closed Bundle union.
        [[nodiscard]] inline bool window_accepts_sample(ValueTypeRef element, const ValueView &source) noexcept
        {
            if (!source.has_value()) { return false; }
            if (source.schema() == element.schema()) { return true; }
            const auto &ops = element.ops_ref();
            return ops.concrete_type_impl != nullptr && ops.accepts_source(element, source.binding());
        }

        /** Materialize the same window change for captures and borrowed container children. */
        [[nodiscard]] Value build_window_change(ValueTypeRef binding, bool cleared, ValueView arrival,
                                                bool replacement, Range<ValueView> samples, Range<DateTime> times);

        /** Capture feedback changes for a window or a container of windows. An empty result needs no delivery. */
        [[nodiscard]] Value capture_window_feedback_delta(const TSInputView &input);

        /** Apply feedback arrivals using the receiving window's eviction rules. */
        void apply_window_feedback_delta(const TSOutputView &output, const ValueView &delta);
    }
}
