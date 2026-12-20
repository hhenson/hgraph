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
        /** Materialize the same window change for captures and borrowed container children. */
        [[nodiscard]] Value build_window_change(ValueTypeRef binding, bool cleared, ValueView arrival,
                                                bool replacement, Range<ValueView> samples, Range<DateTime> times);

        /** Capture feedback changes for a window or a container of windows. An empty result needs no delivery. */
        [[nodiscard]] Value capture_window_feedback_delta(const TSInputView &input);

        /** Apply feedback arrivals using the receiving window's eviction rules. */
        void apply_window_feedback_delta(const TSOutputView &output, const ValueView &delta);
    }
}
