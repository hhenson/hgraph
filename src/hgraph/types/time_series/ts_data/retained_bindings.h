#ifndef HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H
#define HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H

#include <hgraph/types/time_series_reference.h>

#include <unordered_map>

namespace hgraph::detail
{
    /** Routes of stopped forwarding children in a growing list's retained tail.
        Only a live ownership walk can consume a route. Its key is never dereferenced. */
    class RetainedBindings
    {
      public:
        void remember(const TSDataView &root);
        void revive(const TSDataView &root, TSLRegrowth mode, DateTime now);
        [[nodiscard]] bool empty() const noexcept { return routes_.empty(); }
        void clear() noexcept { routes_.clear(); }
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;

      private:
        struct Route
        {
            TimeSeriesReference target;
            // The endpoint may follow another producer while we are stopped.
            TimeSeriesReference producer;
            DateTime sample_time;
            DateTime producer_time;
            bool sampled;
            bool writes_parent;
            bool producer_notified;
            bool had_value;
        };
        std::unordered_map<const void *, Route> routes_;
    };
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H
