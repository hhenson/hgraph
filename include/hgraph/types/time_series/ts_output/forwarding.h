#ifndef HGRAPH_TYPES_TIME_SERIES_TS_OUTPUT_FORWARDING_H
#define HGRAPH_TYPES_TIME_SERIES_TS_OUTPUT_FORWARDING_H

#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_output/base_view.h>

#include <stdexcept>

namespace hgraph
{
    /**
     * Resolve the producer shown by a forwarding endpoint.
     *
     * Keyed endpoints return their recorded producer when available. With
     * no producer, return the endpoint so callers can follow its next move.
     * For other types, the walk ends at the producer or an unbound endpoint.
     */
    [[nodiscard]] inline TSOutputView resolve_forwarding_source(TSOutputView source)
    {
        const DateTime evaluation_time = source.evaluation_time();
        const auto next_forwarding_target = [evaluation_time](const TSOutputHandle &handle) {
            if (!handle.bound()) { return TSOutputHandle{}; }
            const TSOutputView view = handle.view(evaluation_time);
            if (!view.forwarding()) { return TSOutputHandle{}; }
            const TSOutputHandle target = view.forwarding_target();
            return target.bound() ? target : TSOutputHandle{};
        };

        TSOutputHandle tortoise = source.handle();
        TSOutputHandle hare = source.handle();
        while (source.bound() && source.forwarding())
        {
            const auto &data = source.data_view();
            // Every link that records a producer resolves in one step (P2);
            // only links without one (none in a live graph) hop.
            if (const auto *link = detail::target_link_storage(data); link != nullptr && link->tracks_producer())
            {
                const auto producer = link->tracks_keyed_producer() ? detail::keyed_link_producer(data)
                                                                    : link->producer_output();
                if (producer.bound()) { return producer.view(evaluation_time); }
                break;
            }
            TSOutputHandle target = source.forwarding_target();
            if (!target.bound()) { break; }
            source = target.view(evaluation_time);

            tortoise = next_forwarding_target(tortoise);
            hare = next_forwarding_target(hare);
            if (hare.bound()) { hare = next_forwarding_target(hare); }
            if (tortoise.bound() && hare.bound() && tortoise.same_as(hare))
            {
                throw std::logic_error("Time-series forwarding output cycle");
            }
        }
        return source;
    }
}  // namespace hgraph

#endif  // HGRAPH_TYPES_TIME_SERIES_TS_OUTPUT_FORWARDING_H
