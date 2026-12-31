#ifndef HGRAPH_CPP_TS_INPUT_IMPL_HELD_PRODUCER_H
#define HGRAPH_CPP_TS_INPUT_IMPL_HELD_PRODUCER_H

#include <hgraph/types/time_series/ts_output/base_view.h>

namespace hgraph::detail
{
    /**
     * A producer that a record of one cycle names after the link stopped
     * showing it. The subscription drops the name when the producer ends. The
     * producer's first tick of a later cycle releases it.
     */
    struct TSInputTargetHeldProducer : Notifiable
    {
        TSInputTargetHeldProducer() noexcept = default;
        TSInputTargetHeldProducer(const TSInputTargetHeldProducer &) = delete;
        TSInputTargetHeldProducer &operator=(const TSInputTargetHeldProducer &) = delete;
        ~TSInputTargetHeldProducer() override { release(); }

        void hold(const TSOutputHandle &source, DateTime now)
        {
            release();
            if (source.bound()) { source.data_view().subscribe(this); }
            producer = source;
            time = now;
        }

        void release() noexcept
        {
            if (producer.bound())
            {
                const auto source = producer.data_view();
                if (source.valid() && source.tracking().observers.contains(this)) { source.unsubscribe(this); }
            }
            producer.reset();
        }

        void notify(DateTime when) override
        {
            if (when > time) { release(); }
        }

        void source_invalidated(const TSDataTracking *) noexcept override { producer.reset(); }

        TSOutputHandle producer{};
        DateTime       time{MIN_DT};
    };
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_INPUT_IMPL_HELD_PRODUCER_H
