#ifndef HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H
#define HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H

#include "../ts_input/impl/held_producer.h"

#include <hgraph/types/time_series/ts_input/target_link_structural_state.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value_hash.h>

#include <ankerl/unordered_dense.h>

namespace hgraph::detail
{
    /** Stands in for a stopped link during the cycle of the cut: at the
        producer it showed, and in the follower list of its relay. It hears
        what the link would have heard, in the same order. A clear, a move or
        an end can each precede the others, and all of them can precede the
        return of the link. While it is subscribed, an evaluation that defers
        its writes records them for the returning link too. */
    struct TSInputTargetRetainedWitness final : TSInputTargetEndpointFollower, TSInputTargetHeldProducer
    {
        TSInputTargetRetainedWitness() noexcept = default;
        ~TSInputTargetRetainedWitness() override;

        void watch(TSInputTargetLinkStorage *endpoint, const TSOutputHandle &source, DateTime now);
        void notify(DateTime when) override;
        void producer_changed(TSInputTargetLinkProducerMove &move) override;
        void producer_left(bool value_withdrawn) noexcept override;
        void endpoint_expired() noexcept override;
        void endpoint_relocated(const TSInputTargetLinkStorage &previous,
                                TSInputTargetLinkStorage &endpoint) noexcept override;

        /** Whether the value that the link showed was withdrawn since the cut:
            its producer cleared, or a relay moved, was cleared or was replaced
            while it still led there. The end of a producer or of a relay is
            none of these. A stopped relay passes a move on only when it
            returns, so this also asks the relays that are stopped. */
        [[nodiscard]] bool withdrawn_since_cut() const noexcept;
        /** Whether the link would have lost its way to the producer since the
            cut, because an endpoint between them ended. The producer can live
            on, so its handle does not tell. This asks the stopped relays too. */
        [[nodiscard]] bool detached_since_cut() const noexcept;

        TSInputTargetLinkStorage  *relay{nullptr};
        const TSValueTypeMetaData *schema{nullptr};
        bool                       withdrawn{false};
        bool                       detached{false};
    };

    /** The route of a forwarding link that a list cut stopped. The link owns
        it, so every list above the link, and every link that follows it, reads
        the same state whichever list was cut or grows first. */
    struct TSInputTargetRetainedRoute
    {
        TimeSeriesReference target{};
        // What the link showed. The endpoint may follow another producer
        // while the link is stopped.
        TimeSeriesReference producer{};
        /** The cut's cycle. Only growth in the same cycle can use the route. */
        DateTime time{MIN_DT};
        DateTime sample_time{MIN_DT};
        DateTime producer_time{MIN_DT};
        bool     sampled{false};
        bool     writes_parent{false};
        bool     producer_notified{false};
        bool     had_value{false};
        /** The net key-set edits of this cycle at the cut, unless a deferral
            scope had still to publish them. Growth replays only what changed
            after them. */
        ankerl::unordered_dense::set<Value, ValueHash, ValueEqual> seen_keys{};
        bool     seen_keys_clear{false};
        /** A kept follower shows ``producer`` through this stopped link. */
        bool     followed{false};
        /** On the relay chain that growth is walking. */
        bool     visiting{false};
        TSInputTargetRetainedWitness witness{};
    };

    /** Record the route of each live forwarding link below ``root``, before a cut stops it. */
    void retain_bindings(const TSDataView &root, DateTime now);
    /** Reconnect the links below ``root`` that a cut in this cycle stopped.
        A link that is still below another cut keeps its route. */
    void revive_bindings(const TSDataView &root, DateTime now);
    /** The value at ``root`` was replaced: forget every route below it, also
        in positions that are cut, and move the followers kept on them away. */
    void discard_bindings(const TSDataView &root, DateTime now);
}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H
