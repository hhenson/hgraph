#ifndef HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H
#define HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H

#include <hgraph/types/time_series/ts_output/base_view.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value_hash.h>

#include <ankerl/unordered_dense.h>

#include <cstdint>

namespace hgraph::detail
{
    struct TSInputTargetLinkStorage;

    /** Stands in for a stopped link at the producer it showed. The producer
        can clear and end before the link returns, and nothing else would
        still know of the clear. While it is subscribed, an evaluation that
        defers its writes records them for the returning link too. */
    struct TSInputTargetRetainedWitness final : Notifiable
    {
        TSInputTargetRetainedWitness() noexcept = default;
        TSInputTargetRetainedWitness(const TSInputTargetRetainedWitness &) = delete;
        TSInputTargetRetainedWitness &operator=(const TSInputTargetRetainedWitness &) = delete;
        ~TSInputTargetRetainedWitness() override { release(); }

        void watch(const TSOutputHandle &producer, DateTime now);
        void release() noexcept;
        void notify(DateTime time) override;
        void source_invalidated(const TSDataTracking *) noexcept override { producer.reset(); }

        TSOutputHandle producer{};
        DateTime       cut_time{MIN_DT};
        bool           cleared{false};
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
        /** ``TSInputTargetLinkState::withdrawals`` of the followed relay at the cut. */
        std::uint32_t relay_withdrawals{0};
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

    /** Whether the value that ``route`` showed was withdrawn since the cut:
        its producer cleared, or a relay moved, was cleared or was replaced.
        The end of a producer alone is none of these. A stopped relay learns
        of a move only when it returns, so this also asks what it follows. */
    [[nodiscard]] bool withdrawn_since_cut(const TSInputTargetRetainedRoute &route);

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
