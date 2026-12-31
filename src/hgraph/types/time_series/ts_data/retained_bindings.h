#ifndef HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H
#define HGRAPH_CPP_TS_DATA_RETAINED_BINDINGS_H

#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value_hash.h>

#include <ankerl/unordered_dense.h>

namespace hgraph::detail
{
    struct TSInputTargetLinkStorage;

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
        /** The position was replaced in the cycle ``time`` and withdrew a
            value. Nothing else of the route is left. A follower that returns
            later in the cycle reads this if the old producer has ended. */
        bool     replaced{false};
    };

    /** Whether a sampled move, a clear or a replacement reached ``relay`` in
        this cycle. The end of its producer alone leaves no such record. A
        stopped relay learns of a move only when it returns, so this asks what
        it follows. */
    [[nodiscard]] bool relay_moved(const TSInputTargetLinkStorage *relay, DateTime now);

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
