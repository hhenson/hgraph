#ifndef HGRAPH_TYPES_TIME_SERIES_DETAIL_SAMPLED_MOVE_H
#define HGRAPH_TYPES_TIME_SERIES_DETAIL_SAMPLED_MOVE_H

#include <hgraph/types/time_series/ts_input/target_link.h>

#include <cstddef>

/**
 * What a position below a re-pointed link reports (TS-14, TS-15,
 * hgraph_spec#195). The link holds the producer it showed before the cycle.
 * A ``SampledMove`` pairs a position's current data with the data the same key,
 * index or field showed there, so a set or dictionary at any depth reports its
 * change against what the input showed. With no prior data, every member is
 * added and none is removed.
 */
namespace hgraph::detail
{
    /** What ``endpoint`` showed before the cycle ``time``: the previous producer
        of a link that moved in it, else the data it still shows. */
    [[nodiscard]] HGRAPH_EXPORT TSDataView shown_before(const TSDataView &endpoint, DateTime time);

    /** The move of a link that re-pointed in the cycle ``time``. */
    [[nodiscard]] HGRAPH_EXPORT SampledMove link_move(const TSInputTargetLinkStorage &link, DateTime time);

    /** The move of the child under ``key``. A key the dictionary did not show
        before the cycle gives a child with no prior data. */
    [[nodiscard]] HGRAPH_EXPORT SampledMove keyed_child_move(const SampledMove &parent, const ValueView &key,
                                                             TSDataView child);
    /** The move of a list position or bundle field. The prior data of a position
        is what the old list held there before the cycle, also when that list
        dropped or added the position in it (hgraph#2507). */
    [[nodiscard]] HGRAPH_EXPORT SampledMove indexed_child_move(const SampledMove &parent, std::size_t index,
                                                               TSDataView child);

    /** The number of positions the prior bundle or list had before the cycle. A
        growing list keeps the ones it dropped in the cycle until the cycle ends.
        One it added in the cycle was never shown. */
    [[nodiscard]] HGRAPH_EXPORT std::size_t positions_before(const SampledMove &move);

    /** A bundle or list with no value. It and everything in it report nothing:
        a value lost with its parent gives no removals (TS-17). */
    [[nodiscard]] HGRAPH_EXPORT bool vacant_structure(const TSDataView &data);

    /** Whether a set or dictionary showed ``key`` before the cycle. */
    [[nodiscard]] HGRAPH_EXPORT bool showed_before(const SampledMove &move, const ValueView &key);

    /** The members a set or dictionary shows now and did not show before, and
        the reverse. The ranges read ``move``, which must outlive them. */
    [[nodiscard]] HGRAPH_EXPORT Range<ValueView> moved_in(const SampledMove &move);
    [[nodiscard]] HGRAPH_EXPORT Range<ValueView> moved_out(const SampledMove &move);
    /** Whether ``key`` is in ``moved_out``, by one lookup in each source. */
    [[nodiscard]] HGRAPH_EXPORT bool key_moved_out(const SampledMove &move, const ValueView &key);
    /** A dictionary's ``moved_out`` keys whose child had published a value. */
    [[nodiscard]] HGRAPH_EXPORT Range<ValueView> withdrawn_keys(const SampledMove &move);
    /** The prior children of ``moved_out``. */
    [[nodiscard]] HGRAPH_EXPORT Range<TSDataView> moved_out_children(const SampledMove &move);
    [[nodiscard]] HGRAPH_EXPORT KeyValueRange<ValueView, TSDataView> moved_out_items(const SampledMove &move);

    /** True when a set or dictionary at or below this position removes a member.
        A position with no value still carries that change (hgraph#2462). */
    [[nodiscard]] HGRAPH_EXPORT bool owes_removals(const SampledMove &move);

    /** True when ``schema`` is or contains a set or a dictionary. */
    [[nodiscard]] HGRAPH_EXPORT bool contains_keyed(const TSValueTypeMetaData *schema) noexcept;
}  // namespace hgraph::detail

#endif  // HGRAPH_TYPES_TIME_SERIES_DETAIL_SAMPLED_MOVE_H
