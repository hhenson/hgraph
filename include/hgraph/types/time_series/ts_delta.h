#ifndef HGRAPH_TYPES_TIME_SERIES_TS_DELTA_H
#define HGRAPH_TYPES_TIME_SERIES_TS_DELTA_H

#include <hgraph/hgraph_export.h>
#include <hgraph/util/date_time.h>
#include <hgraph/types/time_series/ts_output/apply_value.h>
#include <hgraph/types/time_series/ts_data/current_state_ops.h>

#include <optional>

namespace hgraph
{
    class TSDataView;
    class TSWDataView;
    class TSInputView;
    class TSOutputView;
    struct TSValueTypeMetaData;
    struct ValueTypeMetaData;
    class ValueView;
    class Value;

    /**
     * Runtime, type-erased per-cycle delta capture / apply — the schema-as-data
     * twin of the compile-time ``ts_delta<S>`` (``static_node.h``). Both dispatch
     * through the live endpoint's ``TSDataOps`` table and recurse through child
     * ops, so a single (non-templated) API serves every replayable time-series
     * schema — the basis for the erased ``replay`` / ``record`` utility nodes.
     *
     * ``capture_delta`` reads a live input and **rebuilds** the canonical delta
     * ``Value`` whose schema is ``in.schema()->delta_value_schema`` (via the
     * value-layer builders, so the result is owned and copyable — the runtime's
     * transient delta storage omits value-layer copy hooks, so a direct copy of
     * ``delta_value()`` is not safe). ``apply_delta`` is the inverse: it re-creates
     * output ticks from such a canonical delta ``Value``.
     *
     * The canonical per-kind delta shape (``type_registry.cpp``):
     *   ``TS<T>`` / ``SIGNAL`` -> scalar; ``TSW<T>`` -> ``Bundle{cleared, added, removed, replacement?}``; ``TSS<T>`` ->
     *   ``Bundle{added: Set<T>, removed: Set<T>}``; ``TSD<K,V>`` ->
     *   ``Bundle{removed: Set<K>, modified: Map<K, delta(V)>}``;
     *   ``TSL<C,N>`` and ``TSL<C>`` -> ``Bundle{removed: Set<int>, modified:
     *   Map<int, delta(C)>, size_modified: int?}``;
     *   ``TSB{f...}`` ->
     *   ``Bundle{f: delta(f)...}`` (recursive in children).
     *
     * ``REF`` throws a clear ``std::logic_error``: it is a separate
     * reference-binding surface rather than ordinary value replay.
     */
    [[nodiscard]] HGRAPH_EXPORT Value capture_delta(const TSInputView &in);

    /** ``capture_delta`` plus the dictionary membership that has no value to
        show, at any depth: a member added without one is an unset ``modified``
        entry, and one removed before it had one is in ``removed``. For replaying
        what an author wrote; a recording of what was observed omits both, as
        ``delta_value`` does. Applied to an output that lacks the member, the
        unset entry adds it and ticks no child. */
    [[nodiscard]] HGRAPH_EXPORT Value capture_delta_with_members(const TSInputView &in);

    /** Forward this cycle's live changes between matching time-series endpoints.
        An explicitly withdrawn child is distinguishable from an omitted sparse
        edit while the source endpoint is available. A root that lost its value
        reads unmodified and is forwarded as a withdrawal too. */
    HGRAPH_EXPORT void forward_delta(const TSOutputView &out, const TSInputView &in);

    /** Capture the portable change directly from owned or bound window storage.
        The returned value owns its removed samples and their original timestamps. */
    [[nodiscard]] HGRAPH_EXPORT Value capture_window_delta(const TSWDataView &window, DateTime evaluation_time);

    /** Accepts or rejects one key of a TSD while its delta is captured. */
    using DeltaKeySelector = bool (*)(const void *context, const ValueView &key);

    /**
     * ``capture_delta`` over a TSD, restricted to the keys ``selects`` accepts.
     *
     * A distributed ``map_`` sends each worker the same delta an ordinary
     * capture would produce, minus the keys another worker owns (RFC 0037).
     * Doing that by capturing the whole delta and splitting it afterwards
     * would rebuild every element delta only to discard most of them; this
     * builds each one directly.
     *
     * A null ``selects`` is exactly ``capture_delta``. The selector is a
     * function pointer and a context rather than a ``std::function`` because
     * it runs once per key per cycle and the per-tick path does not allocate.
     */
    [[nodiscard]] HGRAPH_EXPORT Value capture_dict_delta_where(const TSInputView &in,
                                                               DeltaKeySelector selects,
                                                               const void *context);

    /** Rebuild a canonical delta containing every currently-valid value.
        Unlike ``capture_delta``, this is independent of per-cycle modified
        flags and is used when a transport first observes an already-partial
        composite input. */
    [[nodiscard]] HGRAPH_EXPORT Value capture_current_delta(const TSInputView &in);

    /** True when a captured delta represents an externally observable tick.
        This includes invalid structural-removal and pre-valid tick-window
        events, while excluding scheduling-only empty structural deltas. */
    [[nodiscard]] HGRAPH_EXPORT bool delta_is_observable(
        const TSInputView &in, const ValueView &delta);

    /** True when a node that passes on the changes of ``in`` has one to pass on
        this cycle. That is a tick of a valid input, or the loss of a source
        that showed members of a set or dictionary (TS-15, TS-17). A set or
        dictionary input reports such a loss itself. A bundle or list reads
        unmodified and reports nothing, so the members come from what it showed
        before the cycle. The next source lists its members as added and removes
        none, so a node that skips the loss keeps the old members (hgraph#2466,
        hgraph#2490). No other kind has a loss to pass on. */
    [[nodiscard]] HGRAPH_EXPORT bool has_change_to_forward(const TSInputView &in);

    /** The delta of the change ``has_change_to_forward`` reports. It is
        ``capture_delta``, and for a bundle or list that lost its source, at the
        root or inside one that is still valid, the removals of the members of
        each set and dictionary in it. It names no other child of a lost one:
        those keep their last value. */
    [[nodiscard]] HGRAPH_EXPORT Value capture_change_to_forward(const TSInputView &in);

    /** Write that change to ``out``. A lost source takes every member of
        ``out`` along, also those an earlier skipped tick left there. */
    HGRAPH_EXPORT void forward_change(const TSOutputView &out, const TSInputView &in);

    /** Empty each set and dictionary at or below ``data`` that holds a value.
        A scalar beside them in a bundle or list keeps its value. */
    HGRAPH_EXPORT void clear_members(const TSDataView &data, DateTime evaluation_time);

    /** ``clear_members`` for each part of ``out`` whose bundle or list in ``in``
        has no source. A caller that writes the delta of ``in`` itself needs it:
        that delta names no such loss. */
    HGRAPH_EXPORT void clear_lost_structures(const TSOutputView &out, const TSInputView &in);

    namespace ts_data_detail
    {
        /** The delta of a valid bundle or list together with the withdrawals of
            the bundles and lists inside it that lost their source. None when no
            such child did: ``capture_delta`` is the whole change then. */
        [[nodiscard]] HGRAPH_EXPORT std::optional<Value> capture_with_lost_children(const TSInputView &in);
    }

    /** Validate the portable window change set before mutating a destination.
        An arrival is represented by a zero-or-one list. Each removal owns its
        value and original evaluation time, in oldest-first order. */
    HGRAPH_EXPORT void validate_window_delta(const TSValueTypeMetaData &schema, const ValueView &delta);

    /** How long a change may make an unbounded list. A few characters of text
        can name any length, so a change read from text is given a limit. */
    struct ListGrowthLimit
    {
        std::size_t      size{0};
        std::string_view setting{};  ///< what an error names as the way to change it
    };

    /** Where a position is in a change, for an error to name. */
    struct DeltaPath
    {
        const DeltaPath *parent{nullptr};
        std::string_view field{};  ///< empty for an element of a list or dictionary
    };

    /** The position a change is checked against before any of it is written. */
    struct DeltaTarget
    {
        const TSOutputView *out{nullptr};    ///< null where the change creates the position
        DateTime            now{MIN_DT};     ///< the cycle the change is for
        bool                changed{false};  ///< an earlier part of the same change writes it
        const ListGrowthLimit *growth{nullptr};  ///< null where lists may grow to any length
        const DeltaPath       *path{nullptr};    ///< null at the root of the change
    };

    /** Raise for a canonical delta of ``schema`` that ``apply_delta`` would
        refuse at ``target``: a set or dictionary delta with an unset field, a
        list position outside the declared size, or a window delta that is
        malformed or does not fit what the window holds, at any depth. With
        ``target.growth``, also for a length or a position that would make an
        unbounded list longer than both that limit and what it holds. A caller
        that must change nothing on failure asks before it applies the first
        change. */
    HGRAPH_EXPORT void validate_delta(const TSValueTypeMetaData &schema, const ValueView &delta,
                                      const DeltaTarget &target);

    /** The same question for a whole value of ``schema`` and
        ``apply_current_value``: a window's value can be longer than the window. */
    HGRAPH_EXPORT void validate_current_value(const TSValueTypeMetaData &schema, const ValueView &value);

    /**
     * True when ``apply_delta`` cannot merge ``delta`` into the changes ``out``
     * has already made this cycle, so the caller must apply it in a later one.
     *
     * A repeated write normally merges: a ``TS`` keeps the last value and
     * collection edits are netted. These cannot be:
     *
     * - a second change to a ``TSW``, which takes one per cycle;
     * - re-adding a ``TSD`` key removed this cycle, unless its child is a ``TS``;
     * - growing a ``TSL`` truncated this cycle.
     *
     * The last two reuse the retained child, so anything the new delta leaves
     * out would keep its value from before the removal. Reads only. An unbound
     * ``out`` is a logic error, as it is for ``apply_delta``.
     */
    [[nodiscard]] HGRAPH_EXPORT bool delta_conflicts(const TSOutputView &out, const ValueView &delta);

    /** Apply a recorded publication. A present structural delta can publish without a
        change to any child. An omitted child has no publication of its own. */
    HGRAPH_EXPORT void apply_observed_delta(const TSOutputView &out, const ValueView &delta);

    /**
     * Apply a whole current value to a time-series output.
     *
     * This is the current-value counterpart to ``apply_delta``. It accepts the
     * time-series schema's value-layer shape and recurses through collection
     * children so non-peered structures such as fixed ``TSL`` and ``TSB`` can be
     * materialized from ordinary value-layer containers.
     */
    [[nodiscard]] HGRAPH_EXPORT bool current_value_schema_compatible(
        const TSValueTypeMetaData &schema, const ValueTypeMetaData &value_schema);

    /** Reconcile a publication/snapshot output with a live source TSData tree. */
    HGRAPH_EXPORT void reconcile_current_state(
        const TSOutputView &target, const TSInputView &source,
        TSCurrentReconcileOptions options = {});
    HGRAPH_EXPORT void reconcile_current_state(
        const TSOutputView &target, const TSDataView &source,
        TSCurrentReconcileOptions options = {});

    namespace detail
    {
        /** Rebuild a canonical delta from a live TSDataView's current state. */
        [[nodiscard]] HGRAPH_EXPORT Value capture_current_delta(const TSDataView &data, DateTime evaluation_time);

        struct SampledMove;
        /** The delta of a position whose link re-pointed in this cycle, against
            what it showed before. */
        [[nodiscard]] Value capture_move_delta(const SampledMove &move);

        /** Rebuild a canonical delta for a keyed target link at ``evaluation_time``. */
        [[nodiscard]] Value capture_target_link_keyed_delta(const TSDataView &link_view, DateTime evaluation_time,
                                                            bool sampled);
    }  // namespace detail
}  // namespace hgraph

#endif  // HGRAPH_TYPES_TIME_SERIES_TS_DELTA_H
