#ifndef HGRAPH_CPP_TIME_SERIES_ENDPOINT_SCHEMA_H
#define HGRAPH_CPP_TIME_SERIES_ENDPOINT_SCHEMA_H

#include <hgraph/types/metadata/ts_value_type_meta_data.h>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace hgraph
{
    /**
     * Runtime endpoint role overlaid on a time-series schema.
     *
     * The role is deliberately not input-specific. Inputs, REF links, and
     * other endpoint-facing structures all need the same distinction: a
     * structural non-peered prefix, or the peered terminal reached from that
     * prefix.
     */
    enum class TSEndpointRole : std::uint8_t
    {
        Peered,
        NonPeered,
        Local,
    };

    /**
     * Annotated time-series schema used by endpoint plan factories.
     *
     * ``schema`` remains the canonical ``TSValueTypeMetaData`` shape. The
     * endpoint annotation records how runtime endpoint state is constructed for
     * each level of that schema: a non-peered collection prefix or a peered
     * terminal. Once traversal reaches a peered node, that entire subtree is
     * associated with one output peering. A ``Local`` terminal instead holds
     * its own TSData storage for the whole remaining subtree.
     *
     * ``Local`` answers "who owns the time-series STATE" — this endpoint, or
     * the output it is peered with. It is unrelated to ``ValueTypeFlags::Owned``,
     * which answers "how are a scalar's BYTES laid out"; the two are chosen by
     * different factories from different inputs, and a peered endpoint over a
     * carried value is an ordinary combination.
     */
    class HGRAPH_CLASS_EXPORT TSEndpointSchema
    {
      public:
        TSEndpointSchema() noexcept;

        /** Peered terminal for ``schema``; no child annotation is needed. */
        [[nodiscard]] static TSEndpointSchema peered(const TSValueTypeMetaData *schema);

        /** Local terminal for ``schema``; it holds its own TSData storage. */
        [[nodiscard]] static TSEndpointSchema local(const TSValueTypeMetaData *schema);

        /**
         * Non-peered TSB, fixed-size TSL, or dynamic TSD prefix with explicit child
         * endpoint annotations.
         *
         * TSB children are ordered by field index. Fixed TSL children are
         * ordered by list index. A fixed TSL has one homogeneous element
         * schema, but each index may still have a different endpoint
         * topology. For example, one TSL index may be peered as a whole,
         * while another index with the same element schema may remain
         * non-peered and expose deeper peered descendants.
         *
         * A dynamic TSL or TSD has one child annotation: the endpoint topology
         * used for every element/value slot. Use ``non_peered_list`` when
         * every TSL element has the same annotation and ``non_peered_dict``
         * for a dynamic TSD.
         */
        [[nodiscard]] static TSEndpointSchema non_peered(
            const TSValueTypeMetaData       *schema,
            std::vector<TSEndpointSchema>    children);

        /**
         * Non-peered TSL prefix where each list index uses the same element
         * annotation. Fixed lists expand it once per index; dynamic lists
         * retain one annotation for every runtime-created element.
         */
        [[nodiscard]] static TSEndpointSchema non_peered_list(
            const TSValueTypeMetaData *schema,
            const TSEndpointSchema    &element);

        /** Non-peered dynamic TSD prefix with one endpoint annotation for every value slot. */
        [[nodiscard]] static TSEndpointSchema non_peered_dict(
            const TSValueTypeMetaData *schema,
            const TSEndpointSchema    &element);

        [[nodiscard]] bool empty() const noexcept;
        [[nodiscard]] TSEndpointRole role() const noexcept;
        [[nodiscard]] const TSValueTypeMetaData *schema() const noexcept;
        [[nodiscard]] bool is_peered() const noexcept;
        [[nodiscard]] bool is_non_peered() const noexcept;
        [[nodiscard]] bool is_local() const noexcept;

        [[nodiscard]] std::size_t child_count() const noexcept;
        [[nodiscard]] const TSEndpointSchema &child(std::size_t index) const;
        [[nodiscard]] const std::vector<TSEndpointSchema> &children() const noexcept;

      private:
        TSEndpointSchema(TSEndpointRole             role,
                         const TSValueTypeMetaData *schema,
                         std::vector<TSEndpointSchema> children);

        TSEndpointRole                role_{TSEndpointRole::Peered};
        const TSValueTypeMetaData    *schema_{nullptr};
        std::vector<TSEndpointSchema> children_{};
    };

    /** Structural equality for canonical or equivalent time-series schemas. */
    [[nodiscard]] HGRAPH_EXPORT bool time_series_schema_equivalent(
        const TSValueTypeMetaData *lhs, const TSValueTypeMetaData *rhs) noexcept;

    /**
     * Whether two time-series schemas use identical key/element storage layouts
     * across every TSS and TSD node (including nested collections).
     *
     * Two schemas can be ``time_series_schema_equivalent`` while differing in
     * key storage category (for example ``TSS[Owned[K]]`` vs ``TSS[K]`` or
     * ``TSD[Shared[K], V]`` vs ``TSD[K, V]``). Direct zero-cost handle
     * borrowing requires matching layouts. Fixed positions can project keys
     * from a slot store. A forwarding output can consume that projection,
     * but cannot serve as its source (#2166). This includes projecting keys
     * beneath a whole forwarded bundle or fixed list from a switch_, map_,
     * component or nested graph. A dictionary proxy can project its values
     * while retaining the forwarded keys. It cannot project those keys
     * itself or supply their slots to a later key projection.
     *
     * Binding decides whether a projection is safe. Unsupported static
     * edges fail no later than attachment, before the first evaluation.
     * Wiring can report the error earlier. When key layouts differ, wiring
     * also rejects a forwarded bundle wired directly to a REF of the other
     * layout and a forwarded root fixed list of length zero, even though
     * binding can serve both.
     * A REF is checked at designation. It can expand a forwarded bundle or
     * fixed list when the projected leaves read slot stores.
     * Wiring and runtime binding reject differing key layouts beneath an
     * unbounded TSL, including through REF edges (#2162).
     */
    [[nodiscard]] HGRAPH_EXPORT bool time_series_key_layouts_match(
        const TSValueTypeMetaData *lhs, const TSValueTypeMetaData *rhs) noexcept;

    /**
     * ``time_series_schema_equivalent`` after following references on both
     * sides: the REF transparency rule of ``operators.rst`` applied to two
     * schemas (RFC 0036, "equivalence is reference-transparent").
     * ``REF[TS[int]]`` and ``TS[int]`` are value-equivalent; ``REF[TS[int]]``
     * and ``TS[float]`` are not. The one place the tree spells the paired
     * dereference (ratchet ``paired-dereference-comparisons``); a site that
     * compares two schemas through references calls this.
     */
    [[nodiscard]] HGRAPH_EXPORT bool time_series_value_equivalent(const TSValueTypeMetaData *lhs,
                                                                  const TSValueTypeMetaData *rhs);

    /**
     * Whether two schemas name different bundles at the same place: both
     * bundles named, with different names (runtime spec WIR-15), at any depth,
     * through references, pairing a bundle's fields by name. Such schemas never
     * bind, whatever alternative representation could otherwise carry one.
     */
    [[nodiscard]] HGRAPH_EXPORT bool time_series_bundle_names_conflict(const TSValueTypeMetaData *lhs,
                                                                       const TSValueTypeMetaData *rhs);

    /**
     * Whether a bundle in ``source`` has a field with another name than the
     * same bundle in ``declared`` at the same position, at any depth and through
     * references. Such a source needs the adapter that pairs the fields by name
     * (runtime spec WIR-15) before anything reads it by the positions of
     * ``declared``. Only the positions that both bundles have are compared, and
     * schemas of different kinds are not reordered. Takes no registry lock.
     */
    [[nodiscard]] HGRAPH_EXPORT bool time_series_reorders_bundle_fields(const TSValueTypeMetaData *source,
                                                                        const TSValueTypeMetaData *declared) noexcept;

    /**
     * A value schema with its STORAGE CATEGORY removed, for type comparison.
     *
     * ``Owned<>`` and ``Shared<>`` are hints to the layout factory and to
     * memory management: the first says a field is held behind one owner
     * pointer (its declared type's closed union contains the leaf that embeds
     * it, so a flat layout would recurse), the second that an allocation is
     * reference counted. Neither says anything about type identity, so **type
     * resolution ignores them everywhere** — the same transparency REF already
     * has when schemas are compared.
     *
     * Binding still respects the physical layout. A keyed consumer whose
     * element or key storage differs sees a read-only projection in its own
     * representation at fixed positions. The unbounded TSL restriction
     * above applies after dereferencing both schemas. An unset handle has
     * no plain key. Lookup misses and projection to a plain value throws.
     *
     * Stripping loops, so a category stacked over another reduces to the type
     * underneath. Returns ``schema`` unchanged when it carries no category.
     */
    [[nodiscard]] HGRAPH_EXPORT const ValueTypeMetaData *value_schema_without_storage(
        const ValueTypeMetaData *schema) noexcept;

    /** Whether a value of this schema is held through a ``Shared<>`` handle, so
        that copying it takes a reference and not a copy of the value. */
    [[nodiscard]] HGRAPH_EXPORT bool value_schema_is_shared(const ValueTypeMetaData *schema) noexcept;

    /**
     * Whether two value schemas are one type once ``Owned<>`` is ignored at
     * EVERY depth: ``tuple[Owned[B], ...]`` and ``tuple[B, ...]`` are, so a
     * ``TS`` of either binds the other's output in place, without a copy
     * (hgraph#2444). ``Shared<>`` inside a container still counts: a reader
     * that expects plain elements would copy what the handle shares.
     */
    [[nodiscard]] HGRAPH_EXPORT bool value_schemas_match_without_owners(const ValueTypeMetaData *lhs,
                                                                        const ValueTypeMetaData *rhs) noexcept;
}  // namespace hgraph

#endif  // HGRAPH_CPP_TIME_SERIES_ENDPOINT_SCHEMA_H
