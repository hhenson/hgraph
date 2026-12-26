#ifndef HGRAPH_CPP_ROOT_TIME_SERIES_REFERENCE_H
#define HGRAPH_CPP_ROOT_TIME_SERIES_REFERENCE_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/time_series/ts_output/base_view.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace hgraph
{
    namespace detail
    {
        class TSOutputAlternativeStore;
        class PreparedReferenceAssignment;
        class PreparedReferencePublication;
    }

    class TSInputView;
    class TSOutputView;
    struct TSValueTypeMetaData;

    /**
     * Runtime value of a REF time-series.
     *
     * A ``TimeSeriesReference`` carries the binding state needed to point
     * at (or compose references to) another time-series. It is the C++
     * value type that backs the ``TimeSeriesReference`` atomic schema in
     * the type registry, so a value of any ``REF`` schema holds an instance
     * of this struct.
     *
     * Three kinds are supported:
     *
     * - **EMPTY** — unbound; the reference points at nothing yet. Still
     *   carries a target schema where one is known, so a later binding
     *   attempt can be validated.
     * - **PEERED** — directly bound to a single output endpoint. The
     *   reference shares an invalidation guard around the output handle, without
     *   owning the endpoint or recording an evaluation time. Reclaimed endpoints
     *   expire the guard before their storage can be reused; an endpoint in a
     *   removed container slot reads as expired from the next cycle, even
     *   before its storage is reclaimed (TS-23).
     * - **NON_PEERED** — composite reference whose target is itself a
     *   composite time-series (``REF<TSL<T>>``, ``REF<TSB<...>>``, etc.).
     *   Holds a vector of sub-references, one per structural slot of the
     *   composite.
     *
     * The ``target_schema`` pointer records the TS schema (the ``T`` in
     * the surrounding ``REF<T>``) the reference is intended to bind to.
     * It is the basis for binding-time validation: a candidate output's
     * schema must match (or be dereference-compatible with)
     * ``target_schema`` for the binding to succeed.
     */
    struct HGRAPH_CLASS_EXPORT TimeSeriesReference
    {
        /** The reference's kind discriminator. */
        enum class Kind : uint8_t
        {
            EMPTY      = 0,
            PEERED     = 1,
            NON_PEERED = 2,
        };

        /** Default-construct an EMPTY reference with no target schema. */
        TimeSeriesReference() noexcept;

        /** Construct an EMPTY reference that records its expected target schema. */
        explicit TimeSeriesReference(const TSValueTypeMetaData *target_schema) noexcept;

        /** Construct a PEERED reference from an output endpoint handle. */
        explicit TimeSeriesReference(TSOutputHandle target);

        /** Construct a PEERED reference from an output view. */
        explicit TimeSeriesReference(const TSOutputView &target);

        /**
         * Construct a reference from an input view.
         *
         * Target-link input views produce a PEERED reference when bound and a
         * typed EMPTY reference when unbound. Non-peered structural prefixes
         * produce NON_PEERED references by recursively collecting child
         * references. Leaf shapes reached without a target link produce typed
         * EMPTY references.
         */
        explicit TimeSeriesReference(const TSInputView &source);

        /**
         * Construct a NON_PEERED composite reference. ``target_schema``
         * describes the composite TS kind (typically ``TSL`` or ``TSB``);
         * ``items`` holds one sub-reference per structural slot of the
         * composite.
         */
        TimeSeriesReference(const TSValueTypeMetaData *target_schema, std::vector<TimeSeriesReference> items);

        TimeSeriesReference(const TimeSeriesReference &other);
        TimeSeriesReference &operator=(const TimeSeriesReference &other);
        TimeSeriesReference(TimeSeriesReference &&other) noexcept;
        TimeSeriesReference &operator=(TimeSeriesReference &&other) noexcept;
        ~TimeSeriesReference() noexcept;

        /** Build an EMPTY reference for ``target_schema``. */
        [[nodiscard]] static TimeSeriesReference empty(const TSValueTypeMetaData *target_schema = nullptr) noexcept;

        /** Build a PEERED reference from an output endpoint handle. */
        [[nodiscard]] static TimeSeriesReference peered(TSOutputHandle target);

        /** Build a PEERED reference from an output view. */
        [[nodiscard]] static TimeSeriesReference peered(const TSOutputView &target);

        /** Build a NON_PEERED composite reference from already-created child references. */
        [[nodiscard]] static TimeSeriesReference non_peered(const TSValueTypeMetaData *target_schema,
                                                            std::vector<TimeSeriesReference> items);

        /** Discriminator: EMPTY / PEERED / NON_PEERED. */
        [[nodiscard]] Kind kind() const noexcept { return is_empty() ? Kind::EMPTY : kind_; }
        /** True when ``kind() == Kind::EMPTY``. */
        [[nodiscard]] bool is_empty() const noexcept { return kind_ == Kind::EMPTY || (kind_ == Kind::PEERED && !has_output()); }
        /** True when ``kind() == Kind::PEERED``. */
        [[nodiscard]] bool is_peered() const noexcept { return kind_ == Kind::PEERED && has_output(); }
        /** True when ``kind() == Kind::NON_PEERED``. */
        [[nodiscard]] bool is_non_peered() const noexcept { return kind_ == Kind::NON_PEERED; }
        /**
         * True when this PEERED reference designates a live output. A target
         * under a removed container slot expires at the first cycle after the
         * removal (TS-23), before the slot's storage is erased: the read asks
         * the enclosing slots at the target executor's current cycle.
         */
        [[nodiscard]] bool has_output() const noexcept;
        /**
         * True when the designated time-series is valid at ``evaluation_time``.
         * A PEERED reference asks its live output. A NON_PEERED reference
         * designates a non-peered composite, which is valid while some child
         * is valid (runtime spec ``time_series.md``, "Common state"; TS-9):
         * it recurses, so unpublished or invalidated peers and nested
         * composites with no valid leaf do not count. EMPTY is never valid.
         */
        [[nodiscard]] bool is_valid(DateTime evaluation_time) const;

        /**
         * Schema describing the TS type this reference is pointed at — the
         * ``T`` in the surrounding ``REF<T>``. May be null when the
         * reference is unconstrained.
         */
        [[nodiscard]] const TSValueTypeMetaData *target_schema() const noexcept { return target_schema_; }

        /** Sub-references for a NON_PEERED reference. Throws otherwise. */
        [[nodiscard]] const std::vector<TimeSeriesReference> &items() const;
        /** Indexed sub-reference. Throws if not NON_PEERED or if ``index`` is out of range. */
        [[nodiscard]] const TimeSeriesReference &operator[](size_t index) const;

        /**
         * Return the same reference with a different declared target schema.
         * The endpoint or composite items are preserved and no compatibility
         * check is performed. This is the explicit unsafe primitive behind
         * ``downcast_ref``; normal binding code must not use it to bypass
         * schema validation.
         */
        [[nodiscard]] TimeSeriesReference with_target_schema_unchecked(
            const TSValueTypeMetaData *target_schema) const;

        /**
         * This reference as a value of ``REF<declared>``, with bundle fields
         * paired by name (runtime spec WIR-15). A reader takes the fields of a
         * reference by their positions in the declared type. So a peer that
         * holds a bundle in another field order is replaced by its adapter to
         * the declared value type, and the children of a composite are put in
         * the declared order. An empty reference without a target schema takes
         * the declared one, so it equals the empty that storage retains. Any
         * other reference in the declared order is returned as it is. Throws when a field is not in its declared position and the
         * fields cannot be paired. Only fields are paired: no other difference
         * between the two types is checked here.
         */
        [[nodiscard]] TimeSeriesReference with_fields_paired_by_name(
            const TSValueTypeMetaData *declared, DateTime evaluation_time) const;

        /**
         * Replace every expired peer in this retained token, including
         * NON_PEERED children, with a typed EMPTY. Returns true when one was
         * released. REF storage, and a publisher that writes its memory
         * directly, call it after storing, so that one withdrawal ticks once.
         */
        bool release_expired_peers() noexcept;

        /** True while this token holds a peer that has expired, at any depth. */
        [[nodiscard]] bool holds_expired_peer() const noexcept;

        /**
         * True when publishing ``written`` over this retained token would
         * change nothing. ``operator==`` alone cannot tell: an expired peer
         * compares as empty (TS-16), but writing over it publishes a
         * withdrawal that followers have not seen. Every REF publisher that
         * suppresses a repeat asks this.
         */
        [[nodiscard]] bool repeats(const TimeSeriesReference &written) const noexcept;

        /**
         * Compare current designations with the same target schema. Expired
         * PEERED tokens compare as EMPTY; NON_PEERED child trees remain
         * structural and compare their children's current designations.
         */
        [[nodiscard]] bool        operator==(const TimeSeriesReference &other) const noexcept;
        /** Hash the designation observed now. Expiry changes both equality
            and this digest: it is not a key for a persistent hash container.
            TimeSeriesReference deliberately has no std::hash specialization. */
        [[nodiscard]] std::size_t hash() const noexcept;
        /** Human-readable representation; primarily for diagnostics. */
        [[nodiscard]] std::string to_string() const;

        /** Singleton empty reference with no target schema. */
        [[nodiscard]] static const TimeSeriesReference &empty_reference() noexcept;

        /**
         * The referenced output handle of a PEERED reference (throws
         * otherwise). RUNTIME PLUMBING ONLY — subscription and alternative
         * binding (race/reduce-with-race pending wake-ups); reference values
         * stay opaque at the API surfaces (no dereferencing from user code).
         */
        [[nodiscard]] const TSOutputHandle &target_output() const;

      private:
        friend class detail::TSOutputAlternativeStore;
        friend class detail::PreparedReferenceAssignment;
        friend class detail::PreparedReferencePublication;

        struct PeerLifetime;
        union Storage
        {
            // Owns an invalidation subscription, never the target endpoint.
            std::shared_ptr<PeerLifetime> target;
            std::vector<TimeSeriesReference> items;

            constexpr Storage() noexcept {}
            ~Storage() noexcept {}
        };

        void destroy() noexcept;
        void copy_from(const TimeSeriesReference &other);
        void move_from(TimeSeriesReference &&other) noexcept;
        [[nodiscard]] static TimeSeriesReference peered_as(const TSValueTypeMetaData *target_schema,
                                                           TSOutputHandle target);

        Kind                             kind_{Kind::EMPTY};
        const TSValueTypeMetaData       *target_schema_{nullptr};
        Storage                          storage_{};
    };

    namespace static_schema_detail
    {
        template <typename T>
        struct scalar_name;

        /** Names the registered scalar so ``State<TimeSeriesReference>`` (and
            other static-schema uses) resolve to the runtime registration. */
        template <>
        struct scalar_name<TimeSeriesReference>
        {
            static constexpr std::string_view value{"TimeSeriesReference"};
        };
    }  // namespace static_schema_detail
}  // namespace hgraph

#endif  // HGRAPH_CPP_ROOT_TIME_SERIES_REFERENCE_H
