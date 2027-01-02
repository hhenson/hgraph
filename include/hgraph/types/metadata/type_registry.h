// types/metadata/type_registry.h — the singleton schema registry: interns all
// scalar/value/time-series metadata (InternTable-backed, stable addresses for
// the program lifetime) so schema identity is pointer identity. reset() is
// test-only and must be orchestrated with the plan/binding factories (see
// tests/cpp/registry_test_listener.cpp — ordering is load-bearing). Design
// record: docs/source/developer_guide/data_structures/schemas/.
//
// Created by Howard Henson on 20/04/2026.
//

#ifndef HGRAPH_CPP_ROOT_TYPE_REGISTRY_H
#define HGRAPH_CPP_ROOT_TYPE_REGISTRY_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/primitive_types.h>
#include <hgraph/types/utils/intern_table.h>
#include <hgraph/types/utils/memory_utils.h>
#include <hgraph/types/value/value_ops.h>

#include <atomic>
#include <memory>
#include <mutex>

#include <hgraph/types/utils/counted_mutex.h>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <functional>
#include <string_view>
#include <typeindex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hgraph
{
    struct Frame;
    struct Series;
    struct TimeSeriesReference;
    struct ValueCallable;
    struct WiredFn;
    struct TypeCarrier;

    /** Atomic copy of the registered Bundle graph at one hierarchy generation. */
    struct BundleHierarchySnapshot
    {
        struct Entry
        {
            const ValueTypeMetaData *schema{nullptr};
            std::vector<const ValueTypeMetaData *> parents{};
            bool is_abstract{false};
            bool has_children{false};
        };

        std::uint64_t generation{0};
        std::vector<Entry> entries{};
    };

    /**
     * The registry name of a Bundle: ``namespace::local``, or the bare local
     * name in the empty namespace. Every C++ layer that writes or compares a
     * Bundle name or generic origin takes it from here (hgraph#2286).
     */
    [[nodiscard]] HGRAPH_EXPORT std::string qualified_bundle_name(std::string_view bundle_namespace,
                                                                  std::string_view local_name);

    struct RecursiveBundleFieldDefinition
    {
        std::string name{};
        const ValueTypeMetaData *type{nullptr};
        std::optional<std::size_t> owned_target{};
    };

    struct RecursiveBundleDefinition
    {
        std::string bundle_namespace{};
        std::string local_name{};
        std::vector<RecursiveBundleFieldDefinition> fields{};
        std::vector<const ValueTypeMetaData *> parents{};
        bool is_abstract{false};
        std::string discriminator{"__type__"};
        std::vector<const ValueTypeMetaData *> generic_arguments{};
        std::string discriminator_value{};
    };

    /**
     * One specialization in a closure of recursive Bundles, described on demand
     * (RFC 0041). ``definition`` is an ordinary recursive definition whose
     * recursive edge fields carry neither ``type`` nor ``owned_target``;
     * ``edges`` gives each such field's position and the qualified name of the
     * specialization it owns.
     */
    struct RecursiveBundleRequest
    {
        RecursiveBundleDefinition definition{};
        std::vector<std::pair<std::size_t, std::string>> edges{};
    };

    /** Describes the specialization with the given qualified name. */
    using RecursiveBundleDescriber = std::function<RecursiveBundleRequest(std::string_view qualified_name)>;

    /**
     * Thrown inside ``TypeRegistry::probe`` by a registration the probe
     * cannot stage without publishing it: an enum, an opaque Python type, or
     * a batch of recursive Bundles. It is not a refusal; outside the probe
     * the registration may well succeed.
     */
    class HGRAPH_CLASS_EXPORT RegistrationProbeUnsupported : public std::logic_error
    {
      public:
        using std::logic_error::logic_error;
    };

    /**
     * Process-wide registry that interns value and time-series schemas.
     *
     * The registry is the source of truth for schema identity. Equivalent
     * descriptions resolve to the same ``ValueTypeMetaData`` /
     * ``TSValueTypeMetaData`` pointer, which makes pointer equality a safe
     * fast path for graph construction and runtime dispatch.
     *
     * The registry owns the storage for descriptors, field arrays, and
     * interned names; pointers it returns remain valid for the lifetime
     * of the process.
     *
     * Use ``TypeRegistry::instance()`` to access the singleton; it is
     * automatically seeded with the standard scalar and ``TS`` / ``TSS``
     * aliases on first construction. The constructor is private. The class
     * is non-copyable and non-movable.
     */
    class HGRAPH_CLASS_EXPORT TypeRegistry
    {
    public:
        /** Singleton accessor; returns a reference to the process-wide registry. */
        static TypeRegistry &instance();

        TypeRegistry(const TypeRegistry &) = delete;
        TypeRegistry &operator=(const TypeRegistry &) = delete;
        TypeRegistry(TypeRegistry &&) = delete;
        TypeRegistry &operator=(TypeRegistry &&) = delete;

        /**
         * Register a scalar (atomic) type and return its canonical
         * ``ValueTypeMetaData``. ``name`` is optional; when empty a
         * synthesised name based on ``typeid(T)`` is used. ``extra_flags``
         * are ORed with the flags inferred by ``compute_scalar_flags``.
         */
        template <typename T>
        const ValueTypeMetaData *register_scalar(std::string_view name = {},
                                                 ValueTypeFlags extra_flags = ValueTypeFlags::None);

        /** Look up a value-layer schema by registered name or alias; returns null when unknown. */
        [[nodiscard]] const ValueTypeMetaData *value_type(std::string_view name) const;
        /** Look up a time-series schema by display name; returns null when unknown. */
        [[nodiscard]] const TSValueTypeMetaData *time_series_type(std::string_view name) const;

        /**
         * Register an additional lookup alias for an already-interned
         * value-layer schema. Aliases never change the schema's canonical
         * ``SchemaHeader::label``.
         */
        void register_value_type_alias(std::string_view name, const ValueTypeMetaData *meta);
        /**
         * Register an additional display-name alias for an already-interned
         * time-series schema, e.g. ``TS[int]`` or ``TSS[datetime]``.
         */
        void register_time_series_type_alias(std::string_view name, const TSValueTypeMetaData *meta);

        /** Intern a positional tuple value-schema with the given element types. */
        const ValueTypeMetaData *tuple(const std::vector<const ValueTypeMetaData *> &element_types);
        /**
         * Intern a *structural* (un-named) bundle value-schema. Two
         * ``un_named_bundle`` calls with the same field list always return
         * the same canonical pointer; the result has a structural
         * ``Bundle{...}`` label and ``wrapped_un_named == nullptr``.
         */
        const ValueTypeMetaData *un_named_bundle(
            const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields);
        /** Bundle-shaped, one-pointer owner for an on-demand pointee value. */
        const ValueTypeMetaData *owned(const ValueTypeMetaData *target);
        /** Immutable one-pointer handle into the process-wide shared-value arena. */
        const ValueTypeMetaData *shared(const ValueTypeMetaData *target);
        /**
         * Define a self-recursive named Bundle. A null field type denotes an
         * ``Owned<Self>`` edge; all other fields are ordinary value schemas.
         * ``discriminator_value`` optionally supplies this alternative's
         * hierarchy-local serialized tag; the qualified name is the default.
         */
        const ValueTypeMetaData *recursive_bundle(
            std::string_view bundle_namespace,
            std::string_view local_name,
            const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields,
            const std::vector<const ValueTypeMetaData *> &parents = {},
            bool is_abstract = false,
            std::string_view discriminator = "__type__",
            const std::vector<const ValueTypeMetaData *> &generic_arguments = {},
            std::string_view discriminator_value = {});
        /** Atomically declare mutually recursive named bundles. Each field
            supplies either a direct value schema or an index into this batch;
            indexed edges are stored as one-pointer Owned values. */
        std::vector<const ValueTypeMetaData *> recursive_bundles(
            const std::vector<RecursiveBundleDefinition> &definitions);
        /**
         * Register ``root`` and every unregistered specialization its recursive
         * edges reach, and return ``root``'s schema (RFC 0041). ``describe`` is
         * called at most once per such name, without the registry lock held.
         * Each strongly connected component registers when it closes, after
         * every component it reaches: a single specialization with no edge to
         * itself through ``bundle()``, any other component as one
         * ``recursive_bundles`` batch. A name already registered is reused.
         */
        const ValueTypeMetaData *recursive_bundle_closure(std::string_view root,
                                                          const RecursiveBundleDescriber &describe);
        /**
         * Intern a *named* bundle value-schema. Internally synthesises the
         * un-named bundle for ``fields``, then interns a named wrapper keyed
         * by ``(name, un_named_pointer)``. Two named bundles with the same
         * field list but different names are distinct schemas (nominal
         * identity); ``name`` must be non-empty.
         */
        const ValueTypeMetaData *bundle(std::string_view name,
                                        const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields);
        /** Intern a qualified named bundle and register its immediate bundle
            parents. ``discriminator_value`` optionally supplies this
            alternative's hierarchy-local serialized tag; the qualified name
            is the default. */
        const ValueTypeMetaData *bundle(
            std::string_view bundle_namespace,
            std::string_view local_name,
            const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields,
            const std::vector<const ValueTypeMetaData *> &parents = {},
            bool is_abstract = false,
            std::string_view discriminator = "__type__",
            const std::vector<const ValueTypeMetaData *> &generic_arguments = {},
            std::string_view discriminator_value = {});
        /**
         * Look up a previously-registered *named* bundle by name. Returns
         * the canonical named-bundle metadata, or ``nullptr`` if no schema
         * is registered under ``name``, or if the schema registered under
         * ``name`` is not a named bundle (e.g. an atomic, tuple, or other
         * value kind sharing the name). Lookup-only — does not synthesise.
         */
        [[nodiscard]] const ValueTypeMetaData *named_bundle(std::string_view name) const;
        [[nodiscard]] const ValueTypeMetaData *named_bundle(std::string_view bundle_namespace,
                                                             std::string_view local_name) const;

        /**
         * Return the closed registered descendant set for ``base`` in
         * registration order. ``base`` is included when it is concrete and
         * ``include_base`` is true. Abstract bundles are omitted unless
         * ``include_abstract`` is requested.
         */
        [[nodiscard]] std::vector<const ValueTypeMetaData *> bundle_descendants(
            const ValueTypeMetaData *base,
            bool include_base = true,
            bool include_abstract = false) const;
        /**
         * Whether one value can be both ``lhs`` and ``rhs``: one of the two
         * derives from the other, or a registered concrete Bundle derives from
         * both. Reads every registered Bundle, so it is for wiring only.
         */
        [[nodiscard]] bool bundles_share_leaf(const ValueTypeMetaData *lhs, const ValueTypeMetaData *rhs) const;
        /** Snapshot all currently registered named Bundles in registration order. */
        [[nodiscard]] std::vector<const ValueTypeMetaData *> named_bundles() const;
        /** Current hierarchy generation; incremented whenever a bundle edge or abstract flag is added. */
        [[nodiscard]] std::uint64_t bundle_hierarchy_generation() const noexcept;
        /** Hierarchy generation at which ``schema`` first gained a child, or 0 while monomorphic. */
        [[nodiscard]] std::uint64_t bundle_first_child_generation(const ValueTypeMetaData *schema) const noexcept;
        /**
         * Current reset generation; incremented by every ``reset()``.
         *
         * A cache that interns by schema POINTER holds keys this registry
         * owns, so a reset frees them and the next interning can reuse the
         * address - at which point a stale entry answers to a different type.
         * ``reset_all_registries()`` clears such caches directly, but it can
         * only reach the ones below stdlib in the link order. A cache above it
         * compares this counter and drops itself when it moves, which is
         * self-invalidating rather than dependent on someone remembering.
         */
        [[nodiscard]] std::uint64_t reset_generation() const noexcept;
        /** Copy the complete Bundle hierarchy while holding the registry lock once. */
        [[nodiscard]] BundleHierarchySnapshot bundle_hierarchy_snapshot() const;

        /**
         * Intern a NOMINAL enum scalar (design record: schemas/scalar.rst,
         * *Atomic > Enums*): a named atomic whose payload is a member's
         * ASSIGNED integer value; ``members`` is the ordered (name, value)
         * table carried on ``fields``. Identity is by NAME - re-registering
         * the same name requires an identical member table. Registration
         * pairs the meta with the Int storage plan and enum-specific ops
         * (member-name ``to_string``; python conversion via the enum hooks).
         */
        const ValueTypeMetaData *enum_type(std::string_view name,
                                           const std::vector<std::pair<std::string, long long>> &members);
        /** Lookup-only: the enum registered under ``name`` (nullptr otherwise). */
        [[nodiscard]] const ValueTypeMetaData *named_enum(std::string_view name) const;
        /** Lookup-only: the opaque Python type registered under exactly ``name``
            (nullptr otherwise). The bridge names one after the annotation's
            identity in THIS process, so another process never has it. */
        [[nodiscard]] const ValueTypeMetaData *named_opaque_python(std::string_view name) const;
        /** Intern a nominal Python annotation over the Any storage representation. */
        const ValueTypeMetaData *opaque_python(
            std::string_view name,
            const std::vector<const ValueTypeMetaData *> &parents = {});
        /**
         * The one nominal ancestry walk (design record: operators.rst,
         * *Nominal ancestry*): true when ``candidate`` is ``base`` or derives
         * from it, through a Frame row or variadic-tuple elements, in the
         * named-Bundle or opaque-Python hierarchy. Lock-free and
         * allocation-free: parent links are fixed at registration, so this is
         * safe on per-tick paths (dispatch selection, accepts_source, links).
         */
        [[nodiscard]] bool value_is_a(const ValueTypeMetaData *candidate,
                                      const ValueTypeMetaData *base) const noexcept;
        /** Shortest nominal inheritance distance over the same descent as
            ``value_is_a``: zero for the same schema, ``nullopt`` when unrelated.
            ``value_is_a(c, b)`` holds exactly when this has a value. */
        [[nodiscard]] std::optional<std::size_t> value_inheritance_distance(
            const ValueTypeMetaData *candidate,
            const ValueTypeMetaData *base) const noexcept;
        /** Prepare an exact held nominal Bundle without replacing its ordinary name alias (RFC 0046). */
        const ValueTypeMetaData *projected_bundle(
            const ValueTypeMetaData *ordinary_origin,
            const std::vector<std::pair<std::string, const ValueTypeMetaData *>> &fields,
            const std::vector<const ValueTypeMetaData *> &parents = {});

        /**
         * Intern a list value-schema. Pass ``fixed_size > 0`` for a static
         * list; use ``fixed_list`` when zero is a fixed empty extent.
         * ``variadic_tuple`` flags the metadata as a variadic-tuple placeholder
         * used during wiring.
         */
        const ValueTypeMetaData *list(const ValueTypeMetaData *element_type,
                                      size_t fixed_size = 0,
                                      bool variadic_tuple = false);
        /** Intern a fixed-size list value-schema; unlike ``list(..., 0)``, size zero is a fixed empty list. */
        const ValueTypeMetaData *fixed_list(const ValueTypeMetaData *element_type, size_t fixed_size);
        /** Intern one shaped-array dimension. ``size == 0`` is an unbounded dimension. */
        const ValueTypeMetaData *array(const ValueTypeMetaData *element_type, size_t size = 0);
        /** Intern a shaped array from outermost-to-innermost dimensions. */
        const ValueTypeMetaData *array(const ValueTypeMetaData *element_type,
                                       std::span<const size_t> dimensions);
        /** True only for metadata interned through :cpp:func:`array`. */
        [[nodiscard]] static bool is_array(const ValueTypeMetaData *meta) noexcept;
        /** Return the scalar leaf beneath every array dimension, or null for a non-array. */
        [[nodiscard]] static const ValueTypeMetaData *array_element(const ValueTypeMetaData *meta) noexcept;
        /** Return array dimensions from outermost to innermost; empty for a non-array. */
        [[nodiscard]] static std::vector<size_t> array_dimensions(const ValueTypeMetaData *meta);
        /**
         * Intern a **mutable** (structurally-mutable, slot-store-backed)
         * dynamic list value-schema for ``element_type``. Distinct from the
         * immutable :cpp:func:`list`: carries ``ValueTypeFlags::Mutable`` and
         * interns separately, so the two never collide.
         */
        const ValueTypeMetaData *mutable_list(const ValueTypeMetaData *element_type);
        /** A NULLABLE variadic tuple (element holes allowed via the sul-style
            bitset) - the "nullable tuple" trait for the value factory. */
        const ValueTypeMetaData *nullable_tuple(const ValueTypeMetaData *element_type);
        /**
         * ``Optional[T]`` (RFC 0050): a value that holds one ``payload`` or
         * holds nothing, as ``std::optional`` does. It has a kind of its own,
         * ``ValueTypeKind::Optional``, and its ``element_type`` is the
         * payload. Its storage is the payload followed by an engaged bit.
         * Nothing compares equal to nothing and orders before a held payload.
         *
         * ``payload`` is any value type other than ``any``, which already
         * holds nil, and another ``Optional``; either is rejected.
         */
        const ValueTypeMetaData *optional(const ValueTypeMetaData *payload);
        /** A Series parameterised by its element scalar (Series[T]); shares
            the base ``series`` storage plan + ops, distinct meta carrying
            ``element_type`` so operators can resolve the element type. A null
            element returns the base (element-untyped) series scalar. */
        const ValueTypeMetaData *series(const ValueTypeMetaData *element_type);
        /** True when ``meta`` is the base Series schema or an interned ``Series[T]`` schema. */
        [[nodiscard]] bool is_series(const ValueTypeMetaData *meta) const;
        /** A Frame parameterised by its row schema and optional frame-level
            metadata schema (``Frame[Row]`` or ``Frame[Row, Metadata]``).
            Typed frames share the base ``frame`` storage plan and ops;
            ``element_type`` carries the row schema and ``key_type`` carries
            the schema for field-wise Arrow schema metadata. A null row schema
            returns the base frame and cannot be combined with metadata. */
        const ValueTypeMetaData *frame(const ValueTypeMetaData *column_schema,
                                       const ValueTypeMetaData *metadata_schema = nullptr);
        /** True for the base Frame or an interned row-only/metadata-bearing Frame schema. */
        [[nodiscard]] bool is_frame(const ValueTypeMetaData *meta) const;
        /** Intern a set value-schema for ``element_type``. */
        const ValueTypeMetaData *set(const ValueTypeMetaData *element_type);
        /**
         * Intern a **mutable** (structurally-mutable, slot-store-backed) set
         * value-schema. Distinct from :cpp:func:`set`: carries
         * ``ValueTypeFlags::Mutable`` and interns separately.
         */
        const ValueTypeMetaData *mutable_set(const ValueTypeMetaData *element_type);
        /** Intern a map value-schema with the given key and value types. */
        const ValueTypeMetaData *map(const ValueTypeMetaData *key_type, const ValueTypeMetaData *value_type);
        /**
         * Intern a **mutable** (structurally-mutable, slot-store-backed) map
         * value-schema. Distinct from :cpp:func:`map`: carries
         * ``ValueTypeFlags::Mutable`` and interns separately.
         */
        const ValueTypeMetaData *mutable_map(const ValueTypeMetaData *key_type, const ValueTypeMetaData *value_type);
        /** Intern a fixed-capacity ring-buffer value-schema. */
        const ValueTypeMetaData *cyclic_buffer(const ValueTypeMetaData *element_type, size_t capacity);
        /** Intern a queue value-schema; ``max_capacity == 0`` means unbounded. */
        const ValueTypeMetaData *queue(const ValueTypeMetaData *element_type, size_t max_capacity = 0);
        /**
         * The canonical, unconstrained ``Any`` value-schema — a type-erased
         * box (an embedded owning ``Value``). Singleton: every call returns
         * the same interned pointer. The slot type for heterogeneous mutable
         * containers and the analogue of a generic / Python ``object``.
         */
        const ValueTypeMetaData *any();
        /** The dynamic-JSON value tree: a distinct JSON-named meta over Any
            storage (design record: parity_matrix.rst, ruling 2026-07-06). */
        const ValueTypeMetaData *json();

        /** Singleton ``SIGNAL`` time-series schema. */
        const TSValueTypeMetaData *signal();
        /** Intern ``TS[T]`` for the supplied value-schema. */
        const TSValueTypeMetaData *ts(const ValueTypeMetaData *value_type);
        /** Intern ``TSS`` (set-of-T) for the supplied element value-schema. */
        const TSValueTypeMetaData *tss(const ValueTypeMetaData *element_type);
        /** Intern ``TSD`` (dict) with the given key value-schema and per-key TS-schema. */
        const TSValueTypeMetaData *tsd(const ValueTypeMetaData *key_type, const TSValueTypeMetaData *value_ts);
        /** Intern ``TSL`` (list-of-TS); ``unbounded_tsl_size`` selects a growing list and zero is a fixed empty list. */
        const TSValueTypeMetaData *tsl(const TSValueTypeMetaData *element_ts,
                                       size_t fixed_size = unbounded_tsl_size);
        /** Intern a tick-count ``TSW`` (sliding window). */
        const TSValueTypeMetaData *tsw(const ValueTypeMetaData *value_type, size_t period, size_t min_period = 0);
        /** Intern a duration-based ``TSW`` (sliding window). */
        const TSValueTypeMetaData *tsw_duration(const ValueTypeMetaData *value_type,
                                                TimeDelta time_range,
                                                TimeDelta min_time_range = TimeDelta{0});
        /**
         * Intern a *structural* (un-named) ``TSB``. Two ``un_named_tsb`` calls
         * with the same field list always return the same canonical pointer;
         * the value-side bundle of the resulting TSB is the corresponding
         * un-named ``Bundle``.
         */
        const TSValueTypeMetaData *un_named_tsb(
            const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields);
        /**
         * Intern a *named* ``TSB``. Internally synthesises the un-named TSB
         * for ``fields``, then interns a named wrapper keyed by
         * ``(name, un_named_pointer)``. The value-side bundle of the named
         * TSB is the matching named ``Bundle``. ``name`` must be non-empty.
         */
        const TSValueTypeMetaData *tsb(std::string_view name,
                                       const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields);
        /**
         * Lift a value-layer Bundle to its canonical TSB by wrapping each
         * field schema in ``TS``. Named identity is preserved; structural
         * Bundles produce structural TSBs.
         */
        const TSValueTypeMetaData *tsb(const ValueTypeMetaData *bundle_value);
        /** Bind explicit temporal children to an exact nominal held Bundle (RFC 0046). */
        const TSValueTypeMetaData *tsb(const ValueTypeMetaData *bundle_value,
            const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields);
        /**
         * Look up a previously-registered *named* ``TSB`` by name. Returns
         * the canonical named-TSB metadata, or ``nullptr`` if no TS schema
         * is registered under ``name``, or if the schema registered under
         * ``name`` is not a named TSB. Lookup-only — does not synthesise.
         */
        [[nodiscard]] const TSValueTypeMetaData *named_tsb(std::string_view name) const;
        /**
         * Say that the bundle ``name`` was called ``released`` in earlier
         * releases (hgraph#2608). Checkpoints sign the released name and find
         * the bundle by it, so their images load after the rename. Several
         * bundles can share a released name; their fields tell them apart.
         * The dereferenced form of a renamed ``TSB`` is renamed with it, and
         * so is a bundle that has the name of a renamed one in its own name,
         * as a type argument at any depth: it is declared when it is registered.
         * Repeating a declaration is allowed, changing one is refused.
         */
        void declare_released_name(std::string_view name, std::string_view released);
        /**
         * What earlier releases called the schema named ``name``. This is the
         * one place that maps a present name to a released one, for bundles
         * and for the names composed from theirs (``TSD[int,<bundle>]``,
         * ``TSB{a: <bundle>}``, ``Generic[<bundle>]``). ``name`` itself where
         * nothing in it was renamed.
         */
        [[nodiscard]] std::string released_name(std::string_view name) const;
        /** The names of the bundles that were called ``released``, in the order declared. */
        [[nodiscard]] std::vector<std::string> names_released_as(std::string_view released) const;
        /**
         * Run ``fn`` as a *registration probe* and return its result
         * (hgraph#2251). Inside a probe every factory applies exactly the
         * rules it applies outside one, and refuses what it would refuse
         * there with the same ``std::invalid_argument``, but publishes no
         * name it can stage: a named ``Bundle``, named ``TSB`` or projected
         * ``Bundle`` the probe creates lives in a probe table that ``value_type``,
         * ``time_series_type``, ``named_bundle``, ``named_tsb``,
         * ``named_bundles``, the hierarchy snapshot and later registrations
         * never see, and its name is visible only to the rest of the same
         * probe, and ``dereference`` keeps a result it computes for the
         * probe only. A schema already registered is answered with itself.
         * Structural schemas are interned as usual, since they carry no
         * name. The exception is a schema that is its own identity, with
         * nothing to stage: a scalar (``register_scalar``, the synthetic
         * atomics such as ``TimeSeriesReference``) and the memoized
         * ``SIGNAL`` and ``JSON`` singletons are published with their names
         * even inside a probe; a name the probe staged for another schema
         * still refuses them. A probe advances no ``bundle_hierarchy_generation`` and
         * links no child into a published parent, so type realizations
         * captured around it stay valid.
         *
         * A probe table is keyed by everything its factory reads, so
         * probing the same request again answers with the same schema, and
         * memory is bounded by the distinct requests probed. A schema
         * registered after a probe is what the next probe answers.
         *
         * The probe holds the registry lock throughout, so no other thread
         * sees its staged names. Probes nest. A registration the probe
         * cannot stage without publishing (an enum, an opaque Python type,
         * a batch of recursive Bundles) throws
         * ``RegistrationProbeUnsupported``, which is not a refusal.
         *
         * The operator dispatcher runs a native candidate's generated input
         * resolvers in one probe, so matching and wiring share these rules
         * (``operators.rst``).
         */
        template <typename Fn>
        decltype(auto) probe(Fn &&fn)
        {
            const std::lock_guard lock(mutex_);
            const ProbeScope      scope{*this};
            return std::forward<Fn>(fn)();
        }
        /**
         * Intern a ``REF`` to the supplied time-series. Idempotent: the
         * reference to a reference is that reference (``ref(REF[X])`` is
         * ``REF[X]``), so a consumer wrapping a possibly-referenced schema
         * writes ``ref(x)``, never ``ref(dereference(x))`` (RFC 0036).
         */
        const TSValueTypeMetaData *ref(const TSValueTypeMetaData *referenced_ts);

        /** True when ``meta`` is a ``REF`` or contains a ``REF`` reachable through its structure. */
        [[nodiscard]] static bool contains_ref(const TSValueTypeMetaData *meta);

        /**
         * Drop every interned schema, alias, and auxiliary storage block, then
         * re-seed the standard scalar / ``TS`` / ``TSS`` vocabulary so the registry
         * is left in the same default-seeded state as on first construction (the
         * standard types — ``int`` / ``float`` / ``str`` / ``bool`` / ``date`` /
         * ``datetime`` / ``timedelta`` / … — are always registered).
         *
         * Test-only helper used to isolate test cases from each other —
         * pointers previously handed out by *any* registry method become
         * invalid. Production code must not call this; the registry's
         * lifetime is the process.
         */
        void reset() noexcept;

        /**
         * Look up the canonical ``ValueTypeRef`` for a scalar type ``T``
         * registered via ``register_scalar``. Returns ``nullptr`` when not
         * registered. Implemented in the header tail so the binding type is
         * visible (defined in ``hgraph/types/value/value_ops.h``).
         */
        template <typename T>
        [[nodiscard]] ValueTypeRef scalar_type() const;
        /**
         * Return the ``REF``-stripped version of ``meta``. ``REF<T>`` becomes
         * ``T``; container kinds recurse; non-REF metadata returns the same
         * pointer. Results are cached for repeated lookups.
         */
        const TSValueTypeMetaData *dereference(const TSValueTypeMetaData *meta);
        /**
         * The element of a ``TSD`` / ``TSL`` as an access through the element
         * link observes it: the element schema with every reference followed
         * (RFC 0036, "elements are observed by value"). A reference to the
         * collection itself is followed first. Throws for a schema with no
         * element.
         */
        const TSValueTypeMetaData *value_element_ts(const TSValueTypeMetaData *collection);

    private:
        TypeRegistry() = default;

        /** One ``probe`` level: entered under the registry lock. */
        struct ProbeScope
        {
            explicit ProbeScope(TypeRegistry &registry) noexcept
                : registry_{registry}, mark_{registry.begin_probe()} {}
            ProbeScope(const ProbeScope &)            = delete;
            ProbeScope &operator=(const ProbeScope &) = delete;
            ~ProbeScope() { registry_.end_probe(mark_); }

          private:
            TypeRegistry &registry_;
            std::size_t   mark_;
        };
        /** Enter a probe level; returns the staged-name journal mark to restore. */
        std::size_t begin_probe() noexcept;
        /** Leave a probe level, forgetting the names staged since ``mark``. */
        void end_probe(std::size_t mark) noexcept;
        [[nodiscard]] bool probing_unlocked() const noexcept { return probe_depth_ != 0; }
        /** Throw ``RegistrationProbeUnsupported`` for ``what`` inside a probe. */
        void refuse_unstaged(std::string_view what) const;
        /** Build a named Bundle as ``bundle`` does; ``publish`` false keeps it out of every published table. */
        ValueTypeMetaData make_named_bundle(std::string_view bundle_namespace, std::string_view local_name,
                                            std::string_view qualified_name, const ValueTypeMetaData *un_named,
                                            const std::vector<const ValueTypeMetaData *> &parents, bool is_abstract,
                                            std::string_view discriminator, std::string_view discriminator_value,
                                            const std::vector<const ValueTypeMetaData *> &generic_arguments,
                                            bool publish);
        /** The value Bundle ``tsb(name, fields)`` pairs a new named TSB with. */
        const ValueTypeMetaData *named_tsb_value(std::string_view name,
                                                 const std::vector<std::pair<std::string, const TSValueTypeMetaData *>> &fields,
                                                 const TSValueTypeMetaData *un_named);
        /** Build a named TSB over ``value`` sharing ``un_named``'s fields, as ``tsb`` does. */
        TSValueTypeMetaData make_named_tsb(std::string_view name, const ValueTypeMetaData *value,
                                           const TSValueTypeMetaData *un_named);

        const char *store_name(std::string_view name);
        const char *store_name_interned(std::string_view name);
        ValueFieldMetaData *store_value_fields(std::unique_ptr<ValueFieldMetaData[]> fields);
        TSFieldMetaData *store_ts_fields(std::unique_ptr<TSFieldMetaData[]> fields);

        const ValueTypeMetaData *register_scalar_impl(std::string_view type_key,
                                                      std::string_view name,
                                                      ValueTypeFlags flags,
                                                      const MemoryUtils::StoragePlan *canonical_plan);
        const ValueTypeMetaData *synthetic_atomic(std::string_view name,
                                                  ValueTypeFlags flags);
        const ValueTypeMetaData *list_impl(const ValueTypeMetaData *element_type,
                                           size_t fixed_size,
                                           bool variadic_tuple,
                                           bool fixed_extent);

        [[nodiscard]] static bool contains_ref_unlocked(const TSValueTypeMetaData *meta);

        /** Whether an alias registered inside a probe is staged (the default) or published. */
        enum class AliasPublication
        {
            Staged,
            Always
        };
        void register_value_alias(std::string_view name, const ValueTypeMetaData *meta,
                                  AliasPublication publication = AliasPublication::Staged);
        void register_ts_alias(std::string_view name, const TSValueTypeMetaData *meta,
                               AliasPublication publication = AliasPublication::Staged);

        /**
         * Populate ``meta.value_schema`` and ``meta.delta_value_schema`` for a
         * partially-constructed time-series schema. Called from each TS
         * factory before the metadata is interned, so the resulting interned
         * schema carries the pre-computed pointers as immutable properties.
         */
        void populate_ts_schemas(TSValueTypeMetaData &meta);

        // ----------------------------------------------------------------
        // Cache keys for the identity caches.
        //
        // Each cache uses a typed structural key that captures exactly the
        // meaningful information for that cache's kind. Equivalent inputs
        // produce equal keys, so the InternTables dedupe correctly without
        // any string-encoding step. Single-pointer caches (set, ts, tss,
        // ref) just key on the pointer directly.
        // ----------------------------------------------------------------

        /** boost::hash_combine-style mix; private to the registry's keys. */
        static constexpr size_t combine(size_t seed, size_t value) noexcept
        {
            return seed ^ (value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U));
        }

        /** Key for the value-side ``tuple`` cache: ordered list of element schemas. */
        struct TupleKey
        {
            std::vector<const ValueTypeMetaData *> elements;
            bool operator==(const TupleKey &) const noexcept = default;
        };
        struct TupleKeyHash
        {
            size_t operator()(const TupleKey &k) const noexcept
            {
                size_t seed = 0;
                for (const auto *e : k.elements)
                {
                    seed = combine(seed, std::hash<const ValueTypeMetaData *>{}(e));
                }
                return seed;
            }
        };

        /** Key for the value-side ``un_named_bundle`` cache: ordered ``(field_name, type)`` fields. Bundle name is **not** part of the key. */
        struct BundleKey
        {
            struct Field
            {
                std::string name;
                const ValueTypeMetaData *type{nullptr};
                bool operator==(const Field &) const noexcept = default;
            };
            std::vector<Field> fields;
            bool operator==(const BundleKey &) const noexcept = default;
        };
        struct BundleKeyHash
        {
            size_t operator()(const BundleKey &k) const noexcept
            {
                size_t seed = 0;
                for (const auto &f : k.fields)
                {
                    seed = combine(seed, std::hash<std::string>{}(f.name));
                    seed = combine(seed, std::hash<const ValueTypeMetaData *>{}(f.type));
                }
                return seed;
            }
        };

        /** Key for the named-bundle cache: ``(name, un_named_pointer)``. Two named bundles with the same fields but different names hash to different buckets. */
        struct NamedBundleKey
        {
            std::string bundle_namespace;
            std::string local_name;
            const ValueTypeMetaData *un_named{nullptr};
            bool operator==(const NamedBundleKey &) const noexcept = default;
        };
        struct NamedBundleKeyHash
        {
            size_t operator()(const NamedBundleKey &k) const noexcept
            {
                size_t seed = std::hash<std::string>{}(k.bundle_namespace);
                seed = combine(seed, std::hash<std::string>{}(k.local_name));
                return combine(seed, std::hash<const ValueTypeMetaData *>{}(k.un_named));
            }
        };

        struct ProjectedBundleKey {
            const ValueTypeMetaData *origin{nullptr};
            const ValueTypeMetaData *structural{nullptr};
            bool operator==(const ProjectedBundleKey &) const noexcept = default;
        };
        struct ProjectedBundleKeyHash {
            size_t operator()(const ProjectedBundleKey &key) const noexcept {
                return combine(std::hash<const ValueTypeMetaData *>{}(key.origin),
                               std::hash<const ValueTypeMetaData *>{}(key.structural));
            }
        };
        struct ExactTSBundleKey {
            const ValueTypeMetaData *value{nullptr};
            const TSValueTypeMetaData *structural{nullptr};
            bool operator==(const ExactTSBundleKey &) const noexcept = default;
        };
        struct ExactTSBundleKeyHash {
            size_t operator()(const ExactTSBundleKey &key) const noexcept {
                return combine(std::hash<const ValueTypeMetaData *>{}(key.value),
                               std::hash<const TSValueTypeMetaData *>{}(key.structural));
            }
        };
        /** Key for the probe's named TSBs: the requested TSB name with the
            exact value schema ``tsb`` chose and the structural twin. The
            name is part of it because one value Bundle can be registered
            under several names. */
        struct ProbeTSBundleKey {
            std::string name{};
            const ValueTypeMetaData *value{nullptr};
            const TSValueTypeMetaData *structural{nullptr};
            bool operator==(const ProbeTSBundleKey &) const noexcept = default;
        };
        struct ProbeTSBundleKeyHash {
            size_t operator()(const ProbeTSBundleKey &key) const noexcept {
                return combine(combine(std::hash<std::string>{}(key.name),
                                       std::hash<const ValueTypeMetaData *>{}(key.value)),
                               std::hash<const TSValueTypeMetaData *>{}(key.structural));
            }
        };
        /** Key for the probe's named Bundles: everything ``bundle`` builds
            one from, so a staged Bundle is reused only for the same request. */
        struct ProbeBundleKey {
            std::string bundle_namespace{};
            std::string local_name{};
            const ValueTypeMetaData *un_named{nullptr};
            std::vector<const ValueTypeMetaData *> parents{};
            bool is_abstract{false};
            std::string discriminator{};
            std::string discriminator_value{};
            std::vector<const ValueTypeMetaData *> generic_arguments{};
            bool operator==(const ProbeBundleKey &) const noexcept = default;
        };
        struct ProbeBundleKeyHash {
            size_t operator()(const ProbeBundleKey &key) const noexcept {
                size_t seed = combine(std::hash<std::string>{}(key.bundle_namespace),
                                      std::hash<std::string>{}(key.local_name));
                seed = combine(seed, std::hash<const ValueTypeMetaData *>{}(key.un_named));
                for (const auto *parent : key.parents) { seed = combine(seed, std::hash<const ValueTypeMetaData *>{}(parent)); }
                seed = combine(seed, std::hash<bool>{}(key.is_abstract));
                seed = combine(seed, std::hash<std::string>{}(key.discriminator));
                seed = combine(seed, std::hash<std::string>{}(key.discriminator_value));
                for (const auto *argument : key.generic_arguments) {
                    seed = combine(seed, std::hash<const ValueTypeMetaData *>{}(argument));
                }
                return seed;
            }
        };
        /** Key for the probe's projected Bundles: the published key plus the
            held parents ``projected_bundle`` builds one with. */
        struct ProbeProjectedBundleKey {
            const ValueTypeMetaData *origin{nullptr};
            const ValueTypeMetaData *structural{nullptr};
            std::vector<const ValueTypeMetaData *> parents{};
            bool operator==(const ProbeProjectedBundleKey &) const noexcept = default;
        };
        struct ProbeProjectedBundleKeyHash {
            size_t operator()(const ProbeProjectedBundleKey &key) const noexcept {
                size_t seed = combine(std::hash<const ValueTypeMetaData *>{}(key.origin),
                                      std::hash<const ValueTypeMetaData *>{}(key.structural));
                for (const auto *parent : key.parents) { seed = combine(seed, std::hash<const ValueTypeMetaData *>{}(parent)); }
                return seed;
            }
        };

        /** Key for the value-side ``list`` cache: element type + size + variadic-tuple flag. */
        struct ListKey
        {
            const ValueTypeMetaData *element_type{nullptr};
            size_t fixed_size{0};
            bool variadic_tuple{false};
            bool fixed_extent{false};
            bool operator==(const ListKey &) const noexcept = default;
        };
        struct ListKeyHash
        {
            size_t operator()(const ListKey &k) const noexcept
            {
                size_t seed = std::hash<const ValueTypeMetaData *>{}(k.element_type);
                seed = combine(seed, std::hash<size_t>{}(k.fixed_size));
                seed = combine(seed, std::hash<bool>{}(k.variadic_tuple));
                seed = combine(seed, std::hash<bool>{}(k.fixed_extent));
                return seed;
            }
        };

        /** Key for the value-side ``map`` cache: ``(key_type, value_type)``. */
        struct MapKey
        {
            const ValueTypeMetaData *key_type{nullptr};
            const ValueTypeMetaData *element_type{nullptr};
            bool operator==(const MapKey &) const noexcept = default;
        };
        struct MapKeyHash
        {
            size_t operator()(const MapKey &k) const noexcept
            {
                size_t seed = std::hash<const ValueTypeMetaData *>{}(k.key_type);
                return combine(seed, std::hash<const ValueTypeMetaData *>{}(k.element_type));
            }
        };

        /** Shared key for ``cyclic_buffer`` and ``queue`` caches: ``(element, size)``. */
        struct SizedKey
        {
            const ValueTypeMetaData *element_type{nullptr};
            size_t size{0};
            bool operator==(const SizedKey &) const noexcept = default;
        };
        struct SizedKeyHash
        {
            size_t operator()(const SizedKey &k) const noexcept
            {
                size_t seed = std::hash<const ValueTypeMetaData *>{}(k.element_type);
                return combine(seed, std::hash<size_t>{}(k.size));
            }
        };

        /** Key for the ``tsd`` cache: ``(value-key-type, ts-value-schema)``. */
        struct TSDictKey
        {
            const ValueTypeMetaData *key_type{nullptr};
            const TSValueTypeMetaData *value_ts{nullptr};
            bool operator==(const TSDictKey &) const noexcept = default;
        };
        struct TSDictKeyHash
        {
            size_t operator()(const TSDictKey &k) const noexcept
            {
                size_t seed = std::hash<const ValueTypeMetaData *>{}(k.key_type);
                return combine(seed, std::hash<const TSValueTypeMetaData *>{}(k.value_ts));
            }
        };

        /** Key for the ``tsl`` cache: ``(element-ts-schema, fixed_size)``. */
        struct TSListKey
        {
            const TSValueTypeMetaData *element_ts{nullptr};
            size_t fixed_size{unbounded_tsl_size};
            bool operator==(const TSListKey &) const noexcept = default;
        };
        struct TSListKeyHash
        {
            size_t operator()(const TSListKey &k) const noexcept
            {
                size_t seed = std::hash<const TSValueTypeMetaData *>{}(k.element_ts);
                return combine(seed, std::hash<size_t>{}(k.fixed_size));
            }
        };

        /**
         * Key for the ``tsw`` cache: ``(value-type, is_duration_based, p1, p2)``.
         *
         * ``p1`` and ``p2`` carry either tick-window ``(period, min_period)`` or
         * duration-window ``(time_range, min_time_range)`` counts depending on
         * ``is_duration_based``.
         */
        struct TSWindowKey
        {
            const ValueTypeMetaData *value_type{nullptr};
            bool is_duration_based{false};
            std::int64_t param1{0};
            std::int64_t param2{0};
            bool operator==(const TSWindowKey &) const noexcept = default;
        };
        struct TSWindowKeyHash
        {
            size_t operator()(const TSWindowKey &k) const noexcept
            {
                size_t seed = std::hash<const ValueTypeMetaData *>{}(k.value_type);
                seed = combine(seed, std::hash<bool>{}(k.is_duration_based));
                seed = combine(seed, std::hash<std::int64_t>{}(k.param1));
                seed = combine(seed, std::hash<std::int64_t>{}(k.param2));
                return seed;
            }
        };

        /** Key for the ``un_named_tsb`` cache: ordered ``(field_name, ts-schema)`` fields. TSB name is **not** part of the key. */
        struct TSBundleKey
        {
            struct Field
            {
                std::string name;
                const TSValueTypeMetaData *type{nullptr};
                bool operator==(const Field &) const noexcept = default;
            };
            std::vector<Field> fields;
            bool operator==(const TSBundleKey &) const noexcept = default;
        };
        struct TSBundleKeyHash
        {
            size_t operator()(const TSBundleKey &k) const noexcept
            {
                size_t seed = 0;
                for (const auto &f : k.fields)
                {
                    seed = combine(seed, std::hash<std::string>{}(f.name));
                    seed = combine(seed, std::hash<const TSValueTypeMetaData *>{}(f.type));
                }
                return seed;
            }
        };

        /** Key for the named-TSB cache: ``(name, un_named_pointer)``. */
        struct NamedTSBundleKey
        {
            std::string name;
            const TSValueTypeMetaData *un_named{nullptr};
            bool operator==(const NamedTSBundleKey &) const noexcept = default;
        };
        struct NamedTSBundleKeyHash
        {
            size_t operator()(const NamedTSBundleKey &k) const noexcept
            {
                size_t seed = std::hash<std::string>{}(k.name);
                return combine(seed, std::hash<const TSValueTypeMetaData *>{}(k.un_named));
            }
        };

        // Auxiliary memory referenced by metadata (canonical labels, TS display names, field arrays).
        mutable TypeSystemRecursiveMutex mutex_;
        std::vector<std::unique_ptr<std::string>> name_storage_;
        std::vector<std::unique_ptr<ValueFieldMetaData[]>> value_field_storage_;
        std::vector<std::unique_ptr<TSFieldMetaData[]>> ts_field_storage_;
        std::vector<std::unique_ptr<BundleHierarchyMetaData>> bundle_hierarchy_storage_;
        std::uint64_t bundle_hierarchy_generation_{0};
        // Atomic so per-tick generation-checked caches can validate
        // without touching the registry mutex; written under mutex_ on reset.
        std::atomic<std::uint64_t> reset_generation_{0};

        // Identity caches: thin wrappers over InternTable that own the
        // metadata. Equivalent keys always return the same canonical pointer.
        // RTTI object addresses are not unique for hidden hgraph types across
        // Mach-O/ELF shared-library boundaries. The ABI type name is stable
        // within one process/toolchain and lets an extension resolve the same
        // scalar registered by a core hgraph DSO.
        InternTable<std::string, ValueTypeMetaData> scalar_cache_;
        InternTable<std::string, ValueTypeMetaData> synthetic_scalar_cache_;
        InternTable<TupleKey, ValueTypeMetaData, TupleKeyHash> tuple_cache_;
        InternTable<BundleKey, ValueTypeMetaData, BundleKeyHash> bundle_cache_;
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> owned_cache_;
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> shared_cache_;
        InternTable<NamedBundleKey, ValueTypeMetaData, NamedBundleKeyHash> named_bundle_cache_;
        InternTable<ProjectedBundleKey, ValueTypeMetaData, ProjectedBundleKeyHash> projected_bundle_cache_;
        std::vector<std::unique_ptr<BundleHierarchyMetaData>> projected_bundle_hierarchy_storage_;
        /** Hierarchies of the Bundles a ``probe`` staged, kept apart so enumeration never lists them. */
        std::vector<std::unique_ptr<BundleHierarchyMetaData>> probe_hierarchy_storage_;
        std::vector<const ValueTypeMetaData *> projected_bundle_schemas_;
        std::vector<std::unique_ptr<ValueTypeMetaData>> recursive_bundle_storage_;
        InternTable<std::string, ValueTypeMetaData> named_enum_cache_;
        InternTable<std::string, ValueTypeMetaData> opaque_python_cache_;
        InternTable<ListKey, ValueTypeMetaData, ListKeyHash> list_cache_;
        InternTable<SizedKey, ValueTypeMetaData, SizedKeyHash> array_cache_;
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> set_cache_;
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> mutable_list_cache_;
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> nullable_tuple_cache_;
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> optional_cache_;
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> series_cache_;
        InternTable<MapKey, ValueTypeMetaData, MapKeyHash> frame_cache_;
        /** The un-typed ``frame`` scalar, cached for LOCK-FREE reads.
            ``value_is_a`` runs without the registry lock, so it cannot call
            ``is_frame`` (which takes it) to recognise the top of the frame
            family. Published by ``frame()``; null until a frame is built,
            which is exactly when no frame can be compared anyway. */
        std::atomic<const ValueTypeMetaData *> frame_base_{nullptr};
        InternTable<const ValueTypeMetaData *, ValueTypeMetaData> mutable_set_cache_;
        InternTable<MapKey, ValueTypeMetaData, MapKeyHash> map_cache_;
        InternTable<MapKey, ValueTypeMetaData, MapKeyHash> mutable_map_cache_;
        InternTable<SizedKey, ValueTypeMetaData, SizedKeyHash> cyclic_buffer_cache_;
        InternTable<SizedKey, ValueTypeMetaData, SizedKeyHash> queue_cache_;
        InternTable<int, ValueTypeMetaData>                    any_cache_;  // singleton, interned under key 0

        InternTable<const ValueTypeMetaData *, TSValueTypeMetaData> ts_cache_;
        InternTable<const ValueTypeMetaData *, TSValueTypeMetaData> tss_cache_;
        InternTable<TSDictKey, TSValueTypeMetaData, TSDictKeyHash> tsd_cache_;
        InternTable<TSListKey, TSValueTypeMetaData, TSListKeyHash> tsl_cache_;
        InternTable<TSWindowKey, TSValueTypeMetaData, TSWindowKeyHash> tsw_cache_;
        InternTable<TSBundleKey, TSValueTypeMetaData, TSBundleKeyHash> tsb_cache_;
        InternTable<NamedTSBundleKey, TSValueTypeMetaData, NamedTSBundleKeyHash> named_tsb_cache_;
        // ``probe``'s staged schemas: never published, reused by a later
        // probe of the same request (see ``probe``).
        InternTable<ProbeTSBundleKey, TSValueTypeMetaData, ProbeTSBundleKeyHash> probe_tsb_cache_;
        InternTable<ProbeBundleKey, ValueTypeMetaData, ProbeBundleKeyHash> probe_bundle_cache_;
        InternTable<ProbeProjectedBundleKey, ValueTypeMetaData, ProbeProjectedBundleKeyHash> probe_projected_bundle_cache_;
        InternTable<ExactTSBundleKey, TSValueTypeMetaData, ExactTSBundleKeyHash> exact_tsb_cache_;
        InternTable<const TSValueTypeMetaData *, TSValueTypeMetaData> ref_cache_;

        // Aliasing maps: borrow pointers to canonical metadata stored in the
        // identity caches above; do not own the metadata.
        std::unordered_map<std::string, const ValueTypeMetaData *> value_name_cache_;
        std::unordered_map<std::string, const TSValueTypeMetaData *> ts_name_cache_;
        // ``declare_released_name``: by registered name, and the reverse.
        // Declare ``name`` where it is composed from a renamed bundle's.
        void declare_composed_released_name(const std::string &name);
        std::unordered_map<std::string, std::string>              released_names_;
        std::unordered_map<std::string, std::vector<std::string>> names_by_released_;
        // What the open probes staged, visible only while a probe runs:
        // names (to value_type / time_series_type), dereference results (so
        // deref_cache_ never holds a staged schema) and projections by their
        // published key (so two requests in one probe conflict as at
        // wiring). The journal records each entry in order so a nested probe
        // forgets only its own.
        std::size_t probe_depth_{0};
        std::unordered_map<std::string, const ValueTypeMetaData *> probe_value_names_;
        std::unordered_map<std::string, const TSValueTypeMetaData *> probe_ts_names_;
        std::unordered_map<const TSValueTypeMetaData *, const TSValueTypeMetaData *> probe_deref_cache_;
        std::unordered_map<ProjectedBundleKey, const ValueTypeMetaData *, ProjectedBundleKeyHash> probe_projected_bundles_;
        struct ProbeEntry
        {
            enum class Kind
            {
                ValueName,
                TimeSeriesName,
                Dereference,
                Projection
            };
            Kind                       kind{Kind::ValueName};
            std::string                name{};
            const TSValueTypeMetaData *deref_key{nullptr};
            ProjectedBundleKey         projection{};
        };
        std::vector<ProbeEntry> probe_journal_;

        // Transformation cache (REF dereferencing): values are borrowed
        // pointers to metadata owned by other caches.
        std::unordered_map<const TSValueTypeMetaData *, const TSValueTypeMetaData *> deref_cache_;

        // Singletons that don't fit any of the keyed caches.
        std::unique_ptr<TSValueTypeMetaData> signal_meta_;
        const ValueTypeMetaData *time_series_reference_meta_{nullptr};
        /** Stored names by spelling, so interning a name does not scan them all. */
        std::unordered_map<std::string_view, const char *> name_index_;
    };

    template <typename T>
    const ValueTypeMetaData *TypeRegistry::register_scalar(std::string_view name, ValueTypeFlags extra_flags)
    {
        const std::lock_guard lock(mutex_);
        const std::string_view canonical_name = name.empty() ? std::string_view{typeid(T).name()} : name;
        const ValueTypeMetaData *meta = register_scalar_impl(
            typeid(T).name(),
            canonical_name,
            compute_scalar_flags<T>() | extra_flags,
            &MemoryUtils::plan_for<T>());
        // Pair the schema with the canonical (plan, ops) binding so
        // ``Value(T{...})`` and ``scalar_type<T>()`` resolve uniformly.
        // ``ops_for<T>`` lives in ``value_ops.h``; we forward-declare the
        // helper to avoid a circular header dependency.
        ValuePlanFactory::instance().register_atomic(meta, &MemoryUtils::plan_for<T>(), &ops_for<T>(),
                                                     debug_atomic_kind_for<T>());
        return meta;
    }

    /**
     * Convenience: look up the canonical binding for a scalar type ``T`` that
     * has previously been registered through ``register_scalar``. Returns
     * ``nullptr`` when no binding exists for the type.
     */
    template <typename T>
    [[nodiscard]] inline ValueTypeRef TypeRegistry::scalar_type() const
    {
        // Generation-checked per-thread cache. ``Value{T}`` construction
        // sits on per-tick paths (JSON atomic reads, reference publication),
        // and the uncached lookup takes the registry AND plan-factory
        // mutexes plus a typeid-string allocation. Only a successful
        // resolution is cached (pre-registration probes stay correct), and
        // the reset generation invalidates it — a registry reset frees the
        // interned records the cache points at (test-only; see the header
        // preamble).
        struct Cached
        {
            std::uint64_t generation{0};
            ValueTypeRef  binding{nullptr};
        };
        thread_local Cached cached{};
        const auto current = reset_generation();
        if (cached.binding.bound() && cached.generation == current) { return cached.binding; }
        ValueTypeRef resolved{};
        {
            const std::lock_guard lock(mutex_);
            const ValueTypeMetaData *meta = scalar_cache_.find(std::string{typeid(T).name()});
            if (meta == nullptr) { return {}; }
            resolved = ValuePlanFactory::instance().find_type(meta);
        }
        if (resolved.bound()) { cached = {current, resolved}; }
        return resolved;
    }

    // Standard scalar plans and value-operation tables must have exactly one
    // process-wide address. In shared builds an inline function-local static
    // would otherwise be instantiated independently in the runtime, stdlib,
    // Python module, and every downstream node extension. Keep these common
    // specializations in hgraph_runtime; custom extension scalar types still
    // instantiate their bindings in the extension that owns the type.
#define HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Type)                                                \
    extern template HGRAPH_EXPORT const MemoryUtils::StoragePlan &MemoryUtils::plan_for<Type>() noexcept; \
    extern template HGRAPH_EXPORT const ValueOps &ops_for<Type>() noexcept

    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Bool);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Int);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Float);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Date);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(DateTime);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(TimeDelta);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Time);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Str);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Bytes);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Frame);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(Series);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(std::int8_t);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(std::int16_t);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(std::int32_t);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(std::uint8_t);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(std::uint16_t);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(std::uint32_t);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(std::uint64_t);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(float);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(TimeSeriesReference);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(ValueCallable);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(WiredFn);
    HGRAPH_DECLARE_STANDARD_SCALAR_BINDING(TypeCarrier);

#undef HGRAPH_DECLARE_STANDARD_SCALAR_BINDING
}  // namespace hgraph

#endif  // HGRAPH_CPP_ROOT_TYPE_REGISTRY_H
