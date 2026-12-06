#ifndef HGRAPH_CPP_ROOT_STATIC_SCHEMA_H
#define HGRAPH_CPP_ROOT_STATIC_SCHEMA_H

#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/type_carrier.h>
#include <hgraph/types/value/native_value_traits.h>

#include <cstddef>
#include <cstdint>
#include <array>
#include <optional>
#include <string>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace hgraph
{
    /**
     * Static schema is the C++-side compile-time vocabulary for describing
     * the same shapes the runtime ``TypeRegistry`` interns. Each marker
     * type below is a small struct template that carries its shape entirely
     * in template parameters; nothing instantiates at runtime.
     *
     * The bridge to the runtime is the ``schema_descriptor<T>`` /
     * ``scalar_descriptor<T>`` / ``ts_field_descriptor<F>`` trait family at
     * the bottom of this header. Each descriptor has one or two compile-
     * time queries (``is_concrete()``) and a single accessor that calls
     * into the registry every time:
     *
     * - ``scalar_descriptor<T>::value_meta()``
     *     ↪ ``TypeRegistry::register_scalar<T>(...)``
     * - ``schema_descriptor<TSchema>::ts_meta()``
     *     ↪ ``TypeRegistry::ts(...)`` / ``tss(...)`` / ``tsd(...)`` / etc.
     *
     * The descriptors deliberately do **not** cache the resolved pointer
     * in a function-local static. The registry's intern tables are
     * already the canonical cache: a second call into ``ts(...)`` /
     * ``tsd(...)`` / etc. with the same inputs returns the same pointer
     * via the InternTable hash lookup. Skipping the descriptor-side cache
     * keeps the lookup correct across registry resets (tests reset the
     * registries between cases via the test-fixture listener).
     *
     * See ``data_structures/schemas/static_schema.rst`` for the design
     * narrative.
     */

    /**
     * Compile-time string literal usable as a non-type template parameter.
     * Used to embed names (field names, bundle names) directly into a
     * schema type.
     */
    template <std::size_t N>
    struct fixed_string
    {
        char value[N]{};

        constexpr fixed_string(const char (&src)[N])
        {
            for (std::size_t i = 0; i < N; ++i) { value[i] = src[i]; }
        }

        [[nodiscard]] constexpr std::string_view sv() const noexcept
        {
            // Strip the trailing null terminator from the literal.
            return std::string_view{value, N - 1};
        }
    };

    template <std::size_t N>
    fixed_string(const char (&)[N]) -> fixed_string<N>;

    template <typename TBundle> struct value_schema_descriptor;

    // -----------------------------------------------------------------
    // Time-series marker types
    // -----------------------------------------------------------------

    /** Scalar time-series schema; equivalent to ``TS[T]`` in the runtime. */
    template <typename TValue>
    struct TS
    {
        using value_type = TValue;
    };

    /** Set time-series schema; equivalent to ``TSS[T]``. */
    template <typename TValue>
    struct TSS
    {
        using value_type = TValue;
    };

    /** Dict time-series schema; equivalent to ``TSD[K, V]``. */
    template <typename TKey, typename TValueSchema>
    struct TSD
    {
        using key_type     = TKey;
        using value_schema = TValueSchema;
    };

    /** Named size variable used in generic fixed-size schemas, e.g. ``TSL<TS<Int>, SIZE<"N">>``. */
    template <fixed_string Name, std::size_t... TConstraints>
    struct SizeVar
    {
        static constexpr auto name_sv = Name;

        [[nodiscard]] constexpr bool operator==(const SizeVar &) const noexcept = default;
    };

    template <fixed_string Name, std::size_t... TConstraints>
    inline constexpr SizeVar<Name, TConstraints...> SIZE{};

    /** Time-series type variable used in generic schemas. Resolution happens at wiring time. */
    template <fixed_string Name, typename... TConstraints>
    struct TsVar;

    /** List time-series schema; equivalent to ``TSL[T, N?]`` (including fixed size 0). The default extent is unbounded
        for a concrete schema and remains the any-size spelling when lowered as an operator pattern. */
    template <typename TElementSchema, auto FixedSize = unbounded_tsl_size>
    struct TSL
    {
        using element_schema             = TElementSchema;
        static constexpr auto fixed_size = FixedSize;
    };

    /** Node input marker for positional arguments. Nonempty packs have a fixed extent; empty packs use an unwired growing list. */
    template <typename TElementSchema = TsVar<"args">>
    struct Args
    {
        using element_schema             = TElementSchema;
        static constexpr auto fixed_size = SIZE<"args_len">;
    };

    /**
     * Tick-based sliding window; equivalent to runtime ``TSW`` constructed
     * via ``tsw(value_type, period, min_period)``. Duration-based windows
     * are not yet expressible as a compile-time type — use the runtime
     * registry for that case. Omitting ``MinPeriod`` makes it equal to
     * ``Period``.
     */
    template <typename TValue, std::size_t Period, std::size_t MinPeriod = Period>
    struct TSW
    {
        using value_type                      = TValue;
        static constexpr std::size_t period     = Period;
        static constexpr std::size_t min_period = MinPeriod;
    };

    /** Duration-based sliding window with compile-time microsecond bounds. */
    template <typename TValue, std::int64_t PeriodMicros, std::int64_t MinPeriodMicros = PeriodMicros> struct TSWDuration
    {
        using value_type                                = TValue;
        static constexpr std::int64_t period_micros     = PeriodMicros;
        static constexpr std::int64_t min_period_micros = MinPeriodMicros;
    };

    /** Window time-series schema wildcard; matches any tick/duration window period. */
    template <typename TValue>
    struct TSWAny
    {
        using value_type = TValue;
    };

    /** REF marker; equivalent to runtime ``REF<TSchema>``. */
    template <typename TSchema>
    struct REF
    {
        using target_schema = TSchema;
    };

    /** Signal marker. */
    struct SIGNAL
    {};

    /** Named field used inside ``Bundle`` / ``UnNamedBundle`` / ``TSB`` / ``UnNamedTSB``. */
    template <fixed_string Name, typename TSchema>
    struct Field
    {
        using schema                  = TSchema;
        static constexpr auto name_sv = Name;
    };

    /** Un-named (structural) value-layer compound; corresponds to ``un_named_bundle``. */
    template <typename... TFields>
    struct UnNamedBundle
    {};

    /** Named value-layer compound; corresponds to ``bundle(name, fields)``. */
    template <fixed_string Name, typename... TFields>
    struct Bundle
    {
        static constexpr auto name_sv = Name;
    };

    /** Immediate parents of a generated nominal Bundle declaration. */
    template <typename... TParents> struct BundleParents
    {};

    /** Concrete type arguments of a generated generic Bundle specialization. */
    template <typename... TArguments> struct BundleArguments
    {};

    /**
     * Rich named value-layer compound used by generated language modules.
     *
     * ``Bundle`` remains the concise C++ authoring form. ``NominalBundle``
     * additionally preserves the source namespace, abstract hierarchy, and
     * concrete generic arguments that a language compiler already knows.
     */
    template <fixed_string Namespace, fixed_string LocalName, bool Abstract, typename TParents, typename TArguments,
              typename... TFields>
    struct NominalBundle
    {
        static constexpr auto namespace_sv  = Namespace;
        static constexpr auto local_name_sv = LocalName;
        static constexpr bool abstract      = Abstract;
        using parents                       = TParents;
        using arguments                     = TArguments;
    };

    /** One-pointer, on-demand owner for a value-layer schema. */
    template <typename TValue>
    struct Owned
    {
        using value_type = TValue;
    };

    /**
     * A recursive edge of a ``NominalBundle``: one owner of
     * ``TTarget::value_type`` (RFC 0041). ``TTarget`` is a class with a nested
     * ``value_type``; it may be incomplete where the edge is written, so a
     * struct can name itself or one declared after it. A ``NominalBundle``
     * with an edge registers through ``TypeRegistry::recursive_bundle_closure``.
     */
    template <typename TTarget>
    struct Edge
    {};

    /** Immutable one-pointer handle into the process-wide shared-value arena. */
    template <typename TValue>
    struct Shared
    {
        using value_type = TValue;
    };

    /** Type-erased scalar value. Storage is the native ``Any`` box, whose
        contained ``Value`` retains its concrete schema and ownership. */
    struct AnyValue
    {};

    /** Un-named (structural) time-series bundle; corresponds to ``un_named_tsb``. */
    template <typename... TFields>
    struct UnNamedTSB
    {};

    /** Node input marker for Python-style ``**kwargs`` packing; ``Kwargs<>`` resolves as ``UnNamedTSB<TsVar<"kwargs">>``. */
    template <typename... TFields>
    struct Kwargs
    {};

    /** Named time-series bundle; corresponds to ``tsb(name, fields)``. */
    template <fixed_string Name, typename... TFields>
    struct TSB
    {
        static constexpr auto name_sv = Name;
    };

    /**
     * Named TSB whose identity comes from a rich value-layer Bundle.
     * Fields remain explicit because temporal structs are lifted recursively,
     * rather than treating a nested Bundle as one atomic ``TS`` value.
     */
    template <typename TValueBundle, typename... TFields> struct NominalTSB
    {
        using value_bundle = TValueBundle;
    };

    template <typename TValue> struct Optional;
    template <typename TElement> struct HomogeneousTuple;
    template <typename... TElements> struct FixedTuple;
    template <typename TElement> struct Set;
    template <typename TKey, typename TValue> struct Map;

    namespace static_schema_detail
    {
        template <typename T> struct native_field_schema { using type = T; };
        template <NativeBundleValue T> struct native_field_schema<T> { using type = typename native_bundle<T>::schema; };

        template <NativeBundleValue T, typename Schema = typename native_bundle<T>::schema> struct native_bundle_fields;

        /** The fixed-extent list a ``std::array`` maps to; no public marker spells it. */
        template <typename TElement, std::size_t N> struct fixed_list_schema {};

        /** One canonical spelling of a scalar schema, so a native_bundle member
            may name either the C++ type (``std::vector<Int>``, a mapped
            aggregate) or the schema marker (``HomogeneousTuple<Int>``, its
            ``NominalBundle``) a field declares. */
        template <typename T> struct canonical_scalar_schema { using type = T; };
        template <typename T> using canonical_scalar_schema_t = typename canonical_scalar_schema<T>::type;
        template <NativeBundleValue T> struct canonical_scalar_schema<T> { using type = typename native_bundle<T>::schema; };
        template <typename T, typename A> struct canonical_scalar_schema<std::vector<T, A>>
        { using type = HomogeneousTuple<canonical_scalar_schema_t<T>>; };
        template <typename T> struct canonical_scalar_schema<HomogeneousTuple<T>>
        { using type = HomogeneousTuple<canonical_scalar_schema_t<T>>; };
        template <typename T, std::size_t N> struct canonical_scalar_schema<std::array<T, N>>
        { using type = fixed_list_schema<canonical_scalar_schema_t<T>, N>; };
        template <typename... T> struct canonical_scalar_schema<std::tuple<T...>>
        { using type = FixedTuple<canonical_scalar_schema_t<T>...>; };
        template <typename A, typename B> struct canonical_scalar_schema<std::pair<A, B>>
        { using type = FixedTuple<canonical_scalar_schema_t<A>, canonical_scalar_schema_t<B>>; };
        template <typename... T> struct canonical_scalar_schema<FixedTuple<T...>>
        { using type = FixedTuple<canonical_scalar_schema_t<T>...>; };
        template <NativeOrderedSet T> struct canonical_scalar_schema<T>
        { using type = Set<canonical_scalar_schema_t<typename T::key_type>>; };
        template <typename K, typename H, typename E, typename A>
        struct canonical_scalar_schema<std::unordered_set<K, H, E, A>> { using type = Set<canonical_scalar_schema_t<K>>; };
        template <typename K> struct canonical_scalar_schema<Set<K>> { using type = Set<canonical_scalar_schema_t<K>>; };
        template <NativeOrderedMap T> struct canonical_scalar_schema<T>
        { using type = Map<canonical_scalar_schema_t<typename T::key_type>,
                           canonical_scalar_schema_t<typename T::mapped_type>>; };
        template <typename K, typename V, typename H, typename E, typename A>
        struct canonical_scalar_schema<std::unordered_map<K, V, H, E, A>>
        { using type = Map<canonical_scalar_schema_t<K>, canonical_scalar_schema_t<V>>; };
        template <typename K, typename V> struct canonical_scalar_schema<Map<K, V>>
        { using type = Map<canonical_scalar_schema_t<K>, canonical_scalar_schema_t<V>>; };
        template <typename T> struct canonical_scalar_schema<Optional<T>>
        { using type = Optional<canonical_scalar_schema_t<T>>; };

        template <typename Member, typename Schema>
        inline constexpr bool native_field_matches =
            std::is_same_v<canonical_scalar_schema_t<Member>, canonical_scalar_schema_t<Schema>>;

        template <typename Member, typename Schema>
        inline constexpr bool native_field_matches<std::optional<Member>, Optional<Schema>> = native_field_matches<Member, Schema>;

        /** A container member keeps its C++ type on its ``TS`` endpoint, so the
            endpoint reads and writes the container itself; the descriptor
            resolves it to the same schema as the declared field. */
        template <typename Member, typename Schema> struct native_ts_field { using type = TS<Schema>; };
        template <NativeContainerValue Member, typename Schema>
        struct native_ts_field<Member, Schema> { using type = TS<Member>; };
        /** Likewise an optional member keeps its C++ payload type, so the
            endpoint's typed ``set`` takes the payload itself. */
        template <typename Payload, typename Schema>
        struct native_ts_field<std::optional<Payload>, Optional<Schema>> { using type = TS<Optional<Payload>>; };
        template <NativeBundleValue Member, typename Schema>
        struct native_ts_field<Member, Schema> { using type = typename native_bundle_fields<Member>::time_series; };

        template <NativeBundleValue T, fixed_string Namespace, fixed_string Name, bool Abstract,
                  typename Parents, typename Arguments, typename... Fields>
        struct native_bundle_fields<T, NominalBundle<Namespace, Name, Abstract, Parents, Arguments, Fields...>>
        {
            static_assert(!Abstract && std::is_aggregate_v<T>, "native_bundle requires a concrete aggregate");
            static constexpr auto &members = native_bundle<T>::members;
            static_assert(std::tuple_size_v<std::remove_cvref_t<decltype(members)>> == sizeof...(Fields),
                          "native_bundle requires one member pointer per schema field");
            using indices = std::index_sequence_for<Fields...>;
            template <std::size_t I> using field = std::tuple_element_t<I, std::tuple<Fields...>>;

            template <std::size_t I>
            using member_type = std::remove_cvref_t<decltype(std::declval<T &>().*std::get<I>(members))>;

            template <std::size_t... I>
            static auto temporal_schema(std::index_sequence<I...>) {
                static_assert((native_field_matches<member_type<I>, typename Fields::schema> && ...),
                              "native_bundle member type must match the corresponding schema field");
                return NominalTSB<T, Field<Fields::name_sv, typename native_ts_field<member_type<I>, typename Fields::schema>::type>...>{};
            }
            using time_series = decltype(temporal_schema(indices{}));
        };
    }

    /** A nominal time-series bundle backed by a C++ aggregate at its authoring interface. */
    template <NativeBundleValue T> using NativeTSB = typename static_schema_detail::native_bundle_fields<T>::time_series;

    /** Exact held fields and parents of one ordinary nominal origin (RFC 0046). */
    template <typename TOrigin, typename TParents, typename... TFields> struct HeldNominalBundle
    {
        using ordinary_origin = TOrigin;
        using parents = TParents;
    };

    /** Derive a TSB schema from a value-layer Bundle by lifting each field to ``TS<Field>``. */
    template <typename TValueBundle>
    struct TimeSeriesBundleFromScalar
    {
        static_assert(!std::is_same_v<TValueBundle, TValueBundle>,
                      "TimeSeriesBundleFromScalar requires Bundle or UnNamedBundle");
    };

    template <typename... TFields>
    struct TimeSeriesBundleFromScalar<UnNamedBundle<TFields...>>
    {
        using type = UnNamedTSB<Field<TFields::name_sv, TS<typename TFields::schema>>...>;
    };

    template <fixed_string Name, typename... TFields>
    struct TimeSeriesBundleFromScalar<Bundle<Name, TFields...>>
    {
        using type = TSB<Name, Field<TFields::name_sv, TS<typename TFields::schema>>...>;
    };

    /** Public shorthand for the canonical field-expanded form of a scalar Bundle. */
    template <typename TValueBundle>
    using TSBFromScalar = typename TimeSeriesBundleFromScalar<TValueBundle>::type;

    template <fixed_string Name, typename... TConstraints>
    struct TsVar
    {
        static constexpr auto name_sv = Name;
    };

    /** Scalar (value-layer) type variable used in generic schemas. */
    template <fixed_string Name, typename... TConstraints>
    struct ScalarVar
    {
        static constexpr auto name_sv = Name;
    };

    /**
     * ``TypeArg`` default marker: the omitted argument resolves from the
     * carried pattern itself after the candidate's resolvers ran (Python's
     * ``AUTO_RESOLVE``). See ``TypeArg``.
     */
    struct AutoResolve
    {
    };

    /**
     * A wiring-time *type argument* parameter (RFC 0033): the value the caller
     * passes is a type — a time-series schema, a scalar schema or a size —
     * and matching it binds the variables of ``Pattern`` in the candidate's
     * resolution map, before the resolvers run. Declared in an
     * implementation's ``eval`` / ``compose`` parameter list at the position
     * the call expects it, exactly like ``Scalar<>``; it is not a runtime
     * field (``StaticNodeSignature`` leaves it out of the scalar layout) and
     * ``eval`` receives an empty placeholder, so a node's types keep coming
     * from its template parameters. A graph ``compose`` receives the
     * ``TypeCarrier`` the dispatcher matched or materialised.
     *
     * ``Pattern`` is the carried pattern: a time-series marker (``TsVar<"O">``,
     * ``TS<ScalarVar<"T">>``), a scalar marker (``ScalarVar<"T">``, ``Int``)
     * or a ``SizeVar<"N">``. ``Default`` is ``void`` (required argument),
     * ``AutoResolve`` (deferred: materialised from ``Pattern`` after the
     * resolvers) or another pattern type (deferred: materialised from that
     * pattern, then matched against ``Pattern``). A concrete default comes
     * from the ``defaults()`` hook as a ``TypeCarrier`` value.
     */
    template <fixed_string Name, typename Pattern, typename Default = void>
    struct TypeArg
    {
        static constexpr auto field_name = Name;
        using pattern_type              = Pattern;
        using default_type              = Default;

        TypeCarrier carrier{};

        [[nodiscard]] const TypeCarrier &value() const noexcept { return carrier; }
    };

    /** Scalar tuple shape that can match either a runtime tuple or homogeneous tuple-list. */
    template <typename... TElements>
    struct UnknownTuple
    {
        static_assert(sizeof...(TElements) <= 1, "UnknownTuple accepts zero or one element pattern");
    };

    /** Scalar homogeneous tuple, equivalent to Python ``tuple[T, ...]``. */
    template <typename TElement>
    struct HomogeneousTuple
    {
        using element_type = TElement;
    };

    /** Shaped numerical array. Zero (or an omitted dimension) denotes an unbounded 1-D array. */
    template <typename TElement, auto... TDimensions>
    struct ArrayOf
    {
        using element_type = TElement;
    };

    /** Scalar fixed-position tuple. ``Tuple`` is the user-facing alias. */
    template <typename... TElements>
    struct FixedTuple
    {
    };

    template <typename... TElements>
    using Tuple = FixedTuple<TElements...>;

    /** Scalar set. */
    template <typename TElement>
    struct Set
    {
        using element_type = TElement;
    };

    /** Scalar map. */
    template <typename TKey, typename TValue>
    struct Map
    {
        using key_type   = TKey;
        using value_type = TValue;
    };

    /** Arrow Series scalar qualified by its element schema. Runtime storage is ``Series``. */
    template <typename TElement>
    struct SeriesOf
    {
        using element_type = TElement;
    };

    /** Arrow Frame scalar qualified by row and optional Arrow-metadata Bundle schemas. */
    template <typename TSchema, typename TMetadata = void>
    struct FrameOf
    {
        using schema_type = TSchema;
        using metadata_type = TMetadata;
    };

    /**
     * Frame metadata that may be absent, for an operator declaration only:
     * ``FrameOf<R, OptionalFrameMetadata<M>>`` matches a frame of ``R`` with
     * metadata ``M`` or without metadata (runtime spec WIR-23).
     */
    template <typename TMetadata>
    struct OptionalFrameMetadata
    {
        using metadata_type = TMetadata;
    };

    // -----------------------------------------------------------------
    // Descriptor traits: bridge to the runtime registry
    // -----------------------------------------------------------------

    namespace static_schema_detail
    {
        template <typename T>
        inline constexpr bool always_false_v = false;

        template <typename T>
        struct size_var_type_descriptor
        {
            static constexpr bool is_size_var = false;
            [[nodiscard]] static constexpr std::string_view name() noexcept { return {}; }
            [[nodiscard]] static std::vector<std::size_t> constraints() { return {}; }
        };

        template <fixed_string Name, std::size_t... TConstraints>
        struct size_var_type_descriptor<SizeVar<Name, TConstraints...>>
        {
            static constexpr bool is_size_var = true;
            [[nodiscard]] static constexpr std::string_view name() noexcept { return Name.sv(); }
            [[nodiscard]] static std::vector<std::size_t> constraints() { return {TConstraints...}; }
        };

        template <auto TSize>
        struct size_parameter_descriptor
        {
            using raw_type = std::remove_cvref_t<decltype(TSize)>;
            using var      = size_var_type_descriptor<raw_type>;

            static_assert(std::is_integral_v<raw_type> || var::is_size_var,
                          "TSL fixed size must be an integral constant or SIZE<\"Name\">");

            [[nodiscard]] static constexpr bool is_concrete() noexcept { return !var::is_size_var; }
            [[nodiscard]] static constexpr std::size_t concrete_size() noexcept
            {
                if constexpr (is_concrete()) { return static_cast<std::size_t>(TSize); }
                else { return 0; }
            }
            [[nodiscard]] static constexpr std::string_view name() noexcept { return var::name(); }
            [[nodiscard]] static std::vector<std::size_t> constraints() { return var::constraints(); }
        };

        /**
         * Storage for the canonical scalar registration name. ``T`` carries
         * its display name through ``TypeRegistry::register_scalar<T>``;
         * for built-in scalars the name has to be supplied somewhere. We
         * specialise this template per-type for the built-ins; user-
         * defined scalars must specialise it once to register their name.
         */
        template <typename T>
        struct scalar_name;

        template <>
        struct scalar_name<bool>        { static constexpr std::string_view value{"bool"};        };
        template <>
        struct scalar_name<std::int8_t> { static constexpr std::string_view value{"int8"};        };
        template <>
        struct scalar_name<std::int16_t>{ static constexpr std::string_view value{"int16"};       };
        template <>
        struct scalar_name<std::int32_t>{ static constexpr std::string_view value{"int32"};       };
        template <>
        struct scalar_name<std::int64_t>{ static constexpr std::string_view value{"int"};         };
        template <>
        struct scalar_name<std::uint8_t>{ static constexpr std::string_view value{"uint8"};       };
        template <>
        struct scalar_name<std::uint16_t>{ static constexpr std::string_view value{"uint16"};      };
        template <>
        struct scalar_name<std::uint32_t>{ static constexpr std::string_view value{"uint32"};      };
        template <>
        struct scalar_name<std::uint64_t>{ static constexpr std::string_view value{"uint64"};      };
        template <>
        struct scalar_name<float>       { static constexpr std::string_view value{"float32"};     };
        template <>
        struct scalar_name<double>      { static constexpr std::string_view value{"float"};       };
        template <>
        struct scalar_name<std::string> { static constexpr std::string_view value{"str"};         };
        template <>
        struct scalar_name<Date>        { static constexpr std::string_view value{"date"};        };
        template <>
        struct scalar_name<DateTime>    { static constexpr std::string_view value{"datetime"};    };
        template <>
        struct scalar_name<TimeDelta>   { static constexpr std::string_view value{"timedelta"};   };
        template <>
        struct scalar_name<Time>        { static constexpr std::string_view value{"time"};        };
        template <>
        struct scalar_name<Bytes>       { static constexpr std::string_view value{"bytes"};       };
        template <>
        struct scalar_name<TypeCarrier> { static constexpr std::string_view value{"type"};        };
    }  // namespace static_schema_detail

    /**
     * Descriptor for a value-layer scalar type. The default specialisation
     * handles concrete built-in scalars; ``ScalarVar<...>`` is handled by
     * its own specialisation and reports as non-concrete.
     */
    template <typename T>
    struct scalar_descriptor
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            return TypeRegistry::instance().register_scalar<T>(
                static_schema_detail::scalar_name<T>::value);
        }
    };

    template <fixed_string Name, typename... TConstraints>
    struct scalar_descriptor<ScalarVar<Name, TConstraints...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return false; }

        [[nodiscard]] static const ValueTypeMetaData *value_meta() noexcept { return nullptr; }
    };

    template <typename... TElements>
    struct scalar_descriptor<UnknownTuple<TElements...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return false; }

        [[nodiscard]] static const ValueTypeMetaData *value_meta() noexcept { return nullptr; }
    };

    template <typename TElement>
    struct scalar_descriptor<HomogeneousTuple<TElement>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TElement>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().list(scalar_descriptor<TElement>::value_meta(), 0, true);
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TElement, auto... TDimensions>
    struct scalar_descriptor<ArrayOf<TElement, TDimensions...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TElement>::is_concrete() &&
                   (static_schema_detail::size_parameter_descriptor<TDimensions>::is_concrete() && ...);
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                if constexpr (sizeof...(TDimensions) == 0)
                {
                    return TypeRegistry::instance().array(
                        scalar_descriptor<TElement>::value_meta(), 0);
                }
                else
                {
                    const std::vector<std::size_t> dimensions{
                        static_schema_detail::size_parameter_descriptor<TDimensions>::concrete_size()...};
                    return TypeRegistry::instance().array(
                        scalar_descriptor<TElement>::value_meta(), dimensions);
                }
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename... TElements>
    struct scalar_descriptor<FixedTuple<TElements...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return (scalar_descriptor<TElements>::is_concrete() && ...);
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                std::vector<const ValueTypeMetaData *> elements;
                elements.reserve(sizeof...(TElements));
                (elements.push_back(scalar_descriptor<TElements>::value_meta()), ...);
                return TypeRegistry::instance().tuple(elements);
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TElement>
    struct scalar_descriptor<Set<TElement>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TElement>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete()) { return TypeRegistry::instance().set(scalar_descriptor<TElement>::value_meta()); }
            else { return nullptr; }
        }
    };

    template <typename TKey, typename TValue>
    struct scalar_descriptor<Map<TKey, TValue>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TKey>::is_concrete() &&
                   scalar_descriptor<TValue>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().map(scalar_descriptor<TKey>::value_meta(),
                                                    scalar_descriptor<TValue>::value_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    // Standard containers (``native_value_traits.h``): each resolves to the
    // schema of the marker it maps to. Values convert through
    // ``<hgraph/types/native_value.h>``.
    template <typename TElement, typename TAllocator>
    struct scalar_descriptor<std::vector<TElement, TAllocator>> : scalar_descriptor<HomogeneousTuple<TElement>> {};

    template <typename TElement, std::size_t N>
    struct scalar_descriptor<std::array<TElement, N>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return scalar_descriptor<TElement>::is_concrete(); }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().fixed_list(scalar_descriptor<TElement>::value_meta(), N);
            }
            else { return nullptr; }
        }
    };

    template <typename... TElements>
    struct scalar_descriptor<std::tuple<TElements...>> : scalar_descriptor<FixedTuple<TElements...>> {};

    template <typename TFirst, typename TSecond>
    struct scalar_descriptor<std::pair<TFirst, TSecond>> : scalar_descriptor<FixedTuple<TFirst, TSecond>> {};

    template <NativeOrderedSet T>
    struct scalar_descriptor<T> : scalar_descriptor<Set<typename T::key_type>> {};

    template <typename TElement, typename THash, typename TEqual, typename TAllocator>
    struct scalar_descriptor<std::unordered_set<TElement, THash, TEqual, TAllocator>> : scalar_descriptor<Set<TElement>> {};

    template <NativeOrderedMap T>
    struct scalar_descriptor<T> : scalar_descriptor<Map<typename T::key_type, typename T::mapped_type>> {};

    template <typename TKey, typename TValue, typename THash, typename TEqual, typename TAllocator>
    struct scalar_descriptor<std::unordered_map<TKey, TValue, THash, TEqual, TAllocator>>
        : scalar_descriptor<Map<TKey, TValue>> {};

    template <typename TElement>
    struct scalar_descriptor<SeriesOf<TElement>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TElement>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().series(scalar_descriptor<TElement>::value_meta());
            }
            else { return nullptr; }
        }
    };

    template <typename TSchema, typename TMetadata>
    struct scalar_descriptor<FrameOf<TSchema, TMetadata>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TSchema>::is_concrete() &&
                   (std::is_void_v<TMetadata> || scalar_descriptor<TMetadata>::is_concrete());
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                if constexpr (std::is_void_v<TMetadata>)
                {
                    return TypeRegistry::instance().frame(scalar_descriptor<TSchema>::value_meta());
                }
                else
                {
                    return TypeRegistry::instance().frame(scalar_descriptor<TSchema>::value_meta(),
                                                          scalar_descriptor<TMetadata>::value_meta());
                }
            }
            else { return nullptr; }
        }
    };

    template <typename TValue>
    struct scalar_descriptor<Owned<TValue>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TValue>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().owned(scalar_descriptor<TValue>::value_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    /** Schema-only nullable marker. Runtime access uses OptionalView. */
    template <typename TValue>
    struct Optional
    {
        using payload_type = TValue;
        Optional() = delete;
    };

    /** Publish a valid null value; doing nothing remains a silent tick. */
    struct null_t {};
    inline constexpr null_t Null{};

    template <typename TValue>
    struct scalar_descriptor<Optional<TValue>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TValue>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().optional(scalar_descriptor<TValue>::value_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TValue>
    struct scalar_descriptor<Shared<TValue>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TValue>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().shared(scalar_descriptor<TValue>::value_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <>
    struct scalar_descriptor<AnyValue>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            return TypeRegistry::instance().any();
        }
    };

    /** Descriptor for a static time-series schema. Specialised per marker type below. */
    template <typename TSchema>
    struct schema_descriptor
    {
        static_assert(static_schema_detail::always_false_v<TSchema>,
                      "Unsupported static time-series schema");
    };

    template <typename TValue>
    struct schema_descriptor<TS<TValue>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TValue>::is_concrete();
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().ts(scalar_descriptor<TValue>::value_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TValue>
    struct schema_descriptor<TSS<TValue>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TValue>::is_concrete();
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().tss(scalar_descriptor<TValue>::value_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TKey, typename TValueSchema>
    struct schema_descriptor<TSD<TKey, TValueSchema>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TKey>::is_concrete() &&
                   schema_descriptor<TValueSchema>::is_concrete();
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().tsd(scalar_descriptor<TKey>::value_meta(),
                                                    schema_descriptor<TValueSchema>::ts_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TElementSchema, auto FixedSize>
    struct schema_descriptor<TSL<TElementSchema, FixedSize>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return schema_descriptor<TElementSchema>::is_concrete() &&
                   static_schema_detail::size_parameter_descriptor<FixedSize>::is_concrete();
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().tsl(
                    schema_descriptor<TElementSchema>::ts_meta(),
                    static_schema_detail::size_parameter_descriptor<FixedSize>::concrete_size());
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TElementSchema>
    struct schema_descriptor<Args<TElementSchema>>
        : schema_descriptor<TSL<TElementSchema, SIZE<"args_len">>>
    {
    };

    template <typename TValue, std::size_t Period, std::size_t MinPeriod>
    struct schema_descriptor<TSW<TValue, Period, MinPeriod>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TValue>::is_concrete();
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().tsw(
                    scalar_descriptor<TValue>::value_meta(), Period, MinPeriod);
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TValue, std::int64_t PeriodMicros, std::int64_t MinPeriodMicros>
    struct schema_descriptor<TSWDuration<TValue, PeriodMicros, MinPeriodMicros>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return scalar_descriptor<TValue>::is_concrete(); }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta() {
            if constexpr (is_concrete()) {
                return TypeRegistry::instance().tsw_duration(scalar_descriptor<TValue>::value_meta(), TimeDelta{PeriodMicros},
                                                             TimeDelta{MinPeriodMicros});
            } else {
                return nullptr;
            }
        }
    };

    template <typename TValue>
    struct schema_descriptor<TSWAny<TValue>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return false; }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta() noexcept { return nullptr; }
    };

    template <typename TSchema>
    struct schema_descriptor<REF<TSchema>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return schema_descriptor<TSchema>::is_concrete();
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                return TypeRegistry::instance().ref(schema_descriptor<TSchema>::ts_meta());
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <>
    struct schema_descriptor<SIGNAL>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return true; }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            return TypeRegistry::instance().signal();
        }
    };

    template <fixed_string Name, typename... TConstraints>
    struct schema_descriptor<TsVar<Name, TConstraints...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return false; }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta() noexcept { return nullptr; }
    };

    // -----------------------------------------------------------------
    // Field descriptor (TSB / Bundle members) and bundle/TSB descriptors
    // -----------------------------------------------------------------

    /** Descriptor for a ``Field<Name, TSchema>`` used in TSB / UnNamedTSB. */
    template <typename TField>
    struct ts_field_descriptor;

    template <fixed_string Name, typename TSchema>
    struct ts_field_descriptor<Field<Name, TSchema>>
    {
        using schema = TSchema;

        [[nodiscard]] static std::string field_name() { return std::string{Name.sv()}; }

        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return schema_descriptor<TSchema>::is_concrete();
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            return schema_descriptor<TSchema>::ts_meta();
        }
    };

    /** Descriptor for a ``Field<Name, TSchema>`` used in Bundle / UnNamedBundle. */
    template <typename TField>
    struct value_field_descriptor;

    template <fixed_string Name, typename TSchema>
    struct value_field_descriptor<Field<Name, TSchema>>
    {
        using schema = TSchema;

        [[nodiscard]] static std::string field_name() { return std::string{Name.sv()}; }

        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return scalar_descriptor<TSchema>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            return scalar_descriptor<TSchema>::value_meta();
        }
    };

    template <typename... TFields>
    struct schema_descriptor<UnNamedTSB<TFields...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return (ts_field_descriptor<TFields>::is_concrete() && ...);
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
                fields.reserve(sizeof...(TFields));
                (fields.emplace_back(ts_field_descriptor<TFields>::field_name(),
                                     ts_field_descriptor<TFields>::ts_meta()),
                 ...);
                return TypeRegistry::instance().un_named_tsb(fields);
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <fixed_string VarName, typename... TConstraints>
    struct schema_descriptor<UnNamedTSB<TsVar<VarName, TConstraints...>>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return false; }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta() noexcept { return nullptr; }
    };

    template <fixed_string Name, typename... TFields>
    struct schema_descriptor<TSB<Name, TFields...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return (ts_field_descriptor<TFields>::is_concrete() && ...);
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta()
        {
            if constexpr (is_concrete())
            {
                std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
                fields.reserve(sizeof...(TFields));
                (fields.emplace_back(ts_field_descriptor<TFields>::field_name(),
                                     ts_field_descriptor<TFields>::ts_meta()),
                 ...);
                return TypeRegistry::instance().tsb(Name.sv(), fields);
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <typename TValueBundle, typename... TFields> struct schema_descriptor<NominalTSB<TValueBundle, TFields...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept {
            return value_schema_descriptor<TValueBundle>::is_concrete() && (ts_field_descriptor<TFields>::is_concrete() && ...);
        }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta() {
            if constexpr (is_concrete()) {
                const ValueTypeMetaData *value = value_schema_descriptor<TValueBundle>::value_meta();
                std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
                fields.reserve(sizeof...(TFields));
                (fields.emplace_back(ts_field_descriptor<TFields>::field_name(), ts_field_descriptor<TFields>::ts_meta()), ...);
                return TypeRegistry::instance().tsb(value, fields);
            } else {
                return nullptr;
            }
        }
    };

    template <fixed_string Name, fixed_string VarName, typename... TConstraints>
    struct schema_descriptor<TSB<Name, TsVar<VarName, TConstraints...>>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept { return false; }

        [[nodiscard]] static const TSValueTypeMetaData *ts_meta() noexcept { return nullptr; }
    };

    template <typename... TFields>
    struct schema_descriptor<Kwargs<TFields...>> : schema_descriptor<UnNamedTSB<TFields...>>
    {
    };

    template <>
    struct schema_descriptor<Kwargs<>> : schema_descriptor<UnNamedTSB<TsVar<"kwargs">>>
    {
    };

    /** Descriptor for value-layer Bundle/UnNamedBundle. */
    template <typename TBundle>
    struct value_schema_descriptor
    {
        static_assert(static_schema_detail::always_false_v<TBundle>,
                      "value_schema_descriptor only specialises for Bundle / UnNamedBundle");
    };

    template <NativeBundleValue T>
    struct value_schema_descriptor<T> : value_schema_descriptor<typename native_bundle<T>::schema> {};

    template <NativeBundleValue T>
    struct scalar_descriptor<T> : value_schema_descriptor<T> {};

    template <typename... TFields>
    struct value_schema_descriptor<UnNamedBundle<TFields...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return (value_field_descriptor<TFields>::is_concrete() && ...);
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                std::vector<std::pair<std::string, const ValueTypeMetaData *>> fields;
                fields.reserve(sizeof...(TFields));
                (fields.emplace_back(value_field_descriptor<TFields>::field_name(),
                                     value_field_descriptor<TFields>::value_meta()),
                 ...);
                return TypeRegistry::instance().un_named_bundle(fields);
            }
            else
            {
                return nullptr;
            }
        }
    };

    template <fixed_string Name, typename... TFields>
    struct value_schema_descriptor<Bundle<Name, TFields...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept
        {
            return (value_field_descriptor<TFields>::is_concrete() && ...);
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta()
        {
            if constexpr (is_concrete())
            {
                std::vector<std::pair<std::string, const ValueTypeMetaData *>> fields;
                fields.reserve(sizeof...(TFields));
                (fields.emplace_back(value_field_descriptor<TFields>::field_name(),
                                     value_field_descriptor<TFields>::value_meta()),
                 ...);
                return TypeRegistry::instance().bundle(Name.sv(), fields);
            }
            else
            {
                return nullptr;
            }
        }
    };

    namespace static_schema_detail
    {
        /** Whether a NominalBundle field is a recursive ``Edge``, and its target. */
        template <typename TField> struct is_edge_field : std::false_type
        {};

        template <fixed_string Name, typename TTarget> struct is_edge_field<Field<Name, Edge<TTarget>>> : std::true_type
        {
            using target = TTarget;
        };

        /** The structs a recursive closure has met, by registry name, and how to describe each. */
        struct RecursiveTargets
        {
            std::unordered_map<std::string, RecursiveBundleRequest (*)(RecursiveTargets &)> describe{};
        };

        template <typename TParents> struct bundle_parent_descriptors;

        template <typename... TParents> struct bundle_parent_descriptors<BundleParents<TParents...>>
        {
            [[nodiscard]] static constexpr bool is_concrete() noexcept {
                return (value_schema_descriptor<TParents>::is_concrete() && ...);
            }

            [[nodiscard]] static std::vector<const ValueTypeMetaData *> value_metas() {
                return {value_schema_descriptor<TParents>::value_meta()...};
            }
        };

        template <typename TArguments> struct bundle_argument_descriptors;

        template <typename... TArguments> struct bundle_argument_descriptors<BundleArguments<TArguments...>>
        {
            [[nodiscard]] static constexpr bool is_concrete() noexcept {
                return (scalar_descriptor<TArguments>::is_concrete() && ...);
            }

            [[nodiscard]] static std::vector<const ValueTypeMetaData *> value_metas() {
                return {scalar_descriptor<TArguments>::value_meta()...};
            }

            [[nodiscard]] static std::string specialization_name(std::string_view origin) {
                std::string name{origin};
                if constexpr (sizeof...(TArguments) != 0) {
                    name += '[';
                    bool       first  = true;
                    const auto append = [&](const ValueTypeMetaData *argument) {
                        if (!first) { name += ", "; }
                        first = false;
                        name += argument->name();
                    };
                    (append(scalar_descriptor<TArguments>::value_meta()), ...);
                    name += ']';
                }
                return name;
            }
        };
    }  // namespace static_schema_detail

    template <fixed_string Namespace, fixed_string LocalName, bool Abstract, typename TParents, typename TArguments,
              typename... TFields>
    struct value_schema_descriptor<NominalBundle<Namespace, LocalName, Abstract, TParents, TArguments, TFields...>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept {
            return static_schema_detail::bundle_parent_descriptors<TParents>::is_concrete() &&
                   static_schema_detail::bundle_argument_descriptors<TArguments>::is_concrete() &&
                   (value_field_descriptor<TFields>::is_concrete() && ...);
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta() {
            if constexpr (!is_concrete()) {
                return nullptr;
            } else if constexpr ((static_schema_detail::is_edge_field<TFields>::value || ...)) {
                // A recursive struct registers with every struct its edges reach.
                static_schema_detail::RecursiveTargets targets;
                const std::string                      root = qualified_name();
                targets.describe.emplace(root, &recursive_request);
                return TypeRegistry::instance().recursive_bundle_closure(root, [&](std::string_view name) {
                    const auto found = targets.describe.find(std::string{name});
                    if (found == targets.describe.end()) {
                        throw std::logic_error("recursive bundle closure asked for an undescribed '" + std::string{name} + "'");
                    }
                    return found->second(targets);
                });
            } else {
                std::vector<std::pair<std::string, const ValueTypeMetaData *>> fields;
                fields.reserve(sizeof...(TFields));
                (fields.emplace_back(value_field_descriptor<TFields>::field_name(), value_field_descriptor<TFields>::value_meta()),
                 ...);
                return TypeRegistry::instance().bundle(
                    Namespace.sv(),
                    static_schema_detail::bundle_argument_descriptors<TArguments>::specialization_name(LocalName.sv()), fields,
                    static_schema_detail::bundle_parent_descriptors<TParents>::value_metas(), Abstract, "__type__",
                    static_schema_detail::bundle_argument_descriptors<TArguments>::value_metas());
            }
        }

        /** The registry name: the namespace-qualified local name with its arguments. */
        [[nodiscard]] static std::string qualified_name() {
            const std::string local =
                static_schema_detail::bundle_argument_descriptors<TArguments>::specialization_name(LocalName.sv());
            if (Namespace.sv().empty()) { return local; }
            // Appended into one reserved string: GCC 14 misreads the bounds of
            // `operator+` on a temporary here (-Warray-bounds).
            std::string result;
            result.reserve(Namespace.sv().size() + 2U + local.size());
            result.append(Namespace.sv()).append("::").append(local);
            return result;
        }

        /** This struct as one request of a recursive closure; records each edge's target. */
        [[nodiscard]] static RecursiveBundleRequest recursive_request(static_schema_detail::RecursiveTargets &targets) {
            RecursiveBundleRequest request;
            request.definition.bundle_namespace = std::string{Namespace.sv()};
            request.definition.local_name =
                static_schema_detail::bundle_argument_descriptors<TArguments>::specialization_name(LocalName.sv());
            request.definition.parents           = static_schema_detail::bundle_parent_descriptors<TParents>::value_metas();
            request.definition.is_abstract       = Abstract;
            request.definition.generic_arguments = static_schema_detail::bundle_argument_descriptors<TArguments>::value_metas();
            request.definition.fields.reserve(sizeof...(TFields));
            (describe_field<TFields>(request, targets), ...);
            return request;
        }

      private:
        template <typename TField>
        static void describe_field(RecursiveBundleRequest &request, static_schema_detail::RecursiveTargets &targets) {
            if constexpr (static_schema_detail::is_edge_field<TField>::value) {
                using target = typename static_schema_detail::is_edge_field<TField>::target::value_type;
                std::string name = value_schema_descriptor<target>::qualified_name();
                request.edges.emplace_back(request.definition.fields.size(), name);
                targets.describe.try_emplace(std::move(name), &value_schema_descriptor<target>::recursive_request);
                request.definition.fields.push_back({.name = value_field_descriptor<TField>::field_name()});
            } else {
                request.definition.fields.push_back(
                    {.name = value_field_descriptor<TField>::field_name(), .type = value_field_descriptor<TField>::value_meta()});
            }
        }
    };

    namespace static_schema_detail
    {
        template <typename Parents> struct held_nominal_parents;
        template <typename... Parents> struct held_nominal_parents<BundleParents<Parents...>> {
            static constexpr bool is_concrete() noexcept { return (schema_descriptor<Parents>::is_concrete() && ...); }
            static std::vector<const ValueTypeMetaData *> meta() {
                return {schema_descriptor<Parents>::ts_meta()->value_schema...};
            }
        };
    }

    template <typename Origin, typename Parents, typename... Fields>
    struct value_schema_descriptor<HeldNominalBundle<Origin, Parents, Fields...>> {
        static constexpr bool is_concrete() noexcept {
            return value_schema_descriptor<Origin>::is_concrete() &&
                static_schema_detail::held_nominal_parents<Parents>::is_concrete() &&
                (ts_field_descriptor<Fields>::is_concrete() && ...);
        }
        static const ValueTypeMetaData *value_meta() {
            if constexpr (!is_concrete()) { return nullptr; }
            else {
                return TypeRegistry::instance().projected_bundle(value_schema_descriptor<Origin>::value_meta(),
                    {{ts_field_descriptor<Fields>::field_name(), ts_field_descriptor<Fields>::ts_meta()->value_schema}...},
                    static_schema_detail::held_nominal_parents<Parents>::meta());
            }
        }
    };

    template <typename Origin, typename Parents, typename... Fields>
    struct scalar_descriptor<HeldNominalBundle<Origin, Parents, Fields...>>
        : value_schema_descriptor<HeldNominalBundle<Origin, Parents, Fields...>> {};

    template <typename... TFields>
    struct scalar_descriptor<UnNamedBundle<TFields...>> : value_schema_descriptor<UnNamedBundle<TFields...>>
    {
    };

    template <fixed_string Name, typename... TFields>
    struct scalar_descriptor<Bundle<Name, TFields...>> : value_schema_descriptor<Bundle<Name, TFields...>>
    {
    };

    template <fixed_string Namespace, fixed_string LocalName, bool Abstract, typename TParents, typename TArguments,
              typename... TFields>
    struct scalar_descriptor<NominalBundle<Namespace, LocalName, Abstract, TParents, TArguments, TFields...>>
        : value_schema_descriptor<NominalBundle<Namespace, LocalName, Abstract, TParents, TArguments, TFields...>>
    {};

    /** An edge is an owner of its target; it is as concrete as the target's arguments. */
    template <typename TTarget>
    struct scalar_descriptor<Edge<TTarget>>
    {
        [[nodiscard]] static constexpr bool is_concrete() noexcept {
            return static_schema_detail::bundle_argument_descriptors<typename TTarget::value_type::arguments>::is_concrete();
        }

        [[nodiscard]] static const ValueTypeMetaData *value_meta() {
            if constexpr (is_concrete()) {
                return TypeRegistry::instance().owned(value_schema_descriptor<typename TTarget::value_type>::value_meta());
            } else {
                return nullptr;
            }
        }
    };
}  // namespace hgraph

#endif  // HGRAPH_CPP_ROOT_STATIC_SCHEMA_H
