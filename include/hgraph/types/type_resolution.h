#ifndef HGRAPH_TYPES_TYPE_RESOLUTION_H
#define HGRAPH_TYPES_TYPE_RESOLUTION_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/metadata/ts_value_type_meta_data.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_type_meta_data.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/time_series/endpoint_schema.h>  // time_series_schema_equivalent
#include <hgraph/types/type_carrier.h>   // ResolutionKind, TypeCarrier

#include <fmt/format.h>

#include <algorithm>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hgraph
{
    /**
     * Wiring-time resolution of type variables (``TsVar`` / ``ScalarVar``) to concrete
     * registry metadata. A generic node is authored once over deferred schemas; at the
     * wiring site each variable is bound — from a connected input port (``unify``), an
     * inferred scalar value, or an explicit ``ts_type<...>()`` — and the node's concrete
     * input / output / scalar schemas are then computed by substituting the bindings
     * into the (otherwise compile-time) schema descriptors (``resolve``).
     *
     * This is the C++ counterpart of the resolution 2603 performs in its Python wiring
     * layer; keeping it in the wiring core lets the eventual Python bridge reuse it and
     * is the seed for generic ``map_`` / ``reduce`` / ``switch_``.
     */
    struct ResolutionMap
    {
        std::unordered_map<std::string, const TSValueTypeMetaData *> ts_vars;
        std::unordered_map<std::string, const ValueTypeMetaData *>   scalar_vars;
        std::unordered_map<std::string, std::size_t>                 size_vars;
        /** How each scalar variable was supplied: ``Owned[B]`` for a variable
            bound to ``B`` by ``tuple[Owned[B], ...]``. The null entry of a
            variable whose uses were supplied in different ways means plain. */
        std::unordered_map<std::string, const ValueTypeMetaData *>   scalar_storage;

        /**
         * Whether ``name`` already has a concrete wiring-time resolution.
         *
         * Keep the store-specific distinction here, rather than making each
         * resolver front end repeat three subtly different lookups. Dynamic
         * authoring bridges normally use ``Any`` because a resolver target's
         * kind is determined by the value it returns; typed C++ wiring can ask
         * for the exact store at compile time.
         */
        template <ResolutionKind Kind = ResolutionKind::Any>
        [[nodiscard]] bool is_resolved(std::string_view name) const
        {
            if constexpr (Kind == ResolutionKind::TimeSeries)
            {
                return ts_vars.contains(std::string{name});
            }
            else if constexpr (Kind == ResolutionKind::Scalar)
            {
                return scalar_vars.contains(std::string{name});
            }
            else if constexpr (Kind == ResolutionKind::Size)
            {
                return size_vars.contains(std::string{name});
            }
            else
            {
                static_assert(Kind == ResolutionKind::Any);
                return is_resolved<ResolutionKind::TimeSeries>(name) ||
                       is_resolved<ResolutionKind::Scalar>(name) ||
                       is_resolved<ResolutionKind::Size>(name);
            }
        }

        /** Bind time-series variable ``name``; re-binding to a different meta is an error. */
        void bind_ts(std::string_view name, const TSValueTypeMetaData *meta)
        {
            if (meta == nullptr) { throw std::logic_error(fmt::format("type variable '{}' resolved to null", name)); }
            auto [it, inserted] = ts_vars.try_emplace(std::string{name}, meta);
            if (!inserted && it->second != meta)
            {
                throw std::logic_error(fmt::format("type variable '{}' resolved inconsistently", name));
            }
        }

        /** Bind scalar variable ``name``; re-binding to a different meta is an error. */
        void bind_scalar(std::string_view name, const ValueTypeMetaData *meta)
        {
            if (meta == nullptr) { throw std::logic_error(fmt::format("scalar variable '{}' resolved to null", name)); }
            auto [it, inserted] = scalar_vars.try_emplace(std::string{name}, meta);
            // The category a value is stored behind is not part of its type.
            if (!inserted && value_schema_without_storage(it->second) != value_schema_without_storage(meta))
            {
                throw std::logic_error(fmt::format("scalar variable '{}' resolved inconsistently", name));
            }
        }

        /**
         * Bind scalar variable ``name`` to the type of a supplied value and
         * record its storage. ``Owned`` and ``Shared`` say how a value is
         * stored and are not part of its type (hgraph#2285).
         */
        void bind_supplied_scalar(std::string_view name, const ValueTypeMetaData *supplied)
        {
            const auto *type  = value_schema_without_storage(supplied);
            const auto *bound = find_scalar(name);
            if (type == nullptr || bound == nullptr || value_schema_without_storage(bound) != type)
            {
                bind_scalar(name, type);
            }
            record_scalar_storage(name, supplied);
        }

        /** Record how one use of ``name`` was supplied. Uses that differ leave it plain. */
        void record_scalar_storage(std::string_view name, const ValueTypeMetaData *supplied)
        {
            auto [it, inserted] = scalar_storage.try_emplace(std::string{name}, supplied);
            if (!inserted && it->second != supplied) { it->second = nullptr; }
        }

        /**
         * The schema a position of variable ``name`` resolves to: the bound
         * type, in the storage every use was supplied in. A container's layout
         * and a key's layout follow their elements, so an input that resolves
         * to ``tuple[T, ...]`` is then exactly the ``tuple[Owned[B], ...]`` it
         * was given, with ``T`` bound to ``B`` (hgraph#2444).
         */
        [[nodiscard]] const ValueTypeMetaData *find_stored_scalar(std::string_view name) const
        {
            const auto *type = find_scalar(name);
            const auto  it   = scalar_storage.find(std::string{name});
            return type != nullptr && it != scalar_storage.end() && it->second != nullptr &&
                           value_schema_without_storage(it->second) == value_schema_without_storage(type)
                       ? it->second
                       : type;
        }

        [[nodiscard]] const ValueTypeMetaData *stored_scalar(std::string_view name) const
        {
            static_cast<void>(scalar(name));  // throws when unresolved
            return find_stored_scalar(name);
        }

        /**
         * The schema of a parameter ``TS<name>``. No other layout depends on
         * it, so an owner is dropped. A shared handle stays, as supplied.
         */
        [[nodiscard]] const ValueTypeMetaData *find_payload_scalar(std::string_view name) const
        {
            const auto *stored = find_stored_scalar(name);
            return value_schema_is_shared(stored) ? stored : find_scalar(name);
        }

        /** Bind size variable ``name``; re-binding to a different value is an error. */
        void bind_size(std::string_view name, std::size_t size)
        {
            auto [it, inserted] = size_vars.try_emplace(std::string{name}, size);
            if (!inserted && it->second != size)
            {
                throw std::logic_error(fmt::format("size variable '{}' resolved inconsistently", name));
            }
        }

        [[nodiscard]] const TSValueTypeMetaData *ts(std::string_view name) const
        {
            auto it = ts_vars.find(std::string{name});
            if (it == ts_vars.end()) { throw std::logic_error(fmt::format("unresolved type variable '{}'", name)); }
            return it->second;
        }

        [[nodiscard]] const TSValueTypeMetaData *find_ts(std::string_view name) const
        {
            auto it = ts_vars.find(std::string{name});
            return it != ts_vars.end() ? it->second : nullptr;
        }

        [[nodiscard]] const ValueTypeMetaData *scalar(std::string_view name) const
        {
            auto it = scalar_vars.find(std::string{name});
            if (it == scalar_vars.end()) { throw std::logic_error(fmt::format("unresolved scalar variable '{}'", name)); }
            return it->second;
        }

        [[nodiscard]] const ValueTypeMetaData *find_scalar(std::string_view name) const
        {
            auto it = scalar_vars.find(std::string{name});
            return it != scalar_vars.end() ? it->second : nullptr;
        }

        [[nodiscard]] std::size_t size(std::string_view name) const
        {
            auto it = size_vars.find(std::string{name});
            if (it == size_vars.end()) { throw std::logic_error(fmt::format("unresolved size variable '{}'", name)); }
            return it->second;
        }

        [[nodiscard]] std::optional<std::size_t> find_size(std::string_view name) const
        {
            auto it = size_vars.find(std::string{name});
            return it != size_vars.end() ? std::optional<std::size_t>{it->second} : std::nullopt;
        }
    };

    // -----------------------------------------------------------------
    // scalar_resolver<T> — resolve a scalar schema type to its value meta,
    // substituting a ``ScalarVar`` leaf from the map.
    // -----------------------------------------------------------------
    template <auto TSize>
    struct size_resolver
    {
        [[nodiscard]] static std::size_t resolve(const ResolutionMap &m);
    };

    template <auto TSize>
    struct size_unifier
    {
        static void unify(std::size_t concrete, ResolutionMap &m);
    };

    template <typename T>
    struct scalar_resolver
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &) { return scalar_descriptor<T>::value_meta(); }
    };

    template <fixed_string Name, typename... C>
    struct scalar_resolver<ScalarVar<Name, C...>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m) { return m.stored_scalar(Name.sv()); }
    };

    template <fixed_string Namespace, fixed_string LocalName, bool Abstract, typename... TParents,
              typename... TArguments, typename... TFields>
    struct scalar_resolver<NominalBundle<Namespace, LocalName, Abstract, BundleParents<TParents...>,
                                         BundleArguments<TArguments...>, TFields...>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            using bundle = NominalBundle<Namespace, LocalName, Abstract, BundleParents<TParents...>,
                                         BundleArguments<TArguments...>, TFields...>;
            if constexpr (scalar_descriptor<bundle>::is_concrete())
            {
                return scalar_descriptor<bundle>::value_meta();
            }
            else
            {
            std::vector<const ValueTypeMetaData *> arguments{scalar_resolver<TArguments>::resolve(m)...};
            std::string name{LocalName.sv()};
            if (!arguments.empty())
            {
                name += '[';
                bool first = true;
                for (const auto *argument : arguments)
                {
                    if (!argument) { return nullptr; }
                    if (!first) { name += ", "; }
                    first = false;
                    name += argument->name();
                }
                name += ']';
            }
            std::vector<std::pair<std::string, const ValueTypeMetaData *>> fields;
            (fields.emplace_back(value_field_descriptor<TFields>::field_name(),
                                 scalar_resolver<typename value_field_descriptor<TFields>::schema>::resolve(m)), ...);
            for (const auto &[field_name, type] : fields) { if (!type) { return nullptr; } }
            return TypeRegistry::instance().bundle(Namespace.sv(), name, fields,
                {scalar_resolver<TParents>::resolve(m)...}, Abstract, "__type__", arguments);
            }
        }
    };

    template <typename... TElements>
    struct scalar_resolver<UnknownTuple<TElements...>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &) noexcept { return nullptr; }
    };

    template <typename TElement>
    struct scalar_resolver<HomogeneousTuple<TElement>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().list(scalar_resolver<TElement>::resolve(m), 0, true);
        }
    };

    template <typename TElement, auto... TDimensions>
    struct scalar_resolver<ArrayOf<TElement, TDimensions...>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            if constexpr (sizeof...(TDimensions) == 0)
            {
                return TypeRegistry::instance().array(
                    scalar_resolver<TElement>::resolve(m), 0);
            }
            else
            {
                const std::vector<std::size_t> dimensions{
                    size_resolver<TDimensions>::resolve(m)...};
                return TypeRegistry::instance().array(
                    scalar_resolver<TElement>::resolve(m), dimensions);
            }
        }
    };

    template <typename... TElements>
    struct scalar_resolver<FixedTuple<TElements...>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            std::vector<const ValueTypeMetaData *> elements;
            elements.reserve(sizeof...(TElements));
            (elements.push_back(scalar_resolver<TElements>::resolve(m)), ...);
            return TypeRegistry::instance().tuple(elements);
        }
    };

    template <typename TElement>
    struct scalar_resolver<Set<TElement>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().set(scalar_resolver<TElement>::resolve(m));
        }
    };

    template <typename TKey, typename TValue>
    struct scalar_resolver<Map<TKey, TValue>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().map(scalar_resolver<TKey>::resolve(m),
                                                scalar_resolver<TValue>::resolve(m));
        }
    };

    template <typename TElement>
    struct scalar_resolver<SeriesOf<TElement>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().series(scalar_resolver<TElement>::resolve(m));
        }
    };

    template <typename TSchema, typename TMetadata>
    struct scalar_resolver<FrameOf<TSchema, TMetadata>>
    {
        [[nodiscard]] static const ValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            const auto *row = scalar_resolver<TSchema>::resolve(m);
            if constexpr (std::is_void_v<TMetadata>) { return TypeRegistry::instance().frame(row); }
            else { return TypeRegistry::instance().frame(row, scalar_resolver<TMetadata>::resolve(m)); }
        }
    };

    template <auto TSize>
    std::size_t size_resolver<TSize>::resolve(const ResolutionMap &m)
    {
        using size = static_schema_detail::size_parameter_descriptor<TSize>;
        if constexpr (size::is_concrete()) { return size::concrete_size(); }
        else { return m.size(size::name()); }
    }

    // -----------------------------------------------------------------
    // ts_resolver<S> — resolve a time-series schema type to its TS meta,
    // substituting any ``TsVar`` / ``ScalarVar`` leaves. The primary template
    // is the concrete fall-back (used for SIGNAL / TSB / anything without a
    // var); the composite kinds are specialised so they recurse.
    // -----------------------------------------------------------------
    template <typename S>
    struct ts_resolver
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &) { return schema_descriptor<S>::ts_meta(); }
    };

    template <fixed_string Name, typename... C>
    struct ts_resolver<TsVar<Name, C...>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m) { return m.ts(Name.sv()); }
    };

    template <typename V>
    struct ts_resolver<TS<V>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().ts(scalar_resolver<V>::resolve(m));
        }
    };

    template <fixed_string Name, typename... C>
    struct ts_resolver<TS<ScalarVar<Name, C...>>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            static_cast<void>(m.scalar(Name.sv()));  // throws when unresolved
            return TypeRegistry::instance().ts(m.find_payload_scalar(Name.sv()));
        }
    };

    /** A time-series inside another. A payload variable there keeps the
        storage it was supplied in, as the structure around it may depend on
        it: a nominal ``TSB`` names its fields' exact types. */
    template <typename S>
    struct ts_child_resolver : ts_resolver<S>
    {
    };

    template <fixed_string Name, typename... C>
    struct ts_child_resolver<TS<ScalarVar<Name, C...>>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().ts(m.stored_scalar(Name.sv()));
        }
    };

    template <typename V>
    struct ts_resolver<TSS<V>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().tss(scalar_resolver<V>::resolve(m));
        }
    };

    template <typename C, auto N>
    struct ts_resolver<TSL<C, N>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().tsl(ts_child_resolver<C>::resolve(m), size_resolver<N>::resolve(m));
        }
    };

    template <typename C>
    struct ts_resolver<Args<C>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            const auto count = size_resolver<SIZE<"args_len">>::resolve(m);
            // An empty argument pack uses an unwired growing list. Keep its actual
            // cardinality in the resolution map for other size-dependent arguments.
            return TypeRegistry::instance().tsl(ts_child_resolver<C>::resolve(m), count == 0 ? unbounded_tsl_size : count);
        }
    };

    template <typename V, std::size_t Period, std::size_t MinPeriod>
    struct ts_resolver<TSW<V, Period, MinPeriod>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().tsw(scalar_resolver<V>::resolve(m), Period, MinPeriod);
        }
    };

    template <typename V, std::int64_t PeriodMicros, std::int64_t MinPeriodMicros>
    struct ts_resolver<TSWDuration<V, PeriodMicros, MinPeriodMicros>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m) {
            return TypeRegistry::instance().tsw_duration(scalar_resolver<V>::resolve(m), TimeDelta{PeriodMicros},
                                                         TimeDelta{MinPeriodMicros});
        }
    };

    template <typename V> struct ts_resolver<TSWAny<V>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &) noexcept { return nullptr; }
    };

    template <typename K, typename V>
    struct ts_resolver<TSD<K, V>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().tsd(scalar_resolver<K>::resolve(m), ts_child_resolver<V>::resolve(m));
        }
    };

    template <typename... Fields>
    struct ts_resolver<UnNamedTSB<Fields...>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
            fields.reserve(sizeof...(Fields));
            (fields.emplace_back(ts_field_descriptor<Fields>::field_name(),
                                 ts_child_resolver<typename ts_field_descriptor<Fields>::schema>::resolve(m)),
             ...);
            return TypeRegistry::instance().un_named_tsb(fields);
        }
    };

    template <fixed_string VarName, typename... C>
    struct ts_resolver<UnNamedTSB<TsVar<VarName, C...>>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return m.ts(VarName.sv());
        }
    };

    template <fixed_string Name, typename... Fields>
    struct ts_resolver<TSB<Name, Fields...>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
            fields.reserve(sizeof...(Fields));
            (fields.emplace_back(ts_field_descriptor<Fields>::field_name(),
                                 ts_child_resolver<typename ts_field_descriptor<Fields>::schema>::resolve(m)),
             ...);
            return TypeRegistry::instance().tsb(Name.sv(), fields);
        }
    };

    template <typename Parents> struct held_nominal_parent_resolver;
    template <typename... Parents> struct held_nominal_parent_resolver<BundleParents<Parents...>> {
        static std::vector<const ValueTypeMetaData *> resolve(const ResolutionMap &m) {
            return {ts_resolver<Parents>::resolve(m)->value_schema...};
        }
    };

    template <typename ValueBundle, typename... Fields> struct ts_resolver<NominalTSB<ValueBundle, Fields...>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m) {
            std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
            fields.reserve(sizeof...(Fields));
            (fields.emplace_back(ts_field_descriptor<Fields>::field_name(),
                                 ts_child_resolver<typename ts_field_descriptor<Fields>::schema>::resolve(m)),
             ...);
            if constexpr (requires { typename ValueBundle::ordinary_origin; }) {
                const auto *origin = scalar_resolver<typename ValueBundle::ordinary_origin>::resolve(m);
                std::vector<std::pair<std::string, const ValueTypeMetaData *>> held_fields;
                for (const auto &[name, type] : fields) { held_fields.emplace_back(name, type->value_schema); }
                const auto *value = TypeRegistry::instance().projected_bundle(origin, held_fields,
                    held_nominal_parent_resolver<typename ValueBundle::parents>::resolve(m));
                return TypeRegistry::instance().tsb(value, fields);
            } else { return TypeRegistry::instance().tsb(scalar_resolver<ValueBundle>::resolve(m), fields); }
        }
    };

    template <fixed_string Name, fixed_string VarName, typename... C>
    struct ts_resolver<TSB<Name, TsVar<VarName, C...>>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return m.ts(VarName.sv());
        }
    };

    template <typename... Fields>
    struct ts_resolver<Kwargs<Fields...>> : ts_resolver<UnNamedTSB<Fields...>>
    {
    };

    template <>
    struct ts_resolver<Kwargs<>> : ts_resolver<UnNamedTSB<TsVar<"kwargs">>>
    {
    };

    template <typename S>
    struct ts_resolver<REF<S>>
    {
        [[nodiscard]] static const TSValueTypeMetaData *resolve(const ResolutionMap &m)
        {
            return TypeRegistry::instance().ref(ts_child_resolver<S>::resolve(m));
        }
    };

    // -----------------------------------------------------------------
    // scalar_unifier<T> / ts_unifier<S> — bind variables by matching a
    // pattern schema type against a concrete runtime meta (e.g. a connected
    // input port's schema). A concrete leaf is a no-op (structural match is
    // already enforced at compile time on the concrete wiring path). Each
    // unifier takes the schema as supplied and looks through its ``Owned`` or
    // ``Shared`` itself, so a variable at any depth can record it.
    //
    // ``Input`` is the rule for a supplied time-series input, where a payload
    // may derive from the declared one: the static form of the runtime
    // matcher's ``input_ts_pattern_match``. ``InputElement`` is the same rule
    // for an element of that payload's container. ``Strict`` is everything
    // else -- a requested output, a type argument, a key, a set or window
    // element -- and is ``ts_pattern_match``. The two must agree
    // (writing_nodes.rst, "The matcher and unifier contract").
    // -----------------------------------------------------------------
    enum class MatchMode : std::uint8_t
    {
        Strict,
        Input,
        InputElement,
    };

    /** The mode for the elements of a container matched in ``mode``. */
    [[nodiscard]] constexpr MatchMode element_mode(MatchMode mode) noexcept
    {
        return mode == MatchMode::Strict ? MatchMode::Strict : MatchMode::InputElement;
    }

    /**
     * Bind scalar variable ``name`` from an input's payload, for the runtime
     * matcher and the static unifier alike. A variable already bound accepts a
     * payload that derives from its binding; an unbound one binds the nearest
     * of its ``constraints`` by inheritance, which must itself satisfy
     * ``bound`` when there is one. False when none fits.
     *
     * ``supplied`` is the schema as supplied, and its storage category is not
     * compared. An ``element`` of a container that is stored must be the type
     * itself, since no conversion reaches inside a container; one held by a
     * ``Shared`` handle also needs every other use to be supplied the same way.
     * The caller records the storage (``ResolutionMap::record_scalar_storage``).
     */
    [[nodiscard]] HGRAPH_EXPORT bool bind_input_scalar_variable(std::string_view name,
                                                                std::span<const ValueTypeMetaData *const> constraints,
                                                                const ValueTypeMetaData *bound,
                                                                const ValueTypeMetaData *supplied,
                                                                bool element,
                                                                ResolutionMap &map);

    template <typename T>
    struct scalar_unifier
    {
        static void unify(const ValueTypeMetaData *, ResolutionMap &, MatchMode = MatchMode::Strict) noexcept {}
    };

    template <fixed_string Namespace, fixed_string LocalName, bool Abstract, typename TParents,
              typename... TArguments, typename... TFields>
    struct scalar_unifier<NominalBundle<Namespace, LocalName, Abstract, TParents,
                                        BundleArguments<TArguments...>, TFields...>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            using bundle = NominalBundle<Namespace, LocalName, Abstract, TParents, BundleArguments<TArguments...>, TFields...>;
            if constexpr (scalar_descriptor<bundle>::is_concrete())
            {
                // Nothing to bind, and a derived payload is accepted: the
                // input's own schema check decides (input_binds_output_schema).
                if (mode != MatchMode::Strict) { return; }
            }
            concrete = value_schema_without_storage(concrete);
            const std::string origin = qualified_bundle_name(Namespace.sv(), LocalName.sv());
            const auto name = concrete ? concrete->name() : std::string_view{};
            if (!concrete || concrete->try_value_kind() != ValueTypeKind::Bundle ||
                (concrete->bundle_hierarchy != nullptr && concrete->bundle_hierarchy->ordinary_origin != nullptr) ||
                (sizeof...(TArguments) == 0 ? name != origin
                 : !name.starts_with(origin) || name.size() <= origin.size() || name[origin.size()] != '[') ||
                concrete->bundle_generic_arguments().size() != sizeof...(TArguments))
            {
                throw std::logic_error("nominal scalar does not match its generic origin");
            }
            [[maybe_unused]] std::size_t index = 0;
            (scalar_unifier<TArguments>::unify(concrete->bundle_generic_arguments()[index++], m), ...);
        }
    };

    template <fixed_string Name, typename... C>
    struct scalar_unifier<ScalarVar<Name, C...>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            if (mode != MatchMode::Strict && (sizeof...(C) > 0 || m.find_scalar(Name.sv()) != nullptr))
            {
                const std::vector<const ValueTypeMetaData *> constraints{scalar_descriptor<C>::value_meta()...};
                const bool repeated = m.find_scalar(Name.sv()) != nullptr;
                if (!bind_input_scalar_variable(Name.sv(), constraints, nullptr, concrete,
                                                mode == MatchMode::InputElement, m))
                {
                    throw std::logic_error(fmt::format("scalar variable '{}' resolved {}", Name.sv(),
                                                       repeated ? "inconsistently" : "outside its constraints"));
                }
                m.record_scalar_storage(Name.sv(), concrete);
                return;
            }
            if constexpr (sizeof...(C) > 0)
            {
                const auto *type = value_schema_without_storage(concrete);
                if (!((type == value_schema_without_storage(scalar_descriptor<C>::value_meta())) || ...))
                {
                    throw std::logic_error(
                        fmt::format("scalar variable '{}' resolved outside its constraints", Name.sv()));
                }
            }
            m.bind_supplied_scalar(Name.sv(), concrete);
        }
    };

    template <typename TElement>
    struct scalar_unifier<SeriesOf<TElement>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            auto &registry = TypeRegistry::instance();
            if (!registry.is_series(concrete) || concrete->element_type == nullptr)
            {
                throw std::logic_error("expected a typed Series scalar");
            }
            scalar_unifier<TElement>::unify(concrete->element_type, m);
        }
    };

    template <typename TSchema, typename TMetadata>
    struct scalar_unifier<FrameOf<TSchema, TMetadata>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            auto &registry = TypeRegistry::instance();
            if (!registry.is_frame(concrete) || concrete->element_type == nullptr)
            {
                throw std::logic_error("expected a typed Frame scalar");
            }
            scalar_unifier<TSchema>::unify(concrete->element_type, m, element_mode(mode));
            if constexpr (std::is_void_v<TMetadata>)
            {
                if (concrete->key_type != nullptr)
                {
                    throw std::logic_error("expected a metadata-free Frame scalar");
                }
            }
            else
            {
                if (concrete->key_type == nullptr)
                {
                    throw std::logic_error("expected a metadata-bearing Frame scalar");
                }
                scalar_unifier<TMetadata>::unify(concrete->key_type, m);
            }
        }
    };

    template <typename TElement, auto... TDimensions>
    struct scalar_unifier<ArrayOf<TElement, TDimensions...>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            if (!TypeRegistry::is_array(concrete))
            {
                throw std::logic_error("expected a shaped Array scalar");
            }
            const auto dimensions = TypeRegistry::array_dimensions(concrete);
            if constexpr (sizeof...(TDimensions) != 0)
            {
                if (dimensions.size() != sizeof...(TDimensions))
                {
                    throw std::logic_error("Array rank does not match its static schema");
                }
                std::size_t index = 0;
                (size_unifier<TDimensions>::unify(dimensions[index++], m), ...);
            }
            scalar_unifier<TElement>::unify(TypeRegistry::array_element(concrete), m);
        }
    };

    namespace type_resolution_detail
    {
        [[nodiscard]] inline const ValueTypeMetaData *homogeneous_tuple_element(
            const ValueTypeMetaData *concrete) noexcept
        {
            if (concrete == nullptr || concrete->try_value_kind() != ValueTypeKind::Tuple || concrete->field_count == 0)
            {
                return nullptr;
            }
            const ValueTypeMetaData *first = concrete->fields[0].type;
            for (std::size_t index = 1; index < concrete->field_count; ++index)
            {
                if (concrete->fields[index].type != first) { return nullptr; }
            }
            return first;
        }

        template <typename... TElements, std::size_t... I>
        void unify_fixed_tuple_fields(const ValueTypeMetaData *concrete,
                                      ResolutionMap &m,
                                      std::index_sequence<I...>)
        {
            (scalar_unifier<TElements>::unify(concrete->fields[I].type, m), ...);
        }
    }  // namespace type_resolution_detail

    template <>
    struct scalar_unifier<UnknownTuple<>>
    {
        static void unify(const ValueTypeMetaData *, ResolutionMap &, MatchMode = MatchMode::Strict) noexcept {}
    };

    template <typename TElement>
    struct scalar_unifier<UnknownTuple<TElement>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            const ValueTypeMetaData *element = nullptr;
            if (concrete != nullptr && concrete->value_kind() == ValueTypeKind::List) { element = concrete->element_type; }
            else { element = type_resolution_detail::homogeneous_tuple_element(concrete); }
            scalar_unifier<TElement>::unify(element, m);
        }
    };

    template <typename TElement>
    struct scalar_unifier<HomogeneousTuple<TElement>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            const ValueTypeMetaData *element = nullptr;
            if (concrete != nullptr && concrete->value_kind() == ValueTypeKind::List) { element = concrete->element_type; }
            else { element = type_resolution_detail::homogeneous_tuple_element(concrete); }
            scalar_unifier<TElement>::unify(element, m, element_mode(mode));
        }
    };

    template <typename... TElements>
    struct scalar_unifier<FixedTuple<TElements...>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            if (concrete == nullptr || concrete->value_kind() != ValueTypeKind::Tuple ||
                concrete->field_count != sizeof...(TElements))
            {
                return;
            }
            type_resolution_detail::unify_fixed_tuple_fields<TElements...>(
                concrete, m, std::make_index_sequence<sizeof...(TElements)>{});
        }
    };

    template <typename TElement>
    struct scalar_unifier<Set<TElement>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            if (concrete == nullptr || concrete->value_kind() != ValueTypeKind::Set) { return; }
            scalar_unifier<TElement>::unify(concrete->element_type, m);
        }
    };

    template <typename TKey, typename TValue>
    struct scalar_unifier<Map<TKey, TValue>>
    {
        static void unify(const ValueTypeMetaData *concrete, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            concrete = value_schema_without_storage(concrete);
            if (concrete == nullptr || concrete->value_kind() != ValueTypeKind::Map) { return; }
            scalar_unifier<TKey>::unify(concrete->key_type, m);
            scalar_unifier<TValue>::unify(concrete->element_type, m);
        }
    };

    template <auto TSize>
    void size_unifier<TSize>::unify(std::size_t concrete, ResolutionMap &m)
    {
        using size = static_schema_detail::size_parameter_descriptor<TSize>;
        if constexpr (!size::is_concrete())
        {
            const std::vector<std::size_t> constraints = size::constraints();
            if (!constraints.empty() &&
                std::find(constraints.begin(), constraints.end(), concrete) == constraints.end())
            {
                throw std::logic_error(fmt::format("size variable '{}' resolved outside its constraints",
                                                   size::name()));
            }
            m.bind_size(size::name(), concrete);
        }
    }

    /**
     * REF transparency (Python parity: ``REF[X]`` is type-compatible with
     * ``X``; consumers bind through the reference at runtime): a non-``REF``
     * unifier sees the *dereferenced* schema — so a bare variable binds the
     * referenced type, never the reference shape. The result port's schema is
     * NOT rewritten anywhere; only matching/unification looks through it. The
     * runtime matcher applies the same rule (``ts_pattern_match``).
     */
    [[nodiscard]] inline const TSValueTypeMetaData *unify_dereference(const TSValueTypeMetaData *c) noexcept
    {
        while (c != nullptr && c->kind == TSTypeKind::REF) { c = c->referenced_ts(); }
        return c;
    }

    template <typename S>
    struct ts_unifier
    {
        static void unify(const TSValueTypeMetaData *, ResolutionMap &, MatchMode = MatchMode::Strict) noexcept {}
    };

    template <fixed_string Name, typename... C>
    struct ts_unifier<TsVar<Name, C...>>
    {
        static void unify(const TSValueTypeMetaData *concrete, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            // Resolving a generic dereferences everything, at every depth
            // (owner ruling 2026-09-24, #847); a REF binds only where the
            // pattern names one. A variable bound up front (an explicit
            // output schema) states the schema, references included, so the
            // port as supplied is kept when it IS that schema -- only the
            // dereference is skipped; the constraints below still apply, as
            // in the runtime matcher.
            const TSValueTypeMetaData *bound = m.find_ts(Name.sv());
            if (bound != nullptr && concrete != nullptr && time_series_schema_equivalent(bound, concrete))
            {
                concrete = bound;  // as supplied: the binding stays (WIR-11, WIR-15)
            }
            else
            {
                concrete = TypeRegistry::instance().dereference(concrete);
                // An earlier binding of the same type, compared as types are
                // (WIR-15), keeps that binding.
                if (bound != nullptr && concrete != nullptr && time_series_schema_equivalent(bound, concrete)) { concrete = bound; }
            }
            if constexpr (sizeof...(C) > 0)
            {
                // Compared as types are (WIR-15), not by identity.
                if (!((time_series_value_equivalent(concrete, schema_descriptor<C>::ts_meta())) || ...))
                {
                    throw std::logic_error(
                        fmt::format("type variable '{}' resolved outside its constraints", Name.sv()));
                }
            }
            if (bound != nullptr)
            {
                if (!time_series_value_equivalent(bound, concrete))
                {
                    throw std::logic_error(fmt::format("type variable '{}' resolved inconsistently", Name.sv()));
                }
                return;
            }
            m.bind_ts(Name.sv(), concrete);
        }
    };

    template <typename V>
    struct ts_unifier<TS<V>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            c = unify_dereference(c);
            scalar_unifier<V>::unify(c != nullptr ? c->value_schema : nullptr, m, mode);
        }
    };

    template <typename V>
    struct ts_unifier<TSS<V>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            c = unify_dereference(c);
            const ValueTypeMetaData *elem = (c != nullptr && c->value_schema != nullptr) ? c->value_schema->element_type : nullptr;
            scalar_unifier<V>::unify(elem, m);
        }
    };

    template <typename C, auto N>
    struct ts_unifier<TSL<C, N>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            c = unify_dereference(c);
            size_unifier<N>::unify(c != nullptr ? c->fixed_size() : 0, m);
            ts_unifier<C>::unify(c != nullptr ? c->element_ts() : nullptr, m, mode);
        }
    };

    template <typename C>
    struct ts_unifier<Args<C>> : ts_unifier<TSL<C, SIZE<"args_len">>>
    {
    };

    template <typename K, typename V>
    struct ts_unifier<TSD<K, V>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            c = unify_dereference(c);
            scalar_unifier<K>::unify(c != nullptr ? c->key_type() : nullptr, m);
            ts_unifier<V>::unify(c != nullptr ? c->element_ts() : nullptr, m, mode);
        }
    };

    template <typename S>
    struct ts_unifier<REF<S>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            if (c != nullptr && c->kind == TSTypeKind::REF) { c = c->referenced_ts(); }
            ts_unifier<S>::unify(c, m, mode);
        }
    };

    template <typename V, std::size_t Period, std::size_t MinPeriod>
    struct ts_unifier<TSW<V, Period, MinPeriod>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            c = unify_dereference(c);
            scalar_unifier<V>::unify(c != nullptr && c->kind == TSTypeKind::TSW ? c->value_type : nullptr, m);
        }
    };

    template <typename V, std::int64_t PeriodMicros, std::int64_t MinPeriodMicros>
    struct ts_unifier<TSWDuration<V, PeriodMicros, MinPeriodMicros>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode = MatchMode::Strict) {
            c = unify_dereference(c);
            scalar_unifier<V>::unify(c != nullptr && c->kind == TSTypeKind::TSW ? c->value_type : nullptr, m);
        }
    };

    template <typename V> struct ts_unifier<TSWAny<V>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            c = unify_dereference(c);
            scalar_unifier<V>::unify(c != nullptr && c->kind == TSTypeKind::TSW ? c->value_type : nullptr, m);
        }
    };

    namespace type_resolution_detail
    {
        /** A TSB schema variable's constraints still apply to the pack it binds
            (WIR-11): compared through references for an input, and exactly for
            a requested output that states a REF, as the bare variable's are. */
        template <fixed_string VarName, typename... C>
        void require_allowed_tsb_field_pack(const TSValueTypeMetaData *pack, bool exact)
        {
            if constexpr (sizeof...(C) > 0)
            {
                const auto allows = [&](const TSValueTypeMetaData *constraint) {
                    return exact ? time_series_schema_equivalent(pack, constraint)
                                 : time_series_value_equivalent(pack, constraint);
                };
                if (!(allows(schema_descriptor<C>::ts_meta()) || ...))
                {
                    throw std::logic_error(
                        fmt::format("type variable '{}' resolved outside its constraints", VarName.sv()));
                }
            }
        }

        /** Bind a TSB schema variable to ``pack``, or check an earlier
            binding against the supplied pack. An earlier binding (bound up
            front, or by another parameter) matches the pack as supplied or
            ``also`` -- compared structurally, as the runtime matcher's TSB
            schema variable does (``tsb_schema_var_match``). */
        template <fixed_string VarName, typename... C>
        void bind_tsb_field_pack(const TSValueTypeMetaData *pack, const TSValueTypeMetaData *also,
                                 bool exact_constraints, ResolutionMap &m)
        {
            if (pack == nullptr || pack->kind != TSTypeKind::TSB)
            {
                throw std::logic_error(fmt::format("type variable '{}' requires a TSB", VarName.sv()));
            }
            require_allowed_tsb_field_pack<VarName, C...>(pack, exact_constraints);
            if (const TSValueTypeMetaData *bound = m.find_ts(VarName.sv()))
            {
                if (time_series_schema_equivalent(bound, pack) ||
                    (also != nullptr && time_series_schema_equivalent(bound, also)))
                {
                    return;
                }
                throw std::logic_error(fmt::format("type variable '{}' resolved inconsistently", VarName.sv()));
            }
            m.bind_ts(VarName.sv(), pack);
        }

        /** An input pack: the variable binds the dereferenced pack, and an
            earlier binding also matches the pack as supplied (see
            ts_unifier<TsVar>). */
        template <fixed_string VarName, typename... C>
        void unify_tsb_field_pack(const TSValueTypeMetaData *c, ResolutionMap &m)
        {
            bind_tsb_field_pack<VarName, C...>(TypeRegistry::instance().dereference(c), unify_dereference(c), false, m);
        }

        /** A requested output pack is the caller stating it, so its schema
            variable binds the requested TSB verbatim, REF fields included --
            the runtime matcher's ``output_ts_pattern_match``. A REF around the
            whole bundle is followed: a bundle pattern cannot produce a
            reference. */
        template <fixed_string VarName, typename... C>
        void unify_requested_tsb_field_pack(const TSValueTypeMetaData *c, ResolutionMap &m)
        {
            c = unify_dereference(c);
            bind_tsb_field_pack<VarName, C...>(c, nullptr, c != nullptr && TypeRegistry::contains_ref(c), m);
        }

        template <typename Field>
        void unify_tsb_field(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode)
        {
            c = unify_dereference(c);
            if (c == nullptr || c->kind != TSTypeKind::TSB) { return; }
            const std::string expected_name = ts_field_descriptor<Field>::field_name();
            for (std::size_t i = 0; i < c->field_count(); ++i)
            {
                const TSFieldMetaData &field = c->fields()[i];
                if (field.name != nullptr && expected_name == field.name)
                {
                    ts_unifier<typename ts_field_descriptor<Field>::schema>::unify(field.type, m, mode);
                    return;
                }
            }
        }
    }  // namespace type_resolution_detail

    template <typename... Fields>
    struct ts_unifier<UnNamedTSB<Fields...>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            (type_resolution_detail::unify_tsb_field<Fields>(c, m, mode), ...);
        }
    };

    template <fixed_string VarName, typename... C>
    struct ts_unifier<UnNamedTSB<TsVar<VarName, C...>>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            type_resolution_detail::unify_tsb_field_pack<VarName, C...>(c, m);
        }
    };

    template <fixed_string Name, typename... Fields> struct ts_unifier<TSB<Name, Fields...>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode = MatchMode::Strict) {
            (type_resolution_detail::unify_tsb_field<Fields>(c, m, mode), ...);
        }
    };

    template <typename ValueBundle, typename... Fields> struct ts_unifier<NominalTSB<ValueBundle, Fields...>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode mode = MatchMode::Strict)
        {
            if constexpr (requires { typename ValueBundle::ordinary_origin; }) {
                const auto *source = TypeRegistry::instance().dereference(c);
                const auto *origin = source != nullptr ? source->value_schema : nullptr;
                if (origin != nullptr && origin->bundle_hierarchy != nullptr && origin->bundle_hierarchy->ordinary_origin != nullptr) {
                    origin = origin->bundle_hierarchy->ordinary_origin;
                }
                scalar_unifier<typename ValueBundle::ordinary_origin>::unify(origin, m);
            }
            (type_resolution_detail::unify_tsb_field<Fields>(c, m, mode), ...);
        }
    };

    template <fixed_string Name, fixed_string VarName, typename... C>
    struct ts_unifier<TSB<Name, TsVar<VarName, C...>>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m, MatchMode = MatchMode::Strict)
        {
            type_resolution_detail::unify_tsb_field_pack<VarName, C...>(c, m);
        }
    };

    template <typename... Fields>
    struct ts_unifier<Kwargs<Fields...>> : ts_unifier<UnNamedTSB<Fields...>>
    {
    };

    template <>
    struct ts_unifier<Kwargs<>> : ts_unifier<UnNamedTSB<TsVar<"kwargs">>>
    {
    };

    /**
     * Unify a REQUESTED output schema (``wire<X, OutSchema>``). The caller
     * states the schema, so it binds as requested -- a bare output variable
     * verbatim when the schema holds a ``REF`` at any depth, and a TSB schema
     * variable verbatim always -- and the produced port carries it, as the
     * runtime matcher's ``output_ts_pattern_match`` does (#847). A structural
     * output pattern unifies as an input does.
     */
    template <typename S>
    struct ts_output_unifier : ts_unifier<S>
    {
    };

    template <fixed_string Name, typename... C>
    struct ts_output_unifier<TsVar<Name, C...>>
    {
        static void unify(const TSValueTypeMetaData *concrete, ResolutionMap &m)
        {
            if (concrete == nullptr || !TypeRegistry::contains_ref(concrete))
            {
                ts_unifier<TsVar<Name, C...>>::unify(concrete, m);
                return;
            }
            if constexpr (sizeof...(C) > 0)
            {
                // Compared as types are (WIR-15), not by identity.
                if (!(time_series_schema_equivalent(concrete, schema_descriptor<C>::ts_meta()) || ...))
                {
                    throw std::logic_error(
                        fmt::format("type variable '{}' resolved outside its constraints", Name.sv()));
                }
            }
            // An earlier binding must BE the requested schema, references
            // included -- compared structurally, as output_ts_pattern_match.
            if (const TSValueTypeMetaData *bound = m.find_ts(Name.sv()))
            {
                if (!time_series_schema_equivalent(bound, concrete))
                {
                    throw std::logic_error(fmt::format("type variable '{}' resolved inconsistently", Name.sv()));
                }
                return;
            }
            m.bind_ts(Name.sv(), concrete);
        }
    };

    template <fixed_string VarName, typename... C>
    struct ts_output_unifier<UnNamedTSB<TsVar<VarName, C...>>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m)
        {
            type_resolution_detail::unify_requested_tsb_field_pack<VarName, C...>(c, m);
        }
    };

    template <fixed_string Name, fixed_string VarName, typename... C>
    struct ts_output_unifier<TSB<Name, TsVar<VarName, C...>>>
    {
        static void unify(const TSValueTypeMetaData *c, ResolutionMap &m)
        {
            type_resolution_detail::unify_requested_tsb_field_pack<VarName, C...>(c, m);
        }
    };

    template <>
    struct ts_output_unifier<Kwargs<>> : ts_output_unifier<UnNamedTSB<TsVar<"kwargs">>>
    {
    };

    // -----------------------------------------------------------------
    // Explicit type-argument helpers (source-side resolution): supply a
    // concrete schema for a variable that cannot be inferred from inputs
    // (e.g. a replay source's output). ``wire<stdlib::replay_impl, TS<Int>>(w, key)``.
    // -----------------------------------------------------------------
    template <typename S>
    [[nodiscard]] inline const TSValueTypeMetaData *ts_type()
    {
        return schema_descriptor<S>::ts_meta();
    }

    template <typename T>
    [[nodiscard]] inline const ValueTypeMetaData *scalar_type()
    {
        return scalar_descriptor<T>::value_meta();
    }
}  // namespace hgraph

#endif  // HGRAPH_TYPES_TYPE_RESOLUTION_H
