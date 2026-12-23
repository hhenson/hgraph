#ifndef HGRAPH_TYPES_OPERATOR_DISPATCH_H
#define HGRAPH_TYPES_OPERATOR_DISPATCH_H

#include <hgraph/hgraph_export.h>
#include <hgraph/runtime/node.h>                       // NodeBuilder
#include <hgraph/types/call_args.h>                    // NamedArg, arg<"name">(...)
#include <hgraph/types/graph_wiring.h>                 // Wiring, Port, WiringPortRef, wire<>, operator_tag, graph_wiring_detail
#include <hgraph/types/metadata/type_realization.h>    // graph-scoped closed-union value bindings
#include <hgraph/types/metadata/value_plan_factory.h>  // ValuePlanFactory
#include <hgraph/types/static_node.h>                  // StaticNodeSignature, selector traits
#include <hgraph/types/type_pattern.h>                 // TypePattern, ScalarPattern, to_pattern, match/rank/resolve
#include <hgraph/types/type_resolution.h>              // ResolutionMap
#include <hgraph/types/value/value.h>                  // Value
#include <hgraph/types/value/value_builder.h>          // BundleBuilder
#include <hgraph/types/wired_fn.h>                     // WiredFn, LiftedKernel

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <typeindex>
#include <typeinfo>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hgraph
{
    /**
     * Operator overload dispatch. An **operator** is a named operation with a general
     * signature that collects many concrete **implementations** and resolves the
     * most specific one at the ``wire<>`` call. See
     * ``docs/source/developer_guide/operators.rst``.
     *
     * The whole subsystem is runtime + type-erased: a candidate (``OperatorImpl``)
     * matches/ranks via the shared ``TypePattern`` interpreter and wires through an
     * erased closure. Static-node overloads use the ordinary
     * ``NodeBuilder::implementation<Impl>(map)`` path; graph overloads compose
     * directly. A future Python implementation fills the same struct from runtime data.
     */

    /**
     * Operator marker: a name plus the minimum shape of its candidates (runtime
     * spec WIR-21 to WIR-24). ``Params`` are the abstract ``In`` / ``Out`` /
     * ``Scalar`` selectors; an optional ``defaults()`` names the declared
     * parameters a candidate may omit. ``register_overload`` rejects a
     * candidate that lacks a required declared parameter or widens a declared
     * type. The marker is **not** executable (it has no ``eval``);
     * ``wire<add_>(w, …)`` routes to the registry.
     */
    template <fixed_string Name, typename... Params>
    struct Operator : operator_tag
    {
        static constexpr auto name = Name.sv();
        using param_types = std::tuple<Params...>;
        using output_schema_type = typename static_node_detail::output_type_of_pack<Params...>::type;
        static constexpr bool has_output = (false || ... || static_node_detail::is_output_selector<Params>::value);
    };

    /** A wiring-time argument erased to runtime form: a time-series port or a scalar value. */
    struct WiringArg
    {
        enum class Kind
        {
            TimeSeries,
            Scalar
        };

        Kind                     kind{Kind::TimeSeries};
        WiringPortRef            port{};                 ///< ``TimeSeries``: the output port (carries its schema).
        Value                    scalar_value{};         ///< ``Scalar``: the owned, self-describing value.
        const ValueTypeMetaData *scalar_meta{nullptr};   ///< ``Scalar``: its interned value schema.
        bool                     from_variadic_tail{false};  ///< TimeSeries: structural TSL packed from VarIn.
        bool                     from_default{false};  ///< The dispatcher supplied this parameter default.
        /** Keyword-argument name (``arg<"name">(…)``); empty = positional. */
        std::string              name{};
    };

    /** How a ``Kwargs<>`` static-node aggregate participates in an operator call. */
    enum class OperatorNodePack
    {
        Infer,           ///< Preserve the C++ aggregate's positional-and-named behavior.
        PositionalOnly,  ///< Heterogeneous ``...Ts`` tuple pack.
        KeywordOnly,     ///< Heterogeneous ``...{Fields}`` named pack.
    };

    /** Inclusive argument-count bounds for one variadic operator parameter. */
    struct OperatorPackCardinality
    {
        static constexpr std::size_t unbounded = static_cast<std::size_t>(-1);

        std::size_t minimum{0};
        std::size_t maximum{unbounded};

        [[nodiscard]] constexpr bool valid() const noexcept { return maximum == unbounded || minimum <= maximum; }

        [[nodiscard]] constexpr bool contains(std::size_t count) const noexcept {
            return count >= minimum && (maximum == unbounded || count <= maximum);
        }

        friend constexpr bool operator==(OperatorPackCardinality, OperatorPackCardinality) noexcept = default;
    };

    namespace operator_dispatch_detail
    {
        using call_args_detail::is_named_arg;
    }  // namespace operator_dispatch_detail

    /**
     * Trailing **variadic** time-series parameter (Python's ``*ts``) — a named
     * selector like ``In`` / ``Scalar``, serving both roles:
     *
     * - in an ``Operator<…>`` **marker**, it declares the variadic contract
     *   (``VarIn<"ts", TsVar<"TS">>`` documents zero-or-more trailing
     *   time-series arguments);
     * - as the LAST ``compose`` parameter of a graph overload, it receives the
     *   tail arguments as erased port refs — they may carry heterogeneous
     *   schemas; each is matched against the declared pattern independently at
     *   dispatch (tail matches do not bind type variables).
     *
     * This is a runtime-dispatch capability: the candidate's matcher handles
     * any argument count, so a future Python frontend dispatches identically.
     */
    template <fixed_string Name, typename S>
    struct VarIn
    {
        static constexpr auto field_name = Name;
        using schema_type = S;

        std::vector<WiringPortRef> ports{};

        [[nodiscard]] std::size_t size() const noexcept { return ports.size(); }
        [[nodiscard]] bool        empty() const noexcept { return ports.empty(); }
        [[nodiscard]] const WiringPortRef &operator[](std::size_t index) const { return ports[index]; }
        [[nodiscard]] auto begin() const noexcept { return ports.begin(); }
        [[nodiscard]] auto end() const noexcept { return ports.end(); }
    };

    namespace operator_dispatch_detail
    {
        template <typename T>
        struct is_var_in : std::false_type
        {
        };
        template <fixed_string N, typename S>
        struct is_var_in<VarIn<N, S>> : std::true_type
        {
        };

        /** Whether a declared schema asks for a REFERENCE rather than a value.
            ``REF`` must be explicit: a generic time-series parameter binds the
            DEREFERENCED type, so a consumer never silently receives a ref
            token in place of the value it names. */
        template <typename S>
        struct declares_reference : std::false_type
        {
        };
        template <typename S>
        struct declares_reference<REF<S>> : std::true_type
        {
        };

        /** The port a value consumer should observe: the ref is followed
            (recursively, for container schemas) unless the parameter asked for
            a reference. ``S = void`` is an argument that declares nothing at
            all - a bare ``**kwargs`` entry - which by the rule is a value.

            This is the ONE place the rule is decided. Everything that binds
            arguments routes through it rather than dereferencing by hand, so
            there is a single answer to change rather than a set to keep in
            step. */
        template <typename S>
        [[nodiscard]] inline WiringPortRef value_argument(WiringPortRef port)
        {
            if constexpr (declares_reference<S>::value) { return port; }
            else { return graph_wiring_detail::value_consumer_source(std::move(port)); }
        }
    }  // namespace operator_dispatch_detail

    /**
     * Trailing **keyword-arguments collector** (Python's ``**kwargs``) — a
     * named selector usable in an ``Operator<…>`` marker and as the LAST
     * ``compose`` parameter (after ``VarIn``, if any). Named time-series
     * arguments that match no declared parameter land here as
     * ``(name, port)`` pairs in call order.
     */
    template <fixed_string Name, typename Schema = void>
    struct VarKwIn
    {
        static constexpr auto field_name = Name;
        /** Optional declared PACK schema (issue #224): a ts schema (e.g. a
            TSB over a schema var) matched at dispatch against the
            synthesized pack of supplied keywords, binding pack-level type
            vars for the output pattern. ``void`` = untyped collector. */
        using pack_schema = Schema;

        std::vector<std::pair<std::string, WiringPortRef>> ports{};

        [[nodiscard]] std::size_t size() const noexcept { return ports.size(); }
        [[nodiscard]] bool        empty() const noexcept { return ports.empty(); }
        [[nodiscard]] const std::pair<std::string, WiringPortRef> &operator[](std::size_t index) const
        {
            return ports[index];
        }
        [[nodiscard]] auto begin() const noexcept { return ports.begin(); }
        [[nodiscard]] auto end() const noexcept { return ports.end(); }
    };

    namespace operator_dispatch_detail
    {
        using graph_wiring_detail::is_named_port;
        using graph_wiring_detail::named_port_schema;

        template <typename T>
        struct is_var_kw_in : std::false_type
        {
        };
        template <fixed_string N, typename S>
        struct is_var_kw_in<VarKwIn<N, S>> : std::true_type
        {
        };
    }  // namespace operator_dispatch_detail

    /**
     * One operator parameter pattern: an input (time-series) pattern, a scalar
     * pattern, or a *type argument* (RFC 0033) whose carried pattern is
     * matched against the type the caller passes.
     */
    struct ParamPattern
    {
        enum class Kind
        {
            Input,
            Scalar,
            TypeArg
        };

        Kind          kind{Kind::Input};
        std::string   name{};     ///< Wiring parameter name when available.
        /** ``Input``; ``TypeArg``: the carried time-series pattern, or the size
            pattern (a ``TSL`` shell whose ``size_name``/``fixed_size`` is the
            carried size). */
        TypePattern   ts{};
        ScalarPattern scalar{};   ///< ``Scalar``; ``TypeArg``: the carried scalar pattern.
        /** Default for an omitted argument (scalars; the impl's ``defaults()`` hook;
            a ``TypeCarrier`` value for a type argument). */
        std::optional<Value> default_value{};

        // ---- TypeArg only ----
        /** Which form the carrier takes: a time-series schema, a scalar schema or a size. */
        ResolutionKind carrier{ResolutionKind::TimeSeries};
        /** A deferred default: a pattern resolved in the candidate's map after
            the resolvers ran (``AutoResolve`` lowers to the carried pattern
            itself; another pattern type to that pattern). The one of ``ts`` /
            ``scalar`` that matches ``carrier`` is used. */
        struct DeferredCarrier
        {
            TypePattern   ts{};
            ScalarPattern scalar{};
        };
        std::optional<DeferredCarrier> default_pattern{};

        // ---- Input only ----
        /**
         * The resolver a native candidate's generated wiring resolves this
         * input's target with (``ts_resolver<Schema>::resolve``), for an
         * argument supplied at this position; null when the wiring resolves
         * none. Matching runs it inside ``TypeRegistry::probe``, so a
         * candidate whose target the registry would refuse steps aside
         * before it wins, and a candidate that loses publishes no name
         * (hgraph#2251, ``operators.rst``). Set by the native reflectors.
         */
        const TSValueTypeMetaData *(*target_resolver)(const ResolutionMap &){nullptr};
        /** The wiring resolves the target for a supplied port, not only for
            a scalar it lifts (false for a graph ``VarIn``, whose ports bind
            as supplied). */
        bool target_resolved_for_ports{true};

        [[nodiscard]] bool has_default() const noexcept
        {
            return default_value.has_value() || default_pattern.has_value();
        }
    };

    /**
     * Match a supplied type argument against a ``TypeArg`` parameter's carried
     * pattern, binding variables in ``map``. Fails when the carrier's form
     * differs from the parameter's (``carrier``) or the carried type does not
     * match; ``why`` receives the reason when supplied.
     */
    [[nodiscard]] HGRAPH_EXPORT bool type_carrier_match(const ParamPattern &param,
                                                        const TypeCarrier  &carrier,
                                                        ResolutionMap      &map,
                                                        std::string        *why = nullptr);
    /**
     * Resolve a deferred type argument's default pattern in ``map``. Empty
     * while a variable it needs is still unbound (the dispatcher retries at
     * its fixed point) or when the parameter has no deferred default.
     */
    [[nodiscard]] HGRAPH_EXPORT std::optional<TypeCarrier>
    materialise_deferred_carrier(const ParamPattern &param, const ResolutionMap &map);
    /** ``type[...]`` label of a ``TypeArg`` parameter's carried pattern. */
    [[nodiscard]] HGRAPH_EXPORT std::string type_arg_pattern_to_string(const ParamPattern &param);

    /** Scalar-aware view of one operator call, passed to optional resolvers / predicates. */
    struct OperatorCallContext
    {
        std::span<const WiringArg>     args{};
        std::span<const ParamPattern>  params{};
        /** Collected ``**kwargs`` (named args matching no parameter: ports,
            or plain values that lift to const once a candidate wins). */
        std::span<const std::pair<std::string, WiringArg>> kwargs{};
        /** The top-level wiring state used for state-dependent resolution. */
        GlobalStateView global_state{};
        /** Active wiring, when resolution is part of graph composition. */
        Wiring *wiring{nullptr};

        [[nodiscard]] const WiringArg *scalar(std::string_view name) const noexcept
        {
            for (std::size_t i = 0; i < args.size() && i < params.size(); ++i)
            {
                if (params[i].kind != ParamPattern::Kind::Input &&
                    params[i].name == name &&
                    args[i].kind == WiringArg::Kind::Scalar)
                {
                    return &args[i];
                }
            }
            return nullptr;
        }

        template <typename T>
        [[nodiscard]] const T *scalar_as(std::string_view name) const noexcept
        {
            const WiringArg *arg = scalar(name);
            return arg != nullptr ? arg->scalar_value.template try_as<T>() : nullptr;
        }
    };

    namespace operator_dispatch_detail
    {
        struct OperatorProviderState;
    }

    /**
     * Opaque identity for one keyed operator-registration provider.
     *
     * ``register_installer`` returns this handle. Keeping it does not keep the
     * provider active; it identifies the exact registration generation so a
     * stale handle can never remove a later provider which reused the same
     * key. Removal is explicit through ``OperatorRegistry::remove_provider``.
     */
    class HGRAPH_CLASS_EXPORT OperatorProviderHandle
    {
      public:
        OperatorProviderHandle() noexcept = default;

        [[nodiscard]] bool valid() const noexcept;
        [[nodiscard]] bool active() const noexcept;
        [[nodiscard]] std::string_view key() const noexcept;
        [[nodiscard]] std::size_t live_leases() const noexcept;

      private:
        explicit OperatorProviderHandle(
            std::shared_ptr<operator_dispatch_detail::OperatorProviderState> state) noexcept;

        std::shared_ptr<operator_dispatch_detail::OperatorProviderState> state_{};

        friend class OperatorRegistry;
    };

    /** Provider removal was requested while a graph or cached plan still uses it. */
    class HGRAPH_CLASS_EXPORT OperatorProviderInUseError : public std::runtime_error
    {
      public:
        using std::runtime_error::runtime_error;
    };

    /** A type-erased operator candidate (a C++ or, later, a Python implementation). */
    struct OperatorImpl
    {
        enum class Source
        {
            Cpp,
            Python
        };

        std::string               name{};
        std::string               label{};        ///< rendered signature, for error messages
        std::vector<ParamPattern>  params{};
        /** Last param is variadic: matches zero-or-more trailing time-series args, each independently. */
        bool                       variadic{false};
        /** Every variadic argument participates in the same type-variable bindings. */
        bool                       homogeneous_variadic{false};
        /** Inclusive bounds for the positional variadic tail. */
        OperatorPackCardinality positional_pack_cardinality{};
        /**
         * A plain value in the variadic tail lifts to a const at the tail's
         * DECLARED schema (the tail pattern resolved under the candidate's
         * bindings) rather than at the value's own schema: a static node's
         * ``Args<>`` pack, and a graph ``VarIn`` with a concrete schema. The
         * matcher then holds each tail scalar to that target, as it does a
         * fixed input's (hgraph#2242). Set by the native reflectors.
         */
        bool                       variadic_scalars_lift_at_declared_schema{false};
        /**
         * Number of leading params fillable POSITIONALLY. Params beyond this
         * (other than the variadic tail) are **keyword-only** — Python's
         * params after ``*args``; they fill by name or default only.
         * Defaults to "all" when no keyword-only params exist.
         */
        std::size_t                positional_params{static_cast<std::size_t>(-1)};
        /** Unmatched keyword time-series args collect into the candidate (``**kwargs``). */
        bool                       has_kwargs{false};
        /** Inclusive bounds for unmatched arguments collected by ``**kwargs``. */
        OperatorPackCardinality keyword_pack_cardinality{};
        /** Declared pack pattern for ``**kwargs`` (issue #224): matched at
            dispatch against the synthesized un-named TSB of the supplied
            keywords, which binds pack-level schema vars (TSB[TS_SCHEMA]) so
            the output pattern can resolve. Empty when unannotated. */
        bool                       has_kwargs_pattern{false};
        TypePattern                kwargs_pattern{};
        /** Exact aggregate schema declared by a typed static-node ``Kwargs<Fields...>``
            input. Unlike an untyped ``Kwargs<>`` collector, this participates in
            candidate matching before the node is wired, preserving field names
            and per-field schemas for positional and/or keyword pack modes. */
        bool                       has_node_pack_pattern{false};
        TypePattern                node_pack_pattern{};
        /** Targets a native candidate's generated wiring resolves, and binds a
            source to (so dereferences), that no supplied argument maps to: a
            node pack's whole aggregate schema (``Args<>`` or ``Kwargs<>``,
            with or without tail arguments) and each context input. Matching
            runs them with the per-input ``ParamPattern::target_resolver``s
            in one registration probe (hgraph#2251, ``operators.rst``). */
        std::vector<const TSValueTypeMetaData *(*)(const ResolutionMap &)> bound_target_resolvers{};
        bool                       has_output{false};
        TypePattern                output{};
        /** Composition-backed implementations may establish output-only
            variables while wiring their body. Their actual result is checked
            against this pattern after the wire callback returns. */
        bool                       compose_resolves_output{false};
        const LiftedKernel        *lifted_kernel{nullptr};
        int                        rank{0};
        Source                     source{Source::Cpp};
        std::function<void(ResolutionMap &, OperatorCallContext)> default_resolver{};   ///< may be empty
        std::function<bool(const ResolutionMap &, OperatorCallContext)> requires_predicate{};  ///< may be empty
        /** Candidate-local scalar normalization performed after call-shape
            normalization and before type matching. Language bridges use this
            for authoring values whose representation depends on the selected
            overload. */
        std::function<void(std::span<WiringArg>)> argument_normalizer{};

        /**
         * Const-evaluable eager kernel (the const_fn ruling, P1): evaluates
         * the operator at wiring/bridge time from the normalised call — no
         * node is wired. ``resolved_output`` is the resolved output schema
         * (null for sink-shaped operators). Empty when the overload is only
         * wirable.
         */
        std::function<Value(const TSValueTypeMetaData *resolved_output, OperatorCallContext)> const_kernel{};
        std::function<OperatorWireResult(Wiring &, const ResolutionMap &, std::span<const WiringArg>,
                                         std::span<const std::pair<std::string, WiringPortRef>>)>
            wire{};
        /** Internal provenance installed by ``OperatorRegistry`` while a keyed
            provider callback is running. Directly registered candidates have
            no provider and retain the historical process-lifetime behavior. */
        std::shared_ptr<operator_dispatch_detail::OperatorProviderState> provider{};
    };

    struct OperatorCallableShape
    {
        std::vector<std::string> parameter_names{};
        std::size_t              arity{0};
        bool                     variadic{false};
        bool                     has_output{false};
    };

    /** One declared parameter in the common shape of an operator overload set. */
    struct OperatorParameterShape
    {
        std::string                      name{};
        ParamPattern::Kind               kind{ParamPattern::Kind::Input};
        bool                             type_variable{false};
        const TSValueTypeMetaData       *fixed_ts{nullptr};
    };

    /**
     * Common parameter prefix shared by every candidate in an overload set.
     *
     * ``type_variable`` is the union across otherwise-compatible candidates;
     * ``fixed_ts`` is populated only when every candidate declares the same
     * concrete time-series schema at that position. Parameters after the first
     * name/kind mismatch are omitted. This is intentionally a registry view
     * rather than a second signature model in a language bridge.
     */
    struct OperatorParameterListShape
    {
        std::vector<OperatorParameterShape> parameters{};
        bool                                variadic{false};
    };

    /** One parameter in a data-only, language-bridge-safe operator signature view. */
    struct OperatorSignatureParameter
    {
        std::string        name{};
        ParamPattern::Kind kind{ParamPattern::Kind::Input};
        /** Human-readable native type pattern (for example ``TS[int]``, ``T``, ``type[TS[T]]``). */
        std::string        type_pattern{};
        bool               has_default{false};
        /** ``TypeArg`` only: the form the carrier takes, so a bridge can name
            the carried pattern's variables in the right vocabulary. */
        std::optional<ResolutionKind> carrier{};
    };

    /**
     * One registered overload's complete public call shape for documentation
     * and language tooling. This deliberately copies strings and flags rather
     * than exposing ``OperatorImpl`` or its representation-specific hooks.
     *
     * When ``variadic`` is true, the last entry in ``parameters`` is the
     * variadic time-series parameter. Parameters from ``positional_params``
     * up to that final entry are keyword-only. ``positional_params`` is
     * clamped to the number of non-variadic parameters.
     */
    struct OperatorOverloadSignature
    {
        std::vector<OperatorSignatureParameter> parameters{};
        bool                                    variadic{false};
        std::size_t                             positional_params{0};
        /** Inclusive size accepted by the positional pack. */
        OperatorPackCardinality                 positional_pack_cardinality{};
        bool                                    has_kwargs{false};
        /** Inclusive size accepted by the keyword pack. */
        OperatorPackCardinality                 keyword_pack_cardinality{};
        std::optional<std::string>              kwargs_pattern{};
        bool                                    has_output{false};
        std::optional<std::string>              output_pattern{};
    };

    /**
     * The outcome of overload selection: the winning candidate, its resolved
     * type variables, and the **normalised** call — arguments in declared
     * parameter order with defaults materialised and the variadic tail
     * appended, plus collected ``**kwargs``. ``impl->wire`` consumes exactly
     * this shape.
     */
    struct ResolvedOperatorCall
    {
        const OperatorImpl *impl{nullptr};
        ResolutionMap       map{};
        std::vector<WiringArg> args{};
        std::vector<std::pair<std::string, WiringPortRef>> kwargs{};

        /** Stable key of the keyed installer which contributed ``impl``.
            Empty for historical process-lifetime registrations. The view is
            valid under the same registry-lifetime contract as ``impl`` and
            does not retain or expose the provider generation. */
        [[nodiscard]] HGRAPH_EXPORT std::string_view provider_key() const noexcept;
    };

    /** Thrown when an operator call has no matching overload, or an ambiguous one. */
    class HGRAPH_CLASS_EXPORT OperatorResolutionError : public std::runtime_error
    {
      public:
        using std::runtime_error::runtime_error;
    };

    /** No overload matched AND at least one otherwise-matching candidate was
        rejected by its requires predicate (python surfaces this as
        RequirementsNotMetWiringError). */
    class HGRAPH_CLASS_EXPORT OperatorRequirementsError : public OperatorResolutionError
    {
      public:
        using OperatorResolutionError::OperatorResolutionError;
    };

    /**
     * Process-wide registry of operator overloads (singleton). Wiring is
     * single-threaded, so this registry itself takes no locks; build-time
     * interning it sits beside (``InternTable``, plan factories) may lock to
     * guard shared resources — sanctioned, per the single-threaded-evaluation
     * rule in CLAUDE.md §7 (the per-tick path stays lock-free). Candidates hold
     * *borrowed* interned schema pointers, so ``reset()`` must run before the
     * ``TypeRegistry`` reset.
     */
    class HGRAPH_CLASS_EXPORT OperatorRegistry
    {
      public:
        static OperatorRegistry &instance() noexcept;

        void register_overload(OperatorImpl impl);

        /** Monotonic count of registration changes (an overload added, a
            provider's candidates erased, a reset). A caller that caches a
            per-name fact derived from the candidates (the Python wiring's
            carrier / WiredFn parameter roles) keys the cache on it, so an
            overload registered later in the same process is seen. */
        [[nodiscard]] std::uint64_t registration_generation() const noexcept { return registration_generation_; }

        /**
         * Registration installers — the reset-and-rebuild contract
         * (RFC 0025, checkpoint 3).
         *
         * ``reset()`` empties the overload table; the installer list records
         * registration INTENT and survives it. Core's standard operators and
         * every installed extension register a keyed installer once
         * (typically at native-module import); ``run_installers()`` applies
         * every installer not yet applied since the last reset, so one
         * rebuild call replays extension registration exactly as it replays
         * core's. This is what keeps ``reset_registries`` correct in a
         * process with extensions loaded — no call site maintains a manual
         * re-registration list.
         *
         * An installer carries the extension's ENTIRE registration: native
         * type metadata, operator overloads, and (for python extensions)
         * the python scalar associations — which is why it is a
         * ``std::function``: python-facing installers capture their
         * module-lifetime ``nb`` class handles. Build-time machinery only;
         * nothing here touches the per-tick path.
         *
         * The returned ``OperatorProviderHandle`` identifies that exact keyed
         * provider generation. Candidates registered while its callback runs
         * inherit its provenance; successful operator resolution retains a
         * provider lease through the resulting graph plan and runtime graph.
         * ``remove_provider`` rejects a live lease, then removes both the
         * active candidates and installer intent so reset cannot resurrect it.
         * Native image unloading remains the module manager's responsibility.
         *
         * Keys are unique: re-registering a key replaces the callback
         * without re-applying an already-applied entry (registration entry
         * points stay idempotent between resets). Installers run in
         * first-registration order. An installer is marked applied only
         * AFTER it returns: a throwing installer stays unapplied so a retry
         * (or the next rebuild) runs it again. Candidates contributed by a
         * throwing provider are rolled back before that retry. Side effects
         * in registries outside ``OperatorRegistry`` remain the provider's
         * transaction/module-manager responsibility.
         */
        OperatorProviderHandle register_installer(std::string_view key, std::function<void()> installer);

        /** Apply one exact provider without running unrelated pending installers. */
        void activate_provider(const OperatorProviderHandle &provider);

        /** Apply every installer not applied since the last reset. */
        void run_installers();

        /**
         * Remove one exact provider generation: first reject the operation
         * while any wired graph/plan lease is live, then erase the provider's
         * active candidates and installer intent. Returns false when the
         * handle is empty, stale, or already removed. A later registry reset
         * cannot resurrect a successfully removed provider.
         */
        bool remove_provider(const OperatorProviderHandle &provider);

        /** Select the unique best candidate, with the normalised call it accepted. */
        [[nodiscard]] ResolvedOperatorCall resolve(
            std::string_view name,
            std::span<const WiringArg> args,
            std::optional<bool> output_required = std::nullopt,
            const TSValueTypeMetaData *expected_output = nullptr,
            std::span<const std::size_t> size_hints = {},
            GlobalStateView global_state = {},
            Wiring *wiring = nullptr,
            const ResolutionMap *initial_resolution = nullptr) const;

        /**
         * Resolve and EAGERLY evaluate a const-evaluable overload (the
         * const_fn ruling, P1): Python's dual-mode ``@const_fn`` without a
         * node class — C++ wiring code and the Python bridge call this to
         * get the value directly; wrap with ``const_`` when a source port is
         * wanted. Throws ``OperatorResolutionError`` when the selected
         * overload has no const kernel.
         */
        /** True when a requested output type can influence selection for
            ``name`` (any candidate output carries variables, or candidates
            disagree on a concrete output). False for sinks and single-fixed-
            output operators - a bare subscript type is then an INPUT
            constraint (``to_json[tp]``). Unknown names return true. */
        [[nodiscard]] bool output_is_selective(std::string_view name) const;

        /** The concrete output schema shared by every producing overload.
            Returns ``nullptr`` when the operator is unknown, has no producing
            overload, any output contains unresolved variables, or concrete
            outputs disagree. This is a type-only inspection operation: it
            does not run defaults, resolvers, or ``requires`` predicates. */
        [[nodiscard]] const TSValueTypeMetaData *fixed_output_schema(std::string_view name) const;
        /**
         * The type-argument parameters of an operator family (RFC 0033): the
         * names some candidate declares as ``TypeArg`` and the positions they
         * occupy. Registration keeps a name's role consistent across the
         * family, so the answer is a property of the operator, which is what
         * lets a bridge decide whether an argument is a type before it
         * knows the winning candidate.
         */
        struct CarrierParameters
        {
            std::vector<std::string> names{};
            std::vector<std::size_t> positions{};
        };
        [[nodiscard]] CarrierParameters carrier_parameters(std::string_view name) const;

        /** Unambiguous parameters which carry wiring-time graph callables as
            ``WiredFn`` scalar values. Mixed scalar-callable families are
            excluded so candidate-local normalization can preserve dispatch. */
        [[nodiscard]] CarrierParameters wired_fn_parameters(std::string_view name) const;

        /** Common time-series callable shape for higher-order erasure.
            Returns nullopt when overloads disagree or require scalar
            configuration that a WiredFn cannot carry. */
        [[nodiscard]] std::optional<OperatorCallableShape> callable_shape(std::string_view name) const;

        /** Common parameter prefix for tooling which must prepare a call. */
        [[nodiscard]] std::optional<OperatorParameterListShape> parameter_shape(
            std::string_view name) const;

        /** Complete overload signatures for generated docs and language bindings. */
        [[nodiscard]] std::vector<OperatorOverloadSignature> overload_signatures(
            std::string_view name) const;

        [[nodiscard]] Value evaluate_const(std::string_view name,
                                           std::span<const WiringArg> args,
                                           const TSValueTypeMetaData *expected_output = nullptr,
                                           GlobalStateView global_state = {}) const;

        /** Every registered operator name (sorted) — discovery for the Python bridge. */
        [[nodiscard]] std::vector<std::string> registered_names() const;

        void reset() noexcept;

        /**
         * The name errors show for operator ``name``: the declared name of an
         * operator registered under an internal one (a Python-defined
         * operator's ``__pyop__…`` identity), else ``name`` (runtime spec
         * WIR-4). Display names are identity, as installers are: ``reset()``
         * keeps them.
         */
        void set_display_name(std::string name, std::string display);
        [[nodiscard]] std::string_view display_name(std::string_view name) const noexcept;

        /**
         * Mesh wiring scope — the enclosing mesh that a ``mesh_(func)[k]`` in the body
         * resolves to. ``wire_mesh`` pushes ``(element type, optional name)`` around the
         * child compile and pops after. The child compiles in a *fresh* ``Wiring``, so
         * the scope lives here in the global wiring singleton rather than on a ``Wiring``
         * instance (the build is single-threaded; no thread-locals). ``resolve_mesh_scope``
         * returns the innermost scope's element schema (or the innermost matching ``name``),
         * or ``nullptr`` when there is no enclosing mesh.
         */
        void push_mesh_scope(const TSValueTypeMetaData *element_schema,
                             const ValueTypeMetaData *key_type,
                             std::string name);
        void pop_mesh_scope() noexcept;
        [[nodiscard]] const TSValueTypeMetaData *resolve_mesh_scope(std::string_view name) const noexcept;
        [[nodiscard]] const ValueTypeMetaData *resolve_mesh_key_scope(std::string_view name) const noexcept;

        /**
         * Context wiring scope — a wiring-scoped named port published by
         * ``context::scope<"name">`` and consumed by ``Context<"name", S>``
         * params / ``context::get`` (see *Contexts* in services.rst). Same
         * placement rationale as the mesh scope: single-threaded build, no
         * thread-locals, must survive machinery that compiles in a fresh
         * ``Wiring``. ``wiring`` records the owning ``Wiring`` so a lookup
         * from a *different* wiring (a compiled sub-graph child) is reported
         * as the unsupported import case rather than mis-wired.
         */
        struct ContextScopeEntry
        {
            std::string   name{};
            WiringPortRef port{};
            const void   *wiring{nullptr};
        };

        void push_context_scope(std::string_view name, WiringPortRef port, const void *wiring);
        void pop_context_scope() noexcept;
        /** Nearest enclosing entry with this name, or ``nullptr``. */
        [[nodiscard]] const ContextScopeEntry *resolve_context_scope(std::string_view name) const noexcept;

        // NOTE: the record/replay wiring state (config + mode scope,
        // ``types/record_replay.h``) is further wiring-time global state in
        // the same family as the mesh/context scopes above. Its typed storage
        // lives with its API (record_replay.cpp); ``reset()`` here chains to
        // ``record_replay::reset()`` so registry reset remains the single
        // reset point for all wiring-time global state.

      private:
        void run_installer(
            const std::shared_ptr<operator_dispatch_detail::OperatorProviderState> &provider);

        void erase_provider_candidates(
            const std::shared_ptr<operator_dispatch_detail::OperatorProviderState> &provider) noexcept;

        struct MeshScope
        {
            const TSValueTypeMetaData *element_schema{nullptr};
            const ValueTypeMetaData   *key_type{nullptr};
            std::string                name{};
        };

        struct Installer
        {
            std::string           key{};
            std::function<void()> fn{};
            std::shared_ptr<operator_dispatch_detail::OperatorProviderState> provider{};
            bool                  applied{false};
            bool                  running{false};
        };

        std::unordered_map<std::string, std::vector<OperatorImpl>> overloads_{};
        std::unordered_map<std::string, std::vector<int>>          suffix_min_ranks_{};
        std::vector<MeshScope>                                     mesh_scopes_{};
        std::vector<ContextScopeEntry>                             context_scopes_{};
        std::vector<Installer>                                     installers_{};
        std::shared_ptr<operator_dispatch_detail::OperatorProviderState> active_provider_{};
        std::unordered_map<std::string, std::string>               display_names_{};
        std::uint64_t                                              registration_generation_{0};
    };

    namespace operator_dispatch_detail
    {
        template <typename TTarget, typename TSource>
        concept scalar_static_castable = requires(const TSource &source) {
            static_cast<TTarget>(source);
        };

        /** Leaves ``out`` empty, so that the candidate does not match, where
            ``scalar_argument_accepted`` refuses the value. */
        template <typename TTarget, typename TSource>
        void try_coerce_standard_scalar_from(const Value &source, std::optional<Value> &out)
        {
            if (out.has_value()) { return; }
            if constexpr (scalar_static_castable<TTarget, TSource>)
            {
                if (const auto *value = source.try_as<TSource>();
                    value != nullptr && graph_wiring_detail::scalar_argument_accepted<TTarget>(*value))
                {
                    out = Value{static_cast<TTarget>(*value)};
                }
            }
        }

        template <typename TTarget>
        [[nodiscard]] std::optional<Value> coerce_standard_numeric_scalar(const Value &source)
        {
            std::optional<Value> out;
            try_coerce_standard_scalar_from<TTarget, Bool>(source, out);
            try_coerce_standard_scalar_from<TTarget, std::int8_t>(source, out);
            try_coerce_standard_scalar_from<TTarget, std::int16_t>(source, out);
            try_coerce_standard_scalar_from<TTarget, std::int32_t>(source, out);
            try_coerce_standard_scalar_from<TTarget, Int>(source, out);
            try_coerce_standard_scalar_from<TTarget, std::uint8_t>(source, out);
            try_coerce_standard_scalar_from<TTarget, std::uint16_t>(source, out);
            try_coerce_standard_scalar_from<TTarget, std::uint32_t>(source, out);
            try_coerce_standard_scalar_from<TTarget, std::uint64_t>(source, out);
            try_coerce_standard_scalar_from<TTarget, float>(source, out);
            try_coerce_standard_scalar_from<TTarget, Float>(source, out);
            return out;
        }

        [[nodiscard]] inline bool mutable_map_snapshot_compatible(
            const ValueTypeMetaData *source, const ValueTypeMetaData *target) noexcept
        {
            return source != nullptr && target != nullptr &&
                   source->try_value_kind() == ValueTypeKind::Map &&
                   target->try_value_kind() == ValueTypeKind::Map && source->is_mutable() &&
                   !target->is_mutable() && source->key_type == target->key_type &&
                   source->element_type == target->element_type;
        }

        [[nodiscard]] inline std::optional<Value> coerce_scalar_value_to_meta(const Value &source,
                                                                              const ValueTypeMetaData *target)
        {
            if (target == nullptr) { return std::nullopt; }
            if (source.schema() == target) { return source; }

            // Nominal Python scalars share the Any representation but retain
            // distinct schemas for overload selection.  Rebox an inherited
            // value at the declared base schema so Scalar<object>/Scalar<Base>
            // parameters receive their ordinary Any payload without weakening
            // nominal matching between unrelated Python classes.
            if (target->value_kind() == ValueTypeKind::Any &&
                TypeRegistry::instance().value_is_a(source.schema(), target))
            {
                Value coerced{ValuePlanFactory::instance().type_for(target)};
                const ValueView contained = source.view().is_any()
                                                ? source.as_any().get()
                                                : source.view();
                if (contained.valid()) { coerced.as_any().begin_mutation().set(contained); }
                return coerced;
            }

            // Plain Python dictionaries arrive as mutable value-layer maps.
            // A const TS[Map[K, V]] owns an immutable wiring-time snapshot.
            if (mutable_map_snapshot_compatible(source.schema(), target))
            {
                MapBuilder builder{ValuePlanFactory::instance().type_for(target->key_type),
                                   ValuePlanFactory::instance().type_for(target->element_type)};
                const auto source_map = source.view().as_map();
                for (const auto [key, value] : source_map)
                {
                    if (value.has_value()) { builder.set_item(key, value); }
                    else { builder.set_item_unset(key); }
                }
                return builder.build();
            }

            if (target == scalar_descriptor<Bool>::value_meta()) { return coerce_standard_numeric_scalar<Bool>(source); }
            if (target == scalar_descriptor<std::int8_t>::value_meta())
            {
                return coerce_standard_numeric_scalar<std::int8_t>(source);
            }
            if (target == scalar_descriptor<std::int16_t>::value_meta())
            {
                return coerce_standard_numeric_scalar<std::int16_t>(source);
            }
            if (target == scalar_descriptor<std::int32_t>::value_meta())
            {
                return coerce_standard_numeric_scalar<std::int32_t>(source);
            }
            if (target == scalar_descriptor<Int>::value_meta()) { return coerce_standard_numeric_scalar<Int>(source); }
            if (target == scalar_descriptor<std::uint8_t>::value_meta())
            {
                return coerce_standard_numeric_scalar<std::uint8_t>(source);
            }
            if (target == scalar_descriptor<std::uint16_t>::value_meta())
            {
                return coerce_standard_numeric_scalar<std::uint16_t>(source);
            }
            if (target == scalar_descriptor<std::uint32_t>::value_meta())
            {
                return coerce_standard_numeric_scalar<std::uint32_t>(source);
            }
            if (target == scalar_descriptor<std::uint64_t>::value_meta())
            {
                return coerce_standard_numeric_scalar<std::uint64_t>(source);
            }
            if (target == scalar_descriptor<float>::value_meta()) { return coerce_standard_numeric_scalar<float>(source); }
            if (target == scalar_descriptor<Float>::value_meta()) { return coerce_standard_numeric_scalar<Float>(source); }

            return std::nullopt;
        }

        /**
         * Return the nominal widening distance for an opaque Python value lifted
         * into a declared TS input.  Native atomics deliberately have no such
         * relation: auto-const remains spelling rather than numeric conversion.
         */
        [[nodiscard]] inline std::optional<std::size_t> opaque_auto_const_distance(
            const TSValueTypeMetaData &target, const ValueTypeMetaData &source)
        {
            const auto *target_value = target.value_schema;
            if (!source.is_opaque_python() || target_value == nullptr ||
                target_value->value_kind() != ValueTypeKind::Any)
            {
                return std::nullopt;
            }
            return TypeRegistry::instance().value_inheritance_distance(&source, target_value);
        }

        [[nodiscard]] inline bool auto_const_value_matches(
            const TSValueTypeMetaData &target, const ValueTypeMetaData &source)
        {
            return current_value_schema_compatible(target, source) ||
                   mutable_map_snapshot_compatible(&source, target.value_schema) ||
                   opaque_auto_const_distance(target, source).has_value();
        }

        struct operator_auto_const
        {
            static constexpr auto name              = "operator_auto_const";
            static constexpr bool schedule_on_start = true;

            static void eval(Scalar<"value", ScalarVar<"T">> value, Out<TsVar<"S">> out)
            {
                out.apply(value.value());
            }
        };

        // An implementation may declare ``static bool requires_(...)`` to reject a
        // candidate after its types resolve. The context-aware overload can inspect
        // wiring scalar values, mirroring Python's scalar kwargs in ``requires``.
        template <typename T>
        concept has_requires_with_context = requires(const ResolutionMap &resolution, OperatorCallContext context) {
            { T::requires_(resolution, context) } -> std::convertible_to<bool>;
        };

        template <typename T>
        concept has_const_eval = requires(const TSValueTypeMetaData *resolved_output, OperatorCallContext context) {
            { T::const_eval(resolved_output, context) } -> std::convertible_to<Value>;
        };

        template <typename T>
        concept has_requires = requires(const ResolutionMap &resolution) {
            { T::requires_(resolution) } -> std::convertible_to<bool>;
        };

        template <typename T>
        [[nodiscard]] consteval bool compose_is_noreturn()
        {
            if constexpr (requires { T::compose_noreturn; }) { return T::compose_noreturn; }
            else { return false; }
        }

        template <typename T>
        concept has_resolve_default_types_with_context = requires(ResolutionMap &resolution, OperatorCallContext context) {
            T::resolve_default_types(resolution, context);
        };

        template <typename T> struct port_schema;
        template <typename S> struct port_schema<Port<S>> { using type = S; };

        template <typename T> struct is_output_port : std::false_type {};
        template <typename S> struct is_output_port<Port<S>> : std::true_type {};

        template <typename T> struct is_output_ref : std::false_type {};
        template <> struct is_output_ref<WiringPortRef> : std::true_type {};

        template <typename T> struct output_port_schema { using type = void; };
        template <typename S> struct output_port_schema<Port<S>> { using type = S; };

        template <typename Output>
        [[nodiscard]] Port<void> erased_graph_output(Wiring &w, Output &&out)
        {
            using O = std::remove_cvref_t<Output>;
            if constexpr (is_output_port<O>::value)
            {
                return Port<void>{w, std::forward<Output>(out).erased()};
            }
            else
            {
                static_assert(is_output_ref<O>::value,
                              "operator graph compose output must be a Port or WiringPortRef");
                return Port<void>{w, std::forward<Output>(out)};
            }
        }

        // Build the runtime parameter patterns (in eval order) for a C++ static-node implementation.
        // ---- TypeArg lowering (RFC 0033) ----
        template <typename P> struct size_var_traits;
        template <fixed_string Name, std::size_t... C>
        struct size_var_traits<SizeVar<Name, C...>>
        {
            static std::string              name() { return std::string{Name.sv()}; }
            static std::vector<std::size_t> constraints() { return {C...}; }
        };
        template <typename P> struct is_size_var_marker : std::false_type {};
        template <fixed_string Name, std::size_t... C>
        struct is_size_var_marker<SizeVar<Name, C...>> : std::true_type {};

        template <typename P> struct is_ts_marker : std::false_type {};
        template <typename V> struct is_ts_marker<TS<V>> : std::true_type {};
        template <typename V> struct is_ts_marker<TSS<V>> : std::true_type {};
        template <typename K, typename V> struct is_ts_marker<TSD<K, V>> : std::true_type {};
        template <typename E, auto N> struct is_ts_marker<TSL<E, N>> : std::true_type {};
        template <typename V, std::size_t P, std::size_t M> struct is_ts_marker<TSW<V, P, M>> : std::true_type {};
        template <typename V> struct is_ts_marker<TSWAny<V>> : std::true_type {};
        template <typename S> struct is_ts_marker<REF<S>> : std::true_type {};
        template <> struct is_ts_marker<SIGNAL> : std::true_type {};
        template <typename... F> struct is_ts_marker<UnNamedTSB<F...>> : std::true_type {};
        template <fixed_string N, typename... F> struct is_ts_marker<TSB<N, F...>> : std::true_type {};
        template <fixed_string N, typename... C> struct is_ts_marker<TsVar<N, C...>> : std::true_type {};

        /** Lower a carried pattern type to its form and pattern. */
        template <typename P>
        void lower_carried_pattern(ResolutionKind &carrier, TypePattern &ts, ScalarPattern &scalar)
        {
            if constexpr (is_size_var_marker<P>::value)
            {
                carrier = ResolutionKind::Size;
                ts      = TypePattern::tsl_var(TypePattern::var("__type_arg_size_element__"),
                                               size_var_traits<P>::name(), size_var_traits<P>::constraints());
            }
            else if constexpr (is_ts_marker<P>::value)
            {
                carrier = ResolutionKind::TimeSeries;
                ts      = to_pattern<P>();
            }
            else
            {
                carrier = ResolutionKind::Scalar;
                scalar  = to_scalar_pattern<P>();
            }
        }

        template <typename P>
        [[nodiscard]] ParamPattern type_arg_param_pattern(std::string name)
        {
            using pattern_type = typename P::pattern_type;
            using default_type = typename P::default_type;
            // Declaring a type argument registers the carrier scalar, so
            // Value{TypeCarrier} is constructible wherever a family with one
            // exists (and again after every registry reset, through the
            // standard operators that declare it).
            static_cast<void>(scalar_descriptor<TypeCarrier>::value_meta());
            ParamPattern pp;
            pp.kind = ParamPattern::Kind::TypeArg;
            pp.name = std::move(name);
            lower_carried_pattern<pattern_type>(pp.carrier, pp.ts, pp.scalar);
            if constexpr (std::is_same_v<default_type, AutoResolve>)
            {
                pp.default_pattern = ParamPattern::DeferredCarrier{pp.ts, pp.scalar};
            }
            else if constexpr (!std::is_void_v<default_type>)
            {
                ParamPattern::DeferredCarrier deferred;
                ResolutionKind                form{};
                lower_carried_pattern<default_type>(form, deferred.ts, deferred.scalar);
                if (form != pp.carrier)
                {
                    throw std::logic_error("TypeArg '" + pp.name +
                                           "' default pattern is not the same form as its carried pattern");
                }
                pp.default_pattern = std::move(deferred);
            }
            return pp;
        }

        template <typename Schema> struct node_pack_schema;
        template <typename Element> struct node_pack_schema<Args<Element>> { using element = Element; };
        template <typename... Fields> struct node_pack_schema<Kwargs<Fields...>>
        {
            using aggregate                   = Kwargs<Fields...>;
            static constexpr bool constrained = sizeof...(Fields) != 0;
        };
        template <typename Schema> struct node_pack_schema<REF<Schema>> : node_pack_schema<Schema> {};

        /** Static-node aggregate pack layout, normalized like graph overloads. */
        template <typename Impl>
        struct node_param_layout
        {
            using params_tuple = typename StaticNodeSignature<Impl>::wire_param_types;
            static constexpr std::size_t total = std::tuple_size_v<params_tuple>;
            static constexpr std::size_t pack_index =
                graph_wiring_detail::single_tail_collection_input_index<params_tuple>(std::make_index_sequence<total>{});
            static constexpr bool has_pack = pack_index != call_args_detail::npos;

            static constexpr graph_wiring_detail::node_collection_pack_kind compute_pack_kind()
            {
                if constexpr (!has_pack) { return graph_wiring_detail::node_collection_pack_kind::none; }
                else { return graph_wiring_detail::input_pack_kind<std::tuple_element_t<pack_index, params_tuple>>(); }
            }

            static constexpr auto pack_kind = compute_pack_kind();

            static constexpr std::size_t count_visible_before_pack()
            {
                if constexpr (!has_pack) { return call_args_detail::caller_visible_param_count<params_tuple>(); }
                std::size_t result = 0;
                [&]<std::size_t... I>(std::index_sequence<I...>) {
                    ((I < pack_index &&
                      !call_args_detail::auto_context_param_v<std::remove_cvref_t<std::tuple_element_t<I, params_tuple>>>
                          ? ++result
                          : result), ...);
                }(std::make_index_sequence<total>{});
                return result;
            }

            static constexpr std::size_t prefix_count = count_visible_before_pack();
            static constexpr std::size_t kwonly_count =
                has_pack ? call_args_detail::caller_visible_param_count<params_tuple>() - prefix_count - 1U : 0U;
        };

        template <typename Impl, std::size_t I>
        [[nodiscard]] ParamPattern build_node_param()
        {
            using wire_params = typename StaticNodeSignature<Impl>::wire_param_types;
            using P = std::tuple_element_t<I, wire_params>;
            ParamPattern pp;
            if constexpr (static_node_detail::is_input_selector<P>::value)
            {
                using schema = typename graph_wiring_detail::in_param_schema<P>::type;
                pp.kind = ParamPattern::Kind::Input;
                pp.name = std::string{P::field_name.sv()};
                pp.ts = to_pattern<schema>();
                // wiring_input_ref resolves it for a port and a scalar alike.
                pp.target_resolver = &ts_resolver<schema>::resolve;
            }
            else if constexpr (static_node_detail::is_type_arg_selector<P>::value)
            {
                pp = type_arg_param_pattern<P>(std::string{P::field_name.sv()});
            }
            else
            {
                pp.kind = ParamPattern::Kind::Scalar;
                pp.name = std::string{P::field_name.sv()};
                pp.scalar = to_scalar_pattern<typename graph_wiring_detail::scalar_param_schema<P>::type>();
            }
            return pp;
        }

        template <typename Impl>
        [[nodiscard]] std::vector<ParamPattern> build_node_params()
        {
            using layout = node_param_layout<Impl>;
            using wire_params = typename layout::params_tuple;
            std::vector<ParamPattern> params;
            params.reserve(call_args_detail::caller_visible_param_count<wire_params>());
            if constexpr (!layout::has_pack)
            {
                [&]<std::size_t... I>(std::index_sequence<I...>) {
                    ((call_args_detail::auto_context_param_v<std::tuple_element_t<I, wire_params>>
                          ? void()
                          : params.push_back(build_node_param<Impl, I>())), ...);
                }(std::make_index_sequence<layout::total>{});
            }
            else
            {
                [&]<std::size_t... I>(std::index_sequence<I...>) {
                    ((I < layout::pack_index &&
                      !call_args_detail::auto_context_param_v<std::tuple_element_t<I, wire_params>>
                          ? params.push_back(build_node_param<Impl, I>())
                          : void()), ...);
                }(std::make_index_sequence<layout::total>{});
                [&]<std::size_t... I>(std::index_sequence<I...>) {
                    ((I > layout::pack_index &&
                      !call_args_detail::auto_context_param_v<std::tuple_element_t<I, wire_params>>
                          ? params.push_back(build_node_param<Impl, I>())
                          : void()), ...);
                }(std::make_index_sequence<layout::total>{});

                using PackParam = std::tuple_element_t<layout::pack_index, wire_params>;
                using PackSchema = typename graph_wiring_detail::in_param_schema<PackParam>::type;
                ParamPattern pack;
                pack.kind = ParamPattern::Kind::Input;
                pack.name = std::string{PackParam::field_name.sv()};
                if constexpr (layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsl)
                {
                    using element_schema = typename node_pack_schema<PackSchema>::element;
                    pack.ts = to_pattern<element_schema>();
                    // Each tail argument wires through wiring_input_ref at the element schema.
                    pack.target_resolver = &ts_resolver<element_schema>::resolve;
                }
                else { pack.ts = TypePattern::var("__node_pack_member"); }
                params.push_back(std::move(pack));
            }
            return params;
        }

        // Build the runtime parameter patterns (in compose order) for a C++ graph overload.
        /**
         * Compile-time layout of a graph compose's parameters:
         * ``[prefix… , VarIn?, keyword-only Scalar… , VarKwIn?]`` — the
         * Python shape ``(prefix…, *args, kwonly…, **kwargs)``. In the
         * candidate's ``params`` the variadic is stored LAST (after the
         * keyword-only scalars) so the matcher's tail logic stays uniform;
         * the wire closure maps normalized positions back to compose order.
         */
        template <typename Impl>
        struct graph_param_layout
        {
            using params_tuple = typename StaticGraphSignature<Impl>::param_types;

            static constexpr std::size_t total = std::tuple_size_v<params_tuple>;

            template <std::size_t I>
            using param_t = std::tuple_element_t<I, params_tuple>;

            static constexpr std::size_t compute_kwargs()
            {
                if constexpr (total > 0)
                {
                    return is_var_kw_in<param_t<total - 1>>::value ? 1 : 0;
                }
                return 0;
            }
            static constexpr std::size_t kwargs_count   = compute_kwargs();
            static constexpr std::size_t pattern_total  = total - kwargs_count;

            static constexpr std::size_t compute_variadic_index()
            {
                std::size_t index = pattern_total;
                [&]<std::size_t... I>(std::index_sequence<I...>) {
                    ((is_var_in<param_t<I>>::value ? (index = I, 0) : 0), ...);
                }(std::make_index_sequence<pattern_total>{});
                return index;
            }
            /** Position of VarIn within the compose params; pattern_total if absent. */
            static constexpr std::size_t variadic_index = compute_variadic_index();
            static constexpr bool        variadic       = variadic_index < pattern_total;
            /** Params before VarIn — positionally fillable. */
            static constexpr std::size_t prefix_count   = variadic ? variadic_index : pattern_total;
            /** Keyword-only scalars (declared after VarIn). */
            static constexpr std::size_t kwonly_count   = variadic ? pattern_total - variadic_index - 1 : 0;
        };

        template <typename Impl, std::size_t I>
        [[nodiscard]] ParamPattern build_graph_param()
        {
            using params_tuple = typename StaticGraphSignature<Impl>::param_types;
            using P            = std::tuple_element_t<I, params_tuple>;
            ParamPattern pp;
            if constexpr (operator_dispatch_detail::is_var_in<P>::value)
            {
                pp.kind = ParamPattern::Kind::Input;
                pp.name = std::string{P::field_name.sv()};
                pp.ts   = to_pattern<typename P::schema_type>();
                // A tail scalar lifts at a concrete VarIn schema; a tail port
                // binds as supplied.
                if constexpr (schema_descriptor<typename P::schema_type>::is_concrete())
                {
                    pp.target_resolver           = &ts_resolver<typename P::schema_type>::resolve;
                    pp.target_resolved_for_ports = false;
                }
            }
            else if constexpr (operator_dispatch_detail::is_named_port<P>::value)
            {
                using S = typename operator_dispatch_detail::named_port_schema<P>::type;
                pp.kind = ParamPattern::Kind::Input;
                pp.name = std::string{P::field_name.sv()};
                // A named erased port (``NamedPort<"ts", void>``) takes the port as
                // supplied under its public name, as ``Port<void>`` does unnamed.
                if constexpr (std::is_void_v<S>) { pp.ts = TypePattern::var(std::string{"__erased_port_"} + std::to_string(I)); }
                else
                {
                    pp.ts              = to_pattern<S>();
                    pp.target_resolver = &ts_resolver<S>::resolve;  // make_graph_port_arg
                }
            }
            else if constexpr (graph_wiring_detail::is_port<P>::value)
            {
                pp.kind = ParamPattern::Kind::Input;
                if constexpr (!std::is_void_v<typename port_schema<P>::type>)
                {
                    pp.ts              = to_pattern<typename port_schema<P>::type>();
                    pp.target_resolver = &ts_resolver<typename port_schema<P>::type>::resolve;  // make_graph_port_arg
                }
                else
                {
                    pp.ts = TypePattern::var(std::string{"__erased_port_"} + std::to_string(I));
                }
            }
            else if constexpr (static_node_detail::is_type_arg_selector<P>::value)
            {
                pp = type_arg_param_pattern<P>(std::string{P::field_name.sv()});
            }
            else
            {
                pp.kind   = ParamPattern::Kind::Scalar;
                pp.name   = std::string{P::field_name.sv()};
                pp.scalar = to_scalar_pattern<typename graph_wiring_detail::scalar_param_schema<P>::type>();
            }
            return pp;
        }

        /**
         * Candidate param order: ``[prefix… , keyword-only… , variadic?]`` —
         * the variadic stored LAST so the matcher's tail logic is uniform;
         * keyword-only scalars (declared after ``VarIn`` in compose) sit
         * between prefix and tail and are validated at declaration.
         */
        template <typename Impl>
        [[nodiscard]] std::vector<ParamPattern> build_graph_params()
        {
            using layout = graph_param_layout<Impl>;
            using params_tuple = typename StaticGraphSignature<Impl>::param_types;

            // Declaration validation: after VarIn only Scalar params (keyword-
            // only) and an optional trailing VarKwIn are allowed.
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                (
                    [&] {
                        using P = std::tuple_element_t<I, params_tuple>;
                        if constexpr (operator_dispatch_detail::is_var_kw_in<P>::value)
                        {
                            static_assert(I + 1 == layout::total,
                                          "VarKwIn must be the last compose parameter");
                        }
                        else if constexpr (operator_dispatch_detail::is_var_in<P>::value)
                        {
                            static_assert(I == layout::variadic_index,
                                          "only one VarIn compose parameter is allowed");
                        }
                        else if constexpr (layout::variadic && I > layout::variadic_index &&
                                           I < layout::pattern_total)
                        {
                            static_assert(static_node_detail::is_scalar_selector<P>::value ||
                                              static_node_detail::is_type_arg_selector<P>::value,
                                          "parameters after VarIn must be keyword-only Scalar<\"name\", T> or TypeArg");
                        }
                    }(),
                    ...);
            }(std::make_index_sequence<layout::total>{});

            std::vector<ParamPattern> params;
            params.reserve(layout::pattern_total);
            // prefix
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                (params.push_back(build_graph_param<Impl, I>()), ...);
            }(std::make_index_sequence<layout::prefix_count>{});
            // keyword-only (declared after the variadic)
            [&]<std::size_t... J>(std::index_sequence<J...>) {
                (params.push_back(build_graph_param<Impl, layout::variadic_index + 1 + J>()), ...);
            }(std::make_index_sequence<layout::kwonly_count>{});
            // variadic last
            if constexpr (layout::variadic)
            {
                params.push_back(build_graph_param<Impl, layout::variadic_index>());
            }
            return params;
        }

        // Assemble the resolved scalar-configuration bundle from the erased scalar args.
        template <typename Impl, std::size_t I>
        [[nodiscard]] consteval std::size_t normalized_node_arg_index()
        {
            using layout = node_param_layout<Impl>;
            using wire_params = typename layout::params_tuple;
            if constexpr (!layout::has_pack || I < layout::pack_index)
            {
                return call_args_detail::caller_positional_rank<I, wire_params>();
            }
            else if constexpr (I > layout::pack_index)
            {
                return call_args_detail::caller_positional_rank<I, wire_params>() - 1U;
            }
            else { return call_args_detail::npos; }
        }

        template <typename Impl>
        [[nodiscard]] Value assemble_scalars(const ResolutionMap &map, std::span<const WiringArg> args,
                                             const TypeRealizationOptions &options)
        {
            using sig = StaticNodeSignature<Impl>;
            if constexpr (sig::scalar_count() == 0) { return Value{}; }
            else
            {
                using wire_params   = typename sig::wire_param_types;
                const auto binding = value_type_for_wiring(sig::scalar_schema(map), options);
                BundleBuilder bundle{binding};
                [&]<std::size_t... I>(std::index_sequence<I...>) {
                    (
                        [&] {
                            using P = std::tuple_element_t<I, wire_params>;
                            if constexpr (static_node_detail::is_scalar_selector<P>::value)
                            {
                                constexpr std::size_t arg_index = normalized_node_arg_index<Impl, I>();
                                using ST = typename graph_wiring_detail::scalar_param_schema<P>::type;
                                const auto *target = scalar_resolver<ST>::resolve(map);
                                std::optional<Value> coerced =
                                    operator_dispatch_detail::coerce_scalar_value_to_meta(
                                        args[arg_index].scalar_value, target);
                                if (!coerced.has_value())
                                {
                                    throw std::logic_error("operator scalar argument could not be coerced to the "
                                                           "resolved scalar schema");
                                }
                                bundle.set(P::field_name.sv(), std::move(*coerced));
                            }
                        }(),
                        ...);
                }(std::make_index_sequence<std::tuple_size_v<wire_params>>{});
                return bundle.build();
            }
        }

        [[nodiscard]] inline WiringPortRef wire_scalar_const(Wiring &w, const WiringArg &arg,
                                                             const TSValueTypeMetaData *target_schema)
        {
            // A REF-shaped target: the const lifts at the TARGET's value
            // type; the input binding inserts the to-REF adaptation.
            while (target_schema != nullptr && target_schema->kind == TSTypeKind::REF)
            {
                target_schema = target_schema->referenced_ts();
            }
            if (target_schema == nullptr || target_schema->value_schema == nullptr)
            {
                throw std::logic_error("operator auto-const target schema is not resolved");
            }
            const auto *source_schema = arg.scalar_value.schema();
            if (source_schema == nullptr ||
                !auto_const_value_matches(*target_schema, *source_schema))
            {
                throw std::logic_error(
                    "operator scalar argument schema does not match the target time-series value");
            }

            const Value *lifted_value = &arg.scalar_value;
            std::optional<Value> widened_value;
            if (!current_value_schema_compatible(*target_schema, *source_schema))
            {
                widened_value = coerce_scalar_value_to_meta(
                    arg.scalar_value, target_schema->value_schema);
                if (!widened_value.has_value())
                {
                    throw std::logic_error(
                        "operator scalar argument could not be widened to the target time-series value");
                }
                lifted_value = &*widened_value;
            }

            ResolutionMap map;
            map.bind_scalar("T", lifted_value->schema());
            map.bind_ts("S", target_schema);

            const auto binding = value_type_for_wiring(
                StaticNodeSignature<operator_auto_const>::scalar_schema(map), w.realization_options());
            BundleBuilder bundle{binding};
            bundle.set("value", lifted_value->view());

            NodeBuilder builder;
            builder.implementation<operator_auto_const>(map);
            return w.add_node(std::type_index(typeid(operator_auto_const)), std::move(builder),
                              std::span<const WiringPortRef>{}, bundle.build());
        }

        template <typename Schema>
        [[nodiscard]] WiringPortRef wiring_input_ref(Wiring &w, const ResolutionMap &map, const WiringArg &arg)
        {
            const TSValueTypeMetaData *expected = ts_resolver<Schema>::resolve(map);
            if (arg.kind == WiringArg::Kind::TimeSeries)
            {
                // A schema-less time-series argument is the None default: an
                // unwired (null-source) input at the resolved schema.
                if (arg.port.schema == nullptr) { return WiringPortRef::null_source(expected); }
                if (!graph_wiring_detail::input_accepts_output_schema(expected, arg.port.schema))
                {
                    throw std::logic_error("operator selected overload input schema does not match");
                }
                return graph_wiring_detail::adapt_source_for_input(w, expected, arg.port);
            }
            return wire_scalar_const(w, arg, expected);
        }

        template <typename Impl>
        [[nodiscard]] std::vector<WiringPortRef> collect_node_inputs(Wiring &w,
                                                                     ResolutionMap &map,
                                                                     std::span<const WiringArg> args,
                                                                     std::span<const std::pair<std::string, WiringPortRef>> kwargs)
        {
            using sig         = StaticNodeSignature<Impl>;
            using wire_params = typename sig::wire_param_types;
            using layout      = node_param_layout<Impl>;
            std::vector<WiringPortRef> inputs;
            inputs.reserve(sig::input_count());
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                (
                    [&] {
                        using P = std::tuple_element_t<I, wire_params>;
                        if constexpr (static_node_detail::is_input_selector<P>::value)
                        {
                            using schema = typename graph_wiring_detail::in_param_schema<P>::type;
                            if constexpr (call_args_detail::auto_context_param_v<P>)
                            {
                                const auto *expected = ts_resolver<schema>::resolve(map);
                                WiringPortRef ref = graph_wiring_detail::resolve_context_source(
                                    w, P::field_name.sv());
                                if (!graph_wiring_detail::input_accepts_output_schema(expected, ref.schema))
                                {
                                    throw std::logic_error(
                                        "operator context '" + std::string{P::field_name.sv()} +
                                        "' schema does not match the selected overload input");
                                }
                                inputs.push_back(graph_wiring_detail::adapt_source_for_input(
                                    w, expected, std::move(ref)));
                            }
                            else if constexpr (layout::has_pack && I == layout::pack_index)
                            {
                                constexpr std::size_t tail_start = layout::prefix_count + layout::kwonly_count;
                                if constexpr (layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsl)
                                {
                                    using pack_schema = typename graph_wiring_detail::in_param_schema<P>::type;
                                    using element_schema = typename node_pack_schema<pack_schema>::element;
                                    map.bind_size("args_len", args.size() - tail_start);
                                    std::vector<WiringPortRef> children;
                                    children.reserve(args.size() - tail_start);
                                    for (std::size_t index = tail_start; index < args.size(); ++index)
                                    {
                                        children.push_back(wiring_input_ref<element_schema>(w, map, args[index]));
                                    }
                                    const auto *expected = ts_resolver<pack_schema>::resolve(map);
                                    const auto *aggregate = unify_dereference(expected);
                                    WiringPortRef source = children.empty()
                                                               ? WiringPortRef::null_source(aggregate)
                                                               : WiringPortRef::structural_source(aggregate, std::move(children));
                                    inputs.push_back(graph_wiring_detail::adapt_source_for_input(w, expected, std::move(source)));
                                }
                                else
                                {
                                    using pack_schema = typename graph_wiring_detail::in_param_schema<P>::type;
                                    std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
                                    std::vector<WiringPortRef> children;
                                    fields.reserve(args.size() - tail_start + kwargs.size());
                                    children.reserve(fields.capacity());
                                    auto append = [&](std::string name, WiringPortRef child) {
                                        if (std::ranges::any_of(fields, [&](const auto &field) { return field.first == name; }))
                                        {
                                            throw std::invalid_argument("operator collection pack contains duplicate field '" +
                                                                        name + "'");
                                        }
                                        fields.emplace_back(std::move(name), child.schema);
                                        children.push_back(std::move(child));
                                    };
                                    for (std::size_t index = tail_start; index < args.size(); ++index)
                                    {
                                        WiringPortRef child;
                                        if (args[index].kind == WiringArg::Kind::TimeSeries) { child = args[index].port; }
                                        else
                                        {
                                            const auto *value_schema = args[index].scalar_value.schema();
                                            if (value_schema == nullptr)
                                            {
                                                throw std::logic_error(
                                                    "operator collection pack cannot infer a scalar child schema");
                                            }
                                            child = wire_scalar_const(w, args[index],
                                                                      TypeRegistry::instance().ts(value_schema));
                                        }
                                        append("_" + std::to_string(index - tail_start + 1U), std::move(child));
                                    }
                                    for (const auto &[name, child] : kwargs) { append(name, child); }
                                    using pack_traits = node_pack_schema<pack_schema>;
                                    if constexpr (pack_traits::constrained) {
                                        const TypePattern pattern = to_pattern<typename pack_traits::aggregate>();
                                        std::vector<std::pair<std::string, const TSValueTypeMetaData *>> ordered_fields;
                                        std::vector<WiringPortRef>                                       ordered_children;
                                        ordered_fields.reserve(fields.size());
                                        ordered_children.reserve(children.size());
                                        for (const std::string &expected_name : pattern.field_names) {
                                            const auto it = std::ranges::find(
                                                fields, expected_name, &std::pair<std::string, const TSValueTypeMetaData *>::first);
                                            if (it == fields.end()) {
                                                throw std::logic_error("selected typed node pack is missing a declared field");
                                            }
                                            const std::size_t index = static_cast<std::size_t>(it - fields.begin());
                                            ordered_fields.push_back(*it);
                                            ordered_children.push_back(std::move(children[index]));
                                        }
                                        fields   = std::move(ordered_fields);
                                        children = std::move(ordered_children);
                                    }
                                    const auto *aggregate = TypeRegistry::instance().un_named_tsb(fields);
                                    ts_unifier<pack_schema>::unify(aggregate, map, MatchMode::Input);
                                    const auto *expected = ts_resolver<pack_schema>::resolve(map);
                                    WiringPortRef source = WiringPortRef::structural_source(aggregate, std::move(children));
                                    inputs.push_back(graph_wiring_detail::adapt_source_for_input(w, expected, std::move(source)));
                                }
                            }
                            else
                            {
                                constexpr std::size_t arg_index = normalized_node_arg_index<Impl, I>();
                                inputs.push_back(wiring_input_ref<schema>(w, map, args[arg_index]));
                            }
                        }
                    }(),
                    ...);
            }(std::make_index_sequence<std::tuple_size_v<wire_params>>{});
            return inputs;
        }

        template <typename ScalarParam>
        [[nodiscard]] ScalarParam make_graph_scalar_arg(const ResolutionMap &map, const WiringArg &arg)
        {
            using ST = typename graph_wiring_detail::scalar_param_schema<ScalarParam>::type;
            if constexpr (graph_wiring_detail::is_scalar_var<ST>::value)
            {
                static_cast<void>(map);
                return ScalarParam{arg.scalar_value.view()};
            }
            else
            {
                std::optional<Value> coerced = coerce_scalar_value_to_meta(arg.scalar_value, scalar_resolver<ST>::resolve(map));
                if (!coerced.has_value())
                {
                    throw std::logic_error("operator graph scalar argument could not be coerced");
                }
                const auto *value = coerced->template try_as<typename ScalarParam::value_type>();
                if (value == nullptr)
                {
                    throw std::logic_error("operator graph scalar argument has the wrong concrete type");
                }
                return ScalarParam{*value};
            }
        }

        template <typename PortParam>
        [[nodiscard]] PortParam make_graph_port_arg(Wiring &w, const ResolutionMap &map, const WiringArg &arg)
        {
            using S = typename port_schema<PortParam>::type;
            if constexpr (std::is_void_v<S>)
            {
                if (arg.kind != WiringArg::Kind::TimeSeries)
                {
                    throw std::logic_error("operator graph erased port parameter cannot be auto-const");
                }
                return PortParam{w, arg.port};
            }
            else
            {
                const TSValueTypeMetaData *expected = ts_resolver<S>::resolve(map);
                if (arg.kind == WiringArg::Kind::TimeSeries) {
                    ResolutionMap scratch = map;
                    if (arg.port.schema != nullptr && !input_ts_pattern_match(to_pattern<S>(), arg.port.schema, scratch)) {
                        throw std::logic_error("operator selected overload input schema does not match");
                    }
                    // Shape wildcards such as TSWAny deliberately do not
                    // resolve to one canonical schema. Preserve the concrete
                    // schema selected at this call site when constructing the
                    // typed graph parameter.
                    if (expected == nullptr) { expected = arg.port.schema; }
                    if (expected == nullptr) { throw std::logic_error("operator selected overload input schema is unresolved"); }
                    if (arg.port.schema == nullptr) { return PortParam{w, WiringPortRef::null_source(expected)}; }
                    return PortParam{w, graph_wiring_detail::adapt_source_for_input(w, expected, arg.port)};
                }
                if (expected == nullptr) { throw std::logic_error("operator selected overload input schema is unresolved"); }
                return PortParam{w, wire_scalar_const(w, arg, expected)};
            }
        }

        template <typename Param>
        [[nodiscard]] auto make_graph_arg(Wiring &w, const ResolutionMap &map, const WiringArg &arg)
        {
            if constexpr (is_named_port<Param>::value)
            {
                using S = typename named_port_schema<Param>::type;
                return Param{make_graph_port_arg<Port<S>>(w, map, arg)};
            }
            else if constexpr (graph_wiring_detail::is_port<Param>::value)
            {
                return make_graph_port_arg<Param>(w, map, arg);
            }
            else if constexpr (static_node_detail::is_type_arg_selector<Param>::value)
            {
                const auto *carrier = arg.scalar_value.template try_as<TypeCarrier>();
                if (carrier == nullptr)
                {
                    throw std::logic_error("operator graph type argument is not a resolved TypeCarrier");
                }
                return Param{*carrier};
            }
            else
            {
                return make_graph_scalar_arg<Param>(map, arg);
            }
        }

        struct RankAccumulator
        {
            int structural{0};
            std::unordered_map<std::string, int> vars{};

            void add_var(std::string key, int rank)
            {
                auto [it, inserted] = vars.emplace(std::move(key), rank);
                if (!inserted && rank < it->second) { it->second = rank; }
            }

            [[nodiscard]] int total() const
            {
                int out = structural;
                for (const auto &[_, rank] : vars) { out += rank; }
                return out;
            }
        };

        inline void collect_ts_rank(const TypePattern &pattern, RankAccumulator &acc, int var_rank);

        inline void collect_scalar_rank(const ScalarPattern &pattern, RankAccumulator &acc, int var_rank)
        {
            switch (pattern.kind)
            {
                case ScalarPattern::Kind::Var:
                    acc.add_var("scalar:" + pattern.name,
                                pattern.constraints.empty() && pattern.bound == nullptr
                                    ? var_rank
                                    : std::max(1, var_rank / 2));
                    break;
                case ScalarPattern::Kind::Concrete:
                    break;
                case ScalarPattern::Kind::SchemaProjection:
                    if (pattern.projected) { collect_ts_rank(*pattern.projected, acc, var_rank); }
                    break;
                case ScalarPattern::Kind::List:
                case ScalarPattern::Kind::UnknownTuple:
                case ScalarPattern::Kind::HomogeneousTuple:
                case ScalarPattern::Kind::FixedTuple:
                case ScalarPattern::Kind::Set:
                case ScalarPattern::Kind::Map:
                case ScalarPattern::Kind::Series:
                case ScalarPattern::Kind::Frame:
                case ScalarPattern::Kind::Array:
                case ScalarPattern::Kind::Bundle:
                    acc.structural += 1;
                    for (const ScalarPattern &child : pattern.children)
                    {
                        collect_scalar_rank(child, acc, std::max(1, var_rank / 2));
                    }
                    if (pattern.kind == ScalarPattern::Kind::Bundle && pattern.schema_var)
                    {
                        acc.add_var("scalar:" + pattern.name, std::max(1, var_rank / 2));
                    }
                    break;
            }
        }

        inline void collect_ts_rank(const TypePattern &pattern, RankAccumulator &acc, int var_rank = 10000)
        {
            // ``var_rank`` decays under structure: ``TSL[~T, ~N]`` is MORE
            // specific than a bare ``~T`` (the container kind is already
            // pinned), so nested type variables cost half.
            const int nested = std::max(1, var_rank / 2);
            switch (pattern.kind)
            {
                case TypePattern::Kind::Var:
                    acc.add_var("ts:" + pattern.name,
                                pattern.constraints.empty() ? var_rank : std::max(1, var_rank / 2));
                    break;
                case TypePattern::Kind::Concrete:
                case TypePattern::Kind::Signal:
                    break;
                case TypePattern::Kind::TS:
                case TypePattern::Kind::TSS:
                case TypePattern::Kind::TSW:
                    acc.structural += 1;
                    collect_scalar_rank(pattern.scalar, acc, 100);
                    break;
                case TypePattern::Kind::TSL:
                    acc.structural += 1;
                    collect_ts_rank(pattern.children[0], acc, nested);
                    break;
                case TypePattern::Kind::TSD:
                    acc.structural += 1;
                    collect_scalar_rank(pattern.scalar, acc, 100);
                    collect_ts_rank(pattern.children[0], acc, nested);
                    break;
                case TypePattern::Kind::TSB:
                    if (pattern.schema_var)
                    {
                        acc.structural += 1;
                        acc.add_var("ts:" + pattern.name, nested);
                        break;
                    }
                    acc.structural += 1;
                    for (const TypePattern &child : pattern.children) { collect_ts_rank(child, acc, nested); }
                    break;
                case TypePattern::Kind::REF:
                    collect_ts_rank(pattern.children[0], acc, var_rank);
                    break;
            }
        }

        /** A type argument ranks by its carried pattern: ``type[TS[int]]`` beats
            ``type[TS[SCALAR]]``; a size variable costs one point. The carried
            pattern's variables are priced in their own key space: a variable
            the inputs already price (``TS[Frame[SCHEMA]]``) must not be
            cheapened by ``type[SCHEMA]`` re-mentioning it at a scalar's
            weight, or the generic ``TS[SCHEMA]`` overload would outrank the
            frame one (the accumulator keeps the minimum per key). */
        inline void collect_param_rank(const ParamPattern &param, RankAccumulator &acc)
        {
            switch (param.kind)
            {
                case ParamPattern::Kind::Input: collect_ts_rank(param.ts, acc); break;
                case ParamPattern::Kind::Scalar: collect_scalar_rank(param.scalar, acc, 1); break;
                case ParamPattern::Kind::TypeArg:
                {
                    RankAccumulator carried;
                    switch (param.carrier)
                    {
                        case ResolutionKind::TimeSeries: collect_ts_rank(param.ts, carried); break;
                        case ResolutionKind::Scalar: collect_scalar_rank(param.scalar, carried, 1); break;
                        default:
                            if (param.ts.size_var) { carried.add_var("size:" + param.ts.size_name, 1); }
                            break;
                    }
                    acc.structural += carried.structural;
                    for (const auto &[key, rank] : carried.vars) { acc.add_var("typearg:" + key, rank); }
                    break;
                }
            }
        }

        [[nodiscard]] inline int param_pattern_rank(const ParamPattern &param)
        {
            RankAccumulator acc;
            collect_param_rank(param, acc);
            return acc.total();
        }

        [[nodiscard]] inline int operator_rank(const std::vector<ParamPattern> &params,
                                               bool skip_variadic_tail = false)
        {
            RankAccumulator   acc;
            const std::size_t count = skip_variadic_tail && !params.empty() ? params.size() - 1 : params.size();
            for (std::size_t i = 0; i < count; ++i) { collect_param_rank(params[i], acc); }
            return acc.total();
        }

        template <typename Impl>
        [[nodiscard]] std::string render_label(const std::vector<ParamPattern> &params, const OperatorImpl &impl)
        {
            std::string out;
            if constexpr (static_node_detail::has_name<Impl>) { out = std::string{Impl::name}; }
            else { out = "<operator-impl>"; }
            out += "(";
            for (std::size_t i = 0; i < params.size(); ++i)
            {
                if (i != 0) { out += ", "; }
                if (impl.variadic && i + 1 == params.size()) { out += "*"; }
                switch (params[i].kind)
                {
                    case ParamPattern::Kind::Input: out += ts_pattern_to_string(params[i].ts); break;
                    case ParamPattern::Kind::Scalar: out += scalar_pattern_to_string(params[i].scalar); break;
                    case ParamPattern::Kind::TypeArg: out += "type[" + type_arg_pattern_to_string(params[i]) + "]"; break;
                }
                if (params[i].has_default()) { out += "=…"; }
            }
            if (impl.has_kwargs)
            {
                if (!params.empty()) { out += ", "; }
                out += "**kwargs";
                if (impl.has_kwargs_pattern)
                {
                    out += ": " + ts_pattern_to_string(impl.kwargs_pattern);
                }
            }
            out += ")";
            if (impl.has_output) { out += " -> " + ts_pattern_to_string(impl.output); }
            return out;
        }

        template <fixed_string Name, typename Schema>
        [[nodiscard]] const TSValueTypeMetaData *var_in_element_schema(const VarIn<Name, Schema> &tail)
        {
            if constexpr (schema_descriptor<Schema>::is_concrete())
            {
                return schema_descriptor<Schema>::ts_meta();
            }
            else
            {
                const TSValueTypeMetaData *element = tail[0].schema;
                if (element == nullptr)
                {
                    throw std::logic_error("operator VarIn-to-TSL conversion cannot infer an element schema");
                }
                for (const WiringPortRef &port : tail)
                {
                    if (port.schema == nullptr || !time_series_schema_equivalent(element, port.schema))
                    {
                        throw std::logic_error(
                            "operator VarIn-to-TSL conversion requires homogeneous tail input schemas");
                    }
                }
                return element;
            }
        }

        template <fixed_string Name, typename Schema>
        [[nodiscard]] WiringArg make_var_in_tsl_wiring_arg(const VarIn<Name, Schema> &tail)
        {
            if (tail.empty())
            {
                throw std::invalid_argument("operator VarIn-to-TSL conversion requires at least one input");
            }

            const TSValueTypeMetaData *element = var_in_element_schema(tail);
            std::vector<WiringPortRef> children;
            children.reserve(tail.size());
            for (const WiringPortRef &port : tail)
            {
                if (!graph_wiring_detail::input_accepts_output_schema(element, port.schema))
                {
                    throw std::logic_error(
                        "operator VarIn-to-TSL conversion input schema does not match the element schema");
                }
                children.push_back(port);
            }

            WiringArg result;
            result.kind               = WiringArg::Kind::TimeSeries;
            result.from_variadic_tail = true;
            result.port =
                WiringPortRef::structural_source(TypeRegistry::instance().tsl(element, tail.size()),
                                                 std::move(children));
            return result;
        }

        // Erase one wiring argument (a Port, VarIn tail, or scalar value) to a WiringArg.
        template <typename A>
        [[nodiscard]] WiringArg make_wiring_arg(const A &arg)
        {
            using AA = std::remove_cvref_t<A>;
            if constexpr (is_named_arg<AA>::value)
            {
                WiringArg result = make_wiring_arg(arg.value);
                result.name      = std::string{arg.name};
                return result;
            }
            else
            {
                WiringArg result;
                if constexpr (graph_wiring_detail::is_port<AA>::value)
                {
                    result.kind = WiringArg::Kind::TimeSeries;
                    result.port = arg.erased();
                }
                else if constexpr (is_var_in<AA>::value)
                {
                    result = make_var_in_tsl_wiring_arg(arg);
                }
                else
                {
                    result.kind        = WiringArg::Kind::Scalar;
                    if constexpr (!static_node_detail::is_scalar_selector<AA>::value &&
                                  !std::is_same_v<AA, Value> &&
                                  std::is_convertible_v<AA, WiredFn>)
                    {
                        result.scalar_meta  = scalar_descriptor<WiredFn>::value_meta();
                        result.scalar_value = Value{static_cast<WiredFn>(arg)};
                    }
                    else if constexpr (std::is_pointer_v<AA> &&
                                       std::is_convertible_v<AA, const TSValueTypeMetaData *>)
                    {
                        // A schema pointer is a type argument (RFC 0033).
                        result.scalar_meta  = scalar_descriptor<TypeCarrier>::value_meta();
                        result.scalar_value = Value{TypeCarrier::of_ts(arg)};
                    }
                    else if constexpr (std::is_pointer_v<AA> &&
                                       std::is_convertible_v<AA, const ValueTypeMetaData *>)
                    {
                        result.scalar_meta  = scalar_descriptor<TypeCarrier>::value_meta();
                        result.scalar_value = Value{TypeCarrier::of_scalar(arg)};
                    }
                    else if constexpr (static_node_detail::is_scalar_selector<AA>::value)
                    {
                        result.scalar_meta = graph_wiring_detail::scalar_argument_meta(arg);
                        using V = typename graph_wiring_detail::arg_value_type<AA>::type;
                        if constexpr (std::is_same_v<V, Value>) { result.scalar_value = arg.value(); }
                        else { result.scalar_value = Value{arg.value()}; }
                    }
                    else if constexpr (std::is_same_v<AA, Value>)
                    {
                        result.scalar_meta  = graph_wiring_detail::scalar_argument_meta(arg);
                        result.scalar_value = arg;
                    }
                    else
                    {
                        result.scalar_meta  = graph_wiring_detail::scalar_argument_meta(arg);
                        result.scalar_value = Value{arg};
                    }
                }
                return result;
            }
        }
    }  // namespace operator_dispatch_detail

    namespace operator_dispatch_detail
    {
        template <typename T>
        concept has_param_defaults = requires { T::defaults(); };

        /**
         * Apply the impl's ``defaults()`` hook onto the named parameters.
         * Two shapes are accepted — the operator-registry form
         * ``std::vector<std::pair<std::string_view, Value>>`` and the TYPED
         * form ``std::tuple{arg<"name">(value)...}`` shared with the
         * ``wire<T>`` call path (call_args.h) — so one ``defaults()`` serves
         * an impl that is both registry-registered and typed-wired. Defaults
         * are ordinary values: pattern-checked like passed arguments when
         * materialised.
         */
        inline void apply_one_param_default(OperatorImpl &impl, std::string_view param_name, Value value)
        {
            auto it = std::find_if(impl.params.begin(), impl.params.end(),
                                   [&](const ParamPattern &p) { return p.name == param_name; });
            if (it == impl.params.end())
            {
                throw std::logic_error("operator default names a parameter that does not exist");
            }
            if (!value.has_value() && it->kind != ParamPattern::Kind::Input)
            {
                // An EMPTY default is Python's None and is only meaningful
                // for a time-series parameter (it becomes a null source — an
                // unwired input).
                throw std::logic_error("operator scalar default value must not be empty");
            }
            if (it->kind == ParamPattern::Kind::TypeArg &&
                value.schema() != scalar_descriptor<TypeCarrier>::value_meta())
            {
                throw std::logic_error("operator type-argument default must be a TypeCarrier");
            }
            it->default_value = std::move(value);
        }

        template <typename Impl>
        void apply_param_defaults(OperatorImpl &impl)
        {
            if constexpr (has_param_defaults<Impl>)
            {
                using defaults_type = std::remove_cvref_t<decltype(Impl::defaults())>;
                if constexpr (requires { std::tuple_size<defaults_type>::value; })
                {
                    std::apply(
                        [&](const auto &...entries) {
                            (
                                [&] {
                                    if constexpr (std::is_same_v<std::remove_cvref_t<decltype(entries.value)>,
                                                                 TypeCarrier>)
                                    {
                                        static_cast<void>(scalar_descriptor<TypeCarrier>::value_meta());
                                    }
                                    apply_one_param_default(impl, entries.name, Value{entries.value});
                                }(),
                                ...);
                        },
                        Impl::defaults());
                }
                else
                {
                    for (auto &[param_name, value] : Impl::defaults())
                    {
                        apply_one_param_default(impl, param_name, std::move(value));
                    }
                }
            }
        }

        template <typename Impl>
        void apply_common_operator_hooks(OperatorImpl &impl)
        {
            if constexpr (has_resolve_default_types_with_context<Impl>)
            {
                impl.default_resolver = [](ResolutionMap &m, OperatorCallContext c) {
                    Impl::resolve_default_types(m, c);
                };
            }
            else if constexpr (graph_wiring_detail::has_resolve_default_types<Impl>)
            {
                impl.default_resolver = [](ResolutionMap &m, OperatorCallContext) {
                    Impl::resolve_default_types(m);
                };
            }
            if constexpr (has_const_eval<Impl>)
            {
                impl.const_kernel = [](const TSValueTypeMetaData *resolved_output, OperatorCallContext c) {
                    return Impl::const_eval(resolved_output, c);
                };
            }
            if constexpr (has_requires_with_context<Impl>)
            {
                impl.requires_predicate = [](const ResolutionMap &m, OperatorCallContext c) {
                    return Impl::requires_(m, c);
                };
            }
            else if constexpr (has_requires<Impl>)
            {
                impl.requires_predicate = [](const ResolutionMap &m, OperatorCallContext) {
                    return Impl::requires_(m);
                };
            }
        }
    }  // namespace operator_dispatch_detail

    namespace operator_dispatch_detail
    {
        template <typename T>
        concept lifted_operator_impl = requires(Wiring &w, std::span<const WiringPortRef> args) {
            { T::lifted_kernel() } -> std::same_as<const LiftedKernel *>;
            { T::wire_lifted(w, args) } -> std::same_as<WiringPortRef>;
        };

        [[nodiscard]] inline std::string render_lifted_label(std::string_view name,
                                                             const std::vector<ParamPattern> &params,
                                                             const OperatorImpl &impl)
        {
            std::string out{name};
            out += "(";
            for (std::size_t i = 0; i < params.size(); ++i)
            {
                if (i != 0) { out += ", "; }
                out += ts_pattern_to_string(params[i].ts);
            }
            out += ")";
            if (impl.has_output) { out += " -> " + ts_pattern_to_string(impl.output); }
            return out;
        }

        template <typename Impl>
        [[nodiscard]] OperatorImpl make_lifted_operator_impl(std::string name)
        {
            const LiftedKernel *kernel = Impl::lifted_kernel();
            if (kernel == nullptr || !kernel->valid())
            {
                throw std::logic_error("lifted operator overload requires a valid LiftedKernel");
            }

            OperatorImpl impl;
            impl.name          = std::move(name);
            impl.source        = OperatorImpl::Source::Cpp;
            impl.has_output    = true;
            impl.output        = TypePattern::concrete(kernel->output_schema());
            impl.lifted_kernel = kernel;

            const auto names = kernel->param_names();
            impl.params.reserve(kernel->arity);
            for (std::size_t i = 0; i < kernel->arity; ++i)
            {
                ParamPattern pp;
                pp.kind = ParamPattern::Kind::Input;
                if (i < names.size()) { pp.name = std::string{names[i]}; }
                pp.ts = TypePattern::concrete(kernel->input_schema(i));
                impl.params.push_back(std::move(pp));
            }

            impl.rank  = operator_rank(impl.params);
            impl.label = render_lifted_label(impl.name, impl.params, impl);

            impl.wire = [kernel](Wiring &w, const ResolutionMap &, std::span<const WiringArg> args,
                                 std::span<const std::pair<std::string, WiringPortRef>>) -> OperatorWireResult {
                std::vector<WiringPortRef> inputs;
                inputs.reserve(args.size());
                for (std::size_t i = 0; i < args.size(); ++i)
                {
                    const TSValueTypeMetaData *expected = kernel->input_schema(i);
                    if (args[i].kind == WiringArg::Kind::TimeSeries)
                    {
                        if (args[i].port.schema == nullptr)
                        {
                            throw std::logic_error("lifted operator overload input cannot be an unwired default");
                        }
                        inputs.push_back(args[i].port);
                    }
                    else
                    {
                        inputs.push_back(wire_scalar_const(w, args[i], expected));
                    }
                }
                WiringPortRef out = Impl::wire_lifted(w, std::span<const WiringPortRef>{inputs.data(), inputs.size()});
                return OperatorWireResult{true, Port<void>{w, std::move(out)}};
            };
            return impl;
        }
    }  // namespace operator_dispatch_detail

    /** Reflect a C++ static-node implementation ``Impl`` into an operator candidate named ``name``. */
    template <typename Impl, OperatorNodePack Pack = OperatorNodePack::Infer, OperatorPackCardinality Cardinality = {}>
    [[nodiscard]] OperatorImpl make_operator_impl(std::string name) {
        using sig = StaticNodeSignature<Impl>;
        static_assert(std::is_empty_v<Impl>, "operator implementations must be stateless static nodes");

        OperatorImpl impl;
        impl.name   = std::move(name);
        impl.source = OperatorImpl::Source::Cpp;
        impl.params = operator_dispatch_detail::build_node_params<Impl>();

        using layout = operator_dispatch_detail::node_param_layout<Impl>;
        // collect_node_inputs resolves each context input and the whole pack
        // and adapts a source to it, whatever the call supplies.
        [&]<std::size_t... I>(std::index_sequence<I...>) {
            (
                [&] {
                    using P = std::tuple_element_t<I, typename layout::params_tuple>;
                    if constexpr (static_node_detail::is_input_selector<P>::value)
                    {
                        if constexpr (call_args_detail::auto_context_param_v<P> ||
                                      (layout::has_pack && I == layout::pack_index))
                        {
                            using schema = typename graph_wiring_detail::in_param_schema<P>::type;
                            impl.bound_target_resolvers.push_back(&ts_resolver<schema>::resolve);
                        }
                    }
                }(),
                ...);
        }(std::make_index_sequence<layout::total>{});
        static_assert(Cardinality.valid(), "operator pack cardinality has its maximum below its minimum");
        impl.variadic = layout::has_pack;
        impl.homogeneous_variadic =
            layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsl;
        // An Args<> pack wires each scalar through wiring_input_ref at the
        // resolved element schema; a Kwargs<> pack lifts it at its own.
        impl.variadic_scalars_lift_at_declared_schema = impl.homogeneous_variadic;
        impl.has_kwargs = layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsb;
        impl.positional_params = layout::has_pack ? layout::prefix_count : impl.params.size();
        if constexpr (layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsb) {
            using wire_params = typename layout::params_tuple;
            using pack_param  = std::tuple_element_t<layout::pack_index, wire_params>;
            using pack_schema = typename graph_wiring_detail::in_param_schema<pack_param>::type;
            using pack_traits = operator_dispatch_detail::node_pack_schema<pack_schema>;
            if constexpr (pack_traits::constrained) {
                impl.has_node_pack_pattern = true;
                impl.node_pack_pattern     = to_pattern<typename pack_traits::aggregate>();
            }
        }
        if constexpr (Pack == OperatorNodePack::PositionalOnly)
        {
            static_assert(layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsb,
                          "PositionalOnly requires a Kwargs<> node input");
            impl.has_kwargs = false;
            impl.positional_pack_cardinality = Cardinality;
        }
        else if constexpr (Pack == OperatorNodePack::KeywordOnly)
        {
            static_assert(layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsb,
                          "KeywordOnly requires a Kwargs<> node input");
            impl.variadic = false;
            impl.params.pop_back();
            impl.keyword_pack_cardinality = Cardinality;
        } else if constexpr (layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsl) {
            impl.positional_pack_cardinality = Cardinality;
        } else if constexpr (layout::pack_kind == graph_wiring_detail::node_collection_pack_kind::tsb) {
            static_assert(Cardinality == OperatorPackCardinality{},
                          "a Kwargs<> node accepting both call styles needs an explicit pack mode before cardinality");
        } else {
            static_assert(Cardinality == OperatorPackCardinality{}, "operator pack cardinality requires an aggregate pack input");
        }

        if constexpr (sig::has_output())
        {
            impl.has_output = true;
            impl.output     = to_pattern<typename sig::output_schema_type>();
        }

        operator_dispatch_detail::apply_param_defaults<Impl>(impl);
        impl.rank  = operator_dispatch_detail::operator_rank(impl.params, impl.variadic);
        impl.label = operator_dispatch_detail::render_label<Impl>(impl.params, impl);
        operator_dispatch_detail::apply_common_operator_hooks<Impl>(impl);

        const std::string operator_name = impl.name;
        impl.wire = [operator_name](Wiring &w, const ResolutionMap &map, std::span<const WiringArg> args,
                                    std::span<const std::pair<std::string, WiringPortRef>> kwargs) -> OperatorWireResult {
            ResolutionMap resolved = map;
            std::vector<WiringPortRef> inputs =
                operator_dispatch_detail::collect_node_inputs<Impl>(w, resolved, args, kwargs);
            NodeBuilder builder;
            builder.template implementation<Impl>(resolved);
            w.apply_pending_node_label(operator_name, builder);
            Value scalars = operator_dispatch_detail::assemble_scalars<Impl>(resolved, args, w.realization_options());
            builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
                builder.type().schema() != nullptr ? builder.type().schema()->input_schema : nullptr,
                std::span<const WiringPortRef>{inputs.data(), inputs.size()}));
            WiringPortRef out = w.add_node(std::type_index(typeid(Impl)), std::move(builder), inputs, std::move(scalars));
            if constexpr (sig::has_output()) { return OperatorWireResult{true, Port<void>{w, std::move(out)}}; }
            else { return OperatorWireResult{false, Port<void>{w, std::move(out)}}; }
        };
        return impl;
    }

    /** Reflect a C++ sub-graph implementation ``Impl`` into an operator candidate named ``name``. */
    template <typename Impl, OperatorPackCardinality PositionalCardinality = {}, OperatorPackCardinality KeywordCardinality = {}>
    [[nodiscard]] OperatorImpl make_operator_graph_impl(std::string name) {
        using sig = StaticGraphSignature<Impl>;
        static_assert(std::is_empty_v<Impl>, "operator graph implementations must be stateless graph structs");

        OperatorImpl impl;
        impl.name   = std::move(name);
        impl.source = OperatorImpl::Source::Cpp;
        impl.params = operator_dispatch_detail::build_graph_params<Impl>();

        using layout = operator_dispatch_detail::graph_param_layout<Impl>;
        static_assert(PositionalCardinality.valid(), "positional pack cardinality has its maximum below its minimum");
        static_assert(KeywordCardinality.valid(), "keyword pack cardinality has its maximum below its minimum");
        static_assert(layout::variadic || PositionalCardinality == OperatorPackCardinality{},
                      "positional pack cardinality requires a VarIn graph parameter");
        static_assert(layout::kwargs_count != 0 || KeywordCardinality == OperatorPackCardinality{},
                      "keyword pack cardinality requires a KwargsIn graph parameter");
        impl.has_kwargs        = layout::kwargs_count != 0;
        if constexpr (layout::kwargs_count != 0)
        {
            using params_tuple = typename StaticGraphSignature<Impl>::param_types;
            using kw_param =
                std::tuple_element_t<std::tuple_size_v<params_tuple> - 1, params_tuple>;
            using pack_schema = typename kw_param::pack_schema;
            if constexpr (!std::is_void_v<pack_schema>)
            {
                impl.has_kwargs_pattern = true;
                impl.kwargs_pattern     = to_pattern<pack_schema>();
            }
        }
        impl.variadic                    = layout::variadic;
        if constexpr (layout::variadic)
        {
            // The compose wiring lifts a tail scalar at a concrete VarIn
            // schema, and at the scalar's own schema otherwise.
            using tail_param = std::tuple_element_t<layout::variadic_index, typename sig::param_types>;
            impl.variadic_scalars_lift_at_declared_schema =
                schema_descriptor<typename tail_param::schema_type>::is_concrete();
        }
        impl.positional_pack_cardinality = PositionalCardinality;
        impl.keyword_pack_cardinality    = KeywordCardinality;
        impl.positional_params = layout::prefix_count + (layout::variadic ? 0 : layout::kwonly_count);

        using output_type = typename sig::output_type;
        using clean_output_type = std::remove_cvref_t<output_type>;
        if constexpr (operator_dispatch_detail::is_output_port<clean_output_type>::value ||
                      operator_dispatch_detail::is_output_ref<clean_output_type>::value)
        {
            impl.has_output = true;
            using out_schema = typename operator_dispatch_detail::output_port_schema<clean_output_type>::type;
            if constexpr (!std::is_void_v<out_schema>)
            {
                impl.output = to_pattern<out_schema>();
            }
            else
            {
                impl.output = TypePattern::var("__out__");
            }
        }

        operator_dispatch_detail::apply_param_defaults<Impl>(impl);
        impl.rank  = operator_dispatch_detail::operator_rank(impl.params, impl.variadic);
        impl.label = operator_dispatch_detail::render_label<Impl>(impl.params, impl);
        operator_dispatch_detail::apply_common_operator_hooks<Impl>(impl);

        impl.wire = [](Wiring &w, const ResolutionMap &map, std::span<const WiringArg> args,
                       [[maybe_unused]] std::span<const std::pair<std::string, WiringPortRef>> kwargs)
            -> OperatorWireResult {
            using params_tuple = typename sig::param_types;
            using lay          = operator_dispatch_detail::graph_param_layout<Impl>;

            // Normalized args layout: [prefix…, keyword-only…, variadic tail…]
            // (the candidate's param order). Compose order interleaves the
            // VarIn between prefix and keyword-only — map positions back.
            auto compose = [&]() -> OperatorWireResult {
                return [&]<std::size_t... I, std::size_t... J>(std::index_sequence<I...>,
                                                              std::index_sequence<J...>) -> OperatorWireResult {
                auto invoke = [&](auto &&...rest) -> OperatorWireResult {
                    if constexpr (operator_dispatch_detail::compose_is_noreturn<Impl>())
                    {
                        Impl::compose(w,
                                      operator_dispatch_detail::make_graph_arg<std::tuple_element_t<I, params_tuple>>(
                                          w, map, args[I])...,
                                      std::forward<decltype(rest)>(rest)...);
                    }
                    else if constexpr (std::is_void_v<output_type>)
                    {
                        Impl::compose(w,
                                      operator_dispatch_detail::make_graph_arg<std::tuple_element_t<I, params_tuple>>(
                                          w, map, args[I])...,
                                      std::forward<decltype(rest)>(rest)...);
                        return OperatorWireResult{};
                    }
                    else
                    {
                        auto out =
                            Impl::compose(w,
                                          operator_dispatch_detail::make_graph_arg<std::tuple_element_t<I, params_tuple>>(
                                              w, map, args[I])...,
                                          std::forward<decltype(rest)>(rest)...);
                        return OperatorWireResult{true,
                                                  operator_dispatch_detail::erased_graph_output(w, std::move(out))};
                    }
                };

                auto invoke_kwonly_then_kwargs = [&](auto &&...rest) -> OperatorWireResult {
                    auto with_kwonly = [&](auto &&...tail_args) -> OperatorWireResult {
                        if constexpr (lay::kwargs_count != 0)
                        {
                            using KW = std::tuple_element_t<lay::total - 1, params_tuple>;
                            KW collected{};
                            if constexpr (std::is_void_v<typename KW::pack_schema>)
                            {
                                // An UNTYPED collector declares no schema, so
                                // nothing in it could ask for a reference: a
                                // consumer of bare **kwargs wants the values.
                                collected.ports.reserve(kwargs.size());
                                for (const auto &entry : kwargs)
                                {
                                    auto value          = entry;
                                    value.second.schema = TypeRegistry::instance().dereference(value.second.schema);
                                    collected.ports.push_back(std::move(value));
                                }
                            }
                            else
                            {
                                // A TYPED collector's pack schema is the
                                // declaration, and dispatch has already matched
                                // it against the supplied schemas. Rewriting the
                                // ports here would violate it — a REF field in
                                // the pack would be silently stripped, leaving
                                // output resolution describing a reference the
                                // implementation never receives.
                                collected.ports.assign(kwargs.begin(), kwargs.end());
                            }
                            return invoke(std::forward<decltype(tail_args)>(tail_args)..., std::move(collected));
                        }
                        else { return invoke(std::forward<decltype(tail_args)>(tail_args)...); }
                    };
                    return with_kwonly(
                        std::forward<decltype(rest)>(rest)...,
                        operator_dispatch_detail::make_graph_arg<
                            std::tuple_element_t<lay::variadic_index + 1 + J, params_tuple>>(
                            w, map, args[lay::prefix_count + J])...);
                };

                if constexpr (lay::variadic)
                {
                    constexpr std::size_t tail_start = lay::prefix_count + lay::kwonly_count;
                    using V = std::tuple_element_t<lay::variadic_index, params_tuple>;
                    V tail{};
                    tail.ports.reserve(args.size() - tail_start);
                    for (std::size_t i = tail_start; i < args.size(); ++i)
                    {
                        using tail_schema = typename V::schema_type;
                        if (args[i].kind == WiringArg::Kind::TimeSeries)
                        {
                            // The variadic tail is bound HERE for every
                            // operator, so the deref rule belongs here rather
                            // than in each consumer that packs its arguments.
                            tail.ports.push_back(
                                operator_dispatch_detail::value_argument<tail_schema>(
                                    args[i].port));
                            continue;
                        }
                        const TSValueTypeMetaData *target = nullptr;
                        if constexpr (schema_descriptor<tail_schema>::is_concrete())
                        {
                            target = schema_descriptor<tail_schema>::ts_meta();
                        }
                        else if (args[i].scalar_value.schema() != nullptr)
                        {
                            target = TypeRegistry::instance().ts(args[i].scalar_value.schema());
                        }
                        tail.ports.push_back(
                            operator_dispatch_detail::wire_scalar_const(w, args[i], target));
                    }
                    return invoke_kwonly_then_kwargs(std::move(tail));
                }
                else { return invoke_kwonly_then_kwargs(); }
                }(std::make_index_sequence<lay::prefix_count>{},
                  std::make_index_sequence<lay::kwonly_count>{});
            };
            const std::string label = static_node_detail::diagnostic_name<Impl>();
            if (!w.has_wiring_observers())
            {
                const WiringPathScope path{w, label};
                return compose();
            }
            return w.observe(
                WiringScopeEvent{
                    .kind = WiringScopeKind::NestedGraph,
                    .label = label,
                    .signature = label,
                },
                compose);
        };
        return impl;
    }

    namespace operator_dispatch_detail
    {
        /**
         * How a candidate departs from its operator's shape (runtime spec
         * WIR-22, WIR-23): a declared parameter it lacks or declares as
         * another kind, or a declared parameter, type argument or output it
         * widens. Empty when it has the shape.
         */
        template <typename Op>
        [[nodiscard]] std::vector<std::string> candidate_shape_violations(const OperatorImpl &impl)
        {
            std::vector<std::string> out;
            using declared = typename Op::param_types;
            // A declared parameter is found in the candidate by name, else at
            // the same position (a call binds positionally), else not at all.
            // The position never supplies a parameter named after another
            // declared parameter: one candidate parameter cannot satisfy two.
            std::vector<std::string_view> declared_names;
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                (
                    [&] {
                        using P = std::tuple_element_t<I, declared>;
                        if constexpr (requires { P::field_name; }) { declared_names.push_back(P::field_name.sv()); }
                    }(),
                    ...);
            }(std::make_index_sequence<std::tuple_size_v<declared>>{});
            std::size_t position = 0;
            const auto find = [&](std::string_view name, ParamPattern::Kind kind) {
                auto found = std::ranges::find_if(impl.params, [&](const ParamPattern &p) { return p.name == name; });
                if (found == impl.params.end() && position < impl.params.size() &&
                    impl.params[position].kind == kind && !(impl.variadic && position + 1 == impl.params.size()) &&
                    std::ranges::find(declared_names, std::string_view{impl.params[position].name}) == declared_names.end())
                {
                    found = impl.params.begin() + static_cast<std::ptrdiff_t>(position);
                }
                return found;
            };
            // What the candidate puts where the operator names a variable; a
            // repeated variable must get one type throughout (WIR-23).
            PatternVariableUses uses;
            // Declared inputs the candidate's *args takes, bounded by its
            // maximum cardinality.
            std::size_t packed_count = 0;
            // A parameter the operator declares optional (a default in the
            // marker's defaults()) may be absent from a candidate (WIR-22).
            std::vector<std::string> optional;
            if constexpr (requires { Op::defaults(); })
            {
                std::apply([&](const auto &...defaults) { (optional.emplace_back(defaults.name), ...); }, Op::defaults());
            }
            const auto is_optional = [&](const std::string &name) {
                return std::ranges::find(optional, name) != optional.end();
            };
            // A parameter found by the declared name but of another kind cannot
            // take the argument a call supplies under that name (a scalar for a
            // declared input is the exception: it refines, see below).
            const auto kind_name = [](ParamPattern::Kind kind) -> std::string {
                switch (kind)
                {
                    case ParamPattern::Kind::Input: return "a time-series input";
                    case ParamPattern::Kind::Scalar: return "a scalar";
                    case ParamPattern::Kind::TypeArg: return "a type argument";
                }
                return "a parameter";
            };
            const auto of_kind = [&](const auto found, const std::string &name, ParamPattern::Kind kind) {
                if (found->kind == kind) { return true; }
                out.push_back("declares '" + name + "' as " + kind_name(found->kind) + ", the operator as " +
                              kind_name(kind));
                return false;
            };
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                (
                    [&] {
                        using P = std::tuple_element_t<I, declared>;
                        if constexpr (static_node_detail::is_input_selector<P>::value)
                        {
                            const std::string name{P::field_name.sv()};
                            const auto        found = find(name, ParamPattern::Kind::Input);
                            ++position;
                            const TypePattern pattern = to_pattern<typename graph_wiring_detail::in_param_schema<P>::type>();
                            if (found == impl.params.end())
                            {
                                // A candidate's *args accepts a declared input it
                                // does not name, when its element type covers it.
                                const bool packed = impl.variadic && !impl.params.empty() &&
                                                    impl.params.back().kind == ParamPattern::Kind::Input &&
                                                    ts_pattern_covers(pattern, impl.params.back().ts);
                                if (packed)
                                {
                                    ++packed_count;
                                    ts_pattern_variable_uses(pattern, impl.params.back().ts, uses);
                                }
                                if (!packed && !is_optional(name)) { out.push_back("lacks the declared parameter '" + name + "'"); }
                                return;
                            }
                            if (found->kind == ParamPattern::Kind::Scalar)
                            {
                                // A scalar argument lifts to a const source for a
                                // time-series input, so a scalar parameter refines
                                // the declared input when TS[its type] is covered.
                                const TypePattern lifted =
                                    found->scalar.kind == ScalarPattern::Kind::Concrete && found->scalar.meta != nullptr
                                        ? TypePattern::concrete(TypeRegistry::instance().ts(found->scalar.meta))
                                        : TypePattern::ts(found->scalar);
                                if (!ts_pattern_covers(pattern, lifted))
                                {
                                    out.push_back("widens '" + name + "': declared " + ts_pattern_to_string(pattern) +
                                                  ", candidate scalar " + scalar_pattern_to_string(found->scalar));
                                }
                                ts_pattern_variable_uses(pattern, lifted, uses);
                                return;
                            }
                            if (found->kind == ParamPattern::Kind::Input) { ts_pattern_variable_uses(pattern, found->ts, uses); }
                            if (of_kind(found, name, ParamPattern::Kind::Input) && !ts_pattern_covers(pattern, found->ts))
                            {
                                out.push_back("widens '" + name + "': declared " + ts_pattern_to_string(pattern) +
                                              ", candidate " + ts_pattern_to_string(found->ts));
                            }
                        }
                        else if constexpr (static_node_detail::is_scalar_selector<P>::value)
                        {
                            const std::string name{P::field_name.sv()};
                            const auto        found = find(name, ParamPattern::Kind::Scalar);
                            ++position;
                            if (found == impl.params.end())
                            {
                                if (!is_optional(name)) { out.push_back("lacks the declared parameter '" + name + "'"); }
                                return;
                            }
                            const ScalarPattern pattern =
                                to_scalar_pattern<typename graph_wiring_detail::scalar_param_schema<P>::type>();
                            if (found->kind == ParamPattern::Kind::Scalar)
                            {
                                scalar_pattern_variable_uses(pattern, found->scalar, uses);
                            }
                            if (of_kind(found, name, ParamPattern::Kind::Scalar) &&
                                !scalar_pattern_covers(pattern, found->scalar))
                            {
                                out.push_back("widens '" + name + "': declared " + scalar_pattern_to_string(pattern) +
                                              ", candidate " + scalar_pattern_to_string(found->scalar));
                            }
                        }
                        else if constexpr (static_node_detail::is_type_arg_selector<P>::value)
                        {
                            const std::string  name{P::field_name.sv()};
                            const auto         found = find(name, ParamPattern::Kind::TypeArg);
                            ++position;
                            const ParamPattern declared_arg = type_arg_param_pattern<P>(name);
                            if (found == impl.params.end())
                            {
                                // A type argument with a default is optional, as a
                                // defaulted scalar is.
                                if (!is_optional(name) && !declared_arg.has_default())
                                {
                                    out.push_back("lacks the declared parameter '" + name + "'");
                                }
                                return;
                            }
                            if (!of_kind(found, name, ParamPattern::Kind::TypeArg)) { return; }
                            if (found->carrier == declared_arg.carrier)
                            {
                                if (declared_arg.carrier == ResolutionKind::Scalar)
                                {
                                    scalar_pattern_variable_uses(declared_arg.scalar, found->scalar, uses);
                                }
                                else { ts_pattern_variable_uses(declared_arg.ts, found->ts, uses); }
                            }
                            const bool covered =
                                found->carrier == declared_arg.carrier &&
                                (declared_arg.carrier == ResolutionKind::Scalar
                                     ? scalar_pattern_covers(declared_arg.scalar, found->scalar, PatternCoverageMode::TypeCarrier)
                                     : ts_pattern_covers(declared_arg.ts, found->ts, PatternCoverageMode::TypeCarrier));
                            if (!covered)
                            {
                                out.push_back("widens '" + name + "': declared type[" +
                                              type_arg_pattern_to_string(declared_arg) + "], candidate type[" +
                                              type_arg_pattern_to_string(*found) + "]");
                            }
                        }
                    }(),
                    ...);
            }(std::make_index_sequence<std::tuple_size_v<declared>>{});
            if constexpr (Op::has_output && !std::is_void_v<typename Op::output_schema_type>)
            {
                // A candidate without an output (a sink) is selected by calls that
                // do not use one, as map_ over a sink function is.
                const TypePattern pattern = to_pattern<typename Op::output_schema_type>();
                if (impl.has_output)
                {
                    if (!ts_pattern_covers(pattern, impl.output))
                    {
                        out.push_back("widens the output: declared " + ts_pattern_to_string(pattern) + ", candidate " +
                                      ts_pattern_to_string(impl.output));
                    }
                    // An erased output (a bare variable its resolver binds) states
                    // no type, so it takes no part in a repeated variable.
                    if (impl.output.kind != TypePattern::Kind::Var) { ts_pattern_variable_uses(pattern, impl.output, uses); }
                }
            }
            if (const auto maximum = impl.positional_pack_cardinality.maximum;
                maximum != OperatorPackCardinality::unbounded && packed_count > maximum)
            {
                out.push_back("its *args takes at most " + std::to_string(maximum) + " argument(s) but must take " +
                              std::to_string(packed_count) + " declared input(s)");
            }
            // A variable the operator repeats, given two types by the candidate,
            // accepts combinations the declaration excludes.
            std::vector<std::pair<std::string_view, std::string_view>> first;
            std::vector<std::string_view> reported;
            for (const auto &[variable, what] : uses)
            {
                const auto seen = std::ranges::find(first, std::string_view{variable},
                                                    &std::pair<std::string_view, std::string_view>::first);
                if (seen == first.end()) { first.emplace_back(variable, what); continue; }
                if (seen->second == what || std::ranges::find(reported, std::string_view{variable}) != reported.end())
                {
                    continue;
                }
                reported.push_back(variable);
                const std::string_view shown = std::string_view{variable}.substr(std::string_view{variable}.find(':') + 1);
                out.push_back("gives the operator's repeated variable '" + std::string{shown} + "' two types: " +
                              std::string{seen->second} + " and " + std::string{what});
            }
            return out;
        }

        /**
         * Reject a candidate that does not have its operator's shape when it
         * is registered (runtime spec WIR-24): it lacks a required declared
         * parameter, or widens a declared parameter or output (WIR-22, WIR-23).
         */
        template <typename Op>
        void require_candidate_shape(const OperatorImpl &impl)
        {
            const std::vector<std::string> violations = candidate_shape_violations<Op>(impl);
            if (violations.empty()) { return; }
            std::string message = "operator '" + std::string{Op::name} + "': candidate " +
                                  (impl.label.empty() ? impl.name : impl.label) +
                                  " does not have the operator's shape:";
            for (const std::string &violation : violations) { message += "\n  - " + violation; }
            throw std::invalid_argument(message);
        }
    }  // namespace operator_dispatch_detail

    /** Register the C++ implementation ``Impl`` as an overload of operator ``Op``. */
    template <typename Op, typename Impl, OperatorNodePack Pack = OperatorNodePack::Infer, OperatorPackCardinality Cardinality = {}>
    void register_overload() {
        if constexpr (operator_dispatch_detail::lifted_operator_impl<Impl>)
        {
            static_assert(Pack == OperatorNodePack::Infer,
                          "a lifted overload does not have a static-node aggregate pack");
            static_assert(Cardinality == OperatorPackCardinality{}, "a lifted overload does not have a variadic operator pack");
            OperatorImpl impl = operator_dispatch_detail::make_lifted_operator_impl<Impl>(std::string{Op::name});
            operator_dispatch_detail::require_candidate_shape<Op>(impl);
            OperatorRegistry::instance().register_overload(std::move(impl));
        }
        else
        {
            OperatorImpl impl = make_operator_impl<Impl, Pack, Cardinality>(std::string{Op::name});
            operator_dispatch_detail::require_candidate_shape<Op>(impl);
            OperatorRegistry::instance().register_overload(std::move(impl));
        }
    }

    /** Register the C++ graph ``Impl`` as an overload of operator ``Op``. */
    template <typename Op, typename Impl, OperatorPackCardinality PositionalCardinality = {},
              OperatorPackCardinality KeywordCardinality = {}>
    void register_graph_overload() {
        OperatorImpl impl = make_operator_graph_impl<Impl, PositionalCardinality, KeywordCardinality>(std::string{Op::name});
        operator_dispatch_detail::require_candidate_shape<Op>(impl);
        OperatorRegistry::instance().register_overload(std::move(impl));
    }

    /**
     * Dispatch operator ``name`` over **already-erased** wiring arguments — the
     * runtime-schema counterpart of ``wire<Op, OutSchema>`` for callers that only
     * know the expected output schema at wiring time (e.g. an operator
     * implementation composing other operators, such as ``reduce`` wiring
     * ``zero``/``default`` at its resolved element schema).
     */
    [[nodiscard]] inline OperatorWireResult wire_operator(Wiring &w, std::string_view name,
                                                          std::span<const WiringArg> args,
                                                          std::optional<bool> output_required = std::nullopt,
                                                          const TSValueTypeMetaData *expected_output = nullptr)
    {
        ResolvedOperatorCall resolved = OperatorRegistry::instance().resolve(
            name, args, output_required, expected_output, {}, w.operator_state(), &w);
        return resolved.impl->wire(w, resolved.map, resolved.args, resolved.kwargs);
    }

    /** The wired_fn.h hook: dispatch a VarIn-tailed operator over erased ports. */
    [[nodiscard]] inline WiringPortRef wire_erased_operator(Wiring &w, std::string_view name,
                                                            std::span<const WiringPortRef> args, bool has_output,
                                                            const TSValueTypeMetaData *expected_output)
    {
        std::vector<WiringArg> wiring_args;
        wiring_args.reserve(args.size());
        for (const WiringPortRef &port : args)
        {
            WiringArg arg;
            arg.kind = WiringArg::Kind::TimeSeries;
            arg.port = port;
            wiring_args.push_back(std::move(arg));
        }
        auto result = wire_operator(
            w, name, {wiring_args.data(), wiring_args.size()}, has_output, expected_output);
        return has_output ? result.output.erased() : WiringPortRef{};
    }

    namespace operator_dispatch_detail
    {
        // Definition of the operator arm of wire<> (forward-declared in graph_wiring.h).
        template <typename X, typename OutSchema, typename... Args>
        OperatorWireResult wire_operator_result(Wiring &w, const Args &...args)
        {
            std::vector<WiringArg> wiring_args;
            wiring_args.reserve(sizeof...(Args));
            (wiring_args.push_back(make_wiring_arg(args)), ...);

            const TSValueTypeMetaData *expected_output = nullptr;
            if constexpr (!std::is_void_v<OutSchema>) { expected_output = ts_type<OutSchema>(); }

            ResolvedOperatorCall resolved =
                OperatorRegistry::instance().resolve(X::name, wiring_args, X::has_output, expected_output, {},
                                                     w.operator_state(), &w);
            return resolved.impl->wire(w, resolved.map, resolved.args, resolved.kwargs);
        }
    }  // namespace operator_dispatch_detail
}  // namespace hgraph

#endif  // HGRAPH_TYPES_OPERATOR_DISPATCH_H
