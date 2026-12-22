#ifndef HGRAPH_TYPES_COMPILED_SUBGRAPH_H
#define HGRAPH_TYPES_COMPILED_SUBGRAPH_H

#include <hgraph/runtime/nested_graph_node.h>
#include <hgraph/runtime/node_error.h>
#include <hgraph/types/graph_wiring_core.h>

#include <functional>

namespace hgraph
{
    struct NestedServiceRank
    {
        std::string path{};
        std::string kind{};
        bool        receive{true};
    };

    /**
     * A service transport source used by a compiled child but implemented by
     * an enclosing graph. The exact wiring identity and builder are retained
     * so the owner can intern the same endpoint in its wiring; child inputs
     * then bind directly to that outer source through the normal nested-graph
     * boundary protocol. A projection of the source (one field of a service
     * bundle) is an input of its own: ``source_path`` is its path below the
     * endpoint and ``source_schema`` its schema.
     */
    struct NestedServiceInput
    {
        std::string                        service_path{};
        std::string                        service_kind{};
        std::string                        interface_name{};
        std::string                        specialization{};
        std::type_index                    definition{typeid(void)};
        NodeBuilder                        builder{};
        const TSValueTypeMetaData         *source_schema{nullptr};
        WiringPortRef::ArgTag              arg_tag{WiringPortRef::ArgTag::None};
        std::vector<NestedServiceRank>      ranks{};
        std::vector<std::size_t>            source_path{};
    };

    /**
     * A wiring-compiled child-graph template: the ranked child ``GraphBuilder``
     * plus the boundary binding specs that connect it to an owning nested node.
     *
     * Produced by ``compile_subgraph<G>`` (the only place a sub-graph ``compose``
     * binds to a child graph) and consumed by the nested-graph operators —
     * ``nested_<G>`` today; ``switch_``/``map_`` build on the same artifact.
     * See the developer guide *Nested Graphs*.
     */
    struct CompiledSubGraph
    {
        GraphBuilder                            graph_builder{};
        std::vector<NestedGraphInputBinding>    input_bindings{};
        std::optional<NestedGraphOutputBinding> output_binding{};
        /** Boundary time-series input schemas, in compose ``Port`` parameter order. */
        std::vector<const TSValueTypeMetaData *> input_schemas{};
        /** Public/logical result schema of the compiled graph. */
        const TSValueTypeMetaData               *output_schema{nullptr};
        /** Physical schema of the endpoint named by ``output_binding``.
            This differs from ``output_schema`` only when compilation adds an
            internal terminal (for example REF<TSB/TSL> for a newly composed
            fixed structural result). Consumers normally expose
            ``output_schema``; container owners also use this to retain an
            operator-authored REF endpoint in their element allocation. */
        const TSValueTypeMetaData               *terminal_output_schema{nullptr};
        /** The physical REF terminal was synthesized solely to give a newly
            composed fixed structure one endpoint. Unlike an operator-authored
            REF result, this adapter is not part of the callable's result. */
        bool terminal_is_structural_adapter{false};
        /**
         * Outer-port CAPTURES (nested_graphs.rst): OUTER-wiring ports the
         * compose body referenced (closure capture). One per boundary index
         * appended after the declared inputs - the caller binds them
         * (map_: pass-through broadcast args). Consumers without capture
         * support must reject a non-empty list.
         */
        std::vector<WiringPortRef> captured_inputs{};
        /** Service endpoint sources supplied by the graph that owns this child. */
        std::vector<NestedServiceInput> external_service_inputs{};
        /** Global entries declared during a live activation compile. */
        PreparedGlobalTypes prepared_global_entries{};
    };

    namespace subgraph_wiring_detail
    {
        template <typename Params, std::size_t I>
        [[nodiscard]] constexpr std::size_t ports_before()
        {
            return []<std::size_t... K>(std::index_sequence<K...>) {
                return (std::size_t{0} + ... +
                        (graph_wiring_detail::is_port<
                             std::remove_cvref_t<std::tuple_element_t<K, Params>>>::value
                             ? std::size_t{1}
                             : std::size_t{0}));
            }(std::make_index_sequence<I>{});
        }

        template <typename Params, std::size_t I>
        [[nodiscard]] constexpr std::size_t scalars_before()
        {
            return []<std::size_t... K>(std::index_sequence<K...>) {
                return (std::size_t{0} + ... +
                        (static_node_detail::is_scalar_selector<
                             std::remove_cvref_t<std::tuple_element_t<K, Params>>>::value
                             ? std::size_t{1}
                             : std::size_t{0}));
            }(std::make_index_sequence<I>{});
        }

        // Positions of the Scalar parameters within a compose parameter tuple,
        // so wiring arguments can be split by role at compile time.
        template <typename Params, std::size_t Count>
        [[nodiscard]] constexpr std::array<std::size_t, Count> scalar_positions_of()
        {
            return []<std::size_t... I>(std::index_sequence<I...>) {
                std::array<std::size_t, Count> positions{};
                [[maybe_unused]] std::size_t   next = 0;
                (
                    [&] {
                        using P = std::remove_cvref_t<std::tuple_element_t<I, Params>>;
                        if constexpr (static_node_detail::is_scalar_selector<P>::value) { positions[next++] = I; }
                    }(),
                    ...);
                return positions;
            }(std::make_index_sequence<std::tuple_size_v<Params>>{});
        }

        // Mirror an outer wiring source as the sub-graph's boundary shape: a
        // peered (or erased) source becomes a boundary placeholder, a structural
        // source keeps its shape with boundary leaves (so child endpoints derive
        // as non-peered with bindable leaf slots), and a null leaf stays null
        // (the child slot simply never binds).
        [[nodiscard]] inline WiringPortRef boundary_shape(const WiringPortRef &source,
                                                          std::size_t arg_index,
                                                          std::vector<std::size_t> path)
        {
            if (source.is_structural_source())
            {
                const auto &source_children = source.structural_children();
                std::vector<WiringPortRef> children;
                children.reserve(source_children.size());
                for (std::size_t index = 0; index < source_children.size(); ++index)
                {
                    std::vector<std::size_t> child_path = path;
                    child_path.push_back(index);
                    children.push_back(boundary_shape(source_children[index], arg_index, std::move(child_path)));
                }
                return WiringPortRef::structural_source(source.schema, std::move(children));
            }
            if (source.is_null_source()) { return source; }
            return WiringPortRef::boundary_source(arg_index, std::move(path), source.schema);
        }

        /**
         * Compile sub-graph ``G`` against a fresh wiring whose ``Port``
         * parameters carry the supplied boundary shapes (or plain boundary
         * placeholders when ``boundary_shapes`` is empty), then convert the
         * boundary-sourced edges into binding specs via ``finish_subgraph``.
         */
        template <typename G, typename ScalarTuple>
        [[nodiscard]] CompiledSubGraph compile_subgraph_impl(Wiring *parent,
                                                             std::span<const WiringPortRef> boundary_shapes,
                                                             ScalarTuple &&scalar_tuple)
        {
            using sig    = StaticGraphSignature<G>;
            using params = typename sig::param_types;

            Wiring w = parent != nullptr ? parent->child_wiring()
                                         : Wiring{WiringKind::SubGraph};

            // Boundary arg schemas, in Port-parameter order.
            std::vector<const TSValueTypeMetaData *> input_schemas;
            input_schemas.reserve(sig::input_count());
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                (
                    [&] {
                        using P = std::remove_cvref_t<std::tuple_element_t<I, params>>;
                        if constexpr (graph_wiring_detail::is_port<P>::value)
                        {
                            static_assert(!graph_wiring_detail::is_erased_port<P>::value,
                                          "compile_subgraph<G>: a sub-graph boundary Port must carry a concrete "
                                          "schema");
                            input_schemas.push_back(schema_descriptor<typename P::schema>::ts_meta());
                        }
                    }(),
                    ...);
            }(std::make_index_sequence<sig::param_count()>{});

            auto make_param = [&]<std::size_t I>() {
                using P = std::remove_cvref_t<std::tuple_element_t<I, params>>;
                if constexpr (graph_wiring_detail::is_port<P>::value)
                {
                    constexpr std::size_t ordinal = ports_before<params, I>();
                    if (!boundary_shapes.empty()) { return P{w, boundary_shapes[ordinal]}; }
                    const auto *schema = schema_descriptor<typename P::schema>::ts_meta();
                    return P{w, WiringPortRef::boundary_source(ordinal, {}, schema)};
                }
                else
                {
                    return graph_wiring_detail::make_scalar_param<P>(
                        std::get<scalars_before<params, I>()>(scalar_tuple));
                }
            };

            // The child graph holds its label on the wiring path while it
            // composes and finalizes, including deferred wiring (WIR-4).
            CompiledSubGraph compiled = [&]<std::size_t... I>(std::index_sequence<I...>) {
                const WiringPathScope path{w, static_node_detail::diagnostic_name<G>()};
                if constexpr (std::is_void_v<typename sig::output_type>)
                {
                    G::compose(w, make_param.template operator()<I>()...);
                    return std::move(w).finish_subgraph(std::nullopt, std::move(input_schemas));
                }
                else
                {
                    auto out = G::compose(w, make_param.template operator()<I>()...);
                    return std::move(w).finish_subgraph(out.erased(), std::move(input_schemas));
                }
            }(std::make_index_sequence<sig::param_count()>{});

            if constexpr (static_node_detail::has_name<G>) { compiled.graph_builder.label(std::string{G::name}); }
            return compiled;
        }
    }  // namespace subgraph_wiring_detail

    /**
     * Compile sub-graph ``G`` into a ``CompiledSubGraph``.
     *
     * ``G::compose(Wiring &, Port..., Scalar...)`` runs against a **fresh**
     * wiring whose ``Port`` parameters are boundary placeholders (no stub nodes);
     * ``finish_subgraph`` then converts every boundary-sourced input edge into a
     * nested-graph input binding and the returned output port into the output
     * binding (a returned boundary input becomes the pass-through
     * ``ParentInput`` mode). ``scalar_args`` supplies the ``Scalar`` parameters
     * (in compose order); their values are baked into the compiled child nodes.
     */
    template <typename G, typename... ScalarArgs>
    [[nodiscard]] CompiledSubGraph compile_subgraph(ScalarArgs &&...scalar_args)
    {
        static_assert(sizeof...(ScalarArgs) == StaticGraphSignature<G>::scalar_count(),
                      "compile_subgraph<G>: argument count must match the sub-graph's Scalar parameters "
                      "(in compose order)");
        return subgraph_wiring_detail::compile_subgraph_impl<G>(
            nullptr, {}, std::forward_as_tuple(std::forward<ScalarArgs>(scalar_args)...));
    }

    /** Compile with the enclosing wiring so the child can capture its ports. */
    template <typename G, typename... ScalarArgs>
    [[nodiscard]] CompiledSubGraph compile_subgraph(Wiring &parent, ScalarArgs &&...scalar_args)
    {
        static_assert(sizeof...(ScalarArgs) == StaticGraphSignature<G>::scalar_count(),
                      "compile_subgraph<G>: supply the graph's Scalar parameters in compose order");
        return subgraph_wiring_detail::compile_subgraph_impl<G>(
            &parent, {}, std::forward_as_tuple(std::forward<ScalarArgs>(scalar_args)...));
    }

    struct SubGraphBoundary
    {
        std::vector<const TSValueTypeMetaData *> input_schemas{};
        const TSValueTypeMetaData               *output_schema{nullptr};
        bool                                     preserve_terminal{false};
    };

    template <typename G>
    [[nodiscard]] SubGraphBoundary boundary_of()
    {
        using sig    = StaticGraphSignature<G>;
        using params = typename sig::param_types;
        SubGraphBoundary boundary;
        boundary.input_schemas.reserve(sig::input_count());
        [&]<std::size_t... I>(std::index_sequence<I...>) {
            (
                [&] {
                    using P = std::remove_cvref_t<std::tuple_element_t<I, params>>;
                    if constexpr (graph_wiring_detail::is_port<P>::value)
                    {
                        static_assert(!graph_wiring_detail::is_erased_port<P>::value,
                                      "boundary_of<G>: a sub-graph boundary Port must carry a concrete schema");
                        boundary.input_schemas.push_back(schema_descriptor<typename P::schema>::ts_meta());
                    }
                }(),
                ...);
        }(std::make_index_sequence<sig::param_count()>{});
        if constexpr (!std::is_void_v<typename sig::output_type>)
        {
            boundary.output_schema = schema_descriptor<typename sig::output_type::schema>::ts_meta();
        }
        return boundary;
    }

    struct SwitchBranchGraph
    {
        Value key;
        CompiledSubGraph graph;
        bool takes_key{false};
        SubGraphBoundary boundary{};
        std::function<CompiledSubGraph(Wiring &)> compose{};
        /** Stable application-owned identity recorded in component checkpoints. */
        std::string checkpoint_signature{};
    };

    /**
     * A deferred sub-graph composed at child activation against the running
     * root graph's live ``GlobalState`` (via ``Wiring::live_subgraph``).
     *
     * ``boundary`` declares the concrete input and output schemas required at
     * outer wiring time; ``compose`` runs once per activated child before that
     * child starts; ``checkpoint_signature`` is a stable application-owned
     * recovery identity.
     */
    struct DeferredSubGraph
    {
        SubGraphBoundary                          boundary{};
        std::function<CompiledSubGraph(Wiring &)> compose{};
        /** Stable application-owned identity recorded in component checkpoints. */
        std::string                               checkpoint_signature{};
    };

    enum class MapKeyArg : std::uint8_t { None, First };

    namespace compiled
    {
        /** Wire compiled children directly, without registering standard operators.
         * Child inputs are positional. The optional leading key precedes ordinary
         * inputs. Captured ports are bound whole. Each call owns its compiled graphs.
         */
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef switch_(Wiring &w, WiringPortRef key,
            std::span<const WiringPortRef> inputs, std::vector<SwitchBranchGraph> branches,
            std::optional<SwitchBranchGraph> default_branch = {}, bool reload_on_ticked = false);
        HGRAPH_EXPORT void switch_sink_(Wiring &w, WiringPortRef key, std::span<const WiringPortRef> inputs,
            std::vector<SwitchBranchGraph> branches, std::optional<SwitchBranchGraph> default_branch = {},
            bool reload_on_ticked = false);

        /** Capture a compiled child's failures. A value child forwards its result into the capture
         * bundle; a sink produces only the error time series. Inputs are in compose port order.
         */
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef try_except_(Wiring &w, std::span<const WiringPortRef> inputs,
            CompiledSubGraph child, ErrorCaptureOptions options = {});

        /** The first non-key input is one dictionary element or dynamic list element.
         * Each later input is a broadcast. Explicit lifecycle keys apply to dictionaries.
         */
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef map_(Wiring &w, WiringPortRef collection,
            std::span<const WiringPortRef> broadcast, CompiledSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});
        HGRAPH_EXPORT void map_sink_(Wiring &w, WiringPortRef collection, std::span<const WiringPortRef> broadcast,
            CompiledSubGraph child, MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef map_(Wiring &w, WiringPortRef collection,
            std::span<const WiringPortRef> broadcast, DeferredSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});
        HGRAPH_EXPORT void map_sink_(Wiring &w, WiringPortRef collection, std::span<const WiringPortRef> broadcast,
            DeferredSubGraph child, MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});

        /** Supply all child arguments in order. Each index in multiplexed selects a dictionary
         * element or dynamic list position; all other ports remain whole. Multiple dictionaries
         * must share a key type and the caller supplies their lifecycle key set. */
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef map_(Wiring &w, std::span<const WiringPortRef> inputs,
            std::span<const std::size_t> multiplexed, CompiledSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});
        HGRAPH_EXPORT void map_sink_(Wiring &w, std::span<const WiringPortRef> inputs,
            std::span<const std::size_t> multiplexed, CompiledSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef map_(Wiring &w, std::span<const WiringPortRef> inputs,
            std::span<const std::size_t> multiplexed, DeferredSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});
        HGRAPH_EXPORT void map_sink_(Wiring &w, std::span<const WiringPortRef> inputs,
            std::span<const std::size_t> multiplexed, DeferredSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});

        /** An associative reduction combines live dictionary, list, or set elements. It accepts a
         * same-element zero (``TS<K>`` for ``TSS<K>``) or leaves an empty collection invalid.
         * With ``ReduceZeroPolicy::CombineSingleton`` (default), a supplied zero also enters the
         * singleton combiner as ``combiner(value, zero)``, matching the ``reduce`` operator contract.
         * With ``ReduceZeroPolicy::EmptyOnly``, a supplied zero supplies only the empty-collection
         * result; a single valid element forwards directly without invoking the combiner or waiting
         * for ``zero`` to become valid.
         * Ordered reduction requires a live zero and supports integer-keyed dictionaries and lists
         * (not sets). An integer-keyed dictionary or dynamic list uses zero as the seed, while a
         * fixed list uses it as the default for each invalid position. */
        enum class ReduceOrder : std::uint8_t { Associative, Ordered };
        enum class ReduceZeroPolicy : std::uint8_t { CombineSingleton, EmptyOnly };
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef reduce_(Wiring &w, WiringPortRef collection,
            CompiledSubGraph combiner, std::optional<WiringPortRef> zero = {},
            ReduceOrder order = ReduceOrder::Associative,
            ReduceZeroPolicy zero_policy = ReduceZeroPolicy::CombineSingleton);

        /** A dictionary mesh has the same child arguments and broadcast rules as map_. Its child
         * may read another instance with mesh_peer, including through a nested child graph. */
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef mesh_(Wiring &w, WiringPortRef collection,
            std::span<const WiringPortRef> broadcast, CompiledSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});

        [[nodiscard]] HGRAPH_EXPORT WiringPortRef mesh_(Wiring &w, std::span<const WiringPortRef> inputs,
            std::span<const std::size_t> multiplexed, CompiledSubGraph child,
            MapKeyArg key = MapKeyArg::None, std::optional<WiringPortRef> keys = {});

        /** Read the output of the nearest enclosing mesh at key. Its TSD schema supplies the peer's
         * output type when compiling the child before its owner. The normal mesh subscription
         * schedules, rebinds and releases the peer as the key changes. */
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef mesh_peer(Wiring &w, WiringPortRef key,
            const TSValueTypeMetaData *mesh_schema);

        /** Project one element of a TSL by constant position or live integer index.
         * Direct fixed-size lists project at wiring time without a node. Reference-backed fixed
         * lists, growing lists, and live integer indices project through a reference-designating
         * node whose output emits an empty reference while a growing position is outside the
         * current extent and rebinds as the list grows, shrinks, or retargets. */
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef tsl_element(Wiring &w, WiringPortRef collection,
            std::size_t index);
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef tsl_element(Wiring &w, WiringPortRef collection,
            WiringPortRef index);
    }  // namespace compiled

    namespace subgraph_wiring_detail
    {
        [[nodiscard]] HGRAPH_EXPORT WiringPortRef project_tsl_element(Wiring *wiring, WiringPortRef collection,
            std::size_t index);
    }

    /**
     * Project the ``index``-th element port out of a TSL port.
     *
     * Direct fixed-size lists support constant projection without a wiring context.
     * Growing lists, reference-backed lists, and live integer indices project
     * through a reference-designating node.
     */
    template <typename E, auto N>
    [[nodiscard]] Port<E> tsl_element(const Port<TSL<E, N>> &ts, std::size_t index)
    {
        return Port<E>{ts.wiring(), subgraph_wiring_detail::project_tsl_element(ts.wiring(), ts.erased(), index)};
    }

    template <typename E, auto N>
    [[nodiscard]] Port<E> tsl_element(const Port<REF<TSL<E, N>>> &ts, std::size_t index)
    {
        return Port<E>{ts.wiring(), compiled::tsl_element(ts.checked_wiring(), ts.erased(), index)};
    }

    template <typename E, auto N, typename IndexPort>
        requires (std::is_same_v<IndexPort, Port<TS<Int>>> ||
                  std::is_same_v<IndexPort, Port<REF<TS<Int>>>> ||
                  std::is_same_v<IndexPort, Port<void>>)
    [[nodiscard]] Port<E> tsl_element(const Port<TSL<E, N>> &ts, const IndexPort &index)
    {
        return Port<E>{ts.wiring(), compiled::tsl_element(ts.checked_wiring(), ts.erased(), index.erased())};
    }

    template <typename E, auto N, typename IndexPort>
        requires (std::is_same_v<IndexPort, Port<TS<Int>>> ||
                  std::is_same_v<IndexPort, Port<REF<TS<Int>>>> ||
                  std::is_same_v<IndexPort, Port<void>>)
    [[nodiscard]] Port<E> tsl_element(const Port<REF<TSL<E, N>>> &ts, const IndexPort &index)
    {
        return Port<E>{ts.wiring(), compiled::tsl_element(ts.checked_wiring(), ts.erased(), index.erased())};
    }
}  // namespace hgraph

#endif  // HGRAPH_TYPES_COMPILED_SUBGRAPH_H
