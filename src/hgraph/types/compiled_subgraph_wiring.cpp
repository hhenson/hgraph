#include <hgraph/types/impl/compiled_subgraph_wiring.h>

#include <hgraph/runtime/ordered_reduce_node.h>
#include <hgraph/runtime/reduce_node.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/types/detail/reference_child_projection.h>
#include <hgraph/types/impl/default_wiring.h>

#include <iterator>
#include <limits>
#include <numeric>

namespace hgraph {
namespace {
    using namespace subgraph_wiring_detail;

    struct CompiledSwitchSite {};
    struct CompiledMapSite {};
    struct CompiledMeshSite {};
    struct CompiledMeshPeer {};
    struct CompiledReduceSite {};
    struct CompiledTryExceptSite {};

    struct CompiledTslElementNode
    {
        static constexpr auto name              = "tsl_element";
        static constexpr bool schedule_on_start = true;
        using signature_args                    = std::tuple<
            In<"designation", REF<TSL<TsVar<"E">>>, InputValidity::Unchecked>,
            In<"ts", TSL<TsVar<"E">>, InputValidity::Unchecked>,
            Scalar<"index", Int>,
            Out<REF<TsVar<"E">>>>;

        static void eval(In<"designation", REF<TSL<TsVar<"E">>>, InputValidity::Unchecked> designation,
                         In<"ts", TSL<TsVar<"E">>, InputValidity::Unchecked> ts,
                         Scalar<"index", Int> index,
                         Out<REF<TsVar<"E">>> out)
        {
            static_cast<void>(designation);
            const auto pos = static_cast<std::size_t>(index.value());
            TimeSeriesReference reference{out.TSOutputView::schema()->referenced_ts()};
            if (ts.base().bound() && pos < ts.size()) { reference = ts[pos].base().reference(); }
            if (out.valid() && out.value().checked_as<TimeSeriesReference>().repeats(reference)) { return; }
            out.set(reference);
        }
    };

    struct CompiledTslElementByIndexNode
    {
        static constexpr auto name = "tsl_element_by_index";
        using signature_args       = std::tuple<
            In<"designation", REF<TSL<TsVar<"E">, SIZE<"N">>>, InputValidity::Unchecked>,
            In<"ts", TSL<TsVar<"E">, SIZE<"N">>, InputValidity::Unchecked>,
            In<"key", TS<Int>>,
            Out<REF<TsVar<"E">>>>;

        static void eval(In<"designation", REF<TSL<TsVar<"E">, SIZE<"N">>>, InputValidity::Unchecked> designation,
                         In<"ts", TSL<TsVar<"E">, SIZE<"N">>, InputValidity::Unchecked> ts,
                         In<"key", TS<Int>> key,
                         Out<REF<TsVar<"E">>> out)
        {
            static_cast<void>(designation);
            const auto index = key.value();
            const auto size = static_cast<Int>(ts.size());
            const auto position = index < 0 ? size + index : index;
            TimeSeriesReference reference{out.TSOutputView::schema()->referenced_ts()};
            if (position >= 0 && position < size)
            {
                if (ts.base().bound()) { reference = ts[static_cast<std::size_t>(position)].base().reference(); }
            }
            else if (!ts.base().schema()->is_unbounded_tsl())
            {
                throw std::out_of_range("tsl_element: TSL index out of range");
            }
            if (out.valid() && out.value().checked_as<TimeSeriesReference>().repeats(reference)) { return; }
            out.set(reference);
        }
    };

    void check_child_inputs(const CompiledSubGraph &child, std::span<const TSValueTypeMetaData *const> sources)
    {
        if (child.input_schemas.size() != sources.size() + child.captured_inputs.size() +
                                          child.external_service_inputs.size()) {
            throw std::invalid_argument("compiled child has a different number of inputs");
        }
        for (std::size_t i = 0; i < sources.size(); ++i) {
            if (!graph_wiring_detail::input_binds_output_schema(child.input_schemas[i], sources[i])) {
                throw std::invalid_argument("compiled child input " + std::to_string(i) +
                                            " cannot bind the supplied source schema");
            }
        }
        if (child.output_binding.has_value() != (child.output_schema != nullptr)) {
            throw std::invalid_argument("compiled child output binding and schema must agree");
        }
    }

    WiringPortRef wire_compiled_switch(Wiring &w, WiringPortRef key, std::span<const WiringPortRef> inputs,
                                       std::vector<SwitchBranchGraph> branches,
                                       std::optional<SwitchBranchGraph> fallback, bool reload, bool returns_value)
    {
        auto &registry = TypeRegistry::instance();
        const auto *key_schema = registry.dereference(key.schema);
        if (key_schema == nullptr || key_schema->kind != TSTypeKind::TS) {
            throw std::invalid_argument("switch_: key must be a scalar time series");
        }
        if (branches.empty() && !fallback) { throw std::invalid_argument("switch_: requires at least one case"); }
        WiringPortRef key_boundary = key;
        key_boundary.schema = key_schema;
        std::vector<WiringPortRef> slots(inputs.begin(), inputs.end());
        std::vector<const TSValueTypeMetaData *> schemas{key_schema};
        for (auto &slot : slots) {
            slot = graph_wiring_detail::adapt_source_for_input(w, slot.schema, std::move(slot));
            schemas.push_back(slot.schema);
        }
        std::vector<std::size_t> positions(inputs.size());
        std::iota(positions.begin(), positions.end(), std::size_t{0});
        std::vector<ExternalServiceSlot> services;
        const TSValueTypeMetaData *output = nullptr;
        std::optional<bool> has_output;
        auto bind = [&](SwitchBranchGraph &entry) {
            SwitchBranch result{.key = std::move(entry.key)};
            if (entry.compose) {
                const auto declared = std::span{schemas}.subspan(entry.takes_key ? 0 : 1);
                if (entry.boundary.input_schemas.size() != declared.size()) {
                    throw std::invalid_argument("switch_: deferred child has a different number of inputs");
                }
                for (std::size_t index = 0; index < declared.size(); ++index) {
                    if (!graph_wiring_detail::input_binds_output_schema(
                            entry.boundary.input_schemas[index], declared[index])) {
                        throw std::invalid_argument("switch_: deferred child input " + std::to_string(index) +
                                                    " cannot bind the supplied source schema");
                    }
                }
                const bool branch_has_output = entry.boundary.output_schema != nullptr;
                if (!has_output.has_value()) { has_output = branch_has_output; }
                else if (*has_output != branch_has_output) {
                    throw std::invalid_argument("switch_: branches must either all produce an output or all be sinks");
                }
                if (branch_has_output && output == nullptr) { output = entry.boundary.output_schema; }
                else if (branch_has_output &&
                         !time_series_schema_equivalent(output, entry.boundary.output_schema)) {
                    if (time_series_value_equivalent(output, entry.boundary.output_schema)) {
                        if (entry.boundary.output_schema->kind == TSTypeKind::REF) {
                            output = entry.boundary.output_schema;
                        }
                    } else {
                        throw std::invalid_argument("switch_: all branches must produce the same output schema");
                    }
                }
                if (entry.checkpoint_signature.empty()) {
                    throw std::invalid_argument(
                        "switch_: a deferred branch requires a stable checkpoint_signature");
                }
                result.deferred = true;
                result.takes_key = entry.takes_key;
                result.deferred_input_schemas = entry.boundary.input_schemas;
                result.deferred_output_schema = entry.boundary.output_schema;
                result.preserve_terminal = entry.boundary.preserve_terminal;
                result.checkpoint_signature = entry.checkpoint_signature;
                return result;
            }
            check_child_inputs(entry.graph, std::span{schemas}.subspan(entry.takes_key ? 0 : 1));
            result.spec = bind_switch_branch(std::move(entry.graph), entry.takes_key, positions, key_boundary, slots,
                                             output, has_output, services, w.checkpoint_component());
            return result;
        };
        SwitchNodeSpec spec;
        spec.reload_on_ticked = reload;
        spec.branches.reserve(branches.size());
        std::vector<std::pair<SwitchBranch *, SwitchBranchGraph *>> deferred;
        for (auto &entry : branches) {
            if (entry.key.schema() != key_schema->value_schema) {
                throw std::invalid_argument("switch_: case key must match the selector scalar type");
            }
            const bool is_deferred = static_cast<bool>(entry.compose);
            spec.branches.push_back(bind(entry));
            if (is_deferred) { deferred.emplace_back(&spec.branches.back(), &entry); }
        }
        if (fallback) {
            const bool is_deferred = static_cast<bool>(fallback->compose);
            spec.default_branch = bind(*fallback);
            if (is_deferred) { deferred.emplace_back(&*spec.default_branch, &*fallback); }
        }
        materialize_external_service_slots(w, std::move(services), slots);
        configure_switch_outputs(spec, output, has_output, returns_value);
        for (auto [branch, entry] : deferred) {
            branch->compose = [compose = std::move(entry->compose), takes_key = entry->takes_key, positions, schemas,
                               declared_output = branch->deferred_output_schema,
                               expected_output = output, output_mode = spec.output_mode, options = w.options(),
                               component = std::string{w.checkpoint_component()}](GlobalStateView state) mutable {
                Wiring live = Wiring::live_subgraph(state, options);
                static_cast<void>(live.checkpoint_component(component));
                CompiledSubGraph compiled = compose(live);
                if (!compiled.captured_inputs.empty() || !compiled.external_service_inputs.empty()) {
                    throw std::invalid_argument("switch_: deferred branches cannot capture outer ports or services");
                }
                if (compiled.output_binding.has_value() &&
                    compiled.output_binding->kind == NestedGraphOutputBinding::Kind::ParentInput) {
                    throw std::invalid_argument("switch_: deferred branches must terminate at a child output");
                }
                check_child_inputs(compiled, std::span{schemas}.subspan(takes_key ? 0 : 1));
                if (!time_series_schema_equivalent(declared_output, switch_branch_published_schema(compiled))) {
                    throw std::invalid_argument("switch_: deferred branch output differs from its declared boundary");
                }
                const TSValueTypeMetaData *actual_output = expected_output;
                std::optional<bool> actual_has_output = expected_output != nullptr;
                WiringPortRef empty_key;
                std::vector<WiringPortRef> empty_slots;
                std::vector<ExternalServiceSlot> empty_services;
                auto result = bind_switch_branch(std::move(compiled), takes_key, positions, empty_key, empty_slots,
                                                 actual_output, actual_has_output, empty_services, component);
                if (expected_output != nullptr) {
                    if (output_mode == SwitchOutputMode::Local &&
                        switch_branch_requires_preserved_terminal(result, expected_output)) {
                        throw std::invalid_argument(
                            "switch_: deferred branch requires preserve_terminal for its forwarding output");
                    }
                    configure_switch_branch_output(result, expected_output, output_mode);
                }
                return result;
            };
        }
        return add_compiled_switch(w, std::move(key), std::move(slots), std::move(spec), output,
                                   std::nullopt, typeid(CompiledSwitchSite), "switch_");
    }

    constexpr std::array<std::size_t, 1> first_collection{0};

    std::vector<WiringPortRef> collection_and_broadcasts(WiringPortRef collection,
                                                         std::span<const WiringPortRef> broadcast)
    {
        std::vector<WiringPortRef> inputs;
        inputs.reserve(broadcast.size() + 1);
        inputs.push_back(std::move(collection));
        inputs.insert(inputs.end(), broadcast.begin(), broadcast.end());
        return inputs;
    }

    const TSValueTypeMetaData *collection_schema(std::span<const WiringPortRef> inputs,
                                                 std::span<const std::size_t> multiplexed)
    {
        if (multiplexed.empty()) { throw std::invalid_argument("map_: at least one collection must be multiplexed"); }
        if (multiplexed.front() >= inputs.size()) { throw std::invalid_argument("map_: invalid multiplexed index"); }
        return TypeRegistry::instance().dereference(inputs[multiplexed.front()].schema);
    }

    const TSValueTypeMetaData *checked_map_collection(const TSValueTypeMetaData *input,
                                                      const TSValueTypeMetaData *first)
    {
        const auto *collection = TypeRegistry::instance().dereference(input);
        if (first->is_unbounded_tsl()) {
            if (!collection || !collection->is_unbounded_tsl()) {
                throw std::invalid_argument("map_: every multiplexed list must be dynamic");
            }
        } else if (!collection || collection->kind != TSTypeKind::TSD || collection->key_type() != first->key_type()) {
            throw std::invalid_argument("map_: multiplexed dictionaries must have the same key type");
        }
        return collection;
    }

    template <typename Spec>
    struct PreparedMapArguments
    {
        std::vector<const TSValueTypeMetaData *> schemas{};
        std::vector<const TSValueTypeMetaData *> child_schemas{};
    };

    template <typename Spec>
    PreparedMapArguments<Spec> prepare_map_arguments(
        Wiring &w, Spec &spec, std::vector<WiringPortRef> &inputs,
        std::span<const std::size_t> multiplexed, MapKeyArg key, const TSValueTypeMetaData *key_ts,
        const TSValueTypeMetaData *schema)
    {
        PreparedMapArguments<Spec> result;
        if (key == MapKeyArg::First) {
            result.child_schemas.push_back(key_ts);
            spec.args.push_back(MapArgSource{.kind = MapArgSourceKind::Key});
        }
        const auto offset = result.child_schemas.size();
        for (const auto &port : inputs) {
            result.schemas.push_back(port.schema);
            result.child_schemas.push_back(port.schema);
            spec.args.push_back(MapArgSource{.kind = MapArgSourceKind::OuterInput,
                                             .outer_index = result.schemas.size() - 1});
        }
        for (const auto index : multiplexed) {
            if (index >= inputs.size()) { throw std::invalid_argument("map_: invalid multiplexed index"); }
            auto &source = spec.args[offset + index];
            if (source.kind == MapArgSourceKind::Element) {
                throw std::invalid_argument("map_: multiplexed indices must be unique");
            }
            const auto *collection = checked_map_collection(result.schemas[index], schema);
            if (std::is_same_v<Spec, MeshNodeSpec> ||
                (std::is_same_v<Spec, TslMapNodeSpec> && result.schemas[index]->kind == TSTypeKind::REF)) {
                inputs[index] = graph_wiring_detail::adapt_source_for_input(w, collection, std::move(inputs[index]));
                result.schemas[index] = inputs[index].schema;
            }
            source.kind = MapArgSourceKind::Element;
            result.child_schemas[offset + index] = collection->element_ts();
            spec.multiplexed_inputs.push_back(index);
        }
        return result;
    }

    template <typename Spec>
    std::vector<const TSValueTypeMetaData *> bind_map_arguments(
        Wiring &w, Spec &spec, CompiledSubGraph &child, std::vector<WiringPortRef> &inputs,
        std::span<const std::size_t> multiplexed, MapKeyArg key, const TSValueTypeMetaData *key_ts,
        const TSValueTypeMetaData *schema)
    {
        auto prepared = prepare_map_arguments(w, spec, inputs, multiplexed, key, key_ts, schema);
        const auto explicit_count = inputs.size();
        check_child_inputs(child, prepared.child_schemas);
        for (auto &port : child.captured_inputs) {
            prepared.schemas.push_back(port.schema);
            inputs.push_back(std::move(port));
        }
        for (auto &service : child.external_service_inputs) {
            auto port = materialize_external_service_input(w, std::move(service));
            prepared.schemas.push_back(port.schema);
            inputs.push_back(std::move(port));
        }
        for (std::size_t i = explicit_count; i < inputs.size(); ++i) {
            spec.args.push_back(MapArgSource{.kind = MapArgSourceKind::OuterInput, .outer_index = i});
        }
        return prepared.schemas;
    }

    template <typename Spec>
    const TSValueTypeMetaData *configure_map_container(
        Spec &spec, std::vector<WiringPortRef> &inputs, std::span<const std::size_t> multiplexed,
        MapKeyArg key, std::optional<WiringPortRef> &keys,
        const TSValueTypeMetaData *schema, const TSValueTypeMetaData *key_ts,
        const TSValueTypeMetaData *element)
    {
        auto &registry = TypeRegistry::instance();
        const TSValueTypeMetaData *output = nullptr;
        if constexpr (!std::is_same_v<Spec, TslMapNodeSpec>) {
            spec.key_output_schema = std::is_same_v<Spec, MeshNodeSpec> || key == MapKeyArg::First ? key_ts : nullptr;
            if (!keys && multiplexed.size() > 1) {
                throw std::invalid_argument("map_: multiple dictionaries require an explicit lifecycle key set");
            }
            if (!keys) { keys = tsd_key_set_ref(inputs[multiplexed.front()]); }
            if (registry.dereference(keys->schema) != registry.tss(schema->key_type())) {
                throw std::invalid_argument("map_: explicit keys must be a set of the dictionary key type");
            }
            if (element != nullptr) { output = registry.tsd(schema->key_type(), element); }
        } else {
            spec.index_output_schema = key == MapKeyArg::First ? key_ts : nullptr;
            if (keys) { throw std::invalid_argument("map_: explicit keys require a dictionary"); }
            if (element != nullptr) { output = registry.tsl(element); }
        }
        return output;
    }

    template <typename Spec>
    WiringPortRef wire_compiled_map(Wiring &w, std::vector<WiringPortRef> inputs, std::span<const std::size_t> multiplexed,
                                    CompiledSubGraph child, MapKeyArg key, std::optional<WiringPortRef> keys,
                                    const TSValueTypeMetaData *schema, bool returns_value)
    {
        auto &registry = TypeRegistry::instance();
        const auto *key_ts = [&] {
            if constexpr (!std::is_same_v<Spec, TslMapNodeSpec>) { return registry.ts(schema->key_type()); }
            else { return ts_type<TS<Int>>(); }
        }();
        const auto *element = mapped_element_schema(child);
        if (returns_value != (element != nullptr)) {
            throw std::invalid_argument(returns_value ? "map_: child must produce an output" : "map_sink_: child must be a sink");
        }
        Spec spec;
        auto schemas = bind_map_arguments(w, spec, child, inputs, multiplexed, key, key_ts, schema);
        spec.child.graph_builder = std::move(child.graph_builder);
        spec.child.input_bindings = std::move(child.input_bindings);
        spec.child.output_binding = std::move(child.output_binding);
        const auto *output = configure_map_container(spec, inputs, multiplexed, key, keys, schema, key_ts, element);
        if (element != nullptr) { bind_map_terminal(spec, child, element, "map_"); }
        return add_compiled_map(w, std::move(inputs), std::move(schemas), std::move(spec), output,
                                std::is_same_v<Spec, MeshNodeSpec> ? typeid(CompiledMeshSite) : typeid(CompiledMapSite),
                                std::nullopt, std::move(keys));
    }

    template <typename Spec>
    WiringPortRef wire_deferred_map(Wiring &w, std::vector<WiringPortRef> inputs,
                                    std::span<const std::size_t> multiplexed, DeferredSubGraph child,
                                    MapKeyArg key, std::optional<WiringPortRef> keys,
                                    const TSValueTypeMetaData *schema, bool returns_value)
    {
        if (!child.compose) {
            throw std::invalid_argument("map_: deferred child requires a compose callback");
        }
        if (child.checkpoint_signature.empty()) {
            throw std::invalid_argument("map_: a deferred child requires a stable checkpoint_signature");
        }
        auto &registry = TypeRegistry::instance();
        const auto *key_ts = [&] {
            if constexpr (!std::is_same_v<Spec, TslMapNodeSpec>) { return registry.ts(schema->key_type()); }
            else { return ts_type<TS<Int>>(); }
        }();
        const auto *element = child.boundary.output_schema;
        if (returns_value != (element != nullptr)) {
            throw std::invalid_argument(returns_value ? "map_: child must produce an output" : "map_sink_: child must be a sink");
        }
        Spec spec;
        auto prepared = prepare_map_arguments(w, spec, inputs, multiplexed, key, key_ts, schema);
        if (child.boundary.input_schemas.size() != prepared.child_schemas.size()) {
            throw std::invalid_argument("map_: deferred child has a different number of inputs");
        }
        for (std::size_t index = 0; index < prepared.child_schemas.size(); ++index) {
            if (!graph_wiring_detail::input_binds_output_schema(
                    child.boundary.input_schemas[index], prepared.child_schemas[index])) {
                throw std::invalid_argument("map_: deferred child input " + std::to_string(index) +
                                            " cannot bind the supplied source schema");
            }
        }
        const auto *output = configure_map_container(spec, inputs, multiplexed, key, keys, schema, key_ts, element);
        if (element != nullptr && (child.boundary.preserve_terminal || element->kind == TSTypeKind::REF)) {
            spec.output_binding_mode = MapOutputBindingMode::OutputElementForwardsToChildTerminal;
        }
        spec.deferred = true;
        spec.deferred_input_schemas = child.boundary.input_schemas;
        spec.deferred_output_schema = element;
        spec.preserve_terminal = child.boundary.preserve_terminal;
        spec.checkpoint_signature = std::move(child.checkpoint_signature);
        const std::size_t arg_count = spec.args.size();
        const auto output_binding_mode = spec.output_binding_mode;
        spec.compose = [compose = std::move(child.compose),
                        child_schemas = std::move(prepared.child_schemas),
                        declared_output = element,
                        output_binding_mode,
                        arg_count,
                        options = w.options(),
                        component = std::string{w.checkpoint_component()}](GlobalStateView state) mutable {
            Wiring live = Wiring::live_subgraph(state, options);
            static_cast<void>(live.checkpoint_component(component));
            CompiledSubGraph compiled = compose(live);
            if (!compiled.captured_inputs.empty() || !compiled.external_service_inputs.empty()) {
                throw std::invalid_argument("map_: deferred children cannot capture outer ports or services");
            }
            check_child_inputs(compiled, child_schemas);
            const auto *actual_element = mapped_element_schema(compiled);
            if (declared_output == nullptr) {
                if (actual_element != nullptr || compiled.output_binding.has_value()) {
                    throw std::invalid_argument("map_: deferred child output differs from its declared boundary");
                }
            } else if (actual_element == nullptr || !compiled.output_binding.has_value() ||
                       !time_series_schema_equivalent(declared_output, actual_element)) {
                throw std::invalid_argument("map_: deferred child output differs from its declared boundary");
            }

            SingleNestedGraphNodeSpec result;
            result.graph_builder = std::move(compiled.graph_builder);
            result.input_bindings = std::move(compiled.input_bindings);
            result.output_binding = std::move(compiled.output_binding);
            result.prepared_global_entries = std::move(compiled.prepared_global_entries);
            const std::size_t child_node_count = result.graph_builder.node_count();
            for (const NestedGraphInputBinding &binding : result.input_bindings) {
                if (binding.source_path.empty() || binding.source_path[0] >= arg_count) {
                    throw std::invalid_argument(
                        "map_: deferred child input binding has an invalid boundary ordinal");
                }
                if (binding.target.node >= child_node_count) {
                    throw std::invalid_argument("map_: deferred child input target node is out of range");
                }
            }
            if (declared_output != nullptr) {
                const auto &binding = *result.output_binding;
                if (!binding.target_path.empty()) {
                    throw std::invalid_argument("map_: deferred child output binding must target the map element root");
                }
                if (binding.kind == NestedGraphOutputBinding::Kind::ParentInput) {
                    if (binding.parent_source_path.empty() || binding.parent_source_path[0] >= arg_count) {
                        throw std::invalid_argument(
                            "map_: deferred child parent-input output binding has an invalid source ordinal");
                    }
                    if (output_binding_mode == MapOutputBindingMode::ChildTerminalWritesElement) {
                        throw std::invalid_argument(
                            "map_: deferred child requires preserve_terminal for its forwarding output");
                    }
                } else {
                    if (binding.source.node >= child_node_count) {
                        throw std::invalid_argument("map_: function output node is out of range");
                    }
                    if (!binding.source.path.empty()) {
                        if (output_binding_mode == MapOutputBindingMode::ChildTerminalWritesElement) {
                            throw std::invalid_argument(
                                "map_: deferred child requires preserve_terminal for its forwarding output");
                        }
                    } else if (output_binding_mode == MapOutputBindingMode::ChildTerminalWritesElement) {
                        auto &terminal = result.graph_builder.node_at(binding.source.node);
                        const auto required_mode = configure_mapped_child_terminal(
                            terminal, declared_output, compiled.terminal_output_schema, "map_");
                        if (required_mode != MapOutputBindingMode::ChildTerminalWritesElement) {
                            throw std::invalid_argument(
                                "map_: deferred child requires preserve_terminal for its forwarding output");
                        }
                    } else {
                        auto &terminal = result.graph_builder.node_at(binding.source.node);
                        const NodeTypeMetaData *terminal_meta = terminal.type().schema();
                        const auto *declared_terminal_schema =
                            terminal_meta != nullptr ? terminal_meta->output_schema : nullptr;
                        if (compiled.terminal_output_schema == nullptr ||
                            declared_terminal_schema == nullptr ||
                            !time_series_schema_equivalent(declared_terminal_schema, compiled.terminal_output_schema)) {
                            throw std::logic_error("map_: compiled child terminal schema is inconsistent");
                        }
                        if (!time_series_schema_equivalent(declared_output, compiled.terminal_output_schema) &&
                            !time_series_value_equivalent(declared_output, compiled.terminal_output_schema)) {
                            throw std::invalid_argument(
                                "map_: child terminal schema is incompatible with its public output");
                        }
                    }
                }
            }
            return result;
        };
        return add_compiled_map(w, std::move(inputs), std::move(prepared.schemas), std::move(spec), output,
                                typeid(CompiledMapSite), std::nullopt, std::move(keys));
    }

    WiringPortRef wire_collection(Wiring &w, std::vector<WiringPortRef> inputs, std::span<const std::size_t> multiplexed,
                                 CompiledSubGraph child, MapKeyArg key, std::optional<WiringPortRef> keys,
                                 bool returns_value)
    {
        const auto *schema = collection_schema(inputs, multiplexed);
        if (schema != nullptr && schema->kind == TSTypeKind::TSD) {
            return wire_compiled_map<MapNodeSpec>(w, std::move(inputs), multiplexed, std::move(child),
                                                  key, std::move(keys), schema, returns_value);
        }
        if (schema != nullptr && schema->is_unbounded_tsl()) {
            return wire_compiled_map<TslMapNodeSpec>(w, std::move(inputs), multiplexed, std::move(child),
                                                     key, std::move(keys), schema, returns_value);
        }
        throw std::invalid_argument("map_: collection must be a dictionary or dynamic list");
    }

    WiringPortRef wire_deferred_collection(Wiring &w, std::vector<WiringPortRef> inputs,
                                           std::span<const std::size_t> multiplexed, DeferredSubGraph child,
                                           MapKeyArg key, std::optional<WiringPortRef> keys,
                                           bool returns_value)
    {
        const auto *schema = collection_schema(inputs, multiplexed);
        if (schema != nullptr && schema->kind == TSTypeKind::TSD) {
            return wire_deferred_map<MapNodeSpec>(w, std::move(inputs), multiplexed, std::move(child),
                                                  key, std::move(keys), schema, returns_value);
        }
        if (schema != nullptr && schema->is_unbounded_tsl()) {
            return wire_deferred_map<TslMapNodeSpec>(w, std::move(inputs), multiplexed, std::move(child),
                                                     key, std::move(keys), schema, returns_value);
        }
        throw std::invalid_argument("map_: collection must be a dictionary or dynamic list");
    }
}

WiringPortRef compiled::switch_(Wiring &w, WiringPortRef key, std::span<const WiringPortRef> inputs,
                      std::vector<SwitchBranchGraph> branches, std::optional<SwitchBranchGraph> fallback, bool reload)
{
    return wire_compiled_switch(w, std::move(key), inputs, std::move(branches), std::move(fallback), reload, true);
}

void compiled::switch_sink_(Wiring &w, WiringPortRef key, std::span<const WiringPortRef> inputs,
                  std::vector<SwitchBranchGraph> branches, std::optional<SwitchBranchGraph> fallback, bool reload)
{
    wire_compiled_switch(w, std::move(key), inputs, std::move(branches), std::move(fallback), reload, false);
}

WiringPortRef compiled::try_except_(Wiring &w, std::span<const WiringPortRef> inputs,
                                    CompiledSubGraph child, ErrorCaptureOptions options)
{
    std::vector<const TSValueTypeMetaData *> schemas;
    schemas.reserve(inputs.size());
    for (const auto &input : inputs) { schemas.push_back(input.schema); }
    check_child_inputs(child, schemas);

    std::vector<WiringPortRef> sources;
    sources.reserve(inputs.size());
    for (std::size_t i = 0; i < inputs.size(); ++i) {
        sources.push_back(graph_wiring_detail::adapt_source_for_input(w, child.input_schemas[i], inputs[i]));
    }

    auto plan = subgraph_wiring_detail::bind_subgraph_inputs(w, std::move(sources), std::move(child));
    const auto *output = subgraph_wiring_detail::try_except_output_schema(plan.compiled, options);
    auto builder = subgraph_wiring_detail::make_try_except_builder(plan, output, options, "try_except");
    return w.add_unique_node(typeid(CompiledTryExceptSite), std::move(builder), plan.inputs, {});
}

WiringPortRef compiled::map_(Wiring &w, WiringPortRef collection, std::span<const WiringPortRef> broadcast,
                   CompiledSubGraph child, MapKeyArg key, std::optional<WiringPortRef> keys)
{
    return wire_collection(w, collection_and_broadcasts(std::move(collection), broadcast), first_collection, std::move(child), key, std::move(keys), true);
}

void compiled::map_sink_(Wiring &w, WiringPortRef collection, std::span<const WiringPortRef> broadcast,
               CompiledSubGraph child, MapKeyArg key, std::optional<WiringPortRef> keys)
{
    wire_collection(w, collection_and_broadcasts(std::move(collection), broadcast), first_collection, std::move(child), key, std::move(keys), false);
}

WiringPortRef compiled::map_(Wiring &w, WiringPortRef collection, std::span<const WiringPortRef> broadcast,
                   DeferredSubGraph child, MapKeyArg key, std::optional<WiringPortRef> keys)
{
    return wire_deferred_collection(w, collection_and_broadcasts(std::move(collection), broadcast), first_collection, std::move(child), key, std::move(keys), true);
}

void compiled::map_sink_(Wiring &w, WiringPortRef collection, std::span<const WiringPortRef> broadcast,
               DeferredSubGraph child, MapKeyArg key, std::optional<WiringPortRef> keys)
{
    wire_deferred_collection(w, collection_and_broadcasts(std::move(collection), broadcast), first_collection, std::move(child), key, std::move(keys), false);
}

WiringPortRef compiled::mesh_(Wiring &w, WiringPortRef collection, std::span<const WiringPortRef> broadcast,
                              CompiledSubGraph child, MapKeyArg key, std::optional<WiringPortRef> keys)
{
    auto inputs = collection_and_broadcasts(std::move(collection), broadcast);
    return mesh_(w, inputs, first_collection, std::move(child), key, std::move(keys));
}

WiringPortRef compiled::map_(Wiring &w, std::span<const WiringPortRef> inputs,
                             std::span<const std::size_t> multiplexed, CompiledSubGraph child,
                             MapKeyArg key, std::optional<WiringPortRef> keys)
{
    return wire_collection(w, {inputs.begin(), inputs.end()}, multiplexed, std::move(child), key, std::move(keys), true);
}

void compiled::map_sink_(Wiring &w, std::span<const WiringPortRef> inputs,
                         std::span<const std::size_t> multiplexed, CompiledSubGraph child,
                         MapKeyArg key, std::optional<WiringPortRef> keys)
{
    wire_collection(w, {inputs.begin(), inputs.end()}, multiplexed, std::move(child), key, std::move(keys), false);
}

WiringPortRef compiled::map_(Wiring &w, std::span<const WiringPortRef> inputs,
                             std::span<const std::size_t> multiplexed, DeferredSubGraph child,
                             MapKeyArg key, std::optional<WiringPortRef> keys)
{
    return wire_deferred_collection(w, {inputs.begin(), inputs.end()}, multiplexed, std::move(child), key, std::move(keys), true);
}

void compiled::map_sink_(Wiring &w, std::span<const WiringPortRef> inputs,
                         std::span<const std::size_t> multiplexed, DeferredSubGraph child,
                         MapKeyArg key, std::optional<WiringPortRef> keys)
{
    wire_deferred_collection(w, {inputs.begin(), inputs.end()}, multiplexed, std::move(child), key, std::move(keys), false);
}

WiringPortRef compiled::mesh_(Wiring &w, std::span<const WiringPortRef> inputs,
                              std::span<const std::size_t> multiplexed, CompiledSubGraph child,
                              MapKeyArg key, std::optional<WiringPortRef> keys)
{
    const auto *schema = collection_schema(inputs, multiplexed);
    if (!schema || schema->kind != TSTypeKind::TSD) { throw std::invalid_argument("mesh_: requires a dictionary"); }
    return wire_compiled_map<MeshNodeSpec>(w, {inputs.begin(), inputs.end()}, multiplexed, std::move(child),
                                           key, std::move(keys), schema, true);
}

WiringPortRef compiled::mesh_peer(Wiring &w, WiringPortRef key, const TSValueTypeMetaData *mesh_schema)
{
    auto &registry = TypeRegistry::instance();
    if (!mesh_schema || mesh_schema->kind != TSTypeKind::TSD ||
        registry.dereference(key.schema) != registry.ts(mesh_schema->key_type())) {
        throw std::invalid_argument("mesh_peer: key must match the requested mesh dictionary");
    }
    const auto *element = mesh_schema->element_ts();
    const auto *key_schema = registry.ts(mesh_schema->key_type());
    return subgraph_wiring_detail::wire_mesh_peer(w, key, WiringPortRef::null_source(element),
                                                 key_schema, element, typeid(CompiledMeshPeer));
}

namespace {
    using ReduceInputFields = std::vector<std::pair<std::string, const TSValueTypeMetaData *>>;

    void append_reduce_captures(ReduceInputFields &fields, std::span<const WiringPortRef> captures)
    {
        for (std::size_t i = 0; i < captures.size(); ++i) {
            fields.emplace_back("capture_" + std::to_string(i), captures[i].schema);
        }
    }

    std::vector<WiringInputRef> reduce_input_refs(std::span<const WiringPortRef> inputs,
                                                  std::span<const std::size_t> passive_captures,
                                                  std::size_t first_capture)
    {
        std::vector<std::size_t> materializers;
        materializers.reserve(passive_captures.size());
        for (const auto index : passive_captures) { materializers.push_back(first_capture + index); }
        return higher_order_input_refs(inputs, materializers);
    }

    SingleNestedGraphNodeSpec reduce_child(CompiledSubGraph child)
    {
        SingleNestedGraphNodeSpec spec;
        spec.graph_builder = std::move(child.graph_builder);
        spec.input_bindings = std::move(child.input_bindings);
        spec.output_binding = std::move(child.output_binding);
        return spec;
    }

    WiringPortRef ordered_fixed_list(Wiring &w, const WiringPortRef &collection, const TSValueTypeMetaData *schema,
                                     const WiringPortRef &zero, const CompiledSubGraph &child,
                                     std::span<const WiringPortRef> captures,
                                     std::span<const std::size_t> passive_captures)
    {
        const auto *element = schema->element_ts();
        if (!time_series_value_equivalent(element, zero.schema)) {
            throw std::invalid_argument("reduce_: an ordered fixed list requires a zero of its element type");
        }
        if (schema->fixed_size() == 0) { return zero; }
        // The operator folds fixed positions, defaulting each invalid position to
        // zero. Its first position is the accumulator, unlike a dynamic fold's seed.
        auto leaf = [&](std::size_t i) {
            auto port = subgraph_wiring_detail::tsl_element_ref(collection, i, element);
            return stdlib::wire_default_sources(w, std::move(port), zero);
        };
        auto accumulator = leaf(0);
        ReduceInputFields fields{{"lhs", child.input_schemas[0]}, {"rhs", child.input_schemas[1]}};
        append_reduce_captures(fields, captures);
        const auto *input_schema = TypeRegistry::instance().un_named_tsb(fields);
        for (std::size_t i = 1; i < schema->fixed_size(); ++i) {
            std::vector<WiringPortRef> inputs{
                graph_wiring_detail::adapt_source_for_input(w, child.input_schemas[0], accumulator),
                graph_wiring_detail::adapt_source_for_input(w, child.input_schemas[1], leaf(i))};
            inputs.insert(inputs.end(), captures.begin(), captures.end());
            NodeTypeMetaData meta;
            meta.display_name = "reduce_ordered";
            meta.input_schema = input_schema;
            meta.output_schema = child.output_schema;
            if (!captures.empty()) { configure_passive_transport_inputs(meta, inputs); }
            auto builder = single_nested_graph_node(std::move(meta), reduce_child(child));
            builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(input_schema, inputs));
            if (captures.empty()) {
                accumulator = w.add_unique_node(typeid(CompiledReduceSite), std::move(builder), inputs, {});
            } else {
                const auto refs = reduce_input_refs(inputs, passive_captures, 2);
                accumulator = w.add_unique_node(typeid(CompiledReduceSite), std::move(builder), refs, {});
            }
        }
        return accumulator;
    }
}

WiringPortRef compiled::reduce_(Wiring &w, WiringPortRef collection, CompiledSubGraph child,
                                std::optional<WiringPortRef> zero, ReduceOrder order,
                                ReduceZeroPolicy zero_policy)
{
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.dereference(collection.schema);
    if (!schema || (schema->kind != TSTypeKind::TSD && schema->kind != TSTypeKind::TSL &&
                    schema->kind != TSTypeKind::TSS)) {
        throw std::invalid_argument("reduce_: requires a dictionary, list, or set");
    }
    const bool ordered = order == ReduceOrder::Ordered;
    if (ordered && schema->kind == TSTypeKind::TSS) {
        throw std::invalid_argument("reduce_: ordered reduction is not supported for sets");
    }
    if (schema->kind == TSTypeKind::TSS &&
        (schema->value_type == nullptr || schema->value_type->element_type == nullptr)) {
        throw std::invalid_argument("reduce_: set collection requires a concrete element type");
    }
    collection = graph_wiring_detail::adapt_source_for_input(w, schema, std::move(collection));
    if (!child.external_service_inputs.empty()) {
        throw std::invalid_argument("reduce_: combiner external service inputs are unsupported");
    }
    if (ordered && !zero) { throw std::invalid_argument("reduce_: an ordered fold requires zero"); }
    if (ordered && zero_policy != ReduceZeroPolicy::CombineSingleton) {
        throw std::invalid_argument("reduce_: empty-only zero applies only to associative reductions");
    }
    if (ordered && schema->kind == TSTypeKind::TSD && schema->key_type() != scalar_descriptor<Int>::value_meta()) {
        throw std::invalid_argument("reduce_: an ordered dictionary requires contiguous integer keys");
    }
    const auto *element = schema->kind == TSTypeKind::TSS
        ? registry.ts(schema->value_type->element_type)
        : schema->element_ts();
    if (zero) {
        const auto *zero_type = registry.dereference(zero->schema);
        if (!ordered && !time_series_value_equivalent(element, zero_type)) {
            throw std::invalid_argument("reduce_: zero must match the collection element");
        }
        *zero = graph_wiring_detail::adapt_source_for_input(w, zero_type, std::move(*zero));
        if (zero->is_structural_source()) {
            *zero = wire<stdlib::pass_through_node>(w, Port<void>{w, std::move(*zero)}).erased();
        }
    }
    const auto *result = ordered ? zero->schema : element;
    check_child_inputs(child, std::array{result, element});
    if (!child.output_schema || !time_series_value_equivalent(child.output_schema, result)) {
        throw std::invalid_argument("reduce_: the combiner output must match the accumulator");
    }
    auto captures = std::move(child.captured_inputs);
    std::vector<const TSValueTypeMetaData *> capture_schemas(child.input_schemas.begin() + 2,
                                                           child.input_schemas.end());
    const auto passive_captures = materialize_structural_broadcast_inputs(w, captures, capture_schemas, {});
    if (ordered && schema->kind == TSTypeKind::TSL && !schema->is_unbounded_tsl()) {
        return ordered_fixed_list(w, collection, schema, *zero, child, captures, passive_captures);
    }
    ReduceInputFields fields{{"ts", schema}};
    std::vector<WiringPortRef> inputs{std::move(collection)};
    if (zero) {
        fields.emplace_back("zero", zero->schema);
        inputs.push_back(std::move(*zero));
    }
    const auto first_capture = inputs.size();
    append_reduce_captures(fields, captures);
    inputs.insert(inputs.end(), std::make_move_iterator(captures.begin()), std::make_move_iterator(captures.end()));
    NodeTypeMetaData meta;
    meta.display_name = ordered ? "reduce_ordered" : "reduce";
    meta.input_schema = registry.un_named_tsb(fields);
    meta.output_schema = result;
    const auto *input_schema = meta.input_schema;
    if (inputs.size() != first_capture) { configure_passive_transport_inputs(meta, inputs); }
    NodeBuilder builder = ordered
        ? ordered_reduce_node(std::move(meta), OrderedReduceNodeSpec{.child = reduce_child(std::move(child))})
        : reduce_node(std::move(meta),
                      ReduceNodeSpec{.child = reduce_child(std::move(child)),
                                     .has_zero = zero.has_value(),
                                     .combine_singleton_with_zero =
                                         zero_policy == ReduceZeroPolicy::CombineSingleton});
    builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(input_schema, inputs));
    if (inputs.size() == first_capture) {
        return w.add_unique_node(typeid(CompiledReduceSite), std::move(builder), inputs, {});
    }
    const auto refs = reduce_input_refs(inputs, passive_captures, first_capture);
    return w.add_unique_node(typeid(CompiledReduceSite), std::move(builder), refs, {});
}

WiringPortRef compiled::tsl_element(Wiring &w, WiringPortRef collection, std::size_t index)
{
    return subgraph_wiring_detail::project_tsl_element(&w, std::move(collection), index);
}

WiringPortRef subgraph_wiring_detail::project_tsl_element(Wiring *wiring, WiringPortRef collection,
                                                        std::size_t index)
{
    if (collection.is_unbound_source() || collection.schema == nullptr)
    {
        throw std::logic_error("tsl_element: the TSL port is unbound");
    }
    collection.arg_tag = WiringPortRef::ArgTag::None;

    auto &registry = TypeRegistry::instance();
    const bool reference_backed = collection.schema->kind == TSTypeKind::REF;
    const auto *tsl_schema = reference_backed ? collection.schema->referenced_ts() : collection.schema;
    if (tsl_schema == nullptr || tsl_schema->kind != TSTypeKind::TSL)
    {
        throw std::invalid_argument("tsl_element: collection must be a TSL");
    }
    const auto *element_schema = tsl_schema->element_ts();

    const bool fixed_size = !tsl_schema->is_unbounded_tsl();
    if (fixed_size && index >= tsl_schema->fixed_size())
    {
        throw std::out_of_range("tsl_element: index is out of range for the fixed TSL");
    }
    if (!fixed_size && index > static_cast<std::size_t>(std::numeric_limits<Int>::max()))
    {
        throw std::out_of_range("tsl_element: index exceeds supported range");
    }
    if (fixed_size && !reference_backed)
    {
        return tsl_element_ref(collection, index, element_schema);
    }

    const auto *output_schema = registry.ref(element_schema);
    if (collection.is_null_source()) { return WiringPortRef::null_source(output_schema); }
    if (wiring == nullptr) { throw std::logic_error("Port does not carry a wiring context"); }
    Wiring &w = *wiring;
    if (fixed_size)
    {
        return graph_wiring_detail::project_reference_child(w, collection, index, element_schema);
    }
    if (collection.is_structural_source())
    {
        throw std::invalid_argument("tsl_element: growing TSL cannot be a structural source");
    }

    const auto *ref_tsl_schema = registry.ref(tsl_schema);
    std::array<WiringPortRef, 2> inputs{
        graph_wiring_detail::adapt_source_for_input(w, ref_tsl_schema, collection),
        graph_wiring_detail::adapt_source_for_input(w, tsl_schema, std::move(collection)),
    };

    const auto *input_schema = registry.un_named_tsb({{"designation", ref_tsl_schema}, {"ts", tsl_schema}});
    const auto *scalar_schema = registry.un_named_bundle({{"index", scalar_descriptor<Int>::value_meta()}});

    Value scalars = graph_wiring_detail::make_concrete_scalars(w, scalar_schema);
    scalars.as_bundle().begin_mutation()["index"].set(static_cast<Int>(index));

    WiringNodeSchema node_schema;
    node_schema.input  = input_schema;
    node_schema.output = output_schema;
    node_schema.scalar = scalar_schema;

    return w.add_node(
        std::type_index(typeid(CompiledTslElementNode)), node_schema,
        std::span<const WiringPortRef>{inputs.data(), inputs.size()}, std::move(scalars),
        [&]() {
            ResolutionMap resolution;
            resolution.bind_ts("E", element_schema);
            NodeBuilder builder;
            builder.implementation<CompiledTslElementNode>(resolution);
            builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
                input_schema, std::span<const WiringPortRef>{inputs.data(), inputs.size()}));
            return builder;
        });
}

WiringPortRef compiled::tsl_element(Wiring &w, WiringPortRef collection, WiringPortRef index)
{
    if (collection.is_unbound_source() || collection.schema == nullptr)
    {
        throw std::logic_error("tsl_element: the TSL port is unbound");
    }
    if (index.is_unbound_source() || index.schema == nullptr)
    {
        throw std::logic_error("tsl_element: the index port is unbound");
    }
    collection.arg_tag = WiringPortRef::ArgTag::None;
    index.arg_tag = WiringPortRef::ArgTag::None;

    auto &registry = TypeRegistry::instance();
    const auto *tsl_schema = collection.schema->kind == TSTypeKind::REF
        ? collection.schema->referenced_ts()
        : collection.schema;
    if (tsl_schema == nullptr || tsl_schema->kind != TSTypeKind::TSL)
    {
        throw std::invalid_argument("tsl_element: collection must be a TSL");
    }
    const auto *index_schema = registry.dereference(index.schema);
    if (index_schema != ts_type<TS<Int>>())
    {
        throw std::invalid_argument("tsl_element: index must be TS<Int>");
    }

    const auto *element_schema = tsl_schema->element_ts();
    const auto *output_schema = registry.ref(element_schema);
    if (collection.is_null_source() || index.is_null_source())
    {
        return WiringPortRef::null_source(output_schema);
    }
    if (tsl_schema->is_unbounded_tsl() && collection.is_structural_source())
    {
        throw std::invalid_argument("tsl_element: growing TSL cannot be a structural source");
    }

    const auto *ref_tsl_schema = registry.ref(tsl_schema);
    WiringPortRef designation = collection.is_structural_source()
        ? WiringPortRef::null_source(ref_tsl_schema)
        : graph_wiring_detail::adapt_source_for_input(w, ref_tsl_schema, collection);
    std::array<WiringPortRef, 3> inputs{
        std::move(designation),
        graph_wiring_detail::adapt_source_for_input(w, tsl_schema, std::move(collection)),
        graph_wiring_detail::adapt_source_for_input(w, ts_type<TS<Int>>(), std::move(index)),
    };

    const auto *input_schema = registry.un_named_tsb(
        {{"designation", ref_tsl_schema}, {"ts", tsl_schema}, {"key", ts_type<TS<Int>>()}});

    WiringNodeSchema node_schema;
    node_schema.input  = input_schema;
    node_schema.output = output_schema;

    return w.add_node(
        std::type_index(typeid(CompiledTslElementByIndexNode)), node_schema,
        std::span<const WiringPortRef>{inputs.data(), inputs.size()}, Value{},
        [&]() {
            ResolutionMap resolution;
            resolution.bind_ts("E", element_schema);
            resolution.bind_size("N", tsl_schema->fixed_size());
            NodeBuilder builder;
            builder.implementation<CompiledTslElementByIndexNode>(resolution);
            builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
                input_schema, std::span<const WiringPortRef>{inputs.data(), inputs.size()}));
            return builder;
        });
}
}
