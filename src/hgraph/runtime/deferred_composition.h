#ifndef HGRAPH_RUNTIME_DEFERRED_COMPOSITION_H
#define HGRAPH_RUNTIME_DEFERRED_COMPOSITION_H

#include <hgraph/runtime/global_state.h>
#include <hgraph/runtime/nested_graph_node.h>
#include <hgraph/runtime/node.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/value/any_ops.h>
#include <hgraph/types/value/mutable_container_ops.h>
#include <hgraph/types/value/value_builder.h>

#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

namespace hgraph::runtime_detail
{
    struct DeferredCompositionResult
    {
        SingleNestedGraphNodeSpec spec{};
        Value                     composition_state{};
    };

    [[nodiscard]] inline DeferredCompositionResult compose_deferred_child(
        const NodeView &view,
        const std::function<SingleNestedGraphNodeSpec(GlobalStateView)> &compose,
        std::string_view owner_label,
        const Value *restored_state = nullptr)
    {
        if (restored_state != nullptr)
        {
            if (!restored_state->has_value() || !restored_state->view().is_map())
            {
                throw std::invalid_argument(
                    "component checkpoint: deferred " + std::string{owner_label} +
                    " child requires a composition-state map");
            }
            Value saved{restored_state->view()};
            GlobalState state;
            const auto saved_map = saved.view().as_map();
            for (const auto [key, boxed] : saved_map)
            {
                state.view().set(key.checked_as<Str>(), boxed.as_any().get());
            }
            Value captured_state{state.as_value()};
            auto spec = compose(state.view());
            for (const auto &[key, binding] : spec.prepared_global_entries)
            {
                static_cast<void>(view.graph().global_state().prepare(key, binding));
            }
            return DeferredCompositionResult{
                .spec              = std::move(spec),
                .composition_state = std::move(captured_state),
            };
        }

        struct CompositionCapture
        {
            GlobalState                     state{};
            GlobalStateView                 source{};
            std::unordered_set<std::string> accessed{};
            std::string_view                owner_label{};
        };

        CompositionCapture capture{
            .source      = view.graph().global_state(),
            .owner_label = owner_label,
        };
        GlobalStateAccessObserver observer{
            .context   = &capture,
            .on_access = [](void *raw, std::string_view key) {
                auto &c = *static_cast<CompositionCapture *>(raw);
                if (!c.accessed.emplace(key).second) { return; }
                const auto original = c.source.get(key);
                if (original.has_value()) { c.state.view().set(key, original); }
            },
            .on_aggregate = [](void *raw) {
                const auto &c = *static_cast<const CompositionCapture *>(raw);
                throw std::invalid_argument(
                    "deferred " + std::string{c.owner_label} +
                    " composition: aggregate GlobalState reads "
                    "(size/as_value/is_prepared/copy_from) cannot be checkpointed; "
                    "use keyed reads so recovery can capture them");
            },
        };
        auto spec = compose(capture.source.with_access_observer(&observer));
        return DeferredCompositionResult{
            .spec              = std::move(spec),
            .composition_state = Value{capture.state.as_value()},
        };
    }

    struct DeferredMapPayload
    {
        Value              membership{};
        std::vector<Value> composition_states{};
    };

    [[nodiscard]] inline Value box_deferred_payload_entry(Value content)
    {
        const ValueTypeRef any_type = ValuePlanFactory::instance().type_for(TypeRegistry::instance().any());
        Value box{any_type};
        box.as_any().begin_mutation().set(std::move(content));
        return box;
    }

    [[nodiscard]] inline Value encode_deferred_map_payload(
        Value membership,
        std::vector<Value> composition_states)
    {
        const ValueTypeRef any_type = ValuePlanFactory::instance().type_for(TypeRegistry::instance().any());
        ListBuilder payload{any_type};
        payload.push_back(box_deferred_payload_entry(Value{Int{2}}));
        payload.push_back(box_deferred_payload_entry(std::move(membership)));
        for (Value &state : composition_states)
        {
            payload.push_back(box_deferred_payload_entry(std::move(state)));
        }
        return payload.build();
    }

    [[nodiscard]] inline DeferredMapPayload decode_deferred_map_payload(
        const Value &payload,
        std::size_t expected_children,
        std::string_view owner_label)
    {
        if (!payload.has_value() || !payload.view().is_list())
        {
            throw std::invalid_argument(
                "component checkpoint: deferred " + std::string{owner_label} +
                " requires a deferred checkpoint payload");
        }
        const auto items = payload.as_list();
        if (items.size() != 2 + expected_children)
        {
            throw std::invalid_argument(
                "component checkpoint: deferred " + std::string{owner_label} +
                " composition-state count does not match its children");
        }
        const auto unwrap = [&](std::size_t index) -> ValueView {
            const auto entry = items.at(index);
            if (!entry.is_any())
            {
                throw std::invalid_argument(
                    "component checkpoint: deferred " + std::string{owner_label} +
                    " payload entry has unexpected representation");
            }
            return entry.as_any().get();
        };
        const ValueView version = unwrap(0);
        if (!version.has_value() || version.schema() != scalar_descriptor<Int>::value_meta() ||
            version.checked_as<Int>() != 2)
        {
            throw std::invalid_argument(
                "component checkpoint: deferred " + std::string{owner_label} +
                " payload version differs");
        }
        DeferredMapPayload result;
        const ValueView membership = unwrap(1);
        if (membership.has_value()) { result.membership = Value{membership}; }
        result.composition_states.reserve(expected_children);
        for (std::size_t index = 0; index < expected_children; ++index)
        {
            const ValueView state = unwrap(2 + index);
            if (!state.has_value() || !state.is_map())
            {
                throw std::invalid_argument(
                    "component checkpoint: deferred " + std::string{owner_label} +
                    " child requires a composition-state map");
            }
            result.composition_states.emplace_back(state);
        }
        return result;
    }
}  // namespace hgraph::runtime_detail

#endif  // HGRAPH_RUNTIME_DEFERRED_COMPOSITION_H
