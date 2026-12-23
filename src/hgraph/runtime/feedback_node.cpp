#include "../types/time_series/detail/sampled_move.h"

#include <hgraph/runtime/feedback_node.h>

#include <hgraph/runtime/graph.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_input/bundle_view.h>
#include <hgraph/types/time_series/ts_input/base_view.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/types/time_series/ts_output/base_view.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_view.h>
#include <hgraph/util/date_time.h>

#include "../types/metadata/detail/window_change.h"

#include <array>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace hgraph
{
    namespace
    {
        void validate_feedback_schema(const TSValueTypeMetaData &schema)
        {
            if (schema.delta_value_schema == nullptr)
            {
                throw std::invalid_argument("feedback node requires a time-series delta value schema");
            }
        }

        [[nodiscard]] bool try_copy_feedback_state(
            const ValueView &state, const ValueView &source)
        {
            if (!state.can_begin_mutation() || !source.has_value()) { return false; }

            const auto target_binding = state.binding();
            const auto source_binding = source.binding();
            if (!target_binding || !source_binding ||
                !target_binding.ops_ref().accepts_source(
                    target_binding, source_binding))
            {
                return false;
            }

            auto mutation = state.begin_mutation();
            target_binding.ops_ref().copy_assign_from(
                target_binding, mutation.mutable_data(),
                source_binding, source.data());
            return true;
        }

        /**
         * The native delta plan of a feedback pair: when the feedback source's
         * planned delta state is a trivially copyable atomic (TS[int],
         * TS[float], TS[bool], TS[datetime], ...), the delta the sink
         * observes and the value the source publishes are the same bytes.
         * Resolved once per start from the state's binding; a per-tick
         * ``try_native_value_memory`` against ``ops`` keeps the path exact (a
         * sampled rebind or a polymorphic delta falls back to the general
         * binding-aware copy below, as before).
         */
        struct NativeDeltaPlan
        {
            const ValueOps *ops{nullptr};
            std::size_t     size{0};

            [[nodiscard]] bool ready() const noexcept { return ops != nullptr && size != 0; }
        };

        [[nodiscard]] NativeDeltaPlan native_delta_plan_for(const ValueView &state) noexcept
        {
            if (!state.has_value()) { return {}; }
            const ValueTypeRef binding = state.binding();
            const auto *plan = binding ? binding.plan() : nullptr;
            if (plan == nullptr || !plan->trivially_copyable ||
                plan->composite_kind_tag != MemoryUtils::CompositeKind::None || plan->layout.size == 0)
            {
                return {};
            }
            return NativeDeltaPlan{binding.ops(), plan->layout.size};
        }

        /** True when ``state`` still carries the planned native binding (the
            general path may replace it with captured compact storage). */
        [[nodiscard]] bool state_matches(const ValueView &state, const NativeDeltaPlan &plan) noexcept
        {
            return state.has_value() && state.binding().ops() == plan.ops && state.can_begin_mutation();
        }

        void start_feedback_source_with_initial_delta(const NodeView &view, DateTime start_time)
        {
            const ValueView state = view.state();
            if (!try_copy_feedback_state(state, view.scalars()))
            {
                view.replace_state(view.scalars().clone());
            }

            if (GraphValue *graph = view.graph_value(); graph != nullptr)
            {
                graph->schedule_node(view.node_index(), start_time);
            }
        }

        /**
         * Node-private runtime cache of the feedback source. Its output is
         * embedded in the node's storage, so for a native atomic output the
         * value memory and the tracking record are start-time facts; the
         * per-tick publish is then a copy of the planned delta state plus
         * ``record_modified``, exactly what ``Out<TS<T>>::set`` does, instead
         * of a mutation scope and the erased ``copy_value_from``.
         */
        struct FeedbackSourceCache
        {
            NativeDeltaPlan plan{};
            void           *value_memory{nullptr};
            TSDataTracking *tracking{nullptr};

            [[nodiscard]] bool ready() const noexcept { return value_memory != nullptr && tracking != nullptr; }
        };

        [[nodiscard]] FeedbackSourceCache *feedback_source_cache(const NodeView &view) noexcept
        {
            return static_cast<FeedbackSourceCache *>(view.runtime_cache());
        }

        void resolve_feedback_source_cache(const NodeView &view, DateTime evaluation_time)
        {
            FeedbackSourceCache *cache = feedback_source_cache(view);
            if (cache == nullptr) { return; }
            *cache = FeedbackSourceCache{};
            const NativeDeltaPlan plan = native_delta_plan_for(view.state());
            if (!plan.ready()) { return; }
            const TSOutputView output = view.output(evaluation_time);  // owns the data view below
            const TSDataView  &data   = output.data_view();
            const void *memory = data.try_native_value_memory(plan.ops);
            if (memory == nullptr) { return; }
            const auto &ops = data.ops();
            TSDataTracking *tracking = ops.mutable_tracking_impl(ops.context, data.mutable_data());
            if (tracking == nullptr) { return; }
            cache->plan         = plan;
            cache->value_memory = const_cast<void *>(memory);
            cache->tracking     = tracking;
        }

        void start_feedback_source(const NodeView &view, DateTime start_time)
        {
            resolve_feedback_source_cache(view, start_time);
        }

        void start_feedback_source_with_initial_delta_cached(const NodeView &view, DateTime start_time)
        {
            start_feedback_source_with_initial_delta(view, start_time);
            resolve_feedback_source_cache(view, start_time);
        }

        void stop_feedback_source(const NodeView &view, DateTime)
        {
            if (FeedbackSourceCache *cache = feedback_source_cache(view); cache != nullptr)
            {
                *cache = FeedbackSourceCache{};
            }
        }

        void evaluate_feedback_source(const NodeView &view, DateTime evaluation_time)
        {
            if (const FeedbackSourceCache *cache = feedback_source_cache(view);
                cache != nullptr && cache->ready())
            {
                const ValueView state = view.state();
                if (state_matches(state, cache->plan))
                {
                    std::memcpy(cache->value_memory, state.data(), cache->plan.size);
                    if (cache->tracking->record_modified(evaluation_time))
                    {
                        cache->tracking->parent.notify_child_modified(evaluation_time);
                    }
                    return;
                }
            }
            apply_delta(view.output(evaluation_time), view.state());
        }

        void evaluate_window_feedback_source(const NodeView &view, DateTime evaluation_time)
        {
            ts_data_detail::apply_window_feedback_delta(view.output(evaluation_time), view.state());
        }

        /**
         * Node-private runtime cache of the feedback sink (planned as the
         * ``runtime_cache`` component). The sink's ``ts_self`` input is wired
         * by the framework to the feedback source's own output and never
         * rebinds, so the source node's index is a start-time fact; the sink
         * and its source are always nodes of the SAME graph, so the sink's own
         * graph pointer (kept current by ``attach_nodes``) locates the source
         * without caching a graph handle. ``ts_route`` is the prepared slot
         * route of the delta input (RFC 0008 stage 5), re-checked per use like
         * every prepared route. Acquired after input activation in the start
         * callback, cleared in stop; an unset cache falls back to the
         * per-tick resolution.
         */
        struct FeedbackSinkCache
        {
            detail::PreparedInputSlotRoute ts_route{};
            std::size_t                    source_index{0};
            bool                           source_resolved{false};
            NativeDeltaPlan                plan{};
            /** The source state's native payload the last native copy wrote
                into (the stage-6 route idea for the feedback pair): the next
                tick writes there again when the state still presents that
                payload with the planned ops, which two loads re-check; a
                state the general path replaced fails the check and the slow
                step (mutation scope, memcpy) re-resolves it. */
            void                          *state_memory{nullptr};
        };

        [[nodiscard]] FeedbackSinkCache *feedback_sink_cache(const NodeView &view) noexcept
        {
            return static_cast<FeedbackSinkCache *>(view.runtime_cache());
        }

        /** The native sink step: the observed delta's bytes into the planned
            state, when the input exposes native memory of the planned ops and
            the state still carries that binding. False means take the
            general path. */
        [[nodiscard]] bool try_copy_native_feedback_delta(const NodeView &source_node, const TSInputView &ts,
                                                          FeedbackSinkCache &cache)
        {
            const NativeDeltaPlan &plan = cache.plan;
            if (!plan.ready()) { return false; }
            const void *delta = ts.try_native_value_memory(plan.ops);
            if (delta == nullptr) { return false; }
            const ValueView state = source_node.state();
            // The common tick: the state still presents the payload the last
            // native copy proved mutable, with the planned ops, so the bytes
            // go straight in without re-opening a mutation scope on the view.
            if (cache.state_memory != nullptr && state.data() == cache.state_memory &&
                state.binding().ops() == plan.ops)
            {
                std::memcpy(cache.state_memory, delta, plan.size);
                return true;
            }
            if (!state_matches(state, plan))
            {
                cache.state_memory = nullptr;
                return false;
            }
            void *memory = state.begin_mutation().mutable_data();
            std::memcpy(memory, delta, plan.size);
            cache.state_memory = memory;
            return true;
        }

        void copy_feedback_delta(const NodeView &source_node, const TSInputView &ts)
        {
            // Copy through the already-planned source state when its binding
            // accepts the observed delta. This is intentionally binding-aware:
            // a polymorphic TS[Base] may expose a concrete Derived delta, whose
            // schema differs while remaining a valid source for the graph's
            // closed Base realization. A sampled rebind can expose the current-
            // value schema instead of the delta schema, so retain capture_delta
            // as the general fallback. That fallback may replace the planned
            // state with immutable compact storage, in which case a later tick
            // must capture again rather than request a mutation view.
            const ValueView state = source_node.state();
            if (!try_copy_feedback_state(state, ts.delta_value()))
            {
                source_node.replace_state(capture_delta(ts));
            }
        }

        [[nodiscard]] NodeView resolve_feedback_source(const TSInputView &ts_self)
        {
            TSOutputView source_out  = ts_self.bound_output();
            NodeView   source_node   = source_out.owner_node();
            if (!source_node.valid())
            {
                throw std::logic_error("feedback sink could not recover the feedback source node");
            }
            if (!source_node.has_state())
            {
                throw std::logic_error("feedback sink target node has no delta state");
            }
            return source_node;
        }

        void start_feedback_sink(const NodeView &view, DateTime evaluation_time)
        {
            FeedbackSinkCache *cache = feedback_sink_cache(view);
            if (cache == nullptr) { return; }
            *cache = FeedbackSinkCache{};
            auto root = view.input(evaluation_time);
            if (detail::has_input_children(root.data_view())) { cache->ts_route = root.prepare_child_route(0); }
            // A source that cannot be resolved here is left to the evaluate
            // fallback, which reports it exactly as the uncached path did.
            auto               bundle     = root.as_bundle();
            const TSInputView  ts_self    = bundle[1];
            const TSOutputView source_out = ts_self.bound_output();
            const NodeView     source_node = source_out.owner_node();
            if (source_node.valid() && source_node.has_state() && source_node.graph_value() != nullptr &&
                source_node.graph_value() == view.graph_value())
            {
                cache->source_index    = source_node.node_index();
                cache->source_resolved = true;
                cache->plan            = native_delta_plan_for(source_node.state());
            }
        }

        void stop_feedback_sink(const NodeView &view, DateTime)
        {
            if (FeedbackSinkCache *cache = feedback_sink_cache(view); cache != nullptr)
            {
                *cache = FeedbackSinkCache{};
            }
        }

        template <bool ReplicateWindows>
        [[nodiscard]] bool store_feedback_delta(const NodeView &source, const TSInputView &input,
                                                FeedbackSinkCache *cache)
        {
            if constexpr (ReplicateWindows)
            {
                auto change = ts_data_detail::capture_window_feedback_delta(input);
                if (!change.has_value()) { return false; }
                source.replace_state(std::move(change));
            }
            else if (cache == nullptr || !try_copy_native_feedback_delta(source, input, *cache))
            {
                if (input.valid())
                {
                    if (auto change = ts_data_detail::capture_with_lost_children(input))
                    {
                        source.replace_state(std::move(*change));
                    }
                    else { copy_feedback_delta(source, input); }
                }
                else if (has_change_to_forward(input)) { source.replace_state(capture_change_to_forward(input)); }
                else { return false; }
            }
            return true;
        }

        template <bool ReplicateWindows>
        void evaluate_feedback_sink(const NodeView &view, DateTime evaluation_time)
        {
            auto root = view.input(evaluation_time);
            if (FeedbackSinkCache *cache = feedback_sink_cache(view);
                cache != nullptr && cache->source_resolved)
            {
                GraphValue *graph = view.graph_value();
                if (graph != nullptr)
                {
                    const TSInputView ts = [&]() -> TSInputView {
                        if (cache->ts_route.ready()) { return root.child_from_prepared(cache->ts_route); }
                        auto bundle = root.as_bundle();  // lvalue: the bundle accessor is &-qualified
                        return bundle[0];
                    }();
                    const NodeView source_node = graph->view().node_at(cache->source_index);
                    if (store_feedback_delta<ReplicateWindows>(source_node, ts, cache))
                    {
                        graph->schedule_node(cache->source_index, evaluation_time + MIN_TD);
                    }
                    return;
                }
            }

            auto     bundle      = root.as_bundle();
            auto     ts          = bundle[0];
            NodeView source_node = resolve_feedback_source(bundle[1]);
            if (!store_feedback_delta<ReplicateWindows>(source_node, ts, nullptr)) { return; }

            GraphValue *graph = source_node.graph_value();
            if (graph == nullptr)
            {
                throw std::logic_error("feedback sink target node is not attached to a graph");
            }
            graph->schedule_node(source_node.node_index(), evaluation_time + MIN_TD);
        }

        [[nodiscard]] const TSValueTypeMetaData *feedback_sink_input_schema(
            const TSValueTypeMetaData &schema)
        {
            return TypeRegistry::instance().un_named_tsb({
                {"ts", &schema},
                {"ts_self", &schema},
            });
        }

        [[nodiscard]] TSEndpointSchema feedback_sink_endpoint_schema(
            const TSValueTypeMetaData &input_schema,
            const TSValueTypeMetaData &schema)
        {
            return TSEndpointSchema::non_peered(
                &input_schema,
                {
                    TSEndpointSchema::peered(&schema),
                    TSEndpointSchema::peered(&schema),
                });
        }
    }  // namespace

    NodeBuilder make_feedback_source_node(const TSValueTypeMetaData &output_schema,
                                          bool has_initial_delta)
    {
        validate_feedback_schema(output_schema);

        NodeTypeMetaData schema;
        schema.display_name  = "feedback_source";
        schema.output_schema = &output_schema;
        schema.state_schema  = output_schema.delta_value_schema;
        schema.scalar_schema = has_initial_delta ? output_schema.delta_value_schema : nullptr;
        schema.node_kind     = NodeKind::PullSource;

        NodeCallbacks callbacks;
        callbacks.start    = has_initial_delta ? &start_feedback_source_with_initial_delta_cached
                                               : &start_feedback_source;
        callbacks.evaluate = output_schema.contains_window() ? &evaluate_window_feedback_source
                                                               : &evaluate_feedback_source;
        callbacks.stop     = &stop_feedback_source;

        const std::array cache_field{NodeStorageField{
            .name = node_runtime_cache_field,
            .plan = &MemoryUtils::plan_for<FeedbackSourceCache>(),
        }};
        NodeTypeDescriptor descriptor;
        descriptor.storage_plan = &node_storage_plan_for(schema, cache_field);
        descriptor.schema       = std::move(schema);
        descriptor.callbacks    = std::move(callbacks);
        return NodeBuilder::from_descriptor(std::move(descriptor));
    }

    NodeBuilder make_feedback_sink_node(const TSValueTypeMetaData &schema)
    {
        validate_feedback_schema(schema);

        const TSValueTypeMetaData *input_schema = feedback_sink_input_schema(schema);

        NodeTypeMetaData node_schema;
        node_schema.display_name = "feedback_sink";
        node_schema.input_schema = input_schema;
        node_schema.node_kind    = NodeKind::Sink;
        node_schema.active_inputs = std::vector<std::size_t>{0};
        // A set or dictionary that loses its source is invalid, and what it
        // held has to go, also in a bundle or list (hgraph#2466, hgraph#2490).
        const bool reports_loss = detail::contains_keyed(&schema) && !schema.contains_window();
        node_schema.valid_inputs = reports_loss ? std::vector<std::size_t>{} : std::vector<std::size_t>{0};

        NodeCallbacks callbacks;
        callbacks.start    = &start_feedback_sink;
        callbacks.evaluate = schema.contains_window() ? &evaluate_feedback_sink<true> : &evaluate_feedback_sink<false>;
        callbacks.stop     = &stop_feedback_sink;

        const std::array cache_field{NodeStorageField{
            .name = node_runtime_cache_field,
            .plan = &MemoryUtils::plan_for<FeedbackSinkCache>(),
        }};
        NodeTypeDescriptor descriptor;
        descriptor.storage_plan = &node_storage_plan_for(node_schema, cache_field);
        descriptor.schema       = std::move(node_schema);
        descriptor.callbacks    = std::move(callbacks);
        return NodeBuilder::from_descriptor(std::move(descriptor),
                                            feedback_sink_endpoint_schema(*input_schema, schema));
    }
}  // namespace hgraph
