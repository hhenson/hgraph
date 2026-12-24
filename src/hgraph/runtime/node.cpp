#include <hgraph/runtime/node.h>

#include "../types/time_series/ts_data/deferred_publish.h"

#include "registry_snapshot_detail.h"
#include "window_expiry_subscriptions.h"

#include <hgraph/runtime/executor.h>
#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/node_error.h>
#include <hgraph/runtime/canonical_error.h>
#include <hgraph/types/metadata/debug_descriptor.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_record_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/notifiable.h>
#include <hgraph/types/time_series/ts_input/detail.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <deque>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace hgraph
{
    NodeSchedulerCheckpoint NodeScheduler::capture_checkpoint(DateTime cut) const
    {
        require_state("capture_checkpoint");
        NodeSchedulerCheckpoint image;
        for (const auto &event : state_->pending_events())
            if (event.first > cut) { image.events.push_back(event); }
        return image;
    }

    void NodeScheduler::validate_checkpoint(const NodeSchedulerCheckpoint &image, DateTime restart)
    {
        (void)checkpoint_state(image, restart);
    }

    void NodeScheduler::restore_checkpoint(const NodeSchedulerCheckpoint &image) const
    {
        require_state("restore_checkpoint");
        auto restored = checkpoint_state(image, now_);
        *state_ = std::move(restored);
        const auto events = state_->pending_events();
        update_graph_wake(events.empty() ? MIN_DT : events.front().first);
    }

    void NodeScheduler::update_graph_wake(DateTime when) const
    {
        if (graph_ != nullptr) { graph_->view().set_scheduler_wake(node_index_, when); }
    }

    namespace
    {
        // Delivery records remain available to due/tag queries until advance().
        // During start, a request for the first evaluation is still pending.
        std::span<const NodeSchedulerState::Event> pending_for_next_wake(
            const NodeSchedulerState *state, DateTime now, bool started) noexcept
        {
            if (!state) { return {}; }
            const auto events = state->pending_events();
            if (!started || events.empty() || events.front().first > now) { return events; }
            const auto next = std::ranges::upper_bound(events, now, {}, &NodeSchedulerState::Event::first);
            return {next, events.end()};
        }
    }

    DateTime NodeScheduler::next_scheduled_time() const noexcept
    {
        const auto pending = pending_for_next_wake(state_, now_, started_);
        return pending.empty() ? MIN_DT : pending.front().first;
    }

    bool NodeScheduler::is_scheduled() const noexcept
    {
        return !pending_for_next_wake(state_, now_, started_).empty();
    }

    bool NodeScheduler::is_scheduled_now() const noexcept
    {
        return state_ && !state_->pending_events().empty() && state_->pending_events().front().first == now_;
    }

    bool NodeScheduler::has_tag(std::string_view tag) const
    {
        return state_ != nullptr && state_->tags.contains(std::string{tag});
    }

    DateTime NodeScheduler::tag_time(std::string_view tag, DateTime default_time) const
    {
        if (state_ == nullptr) { return default_time; }
        const auto it = state_->tags.find(std::string{tag});
        return it != state_->tags.end() ? it->second : default_time;
    }

    DateTime NodeScheduler::pop_tag(std::string_view tag, DateTime default_time) const
    {
        require_state("pop_tag");
        const auto it = state_->tags.find(std::string{tag});
        if (it == state_->tags.end()) { return default_time; }
        const DateTime when = it->second;
        const bool pending = !started_ || when != now_;
        if (pending) { state_->erase_event({when, it->first}); }
        state_->tags.erase(it);
        if (pending) { update_graph_wake(next_scheduled_time()); }
        return when;
    }

    bool NodeScheduler::schedule(DateTime when, std::optional<std::string> tag,
                  bool on_wall_clock) const
    {
        require_state("schedule");
        on_wall_clock = on_wall_clock && supports_wall_clock_;
        const DateTime reference_now = scheduling_time(on_wall_clock);
        // Started: only the future. Not yet started: the start cycle onward.
        // A wall-clock alarm that is already due is delivered on the next
        // evaluatable cycle rather than dropped: the wall clock may cross
        // the requested time between the caller computing it and this
        // guard re-reading the clock, and dropping the alarm silently
        // kills a self-rescheduling chain (services.rst, wall-clock
        // alarms; matches the Python alarm sweep's max(now, eval + MIN_TD)
        // fire time). A logical-time request that is not in the future is
        // dropped, as in Python, but reported to the caller (hgraph#2001).
        if (started_)
        {
            if (when <= reference_now)
            {
                if (!on_wall_clock) { return false; }
                when = std::max(now_ + MIN_TD, reference_now);
            }
        }
        else if (when < reference_now)
        {
            if (!on_wall_clock) { return false; }
            when = reference_now;
        }

        // Any string, the empty one included, is a tag (Python: ``tag is not
        // None``); only std::nullopt is untagged.
        if (tag.has_value())
        {
            if (const auto it = state_->tags.find(*tag); it != state_->tags.end())
            {
                if (!started_ || it->second != now_) { state_->erase_event({it->second, *tag}); }
            }
        }

        if (tag.has_value()) { state_->tags[*tag] = when; }  // only tagged events are indexed
        state_->insert_event({when, std::move(tag)});
        update_graph_wake(next_scheduled_time());
        return true;
    }

    void NodeScheduler::un_schedule(const std::string &tag) const
    {
        require_state("un_schedule");
        (void)pop_tag(tag);
    }

    void NodeScheduler::un_schedule() const
    {
        require_state("un_schedule");
        const auto pending = pending_for_next_wake(state_, now_, started_);
        if (pending.empty()) { return; }
        const auto &next = pending.front();
        if (next.second.has_value()) { state_->tags.erase(*next.second); }
        if (&next == &state_->pending_events().front()) { state_->pop_event(); }
        else { state_->erase_event(next); }
        update_graph_wake(next_scheduled_time());
    }

    void NodeScheduler::reset() const
    {
        require_state("reset");
        if (started_ && is_scheduled_now())
        {
            // Keep the delivery record through this evaluation even after reset.
            state_->events.resize(state_->events_head + 1);
        }
        else { state_->clear_events(); }
        state_->tags.clear();
        update_graph_wake(MIN_DT);
    }

    void NodeScheduler::advance() const
    {
        if (state_ == nullptr) { return; }
        while (!state_->pending_events().empty() && state_->pending_events().front().first <= now_)
        {
            const auto pending = state_->pending_events();
            const auto &tag = pending.front().second;
            if (tag.has_value())
            {
                const auto it = state_->tags.find(*tag);
                // A delivered tag can already have been re-armed for another time.
                if (it != state_->tags.end() && it->second == pending.front().first) { state_->tags.erase(it); }
            }
            state_->pop_event();
        }
        update_graph_wake(next_scheduled_time());
    }

    void NodeScheduler::defer_due(DateTime when) const noexcept
    {
        if (state_ == nullptr) { return; }
        auto &events = state_->events;
        const auto first = events.begin() + static_cast<std::ptrdiff_t>(state_->events_head);
        for (auto event = first; event != events.end() && event->first <= now_; ++event)
        {
            event->first = when;
            if (!event->second.has_value()) { continue; }
            if (const auto tag = state_->tags.find(*event->second); tag != state_->tags.end()) { tag->second = when; }
        }
        std::sort(first, events.end());
        events.erase(std::unique(first, events.end()), events.end());
    }

    NodeSchedulerState NodeScheduler::checkpoint_state(const NodeSchedulerCheckpoint &image, DateTime restart)
    {
        NodeSchedulerState restored;
        for (const auto &event : image.events)
        {
            if (event.first < restart)
                throw std::runtime_error("node scheduler checkpoint: deadline precedes restart");
            if ((!restored.events.empty() && event <= *restored.events.rbegin()) ||
                (event.second.has_value() && !restored.tags.emplace(*event.second, event.first).second))
                throw std::runtime_error("node scheduler checkpoint: events are unordered or tags are duplicated");
            restored.events.push_back(event);
        }
        return restored;
    }

    bool in_passive_member(const NodeTypeMetaData &schema, std::span<const std::size_t> path)
    {
        // The last member not after ``path`` is the only one that can hold it.
        const auto &members = schema.passive_members;
        const auto  next    = std::ranges::upper_bound(
            members, path, [](const auto &lhs, const auto &rhs) { return std::ranges::lexicographical_compare(lhs, rhs); });
        if (next == members.begin()) { return false; }
        const auto &member = *std::prev(next);
        return member.size() <= path.size() && std::ranges::equal(member, path.first(member.size()));
    }

    void activate_input_position(TSInputView input, const NodeTypeMetaData &schema, std::vector<std::size_t> path)
    {
        if (in_passive_member(schema, path)) { return; }
        const auto &members = schema.passive_members;
        const auto  member  = std::ranges::lower_bound(members, path);
        if (member == members.end() || member->size() < path.size() ||
            !std::equal(path.begin(), path.end(), member->begin()))
        {
            input.make_active();
            return;
        }
        // Only an assembled bundle or fixed list has members of its own.
        const auto visit = [&](auto &&view, std::size_t count) {
            path.push_back(0);
            for (; path.back() < count; ++path.back()) { activate_input_position(view[path.back()], schema, path); }
        };
        const auto *shape = input.schema();
        if (shape->kind == TSTypeKind::TSL)
        {
            auto list = input.as_list();
            visit(list, shape->fixed_size());
        }
        else
        {
            auto bundle = input.as_bundle();
            visit(bundle, shape->field_count());
        }
    }

    namespace wiring_input_activity_detail
    {
        bool schema_activity(const NodeBuilder &builder, std::span<const std::size_t> path)
        {
            if (path.empty()) { throw std::invalid_argument("Input activity requires an input path"); }
            const auto *schema = builder.type().schema();
            const auto &active = schema->active_inputs;
            const auto &structural = schema->structural_inputs;
            if (in_passive_member(*schema, path)) { return false; }
            return !active || std::find(active->begin(), active->end(), path.front()) != active->end() ||
                std::find(structural.begin(), structural.end(), path.front()) != structural.end();
        }
    }

    bool NodeBuilder::wiring_input_is_active(std::span<const std::size_t> path) const
    {
        if (!type_) { throw std::logic_error("NodeBuilder has no type"); }
        return type_.ops_ref().wiring_input_activity.is_active(*this, path);
    }

    namespace child_graph_inspection_detail
    {
        void visit_none(const void *, const NodeBuilder &, void *, ChildGraphVisitor) {}
    }

    namespace
    {
        void schedule_node_from_storage(GraphValue *graph, std::size_t node_index, DateTime modified_time);
    }

    namespace node_runtime_detail
    {
        // Empty base: shared_ptr retains the concrete deleter installed by
        // make_shared. The owning facade's semantic field tag selects access;
        // a label-only allocation never reserves an empty checkpoint identity.
        struct NodeRuntimeMetadata {};

        inline constexpr std::uint8_t label_field{1};
        inline constexpr std::uint8_t checkpoint_field{2};
        inline constexpr std::uint8_t replay_field{4};
        inline constexpr std::uint8_t replay_override_field{8};

        void set_flag(std::uint8_t &fields, std::uint8_t flag, bool enabled) noexcept
        {
            if (enabled) { fields |= flag; }
            else { fields &= static_cast<std::uint8_t>(~flag); }
        }

        // Moving the builder transfers its diagnostic payload. The source's
        // byte can still describe the old payload until its next edit.
        void set_diagnostic_fields(std::uint8_t &fields, bool has_label, bool has_checkpoint) noexcept
        {
            set_flag(fields, label_field, has_label);
            set_flag(fields, checkpoint_field, has_checkpoint);
        }

        struct LabelMetadata final : NodeRuntimeMetadata
        {
            explicit LabelMetadata(std::string value) : label(std::move(value)) {}
            std::string label;
        };

        struct CheckpointMetadata final : NodeRuntimeMetadata
        {
            explicit CheckpointMetadata(NodeCheckpointIdentity value) : identity(std::move(value)) {}
            NodeCheckpointIdentity identity;
        };

        struct CompleteMetadata final : NodeRuntimeMetadata
        {
            CompleteMetadata(std::string label_value, NodeCheckpointIdentity identity_value)
                : label(std::move(label_value)), identity(std::move(identity_value)) {}
            std::string label;
            NodeCheckpointIdentity identity;
        };

        const std::string empty_label{};
        const NodeCheckpointIdentity empty_checkpoint_identity{};

        [[nodiscard]] const std::string &metadata_label(
            const NodeRuntimeMetadata *metadata, std::uint8_t fields) noexcept
        {
            if (!metadata || (fields & label_field) == 0) { return empty_label; }
            return (fields & checkpoint_field) == 0 ? static_cast<const LabelMetadata &>(*metadata).label
                                         : static_cast<const CompleteMetadata &>(*metadata).label;
        }

        [[nodiscard]] const NodeCheckpointIdentity &metadata_identity(
            const NodeRuntimeMetadata *metadata, std::uint8_t fields) noexcept
        {
            if (!metadata || (fields & checkpoint_field) == 0) { return empty_checkpoint_identity; }
            return (fields & label_field) == 0 ? static_cast<const CheckpointMetadata &>(*metadata).identity
                                              : static_cast<const CompleteMetadata &>(*metadata).identity;
        }

        // Runtime owners convert to shared_ptr<const Base>. The builder may
        // mutate only while it is the sole owner; other builders and runtimes
        // force detachment. Builder setters are not concurrent.
        [[nodiscard]] std::string &exclusive_label(
            const std::shared_ptr<NodeRuntimeMetadata> &metadata, std::uint8_t fields) noexcept
        {
            assert(metadata.use_count() == 1 && (fields & label_field) != 0);
            return (fields & checkpoint_field) == 0 ? static_cast<LabelMetadata &>(*metadata).label
                                         : static_cast<CompleteMetadata &>(*metadata).label;
        }

        [[nodiscard]] NodeCheckpointIdentity &exclusive_identity(
            const std::shared_ptr<NodeRuntimeMetadata> &metadata, std::uint8_t fields) noexcept
        {
            assert(metadata.use_count() == 1 && (fields & checkpoint_field) != 0);
            return (fields & label_field) == 0 ? static_cast<CheckpointMetadata &>(*metadata).identity
                                              : static_cast<CompleteMetadata &>(*metadata).identity;
        }

        [[nodiscard]] bool empty_identity(const NodeCheckpointIdentity &identity) noexcept
        {
            return identity.component.empty() && identity.id.empty() && identity.signature.empty() &&
                   identity.refusal.empty() && !identity.transient && identity.input_components.empty();
        }

        static_assert(std::is_nothrow_move_constructible_v<NodeCheckpointIdentity>);
        static_assert(std::is_nothrow_move_assignable_v<NodeCheckpointIdentity>);

        // GDB resolves notification targets through RTTI. Give this private type
        // a stable name: GCC IPO can add .lto_priv suffixes to anonymous-namespace
        // RTTI symbols that GDB cannot match to their debug information.
        std::atomic<std::uint64_t> next_instance_identity{1};

        struct HGRAPH_LOCAL NodeRuntimeStorage final : Notifiable
        {
            explicit NodeRuntimeStorage(std::shared_ptr<const NodeRuntimeMetadata> runtime_metadata = {},
                                        std::uint8_t fields = 0)
                : metadata(std::move(runtime_metadata)), metadata_fields(fields)
            {
            }

            void notify(DateTime modified_time) override
            {
                schedule_node_from_storage(graph, node_index, modified_time);
            }

            GraphValue   *graph{nullptr};
            std::size_t   node_index{0};
            std::uint64_t instance_identity{next_instance_identity.fetch_add(1, std::memory_order_relaxed)};
            std::shared_ptr<const NodeRuntimeMetadata> metadata{};
            std::uint8_t metadata_fields{0};
            bool owns_output{true};
            bool          started{false};
            bool          starting{false};
            bool          stopping{false};
            bool          prepared{false};
        };
    }

    namespace
    {
        using node_runtime_detail::NodeRuntimeStorage;

        [[nodiscard]] std::size_t node_runtime_graph_offset()
        {
            const NodeRuntimeStorage sample{};
            return static_cast<std::size_t>(
                reinterpret_cast<const std::byte *>(&sample.graph) -
                reinterpret_cast<const std::byte *>(&sample));
        }

        void schedule_node_from_storage(GraphValue *graph, std::size_t node_index, DateTime modified_time)
        {
            if (graph == nullptr) { return; }
            // One graph view for the clamp and the schedule: this is the
            // tail of every input notification, and it used to build the
            // view (an ops-table hop) twice, three times with a null time.
            const GraphView view = graph->view();
            const DateTime  now  = view.evaluation_time();
            view.schedule_node(node_index, modified_time != MIN_DT ? std::max(modified_time, now) : now);
        }

        struct NodeRuntimeLayout
        {
            static constexpr std::size_t npos = static_cast<std::size_t>(-1);

            std::size_t storage_offset{0};
            std::size_t input_offset{npos};
            std::size_t output_offset{npos};
            std::size_t state_offset{npos};
            std::size_t scalars_offset{npos};
            std::size_t scheduler_offset{npos};
            std::size_t global_state_offset{npos};
            std::size_t evaluation_clock_offset{npos};
            std::size_t error_output_offset{npos};
            std::size_t recordable_state_offset{npos};
            std::size_t prepared_inputs_offset{npos};
            std::size_t runtime_cache_offset{npos};
            std::size_t prepared_output_offset{npos};

            // The planned components construction touches, resolved once per
            // type with the offsets above: construction used to look each of
            // them up by name (a string compare over the plan's components)
            // for every node instance.
            const MemoryUtils::CompositeComponent *runtime_storage_component{nullptr};
            const MemoryUtils::CompositeComponent *input_component{nullptr};
            const MemoryUtils::CompositeComponent *output_component{nullptr};
            const MemoryUtils::CompositeComponent *state_component{nullptr};
            const MemoryUtils::CompositeComponent *scalars_component{nullptr};
            const MemoryUtils::CompositeComponent *scheduler_component{nullptr};
            const MemoryUtils::CompositeComponent *global_state_component{nullptr};
            const MemoryUtils::CompositeComponent *evaluation_clock_component{nullptr};
            const MemoryUtils::CompositeComponent *error_output_component{nullptr};
            const MemoryUtils::CompositeComponent *recordable_state_component{nullptr};

            [[nodiscard]] bool has_input() const noexcept { return input_offset != npos; }
            [[nodiscard]] bool has_output() const noexcept { return output_offset != npos; }
            [[nodiscard]] bool has_state() const noexcept { return state_offset != npos; }
            [[nodiscard]] bool has_scalars() const noexcept { return scalars_offset != npos; }
            [[nodiscard]] bool has_scheduler() const noexcept { return scheduler_offset != npos; }
            [[nodiscard]] bool has_global_state() const noexcept { return global_state_offset != npos; }
            [[nodiscard]] bool has_evaluation_clock() const noexcept { return evaluation_clock_offset != npos; }
            [[nodiscard]] bool has_error_output() const noexcept { return error_output_offset != npos; }
            [[nodiscard]] bool has_recordable_state() const noexcept { return recordable_state_offset != npos; }
        };

        struct NodeRuntimeContext
        {
            NodeCallbacks                    callbacks{};
            NodeRuntimeLayout                layout{};
            const MemoryUtils::StoragePlan  *plan{nullptr};
            const void *runtime_type_id{nullptr};
            const char *default_label{nullptr};
            bool        defer_output_notifications{false};
        };

        [[nodiscard]] bool schema_contains_keyed_output(const TSValueTypeMetaData *schema) noexcept
        {
            if (schema == nullptr) { return false; }
            switch (schema->kind)
            {
                case TSTypeKind::TSS:
                case TSTypeKind::TSD:
                    return true;
                case TSTypeKind::TSL:
                    return schema_contains_keyed_output(schema->element_ts());
                case TSTypeKind::TSB:
                    for (std::size_t i = 0; i < schema->field_count(); ++i)
                    {
                        if (schema_contains_keyed_output(schema->fields()[i].type)) { return true; }
                    }
                    return false;
                default:
                    return false;
            }
        }

        [[nodiscard]] const NodeRuntimeContext &runtime_context(const void *context)
        {
            if (context == nullptr) { throw std::logic_error("Node runtime context is null"); }
            return *static_cast<const NodeRuntimeContext *>(context);
        }

        [[nodiscard]] void *node_component(void *memory, std::size_t offset)
        {
            if (memory == nullptr) { throw std::logic_error("Node storage is null"); }
            if (offset == NodeRuntimeLayout::npos) { throw std::logic_error("Node component is not present"); }
            return MemoryUtils::advance(memory, offset);
        }

        [[nodiscard]] const void *node_component(const void *memory, std::size_t offset)
        {
            if (memory == nullptr) { throw std::logic_error("Node storage is null"); }
            if (offset == NodeRuntimeLayout::npos) { throw std::logic_error("Node component is not present"); }
            return MemoryUtils::advance(memory, offset);
        }

        [[nodiscard]] NodeRuntimeStorage &node_storage(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<NodeRuntimeStorage>(node_component(memory, context.layout.storage_offset));
        }

        [[nodiscard]] const NodeRuntimeStorage &node_storage(const NodeRuntimeContext &context, const void *memory)
        {
            return *MemoryUtils::cast<NodeRuntimeStorage>(node_component(memory, context.layout.storage_offset));
        }

        [[nodiscard]] TSInput &node_input(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<TSInput>(node_component(memory, context.layout.input_offset));
        }

        [[nodiscard]] TSOutput &node_output(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<TSOutput>(node_component(memory, context.layout.output_offset));
        }

        [[nodiscard]] Value &node_state(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<Value>(node_component(memory, context.layout.state_offset));
        }

        [[nodiscard]] Value &node_scalars(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<Value>(node_component(memory, context.layout.scalars_offset));
        }

        [[nodiscard]] NodeSchedulerState &node_scheduler_state(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<NodeSchedulerState>(node_component(memory, context.layout.scheduler_offset));
        }

        [[nodiscard]] std::optional<GlobalStateView> &node_global_state_view(const NodeRuntimeContext &context,
                                                                             void *memory)
        {
            return *MemoryUtils::cast<std::optional<GlobalStateView>>(
                node_component(memory, context.layout.global_state_offset));
        }

        [[nodiscard]] ClockPtr &node_evaluation_clock_ptr(const NodeRuntimeContext &context,
                                                          void *memory)
        {
            return *MemoryUtils::cast<ClockPtr>(
                node_component(memory, context.layout.evaluation_clock_offset));
        }

        [[nodiscard]] TSOutput &node_error_output(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<TSOutput>(node_component(memory, context.layout.error_output_offset));
        }

        [[nodiscard]] TSOutput &node_recordable_state(const NodeRuntimeContext &context, void *memory)
        {
            return *MemoryUtils::cast<TSOutput>(node_component(memory, context.layout.recordable_state_offset));
        }

        void bind_endpoint_owners(const NodeRuntimeContext &context,
                                  void                     *memory,
                                  GraphValue               *graph,
                                  std::size_t               node_index)
        {
            NodeView node = graph != nullptr ? graph->view().node_at(node_index) : NodeView{};
            if (context.layout.has_input())
            {
                auto &input = node_input(context, memory);
                if (graph != nullptr)
                {
                    input.bind_node_parent(node, TSEndpointOwnerPort::Input);
                }
                else
                {
                    input.clear_node_parent();
                }
            }
            if (context.layout.has_output())
            {
                auto &output = node_output(context, memory);
                if (graph != nullptr)
                {
                    output.bind_node_parent(node, TSEndpointOwnerPort::Output);
                }
                else
                {
                    output.clear_node_parent();
                }
            }
            if (context.layout.has_error_output())
            {
                auto &output = node_error_output(context, memory);
                if (graph != nullptr)
                {
                    output.bind_node_parent(node, TSEndpointOwnerPort::ErrorOutput);
                }
                else
                {
                    output.clear_node_parent();
                }
            }
            if (context.layout.has_recordable_state())
            {
                auto &output = node_recordable_state(context, memory);
                if (graph != nullptr)
                {
                    output.bind_node_parent(node, TSEndpointOwnerPort::RecordableState);
                }
                else
                {
                    output.clear_node_parent();
                }
            }
        }

        // Build a NodeError from the node's identity + the exception message and
        // write it to the node's error output for this cycle. Error capture is not
        // transactional: a node may already have written ordinary output before
        // throwing, so callers must treat that output as unspecified.
        void write_node_error(const NodeRuntimeContext &context, const NodeView &view, DateTime evaluation_time,
                              std::string error_msg)
        {
            const NodeTypeMetaData *schema = view.schema();
            const ErrorCaptureOptions options = schema != nullptr ? schema->error_capture : ErrorCaptureOptions{};
            NodeErrorFields fields = capture_node_error(view, evaluation_time, std::move(error_msg), options);

            Value error_value = make_node_error_value(fields);
            auto  output      = node_error_output(context, view.data()).view(evaluation_time);
            auto  mutation    = output.begin_mutation(evaluation_time);
            (void)mutation.move_value_from(std::move(error_value));
        }

        [[nodiscard]] const NodeCallbacks &callbacks(const void *context)
        {
            return runtime_context(context).callbacks;
        }

        [[nodiscard]] TSEndpointSchema default_input_endpoint(const TSValueTypeMetaData &schema)
        {
            if (schema.kind != TSTypeKind::TSB)
            {
                return TSEndpointSchema::peered(&schema);
            }

            std::vector<TSEndpointSchema> children;
            children.reserve(schema.field_count());
            for (std::size_t index = 0; index < schema.field_count(); ++index)
            {
                children.push_back(TSEndpointSchema::peered(schema.fields()[index].type));
            }
            return TSEndpointSchema::non_peered(&schema, std::move(children));
        }

        [[nodiscard]] const TSInputBuilder &input_builder_for(const TSValueTypeMetaData &schema,
                                                              const TSEndpointSchema &endpoint)
        {
            if (endpoint.empty())
            {
                const auto default_endpoint = default_input_endpoint(schema);
                return TSInputBuilderFactory::checked_builder_for(schema, default_endpoint);
            }
            return TSInputBuilderFactory::checked_builder_for(schema, endpoint);
        }

        [[nodiscard]] ValueTypeRef state_binding_for(const ValueTypeMetaData *schema)
        {
            if (schema == nullptr) { throw std::logic_error("Node state schema is null"); }
            const auto binding = value_type_for_active_realization(schema);
            if (!binding)
            {
                throw std::logic_error("Node state schema has no value binding");
            }
            return binding;
        }

        constexpr std::size_t inline_constructed_component_capacity = 16;

        struct ConstructedComponents
        {
            explicit ConstructedComponents(std::size_t component_count)
            {
                if (component_count > inline_constructed_component_capacity)
                {
                    overflow.reserve(component_count - inline_constructed_component_capacity);
                }
            }

            void push_back(const MemoryUtils::CompositeComponent *component)
            {
                if (inline_count < inline_components.size())
                {
                    inline_components[inline_count++] = component;
                }
                else
                {
                    overflow.push_back(component);
                }
            }

            [[nodiscard]] bool contains(const MemoryUtils::CompositeComponent *component) const noexcept
            {
                if (std::find(inline_components.begin(), inline_components.begin() + inline_count, component) !=
                    inline_components.begin() + inline_count)
                {
                    return true;
                }
                return std::find(overflow.begin(), overflow.end(), component) != overflow.end();
            }

            std::array<const MemoryUtils::CompositeComponent *, inline_constructed_component_capacity>
                inline_components{};
            std::size_t inline_count{0};
            std::vector<const MemoryUtils::CompositeComponent *> overflow{};
        };

        void destroy_constructed_components(const ConstructedComponents &constructed, void *memory) noexcept
        {
            for (std::size_t index = constructed.overflow.size(); index > 0; --index)
            {
                const auto &component = *constructed.overflow[index - 1];
                component.plan->destroy(MemoryUtils::advance(memory, component.offset));
            }
            for (std::size_t index = constructed.inline_count; index > 0; --index)
            {
                const auto &component = *constructed.inline_components[index - 1];
                component.plan->destroy(MemoryUtils::advance(memory, component.offset));
            }
        }

        [[nodiscard]] const MemoryUtils::CompositeComponent &require_component(
            const MemoryUtils::CompositeComponent *component, const char *name)
        {
            if (component == nullptr)
            {
                throw std::logic_error(std::string{"Node storage plan is missing "} + name);
            }
            return *component;
        }

        void construct_node_storage_impl(const NodeRuntimeContext &context,
                                         const NodeTypeMetaData   &schema,
                                         const TSInputBuilder     *input_builder,
                                         const NodeBuilder::ResolvedOutputTypes &resolved_outputs,
                                         std::shared_ptr<const node_runtime_detail::NodeRuntimeMetadata> runtime_metadata,
                                         std::uint8_t              metadata_fields,
                                         const Value              &scalars,
                                         void                     *memory)
        {
            if (context.plan == nullptr) { throw std::logic_error("Node runtime context has no storage plan"); }
            const MemoryUtils::StoragePlan &plan = *context.plan;
            const NodeRuntimeLayout &layout = context.layout;

            ConstructedComponents constructed{plan.components().size()};
            auto rollback = make_scope_exit([&]() noexcept {
                destroy_constructed_components(constructed, memory);
            });

            const auto *runtime_storage_component = layout.runtime_storage_component;
            if (runtime_storage_component == nullptr)
            {
                throw std::logic_error("Node storage plan is missing runtime_storage");
            }
            std::construct_at(MemoryUtils::cast<NodeRuntimeStorage>(
                                  MemoryUtils::advance(memory, runtime_storage_component->offset)),
                              std::move(runtime_metadata), metadata_fields);
            constructed.push_back(runtime_storage_component);

            if (context.layout.has_input())
            {
                if (input_builder == nullptr)
                {
                    throw std::logic_error("Node storage input builder is not resolved");
                }
                const auto *component = &require_component(layout.input_component, "input");
                std::construct_at(MemoryUtils::cast<TSInput>(
                                      MemoryUtils::advance(memory, component->offset)),
                                  *input_builder);
                constructed.push_back(component);
            }

            if (context.layout.has_output())
            {
                const auto *component = &require_component(layout.output_component, "output");
                std::construct_at(MemoryUtils::cast<TSOutput>(MemoryUtils::advance(memory, component->offset)),
                                  resolved_outputs.output);
                constructed.push_back(component);
            }

            if (context.layout.has_state())
            {
                const auto *component = &require_component(layout.state_component, "state");
                std::construct_at(MemoryUtils::cast<Value>(
                                      MemoryUtils::advance(memory, component->offset)),
                                  state_binding_for(schema.state_schema));
                constructed.push_back(component);
            }

            if (context.layout.has_scalars())
            {
                const auto *component = &require_component(layout.scalars_component, "scalars");
                if (!scalars.has_value())
                {
                    throw std::logic_error("Node has a scalar schema but no scalar configuration value was provided");
                }
                std::construct_at(MemoryUtils::cast<Value>(
                                      MemoryUtils::advance(memory, component->offset)),
                                  scalars);   // copy the per-instance scalar configuration
                constructed.push_back(component);
            }

            if (context.layout.has_scheduler())
            {
                const auto *component = &require_component(layout.scheduler_component, "scheduler");
                std::construct_at(MemoryUtils::cast<NodeSchedulerState>(
                                      MemoryUtils::advance(memory, component->offset)));
                constructed.push_back(component);
            }

            if (context.layout.has_global_state())
            {
                const auto *component = &require_component(layout.global_state_component, "global_state");
                std::construct_at(MemoryUtils::cast<std::optional<GlobalStateView>>(
                                      MemoryUtils::advance(memory, component->offset)));
                constructed.push_back(component);
            }

            if (context.layout.has_evaluation_clock())
            {
                const auto *component = &require_component(layout.evaluation_clock_component, "evaluation_clock");
                std::construct_at(MemoryUtils::cast<ClockPtr>(
                                      MemoryUtils::advance(memory, component->offset)));
                constructed.push_back(component);
            }

            if (context.layout.has_error_output())
            {
                const auto *component = &require_component(layout.error_output_component, "error_output");
                auto *output_memory = MemoryUtils::cast<TSOutput>(MemoryUtils::advance(memory, component->offset));
                std::construct_at(output_memory, resolved_outputs.error_output);
                constructed.push_back(component);
            }

            if (context.layout.has_recordable_state())
            {
                const auto *component = &require_component(layout.recordable_state_component, "recordable_state");
                auto *output_memory = MemoryUtils::cast<TSOutput>(MemoryUtils::advance(memory, component->offset));
                std::construct_at(output_memory, resolved_outputs.recordable_state);
                constructed.push_back(component);
            }

            for (const MemoryUtils::CompositeComponent &component : plan.components())
            {
                if (constructed.contains(&component)) { continue; }
                if (component.plan == nullptr)
                {
                    throw std::logic_error("Node storage plan component is missing a child plan");
                }
                component.plan->default_construct(MemoryUtils::advance(memory, component.offset));
                constructed.push_back(&component);
            }

            rollback.release();
        }

        [[nodiscard]] NodeRuntimeLayout layout_for(const MemoryUtils::StoragePlan &plan)
        {
            NodeRuntimeLayout layout;
            const auto &runtime_storage = plan.component("runtime_storage");
            layout.storage_offset            = runtime_storage.offset;
            layout.runtime_storage_component = &runtime_storage;

            // Optional components: recorded only when the schema declares them.
            using ComponentPtr = const MemoryUtils::CompositeComponent *NodeRuntimeLayout::*;
            const std::tuple<const char *, std::size_t NodeRuntimeLayout::*, ComponentPtr> optional_components[]{
                {"input", &NodeRuntimeLayout::input_offset, &NodeRuntimeLayout::input_component},
                {"output", &NodeRuntimeLayout::output_offset, &NodeRuntimeLayout::output_component},
                {"state", &NodeRuntimeLayout::state_offset, &NodeRuntimeLayout::state_component},
                {"scalars", &NodeRuntimeLayout::scalars_offset, &NodeRuntimeLayout::scalars_component},
                {"scheduler", &NodeRuntimeLayout::scheduler_offset, &NodeRuntimeLayout::scheduler_component},
                {"global_state", &NodeRuntimeLayout::global_state_offset, &NodeRuntimeLayout::global_state_component},
                {"evaluation_clock", &NodeRuntimeLayout::evaluation_clock_offset,
                 &NodeRuntimeLayout::evaluation_clock_component},
                {"error_output", &NodeRuntimeLayout::error_output_offset, &NodeRuntimeLayout::error_output_component},
                {"recordable_state", &NodeRuntimeLayout::recordable_state_offset,
                 &NodeRuntimeLayout::recordable_state_component},
                {node_prepared_inputs_field.data(), &NodeRuntimeLayout::prepared_inputs_offset, nullptr},
                {node_runtime_cache_field.data(), &NodeRuntimeLayout::runtime_cache_offset, nullptr},
                {node_prepared_output_field.data(), &NodeRuntimeLayout::prepared_output_offset, nullptr},
            };
            for (const auto &[name, offset_member, component_member] : optional_components)
            {
                if (const auto *component = plan.find_component(name); component != nullptr)
                {
                    layout.*offset_member = component->offset;
                    if (component_member != nullptr) { layout.*component_member = component; }
                }
            }
            return layout;
        }

        void activate_input_slots(const NodeView &view, DateTime evaluation_time)
        {
            if (!view.has_input()) { return; }

            const auto *schema = view.schema()->input_schema;
            auto        input  = view.input(evaluation_time);
            if (schema == nullptr || schema->kind != TSTypeKind::TSB)
            {
                if (!view.schema()->structural_inputs.empty()) { input.make_structural_active(); }
                else { input.make_active(); }
                return;
            }

            auto bundle = input.as_bundle();
            const auto &slots = view.schema()->active_inputs;
            if (!slots.has_value())
            {
                for (std::size_t slot = 0; slot < schema->field_count(); ++slot)
                {
                    activate_input_position(bundle[slot], *view.schema(), {slot});
                }
                return;
            }

            for (const std::size_t slot : *slots)
            {
                if (slot >= schema->field_count()) { throw std::out_of_range("Node active input selector is out of range"); }
                activate_input_position(bundle[slot], *view.schema(), {slot});
            }
            for (const std::size_t slot : view.schema()->structural_inputs)
            {
                if (slot >= schema->field_count())
                {
                    throw std::out_of_range("Node structural input selector is out of range");
                }
                bundle[slot].make_structural_active();
            }
        }

        void deactivate_input_slots(const NodeRuntimeContext &runtime, void *memory)
        {
            if (!runtime.layout.has_input()) { return; }
            node_input(runtime, memory).make_all_passive();
        }

        [[nodiscard]] bool ready_to_evaluate(const NodeView &view, DateTime evaluation_time)
        {
            const auto *node_schema = view.schema();
            if (node_schema == nullptr || !node_schema->has_input()) { return true; }

            const auto *schema = node_schema->input_schema;
            auto input = view.input(evaluation_time);
            if (schema == nullptr || schema->kind != TSTypeKind::TSB)
            {
                if (node_schema->valid_inputs.has_value() ||
                    !node_schema->all_valid_inputs.empty())
                {
                    throw std::logic_error(
                        "Node input selectors require a TSB root input schema");
                }
                return input.valid();
            }

            // Prepared routes (RFC 0008 stage 5): the readiness gate is a
            // per-tick projection consumer too — when the node planned a
            // route array (sized to the TSB field count), gate checks
            // rebuild slot views from the cache.
            const auto *routes = static_cast<const detail::PreparedInputSlotRoute *>(
                view.prepared_input_routes());
            const auto slot_view = [&](std::size_t slot) {
                if (routes != nullptr && routes[slot].ready())
                {
                    return input.child_from_prepared(routes[slot]);
                }
                return input.indexed_child_at(slot);
            };
            const auto checked_slot = [&](std::size_t slot) {
                if (slot >= schema->field_count())
                {
                    throw std::out_of_range(
                        "Node input selector is out of range");
                }
                return slot_view(slot);
            };

            const auto &valid_slots = node_schema->valid_inputs;
            if (valid_slots.has_value())
            {
                for (const std::size_t slot : *valid_slots)
                {
                    if (!checked_slot(slot).valid()) { return false; }
                }
            }
            else
            {
                for (std::size_t slot = 0; slot < schema->field_count(); ++slot)
                {
                    if (!slot_view(slot).valid()) { return false; }
                }
            }

            for (const std::size_t slot : node_schema->all_valid_inputs)
            {
                if (!checked_slot(slot).all_valid()) { return false; }
            }

            return true;
        }

        void attach_graph_impl(const void *context, void *memory, GraphValue *graph, std::size_t node_index)
        {
            const auto &runtime = runtime_context(context);
            auto       &state   = node_storage(runtime, memory);
            state.graph = graph;
            state.node_index = node_index;
            bind_endpoint_owners(runtime, memory, graph, node_index);
            if (graph != nullptr && !state.prepared) {
                if (runtime.callbacks.prepare) { runtime.callbacks.prepare(graph->view().node_at(node_index)); }
                state.prepared = true;
            }
        }

        GraphValue *graph_impl(const void *context, const void *memory) noexcept
        {
            return node_storage(runtime_context(context), memory).graph;
        }

        std::size_t node_index_impl(const void *context, const void *memory) noexcept
        {
            return node_storage(runtime_context(context), memory).node_index;
        }

        std::string_view label_impl(const void *context, const void *memory) noexcept
        {
            const auto &storage = node_storage(runtime_context(context), memory);
            const auto &label = node_runtime_detail::metadata_label(storage.metadata.get(), storage.metadata_fields);
            if (!label.empty()) { return label; }
            const auto *default_label = runtime_context(context).default_label;
            return default_label != nullptr ? std::string_view{default_label} : std::string_view{};
        }

        std::uint64_t instance_identity_impl(const void *context, const void *memory) noexcept {
            return node_storage(runtime_context(context), memory).instance_identity;
        }

        const NodeCheckpointIdentity &checkpoint_identity_impl(const void *context, const void *memory) noexcept
        {
            const auto &storage = node_storage(runtime_context(context), memory);
            return node_runtime_detail::metadata_identity(storage.metadata.get(), storage.metadata_fields);
        }

        bool owns_output_impl(const void *context, const void *memory) noexcept
        {
            return node_storage(runtime_context(context), memory).owns_output;
        }

        bool started_impl(const void *context, const void *memory) noexcept
        {
            return node_storage(runtime_context(context), memory).started;
        }

        bool starting_impl(const void *context, const void *memory) noexcept
        {
            return node_storage(runtime_context(context), memory).starting;
        }

        bool stopping_impl(const void *context, const void *memory) noexcept
        {
            return node_storage(runtime_context(context), memory).stopping;
        }

        bool has_input_impl(const void *context, const void *memory) noexcept
        {
            static_cast<void>(memory);
            return runtime_context(context).layout.has_input();
        }

        bool has_output_impl(const void *context, const void *memory) noexcept
        {
            static_cast<void>(memory);
            return runtime_context(context).layout.has_output();
        }

        bool has_state_impl(const void *context, const void *memory) noexcept
        {
            static_cast<void>(memory);
            return runtime_context(context).layout.has_state();
        }

        bool has_scalars_impl(const void *context, const void *memory) noexcept
        {
            static_cast<void>(memory);
            return runtime_context(context).layout.has_scalars();
        }

        bool has_scheduler_impl(const void *context, const void *memory) noexcept
        {
            static_cast<void>(memory);
            return runtime_context(context).layout.has_scheduler();
        }

        bool has_error_output_impl(const void *context, const void *memory) noexcept
        {
            static_cast<void>(memory);
            return runtime_context(context).layout.has_error_output();
        }

        bool has_recordable_state_impl(const void *context, const void *memory) noexcept
        {
            static_cast<void>(memory);
            return runtime_context(context).layout.has_recordable_state();
        }

        TSInputView input_view_impl(const void *context, void *memory, DateTime evaluation_time)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_input()) { throw std::logic_error("Node has no input"); }
            return node_input(runtime, memory).view(&node_storage(runtime, memory), evaluation_time);
        }

        TSOutputView output_view_impl(const void *context, void *memory, DateTime evaluation_time)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_output()) { throw std::logic_error("Node has no output"); }
            return node_output(runtime, memory).view(evaluation_time);
        }

        ValueView state_view_impl(const void *context, void *memory)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_state()) { throw std::logic_error("Node has no state"); }
            return node_state(runtime, memory).view();
        }

        void replace_state_impl(const void *context, void *memory, Value value)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_state()) { throw std::logic_error("Node has no state"); }
            if (!value.has_value()) { throw std::invalid_argument("Node state replacement requires a value"); }

            Value &state = node_state(runtime, memory);
            if (state.schema() != value.schema())
            {
                throw std::invalid_argument("Node state replacement schema does not match the node state schema");
            }
            state = std::move(value);
        }

        ValueView scalars_view_impl(const void *context, void *memory)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_scalars()) { throw std::logic_error("Node has no scalar configuration"); }
            return node_scalars(runtime, memory).view();
        }

        NodeSchedulerState *scheduler_state_impl(const void *context, void *memory)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_scheduler()) { throw std::logic_error("Node has no scheduler"); }
            return &node_scheduler_state(runtime, memory);
        }

        GlobalStateView global_state_view_impl(const void *context, void *memory)
        {
            const auto &runtime = runtime_context(context);
            auto       &state   = node_storage(runtime, memory);
            if (!runtime.layout.has_global_state())
            {
                if (state.graph == nullptr)
                {
                    throw std::logic_error("Node global state requires an attached graph");
                }
                return state.graph->view().root().global_state();
            }

            auto &cached = node_global_state_view(runtime, memory);
            if (!cached.has_value())
            {
                if (state.graph == nullptr)
                {
                    throw std::logic_error("Node global state cache requires an attached graph");
                }
                cached.emplace(state.graph->view().root().global_state());
            }
            return *cached;
        }

        ClockPtr evaluation_clock_ptr_impl(const void *context, void *memory)
        {
            const auto &runtime = runtime_context(context);
            auto       &state   = node_storage(runtime, memory);
            if (!runtime.layout.has_evaluation_clock())
            {
                if (state.graph == nullptr)
                {
                    throw std::logic_error("Node evaluation clock requires an attached graph");
                }
                return state.graph->view().executor().evaluation_clock_ptr();
            }

            auto &cached = node_evaluation_clock_ptr(runtime, memory);
            if (!cached.has_value())
            {
                if (state.graph == nullptr)
                {
                    throw std::logic_error("Node evaluation clock cache requires an attached graph");
                }
                cached = state.graph->view().executor().evaluation_clock_ptr();
            }
            return cached;
        }

        TSOutputView error_output_view_impl(const void *context, void *memory, DateTime evaluation_time)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_error_output()) { throw std::logic_error("Node has no error output"); }
            return node_error_output(runtime, memory).view(evaluation_time);
        }

        TSOutputView recordable_state_view_impl(const void *context, void *memory, DateTime evaluation_time)
        {
            const auto &runtime = runtime_context(context);
            if (!runtime.layout.has_recordable_state()) { throw std::logic_error("Node has no recordable state output"); }
            return node_recordable_state(runtime, memory).view(evaluation_time);
        }

        void start_impl(const void *context, const NodeView &view, DateTime evaluation_time)
        {
            const auto &runtime = runtime_context(context);
            auto &state = node_storage(runtime, view.data());
            if (state.started) { return; }

            auto rollback = UnwindCleanupGuard([&] {
                deactivate_input_slots(runtime, view.data());
            });

            state.starting = true;
            auto clear_starting = make_scope_exit([&] noexcept { state.starting = false; });
            activate_input_slots(view, evaluation_time);

            if (callbacks(context).start) {
                try { callbacks(context).start(view, evaluation_time); }
                // The canonical failure keeps the one it is made from
                // beneath it, as the root annotation does (graph.cpp).
                catch (const std::exception &failure) { std::throw_with_nested(ExecutionFailure{canonicalize_failure(view, evaluation_time, "start", failure),
                    execution_failure_phase(failure) == FailurePhase::Stop ? FailurePhase::Stop : FailurePhase::Start}); }
            }
            state.started = true;
            rollback.release();

            // Declarative self-scheduling: a node with ``schedule_on_start`` is
            // marked to evaluate in the current cycle (the framework equivalent of
            // doing schedule_now() in a start hook). Done after the user start so
            // the node is fully started before it can be evaluated.
            if (view.schema() != nullptr && view.schema()->schedule_on_start && state.graph != nullptr)
            {
                state.graph->schedule_node(state.node_index, evaluation_time);
            }
        }

        void stop_impl(const void *context, const NodeView &view, DateTime evaluation_time)
        {
            const auto &runtime = runtime_context(context);
            auto &state = node_storage(runtime, view.data());
            if (!state.started) { return; }

            auto mark_stopped = make_scope_exit([&] noexcept { state.started = false; });
            state.stopping = true;
            auto clear_stopping = make_scope_exit([&] noexcept { state.stopping = false; });
            auto deactivate = UnwindCleanupGuard([&] { deactivate_input_slots(runtime, view.data()); });
            if (callbacks(context).stop) {
                try { callbacks(context).stop(view, evaluation_time); }
                catch (const std::exception &failure) { std::throw_with_nested(ExecutionFailure{canonicalize_failure(view, evaluation_time, "stop", failure),
                    execution_failure_phase(failure) == FailurePhase::Start ? FailurePhase::Start : FailurePhase::Stop}); }
            }
            deactivate.complete();
        }

        bool evaluate_impl(const void *context, const NodeView &view, DateTime evaluation_time)
        {
            if (!view.started()) { return true; }

            // Graph scheduling is the activation gate. Node eval only enforces
            // lifecycle/validity policy, then lets node-specific code decide any
            // additional guards. This mirrors Python's NodeImpl.eval: active inputs
            // schedule the node by notification; eval does not re-poll modified
            // flags.
            const auto         &runtime      = runtime_context(context);
            const bool          has_scheduler = runtime.layout.has_scheduler();
            NodeSchedulerState *scheduler     = has_scheduler ? &node_scheduler_state(runtime, view.data()) : nullptr;
            const bool          scheduled_now = scheduler != nullptr && !scheduler->pending_events().empty() &&
                                       scheduler->pending_events().front().first == evaluation_time;

            const bool do_eval = callbacks(context).input_validity_in_evaluate ||
                                 !runtime.layout.has_input() ||
                                 ready_to_evaluate(view, evaluation_time);

            if (do_eval)
            {
                if (callbacks(context).evaluate || callbacks(context).evaluate_result)
                {
                    bool capture = false;
                    if (runtime.layout.has_error_output())
                    {
                        const NodeTypeMetaData *schema = view.schema();
                        capture = schema != nullptr && schema->captures_errors;
                    }
                    try {
                        std::optional<detail::DeferredTSDNotificationScope> deferred_notifications;
                        if (runtime.defer_output_notifications)
                        {
                            deferred_notifications.emplace(view.data(), evaluation_time);
                            if (!node_storage(runtime, view.data()).owns_output)
                            {
                                deferred_notifications->add_forwarded_output(node_output(runtime, view.data()));
                            }
                        }
                        if (callbacks(context).evaluate_result) {
                            auto outcome = callbacks(context).evaluate_result(view, evaluation_time);
                            if (deferred_notifications) { deferred_notifications->flush(); }
                            if (!outcome) {
                                ExecutionFailure failure{std::move(outcome.error())};
                                const auto *schema = view.schema();
                                if (capture && schema && schema->error_capture.canonical_errors) {
                                    auto error = canonicalize_failure(view, evaluation_time, "evaluate", failure);
                                    auto output = node_error_output(runtime, view.data()).view(evaluation_time);
                                    const auto binding = output.value().binding();
                                    auto mutation = output.begin_mutation(evaluation_time);
                                    static_cast<void>(mutation.copy_value_from(ValueView{binding, &error}));
                                } else if (capture) { write_node_error(runtime, view, evaluation_time, failure.what()); }
                                else { throw ExecutionFailure{canonicalize_failure(view, evaluation_time, "evaluate", failure)}; }
                            }
                        } else {
                            callbacks(context).evaluate(view, evaluation_time);
                            if (deferred_notifications) { deferred_notifications->flush(); }
                        }
                    }
                    catch (const std::exception &failure) {
                        const auto active_phase = execution_failure_phase(failure);
                        if (active_phase != FailurePhase::Evaluate) {
                            throw ExecutionFailure{canonicalize_failure(view, evaluation_time, "evaluate", failure), active_phase};
                        }
                        const auto *schema = view.schema();
                        const bool canonical = schema && schema->error_capture.canonical_errors;
                        if (capture && canonical) {
                            auto error = canonicalize_failure(view, evaluation_time, "evaluate", failure);
                            auto output = node_error_output(runtime, view.data()).view(evaluation_time);
                            const auto binding = output.value().binding();
                            auto mutation = output.begin_mutation(evaluation_time);
                            static_cast<void>(mutation.copy_value_from(ValueView{binding, &error}));
                        } else if (capture) { write_node_error(runtime, view, evaluation_time, failure.what()); }
                        else if (dynamic_cast<const ExecutionFailure *>(&failure)) {
                            throw ExecutionFailure{canonicalize_failure(view, evaluation_time, "evaluate", failure)};
                        } else { throw; }
                    }
                    catch (...) {
                        if (!capture) { throw; }
                        const auto *schema = view.schema();
                        if (schema && schema->error_capture.canonical_errors) {
                            const std::runtime_error unknown{"unknown error"};
                            auto error = canonicalize_failure(view, evaluation_time, "evaluate", unknown);
                            auto output = node_error_output(runtime, view.data()).view(evaluation_time);
                            const auto binding = output.value().binding();
                            auto mutation = output.begin_mutation(evaluation_time);
                            static_cast<void>(mutation.copy_value_from(ValueView{binding, &error}));
                        } else { write_node_error(runtime, view, evaluation_time, "unknown error"); }
                    }
                }
            }

            if (scheduled_now)
            {
                NodeScheduler{*scheduler, view.graph_value(), view.node_index(), evaluation_time}.advance();
            }
            return true;
        }

        struct NodeRuntimeRegistry
        {
          [[nodiscard]] static bool
          endpoint_schema_equivalent(const TSEndpointSchema &lhs,
                                     const TSEndpointSchema &rhs) noexcept {
            if (lhs.empty() || rhs.empty()) {
              return lhs.empty() == rhs.empty();
            }
            if (lhs.role() != rhs.role() || lhs.schema() != rhs.schema() ||
                lhs.child_count() != rhs.child_count()) {
              return false;
            }
            for (std::size_t index = 0; index < lhs.child_count(); ++index) {
              if (!endpoint_schema_equivalent(lhs.child(index),
                                              rhs.child(index))) {
                return false;
              }
            }
            return true;
          }

          [[nodiscard]] static bool
          schema_equivalent(const NodeTypeMetaData &lhs,
                            const NodeTypeMetaData &rhs) noexcept {
            const std::string_view lhs_name =
                lhs.display_name != nullptr ? lhs.display_name : "";
            const std::string_view rhs_name =
                rhs.display_name != nullptr ? rhs.display_name : "";
            return lhs_name == rhs_name &&
                   lhs.input_schema == rhs.input_schema &&
                   lhs.output_schema == rhs.output_schema &&
                   endpoint_schema_equivalent(lhs.output_endpoint_schema,
                                              rhs.output_endpoint_schema) &&
                   lhs.error_output_schema == rhs.error_output_schema &&
                   lhs.recordable_state_schema == rhs.recordable_state_schema &&
                   lhs.state_schema == rhs.state_schema &&
                   lhs.scalar_schema == rhs.scalar_schema &&
                   lhs.node_kind == rhs.node_kind &&
                   lhs.uses_scheduler == rhs.uses_scheduler &&
                   lhs.uses_global_state == rhs.uses_global_state &&
                   lhs.uses_evaluation_clock == rhs.uses_evaluation_clock &&
                   lhs.uses_python_values == rhs.uses_python_values &&
                   lhs.requires_phase_runner == rhs.requires_phase_runner &&
                   lhs.schedule_on_start == rhs.schedule_on_start &&
                   lhs.captures_errors == rhs.captures_errors &&
                   lhs.error_capture == rhs.error_capture &&
                   lhs.active_inputs == rhs.active_inputs &&
                   lhs.structural_inputs == rhs.structural_inputs &&
                   lhs.passive_members == rhs.passive_members &&
                   lhs.valid_inputs == rhs.valid_inputs &&
                   lhs.all_valid_inputs == rhs.all_valid_inputs;
          }

          [[nodiscard]] NodeTypeRef
          find_canonical(const void *runtime_type_id,
                         const NodeTypeMetaData &schema,
                         const MemoryUtils::StoragePlan &plan,
                         std::string_view implementation_label,
                         const std::vector<DebugField> &debug_fields,
                         const std::optional<NodeTypeDescriptor::DynamicDebug>
                             &dynamic_debug) const {
            // Named debug fields may carry caller-owned names. Keep them on
            // the conservative path until their ownership is part of this
            // key. Dynamic layouts are data-only and can be compared in full.
            if (runtime_type_id == nullptr || !debug_fields.empty()) {
              return {};
            }
            const auto found = canonical_types.find(runtime_type_id);
            if (found == canonical_types.end()) {
              return {};
            }
            for (const NodeTypeRef candidate : found->second) {
              if (candidate.plan() == &plan &&
                  candidate.record()->implementation_name() ==
                      implementation_label &&
                  schema_equivalent(*candidate.schema(), schema) &&
                  dynamic_debug_equivalent(candidate, dynamic_debug)) {
                return candidate;
              }
            }
            return {};
          }

          NodeTypeRef make_type(NodeTypeMetaData schema,
                                NodeCallbacks callbacks,
                                const MemoryUtils::StoragePlan &plan,
                                NodeOps ops,
                                std::string_view implementation_label,
                                const void *runtime_type_id = nullptr,
                                std::vector<DebugField> debug_fields = {},
                                std::optional<NodeTypeDescriptor::DynamicDebug>
                                    dynamic_debug = {}) {
            if (const NodeTypeRef existing = find_canonical(
                    runtime_type_id, schema, plan, implementation_label,
                    debug_fields, dynamic_debug)) {
              return existing;
            }
            names.push_back(std::make_unique<std::string>(
                schema.display_name != nullptr
                    ? std::string{schema.display_name}
                    : std::string{}));
            if (schema.display_name != nullptr) {
              schema.display_name = names.back()->c_str();
            }
            schema.header = SchemaHeader{
                TypeFamily::Node, static_cast<TypeKind>(schema.node_kind),
                schema.display_name != nullptr && schema.display_name[0] != '\0'
                    ? schema.display_name
                    : "node"};

            const auto layout = layout_for(plan);
            const bool defer_output_notifications =
                layout.has_output() && schema.node_kind != NodeKind::Nested &&
                schema_contains_keyed_output(schema.output_schema);
            contexts.push_back(NodeRuntimeContext{
                .callbacks = std::move(callbacks),
                .layout = layout,
                .plan = &plan,
                .runtime_type_id = runtime_type_id,
                .default_label = names.back()->c_str(),
                .defer_output_notifications = defer_output_notifications,
            });
            schemas.push_back(std::move(schema));
            fill_default_ops(ops);
            ops.context = &contexts.back();
            ops_storage.push_back(ops);

            const NodeTypeRef type = intern_node_type(
                schemas.back(), plan, ops_storage.back(), implementation_label,
                debug_fields,
                dynamic_debug.has_value() ? dynamic_debug->key_type : nullptr,
                dynamic_debug.has_value() ? dynamic_debug->element_type
                                          : nullptr,
                dynamic_debug.has_value() ? &dynamic_debug->layout : nullptr);
            if (runtime_type_id != nullptr && debug_fields.empty() &&
                (!dynamic_debug.has_value() || dynamic_debug->layout.valid())) {
              canonical_types[runtime_type_id].push_back(type);
            }
            return type;
          }

          [[nodiscard]] static bool dynamic_debug_equivalent(
              NodeTypeRef candidate,
              const std::optional<NodeTypeDescriptor::DynamicDebug>
                  &requested) noexcept {
            const DebugDescriptor *debug = candidate.record()->debug;
            if (!requested.has_value()) {
              return debug == nullptr || debug->dynamic_layout == nullptr;
            }
            return debug != nullptr && debug->dynamic_layout != nullptr &&
                   debug->key_type == requested->key_type &&
                   debug->element_type == requested->element_type &&
                   *debug->dynamic_layout == requested->layout;
          }

            static void fill_default_ops(NodeOps &ops)
            {
                if (ops.attach_graph_impl == nullptr) { ops.attach_graph_impl = &attach_graph_impl; }
                if (ops.graph_impl == nullptr) { ops.graph_impl = &graph_impl; }
                if (ops.node_index_impl == nullptr) { ops.node_index_impl = &node_index_impl; }
                if (ops.label_impl == nullptr) { ops.label_impl = &label_impl; }
                if (ops.instance_identity_impl == nullptr) { ops.instance_identity_impl = &instance_identity_impl; }
                if (ops.checkpoint_identity_impl == nullptr) { ops.checkpoint_identity_impl = &checkpoint_identity_impl; }
                if (ops.owns_output_impl == nullptr) { ops.owns_output_impl = &owns_output_impl; }
                if (ops.started_impl == nullptr) { ops.started_impl = &started_impl; }
                if (ops.starting_impl == nullptr) { ops.starting_impl = &starting_impl; }
                if (ops.stopping_impl == nullptr) { ops.stopping_impl = &stopping_impl; }
                if (ops.start_impl == nullptr) { ops.start_impl = &start_impl; }
                if (ops.stop_impl == nullptr) { ops.stop_impl = &stop_impl; }
                if (ops.evaluate_impl == nullptr) { ops.evaluate_impl = &evaluate_impl; }
                if (ops.has_input_impl == nullptr) { ops.has_input_impl = &has_input_impl; }
                if (ops.has_output_impl == nullptr) { ops.has_output_impl = &has_output_impl; }
                if (ops.has_state_impl == nullptr) { ops.has_state_impl = &has_state_impl; }
                if (ops.has_scalars_impl == nullptr) { ops.has_scalars_impl = &has_scalars_impl; }
                if (ops.has_scheduler_impl == nullptr) { ops.has_scheduler_impl = &has_scheduler_impl; }
                if (ops.has_error_output_impl == nullptr) { ops.has_error_output_impl = &has_error_output_impl; }
                if (ops.has_recordable_state_impl == nullptr)
                {
                    ops.has_recordable_state_impl = &has_recordable_state_impl;
                }
                if (ops.input_view_impl == nullptr) { ops.input_view_impl = &input_view_impl; }
                if (ops.output_view_impl == nullptr) { ops.output_view_impl = &output_view_impl; }
                if (ops.state_view_impl == nullptr) { ops.state_view_impl = &state_view_impl; }
                if (ops.replace_state_impl == nullptr) { ops.replace_state_impl = &replace_state_impl; }
                if (ops.scalars_view_impl == nullptr) { ops.scalars_view_impl = &scalars_view_impl; }
                if (ops.scheduler_state_impl == nullptr) { ops.scheduler_state_impl = &scheduler_state_impl; }
                if (ops.global_state_view_impl == nullptr) { ops.global_state_view_impl = &global_state_view_impl; }
                if (ops.evaluation_clock_ptr_impl == nullptr)
                {
                    ops.evaluation_clock_ptr_impl = &evaluation_clock_ptr_impl;
                }
                if (ops.error_output_view_impl == nullptr) { ops.error_output_view_impl = &error_output_view_impl; }
                if (ops.recordable_state_view_impl == nullptr)
                {
                    ops.recordable_state_view_impl = &recordable_state_view_impl;
                }
                if (ops.wiring_input_activity.is_active == nullptr)
                {
                    ops.wiring_input_activity.is_active = &wiring_input_activity_detail::schema_activity;
                }
                if (ops.child_graph_inspection.visit_impl == nullptr)
                {
                    ops.child_graph_inspection.visit_impl = &child_graph_inspection_detail::visit_none;
                }
            }

            void clear() noexcept
            {
                ops_storage.clear();
                contexts.clear();
                schemas.clear();
                names.clear();
                canonical_types.clear();
            }

            std::deque<NodeTypeMetaData>                 schemas{};
            std::deque<NodeRuntimeContext>               contexts{};
            std::deque<NodeOps>                          ops_storage{};
            std::vector<std::unique_ptr<std::string>>    names{};
            std::unordered_map<const void *, std::vector<NodeTypeRef>>
                canonical_types{};
        };

        NodeRuntimeRegistry &node_runtime_registry()
        {
            static NodeRuntimeRegistry registry;
            return registry;
        }

    }  // namespace

    namespace
    {
        void validate_node_record(const TypeRecord &record)
        {
            if (!record.valid() || record.schema->family != TypeFamily::Node ||
                record.role != TypeRole::Runtime)
            {
                throw std::invalid_argument("NodeTypeRef requires a Node/Runtime TypeRecord");
            }
            const auto *schema = reinterpret_cast<const NodeTypeMetaData *>(record.schema);
            if (record.schema->kind != static_cast<TypeKind>(schema->node_kind))
            {
                throw std::invalid_argument("NodeTypeRef requires matching common and node schema kinds");
            }
            if (record.ops_abi_version != NODE_OPS_ABI_VERSION || record.ops == nullptr)
            {
                throw std::invalid_argument("NodeTypeRef requires the current node ops ABI version");
            }
            if (record.capabilities != node_type_capabilities(*record.plan))
            {
                throw std::invalid_argument("NodeTypeRef capabilities do not match its storage plan");
            }
        }
    }  // namespace

    TypeCapabilities node_type_capabilities(const MemoryUtils::StoragePlan &plan)
    {
        TypeCapabilities result = TypeCapabilities::Viewable | TypeCapabilities::Mutable;
        if (plan.can_default_construct()) result |= TypeCapabilities::Constructible;
        if (plan.trivially_destructible || plan.lifecycle.can_destroy())
            result |= TypeCapabilities::Destructible;
        if (plan.can_copy_construct()) result |= TypeCapabilities::Copyable;
        if (plan.can_move_construct()) result |= TypeCapabilities::Movable;
        return result;
    }

    NodeTypeRef intern_node_type(const NodeTypeMetaData &schema,
                                 const MemoryUtils::StoragePlan &plan,
                                 const NodeOps &ops,
                                 std::string_view implementation_label,
                                 std::span<const DebugField> supplied_debug_fields,
                                 const TypeRecord *debug_key_type,
                                 const TypeRecord *debug_element_type,
                                 const DebugDynamicLayout *debug_dynamic_layout)
    {
        if (!schema.header.valid() || schema.header.family != TypeFamily::Node ||
            schema.header.kind != static_cast<TypeKind>(schema.node_kind))
        {
            throw std::invalid_argument("intern_node_type requires a valid node schema header");
        }
        std::vector<DebugField> debug_fields;
        const auto *runtime_storage = plan.find_component("runtime_storage");
        if (runtime_storage == nullptr)
            throw std::logic_error("node debug descriptor could not resolve runtime storage");
        debug_fields.push_back(DebugField{
            .name = "graph",
            .offset = runtime_storage->offset + node_runtime_graph_offset(),
            .flags = DebugFieldFlags::IndirectEmbeddedPointer,
        });
        const auto append_value_owner = [&](const char *name, const ValueTypeMetaData *value_schema) {
            if (value_schema == nullptr) { return; }
            const auto *component = plan.find_component(name);
            const auto value_type = ValuePlanFactory::instance().type_for(value_schema);
            if (component == nullptr || !value_type)
                throw std::logic_error("node debug descriptor could not resolve a value owner field");
            debug_fields.push_back(DebugField{
                .name = name,
                .offset = component->offset,
                .type = value_type.record(),
                .flags = DebugFieldFlags::EmbeddedOwner,
            });
        };
        append_value_owner("state", schema.state_schema);
        append_value_owner("scalars", schema.scalar_schema);
        debug_fields.insert(debug_fields.end(), supplied_debug_fields.begin(), supplied_debug_fields.end());
        const auto &debug = intern_structured_debug_descriptor(
            schema.header, plan, DebugLayoutKind::Node,
            debug_fields.empty() ? nullptr : debug_fields.data(), debug_fields.size(), debug_key_type,
            debug_element_type, debug_dynamic_layout);
        const TypeRecordDefinition definition{
            .key = TypeRecordKey{.schema = &schema.header,
                                 .role = TypeRole::Runtime,
                                 .plan = &plan,
                                 .ops = &ops,
                                 .debug = &debug,
                                 .implementation_label = implementation_label},
            .ops_abi_version = NODE_OPS_ABI_VERSION,
            .capabilities = node_type_capabilities(plan),
        };
        return NodeTypeRef{&TypeRecordRegistry::instance().intern(definition)};
    }

    NodeTypeRef NodeTypeRef::checked(AnyPtr pointer)
    {
        if (pointer.is_unbound()) return {};
        if (!pointer.well_formed() || pointer.record() == nullptr)
            throw std::invalid_argument("NodeTypeRef requires a well-formed pointer");
        validate_node_record(*pointer.record());
        return NodeTypeRef{pointer.record()};
    }

    bool NodeTypeRef::valid() const noexcept
    {
        if (record_ == nullptr) return false;
        return fallback_on_exception(false, [&] {
            validate_node_record(*record_);
            return true;
        });
    }

    const NodeTypeMetaData *NodeTypeRef::schema() const noexcept
    {
        return record_ != nullptr ? reinterpret_cast<const NodeTypeMetaData *>(record_->schema) : nullptr;
    }

    const MemoryUtils::StoragePlan &NodeTypeRef::checked_plan() const
    {
        if (plan() == nullptr) throw std::logic_error("NodeTypeRef is unbound");
        return *plan();
    }

    NodePtr NodeTypeRef::typed_null() const noexcept
    {
        return NodePtr{AnyPtr{record_, nullptr, AccessMode::ReadOnly}, NodePtr::UncheckedTag{}};
    }

    NodePtr NodeTypeRef::read_only(const void *data) const noexcept
    {
        return NodePtr{AnyPtr{record_, data, AccessMode::ReadOnly}, NodePtr::UncheckedTag{}};
    }

    NodePtr NodeTypeRef::writable(void *data) const noexcept
    {
        return NodePtr{AnyPtr{record_, data, AccessMode::Writable}, NodePtr::UncheckedTag{}};
    }

    void notify_node_endpoint_child_modified(NodePtr             node,
                                             TSEndpointOwnerPort port,
                                             DateTime            mutation_time)
    {
        if (!node.valid()) { return; }

        const auto type = NodeView{node}.type();
        const auto &runtime = runtime_context(type.ops_ref().context);
        void *node_data = const_cast<void *>(node.data());
        switch (port)
        {
            case TSEndpointOwnerPort::Input: return;
            case TSEndpointOwnerPort::Output:
                node_output(runtime, node_data).record_child_modified(TS_DATA_NO_CHILD_ID, mutation_time);
                return;
            case TSEndpointOwnerPort::ErrorOutput:
                node_error_output(runtime, node_data).record_child_modified(TS_DATA_NO_CHILD_ID, mutation_time);
                return;
            case TSEndpointOwnerPort::RecordableState:
                node_recordable_state(runtime, node_data).record_child_modified(TS_DATA_NO_CHILD_ID, mutation_time);
                return;
        }
    }

    namespace
    {
        /** The generic planned extra fields a derived-type rebuild (error
            capture, passive inputs, structural SIGNAL) relays from the origin
            plan: the prepared-slot array and the runtime cache. Their offsets
            are resolved through the rebuilt node's own layout. */
        std::vector<NodeStorageField> relayed_extra_fields(const MemoryUtils::StoragePlan *origin_plan)
        {
            std::vector<NodeStorageField> fields;
            if (origin_plan == nullptr) { return fields; }
            for (const std::string_view name :
                 {node_prepared_inputs_field, node_runtime_cache_field, node_prepared_output_field})
            {
                if (const auto *component = origin_plan->find_component(name); component != nullptr)
                {
                    fields.push_back(NodeStorageField{name, component->plan});
                }
            }
            return fields;
        }
    }  // namespace

    const MemoryUtils::StoragePlan &node_storage_plan_for(
        const NodeTypeMetaData &schema,
        std::span<const NodeStorageField> extra_fields,
        std::span<const NodeStorageField> extra_fields_after_output)
    {
        auto builder = MemoryUtils::named_tuple();
        builder.add_field("runtime_storage", MemoryUtils::plan_for<NodeRuntimeStorage>());
        if (schema.input_schema != nullptr) { builder.add_field("input", MemoryUtils::plan_for<TSInput>()); }
        for (const NodeStorageField &field : extra_fields)
        {
            if (field.plan == nullptr) { throw std::logic_error("Node storage field requires a storage plan"); }
            builder.add_field(field.name, *field.plan);
        }
        if (schema.output_schema != nullptr) { builder.add_field("output", MemoryUtils::plan_for<TSOutput>()); }
        // Destroyed BEFORE the output (reverse-order destruction): for fields
        // holding links INTO the node's own output (see the header note).
        for (const NodeStorageField &field : extra_fields_after_output)
        {
            if (field.plan == nullptr) { throw std::logic_error("Node storage field requires a storage plan"); }
            builder.add_field(field.name, *field.plan);
        }
        if (schema.state_schema != nullptr) { builder.add_field("state", MemoryUtils::plan_for<Value>()); }
        if (schema.scalar_schema != nullptr) { builder.add_field("scalars", MemoryUtils::plan_for<Value>()); }
        if (schema.uses_scheduler)
        {
            builder.add_field("scheduler", MemoryUtils::plan_for<NodeSchedulerState>());
        }
        if (schema.uses_global_state)
        {
            builder.add_field("global_state", MemoryUtils::plan_for<std::optional<GlobalStateView>>());
        }
        // A scheduler view carries the clock, so a scheduling node caches
        // the clock pointer as a clock-injecting node does; without the
        // component every injection re-derived it through the graph and
        // executor ops tables.
        if (schema.uses_evaluation_clock || schema.uses_scheduler)
        {
            builder.add_field("evaluation_clock", MemoryUtils::plan_for<ClockPtr>());
        }
        if (schema.error_output_schema != nullptr)
        {
            builder.add_field("error_output", MemoryUtils::plan_for<TSOutput>());
        }
        if (schema.recordable_state_schema != nullptr)
        {
            builder.add_field("recordable_state", MemoryUtils::plan_for<TSOutput>());
        }
        return builder.build();
    }

    std::string_view NodeTypeMetaData::name() const noexcept
    {
        return display_name != nullptr ? std::string_view{display_name} : std::string_view{};
    }

    bool NodeTypeMetaData::has_input() const noexcept { return input_schema != nullptr; }
    bool NodeTypeMetaData::has_output() const noexcept { return output_schema != nullptr; }
    bool NodeTypeMetaData::has_state() const noexcept { return state_schema != nullptr; }
    bool NodeTypeMetaData::has_scalars() const noexcept { return scalar_schema != nullptr; }
    bool NodeTypeMetaData::has_error_output() const noexcept { return error_output_schema != nullptr; }
    bool NodeTypeMetaData::has_recordable_state() const noexcept { return recordable_state_schema != nullptr; }

    NodeView::NodeView() noexcept = default;

    NodeView::NodeView(NodePtr pointer) noexcept : pointer_(pointer) {}

    NodeView::NodeView(NodeTypeRef type, void *memory) noexcept
        : pointer_(type && memory != nullptr ? type.writable(memory) : NodePtr{})
    {
    }

    bool NodeView::valid() const noexcept { return pointer_.valid(); }
    NodeTypeRef NodeView::type() const noexcept { return NodeTypeRef{pointer_.record()}; }
    NodePtr NodeView::pointer() const noexcept { return pointer_; }
    const NodeTypeMetaData *NodeView::schema() const noexcept
    {
        return type().schema();
    }
    void *NodeView::data() const noexcept { return const_cast<void *>(pointer_.data()); }

    void *NodeView::prepared_input_routes() const noexcept
    {
        if (!valid()) { return nullptr; }
        const NodeOps &table = ops();
        if (table.context == nullptr) { return nullptr; }
        const auto &context = *static_cast<const NodeRuntimeContext *>(table.context);
        if (context.layout.prepared_inputs_offset == NodeRuntimeLayout::npos) { return nullptr; }
        return MemoryUtils::advance(data(), context.layout.prepared_inputs_offset);
    }

    void *NodeView::prepared_output() const noexcept
    {
        if (!valid()) { return nullptr; }
        const NodeOps &table = ops();
        if (table.context == nullptr) { return nullptr; }
        const auto &context = *static_cast<const NodeRuntimeContext *>(table.context);
        if (context.layout.prepared_output_offset == NodeRuntimeLayout::npos) { return nullptr; }
        return MemoryUtils::advance(data(), context.layout.prepared_output_offset);
    }

    void *NodeView::runtime_cache() const noexcept
    {
        if (!valid()) { return nullptr; }
        const NodeOps &table = ops();
        if (table.context == nullptr) { return nullptr; }
        const auto &context = *static_cast<const NodeRuntimeContext *>(table.context);
        if (context.layout.runtime_cache_offset == NodeRuntimeLayout::npos) { return nullptr; }
        return MemoryUtils::advance(data(), context.layout.runtime_cache_offset);
    }

    std::string_view NodeView::label() const noexcept
    {
        return ops().label_impl(ops().context, data());
    }

    std::uint64_t NodeView::instance_identity() const noexcept {
        return valid() ? ops().instance_identity_impl(ops().context, data()) : 0;
    }

    const NodeCheckpointIdentity &NodeView::checkpoint_identity() const noexcept
    {
        return ops().checkpoint_identity_impl(ops().context, data());
    }

    const NodeCheckpointOps &NodeView::checkpoint_ops() const noexcept { return *ops().checkpoint_ops; }
    bool NodeView::owns_output() const noexcept { return ops().owns_output_impl(ops().context, data()); }

    NodeKind NodeView::node_kind() const noexcept
    {
        return schema() != nullptr ? schema()->node_kind : NodeKind::Compute;
    }

    bool NodeView::started() const noexcept
    {
        return ops().started_impl(ops().context, data());
    }

    bool NodeView::is_starting() const noexcept
    {
        return ops().starting_impl(ops().context, data());
    }

    bool NodeView::is_stopping() const noexcept
    {
        return ops().stopping_impl(ops().context, data());
    }

    std::size_t NodeView::node_index() const noexcept
    {
        return ops().node_index_impl(ops().context, data());
    }

    GraphValue *NodeView::graph_value() const noexcept
    {
        return ops().graph_impl(ops().context, data());
    }

    GraphView NodeView::graph() const
    {
        auto *graph = graph_value();
        return graph != nullptr ? graph->view() : GraphView{};
    }

    bool NodeView::has_input() const noexcept
    {
        return ops().has_input_impl(ops().context, data());
    }

    bool NodeView::has_output() const noexcept
    {
        return ops().has_output_impl(ops().context, data());
    }

    bool NodeView::has_state() const noexcept
    {
        return ops().has_state_impl(ops().context, data());
    }

    bool NodeView::has_scalars() const noexcept
    {
        return ops().has_scalars_impl(ops().context, data());
    }

    bool NodeView::has_scheduler() const noexcept
    {
        return ops().has_scheduler_impl(ops().context, data());
    }

    bool NodeView::has_error_output() const noexcept
    {
        return ops().has_error_output_impl(ops().context, data());
    }

    bool NodeView::has_recordable_state() const noexcept
    {
        return ops().has_recordable_state_impl(ops().context, data());
    }

    TSInputView NodeView::input(DateTime evaluation_time) const
    {
        return ops().input_view_impl(ops().context, data(), evaluation_time);
    }

    TSOutputView NodeView::output(DateTime evaluation_time) const
    {
        return ops().output_view_impl(ops().context, data(), evaluation_time);
    }

    ValueView NodeView::state() const
    {
        return ops().state_view_impl(ops().context, data());
    }

    void NodeView::replace_state(Value value) const
    {
        ops().replace_state_impl(ops().context, data(), std::move(value));
    }

    ValueView NodeView::scalars() const
    {
        return ops().scalars_view_impl(ops().context, data());
    }

    NodeSchedulerState &NodeView::scheduler_state() const
    {
        return *ops().scheduler_state_impl(ops().context, data());
    }

    GlobalStateView NodeView::global_state() const
    {
        return ops().global_state_view_impl(ops().context, data());
    }

    ClockPtr NodeView::evaluation_clock_ptr() const
    {
        return ops().evaluation_clock_ptr_impl(ops().context, data());
    }

    EvaluationClockView NodeView::evaluation_clock() const
    {
        return EvaluationClockView{evaluation_clock_ptr()};
    }

    TSOutputView NodeView::error_output(DateTime evaluation_time) const
    {
        return ops().error_output_view_impl(ops().context, data(), evaluation_time);
    }

    TSOutputView NodeView::recordable_state(DateTime evaluation_time) const
    {
        return ops().recordable_state_view_impl(ops().context, data(), evaluation_time);
    }

    NodeStorageMetrics NodeView::storage_metrics() const noexcept
    {
        NodeStorageMetrics result{};
        if (!valid()) { return result; }
        if (const auto *plan = type().plan(); plan != nullptr)
        {
            result.static_bytes = plan->layout.size;
        }
        const NodeOps &node_ops = ops();
        if (node_ops.storage_metrics_impl != nullptr)
        {
            result = node_ops.storage_metrics_impl(
                node_ops.extended_view_context, data());
            result.static_bytes = type().plan() != nullptr ? type().plan()->layout.size : 0;
        }

        struct TSDataIdentity
        {
            const TypeRecord *record{nullptr};
            const void *memory{nullptr};
        };
        std::array<TSDataIdentity, 3> attributed_ts_data{};
        std::size_t attributed_count = 0;
        const auto add_ts_output_storage = [&result, &attributed_ts_data,
                                            &attributed_count](const TSOutputView &view) noexcept {
            const TSDataView &data = view.data_view();
            const TSDataIdentity identity{
                .record = data.storage_type().record(),
                .memory = data.data(),
            };
            bool already_attributed = false;
            for (std::size_t index = 0; index < attributed_count; ++index)
            {
                const auto &existing = attributed_ts_data[index];
                if (existing.record == identity.record &&
                    existing.memory == identity.memory)
                {
                    already_attributed = true;
                    break;
                }
            }
            if (already_attributed) { return; }
            attributed_ts_data[attributed_count++] = identity;
            const DynamicStorageMetrics metrics = view.dynamic_storage_metrics();
            result.dynamic_live_bytes += metrics.live_bytes;
            result.dynamic_reserved_bytes += metrics.reserved_bytes;
        };
        const auto add_value_storage = [&result](const ValueView &view) noexcept {
            const DynamicStorageMetrics metrics = view.dynamic_storage_metrics();
            result.dynamic_live_bytes += metrics.live_bytes;
            result.dynamic_reserved_bytes += metrics.reserved_bytes;
        };
        // Graph diagnostics are cold-path and must not affect graph execution.
        static_cast<void>(fallback_on_exception(false, [&] {
            if (has_state()) { add_value_storage(state()); }
            if (has_scalars()) { add_value_storage(scalars()); }
            if (has_input())
            {
                const DynamicStorageMetrics metrics = input(MIN_DT).dynamic_storage_metrics();
                result.dynamic_live_bytes += metrics.live_bytes;
                result.dynamic_reserved_bytes += metrics.reserved_bytes;
            }
            if (has_output()) { add_ts_output_storage(output(MIN_DT)); }
            if (has_error_output()) { add_ts_output_storage(error_output(MIN_DT)); }
            if (has_recordable_state()) { add_ts_output_storage(recordable_state(MIN_DT)); }
            return true;
        }));
        return result;
    }

    NodeInspectionMetrics NodeView::inspection_metrics() const noexcept
    {
        if (!valid()) { return {}; }
        const NodeOps &node_ops = ops();
        return node_ops.inspection_metrics_impl != nullptr
                   ? node_ops.inspection_metrics_impl(
                         node_ops.extended_view_context, data())
                   : NodeInspectionMetrics{};
    }

    void NodeView::start(DateTime evaluation_time) const { ops().start_impl(ops().context, *this, evaluation_time); }
    void NodeView::stop(DateTime evaluation_time) const { ops().stop_impl(ops().context, *this, evaluation_time); }
    bool NodeView::evaluate(DateTime evaluation_time) const
    {
        return ops().evaluate_impl(ops().context, *this, evaluation_time);
    }
    const NodeOps &NodeView::ops() const
    {
        return type().ops_ref();
    }

    NodeValue::NodeValue() noexcept = default;

    NodeValue::NodeValue(const NodeBuilder &builder, std::size_t node_index)
    {
        const auto type = builder.type();
        storage_ = storage_type::owning_constructed(*type.record(), [&](void *dst) {
            builder.construct_node_storage(dst, node_index);
        });
    }

    NodeValue::~NodeValue() = default;

    NodeValue::NodeValue(NodeValue &&other) noexcept
        : storage_(std::move(other.storage_))
    {
    }

    NodeValue &NodeValue::operator=(NodeValue &&other) noexcept
    {
        if (this != &other) { storage_ = std::move(other.storage_); }
        return *this;
    }

    bool NodeValue::has_value() const noexcept { return storage_.has_value(); }
    NodeTypeRef NodeValue::type() const noexcept { return NodeTypeRef{storage_.binding()}; }
    const NodeTypeMetaData *NodeValue::schema() const noexcept
    {
        return type().schema();
    }

    NodeView NodeValue::view()
    {
        return NodeView{type(), storage_.data()};
    }

    NodeView NodeValue::view() const
    {
        return NodeView{type(), const_cast<void *>(storage_.data())};
    }

    void NodeValue::attach_graph(GraphValue *graph, std::size_t node_index)
    {
        if (!has_value()) { return; }
        const auto node_type = type();
        const auto &table = node_type.ops_ref();
        table.attach_graph_impl(table.context, storage_.data(), graph, node_index);
    }

    NodeBuilder::NodeBuilder() = default;

    NodeBuilder NodeBuilder::native(NodeTypeMetaData schema,
                                    NodeCallbacks callbacks,
                                    TSEndpointSchema input_endpoint,
                                    std::string_view implementation_label)
    {
        NodeTypeDescriptor descriptor;
        descriptor.schema = std::move(schema);
        descriptor.callbacks = std::move(callbacks);
        descriptor.implementation_label = implementation_label;
        return from_descriptor(std::move(descriptor), std::move(input_endpoint));
    }

    NodeBuilder NodeBuilder::from_descriptor(NodeTypeDescriptor descriptor,
                                             TSEndpointSchema input_endpoint) {
      return from_descriptor_impl(std::move(descriptor), nullptr,
                                  std::move(input_endpoint));
    }

    NodeBuilder
    NodeBuilder::from_canonical_descriptor(NodeTypeDescriptor descriptor,
                                           const void *runtime_type_id,
                                           TSEndpointSchema input_endpoint) {
      if (runtime_type_id == nullptr) {
        throw std::invalid_argument(
            "from_canonical_descriptor requires a non-null runtime type id");
      }
      return from_descriptor_impl(std::move(descriptor), runtime_type_id,
                                  std::move(input_endpoint));
    }

    NodeBuilder
    NodeBuilder::from_descriptor_impl(NodeTypeDescriptor descriptor,
                                      const void *runtime_type_id,
                                      TSEndpointSchema input_endpoint) {
      if (descriptor.schema.input_schema != nullptr &&
          !input_endpoint.empty() &&
          !time_series_schema_equivalent(descriptor.schema.input_schema,
                                         input_endpoint.schema())) {
        throw std::invalid_argument("NodeBuilder input endpoint schema does "
                                    "not match node input schema");
      }
      if (descriptor.schema.output_schema != nullptr &&
          !descriptor.schema.output_endpoint_schema.empty() &&
          !time_series_schema_equivalent(
              descriptor.schema.output_schema,
              descriptor.schema.output_endpoint_schema.schema())) {
        throw std::invalid_argument("NodeBuilder output endpoint schema does "
                                    "not match node output schema");
      }
      if (descriptor.schema.output_schema == nullptr &&
          !descriptor.schema.output_endpoint_schema.empty()) {
        throw std::invalid_argument(
            "NodeBuilder output endpoint requires a node output schema");
      }

      const auto &plan = descriptor.storage_plan != nullptr
                             ? *descriptor.storage_plan
                             : node_storage_plan_for(descriptor.schema);
      const auto type = node_runtime_registry().make_type(
          std::move(descriptor.schema), std::move(descriptor.callbacks), plan,
          descriptor.ops, descriptor.implementation_label, runtime_type_id,
          std::move(descriptor.debug_fields),
          std::move(descriptor.dynamic_debug));
      return NodeBuilder{type, std::move(input_endpoint)};
    }

    NodeBuilder::NodeBuilder(NodeTypeRef type, TSEndpointSchema input_endpoint)
        : type_(type),
          input_endpoint_(std::move(input_endpoint))
    {
    }

    void NodeBuilder::refresh_input_builder()
    {
        input_builder_ = nullptr;
        if (!type_) { return; }

        const auto *node_schema = type_.schema();
        if (node_schema != nullptr && node_schema->input_schema != nullptr)
        {
            input_builder_ = &input_builder_for(*node_schema->input_schema, input_endpoint_);
        }
    }

    bool node_replays_output_events(const NodeView &node) noexcept
    {
        // GraphBuilder constructs each of its nodes with this native storage.
        const auto &storage = node_storage(runtime_context(node.type().ops_ref().context), node.data());
        return (storage.metadata_fields & node_runtime_detail::replay_field) != 0;
    }

    NodeBuilder &NodeBuilder::replays_output_events(bool enabled) noexcept
    {
        node_runtime_detail::set_flag(metadata_fields_, node_runtime_detail::replay_field, enabled);
        metadata_fields_ |= node_runtime_detail::replay_override_field;
        return *this;
    }

    bool NodeBuilder::replays_output_events() const noexcept
    {
        return (metadata_fields_ & node_runtime_detail::replay_field) != 0;
    }

    NodeBuilder &NodeBuilder::replace_implementation(NodeBuilder replacement, bool replays_by_default)
    {
        replacement.metadata_ = std::move(metadata_);
        replacement.metadata_fields_ = metadata_fields_;
        if ((metadata_fields_ & node_runtime_detail::replay_override_field) == 0)
        {
            node_runtime_detail::set_flag(replacement.metadata_fields_, node_runtime_detail::replay_field, replays_by_default);
        }
        replacement.scalars_ = std::move(scalars_);
        replacement.output_value_storage_ = output_value_storage_;
        *this = std::move(replacement);
        return *this;
    }

    NodeBuilder &NodeBuilder::label(std::string label)
    {
        using namespace node_runtime_detail;
        if (label == this->label()) { return *this; }
        const bool has_label = !label.empty();
        const bool has_checkpoint = metadata_ && (metadata_fields_ & checkpoint_field) != 0;
        const bool exclusive = metadata_.use_count() == 1;
        if (!has_label)
        {
            if (has_checkpoint)
            {
                metadata_ = exclusive
                    ? std::make_shared<CheckpointMetadata>(std::move(exclusive_identity(metadata_, metadata_fields_)))
                    : std::make_shared<CheckpointMetadata>(checkpoint_identity());
            }
            else { metadata_.reset(); }
        }
        else if (exclusive && (metadata_fields_ & label_field) != 0)
        {
            exclusive_label(metadata_, metadata_fields_) = std::move(label);
        }
        else if (has_checkpoint)
        {
            metadata_ = exclusive
                ? std::make_shared<CompleteMetadata>(std::move(label), std::move(exclusive_identity(metadata_, metadata_fields_)))
                : std::make_shared<CompleteMetadata>(std::move(label), checkpoint_identity());
        }
        else
        {
            metadata_ = std::make_shared<LabelMetadata>(std::move(label));
        }
        set_diagnostic_fields(metadata_fields_, has_label, has_checkpoint);
        return *this;
    }

    std::string_view NodeBuilder::label() const noexcept
    {
        return node_runtime_detail::metadata_label(metadata_.get(), metadata_fields_);
    }

    NodeBuilder &NodeBuilder::checkpoint_identity(NodeCheckpointIdentity identity)
    {
        using namespace node_runtime_detail;
        const bool has_checkpoint = !empty_identity(identity);
        const bool has_label = metadata_ && (metadata_fields_ & label_field) != 0;
        const bool exclusive = metadata_.use_count() == 1;
        if (!has_checkpoint)
        {
            if (has_label)
            {
                if ((metadata_fields_ & checkpoint_field) == 0) { return *this; }
                metadata_ = exclusive
                    ? std::make_shared<LabelMetadata>(std::move(exclusive_label(metadata_, metadata_fields_)))
                    : std::make_shared<LabelMetadata>(std::string{label()});
            }
            else { metadata_.reset(); }
        }
        else if (exclusive && (metadata_fields_ & checkpoint_field) != 0)
        {
            exclusive_identity(metadata_, metadata_fields_) = std::move(identity);
        }
        else if (has_label)
        {
            metadata_ = exclusive
                ? std::make_shared<CompleteMetadata>(std::move(exclusive_label(metadata_, metadata_fields_)), std::move(identity))
                : std::make_shared<CompleteMetadata>(std::string{label()}, std::move(identity));
        }
        else
        {
            metadata_ = std::make_shared<CheckpointMetadata>(std::move(identity));
        }
        set_diagnostic_fields(metadata_fields_, has_label, has_checkpoint);
        return *this;
    }

    const NodeCheckpointIdentity &NodeBuilder::checkpoint_identity() const noexcept
    {
        return node_runtime_detail::metadata_identity(metadata_.get(), metadata_fields_);
    }

    NodeBuilder &NodeBuilder::input_endpoint(TSEndpointSchema endpoint)
    {
        if (!type_)
        {
            if (!endpoint.empty()) { throw std::logic_error("NodeBuilder has no binding"); }
        }
        else
        {
            const auto *node_schema = type_.schema();
            const auto *schema = node_schema != nullptr ? node_schema->input_schema : nullptr;
            if (schema != nullptr && !endpoint.empty() && !time_series_schema_equivalent(schema, endpoint.schema()))
            {
                const auto *specialized = endpoint.schema();
                const auto is_structural_signal_specialization = [&]() {
                    if (schema->kind != TSTypeKind::TSB || specialized == nullptr ||
                        specialized->kind != TSTypeKind::TSB ||
                        schema->field_count() != specialized->field_count())
                    {
                        return false;
                    }
                    for (std::size_t index = 0; index < schema->field_count(); ++index)
                    {
                        const auto &declared_field = schema->fields()[index];
                        const auto &actual_field = specialized->fields()[index];
                        const std::string_view declared_name =
                            declared_field.name != nullptr ? declared_field.name : "";
                        const std::string_view actual_name =
                            actual_field.name != nullptr ? actual_field.name : "";
                        if (declared_name != actual_name) { return false; }
                        if (time_series_schema_equivalent(declared_field.type, actual_field.type)) { continue; }
                        const bool fixed_structural = actual_field.type != nullptr &&
                            (actual_field.type->kind == TSTypeKind::TSB ||
                             (actual_field.type->kind == TSTypeKind::TSL &&
                              !actual_field.type->is_unbounded_tsl()));
                        if (declared_field.type == nullptr ||
                            declared_field.type->kind != TSTypeKind::SIGNAL || !fixed_structural)
                        {
                            return false;
                        }
                    }
                    return true;
                }();
                if (!is_structural_signal_specialization)
                {
                    throw std::invalid_argument("NodeBuilder input endpoint schema does not match node input schema");
                }

                const NodeOps &node_ops = type_.ops_ref();
                if (node_ops.start_impl != &start_impl || node_ops.stop_impl != &stop_impl ||
                    node_ops.context == nullptr)
                {
                    throw std::invalid_argument(
                        "structural SIGNAL inputs are only supported on native nodes");
                }
                const auto &origin = *static_cast<const NodeRuntimeContext *>(node_ops.context);
                NodeTypeMetaData rebound_schema = *node_schema;
                rebound_schema.input_schema = specialized;

                const std::vector<NodeStorageField> extra_fields = relayed_extra_fields(origin.plan);
                const auto &plan = node_storage_plan_for(rebound_schema, extra_fields);
                type_ = node_runtime_registry().make_type(
                    std::move(rebound_schema), origin.callbacks, plan, NodeOps{},
                    type_.record()->implementation_name(), origin.runtime_type_id);
            }
            if (schema == nullptr && !endpoint.empty())
            {
                throw std::invalid_argument("NodeBuilder input endpoint requires a node input schema");
            }
        }
        input_endpoint_ = std::move(endpoint);
        input_builder_ = nullptr;
        return *this;
    }

    NodeBuilder &NodeBuilder::scalars(Value scalars)
    {
        scalars_ = std::move(scalars);
        return *this;
    }

    const Value &NodeBuilder::scalars() const noexcept
    {
        return scalars_;
    }

    NodeTypeRef NodeBuilder::type() const
    {
        if (!type_) { throw std::logic_error("NodeBuilder has no type"); }
        return type_;
    }

    void NodeBuilder::visit_child_graphs(void *visitor_context, ChildGraphVisitor visitor) const
    {
        if (!type_) { throw std::logic_error("NodeBuilder has no type"); }
        if (visitor == nullptr)
        {
            throw std::invalid_argument("NodeBuilder::visit_child_graphs requires a visitor");
        }
        const ChildGraphInspectionOps &inspection = type_.ops_ref().child_graph_inspection;
        inspection.visit_impl(inspection.context, *this, visitor_context, visitor);
    }

    NodeBuilder NodeBuilder::with_error_capture(const TSValueTypeMetaData *error_schema,
                                                ErrorCaptureOptions options) const
    {
        if (!type_) { throw std::logic_error("NodeBuilder has no type"); }
        if (error_schema == nullptr) { throw std::invalid_argument("with_error_capture requires an error schema"); }

        const NodeOps &node_ops = type_.ops_ref();
        if (node_ops.context == nullptr)
        {
            throw std::invalid_argument(
                "with_error_capture: error capture is only supported on native nodes");
        }
        const auto &origin = *static_cast<const NodeRuntimeContext *>(node_ops.context);
        // A specialised native evaluator may retain a callback specifically
        // for derived error-capture types. Custom lifecycle nodes
        // (nested/map/switch) cannot be converted to the standard evaluator.
        const bool uses_standard_evaluator = node_ops.evaluate_impl == &evaluate_impl;
        const bool has_capture_fallback = node_ops.start_impl == &start_impl &&
                                          node_ops.stop_impl == &stop_impl &&
                                          (static_cast<bool>(origin.callbacks.evaluate) || static_cast<bool>(origin.callbacks.evaluate_result));
        if (!uses_standard_evaluator && !has_capture_fallback)
        {
            throw std::invalid_argument(
                "with_error_capture: error capture is only supported on native nodes");
        }

        NodeTypeMetaData schema = *type_.schema();
        schema.error_output_schema = error_schema;
        if (schema.captures_errors)
        {
            options.trace_back_depth =
                std::max(schema.error_capture.trace_back_depth, options.trace_back_depth);
            options.capture_values = schema.error_capture.capture_values || options.capture_values;
            options.canonical_errors = schema.error_capture.canonical_errors || options.canonical_errors;
        }
        schema.captures_errors     = true;
        schema.error_capture       = options;

        // Preserve the generic planned fields (prepared-slot array, runtime
        // cache): callbacks resolve each field's offset through the rebuilt
        // layout, never from the origin plan.
        const std::vector<NodeStorageField> extra_fields = relayed_extra_fields(origin.plan);
        const auto &plan = node_storage_plan_for(schema, extra_fields);
        NodeOps capture_ops{};
        capture_ops.wiring_input_activity = node_ops.wiring_input_activity;
        const auto type = node_runtime_registry().make_type(
            std::move(schema), origin.callbacks, plan, capture_ops,
            type_.record()->implementation_name(), origin.runtime_type_id);

        NodeBuilder result{type, input_endpoint_};
        result.output_endpoint_ = output_endpoint_;
        result.output_value_storage_ = output_value_storage_;
        result.metadata_        = metadata_;
        result.metadata_fields_ = metadata_fields_;
        result.scalars_         = scalars_;
        return result;
    }

    NodeBuilder NodeBuilder::with_passive_inputs(std::span<const std::size_t> slots) const
    {
        if (!type_) { throw std::logic_error("NodeBuilder has no type"); }
        if (slots.empty()) { return *this; }

        const NodeOps &node_ops = type_.ops_ref();
        // Nodes using the standard start/stop operations share the native
        // input-activation protocol even when they provide a specialised
        // evaluator. Custom lifecycle nodes (nested/map/switch) manage their
        // own activation and cannot be rebound this way.
        if (node_ops.start_impl != &start_impl || node_ops.stop_impl != &stop_impl ||
            node_ops.context == nullptr)
        {
            throw std::invalid_argument("passive inputs are only supported on native nodes");
        }

        NodeTypeMetaData schema = *type_.schema();
        const std::size_t input_count =
            schema.input_schema != nullptr && schema.input_schema->kind == TSTypeKind::TSB
                ? schema.input_schema->field_count()
                : (schema.input_schema != nullptr ? 1 : 0);

        std::vector<std::size_t> active;
        if (schema.active_inputs.has_value()) { active = *schema.active_inputs; }
        else
        {
            active.resize(input_count);
            for (std::size_t slot = 0; slot < input_count; ++slot) { active[slot] = slot; }
        }
        const bool had_scheduled_input = !active.empty() || !schema.structural_inputs.empty();
        for (const std::size_t slot : slots)
        {
            if (slot >= input_count) { throw std::out_of_range("passive input slot is out of range"); }
            std::erase(active, slot);
            std::erase(schema.structural_inputs, slot);
        }
        if (had_scheduled_input && active.empty() && schema.structural_inputs.empty())
        {
            throw std::invalid_argument(
                "passive would deactivate every input of the node — it could never evaluate");
        }
        schema.active_inputs = std::move(active);

        return rebound_input_activity(std::move(schema));
    }

    NodeBuilder NodeBuilder::rebound_input_activity(NodeTypeMetaData schema) const
    {
        const NodeOps &node_ops = type_.ops_ref();
        const auto &origin = *static_cast<const NodeRuntimeContext *>(node_ops.context);
        // Preserve non-standard planned fields (see with_error_capture).
        const std::vector<NodeStorageField> extra_fields = relayed_extra_fields(origin.plan);
        const auto &plan = node_storage_plan_for(schema, extra_fields);
        const auto type = node_runtime_registry().make_type(
            std::move(schema), origin.callbacks, plan, node_ops,
            type_.record()->implementation_name(), origin.runtime_type_id);

        NodeBuilder result{type, input_endpoint_};
        result.output_endpoint_ = output_endpoint_;
        result.output_value_storage_ = output_value_storage_;
        result.metadata_        = metadata_;
        result.metadata_fields_ = metadata_fields_;
        result.scalars_         = scalars_;
        return result;
    }

    NodeBuilder NodeBuilder::with_passive_members(std::vector<std::vector<std::size_t>> members) const
    {
        if (!type_) { throw std::logic_error("NodeBuilder has no type"); }
        if (members.empty()) { return *this; }
        const NodeOps &node_ops = type_.ops_ref();
        if (node_ops.start_impl != &start_impl || node_ops.stop_impl != &stop_impl || node_ops.context == nullptr)
        {
            throw std::invalid_argument("passive inputs are only supported on native nodes");
        }
        NodeTypeMetaData schema = *type_.schema();
        schema.passive_members = std::move(members);
        return rebound_input_activity(std::move(schema));
    }

    const TSEndpointSchema &NodeBuilder::input_endpoint() const noexcept
    {
        return input_endpoint_;
    }

    NodeBuilder &NodeBuilder::output_endpoint(TSEndpointSchema endpoint)
    {
        const auto *type_meta = type_.schema();
        if (type_meta == nullptr || type_meta->output_schema == nullptr)
        {
            throw std::invalid_argument("NodeBuilder output endpoint requires a node output schema");
        }
        if (!endpoint.empty() && !time_series_schema_equivalent(type_meta->output_schema, endpoint.schema()))
        {
            throw std::invalid_argument("NodeBuilder output endpoint schema does not match node output schema");
        }
        output_endpoint_ = std::move(endpoint);
        resolved_outputs_.record.reset();
        return *this;
    }

    const TSEndpointSchema &NodeBuilder::output_endpoint() const noexcept
    {
        return output_endpoint_;
    }

    NodeBuilder &NodeBuilder::output_value_storage(ValueStorageVariant storage) noexcept
    {
        output_value_storage_ = storage;
        return *this;
    }

    std::shared_ptr<const NodeBuilder::ResolvedOutputTypes> NodeBuilder::resolved_output_types() const
    {
        const TypeRealizationSnapshot *snapshot    = active_type_realization();
        const bool                     graph_value = active_graph_value_realization();
        {
            const std::lock_guard lock{resolved_outputs_.mutex};
            if (const auto &current = resolved_outputs_.record;
                current && current->snapshot == snapshot && current->graph_value == graph_value &&
                current->storage == output_value_storage_)
            {
                return current;
            }
        }
        // Resolve outside the lock: the factory takes its own mutex, and a
        // thread under another realization must not wait on this one.
        auto record         = std::make_shared<ResolvedOutputTypes>();
        record->snapshot    = snapshot;
        record->graph_value = graph_value;
        record->storage     = output_value_storage_;
        if (const auto *schema = type_.schema(); schema != nullptr)
        {
            if (schema->output_schema != nullptr)
            {
                const auto &endpoint = output_endpoint_.empty() ? schema->output_endpoint_schema : output_endpoint_;
                record->output = endpoint.empty()
                    ? TSOutput::resolved_type_for(schema->output_schema, output_value_storage_)
                    : detail::resolved_endpoint_output_type(endpoint);
            }
            if (schema->error_output_schema != nullptr)
            {
                record->error_output =
                    TSOutput::resolved_type_for(schema->error_output_schema, ValueStorageVariant::Native);
            }
            if (schema->recordable_state_schema != nullptr)
            {
                record->recordable_state =
                    TSOutput::resolved_type_for(schema->recordable_state_schema, ValueStorageVariant::Native);
            }
        }
        std::shared_ptr<const ResolvedOutputTypes> published = std::move(record);
        {
            const std::lock_guard lock{resolved_outputs_.mutex};
            resolved_outputs_.record = published;
        }
        return published;
    }

    ValueStorageVariant NodeBuilder::output_value_storage() const noexcept
    {
        return output_value_storage_;
    }

    void NodeBuilder::construct_node_storage(void *memory, std::size_t node_index) const
    {
        if (memory == nullptr) { throw std::logic_error("NodeBuilder::construct_node_storage requires memory"); }

        const auto type = this->type();
        const auto &runtime = runtime_context(type.ops_ref().context);
        const TSInputBuilder *input_builder = input_builder_;
        if (runtime.layout.has_input() && input_builder == nullptr)
        {
            input_builder = &input_builder_for(*type.schema()->input_schema, input_endpoint());
        }
        // Held for the construction: the builder may publish another
        // realization's record meanwhile without invalidating this one.
        const auto resolved_outputs = resolved_output_types();
        construct_node_storage_impl(runtime,
                                    *type.schema(),
                                    input_builder,
                                    *resolved_outputs,
                                    metadata_,
                                    metadata_fields_,
                                    scalars(),
                                    memory);

        const auto &effective_output = output_endpoint_.empty() ? type.schema()->output_endpoint_schema : output_endpoint_;
        node_storage(runtime, memory).owns_output = effective_output.empty() || effective_output.is_local();

        const auto &table = type.ops_ref();
        table.attach_graph_impl(table.context, memory, nullptr, node_index);
    }

    NodeValue NodeBuilder::make_node(std::size_t node_index) const
    {
        return NodeValue{*this, node_index};
    }

    void clear_node_runtime_types() noexcept
    {
        clear_debug_descriptors(TypeFamily::Node);
        node_runtime_registry().clear();
    }

    std::size_t detail::node_runtime_type_count() noexcept
    {
        return node_runtime_registry().schemas.size();
    }

}  // namespace hgraph
