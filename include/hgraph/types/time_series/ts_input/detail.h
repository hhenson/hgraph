#ifndef HGRAPH_CPP_TS_INPUT_DETAIL_H
#define HGRAPH_CPP_TS_INPUT_DETAIL_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/time_series/ts_input.h>

#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/utils/small_dense_ptr_map.h>

#include <cstddef>
#include <memory>
#include <string_view>
#include <vector>

namespace hgraph::detail
{
    struct TSInputEndpointOps;
    struct TSInputActiveTarget;
    struct TSInputViewOps;

    /**
     * True when the endpoint's input storage representation is independent of
     * the graph's TypeRealizationSnapshot.
     *
     * Peered leaves own only target-link state, so their storage can be shared
     * across graph realizations. Non-peered projections are likewise stable
     * when every descendant is peered. An owned endpoint embeds local payload
     * storage and must therefore be resolved while the constructing graph's
     * realization scope is active.
     */
    [[nodiscard]] inline bool
    input_storage_type_is_realization_invariant(const TSEndpointSchema &endpoint) noexcept
    {
        if (endpoint.empty()) { return false; }
        if (endpoint.is_peered()) { return true; }
        if (endpoint.is_local()) { return false; }
        for (const auto &child : endpoint.children())
        {
            if (!input_storage_type_is_realization_invariant(child)) { return false; }
        }
        return true;
    }

    struct TSInputChildProjection
    {
        TSDataView visible{};
        TSDataView target_link{};
    };

    [[nodiscard]] bool output_view_bound(const TSOutputView &output) noexcept;
    [[nodiscard]] const TSDataView &empty_ts_data_view() noexcept;
    void validate_input_view_kind(const TSValueTypeMetaData *schema, TSTypeKind expected, const char *what);
    [[nodiscard]] const TSInputEndpointOps &input_endpoint_ops_for(const TSValueTypeMetaData *schema);
    [[nodiscard]] TSDataView structural_observation_for(const TSDataView &source);
    [[nodiscard]] bool has_published_structural_state(const TSDataView &source,
                                                       DateTime transition_time);
    [[nodiscard]] TSRoleTypeRef output_data_storage_type_for(const TSEndpointSchema &endpoint_schema);
    /** Resolve the same physical type for direct endpoint construction and reusable node builders. */
    [[nodiscard]] TSOutputTypeRef resolved_endpoint_output_type(const TSEndpointSchema &endpoint_schema);

    [[nodiscard]] TSInputChildProjection input_child_projection(const TSDataView &parent, std::size_t index);

    /** Project an indexed child endpoint from input-shaped storage (e.g. a
        from-REF or composed bundle/list output), keeping any per-child
        forwarding TargetLink so a consumer's target path observes that
        endpoint rather than hijacking its TargetLink state. */
    [[nodiscard]] TSDataView target_child_from_input_storage(const TSDataView &parent, std::size_t index);

    /** True when ``data`` is INPUT-SHAPED (holds per-child target links) —
        e.g. a from-REF alternative's projected data. Exported: the prepared
        route acquire template (runtime/prepared_input_routes.h) instantiates
        in downstream modules (the python bridge builds its own static
        nodes). */
    [[nodiscard]] HGRAPH_EXPORT bool has_input_children(const TSDataView &data) noexcept;

    struct TSInputViewOps
    {
        void make_active(TSInputView &view) const;
        void make_structural_active(TSInputView &view) const;
        void make_passive(TSInputView &view) const;
        [[nodiscard]] bool active(const TSInputView &view) const;
    };

    [[nodiscard]] const TSInputViewOps &input_view_ops() noexcept;

    struct TSInputEndpointOps
    {
        using child_count_fn = std::size_t (*)(const TSValueTypeMetaData *schema) noexcept;
        using key_at_fn = std::string_view (*)(const TSValueTypeMetaData *schema, std::size_t index) noexcept;
        using find_key_fn = std::size_t (*)(const TSValueTypeMetaData *schema, std::string_view name) noexcept;
        using child_schema_fn = const TSValueTypeMetaData *(*)(const TSValueTypeMetaData *schema,
                                                               std::size_t                index) noexcept;
        using target_child_fn = TSDataView (*)(const TSDataView &parent, std::size_t index);
        using structural_observation_fn = TSDataView (*)(const TSDataView &source);
        using has_published_structural_state_fn = bool (*)(const TSDataView &source,
                                                           DateTime transition_time);
        /** Convert a non-peered input projection of this shape to a reference token. */
        using reference_fn = TimeSeriesReference (*)(const TSInputView &view);
        /** Opaque Python references (RFC 0035); the bridge converts. */
        using to_python_fn = PyNewRef (*)(const void *context, const void *memory);
        using delta_to_python_fn = PyNewRef (*)(const void *context,
                                                const void *memory,
                                                DateTime evaluation_time);

        const char      *name{nullptr};
        bool             supports_input_projection{false};
        bool             named_value_projection{false};
        char             value_open{'['};
        char             value_close{']'};
        child_count_fn   child_count{nullptr};
        key_at_fn        key_at{nullptr};
        find_key_fn      find_key{nullptr};
        child_schema_fn  child_schema{nullptr};
        target_child_fn  target_child{nullptr};
        structural_observation_fn structural_observation{nullptr};
        has_published_structural_state_fn has_published_structural_state{nullptr};
        reference_fn     reference{nullptr};
        to_python_fn       to_python{nullptr};
        delta_to_python_fn delta_to_python{nullptr};
        /** The value with its children in the form a delta has (RFC 0050).
            Null for a shape with no children: its value is that form. */
        to_python_fn       value_as_delta_to_python{nullptr};
    };

    struct TSInputActiveTarget;

    struct TSInputSchedulingNotifier final : Notifiable
    {
        Notifiable *target{nullptr};
        TSInputActiveTarget *owner{nullptr};

        void notify(DateTime modified_time) override;
        /** The observed data is going away and has dropped this observer:
            forget the dead handle so teardown does not unsubscribe from it. */
        void source_invalidated(const TSDataTracking *source) noexcept override;
    };

    struct TSInputActiveTarget
    {
        TSInputActiveTarget() noexcept;
        TSInputActiveTarget(TSInputActiveTarget *parent_, std::size_t slot_) noexcept;
        TSInputActiveTarget(const TSInputActiveTarget &) = delete;
        TSInputActiveTarget &operator=(const TSInputActiveTarget &) = delete;
        ~TSInputActiveTarget() noexcept;

        [[nodiscard]] TSInputActiveTarget *child_at(std::size_t slot) const noexcept;
        [[nodiscard]] bool has_any_active() const noexcept;
        [[nodiscard]] DynamicStorageMetrics dynamic_storage_metrics() const noexcept;
        TSInputActiveTarget &ensure_child(std::size_t slot);
        void subscribe(const TSDataView &observed_, Notifiable *target_notifier, const ValueView *key = nullptr);
        void unsubscribe() noexcept;

        TSInputActiveTarget *parent{nullptr};
        std::size_t          slot{0};
        bool                 active{false};
        TSInputActivityMode mode{TSInputActivityMode::Value};
        TSDataStorageRef<>   observed{};
        Value key{};
        bool keyed_subscribed{false};
        TSInputSchedulingNotifier notifier{};
        SmallDensePtrMap<std::size_t, TSInputActiveTarget> children{};
    };

}  // namespace hgraph::detail

#endif  // HGRAPH_CPP_TS_INPUT_DETAIL_H
