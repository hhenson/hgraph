#include <hgraph/lib/std/standard_types.h>
#include <hgraph/lib/std/operators/io.h>
#include <hgraph/lib/std/operators/json.h>
#include <hgraph/lib/std/operators/table.h>
#include <hgraph/runtime/node_scheduler.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/runtime/distributed_map_wiring.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/wiring_inspection.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/record_replay.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/runtime/graph.h>
#include <hgraph/runtime/node.h>
#include <hgraph/runtime/canonical_error.h>
#include <hgraph/runtime/registry_snapshot.h>
#include <hgraph/types/frame.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/ts_data_plan_factory_detail.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_record.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/prepared_graph.h>
#include <hgraph/types/service_wiring.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/native_bundle.h>
#include <hgraph/types/storage_metrics.h>
#include <hgraph/types/table_type_ops.h>
#include <hgraph/types/time_series/output_mutation.h>
#include <hgraph/types/time_series/ts_data/ops.h>
#include <hgraph/types/time_series/ts_data/checkpoint.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series/visitor.h>
#include <hgraph/types/type_pointer.h>
#include <hgraph/types/type_resolution.h>
#include <hgraph/types/utils/stable_slot_store.h>
#include <hgraph/types/utils/slot_observer.h>
#include <hgraph/types/value/any_ops.h>
#include <hgraph/types/value/polymorphic_value_type.h>
#include <hgraph/types/value/shared_value_pool.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/types/value/visitor.h>

#include <arrow/api.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <unordered_set>
#include <vector>

struct InstalledQuote { hgraph::Int bid; hgraph::Int ask; };

template <> struct hgraph::native_bundle<InstalledQuote> {
    using schema = NominalBundle<"consumer", "Quote", false, BundleParents<>, BundleArguments<>,
                                 Field<"bid", Int>, Field<"ask", Int>>;
    static constexpr auto members = std::tuple{&InstalledQuote::bid, &InstalledQuote::ask};
};

namespace
{
    static_assert(requires(const hgraph::Out<hgraph::TSS<hgraph::Int>> &out) {
        hgraph::upsert(out, hgraph::Int{1});
    });
    static_assert(requires(const hgraph::Out<hgraph::TSD<hgraph::Str, hgraph::TS<hgraph::Int>>> &out) {
        hgraph::update(out, hgraph::Str{"key"}, hgraph::Int{1});
    });
    static_assert(requires(const hgraph::Out<hgraph::TSL<hgraph::TS<hgraph::Int>>> &out) {
        hgraph::push(out, hgraph::Int{1});
        out.removed_positions();
        out.size_modified();
    });

    struct ConsumerExtensionScalar
    {
        std::int32_t value{0};
    };

    struct ConsumerReplylessService
    {
        static constexpr std::string_view name{"consumer_replyless"};
        using request_schema = hgraph::TS<hgraph::Int>;
    };

    struct ConsumerReplylessSink
    {
        static constexpr auto name = "consumer_replyless_sink";

        static void eval(hgraph::In<"requests", hgraph::TSD<hgraph::Int, hgraph::TS<hgraph::Int>>,
                                    hgraph::InputValidity::Unchecked>)
        {
        }
    };

    struct ConsumerReplylessGraph
    {
        static hgraph::Port<hgraph::TS<hgraph::Int>> compose(
            hgraph::Wiring &w, hgraph::Port<hgraph::TS<hgraph::Int>> request)
        {
            hgraph::service::register_request_reply_service<ConsumerReplylessService,
                                                            ConsumerReplylessSink>(w);
            static_assert(
                std::same_as<decltype(hgraph::wire<ConsumerReplylessService>(w, request)), void>);
            hgraph::wire<ConsumerReplylessService>(w, request);
            return request;
        }
    };

    void describe_consumer_table(hgraph::TableLayout &, const hgraph::TSValueTypeMetaData *,
                                 std::string, std::vector<std::size_t>, std::size_t)
    {
    }

    void emit_consumer_table(const hgraph::TableLayout &, const hgraph::TSInputView &, hgraph::Int,
                             hgraph::DateTime, hgraph::DateTime, bool,
                             const hgraph::TableRowSink &, bool)
    {
    }

    void apply_consumer_table(const hgraph::TableLayout &, const hgraph::TableRowSource &,
                              const hgraph::TSOutputView &)
    {
    }

    const hgraph::TableTypeOps consumer_table_ops{
        &describe_consumer_table,
        &emit_consumer_table,
        &apply_consumer_table,
    };

    void check_push_source_queue_contract()
    {
        using namespace hgraph;

        auto &registry = TypeRegistry::instance();
        const auto *integer = scalar_descriptor<Int>::value_meta();
        const auto *ts_int = registry.ts(integer);
        const auto *ts_tuple = registry.ts(registry.list(integer, 0, true));

        const auto check_capacity = [](const TSValueTypeMetaData &output_schema,
                                       PushSourcePolicy policy) {
            PushSourceSender sender;
            GraphBuilder graph_builder;
            graph_builder.add_node(make_push_source_node(
                output_schema, std::move(policy),
                [&sender](PushSourceSender started) {
                    sender = std::move(started);
                }));

            GraphExecutorBuilder executor_builder;
            executor_builder.graph_builder(std::move(graph_builder))
                .mode(GraphExecutorMode::RealTime)
                .start_time(MIN_ST)
                .end_time(MIN_ST + TimeDelta{1});
            auto executor = executor_builder.make_executor();
            auto graph = executor.view().graph();
            graph.start(MIN_ST);
            if (!sender.try_send(Int{1}) || sender.try_send(Int{2}))
            {
                throw std::runtime_error(
                    "installed bounded push-source sender does not report capacity");
            }
            graph.stop(MIN_ST);
            if (sender.valid() || sender.try_send(Int{3}))
            {
                throw std::runtime_error(
                    "installed push-source sender remains valid after stop");
            }
        };

        check_capacity(*ts_int, make_push_source_queue_policy(*ts_int, 1));
        check_capacity(*ts_tuple, make_push_source_burst_policy(*ts_tuple, 1));
    }

    void check_observer_lookup_contract()
    {
        using namespace hgraph;
        struct Observer final : Notifiable, SlotObserver
        {
            std::size_t calls{0};
            void notify(DateTime) override { ++calls; }
            void on_insert(std::size_t) override { ++calls; }
            void on_capacity(std::size_t, std::size_t) override {}
            void on_remove(std::size_t) override {}
            void on_erase(std::size_t) override {}
            void on_clear() override {}
        };
        std::vector<Observer> observers(65);
        TSDataObserverSet data;
        SlotObserverList slots;
        for (std::size_t i = 0; i < 64; ++i)
        {
            data.subscribe(&observers[i]);
            slots.add(&observers[i]);
        }
        data.replace(&observers[31], &observers[64]);
        data.notify(MIN_ST);
        slots.notify_insert(0);
        for (std::size_t i = 64; i > 0; --i)
        {
            const auto position = i - 1;
            if (observers[position].calls != (position == 31 ? 1u : 2u))
            {
                throw std::runtime_error("installed observer lookup lost a registration");
            }
            data.unsubscribe(&observers[position == 31 ? 64 : position]);
            slots.remove(&observers[position]);
        }
        if (!data.empty() || !slots.empty() || observers[64].calls != 1 ||
            data.dynamic_storage_metrics().reserved_bytes != 0 ||
            slots.dynamic_storage_metrics().reserved_bytes != 0)
        {
            throw std::runtime_error("installed observer teardown retained registrations or storage");
        }
    }

    void check_value_hash_contract()
    {
        using namespace hgraph;

        Value stored{Int{42}};
        Value lookup{Int{42}};
        auto lookup_view = lookup.view();
        std::unordered_set<Value, ValueHash, ValueEqual> values;
        values.insert(stored);
        if (!values.contains(lookup_view))
        {
            throw std::runtime_error(
                "installed ValueHash/ValueEqual cannot perform borrowed lookup");
        }
    }

    // ------------------------------------------------------------------
    // A trivial EXTERNAL record/replay backend (RFC 0025 checkpoint 3):
    // registers overloads of the core operator markers through public
    // installed headers only, guarded on its own backend id. Recordings
    // are plain GlobalState scalars (":probe:<key>.<i>" + a count) —
    // deliberately naive; the point is the seam, not the storage.
    // ------------------------------------------------------------------

    constexpr std::string_view kProbeBackend{"probe.mem"};

    [[nodiscard]] std::string probe_key(std::string_view key, std::string_view suffix)
    {
        return ":probe:" + std::string{key} + "." + std::string{suffix};
    }

    [[nodiscard]] hgraph::Int probe_count(hgraph::GlobalStateView gs, std::string_view key)
    {
        const auto value = gs.get(probe_key(key, "n"));
        return value.valid() ? value.checked_as<hgraph::Int>() : hgraph::Int{0};
    }

    struct probe_record_impl
    {
        static constexpr auto name = "probe_record";

        static bool requires_(const hgraph::ResolutionMap &, hgraph::OperatorCallContext context)
        {
            return hgraph::record_replay::effective_backend_is(context, kProbeBackend);
        }

        static auto defaults()
        {
            return std::tuple{hgraph::arg<"key">(hgraph::Str{"out"}),
                              hgraph::arg<"recordable_id">(hgraph::Str{""}),
                              hgraph::arg<"model">(hgraph::Str{})};
        }

        static void eval(hgraph::In<"ts", hgraph::TsVar<"S">, hgraph::InputValidity::Unchecked> ts,
                         hgraph::Scalar<"key", hgraph::Str> key,
                         hgraph::Scalar<"recordable_id", hgraph::Str>,
                         hgraph::Scalar<"model", hgraph::Str>, hgraph::GlobalStateView gs)
        {
            if (!ts.modified()) { return; }
            const hgraph::Int n = probe_count(gs, key.value());
            gs.set(probe_key(key.value(), std::to_string(n)), hgraph::Value{ts.value()});
            gs.set(probe_key(key.value(), "n"), hgraph::Value{hgraph::Int{n + 1}});
        }
    };

    struct probe_replay_impl
    {
        static constexpr auto name              = "probe_replay";
        static constexpr bool schedule_on_start = true;

        static bool requires_(const hgraph::ResolutionMap &, hgraph::OperatorCallContext context)
        {
            return hgraph::record_replay::effective_backend_is(context, kProbeBackend);
        }

        static auto defaults()
        {
            return std::tuple{hgraph::arg<"recordable_id">(hgraph::Str{""}),
                              hgraph::arg<"model">(hgraph::Str{})};
        }

        static void eval(hgraph::Scalar<"key", hgraph::Str> key,
                         hgraph::Scalar<"recordable_id", hgraph::Str>,
                         hgraph::Scalar<"model", hgraph::Str>, hgraph::GlobalStateView gs,
                         hgraph::NodeScheduler sched, hgraph::Out<hgraph::TsVar<"O">> out)
        {
            const hgraph::Int n = probe_count(gs, key.value());
            const auto cursor_key = probe_key(key.value(), "i");
            const auto cursor = gs.get(cursor_key);
            const hgraph::Int i = cursor.valid() ? cursor.checked_as<hgraph::Int>() : hgraph::Int{0};
            if (i >= n) { return; }
            hgraph::apply_delta(out, gs.get(probe_key(key.value(), std::to_string(i))));
            gs.set(cursor_key, hgraph::Value{hgraph::Int{i + 1}});
            if (i + 1 < n) { sched.schedule(hgraph::MIN_TD); }
        }
    };

    void install_probe_backend()
    {
        hgraph::register_overload<hgraph::stdlib::record, probe_record_impl>();
        hgraph::register_overload<hgraph::stdlib::replay, probe_replay_impl>();
    }

    void check_probe_backend_round_trip()
    {
        using namespace hgraph;

        // Registration intent recorded once; the rebuild call replays it —
        // including after a full registry reset (the extension contract).
        auto &operator_registry = OperatorRegistry::instance();
        OperatorProviderHandle provider = operator_registry.register_installer(
            "hgraph.test.probe", &install_probe_backend);
        operator_registry.activate_provider(provider);

        const auto run_round_trip = [] {
            Wiring wiring;
            record_replay::set_config(
                wiring.global_state(),
                record_replay::RecordReplayConfig{.backend = std::string{kProbeBackend}});
            auto source = wire<stdlib::replay, TS<Int>>(wiring, Str{"in"});
            wire<stdlib::record>(wiring, source, Str{"out"});

            GraphBuilder graph_builder = std::move(wiring).finish();
            const auto   seed          = graph_builder.global_state();
            seed.set(probe_key("in", "0"), Value{Int{11}});
            seed.set(probe_key("in", "1"), Value{Int{22}});
            seed.set(probe_key("in", "n"), Value{Int{2}});

            GraphExecutorBuilder executor_builder;
            executor_builder.graph_builder(std::move(graph_builder))
                .start_time(MIN_ST)
                .end_time(MIN_ST + MIN_TD * 6);
            GraphExecutorValue executor = executor_builder.make_executor();
            auto               view     = executor.view();
            view.run();

            const auto state = view.graph().global_state();
            if (probe_count(state, "out") != 2 ||
                state.get(probe_key("out", "0")).checked_as<Int>() != 11 ||
                state.get(probe_key("out", "1")).checked_as<Int>() != 22)
            {
                throw std::runtime_error(
                    "probe record/replay backend did not round trip through the installed SDK");
            }
        };

        run_round_trip();

        if (provider.live_leases() != 0 || !operator_registry.remove_provider(provider) || provider.active())
        {
            throw std::runtime_error(
                "installed operator provider did not release after its graph lifetime");
        }

        // The reset-and-rebuild replay of this installer is covered by the
        // in-tree installer tests and the Python extension consumer:
        // ``reset_all_registries()`` invalidates the interned metadata every
        // live value in this main() still points at, so a full reset cannot
        // run mid-consumer (the documented test-only reset hazard).
    }
}  // namespace

namespace {
using namespace hgraph;
using ConsumerDictionary = TSD<Int, TS<Int>>;
struct ConsumerKeyedValue {
    static void eval(In<"ts", TS<Int>> ts, Out<ConsumerDictionary> out) { out[Int{1}].set(ts.value()); }
};
struct ConsumerEcho {
    static void eval(In<"ts", TS<Int>> ts, Out<TS<Int>> out) { out.set(ts.value()); }
};
struct ConsumerReadKey {
    static void eval(In<"ts", ConsumerDictionary> ts, Out<TS<Int>> out) {
        for (const auto &[key, value] : ts.valid_items()) {
            static_cast<void>(key);
            out.set(value.value());
        }
    }
};
struct ConsumerDistributedGraph {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> input) {
        auto keyed = wire<ConsumerKeyedValue>(w, input);
        auto plan = distributed::prepare_distributed_map(fn<ConsumerEcho>(), keyed.erased().schema);
        plan.config.hosting = distributed::WorkerHosting::InProcess;
        auto result = distributed::wire_distributed_map(w, keyed.erased(),
            std::make_shared<const distributed::DistributedMapPlan>(std::move(plan)));
        return wire<ConsumerReadKey>(w, result);
    }
};
using ConsumerDuration = TSWDuration<Int, 2, 0>;
using ConsumerWindows = TSB<"ConsumerWindows", Field<"prices", ConsumerDuration>>;

struct ConsumerWindowOwner {
    static void eval(In<"sample", TS<Int>> input, Out<ConsumerWindows> out) {
        out.field<"prices">().begin_mutation(out.evaluation_time()).push(input.base().value());
    }
};
struct ConsumerWindowSize {
    static void eval(In<"windows", ConsumerWindows> input, Out<TS<Int>> out) {
        out.set(static_cast<Int>(input.field<"prices">().size()));
    }
};
struct ConsumerWindowGraph {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> input) {
        return wire<ConsumerWindowSize>(w, wire<ConsumerWindowOwner>(w, input));
    }
};
struct ConsumerRecordedDepartures {
    static void eval(In<"windows", ConsumerWindows> input, Out<TS<DateTime>> out) {
        auto prices = input.field<"prices">();
        if (prices.removed_value_times().limit) {
            out.set(*prices.removed_value_times().begin());
        }
    }
};
struct ConsumerWindowRecordingGraph {
    static Port<TS<DateTime>> compose(Wiring &w, Port<TS<Int>> input) {
        auto window = wire<ConsumerWindowOwner>(w, input);
        auto event = wire<stdlib::to_json>(w, window, true).as<TS<Str>>();
        auto replayed = wire<stdlib::from_json, ConsumerWindows>(w, event).as<ConsumerWindows>();
        return wire<ConsumerRecordedDepartures>(w, replayed);
    }
};
using ConsumerWindowBook = TSL<TSD<Str, ConsumerDuration>>;

struct ConsumerDynamicWindowOwner {
    static void eval(In<"value", TS<Int>> value, Out<ConsumerWindowBook> out) {
        out[2]["live"].begin_mutation(out.evaluation_time()).push(value.base().value());
    }
};
struct ConsumerDynamicWindowSize {
    static void eval(In<"book", ConsumerWindowBook> book, Out<TS<Int>> out) {
        out.set(static_cast<Int>(book[2]["live"].size()));
    }
};
struct ConsumerDynamicWindowGraph {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> value) {
        return wire<ConsumerDynamicWindowSize>(w, wire<ConsumerDynamicWindowOwner>(w, value));
    }
};
struct ConsumerCompletedWindow {
    static void eval(Out<ConsumerDuration>) {}
    static void start(Out<ConsumerDuration> out) {
        out.begin_mutation(out.evaluation_time()).push(Value{Int{41}}.view());
    }
};

void check_completed_window_release() {
    NodeBuilder node;
    node.implementation<ConsumerCompletedWindow>();
    GraphBuilder graph;
    graph.add_node(node);
    GraphExecutorBuilder builder;
    builder.graph_builder(graph).mode(GraphExecutorMode::ExternallyDriven);
    auto executor = builder.make_executor();
    auto engine = executor.view();
    engine.start_external(MIN_ST);
    const auto due = MIN_ST + 3 * MIN_TD;
    if (!engine.step(due)) { throw std::runtime_error("installed SDK did not complete the departure"); }
    auto endpoint = engine.graph().node_at(0).output(due);
    auto window = endpoint.as_window();
    auto saved = window.window_delta();
    engine.stop_external();
    if (window.removed_values().limit != 1) { throw std::runtime_error("stopping discarded the completed step"); }
    engine.release_completed_step();
    if (window.removed_values().limit != 0 || !saved.equals(window_delta<Int>(std::nullopt, {{41, MIN_ST}}))) {
        throw std::runtime_error("installed SDK completed-step release lost the owned departure or retained a borrowed one");
    }
}

void check_scheduled_window() {
    const auto result = testing::eval_node<ConsumerWindowGraph>(std::vector<std::optional<Int>>{41});
    if (result != std::vector<std::optional<Int>>{1, std::nullopt, std::nullopt, 0})
        throw std::runtime_error("installed SDK window field missed its quiet departure");
    const auto times = testing::eval_node<ConsumerWindowRecordingGraph>(std::vector<std::optional<Int>>{41});
    if (times != std::vector<std::optional<DateTime>>{std::nullopt, std::nullopt, std::nullopt, MIN_ST})
        throw std::runtime_error("installed SDK replay lost the original time of a nested window sample");
    const auto dynamic = testing::eval_node<ConsumerDynamicWindowGraph>(std::vector<std::optional<Int>>{41});
    if (dynamic != std::vector<std::optional<Int>>{1, std::nullopt, std::nullopt, 0})
        throw std::runtime_error("installed SDK missed a departure in a dictionary inside a growing list");
}

struct ConsumerMixedState {
    static void start(State<Int> cache, RecordableState<TS<Int>> state) {
        if (!state.valid()) { state.set(Int{0}); }
        cache.set(state.value().checked_as<Int>());
    }
    static void eval(In<"ts", TS<Int>> input, State<Int> cache,
                     RecordableState<TS<Int>> state, Out<TS<Int>> out) {
        if (cache.get() != state.value().checked_as<Int>())
            throw std::runtime_error("installed mixed-state lifecycle is inconsistent");
        const auto total = cache.get() + input.value();
        cache.set(total);
        state.set(total);
        out.set(total);
    }
};
struct ConsumerTypedOutcome {
    static NodeResult<void> eval(In<"value", TS<Int>> value, Out<TS<Int>> output) {
        if (value.value() < 0) { return std::unexpected{CanonicalError{"value.missing_key", "missing price", {}}}; }
        output.set(value.value());
        return {};
    }
};
void check_typed_outcome() {
    const auto result = testing::eval_node<ConsumerTypedOutcome>(std::vector<std::optional<Int>>{1, 2});
    if (result != std::vector<std::optional<Int>>{1, 2}) { throw std::runtime_error("installed typed node outcome is unusable"); }
    auto callbacks = static_node_detail::static_node_callbacks<ConsumerTypedOutcome>();
    if (!callbacks.evaluate_result || callbacks.evaluate) { throw std::runtime_error("typed failure channel was erased"); }
    static_cast<void>(scalar_descriptor<CanonicalError>::value_meta());
    Value value{CanonicalError{"value.missing_key", "missing price", ErrorContext{"owned", "evaluate", MIN_ST}}};
    Value retained{value.view()};
    value = Value{};
    const auto observation = retained.view();
    const auto &error = observation.checked_as<CanonicalError>();
    if (!error.context || error.context->node != "owned") { throw std::runtime_error("installed error provenance lifetime was lost"); }
}
// RFC 0050: a node of the installed SDK publishes a tick whose value is
// nothing, and one that holds a payload, through ``Optional<T>``.
struct ConsumerOptional {
    static void eval(In<"ts", TS<Int>> ts, Out<TS<Optional<Int>>> out) {
        if (ts.value() == 0) { out.set(Null); }
        else { out.set(ts.value()); }
    }
};
struct ConsumerOptionalRead {
    static void eval(In<"ts", TS<Optional<Int>>> ts, Out<TS<Int>> out) {
        const auto held = ts.value();
        const auto *payload = held.try_value<Int>();
        out.set(payload ? *payload : Int{-1});
    }
};
struct ConsumerOptionalGraph {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> input) {
        return wire<ConsumerOptionalRead>(w, wire<ConsumerOptional>(w, input));
    }
};
struct ConsumerBorrowedOptionalGraph {
    static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> input) {
        return wire<ConsumerOptionalRead>(w, input);
    }
};
void check_optional() {
    const auto result = testing::eval_node<ConsumerOptionalGraph>(std::vector<std::optional<Int>>{5, 0, std::nullopt, 7});
    if (result != std::vector<std::optional<Int>>{5, -1, std::nullopt, 7})
        throw std::runtime_error("installed Optional<T> node API is unusable");
    const auto widened = testing::eval_node<ConsumerBorrowedOptionalGraph>(
        std::vector<std::optional<Int>>{5, 0, std::nullopt, 7});
    if (widened != std::vector<std::optional<Int>>{5, 0, std::nullopt, 7})
        throw std::runtime_error("installed borrowed nullable binding is unusable");
}
void check_mixed_state() {
    const auto result = testing::eval_node<ConsumerMixedState>(std::vector<std::optional<Int>>{1, 2});
    if (result != std::vector<std::optional<Int>>{1, 3})
        throw std::runtime_error("installed mixed-state node API is unusable");
}
void check_distributed_client() {
    stdlib::register_standard_operators();
    const auto result = testing::eval_node<ConsumerDistributedGraph>(std::vector<std::optional<Int>>{5, 7});
    if (result != std::vector<std::optional<Int>>{5, 7})
        throw std::runtime_error("installed distributed worker-plan API is unusable");
}
}

void check_spawn_consumer();
void register_spawn_consumer_recipes();

int main(int argc, char **argv)
{
    {
        const hgraph::Value value{InstalledQuote{3, 8}};
        if (value.view().checked_as<InstalledQuote>().ask != 8 ||
            value.schema() != hgraph::schema_descriptor<hgraph::NativeTSB<InstalledQuote>>::ts_meta()->value_schema) {
            throw std::runtime_error("installed native bundle round trip failed");
        }
    }
    {
        hgraph::NodeTypeMetaData meta;
        meta.display_name = "installed_sink";
        meta.node_kind = hgraph::NodeKind::Sink;
        hgraph::PreparedGraph graph{.nodes = {{31, hgraph::NodeBuilder::native(std::move(meta), {})}}};
        auto result = graph.finish();
        if (result.index_of.at(31) != 0 || result.graph_builder.node_count() != 1) {
            throw std::runtime_error("installed prepared graph ranking failed");
        }
    }

    register_spawn_consumer_recipes();
    if (hgraph::distributed::run_worker_if_requested(argc, argv)) return 0;
    check_spawn_consumer();
    {
        const auto tenor = hgraph::Tenor::business_days(-12);
        const hgraph::Value stored{tenor};
        if (stored.view().checked_as<hgraph::Tenor>() != tenor ||
            hgraph::scalar_descriptor<hgraph::Tenor>::value_meta() != hgraph::TypeRegistry::instance().value_type("tenor")) {
            throw std::runtime_error("installed Tenor scalar lost identity");
        }
        const hgraph::ZonedTime time{hgraph::time_of_day(9, 30, 0, 123456), hgraph::ZoneId{"US/Eastern"}};
        const hgraph::Value value{time};
        if (value.view().checked_as<hgraph::ZonedTime>() != time ||
            hgraph::format_zoned_time(time) != "09:30:00.123456[US/Eastern]") {
            throw std::runtime_error("installed ZonedTime scalar lost identity");
        }
    }
    using namespace hgraph;
    {
        GlobalState store;
        const Value payload{Int{42}};
        const auto entry = store.view().prepare("consumer", payload.binding());
        if (!store.view().is_prepared("consumer") || store.view().contains("consumer")) {
            throw std::runtime_error("installed prepared entry changed value presence");
        }
        entry.set(payload.view());
        if (entry.get().checked_as<Int>() != 42 || store.view().size() != 1) {
            throw std::runtime_error("installed prepared entry is unusable");
        }
        GlobalState seed;
        Wiring wiring{seed};
        wiring.prepare_global_entry("consumer", payload.binding());
        auto builder = std::move(wiring).finish();
        if (seed.view().is_prepared("consumer") || !builder.global_state().is_prepared("consumer")) {
            throw std::runtime_error("installed wiring declarations did not isolate runtime storage");
        }
        ResolutionMap bindings;
        const auto *integer = scalar_descriptor<Int>::value_meta();
        const auto pattern = ScalarPattern::list(ScalarPattern::concrete(integer));
        if (!scalar_pattern_match(pattern, TypeRegistry::instance().list(integer), bindings)) {
            throw std::runtime_error("installed ordinary list pattern is unusable");
        }
        ScalarPattern projection;
        projection.kind = ScalarPattern::Kind::SchemaProjection;
        projection.projected = std::make_shared<const TypePattern>(TypePattern::var("Origin"));
        projection.project_source = [](const ValueTypeMetaData *schema) {
            return TypeRegistry::instance().ts(schema);
        };
        projection.project_value = [](const TSValueTypeMetaData *schema) -> const ValueTypeMetaData * {
            return schema->kind == TSTypeKind::TS ? schema->value_schema : nullptr;
        };
        if (!scalar_pattern_match(projection, integer, bindings) ||
            bindings.find_ts("Origin") != TypeRegistry::instance().ts(integer)) {
            throw std::runtime_error("installed schema projection did not bind its temporal variable");
        }
    }


    static_assert(std::is_standard_layout_v<SchemaHeader>);
    static_assert(std::is_trivially_copyable_v<SchemaHeader>);
    static_assert(std::is_standard_layout_v<TypeRecord>);
    static_assert(std::is_trivially_copyable_v<TypeRecord>);
    static_assert(std::is_standard_layout_v<AnyPtr>);
    static_assert(std::is_trivially_copyable_v<AnyPtr>);
    // ABI 10 adds declarative wiring input activity inspection.
    static_assert(NODE_OPS_ABI_VERSION == 10);
    const auto null_source = WiringPortRef::null_source(schema_descriptor<TS<Int>>::ts_meta());
    if (!inspect_wiring_dependencies(null_source, {}).empty()) {
        throw std::logic_error("wiring inspection found dependencies for a null source");
    }
    static_assert(std::is_standard_layout_v<ChildGraphInspectionOps>);
    static_assert(std::is_trivially_copyable_v<ChildGraphInspectionOps>);
    static_assert(GRAPH_OPS_ABI_VERSION == 11);
    // ABI 6 adds external_start/step/stop for the ExternallyDriven mode.
    static_assert(EXECUTOR_OPS_ABI_VERSION == 7);
    // ABI 30 adds window change-set observations and replay.
    // ABI 31 adds the producer current-state delta view.
    // ABI 32 adds TSDataOps::sample_has_delta.
    // ABI 35 adds the regrowth policy to IndexedTSDataOps::resize_impl.
    // ABI 36 makes the target link own the route that a list cut stopped.
    static_assert(TS_DATA_OPS_ABI_VERSION == 36);
    // ABI 13 adds MapValueOps::value_view_at_index after ABI 12's value_view_at.
    static_assert(VALUE_OPS_ABI_VERSION == 13);
    static_assert(sizeof(MapValueOps) == 328);
    static_assert(sizeof(PolymorphicValueType) == 2 * sizeof(void *));
    static_assert(std::is_standard_layout_v<PolymorphicValueType>);
    static_assert(!std::is_polymorphic_v<TableTypeOps>);
    static_assert(std::is_standard_layout_v<TableTypeOps>);

    // Exercise the exported expiry and ordered removal views through an installed SDK.
    {
        const auto *schema = schema_descriptor<TSWDuration<Int, 2, 0>>::ts_meta();
        TSOutput owner{schema};
        auto endpoint = owner.view(MIN_ST);
        const auto outgoing = endpoint.as_window();
        outgoing.begin_mutation(MIN_ST).push(Value{Int{41}}.view());
        const auto due = MIN_ST + 3 * MIN_TD;
        auto later = owner.view(due);
        const auto window = later.as_window();
        if (!window.begin_mutation(due).expire() || window.removed_values().limit != 1 ||
            (*window.removed_values().begin()).checked_as<Int>() != 41 ||
            *window.removed_value_times().begin() != MIN_ST)
            throw std::logic_error("installed duration window did not expose the expired sample");
    }

    const TableTypeOps &empty_table_ops = empty_table_type_ops();
    if (empty_table_ops.describe == nullptr || empty_table_ops.emit == nullptr ||
        empty_table_ops.apply == nullptr)
    {
        throw std::runtime_error("installed table type-ops no-op contract is incomplete");
    }

    // The erased frame-store contract moved to hgraph-persistence
    // (RFC 0025 checkpoint 4); its installed consumer covers it.

    PolymorphicValueType empty_polymorphic_type;
    if (empty_polymorphic_type.binding())
    {
        throw std::runtime_error("installed polymorphic value type no-op contract is unusable");
    }

    GraphBuilder inline_graph;
    if (inline_graph.root_type().checked_plan().find_component("compound_scalar_storage") !=
        nullptr)
    {
        throw std::runtime_error("default installed graph unexpectedly planned pooled storage");
    }
    GraphBuilder pooled_graph;
    set_pooled_compound_scalar_storage(pooled_graph.global_state());
    if (!pooled_graph.type_realization()->pooled_compound_storage_enabled() ||
        pooled_graph.root_type().checked_plan().find_component("compound_scalar_storage") !=
            nullptr)
    {
        throw std::runtime_error(
            "installed pooled graph configuration retained root-owned storage");
    }

    StableSlotStore<StableSlotStateModel::ConstructedAndLive> stable_slots{
        MemoryUtils::StorageLayout{sizeof(std::uintptr_t), alignof(std::uintptr_t)}};
    stable_slots.reserve_to(4);
    auto *stable_value = std::construct_at(
        MemoryUtils::cast<std::uintptr_t>(stable_slots.slot_memory(0)), std::uintptr_t{41});
    stable_slots.mark_staged(0);
    if (!stable_slots.mark_live(0) ||
        stable_slots.representation() != StableSlotRepresentation::TaggedPointer ||
        stable_slots.live_slot_memory(0) != stable_value)
    {
        throw std::runtime_error("installed stable-slot tagged strategy is unusable");
    }
    std::destroy_at(stable_value);
    stable_slots.mark_free(0);

    StableSlotStore<StableSlotStateModel::ConstructedOnly> weak_stable_slots{
        MemoryUtils::StorageLayout{3, 1}};
    weak_stable_slots.reserve_to(4);
    if (weak_stable_slots.representation() != StableSlotRepresentation::Bitmap)
    {
        throw std::runtime_error("installed stable-slot bitmap strategy is unusable");
    }

    using ConsumerScalar = Bundle<"consumer::Scalar", Field<"number", Int>, Field<"label", Str>>;
    using SharedConsumerScalar = Shared<ConsumerScalar>;
    using ConsumerBundle = TSBFromScalar<ConsumerScalar>;
    static_assert(
        std::is_same_v<ConsumerBundle,
                       TSB<"consumer::Scalar", Field<"number", TS<Int>>, Field<"label", TS<Str>>>>);

    auto &registry = TypeRegistry::instance();
    registry.register_scalar<std::int32_t>("int32");

    {
        const auto *schema = registry.ts(scalar_descriptor<Int>::value_meta());
        TSOutput source{schema};
        TSOutput restored{schema};
        const Value payload{Int{42}};
        {
            auto mutation = source.data_view().begin_mutation(MIN_ST);
            (void)mutation.copy_value_from(payload.view());
        }
        const auto image = capture_ts_checkpoint(source.data_view());
        restore_ts_checkpoint(restored.data_view(), image);
        if (restored.data_view().value().checked_as<Int>() != Int{42} ||
            restored.data_view().last_modified_time() != MIN_ST ||
            restored.data_view().modified(MIN_ST + MIN_TD))
        {
            throw std::runtime_error("installed quiet endpoint checkpoint contract is unusable");
        }
    }

    const auto *consumer_scalar_schema = scalar_descriptor<ConsumerScalar>::value_meta();
    const auto *shared_consumer_schema = scalar_descriptor<SharedConsumerScalar>::value_meta();
    if (!shared_consumer_schema->is_shared() ||
        shared_consumer_schema->element_type != consumer_scalar_schema)
    {
        throw std::runtime_error("installed Shared<T> descriptor is unusable");
    }
    const auto live_shared_values = shared_value_pool_metrics().live_values;
    {
        const auto consumer_scalar_type =
            ValuePlanFactory::instance().type_for(consumer_scalar_schema);
        const auto shared_consumer_type =
            ValuePlanFactory::instance().type_for(shared_consumer_schema);
        Value source{consumer_scalar_type};
        auto fields = source.as_bundle().begin_mutation();
        fields["number"].set(Int{17});
        fields["label"].set(Str{"shared"});

        Value shared{shared_consumer_type, source.view()};
        Value retained = shared;
        if (shared_consumer_type.checked_plan().layout.size != sizeof(void *) ||
            shared.view().can_begin_mutation() ||
            retained.view().concrete().data() != shared.view().concrete().data() ||
            retained.as_bundle()["number"].checked_as<Int>() != 17 ||
            shared_value_pool_metrics().live_values != live_shared_values + 1)
        {
            throw std::runtime_error("installed Shared<T> value contract is unusable");
        }
    }
    if (shared_value_pool_metrics().live_values != live_shared_values)
    {
        throw std::runtime_error("installed Shared<T> final release did not recycle its slot");
    }

    const RuntimeRegistrySnapshot runtime_registries = runtime_registry_snapshot();
    if (runtime_registries.type_records == 0)
    {
        throw std::runtime_error(
            "installed runtime registry snapshot did not observe seeded types");
    }

    static const std::byte consumer_node_type_id{};
    NodeTypeDescriptor     first_node_descriptor;
    first_node_descriptor.schema.display_name = "consumer_canonical_node";
    const NodeBuilder first_node = NodeBuilder::from_canonical_descriptor(
        std::move(first_node_descriptor), &consumer_node_type_id);
    NodeTypeDescriptor repeated_node_descriptor;
    repeated_node_descriptor.schema.display_name = "consumer_canonical_node";
    const NodeBuilder repeated_node = NodeBuilder::from_canonical_descriptor(
        std::move(repeated_node_descriptor), &consumer_node_type_id);
    if (repeated_node.type() != first_node.type())
    {
        throw std::runtime_error(
            "installed canonical node descriptor did not reuse its runtime type");
    }

    Value        value{std::int32_t{41}};
    auto         view = value.view();
    const AnyPtr pointer = AnyPtr::read_only(*view.record(), view.data());
    if (!pointer.valid() || pointer.family() != TypeFamily::Value || !pointer.read_only_access())
    {
        throw std::runtime_error("installed target produced an invalid erased pointer");
    }

    value.begin_mutation().as<std::int32_t>() = 73;
    if (value.view().checked_as<std::int32_t>() != 73)
    {
        throw std::runtime_error("installed target mutation round-trip failed");
    }

    const auto *consumer_scalar =
        registry.register_scalar<ConsumerExtensionScalar>("consumer::ExtensionScalar");
    const auto *consumer_ts = registry.ts(consumer_scalar);
    register_table_type_ops(consumer_ts, consumer_table_ops);
    if (&table_type_ops(consumer_ts) != &consumer_table_ops)
    {
        throw std::runtime_error("installed table type-ops registration is unusable");
    }

    const auto *consumer_bundle =
        registry.tsb("consumer::OpaqueBundle", {{"value", consumer_ts}});
    const auto built_in_bundle_type =
        TSDataPlanFactory::instance().data_type_for(consumer_bundle).as_role();
    struct ConsumerIndexedOps : IndexedTSDataOps
    {
        std::uintptr_t extension_marker{0x48524752u};
    };
    ConsumerIndexedOps consumer_ops;
    static_cast<IndexedTSDataOps &>(consumer_ops) =
        static_cast<const IndexedTSDataOps &>(built_in_bundle_type.ops_ref());
    if (consumer_ops.inspection_ops == nullptr ||
        consumer_ops.inspection_ops->field_count_impl(consumer_ops.context) != 1)
    {
        throw std::runtime_error(
            "installed TSData inspection operations are unusable");
    }
    const auto consumer_field =
        consumer_ops.inspection_ops->field_at_impl(consumer_ops.context, 0);
    if (std::string_view{consumer_field.name} != "value" ||
        consumer_field.type.schema() != consumer_ts)
    {
        throw std::runtime_error(
            "installed TSData inspection field metadata is incorrect");
    }
    const auto consumer_type = intern_ts_type(
        *consumer_bundle, TypeRole::Data, built_in_bundle_type.checked_plan(),
        consumer_ops, "consumer.opaque.bundle.data");
    const auto projected_consumer_type =
        ts_data_plan_factory_detail::tsd_value_projection_type(
            consumer_type, TypeRole::Output);
    if (consumer_type.ops() != &consumer_ops ||
        projected_consumer_type.ops() != &consumer_ops ||
        projected_consumer_type.record() == consumer_type.record() ||
        projected_consumer_type.record()->implementation_name() !=
            "ts.tsd.value.output")
    {
        throw std::runtime_error(
            "installed opaque TS operations were not projected by identity");
    }

    Value extension{ConsumerExtensionScalar{17}};
    Value boxed{any_type()};
    boxed.as_any().begin_mutation().set(extension.view());
    const bool visited_extension = visit(
        boxed.view(),
        [](AtomicView selected) {
            return selected.holds_alternative<ConsumerExtensionScalar>() &&
                   selected.checked_as<ConsumerExtensionScalar>().value == 17;
        },
        [](ValueView) { return false; });
    if (!visited_extension)
    {
        throw std::runtime_error("installed value visitor did not unwrap and "
                                 "dispatch the extension scalar");
    }

    static_cast<void>(stdlib::register_standard_types(registry));

    static_cast<void>(scalar_descriptor<stdlib::ToTableMode>::value_meta());
    Value table_mode{stdlib::ToTableMode::Sample};
    if (table_mode.view().checked_as<stdlib::ToTableMode>() != stdlib::ToTableMode::Sample)
    {
        throw std::runtime_error("installed ToTableMode scalar contract is unusable");
    }

    Value                       long_text{Str(256, 'x')};
    const DynamicStorageMetrics value_storage = long_text.view().dynamic_storage_metrics();
    if (value_storage.live_bytes < 257 || value_storage.reserved_bytes < value_storage.live_bytes)
    {
        throw std::runtime_error("installed Value dynamic storage metrics are unusable");
    }

    const auto *ts_int = registry.ts(scalar_descriptor<Int>::value_meta());
    TSOutput    output{*ts_int};
    auto        output_view = output.view(MIN_ST);
    const bool  visited_value = visit(
        output_view,
        [](TSValueOutputView selected) { return selected.schema()->kind == TSTypeKind::TS; },
        [](TSOutputView) { return false; });
    if (!visited_value)
    {
        throw std::runtime_error(
            "installed endpoint visitor dispatched the wrong time-series kind");
    }

    const auto *tss_int = registry.tss(scalar_descriptor<Int>::value_meta());
    TSOutput    set_output{*tss_int};
    {
        auto set_data = set_output.data_view();
        auto set = set_data.as_set();
        auto mutation = set.begin_mutation(MIN_ST);
        mutation.reserve(16);
        static_cast<void>(mutation.add(Value{Int{42}}.view()));
    }
    const auto current_set = set_output.data_view().current_delta_value();
    if (!current_set.as_bundle().at("added").as_set().contains(Value{Int{42}}.view()) ||
        !current_set.equals(Value{current_set}.view()))
    {
        throw std::runtime_error("installed TSData current delta projection is unusable");
    }
    const DynamicStorageMetrics set_storage = set_output.data_view().dynamic_storage_metrics();
    if (set_storage.live_bytes == 0 || set_storage.reserved_bytes < set_storage.live_bytes)
    {
        throw std::runtime_error("installed TSData dynamic storage metrics are unusable");
    }

    using TypedFrame = FrameOf<Bundle<"consumer::Row", Field<"value", Int>>,
                               Bundle<"consumer::Metadata", Field<"revision", Int>>>;
    const auto *typed_frame = scalar_type<TypedFrame>();
    if (typed_frame == nullptr || typed_frame->key_type == nullptr)
    {
        throw std::runtime_error("installed typed frame metadata schema is unusable");
    }

    arrow::Int64Builder values;
    if (!values.Append(42).ok())
    {
        throw std::runtime_error("installed Arrow builder is unusable");
    }
    std::shared_ptr<arrow::Array> array;
    if (!values.Finish(&array).ok())
    {
        throw std::runtime_error("installed Arrow array construction failed");
    }
    Frame         frame{arrow::Table::Make(arrow::schema({arrow::field("value", arrow::int64())}),
                                           {std::move(array)})};
    BundleBuilder metadata{ValuePlanFactory::instance().type_for(typed_frame->key_type)};
    metadata.set(0, Value{Int{7}});
    frame = with_frame_metadata(std::move(frame), metadata.build());
    if (!frame.has_metadata() ||
        frame_metadata(frame, typed_frame->key_type).as_bundle().at(0).checked_as<Int>() != 7)
    {
        throw std::runtime_error("installed Arrow frame metadata codec is unusable");
    }

    check_typed_outcome();
    check_mixed_state();
    check_scheduled_window();
    check_completed_window_release();
    check_optional();
    check_distributed_client();
    check_probe_backend_round_trip();
    check_push_source_queue_contract();
    check_value_hash_contract();
    check_observer_lookup_contract();

    return 0;
}
