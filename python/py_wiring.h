/**
 * PyWiring/PyRun: the Python-facing wiring context and run handle. A
 * PyWiring is OWNED by default; a BORROWED one (PyWiring::borrow) aliases a
 * Wiring the C++ side owns (sub-graph compiles, overload trampolines) and
 * cannot be run/finished.
 */
#ifndef HGRAPH_PYTHON_PY_WIRING_H
#define HGRAPH_PYTHON_PY_WIRING_H

#include "py_runtime.h"
#include <hgraph/python/released_reading.h>
#include <hgraph/python/ts_data_conversion.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>

namespace hgraph::python_bridge
{
    [[nodiscard]] std::shared_ptr<spdlog::logger> make_python_run_logger(
        nb::object logger, int python_level, nb::object formatter);
    [[nodiscard]] const LoggerOps &python_run_logger_ops() noexcept;
    void add_python_lifecycle_observers(
        GraphExecutorBuilder &builder,
        std::vector<std::unique_ptr<LifecycleObserver>> &owned,
        nb::tuple observers);
    void configure_python_wiring_observers(
        Wiring &wiring,
        std::vector<nb::object> &borrowed,
        std::unique_ptr<WiringTracer> &tracer,
        nb::object trace_wiring,
        nb::tuple observers);

    /** Erased WiringArg assembly for the by-name wire path (defined in
        py_wiring.cpp). ``released``: what 0.9.41 read of them another way, to
        keep active while the call wires (``manifest::ReleasedFormsScope``). */
    [[nodiscard]] std::vector<WiringArg> build_args(nb::tuple args, nb::dict kwargs, manifest::ReleasedForms &released);

    /** ``holds_unticked_position``, and false for a source that has another
        shape than ``target``. */
    [[nodiscard]] inline bool holds_quiet_position(const TSValueTypeMetaData &target, nb::handle source)
    {
        return fallback_on_exception(false, [&] { return holds_unticked_position(target, source); });
    }

    /** The value of ``const(source, target)``; nothing where neither its value
        nor its delta can be read from ``source``. */
    [[nodiscard]] inline std::optional<Value> const_from_python(const TSValueTypeMetaData &target, nb::handle source)
    {
        std::optional<Value> value;
        // 0.9.41 took the whole value here, so the two readings differ however
        // the delta is made.
        if (holds_quiet_position(target, source) && !read_as_released())
        {
            // A mapping that ticks nothing under one of its positions,
            // {"a": {"b": None}}, is a delta only: as a whole value "a"
            // is an empty dictionary, which ticks (hgraph#2497).
            value = fallback_on_exception(std::optional<Value>{}, [&] {
                std::optional<Value> delta{initial_delta_from_python(target, source)};
                // Nothing ticks at all: the whole value says that too.
                if (!delta->has_value()) { delta.reset(); }
                return delta;
            });
        }
        // Whole value first, then the DELTA form (a partial value -
        // dict over a TSL/TSD, set delta, ...) at the canonical delta
        // schema; if both fail, generic conversion below reports the
        // ordinary mismatch.
        if (!value.has_value())
        {
            value = fallback_on_exception(std::optional<Value>{}, [&] {
                return std::optional<Value>{py_to_value_as(source, target.value_schema)};
            });
        }
        if (!value.has_value())
        {
            value = fallback_on_exception(std::optional<Value>{}, [&] {
                return std::optional<Value>{py_to_delta(source, &target)};
            });
        }
        return value;
    }

    struct PyRun
    {
        // Declared before the executor so destruction tears the executor down
        // while its registered observers are still alive.
        std::unique_ptr<EvaluationTrace> trace{};
        std::unique_ptr<EvaluationProfiler> profiler{};
        std::vector<std::unique_ptr<LifecycleObserver>> observers{};
        GraphExecutorValue executor;

        /** Recorded read-back. DENSE (default): per-cycle values, None = no
            tick. SPARSE (recordings made with sparse=True, the harness's
            __elide__): (cycle_offset, delta) pairs in time order. */
        [[nodiscard]] nb::list recorded(const std::string &key, bool sparse, const TSValueTypeMetaData *public_type = nullptr)
        {
            const auto type = public_type ? TSDataPlanFactory::instance().data_type_for(public_type).as_role()
                                          : TSRoleTypeRef{};
            const auto project = type ? python_ts_data_ops_for(type.ops_ref()).present_recorded_impl : nullptr;
            const auto convert = [&](const ValueView &delta) {
                return project && delta.has_value() ? take(project(type, delta)) : value_to_py(delta);
            };
            nb::list result;
            if (sparse)
            {
                for (const auto &[offset, delta] :
                     testing::get_recorded_sparse(executor.view().graph().global_state(), key))
                {
                    result.append(nb::make_tuple(offset, convert(delta.view())));
                }
                return result;
            }
            for (const auto &delta : testing::get_recorded_deltas(executor.view().graph().global_state(), key))
            {
                result.append(delta.has_value() ? convert(delta->view()) : nb::none());
            }
            return result;
        }
    };

    /** Keeps a failed, non-cleaned executor alive for the Python exception's lifetime. */
    class RetainedGraphRunError final : public std::runtime_error
    {
      public:
        RetainedGraphRunError(std::exception_ptr error,
                              std::shared_ptr<PyRun> run);

        [[nodiscard]] const std::shared_ptr<PyRun> &run() const noexcept
        {
            return run_;
        }

        /** The failure the run ended with, for the Python exception's cause. */
        [[nodiscard]] const std::exception_ptr &failure() const noexcept
        {
            return failure_;
        }

      private:
        std::exception_ptr failure_;
        std::shared_ptr<PyRun> run_;
    };

    void translate_retained_graph_run_error(const RetainedGraphRunError &error);

    struct PyWiring
    {
        struct BorrowedTag
        {
        };

        // Owned by default; a BORROWED PyWiring (python graph callables run
        // against a Wiring the C++ side owns - e.g. a sub-graph compile)
        // aliases without ownership and cannot be run/finished.
        std::vector<nb::object>        borrowed_wiring_observers{};
        std::vector<nb::object>        lifecycle_observers{};
        std::unique_ptr<WiringTracer> wiring_tracer{};
        std::unique_ptr<Wiring>        owned{};
        Wiring                        *raw{nullptr};
        GlobalState                   *python_state{nullptr};
        bool                           finished{false};

        explicit PyWiring(bool is_realtime = false)
            : owned(std::make_unique<Wiring>(
                  WiringKind::TopLevel,
                  WiringOptions{.is_realtime = is_realtime})),
              raw(owned.get())
        {
            // The raw stateless wiring bridge IS the dense recording harness
            // (``Run.recorded`` reads cycle-aligned buffers): record/replay
            // resolve to the "testing" backend here. A seeded wiring (below)
            // inherits its GlobalState's backend instead (default "memory" =
            // sparse ``:memory:`` recording for real graph runs / components).
            // Guarded so an ambient non-default backend (e.g. a durable one)
            // wins.
            const GlobalStateView state = raw->global_state();
            if (record_replay::backend_is(state, record_replay::MEMORY))
            {
                record_replay::RecordReplayConfig config = record_replay::config(state);
                config.backend = std::string{record_replay::TESTING};
                record_replay::set_config(state, std::move(config));
            }
        }

        // The Python seed is handed to the Wiring directly (no C++
        // GlobalContext, no thread-local): distinct runs on distinct threads
        // each bind their own state.
        explicit PyWiring(GlobalState &state, bool is_realtime = false)
            : owned(std::make_unique<Wiring>(state, WiringOptions{.is_realtime = is_realtime})),
              raw(owned.get()),
              python_state(&state)
        {
        }

        explicit PyWiring(BorrowedTag) noexcept {}

        [[nodiscard]] static PyWiring borrow(Wiring &target)
        {
            // A borrowed wrapper aliases an already-configured wiring. It
            // must not select the dense top-level testing model while a
            // seeded graph is compiling a nested Python graph.
            PyWiring result{BorrowedTag{}};
            result.raw = &target;
            return result;
        }

        [[nodiscard]] Wiring &wiring_ref()
        {
            if (raw == nullptr) { throw std::logic_error("Wiring is no longer available"); }
            return *raw;
        }

        void configure_wiring_observers(nb::object trace_wiring,
                                        nb::tuple observers)
        {
            ensure_open();
            configure_python_wiring_observers(
                wiring_ref(), borrowed_wiring_observers, wiring_tracer,
                std::move(trace_wiring), std::move(observers));
        }

        void add_lifecycle_observer(nb::object observer)
        {
            ensure_open();
            if (observer.is_none())
            {
                throw nb::type_error("lifecycle observer cannot be None");
            }
            lifecycle_observers.push_back(std::move(observer));
        }

        [[nodiscard]] nb::list wiring_trace_lines() const
        {
            nb::list result;
            if (wiring_tracer != nullptr)
            {
                for (const std::string &line : wiring_tracer->lines())
                {
                    result.append(line);
                }
            }
            return result;
        }

        [[nodiscard]] WiringObservationScope graph_wiring_scope(
            std::string label)
        {
            Wiring &wiring = wiring_ref();
            const bool root_scope = wiring.current_wiring_path().empty();
            if (root_scope && wiring.kind() == WiringKind::TopLevel)
            {
                wiring.label(label);
            }
            const WiringScopeKind kind = root_scope
                                             ? WiringScopeKind::Graph
                                             : WiringScopeKind::NestedGraph;
            WiringScopeEvent event{.kind = kind};
            event.label = std::move(label);
            event.signature = event.label;
            return wiring.observation_scope(std::move(event));
        }

        [[nodiscard]] nb::object wire(const std::string &name, nb::tuple args, nb::dict kwargs,
                                      std::optional<PyTsType> output_type,
                                      std::optional<std::vector<std::size_t>> sizes = std::nullopt,
                                      PyResolutionScope *initial_resolution = nullptr,
                                      std::optional<std::string> node_label = std::nullopt)
        {
            ensure_open();
            // Preserve the released inspector's user-facing wiring path.  The
            // one-shot operator guard keeps scalar lifts and other auxiliary
            // nodes from accidentally consuming this identity.
            {
                const auto path = wiring_ref().current_wiring_path();
                std::string diagnostic_label;
                for (const auto &component : path)
                {
                    if (!diagnostic_label.empty()) { diagnostic_label += '.'; }
                    diagnostic_label += component;
                }
                if (!diagnostic_label.empty()) { diagnostic_label += '.'; }
                diagnostic_label += node_label.value_or(name);
                wiring_ref().set_pending_node_label(
                    name, std::move(diagnostic_label));
            }
            auto clear_label_hint = UnwindCleanupGuard([&] {
                wiring_ref().clear_pending_node_label();
            });
            // Target-directed scalar conversion: with an explicit output
            // type, a leading plain-python scalar converts AT the target's
            // value schema (const((1,2,3), tp=TS[tuple[int,...]]) builds
            // the variadic tuple, not a generic mutable list). Perform this
            // before generic argument conversion: an empty tuple/map has no
            // inferable element schema without the target. The target is the
            // requested output or, absent one, the family's type argument
            // supplied positionally (const(1, TS[float]), RFC 0033): the
            // carried type is the output the dispatcher will bind.
            std::optional<PyScalarValue> target_const;
            std::optional<PyTsType> target = output_type;
            if (name == "const" && !target.has_value())
            {
                const auto carriers = OperatorRegistry::instance().carrier_parameters(name);
                for (const std::size_t position : carriers.positions)
                {
                    if (position < nb::len(args) && nb::isinstance<PyTsType>(args[position]))
                    {
                        target = nb::cast<PyTsType &>(args[position]);
                        break;
                    }
                }
            }
            if (name == "const" && target.has_value() && target->meta != nullptr &&
                target->meta->value_schema != nullptr && nb::len(args) >= 1)
            {
                ReleasedReader reader;
                Value value = reader.read_with([&] {
                    auto converted = const_from_python(*target->meta, args[0]);
                    return converted.has_value() ? std::move(*converted) : Value{};
                });
                // Legacy const retained its scalar as a Python object and
                // yielded it into the resolved output. Keep that path for
                // values whose target-directed conversion is necessarily
                // deferred (for example pre-inflation CompoundScalar
                // fields consumed through a retyped accessor).
                if (!value.has_value()) { value = Value{PyObj{nb::borrow<nb::object>(args[0])}}; }
                target_const = PyScalarValue{std::move(value), reader.finish()};
            }
            manifest::ReleasedForms released;
            std::vector<WiringArg> wiring_args;
            if (target_const.has_value())
            {
                nb::list converted_args;
                converted_args.append(nb::cast(std::move(*target_const)));
                for (std::size_t index = 1; index < nb::len(args); ++index)
                {
                    converted_args.append(args[index]);
                }
                wiring_args = build_args(nb::tuple(converted_args), kwargs, released);
            }
            else { wiring_args = build_args(args, kwargs, released); }
            // Resolution wires too: it lifts the plain values of a ``**kwargs``
            // collector to constants.
            const manifest::ReleasedFormsScope released_scope{released};
            const std::vector<std::size_t> size_hints = sizes.value_or(std::vector<std::size_t>{});
            ResolvedOperatorCall resolved = OperatorRegistry::instance().resolve(
                name, std::span<const WiringArg>{wiring_args.data(), wiring_args.size()}, std::nullopt,
                output_type.has_value() ? output_type->meta : nullptr,
                std::span<const std::size_t>{size_hints.data(), size_hints.size()},
                wiring_ref().operator_state(), &wiring_ref(),
                initial_resolution != nullptr ? &initial_resolution->map : nullptr);
            OperatorWireResult result =
                resolved.impl->wire(wiring_ref(), resolved.map, resolved.args, resolved.kwargs);
            if (!result.has_output) { return nb::none(); }
            return nb::cast(PyPort{result.output.erased()});
        }

        /** hgraph's exception_time_series(port): activate error capture on
            the producing node. Ordinary nodes return TS[NodeError]; TSD map_
            nodes return TSD[K, TS[NodeError]]. */
        [[nodiscard]] nb::object exception_time_series(PyPort port,
                                                       std::int64_t trace_back_depth = 1,
                                                       bool capture_values = false)
        {
            ensure_open();
            if (trace_back_depth < 0)
            {
                throw std::invalid_argument("exception_time_series: trace-back depth must be non-negative");
            }
            wiring_ref().activate_error_capture(
                port.ref.peered_node(), node_error_ts_meta(),
                ErrorCaptureOptions{
                    .trace_back_depth = static_cast<std::size_t>(trace_back_depth),
                    .capture_values = capture_values,
                });
            WiringPortRef error = graph_wiring_detail::special_output_source(
                port.ref, GraphEdgeSourceKind::ErrorOutput, "error_output");
            return nb::cast(PyPort{error});
        }

        void set_replay(const std::string &key, nb::list values, std::optional<PyTsType> ts_type,
                        DateTime start_time)
        {
            ensure_open();
            std::vector<std::optional<Value>> deltas;
            if (ts_type.has_value())
            {
                deltas = replay_deltas_from_python(*ts_type->meta, values, start_time);
            }
            else
            {
                deltas.reserve(nb::len(values));
                for (nb::handle object : values)
                {
                    deltas.emplace_back(object.is_none() ? std::nullopt
                                                         : std::optional<Value>{py_to_value(object)});
                }
            }
            // Box each capture with its own concrete binding, including covariant compound fields.
            const bool observed = ts_type && testing::preserves_empty_collection_ticks(*ts_type->meta);
            testing::set_replay_deltas(wiring_ref().global_state(), key, deltas, observed);
        }

        [[nodiscard]] std::unique_ptr<PyRun> run(
            std::optional<DateTime> start_time, std::optional<DateTime> end_time,
            bool realtime, const EvaluationTrace *trace,
            const EvaluationProfiler *profiler, nb::object logger,
            int logger_level, nb::object logger_formatter,
            nb::tuple observers, std::int64_t trace_back_depth,
            bool capture_values,
            bool cleanup_on_error,
            bool snapshot,
            nb::object on_prepared)
        {
            ensure_open();
            if (owned == nullptr) { throw std::logic_error("a borrowed Wiring cannot be run"); }
            if (realtime != wiring_ref().is_realtime())
            {
                throw std::invalid_argument(
                    "Wiring.run mode must match the mode selected when the wiring was created");
            }
            if (trace_back_depth < 0)
            {
                throw std::invalid_argument(
                    "trace_back_depth must be non-negative");
            }
            // snapshot=true builds from the wiring AS IT STANDS and leaves it
            // open for further wiring (interactive/notebook sessions —
            // developer_guide/notebook.rst); the default consumes the wiring.
            GraphBuilder builder = snapshot
                                       ? owned->snapshot()
                                       : (finished = true, std::move(*owned).finish());
            const bool requires_phase_runner =
                builder.requires_phase_runner() || nb::len(observers) != 0 ||
                !lifecycle_observers.empty();

            GraphExecutorBuilder eb;
            eb.graph_builder(std::move(builder))
                .end_time(end_time.value_or(MAX_ET))
                .mode(realtime ? GraphExecutorMode::RealTime : GraphExecutorMode::Simulation)
                .logger(make_python_run_logger(std::move(logger), logger_level,
                                               std::move(logger_formatter)),
                        &python_run_logger_ops())
                .error_capture_options(ErrorCaptureOptions{
                    .trace_back_depth = static_cast<std::size_t>(trace_back_depth),
                    .capture_values = capture_values,
                })
                .cleanup_on_error(cleanup_on_error);
            if (start_time.has_value()) { eb.start_time(*start_time); }
            if (requires_phase_runner)
            {
                eb.phase_runner(&py_run_executor_phase);
            }
            auto run = std::make_unique<PyRun>();
            add_python_lifecycle_observers(eb, run->observers, observers);
            for (const nb::object &observer : lifecycle_observers)
            {
                add_python_lifecycle_observers(
                    eb, run->observers, nb::make_tuple(observer));
            }
            run->trace = trace != nullptr
                             ? std::make_unique<EvaluationTrace>(*trace)
                             : nullptr;
            if (run->trace != nullptr) { eb.add_lifecycle_observer(run->trace.get()); }
            run->profiler = profiler != nullptr
                                ? std::make_unique<EvaluationProfiler>(*profiler)
                                : nullptr;
            if (run->profiler != nullptr)
            {
                eb.add_lifecycle_observer(run->profiler.get());
            }
            run->executor = eb.make_executor();

            // Python's authoring layer serializes the process-wide wiring
            // stack through executor construction. Notify it at the exact
            // phase boundary where all wiring/service materialization is
            // complete and native execution can proceed independently.
            if (!on_prepared.is_none()) { on_prepared(); }

            nb::object runtime = nb::module_::import_("hgraph._wiring._state");
            runtime.attr("_enter_runtime")();
            auto clear_runtime_state = UnwindCleanupGuard([&] {
                runtime.attr("_exit_runtime")();
            });
            auto copy_runtime_state = UnwindCleanupGuard([&] {
                if (python_state != nullptr)
                {
                    python_state->view().copy_from(
                        run->executor.view().graph().global_state());
                }
            });
            annotate_on_exception(
                [&] {
                    // The native run loop releases the caller's GIL. Its phase
                    // runner reacquires one local nanobind guard for the
                    // complete start, evaluation-cycle, or stop phase, leaving
                    // the GIL free while a real-time run waits.
                    nb::gil_scoped_release release;
                    run->executor.view().run();
                },
                [&] {
                    if (!cleanup_on_error)
                    {
                        copy_runtime_state.complete();
                        throw RetainedGraphRunError{
                            std::current_exception(),
                            std::shared_ptr<PyRun>{std::move(run)}};
                    }
            });
            clear_runtime_state.complete();
            copy_runtime_state.complete();
            return run;
        }

        [[nodiscard]] nb::tuple push_source(PyTsType ts_type, bool conflate, bool burst,
                                            std::optional<std::size_t> max_pending,
                                            PyNodeHandle fn,
                                            std::string config,
                                            PyNodeHandle stop_fn,
                                            bool stop_enabled,
                                            std::string stop_config,
                                            std::size_t stop_scalar_offset,
                                            PyScalarValue scalars,
                                            std::optional<std::string> node_label)
        {
            ensure_open();
            if (conflate && burst)
            {
                throw std::invalid_argument("push_queue conflate and burst are mutually exclusive");
            }
            if (conflate && max_pending.has_value())
            {
                throw std::invalid_argument("push_queue max_pending is not supported with conflate");
            }
            if (max_pending.has_value() && *max_pending == 0)
            {
                throw std::invalid_argument("push_queue max_pending must be greater than zero");
            }

            auto policy = burst
                              ? make_push_source_burst_policy(
                                    *ts_type.meta, max_pending.value_or(0))
                              : conflate
                                    ? make_push_source_conflating_policy(*ts_type.meta)
                                    : make_push_source_queue_policy(
                                          *ts_type.meta, max_pending.value_or(0));
            auto slot = std::make_shared<PySenderSlot>();
            slot->schema = ts_type.meta;
            slot->sender_value_schema = burst ? &policy.sender_schema() : nullptr;
            const bool uses_scheduler = config.find('d') != std::string::npos;
            const bool stop_uses_scheduler = stop_config.find('d') != std::string::npos;
            const bool uses_global_state = config.find('g') != std::string::npos ||
                                           stop_config.find('g') != std::string::npos;
            const bool uses_evaluation_clock =
                config.find_first_of("cde") != std::string::npos ||
                stop_config.find_first_of("cde") != std::string::npos;
            NodeBuilder builder = make_push_source_node_with_view(
                *ts_type.meta, std::move(policy),
                PushSourceNodeExtension{
                    .on_start = [slot, fn, config](
                        PushSourceSender sender, const NodeView &view,
                        DateTime evaluation_time) {
                        slot->sender = std::move(sender);
                        slot->type_realization = slot->sender.type_realization();
                        slot->started_once.store(true, std::memory_order_release);
                        py_call_push_queue_start(
                            fn.record->fn, config, view.scalars(),
                            PySender{slot}, view, evaluation_time);
                    },
                    .on_stop = [stop_fn, stop_enabled, stop_config,
                                stop_scalar_offset](const NodeView &view) {
                        py_call_push_queue_stop(
                            stop_fn.record->fn, stop_enabled, stop_config,
                            stop_scalar_offset, view.scalars(), view);
                    },
                    .state_schema = scalar_descriptor<PyStateRef>::value_meta(),
                    .scalar_schema = scalars.value.schema(),
                    .uses_scheduler = uses_scheduler || stop_uses_scheduler,
                    .uses_global_state = uses_global_state,
                    .uses_evaluation_clock = uses_evaluation_clock,
                    .uses_python_values = true,
                }, true);
            std::string diagnostic_label;
            for (const auto &component : wiring_ref().current_wiring_path())
            {
                if (!diagnostic_label.empty()) { diagnostic_label += '.'; }
                diagnostic_label += component;
            }
            if (!diagnostic_label.empty()) { diagnostic_label += '.'; }
            diagnostic_label += node_label.value_or("push_source");
            builder.label(std::move(diagnostic_label));
            struct py_push_source_tag
            {
            };
            WiringPortRef ref = wiring_ref().add_unique_node(std::type_index(typeid(py_push_source_tag)),
                                                             std::move(builder), std::span<const WiringPortRef>{},
                                                             std::move(scalars.value));
            return nb::make_tuple(PyPort{std::move(ref)}, PySender{std::move(slot)});
        }

        [[nodiscard]] PyFeedback feedback(PyTsType ts_type, nb::handle initial)
        {
            ensure_open();
            const auto *schema = stdlib::feedback_detail::require_feedback_schema(ts_type.meta);
            Value       initial_delta;
            if (!initial.is_none()) { initial_delta = initial_delta_from_python(*schema, initial); }
            // A default that ticks nothing, {"p": None}, is no default.
            const bool has_initial = initial_delta.has_value();
            if (has_initial) { stdlib::feedback_detail::validate_initial_delta(*schema, initial_delta); }
            NodeBuilder builder = make_feedback_source_node(*schema, has_initial);
            WiringPortRef ref   = wiring_ref().add_unique_node(
                std::type_index(typeid(stdlib::feedback_detail::feedback_source_node_tag)), std::move(builder),
                std::span<const WiringPortRef>{}, std::move(initial_delta));
            return PyFeedback{&wiring_ref(), std::move(ref), schema, false};
        }

        [[nodiscard]] PyDelayedBinding delayed_binding(PyTsType ts_type)
        {
            ensure_open();
            return PyDelayedBinding{ErasedDelayedBindingWiringPort{wiring_ref(), ts_type.meta}};
        }

        void delayed_binding_bind(PyDelayedBinding &delayed, const PyPort &port)
        {
            ensure_open();
            delayed.binding.bind(port.ref);
        }

        void feedback_bind(PyFeedback &fb, const PyPort &port)
        {
            ensure_open();
            if (fb.bound) { throw std::logic_error("feedback is already bound"); }
            WiringPortRef ts_source =
                graph_wiring_detail::adapt_source_for_input(wiring_ref(), fb.schema, port.ref);
            WiringPortRef self_source =
                graph_wiring_detail::adapt_source_for_input(wiring_ref(), fb.schema, fb.delegate);
            std::array<WiringPortRef, 2> sources{std::move(ts_source), std::move(self_source)};

            NodeBuilder builder = make_feedback_sink_node(*fb.schema);
            builder.input_endpoint(graph_wiring_detail::input_endpoint_for_sources(
                builder.type().schema() != nullptr ? builder.type().schema()->input_schema : nullptr,
                std::span<const WiringPortRef>{sources.data(), sources.size()}));
            (void)wiring_ref().add_node(
                std::type_index(typeid(stdlib::feedback_detail::feedback_sink_node_tag)), std::move(builder),
                std::span<const WiringPortRef>{sources.data(), sources.size()}, Value{});
            fb.bound = true;
        }

        /** The executor has been constructed: the wiring no longer needs the
            Python seed (the build fixed its copy), so drop the binding. */
        void release_seed_context() noexcept
        {
            if (raw != nullptr) { raw->release_seed(); }
        }

      private:
        void ensure_open() const
        {
            if (finished || raw == nullptr) { throw std::logic_error("this Wiring has already been finished/run"); }
        }
    };
}  // namespace hgraph::python_bridge

#endif  // HGRAPH_PYTHON_PY_WIRING_H
