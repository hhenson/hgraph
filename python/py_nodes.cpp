/**
 * Python user nodes (@compute_node / @generator / @sink_node).
 * Ruling (refined 2026-08-01): graph-thread only, both modes; the GIL is
 * RELEASED on entering the native run loop. The Python bridge's executor
 * phase runner holds one ordinary ``nb::gil_scoped_acquire`` across the
 * complete root start phase, each complete evaluation cycle, and the complete
 * stop phase. These node trampolines therefore run under that phase guard and
 * do not acquire independently. Values cross the boundary through the module
 * converters.
 *
 * Everything here is TU-local by design (the node/op structs' typeid IS
 * node identity, but registration happens only in this file through
 * register_python_overloads()).
 */
#include "py_bindings.h"
#include "py_exception.h"
#include "py_runtime.h"

#include <hgraph/util/scope.h>
#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/operators/impl/record_replay_memory_impl.h>
#include <hgraph/python/native_scalar_registration.h>
#include <hgraph/python/ts_data_conversion.h>
#include <hgraph/manifest/schema_descriptor.h>

namespace nb = nanobind;
using namespace hgraph;
using namespace hgraph::python_bridge;

namespace hgraph::python_bridge {
/** Reserves scheduler state for fast Python nodes without eagerly building a
 *  full NodeScheduler on every callback.  Time-series ownership metadata
 *  materializes that view only when Python requests ``owning_node``. */
struct PyOwnerSchedulerSupport {};
} // namespace hgraph::python_bridge

namespace hgraph::static_node_detail {
template <>
struct is_scheduler_selector<python_bridge::PyOwnerSchedulerSupport>
    : std::true_type {};

template <> struct arg_provider<python_bridge::PyOwnerSchedulerSupport> {
  static python_bridge::PyOwnerSchedulerSupport get(const NodeView &, DateTime) {
    return {};
  }
};
} // namespace hgraph::static_node_detail

namespace hgraph::python_bridge {
void apply_py_result(nb::handle result, Out<TsVar<"O">> &out) {
  // Prepared output route (RFC 0008 stage 6): for a direct native atomic the
  // route holds the value memory, its binding and its value ops, so the
  // result converts through the ops' REGISTERED from_python strategy (the
  // same slot the atomic TSDataOps write reaches through
  // apply_result -> from_python -> atomic_native_from_python) and commits
  // with record_modified plus the parent bubble, which is what that write
  // does for the first modification of the cycle. The representation policy
  // stays with the ValueOps strategy; only the per-tick re-derivation of the
  // output view, the mutation scope and the two dispatch layers go. None
  // keeps the erased apply (no tick), as does a non-native output.
  if (const auto *route = out.prepared_output();
      route != nullptr && route->native() && !result.is_none() &&
      route->value_ops != nullptr && route->value_ops->from_python_impl != nullptr) {
    // RFC 0050: ``Null`` ticks an Optional output's unset value, through
    // the Optional's own from_python below; no other output takes it.
    require_null_admitted(route->value_binding.schema(), result);
    const DateTime time = out.evaluation_time();
    const auto *schema = static_cast<const TSOutputView &>(out).schema();
    if (const auto *declared = schema != nullptr ? schema->referenced_ts() : nullptr;
        declared != nullptr) {
      // The reference can name a bundle whose fields are in another order
      // than declared: pair them by name before it is stored (hgraph#2557).
      auto reference = python_conversion_traits<TimeSeriesReference>::from_python(result)
                           .with_fields_paired_by_name(declared, time);
      auto &stored = *MemoryUtils::cast<TimeSeriesReference>(route->native_value);
      // TS-16: only a changed designation ticks, as in native REF storage.
      if (route->published() && stored.repeats(reference)) { return; }
      stored = std::move(reference);
      static_cast<void>(stored.release_expired_peers());
      route->commit(time);
      return;
    }
    route->value_ops->from_python_impl(route->value_ops->context, route->value_binding,
                                       route->native_value, borrow(result));
    route->commit(time);
    return;
  }
  apply_python_result(static_cast<const TSOutputView &>(out), result);
}
} // namespace hgraph::python_bridge

namespace {
template <typename Fn> decltype(auto) translate_python_error(Fn &&fn) {
  try {
    return std::forward<Fn>(fn)();
  } catch (const nb::python_error &error) {
    // python_error::what() formats the active traceback and therefore
    // must be consumed before the surrounding GIL guard unwinds. The
    // exception itself is kept beside that text for the run's caller.
    throw PythonCallbackError(error);
  }
}

/**
 * Python inputs share one packed structural port, so per-child activity is
 * applied before acquiring the GIL and invoking user code. Uppercase TS
 * layout markers are passive. Runtime scheduler events remain independent
 * of input activity, including for ``active=()`` nodes.
 */
/**
 * The node CONFIG string: the layout markers, optionally followed by
 * ``|name,name,...`` — the trailing layout entries called BY NAME
 * (python params after ``*args``: keyword-only, injectables declared
 * after the tail, and ``**kwargs`` expansions).
 */
struct PyCallShape {
  std::string_view layout;
  std::vector<std::string_view> kw_names;
  std::vector<std::string_view> input_names;
};

[[nodiscard]] PyCallShape parse_py_call_shape(std::string_view config) {
  PyCallShape shape;
  const auto metadata_separator = config.find(';');
  if (metadata_separator != std::string_view::npos) {
    std::string_view names = config.substr(metadata_separator + 1);
    config = config.substr(0, metadata_separator);
    while (!names.empty()) {
      const auto comma = names.find(',');
      shape.input_names.push_back(names.substr(0, comma));
      if (comma == std::string_view::npos) {
        break;
      }
      names.remove_prefix(comma + 1);
    }
  }
  const auto separator = config.find('|');
  if (separator == std::string_view::npos) {
    shape.layout = config;
    return shape;
  }
  shape.layout = config.substr(0, separator);
  std::string_view names = config.substr(separator + 1);
  while (!names.empty()) {
    const auto comma = names.find(',');
    shape.kw_names.push_back(names.substr(0, comma));
    if (comma == std::string_view::npos) {
      break;
    }
    names.remove_prefix(comma + 1);
  }
  return shape;
}

bool py_wiring_input_is_active(const NodeBuilder &builder, std::span<const std::size_t> path) {
  if (path.size() < 2 || path[0] != 0) {
    throw std::invalid_argument("Python input activity requires a packed input child path");
  }
  const auto config = builder.scalars().view().as_bundle()["config"].checked_as<Str>();
  std::size_t index = 0;
  for (char marker : parse_py_call_shape(config).layout) {
    if (std::string_view{"tuaCTUAP"}.find(marker) == std::string_view::npos) { continue; }
    if (index++ == path[1]) {
      if (in_passive_member(*builder.type().schema(), path)) { return false; }
      return std::string_view{"tuaC"}.find(marker) != std::string_view::npos;
    }
  }
  throw std::out_of_range("Python input activity path is out of range");
}

/** The call shape a checkpoint signs: the node's own, unless its function names
 * the layout that earlier releases signed (``__checkpoint_layout__``). Then the
 * images of those releases still load after the node's markers change. */
[[nodiscard]] std::string py_signed_config(const PyNodeRef &function, std::string config) {
  constexpr const char *attribute = "__checkpoint_layout__";
  if (function.record == nullptr || !nb::hasattr(function.record->fn, attribute)) { return config; }
  const auto layout_size = std::min(config.find_first_of("|;"), config.size());
  return config.replace(0, layout_size, nb::cast<std::string>(function.record->fn.attr(attribute)));
}

/** Python adapter state consists only of call leases and caches when the
 * actual user signatures do not request runtime services or semantic local
 * state. Beside RECORDABLE_STATE, STATE is a reconstructible cache. Validate
 * those signatures while wiring a checkpointed component; the native bridge's
 * broad injectable tuple is not the user's semantic state contract. */
[[nodiscard]] std::string py_checkpoint_signature(const NodeBuilder &builder) {
  const nb::gil_scoped_acquire gil;
  const auto scalars = builder.scalars().view().as_bundle();
  manifest::CanonicalWriter writer;
  for (const auto phase : {std::string_view{}, std::string_view{"start_"},
                           std::string_view{"stop_"}}) {
    const std::string prefix{phase};
    const bool enabled = prefix.empty() ||
        scalars[prefix + "enabled"].checked_as<Bool>();
    writer.varint(enabled);
    if (!enabled) { continue; }
    const auto config = scalars[prefix + "config"].checked_as<Str>();
    std::vector<std::size_t> cache_factories;
    std::size_t scalar_index = 0;
    for (const char marker : parse_py_call_shape(config).layout) {
      if (marker == 'Q') { cache_factories.push_back(scalar_index); }
      if (marker == 's' || marker == 'i' || marker == 'Q') { ++scalar_index; }
      const bool cache = (marker == 'S' || marker == 'Q') &&
          builder.type().schema()->recordable_state_schema != nullptr;
      if (!cache && std::string_view{"tuaTUARosid"}.find(marker) == std::string_view::npos) {
        throw std::invalid_argument(
            "component checkpoint: Python node signature requires unsupported "
            "local state or runtime services (layout marker '" +
            std::string{marker} + "')");
      }
    }
    const auto function = scalars[prefix + "fn"].checked_as<PyNodeRef>();
    writer.string_field(prefix.empty() ? py_signed_config(function, config) : std::string{config});
    if (function.record != nullptr &&
        nb::hasattr(function.record->fn, "__closure__") &&
        !function.record->fn.attr("__closure__").is_none()) {
      throw std::invalid_argument(
          "component checkpoint: Python callbacks with captured closure state are unsupported; "
          "declare scalar arguments or RECORDABLE_STATE instead");
    }
    if (function.record == nullptr ||
        !nb::hasattr(function.record->fn, "__module__") ||
        !nb::hasattr(function.record->fn, "__qualname__")) {
      throw std::invalid_argument(
          "component checkpoint: Python callbacks require a stable module and qualified name");
    }
    writer.string_field(nb::cast<std::string>(function.record->fn.attr("__module__")));
    writer.string_field(nb::cast<std::string>(function.record->fn.attr("__qualname__")));
    const auto values = scalars[prefix + "scalars"].as_list();
    writer.varint(values.size());
    for (std::size_t index = 0; index < values.size(); ++index) {
      auto value = values[index].as_any().get();
      if (std::find(cache_factories.begin(), cache_factories.end(), index) != cache_factories.end()) {
        // A typed cache is reconstructed, not serialized. Its class identity
        // participates in compatibility; the application revision covers code.
        const auto factory = value_to_py(value);
        if (!PyType_Check(factory.ptr())) {
          throw std::invalid_argument("component checkpoint: typed STATE requires a cache class");
        }
        writer.string_field(nb::cast<std::string>(factory.attr("__module__")));
        writer.string_field(nb::cast<std::string>(factory.attr("__qualname__")));
      } else {
        // What cannot be signed cannot be held to a contract, so it cannot be
        // recovered: a REFUSAL, naming the callback and the argument. The signer
        // reports a value with no canonical form as a runtime_error, and the
        // value layer reports a scalar stored another way than its flags say --
        // a Python Enum is flagged Enum and is not an Int -- as a bare "type
        // mismatch". Neither is an invalid_argument, and a worker graph records
        // only refusals, so left alone this stopped a graph nobody would ever
        // capture from wiring.
        annotate_on_exception<std::exception>(
            [&] {
              manifest::append_value_descriptor(writer, value.schema());
              manifest::encode_manifest_scalar(writer, value);
            },
            [&](const std::exception &error) {
              throw std::invalid_argument(
                  "component checkpoint: scalar argument " + std::to_string(index) + " of Python node '" +
                  nb::cast<std::string>(function.record->fn.attr("__qualname__")) +
                  "' cannot be signed, so the node cannot be recovered: " + error.what());
            });
      }
    }
  }
  const auto &bytes = writer.bytes();
  return {reinterpret_cast<const char *>(bytes.data()), bytes.size()};
}

[[nodiscard]] const NodeCheckpointOps &py_managed_checkpoint_ops() noexcept {
  static const NodeCheckpointOps ops{
      .supported = true,
      .signature_impl = &py_checkpoint_signature,
      .id_impl = [](const NodeBuilder &builder) {
        const auto values = builder.scalars().view().as_bundle();
        const auto function = values["fn"].checked_as<PyNodeRef>();
        return function.record == nullptr ? std::string{} : function.record->recordable_id;
      },
  };
  return ops;
}

/**
 * Make python-node input activity REAL at the per-child link level.
 *
 * The packed ``args`` port is declaratively passive. At start we activate
 * each child per its layout marker, so per-child activity — including
 * runtime changes from python code — is the single subscription model.
 * Activity only controls subscription; it never schedules an evaluation.
 */
void py_apply_input_activity(std::string_view layout,
                             const TSInputView &args_view) {
  auto &args = const_cast<TSInputView &>(args_view);
  auto bundle = args.as_bundle();
  std::size_t ts_index = 0;
  for (const char kind : layout) {
    switch (kind) {
    case 't':
    case 'u':
    case 'a':
    case 'C':
      // A marked member of a variadic group stays passive on its own.
      activate_input_position(bundle[ts_index], *args.consumer_node().schema(), {0, ts_index});
      ++ts_index;
      break;
    case 'T':
    case 'U':
    case 'A':
    case 'P':
      bundle[ts_index++].make_passive();
      break;
    default:
      break;
    }
  }
  args.make_passive(); // retain the invariant if a caller changed the root link
}

/**
 * A REF carries binding topology rather than target-value ticks. A directly
 * bound active REF can therefore be valid before graph start without ever
 * notifying its consumer. Request one explicit startup sample for that
 * case; this is independent of make_active() and does not mark the input
 * modified. Required invalid inputs remain guarded by py_assemble_args().
 */
void py_schedule_initial_reference_sample(std::string_view layout,
                                          const TSInputView &args,
                                          SingleShotScheduler scheduler) {
  auto bundle = args.as_bundle();
  std::size_t ts_index = 0;
  for (const char kind : layout) {
    switch (kind) {
    case 't':
    case 'u':
    case 'a':
    case 'C': {
      auto child = bundle[ts_index++];
      if (child.valid() && TypeRegistry::contains_ref(child.schema())) {
        scheduler.schedule_now();
        return;
      }
      break;
    }
    case 'T':
    case 'U':
    case 'A':
    case 'P':
      ++ts_index;
      break;
    default:
      break;
    }
  }
}

/** The stop-side mirror: every child link goes passive (including any the
    python code re-activated at runtime). */
void py_clear_input_activity(std::string_view layout,
                             const TSInputView &args_view) {
  auto &args = const_cast<TSInputView &>(args_view);
  auto bundle = args.as_bundle();
  std::size_t ts_index = 0;
  for (const char kind : layout) {
    switch (kind) {
    case 't':
    case 'u':
    case 'a':
    case 'C':
    case 'T':
    case 'U':
    case 'A':
    case 'P':
      bundle[ts_index++].make_passive();
      break;
    default:
      break;
    }
  }
  args.make_passive();
}

struct PyInvocationState {
  State<PyStateRef> *local{nullptr};
  TSOutputView *recordable{nullptr};
};

struct PyFastComputeCache {
  PyFastComputeCache(const PyNodeRecord *record_, PyCallShape shape_,
                     TSInputView input_, ValueView scalars_,
                     TSOutputHandle output_)
      : record(record_), shape(std::move(shape_)), input(std::move(input_)),
        scalars(std::move(scalars_)), output(std::move(output_)) {
    call_lease.guard = std::make_shared<PyTsGuard>();
  }

  const PyNodeRecord *record{nullptr};
  PyCallShape shape{};
  TSInputView input{};
  ValueView scalars{};
  TSOutputHandle output{};
  // The guard is allocated once for the node lifetime. Per-evaluation
  // code advances only the generation, avoiding shared_ptr reference-count
  // traffic at every Python callback while preserving retained-view safety.
  PyTsLease call_lease{};
  PyObject *input_object{nullptr};
  PyTimeSeries *input_wrapper{nullptr};
  std::array<PyObject *, 2> pair_objects{};
  std::array<PyTimeSeries *, 2> pair_wrappers{};
  // Per-ts-arg prepared routes below the args root (issue #203): acquired
  // once at start, non-owning (trie handles update in place; the read-side
  // trust condition re-checks per use). Indexed by ts-arg position.
  std::vector<hgraph::detail::PreparedInputSlotRoute> arg_routes{};

  /** Project ts-arg ``slot`` from ``args_root`` through the prepared route
      when ready; the plain per-tick projection otherwise. */
  [[nodiscard]] TSInputView arg_at(const TSInputView &args_root,
                                   TSBInputView &bundle,
                                   std::size_t slot) const {
    if (slot < arg_routes.size() && arg_routes[slot].ready()) {
      return args_root.child_from_prepared(arg_routes[slot]);
    }
    return bundle[slot];
  }

  [[nodiscard]] bool direct() const noexcept {
    return shape.kw_names.empty() && shape.layout.size() == 1 &&
           (shape.layout.front() == 't' || shape.layout.front() == 'u' ||
            shape.layout.front() == 'T' || shape.layout.front() == 'U' ||
            shape.layout.front() == 'a' || shape.layout.front() == 'A');
  }

  [[nodiscard]] bool direct_pair() const noexcept {
    if (!shape.kw_names.empty() || shape.layout.size() != 2) {
      return false;
    }
    const auto is_ts = [](char kind) {
      return kind == 't' || kind == 'u' || kind == 'T' || kind == 'U' ||
             kind == 'a' || kind == 'A';
    };
    return is_ts(shape.layout[0]) && is_ts(shape.layout[1]);
  }
};

struct PyFastComputeStateRef {
  PyFastComputeCache *cache{nullptr};
  friend bool operator==(const PyFastComputeStateRef &,
                         const PyFastComputeStateRef &) noexcept = default;
};

[[nodiscard]] bool py_make_ts_arg(char kind, TSInputView child,
                                  const PyTsLease &lease, nb::object &result) {
  const auto &evaluation_data = child.data_view();
  const bool has_current_value =
      evaluation_data.valid() && evaluation_data.has_current_value();
  // 'u'/'U' = UNCHECKED (hgraph's valid=(...) opt-out): the
  // python fn sees the view and guards itself.
  if (kind != 'u' && kind != 'U' &&
      !has_current_value) {
    return false;
  }
  if ((kind == 'a' || kind == 'A') && !evaluation_data.all_valid()) {
    return false;
  }
  // The LAZY C++ TimeSeries view: nothing converts unless the python
  // code touches it. The lease expires after the callback.
  const auto evaluation_storage = evaluation_data.valid()
                                      ? evaluation_data.storage_ref()
                                      : TSDataStorageRef<>{};
  PyTimeSeries wrapped{std::move(child), lease, evaluation_storage};
  wrapped.refresh_evaluation_data(evaluation_storage, has_current_value);
  result = nb::cast(std::move(wrapped));
  return true;
}

[[nodiscard]] bool py_make_direct_ts_arg(PyFastComputeCache &cache,
                                         DateTime now, const PyTsLease &lease,
                                         nb::object &result) {
  TSInputView child = cache.input.borrowed_ref(now);
  const auto &evaluation_data = child.data_view();
  const char kind = cache.shape.layout.front();
  const bool has_current_value =
      evaluation_data.valid() && evaluation_data.has_current_value();
  if (kind != 'u' && kind != 'U' &&
      !has_current_value) {
    return false;
  }
  if ((kind == 'a' || kind == 'A') && !evaluation_data.all_valid()) {
    return false;
  }
  const auto evaluation_storage = evaluation_data.valid()
                                      ? evaluation_data.storage_ref()
                                      : TSDataStorageRef<>{};

  // Repoint only the cache's sole reference. If Python retained the
  // previous argument, leave that expired object untouched and replace
  // the cache entry with a fresh wrapper.
  if (cache.input_object != nullptr && Py_REFCNT(cache.input_object) == 1) {
    cache.input_wrapper->view = std::move(child);
    cache.input_wrapper->lease.generation = lease.generation;
    cache.input_wrapper->refresh_evaluation_data(evaluation_storage,
                                                 has_current_value);
    result = nb::borrow<nb::object>(nb::handle(cache.input_object));
    return true;
  }

  if (cache.input_object != nullptr) {
    nb::handle(cache.input_object).dec_ref();
    cache.input_object = nullptr;
    cache.input_wrapper = nullptr;
  }
  PyTimeSeries wrapped{std::move(child), lease, evaluation_storage};
  wrapped.refresh_evaluation_data(evaluation_storage, has_current_value);
  result = nb::cast(std::move(wrapped));
  cache.input_object = result.ptr();
  cache.input_wrapper = std::addressof(nb::cast<PyTimeSeries &>(result));
  nb::handle(cache.input_object).inc_ref();
  return true;
}

[[nodiscard]] bool py_make_cached_pair_ts_arg(PyFastComputeCache &cache,
                                              std::size_t slot, char kind,
                                              TSInputView child,
                                              const PyTsLease &lease,
                                              nb::object &result) {
  const auto &evaluation_data = child.data_view();
  const bool has_current_value =
      evaluation_data.valid() && evaluation_data.has_current_value();
  if (kind != 'u' && kind != 'U' &&
      !has_current_value) {
    return false;
  }
  if ((kind == 'a' || kind == 'A') && !evaluation_data.all_valid()) {
    return false;
  }
  const auto evaluation_storage = evaluation_data.valid()
                                      ? evaluation_data.storage_ref()
                                      : TSDataStorageRef<>{};

  PyObject *&cached_object = cache.pair_objects.at(slot);
  PyTimeSeries *&cached_wrapper = cache.pair_wrappers.at(slot);
  if (cached_object != nullptr && Py_REFCNT(cached_object) == 1) {
    cached_wrapper->view = std::move(child);
    cached_wrapper->lease.generation = lease.generation;
    cached_wrapper->refresh_evaluation_data(evaluation_storage,
                                            has_current_value);
    result = nb::borrow<nb::object>(nb::handle(cached_object));
    return true;
  }

  if (cached_object != nullptr) {
    nb::handle(cached_object).dec_ref();
    cached_object = nullptr;
    cached_wrapper = nullptr;
  }
  PyTimeSeries wrapped{std::move(child), lease, evaluation_storage};
  wrapped.refresh_evaluation_data(evaluation_storage, has_current_value);
  result = nb::cast(std::move(wrapped));
  cached_object = result.ptr();
  cached_wrapper = std::addressof(nb::cast<PyTimeSeries &>(result));
  nb::handle(cached_object).inc_ref();
  return true;
}

/** Assemble the python call args per the layout; false = a ts arg is not yet
 * valid. */
[[nodiscard]] bool py_assemble_args(
    std::string_view layout, const TSInputView &args, const ValueView &scalars,
    PyInvocationState state, NodeScheduler scheduler, DateTime now,
    nb::list &call_args, std::optional<nb::list> &context_values,
    const PyTsLease &lease, const nb::object &runtime_global_state,
    EngineControlView engine, const NodeView &node,
    const TSOutputView *output = nullptr) // borrowed for the call only
{
  auto bundle = args.as_bundle();
  std::size_t ts_index = 0;
  std::size_t scalar_index = 0;
  auto scalar_list =
      scalars.valid() ? std::optional{scalars.as_list()} : std::nullopt;
  for (const char kind : layout) {
    switch (kind) {
    case 't':
    case 'u':
    case 'a':
    case 'C':
    case 'T':
    case 'U':
    case 'A':
    case 'P': {
      auto child = bundle[ts_index++];
      nb::object ts_obj;
      if (!py_make_ts_arg(kind, std::move(child), lease, ts_obj)) {
        return false;
      }
      call_args.append(ts_obj);
      if (kind == 'C' || kind == 'P') {
        // A context input is ALSO entered (python
        // context-manager protocol) around the call - the
        // value converts here because entering needs it.
        if (!context_values.has_value()) {
          context_values.emplace();
        }
        context_values->append(nb::cast<PyTimeSeries &>(ts_obj).value());
      }
      break;
    }
    case 's': {
      if (!scalar_list.has_value()) {
        throw std::logic_error("python node: missing scalars value");
      }
      call_args.append(
          value_to_py((*scalar_list)[scalar_index++].as_any().get()));
      break;
    }
    case 'S':
      if (state.local == nullptr) {
        throw std::logic_error("python node: local STATE is unavailable on a "
                               "recordable-state node");
      }
      call_args.append(py_state_namespace(*state.local));
      break;
    case 'Q': {
      if (state.local == nullptr || !scalar_list.has_value()) {
        throw std::logic_error("python node: typed STATE is unavailable");
      }
      nb::object factory =
          value_to_py((*scalar_list)[scalar_index++].as_any().get());
      call_args.append(py_typed_state(*state.local, factory));
      break;
    }
    case 'R':
      if (state.recordable == nullptr) {
        throw std::logic_error(
            "python node: RECORDABLE_STATE is unavailable on this node");
      }
      call_args.append(
          nb::cast(PyRecordableState{state.recordable->handle(), now, lease}));
      break;
    case 'o': {
      if (output == nullptr) {
        throw std::logic_error("_output injection requires a compute node");
      }
      call_args.append(
          nb::cast(PyOutput{output->handle(), now, scheduler, lease}));
      break;
    }
    case 'c':
      call_args.append(nb::cast(PyEvalClock{engine.evaluation_clock(), lease}));
      break;
    case 'd':
      call_args.append(nb::cast(PyScheduler{node.pointer(), lease}));
      break;
    case 'e':
      call_args.append(nb::cast(PyEvaluationEngineApi{engine, lease}));
      break;
    case 'g':
      call_args.append(runtime_global_state);
      break;
    case 'h': {
      GraphView graph = node.graph();
      call_args.append(nb::cast(PyTraits{TraitsView{graph.pointer()}, lease}));
      break;
    }
    case 'l':
      call_args.append(nb::cast(PyLogger{
          LoggerView{node.graph().logger(), node.pointer(), node.graph().logger_ops()}, lease}));
      break;
    case 'n':
      call_args.append(nb::cast(PyNode{node.pointer(), scheduler, lease}));
      break;
    default:
      throw std::logic_error("python node: unknown layout marker");
    }
  }
  return true;
}

[[nodiscard]] bool py_fast_compute_eligible(OperatorCallContext context) {
  const auto *config = context.scalar_as<Str>("config");
  const auto *start_enabled = context.scalar_as<Bool>("start_enabled");
  const auto *stop_enabled = context.scalar_as<Bool>("stop_enabled");
  if (config == nullptr || start_enabled == nullptr ||
      stop_enabled == nullptr || *start_enabled || *stop_enabled) {
    return false;
  }
  for (const char kind : parse_py_call_shape(*config).layout) {
    switch (kind) {
    case 't':
    case 'u':
    case 'T':
    case 'U':
    case 'a':
    case 'A':
    case 's':
      break;
    default:
      return false;
    }
  }
  return true;
}

[[nodiscard]] bool py_assemble_fast_args(const PyFastComputeCache &cache,
                                         std::string_view layout,
                                         const TSInputView &args,
                                         const ValueView &scalars,
                                         const PyTsLease &lease,
                                         nb::list &call_args) {
  auto bundle = args.as_bundle();
  std::size_t ts_index = 0;
  std::size_t scalar_index = 0;
  auto scalar_list =
      scalars.valid() ? std::optional{scalars.as_list()} : std::nullopt;
  for (const char kind : layout) {
    switch (kind) {
    case 't':
    case 'u':
    case 'T':
    case 'U':
    case 'a':
    case 'A': {
      nb::object ts_obj;
      if (!py_make_ts_arg(kind, cache.arg_at(args, bundle, ts_index++), lease,
                          ts_obj)) {
        return false;
      }
      call_args.append(ts_obj);
      break;
    }
    case 's': {
      if (!scalar_list.has_value()) {
        throw std::logic_error("fast python node: missing scalars value");
      }
      call_args.append(
          value_to_py((*scalar_list)[scalar_index++].as_any().get()));
      break;
    }
    default:
      throw std::logic_error("fast python node: unsupported layout marker");
    }
  }
  return true;
}

template <typename TState>
void py_assemble_lifecycle_args(std::string_view layout,
                                const ValueView &scalars, TState *state,
                                TSOutputView *recordable_state,
                                DateTime now,
                                NodeScheduler scheduler,
                                const nb::object &runtime_global_state,
                                EngineControlView engine,
                                const PyTsLease &lease, const NodeView &node,
                                nb::list &call_args,
                                const TSInputView *inputs = nullptr,
                                std::size_t scalar_offset = 0,
                                const TSOutputView *output = nullptr) {
  std::size_t scalar_index = scalar_offset;
  auto scalar_list =
      scalars.valid() ? std::optional{scalars.as_list()} : std::nullopt;
  for (const char kind : layout) {
    switch (kind) {
    case 'o': {
      // ``stop`` reads what the node last published. The view has no
      // mutators: a node publishes from eval alone.
      if (output == nullptr) {
        throw std::logic_error(
            "python lifecycle callback: _output requires a compute node's stop");
      }
      call_args.append(nb::cast(
          PyReadOnlyOutput{PyOutput{output->handle(), now, scheduler, lease}}));
      break;
    }
    case 'i': {
      if (inputs == nullptr || !scalar_list.has_value()) {
        throw std::logic_error(
            "python lifecycle callback: missing stop input bundle");
      }
      const auto index = static_cast<std::size_t>(
          (*scalar_list)[scalar_index++].as_any().get().checked_as<Int>());
      auto bundle = inputs->as_bundle();
      if (index >= bundle.size()) {
        throw std::out_of_range(
            "python lifecycle callback: stop input index is out of range");
      }
      nb::object ts_object;
      static_cast<void>(
          py_make_ts_arg('U', bundle[index], lease, ts_object));
      call_args.append(ts_object);
      break;
    }
    case 's':
      if (!scalar_list.has_value()) {
        throw std::logic_error(
            "python lifecycle callback: missing scalars value");
      }
      call_args.append(
          value_to_py((*scalar_list)[scalar_index++].as_any().get()));
      break;
    case 'S':
      if (state == nullptr) {
        throw std::logic_error(
            "python lifecycle callback: local STATE is unavailable");
      }
      call_args.append(py_state_namespace(*state));
      break;
    case 'Q': {
      if (state == nullptr || !scalar_list.has_value()) {
        throw std::logic_error(
            "python lifecycle callback: missing typed STATE factory");
      }
      nb::object factory =
          value_to_py((*scalar_list)[scalar_index++].as_any().get());
      call_args.append(py_typed_state(*state, factory));
      break;
    }
    case 'R':
      if (recordable_state == nullptr) {
        throw std::logic_error(
            "python lifecycle callback: RECORDABLE_STATE is unavailable");
      }
      call_args.append(nb::cast(PyRecordableState{
          recordable_state->handle(), now, lease}));
      break;
    case 'c':
      call_args.append(nb::cast(PyEvalClock{engine.evaluation_clock(), lease}));
      break;
    case 'd':
      call_args.append(nb::cast(PyScheduler{node.pointer(), lease}));
      break;
    case 'e':
      call_args.append(nb::cast(PyEvaluationEngineApi{engine, lease}));
      break;
    case 'g':
      call_args.append(runtime_global_state);
      break;
    case 'h': {
      GraphView graph = node.graph();
      call_args.append(nb::cast(PyTraits{TraitsView{graph.pointer()}, lease}));
      break;
    }
    case 'l':
      call_args.append(nb::cast(PyLogger{
          LoggerView{node.graph().logger(), node.pointer(), node.graph().logger_ops()}, lease}));
      break;
    case 'n':
      call_args.append(nb::cast(PyNode{node.pointer(), scheduler, lease}));
      break;
    default:
      throw std::logic_error(
          "python lifecycle callback: unsupported layout marker");
    }
  }
}

/** Peel the trailing keyword-called entries off ``call_args`` (python
    params after ``*args`` fill BY NAME). */
[[nodiscard]] std::optional<nb::dict>
py_peel_kwargs(nb::list &call_args,
               std::span<const std::string_view> kw_names) {
  if (kw_names.empty()) {
    return std::nullopt;
  }
  nb::dict kwargs;
  const std::size_t total = nb::len(call_args);
  if (total < kw_names.size()) {
    throw std::logic_error("python node: call shape shorter than its kw names");
  }
  const std::size_t first = total - kw_names.size();
  for (std::size_t index = 0; index < kw_names.size(); ++index) {
    kwargs[nb::str(std::string{kw_names[index]}.c_str())] =
        call_args[first + index];
  }
  nb::list positional;
  for (std::size_t index = 0; index < first; ++index) {
    positional.append(call_args[index]);
  }
  call_args = std::move(positional);
  return kwargs;
}

[[nodiscard]] nb::object py_invoke(const nb::object &fn,
                                   const nb::list &call_args,
                                   const std::optional<nb::dict> &call_kwargs) {
  if (call_kwargs.has_value()) {
    return fn(*nb::tuple(call_args), **call_kwargs.value());
  }
  switch (nb::len(call_args)) {
  case 0:
    return fn();
  case 1:
    return fn(call_args[0]);
  default:
    return fn(*nb::tuple(call_args));
  }
}

/** Give the recorded error to one context's ``__exit__``, as the handled
 *  exception (``sys.exc_info()``), so that an error raised there chains to it. */
void py_exit_context(const nb::object &context, const FirstExceptionRecorder &outcome) {
  if (!outcome.has_exception()) {
    context.attr("__exit__")(nb::none(), nb::none(), nb::none());
    return;
  }
  std::string message;
  nb::object value = fallback_on_exception(
      nb::object{},
      [&]() -> nb::object {
        try {
          outcome.rethrow_if_any();
        } catch (const nb::python_error &raised) {
          return nb::borrow(raised.value());
        }
        return {};
      },
      [&](const char *what) { message = what; });
  if (!value.is_valid()) {
    value = make_runtime_error(message.c_str(), {});
  }
  if (!value.is_valid()) {
    throw nb::python_error();
  }
  nb::object traceback = nb::steal(PyException_GetTraceback(value.ptr()));
  if (!traceback.is_valid()) {
    traceback = nb::none();
  }
  nb::object handled = nb::steal(PyErr_GetHandledException());
  PyErr_SetHandledException(value.ptr());
  auto restore = make_scope_exit(
      [&]() noexcept { PyErr_SetHandledException(handled.ptr()); });
  context.attr("__exit__")(value.type(), value, traceback);
}

/** Run ``body`` inside the context values from ``index`` on, as nested Python
 *  ``with`` statements do: each ``__exit__`` receives the error in flight, and
 *  an error it raises replaces that one for the contexts outside it. Unlike
 *  ``with``, a true return does not suppress the error (hgraph#2331). */
template <typename Body>
void py_with_contexts(const std::optional<nb::list> &context_values,
                      const Body &body, std::size_t index = 0) {
  if (!context_values.has_value() || index == nb::len(*context_values)) {
    body();
    return;
  }
  nb::object context = (*context_values)[index];
  if (!nb::hasattr(context, "__enter__")) {
    py_with_contexts(context_values, body, index + 1);
    return;
  }
  context.attr("__enter__")();
  FirstExceptionRecorder outcome;
  outcome.capture([&] { py_with_contexts(context_values, body, index + 1); });
  py_exit_context(context, outcome);
  outcome.rethrow_if_any();
}

[[nodiscard]] nb::object
py_call_with_contexts(const nb::object &fn, nb::list &call_args,
                      const std::optional<nb::list> &context_values,
                      std::optional<nb::dict> call_kwargs = std::nullopt) {
  nb::object result;
  py_with_contexts(context_values,
                   [&] { result = py_invoke(fn, call_args, call_kwargs); });
  return result;
}

void py_call_lifecycle(const PyNodeRef &fn, bool enabled,
                       std::string_view config, const ValueView &scalars,
                       State<PyStateRef> &state, NodeScheduler scheduler,
                       GlobalStateView global_state, EngineControlView engine,
                       const NodeView &node,
                       const TSInputView *inputs = nullptr,
                       const TSOutputView *output = nullptr) {
  if (!enabled) {
    return;
  }
  const PyCallShape shape = parse_py_call_shape(config);
  translate_python_error([&] {
    nb::list call_args;
    auto lease = py_ts_lease_for_node(state);
    auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
    nb::object runtime_state =
        py_runtime_global_state_for_call(shape.layout, global_state, lease,
                                         state.get().call_lease);
    py_assemble_lifecycle_args(shape.layout, scalars, &state, nullptr,
                               engine.evaluation_clock().evaluation_time(),
                               scheduler, runtime_state, engine, lease, node,
                               call_args, inputs, 0, output);
    auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
    (void)py_call_with_contexts(fn.record->fn, call_args, std::nullopt,
                                std::move(call_kwargs));
    invalid.release();
    lease.invalidate();
  });
}

struct py_compute_node {
  static WiringInputActivityOps wiring_input_activity() noexcept {
    return {&py_wiring_input_is_active};
  }
  static constexpr auto name = "__py_compute";
  static constexpr std::string_view implementation_label =
      "hgraph.python.compute";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;
  static const NodeCheckpointOps &checkpoint_ops() noexcept {
    return py_managed_checkpoint_ops();
  }
  using signature_args = std::tuple<
      In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>,
      Scalar<"fn", PyNodeRef>, Scalar<"config", Str>,
      Scalar<"scalars", ScalarVar<"SV">>, Scalar<"start_fn", PyNodeRef>,
      Scalar<"start_enabled", Bool>, Scalar<"start_config", Str>,
      Scalar<"start_scalars", ScalarVar<"SSV">>, Scalar<"stop_fn", PyNodeRef>,
      Scalar<"stop_enabled", Bool>, Scalar<"stop_config", Str>,
      Scalar<"stop_scalars", ScalarVar<"XSV">>, State<PyStateRef>,
      NodeScheduler, DateTime, GlobalStateView, EngineControlView, NodeView,
      Out<TsVar<"O">>>;

  static bool requires_(const ResolutionMap &, OperatorCallContext context) {
    return !py_fast_compute_eligible(context);
  }

  static void
  start(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
            args,
        Scalar<"config", Str> eval_config, Scalar<"start_fn", PyNodeRef> fn,
        Scalar<"start_enabled", Bool> enabled,
        Scalar<"start_config", Str> config,
        Scalar<"start_scalars", ScalarVar<"SSV">> scalars,
        State<PyStateRef> state, NodeScheduler scheduler,
        SingleShotScheduler initial_sample, GlobalStateView global_state,
        EngineControlView engine, NodeView node) {
    const auto layout = parse_py_call_shape(eval_config.value()).layout;
    // A node whose own start fails is not stopped, so it cleans up here.
    auto rollback = UnwindCleanupGuard([&] {
      py_clear_input_activity(layout, args.base());
      py_release_state(state);
    });
    py_apply_input_activity(layout, args.base());
    py_schedule_initial_reference_sample(layout, args.base(), initial_sample);
    py_call_lifecycle(fn.value(), enabled.value(), config.value(),
                      scalars.value(), state, scheduler, global_state, engine,
                      node);
  }

  static void
  eval(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
           args,
       Scalar<"fn", PyNodeRef> fn, Scalar<"config", Str> config,
       Scalar<"scalars", ScalarVar<"SV">> scalars, State<PyStateRef> state,
       NodeScheduler scheduler, DateTime now, GlobalStateView global_state,
       EngineControlView engine, NodeView node, Out<TsVar<"O">> out) {
    const PyCallShape shape = parse_py_call_shape(config.value());
    translate_python_error([&] {
      nb::list call_args;
      std::optional<nb::list> context_values;
      auto lease = py_ts_lease_for_node(state);
      auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
      const auto &out_view = static_cast<const TSOutputView &>(out);
      nb::object runtime_state =
          py_runtime_global_state_for_call(shape.layout, global_state, lease,
                                           state.get().call_lease);
      if (!py_assemble_args(shape.layout, args.base(), scalars.value(),
                            PyInvocationState{.local = &state}, scheduler, now,
                            call_args, context_values, lease, runtime_state,
                            engine, node, &out_view)) {
        return;
      }
      auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
      // The result is applied inside the contexts: they must not see success
      // when the output refuses it.
      py_with_contexts(context_values, [&] {
        apply_py_result(py_invoke(fn.value().record->fn, call_args, call_kwargs), out);
      });
      invalid.release();
      lease.invalidate();
    });
  }

  static void
  stop(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
           args,
       Scalar<"config", Str> eval_config, Scalar<"stop_fn", PyNodeRef> fn,
       Scalar<"stop_enabled", Bool> enabled, Scalar<"stop_config", Str> config,
       Scalar<"stop_scalars", ScalarVar<"XSV">> scalars,
       State<PyStateRef> state, NodeScheduler scheduler,
       GlobalStateView global_state, EngineControlView engine, NodeView node,
       Out<TsVar<"O">> out) {
    auto cleanup = UnwindCleanupGuard([&] {
      py_clear_input_activity(
          parse_py_call_shape(eval_config.value()).layout, args.base());
      py_release_state(state);
    });
    const auto input_view = args.base().borrowed_ref();
    const auto &out_view = static_cast<const TSOutputView &>(out);
    py_call_lifecycle(fn.value(), enabled.value(), config.value(),
                      scalars.value(), state, scheduler, global_state, engine,
                      node, &input_view, &out_view);
    cleanup.release();
    py_clear_input_activity(parse_py_call_shape(eval_config.value()).layout,
                            args.base());
    py_release_state(state);
  }
};

struct py_fast_compute_node {
  static WiringInputActivityOps wiring_input_activity() noexcept {
    return {&py_wiring_input_is_active};
  }
  static constexpr auto name = "__py_compute";
  static constexpr std::string_view implementation_label =
      "hgraph.python.compute.fast";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;
  static const NodeCheckpointOps &checkpoint_ops() noexcept {
    return py_managed_checkpoint_ops();
  }
  using signature_args = std::tuple<
      In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>,
      Scalar<"fn", PyNodeRef>, Scalar<"config", Str>,
      Scalar<"scalars", ScalarVar<"SV">>, Scalar<"start_fn", PyNodeRef>,
      Scalar<"start_enabled", Bool>, Scalar<"start_config", Str>,
      Scalar<"start_scalars", ScalarVar<"SSV">>, Scalar<"stop_fn", PyNodeRef>,
      Scalar<"stop_enabled", Bool>, Scalar<"stop_config", Str>,
      Scalar<"stop_scalars", ScalarVar<"XSV">>, State<PyFastComputeStateRef>,
      PyOwnerSchedulerSupport, Out<TsVar<"O">>>;

  static bool requires_(const ResolutionMap &, OperatorCallContext context) {
    return py_fast_compute_eligible(context);
  }

  static void
  start(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
            args,
        Scalar<"fn", PyNodeRef> fn, Scalar<"config", Str> config,
        Scalar<"scalars", ScalarVar<"SV">> scalars,
        State<PyFastComputeStateRef> state, SingleShotScheduler initial_sample,
        Out<TsVar<"O">> out) {
    PyCallShape shape = parse_py_call_shape(config.value());
    py_apply_input_activity(shape.layout, args.base());
    py_schedule_initial_reference_sample(shape.layout, args.base(),
                                         initial_sample);

    const bool direct =
        shape.kw_names.empty() && shape.layout.size() == 1 &&
        (shape.layout.front() == 't' || shape.layout.front() == 'u' ||
         shape.layout.front() == 'T' || shape.layout.front() == 'U' ||
         shape.layout.front() == 'a' || shape.layout.front() == 'A');
    TSInputView cached_input = args.base().borrowed_ref();
    // Acquire the level-2 prepared routes (issue #203): the args root is
    // owned child-carrying storage, so each ts-arg slot's route is stable
    // for the node's lifetime and the retained/per-tick views built from it
    // resolve reads through the trie handle.
    std::vector<hgraph::detail::PreparedInputSlotRoute> arg_routes;
    if (detail::has_input_children(cached_input.data_view())) {
      std::size_t ts_count = 0;
      for (const char kind : shape.layout) {
        if (kind != 's') { ++ts_count; }
      }
      arg_routes.reserve(ts_count);
      for (std::size_t slot = 0; slot < ts_count; ++slot) {
        arg_routes.push_back(cached_input.prepare_child_route(slot));
      }
    }
    if (direct) {
      auto bundle = cached_input.as_bundle();
      cached_input = !arg_routes.empty() && arg_routes[0].ready()
                         ? cached_input.child_from_prepared(arg_routes[0])
                         : bundle[0];
    }
    auto cache = std::make_unique<PyFastComputeCache>(
        fn.value().record, std::move(shape), std::move(cached_input),
        scalars.value(), out.handle());
    cache->arg_routes = std::move(arg_routes);
    state.set(PyFastComputeStateRef{cache.get()});
    static_cast<void>(cache.release());
  }

  static void eval(State<PyFastComputeStateRef> state,
                   PyOwnerSchedulerSupport, DateTime now,
                   Out<TsVar<"O">> out) {
    PyFastComputeCache *cache = state.get().cache;
    if (cache == nullptr) {
      throw std::logic_error("fast python node has no runtime cache");
    }

    translate_python_error([&] {
      PyTsLease &lease = cache->call_lease;
      lease.generation = ++lease.guard->generation;
      auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
      nb::object result;
      if (cache->direct()) {
        nb::object ts_obj;
        if (!py_make_direct_ts_arg(*cache, now, lease, ts_obj)) {
          return;
        }
        result = cache->record->fn(ts_obj);
      } else if (cache->direct_pair()) {
        TSInputView input = cache->input.borrowed_ref(now);
        auto bundle = input.as_bundle();
        nb::object lhs;
        nb::object rhs;
        if (!py_make_cached_pair_ts_arg(*cache, 0, cache->shape.layout[0],
                                        cache->arg_at(input, bundle, 0),
                                        lease, lhs) ||
            !py_make_cached_pair_ts_arg(*cache, 1, cache->shape.layout[1],
                                        cache->arg_at(input, bundle, 1),
                                        lease, rhs)) {
          return;
        }
        result = cache->record->fn(lhs, rhs);
      } else {
        TSInputView input = cache->input.borrowed_ref(now);
        nb::list call_args;
        if (!py_assemble_fast_args(*cache, cache->shape.layout, input,
                                   cache->scalars, lease, call_args)) {
          return;
        }
        auto call_kwargs = py_peel_kwargs(call_args, cache->shape.kw_names);
        result = py_invoke(cache->record->fn, call_args,
                           std::move(call_kwargs));
      }

      // The frame's Out carries the prepared output route (stage 6), so a
      // scalar result can be stored without re-deriving the output view.
      apply_py_result(result, out);
      invalid.release();
      lease.invalidate();
    });
  }

  static void
  stop(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
           args,
       Scalar<"config", Str> config, State<PyFastComputeStateRef> state) {
    std::unique_ptr<PyFastComputeCache> cache{state.get().cache};
    state.set(PyFastComputeStateRef{});
    if (cache != nullptr && cache->input_object != nullptr) {
      nb::handle(cache->input_object).dec_ref();
      cache->input_object = nullptr;
      cache->input_wrapper = nullptr;
    }
    if (cache != nullptr) {
      cache->call_lease.guard->alive = false;
      for (std::size_t slot = 0; slot < cache->pair_objects.size(); ++slot) {
        if (cache->pair_objects[slot] == nullptr) {
          continue;
        }
        nb::handle(cache->pair_objects[slot]).dec_ref();
        cache->pair_objects[slot] = nullptr;
        cache->pair_wrappers[slot] = nullptr;
      }
    }
    py_clear_input_activity(parse_py_call_shape(config.value()).layout,
                            args.base());
  }
};

struct py_compute_recordable_node {
  static WiringInputActivityOps wiring_input_activity() noexcept {
    return {&py_wiring_input_is_active};
  }
  static constexpr auto name = "__py_compute_recordable";
  static constexpr std::string_view implementation_label =
      "hgraph.python.compute_recordable";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;
  static const NodeCheckpointOps &checkpoint_ops() noexcept {
    return py_managed_checkpoint_ops();
  }
  using signature_args = std::tuple<
      In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>,
      Scalar<"fn", PyNodeRef>, Scalar<"config", Str>,
      Scalar<"scalars", ScalarVar<"SV">>,
      Scalar<"recordable_state_schema", TypeCarrier>,
      Scalar<"start_fn", PyNodeRef>, Scalar<"start_enabled", Bool>,
      Scalar<"start_config", Str>, Scalar<"start_scalars", ScalarVar<"SSV">>,
      Scalar<"stop_fn", PyNodeRef>, Scalar<"stop_enabled", Bool>,
      Scalar<"stop_config", Str>, Scalar<"stop_scalars", ScalarVar<"XSV">>,
      State<PyStateRef>, RecordableState<TsVar<"RS">>, NodeScheduler, DateTime, GlobalStateView,
      EngineControlView, NodeView, Out<TsVar<"O">>>;

  static void resolve_default_types(ResolutionMap &resolution,
                                    OperatorCallContext context) {
    const auto *schema =
        context.scalar_as<TypeCarrier>("recordable_state_schema");
    if (schema == nullptr || schema->ts() == nullptr) {
      throw std::invalid_argument(
          "python recordable-state node requires a concrete state schema");
    }
    resolution.bind_ts("RS", schema->ts());
  }

  static void
  start(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
            args,
        Scalar<"config", Str> eval_config,
        Scalar<"start_fn", PyNodeRef> fn,
        Scalar<"start_enabled", Bool> enabled,
        Scalar<"start_config", Str> config,
        Scalar<"start_scalars", ScalarVar<"SSV">> scalars,
        State<PyStateRef> cache, RecordableState<TsVar<"RS">> state, NodeScheduler scheduler,
        SingleShotScheduler initial_sample, GlobalStateView global_state,
        EngineControlView engine, NodeView node) {
    auto rollback = UnwindCleanupGuard([&] {
      py_clear_input_activity(parse_py_call_shape(eval_config.value()).layout, args.base());
      py_release_state(cache);
    });
    const auto layout = parse_py_call_shape(eval_config.value()).layout;
    py_apply_input_activity(layout, args.base());
    py_schedule_initial_reference_sample(layout, args.base(), initial_sample);
    if (!enabled.value()) {
      rollback.release();
      return;
    }
    const PyCallShape shape = parse_py_call_shape(config.value());
    translate_python_error([&] {
      nb::list call_args;
      auto lease = py_ts_lease_for_node(cache);
      auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
      TSOutputView state_view =
          static_cast<const TSOutputView &>(state).borrowed_ref();
      nb::object runtime_state =
          py_runtime_global_state_for_call(shape.layout, global_state, lease,
                                           cache.get().call_lease);
      py_assemble_lifecycle_args(
          shape.layout, scalars.value(),
          &cache, &state_view,
          state.evaluation_time(), scheduler, runtime_state, engine, lease,
          node, call_args);
      auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
      (void)py_call_with_contexts(fn.value().record->fn, call_args,
                                  std::nullopt, std::move(call_kwargs));
      invalid.release();
      lease.invalidate();
    });
    rollback.release();
  }

  static void
  eval(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
           args,
       Scalar<"fn", PyNodeRef> fn, Scalar<"config", Str> config,
       Scalar<"scalars", ScalarVar<"SV">> scalars,
       State<PyStateRef> cache, RecordableState<TsVar<"RS">> state, NodeScheduler scheduler,
       DateTime now, GlobalStateView global_state, EngineControlView engine,
       NodeView node, Out<TsVar<"O">> out) {
    const PyCallShape shape = parse_py_call_shape(config.value());
    translate_python_error([&] {
      nb::list call_args;
      std::optional<nb::list> context_values;
      auto lease = py_ts_lease_for_node(cache);
      auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
      const auto &out_view = static_cast<const TSOutputView &>(out);
      TSOutputView state_view =
          static_cast<const TSOutputView &>(state).borrowed_ref();
      nb::object runtime_state =
          py_runtime_global_state_for_call(shape.layout, global_state, lease,
                                           cache.get().call_lease);
      if (!py_assemble_args(shape.layout, args.base(), scalars.value(),
                            PyInvocationState{.local = &cache, .recordable = &state_view},
                            scheduler, now, call_args, context_values, lease,
                            runtime_state, engine, node, &out_view)) {
        return;
      }
      auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
      // The result is applied inside the contexts: they must not see success
      // when the output refuses it.
      py_with_contexts(context_values, [&] {
        apply_py_result(py_invoke(fn.value().record->fn, call_args, call_kwargs), out);
      });
      invalid.release();
      lease.invalidate();
    });
  }

  static void
  stop(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
           args,
       Scalar<"config", Str> eval_config,
       Scalar<"stop_fn", PyNodeRef> fn,
       Scalar<"stop_enabled", Bool> enabled,
       Scalar<"stop_config", Str> config,
       Scalar<"stop_scalars", ScalarVar<"XSV">> scalars,
       State<PyStateRef> cache, RecordableState<TsVar<"RS">> state, NodeScheduler scheduler,
       GlobalStateView global_state, EngineControlView engine, NodeView node,
       Out<TsVar<"O">> out) {
    auto cleanup = UnwindCleanupGuard([&] {
      py_clear_input_activity(
          parse_py_call_shape(eval_config.value()).layout, args.base());
      py_release_state(cache);
    });
    if (!enabled.value()) {
      cleanup.complete();
      return;
    }
    const auto &out_view = static_cast<const TSOutputView &>(out);
    const PyCallShape shape = parse_py_call_shape(config.value());
    translate_python_error([&] {
      nb::list call_args;
      auto lease = py_ts_lease_for_node(cache);
      auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
      TSOutputView state_view =
          static_cast<const TSOutputView &>(state).borrowed_ref();
      nb::object runtime_state =
          py_runtime_global_state_for_call(shape.layout, global_state, lease,
                                           cache.get().call_lease);
      py_assemble_lifecycle_args(
          shape.layout, scalars.value(),
          &cache, &state_view,
          state.evaluation_time(), scheduler, runtime_state, engine, lease,
          node, call_args, &args.base(), 0, &out_view);
      auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
      (void)py_call_with_contexts(fn.value().record->fn, call_args,
                                  std::nullopt, std::move(call_kwargs));
      invalid.release();
      lease.invalidate();
    });
    cleanup.complete();
  }
};

struct py_sink_node {
  static WiringInputActivityOps wiring_input_activity() noexcept {
    return {&py_wiring_input_is_active};
  }
  static constexpr auto name = "__py_sink";
  static constexpr std::string_view implementation_label = "hgraph.python.sink";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;
  using signature_args = std::tuple<
      In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>,
      Scalar<"fn", PyNodeRef>, Scalar<"config", Str>,
      Scalar<"scalars", ScalarVar<"SV">>, Scalar<"start_fn", PyNodeRef>,
      Scalar<"start_enabled", Bool>, Scalar<"start_config", Str>,
      Scalar<"start_scalars", ScalarVar<"SSV">>, Scalar<"stop_fn", PyNodeRef>,
      Scalar<"stop_enabled", Bool>, Scalar<"stop_config", Str>,
      Scalar<"stop_scalars", ScalarVar<"XSV">>, State<PyStateRef>,
      NodeScheduler, DateTime, GlobalStateView, EngineControlView, NodeView>;

  static void
  start(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
            args,
        Scalar<"config", Str> eval_config, Scalar<"start_fn", PyNodeRef> fn,
        Scalar<"start_enabled", Bool> enabled,
        Scalar<"start_config", Str> config,
        Scalar<"start_scalars", ScalarVar<"SSV">> scalars,
        State<PyStateRef> state, NodeScheduler scheduler,
        SingleShotScheduler initial_sample, GlobalStateView global_state,
        EngineControlView engine, NodeView node) {
    const auto layout = parse_py_call_shape(eval_config.value()).layout;
    // A node whose own start fails is not stopped, so it cleans up here.
    auto rollback = UnwindCleanupGuard([&] {
      py_clear_input_activity(layout, args.base());
      py_release_state(state);
    });
    py_apply_input_activity(layout, args.base());
    py_schedule_initial_reference_sample(layout, args.base(), initial_sample);
    py_call_lifecycle(fn.value(), enabled.value(), config.value(),
                      scalars.value(), state, scheduler, global_state, engine,
                      node);
  }

  static void
  eval(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
           args,
       Scalar<"fn", PyNodeRef> fn, Scalar<"config", Str> config,
       Scalar<"scalars", ScalarVar<"SV">> scalars, State<PyStateRef> state,
       NodeScheduler scheduler, DateTime now, GlobalStateView global_state,
       EngineControlView engine, NodeView node) {
    const PyCallShape shape = parse_py_call_shape(config.value());
    translate_python_error([&] {
      nb::list call_args;
      std::optional<nb::list> context_values;
      auto lease = py_ts_lease_for_node(state);
      auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
      nb::object runtime_state =
          py_runtime_global_state_for_call(shape.layout, global_state, lease,
                                           state.get().call_lease);
      if (!py_assemble_args(shape.layout, args.base(), scalars.value(),
                            PyInvocationState{.local = &state}, scheduler, now,
                            call_args, context_values, lease, runtime_state,
                            engine, node)) {
        return;
      }
      auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
      (void)py_call_with_contexts(fn.value().record->fn, call_args,
                                  context_values,
                                  std::move(call_kwargs));
      invalid.release();
      lease.invalidate();
    });
  }

  static void
  stop(In<"args", TsVar<"A">, InputValidity::Unchecked, InputActivity::Passive>
           args,
       Scalar<"config", Str> eval_config, Scalar<"stop_fn", PyNodeRef> fn,
       Scalar<"stop_enabled", Bool> enabled, Scalar<"stop_config", Str> config,
       Scalar<"stop_scalars", ScalarVar<"XSV">> scalars,
       State<PyStateRef> state, NodeScheduler scheduler,
       GlobalStateView global_state, EngineControlView engine, NodeView node) {
    auto cleanup = UnwindCleanupGuard([&] {
      py_clear_input_activity(
          parse_py_call_shape(eval_config.value()).layout, args.base());
      py_release_state(state);
    });
    const auto input_view = args.base().borrowed_ref();
    py_call_lifecycle(fn.value(), enabled.value(), config.value(),
                      scalars.value(), state, scheduler, global_state, engine,
                      node, &input_view);
    cleanup.release();
    py_clear_input_activity(parse_py_call_shape(eval_config.value()).layout,
                            args.base());
    py_release_state(state);
  }
};

/** Heap iterator state (pointer-in-State, the frame-backend pattern). */
struct PyGenHandle {
  nb::object iterator;
  nb::object pending; ///< the value yielded for the SCHEDULED time
  std::optional<DateTime> last_time{};
  bool exhausted{false};
  PyTsLease lease{};
  PyStateRef local_state{};
  /// The last ``timedelta`` object this generator yielded and its converted
  /// value. Generators overwhelmingly yield the same module-level delta
  /// (``MIN_TD``) every tick; holding a reference keeps the identity check
  /// sound (the object cannot be freed and its address reused) and a hit
  /// skips the stable-ABI attribute unpacking entirely. Only an EXACT
  /// ``datetime.timedelta`` is cached: it is immutable, so identity implies
  /// an identical value. The caster also accepts subclasses, which may
  /// expose ``days`` / ``seconds`` / ``microseconds`` as properties over
  /// mutable instance state, so those are converted on every yield.
  nb::object cached_delta_object;
  TimeDelta cached_delta{};
};

struct PyGenStateRef {
  PyGenHandle *handle{nullptr};
  friend bool operator==(const PyGenStateRef &,
                         const PyGenStateRef &) noexcept = default;
};

/** True for an exact ``datetime.timedelta`` (never a subclass). The type
    cache is populated by the timedelta cast that precedes every call; while
    it is unset the comparison is false and nothing is cached. */
inline bool is_exact_timedelta(nb::handle object) noexcept {
  return Py_TYPE(object.ptr()) ==
         reinterpret_cast<PyTypeObject *>(nb::detail::datetime_types.timedelta.ptr());
}

/** Schedule the first current or future yield, validating skipped times too. */
template <typename Scheduler>
void py_gen_advance(PyGenHandle &handle, Scheduler &sched) {
  const auto now = sched.now();
  for (;;) {
    nb::object next = nb::steal(PyIter_Next(handle.iterator.ptr()));
    if (!next.is_valid()) {
      if (PyErr_Occurred() != nullptr) {
        throw nb::python_error();
      }
      handle.exhausted = true;
      handle.pending = nb::object{};
      return;
    }
    auto pair = nb::cast<nb::tuple>(next);
    if (nb::len(pair) != 2) {
      throw nb::value_error(
          "a Python generator must yield (datetime, value) pairs");
    }
    DateTime when;
    nb::object time_object = pair[0];
    if (handle.cached_delta_object.is_valid() &&
        time_object.is(handle.cached_delta_object)) {
      when = now + handle.cached_delta;
    } else if (!nb::try_cast<DateTime>(time_object, when)) {
      TimeDelta delay;
      if (!nb::try_cast<TimeDelta>(time_object, delay)) {
        throw nb::type_error(
            "a Python generator time must be a datetime or timedelta");
      }
      when = now + delay;
      if (is_exact_timedelta(time_object)) {
        handle.cached_delta_object = std::move(time_object);
        handle.cached_delta = delay;
      }
    }
    if (handle.last_time.has_value() && when <= *handle.last_time) {
      throw std::invalid_argument(
          "Python generator output times must be strictly increasing");
    }
    handle.last_time = when;
    if (when < now) {
      continue;
    }
    handle.pending = nb::object(pair[1]);
    sched.schedule(when);
    return;
  }
}

struct py_generator_node {
  static constexpr auto name = "__py_generator";
  static constexpr std::string_view implementation_label =
      "hgraph.python.generator";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;
  // The node contract (scalar schema, state, output) is declared here so the
  // per-tick ``eval`` can take only what it reads. Every declared hook
  // parameter is materialised per call by the invocation frame; the seven
  // lifecycle scalars cost a scalar-bundle projection each on every tick when
  // ``eval`` listed them (RFC 0008 frame; bake-off profile 2026-10-07).
  using signature_args =
      std::tuple<Scalar<"fn", PyNodeRef>, Scalar<"config", Str>,
                 Scalar<"scalars", ScalarVar<"SV">>, Scalar<"stop_fn", PyNodeRef>,
                 Scalar<"stop_enabled", Bool>, Scalar<"stop_config", Str>,
                 Scalar<"stop_scalars", ScalarVar<"XSV">>, State<PyGenStateRef>,
                 NodeScheduler, Out<TsVar<"O">>>;

  static void start(Scalar<"fn", PyNodeRef> fn, Scalar<"config", Str> config,
                    Scalar<"scalars", ScalarVar<"SV">> scalars,
                    State<PyGenStateRef> state, NodeScheduler sched,
                    GlobalStateView global_state, EngineControlView engine,
                    NodeView node) {
    translate_python_error([&] {
      auto handle = std::make_unique<PyGenHandle>();
      auto guard = std::make_shared<PyTsGuard>();
      handle->lease = PyTsLease{
          .guard = guard,
          .generation = ++guard->generation,
          .owns_guard_lifetime = true,
      };
      // No stop follows a failed start: release what the call created.
      auto rollback = UnwindCleanupGuard([&] {
        handle->iterator = nb::object{};
        handle->pending = nb::object{};
        handle->lease.invalidate();
        py_release_state(handle->local_state);
      });
      const auto shape = parse_py_call_shape(config.value());
      nb::list call_args;
      nb::object runtime_state =
          py_runtime_global_state_for_call(shape.layout, global_state,
                                           handle->lease);
      py_assemble_lifecycle_args(
          shape.layout, scalars.value(), &handle->local_state, nullptr,
          engine.evaluation_clock().evaluation_time(), sched, runtime_state,
          engine, handle->lease, node, call_args);
      auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
      nb::object iterable =
          py_call_with_contexts(fn.value().record->fn, call_args, std::nullopt,
                                std::move(call_kwargs));
      handle->iterator = nb::steal(PyObject_GetIter(iterable.ptr()));
      if (!handle->iterator.is_valid()) {
        throw nb::python_error();
      }
      py_gen_advance(*handle, sched);
      state.set(
          PyGenStateRef{handle.release()}); // owned by node State until stop
      rollback.release();
    });
  }

  static void eval(State<PyGenStateRef> state, NodeScheduler sched,
                   Out<TsVar<"O">> out) {
    translate_python_error([&] {
      PyGenHandle *handle = state.get().handle;
      if (handle == nullptr || handle->exhausted) {
        return;
      }
      // SCHEDULER and NODE arguments share this node's scheduler, so a wake
      // may come before the pending value is due. Its own wake stays booked.
      if (sched.now() < *handle->last_time) {
        return;
      }
      apply_py_result(handle->pending, out);
      py_gen_advance(*handle, sched);
    });
  }

  static void stop(State<PyGenStateRef> state,
                   Scalar<"stop_fn", PyNodeRef> fn,
                   Scalar<"stop_enabled", Bool> enabled,
                   Scalar<"stop_config", Str> config,
                   Scalar<"stop_scalars", ScalarVar<"XSV">> scalars,
                   NodeScheduler scheduler, GlobalStateView global_state,
                   EngineControlView engine, NodeView node) {
    std::unique_ptr<PyGenHandle> handle{state.get().handle};
    state.set(PyGenStateRef{});
    if (handle != nullptr) {
      auto release = UnwindCleanupGuard([&] {
        handle->iterator = nb::object{};
        handle->pending = nb::object{};
        handle->lease.invalidate();
        py_release_state(handle->local_state);
      });
      if (enabled.value()) {
        translate_python_error([&] {
          const PyCallShape shape = parse_py_call_shape(config.value());
          nb::list call_args;
          nb::object runtime_state = py_runtime_global_state_for_call(
              shape.layout, global_state, handle->lease);
          py_assemble_lifecycle_args(
              shape.layout, scalars.value(), &handle->local_state,
              static_cast<TSOutputView *>(nullptr),
              engine.evaluation_clock().evaluation_time(), scheduler,
              runtime_state, engine, handle->lease, node, call_args);
          auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
          (void)py_call_with_contexts(fn.value().record->fn, call_args,
                                      std::nullopt, std::move(call_kwargs));
        });
      }
      release.release();
      handle->iterator = nb::object{};
      handle->pending = nb::object{};
      handle->lease.invalidate();
      py_release_state(handle->local_state);
    }
  }
};

struct op_py_compute
    : Operator<"__py_compute", In<"args", TsVar<"A">>, Scalar<"fn", PyNodeRef>,
               Scalar<"config", Str>, Scalar<"scalars", ScalarVar<"SV">>,
               Scalar<"start_fn", PyNodeRef>, Scalar<"start_enabled", Bool>,
               Scalar<"start_config", Str>,
               Scalar<"start_scalars", ScalarVar<"SSV">>,
               Scalar<"stop_fn", PyNodeRef>, Scalar<"stop_enabled", Bool>,
               Scalar<"stop_config", Str>,
               Scalar<"stop_scalars", ScalarVar<"XSV">>, Out<TsVar<"O">>> {};
struct op_py_compute_recordable
    : Operator<"__py_compute_recordable", In<"args", TsVar<"A">>,
               Scalar<"fn", PyNodeRef>, Scalar<"config", Str>,
               Scalar<"scalars", ScalarVar<"SV">>,
               Scalar<"recordable_state_schema", TypeCarrier>,
               Scalar<"start_fn", PyNodeRef>, Scalar<"start_enabled", Bool>,
               Scalar<"start_config", Str>,
               Scalar<"start_scalars", ScalarVar<"SSV">>,
               Scalar<"stop_fn", PyNodeRef>, Scalar<"stop_enabled", Bool>,
               Scalar<"stop_config", Str>,
               Scalar<"stop_scalars", ScalarVar<"XSV">>, Out<TsVar<"O">>> {};
struct op_py_sink
    : Operator<"__py_sink", In<"args", TsVar<"A">>, Scalar<"fn", PyNodeRef>,
               Scalar<"config", Str>, Scalar<"scalars", ScalarVar<"SV">>,
               Scalar<"start_fn", PyNodeRef>, Scalar<"start_enabled", Bool>,
               Scalar<"start_config", Str>,
               Scalar<"start_scalars", ScalarVar<"SSV">>,
               Scalar<"stop_fn", PyNodeRef>, Scalar<"stop_enabled", Bool>,
               Scalar<"stop_config", Str>,
               Scalar<"stop_scalars", ScalarVar<"XSV">>> {};
struct op_py_generator
    : Operator<"__py_generator", Scalar<"fn", PyNodeRef>, Scalar<"config", Str>,
               Scalar<"scalars", ScalarVar<"SV">>,
               Scalar<"stop_fn", PyNodeRef>, Scalar<"stop_enabled", Bool>,
               Scalar<"stop_config", Str>,
               Scalar<"stop_scalars", ScalarVar<"XSV">>, Out<TsVar<"O">>> {};
struct harness_replay {
  static constexpr auto name = "__harness_replay";
  static constexpr bool replays_output_events = stdlib::replay_impl::replays_output_events;
  static constexpr bool schedule_on_start = true;

  // The eval_node harness always replays a seeded plain-key (dense) buffer;
  // the empty recordable_id selects the unified replay's dense path.
  static auto defaults() { return std::tuple{arg<"recordable_id">(Str{""})}; }

  static void start(Scalar<"key", std::string> key, Scalar<"recordable_id", Str> recordable_id, TraitsView traits,
                    GlobalStateView gs, State<stdlib::record_replay_memory_detail::ReplayCursorState> cursor,
                    Out<TsVar<"S">> out) {
      stdlib::replay_impl::start(std::move(key), TypeArg<"tp", TsVar<"S">, AutoResolve>{}, std::move(recordable_id),
                                 Scalar<"model", Str>{Str{}}, std::move(traits), std::move(gs), std::move(cursor), std::move(out));
  }

  static void eval(Scalar<"key", std::string> key,
                   Scalar<"recordable_id", Str> recordable_id,
                   TraitsView traits, GlobalStateView gs, NodeScheduler sched,
                   State<stdlib::record_replay_memory_detail::ReplayCursorState> cursor,
                   DateTime now, Out<TsVar<"S">> out) {
    // The harness never selects a backend: it is the dense in-memory path by
    // construction, so it forwards an empty model ("use the graph's").
    stdlib::replay_impl::eval(
        std::move(key), TypeArg<"tp", TsVar<"S">, AutoResolve>{}, std::move(recordable_id),
        Scalar<"model", Str>{Str{}}, std::move(traits), std::move(gs), std::move(sched),
        std::move(cursor), now, std::move(out));
  }
};

struct harness_record {
  static constexpr auto name = "__harness_record";

  static auto defaults() { return std::tuple{arg<"sparse">(Bool{false})}; }

  static void start(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                    Scalar<"key", std::string> key,
                    Scalar<"sparse", Bool> sparse, GlobalStateView gs,
                    State<stdlib::ResolvedBindings> bindings) {
    stdlib::dense_record_impl::start(std::move(ts), std::move(key), std::move(sparse),
                                     Scalar<"model", Str>{Str{}}, std::move(gs),
                                     std::move(bindings));
  }

  static void eval(In<"ts", TsVar<"S">, InputValidity::Unchecked> ts,
                   Scalar<"key", std::string> key,
                   Scalar<"sparse", Bool> sparse, GlobalStateView gs,
                   State<stdlib::ResolvedBindings> bindings,
                   DateTime now) {
    stdlib::dense_record_impl::eval(std::move(ts), std::move(key),
                                    std::move(sparse), Scalar<"model", Str>{Str{}},
                                    std::move(gs), std::move(bindings), now);
  }
};

struct op_harness_replay
    : Operator<"__harness_replay", Scalar<"key", Str>, Out<TsVar<"S">>> {};
struct op_harness_record
    : Operator<"__harness_record", In<"ts", TsVar<"S">>, Scalar<"key", Str>,
               Scalar<"sparse", Bool>> {};

/** Python-authored const fallback. The ordinary const overload keeps its
    fully typed wiring-time value; this overload preserves legacy generator
    semantics only when the binding layer supplies an opaque PyObj. */
struct python_const_source {
  static constexpr auto name = "const_python";
  static constexpr bool schedule_on_start = true;
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;

  // ``tp`` at the 0.5 position (RFC 0033), as the native const candidates.
  static void eval(Scalar<"value", PyObj> value,
                   TypeArg<"tp", TsVar<"S">, AutoResolve>, Out<TsVar<"S">> out) {
    translate_python_error([&] {
      apply_python_result(static_cast<const TSOutputView &>(out),
                          value.value().get());
    });
  }
};

struct python_const_delayed {
  static constexpr auto name = "const_python_delayed";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;

  // ``delay`` defaults as in the native candidate (0.5: ``delay=MIN_TD``).
  static auto defaults() { return std::tuple{arg<"delay">(MIN_TD)}; }

  static void start(Scalar<"delay", TimeDelta> delay,
                    SingleShotScheduler scheduler) {
    scheduler.schedule(delay.value());
  }

  static void eval(Scalar<"value", PyObj> value,
                   TypeArg<"tp", TsVar<"S">, AutoResolve>,
                   Scalar<"delay", TimeDelta> delay, Out<TsVar<"S">> out) {
    static_cast<void>(delay);
    translate_python_error([&] {
      apply_python_result(static_cast<const TSOutputView &>(out),
                          value.value().get());
    });
  }
};

/** ``type_(ts)`` — the python TYPE of each tick's value. The type object
    remains an opaque PyObj contained by the native Any output. */
struct type_py_node {
  static constexpr auto name = "type_py";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;

  static void eval(In<"ts", TsVar<"S">> ts, Out<TS<AnyValue>> out) {
    translate_python_error([&] {
      // Projected structures may use non-owning ValueOps; the input's TSData
      // conversion contract is the authoritative Python value surface.
      nb::object value = python_bridge::value_to_python(ts.base());
      out.set(Value{PyObj{nb::borrow(value.type())}});
    });
  }
};

/** Checked narrowing between nominal opaque Python schemas. */
struct downcast_python_opaque_node {
  static constexpr auto name = "downcast_python_opaque";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;

  static bool requires_(const ResolutionMap &resolution,
                        OperatorCallContext context) {
    using namespace hgraph::operator_type_resolution;
    const auto *input = ts_value_schema_at(context, 0);
    const auto *output = resolution.find_ts("O");
    const auto *target = output != nullptr && output->kind == TSTypeKind::TS
                             ? output->value_schema
                             : nullptr;
    return input != nullptr && target != nullptr &&
           input->is_opaque_python() && target->is_opaque_python() &&
           TypeRegistry::instance().value_is_a(target, input);
  }

  static void eval(In<"ts", TsVar<"S">> ts, Out<TsVar<"O">> out) {
    translate_python_error([&] {
      const auto &erased = static_cast<const TSOutputView &>(out);
      nb::object target = python_type_for_opaque(erased.schema()->value_schema);
      nb::object value = python_bridge::value_to_python(ts.base());
      if (target.is_none() || !nb::isinstance(value, target)) {
        throw nb::type_error(
            "downcast_: opaque Python value does not match the requested type");
      }
      apply_python_result(erased, value);
    });
  }
};

/** ``getattr_(TS[type], "name" | "__name__")`` — the type's __name__
    (upstream's getattr_type_name). */
struct getattr_type_name_node {
  static constexpr auto name = "getattr_type_name";
  static constexpr bool uses_python_values = true;
  static constexpr bool requires_phase_runner = true;

  static bool requires_(const ResolutionMap &, OperatorCallContext context) {
    using namespace hgraph::operator_type_resolution;
    const auto *schema = time_series_schema_at(context, 0);
    const Str *attr = context.scalar_as<Str>("attr");
    return schema != nullptr && schema->kind == TSTypeKind::TS &&
           attr != nullptr &&
           schema->value_schema ==
               TypeRegistry::instance().value_type("object") &&
           (*attr == "name" || *attr == "__name__");
  }

  static void eval(In<"ts", TS<AnyValue>> ts, Scalar<"attr", Str> attr,
                   Out<TS<Str>> out) {
    static_cast<void>(attr);
    translate_python_error([&] {
      const auto *value = ts.contained_value().try_as<PyObj>();
      if (value == nullptr) {
        throw std::invalid_argument(
            "getattr_ type input is not a Python type object");
      }
      out.set(Str{nb::cast<std::string>(value->get().attr("__name__"))});
    });
  }
};

struct op_recover_pt
    : Operator<"__recovering_pass_through", In<"ts", TsVar<"S">>,
               Scalar<"fq_key", Str>, Out<TsVar<"S">>> {};

} // namespace

namespace hgraph::python_bridge {
void py_call_push_queue_start(nb::handle fn, std::string_view config,
                              const ValueView &scalars,
                              const PySender &sender,
                              const NodeView &node,
                              DateTime evaluation_time) {
  const auto shape = parse_py_call_shape(config);
  State<PyStateRef> state{node.state()};
  NodeScheduler scheduler;
  if (node.has_scheduler()) {
    auto executor = node.graph().executor();
    const bool supports_wall_clock =
        executor.valid() &&
        executor.schema()->mode == GraphExecutorMode::RealTime;
    scheduler = NodeScheduler{
        node.scheduler_state(), node.graph_value(), node.node_index(),
        evaluation_time, node.started(), node.evaluation_clock(),
        supports_wall_clock};
  }
  const auto engine = node.graph().executor().engine_control();

  // A node whose own start fails is not stopped, so it cleans up here.
  auto rollback = UnwindCleanupGuard([&] { py_release_state(state); });
  translate_python_error([&] {
    nb::list call_args;
    call_args.append(nb::cast(sender).attr("send"));
    auto lease = py_ts_lease_for_node(state);
    auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
    nb::object runtime_state = py_runtime_global_state_for_call(
        shape.layout, node.global_state(), lease, state.get().call_lease);
    py_assemble_lifecycle_args(
        shape.layout, scalars, &state, nullptr, evaluation_time, scheduler,
        runtime_state, engine, lease, node, call_args);
    auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
    nb::object callable = nb::borrow(fn);
    (void)py_call_with_contexts(callable, call_args, std::nullopt,
                                std::move(call_kwargs));
    invalid.release();
    lease.invalidate();
  });
}

void py_call_push_queue_stop(nb::handle fn, bool enabled,
                             std::string_view config,
                             std::size_t scalar_offset,
                             const ValueView &scalars,
                             const NodeView &node) {
  State<PyStateRef> state{node.state()};
  auto release = UnwindCleanupGuard([&] { py_release_state(state); });
  if (enabled) {
    NodeScheduler scheduler;
    if (node.has_scheduler()) {
      auto executor = node.graph().executor();
      const bool supports_wall_clock =
          executor.valid() &&
          executor.schema()->mode == GraphExecutorMode::RealTime;
      scheduler = NodeScheduler{
          node.scheduler_state(), node.graph_value(), node.node_index(),
          executor.evaluation_clock().evaluation_time(), node.started(),
          node.evaluation_clock(), supports_wall_clock};
    }
    const auto engine = node.graph().executor().engine_control();
    translate_python_error([&] {
      const auto shape = parse_py_call_shape(config);
      nb::list call_args;
      auto lease = py_ts_lease_for_node(state);
      auto invalid = UnwindCleanupGuard([&] { lease.invalidate(); });
      nb::object runtime_state = py_runtime_global_state_for_call(
          shape.layout, node.global_state(), lease, state.get().call_lease);
      py_assemble_lifecycle_args(
          shape.layout, scalars, &state, nullptr,
          engine.evaluation_clock().evaluation_time(), scheduler,
          runtime_state, engine, lease, node, call_args, nullptr,
          scalar_offset);
      auto call_kwargs = py_peel_kwargs(call_args, shape.kw_names);
      (void)py_call_with_contexts(nb::borrow(fn), call_args, std::nullopt,
                                  std::move(call_kwargs));
      invalid.release();
      lease.invalidate();
    });
  }
  release.release();
  py_release_state(state);
}
} // namespace hgraph::python_bridge

template <> struct std::hash<PyGenStateRef> {
  [[nodiscard]] std::size_t
  operator()(const PyGenStateRef &ref) const noexcept {
    return std::hash<const void *>{}(ref.handle);
  }
};

template <> struct std::hash<PyFastComputeStateRef> {
  [[nodiscard]] std::size_t
  operator()(const PyFastComputeStateRef &ref) const noexcept {
    return std::hash<const void *>{}(ref.cache);
  }
};

namespace hgraph::static_schema_detail {
template <> struct scalar_name<PyGenStateRef> {
  static constexpr std::string_view value{"py_gen_state"};
};

template <> struct scalar_name<PyFastComputeStateRef> {
  static constexpr std::string_view value{"py_fast_compute_state"};
};
} // namespace hgraph::static_schema_detail

namespace hgraph::python_bridge {
/** The python-node operator registrations, shared by NB_MODULE init and
    reset_registries (module.cpp) - keep this the ONLY copy. */
void register_python_overloads() {
  (void)
      scalar_descriptor<PyObj>::value_meta(); // opaque fallback held inside Any
  // Cleared with the registries, so it is registered wherever they are rebuilt.
  register_python_object_wire_form();
  TypeRegistry::instance().register_value_type_alias(
      "object", TypeRegistry::instance().any());
  register_overload<op_py_compute, py_fast_compute_node>();
  register_overload<op_py_compute, py_compute_node>();
  register_overload<op_py_compute_recordable, py_compute_recordable_node>();
  register_overload<op_py_sink, py_sink_node>();
  register_overload<op_py_generator, py_generator_node>();
  register_overload<op_recover_pt,
                    stdlib::component_detail::recovering_pass_through>();
  register_overload<op_harness_replay, harness_replay>();
  register_overload<op_harness_record, harness_record>();
  register_overload<stdlib::const_, python_const_source>();
  register_overload<stdlib::const_, python_const_delayed>();
  register_overload<stdlib::type_, type_py_node>();
  register_overload<stdlib::downcast_, downcast_python_opaque_node>();
  register_overload<stdlib::getattr_, getattr_type_name_node>();
}
} // namespace hgraph::python_bridge
