/**
 * State + services bindings: _GlobalState and record/replay configuration,
 * services/adaptors/mesh/context wiring entry points, and the runtime view
 * classes handed to python user nodes (OutputView, TimeSeries,
 * RuntimeGlobalState, RecordableStateView, clock/scheduler), including the
 * enum/sentinel slot setters.
 */
#include "py_runtime.h"
#include "py_wiring.h"
#include "py_bindings.h"

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/table_config.h>
#include <hgraph/util/scope.h>

namespace nb = nanobind;
using namespace hgraph;
using namespace hgraph::python_bridge;

namespace hgraph::python_bridge
{
    namespace
    {
        /** Raw tp_getset getter for the hot per-tick TimeSeries reads
            (value/delta_value/modified/valid): a direct C call from
            CPython's attribute lookup, where def_prop_ro routes through an
            nb_func vectorcall (~15-20ns per read on the python-node
            boundary). */

        /** Temporarily reactivate the registering Python call's lease while
            its notification runs. The queue holder keeps the call-owned guard
            alive until all deferred callbacks using it have drained. */
        class PyNotificationLeaseScope
        {
          public:
            explicit PyNotificationLeaseScope(const PyTsLease &lease) noexcept
                : guard_(lease.guard), generation_(lease.generation)
            {
                if (guard_ != nullptr && guard_->alive)
                {
                    previous_generation_ = guard_->generation;
                    guard_->generation   = generation_;
                    active_              = true;
                }
            }

            PyNotificationLeaseScope(const PyNotificationLeaseScope &) = delete;
            PyNotificationLeaseScope &operator=(const PyNotificationLeaseScope &) = delete;

            ~PyNotificationLeaseScope() noexcept
            {
                if (active_ && guard_->alive) { guard_->generation = previous_generation_; }
            }

          private:
            std::shared_ptr<PyTsGuard> guard_{};
            std::uint64_t              generation_{0};
            std::uint64_t              previous_generation_{0};
            bool                       active_{false};
        };

        /** Wrap a Python callable for the C++ notification queues. Invocation
            and normal queue draining happen under the executor phase guard;
            the holder retains a local guard for exceptional out-of-phase
            destruction. */
        [[nodiscard]] inline std::function<void()> py_notification_thunk(nb::object fn,
                                                                         PyTsLease lease)
        {
            struct GilSafeCallable
            {
                PyObject *fn;
                PyTsLease lease;

                GilSafeCallable(nb::object object, PyTsLease call_lease)
                    : fn(object.release().ptr()), lease(std::move(call_lease))
                {
                    lease.retain_for_deferred_call();
                }

                ~GilSafeCallable()
                {
                    if (fn != nullptr)
                    {
                        nb::gil_scoped_acquire gil;
                        Py_DECREF(fn);
                    }
                    lease.release_from_deferred_call();
                }
            };
            auto holder = std::make_shared<GilSafeCallable>(std::move(fn), std::move(lease));
            return [holder]() {
                PyNotificationLeaseScope active_lease{holder->lease};
                nb::borrow<nb::object>(nb::handle(holder->fn))();
            };
        }

        [[nodiscard]] int python_log_level_to_native(int level) noexcept
        {
            if (level >= 50) { return 5; }
            if (level >= 40) { return 4; }
            if (level >= 30) { return 3; }
            if (level >= 20) { return 2; }
            if (level >= 10) { return 1; }
            return 0;
        }

        /** The Python logging level a native severity corresponds to.

            The inverse of ``python_log_level_to_native`` at the canonical
            points, so ``getEffectiveLevel()`` answers on the scale a caller
            passes to ``isEnabledFor`` and ``log``. spdlog's ``off`` (6) has no
            Python counterpart below CRITICAL, so it reports a level above
            every standard one, which is what "nothing is enabled" means to
            ``isEnabledFor``. */
        [[nodiscard]] int native_log_level_to_python(int level) noexcept
        {
            switch (level)
            {
                case 0: return 0;    // trace   -> NOTSET, everything enabled
                case 1: return 10;   // debug
                case 2: return 20;   // info
                case 3: return 30;   // warning
                case 4: return 40;   // error
                case 5: return 50;   // critical
                default: return 60;  // off
            }
        }

        void validate_logger_kwargs(const nb::kwargs &kwargs)
        {
            Py_ssize_t position = 0;
            PyObject  *key      = nullptr;
            PyObject  *value    = nullptr;
            while (PyDict_Next(kwargs.ptr(), &position, &key, &value) != 0)
            {
                static_cast<void>(value);
                const std::string name = nb::cast<std::string>(nb::handle(key));
                if (name != "exc_info" && name != "extra" &&
                    name != "stack_info" && name != "stacklevel")
                {
                    throw nb::type_error(
                        ("unexpected logging keyword argument '" + name + "'").c_str());
                }
            }
        }

        /** Whether one logging argument supplies the ``%(name)s`` fields.

            The rule of ``logging.LogRecord``: a non-empty
            ``collections.abc.Mapping``. ``PyMapping_Check`` is not that test;
            it accepts anything with ``__getitem__``, a tuple included. */
        [[nodiscard]] bool is_logger_field_mapping(nb::handle argument)
        {
            const nb::object mapping = nb::module_::import_("collections.abc").attr("Mapping");
            const int matches = PyObject_IsInstance(argument.ptr(), mapping.ptr());
            if (matches < 0) { nb::raise_python_error(); }
            if (matches == 0) { return false; }
            const int non_empty = PyObject_IsTrue(argument.ptr());
            if (non_empty < 0) { nb::raise_python_error(); }
            return non_empty != 0;
        }

        [[nodiscard]] nb::str format_logger_message(nb::handle message,
                                                     const nb::args &args)
        {
            nb::str text = nb::steal<nb::str>(PyObject_Str(message.ptr()));
            if (!text.is_valid()) { nb::raise_python_error(); }
            if (args.empty()) { return text; }

            PyObject *operands = args.ptr();
            if (args.size() == 1 && is_logger_field_mapping(args[0]))
            {
                operands = args[0].ptr();
            }
            nb::str formatted = nb::steal<nb::str>(
                PyUnicode_Format(text.ptr(), operands));
            if (!formatted.is_valid()) { nb::raise_python_error(); }
            return formatted;
        }

        /** Report a log call that cannot be formatted, and let the node go on.

            ``logging`` prints such an error to ``sys.stderr`` and drops the
            record (``Handler.handleError``). Its own handler asks the record
            for its message here and gets ``error`` again, so the report is the
            standard one, with the node's call stack, and honours
            ``logging.raiseExceptions``. The operands are not formatted a second
            time: that would run user code twice, and could succeed (#2502). */
        void report_logger_format_error(int native_level, nb::handle message, const nb::args &args,
                                        const nb::python_error &error)
        {
            const nb::object logging = nb::module_::import_("logging");
            const nb::object record  = logging.attr("LogRecord")(
                "hgraph", native_log_level_to_python(native_level), "", 0, message, args, nb::none());
            record.attr("getMessage") = nb::cpp_function(
                [type = nb::borrow(error.type()), value = nb::borrow(error.value())]() {
                    PyErr_SetObject(type.ptr(), value.ptr());
                    nb::raise_python_error();
                });
            // The error's traceback reaches the record, so the record must not
            // keep the error.
            auto release = make_scope_exit<true>([&record]() noexcept {
                if (PyObject_SetAttrString(record.ptr(), "getMessage", nullptr) != 0) { PyErr_Clear(); }
            });
            logging.attr("StreamHandler")().attr("emit")(record);
        }

        [[nodiscard]] bool logger_kwarg_truthy(const nb::kwargs &kwargs,
                                                const char *name,
                                                bool fallback = false)
        {
            PyObject *value = PyDict_GetItemString(kwargs.ptr(), name);
            if (value == nullptr) { return fallback; }
            const int truthy = PyObject_IsTrue(value);
            if (truthy < 0) { nb::raise_python_error(); }
            return truthy != 0;
        }

        void append_logger_diagnostics(nb::str &message,
                                       const nb::kwargs &kwargs,
                                       bool exception_default)
        {
            nb::object traceback;
            if (logger_kwarg_truthy(kwargs, "exc_info", exception_default))
            {
                nb::tuple details;
                PyObject *value = PyDict_GetItemString(kwargs.ptr(), "exc_info");
                if (value != nullptr && PyTuple_Check(value) != 0 && PyTuple_Size(value) == 3)
                {
                    details = nb::borrow<nb::tuple>(nb::handle(value));
                }
                else if (value != nullptr && PyExceptionInstance_Check(value))
                {
                    // Python's logging takes the exception itself, which may
                    // no longer be the one being handled.
                    const nb::handle error{value};
                    details = nb::make_tuple(error.type(), error, nb::object(error.attr("__traceback__")));
                }
                else
                {
                    details = nb::cast<nb::tuple>(
                        nb::module_::import_("sys").attr("exc_info")());
                }
                traceback = nb::module_::import_("traceback");
                nb::object lines = traceback.attr("format_exception")(
                    details[0], details[1], details[2]);
                nb::str rendered = nb::cast<nb::str>(nb::str("").attr("join")(lines));
                message = nb::str("{}\n{}").format(message, rendered);
            }
            if (logger_kwarg_truthy(kwargs, "stack_info"))
            {
                if (!traceback.is_valid())
                {
                    traceback = nb::module_::import_("traceback");
                }
                nb::object lines = traceback.attr("format_stack")();
                nb::str rendered = nb::cast<nb::str>(nb::str("").attr("join")(lines));
                message = nb::str("{}\nStack (most recent call last):\n{}").format(
                    message, rendered);
            }
        }

        [[nodiscard]] nb::object diagnostic_value_to_py(ValueView value)
        {
            try { return value_to_py(value); }
            catch (const std::logic_error &)
            {
                if (value.is_bundle())
                {
                    nb::dict result;
                    auto bundle = value.as_bundle();
                    const auto *schema = bundle.schema();
                    for (std::size_t index = 0; index < schema->field_count; ++index)
                    {
                        const char *name = schema->fields[index].name;
                        result[nb::str(name != nullptr ? name : "")] =
                            diagnostic_value_to_py(bundle.at(index));
                    }
                    return result;
                }
                const std::string rendered = value.to_string();
                return nb::str(rendered.data(), rendered.size());
            }
        }

        void py_logger_emit(const PyLogger &self, int native_level,
                            nb::handle message, const nb::args &args,
                            const nb::kwargs &kwargs,
                            bool exception_default = false)
        {
            const LoggerView logger = self.checked();
            if (!logger.should_log(native_level)) { return; }
            validate_logger_kwargs(kwargs);
            nb::str text;
            try { text = format_logger_message(message, args); }
            catch (const nb::python_error &error)
            {
                // The two that logging lets through as well.
                if (!error.matches(PyExc_Exception) || error.matches(PyExc_RecursionError)) { throw; }
                // The destination can have a higher threshold than the run logger.
                if (logger.is_enabled_for(native_level)) { report_logger_format_error(native_level, message, args, error); }
                return;
            }
            append_logger_diagnostics(text, kwargs, exception_default);
            logger.log(native_level, nb::cast<std::string>(text));
        }

        template <auto Member>
        PyObject *py_ts_raw_get(PyObject *self, void *) noexcept
        {
            return py_error_on_exception<PyObject *>(nullptr, [&] {
                auto *ts = nb::inst_ptr<PyTimeSeries>(self);
                if constexpr (std::is_same_v<decltype((ts->*Member)()), bool>)
                {
                    return PyBool_FromLong((ts->*Member)() ? 1 : 0);
                }
                else
                {
                    return (ts->*Member)().release().ptr();
                }
            });
        }

        std::vector<WiringPortRef> wiring_ports(nb::list inputs)
        {
            std::vector<WiringPortRef> result;
            result.reserve(nb::len(inputs));
            for (nb::handle input : inputs)
            {
                result.push_back(nb::cast<PyPort &>(input).ref);
            }
            return result;
        }
    }

    namespace
    {
    /** Attribute names defined on the TimeSeries type and its bases, as a
        frozenset built from the type's ``__mro__``. A name absent from it
        cannot be satisfied by the generic lookup (instances carry no
        ``__dict__``), so a bundle view resolves such a name as a field
        directly instead of letting ``PyObject_GenericGetAttr`` fail first.

        Staleness: the set is keyed on the type object and on the live length
        of the type's own ``__dict__``. The limited API has no
        ``PyType_GetDict`` (it is a ``cpython/`` header symbol), so the
        ``type.__dict__`` mapping proxy is fetched once per type and kept;
        ``PyObject_Size`` on it answers from the underlying dict without an
        allocation. Adding or removing an attribute on ``hgraph.TimeSeries``
        after first use therefore rebuilds the set before the next non-hot
        lookup; replacing an attribute's value keeps the membership the set
        records, and a remove paired with an add between two lookups is not
        seen until the length moves again. Base-class dictionaries
        (nanobind's and ``object``'s) are not expected to change during a run
        and are read only on a rebuild. */
    PyObject *py_ts_type_attribute_names(PyTypeObject *type)
    {
        static PyTypeObject *cached_type      = nullptr;  // held: compared by address
        static PyObject     *cached_names     = nullptr;
        static PyObject     *cached_dict_view = nullptr;  // type.__dict__ mapping proxy
        static Py_ssize_t    cached_dict_size = -1;
        nb::handle type_handle{reinterpret_cast<PyObject *>(type)};
        if (cached_type != type)
        {
            // The proxy and the name set always describe cached_type; drop
            // both before fetching so a failed fetch leaves no stale pair.
            Py_CLEAR(cached_dict_view);
            Py_CLEAR(cached_names);
            Py_CLEAR(cached_type);
            cached_dict_view = PyObject_GetAttrString(type_handle.ptr(), "__dict__");
            if (cached_dict_view == nullptr) { throw nb::python_error(); }
            Py_INCREF(type_handle.ptr());
            cached_type = type;
        }
        const Py_ssize_t dict_size = PyObject_Size(cached_dict_view);
        if (dict_size < 0) { throw nb::python_error(); }
        if (cached_names != nullptr && cached_dict_size == dict_size) { return cached_names; }
        nb::object names = nb::steal(PySet_New(nullptr));
        // Materialise the accessors before converting: MSVC rejects the
        // direct ``nb::tuple(handle.attr(...))`` function-style cast.
        const nb::object mro_object = type_handle.attr("__mro__");
        const nb::tuple  mro        = nb::borrow<nb::tuple>(mro_object);
        for (nb::handle base : mro)
        {
            const nb::object base_dict = base.attr("__dict__");
            for (nb::handle key : nb::iter(base_dict))
            {
                if (PySet_Add(names.ptr(), key.ptr()) != 0) { throw nb::python_error(); }
            }
        }
        nb::object frozen = nb::steal(PyFrozenSet_New(names.ptr()));
        if (!frozen.is_valid()) { throw nb::python_error(); }
        Py_XDECREF(cached_names);
        cached_names     = frozen.release().ptr();
        cached_dict_size = dict_size;
        return cached_names;
    }

    /** Native ``tp_getattro`` for TimeSeries. A Python-level ``__getattr__``
        makes CPython route EVERY attribute read through
        ``slot_tp_getattr_hook`` (about 7% of a Python node tick on
        ``ts.value`` alone, bake-off profile 2026-10-07); a C slot keeps the
        raw getset reads at one generic lookup.

        Bundle fields are served BEFORE the generic lookup when the name is
        not an attribute of the type: letting ``PyObject_GenericGetAttr`` fail
        first materialises an ``AttributeError`` with a formatted message per
        field read, which made ``bundle.field`` 1.7x slower than the old hook
        (CPython's hook suppresses that exception; the limited API offers no
        such entry point before 3.13). Semantics are unchanged: a type
        attribute still wins, a missing bundle field or any unknown attribute
        on a non-bundle view raises the generic ``AttributeError``, and
        ``as_schema`` returns the view itself. */
    PyObject *py_ts_getattro(PyObject *self, PyObject *name) noexcept
    {
        // The hot getset names are interned by the compiler, so an identity
        // match sends ``ts.value`` / ``ts.modified`` straight to the generic
        // lookup at the cost of four pointer compares; every other name pays
        // one frozenset probe before the view's kind is consulted.
        static PyObject *const hot_names[] = {
            PyUnicode_InternFromString("value"), PyUnicode_InternFromString("delta_value"),
            PyUnicode_InternFromString("modified"), PyUnicode_InternFromString("valid")};
        for (PyObject *hot : hot_names)
        {
            if (hot == name) { return PyObject_GenericGetAttr(self, name); }
        }
        try
        {
            auto *view = PySet_Contains(py_ts_type_attribute_names(Py_TYPE(self)), name) == 0
                             ? nb::inst_ptr<PyTimeSeries>(self)
                             : nullptr;
            if (view != nullptr && view->kind() == TSTypeKind::TSB)
            {
                // hgraph's TSB.as_schema: typed field access (the same view).
                if (PyUnicode_CompareWithASCIIString(name, "as_schema") == 0)
                {
                    Py_INCREF(self);
                    return self;
                }
                try
                {
                    return nb::cast(view->child_at(nb::borrow(name))).release().ptr();
                }
                catch (const std::out_of_range &)
                {
                    // hgraph parity: an absent bundle field is an ATTRIBUTE error,
                    // raised by the generic lookup below with its usual message.
                }
            }
        }
        catch (nb::python_error &error)
        {
            error.restore();
            return nullptr;
        }
        catch (const std::exception &error)
        {
            PyErr_SetString(PyExc_RuntimeError, error.what());
            return nullptr;
        }
        return PyObject_GenericGetAttr(self, name);
    }
        // The editing view keeps the existing nested delta spelling. A dictionary's
        // member edits live inside "modified", whereas a bundle names fields directly.
        nb::object recording_member_shape(std::string_view &shape, const ValueTypeMetaData &delta)
        {
            if (shape.empty()) { throw nb::value_error("invalid sparse recording member shape"); }
            const char role = shape.front();
            shape.remove_prefix(1);
            if (role == 'S') { return nb::none(); }
            if (role == 'D' && delta.value_kind() == ValueTypeKind::Bundle && delta.field_count >= 2) {
                nb::dict fields;
                fields["modified"] = nb::make_tuple(recording_member_shape(shape, *delta.fields[1].type->element_type));
                return fields;
            }
            if (role == 'B' && delta.value_kind() == ValueTypeKind::Bundle) {
                nb::dict fields;
                for (std::size_t i = 0; i < delta.field_count; ++i) {
                    fields[delta.fields[i].name] = recording_member_shape(shape, *delta.fields[i].type);
                }
                return fields;
            }
            throw nb::value_error("invalid sparse recording member shape");
        }

        Value recording_withdrawal_paths(nb::list invalid_paths, const ValueTypeMetaData *modified_schema)
        {
            std::optional<ListBuilder> paths;
            for (const auto path : invalid_paths) {
                const auto parts = nb::cast<nb::tuple>(path);
                if (nb::len(parts) < 2) { throw nb::value_error("a descendant withdrawal needs a nested path"); }
                auto *schema = modified_schema;
                ListBuilder selectors{ValuePlanFactory::instance().type_for(TypeRegistry::instance().any())};
                for (const auto part : parts) {
                    Value selector;
                    if (schema->value_kind() == ValueTypeKind::Map) {
                        selector = py_to_value_as(part, schema->key_type);
                        schema = schema->element_type;
                    } else if (schema->value_kind() == ValueTypeKind::Bundle) {
                        const auto name = nb::cast<Str>(part);
                        const auto *field = std::find_if(schema->fields, schema->fields + schema->field_count,
                            [&](const auto &member) { return member.name && name == member.name; });
                        if (field == schema->fields + schema->field_count) { throw nb::key_error(name.c_str()); }
                        selector = Value{name};
                        schema = field->type;
                    } else { throw nb::type_error("invalid descendant withdrawal path"); }
                    selectors.push_back(testing::make_any(selector.view()));
                }
                Value complete = selectors.build();
                if (!paths) { paths.emplace(complete.binding()); }
                paths->push_back(std::move(complete));
            }
            return paths ? paths->build() : Value{};
        }
    }  // namespace

    void bind_state_and_services(nb::module_ &m)
    {
    nb::class_<GlobalState>(m, "_GlobalState")
        .def(nb::init<>())
        .def("__len__", [](GlobalState &self) { return self.view().size(); })
        .def("__contains__", [](GlobalState &self, const std::string &key) { return self.view().contains(key); })
        .def("__getitem__",
             [](GlobalState &self, const std::string &key) -> nb::object {
                 const GlobalStateView state = self.view();
                 if (!state.contains(key)) { throw nb::key_error(key.c_str()); }
                 return value_to_py(state.get(key));
             })
        .def("get",
             [](GlobalState &self, const std::string &key, nb::object fallback) -> nb::object {
                 const GlobalStateView state = self.view();
                 return state.contains(key) ? value_to_py(state.get(key)) : fallback;
             },
             nb::arg("key"), nb::arg("default") = nb::none())
        .def("_memory_recording_member_shape", [](GlobalState &self, const std::string &key) {
            const auto buffer = self.view().get(key);
            if (!buffer.valid()) { throw nb::key_error(key.c_str()); }
            auto shape = buffer.binding().record()->implementation_name();
            if (!shape.starts_with(testing::sparse_shape_prefix)) { return nb::make_tuple(nb::none()); }
            shape.remove_prefix(testing::sparse_shape_prefix.size());
            const auto *delta = buffer.as_list().element_schema()->fields[1].type;
            return nb::make_tuple(recording_member_shape(shape, *delta->fields[1].type->element_type));
        })
        .def("_set_memory_recording_entry",
             [](GlobalState &self, const std::string &key, std::size_t index,
                DateTime when, nb::handle python_delta, nb::set invalid_children, nb::list invalid_paths) {
                 ValueView buffer = self.view().get(key);
                 if (!buffer.valid()) { throw nb::key_error(key.c_str()); }
                 const auto entries = buffer.as_list();
                 if (index >= entries.size())
                 {
                     throw nb::index_error("recording entry index is out of range");
                 }
                 const auto current = entries.at(index).as_indexed_view();
                 const auto *delta_schema = current.at(1).schema();
                 nb::object canonical = nb::borrow(python_delta);
                 Value invalid;
                 // A recording holds OBSERVED deltas ({removed, modified});
                 // the authored three-field shape is still accepted so an edit
                 // written against either schema round-trips.
                 const bool strict_supported =
                     delta_schema != nullptr && delta_schema->field_count == 3 &&
                     std::string_view{delta_schema->fields[2].name} == "removed_strict";
                 if (delta_schema != nullptr &&
                     delta_schema->value_kind() == ValueTypeKind::Bundle &&
                     (delta_schema->field_count == 2 || strict_supported) &&
                     std::string_view{delta_schema->fields[0].name} == "removed" &&
                     std::string_view{delta_schema->fields[1].name} == "modified")
                 {
                     nb::set removed;
                     nb::set removed_strict;
                     nb::dict modified;
                     for (auto [item_key, item_value] : nb::cast<nb::dict>(python_delta))
                     {
                         if (removed_sentinel_slot().is_valid() &&
                             item_value.ptr() == removed_sentinel_slot().ptr())
                         {
                             // Editing a recording writes an OBSERVATION, and
                             // an observed removal is already the fact that the
                             // key went away - there is nothing for "strict" to
                             // add. Both sentinels therefore record as
                             // "removed"; replaying it stays lenient.
                             if (strict_supported) { removed_strict.add(item_key); }
                             else { removed.add(item_key); }
                         }
                         else if (remove_if_exists_sentinel_slot().is_valid() &&
                                  item_value.ptr() == remove_if_exists_sentinel_slot().ptr())
                         {
                             removed.add(item_key);
                         }
                         else { modified[item_key] = item_value; }
                     }
                     nb::dict shaped;
                     shaped["removed"]        = std::move(removed);
                     shaped["modified"]       = std::move(modified);
                     if (strict_supported) { shaped["removed_strict"] = std::move(removed_strict); }
                     canonical = std::move(shaped);
                     if (nb::len(invalid_children)) {
                         invalid = py_to_value_as(invalid_children, delta_schema->fields[0].type);
                     }
                 } else if (nb::len(invalid_children) || nb::len(invalid_paths)) {
                     throw nb::type_error("INVALID_CHILD requires a dictionary recording");
                 }
                 Value delta = py_to_value_as(canonical, delta_schema);
                 const auto paths = nb::len(invalid_paths)
                     ? recording_withdrawal_paths(invalid_paths, delta_schema->fields[1].type) : Value{};
                 testing::write_sparse_entry_with_paths(self.view(), key, when, std::move(delta), invalid, index, paths);
             },
             nb::arg("key"), nb::arg("index"), nb::arg("when"),
             nb::arg("delta"), nb::arg("invalid_children") = nb::set(), nb::arg("invalid_paths") = nb::list())
        .def("__setitem__",
             [](GlobalState &self, const std::string &key, nb::handle value) {
                 self.view().set(key, py_to_value(value));
             })
        .def("__delitem__",
             [](GlobalState &self, const std::string &key) {
                 if (!self.view().erase(key)) { throw nb::key_error(key.c_str()); }
             })
        .def("keys", [](GlobalState &self) {
            nb::list result;
            const GlobalStateView state = self.view();
            const ValueView       value = state.as_value().view();
            const auto            map   = value.as_map();
            const auto            keys  = map.keys();
            for (const ValueView key : keys)
            {
                result.append(value_to_py(key));
            }
            return result;
        });

    // Record/replay configuration is copied with the Python thread's seed.
    // (Selecting an extension backend additionally starts that backend's
    // recording session — the python choke point in hgraph._wiring._state
    // lazily imports the owning extension for that; core knows no stores.)
    m.def("_set_record_replay_config", [](GlobalState &state, const std::string &backend) {
        record_replay::set_config(state.view(),
                                  record_replay::RecordReplayConfig{.backend = backend});
    });
    m.def("_set_pooled_compound_scalar_storage",
          [](GlobalState &state, bool enabled) {
              set_pooled_compound_scalar_storage(state.view(), enabled);
          },
          nb::arg("state"), nb::arg("enabled") = true);
    m.def("_set_as_of", [](GlobalState &state, nb::object value) {
        auto config = table::config(state.view());
        config.as_of = value.is_none() ? std::optional<DateTime>{}
                                        : std::optional<DateTime>{nb::cast<DateTime>(value)};
        table::set_config(state.view(), std::move(config));
    }, nb::arg("state"), nb::arg("value").none());
    m.def("_set_time_zone_provider", [](GlobalState &state) {
        set_time_zone_provider(state.view(), make_time_zone_provider());
    });
    m.def("_set_table_schema_date_key", [](GlobalState &state, const std::string &key) {
        auto config = table::config(state.view());
        config.date_key = key;
        table::set_config(state.view(), std::move(config));
    });
    m.def("_set_table_schema_as_of_key", [](GlobalState &state, const std::string &key) {
        auto config = table::config(state.view());
        config.as_of_key = key;
        table::set_config(state.view(), std::move(config));
    });
    m.def("_table_schema_keys", [](GlobalState &state) {
        const auto config = table::config(state.view());
        return nb::make_tuple(config.date_key, config.as_of_key);
    });
    m.attr("MODE_NONE")          = static_cast<unsigned>(record_replay::Mode::None);
    m.attr("MODE_RECORD")        = static_cast<unsigned>(record_replay::Mode::Record);
    m.attr("MODE_REPLAY")        = static_cast<unsigned>(record_replay::Mode::Replay);
    m.attr("MODE_COMPARE")       = static_cast<unsigned>(record_replay::Mode::Compare);
    m.attr("MODE_REPLAY_OUTPUT") = static_cast<unsigned>(record_replay::Mode::ReplayOutput);
    m.attr("MODE_RESET")         = static_cast<unsigned>(record_replay::Mode::Reset);
    m.attr("MODE_RECOVER")       = static_cast<unsigned>(record_replay::Mode::Recover);
    nb::class_<record_replay::scope>(m, "RecordReplayScope")
        .def(nb::init<record_replay::Mode, std::string>(), nb::arg("mode"), nb::arg("recordable_id") = std::string{});
    m.def("record_replay_scope", [](unsigned mode, const std::string &recordable_id) {
        return new record_replay::scope{static_cast<record_replay::Mode>(mode), recordable_id};
    }, nb::arg("mode"), nb::arg("recordable_id") = std::string{}, nb::rv_policy::take_ownership);
    m.def("current_record_replay_mode", [] {
        const auto &state = record_replay::current_scope();
        return nb::make_tuple(static_cast<unsigned>(state.mode), state.recordable_id);
    });
    m.def("_comparison_summary", [](GlobalState &state, const std::string &fq_key) {
        const auto summary = record_replay::comparison_summary(state.view(), fq_key);
        if (!summary.has_value())
        {
            // The C++ query is total (RFC 0025); the Python wrapper keeps
            // its raise-on-absent contract.
            throw std::runtime_error("no comparison recorded under '" + fq_key + "'");
        }
        return nb::make_tuple(summary->compared, summary->mismatches);
    });

    // Context publishing (same-wiring; the C++ design record's semantics).
    // --- services (runtime identity; services.rst rulings 2026-07-05) ---
    nb::class_<PyServiceDesc>(m, "ServiceDescriptor")
        .def_prop_ro("flavour", [](const PyServiceDesc &self) {
            switch (self.descriptor->flavour)
            {
                case ServiceFlavour::Reference: return "reference";
                case ServiceFlavour::Subscription: return "subscription";
                case ServiceFlavour::RequestReply: return "request_reply";
                case ServiceFlavour::Adaptor: return "adaptor";
                case ServiceFlavour::ServiceAdaptor: return "service_adaptor";
            }
            return "unknown";
        })
        .def_prop_ro("name", [](const PyServiceDesc &self) { return self.descriptor->name; });
    // (TsType kind/size introspection for the python sequence protocol)
    m.def("service_descriptor",
          [](const std::string &name, const std::string &flavour, std::optional<PyTsType> output,
             std::optional<PyTsType> key_ts, std::optional<PyTsType> value, std::optional<PyTsType> request,
             std::optional<PyTsType> response, const std::string &default_path,
             const std::string &specialization) {
              RuntimeServiceDescriptor descriptor;
              descriptor.name           = name;
              descriptor.specialization = specialization;
              descriptor.default_path   = default_path;
              if (flavour == "reference")
              {
                  descriptor.flavour       = ServiceFlavour::Reference;
                  descriptor.output_schema = output.value().meta;
              }
              else if (flavour == "subscription")
              {
                  descriptor.flavour      = ServiceFlavour::Subscription;
                  descriptor.key_type     = key_ts.value().meta->value_schema;
                  descriptor.value_schema = value.value().meta;
              }
              else if (flavour == "request_reply")
              {
                  descriptor.flavour         = ServiceFlavour::RequestReply;
                  descriptor.request_schema  = request.value().meta;
                  descriptor.response_schema = response.has_value() ? response->meta : nullptr;
              }
              else if (flavour == "adaptor")
              {
                  descriptor.flavour = ServiceFlavour::Adaptor;
                  if (request.has_value()) { descriptor.input_schema = request->meta; }   // adaptor input
                  if (output.has_value()) { descriptor.output_schema = output->meta; }
              }
              else if (flavour == "service_adaptor")
              {
                  if (!request.has_value())
                  {
                      throw nb::value_error("service adaptor requires a request schema");
                  }
                  descriptor.flavour      = ServiceFlavour::ServiceAdaptor;
                  descriptor.input_schema = request->meta;
                  descriptor.output_schema = output.has_value() ? output->meta : nullptr;
              }
              else { throw nb::value_error("unknown service flavour"); }
              return PyServiceDesc{&intern_service_descriptor(std::move(descriptor))};
          },
          nb::arg("name"), nb::arg("flavour"), nb::arg("output") = nb::none(), nb::arg("key_ts") = nb::none(),
          nb::arg("value") = nb::none(), nb::arg("request") = nb::none(), nb::arg("response") = nb::none(),
          nb::arg("default_path") = std::string{}, nb::arg("specialization") = std::string{});
    m.def("find_service", [](const std::string &name) -> nb::object {
        const auto *descriptor = find_service_descriptor(name);
        return descriptor != nullptr ? nb::cast(PyServiceDesc{descriptor}) : nb::none();
    });
    m.def("service_client", [](PyWiring &w, const PyServiceDesc &desc, const std::string &path,
                               std::optional<PyPort> ts) -> nb::object {
        switch (desc.descriptor->flavour)
        {
            case ServiceFlavour::Reference:
                return nb::cast(PyPort{reference_service_client(w.wiring_ref(), *desc.descriptor, path)});
            case ServiceFlavour::Subscription:
                return nb::cast(PyPort{subscription_service_subscribe(w.wiring_ref(), *desc.descriptor, path,
                                                                      ts.value().ref)});
            case ServiceFlavour::RequestReply: {
                WiringPortRef output = request_reply_service_call(
                    w.wiring_ref(), *desc.descriptor, path, ts.value().ref);
                return output.schema != nullptr ? nb::cast(PyPort{std::move(output)}) : nb::none();
            }
            case ServiceFlavour::Adaptor:
            case ServiceFlavour::ServiceAdaptor:
                throw std::logic_error("service_client does not accept adaptor descriptors");
        }
        throw std::logic_error("unreachable");
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("ts") = nb::none());
    m.def("register_service_impl", [](PyWiring &w, const PyServiceDesc &desc, const std::string &path,
                                      const PyWiredFn &impl, nb::list inputs, bool default_fallback) {
        // Extra time-series inputs supplied at registration, mirroring
        // register_adaptor_impl. They follow the flavour's transport input.
        auto implementation_inputs = wiring_ports(inputs);
        switch (desc.descriptor->flavour)
        {
            case ServiceFlavour::Reference:
                register_reference_service_impl(w.wiring_ref(), *desc.descriptor, path, impl.fn,
                                                implementation_inputs, default_fallback);
                return;
            case ServiceFlavour::Subscription:
                register_subscription_service_impl(w.wiring_ref(), *desc.descriptor, path, impl.fn,
                                                   implementation_inputs, default_fallback);
                return;
            case ServiceFlavour::RequestReply:
                register_request_reply_service_impl(w.wiring_ref(), *desc.descriptor, path, impl.fn,
                                                    implementation_inputs, default_fallback);
                return;
            case ServiceFlavour::Adaptor:
            case ServiceFlavour::ServiceAdaptor:
                throw std::logic_error("register_service_impl does not accept adaptor descriptors");
        }
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("impl"),
       nb::arg("inputs") = nb::list(), nb::arg("default_fallback") = false);

    m.def("mesh_scope_exists", [](const std::string &name) {
        return OperatorRegistry::instance().resolve_mesh_scope(name) != nullptr;
    }, nb::arg("name") = std::string{});

    // Internal primitives behind Python's MeshWiringPort. The public Python
    // surface is mesh_(func)[key] / get_mesh(func), matching release/0.5.
    m.def("mesh_ref", [](PyWiring &w, nb::handle key, const std::string &name) {
        const TSValueTypeMetaData *out_schema = OperatorRegistry::instance().resolve_mesh_scope(name);
        if (out_schema == nullptr)
        {
            throw std::logic_error("mesh_(func)[key] used outside a mesh scope (no enclosing mesh is being wired)");
        }
        const ValueTypeMetaData *key_type = OperatorRegistry::instance().resolve_mesh_key_scope(name);
        if (key_type == nullptr) { throw std::logic_error("mesh scope has no resolved key type"); }

        WiringPortRef key_ref;
        if (nb::isinstance<PyPort>(key))
        {
            key_ref = nb::cast<const PyPort &>(key).ref;
            if (TypeRegistry::instance().dereference(key_ref.schema) != TypeRegistry::instance().ts(key_type))
            {
                throw std::invalid_argument("mesh lookup key type does not match the enclosing mesh key type");
            }
        }
        else
        {
            WiringArg arg;
            arg.kind         = WiringArg::Kind::Scalar;
            ReleasedReader reader;
            arg.scalar_value = reader.read_with([&] { return py_to_value_as(key, key_type); });
            arg.scalar_meta  = key_type;
            const std::array<WiringArg, 1>      args{std::move(arg)};
            const manifest::ReleasedForms       released = reader.finish();
            const manifest::ReleasedFormsScope  released_scope{released};
            key_ref = wire_operator(w.wiring_ref(), "const", args, true,
                                    TypeRegistry::instance().ts(key_type)).output.erased();
        }

        WiringPortRef placeholder =
            wire_operator(w.wiring_ref(), "nothing", std::span<const WiringArg>{}, true, out_schema)
                .output.erased();
        return PyPort{stdlib::higher_order_impl_detail::mesh_ref_erased(
            w.wiring_ref(), key_ref, placeholder, name)};
    }, nb::arg("w"), nb::arg("key"), nb::arg("name") = std::string{});

    m.def("mesh_key_set_ref", [](PyWiring &w, const std::string &name) {
        const ValueTypeMetaData *key_type = OperatorRegistry::instance().resolve_mesh_key_scope(name);
        if (key_type == nullptr)
        {
            throw std::logic_error("get_mesh used outside a mesh scope (no enclosing mesh is being wired)");
        }
        const TSValueTypeMetaData *key_set_schema = TypeRegistry::instance().tss(key_type);
        WiringPortRef placeholder =
            wire_operator(w.wiring_ref(), "nothing", std::span<const WiringArg>{}, true, key_set_schema)
                .output.erased();
        return PyPort{stdlib::higher_order_impl_detail::mesh_key_set_ref_erased(
            w.wiring_ref(), placeholder, key_type, name)};
    }, nb::arg("w"), nb::arg("name") = std::string{});

    m.def("service_impl_input", [](PyWiring &w, const PyServiceDesc &desc, const std::string &path) {
        return PyPort{service_impl_input(w.wiring_ref(), *desc.descriptor, path)};
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{});
    m.def("service_impl_output", [](PyWiring &w, const PyServiceDesc &desc, const std::string &path,
                                    const PyPort &out) {
        service_impl_output(w.wiring_ref(), *desc.descriptor, path, out.ref);
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("out"));
    m.def("register_multi_service_impl", [](PyWiring &w, nb::list descs, const std::string &path,
                                            const PyWiredFn &impl, nb::list inputs,
                                            bool default_fallback) {
        std::vector<const RuntimeServiceDescriptor *> descriptors;
        descriptors.reserve(nb::len(descs));
        for (nb::handle desc : descs) { descriptors.push_back(nb::cast<PyServiceDesc &>(desc).descriptor); }
        auto implementation_inputs = wiring_ports(inputs);
        register_multi_service_impl(w.wiring_ref(),
                                    std::span<const RuntimeServiceDescriptor *const>{descriptors.data(),
                                                                                     descriptors.size()},
                                    path, impl.fn, implementation_inputs, default_fallback);
    }, nb::arg("w"), nb::arg("descs"), nb::arg("path") = std::string{}, nb::arg("impl"),
       nb::arg("inputs") = nb::list(), nb::arg("default_fallback") = false);

    m.def("adaptor_client", [](PyWiring &w, const PyServiceDesc &desc, const std::string &path,
                               std::optional<PyPort> in) -> nb::object {
        const WiringPortRef *in_ref = in.has_value() ? &in->ref : nullptr;
        WiringPortRef        out    = adaptor_client(w.wiring_ref(), *desc.descriptor, path, in_ref);
        if (out.schema == nullptr) { return nb::none(); }
        return nb::cast(PyPort{std::move(out)});
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("in") = nb::none());
    m.def("adaptor_from_graph", [](PyWiring &w, const PyServiceDesc &desc, const std::string &path) {
        return PyPort{adaptor_from_graph(w.wiring_ref(), *desc.descriptor, path)};
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{});
    m.def("adaptor_to_graph", [](PyWiring &w, const PyServiceDesc &desc, const std::string &path,
                                 const PyPort &out) {
        adaptor_to_graph(w.wiring_ref(), *desc.descriptor, path, out.ref);
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("out"));
    m.def("register_adaptor_impl",
          [](PyWiring &w, const PyServiceDesc &desc, const std::string &path,
             const PyWiredFn &impl, bool automatic, nb::list inputs, bool default_fallback) {
              auto implementation_inputs = wiring_ports(inputs);
              register_adaptor_impl(
                  w.wiring_ref(), *desc.descriptor, path, impl.fn,
                  automatic ? AdaptorImplMode::Automatic : AdaptorImplMode::Manual,
                  implementation_inputs, default_fallback);
          },
          nb::arg("w"), nb::arg("desc"),
          nb::arg("path") = std::string{}, nb::arg("impl"),
          nb::arg("automatic") = false, nb::arg("inputs") = nb::list(),
          nb::arg("default_fallback") = false);
    m.def("register_unbound_adaptor_impl",
          [](PyWiring &w, const PyWiredFn &impl, nb::list inputs) {
              auto implementation_inputs = wiring_ports(inputs);
              register_unbound_adaptor_impl(
                  w.wiring_ref(), impl.fn, implementation_inputs);
          },
          nb::arg("w"), nb::arg("impl"), nb::arg("inputs") = nb::list());
    m.def("service_adaptor_client", [](PyWiring &w, const PyServiceDesc &desc,
                                        const std::string &path, const PyPort &in) -> nb::object {
        WiringPortRef out = service_adaptor_client(
            w.wiring_ref(), *desc.descriptor, path, in.ref);
        return out.schema != nullptr ? nb::cast(PyPort{std::move(out)}) : nb::none();
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("in"));
    m.def("service_adaptor_client_from_graph", [](PyWiring &w, const PyServiceDesc &desc,
                                                    const std::string &path, const PyPort &in,
                                                    const PyPort &request_id) {
        service_adaptor_client_from_graph(
            w.wiring_ref(), *desc.descriptor, path, in.ref, request_id.ref);
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{},
       nb::arg("in"), nb::arg("request_id"));
    m.def("service_adaptor_client_to_graph", [](PyWiring &w, const PyServiceDesc &desc,
                                                  const std::string &path,
                                                  const PyPort &request_id) {
        return PyPort{service_adaptor_client_to_graph(
            w.wiring_ref(), *desc.descriptor, path, request_id.ref)};
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{},
       nb::arg("request_id"));
    m.def("service_adaptor_from_graph", [](PyWiring &w, const PyServiceDesc &desc,
                                            const std::string &path) {
        return PyPort{service_adaptor_from_graph(w.wiring_ref(), *desc.descriptor, path)};
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{});
    m.def("service_adaptor_to_graph", [](PyWiring &w, const PyServiceDesc &desc,
                                          const std::string &path, const PyPort &out) {
        service_adaptor_to_graph(w.wiring_ref(), *desc.descriptor, path, out.ref);
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("out"));
    m.def("register_service_adaptor_impl", [](PyWiring &w, const PyServiceDesc &desc,
                                               const std::string &path, const PyWiredFn &impl,
                                               bool default_fallback) {
        register_service_adaptor_impl(w.wiring_ref(), *desc.descriptor, path, impl.fn,
                                      default_fallback);
    }, nb::arg("w"), nb::arg("desc"), nb::arg("path") = std::string{}, nb::arg("impl"),
       nb::arg("default_fallback") = false);

    m.def("push_context", [](PyWiring &w, const std::string &name, const PyPort &port) {
        if (name.empty()) { throw nb::value_error("context requires a non-empty name"); }
        graph_wiring_detail::push_context_source(w.wiring_ref(), name, port.ref);
    });
    m.def("pop_context", [] { graph_wiring_detail::pop_context_source(); });
    m.def("get_context", [](PyWiring &w, const std::string &name) {
        return PyPort{graph_wiring_detail::resolve_context_source(w.wiring_ref(), name)};
    });
    m.def("capture_outer_source", [](PyWiring &w, const PyPort &port) {
        return PyPort{w.wiring_ref().capture_outer_source(port.ref)};
    });
    m.def("same_wiring", [](PyWiring &lhs, PyWiring &rhs) {
        return &lhs.wiring_ref() == &rhs.wiring_ref();
    });
    m.def("has_context", [](PyWiring &w, const std::string &name) {
        return graph_wiring_detail::has_context_source(w.wiring_ref(), name);
    });
    // Deprecated aliases (RFC 0025): they now carry the backend ids
    // directly, so equality checks against a stored backend keep working.
    m.attr("IN_MEMORY")       = std::string{record_replay::MEMORY};
    m.attr("IN_MEMORY_DENSE")  = std::string{record_replay::TESTING};
    m.attr("DATA_FRAME")       = std::string{"hgraph.persistence.frame"};
    m.attr("MIN_ST")     = nb::cast(MIN_ST);
    m.attr("MIN_TD")     = nb::cast(MIN_TD);
    m.attr("MAX_DT")     = nb::cast(MAX_DT);
    m.attr("MAX_ET")     = nb::cast(MAX_ET);

    nb::class_<PyOutput>(
        m, "OutputView",
        "A mutable, callback-scoped view of a Python node output.\n\n"
        "OutputView is injected through TS_OUT and the collection-specific "
        "output markers. Assign value for ordinary output, or mutate child "
        "views for collection outputs. The view expires when the node "
        "callback returns and must not be retained.")
        .def_prop_ro("owning_node", &PyOutput::owning_node,
                     "The node that owns this output view.")
        .def_prop_ro("owning_graph", &PyOutput::owning_graph,
                     "The graph that owns this output view.")
        .def_prop_ro("valid", &PyOutput::valid,
                     "Whether the output currently has a value.")
        .def_prop_ro("all_valid", &PyOutput::all_valid,
                     "Whether every direct child currently has a value.")
        .def_prop_ro("modified", &PyOutput::modified,
                     "Whether the output ticks in the current cycle.")
        .def_prop_ro("invalidated", &PyOutput::invalidated,
                     "Whether an owned scalar output lost its valid value in the current cycle.")
        .def_prop_ro("last_modified_time", &PyOutput::last_modified_time,
                     "The evaluation time of the most recent output tick.")
        .def_prop_ro("size", &PyOutput::window_size,
                     "The configured tick count or duration of a window output.")
        .def_prop_ro("min_size", &PyOutput::window_min_size,
                     "The configured minimum tick count or duration of a window output.")
        .def_prop_ro("value_times", &PyOutput::value_times,
                     "A NumPy-compatible datetime64 buffer containing window evaluation times.")
        .def_prop_ro("first_modified_time", &PyOutput::first_modified_time,
                     "The evaluation time of the oldest value retained by a window output.")
        .def_prop_ro("window_delta", &PyOutput::window_delta,
                     "The structured window change this cycle, or None while idle.")
        .def_prop_ro("has_removed_value", &PyOutput::has_removed_value,
                     "Whether a window value was evicted in the current cycle.")
        .def_prop_ro("removed_value", &PyOutput::removed_value,
                     "The window value evicted in the current cycle, or None.")
        .def_prop_ro("delta_value", &PyOutput::delta_value,
                     "The change published in the current cycle.")
        .def("is_reference", &PyOutput::is_reference,
             "Return whether this is a reference-valued output.")
        .def_prop_rw("value", &PyOutput::value, &PyOutput::set_value,
                     "The current output value. Assigning publishes a value; "
                     "assigning None invalidates the output.",
                     nb::for_setter(nb::arg("value").none()))
        .def("can_apply_result", &PyOutput::can_apply_result, nb::arg("result"),
             "Return whether the Python value can be applied to this output.")
        .def("get_or_create", &PyOutput::get_or_create, nb::arg("key"),
             "Return the keyed child output, creating it when absent.")
        .def("get", &PyOutput::get, nb::arg("key"),
             "Return a keyed child output, or None when the key is absent.")
        .def("pop", &PyOutput::pop, nb::arg("key"),
             "Remove a dictionary child output and return it, or None when absent.")
        .def("_clear_lost_structures",
             [](const PyOutput &self, const PyTimeSeries &input) {
                 clear_lost_structures(self.checked(), input.checked());
             },
             nb::arg("input"),
             "Empty the sets and dictionaries of each bundle or list that has no source in ``input``.")
        .def_prop_ro("key_set", &PyOutput::key_set,
                     "A zero-copy set output over the keys of a dictionary output.")
        .def("keys", &PyOutput::keys,
             "Return collection indices, keys, or bundle field names.")
        .def("values", &PyOutput::values,
             "Return current child outputs, or scalar values for a set output.")
        .def("items", &PyOutput::items,
             "Return current collection key/child-output pairs.")
        .def("modified_keys", &PyOutput::modified_keys,
             "Return collection keys modified in the current cycle.")
        .def("modified_values", &PyOutput::modified_values,
             "Return child outputs modified in the current cycle.")
        .def("modified_items", &PyOutput::modified_items,
             "Return collection key/child-output pairs modified in the current cycle.")
        .def("valid_keys", &PyOutput::valid_keys,
             "Return collection keys whose child outputs are valid.")
        .def("valid_values", &PyOutput::valid_values,
             "Return valid child outputs.")
        .def("valid_items", &PyOutput::valid_items,
             "Return collection key/child-output pairs whose children are valid.")
        .def("added_keys", &PyOutput::added_keys,
             "Return dictionary keys, or dynamic-list indices, added in the current cycle.")
        .def("added_values", &PyOutput::added_values,
             "Return dictionary or dynamic-list child outputs added in the current cycle.")
        .def("added_items", &PyOutput::added_items,
             "Return dictionary key / dynamic-list index and child-output pairs added in the current cycle.")
        .def("expire", &PyOutput::expire,
             "Drop samples older than this duration window and report whether any left.")
        .def("replace_samples", &PyOutput::replace_samples, nb::arg("values"), nb::arg("times") = nb::none(),
             "Replace the entire window. Omitted sample times default to the current evaluation.")
        .def("clear", &PyOutput::clear,
             "Clear the current collection value and publish removals.")
        .def("invalidate", &PyOutput::invalidate,
             "Invalidate the output without assigning a replacement value.")
        .def("resize", &PyOutput::resize, nb::arg("length"), "Set the length of an unbounded TSL.")
        .def_prop_ro("size_modified", &PyOutput::size_modified,
                     "New TSL length when it changed this cycle, otherwise None.")
        .def("removed_keys", &PyOutput::removed_keys,
             "Return dictionary keys, or dynamic-list indices, removed in the current cycle.")
        .def("removed_values", &PyOutput::removed_values,
             "Return dictionary or dynamic-list child outputs removed in the current cycle.")
        .def("removed_items", &PyOutput::removed_items,
             "Return dictionary key / dynamic-list index and child-output pairs removed in the current cycle.")
        .def("added", &PyOutput::set_added,
             "Return values added to a set output in the current cycle.")
        .def("removed", &PyOutput::set_removed,
             "Return values removed from a set output in the current cycle.")
        .def("was_added", &PyOutput::was_added, nb::arg("item"),
             "Return whether a set value was added in the current cycle.")
        .def("was_removed", &PyOutput::was_removed, nb::arg("item"),
             "Return whether a set value was removed in the current cycle.")
        .def("key_from_value", &PyOutput::key_from_value, nb::arg("value"),
             "Return the dictionary key, list index, or bundle field name for a child output.")
        .def("add", &PyOutput::add, nb::arg("value"),
             "Add a value to a set output and return whether it changed.")
        .def("remove", &PyOutput::remove, nb::arg("value"),
             "Remove a value from a set output and return whether it changed.")
        .def("__getitem__", &PyOutput::child, nb::arg("key"))
        .def("__setitem__", &PyOutput::set_child_value,
             nb::arg("key"), nb::arg("value"))
        .def("__delitem__", &PyOutput::erase, nb::arg("key"))
        .def("__contains__", &PyOutput::contains, nb::arg("key"))
        .def("__len__", &PyOutput::size)
        .def("__iter__", [](const PyOutput &self) -> nb::object {
            auto view = self.checked();
            nb::object source;
            switch (view.schema()->kind)
            {
                case TSTypeKind::TSD: source = self.keys(); break;
                case TSTypeKind::TSL:
                case TSTypeKind::TSB:
                case TSTypeKind::TSS: source = self.values(); break;
                default: throw nb::type_error("this output kind is not iterable");
            }
            PyObject *iterator = PyObject_GetIter(source.ptr());
            if (iterator == nullptr) { nb::raise_python_error(); }
            return nb::steal(iterator);
        })
        .def_prop_ro("as_schema", [](nb::object self_obj) -> nb::object {
            auto &self = nb::cast<PyOutput &>(self_obj);
            if (self.checked().schema()->kind != TSTypeKind::TSB)
            {
                throw nb::attribute_error("as_schema");
            }
            return self_obj;
        }, "The same bundle output viewed through its declared schema.")
        .def("__getattr__",
             [](const PyOutput &self, const std::string &name) -> PyOutput {
                 if (self.checked().schema()->kind != TSTypeKind::TSB)
                 {
                     throw nb::attribute_error(name.c_str());
                 }
                 try
                 {
                     return self.child(nb::str(name.c_str()));
                 }
                 catch (const std::out_of_range &)
                 {
                     throw nb::attribute_error(name.c_str());
                 }
             });
    nb::class_<PyReadOnlyOutput>(
        m, "TimeSeriesOutput",
        "A read-only, callback-scoped view of a native output endpoint.\n\n"
        "This diagnostic view is returned by TimeSeries.output and Node "
        "topology properties. It supports state and structural navigation "
        "but never endpoint binding, subscription, value mutation, or "
        "lifecycle control.")
        .def_prop_ro("owning_node", &PyReadOnlyOutput::owning_node,
                     "The node that owns this output endpoint.")
        .def_prop_ro("owning_graph", &PyReadOnlyOutput::owning_graph,
                     "The graph containing the owning node.")
        .def_prop_ro("valid", &PyReadOnlyOutput::valid,
                     "Whether the output currently has a value.")
        .def_prop_ro("all_valid", &PyReadOnlyOutput::all_valid,
                     "Whether every direct child currently has a value.")
        .def_prop_ro("modified", &PyReadOnlyOutput::modified,
                     "Whether the output ticked in the current cycle.")
        .def_prop_ro("invalidated", &PyReadOnlyOutput::invalidated,
                     "Whether an owned scalar output lost its valid value in the current cycle.")
        .def_prop_ro("last_modified_time", &PyReadOnlyOutput::last_modified_time,
                     "The evaluation time of the most recent output tick.")
        .def_prop_ro("value", &PyReadOnlyOutput::value,
                     "The current output value, or None when invalid.")
        .def_prop_ro("delta_value", &PyReadOnlyOutput::delta_value,
                     "The change published in the current cycle.")
        .def_prop_ro("size", &PyReadOnlyOutput::window_size,
                     "The configured tick count or duration of a window output.")
        .def_prop_ro("min_size", &PyReadOnlyOutput::window_min_size,
                     "The configured minimum tick count or duration of a window output.")
        .def_prop_ro("value_times", &PyReadOnlyOutput::value_times,
                     "A NumPy-compatible datetime64 buffer containing window evaluation times.")
        .def_prop_ro("first_modified_time", &PyReadOnlyOutput::first_modified_time,
                     "The evaluation time of the oldest retained window value.")
        .def_prop_ro("window_delta", &PyReadOnlyOutput::window_delta,
                     "The structured window change this cycle, or None while idle.")
        .def_prop_ro("has_removed_value", &PyReadOnlyOutput::has_removed_value,
                     "Whether a window value was evicted in the current cycle.")
        .def_prop_ro("removed_value", &PyReadOnlyOutput::removed_value,
                     "The window value evicted in the current cycle, or None.")
        .def("is_reference", &PyReadOnlyOutput::is_reference,
             "Return whether this is a reference-valued output.")
        .def("keys", &PyReadOnlyOutput::keys,
             "Return current dictionary keys, list indices, or bundle field names.")
        .def("values", &PyReadOnlyOutput::values,
             "Return read-only child views, or scalar values for a set output.")
        .def("items", &PyReadOnlyOutput::items,
             "Return current collection key/read-only-child pairs.")
        .def("modified_keys", &PyReadOnlyOutput::modified_keys,
             "Return collection keys modified in the current cycle.")
        .def("modified_values", &PyReadOnlyOutput::modified_values,
             "Return read-only child outputs modified in the current cycle.")
        .def("modified_items", &PyReadOnlyOutput::modified_items,
             "Return modified collection key/read-only-child pairs.")
        .def("valid_keys", &PyReadOnlyOutput::valid_keys,
             "Return collection keys whose child outputs are valid.")
        .def("valid_values", &PyReadOnlyOutput::valid_values,
             "Return valid read-only child outputs.")
        .def("valid_items", &PyReadOnlyOutput::valid_items,
             "Return valid collection key/read-only-child pairs.")
        .def("added_keys", &PyReadOnlyOutput::added_keys,
             "Return dictionary keys, or dynamic-list indices, added in the current cycle.")
        .def("added_values", &PyReadOnlyOutput::added_values,
             "Return dictionary or dynamic-list child outputs added in the current cycle.")
        .def("added_items", &PyReadOnlyOutput::added_items,
             "Return dictionary key / dynamic-list index and child-output pairs added in the current cycle.")
        .def_prop_ro("size_modified", &PyReadOnlyOutput::size_modified,
                     "New TSL length when it changed this cycle, otherwise None.")
        .def("removed_keys", &PyReadOnlyOutput::removed_keys,
             "Return dictionary keys, or dynamic-list indices, removed in the current cycle.")
        .def("removed_values", &PyReadOnlyOutput::removed_values,
             "Return dictionary or dynamic-list child outputs removed in the current cycle.")
        .def("removed_items", &PyReadOnlyOutput::removed_items,
             "Return dictionary key / dynamic-list index and child-output pairs removed in the current cycle.")
        .def("added", &PyReadOnlyOutput::set_added,
             "Return set values added in the current cycle.")
        .def("removed", &PyReadOnlyOutput::set_removed,
             "Return set values removed in the current cycle.")
        .def("was_added", &PyReadOnlyOutput::was_added, nb::arg("item"),
             "Return whether a set value was added in the current cycle.")
        .def("was_removed", &PyReadOnlyOutput::was_removed, nb::arg("item"),
             "Return whether a set value was removed in the current cycle.")
        .def("get", &PyReadOnlyOutput::get, nb::arg("key"),
             "Return a keyed child output, or None when absent.")
        .def_prop_ro("key_set", &PyReadOnlyOutput::key_set,
                     "A read-only set-output view over dictionary keys.")
        .def("key_from_value", &PyReadOnlyOutput::key_from_value,
             nb::arg("value"),
             "Return the key, index, or field name for a child output.")
        .def("__getitem__", &PyReadOnlyOutput::child, nb::arg("key"))
        .def("__contains__", &PyReadOnlyOutput::contains, nb::arg("key"))
        .def("__len__", &PyReadOnlyOutput::size)
        .def("__iter__", [](const PyReadOnlyOutput &self) -> nb::object {
            nb::object source;
            switch (self.checked().schema()->kind)
            {
                case TSTypeKind::TSD: source = self.keys(); break;
                case TSTypeKind::TSL:
                case TSTypeKind::TSB:
                case TSTypeKind::TSS: source = self.values(); break;
                default: throw nb::type_error("this output kind is not iterable");
            }
            PyObject *iterator = PyObject_GetIter(source.ptr());
            if (iterator == nullptr) { nb::raise_python_error(); }
            return nb::steal(iterator);
        })
        .def_prop_ro("as_schema", [](nb::object self) -> nb::object {
            auto &view = nb::cast<PyReadOnlyOutput &>(self);
            if (view.checked().schema()->kind != TSTypeKind::TSB)
            {
                throw nb::attribute_error("as_schema");
            }
            return self;
        }, "The same bundle output viewed through its declared schema.")
        .def("__getattr__",
             [](const PyReadOnlyOutput &self,
                const std::string &name) -> PyReadOnlyOutput {
                 if (self.checked().schema()->kind != TSTypeKind::TSB)
                 {
                     throw nb::attribute_error(name.c_str());
                 }
                 try { return self.child(nb::str(name.c_str())); }
                 catch (const std::out_of_range &)
                 {
                     throw nb::attribute_error(name.c_str());
                 }
             });
    nb::class_<PyRecordableState>(
        m, "RecordableStateView",
        "A mutable, callback-scoped view of persistent RECORDABLE_STATE.\n\n"
        "Values written through this view participate in the configured "
        "record/replay model. The view expires when the node callback returns "
        "and must not be retained.")
        .def_prop_ro("valid", &PyRecordableState::valid,
                     "Whether the state currently has a value.")
        .def_prop_ro("modified", &PyRecordableState::modified,
                     "Whether the state changed in the current cycle.")
        .def_prop_rw("value", &PyRecordableState::value,
                     &PyRecordableState::set_value,
                     "The current persistent value. Assigning records a new "
                     "state value through the native output.")
        .def_prop_ro("as_schema", [](nb::object self) -> nb::object { return self; },
                     "The same recordable-state bundle viewed through its declared schema.")
        .def("__getitem__", &PyRecordableState::child,
             "Return a statically addressed child state view.")
        .def("__getattr__",
             [](const PyRecordableState &self, const std::string &name) {
                 return self.child(nb::str(name.c_str()));
             });
    nb::class_<PyRuntimeGlobalState>(
        m, "RuntimeGlobalState",
        "A mutable, callback-scoped mapping over graph GlobalState.\n\n"
        "The runner copies configuration into native state before execution "
        "and copies it back afterwards. This view is valid only during the "
        "callback in which it is supplied.")
        .def("__len__", [](const PyRuntimeGlobalState &self) { return self.checked().size(); })
        .def("__contains__", [](const PyRuntimeGlobalState &self, const std::string &key) {
            return self.checked().contains(key);
        })
        .def("__getitem__", [](const PyRuntimeGlobalState &self, const std::string &key) -> nb::object {
            const GlobalStateView state = self.checked();
            if (!state.contains(key)) { throw nb::key_error(key.c_str()); }
            return value_to_py(state.get(key));
        })
        .def("get", [](const PyRuntimeGlobalState &self, const std::string &key,
                       nb::object fallback) -> nb::object {
            const GlobalStateView state = self.checked();
            return state.contains(key) ? value_to_py(state.get(key)) : fallback;
        }, nb::arg("key"), nb::arg("default") = nb::none())
        .def("__setitem__", [](const PyRuntimeGlobalState &self, const std::string &key, nb::handle value) {
            self.checked().set(key, py_to_value(value));
        })
        .def("__delitem__", [](const PyRuntimeGlobalState &self, const std::string &key) {
            if (!self.checked().erase(key)) { throw nb::key_error(key.c_str()); }
        })
        .def("__bool__", [](const PyRuntimeGlobalState &self) {
            return self.checked().size() != 0;
        })
        .def("keys", [](const PyRuntimeGlobalState &self) {
            nb::list result;
            const GlobalStateView state = self.checked();
            const ValueView       value = state.as_value().view();
            const auto            map   = value.as_map();
            const auto            keys  = map.keys();
            for (const ValueView key : keys)
            {
                result.append(value_to_py(key));
            }
            return result;
        }, "Return a snapshot of the keys in graph GlobalState.")
        .def("__iter__", [](const PyRuntimeGlobalState &self) {
            nb::list result;
            const GlobalStateView state = self.checked();
            const ValueView       value = state.as_value().view();
            const auto            map   = value.as_map();
            const auto            keys  = map.keys();
            for (const ValueView key : keys)
            {
                result.append(value_to_py(key));
            }
            return nb::iter(result);
        }, "Iterate over a snapshot of the keys in graph GlobalState.")
        .def("values", [](const PyRuntimeGlobalState &self) {
            nb::list result;
            const GlobalStateView state = self.checked();
            const ValueView       value = state.as_value().view();
            const auto            map   = value.as_map();
            const auto            keys  = map.keys();
            for (const ValueView key : keys)
            {
                result.append(value_to_py(state.get(key.checked_as<Str>())));
            }
            return result;
        }, "Return a snapshot of the values in graph GlobalState.")
        .def("items", [](const PyRuntimeGlobalState &self) {
            nb::list result;
            const GlobalStateView state = self.checked();
            const ValueView       value = state.as_value().view();
            const auto            map   = value.as_map();
            const auto            keys  = map.keys();
            for (const ValueView key : keys)
            {
                result.append(nb::make_tuple(
                    value_to_py(key), value_to_py(state.get(key.checked_as<Str>()))));
            }
            return result;
        }, "Return a snapshot of the key/value pairs in graph GlobalState.")
        .def("setdefault", [](const PyRuntimeGlobalState &self, const std::string &key,
                              nb::object fallback) -> nb::object {
            const GlobalStateView state = self.checked();
            if (state.contains(key)) { return value_to_py(state.get(key)); }
            state.set(key, py_to_value(fallback));
            return fallback;
        }, nb::arg("key"), nb::arg("default") = nb::none(),
        "Return an existing value, or insert and return the default.")
        .def("pop", [](const PyRuntimeGlobalState &self,
                       const std::string &key) -> nb::object {
            const GlobalStateView state = self.checked();
            if (!state.contains(key)) { throw nb::key_error(key.c_str()); }
            nb::object value = value_to_py(state.get(key));
            static_cast<void>(state.erase(key));
            return value;
        }, nb::arg("key"),
        "Remove and return a value, raising KeyError when the key is absent.")
        .def("pop", [](const PyRuntimeGlobalState &self, const std::string &key,
                       nb::object fallback) -> nb::object {
            const GlobalStateView state = self.checked();
            if (!state.contains(key)) { return fallback; }
            nb::object value = value_to_py(state.get(key));
            static_cast<void>(state.erase(key));
            return value;
        }, nb::arg("key"), nb::arg("default").none(),
        "Remove and return a value, or return the default when absent.");
    nb::class_<PyTraits>(
        m, "Traits",
        "A read-only, callback-scoped view of the owning graph's traits.\n\n"
        "get_trait performs a parent-chained lookup. get_trait_or reads the "
        "current graph's own value and returns its default when absent. The "
        "view expires when the callback returns.")
        .def("get_trait", [](const PyTraits &self, const std::string &name) {
            const ValueView value = self.checked().trait(name);
            if (!value.valid())
            {
                throw nb::value_error(("Trait " + name + " not found").c_str());
            }
            return value_to_py(value);
        }, nb::arg("trait"),
        "Return a trait from this graph or its parent chain, raising ValueError when absent.")
        .def("get_trait_or", [](const PyTraits &self, const std::string &name,
                                nb::object fallback) -> nb::object {
            const ValueView value = self.checked().trait_or(name);
            return value.valid() ? value_to_py(value) : fallback;
        }, nb::arg("trait"), nb::arg("default") = nb::none(),
        "Return this graph's own trait, or the supplied default when absent.");
    m.def("_table_schema_keys", [](const PyRuntimeGlobalState &state) {
        const auto config = table::config(state.checked());
        return nb::make_tuple(config.date_key, config.as_of_key);
    });
    m.def("_temporal_at_zone",
          [](GlobalState &state, Instant instant, ZoneId zone) {
              return at_zone(
                  instant, zone, time_zone_provider(state.view()));
          });
    m.def("_temporal_at_zone",
          [](const PyRuntimeGlobalState &state, Instant instant,
             ZoneId zone) {
              const GlobalStateView view = state.checked();
              return at_zone(
                  instant, zone, time_zone_provider(view));
          });
    m.def("_temporal_resolve",
          [](GlobalState &state, CivilDateTime local, ZoneId zone,
             AmbiguousTimePolicy ambiguous,
             NonexistentTimePolicy nonexistent) {
              return resolve(
                  local, zone, time_zone_provider(state.view()),
                  ambiguous, nonexistent);
          },
          nb::arg("state"), nb::arg("local"), nb::arg("zone"),
          nb::arg("ambiguous") = AmbiguousTimePolicy::Reject,
          nb::arg("nonexistent") = NonexistentTimePolicy::Reject);
    m.def("_temporal_resolve",
          [](const PyRuntimeGlobalState &state, CivilDateTime local,
             ZoneId zone, AmbiguousTimePolicy ambiguous,
             NonexistentTimePolicy nonexistent) {
              const GlobalStateView view = state.checked();
              return resolve(
                  local, zone, time_zone_provider(view),
                  ambiguous, nonexistent);
          },
          nb::arg("state"), nb::arg("local"), nb::arg("zone"),
          nb::arg("ambiguous") = AmbiguousTimePolicy::Reject,
          nb::arg("nonexistent") = NonexistentTimePolicy::Reject);
    m.def("_temporal_convert_zone",
          [](GlobalState &state, ZonedDateTime value, ZoneId zone) {
              return convert_zone(
                  value, zone, time_zone_provider(state.view()));
          });
    m.def("_temporal_convert_zone",
          [](const PyRuntimeGlobalState &state, ZonedDateTime value,
             ZoneId zone) {
              const GlobalStateView view = state.checked();
              return convert_zone(
                  value, zone, time_zone_provider(view));
          });
    m.def("_temporal_checked_add_zoned",
          [](GlobalState &state, ZonedDateTime value,
             Duration delta) {
              return checked_add(
                  value, delta, time_zone_provider(state.view()));
          });
    m.def("_temporal_checked_add_zoned",
          [](const PyRuntimeGlobalState &state, ZonedDateTime value,
             Duration delta) {
              const GlobalStateView view = state.checked();
              return checked_add(
                  value, delta, time_zone_provider(view));
          });
    static PyGetSetDef py_ts_getset[] = {
        {"value", &py_ts_raw_get<&PyTimeSeries::value>, nullptr,
         "The current Python value, or None when the input is invalid.",
         nullptr},
        {"delta_value", &py_ts_raw_get<&PyTimeSeries::delta_value>, nullptr,
         "The change observed in the current evaluation cycle.", nullptr},
        {"modified", &py_ts_raw_get<&PyTimeSeries::modified>, nullptr,
         "Whether the input ticked in the current evaluation cycle.", nullptr},
        {"valid", &py_ts_raw_get<&PyTimeSeries::valid>, nullptr,
         "Whether the input currently has a usable value.", nullptr},
        {nullptr, nullptr, nullptr, nullptr, nullptr},
    };
    static PyType_Slot py_ts_slots[] = {
        {Py_tp_getset, static_cast<void *>(py_ts_getset)},
        {Py_tp_getattro, reinterpret_cast<void *>(&py_ts_getattro)},
        {0, nullptr},
    };
    nb::class_<PyTimeSeries>(
        m, "TimeSeries", nb::type_slots(py_ts_slots),
        "A read-only, callback-scoped native time-series input view.\n\n"
        "Use value for the current value, delta_value for the current change, "
        "and modified to determine whether the input ticked this cycle. "
        "Collection views expose child and change-oriented methods. The view "
        "expires when the node callback returns and must not be retained.")
        .def_prop_ro("_kind", [](const PyTimeSeries &self) { return static_cast<int>(self.kind()); })
        .def_prop_ro("owning_node", &PyTimeSeries::owning_node,
                     "The node consuming this input.")
        .def_prop_ro("owning_graph", &PyTimeSeries::owning_graph,
                     "The graph containing the consuming node.")
        .def_prop_ro("parent_input", &PyTimeSeries::parent_input,
                     "The read-only structural parent input, or None at the public root.")
        .def_prop_ro("has_parent_input", &PyTimeSeries::has_parent_input,
                     "Whether this input has a public structural parent.")
        .def_prop_ro("bound", &PyTimeSeries::bound,
                     "Whether this input projection is completely bound.")
        .def_prop_ro("has_peer", &PyTimeSeries::has_peer,
                     "Whether this input is directly bound to an output peer.")
        .def_prop_ro("output", &PyTimeSeries::bound_output,
                     "The directly bound read-only output peer, or None.")
        .def("is_reference", &PyTimeSeries::is_reference,
             "Return whether this input carries a time-series reference.")
        // hgraph's runtime activity control: a node may passivate/reactivate
        // its own input subscription (the C++ In views expose the same).
        .def("make_passive",
             [](PyTimeSeries &self) {
                 self.require_alive();
                 self.view.make_passive();
             },
             "Stop this input from scheduling its node when it ticks.")
        .def("make_active",
             [](PyTimeSeries &self) {
                 self.require_alive();
                 self.view.make_active();
             },
             "Resume scheduling the node when this input ticks.")
        // The activity STATE query completing the trio (upstream parity —
        // the annotation-class ABC surface is deliberately not replicated,
        // but instance behaviour must be: ruling 2026-08-01).
        .def_prop_ro("active",
                     [](const PyTimeSeries &self) {
                         self.require_alive();
                         return self.view.active();
                     },
                     "Whether ticks on this input currently schedule its node.")
        // value/delta_value/modified/valid are raw tp_getset slots above —
        // a def_prop_ro here would REPLACE the raw descriptor in the type
        // dictionary and silently restore the vectorcall path.
        .def_prop_ro("invalidated", &PyTimeSeries::invalidated,
                     "Whether a directly bound scalar input lost its valid value in the current cycle.")
        .def_prop_ro("all_valid", &PyTimeSeries::all_valid,
                     "Whether every direct child currently has a value.")
        .def_prop_ro("size", &PyTimeSeries::window_size,
                     "The configured tick count or duration of a window input.")
        .def_prop_ro("min_size", &PyTimeSeries::window_min_size,
                     "The configured minimum tick count or duration of a window input.")
        .def_prop_ro("value_times", &PyTimeSeries::value_times,
                     "A NumPy-compatible datetime64 buffer containing window evaluation times.")
        .def_prop_ro("first_modified_time", &PyTimeSeries::first_modified_time,
                     "The evaluation time of the oldest value retained by a window input.")
        .def_prop_ro("window_delta", &PyTimeSeries::window_delta,
                     "The structured window change this cycle, or None while idle.")
        .def_prop_ro("has_removed_value", &PyTimeSeries::has_removed_value,
                     "Whether a window value was evicted in the current cycle.")
        .def_prop_ro("removed_value", &PyTimeSeries::removed_value,
                     "The window value evicted in the current cycle, or None.")
        .def_prop_ro("last_modified_time", &PyTimeSeries::last_modified_time,
                     "The evaluation time of the most recent tick.")
        .def("added", &PyTimeSeries::added,
             "Return values added to a set in the current cycle.")
        .def("removed", &PyTimeSeries::removed,
             "Return values removed from a set in the current cycle.")
        .def("was_added", &PyTimeSeries::was_added, nb::arg("item"),
             "Return whether a set value was added in the current cycle.")
        .def("was_removed", &PyTimeSeries::was_removed, nb::arg("item"),
             "Return whether a set value was removed in the current cycle.")
        .def("keys", &PyTimeSeries::keys,
             "Return the current keys or field names of a collection input.")
        .def("items", &PyTimeSeries::items,
             "Return the current key/child-input pairs of a collection input.")
        .def("modified_keys", &PyTimeSeries::modified_keys,
             "Return collection keys modified in the current cycle.")
        .def("modified_items", &PyTimeSeries::modified_items,
             "Return key/value pairs modified in the current cycle.")
        .def("modified_values", &PyTimeSeries::modified_values,
             "Return collection values modified in the current cycle.")
        .def("valid_keys", &PyTimeSeries::valid_keys,
             "Return collection keys whose child inputs are valid.")
        .def("valid_items", &PyTimeSeries::valid_items,
             "Return collection key/child-input pairs whose children are valid.")
        .def("valid_values", &PyTimeSeries::valid_values,
             "Return valid collection child inputs.")
        .def("added_keys", &PyTimeSeries::added_keys,
             "Return dictionary keys, or dynamic-list indices, added in the current cycle.")
        .def("added_items", &PyTimeSeries::added_items,
             "Return dictionary key / dynamic-list index and child-input pairs added in the current cycle.")
        .def("added_values", &PyTimeSeries::added_values,
             "Return dictionary or dynamic-list child inputs added in the current cycle.")
        .def("values", &PyTimeSeries::values,
             "Return the current child values of a collection input.")
        .def_prop_ro("size_modified", &PyTimeSeries::size_modified,
                     "New TSL length when it changed this cycle, otherwise None.")
        .def("removed_keys", &PyTimeSeries::removed_keys,
             "Return dictionary keys, or dynamic-list indices, removed in the current cycle.")
        .def("removed_items", &PyTimeSeries::removed_items,
             "Return dictionary key / dynamic-list index and child-input pairs removed in the current cycle.")
        .def("removed_values", &PyTimeSeries::removed_values,
             "Return dictionary or dynamic-list child inputs removed in the current cycle.")
        .def("get", &PyTimeSeries::get, nb::arg("key"),
             "Return a dictionary child input, or None when the key is absent.")
        .def_prop_ro("key_set", &PyTimeSeries::key_set,
                     "A zero-copy set view over the keys of a dictionary input.")
        .def("key_from_value", &PyTimeSeries::key_from_value, nb::arg("value"),
             "Return the dictionary key, list index, or bundle field name for a child input.")
        .def("__getitem__", &PyTimeSeries::child_at, nb::arg("key"))
        .def_prop_ro("as_schema", [](nb::object self_obj) -> nb::object {
            auto &self = nb::cast<PyTimeSeries &>(self_obj);
            if (self.kind() != TSTypeKind::TSB)
            {
                throw nb::attribute_error("as_schema");
            }
            return self_obj;
        }, "The same bundle input viewed through its declared schema.")
        // Bundle field access by name (and ``as_schema``) is served by the
        // native ``tp_getattro`` slot registered above, not a ``__getattr__``.
        .def("__contains__", &PyTimeSeries::contains, nb::arg("key"))
        .def("__len__", &PyTimeSeries::size)
        .def("__iter__", [](const PyTimeSeries &self) -> nb::object {
            nb::object source;
            switch (self.kind())
            {
                case TSTypeKind::TSD: source = self.keys(); break;
                case TSTypeKind::TSL:
                case TSTypeKind::TSB:
                case TSTypeKind::TSS: source = self.values(); break;
                default: throw nb::type_error("this time-series kind is not iterable");
            }
            PyObject *iterator = PyObject_GetIter(source.ptr());
            if (iterator == nullptr) { nb::raise_python_error(); }
            return nb::steal(iterator);
        })
        .def("__str__", [](const PyTimeSeries &self) { return nb::str(self.value()); })
        .def("__repr__", [](const PyTimeSeries &self) { return nb::str("TimeSeries({})").format(self.value()); });
    m.def("_set_cmp_result_enum", [](nb::object enum_class) { cmp_result_enum_slot() = std::move(enum_class); });
    m.def("_set_divide_by_zero_enum",
          [](nb::object enum_class) { divide_by_zero_enum_slot() = std::move(enum_class); });
    m.def("_set_to_table_mode_enum",
          [](nb::object enum_class) { to_table_mode_enum_slot() = std::move(enum_class); });
    m.def("_set_removed_sentinel", [](nb::object sentinel) { PyTimeSeries::removed_slot() = std::move(sentinel); });
    m.def("_set_remove_if_exists_sentinel",
          [](nb::object sentinel) { remove_if_exists_sentinel_slot() = std::move(sentinel); });
    m.def("_set_null_sentinel",
          [](nb::object sentinel) { python_bridge::null_sentinel_slot() = std::move(sentinel); });
    m.def("_set_removed_class", [](nb::object cls) { python_bridge::removed_class_slot() = std::move(cls); });
    m.def("_set_set_delta_class", [](nb::object cls) { python_bridge::set_delta_class_slot() = std::move(cls); });
    m.def("_set_delta_shaper", [](nb::object fn) { python_bridge::delta_shaper_slot() = std::move(fn); });
    nb::class_<PyArrowStream>(m, "ArrowStream")
        .def("__arrow_c_stream__",
             [](const PyArrowStream &self, nb::handle) { return self.capsule(); },
             nb::arg("requested_schema") = nb::none());
    nb::class_<PySeriesArray>(m, "ArrowSeriesArray")
        .def("__arrow_c_array__",
             [](const PySeriesArray &self, nb::handle) { return self.arrow_c_array(); },
             nb::arg("requested_schema") = nb::none());
    install_value_conversion_hooks(m);   // bind module-owned conversion onto the type-erased ops
    // Wiring-time scalar values as one list-of-Any (part of node identity).
    m.def("any_list", [](nb::list values) {
        auto &registry = TypeRegistry::instance();
        const auto *schema  = registry.mutable_list(registry.any());
        const auto type = ValuePlanFactory::instance().type_for(schema);
        Value      result{type};
        MutableListView list{result.begin_mutation()};
        ReleasedReader reader;
        for (nb::handle item : values)
        {
            Value boxed_value{ValuePlanFactory::instance().type_for(registry.any())};
            MutableAnyView{boxed_value.begin_mutation()}.set(reader.read(item));
            list.push_back(boxed_value.view());
        }
        if (reader.differs())
        {
            for (std::size_t index = 0; index < list.size(); ++index) { reader.same(list.at(index).as_any().get()); }
        }
        return PyScalarValue{std::move(result), reader.finish()};
    });

    nb::class_<PyLogger>(
        m, "Logger",
        "A callback-scoped logging facade backed by the graph's native run logger.\n\n"
        "The normal Python logging emission methods, plus the two read-only "
        "level queries that guard them. Calls use logging-style percent "
        "interpolation and flow through LoggerView to the executor-owned "
        "spdlog logger. The view expires when the node callback returns.\n\n"
        "Deliberately absent: setLevel, because a node reconfiguring the run's "
        "logging is not something to enable from inside the graph; and the "
        "deprecated warn/fatal aliases, since warning and critical are the "
        "spellings to carry forward.")
        .def("debug",
             [](const PyLogger &self, nb::handle message, nb::args args,
                nb::kwargs kwargs) {
                 py_logger_emit(self, 1, message, args, kwargs);
             },
             nb::arg("msg"), nb::arg("args"), nb::arg("kwargs"),
             "Log msg with severity DEBUG through the native run logger.")
        .def("info",
             [](const PyLogger &self, nb::handle message, nb::args args,
                nb::kwargs kwargs) {
                 py_logger_emit(self, 2, message, args, kwargs);
             },
             nb::arg("msg"), nb::arg("args"), nb::arg("kwargs"),
             "Log msg with severity INFO through the native run logger.")
        .def("warning",
             [](const PyLogger &self, nb::handle message, nb::args args,
                nb::kwargs kwargs) {
                 py_logger_emit(self, 3, message, args, kwargs);
             },
             nb::arg("msg"), nb::arg("args"), nb::arg("kwargs"),
             "Log msg with severity WARNING through the native run logger.")
        .def("error",
             [](const PyLogger &self, nb::handle message, nb::args args,
                nb::kwargs kwargs) {
                 py_logger_emit(self, 4, message, args, kwargs);
             },
             nb::arg("msg"), nb::arg("args"), nb::arg("kwargs"),
             "Log msg with severity ERROR through the native run logger.")
        .def("exception",
             [](const PyLogger &self, nb::handle message, nb::args args,
                nb::object exc_info, nb::kwargs kwargs) {
                 // Declared rather than absorbed into **kwargs so it is visible
                 // to help(), IDEs and the surface audit, which is the whole of
                 // the released difference -- the emit path already honoured it
                 // (#810 item 3.4). Kept as an object so logging's tuple and
                 // exception spellings keep working beside the bool.
                 kwargs["exc_info"] = std::move(exc_info);
                 py_logger_emit(self, 4, message, args, kwargs, true);
             },
             nb::arg("msg"), nb::arg("args"), nb::arg("exc_info") = true,
             nb::arg("kwargs"),
             "Log msg with severity ERROR and current exception information.")
        .def("critical",
             [](const PyLogger &self, nb::handle message, nb::args args,
                nb::kwargs kwargs) {
                 py_logger_emit(self, 5, message, args, kwargs);
             },
             nb::arg("msg"), nb::arg("args"), nb::arg("kwargs"),
             "Log msg with severity CRITICAL through the native run logger.")
        .def("log",
             [](const PyLogger &self, int level, nb::handle message,
                nb::args args, nb::kwargs kwargs) {
                 py_logger_emit(self, python_log_level_to_native(level),
                                message, args, kwargs);
             },
             nb::arg("level"), nb::arg("msg"), nb::arg("args"),
             nb::arg("kwargs"),
             "Log msg at a standard numeric Python logging level through the native run logger.")
        .def("isEnabledFor",
             [](const PyLogger &self, int level) {
                 return self.checked().is_enabled_for(python_log_level_to_native(level));
             },
             nb::arg("level"),
             "Whether a record at this standard Python logging level would be "
             "emitted.\n\nThe guard idiom ``if logger.isEnabledFor(DEBUG):`` "
             "around an expensive message, answered against the run logger's "
             "own threshold.")
        .def("getEffectiveLevel",
             [](const PyLogger &self) {
                 return native_log_level_to_python(self.checked().effective_level());
             },
             "The run logger's threshold, on the standard Python logging "
             "scale.");

    nb::class_<PyEvalClock>(
        m, "EvaluationClock",
        "A callback-scoped view of graph evaluation time: the graph evaluation clock.\n\n"
        "Inject with CLOCK or EvaluationClock. It exposes logical evaluation "
        "time, mode-dependent current time, cycle duration, and the immediately "
        "following possible evaluation cycle. In simulation, now follows "
        "evaluation time; in real-time mode it represents wall-clock time.")
        .def_prop_ro("evaluation_time", [](const PyEvalClock &clock) { return clock.evaluation_time(); },
                     "The logical time of the current evaluation cycle.")
        .def_prop_ro("now", [](const PyEvalClock &clock) { return clock.now(); },
                     "The clock's current time for the active evaluation mode.")
        .def_prop_ro("cycle_time", [](const PyEvalClock &clock) { return clock.cycle_time(); },
                     "Elapsed wall time since the current cycle began.")
        .def_prop_ro("next_cycle_evaluation_time",
                     [](const PyEvalClock &clock) { return clock.next_cycle_evaluation_time(); },
                     "The logical time immediately following this evaluation "
                     "cycle (evaluation_time + MIN_TD).");
    nb::class_<PyEvaluationEngineApi>(
        m, "EvaluationEngineApi",
        "A callback-scoped control view for the running graph executor.\n\n"
        "Inject this type into a Python node to inspect the run interval, "
        "request a graceful stop, or schedule one-shot cycle-boundary "
        "notifications. Do not retain the view after the callback returns.")
        // One-shot cycle-boundary notifications: python sugar over the
        // C++-primary EngineControlView facility (C++-first ruling; the
        // wrapper re-acquires the GIL because drains run outside the
        // cycle hold). Lifecycle observers themselves stay C++-only.
        .def("add_before_evaluation_notification",
             [](PyEvaluationEngineApi &self, nb::object fn) {
                 self.checked().add_before_evaluation_notification(
                     py_notification_thunk(std::move(fn), self.lease));
             },
             "Run a callable once before the next graph evaluation cycle.")
        .def("add_after_evaluation_notification",
             [](PyEvaluationEngineApi &self, nb::object fn) {
                 self.checked().add_after_evaluation_notification(
                     py_notification_thunk(std::move(fn), self.lease));
             },
             "Run a callable once after the current graph evaluation cycle.")
        .def_prop_ro("evaluation_mode", [](const PyEvaluationEngineApi &self) {
            switch (self.checked().mode())
            {
                case GraphExecutorMode::RealTime: return "real_time";
                case GraphExecutorMode::ExternallyDriven: return "externally_driven";
                case GraphExecutorMode::Simulation: break;
            }
            return "simulation";
        }, "The active execution mode: 'simulation', 'real_time' or 'externally_driven'.")
        .def_prop_ro("start_time", [](const PyEvaluationEngineApi &self) { return self.checked().start_time(); },
                     "The inclusive start of the configured run interval.")
        .def_prop_ro("end_time", [](const PyEvaluationEngineApi &self) { return self.checked().end_time(); },
                     "The exclusive end of the configured run interval.")
        .def_prop_ro("evaluation_clock", [](const PyEvaluationEngineApi &self) {
            return PyEvalClock{self.checked().evaluation_clock(), self.lease};
        }, "The callback-scoped clock for the running graph.")
        .def_prop_ro("is_stop_requested",
                     [](const PyEvaluationEngineApi &self) { return self.checked().stop_requested(); },
                     "Whether a graceful graph stop has been requested.")
        .def("request_engine_stop", [](const PyEvaluationEngineApi &self) { self.checked().request_stop(); },
             "Request a graceful stop after the current evaluation cycle.");
    nb::enum_<NodeKind>(m, "NodeType",
                        "The runtime role of a graph node.")
        .value("COMPUTE", NodeKind::Compute)
        .value("PUSH_SOURCE", NodeKind::PushSource)
        .value("PULL_SOURCE", NodeKind::PullSource)
        .value("SINK", NodeKind::Sink)
        .value("NESTED", NodeKind::Nested);
    nb::class_<PyGraph>(
        m, "Graph",
        "A read-only, callback-scoped view of a running graph.\n\n"
        "Graph views are supplied for inspection and diagnostics. Graph "
        "lifecycle is owned by the executor; retain identifiers rather than "
        "retaining this view beyond its callback.")
        .def_prop_ro("graph_id", [](const PyGraph &self) {
            const auto id = self.graph_id();
            nb::tuple result = nb::steal<nb::tuple>(
                PyTuple_New(static_cast<Py_ssize_t>(id.size())));
            for (std::size_t index = 0; index < id.size(); ++index)
            {
                if (PyTuple_SetItem(result.ptr(), static_cast<Py_ssize_t>(index),
                                    nb::cast(id[index]).release().ptr()) != 0)
                {
                    throw nb::python_error();
                }
            }
            return result;
        }, "The hierarchical numeric path identifying this graph.")
        .def_prop_ro("label", [](const PyGraph &self) {
            const GraphView graph = self.checked();
            const auto *schema = graph.schema();
            return schema != nullptr && schema->display_name != nullptr
                       ? std::string{schema->display_name}
                       : std::string{};
        }, "The graph's diagnostic display name.")
        .def_prop_ro("started", [](const PyGraph &self) {
            return self.checked().started();
        }, "Whether graph start has completed.")
        .def_prop_ro("is_started", [](const PyGraph &self) {
            return self.checked().started();
        }, "Compatibility spelling for whether graph start has completed.")
        .def_prop_ro("is_starting", [](const PyGraph &self) {
            return self.checked().is_starting();
        }, "Whether the graph is currently running its native start transition.")
        .def_prop_ro("is_stopping", [](const PyGraph &self) {
            return self.checked().is_stopping();
        }, "Whether the graph is currently running its native stop transition.")
        .def_prop_ro("evaluating", [](const PyGraph &self) {
            return self.checked().evaluating();
        }, "Whether the graph is currently evaluating a cycle.")
        .def_prop_ro("evaluation_clock", [](const PyGraph &self) {
            return PyEvalClock{self.checked().executor().evaluation_clock(), self.lease};
        }, "The callback-scoped clock shared by this graph's executor.")
        .def_prop_ro("parent_node", [](const PyGraph &self) -> nb::object {
            const GraphView graph = self.checked();
            if (!graph.is_nested()) { return nb::none(); }
            const NodeView parent = graph.as_nested().parent_node();
            return nb::cast(PyNode{parent.pointer(), NodeScheduler{}, self.lease});
        }, "The node owning this nested graph, or None for the root graph.")
        .def_prop_ro("traits", [](const PyGraph &self) {
            return PyTraits{TraitsView{self.checked().pointer()}, self.lease};
        }, "A read-only view of this graph's parent-chained traits.")
        .def_prop_ro("nodes", [](const PyGraph &self) {
            const GraphView graph = self.checked();
            nb::list result;
            for (std::size_t index = 0; index < graph.node_count(); ++index)
            {
                const NodeView node = graph.node_at(index);
                result.append(nb::cast(
                    PyNode{node.pointer(), NodeScheduler{}, self.lease}));
            }
            return result;
        }, "A snapshot list of callback-scoped views over this graph's nodes.");
    nb::class_<PyNode>(
        m, "Node",
        "A callback-scoped view of the currently running node.\n\n"
        "Inject with NODE to inspect identity or request scheduling. Runtime "
        "topology and lifecycle remain executor-owned, and this view must not "
        "be retained beyond the callback.")
        .def_prop_ro("node_ndx", [](const PyNode &self) { return self.checked().node_index(); },
                     "Compatibility alias for node_index.")
        .def_prop_ro("node_index", [](const PyNode &self) { return self.checked().node_index(); },
                     "The node's zero-based index within its graph.")
        .def_prop_ro("node_id", [](const PyNode &self) {
            const auto id = self.node_id();
            nb::tuple result = nb::steal<nb::tuple>(PyTuple_New(static_cast<Py_ssize_t>(id.size())));
            for (std::size_t index = 0; index < id.size(); ++index)
            {
                if (PyTuple_SetItem(result.ptr(), static_cast<Py_ssize_t>(index),
                                    nb::cast(id[index]).release().ptr()) != 0)
                {
                    throw nb::python_error();
                }
            }
            return result;
        }, "The hierarchical numeric path identifying this node.")
        .def_prop_ro("owning_graph_id", [](const PyNode &self) {
            const auto id = self.node_id();
            const std::size_t size = id.empty() ? 0 : id.size() - 1;
            nb::tuple result = nb::steal<nb::tuple>(PyTuple_New(static_cast<Py_ssize_t>(size)));
            for (std::size_t index = 0; index < size; ++index)
            {
                if (PyTuple_SetItem(result.ptr(), static_cast<Py_ssize_t>(index),
                                    nb::cast(id[index]).release().ptr()) != 0)
                {
                    throw nb::python_error();
                }
            }
            return result;
        }, "The hierarchical numeric path identifying the containing graph.")
        .def_prop_ro("label", [](const PyNode &self) { return std::string{self.checked().label()}; },
                     "The node's diagnostic display name.")
        .def_prop_ro("graph", [](const PyNode &self) {
            const GraphView graph = self.checked().graph();
            return PyGraph{graph.pointer(), self.lease};
        }, "The callback-scoped view of the containing graph.")
        .def_prop_ro("node_type", [](const PyNode &self) { return self.checked().node_kind(); },
                     "The runtime role of this node.")
        .def_prop_ro("started", [](const PyNode &self) { return self.checked().started(); },
                     "Whether node start has completed.")
        .def_prop_ro("is_started", [](const PyNode &self) { return self.checked().started(); },
                     "Compatibility spelling for whether node start has completed.")
        .def_prop_ro("is_starting", [](const PyNode &self) { return self.checked().is_starting(); },
                     "Whether the node is currently running its native start callback.")
        .def_prop_ro("is_stopping", [](const PyNode &self) { return self.checked().is_stopping(); },
                     "Whether the node is currently running its native stop callback.")
        .def_prop_ro("has_input", [](const PyNode &self) { return self.checked().has_input(); },
                     "Whether the node owns an input time-series tree.")
        .def_prop_ro("has_output", [](const PyNode &self) { return self.checked().has_output(); },
                     "Whether the node owns an output time-series tree.")
        .def_prop_ro("scalars", [](const PyNode &self) -> nb::object {
            const NodeView node = self.checked();
            return node.has_scalars() ? diagnostic_value_to_py(node.scalars())
                                      : nb::none();
        }, "The node's decoded native scalar configuration, or None.")
        .def_prop_ro("input", [](const PyNode &self) -> nb::object {
            const NodeView node = self.checked();
            if (!node.has_input()) { return nb::none(); }
            return nb::cast(PyTimeSeries{
                node.input(node.graph().evaluation_time()), self.lease});
        }, "The read-only root input tree, or None.")
        .def_prop_ro("inputs", [](const PyNode &self) -> nb::object {
            const NodeView node = self.checked();
            if (!node.has_input()) { return nb::none(); }
            PyTimeSeries root{
                node.input(node.graph().evaluation_time()), self.lease};
            if (root.checked().schema()->kind != TSTypeKind::TSB)
            {
                nb::dict only;
                only[nb::str("input")] = nb::cast(std::move(root));
                return only;
            }
            nb::dict result;
            auto bundle = root.checked().as_bundle();
            const auto items = bundle.items();
            for (auto &&[name, child] : items)
            {
                result[nb::str(name.data(), name.size())] = nb::cast(
                    root.collection_child(
                        std::move(child), nb::str(name.data(), name.size())));
            }
            return result;
        }, "A mapping of native input field names to read-only child views.")
        .def_prop_ro("output", [](const PyNode &self) -> nb::object {
            const NodeView node = self.checked();
            if (!node.has_output()) { return nb::none(); }
            const DateTime now = node.graph().evaluation_time();
            return nb::cast(PyReadOnlyOutput{PyOutput{
                node.output(now).handle(), now, NodeScheduler{}, self.lease}});
        }, "The node's read-only output tree, or None.")
        .def_prop_ro("recordable_state", [](const PyNode &self) -> nb::object {
            const NodeView node = self.checked();
            if (!node.has_recordable_state()) { return nb::none(); }
            const DateTime now = node.graph().evaluation_time();
            return nb::cast(PyReadOnlyOutput{PyOutput{
                node.recordable_state(now).handle(), now, NodeScheduler{}, self.lease}});
        }, "The node's read-only recordable-state output, or None.")
        .def_prop_ro("error_output", [](const PyNode &self) -> nb::object {
            const NodeView node = self.checked();
            if (!node.has_error_output()) { return nb::none(); }
            const DateTime now = node.graph().evaluation_time();
            return nb::cast(PyReadOnlyOutput{PyOutput{
                node.error_output(now).handle(), now, NodeScheduler{}, self.lease}});
        }, "The node's read-only error output, or None.")
        .def_prop_ro("scheduler", [](const PyNode &self) -> nb::object {
            const NodeView node = self.checked();
            if (!node.has_scheduler()) { return nb::none(); }
            return nb::cast(PySchedulerState{
                py_scheduler_for_node(node, node.graph().evaluation_time()),
                self.lease});
        }, "Read-only scheduling state for this node, or None.")
        .def("notify_next_cycle", &PyNode::notify_next_cycle,
             "Schedule this node for the next evaluation cycle.");
    nb::class_<PySchedulerState>(
        m, "SchedulerState",
        "A read-only, callback-scoped scheduler state used for diagnostics.")
        .def_prop_ro("next_scheduled_time", [](const PySchedulerState &self) {
            return self.checked().next_scheduled_time();
        }, "The earliest pending evaluation time, or MIN_DT when empty.")
        .def_prop_ro("is_scheduled", [](const PySchedulerState &self) {
            return self.checked().is_scheduled();
        }, "Whether this node has an outstanding schedule.")
        .def_prop_ro("is_scheduled_now", [](const PySchedulerState &self) {
            return self.checked().is_scheduled_now();
        }, "Whether this node is scheduled for the current cycle.")
        .def("has_tag", [](const PySchedulerState &self, const std::string &tag) {
            return self.checked().has_tag(tag);
        }, nb::arg("tag"), "Return whether a pending event has this tag.");
    nb::class_<PyScheduler>(
        m, "Scheduler",
        "A callback-scoped scheduler for the current node.\n\n"
        "This is the current node's scheduler. Inject with SCHEDULER. A tagged "
        "schedule replaces the existing event "
        "with the same tag; reset() cancels outstanding schedules.")
        // hgraph's SCHEDULER.schedule(when: datetime | timedelta, tag=None,
        // on_wall_clock=False). Two overloads distinguish absolute times from
        // relative deltas; a non-empty tag replaces any prior event under it.
        .def("schedule",
             [](const PyScheduler &self, DateTime when, std::optional<std::string> tag, bool on_wall_clock) {
                 self.checked().schedule(when, std::move(tag), on_wall_clock);
             },
             nb::arg("when"), nb::arg("tag") = nb::none(), nb::arg("on_wall_clock") = false,
             "Schedule at an absolute evaluation time.")
        .def("schedule",
             [](const PyScheduler &self, TimeDelta delta, std::optional<std::string> tag, bool on_wall_clock) {
                 self.checked().schedule(delta, std::move(tag), on_wall_clock);
             },
             nb::arg("when"), nb::arg("tag") = nb::none(), nb::arg("on_wall_clock") = false,
             "Schedule after a duration relative to the current evaluation time.")
        .def_prop_ro("next_scheduled_time",
                     [](const PyScheduler &self) { return self.checked().next_scheduled_time(); },
                     "The earliest pending evaluation time, or MIN_DT when empty.")
        .def("reset", [](const PyScheduler &self) { self.checked().reset(); },
             "Cancel every outstanding schedule for this node.")
        .def("has_tag", [](const PyScheduler &self, const std::string &tag) { return self.checked().has_tag(tag); },
             nb::arg("tag"),
             "Return whether an event is currently scheduled under the tag.")
        .def("pop_tag", [](const PyScheduler &self, const std::string &tag,
                           nb::object fallback) -> nb::object {
            const NodeScheduler scheduler = self.checked();
            if (!scheduler.has_tag(tag)) { return fallback; }
            return nb::cast(scheduler.pop_tag(tag));
        }, nb::arg("tag"), nb::arg("default") = nb::none(),
        "Remove a tagged event and return its time, or the default when absent.")
        .def("un_schedule", [](const PyScheduler &self,
                               std::optional<std::string> tag) {
            const NodeScheduler scheduler = self.checked();
            if (tag.has_value()) { scheduler.un_schedule(*tag); }
            else { scheduler.un_schedule(); }
        }, nb::arg("tag") = nb::none(),
        "Cancel a tagged event, or the earliest pending event when tag is None.")
        .def_prop_ro("is_scheduled", [](const PyScheduler &self) { return self.checked().is_scheduled(); },
                     "Whether this node has any outstanding schedule.")
        .def_prop_ro("is_scheduled_now", [](const PyScheduler &self) { return self.checked().is_scheduled_now(); },
                     "Whether this node is scheduled for the current cycle.");
    }
}  // namespace hgraph::python_bridge
