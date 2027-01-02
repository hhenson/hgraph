#include "module_internal.h"

#include <hgraph/python/native_scalar_registration.h>
#include <hgraph/python/object_semantics.h>
#include <hgraph/python/ts_data_conversion.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/value/mutable_container_ops.h>
#include <hgraph/util/scope.h>
#include "py_carriers.h"   // PyValueType: the resolver hands back the DSL's ValueType carrier

#include <hgraph/lib/std/operators/arithmetic.h>
#include <hgraph/lib/std/operators/io.h>
#include <hgraph/lib/std/operators/impl/json_impl.h>
#include <hgraph/lib/std/operators/table.h>

#include <arrow/array.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/table.h>
#include <nanobind/stl/string.h>

#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <unordered_map>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph::python_bridge
{
    std::unordered_map<const ValueTypeMetaData *, nb::object> &enum_class_registry()
    {
        static auto *registry = new std::unordered_map<const ValueTypeMetaData *, nb::object>{};
        return *registry;
    }

    std::unordered_map<PyTypeObject *, EnumTypeEntry> &enum_type_registry()
    {
        static auto *registry = new std::unordered_map<PyTypeObject *, EnumTypeEntry>{};
        return *registry;
    }

    std::unordered_map<const ValueTypeMetaData *,
                       std::unordered_map<long long, nb::object>> &
    enum_to_python_registry()
    {
        static auto *registry = new std::unordered_map<
            const ValueTypeMetaData *, std::unordered_map<long long, nb::object>>{};
        return *registry;
    }

    std::unordered_map<const ValueTypeMetaData *,
                       std::unordered_map<std::string, long long>> &
    enum_from_python_registry()
    {
        static auto *registry = new std::unordered_map<
            const ValueTypeMetaData *, std::unordered_map<std::string, long long>>{};
        return *registry;
    }

    PyObj::PyObj(nb::object value) noexcept
        : object(value.release().ptr())
    {
    }

    PyObj::PyObj(const PyObj &other) noexcept
        : object(other.object)
    {
        if (object != nullptr)
        {
            nb::gil_scoped_acquire gil;
            Py_INCREF(object);
        }
    }

    PyObj::PyObj(PyObj &&other) noexcept
        : object(other.object)
    {
        other.object = nullptr;
    }

    PyObj &PyObj::operator=(const PyObj &other) noexcept
    {
        if (this == &other) { return *this; }
        PyObj copy{other};
        std::swap(object, copy.object);
        return *this;
    }

    PyObj &PyObj::operator=(PyObj &&other) noexcept
    {
        std::swap(object, other.object);
        return *this;
    }

    PyObj::~PyObj()
    {
        if (object != nullptr)
        {
            nb::gil_scoped_acquire gil;
            Py_DECREF(object);
        }
    }

    nb::object PyObj::get() const { return nb::borrow(nb::handle(object)); }

    bool operator==(const PyObj &lhs, const PyObj &rhs) noexcept
    {
        if (lhs.object == rhs.object) { return true; }
        if (lhs.object == nullptr || rhs.object == nullptr) { return false; }
        nb::gil_scoped_acquire gil;
        // Opaque values that cannot be hashed use identity hashes. A bucket
        // collision must not turn their symbolic equality into a value test.
        if (object_hash(lhs.object) != object_hash(rhs.object)) { return false; }
        const int result = PyObject_RichCompareBool(lhs.object, rhs.object, Py_EQ);
        // This scalar comparator is a noexcept boundary. Failed comparisons
        // mean distinct values and must not leak PyErr into the wiring call.
        if (result < 0) { PyErr_Clear(); }
        return result == 1;
    }


    namespace
    {
        struct PyJsonValue
        {
            Value value;
        };

        [[nodiscard]] Value python_to_json(nb::handle source)
        {
            using namespace stdlib::json_tree;

            if (nb::isinstance<PyJsonValue>(source))
            {
                return Value{nb::cast<const PyJsonValue &>(source).value.view()};
            }
            if (source.is_none()) { return box(Value{}); }
            if (nb::isinstance<nb::bool_>(source))
            {
                return box(Value{Bool{nb::cast<bool>(source)}});
            }
            if (nb::isinstance<nb::int_>(source))
            {
                return box(Value{Int{nb::cast<Int>(source)}});
            }
            if (nb::isinstance<nb::float_>(source))
            {
                return box(Value{Float{nb::cast<Float>(source)}});
            }
            if (nb::isinstance<nb::str>(source))
            {
                return box(Value{Str{nb::cast<std::string>(source)}});
            }
            if (nb::isinstance<nb::list>(source) || nb::isinstance<nb::tuple>(source))
            {
                ListBuilder items{json_value_binding()};
                for (nb::handle item : source)
                {
                    Value node = python_to_json(item);
                    items.push_back_copy(node.view().data());
                }
                return box(items.build());
            }
            if (nb::isinstance<nb::dict>(source))
            {
                const auto str_binding = ValuePlanFactory::instance().type_for(
                    scalar_descriptor<Str>::value_meta());
                MapBuilder entries{str_binding, json_value_binding()};
                for (auto [key, item] : nb::cast<nb::dict>(source))
                {
                    if (!nb::isinstance<nb::str>(key))
                    {
                        throw nb::type_error("JSON object keys must be strings");
                    }
                    Value native_key{Str{nb::cast<std::string>(key)}};
                    Value node = python_to_json(item);
                    entries.set_item_copy(native_key.view().data(), node.view().data());
                }
                return box(entries.build());
            }
            throw nb::type_error(
                "JSON values must be None, bool, int, float, str, list, tuple, or dict");
        }

        [[nodiscard]] nb::object json_to_python_value(const ValueView &source)
        {
            using namespace stdlib::json_tree;

            if (!source.valid()) { return nb::none(); }
            if (source.schema() == json_meta())
            {
                const ValueView inner = unbox(source);
                return inner.valid() ? json_to_python_value(inner) : nb::none();
            }
            if (const auto *lazy = try_lazy(source))
            {
                Value materialized = lazy->materialize();
                return json_to_python_value(materialized.view());
            }
            if (source.is_any())
            {
                const ValueView inner = source.as_any().get();
                return inner.valid() ? json_to_python_value(inner) : nb::none();
            }
            switch (source.schema()->value_kind())
            {
                case ValueTypeKind::Atomic:
                    return python_bridge::to_python(source.binding(), source.data());
                case ValueTypeKind::List: {
                    nb::list result;
                    for (const ValueView item : source.as_list())
                    {
                        result.append(json_to_python_value(item));
                    }
                    return result;
                }
                case ValueTypeKind::Map: {
                    nb::dict result;
                    for (const auto [key, item] : source.as_map())
                    {
                        result[value_to_py(key)] = json_to_python_value(item);
                    }
                    return result;
                }
                default:
                    throw nb::type_error("native JSON contains an unsupported value kind");
            }
        }

        [[nodiscard]] std::string json_encode_value(const PyJsonValue &value)
        {
            std::string result;
            stdlib::json_tree::encode(value.value.view(), result);
            return result;
        }

        [[nodiscard]] const ValueCallableOps &python_value_callable_ops()
        {
            static const ValueCallableOps ops{
                .invoke = [](const void *context, std::span<const ValueCallArg> args,
                             const ValueTypeMetaData *output_schema) {
                    nb::gil_scoped_acquire gil;
                    const auto &callable = *static_cast<const PyObj *>(context);
                    std::size_t positional_count = 0;
                    for (const ValueCallArg &arg : args)
                    {
                        if (arg.name.empty()) { ++positional_count; }
                    }
                    nb::tuple positional = nb::steal<nb::tuple>(
                        PyTuple_New(static_cast<Py_ssize_t>(positional_count)));
                    if (!positional.is_valid()) { throw nb::python_error(); }
                    nb::dict keywords;
                    std::size_t index = 0;
                    for (const ValueCallArg &arg : args)
                    {
                        nb::object value = value_to_py(arg.view());
                        if (arg.name.empty())
                        {
                            if (PyTuple_SetItem(positional.ptr(), static_cast<Py_ssize_t>(index++),
                                                value.release().ptr()) != 0)
                            {
                                throw nb::python_error();
                            }
                        }
                        else { keywords[nb::str(arg.name.data(), arg.name.size())] = std::move(value); }
                    }
                    nb::object result = nb::steal<nb::object>(
                        PyObject_Call(callable.get().ptr(), positional.ptr(), keywords.ptr()));
                    if (!result.is_valid()) { throw nb::python_error(); }
                    if (result.is_none() || output_schema == nullptr) { return Value{}; }
                    return py_to_value_as(result, output_schema);
                },
                .output_schema = [](const void *context) -> const ValueTypeMetaData * {
                    // The callable's declared result type: ``apply(fn, ...)``
                    // resolves its output from it when the call requests
                    // none (RFC 0033, PR E; was an operator-name branch).
                    nb::gil_scoped_acquire gil;
                    const auto &callable = *static_cast<const PyObj *>(context);
                    return fallback_on_exception(static_cast<const ValueTypeMetaData *>(nullptr), [&] {
                        nb::object signature = nb::module_::import_("inspect").attr("signature")(
                            callable.get(), nb::arg("eval_str") = true);
                        nb::object annotation = signature.attr("return_annotation");
                        if (annotation.is(signature.attr("empty"))) { return static_cast<const ValueTypeMetaData *>(nullptr); }
                        return python_annotation_schema(annotation);
                    });
                },
            };
            return ops;
        }

        [[nodiscard]] ValueCallable python_value_callable(nb::handle source)
        {
            if (PyCallable_Check(source.ptr()) == 0)
            {
                throw nb::type_error("expected a callable value");
            }
            auto record = std::make_shared<PyObj>(nb::borrow<nb::object>(source));
            return ValueCallable{
                .ops      = &python_value_callable_ops(),
                .owner    = record,
                .context  = record.get(),
                .identity = source.ptr(),
                .variadic = true,
            };
        }
    }  // namespace

    const ValueTypeMetaData *python_annotation_schema(nb::handle annotation)
    {
        const nb::object &resolver = python_bridge::python_annotation_schema_resolver_slot();
        if (!resolver.is_valid() || resolver.is_none() || !annotation.is_valid()) { return nullptr; }
        return fallback_on_exception(static_cast<const ValueTypeMetaData *>(nullptr), [&]() -> const ValueTypeMetaData * {
            nb::object resolved = resolver(annotation);
            return resolved.is_none() ? nullptr : nb::cast<PyValueType &>(resolved).meta;
        });
    }

    namespace
    {

        struct PythonDateTimeTypes
        {
            nb::handle datetime;
            nb::handle date;
            nb::handle time;
            nb::handle timedelta;
        };

        [[nodiscard]] const PythonDateTimeTypes &python_datetime_types()
        {
            // The bridge can be built against Python's limited API, where the
            // datetime C API is unavailable. Keep borrowed handles backed by
            // deliberately leaked type references, as nanobind does for its
            // limited-API chrono caster.
            static auto *types = [] {
                nb::module_ module = nb::module_::import_("datetime");
                const auto leak_type = [&](const char *name) {
                    nb::object type = module.attr(name);
                    return type.release();
                };
                auto *result = new PythonDateTimeTypes{
                    .datetime  = leak_type("datetime"),
                    .date      = leak_type("date"),
                    .time      = leak_type("time"),
                    .timedelta = leak_type("timedelta"),
                };
                return result;
            }();
            return *types;
        }

        [[nodiscard]] Value box_python_object(
            nb::handle object,
            const ValueTypeMetaData *schema = TypeRegistry::instance().any())
        {
            Value boxed{ValuePlanFactory::instance().type_for(schema)};
            boxed.as_any().begin_mutation().set(
                Value{PyObj{nb::borrow<nb::object>(object)}});
            return boxed;
        }

        [[nodiscard]] std::size_t python_mro_distance(nb::handle source_class,
                                                      nb::handle registered_class)
        {
            nb::tuple mro = nb::cast<nb::tuple>(nb::getattr(source_class, "__mro__"));
            for (std::size_t index = 0; index < mro.size(); ++index)
            {
                if (mro[index].is(registered_class)) { return index; }
            }
            return std::numeric_limits<std::size_t>::max();
        }

        [[nodiscard]] const ValueTypeMetaData *select_python_bundle_schema(
            nb::handle object, std::span<const ValueTypeMetaData *const> permitted)
        {
            const nb::object source_class = nb::getattr(object, "__class__");
            std::vector<const ValueTypeMetaData *> candidates;
            std::size_t best_distance = std::numeric_limits<std::size_t>::max();
            for (const auto *schema : permitted)
            {
                const auto found = bundle_class_info_registry().find(schema);
                if (found == bundle_class_info_registry().end() ||
                    !found->second.type.is_valid() ||
                    !nb::isinstance(object, found->second.type))
                {
                    continue;
                }
                const auto distance = python_mro_distance(source_class, found->second.type);
                if (distance < best_distance)
                {
                    best_distance = distance;
                    candidates.clear();
                }
                if (distance == best_distance) { candidates.push_back(schema); }
            }
            if (candidates.empty()) { return nullptr; }
            if (candidates.size() == 1) { return candidates.front(); }

            // A non-frozen generic instance normally retains its alias.
            if (nb::hasattr(object, "__orig_class__"))
            {
                nb::object alias = nb::getattr(object, "__orig_class__");
                const ValueTypeMetaData *matched = nullptr;
                for (const auto *candidate : candidates)
                {
                    const auto &info = bundle_class_info_registry().at(candidate);
                    if (!info.specialization.is_valid()) { continue; }
                    const int equal = PyObject_RichCompareBool(
                        alias.ptr(), info.specialization.ptr(), Py_EQ);
                    if (equal < 0) { nb::raise_python_error(); }
                    if (equal == 0) { continue; }
                    if (matched != nullptr)
                    {
                        throw std::invalid_argument(
                            "Python structured scalar specialization is ambiguous");
                    }
                    matched = candidate;
                }
                if (matched != nullptr) { return matched; }
            }

            // Frozen dataclass generics cannot retain ``__orig_class__``.
            // Infer only at this schema-free boundary by comparing declared
            // fields with independently inferred value schemas.
            const ValueTypeMetaData *best = nullptr;
            std::size_t best_score = 0;
            bool ambiguous = false;
            for (const auto *candidate : candidates)
            {
                std::size_t score = 0;
                for (std::size_t index = 0; index < candidate->field_count; ++index)
                {
                    const ValueFieldMetaData &field = candidate->fields[index];
                    if (field.name == nullptr || !nb::hasattr(object, field.name)) { continue; }
                    nb::object field_value = nb::getattr(object, field.name);
                    if (field_value.is_none() || field_value.ptr() == object.ptr()) { continue; }
                    const Value inferred = py_to_value(field_value);
                    if (inferred.schema() == field.type)
                    {
                        score += 2;
                    }
                    else if (inferred.schema() != nullptr && field.type != nullptr &&
                             inferred.schema()->value_kind() == ValueTypeKind::Bundle &&
                             field.type->value_kind() == ValueTypeKind::Bundle &&
                             TypeRegistry::instance().value_is_a(inferred.schema(), field.type))
                    {
                        ++score;
                    }
                }
                if (best == nullptr || score > best_score)
                {
                    best = candidate;
                    best_score = score;
                    ambiguous = false;
                }
                else if (score == best_score)
                {
                    ambiguous = true;
                }
            }
            if (ambiguous)
            {
                throw std::invalid_argument(
                    "Python structured scalar schema inference is ambiguous");
            }
            return best;
        }

        [[nodiscard]] std::optional<Value> try_python_bundle_value(nb::handle object)
        {
            std::vector<const ValueTypeMetaData *> registered;
            registered.reserve(bundle_class_info_registry().size());
            for (const auto &[schema, info] : bundle_class_info_registry())
            {
                if (info.type.is_valid())
                {
                    registered.push_back(static_cast<const ValueTypeMetaData *>(schema));
                }
            }
            const auto *selected = select_python_bundle_schema(object, registered);
            return selected != nullptr
                       ? std::optional<Value>{py_to_value_as(object, selected)}
                       : std::nullopt;
        }

        [[nodiscard]] Value py_container_to_value(nb::handle object)
        {
            auto &registry      = TypeRegistry::instance();
            auto &factory       = ValuePlanFactory::instance();
            const bool detached = active_type_realization() == nullptr;

            if (nb::isinstance<nb::frozenset>(object) || nb::isinstance<nb::set>(object))
            {
                std::vector<Value> elements;
                for (nb::handle item : object) { elements.push_back(py_to_value(item)); }
                if (elements.empty()) { return box_python_object(object); }
                const auto *elem_schema = elements.front().schema();
                if (std::ranges::any_of(elements, [&](const Value &element) {
                        return element.schema() != elem_schema;
                    }))
                {
                    return box_python_object(object);
                }
                const auto set_type =
                    detached ? factory.scalar_type_for(registry.mutable_set(elem_schema))
                             : mutable_set_type(elements.front().binding());
                Value          value{set_type};
                MutableSetView set{value.begin_mutation()};
                for (const auto &element : elements) { set.add(element.view()); }
                return value;
            }
            if (nb::isinstance<nb::dict>(object))
            {
                std::vector<std::pair<Value, Value>> entries;
                for (auto [key, item] : nb::cast<nb::dict>(object))
                {
                    // Sequenced key-then-value evaluation (platform-independent).
                    Value converted_key  = py_to_value(key);
                    Value converted_item = py_to_value(item);
                    entries.emplace_back(std::move(converted_key), std::move(converted_item));
                }
                if (entries.empty()) { return box_python_object(object); }
                const auto *key_schema = entries.front().first.schema();
                const auto *val_schema = entries.front().second.schema();
                if (std::ranges::any_of(entries, [&](const auto &entry) {
                        return entry.first.schema() != key_schema ||
                               entry.second.schema() != val_schema;
                    }))
                {
                    return box_python_object(object);
                }
                const auto map_type =
                    detached ? factory.scalar_type_for(registry.mutable_map(key_schema, val_schema))
                             : mutable_map_type(entries.front().first.binding(),
                                                entries.front().second.binding());
                Value          value{map_type};
                MutableMapView map{value.begin_mutation()};
                for (const auto &[key, item] : entries) { map.set_item(key.view(), item.view()); }
                return value;
            }
            if (nb::isinstance<nb::tuple>(object))
            {
                std::vector<Value>                     elements;
                std::vector<bool>                      is_none;
                std::vector<const ValueTypeMetaData *> schemas;
                for (nb::handle item : object)
                {
                    is_none.push_back(item.is_none());
                    elements.push_back(py_to_value(item));
                    schemas.push_back(elements.back().schema());
                }
                if (elements.empty()) { return box_python_object(object); }
                const bool homogeneous = std::ranges::all_of(
                    elements, [&](const Value &element) {
                        return element.schema() == elements.front().schema();
                    });
                if (homogeneous)
                {
                    const auto *elem_schema = elements.front().schema();
                    const auto  elem_binding =
                        detached ? factory.scalar_type_for(elem_schema)
                                 : elements.front().binding();
                    const auto *tuple_schema = registry.list(elem_schema, 0, true);
                    ListBuilder builder{elem_binding, *tuple_schema};
                    builder.reserve(elements.size());
                    for (std::size_t index = 0; index < elements.size(); ++index)
                    {
                        if (is_none[index] && elem_schema->value_kind() == ValueTypeKind::Any)
                        {
                            builder.push_back(Value{elem_binding});
                        }
                        else
                        {
                            builder.push_back(std::move(elements[index]));
                        }
                    }
                    return builder.build();
                }
                const auto *tuple_schema = registry.tuple(schemas);
                ValueTypeRef tuple_binding{};
                if (detached)
                {
                    tuple_binding = factory.scalar_type_for(tuple_schema);
                }
                else
                {
                    std::vector<ValueTypeRef> bindings;
                    bindings.reserve(elements.size());
                    for (const auto &element : elements) { bindings.push_back(element.binding()); }
                    tuple_binding = factory.realized_composite_type_for(tuple_schema, bindings);
                }
                BundleBuilder builder{tuple_binding};
                for (std::size_t index = 0; index < elements.size(); ++index)
                {
                    if (!is_none[index]) { builder.set(index, std::move(elements[index])); }
                }
                return builder.build();
            }
            if (nb::isinstance<nb::list>(object))
            {
                std::vector<Value> elements;
                for (nb::handle item : object) { elements.push_back(py_to_value(item)); }
                if (elements.empty()) { return box_python_object(object); }
                const auto *elem_schema = elements.front().schema();
                if (std::ranges::any_of(elements, [&](const Value &element) {
                        return element.schema() != elem_schema;
                    }))
                {
                    return box_python_object(object);
                }
                const auto list_type =
                    detached ? factory.scalar_type_for(registry.mutable_list(elem_schema))
                             : mutable_list_type(elements.front().binding());
                Value           value{list_type};
                MutableListView list{value.begin_mutation()};
                for (const auto &element : elements) { list.push_back(element.view()); }
                return value;
            }
            throw nb::type_error("unsupported Python value for hgraph");
        }

    }  // namespace

    namespace
    {
        /** Exact builtin and bridge-carrier types schema-free conversion
            already knows: never worth a DSL round trip. */
        [[nodiscard]] bool conversion_knows_type(PyTypeObject *type) noexcept
        {
            return type == &PyBool_Type || type == &PyLong_Type || type == &PyFloat_Type ||
                   type == &PyUnicode_Type || type == &PyBytes_Type || type == &PyTuple_Type ||
                   type == &PyList_Type || type == &PyDict_Type || type == &PySet_Type ||
                   type == &PyFrozenSet_Type || type == Py_TYPE(Py_None) || type == &PyType_Type ||
                   type == &PyCFunction_Type;
        }

        /** Classes the DSL has been asked about in the current registry
            generation (registrations die with the metadata on reset). Each is
            held, so that no later class at its address counts as asked. */
        std::unordered_map<PyTypeObject *, nb::object> &asked_classes()
        {
            static auto *asked = new std::unordered_map<PyTypeObject *, nb::object>{};
            return *asked;
        }

        /**
         * A class the registries have never seen is typed by the DSL once per
         * registry generation, before conversion looks at the value: an Enum /
         * IntEnum / StrEnum registers its enum mapping, a CompoundScalar its
         * nominal Bundle, any other class its opaque nominal type -- exactly
         * as annotating ``TS[cls]`` would -- so ``const(Colour.RED)`` and
         * ``const(Row(...))`` infer their nominal types in the registry
         * (RFC 0033, PR E; replaces ``const``'s Python-side pre-registration).
         * A class the DSL cannot type is remembered as such and stays
         * ``object``. One set lookup per conversion on the hot path.
         */
        void ask_dsl_about(PyTypeObject *type)
        {
            static std::uint64_t asked_generation = 0;
            const std::uint64_t  generation       = TypeRegistry::instance().reset_generation();
            if (generation != asked_generation)
            {
                asked_generation = generation;
                // Releasing a class can run Python code that converts a value:
                // empty the map before the classes go.
                const auto released = std::exchange(asked_classes(), {});
            }
            const nb::handle python_type{reinterpret_cast<PyObject *>(type)};
            if (asked_classes().contains(type)) { return; }
            asked_classes().emplace(type, nb::borrow<nb::object>(python_type));
            // Suspend any active graph realization while the DSL registers an
            // unseen class so DSL-internal helper conversions remain detached.
            TypeRealizationScope suspend_realization{nullptr};
            static_cast<void>(python_annotation_schema(python_type));
        }
    }  // namespace

    Value py_to_value(nb::handle object)
    {
        std::optional<ScalarConversionGenerationScope> scalar_gen_scope;
        if (active_type_realization() == nullptr &&
            !active_scalar_conversion_generation().has_value())
        {
            scalar_gen_scope.emplace(
                TypeRegistry::instance().bundle_hierarchy_generation());
        }
        if (PyTypeObject *type = Py_TYPE(object.ptr()); !conversion_knows_type(type)) { ask_dsl_about(type); }
        // Preserve nominal Python enum identity before considering primitive
        // base classes: IntEnum and StrEnum deliberately satisfy isinstance
        // checks for int and str.  TS[EnumType] materialisation registers the
        // exact class and schema in this reverse index.
        if (const auto enumeration = enum_type_registry().find(Py_TYPE(object.ptr()));
            enumeration != enum_type_registry().end())
        {
            return py_to_value_as(object, enumeration->second.schema);
        }
        if (nb::isinstance<PyJsonValue>(object))
        {
            return Value{nb::cast<const PyJsonValue &>(object).value.view()};
        }
        if (nb::isinstance<nb::bool_>(object)) { return Value{Bool{nb::cast<bool>(object)}}; }
        if (nb::isinstance<nb::int_>(object)) { return Value{Int{nb::cast<Int>(object)}}; }
        if (nb::isinstance<nb::float_>(object)) { return Value{Float{nb::cast<Float>(object)}}; }
        if (nb::isinstance<nb::str>(object)) { return Value{Str{nb::cast<std::string>(object)}}; }
        if (nb::isinstance<nb::bytes>(object))
        {
            auto raw = nb::cast<nb::bytes>(object);
            return Value{Bytes{std::string{raw.c_str(), raw.size()}}};
        }
        const auto &date_time_types = python_datetime_types();
        if (nb::isinstance(object, date_time_types.datetime))
        {
            DateTime when;
            if (!nb::try_cast<DateTime>(object, when))
            {
                throw nb::type_error("invalid Python datetime value");
            }
            return Value{when};
        }
        if (nb::isinstance(object, date_time_types.date))
        {
            return Value{Date{std::chrono::year{nb::cast<int>(object.attr("year"))},
                              std::chrono::month{nb::cast<unsigned>(object.attr("month"))},
                              std::chrono::day{nb::cast<unsigned>(object.attr("day"))}}};
        }
        if (nb::isinstance(object, date_time_types.time))
        {
            return Value{python_conversion_traits<Time>::from_python(object)};
        }
        if (nb::isinstance(object, date_time_types.timedelta))
        {
            TimeDelta delta;
            if (!nb::try_cast<TimeDelta>(object, delta))
            {
                throw nb::type_error("invalid Python timedelta value");
            }
            return Value{delta};
        }
        if (const auto *native =
                python_bridge::native_scalar_type_for_value(object))
        {
            return py_to_value_as(object, native);
        }
        // Python classes are callable too, but are scalar data for dispatch,
        // context, and TS[object]. Only unregistered callable instances become
        // runtime callables during schema-free inference.
        if (PyType_Check(object.ptr()) == 0 && PyCallable_Check(object.ptr()) != 0)
        {
            // A registered bundle whose class defines ``__call__`` is not one.
            if (auto bundle = try_python_bundle_value(object)) { return std::move(*bundle); }
            return Value{python_value_callable(object)};
        }
        if (nb::hasattr(object, "__arrow_c_stream__"))
        {
            nb::object arrow_stream = object.attr("__arrow_c_stream__");
            if (PyCallable_Check(arrow_stream.ptr()) != 0) { return py_arrow_to_frame(object); }
        }
        if (nb::isinstance<PyOpaqueRef>(object)) { return Value{nb::cast<PyOpaqueRef &>(object).value.view()}; }
        if (cmp_result_enum_slot().is_valid() && nb::isinstance(object, cmp_result_enum_slot()))
        {
            return Value{static_cast<stdlib::CmpResult>(nb::cast<std::int64_t>(object.attr("value")))};
        }
        if (divide_by_zero_enum_slot().is_valid() && nb::isinstance(object, divide_by_zero_enum_slot()))
        {
            return Value{static_cast<stdlib::DivideByZero>(nb::cast<std::int64_t>(object.attr("value")))};
        }
        if (to_table_mode_enum_slot().is_valid() && nb::isinstance(object, to_table_mode_enum_slot()))
        {
            return Value{static_cast<stdlib::ToTableMode>(nb::cast<std::int64_t>(object.attr("value")))};
        }
        if (auto bundle = try_python_bundle_value(object)) { return std::move(*bundle); }
        if (nb::isinstance<nb::frozenset>(object) || nb::isinstance<nb::set>(object) ||
            nb::isinstance<nb::dict>(object) || nb::isinstance<nb::tuple>(object) ||
            nb::isinstance<nb::list>(object))
        {
            return py_container_to_value(object);
        }
        if (const auto *opaque = python_bridge::opaque_type_for_python(
                nb::handle(Py_TYPE(object.ptr()))))
        {
            return box_python_object(object, opaque);
        }
        return box_python_object(object);
    }

    nb::object PyArrowStream::capsule() const
    {
        auto reader = std::make_shared<arrow::TableBatchReader>(*frame.table);
        auto *stream = new ArrowArrayStream{};
        const auto status = arrow::ExportRecordBatchReader(std::move(reader), stream);
        if (!status.ok())
        {
            delete stream;
            throw std::runtime_error("arrow export failed: " + status.ToString());
        }
        return nb::steal(PyCapsule_New(stream, "arrow_array_stream", [](PyObject *object) {
            if (!PyCapsule_IsValid(object, "arrow_array_stream")) { return; }
            auto *raw = static_cast<ArrowArrayStream *>(PyCapsule_GetPointer(object, "arrow_array_stream"));
            if (raw != nullptr)
            {
                if (raw->release != nullptr) { raw->release(raw); }
                delete raw;
            }
        }));
    }

    bool &polars_frames_enabled()
    {
        static bool enabled = false;
        return enabled;
    }

    namespace
    {
        /* The user-boundary frame/series presentation lives PYTHON-side
           (hgraph._frame): naive-UTC timestamp columns and the optional
           polars form (issue #80). The bridge stays usable without the
           hgraph package (raw pyarrow passthrough). */
        [[nodiscard]] nb::object present_through(const char *hook, nb::object value)
        {
            nb::object presenter;
            try
            {
                presenter = nb::module_::import_("hgraph._frame").attr(hook);
            }
            catch (nb::python_error &)
            {
                return value;
            }
            return presenter(value);
        }
    }  // namespace

    nb::object frame_to_arrow_py(const Frame &frame)
    {
        if (!frame.has_value()) { return nb::none(); }
        nb::object stream = nb::cast(PyArrowStream{frame});
        return nb::module_::import_("pyarrow").attr("table")(stream);
    }

    nb::object frame_to_store_py(const Frame &frame)
    {
        if (!frame.has_value()) { return nb::none(); }
        return present_through("_present_store_frame", frame_to_arrow_py(frame));
    }

    nb::object frame_to_py(const Frame &frame)
    {
        if (!frame.has_value()) { return nb::none(); }
        return present_through("_present_frame", frame_to_arrow_py(frame));
    }

    Value py_arrow_to_frame(nb::handle object)
    {
        nb::object capsule = object.attr("__arrow_c_stream__")();
        auto *stream = static_cast<ArrowArrayStream *>(PyCapsule_GetPointer(capsule.ptr(), "arrow_array_stream"));
        if (stream == nullptr) { throw nb::type_error("expected an arrow_array_stream capsule"); }
        auto reader = arrow::ImportRecordBatchReader(stream);
        if (!reader.ok()) { throw std::runtime_error("arrow import failed: " + reader.status().ToString()); }
        auto table = arrow::Table::FromRecordBatchReader(reader->get());
        if (!table.ok()) { throw std::runtime_error("arrow read failed: " + table.status().ToString()); }
        return Value{Frame{.table = std::move(*table)}};
    }

    nb::object PySeriesArray::arrow_c_array() const
    {
        auto *c_array  = new ArrowArray{};
        auto *c_schema = new ArrowSchema{};
        const auto status = arrow::ExportArray(*series.array, c_array, c_schema);
        if (!status.ok())
        {
            delete c_array;
            delete c_schema;
            throw std::runtime_error("arrow array export failed: " + status.ToString());
        }
        const auto array_release = [](PyObject *object) {
            if (!PyCapsule_IsValid(object, "arrow_array")) { return; }
            auto *raw = static_cast<ArrowArray *>(PyCapsule_GetPointer(object, "arrow_array"));
            if (raw != nullptr) { if (raw->release != nullptr) { raw->release(raw); } delete raw; }
        };
        const auto schema_release = [](PyObject *object) {
            if (!PyCapsule_IsValid(object, "arrow_schema")) { return; }
            auto *raw = static_cast<ArrowSchema *>(PyCapsule_GetPointer(object, "arrow_schema"));
            if (raw != nullptr) { if (raw->release != nullptr) { raw->release(raw); } delete raw; }
        };
        nb::object schema_capsule = nb::steal(PyCapsule_New(c_schema, "arrow_schema", schema_release));
        nb::object array_capsule  = nb::steal(PyCapsule_New(c_array, "arrow_array", array_release));
        return nb::make_tuple(schema_capsule, array_capsule);
    }

    nb::object series_to_py(const Series &series)
    {
        if (!series.has_value()) { return nb::none(); }
        nb::object holder = nb::cast(PySeriesArray{series});
        nb::object array  = nb::module_::import_("pyarrow").attr("array")(holder);
        return present_through("_present_series", std::move(array));
    }

    Value py_arrow_to_series(nb::handle object)
    {
        nb::object pair = object.attr("__arrow_c_array__")();
        nb::tuple  capsules = nb::cast<nb::tuple>(pair);
        auto *c_schema = static_cast<ArrowSchema *>(
            PyCapsule_GetPointer(capsules[0].ptr(), "arrow_schema"));
        auto *c_array = static_cast<ArrowArray *>(
            PyCapsule_GetPointer(capsules[1].ptr(), "arrow_array"));
        if (c_schema == nullptr || c_array == nullptr)
        {
            throw nb::type_error("expected an (arrow_schema, arrow_array) capsule pair");
        }
        auto array = arrow::ImportArray(c_array, c_schema);
        if (!array.ok()) { throw std::runtime_error("arrow array import failed: " + array.status().ToString()); }
        return Value{Series{.array = std::move(*array)}};
    }

    nb::object value_to_py(const ValueView &view)
    {
        if (!view.valid()) { return nb::none(); }
        if (view.schema() == stdlib::json_tree::json_meta())
        {
            return nb::cast(PyJsonValue{Value{view}});
        }
        // Python conversion dispatches through the type-erased ops. Types
        // requiring module-owned wrappers install python_conversion_traits
        // hooks during module initialization.
        return python_bridge::to_python(view.binding(), view.data());
    }

    [[nodiscard]] const ValueTypeMetaData *python_bundle_source_schema(
        nb::handle object, const ValueTypeMetaData *declared)
    {
        if (declared == nullptr || !declared->is_named_bundle() ||
            declared->bundle_hierarchy == nullptr || declared->bundle_hierarchy->children.empty())
        {
            return declared;
        }

        const auto alternatives = TypeRegistry::instance().bundle_descendants(declared);
        nb::object source = nb::borrow<nb::object>(object);
        if (nb::isinstance<nb::dict>(source))
        {
            nb::dict map = nb::cast<nb::dict>(source);
            nb::str key{std::string{declared->bundle_discriminator()}.c_str()};
            if (!map.contains(key))
            {
                throw std::invalid_argument(
                    "polymorphic Bundle dictionaries require the configured type discriminator");
            }
            const auto requested = nb::cast<std::string>(map[key]);
            const ValueTypeMetaData *match = nullptr;
            for (const auto *alternative : alternatives)
            {
                if (alternative->matches_bundle_discriminator(requested))
                {
                    if (match != nullptr)
                    {
                        throw std::invalid_argument("polymorphic Bundle discriminator is ambiguous");
                    }
                    match = alternative;
                }
            }
            if (match == nullptr)
            {
                throw std::invalid_argument("polymorphic Bundle discriminator names no valid alternative");
            }
            return match;
        }

        if (const auto *selected = select_python_bundle_schema(source, alternatives))
        {
            return selected;
        }
        throw std::invalid_argument("value is not an instance of a closed Bundle alternative");
    }

    Value py_to_value_as(nb::handle object, const ValueTypeMetaData *meta)
    {
        if (meta == stdlib::json_tree::json_meta()) { return python_to_json(object); }
        if (meta != nullptr && meta->value_kind() == ValueTypeKind::Any)
        {
            Value boxed{ValuePlanFactory::instance().type_for(meta)};
            if (object.is_none()) { return boxed; }
            Value inferred = py_to_value(object);
            if (inferred.schema() == meta) { return inferred; }
            if (inferred.view().is_any())
            {
                const ValueView contained = inferred.as_any().get();
                if (contained.valid())
                {
                    boxed.as_any().begin_mutation().set(Value{contained});
                }
            }
            else
            {
                boxed.as_any().begin_mutation().set(std::move(inferred));
            }
            return boxed;
        }

        // A typed Frame owns two schemas in one Arrow representation:
        // element_type describes the columns and key_type describes the
        // field-wise hgraph entries in the Arrow schema metadata. Validate
        // those entries while the target schema is available.
        const bool frame_target = meta != nullptr && TypeRegistry::instance().is_frame(meta);
        // Detached scalars (active_type_realization() == nullptr) use the
        // single generation-independent scalar_type_for layout with no
        // TypeRealizationSnapshot capture. Inside an active graph realization,
        // conversions keep that snapshot untouched (hgraph#2665).
        const auto *snapshot = active_type_realization();
        Value result{};
        if (snapshot == nullptr)
        {
            std::optional<ScalarConversionGenerationScope> scalar_gen_scope;
            if (!active_scalar_conversion_generation().has_value())
            {
                scalar_gen_scope.emplace(
                    TypeRegistry::instance().bundle_hierarchy_generation());
            }
            const auto type = ValuePlanFactory::instance().scalar_type_for(meta);
            if (!type) { throw nb::type_error("schema has no canonical type"); }
            result = Value{type};
            python_bridge::assign_from_python(result.view(), object);
        }
        else
        {
            const auto canonical = ValuePlanFactory::instance().type_for(meta);
            const auto realized = snapshot->type_for(meta);
            const bool uses_realized_storage = realized && realized != canonical;
            const auto *storage_schema = uses_realized_storage
                                             ? meta
                                             : python_bundle_source_schema(object, meta);
            const auto type = uses_realized_storage
                                  ? realized
                                  : ValuePlanFactory::instance().type_for(storage_schema);
            if (!type) { throw nb::type_error("schema has no canonical type"); }
            result = Value{type};
            python_bridge::assign_from_python(result.view(), object);
        }
        if (frame_target)
        {
            const auto frame = result.view().checked_as<Frame>();
            const bool carries_metadata = frame.has_metadata();
            if (meta->key_type == nullptr && carries_metadata)
            {
                throw nb::type_error(
                    "row-only Frame input cannot carry hgraph Arrow metadata; "
                    "call without_frame_metadata() explicitly");
            }
            if (meta->key_type != nullptr && !carries_metadata)
            {
                throw nb::type_error(
                    "typed Frame input requires metadata encoded in the Arrow schema");
            }
            if (carries_metadata)
            {
                try
                {
                    (void)frame_metadata(frame, meta->key_type);
                }
                catch (const std::exception &error)
                {
                    throw nb::type_error(error.what());
                }
            }
        }
        return result;
    }

    void install_value_conversion_hooks(nb::module_ &module)
    {
        nb::class_<PyJsonValue>(
            module, "JSON",
            "A native dynamic JSON value. Graph access uses the JSON operators; "
            "to_python() explicitly materializes a Python value.")
            .def("__init__", [](nb::pointer_and_handle<PyJsonValue> self, nb::handle source) {
                new (self.p) PyJsonValue{python_to_json(source)};
            }, nb::arg("value"))
            .def("to_python", [](const PyJsonValue &self) {
                return json_to_python_value(self.value.view());
            })
            .def("__str__", &json_encode_value)
            .def("__repr__", [](const PyJsonValue &self) {
                return "JSON(" + nb::cast<std::string>(
                    nb::repr(json_to_python_value(self.value.view()))) + ")";
            })
            .def("__eq__", [](const PyJsonValue &self, nb::handle other) {
                return nb::isinstance<PyJsonValue>(other) &&
                       self.value.equals(nb::cast<const PyJsonValue &>(other).value);
            })
            .def("__hash__", [](const PyJsonValue &self) {
                return self.value.hash();
            });

        py_value_from_schema_slot() = &py_to_value_as;
        py_bundle_source_schema_slot() = &python_bundle_source_schema;
        py_ask_dsl_about_slot() = &ask_dsl_about;
        py_json_from_python_slot() = &python_to_json;
        py_json_to_python_slot() = [](const Value &inner) -> nb::object {
            Value outer = stdlib::json_tree::box(
                inner.has_value() ? Value{inner.view()} : Value{});
            return nb::cast(PyJsonValue{std::move(outer)});
        };
        python_conversion_traits<ValueCallable>::to_python_hook() = [](const ValueCallable &value) {
            if (value.ops != &python_value_callable_ops() || value.context == nullptr)
            {
                throw nb::type_error("native value callable has no Python callable object");
            }
            return static_cast<const PyObj *>(value.context)->get();
        };
        python_conversion_traits<ValueCallable>::from_python_hook() = &python_value_callable;
        python_conversion_traits<Frame>::to_python_hook()   = &frame_to_py;
        python_conversion_traits<Frame>::from_python_hook() = [](nb::handle o) {
            return py_arrow_to_frame(o).view().checked_as<Frame>();
        };
        python_conversion_traits<Series>::to_python_hook()   = &series_to_py;
        python_conversion_traits<Series>::from_python_hook() = [](nb::handle o) {
            return py_arrow_to_series(o).view().checked_as<Series>();
        };
        python_conversion_traits<TimeSeriesReference>::to_python_hook() = [](const TimeSeriesReference &value) {
            return nb::cast(PyOpaqueRef{Value{value}, MIN_DT});
        };
        python_conversion_traits<TimeSeriesReference>::from_python_hook() = [](nb::handle source) {
            if (!nb::isinstance<PyOpaqueRef>(source))
            {
                throw nb::type_error("expected a TimeSeriesReference value");
            }
            return nb::cast<PyOpaqueRef &>(source).value.view().checked_as<TimeSeriesReference>();
        };
    }

    Value py_to_delta(nb::handle object, const TSValueTypeMetaData *ts)
    {
        return delta_from_python(ts, object);
    }

}  // namespace hgraph::python_bridge

std::size_t std::hash<hgraph::python_bridge::PyObj>::operator()(
    const hgraph::python_bridge::PyObj &value) const noexcept
{
    if (value.object == nullptr) { return 0; }
    return hgraph::python_bridge::object_hash(value.object);
}
