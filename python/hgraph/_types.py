"""Time-series type expressions mirroring hgraph's: TS[int], TSS[str],
TSD[str, TS[int]], TSL[TS[int], Size[3]], TSB[Schema]. Each subscription
resolves to an interned C++ type handle via the _hgraph registry."""
import datetime
import functools
import itertools

import _hgraph

_SCALAR_NAMES = {
    bool: "bool",
    int: "int",
    float: "float",
    str: "str",
    bytes: "bytes",
    datetime.datetime: "datetime",
    datetime.date: "date",
    datetime.time: "time",
    datetime.timedelta: "timedelta",
    _hgraph.CivilDateTime: "civil_datetime",
    _hgraph.Period: "period",
    _hgraph.Tenor: "tenor",
    _hgraph.ZoneId: "zone_id",
    _hgraph.ZonedDateTime: "zoned_datetime",
    _hgraph.ZonedTime: "zoned_time",
    _hgraph.InstantRange: "instant_range",
    _hgraph.CivilDateRange: "civil_date_range",
    _hgraph.InstantRangeSet: "instant_range_set",
    _hgraph.CivilDateRangeSet: "civil_date_range_set",
    _hgraph.MonthEndPolicy: "month_end_policy",
    _hgraph.AmbiguousTimePolicy: "ambiguous_time_policy",
    _hgraph.NonexistentTimePolicy: "nonexistent_time_policy",
    _hgraph.Boundary: "boundary",
}

_COMPOUND_TYPE_CACHE = {}
_PYTHON_OBJECT_TYPE_CACHE = {}
_PYTHON_OBJECT_REGISTRATIONS = {}
_PYTHON_OBJECT_CLASSES = []
_TSB_SCHEMA_CLASSES = {}
_TS_EXPR_CACHE = {}
_TS_EXPR_CACHE_GENERATION = None
_OPAQUE_TYPE_CACHE = {}


def _opaque_parameterized_parents(annotation, argument):
    if argument is object:
        return [_hgraph.value_type("object")]
    rebuild = getattr(annotation, "copy_with", None)
    return [
        _opaque_value_type(
            rebuild((parent,)) if rebuild is not None else type[parent]
        )
        for parent in argument.__bases__
    ]


def _opaque_class_parent(base):
    if base is object or base in _SCALAR_NAMES:
        return _hgraph.value_type("object")
    native = _hgraph.native_scalar_value_type(base)
    return (_hgraph.value_type("object") if native is not None
            else _opaque_value_type(base))


def _opaque_type_parents(annotation):
    import typing

    origin = typing.get_origin(annotation)
    arguments = typing.get_args(annotation)
    if origin is type and len(arguments) == 1 and isinstance(arguments[0], type):
        return _opaque_parameterized_parents(annotation, arguments[0])
    if not isinstance(annotation, type):
        return [_hgraph.value_type("object")]

    parents = []
    for base in annotation.__bases__:
        parent = _opaque_class_parent(base)
        if parent not in parents:
            parents.append(parent)
    return parents or [_hgraph.value_type("object")]


def _opaque_value_type(annotation):
    """Return the nominal Any-storage schema for a Python-only annotation."""
    if annotation is object:
        return _hgraph.value_type("object")

    cache_key = (_hgraph._registry_generation(), annotation)
    cached = _OPAQUE_TYPE_CACHE.get(cache_key)
    if cached is not None:
        return cached

    module = getattr(annotation, "__module__", "typing")
    qualname = getattr(annotation, "__qualname__", repr(annotation))
    name = f"python::{module}.{qualname}@{id(annotation):x}"
    value_type = _hgraph.opaque_python_vt(
        annotation, name, _opaque_type_parents(annotation))
    _OPAQUE_TYPE_CACHE[cache_key] = value_type
    return value_type


def register_native_scalar_type(python_type, native_value_type):
    """Associate a Python class with a registered native scalar schema.

    ``native_value_type`` may be the schema name or the native ``ValueType``
    handle returned by the bridge. Downstream native modules normally use the
    installed C++ helper, which installs the same process-wide association.
    """
    if not isinstance(python_type, type):
        raise TypeError("python_type must be a Python class")
    if isinstance(native_value_type, str):
        native_value_type = _hgraph.value_type(native_value_type)
    if not isinstance(native_value_type, _hgraph.ValueType):
        raise TypeError("native_value_type must be a native schema name or ValueType")
    _hgraph.register_native_scalar_type(python_type, native_value_type)


def register_python_object_type(cls=None, *, fields=None):
    """Register a Python class for Python-owned structured scalar semantics.

    Standard-library dataclasses are recognised automatically. This function
    opts other application classes into the same nominal Bundle contract. An
    ordered ``fields`` mapping may be supplied when annotations do not fully
    describe the public schema. The class is returned so the function can be
    used as a decorator.
    """
    from collections.abc import Mapping

    def register(target):
        from ._compat import CompoundScalar

        if not isinstance(target, type):
            raise TypeError("register_python_object_type expects a Python class")
        if issubclass(target, CompoundScalar):
            raise TypeError(
                "CompoundScalar classes already use native Bundle storage")
        if fields is not None and not isinstance(fields, Mapping):
            raise TypeError("fields must be an ordered mapping of field names to types")
        normalized = None if fields is None else tuple(fields.items())
        if normalized is not None:
            if any(not isinstance(name, str) or not name for name, _ in normalized):
                raise TypeError("registered field names must be non-empty strings")
            if len({name for name, _ in normalized}) != len(normalized):
                raise TypeError("registered field names must be unique")
        previous = _PYTHON_OBJECT_REGISTRATIONS.get(target, ...)
        if previous is not ... and previous != normalized:
            raise TypeError(
                f"{target.__module__}.{target.__qualname__} is already registered "
                "with a different field schema")
        _PYTHON_OBJECT_REGISTRATIONS[target] = normalized
        if target not in _PYTHON_OBJECT_CLASSES:
            _PYTHON_OBJECT_CLASSES.append(target)
        return target

    return register if cls is None else register(cls)


def _is_python_object_class(cls):
    """Whether ``cls`` has Python-owned structured scalar semantics."""
    import dataclasses

    from ._compat import CompoundScalar

    time_series_schema = globals().get("TimeSeriesSchema")
    return (
        isinstance(cls, type)
        and not issubclass(cls, CompoundScalar)
        and not (
            isinstance(time_series_schema, type)
            and issubclass(cls, time_series_schema)
        )
        and (
            dataclasses.is_dataclass(cls)
            or cls in _PYTHON_OBJECT_REGISTRATIONS
        )
    )


def _register_bundle_class(
    meta, scalar, *, python_owned=False, specialization=None
):
    """Register reconstruction policy without exposing it as runtime semantics."""
    import dataclasses
    import inspect
    import types

    raw_descriptor_fields = tuple(
        name for name, _ in meta.fields
        if isinstance(
            inspect.getattr_static(scalar, name, None),
            (types.MemberDescriptorType, types.GetSetDescriptorType),
        )
    )
    try:
        defaulted_constructor_fields = {
            field.name
            for field in dataclasses.fields(scalar)
            if field.init and (
                field.default is not dataclasses.MISSING
                or field.default_factory is not dataclasses.MISSING
            )
        }
    except TypeError:
        defaulted_constructor_fields = set()

    try:
        signature = inspect.signature(scalar)
    except (TypeError, ValueError):
        signature = None
    if signature is None:
        _hgraph.register_bundle_class(
            meta,
            scalar,
            specialization,
            (),
            True,
            raw_descriptor_fields,
            tuple(defaulted_constructor_fields),
            scalar.__new__ is not object.__new__,
        )
        if python_owned:
            _hgraph.register_python_bundle_binding(meta)
        return
    schema_fields = {name for name, _ in meta.fields}
    if python_owned:
        positional_only = tuple(
            name
            for name, parameter in signature.parameters.items()
            if parameter.kind is inspect.Parameter.POSITIONAL_ONLY
            and name in schema_fields
        )
        if positional_only:
            raise TypeError(
                f"{scalar.__module__}.{scalar.__qualname__} cannot be "
                "reconstructed from Bundle fields because constructor "
                f"parameter(s) {positional_only!r} are positional-only")
        required_non_fields = tuple(
            name
            for name, parameter in signature.parameters.items()
            if parameter.default is inspect.Parameter.empty
            and parameter.kind in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
            and name not in schema_fields
        )
        if required_non_fields:
            raise TypeError(
                f"{scalar.__module__}.{scalar.__qualname__} cannot be "
                "reconstructed from its Bundle schema because required "
                f"constructor parameter(s) {required_non_fields!r} are not fields")
    accepts_kwargs = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in signature.parameters.values()
    )
    defaulted_constructor_fields.update(
        name
        for name, parameter in signature.parameters.items()
        if parameter.default is not inspect.Parameter.empty
        and parameter.kind not in (
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        )
    )
    constructor_fields = () if accepts_kwargs else tuple(
        name for name, parameter in signature.parameters.items()
        if parameter.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    )
    if (
        python_owned
        and not dataclasses.is_dataclass(scalar)
        and not accepts_kwargs
        and not any(name in schema_fields for name in constructor_fields)
        and schema_fields
    ):
        # A default object constructor cannot consume field-wise data. Mark
        # each declared field as an attempted keyword so reconstruction fails
        # explicitly instead of returning an object with missing attributes.
        # Whole-object storage remains available.
        constructor_fields = tuple(name for name, _ in meta.fields)
    _hgraph.register_bundle_class(
        meta,
        scalar,
        specialization,
        constructor_fields,
        accepts_kwargs,
        raw_descriptor_fields,
        tuple(defaulted_constructor_fields),
        scalar.__new__ is not object.__new__,
    )
    if python_owned:
        _hgraph.register_python_bundle_binding(meta)


def _python_object_required_constructor_fields(scalar):
    """Schema fields that must be supplied to reconstruct ``scalar``."""
    import inspect

    try:
        signature = inspect.signature(scalar)
    except (TypeError, ValueError):
        return ()
    ordered_schema_fields = tuple(_python_object_python_field_types(scalar))
    schema_fields = set(ordered_schema_fields)
    required = tuple(
        name
        for name, parameter in signature.parameters.items()
        if name in schema_fields
        and parameter.default is inspect.Parameter.empty
        and parameter.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    )
    if (
        scalar in _PYTHON_OBJECT_REGISTRATIONS
        and not required
        and not any(name in schema_fields for name in signature.parameters)
    ):
        return ordered_schema_fields
    return required


def _finalize_compound_scalar_types():
    """Register every visible concrete descendant of materialized bundles.

    Structured scalar classes can be imported after a base schema was first
    used. Wiring closes each hierarchy immediately before the C++ graph
    snapshot, so the snapshot sees the complete subclass set visible to that
    wiring run.
    """
    from ._compat import CompoundScalar

    generation = _hgraph._registry_generation()
    roots = {
        scalar
        for cached_generation, scalar, arguments in tuple(_COMPOUND_TYPE_CACHE)
        if cached_generation == generation and not arguments
        and isinstance(scalar, type) and issubclass(scalar, CompoundScalar)
    }
    seen = set()

    def visit(parent):
        if parent in seen:
            return
        seen.add(parent)
        for child in parent.__subclasses__():
            if not isinstance(child, type) or not issubclass(child, CompoundScalar):
                continue
            if getattr(child, "__parameters__", ()):
                continue
            _compound_value_type(child)
            visit(child)

    for root in roots:
        visit(root)

    python_roots = {
        scalar
        for cached_generation, scalar, arguments in tuple(_PYTHON_OBJECT_TYPE_CACHE)
        if cached_generation == generation and not arguments
        and _is_python_object_class(scalar)
    }
    python_seen = set()

    def visit_python(parent):
        if parent in python_seen:
            return
        python_seen.add(parent)
        for child in parent.__subclasses__():
            if not _is_python_object_class(child):
                continue
            if getattr(child, "__parameters__", ()):
                continue
            _python_object_value_type(child)
            visit_python(child)

    for root in python_roots:
        visit_python(root)


def _substitute_typevars(tp, substitutions):
    # ``Callable[[A, B], R]`` stores its parameter list as a real list in
    # ``typing.get_args``. Preserve that structure while substituting its
    # members; a list is neither hashable nor reconstructible as a type.
    if isinstance(tp, list):
        return [_substitute_typevars(arg, substitutions) for arg in tp]
    try:
        if tp in substitutions:
            return substitutions[tp]
    except TypeError:
        # Some typing aliases, notably Callable with a concrete parameter
        # list, inherit that list's unhashability.
        pass
    import typing

    origin = typing.get_origin(tp)
    if origin is None:
        return tp
    args = tuple(_substitute_typevars(arg, substitutions) for arg in typing.get_args(tp))
    if hasattr(tp, "copy_with"):
        return tp.copy_with(args)
    try:
        return origin[args[0] if len(args) == 1 else args]
    except TypeError:
        return tp


def _compound_specialization_token(tp, *, released=False):
    """The text of one type argument in the name of a specialization.

    ``released`` writes every bundle in it under the name that earlier
    releases used, which is the name checkpoints hold.
    """
    import typing

    if isinstance(tp, _TsExpr):
        tp = tp.handle
    if isinstance(tp, _hgraph.TsType):
        return tp.released_name if released else repr(tp)
    if isinstance(tp, _hgraph.ValueType):
        return tp.local_name or tp.name
    origin = typing.get_origin(tp)
    if origin is not None:
        args = ",".join(
            _compound_specialization_token(arg, released=released) for arg in typing.get_args(tp))
        return f"{origin.__name__}[{args}]"
    return getattr(tp, "__name__", repr(tp))


def _specialization_alias(scalar, type_args):
    if not type_args:
        return None
    try:
        return scalar[type_args[0] if len(type_args) == 1 else tuple(type_args)]
    except TypeError:
        return None


def _is_self_recursive_annotation(annotation, scalar, substitutions):
    """Recognise the one recursion edge the runtime can close immediately.

    Mutual recursion needs a batch declaration API because neither nominal
    schema is complete when the first class is materialised. Self recursion
    has no such ambiguity and maps directly to ``Owned<Self>``.
    """
    import types
    import typing

    annotation = _substitute_typevars(annotation, substitutions)
    if annotation is scalar or annotation is typing.Self:
        return True
    if isinstance(annotation, typing.ForwardRef):
        annotation = annotation.__forward_arg__
    if isinstance(annotation, str):
        token = annotation.strip().replace(" ", "").replace("'", "").replace('"', "")
        names = {scalar.__name__, scalar.__qualname__}
        if token in names:
            return True
        return any(
            token in {
                f"Optional[{name}]",
                f"typing.Optional[{name}]",
                f"{name}|None",
                f"None|{name}",
            }
            for name in names
        )

    origin = typing.get_origin(annotation)
    if origin in (typing.Union, types.UnionType):
        members = tuple(arg for arg in typing.get_args(annotation) if arg is not type(None))
        return len(members) == 1 and _is_self_recursive_annotation(members[0], scalar, substitutions)
    return False


def _forward_compound_target(annotation, scalar, substitutions):
    """Resolve a CompoundScalar forward reference in the defining scope."""
    import types
    import typing

    from ._compat import CompoundScalar, _COMPOUND_SCALAR_CLASSES

    annotation = _substitute_typevars(annotation, substitutions)
    if isinstance(annotation, type) and issubclass(annotation, CompoundScalar):
        return annotation
    if isinstance(annotation, typing.ForwardRef):
        annotation = annotation.__forward_arg__
    origin = typing.get_origin(annotation)
    if origin in (typing.Union, types.UnionType):
        members = tuple(
            value for value in typing.get_args(annotation)
            if value is not type(None)
        )
        return (
            _forward_compound_target(members[0], scalar, substitutions)
            if len(members) == 1 else None
        )
    if not isinstance(annotation, str):
        return None

    token = annotation.strip().replace(" ", "").replace("'", "").replace('"', "")
    for prefix in ("typing.Optional[", "Optional["):
        if token.startswith(prefix) and token.endswith("]"):
            token = token[len(prefix):-1]
    if token.endswith("|None"):
        token = token[:-5]
    elif token.startswith("None|"):
        token = token[5:]

    scope = scalar.__qualname__.rsplit(".", 1)[0]
    candidates = [
        candidate for candidate in reversed(_COMPOUND_SCALAR_CLASSES)
        if candidate.__module__ == scalar.__module__
        and token in (candidate.__name__, candidate.__qualname__)
    ]
    return next(
        (
            candidate for candidate in candidates
            if candidate.__qualname__.rsplit(".", 1)[0] == scope
        ),
        candidates[0] if candidates else None,
    )


def _mutual_recursive_component(scalar):
    import dataclasses

    graph = {}

    def visit(current):
        if current in graph:
            return
        edges = set()
        try:
            fields = dataclasses.fields(current)
        except TypeError:
            fields = ()
        for field in fields:
            target = _forward_compound_target(field.type, current, {})
            if target is not None:
                edges.add(target)
        graph[current] = edges
        for target in edges:
            visit(target)

    visit(scalar)

    def reaches(start, target, seen=None):
        if start is target:
            return True
        seen = set() if seen is None else seen
        if start in seen:
            return False
        seen.add(start)
        return any(reaches(child, target, seen) for child in graph.get(start, ()))

    return tuple(
        candidate for candidate in graph
        if candidate is not scalar and reaches(candidate, scalar)
    ) + (scalar,)


def _register_mutual_recursive_component(component):
    from ._compat import CompoundScalar
    import dataclasses

    generation = _hgraph._registry_generation()
    unique = tuple(dict.fromkeys(component))
    indices = {scalar: index for index, scalar in enumerate(unique)}
    definitions = []
    for scalar in unique:
        import typing

        try:
            resolved_annotations = typing.get_type_hints(scalar)
        except (NameError, TypeError):
            resolved_annotations = {}
        parent_metas = [
            _compound_value_type(base)
            for base in scalar.__bases__
            if (
                isinstance(base, type)
                and issubclass(base, CompoundScalar)
                and base is not CompoundScalar
                and base not in indices
            )
        ]
        inherited_fields = {}
        for parent in parent_metas:
            inherited_fields.update(parent.fields)
        fields = []
        for field_name, field_type in _compound_field_specs(
                scalar, dataclasses.fields(scalar), inherited_fields):
            if field_type is None:
                fields.append((field_name, inherited_fields[field_name]))
                continue
            field_type = resolved_annotations.get(field_name, field_type)
            target = _forward_compound_target(field_type, scalar, {})
            if target in indices:
                fields.append((field_name, indices[target]))
            else:
                fields.append((field_name, _value_type(field_type)))
        definitions.append((
            scalar.__dict__.get("__compound_namespace__", scalar.__module__),
            scalar.__name__,
            fields,
            parent_metas,
            bool(scalar.__dict__.get("__compound_abstract__", False)),
            scalar.__dict__.get("__compound_discriminator__", "__type__"),
            [],
            scalar.__dict__.get("__compound_discriminator_value__", ""),
        ))

    metas = _hgraph.recursive_bundles_vt(definitions)
    for scalar, meta in zip(unique, metas):
        _register_bundle_class(meta, scalar)
        _COMPOUND_TYPE_CACHE[(generation, scalar, ())] = meta


def _evaluated_annotations(klass):
    """Class-local annotations with string/postponed references EVALUATED.

    Raw ``__annotations__`` under ``from __future__ import annotations``
    holds strings ('TS[int]'), which never resolve to time-series
    expressions (issue #83); ``inspect.get_annotations(eval_str=True)``
    evaluates them in the defining module's namespace and is PEP 649-aware
    on 3.14."""
    import inspect

    return inspect.get_annotations(klass, eval_str=True)


def _locally_declared_annotations(scalar):
    """Annotations declared on this class itself, excluding inherited ones.

    Python 3.14 (PEP 649) materialises class annotations lazily through
    ``__annotate__``, so ``cls.__dict__`` holds no ``__annotations__`` entry;
    ``annotationlib`` reads them without evaluating forward references.
    """
    try:
        import annotationlib
    except ImportError:
        return scalar.__dict__.get("__annotations__", {})
    return annotationlib.get_annotations(
        scalar, format=annotationlib.Format.FORWARDREF)


def _materialize_compound_dataclass(scalar):
    """Ensure an undecorated CompoundScalar class owns its declared fields."""
    import dataclasses

    from ._compat import CompoundScalar

    for base in scalar.__bases__:
        if isinstance(base, type) and issubclass(base, CompoundScalar) and base is not CompoundScalar:
            _materialize_compound_dataclass(base)

    local_annotations = _locally_declared_annotations(scalar)
    if "__dataclass_fields__" not in scalar.__dict__ and local_annotations:
        if dataclasses.is_dataclass(scalar):
            # Carry over every option the inherited declaration made, not a
            # subset: re-decorating with the defaults would silently drop
            # them. ``unsafe_hash=True`` is the costly one - resetting it
            # sets ``__hash__`` to None, so a deliberately hashable scalar
            # could no longer be a TSD key or TSS member - and ``order=True``
            # would compare without the fields just materialized.
            params = scalar.__dataclass_params__
            options = {
                name: getattr(params, name)
                for name in ("init", "repr", "eq", "order", "unsafe_hash", "frozen", "match_args", "kw_only")
                if hasattr(params, name)
            }
            # ``slots`` (and ``weakref_slot``, which requires it) are
            # deliberately not carried: dataclasses implements them by
            # building a NEW class, while this re-decorates in place.
            dataclasses.dataclass(scalar, **options)
        else:
            dataclasses.dataclass(frozen=True)(scalar)

    try:
        return dataclasses.fields(scalar)
    except TypeError:
        return ()


def _compound_field_specs(scalar, dataclass_fields, inherited_fields):
    """Return the logical fields of a CompoundScalar in schema order.

    ``dataclasses.fields`` intentionally omits ``InitVar`` fields. ExprClass
    uses a local InitVar to replace an inherited stored field with a computed
    descriptor, so absence from that list does not mean absence from the
    logical scalar schema. Fields explicitly marked hidden are implementation
    storage and never participate in the schema.

    A ``None`` type means that the exact inherited field type must be reused.
    """
    visible = {
        field.name: field
        for field in dataclass_fields
        if not field.metadata.get("hidden", False)
    }
    locally_declared = _locally_declared_annotations(scalar)
    specs = []
    consumed = set()

    for name in inherited_fields:
        field = visible.get(name)
        if field is None or name not in locally_declared:
            specs.append((name, None))
        else:
            specs.append((name, field.type))
        consumed.add(name)

    specs.extend(
        (field.name, field.type)
        for field in visible.values()
        if field.name not in consumed
    )
    return specs


def _compound_python_field_types(scalar):
    """The Python annotations corresponding to the logical bundle fields."""
    from ._compat import CompoundScalar

    inherited = {}
    for base in scalar.__bases__:
        if isinstance(base, type) and issubclass(base, CompoundScalar) and base is not CompoundScalar:
            inherited.update(_compound_python_field_types(base))

    dataclass_fields = _materialize_compound_dataclass(scalar)
    try:
        import typing

        resolved_annotations = typing.get_type_hints(scalar)
    except (NameError, TypeError):
        resolved_annotations = {}

    result = {}
    for name, annotation in _compound_field_specs(scalar, dataclass_fields, inherited):
        result[name] = (
            inherited[name]
            if annotation is None
            else resolved_annotations.get(name, annotation)
        )
    return result


def _python_object_python_field_types(scalar):
    """Ordered Python annotations for a Python-owned structured scalar."""
    import dataclasses
    import inspect
    import typing

    explicit = _PYTHON_OBJECT_REGISTRATIONS.get(scalar, ...)
    if explicit is not ... and explicit is not None:
        return dict(explicit)

    try:
        resolved_annotations = typing.get_type_hints(scalar)
    except (NameError, TypeError):
        resolved_annotations = {}

    if dataclasses.is_dataclass(scalar):
        result = {}
        for field in scalar.__dataclass_fields__.values():
            if field._field_type is dataclasses._FIELD_CLASSVAR:
                continue
            if field.metadata.get("hidden", False):
                continue
            annotation = resolved_annotations.get(field.name, field.type)
            if isinstance(field.type, dataclasses.InitVar):
                if not inspect.isdatadescriptor(field.default):
                    continue
                annotation = (
                    annotation.type
                    if isinstance(annotation, dataclasses.InitVar)
                    else field.type.type
                )
            result[field.name] = annotation
        return result

    result = {}
    for base in reversed(scalar.__mro__):
        if base is object:
            continue
        local = _locally_declared_annotations(base)
        for name, annotation in local.items():
            result[name] = resolved_annotations.get(name, annotation)
    if not result:
        raise TypeError(
            f"{scalar.__module__}.{scalar.__qualname__} has no registered fields "
            "or annotated instance fields")
    return result


def _structured_python_field_types(scalar):
    """Ordered logical annotations for either structured storage policy."""
    from ._compat import CompoundScalar

    if isinstance(scalar, type) and issubclass(scalar, CompoundScalar):
        return _compound_python_field_types(scalar)
    if _is_python_object_class(scalar):
        return _python_object_python_field_types(scalar)
    raise TypeError(f"{scalar!r} is not a structured scalar class")


def _structured_specialized_field_types(schema):
    """Logical annotations with a parameterized class's TypeVars resolved."""
    import typing

    origin = typing.get_origin(schema) or schema
    parameters = tuple(getattr(origin, "__parameters__", ()))
    substitutions = dict(zip(parameters, typing.get_args(schema)))
    return {
        name: _substitute_typevars(annotation, substitutions)
        for name, annotation in _structured_python_field_types(origin).items()
    }


def _python_object_forward_target(annotation, scalar, substitutions):
    """Resolve a Python structured scalar reference in its defining scope."""
    import gc
    import types
    import typing

    annotation = _substitute_typevars(annotation, substitutions)
    origin = typing.get_origin(annotation)
    candidate = origin or annotation
    if _is_python_object_class(candidate):
        return candidate
    if isinstance(annotation, typing.ForwardRef):
        annotation = annotation.__forward_arg__
    if origin in (typing.Union, types.UnionType):
        members = tuple(
            value for value in typing.get_args(annotation)
            if value is not type(None)
        )
        return (
            _python_object_forward_target(members[0], scalar, substitutions)
            if len(members) == 1 else None
        )
    if not isinstance(annotation, str):
        return None

    token = annotation.strip().replace(" ", "").replace("'", "").replace('"', "")
    for prefix in ("typing.Optional[", "Optional["):
        if token.startswith(prefix) and token.endswith("]"):
            token = token[len(prefix):-1]
    if token.endswith("|None"):
        token = token[:-5]
    elif token.startswith("None|"):
        token = token[5:]

    scope = scalar.__qualname__.rsplit(".", 1)[0]
    candidates = [
        candidate for candidate in reversed(_PYTHON_OBJECT_CLASSES)
        if candidate.__module__ == scalar.__module__
        and token in (candidate.__name__, candidate.__qualname__)
    ]
    if not candidates:
        module = __import__(scalar.__module__, fromlist=("*",))
        visible = getattr(module, token, None)
        if _is_python_object_class(visible):
            candidates.append(visible)
    if not candidates:
        # Function-local dataclasses have no module-global name and no
        # __init_subclass__ hook. A bounded GC lookup is needed only while
        # resolving an otherwise-unresolved local forward reference.
        candidates = [
            candidate for candidate in gc.get_objects()
            if isinstance(candidate, type)
            and candidate.__module__ == scalar.__module__
            and token in (candidate.__name__, candidate.__qualname__)
            and _is_python_object_class(candidate)
        ]
    selected = next(
        (
            candidate for candidate in candidates
            if candidate.__qualname__.rsplit(".", 1)[0] == scope
        ),
        candidates[0] if candidates else None,
    )
    if selected is not None and selected not in _PYTHON_OBJECT_CLASSES:
        _PYTHON_OBJECT_CLASSES.append(selected)
    return selected


def _python_object_field_value_type(annotation, scalar, substitutions):
    """Resolve a Python-backed Bundle field without validating its value."""
    import collections.abc as abc
    import types
    import typing

    annotation = _substitute_typevars(annotation, substitutions)
    if (
        annotation in (typing.Callable, abc.Callable)
        or typing.get_origin(annotation) is abc.Callable
    ):
        return _hgraph.value_type("callable")
    target = _python_object_forward_target(annotation, scalar, substitutions)
    if target is not None:
        if target is scalar:
            raise TypeError(
                "self-recursive Python structured scalar containers require "
                "a recursive value recipe")
        if issubclass(scalar, target):
            return _hgraph.owned_vt(_python_object_value_type(target))
        return _value_type(annotation)

    origin = typing.get_origin(annotation)
    if origin in (typing.Union, types.UnionType):
        members = tuple(
            arg for arg in typing.get_args(annotation) if arg is not type(None)
        )
        if len(members) == 1:
            return _python_object_field_value_type(
                members[0], scalar, substitutions)
        return _value_type(annotation)
    if origin is tuple:
        args = typing.get_args(annotation)
        if len(args) == 2 and args[1] is Ellipsis:
            return _hgraph.tuple_vt(
                _python_object_field_value_type(args[0], scalar, substitutions))
        return _hgraph.fixed_tuple_vt([
            _python_object_field_value_type(arg, scalar, substitutions)
            for arg in args
        ])
    if origin in (frozenset, set):
        return _hgraph.set_vt(_python_object_field_value_type(
            typing.get_args(annotation)[0], scalar, substitutions))
    if origin is dict or getattr(origin, "__name__", "") in (
        "frozendict", "Mapping", "MutableMapping"
    ):
        key, value = typing.get_args(annotation)
        return _hgraph.map_vt(
            _python_object_field_value_type(key, scalar, substitutions),
            _python_object_field_value_type(value, scalar, substitutions),
        )
    return _value_type(annotation)


def _python_object_namespace(scalar):
    """Stable nominal namespace, including a local class's defining scope."""
    qualname = scalar.__qualname__
    if "<locals>" not in qualname:
        return scalar.__module__
    return f"{scalar.__module__}.{qualname.rsplit('.', 1)[0]}"


def _is_covariant_python_object_field(annotation, inherited_annotation):
    """Whether a Python-owned field safely narrows an inherited object type.

    Python reflection should keep the narrower annotation, while the native
    bundle schema reuses the inherited field type so the parent prefix remains
    stable.
    """
    import typing

    annotation = typing.get_origin(annotation) or annotation
    inherited_annotation = typing.get_origin(inherited_annotation) or inherited_annotation
    return (
        isinstance(annotation, type)
        and isinstance(inherited_annotation, type)
        and _is_python_object_class(annotation)
        and _is_python_object_class(inherited_annotation)
        and annotation is not inherited_annotation
        and issubclass(annotation, inherited_annotation)
    )


def _python_mutual_recursive_component(scalar):
    graph = {}
    generation = _hgraph._registry_generation()

    def visit(current):
        if current in graph:
            return
        edges = {
            target
            for annotation in _python_object_python_field_types(current).values()
            if (target := _python_object_forward_target(
                annotation, current, {})) is not None
        }
        graph[current] = edges
        for target in edges:
            # A realized target cannot participate in a new cycle through
            # ``scalar``: realizing it would already have realized that whole
            # recursive component. Treat it as a closed graph boundary.
            if (generation, target, ()) not in _PYTHON_OBJECT_TYPE_CACHE:
                visit(target)

    visit(scalar)

    def reaches(start, target, seen=None):
        if start is target:
            return True
        seen = set() if seen is None else seen
        if start in seen:
            return False
        seen.add(start)
        return any(
            reaches(child, target, seen) for child in graph.get(start, ()))

    return tuple(
        candidate for candidate in graph
        if candidate is not scalar and reaches(candidate, scalar)
    ) + (scalar,)


def _register_python_mutual_recursive_component(component):
    generation = _hgraph._registry_generation()
    unique = tuple(dict.fromkeys(component))
    indices = {scalar: index for index, scalar in enumerate(unique)}
    definitions = []

    for scalar in unique:
        parents = [
            _python_object_value_type(base)
            for base in scalar.__bases__
            if _is_python_object_class(base) and base not in indices
        ]
        fields = []
        for name, annotation in _python_object_python_field_types(scalar).items():
            target = _python_object_forward_target(annotation, scalar, {})
            if target in indices:
                fields.append((name, indices[target]))
            else:
                fields.append((
                    name,
                    _python_object_field_value_type(annotation, scalar, {}),
                ))
        definitions.append((
            _python_object_namespace(scalar),
            scalar.__name__,
            fields,
            parents,
            False,
            "__type__",
            [],
        ))

    metas = _hgraph.recursive_bundles_vt(definitions)
    for scalar, meta in zip(unique, metas):
        if scalar not in _PYTHON_OBJECT_CLASSES:
            _PYTHON_OBJECT_CLASSES.append(scalar)
        _register_bundle_class(meta, scalar, python_owned=True)
        _PYTHON_OBJECT_TYPE_CACHE[(generation, scalar, ())] = meta


def _python_object_value_type(scalar, type_args=()):
    """Return the nominal Bundle schema for a Python-owned object class."""
    import typing

    cache_key = (_hgraph._registry_generation(), scalar, tuple(type_args))
    if cache_key in _PYTHON_OBJECT_TYPE_CACHE:
        return _PYTHON_OBJECT_TYPE_CACHE[cache_key]
    if not _is_python_object_class(scalar):
        raise TypeError(f"{scalar!r} is not a registered Python object type")
    if scalar not in _PYTHON_OBJECT_CLASSES:
        _PYTHON_OBJECT_CLASSES.append(scalar)

    parameters = tuple(getattr(scalar, "__parameters__", ()))
    if type_args and len(type_args) != len(parameters):
        raise TypeError(
            f"Python structured scalar {scalar.__qualname__} expects "
            f"{len(parameters)} generic arguments, got {len(type_args)}")
    substitutions = dict(zip(parameters, type_args))

    if not type_args:
        component = _python_mutual_recursive_component(scalar)
        if len(component) > 1:
            _register_python_mutual_recursive_component(component)
            return _PYTHON_OBJECT_TYPE_CACHE[cache_key]

    if type_args:
        argument_patterns = []
        generic = False
        for argument in type_args:
            try:
                argument_patterns.append(
                    _hgraph.scalar_pattern_value(_value_type(argument)))
            except _GenericType as error:
                if error.pattern is None:
                    raise TypeError(
                        f"generic Python object argument {argument!r} "
                        "has no C++ pattern") from error
                generic = True
                argument_patterns.append(error.pattern)
        if generic:
            namespace = _python_object_namespace(scalar)
            qualified_origin = (
                f"{namespace}::{scalar.__name__}"
                if namespace else scalar.__name__
            )
            raise _GenericType(
                repr(scalar),
                _hgraph.scalar_pattern_bundle_generic(
                    f"__bundle__{qualified_origin}",
                    qualified_origin,
                    argument_patterns,
                ),
            )

    parent_metas = []
    inherited_annotations = {}
    consumed = set()
    for original_base in scalar.__dict__.get("__orig_bases__", ()):
        base_origin = typing.get_origin(original_base)
        if not _is_python_object_class(base_origin):
            continue
        base_args = tuple(
            _substitute_typevars(arg, substitutions)
            for arg in typing.get_args(original_base)
        )
        parent_metas.append(_python_object_value_type(base_origin, base_args))
        base_substitutions = dict(
            zip(getattr(base_origin, "__parameters__", ()), base_args))
        inherited_annotations.update({
            name: _substitute_typevars(annotation, base_substitutions)
            for name, annotation
            in _python_object_python_field_types(base_origin).items()
        })
        consumed.add(base_origin)
    for base in scalar.__bases__:
        if _is_python_object_class(base) and base not in consumed:
            parent_metas.append(_python_object_value_type(base))
            inherited_annotations.update(
                _python_object_python_field_types(base))

    inherited_fields = {}
    for parent in parent_metas:
        for field_name, field_type in parent.fields:
            previous = inherited_fields.setdefault(field_name, field_type)
            if previous != field_type:
                raise TypeError(
                    f"Python structured scalar {scalar.__qualname__} inherits "
                    f"incompatible field {field_name!r}")

    annotations = _python_object_python_field_types(scalar)
    local_annotations = _locally_declared_annotations(scalar)
    fields = []
    has_self_recursion = False
    ordered_fields = dict(inherited_fields)
    ordered_fields.update({
        field_name: field_type
        for field_name, field_type in annotations.items()
        if field_name not in ordered_fields
    })
    for field_name in ordered_fields:
        if field_name not in annotations:
            fields.append((field_name, inherited_fields[field_name]))
            continue
        field_type = annotations[field_name]
        field_type = _substitute_typevars(field_type, substitutions)
        if field_name in inherited_fields and field_name not in local_annotations:
            fields.append((field_name, inherited_fields[field_name]))
            continue
        if (
            field_name in inherited_fields
            and field_name in inherited_annotations
            and _is_covariant_python_object_field(
                field_type, inherited_annotations[field_name]
            )
        ):
            fields.append((field_name, inherited_fields[field_name]))
            continue
        if _is_self_recursive_annotation(field_type, scalar, substitutions):
            fields.append((field_name, None))
            has_self_recursion = True
        else:
            try:
                value_type = _python_object_field_value_type(
                    field_type, scalar, substitutions)
            except (NameError, TypeError, ValueError) as error:
                raise TypeError(
                    f"Python structured scalar {scalar.__qualname__} field "
                    f"{field_name!r} must resolve to a supported scalar type"
                ) from error
            fields.append((field_name, value_type))

    local_name = scalar.__name__
    if type_args:
        local_name += "[" + ",".join(
            _compound_specialization_token(arg) for arg in type_args) + "]"
    generic_arguments = [_value_type(argument) for argument in type_args]
    register = (
        _hgraph.recursive_bundle_vt
        if has_self_recursion else _hgraph.qualified_bundle_vt
    )
    meta = register(
        _python_object_namespace(scalar),
        local_name,
        fields,
        parent_metas,
        False,
        "__type__",
        generic_arguments,
    )
    _register_bundle_class(
        meta,
        scalar,
        python_owned=True,
        specialization=_specialization_alias(scalar, type_args),
    )
    _PYTHON_OBJECT_TYPE_CACHE[cache_key] = meta

    for child in scalar.__subclasses__():
        if not _is_python_object_class(child):
            continue
        if getattr(child, "__parameters__", ()):
            continue
        if type_args:
            matches_specialization = any(
                typing.get_origin(base) is scalar
                and tuple(typing.get_args(base)) == tuple(type_args)
                for base in child.__dict__.get("__orig_bases__", ())
            )
            if not matches_specialization:
                continue
        _python_object_value_type(child)
    return meta


def _compound_field_value_type(annotation, scalar, substitutions):
    """Resolve a field type, inserting Owned at recursive ancestry edges.

    A closed base bundle includes every concrete leaf. A leaf which embeds
    that base, even through a tuple/set/map, therefore forms a storage-plan
    cycle and must contribute one owner pointer at the point of recursion.
    """
    import collections.abc as abc
    import types
    import typing

    annotation = _substitute_typevars(annotation, substitutions)
    if (annotation in (typing.Callable, abc.Callable)
            or typing.get_origin(annotation) is abc.Callable):
        # A Callable used as a graph scalar denotes a wiring-time WiredFn.
        # Inside a CompoundScalar it is data and must therefore use the
        # evaluation-time ValueCallable representation, as TS[Callable] does.
        return _hgraph.value_type("callable")
    target = _forward_compound_target(annotation, scalar, substitutions)
    if target is not None:
        if target is scalar:
            raise TypeError(
                "self-recursive CompoundScalar containers require a recursive value recipe")
        if issubclass(scalar, target):
            return _hgraph.owned_vt(_compound_value_type(target))
        return _value_type(annotation)

    origin = typing.get_origin(annotation)
    if origin in (typing.Union, types.UnionType):
        members = tuple(arg for arg in typing.get_args(annotation) if arg is not type(None))
        if len(members) == 1:
            return _compound_field_value_type(members[0], scalar, substitutions)
        return _value_type(annotation)
    if origin is tuple:
        args = typing.get_args(annotation)
        if len(args) == 2 and args[1] is Ellipsis:
            return _hgraph.tuple_vt(
                _compound_field_value_type(args[0], scalar, substitutions))
        return _hgraph.fixed_tuple_vt([
            _compound_field_value_type(arg, scalar, substitutions)
            for arg in args
        ])
    if origin in (frozenset, set):
        return _hgraph.set_vt(
            _compound_field_value_type(typing.get_args(annotation)[0], scalar, substitutions))
    if origin is dict or getattr(origin, "__name__", "") in (
            "frozendict", "Mapping", "MutableMapping"):
        key, value = typing.get_args(annotation)
        return _hgraph.map_vt(
            _compound_field_value_type(key, scalar, substitutions),
            _compound_field_value_type(value, scalar, substitutions),
        )
    return _value_type(annotation)


def _is_covariant_compound_field(annotation, inherited_annotation):
    """Whether a Python field annotation safely narrows its inherited bundle type.

    The narrower annotation remains visible to Python reflection, while native
    storage retains the inherited schema so the base prefix stays invariant.
    """
    from ._compat import CompoundScalar
    import typing

    annotation = typing.get_origin(annotation) or annotation
    inherited_annotation = typing.get_origin(inherited_annotation) or inherited_annotation
    return (
        isinstance(annotation, type)
        and isinstance(inherited_annotation, type)
        and issubclass(annotation, CompoundScalar)
        and issubclass(inherited_annotation, CompoundScalar)
        and annotation is not inherited_annotation
        and issubclass(annotation, inherited_annotation)
    )


def _native_schema_for(scalar, type_args):
    """The registered native schema a namespaced class is the face of, or
    None. A generic specialisation has its own name (``Name[int]``) and never
    binds; a class without an explicit namespace never does either."""
    if type_args or not scalar.__dict__.get("__compound_namespace_explicit__"):
        return None
    # As the registry spells it: an empty namespace is a bare top-level name.
    namespace = scalar.__dict__["__compound_namespace__"]
    qualified = f"{namespace}::{scalar.__name__}" if namespace else scalar.__name__
    try:
        _hgraph.value_type(qualified)
    except ValueError:
        return None
    return qualified


class _NativeTypeValue:
    """Stands for a native type value while a Python face is validated
    against its native schema (RFC 0042); ``_value_type`` maps it to the
    native ``type`` scalar."""


def _with_native_type_values(annotation):
    """``annotation`` with every ``type`` / ``type[T]`` leaf replaced by
    ``_NativeTypeValue``, at any depth, so the face's expected schema names a
    native type value exactly where the annotation spells one. Python maps
    ``type`` and ``object`` to one scalar, so the schema alone cannot say."""
    import types
    import typing

    annotation = resolve_type_alias(annotation)
    if annotation is type or typing.get_origin(annotation) is type:
        return _NativeTypeValue
    origin = typing.get_origin(annotation)
    args = typing.get_args(annotation)
    if origin is None or not args:
        return annotation
    rewritten = tuple(arg if arg is Ellipsis else _with_native_type_values(arg) for arg in args)
    if rewritten == args:
        return annotation
    if isinstance(annotation, types.GenericAlias):
        return types.GenericAlias(origin, rewritten)
    if origin is typing.Union or origin is types.UnionType:
        return typing.Union[rewritten]
    return annotation.copy_with(rewritten)


def _qualified_face_name(scalar):
    """The registry's qualified name for a CompoundScalar class."""
    namespace = scalar.__dict__.get("__compound_namespace__", scalar.__module__)
    return f"{namespace}::{scalar.__name__}" if namespace else scalar.__name__


def _owned_edge_target(annotation, scalar):
    """What an annotation names as a recursive edge: a class, or the name a
    forward reference spells; ``None`` for anything else. ``Optional`` of one
    is the same edge (an owned edge may be unset)."""
    import types
    import typing

    annotation = resolve_type_alias(annotation)
    if annotation is typing.Self:
        return scalar
    if isinstance(annotation, typing.ForwardRef):
        annotation = annotation.__forward_arg__
    if isinstance(annotation, str):
        token = annotation.strip().replace(" ", "").replace("'", "").replace('"', "")
        for wrapper in ("typing.Optional[", "Optional["):
            if token.startswith(wrapper) and token.endswith("]"):
                token = token[len(wrapper):-1]
        for none in ("|None", "None|"):
            token = token.replace(none, "")
        return token or None
    origin = typing.get_origin(annotation)
    if origin is typing.Union or origin is types.UnionType:
        members = [arg for arg in typing.get_args(annotation) if arg is not type(None)]
        return _owned_edge_target(members[0], scalar) if len(members) == 1 else None
    return annotation if isinstance(annotation, type) else None


def _names_owned_edge(annotation, scalar, native_type_name):
    """True when ``annotation`` names the target of the native owned edge
    ``Owned[<target>]`` -- the class itself (self recursion) or another face
    (mutual recursion) -- decided by name, without materialising the target:
    materialising a mutually recursive face would validate its edge back."""
    if not (native_type_name.startswith("Owned[") and native_type_name.endswith("]")):
        return False
    target = native_type_name[len("Owned["):-1]
    named = _owned_edge_target(annotation, scalar)
    if named is None:
        return False
    if isinstance(named, type):
        return _qualified_face_name(named) == target
    local = target.rsplit("::", 1)[-1]
    return named in (target, local)


def _bind_native_schema(scalar, native_schema):
    """Validate that ``scalar`` matches the native schema it binds to: the
    same field names in the same order, and each annotation naming the native
    field's type exactly, position by position -- where Python spells a
    native type value ``type`` (``tuple[type, ...]``), and where a field that
    names the class itself or another face is the native owned edge
    (``Owned[<schema>]``). The resolutions made here are validation-only and
    never recorded as reverse bindings."""
    global _REVERSE_BINDING_SUPPRESSED
    where = f"{scalar.__module__}.{scalar.__qualname__}"
    meta = _hgraph.value_type(native_schema)
    native_fields = list(meta.fields)
    python_fields = list(_compound_python_field_types(scalar).items())
    native_names = [name for name, _ in native_fields]
    python_names = [name for name, _ in python_fields]
    # A face that diverges from its native schema is the registry's
    # "different schema" error (the same ValueError it raised before binding
    # existed), with the divergence named.
    if python_names != native_names:
        raise ValueError(
            f"{where}: named bundle {native_schema!r} is already registered with a different schema: "
            f"fields {python_names} do not match native fields {native_names}")
    for (name, annotation), (_, native_type) in zip(python_fields, native_fields):
        if _names_owned_edge(annotation, scalar, native_type.name):
            continue
        if _is_self_recursive_annotation(annotation, scalar, {}):
            declared_name = f"Owned[{native_schema}]"
        else:
            _REVERSE_BINDING_SUPPRESSED += 1
            try:
                declared = _compound_field_value_type(_with_native_type_values(annotation), scalar, {})
            finally:
                _REVERSE_BINDING_SUPPRESSED -= 1
            declared_name = getattr(declared, "name", declared)
        if declared_name == native_type.name:
            continue
        raise ValueError(
            f"{where}.{name}: named bundle {native_schema!r} is already registered with a different "
            f"schema: annotation {annotation!r} is {declared_name!r}, but the native field stores "
            f"{native_type.name!r}")
    return meta


def _compound_value_type(scalar, type_args=()):
    from ._compat import CompoundScalar

    cache_key = (_hgraph._registry_generation(), scalar, tuple(type_args))
    if cache_key in _COMPOUND_TYPE_CACHE:
        return _COMPOUND_TYPE_CACHE[cache_key]

    # A class that declares a namespace, and whose qualified name is already
    # a registered native schema, is that schema's Python face (RFC 0042): it
    # binds by name, and the native schema, not its annotations, decides
    # storage. The binding is validated field by field.
    native_schema = _native_schema_for(scalar, type_args)
    if native_schema is not None:
        meta = _bind_native_schema(scalar, native_schema)
        _register_bundle_class(meta, scalar, specialization=None)
        _COMPOUND_TYPE_CACHE[cache_key] = meta
        return meta

    parameters = tuple(getattr(scalar, "__parameters__", ()))
    if type_args and len(type_args) != len(parameters):
        raise TypeError(
            f"CompoundScalar {scalar.__qualname__} expects {len(parameters)} generic arguments, "
            f"got {len(type_args)}"
        )
    substitutions = dict(zip(parameters, type_args))

    if not type_args:
        component = _mutual_recursive_component(scalar)
        if len(component) > 1:
            _register_mutual_recursive_component(component)
            return _COMPOUND_TYPE_CACHE[cache_key]

    if type_args:
        argument_patterns = []
        generic = False
        for argument in type_args:
            try:
                argument_patterns.append(
                    _hgraph.scalar_pattern_value(_value_type(argument))
                )
            except _GenericType as error:
                if error.pattern is None:
                    raise TypeError(
                        f"generic CompoundScalar argument {argument!r} has no C++ pattern"
                    ) from error
                generic = True
                argument_patterns.append(error.pattern)
        if generic:
            bundle_namespace = scalar.__dict__.get(
                "__compound_namespace__", scalar.__module__
            )
            qualified_origin = (
                f"{bundle_namespace}::{scalar.__name__}"
                if bundle_namespace else scalar.__name__
            )
            schema_variable = f"__bundle__{qualified_origin}"
            raise _GenericType(
                repr(scalar),
                _hgraph.scalar_pattern_bundle_generic(
                    schema_variable, qualified_origin, argument_patterns
                ),
            )

    parent_metas = []
    inherited_annotations = {}
    original_bases = tuple(scalar.__dict__.get("__orig_bases__", ()))
    consumed = set()
    import typing

    for original_base in original_bases:
        base_origin = typing.get_origin(original_base)
        if not isinstance(base_origin, type) or not issubclass(base_origin, CompoundScalar):
            continue
        base_args = tuple(
            _substitute_typevars(arg, substitutions) for arg in typing.get_args(original_base)
        )
        parent_metas.append(_compound_value_type(base_origin, base_args))
        base_substitutions = dict(zip(getattr(base_origin, "__parameters__", ()), base_args))
        inherited_annotations.update({
            name: _substitute_typevars(annotation, base_substitutions)
            for name, annotation in _compound_python_field_types(base_origin).items()
        })
        consumed.add(base_origin)
    for base in scalar.__bases__:
        if (
            isinstance(base, type)
            and issubclass(base, CompoundScalar)
            and base is not CompoundScalar
            and base not in consumed
        ):
            parent_metas.append(_compound_value_type(base))
            inherited_annotations.update(_compound_python_field_types(base))

    inherited_fields = {}
    for parent in parent_metas:
        for field_name, field_type in parent.fields:
            previous = inherited_fields.setdefault(field_name, field_type)
            if previous != field_type:
                raise TypeError(
                    f"CompoundScalar {scalar.__qualname__} inherits incompatible field {field_name!r}"
                )

    dataclass_fields = _materialize_compound_dataclass(scalar)
    fields = []
    has_self_recursion = False
    try:
        resolved_annotations = typing.get_type_hints(scalar)
    except (NameError, TypeError):
        resolved_annotations = {}
    for field_name, field_type in _compound_field_specs(
            scalar, dataclass_fields, inherited_fields):
        if field_type is None:
            fields.append((field_name, inherited_fields[field_name]))
            continue
        else:
            field_type = resolved_annotations.get(field_name, field_type)
        if (
            field_name in inherited_fields
            and field_name in inherited_annotations
            and _is_covariant_compound_field(field_type, inherited_annotations[field_name])
        ):
            fields.append((field_name, inherited_fields[field_name]))
            continue
        if _is_self_recursive_annotation(field_type, scalar, substitutions):
            fields.append((field_name, None))
            has_self_recursion = True
        else:
            fields.append((field_name, _compound_field_value_type(
                field_type, scalar, substitutions)))

    if getattr(scalar, "__unnamed_compound__", False):
        if has_self_recursion:
            raise TypeError("self-recursive CompoundScalar values require a nominal namespace and name")
        return _hgraph.un_named_bundle_vt(fields)

    bundle_namespace = scalar.__dict__.get("__compound_namespace__", scalar.__module__)
    local_name = scalar.__name__
    if type_args:
        local_name += "[" + ",".join(_compound_specialization_token(arg) for arg in type_args) + "]"
    is_abstract = bool(scalar.__dict__.get("__compound_abstract__", False))
    discriminator = scalar.__dict__.get("__compound_discriminator__", "__type__")
    generic_arguments = [_value_type(argument) for argument in type_args]
    register = _hgraph.recursive_bundle_vt if has_self_recursion else _hgraph.qualified_bundle_vt
    meta = register(
        bundle_namespace,
        local_name,
        fields,
        parent_metas,
        is_abstract,
        discriminator,
        generic_arguments,
        scalar.__dict__.get("__compound_discriminator_value__", ""),
    )
    # Python erases generic arguments on ``instance.__class__``. The runtime
    # schema still carries invariant arguments, while class matching must use
    # the concrete origin class.
    _register_bundle_class(
        meta,
        scalar,
        specialization=_specialization_alias(scalar, type_args),
    )
    _COMPOUND_TYPE_CACHE[cache_key] = meta

    # Close the Python-visible subclass set while wiring is still allowed to
    # add schemas. Generic children are included only when their concrete
    # parent specialization matches this one; open generic children remain a
    # wiring-time error until a specialization is actually used.
    for child in scalar.__subclasses__():
        if not isinstance(child, type) or not issubclass(child, CompoundScalar):
            continue
        if getattr(child, "__parameters__", ()):
            continue
        if type_args:
            matches_specialization = any(
                typing.get_origin(base) is scalar and
                tuple(typing.get_args(base)) == tuple(type_args)
                for base in child.__dict__.get("__orig_bases__", ())
            )
            if not matches_specialization:
                continue
        _compound_value_type(child)
    return meta


@functools.cache
def _type_alias_types():
    """The runtime classes a PEP 695 ``type X = ...`` alias can be.

    Resolved lazily: ``typing`` is imported further down this module, and a
    client may write its aliases against ``typing_extensions`` even on a Python
    that ships the builtin, so both are accepted when present.
    """
    import typing

    candidates = [getattr(typing, "TypeAliasType", None)]
    try:
        import typing_extensions

        candidates.append(getattr(typing_extensions, "TypeAliasType", None))
    except ImportError:
        pass
    return tuple(dict.fromkeys(alias for alias in candidates if alias is not None))


def resolve_type_alias(annotation):
    """Resolve a PEP 695 ``type X = ...`` alias to the type it names.

    A ``TypeAliasType`` is a distinct runtime object, not the aliased type, so
    every annotation entry point has to look through it or the alias reaches
    the type machinery as an unknown object. Aliases chain (``type B = A``), so
    resolution is transitive.

    A PARAMETERISED alias needs care. ``Pair[int]`` is a ``GenericAlias`` whose
    ``__origin__`` is the alias and whose ``__args__`` are the supplied types —
    and it also proxies ``__value__`` to the alias body, ``tuple[T, T]``. Simply
    reading ``__value__`` would therefore silently discard the ``int`` and yield
    a type still parameterised by a free variable. The body is re-subscripted
    with the supplied arguments instead.

    Anything that is not an alias is returned unchanged, so this is safe to
    call on every annotation.
    """
    alias_types = _type_alias_types()
    if not alias_types:
        return annotation
    import typing

    # Chains are finite in practice; the bound stops a pathological cycle from
    # hanging wiring rather than reporting it.
    for _ in range(100):
        origin = typing.get_origin(annotation)
        if isinstance(origin, alias_types):
            args = typing.get_args(annotation)
            if not args:
                annotation = origin.__value__
                continue
            body = origin.__value__
            if isinstance(body, (_TsExpr, _GenericTsExpr)):
                # An hgraph time-series body has no ``__getitem__`` to
                # substitute through, but it carries a C++ pattern with free
                # variables, which substitutes structurally. Resolving that to
                # a concrete _TsExpr - rather than handing a pattern to one
                # caller - is what makes the alias behave like the type it
                # names EVERYWHERE: the ``_is_time_series`` predicates test for
                # _TsExpr, so an unresolved alias was classified as a scalar
                # and its value lifted as TS[Map[...]] instead of a TSD.
                return _substituted_ts_alias(origin, args, annotation)
            try:
                annotation = body[args]
            except TypeError:
                return annotation
            continue
        if isinstance(annotation, alias_types):
            annotation = annotation.__value__
            continue
        return annotation
    raise TypeError(f"type alias {annotation!r} does not resolve (cyclic?)")


def _bind_python_type(value_type, scalar):
    """Record the annotation ``scalar`` that produced ``value_type`` in the
    bridge's reverse-binding registry (RFC 0033), so ``python_type_for_value``
    hands back what was written -- a parameterised generic, an alias -- and
    not only what the registries can rebuild. ``Shared[X]`` binds ``X``:
    Python receives the concrete value class even though the schema retains
    its Shared storage. The most recent registration wins (a schema has many
    spellings; the one written at the resolving site is handed back);
    ``reset_registries`` clears.
    """
    if isinstance(scalar, (_hgraph.ValueType, str)):
        return
    python_scalar = scalar.element if isinstance(scalar, _SharedType) else scalar
    _hgraph.bind_python_type(value_type, python_scalar)


def _annotation_schema_or_none(annotation):
    """The bridge's view of ``_value_type`` (RFC 0033): schema-free
    conversion asks for a class it has never seen and a Python value
    callable for its declared result type; ``None`` for anything the DSL
    cannot type, so the value stays an ``object`` as before."""
    try:
        return _value_type(annotation)
    except Exception:
        return None


def _records_reverse_binding(produce):
    """Wrap a schema producer so every schema it returns is recorded against
    the annotation that produced it (the reverse binding, RFC 0033)."""
    import functools

    @functools.wraps(produce)
    def wrapper(scalar):
        value_type = produce(scalar)
        if not _REVERSE_BINDING_SUPPRESSED:
            _bind_python_type(value_type, scalar)
        return value_type

    return wrapper


# Non-zero while a native face is validated (``_bind_native_schema``): the
# annotations resolved there are validation-only rewrites and must never
# become the reverse binding of the schemas they produce.
_REVERSE_BINDING_SUPPRESSED = 0


@_records_reverse_binding
def _value_type(scalar):
    import typing

    scalar = resolve_type_alias(scalar)
    time_series_schema = globals().get("TimeSeriesSchema")
    scalar_origin = typing.get_origin(scalar) or scalar
    if (
        isinstance(time_series_schema, type)
        and isinstance(scalar_origin, type)
        and issubclass(scalar_origin, time_series_schema)
    ):
        schema_name = scalar_origin.__name__
        raise TypeError(
            f"TimeSeriesSchema {schema_name} describes a live TSB and cannot "
            "be used as a scalar type; use TSB[Schema] for the live bundle "
            "or Schema.to_scalar_schema() for its full-value scalar"
        )
    if isinstance(scalar, _hgraph.ValueType):
        return scalar
    if scalar is _NativeTypeValue:
        return _hgraph.value_type("type")
    if isinstance(scalar, _SharedType):
        try:
            return _hgraph.shared_vt(_value_type(scalar.element))
        except _GenericType as error:
            raise TypeError("Shared requires a concrete scalar type") from error
    if isinstance(scalar, type):
        native_value_type = _hgraph.native_scalar_value_type(scalar)
        if native_value_type is not None:
            return native_value_type
    if isinstance(scalar, _ArrayType):
        dimensions = tuple(0 if dimension == -1 else dimension
                           for dimension in scalar.dimensions) or (0,)
        try:
            element = _value_type(scalar.element)
            if any(isinstance(dimension, (_TypeVarSentinel, _typing.TypeVar))
                   for dimension in dimensions):
                raise _GenericType()
            return _hgraph.array_vt(element, list(dimensions))
        except _GenericType as error:
            element_pattern = (error.pattern if error.pattern is not None
                               else _scalar_pattern(scalar.element))
            dimension_patterns = [_size_pattern(dimension) for dimension in dimensions]
            raise _GenericType(
                repr(scalar),
                _hgraph.scalar_pattern_array(element_pattern, dimension_patterns),
            ) from error
    if isinstance(scalar, _SeriesType):
        try:
            return _hgraph.series_vt(_value_type(scalar.element))
        except _GenericType as error:
            raise _GenericType(
                repr(scalar), _hgraph.scalar_pattern_series(error.pattern)) from error
    if scalar is Series:
        return _hgraph.value_type("series")   # element-untyped base
    if isinstance(scalar, _FrameType):
        try:
            row = _value_type(scalar.schema)
            return (_hgraph.frame_vt(row) if scalar.metadata is None
                    else _hgraph.frame_vt(row, _value_type(scalar.metadata)))
        except _GenericType as error:
            children = [_scalar_pattern(scalar.schema)]
            if scalar.metadata is not None:
                children.append(_scalar_pattern(scalar.metadata))
            raise _GenericType(
                repr(scalar), _hgraph.scalar_pattern_frame(*children)) from error
    if scalar is Frame:
        return _hgraph.value_type("frame")    # schema-untyped base
    if isinstance(scalar, str):
        return _hgraph.value_type(scalar)
    if isinstance(scalar, _TypeVarSentinel):
        constraints = [
            _value_type(constraint)
            for constraint in getattr(scalar, "__constraints__", ())
        ]
        bound = getattr(scalar, "__bound__", None)
        if isinstance(bound, _typing.ForwardRef):
            bound = None
        elif bound is not None:
            try:
                bound = _value_type(bound)
            except _GenericType:
                # Category bounds such as CompoundScalar are already encoded by
                # their surrounding type expression. Concrete nominal bounds are
                # carried into the native matcher here.
                bound = None
        raise _GenericType(
            pattern=(
                _hgraph.scalar_pattern_var(_type_var_name(scalar), constraints)
                if constraints else
                _hgraph.scalar_pattern_var_bound(_type_var_name(scalar), bound)
                if bound is not None else
                _hgraph.scalar_pattern_var(_type_var_name(scalar))
            ))
    # typing generics: tuple[X, ...] / tuple[A, B] / frozenset[X] / dict[K, V]
    import collections.abc as _abc
    import enum as _enum

    origin = typing.get_origin(scalar)
    if scalar in (typing.Callable, _abc.Callable) or origin is _abc.Callable:
        return _hgraph.value_type("fn")
    if origin is not None:
        args = typing.get_args(scalar)
        import types

        if origin in (typing.Union, types.UnionType):
            members = tuple(arg for arg in args if arg is not type(None))
            if len(members) == 1 and len(members) != len(args):
                # None is represented by an unset Bundle field. The stored
                # value therefore uses exactly the non-None schema and has no
                # extra leaf storage overhead.
                return _value_type(members[0])
            raise TypeError(f"unsupported scalar union type for hgraph: {scalar!r}")
        from ._compat import CompoundScalar
        if isinstance(origin, type) and issubclass(origin, CompoundScalar):
            return _compound_value_type(origin, args)
        if _is_python_object_class(origin):
            return _python_object_value_type(origin, args)
        is_mapping_origin = (
            origin is dict
            or getattr(origin, "__name__", "") == "frozendict"
            or getattr(origin, "__name__", "") in ("Mapping", "MutableMapping")
        )
        if not args:
            if origin is tuple:
                raise _GenericType(repr(scalar), _hgraph.scalar_pattern_unknown_tuple())
            if origin in (frozenset, set):
                raise _GenericType(
                    repr(scalar),
                    _hgraph.scalar_pattern_set(_hgraph.scalar_pattern_var("T")),
                )
            if is_mapping_origin:
                raise _GenericType(
                    repr(scalar),
                    _hgraph.scalar_pattern_map(
                        _hgraph.scalar_pattern_var("K"),
                        _hgraph.scalar_pattern_var("V"),
                    ),
                )
            raise _GenericType(repr(scalar))
        if origin is tuple:
            if len(args) == 2 and args[1] is Ellipsis:
                try:
                    return _hgraph.tuple_vt(_value_type(args[0]))
                except _GenericType as e:
                    raise _GenericType(
                        repr(scalar),
                        _hgraph.scalar_pattern_homogeneous_tuple(e.pattern),
                    ) from e
            values = []
            patterns = []
            generic = False
            for arg in args:
                try:
                    value = _value_type(arg)
                    values.append(value)
                    patterns.append(_hgraph.scalar_pattern_value(value))
                except _GenericType as e:
                    generic = True
                    patterns.append(e.pattern)
            if generic:
                raise _GenericType(
                    repr(scalar),
                    _hgraph.scalar_pattern_fixed_tuple(patterns),
                )
            return _hgraph.fixed_tuple_vt(values)
        if origin in (frozenset, set):
            try:
                return _hgraph.set_vt(_value_type(args[0]))
            except _GenericType as e:
                raise _GenericType(
                    repr(scalar),
                    _hgraph.scalar_pattern_set(e.pattern),
                ) from e
        if is_mapping_origin:
            try:
                return _hgraph.map_vt(_value_type(args[0]), _value_type(args[1]))
            except _GenericType:
                raise _GenericType(
                    repr(scalar),
                    _hgraph.scalar_pattern_map(_scalar_pattern(args[0]), _scalar_pattern(args[1])),
                )
        if origin is type:
            # Python class objects are runtime values of the shared object
            # schema. Keep type[T]'s argument in the Python annotation for
            # scalar-carrier resolution, but do not register the metaclass
            # itself as a nominal opaque value type: doing so makes later
            # class-literal inference depend on annotation registration order.
            return _hgraph.value_type("object")
        if isinstance(origin, type):
            # Parameterized application classes (for example Expression[A,
            # B]) are opaque Python values. Their type arguments remain
            # Python-side validation/documentation and do not invent a second
            # native schema family.
            return _opaque_value_type(origin)
        raise TypeError(f"unsupported generic scalar type for hgraph: {scalar!r}")
    if scalar is typing.Tuple:
        raise _GenericType(repr(scalar), _hgraph.scalar_pattern_unknown_tuple())
    if scalar in (typing.Set, typing.FrozenSet):
        raise _GenericType(repr(scalar), _hgraph.scalar_pattern_set(_hgraph.scalar_pattern_var("T")))
    if scalar is typing.Mapping:
        raise _GenericType(
            repr(scalar),
            _hgraph.scalar_pattern_map(_hgraph.scalar_pattern_var("K"), _hgraph.scalar_pattern_var("V")),
        )
    from ._compat import JSON as _JSON

    if scalar is _JSON:
        return _hgraph.value_type("JSON")
    name = _SCALAR_NAMES.get(scalar)
    if name is None and scalar is tuple:
        raise _GenericType(scalar.__name__, _hgraph.scalar_pattern_unknown_tuple())
    if name is None and scalar in (frozenset, set):
        raise _GenericType(scalar.__name__, _hgraph.scalar_pattern_set(_hgraph.scalar_pattern_var("T")))
    if name is None and scalar is dict:
        raise _GenericType(
            scalar.__name__,
            _hgraph.scalar_pattern_map(_hgraph.scalar_pattern_var("K"), _hgraph.scalar_pattern_var("V")),
        )
    if scalar is type:
        # A bare ``type`` accepts every Python class object, using the same
        # runtime schema as parameterized ``type[T]`` annotations above.
        name = "object"
    if name is None and isinstance(scalar, type):
        from ._compat import CompoundScalar

        if scalar is CompoundScalar:
            raise _GenericType("CompoundScalar", _hgraph.scalar_pattern_bundle())
        if issubclass(scalar, CompoundScalar) and scalar is not CompoundScalar:
            # C++-first ruling (2026-07-06): a CompoundScalar IS a C++
            # Bundle value - the schema maps to a named bundle schema.
            return _compound_value_type(scalar)
        if _is_python_object_class(scalar):
            return _python_object_value_type(scalar)
    if name is None and isinstance(scalar, type) and issubclass(scalar, _enum.Enum):
        # A python Enum is a FIRST-CLASS enum scalar, known by its class:
        # the bridge answers for a class it has registered, and for hgraph's
        # own CmpResult/DivideByZero/ToTableMode, whose types are native. A
        # class it has not seen registers under ``module.qualname``, so two
        # classes of one name in two modules are two types, and a user's
        # ``CmpResult`` is not hgraph's. The member table interns with the
        # meta and the class registers for read-back.
        known = _hgraph.enum_value_type_of(scalar)
        if known is not None:
            return known
        enum_name = f"{scalar.__module__}.{scalar.__qualname__}"
        enum_members = list(scalar)
        use_public_values = all(isinstance(member.value, int) for member in enum_members)
        members = [
            (member.name, member.value if use_public_values else index)
            for index, member in enumerate(enum_members)
        ]
        # The class may take the type over from an earlier declaration. A
        # cached ``TS[...]`` of that one would skip registering it again.
        _TS_EXPR_CACHE.clear()
        return _hgraph.enum_vt(enum_name, members, scalar)
    if name is None and isinstance(scalar, type):
        # Any python class is a first-class scalar (hgraph parity): it maps
        # onto the "object" value kind; type checking stays python-side.
        return _opaque_value_type(scalar)
    if name is None:
        raise TypeError(f"unsupported scalar type for hgraph: {scalar!r}")
    return _hgraph.value_type(name)



_hgraph.set_python_annotation_schema_resolver(_annotation_schema_or_none)

class _TsExpr:
    def from_ts(self, *ports, **kwargs):
        """hgraph parity: build a structural port for this type from
        per-element ports. Plain values lift to const at the field type."""
        import _hgraph as _m

        from ._wiring import WiringPort, _unwrap, wire

        if kwargs and not ports and getattr(self.handle, "is_ts", False) and not getattr(self, "_json", False):
            import datetime as _dt

            from ._wiring import wire as _wire

            _COMPONENTS = {
                _m.ts(_value_type(_dt.date)): ("year", "month", "day"),
                _m.ts(_value_type(_dt.timedelta)): (
                    "weeks", "days", "hours", "minutes", "seconds", "milliseconds", "microseconds"),
                _m.ts(_value_type(_dt.datetime)): ("date", "time"),
            }
            components = _COMPONENTS.get(self.handle)
            if components is not None and all(k in components or k == "__strict__" for k in kwargs):
                # combine[TS[date/timedelta/datetime]](components...): plain
                # values const-lift; absent numeric components fill with
                # const 0 (hgraph parity).
                from ._wiring import WiringPort as _WP
                from ._wiring import _infer_ts_type

                call = dict(kwargs)
                strict = call.pop("__strict__", True)
                for name, value in list(call.items()):
                    if value is None:
                        call.pop(name)   # unsupplied positional padding
                        continue
                    if not isinstance(value, _WP):
                        tp = _infer_ts_type([value]) if not isinstance(value, int) else TS[int]
                        call[name] = _wire("const", value, output_type=tp)
                if components[0] == "weeks":
                    for name in components:
                        if name not in call:
                            call[name] = _wire("const", 0, output_type=TS[int])
                    if strict is False:
                        call["__strict__"] = False
                return _wire("combine", output_type=self, **call)

        strict_cs = kwargs.pop("__strict__", None)
        if (kwargs and not ports and self.handle.is_ts_bundle and not getattr(self, "_json", False)):
            # combine[TS[CompoundScalar]](field=...): a structural TSB of the
            # provided fields feeds the erased combine_cs node (CS IS a
            # Bundle value; missing fields stay UNSET). Plain values
            # const-lift at their inferred types.
            call = dict(kwargs)
            cs_class = getattr(self, "_cs_class", None)
            if strict_cs is None:
                # A TimeSeriesSchema bundle publishes each available field
                # delta independently.  A TS[CompoundScalar] remains strict by
                # default because it constructs one atomic scalar value.
                strict_cs = cs_class is not None
            field_types = {}
            if cs_class is not None:
                field_types.update(_structured_specialized_field_types(
                    getattr(self, "_structured_schema", cs_class)))
                # hgraph parity: UNSUPPLIED dataclass fields take their
                # defaults (supplied-but-invalid stays None in non-strict).
                import dataclasses
                import inspect

                try:
                    dataclass_fields = dataclasses.fields(cs_class)
                except TypeError:
                    dataclass_fields = ()
                for field in dataclass_fields:
                    if (field.name not in call and field.default is not dataclasses.MISSING
                            and field.default is not None
                            and not inspect.isdatadescriptor(field.default)):
                        call[field.name] = field.default
                if _is_python_object_class(cs_class):
                    unknown = tuple(name for name in call if name not in field_types)
                    if unknown:
                        raise TypeError(
                            f"combine[{self!r}] received unknown field(s) "
                            f"{unknown!r}")
                    missing = tuple(
                        name
                        for name in _python_object_required_constructor_fields(
                            cs_class)
                        if name not in call
                    )
                    if missing:
                        raise TypeError(
                            f"combine[{self!r}] requires constructor field(s) "
                            f"{missing!r}")
            lifted = {}
            for name, value in call.items():
                unwrapped = _unwrap(value)
                if not isinstance(unwrapped, _m.Port):
                    from ._wiring import _infer_ts_type

                    declared = field_types.get(name)
                    tp = TS[declared] if declared is not None else _infer_ts_type([value])
                    if tp is None:
                        raise TypeError(f"combine_cs: cannot infer a type for '{name}'")
                    value = wire("const", value, output_type=tp)
                elif unwrapped.ts_type.is_ref:
                    # CompoundScalar constructor fields are values. Present a
                    # reference input as its target TS so graph input binding
                    # performs the same dereference as a typed node argument.
                    value = WiringPort(unwrapped.dereferenced)
                lifted[name] = value
            fields = [(k, _unwrap(v).ts_type) for k, v in lifted.items()]
            tsb_type = _m.un_named_tsb_type(fields)
            structural = WiringPort(_m.tsb_port(tsb_type, {k: _unwrap(v) for k, v in lifted.items()}))
            if strict_cs is False:
                return wire("combine_cs", structural, __strict__=False, output_type=self)
            return wire("combine_cs", structural, output_type=self)

        if getattr(self, "_json", False):
            # Named values build a JSON object; positional values build a
            # JSON array. Both forms const-lift before native composition.
            if ports and kwargs:
                raise TypeError("combine[TS[JSON]] cannot mix positional and named values")

            def lift_json_value(value, label):
                unwrapped = _unwrap(value)
                if not isinstance(unwrapped, _m.Port):
                    from ._wiring import _infer_ts_type

                    tp = _infer_ts_type([value])
                    if isinstance(value, list):
                        tp = _infer_ts_type([tuple(value)])
                        value = tuple(value)
                    if tp is None:
                        raise TypeError(f"combine_json: cannot infer a type for '{label}'")
                    value = wire("const", value, output_type=tp)
                return value

            if ports:
                return wire(
                    "combine_json",
                    *(lift_json_value(value, index) for index, value in enumerate(ports)),
                )
            return wire(
                "combine_json",
                **{name: lift_json_value(value, name) for name, value in kwargs.items()},
            )
        if kwargs and not ports and getattr(self.handle, "is_ts", False):
            # The GENERIC kwargs form for any remaining TS-valued target
            # (e.g. combine[TS[Frame[X]]](a=..., b=...)): pack a structural
            # un-named TSB and let the C++ registry's overload matching pick
            # the kernel from the target - no py-side kind tests.
            lifted = {}
            for name, value in kwargs.items():
                unwrapped = _unwrap(value)
                if not isinstance(unwrapped, _m.Port):
                    from ._wiring import _infer_ts_type

                    tp = _infer_ts_type([value])
                    if tp is None:
                        raise TypeError(f"combine: cannot infer a type for '{name}'")
                    value = wire("const", value, output_type=tp)
                lifted[name] = value
            fields = [(k, _unwrap(v).ts_type) for k, v in lifted.items()]
            tsb_type = _m.un_named_tsb_type(fields)
            structural = WiringPort(
                _m.tsb_port(tsb_type, {k: _unwrap(v) for k, v in lifted.items()}))
            if strict_cs is False:
                return wire("combine", structural, __strict__=False, output_type=self)
            return wire("combine", structural, output_type=self)
        if ports and not kwargs:
            # POSITIONAL forms dispatch on the RESOLVED target handle (the
            # C++ type properties; generic targets were completed by
            # resolve_combine_target before reaching here).
            if getattr(self, "_bare_map", False):   # slot may be unset
                # combine[TS[frozendict...]](keys, values) -> combine_map;
                # the BARE form resolves key/value types from the inputs.
                return wire("combine_map", *ports)
            if self.handle.is_ts_mapping:
                return wire("combine_map", *ports, output_type=self)
            if self.handle.is_tss:
                # combine[TSS](a, b, ...): the desired-membership union.
                return wire("combine", *ports, output_type=self)
            if self.handle.is_tsd:
                if all(_unwrap(p).ts_type.is_tsl for p in ports):
                    # combine[TSD](tsl_keys, tsl_values): ticking key set -
                    # the combine_tsd kernel binds its own REF-valued output.
                    extra = {} if strict_cs is None else {"__strict__": strict_cs}
                    return wire("combine_tsd", *ports, **extra)
                # combine[TSD](keys_ts, values_ts): the TS[tuple] zip kernel.
                return wire("convert", *ports, output_type=self)
            if self.handle.is_ts_sequence:
                # combine[TS[Tuple...]](a, b, ...): pack a non-reference
                # structural TSB. Each original child edge is retained, while
                # its declared field shape is the value observed through any
                # REF, matching legacy TSB.from_ts vararg packing. Positional
                # scalar values are const-lifted before building the bundle.
                raw_ports = []
                for value in ports:
                    unwrapped = _unwrap(value)
                    if not isinstance(unwrapped, _m.Port):
                        value = wire("const", value)
                        unwrapped = _unwrap(value)
                    raw_ports.append(unwrapped)
                structural = WiringPort(
                    _m.bundle_port(raw_ports, [False] * len(raw_ports)))
                if strict_cs is False:
                    return wire("combine", structural, __strict__=False, output_type=self)
                return wire("combine", structural, output_type=self)
            return WiringPort(_m.tsl_port([_unwrap(p) for p in ports], self.handle))
        if not ports and not kwargs and self.handle.is_tsl:
            return WiringPort(_m.tsl_port([], self.handle))
        field_ports = {}
        field_types = dict(_m.ts_field_types(self.handle))
        for name, value in kwargs.items():
            if name not in field_types:
                raise TypeError(f"unknown field '{name}' for {self!r}")
            unwrapped = _unwrap(value)
            if not isinstance(unwrapped, _m.Port):
                value = wire("const", value, output_type=field_types[name])
                unwrapped = _unwrap(value)
            field_ports[name] = unwrapped
        # hgraph parity: a PARTIAL named TSB fills unsupplied fields with a
        # never-ticking source, so the bundle carries only the given fields.
        for name, ftype in field_types.items():
            if name not in field_ports:
                field_ports[name] = _unwrap(wire("nothing", output_type=_TsExpr(ftype, repr(ftype))))
        structural = WiringPort(_m.tsb_port(self.handle, field_ports))
        if strict_cs:
            return wire("combine", structural, __strict__=True)
        return structural

    """A resolved time-series type: wraps the C++ TsType handle."""

    __slots__ = (
        "handle",
        "_registry_generation",
        "_label",
        "is_ref",
        "_bare_map",
        "_json",
        "_cs_class",
        "_py_class",
        "_structured_schema",
    )

    def __init__(self, handle, label):
        self.handle = handle
        self._registry_generation = _hgraph._registry_generation()
        self._label = label
        self.is_ref = False

    def __eq__(self, other):
        # Schema identity is the interned C++ handle (pointer identity in
        # the registry); the label is presentation only.
        if isinstance(other, _TsExpr):
            return self.handle == other.handle
        return NotImplemented

    def __hash__(self):
        return hash(repr(self.handle))

    def __repr__(self):
        return self._label

    def __or__(self, other):
        # Upstream permits ``TS[...] | None`` on ordinary Python helper
        # signatures. Wiring optionality is carried by the default/binding;
        # the native schema remains the non-None time-series type.
        if other is None or other is type(None):
            return self
        import typing

        return typing.Union[self, other]

    def __ror__(self, other):
        if other is None or other is type(None):
            return self
        import typing

        return typing.Union[other, self]


def _resolve(ts):
    if isinstance(ts, _TsExpr):
        return ts.handle
    raise TypeError(f"expected a time-series type (TS[...] etc.), got {ts!r}")


class _GenericType(Exception):
    """Raised internally when a type expression contains a type variable."""

    def __init__(self, label=None, pattern=None):
        super().__init__(label)
        self.label = label
        self.pattern = pattern


def _scalar_pattern(scalar):
    try:
        return _hgraph.scalar_pattern_value(_value_type(scalar))
    except _GenericType as e:
        if e.pattern is None:
            raise TypeError(f"generic scalar {scalar!r} did not provide a C++ pattern") from e
        return e.pattern


def _observed_annotation(annotation):
    """The annotation of what a value consumer observes where ``annotation``
    declares references, ``None`` where it declares none. A bundle of ``REF``
    fields has none either: its observed schema has a name of its own."""
    annotation = resolve_type_alias(annotation)
    if isinstance(annotation, _GenericTsExpr):
        if annotation.is_ref:
            return _observed_annotation(annotation.inner) or annotation.inner
        child = None if annotation.child is None else _observed_annotation(annotation.child)
        return None if child is None else annotation.around(child)
    if (isinstance(annotation, _TsExpr) and not annotation.handle.is_tsb
            and _hgraph.contains_ref(annotation.handle)):
        return _TsExpr(_hgraph.value_ts(annotation.handle), repr(annotation))
    return None


def _declared_shape(annotation, observed):
    """``observed``, the type a value consumer sees at a port, with the
    references ``annotation`` declares put back in. For a declaration that
    names no one type, as ``REF`` of a window of any size does."""
    annotation = resolve_type_alias(annotation)
    if isinstance(annotation, _TsExpr) and _hgraph.contains_ref(annotation.handle):
        return annotation.handle
    if isinstance(annotation, _GenericTsExpr):
        if annotation.is_ref:
            return _hgraph.ref_ts(_declared_shape(annotation.inner, observed))
        if annotation.child is not None and observed.is_tsd:
            return _hgraph.tsd(_hgraph.tsd_key_vt(observed),
                               _declared_shape(annotation.child, _hgraph.tsd_element_ts(observed)))
        if annotation.child is not None and observed.is_tsl:
            return _hgraph.tsl(_declared_shape(annotation.child, _hgraph.tsl_element_ts(observed)),
                               observed.fixed_size)
    return observed


def _type_pattern(ts):
    if isinstance(ts, (_TypeVarSentinel, _typing.TypeVar)):
        if _type_var_is_scalar(ts):
            raise TypeError(f"scalar TypeVar {ts!r} is not a time-series type")
        constraints = [
            constraint.handle
            for constraint in getattr(ts, "__constraints__", ())
            if isinstance(constraint, _TsExpr)
        ]
        if len(constraints) != len(getattr(ts, "__constraints__", ())):
            raise TypeError(f"time-series TypeVar {ts!r} has a non-concrete constraint")
        return (_hgraph.type_pattern_var(_type_var_name(ts), constraints)
                if constraints else _hgraph.type_pattern_var(_type_var_name(ts)))
    if isinstance(ts, _GenericTsExpr):
        if ts.pattern is None:
            raise TypeError(f"generic time-series {ts!r} did not provide a C++ pattern")
        return ts.pattern
    if isinstance(ts, _TsExpr):
        return _hgraph.type_pattern_concrete(ts.handle)
    raise TypeError(f"expected a time-series type (TS[...] etc.), got {ts!r}")


def _substituted_ts_alias(alias, args, annotation):
    """A concrete ``_TsExpr`` for ``Stream[int]`` where ``type Stream[T] = TS[T]``."""
    params = getattr(alias, "__type_params__", ())
    if len(args) != len(params):
        raise TypeError(
            f"type alias {alias.__name__!r} takes {len(params)} parameter(s), "
            f"{len(args)} given"
        )
    pattern = _pattern_of(alias.__value__)
    scalars = {}
    sizes = {}
    for param, arg in zip(params, args):
        if isinstance(arg, int) and not isinstance(arg, bool):
            sizes[param.__name__] = _size_pattern(arg)   # a TSL size, not a type
        else:
            scalars[param.__name__] = _scalar_pattern(arg)
    if scalars:
        pattern = _hgraph.type_pattern_substitute_scalars(pattern, scalars)
    if sizes:
        pattern = _hgraph.type_pattern_substitute_sizes(pattern, sizes)
    resolved = _hgraph.ResolutionScope().resolve_ts(pattern)
    if resolved is None:
        raise TypeError(f"type alias {annotation!r} does not resolve to a concrete type")
    return _TsExpr(resolved, repr(annotation))


def _generic_ts_alias_pattern(annotation):
    """Pattern for a PEP 695 generic alias whose body is a TIME-SERIES type.

    ``type Stream[T] = TS[T]`` used as ``Stream[int]``. The alias body is an
    hgraph expression, not a builtin generic, so it has no ``__getitem__`` to
    substitute through — re-subscripting it raises
    ``'_GenericTsExpr' object is not subscriptable``. What it does carry is a
    C++ ``TypePattern`` with free variables, which substitutes structurally.

    Returns ``None`` for anything that is not such an alias, so the ordinary
    annotation paths are untouched.
    """
    alias_types = _type_alias_types()
    if not alias_types:
        return None
    import typing

    origin = typing.get_origin(annotation)
    if not isinstance(origin, alias_types):
        return None
    args = typing.get_args(annotation)
    params = getattr(origin, "__type_params__", ())
    if not args or not params:
        return None
    body = origin.__value__
    if not isinstance(body, (_TsExpr, _GenericTsExpr)):
        return None
    if len(args) != len(params):
        raise TypeError(
            f"type alias {origin.__name__!r} takes {len(params)} parameter(s), "
            f"{len(args)} given"
        )

    pattern = _pattern_of(body)
    scalars = {}
    sizes = {}
    for param, arg in zip(params, args):
        name = param.__name__
        if isinstance(arg, int) and not isinstance(arg, bool):
            # A TSL size parameter, not a scalar type.
            sizes[name] = _size_pattern(arg)
        else:
            scalars[name] = _scalar_pattern(arg)
    if scalars:
        pattern = _hgraph.type_pattern_substitute_scalars(pattern, scalars)
    if sizes:
        pattern = _hgraph.type_pattern_substitute_sizes(pattern, sizes)
    return pattern


def _ts_union_members(annotation, *, mixed=False):
    """The time-series alternatives of a union input annotation, or ``()``.

    ``TS[int] | TS[str]`` declares one time-series input that accepts either
    type. ``None`` as a member only says the input is optional. A union that
    also has a scalar member is not a time-series input, because the call
    decides whether the parameter is wired: it has no alternatives here
    unless ``mixed`` asks which ones a wired port can take.
    """
    import types
    import typing

    if typing.get_origin(annotation) not in (typing.Union, types.UnionType):
        return ()
    members = tuple(resolve_type_alias(member) for member in typing.get_args(annotation)
                    if member is not type(None))
    alternatives = tuple(filter(_is_ts_annotation, members))
    return alternatives if mixed or alternatives == members else ()


def _is_ts_annotation(annotation):
    """Whether one annotation, not a union, names a time-series type."""
    return isinstance(annotation, (_TsExpr, _GenericTsExpr)) or (
        isinstance(annotation, (_TypeVarSentinel, _typing.TypeVar))
        and not _type_var_is_scalar(annotation))


def _pattern_of(annotation):
    """The C++ TypePattern for ANY time-series annotation - concrete
    (_TsExpr), generic (_GenericTsExpr carries its pattern) or a bare
    sentinel. The single currency of wiring-time resolution."""
    # A PEP 695 alias naming a time-series type (``type PriceTS = TS[float]``)
    # reaches here as the alias object, not as the TS expression it names.
    annotation = resolve_type_alias(annotation)
    ts_alias = _generic_ts_alias_pattern(annotation)
    if ts_alias is not None:
        return ts_alias
    if isinstance(annotation, _TsExpr):
        return _hgraph.type_pattern_concrete(annotation.handle)
    if isinstance(annotation, _GenericTsExpr):
        if annotation.pattern is None:
            raise TypeError(f"generic annotation {annotation!r} carries no C++ pattern")
        return annotation.pattern
    if isinstance(annotation, (_TypeVarSentinel, _typing.TypeVar)):
        return _type_pattern(annotation)
    raise TypeError(f"not a time-series annotation: {annotation!r}")


_ACCEPTED_PREFIX = "~accepted_"
_ACCEPTED_NAMES = itertools.count()


def _accepted_name():
    """A name of its own for one site: no annotation can spell it, and no
    other site shares it."""
    return f"{_ACCEPTED_PREFIX}{next(_ACCEPTED_NAMES)}"


def _accepted_scalar_pattern(pattern):
    """``pattern`` with any type accepted where it says ``object``, at any
    depth; ``None`` where it says ``object`` nowhere."""
    return _hgraph.scalar_pattern_accepting_object(pattern, _accepted_name())


def _accepted_value_pattern(value_type):
    return _accepted_scalar_pattern(_hgraph.scalar_pattern_value(value_type))


def _accepted_payload(scalar, build):
    accepted = _accepted_scalar_pattern(_scalar_pattern(scalar))
    return None if accepted is None else build(accepted)


def _accepted_dict_pattern(key, element, accepted_element):
    accepted_key = _accepted_scalar_pattern(key)
    if accepted_key is None and accepted_element is None:
        return None
    return _hgraph.type_pattern_tsd(accepted_key or key, accepted_element or element())


def _accepted_handle_pattern(handle):
    if handle.is_tsd:
        element = _hgraph.tsd_element_ts(handle)
        return _accepted_dict_pattern(
            _hgraph.scalar_pattern_value(_hgraph.tsd_key_vt(handle)),
            lambda: _hgraph.type_pattern_concrete(element), _accepted_handle_pattern(element))
    if handle.is_tsl:
        element = _accepted_handle_pattern(_hgraph.tsl_element_ts(handle))
        return None if element is None else _hgraph.type_pattern_tsl(
            element, _hgraph.size_pattern_value(handle.fixed_size))
    if handle.is_ts:
        payload = _accepted_value_pattern(_hgraph.ts_value_vt(handle))
        return None if payload is None else _hgraph.type_pattern_ts(payload)
    if handle.is_tss:
        payload = _accepted_value_pattern(_hgraph.vt_element(_hgraph.ts_value_vt(handle)))
        return None if payload is None else _hgraph.type_pattern_tss(payload)
    if handle.kind == TSW[int].handle.kind:
        element_type = _hgraph.vt_element(_hgraph.ts_value_vt(handle))
        return _hgraph.type_pattern_tsw(
            _accepted_value_pattern(element_type)
            or _hgraph.scalar_pattern_var_bound(_accepted_name(), element_type))
    return None   # a bundle is compared by its declared fields


def _accepted_pattern_of(annotation):
    """What a Python input declared ``annotation`` accepts beyond
    ``_pattern_of(annotation)``, as a pattern; ``None`` when that says it all.

    A Python node reads whichever representation it is given, so an input
    declared with ``object`` takes any type there, at any depth of ``TSD``,
    ``TSL``, ``TSS`` and container payloads, and a ``TSW`` takes the sizes of
    its producer. A native input does neither, so this is a rule of the Python
    boundary and not of the native matcher. It is a pattern for
    ``binding_matches`` and native ``map_`` to ask the same question.

    A declaration that observes a ``REF`` accepts nothing beyond its pattern:
    the node may hand the reference on as its declared type, and an output
    cannot bind a reference to another one.

    Every site has its own variable, unique in the process, because the
    patterns of several inputs are matched into one resolution map.
    """
    annotation = resolve_type_alias(annotation)
    if isinstance(annotation, _TsExpr):
        return (None if _hgraph.contains_ref(annotation.handle)
                else _accepted_handle_pattern(annotation.handle))
    if isinstance(annotation, _GenericTsExpr) and annotation.accepted is not None:
        return annotation.accepted()
    return None


def _may_observe_reference(annotation):
    annotation = resolve_type_alias(annotation)
    if isinstance(annotation, _TsExpr):
        return _hgraph.contains_ref(annotation.handle)
    return (isinstance(annotation, _GenericTsExpr)
            and _hgraph.type_pattern_observes_reference(_type_pattern(annotation)))


def _accepted_around(child, build):
    accepted = _accepted_pattern_of(child)
    return None if accepted is None else build(accepted)


def _accepted_generic_dict(key, value):
    return _accepted_dict_pattern(
        _scalar_pattern(key), lambda: _type_pattern(value), _accepted_pattern_of(value))


def _size_pattern(size):
    if isinstance(size, _TypeVarSentinel):
        return _hgraph.size_pattern_var(_type_var_name(size))
    return _hgraph.size_pattern_value(int(size))


def _optional_payload(scalar):
    """``T`` when ``scalar`` is ``Optional[T]`` or ``T | None``; ``None`` for
    any other annotation, a union of more than one type among them."""
    import types
    import typing

    if typing.get_origin(scalar) not in (typing.Union, types.UnionType):
        return None
    args = typing.get_args(scalar)
    members = tuple(arg for arg in args if arg is not type(None))
    if len(members) == 1 and len(members) != len(args):
        return members[0]
    return None


class _TSMeta(type):
    def __getitem__(cls, scalar):
        import collections.abc as _abc
        import typing

        global _TS_EXPR_CACHE_GENERATION
        generation = _hgraph._registry_generation()
        if generation != _TS_EXPR_CACHE_GENERATION:
            _TS_EXPR_CACHE.clear()
            _TS_EXPR_CACHE_GENERATION = generation
        try:
            cached = _TS_EXPR_CACHE.get(scalar)
        except TypeError:
            cached = None
        if cached is not None:
            if isinstance(cached, _TsExpr):
                # A cache hit still records this site's spelling: the
                # reverse binding hands back the most recent one (RFC 0033).
                _bind_python_type(_hgraph.ts_value_vt(cached.handle), scalar)
            return cached

        origin = typing.get_origin(scalar)
        if scalar in (typing.Callable, _abc.Callable) or origin is _abc.Callable:
            expr = _TsExpr(_hgraph.ts(_hgraph.value_type("callable")), "TS[Callable]")
            try:
                _TS_EXPR_CACHE[scalar] = expr
            except TypeError:
                pass
            return expr
        # RFC 0050: directly under ``TS[...]``, ``Optional[T]`` and ``T | None``
        # are the value type that holds one ``T`` or is unset, so the series
        # can tick a value that is null. Anywhere else an ``Optional`` keeps
        # its reading: a field or an element that may be unset.
        # A PEP 695 alias is looked through first, ``type Maybe = int | None``
        # and ``Maybe[int]`` of ``type Maybe[T] = T | None``, so that the alias
        # reads as the type it names. ``scalar`` stays what was written, for
        # the reverse binding.
        payload = _optional_payload(resolve_type_alias(scalar))
        try:
            if payload is not None:
                # Use the payload's TS representation: Callable is runtime
                # data here, not the wiring-time fn selected by _value_type.
                payload_ts = TS[payload]
                if isinstance(payload_ts, _GenericTsExpr):
                    raise _GenericType()
                value_type = _hgraph.optional_vt(_hgraph.ts_value_vt(payload_ts.handle))
                _bind_python_type(value_type, scalar)
            else:
                value_type = _value_type(scalar)
            expr = _TsExpr(_hgraph.ts(value_type), f"TS[{getattr(scalar, '__name__', scalar)}]")
        except _GenericType as e:
            if payload is not None:
                raise TypeError(
                    f"TS[{scalar!r}]: an Optional of a type variable is not supported; "
                    "declare the payload's type"
                ) from None
            expr = _GenericTsExpr(
                f"TS[{scalar!r}]",
                pattern=_hgraph.type_pattern_ts(e.pattern),
                variables=_type_variables_of(scalar),
                accepted=lambda: _accepted_payload(scalar, _hgraph.type_pattern_ts),
            )
            try:
                _TS_EXPR_CACHE[scalar] = expr
            except TypeError:
                pass
            return expr
        from ._compat import CompoundScalar as _CS

        structured_origin = typing.get_origin(scalar) or scalar
        if (
            isinstance(structured_origin, type)
            and (
                issubclass(structured_origin, _CS)
                or _is_python_object_class(structured_origin)
            )
        ):
            # ``_cs_class`` is the established storage-independent Bundle
            # marker used by combine/reflection. It deliberately names the
            # origin because Python aliases are not runtime classes.
            expr._cs_class = structured_origin
            expr._structured_schema = scalar
        if isinstance(scalar, type):
            expr._py_class = scalar   # dispatch reads the DECLARED class
        # BARE frozendict (combine[TS[frozendict]](...)): the key/value
        # types resolve from the wired inputs.
        from ._compat import JSON as _JSON2

        try:
            from frozendict import frozendict as _frozendict
        except ModuleNotFoundError:
            _frozendict = None
        if _frozendict is not None and scalar is _frozendict:
            expr._bare_map = True
        if scalar is _JSON2:
            expr._json = True
        try:
            _TS_EXPR_CACHE[scalar] = expr
        except TypeError:
            pass
        return expr


class TS(metaclass=_TSMeta):
    """TS[scalar] — a single time-series value."""


class _TSSMeta(type):
    def __getitem__(cls, scalar):
        try:
            value_type = _value_type(scalar)
            if not value_type.is_hashable or not value_type.is_equatable:
                raise TypeError(
                    f"TSS element type {scalar!r} must be hashable and equatable")
            return _TsExpr(_hgraph.tss(value_type), f"TSS[{getattr(scalar, '__name__', scalar)}]")
        except _GenericType:
            return _GenericTsExpr(
                f"TSS[{scalar!r}]",
                pattern=_hgraph.type_pattern_tss(_scalar_pattern(scalar)),
                variables=_type_variables_of(scalar),
                accepted=lambda: _accepted_payload(scalar, _hgraph.type_pattern_tss),
            )


class TSS(metaclass=_TSSMeta):
    """TSS[scalar] — a time-series set."""


class _TSDMeta(type):
    @staticmethod
    def from_ts(*args, **kwargs):
        """hgraph parity: combine[TSD](keys, *values) / TSD.from_ts(a=..., b=...)
        wires the combine_tsd operator family (static or ticking key sets)."""
        from ._wiring import wire

        strict = kwargs.pop("__strict__", None)
        if kwargs and not args:
            # the kwargs form: field names are the static key set
            args = (tuple(kwargs.keys()), *kwargs.values())
        extra = {} if strict is None else {"__strict__": strict}
        return wire("combine_tsd", *args, **extra)

    def __getitem__(cls, item):
        key, value = item
        try:
            if isinstance(value, (_GenericTsExpr, _TypeVarSentinel)):
                raise _GenericType()
            key_type = _value_type(key)
            if not key_type.is_hashable or not key_type.is_equatable:
                raise TypeError(
                    f"TSD key type {key!r} must be hashable and equatable")
            return _TsExpr(_hgraph.tsd(key_type, _resolve(value)), f"TSD[{key!r}, {value!r}]")
        except _GenericType:
            return _GenericTsExpr(
                f"TSD[{key!r}, {value!r}]",
                pattern=_hgraph.type_pattern_tsd(_scalar_pattern(key), _type_pattern(value)),
                variables=_type_variables_of((key, value)),
                accepted=None if _may_observe_reference(value)
                else lambda: _accepted_generic_dict(key, value),
                child=value, around=lambda child: TSD[key, child],
            )


class TSD(metaclass=_TSDMeta):
    """TSD[key_scalar, TS[...]] — a keyed time-series dictionary."""


class _SeriesMeta(type):
    def __getitem__(cls, element):
        # Series[T] - an arrow-backed single column. The C++ value kind is
        # the single "series" scalar; the element type documents intent and
        # rides the arrow array at runtime.
        return _value_expr_series(element)


def _value_expr_series(element):
    # A ScalarExpr-like handle over the "series" value type; TS[Series[T]]
    # wraps it as a time series.
    return _SeriesType(element)


class _SeriesType:
    """Series[T]: resolves to the 'series' scalar value type."""

    __slots__ = ("element",)

    def __init__(self, element):
        self.element = element

    def __repr__(self):
        return f"Series[{getattr(self.element, '__name__', self.element)!r}]"


class Series(metaclass=_SeriesMeta):
    """Series[T] - a first-class arrow-backed column scalar."""


class _FrameMeta(type):
    def __getitem__(cls, schema):
        # Frame[Schema] - an arrow-backed table. The C++ value kind is the
        # 'frame' scalar; the typed form carries its column bundle so table
        # operators can resolve columns (an input schema is a MINIMUM
        # requirement, an output schema is exact - the P4 ruling).
        if isinstance(schema, tuple):
            if len(schema) != 2:
                raise TypeError("Frame expects Frame[Row] or Frame[Row, Metadata]")
            return _FrameType(schema[0], schema[1])
        return _FrameType(schema)


class _FrameType:
    """Frame[Schema]: resolves to the typed 'frame' scalar value type."""

    __slots__ = ("schema", "metadata")

    def __init__(self, schema, metadata=None):
        self.schema = schema
        self.metadata = metadata

    def __repr__(self):
        row = getattr(self.schema, "__name__", self.schema)
        if self.metadata is None:
            return f"Frame[{row!r}]"
        metadata = getattr(self.metadata, "__name__", self.metadata)
        return f"Frame[{row!r}, {metadata!r}]"

    def __eq__(self, other):
        return (isinstance(other, _FrameType) and self.schema is other.schema
                and self.metadata is other.metadata)

    def __hash__(self):
        return hash((_FrameType, self.schema, self.metadata))


class Frame(metaclass=_FrameMeta):
    """Frame[Schema] - a first-class arrow-backed table scalar."""


class _TSWMeta(type):
    def __getitem__(cls, item):
        # TSW[T] / TSW[T, WindowSize[N]] / TSW[T, WindowSize[N], WindowSize[M]].
        # Each subscript form maps DIRECTLY onto a C++ type expression:
        # int sizes -> a tick window, timedelta sizes -> a duration window,
        # a WINDOW_SIZE / WINDOW_SIZE_MIN sentinel anywhere -> the generic
        # window pattern (sizes resolve from the wired port). The bare form
        # carries period 0 (supplied at to_window time). A single concrete
        # size means both the maximum and minimum, matching hgraph's TSW
        # shorthand and to_window(ts, period) default.
        items = item if isinstance(item, tuple) else (item,)
        value, sizes = items[0], items[1:]
        label = f"TSW[{item!r}]"
        if any(isinstance(size, _TypeVarSentinel) for size in sizes):
            try:
                element = _hgraph.scalar_pattern_value(_value_type(value))
            except _GenericType as e:
                element = e.pattern
            return _GenericTsExpr(
                label,
                pattern=_hgraph.type_pattern_tsw(element),
                variables=_type_variables_of(items),
                accepted=lambda: _accepted_payload(value, _hgraph.type_pattern_tsw),
            )
        resolved_sizes = (sizes[0], sizes[0]) if len(sizes) == 1 else sizes
        try:
            value_type = _value_type(value)
        except _GenericType as e:
            period = (
                int(resolved_sizes[0])
                if resolved_sizes and isinstance(resolved_sizes[0], int)
                else 0
            )
            min_period = (
                int(resolved_sizes[1])
                if len(resolved_sizes) > 1 and isinstance(resolved_sizes[1], int)
                else 0
            )
            pattern = (
                _hgraph.type_pattern_tsw(e.pattern, period, min_period)
                if period > 0
                else _hgraph.type_pattern_tsw(e.pattern)
            )
            return _GenericTsExpr(
                label, pattern=pattern, variables=_type_variables_of(items),
                accepted=lambda: _accepted_payload(value, _hgraph.type_pattern_tsw)
                or _hgraph.type_pattern_tsw(_scalar_pattern(value)),
            )
        if any(isinstance(size, datetime.timedelta) for size in resolved_sizes):
            return _TsExpr(_hgraph.tsw_duration(value_type, *resolved_sizes), label)
        return _TsExpr(_hgraph.tsw(value_type, *(resolved_sizes or (0,))), label)


class TSW(metaclass=_TSWMeta):
    """TSW[T] — a tick-based window over TS[T]."""


class WindowSize:
    """WindowSize[N] — TSW size marker (N ticks, or a timedelta duration)."""

    def __class_getitem__(cls, size):
        if isinstance(size, datetime.timedelta):
            return size
        return int(size)


class Size:
    """Size[N] — the fixed-size marker for TSL."""

    def __class_getitem__(cls, size):
        return int(size)


class _TSLMeta(type):
    @staticmethod
    def from_ts(*ports, tp=None):
        """hgraph parity: build a TSL from individual TS ports. A single
        iterable argument expands; ``tp=`` forces the element type (ports of
        a narrower type convert to it)."""
        import types
        import _hgraph as _m

        from ._wiring import WiringPort, _unwrap, wire

        if len(ports) == 1 and isinstance(ports[0], (types.GeneratorType, list, tuple)):
            ports = tuple(ports[0])
        if tp is not None and isinstance(tp, _TsExpr):
            ports = tuple(
                p if isinstance(p, WiringPort) and _unwrap(p).ts_type == tp.handle
                else wire("convert", p, output_type=tp)
                for p in ports)
        return WiringPort(_m.tsl_port([_unwrap(p) for p in ports]))

    def __getitem__(cls, item):
        element, size = item
        try:
            if isinstance(element, (_GenericTsExpr, _TypeVarSentinel)) or isinstance(size, _TypeVarSentinel):
                raise _GenericType()
            return _TsExpr(_hgraph.tsl(_resolve(element), int(size)), f"TSL[{element!r}, {size}]")
        except _GenericType:
            return _GenericTsExpr(
                f"TSL[{element!r}, {size!r}]",
                pattern=_hgraph.type_pattern_tsl(_type_pattern(element), _size_pattern(size)),
                variables=_type_variables_of((element, size)),
                accepted=None if _may_observe_reference(element) else lambda: _accepted_around(
                    element, lambda child: _hgraph.type_pattern_tsl(child, _size_pattern(size))),
                child=element, around=lambda child: TSL[child, size],
            )


class TSL(metaclass=_TSLMeta):
    """A time-series list. Use Size[N] (N >= 0) for a fixed list or Size[-1] for a growing list."""


class TimeSeriesSchema:
    """Subclass with annotated TS fields to describe a TSB shape."""

    __scalar_type__ = None

    def __init_subclass__(cls, *, namespace=None, **kwargs):
        """Optionally bind a Python schema to a native named-TSB namespace.

        Python-authored schemas use their module and qualified class name
        as their nominal identity. Installed native extensions can supply
        ``namespace=`` to resolve the same globally named TSB as their public
        C++ schema.
        """
        super().__init_subclass__(**kwargs)
        if namespace is not None:
            if not isinstance(namespace, str) or not namespace:
                raise TypeError(
                    "TimeSeriesSchema namespace must be a non-empty string"
                )
            cls.__time_series_namespace__ = namespace

    @classmethod
    def scalar_type(cls):
        """Return the CompoundScalar this schema was lifted from, if any."""
        return cls.__dict__.get("__scalar_type__")

    @staticmethod
    def from_scalar_schema(schema):
        """Lift every logical structured scalar field to a ``TS`` field.

        The generated class is cached on the scalar schema, matching the
        upstream API and preserving nominal identity across repeated calls.
        """
        from ._compat import CompoundScalar

        if schema is CompoundScalar:
            return TimeSeriesSchema
        if (
            not isinstance(schema, type)
            or not (
                issubclass(schema, CompoundScalar)
                or _is_python_object_class(schema)
            )
        ):
            raise TypeError(
                "Can only create bundle schema from structured scalar "
                f"classes, not {schema!r}")
        cached = schema.__dict__.get("__bundle_type__")
        if cached is not None:
            return cached

        annotations = {
            name: TS[annotation]
            for name, annotation in (
                _compound_python_field_types(schema)
                if issubclass(schema, CompoundScalar)
                else _python_object_python_field_types(schema)
            ).items()
        }
        bundle = type(
            f"{schema.__name__}Bundle",
            (TimeSeriesSchema,),
            {"__annotations__": annotations, "__module__": schema.__module__},
        )
        bundle.__scalar_type__ = schema
        schema.__bundle_type__ = bundle
        return bundle

    @classmethod
    @functools.lru_cache(maxsize=None)
    def to_scalar_schema(cls):
        """Create the full-value ``CompoundScalar`` represented by this TSB.

        This is authoring metadata only: field shapes are derived from the
        resolved native time-series schemas, while the C++ type registry
        remains the source of runtime storage and conversion semantics.
        """
        import dataclasses

        from ._compat import CompoundScalar

        if cls is TimeSeriesSchema:
            return CompoundScalar
        if not issubclass(cls, TimeSeriesSchema):
            raise TypeError(
                f"Can only convert bundle schemas to scalar schemas, not {cls!r}")

        scalar_type = cls.__dict__.get("__scalar_type__")
        if scalar_type is not None:
            return scalar_type

        bases = tuple(
            base.to_scalar_schema()
            if isinstance(base, type) and issubclass(base, TimeSeriesSchema)
            else base
            for base in cls.__bases__
        )

        scalar_schema = type(
            f"{cls.__name__}Struct",
            bases,
            {
                "__annotations__": {
                    name: _time_series_full_value_type(field_type)
                    for name, field_type in _evaluated_annotations(cls).items()
                },
                "__module__": cls.__module__,
            },
        )
        if hasattr(scalar_schema, "__dataclass_fields__"):
            params = scalar_schema.__dataclass_params__
            scalar_schema = dataclasses.dataclass(
                scalar_schema,
                frozen=params.frozen,
                init=params.init,
                eq=params.eq,
                repr=params.repr,
            )
        else:
            scalar_schema = dataclasses.dataclass(frozen=True)(scalar_schema)
        scalar_schema.__bundle_type__ = cls
        return scalar_schema


def _value_type_python_type(value_type):
    python_type = _hgraph.python_type_for_value(value_type)
    if isinstance(python_type, _hgraph.ValueType):
        raise TypeError(
            f"native scalar schema {value_type!r} has no Python type binding")
    return python_type


def _time_series_full_value_type(ts_type):
    """Python full-value type for one resolved time-series annotation."""
    if not isinstance(ts_type, _TsExpr):
        raise TypeError(
            "to_scalar_schema requires resolved time-series fields, "
            f"got {ts_type!r}")

    handle = ts_type.handle
    if handle.is_ref:
        return _time_series_full_value_type(
            _TsExpr(_hgraph.ref_target(handle), repr(handle)))
    if handle.kind == _hgraph.TS_KIND_TSW:
        return _value_type_python_type(
            _hgraph.vt_element(_hgraph.ts_value_vt(handle)))
    if handle.is_ts:
        return _value_type_python_type(_hgraph.ts_value_vt(handle))
    if handle.is_tss:
        element = _value_type_python_type(
            _hgraph.vt_element(_hgraph.ts_value_vt(handle)))
        return frozenset[element]
    if handle.is_tsd:
        key = _value_type_python_type(_hgraph.tsd_key_vt(handle))
        value = _time_series_full_value_type(
            _TsExpr(_hgraph.tsd_element_ts(handle), repr(handle)))
        return dict[key, value]
    if handle.is_tsl:
        element = _time_series_full_value_type(
            _TsExpr(_hgraph.tsl_element_ts(handle), repr(handle)))
        return tuple[element, ...]
    if handle.is_tsb:
        schema = _TSB_SCHEMA_CLASSES.get(handle)
        if schema is None or not issubclass(schema, TimeSeriesSchema):
            raise TypeError(f"TSB field {ts_type!r} has no TimeSeriesSchema binding")
        return schema.to_scalar_schema()
    raise TypeError(
        f"to_scalar_schema does not support time-series field {ts_type!r}")


class _TSBMeta(type):
    def _schema_replacements(cls, bindings):
        """(scalar, size, time-series) pattern replacements for (parameter, argument) pairs."""
        import typing
        from ._compat import CompoundScalar as _CS

        scalar_replacements = {}
        size_replacements = {}
        ts_replacements = {}
        for parameter, argument in bindings:
            if not _type_var_is_scalar(parameter):
                if isinstance(argument, (typing.TypeVar, _TypeVarSentinel)):
                    if _type_var_is_scalar(argument):
                        raise TypeError(
                            f"time-series schema parameter {parameter!r} cannot be "
                            f"specialized with scalar type variable {argument!r}")
                    # The common unresolved spelling, for example
                    # ``TableEdits[K, TIME_SERIES_TYPE]``, already carries the
                    # correct variable name in every field pattern.
                    if _type_var_name(parameter) != _type_var_name(argument):
                        raise TypeError(
                            "renaming an unresolved time-series schema parameter "
                            "is not supported; specialize it with a concrete "
                            "time-series type")
                    continue

                ts_argument = None
                if isinstance(argument, _TsExpr):
                    ts_argument = argument
                else:
                    argument_origin = typing.get_origin(argument) or argument
                    if (
                        isinstance(argument_origin, type)
                        and (
                            issubclass(argument_origin, (TimeSeriesSchema, _CS))
                            or _is_python_object_class(argument_origin)
                        )
                    ):
                        # TSB accepts structured scalar classes by lifting
                        # them through TimeSeriesSchema.from_scalar_schema.
                        # Apply the same conversion when that class appears
                        # as a generic schema argument so annotation
                        # construction has one consistent TSB contract.
                        ts_argument = cls[argument]
                if not isinstance(ts_argument, _TsExpr):
                    raise TypeError(
                        f"time-series schema parameter {parameter!r} requires a "
                        f"concrete time-series type, got {argument!r}")
                ts_replacements[_type_var_name(parameter)] = _hgraph.type_pattern_concrete(
                    ts_argument.handle)
                continue

            if isinstance(argument, int) and not isinstance(argument, bool):
                size_replacements[_type_var_name(parameter)] = _hgraph.size_pattern_value(argument)
                continue
            if isinstance(argument, (_TypeVarSentinel, typing.TypeVar)):
                if not _type_var_is_scalar(argument):
                    raise TypeError(
                        f"scalar schema parameter {parameter!r} cannot be "
                        f"specialized with time-series type variable {argument!r}")
                replacement = _hgraph.scalar_pattern_var(_type_var_name(argument))
                size_replacements[_type_var_name(parameter)] = _hgraph.size_pattern_var(
                    _type_var_name(argument))
            else:
                if isinstance(argument, (_TsExpr, _GenericTsExpr)):
                    raise TypeError(
                        f"scalar schema parameter {parameter!r} cannot be "
                        f"specialized with time-series type {argument!r}")
                replacement = _scalar_pattern(argument)
            scalar_replacements[_type_var_name(parameter)] = replacement
        return scalar_replacements, size_replacements, ts_replacements

    def _schema_base_replacements(cls, origin, replacements):
        """For each class in ``origin``'s MRO, the steps that turn its field
        patterns into ``origin``'s: the arguments given to it as a generic
        base, then its subclass's, ending with the specialization itself."""
        import typing

        chains = {origin: [replacements]}
        for base in origin.__mro__[1:]:
            children = [child for child in chains if base in child.__bases__]
            if not children:
                continue
            chains[base] = chains[children[0]]
            if not issubclass(base, TimeSeriesSchema):
                continue
            for child in children:
                alias = next(
                    (item for item in child.__dict__.get("__orig_bases__", ())
                     if typing.get_origin(item) is base), None)
                if alias is None:
                    continue
                bindings = [
                    (parameter, argument)
                    for parameter, argument in zip(base.__parameters__, typing.get_args(alias))
                    if parameter is not argument
                ]
                # A base's time-series variable may be given a still generic
                # time series; a specialization may not.
                generic = [
                    (parameter, argument) for parameter, argument in bindings
                    if not _type_var_is_scalar(parameter) and (
                        isinstance(argument, _GenericTsExpr)
                        or isinstance(argument, (typing.TypeVar, _TypeVarSentinel))
                        and not _type_var_is_scalar(argument))
                ]
                step = cls._schema_replacements(
                    [binding for binding in bindings if binding not in generic])
                step[2].update(
                    (_type_var_name(parameter), _pattern_of(argument))
                    for parameter, argument in generic)
                chains[base] = [step, *chains[child]]
                break
        return chains

    def __getitem__(cls, schema):
        if isinstance(schema, (_TypeVarSentinel, _typing.TypeVar)):
            return _GenericTsExpr(
                f"TSB[{schema!r}]",
                pattern=_hgraph.type_pattern_tsb(_type_var_name(schema)),
                variables=(schema,),
            )
        # hgraph's INLINE schema: TSB["lhs": TS[int], "rhs": TS[int]] - an
        # un-named structural bundle with the given fields.
        if isinstance(schema, slice):
            schema = (schema,)
        if isinstance(schema, tuple) and schema and all(isinstance(s, slice) for s in schema):
            fields = [(s.start, _resolve(s.stop)) for s in schema]
            label = ", ".join(f"{n}: {t!r}" for n, t in fields)
            return _TsExpr(_hgraph.un_named_tsb_type(fields), f"TSB[{label}]")
        # ``typing.Generic`` produces an alias rather than a class. Resolve
        # the origin for MRO/field discovery and specialize its field patterns
        # through the shared C++ TypePattern substitution primitive.
        import typing
        from ._compat import CompoundScalar as _CS

        origin = typing.get_origin(schema) or schema
        type_args = tuple(typing.get_args(schema))
        # Compatibility schemas such as BoolResult manufacture a plain
        # annotated class. TimeSeriesSchema remains the public authoring base,
        # but the structural legacy form is intentionally accepted here.
        if not isinstance(origin, type):
            raise TypeError(f"TSB expects an annotated schema class, got {schema!r}")
        parameters = tuple(getattr(origin, "__parameters__", ()))
        if type_args and len(type_args) != len(parameters):
            raise TypeError(
                f"TimeSeriesSchema {origin.__qualname__} expects {len(parameters)} generic arguments, "
                f"got {len(type_args)}")

        replacements = cls._schema_replacements(zip(parameters, type_args))
        scalar_replacements, size_replacements, ts_replacements = replacements

        is_cs = issubclass(origin, _CS)
        is_python_object = _is_python_object_class(origin)
        compound_meta = None
        scalar_schema = (
            schema
            if is_cs or is_python_object
            else origin.scalar_type()
            if issubclass(origin, TimeSeriesSchema)
            else None
        )
        if scalar_schema is not None:
            # TSB[structured scalar]: scalar annotations LIFT to TS fields;
            # the bundle keeps the scalar Bundle name so conversion uses the
            # registered native or Python-owned construction policy.
            try:
                compound_meta = _value_type(scalar_schema)
            except _GenericType:
                # Keep an unspecialized structured scalar as a C++ type
                # pattern; its nominal Bundle is created after resolution.
                compound_meta = None
            # An authored TimeSeriesSchema may associate a scalar snapshot
            # whose collection fields have different storage shapes. Preserve
            # its declared TS fields and use the scalar only for materializing
            # complete values below.
            if compound_meta is not None and (is_cs or is_python_object):
                expression = _TsExpr(
                    _hgraph.tsb(compound_meta), f"TSB[{origin.__name__}]")
                _TSB_SCHEMA_CLASSES[expression.handle] = origin
                _hgraph.register_tsb_compound_class(
                    expression.handle, compound_meta)
                return expression
        # (annotation, replacement steps) by field name.
        annotations = {}
        if is_cs or is_python_object:
            substitutions = dict(zip(parameters, type_args))
            annotations = {
                name: (TS[_substitute_typevars(tp, substitutions)], [replacements])
                for name, tp in (
                    _compound_python_field_types(origin)
                    if is_cs
                    else _python_object_python_field_types(origin)
                ).items()
            }
        else:
            # hgraph parity: schema INHERITANCE - base-class fields first
            # (MRO reversed), subclass fields after; later duplicates
            # override.
            chains = cls._schema_base_replacements(origin, replacements)
            for klass in reversed(origin.__mro__):
                for name, ts in _evaluated_annotations(klass).items():
                    annotations[name] = (ts, chains.get(klass, []))

        field_names = []
        field_patterns = []
        fields = []
        generic = False
        scope = _hgraph.ResolutionScope()
        for name, (ts, steps) in annotations.items():
            pattern = _pattern_of(ts)
            for scalars, sizes, series in steps:
                if scalars:
                    pattern = _hgraph.type_pattern_substitute_scalars(pattern, scalars)
                if sizes:
                    pattern = _hgraph.type_pattern_substitute_sizes(pattern, sizes)
                if series:
                    pattern = _hgraph.type_pattern_substitute_ts(pattern, series)
            resolved = scope.resolve_ts(pattern)
            field_names.append(name)
            field_patterns.append(pattern)
            if resolved is None:
                generic = True
            else:
                fields.append((name, resolved))
        if generic:
            return _GenericTsExpr(
                f"TSB[{origin.__name__}]",
                pattern=_hgraph.type_pattern_tsb_fields(field_names, field_patterns),
                variables=_type_variables_of(schema),
            )

        # Native registration is process-wide, while Python class names are
        # scoped by module and enclosing classes/functions. Keep the short
        # name only in the expression's display label, never as its identity.
        name = compound_meta.name if compound_meta is not None else origin.__name__
        time_series_namespace = origin.__dict__.get("__time_series_namespace__")
        if compound_meta is None and time_series_namespace is not None:
            name = f"{time_series_namespace}::{origin.__name__}"
        qualname = getattr(origin, "__qualname__", origin.__name__)
        if compound_meta is None and time_series_namespace is None:
            # A plain TSB and a CompoundScalar both register a native Bundle
            # value schema. Keep the family distinct, then preserve the
            # otherwise ambiguous module/qualname boundary with ``::`` (not a
            # legal Python identifier component).
            name = f"python::tsb::{origin.__module__}::{qualname}"
        released_name = origin.__dict__.get("__released_time_series_name__", "")
        if compound_meta is None and type_args:
            generic_name = name
            name += "[" + ",".join(_compound_specialization_token(arg) for arg in type_args) + "]"
            if not released_name:
                # An argument that holds a renamed bundle renames this one.
                released_name = generic_name + "[" + ",".join(
                    _compound_specialization_token(arg, released=True) for arg in type_args) + "]"
                if released_name == name:
                    released_name = ""
        if compound_meta is None and origin.__dict__.get("__unnamed_time_series_schema__", False):
            # ts_schema(...) builds an unnamed schema: it is the structural
            # bundle, which matches any bundle with the same fields (WIR-15).
            native = _hgraph.un_named_tsb(fields)
        else:
            native = _hgraph.tsb(name, fields, released_name)
        expression = _TsExpr(native, f"TSB[{origin.__name__}]")
        _TSB_SCHEMA_CLASSES[expression.handle] = origin
        if compound_meta is not None:
            _hgraph.register_tsb_compound_class(expression.handle, compound_meta)
        return expression


class TSB(metaclass=_TSBMeta):
    """TSB[SchemaClass] — a named time-series bundle."""


class _ContextExpr:
    """CONTEXT[X] — a context-injected parameter's type marker."""

    __slots__ = ("ts",)

    def __init__(self, ts):
        self.ts = ts

    def __repr__(self):
        return f"CONTEXT[{self.ts!r}]"


class _CONTEXTMeta(type):
    def __getitem__(cls, item):
        if isinstance(item, (_TsExpr, _GenericTsExpr)):
            return _ContextExpr(item)
        if isinstance(item, (_TypeVarSentinel, _typing.TypeVar)) and not _type_var_is_scalar(item):
            return _ContextExpr(item)
        # CONTEXT[SomeScalar] means CONTEXT[TS[SomeScalar]] (hgraph parity).
        return _ContextExpr(TS[item])


class CONTEXT(metaclass=_CONTEXTMeta):
    """Annotate a node parameter as context-injected: resolved from the
    nearest published ``with port:`` context of matching type (and name,
    when specified). Default ``None`` = optional; ``REQUIRED`` /
    ``REQUIRED["name"]`` = mandatory."""


class _Required:
    __slots__ = ("name",)

    def __init__(self, name=None):
        self.name = name

    def __getitem__(self, name):
        return _Required(name)

    def __repr__(self):
        return f"REQUIRED[{self.name!r}]" if self.name else "REQUIRED"


REQUIRED = _Required()


class _TypeVarSentinelMeta(type):
    def __instancecheck__(cls, instance):
        import typing

        return super().__instancecheck__(instance) or isinstance(instance, typing.TypeVar)


class _TypeVarSentinel(metaclass=_TypeVarSentinelMeta):
    """hgraph's generic type variables (SCALAR / TIME_SERIES_TYPE / ...):
    usable as annotations - resolution happens from the wired arguments,
    exactly like an un-annotated parameter. ``is_scalar`` mirrors upstream's
    HgScalarTypeVar/HgTimeSeriesTypeVar split (a SCALAR-kind parameter is
    never a time-series input)."""

    __slots__ = ("name", "is_scalar", "__constraints__")

    def __init__(self, name, is_scalar=False, constraints=()):
        self.name = name
        self.is_scalar = is_scalar
        self.__constraints__ = tuple(constraints)

    def __repr__(self):
        return self.name


import typing as _typing


def _type_var_name(value):
    """Return the resolution name without mutating ``typing.TypeVar`` objects."""
    return getattr(value, "name", getattr(value, "__name__", str(value)))


def _type_var_is_scalar(value):
    """Classify a generic variable by its declared bound or constraints.

    Python ``TypeVar`` is used for both scalar schemas and time-series schemas
    by compatibility clients. A time-series bound/constraint is authoritative;
    unbounded variables retain the scalar default used by CompoundScalar
    generics.
    """
    if not isinstance(value, _typing.TypeVar):
        return bool(getattr(value, "is_scalar", False))
    candidates = (*getattr(value, "__constraints__", ()), getattr(value, "__bound__", None))
    return not any(
        isinstance(candidate, (_TsExpr, _GenericTsExpr))
        or (
            isinstance(candidate, type)
            and issubclass(candidate, TimeSeriesSchema)
        )
        for candidate in candidates
    )


SCALAR = _typing.TypeVar("SCALAR")
SCHEMA = _typing.TypeVar("SCHEMA", bound="CompoundScalar")
TS_SCHEMA = _TypeVarSentinel("TS_SCHEMA")
SCALAR_1 = _TypeVarSentinel("SCALAR_1", is_scalar=True)
SCALAR_2 = _TypeVarSentinel("SCALAR_2", is_scalar=True)
KEYABLE_SCALAR = _TypeVarSentinel("KEYABLE_SCALAR", is_scalar=True)
NUMBER = _TypeVarSentinel("NUMBER", is_scalar=True, constraints=(int, float))
NUMBER_2 = _TypeVarSentinel("NUMBER_2", is_scalar=True, constraints=(int, float))
TIME_SERIES_TYPE = _typing.TypeVar("TIME_SERIES_TYPE", bound=TimeSeriesSchema)
TIME_SERIES_TYPE_1 = _typing.TypeVar("TIME_SERIES_TYPE_1", bound=TimeSeriesSchema)
TIME_SERIES_TYPE_2 = _typing.TypeVar("TIME_SERIES_TYPE_2", bound=TimeSeriesSchema)
OUT = _TypeVarSentinel("OUT")
K_1 = _typing.TypeVar("K_1")
SIZE = _typing.TypeVar("SIZE")
V = _TypeVarSentinel("V")
K = _typing.TypeVar("K")
WINDOW_SIZE = _TypeVarSentinel("WINDOW_SIZE", is_scalar=True)
ENUM = _TypeVarSentinel("ENUM", is_scalar=True)
WINDOW_SIZE_MIN = _TypeVarSentinel("WINDOW_SIZE_MIN", is_scalar=True)
TABLE = _TypeVarSentinel("TABLE", is_scalar=True)
COMPOUND_SCALAR = _typing.TypeVar("COMPOUND_SCALAR", bound="CompoundScalar")
COMPOUND_SCALAR_1 = _typing.TypeVar("COMPOUND_SCALAR_1", bound="CompoundScalar")


def with_signature(fn=None, *, annotations=None, args=None, kwargs=None, defaults=None,
                   return_annotation=None):
    """hgraph parity (ported from upstream _typing_utils): rewrite a
    function's signature - per-param annotation overrides, expansion of
    ``*args``/``**kwargs`` into named parameters, and the return type."""
    from inspect import signature, Parameter, Signature

    if fn is None:
        return lambda f: with_signature(f, annotations=annotations, args=args, kwargs=kwargs,
                                        defaults=defaults, return_annotation=return_annotation)

    sig = signature(fn)
    annotations = annotations or {}
    defaults = defaults or {}
    new_params = []
    new_annotations = {}
    for n, parameter in sig.parameters.items():
        if parameter.kind in (Parameter.POSITIONAL_OR_KEYWORD, Parameter.POSITIONAL_ONLY,
                              Parameter.KEYWORD_ONLY):
            if n in annotations:
                new_params.append(Parameter(n, Parameter.POSITIONAL_OR_KEYWORD,
                                            annotation=annotations[n],
                                            default=defaults.get(n, Parameter.empty)))
                new_annotations[n] = annotations[n]
            else:
                new_params.append(parameter)
                new_annotations[n] = parameter.annotation
        if parameter.kind == Parameter.VAR_POSITIONAL:
            if args is None:
                if n in annotations:
                    new_params.append(Parameter(n, Parameter.VAR_POSITIONAL,
                                                annotation=annotations[n],
                                                default=defaults.get(n, Parameter.empty)))
                    new_annotations[n] = annotations[n]
                else:
                    raise ValueError(
                        f"with_signature was not provided annotations for args however there is a "
                        f"*{n} and no entry in annotations")
            else:
                for n, a in args.items():
                    new_params.append(Parameter(n, Parameter.POSITIONAL_OR_KEYWORD, annotation=a,
                                                default=defaults.get(n, Parameter.empty)))
                    new_annotations[n] = a
            args = None
        if parameter.kind == Parameter.VAR_KEYWORD:
            for n, a in (kwargs or {}).items():
                new_params.append(Parameter(n, Parameter.KEYWORD_ONLY, annotation=a,
                                            default=defaults.get(n, Parameter.empty)))
                new_annotations[n] = a
            kwargs = None

    if args is not None:
        raise ValueError("with_signature was provided annotations for *args however there is no "
                         "*argument in the current function signature")
    if kwargs is not None:
        raise ValueError("with_signature was provided annotations for **kwargs however there is no "
                         "**argument in the current function signature")
    if return_annotation is not None:
        new_annotations["return"] = return_annotation

    fn.__signature__ = Signature(parameters=new_params, return_annotation=return_annotation)
    fn.__annotations__ = new_annotations
    return fn


def _type_variable_children(value):
    if isinstance(value, _GenericTsExpr):
        return value.variables
    if isinstance(value, _ContextExpr):
        return (value.ts,)
    if isinstance(value, _ArrayType):
        return (value.element, value.dimensions)
    if isinstance(value, _SeriesType):
        return (value.element,)
    if isinstance(value, _FrameType):
        return (value.schema, value.metadata)
    if isinstance(value, dict):
        return tuple(value.keys()) + tuple(value.values())
    if isinstance(value, (tuple, list, set, frozenset)):
        return value
    return (*_typing.get_args(value), *getattr(value, "__parameters__", ()))


def _type_variables_of(annotation):
    """Return the original Python generic variables retained by an annotation.

    Native ``TypePattern`` objects preserve variable names and matching rules,
    but service specialization also needs the Python objects for scalar versus
    time-series classification and for their constraints.
    """
    found = {}

    def visit(value):
        if isinstance(value, (_TypeVarSentinel, _typing.TypeVar)):
            found.setdefault(_type_var_name(value), value)
            return
        for child in _type_variable_children(value):
            visit(child)

    visit(annotation)
    return tuple(found.values())


class _GenericTsExpr:
    """A generic (unresolved) time-series annotation: TS[SCALAR] etc.
    Treated like an absent annotation - types resolve from wired ports or
    sample values. ``is_ref``/``inner`` carry REF[TYPEVAR] structure so
    generic py nodes can resolve from actual arguments."""

    __slots__ = ("label", "is_ref", "inner", "pattern", "variables", "accepted",
                 "child", "around")

    def __init__(self, label, is_ref=False, inner=None, pattern=None, variables=(),
                 accepted=None, child=None, around=None):
        self.label = label
        self.is_ref = is_ref
        self.inner = inner
        self.pattern = pattern
        self.variables = tuple(variables)
        # Builds what ``_accepted_pattern_of`` returns; ``None`` on a kind that
        # is never widened (``REF``, ``TSB``) and on a collection of one.
        self.accepted = accepted
        # A collection's element annotation, and what builds the same
        # collection of another one.
        self.child = child
        self.around = around

    def __repr__(self):
        return self.label

    def __or__(self, other):
        if other is None or other is type(None):
            return self
        import typing

        return typing.Union[self, other]

    def __ror__(self, other):
        if other is None or other is type(None):
            return self
        import typing

        return typing.Union[other, self]


# SIGNAL - an input consumed for its ticks only; any time-series type binds.
SIGNAL = _GenericTsExpr("SIGNAL", pattern=_hgraph.type_pattern_signal())


class _ArrayType:
    """Resolved or generic shaped-array scalar expression."""

    __slots__ = ("element", "dimensions")

    def __init__(self, element, dimensions):
        self.element = element
        self.dimensions = tuple(dimensions)

    @property
    def __args__(self):
        return (self.element, *self.dimensions)

    def __repr__(self):
        suffix = "" if not self.dimensions else ", " + ", ".join(
            f"Size[{dimension}]" for dimension in self.dimensions
        )
        return f"Array[{self.element!r}{suffix}]"

    def __eq__(self, other):
        return (isinstance(other, _ArrayType) and self.element == other.element
                and self.dimensions == other.dimensions)

    def __hash__(self):
        return hash((self.element, self.dimensions))


class Array:
    """Array[T, Size[...]] - a native shaped-array scalar annotation."""

    def __class_getitem__(cls, item):
        items = item if isinstance(item, tuple) else (item,)
        if not items:
            raise TypeError("Array requires an element type")
        return _ArrayType(items[0], items[1:])


class _SharedType:
    """Resolved scalar storage annotation used by ``Shared[T]``."""

    __slots__ = ("element",)

    def __init__(self, element):
        self.element = element

    @property
    def __args__(self):
        return (self.element,)

    def __repr__(self):
        return f"Shared[{self.element!r}]"

    def __eq__(self, other):
        return isinstance(other, _SharedType) and self.element == other.element

    def __hash__(self):
        return hash((Shared, self.element))


class Shared:
    """Immutable native storage for a scalar value.

    ``Shared[T]`` is visible in time-series schema metadata while conversion
    remains transparent: Python readers and node callables receive ``T``.
    """

    def __class_getitem__(cls, item):
        return _SharedType(item)


def ts_schema(**kwargs):
    """hgraph parity: build an un-named TimeSeriesSchema type from kwargs.
    The type name is derived from the field spec so equal schemas intern to
    the same TSB name and different ones never collide."""
    import hashlib

    label = "_".join(f"{name}_{ts!r}" for name, ts in kwargs.items())
    digest = hashlib.md5(label.encode()).hexdigest()[:12]
    schema = type(f"UnNamedTimeSeriesSchema_{digest}", (TimeSeriesSchema,), {})
    schema.__annotations__ = dict(kwargs)
    # Registered natively as an unnamed bundle (runtime spec WIR-15).
    schema.__unnamed_time_series_schema__ = True
    return schema


def compound_scalar(**kwargs):
    """hgraph parity: build an un-named CompoundScalar type from kwargs (the
    ts_schema analogue at the scalar layer). The type name derives from the
    field spec so equal shapes intern to the same C++ bundle."""
    import dataclasses
    import hashlib

    from ._compat import CompoundScalar

    label = "_".join(f"{name}_{tp!r}" for name, tp in kwargs.items())
    digest = hashlib.md5(label.encode()).hexdigest()[:12]
    # Upstream's anonymous schemas are commonly used as sparse predicates,
    # for example ``compound_scalar(a=int, b=int)(a=1)``.  A regular dataclass
    # would make both fields required; default every anonymous field to None so
    # an omitted field remains unset at the native Bundle boundary.
    namespace = {
        "__annotations__": dict(kwargs),
        "__unnamed_compound__": True,
        **{name: None for name in kwargs},
    }
    cls = type(f"UnNamedCompoundScalar_{digest}", (CompoundScalar,), namespace)
    return dataclasses.dataclass(frozen=True)(cls)


class _DefaultTypeArg:
    """``DEFAULT[X]`` - X, tagged as this signature's default type argument.

    An unnamed pre-resolution item (``my_node[TS[int]]``) binds this type
    variable. The marker is unwrapped by the signature scan of whatever
    consumes it, so nothing downstream ever sees it: annotations and defaults
    are restored to the bare ``X`` before any pattern is lowered.
    """

    __slots__ = ("type_var",)

    def __init__(self, type_var):
        self.type_var = type_var

    def __repr__(self):
        return f"DEFAULT[{self.type_var!r}]"


class _DefaultMeta(type):
    def __getitem__(cls, item):
        return _DefaultTypeArg(item)


class DEFAULT(metaclass=_DefaultMeta):
    """hgraph's DEFAULT marker.

    ``DEFAULT[X]`` marks X as the signature's default type argument, so an
    unnamed ``[]`` pre-resolution binds it. The bare class doubles as the
    default-branch key for ``switch_``, matching upstream.
    """


def _unwrap_default(value):
    return value.type_var if isinstance(value, _DefaultTypeArg) else value


def default_type_var_of(signature):
    """Return ``(cleaned_signature, default_type_var_name)``.

    Strips every ``DEFAULT[X]`` marker out of ``signature`` - whether it
    appears as a parameter annotation, a parameter default, or the return
    annotation - and reports the name of the type variable it marked. A
    signature with no marker is returned unchanged.
    """
    marked = [
        value
        for parameter in signature.parameters.values()
        for value in (parameter.annotation, parameter.default)
        if isinstance(value, _DefaultTypeArg)
    ]
    if isinstance(signature.return_annotation, _DefaultTypeArg):
        marked.append(signature.return_annotation)
    if not marked:
        return signature, None

    names = {_type_var_name(entry.type_var) for entry in marked}
    if len(names) > 1:
        rendered = ", ".join(sorted(names))
        raise TypeError(
            f"DEFAULT is declared on more than one type variable ({rendered}); "
            "a signature has at most one default type argument")

    parameters = [
        parameter.replace(annotation=_unwrap_default(parameter.annotation),
                          default=_unwrap_default(parameter.default))
        for parameter in signature.parameters.values()
    ]
    return (signature.replace(
        parameters=parameters,
        return_annotation=_unwrap_default(signature.return_annotation)),
        next(iter(names)))


def wiring_signature_of(fn):
    """The hgraph wiring signature of ``fn``: ``(signature, default_type_var)``.

    Every decorator that reads a user function's signature goes through this,
    so ``DEFAULT[...]`` is stripped exactly once and in one place. Reading
    ``inspect.signature`` directly leaves the marker in the annotations, where
    it reaches pattern lowering and fails.
    """
    import inspect as _inspect

    return default_type_var_of(_inspect.signature(fn, eval_str=True))


class _KeyValueMeta(type):
    def __getitem__(cls, item):
        # KeyValue[K, TS_TYPE] - hgraph's generic key/value schema for
        # dict-to-bundle conversions: fields key: TS[K], value: TS_TYPE.
        key_scalar, value_ts = item
        label = f"KeyValue[{key_scalar!r}, {value_ts!r}]"
        schema = type("KeyValue", (TimeSeriesSchema,), {
            "__annotations__": {"key": TS[key_scalar], "value": value_ts},
        })
        schema.__qualname__ = f"<locals>.{label}"   # unique registry name per instantiation
        return schema


class KeyValue(metaclass=_KeyValueMeta):
    """KeyValue[K, TS] - the key/value TimeSeriesSchema (hgraph parity)."""


class _AutoResolve:
    """AUTO_RESOLVE - a Type[...] parameter default that receives the
    RESOLVED type at wiring (hgraph parity)."""

    def __repr__(self):
        return "AUTO_RESOLVE"


AUTO_RESOLVE = _AutoResolve()


class _REFMeta(type):
    def __getitem__(cls, item):
        # Howard's REF ruling (2026-07-05): references are OPAQUE VALUES -
        # storable and emittable, never dereferenced (.output is not
        # exposed). A REF[X] input receives the reference itself; a non-REF
        # input bound to a REF source receives the DEREFERENCED value.
        import _hgraph as _m

        if isinstance(item, (_TypeVarSentinel, _GenericTsExpr)):
            # REF over a generic: resolved at call time from the actual arg.
            pattern = _hgraph.type_pattern_ref(
                _hgraph.type_pattern_var(_type_var_name(item))
                if isinstance(item, _TypeVarSentinel) else _type_pattern(item)
            )
            return _GenericTsExpr(
                f"REF[{item!r}]",
                is_ref=True,
                inner=item,
                pattern=pattern,
                variables=_type_variables_of(item),
            )
        expr = _TsExpr(_m.ref_ts(_resolve(item)), f"REF[{item!r}]")
        expr.is_ref = True
        return expr


class REF(metaclass=_REFMeta):
    """REF[X] - an opaque reference over X: pass/store/emit the reference
    value; dereferencing (.output) is not exposed (agreed deviation)."""
