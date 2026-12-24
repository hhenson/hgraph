"""_PyNode: Python user-node wiring (signature binding + call
normalisation), @compute_node/@sink_node, lift, @generator, push_queue."""
import inspect
import types
import typing
import warnings
from collections.abc import Mapping
from copy import copy
from functools import lru_cache

import _hgraph

from .._types import (AUTO_RESOLVE, SIGNAL, TS,
                      default_type_var_of as _default_type_var_of,
                      wiring_signature_of as _wiring_signature_of,
                      _ContextExpr, _GenericTsExpr, _Required, _TsExpr,
                      _TypeVarSentinel, _ACCEPTED_PREFIX, _accepted_pattern_of,
                      _declared_shape, _evaluated_annotations, _observed_annotation,
                      _is_ts_annotation, _pattern_of, _ts_union_members,
                      _type_var_name, _value_type)
from ._core import (IncorrectTypeBinding, RequirementsNotMetWiringError,
                    WiringError, WiringPort, _current_wiring,
                    _resolve_context, _unwrap, wire)
from ._markers import (STATE, _INJECTABLE_MARKERS, _MISSING,
                       _RecordableStateExpr, _StateExpr, _annotation_ts_kind,
                       _is_object_vt, _tsw_kind)
from ._operator import _register_overload, _run_requires
from ._resolution import (_apply_resolvers as _apply_wiring_resolvers,
                          _bind_resolution, _invoke_resolution_callable,
                          _match_type_carrier, _materialise_type_carrier,
                          _pin_type_arguments, _signature_type_variables)


@lru_cache(maxsize=None)
def _cached_node_ref(fn, recordable_id=""):
    """Mirror the native process-lifetime node identity registry in Python."""
    return _hgraph.node_ref(fn, recordable_id)


def _node_ref(fn, recordable_id=""):
    try:
        return _cached_node_ref(fn, recordable_id)
    except TypeError:
        return _hgraph.node_ref(fn, recordable_id)


def binding_matches(annotation, port_tp, scope, pattern=None):
    """Is a port of ``port_tp`` acceptable where ``annotation`` is declared?

    This is the ONE assignability rule. It decides whether a wired port may
    bind to a declared input, and -- since the question is identical -- whether
    a graph body's result may satisfy its declared output (issue #811). Keeping
    both on this single predicate is deliberate: a second, subtly different
    notion of "compatible" is exactly the parallel abstraction the architecture
    guardrails exist to prevent, and the two would drift.

    Assignability is wider than equality, and every widening below is
    load-bearing -- each was falsified by a test when the check was first
    written as handle equality:

    * ``TS[object]``/``TS[Any]`` widens over any payload (the py-any rule). A
      ``TS`` of a plain Python class takes any direct ``TS`` too, and through a
      reference its own class, a subclass, or an ``object``,
    * a ``TSW`` is compared by its element type, under the rules a ``TS`` of
      that element has. Its sizes are not compared: the producer sets them, and
      an input reads whichever window it is given,
    * the C++ pattern matcher owns type-variable binding and structural
      matching,
    * ``tuple[E, ...]`` widens over fixed tuples of ``E``,
    * a concrete ``CompoundScalar`` annotation accepts SUBCLASS ports, which is
      the covariance ``dispatch`` relies on,
    * a bundle with ``REF`` fields is compared by the field types a value
      consumer observes. Its observed schema has a generated name, which no
      annotation can spell and which nothing here can tell from another
      bundle's. Any other bundle keeps its name, a ``REF`` of one included.

    ``scope`` is mutated by pattern matching: type variables bind into it.
    Callers that must not bind should pass a throwaway scope. ``pattern`` is
    the annotation's type pattern when the caller holds it already (a node's
    per-parameter plan caches it per registry generation); it is the same
    pattern ``_pattern_of(annotation)`` builds, passed to save rebuilding it
    per call.
    """
    if isinstance(annotation, _TsExpr):
        handle = annotation.handle
        if handle == port_tp:
            return True
        # Both widenings are about the PAYLOAD, so they may only fire when the
        # outer shapes already agree. Without that, TS[object] would accept a
        # TSD and TSW would accept anything at all -- the very hole the
        # declared-output check exists to close, and one no C++ signature can
        # admit (issue #811 review). The shape is the one a value consumer
        # observes, so TS[object] takes a source that travels as a reference
        # (``tsd[key]``) as it takes a direct one (TS-18, #2471).
        if handle.is_ts and port_tp is not None and _hgraph.value_ts(port_tp).is_ts:
            declared = _hgraph.ts_value_vt(handle)
            untyped = _hgraph.value_type("object")
            if declared == untyped or _is_object_vt(declared) and (
                    port_tp.is_ts or
                    _hgraph.ts_value_vt(_hgraph.value_ts(port_tp)) == untyped):
                return True
        if (handle.kind == _tsw_kind() and port_tp is not None and
                _hgraph.value_ts(port_tp).kind == _tsw_kind()):
            observed = _hgraph.value_ts(port_tp)
            element, produced = (
                _hgraph.ts(_hgraph.vt_element(_hgraph.ts_value_vt(window)))
                for window in (handle, observed))
            if port_tp != observed:   # the rules of a ``TS`` differ by reference
                produced = _hgraph.ref_ts(produced)
            return binding_matches(_TsExpr(element, f"TS[{element!r}]"), produced, scope)
        if (handle.is_tsb and port_tp is not None and
                _hgraph.value_ts(port_tp).is_tsb and
                _hgraph.loses_bundle_name(port_tp) and
                _hgraph.ts_field_types(_hgraph.value_ts(port_tp)) ==
                _hgraph.ts_field_types(_hgraph.value_ts(handle))):
            return True
    if pattern is None:
        try:
            pattern = _pattern_of(annotation)
        except TypeError:
            return True   # non-ts annotation reached with a port: leave to the runtime
    if scope.match(pattern, port_tp):
        return True
    if _matches_accepted(annotation, port_tp, scope):
        return True
    if isinstance(annotation, _TsExpr) and annotation.handle.is_ts:
        vt = _hgraph.ts_value_vt(annotation.handle)
        # An array and a fixed list have the kind of a ``tuple[E, ...]`` and
        # declare a size as well, which this rule does not compare.
        if vt.is_variadic_tuple:
            homogeneous = _hgraph.type_pattern_ts(
                _hgraph.scalar_pattern_homogeneous_tuple(
                    _hgraph.scalar_pattern_value(_hgraph.vt_element(vt))))
            if scope.match(homogeneous, port_tp):
                return True
    cs_class = getattr(annotation, "_cs_class", None)
    if cs_class is not None:
        stack = list(cs_class.__subclasses__())
        while stack:
            candidate = stack.pop()
            stack.extend(candidate.__subclasses__())
            if TS[candidate].handle == port_tp:
                return True   # subtype binding (auto-cast)
    return False


def _copy_scope(scope):
    copied = _hgraph.ResolutionScope()
    for name, resolved in scope.bindings.items():
        _bind_resolution(copied, name, resolved)
    return copied


def _matches_accepted(annotation, port_tp, scope):
    """Does an input declared ``annotation`` take the port by
    ``_accepted_pattern_of``? The declaration's own type variables bind into
    ``scope``; the variables of its ``object`` sites do not."""
    pattern = None if port_tp is None else _accepted_pattern_of(annotation)
    if pattern is None:
        return False
    trial = _copy_scope(scope)
    if not trial.match(pattern, port_tp):
        return False
    for name, resolved in trial.bindings.items():
        if not name.startswith(_ACCEPTED_PREFIX):
            _bind_resolution(scope, name, resolved)
    return True


def _union_member_shape(members, port_tp, scope):
    """The input shape a port takes on a union input: the schema of the member
    that accepts it, or ``None`` when none does.

    A member that is exactly the port's type wins, then one that is the type
    a value consumer observes there (the member decides whether the input
    follows a reference, as for every other input: TS-18), then the first one
    ``binding_matches`` accepts. A member whose pattern names no one type, as a
    window of any size does, takes the shape the port shows a value consumer,
    with the member's own references.
    A failed match can leave variables bound, so each is tried on a copy of
    ``scope``.
    """
    concrete = [member.handle for member in members if isinstance(member, _TsExpr)]
    observed = _hgraph.value_ts(port_tp)
    for handle in (port_tp, observed):
        if handle in concrete:
            return handle
    # ``binding_matches`` accepts wider types than the port's own, so a member
    # with the port's own value type is asked before the others.
    value_type = _hgraph.ts_value_vt(observed)
    for member in sorted(members, key=lambda member: not (
            isinstance(member, _TsExpr)
            and _hgraph.ts_value_vt(member.handle) == value_type)):
        trial = _copy_scope(scope)
        if binding_matches(member, port_tp, trial):
            binding_matches(member, port_tp, scope)
            return (member.handle if isinstance(member, _TsExpr)
                    else scope.resolve_ts(_pattern_of(member))
                    or _declared_shape(member, observed))
    return None


def _bind_port_variables(annotation, port_tp, scope):
    """Bind the type variables of ``annotation`` that a port of type
    ``port_tp`` determines, by the rules ``_check_graph_port_binding`` accepts
    it with. It refuses nothing: that check does, with the call's names."""
    members = _ts_union_members(annotation, mixed=True)
    if not members:
        if not scope.match(_pattern_of(annotation), port_tp):
            _matches_accepted(annotation, port_tp, scope)
        return
    if _union_member_shape(members, port_tp, scope) is None:
        for member in members:
            observed = _observed_annotation(member)
            if (observed is not None
                    and binding_matches(observed, port_tp, _copy_scope(scope))):
                binding_matches(observed, port_tp, scope)
                return


def _check_port_binding(owner, name, annotation, port, scope):
    """Refuse a wired port that parameter ``name`` of ``owner`` does not
    accept, binding type variables into ``scope``. Nodes and graphs declare
    their inputs alike, so both are held to this one check."""
    if isinstance(annotation, _ContextExpr):
        return
    port_tp = _unwrap(port).ts_type
    members = _ts_union_members(annotation)
    if members:
        if _union_member_shape(members, port_tp, scope) is None:
            raise IncorrectTypeBinding(
                f"{owner}: '{name}' expects one of {members!r}, got {port_tp!r}")
    elif not binding_matches(annotation, port_tp, scope):
        raise IncorrectTypeBinding(
            f"{owner}: '{name}' expects {annotation!r}, got {port_tp!r}")


def _check_graph_port_binding(owner, name, annotation, port, scope):
    """``_check_port_binding`` for a graph parameter. A graph only passes the
    port on, so a parameter declared with ``REF``, or a union with such a
    member, accepts what the type a value consumer observes there accepts; the
    node in the body that takes the reference is held to its own declaration."""
    port_tp = _unwrap(port).ts_type
    members = _ts_union_members(annotation)
    if not members or _union_member_shape(members, port_tp, _copy_scope(scope)) is None:
        for member in members or (annotation,):
            observed = _observed_annotation(member)
            if (observed is not None
                    and binding_matches(observed, port_tp, _copy_scope(scope))):
                binding_matches(observed, port_tp, scope)
                return
    _check_port_binding(owner, name, annotation, port, scope)


def _signature_registry_generation(signature):
    """Generation owning concrete TS handles retained by a signature."""
    annotations = [
        parameter.annotation
        for parameter in signature.parameters.values()
    ]
    annotations.append(signature.return_annotation)
    for annotation in annotations[:]:
        annotations.extend(_ts_union_members(annotation))
    for annotation in annotations:
        if isinstance(annotation, _TsExpr):
            return annotation._registry_generation
        if (isinstance(annotation, _ContextExpr)
                and isinstance(annotation.ts, _TsExpr)):
            return annotation.ts._registry_generation
    return None


def _ensure_current_signature(owner):
    generation = getattr(owner, "_signature_registry_generation", None)
    if (generation is not None
            and generation != _hgraph._registry_generation()):
        raise WiringError(
            f"{owner.__name__}: concrete time-series annotations belong to "
            "a registry generation that has been reset; recreate the "
            "decorated callable after reset_registries()"
        )


def _wired_fn_cache(owner):
    """Return a cache containing wrappers from only the active registry."""
    generation = _hgraph._registry_generation()
    if getattr(owner, "_wired_fn_cache_generation", None) != generation:
        owner._wired_fn_cache.clear()
        owner._wired_fn_cache_generation = generation
    return owner._wired_fn_cache


def _partial_binding_plan(signature):
    """Precompute the ordinary successful path for ``bind_partial``."""
    positional = []
    accepted = set()
    for parameter in signature.parameters.values():
        if parameter.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD:
            positional.append(parameter.name)
        elif parameter.kind is not inspect.Parameter.KEYWORD_ONLY:
            return None
        accepted.add(parameter.name)
    return tuple(positional), frozenset(accepted)


def _bind_partial(signature, plan, args, kwargs):
    """Bind a common valid call, retaining ``inspect`` for all error paths."""
    if plan is not None:
        positional, accepted = plan
        if len(args) <= len(positional):
            arguments = dict(zip(positional, args))
            for name, value in kwargs.items():
                if name not in accepted or name in arguments:
                    break
                arguments[name] = value
            else:
                return inspect.BoundArguments(signature, arguments)
    return signature.bind_partial(*args, **kwargs)


def _bind_with_defaults(signature, plan, args, kwargs):
    """Bind a complete ordinary call and materialize its declared defaults."""
    if plan is not None:
        positional, accepted = plan
        if len(args) <= len(positional):
            arguments = dict(zip(positional, args))
            for name, value in kwargs.items():
                if name not in accepted or name in arguments:
                    break
                arguments[name] = value
            else:
                for parameter in signature.parameters.values():
                    if parameter.name in arguments:
                        continue
                    if parameter.default is inspect.Parameter.empty:
                        break
                    arguments[parameter.name] = parameter.default
                else:
                    return inspect.BoundArguments(signature, arguments)
    bound = signature.bind(*args, **kwargs)
    bound.apply_defaults()
    return bound


def _warn_deprecated(name, deprecated):
    if not deprecated:
        return
    message = deprecated if isinstance(deprecated, str) else f"'{name}' is deprecated"
    warnings.warn(message, DeprecationWarning, stacklevel=3)


def _resolve_signature_aliases(sig):
    """Normalise PEP 695 aliases in a signature, once.

    Every consumer below tests the annotation it was handed - the time-series
    predicates, value lifting, binding checks and their error text. Resolving
    per consumer would fix whichever one was looked at and leave the rest
    holding a raw alias, so an alias naming a TSD would still have its value
    lifted as TS[Map[...]].
    """
    from .._types import resolve_type_alias

    return sig.replace(
        parameters=[
            param.replace(annotation=resolve_type_alias(param.annotation))
            for param in sig.parameters.values()
        ],
        return_annotation=resolve_type_alias(sig.return_annotation),
    )


_LAYOUT_LETTERS = {(True, True): "t", (True, False): "u",
                   (False, True): "T", (False, False): "U"}
_INPUT_MARKERS = "tuaCTUAP"
_ACTIVE_MARKERS = "tuaC"
# The passive form of each active input marker: the validity rule is kept.
_PASSIVE_MARKER = {"t": "T", "u": "U", "a": "A", "C": "P"}


_CONTAINS_REF_CACHE = [None, {}]   # [registry generation, {handle: bool}]


def _contains_ref(handle):
    """``_hgraph.contains_ref`` per type handle, cached for the active registry
    generation only: a handle's identity does not survive its registry (a
    test-only reset frees the metadata and the allocator may reuse the
    address), so the cache is dropped with the generation."""
    generation = _hgraph._registry_generation()
    if _CONTAINS_REF_CACHE[0] != generation:
        _CONTAINS_REF_CACHE[0] = generation
        _CONTAINS_REF_CACHE[1] = {}
    cache = _CONTAINS_REF_CACHE[1]
    try:
        return cache[handle]
    except KeyError:
        result = _hgraph.contains_ref(handle)
        cache[handle] = result
        return result
    except TypeError:
        return _hgraph.contains_ref(handle)


class _ParamPlan:
    """Per-parameter facts of a node definition, computed once at decoration.

    ``__call__`` used to re-derive every one of these per wired node (the
    lifecycle code, the typing origin and arguments, the annotation's type
    pattern, the time-series classification), which made the call body the
    dominant cost of wiring a Python node (2026-10-10 profile: ~11 µs of its
    own bytecode per node). The plan holds exactly what the signature
    determines; everything that depends on the call's values stays in
    ``__call__``.
    """

    __slots__ = ("param", "name", "annotation", "default", "kind", "code", "factory",
                 "is_context", "is_output", "is_ts", "is_type_arg", "carried",
                 "union_members", "concrete_handle", "optional_ts_none",
                 "_pattern", "_pattern_generation", "_pattern_missing")

    def __init__(self, param):
        annotation = param.annotation
        self.param = param
        self.name = param.name
        self.annotation = annotation
        self.default = param.default
        self.kind = param.kind
        self.code, self.factory = _lifecycle_code(annotation, recordable=True)
        self.is_context = isinstance(annotation, _ContextExpr)
        self.is_output = param.name == "_output"
        self.is_ts = _is_time_series_annotation(annotation)
        origin = typing.get_origin(annotation)
        self.is_type_arg = origin is type
        arguments = typing.get_args(annotation) if self.is_type_arg else ()
        self.carried = arguments[0] if arguments else None
        self.union_members = _ts_union_members(annotation, mixed=True)
        self.concrete_handle = annotation.handle if isinstance(annotation, _TsExpr) else None
        self.optional_ts_none = param.default is None and isinstance(annotation, _TsExpr)
        self._pattern = None
        self._pattern_generation = None
        self._pattern_missing = False

    def pattern(self):
        """The annotation's type pattern for the active registry generation,
        or ``None`` when the annotation has none (a non-ts annotation that
        reached a port: ``binding_matches`` answers True for it)."""
        generation = _hgraph._registry_generation()
        if self._pattern_generation != generation:
            self._pattern_generation = generation
            try:
                self._pattern = _pattern_of(self.annotation)
                self._pattern_missing = False
            except TypeError:
                self._pattern = None
                self._pattern_missing = True
        return self._pattern

    def pattern_missing(self):
        self.pattern()
        return self._pattern_missing


class _LifecyclePlan:
    """A start/stop hook's signature walked once: which of its parameters are
    call-supplied scalars the node call must yield, and the native layout
    entries whose per-call part is only the scalar value or the stop input
    index."""

    __slots__ = ("fn", "enabled", "ref", "external_scalar_names", "entries", "config")

    def __init__(self, owner, phase, fn):
        self.fn = fn
        self.enabled = fn is not None
        self.ref = _node_ref(fn or owner.fn)
        self.external_scalar_names = ()
        self.entries = ()
        self.config = ""
        if fn is None:
            return
        parameters = list(inspect.signature(fn, eval_str=True).parameters.values())
        external = []
        for param in parameters:
            injectable = (
                param.annotation in _INJECTABLE_MARKERS
                or isinstance(param.annotation, (_StateExpr, _RecordableStateExpr))
                or _is_stop_output(phase, param)
            )
            if not injectable and param.name not in owner._signature.parameters:
                external.append(param.name)
        self.external_scalar_names = tuple(external)
        # Issue #79: eval is the signature bearer - an eval-named parameter
        # classifies by eval's annotation, not its own (``_lifecycle_layout``).
        entries, codes = [], []
        for param in parameters:
            if _is_stop_output(phase, param):
                # The node's own output, to read: the marker carries no
                # scalar, as eval's ``o`` carries none.
                codes.append("o")
                continue
            annotation = owner._lifecycle_annotation(param)
            if phase == "stop" and _is_time_series_annotation(annotation):
                entries.append(("i", param))
                codes.append("i")
                continue
            code, factory = _lifecycle_code(annotation, recordable=True)
            codes.append(code)
            if code == "Q":
                entries.append(("Q", factory))
            elif code == "s":
                entries.append(("s", param))
        self.entries = tuple(entries)
        self.config = _config_string(codes, [
            param.name for param in parameters
            if param.kind is inspect.Parameter.KEYWORD_ONLY])


def _is_stop_output(phase, param):
    """Whether a lifecycle parameter is ``stop``'s view of the node's output.

    ``_output`` is known by its name, as it is in eval. Only ``stop`` takes
    it: in ``start`` the output has published nothing yet.
    """
    return phase == "stop" and param.name == "_output"


def _lift_entry(entry):
    """A plain value in a variadic group lifts to an inferred const."""
    if isinstance(entry, WiringPort):
        return entry
    return wire("const", entry)


def _carried_of(plan):
    """The type a ``type[...]`` parameter carries; the plan holds it."""
    if plan.carried is None:
        raise WiringError(
            f"type argument parameter '{plan.name}' needs a type[...] annotation")
    return plan.carried


def _is_time_series_annotation(annotation):
    return (
        isinstance(annotation, _ContextExpr)
        or _is_ts_annotation(annotation)
        or bool(_ts_union_members(annotation))
    )


def _lifecycle_code(annotation, *, recordable=False):
    """Classify one injectable-or-scalar parameter for the native layout string.

    Returns ``(code, state_factory)``: ``"R"`` recordable state (node lifecycle
    only), ``"Q"`` state with its factory, an injectable marker, or ``"s"`` for
    a scalar the call supplies. One classifier for every Python node kind, so
    a new injectable is added in one place.
    """
    if recordable and isinstance(annotation, _RecordableStateExpr):
        return "R", None
    if isinstance(annotation, _StateExpr):
        return "Q", annotation.factory
    marker = _INJECTABLE_MARKERS.get(annotation)
    if marker is not None:
        return marker, None
    return "s", None


def _lifecycle_layout(parameters, *, annotation_of, scalar_for, recordable=False,
                      stop_input_index=None, keyword_names=False,
                      state_for=lambda factory: factory):
    """Walk a signature that carries injectables and scalars but no time-series
    inputs of its own (generator eval, push_queue init, every start/stop hook)
    into the native layout string, its scalar list and its keyword-only names.

    ``scalar_for(parameter)`` supplies the scalar entry for an ``"s"`` code and
    raises the site's own error when the call did not provide it;
    ``state_for(factory)`` supplies the entry for a ``"Q"`` (State) code, so a
    site that records call-supplied scalars and state factories in one list
    can tag each by its code rather than by inspecting the value (a factory
    may itself be a tuple subclass); ``stop_input_index(parameter)`` maps a
    time-series-annotated stop parameter to its input index (``"i"``);
    ``keyword_names`` collects the keyword-only names that the call shape
    must present by name.
    """
    layout, scalars, names, scalar_parameters = [], [], [], []
    for parameter in parameters:
        annotation = annotation_of(parameter)
        if stop_input_index is not None and _is_time_series_annotation(annotation):
            layout.append("i")
            scalars.append(stop_input_index(parameter))
        else:
            code, factory = _lifecycle_code(annotation, recordable=recordable)
            layout.append(code)
            if code == "Q":
                scalars.append(state_for(factory))
            elif code == "s":
                scalars.append(scalar_for(parameter))
                scalar_parameters.append(parameter)
        if keyword_names and parameter.kind is inspect.Parameter.KEYWORD_ONLY:
            names.append(parameter.name)
    return layout, scalars, names, scalar_parameters


def _bound_or_default(bound_call, parameter, message):
    if parameter.name in bound_call.arguments:
        return bound_call.arguments[parameter.name]
    if parameter.default is not inspect.Parameter.empty:
        return parameter.default
    raise TypeError(message)


def _config_string(layout, keyword_names=()):
    config = "".join(layout)
    return config + "|" + ",".join(keyword_names) if keyword_names else config


def _lift_time_series_argument(value, annotation):
    """Lift a plain Python value to the time-series shape declared by a
    graph or node parameter, retaining nominal CompoundScalar schemas when
    the annotation itself is generic."""
    if (_annotation_ts_kind(annotation) == _hgraph.TS_KIND_TSB
            and isinstance(value, Mapping)):
        if not all(isinstance(name, str) for name in value):
            raise TypeError("TSB field names must be strings")
        if isinstance(annotation, _TsExpr):
            return annotation.from_ts(**value)

        lifted = {}
        for name, field_value in value.items():
            if not isinstance(field_value, WiringPort):
                field_value = wire("const", field_value)
            lifted[name] = _unwrap(field_value)

        tsb_type = _hgraph.un_named_tsb_type(
            [(name, port.ts_type) for name, port in lifted.items()])
        return WiringPort(_hgraph.tsb_port(tsb_type, lifted))

    if isinstance(annotation, _TsExpr):
        return wire("const", value, output_type=annotation)

    from .._compat import CompoundScalar
    if isinstance(value, CompoundScalar):
        from .._types import TS
        return wire("const", value, output_type=TS[type(value)])
    return wire("const", value)


def _rewrite_variadic_callable(fn, signature):
    """Make star collectors receive one packed value by parameter name."""
    var_params = [
        parameter for parameter in signature.parameters.values()
        if parameter.kind in (
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        )
    ]
    if not var_params:
        return fn

    import types

    code = fn.__code__
    kw_only_code = code.replace(
        co_flags=code.co_flags & ~(inspect.CO_VARARGS | inspect.CO_VARKEYWORDS),
        co_argcount=0,
        co_posonlyargcount=0,
        co_kwonlyargcount=len(signature.parameters),
    )
    rewritten = types.FunctionType(
        kw_only_code,
        fn.__globals__,
        name=fn.__name__,
        argdefs=fn.__defaults__,
        closure=fn.__closure__,
    )
    kw_defaults = dict(fn.__kwdefaults__ or {})
    for parameter in signature.parameters.values():
        if parameter.default is not inspect.Parameter.empty:
            kw_defaults[parameter.name] = parameter.default
    for parameter in var_params:
        kw_defaults[parameter.name] = (
            () if parameter.kind is inspect.Parameter.VAR_POSITIONAL else {}
        )
    rewritten.__kwdefaults__ = kw_defaults
    rewritten.__signature__ = signature
    rewritten.__annotations__ = dict(getattr(fn, "__annotations__", {}))
    rewritten.__doc__ = fn.__doc__
    rewritten.__module__ = fn.__module__
    rewritten.__qualname__ = fn.__qualname__
    return rewritten


class _PyNode:
    """@compute_node / @sink_node: a Python function as a runtime node. The
    function runs on the graph thread (both modes) under the GIL, receives
    time-series inputs as plain Python VALUES and wiring-time scalars as
    supplied; STATE/CLOCK/SCHEDULER/EvaluationEngineApi-annotated parameters
    are injected. A
    compute node's return value ticks its output (None = no tick). It must
    have no side effects beyond its output."""

    def __init__(self, fn, has_output, active=None, valid=None, all_valid=None,
                 resolvers=None, node_type=None, label=None, deprecated=False):
        self._wiring_signature, self._default_type_var = _default_type_var_of(
            _resolve_signature_aliases(inspect.signature(fn, eval_str=True)))
        # hgraph parity (upstream WiringNodeClass): star params receive ONE
        # packed time-series (a TSL/TSB view), not ordinary Python *args.
        fn = _rewrite_variadic_callable(fn, self._wiring_signature)
        self.fn = fn
        self.has_output = has_output
        # active=/valid= accept name iterables OR wiring-time callables
        # (m, **scalars) evaluated once the call's scalars are known.
        self._active_fn = active if callable(active) else None
        self._valid_fn = valid if callable(valid) else None
        self._all_valid_fn = all_valid if callable(all_valid) else None
        self._active = None if callable(active) else self._policy_names("active", active)
        self._valid = None if callable(valid) else self._policy_names("valid", valid)
        self._all_valid = (
            None if callable(all_valid) else self._policy_names("all_valid", all_valid))
        self._resolvers = dict(resolvers) if resolvers else None
        self._requires = None
        self._pins = {}
        self._node_type = node_type
        self._label = label
        self._deprecated = deprecated
        self._wired_fn_cache = {}
        self._wired_fn_cache_generation = _hgraph._registry_generation()
        self._resolved_scope = None
        self._start_fn = None
        self._stop_fn = None
        self.__name__ = fn.__name__
        sig = self._wiring_signature
        self._signature = sig
        self._signature_registry_generation = _signature_registry_generation(sig)
        # Callers introspecting the NODE (eval_node's input typing) must see
        # the user function's signature, not _PyNode.__call__'s.
        self.__signature__ = sig
        self._out_tp = sig.return_annotation if has_output else None
        self._params = list(sig.parameters.values())
        self._partial_binding_plan = _partial_binding_plan(sig)
        self._ts_params = tuple(
            param for param in self._params
            if _is_time_series_annotation(param.annotation)
        )
        self._scalar_params = tuple(
            param for param in self._params
            if (not _is_time_series_annotation(param.annotation)
                and not isinstance(param.annotation, (_RecordableStateExpr,
                                                       _StateExpr))
                and param.annotation not in _INJECTABLE_MARKERS)
        )
        self._has_var_group = any(
            param.kind in (inspect.Parameter.VAR_POSITIONAL,
                           inspect.Parameter.VAR_KEYWORD)
            for param in self._params
        )
        self._has_dynamic_policy = any(
            policy is not None
            for policy in (self._active_fn, self._valid_fn, self._all_valid_fn)
        )
        self._recordable_state = next(
            (param.annotation for param in self._params
             if isinstance(param.annotation, _RecordableStateExpr)), None)
        ts_names = {
            param.name
            for param in self._params
            # Generic annotations (TIME_SERIES_TYPE, TSS[SCALAR], ...) are
            # time-series parameters too - they resolve from the wired ports.
            if _is_time_series_annotation(param.annotation)
        }
        self._ts_names = ts_names
        for policy, names in (("active", self._active), ("valid", self._valid),
                              ("all_valid", self._all_valid)):
            if names is None:
                continue
            unknown = names - ts_names
            if unknown:
                rendered = ", ".join(sorted(unknown))
                raise TypeError(f"{self.__name__}: {policy}= contains non-time-series input(s): {rendered}")
        if self._valid is not None and self._all_valid is not None:
            overlap = self._valid & self._all_valid
            if overlap:
                rendered = ", ".join(sorted(overlap))
                raise TypeError(
                    f"{self.__name__}: valid= and all_valid= overlap: {rendered}")
        self._call_plan = tuple(_ParamPlan(param) for param in self._params)
        self._ts_plans = tuple(plan for plan in self._call_plan if plan.is_ts)
        self._type_arg_plans = tuple(
            plan for plan in self._call_plan
            if plan.param in self._scalar_params and plan.is_type_arg)
        self._lifecycle_cache = {}
        # With no variadic group and no context input every parameter
        # contributes exactly one layout entry, so the entry names and their
        # keyword flags are per-definition facts; the letters still depend on
        # the call (an unwired optional input with a None default is a
        # scalar entry, a wired one an input), so the derived config string
        # and input index map are cached per distinct layout string.
        self._fixed_entries = (
            not self._has_var_group and not any(plan.is_context for plan in self._call_plan))
        if self._fixed_entries:
            names, flags, by_name = [], [], False
            for plan in self._call_plan:
                if plan.kind is inspect.Parameter.KEYWORD_ONLY:
                    by_name = True
                names.append(plan.name)
                flags.append(by_name)
            self._layout_names = tuple(names)
            self._layout_by_name = tuple(flags)
            self._config_cache = {}
        self._static_letters = None
        if not self._has_dynamic_policy:
            self._static_letters = {
                plan.name: self._group_letter(plan.name, self._active, self._valid, self._all_valid)
                for plan in self._call_plan if plan.is_ts}
        # Injectable parameters MUST default to None (hgraph convention):
        # the default guarantees user code in a graph never supplies them.
        for param in self._params:
            is_injectable = (param.annotation in _INJECTABLE_MARKERS or
                             isinstance(param.annotation, _StateExpr) or
                             isinstance(param.annotation, _RecordableStateExpr))
            if is_injectable and param.default is not None:
                raise TypeError(
                    f"injectable parameter '{param.name}' of '{self.__name__}' must default to None"
                )
        if sum(isinstance(param.annotation, _RecordableStateExpr)
               for param in self._params) > 1:
            raise TypeError(f"'{self.__name__}' supports at most one RECORDABLE_STATE parameter")

    def _group_letter(self, name, active_policy, valid_policy, all_valid_policy):
        if all_valid_policy is not None and name in all_valid_policy:
            return "a" if active_policy is None or name in active_policy else "A"
        required = valid_policy is None or name in valid_policy
        is_active = active_policy is None or name in active_policy
        return _LAYOUT_LETTERS[(is_active, required)]

    def _apply_passive_usages(self, layout, ports):
        """Give each input wired through ``passive(...)`` its passive marker.

        The packed inputs reach the native node as one passive argument, so
        ``NodeBuilder::with_passive_inputs`` never sees these ports: a Python
        node's activity is its layout. The layout is part of node identity,
        so a passive and an active use of one node stay separate."""
        if not any(port.is_passive for port in ports):
            return
        slots = [slot for slot, marker in enumerate(layout) if marker in _INPUT_MARKERS]
        was_active = any(layout[slot] in _ACTIVE_MARKERS for slot in slots)
        for slot, port in zip(slots, ports, strict=True):
            if port.is_passive:
                layout[slot] = _PASSIVE_MARKER.get(layout[slot], layout[slot])
        if was_active and not any(layout[slot] in _ACTIVE_MARKERS for slot in slots):
            raise WiringError(
                f"{self.__name__}: passive would deactivate every input of the node "
                "- it could never evaluate")

    def _config_for(self, layout):
        """The native config string and input index map for ``layout`` when
        the entry names are fixed (see ``_fixed_entries``), computed once per
        distinct layout string."""
        key = "".join(layout)
        cached = self._config_cache.get(key)
        if cached is None:
            names, flags = self._layout_names, self._layout_by_name
            config = key
            kw_names = [n for n, named in zip(names, flags) if named]
            if kw_names:
                config += "|" + ",".join(kw_names)
            input_names = [name for marker, name in zip(layout, names) if marker in _INPUT_MARKERS]
            if input_names:
                config += ";" + ",".join(input_names)
            input_index_by_name, index = {}, 0
            for marker, name in zip(layout, names):
                if marker in _INPUT_MARKERS:
                    input_index_by_name[name] = index
                    index += 1
            cached = (config, input_index_by_name)
            self._config_cache[key] = cached
        return cached

    def _lifecycle_plan(self, phase):
        fn = self._start_fn if phase == "start" else self._stop_fn
        cached = self._lifecycle_cache.get(phase)
        if cached is None or cached.fn is not fn:
            cached = _LifecyclePlan(self, phase, fn)
            self._lifecycle_cache[phase] = cached
        return cached

    @staticmethod
    def _policy_names(policy, names):
        if names is None:
            return None
        if isinstance(names, str):
            raise TypeError(f"{policy}= must be an iterable of input names, not a string")
        try:
            result = frozenset(names)
        except TypeError as error:
            raise TypeError(f"{policy}= must be an iterable of input names") from error
        if any(not isinstance(name, str) for name in result):
            raise TypeError(f"{policy}= must contain only input names")
        return result

    def _lifecycle_annotation(self, param):
        """The governing annotation for a lifecycle parameter (issue #79).

        Start/stop parameters match the EVAL signature by name and nothing
        else — eval is the signature bearer, so a name it declares takes
        eval's definition and the lifecycle function's own annotation and
        default are documentation. Names eval does not declare (e.g. an
        extra injectable such as a clock) keep their own annotation.
        """
        for eval_param in self._params:
            if eval_param.name == param.name:
                return eval_param.annotation
        return param.annotation

    def _set_lifecycle(self, phase, fn):
        eval_names = {p.name for p in self._params}
        for param in _wiring_signature_of(fn)[0].parameters.values():
            if param.name == "_output":
                if phase != "stop":
                    raise TypeError(
                        f"@{self.__name__}.{phase} supports wiring-time scalars and injectables only"
                    )
                if not self.has_output:
                    raise TypeError(
                        f"@{self.__name__}.stop cannot take '_output': the node has no output")
                continue
            annotation = self._lifecycle_annotation(param)
            if (param.annotation in _INJECTABLE_MARKERS or
                    isinstance(param.annotation, (_StateExpr, _RecordableStateExpr)) or
                    param.name in eval_names):
                if (isinstance(annotation, _RecordableStateExpr)
                        and self._recordable_state is None):
                    raise TypeError(
                        f"@{self.__name__}.{phase} cannot inject RECORDABLE_STATE "
                        "when the node does not declare one"
                    )
                if ((isinstance(annotation, (_TsExpr, _ContextExpr))
                     or _is_time_series_annotation(annotation)) and phase != "stop"):
                    raise TypeError(
                        f"@{self.__name__}.{phase} supports wiring-time scalars and injectables only"
                    )
                continue
            if (isinstance(param.annotation, (_TsExpr, _ContextExpr))
                    and phase != "stop"):
                raise TypeError(
                    f"@{self.__name__}.{phase} supports wiring-time scalars and injectables only"
                )
            if _is_time_series_annotation(param.annotation):
                raise TypeError(
                    f"@{self.__name__}.stop has no node input named '{param.name}'")
        setattr(self, f"_{phase}_fn", fn)
        return fn

    def start(self, fn):
        return self._set_lifecycle("start", fn)

    def stop(self, fn):
        return self._set_lifecycle("stop", fn)

    @property
    def signature(self):
        from .._signature import WiringNodeType, extract_signature

        node_type = self._node_type or (
            WiringNodeType.COMPUTE_NODE if self.has_output else WiringNodeType.SINK_NODE)
        return extract_signature(self.fn, node_type)

    def __getitem__(self, item):
        # node[TYPEVAR: TYPE] pre-resolution: the pins seed the call's
        # ResolutionScope (the C++ type-variable map) - a copied node so the
        # shared decorator object is never mutated. One subscript rule for
        # every decorator kind (RFC 0033): named entries pin, bare items fill
        # the DEFAULT variable first, then the rest in first-appearance order.
        import copy

        pinned = copy.copy(self)
        pinned._pins = dict(self._pins)
        pinned._wired_fn_cache = {}
        pinned._pins.update(_pin_type_arguments(
            self._type_variables(), item,
            default_var=self._default_type_var, owner=self.__name__))
        return pinned

    def _type_variables(self):
        """This signature's type variables, in order of first appearance across
        the parameters and then the return annotation. Cached: signatures are
        immutable once the node is decorated."""
        cached = getattr(self, "_type_var_cache", None)
        if cached is not None:
            return cached
        import inspect

        self._type_var_cache = _signature_type_variables(
            self._params, self._out_tp if self.has_output else inspect.Signature.empty)
        return self._type_var_cache

    def _with_resolution(self, bindings):
        """Return a call-local node seeded from operator dispatch.

        The C++ overload registry has already unified the candidate's input,
        output, scalar, and size patterns. Reusing those bindings prevents a
        Python implementation from starting a second, incomplete type
        resolution pass when its generic is fixed only by the requested
        output.
        """
        import copy

        resolved = copy.copy(self)
        resolved._pins = dict(self._pins)
        resolved._pins.update(bindings)
        resolved._wired_fn_cache = {}
        return resolved

    def _with_resolution_scope(self, scope):
        """Use the completed scope from operator overload selection once."""
        resolved = copy(self)
        resolved._resolved_scope = scope
        return resolved

    @staticmethod
    def _bind_resolved(scope, name, resolved):
        """Seed a pinned/resolved type variable into the C++ scope: a ts
        expression binds the ts var, a fixed-size value binds the size var,
        and a python scalar type binds the scalar var of the same name."""
        _bind_resolution(scope, name, resolved)

    @staticmethod
    def _eval_policy(policy, fn, scope, scalar_values):
        """Evaluate a wiring-time active=/valid= callable: (m, **scalars) ->
        None (all inputs) / iterable of input names."""
        result = _invoke_resolution_callable(fn, scope.bindings, scalar_values)
        if result is None:
            return None
        return frozenset(result)

    def _diagnostic_label(self, scalar_values=None):
        """User-facing node identity for diagnostics (issue #247): trace,
        wiring-trace, and profiler render implementation:label. Explicit
        labels resolve ``{scalar}`` placeholders with the call's wiring-time
        scalar values (upstream parity: label="custom_label {i}")."""
        if self._label:
            if scalar_values and "{" in self._label:
                class _Keep(dict):
                    def __missing__(self, key):
                        return "{" + key + "}"

                try:
                    return self._label.format_map(_Keep(scalar_values))
                except (ValueError, IndexError):
                    return self._label
            return self._label
        return getattr(self.fn, "__name__", None) or self.__name__

    def _check_binding(self, scope, param, value):
        """Match the wired port against the parameter's declared type."""
        _check_port_binding(self.__name__, param.name, param.annotation, value, scope)

    def _apply_resolvers(self, scope, scalar_values):
        """resolvers={TYPEVAR: lambda mapping, <scalars...>: type}: bind the
        computed types into the scope (mapping = the scope's bindings)."""
        _apply_wiring_resolvers(scope, self._resolvers, scalar_values)

    @staticmethod
    def _resolve_recordable_state(annotation, scope):
        from .._types import _TsExpr, _pattern_of, _value_type
        import typing

        schema = annotation.schema
        origin = typing.get_origin(schema) or schema
        args = typing.get_args(schema)
        for parameter, resolved in zip(getattr(origin, "__parameters__", ()), args):
            if isinstance(resolved, _TypeVarSentinel):
                continue
            name = _type_var_name(parameter)
            if isinstance(resolved, _TsExpr):
                scope.bind_ts(name, resolved.handle)
            else:
                scope.bind_scalar(name, _value_type(resolved))

        annotations = {}
        for klass in reversed(origin.__mro__):
            annotations.update(_evaluated_annotations(klass))
        fields = []
        for name, field_type in annotations.items():
            if isinstance(field_type, _TsExpr):
                resolved = field_type.handle
            else:
                resolved = scope.resolve_ts(_pattern_of(field_type))
            if resolved is None:
                raise TypeError(
                    f"cannot resolve recordable-state field '{name}' of {origin.__name__}")
            fields.append((name, resolved))

        state_name = origin.__name__
        qualname = getattr(origin, "__qualname__", state_name)
        if "<locals>" in qualname:
            state_name = f"{origin.__module__}.{qualname}"
        return _TsExpr(_hgraph.tsb(state_name, fields), f"TSB[{origin.__name__}]")

    def __call__(self, *args, **kwargs):
        _ensure_current_signature(self)
        _warn_deprecated(self.__name__, self._deprecated)
        recordable_id = kwargs.pop("__recordable_id__", None)
        if recordable_id is not None and _hgraph.component_checkpoint_active(_current_wiring()):
            if not isinstance(recordable_id, str) or not recordable_id:
                raise TypeError("__recordable_id__ must be a nonempty string")
        else:
            recordable_id = ""
        # Per-definition facts come from the plans built at decoration (see
        # ``_ParamPlan``); this body only does what the call's values decide.
        start_plan = self._lifecycle_plan("start")
        stop_plan = self._lifecycle_plan("stop")
        lifecycle_scalar_values = {}
        for lifecycle_plan in (start_plan, stop_plan):
            for name in lifecycle_plan.external_scalar_names:
                if name in kwargs:
                    lifecycle_scalar_values[name] = kwargs.pop(name)
        ref = _node_ref(self.fn, recordable_id)
        layout, ports, scalars, reference_shapes = [], [], [], []
        # The wiring-time RESOLUTION SCOPE: the C++ type-variable map. Every
        # generic input pattern matches into it; outputs/resolvers/pins read
        # and write the same map - no python-side type classification.
        pre_resolved = self._resolved_scope is not None
        scope = self._resolved_scope if pre_resolved else _hgraph.ResolutionScope()
        if not pre_resolved:
            for name, resolved in self._pins.items():
                self._bind_resolved(scope, name, resolved)
        requested_output = None
        if self.has_output and self._default_type_var is not None:
            requested_output = scope.find_ts(_type_var_name(self._default_type_var))
            if requested_output is not None:
                if not scope.match(self._out_pattern(), requested_output):
                    raise IncorrectTypeBinding(
                        f"{self.__name__}: requested output {requested_output!r} "
                        f"does not match {self._out_tp!r}")
        bound = _bind_partial(
            self._signature, self._partial_binding_plan, args, kwargs)
        arguments = bound.arguments
        scalar_values = dict(lifecycle_scalar_values)
        # Pre-collect scalar values so callable active=/valid= policies can
        # evaluate before layout letters are chosen.
        for param in self._scalar_params:
            value = arguments.get(param.name, _MISSING)
            if value is _MISSING and param.default is not inspect.Parameter.empty:
                value = param.default
            if value is not _MISSING and not isinstance(value, WiringPort):
                scalar_values[param.name] = value
        # Resolve concrete input patterns before evaluating resolver-backed
        # active/valid policies. Upstream policy callables receive the final
        # resolution map, not an empty pre-binding scope. Type arguments
        # follow the registry's order (RFC 0033): a supplied one binds before
        # the resolvers, a deferred one materialises after them.
        deferred = []
        for plan in self._type_arg_plans:
            scalar_value = scalar_values.get(plan.name, _MISSING)
            if scalar_value is _MISSING or scalar_value is None:
                continue   # None: an absent optional type argument
            if scalar_value is AUTO_RESOLVE or isinstance(
                    scalar_value, (_TypeVarSentinel, typing.TypeVar)):
                deferred.append((plan, scalar_value))
            elif not pre_resolved and not _match_type_carrier(
                    scope, _carried_of(plan), scalar_value):
                raise WiringError(
                    f"type argument {scalar_value!r} for '{plan.name}' does not "
                    f"match {_carried_of(plan)!r}")
        if not pre_resolved:
            for plan in self._ts_plans:
                value = arguments.get(plan.name, _MISSING)
                if isinstance(value, WiringPort):
                    self._check_binding_plan(scope, plan, value)
            if self._resolvers:
                self._apply_resolvers(scope, scalar_values)
        for plan, scalar_value in deferred:
            type_argument = _carried_of(plan)
            source = type_argument if scalar_value is AUTO_RESOLVE else scalar_value
            resolved = _materialise_type_carrier(scope, source)
            if resolved is None:
                raise WiringError(
                    f"AUTO_RESOLVE could not resolve '{plan.name}' ({source!r}) "
                    "from the wired arguments"
                    if scalar_value is AUTO_RESOLVE else
                    f"could not resolve type variable {source!r} for '{plan.name}'")
            if scalar_value is not AUTO_RESOLVE and not _match_type_carrier(
                    scope, type_argument, resolved):
                raise WiringError(
                    f"resolved type argument {resolved!r} for '{plan.name}' does not "
                    f"match {type_argument!r}")
            scalar_values[plan.name] = resolved
        active_policy = self._active
        valid_policy = self._valid
        all_valid_policy = self._all_valid
        if self._active_fn is not None:
            active_policy = self._eval_policy("active", self._active_fn, scope, scalar_values)
        if self._valid_fn is not None:
            valid_policy = self._eval_policy("valid", self._valid_fn, scope, scalar_values)
        if self._all_valid_fn is not None:
            all_valid_policy = self._eval_policy(
                "all_valid", self._all_valid_fn, scope, scalar_values)
        if self._has_dynamic_policy:
            for policy, names in (("active", active_policy), ("valid", valid_policy),
                                  ("all_valid", all_valid_policy)):
                if names is None:
                    continue
                unknown = names - self._ts_names
                if unknown:
                    rendered = ", ".join(sorted(unknown))
                    raise TypeError(
                        f"{self.__name__}: {policy}= contains non-time-series input(s): {rendered}")
            if valid_policy is not None and all_valid_policy is not None:
                overlap = valid_policy & all_valid_policy
                if overlap:
                    rendered = ", ".join(sorted(overlap))
                    raise TypeError(
                        f"{self.__name__}: valid= and all_valid= overlap: {rendered}")
        # Var-args parity (upstream model): the *args group packs into ONE
        # TSL (or structural TSB when so annotated), **kwargs into ONE named
        # TSB (or TSD); the rewritten fn receives every parameter BY NAME.
        by_name = self._has_var_group
        fixed = self._fixed_entries
        static_letters = self._static_letters
        layout_names, layout_by_name = [], []   # parallel to ``layout``
        VAR_POSITIONAL = inspect.Parameter.VAR_POSITIONAL
        VAR_KEYWORD = inspect.Parameter.VAR_KEYWORD
        KEYWORD_ONLY = inspect.Parameter.KEYWORD_ONLY

        for plan in self._call_plan:
            name = plan.name
            kind = plan.kind
            if kind is VAR_POSITIONAL:
                entries = [_unwrap(_lift_entry(entry)) for entry in arguments.get(name, ())]
                if entries:
                    if _annotation_ts_kind(plan.annotation) == _hgraph.TS_KIND_TSB:
                        packed_group = _hgraph.bundle_port(entries, [False] * len(entries))
                    else:
                        packed_group = _hgraph.tsl_port(entries)
                    # Match the PACK against the declared annotation (issue
                    # #224): binds pack-level schema/type vars so a generic
                    # return (e.g. TSL[E, SIZE]) can resolve.
                    self._check_binding(scope, plan.param, packed_group)
                    layout.append(self._group_letter(name, active_policy, valid_policy, all_valid_policy))
                    layout_names.append(name)
                    layout_by_name.append(by_name)
                    ports.append(packed_group)
                    reference_shapes.append(False)
                continue
            if kind is VAR_KEYWORD:
                extras = {k: _unwrap(_lift_entry(v)) for k, v in arguments.get(name, {}).items()}
                if extras:
                    if _annotation_ts_kind(plan.annotation) == _hgraph.TS_KIND_TSD:
                        packed_group = _unwrap(wire(
                            "combine_tsd", tuple(extras.keys()),
                            *(WiringPort(v) for v in extras.values()), __strict__=False))
                    else:
                        tsb_type = _hgraph.un_named_tsb_type(
                            [(k, v.ts_type) for k, v in extras.items()])
                        packed_group = _hgraph.tsb_port(tsb_type, extras)
                    # Match the PACK against the declared annotation (issue
                    # #224): binds TSB[TS_SCHEMA] so the generic return
                    # resolves from the supplied keywords.
                    self._check_binding(scope, plan.param, packed_group)
                    layout.append(self._group_letter(name, active_policy, valid_policy, all_valid_policy))
                    layout_names.append(name)
                    layout_by_name.append(by_name)
                    ports.append(packed_group)
                    reference_shapes.append(False)
                continue
            if kind is KEYWORD_ONLY:
                by_name = True
            if plan.code != "s":
                if name in arguments:
                    raise TypeError(f"{self.__name__}: injectable '{name}' cannot be supplied")
                layout.append(plan.code)
                layout_names.append(name)
                layout_by_name.append(by_name)
                if plan.factory is not None:
                    scalars.append(plan.factory)
                continue
            if plan.is_context:
                # A caller-supplied port overrides ambient context, matching
                # the native Context input contract. Requirement/name marker
                # values still select from the published context stack.
                supplied = arguments.get(name, _MISSING)
                if isinstance(supplied, WiringPort):
                    context_param = plan.param.replace(annotation=plan.annotation.ts)
                    self._check_binding(scope, context_param, supplied)
                    resolved = supplied
                else:
                    requirement = (
                        supplied if supplied is not _MISSING else plan.default)
                    context_name = None
                    required = False
                    if isinstance(requirement, _Required):
                        required, context_name = True, requirement.name
                    elif isinstance(requirement, str):
                        context_name = requirement
                    resolved = _resolve_context(plan.annotation, context_name, scope)
                    if resolved is None:
                        where = f" with name {context_name}" if context_name else ""
                        if required:
                            raise WiringError(
                                f"no context published for '{name}'{where} of '{self.__name__}'")
                        continue   # optional and absent: the fn sees its None default
                is_active = active_policy is None or name in active_policy
                layout.append("C" if is_active else "P")
                layout_names.append(name)
                layout_by_name.append(by_name)
                ports.append(_unwrap(resolved))
                reference_shapes.append(False)
                continue
            if plan.is_output:
                # hgraph's _output injection: the node's own output view.
                if name in arguments:
                    raise TypeError(f"{self.__name__}: _output cannot be supplied")
                layout.append("o")
                layout_names.append(name)
                layout_by_name.append(by_name)
                continue
            value = arguments.get(name, _MISSING)
            if value is _MISSING:
                if plan.default is inspect.Parameter.empty:
                    raise TypeError(f"{self.__name__}: missing argument '{name}'")
                value = plan.default
                if plan.optional_ts_none:
                    # unwired optional ts input: a never-ticking source
                    value = wire("nothing", output_type=plan.annotation)
            if value is AUTO_RESOLVE or isinstance(
                    value, (_TypeVarSentinel, typing.TypeVar)):
                value = scalar_values[name]
            if not isinstance(value, WiringPort) and plan.is_ts and value is not None \
                    and not (value is _MISSING):
                # A plain VALUE on a time-series parameter lifts to const at
                # the declared type (hgraph's auto-const rule); conversion
                # errors surface as wiring errors.
                value = _lift_time_series_argument(value, plan.annotation)
                if plan.union_members and not pre_resolved:
                    # The value chose the type, not the declaration.
                    self._check_binding_plan(scope, plan, value)
            if isinstance(value, WiringPort):
                letter = static_letters.get(name) if static_letters is not None else None
                layout.append(letter if letter is not None else
                              self._group_letter(name, active_policy, valid_policy, all_valid_policy))
                layout_names.append(name)
                layout_by_name.append(by_name)
                ports.append(_unwrap(value))
                requested = self._requested_shape(scope, plan, value)
                # A SIGNAL dereferences like every input that does not declare
                # REF (TS-18): an assembled source's REF children are followed,
                # not observed as designations.
                # A peered, reference-free source is packed as a SIGNAL field
                # (bundle_port decides), so the input is the output it observes.
                reference_shapes.append(
                    requested if requested is not None and (
                        _contains_ref(requested) or plan.annotation is SIGNAL)
                    else False)
            else:
                layout.append("s")
                layout_names.append(name)
                layout_by_name.append(by_name)
                scalars.append(value)
                scalar_values[name] = value
        if self._requires is not None and not pre_resolved:
            try:
                verdict = _run_requires(self._requires, scope.bindings, scalar_values)
            except KeyError as error:
                raise RequirementsNotMetWiringError(
                    f"{self.__name__}: requires= references an unresolved type variable {error}") from error
            if verdict is not True:
                reason = verdict if isinstance(verdict, str) else "requirements not met"
                raise RequirementsNotMetWiringError(f"{self.__name__}: {reason}")
        self._apply_passive_usages(layout, ports)
        packed = WiringPort(_hgraph.bundle_port(ports, reference_shapes))
        if fixed:
            config, input_index_by_name = self._config_for(layout)
        else:
            config = "".join(layout)
            kw_names = [n for n, named in zip(layout_names, layout_by_name) if named]
            if kw_names:
                # ``layout|name,...``: the trailing entries fill BY NAME (all of
                # them when a star group rewrote the fn to keyword-only params,
                # else the keyword-only tail).
                config += "|" + ",".join(kw_names)
            # The suffix is cold-path bridge metadata for native diagnostics. It
            # lets the inspector project the packed ``args._N`` storage back to
            # the user-authored Python parameter names without retaining Python
            # signature objects in the runtime.
            input_names = [
                name
                for marker, name in zip(layout, layout_names)
                if marker in _INPUT_MARKERS
            ]
            if input_names:
                config += ";" + ",".join(input_names)
            input_index_by_name = {}
            input_index = 0
            for marker, name in zip(layout, layout_names):
                if marker in _INPUT_MARKERS:
                    input_index_by_name[name] = input_index
                    input_index += 1
        node_kwargs = {"fn": ref, "config": config, "scalars": _hgraph.any_list(scalars)}
        recordable_state_type = None
        if self._recordable_state is not None:
            recordable_state_type = self._resolve_recordable_state(
                self._recordable_state, scope)
            node_kwargs["recordable_state_schema"] = recordable_state_type.handle
        for phase, lifecycle_plan in (("start", start_plan), ("stop", stop_plan)):
            lifecycle_scalars = []
            for code, payload in lifecycle_plan.entries:
                if code == "i":
                    lifecycle_scalars.append(input_index_by_name[payload.name])
                elif code == "Q":
                    lifecycle_scalars.append(payload)
                else:
                    value = scalar_values.get(payload.name, _MISSING)
                    if value is _MISSING:
                        if payload.default is inspect.Parameter.empty:
                            raise TypeError(
                                f"{self.__name__}.{phase}: scalar '{payload.name}' is not supplied by the node call"
                            )
                        value = payload.default
                    lifecycle_scalars.append(value)
            node_kwargs[f"{phase}_fn"] = lifecycle_plan.ref
            node_kwargs[f"{phase}_enabled"] = lifecycle_plan.enabled
            node_kwargs[f"{phase}_config"] = lifecycle_plan.config
            node_kwargs[f"{phase}_scalars"] = _hgraph.any_list(lifecycle_scalars)
        if self.has_output:
            out_tp = (_TsExpr(requested_output, f"requested[{self._out_tp!r}]")
                      if requested_output is not None else self._out_tp)
            if isinstance(out_tp, (_GenericTsExpr, _TypeVarSentinel)):
                resolved = scope.resolve_ts(self._out_pattern())
                if resolved is not None:
                    out_tp = _TsExpr(resolved, f"resolved[{out_tp!r}]")
            if not isinstance(out_tp, _TsExpr):
                raise TypeError(f"@compute_node '{self.__name__}' needs a TS[...] return annotation")
            op_name = ("__py_compute_recordable" if recordable_state_type is not None
                       else "__py_compute")
            return wire(op_name, packed, output_type=out_tp,
                        __node_label__=self._diagnostic_label(scalar_values),
                        __resolutions__=self._declared_args(packed),
                        **node_kwargs)
        return wire("__py_sink", packed,
                    __node_label__=self._diagnostic_label(scalar_values),
                    __resolutions__=self._declared_args(packed),
                    **node_kwargs)

    def _out_pattern(self):
        """``_pattern_of(self._out_tp)`` for the active registry generation."""
        generation = _hgraph._registry_generation()
        cached = self.__dict__.get("_out_pattern_cache")
        if cached is None or cached[0] != generation:
            cached = (generation, _pattern_of(self._out_tp))
            self._out_pattern_cache = cached
        return cached[1]

    def _check_binding_plan(self, scope, plan, value):
        """``_check_binding`` with the parameter's plan: the same rule and
        messages, the union members and the type pattern taken from the plan
        instead of being re-derived per call."""
        if plan.is_context:
            return
        port_tp = _unwrap(value).ts_type
        if plan.union_members:
            if _union_member_shape(plan.union_members, port_tp, scope) is None:
                raise IncorrectTypeBinding(
                    f"{self.__name__}: '{plan.name}' expects one of {plan.union_members!r}, "
                    f"got {port_tp!r}")
            return
        if binding_matches(plan.annotation, port_tp, scope, plan.pattern()):
            return
        raise IncorrectTypeBinding(
            f"{self.__name__}: '{plan.name}' expects {plan.annotation!r}, got {port_tp!r}")

    @staticmethod
    def _requested_shape(scope, plan, value):
        """The exact input shape used when packing a Python node.

        A union has no one TypePattern to resolve, so the member that accepts
        the port gives the shape; every other input resolves its pattern in
        the scope. The port keeps its own type only when no member accepts
        it, which a checked time-series union has already refused."""
        if plan.concrete_handle is not None:
            return plan.concrete_handle
        if plan.union_members:
            port_tp = _unwrap(value).ts_type
            shape = _union_member_shape(plan.union_members, port_tp, scope)
            return port_tp if shape is None else shape
        return scope.resolve_ts(plan.pattern())

    @staticmethod
    def _declared_args(packed):
        """The native wrapper's ``args`` is a generic, and resolving a generic
        dereferences everything; the pack's schema is this node's declared
        inputs, REF included where it declares one, so the wrapper states it
        rather than leaving the generic to resolve it (#847)."""
        return {"A": _unwrap(packed).ts_type}


def _make_py_node(fn, *, has_output, active, valid, all_valid, resolvers,
                  overloads, requires, label, deprecated):
    node = _PyNode(
        fn,
        has_output=has_output,
        active=active,
        valid=valid,
        all_valid=all_valid,
        resolvers=resolvers,
        label=label,
        deprecated=deprecated,
    )
    node._requires = requires
    if overloads is not None:
        _register_overload(overloads, node, requires)
    return node


def compute_node(fn=None, /, node_impl=None, active=None, valid=None, all_valid=None,
                 overloads=None, resolvers=None, requires=None, label=None,
                 deprecated=False):
    """Decorate a Python callable as a native-runtime compute node.

    ``active`` names the inputs that drive invocation; ``valid`` names the
    inputs required to be valid; and ``all_valid`` requires every child of a
    selected structured input to be valid. Each policy accepts a wiring-time
    callable ``(m, **scalars)``. ``resolvers`` maps type variables to
    wiring-time resolver callables. ``overloads=`` registers this node as a
    candidate of an @operator family; ``requires=`` guards its selection.

    ``node_impl`` selects an implementation class from the retired Python
    runtime and is intentionally unavailable in the C++-first runtime.

    :param fn: Callable to decorate. Omit it when configuring the decorator.
    :param node_impl: Retired Python-runtime extension point; only ``None`` is
        supported.
    :param active: Input names, or a wiring-time callable returning them, that
        schedule evaluation when modified.
    :param valid: Input names, or a wiring-time callable returning them, that
        must be valid before evaluation.
    :param all_valid: Structured input names whose children must all be valid.
    :param overloads: Operator contract whose overload set should include this
        node.
    :param resolvers: Mapping of type variables to wiring-time resolver
        callables.
    :param requires: Wiring-time predicate selecting this overload. Return
        ``True`` to accept it, or ``False``/a message string to reject it.
    :param label: Diagnostic label used in the wired graph.
    :param deprecated: ``True`` or a message string to emit a deprecation
        warning when the node is wired.
    :return: A compute-node decorator or the decorated node.
    """
    if node_impl is not None:
        raise NotImplementedError(
            "compute_node(node_impl=...) is a legacy Python-runtime extension; "
            "implement the callable directly or provide a native C++ node")
    if fn is None:
        return lambda f: _make_py_node(
            f, has_output=True, active=active, valid=valid, all_valid=all_valid,
            resolvers=resolvers, overloads=overloads, requires=requires,
            label=label, deprecated=deprecated)
    return _make_py_node(
        fn, has_output=True, active=active, valid=valid, all_valid=all_valid,
        resolvers=resolvers, overloads=overloads, requires=requires,
        label=label, deprecated=deprecated)


def sink_node(fn=None, /, node_impl=None, active=None, valid=None, all_valid=None,
              overloads=None, resolvers=None, requires=None, label=None,
              deprecated=False):
    """Decorate a side-effecting Python callable as a native-runtime sink node.

    Sink nodes use the same activation, validity, overload and type-resolution
    rules as :func:`hgraph.compute_node`, but have no output.

    :param fn: Callable to decorate. Omit it when configuring the decorator.
    :param node_impl: Retired Python-runtime extension point; only ``None`` is
        supported.
    :param active: Input names, or a wiring-time callable returning them, that
        schedule evaluation when modified.
    :param valid: Input names, or a wiring-time callable returning them, that
        must be valid before evaluation.
    :param all_valid: Structured input names whose children must all be valid.
    :param overloads: Operator contract whose overload set should include this
        node.
    :param resolvers: Mapping of type variables to wiring-time resolver
        callables.
    :param requires: Wiring-time predicate selecting this overload. Return
        ``True`` to accept it, or ``False``/a message string to reject it.
    :param label: Diagnostic label used in the wired graph.
    :param deprecated: ``True`` or a message string to emit a deprecation
        warning when the node is wired.
    :return: A sink-node decorator or the decorated node.
    """
    if node_impl is not None:
        raise NotImplementedError(
            "sink_node(node_impl=...) is a legacy Python-runtime extension; "
            "implement the callable directly or provide a native C++ node")
    if fn is None:
        return lambda f: _make_py_node(
            f, has_output=False, active=active, valid=valid, all_valid=all_valid,
            resolvers=resolvers, overloads=overloads, requires=requires,
            label=label, deprecated=deprecated)
    return _make_py_node(
        fn, has_output=False, active=active, valid=valid, all_valid=all_valid,
        resolvers=resolvers, overloads=overloads, requires=requires,
        label=label, deprecated=deprecated)

def lift(fn, inputs=None, output=None, active=None, valid=None, all_valid=None,
         dedup_output=False, defaults=None):
    """hgraph's lift: wrap a plain scalar function as a compute node with a
    TS-lifted signature (each scalar annotation becomes TS[...]; ``inputs``/
    ``output`` override per name). Inputs cross into python nodes as plain
    values in this bridge, so the wrapped callable is the function itself."""
    from .._types import TS

    sig, _ = _wiring_signature_of(fn)

    def _scalar(arg):
        # python nodes receive live TimeSeries VIEWS; the lifted fn is a
        # plain scalar function (upstream passes a.value if a.valid).
        if isinstance(arg, _hgraph.TimeSeries):
            return arg.value if arg.valid else None
        return arg

    def _lifted(*args, **kwargs):
        return fn(*(_scalar(a) for a in args), **{k: _scalar(v) for k, v in kwargs.items()})

    def _ts(tp):
        return tp if isinstance(tp, (_TsExpr, _GenericTsExpr)) else TS[tp]

    parameters, annotations = [], {}
    for name, parameter in sig.parameters.items():
        tp = (inputs or {}).get(name, parameter.annotation)
        if tp is inspect.Parameter.empty:
            raise WiringError(f"lift: parameter '{name}' needs an annotation or an inputs= entry")
        ts_tp = _ts(tp)
        annotations[name] = ts_tp
        default = (defaults or {}).get(name, parameter.default)
        parameters.append(parameter.replace(annotation=ts_tp, default=default))
    return_annotation = output if output is not None else sig.return_annotation
    if return_annotation in (inspect.Signature.empty, None):
        raise WiringError(f"lift: '{getattr(fn, '__name__', fn)!r}' needs a return annotation or output=")
    annotations["return"] = _ts(return_annotation)
    _lifted.__name__ = getattr(fn, "__name__", "lifted")
    _lifted.__qualname__ = _lifted.__name__
    _lifted.__annotations__ = annotations
    _lifted.__signature__ = sig.replace(parameters=parameters,
                                        return_annotation=annotations["return"])
    node = _PyNode(
        _lifted, has_output=True, active=active, valid=valid,
        all_valid=all_valid)
    if not dedup_output:
        return node

    def _deduplicated(*args, **kwargs):
        return wire("dedup", node(*args, **kwargs))

    _deduplicated.__name__ = _lifted.__name__
    _deduplicated.__qualname__ = _lifted.__qualname__
    _deduplicated.__annotations__ = annotations
    _deduplicated.__signature__ = _lifted.__signature__

    from ._graph import graph

    return graph(_deduplicated)




class _Generator:
    """@generator: a Python generator function yielding (datetime, value)
    pairs; each pair is emitted at its ABSOLUTE time. Wiring-time arguments
    are captured per call (each call is a distinct source node)."""

    def __init__(self, fn, *, resolvers=None, requires=None, label=None,
                 deprecated=False):
        self.fn = fn
        self.__name__ = fn.__name__
        signature, self._default_type_var = _wiring_signature_of(fn)
        self._out_tp = signature.return_annotation
        self._resolvers = dict(resolvers) if resolvers else None
        self._requires = requires
        self._label = label
        self._deprecated = deprecated
        self._stop_fn = None

    def _stop_annotation(self, parameter):
        """Issue #79: stop parameters match the generator signature by name
        and nothing else — a name it declares takes the generator's
        definition; other names keep their own annotation."""
        for fn_param in inspect.signature(self.fn, eval_str=True).parameters.values():
            if fn_param.name == parameter.name:
                return fn_param.annotation
        return parameter.annotation

    def stop(self, fn):
        for parameter in _wiring_signature_of(fn)[0].parameters.values():
            annotation = self._stop_annotation(parameter)
            injectable = (
                annotation in _INJECTABLE_MARKERS
                or isinstance(annotation, _StateExpr)
            )
            if injectable:
                continue
            if _is_time_series_annotation(annotation):
                raise TypeError(
                    f"@{self.__name__}.stop supports wiring-time scalars "
                    "and injectables only")
        self._stop_fn = fn
        return fn

    @property
    def signature(self):
        from .._signature import WiringNodeType, extract_signature

        return extract_signature(self.fn, WiringNodeType.PULL_SOURCE_NODE)

    def __call__(self, *args, **kwargs):
        _warn_deprecated(self.__name__, self._deprecated)
        signature = inspect.signature(self.fn, eval_str=True)
        user_parameters = [
            parameter
            for parameter in signature.parameters.values()
            if (parameter.annotation not in _INJECTABLE_MARKERS and
                not isinstance(parameter.annotation, _StateExpr))
        ]
        user_signature = signature.replace(parameters=user_parameters)
        bound_call = user_signature.bind(*args, **kwargs)
        bound_call.apply_defaults()
        scalar_values = dict(bound_call.arguments)
        scope = _hgraph.ResolutionScope()
        _apply_wiring_resolvers(scope, self._resolvers, scalar_values)
        if self._requires is not None:
            verdict = _run_requires(self._requires, scope.bindings, scalar_values)
            if verdict is not True:
                reason = verdict if isinstance(verdict, str) else "requirements not met"
                raise RequirementsNotMetWiringError(f"{self.__name__}: {reason}")
        out_tp = self._out_tp
        if isinstance(out_tp, (_GenericTsExpr, _TypeVarSentinel)):
            from .._types import _pattern_of

            resolved = scope.resolve_ts(_pattern_of(out_tp))
            if resolved is not None:
                out_tp = _TsExpr(resolved, f"resolved[{out_tp!r}]")
        if not isinstance(out_tp, _TsExpr):
            raise TypeError(f"@generator '{self.__name__}' needs a TS[...] return annotation")
        layout, scalars, keyword_names, _ = _lifecycle_layout(
            signature.parameters.values(),
            annotation_of=lambda parameter: parameter.annotation,
            scalar_for=lambda parameter: bound_call.arguments[parameter.name],
            keyword_names=True,
        )
        config = _config_string(layout, keyword_names)
        stop_layout, stop_scalars, stop_keyword_names = [], [], []
        if self._stop_fn is not None:
            stop_layout, stop_scalars, stop_keyword_names, _ = _lifecycle_layout(
                inspect.signature(self._stop_fn, eval_str=True).parameters.values(),
                annotation_of=self._stop_annotation,
                scalar_for=lambda parameter: _bound_or_default(
                    bound_call, parameter,
                    f"{self.__name__}.stop: scalar '{parameter.name}' is not supplied by the generator call"),
                keyword_names=True,
            )
        return wire(
            "__py_generator",
            __node_label__=self._label or getattr(self.fn, "__name__", None),
            fn=_node_ref(self.fn),
            config=config,
            scalars=_hgraph.any_list(scalars),
            stop_fn=_node_ref(self._stop_fn or self.fn),
            stop_enabled=self._stop_fn is not None,
            stop_config=_config_string(stop_layout, stop_keyword_names),
            stop_scalars=_hgraph.any_list(stop_scalars),
            output_type=out_tp,
        )


def generator(fn=None, overloads=None, resolvers=None, requires=None, label=None,
              deprecated=False):
    """Decorate a Python generator that emits absolute-time output ticks.

    The decorated callable yields ``(datetime, value)`` or ``(timedelta, value)``
    pairs and must declare a ``TS[...]`` return annotation. A delay is relative
    to the current evaluation time. Resolved times must increase strictly,
    including times already past. The source skips past items in the current
    evaluation and publishes each remaining value at its resolved time. An
    extra wake requested through an injected ``SCHEDULER`` or ``NODE`` neither
    publishes the pending value early nor resumes the callable.
    Wiring-time arguments are captured per call. A stop hook may be registered
    with ``@source.stop``.

    :param fn: Generator callable to decorate. Omit it when configuring the
        decorator.
    :param overloads: Operator contract whose overload set should include this
        source.
    :param resolvers: Mapping of type variables to wiring-time resolver
        callables.
    :param requires: Wiring-time predicate selecting this overload. Return
        ``True`` to accept it, or ``False``/a message string to reject it.
    :param label: Diagnostic label used in the wired graph.
    :param deprecated: ``True`` or a message string to emit a deprecation
        warning when the source is wired.
    :return: A generator decorator or the decorated source.
    """
    def _make(f):
        wrapped = _Generator(
            f, resolvers=resolvers, requires=requires, label=label,
            deprecated=deprecated)
        if overloads is not None:
            _register_overload(overloads, wrapped, requires)
        return wrapped

    if fn is None:
        return _make
    return _make(fn)

class _PushQueue:
    """hgraph's @push_queue: the wrapped function is the node's START
    lifecycle hook - called with the sender callable as its first argument
    (plus any wiring-time scalars as kwargs) once the real-time graph is
    running. sender(value) is thread-safe from any Python thread. A stop hook
    may be registered with ``@source.stop`` to stop and join producer tasks."""

    def __init__(self, fn, tp, conflate, burst, max_pending, *, resolvers=None, requires=None,
                 label=None, deprecated=False):
        self.fn = fn
        self.tp = tp
        self.conflate = conflate
        self.burst = burst
        self.max_pending = max_pending
        self.__name__ = fn.__name__
        signature, self._default_type_var = _default_type_var_of(
            inspect.signature(fn, eval_str=True))
        parameters = list(signature.parameters.values())
        if not parameters:
            raise TypeError(f"@push_queue '{self.__name__}' requires a sender parameter")
        self._signature = signature.replace(
            parameters=parameters[1:], return_annotation=tp)
        # Scalars are bound at call time: the spec records (name, None) for a
        # call-supplied scalar and (None, factory) for a State injectable,
        # tagged by layout code so a factory that is itself a tuple subclass
        # is never mistaken for a (name, factory) pair.
        layout, scalar_specs, keyword_names, user_parameters = _lifecycle_layout(
            parameters[1:],
            annotation_of=lambda parameter: parameter.annotation,
            scalar_for=lambda parameter: (parameter.name, None),
            state_for=lambda factory: (None, factory),
            keyword_names=True,
        )
        self._user_signature = self._signature.replace(parameters=user_parameters)
        self._config = _config_string(layout, keyword_names)
        self._scalar_specs = tuple(scalar_specs)
        self._wiring_signature = self._signature
        self.__signature__ = self._signature
        for parameter in parameters[1:]:
            if (parameter.annotation in _INJECTABLE_MARKERS
                    or isinstance(parameter.annotation, _StateExpr)):
                if parameter.default is not None:
                    raise TypeError(
                        f"injectable parameter '{parameter.name}' of "
                        f"'{self.__name__}' must default to None")
        self._resolvers = dict(resolvers) if resolvers else None
        self._requires = requires
        self._label = label
        self._deprecated = deprecated
        self._stop_fn = None

    def _stop_annotation(self, parameter):
        for fn_parameter in list(
                inspect.signature(self.fn, eval_str=True).parameters.values())[1:]:
            if fn_parameter.name == parameter.name:
                return fn_parameter.annotation
        return parameter.annotation

    def stop(self, fn):
        for parameter in inspect.signature(fn, eval_str=True).parameters.values():
            annotation = self._stop_annotation(parameter)
            injectable = (
                annotation in _INJECTABLE_MARKERS
                or isinstance(annotation, _StateExpr)
            )
            if injectable:
                if parameter.default is not None:
                    raise TypeError(
                        f"injectable parameter '{parameter.name}' of "
                        f"'{self.__name__}.stop' must default to None")
                continue
            if _is_time_series_annotation(annotation):
                raise TypeError(
                    f"@{self.__name__}.stop supports wiring-time scalars "
                    "and injectables only")
        self._stop_fn = fn
        return fn

    @property
    def signature(self):
        from .._signature import WiringNodeType, extract_signature

        return extract_signature(self, WiringNodeType.PUSH_SOURCE_NODE)

    def __call__(self, *args, **kwargs):
        _warn_deprecated(self.__name__, self._deprecated)
        bound_call = self._user_signature.bind(*args, **kwargs)
        bound_call.apply_defaults()
        scalar_values = dict(bound_call.arguments)
        scope = _hgraph.ResolutionScope()
        _apply_wiring_resolvers(scope, self._resolvers, scalar_values)
        if self._requires is not None:
            verdict = _run_requires(self._requires, scope.bindings, scalar_values)
            if verdict is not True:
                reason = verdict if isinstance(verdict, str) else "requirements not met"
                raise RequirementsNotMetWiringError(f"{self.__name__}: {reason}")
        out_tp = self.tp
        if isinstance(out_tp, (_GenericTsExpr, _TypeVarSentinel)):
            from .._types import _pattern_of

            resolved = scope.resolve_ts(_pattern_of(out_tp))
            if resolved is not None:
                out_tp = _TsExpr(resolved, f"resolved[{out_tp!r}]")
        if not isinstance(out_tp, _TsExpr):
            raise TypeError(f"@push_queue '{self.__name__}' needs a resolved TS[...] output type")
        w = _current_wiring()
        scalars = [
            factory if name is None else bound_call.arguments[name]
            for name, factory in self._scalar_specs
        ]
        stop_layout, stop_scalars, stop_keyword_names = [], [], []
        if self._stop_fn is not None:
            stop_layout, stop_scalars, stop_keyword_names, _ = _lifecycle_layout(
                inspect.signature(self._stop_fn, eval_str=True).parameters.values(),
                annotation_of=self._stop_annotation,
                scalar_for=lambda parameter: _bound_or_default(
                    bound_call, parameter,
                    f"{self.__name__}.stop: scalar '{parameter.name}' is not supplied by the push_queue call"),
                keyword_names=True,
            )
        stop_config = _config_string(stop_layout, stop_keyword_names)

        port, _sender = w.push_source(
            _unwrap(out_tp), self.conflate, self.burst, self.max_pending,
            _node_ref(self.fn),
            self._config,
            _node_ref(self._stop_fn or self.fn),
            self._stop_fn is not None, stop_config, len(scalars),
            _hgraph.any_list(scalars + stop_scalars),
            self._label or self.__name__)
        return WiringPort(port)


def push_queue(tp, overloads=None, resolvers=None, requires=None, label=None,
               deprecated=False, *, conflate=False, burst=False,
               max_pending=None):
    """Decorate an external callback source for real-time graph execution.

    The decorated start hook receives a thread-safe ``sender(value)`` callable
    as its first argument. It may retain that sender and invoke it from any
    Python thread while the graph is running. The sender returns ``True`` when
    the value was accepted and ``False`` when the receiver has stopped. A stop
    hook registered with ``@source.stop`` should request producer shutdown and
    join its threads.

    :param tp: Output time-series type, such as ``TS[int]``.
    :param overloads: Operator contract whose overload set should include this
        source.
    :param resolvers: Mapping of type variables to wiring-time resolver
        callables.
    :param requires: Wiring-time predicate selecting this overload. Return
        ``True`` to accept it, or ``False``/a message string to reject it.
    :param label: Diagnostic label used in the wired graph.
    :param deprecated: ``True`` or a message string to emit a deprecation
        warning when the source is wired.
    :param conflate: Merge pending deltas into the state already emitted when
        producers run ahead of graph evaluation. A delta that cannot share a
        cycle with an earlier one, such as a second ``TSW`` sample, waits for
        the next cycle.
    :param burst: Deliver all scalar values pending at evaluation as one
        homogeneous tuple. The output must be ``TS[tuple[SCALAR, ...]]``;
        sender calls accept one ``SCALAR`` at a time.
    :param max_pending: Optional positive queue capacity. At capacity the
        Python sender waits without holding the GIL until graph evaluation
        dequeues work. Not supported with ``conflate=True``.
    :return: A push-queue decorator.
    """
    def decorator(fn):
        if conflate and burst:
            raise TypeError("push_queue conflate and burst are mutually exclusive")
        if conflate and max_pending is not None:
            raise TypeError("push_queue max_pending is not supported with conflate")
        if max_pending is not None:
            if isinstance(max_pending, bool) or not isinstance(max_pending, int):
                raise TypeError("push_queue max_pending must be a positive integer or None")
            if max_pending <= 0:
                raise ValueError("push_queue max_pending must be greater than zero")
        wrapped = _PushQueue(
            fn, tp, conflate, burst, max_pending,
            resolvers=resolvers, requires=requires,
            label=label, deprecated=deprecated)
        if overloads is not None:
            _register_overload(overloads, wrapped, requires)
        return wrapped

    return decorator
