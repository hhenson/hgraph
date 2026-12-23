"""_GraphFn/@graph, graph-fn wrapping (the borrowed-wiring re-entry),
signature auto-resolution and @component."""
import inspect
import logging
from collections.abc import Mapping

import _hgraph

from .._types import (SIGNAL, _ContextExpr, _GenericTsExpr, _TsExpr,
                      _TypeVarSentinel, _accepted_pattern_of, _pattern_of,
                      _ts_union_members, _type_var_name)
from ._core import (IncorrectTypeBinding, ParseError,
                    RequirementsNotMetWiringError, WiringError, WiringPort,
                    _current_wiring, _graph_scope, _resolve_context, _unwrap,
                    _wiring_stack, wire)
from ._markers import (LOGGER, _INJECTABLE_MARKERS, _RecordableStateExpr,
                       _StateExpr, _annotation_ts_kind, _is_object_vt)
from ._node import (_PyNode, _is_time_series_annotation,
                    _bind_partial, _bind_port_variables,
                    _check_graph_port_binding, _ensure_current_signature,
                    _lift_time_series_argument, _partial_binding_plan,
                    _rewrite_variadic_callable,
                    _signature_registry_generation, _warn_deprecated,
                    _wired_fn_cache)
from ._operator import _register_overload, _run_requires
from ._resolution import (_apply_resolvers, _carrier_to_python,
                          _match_type_carrier, _materialise_type_carrier,
                          _pin_type_arguments, _signature_type_variables)
from ._state import GlobalState, _GRAPH_LOGGER_KEY, _active_global_state


_GRAPH_INJECTABLES = frozenset((GlobalState, LOGGER))


def _is_injectable_annotation(annotation):
    return (annotation in _INJECTABLE_MARKERS or
            isinstance(annotation, (_StateExpr, _RecordableStateExpr)))


_FRAME_TS_PATTERN = None


def _is_erased_frame_ts(handle):
    """The un-typed ``frame`` scalar: a frame port carrying no column schema."""
    if handle is None or not handle.is_ts:
        return False
    try:
        return _hgraph.ts_value_vt(handle) == _hgraph.value_type("frame")
    except TypeError:
        return False


def _is_frame_ts(handle):
    """Is this a frame-valued time series -- typed or erased?

    Classified through the C++ pattern machinery and the interned erased
    ``frame`` scalar, never by rendered label (the rule ``_markers`` states).
    """
    global _FRAME_TS_PATTERN
    if handle is None or not handle.is_ts:
        return False
    try:
        if _hgraph.ts_value_vt(handle) == _hgraph.value_type("frame"):
            return True   # the erased 'frame' scalar: no column schema yet
    except TypeError:
        return False
    if _FRAME_TS_PATTERN is None:
        _FRAME_TS_PATTERN = _hgraph.type_pattern_ts(
            _hgraph.scalar_pattern_frame(_hgraph.scalar_pattern_var("F")))
    return _hgraph.ResolutionScope().match(_FRAME_TS_PATTERN, handle)


def _output_check_deferred(declared, actual):
    """Results whose wiring-time type carries less than the declaration asks
    for, where comparing them here would reject working graphs.

    These are deferrals, not widenings of assignability -- they live on the
    output boundary rather than in ``binding_matches`` so that input binding is
    not loosened by the same stroke.

    * **An erased frame.** ``convert[TS[Frame]](ts)`` asks for a frame without
      naming its row, and gets one: a ``TS[frame]`` whose columns are attached
      at runtime. Nothing at wiring can judge that against a typed declaration.

      This is **settled, not pending**. Making the bare ``Frame`` annotation
      mean "a frame whose row is inferred" was tried and does not work:
      ``TS[Frame]`` is also a CONCRETE published type for service adaptors,
      which reject a signature with an unresolved row ("generic service adaptor
      has unresolved type variables"). One annotation, two incompatible
      meanings, and ``_pattern_of`` has no position with which to tell them
      apart. Expressing the inference operator-side does not help either, since
      the caller's explicit ``[TS[Frame]]`` is exactly what pins the output and
      ``bind_ts`` refuses to rebind.

      So an erased frame reaching a typed declaration is coherent rather than
      unfinished, and this branch is its permanent home.

    * **Erased python values.** A ``TS[Any]`` result reaching a typed
      declaration is the opaque-python counterpart of the same thing.

    The two frame cases that WERE defects are gone, fixed in shared C++ where
    both frontends reach them: a named bundle and its structural twin are the
    same type (``nominal_is_a``), and the un-typed ``frame`` is the top of the
    frame family (``value_is_a``).
    """
    if _is_erased_frame_ts(actual) and _is_frame_ts(declared):
        return True
    try:
        # Only a scalar TS declaration: an erased payload says nothing about the
        # outer shape, so without this a declared TSD would accept a TS[Any]
        # (issue #811 review).
        if declared.is_ts and actual.is_ts and _is_object_vt(_hgraph.ts_value_vt(actual)):
            return True
    except TypeError:
        pass
    return False


def _check_returns_an_output(declared, label):
    """A graph declaring an output must return one.

    ``_check_declared_output`` compares a returned port against the
    declaration, so a body returning ``None`` slipped past it entirely -- the
    graph simply had no output and nothing objected. That is the same
    wiring-safety hole as a mismatched type, and it hides its cause: the
    symptom surfaces downstream as "no output" rather than as an error naming
    the graph that failed to produce one.

    The bare ``TIME_SERIES_TYPE`` is the one exemption, matching released
    hgraph, which special-cases exactly that annotation and rejects ``None``
    for every other declared output. A nested generic such as
    ``TSD[str, TIME_SERIES_TYPE]`` is NOT exempt: it still promises a
    dictionary.

    A graph with no return annotation at all is a sink and returns ``None``
    legitimately, so it never reaches here.
    """
    from .._types import TIME_SERIES_TYPE

    if declared is inspect.Signature.empty or declared is None:
        return
    if declared is TIME_SERIES_TYPE:
        return
    if not _is_time_series_annotation(declared):
        return
    raise WiringError(
        f"'{label}' was expected to return a time series of type "
        f"'{declared}' but did not return anything"
    )


def _check_declared_output(declared_expr, raw, label):
    """Reject a graph body whose returned type cannot satisfy the declaration.

    Without this a graph could declare ``TS[bool]`` and return ``TS[int]``, and
    the mismatch survived to whatever downstream trusted the declaration --
    ``int`` values delivered through a declared ``TS[bool]``, or a ``TS``
    delivered through a declared ``TSD`` (issue #811).

    Only a CONCRETE declaration is enforced. ``_GenericTsExpr`` (``TS[SCALAR]``,
    ``TIME_SERIES_TYPE``) is documented as "treated like an absent annotation" --
    it resolves from the wired ports rather than constraining them, so there is
    nothing to check and checking would break every generic graph.

    The test is ASSIGNABILITY, not equality, and it reuses the same predicate
    that decides input binding: declaring ``TS[Instrument]`` and returning
    ``TS[Future]`` is correct covariance, and ``TS[Any]`` widens over any
    payload. Writing this as handle equality rejected 87 legitimate graphs.

    Comparison is on DEREFERENCED types, because a reference is how a value
    travels rather than what it is; the message reports the types as declared
    and returned, which is the released wording.
    """
    from ._node import binding_matches

    if not isinstance(declared_expr, _TsExpr):
        return
    declared = getattr(declared_expr, "handle", None)
    if declared is None:
        return
    actual = getattr(raw, "ts_type", None)
    if actual is None:
        # A wiring port with no output: service clients return one even though
        # they publish nothing. The released implementation special-cases the
        # same shape.
        return
    if declared.dereference == actual.dereference:
        return
    # A fresh scope: a concrete declaration binds no type variables, and we
    # must not leak bindings into the caller's resolution.
    if binding_matches(declared_expr, actual.dereference, _hgraph.ResolutionScope()):
        return
    if _output_check_deferred(declared, actual):
        return
    raise WiringError(
        f"'{label}' declares its output as '{declared}' but "
        f"'{actual}' was returned from the graph"
    )


def _graph_result_port(raw, declared_expr):
    """The port a Python graph body's result is wired as.

    Every Python-authored graph -- a ``@graph`` function and a graph
    registered as an operator overload -- returns through here, so both keep
    the identity of what they return. Common C++ subgraph finalization
    converts a structural result into its zero-copy REF terminal. Leaving the
    structural port intact here keeps Python and native graph functions on
    the same wiring path and preserves partially-bound field references.
    Copying the result through a value node instead would give every
    passed-through field a new identity, so a reference to it would compare
    unequal to a reference to the upstream field (nested_graphs.rst,
    "Pass-through outputs").
    """
    if not raw.is_structural and raw.has_path:
        # Python graph outputs expose referenced values unless the
        # author explicitly declares a REF return: the output is
        # observed as its declaration would observe it (RFC 0036,
        # value_port), an undeclared one as its own observed schema.
        # The projected endpoint path is preserved while map_/mesh_
        # get the plain child schema used by equivalent C++ wiring.
        declared = (declared_expr.handle if isinstance(declared_expr, _TsExpr)
                    else _hgraph.value_ts(raw.ts_type))
        raw = _hgraph.value_port(_current_wiring(), raw, declared)
    return raw


def _wrap_graph_fn(gfn, *, input_names=None, scalar_bindings=None,
                   signature=None, declared_inputs=False):
    """Erase a Python @graph function into a WiredFn: the wrapper runs the
    function against whatever Wiring the C++ side supplies (inline OR a
    fresh child during sub-graph compilation), pushing it as the active
    wiring context. Identity is the user function object.
    ``declared_inputs`` states the declared input schemas even where the
    function accepts more: ``lower`` builds its inputs from them."""
    if isinstance(gfn, (_GraphFn, _PyNode)):
        _ensure_current_signature(gfn)
    user_fn = gfn.fn if isinstance(gfn, _GraphFn) else gfn
    # Introspect the REAL signature (unwrap @compute_node/@graph wrappers);
    # injectable/context parameters are not wired inputs.
    sig = signature or getattr(gfn, "_wiring_signature", None)
    if sig is None:
        sig = inspect.signature(getattr(user_fn, "fn", user_fn), eval_str=True)
    names = list(input_names) if input_names is not None else [
        p.name for p in sig.parameters.values()
        if p.annotation not in _INJECTABLE_MARKERS and not isinstance(p.annotation, _ContextExpr)
    ]
    scalar_bindings = dict(scalar_bindings or {})
    # Node decorators are authoritative even when the wrapped user function is
    # unannotated. For graphs/lambdas, only explicit ``-> None`` marks a sink;
    # an unannotated callable remains provisionally output-producing.
    has_output = gfn.has_output if isinstance(gfn, _PyNode) else sig.return_annotation is not None

    def wrapper(borrowed_wiring, ports):
        _wiring_stack.append(borrowed_wiring)
        try:
            supplied = dict(scalar_bindings)
            supplied.update(zip(names, (WiringPort(port) for port in ports)))
            call_args = []
            call_kwargs = {}
            positional_gap = False
            for parameter in sig.parameters.values():
                if parameter.name not in supplied:
                    if parameter.kind in (
                            inspect.Parameter.POSITIONAL_ONLY,
                            inspect.Parameter.POSITIONAL_OR_KEYWORD):
                        positional_gap = True
                    continue
                value = supplied[parameter.name]
                if (parameter.kind is inspect.Parameter.POSITIONAL_ONLY or
                        (parameter.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
                         and not positional_gap)):
                    call_args.append(value)
                else:
                    call_kwargs[parameter.name] = value
            label = getattr(gfn, "_label", None) or getattr(
                gfn, "__name__", "<python-graph>")
            # The result's lift and output check belong to this graph: a
            # failure there names it on the wiring path (runtime spec WIR-4).
            with _graph_scope(borrowed_wiring, label):
                if isinstance(gfn, _GraphFn):
                    # The wrapper owns this nested scope. Calling __call__
                    # would emit the same graph scope a second time.
                    out = gfn._call(*call_args, **call_kwargs)
                elif isinstance(gfn, _PyNode):
                    out = gfn(*call_args, **call_kwargs)
                else:
                    out = user_fn(*call_args, **call_kwargs)
                if out is None:
                    return None
                if not isinstance(out, WiringPort):
                    # a plain value returned from a @graph lifts to const
                    # (hgraph parity - dispatch branches `return "woof"`).
                    out = wire("const", out)
                raw = _unwrap(out)
                _check_declared_output(out_tp, raw, label)
                return _graph_result_port(raw, out_tp)
        finally:
            _wiring_stack.pop()

    out_tp = sig.return_annotation
    out_handle = out_tp.handle if isinstance(out_tp, _TsExpr) else None
    try:
        output_pattern = (
            None if out_tp in (inspect.Signature.empty, None)
            else _pattern_of(out_tp)
        )
    except TypeError:
        output_pattern = None
    input_handles = []
    input_patterns = []
    for name in names:
        annotation = sig.parameters[name].annotation
        # Native callers bind to the declared schema where there is one. An
        # input that accepts more states only the pattern of what it accepts;
        # its shape is then that of the port it is given.
        accepted = None if declared_inputs else _accepted_pattern_of(annotation)
        input_handles.append(
            annotation.handle if accepted is None and isinstance(annotation, _TsExpr) else None)
        try:
            input_patterns.append(accepted or _pattern_of(annotation))
        except TypeError:
            input_patterns.append(None)
    identity = wrapper if input_names is not None or scalar_bindings else gfn
    return _hgraph.graph_fn(
        wrapper, identity, names, has_output, output_type=out_handle,
        input_types=input_handles, input_patterns=input_patterns,
        output_pattern=output_pattern,
        user_callable=gfn)


def _prepare_higher_order_call(func, args, kwargs, *, default_key_arg, binding_observer=None):
    """Bind wiring-time scalar parameters into a Python mapped callable.

    Native nested graphs expose only time-series boundaries. Python scalar
    parameters are therefore configuration captured while wiring the child,
    rather than const time-series inputs owned by every child instance.
    """
    # A component is a graph with a boundary (RFC 0039), so its scalar
    # parameters are bound exactly as a graph's are. Left to ``_as_wired`` a
    # scalar reached C++ as one more argument and ``map_(pricing, ticks,
    # scale=2.0)`` matched no overload, where the same @graph wired.
    bindable = (_GraphFn, _PyNode, _Component)
    if isinstance(func, (_hgraph.WiredFn, str)) or not isinstance(
            func, bindable) and not callable(func):
        return _as_wired(func), args, kwargs
    from ._services import _AdaptorStub, _ServiceAdaptorStub, _ServiceStub

    framework_callable = isinstance(
        func, bindable + (_ServiceStub, _AdaptorStub, _ServiceAdaptorStub))
    if (not framework_callable
            and getattr(func, "__name__", None) != "<lambda>"):
        return _as_wired(func), args, kwargs

    user_fn = func.fn if isinstance(func, bindable) else func
    signature = getattr(func, "_wiring_signature", None)
    if signature is None and isinstance(func, _Component):
        signature = func._graph._wiring_signature
    if signature is None and framework_callable:
        signature = getattr(func, "_signature", None)
    if signature is None:
        signature = inspect.signature(getattr(user_fn, "fn", user_fn), eval_str=True)
    parameters = [
        parameter for parameter in signature.parameters.values()
        if parameter.annotation not in _INJECTABLE_MARKERS
        and not isinstance(parameter.annotation, _ContextExpr)
    ]
    if any(parameter.kind in (
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD) for parameter in parameters):
        return _as_wired(func), args, kwargs

    key_arg = kwargs.get("__key_arg__", default_key_arg)
    takes_key = bool(parameters and parameters[0].name == key_arg)
    call_parameters = parameters[1:] if takes_key else parameters
    callable_signature = signature.replace(parameters=call_parameters)
    ordinary_kwargs = {
        name: value for name, value in kwargs.items()
        if not name.startswith("__")
    }
    bound = _bind_partial(
        callable_signature, _partial_binding_plan(callable_signature),
        args, ordinary_kwargs)

    input_names = [parameters[0].name] if takes_key else []
    scalar_bindings = {}
    prepared_args = []
    for parameter in call_parameters:
        value = bound.arguments.get(parameter.name, inspect.Parameter.empty)
        if _is_time_series_annotation(parameter.annotation):
            input_names.append(parameter.name)
            if value is not inspect.Parameter.empty:
                if (not isinstance(value, WiringPort)
                        and isinstance(value, Mapping)
                        and _annotation_ts_kind(parameter.annotation)
                        == _hgraph.TS_KIND_TSB):
                    value = _lift_time_series_argument(
                        value, parameter.annotation)
                prepared_args.append(value)
            continue
        if parameter.annotation is inspect.Parameter.empty:
            if value is inspect.Parameter.empty:
                input_names.append(parameter.name)
                continue
            if isinstance(value, WiringPort):
                input_names.append(parameter.name)
                prepared_args.append(value)
                continue
        if value is not inspect.Parameter.empty:
            scalar_bindings[parameter.name] = value

    special_kwargs = {
        name: value for name, value in kwargs.items()
        if name.startswith("__")
    }
    if binding_observer is not None:
        binding_observer(tuple(input_names), scalar_bindings)
    wrapped = None
    cache = (_wired_fn_cache(func)
             if hasattr(func, "_wired_fn_cache") else None)
    if cache is not None:
        candidate = (
            tuple(input_names),
            tuple(sorted(scalar_bindings.items())),
        )
        try:
            hash(candidate)
        except TypeError:
            pass
        else:
            wrapped = cache.get(candidate)
            if wrapped is None:
                wrapped = _wrap_graph_fn(
                    func,
                    input_names=input_names,
                    scalar_bindings=scalar_bindings,
                    signature=signature,
                )
                cache[candidate] = wrapped
    if wrapped is None:
        wrapped = _wrap_graph_fn(
            func, input_names=input_names, scalar_bindings=scalar_bindings,
            signature=signature)
    return wrapped, tuple(prepared_args), special_kwargs


def _as_wired(func):
    """Accept an operator name, an operator_function, a @graph-decorated
    function, a @compute_node, a WiredFn handle - or a bare LAMBDA (the
    anonymous convenience). Plain named functions must be tagged @graph."""
    if isinstance(func, _hgraph.WiredFn):
        return func
    if isinstance(func, (_GraphFn, _PyNode)):
        cache = _wired_fn_cache(func)
        key = (None, ())
        wrapped = cache.get(key)
        if wrapped is None:
            wrapped = _wrap_graph_fn(func)
            cache[key] = wrapped
        return wrapped
    from ._operator import _Dispatch, _Operator
    from ._services import _AdaptorStub, _ServiceAdaptorStub, _ServiceStub

    if isinstance(func, _Dispatch):
        return _wrap_graph_fn(func)
    if isinstance(func, _Operator):
        output = func._wiring_signature.return_annotation
        output_handle = output.handle if isinstance(output, _TsExpr) else None
        return _hgraph.wired_op(func._registry_name, output_handle)
    if isinstance(func, (_ServiceStub, _AdaptorStub, _ServiceAdaptorStub)):
        return _wrap_graph_fn(func)
    if isinstance(func, _Component):
        # A component is a graph with a boundary, so it goes wherever a graph
        # does: map_(pricing, ...), and dmap_(pricing, ...), which is where a
        # recoverable component is expected to live (RFC 0039).
        return _wrap_graph_fn(func, signature=func._graph._wiring_signature)
    if callable(func) and not isinstance(func, str):
        name = getattr(func, "__name__", None)
        if name is not None and name in _hgraph.operator_names():
            expected = getattr(func, "_output_type", None)
            return _hgraph.wired_op(name, getattr(expected, "handle", None))
        if name == "<lambda>":
            return _wrap_graph_fn(func)
        raise TypeError(
            f"'{name}' must be decorated with @graph (or @compute_node) to be used as a wired "
            "function; bare lambdas are also accepted")
    return _hgraph.wired_op(func)

class _ResolvedSize:
    """The object an AUTO_RESOLVE'd type[SIZE] parameter receives: hgraph's
    Size-like carrier with the concrete ``.SIZE``."""

    __slots__ = ("SIZE",)

    def __init__(self, size):
        self.SIZE = size

    def __repr__(self):
        return f"Size[{self.SIZE}]"


def _graph_auto_resolve(signature, arguments, resolvers=None, requires=None,
                        seed_bindings=None, argument_types=None,
                        expected_output=None, declared_port_types=None):
    """Fill ``x: type[SENTINEL] = AUTO_RESOLVE`` graph parameters: match
    every time-series parameter's TYPE PATTERN against its wired port in a
    C++ resolution scope, then read each sentinel's binding from it."""
    import typing

    from .._types import (_TsExpr, _GenericTsExpr, _TypeVarSentinel,
                          _pattern_of, _value_type)

    scope = _hgraph.ResolutionScope()
    for name, resolved in (seed_bindings or {}).items():
        try:
            _PyNode._bind_resolved(scope, name, resolved)
        except (RuntimeError, ValueError, TypeError):
            pass   # a binding kind the scope cannot seed is simply unavailable
    from .._types import AUTO_RESOLVE

    if expected_output is not None:
        output = signature.return_annotation
        if not scope.match_output(_pattern_of(output), expected_output.handle):
            raise IncorrectTypeBinding(
                f"requested output {expected_output!r} does not match {output!r}")

    for name, param in signature.parameters.items():
        value = arguments.get(name)
        actual_type = (
            argument_types.get(name)
            if argument_types is not None and name in argument_types
            else _unwrap(value).ts_type if isinstance(value, WiringPort)
            else None
        )
        if actual_type is not None and (
                isinstance(param.annotation, (_GenericTsExpr, _TypeVarSentinel))
                or _ts_union_members(param.annotation, mixed=True)):
            try:
                _bind_port_variables(param.annotation, actual_type, scope)
            except (RuntimeError, ValueError, TypeError):
                pass   # the call's binding check refuses inconsistent bindings
            continue
        annotation_args = typing.get_args(param.annotation)
        if typing.get_origin(param.annotation) is not type or not annotation_args:
            continue
        if name not in arguments or value is None or value is AUTO_RESOLVE or isinstance(
                value, (_TypeVarSentinel, typing.TypeVar)):
            continue   # None: an absent optional type argument
        # A supplied type argument binds before the resolvers and must match
        # the whole carried pattern (RFC 0033), not only bind its variables.
        if not _match_type_carrier(scope, annotation_args[0], value):
            raise WiringError(
                f"type argument {value!r} for '{name}' does not match "
                f"{annotation_args[0]!r}")

    scalar_values = {}
    for name, param in signature.parameters.items():
        value = arguments.get(name, inspect.Parameter.empty)
        if value is inspect.Parameter.empty:
            value = param.default
        if value is not inspect.Parameter.empty and not isinstance(value, WiringPort):
            scalar_values[name] = value
    _apply_resolvers(scope, resolvers, scalar_values)

    resolved = {}
    for name, param in signature.parameters.items():
        if param.default is not AUTO_RESOLVE or name in arguments:
            continue
        args = typing.get_args(param.annotation)
        if typing.get_origin(param.annotation) is not type or not args:
            raise WiringError(
                f"AUTO_RESOLVE parameter '{name}' needs a type[...] annotation")
        # A deferred type argument materialises after the resolvers (RFC 0033).
        value = _materialise_type_carrier(scope, args[0])
        if value is None:
            raise WiringError(
                f"AUTO_RESOLVE could not resolve '{name}' ({args[0]!r}) from the wired arguments")
        resolved[name] = value
    scalar_values.update(resolved)
    if requires is not None:
        verdict = _run_requires(requires, scope.bindings, scalar_values)
        if verdict is not True:
            reason = verdict if isinstance(verdict, str) else "requirements not met"
            raise RequirementsNotMetWiringError(
                f"graph requirements not met: {reason}")
    if declared_port_types is not None:
        for name, param in signature.parameters.items():
            if isinstance(arguments.get(name), WiringPort) and isinstance(
                    param.annotation, (_GenericTsExpr, _TypeVarSentinel)):
                declared = scope.resolve_ts(_pattern_of(param.annotation))
                if declared is not None:
                    declared_port_types[name] = declared
    return resolved

class _Component:
    """Python signature adapter for the C++ component wiring primitive."""

    def __init__(self, fn, recordable_id=None, *, resolvers=None, label=None,
                 deprecated=False):
        self.fn = getattr(fn, "fn", fn)
        self.__name__ = fn.__name__
        self.recordable_id = recordable_id or fn.__name__
        self._graph = _GraphFn(
            self.fn, resolvers=resolvers, label=label, deprecated=deprecated)
        self._signature = inspect.signature(self.fn, eval_str=True)
        self._params = list(self._signature.parameters.values())
        # eval_node/introspection must see the USER signature, not __call__'s.
        self.__signature__ = self._signature

    @staticmethod
    def _is_ts(param, value):
        return isinstance(value, WiringPort) or isinstance(
            param.annotation, (_TsExpr, _GenericTsExpr, _TypeVarSentinel))

    def __call__(self, *args, **kwargs):
        bound = self._signature.bind(*args, **kwargs)
        call_args = dict(bound.arguments)
        input_names = []
        input_ports = []
        for param in self._params:
            key = param.name
            if key not in call_args or not self._is_ts(param, call_args[key]):
                continue
            input_names.append(key)
            input_ports.append(_unwrap(call_args[key]))

        def compose(wrapped_ports):
            for key, port in zip(input_names, wrapped_ports):
                call_args[key] = WiringPort(port)
            out = self._graph(**call_args)
            return None if out is None else _unwrap(out)

        out = _hgraph.component(
            _current_wiring(), self.recordable_id, input_names, input_ports, compose)
        return None if out is None else WiringPort(out)


def component(fn=None, *, recordable_id=None, resolvers=None, label=None,
              deprecated=False):
    """Decorate a graph as a record/replay-aware component boundary.

    A component still composes native nodes, but its boundary gives record and
    replay tooling a stable identity.

    :param fn: Callable to decorate. Omit it when configuring the decorator.
    :param recordable_id: Stable record/replay identifier. The callable name is
        used when this is omitted.
    :param resolvers: Mapping of type variables to wiring-time resolver
        callables.
    :param label: Diagnostic label used in the wired graph.
    :param deprecated: ``True`` or a message string to emit a deprecation
        warning when the component is wired.
    :return: A component decorator or the decorated component.
    """
    if fn is None:
        return lambda f: _Component(
            f, recordable_id, resolvers=resolvers, label=label,
            deprecated=deprecated)
    return _Component(
        fn, recordable_id, resolvers=resolvers, label=label,
        deprecated=deprecated)

class _GraphFn:
    """The @graph decorator: a plain composition function. Inside an active
    wiring it inlines (a call is just a call); run_graph/eval_node make it a
    top level."""

    def __init__(self, fn, *, resolvers=None, requires=None, label=None,
                 deprecated=False, signature=None):
        from .._types import AUTO_RESOLVE, default_type_var_of

        self._signature, self._default_type_var = default_type_var_of(
            signature or inspect.signature(fn, eval_str=True))
        self._has_var_group = any(
            parameter.kind in (
                inspect.Parameter.VAR_POSITIONAL,
                inspect.Parameter.VAR_KEYWORD,
            )
            for parameter in self._signature.parameters.values()
        )
        self.fn = (
            _rewrite_variadic_callable(fn, self._signature)
            if self._has_var_group
            else fn
        )
        self._wiring_signature = self._signature
        self.__name__ = fn.__name__
        self.__doc__ = fn.__doc__
        self.__signature__ = self._signature
        self._resolvers = dict(resolvers) if resolvers else None
        self._requires = requires
        self._label = label
        self._deprecated = deprecated
        self._compose_resolves_operator_output = True
        self._wired_fn_cache = {}
        self._wired_fn_cache_generation = _hgraph._registry_generation()
        self._signature_registry_generation = _signature_registry_generation(
            self._signature)
        self._partial_binding_plan = _partial_binding_plan(self._signature)
        self._has_context_parameters = any(
            isinstance(parameter.annotation, _ContextExpr)
            for parameter in self._signature.parameters.values()
        )
        self._needs_auto_resolution = bool(
            self._resolvers
            or self._requires is not None
            or any(
                parameter.default is AUTO_RESOLVE
                or isinstance(parameter.annotation, (_GenericTsExpr, _TypeVarSentinel))
                for parameter in self._signature.parameters.values()
            )
        )
        for param in self._signature.parameters.values():
            if not _is_injectable_annotation(param.annotation):
                continue
            if param.annotation not in _GRAPH_INJECTABLES:
                raise TypeError(
                    f"@graph '{self.__name__}' supports only GlobalState and LOGGER "
                    f"injectables; '{param.name}' uses {param.annotation!r}")
            if param.default is not None:
                raise TypeError(
                    f"injectable parameter '{param.name}' of '{self.__name__}' "
                    "must default to None")
        out = self._signature.return_annotation
        if isinstance(out, type):
            from .._types import TimeSeriesSchema

            if issubclass(out, TimeSeriesSchema):
                # hgraph parity: a bare schema class is not a time-series
                # type - the return must be TSB[Schema].
                raise ParseError(
                    f"@graph '{self.__name__}': return type {out.__name__} is a schema class - "
                    f"use TSB[{out.__name__}]")

    @property
    def signature(self):
        from .._signature import WiringNodeType, extract_signature

        return extract_signature(self.fn, WiringNodeType.GRAPH)

    def __getitem__(self, item):
        # One subscript rule for every decorator kind (RFC 0033): named
        # entries (g[TIME_SERIES_TYPE: TS[int]]) pin that variable; bare items
        # fill the DEFAULT[...] variable first, then the remaining variables
        # in order of first appearance. A pinned variable resolves the
        # annotations that name it and pre-fills the type[...] parameters
        # that carry it.
        from .._types import AUTO_RESOLVE, _TypeVarSentinel
        import typing

        resolved_names = _pin_type_arguments(
            _signature_type_variables(self._signature.parameters.values(),
                                      self._signature.return_annotation),
            item, default_var=self._default_type_var, owner=self.__name__)

        def resolve(annotation):
            if isinstance(annotation, (_TypeVarSentinel, typing.TypeVar)):
                return resolved_names.get(_type_var_name(annotation), annotation)
            return annotation

        pinned = {}
        for name, param in self._signature.parameters.items():
            if typing.get_origin(param.annotation) is type and (
                    param.default is AUTO_RESOLVE
                    or isinstance(param.default, (_TypeVarSentinel, typing.TypeVar))):
                type_args = typing.get_args(param.annotation)
                sentinel = type_args[0] if type_args else None
                if isinstance(sentinel, (_TypeVarSentinel, typing.TypeVar)) \
                        and _type_var_name(sentinel) in resolved_names:
                    # The body sees the pin as it would see the materialised
                    # value (``Size[n]`` is a plain int; the body gets the
                    # object with ``.SIZE`` either way).
                    pinned[name] = _carrier_to_python(resolved_names[_type_var_name(sentinel)])
            elif isinstance(param.default, (_TypeVarSentinel, typing.TypeVar)) \
                    and _type_var_name(param.default) in resolved_names:
                pinned[name] = resolved_names[_type_var_name(param.default)]
        import functools

        wrapper = functools.partial(self, **pinned)
        wrapper.__name__ = self.__name__
        parameters = [
            param.replace(annotation=resolve(param.annotation))
            for param in self._signature.parameters.values()
        ]
        return_annotation = resolve(self._signature.return_annotation)
        wrapper.__signature__ = self._signature.replace(parameters=parameters,
                                                       return_annotation=return_annotation)
        return wrapper

    def _with_resolution(self, bindings):
        """Return a call-local graph seeded with the overload registry's
        resolved type variables (the _PyNode contract): AUTO_RESOLVE
        parameters whose sentinel is fixed only by the requested output —
        e.g. ``replay[TS[int]]`` — read the dispatch bindings instead of
        starting a second, incomplete resolution pass."""
        import copy

        resolved = copy.copy(self)
        resolved._seed_bindings = dict(bindings)
        resolved._wired_fn_cache = {}
        return resolved

    def __call__(self, *args, **kwargs):
        with _graph_scope(_current_wiring(), self._label or self.__name__):
            return self._call(*args, **kwargs)

    def _call(self, *args, **kwargs):
        _ensure_current_signature(self)
        _warn_deprecated(self.__name__, self._deprecated)
        bound = _bind_partial(
            self._signature, self._partial_binding_plan, args, kwargs)
        context_scope = (
            _hgraph.ResolutionScope() if self._has_context_parameters else None
        )
        for param in self._signature.parameters.values():
            if param.annotation in _GRAPH_INJECTABLES:
                if param.name in bound.arguments:
                    raise TypeError(
                        f"{self.__name__}: injectable '{param.name}' cannot be supplied")
                if param.annotation is GlobalState:
                    bound.arguments[param.name] = _active_global_state()
                else:
                    logger = _active_global_state().get(_GRAPH_LOGGER_KEY)
                    bound.arguments[param.name] = (
                        logger if logger is not None else logging.getLogger("hgraph"))
            value = bound.arguments.get(param.name)
            if isinstance(param.annotation, _ContextExpr):
                requirement = value if param.name in bound.arguments else param.default
                if isinstance(requirement, WiringPort):
                    continue
                from .._types import _Required, _pattern_of

                name = None
                required = False
                if isinstance(requirement, _Required):
                    required, name = True, requirement.name
                elif isinstance(requirement, str):
                    name = requirement
                resolved = _resolve_context(
                    param.annotation, name, context_scope)
                if resolved is not None:
                    bound.arguments[param.name] = resolved
                    continue
                if required:
                    where = f" with name {name}" if name else ""
                    raise WiringError(
                        f"no context published for '{param.name}'{where} of '{self.__name__}'")
                resolved_type = getattr(param.annotation.ts, "handle", None)
                if resolved_type is None:
                    resolved_type = context_scope.resolve_ts(
                        _pattern_of(param.annotation.ts))
                bound.arguments[param.name] = (
                    wire(
                        "nothing",
                        output_type=_TsExpr(
                            resolved_type, f"resolved[{param.annotation.ts!r}]"),
                    )
                    if resolved_type is not None else None
                )
                continue
            if (param.kind in (inspect.Parameter.VAR_POSITIONAL,
                               inspect.Parameter.VAR_KEYWORD) and
                    _is_time_series_annotation(param.annotation)):
                value = bound.arguments.get(
                    param.name,
                    () if param.kind is inspect.Parameter.VAR_POSITIONAL else {},
                )
                def lift_variadic(item):
                    return item if item is None or isinstance(item, WiringPort) \
                        else wire("const", item)

                if param.kind is inspect.Parameter.VAR_POSITIONAL:
                    entries = tuple(lift_variadic(item) for item in value)
                    if entries:
                        raw_entries = [_unwrap(item) for item in entries]
                        if _annotation_ts_kind(param.annotation) == _hgraph.TS_KIND_TSB:
                            packed = _hgraph.bundle_port(
                                raw_entries, [False] * len(raw_entries))
                        else:
                            packed = _hgraph.tsl_port(raw_entries)
                        bound.arguments[param.name] = WiringPort(packed)
                else:
                    entries = {
                        key: lift_variadic(item) for key, item in value.items()
                    }
                    annotation_kind = _annotation_ts_kind(param.annotation)
                    if annotation_kind == _hgraph.TS_KIND_TSB:
                        if isinstance(param.annotation, _TsExpr):
                            packed = param.annotation.from_ts(**entries)
                        else:
                            raw_entries = {
                                key: _unwrap(item) for key, item in entries.items()
                            }
                            tsb_type = _hgraph.un_named_tsb_type(
                                [(key, item.ts_type) for key, item in raw_entries.items()]
                            )
                            packed = WiringPort(
                                _hgraph.tsb_port(tsb_type, raw_entries)
                            )
                        bound.arguments[param.name] = packed
                    elif entries:
                        if annotation_kind == _hgraph.TS_KIND_TSD:
                            packed = wire(
                                "combine_tsd",
                                tuple(entries),
                                *entries.values(),
                                __strict__=False,
                            )
                        else:
                            raw_entries = {
                                key: _unwrap(item) for key, item in entries.items()
                            }
                            tsb_type = _hgraph.un_named_tsb_type(
                                [(key, item.ts_type) for key, item in raw_entries.items()]
                            )
                            packed = WiringPort(
                                _hgraph.tsb_port(tsb_type, raw_entries)
                            )
                        bound.arguments[param.name] = packed
                continue
            if (param.name in bound.arguments and value is not None
                    and not isinstance(value, WiringPort)
                    and _is_time_series_annotation(param.annotation)):
                bound.arguments[param.name] = _lift_time_series_argument(
                    value, param.annotation)
        declared_port_types = {}
        if self._needs_auto_resolution:
            bound.arguments.update(_graph_auto_resolve(
                self._signature, bound.arguments, self._resolvers, self._requires,
                getattr(self, "_seed_bindings", None),
                declared_port_types=declared_port_types))
        # A graph parameter is a declared port view, just like native Port<T>.
        # Resolve it once while wiring so the declaration travels with the
        # edge (manifests, nested bindings). It does not change what a
        # consumer observes: a SIGNAL or ordinary input dereferences a REF
        # either way (TS-18); only a REF-declared input observes designations.
        # The view does not convert, so a port the declaration does not accept
        # is refused here, by the rule a node's inputs use (#2472).
        binding_scope = _hgraph.ResolutionScope()
        for name, param in self._signature.parameters.items():
            value = bound.arguments.get(name)
            if (isinstance(value, WiringPort)
                    and _is_time_series_annotation(param.annotation)):
                _check_graph_port_binding(
                    self.__name__, name, param.annotation, value, binding_scope)
            declared = (param.annotation.handle if isinstance(param.annotation, _TsExpr)
                        else declared_port_types.get(name))
            if (isinstance(value, WiringPort) and declared is not None
                    and param.annotation is not SIGNAL
                    and _hgraph.contains_ref(_unwrap(value).ts_type)):
                bound.arguments[name] = WiringPort(_hgraph.value_port(
                    _current_wiring(), _unwrap(value), declared))
        result = (
            self.fn(**bound.arguments)
            if self._has_var_group
            else self.fn(*bound.args, **bound.kwargs)
        )
        if isinstance(result, dict) and result and all(isinstance(v, WiringPort) for v in result.values()):
            # hgraph parity: a dict literal of ports returned from a @graph
            # coerces to its annotated TSB output (a structural bundle when
            # the annotation is generic/absent).
            annotation = self._signature.return_annotation
            if isinstance(annotation, _TsExpr) and annotation.handle.is_tsb:
                result = annotation.from_ts(**result)
            else:
                fields = [(k, _unwrap(v).ts_type) for k, v in result.items()]
                tsb_type = _hgraph.un_named_tsb_type(fields)
                result = WiringPort(
                    _hgraph.tsb_port(tsb_type, {k: _unwrap(v) for k, v in result.items()}))
        elif (result is not None and not isinstance(result, WiringPort)
                and _is_time_series_annotation(self._signature.return_annotation)):
            # hgraph parity: a plain value returned from a @graph with a
            # time-series return annotation lifts to const of that type.
            result = _lift_time_series_argument(
                result, self._signature.return_annotation)
        # Every return path funnels here so the declared output is enforced
        # once, after the coercions above have had their say (issue #811).
        if isinstance(result, WiringPort):
            _check_declared_output(
                self._signature.return_annotation, _unwrap(result), self.__name__)
        elif result is None:
            _check_returns_an_output(self._signature.return_annotation, self.__name__)
        return result


def graph(fn=None, overloads=None, resolvers=None, requires=None, label=None,
          deprecated=False):
    """Decorate a Python callable that composes an hgraph graph.

    The callable runs at wiring time and must return a wiring port (or
    ``None`` for a sink graph). It does not become a Python execution engine;
    the resulting graph is evaluated by the native runtime.

    :param fn: Callable to decorate. Omit it when configuring the decorator.
    :param overloads: Operator contract whose overload set should include this
        graph.
    :param resolvers: Mapping of type variables to wiring-time resolver
        callables.
    :param requires: Wiring-time predicate selecting this overload. Return
        ``True`` to accept it, or ``False``/a message string to reject it.
    :param label: Diagnostic label used in the wired graph.
    :param deprecated: ``True`` or a message string to emit a deprecation
        warning when the graph is wired.
    :return: A graph decorator or the decorated graph.
    """
    def _make(f):
        wrapped = _GraphFn(
            f, resolvers=resolvers, requires=requires, label=label,
            deprecated=deprecated)
        if overloads is not None:
            _register_overload(overloads, wrapped, requires)
        return wrapped

    if fn is None:
        return _make
    return _make(fn)
