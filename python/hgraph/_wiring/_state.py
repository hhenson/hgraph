"""GlobalState/GlobalContext and record/replay configuration."""
import enum as _enum
import threading

import _hgraph

from ._sentinels import REMOVE, Removed, _SetDelta

_global_state_local = threading.local()


def _active_global_state():
    """The GlobalState selected by the innermost active scope.

    The thread-local exists ONLY between ``GlobalContext.__enter__`` and its
    paired ``__exit__``.  Nothing else may create it: an accessor that
    lazily installed one made its own side effect the lifecycle, so the state
    outlived every wiring that used it and was still there at interpreter exit
    (issue #505).
    """
    if getattr(_global_state_local, "runtime_active", False):
        raise RuntimeError(
            "the GlobalState is wiring-only during graph execution; "
            "declare a GlobalState injectable on the graph or node instead"
        )
    state = getattr(_global_state_local, "state", None)
    if state is None:
        raise RuntimeError(
            "no active GlobalState. Declare it as an injectable on the graph "
            "or node that needs it -- `def my_graph(..., state: GlobalState = None)` "
            "-- which binds the state the runtime is actually using. "
            "`with GlobalState():` selects a seed around wiring and is a "
            "compatibility surface that is removed in 1.0."
        )
    return state


def _active_state_handle(global_state=None):
    """The native handle of a state: what the bridge takes as its argument.

    A ``GlobalState`` wraps one. The state of a running node, and of a
    ``spawn_`` worker being composed, is one itself.
    """
    state = global_state if global_state is not None else _active_global_state()
    return state._impl if isinstance(state, GlobalState) else state


def _with_worker_wiring_state(state, callback, *args):
    """Bind graph injectables to a callback-scoped native worker seed."""
    previous = getattr(_global_state_local, "state", None)
    _global_state_local.state = state
    try:
        return callback(*args)
    finally:
        if previous is None:
            del _global_state_local.state
        else:
            _global_state_local.state = previous


_GLOBAL_MISSING = object()
_GRAPH_LOGGER_KEY = "__hgraph_graph_logger__"
_GRAPH_LOGGER_FORMATTER_KEY = "__hgraph_graph_logger_formatter__"
_RECORDER_API_KEY = "__recorder_api__"
_RECORDER_LABEL_KEY = "__recorder_api__label__"
_LEGACY_DATA_FRAME_RECORD_REPLAY = ":data_frame:__data_frame_record_replay__"


def utc_now():
    """Return the current UTC time as a naive datetime (hgraph parity:
    naive tzinfo-free datetimes throughout)."""
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(tzinfo=None)


def get_recorded_value(key="out", recordable_id=None):
    """hgraph's in-memory recording accessor.

    With a ``recordable_id`` this returns the timestamped recording
    ``[(engine_time, value), ...]`` under the ``:memory:<id>.<key>`` scheme
    (upstream parity). Without one it first tries upstream's default id
    (``nodes.record``) and then falls back to the plain ``key`` — NB the
    plain-key form is this runtime's cycle-aligned harness recording (bare
    values, no timestamps); record with ``recordable_id=`` for the
    timestamped shape. A dictionary records a retained, wholly invalid child
    as ``INVALID_CHILD`` and an erased key as ``REMOVE``."""
    state = _active_global_state()
    if recordable_id is not None:
        return state[f":memory:{recordable_id}.{key}"]
    default_key = f":memory:nodes.record.{key}"
    if default_key in state:
        return state[default_key]
    return state[key]


def set_recorder_api(recorder):
    """Store the process-specific recorder API in the active graph state."""
    _active_global_state()[_RECORDER_API_KEY] = recorder


def get_recorder_api():
    """Return the recorder API selected for the active graph state."""
    return _active_global_state()[_RECORDER_API_KEY]


def set_recording_label(label):
    _active_global_state()[_RECORDER_LABEL_KEY] = label


def get_recording_label():
    return _active_global_state()[_RECORDER_LABEL_KEY]


class _RecordingMarker(_enum.Enum):
    INVALID_CHILD = "INVALID_CHILD"

    def __repr__(self):
        return self.name


# A live dictionary member with an invalid child in a timestamped memory recording.
INVALID_CHILD = _RecordingMarker.INVALID_CHILD


def _friendly_recording_delta(delta, invalid_children=(), invalid_paths=()):
    if isinstance(delta, dict) and set(delta) in (
            {"removed", "modified"}, {"removed", "modified", "removed_strict"}):
        compact = dict(delta["modified"])
        compact.update((key, REMOVE) for key in delta["removed"])
        compact.update((key, REMOVE) for key in delta.get("removed_strict", ()))
        compact.update((key, INVALID_CHILD) for key in invalid_children or ())
        for path in invalid_paths or ():
            node = compact
            for part in path[:-1]:
                node = node.setdefault(part, {})
            node[path[-1]] = INVALID_CHILD
        return compact
    if isinstance(delta, dict) and set(delta) == {"added", "removed"}:
        return _SetDelta(
            tuple(delta["added"]) + tuple(Removed(value) for value in delta["removed"]))
    return delta


def _recording_without_markers(delta, shape, path, invalid_children, invalid_paths):
    if shape is None or not isinstance(delta, dict):
        return delta
    result = delta
    for key, child in delta.items():
        if child is INVALID_CHILD:
            if isinstance(shape, dict) and key not in shape:
                raise KeyError(key)
            if result is delta:
                result = delta.copy()
            del result[key]
            if path:
                invalid_paths.append((*path, key))
            else:
                invalid_children.add(key)
        elif isinstance(child, dict):
            child_shape = shape[0] if isinstance(shape, tuple) else shape.get(key)
            nested = _recording_without_markers(child, child_shape, (*path, key), invalid_children, invalid_paths)
            if nested is not child:
                if result is delta:
                    result = delta.copy()
                result[key] = nested
    return result


class _MemoryRecording(list):
    """Python compatibility view over a typed C++ in-memory recording."""

    def __init__(self, owner, key, entries):
        self._owner = owner
        self._key = key
        super().__init__((entry[0], _friendly_recording_delta(*entry[1:])) for entry in entries)

    def __setitem__(self, index, value):
        if isinstance(index, slice):
            raise TypeError("slice replacement is not supported for memory recordings")
        if index < 0:
            index += len(self)
        if index < 0 or index >= len(self):
            raise IndexError("memory recording assignment index out of range")
        when, delta = value
        invalid_children = set()
        invalid_paths = []
        shape = self._owner._impl._memory_recording_member_shape(self._key)
        written = _recording_without_markers(delta, shape, (), invalid_children, invalid_paths)
        self._owner._impl._set_memory_recording_entry(
            self._key, index, when, written, invalid_children, invalid_paths)
        super().__setitem__(index, value)


class GlobalState:
    """Graph-scoped configuration copied into and back from native execution.

    Use ``GlobalContext`` (or this object as a context manager) to select the
    state while wiring and running a graph. Inside a node callback, declare a
    ``GlobalState`` injectable instead of calling ``_active_global_state()``.
    """

    def __init__(self, **kwargs):
        self._impl = _hgraph._GlobalState()
        self._compat_context = None
        for key, value in kwargs.items():
            self[key] = value

    def __len__(self):
        return len(self._impl)

    def __contains__(self, key):
        return key in self._impl

    def __getitem__(self, key):
        value = self._impl[key]
        return _MemoryRecording(self, key, value) if key.startswith(":memory:") else value

    def __setitem__(self, key, value):
        self._impl[key] = value

    def __delitem__(self, key):
        del self._impl[key]

    def get(self, key, default=None):
        if key not in self:
            return default
        return self[key]

    def keys(self):
        return self._impl.keys()

    def items(self):
        # dict-parity (theme-C ruling 2026-08-01): reset/set_instance are
        # deliberately NOT provided.
        return [(key, self[key]) for key in self.keys()]

    def values(self):
        return [self[key] for key in self.keys()]

    def __iter__(self):
        return iter(self.keys())

    def __bool__(self):
        return bool(len(self))

    def setdefault(self, key, default=None):
        if key in self:
            return self[key]
        self[key] = default
        return default

    def pop(self, key, default=_GLOBAL_MISSING):
        if key in self:
            value = self[key]
            del self[key]
            return value
        if default is _GLOBAL_MISSING:
            raise KeyError(key)
        return default

    @staticmethod
    def has_instance():
        return getattr(_global_state_local, "state", None) is not None

    @staticmethod
    def instance():
        """The active GlobalState. **Compatibility surface, removed in 1.0.**

        hgraph's own code must not call this -- it takes the state from the
        active scope (``_active_global_state``) or from a declared injectable.
        """
        return _active_global_state()

    def __enter__(self):
        if self._compat_context is not None:
            raise RuntimeError("GlobalState is already active")
        self._compat_context = GlobalContext(self)
        return self._compat_context.__enter__()

    def __exit__(self, exc_type, exc_value, traceback):
        context, self._compat_context = self._compat_context, None
        return context.__exit__(exc_type, exc_value, traceback)


class GlobalContext:
    """Select one GlobalState seed for graph wiring and result copy-back.

    Contexts cannot be nested. Entering returns the selected ``GlobalState``.
    """

    def __init__(self, state=None):
        # NOT _active_global_state(): a context with no explicit state selects a
        # NEW one.  Reading the ambient here would prime the thread-local before
        # __enter__ samples _previous, so __exit__ would take the restore branch
        # and leave the state behind -- the context could never clean up after
        # itself, which is how the thread-local came to outlive wiring.
        self.state = state if state is not None else GlobalState()
        if not isinstance(self.state, GlobalState):
            raise TypeError("GlobalContext state must be a GlobalState")
        self._previous = None
        self._entered = False

    def __enter__(self):
        if self._entered or getattr(_global_state_local, "context_active", False):
            raise RuntimeError("GlobalContext does not support nested activation")
        self._previous = getattr(_global_state_local, "state", None)
        _global_state_local.state = self.state
        _global_state_local.context_active = True
        self._entered = True
        return self.state

    def __exit__(self, exc_type, exc_value, traceback):
        if self._entered:
            _global_state_local.context_active = False
            if self._previous is None:
                del _global_state_local.state
            else:
                _global_state_local.state = self._previous
            self._previous = None
            self._entered = False
        return False


class _global_state_scope:
    """Scope guard: guarantee a GlobalState for the duration of a block.

    Entering selects the caller's state when a scope is already active, and
    otherwise opens one for exactly this block and closes it afterwards -- so
    the thread-local never outlives what needed it.

    A caller who wants the state to survive (to read recordings back, say)
    holds the scope themselves with ``with GlobalState():``; this guard then
    defers to it and leaves it alone.  Used by the runner around wiring, and
    by the adaptor stores whose ``with`` blocks publish themselves into the
    state for the wiring inside them to find.
    """

    __slots__ = ("_context",)

    def __enter__(self):
        if getattr(_global_state_local, "state", None) is not None:
            self._context = None          # a caller's scope is already active
        else:
            self._context = GlobalContext()
            self._context.__enter__()
        return _active_global_state()

    def __exit__(self, exc_type, exc_value, traceback):
        context, self._context = self._context, None
        if context is not None:
            context.__exit__(exc_type, exc_value, traceback)
        return False


class _published_in_global_state:
    """Mixin for a ``with`` block that publishes itself into the GlobalState.

    Four adaptor stores share one protocol, and it is fiddly enough in the
    corners -- restoring a shadowed entry, closing only a scope this block
    opened, holding both on the error path -- that four copies of it is four
    places for those corners to drift apart.

    A subclass supplies ``_STATE_KEY`` and may override ``_publish`` /
    ``_unpublish`` when it has more to do than store itself under that key.
    """

    _MISSING = object()

    def _publish(self, state):
        state[self._STATE_KEY] = self

    def _unpublish(self, state):
        if self._previous is self._MISSING:
            state.pop(self._STATE_KEY, None)
        else:
            state[self._STATE_KEY] = self._previous

    def __enter__(self):
        # The block publishes into the GlobalState for the wiring inside it to
        # find, so it needs a state to publish into: open one when the caller
        # has not, and close it in __exit__ -- the state must not outlive the
        # `with` that needed it.
        self._state_scope = _global_state_scope()
        state = self._state_scope.__enter__()
        try:
            self._previous = state.get(self._STATE_KEY, self._MISSING)
            self._publish(state)
        except BaseException:
            self._state_scope.__exit__(None, None, None)
            self._state_scope = None
            raise
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            self._unpublish(_active_global_state())
            self._previous = self._MISSING
        finally:
            scope, self._state_scope = getattr(self, "_state_scope", None), None
            if scope is not None:
                scope.__exit__(exc_type, exc_value, traceback)
        return False


def _enter_runtime():
    if getattr(_global_state_local, "runtime_active", False):
        raise RuntimeError("a runtime GlobalState is already active on this thread")
    _global_state_local.runtime_active = True


def _is_runtime_active():
    return getattr(_global_state_local, "runtime_active", False)


def _exit_runtime():
    if getattr(_global_state_local, "runtime_active", False):
        del _global_state_local.runtime_active


# Legacy model names accepted through the RFC 0025 deprecation window; the
# stored configuration and the python mirror always carry the backend id.
_LEGACY_BACKENDS = {
    "InMemory": "memory",
    "InMemoryDense": "testing",
    "DataFrame": "hgraph.persistence.frame",
}


def _ensure_backend_extension(model):
    """Load the distribution serving an extension backend id.

    Selecting a backend is the extension LOAD POINT (RFC 0025), whether the
    selection is the graph-level configuration or a per-call ``model=``
    argument: importing the extension registers its overloads with the shared
    runtime. Returns the normalized backend id.
    """
    # The 0.5 data-frame adaptor exported a private-looking model sentinel
    # which became part of the user surface. Keep accepting it while the C++
    # runtime has one canonical backend id per implementation (RFC 0025).
    from .._deprecation import warn_deprecated_compat_name

    if model == _LEGACY_DATA_FRAME_RECORD_REPLAY:
        warn_deprecated_compat_name(
            "the DATA_FRAME_RECORD_REPLAY record/replay model",
            "the backend id hgraph_persistence.FRAME_BACKEND",
            stacklevel=4,
        )
        backend = _hgraph.DATA_FRAME
    else:
        backend = model
    if backend in _LEGACY_BACKENDS:
        # A silent translation is not a deprecation: these were described as
        # living in a deprecation window while emitting nothing at all.
        warn_deprecated_compat_name(
            f"the {backend!r} record/replay model",
            f"the backend id {_LEGACY_BACKENDS[backend]!r}",
            stacklevel=4,
        )
    backend = _LEGACY_BACKENDS.get(backend, backend)
    if isinstance(backend, str) and backend.startswith("hgraph.persistence."):
        try:
            import hgraph_persistence  # noqa: F401
        except ModuleNotFoundError as error:
            if error.name != "hgraph_persistence":
                raise
            raise ModuleNotFoundError(
                f"record/replay backend {backend!r} is provided by the optional "
                "'hgraph-persistence' distribution; install it with "
                "`pip install hgraph-persistence`",
                name="hgraph_persistence",
            ) from error
    return backend


def set_record_replay_config(model):
    backend = _ensure_backend_extension(model)
    if backend.startswith("hgraph.persistence."):
        # Graph-level selection also starts a new recording session (a fresh
        # native store unless a user-owned python compat store is active).
        import hgraph_persistence

        hgraph_persistence.start_recording_session(_active_global_state())
    _hgraph._set_record_replay_config(_active_global_state()._impl, backend)
    # python-readable mirror (backend-gated python overloads read it in their
    # requires= predicates; the C++ config has no python getter)
    _active_global_state()["__record_replay_model__"] = backend


def set_pooled_compound_scalar_storage(enabled=True):
    """Select shared-arena storage for eligible polymorphic compound scalars.

    The option is captured when the current graph is wired. It is disabled by
    default and does not alter graphs wired from another ``GlobalState``. The
    arena is process-wide; no storage owner or cache is added to the root graph.
    """
    _hgraph._set_pooled_compound_scalar_storage(
        _active_global_state()._impl, bool(enabled))


def set_as_of(dt):
    value = dt
    _hgraph._set_as_of(_active_global_state()._impl, value)
    # python-readable mirror (the data-frame record/replay model reads it
    # at wiring/replay time; the C++ config has no python getter)
    _active_global_state()["__as_of__"] = value


def set_time_zone_provider():
    """Install the configured immutable C++ TZDB provider for this graph seed."""
    _hgraph._set_time_zone_provider(_active_global_state()._impl)


def set_table_schema_date_key(key):
    _hgraph._set_table_schema_date_key(_active_global_state()._impl, key)


def set_table_schema_as_of_key(key):
    _hgraph._set_table_schema_as_of_key(_active_global_state()._impl, key)


def evaluate_const(name, args=(), kwargs=None, output_type=None):
    # A type argument arrives as the type it names, exactly as when wiring
    # (RFC 0033 role-directed arrival): a TS[...] expression or a class.
    from ._core import _apply_type_argument_roles, _unwrap

    args, kwargs = _apply_type_argument_roles(name, tuple(args), dict(kwargs or {}))
    args = tuple(_unwrap(value) for value in args)
    kwargs = {key: _unwrap(value) for key, value in kwargs.items()}
    return _hgraph._evaluate_const(_active_state_handle(), name, args, kwargs, output_type)

class RecordReplayEnum(_enum.IntFlag):
    """Record/replay modes, combinable as flags.

    RECORD
        Record the recordable components when this is set.
    REPLAY
        Replay the inputs. If RECORD is also set, move to RECORD after replay.
    COMPARE
        Replay the inputs, comparing the outputs as a form of back-testing.
    REPLAY_OUTPUT
        Replay the outputs until the last is replayed, then continue computing.
    RESET
        Ignore the current state and re-record the results.
    RECOVER
        Recover graph state from the first recording prior to the start time,
        then continue computing.

    A real ``IntFlag`` rather than a bag of ints, because the surface audit
    compares the ``repr()`` of every default: a plain class of constants reprs
    as ``1`` where the released enum reprs as ``<RecordReplayEnum.RECORD: 1>``.
    Members take their values from the native ``MODE_*`` constants so the two
    cannot drift.
    """

    NONE = _hgraph.MODE_NONE
    RECORD = _hgraph.MODE_RECORD
    REPLAY = _hgraph.MODE_REPLAY
    COMPARE = _hgraph.MODE_COMPARE
    REPLAY_OUTPUT = _hgraph.MODE_REPLAY_OUTPUT
    RESET = _hgraph.MODE_RESET
    RECOVER = _hgraph.MODE_RECOVER


#: Legacy internal spelling; the enum is the one name to use.
_RecordReplayModes = RecordReplayEnum


class record_replay_scope:
    """Context manager: pushes a record/replay mode scope for the wiring
    within (the C++ RAII scope)."""

    def __init__(self, mode, recordable_id=""):
        self._mode, self._id = mode, recordable_id
        self._scope = None

    def __enter__(self):
        self._scope = _hgraph.record_replay_scope(self._mode, self._id)
        return self

    def __exit__(self, *exc):
        del self._scope
        self._scope = None
        return False

class RecordReplayContext(record_replay_scope):
    """hgraph parity: the upstream name for the mode scope context manager
    (``with RecordReplayContext(mode=RecordReplayEnum.RECORD): ...``).

    The default is RECORD, matching released hgraph. It used to default to
    NONE, so ``with RecordReplayContext():`` recorded upstream and silently
    recorded nothing here (issue #816).
    """

    def __init__(self, mode: RecordReplayEnum = RecordReplayEnum.RECORD, recordable_id: str = None):
        # The native scope takes a string; the released signature defaults the
        # id to None, and that default is part of the surface being matched.
        super().__init__(mode, "" if recordable_id is None else recordable_id)
        self._recordable_id = recordable_id

    @property
    def mode(self) -> RecordReplayEnum:
        return RecordReplayEnum(self._mode)

    @property
    def recordable_id(self) -> str:
        return self._recordable_id

    @staticmethod
    def instance() -> "RecordReplayContext":
        """The ambient context. Never ``None`` -- with nothing pushed this
        returns a fresh NONE-mode context, which is the released contract
        (``DebugContext.instance()`` deliberately differs and *does* return
        ``None``).

        The state is read from the native scope stack rather than a second
        Python one, so it also reflects pushes made by ``record_replay_scope``
        and by native callers. The one thing that costs: an explicitly pushed
        NONE-mode scope with an empty id is indistinguishable from no scope at
        all, and reports the released empty-stack id. Mode -- the thing
        callers branch on -- is NONE either way.
        """
        mode, recordable_id = _hgraph.current_record_replay_mode()
        if not mode and not recordable_id:
            return RecordReplayContext(mode=RecordReplayEnum.NONE, recordable_id="No Context")
        return RecordReplayContext(mode=RecordReplayEnum(mode), recordable_id=recordable_id)


def set_record_replay_model(model):
    """hgraph parity alias for set_record_replay_config (deprecated)."""
    from .._deprecation import warn_deprecated_compat_name

    warn_deprecated_compat_name(
        "hgraph.set_record_replay_model", "hgraph.set_record_replay_config"
    )
    set_record_replay_config(model)

def comparison_summary(fq_key):
    """(compared, mismatches) from a Compare run's ``fq.__compare__``."""
    return _hgraph._comparison_summary(_active_global_state()._impl, fq_key)
