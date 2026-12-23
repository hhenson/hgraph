"""hgraph - the hgraph API over the C++ runtime.

Mirrors the Python hgraph package surface: TS/TSS/TSD/TSL/TSB types, the
@graph decorator, run_graph, eval_node, and each public operator family as a
module-level function (via PEP 562 - `from hgraph import add_, const,
filter_, ...` resolve through the C++ operator registry). Separately
registered implementation kernels remain available only to internal wiring.

Agreed divergences from Python hgraph are recorded in
docs/source/developer_guide/parity_matrix.rst (e.g. REF is value-only)."""
import _hgraph
from typing import TYPE_CHECKING

from ._operator_groups import OPERATOR_OVERRIDE_NAMES as _OPERATOR_OVERRIDE_NAMES
from ._types import Series, Shared
from ._types import resolve_type_alias
from ._types import (TS, TSS, TSD, TSL, TSB, Size, TimeSeriesSchema, CONTEXT, REQUIRED, SCALAR, SCALAR_1, SCALAR_2, TSW, KeyValue, AUTO_RESOLVE, with_signature,
                     KEYABLE_SCALAR, TIME_SERIES_TYPE, TIME_SERIES_TYPE_1, TIME_SERIES_TYPE_2, OUT, SIZE,
                     NUMBER, NUMBER_2,
                     DEFAULT, REF, K, V, SCHEMA, TS_SCHEMA,
                     SIGNAL, WINDOW_SIZE, WINDOW_SIZE_MIN, WindowSize, Array, ts_schema, ENUM)
from ._compat import (CmpResult, DivideByZero,
                      exception_time_series, try_except,
                      TryExceptResult, TryExceptTsdMapResult, NodeError,
                      OperatorWiringNodeClass, BoolResult, CompoundScalar, JSON, TimeSeriesReference,
                      NodeException, accumulate, average,
                      to_json_builder, from_json_builder, register_json_datetime_format,
                      json_depth_limit, set_json_depth_limit,
                      json_list_size_limit, set_json_list_size_limit)
from ._wiring import filter_by
from ._wiring import convert
from ._wiring import collect
from ._wiring import emit
from ._wiring import cast_, downcast_, downcast_ref
from ._wiring import ParseError, IncorrectTypeBinding, RequirementsNotMetWiringError
from ._wiring import evaluate_graph, EvaluationLifeCycleObserver, GraphConfiguration, TSB_OUT, TSD_OUT, TSS_OUT, operator, dispatch, dispatch_
from ._wiring import RecordReplayContext, set_record_replay_model, RECORDABLE_STATE, TS_OUT
from .nodes import pass_through_node
from ._wiring import pass_through, no_key
from ._feature_switch import is_feature_enabled

# The polars-frames compatibility switch (issue #80): when the feature flag
# is set (HGRAPH_POLARS_FRAMES=true or the hgraph_features config file),
# outbound Frame/Series values surface as polars DataFrame/Series instead of
# pyarrow Table/Array. Inbound polars is always accepted (anything exposing
# __arrow_c_stream__). Arrow remains the canonical runtime substrate.
if is_feature_enabled("polars_frames"):
    _hgraph.set_polars_frames(True)
from ._signature import (WiringNodeType, WiringNodeSignature, extract_signature,
                         extract_kwargs)
from ._wiring import _PyNode as WiringNodeClass
from ._wiring import _PyNode as PythonWiringNodeClass  # upstream-parity name kept alongside PR #15's WiringNodeClass
from ._wiring import _GraphFn as GraphWiringNodeClass
from ._wiring import _Generator as PythonGeneratorWiringNodeClass
from ._wiring import GlobalContext, GlobalState, set_pooled_compound_scalar_storage, set_record_replay_config, set_as_of, set_table_schema_date_key, set_table_schema_as_of_key, evaluate_const, utc_now, get_recorded_value, get_recorder_api, get_recording_label, set_recorder_api, set_recording_label, EvaluationClock, TSW_OUT, get_context, equal_lambdas, callable_shape_key
from ._wiring._state import INVALID_CHILD, set_time_zone_provider
from ._wiring import WiringPort, WiringGraphContext, graph, run_graph, eval_node, wire, operator_function, map_, reduce, mesh_, MeshWiringPort, get_mesh, Null, REMOVE, REMOVE_IF_EXISTS, feedback, delayed_binding, switch_, passive, compute_node, sink_node, generator, lift, lower, STATE, SCHEDULER, CLOCK, EvaluationEngineApi, LOGGER, NODE, Node, Traits, DebugContext, component, record_replay_scope, RecordReplayEnum, comparison_summary, push_queue, EvaluationMode, context, WiringError, reference_service, subscription_service, request_reply_service, register_service, service_impl, adaptor, adaptor_impl, service_adaptor, service_adaptor_impl, register_adaptor, from_graph, to_graph, impl_input, impl_output, get_service_inputs, is_realtime, set_service_output

from ._wiring._inspection import WiringDependency, inspect_wiring_dependencies, wiring_extension_state

from ._distributed import dmap_
from ._spawn import bind_, pipeline_, spawn_

MIN_ST = _hgraph.MIN_ST
MIN_TD = _hgraph.MIN_TD
MIN_DT = MIN_ST - MIN_TD   # the engine epoch (hgraph's minimum datetime)
MAX_DT = _hgraph.MAX_DT
MAX_ET = _hgraph.MAX_ET    # the maximum end time (last processable instant)
IN_MEMORY = _hgraph.IN_MEMORY
IN_MEMORY_DENSE = _hgraph.IN_MEMORY_DENSE
DATA_FRAME = _hgraph.DATA_FRAME


def _persistence():
    # Guarded lazy re-export (RFC 0025 checkpoint 4): the frame store lives
    # in the optional hgraph-persistence distribution; the error fires when
    # a durable name is USED, never at hgraph import.
    try:
        import hgraph_persistence
    except ModuleNotFoundError as error:
        if error.name != "hgraph_persistence":
            raise
        raise ModuleNotFoundError(
            "the frame store is provided by the optional 'hgraph-persistence' "
            "distribution; install it with `pip install hgraph-persistence`",
            name="hgraph_persistence",
        ) from error
    return hgraph_persistence


def frame_store_contains(key, global_state=None):
    """Whether the active graph's frame store contains ``key``.

    Deprecated: the frame store belongs to hgraph-persistence (RFC 0025).
    """
    from ._deprecation import warn_moved_to_persistence

    warn_moved_to_persistence(
        "hgraph.frame_store_contains", "hgraph_persistence.frame_store_contains"
    )
    return _persistence().frame_store_contains(key, global_state)


def frame_store_read(key, global_state=None):
    """Load one complete frame from the active graph's frame store.

    Deprecated: the frame store belongs to hgraph-persistence (RFC 0025).
    """
    from ._deprecation import warn_moved_to_persistence

    warn_moved_to_persistence(
        "hgraph.frame_store_read", "hgraph_persistence.frame_store_read"
    )
    return _persistence().frame_store_read(key, global_state)

TimeSeries = _hgraph.TimeSeries
Graph = _hgraph.Graph
_hgraph._set_removed_sentinel(REMOVE)
_hgraph._set_remove_if_exists_sentinel(REMOVE_IF_EXISTS)
_hgraph._set_null_sentinel(Null)
_hgraph._set_requirements_error(RequirementsNotMetWiringError)
from ._wiring import Removed as _Removed, _SetDelta, _simplify_delta
_hgraph._set_removed_class(_Removed)
_hgraph._set_set_delta_class(_SetDelta)
_hgraph._set_delta_shaper(_simplify_delta)
_hgraph._set_cmp_result_enum(CmpResult)
_hgraph._set_divide_by_zero_enum(DivideByZero)

from ._wiring import _Combine as _CombineClass
combine = _CombineClass()

from ._types import (Frame, TABLE, COMPOUND_SCALAR, COMPOUND_SCALAR_1,
                     compound_scalar, register_native_scalar_type,
                     register_python_object_type)
from ._frame import (frame_metadata, has_frame_metadata, without_frame_metadata,
                     with_frame_metadata)
from ._table import (ToTableMode, TableSchema, make_table_schema, table_schema,
                     table_shape, table_shape_from_schema, shape_of_table_type,
                     get_table_schema_date_key, get_table_schema_as_of_key)
_hgraph._set_to_table_mode_enum(ToTableMode)

from ._wiring import Removed

CivilDateTime = _hgraph.CivilDateTime
Period = _hgraph.Period
Tenor = _hgraph.Tenor
ZoneId = _hgraph.ZoneId
ZonedDateTime = _hgraph.ZonedDateTime
ZonedTime = _hgraph.ZonedTime
InstantRange = _hgraph.InstantRange
CivilDateRange = _hgraph.CivilDateRange
InstantRangeSet = _hgraph.InstantRangeSet
CivilDateRangeSet = _hgraph.CivilDateRangeSet
MonthEndPolicy = _hgraph.MonthEndPolicy
AmbiguousTimePolicy = _hgraph.AmbiguousTimePolicy
NonexistentTimePolicy = _hgraph.NonexistentTimePolicy
Boundary = _hgraph.Boundary
from . import temporal

# Compatibility graphs for Python APIs migrated to the optional analytics
# distribution.  Their hgraph_analytics imports are intentionally delayed
# until wiring so importing core hgraph does not acquire an optional runtime
# dependency.
from ._analytics_compat import (
    as_array, center_of_mass_to_alpha, clip, corrcoef, count, cumsum, diff,
    ewma, get_item, np_std, pct_change, quantile, resample, rolling_average,
    span_to_alpha, std, var,
)

_OPERATOR_NAMES = frozenset(
    name for name in _hgraph.operator_names()
    if name not in _OPERATOR_OVERRIDE_NAMES
)
drop_dups = operator_function("dedup")


# Operator CONTRACTS whose implementations live in optional extensions
# (RFC 0025): the import path stays core even before any overload is
# registered; using one without its extension produces the wiring-time
# no-overload diagnostic instead of an import error.
_EXTENSION_OPERATOR_CONTRACTS = frozenset({"replay_const"})


# Durable recording option vocabularies moved to hgraph-persistence at
# RFC 0025 checkpoint 5. The C++ names moved outright (pre-1.0); these
# Python spellings remain as deprecated aliases for the whole pre-1.0
# bridge release and are removed at 1.0, with the rest of the compatibility
# layer (RFC 0025 "Deprecation and removal policy", RFC 0005).
_MOVED_TO_PERSISTENCE = frozenset({"RecordAsOf", "RecordRemoves"})


def __getattr__(name):
    if name in _OPERATOR_NAMES or name in _EXTENSION_OPERATOR_CONTRACTS:
        fn = operator_function(name)
        globals()[name] = fn  # cache
        return fn
    if name in _MOVED_TO_PERSISTENCE:
        from ._deprecation import warn_moved_to_persistence

        warn_moved_to_persistence(
            f"hgraph.{name}", f"hgraph_persistence.{name}", stacklevel=3
        )
        value = getattr(_persistence(), name)
        globals()[name] = value  # cache
        return value
    if name == "WindowResult":
        from ._compat import _window_result
        globals()[name] = _window_result()  # lazy: its annotations subscript TS[...]
        return globals()[name]
    raise AttributeError(f"module 'hgraph' has no attribute '{name}'")


def __dir__():
    return sorted(
        set(globals()) | _OPERATOR_NAMES | _EXTENSION_OPERATOR_CONTRACTS
        | _MOVED_TO_PERSISTENCE
    )


__all__ = [
    "WiringDependency", "inspect_wiring_dependencies", "wiring_extension_state",
    "TS", "TSS", "TSD", "TSL", "TSB", "Size", "TimeSeriesSchema", "CONTEXT", "REQUIRED", "WiringError", "TimeSeries",
    "NUMBER", "NUMBER_2", "DEFAULT",
    "spawn_", "pipeline_", "bind_",
    "WiringPort", "CmpResult", "DivideByZero", "RecordAsOf", "RecordRemoves", "NodeError", "exception_time_series", "try_except", "lift", "lower",
    "TryExceptResult", "TryExceptTsdMapResult", "OperatorWiringNodeClass", "graph", "run_graph", "eval_node", "wire", "map_", "dmap_", "reduce", "mesh_", "MeshWiringPort", "get_mesh", "Null", "REMOVE", "REMOVE_IF_EXISTS", "feedback", "delayed_binding", "switch_", "passive", "compute_node", "sink_node", "generator", "STATE", "SCHEDULER", "CLOCK", "EvaluationEngineApi", "NODE", "Node", "Traits", "component", "record_replay_scope", "RecordReplayEnum", "comparison_summary", "push_queue", "EvaluationMode", "context",
    "MIN_ST", "MIN_TD", "MIN_DT", "MAX_DT", "MAX_ET", "IN_MEMORY", "IN_MEMORY_DENSE", "DATA_FRAME",
    "default_path", "resolve_type_alias",
    "utc_now", "get_recorded_value", "INVALID_CHILD", "get_recorder_api", "get_recording_label", "set_recorder_api", "set_recording_label", "EvaluationClock", "TSW_OUT", "get_context", "equal_lambdas", "is_feature_enabled",
    "GlobalContext", "GlobalState", "set_as_of", "set_table_schema_date_key", "set_table_schema_as_of_key",
    "set_pooled_compound_scalar_storage", "set_record_replay_config", "set_time_zone_provider", "frame_store_contains", "frame_store_read", "evaluate_const",
    "CivilDateTime", "Period", "Tenor", "ZoneId", "ZonedDateTime", "ZonedTime", "InstantRange", "CivilDateRange",
    "InstantRangeSet", "CivilDateRangeSet", "MonthEndPolicy", "AmbiguousTimePolicy",
    "NonexistentTimePolicy", "Boundary", "temporal",
    "Frame", "with_frame_metadata", "frame_metadata", "has_frame_metadata", "without_frame_metadata", "register_native_scalar_type", "register_python_object_type", "TABLE", "COMPOUND_SCALAR", "COMPOUND_SCALAR_1", "ToTableMode", "TableSchema", "make_table_schema", "table_schema",
    "table_shape", "table_shape_from_schema", "shape_of_table_type", "drop_dups",
    "get_table_schema_date_key", "get_table_schema_as_of_key",
    "ParseError", "IncorrectTypeBinding", "RequirementsNotMetWiringError",
    "WiringNodeType", "WiringNodeSignature", "extract_signature", "extract_kwargs",
    "WiringGraphContext",
    "WiringNodeClass", "PythonWiringNodeClass", "GraphWiringNodeClass", "PythonGeneratorWiringNodeClass",
    "evaluate_graph", "EvaluationLifeCycleObserver", "GraphConfiguration", "Graph", "TSB_OUT", "TSD_OUT", "TSS_OUT", "operator",
    "pass_through_node", "pass_through", "no_key", "downcast_", "downcast_ref",
    "reference_service", "subscription_service", "request_reply_service", "service_impl", "register_service",
    "adaptor", "adaptor_impl", "service_adaptor", "service_adaptor_impl", "register_adaptor",
    "from_graph", "to_graph", "impl_input", "impl_output", "get_service_inputs", "set_service_output",
]

from ._wiring import set_delta, TSLDelta, compute_set_delta
from ._types import K_1
default_path = ""   # hgraph's default service path sentinel

# These are ordinary, supported top-level imports. They were historically
# omitted from ``__all__`` while remaining directly importable, which made the
# wildcard contract and generated API inventories disagree. Lazy native
# operators stay separate: they are public through the registry and are
# described to type checkers by ``_operator_typing.pyi`` without forcing the
# full public operator catalogue into wildcard imports.
__all__ += [
    "Array", "Series", "Shared", "TSW", "REF", "CompoundScalar", "JSON", "KeyValue",
    "WindowSize", "AUTO_RESOLVE", "KEYABLE_SCALAR", "OUT", "SCALAR",
    "SCALAR_1", "SCALAR_2", "TIME_SERIES_TYPE", "TIME_SERIES_TYPE_1",
    "TIME_SERIES_TYPE_2", "K", "K_1", "V", "SCHEMA", "TS_SCHEMA", "SIZE",
    "SIGNAL", "WINDOW_SIZE", "WINDOW_SIZE_MIN", "ENUM", "LOGGER",
    "RECORDABLE_STATE", "TS_OUT", "DebugContext", "RecordReplayContext",
    "cast_", "collect", "combine", "convert", "dispatch", "dispatch_",
    "emit", "filter_by", "compound_scalar", "ts_schema", "with_signature",
    "TSLDelta", "set_delta", "compute_set_delta", "set_record_replay_model",
]

if TYPE_CHECKING:
    from ._operator_typing import *
