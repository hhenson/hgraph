import logging
from dataclasses import fields, is_dataclass, make_dataclass
from datetime import date, datetime, timedelta
from functools import lru_cache

import pyarrow as pa

from hgraph import (
    AUTO_RESOLVE, SCALAR, SCHEMA, STATE, TABLE, V, CompoundScalar, Frame, TS,
    TSD, compute_node, graph, map_, rekey, schedule, sink_node,
    table_schema, to_table,
)
from hgraph._types import _TsExpr
from hgraph._wiring import _unwrap
from hgraph.adaptors.data_catalogue import DataEnvironment
from hgraph.stream import StreamStatus

from .delta_adaptor_raw import (
    DeltaSchemaMode, DeltaWriteMode, _TIME_STREAM, _stock_writers,
    delta_write_adaptor_raw,
)

__all__ = ("publish_tsd_to_delta_table", "tsd_to_frame_batched")

logger = logging.getLogger(__name__)

DEFAULT_DELTA_PUBLISH_BATCH_SIZE = 100_000
DEFAULT_DELTA_PUBLISH_FLUSH_PERIOD = timedelta(minutes=5)


def _legacy_compound_key_text(value) -> str:
    """Encode a compound TSD key using the publisher's original storage text.

    This deliberately does not use ``str_`` or the display representation of a
    CompoundScalar. Delta rows have historically persisted structural bundles
    with bare string fields, so changing display spelling must not split one
    logical key into multiple stored histories.
    """
    if is_dataclass(value):
        return "{" + ", ".join(
            f"{field.name}: {_legacy_compound_key_text(getattr(value, field.name))}"
            for field in fields(value)
        ) + "}"
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, tuple):
        return "[" + ", ".join(_legacy_compound_key_text(item) for item in value) + "]"
    if isinstance(value, (set, frozenset)):
        return "{" + ", ".join(_legacy_compound_key_text(item) for item in value) + "}"
    if isinstance(value, dict):
        return "{" + ", ".join(
            f"{_legacy_compound_key_text(key)}: {_legacy_compound_key_text(item)}"
            for key, item in value.items()
        ) + "}"
    return str(value)


@compute_node
def _encode_compound_tsd_key(key: TS[SCALAR]) -> TS[str]:
    """Return the compatibility storage key for a compound-keyed Delta row."""
    return _legacy_compound_key_text(key.value)


@lru_cache(None)
def _frame_schema(key_type, names, types):
    fields = [
        ("__date__", date),
        ("__timestamp__", datetime),
        ("__is_deleted__", bool),
        ("key", key_type),
        *zip(names, types),
    ]
    suffix = abs(hash((key_type, names, types)))
    return make_dataclass(
        f"DeltaTsdFrame_{suffix}", fields,
        bases=(CompoundScalar,), frozen=True,
        namespace={"__module__": __name__},
    )


@compute_node(valid=("table", "max_rows"))
def _batch_table(
    table: TS[TABLE], max_rows: TS[int], flush: TS[bool],
    table_name: str = "", schema_names: tuple[str, ...] = (),
    destination: object = None, _state: STATE = None,
) -> TS[TABLE]:
    if table.modified:
        if not _state.table and destination is not None:
            _state.destination = destination()
        _state.table.extend(table.value)
        publish = len(_state.table) >= max_rows.value
    else:
        publish = False
    if flush.modified and _state.table:
        publish = True
    elif max_rows.modified and len(_state.table) >= max_rows.value:
        publish = True
    if publish:
        result, _state.table = tuple(_state.table), []
        return result


@_batch_table.start
def _batch_table_start(_state: STATE = None):
    _state.table = []
    _state.destination = None


@_batch_table.stop
def _batch_table_stop(
    table_name: str, schema_names: tuple[str, ...], destination: object = None,
    _state: STATE = None,
):
    # The node cannot tick while it stops, so the rows cannot reach the writer
    # as a batch does. They go where the batch was bound to, or nowhere.
    if not _state.table:
        return
    if _state.destination is not None:
        try:
            _state.destination.write(
                DeltaWriteMode.APPEND, DeltaSchemaMode.MERGE, (), ("__date__",),
                _rows_to_frame(_state.table, schema_names))
            return
        except Exception:
            logger.exception("Delta table write error for %s at stop", table_name)
    elif destination is not None:
        logger.error(
            "The Delta writer registered for %s does not write at stop", table_name)
    logger.error(
        "Delta batch for %s: %d unwritten rows dropped at stop",
        table_name, len(_state.table))


def _rows_to_frame(table_rows, schema_names):
    rows = []
    for row in table_rows:
        timestamp = row[0]
        rows.append({
            "__date__": timestamp.date(),
            "__timestamp__": timestamp,
            "__is_deleted__": row[2],
            "key": row[3],
            **dict(zip(schema_names, row[4:])),
        })
    return pa.Table.from_pylist(rows)


@compute_node
def _table_to_frame(
    table: TS[TABLE], schema_names: tuple[str, ...],
    _schema: type[SCHEMA] = AUTO_RESOLVE,
) -> TS[Frame[SCHEMA]]:
    try:
        return _rows_to_frame(table.value, schema_names)
    except Exception:
        logger.exception("Failed to create Delta frame from TABLE for %s", _schema)
        raise


def _tsd_to_frame_batched(
    tsd: TSD,
    max_rows: TS[int] = DEFAULT_DELTA_PUBLISH_BATCH_SIZE,
    flush_period: TS[timedelta] = DEFAULT_DELTA_PUBLISH_FLUSH_PERIOD,
    table_name: str = "tsd_to_frame_batched",
    destination: object = None,
):
    """Convert native TSD table deltas to reference-compatible Delta batches."""
    ts_type = _TsExpr(_unwrap(tsd).ts_type, repr(_unwrap(tsd).ts_type))
    schema = table_schema(ts_type).value
    if len(schema.partition_keys) > 1:
        scalar_keys = map_(
            _encode_compound_tsd_key, __keys__=tsd.key_set,
            __key_arg__="key")
        return _tsd_to_frame_batched(
            rekey(tsd, scalar_keys), max_rows=max_rows,
            flush_period=flush_period, table_name=table_name,
            destination=destination)

    key_type = schema.types[3]
    names = tuple(schema.keys[4:])
    frame_schema = _frame_schema(key_type, names, tuple(schema.types[4:]))
    batched = _batch_table(
        to_table(tsd), max_rows,
        schedule(flush_period, initial_delay=True),
        table_name, names, destination,
    )
    return (_table_to_frame[SCHEMA:frame_schema](
        batched, schema_names=names), frame_schema)


@graph
def tsd_to_frame_batched(
    tsd: TSD[SCALAR, V],
    max_rows: TS[int] = DEFAULT_DELTA_PUBLISH_BATCH_SIZE,
    flush_period: TS[timedelta] = DEFAULT_DELTA_PUBLISH_FLUSH_PERIOD,
) -> TS[Frame]:
    return _tsd_to_frame_batched(
        tsd, max_rows=max_rows, flush_period=flush_period)[0]


@graph
def publish_tsd_to_delta_table(
    table_name: str,
    tsd: TSD[SCALAR, V],
    max_rows: TS[int] = DEFAULT_DELTA_PUBLISH_BATCH_SIZE,
    flush_period: TS[timedelta] = DEFAULT_DELTA_PUBLISH_FLUSH_PERIOD,
) -> _TIME_STREAM:
    cache_location = DataEnvironment.current().get_entry(
        "table_history_path").environment_path
    target = table_name.replace(" ", "_")

    # The writer is wired after its clients, so a batch takes its destination
    # when its first row is queued. Both belong to the run being wired.
    stock_writers = _stock_writers()

    def destination():
        writer = stock_writers.get(cache_location)
        return None if writer is None else writer(target)

    frame, frame_schema = _tsd_to_frame_batched(
        tsd, max_rows=max_rows, flush_period=flush_period,
        table_name=table_name,
        destination=None if stock_writers is None else destination)
    written = delta_write_adaptor_raw(
        path=cache_location,
        table=target,
        data=frame,
        write_mode=DeltaWriteMode.APPEND,
        keys=(),
        partition=("__date__",),
        schema_mode=DeltaSchemaMode.MERGE,
    )

    @sink_node
    def _log_error(status: TS[StreamStatus], message: TS[str]):
        if status.value is not StreamStatus.OK:
            logger.error("Delta table write error for %s: %s", table_name, message.value)

    _log_error(written.status, written.status_msg)
    return written
