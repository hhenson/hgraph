"""Field-wise hgraph metadata encoded in an Arrow table schema."""

from __future__ import annotations

from . import _hgraph
from ._types import _value_type


def with_frame_metadata(table, metadata):
    """Return an Arrow table carrying ``metadata`` in its schema metadata."""
    return _hgraph._with_frame_metadata(table, _value_type(type(metadata)), metadata)


def frame_metadata(table, metadata_type=None):
    """Decode frame metadata, using its optional type marker when no type is supplied."""
    if metadata_type is None:
        return _hgraph._frame_metadata_reflective(table)
    return _hgraph._frame_metadata(table, _value_type(metadata_type))


def has_frame_metadata(table):
    """Return whether ``table`` carries reserved hgraph metadata entries."""
    return _hgraph._has_frame_metadata(table)


def without_frame_metadata(table):
    """Return an Arrow table with only the reserved hgraph metadata removed."""
    return _hgraph._without_frame_metadata(table)


def as_arrow_table(frame):
    """The canonical ``pyarrow.Table`` form of a frame value.

    Shipped frame-consuming code (adaptor internals, the record/replay
    machinery) normalizes inputs through this so neither the polars_frames
    compatibility switch (issue #80) nor a user-supplied polars frame ever
    changes their internals: a pyarrow table passes through; a
    ``RecordBatch``/``RecordBatchReader``, a polars ``DataFrame``, or any
    other ``__arrow_c_stream__``/``to_arrow`` carrier converts on the
    zero-copy Arrow stream. Polars' native ``string_view``/``binary_view``
    layouts cast to the standard string/binary types — several pyarrow
    compute kernels (e.g. ``filter``) have no view-type kernels."""
    import pyarrow as pa

    if isinstance(frame, pa.Table):
        return frame
    if isinstance(frame, pa.RecordBatch):
        return pa.Table.from_batches([frame])
    if isinstance(frame, pa.RecordBatchReader):
        return frame.read_all()
    if not hasattr(frame, "__arrow_c_stream__"):
        to_arrow = getattr(frame, "to_arrow", None)
        if to_arrow is None:
            return frame
        return as_arrow_table(to_arrow())
    table = pa.table(frame)
    fields = [
        field.with_type(pa.string()) if pa.types.is_string_view(field.type)
        else field.with_type(pa.binary()) if pa.types.is_binary_view(field.type)
        else field
        for field in table.schema
    ]
    target = pa.schema(fields, metadata=table.schema.metadata)
    return table.cast(target) if target != table.schema else table


def _python_type_from_arrow(arrow_type):
    """Map a supported Arrow field type onto its hgraph scalar annotation."""
    from datetime import date, datetime, time, timedelta

    import pyarrow as pa

    if pa.types.is_null(arrow_type):
        return type(None)
    if pa.types.is_boolean(arrow_type):
        return bool
    if pa.types.is_integer(arrow_type):
        return int
    if pa.types.is_floating(arrow_type):
        return float
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type) \
            or pa.types.is_string_view(arrow_type):
        return str
    if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type) \
            or pa.types.is_binary_view(arrow_type):
        return bytes
    if pa.types.is_date(arrow_type):
        return date
    if pa.types.is_timestamp(arrow_type):
        return datetime
    if pa.types.is_time(arrow_type):
        return time
    if pa.types.is_duration(arrow_type):
        return timedelta
    if pa.types.is_dictionary(arrow_type):
        return _python_type_from_arrow(arrow_type.value_type)
    if (pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type)
            or pa.types.is_fixed_size_list(arrow_type)):
        return tuple[_python_type_from_arrow(arrow_type.value_type), ...]
    raise TypeError(f"unsupported Arrow datatype {arrow_type}")


def _schema_type_from_frame(frame):
    """Build the anonymous CompoundScalar describing an Arrow-compatible frame."""
    import pyarrow as pa

    from ._types import compound_scalar

    table = as_arrow_table(frame)
    if not isinstance(table, pa.Table):
        raise TypeError(f"expected an Arrow-compatible frame, got {type(frame)!r}")
    return compound_scalar(**{
        field.name: _python_type_from_arrow(field.type)
        for field in table.schema
    })


def _naive_utc_type(arrow_type):
    """The user-facing form of an Arrow type: a UTC timestamp loses its timezone."""
    import pyarrow as pa

    if pa.types.is_timestamp(arrow_type) and arrow_type.tz == "UTC":
        return pa.timestamp(arrow_type.unit)
    return arrow_type


def _strip_utc_timestamps(table):
    """Naive-UTC presentation of a table's timestamp columns.

    The v2 table codec stamps engine-time columns ``timestamp[us, UTC]``;
    hgraph's Python convention is NAIVE UTC datetimes throughout (upstream
    parity), so the user boundary presents timezone-free columns. Lossless:
    the instants are UTC either way. The ``hgraph.temporal.version`` marker
    drops with the timezone — the result IS the version-1 form, which the
    codec re-ingests (a naive column under a version-2 marker is rejected).
    Zoned values keep their timezone semantics untouched: ZonedDateTime and
    the range kinds are STRUCT columns whose nested timestamps this
    top-level strip never reaches, and the ``hgraph.tzdb.version`` marker
    their ingest validation requires is preserved. Non-UTC zones are never
    stripped."""
    import pyarrow as pa

    metadata = dict(table.schema.metadata or {})
    fields = [field.with_type(_naive_utc_type(field.type)) for field in table.schema]
    target = pa.schema(fields, metadata=table.schema.metadata)
    if target == table.schema:
        return table
    metadata.pop(b"hgraph.temporal.version", None)
    return table.cast(pa.schema(fields, metadata=metadata or None))


def as_user_frame(frame):
    """A frame in the USER-FACING form (the original hgraph API).

    Timestamp columns present naive (tz-free) UTC, and with the
    polars_frames compatibility switch on (issue #80) the result is a
    ``polars.DataFrame``. Every framework surface that hands a frame to
    user code — the bridge conversion boundary, ``DataFrameStorage``
    reads, the frame store — returns through this."""
    table = _strip_utc_timestamps(as_arrow_table(frame))
    if not _hgraph.polars_frames():
        return table
    try:
        import polars
    except ImportError as error:
        raise RuntimeError(
            "the polars_frames feature switch is enabled (HGRAPH_POLARS_FRAMES) "
            "but polars is not installed; install polars or disable the switch"
        ) from error
    return polars.from_arrow(table)


def _present_frame(table):
    """Bridge hook: the outbound frame presentation (called by frame_to_py)."""
    return as_user_frame(table)


def _present_store_frame(table):
    """Bridge hook: Arrow-only presentation for Python frame stores.

    Store callbacks retain the historical naive-UTC timestamp convention and
    all non-temporal schema metadata, including the recording projection
    descriptor.  They deliberately bypass the optional Polars conversion,
    which cannot preserve Arrow schema metadata.
    """
    return _strip_utc_timestamps(as_arrow_table(table))


def _present_series(array):
    """Bridge hook: the outbound series presentation (called by series_to_py).

    Timestamps present naive UTC, as in the frame's own columns."""
    presented = _naive_utc_type(array.type)
    if presented != array.type:
        array = array.cast(presented)
    if not _hgraph.polars_frames():
        return array
    try:
        import polars
    except ImportError as error:
        raise RuntimeError(
            "the polars_frames feature switch is enabled (HGRAPH_POLARS_FRAMES) "
            "but polars is not installed; install polars or disable the switch"
        ) from error
    return polars.from_arrow(array)


__all__ = [
    "with_frame_metadata",
    "frame_metadata",
    "has_frame_metadata",
    "without_frame_metadata",
    "as_arrow_table",
    "as_user_frame",
]
