import logging
import string
from dataclasses import dataclass
from datetime import timedelta
from typing import Mapping

from frozendict import frozendict

from hgraph import (
    AUTO_RESOLVE,
    DEFAULT,
    LOGGER,
    SCHEMA,
    Frame,
    TS,
    TSB,
    TSD,
    compute_node,
    convert,
    exception_time_series,
    feedback,
    flip,
    graph,
    if_then_else,
    map_,
    null_sink,
    partition,
    service_adaptor,
    service_adaptor_impl,
    throttle,
    unpartition,
    valid,
)
from hgraph.adaptors.data_catalogue import (
    DataCatalogueEntry,
    DataEnvironment,
    DataSource,
    subscriber_impl_from_graph,
    subscriber_impl_to_graph,
)
from hgraph.adaptors.data_catalogue.data_scopes import Scope
from hgraph.reflection import fields
from hgraph.stream import (
    Data,
    Stream,
    StreamStatus,
)

from .sql_adaptor_raw import sql_read_adaptor_raw
from .sql_connection import _require_polars

logger = logging.getLogger(__name__)

__all__ = (
    "BatchSqlDataSource",
    "sql_adaptor_batch",
    "sql_adaptor_batch_impl",
)


@dataclass(frozen=True)
class BatchSqlDataSource(DataSource):
    name: str
    query: str
    filters: frozendict[str, str] = frozendict()

    def __post_init__(self):
        if not isinstance(self.filters, frozendict):
            object.__setattr__(self, "filters", frozendict(self.filters))

    def render(self, **options):
        return self.query.format(**options)


@service_adaptor
def sql_adaptor_batch(
    ds: TS[BatchSqlDataSource],
    scope: TS[Mapping[str, Scope]],
    options: TS[dict[str, object]],
    path: str,
    _schema: type[SCHEMA] = DEFAULT[SCHEMA],
) -> TSB[Stream[Data[Frame[SCHEMA]]]]:
    ...


@subscriber_impl_from_graph
def subscribe_batch_sql_from_graph(
    dce: DataCatalogueEntry,
    ds: TS[BatchSqlDataSource],
    options: TS[dict[str, object]],
    request_id: TS[int],
    _schema: type[SCHEMA] = AUTO_RESOLVE,
):
    null_sink(request_id)


@subscriber_impl_to_graph
def subscribe_batch_sql_to_graph(
    dce: DataCatalogueEntry,
    ds: TS[BatchSqlDataSource],
    options: TS[dict[str, object]],
    request_id: TS[int],
    _schema: type[SCHEMA] = AUTO_RESOLVE,
) -> TSB[Stream[Data[Frame[SCHEMA]]]]:
    return sql_adaptor_batch[_schema](
        ds, dce.scope, options, path=dce.store.source_path)


@service_adaptor_impl(interfaces=sql_adaptor_batch)
def sql_adaptor_batch_impl(
    ds: TSD[int, TS[BatchSqlDataSource]],
    scope: TSD[int, TS[Mapping[str, Scope]]],
    options: TSD[int, TS[dict[str, object]]],
    path: str,
    batch_period: timedelta = timedelta(seconds=1),
    _schema: type[SCHEMA] = AUTO_RESOLVE,
) -> TSD[int, TSB[Stream[Data[Frame[SCHEMA]]]]]:
    environment = DataEnvironment.current()
    if environment is None:
        raise RuntimeError(f"No DataEnvironment set up for {path}")
    connection_string = environment.get_entry(path).environment_path

    options = map_(with_filter_defaults, ds, scope, options)
    ds_batch = throttle(ds, period=batch_period, delay_first_tick=True)
    options_batch = throttle(options, period=batch_period, delay_first_tick=True)
    scope_batch = throttle(scope, period=batch_period, delay_first_tick=True)

    request_ids = flip(ds_batch, unique=False)
    partitioned_options = partition(options_batch, ds_batch)
    partitioned_scopes = partition(scope_batch, ds_batch)
    grouped_queries = map_(
        lambda key, scoped, opts: render_batch_query(
            ds=key, scopes=scoped, options=opts),
        scoped=partitioned_scopes,
        opts=partitioned_options,
        __keys__=request_ids.key_set,
    )
    queries = unpartition(grouped_queries)

    requests = map_(
        lambda query: sql_read_adaptor_raw.from_graph(
            path=connection_string, query=query),
        query=queries,
    )
    results = map_(
        lambda request: sql_read_adaptor_raw.to_graph(
            path=connection_string, __request_id__=request,
            __no_ts_inputs__=True),
        feedback(requests)(),
    )

    return extract_data(
        results,
        feedback(ds_batch)(),
        feedback(options_batch)(),
        feedback(scope_batch)(),
        _schema=_schema,
    )


@compute_node
def with_filter_defaults(
    ds: TS[BatchSqlDataSource],
    scope: TS[Mapping[str, Scope]],
    options: TS[dict[str, object]],
) -> TS[dict[str, object]]:
    """Name the default of every filter the request leaves out.

    A shared query must select the rows of that default too, and the request
    must be given those rows only. Both read the value from here, so a default
    such as "now" is the same for both. A default of ``None`` stays left out.
    """
    defaults = {
        name: value
        for name in ds.value.filters
        if name in scope.value and name not in options.value
        and (value := scope.value[name].default()) is not None
    }
    return frozendict({**options.value, **defaults})


def _adjust_collected(item: Scope, values: list) -> object:
    """The scope's rendering of the values that share a query.

    A scope without an ``adjust`` of its own cannot render several, but one
    value is what it is.
    """
    if type(item).adjust is Scope.adjust and all(
            value == values[0] for value in values):
        return values[0]
    return item.adjust(values)


def _format_names(field: str, spec: str) -> set[str]:
    """The options one replacement field reads, those of a nested format
    specification such as ``{value:{width}}`` among them."""
    names = {field.partition(".")[0].partition("[")[0]}
    for _, nested, nested_spec, _ in string.Formatter().parse(spec or ""):
        if nested is not None:
            names |= _format_names(nested, nested_spec)
    return names


def _query_parts(source: BatchSqlDataSource) -> list[tuple[str, str, bool]] | None:
    """The query as ``(literal text, replacement field, filtered)`` parts, or
    ``None`` when it cannot be put together from its fields.

    That is a data source with its own ``render``, and a field that reads
    options both inside and outside ``filters``.
    """
    if type(source).render is not BatchSqlDataSource.render:
        return None
    parts = []
    for literal, field, spec, conversion in string.Formatter().parse(source.query):
        names = set() if field is None else _format_names(field, spec)
        filtered = not names.isdisjoint(source.filters)
        if filtered and not names.issubset(source.filters):
            return None
        parts.append((literal, "" if field is None else "".join((
            "{", field, f"!{conversion}" if conversion else "",
            f":{spec}" if spec else "", "}")), filtered))
    return parts


@compute_node(active=("scopes", "options"))
def render_batch_query(
    ds: TS[BatchSqlDataSource],
    scopes: TSD[int, TS[Mapping[str, Scope]]],
    options: TSD[int, TS[dict[str, object]]],
) -> TSD[tuple[int, ...], TS[str]]:
    """Render one query for each group of changed requests that can share it.

    Only the columns in ``filters`` can separate the rows again afterwards, so
    requests share a query only if every other option puts the same text in it.
    Equal values are not enough, nor is equal ``str``: the query decides what is
    read, as ``{asof:%Z}`` does. An option is formatted once and the query is
    built from that text, since formatting again can give another. A request
    whose text cannot be compared gets a query of its own, and so does one with
    no value for a filter: the rows of the others are not its answer.
    """
    source = ds.value
    parts = _query_parts(source)
    # A scope can come after the options, or change on its own.
    changed = dict.fromkeys((*options.modified_keys(), *scopes.modified_keys()))
    requests = {
        request_id: (scopes[request_id].value, options[request_id].value)
        for request_id in changed
        if request_id in scopes and request_id in options
    }

    # Read each default once: one such as "now" differs on every call.
    defaults = {}

    def default(item):
        if id(item) not in defaults:
            defaults[id(item)] = item.default()
        return defaults[id(item)]

    groups = {}
    for request_id, (scope, request) in requests.items():
        fixed = {
            name: item.adjust(request[name]) if name in request else default(item)
            for name, item in scope.items()
            if name not in source.filters
        }
        # A missing value is reported for its own request, never rendered.
        text = (None if parts is None or any(value is None for value in fixed.values())
                else tuple(field.format(**fixed)
                           for _, field, filtered in parts if not filtered))
        unfiltered = any(
            name in source.filters and name not in request for name in scope)
        group = (
            request_id if text is None or unfiltered else text,
            frozenset((name, id(item)) for name, item in scope.items()
                      if name in source.filters),
        )
        groups.setdefault(group, (scope, fixed, text, []))[3].append(request_id)

    queries = {}
    for scope, adjusted, text, request_ids in groups.values():
        for name, item in scope.items():
            if name in source.filters:
                values = [requests[request_id][1][name]
                          for request_id in request_ids
                          if name in requests[request_id][1]]
                adjusted[name] = _adjust_collected(item, values) if values else None
        if any(value is None for value in adjusted.values()):
            logger.error(
                "Collected None values for a batch query: %s, incoming options: %s",
                adjusted,
                {request_id: requests[request_id][1] for request_id in request_ids},
            )
            continue
        if text is None:
            query = source.render(**adjusted)
        else:
            fixed_text = iter(text)
            query = "".join(
                literal + (field.format(**adjusted) if filtered else next(fixed_text))
                for literal, field, filtered in parts)
        queries[tuple(request_ids)] = query
    return queries or None


@graph
def extract_data(
    data: TSD[tuple[int, ...], TSB[Stream[Data[Frame]]]],
    ds: TSD[int, TS[BatchSqlDataSource]],
    options: TSD[int, TS[dict[str, object]]],
    scope: TSD[int, TS[Mapping[str, Scope]]],
    _schema: type[SCHEMA] = AUTO_RESOLVE,
) -> TSD[int, TSB[Stream[Data[Frame[SCHEMA]]]]]:
    return map_(
        filter_data,
        data=unpack_data(data),
        ds=ds,
        options=options,
        scope=scope,
        _schema=_schema,
    )


@compute_node
def unpack_data(
    data: TSD[tuple[int, ...], TSB[Stream[Data[Frame]]]],
) -> TSD[int, TSB[Stream[Data[Frame]]]]:
    output = {}
    for keys, value in data.modified_items():
        if bundle := value.value:
            output.update({key: bundle for key in keys})
    return output or None


@graph
def filter_data(
    data: TSB[Stream[Data[Frame]]],
    ds: TS[BatchSqlDataSource],
    options: TS[dict[str, object]],
    scope: TS[Mapping[str, Scope]],
    _schema: type[SCHEMA] = AUTO_RESOLVE,
) -> TSB[Stream[Data[Frame[SCHEMA]]]]:
    filtered_raw = filter_data_(data.values, ds, options, scope, _schema)
    filtered = convert[TS[Frame[_schema]]](filtered_raw)
    error = exception_time_series(filtered)
    output_type = TSB[Stream[Data[Frame[_schema]]]]
    return output_type.from_ts(
        status=if_then_else(
            valid(error),
            StreamStatus.ERROR,
            data.status,
        ),
        status_msg=if_then_else(
            valid(error),
            error.error_msg,
            data.status_msg,
        ),
        timestamp=data.timestamp,
        values=filtered,
    )


@compute_node(active=("data",))
def filter_data_(
    data: TS[object],
    ds: TS[BatchSqlDataSource],
    options: TS[dict[str, object]],
    scope: TS[Mapping[str, Scope]],
    _schema: type[SCHEMA] = AUTO_RESOLVE,
    _logger: LOGGER = None,
) -> TS[Frame]:
    from hgraph._frame import as_arrow_table

    pl = _require_polars()
    source = ds.value
    scope_value = scope.value
    options_value = options.value
    expressions = []
    for name, value in options_value.items():
        if name in source.filters:
            adjusted = scope_value[name].adjust(value)
            expression = source.filters[name].format(
                adjusted, **{name: adjusted})
            expressions.append(pl.sql_expr(expression))

    frame = pl.from_arrow(as_arrow_table(data.value))
    if expressions:
        frame = frame.filter(*expressions)
    schema_columns = set(fields(_schema))
    frame = frame.select(
        column for column in frame.columns if column in schema_columns)

    if frame.is_empty():
        adjusted_options = {
            name: scope_value[name].adjust(value)
            for name, value in options_value.items()
            if name in scope_value
        }
        _logger.warning(
            "No data returned from %s with options %s",
            source.source_path,
            adjusted_options,
        )
    return frame.to_arrow()
