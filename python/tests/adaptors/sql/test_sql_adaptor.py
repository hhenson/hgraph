import sqlite3
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pytest
from frozendict import frozendict

import hgraph as hg
from hgraph.adaptors.data_catalogue import (
    DataCatalogue, DataCatalogueEntry, DataEnvironment, DataEnvironmentEntry,
    Scope, subscribe, subscribe_adaptor_impl,
)
from hgraph.adaptors.data_catalogue.data_scopes import IntegerScope, StringScope
from hgraph.adaptors.data_catalogue.publish import publish, publish_adaptor_impl
from hgraph.adaptors.sql import (
    BatchSqlDataSource,
    SQLWriteMode,
    sql_adaptor_batch,
    sql_adaptor_batch_impl,
    sql_execute_adaptor,
    sql_execute_adaptor_impl,
    sql_read_adaptor,
    sql_read_adaptor_impl,
    sql_write_adaptor,
    sql_write_adaptor_impl,
)
from hgraph.adaptors.sql.sql_adaptor_batch import (
    render_batch_query, with_filter_defaults)
from hgraph.adaptors.sql.sql_connection import parse_connection_params
from hgraph.adaptors.sql.sql_publisher import SqlDataSink
from hgraph.adaptors.sql.sql_subscriber import SqlDataSource
from hgraph.adaptors.sql.sql_adaptor_raw import (
    sql_read_adaptor_raw,
    sql_execute_adaptor_raw_impl,
    sql_read_adaptor_raw_impl,
    sql_write_adaptor_raw_impl,
)
from hgraph.stream import StreamStatus


@dataclass(frozen=True)
class _Row(hg.CompoundScalar):
    name: str
    value: int


@dataclass(frozen=True)
class _BatchRow(hg.CompoundScalar):
    symbol: str
    value: int


class _SymbolSequenceScope(Scope):
    def in_scope(self, value):
        return isinstance(value, str)

    def adjust(self, value):
        if isinstance(value, str):
            return value
        return ", ".join(f"'{item}'" for item in value)


def _end_time(seconds=30):
    """Return a safety deadline; successful adaptor tests stop themselves."""
    return datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(seconds=seconds)


def _environment(path):
    environment = DataEnvironment()
    environment.add_entry(DataEnvironmentEntry("database", f"sqlite:///{path}"))
    return environment


def test_sql_read_adaptor_returns_a_typed_arrow_frame(tmp_path):
    database = tmp_path / "read.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("create table rows (name text, value integer)")
        connection.executemany("insert into rows values (?, ?)", [("a", 1), ("b", 2)])

    captured = []

    @hg.push_queue(hg.TS[str])
    def query(sender):
        sender("select name, value from rows order by value")

    @hg.sink_node
    def capture(response: hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_Row]]]], engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            captured.append(response["values"].value)
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("database", sql_read_adaptor_impl)
        hg.register_adaptor(f"sqlite:///{database}", sql_read_adaptor_raw_impl)
        capture(sql_read_adaptor[_Row](query(), path="database"))

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(database):
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    assert captured[0].to_pylist() == [
        {"name": "a", "value": 1},
        {"name": "b", "value": 2},
    ]


def test_sql_raw_adaptor_serves_repeated_requests_from_the_same_client(
    tmp_path, monkeypatch,
):
    import importlib
    import threading

    database = tmp_path / "repeated-read.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("create table rows (value integer)")
        connection.executemany("insert into rows values (?)", [(1,), (2,)])
    target = f"sqlite:///{database}"
    captured = []
    first_query_started = threading.Event()
    first_response_captured = threading.Event()
    release_first = threading.Event()
    feeder_errors = []
    feeder_threads = []
    sql_module = importlib.import_module("hgraph.adaptors.sql.sql_connection")
    connection_type = sql_module.SqlAdaptorConnectionSQLServer
    original_read = connection_type.read_database
    calls = 0

    def blocked_first_read(connection, statement):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_query_started.set()
            if not release_first.wait(timeout=10.0):
                raise TimeoutError("the second request was not sent while the first SQL read was blocked")
        elif calls == 2 and not first_response_captured.wait(timeout=10.0):
            raise TimeoutError("the first SQL response was not captured before the second completed")
        return original_read(connection, statement)

    monkeypatch.setattr(connection_type, "read_database", blocked_first_read)

    @hg.push_queue(hg.TS[str])
    def query(sender):
        def feed():
            try:
                sender("select value from rows where value = 1")
                if not first_query_started.wait(timeout=10.0):
                    raise TimeoutError("the first SQL request did not start")
                sender("select value from rows where value = 2")
            except Exception as error:
                feeder_errors.append(error)
            finally:
                release_first.set()

        thread = threading.Thread(target=feed, daemon=True)
        feeder_threads.append(thread)
        thread.start()

    @hg.sink_node
    def capture(response: hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame]]],
                engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            captured.append(response["values"].value.column("value")[0].as_py())
            if captured == [1]:
                first_response_captured.set()
            if len(captured) == 2:
                engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor(target, sql_read_adaptor_raw_impl)
        capture(sql_read_adaptor_raw(query(), path=target))

    with hg.GlobalContext(hg.GlobalState()):
        hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    for thread in feeder_threads:
        thread.join(timeout=1.0)
        assert not thread.is_alive()
    assert not feeder_errors

    assert captured == [1, 2]


def test_sql_write_adaptor_writes_arrow_rows(tmp_path):
    database = tmp_path / "write.sqlite"
    frame = pa.table({"name": ["a", "b"], "value": [1, 2]})

    @hg.push_queue(hg.TS[hg.Frame[_Row]])
    def data(sender):
        sender(frame)

    @hg.sink_node
    def stop_when_done(response: hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]], engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("database", sql_write_adaptor_impl)
        hg.register_adaptor(f"sqlite:///{database}", sql_write_adaptor_raw_impl)
        stop_when_done(
            sql_write_adaptor(
                path="database",
                table="rows",
                data=data(),
                mode=SQLWriteMode.OVERWRITE,
            )
        )

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(database):
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    with sqlite3.connect(database) as connection:
        assert connection.execute("select name, value from rows order by value").fetchall() == [
            ("a", 1),
            ("b", 2),
        ]


def test_sql_execute_adaptor_appends_reference_timestamp_query(tmp_path, monkeypatch):
    import importlib

    database = tmp_path / "execute.sqlite"
    statements = []
    connection_module = importlib.import_module(
        "hgraph.adaptors.sql.sql_connection")

    def execute(connection, statement):
        statements.append(statement)
        with sqlite3.connect(database) as sqlite_connection:
            sqlite_connection.execute(statement.split(";", 1)[0])
        return pa.table({})

    monkeypatch.setattr(
        connection_module.SqlAdaptorConnectionSQLServer,
        "read_database", execute)

    @hg.push_queue(hg.TS[str])
    def query(sender):
        sender("create table executed (value integer)")

    @hg.sink_node
    def stop_when_done(response: hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]], engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("database", sql_execute_adaptor_impl)
        hg.register_adaptor(f"sqlite:///{database}", sql_execute_adaptor_raw_impl)
        stop_when_done(sql_execute_adaptor(query(), path="database"))

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(database):
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    with sqlite3.connect(database) as connection:
        assert connection.execute(
            "select name from sqlite_master where type='table' and name='executed'"
        ).fetchone() == ("executed",)
    assert statements == [
        "create table executed (value integer); select getutcdate()"
    ]


def test_catalogue_publish_routes_to_sql_write_adaptor(tmp_path):
    database = tmp_path / "catalogue.sqlite"
    frame = pa.table({"name": ["a"], "value": [1]})

    @hg.push_queue(hg.TS[hg.Frame[_Row]])
    def data(sender): sender(frame)

    @hg.sink_node
    def stop(response: hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]],
             engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("data-catalogue-publish", publish_adaptor_impl)
        hg.register_adaptor("database", sql_write_adaptor_impl)
        hg.register_adaptor(f"sqlite:///{database}", sql_write_adaptor_raw_impl)
        stop(publish[_Row]("rows", data()))

    with hg.GlobalContext(hg.GlobalState()):
        with DataCatalogue() as catalogue, _environment(database):
            catalogue.add_entry(DataCatalogueEntry[SqlDataSink](
                _Row, "rows", frozendict(),
                SqlDataSink("database", "rows", mode=SQLWriteMode.OVERWRITE)))
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    with sqlite3.connect(database) as connection:
        assert connection.execute("select name, value from rows").fetchall() == [("a", 1)]


@dataclass(frozen=True)
class _Region(StringScope):
    value: str = ""

    def default(self):
        return self.value


@pytest.mark.integration
@pytest.mark.parametrize("order", [("trades", "quotes"), ("quotes", "trades")])
def test_catalogue_publish_writes_each_dataset_with_its_own_scope(
    monkeypatch, tmp_path, order,
):
    database = tmp_path / "catalogue.sqlite"
    frame = pa.table({"name": ["n"], "value": [1]})
    get_entries = DataCatalogue.get_entries_for_store_type
    # The catalogue returns a set: fix the order the cases are built in.
    monkeypatch.setattr(
        DataCatalogue, "get_entries_for_store_type",
        lambda self, schema, store_type: sorted(
            get_entries(self, schema, store_type),
            key=lambda entry: order.index(entry.dataset)))
    replied = set()

    @hg.sink_node
    def stop(dataset: str, response: hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]],
             engine: hg.EvaluationEngineApi = None):
        # A failed write is final: report it rather than wait for its reply.
        if response.status.value in (StreamStatus.ERROR, StreamStatus.FATAL):
            raise RuntimeError(f"{dataset}: {response.status_msg.value}")
        if response.status.value is StreamStatus.OK:
            replied.add(dataset)
            if len(replied) == 2:
                engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("data-catalogue-publish", publish_adaptor_impl)
        hg.register_adaptor("database", sql_write_adaptor_impl)
        hg.register_adaptor(f"sqlite:///{database}", sql_write_adaptor_raw_impl)
        data = hg.const(frame, tp=hg.TS[hg.Frame[_Row]])
        for dataset in ("trades", "quotes"):
            stop(dataset, publish[_Row](dataset, data))

    with hg.GlobalContext(hg.GlobalState()):
        with DataCatalogue() as catalogue, _environment(database):
            for dataset in ("trades", "quotes"):
                catalogue.add_entry(DataCatalogueEntry[SqlDataSink](
                    _Row, dataset, frozendict(region=_Region(dataset)),
                    SqlDataSink("database", dataset, mode=SQLWriteMode.OVERWRITE)))
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME)

    with sqlite3.connect(database) as connection:
        for dataset in ("trades", "quotes"):
            assert connection.execute(f"select * from {dataset}").fetchall() == [
                ("n", 1, dataset)]


def test_sql_batch_adaptor_coalesces_and_filters_requests(tmp_path):
    database = tmp_path / "batch.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("create table rows (symbol text, value integer)")
        connection.executemany(
            "insert into rows values (?, ?)", [("A", 1), ("B", 2)])

    source = BatchSqlDataSource(
        source_path="database",
        name="rows",
        query="select symbol, value from rows where symbol in ({symbol})",
        filters={"symbol": "symbol = '{0}'"},
    )
    scope = frozendict({"symbol": _SymbolSequenceScope()})
    captured = {}

    @hg.sink_node
    def capture(
        name: str,
        response: hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_BatchRow]]]],
        engine: hg.EvaluationEngineApi = None,
    ):
        if response.status.value is StreamStatus.OK:
            captured[name] = response["values"].value.to_pylist()
            if len(captured) == 2:
                engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor(
            "database", sql_adaptor_batch_impl,
            batch_period=timedelta(milliseconds=10))
        hg.register_adaptor(
            f"sqlite:///{database}", sql_read_adaptor_raw_impl)
        capture("A", sql_adaptor_batch[_BatchRow](
            source, scope, {"symbol": "A"}, path="database"))
        capture("B", sql_adaptor_batch[_BatchRow](
            source, scope, {"symbol": "B"}, path="database"))

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(database):
            hg.run_graph(
                app, run_mode=hg.EvaluationMode.REAL_TIME,
                end_time=_end_time())

    assert captured == {
        "A": [{"symbol": "A", "value": 1}],
        "B": [{"symbol": "B", "value": 2}],
    }


class _MinimumScope(Scope):
    def __init__(self, default=0, factor=1):
        self._default = default
        self._factor = factor

    def in_scope(self, value):
        return isinstance(value, int)

    def adjust(self, value):
        return value if self._factor == 1 else value * self._factor

    def default(self):
        return self._default


_SYMBOL = _SymbolSequenceScope()
_MINIMUM_SCOPE = frozendict({"symbol": _SYMBOL, "minimum": _MinimumScope()})
_MINIMUM_SOURCE = BatchSqlDataSource(
    source_path="database",
    name="rows",
    query="select symbol, value from rows "
          "where symbol in ({symbol}) and value >= {minimum} order by value",
    filters={"symbol": "symbol = '{0}'"},
)


@pytest.mark.integration
def test_sql_batch_adaptor_keeps_unfiltered_options_apart(tmp_path):
    """Only a filter can split a shared query, so other values must agree."""
    database = tmp_path / "batch-options.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("create table rows (symbol text, value integer)")
        connection.executemany(
            "insert into rows values (?, ?)",
            [("A", 1), ("A", 100), ("B", 2), ("B", 200)])

    default_100 = frozendict({"symbol": _SYMBOL, "minimum": _MinimumScope(100)})
    hundreds = frozendict({"symbol": _SYMBOL, "minimum": _MinimumScope(factor=100)})
    # Each pair has its own data source; its two requests arrive together.
    requests = {
        ("values", "A"): (_MINIMUM_SCOPE, {"symbol": "A", "minimum": 100}),
        ("values", "B"): (_MINIMUM_SCOPE, {"symbol": "B", "minimum": 0}),
        ("default", "A"): (_MINIMUM_SCOPE, {"symbol": "A"}),
        ("default", "B"): (_MINIMUM_SCOPE, {"symbol": "B", "minimum": 100}),
        ("scope default", "A"): (_MINIMUM_SCOPE, {"symbol": "A"}),
        ("scope default", "B"): (default_100, {"symbol": "B"}),
        ("scope adjust", "A"): (_MINIMUM_SCOPE, {"symbol": "A", "minimum": 1}),
        ("scope adjust", "B"): (hundreds, {"symbol": "B", "minimum": 1}),
    }
    captured = {}

    @hg.sink_node
    def capture(
        name: tuple[str, ...],
        response: hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_BatchRow]]]],
        engine: hg.EvaluationEngineApi = None,
    ):
        # A failed query is final: report it rather than wait for its rows.
        if response.status.value in (StreamStatus.ERROR, StreamStatus.FATAL):
            raise RuntimeError(f"{name}: {response.status_msg.value}")
        if response.status.value is StreamStatus.OK:
            captured[name] = [
                row["value"] for row in response["values"].value.to_pylist()]
            if len(captured) == len(requests):
                engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor(
            "database", sql_adaptor_batch_impl,
            batch_period=timedelta(milliseconds=10))
        hg.register_adaptor(
            f"sqlite:///{database}", sql_read_adaptor_raw_impl)
        for name, (scope, options) in requests.items():
            source = replace(_MINIMUM_SOURCE, name=name[0])
            capture(name, sql_adaptor_batch[_BatchRow](
                source, scope, options, path="database"))

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(database):
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME)

    assert captured == {
        ("values", "A"): [100],
        ("values", "B"): [2, 200],
        ("default", "A"): [1, 100],
        ("default", "B"): [200],
        ("scope default", "A"): [1, 100],
        ("scope default", "B"): [200],
        ("scope adjust", "A"): [1, 100],
        ("scope adjust", "B"): [200],
    }


def _render_batch(scopes, options):
    return hg.eval_node(render_batch_query, [_MINIMUM_SOURCE], scopes, options)


def _batch_query(symbols, minimum):
    return _MINIMUM_SOURCE.render(symbol=symbols, minimum=minimum)


@pytest.mark.parametrize("requests, queries", [
    # Equal values still share one query, whoever supplies them.
    ({1: {"symbol": "A", "minimum": 5}, 2: {"symbol": "B", "minimum": 5}},
     {(1, 2): ("'A', 'B'", 5)}),
    ({1: {"symbol": "A"}, 2: {"symbol": "B"}, 3: {"symbol": "C", "minimum": 0}},
     {(1, 2, 3): ("'A', 'B', 'C'", 0)}),
    ({1: {"symbol": "A", "minimum": 5}, 2: {"symbol": "B", "minimum": 6},
      3: {"symbol": "C", "minimum": 5}},
     {(1, 3): ("'A', 'C'", 5), (2,): ("'B'", 6)}),
    # Equal in Python, but not in the text of the query.
    ({1: {"symbol": "A", "minimum": 1}, 2: {"symbol": "B", "minimum": True}},
     {(1,): ("'A'", 1), (2,): ("'B'", True)}),
])
def test_batch_sql_requests_share_a_query_only_with_equal_values(requests, queries):
    out = _render_batch(
        [frozendict({key: _MINIMUM_SCOPE for key in requests})],
        [frozendict({key: frozendict(value) for key, value in requests.items()})])

    assert dict(out[0]) == {
        keys: _batch_query(*values) for keys, values in queries.items()}


def _render_with_asof(query, *values, source_type=BatchSqlDataSource):
    """The query of each group of requests that differ in ``asof`` alone."""
    source = source_type(
        source_path="database", name="rows", query=query,
        filters={"symbol": "symbol = '{0}'"})
    scopes = {
        key: frozendict({"symbol": _SYMBOL, "asof": _MinimumScope(value)})
        for key, value in enumerate(values, 1)}
    out = hg.eval_node(
        render_batch_query, [source], [frozendict(scopes)],
        [frozendict({key: frozendict({"symbol": "A"}) for key in scopes})])
    return dict(out[0])


def test_batch_sql_requests_share_a_query_only_with_equal_text():
    """The query, not ``str``, decides what of a value the database sees."""
    a, b = (datetime(2026, 1, 1, tzinfo=timezone(timedelta(0), name))
            for name in ("A", "B"))
    assert (a, str(a)) == (b, str(b))

    assert _render_with_asof("select '{asof:%Z}' where {symbol}", a, b) == {
        (1,): "select 'A' where 'A'", (2,): "select 'B' where 'A'"}
    assert _render_with_asof("select '{asof.tzinfo!s}' where {symbol}", a, b) == {
        (1,): "select 'A' where 'A'", (2,): "select 'B' where 'A'"}
    # What the query leaves out cannot tell the requests apart.
    later = a + timedelta(hours=1)
    assert _render_with_asof("select '{asof:%Y}' where {symbol}", a, later) == {
        (1, 2): "select '2026' where 'A', 'A'"}


def test_batch_sql_requests_that_cannot_be_compared_have_their_own_query():
    class Custom(BatchSqlDataSource):
        def render(self, **options):
            return "custom " + super().render(**options)

    assert _render_with_asof("select {asof} {symbol}", 1, 1, source_type=Custom) == {
        (1,): "custom select 1 'A'", (2,): "custom select 1 'A'"}
    # The format comes from an option in ``filters``, the value from another.
    day = datetime(2026, 1, 1)
    assert _render_with_asof("select {asof:{symbol}}", day, day).keys() == {(1,), (2,)}


def test_batch_sql_query_is_the_text_the_requests_were_compared_by():
    """A value whose text changes is formatted once, as ``render`` would."""
    class Named:
        def __init__(self, *names):
            self.names = iter(names)

        def __format__(self, spec):
            return next(self.names)

        @property
        def next(self):
            return next(self.names)

    for field in ("{asof}", "{asof.next}"):
        query = f"select '{field}' {{{{x}}}} where {{symbol}}"
        assert _render_with_asof(query, Named("A", "B")) == {
            (1,): "select 'A' {x} where 'A'"}
        assert _render_with_asof(query, Named("A", "B"), Named("A", "C")) == {
            (1, 2): "select 'A' {x} where 'A', 'A'"}
        assert _render_with_asof(query, Named("A", "B"), Named("B", "A")) == {
            (1,): "select 'A' {x} where 'A'", (2,): "select 'B' {x} where 'A'"}


def test_batch_sql_request_waits_for_its_own_scope():
    options = frozendict({1: frozendict({"symbol": "A", "minimum": 5}),
                          2: frozendict({"symbol": "B", "minimum": 5})})

    out = _render_batch(
        [frozendict({1: _MINIMUM_SCOPE}), frozendict({2: _MINIMUM_SCOPE})],
        [options, None])

    assert [dict(tick) for tick in out] == [
        {(1,): _batch_query("'A'", 5)},
        {(2,): _batch_query("'B'", 5)},
    ]


class _DefaultSymbolScope(_SymbolSequenceScope):
    def default(self):
        return "A"


@pytest.mark.integration
def test_sql_batch_adaptor_answers_a_request_with_the_scope_default(tmp_path):
    """Alone, and in one batch with a request that names another value."""
    database = tmp_path / "batch-defaults.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("create table rows (symbol text, value integer)")
        connection.executemany(
            "insert into rows values (?, ?)", [("A", 1), ("B", 2), ("C", 3)])

    scope = frozendict({"symbol": _DefaultSymbolScope(), "minimum": _MinimumScope()})
    requests = {
        ("alone", "default"): {},
        ("mixed", "default"): {},
        ("mixed", "B"): {"symbol": "B"},
    }
    captured = {}

    @hg.sink_node
    def capture(
        name: tuple[str, ...],
        response: hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_BatchRow]]]],
        engine: hg.EvaluationEngineApi = None,
    ):
        if response.status.value in (StreamStatus.ERROR, StreamStatus.FATAL):
            raise RuntimeError(f"{name}: {response.status_msg.value}")
        if response.status.value is StreamStatus.OK:
            captured[name] = [
                row["symbol"] for row in response["values"].value.to_pylist()]
            if len(captured) == len(requests):
                engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor(
            "database", sql_adaptor_batch_impl,
            batch_period=timedelta(milliseconds=10))
        hg.register_adaptor(
            f"sqlite:///{database}", sql_read_adaptor_raw_impl)
        for name, options in requests.items():
            capture(name, sql_adaptor_batch[_BatchRow](
                replace(_MINIMUM_SOURCE, name=name[0]), scope,
                hg.const(frozendict(options), hg.TS[dict[str, object]]),
                path="database"))

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(database):
            hg.run_graph(
                app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    assert captured == {
        ("alone", "default"): ["A"],
        ("mixed", "default"): ["A"],
        ("mixed", "B"): ["B"],
    }


def test_batch_sql_filter_default_is_named_in_the_options():
    defaulted = frozendict({"symbol": _DefaultSymbolScope(), "minimum": _MinimumScope()})
    out = hg.eval_node(
        with_filter_defaults, [_MINIMUM_SOURCE], [defaulted, None, _MINIMUM_SCOPE],
        [frozendict(), frozendict({"symbol": "B"}), frozendict()])

    # Only filters are named, and only when the scope has a default for them.
    assert [dict(value) for value in out] == [{"symbol": "A"}, {"symbol": "B"}, {}]


def test_batch_sql_request_without_a_filter_value_does_not_share(caplog):
    options = {1: frozendict(), 2: frozendict({"symbol": "B"})}

    out = _render_batch(
        [frozendict({key: _MINIMUM_SCOPE for key in options})], [frozendict(options)])

    assert dict(out[0]) == {(2,): _batch_query("'B'", 0)}
    assert "Collected None values" in caplog.text


@pytest.mark.parametrize("values, text", [
    ((5,), "[5]"),
    ((5, 5), "[5, 5]"),
    ((5, 6), "[5, 6]"),
])
def test_batch_sql_filter_values_are_a_list_one_or_several(values, text):
    """A template can rely on the list: it must not depend on how many there are."""
    class Iterating(BatchSqlDataSource):
        def render(self, **options):
            return " or ".join(f"value = {value}" for value in options["value"])

    keys = tuple(range(1, len(values) + 1))
    scope = frozendict({"value": IntegerScope()})

    def render(source_type):
        source = source_type(
            source_path="database", name="rows", query="value = ANY(ARRAY{value})",
            filters={"value": "value = {0}"})
        (out,) = hg.eval_node(
            render_batch_query, [source], [frozendict({key: scope for key in keys})],
            [frozendict({key: frozendict({"value": value})
                         for key, value in zip(keys, values)})])
        return dict(out)

    assert render(BatchSqlDataSource) == {keys: f"value = ANY(ARRAY{text})"}
    # A ``render`` of its own gives each request its own query.
    assert render(Iterating) == {
        (key,): f"value = {value}" for key, value in zip(keys, values)}


def test_batch_sql_query_is_rendered_again_when_a_scope_changes():
    options = frozendict({1: frozendict({"symbol": "A"})})

    out = _render_batch(
        [frozendict({1: _MINIMUM_SCOPE}),
         frozendict({1: frozendict({"symbol": _SYMBOL, "minimum": _MinimumScope(10)})})],
        [options, None])

    assert [dict(tick) for tick in out] == [
        {(1,): _batch_query("'A'", 0)}, {(1,): _batch_query("'A'", 10)}]


def test_catalogue_subscribe_routes_batch_sql_source(tmp_path):
    database = tmp_path / "catalogue-batch.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("create table rows (symbol text, value integer)")
        connection.executemany(
            "insert into rows values (?, ?)", [("A", 1), ("B", 2)])

    source = BatchSqlDataSource(
        source_path="database",
        name="rows",
        query="select symbol, value from rows where symbol in ({symbol})",
        filters={"symbol": "symbol = '{0}'"},
    )
    scope = frozendict({"symbol": _SymbolSequenceScope()})
    captured = {}

    @hg.sink_node
    def capture(
        name: str,
        response: hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_BatchRow]]]],
        engine: hg.EvaluationEngineApi = None,
    ):
        if response.status.value is StreamStatus.OK:
            captured[name] = response["values"].value.to_pylist()
            if len(captured) == 2:
                engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("data-catalogue", subscribe_adaptor_impl)
        hg.register_adaptor(
            "database", sql_adaptor_batch_impl,
            batch_period=timedelta(milliseconds=10))
        hg.register_adaptor(
            f"sqlite:///{database}", sql_read_adaptor_raw_impl)
        capture("A", subscribe[_BatchRow]("rows", symbol="A"))
        capture("B", subscribe[_BatchRow]("rows", symbol="B"))

    with hg.GlobalContext(hg.GlobalState()):
        with DataCatalogue() as catalogue, _environment(database):
            catalogue.add_entry(DataCatalogueEntry[BatchSqlDataSource](
                _BatchRow, "rows", scope, source))
            hg.run_graph(
                app, run_mode=hg.EvaluationMode.REAL_TIME,
                end_time=_end_time())

    assert captured == {
        "A": [{"symbol": "A", "value": 1}],
        "B": [{"symbol": "B", "value": 2}],
    }


def test_sql_query_substitutions(monkeypatch):
    import hgraph.adaptors.sql.sql_connection as connection_module

    monkeypatch.setattr(
        connection_module, "get_secret",
        lambda name: {"password": "secret-value"})
    monkeypatch.setenv("SQL_TEST_VALUE", "environment-value")
    environment = DataEnvironment()
    environment.add_entry(DataEnvironmentEntry("other", "catalogue-value"))
    source = SqlDataSource(
        source_path="database",
        query=(
            "select '{secret:database/password}', '{$SQL_TEST_VALUE}', "
            "'{dataenv:other}', '{symbol}'"
        ),
    )

    with environment:
        assert source.render(symbol="ABC") == (
            "select 'secret-value', 'environment-value', "
            "'catalogue-value', 'ABC'"
        )


def test_query_substitution_treats_substituted_values_as_data(monkeypatch):
    """A substituted value is data, not a further format template.

    Substitutions are injected before ``str.format`` runs, so braces arriving
    inside a secret, environment variable or data-environment path used to be
    re-read as format fields: a KeyError when the name was absent, and a
    silent rewrite when it happened to be supplied.
    """
    import hgraph.adaptors.sql.sql_connection as connection_module

    monkeypatch.setattr(
        connection_module, "get_secret",
        lambda name: {"password": "p{word}"})
    monkeypatch.setenv("SQL_BRACE_VALUE", "{symbol}")

    source = SqlDataSource(
        source_path="database",
        query="select '{secret:database/password}', '{$SQL_BRACE_VALUE}', '{symbol}'",
    )

    # 'word' is not supplied: this raised KeyError('word') before.
    assert source.render(symbol="ABC") == (
        "select 'p{word}', '{symbol}', 'ABC'"
    )

    # And when the brace content IS a supplied option, the secret must still
    # come through verbatim rather than being quietly rewritten to 'pXYZ'.
    assert source.render(symbol="ABC", word="XYZ") == (
        "select 'p{word}', '{symbol}', 'ABC'"
    )


def test_query_substitution_does_not_expose_options_through_format(monkeypatch):
    import hgraph.adaptors.sql.sql_connection as connection_module

    # A substituted value must never be able to reach into the option values.
    monkeypatch.setattr(
        connection_module, "get_secret",
        lambda name: {"password": "{symbol.__class__}"})

    source = SqlDataSource(
        source_path="database",
        query="select '{secret:database/password}', '{symbol}'",
    )

    assert source.render(symbol="ABC") == (
        "select '{symbol.__class__}', 'ABC'"
    )


def test_substitution_prefixes_agree_with_the_resolver():
    import hgraph.adaptors.sql.sql_connection as connection_module

    # is_substitution drives the escaping decision, so it must recognise
    # exactly what process_substitution resolves -- no more, no less.
    for prefix in connection_module.SUBSTITUTION_PREFIXES:
        assert connection_module.is_substitution(f"{prefix}anything")
    assert not connection_module.is_substitution("symbol")
    # The resolver passes non-substitutions straight back through.
    assert connection_module.process_substitution("symbol") == "{symbol}"


def test_connection_substitution_preserves_literal_braces():
    scheme, path, options = parse_connection_params(
        "mssql+pyodbc://server/database?driver={ODBC Driver 18 for SQL Server}")

    assert scheme == "mssql+pyodbc"
    assert path == "mssql+pyodbc://server/database"
    assert options == {"driver": "{ODBC Driver 18 for SQL Server}"}
