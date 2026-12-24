import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pytest

import hgraph as hg
from hgraph.adaptors.delta import (
    DeltaSchemaMode,
    DeltaWriteMode,
    delta_query_adaptor,
    delta_query_adaptor_impl,
    delta_read_adaptor,
    delta_read_adaptor_impl,
    delta_write_adaptor,
    delta_write_adaptor_impl,
    publish_tsd_to_delta_table,
)
from hgraph.adaptors.data_catalogue import DataEnvironment, DataEnvironmentEntry
from hgraph.adaptors.delta.delta_adaptor_raw import (
    delta_table_maintenance,
    delta_write_adaptor_raw,
    delta_write_adaptor_raw_impl,
)
from hgraph.adaptors.delta.delta_tsd_publisher import tsd_to_frame_batched
from hgraph.stream import StreamStatus


@dataclass(frozen=True)
class _Row(hg.CompoundScalar):
    name: str
    value: int


def _end_time():
    return datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(seconds=5)


def _environment(path):
    environment = DataEnvironment()
    environment.add_entry(DataEnvironmentEntry("memory", f"{path}/"))
    return environment


def test_delta_read_is_arrow_native_and_typed(tmp_path):
    from deltalake import write_deltalake
    write_deltalake(str(tmp_path / "rows"), pa.table(
        {"name": ["b", "a"], "value": [2, 1]}))
    stream_type = hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_Row]]]]
    values = []

    @hg.sink_node
    def capture(response: stream_type, engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            values.append(response["values"].value)
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("memory", delta_read_adaptor_impl)
        hg.register_adaptor(f"{tmp_path}/", __import__(
            "hgraph.adaptors.delta.delta_adaptor_raw", fromlist=["delta_read_adaptor_raw_impl"]
        ).delta_read_adaptor_raw_impl)
        capture(delta_read_adaptor[_Row](path="memory", table="rows", sort=(("value", True),)))

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(tmp_path):
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    assert values[0].equals(pa.table({"name": ["a", "b"], "value": [1, 2]}))


def test_delta_query_uses_the_injected_backend(tmp_path):
    from deltalake import write_deltalake
    expected = pa.table({"name": ["b", "a"], "value": [2, 1]})
    write_deltalake(str(tmp_path / "rows"), expected)
    values = []
    stream_type = hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_Row]]]]

    @hg.sink_node
    def capture(response: stream_type, engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            values.append(response["values"].value)
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("memory", delta_query_adaptor_impl)
        hg.register_adaptor(f"{tmp_path}/", __import__(
            "hgraph.adaptors.delta.delta_adaptor_raw", fromlist=["delta_query_adaptor_raw_impl"]
        ).delta_query_adaptor_raw_impl)
        capture(
            delta_query_adaptor[_Row](
                path="memory", tables=frozenset({"rows"}), query="select * from rows"
            )
        )

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(tmp_path):
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    assert values[0].column_names == expected.column_names
    assert values[0].to_pylist() == expected.to_pylist()


def test_delta_write_preserves_modes_keys_and_partitions(tmp_path):
    from deltalake import DeltaTable, write_deltalake

    write_deltalake(str(tmp_path / "rows"), pa.table(
        {"name": ["a", "b"], "value": [0, 2]}), partition_by=["name"])
    frame = pa.table({"name": ["a"], "value": [1]})

    @hg.push_queue(hg.TS[hg.Frame[_Row]])
    def data(sender):
        sender(frame)

    response_type = hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]

    @hg.sink_node
    def stop(response: response_type, engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor("memory", delta_write_adaptor_impl)
        hg.register_adaptor(f"{tmp_path}/", __import__(
            "hgraph.adaptors.delta.delta_adaptor_raw", fromlist=["delta_write_adaptor_raw_impl"]
        ).delta_write_adaptor_raw_impl)
        stop(
            delta_write_adaptor(
                path="memory",
                table="rows",
                data=data(),
                write_mode=DeltaWriteMode.OVERWRITE,
                schema_mode=DeltaSchemaMode.MERGE,
                keys=("name",),
                partition=("name",),
            )
        )

    with hg.GlobalContext(hg.GlobalState()):
        with _environment(tmp_path):
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    result = DeltaTable(str(tmp_path / "rows")).to_pyarrow_table()
    assert sorted(result.to_pylist(), key=lambda row: row["name"]) == [
        {"name": "a", "value": 1},
        {"name": "b", "value": 2},
    ]


def test_delta_write_raw_accepts_schema_untyped_frames(tmp_path):
    from deltalake import DeltaTable

    @hg.push_queue(hg.TS[hg.Frame])
    def data(sender):
        sender(pa.table({"name": ["a"], "value": [1]}))

    response_type = hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]

    @hg.sink_node
    def stop(response: response_type, engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor(f"{tmp_path}/", __import__(
            "hgraph.adaptors.delta.delta_adaptor_raw", fromlist=["delta_write_adaptor_raw_impl"]
        ).delta_write_adaptor_raw_impl)
        stop(
            delta_write_adaptor_raw(
                path=f"{tmp_path}/",
                table="rows",
                data=data(),
                write_mode=DeltaWriteMode.APPEND,
                schema_mode=DeltaSchemaMode.MERGE,
                keys=(),
                partition=(),
            )
        )

    with hg.GlobalContext(hg.GlobalState()):
        hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    result = DeltaTable(str(tmp_path / "rows")).to_pyarrow_table()
    assert result.to_pylist() == [{"name": "a", "value": 1}]


def test_delta_table_maintenance_compacts_and_vacuums(monkeypatch):
    calls = []

    class _Optimize:
        def compact(self):
            calls.append(("compact",))

    class _DeltaTable:
        def __init__(self, path, storage_options=None):
            calls.append(("open", path, storage_options))
            self.optimize = _Optimize()

        def vacuum(self, **kwargs):
            calls.append(("vacuum", kwargs))

    monkeypatch.setattr(
        "hgraph.adaptors.delta.delta_adaptor_raw._require_delta_lake",
        lambda: (_DeltaTable, None, None),
    )

    @hg.graph
    def app() -> hg.TS[bool]:
        delta_table_maintenance(
            "memory",
            "rows",
            periodic=hg.MIN_TD,
            start=hg.MIN_ST,
        )
        return hg.const(True)

    with hg.GlobalContext(hg.GlobalState()):
        hg.eval_node(app, __end_time__=hg.MIN_ST + 2 * hg.MIN_TD)

    assert calls == [
        ("open", "memory/rows", None),
        ("compact",),
        ("vacuum", {
            "retention_hours": 1,
            "enforce_retention_duration": False,
            "dry_run": False,
        }),
    ]


def test_tsd_delta_publisher_uses_the_native_table_codec(tmp_path):
    from deltalake import DeltaTable

    @hg.push_queue(hg.TSD[int, hg.TS[_Row]])
    def rows(sender):
        sender({1: _Row("a", 1)})

    response_type = hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]

    @hg.sink_node
    def stop(response: response_type, engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor(f"{tmp_path}/", __import__(
            "hgraph.adaptors.delta.delta_adaptor_raw", fromlist=["delta_write_adaptor_raw_impl"]
        ).delta_write_adaptor_raw_impl)
        stop(publish_tsd_to_delta_table("history", rows(), max_rows=1))

    with hg.GlobalContext(hg.GlobalState()):
        environment = DataEnvironment()
        environment.add_entry(DataEnvironmentEntry(
            "table_history_path", f"{tmp_path}/"))
        with environment:
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    frame = DeltaTable(str(tmp_path / "history")).to_pyarrow_table()
    assert frame.column_names[-3:] == ["key", "name", "value"]
    assert frame.select(["key", "name", "value"]).to_pylist() == [
        {"key": 1, "name": "a", "value": 1}
    ]


_END_RUN = {
    "stop": lambda engine: engine.request_engine_stop(),
    "abort": KeyboardInterrupt("aborted by the test"),
    "error": RuntimeError("failed by the test"),
}


def _publish_two_rows(tmp_path, register, max_rows=100, ending="stop",
                      cleanup_on_error=True, wire=None, keys=(1, 2)):
    """Publish two rows, then end the run in the cycle after them."""
    end_run = _END_RUN[ending]

    @hg.push_queue(hg.TSD[int, hg.TS[_Row]])
    def rows(sender):
        sender({key: _Row(str(key), key) for key in keys})

    @hg.sink_node
    def end(tsd: hg.TSD[int, hg.TS[_Row]], engine: hg.EvaluationEngineApi = None,
            scheduler: hg.SCHEDULER = None):
        if tsd.modified:
            scheduler.schedule(hg.MIN_TD)
        elif isinstance(end_run, BaseException):
            raise end_run
        else:
            end_run(engine)

    @hg.graph
    def app():
        register()
        source = rows()
        if wire is None:
            publish_tsd_to_delta_table("history", source, max_rows=max_rows)
        else:
            wire(source)
        end(source)

    environment = DataEnvironment()
    environment.add_entry(DataEnvironmentEntry(
        "table_history_path", f"{tmp_path}/"))
    config = hg.GraphConfiguration(
        run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time(),
        cleanup_on_error=cleanup_on_error)
    with environment:
        if ending == "stop":
            hg.evaluate_graph(app, config)
        else:
            # Leaving the block releases a run that cleanup_on_error=False kept.
            with pytest.raises(BaseException, match="by the test"):
                hg.evaluate_graph(app, config)


def _capture_writer(captured):
    """A writer that keeps the rows it is given and writes no table."""
    response_type = hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]

    @hg.compute_node
    def capture(data: hg.TS[hg.Frame]) -> response_type:
        captured.extend(data.value["key"].to_pylist())
        return {"status": StreamStatus.OK, "status_msg": ""}

    @hg.service_adaptor_impl(interfaces=delta_write_adaptor_raw)
    def capture_impl(
        path: str, table: hg.TSD[int, hg.TS[str]],
        data: hg.TSD[int, hg.TS[hg.Frame]],
        write_mode: hg.TSD[int, hg.TS[DeltaWriteMode]],
        schema_mode: hg.TSD[int, hg.TS[DeltaSchemaMode]],
        keys: hg.TSD[int, hg.TS[tuple[str, ...]]],
        partition: hg.TSD[int, hg.TS[tuple[str, ...]]],
    ) -> hg.TSD[int, response_type]:
        return hg.map_(capture, data=data)

    return capture_impl


@pytest.mark.integration
@pytest.mark.parametrize("default", [False, True], ids=["path", "default"])
@pytest.mark.parametrize("ending", _END_RUN)
def test_tsd_delta_publisher_writes_the_waiting_rows_at_stop(
        tmp_path, ending, default):
    from deltalake import DeltaTable

    with hg.GlobalContext(hg.GlobalState()):
        _publish_two_rows(tmp_path, lambda: hg.register_adaptor(
            None if default else f"{tmp_path}/", delta_write_adaptor_raw_impl),
            ending=ending)

    frame = DeltaTable(str(tmp_path / "history")).to_pyarrow_table()
    assert sorted(frame["key"].to_pylist()) == [1, 2]


@pytest.mark.integration
@pytest.mark.parametrize("cleanup_on_error", [True, False], ids=["clean", "keep"])
@pytest.mark.parametrize("ending", _END_RUN)
def test_tsd_delta_publisher_never_writes_past_another_writer(
        tmp_path, caplog, ending, cleanup_on_error):
    captured = []

    def register():
        # The stock writer serves the paths with no writer of their own.
        hg.register_adaptor(None, delta_write_adaptor_raw_impl)
        hg.register_adaptor(f"{tmp_path}/", _capture_writer(captured))

    with hg.GlobalContext(hg.GlobalState()):
        _publish_two_rows(tmp_path, register, max_rows=1, ending=ending,
                          cleanup_on_error=cleanup_on_error)
        assert sorted(captured) == [1, 2]
        captured.clear()
        _publish_two_rows(tmp_path, register, ending=ending,
                          cleanup_on_error=cleanup_on_error)

    assert captured == []
    assert list(tmp_path.iterdir()) == []
    assert caplog.text.count("2 unwritten rows dropped at stop") == 1


@hg.graph
def _publish_waiting(tsd: hg.TSD[int, hg.TS[_Row]]) -> hg.TSB[
        hg.stream.Stream[hg.stream.Data[datetime]]]:
    return publish_tsd_to_delta_table("history", tsd, max_rows=100)


# A list composes the graph inline, a dictionary as a child graph of its own.
_NESTED = {
    "list": lambda source: hg.null_sink(
        hg.map_(_publish_waiting, hg.TSL.from_ts(source))),
    "dict": lambda source: hg.null_sink(
        hg.map_(_publish_waiting, hg.TSD.from_ts(only=source))),
}


def _written_keys(path):
    from deltalake import DeltaTable

    if not (path / "history").exists():
        return []
    return sorted(DeltaTable(str(path / "history")).to_pyarrow_table()["key"].to_pylist())


@pytest.mark.integration
@pytest.mark.parametrize("ending", _END_RUN)
@pytest.mark.parametrize("registered", [
    (False, False), (False, True), (True, False), (True, True)],
    ids=["none", "second", "first", "both"])
@pytest.mark.parametrize("same_path", [True, False], ids=["same", "other"])
@pytest.mark.parametrize("second", _NESTED)
@pytest.mark.parametrize("first", _NESTED)
def test_two_runs_never_share_the_waiting_rows(
        tmp_path, first, second, same_path, registered, ending):
    """``registered`` runs have a writer of their own; the others the stock one."""
    paths = tmp_path / "a", tmp_path / ("a" if same_path else "b")
    expected = {path: [] for path in paths}
    captured = []
    with hg.GlobalContext(hg.GlobalState()):
        for path, shape, has_writer, keys in zip(
                paths, (first, second), registered, ((1, 2), (3, 4))):
            path.mkdir(exist_ok=True)

            def register():
                hg.register_adaptor(None, delta_write_adaptor_raw_impl)
                if has_writer:
                    hg.register_adaptor(f"{path}/", _capture_writer(captured))

            _publish_two_rows(
                path, register, ending=ending, wire=_NESTED[shape], keys=keys)
            if not has_writer:
                expected[path].extend(keys)
            assert {path: _written_keys(path) for path in paths} == expected
    assert captured == []


@pytest.mark.integration
@pytest.mark.parametrize("in_session", [False, True], ids=["alone", "session"])
def test_tsd_delta_publisher_uses_only_the_writer_of_its_own_run(
        tmp_path, in_session):
    from contextlib import nullcontext

    from deltalake import DeltaTable
    from hgraph.notebook import session

    writers = {"stock": delta_write_adaptor_raw_impl, "capture": _capture_writer([])}
    runs = [("stock", None), ("capture", None), ("stock", _NESTED["list"]),
            ("capture", _NESTED["dict"]), ("stock", _NESTED["dict"])]
    versions = []
    # An open session leaves its wiring below that of every later run.
    with hg.GlobalContext(hg.GlobalState()), (
            session() if in_session else nullcontext()):
        for writer, wire in runs:
            _publish_two_rows(tmp_path, lambda: hg.register_adaptor(
                f"{tmp_path}/", writers[writer]), wire=wire)
            versions.append(DeltaTable(str(tmp_path / "history")).version())

    assert versions == [0, 0, 1, 1, 2]


@hg.sink_node
def _append_line(data: hg.TS[hg.Frame], path: str, file: str):
    with open(file, "a") as stream:
        stream.write(f"{path} {data.value['key'].to_pylist()}\n")


@hg.service_adaptor_impl(interfaces=delta_write_adaptor_raw)
def _file_writer_impl(
    path: str, table: hg.TSD[int, hg.TS[str]],
    data: hg.TSD[int, hg.TS[hg.Frame]],
    write_mode: hg.TSD[int, hg.TS[DeltaWriteMode]],
    schema_mode: hg.TSD[int, hg.TS[DeltaSchemaMode]],
    keys: hg.TSD[int, hg.TS[tuple[str, ...]]],
    partition: hg.TSD[int, hg.TS[tuple[str, ...]]],
    file: str,
) -> hg.TSD[int, hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]]:
    """A writer of the application with no push source, so for any process."""
    hg.map_(lambda data: _append_line(data, path, file), data)
    return hg.nothing(hg.TSD[int, hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]])


@hg.compute_node
def _row_of(value: hg.TS[int]) -> hg.TS[_Row]:
    return _Row(str(value.value), value.value)


@hg.graph
def _publish_with_its_own_writer(
        value: hg.TS[int], path: str, file: str, max_rows: int) -> None:
    hg.register_adaptor(path, _file_writer_impl, file=file)
    with _history_environment(path):
        hg.null_sink(publish_tsd_to_delta_table(
            "history", hg.TSD.from_ts(only=_row_of(value)), max_rows=max_rows))


def _history_environment(path):
    environment = DataEnvironment()
    environment.add_entry(DataEnvironmentEntry("table_history_path", path))
    return environment


def _publish_lowered(value, **kwargs):
    hg.lower(_publish_with_its_own_writer)(
        pa.table({"date": [hg.MIN_ST], "value": [value]}),
        __end_time__=hg.MIN_ST + timedelta(milliseconds=1), **kwargs)


def _publish_spawned(value, **kwargs):
    @hg.graph
    def app():
        hg.spawn_(_publish_with_its_own_writer, hg.const(value), **kwargs)

    hg.run_graph(app, end_time=hg.MIN_ST + timedelta(milliseconds=1))


@pytest.mark.integration
@pytest.mark.parametrize("in_session", [False, True], ids=["alone", "session"])
@pytest.mark.parametrize(
    "run", [_publish_lowered, _publish_spawned], ids=["lower", "spawn"])
def test_tsd_delta_publisher_in_a_graph_with_a_native_root(tmp_path, run, in_session):
    from contextlib import nullcontext

    from hgraph.notebook import session

    file = tmp_path / "written"
    paths = [f"{tmp_path / name}/" for name in ("a", "b")]
    with session() if in_session else nullcontext():
        for value, path in enumerate(paths):
            run(value, path=path, file=str(file), max_rows=1)
            # These rows wait at stop, and this writer takes none then.
            run(value, path=path, file=str(file), max_rows=100)

    assert file.read_text().splitlines() == [
        f"{path} ['only']" for path in paths]
    assert list(tmp_path.iterdir()) == [file]


def _expected_tsd_batch(rows, as_of):
    return pa.Table.from_pylist([
        {
            "__date__": timestamp.date(),
            "__timestamp__": timestamp,
            "__is_deleted__": False,
            "key": key,
            "name": name,
            "value": value,
        }
        for timestamp, key, name, value in rows
    ])


def test_tsd_to_frame_batches_scalar_values_by_row_count():
    @hg.graph
    def app(tsd: hg.TSD[str, hg.TS[_Row]]) -> hg.TS[object]:
        return tsd_to_frame_batched(tsd, max_rows=2, flush_period=timedelta(milliseconds=1))

    as_of = hg.MIN_ST + 10 * hg.MIN_TD
    with hg.GlobalState():
        hg.set_as_of(as_of)
        out = hg.eval_node(
            app,
            [{"a": _Row("a", 1)}, {"b": _Row("b", 2)}],
            __end_time__=hg.MIN_ST + timedelta(milliseconds=10),
            __elide__=True,
        )

    expected = _expected_tsd_batch([
        (hg.MIN_ST, "a", "a", 1),
        (hg.MIN_ST + hg.MIN_TD, "b", "b", 2),
    ], as_of)
    assert out == [expected]


def test_tsd_to_frame_batches_bundle_values_by_row_count():
    @hg.graph
    def app(tsd: hg.TSD[str, hg.TSB[_Row]]) -> hg.TS[object]:
        return tsd_to_frame_batched(tsd, max_rows=2, flush_period=timedelta(milliseconds=1))

    as_of = hg.MIN_ST + 10 * hg.MIN_TD
    with hg.GlobalState():
        hg.set_as_of(as_of)
        out = hg.eval_node(
            app,
            [{"a": _Row("a", 1)}, {"b": _Row("b", 2)}],
            __end_time__=hg.MIN_ST + timedelta(milliseconds=10),
            __elide__=True,
        )

    expected = _expected_tsd_batch([
        (hg.MIN_ST, "a", "a", 1),
        (hg.MIN_ST + hg.MIN_TD, "b", "b", 2),
    ], as_of)
    assert out == [expected]


def test_tsd_to_frame_emits_multiple_row_count_batches():
    @hg.graph
    def app(tsd: hg.TSD[str, hg.TS[_Row]]) -> hg.TS[object]:
        return tsd_to_frame_batched(tsd, max_rows=2, flush_period=timedelta(milliseconds=1))

    as_of = hg.MIN_ST + 10 * hg.MIN_TD
    with hg.GlobalState():
        hg.set_as_of(as_of)
        out = hg.eval_node(
            app,
            [
                {"a": _Row("a", 1)},
                {"b": _Row("b", 2)},
                {"a": _Row("a", 3)},
                {"c": _Row("c", 4)},
            ],
            __end_time__=hg.MIN_ST + timedelta(milliseconds=10),
            __elide__=True,
        )

    assert out == [
        _expected_tsd_batch([
            (hg.MIN_ST, "a", "a", 1),
            (hg.MIN_ST + hg.MIN_TD, "b", "b", 2),
        ], as_of),
        _expected_tsd_batch([
            (hg.MIN_ST + 2 * hg.MIN_TD, "a", "a", 3),
            (hg.MIN_ST + 3 * hg.MIN_TD, "c", "c", 4),
        ], as_of),
    ]


@pytest.mark.integration
@pytest.mark.parametrize("reply_first", [False, True])
def test_delta_read_client_can_leave_before_its_first_reply(monkeypatch, reply_first):
    from hgraph.adaptors.delta import delta_adaptor_raw as raw

    stream_type = hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame]]]
    release, reading, wired = (threading.Event() for _ in range(3))
    replied = {name: threading.Event() for name in ("slow", "fast", "last")}
    reads, senders, stored, errors = {}, {}, {}, []

    class Table:
        def __init__(self, path, storage_options=None):
            self.name = path.rsplit("/", 1)[1]

        def to_pyarrow_table(self, filters=None, columns=None):
            if self.name == "slow":
                reading.set()
                release.wait()
            return pa.table({"value": [1]})

    class Pool(ThreadPoolExecutor):
        def submit(self, fn, *args):
            future = super().submit(fn, *args)
            reads[next(a for a in args if str(a).startswith("mem/"))] = future
            return future

    pool = Pool(4)
    monkeypatch.setattr(raw, "_require_delta_lake", lambda: (Table, None, None))
    monkeypatch.setattr(
        raw, "adaptor_executor", lambda: hg.const(pool, tp=hg.TS[raw.Executor]))

    real_push_queue = raw.push_queue

    def observed_push_queue(tp):
        """Record the keys of the adaptor's reply store."""
        def decorate(fn):
            node = real_push_queue(tp)(fn)

            def call():
                output = node()

                @hg.sink_node
                def observe(replies: tp):
                    stored["count"] = len(replies)

                observe(output)
                return output
            return call
        return decorate

    monkeypatch.setattr(raw, "push_queue", observed_push_queue)

    @hg.push_queue(hg.TSD[str, hg.TS[str]])
    def clients(sender):
        senders["clients"] = sender

    @hg.push_queue(hg.TS[bool])
    def finished(sender):
        senders["finished"] = sender

    @hg.sink_node
    def stop(done: hg.TS[bool], engine: hg.EvaluationEngineApi = None):
        engine.request_engine_stop()

    @hg.sink_node
    def started(ready: hg.TS[bool]):
        wired.set()

    @hg.sink_node
    def capture(table: hg.TS[str], response: stream_type):
        if response.status.valid:
            replied[table.value].set()

    @hg.graph
    def client(table: hg.TS[str]):
        capture(table, raw.delta_read_adaptor_raw(path="mem/", table=table))

    @hg.graph
    def app():
        hg.register_adaptor("mem/", raw.delta_read_adaptor_raw_impl)
        hg.map_(client, table=clients())
        started(hg.const(True))
        stop(finished())

    def drive():
        try:
            wired.wait()
            clients = senders["clients"]
            clients({"c1": "slow"})
            reading.wait()
            if reply_first:
                release.set()
                replied["slow"].wait()
            clients({"c1": hg.REMOVE})
            clients({"c2": "fast"})
            replied["fast"].wait()
            release.set()
            # A read ends after it has queued its reply, so the late reply is
            # in the queue before this client's.
            reads["mem/slow"].result()
            clients({"c3": "last"})
            replied["last"].wait()
        except BaseException as error:
            errors.append(error)
        finally:
            release.set()
            senders["finished"](True)

    driver = threading.Thread(target=drive, daemon=True)
    with hg.GlobalContext(hg.GlobalState()):
        driver.start()
        try:
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME)
        finally:
            # A graph that failed sets none of these; its error is the result.
            for event in (release, reading, wired, *replied.values()):
                event.set()
            driver.join()
            pool.shutdown()

    assert errors == []
    assert stored["count"] == 2  # "fast" and "last"


@pytest.mark.integration
@pytest.mark.parametrize("kind", ["read", "query"])
def test_delta_reply_timestamps_are_naive_utc(tmp_path, monkeypatch, kind):
    from deltalake import write_deltalake
    from hgraph.adaptors.delta import delta_adaptor_raw

    utc = datetime(2030, 1, 2, 12, tzinfo=timezone.utc)

    class _Clock(datetime):
        """A host five hours behind UTC, at a fixed instant."""

        @classmethod
        def now(cls, tz=None):
            if tz is not None:
                return utc.astimezone(tz)
            return utc.replace(tzinfo=None) - timedelta(hours=5)

    monkeypatch.setattr(delta_adaptor_raw, "datetime", _Clock)
    write_deltalake(str(tmp_path / "rows"), pa.table({"value": [1]}))
    path = f"{tmp_path}/"
    stream_type = hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame]]]
    stamps = []

    @hg.sink_node
    def capture(response: stream_type, engine: hg.EvaluationEngineApi = None):
        if response.status.value is StreamStatus.OK:
            stamps.append(response["timestamp"].value)
            engine.request_engine_stop()

    @hg.graph
    def app():
        hg.register_adaptor(
            path, getattr(delta_adaptor_raw, f"delta_{kind}_adaptor_raw_impl"))
        if kind == "read":
            capture(delta_adaptor_raw.delta_read_adaptor_raw(path=path, table="rows"))
        else:
            capture(delta_adaptor_raw.delta_query_adaptor_raw(
                path=path, tables=frozenset({"rows"}), query="select * from rows"))

    with hg.GlobalContext(hg.GlobalState()):
        hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME, end_time=_end_time())

    assert stamps == [datetime(2030, 1, 2, 12)]


def test_delta_writes_to_one_table_take_turns(monkeypatch):
    from hgraph.adaptors.delta import delta_adaptor_raw

    first_started, second_waits, release = (
        threading.Event() for _ in range(3))
    running, overlaps = [], []

    def write(table_path, data, **_):
        overlaps.append((table_path, list(running)))
        running.append(table_path)
        if not first_started.is_set():
            first_started.set()
            assert release.wait(30)
        running.remove(table_path)

    class _Lock:
        """Tells the test that the second write has reached the lock."""

        def __init__(self):
            self._lock = threading.Lock()

        def __enter__(self):
            if first_started.is_set():
                second_waits.set()
            self._lock.acquire()

        def __exit__(self, *_):
            self._lock.release()

    monkeypatch.setattr(delta_adaptor_raw, "Lock", _Lock)
    monkeypatch.setattr(
        delta_adaptor_raw, "_require_delta_lake", lambda: (None, None, write))

    def write_rows(table):
        delta_adaptor_raw._write_frame(
            {}, table, DeltaWriteMode.APPEND, DeltaSchemaMode.MERGE, (), (),
            pa.table({"value": [1]}))

    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(write_rows, "one")
        assert first_started.wait(30)
        # Another table does not wait.
        write_rows("two")
        second_waits.clear()
        second = pool.submit(write_rows, "one")
        assert second_waits.wait(30)
        release.set()
        first.result()
        second.result()

    assert overlaps == [("one", []), ("two", ["one"]), ("one", [])]
