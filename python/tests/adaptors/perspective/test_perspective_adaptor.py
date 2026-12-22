from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import inspect
import json
import pytest
import sys
import threading
import time
import tornado.web

import hgraph as hg
from hgraph.adaptors.perspective import (
    PerspectiveTablesManager,
    TableEdits,
    publish_multitable,
    publish_table,
    publish_table_editable,
    register_perspective_adaptors,
)
from hgraph.adaptors.perspective._perspective import _workspace_layout_target
from hgraph.adaptors.perspective._perspective_publish import _publish_table


@dataclass(frozen=True)
class _Row(hg.CompoundScalar):
    name: str
    value: int


class _Table:
    def __init__(self, rows, index=None):
        self.definition = rows
        self.index = index
        self.updates = [] if isinstance(rows, dict) else [list(rows)]
        self.removals = []
        self.replacements = []
        self.num_views = 0
        self.deleted = False

    def update(self, rows):
        self.updates.append(list(rows))

    def remove(self, keys):
        self.removals.append(list(keys))

    def replace(self, rows):
        self.replacements.append(list(rows))

    def schema(self):
        return self.definition if isinstance(self.definition, dict) else {}

    def get_index(self):
        return self.index

    def get_num_views(self):
        return self.num_views

    def delete(self):
        self.deleted = True


class _Client:
    def __init__(self):
        self.tables = {}

    def table(self, rows, *, name, **kwargs):
        table = _Table(rows, kwargs.get("index"))
        self.tables[name] = (table, kwargs)
        return table


def test_publish_table_applies_tsd_add_modify_and_remove_deltas_with_eval_node():
    client = _Client()
    manager = PerspectiveTablesManager(client)

    @hg.graph
    def app(rows: hg.TSD[int, hg.TS[_Row]]):
        register_perspective_adaptors()
        publish_table("rows", rows, index_col_name="id")

    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        assert hg.eval_node(
            app,
            [
                {1: _Row("a", 1)},
                {1: _Row("b", 2), 2: _Row("c", 3)},
                {1: hg.REMOVE},
            ],
        ) is None

    table, options = client.tables["rows"]
    assert options["index"] == "id"
    assert table.updates == [
        [{"id": 1, "name": "a", "value": 1}],
        [
            {"id": 1, "name": "b", "value": 2},
            {"id": 2, "name": "c", "value": 3},
        ],
    ]
    assert table.removals == [[1]]


def test_publish_table_operates_against_the_supported_perspective_client():
    pytest.importorskip("perspective")
    manager = PerspectiveTablesManager()

    @hg.graph
    def app(rows: hg.TSD[int, hg.TS[int]]):
        register_perspective_adaptors()
        publish_table("live_rows", rows, index_col_name="id")

    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        hg.eval_node(app, [{1: 10}, {1: 11, 2: 20}, {1: hg.REMOVE}])

    view = manager.get_table("live_rows").view()
    try:
        assert view.to_records() == [{"id": 2, "value": 20}]
    finally:
        view.delete()
        manager.close()


def _publish_empty_row_table(ts_type, ticks, columns):
    """Publish ``ticks`` with ``empty_row`` to a real table.

    Returns the rows without the blank one, and the logical indexes that still
    have a row id.
    """
    pytest.importorskip("perspective")
    manager = PerspectiveTablesManager()

    @hg.graph
    def app(rows: ts_type):
        _publish_table(
            "rows", rows, editable=True, empty_row=True, index_col_name=columns)

    with hg.GlobalContext(hg.GlobalState()) as state:
        PerspectiveTablesManager.set_current(manager)
        hg.eval_node(app, ticks)
        mapped = set(state["perspective_table_index_to_id_rows"]["mapping"])

    view = manager.get_table("rows").view()
    try:
        rows = [row for row in view.to_records() if row.pop("_id") != 0]
    finally:
        view.delete()
        manager.close()
    return rows, mapped


@pytest.mark.parametrize("key_tp,columns,kept,removed", [
    pytest.param(int, "id", 2, 1, id="int"),
    pytest.param(str, "id", "b", "a", id="str"),
    pytest.param(tuple[str, int], "desk,book", ("b", 2), ("a", 1), id="tuple"),
])
def test_empty_row_table_removes_the_row_of_the_removed_key(
        key_tp, columns, kept, removed):
    rows, mapped = _publish_empty_row_table(
        hg.TSD[key_tp, hg.TS[float]],
        [{kept: 20.0}, {removed: 10.0}, {removed: hg.REMOVE}],
        columns,
    )

    assert [row["value"] for row in rows] == [20.0]
    assert mapped == {kept if isinstance(kept, tuple) else (kept,)}


def test_empty_row_table_publishes_a_key_again_after_its_removal():
    rows, mapped = _publish_empty_row_table(
        hg.TSD[str, hg.TS[float]],
        [{"a": 1.0}, {"a": hg.REMOVE}, {"a": 2.0}],
        "id",
    )

    assert rows == [{"id": "a", "value": 2.0}]
    assert mapped == {("a",)}


def test_empty_row_table_replaces_a_row_that_moves_to_a_new_index():
    rows, mapped = _publish_empty_row_table(
        hg.TSD[int, hg.TS[_Row]],
        [{2: _Row("a", 20)}, {1: _Row("a", 10)}, {1: _Row("b", 11)}],
        "id,name",
    )

    assert sorted((row["id"], row["name"], row["value"]) for row in rows) == [
        (1, "b", 11), (2, "a", 20)]
    assert mapped == {(1, "b"), (2, "a")}


def test_publish_table_clamps_history_to_perspective_limit_range():
    client = _Client()
    manager = PerspectiveTablesManager(client)

    @hg.graph
    def app(rows: hg.TSD[int, hg.TS[int]]):
        register_perspective_adaptors()
        publish_table("bounded", rows, index_col_name="id", history=sys.maxsize)
        publish_table("unlimited", rows, index_col_name="id", history=0)

    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        hg.eval_node(app, [{1: 10}])

    assert client.tables["bounded_history"][1]["limit"] == 4294967295
    assert client.tables["unlimited_history"][1]["limit"] is None


def test_manager_edit_callbacks_do_not_require_perspective_to_be_installed():
    manager = PerspectiveTablesManager(_Client())
    updates = []
    token = manager.subscribe_table_updates(
        "rows", lambda rows, removals: updates.append((rows, removals))
    )
    manager.publish_edits("rows", [{"id": 1, "value": 2}], [3])
    manager.unsubscribe_table_updates("rows", token)
    manager.publish_edits("rows", [{"id": 2}], ())

    assert updates == [([{"id": 1, "value": 2}], [3])]


def test_manager_separates_the_graphs_own_updates_from_user_edits():
    pytest.importorskip("perspective")
    manager = PerspectiveTablesManager()
    edits, everything = [], []
    table = manager.create_table(
        {"id": int, "value": float}, index="id", name="rows", editable=True)
    manager.subscribe_table_updates(
        "rows", lambda rows, removals: edits.extend(rows))
    manager.subscribe_table_updates(
        "rows", lambda rows, removals: everything.extend(rows), self_updates=True)

    manager.update_table("rows", [{"id": 1, "value": 10.0}])
    table.update([{"id": 1, "value": 25.0}], port_id=table.make_port())
    manager.close()

    assert edits == [{"id": 1, "value": 25.0}]
    assert everything == [{"id": 1, "value": 10.0}, {"id": 1, "value": 25.0}]


def test_manager_current_honours_an_empty_injected_global_state():
    state = hg.GlobalState()
    manager = PerspectiveTablesManager(_Client())

    PerspectiveTablesManager.set_current(manager, state)

    assert PerspectiveTablesManager.current(state) is manager


def test_perspective_public_surface_matches_the_python_adaptor():
    import hgraph.adaptors.perspective as perspective_api

    assert perspective_api.__all__ == [
        "perspective_web", "PerspectiveTablesManager", "TablePageHandler",
        "IndexPageHandler", "TableEdits", "defaultdbldict", "publish_table",
        "publish_table_editable", "publish_multitable", "publish_table_impl",
        "publish_table_editable_impl", "publish_multitable_impl",
        "register_perspective_adaptors",
    ]
    assert tuple(inspect.signature(publish_table).parameters) == (
        "path", "ts", "index_col_name", "history")
    assert tuple(inspect.signature(perspective_api.publish_table_editable).parameters) == (
        "path", "ts", "index_col_name", "history", "edit_role", "empty_row")
    assert tuple(inspect.signature(publish_multitable).parameters) == (
        "path", "key", "ts", "unique", "index_col_name", "history")
    assert not hasattr(perspective_api, "_publish_table")
    assert not hasattr(perspective_api, "_receive_table_edits")

    manager_methods = {
        "create_table": ("self", "args", "name", "editable", "user",
                         "edit_role", "temporary", "kwargs"),
        "add_table": ("self", "name", "table", "editable", "user",
                      "edit_role", "temporary"),
        "update_table": ("self", "name", "data", "removals"),
        "subscribe_table_updates": ("self", "name", "cb", "self_updates"),
    }
    for name, expected in manager_methods.items():
        assert tuple(inspect.signature(
            getattr(PerspectiveTablesManager, name)).parameters) == expected


@pytest.mark.parametrize("url", [
    "../outside",
    "/tmp/outside",
    "nested/layout",
    r"nested\layout",
    "%2e%2e%2foutside",
    "%252e%252e%252foutside",
])
def test_workspace_layout_paths_cannot_escape_the_layouts_directory(tmp_path, url):
    with pytest.raises(tornado.web.HTTPError) as error:
        _workspace_layout_target(tmp_path, url)
    assert error.value.status_code == 400


def test_workspace_layout_path_resolves_inside_the_layouts_directory(tmp_path):
    name, target = _workspace_layout_target(tmp_path, "dashboard")
    assert name == "dashboard"
    assert target == tmp_path.resolve() / "dashboard.json"


def test_workspace_layout_path_rejects_a_symlink_outside_the_layouts_directory(tmp_path):
    layouts = tmp_path / "layouts"
    layouts.mkdir()
    outside = tmp_path / "outside.json"
    outside.write_text("private")
    try:
        (layouts / "dashboard.json").symlink_to(outside)
    except OSError:
        pytest.skip("deviation: symlinks are unavailable on this platform")

    with pytest.raises(tornado.web.HTTPError) as error:
        _workspace_layout_target(layouts, "dashboard")
    assert error.value.status_code == 400


def test_manager_configuration_stats_callbacks_and_temporary_cleanup(tmp_path):
    table_config = tmp_path / "tables.json"
    table_config.write_text(json.dumps({"from_file": {"plugin": "Datagrid"}}))
    view_config = tmp_path / "views.json"
    view_config.write_text(json.dumps({"summary": {
        "table": "rows", "group_by": ["name"],
    }}))
    manager = PerspectiveTablesManager(
        client=_Client(),
        table_config_file=table_config,
        table_configs={"inline": json.dumps({
            "from_inline": {"columns": ["value"]},
        })},
        view_config_file=view_config,
    )

    assert manager.read_table_config() == {
        "from_file": {"plugin": "Datagrid"},
        "from_inline": {"columns": ["value"]},
    }
    manager.add_table_configs({
        "second": json.dumps({"second": {"plugin": "X Bar"}}),
    })
    assert manager.read_table_config()["second"] == {"plugin": "X Bar"}
    assert manager.get_view_names() == ["summary"]
    assert manager.get_view("summary")["table"] == "rows"

    manager.start()
    assert {"index", "table_stats"} <= set(manager.get_table_names())
    manager.create_table(
        {"id": int, "value": int}, name="rows", index="id")
    manager.update_table("rows", [{"id": 1, "value": 2}])
    assert manager.get_stats()["updates"] == 1
    assert manager.get_stats()["rows"] == 1

    callbacks = []
    manager.set_loop_callback(
        lambda prefix, fn, *args, **kwargs:
        (callbacks.append(prefix), fn(*args, **kwargs))[1],
        "loop",
    )
    manager.update_table("rows", [{"id": 1, "value": 3}])
    assert callbacks == ["loop"]

    temporary = manager.create_table(
        {"id": int}, name="temporary", index="id", temporary=True)
    temporary.num_views = 1
    manager.cleanup_temporary_tables()
    temporary.num_views = 0
    manager.cleanup_temporary_tables()
    assert temporary.deleted
    assert "temporary" not in manager.get_table_names()


@dataclass(frozen=True)
class _Key(hg.CompoundScalar):
    desk: str
    book: int


class _Bundle(hg.TimeSeriesSchema):
    name: hg.TS[str]
    value: hg.TS[int]


def test_publish_table_supports_tuple_and_compound_keys_and_bundle_values():
    client = _Client()
    manager = PerspectiveTablesManager(client)

    @hg.graph
    def tuple_rows(rows: hg.TSD[tuple[int, str], hg.TSB[_Bundle]]):
        register_perspective_adaptors()
        publish_table("tuple_rows", rows, index_col_name="number,code")

    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        hg.eval_node(tuple_rows, [{(1, "A"): {"name": "one", "value": 10}}])

    table, options = client.tables["tuple_rows"]
    assert options["index"] == "index"
    assert table.updates == [[{
        "index": "1,A", "number": 1, "code": "A",
        "name": "one", "value": 10,
    }]]

    client = _Client()
    manager = PerspectiveTablesManager(client)

    @hg.graph
    def compound_rows(rows: hg.TSD[_Key, hg.TS[int]]):
        register_perspective_adaptors()
        publish_table("compound_rows", rows, index_col_name="desk,book")

    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        hg.eval_node(compound_rows, [{_Key("LDN", 7): 42}])

    table, options = client.tables["compound_rows"]
    assert options["index"] == "index"
    assert table.updates == [[{
        "index": "LDN,7", "desk": "LDN", "book": 7, "value": 42,
    }]]


def test_publish_table_supports_frame_rows_and_residual_index_columns():
    client = _Client()
    manager = PerspectiveTablesManager(client)

    @hg.graph
    def app(rows: hg.TSD[int, hg.TS[hg.Frame[_Row]]]):
        register_perspective_adaptors()
        publish_table("frame_rows", rows, index_col_name="id,name")

    frame = pa.Table.from_pylist([
        {"name": "a", "value": 1},
        {"name": "b", "value": 2},
    ])
    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        hg.eval_node(app, [{7: frame}, {7: pa.Table.from_pylist([
            {"name": "b", "value": 3},
        ])}])

    table, options = client.tables["frame_rows"]
    assert options["index"] == "index"
    assert table.updates[0] == [
        {"index": "7,a", "id": 7, "name": "a", "value": 1},
        {"index": "7,b", "id": 7, "name": "b", "value": 2},
    ]
    assert table.updates[1] == [
        {"index": "7,b", "id": 7, "name": "b", "value": 3},
    ]
    assert table.removals == [["7,a"]]


def test_publish_multitable_combines_multiple_clients_without_a_reply_channel():
    client = _Client()
    manager = PerspectiveTablesManager(client)

    @hg.graph
    def app(
        left_key: hg.TS[int], left: hg.TS[_Row],
        right_key: hg.TS[int], right: hg.TS[_Row],
    ) -> hg.TS[int]:
        register_perspective_adaptors()
        publish_multitable(
            "shared", left_key, left, unique=True, index_col_name="id")
        publish_multitable(
            "shared", right_key, right, unique=True, index_col_name="id")
        return left_key

    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        assert hg.eval_node(
            app,
            [1, 1, 1], [_Row("a", 1), _Row("a", 2), _Row("a", 3)],
            [2, 2, 2], [_Row("b", 10), _Row("b", 20), _Row("b", 30)],
        ) == [1, 1, 1]

    table, options = client.tables["shared"]
    assert options["index"] == "id"
    assert table.updates == [
        [
            {"id": 1, "name": "a", "value": 1},
            {"id": 2, "name": "b", "value": 10},
        ],
        [
            {"id": 1, "name": "a", "value": 2},
            {"id": 2, "name": "b", "value": 20},
        ],
        [
            {"id": 1, "name": "a", "value": 3},
            {"id": 2, "name": "b", "value": 30},
        ],
    ]


@pytest.mark.parametrize("empty_row", [False, True])
def test_editable_table_emits_typed_feedback_and_unsubscribes_on_stop(empty_row):
    client = _Client()
    manager = PerspectiveTablesManager(client)
    received = []
    threads = []

    @hg.push_queue(hg.TSD[int, hg.TS[_Row]])
    def rows(sender):
        def feed():
            deadline = time.monotonic() + 2.0
            while "editable" not in manager.get_table_names():
                if time.monotonic() >= deadline:
                    return
                time.sleep(0.01)
            time.sleep(0.05)
            sender({1: _Row("initial", 1)})
            edit = {"id": 1, "name": "edited", "value": 2}
            if empty_row:
                edit["_id"] = 1
            manager.publish_edits(
                "editable",
                [edit],
                [3],
            )

        thread = threading.Thread(target=feed)
        threads.append(thread)
        thread.start()

    @hg.sink_node
    def capture(value: hg.TSB[TableEdits[int, hg.TS[_Row]]]):
        edits = {
            key: child.value
            for key, child in value.edits.modified_items()
        }
        removes = set(value.removes.added()) if value.removes.modified else set()
        if edits or removes:
            received.append((edits, removes))

    @hg.graph
    def app():
        register_perspective_adaptors()
        capture(publish_table_editable(
            "editable", rows(), index_col_name="id", empty_row=empty_row))

    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        hg.run_graph(
            app,
            run_mode=hg.EvaluationMode.REAL_TIME,
            end_time=datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(seconds=0.5),
        )
    for thread in threads:
        thread.join(timeout=1.0)

    assert received == [({1: _Row("edited", 2)}, {3})]
    assert not manager._subscribers["editable"]


@pytest.mark.integration
@pytest.mark.parametrize("empty_row", [False, True])
def test_editable_table_reports_only_the_user_edit(empty_row):
    pytest.importorskip("perspective")
    manager = PerspectiveTablesManager()
    published = threading.Semaphore(0)
    delivered = threading.Event()
    received = []
    errors = []
    senders = {}
    update_table = manager.update_table

    def observed_update_table(name, data, removals=None):
        update_table(name, data, removals)
        published.release()

    manager.update_table = observed_update_table

    @hg.push_queue(hg.TSD[int, hg.TS[float]])
    def rows(sender):
        senders["rows"] = sender
        sender({2: 20.0})

    @hg.push_queue(hg.TS[bool])
    def finished(sender):
        senders["finished"] = sender

    @hg.sink_node
    def capture(value: hg.TSB[TableEdits[int, hg.TS[float]]]):
        received.append((
            {key: child.value for key, child in value.edits.modified_items()},
            set(value.removes.added()) if value.removes.modified else set(),
        ))

    @hg.sink_node
    def stop(value: hg.TS[bool], engine: hg.EvaluationEngineApi = None):
        if value.value:
            engine.request_engine_stop()
        else:
            delivered.set()

    @hg.graph
    def app():
        register_perspective_adaptors()
        capture(publish_table_editable(
            "rows", rows(), index_col_name="id", empty_row=empty_row))
        stop(finished())

    def user():
        try:
            published.acquire()
            senders["rows"]({1: 10.0})
            published.acquire()
            table = manager.get_table("rows")
            row = {"id": 2, "value": 25.0}
            if empty_row:
                row["_id"] = 1
            table.update([row], port_id=table.make_port())
            # The table reports an edit before ``update`` returns, so by now
            # the graph has been sent all it will be. What is sent before the
            # first of these two ticks arrives by the second, whatever it is.
            senders["finished"](False)
            delivered.wait()
        except BaseException as error:
            errors.append(error)
        finally:
            senders["finished"](True)

    thread = threading.Thread(target=user)
    with hg.GlobalContext(hg.GlobalState()):
        PerspectiveTablesManager.set_current(manager)
        thread.start()
        try:
            hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME)
        finally:
            # A graph that failed releases none of these; its error is the
            # result.
            published.release(2)
            delivered.set()
            thread.join()
            manager.close()

    assert errors == []
    assert received == [({2: 25.0}, set())]
