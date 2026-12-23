from dataclasses import dataclass
from datetime import datetime

import pyarrow as pa
import pytest
from frozendict import frozendict

import hgraph as hg
from hgraph.adaptors.data_catalogue import (
    DataCatalogue,
    DataCatalogueEntry,
    DataSink,
    DataSource,
    publish,
    publish_adaptor_impl,
    publish_impl_from_graph,
    publish_impl_to_graph,
    subscriber_impl_from_graph,
    subscriber_impl_to_graph,
    subscribe,
    subscribe_adaptor_impl,
)
from hgraph.adaptors.data_catalogue.data_scopes import StringScope
from hgraph.stream import StreamStatus


@dataclass(frozen=True)
class _Row(hg.CompoundScalar):
    name: str
    value: int


@dataclass(frozen=True)
class _Sink(DataSink):
    table: str


@dataclass(frozen=True)
class _Source(DataSource):
    table: str


_ROUTED_FRAME = pa.table({"name": ["a"], "value": [1]})


@subscriber_impl_from_graph
def subscribe_test_from_graph(
    dce: DataCatalogueEntry, ds: hg.TS[_Source],
    options: hg.TS[dict[str, object]], request_id: hg.TS[int],
    _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
):
    hg.null_sink(request_id)


@subscriber_impl_to_graph
def subscribe_test_to_graph(
    dce: DataCatalogueEntry, ds: hg.TS[_Source],
    options: hg.TS[dict[str, object]], request_id: hg.TS[int],
    _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
) -> hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[hg.SCHEMA]]]]:
    return hg.combine[
        hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_schema]]]]
    ](
        status=StreamStatus.OK,
        status_msg="",
        values=hg.const(_ROUTED_FRAME, tp=hg.TS[hg.Frame[_schema]]),
        timestamp=hg.MIN_DT,
    )


def test_catalogue_subscribe_routes_matching_source():
    responses = []
    response_type = hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_Row]]]]

    @hg.sink_node
    def capture(response: response_type):
        if response.status.modified:
            responses.append((response.status.value, response.status_msg.value,
                              response["values"].value))

    @hg.graph
    def app():
        hg.register_adaptor("data-catalogue", subscribe_adaptor_impl)
        capture(subscribe[_Row]("rows"))

    catalogue = DataCatalogue()
    with hg.GlobalContext(hg.GlobalState()):
        with catalogue:
            catalogue.add_entry(DataCatalogueEntry[_Source](
                _Row,
                "rows",
                frozendict(),
                _Source(source_path="memory", table="rows"),
            ))
            hg.run_graph(app)

    assert responses[0][0] is StreamStatus.OK, responses[0][1]
    assert responses[0][2].equals(_ROUTED_FRAME)


@dataclass(frozen=True)
class _SourceA(DataSource):
    table: str


@dataclass(frozen=True)
class _SourceB(DataSource):
    table: str


@dataclass(frozen=True)
class _SubSourceA(_SourceA):
    """Has no subscriber of its own, so ``_SourceA``'s serves it."""


def _routing_subscriber(source_type, routed):
    """Record ``(handler, entry the handler was given, source it received)``."""

    @hg.compute_node
    def answer(ds: hg.TS[source_type], entry_table: str) -> hg.TS[hg.Frame[_Row]]:
        routed.append((source_type.__name__, entry_table, ds.value.table))
        return _ROUTED_FRAME

    @subscriber_impl_from_graph
    def from_graph(
        dce: DataCatalogueEntry, ds: hg.TS[source_type],
        options: hg.TS[dict[str, object]], request_id: hg.TS[int],
        _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
    ):
        hg.null_sink(request_id)

    @subscriber_impl_to_graph
    def to_graph(
        dce: DataCatalogueEntry, ds: hg.TS[source_type],
        options: hg.TS[dict[str, object]], request_id: hg.TS[int],
        _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
    ) -> hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[hg.SCHEMA]]]]:
        return hg.combine[
            hg.TSB[hg.stream.Stream[hg.stream.Data[hg.Frame[_schema]]]]
        ](
            status=StreamStatus.OK,
            status_msg="",
            values=answer(ds, dce.store.table),
            timestamp=hg.MIN_DT,
        )


_ROUTED = []
_routing_subscriber(_SourceA, _ROUTED)
_routing_subscriber(_SourceB, _ROUTED)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("sources, handlers", [
    ((_SourceA, _SourceB), ("_SourceA", "_SourceB")),
    ((_SourceA, _SubSourceA), ("_SourceA", "_SourceA")),
], ids=["two_types", "subclass"])
def test_subscribe_uses_the_source_its_options_select(
    monkeypatch, sources, handlers, reverse,
):
    # The catalogue hands entries out as a set: fix the order they are wired in.
    entries_for = DataCatalogue.get_entries_for_store_type
    monkeypatch.setattr(
        DataCatalogue, "get_entries_for_store_type",
        lambda self, schema, store_type: sorted(
            entries_for(self, schema, store_type),
            key=lambda entry: entry.store.table, reverse=reverse))
    _ROUTED.clear()

    @hg.graph
    def app(options: hg.TS[object]):
        hg.register_adaptor("data-catalogue", subscribe_adaptor_impl)
        hg.null_sink(subscribe[_Row]("rows", options))

    with hg.GlobalContext(hg.GlobalState()), DataCatalogue() as catalogue:
        for name, source_type in zip("ab", sources):
            catalogue.add_entry(DataCatalogueEntry[source_type](
                _Row, "rows", frozendict({name: StringScope()}),
                source_type(source_path="memory", table=name)))
        # One client moves from the first source to the second and back.
        hg.eval_node(app, [{"a": "x"}, None, {"b": "x"}, None, {"a": "x"}])

    assert _ROUTED == [
        (handlers[0], "a", "a"), (handlers[1], "b", "b"), (handlers[0], "a", "a")]


def test_subscribe_packs_heterogeneous_live_options():
    from hgraph.adaptors.data_catalogue.subscribe import _options_port

    @hg.graph
    def app(
        start: hg.TS[datetime], poll: hg.TS[bool],
    ) -> hg.TS[dict[str, object]]:
        return _options_port(None, {"start": start, "poll": poll})

    start = datetime(2026, 9, 4)
    assert hg.eval_node(app, [start], [True]) == [
        {"start": start, "poll": True}
    ]


def test_subscribe_waits_for_all_live_options():
    from hgraph.adaptors.data_catalogue.subscribe import _options_port

    @hg.graph
    def app(
        start: hg.TS[datetime], poll: hg.TS[bool],
    ) -> hg.TS[dict[str, object]]:
        return _options_port(None, {"start": start, "poll": poll})

    start = datetime(2026, 9, 4)
    assert hg.eval_node(app, [start, None], [None, True]) == [
        None,
        {"start": start, "poll": True},
    ]


def test_subscriber_handler_requires_concrete_source_annotation():
    from hgraph.adaptors.data_catalogue.subscribe import subscriber_impl_to_graph

    with pytest.raises(TypeError, match=r"ds must be TS\[DataSource subclass\]"):
        @subscriber_impl_to_graph
        def untyped_source(dce, ds, options, request_id):
            pass


def test_catalogue_publish_routes_all_matching_sinks():
    writes = []

    from hgraph.adaptors.data_catalogue.publish import (
        publish_impl_from_graph, publish_impl_to_graph,
    )

    @hg.compute_node
    def capture_write(
        data: hg.TS[hg.Frame[_Row]], options: hg.TS[dict[str, object]],
    ) -> hg.TS[datetime]:
        writes.append((data.value, options.value))
        return hg.MIN_DT

    @publish_impl_from_graph
    def publish_test_from_graph(
        dce: DataCatalogueEntry, data_sink: hg.TS[_Sink],
        options: hg.TS[dict[str, object]], request_id: hg.TS[int],
        data: hg.TS[hg.Frame[hg.SCHEMA]],
        _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
    ):
        hg.null_sink(request_id)

    @publish_impl_to_graph
    def publish_test_to_graph(
        dce: DataCatalogueEntry, data_sink: hg.TS[_Sink],
        options: hg.TS[dict[str, object]], request_id: hg.TS[int],
        data: hg.TS[hg.Frame[hg.SCHEMA]],
        _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
    ) -> hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]:
        return hg.combine[hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]](
            status=StreamStatus.OK,
            status_msg="",
            values=capture_write(data, options),
            timestamp=hg.MIN_DT,
        )

    frame = pa.table({"name": ["a"], "value": [1]})

    @hg.graph
    def app():
        hg.register_adaptor("data-catalogue-publish", publish_adaptor_impl)
        data = hg.const(frame, tp=hg.TS[hg.Frame[_Row]])
        hg.null_sink(publish("rows", data, partition="frame"))
        hg.null_sink(publish(
            "rows", data,
            hg.const({"partition": "dict"}, tp=hg.TS[dict[str, object]]),
        ))
        hg.null_sink(publish(
            "rows", hg.const(_Row("b", 2), tp=hg.TS[_Row]), partition="row"))

    catalogue = DataCatalogue()
    with hg.GlobalContext(hg.GlobalState()):
        with catalogue:
            catalogue.add_entry(DataCatalogueEntry[_Sink](
                _Row,
                "rows",
                frozendict(partition=StringScope()),
                _Sink(
                    sink_path="memory",
                    table="rows",
                ),
            ))
            hg.run_graph(app)

    assert sorted(
        (write[0].column("name")[0].as_py(),
         write[0].column("value")[0].as_py(), write[1]["partition"])
        for write in writes
    ) == [("a", 1, "dict"), ("a", 1, "frame"), ("b", 2, "row")]


@dataclass(frozen=True)
class _SinkA(DataSink):
    table: str


@dataclass(frozen=True)
class _SinkB(DataSink):
    table: str


@dataclass(frozen=True)
class _SubSinkA(_SinkA):
    """Has no publisher of its own, so ``_SinkA``'s serves it."""


def _routing_publisher(sink_type, routed):
    """Record ``(handler, table, region of the entry each handler was given)``."""

    def region(dce):
        return dce.scope["region"].default()

    @hg.sink_node
    def sent(sink: hg.TS[sink_type], region: str):
        routed.append(("from_graph", sink_type.__name__, sink.value.table, region))

    @hg.compute_node
    def written(sink: hg.TS[sink_type], region: str) -> hg.TS[datetime]:
        routed.append(("to_graph", sink_type.__name__, sink.value.table, region))
        return hg.MIN_DT

    @publish_impl_from_graph
    def from_graph(
        dce: DataCatalogueEntry, data_sink: hg.TS[sink_type],
        options: hg.TS[dict[str, object]], request_id: hg.TS[int],
        data: hg.TS[hg.Frame[hg.SCHEMA]],
        _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
    ):
        sent(data_sink, region(dce))

    @publish_impl_to_graph
    def to_graph(
        dce: DataCatalogueEntry, data_sink: hg.TS[sink_type],
        options: hg.TS[dict[str, object]], request_id: hg.TS[int],
        data: hg.TS[hg.Frame[hg.SCHEMA]],
        _schema: type[hg.SCHEMA] = hg.AUTO_RESOLVE,
    ) -> hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]:
        return hg.combine[hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]](
            status=StreamStatus.OK,
            status_msg="",
            values=written(data_sink, region(dce)),
            timestamp=hg.MIN_DT,
        )


@dataclass(frozen=True)
class _Region(StringScope):
    value: str = ""

    def default(self):
        return self.value


_ROUTED_WRITES = []
_routing_publisher(_SinkA, _ROUTED_WRITES)
_routing_publisher(_SinkB, _ROUTED_WRITES)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("entries", "handlers"),
    [
        ([("trades", _SinkA("db", "t")), ("quotes", _SinkA("db", "q"))], ("_SinkA", "_SinkA")),
        ([("trades", _SinkA("db", "t")), ("quotes", _SinkB("db", "q"))], ("_SinkA", "_SinkB")),
        ([("trades", _SinkA("db", "t")), ("trades", _SinkB("db", "q"))], ("_SinkA", "_SinkB")),
        ([("trades", _SinkA("db", "t")), ("trades", _SubSinkA("db", "q"))], ("_SinkA", "_SinkA")),
    ],
    ids=["one_type", "two_types", "one_dataset_two_types", "one_dataset_subclass"],
)
def test_catalogue_publish_keeps_entries_with_one_sink_path_apart(
    monkeypatch, entries, handlers, reverse,
):
    _ROUTED_WRITES.clear()
    entries = [
        DataCatalogueEntry[type(sink)](
            _Row, dataset, frozendict(region=_Region(f"region-{sink.table}")), sink)
        for dataset, sink in entries
    ]
    # The catalogue returns a set. Fix the order the cases are built in, so that
    # the test does not depend on PYTHONHASHSEED.
    wiring_order = entries[::-1] if reverse else entries
    get_entries = DataCatalogue.get_entries_for_store_type
    monkeypatch.setattr(
        DataCatalogue, "get_entries_for_store_type",
        lambda self, schema, store_type: sorted(
            get_entries(self, schema, store_type), key=wiring_order.index))

    @hg.graph
    def app():
        hg.register_adaptor("data-catalogue-publish", publish_adaptor_impl)
        data = hg.const(_ROUTED_FRAME, tp=hg.TS[hg.Frame[_Row]])
        for dataset in sorted({entry.dataset for entry in entries}):
            hg.null_sink(publish(dataset, data))

    with hg.GlobalContext(hg.GlobalState()):
        with DataCatalogue() as catalogue:
            for entry in entries:
                catalogue.add_entry(entry)
            hg.run_graph(app)

    assert sorted(_ROUTED_WRITES) == sorted(
        (direction, handler, entry.store.table, f"region-{entry.store.table}")
        for direction in ("from_graph", "to_graph")
        for handler, entry in zip(handlers, entries)
    )


def test_catalogue_scope_error_names_every_store_on_one_path():
    catalogue = DataCatalogue()
    for sink in (_SinkA("db", "t"), _SinkB("db", "q")):
        catalogue.add_entry(DataCatalogueEntry[type(sink)](
            _Row, "trades", frozendict(region=StringScope()), sink))
    with pytest.raises(ValueError, match="no data catalogue entry") as error:
        catalogue.matching_entries(_Row, "trades", DataSink, {"region": 1})
    assert "_SinkA" in str(error.value) and "_SinkB" in str(error.value)


def test_catalogue_publish_without_matching_sink_completes_as_noop():
    responses = []
    response_type = hg.TSB[hg.stream.Stream[hg.stream.Data[datetime]]]

    @hg.sink_node
    def capture(response: response_type):
        if response.status.value is StreamStatus.OK and response["values"].valid:
            responses.append((response.status.value, response.status_msg.value,
                              response["values"].value))

    @hg.graph
    def app():
        hg.register_adaptor("data-catalogue-publish", publish_adaptor_impl)
        data = hg.const(_ROUTED_FRAME, tp=hg.TS[hg.Frame[_Row]])
        capture(publish[_Row]("rows", data))

    with hg.GlobalContext(hg.GlobalState()):
        with DataCatalogue() as catalogue:
            catalogue.add_entry(DataCatalogueEntry[_Source](
                _Row,
                "rows",
                frozendict(),
                _Source(source_path="memory", table="rows"),
            ))
            hg.run_graph(app)

    assert responses == [(StreamStatus.OK, "", hg.MIN_DT)]
