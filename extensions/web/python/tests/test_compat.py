"""Parity smoke tests for the released tornado server surface on the native
transport.

Every test is a single real-time graph that is both the compatibility server
and its own client: the compat handler answers a request issued by
``web_http_request`` in the same graph, so what is asserted is what actually
crossed a socket.  The client waits for the server's own stats stream to report
a listening port before it sends, which is why the server is registered with a
non-zero ``stats_interval_ms``.
"""

import time
import uuid
from datetime import timedelta

import pytest

import hgraph as hg

try:
    import hgraph_web as web
    from hgraph_web import compat
except ImportError as error:  # pragma: no cover - exercised without the wheel
    pytest.skip(
        f"the hgraph-web native module is not importable: {error}",
        allow_module_level=True,
    )


@pytest.fixture(autouse=True)
def isolated_handler_registry(monkeypatch):
    """The released handler registries are module-global and are never emptied.

    A handler declared by one test would therefore be auto-wired into every
    later test's graph; the registries are restored per test instead.
    """
    monkeypatch.setattr(compat, "_HTTP_SERVER_HANDLERS", {})
    monkeypatch.setattr(compat, "_WEBSOCKET_SERVER_HANDLERS", {})


def _server_config():
    """Bind ephemerally on loopback only after routes are published.

    ``bind_deferred=True`` prevents the listener from binding or publishing a
    non-zero ``listening_port`` before the graph's route-registration sink has
    applied the handler routes (an early stats tick during slow graph startup
    would otherwise trigger the client before Cycle 1 installs routes, yielding
    a transport 404 with zero handler observations).  ``bind_address="127.0.0.1"``
    with ``port=0`` delegates port selection atomically to the OS, avoiding
    probe-close-bind races and wildcard ``SO_REUSEADDR`` shadowing on macOS.
    The short drains keep teardown from dominating the suite.
    """

    return web.WebServerConfig(
        bind_address="127.0.0.1",
        bind_deferred=True,
        stats_interval_ms=50,
        shutdown_drain_timeout_ms=250,
    )


def _client_config():
    return web.WebClientConfig(shutdown_drain_timeout_ms=250)


@pytest.fixture
def unique_route_id():
    """Per-test opaque token for unique route paths and handler provenance."""
    return uuid.uuid4().hex[:12]


def _call(target, *, method=None, headers=(), body=b"", extra=None):
    """Register the compat server on an ephemeral port and make one client call.

    ``extra`` is wired inside the graph, for handlers that the released adaptor
    requires to be wired explicitly.
    """
    method = web.HttpMethod.GET if method is None else method
    service_path = compat.compat_service_path(0)
    observed = []
    failures = []
    sent_ports = []

    @hg.compute_node
    def client_request(
        stats: hg.TS[web.WebServerStats],
    ) -> hg.TS[web.HttpClientRequest]:
        listening_port = stats.value.listening_port
        if listening_port == 0 or sent_ports:
            return None
        sent_ports.append(listening_port)
        return web.HttpClientRequest(
            method,
            f"http://127.0.0.1:{listening_port}{target}",
            headers=tuple(headers),
            body=body,
        )

    @hg.sink_node
    def capture(
        response: hg.TS[web.HttpResponse], _api: hg.EvaluationEngineApi = None
    ):
        observed.append(response.value)
        _api.request_engine_stop()

    @hg.sink_node
    def capture_failure(
        failure: hg.TS[web.WebTransportError], _api: hg.EvaluationEngineApi = None
    ):
        failures.append(failure.value)
        _api.request_engine_stop()

    @hg.graph
    def app():
        compat.register_http_server_adaptor(0, _server_config())
        web.register_web_client(_client_config(), path="api")
        if extra is not None:
            extra()
        result = web.web_http_request(
            client_request(web.web_server_stats(path=service_path)), path="api"
        )
        capture(result["response"])
        capture_failure(result["failure"])

    hg.run_graph(
        app,
        run_mode=hg.EvaluationMode.REAL_TIME,
        end_time=hg.utc_now() + timedelta(seconds=20),
    )

    assert failures == [], f"transport failure on port {sent_ports}: {failures}"
    assert len(sent_ports) == 1 and sent_ports[0] > 0, (
        f"expected one request after server bind, sent_ports={sent_ports}"
    )
    assert len(observed) == 1, (
        f"expected one response on port {sent_ports[0]}, saw {observed}"
    )
    return observed[0]


def _header(response, name):
    return next(
        (
            header.value
            for header in response.headers
            if header.name.lower() == name.lower()
        ),
        None,
    )


def _format_exchange(response, received) -> str:
    return (
        f"status={response.status}, headers={response.headers!r}, "
        f"body={response.body!r}, received_count={len(received)}, "
        f"received={received!r}"
    )


def test_a_single_request_handler_answers_a_real_http_get(unique_route_id):
    received = []

    @compat.http_server_handler(url=f"/compat-echo-{unique_route_id}/(.*)")
    @hg.compute_node
    def handler(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
        received.append(request.value)
        return compat.HttpResponse(
            status_code=200,
            headers={"Content-Type": "text/plain"},
            body=f"handled:{unique_route_id}:{request.value.url_parsed_args[0]}".encode(),
        )

    response = _call(f"/compat-echo-{unique_route_id}/item")

    assert response.status == 200, _format_exchange(response, received)
    assert response.body == f"handled:{unique_route_id}:item".encode(), _format_exchange(
        response, received
    )
    assert _header(response, "content-type") == "text/plain"
    assert len(received) == 1, _format_exchange(response, received)
    assert isinstance(received[0], compat.HttpGetRequest)
    # ``url`` is the registered route pattern, never the requested path.
    assert received[0].url == f"/compat-echo-{unique_route_id}/(.*)"
    assert received[0].auth == ("Anonymous", "Anonymous")


def test_a_positional_capture_arrives_in_url_parsed_args(unique_route_id):
    received = []

    @compat.http_server_handler(url=f"/compat-greet-{unique_route_id}/(\\w+)/(\\w+)")
    @hg.compute_node
    def handler(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
        received.append(request.value)
        return compat.HttpResponse(
            status_code=200,
            body=f"{unique_route_id}:{':'.join(request.value.url_parsed_args)}".encode(),
        )

    response = _call(f"/compat-greet-{unique_route_id}/hello/world")

    assert response.status == 200, _format_exchange(response, received)
    assert response.body == f"{unique_route_id}:hello:world".encode(), _format_exchange(
        response, received
    )
    assert len(received) == 1, _format_exchange(response, received)
    assert received[0].url_parsed_args == ("hello", "world")
    # No content type set by the handler: tornado's RequestHandler default.
    assert _header(response, "content-type") == "text/html; charset=UTF-8"


def test_duplicate_request_headers_collapse_to_one_entry(unique_route_id):
    """The released header collapse is the contract, defect and all."""
    received = []

    @compat.http_server_handler(url=f"/compat-headers-{unique_route_id}")
    @hg.compute_node
    def handler(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
        received.append(request.value)
        return compat.HttpResponse(
            status_code=200,
            headers={"X-Compat-Test-Token": unique_route_id},
            body=f"handled:{unique_route_id}".encode(),
        )

    response = _call(
        f"/compat-headers-{unique_route_id}?tag=a&tag=b&flag",
        headers=(
            web.WebHeader("x-hgraph-test", "first"),
            web.WebHeader("x-hgraph-test", "second"),
        ),
    )

    assert response.status == 200, _format_exchange(response, received)
    assert _header(response, "x-compat-test-token") == unique_route_id, _format_exchange(
        response, received
    )
    assert response.body == f"handled:{unique_route_id}".encode(), _format_exchange(
        response, received
    )
    assert len(received) == 1, _format_exchange(response, received)
    headers = received[0].headers
    matching = [name for name in headers if name.lower() == "x-hgraph-test"]
    assert matching == ["X-Hgraph-Test"], f"expected one entry, saw {matching}"
    assert headers["X-Hgraph-Test"] == "first,second"
    # Multi-valued query parameters are concatenated with no separator.
    assert received[0].query == {"tag": "ab", "flag": ""}


def test_a_keyed_batch_handler_receives_and_answers_by_request_id(unique_route_id):
    received = []

    @compat.http_server_handler(url=f"/compat-batch-{unique_route_id}")
    @hg.compute_node
    def handler(
        request: hg.TSD[int, hg.TS[compat.HttpRequest]],
    ) -> hg.TSD[int, hg.TS[compat.HttpResponse]]:
        responses = {}
        for request_id, value in request.modified_items():
            received.append(value.value)
            responses[request_id] = compat.HttpResponse(
                status_code=201,
                body=f"batched:{unique_route_id}:{len(received)}".encode(),
            )
        return responses

    response = _call(
        f"/compat-batch-{unique_route_id}",
        method=web.HttpMethod.POST,
        body=b"payload",
    )

    assert response.status == 201, _format_exchange(response, received)
    assert response.body == f"batched:{unique_route_id}:1".encode(), _format_exchange(
        response, received
    )
    assert len(received) == 1, _format_exchange(response, received)
    assert isinstance(received[0], compat.HttpPostRequest)
    assert received[0].body == "payload"


def test_distinct_route_requests_in_one_cycle_remain_keyed():
    """Burst delivery must not collapse requests matched by separate patterns."""

    bare = web.HttpServerRequest(
        request_id=101,
        connection_id=1,
        stream_id=1,
        request=web.HttpRequest(web.HttpMethod.GET, path="/rest"),
        peer=web.WebPeer(),
    )
    captured = web.HttpServerRequest(
        request_id=202,
        connection_id=2,
        stream_id=3,
        request=web.HttpRequest(
            web.HttpMethod.GET,
            path="/rest/item",
            path_params=(web.WebParam("arg0", "item"),),
        ),
        peer=web.WebPeer(),
    )

    [converted] = hg.eval_node(
        compat._to_compat_requests,
        [{101: bare, 202: captured}],
        url="/rest/?(.*)",
        captures=1,
    )

    assert set(converted) == {"requests"}
    requests = converted["requests"]
    assert set(requests) == {101, 202}
    assert requests[101].url_parsed_args == ("",)
    assert requests[202].url_parsed_args == ("item",)


def test_a_keyed_auxiliary_output_stays_observable(unique_route_id):
    audits = []

    class HandlerOutput(hg.TimeSeriesSchema):
        response: hg.TS[compat.HttpResponse]
        audit: hg.TS[str]

    @compat.http_server_handler(url=f"/compat-aux-{unique_route_id}")
    @hg.compute_node
    def handler(
        request: hg.TSD[int, hg.TS[compat.HttpRequest]],
    ) -> hg.TSD[int, hg.TSB[HandlerOutput]]:
        return {
            request_id: {
                "response": compat.HttpResponse(
                    status_code=202, body=f"handled:{value.value.url}".encode()
                ),
                "audit": type(value.value).__name__,
            }
            for request_id, value in request.modified_items()
        }

    @hg.sink_node
    def capture_audit(audit: hg.TSD[int, hg.TS[str]]) -> None:
        audits.extend(value.value for _, value in audit.modified_items())

    def wire_handler():
        # Wiring a handler twice in one graph is idempotent, as released.
        first = handler()
        assert handler() is first
        capture_audit(first.audit)

    # An auxiliary-output handler is never auto-wired: the released adaptor
    # requires it to be called so the rest of its output stays observable.
    assert handler.auto_wire is False
    response = _call(f"/compat-aux-{unique_route_id}", extra=wire_handler)

    assert response.status == 202, _format_exchange(response, audits)
    assert response.body == f"handled:/compat-aux-{unique_route_id}".encode()
    assert audits == ["HttpGetRequest"]


def test_an_explicit_adaptor_client_serves_its_own_route(unique_route_id):
    """The advanced tier: a route wired through ``http_server_adaptor``.

    The client is discovered by the registered implementation, which serves the
    route from the same compatibility server the handlers use.
    """
    route = f"/compat-adaptor-{unique_route_id}/(.*)"
    received = []

    @hg.compute_node
    def handle(
        requests: hg.TSD[int, hg.TS[compat.HttpRequest]],
    ) -> hg.TSD[int, hg.TS[compat.HttpResponse]]:
        responses = {}
        for request_id, request in requests.modified_items():
            received.append(request.value)
            responses[request_id] = compat.HttpResponse(
                status_code=203,
                body=f"{unique_route_id}:{request.value.url_parsed_args[0]}".encode(),
            )
        return responses

    def wire_adaptor():
        feedback = hg.feedback(hg.TSD[int, hg.TS[compat.HttpResponse]])
        feedback(handle(compat.http_server_adaptor(feedback(), path=route)))

    response = _call(
        f"/compat-adaptor-{unique_route_id}/widget",
        extra=wire_adaptor,
    )

    assert response.status == 203, _format_exchange(response, received)
    assert response.body == f"{unique_route_id}:widget".encode(), _format_exchange(
        response, received
    )
    assert [type(value) for value in received] == [compat.HttpGetRequest], (
        _format_exchange(response, received)
    )
    assert received[0].url == route


def test_an_unimplemented_method_is_answered_405(unique_route_id):
    called = []

    @compat.http_server_handler(url=f"/compat-405-{unique_route_id}")
    @hg.compute_node
    def handler(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
        called.append(request.value)
        return compat.HttpResponse(status_code=200)

    response = _call(
        f"/compat-405-{unique_route_id}",
        method=web.HttpMethod.OPTIONS,
    )

    assert response.status == 405, _format_exchange(response, called)
    assert _header(response, "allow") == "GET, POST, PUT, DELETE"
    assert called == []


def test_deferred_bind_waits_for_route_registration_before_publishing_port(
    unique_route_id,
):
    """Slow graph start must not publish a bound port before routes are applied.

    Regression for hgraph#1966: ``HttpServeService`` applies routes on Cycle 1
    while ``web_server_stats`` ticks on Cycle 0.  Without ``bind_deferred=True``,
    a graph start longer than ``stats_interval_ms`` fires a stats sample with a
    non-zero port before Cycle 1 runs, letting the client hit a transport 404
    with zero handler observations.
    """
    received = []
    observed = []
    failures = []
    sent_ports = []

    @compat.http_server_handler(url=f"/compat-deferred-{unique_route_id}")
    @hg.compute_node
    def handler(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
        received.append(request.value)
        return compat.HttpResponse(
            status_code=200,
            headers={"X-Compat-Test-Token": unique_route_id},
            body=f"handled:{unique_route_id}".encode(),
        )

    @hg.sink_node
    def slow_start_sink(x: hg.TS[int]):
        del x

    @slow_start_sink.start
    def _slow_start():
        # Exceed stats_interval_ms (50ms) during graph.start() so the stats
        # timer fires before Cycle 0 begins.
        time.sleep(0.08)

    @hg.compute_node
    def client_request(
        stats: hg.TS[web.WebServerStats],
        _api: hg.EvaluationEngineApi = None,
    ) -> hg.TS[web.HttpClientRequest]:
        listening_port = stats.value.listening_port
        if listening_port == 0 or sent_ports:
            return None
        sent_ports.append(listening_port)
        # Widen the Cycle 0 -> Cycle 1 boundary so a premature Cycle 0 request
        # would deterministically reach the server before Cycle 1 applies routes.
        _api.add_after_evaluation_notification(lambda: time.sleep(0.02))
        return web.HttpClientRequest(
            web.HttpMethod.GET,
            f"http://127.0.0.1:{listening_port}/compat-deferred-{unique_route_id}",
        )

    @hg.sink_node
    def capture(
        response: hg.TS[web.HttpResponse], _api: hg.EvaluationEngineApi = None
    ):
        observed.append(response.value)
        _api.request_engine_stop()

    @hg.sink_node
    def capture_failure(
        failure: hg.TS[web.WebTransportError], _api: hg.EvaluationEngineApi = None
    ):
        failures.append(failure.value)
        _api.request_engine_stop()

    @hg.graph
    def app():
        compat.register_http_server_adaptor(0, _server_config())
        web.register_web_client(_client_config(), path="api")
        slow_start_sink(hg.const(1))
        result = web.web_http_request(
            client_request(web.web_server_stats(path=compat.compat_service_path(0))),
            path="api",
        )
        capture(result["response"])
        capture_failure(result["failure"])

    hg.run_graph(
        app,
        run_mode=hg.EvaluationMode.REAL_TIME,
        end_time=hg.utc_now() + timedelta(seconds=20),
    )

    assert failures == [], f"transport failure on port {sent_ports}: {failures}"
    assert len(observed) == 1, f"expected one response, saw {observed}"
    response = observed[0]
    assert response.status == 200, _format_exchange(response, received)
    assert _header(response, "x-compat-test-token") == unique_route_id, _format_exchange(
        response, received
    )
    assert response.body == f"handled:{unique_route_id}".encode(), _format_exchange(
        response, received
    )
    assert len(received) == 1, _format_exchange(response, received)


def test_translating_a_tornado_pattern_rejects_what_it_cannot_map():
    def patterns(url):
        return compat._translate_pattern(url).patterns

    assert patterns("/echo/(.*)") == ("/echo/*arg0",)
    assert patterns("^/echo/(.*)$") == ("/echo/*arg0",)
    assert patterns(r"/a/(\w+)/b/([^/]+)") == ("/a/{arg0}/b/{arg1}",)
    assert patterns("/plain") == ("/plain",)
    # The released REST route: an optional separator before the capture, which
    # one native pattern cannot express.
    assert patterns("/rest/?(.*)") == ("/rest/*arg0", "/rest")
    assert compat._translate_pattern("/rest/?(.*)").captures == 1

    with pytest.raises(ValueError, match="whole path segment"):
        compat._translate_pattern("/prefix-(.*)")
    with pytest.raises(ValueError, match="named or non-capturing"):
        compat._translate_pattern("/(?P<name>.*)")
    with pytest.raises(ValueError, match="unsupported regular-expression"):
        compat._translate_pattern("/items*")
    with pytest.raises(ValueError, match="separator before a trailing capture"):
        compat._translate_pattern("/items?/x")


def test_an_invalid_handler_signature_is_rejected_at_declaration():
    with pytest.raises(TypeError, match="requires a 'request'"):

        @compat.http_server_handler(url="/invalid/missing-request")
        def missing_request(value: hg.TS[int]) -> hg.TS[compat.HttpResponse]:
            return value

    with pytest.raises(TypeError, match="HTTP handler request must be"):

        @compat.http_server_handler(url="/invalid/request-type")
        def wrong_request(request: hg.TS[int]) -> hg.TS[compat.HttpResponse]:
            return request

    with pytest.raises(TypeError, match="HTTP handler output must be"):

        @compat.http_server_handler(url="/invalid/response-type")
        def wrong_response(request: hg.TS[compat.HttpRequest]) -> hg.TS[int]:
            return request


def test_wiring_a_handler_before_registering_the_server_is_an_error(unique_route_id):
    @compat.http_server_handler(url=f"/compat-unregistered-{unique_route_id}")
    @hg.compute_node
    def handler(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
        return compat.HttpResponse(status_code=200)

    @hg.graph
    def app() -> None:
        handler()

    with pytest.raises(RuntimeError, match="register_http_server_adaptor"):
        hg.run_graph(app, end_time=hg.utc_now() + timedelta(seconds=1))


def test_a_websocket_handler_echoes_a_frame_per_connection(unique_route_id):
    connected = []
    observed = []
    sent_ports = []

    @compat.websocket_server_handler(url=f"/compat-ws-{unique_route_id}")
    @hg.compute_node
    def handler(
        request: hg.TSB[compat.WebSocketServerRequest[str]],
    ) -> hg.TSB[compat.WebSocketResponse[str]]:
        if request["connect_request"].modified:
            connected.append(request["connect_request"].value)
            return {"connect_response": True}
        return {"message": f"echo:{unique_route_id}:{request['messages'].value[0]}"}

    @hg.compute_node
    def client_key(
        stats: hg.TS[web.WebServerStats],
    ) -> hg.TS[web.WsClientKey]:
        listening_port = stats.value.listening_port
        if listening_port == 0 or sent_ports:
            return None
        sent_ports.append(listening_port)
        return web.WsClientKey(
            f"ws://127.0.0.1:{listening_port}/compat-ws-{unique_route_id}"
        )

    @hg.compute_node
    def hello(event: hg.TS[web.WsEvent]) -> hg.TS[web.WsFrame]:
        if event.value.state != web.WsConnectionState.OPEN:
            return None
        return web.WsFrame.text_frame("ping")

    @hg.sink_node
    def capture(frame: hg.TS[web.WsFrame], _api: hg.EvaluationEngineApi = None):
        observed.append(frame.value)
        _api.request_engine_stop()

    @hg.graph
    def app():
        compat.register_websocket_server_adaptor(0, _server_config())
        web.register_web_client(_client_config(), path="api")
        key = client_key(
            web.web_server_stats(path=compat.compat_service_path(0))
        )
        client = web.web_ws_connect(key, path="api")
        web.web_ws_client_send(key, hello(client["event"]), path="api")
        capture(client["frame"])

    hg.run_graph(
        app,
        run_mode=hg.EvaluationMode.REAL_TIME,
        end_time=hg.utc_now() + timedelta(seconds=20),
    )

    assert len(connected) == 1, f"connected={connected!r}, observed={observed!r}"
    assert connected[0].url == f"/compat-ws-{unique_route_id}"
    assert [frame.text for frame in observed] == [f"echo:{unique_route_id}:ping"]


def test_a_rejected_websocket_connection_is_closed(unique_route_id):
    """The native transport upgrades before the graph sees the connection.

    A ``connect_response`` of ``False`` therefore closes an accepted socket
    instead of refusing the handshake — the deviation recorded in compat's
    parity notes.
    """
    connected = []
    states = []
    sent_ports = []

    @compat.websocket_server_handler(url=f"/compat-ws-deny-{unique_route_id}")
    @hg.compute_node
    def handler(
        request: hg.TSB[compat.WebSocketServerRequest[str]],
    ) -> hg.TSB[compat.WebSocketResponse[str]]:
        if request["connect_request"].modified:
            connected.append(request["connect_request"].value)
            return {"connect_response": False}
        return None

    @hg.compute_node
    def client_key(stats: hg.TS[web.WebServerStats]) -> hg.TS[web.WsClientKey]:
        listening_port = stats.value.listening_port
        if listening_port == 0 or sent_ports:
            return None
        sent_ports.append(listening_port)
        return web.WsClientKey(
            f"ws://127.0.0.1:{listening_port}/compat-ws-deny-{unique_route_id}"
        )

    @hg.sink_node
    def capture(event: hg.TS[web.WsEvent], _api: hg.EvaluationEngineApi = None):
        states.append(event.value.state)
        if event.value.state != web.WsConnectionState.OPEN:
            _api.request_engine_stop()

    @hg.graph
    def app():
        compat.register_websocket_server_adaptor(0, _server_config())
        web.register_web_client(_client_config(), path="api")
        client = web.web_ws_connect(
            client_key(
                web.web_server_stats(path=compat.compat_service_path(0))
            ),
            path="api",
        )
        capture(client["event"])

    hg.run_graph(
        app,
        run_mode=hg.EvaluationMode.REAL_TIME,
        end_time=hg.utc_now() + timedelta(seconds=20),
    )

    assert len(connected) == 1, (
        f"connected={connected!r}, states={states!r}, sent_ports={sent_ports!r}"
    )
    assert len(states) >= 2, f"states={states!r}, sent_ports={sent_ports!r}"
    assert states[0] == web.WsConnectionState.OPEN
    assert states[-1] != web.WsConnectionState.OPEN
