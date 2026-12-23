"""What a client sends must never stop the graph that serves it.

Each test runs one real server and a raw-socket client: the point is input that
no well-behaved client library would send.  The last exchange of every script
is a good one, so a graph that stopped, or a handler that died, fails the test.
"""

from __future__ import annotations

import base64
import socket
import struct
import threading
from dataclasses import dataclass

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

# Every test here serves on a real socket.
pytestmark = pytest.mark.integration

MAX_BODY = 1 << 20
GOOD = b'{"name": "py", "count": 2}'
DEEP = b'{"name": "py", "x": ' + b"[" * 200_000 + b"]" * 200_000 + b"}"


@dataclass(frozen=True)
class Order(hg.CompoundScalar, namespace="hgraph.web.bad_input_tests"):
    name: str = ""
    count: int = 0


@pytest.fixture(autouse=True)
def isolated_handler_registry(monkeypatch):
    monkeypatch.setattr(compat, "_HTTP_SERVER_HANDLERS", {})
    monkeypatch.setattr(compat, "_WEBSOCKET_SERVER_HANDLERS", {})


def _config():
    return web.WebServerConfig(
        bind_address="127.0.0.1",
        port=0,
        bind_deferred=True,
        stats_interval_ms=50,
        max_body_bytes=MAX_BODY,
        shutdown_drain_timeout_ms=250,
    )


def _run(serve, path, client):
    """Serve ``serve()`` on ``path`` and return ``client(port)``'s result."""

    bound = threading.Event()
    port = []
    result = []
    clients = []

    @hg.push_queue(hg.TS[bool])
    def drive(sender):
        def run():
            try:
                bound.wait()
                result.append(client(port[0]))
            except BaseException as error:  # reported by the test's thread
                result.append(error)
            finally:
                sender(True)

        clients.append(threading.Thread(
            target=run, name="bad-input-client", daemon=True))
        clients[0].start()

    @hg.sink_node
    def note_port(stats: hg.TS[web.WebServerStats]):
        if stats.value.listening_port and not port:
            port.append(stats.value.listening_port)
            bound.set()

    @hg.sink_node
    def stop(done: hg.TS[bool], _api: hg.EvaluationEngineApi = None):
        _api.request_engine_stop()

    @hg.graph
    def app():
        serve()
        note_port(web.web_server_stats(path=path))
        stop(drive())

    try:
        hg.run_graph(app, run_mode=hg.EvaluationMode.REAL_TIME)
    finally:
        # A graph that failed has closed its sockets, so the client ends too.
        port.append(0)
        bound.set()
        for thread in clients:
            thread.join()
    if isinstance(result[0], BaseException):
        raise result[0]
    return result[0]


def _connect(port):
    return socket.create_connection(("127.0.0.1", port))


def _request(method, target, body=b"", *, headers=b"", length=None):
    length = len(body) if length is None else length
    return (
        method + b" " + target + b" HTTP/1.1\r\nHost: x\r\n" + headers
        + b"Content-Length: %d\r\n\r\n" % length + body
    )


def _chunked(target, tail):
    return (
        b"POST " + target + b" HTTP/1.1\r\nHost: x\r\n"
        b"Transfer-Encoding: chunked\r\n\r\n" + tail
    )


def _read_answer(stream, *, head=False):
    """The next answer's status and body, or None for no answer."""

    status = stream.readline()
    if not status:
        return None
    length = 0
    while (line := stream.readline()) not in (b"\r\n", b""):
        name, _, value = line.partition(b":")
        if name.lower() == b"content-length":
            length = int(value)
    return int(status.split()[1]), b"" if head else stream.read(length)


def _exchange(port, raw, *, half_close=False):
    """Send one raw request; return the status and body, or None for no answer."""

    with _connect(port) as connection:
        connection.sendall(raw)
        if half_close:
            connection.shutdown(socket.SHUT_WR)
        with connection.makefile("rb") as stream:
            return _read_answer(stream)


def _raw_answer(port, raw):
    """Send one raw request; return all that comes back until the server closes."""

    with _connect(port) as connection:
        connection.sendall(raw)
        with connection.makefile("rb") as stream:
            return stream.read()


def _open_websocket(port, target):
    connection = _connect(port)
    connection.sendall(
        b"GET " + target + b" HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\n"
        b"Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
        b"Sec-WebSocket-Key: " + base64.b64encode(b"0" * 16) + b"\r\n\r\n"
    )
    stream = connection.makefile("rb")
    assert b" 101 " in stream.readline()
    while (line := stream.readline()) != b"\r\n":
        if not line:
            raise ConnectionError("the peer closed during the WebSocket handshake")
    return connection, stream


def _websocket_exchange(port, target, opcode, payload):
    """Send one frame; return the reply's opcode and payload."""

    connection, stream = _open_websocket(port, target)
    with connection, stream:
        assert len(payload) < 126
        connection.sendall(
            bytes([0x80 | opcode, 0x80 | len(payload)]) + bytes(4) + payload)
        head = stream.read(2)
        return head[0] & 0x0F, stream.read(head[1])


TEXT, BINARY, CLOSE = 1, 2, 8


def _closed(code, reason):
    return CLOSE, struct.pack(">H", code) + reason


@hg.compute_node
def _echo(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
    value = request.value
    text = getattr(value, "body", "") + "".join(value.query.values())
    text += value.headers.get("X-Name", "")
    return compat.HttpResponse(status_code=200, body=text.encode())


def _serve_compat():
    @compat.http_server_handler(url="/echo/(.*)")
    @hg.graph
    def echo(request: hg.TS[compat.HttpRequest]) -> hg.TS[compat.HttpResponse]:
        return _echo(request)

    compat.register_http_server_adaptor(0, _config())


def test_http_input_that_cannot_be_read_is_answered():
    too_large = b"x" * (MAX_BODY + 1)
    cases = {
        "body": (_request(b"POST", b"/echo/a", b"\xff\xfe"), 400),
        "utf-16 body": (_request(b"PUT", b"/echo/a", "é".encode("utf-16")), 400),
        "query": (_request(b"GET", b"/echo/a?q=%ff"), 400),
        "raw query": (_request(b"GET", b"/echo/a?q=\xff"), 400),
        "path": (_request(b"GET", b"/echo/%ff"), 400),
        "surrogate path": (_request(b"DELETE", b"/echo/%ed%a0%80"), 400),
        "bad length": (
            b"POST /echo/a HTTP/1.1\r\nHost: x\r\nContent-Length: z\r\n\r\n", 400),
        "bad chunk": (_chunked(b"/echo/a", b"zz\r\nabc\r\n"), 400),
        "too large": (_request(b"POST", b"/echo/a", too_large), 413),
        "too large in chunks": (
            _chunked(b"/echo/a", b"%x\r\n" % len(too_large) + too_large), 413),
        "headers too large": (
            _request(b"GET", b"/echo/a", headers=b"X-A: " + b"x" * 70_000 + b"\r\n"),
            431),
    }

    def client(port):
        answers = {name: _exchange(port, raw) for name, (raw, _) in cases.items()}
        answers["cut off"] = _exchange(
            port, _request(b"POST", b"/echo/a", b"half", length=8), half_close=True)
        answers["cut off chunk"] = _exchange(
            port, _chunked(b"/echo/a", b"8\r\nhalf"), half_close=True)
        good = _exchange(port, _request(b"POST", b"/echo/a", "é".encode()))
        return answers, good

    answers, good = _run(_serve_compat, compat.compat_service_path(0), client)
    expected = {name: status for name, (_, status) in cases.items()}
    expected |= {"cut off": 400, "cut off chunk": 400}
    assert {name: answer and answer[0] for name, answer in answers.items()} == expected
    assert good == (200, "é".encode())


def test_a_header_that_is_not_utf8_is_read_as_latin1():
    def client(port):
        return [
            _exchange(port, _request(
                b"GET", b"/echo/a", headers=b"X-Name: " + value + b"\r\n"))
            for value in ("é".encode("latin-1"), "é".encode())
        ]

    answers = _run(_serve_compat, compat.compat_service_path(0), client)
    assert answers == [(200, "é".encode())] * 2


def test_a_binary_message_that_is_not_text_closes_only_its_connection():
    def serve():
        @hg.compute_node
        def last(messages: hg.TS[tuple[str, ...]]) -> hg.TS[str]:
            return messages.value[-1]

        @compat.websocket_server_handler(url="/chat")
        @hg.graph
        def chat(
            request: hg.TSB[compat.WebSocketServerRequest[str]],
        ) -> hg.TSB[compat.WebSocketResponse[str]]:
            return hg.TSB[compat.WebSocketResponse[str]].from_ts(
                connect_response=hg.const(True), message=last(request.messages))

        compat.register_websocket_server_adaptor(0, _config())

    def client(port):
        return [
            _websocket_exchange(port, b"/chat", BINARY, payload)
            for payload in (b"\xff\xfe", b"ok")
        ]

    assert _run(serve, compat.compat_service_path(0), client) == [
        _closed(1007, b"the message is not UTF-8"), (TEXT, b"ok")]


def test_a_refused_head_request_has_no_body_and_keeps_the_connection():
    def serve():
        @hg.compute_node
        def reply(request: hg.TS[web.HttpServerRequest]) -> hg.TS[web.HttpResponse]:
            return web.HttpResponse(200, body=b"ok")

        @web.http_endpoint(
            web.WebRoute(web.HttpMethod.GET, "/echo/{name}"), path="site")
        @hg.graph
        def echo(request: hg.TS[web.HttpServerRequest]) -> hg.TS[web.HttpResponse]:
            return reply(request)

        web.register_web_server(_config(), path="site")
        echo()

    def client(port):
        with _connect(port) as connection, connection.makefile("rb") as stream:
            connection.sendall(_request(b"HEAD", b"/echo/%ff"))
            refused = _read_answer(stream, head=True)
            connection.sendall(_request(b"GET", b"/echo/a"))
            return refused, _read_answer(stream)

    assert _run(serve, "site", client) == ((400, b""), (200, b"ok"))


def test_a_head_request_that_cannot_be_read_is_answered_without_a_body():
    long = b"x" * 70_000
    cases = {
        "headers too large": (
            _request(b"HEAD", b"/echo/a", headers=b"X-A: " + long + b"\r\n"), 431),
        "target too large": (_request(b"HEAD", b"/echo/" + long), 431),
        "too large": (_request(b"HEAD", b"/echo/a", length=MAX_BODY + 1), 413),
        "bad length": (
            b"HEAD /echo/a HTTP/1.1\r\nHost: x\r\nContent-Length: z\r\n\r\n", 400),
        "bad version": (b"HEAD /echo/a HTTP/x\r\n\r\n", 400),
    }

    def client(port):
        answers = {name: _raw_answer(port, raw) for name, (raw, _) in cases.items()}
        return answers, _exchange(port, _request(b"POST", b"/echo/a", b"ok"))

    answers, good = _run(_serve_compat, compat.compat_service_path(0), client)
    found = {}
    for name, answer in answers.items():
        header, _, body = answer.partition(b"\r\n\r\n")
        found[name] = int(header.split()[1]), body
    assert found == {name: (status, b"") for name, (_, status) in cases.items()}
    assert good == (200, b"ok")


# Not JSON, not text, not an Order, and nested deeper than the native decoder
# can go without exhausting the stack.
BAD_ORDERS = {
    "text": b"not json",
    "empty": b"",
    "array": b"[1]",
    "half": GOOD[:-3],
    "trailing": GOOD + b" x",
    "wrong type": b'{"name": "py", "count": "z"}',
    "half surrogate": b'{"name": "\\ud800"}',
}


def test_request_json_answers_a_bad_body():
    def serve():
        @web.http_endpoint(web.WebRoute(web.HttpMethod.POST, "/order"), path="site")
        @hg.graph
        def order(request: hg.TS[web.HttpServerRequest]) -> hg.TS[web.HttpResponse]:
            return web.json_response(web.request_json(request, Order))

        web.register_web_server(_config(), path="site")
        order()

    bad = BAD_ORDERS | {"not utf-8": b'{"name": "\xff"}', "deep": DEEP}

    def client(port):
        send = lambda body: _exchange(port, _request(b"POST", b"/order", body))
        first = send(GOOD)
        answers = {name: send(body) for name, body in bad.items()}
        return first, answers, send(b'{"name": "\\ud83d\\ude00", "count": 1}')

    first, answers, emoji = _run(serve, "site", client)
    assert first[0] == 200
    assert answers == dict.fromkeys(bad, (400, b"invalid JSON body"))
    assert emoji == (200, '{"name": "😀", "count": 1}'.encode())


def test_ws_json_closes_a_connection_that_sends_bad_json():
    def serve():
        @hg.compute_node
        def sender(frame: hg.TS[web.WsInboundFrame]) -> hg.TS[int]:
            return frame.value.connection_id

        @web.ws_endpoint("/orders", path="site")
        @hg.graph
        def orders(
            frame: hg.TS[web.WsInboundFrame],
        ) -> hg.TSB[web.WsSendRequest]:
            order = web.ws_json(frame, Order)
            return hg.TSB[web.WsSendRequest].from_ts(
                connection_id=sender(frame),
                frame=web.text_frame(hg.to_json(order)),
            )

        web.register_web_server(_config(), path="site")
        orders()

    def client(port):
        send = lambda body: _websocket_exchange(port, b"/orders", TEXT, body)
        return {name: send(body) for name, body in BAD_ORDERS.items()}, send(GOOD)

    answers, good = _run(serve, "site", client)
    assert answers == dict.fromkeys(
        BAD_ORDERS, _closed(1007, b"invalid JSON message"))
    assert good == (TEXT, GOOD)


_PAIR = hg.TSL[hg.TS[int], hg.Size[2]]


@hg.compute_node
def _ticked(pair: _PAIR) -> hg.TS[str]:
    return repr(dict(pair.delta_value))


def test_request_json_publishes_nothing_of_a_body_it_refuses():
    def serve():
        @web.http_endpoint(web.WebRoute(web.HttpMethod.POST, "/pair"), path="site")
        @hg.graph
        def pair(request: hg.TS[web.HttpServerRequest]) -> hg.TS[web.HttpResponse]:
            return web.json_response(_ticked(web.request_json(request, _PAIR)))

        web.register_web_server(_config(), path="site")
        pair()

    def client(port):
        return [_exchange(port, _request(b"POST", b"/pair", body))
                for body in (b'[7, "bad"]', b"[null, 2]", b"[3, null]")]

    # Each request has its own decoder, or shares one: 7 must not be in either.
    assert _run(serve, "site", client) == [
        (400, b"invalid JSON body"), (200, b'"{1: 2}"'), (200, b'"{0: 3}"')]


class _Marked(hg.TimeSeriesSchema):
    n: hg.TS[int]
    xs: hg.TSL[hg.TSS[int], hg.Size[1]]


@hg.compute_node
def _held(value: hg.TSB[_Marked]) -> hg.TS[str]:
    n = value.n.value if value.n.valid else None
    return f"{n} {sorted(value.xs[0].value)}"


def test_request_json_publishes_nothing_before_an_incomplete_set_delta():
    def serve():
        @web.http_endpoint(web.WebRoute(web.HttpMethod.POST, "/marked"), path="site")
        @hg.graph
        def marked(request: hg.TS[web.HttpServerRequest]) -> hg.TS[web.HttpResponse]:
            return web.json_response(_held(web.request_json(request, hg.TSB[_Marked])))

        web.register_web_server(_config(), path="site")
        marked()

    def client(port):
        return [_exchange(port, _request(b"POST", b"/marked", body))
                for body in (b'{"n": 7, "xs": {"modified": {"0": {"added": [9]}}}}',
                             b'{"xs": [[10]]}')]

    # The object for the list holds a canonical set delta without "removed".
    assert _run(serve, "site", client) == [
        (400, b"invalid JSON body"), (200, b'"None [10]"')]


def test_ws_json_publishes_nothing_of_a_message_it_refuses():
    def serve():
        @hg.compute_node
        def sender(frame: hg.TS[web.WsInboundFrame]) -> hg.TS[int]:
            return frame.value.connection_id

        @web.ws_endpoint("/pair", path="site")
        @hg.graph
        def pair(
            frame: hg.TS[web.WsInboundFrame],
        ) -> hg.TSB[web.WsSendRequest]:
            ticked = _ticked(web.ws_json(frame, _PAIR))
            return hg.TSB[web.WsSendRequest].from_ts(
                connection_id=sender(frame), frame=web.text_frame(ticked))

        web.register_web_server(_config(), path="site")
        pair()

    def client(port):
        return [_websocket_exchange(port, b"/pair", TEXT, body)
                for body in (b'[7, "bad"]', b"[null, 2]")]

    assert _run(serve, "site", client) == [
        _closed(1007, b"invalid JSON message"), (TEXT, b"{1: 2}")]


def test_a_decoder_outside_an_endpoint_uses_the_path_it_is_given():
    def serve():
        web.register_web_server(_config(), path="site")
        request = web.web_serve(
            web.WebRoute(web.HttpMethod.POST, "/order"), path="site")["request"]

        @hg.compute_node
        def request_id(request: hg.TS[web.HttpServerRequest]) -> hg.TS[int]:
            return request.value.request_id

        web.web_respond(
            request_id(request),
            web.json_response(web.request_json(request, Order, path="site")),
            path="site",
        )

    def client(port):
        return [_exchange(port, _request(b"POST", b"/order", body))
                for body in (b"x", GOOD)]

    assert _run(serve, "site", client) == [(400, b"invalid JSON body"), (200, GOOD)]


def test_a_peer_that_closes_during_the_websocket_handshake_is_reported():
    with socket.create_server(("127.0.0.1", 0)) as server:
        def answer():
            peer, _ = server.accept()
            with peer:
                peer.recv(65536)
                peer.sendall(b"HTTP/1.1 101 Switching Protocols\r\n")

        thread = threading.Thread(target=answer)
        thread.start()
        with pytest.raises(ConnectionError):
            _open_websocket(server.getsockname()[1], b"/chat")
        thread.join()
