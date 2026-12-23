from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import http.client
import json
import random
import socket
from threading import Event, Thread
import time

from frozendict import frozendict
import pytest

import hgraph as hg
import hgraph_web as web
from hgraph_web import compat
from hgraph.adaptors.tornado._rest_handler import (
    _read_rest_request,
    _SingleRestRequest,
)
from hgraph.adaptors.tornado import (
    _rest_client,
    HttpDeleteRequest,
    HttpGetRequest,
    HttpPostRequest,
    HttpPutRequest,
    HttpRequest,
    HttpResponse,
    RestCreateRequest,
    RestCreateResponse,
    RestDeleteRequest,
    RestDeleteResponse,
    RestListRequest,
    RestListResponse,
    RestReadRequest,
    RestReadResponse,
    RestRequest,
    RestResponse,
    RestResultEnum,
    RestUpdateRequest,
    RestUpdateResponse,
    register_http_server_adaptor,
    register_rest_client,
    rest_handler,
    rest_create,
    rest_delete,
    rest_list,
    rest_read,
    rest_update,
)


URL = "http://localhost/test"


@dataclass(frozen=True)
class MyCS(hg.CompoundScalar):
    a: int
    b: str


# Generic closed-union leaves must be declared before a graph realization is
# frozen. This is the documented closed-union rule, not adaptor test setup.
for _response_type in (
    RestReadResponse[MyCS],
    RestCreateResponse[MyCS],
    RestUpdateResponse[MyCS],
    RestListResponse,
    RestDeleteResponse,
):
    hg.TS[_response_type]


@hg.graph
def _convert_to_request(ts: hg.TS[HttpRequest]) -> hg.TS[RestRequest]:
    return hg.convert[hg.TS[RestRequest]](ts, value_type=MyCS)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (HttpGetRequest(url=URL), RestListRequest(url=URL)),
        (
            HttpGetRequest(url=URL, url_parsed_args=("id1",)),
            RestReadRequest(url=URL, id="id1"),
        ),
        (
            HttpPostRequest(
                url=URL,
                body='{ "id": "id1", "value": { "a": 1, "b": "b" } }',
            ),
            RestCreateRequest[MyCS](
                url=URL,
                id="id1",
                value=MyCS(a=1, b="b"),
            ),
        ),
        (
            HttpPutRequest(
                url=URL,
                url_parsed_args=("id1",),
                body='{ "a": 1, "b": "b" }',
            ),
            RestUpdateRequest[MyCS](
                url=URL,
                id="id1",
                value=MyCS(a=1, b="b"),
            ),
        ),
        (
            HttpDeleteRequest(url=URL, url_parsed_args=("id1",)),
            RestDeleteRequest(url=URL, id="id1"),
        ),
    ],
)
def test_http_request_converts_to_rest_request(value, expected):
    assert hg.eval_node(_convert_to_request, [value]) == [expected]


@hg.graph
def _convert_from_rest_response(
    ts: hg.TS[RestResponse],
) -> hg.TS[HttpResponse]:
    return hg.convert[hg.TS[HttpResponse]](ts)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (
            RestListResponse(status=RestResultEnum.OK, ids=("1", "2")),
            HttpResponse(
                status_code=200,
                headers=frozendict({"Content-Type": "application/json"}),
                body=b'[ "1", "2" ]',
            ),
        ),
        (
            RestReadResponse[MyCS](
                status=RestResultEnum.OK,
                id="1",
                value=MyCS(a=1, b="b"),
            ),
            HttpResponse(
                status_code=200,
                headers=frozendict({"Content-Type": "application/json"}),
                body=b'{ "id": "1", "value": {"a": 1, "b": "b"} }',
            ),
        ),
        (
            RestCreateResponse[MyCS](
                status=RestResultEnum.CREATED,
                id="1",
                value=MyCS(a=1, b="b"),
            ),
            HttpResponse(
                status_code=201,
                headers=frozendict({"Content-Type": "application/json"}),
                body=b'{ "id": "1", "value": {"a": 1, "b": "b"} }',
            ),
        ),
        (
            RestUpdateResponse[MyCS](
                status=RestResultEnum.OK,
                id="1",
                value=MyCS(a=1, b="b"),
            ),
            HttpResponse(
                status_code=200,
                headers=frozendict({"Content-Type": "application/json"}),
                body=b'{ "id": "1", "value": {"a": 1, "b": "b"} }',
            ),
        ),
        (
            RestDeleteResponse(status=RestResultEnum.OK),
            HttpResponse(
                status_code=200,
                headers=frozendict({"Content-Type": "application/json"}),
                body=b"",
            ),
        ),
        (
            RestDeleteResponse(
                status=RestResultEnum.NOT_FOUND,
                reason="Id not found",
            ),
            HttpResponse(
                status_code=404,
                headers=frozendict({"Content-Type": "application/json"}),
                body=b'{ "reason": "Id not found" }',
            ),
        ),
    ],
)
def test_rest_response_converts_to_http_response(value, expected):
    assert hg.eval_node(_convert_from_rest_response, [value]) == [expected]


@hg.graph
def _convert_to_read_response(
    ts: hg.TS[HttpResponse],
) -> hg.TS[RestReadResponse[MyCS]]:
    return hg.convert[hg.TS[RestReadResponse[MyCS]]](ts)


@hg.graph
def _convert_to_create_response(
    ts: hg.TS[HttpResponse],
) -> hg.TS[RestCreateResponse[MyCS]]:
    return hg.convert[hg.TS[RestCreateResponse[MyCS]]](ts)


@hg.graph
def _convert_to_update_response(
    ts: hg.TS[HttpResponse],
) -> hg.TS[RestUpdateResponse[MyCS]]:
    return hg.convert[hg.TS[RestUpdateResponse[MyCS]]](ts)


@pytest.mark.parametrize(
    ("converter", "status_code", "expected_type", "expected_status"),
    [
        (_convert_to_read_response, 200, RestReadResponse, RestResultEnum.OK),
        (
            _convert_to_create_response,
            201,
            RestCreateResponse,
            RestResultEnum.CREATED,
        ),
        (_convert_to_update_response, 200, RestUpdateResponse, RestResultEnum.OK),
    ],
)
def test_http_response_converts_to_typed_rest_response(
    converter,
    status_code,
    expected_type,
    expected_status,
):
    result = hg.eval_node(
        converter,
        [
            HttpResponse(
                status_code=status_code,
                body=b'{"id":"1","value":{"a":1,"b":"b"}}',
            )
        ],
    )
    assert result == [
        expected_type[MyCS](
            status=expected_status,
            id="1",
            value=MyCS(a=1, b="b"),
        )
    ]


@hg.graph
def _convert_to_list_response(
    ts: hg.TS[HttpResponse],
) -> hg.TS[RestListResponse]:
    return hg.convert[hg.TS[RestListResponse]](ts)


@hg.graph
def _convert_to_delete_response(
    ts: hg.TS[HttpResponse],
) -> hg.TS[RestDeleteResponse]:
    return hg.convert[hg.TS[RestDeleteResponse]](ts)


_ID_VALUE_CONVERTERS = (
    _convert_to_read_response,
    _convert_to_create_response,
    _convert_to_update_response,
)


def _converter_id(converter):
    return converter.__name__.removeprefix("_convert_to_").removesuffix("_response")


@pytest.mark.parametrize(
    "converter",
    [_convert_to_list_response, _convert_to_delete_response, *_ID_VALUE_CONVERTERS],
    ids=_converter_id,
)
@pytest.mark.parametrize(
    ("status_code", "body", "status", "reason"),
    [
        (502, b"<html>Bad Gateway</html>", 502, "<html>Bad Gateway</html>"),
        (404, b"no such route", 404, "no such route"),
        (500, b'["x"]', 500, '["x"]'),
        (503, b"", 503, ""),
        (502, b"\xff", 502, "\ufffd"),
        (500, b"[" * 100_000, 500, "[" * 100_000),
        (500, b"{}", 500, "No Reason Provided"),
        (404, b'{"reason": ""}', 404, ""),
        (500, b'{"reason": null}', 500, ""),
        (500, b'{"reason": {"k": 1}}', 500, '{"k": 1}'),
        (500, b'{"reason": "\\ud800"}', 500, "?"),
        # Codes that RestResultEnum does not list.
        (422, b'{"reason": "x"}', 400, "HTTP 422: x"),
        (507, b"full", 500, "HTTP 507: full"),
        (302, b"", 500, "HTTP 302: "),
        (204, b"", 204, ""),
    ],
    ids=lambda value: repr(value)[:44],
)
def test_http_error_response_never_stops_the_graph(
    converter, status_code, body, status, reason,
):
    (result,) = hg.eval_node(
        converter, [HttpResponse(status_code=status_code, body=body)])
    assert (result.status, result.reason) == (RestResultEnum(status), reason)


@pytest.mark.parametrize(
    ("converter", "body"),
    [
        *((_convert_to_list_response, body) for body in (
            b"", b"<html>", b"[1", b"3", b"\xff", b'{"a": 1}', b"[1, 2]",
            b"[null]", b'["\\ud800"]', b"[" * 100_000)),
        *((converter, body) for converter in _ID_VALUE_CONVERTERS for body in (
            b"", b"<html>", b"[1", b"3", b"\xff", b'["a"]',
            b'{"id": 1, "value": {"a": 1, "b": "b"}}',
            b'{"id": "1", "value": {"a": "z", "b": "b"}}',
            b'{"id": "\\ud800", "value": {"a": 1, "b": "b"}}',
            # An object, but as the text of a JSON string.
            json.dumps('{"id": "1", "value": {"a": 1, "b": "b"}}').encode(),
            b"[" * 100_000)),
        *((_convert_to_read_response, body) for body in (
            b"{}", b'{"id": "1"}', b'{"value": {"a": 1, "b": "b"}}',
            b'{"id": "1", "value": null}')),
    ],
    ids=lambda value: _converter_id(value) if callable(value) else repr(value[:44]),
)
def test_http_success_response_with_an_invalid_body_is_an_error(converter, body):
    (result,) = hg.eval_node(converter, [HttpResponse(status_code=200, body=body)])
    assert (result.status, result.reason) == (
        RestResultEnum.BAD_REQUEST, "Invalid response body")


def test_an_incomplete_read_response_does_not_affect_the_next():
    good = b'{"id": "1", "value": {"a": 1, "b": "b"}}'
    results = hg.eval_node(_convert_to_read_response, [
        HttpResponse(status_code=200, body=body) for body in (b'{"id": "x"}', good)])
    assert [result.status for result in results] == [
        RestResultEnum.BAD_REQUEST, RestResultEnum.OK]
    assert results[1].value == MyCS(a=1, b="b")


@pytest.mark.parametrize("converter, status_code", [
    (_convert_to_create_response, 201), (_convert_to_update_response, 200)])
def test_a_write_response_without_the_value_is_still_a_success(converter, status_code):
    (result,) = hg.eval_node(
        converter, [HttpResponse(status_code=status_code, body=b'{"id": "1"}')])
    assert (result.status, result.id, result.value) == (
        RestResultEnum(status_code), "1", None)


def test_http_response_with_an_unlisted_success_code_is_a_success():
    (deleted,) = hg.eval_node(
        _convert_to_delete_response, [HttpResponse(status_code=202, body=b"")])
    (listed,) = hg.eval_node(
        _convert_to_list_response, [HttpResponse(status_code=206, body=b'["a"]')])
    assert deleted.status is RestResultEnum.OK
    assert (listed.status, listed.ids) == (RestResultEnum.OK, ("a",))


_JSON = {"Content-Type": "application/json"}
_FORM = "application/x-www-form-urlencoded"  # what curl -d sends
_GOOD_VALUE = '{"a": 1, "b": "b"}'
_GOOD_ITEM = '{"id": "1", "value": ' + _GOOD_VALUE + "}"
_DEEP = "[" * 200_000 + "]" * 200_000


@hg.graph
def _read_request(ts: hg.TS[HttpRequest]) -> hg.TSB[_SingleRestRequest]:
    for leaf in (RestCreateRequest[MyCS], RestUpdateRequest[MyCS]):
        hg.TS[leaf]
    return _read_rest_request(ts, data_type=MyCS)


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        ("not json", "Invalid request body"),
        ("", "Invalid request body"),
        ("null", "Invalid request body"),
        ("[1]", "Invalid request body"),
        (_GOOD_ITEM[:-3], "Invalid request body"),
        (_GOOD_ITEM + " x", "Invalid request body"),
        ('{"id": 1, "value": {"a": 1, "b": "b"}}', "Invalid request body"),
        ('{"id": "1", "value": {"a": "z", "b": "b"}}', "Invalid request body"),
        ('{"id": "1", "value": {"a": 9e99, "b": "b"}}', "Invalid request body"),
        ('{"id": "\\ud800", "value": {"a": 1, "b": "b"}}', "Invalid request body"),
        ('{"id": "1", "x": ' + _DEEP + "}", "Invalid request body"),
        ("{}", "The request body needs an id and a value"),
        ('{"id": "1"}', "The request body needs an id and a value"),
        ('{"id": "1", "value": null}', "The request body needs an id and a value"),
        ('{"value": {"a": 1, "b": "b"}}', "The request body needs an id and a value"),
    ],
    ids=lambda value: repr(value[:44]),
)
def test_unusable_create_body_is_refused_not_raised(body, reason):
    (result,) = hg.eval_node(
        _read_request, [HttpPostRequest(url=URL, headers=_JSON, body=body)])
    assert set(result) == {"refused"}
    assert result["refused"].status_code == 400
    assert json.loads(result["refused"].body) == {"reason": reason}


@pytest.mark.parametrize("body", ["", "{", "null", "3", '{"a": "z", "b": "b"}'])
def test_unusable_update_body_is_refused_not_raised(body):
    (result,) = hg.eval_node(_read_request, [HttpPutRequest(
        url=URL, url_parsed_args=("1",), headers=_JSON, body=body)])
    assert set(result) == {"refused"}
    assert result["refused"].status_code == 400


@pytest.mark.parametrize("content_type", [
    None,
    "",
    "application/json",
    "Application/JSON; charset=utf-8",
    "application/x-www-form-urlencoded",
    "text/plain",
    "application/xml",
    "not a type",
])
def test_the_body_is_read_as_json_whatever_its_content_type(content_type):
    headers = {} if content_type is None else {"Content-Type": content_type}
    good_create, good_update, bad = hg.eval_node(_read_request, [
        HttpPostRequest(url=URL, headers=headers, body=_GOOD_ITEM),
        HttpPutRequest(
            url=URL, url_parsed_args=("1",), headers=headers, body=_GOOD_VALUE),
        HttpPostRequest(url=URL, headers=headers, body="a=1&b=b"),
    ])
    assert good_create["accepted"] == RestCreateRequest[MyCS](
        url=URL, id="1", value=MyCS(a=1, b="b"))
    assert good_update["accepted"] == RestUpdateRequest[MyCS](
        url=URL, id="1", value=MyCS(a=1, b="b"))
    assert bad["refused"].status_code == 400


def test_an_escaped_surrogate_pair_is_one_character():
    (result,) = hg.eval_node(_read_request, [HttpPostRequest(
        url=URL, headers=_JSON,
        body='{"id": "1", "value": {"a": 1, "b": "\\ud83d\\ude00"}}')])
    assert result["accepted"].value.b == "\U0001f600"


@pytest.mark.integration
@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_rest_handler_answers_a_bad_body_and_keeps_serving(monkeypatch, batch):
    # A handler stays registered: later tests must not serve this one.
    monkeypatch.setattr(compat, "_HTTP_SERVER_HANDLERS", {})
    route = "/rest-bad"
    bound = Event()
    port = []
    clients = []
    seen = []
    answers = []

    @hg.compute_node
    def create(request: hg.TS[RestRequest]) -> hg.TS[RestResponse]:
        value = request.value
        if isinstance(value, RestDeleteRequest):
            return RestDeleteResponse(status=RestResultEnum.OK)
        seen.append(value.id)
        return RestCreateResponse[MyCS](
            status=RestResultEnum.CREATED, id=value.id, value=value.value)

    if batch:
        @hg.compute_node
        def note_keys(requests: hg.TSD[int, hg.TS[RestRequest]]) -> hg.TS[bool]:
            # A refused request must not appear, not even as an empty entry.
            assert all(request.valid for request in requests.values())

        @rest_handler(url=route, data_type=MyCS)
        def handler(
            request: hg.TSD[int, hg.TS[RestRequest]],
        ) -> hg.TSD[int, hg.TS[RestResponse]]:
            hg.null_sink(note_keys(request))
            return hg.map_(create, request)
    else:
        @rest_handler(url=route, data_type=MyCS)
        def handler(request: hg.TS[RestRequest]) -> hg.TS[RestResponse]:
            return create(request)

    def post(body, content_type="application/json"):
        connection = http.client.HTTPConnection("127.0.0.1", port[0])
        try:
            connection.request("POST", route, body, {"Content-Type": content_type})
            response = connection.getresponse()
            response.read()
            return response.status
        finally:
            connection.close()

    @hg.push_queue(hg.TS[bool])
    def drive_client(sender):
        def run():
            try:
                bound.wait()
                answers.extend([
                    post(b"not json"), post(b"\xff"), post(_GOOD_ITEM, _FORM),
                    post(b"a=1", _FORM), post(_GOOD_ITEM), post(b""),
                    post(_GOOD_ITEM),
                ])
            except BaseException as error:
                answers.append(error)
            finally:
                sender(True)

        clients.append(Thread(
            target=run, name="hgraph-rest-bad-body-test", daemon=True))
        clients[0].start()

    @hg.sink_node
    def note_port(stats: hg.TS[web.WebServerStats]):
        # The server binds after it has installed the handler's route.
        if stats.value.listening_port and not port:
            port.append(stats.value.listening_port)
            bound.set()

    @hg.sink_node
    def stop_when_done(
        done: hg.TS[bool],
        _engine: hg.EvaluationEngineApi = None,
    ) -> None:
        _engine.request_engine_stop()

    @hg.graph
    def application() -> None:
        register_http_server_adaptor(0, web.WebServerConfig(
            bind_address="127.0.0.1", port=0, bind_deferred=True,
            stats_interval_ms=50))
        note_port(web.web_server_stats(path=compat.compat_service_path(0)))
        stop_when_done(drive_client())

    with hg.GlobalContext(hg.GlobalState()):
        try:
            hg.run_graph(application, run_mode=hg.EvaluationMode.REAL_TIME)
        finally:
            # A graph that failed has closed its sockets, so the client ends.
            port.append(0)
            bound.set()
            for thread in clients:
                thread.join()
    assert answers == [400, 400, 201, 400, 201, 400, 201]
    assert seen == ["1", "1", "1"]


@pytest.fixture
def free_tcp_port():
    # Allocate OUTSIDE the OS ephemeral range: a probe-close-bind port from
    # the ephemeral range can be reissued as an outbound SOURCE port (client
    # connection pools) before the server binds it — the "Address already in
    # use" flake seen on the macOS CI leg.
    start = random.randint(20000, 31000)
    for offset in range(1000):
        candidate = start + offset
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", candidate))
            except OSError:
                continue
            return candidate
    raise RuntimeError("no free TCP port found")


def _delete_when_route_ready(port, path, deadline):
    # The listener starts before subscription deltas install its routes. Retry
    # that transport response, but return application-level 404s for assertions.
    while True:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2.0)
        try:
            connection.request("DELETE", path)
            response = connection.getresponse()
            result = (response.status, response.read())
            if result != (404, b"no such route"):
                return result
        except OSError:
            if time.monotonic() >= deadline:
                raise
        finally:
            connection.close()
        if time.monotonic() >= deadline:
            raise TimeoutError(f"REST route {path} was not ready before the deadline")
        time.sleep(0.02)


def test_rest_handler_maps_live_delete_request(free_tcp_port):
    route = f"/rest-{free_tcp_port}"
    client_responses = []
    client_errors = []
    threads = []

    @rest_handler(url=route, data_type=MyCS)
    @hg.compute_node
    def handler(request: hg.TS[RestRequest]) -> hg.TS[RestResponse]:
        assert request.value == RestDeleteRequest(url=f"{route}/?(.*)", id="abc")
        return RestDeleteResponse(
            status=RestResultEnum.NOT_FOUND,
            reason="Hello, world!",
        )

    @hg.push_queue(hg.TS[bool])
    def drive_client(sender):
        def run():
            deadline = time.monotonic() + 10.0
            try:
                client_responses.append(
                    _delete_when_route_ready(free_tcp_port, f"{route}/abc", deadline)
                )
            except BaseException as error:
                client_errors.append(error)
            finally:
                sender(True)

        thread = Thread(target=run, name="hgraph-rest-handler-test", daemon=True)
        threads.append(thread)
        thread.start()

    @hg.sink_node
    def stop_when_done(
        done: hg.TS[bool],
        _engine: hg.EvaluationEngineApi = None,
    ) -> None:
        _engine.request_engine_stop()

    @hg.graph
    def application() -> None:
        done = drive_client()
        register_http_server_adaptor(free_tcp_port)
        stop_when_done(done)

    state = hg.GlobalState()
    with hg.GlobalContext(state):
        hg.run_graph(
            application,
            end_time=datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(seconds=5),
            run_mode=hg.EvaluationMode.REAL_TIME,
        )
    for thread in threads:
        thread.join(timeout=5.0)

    assert client_errors == []
    assert client_responses == [(404, b'{ "reason": "Hello, world!" }')]
    assert not any(key.startswith("http_server_adaptor://") for key in state.keys())


def test_rest_handler_maps_batch_requests(free_tcp_port):
    route = f"/rest-batch-{free_tcp_port}"
    client_responses = []
    client_errors = []

    @rest_handler(url=route, data_type=MyCS)
    @hg.compute_node
    def handler(
        request: hg.TSD[int, hg.TS[RestRequest]],
        _state: hg.STATE = None,
    ) -> hg.TSD[int, hg.TS[RestResponse]]:
        responses = {}
        for request_id, request_value in request.modified_items():
            assert isinstance(request_value.value, RestDeleteRequest)
            _state.count = getattr(_state, "count", 0) + 1
            responses[request_id] = RestDeleteResponse(
                status=RestResultEnum.NOT_FOUND,
                reason=f"missing:{request_value.value.id}:{_state.count}",
            )
        return responses

    @hg.push_queue(hg.TS[bool])
    def drive_client(sender):
        def run():
            try:
                deadline = time.monotonic() + 10.0
                for identifier in ("one", "two"):
                    client_responses.append(
                        _delete_when_route_ready(free_tcp_port, f"{route}/{identifier}", deadline)
                    )
            except BaseException as error:
                client_errors.append(error)
            finally:
                sender(True)

        Thread(target=run, name="hgraph-rest-batch-test", daemon=True).start()

    @hg.sink_node
    def stop_when_done(
        done: hg.TS[bool],
        _engine: hg.EvaluationEngineApi = None,
    ) -> None:
        _engine.request_engine_stop()

    @hg.graph
    def application() -> None:
        done = drive_client()
        register_http_server_adaptor(free_tcp_port)
        stop_when_done(done)

    state = hg.GlobalState()
    with hg.GlobalContext(state):
        hg.run_graph(
            application,
            end_time=datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(seconds=5),
            run_mode=hg.EvaluationMode.REAL_TIME,
        )

    assert client_errors == []
    assert client_responses == [
        (404, b'{ "reason": "missing:one:1" }'),
        (404, b'{ "reason": "missing:two:2" }'),
    ]
    assert not any(key.startswith("http_server_adaptor://") for key in state.keys())


def test_rest_handler_preserves_auxiliary_outputs(free_tcp_port):
    route = f"/rest-aux-{free_tcp_port}"
    client_responses = []
    client_errors = []
    captured_audits = []

    class HandlerOutput(hg.TimeSeriesSchema):
        response: hg.TS[RestResponse]
        audit: hg.TS[str]

    @rest_handler(url=route, data_type=MyCS)
    @hg.compute_node
    def handler(
        request: hg.TS[RestRequest],
    ) -> hg.TSB[HandlerOutput]:
        value = request.value
        return {
            "response": RestDeleteResponse(
                status=RestResultEnum.NOT_FOUND,
                reason=f"missing:{value.id}",
            ),
            "audit": f"{type(value).__name__}:{value.id}",
        }

    @hg.push_queue(hg.TS[bool])
    def drive_client(sender):
        def run():
            try:
                deadline = time.monotonic() + 10.0
                client_responses.append(
                    _delete_when_route_ready(free_tcp_port, f"{route}/abc", deadline)
                )
            except BaseException as error:
                client_errors.append(error)
            finally:
                sender(True)

        Thread(target=run, name="hgraph-rest-aux-handler-test", daemon=True).start()

    @hg.sink_node
    def capture(audit: hg.TSD[int, hg.TS[str]]) -> None:
        captured_audits.extend(
            value.value for _, value in audit.modified_items()
        )

    @hg.sink_node
    def stop_when_done(
        done: hg.TS[bool],
        _engine: hg.EvaluationEngineApi = None,
    ) -> None:
        _engine.request_engine_stop()

    @hg.graph
    def application() -> None:
        done = drive_client()
        register_http_server_adaptor(free_tcp_port)
        outputs = handler()
        capture(outputs.audit)
        stop_when_done(done)

    state = hg.GlobalState()
    with hg.GlobalContext(state):
        hg.run_graph(
            application,
            end_time=datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(seconds=5),
            run_mode=hg.EvaluationMode.REAL_TIME,
        )

    assert client_errors == []
    assert client_responses == [(404, b'{ "reason": "missing:abc" }')]
    assert captured_audits == ["RestDeleteRequest:abc"]
    assert not any(key.startswith("http_server_adaptor://") for key in state.keys())


def test_batch_rest_handler_preserves_auxiliary_outputs(free_tcp_port):
    route = f"/rest-batch-aux-{free_tcp_port}"
    client_responses = []
    client_errors = []
    captured_audits = []

    class HandlerOutput(hg.TimeSeriesSchema):
        response: hg.TSD[int, hg.TS[RestResponse]]
        audit: hg.TS[str]

    @rest_handler(url=route, data_type=MyCS)
    @hg.compute_node
    def handler(
        request: hg.TSD[int, hg.TS[RestRequest]],
    ) -> hg.TSB[HandlerOutput]:
        modified = tuple(request.modified_items())
        return {
            "response": {
                request_id: RestDeleteResponse(
                    status=RestResultEnum.NOT_FOUND,
                    reason=f"missing:{request_value.value.id}",
                )
                for request_id, request_value in modified
            },
            "audit": ",".join(
                f"{type(request_value.value).__name__}:{request_value.value.id}"
                for _, request_value in modified
            ),
        }

    @hg.push_queue(hg.TS[bool])
    def drive_client(sender):
        def run():
            try:
                deadline = time.monotonic() + 10.0
                client_responses.append(
                    _delete_when_route_ready(free_tcp_port, f"{route}/abc", deadline)
                )
            except BaseException as error:
                client_errors.append(error)
            finally:
                sender(True)

        Thread(target=run, name="hgraph-rest-batch-aux-handler-test", daemon=True).start()

    @hg.sink_node
    def capture(audit: hg.TS[str]) -> None:
        captured_audits.append(audit.value)

    @hg.sink_node
    def stop_when_done(
        done: hg.TS[bool],
        _engine: hg.EvaluationEngineApi = None,
    ) -> None:
        _engine.request_engine_stop()

    @hg.graph
    def application() -> None:
        done = drive_client()
        register_http_server_adaptor(free_tcp_port)
        outputs = handler()
        capture(outputs.audit)
        stop_when_done(done)

    state = hg.GlobalState()
    with hg.GlobalContext(state):
        hg.run_graph(
            application,
            end_time=datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(seconds=5),
            run_mode=hg.EvaluationMode.REAL_TIME,
        )

    assert client_errors == []
    assert client_responses == [(404, b'{ "reason": "missing:abc" }')]
    assert captured_audits == ["RestDeleteRequest:abc"]
    assert not any(key.startswith("http_server_adaptor://") for key in state.keys())


def test_rest_client_helpers_round_trip_against_rest_handler(free_tcp_port):
    route = f"/rest-client-{free_tcp_port}"
    base_url = f"http://127.0.0.1:{free_tcp_port}{route}"
    captured = []

    @rest_handler(url=route, data_type=MyCS)
    @hg.compute_node
    def handler(request: hg.TS[RestRequest]) -> hg.TS[RestResponse]:
        value = request.value
        if isinstance(value, RestListRequest):
            return RestListResponse(status=RestResultEnum.OK, ids=("1", "2"))
        if isinstance(value, RestReadRequest):
            return RestReadResponse[MyCS](
                status=RestResultEnum.OK,
                id=value.id,
                value=MyCS(a=1, b="read"),
            )
        if isinstance(value, RestCreateRequest):
            return RestCreateResponse[MyCS](
                status=RestResultEnum.CREATED,
                id=value.id,
                value=value.value,
            )
        if isinstance(value, RestUpdateRequest):
            return RestUpdateResponse[MyCS](
                status=RestResultEnum.OK,
                id=value.id,
                value=value.value,
            )
        if isinstance(value, RestDeleteRequest):
            return RestDeleteResponse(status=RestResultEnum.OK)
        raise AssertionError(f"unexpected REST request {value!r}")

    @hg.sink_node
    def capture(
        listed: hg.TS[RestListResponse],
        read: hg.TS[RestReadResponse[MyCS]],
        created: hg.TS[RestCreateResponse[MyCS]],
        updated: hg.TS[RestUpdateResponse[MyCS]],
        deleted: hg.TS[RestDeleteResponse],
        _engine: hg.EvaluationEngineApi = None,
    ) -> None:
        captured.append(
            (
                listed.value,
                read.value,
                created.value,
                updated.value,
                deleted.value,
            )
        )
        _engine.request_engine_stop()

    @hg.graph
    def application() -> None:
        register_http_server_adaptor(free_tcp_port)
        register_rest_client()
        url = hg.const(base_url)
        identifier = hg.const("1")
        capture(
            rest_list(url),
            rest_read[MyCS](url, identifier),
            rest_create(url, identifier, hg.const(MyCS(a=2, b="create"))),
            rest_update(url, identifier, hg.const(MyCS(a=3, b="update"))),
            rest_delete(url, identifier),
        )

    state = hg.GlobalState()
    with hg.GlobalContext(state):
        hg.run_graph(
            application,
            end_time=datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(seconds=5),
            run_mode=hg.EvaluationMode.REAL_TIME,
        )

    assert captured == [
        (
            RestListResponse(status=RestResultEnum.OK, ids=("1", "2")),
            RestReadResponse[MyCS](
                status=RestResultEnum.OK,
                id="1",
                value=MyCS(a=1, b="read"),
            ),
            RestCreateResponse[MyCS](
                status=RestResultEnum.CREATED,
                id="1",
                value=MyCS(a=2, b="create"),
            ),
            RestUpdateResponse[MyCS](
                status=RestResultEnum.OK,
                id="1",
                value=MyCS(a=3, b="update"),
            ),
            RestDeleteResponse(status=RestResultEnum.OK),
        )
    ]
    assert not any(key.startswith("http_client_adaptor://") for key in state.keys())
    assert not any(key.startswith("http_server_adaptor://") for key in state.keys())


hg.TS[RestListResponse]


@hg.graph
def _convert_to_listed_ids(
    ts: hg.TS[HttpResponse],
) -> hg.TS[RestListResponse]:
    return hg.convert[hg.TS[RestListResponse]](ts)


# A quote, a backslash, control characters, and text that needs no escape.
# Ids stay in the BMP: from_json cannot read a surrogate pair yet (#2316).
_JSON_TEXT = ['no "x"', "c\\d", 'end\\', "two\nlines\t\x01", "é €", ""]


@pytest.mark.parametrize("text", _JSON_TEXT)
@pytest.mark.parametrize(
    ("response", "converter"),
    [
        (
            lambda text: RestListResponse(status=RestResultEnum.OK, ids=(text, "b")),
            _convert_to_listed_ids,
        ),
        *(
            (
                lambda text, tp=tp: tp[MyCS](
                    status=RestResultEnum.OK, id=text, value=MyCS(a=1, b=text)),
                converter,
            )
            for tp, converter in (
                (RestReadResponse, _convert_to_read_response),
                (RestCreateResponse, _convert_to_create_response),
                (RestUpdateResponse, _convert_to_update_response),
            )
        ),
    ],
    ids=["list", "read", "create", "update"],
)
def test_rest_ids_round_trip_through_json(response, converter, text):
    expected = response(text)
    (http_response,) = hg.eval_node(_convert_from_rest_response, [expected])
    json.loads(http_response.body)
    assert hg.eval_node(converter, [http_response]) == [expected]


@pytest.mark.parametrize("text", [*_JSON_TEXT, "😀"])
def test_rest_error_reason_is_a_json_string(text):
    (http_response,) = hg.eval_node(
        _convert_from_rest_response,
        [RestReadResponse[MyCS](status=RestResultEnum.NOT_FOUND, reason=text)],
    )
    assert json.loads(http_response.body) == {"reason": text}
    assert b"\\u" not in http_response.body or "\x01" in text  # plain UTF-8


@pytest.mark.parametrize("text", _JSON_TEXT)
def test_rest_create_sends_the_id_as_a_json_string(monkeypatch, text):
    sent = []

    @hg.compute_node
    def http_client(request: hg.TS[HttpRequest]) -> hg.TS[HttpResponse]:
        sent.append(request.value)
        return HttpResponse(status_code=201, body=request.value.body.encode())

    monkeypatch.setattr(_rest_client, "http_client_adaptor", http_client)

    @hg.graph
    def create(id_: hg.TS[str]) -> hg.TS[RestCreateResponse[MyCS]]:
        return rest_create(URL, id_, hg.const(MyCS(a=1, b="b")))

    assert hg.eval_node(create, [text]) == [RestCreateResponse[MyCS](
        status=RestResultEnum.CREATED, id=text, value=MyCS(a=1, b="b"))]
    (request,) = sent
    assert json.loads(request.body) == {"id": text, "value": {"a": 1, "b": "b"}}
    # hgraph's own server reads the same id.
    assert hg.eval_node(_convert_to_request, [request]) == [
        RestCreateRequest[MyCS](url=URL, id=text, value=MyCS(a=1, b="b"))]


# The id and the path segment that carries it.
_ID_SEGMENTS = {
    "id1": "id1",
    "a?b": "a%3Fb",
    "a#b": "a%23b",
    "a%20b": "a%2520b",
    "a b": "a%20b",
    "50%": "50%25",
    "a/b": "a%2Fb",
    "a+b&c=d": "a%2Bb%26c%3Dd",
    "é😀": "%C3%A9%F0%9F%98%80",
    "two\nlines": "two%0Alines",
    ".": "%2E",
    "..": "%2E%2E",
    "../x": "..%2Fx",
    "v1.2": "v1.2",
}


@pytest.mark.parametrize(("id_", "segment"), _ID_SEGMENTS.items())
def test_rest_client_sends_the_id_as_one_path_segment(monkeypatch, id_, segment):
    sent = []

    @hg.compute_node
    def http_client(request: hg.TS[HttpRequest]) -> hg.TS[HttpResponse]:
        sent.append(request.value)
        return HttpResponse(status_code=204)

    monkeypatch.setattr(_rest_client, "http_client_adaptor", http_client)

    @hg.graph
    def call(id_: hg.TS[str]) -> hg.TS[bool]:
        url = hg.const(URL)
        hg.null_sink(rest_read[MyCS](url, id_))
        hg.null_sink(rest_update(url, id_, hg.const(MyCS(a=1, b="b"))))
        hg.null_sink(rest_delete(url, id_))
        return hg.const(True)

    hg.eval_node(call, [id_])
    assert {type(request): request.url for request in sent} == {
        tp: f"{URL}/{segment}"
        for tp in (HttpGetRequest, HttpPutRequest, HttpDeleteRequest)
    }


@pytest.mark.integration
def test_rest_handler_receives_the_id_the_client_sent(free_tcp_port):
    route = f"/rest-ids-{free_tcp_port}"
    value = MyCS(a=1, b="b")
    received = []
    responses = {}

    @rest_handler(url=route, data_type=MyCS)
    @hg.compute_node
    def handler(
        request: hg.TSD[int, hg.TS[RestRequest]],
    ) -> hg.TSD[int, hg.TS[RestResponse]]:
        result = {key: hg.REMOVE_IF_EXISTS for key in request.removed_keys()}
        for key, item in request.modified_items():
            item = item.value
            received.append((type(item), getattr(item, "id", None)))
            if isinstance(item, RestReadRequest):
                result[key] = RestReadResponse[MyCS](
                    status=RestResultEnum.OK, id=item.id, value=value)
            elif isinstance(item, RestUpdateRequest):
                result[key] = RestUpdateResponse[MyCS](
                    status=RestResultEnum.OK, id=item.id, value=item.value)
            elif isinstance(item, RestDeleteRequest):
                result[key] = RestDeleteResponse(status=RestResultEnum.OK)
            else:
                result[key] = RestResponse(status=RestResultEnum.BAD_REQUEST)
        return result

    @hg.sink_node
    def capture(
        id_: hg.TS[str],
        read: hg.TS[RestReadResponse[MyCS]],
        updated: hg.TS[RestUpdateResponse[MyCS]],
        deleted: hg.TS[RestDeleteResponse],
        _engine: hg.EvaluationEngineApi = None,
    ) -> None:
        responses[id_.value] = (read.value, updated.value, deleted.value)
        if len(responses) == len(_ID_SEGMENTS):
            _engine.request_engine_stop()

    @hg.graph
    def application() -> None:
        register_http_server_adaptor(free_tcp_port)
        register_rest_client()
        url = hg.const(f"http://127.0.0.1:{free_tcp_port}{route}")
        for text in _ID_SEGMENTS:
            id_ = hg.const(text)
            capture(
                id_,
                rest_read[MyCS](url, id_),
                rest_update(url, id_, hg.const(value)),
                rest_delete(url, id_),
            )

    with hg.GlobalContext(hg.GlobalState()):
        hg.run_graph(
            application,
            # Only a guard against a hang: capture stops the graph.
            end_time=datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(seconds=30),
            run_mode=hg.EvaluationMode.REAL_TIME,
        )

    assert sorted(received, key=str) == sorted(
        (
            (tp, text)
            for text in _ID_SEGMENTS
            for tp in (RestReadRequest, RestUpdateRequest, RestDeleteRequest)
        ),
        key=str,
    )
    assert responses == {
        text: (
            RestReadResponse[MyCS](status=RestResultEnum.OK, id=text, value=value),
            RestUpdateResponse[MyCS](status=RestResultEnum.OK, id=text, value=value),
            RestDeleteResponse(status=RestResultEnum.OK),
        )
        for text in _ID_SEGMENTS
    }
