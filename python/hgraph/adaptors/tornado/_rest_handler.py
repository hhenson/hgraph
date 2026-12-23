"""REST request/response values and HTTP handler conversion."""

import inspect
import json
import re
from dataclasses import dataclass
from enum import Enum
from typing import Generic, TypeVar

from frozendict import frozendict

from hgraph import (
    AUTO_RESOLVE,
    OUT,
    CompoundScalar,
    REMOVE_IF_EXISTS,
    TS,
    TSB,
    TSD,
    TimeSeriesSchema,
    combine,
    compute_node,
    convert,
    from_json_builder,
    graph,
    map_,
    merge,
    ts_schema,
    to_json_builder,
    with_signature,
)

from .http_server_adaptor import (
    HttpDeleteRequest,
    HttpGetRequest,
    HttpPostRequest,
    HttpPutRequest,
    HttpRequest,
    HttpResponse,
    _bundle_field_types,
    _handler_parameters,
    http_server_handler,
)


class RestResultEnum(Enum):
    OK = 200
    CREATED = 201
    NO_CONTENT = 204
    BAD_REQUEST = 400
    UNAUTHORIZED = 401
    FORBIDDEN = 403
    NOT_FOUND = 404
    REQUEST_TIMED_OUT = 408
    CONFLICT = 409
    TOO_MANY_REQUESTS = 429
    INTERNAL_SERVER_ERROR = 500
    NOT_IMPLEMENTED = 501
    BAD_GATEWAY = 502
    SERVICE_UNAVAILABLE = 503
    GATEWAY_TIMEOUT = 504
    HTTP_VERSION_NOT_SUPPORTED = 505
    TORNADO_TIMED_OUT = 599


REST_DATA = TypeVar("REST_DATA", bound=CompoundScalar)


@dataclass(frozen=True)
class RestRequest(CompoundScalar):
    url: str


@dataclass(frozen=True)
class RestCreateRequest(RestRequest, Generic[REST_DATA]):
    id: str
    value: REST_DATA


@dataclass(frozen=True)
class RestUpdateRequest(RestRequest, Generic[REST_DATA]):
    id: str
    value: REST_DATA


@dataclass(frozen=True)
class RestReadRequest(RestRequest):
    id: str


@dataclass(frozen=True)
class RestDeleteRequest(RestRequest):
    id: str


@dataclass(frozen=True)
class RestListRequest(RestRequest):
    pass


@dataclass(frozen=True)
class RestResponse(CompoundScalar):
    status: RestResultEnum
    reason: str = ""


@dataclass(frozen=True)
class RestCreateResponse(RestResponse, Generic[REST_DATA]):
    id: str = None
    value: REST_DATA = None


@dataclass(frozen=True)
class RestReadResponse(RestResponse, Generic[REST_DATA]):
    id: str = None
    value: REST_DATA = None


@dataclass(frozen=True)
class RestUpdateResponse(RestResponse, Generic[REST_DATA]):
    id: str = None
    value: REST_DATA = None


@dataclass(frozen=True)
class RestDeleteResponse(RestResponse):
    pass


@dataclass(frozen=True)
class RestListResponse(RestResponse):
    ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class RestIdValueReqResp(CompoundScalar, Generic[REST_DATA]):
    id: str
    value: REST_DATA


@graph
def _convert_rest_response_to_http(
    response: TS[RestResponse],
) -> TS[HttpResponse]:
    return convert[TS[HttpResponse]](response)


def _register_leaves(data_type) -> None:
    """Make every concrete generic leaf visible before the graph's closed
    RestRequest/RestResponse unions are frozen at wiring completion."""
    for leaf in (
        RestCreateRequest[data_type],
        RestUpdateRequest[data_type],
        RestCreateResponse[data_type],
        RestReadResponse[data_type],
        RestUpdateResponse[data_type],
    ):
        TS[leaf]


def rest_handler(fn=None, *, url: str, data_type: type[CompoundScalar]):
    """Expose a graph REST handler through the HTTP server adaptor."""
    if fn is None:
        return lambda decorated: rest_handler(
            decorated,
            url=url,
            data_type=data_type,
        )
    if url.endswith("/"):
        raise ValueError("REST handler URL cannot end with '/'")

    target = getattr(fn, "fn", fn)
    if target is fn:
        fn = graph(fn)
        target = fn.fn
    signature = inspect.signature(target, eval_str=True)
    request = signature.parameters.get("request")
    if request is None:
        raise TypeError("REST handler requires a 'request' time-series input")

    single_request = TS[RestRequest]
    batch_request = TSD[int, TS[RestRequest]]
    if request.annotation == single_request:
        single = True
        expected_output = TS[RestResponse]
    elif request.annotation == batch_request:
        single = False
        expected_output = TSD[int, TS[RestResponse]]
    else:
        raise TypeError(
            "REST handler request must be TS[RestRequest] or "
            "TSD[int, TS[RestRequest]]"
        )
    output = signature.return_annotation
    output_fields = _bundle_field_types(output)
    auxiliary_output = (
        output_fields is not None
        and output_fields.get("response") == expected_output
    )
    if output != expected_output and not auxiliary_output:
        raise TypeError(
            f"REST handler output must be {expected_output!r} or a TSB with a "
            f"'response' field of that type"
        )

    if auxiliary_output:
        http_output_fields = dict(output_fields)
        http_output_fields["response"] = (
            TS[HttpResponse] if single else TSD[int, TS[HttpResponse]]
        )
        final_output_type = TSB[ts_schema(**http_output_fields)]
    else:
        final_output_type = TS[HttpResponse] if single else TSD[int, TS[HttpResponse]]

    def with_http_response(responses, http_response):
        if not auxiliary_output:
            return http_response
        return final_output_type.from_ts(**{
            name: http_response if name == "response" else getattr(responses, name)
            for name in output_fields
        })

    _register_leaves(data_type)

    visible_parameters = _handler_parameters(signature)
    parameters = {
        parameter.name: parameter.annotation
        for parameter in visible_parameters
    }
    defaults = {
        parameter.name: parameter.default
        for parameter in visible_parameters
        if parameter.default is not inspect.Parameter.empty
    }
    route = f"{url}/?(.*)"

    if single:
        def rest_handler_graph(request: TS[HttpRequest], **kwargs):
            read = _read_rest_request(request, data_type=data_type)
            responses = fn(request=read.accepted, **kwargs)
            response = responses.response if auxiliary_output else responses
            return with_http_response(
                responses,
                merge(read.refused, convert[TS[HttpResponse]](response)),
            )

        with_signature(
            rest_handler_graph,
            kwargs=parameters,
            defaults=defaults,
            return_annotation=final_output_type,
        )
    else:
        def rest_handler_graph(
            request: TSD[int, TS[HttpRequest]],
            **kwargs,
        ):
            read = _read_rest_requests(request, data_type=data_type)
            responses = fn(request=read.accepted, **kwargs)
            response = responses.response if auxiliary_output else responses
            return with_http_response(
                responses,
                merge(
                    read.refused,
                    map_(_convert_rest_response_to_http, response),
                    disjoint=True,
                ),
            )

        with_signature(
            rest_handler_graph,
            kwargs=parameters,
            defaults=defaults,
            return_annotation=final_output_type,
        )

    return http_server_handler(graph(rest_handler_graph), url=route)


class _BadRequest(ValueError):
    """A request whose body the client got wrong; the text is the reason."""


def _read_json_body(request, tp):
    """Read the body as JSON whatever its Content-Type says.

    ``curl -d``, for one, names a form type unless told otherwise.
    """
    try:
        # The native decoder recurses without a limit and does not combine
        # surrogate pairs, so json.loads reads the body first.
        text = request.body
        value = json.loads(text)
        if re.search(r"\\u[dD]", text):
            text = json.dumps(value, ensure_ascii=False)
        return from_json_builder(tp)(text)
    except Exception as error:
        # Includes what the data type's own validation raises.
        raise _BadRequest("Invalid request body") from error


def _to_rest_request(value: HttpRequest, data_type) -> RestRequest:
    """Raises ``_BadRequest`` when the client's body is not usable."""
    args = value.url_parsed_args
    if isinstance(value, HttpPostRequest):
        payload = _read_json_body(value, RestIdValueReqResp[data_type])
        if payload.id is None or payload.value is None:
            raise _BadRequest("The request body needs an id and a value")
        return RestCreateRequest[data_type](
            url=value.url, id=payload.id, value=payload.value)
    if isinstance(value, HttpPutRequest):
        return RestUpdateRequest[data_type](
            url=value.url, id=args[0], value=_read_json_body(value, data_type))
    if isinstance(value, HttpDeleteRequest):
        return RestDeleteRequest(url=value.url, id=args[0])
    if args and args[0]:
        return RestReadRequest(url=value.url, id=args[0])
    return RestListRequest(url=value.url)


@compute_node
def _rest_request(
    ts: TS[HttpRequest],
    data_type: type[REST_DATA] = None,
) -> TS[RestRequest]:
    return _to_rest_request(ts.value, data_type)


@graph(overloads=convert)
def convert_to_rest_request(
    ts: TS[HttpRequest],
    to: type[OUT] = OUT,
    value_type: type[REST_DATA] = None,
) -> TS[RestRequest]:
    """Raises for a body that is not usable; ``rest_handler`` answers it."""
    if value_type is not None:
        _register_leaves(value_type)
    return _rest_request(ts, data_type=value_type)


class _RestRequests(TimeSeriesSchema):
    accepted: TSD[int, TS[RestRequest]]
    refused: TSD[int, TS[HttpResponse]]


class _SingleRestRequest(TimeSeriesSchema):
    accepted: TS[RestRequest]
    refused: TS[HttpResponse]


def _refusal(error: _BadRequest) -> HttpResponse:
    return HttpResponse(
        status_code=400,
        headers=frozendict({"Content-Type": "application/json"}),
        body=json.dumps({"reason": str(error)}).encode(),
    )


@compute_node
def _read_rest_request(
    request: TS[HttpRequest],
    data_type: type[REST_DATA],
) -> TSB[_SingleRestRequest]:
    """Split a request into one the handler can take or an answer to send.

    The client chooses the body, so a bad one must not raise in the graph.
    """
    try:
        return {"accepted": _to_rest_request(request.value, data_type)}
    except _BadRequest as error:
        return {"refused": _refusal(error)}


@compute_node
def _read_rest_requests(
    requests: TSD[int, TS[HttpRequest]],
    data_type: type[REST_DATA],
) -> TSB[_RestRequests]:
    accepted = {key: REMOVE_IF_EXISTS for key in requests.removed_keys()}
    refused = dict(accepted)
    for key, request in requests.modified_items():
        try:
            accepted[key] = _to_rest_request(request.value, data_type)
        except _BadRequest as error:
            refused[key] = _refusal(error)
    result = {}
    if accepted:
        result["accepted"] = accepted
    if refused:
        result["refused"] = refused
    return result or None


_REST_SUCCESS = (
    RestResultEnum.OK, RestResultEnum.CREATED, RestResultEnum.NO_CONTENT)

# What decoding a body from the remote side can raise. RecursionError is a
# body nested deeper than the decoder allows.
_BODY_ERRORS = (ValueError, TypeError, RecursionError)


def _error_reason(body) -> str:
    try:
        payload = json.loads(body)
    except _BODY_ERRORS:
        payload = None
    if isinstance(payload, dict):
        reason = payload.get("reason", "No Reason Provided")
        if reason is None:
            return ""
        if not isinstance(reason, str):
            return json.dumps(reason)
        # JSON can escape half of a surrogate pair, which is not text.
        return reason.encode("utf-8", "replace").decode("utf-8")
    return body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)


def _process_response_error(value: HttpResponse):
    """Return ``(status, reason, failed)``.

    Never raises: the remote side, or a proxy in front of it, chooses both the
    status code and the body.
    """
    code = value.status_code
    prefix = ""
    try:
        status = RestResultEnum(code)
    except ValueError:
        # Keep the class of an unlisted code, and the code itself in the reason.
        if 200 <= code < 300:
            return RestResultEnum.OK, "", False
        status = (
            RestResultEnum.BAD_REQUEST if 400 <= code < 500
            else RestResultEnum.INTERNAL_SERVER_ERROR
        )
        prefix = f"HTTP {code}: "
    if status in _REST_SUCCESS:
        return status, "", False
    return status, prefix + _error_reason(value.body), True


def _invalid_body(tp):
    return tp(status=RestResultEnum.BAD_REQUEST, reason="Invalid response body")


@compute_node(overloads=convert)
def convert_to_rest_list_response(
    ts: TS[HttpResponse],
    to: type[TS[RestListResponse]] = OUT,
) -> TS[RestListResponse]:
    status, reason, failed = _process_response_error(ts.value)
    if failed or status is RestResultEnum.NO_CONTENT:
        return RestListResponse(status=status, reason=reason)
    try:
        ids = json.loads(ts.value.body)
        if not isinstance(ids, list):
            return _invalid_body(RestListResponse)
        for item in ids:
            str.encode(item)  # an id must be a string, and valid text
    except _BODY_ERRORS:
        return _invalid_body(RestListResponse)
    return RestListResponse(status=status, ids=tuple(ids))


def _extract_id_value_rest_response(tp, data_type, value, *, complete=False):
    status, reason, failed = _process_response_error(value)
    if failed or status is RestResultEnum.NO_CONTENT:
        return tp(status=status, reason=reason)
    try:
        body = json.loads(value.body)
        # from_json would read a string as JSON text once more.
        if not isinstance(body, dict):
            return _invalid_body(tp)
        payload = from_json_builder(RestIdValueReqResp[data_type])(body)
    except _BODY_ERRORS:
        return _invalid_body(tp)
    # A missing field is None. A read has nothing to report without its value;
    # a create or an update succeeded whatever the server says of it.
    if complete and (payload.id is None or payload.value is None):
        return _invalid_body(tp)
    return tp(status=status, id=payload.id, value=payload.value)


@compute_node(overloads=convert)
def convert_to_rest_read_response(
    ts: TS[HttpResponse],
    to: type[TS[RestReadResponse[REST_DATA]]] = OUT,
    _cs_tp: type[REST_DATA] = AUTO_RESOLVE,
) -> TS[RestReadResponse[REST_DATA]]:
    return _extract_id_value_rest_response(
        RestReadResponse[_cs_tp],
        _cs_tp,
        ts.value,
        complete=True,
    )


@compute_node(overloads=convert)
def convert_to_rest_create_response(
    ts: TS[HttpResponse],
    to: type[TS[RestCreateResponse[REST_DATA]]] = OUT,
    _cs_tp: type[REST_DATA] = AUTO_RESOLVE,
) -> TS[RestCreateResponse[REST_DATA]]:
    return _extract_id_value_rest_response(
        RestCreateResponse[_cs_tp],
        _cs_tp,
        ts.value,
    )


@compute_node(overloads=convert)
def convert_to_rest_update_response(
    ts: TS[HttpResponse],
    to: type[TS[RestUpdateResponse[REST_DATA]]] = OUT,
    _cs_tp: type[REST_DATA] = AUTO_RESOLVE,
) -> TS[RestUpdateResponse[REST_DATA]]:
    return _extract_id_value_rest_response(
        RestUpdateResponse[_cs_tp],
        _cs_tp,
        ts.value,
    )


@compute_node(overloads=convert)
def convert_to_rest_delete_response(
    ts: TS[HttpResponse],
    to: type[TS[RestDeleteResponse]] = OUT,
) -> TS[RestDeleteResponse]:
    status, reason, _ = _process_response_error(ts.value)
    return RestDeleteResponse(status=status, reason=reason)


REST_RESPONSE = TypeVar("REST_RESPONSE", bound=RestResponse)


def _json_string(value) -> str:
    # Not ASCII-escaped: the body is UTF-8.
    return json.dumps(str(value), ensure_ascii=False)


@compute_node(overloads=convert)
def convert_from_rest_response(
    ts: TS[REST_RESPONSE],
    to: type[TS[HttpResponse]] = OUT,
) -> TS[HttpResponse]:
    value = ts.value
    if value.status not in (RestResultEnum.OK, RestResultEnum.CREATED):
        body = f'{{ "reason": {_json_string(value.reason)} }}'.encode()
    elif isinstance(value, RestListResponse):
        body = f'[ {", ".join(map(_json_string, value.ids))} ]'.encode()
    elif isinstance(value, (RestCreateResponse, RestUpdateResponse, RestReadResponse)):
        body = (
            f'{{ "id": {_json_string(value.id)}, "value": '
            f'{to_json_builder(type(value.value))(value.value)} }}'
        ).encode()
    else:
        body = b""
    return HttpResponse(
        status_code=value.status.value,
        headers=frozendict({"Content-Type": "application/json"}),
        body=body,
    )


__all__ = (
    "RestCreateRequest",
    "RestCreateResponse",
    "RestDeleteRequest",
    "RestDeleteResponse",
    "RestListRequest",
    "RestListResponse",
    "RestReadRequest",
    "RestReadResponse",
    "RestRequest",
    "RestResponse",
    "RestResultEnum",
    "RestUpdateRequest",
    "RestUpdateResponse",
    "rest_handler",
)
