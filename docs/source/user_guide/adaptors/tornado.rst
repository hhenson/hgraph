Tornado HTTP, REST and WebSocket adaptors
==========================================

Install the ``web`` extra to use these compatibility APIs over native
``hgraph-web`` transports. Tornado is not required for HTTP, REST or WebSocket
clients and servers. Application code
normally imports from the curated package and registers one transport entry
point in its top-level graph:

.. code-block:: python

   from hgraph import graph
   from hgraph.adaptors.tornado import (
       register_http_server_adaptor,
       register_rest_client,
       register_websocket_server_adaptor,
   )

   @graph
   def application():
       register_http_server_adaptor(port=8080)
       register_websocket_server_adaptor(port=8081)
       register_rest_client()

The HTTP surface consists of ``Credentials``, the ``HttpRequest`` base and
``HttpGetRequest``, ``HttpDeleteRequest``, ``HttpPutRequest`` and
``HttpPostRequest`` leaves, ``HttpResponse``, ``http_server_handler``,
``register_http_server_adaptor``, ``http_client_adaptor`` and
``http_client_adaptor_impl``.  REST adds the corresponding
``Rest*Request``/``Rest*Response`` values, ``RestResultEnum``,
``rest_handler``, ``register_rest_client`` and the five ``rest_list``,
``rest_read``, ``rest_create``, ``rest_update`` and ``rest_delete`` helpers.
WebSocket applications use ``WebSocketConnectRequest``,
``WebSocketServerRequest``, ``WebSocketClientRequest``, ``WebSocketResponse``,
the server handler/registration functions, and the client adaptor and its
implementation token.  These names are the explicit
``hgraph.adaptors.tornado.__all__`` contract.

``rest_read``, ``rest_update`` and ``rest_delete`` percent-encode the ID as one
path segment, so an ID may hold any text: ``a?b`` is sent as ``a%3Fb`` and
``a/b`` as ``a%2Fb``. ``rest_handler`` receives the original ID. Pass the ID as
it is; one that is already encoded is encoded again. The base URL is used
unchanged.

Handlers accept either one request or a keyed ``TSD`` batch.  A handler with
no additional required arguments is wired by its server registration
function.  A handler with application inputs is called explicitly from the
graph.  Bare annotated functions, ``@graph`` functions and Python-authored
nodes are supported.  Runtime injectables such as ``STATE`` and
``EvaluationEngineApi`` are supplied by the runtime and are not handler call
arguments.

Advanced raw wiring
-------------------

Most code should use the registration functions.  Five lower-level names are
also supported for applications and independently built extensions that wire
or register an adaptor directly:

- ``http_server_adaptor`` and ``http_server_adaptor_impl``;
- ``websocket_server_adaptor``, ``websocket_server_adaptor_helper`` and
  ``websocket_server_adaptor_impl``.

The WebSocket helper is a registration marker for manually wired handler
graphs. The C++ registry discovers their specialised graph-side clients and
the shared implementation owns the route. Pass the helper to
``register_adaptor`` with the server port; do not depend on the marker's Python
object representation.

Transport managers and Tornado handlers are implementation details.  In
particular, ``HttpAdaptorManager``, ``HttpHandler``,
``WebSocketAdaptorManager``, ``WebSocketHandler``, ``TornadoWeb`` and
``BaseHandler`` are not package exports.  ``REST_RESPONSE`` and
``STR_OR_BYTES`` are internal type variables; bind concrete payload and
``str``/``bytes`` types instead.

Runtime ownership
-----------------

The C++ web extension owns sockets, queues and worker threads: Asio/Beast
serves requests and libcurl handles outbound HTTP and WebSocket connections.
Python adapts legacy request/response values and graph shapes to those native
services. Registration, keyed multiplexing, feedback, deltas, scheduling and
graph execution use the native runtime, with resources stopped by graph
teardown. Native routing prefers more specific patterns; see the compatibility
notes in :doc:`web` for the released semantics and deliberate differences.

``http_client_adaptor_impl`` retains ``use_curl`` and ``max_clients``. Both
values of ``use_curl`` select native libcurl; ``max_clients`` sets connection
limits and the response reservation budget. Native transport limits still
apply, and admission failures are returned as legacy status-400 responses.
Positive timeouts round up to the next millisecond; zero is passed through
unchanged. ``auth=None`` disables integrated authentication.
Passing ``Credentials(username, password)`` explicitly enables native
NTLM/Negotiate authentication; ``Credentials("", "")`` opts into the platform
identity. Kerberos needs platform GSSAPI/SSPI support and a configured
credential cache. Each legacy WebSocket caller has an independent
connection, including when several callers use the same URL.

The separate Perspective/inspector integrations still use Tornado through
``_tornado_web`` and declare their own dependency.
