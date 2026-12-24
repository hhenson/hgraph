Error handling
==============

This page records the C++ runtime implementation of error handling:
per-node exception capture, the ``NodeError`` value, ``exception_time_series``
(the per-node extractor) and ``try_except`` (wrapping a whole sub-graph). The existing Python ``NodeError`` adapter keeps its public shape. HGL source
semantics are defined by the pinned Spec ``result-errors.md`` and
``error-capture.md`` documents.

The substrate this builds on (an error-output port already plumbed into the
node storage, the ``ErrorOutput`` graph-edge source kind, and the
``single_nested_graph_node`` policy-wrapper view) is described in
:doc:`nested_graphs`.


Model
-----

A node evaluation can throw. The framework's contract:

- A node that **captures errors** runs its evaluation under a try/catch. On an
  exception it tries to build a ``NodeError``, writes it to its **error output**
  (a ``TS[NodeError]``) for that cycle, and the graph **keeps running**. This is
  best-effort stability, not a transaction: if the node wrote ordinary output
  before throwing, that output is unspecified and may remain observable. A node
  that does not capture errors lets the exception propagate (up to a
  ``try_except_`` boundary, else out of the graph).
- ``exception_time_series(port)`` is the **per-node** extractor: it activates
  error capture on the producing node and returns its error-output time series.
  For a TSD ``map_`` this is a sparse ``TSD[K, TS[NodeError]]`` with one
  retained error series per live mapped child.
- ``try_except(func, …)`` wraps a **whole sub-graph** in one node that runs the
  child graph under try/catch and produces ``TSB[{exception, out}]`` — the
  ``out`` field forwards the wrapped graph's output, the ``exception`` field
  ticks a ``NodeError`` when the child raises.

This matches Python: ``exception_time_series`` is the light per-node path and
``try_except`` the graph path. C++ provides both the statically typed
``try_except_<G>`` entry point and the erased ``wire<stdlib::try_except>``
operator; Python's public ``try_except`` uses the same erased operator. Keyed
``map_`` calls use their native per-child error output so errors retain keys;
Python compute nodes likewise use their native scalar error output to avoid a
nested-graph allocation.

An exception that neither path catches — one that escapes the **root** graph —
is annotated at the root evaluation boundary with the throwing node's identity
(``node[<index> '<name>'] evaluate failed: …``) so an unhandled failure is
diagnosable. This annotation never alters what capture or ``try_except_`` see:
they sit *below* the root boundary and receive the original exception, so
``NodeError.error_msg`` stays the raw ``what()`` (see *Runtime Diagnostics* in
:doc:`architecture`).

The annotated failure nests the one it annotates (``std::throw_with_nested``),
so what the node threw is still reachable from it with
``std::rethrow_if_nested``. A ``start`` or a ``stop`` failure is first made
canonical, an ``ExecutionFailure``, and that nests the failure it is made from
in the same way, so the original lies two levels down.

A failure that began as a Python exception in a user callback crosses the
runtime as a ``PythonCallbackError`` (``python/py_exception.h``): a
``std::runtime_error`` whose ``what()`` is the traceback nanobind formats, as
before, and which holds the exception object beside it. Where the run returns
to Python, the bridge looks beneath the annotated failure for that object
(``find_nested_exception`` in ``util/scope.h``) and raises the
``RuntimeError`` *from* it, with ``cleanup_on_error`` set or not. So
``error.__cause__`` is the exception the callback raised, with its own type,
attributes and traceback, and the message is unchanged. Capture and
``try_except_`` still see only the text. A failure that began in native code
has no cause.


``NodeError``
-------------

``NodeError`` is a value-layer **compound scalar** (Python's
``CompoundScalar``) — a named ``bundle`` registered as ``"NodeError"`` with the
same fields as the reference:

==========================  =======  ============================================
field                       type     content
==========================  =======  ============================================
``signature_name``          ``str``  the node's display/signature name
``label``                   ``str``  the node label (empty if unset)
``wiring_path``             ``str``  best-effort path to the node in the graph
``error_msg``               ``str``  ``exception.what()``
``stack_trace``             ``str``  best-effort (see adaptation below)
``activation_back_trace``   ``str``  best-effort (see adaptation below)
``additional_context``      ``str``  optional context; unset by default
==========================  =======  ============================================

It is a first-class scalar type (``scalar_descriptor<NodeError>``), so
``TS<NodeError>`` resolves like any other time series and nodes may declare
``In<"err", TS<NodeError>>`` / ``Out<TS<NodeError>>``.

**Deliberate C++ adaptation — trace fidelity.** ``activation_back_trace`` is a
bounded native walk from the failed node through the inputs modified in that
cycle. ``trace_back_depth`` controls the number of upstream producer levels;
``capture_values`` additionally records current/delta values and last-modified
times. Value rendering is bounded and runs only after an exception. Python user
nodes appear by their C++ implementation node (for example ``__py_compute``)
and expose their packed native ``args`` input. ``stack_trace`` remains
best-effort because portable C++23 does not provide a usable stack trace on all
supported compilers; a Python exception's formatted traceback is retained in
``error_msg`` by nanobind. The field structure remains identical to Python.

For an exception that escapes the root graph,
``GraphExecutorBuilder::error_capture_options`` applies the same bounded native
walk before the runtime rethrows an annotated ``std::runtime_error``. Python
``GraphConfiguration(trace_back_depth=..., capture_values=...)`` configures
that executor policy directly; it is not a second Python traceback
implementation.

The executor also owns the cleanup decision. ``cleanup_on_error=True`` stops
the graph while propagating the exception. With ``False``, the Python exception
retains the failed executor so node stop hooks have not run while the exception
is being handled. Releasing the exception releases the executor and performs
the normal final stop; graph ownership and unsubscribe/destruction invariants
still apply.


Per-node capture and activation
-------------------------------

The node storage already reserves an error-output ``TSOutput`` when
``NodeTypeMetaData::error_output_schema`` is set, and the runtime ops serve it
(``error_output_view``); the missing pieces are capture and activation.

- **Capture (runtime).** ``evaluate_impl`` (``src/hgraph/runtime/node.cpp``)
  runs the user evaluate callback under a try/catch **only when**
  ``captures_errors`` is set. On ``std::exception`` it builds a ``NodeError``
  from the node identity + ``what()``; on a non-standard exception it builds one
  with ``error_msg = "unknown error"``. It writes the error to the error output
  for the cycle and returns normally. Ordinary output is deliberately
  unspecified on an error cycle because the framework does not roll back writes
  that happened before the throw. Scheduler re-arming still runs. A node without
  ``captures_errors`` pays nothing and propagates as before.
- **Diagnostic configuration.** ``ErrorCaptureOptions`` is immutable binding
  metadata. Repeated capture requests on one producer merge to the larger depth
  and enable value capture if any consumer requests it. The ordinary evaluation
  path does not walk inputs or stringify values.
- **Activation (wiring).** Node bindings are *interned* (schema + ops + storage
  plan are immutable and shared), so a node cannot be mutated in place to gain
  an error output. ``exception_time_series(port)`` therefore **re-binds** the
  producing node: ``NodeBuilder::with_error_capture(error_schema)`` clones the
  node's type record with ``error_output_schema = TS[NodeError]`` and
  ``captures_errors = true`` (reusing the original native callbacks; only
  supported for ordinary native nodes), and ``Wiring`` swaps the instance's
  builder before ``finish``. TSD ``map_`` is the custom-ops exception: it
  rebuilds its descriptor with a keyed error-output schema and catches each
  child evaluation independently. The later-built storage plan then includes
  the error output. The returned port is the node's error output, addressed by
  the existing ``ErrorOutput`` source kind.

Because activation happens during wiring (before ``finish``) the storage plan
is built from the amended schema. The error-output schema joins the interning
identity; in the rare case where a structurally identical node without an error
reference deduped to one that has it, the unused error port is harmless.


Keyed ``map_`` capture
----------------------

TSD ``map_`` owns a hidden ``TSD[K, TS[NodeError]]`` alongside its ordinary
output when capture is activated. A child exception updates only that key and
does not prevent other due children from evaluating. The error entry retains
its last value while the child remains live; logical key removal stops the
child and publishes the error-key removal, while slot erase performs the
existing in-place child destruction. Clean children never create empty error
entries or tick an empty dictionary.

The map error dictionary uses the same key schema as the ordinary map output
and ordinary ``TS[NodeError]`` elements. It is therefore planned as part of the
node's single allocation and follows the same stable key/slot lifetime rather
than maintaining a side table.


``try_except`` over a sub-graph
-------------------------------

``try_except_<G>(w, args…)`` compiles ``G`` into a child graph (the same
``compile_subgraph`` path as ``nested_<G>``) and adds one **try/except node**
built on the ``single_nested_graph_node`` substrate — the header advertises this
exact use ("policy wrappers such as try/catch … supply their own callbacks while
reusing the same storage and child-graph binding model").

- **Output shape.** The node output is a ``TSB`` with fields ``exception``
  (``TS[NodeError]``) and ``out`` (the wrapped graph's output) — Python's
  ``TryExceptResult``. A **sink** sub-graph (no output) yields just
  ``TS[NodeError]``. The ``exception`` field is owned by the wrapper; ``out``
  is a forwarding endpoint bound to the child terminal.
- **Catch.** The node's evaluate binds inputs, then runs
  ``child_graph().evaluate(t)`` under a try/catch. On a normal cycle the
  recorded ``NestedGraphOutputBinding`` keeps ``out`` forwarded to the child
  terminal; on an exception it moves a freshly built ``NodeError`` into
  ``exception`` instead. The child graph is **kept** across an exception
  (Python parity) and the graph continues.
- **Which node is reported.** The error names the node that raised, through
  every supported host. A graph's ``failed_node()`` is the host when the
  failure came from below it, so the catch follows each failed host to the node
  its child graph failed in on this pass (``raising_node`` in
  ``raising_node.cpp``, declared in ``raising_node.h``), and uses that node for
  ``NodeError`` ``signature_name`` / ``label`` / ``wiring_path`` and the
  canonical ``context.node``. The supported hosts are ``nested_`` and
  ``try_except_`` (hgraph#2253) and the keyed hosts ``map_`` over a TSD or a
  dynamic TSL, ``mesh_``, and the associative and the ordered ``reduce``
  (hgraph#2259); the walk nests through them to any depth. A host the walk does
  not know, such as ``switch_``, is still reported as itself. The message,
  phase and failure time are unchanged, and an error that already carries its
  context keeps it (hgl_spec ERR-4).

  Each keyed host records the child it is evaluating in its storage (a single
  store before the child runs, cleared when the child returns or pauses), so an
  exception leaves it naming the child that raised, never a sibling that ran
  healthily at the same evaluation time. The host's view exposes it as
  ``failed_child_graph()``, which returns the graph only while that child still
  holds a failure mark from the host's current pass: a healthy child that is
  mid-evaluation, or a failure the capture has cleaned up with
  ``finish_failed_evaluation()``, gives an invalid view. ``ordered_reduce``
  also reads the record itself to re-admit the link whose evaluation an
  exception interrupted (hgraph#2252). The lookup costs the nesting depth
  rather than a scan of the host's children. ``map_`` capture
  (``exception_time_series`` over a mapped child) takes the failing node from
  the same function, so a ``nested_`` or keyed host inside a mapped child no
  longer stands in for the node that raised.
- **Scheduling / lifecycle** delegate to the shared nested helpers
  (``single_nested_graph_bind_inputs`` / ``…_propagate_schedule``); start/stop
  reuse the substrate (custom start/evaluate skip the forwarding bind). After a
  caught failure the child graph's ``finish_failed_evaluation`` retires the work
  due on the failed pass in every node the pass did not reach, including nested
  graphs at any depth below it, and keeps their later deadlines
  (``nested_graphs.rst``, "A failed pass"; hgraph#2252).
- **Interning.** Like ``nested_``: same ``G`` + equal inputs dedup; the child
  builder and its program-lifetime context are created on an intern miss.

Pass ``ErrorCaptureOptions`` before the graph arguments to configure a typed
call. With ``.canonical_errors = true``, the value form has fields ``value``
(the child result) and ``error`` (``TS<CanonicalError>``). A sink produces
``TS<CanonicalError>`` directly. Evaluation failures publish their original
diagnostic. A later success retains the error without ticking it. Start and
stop failures escape the capture.

The erased C++ form accepts any ``WiredFn`` and resolves positional/keyword
time-series arguments against that function before compiling the child:

.. code-block:: cpp

   auto result = wire<stdlib::try_except>(w, fn<RiskyGraph>(), x)
                     .as<TryIntResult>();
   auto detailed = wire<stdlib::try_except>(
                       w, fn<RiskyGraph>(), x,
                       arg<"__trace_back_depth__">(Int{2}),
                       arg<"__capture_values__">(Bool{true}))
                       .as<TryIntResult>();

Python exposes the corresponding public result schemas and call:

.. code-block:: python

   @graph
   def protected(x: TS[int]) -> TSB[TryExceptResult[TS[int]]]:
       return try_except(risky_graph, x)

``TryExceptTsdMapResult[K, O]`` describes the keyed ``map_`` form. Its
``exception`` field is ``TSD[K, TS[NodeError]]`` and follows mapped-child
lifetime. The registered name of each result schema includes its arguments, so
one process can capture errors of any number of output types.


Files
-----

- ``include/hgraph/runtime/node_error.{h}`` / ``src/…/node_error.cpp`` —
  ``NodeError`` scalar type, its interned ``bundle`` meta + ``TS`` meta, and
  ``make_node_error_value(...)``.
- ``src/hgraph/runtime/node.cpp`` — capture in ``evaluate_impl``;
  ``NodeBuilder::with_error_capture``.
- ``include/hgraph/runtime/try_except_node.{h}`` / ``src/…/try_except_node.cpp``
  — the try/except node on the nested substrate.
- ``include/hgraph/types/subgraph_wiring.h`` — ``try_except_<G>`` wiring entry;
  ``include/hgraph/lib/std/operators/higher_order.h`` and its implementation —
  the erased ``WiredFn`` operator;
  ``exception_time_series`` lives beside the existing ``error_output(port)``
  helper in ``graph_wiring.h``.
- Tests: ``tests/cpp/test_error_handling.cpp``.


Roadmap / deferrals
-------------------

Done: public C++/Python ``NodeError`` and ``TryExcept*`` schemas, per-node
capture + ``exception_time_series``, typed and erased ``try_except`` over a
sub-graph (value + sink), public Python call syntax, bounded activation traces
with optional input values, and keyed TSD ``map_`` capture.

Deferred (recorded, not yet built):

- richer portable ``stack_trace`` content;
- error capture on the remaining custom-ops nodes (nested/switch/mesh) via
  their own evaluate paths;
- child-graph reset/rebuild policy beyond finishing a captured evaluation pass.

HGL tagged outcomes and canonical diagnostics
---------------------------------------------

HGL follows the pinned ``result-errors.md`` and ``error-capture.md`` source
contracts. The compiler records Result and Error as canonical types and records
postfix propagation as a checked unary operation. Frontend flow facts prove a
result variant on each immutable binding; those facts do not grant temporal
input validity. The two execution backends consume that checked plan.

Ordinary results retain one selected owning payload with a tag. Their prepared
value representation exposes neither independent temporal fields nor inactive
payloads. Publication validates the tag and the complete selected value.
Error construction evaluates arguments once in written order and retains an
optional code from either a string or a nullable string observation. An absent
code never reads a payload; a present code owns its string, including an empty
string. Canonical errors own optional code and provenance, and compare diagnostic
content without comparing provenance. Native recoverable helpers return typed
result data; operational node failure is a separate runtime contract. Host
exception translation remains an implementation boundary.


Native node callbacks may use ``NodeResult<void>`` from
``hgraph/runtime/canonical_error.h``. ``NodeCallbacks::evaluate_result`` retains
that typed operational outcome; existing void callbacks remain supported. Static
node invocation builds and checks selector arguments once for either callback
shape. HGL generated evaluation returns through this channel. A native value
helper returning ``hgl::NativeScalarResult<T,E>`` carries ordinary result data and
uses the prepared result plan to bridge its selected payload.

Canonical Error and ErrorContext have exported core scalar plans and operations,
so metadata and payload reads agree across separately compiled libraries. Their
owned strings and provenance survive the producing node's lifetime. The SDK
consumer exercises owned Error and typed callbacks in static and shared builds.
The core-linked shared scalar binding boundary verifies Error and ErrorContext
plan/ops identity, registry-backed Error values, and typed operational outcomes
across a DSO. The independent pointer ABI fixture retains its private registry
and pointer implementation without depending on core scalar metadata.

HGL capture uses the existing node error-output endpoint for a runtime node and
the existing nested graph wrapper for a graph. The wrapper finishes a failed
child pass, moves its evaluation cursor past the last node, and recomputes its
next wakeup from
future schedule entries. It preserves earlier mutations and child instances.
Legacy ``NodeError`` adapters keep their bundle output and diagnostic fields.

The runtime assigns each node incarnation an identity during construction.
An error stores that identity as an owned display string; allocator reuse after
keyed child removal cannot make a later child appear to be the original node.
Exception adapters extract owned messages, canonical diagnostics and active phase
while the caught exception remains in scope. No pointer or reference to a
re-thrown exception escapes its catch: MSVC may copy the exception on rethrow
and destroy that copy when the catch finishes.

Active failure phase travels separately from retained diagnostic provenance, so
an escaping child start/stop operation remains uncapturable inside evaluation,
while a new evaluation failure may preserve an older error's context.

Capture retains the checked ordinary call as a child expression in HGraph IR.
Value lifting consumes the same callable selection, input mask and candidate
metadata as an ordinary call. Native and operator selection are not reconstructed
from a source name by either backend. Argument preparation precedes a captured
operator's child boundary; a runtime node still uses the direct error endpoint.
Generated evaluation adapters preserve the active lifecycle failure channel and
convert only evaluation failures to typed node outcomes.

Unknown host-exception handling uses the owned ``scope.h`` exception boundaries.
Nested exception inspection retains the exception object while borrowing its
standard exception view. Capture performs output mutation and lifecycle-phase
propagation after that inspection boundary, so those operations are not
suppressed by the host-exception fallback.
