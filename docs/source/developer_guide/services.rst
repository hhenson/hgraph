Services, adaptors, shared outputs and contexts
===============================================

This page is the **authoritative design record** for the graph-boundary layer:
shared outputs, the context runtime primitive, adaptors, and the three service
flavours (**reference**, **subscription**, and **request/reply**). It records the model
that has landed — the "Boundary design decisions" originally drafted on the
:doc:`roadmap` are restated here as the canonical form. The Python reference is
``release/0.5:hgraph`` (``@reference_service`` / ``@subscription_service`` /
``@request_reply_service`` / ``@service_impl``); the C++ adaptations are
deliberate and noted where they diverge.

Code: ``include/hgraph/types/service_wiring.h`` (wiring surface),
``include/hgraph/runtime/service_node.h`` + ``src/hgraph/runtime/service_node.cpp``
(runtime source/capture nodes), ``include/hgraph/runtime/shared_output_node.h``
and ``include/hgraph/runtime/context_node.h`` (the shared primitive). Tests:
``tests/cpp/test_service_wiring.cpp``, ``test_service_node.cpp``,
``test_shared_output_node.cpp``, ``test_context_node.cpp``.


The boundary model (design decisions)
-------------------------------------

Everything on this page is built from one runtime shape — a boundary
**source/capture pair** — applied with different payloads. Some pairs are
ranked for same-cycle delivery, some deliberately defer delivery, and an
actual feedback pair is retained only where it is needed to break a dependency
cycle:

.. mermaid::

   flowchart LR
      client["client / producer node"]
      cap["capture node (sink)<br/>records intent into the paired source's state"]
      src["boundary source (pull source)<br/>owns the shared output + graph-local state"]
      out["owned output<br/>REF&lt;T&gt; / TSS&lt;K&gt; / TSD&lt;int, request&gt;"]
      cons["consumers bind here and are woken by<br/>ordinary output notification"]

      client --> cap
      cap -->|"write state; schedule_node<br/>(ranked boundaries: same cycle / deferred requests: +MIN_TD)"| src
      src -->|"applies state in one mutation<br/>of its own output"| out
      out --> cons

- Runtime boundary outputs follow the normal graph rule: every non-sink node
  owns its output, and boundary machinery forwards into that output instead of
  copying values between outputs.
- The **source** is a pull-source node that owns the shared output and
  graph-local state. The **capture** node is a sink that records intent (a
  producer reference, a key add/remove, a request value) into the paired
  source's state and schedules the source. The source mutates only its own
  output, so client changes never copy values between outputs.
- No global-state subscribers and no shared ownership for graph-local state:
  consumers bind to the source node's output and are woken by ordinary output
  notification. This keeps the boundary inside the single scheduling model
  (everything funnels through ``schedule_node``).
- **Scheduling matrix** (see *Lifecycle Teardown* in :doc:`architecture` for
  the invariant statement):

  - **Ranked boundaries in their owning graph** (reference and subscription
    outputs, adaptor ``from_graph``/``to_graph``, service-adaptor requests,
    reply-less request/reply requests, and contexts) are **rank-correct and
    same-cycle**. Fixed source/capture pairs use
    ``Wiring::add_same_cycle_pair``; service clients whose sources can cross a
    nested boundary use the equivalent sending service-rank relation. In both
    cases the source is rank-constrained after every capture.
    ``Wiring::finish`` re-ranks once all captures are known — which is what
    keeps chains of multiple adaptors/services correct — and validates the
    final order.
    For a capture in the graph that owns its source, the runtime trusts the
    wiring-time proof and schedules the source for the **current** evaluation
    time with no hot-path checks (debug asserts only). A dynamically-started
    child service-adaptor client instead hands off to an outer source on the
    following cycle because that source's rank may already have passed; the
    implementation and reply then remain rank-ordered in the owning graph.
    This explicit nested boundary is released Python lifecycle behavior, not a
    silent fallback to the old top-level adaptor delay.
  - **Subscription keys and reply-full request/reply use one automatic keyed-
    service transport planner after lazy implementation materialization and
    before ranking.** There is no user flag and no per-tick policy branch:

    .. list-table::
       :header-rows: 1
       :widths: 30 24 24 22

       * - Implementation shape
         - Key/request relay
         - Selected response relay
         - Engine latency
       * - Decoupled request sink and response source
         - ranked, same cycle
         - ranked, same cycle
         - none
       * - Response causally depends on its own request input
         - next cycle
         - ranked, same cycle
         - one cycle
       * - Calls another service or adaptor
         - next cycle
         - request/reply: feedback; subscription: ranked, same cycle
         - request/reply: two cycles; subscription: one cycle

    The decoupled form is the external-transport shape: requests may flow to a
    Kafka or network sink while correlated replies arrive through a push
    source. Request/reply correlates with a stable integer request id;
    subscription uses the subscription key itself and has only a ``TSS<key>``
    input. When the response graph has no causal path from that input, neither
    side needs an artificial delay. A self-contained graph whose output is
    driven by its request input defers only that input, which breaks the direct
    dependency cycle while allowing the resulting response to publish
    immediately. Calling any service or adaptor from the active implementation
    conservatively retains the full two-boundary form for request/reply because
    the referenced implementation may close a cycle. Subscription defers its
    key relay but keeps the shared dictionary and per-client response direct.
    Its key is both the request and the response identity, so a second response
    boundary can hide a short-lived value after the subscription has already
    changed. The single deferred key boundary preserves released subscription
    timing and ordering while still breaking the input dependency.
    Subscription freshness remains strict in every plan: a re-added key cannot
    expose a cached value, while a client joining a key another client already
    keeps live still samples immediately. The response gate is a concrete port
    as soon as the client is wired; only the key capture waits for planning, so
    subscription values remain usable as context across nested graph boundaries.
    Changes are queued by observed engine time so rapid replacements cannot
    coalesce. A deferred request source
    retains its earliest outstanding publication time, so later work cannot
    postpone a publication already due.
  - **A reply-less request/reply service forwards in the owning capture
    cycle.** With no response there is no response feedback edge, hence no
    request/reply cycle for the rank-free path to permit. A root client is
    registered as a sending service-rank dependency and its capture is built
    with ``same_cycle`` — the implementation observes the request in the cycle
    the client sent it. This makes it agree with a sink-only adaptor, which is
    the same construct at a different keying
    (:doc:`../rfc/rfc_0012_replyless_request_reply_relay`). A dynamically
    started nested client cannot safely schedule an outer source whose rank
    may already have passed, so its outer hand-off occurs on the next cycle.
    Both timings match released hgraph. A root dependency cycle through a
    reply-less service is reported at wiring time rather than being silently
    broken by a cycle boundary.
  - **Nested request/reply clients** keep the existing lifecycle hand-off. A
    dynamically started child cannot safely schedule an outer request source
    whose rank may already have passed, so its request reaches the owning graph
    on the following cycle even when the selected root transport is direct.
    Higher-order operators do not construct response feedback themselves; the
    owning implementation's one selected plan remains authoritative.
- **Lifecycle:** the source clears its captured state on ``stop``. A restarted
  graph must republish through capture before the source can produce a live
  shared output.
- **Rank:** the capture's recovery input (slot 1, linking the source's output)
  is ``rank_dependency = false`` so the pairing itself never creates a wiring
  cycle; it is one of the sanctioned backward-link categories (see *Lifecycle
  Teardown* in :doc:`architecture`) and is torn down at stop.
- **Teardown:** the graph tears all subscriptions down at **stop**, while every
  producer is alive (edge unbind + alternative-store release; see *Lifecycle
  Teardown* in :doc:`architecture`); disposal must find no references. The
  alternative-store release is the load-bearing part: REF projection links
  follow a dynamic target and are the sanctioned output-forwarding exception
  to the rank invariant.

The per-flavour payloads:

- **Shared output** (``runtime/shared_output_node.h``): the source owns a
  ``REF<T>`` output and graph-local REF state; the capture sink records the
  producer's reference (``make_shared_output_source_node`` /
  ``make_shared_output_capture_node``, addressed by ``output_key(path)``).
- **Context** (``runtime/context_node.h``): the same primitive with
  wiring-scoped keys — ``context_output_key(scope, …)`` plus
  ``make_context_source_node`` / ``make_context_capture_node``. Context keys
  are wiring-time identifiers for scope resolution; they are **not** runtime
  ``GlobalState`` storage locations for copied reference values. The
  user-facing wiring surface is described in *Contexts* below.
- **Subscription service**: the source owns a ``TSS<K>`` output and graph-local
  reference counts; capture sinks enqueue key add/remove intents and schedule
  the source (``make_subscription_key_source_node`` /
  ``make_subscription_key_capture_node``). Keys publish in the owning graph's
  capture cycle; a dynamically-started nested client hands off on the next
  cycle. Releases are reference-counted across captures
  (``tests/cpp/test_service_node.cpp``).
- **Request/reply service**: the source owns ``TSD<int, request_schema>``.
  Each live client instance has a stable runtime request id; capture sinks
  queue source-local deltas. Same-cycle captures for one client combine into
  one delta, while captures from successive cycles are published in order, at
  most one per client per cycle. Different clients can still be published in
  the same source mutation, so the request delta is **cumulative**
  (``make_request_input_source_node`` / ``make_request_input_capture_node``;
  proven by "request/reply source emits cumulative client requests" in
  ``test_service_wiring.cpp``). The implementation output is published using
  the transport plan above. A self-coupled implementation therefore has the
  observable sequence ``[None, response]``; a service/adaptor-dependent or
  recursive implementation retains ``[None, None, response]``; and a truly
  decoupled external response can arrive without an engine-imposed cycle.

Related decision recorded with this layer: real-time wall-clock scheduler
alarms use the normal graph schedule queue — ``NodeScheduler(...,
on_wall_clock=true)`` is enabled only for real-time graph executors, where
engine time is wall-clock-aligned; simulation rejects wall-clock alarms because
simulated time cannot be advanced by host time.

A wall-clock alarm that is already **due** when ``schedule`` runs — the wall
clock crossed the requested time between the caller computing it and the
scheduler re-reading the clock, which a polling node makes arbitrarily likely
— is delivered on the next evaluatable cycle
(``max(evaluation_time + MIN_TD, wall now)``, the authoritative Python alarm
sweep's fire time), never dropped. Dropping it would silently kill a
self-rescheduling alarm chain: an evaluation-time ``schedule`` at or before
``now`` stays a no-op, because there the caller is scheduling from within the
cycle that already satisfies the request.


Wiring surface
--------------

A service is declared as a plain struct naming its schemas. The type aliases a
descriptor declares are its **flavour tag** — exactly one of the three alias
sets must be present, and the sets are mutually exclusive (checked by concepts
at compile time: ``output_schema`` = reference, ``key_type`` +
``value_schema`` = subscription, and ``request_schema`` with an optional
``response_schema`` = request/reply):

.. code-block:: cpp

   struct ReferencePricesService          // reference service
   {
       static constexpr std::string_view name{"reference_prices"};
       using output_schema = TSD<Int, TS<Int>>;
   };

   struct PricesService                   // subscription service
   {
       static constexpr std::string_view name{"prices"};
       using key_type     = Int;
       using value_schema = TS<Int>;
   };

   struct AddOneService                   // request/reply service
   {
       static constexpr std::string_view name{"add_one"};
       using request_schema  = TS<Int>;
       using response_schema = TS<Int>;
   };

   struct PublishService                  // reply-less request/reply sink
   {
       static constexpr std::string_view name{"publish"};
       using request_schema = TS<Int>;
   };

An implementation is an ordinary node or sub-graph whose signature matches the
flavour's contract — a subscription implementation receives the service's key
set (``In<"keys", TSS<K>>``), a request/reply implementation receives the
request dictionary (``In<"requests", TSD<Int, request_schema>>``) and produces
the keyed response dictionary, and a reference implementation simply produces
``output_schema``. An implementation may declare ``Scalar<"path", Str>`` to
receive the service path it was registered under (path injection).

Registration binds ``Impl`` to the service at a path. Consumption goes through
the **ordinary** ``wire<>`` verb: the service descriptor is passed where a node
or graph type would go, and a wiring customization point (gated on the flavour
concepts above) dispatches to the right boundary machinery. Registration is
**separate** from client use — clients resolve whatever implementation was
registered:

.. code-block:: cpp

   using namespace hgraph::service;

   // register (usually once, at an outer graph):
   register_reference_service<ReferencePricesService, ReferencePricesImpl>(w);
   register_subscription_service<PricesService, PricesImpl>(w);
   register_request_reply_service<AddOneService, AddOneImplNode>(w, path("premium"));
   register_request_reply_service<PublishService, PublishImpl>(w, path("events"));

   // client side — the flavour tag selects the call shape:
   auto prices = wire<ReferencePricesService>(w);                   // reference: no argument
   auto quote  = wire<PricesService>(w, instrument);                // subscription: the key
   auto reply  = wire<AddOneService>(w, path("premium"), request);  // request/reply: the request
   wire<PublishService>(w, path("events"), event);                  // reply-less: returns void

When a non-default path is used, ``service::path("…")`` is always the **first**
argument after ``w`` (for registration and consumption alike). Passing an
explicit output schema (``wire<Service, Schema>``) is rejected — a service's
output schema is defined by its descriptor.


Implementing a service
----------------------

An implementation is an ordinary node (``eval``) or graph (``compose``); the
registration machinery feeds it the flavour's input and captures its output.
There are two routes.

**Single interface** — ``register_*_service<Service, Impl>(w[, path])``: the
implementation's **first time-series parameter** receives the flavour input and
its output (node ``Out<>`` / graph return port) is captured as the service
output. The per-flavour contract, with the complications each one must handle:

- **Reference** (``output_schema``): produce the output — there is no service
  input. The implementation is source-shaped, so it must initiate itself
  (typically ``schedule_on_start = true``, or a scheduler).
- **Subscription** (``key_type`` + ``value_schema``): input is the subscribed
  key set ``TSS<key_type>``; output is ``TSD<key_type, value_schema>``.
  Complications: the key set is **invalid until the first subscription
  arrives** — declare the input ``InputValidity::Unchecked`` and guard
  ``if (!keys.valid()) return;``. Keys come and go: on each tick erase
  ``keys.removed()`` from the output and (re)publish entries for the live keys
  through one ``begin_mutation``.
- **Request/reply** (``request_schema`` + ``response_schema``): input is the
  request dictionary ``TSD<Int, request_schema>`` keyed by a **stable per-client
  request id**; output is ``TSD<Int, response_schema>`` keyed by the **same
  id** — that is how a reply finds its client. Complications: declare the input
  ``InputValidity::Unchecked`` and gate on ``requests.modified()``; erase
  ``removed_items()``; a request element that ticked **invalid** means the
  client's request went away — erase that reply too.
- **Reply-less request/reply** (``request_schema`` only): input is the same
  stable-client-id ``TSD<Int, request_schema>`` and the implementation is a
  sink (a node/graph with no output). The public call remains
  ``wire<Service>(w, request)`` but returns ``void``; no reply source, response
  capture, or response feedback edge is built.

.. code-block:: cpp

   struct AddOneImplNode
   {
       static constexpr auto name = "add_one_impl_node";

       static void eval(In<"requests", TSD<Int, TS<Int>>, InputValidity::Unchecked> requests,
                        Out<TSD<Int, TS<Int>>> out)
       {
           if (!requests.modified()) { return; }

           auto mutation = out.begin_mutation(out.evaluation_time());
           for (const auto &[request_id, request] : requests.removed_items())
           {
               static_cast<void>(mutation.erase(request_id));
           }
           for (const auto &[request_id, request] : requests.modified_items())
           {
               if (!request.valid()) { static_cast<void>(mutation.erase(request_id)); continue; }
               Value response{request.value() + Int{1}};
               mutation.set(request_id, response.view());
           }
       }
   };

**Path injection**: an implementation (node or graph) may declare a scalar
parameter named exactly ``path`` (``Scalar<"path", Str>``); it receives the
path the implementation was registered under, so one implementation can serve
several paths with path-dependent behaviour.

**Multiple interfaces** — one implementation graph can serve several service
interfaces at once. Register it with
``register_services<Impl, Services…>(w, path[, args…])`` and, inside its
``compose``, address each interface's boundary explicitly:

- ``service::impl_input<Service>(w[, path])`` returns the flavour input —
  ``Port<TSS<key_type>>`` for a subscription service,
  ``Port<TSD<Int, request_schema>>`` for request/reply (a reference service
  has no input);
- ``service::impl_output<Service>(w[, path], port)`` publishes the
  implementation's result as that service's shared output (reference,
  subscription, and reply-full request/reply; a reply-less service has no
  output endpoint).

.. code-block:: cpp

   struct MultiRequestReplyImpl
   {
       static void compose(Wiring &w, Scalar<"path", Str> path)
       {
           const auto custom = service::path(path.value());

           auto add_one_requests = service::impl_input<AddOneService>(w, custom);
           auto add_ten_requests = service::impl_input<AddTenService>(w, custom);

           auto add_one_replies = wire<AddOneImplNode>(w, add_one_requests).as<TSD<Int, TS<Int>>>();
           auto add_ten_replies = wire<AddTenImplNode>(w, add_ten_requests).as<TSD<Int, TS<Int>>>();

           service::impl_output<AddOneService>(w, custom, add_one_replies);
           service::impl_output<AddTenService>(w, custom, add_ten_replies);
       }
   };

   // registration — the interface list is asserted against the descriptors:
   service::register_services<MultiRequestReplyImpl, AddOneService, AddTenService>(w, custom);

``impl_input`` / ``impl_output`` bind directly to the flavour's boundary source
for the given path, so the graph may freely mix flavours (e.g. consume a
subscription key set and publish both a subscription output and a reference
output). The implementation graph is wired once per registration; clients then
consume each interface with the ordinary ``wire<Service>`` calls.


Implementations are inlined, not nested (and may own push sources)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Registration does **not** wire anything. It records a *materializer candidate*
(``Wiring::register_service_implementation_candidate``).
``Wiring::finish_top_level`` calls ``Wiring::build_services()`` automatically;
authors may also call ``build_services()`` explicitly to materialize current
demand, and finishing calls it again for any later demand. ``finish_subgraph``
does not perform this automatic materialization. Each requested materializer
calls ``WiredFn::wire(target, …)``, the **inline**
verb, not ``WiredFn::compile``, which is what produces a ``CompiledSubGraph``
for ``map_``/``switch_``. An implementation's nodes are therefore ordinary nodes
of the registering (top-level) graph.

Two consequences worth stating explicitly, because they are the opposite of the
upstream Python reference:

* **An implementation may own a push source.** ``@push_queue`` / a
  ``make_push_source_node`` builder inside an implementation body is legal and
  supported: the node lands in the root graph's push prefix
  (``build_ranked_graph`` ranks push sources first) and is drained by the
  real-time executor's push phase like any other root push source. This is the
  intended way to feed a service from an external, thread-driven source — no
  adaptor is required to get a push queue into a service. Upstream instead
  compiles a ``@service_impl`` into a nested graph node
  (``create_graph_builder(sink_nodes, False)``) and rejects push sources there.
  Coverage: ``tests/cpp/test_service_push_sources.cpp`` and
  ``python/tests/test_service_push_sources.py`` (reference, subscription,
  request/reply and adaptor implementations, plus the two-implementations case).
  The usual real-time rule still applies — a graph carrying a push source needs
  a real-time executor.
* **An implementation cannot be registered inside a sub-graph.** Registration
  from a ``WiringKind::SubGraph`` wiring throws (*"service/adaptor
  implementations cannot be registered inside an isolated sub-graph"*), which is
  what keeps the inlining target unambiguous.

Genuine nested children are unaffected: a push source inside a
``map_``/``mesh_``/``switch_``/``reduce``/``nested_``/``try_except_``/component
child is still rejected, because a graph with a push prefix never gets a nested
graph type interned (``GraphBuilder::nested_type()``). See :doc:`nested_graphs`.

Keyed-service transport planning also relies on this inlining. Once all
demanded request/reply and subscription implementations have materialized,
wiring can inspect the actual native dependency graph rather than infer
behavior from a decorator or an API signature. ``impl_input``/``from_graph``
records the implementation's request source, ``impl_output``/``to_graph``
records its response, and the planner selects one immutable transport before
ranks are built. The Python decorators use this same erased C++ path; Python
does not repeat the analysis.


The service and adaptor surfaces are one boundary model
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Services and adaptors are not parallel implementations of the same idea; they
are two spellings over one. Per :doc:`../rfc/rfc_0011_source_only_adaptor_collapse`:

* **One relay.** ``boundary_detail::shared_output_relay_source`` and
  ``shared_output_relay_capture`` (``types/graph_wiring.h``) are the single
  implementation of the source/capture pair. ``service::detail::
  reference_shared_output_source`` and ``adaptor::detail::output_source`` were
  the same function under two names; both now forward.
* **One path type.** ``service::ServicePath`` and ``adaptor::AdaptorPath`` are
  aliases of ``hgraph::BoundaryPath``.
* **``from_graph`` / ``to_graph`` work for services**, as the adaptor spelling
  of ``impl_input`` / ``impl_output``. A reference service has no client input
  and therefore no ``from_graph``.
* **Clients of either family may pass wiring-time scalar options**. Services
  and plain adaptors enforce cross-client agreement at one concrete path. A
  multi-client service adaptor follows released hgraph's more expressive rule:
  scalar options qualify the native path, so equal configurations share one
  implementation and differing configurations at the same logical path
  materialize separate implementations. **Either family may take time-series
  inputs supplied at registration**.
* **``register_services`` is lazy** and, with one interface, is the by-stub
  single-interface registration. Its interface pack **may mix services and
  adaptors**, so "a sink-only interface in, a source-only interface out" is one
  atomic registration.
* **A catch-all implementation** (``interfaces=()``) is available from
  ``@service_impl`` as well as ``@adaptor_impl``.

The two concepts are **disjoint**: a source-only adaptor once satisfied both
``adaptor_interface`` and ``reference_service_interface``, making
``wire<Interface>`` ambiguous in any translation unit including both headers.
``reference_service_interface`` now excludes ``adaptor::interface``-derived
types, detected through a structural tag so ``service_wiring.h`` stays
independent of ``adaptor_wiring.h``.

For new code, prefer a service whenever its contract fits. A reference service
covers source-only publication, a reply-less request/reply service covers a
keyed sink, and reply-full request/reply or subscription services cover
correlated external exchanges without imposing feedback on a decoupled
implementation. The plain adaptor spelling remains useful for an unkeyed
merged stream or for compatibility with existing adaptor APIs; it is no longer
required merely to obtain the direct external-transport path.

Adaptors
--------

An adaptor is the graph's boundary to the *outside world*: one implementation
owns the external interaction, and client code exchanges time-series with it
through an interface descriptor. Where a **service** descriptor is tagged by
its schema aliases, an **adaptor** descriptor is tagged by deriving from
``adaptor::interface``, plus ``input_schema`` (what clients send in) and/or
``output_schema`` (what clients receive) — omit one for a sink-only or
source-only adaptor:

.. code-block:: cpp

   struct LoopbackAdaptor : adaptor::interface
   {
       static constexpr std::string_view name{"loopback"};
       using input_schema  = TS<Int>;
       using output_schema = TS<Int>;
   };

Clients use the ordinary ``wire<>`` verb, exactly like services:
``wire<LoopbackAdaptor>(w, input)`` returns the adaptor output (an
``output_schema``-only adaptor takes no port; an ``input_schema``-only adaptor
returns nothing). ``adaptor::path("…")`` — first argument after ``w`` — binds a
non-default instance.

**Implementing an adaptor.** The implementation is a graph registered with
``register_adaptor<Interface, Impl>(w[, path])``. Inside its ``compose`` it
addresses the client-facing boundary through two helpers (the adaptor-side
mirror of ``impl_input`` / ``impl_output``):

- ``adaptor::from_graph<Interface>(w[, path])`` — the merged client **input**
  stream (what clients passed to ``wire<Interface>``);
- ``adaptor::to_graph<Interface>(w[, path], port)`` — publish the adaptor
  **output** back to clients.

.. code-block:: cpp

   struct LoopbackAdaptorImpl
   {
       static void compose(Wiring &w)
       {
           auto input  = adaptor::from_graph<LoopbackAdaptor>(w);
           auto output = wire<EchoNode>(w, input);
           adaptor::to_graph<LoopbackAdaptor>(w, output);
       }
   };

   // in the consuming graph:
   adaptor::register_adaptor<LoopbackAdaptor, LoopbackAdaptorImpl>(w);
   auto out = wire<LoopbackAdaptor>(w, some_input);

The same complications as services apply, plus the external-world ones the
adaptor exists to own: an implementation that talks to an external system is
where a **push source** (real-time injection of external events) and the
external resource's lifecycle live — client graphs never see them. Path
injection works as for services (``Scalar<"path", Str>``), and one
implementation can serve **multiple interfaces** via
``register_adaptors<Impl, Interfaces…>(w, path)`` — e.g. a sink-only interface
in, a source-only interface out:

The task ownership, sender admission, stop/join, simulation specialization,
and protocol-confirmation rules for such an implementation are defined in
:doc:`real_time_adaptors`.

.. code-block:: cpp

   struct MultiAdaptorImpl
   {
       static void compose(Wiring &w, Scalar<"path", Str> path)
       {
           const auto custom = adaptor::path(path.value());
           auto input  = adaptor::from_graph<MultiInAdaptor>(w, custom);   // sink-only in
           auto output = wire<EchoNode>(w, input);
           adaptor::to_graph<MultiOutAdaptor>(w, custom, output);          // source-only out
       }
   };

   adaptor::register_adaptors<MultiAdaptorImpl, MultiInAdaptor, MultiOutAdaptor>(w, custom);

Adaptor paths support the same scalar-qualified form as service paths
(``adaptor::path("typed", arg<"side">(Str{"primary"}))``), the same
``default_path`` descriptor override, and the same duplicate-registration
rejection.

Under the hood adaptors reuse the shared-output source/capture substrate
(``runtime/shared_output_node.h``) — the same boundary model as everything
else on this page. Code: ``include/hgraph/types/adaptor_wiring.h``; tests:
``tests/cpp/test_adaptor_wiring.cpp``.

Service adaptors — per-client keyed adaptors
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A plain adaptor merges all clients into one stream and broadcasts one output.
A **service adaptor** applies the request/reply multiplexing model to an
adaptor boundary: every client gets its **own** keyed exchange with the
implementation. The descriptor derives from ``service_adaptor::interface``
(with the same ``input_schema``/``output_schema`` aliases); clients call
``wire<Interface>(w[, path], input)`` and receive their own reply.

The implementation-side helpers change shape accordingly:

- ``service_adaptor::from_graph<Interface>(w[, path])`` returns
  ``Port<TSD<Int, input_schema>>`` — **all** client inputs, keyed by a stable
  per-client id;
- ``service_adaptor::to_graph<Interface>(w[, path], port)`` publishes
  ``Port<TSD<Int, output_schema>>`` — replies keyed by the **same id**.

The implementation therefore carries exactly the request/reply service
complications (gate on ``modified()``, erase ``removed_items()``, treat an
invalid element as a departed client — see *Implementing a service* above):

.. code-block:: cpp

   struct AddTwentyServiceAdaptor : service_adaptor::interface
   {
       static constexpr std::string_view name{"add_twenty_adaptor"};
       using input_schema  = TS<Int>;
       using output_schema = TS<Int>;
   };

   struct AddTwentyServiceAdaptorImpl
   {
       static void compose(Wiring &w, Scalar<"path", Str> path)
       {
           const auto custom   = service_adaptor::path(path.value());
           auto       requests = service_adaptor::from_graph<AddTwentyServiceAdaptor>(w, custom);
           auto       replies  = wire<AddTwentyServiceAdaptorImplNode>(w, requests)
                                     .as<TSD<Int, TS<Int>>>();
           service_adaptor::to_graph<AddTwentyServiceAdaptor>(w, custom, replies);
       }
   };

Registration mirrors the other kinds: ``register_service_adaptor<Interface,
Impl>(w[, path])`` and multi-interface ``register_service_adaptors<Impl,
Interfaces…>(w, path)``; ``service_adaptor::path`` accepts the qualified form
and ``ServiceAdaptorPath`` is an alias of ``ServicePath``. Proven by
"service adaptors collect multiple client requests" in
``tests/cpp/test_service_wiring.cpp`` (two clients, each receiving its own
keyed reply through one implementation).

Python exposes the same native exchange through ``@service_adaptor`` and
``@service_adaptor_impl``.  The interface currently declares exactly one
time-series request and one time-series response; use a bundle schema for a
multi-field protocol.  A client may pass the path in either normal hgraph
form, ``stub("path", request)``, or as ``stub(request, path="path")``.
Single-interface implementations are registered automatically through
``register_adaptor``.  Multi-interface implementations use ``from_graph`` and
``to_graph`` inside the implementation body, matching the C++ explicit-stub
shape.  Both Python forms delegate to the erased C++ runtime functions; they
do not implement a second request/reply engine in Python.

Scalar interface arguments are wiring-time configuration. Python lowers each
distinct configuration to a concrete qualified C++ path while retaining the
logical path injected into the implementation. Two mapped clients calling
``stub("route", False, value)`` therefore share one keyed implementation; a
direct client calling ``stub("route", True, value)`` materializes a second
implementation under the same logical ``"route"`` path. Native C++ code uses
the equivalent explicit spellings
``service_adaptor::path("route", arg<"mode">(Bool{false}))`` and
``service_adaptor::path("route", arg<"mode">(Bool{true}))``. This is a
wiring-only expansion onto native paths, not a Python transport runtime. The
split client form retains the selected concrete path from ``from_graph`` for
the matching ``to_graph`` request id. A multi-interface implementation is
materialized as one complete interface pack per configuration, so equal
configurations share an instance independently of interface wiring order.

**Paths.** Services are addressed by ``ServicePath`` (``service::path("…")``;
the default when omitted, overridable per descriptor via a
``static constexpr std::string_view default_path`` member). Path resolution
derives the concrete storage keys (``reference_output_path`` /
``subscriptions_path`` / ``request_input_path`` /
``request_reply_output_path`` …) so distinct paths keep independent shared
outputs — the same service can be registered with different implementations
under different paths and each client binds to the implementation at its own
path.

Paths may be **qualified with scalar arguments**:
``service::path("prices", arg<"tier">(Str{"premium"}))``. The arguments are
folded (escaped) into the path string, so each distinct argument set is an
independent instance, and the implementation's ``Scalar<"path", Str>``
receives the full qualified value. This is also how **template service
descriptors** are kept apart: a ``template <typename T> struct Service`` binds
each instantiation as its own concrete interface, with a qualified path
carrying the type tag (e.g. ``arg<"T">(Str{"Int"})``).
The argument's type counts: a float is written as ``str_`` writes it, in full
precision and always with a point or an exponent, so ``Float{1.0}`` gives
``[k=1.0]`` and ``Int{1}`` gives ``[k=1]``, two different instances.

Generic schema variables use the same path mechanism. For example,
``ScalarVar<"NUMBER", Int, Float>`` is resolved by a client or an explicit
``arg<"NUMBER">`` binding, and the resulting ``[NUMBER=int]`` or
``[NUMBER=float]`` suffix identifies the concrete service instance. Python's
``service[NUMBER:int]`` spelling resolves through the C++ ``ResolutionScope``
and emits that identical suffix; it does not add a Python service runtime.

**Boundary ports are adapted like node inputs.** A capture is built from the
interface schema, never from the schema of the port it is given.
``boundary_detail::shared_output_relay_capture`` and the request captures pass
the port through ``adapt_source_for_input``, so an implementation may publish,
and a client may pass, a derived type or a ``REF``-shaped port.

**Duplicate registration is a wiring error.** Every registration records its
base path on the ``Wiring`` (``register_built_service_path``); registering a
second implementation for the same service kind + path throws
``std::invalid_argument`` when the graph is built.

**Semantics proven by tests** (``test_service_wiring.cpp``): a reference client
reads the implementation output by reference (no copy); paths keep shared
outputs separate; a subscription client's key transitions reach the
implementation in order and the response flows back keyed with Python timing;
request/reply replies remain keyed by the client's request id; decoupled and
self-coupled implementations select direct and request-deferred transport;
service-dependent request/reply selects full feedback while subscription keeps
its direct selected-response path; two clients'
requests reach the implementation as one cumulative delta.


How a client expression lowers
------------------------------

``register_*_service`` compiles the implementation (node or sub-graph) and the
flavour's source node; ``wire<Service>(w, …)`` wires the capture sink for the
client's input side (subscription key / request value) and binds the client's
output to the source-owned output (reference / response) — all with the
ordinary ``wire<>`` machinery, entered through the ``wire_customization``
extension point. Interning follows the normal rules: the service struct,
path, and implementation identity fold into the node intern keys, so a service
registered once and consumed many times shares one source/impl instance per
path. Service markers (``…_source_marker`` / ``…_capture_marker`` in
``service_wiring.h``) provide the interning identities for the synthesized
nodes.


Contexts
--------

The user-facing context wiring surface (approved 2026-07-04). A context is a
**wiring-scoped named port**: a graph publishes a time-series under a name for
the duration of a wiring scope, and anything wired inside that scope can
consume it without threading the port through every intermediate signature.

.. code-block:: cpp

   struct PricingGraph
   {
       static void compose(Wiring &w, Port<TS<Float>> price)
       {
           context::scope<"price"> ctx{w, price};   // publish for this scope
           wire<Consumer>(w);                        // resolves the context
           // ctx pops at scope exit
       }
   };

   struct Consumer
   {
       static constexpr auto name = "consumer";
       // An ordinary time-series input, auto-wired from the nearest enclosing
       // ``context::scope<"price">`` — callers do not pass it.
       static void eval(Context<"price", TS<Float>> price, Out<TS<Float>> out)
       {
           out.set(price.value() * 2.0);
       }
   };

The pieces (``types/context_wiring.h``):

- ``context::scope<"name"> ctx{w, port};`` — RAII publisher. Pushes the erased
  port onto the wiring-time **context stack**; pops on destruction. The stack
  lives on the ``OperatorRegistry`` singleton (the mesh-scope precedent: the
  build is single-threaded, no thread-locals, and the stack must survive
  machinery that compiles in a fresh ``Wiring``).
- ``Context<"name", Schema>`` — a node/graph signature marker: an ordinary
  time-series input (it participates in the input schema, activity and
  validity exactly like ``In``) whose **source is resolved at wiring time**
  from the nearest enclosing scope with a matching name, instead of being
  supplied by the caller. The published port's schema must satisfy the
  declared schema (REF-transparent, generic patterns allowed — a
  ``Context<"price", TsVar<"S">>`` binds whatever is published).
- ``context::get<Schema>(w, "name")`` — the function form for ``compose``
  bodies and ad-hoc wiring; returns a typed ``Port``. ``context::has(w,
  "name")`` supports optional consumption.

Semantics:

- **Nearest-wins shadowing**: scopes nest; a lookup walks the stack from the
  innermost entry. Same-name republication inside a nested scope shadows the
  outer one for the scope's duration.
- **Missing context is a wiring error** naming the context and where it was
  required.
- **Rank**: consumption is a direct port binding — an ordinary
  rank-constraining edge, so context consumers rank after the published
  port's producer. Across a compiled child boundary the port becomes an
  appended captured input, so the outer node retains the same rank dependency
  and the child sees an ordinary boundary binding.
- **Interning**: a node consuming a context is interned with the resolved
  source in its input identity, exactly as if the caller had passed the port.

Deliberate divergence from Python (recorded): Python's ``CONTEXT[T]`` resolves
by **type**, nearest-match; the C++ surface resolves by **name**. Names make
shadowing and multi-context graphs explicit and cheap to diagnose; the future
Python bridge can derive stable names for ``CONTEXT[T]`` compatibility.

Crossing a **compiled sub-graph boundary** uses the normal outer-port capture
protocol. A lookup from a fresh child ``Wiring`` registers the published port
as an implicit boundary argument; ``finish_subgraph`` appends its schema and
reports the actual outer source in ``CompiledSubGraph::captured_inputs``.
``nested_``, ``try_except_``, ``switch_``, ``dispatch_``, ``map_``, and
``mesh_`` all bind those captures through their existing outer input. Fixed
structural sources retain their shape and bind leaf by leaf. This is static
wiring metadata: it adds no runtime context relay, global lookup, or per-child
allocation. Captures are deduplicated against explicit inputs by source
identity.

Still deferred: ``Context<>`` params on operator implementations registered
via ``register_overload`` (the lifted-kernel path builds its inputs
separately). They are supported on directly wired nodes and graphs.

Tests: ``tests/cpp/test_context_wiring.cpp`` (scope binding, mixed
caller/context params, shadowing, keyword override, ``get``/``has``, generic
resolution, missing-context errors, direct and structural ``nested_`` imports,
switch/map/mesh imports, and stacked ``try_except_``); dispatch capture is
covered in ``tests/cpp/test_dispatch.cpp``. Python map/switch parity uses the
public ``eval_node`` path in ``python/tests/test_hgraph_api.py``.

Runtime service identity (the Python bridge)
--------------------------------------------

**Rulings (Howard, 2026-07-05):** Python implementations must be able to
serve C++ interface stubs (the reverse — C++ impls for Python-defined
stubs — is NOT required); identity is the **name-qualified full path**;
descriptors intern **by name and optional generic specialization** with
schema-match enforced on re-registration; the C++ template API stays
source-compatible; all three flavours land in one pass.

The design, following the ``WiredFn`` precedent (an erased core with the
templates as sugar):

- **``RuntimeServiceDescriptor``** — an immortal, name/specialization-interned
  record: ``{ name, specialization, flavour, schemas (output | key+value |
  request+response), default_path }``. C++ descriptor types synthesise one at first use;
  Python's service decorators build one from the stub's annotations.
  Re-registration with matching schemas returns the interned record
  (Python re-import tolerance); mismatched schemas throw. An empty
  specialization retains the original one-descriptor-per-name rule.
- **Identity** — the full path ALREADY embeds the service name
  (``ref_svc://<path>/<name>``) and already participates in node identity
  as the path scalar. The per-service marker templates
  (``typeid(x_marker<Service>)``) therefore de-template to per-ROLE
  typeids: ``(role-typeid, full-path scalar, schemas)`` is a total key.
  Two services cannot collide because descriptor names are unique by
  interning.
- **The erased core** — per flavour: client wiring
  (``wire_service_client(w, desc, path[, port])``) and implementation
  registration (``register_service_impl(w, desc, path, WiredFn impl)``)
  over the runtime descriptor. The existing templates delegate; Python
  implementations arrive as ``WiredFn`` graph callables (the same erasure
  ``map_``/``switch_`` consume).
- **Python surface** — ``@reference_service`` / ``@subscription_service``
  / ``@request_reply_service`` decorate stub functions (annotations give
  the schemas; calling the stub wires a client);
  ``register_service(stub_or_name, impl, path=...)`` registers a Python
  ``@graph``/``@compute_node`` implementation — by NAME for C++-defined
  interfaces (the Q1 direction: Python impls for C++ stubs).  The corresponding
  ``@service_adaptor`` / ``@service_adaptor_impl`` surface uses the same
  descriptor interning and erased native client/registration path. Constrained
  generic stubs are specialized explicitly (for example
  ``prices[NUMBER:int]``); their schemas and path suffix are produced by the
  native type resolver.

Status / deferred
-----------------

Landed and green: all three service flavours end-to-end (with path injection,
explicit and scalar-qualified paths, template descriptors,
duplicate-registration rejection, and multi-interface implementations via
``register_services`` + ``impl_input``/``impl_output``), adaptor foundations
(source/sink/duplex interfaces, ``from_graph``/``to_graph``, multi-interface
``register_adaptors``), **service adaptors** (per-client keyed exchange from
both C++ and Python),
shared outputs, the context source/capture primitive, the user-facing
**context wiring API** (``context::scope<"name">`` / ``Context<"name", S>`` /
``context::get`` — see *Contexts* above), and wall-clock alarms.

The Python external-resource families are also implemented over this common
boundary: Tornado HTTP/WebSocket/REST, catalogue, JSON, SQL, Delta Lake, Kafka,
and Perspective. Their Python code owns third-party transport objects; request
multiplexing, typed time-series values, deltas, graph scheduling, and execution
remain native. Optional dependencies are lazy and injectable for testing.

Deferred (see :doc:`roadmap` Priority 1):

- ``Context<>`` on registered operator implementations;
- application-specific authentication, retry, and deployment policy for
  external resources;
- ``@component`` and the recordable-id/traits ecosystem it depends on;
- the remaining advanced compatibility restrictions recorded in
  :doc:`roadmap`, such as Perspective multi-client reduction.
