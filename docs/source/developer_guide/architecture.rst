Runtime Architecture
====================

The C++ runtime should be organized around stable ownership boundaries:

- graph definition and wiring artifacts,
- runtime graph instances,
- node instances,
- time-series storage,
- scheduler and evaluation clock,
- lifecycle hooks,
- optional Python integration.

Node Metadata Ownership
-----------------------

Custom node labels and checkpoint identities live in shared snapshots outside
the graph's fixed node storage. Runtime instances keep their snapshot after a
wiring builder is edited or destroyed. Builder copies share it until a setter
detaches; a builder that is the sole owner can update its existing payload.
Builder mutation is a wiring-time operation and is not concurrent.

Snapshots allocate only the semantic fields present: a label, a checkpoint
identity, or both. Empty labels use the default name owned by the interned node
context; an empty identity uses a canonical immutable value. Node evaluation
does not select or copy these payloads. Diagnostic and checkpoint queries use
the existing node operations.

Fixed storage metrics exclude shared metadata and its ownership control block.
Measure live allocation bytes with wiring builders released as well as retained:
sharing saves copies across graph instances, but a single runtime with both
custom fields can retain some extra bytes compared with embedding them.

Global State Lifecycle
----------------------

``GlobalState`` remains an owning value with ordinary copy semantics.  A caller
may create and configure a state before wiring, then seed a ``Wiring`` or
``GraphBuilder`` from it.  Wiring owns its copy, a builder owns the completed
wiring seed, and each root graph instance receives its own copy exactly as it
does on the unseeded path.  Nested graphs continue to resolve the root graph's
state and never own a separate copy.

``GlobalContext`` is optional C++ authoring shorthand.  It selects one seed in
one process-wide slot (the build is single-threaded; there is no thread-local
anywhere in the runtime, ruling 2026-09-05) and rejects nesting.  A top-level
``Wiring`` constructed while it is active *binds* the selected state at
construction (``Wiring::seed_state``) and reads and writes it through that
binding; a context that exits early detaches every wiring it seeded, so reads
fall back to the wiring's own store and the build fails loudly rather than
dereferencing a dead state.  The context itself is not retained by the graph or
runner.  C++ callers read the completed owned copy from the executor's root
``GraphView`` as before; automatic copy-back is a language-bridge concern.

Language bridges do not use the context.  The Python bridge keeps a seed in
thread-local *Python* state, hands it to each top-level ``Wiring`` directly
(``Wiring(GlobalState &)``), and copies the root graph's final state back only
after the runner finishes; a child wiring reads the root's seed through its own
binding.  That explicit binding is what lets distinct runs proceed on distinct
threads.  The graph never borrows the Python seed and there is no alternate
external-state path in ``GraphBuilder`` or the runtime.

Duration-window deadlines belong to one root execution. The root global state
holds the expiry service in a private typed field alongside the configuration
map. Each graph attaches its owned duration windows after node start and
checkpoint restoration, before notifying observers that the graph has
started. The first owner creates the service. Nested owners retain a weak
reference to that same service. A graph without
eligible windows allocates no expiry service, subscription or deadline queue.
Growing lists and dictionaries observe slot membership on planned
window-bearing branches. Removing a slot cancels its descendant alarms at
logical removal, while the ordinary removed-value view is still readable.
Stopping a nested graph cancels its own registrations. Stopping the root
releases the service.

For example, start two roots ten microseconds apart and push one sample into a
two-microsecond window in each at startup. The roots report their own next
deadlines at offsets 3 and 13 from the first start. Copying the public
configuration between the running roots copies only user values. Expiring
or stopping the first root leaves the second window live until offset 13.
The private field is also outside checkpoint images and Python enumeration.

Prepared global entries
~~~~~~~~~~~~~~~~~~~~~~~

A node with a closed key/type contract binds each entry during construction
using ``GlobalStateView::prepare(key, binding)``. Conflicting declarations or
seed types fail then. An unseeded bound entry remains absent; ``is_prepared``
queries its declaration independently of ``contains`` and ``size``. Copy-out
omits entries which have never received a value.

The returned ``PreparedGlobalEntry`` borrows a stable cell. Its ``get`` and
``set`` avoid key lookup and type-system locking; the caller supplies the
already checked type. ``set`` retains before replacing, preserving the old
value on retention failure. Erasure and wholesale replacement of prepared
storage are rejected. Owner move, assignment or destruction invalidates its
handles; prepare fresh handles for copied or replacement stores.

Native nodes may define ``prepare(const NodeView &)`` to cache typed entry
handles and value plans after graph attachment, before start hooks. Preparation
cannot publish or schedule. Language-level closed-key checks also run while
wiring known nested graphs, before any root hook starts. Node preparation binds
handles against the final run copy; it does not replace that earlier validation.

Clock And Execution Mode
------------------------

HGraph is a time-series processor, so time is part of the runtime contract rather than an incidental utility. All HGraph runtime code must use the HGraph clock abstraction. Runtime code must not read process wall-clock time directly except inside the clock implementation.

The clock exposes three related time concepts:

``evaluation_time``
    The activation time for the current evaluation cycle. This is the event time that caused the graph to run. It can also be thought of as the graph's current logical time.

``now``
    The runtime's current approximation of "now".

    In ``RealTime`` mode, ``now`` is derived from the computer clock in UTC.

    In ``Simulation`` mode, ``now`` is an implementation-specific approximation of what ``now`` could have been in real-time mode if the event had triggered at wall-clock time. The implementation should preserve that intuition, but the exact mechanism is not part of the semantic contract.

``cycle_time``
    The elapsed time from the beginning of the current evaluation cycle to the current point in that cycle. This represents processing lag within the cycle.

C++ user-authored nodes receive this through ``EvaluationClockView``, a borrowed
read-only type-erased view. The engine/runtime owns and mutates the clock state;
node code only observes it.

Run-level control is exposed separately through ``EngineControlView``. This
copyable borrowed injectable exposes mode, bounds, clock, stop state, and
``request_stop()`` without exposing executor ownership or ``run()``. A stop
request is processed after the current graph evaluation cycle completes.

Execution Modes
~~~~~~~~~~~~~~~

The engine has two primary execution modes, ``RealTime`` and ``Simulation``,
and one driven from outside, ``ExternallyDriven`` (``GraphExecutorMode`` in
``runtime/executor.h``).

In ``Simulation`` mode, time is compressed. The engine does not wait between scheduled events. It processes events as quickly as possible while preserving event-time ordering.

In ``RealTime`` mode, the engine attempts to align event processing with wall-clock time. If an event is scheduled for the future, the engine waits until wall-clock time reaches that event time. If the engine is already behind, it evaluates immediately. Waiting would only increase the lag.

In ``ExternallyDriven`` mode neither the schedule nor the wall clock decides when a cycle runs: the caller does. The executor is **stepped** rather than run — ``run()`` throws, and ``start_external`` / ``step`` / ``stop_external`` replace the loop — so the caller's thread does the driving and the evaluation time is an argument. This is the substrate for a distributed nested graph (RFC 0037), where a worker is handed an evaluation time and reports back what its children want next.

The engine does not skip scheduled events. If event coalescing or collapsing is required, that behavior belongs to a source node. A collapsing source node may choose to combine external events before introducing them into the runtime, but that is source-node behavior, not scheduler behavior.

A stepped graph can also be captured and restarted whole (RFC 0039). ``capture_external`` returns the image of every node at the last completed step — between two calls nothing is in flight, so that boundary is the consistency cut — and ``start_external_restored`` replaces ``start_external``, importing an image before the start phase runs. Both drive ``GraphCheckpointCoordinator`` with a whole-graph selection, so the graph must be wired inside a checkpoint scope: an image names its nodes by checkpoint identity. They are the mechanism without the completed-day policy; configured component recovery stays refused on this mode.

That invariant is what makes ``step`` **refuse** an evaluation time later than ``next_scheduled_time()``. A node is evaluated only when its scheduled slot is exactly the evaluation time, and a slot already in the past is neither evaluated nor carried into the next scheduled time — so stepping over due work would discard it silently. The looping modes cannot reach that state because they always evaluate at ``next_scheduled_time()``; a caller must honour it just as ``single_nested_graph_propagate_schedule`` makes a local parent do.

Distributed evaluation
~~~~~~~~~~~~~~~~~~~~~~

``ExternallyDriven`` is what makes a child graph in another **process** an
ordinary child graph. The nested-graph contract is already ``evaluate(time)``
in, ``next_scheduled_time()`` out; distribution puts a transport between those
two calls, and adds copying, since a child in another process cannot bind to
the caller's outputs. The design record is RFC 0037; the layers are:

``runtime/distributed_child.h``
    A child driven by an external caller. Each boundary argument is a local
    **pull source** the driver stages a value into, and each result a local
    sink it reads back. Staging writes a plain value into ``GlobalState`` and
    schedules the source; the time-series write then happens inside the node's
    ``eval``, so the modified-time stamping is the runtime's own and cannot
    disagree with the cycle. Push sources are not merely banned here — a push
    source is a root-graph facility, and a distributed child stands in for a
    nested graph, which never has one.

``runtime/distributed_protocol.h``, ``runtime/distributed_transport.h``
    One request and one reply per cycle, carrying deltas encoded by the binary
    value codec (RFC 0017; RFC 0040's ``Fast`` profile), length-prefixed over a
    blocking byte stream. Converters are bound once, when a boundary slot is
    declared: a cycle takes no type-system lock, and each payload is written in
    place behind its length rather than encoded aside and copied.

``runtime/distributed_worker.h``, ``runtime/distributed_process.h``
    A worker cannot be **sent** its graph — a graph is code. It rebuilds the
    child from a *recipe* registered under a derived name in a translation unit
    both programs link, which is why the worker program is normally the calling
    program launched again.

``runtime/distributed_map.h``
    ``dmap_``: a ``map_`` whose per-key children run in workers. The caller
    partitions each cycle's TSD delta by key and each worker hosts an ordinary
    ``map_`` over its group, so per-key construction, teardown and state are
    the existing behaviour rather than a second implementation. The contract is
    equality with ``map_`` — the worker count is a throughput decision and must
    never be observable in the result.

Scheduling Semantics
~~~~~~~~~~~~~~~~~~~~

Scheduling is time based. All events scheduled for the same time are evaluated at the same ``evaluation_time``.

``evaluation_time`` is monotonic non-decreasing across evaluation cycles. Evaluation time must not move backwards.

Events are normally introduced through source nodes, but any node may schedule itself for future evaluation. Self-scheduling is a performance optimization that avoids creating stub source nodes only to represent timers.

Graph Flattening And Order
~~~~~~~~~~~~~~~~~~~~~~~~~~

Wiring produces a graph structure, but runtime evaluation operates over a flattened node set. The flattened set is fully ordered in rank order. That order is the evaluation order for the graph.

The order is part of the runtime invariant. During a cycle, a node may cause later-ranked nodes to become scheduled at the current ``evaluation_time``. That is valid because the later node has not yet been reached by the scan. A node must not schedule an earlier-ranked node for the current ``evaluation_time`` after that earlier node has already been passed. The graph is constructed so this cannot happen; if it does happen, the runtime should treat it as an invalid graph or scheduler bug rather than silently deferring or skipping work.

Graph Scheduler
~~~~~~~~~~~~~~~

The graph owns the schedule table used by the evaluation loop. This table
tracks graph notifications, the earliest node scheduler event, and the
earliest owned child-graph deadline for each node. The earliest eligible
deadline is the visible scheduled time. A child can update its contribution
independently of sibling deadlines and other wakes on the owner.

Graph notifications follow these rules:

- scheduling before the current ``evaluation_time`` is invalid and is the only
  hot-path validation check,
- scheduling at the current ``evaluation_time`` means "evaluate during the current cycle" if the node has not yet been reached,
- a node schedule is replaced when the existing time is consumed: earlier than
  the current ``evaluation_time``, or equal to it once the graph has started
  (the node has already run this cycle). Before the graph has started, an
  existing schedule at the start time is a pending start-cycle wake and a
  later request does not replace it (hgraph#2001); restart is not supported,
  so no earlier run can have left it,
- a node schedule is replaced when the new time is earlier than the existing time,
- the cached next scheduled time is updated only when the accepted time is
  strictly greater than the current ``evaluation_time`` and earlier than the
  current cache value.

``GraphView::next_scheduled_time()`` returns ``MAX_DT`` when no pending
scheduled time is cached. The graph stores this as an incrementally maintained
cached value rather than scanning the full schedule table on every executor
query. After graph start, the cache is seeded from the schedule table so
``schedule(now())`` can drive the first cycle. During evaluation, the cache is
reset and rebuilt by folding only schedule entries strictly after the current
``evaluation_time``. Successful dispatch consumes the node's current-cycle
notification and due child registrations before its after-node observers run.
The scheduler does not rewrite a same-cycle request to a
future time; ordering errors are graph/scheduler bugs, not implicit deferrals.
The runtime trusts the compiled wiring topology to prevent invalid same-cycle
backward scheduling. That contract should be protected with wiring/compiler
tests rather than additional production checks in the scheduling hot path.

The graph schedule is the only activation gate. There is deliberately no
eval-level bypass flag: if a node is scheduled at the current evaluation time,
the graph calls its eval operation; if it is not scheduled, it is not
considered. Active time-series inputs, node-local schedulers, ``schedule_on_start``,
and explicit graph scheduling APIs all express work by writing the graph
schedule table.

The evaluation cycle, end to end — every activation path funnels into the one
schedule table:

.. mermaid::

   flowchart TD
      advance["executor ops: advance evaluation_time<br/>(Simulation jumps; RealTime waits on the wall clock)"]
      drain["drain pending push values into push-source outputs<br/>(real-time root graphs only)"]
      expiry["root expires due window samples and notifies their readers"]
      scan["graph: scan nodes in rank order"]
      gate{"schedule[node] == evaluation_time?"}
      eval["node eval"]
      tick["output tick: record_modified"]
      notify["TSData observer set: notify"]
      sched["input notifier: schedule_node(downstream, now)"]
      selfsched["NodeScheduler / schedule_on_start<br/>also write the schedule table"]
      next["fold next_scheduled_time (MAX_DT = idle);<br/>executor advances or sleeps until then"]

      refresh["after callbacks finish, refresh deadlines for touched windows"]

      advance --> drain --> expiry --> scan
      scan --> gate
      gate -- "no" --> scan
      gate -- "yes" --> eval
      eval --> tick --> notify --> sched --> scan
      eval -.-> selfsched
      scan --> refresh --> next --> advance

Lifecycle Teardown
~~~~~~~~~~~~~~~~~~

**Rank invariant:** an input target link (including a ``REF``-adapted binding)
may only point at a **lower**-ranked node's output. Exactly three sanctioned
exceptions exist, each declared rather than accidental:

- ``feedback``'s delayed value edge (``rank_dependency = false``; one-cycle
  semantics);
- **output forwarding** — projection state such as the REF alternative store,
  whose links follow a *dynamic* target (whatever the reference currently
  designates) and therefore cannot be rank-ordered structurally;
- the boundary **capture's paired-source recovery input**
  (``rank_dependency = false``): the port-level link never constrains rank so
  the pairing itself cannot create a wiring cycle. How the pair is ordered and
  scheduled then splits by kind — the boundary scheduling matrix:

  - **Shared-output relays** (adaptor ``from_graph``/``to_graph``, reference
    and subscription service outputs, context/shared outputs) are
    **rank-correct and same-cycle**: pairs are declared with
    ``Wiring::add_same_cycle_pair``, which rank-constrains the paired source
    *after* every capture; ``Wiring::finish`` re-ranks the whole graph once
    **all** captures are known and then **validates** every pair's final order
    (this is what keeps chains of multiple adaptors/services correct — see the
    chained-adaptor test). Because the ordering is proven at wiring time, the
    runtime trusts it: a capture schedules its source for the **current**
    evaluation time with no hot-path checks (debug asserts only) — wiring-time
    validation over run-time cost, and never a next-cycle deferral papering
    over a ranking bug.
  - **Request stubs** (subscription keys, request/reply requests) are the
    sanctioned **next-cycle** forwarders: the pairing is rank-free (no rank
    dependency at all), and the capture forwards to the service source at
    ``evaluation_time + MIN_TD`` (current time during ``start``). The temporal
    break ensures client mutations never run the implementation in the same
    engine cycle. Request/reply responses additionally pass through an explicit
    outer-graph ``feedback`` edge before their shared response source is
    published. Request/reply clients are therefore excluded from indirect
    service ranking, permitting recursive and mutually dependent request/reply
    calls without making this a property of nested-graph consumers.

Anything else pointing backward is a wiring bug.

Subscription teardown is a **stop-time** responsibility: ``stop`` unbinds the
edge-established input links (``unbind_edges``, the dual of ``bind_edges``) and
releases output alternative-store subscriptions/links
(``release_alternative_subscriptions``) while **every producer's storage is
still alive**; by dispose time no cross-node references remain, and the
destructors' tolerant unbind paths are no-ops. The rank invariant makes
reverse-rank storage destruction safe for ordinary links; the stop-time
release is what makes it safe for the three sanctioned backward categories
above. A graph destroyed while still started is stopped by ``GraphValue``'s
destructor first (best-effort) for the same reason.

Edge bindings are established at graph **construction** (so a built graph is
inspectable before its first start). **Restart is not supported by design**
(ruling 2026-07-04): a stopped node/graph is never restarted — ``stop`` is a
step toward erase, run to guarantee the instance is clean before disposal.
No restart-aware rebind pass exists or is planned.

Runtime Diagnostics
~~~~~~~~~~~~~~~~~~~

Two hooks exist for the "which node is misbehaving?" question
(``tests/cpp/test_graph_introspection.cpp``):

- **Node identity on escaping exceptions.** An exception that leaves a node's
  ``start`` / ``evaluate`` / ``stop`` and would escape the **root** graph is
  re-thrown as ``std::runtime_error`` prefixed with
  ``node[<index> '<label-or-display-name>'] <phase> failed:``. The annotation
  happens only at the root boundary: exceptions inside nested graphs reach
  ``try_except_`` / per-node error capture unmodified, so ``NodeError``
  payloads keep the original message (see :doc:`error_handling`).
- **``GraphView::dump()``** returns a human-readable snapshot — graph name,
  lifecycle state, ``evaluation_time`` / ``next_scheduled_time``, then one
  line per node with its index, display name/label, and current
  graph-schedule entry (``-`` = not scheduled). ``GraphView`` also exposes
  ``node_scheduled_time(index)`` for programmatic inspection. Intended for
  logging and debugger use, not as a stable machine format.

Evaluation Cycle
~~~~~~~~~~~~~~~~

Each evaluation cycle runs at one ``evaluation_time``.

Graph instances are currently treated as run-and-dispose objects. ``stop()``
is cleanup before disposal; restarting a stopped graph instance is not part of
the runtime contract.

The normal cycle shape is:

1. run one-shot before-evaluation callbacks,
2. notify lifecycle observers before graph evaluation,
3. scan flattened nodes in rank order,
4. evaluate nodes whose graph schedule equals ``evaluation_time``, notifying
   lifecycle observers immediately before and after each node's evaluation,
5. fold future node schedules into the clock's next scheduled evaluation time,
6. notify lifecycle observers after graph evaluation,
7. run one-shot after-evaluation callbacks,
8. advance the engine clock.

This shape is uniform for root and nested graphs alike: a nested graph's own
``evaluate`` call brackets its scheduled nodes with the same before/after
graph- and node-evaluation notifications, on the same shared observer list
(see "Lifecycle Observers" below) — an observer registered once on the
executor sees every graph in the run, not just the root.

Push-source nodes are specialized node implementations, but they are still
evaluated through the normal node evaluation interface. A push-source node owns
its queue, exposes a sender during ``start``, and drains/applies queued messages
from its ``eval`` implementation. In real-time mode, the evaluation clock owns
the condition-variable wake-up state used to notice queued push messages; in
simulation mode, push-source nodes are not supported. The graph/evaluator must
not call a generic ``apply_message`` node operation directly.

Node Evaluation
~~~~~~~~~~~~~~~

A scheduled node still has to satisfy its node-level readiness rules. The node
must have the required valid inputs, and nodes that require all-valid input
state must enforce that before invoking user code or system-node code. Eval
does not re-poll active input ``modified`` flags; those inputs schedule the node
through their notification path when a relevant source ticks, binds, rebinds, or
unbinds.

A node that uses a scheduler consumes due scheduler events after its eval
operation and then re-arms the graph schedule from the next pending event, if
one remains. Cancellation happens during evaluation, so a cancelled event simply
does not re-arm a future graph schedule entry.

Nested graph evaluation uses the same cache. At the end of a nested graph
evaluation block, the nested graph schedules its parent node at the cached next
scheduled time, when one exists. That is the pull half of nested scheduling
delegation; out-of-band child schedules still push to the parent immediately
through ``nested_schedule_node_impl``.

Errors raised during evaluation should be surfaced deterministically. If the node schema provides an error output, the node may capture the error there. Otherwise, the exception is propagated as an evaluation failure.

Node Scheduler
~~~~~~~~~~~~~~

The per-node scheduler remains part of the runtime contract. It supports multiple pending events, optional tags, replacement by tag, cancellation, and advancement after due events have fired. Any string, the empty string included, is a tag; an untagged event has no tag at all. A request whose time is not in the future is dropped and reported to the caller (``schedule`` returns ``false``). ``SingleShotScheduler`` is a narrowed view over the same per-node state (untagged requests only), so a one-shot wake survives an earlier evaluation of the node; there is no second store of pending wakes.

The scheduler is optional at runtime. Schema construction decides whether a node requires a scheduler. Nodes that do not require scheduling must not allocate or carry scheduler state.

The graph scheduler only needs the node scheduler's earliest pending event.
Replacement and cancellation update that deadline while preserving any graph
notification. If the change removes the cached minimum, the graph scans the
schedule table to find the next live deadline. After a scheduler delivery,
the node scheduler consumes all due events and registers the next pending one.

The C++ API must preserve the scheduling features currently exposed by the Python API, including real-time scheduling concepts. In real-time mode, a node scheduler may register wall-clock alarms that later materialize as node-local scheduled events. In simulation mode, relative and absolute event-time scheduling remain compressed and deterministic.

Notification Propagation
~~~~~~~~~~~~~~~~~~~~~~~~

Outputs track their last modification time. An output is modified for the current cycle when its last modification time equals ``evaluation_time``.

Marking an output modified propagates modification state through parent outputs and notifies active subscribers. Inputs deduplicate notifications by modification time and schedule their owning node for that time.

Lifecycle Ordering
~~~~~~~~~~~~~~~~~~

Graph lifecycle processing follows the flattened node order, but start and stop use opposite directions.

Start processing runs in rank order:

1. notify before graph start,
2. for each node in flattened rank order, notify before node start, start the node, then notify after node start,
3. notify after graph start.

Stop processing runs in reverse rank order:

1. notify before graph stop,
2. for each node in reverse flattened rank order, notify before node stop, stop the node, then notify after node stop,
3. notify after graph stop.

Reverse stop order is intentional. Stop is a teardown operation and is similar to disposal: downstream nodes should be stopped before the upstream nodes they depend on. Subgraph lifecycle processing follows the same directional rule within the selected flattened range.

Lifecycle Observers
~~~~~~~~~~~~~~~~~~~

``LifecycleObserver`` (``runtime/lifecycle_observer.h``) is the interface behind
every "notify" step above: a fixed set of before/after hooks for graph/node
start, stop, and evaluation, all defaulting to no-ops so an implementation
overrides only what it needs.

.. code-block:: cpp

   struct LifecycleObserver
   {
       virtual void on_before_start_graph(const GraphView &);
       virtual void on_after_start_graph(const GraphView &);
       virtual void on_start_graph_failed(const GraphView &);
       virtual void on_before_start_node(const NodeView &);
       virtual void on_after_start_node(const NodeView &);
       virtual void on_start_node_failed(const NodeView &);

       virtual void on_before_graph_evaluation(const GraphView &);
       virtual void on_after_graph_evaluation(const GraphView &);
       virtual void on_before_node_evaluation(const NodeView &);
       virtual void on_after_node_evaluation(const NodeView &);
       virtual void on_after_graph_push_nodes_evaluation(const GraphView &);

       virtual void on_before_stop_node(const NodeView &);
       virtual void on_after_stop_node(const NodeView &);
       virtual void on_stop_node_failed(const NodeView &);
       virtual void on_before_stop_graph(const GraphView &);
       virtual void on_after_stop_graph(const GraphView &);
       virtual void on_stop_graph_failed(const GraphView &);
   };

There is exactly **one** ``LifecycleObserverList`` per executor run — it lives
in the executor's runtime storage (run-level state folds into the executor's
ops table rather than a separate engine object; see ``runtime/executor.h``),
not on any individual graph. Root and nested graphs
alike reach it through a raw ``LifecycleObserverList *`` cached once in their
own runtime storage at construction: the root graph caches it directly from
its executor, and a nested graph caches it with one hop to its parent graph's
already-cached pointer. This keeps the hot path (start/stop/evaluate) to a
plain field read — no ops-table dispatch, no walk up the nested-parent chain,
no allocation — while still giving a single registration on the executor
visibility into every graph and node in the run, at any nesting depth.

Following ``types/utils/slot_observer.h``'s ``SlotObserver``/``SlotObserverList``
idiom (not a shared generic template with it — two small concrete lists for
two distinct event sets), registration is by raw non-owning pointer: the
caller owns the ``LifecycleObserver`` instance and is responsible for
unregistering it before either side is destroyed. Two registration points:

- **Build time**: ``GraphExecutorBuilder::add_lifecycle_observer(observer)``,
  seeded into the executor's list at construction.
- **Runtime**: ``GraphExecutorView::lifecycle_observers()`` /
  ``GraphView::lifecycle_observers()`` both return the same
  ``LifecycleObserverList &``; call ``.add(observer)`` / ``.remove(observer)``
  directly at any point before or during the run. Removal is safe from within
  an observer's own callback (deferred compaction while a notification is in
  progress, matching ``SlotObserverList``'s reentrancy guard).

``on_after_graph_push_nodes_evaluation`` is emitted only when the root graph
actually processes a pending or scheduled push-source phase. Merely having a
push-source node in the graph does not produce a notification on every cycle.
Nested graphs do not own a push queue and therefore do not emit this event.

The Python bridge owns adapter observers in the run handle and registers their
native base pointers through the same builder API. Each callback receives a
guarded ``Graph`` or ``Node`` projection; the projection is invalidated as
soon as that callback returns. ``EvaluationTrace``, ``EvaluationProfiler``, and
``GraphDiagnostics`` are recognized separately and remain native observers, so they
do not cross the Python boundary per event. The collector copies identity,
hierarchy, schema, schedule, timing, and storage data during callbacks; its
snapshots never retain graph or node views.

Observer And Callback Draining
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Lifecycle observer lists should be processed consistently across handlers in registration order. This describes observer ordering for a single lifecycle event. It does not override the node ordering rule above: stop-node lifecycle events are still emitted while walking nodes in reverse rank order.

One-shot before-evaluation and after-evaluation callbacks are drained until complete. If a callback registers additional callbacks of the same phase while draining, the newly registered callbacks must also run before that drain operation returns.

After-evaluation callbacks follow the same registration-order rule as other
lifecycle observer lists (the open question about ordering is resolved —
see below for the resolved exception-safety rule).

**Resolved: exception safety for "after" notifications.** After-graph-evaluation,
after-node-evaluation, and after-node-stop notifications fire **best-effort** —
even when the operation they bracket throws — so an observer sees a matching
before/after pair for every attempt, not just successful ones:

- **Graph evaluation**: "after" fires exactly once per cycle, on whichever
  call to ``evaluate`` either completes the cycle or lets an exception
  propagate out of the node loop. It does **not** fire when a node pauses the
  cycle (a resumed call later gets the same "after" treatment) — a paused
  cycle is not a completed one.
- **Node evaluation**: "after" always fires once the node's ``evaluate`` call
  returns or throws, regardless of pause or exception — the node itself did
  run once, independent of whether the enclosing graph cycle completed.
- **Node stop**: "after" always fires once the node's ``stop`` call returns
  or throws — consistent with stop's existing best-effort contract (every
  node gets a stop attempt even if an earlier one failed).
- **Node/graph start are the one asymmetric case**: "after start" is plain
  sequential and is *not* guaranteed on exception. A node that fails to start
  never really started, so no matching after-start notification fires for
  it; nodes that failed to start are rolled back through the normal stop
  path (and so do get before/after-stop notifications for that rollback).

The explicit ``*_failed`` callbacks are outcome notifications, not replacements
for ``after``. They fire only when start or stop propagates an exception and
let diagnostic observers finalize timers without inferring failure from an
unfinished phase. They run from ``UnwindCleanupGuard`` boundaries and never
replace the original exception.

An observer's own exception during a best-effort "after" notification is
swallowed rather than allowed to propagate — otherwise a buggy observer could
either mask the real failure it was firing on, or terminate the process
outright (a second exception escaping a destructor while the first is still
unwinding calls ``std::terminate``). Observers should treat their own
notification methods as diagnostic/logging code, not as a place to signal
failure back into the runtime.

Named exception boundaries
~~~~~~~~~~~~~~~~~~~~~~~~~~

Every place the runtime deliberately stops an exception is one of the
``util/scope.h`` forms, each of which names what happens to the failure:

* ``fallback_on_exception(fallback, f)`` -- a ``noexcept`` predicate or
  query whose fallback is a valid domain result (``false``, ``unordered``,
  empty metrics, ``std::nullopt``); the three-argument form additionally
  hands the message to an ``on_error`` callback (diagnostics that record
  ``error`` strings, Python boundaries that must ``PyErr_Clear``);
* ``annotate_on_exception(f, annotate)`` -- rethrow enriched with context
  (``std::throw_with_nested`` from inside ``annotate``);
* ``find_nested_exception<T>(failure, found)`` -- the way back down: the first
  ``T`` at or beneath an annotated failure, handed to a ``noexcept`` callback
  while it is alive. It ends without a match at a ``std::nested_exception``
  that holds nothing, where ``std::rethrow_if_nested`` would terminate;
* ``UnwindCleanupGuard`` / ``make_scope_exit`` -- rollback that must run
  when the protected step unwinds (deallocate what was allocated, clear a
  path that was set), with ``release()``/``complete()`` on the success path;
* ``scope_exit<F, true>`` -- best-effort cleanup during an already-failing
  path, where a second failure must not mask the first;
* ``FirstExceptionRecorder`` -- a sequence of best-effort steps that all run
  and then surface the first failure.

Outside that header a bare ``catch (...)`` appears only at the three
translation boundaries that turn an unknown exception into a typed message:
``py_error_on_exception`` (``python/module_internal.h``, the raw CPython slot
boundary), ``retained_error_message`` (``python/py_wiring.cpp``, a retained
run failure) and the node-phase error prefix in ``runtime/graph.cpp``. The
``catch-all-sites`` architecture ratchet (``testing.rst``) pins that count. A
new ``try``/``catch (...)`` is therefore a design question -- which of the
forms above is it? -- rather than a local convenience; the 2026-09-05 sweep
converted 24 hand-rolled blocks (JSON accessors, time-zone lookups, storage
metrics, diagnostics rendering, slab and slot construction rollback, service
materialisation, Python-owned Bundle field errors) to the helper that names
their behaviour, and the only observable change is that a non-``std``
exception in the diagnostics renderers now reports the helper's ``"unknown
error"`` instead of a per-site wording.

Executor Error Policy
~~~~~~~~~~~~~~~~~~~~~

``GraphExecutorBuilder::error_capture_options`` installs the run-wide
``trace_back_depth`` and ``capture_values`` policy used when an uncaught node
exception leaves the root graph. The values live in executor storage and are
available through ``GraphExecutorView``; nested failures therefore use the
same policy when they eventually reach the root boundary.

``GraphExecutorBuilder::cleanup_on_error`` controls immediate stop during
exception propagation. With the default ``true``, the executor stops the
graph before rethrowing. With ``false``, the failed executor remains started
while an owner deliberately retains it. Destruction is still the final
ownership boundary and always performs safe graph teardown through the stop
phase runner; this option must not be implemented by leaking storage or
bypassing stop/unsubscribe rules.

Executor Phase Runner
~~~~~~~~~~~~~~~~~~~~~

``GraphExecutorBuilder::phase_runner`` optionally wraps each complete root
executor phase: start, every evaluation cycle, and stop. The runner receives a
non-owning ``GraphExecutorPhaseAction`` and must invoke it exactly once and
synchronously. Evaluation includes before/after evaluation notifications and
all nested graph work; stop includes notification draining and best-effort
cleanup. Exceptions propagate through the runner normally, and error cleanup
enters a separate stop phase.

The default is empty, so ordinary native execution calls the phase body
directly. Embedding runtimes use the hook when a lexical context must cover a
whole phase. The Python bridge, for example, constructs one nanobind GIL guard
in its runner and calls the action within that guard; executor storage and the
phase action remain Python-independent.

The externally driven executor uses the same phase runner around start, step
and stop. Python distributed workers install it on their child host; blocking
transport runs outside the GIL. Configured component recovery is refused in
this mode, since stepping does not define a completed-interval commit boundary.

Run Logger Ownership
~~~~~~~~~~~~~~~~~~~~

``GraphExecutorBuilder::logger`` configures a ``shared_ptr<spdlog::logger>``
owned by the executor storage. The root graph caches a borrowed pointer during
construction; nested graphs copy their parent's cached pointer. Consequently
``LoggerView`` injection is O(1), refcount-free, and independent of process
global state. The process ``log::logger()`` is only the default used when a
builder does not supply a run logger.

The optional Python bridge constructs a spdlog logger whose sink owns the
configured Python ``graph_logger``. The executor selects a passive
``LoggerOps`` callback with that logger, so ``LoggerView`` includes a node path
without RTTI or representation discovery at emission time; ordinary spdlog
loggers use the canonical plain callback. Executor phase logs are enabled when an
explicit run logger is configured, avoiding unsolicited diagnostics for pure
C++ tests that use the process default.

Expected Runtime Phases
-----------------------

Wiring
    Build the logical graph, resolve types and schemas, and produce runtime construction data.

Construction
    Allocate runtime objects, bind graph boundaries, initialize time-series storage, and prepare node lifecycle state.

Execution
    Advance time, schedule nodes, evaluate in dependency order, and propagate modifications.

Shutdown
    Stop nodes, release resources, and surface errors deterministically.

Open Design Items
-----------------

- Define the exact graph IR passed from wiring to runtime construction.
- Define how nested graphs share clocks, schedulers, and memory resources.
