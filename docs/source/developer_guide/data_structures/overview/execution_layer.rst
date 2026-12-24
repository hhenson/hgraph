Execution Layer
===============

The execution layer contains run-level state. It is not the graph topology itself, but it controls how graph topology is evaluated.

.. note::

   **Status & direction.** The current runtime implements only the
   ``GraphExecutor`` described under *Current implementation*. The separate
   ``EvaluationEngine`` / ``EvaluationClock`` objects under *Alternative
   design* are **one candidate**, **not** a committed target. With the
   type-erased design the current leaning is to **fold
   run-level state and the evaluation loop into the executor's ops** rather
   than introduce separate engine/clock objects. Document execution machinery
   here as it lands, and keep this note honest.

Current implementation
----------------------

``GraphExecutor`` (``runtime/executor.h``)
    The only execution-layer object that exists today. ``GraphExecutorValue``
    owns the built ``Graph`` and a ``GraphExecutorTypeMetaData`` carrying the
    run ``mode`` (``Simulation`` / ``RealTime`` / ``ExternallyDriven``),
    ``start_time``, and
    ``end_time``. ``GraphExecutorView::run()`` drives the loop directly:
    ``graph.start(start_time)``, then evaluate the graph at its
    ``next_scheduled_time`` until that time reaches ``end_time``, then
    ``graph.stop()``. There is no separate engine or clock object yet; nodes
    receive ``evaluation_time`` explicitly, and "next scheduled time" is the
    minimum over the graph's per-node schedule entries.

    **The real-time cycle.** Each iteration takes the minimum of
    ``next_scheduled_time`` and ``end_time`` as its target. If the wall clock
    has not reached that target the loop waits on the executor's condition
    variable — the same one push-source producers notify through
    ``mark_push_update_pending``, and that ``request_stop`` notifies. It
    leaves the wait for one of three reasons: the target arrived, so the
    cycle evaluates at the target (its *logical* time, which is what delivers
    a late alarm rather than dropping it); a producer notified, so the cycle
    evaluates at ``now()``, which the wait condition holds at or before the
    target; or a stop was requested, and the run ends. A lagging graph whose
    wall clock is already past the target does not wait at all.

    Waits use the pending-push and stop flags as the condition-variable
    predicate. A producer sets the pending flag under the wait mutex before
    notifying, and stop follows the same state-before-notify rule. Spurious
    wakes are therefore absorbed by the condition-variable wait rather than
    returned to the run loop. Waits are issued in slices of at most
    ``GraphExecutorBuilder::max_wait_slice`` (default 10 seconds, matching the
    Python runtime) so an idle ``MAX_ET`` target cannot overflow the duration
    conversion inside ``wait_for``. A slice timeout before the target only
    refreshes the wall clock and re-enters the wait; it does not create an
    evaluation cycle.

    The next evaluation time follows the Python runtime's precedence exactly:
    ``target = min(next_scheduled_time, end_time)``, followed by
    ``evaluation_time = min(target, max(previous_evaluation_time + MIN_TD,
    wall_now))``. Consequently, a producer notification before the target
    evaluates at wall time (subject to the ``MIN_TD`` monotonic floor), a due
    target evaluates at its exact logical time even if the wall clock has
    passed it, and neither case can skip the earliest scheduled cycle.

    **Nothing scheduled.** In *simulation* an empty schedule ends the run:
    simulated time is driven entirely by the schedule, so nothing can become
    due. In *real time* it does not — the wall clock still runs, and the loop
    waits for ``end_time``, a producer, or ``request_stop``. This holds
    whether or not the graph contains a push source; a real-time run occupies
    its wall-clock window regardless of what the graph contains.

    **End-of-run enforcement.** ``end_time`` bounds the run in *evaluation*
    time — the loop exits once the next evaluation time reaches it. A
    real-time graph may lag the wall clock (cycles cost more wall time than
    their logical spacing); once the wall clock passes ``end_time`` the
    executor **drains**: remaining scheduled work still evaluates at its
    scheduled (logical) times up to ``end_time``, matching the ``release/0.5``
    Python runtime and the ported wall-clock scheduler tests, which rely on
    a lagging graph delivering its alarms late rather than dropping them.
    The drain is bounded by *logical progress*: a cycle that advances
    evaluation time by exactly ``MIN_TD`` makes no material progress, and
    after ``max_immediate_drain_cycles`` (1024) consecutive such cycles past
    wall-clock ``end_time`` the run ends. Without that bound, a node that
    re-schedules itself every ``MIN_TD`` while each cycle burns real wall
    time (the shape of a permanently failing adaptor retry loop) advances
    evaluation time one microsecond per cycle and starves the logical bound
    almost indefinitely at 100% CPU — a starvation the Python runtime
    shares; the bound is the recorded deviation. Immediate (``MIN_TD``)
    cascades deeper than the bound are cut off exactly as
    ``request_stop()`` would cut them.

    **Opt-in recursion guard.** A run of consecutive ``MIN_TD`` cycles is
    usually the evaluation-graph equivalent of infinite recursion — a
    feedback/retry shape that re-schedules itself every cycle and never
    settles. ``GraphExecutorBuilder::max_consecutive_immediate_cycles(n)``
    (default ``0`` = disabled) arms a guard in **both** run modes: the run
    loop counts consecutive cycles that advance evaluation time by exactly
    ``MIN_TD`` (any larger advance resets the count). When the count
    reaches ``n``, the executor evaluates **one further cycle** with a
    temporary ``LifecycleObserver`` recording every evaluated node's
    ``diagnostic::node_path`` (nested graphs included, capped at 256
    entries), then throws ``RecursiveEvaluationError`` whose message names
    the consecutive-cycle count, the evaluation time, and the recorded
    per-node evaluation path of that last cycle. The same text is logged
    through the run logger before the throw. If the loop settles during
    the recording cycle the guard disarms and the run continues. The guard
    shares the consecutive-``MIN_TD`` counter with the real-time drain
    bound above; past wall-clock ``end_time`` whichever limit is lower
    fires first (the drain ends the run quietly, the guard throws).

Pause / resume (the cursor protocol)
------------------------------------

Evaluation can **pause** mid-cycle and **resume** later in the same cycle. This is
the substrate the ``mesh_`` engine is built on: a ``mesh_(func)[k]`` node that
needs the not-yet-computed result of sibling instance ``k`` pauses its instance,
lets the mesh evaluate ``k`` (in dependency-rank order), then resumes the instance
so the ``[k]`` read succeeds — all within one engine cycle.

The protocol is a single boolean threaded through the eval API plus one cursor:

- **Node eval returns ``bool``** (``NodeOps::evaluate_impl`` / ``NodeView::evaluate``):
  ``true`` = completed, ``false`` = *the node requested a pause* and must be
  re-evaluated to make progress. Ordinary nodes always return ``true``; this
  boolean **is** the C++ pause-request API (a later Python frontend gets an
  equivalent hook). On a pause the node has arranged for its own re-trigger
  (e.g. the mesh records the dependency and creates/evaluates it).
- **Graph eval returns ``bool``** (``GraphOps::evaluate_impl`` /
  ``GraphView::evaluate``) and carries a **cursor in graph state** — the existing
  ``evaluation_cursor`` (the node_id), now the loop counter itself rather than a
  local. When a node returns ``false`` the cursor is already sitting on it, so the
  graph returns ``false`` immediately. The next ``evaluate`` at the same time sees
  the cursor on a node, **skips the per-cycle setup** (``next_scheduled_time`` reset,
  push-source pass) and resumes the node loop at the cursor — re-running the paused
  node and continuing. A completed cycle leaves the cursor **past the last
  node**, as does a failed pass that has been retired, so a graph paused at its first
  node (cursor ``0``) is not taken for a completed one (hgraph#2613). No extra state
  variable is introduced.
  Lifecycle observers see one graph evaluation: ``on_before_graph_evaluation`` when the
  pass begins and ``on_after_graph_evaluation`` when it completes or fails, neither at
  a pause nor at a resume.
- **Nested handlers propagate** (``single_nested_graph``, ``switch_``, ``map_``,
  ``reduce_``): each forwards a child's ``false`` upward, recording what it was
  evaluating so a resume re-drives the same child. ``single_nested`` / ``switch_``
  have a single active child, so they just relay its bool (its own graph cursor does
  the rest); ``map_`` / ``reduce_`` evaluate many children, so they hold a **per-child
  cursor** in node storage (``map_``: the entry slot; ``reduce_``: the combiner
  position) — on resume they skip the per-cycle setup (key reconciliation / structure
  rebuild) and continue the child loop from that cursor, resetting it on completion.
  Re-binding on resume is idempotent. The **mesh node is the pause boundary**: it
  *resolves* a paused instance instead of propagating, returning ``true`` to its own
  graph once the instance set has settled. Everything between a ``mesh_(func)[k]`` and
  its mesh just relays the pause.
- **The root graph never pauses** (a pausing node only exists inside a mesh scope),
  so ``GraphExecutorView::run()`` treats a ``false`` from the root as a logic error.

Alternative design: a separate engine and clock
------------------------------------------------

The split below is recorded here as an *alternative*, **not** the current
direction. It lifts run-level state into a separate
``EvaluationEngine`` so real-time mode, observers, and push-sources have a
dedicated home. The current preference is instead to fold these
responsibilities into the executor's type-erased ops (see the status note
above); revisit this split only if that proves insufficient.

``EvaluationEngine``
    Stores ``start_time``, ``end_time``, run mode, stop-request state, the engine clock, lifecycle observers, and one-shot callback queues.

``EvaluationClock``
    Stores ``evaluation_time`` and the next scheduled evaluation time. Real-time clocks additionally store wall-clock alarm state and push-source wake-up state.

``LifecycleObserverList``
    Ordered list of observer handles. Observers receive lifecycle events but do not own graph runtime state.
    Every ``notify_*`` returns before touching its re-entrancy guard when the list is empty: the node-level
    hooks fire twice per scheduled node per cycle, so an unobserved run pays only a size check for them.
    Wall-clock time is read at most once per root cycle by the executor (``set_evaluation_time``); graph
    evaluation itself, root or nested, does not sample the clock (the former per-graph ``cycle_wall_start``
    stamp was never read and cost one ``system_clock::now()`` per nested graph per cycle). In simulation the
    per-cycle stamp is **armed lazily**: it feeds only ``now()`` and ``cycle_time()``, so a run that never
    asks for wall time samples the clock in no cycle at all (the sample was 5-10% of small-cycle graphs). The
    first request arms sampling for the rest of the run and measures its own cycle from the request; every
    later cycle keeps the "elapsed since the cycle started" meaning. Real-time runs already read the wall
    clock to wait, and stamp every cycle as before.

``EvaluationCallbackQueues``
    One-shot before-evaluation and after-evaluation callback queues. These queues are drained until complete.

``PushMessageReceiver``
    Queue of external messages addressed to push-source nodes. Each queued item is logically ``(node_index, message)``.

One-shot evaluation notifications
---------------------------------

``EngineControlView::add_before/after_evaluation_notification`` (2026-08-01)
queue one-shot callables on the executor storage, drained by the run loop at
the root cycle boundaries (before the next ``graph.evaluate``; right after it
— i.e. before any real-time wait). Before callbacks run FIFO and after
callbacks run LIFO. Each drain swaps one batch at a time and continues until
the queue is empty, so a callback that re-queues itself fires at the SAME
boundary. Clean shutdown stops the graph, then drains stop-generated after and
before work; a partial evaluation still drains its after work before teardown.
Exceptions propagate as run failures. This is the C++-primary facility behind
python's ``EvaluationEngineApi.add_*_evaluation_notification`` — the bridge
wraps python callables in GIL-acquiring thunks whose captured object is also
destroyed under the GIL.
