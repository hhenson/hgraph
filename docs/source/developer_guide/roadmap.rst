Roadmap
=======

This page records the work that enabled C++-first hgraph 0.8.0 to replace the
Python-first engine, plus remaining post-port work. The C++ runtime remains the
source of truth. It distinguishes four states deliberately:

``Landed``
   Implemented through the C++ runtime and covered by native and/or bridge
   tests.

``In progress``
   The design is accepted and implementation is under way, but it has not yet
   passed the repository acceptance gates.

``Remaining``
   A genuine compatibility or product capability still to implement.

``Accepted deviation``
   Behaviour intentionally differs from Python hgraph and must not quietly
   return as a second Python runtime implementation.

Review Snapshot: 2026-07-21
---------------------------

This review has been refreshed through ``5086abaa`` against the
adjacent Python hgraph checkout at ``a0deb32e``.  The completed evidence below
is retained at the revisions where it was recorded.  The current findings and
ordered implementation milestones are maintained in
:doc:`replacement_gap_plan`.

The first audit slices, R0 and R1, completed the recent upstream canaries,
Python context/default-path adaptation, semantic callable identity for
higher-order overloads, and the separate user-format operation in the erased
value ABI.  The completed source passed 1,164 native tests and 1,431 Python
tests on both macOS ARM64 and Ubuntu x86_64; the Python gates used a stable-ABI
wheel built with Python 3.12 and installed under Python 3.14.6.  See the gap
plan for exact platform and skip counts.

Milestones R2 through R5 subsequently landed native profiling and run logging,
lifecycle/error configuration, C++ wiring diagnostics, and the native runtime
inspector. The R5 acceptance source passed 1,182 native tests and 1,461 Python
tests with 17 skips on both macOS ARM64 and Ubuntu x86_64, plus focused native
and Python ASan teardown gates. Exact commands and results are recorded in the
gap plan.

Milestones R6 through R8 completed the native data/analytics catalogue,
formalized the supported service/mesh boundary, and hardened release artifacts.
The final runtime source passed 1,203 native tests on macOS and Ubuntu, a
stable-ABI wheel passed 1,502 Python 3.14 tests with 16 skips on macOS, and the
complete Linux native and Python ASan suites passed. Exact artifact and
application-canary evidence is recorded in :doc:`release_readiness`.

The final compatibility-skip audit removed the two remaining stale ``gap:``
markers without changing runtime code. Proxy lag already preserved sparse TSB
field deltas, and the current stream schema adapter already executed all five
parameterized status-message cases. A public C++ ``eval_node`` regression now
pins the sparse TSB call shape. The clean macOS gate passed 1,204 native tests,
and the stable-ABI wheel under Python 3.14.6 passed 1,509 tests with 10
documented deviation skips. No implementation-gap skip remains.

Evidence came from the public implementation and tests, the commit history,
:doc:`parity_matrix`, :doc:`python_integration`, :doc:`nested_graphs`, and
:doc:`services`.

The important corrections to the previous roadmap are:

- The Python graph bridge, Python user nodes, type conversion, services,
  adaptors, contexts, real-time execution, push sources, components, dispatch,
  and stable-ABI packaging have **landed**.  They are not future bridge work.
- Runtime-defined Python ``Enum`` classes have **landed** as nominal C++ enum
  schemas (``enum_vt`` / ``TypeRegistry::enum_type``) with conversion back to
  the registered Python class.  They are not a bridge blocker.
- Closed CompoundScalar hierarchies have landed as C++ Bundle unions, including
  namespace-qualified identity, graph-realization closure, dispatch, largest-
  leaf planned storage, owner-backed recursive fields, and atomic registration
  of mutually recursive schema components.
- ``@component`` and all record/replay modes, including Recover seeding and
  Compare, have landed in both languages.  General process checkpointing is a
  different feature and is not required to preserve this compatibility
  surface.
- All upstream operator families are represented under
  ``python/tests/ported/_operators``.  The wiring tier is only a selected port:
  27 files are present under ``python/tests/ported/_wiring``.  It must not be
  described as the entire upstream wiring suite.
- The current operator inventory is **136 registered**, **0 declared-only**,
  **0 missing**, and **29 equivalent APIs** out of the 165 upstream public
  definitions.  Use :doc:`parity_matrix` for the per-module inventory.  The
  bridge registry also contains internal and compatibility operators, so its
  raw ``operator_names()`` count is intentionally larger and is not the parity
  numerator.
- Public compatibility is not limited to APIs exercised by the two checked-out
  applications. Documented upstream APIs remain supported or are recorded as
  remaining work. Accidental wildcard exports may be excluded when their only
  semantics are private runtime mutation. The legacy ``hgraph.nodes`` service
  transport and mesh helpers fall into that category: supported code uses the
  descriptor-based service/adaptor APIs and ``mesh_`` / ``get_mesh`` instead.

The A3, compiled-boundary REF, constrained-generic, and nested-map baseline
passed the full acceptance gates on both local platforms:

- macOS arm64, AppleClang 21, Release with warnings as errors: 1018/1018 native
  tests; a ``cp312-abi3`` wheel installed under Python 3.14.6 produced 986
  passed, 22 skipped, 4 xfailed, and 6 deselected;
- Ubuntu 24.04 x86_64, GCC 13.3, Release with warnings as errors: 1018/1018 native
  tests; the Linux ``cp312-abi3`` wheel under Python 3.14.6 produced the same
  Python result; and
- the same working tree passed Ubuntu 24.04 x86_64, GCC 13.3, Debug with
  AddressSanitizer and the Python bridge enabled: the full non-WIP suite under
  Python 3.12.3 produced 986 passed, 22 skipped, 4 xfailed, and 6 deselected
  with no sanitizer report.

The subsequent C++-first ``log_`` compatibility work passed the clean macOS
Release gate with 1021/1021 native tests.  Its rebuilt ``cp312-abi3`` wheel,
installed under Python 3.14.6, produced 990 passed, 22 skipped, and 6
deselected, with no remaining xfails.  This follow-on did not change nested
storage, ownership, or cross-language lifetime behaviour, so the Linux and
sanitizer evidence above remains the applicable baseline for those areas.

The C++-first ``downcast_ref`` follow-on passed clean macOS arm64/AppleClang 21
and Ubuntu 24.04 x86_64/GCC 13.3 Release gates with 1026/1026 native tests on
each platform, with warnings as errors.  Rebuilt ``cp312-abi3`` wheels installed
under Python 3.14.6 produced 991 passed, 22 skipped, and 6 deselected on each
platform.  The tests cover native wiring, concrete closed-union views,
zero-storage leaves, and both dense and elided Python recording.  The same
working tree also passed the Ubuntu GCC 13.3 Debug bridge build with
AddressSanitizer enabled: the full suite under Python 3.12.3 produced 991
passed, 22 skipped, and 6 deselected with no sanitizer report.

The structural-REF wiring follow-on passed clean macOS arm64/AppleClang 21 and
Ubuntu 24.04 x86_64/GCC 13.3 Release gates with warnings as errors.  The native
results were 1030/1030 on macOS after the logging follow-on landed and
1029/1029 on Linux immediately before it landed.  Rebuilt ``cp312-abi3`` wheels
installed in fresh Python 3.14.6 environments produced 1007 passed, 22 skipped,
and 6 deselected on each platform.  This increment adds the pinned upstream REF
wiring pack, exact nested REF-shape adaptation for Python user nodes, and direct
structural TSB/TSL branch binding through the C++ switch runtime.

The compiled-context boundary follow-on passed clean macOS
arm64/AppleClang 21 and Ubuntu 24.04 x86_64/GCC 13.3 Release gates with
warnings as errors: 1056/1056 native tests passed on each platform.  Rebuilt
``cp312-abi3`` wheels installed in fresh Python 3.14.6 environments produced
1025 passed, 22 skipped, and 6 deselected on each platform.  The coverage
includes direct, fixed-structural, two-level, branch, keyed-child, mesh,
dispatch, and stacked error-boundary context imports through public
``eval_node`` APIs.

The Python service-adaptor follow-on passed clean macOS arm64/AppleClang 21 and
Ubuntu 24.04 x86_64/GCC 13.3 Release gates with warnings as errors: 1057/1057
native tests passed on each platform.  Rebuilt ``cp312-abi3`` wheels installed
in fresh Python 3.14.6 environments produced 1026 passed, 22 skipped, and 6
deselected on each platform.  The native test proves an erased registration
serves typed C++ clients; the Python tests cover multiple clients, independent
paths with scalar implementation configuration, explicit multi-interface
stubs, definition validation, and missing implementations through public
``eval_node`` graphs.

The catalogue-residue follow-on passed clean macOS arm64/AppleClang 21 and
Ubuntu 24.04 x86_64/GCC 13.3 Release gates with warnings as errors: 1065/1065
native tests passed on each platform. Rebuilt ``cp312-abi3`` wheels passed the
strict stable-ABI audit and, when installed in fresh Python 3.14.6 environments,
produced 1040 passed, 19 skipped, and 6 deselected on each platform. The Linux
wheel was also repaired to ``manylinux_2_39_x86_64`` before its test run. This
increment adds field-wise TSB ``dedup``, lifted-output deduplication, the
``drop_dups`` compatibility name, and table-shape projections over the native
table layout.

The parity-closure follow-on through ``65bc05ec`` passed clean macOS and Linux
Release gates with warnings as errors: 1071/1071 native tests passed on each
platform. A rebuilt macOS ``cp312-abi3`` wheel installed under Python 3.14.6,
and a fresh Linux stable-ABI bridge build, each produced 1046 passed, 19
skipped, and 6 deselected. The same committed baseline then passed Linux
Debug/AddressSanitizer validation: 1071/1071 native tests and the complete
non-WIP Python suite (1046 passed, 19 skipped, 6 deselected), with no sanitizer
report. This increment closes registered ``Context<>`` injection,
recordable-state nested pass-through, dynamic-TSL and pass-through-output
reduce shapes, bridge output/REF/TSW residue, and C++/Python node-self
injection.

The projected-map follow-on closes the remaining EMPTY-REF deviation without
copying projected child outputs. Fresh macOS and Linux Release gates passed
1073/1073 native tests, and rebuilt ``cp312-abi3`` bridges installed under
Python 3.14.6 produced 1047 passed, 18 skipped, and 6 deselected on each
platform. The macOS wheel also passed strict ``abi3audit``. Linux Debug/ASan
passed the same 1073 native tests and complete Python suite with no sanitizer
report.

The P1 authoring-compatibility follow-on passed fresh macOS arm64/AppleClang 21
and Ubuntu 24.04 x86_64/GCC 13.3 Release gates with warnings as errors:
1093/1093 native tests passed on each platform. Fresh ``cp312-abi3`` wheels
installed under Python 3.14 produced 1228 passed, 19 skipped, and 6 deselected
on each platform. This increment adds opaque ``REF`` conversion and sampled
rebind deltas, graph-boundary service call shapes, wired-function dispatch and
scalar varargs lifting, mutually recursive CompoundScalar registration,
``RESET`` and recorder compatibility APIs, and generic websocket adaptor
registration over the native concrete implementations.

The mesh Python-surface follow-on passed fresh macOS arm64/AppleClang 21 and
Ubuntu 24.04 x86_64/GCC 13.3 Release gates with warnings as errors:
1095/1095 native tests passed on each platform. Fresh ``cp312-abi3`` wheels
installed under Python 3.14.6 produced 1229 passed, 19 skipped, and 6
deselected on each platform. Python self-reference now matches ``release/0.5``
through ``mesh_(func)[key]`` / ``get_mesh(func_or_name)`` and a lazy
``MeshWiringPort``; native key-only meshes driven by explicit ``__keys__``
close the associated call-shape gap.

These are execution results, not collection-only inventory.

Replacement Readiness
---------------------

The C++ engine already replaces the Python runtime for the surface exercised by
the current package and compatibility suite, and both ``hg_oap`` and
``hg_systematic`` now run against it.  The remaining work is not a foundational
bridge rewrite.  It is the finite correctness, operational tooling, and
catalogue work recorded in :doc:`replacement_gap_plan`.

A broad claim that the Python engine can be replaced should wait until all of
the following are true:

1. **Met (2026-07-14):** mutable Python ``_output`` views work for the
   supported output kinds and are callback-scoped, with equivalent native C++
   output-mutation coverage.
2. Compiled-boundary REF adaptation is met.  The remaining generic-graph cases
   are either implemented through C++ wiring or explicitly accepted as
   restrictions.
3. **Met (inventory, 2026-07-15):** the unported upstream ``_wiring`` and
   ``ts_tests`` tiers have been reviewed and classified in
   :doc:`parity_matrix`.  The baseline is ``release/0.5`` at
   ``4760fccadd5368b0482393e5acb0ceaac48518e9``; future inventory updates must
   record any baseline change explicitly.  Required behavioural cases still
   need implementation and paired public C++/Python tests before replacement
   readiness is complete.
4. Every supported Python-visible runtime behaviour has an equivalent public
   C++ wiring route and comparable behavioural tests.  Bridge-only syntax and
   arbitrary Python-object adaptation are the narrow exceptions.
5. **Met for A3 and compiled-boundary REFs:** the full macOS and Linux native and
   Python 3.14 gates pass.  Large ownership, nested-graph, or cross-language
   changes must additionally pass the local Linux gates specified in
   ``AGENTS.md``; lifetime and memory-safety work also requires the sanitizer
   gate.  A3 passed that sanitizer gate as recorded above.

Priority 0: Mutable Python Outputs
----------------------------------

**Landed (A3).**  Python compute nodes receive a callback-scoped mutable
``_output`` adapter over their C++-owned output.  Root and child views share a
lifetime guard and fail after the callback returns.  No Python-owned runtime
state was introduced.

Landed behaviour:

- mutable scalar ``TS_OUT.value`` assignment;
- mutable ``TSD_OUT`` access, including ``get_or_create``, key removal,
  ``clear``, removed-key reporting, and add/remove in one engine cycle;
- mutable ``TSB_OUT`` field access;
- mutable ``TSS_OUT`` add, remove, and clear operations;
- callback lifetime enforcement for every root and child view;
- mutations applied through the normal C++ ``TSOutputView`` APIs and node-owned
  storage; and
- public C++ ``eval_node`` tests at the same behavioural level as the Python
  tests.

Four A3 skips were removed: the TSD add/remove, invalid-child removal, clear,
and TSB output-access cases now execute.  The nearby
``test_removal_and_unbind_in_the_same_cycle`` case was not mutable-output work;
it has since landed as part of the keyed structural REF work below.

The C++ coverage uses public ``eval_node`` wiring for TSS mutation, TSD
same-cycle cancellation, invalid-child removal, and prior TSB output access.
TSD storage now records whether a child value was ever published, so removing
an invalid child cannot emit a dictionary removal that had no corresponding
add.  Structurally live keys remain visible through the key-set view, which is
required by mesh key discovery.  C++ output views remain the implementation;
the Python adapter does not form a second output runtime.

Priority 1: Authoring Compatibility
-----------------------------------

These are the highest-value remaining gaps for existing Python graph authors.

Structural references
~~~~~~~~~~~~~~~~~~~~~

**Landed for keyed structures (2026-07-14):** sampled ``TSS`` and ``TSD``
retargets reconcile their old and new published key sets.  Unbinding to an
EMPTY REF makes the current collection invalid but publishes one removal cycle
for keys that were previously visible.  A same-cycle source add that was never
published through the branch, or a ``TSD`` child that never became valid,
cannot produce a removal.  The implementation borrows the source slot store
only until its normal erase phase rather than copying keys into retired side
storage.  Public C++ ``eval_node`` tests cover ``if_`` through both ``filter_``
and the zero-copy ``keys_`` projection; the Python empty-REF/key-set and
same-cycle removal cases now execute.

**Landed for fixed shapes (2026-07-14):** REF-flipping composition for
fixed-size ``TSL`` and ``TSB`` structural ports preserves sampled retarget
semantics across live, EMPTY, and replacement references.  From-REF output
projection now works over either ordinary output storage or its planned
input-shaped alternative, and fixed-list child projection preserves the
per-child link tracking already used by bundles.  Public C++ ``eval_node``
tests cover both shapes and the corresponding ported Python tests now execute.
Those Python contracts also exercise generator sources yielding an EMPTY
reference at relative ``timedelta(0)``, so the bridge generator accepts both
relative ``timedelta`` and absolute ``datetime`` schedules.

**Landed for compiled sub-graph boundaries (2026-07-14):** REF-transparent
schema negotiation now works in both directions across a nested graph input,
through ``ParentInput`` pass-through, and from a child-produced REF output to
an outer plain consumer.  The boundary continues to carry ordinary output
handles; to-REF and from-REF alternatives remain the single implementation of
reference adaptation.  Nested schedule push delegation clamps notifications
from an idle child's stale clock to the parent's active cycle, which preserves
sampled retargeting without scheduling the parent in the past.  Public C++
``eval_node`` tests cover live scalar retargets, pass-through, child output,
and fixed structural source adaptation.

The current value-only Python REF contract remains in force: a Python REF has
no ``.output``.  Fixes must use the C++ binding alternatives and sampled
retarget semantics, not expose a borrowed output pointer to Python.

Generic wiring
~~~~~~~~~~~~~~

**Landed:** node-level ``TsVar`` / ``ScalarVar`` resolution, Python ``TypeVar``
matching, ``AUTO_RESOLVE``, overload requirements, variadics, registry-owned
Python overload dispatch, and ``eval_node`` ``resolution_dict`` typing for raw
operators.  Fixed-TSL integer ``getitem_`` uses the same zero-copy structural
projection as normal Python indexing and the public C++ ``tsl_element`` wiring
API.  Both routes have executable tests.  ``Generic[SCALAR]``
``TimeSeriesSchema`` aliases also specialize through the C++ ``TypePattern``
system: generic fields remain structural patterns, scalar variables may be
renamed between graph signatures, and concrete arguments produce distinct
interned TSB specializations.  The corresponding upstream Python contract and
the C++ pattern substitution contract execute in the test suites.  Constrained
``typing.TypeVar`` annotations now lower their complete alternative lists into
the same C++ matcher for both whole time-series and scalar variables.  Direct
C++ node wiring enforces the equivalent ``TsVar`` / ``ScalarVar`` constraints;
public ``eval_node`` tests cover every accepted alternative and rejection of an
undeclared schema.

**Remaining:**

- a decision on whether remaining ``Type[...]``-style call-site resolution is
  useful public syntax or sufficiently covered by expected-output resolution.

Compatibility inventory
~~~~~~~~~~~~~~~~~~~~~~~

**Landed:** all upstream operator families and a selected 27-file wiring pack.  The
ported TSS union contract for retargeting to an empty reference now executes;
its stale skip was removed after the keyed structural-REF implementation
landed.  The upstream switch pack now covers output and all-sink branches,
scalar branch configuration, lifecycle hooks, nested switch/map composition,
fixed bundles, TSS, and both switch/reduce nesting directions.

**Audit complete (2026-07-15):** the baseline had 11 unported ``_wiring``
modules plus root ``test_wiring.py`` containing 130 tests. Error handling has
since joined the ported tier, leaving 10 modules plus the root file (120
tests). A public subset of ``test_service.py`` is now represented without
reclassifying its entire upstream module as portable. The 215 ``ts_tests``
cases were also run diagnostically; 159 passed
without behavioural adaptation after aliasing ``REMOVE_IF_EXISTS`` to
``REMOVE`` in the temporary test copy.  The module dispositions, per-type
results, accepted restrictions, and upstream revision are saved in
:doc:`parity_matrix`.

**Required compatibility slices:**

- **Landed:** public Python error result schemas/call syntax and native
  activation-trace settings; and
- **Landed:** the ``NUMBER``/``NUMBER_2`` constrained vocabulary and public
  generic reference/request-reply service specializations; and
- **Landed:** ``SetDelta`` recording shape, safe opaque-REF metadata,
  mutable-output status/delta/clear/invalidation conveniences, and the two
  recorded TSW view differences (valid from the first value and
  ``removed_value is None`` before eviction); and
- **Landed:** top-level REF replay and Python REF value conversion, generic
  service auto-resolution, positional and multi-argument service calls,
  reply-less request/reply, late-subscription sampling, variadic scalar
  const-lifting, runtime higher-order erasure of ordinary registered operators,
  mutually recursive CompoundScalars, ``RecordReplayEnum.RESET`` and recorder
  state helpers, and generic WebSocket implementation registration.
- **Landed:** sparse field-delta preservation for TSB proxy lag and the complete
  parameterized ``hgraph.stream`` status-message compatibility pack.

**Accepted from this audit:** old ``GraphBuilder``/``WiringNodeInstance`` and
peering/binding introspection are private; ``const_fn`` remains replaced by
plain functions plus const-evaluable operators; REF never exposes ``.output``;
and unparameterized container
outputs must either declare concrete element/value types or explicitly use
``TS[object]``.  Bare container inputs remain generic family patterns and
specialize from their connected source.

Duration-based TSW execution already has matching Python and public C++
``eval_node`` operator tests in addition to lower-level native storage
coverage.  Its exact duration shape still has no compile-time static marker;
the public C++ route is the erased ``to_window`` operator with a ``TimeDelta``
period.

Priority 2: Nested Graphs and Boundaries
----------------------------------------

**Landed:**

- planned, in-place nested storage with stop-before-destroy lifetimes;
- two-slot ``switch_`` storage;
- slot-observed keyed ``map_`` and ``mesh_`` instances;
- stable-slot arbitrary-function and sink ``map_`` instances over dynamic
  TSLs, growing and truncating with the source length (RFC 0031), with lifted
  scalar kernels retaining their single-node path;
- explicit-key-only ``map_`` instances whose child inputs are all broadcast,
  including anonymous nested maps with forwarding TSD terminals, plus
  outputless keyed maps over native or Python-authored sink children;
- fixed-TSL and associative dynamic-TSD ``reduce``, including live zero inputs
  and projectable fixed-composite results, plus non-associative fixed-TSL and
  contiguous-integer dynamic-TSD/tuple ordered reduction;
- associative and ordered dynamic-TSL ``reduce``, plus dynamic-TSD
  pass-through combiner outputs resolved through the compiled parent-input
  boundary;
- ``try_except_``, feedback, closed-union ``dispatch_``, closure capture, key
  injection, ``pass_through`` / ``no_key``, keyed write-through outputs, and
  sampled transfer of unchanged nested collections into a new switch branch;
- keyed TSD ``map_`` exception capture with a planned
  ``TSD[K, TS[NodeError]]`` hidden output whose entries follow child slot
  lifetimes;
- value-producing and all-sink ``switch_`` branches, including scalar Python
  branch configuration adapted onto the native runtime;
- reference, subscription, and request/reply services;
- source, sink, duplex, and service-adaptor foundations, including Python
  declarations and implementations over the erased native runtime; and
- contexts in the same wiring and across compiled ``nested_``, ``try_except_``,
  ``switch_``, ``dispatch_``, ``map_``, and ``mesh_`` boundaries. Context
  imports reuse static outer-port capture, including leaf-wise fixed structural
  bindings, rather than adding a runtime relay;
- ``Context<>`` injection on implementations selected through
  ``register_overload``; and
- recordable-state pass-through across nested graph boundaries.

Dynamic-TSL mesh is not a Python parity target: the upstream Python mesh
contract is TSD-only and :doc:`mesh` records the same accepted restriction.
Dynamic TSL mapping and reduction remain fully supported independently.

**Remaining boundary mode:** push sources inside genuine nested children
(``map_``/``mesh_``/``switch_``/``reduce``/``nested_``/``try_except_``/component)
if a concrete adaptor requires them. This does **not** affect service or adaptor
implementations: those are inlined into the top-level graph rather than compiled
as nested children, so an implementation may own a push source today — see
:doc:`services` ("Implementations are inlined, not nested") and
``tests/cpp/test_service_push_sources.cpp``. Service clients inside compiled
``map_``/``mesh_`` children use the explicit parent-service endpoint import; the
current audit found Python context-specialization residue around this landed
path rather than a missing nested-service runtime.

**Completed: Tornado web adaptors (2026-07-17).**  The upstream Python HTTP,
WebSocket, and REST adaptor family has been ported onto the C++ service/adaptor
runtime.  The Python layer owns Tornado transport objects; graph wiring,
closed-union request values, keyed multiplexing, deltas, scheduling, and
execution remain C++ runtime responsibilities. The public generic
``websocket_server_adaptor_impl`` registration materializes the concrete
``str`` and ``bytes`` routes, rather than acting as an import-only alias.
Focused macOS evidence is 42
passing tests covering all four HTTP methods, single and batch handlers,
``str`` and ``bytes`` WebSockets, the native service-adaptor client path, REST
request/response conversion through ``eval_node``, all five REST client
operations, auxiliary ``TSB`` outputs, lifecycle cleanup, and optional
Negotiate/NTLM challenge handling.  Auxiliary handlers preserve the complete
output while projecting only their ``response`` field into the transport;
this covers outer response bundles and keyed bundles of per-request responses.
The upstream Python implementation is the behavioural reference for this family.

Platform authentication providers remain lazy optional dependencies, as in
upstream: they are imported only when a server issues the corresponding
authentication challenge.

**Completed: external adaptor families (2026-07-17).**  The dependency-light
dataclass, executor, threaded-graph, stream status, dataframe source, and
dataframe record-store compatibility modules are present.  Catalogue
publish/subscribe, JSON, SQL, Delta Lake, and Perspective now execute over the
native keyed service/adaptor or native time-series boundary. Kafka is now
provided by the separately installed C++-first ``hgraph-kafka`` extension.
Core retains a guarded ``hgraph.adaptors.kafka`` compatibility shim which
loads the extension only when that legacy path is requested. Arrow ``Table``
is the dataframe interchange value; Polars is accepted only as an optional
producer and is converted at the boundary.

Resource configuration belongs to the seeded/result ``GlobalState``:
catalogues, environments, SQL connection stores, Delta backends, Perspective
managers, executors, and dataframe
storage do not use unrelated module globals. Worker threads receive resolved
connection/environment targets and never attempt to discover graph state from
their own thread.  Request generation and published-key tracking suppress
stale replies and ensure a request that never published cannot emit a remove.

Optional clients are declared as ``sql``, ``snowflake``, ``delta``,
``perspective``, and ``dataframe`` extras. Kafka client dependencies belong to
``hgraph-kafka`` rather than the core package. Imports stay lazy. An application
may inject a DB-API connection, ``DeltaBackend``, or Perspective client, which
also keeps transport tests deterministic.

The Kafka extension retains the released hgraph user contract. Publishers and
subscribers
accept raw bytes or structured ``KafkaMessage`` values; replay-aware graphs
receive historical messages from the graph start time together with the
``recovered`` signal. Partition offsets are selected by timestamp, historical
records are ordered deterministically, and the same per-topic consumer is
handed to the native live reference service after recovery so there is no
history-to-live subscription gap. Producer flushing and consumer-thread
teardown remain graph lifecycle operations.

The following deliberate restrictions replace advanced Python-first code:

- SQL's batch adaptor shares one query between the requests of a batch period
  that differ only in the columns named in ``filters``, and gives each request
  its own rows. A request that leaves a filter out uses the scope's default,
  adjusted as a given value is; with no default it gets no query, and the
  missing value is logged. A changed scope renders the query again. A
  filter's ``adjust`` is given a list of the values that share the query, also
  when there is only one; a scope with no ``adjust`` of its own puts that list
  in the query.
- The data catalogue routes a request by dataset and store class, the pair
  ``DataCatalogue.add_entry`` keeps unique.
- Delta scheduled maintenance is omitted. TSD history publication holds the
  native per-cycle table deltas until ``max_rows`` or ``flush_period``. Rows
  still held when the graph stops are written then by
  ``publish_tsd_to_delta_table`` when ``delta_write_adaptor_raw_impl`` is the
  writer bound to the path. A batch takes the writer and the resolved table of
  its own run when its first row is queued. The write at stop, however the run
  ends, uses only those and looks up neither a path nor a writer. With another
  writer bound a batch has no destination at stop: the publisher logs how many
  rows it dropped and never writes past the writer. A writer that calls
  ``delta_write_adaptor_raw_impl.fn`` for a path counts as the stock writer of
  that path. ``tsd_to_frame_batched`` cannot tick at stop and logs the same.
- Perspective read-only and editable tables, typed edit feedback, empty-row
  creation, multi-client reduction, and the Perspective websocket endpoint
  work. Perspective 2.10's legacy manager API is intentionally not restored;
  the optional extra targets the current server/client API.
- The dataframe record/replay names delegate to the C++ record/replay
  operators. Arrow memory/file storage remains a client utility, now owned by
  ``hgraph-persistence`` (RFC 0025) and reached through the lazy re-exports
  that keep the released ``hgraph.adaptors.data_frame`` import paths valid;
  the old Polars-owned pluggable runtime store is not restored.

This completed slice passed clean macOS arm64/AppleClang 21 and Ubuntu 24.04
x86_64/GCC 13.3 Release gates with warnings as errors: 1089/1089 native tests
passed on each platform.  A macOS ``cp312-abi3`` wheel built with ``-O3`` and
installed under Python 3.14.6 produced 1145 passed, 18 skipped, and 6
deselected.  The Ubuntu Python 3.14.6 bridge produced the same result under
AddressSanitizer with no sanitizer report.  Focused tests also exercise the
real Delta Lake and Perspective clients.  At that stage Kafka and external
databases were covered through injected deterministic clients rather than
requiring live infrastructure; the later extension migration adds mock-cluster
and live-broker Kafka integration gates.

Remaining external work is integration-specific authentication, deployment,
or scheduling policy, not a missing graph/adaptor boundary.

Priority 3: Catalogue and Operations
------------------------------------

The catalogue is no longer the critical path for Python authoring.  Additions
should be driven by supported applications or the compatibility inventory.

**Landed:** all 136 upstream public operator definitions represented as
operators are registry-resolvable;
the stream, window, analytical, conversion, JSON, table, dataframe/Frame,
Series, TSD/TSL/TSS, IO, compare, and record/replay families all have usable
coverage.  ``Frame`` and ``Series`` use Arrow-native storage and bridge through
the Arrow C interfaces. ``dedup`` covers scalar, tolerance-aware float, TSD,
TSS, fixed TSL, and TSB inputs; Python ``lift(..., dedup_output=True)`` and the
``drop_dups`` compatibility name both delegate to that native operator.

The ``table_shape``, ``table_shape_from_schema``, and ``shape_of_table_type``
helpers are exposed as Python wiring-time projections of the C++-owned table
layout. ``dedup_builder`` and ``collect_builder`` are upstream Python
implementation-injection hooks; the native overload registry is their C++-first
equivalent and no parallel Python builder layer should be added.

Arrow ``Series`` values are first-class and support native indexing,
arithmetic, comparisons, and conversion to ``TS[tuple[T, ...]]``; Arrow nulls
become unset tuple elements.  The dataframe ``join``, structural filter,
``group_by``, ``ungroup``, sort, concat, and ``with_columns`` paths are also
native.  Python expression-filter nodes remain the explicit compatibility path
for the Python-owned ``pyarrow.compute.Expression`` scalar. The native
``ArrayOf<T, ...>`` schema and Python ``Array[T, Size[...]]`` adapter retain
complete shape information. The former ``hgraph.numpy_`` conversion, indexing,
cumulative-sum, correlation, and quantile catalogue and the NumPy/analytical
helpers exported by ``hgraph.nodes`` moved to ``hgraph-analytics`` under
descriptive names. They execute through native operators or native graph
composition with paired C++ and Python coverage. The
arrow-combinator library is
ported (``hgraph/arrow/`` mirrors the upstream package over the public wiring
surface; upstream's own arrow tests pass, with two recorded deviations:
stop-hook exceptions surface as ``NodeException`` rather than the original
type, and sink-less nodes are not pruned at wiring). The ``hgraph.stream``
status model, including TSD/TSL status and message reduction, is complete.

Dynamic ``apply`` and ``call`` have landed through the native
``ValueCallable`` scalar and packed runtime nodes. Native lifted functions and
Python callable bridge backends share that ABI; Python does not own the
operator semantics.

Native lifecycle observers, ``EngineControlView``, the C++ ``stop_engine``
sink, and Python's guarded ``EvaluationEngineApi`` projection have landed and
cover nested graphs through the root executor. Native ``EvaluationTrace`` has
also landed. Native aggregate ``EvaluationProfiler`` snapshots and run-owned
logging now back Python profiling and mixed native/Python logging. Native
wiring tracing and owned inspection snapshots cover the remaining diagnostic
paths without Python runtime walkers. Python lifecycle observers now adapt
onto the same executor-owned native observer list with callback-scoped
graph/node views; see
:doc:`replacement_gap_plan`.

Priority 4: Boundary Products
-----------------------------

The common runtime model and the supported external adaptor families have
landed.  Further boundary work should now be driven by a concrete application's
operational requirements.

**Remaining:**

- durable/pluggable record and replay stores beyond core's in-memory reference
  backends and the Arrow frame backend ``hgraph-persistence`` now ships;
- integration-specific authentication, deployment, and scheduling policies
  beyond the lifecycle hooks exposed by the current adaptors; and
- broader JSON/table/Arrow scalar and serialization forms only where a real
  data path requires them.

These are product capabilities, not blockers for Python-authored compute,
sink, generator, graph, service, adaptor, or component code already covered by
the bridge.

Accepted Deviations
-------------------

The following are intentional unless separately re-opened:

- Runtime time-series views expose native value/state interrogation, ownership
  (``owning_node`` / ``owning_graph``), reference-kind inspection, input
  activity control, lazy read-only parent/bound-peer topology inspection, and
  mutable ``_output`` operations. Bound-peer diagnostics return a distinct
  read-only output view. They do not reproduce the old Python engine's
  endpoint control model: ``bind_output`` / ``un_bind_output``, their ``do_*``
  hooks, ``re_parent``, copying and output subscription hooks remain C++
  runtime responsibilities. Python graph authors express those relationships
  through wiring and ``REF`` values; ``REF.value.output`` remains excluded.
- A set delta's ``added`` and ``removed`` **must be disjoint** (ruling
  2026-07-28): an element listed in both is incorrect data, rejected at
  construction (``set_delta`` raises; the parity recipe decoder rejects
  the shape; the generator never produces it). Released hgraph tolerates
  the overlap by filtering both lists against prior membership in its
  value setter; hg_cpp rejects it loudly instead (issues
  #148/#161/#162). Pinned by
  ``test_set_delta_added_removed_must_be_disjoint``.
- A ``None`` value in a keyed delta means **nothing ticked for that key**
  (ruling 2026-07-28) — the per-key analogue of the top-level no-tick,
  applied consistently across keyed structures (TSD keys, TSL indices,
  TSB fields) and to Python node RESULTS, matching upstream exactly (its
  TSD setter skips ``None`` values; hhenson/hgraph#363 analysis). The
  ``None`` belongs to the key that holds it: ``{"a": {"b": None}}`` adds an
  absent ``"a"`` without ticking it, from a node, an ``eval_node`` input, a push
  source or a feedback default alike, and is silent when ``"a"`` is live
  (issue #2336). An authored delta says so with an unset ``modified`` entry.
  A ``TSB`` field follows the same rule, at the top level too: a push or a
  feedback default of ``{"p": None}`` ticks nothing, and ``{}`` validates a
  fresh bundle. ``const`` starts such a nested position without a value
  (issue #2497).
  Removals are the explicit sentinels, honouring upstream semantics
  exactly: ``REMOVE`` raises when the key is absent at delta application,
  ``REMOVE_IF_EXISTS`` does not; the canonical TSD delta carries strict
  removals in a dedicated ``removed_strict`` field that only
  user-authored Python dicts populate — captured/replicated deltas stay
  lenient.  TSS element removals are lenient in upstream and here alike.
- **No-change means no tick** (ruling 2026-07-17): operators that derive a
  value from a collection do not re-tick when the recomputed value is
  unchanged — e.g. ``len_`` over a TSS whose delta nets to no length change
  produces no tick, where upstream re-ticks the equal value. Likewise a
  TSS/TSD delta that nets to no change does not tick. Explicit writes are
  unaffected and match upstream exactly: a python node returning the same
  scalar each evaluation ticks each time, as do repeated TSD entry writes.

  **Enforced 2026-09-15** (issues #909-#916, #928, #936; ten minimized
  recipes, one defect). ``convert[TSD[K, TS[V]]](key, value)`` was skipping an
  entry write whose value equalled what the entry already held, which is the
  "repeated TSD entry writes" carve-out above, taken in the wrong direction.
  The upstream node is a pass-through, not a recompute: it holds a ``REF`` to
  ``value`` in every entry, so the entry ticks exactly when the referenced
  output does. The equality skip now applies only when the node ran for a key
  change while the value stood still. Released hgraph elides this for scalar
  entries but republishes equal references for nested entries. The boundary is the
  one the ruling already drew: an operator that DERIVES a value may elide an
  unchanged recompute; one that FORWARDS a value may not, because the tick is
  the news, not the value.

  Extended 2026-09-09 (issue #822) to a projection of a scalar value, where
  the argument runs the other way. ``day_of_month``, ``month_of_year`` and
  ``year`` re-ticked an unchanged component while **released hgraph elided**
  it, because released hgraph spells each of them ``explode(ts)[n]`` over an
  explode that publishes only the components that changed. So here the ruling
  and upstream parity agree, and this runtime was on the wrong side of both.
  The shared helper is ``stdlib::set_if_changed``
  (``operators/impl/output_elision.h``); an operator opts in, and only where
  it projects part of a larger value.

  **Corrected 2026-09-11.** The paragraph here previously said the attribute
  spelling "is not registered here at all, so there is no such path to
  diverge". That was wrong: ``WiringPort.__getattr__`` wires ``.day`` as the
  ``day`` operator, so the path existed and elided, and the parity campaign
  found the divergence ten times over.

  The two spellings are genuinely different operators upstream and must stay
  different here. The ATTRIBUTE form is ``getattr_(ts, "day")``, which
  recomputes and publishes; the OPERATOR form is ``explode(ts)[n]`` over an
  explode that publishes only what changed. Measured against 0.5.41, holding
  each component fixed across a changing date::

      .day   [16, 16]      day_of_month()   [16, None]
      .month [7, 7]        month_of_year()  [7, None]
      .year  [1990, 1990]  year()           [1990, None]

  So ``getattr_date_component`` implements the attribute spelling and
  deliberately does **not** elide, while ``day_of_month``/``month_of_year``/
  ``year`` keep ``set_if_changed``. ``WiringPort.__getattr__`` tries
  ``getattr_`` before falling back to the operator of the same name, which is
  what keeps the two separable.

  The general lesson: an elision is only safe once BOTH spellings a user can
  reach have been measured against the reference. One spelling agreeing proves
  nothing about the other.

  Extended 2026-09-10 (issue #823) to a **republication** -- an operator
  re-publishing a value it did not compute. ``merge`` re-selects a source when
  the selected one goes away, and if the re-selected value equals what merge
  already published then nothing changed and nothing ticks. Released
  ``merge_ts_scalar`` guards its own re-selection branch identically
  (``if out is not None and out != _output.value``), so the ruling and upstream
  parity agree here as well. The helper is ``stdlib::apply_if_changed``, beside
  ``set_if_changed`` in the same header. It covers merge's **fallback path
  only**: merge's modified path is unguarded in both runtimes, because an input
  that ticked is news whatever value it carries.

  This reaches ``merge`` over TSDs because both runtimes spell that
  ``map_(merge, *tsl)``, so a removed key lands in the per-key fallback. Before
  the fix, removing a key whose value the fallback already held re-emitted it.

  Two further reaches were bounded on 2026-09-15, both by family rather than
  by fingerprint (issues #917 and #926):

  - ``index_of`` over a TSL derives an index from a collection, so an index
    equal to the one already emitted does not re-tick. The repeated MISS was
    accepted on issue #810 item 6.2 and pinned by **fingerprint**; issue #917
    reached the identical elision through a repeated HIT, which that pin
    cannot cover. ``tsl-index-of-no-retick`` replaces it.
  - ``if_`` over a TSD is the "a TSD delta that nets to no change does not
    tick" clause reached through reference routing. ``if_`` sets the off
    branch to an empty reference; an unbound container reference reads as an
    empty **valid** dictionary in released hgraph and as invalid here, so
    where the dictionary was already empty upstream publishes an empty delta
    and this runtime publishes nothing. This acceptance does not cover
    non-empty dictionary withdrawal, where previously visible removals must
    remain observable, or the scalar spelling. ``if-branch-empty-delta-no-retick`` is scoped to the
    TSD one. Its relation is ``empty-delta-elision`` rather than the general
    ``no-change-elision``: the re-emitted delta must be empty and the source
    and previously published dictionary state must both be empty. A removal
    delta can establish empty state without itself being empty (#1676/#1677/#1699).
    Live invalid-valued keys are not empty state. A
    dropped re-tick of a non-empty entry write is the issue #909-#916 defect
    and the opposite of this ruling, which says repeated TSD entry writes
    tick.
  - **Confirmed 2026-10-10** (#1640/#1641/#1642): nested conversion keeps the
    fewer-ticks behavior when an identical key is written with no value
    tick. Reassigning an equal REF designation does not tick (TS-16), even
    when a nested dictionary contains an invalid-valued live key. The key
    remains present; only the redundant publication disappears. First
    publication, key changes, value arrivals and explicit equal payload
    writes remain observable. ``nested-convert-key-only-no-retick`` checks
    this particular composition's raw inputs, not arbitrary equal deltas.

  The lesson repeats the one above: a fingerprint pins a recipe, not a
  behaviour. A deviation a generator can reach by a second route needs a
  family and a relation.
- **Reduce over partially-valid mapped keys** (issue #95; design record:
  :doc:`nested_graphs`): reduction is over currently-valid values. A keyed
  value can be invalid while its slot is live — a map child existing before
  its output first validates (the phantom-startup case), or a value going
  *transiently* invalid, e.g. a per-key ``switch_`` flipping to a
  service-backed branch whose request-reply response is still in flight
  (issues #99/#101/#104/#108/#115/#130/#131/#147/#152/#154/#155; both
  runtimes invalidate the switch output on a flip — upstream's reduce tree
  stalls on the invalid input while hg_cpp recomputes the remaining valid
  subset). hg_cpp may publish the valid-subset aggregate — down to the
  reduce identity — while released hgraph holds; subsequent complete
  aggregates agree. The early emission COMPOSES with the no-change ruling:
  when released hgraph later emits exactly the value hg_cpp already
  published (e.g. a phantom map key's removal empties upstream's dict one
  cycle after hg_cpp reduced without it), hg_cpp elides the equal re-tick,
  so the value can appear one cycle earlier here (issues
  #98/#102/#110/#150). The parity families are scoped to the
  service-backed inners (subscription startup; request-reply switch
  flips) — only a service round trip opens the in-flight invalid window,
  so an extra tick on a pure-arithmetic pipeline stays reportable — and
  permit only those extra candidate emissions and their exact-value
  catch-up elisions; every other released-hgraph emission must match.
- **Map output contains only valid child outputs** (issues
  #105/#117/#119/#133/#145; design record: :doc:`nested_graphs`): a
  request/reply-backed ``switch_`` branch is transiently invalid while its
  response is in flight. hg_cpp removes the previously valid mapped element
  during that interval and adds it again when the response arrives. Released
  hgraph publishes an empty TSD delta and retains the stale element. The
  ``switch-flip-map-removal`` parity relation admits only an all-live-key,
  removal-only candidate delta on the exact ``beta``-to-``alpha`` flip;
  subsequent payloads and every other tick must match.
- Python ``REF`` is an opaque value and does not expose ``.output``.
- ``None`` in CompoundScalar/Bundle construction means an unset field.
- A TSB *value* is dense: every declared field, nil where invalid (runtime
  spec TS-24, ruling 2026-09-22). A TSB *delta* is sparse: it holds only the
  fields with news, a collection field included (TS-24; issue #835,
  2026-09-24). This supersedes the earlier "TSB deltas are canonically dense"
  entry.
- CompoundScalar is a C++ Bundle closed union, not an independent Python object
  runtime.  Its diagnostic string representation may therefore differ.
- Arrow is the table/frame substrate.  Polars interop is through Arrow rather
  than a Polars runtime dependency.  (Ruling 2026-07-17.)  Polars is supported
  at the boundary only: producing a ``Frame`` accepts anything exposing
  ``__arrow_c_stream__`` (a polars ``DataFrame`` converts on ingest);
  consuming a ``Frame`` yields ``pyarrow.Table`` and callers convert with
  ``pl.from_arrow``.  The **polars_frames compatibility switch** (issue #80;
  feature flag ``polars_frames`` / ``HGRAPH_POLARS_FRAMES``) flips the
  OUTBOUND boundary only: ``Frame``/``Series`` values surface as
  ``polars.DataFrame``/``polars.Series`` (``pl.from_arrow``, zero-copy) to
  reduce migration cost for polars-era user code.  The feature mechanism
  defaults off, while this repository's ``hgraph_features.yaml`` enables it
  for source-tree use during the migration period. Polars stays a lazy optional
  dependency (a clear error if the switch is on without it); the runtime
  substrate and record/replay artifacts remain Arrow either way.
  The same boundary presents **naive UTC timestamps** (upstream parity — the
  Python convention is tz-free datetimes throughout): version-2 Instant
  columns (``timestamp[us, UTC]``) strip their timezone on the way out and
  drop the ``hgraph.temporal.version`` marker, so the presented frame IS the
  version-1 form and re-ingests cleanly; zoned frames (``hgraph.tzdb.version``
  — ZonedDateTime columns) keep their timezone semantics.  Stored artifacts
  stay version-2 tz-aware.  The presentation is a single Python-side hook
  pair (``hgraph._frame._present_frame``/``_present_series``, called from
  the bridge's outbound converters); user-facing framework returns route
  through ``as_user_frame`` and shipped internals normalize back through
  ``as_arrow_table``.  Upstream tests asserting polars-native values against
  frame reads (pyarrow scalars do not compare equal to python scalars, and
  arrow schema iteration yields ``Field`` objects, not names) are ported with
  that boundary conversion; the conversions themselves are exercised
  unchanged.  The ``convert``-to-frame operator family and the DATA_FRAME
  record/replay model are Arrow-native
  (``hgraph.adaptors.data_frame._to_frame_converters``; the record/replay half
  is implemented in ``hgraph-persistence`` and reached through the compat
  re-exports of ``_data_frame_record_replay``).
- ``datetime.timestamp()`` (the ``timestamp`` attribute operator, issue #82)
  is the **UTC** fractional epoch second count (``TS[float]``, preserving
  microseconds — Python's own return type): hgraph datetimes are UTC by
  convention, where upstream's naive ``datetime.timestamp()`` is
  local-timezone dependent (and upstream's accessor table declares ``int``,
  which loses the fraction — neither is a compatibility target).  The values
  agree whenever the process timezone is UTC (CI).  Upstream's deprecated
  ``datepart`` custom accessor and the ``date``/``time`` conversion methods
  stay on ``convert[...]``.
- C++ contexts are name-based.  The Python bridge preserves the compatible
  type/name authoring syntax by lowering it onto that model.
- Arbitrary Python object-class dispatch is a bridge adaptation; native
  CompoundScalar dispatch uses the closed-union C++ path.
- Python-only implementation hooks and private ``hgraph._impl`` internals are
  not compatibility targets when the public behaviour is available.
- Python ``GraphBuilder``/``WiringNodeInstance`` layouts and peering/binding
  topology are private diagnostics; public graph behaviour is the contract.
- ``nested_<G>`` is a C++ authoring primitive. Python constructs that need a
  child graph expose registered C++ higher-order operators; a generic Python
  ``nested_graph(...)`` primitive is not a compatibility target.
- Bare ``TS[tuple]``, ``TS[dict]``, and ``TS[frozenset]`` inputs specialize
  from their connected concrete source.  The same annotations are rejected as
  outputs because there is no source from which to resolve their parameters;
  use a concrete container type or explicit ``TS[object]`` instead.
- ``const_fn`` is represented by ordinary wiring-time functions and
  const-evaluable operators, not a separate node class.
- Python ``NUMBER`` and ``NUMBER_2`` mean the native ``Int | Float`` scalar
  constraints. ``decimal.Decimal`` is not accepted until a native decimal
  scalar and its arithmetic operators exist.
- ``lower`` is implemented in C++ over Arrow ``Frame`` values and the native
  ``from_data_frame`` / ``to_data_frame`` operators. The Python facade is a
  value adapter: PyArrow remains the default result and a Polars input selects
  a Polars result without introducing a Polars runtime dependency.
- ``GlobalState`` keeps C++ copy ownership, with the copy taken at **graph
  build** (ruling 2026-07-27): the WIRING phase reads/writes the LIVE selected
  state — the same store the configuration setters
  (``set_record_replay_model``/``set_as_of``/...) write, so configuration
  applied during wiring (including inside a graph function) is honoured — and
  the run's isolation copy is captured when the graph is built, with results
  copied back at run end.  A construction-time copy previously split the two
  stores and silently ignored in-graph configuration.  Python's thread-local
  seed and ``GlobalContext`` are authoring adapters, not alternate runtime
  global state; nested ``GlobalState`` activation is a modeling error and
  raises (upstream's layer-chaining is not emulated — configuration belongs
  on the scope that owns the evaluation).
- The ``Hg*TypeMetaData`` **type-reflection family is not supported** —
  ``HgTypeMetaData`` and every ``Hg*TypeMetaData`` subclass, plus
  ``parse_type``/``parse_value``, ``resolve``/``build_resolution_dict``,
  ``generic_rank``, and ``cpp_type``/``cpp_native``.  Type identity, resolution,
  and overload ranking live in C++; re-exposing a parallel Python metadata
  hierarchy is the forbidden parallel abstraction.  Upstream tests importing or
  asserting against these classes are **not compatibility targets** and their
  failures/collection-blocks are ignored; user code that used the reflection API
  must migrate.  The migration path is cheap — types are first-class comparable
  values (``TS[int] == TS[int]``; ``parse_type(X)`` becomes ``X``) and resolved
  signatures expose comparable ``input_types``/``output_type`` directly, with a
  small ``hgraph.reflection`` convenience layer for structural decomposition.
  See ``type_reflection.rst``.

Recorded Residue Requiring a Decision
-------------------------------------

No unresolved product decision remains in the previously recorded residue:
typed dataframe helpers infer unresolved keys without overriding explicit
schemas; ``TS[object]`` is the native ``Any`` value with type-record dispatch;
aware Python datetimes normalize to naive UTC; and tuple ``sub_(cmp=...)`` is a
native callable overload. The current audit has identified implementation
gaps, but no new architecture decision requiring a ruling; they are recorded
in :doc:`replacement_gap_plan`. New residue must be recorded here with a
focused test and an explicit decision owner.

Implementation Standards
------------------------

- Preserve C++ as the single runtime implementation.  Python adapters convert
  syntax, values, and callables into C++ wiring and views.
- Treat static memory size, keyed-slot capacity, and stop/erase lifetime as
  design inputs for every nested feature.
- Prefer operation tables and typed dispatch when behaviour belongs to a type;
  use selection switches only in builders and factories.
- Keep the parity matrix and this review snapshot current when a listed gap
  lands or a deviation is accepted.
- User-facing wiring APIs require explicit review.  Tests should use public
  wiring and ``eval_node`` rather than constructing runtime internals, except
  for focused low-level contracts.
