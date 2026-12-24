Record/replay, tables and ``const_fn`` — design record
=======================================================

.. note::
   **Status: APPROVED design (rulings 2026-07-04, recorded in *Rulings*
   below).** The page keeps the analysis of the Python machinery for the
   record, then states the approved C++ shape. Standing ruling folded in:
   the Frame/table specification maps onto **Apache Arrow**, not Polars —
   Polars sits on Arrow and stays reachable zero-copy.

How the Python machinery works
------------------------------

The pieces and their dependency order (each depends on those above it):

1. **``const_fn``** (``_wiring/_decorators.py``) — a function over scalar
   inputs producing a constant value, declared with a time-series return
   type. Its trick is **dual-mode calling**: inside a graph it wires as a
   const source; outside a graph it evaluates eagerly and returns a value
   (``my_const(1, 2).value``). It participates in operator overload
   resolution (``overloads=`` / ``requires=``), so a ``const_fn`` can be a
   backend-selected implementation of an operator.

2. **Table schema derivation** (``_to_table_dispatch_impl.py``) — the part
   worth keeping as-is in spirit. ``extract_table_schema`` is a recursive
   ``singledispatch`` over type metadata producing a ``PartialSchema``: the
   flattened column ``keys``/``types`` plus **composed closures**
   ``to_table`` / ``to_table_sample`` / ``to_table_snap`` / ``from_table``,
   assembled child-by-child and cached per type. A row is
   ``(last_modified_time, as_of, *values)``; TSD adds partition-key columns
   and a removed flag; three write modes (Tick / Sample / Snap).
   ``table_schema`` is exposed as a ``const_fn`` so wiring code can read the
   schema as a value.

3. **``to_table`` / ``from_table`` operators** (``_to_table_impl.py``) —
   thin nodes over the composed closures; the ``TABLE`` type is a nested
   Python tuple (``tuple[*row]`` or ``tuple[tuple[*row], ...]``).
   ``from_table_const`` is a ``const_fn``. The date/as-of **column names and
   the as-of time come from GlobalState** (``set_table_schema_date_key`` /
   ``set_as_of``).

   **The two time columns mean different things.** ``__date_time__`` is the
   EVALUATION time -- when the value was true. ``__as_of__`` is the RECORDING
   time -- when we came to believe it, and it defaults to the wall clock, not
   to evaluation time. That difference is what makes a later recording of the
   same logical time a distinguishable revision, and it is what the replay
   path's revision filter selects on: a row whose as-of is later than the
   requested cutoff is skipped, so a correction supersedes the original.

   Both defaults moved together on issue #810 item 4.14. Before it, ``to_table``
   stamped as-of with the evaluation time, so the two columns were always
   equal and as-of carried no information; the replay cutoff correspondingly
   defaulted to the graph's ``start_time``. They now default to the wall clock
   on both sides, which is what "as of now" means. A caller who needs a
   REPRODUCIBLE recording or replay pins it -- ``set_as_of`` for the recording,
   ``config.as_of`` for the replay -- and pinning one without the other is the
   mistake to watch for.

4. **``to_json`` / ``from_json``** (``_to_json.py``) — the same composed
   converter-builder pattern (``to_json_builder(tp, delta)`` returns a
   cached closure pipeline), independent of tables; output is ``TS[str]``
   (the separate ``json`` *scalar* type is only needed by
   ``json_encode``/``json_decode``).

5. **Record/replay** (``_record_replay.py`` + backends) —

   - ``record(ts, key, recordable_id=None)`` / ``replay(key, tp)`` /
     ``replay_const(key, tp, tm, as_of)`` / ``compare(lhs, rhs)`` operators;
   - a **model registry**: the active backend is a *string in GlobalState*
     (``set_record_replay_model``), and each backend registers its operator
     overloads guarded by ``record_replay_model_restriction`` — a
     ``requires`` predicate that reads that global **at wiring time**;
   - **recordable ids** resolve through **graph traits**: a parent-chained
     key-value store on graphs (``get_fq_recordable_id`` walks
     ``parent.child`` chains);
   - ``RecordReplayContext`` — a wiring-time context-manager stack carrying
     ``(mode, recordable_id)``;
   - the **data-frame backend** (``adaptors/data_frame``) implements the
     operators on ``to_table``/``table_schema`` + Polars frames, keyed by
     recordable id, with bitemporal as-of filtering (this is the part the
     Arrow ruling re-targets);
   - ``replay_const`` **must be a const_fn**: RECOVER mode needs recorded
     state *as a wiring-time value* to seed graphs.

6. **``@component``** (``_component_node_class.py``) — wraps every input in
   ``input_wrapper`` and the output in ``output_wrapper``, which consult the
   ambient ``RecordReplayContext`` mode and conditionally wire
   ``merge(ts, replay_const(...))`` (RECOVER), ``replay`` (REPLAY/COMPARE),
   ``record`` (RECORD), ``compare`` (COMPARE). **The graph's shape is a
   function of the ambient mode.**

The design issues
-----------------

**I1 — ``const_fn`` as a concept.** Python needs it because wiring code is
Python and node bodies are Python: one function usable both as a plain call
and as a graph source requires a dedicated node class. In C++ the wiring
language *is* C++ — any ordinary function is already callable at wiring time,
and ``const_(fn(args...))`` turns its result into a source. What ``const_fn``
*additionally* provides is (a) overload participation and (b) a uniform shape
the Python bridge can evaluate eagerly.

**I2 — overload resolution coupled to mutable global state.** The backend
restriction predicate reads ``record_replay_model()`` from GlobalState during
wiring. Resolution outcomes therefore depend on ambient mutable state — this
collides with hg_cpp's interning model (node identity derives from explicit
arguments and resolved schemas) and makes wiring non-reproducible.

**I3 — mode-dependent graph shape.** ``@component``'s wrappers change the
wired topology per ambient mode. Conditional wiring is fine in itself
(compose code is code); the issue is that the *ambient* mode is invisible to
the call site and to interning identity.

**I4 — stringly-typed global configuration.** Date/as-of column names, the
as-of override, the model string, and replay seeds all live in GlobalState
under ``::magic::`` keys — set imperatively, read at wiring or eval time.

**I5 — the TABLE value.** Nested per-tick tuples are idiomatic Python and
wasteful C++: materialising a row value per tick, then accumulating rows into
a frame in the recorder, costs two copies and a type (``TABLE``) with no C++
identity. The Arrow ruling changes the natural target: columnar builders.

What maps cleanly (keep)
------------------------

- **The builder pattern is our ops-table pattern.** ``PartialSchema`` — a
  struct of composed per-type closures, cached per type — is precisely an
  interned per-schema **serializer ops table** (struct of fn-ptrs synthesized
  recursively over ``TSValueTypeMetaData``, interned like plans/ops). The
  part of the design Howard likes survives as the part hg_cpp already does
  everywhere.
- **Bitemporal rows** (``(value_time, as_of, *columns)``), partition keys +
  removed flags for TSD, and the Tick/Sample/Snap mode triad — sound
  semantics, keep as-is.
- **Fully-qualified recordable ids** via parent-chained traits — sound; needs
  a small graph-traits primitive.
- ``to_json``/``from_json`` are independent of tables and need only the
  serializer-ops synthesis + ``TS<Str>``; they can land first as the
  proving ground for the synthesis machinery.

Proposed C++ shape (for discussion)
-----------------------------------

**P1 — no ``const_fn`` node kind.** A wiring-time computation is a plain
function; a const source is ``const_``. For the two roles that remain:

- *Overload participation*: allow registering an operator implementation as
  **const-evaluable** — an ``OperatorImpl`` flag plus an eager kernel
  ``Value(std::span<const Value>)``. ``resolve`` works unchanged; a caller
  (C++ wiring code or the Python bridge) may invoke the eager kernel instead
  of wiring a node. ``table_schema``, ``from_table_const`` and
  ``replay_const`` register this way.
- *Python-bridge parity*: the bridge exposes eager evaluation of
  const-evaluable operators — Python's dual-mode behaviour reproduced
  without a node class.

**P2 — configuration in graph GlobalState.** Two typed values in the
top-level graph's ``GlobalState`` (split at RFC 0025 checkpoint 2):
**``RecordReplayConfig``** carries exactly the cross-implementation
selection — the ``backend`` id (``"memory"`` default, ``"testing"``, or an
extension-owned id; legacy model names normalise through one choke point) —
and **``table::TableConfig``** carries the generic bitemporal table options
(date/as-of column keys, optional fixed as-of) that the generic
``to_table``/``from_table`` operators own.  Operator resolution reads the
LIVE selected state during wiring (ruling 2026-07-27) — the same store
Python's imperative setters write, so configuration applied during wiring,
including inside a graph function, is honoured — while runtime nodes
receive the root graph's isolation copy, captured at graph build.
Configuration must not change between graph build and execution.  There is
no second process-global store.

**P3 — modes via the context machinery, folded into identity.** The
``RecordReplayContext`` maps onto the landed wiring-scope machinery (a
dedicated stack beside the context stack on ``OperatorRegistry``), carrying
``(RecordReplayMode, recordable_id)``. The component/graph that consults it
must fold the consulted mode into its intern key (the ``MapCallConfig``
precedent) so identical calls under different modes are distinct instances.

**P4 — Arrow-native tables, ``Frame`` as a first-class type.** Apache Arrow
is a **formal dependency** of the project (fetched/required like fmt, not an
opt-in build flag). The Arrow table is a first-class scalar value kind,
**abstracted behind the ``Frame`` marker** (mirroring Python's
``Frame[Schema]``) so user code names ``Frame``/``Frame<Schema>``, never
Arrow directly. Schema semantics (ruling):

- ``Frame`` with **no schema** is acceptable (an untyped frame);
- a schema on an **input** is a *minimum requirement* — the arriving frame
  must contain **at least** those columns at those types (structural
  width-subtyping; extra columns pass through);
- a schema on an **output** is *exact* — the produced frame must have
  **exactly** that schema.

The typed value also supports ``Frame[Rows, Metadata]``. Frame-level metadata
is encoded field by field into the Arrow schema metadata, not stored in a
second native object and not repeated as Arrow columns. A reserved schema key
records the qualified hgraph Bundle type; supported atomic fields use plain
strings and structured fields use the native schema-directed JSON codec.
Direct ``FrameStore`` reads and writes therefore preserve metadata as part of
the Arrow representation. Serializing a stream whose *row payload* is itself a
metadata-bearing Frame into the generic bitemporal table layout is not yet
defined; a backend must preserve or explicitly transform those schema entries
when that case is added.

``TableSchema`` maps to an Arrow schema (``value_time``/``as_of`` as
timestamp columns; partition keys; removed as a bool column). The serializer
ops write **directly into Arrow array builders** (append per tick), so the
recorder accumulates a ``RecordBatch`` without a per-tick row value;
``from_table`` walks Arrow arrays. The user-visible ``to_table`` operator (a
``TS`` of row values) stays for parity, but record/replay backends bypass it
and drive the serializer ops directly — one copy, no intermediate tuples.

**P5 — graph traits primitive.** A small parent-chained key-value store on
graph storage (build-time write, runtime read), carrying ``recordable_id``
and later the rest of Python's traits surface. Prerequisite for
``@component``.

**P6 — a registered, type-erased content store.** ``compare`` (and related
record/replay code) reads/writes results through a **type-erased store
abstraction** — an ops-table interface (open/read/write/list over keyed
content) with implementations **registered** the same way operator backends
are. The in-memory GlobalState buffer is the default registration; file /
Arrow-dataset stores register alongside it. This replaces Python's "writes
to a comparison result file" with a pluggable seam shared by the recorder
backends.

**P7 — recovery seeds state directly.** Python's RECOVER wires
``merge(ts, replay_const(...))`` — an expedient, not a design (ruling).
The C++ recovery path takes the efficient route: recorded values are
written **directly into node outputs / recordable state during graph
start** (the seeding pass runs before the first evaluation cycle), with no
merge nodes added to the topology. ``replay_const`` remains available as a
const-evaluable operator for explicit wiring-time reads.

**Sequencing** (each lands green independently):

1. **DONE (2026-07-04)** — serializer-ops synthesis + ``to_json``/``from_json``.
2. **DONE (2026-07-04)** — graph traits + RecordReplayConfig + mode scope.
3. **DONE (2026-07-04, first pass)** — Arrow dependency + ``Frame`` value
   kind + ``to_table``/``from_table``.
4. **DONE (2026-07-04, first pass)** — the Arrow record/replay backend +
   ``replay_const`` reads (RECOVER seeding remains — see below).
5. **DONE (2026-07-04, first pass)** — ``component<G>``
   (Record / Replay / ReplayOutput; Compare + Recover throw pending their
   pieces).

Step 1 — landed
---------------

``types/value/json_codec.h`` — the interned per-schema ``JsonConverter``
(struct of write/read fn-ptrs + child converters, synthesized recursively
over ``ValueTypeMetaData`` and interned; cleared by ``reset_all_registries``
— the Python ``PartialSchema``/``to_json_builder`` pattern as a C++ ops
table). ``to_json_string(view)`` / ``from_json_string(meta, text)`` are the
value-layer entry points; parsing is meta-directed recursive descent (no
DOM). Operators ``to_json(ts, delta=false) -> TS<Str>`` and
``from_json -> OUT`` (output schema at the wiring site) are registered
(``operators/json.h`` + ``impl/json_impl.h``). The ``delta`` flag is a
wiring-time constant, so value vs delta is resolved by **overload selection**
(``requires_`` on the flag) — the per-tick evals are branch-free
(wiring-time resolution over run-time cost). Tests:
``tests/cpp/test_json.cpp``.

Wire-format decisions (vs Python, recorded):

- Value forms match Python exactly for atomics (dates/times/timedeltas in the
  strftime shapes), bundles/tuples, lists/sets, and maps (non-string keys
  rendered then quoted).
- An object key has one writer and one reader, ``JsonConverter::write_key`` and
  ``read_key``, for ``Mapping`` values and for ``TSD`` in both modes. A key
  whose own form is a JSON string is written as it stands; any other form is
  escaped and quoted as a string. An unset optional key is ``"null"``. A set
  optional string that is ``null``, or that starts with a quote, keeps its own
  quotes inside the key (``"\"null\""``), so the two do not meet.
- A float that is not finite is written as ``NaN``, ``Infinity`` or
  ``-Infinity``, and exactly those three words are read back, by ``from_json``
  and by ``json_decode``. Python's ``json`` module does the same. They are not
  in RFC 8259, so a strict JSON reader refuses such a text; ``null`` would lose
  the value, and an error would stop a running graph.
  ``json_detail::append_float`` and ``non_finite_word_at`` are the one rule.
- **Delta mode serialises the canonical delta value** (``capture_delta``) —
  for ``TS`` scalars/compounds this equals the value form; for set/dict
  time-series the canonical delta shape is the wire form rather than
  Python's per-TS-kind ad-hoc delta JSON (reconcile at bridge time if the
  Python tests require byte-identical delta JSON).
- The reader accepts 512 open arrays and objects and refuses deeper text with a
  parse error that names the limit, in typed values and in skipped fields.
  Parsing recurses, so without the limit the text could exhaust the stack. A
  stack of 1 MB, the default of a Windows program, holds 512 levels of a
  recursive bundle with room to spare. ``set_json_depth_limit`` (Python:
  ``hgraph.set_json_depth_limit``) sets a lower limit for the process. A running
  graph uses it from the next array or object it reads, so a change made while a
  message is read applies to the rest of that message. A value outside 1 to 512
  raises and leaves the limit as it was. ``json_depth_limit`` shows it.
  ``json_fragment::Cursor`` carries the open levels, so the levels that an
  operator reads itself count too.
- ``from_json`` applies the parsed value as the tick's delta — the Python
  support surface (``TS`` over scalars/compounds).
- ``from_json`` reads each field of a ``TSB`` as a delta of its own shape, so
  text from ``to_json(delta=True)`` reproduces the tick, removals included. An
  empty ``TSD`` or ``TSS`` makes an output with no value yet valid and empty,
  because that is how the writer records such a tick. An empty ``TSB`` object,
  or one that names no field of the bundle, makes the bundle valid once, with no
  field ticked, as an empty bundle delta does.
- ``from_json`` reads a message to its end before it writes any of it. A message
  that raises changes nothing, so under error capture the output still holds
  what the last good message left, and the next message starts from there.
  Text after the value is an error.
  ``ParsedDelta`` holds the parsed message; ``validate_delta`` and
  ``validate_current_value`` then ask, without writing, whether the output would
  refuse any of it: a list position, a length, a set or dictionary delta with a
  missing field, more samples than a window has room for, or a window event that
  does not fit the samples the window holds.
  An object for a ``TSL`` holds canonical deltas: below it a set needs both
  ``added`` and ``removed``, and a dictionary both ``removed`` and ``modified``.
  An empty array or object stands for no change; an omitted or null field is an
  error. A set that is not below such an object may leave either field out.
  A window event cannot follow another change to the same window in one message.
- ``size_modified`` and the positions under ``modified`` may not grow an
  unbounded ``TSL`` beyond ``json_list_size_limit``, at any depth, because a few
  characters can name any length (hgraph#2521). ``validate_delta`` refuses the
  message before anything is written, and the error names the field, the size and
  the setting. The default is 1,000,000 elements. ``set_json_list_size_limit``
  (Python: ``hgraph.set_json_list_size_limit``) changes it for the process, and
  running graphs use it from the next message on. 0 (in Python also ``"off"``)
  removes it. The limit is for each list, not for the sum over a message.
  An array has as many elements as its text and is not limited. Neither is a
  delta made inside a graph, nor a length or position that a list already has.
- Not yet serialisable (throw at converter synthesis): ``bytes`` (no Python
  JSON form either), enum names (needs the runtime enum name table),
  ``Any``/CyclicBuffer/Queue.

Step 2 — landed
---------------

``types/record_replay.h`` + graph traits (implements P2, P3, P5):

- **``record_replay::RecordReplayConfig``** (P2, reshaped at RFC 0025
  checkpoint 2) — the typed graph/run selection: the ``backend`` id
  (default ``"memory"``; ``"testing"``; extension ids such as
  ``"hgraph.persistence.frame"``).  Legacy model names (``"InMemory"`` /
  ``"InMemoryDense"`` / ``"DataFrame"``) normalise through the single
  ``normalize_backend`` choke point in both ``set_config`` and the per-call
  scalar read.  ``set_config(GlobalStateView, RecordReplayConfig)`` runs
  before wiring; backends guard overloads with ordinary ``requires_``
  predicates via ``record_replay::effective_backend_is`` (the per-call
  ``model`` scalar wins over the graph configuration; one resolution
  function keeps the overloads mutually exclusive).  The bitemporal
  date/as-of keys and fixed as-of override moved to the generic
  ``table::TableConfig`` (``types/table_config.h``) owned by the table
  operators.  Python's imperative setters (``set_record_replay_model``,
  ``set_table_schema_date_key``, ``set_as_of``…) are bridge shims over
  the Python thread's seed, writing whichever of the two configurations
  owns the field.  Registry reset clears transient wiring scopes but
  does not own graph/run configuration.
- **``record_replay::scope``** (P3) — the RAII mode scope
  (``Mode`` flag set mirroring ``RecordReplayEnum``, plus a recordable id);
  ``current_scope()`` reads the innermost entry. Consumers that consult it
  while wiring must fold the consulted state into their intern identity
  (enforced by convention now; ``@component`` in step 5 is the first real
  consumer).
- **Graph traits** (P5) — ``GraphBuilder::trait`` / ``Wiring::set_trait``
  write; two read accessors mirroring Python's ``Traits`` exactly:
  ``GraphView::trait(name)`` is the **chained lookup that bubbles up the
  nested parent chain** (Python ``get_trait`` — children inherit and may
  shadow), while ``GraphView::trait_or(name)`` reads **this graph's own
  entry only** (Python ``get_trait_or``). Both return an invalid view when
  absent (the C++ absence idiom; Python's ``get_trait`` throws).
  ``fq_recordable_id`` resolves through the *chained* accessor — the
  bubbling replaces Python's explicit copy-down of fq ids onto child
  graphs, with identical results when each component level sets its fq
  trait and strictly more forgiving when one doesn't. The store is the
  **value-layer mutable ``Map<string, Any>``** — the same shape as
  ``GlobalState`` (one runtime model; no parallel std-container store).
  Setters take a borrowed ``ValueView`` (copy-assign in place) or an rvalue
  ``Value`` (moved into the ``Any`` box — ``MutableAnyView::set(Value&&)``
  and ``GlobalStateView::set(key, Value&&)`` were added for this and benefit
  every GlobalState writer). Storage rides the shared graph runtime header;
  the ops-table entry ``trait_impl`` returns the graph's own entry, the view
  does the walk. ``record_replay::fq_recordable_id(graph, local)``
  implements Python's ``get_fq_recordable_id`` over the trait chain
  (``RECORDABLE_ID_TRAIT = "recordable_id"``).

Tests: ``tests/cpp/test_record_replay_config.cpp`` (config + reset, scope
nesting/shadowing, root traits, nested chain + shadowing, fq-id rules).

Step 3 — landed (first pass)
----------------------------

Apache Arrow is wired as the **formal dependency** (``find_package(Arrow
CONFIG REQUIRED)``; a package-manager install is expected — Arrow is too
heavy to FetchContent by default). What landed:

- **``Frame``** (``types/frame.h``) — the first-class table scalar backed by
  ``std::shared_ptr<arrow::Table>`` (forward-declared; user code and operator
  headers never see Arrow). Registered in the standard vocabulary
  (``"frame"``, ``TS[frame]``). Copying copies the handle (Arrow tables are
  immutable); equality/hash are **handle identity** — cheap and honest for
  tick suppression; content comparison stays an explicit operation. The
  shared handle is an opaque third-party resource (like ``Str``'s heap
  buffer) — the no-shared-ptr rule governs runtime graph structure, not
  foreign value payloads.
- **``TableConverter``** (``types/value/table_codec.h``) — serializer ops
  interned by value schema and configured date/as-of names: flattened column
  layout (``[date_key, as_of_key, *columns]``) with per-column append/read
  fn-ptrs writing **directly into Arrow array builders** and reading from
  Arrow arrays — no per-tick row tuples. Leaf coverage: all standard atomics
  (bool/int/float/str/date/datetime/timedelta/time). v1 value coverage:
  atomics + depth-1 bundles; TSD partition keys + removed columns and the
  Sample/Snap modes land with the backend (step 4).
- **Operators** ``to_table -> TS<Frame>`` (one bitemporal row per tick;
  ``as_of`` = config override or the WALL CLOCK -- see the two time columns
  above; it is the recording time, not the evaluation time) and
  ``from_table -> OUT`` (rows applied in order; column resolution **by
  name** — the input-minimum ruling: extra frame columns pass, missing
  required columns throw). The typed ``Frame<Schema>`` wiring marker (exact
  output schemas) follows once a schema-qualified frame consumer exists.
- **A latent registry bug fixed on the way** (armed by the new allocations):
  when ``reset_all_registries``' final ``TypeRegistry::instance().reset()``
  was the process's FIRST registry touch, ``instance()`` seeded before the
  plan-cache clears had any effect ordering-wise, so re-seeded metas could
  reuse freed addresses against stale plan entries ("already registered with
  a different plan", flaky by allocator reuse). ``reset_all_registries`` now
  forces registry construction FIRST. (The stale-pointer-reuse class from
  the plan-registries-clear-on-reset rule.)
- The json/table converter intern tables take **no locks** (the
  ``OperatorRegistry`` precedent: build and evaluation are single-threaded;
  senders never touch them) — the json codec's initial precautionary mutex
  was removed for the same reason.
- **Converters resolve in ``start`` and live in node State** (the lifecycle
  form of the builder pattern — ruled): each json/table operator's ``start``
  hook resolves the composed converter once (``json_converter`` /
  ``table_converter`` interned lookups are start-time only) and parks the
  pointer in ``State<JsonCodecState>`` / ``State<TableCodecState>``;
  ``eval`` is a plain converter invocation with NO lookups, locks or
  branches on the per-tick path. This is the standing pattern for every
  future serializer/codec operator.

Tests: ``tests/cpp/test_table.cpp`` (codec round-trips for atomics and
bundles, bitemporal columns, the input-minimum rule, operator ticks, as-of
override, graph round-trip).

Step 4 — landed
---------------

The Arrow data-frame record/replay backend, backend id
``"hgraph.persistence.frame"``. The id and the implementation both belong to
the ``hgraph-persistence`` extension; the move completed at RFC 0025
checkpoint 5, and core now retains only the participation contracts described
in the earlier steps:

- **The P6 content store** — a graph-scoped, owning type-erased
  ``store::FrameStore`` selected in ``GlobalState``. The handle shares an
  erased context and dispatches through a non-null ``store::FrameStoreOps``
  table; it is not an abstract base class. The extension's native memory,
  local-filesystem and S3 representations remain private to it and own key
  validation, serialization, compression and immutable-key enforcement. Its
  process fallback uses the same erased handle; graph execution first resolves
  the store belonging to that graph. (This fallback is the extension's, not a
  second process-global store in core — see P2 above.)
- **``TraitsView``** — the node-level injectable completing the traits
  primitive: a transparent stateless injectable (no signature footprint, no
  node storage) giving hooks ``trait``/``trait_or`` over the owning graph's
  chain; ``fq_recordable_id(TraitsView, id)`` is the node-side resolution.
- **``record`` (frame backend)** — ``requires_`` gates on the effective
  backend;
  ``start`` resolves the ``TableLayout`` + fq key (explicit
  ``recordable_id`` scalar, defaulting through the trait chain) and creates
  one ``TableRecorder`` over Arrow builders. ``eval`` appends the tick's
  partition, removal and value cells without materialising row ``Value``
  objects, including frame-valued leaves below ``TSD``; ``stop`` finishes one
  complete frame and writes it to the graph store by default.
  Native stores reject an existing key. The in-memory (GlobalState) record
  backends carry the matching ``requires_`` gate on the in-memory backend
  ids (see *In-memory record/replay — sparse vs dense*).
- **``replay`` (frame backend)** — ``start`` reads the frame through the same
  graph store and resolves its columns against the output layout. ``eval``
  applies every row stamped at the current value time and schedules the next
  group absolutely, reproducing recorded timing and gaps. Every native
  recording frame carries its exact projection (stored names and explicit
  omissions) in versioned Arrow schema metadata. Replay checks that descriptor
  at start, so omitting a non-default ``as_of_key`` or ``removed_names`` cannot
  silently discard revision or removal semantics. Unannotated release/0.5 and
  hand-built frames remain readable by explicit names without positional or
  type inference.
- **``replay_const_value(fq_key, meta, tm, as_of)``** — the const read
  (Python's ``replay_const``, a plain function per the const_fn ruling):
  the last row with value-time <= ``tm`` and as-of <= ``as_of``.
- **``recorded_seed_resolver``** (``component`` RECOVER) dispatches over
  exactly the backend ids core serves: ``"memory"`` reads the sparse
  ``:memory:`` buffer and ``"testing"`` reads through
  ``replay_const_value``; anything else is a pointed error naming
  the backend — extension seed resolution registers with the extension
  (RFC 0025, checkpoints 3/5).

The release/0.5 ``DataFrameStorage`` surface is now a compatibility adapter,
not a second recorder. It offers the native bridge only
``store(key, frame)``, ``load(key)`` and ``has(key)``; Python retains ownership
of overwrite policy and receives no native segmentation API. The production
memory, local and S3 paths stay entirely in C++. Store callbacks receive the
Arrow table in the established naive-UTC Python timestamp form, never the
optional user-facing Polars presentation, because Arrow schema metadata is part
of the persisted recording contract. The legacy override registry is translated
at wiring time into explicit native record/replay options — by
``hgraph_persistence.compat``, registered through core's
``register_record_replay_wiring_adapter`` seam when the storage surface loads
(RFC 0025 checkpoint 5: core wiring imports no adaptor modules).

A partitioned recording of a dictionary containing scalar bundle fields or
nested dictionary entries keeps explicit field withdrawals. Only a segment
with such a withdrawal has an additional Arrow list-of-int32 column. Its
name is given in schema metadata under
``hgraph.recording.withdrawals.v1.column``. The row's ordinary partition
columns identify its key. Each field path in its list is encoded as a length
followed by that many bundle field indexes. A zero length withdraws the
partition's leaf itself. Other rows have a null marker. An earlier file
without the metadata retains its existing sparse interpretation. Earlier
readers can open new files and read the projected values; apply explicit
withdrawals with a reader that supports this metadata.

An intermediate dictionary key can remain present when its dictionary is
empty or has been withdrawn. To record those events in a partitioned frame,
pass ``track_validity=True`` to ``record`` (C++ ``arg<"track_validity">(true)``).
The default is false. Omitting the option keeps the existing table schema and
replay behavior. Removal tracking is independent. For example, withdrawing
a populated price dictionary leaves the previously recorded price with
removals omitted, while a tracked removal of its last amount leaves an empty
price dictionary in Tick mode.

The opt-in profile adds a nullable boolean column for each intermediate
dictionary level. The metadata key
``hgraph.recording.dictionary_validity.v1.level.N`` names the column for
one-based level N. A row with a validity operation carries the graph time,
as-of time when tracked, and keys up to the affected owner. False withdraws
the owner while retaining its key; true establishes a valid empty owner.
Other rows have null in that column. A price withdrawal appears once at its
own time, including when the sibling also changes. A second clear of an
already invalid price records no new price row. Replaying an opted-in file
requires a reader that supports the profile. The current reader also accepts
older files. The leaf-field withdrawal column described above is independent.

RFC 0019 completes this backend with per-record column projection,
Tick/Sample/Snap recording, keyed frame expansion, and optional native
segmentation. Tests (relocated with the extraction, RFC 0025 checkpoint 4):
``extensions/persistence/tests/test_record_replay_frame.cpp``,
``extensions/persistence/tests/test_record_replay_partitioned.cpp``,
``extensions/persistence/python/tests/test_native_table_recording.py``, and
``extensions/persistence/python/tests/test_python_frame_store.py``.

Step 5 — landed (first pass)
----------------------------

``stdlib::component<G>(w, "id", inputs...)`` (``lib/std/component.h``) —
Python's ``@component`` as a wiring function. ``G`` is an ordinary graph
struct; the component consults the ambient ``record_replay::scope`` and
wraps per its mode:

- **Record** — every input and the output (``__out__``) is recorded through
  the name-resolved ``record`` (whatever implementation the effective
  backend selects).
- **Replay** — inputs are REPLACED by their recordings (Python parity: the
  live wiring stays but the recorded values win).
- **ReplayOutput** — the output is replaced by its recording.
- **Recover** — each input routes through a component-owned *recovering
  pass-through* that publishes the last recorded value at or before the
  start time from its own ``start`` (the P7 seed — Python's
  ``merge(ts, replay_const(...))`` fused into one node; **no graph-level
  seed state** — only recovering components pay, per Howard's review);
  live ticks override thereafter, and so does a clear of what the live
  input published: the pass-through uses ``forward_delta``, so the body sees
  the same withdrawal as without Recover. A part of the input that has not
  ticked keeps its recorded value. ``Recover | Record`` continues
  recording; ``Recover`` combined with **Replay**, **ReplayOutput** or
  **Compare** is rejected.
- **Compare** — inputs are replaced by their recordings, the output is
  recomputed, and per-tick equality against the recorded ``__out__`` lands
  in the store — the backtesting regression check (see *The Compare sink*).
- **None** — a plain ``wire<G>``; no wrapping.

Input keys are the graph's ``NamedPort`` names (``arg_<I>`` for plain
``Port`` params — name your component inputs); the fq id chains through
**nested components** via the mode scope (``outer.inner.__out__``),
replacing Python's trait copy-down at the wiring level (runtime graph
traits still serve nodes inside compiled sub-graphs). A recordable id is
required under an active mode (throws otherwise); the consulted
(mode, id) manifests structurally in the wiring, honouring the P3
intern-identity ruling.

Deferred from step 5: scalar compose params on component graphs. Tests:
``tests/cpp/test_component.cpp``.

In-memory record/replay — sparse vs dense (2026-07-18)
------------------------------------------------------

Every in-memory record/replay OPERATOR backend lives in one file,
``lib/std/operators/impl/record_replay_memory_impl.h`` (the sibling of the frame
backend ``record_replay_frame_impl.h``). ``record`` has **two** backends selected
by the record/replay *backend* (``RecordReplayConfig::backend``); ``replay`` is a
**single** operator serving both:

- **``record`` under ``"memory"``** (default) → ``stdlib::sparse_record_impl``:
  **sparse, absolute-time**. Recordings are a ``List`` of
  ``(evaluation_time, delta)`` tuples under ``:memory:<fq_recordable_id>.<key>``;
  they append across runs and tolerate **arbitrary cross-cycle gaps** (real-time
  scheduler alarms, ``@component`` persistence, RECOVER seeding). A bare
  ``record(ts)`` defaults ``key="out"`` and ``recordable_id="nodes.record"`` so
  it round-trips with ``get_recorded_value()`` (which reads
  ``:memory:nodes.record.out`` by default). This is the upstream
  ``_record_replay_in_memory`` semantics.
  An owned dictionary can retain a key after its scalar, bundle, set, dictionary
  or list child is cleared as a whole. On the
  first such observation the memory backend extends its typed rows with an
  additional key set. Earlier rows retain their original observations. In
  Python the timestamped pairs expose ``{key: INVALID_CHILD}`` for this state,
  ``{key: REMOVE}`` for erasure and ``{key: Null}`` for a published null.
  If a field in a still-valid bundle or nested dictionary is withdrawn,
  a fourth column records its typed path through the observed delta. The
  accessor exposes ``INVALID_CHILD`` at that field. Reading, editing or
  replaying the row preserves the other fields. Older rows have no path
  column and replay the observations they originally recorded.
- **``record`` under ``"testing"``** → ``stdlib::dense_record_impl``:
  **dense, cycle-aligned**. Recordings are a plain-key ``List`` indexed by
  evaluation cycle (``MIN_ST + i*MIN_TD``; a hole = no tick that cycle), read
  back with ``get_recorded_values`` / ``Run.recorded``. This is the graph
  **testing harness** recorder. The raw stateless
  wiring bridge (``_hgraph.Wiring()`` / ``PyWiring``) defaults its GlobalState to
  this model — it *is* the dense harness; a state-seeded wiring inherits its
  GlobalState's model, so real runs (``evaluate_graph`` / ``run_graph``) and
  components stay sparse.
- **``replay`` (one backend)** → ``stdlib::replay_impl``, active under **both**
  in-memory backends. Replay is not
  split by the record backend — it just replays what was recorded, keyed on the
  presence of a ``recordable_id``: a bare ``replay(key)`` reads the seeded /
  recorded **plain-key** cycle-aligned buffer (``set_replay_values`` /
  ``Run.set_replay`` always seed this layout); an explicit ``recordable_id``
  (component ReplayOutput / Replay / Compare) reads the **sparse absolute-time**
  ``:memory:<fq_recordable_id>.<key>`` recording, replaying each delta at its
  recorded time. The empty-vs-present ``recordable_id`` fully disambiguates, so
  the two paths share one impl with no resolution ambiguity.

The cycle-aligned **buffer-format helpers** (``make_sparse_buffer``,
``dense_entry_delta``, …) both backends and the harness share live in
``lib/testing/record_replay_buffer.h``; the harness **seed/read API**
(``set_replay_values`` / ``get_recorded_values``) is
``lib/testing/record_replay.h``. The layering is
one-directional (``record_replay_buffer.h`` ← ``record_replay_memory_impl.h`` ←
``record_replay.h``): an operator impl and the testing harness depend on a common
base, not on each other.

Prior to this split both in-memory ``record`` backends gated on ``IN_MEMORY`` and
were distinguished only by a ``recordable_id`` argument, and there were two
separate replays — a code smell (a bare ``record(ts)`` in a real-time run wrongly
selected the dense recorder and rejected the large cross-cycle gap). The backend
split + single replay make the choice explicit and close the two upstream
wall-clock scheduler tests (``ported/_runtime/test_scheduler.py``). Tests:
``tests/cpp/test_record_replay.cpp``, ``test_erased_wiring.cpp``,
``python/tests/test_bridge.py``.

The Compare sink (landed)
-------------------------

The Q-compare ruling realised, re-based on the RFC 0025 core-neutral
summary at checkpoint 2.  ``compare(lhs, rhs, recordable_id="")`` under
the ``"testing"`` backend is a sink recording per-tick equality
(erased ``ValueView::equals``) into a bitemporal ``Bool`` frame via the
``FrameRecorder``, written through the **registered frame store** (P6) at
stop under ``fq.__compare__``; the memory backend's ``memory_compare``
keeps the interactive contract (a mismatch fails the run).  The frame
backend's compare is the extension's own overload, registered with it.
Every core compare guard names exactly the backend ids it serves —
selection is open, so an unrecognised or extension-owned identifier
produces the no-match wiring error (or the extension's own overload),
never a silent fall-through into a frame compare.  Activation with a
one-sided value IS a mismatch (one series produced where the other did
not) and is recorded as a failure — never skipped.

**Both implementations publish the same neutral
``ComparisonSummary{compared, mismatches}``** under a private core-owned
``GlobalState`` key (``publish_comparison_summary``): the frame compare at
stop alongside its detailed rows, the memory compare per tick with its
counters resolved at start (published before the failing throw, so a
shared-GlobalState caller sees the mismatching tick).  On every backend
``recordable_id`` defaults to empty, so ``compare(lhs, rhs)`` takes the
enclosing recordable id, as in released hgraph; with neither an id nor a
recordable trait it fails at start (ruling 2026-09-24, #818 item 5.4; the
memory compare's former throw-only mode for that case is gone).  The memory compare
also publishes ``0/0`` at START: a rerun over the same ``GlobalState``
that receives no ticks reports an empty run — matching the frame
compare's empty stop — never the previous run's counts.
``record_replay::comparison_summary(state, fq_key)`` is the **total,
Arrow-free query**: ``optional<ComparisonSummary>``, ``nullopt`` when
nothing was published (the Python binding keeps its raise-on-absent
contract).  Detailed comparison rows stay wherever the implementation
keeps them.

P1 — const-evaluable operators (landed)
---------------------------------------

The const_fn ruling realised without a node-class port: an operator impl
may declare ``static Value const_eval(const TSValueTypeMetaData
*resolved_output, OperatorCallContext)`` — detected at registration like
``requires_`` and stored as the overload's **const kernel**.
``OperatorRegistry::evaluate_const(name, args, expected_output)`` resolves
the overload exactly as ``wire`` does (normalisation, defaults,
``requires_`` gates, expected-output unification) and invokes the kernel
directly — Python's dual-mode ``@const_fn`` eager call. The wired form is
the same impl's ordinary ``eval``. Registered const-evaluables:
``replay_const(key, recordable_id, tm=MAX_DT)`` (DATA_FRAME-gated; the
eager call REQUIRES an explicit ``recordable_id`` — no graph traits exist
outside a graph; the wired form resolves through traits and cuts at the
start time) and ``from_table_const(value: Frame)`` (the frame's last row
at the resolved output schema). Tests: ``tests/cpp/test_const_eval.cpp``.

Rulings (Howard, 2026-07-04)
----------------------------

1. **Q-const_fn — ruled: not ported.** ``const_fn`` does not exist in C++;
   const-evaluable operator registration (P1) is the design.
2. **Q-model — ruled: P2 approved.** The record/replay model is explicit
   wiring-time configuration; Python's imperative setters become bridge
   shims. Changing the model mid-wiring is deliberately unsupported.
3. **Q-modes — ruled: P3 approved.** The mode scope rides the wiring-scope
   machinery and is folded into intern identity.
4. **Q-table-surface — ruled: P4 approved.** User-visible ``to_table``
   stays; backends drive the serializer ops / Arrow builders directly.
5. **Q-arrow-dep — ruled:** Arrow is a **formal dependency** and the table
   is a **first-class type abstracted behind ``Frame``**, with the flexible
   schema semantics recorded in P4: schema-less ``Frame`` is legal; an input
   schema is a *minimum* (at-least-these-columns); an output schema is
   *exact*.
6. **Q-compare — ruled:** results flow through a **registered, type-erased
   content store** (P6), shared with related record/replay code.
7. **Q-recover — ruled: most efficient approach.** Python's merge-based
   seeding was expedience ("kept simple because I wanted something I was
   reasonably sure would work"); C++ recovery seeds outputs/recordable state
   directly at start (P7).

Step 6 — the TABLE parity surface (design, 2026-07-11)
------------------------------------------------------

The user-visible ``to_table`` promised by P4 ("a ``TS`` of row values")
lands as the **tuple-row protocol**, replacing the step-3 first-pass
``to_table -> TS<Frame>`` shape (that emission path stays as the
record/replay backend's fused Arrow route; the frame round-trip remains
reachable through ``TS[Frame[...]]`` payloads below). Python-parity rules:

- **Row layout** (synthesised once per resolved input TS schema + configured
  bitemporal names, the serializer-ops pattern; since RFC 0025 checkpoint 3
  the layout/traversal seam is the SUPPORTED public header
  ``lib/std/operators/table_rows.h`` — the seam a durable-backend extension
  consumes — with ``impl/table_impl.h`` keeping only the operator
  implementations over it):
  ``[date_key, as_of_key, {removed, *key-cols}(per TSD level), *value-cols]``.
  Value columns are the ``TableConverter`` flattening (bundles dotted).
  Partition-key columns follow Python's naming: level *N* of a TSD
  contributes ``__key_N_removed__`` plus ``__key_N__`` (atomic key),
  ``__key_N_<i>__`` (tuple key, per index) or ``__key_N_<field>__``
  (compound key, dotted for nesting).
- **Row value** = a fixed **Tuple** value over the layout's leaf schemas.
  A time-series type with no partition keys and no multi-row payload emits
  ``TS<tuple[...]>`` — one row per tick. Partitioned (any TSD level) or
  multi-row (``Frame``-valued ``TS``) types emit ``TS<tuple[tuple[...], ...]>``
  (the variadic-tuple/List value). The output schema is computed at wiring
  by the ``to_table`` compose (the window-operator precedent).
- **Nullable cells are tuple field validity.** Upstream writes ``None`` into
  unmodified/absent cells; here an unset tuple field IS that ``None`` (the
  established field-validity concept; ``to_python`` already reads holes back
  as ``None``). The value layer's sequence-fill (``Tuple``-from-python)
  learns the reverse rule: a ``None`` element marks the field UNSET rather
  than erroring. No new value kind, no ``Any`` boxes on the hot path.
- **Modes** (``ToTableMode`` — a first-class C++ enum ``Tick=1, Sample=2,
  Snap=3`` mirroring Python's ``auto()`` values; the operator takes it as a
  ``TS`` input defaulting to ``Tick``): *Tick* writes modified leaves only
  (unmodified cells stay unset); *Sample* writes the full current value for
  every modified/removed partition entry; *Snap* writes full values for all
  current entries and no removals. Removal rows set the level's removed flag
  ``True`` and leave deeper key/value cells unset.
- **``from_table``** reverses: each row applies as this tick's delta at the
  resolved output (last-write-wins per tick for whole-value ``TS``; removed
  flags map to key removal on TSD outputs).
- **``table_schema``** is a native const-evaluable operator (RFC 0042):
  ``table_schema(tp) -> TS[TableSchema]``, a compose over
  ``ts_table_layout`` that wires a constant, with a ``const_eval`` kernel
  answering ``table_schema(tp).value`` (under a default configuration
  outside any ``GlobalState``). ``hgraph::TableSchema`` is a native bundle
  with released hgraph's fields; ``tp`` and ``types`` are type values, so
  ``types`` holds each column's Python class. Python's ``TableSchema`` is the
  face of that schema, bound by name (``namespace="hgraph"``);
  ``make_table_schema`` builds the same type. ``TableSchema.arrow_types`` /
  ``table_column_type_name`` name each column's type in the Arrow
  vocabulary of the frame the schema describes: Arrow's name where Arrow has
  a type of its own for the leaf, the hgraph name where it does not
  (``zone_id``, ``instant_range``), ``list<element>`` for a sequence.
- **``Frame``-valued ``TS``** payloads are multi-row: ``to_table`` explodes
  the tick's frame into one row per frame row (shared bitemporal cells);
  ``from_table`` rebuilds the frame. A frame with no rows is an empty tuple
  of rows; under a ``TSD``, ``to_table`` raises, because no row can say that a
  key's frame is empty. ``record`` does not write a frame with no rows, alone
  or under a key. The recording holds no trace of it, so **a replay keeps the
  rows before it**. ``record`` logs one warning for each recording, at the
  first such frame, with the recording's name and the time. An extension built
  before 0.9.38 cannot do that, and used to drop every row it held at such a
  frame; for it the core leaves the frame out and logs the warning itself, once
  for each such tick. A ``Frame`` that holds no table is an error in all of them.
  A ``TSD`` inside a ``TSB`` has no table form, because each key needs a row of
  its own, so ``table_schema`` and ``to_table`` refuse it at wiring. The typed
  wiring marker
  ``Frame[Schema]`` maps to an interned typed frame meta
  (``TypeRegistry::frame(bundle)`` — the ``series(element)`` pattern:
  shared storage plan + ops, distinct meta carrying the column schema).
- **Data-frame convenience operators** (Python's
  ``to_data_frame``/``from_data_frame``/``group_by``): the same layout
  machinery with a plain ``date`` column and no ``as_of``;
  ``to_data_frame`` emits one-tick frames, ``from_data_frame`` replays a
  frame VALUE by its date column (TSD forms take ``key_col``). These ride
  the tuple-row/frame codecs — no third serialisation path.
- **Building a frame from columns**: ``combine[TS[Frame[Row]]](...)`` takes one
  tuple or series for each column. The longest valid column sets the number of
  rows; a shorter or unset one is padded with null, so columns that tick apart
  lose no row.

The TS-level walkers live with the operator impls (the ``json_ts_detail``
precedent): layout synthesis + row emission in ``lib/std/operators/impl``
(interned per (ts-schema, date-key, as-of-key); cleared on registry reset
per the plan-registries rule); the value-level ``TableConverter`` is
unchanged underneath.

.. _durable-window-records:

Durable window events (RFC 0007)
--------------------------------

A recording has two kinds of time. The row's evaluation time determines
when replay publishes. A sample's arrival time identifies the observation
in a removal or replacement. For example, the departure of 7 at offset 3 µs
can carry the sample ``7@0``. An explicit clear of the resulting empty window
is a separate observable publication.

* ``to_json(window, delta=True)`` writes an object with
  ``"$hgraph.window": 1`` and ``"event"``. The event uses the time-series
  delta schema. A nested window is encoded as part of its parent's event.
  If a root bundle already has a field with the marker name, the writer and
  reader append ``$`` to the marker until the name is free. The enclosing
  log owns the evaluation time. The JSON event owns the times of removed
  or replaced samples.
* The data-frame recorder writes ``hgraph.window_delta.version=1`` in the
  Arrow schema metadata of window-bearing frames, including each segment.
  A window cell is an Arrow struct with ``cleared``, ``added``, ``removed``
  and nullable ``replacement``. A null replacement denotes an incremental
  event. An empty replacement list installs an empty history. Each member
  of ``removed`` or ``replacement`` contains a typed ``value`` and ``time``.
  Window elements use the table codec's supported Arrow scalar, list,
  variadic tuple and compound-scalar representations. An element without a
  registered physical representation raises an unsupported-type error.
* A historical untagged root-window Arrow value is an arrival. The JSON
  reader accepts historical held arrays as snapshots, stamping their
  elements with the row time since the old array stored only values. A
  bare JSON scalar is an arrival. The reader also accepts historical
  positional list patches with scalar arrivals or structured window deltas
  nested inside a modified position. Historical arrivals prune at the next
  recorded arrival, and gaps remain silent. In untagged window JSON an
  array always has its historical snapshot meaning. A versioned addition
  can unambiguously carry a list-valued element. In bare object input the
  numeric marker paired with an ``event`` member selects the recording
  envelope. Store a literal map with both names inside the versioned
  ``added`` list. Historical held arrays containing such a map remain
  readable.

A sparse replay starting on a departure folds earlier rows into private
state. Only visible rows publish. When component recovery seeds a quiet
window input, it publishes the saved history through the restart time as
one timestamped replacement. With a simultaneous live edit, it restores
the earlier history silently and applies the live edit once.

Deploy readers before enabling the new writers. A reader rejects an unknown
recording version. Whole-value JSON (``delta=False``) still represents the
currently held values. Use delta recording to preserve a departure, clear
or original sample time across runs.

Step 7 — native segmented recordings
------------------------------------

``record`` normally retains one run in Arrow builders and writes one immutable
frame at ``stop``. The extension's native memory, local-filesystem, and S3
stores additionally honour the wiring-time ``flush_rows`` and
``flush_interval`` thresholds. A
flush happens only after the current evaluation tick has been emitted, so the
rows of one frame-valued tick are never split between segments.

A segmented recording uses an immutable base-key marker, independently valid
frames at ``<key>.0``, ``<key>.1``, and so on, and a ``<key>.complete``
manifest after a successful stop. Replay needs neither enumeration nor the
manifest: it loads one segment, releases it after its last time group, and
then probes the next number. An interrupted run therefore replays every fully
published segment and nothing torn. A writer refuses either a claimed base key
or a pre-existing ``.0`` legacy/segment key.

Segmentation is intentionally not part of ``FrameStoreOps``. The extension
identifies its own immutable native stores without changing that public
ops-table ABI, which stays core-facing.
Python and other custom frame stores remain the compatibility seam promised by
RFC 0019: one complete ``store``/``load``/``has`` frame operation per run,
even when the call supplied flush thresholds.

Step 8 — public table type operations
-------------------------------------

``types/table_type_ops.h`` contains the installed extension contract:
``TableLayout``, ``TableRowSink``, ``TableRowSource``, recording projection
types, and the passive ``TableTypeOps`` table. An extension may register a
static, complete ``describe``/``emit``/``apply`` table for an exact resolved
time-series schema before wiring. The registry selects it while building the
interned layout; evaluation performs no lookup and holds no strategy-specific
container.

Exact child strategies compose beneath built-in ``TSB`` and ``TSD`` layouts.
The builder interns the child's own plan, projects its columns into the parent,
and records that projection in the parent plan. A dedicated boolean column
records whether the child emitted a row; presence is not inferred from payload
nullability, so strategies with no value columns and valid all-null rows retain
their update semantics. Emission and application then delegate through the
child's selected operations without another registry lookup. An embedded
strategy must describe and emit a single row; combining a multi-row child with
sibling structural fields has no unambiguous row product and is rejected while
the layout is built.

Direct tuple-row application and persisted Arrow replay both adapt their
input to ``TableRowSource`` and call the selected ``apply`` function. This is
the important inverse guarantee: an extension does not acquire a separate
stored-replay implementation. Default and moved-from-style states use a
canonical table whose three function pointers are non-null and fail with a
diagnostic when invoked. Registry reset clears schema-addressed overrides and
cached layouts because their metadata addresses are no longer valid.

The installed-SDK consumer includes this header and checks the passive,
non-polymorphic contract. Native tests register a custom scalar time-series
strategy and exercise both direct ``to_table``/``from_table`` and
record/store/replay paths.
