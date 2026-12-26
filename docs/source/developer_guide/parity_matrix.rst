Python parity matrix
====================

The Python-to-C++ inventory (roadmap Priority 3's first deliverable): what the
Python ``hgraph`` surface (the ``release/0.5`` reference tree) offers, what the
C++ runtime provides today, and precisely what is missing — so "done" for the
Python bridge is measurable rather than discovered.

**Snapshot: 2026-07-21.** Regenerate the operator section by scanning
``release/0.5:hgraph/_operators/*.py`` for public ``def`` names and comparing
against ``lib/std``'s ``Operator<"name">`` markers and ``register_*``
call sites (three states below). Update this page in the same change as any
operator addition — a stale matrix is a doc/code-divergence bug.

Operator states:

- **Registered** — resolvable by NAME through ``OperatorRegistry`` (the
  Python-bridge contract, proven template-free by
  ``tests/cpp/test_erased_wiring.cpp``). Reachable from Python on day one.
- *Declared-only* — an ``Operator<"name">`` marker exists in the catalogue but
  no implementation is registered. Invisible to name resolution (exactly the
  gap class the erased-wiring suite caught for ``record``/``replay``).
- **Missing** — no C++ counterpart at all.

Parity acceptance rule
----------------------

A feature exposed through the Python package is complete only when it has an
equivalent public C++ wiring surface and native C++ behavioural tests covering
the same contracts.  The Python bridge may adapt Python syntax and values, but
must delegate runtime behaviour to the C++ implementation wherever the value
has a native representation.  A Python-only implementation is therefore a
compatibility stopgap, not parity.  Bridge-specific behaviour with no C++
meaning (for example dispatch over arbitrary Python object classes) must be
identified explicitly and must not become runtime infrastructure.

Accepted deviations (decision list, 2026-09-09)
-----------------------------------------------

The differential parity campaign (``tools/parity``) reported 47 outstanding
discrepancies against released hgraph 0.5.41. Each was decided individually on
issue #810 as *accept*, *fix* or *discuss*. The thirty-three accepted here are
permanent: released behaviour this runtime deliberately does not reproduce.
Thirteen came from #810; ``if_`` over an already-empty TSD joined them on
2026-09-15 under the same no-change ruling as ``index_of``, and issue #819's
two residual renderings on the same day; the mixed-numeric ordering comparison
joined on 2026-09-16, ruled out of the #818 call-shape review rather than
reported by the campaign, which cannot draw the shape at all. The bundle field
re-pointed at the same ``map_`` reference adds another application of the
no-change-means-no-tick ruling, as described below. The key-set reader tick
joined on 2026-09-24, from the parity triage that derived the runtime
specification's operator contracts (``runtime_spec/operators.md``), and the
unordered text of a map and the first empty set-operator result the same
day, by the owner's rulings, as did ``compare`` outside a component (#818
item 5.4). ``unpartition``'s removal of a removed partition's keys joined on
2026-09-26 by the owner's ruling, when PR #1651 introduced it (runtime spec
OP-12).
What a context's ``__exit__`` receives from a failed node joined on
2026-12-22 (issue #2331).
The first result of a TSS and a later scalar joined with the fix of
issue #2350.
What a format string refuses joined with the fix of issue #2291.
``rekey`` and unique ``flip`` with swapped or shifted targets joined
with the fix of issue #2345.
The end of a daily window that crosses midnight joined with the fix of issue
#2296, and lists that declare different bundle types and the range of a
combined duration with the fix of issue #2585. The ``switch_`` key
that loses its value joined on 2026-12-22, from the owner's answer on
hgl_spec#548.
Every one of them is either bounded in
``tools/parity/known_divergences.json``, so the campaign exercises it and stops
reporting it, or recorded below as out of the corpus's reach.

Nothing on this list is a gap to be closed later. Items decided *fix* are
tracked as issues #811 to #824 and are not listed here; items decided *discuss*
remain open on #810 and are likewise not listed.

**A fingerprint pins a recipe, not a behaviour.** Two of the entries below
were re-reported by the generator the moment its inputs moved -- ``lshift_``
on issue #862, ``index_of`` on #917 -- because the reduced recipe hashes
differently, so the pin no longer matched the deviation it was accepted for.
An accepted deviation a generator can reach by a second route needs a
``family`` and a ``relation``, which state the deviation instead of one
example of it; the fingerprint list is for a deviation genuinely confined to
one recipe.

Pinned by a corpus recipe, bounded by a family or a fingerprint
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 26 37 37

   * - Case
     - Released hgraph 0.5.41
     - This runtime
   * - ``lshift_`` with a shift count wider than the machine word **and a
       non-zero operand** (family ``lshift-wider-than-word``)
     - Shifts a Python unbounded integer: ``1 << 70`` yields
       ``1180591620717411303424``
     - Raises. Emulating unbounded width would carry Python integer semantics
       into the value layer. ``0 << 70`` is ``0`` on both sides, and every
       ``rshift_`` now agrees: a right shift past the width is always
       representable as ``0``, or ``-1`` where the sign bit fills an
       arithmetic shift. The ``unbounded-integer-width`` relation admits the
       difference only when the REFERENCE'S answer falls outside the word, so
       an in-range trace against a candidate crash stays reportable
   * - ``ln`` of a non-positive argument (family ``ieee-log-domain``)
     - Raises
     - Yields the IEEE results ``-inf`` and ``nan``, the C++ numeric contract
       (runtime spec OP-10). The ``ieee-log-domain`` relation admits the
       difference only when every published value is the IEEE logarithm of
       its input and some input is not positive
   * - ``str_`` of an **empty** TSS
     - ``set()``
     - ``{}``. The neighbouring ``str_`` renderings of a bool and a TSD are
       **not** accepted and are fixed under issue #819
   * - Three-input ``intersection`` / ``symmetric_difference`` (family
       ``n-ary-set-fold``)
     - Fails at wiring over sets: no set zero exists for the fold. Over
       dictionaries, symmetric difference folds through ``nothing`` and never
       publishes
     - Evaluates the fold (runtime spec OP-7). A superset, so no released
       program changes meaning. The ``n-ary-set-fold`` relation checks the
       candidate's final members against the fold of the recipe's inputs
   * - The first admitted result of ``^`` or ``|`` over dictionaries, when it
       is empty (family ``first-empty-set-result``)
     - Publishes nothing: both are built on ``map_``, which never publishes an
       empty dictionary. A three-operand symmetric difference whose first two
       operands cancel therefore never publishes at all
     - Publishes the empty dictionary, validating the output, as
       ``intersection`` and ``difference`` do in both runtimes and every set
       operator over a TSS does (runtime spec OP-5, owner ruling 2026-09-24).
       The relation admits only the candidate's first tick holding exactly
       the empty dictionary at an admitted cycle
   * - ``str_`` of a map (or a set) whose members were inserted in a
       different order (family ``unordered-member-text``)
     - Writes a dictionary's members in insertion order
     - Writes storage order, which reuses a removed key's slot. Owner ruling
       2026-09-24: a map is an unordered map with no ordering guarantee, so
       the member order of its text is unspecified (runtime spec OP-9,
       VAL-8). The ``unordered-member-text`` relation admits only renderings
       that spell the same literal value containing a map or a set
   * - A TSD's key set read by ``is_empty`` before the dictionary has ticked
       (family ``key-set-reader-tick``)
     - The read makes the key set tick: ``is_empty`` creates a child output
       owned by the set, and initialising it marks the set modified. The
       aggregates of the key set then publish the empty-set answers
       (``len_`` 0, ``sum_`` 0, ``mean`` NaN, ``min_``/``max_`` their default)
     - A reader never changes its producer (runtime spec OP-3, NOD-21,
       TS-21), so the never-ticked key set stays invalid and its aggregates
       publish nothing. The ``key-set-reader-tick`` relation admits only
       reference-only fields holding exactly those empty-set answers, at a
       tick where the dictionary has no key
   * - ``unpartition`` when a whole partition is removed (family
       ``unpartition-removes-partition-keys``)
     - Keeps the removed partition's flattened keys. Each holds a reference
       that designates nothing from the next cycle, so a consumer bound
       through it unbinds without a tick; a nested dictionary child reports
       its elements removed rather than its key
     - Removes every key the partition owned, in the same cycle (runtime spec
       OP-12, owner ruling 2026-09-26). The
       ``unpartition-removes-partition-keys`` relation replays the recipe's
       ownership and admits only ticks where a partition is removed, each
       differing from the reference by exactly the removal of that
       partition's live keys; every other tick agrees
   * - ``index_of`` answering the same index twice in a row -- a repeated
       miss or a repeated hit (family ``tsl-index-of-no-retick``)
     - Re-emits the index
     - Elides the unchanged value (no-change ruling, below)
   * - ``if_`` over a TSD whose off branch unbinds while the dictionary is
       already empty (family ``if-branch-empty-delta-no-retick``)
     - Publishes an empty delta: an unbound container reference reads as an
       empty **valid** dictionary
     - Publishes nothing -- the delta nets to no change, and an unbound
       reference is invalid here. Withdrawal of a non-empty dictionary must
       report its previously visible removals and is outside this acceptance,
       as is the scalar ``if_`` spelling.
       The ``empty-delta-elision`` relation replays source and output
       membership: removing the final key leaves empty state, even though
       the removal delta is not empty. It admits only an empty delta on
       withdrawal after that state was published. Lost entry writes,
       removals and live invalid-valued keys remain reportable
   * - Nested ``convert[TSD]`` with an identical key tick and no value tick
       (family ``nested-convert-key-only-no-retick``; owner decision 2026-10-10)
     - Republishes an equal nested reference, including when its inner
       dictionary contains a live key whose scalar value is still invalid
     - Preserves the same keys, validity and reference designation without
       another tick (TS-16). The bounded relation checks raw key/value inputs
       and the exact nested payload. Initial publication, value arrival,
       changed keys and explicit equal value writes still tick

These last two apply the **no-change-means-no-tick ruling** (2026-07-17, see
:doc:`roadmap`), already accepted for ``mesh_`` over an initially empty key
set. A ``switch_`` branch whose output dictionary looked empty was once listed
beside it; that entry is gone, because the dictionary was not empty -- it had
gained a key whose value had not arrived, so an empty DELTA was being read as
an empty DICTIONARY and the ruling never applied. Note that three temporal operators sit on the *wrong* side of that ruling
and were decided **fix**, not accept, precisely because they re-emit where the
reference elides: see issue #822.

Recorded but outside the corpus
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

These need call shapes the recipe templates cannot express, or produce values
that are not comparable across the boundary, so they are documented rather than
fingerprinted.

- **A bundle field re-pointed at the reference it already holds, when that
  field is a ``map_`` result.** Two ``switch_`` branches (or two
  ``if_then_else`` inputs) that both pass the same ``map_`` output through as
  one field of a composed bundle re-point that field at the same reference on
  a flip. Released hgraph re-reports the whole unchanged dictionary, because
  its ``map_`` output is reference-valued and a consumer re-binds it element
  by element. This runtime treats the re-point as no change and ticks only the
  fields whose series changed, under the no-change-means-no-tick ruling (see
  :doc:`roadmap`). Both sides agree for a field backed by any other output,
  and they agree again on the field's next real tick. ``if_then_else`` already
  behaved this way. ``switch_`` / ``dispatch_`` joined it when their branches
  started publishing the references they pass through (:doc:`nested_graphs`,
  "``switch_`` output modes"), which fixed the far more common scalar case, where
  a consumer re-pointed back to the upstream field re-ticked a stale value.
  Pinned by ``python/tests/ported/_wiring/test_tsd_wiring.py::test_tsd_in_bundle_ref``.
- **``compare`` outside any component, and its ``recordable_id``
  keyword.** ``compare(lhs, rhs)`` wires on every backend and takes the
  enclosing component's recordable id, as in released hgraph. With neither
  an id nor a recordable trait, released hgraph wires and fails at stop
  (``Trait recordable_id not found``); this runtime fails at start (``no
  recordable id provided``), one phase earlier, before any tick is compared.
  ``compare(lhs, rhs, recordable_id="x")`` is a documented superset that
  released hgraph rejects at wiring. Ruling 2026-09-24 (issue #818 item 5.4,
  option A of the question in PR #1635); pinned by ``tests/cpp/test_component.cpp``,
  "compare: recordable_id defaults to the enclosing recordable id".
- **What a context's ``__exit__`` receives when the node inside it fails, and
  what its return value does.** Here ``__exit__`` receives the exception
  whether or not ``exception_time_series`` captures it, so a context that
  commits on ``None`` never commits failed work. Released hgraph 0.5.42
  captures inside the contexts, so with capture they see ``None``. A true
  return does not suppress the error here: the run fails, or the captured
  error publishes. In 0.5.42 it suppresses an uncaptured error and the node
  publishes nothing. Ruling 2026-12-22 (issue #2331); pinned by
  ``python/tests/test_context_exit.py``.
- **``TSS + scalar`` and ``TSS - scalar`` when the scalar first ticks after the
  set.** Released hgraph reads only the set's delta, so the members the set
  already holds never reach the result: ``{1, 2} + 3`` publishes ``{3}`` and
  ``{1, 2} - 3`` publishes nothing. This runtime starts the first result from
  the whole set, so it does not depend on which input ticked first (issue
  #2350). Losing the members is a defect of the released version; the
  operator's ruling, 2026-12-22. Later cycles agree: a member an earlier scalar
  added stays until the set removes it. Pinned by ``test_tss_scalar_arriving_after_the_set`` in
  ``python/tests/ported/_operators/test_tss_operators.py``.
- **``rekey`` and unique ``flip`` when targets swap or shift in one cycle.**
  Released hgraph removes each old target just before it writes the new one,
  source by source, so it can remove an entry that an earlier source has just
  written: ``{a: 1, b: 2}`` with keys going from ``{a: x, b: y}`` to
  ``{a: y, b: x}`` leaves ``{x: 2}``. This runtime settles every old target
  first and publishes ``{x: 2, y: 1}`` (issue #2345). Losing a live entry is a
  defect of the released version. The generator keeps ``rekey`` targets
  constant and ``flip`` values disjoint, so no campaign reaches it. Pinned by
  ``test_rekey_swap_and_shift_keep_every_live_entry`` and
  ``test_flip_swap_and_shift_keep_every_live_entry`` in
  ``python/tests/ported/_operators/test_tsd_operators.py``. Released ``rekey``
  also removes a live entry when a source that has left ``ts`` changes or loses
  its mapping after another source took its target; this runtime leaves that
  entry alone (issue #2460). Pinned by
  ``test_rekey_mapping_of_an_absent_source_keeps_the_new_owner`` in the same
  file.
- **``setattr_`` with an attribute the schema does not declare.** Released
  hgraph succeeds and leaves the value unchanged; this runtime raises a
  ``WiringError``. Rejecting a write to an undeclared field is the better
  contract. (Writing to a *frozen* CompoundScalar is a separate question, still
  open on #810.)
- **``str_`` of a ``TS[JSON]``.** The released package has no rendering for the
  JSON handle and emits a raw object repr including a memory address; this
  runtime emits the JSON text.
- **A date, datetime, time or timedelta INSIDE a container.** Released hgraph
  is literally ``str(python_value)``, so a container reaches Python's ``repr``
  and writes the constructor call: ``{'a': datetime.date(2020, 1, 1)}``,
  ``(datetime.timedelta(seconds=90),)``. This runtime writes the value,
  ``{'a': 2020-01-01}`` and ``(0:01:30,)``. The rest of issue #819's rule --
  ``str()`` at the top level, ``repr()`` inside a container -- is implemented,
  and the two agree everywhere the repr is not a Python constructor: bools,
  floats, quoted strings, tuple brackets and the one-element trailing comma.
  Reproducing ``datetime.date(...)`` would mean emitting Python source from a
  value layer that has no Python objects in it.

  The TOP-LEVEL spelling of all four agrees, and is not part of this
  acceptance. Two of them did not agree until 2026-09-15: libc++ streams a
  ``sys_time<microseconds>`` with six fractional digits always and a
  ``chrono::microseconds`` as its raw count, so ``str_`` answered
  ``2020-01-01 03:04:05.000000`` and ``90000000us`` where released hgraph
  answers ``2020-01-01 03:04:05`` and ``0:01:30``. Both were **fixed**, not
  accepted. Neither was reachable by a recipe before -- the generator drew a
  zero-microsecond datetime rarely and could not express a duration at all --
  which is why they went unreported through the whole #819 campaign; the
  template now carries a ``timedelta`` input type and both spellings are
  pinned in the corpus.
- **``format_`` and ``print_`` of a whole TSD.** Same cause, one level up:
  released hgraph formats the TSD's scalar value, which is a ``frozendict``,
  so the placeholder fills with ``frozendict.frozendict({'a': 1})``. This
  runtime writes ``{'a': 1}``. ``str_`` of the same TSD agrees -- it has its
  own overload on both sides -- so only the format-placeholder spelling
  differs, and only by the name of the reference's dictionary class.
- **What a format string refuses.** ``format_``, ``print_``, ``log_`` and
  ``assert_`` read Python's format strings themselves (``impl/format_string.h``,
  hgraph#2291); released hgraph calls ``str.format``. They refuse, naming the
  field, attribute and index access (``{a.b}``, ``{a[0]}``), a field inside a
  spec, the locale-dependent ``n`` type, and a spec on a type that has no native
  one, including a Python object with its own ``__format__``. A constant format
  is refused at wiring, where released hgraph fails when it ticks. With
  ``__strict__=False`` a missing value prints ``None`` even where its field has a
  spec, where Python raises. ``{!r}`` of a date or time writes the value, as a
  container does above. An ``IntEnum`` is formatted as its name: ``{}`` of member
  ``A`` with value 1 gives ``A`` and ``{:>5}`` pads that text, where Python gives
  the integer ``1`` for both. The integer types (``{:d}``, ``{:x}``) are refused
  at wiring.
- **``eq_`` and ``ne_`` over lists that declare different bundle types.** Lists
  of the same declared type compare their elements as that type, also when an
  element was assembled from an unnamed bundle or one with its fields in another
  order (hgraph#2549). Two lists whose declared element types differ are
  unequal, as two such bundles are.
- **``combine[TS[timedelta]]`` past the range of a duration.** Released hgraph
  holds up to 999,999,999 days; this runtime's durations are 64-bit microseconds
  and end near 106,751,991 days. A component or a sum beyond that raises.
- **The exact end of a daily ``evaluation_time_in_range`` window that crosses
  midnight.** For a window from 22:00 to 02:00, released hgraph answers ``LT``
  at 02:00 exactly, although a window within one day includes its end. This
  runtime includes the end of both: ``EQ`` at 02:00 and ``LT`` from the next
  microsecond. Pinned by ``tests/cpp/test_temporal_operators.cpp``,
  "evaluation_time_in_range includes both ends of a daily window that crosses
  midnight".
- **``json_decode`` of malformed JSON.** Released hgraph silently produces
  nothing; this runtime raises a ``RuntimeError`` naming the parse error.
- **``to_data_frame``.** Released hgraph yields a ``polars.DataFrame``, this
  runtime a pyarrow-backed frame. Both wire and evaluate; the values are not
  comparable across the boundary.
- **``merge`` over two TSLs.** Released hgraph raises a ``WiringError`` from its
  own declared-versus-returned mismatch; this runtime evaluates. An upstream
  defect this runtime does not reproduce.
- **A mixed int/float ordering comparison** (``gt_(TS[float], TS[int])``,
  ``gt_(TS[float], 1)``, and the ``lt_``/``le_``/``ge_`` spellings beside
  them). Released hgraph declares both operands as one ``TIME_SERIES_TYPE``
  and resolves them together, so every mixed spelling fails at wiring there;
  this runtime registers a distinct ``(Int, Float)`` overload and evaluates it.
  A superset, so no released program changes meaning. **Accepted, and the
  reasoning is the rule for the family** (ruling 2026-09-16, issue #818 item
  5.7): the concern would be *auto-casting* -- the wiring layer silently
  coercing one operand to the other's type -- and that is not what happens.
  Overload dispatch selects a kernel declared over the two operand types,
  whose body is ``lhs < rhs`` under the usual arithmetic conversions. Nothing
  is inserted into the graph and no operand is narrowed. ``min_``/``max_``
  over mixed numerics is the same case and is accepted on the same ground.
  The corpus cannot reach any of them: ``tools/parity/generate.py`` pins a
  comparison's two operands to one type, so the shape is never drawn.
- **``min_`` and ``max_`` over a TSB with a field that has never ticked.**
  Released hgraph publishes nothing until every field has ticked. This runtime
  publishes from the first valid field and leaves the others out, as it does for
  a fixed TSL (runtime spec OP-2, hgraph#2346). ``sum_``, ``mean`` and ``std``
  over a TSB also use the valid fields only, and there released hgraph does
  the same.
- **A plain ``class P(CompoundScalar)`` with annotations.** Released hgraph
  requires ``@dataclass`` and otherwise raises ``P() takes no arguments``; this
  runtime constructs it.
- **A ``switch_`` key that loses its value.** Released hgraph keeps the branch
  running and its result valid, and a key that returns with the same value
  continues the old branch. This runtime stops the branch and withdraws the
  result, and starts a fresh branch when the key has a value again
  (:doc:`nested_graphs`, "``switch_``"; hgraph#2464, owner's answer of
  2026-12-22 on hgl_spec#548). Pinned by ``tests/cpp/test_switch.cpp`` and
  ``python/tests/test_switch_key_validity.py``.
- **A ``switch_`` branch parameter named ``key``.** A branch takes the switch
  key only when its **first** parameter is named ``key``, which is the rule
  :doc:`nested_graphs` documents. Released hgraph binds the name anywhere in the
  signature.
- **``hgraph.date``, ``hgraph.datetime`` and ``hgraph.Match`` are not
  exported.** The first two are stdlib re-exports the released package leaked
  into its namespace; use ``datetime.date`` and ``datetime.datetime``. ``Match``
  is an hgraph type, but ``match_`` itself works and returns a bundle carrying
  ``is_match`` and ``groups``, so only the explicit type-annotation spelling is
  lost. All three fall under the standing rule that hgraph's curated ``__all__``
  is the API contract and the released package's un-curated ``dir()`` surface is
  not a target.

Operator catalogue
------------------

Of the **165** public operator definitions in ``hgraph/_operators``:
**132 registered**, **0 declared-only**, **0 missing** — **29** further names
are covered by equivalent C++/bridge APIs (catalogue rechecked 2026-07-21
after the release-hardening audit; the counts come from comparing
``operator_names()`` and the catalogue markers against the upstream scan).

.. list-table::
   :header-rows: 1
   :widths: 28 8 8 8 48

   * - Python module (``hgraph/_operators``)
     - Reg.
     - Decl.
     - Miss.
     - Gaps (declared-only *italic*, missing **bold**, equiv-API plain)
   * - Analytical (``analytical_operators``)
     - 0
     - 0
     - 0
     - moved to ``hgraph-analytics``: diff, count, clip, ewma,
       center_of_mass_to_alpha, span_to_alpha
   * - Apply / call (``apply``)
     - 2
     - 0
     - 0
     - —
   * - Date & time (``date_operators``)
     - 4
     - 0
     - 0
     - —
   * - ``debug_tools``
     - 1
     - 0
     - 0
     - —
   * - Dedup (``dedup``)
     - 0
     - 0
     - 0
     - equiv-API: dedup_builder
   * - Flow control (``flow_control``)
     - 9
     - 0
     - 0
     - —
   * - Graph (``graph_operators``)
     - 7
     - 0
     - 0
     - equiv-API: pass_through_node
   * - ``json``
     - 2
     - 0
     - 0
     - —
   * - ``lift_operators``
     - 1
     - 0
     - 0
     - —
   * - Core operators (``operators``)
     - 49
     - 0
     - 0
     - equiv-API: accumulate, average
   * - Record / replay (``record_replay``)
     - 6
     - 0
     - 0
     - equiv-API: set_record_replay_model, record_replay_model, has_recordable_id_trait, get_fq_recordable_id, set_parent_recordable_id, record_replay_model_restriction
   * - Stream (``stream``)
     - 17
     - 0
     - 0
     - equiv-API: filter_by
   * - ``string``
     - 7
     - 0
     - 0
     - —
   * - Throttle (``throttle``)
     - 0
     - 0
     - 0
     - equiv-API: collect_builder
   * - Conversion (``time_series_conversion``)
     - 5
     - 0
     - 0
     - —
   * - ``time_series_properties``
     - 6
     - 0
     - 0
     - —
   * - JSON (``to_json``)
     - 2
     - 0
     - 0
     - equiv-API: to_json_builder, from_json_builder,
       register_json_datetime_format. Temporal input formats are registered in
       the shared C++ codec and apply equally to builders and wired nodes.
       **Recorded divergence:** RFC 0002 version-2 writers emit RFC 3339 UTC
       instants and canonical signed-microsecond durations instead of
       upstream's legacy text. Schema-directed readers accept both formats and
       normalize legacy input before any subsequent write.
   * - Table (``to_table``)
     - 3
     - 0
     - 0
     - equiv-API: table_shape, table_shape_from_schema, shape_of_table_type, set_as_of, get_as_of, get_table_schema_date_key, get_table_schema_as_of_key, set_table_schema_as_of_key, set_table_schema_date_key, make_table_schema, table_schema
   * - ``tsd_and_mapping``
     - 9
     - 0
     - 0
     - —
   * - TSS (``tss_operators``)
     - 0
     - 0
     - 0
     - equiv-API: compute_set_delta
   * - Type ops (``type_operators``)
     - 2
     - 0
     - 0
     - equiv-API: ``cast_``

Notes on the residue:

- ``dedup_builder`` / ``collect_builder`` are Python implementation-injection
  hooks, not user operators — the C++ overload registry covers the need
  natively. ``apply`` and ``call`` consume the native ``ValueCallable`` scalar;
  Python callables are bridge backends for that C++ value rather than a second
  operator implementation. The ``table_shape`` helper trio projects the
  native ``table_schema`` layout at Python wiring time.
- ``downcast_`` performs checked narrowing from a graph-realized closed
  CompoundScalar Bundle union to a derived ``TS``. ``downcast_ref`` performs
  the corresponding unchecked reference narrowing in C++; the Python helper
  only adapts the ``downcast_ref(Type, ts)`` syntax.
- The equiv-API names live in ``hgraph._table`` (bitemporal config +
  ``TableSchema``), the record/replay config/traits shims, the JSON builders,
  and small python helpers (``accumulate``/``average``, ``filter_by``,
  ``cast_``, ``compute_set_delta``). The numerical analytical family is tested
  and published by ``hgraph-analytics`` rather than counted as core parity.

Ported operator-test suite (the behaviour yardstick)
----------------------------------------------------

**All 48** upstream ``hgraph_unit_tests/_operators`` files are represented in
``python/tests/ported`` (the ctest gate ``hgraph_python_ported_suite``); cases
for the migrated numerical analytical family execute in the
``hgraph-analytics`` package suite instead of the core gate.
No implementation-gap skips remain in this tier. The two final stale markers
were removed on 2026-07-21 after the unchanged upstream cases passed: proxy
lag preserves sparse TSB field deltas, and every parameterized
``combine_status_messages`` case executes through the current stream schema
adapter. The sparse TSB behavior also has a public C++ ``eval_node`` regression.
TSS rebind-to-empty removal semantics execute through the keyed structural-REF
implementation.

Standing residue is limited to recorded deviations:

- **Recorded deviations** — python wiring-node signature introspection,
  CompoundScalar string representation, and
  ``test_to_table_dispatch`` (upstream ``_impl`` internals; behaviour covered
  through the public surface). Mapped children now publish the final validity
  of projected EMPTY-REF terminals and the corresponding test executes.
- **Float ``eq_`` / ``ne_`` asymmetry (upstream parity, kept)** — upstream
  0.5 gives ``eq_`` over floats an epsilon overload (``1e-10``) but ``ne_``
  only the exact generic ``__ne__`` form, so for ``|lhs−rhs| < 1e-10`` both
  ``eq_`` and ``ne_`` are true. The native library reproduces this exactly
  (``eq_numeric_epsilon`` vs the exact lifted ``ne_``); flagged by the
  2026-08-15 std-operator audit and deliberately retained as parity.
  Over a fixed ``TSL`` or a ``TSB``, upstream's ``ne_`` is the negation of
  ``eq_``, so there the tolerance applies to both (hgraph#2473).
- **Missing elements in ``eq_`` / ``ne_`` (upstream parity)** — two fixed
  lists or two bundles have a result once one element has a value on both
  sides. An element without a value, on one side or on both, then makes them
  unequal, so ``[1, -]`` does not equal ``[1, -]``. A dictionary that has never
  ticked compares as an empty one, so a pair of dictionary elements always has
  a result. The elements under a key of two dictionaries compare by the same
  rules, floats within the tolerance of ``eq_`` and dictionaries under keys
  included, and a key whose elements have no result makes the dictionaries
  unequal (hgraph#2489). Two published fixed lists of length zero have no
  element that could differ and are equal, under a key and in a bundle too
  (hgraph#2600). Two dictionaries with different keys are never equal;
  upstream calls ``{7: {}}`` and ``{8: {}}`` equal. Upstream cannot compare a
  bundle with a field that has no ``eq_``, such as a window or a fixed list of
  windows; the native library compares its whole value, also under a key, where
  a field missing on both sides is equal (hgraph#2473, hgraph#2549). One node compares two bundles, bound
  whole (``tsb_equality_impl.h``), not one ``eq_`` per field: binding gives each
  field its declared type whatever port it was assembled from (an unnamed or
  reordered bundle, ``TS[T]`` for ``TS[Optional[T]]``, a ``REF``), and a
  ``passive()`` field is read when another field ticks. Bundles of two
  different types are never equal. Two bundles have no result while either has
  no value, whatever its fields: an operand behind an empty ``REF``, one that
  has never ticked (hgraph#2565), or an unbound one, such as the operand of a
  mapped key that only the other side has. As a field, an unbound bundle is an
  element without a value (hgraph#2561).
  ``ne_`` is the negation for every pair of bundles.
  ``python/tests/test_equality_operand_shapes.py`` holds the results
  of 0.9.39 for each shape and marks those hgraph#2473 changed (hgraph#2553).
- **Float ``TSW`` aggregates follow upstream's recurrence (2026-09-15,
  reversing an audit reading)** — the same 2026-08-15 audit kept ``sum_`` and
  ``mean`` over a ``TSW`` as an O(W) full-window recompute, for bit-exact
  results without a compensation scheme. Upstream's ``sum_tsw`` and
  ``mean_tsw`` are recurrences (previous answer, plus the element just taken,
  less the one just evicted), so the recompute answered a different number
  wherever the additions stopped associating — a last-place difference
  usually, an exact zero against a denormal in the reduced case (parity
  #925/#927). The recurrence is now the implementation: it is what released
  hgraph's answers carry, and it is O(1) besides. The accuracy the audit was
  protecting was never upstream's, so keeping it moved user results on the
  port.

Expanded upstream ``all``-suite audit (2026-08-05)
--------------------------------------------------

The exact upstream tier now includes adaptors, the Arrow combinator package,
debug tooling, and examples.  Its first broad run exposed two genuine Python
authoring gaps, both fixed without changing native execution: anonymous
``compound_scalar(...)`` schemas once again allow omitted fields and retain
``to_dict``/``from_dict``, and ``with_columns[RowSchema](...)`` lowers that
released shorthand to the native ``TS[Frame[RowSchema]]`` output constraint.
Against released hgraph 0.5.36, the resulting 1,862-test audit records 1,096
exact matches, 765 evidence-backed conversions, one reference-unverified
test, and no review-required, confirmed-gap, or ambiguous outcomes.

The 2026-08-05 evidence-frontier refresh installs Pydantic in both audit
environments, where the unchanged public compound-scalar case passes on both
engines.  Four upstream logging tests that are explicitly XFAIL because of
full-suite capture pollution XPASS in isolated reference processes; their
candidate module imports a retired private TSL implementation, so the report
retains the suite and isolated outcomes and accepts the existing public Python
and native logger coverage.  The exact real-time scheduler test's 90--110 ms
upper window was also observed to fail intermittently in the reference engine.
Its converted counterpart retains ordered values, tagged rescheduling,
not-before bounds, and the graph end-time while allowing wall-clock jitter.
The upstream ``GraphBuilder.memory_size`` and arena-canary module is excluded
from the audit: those diagnostics were experimental and were never part of the
supported user API or behavior contract.  The four skipped timezone bodies
are also not a released oracle: two call an
undefined, non-public helper, ``TS[datetime].tzname`` does not wire in released
hgraph, and the remaining expected normalization fails when its body is run on
0.5.36.  RFC 0002 supplies the supported replacement through distinct civil,
instant, zone, and resolved-zoned types.  The bridge now rejects every
timezone-bearing standalone ``time`` at both inferred and typed graph ingress
instead of silently losing a ``ZoneInfo`` whose offset needs a date.

The recorded audit has one stable case without executable reference evidence:
the upstream multi-client adaptor XFAIL. After the Kafka implementation moves
out of the core distribution, a default core-only run also leaves the skipped
Kafka wiring sketch reference-unverified; the core-owned compatibility shim
reports that its optional extension is missing. Its behavior evidence belongs
to a candidate environment containing both core and the extension. The skipped
generic ``nested_graph`` body is an explicit non-requirement, while the former
inspector skip has deterministic public Python and native C++ evidence.  The
controller deliberately leaves the adaptor XFAIL unclassified because it
still fails when replayed in isolation and therefore cannot serve as an
expected-behaviour oracle.

The upstream multi-client service-adaptor XFAIL remains in that direct-audit
residue: its real-time assertion still fails in isolated released-hgraph runs
after the graph's stop counter has observed all 15 input modifications, so the
async output ordering is not a usable oracle.  A deterministic companion
recipe nevertheless pins the supported user contract on both engines: mapped
clients with equal scalar options share one implementation, a direct client
with a different option at the same logical path materializes a second
implementation, and a constructed sampling tick observes the same routed
values.  The Python bridge implements this by expanding configurations to
native qualified C++ paths; native tests exercise the equivalent explicit path
spellings.

The remaining broad-suite differences are conversions of already recorded
design decisions, not unimplemented user behaviour:

- dataframe adaptors consume Polars at the boundary but publish canonical
  PyArrow values; equivalent join, filter, group, column, source, and
  record/replay assertions use Arrow values in the local Python and C++ suites;
- the Python ``inspector()`` authoring API is retained, while hierarchy,
  values, and performance data come from native ``GraphDiagnostics`` owned
  snapshots instead of a Python runtime-object walker;
- the ``SimpleArrayReplaySource`` example and process-global output-key
  builder exercise retired test/runtime infrastructure.  Formal replay APIs
  and native fixed key construction replace them; graph-specific policy is
  not stored in an unrelated process global;
- private ``wire_graph``/``WiringNodeInstance`` builder layouts remain outside
  the compatibility contract while public graph wiring is covered directly;
  the private Python ``InputsKey`` cache is likewise replaced by the native
  structural interning key, which compares producer identity, paths, input
  shape, and native scalar values without invoking overloaded port equality;
- Kafka is implemented by a separately installed C++-first extension. Core
  owns only a guarded ``hgraph.adaptors.kafka`` compatibility shim. A core-only
  conformance run records the shim's explicit missing-extension error as the
  approved package boundary. Extension tests cover replay/live isolation,
  recovery handover, and graph shutdown after permanent consumer failure
  through the native push boundary. Websocket behavior is covered without the
  upstream module's broad optional-import guard;
- ``cleanup_on_error=False`` defers stop only while the raised exception owns
  the failed executor; releasing it performs mandatory final teardown; and
- Arrow stop-hook errors cross the native exception boundary, explicit nodes
  are never pruned merely because their output is unconsumed, and runtime
  graph state is accessed through the ``GlobalState`` injectable.

Public surface refresh (2026-08-05)
-----------------------------------

The public API probe against released hgraph 0.5.36 compares 54 package and
adaptor modules, including callable defaults, parameter names, class methods,
and optional-module importability.  The refresh has no unclassified findings.
It restored the upstream ``CompoundScalar.from_dict(d=...)`` keyword across
the root and Tornado schemas, the standard ``TimeSeriesSchema`` reflection
surface on unspecialised ``RunGraphOutput``, and the ``_global_state``
injectable spelling on ``publish_output``.

The remaining threaded-graph signature differences are compatible widenings
or representation boundaries: ``global_state`` and ``params`` may additionally
be omitted, ``None`` represents the upstream default-output sentinel, and
service implementations are passive registration tokens in the C++-first
model.  The upstream-only ``_state`` parameter on ``adaptor_executor`` is a
hidden generator injectable; executor ownership remains inside the adaptor's
lifecycle node.  These call paths are pinned by public Python adaptor tests,
while independent-engine concurrency and runtime reference identification are
also covered natively.

Runtime callback surface refresh (2026-08-11)
---------------------------------------------

A targeted refresh against released hgraph 0.5.41 exposed a blind spot in the
module-level probe: annotation classes do not prove which methods exist on the
objects created by the engine during a Python callback. The acceptance gate
now invokes every supported time-series input/output family and every runtime
injectable, and separately checks the generated native stub signatures.

This refresh restored a seven-method ``LOGGER`` facade over the native
``LoggerView``, the complete eight-member scheduler API, normal mapping methods
on injected ``GlobalState``, read-only graph ``Traits`` injection, native
lifecycle state on node and graph views, and ``RECORDABLE_STATE.as_schema``.
It also adds lazy read-only input topology, compound-reference items and node
diagnostic views. ``CompoundScalar`` dictionary conversion is exercised as
behaviour rather than accepted from symbol presence. ``REF.value.output`` and
``NODE.notify()`` are permanent Python exclusions, pinned as absent on both
live objects and generated stubs.

Scheduler and trait signature findings are classified only because nanobind
cannot supply ``inspect.signature`` at runtime; their exact ``.pyi``
declarations and live behavior are executable tests. The diagnostic/control
boundary is recorded in :doc:`../user_guide/python_compatibility`: endpoint,
lifecycle and executor mutation remain excluded, as do ``signature``,
``start_inputs`` and mutable traits.

Compatibility audit: wiring and time-series tiers
-------------------------------------------------

The follow-on inventory was reviewed on 2026-07-15 against ``release/0.5`` at
``4760fccadd5368b0482393e5acb0ceaac48518e9``.  Upstream has 32 ``_wiring``
test modules containing 244 tests; 24 modules are now represented under
``python/tests/ported/_wiring``.  The saved post-error-handling baseline had 10
unported modules containing 118 tests, plus two tests in the separate root
``test_wiring.py``. ``test_service.py`` and ``test_lift.py`` are now partially
represented; the 120 tests remain the audit inventory rather than a live
missing-test count. Several assert
private Python builder objects that deliberately do not exist in the C++-first
model.

.. list-table:: Unported or partially ported wiring inventory
   :header-rows: 1
   :widths: 24 8 68

   * - Upstream module
     - Tests
     - Disposition
   * - ``_test_const_fn.py``
     - 4
     - **Accepted design difference.** Ordinary C++ functions are the
       wiring-time form; registered const-evaluable operators provide the
       dual eager/wired behaviour.  Do not add a ``const_fn`` node class.
   * - ``test_adaptor.py``
     - 13
     - Native source/sink/duplex and service-adaptor machinery is covered.
       Python ``service_adaptor`` / ``service_adaptor_impl`` declarations,
       automatic registration, and explicit multi-interface implementation
       stubs now use that erased native machinery.  Native ``stop_engine`` and
       the call-scoped ``EvaluationEngineApi`` injectable are public in both
       languages. Public real-time lifecycle behaviour remains. Private
       ``nodes._service_utils`` helpers are not API targets.
   * - ``test_context.py``
     - 17
     - Same-wiring named/default/required, shadowing, graph consumption, and
       explicit override are covered.  **Compiled boundary import has landed**
       for ``switch_``/``dispatch_``/``map_``/``mesh_``/``nested_``/
       ``try_except_`` children in the C++ capture path, with public C++ and
       Python ``eval_node`` coverage. ``Context<>`` parameters on registered
       overload implementations use the same scope resolution and are covered
       through public C++ ``eval_node`` wiring.
   * - ``test_de_dupping_of_nodes.py`` + root ``test_wiring.py``
     - 4
     - **Private-internal tests.** Native interning, scalar identity, sink
       non-interning, resolution, and graph topology have direct C++ tests.
       Python ``GraphBuilder``/``WiringNodeInstance`` object layouts are not a
       compatibility contract.
   * - ``test_error_handling.py``
     - 10
     - Native and public Python ``NodeError``, ``exception_time_series``,
       ``TryExceptResult`` / ``TryExceptTsdMapResult``, and ``try_except``
       execution are covered. TSD ``map_`` now captures child errors as
       ``TSD[K, TS[NodeError]]`` with native and Python ``eval_node`` coverage.
       Traceback depth and optional input-value capture lower onto immutable
       native error-capture options; portable C++ stack traces remain additive.
   * - ``test_lift.py``
     - 4
     - Basic lift, explicit output override, and ``dedup_output`` are covered;
       the latter wires the native ``dedup`` operator. ``lower`` is an
       Arrow-native C++ execution path over ``from_data_frame`` /
       ``to_data_frame``; the Python facade accepts PyArrow and preserves a
       Polars boundary when its input is Polars. Old ``Hg*TypeMetaData``
       signature assertions remain private.
   * - ``test_map.py``
     - 32
     - Public TSD/TSL mapping, key inference, explicit keys, broadcast and
       variadic arguments, injectables, lifecycle, reference retargeting,
       nested maps, and overloads have native and Python coverage.  Six tests
       inspect the old private ``_build_map_wiring`` structures and are not
       portable. Keyed-map error capture is covered by the error-handling
       runtime and public ``eval_node`` tests.
       **Accepted filter correction:** when a keyed input reopens after being
       filtered, hg_cpp removes every formerly published key that is now
       absent **or invalid**. Released hgraph omits the invalidated key, and
       its own test says why -- ``test_stream_operators.py`` on
       ``release/0.5`` carries ``FIXME: Item that has gone invalid does not
       show up in the removed items ever. This is a 'feature' but really
       needs some re-thinking``. Ours is the correction, and it is the whole
       of this deviation.

       Reopen otherwise reconciles the **complete** live state, republishing
       every currently valid key including ones whose value did not change
       while the filter was shut -- which is what upstream does. Suppressing
       those was a second, unjustified deviation bundled into this note; it
       lost accumulated state and was removed (issue #812). Both halves are
       pinned by ``test_filter_str_tsd`` in the ported Python and native map
       suites.
   * - ``test_mesh.py``
     - 7
     - Named and anonymous meshes, dependency ordering/cycles, on-demand
       instances, membership, removal, and value-typed keys are represented by
       the public C++ and Python suites.  Port selected Python cases only as
       regression coverage; no new runtime design is implied.
   * - ``test_nested_graph.py``
     - 4
     - **Accepted design difference.** Native ``nested_`` is the C++ authoring
       primitive and covers source, value, compute, sink, REF, and structural
       boundaries. Python higher-order constructs expose registered C++
       operators that own their nested children; a generic Python
       ``nested_graph(...)`` primitive is not part of the supported surface.
   * - ``test_reduce.py``
     - 16
     - Fixed TSL, dynamic TSD, ordered non-associative folds, nested
       composition, removals, retargeting, and teardown are covered.  Dynamic
       TSL associative/ordered folds and dynamic-TSD pass-through-combiner
       outputs are also covered; ``REMOVE_IF_EXISTS`` is exported as a
       distinct sentinel with upstream-exact strictness (``REMOVE`` raises on
       absent keys; 2026-07-17), and ``REMOVE`` is the canonical sentinel name
       (the former ``REMOVED`` spelling is gone).  ``MAX_DT`` / ``MAX_ET``,
       ``utc_now``, ``EvaluationClock`` (usable as the clock-injectable
       annotation), ``get_recorded_value``, ``get_context``, ``TSW_OUT``,
       ``equal_lambdas`` and ``is_feature_enabled`` are exported at the
       package root (2026-07-17 export batch); the stale ``_KNOWN_GAPS``
       machinery is removed (every entry had a live implementation).
   * - ``test_service.py``
     - 19
     - **Public call shapes landed.** ``NUMBER``/``NUMBER_2`` lower to
       constrained native scalar variables; generic implementations resolve
       from clients; positional paths, multiple request arguments, reply-less
       request/reply services, and late subscription to an existing value all
       execute through the erased C++ service runtime. Matching public C++
       tests cover constrained generics, erased specialization identity,
       reply-less requests, and sampled late subscriptions. Keyed-service
       transport for both subscription and reply-full request/reply is selected
       by native wiring: decoupled sink/source implementations are direct,
       self-coupled implementations defer only the request, and service/adaptor-
       dependent request/reply implementations retain full feedback.
       Service-dependent subscription defers its key but keeps its response
       direct, preserving released rapid-transition behavior and shared
       mapped/reference value identity. Compiled ``map_``
       and ``mesh_`` children import
       their outer service transport inputs through the nested boundary; any
       response feedback is owned by the outer implementation, not by the child
       consumer. Private Python service-builder layouts are not compatibility
       targets.

The 215 upstream ``ts_tests`` tests were also copied mechanically to a
temporary directory and run against the current bridge under Python 3.12.8.
``REMOVE_IF_EXISTS`` was changed only in that temporary copy to the current
``REMOVE`` spelling so that the TSD module could collect.  The diagnostic
result was **159 passed, 56 failed**:

.. list-table:: Direct upstream time-series diagnostic
   :header-rows: 1
   :widths: 16 12 12 60

   * - Kind
     - Passed
     - Failed
     - Failure concentration
   * - ``REF``
     - 18
     - 12 at the saved audit
     - The audit failures for direct ``eval_node`` replay into ``REF`` and
       Python-node ``value``/``delta_value`` conversion have since landed,
       including sampled rebinding to an already-valid target. Runtime
       retargeting and structural REF behaviour have stronger native/ported
       coverage. Borrowed ``.output`` access remains prohibited.
   * - ``TS``
     - 39
     - 4
     - Two unparameterized ``TS[tuple]`` results, private ``bound`` topology,
       and the optional ``_output.can_apply_result`` helper.
   * - ``TSB``
     - 21
     - 5
     - Unparameterized ``TS[dict]``/``TS[tuple]`` results and private
       peered/non-peered topology inspection.
   * - ``TSD``
     - 20
     - 13
     - Mostly unparameterized container result annotations and mutable-output
       root inspection (``modified``/``delta_value`` after child mutation),
       not keyed storage or removal semantics.
   * - ``TSL``
     - 24
     - 7
     - Unparameterized tuple results, private peering, and mutable fixed-list
       ``clear``/inspection.
   * - ``TSS``
     - 24
     - 10
     - Unparameterized container results, mutable-output delta inspection, and
       recording a friendly set delta as a plain ``frozenset`` rather than the
       public ``SetDelta``-compatible subclass.
   * - ``TSW``
     - 13
     - 5
     - Pre-minimum validity suppresses consumer evaluation instead of ticking
       ``False``; ``removed_value`` throws before an eviction instead of
       returning ``None``; one failure is an unparameterized tuple result.

This run is deliberately **diagnostic**, not an acceptance gate: the files
were not adapted to the public C++-first test harness and several failures are
annotation, recording-shape, or private-topology assumptions.  Retained cases
must be rewritten around public ``eval_node`` graphs and paired with equivalent
C++ wiring tests.

The error-result schemas, call syntax, and native trace settings have landed.
The standard numeric vocabulary and selected generic service cases have
landed. ``SetDelta`` recording shape, safe REF metadata, mutable output-view
conveniences, and the two TSW view differences now have public ``eval_node``
coverage. Generic Python ``nested_graph(...)`` syntax is deliberately excluded
as described above.

Bare container **inputs** are generic family patterns.  ``TS[tuple]``,
``TS[dict]``, and ``TS[frozenset]`` accept only their respective Python value
families and specialize at wiring from the connected concrete source (for
example to ``TS[tuple[int, ...]]``, ``TS[dict[str, int]]``, or
``TS[frozenset[int]]``).  They do not erase a resolved input to ``object``.

A bare container **output** has no input-side fact from which its element,
key, or value types can be resolved.  It is therefore an intentional wiring
error for now.  Authors must declare the concrete container type, or explicitly
return ``TS[object]`` when an opaque Python object is the desired contract.
This makes schema loss visible and leaves a future runtime-validated bare
output adapter as an evidence-driven compatibility addition.  Peering,
binding, and old Python wiring-object layouts remain private diagnostics rather
than public compatibility targets.


Types and scalars
-----------------

.. list-table::
   :header-rows: 1
   :widths: 22 18 60

   * - Python
     - C++ status
     - Notes
   * - ``TS``, ``TSS``, ``TSD``, ``TSB``, ``SIGNAL``
     - Full
     - TSB is structural (field lists + named wrapper) by design — no schema
       inheritance / ``from_scalar_schema``.
   * - ``TSL``
     - Full
     - Fixed and dynamic.
   * - Type arguments (``type[...]``, RFC 0033)
     - Full, two accepted deviations
     - Matched, deferred, materialised and ranked by the registry; the parity
       templates ``type_argument_*`` replay the four fix shapes identically
       against 0.5. Accepted deviations found by them: ``const(1, TS[float])``
       converts the value at the selected type here, where 0.5 raises
       ``TypeError`` at runtime (additive); a ``type[SCALAR]`` carrier resolved
       from ``TS[frozenset[int]]`` reads back as ``frozenset[int]`` here (the
       reverse binding hands back what was written) where 0.5 spells it
       ``collections.abc.Set[int]`` -- the same parameterised generic, which
       is what the template compares.
   * - ``Frame[Rows, Metadata]``
     - Full for typed value transport and metadata-aware table transforms
     - Metadata is encoded field by field in Arrow schema metadata: supported
       atomics as plain strings and nested fields as JSON. Sorting, filtering,
       and column projection preserve it; concat requires equality; join
       requires an explicit metadata policy. C++ and Python bridge round trips
       use the same table representation.
   * - Downstream native scalar registration
     - Full
     - Installed C++ and public Python hooks associate extension-owned scalar
       schemas with Python classes for annotation resolution, reflection, and
       value conversion. Registration is process-wide, idempotent for an
       identical pair, and rejects conflicts.
   * - ``REF``
     - Full
     - Wiring marker + runtime retargeting; executor-level tests
       (``test_ref_executor.cpp``, std REF operators).  The Python value is
       intentionally opaque and never exposes a borrowed ``.output`` pointer.
   * - ``TSW``
     - Partial
     - Tick- and duration-based windows execute end-to-end in Python and through
       public C++ ``eval_node`` wiring. Duration windows have registry/runtime
       schemas but **no exact duration-valued compile-time marker**; C++ wires
       them through ``to_window`` with a ``TimeDelta`` period.
   * - ``CONTEXT``
     - Full (divergent)
     - ``context::scope<"name">`` / ``Context<"name", S>`` /
       ``context::get`` — **name-based** where Python resolves by type
       (recorded divergence); compiled children and registered overloads import
       the resolved context through the native capture path.
   * - ``STATE`` / ``RECORDABLE_STATE``
     - Full / partial
     - RecordableState storage+eval works; graph traits + recordable-id
       resolution landed (step 2 of :doc:`record_replay_table`);
       ``component<G>`` recording + RECOVER seeding landed (step 5 + P7).
   * - Scalars: ``bool int float str date datetime timedelta``
     - Full
     - Plus C++ extras Python lacks (width-specific ints, CyclicBuffer,
       Queue, mutable slot-store containers).
   * - ``time``, ``bytes``
     - Full
     - Landed 2026-07-04 as distinct strong types with standard-vocabulary
       registration.
   * - Enums
     - Full
     - C++ ``enum`` scalars register directly.  Runtime-defined Python enums
       lower to nominal C++ enum schemas and convert back to the registered
       Python class.
   * - DataFrame / Series, numpy arrays, JSON scalar
     - Full
     - Value kinds; gate the serialization operator families. **Ruling
       (2026-07-04): the Frame/table specification maps onto Apache Arrow
       tables, not Polars** — Polars sits on Arrow, so Polars (and other
       Arrow-native frame libraries) remain reachable by zero-cost
       transformation. Arrow is a **formal dependency**; the table is a
       first-class type behind the ``Frame`` marker (schema-less legal;
       input schema = minimum columns; output schema = exact). Full design:
       :doc:`record_replay_table`. **Scope ruling (2026-07-17): polars is
       boundary-only** — polars frames convert on ingest via
       ``__arrow_c_stream__``; frame reads yield ``pyarrow.Table`` and
       consumers use ``pl.from_arrow``. The to-frame ``convert`` family, the
       DATA_FRAME record/replay model (``recordable_id`` +
       ``set_data_frame_overrides``, now served by ``hgraph-persistence``
       under backend id ``"hgraph.persistence.frame"``), the data-source
       generators, join,
       structural filters, group/ungroup, sorting, concatenation, column
       replacement/projection, and Series-to-tuple conversion execute
       Arrow-native. Python expression filters are retained for the
       Python-owned ``pyarrow.compute.Expression`` scalar. Native shaped arrays
       retain all ``Size`` dimensions and back the shaped-array operators now
       exported from ``hgraph-analytics``. The former ``hgraph.numpy_`` and
       NumPy-prefixed ``hgraph.nodes`` APIs have explicit migration mappings.
       Fixed shapes use inline capacity with a stored logical
       extent; unbounded dimensions
       use compact list storage. **Recorded temporal divergence:** RFC 0002
       version-2 ``Instant`` fields use Arrow ``timestamp[us, "UTC"]`` rather
       than upstream's timezone-free timestamp. Legacy timezone-free fields
       remain readable only at a schema-declared Instant boundary and are
       normalized to the version-2 representation on output.
   * - Generics (``TypeVar``, ``AUTO_RESOLVE``, ``Type[...]``)
     - Re-architected
     - ``TsVar``/``ScalarVar``/``SizeVar`` + wiring ``ResolutionMap`` +
       runtime ``TypePattern``. ``AUTO_RESOLVE``/``Type[...]`` have no
       counterpart (mitigated: erased views carry their schema).

Wiring and node-authoring surface
---------------------------------

.. list-table::
   :header-rows: 1
   :widths: 26 14 60

   * - Python
     - C++ status
     - Notes
   * - ``@graph`` / ``@compute_node`` / sources / sinks
     - Full
     - Graph-as-struct + static node structs; all five node kinds including
       push sources (Queue/Conflating).
   * - Operator overloading, named args, defaults, kwargs, variadics
     - Full
     - Python calling rules in ``OperatorRegistry::resolve``.
   * - ``map_`` / ``switch_`` / ``reduce`` / ``mesh_`` / ``try_except_``
     - Full
     - Full Python call shapes (``__keys__``, key detection,
       ``pass_through``/``no_key``…), all-sink switches, scalar-configured
       Python switch branches, outputless keyed maps, live dynamic-TSD reduce
       zeros, projectable fixed-composite reduce results, ordered fixed-TSL
       folds, and ordered contiguous-integer TSD/tuple reduction with a live
       seed. Arbitrary graph/node and sink functions map over dynamic
       TSLs through stable in-place child slots, growing and truncating with
       the source length; compatible lifted scalar
       kernels retain their single-node fast path. Python mesh self-reference
       follows the reference API: ``mesh_(func)[key]``, ``mesh_("name")[key]``,
       and ``get_mesh(func_or_name)`` return a lazy ``MeshWiringPort``;
       ``mesh_ref`` remains a C++ implementation primitive rather than a
       public Python function. Explicit ``__keys__`` also supports key-only
       mesh functions.
       **Documented reduce deviation:** an omitted associative zero is never
       inferred. Empty input remains invalid and a singleton bypasses the
       combiner. A supplied zero is the empty result and the singleton's second
       operand, but is ignored for two or more live values; unset ``TSL`` slots
       do not participate. When the supplied zero is **not** the combiner's
       identity, released hgraph's results are capacity-history-dependent: its
       node tree re-binds freed and padding leaves to ``zero``, so with
       ``add_`` and ``zero=-3`` three live keys publish ``sum + zero``
       (capacity-4 tree, one padded leaf) and an emptied TSD publishes
       ``2*zero`` or ``4*zero`` depending on how many keys the tree previously
       held. Upstream's own suite only exercises identity zeros, so that
       behaviour is an implementation artifact, not a contract; hg_cpp instead
       applies zero the fixed number of times stated above, which coincides
       with upstream everywhere the zero is an identity. Accepted deviation —
       issue #44; pinned by ``python/tests/test_reduce_zero_semantics.py`` and
       ``tests/cpp/test_reduce.cpp`` (issue-44 recipe case), suppressed by
       fingerprint in ``tools/parity/known_divergences.json``.
       A second accepted reduce deviation concerns **phantom mapped keys**:
       hg_cpp reduces the currently-valid values and may publish an
       intermediate aggregate while another live keyed slot is still invalid;
       released hgraph waits for that slot. Subsequent aggregates agree. This
       is the capacity- and latency-independent contract documented in
       :doc:`nested_graphs`; issue #95 is pinned by the mapped-service Python
       and C++ regressions and the bounded ``valid-subset-reduce`` parity
       family.
       The related unreduced-map deviation is also intentional: when a
       mapped ``switch_`` flips to a request/reply branch whose response is
       still in flight, hg_cpp removes the transiently invalid child output
       and adds it again when the response arrives. Released hgraph publishes
       an empty delta and retains the stale value. Issues
       #105/#117/#119/#133/#145 are pinned by the mapped request/reply Python
       and C++ regressions and the bounded ``switch-flip-map-removal`` parity
       family. RFC 0014 additionally makes a self-coupled response observable
       one cycle earlier than released hgraph 0.5.34 by removing its redundant
       response-feedback boundary. Standalone service recipes and the reduced
       nested-map shape from issue #274 are bounded independently by
       ``request-reply-one-cycle-earlier`` and
       ``nested-request-reply-one-cycle-earlier``. Only the nested relation
       permits an unchanged structural prefix, and it additionally proves the
       request/reply-backed alpha branch is active at the removed cycle. The
       switch/map family admits the
       same single-cycle advance only when composed with its exact flip, and
       the complete issue-175 outer-input collision remains fingerprint-pinned.
   * - ``dispatch_``
     - Full for Bundle values
     - Native ``dispatch_cases`` / ``dispatch_case`` wiring builds a closed
       leaf-type selection plan, inserts checked branch downcasts, and executes
       branches through the two-slot ``switch_`` runtime.  Exact, transitive,
       multi-argument, restricted-argument, default, no-match, and ambiguous
       inheritance behaviour is covered across
       ``tests/cpp/test_dispatch.cpp`` and
       ``python/tests/test_dispatch_scalar.py``. CompoundScalar dispatch uses
       this native path. Arbitrary Python object-class dispatch remains a
       bridge-only compatibility path because those classes have no native
       Bundle schema.
   * - ``feedback``
     - Full
     - One-cycle delay, sink/source pair.
   * - ``delayed_binding``
     - Full for peered and fixed structural sources
     - Shared C++ wiring-core placeholder with typed C++ and Python facades.
       It resolves before ranking, adds no runtime node or delay, preserves
       fixed-collection and key-set projections, expands fixed ``TSL``/``TSB``
       structures into delayed leaves, and rejects cycles. A dynamic structural
       ``TSL`` must first be materialized as a peered output because its
       cardinality is not declared.
   * - Services (reference / subscription / request-reply)
     - Full at a graph boundary
     - Path-aware and generic multi-interface implementations, template and
       erased descriptors, multiple request arguments, reply-less requests,
       reference-counted subscriptions, Python-compatible request/reply
       feedback, and service calls inside compiled keyed children.
   * - ``@adaptor`` / service adaptors
     - Full (core and supported families)
     - Source/sink/duplex and per-client keyed service-adaptor exchange are
       available from C++ and Python.  Python service-adaptor interfaces have
       one time-series request and one time-series response; bundles carry
       multi-field protocols. Tornado HTTP/WebSocket/REST, catalogue, JSON,
       SQL, Delta Lake, Perspective, dataframe, executor, and threaded graph
       families use that boundary in core; the separately installed Kafka
       extension uses the same native boundary. See :doc:`roadmap` for the
       remaining explicit advanced-feature restrictions.
   * - Contexts
     - Full (wiring and compiled children)
     - Named/default/required compatibility plus native context capture across
       compiled nested operators and registered-overload injection.
   * - ``@component``
     - Full (first pass)
     - ``stdlib::component<G>`` over the mode scope + record/replay
       — the full mode set (Record/Replay/ReplayOutput/Recover/Compare;
       step 5 + P7 of :doc:`record_replay_table`).
   * - Injectables: STATE, SCHEDULER, CLOCK, GlobalState, OUTPUT
     - Full
     -
   * - Injectables: LOGGER
     - Full
     - ``LoggerView`` (``runtime/logger.h``) — spdlog in
       ``SPDLOG_FMT_EXTERNAL`` mode against the project fmt (the ruling); a
       transparent stateless injectable borrowing the executor-owned run
       logger. Root and nested graphs cache the same borrowed pointer;
       per-tick logging is refcount-free and does not consult process state.
   * - Engine control / ``stop_engine``
     - Full
     - Native ``EngineControlView`` is a copyable borrowed projection over the
       root executor. ``stop_engine`` is a C++ sink; Python wiring delegates to
       that registered operator. ``EvaluationEngineApi`` is a guarded Python
       projection over the same view, not a second engine object.
   * - Injectables: node self
     - Full
     - C++ implementations receive a zero-storage borrowed ``NodeView``;
       Python ``NODE`` exposes a callback-scoped projection over the same
       native node, including nested node/graph identity and notification.
   * - Lifecycle observers, evaluation trace/profiling
     - Full
     - ``EvaluationTrace`` is a public C++ observer and backs Python
       ``GraphConfiguration(trace=...)`` / ``__trace__``.
       ``EvaluationProfiler`` provides owned aggregate snapshots and backs
       ``profile=True`` / the upstream profile-options dictionary. Custom
       Python observers adapt to the same native observer list through guarded,
       callback-scoped graph/node views; ``eval_node(__observers__=...)`` uses
       that path too. Run-wide traceback/value capture and cleanup policy are
       native executor options.
   * - Wiring observers and wiring trace
     - Full
     - Native ``WiringObserver`` events cover top-level graphs, nested graph
       compilation, nodes, and the operator registry. Records own diagnostic
       text and retain only interned schema handles. ``WiringTracer`` backs
       ``GraphConfiguration(trace_wiring=...)`` and
       ``eval_node(__trace_wiring__=...)``. Python may supply that bound native
       tracer, but observer implementations and event records remain C++-only.
   * - Graph recovery (start-from-state)
     - Missing
     - Note: restart of a stopped instance is out of contract by design;
       recovery means *fresh* instances seeded from recorded state.

Runtime
-------

Both evaluation modes (Simulation, RealTime) are at full parity — Python has
no additional modes. Error handling includes bounded native activation traces
and optional input values. Portable C++ stack-trace text remains shallower than
Python; see :doc:`error_handling`.

What blocks the bridge vs. what is additive
-------------------------------------------

**Bridge-blocking** (must exist before the Python surface is useful):
no foundational bridge blocker remains.  The erased wiring contract, stable
ABI package, Python user nodes, runtime-defined enums, and expected-output /
resolution-map paths are operational.  Broad engine replacement still depends
on the required authoring slices identified by the compatibility audit above.

**Additive** (each lands independently and becomes available to Python
through the registry): optional catalogue additions, the remaining
serialization value kinds, trace/profiling, Python engine-control syntax, and
richer error-result compatibility. Dynamic-TSL mesh is not included: both the
upstream Python contract and this runtime's authoritative :doc:`mesh` design
define mesh as a TSD-only operator.

Held dictionary value observations
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The normative time-series value contract includes every live dictionary key.
A live member with an invalid child is exported as ``None`` in Python and as a
bound, unset child value in C++. Child invalidation keeps membership; key
removal changes it. Consumers expecting invalid members to disappear from the
aggregate ``value`` observe an intentional compatibility difference. Sparse
``delta_value`` still omits children without a valid modified payload, and
membership and removal observations retain their existing contracts.

This follows ``hgraph_spec/runtime/time_series.md`` (TS-24 and the child
invalidation rules). Public native graph tests and Python graph tests sample
``value``, child validity and membership using an independent step input.
