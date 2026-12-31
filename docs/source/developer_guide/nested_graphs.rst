Nested Graphs
=============

This page is the design record for **non-flattening nested graphs** — the
substrate and operators (``nested_``, then ``switch_`` / ``map_`` / ``reduce``)
where a node owns and drives a child graph at runtime instead of inlining it at
wiring time. It builds on the runtime nested-graph node described in *Graph
Wiring > Nested graphs* and supersedes the prior C++ attempt's design where the
two conflict (see *Reconciliation with the 2603 RFC* below).

Scope of this page: the wiring-side sub-graph compilation and the runtime
design decisions for the nested operators implemented so far. Sections are added
in the same change as the code they describe.

``nested_<G>`` is a C++ authoring primitive, not a generic Python API. Python
constructs that require nested execution, such as error handling and
higher-order operators, lower to registered C++ operators that compile and own
their child graphs. The bridge exposes those public constructs rather than a
second, user-facing ``nested_graph(...)`` mechanism.


Wiring compiled children
------------------------

Include ``<hgraph/types/generated.h>`` and link ``hgraph::wiring`` to
wire a compiled child directly. ``compile_subgraph<G>(w, scalar_args...)``
compiles against the enclosing wiring and records the ports and services the
child captures.

.. code-block:: cpp

    std::vector<SwitchBranchGraph> cases{
        {Value{Int{1}}, compile_subgraph<Count>(w)},
        {Value{Int{2}}, compile_subgraph<Double>(w)}};
    auto selected = compiled::switch_(w, selector, std::array{input.erased()}, std::move(cases),
                            SwitchBranchGraph{{}, compile_subgraph<Pass>(w)});

    auto mapped = compiled::map_(w, dictionary, std::array{offset.erased()},
                       compile_subgraph<PerKey>(w), MapKeyArg::First);

    std::array arguments{left.erased(), offset.erased(), right.erased()};
    std::array<std::size_t, 2> per_key{0, 2};
    auto paired = compiled::map_(w, arguments, per_key, compile_subgraph<CombinePair>(w),
                       MapKeyArg::None, joined_keys.erased());

    auto folded = compiled::reduce_(w, dictionary, compile_subgraph<Combine>(w),
                      seed.erased(), compiled::ReduceOrder::Ordered);

    auto mesh = compiled::mesh_(w, dictionary, std::array{offset.erased()},
                    compile_subgraph<PerKeyWithPeers>(w), MapKeyArg::First);

    auto captured = compiled::try_except_(w, std::array{input.erased()},
                        compile_subgraph<Checked>(w), ErrorCaptureOptions{.canonical_errors = true});

A try/except child receives its input ports in compose order. Canonical capture
returns a bundle with ``value`` and ``error`` fields. A sink child returns
``TS<CanonicalError>`` directly. Omit the options for the ordinary
``NodeError`` form, or set ``trace_back_depth`` and ``capture_values`` for
diagnostic detail. Both forms use the same runtime as ``try_except_<G>``.

A switch branch takes the ordinary inputs in order. Set its ``takes_key``
member to pass the selector first. A map child takes an optional leading key or
list index, the element, then the broadcasts. Dictionary membership comes from
the collection or an explicit key set. To multiplex multiple inputs, pass the
ports in child argument order and the indices of the ports to split. For
dictionaries supply the lifecycle key set, for example the union of both
input key sets. Every multiplexed dictionary uses the same key type. The
remaining inputs are broadcasts, including any whole dictionaries. The same
form applies to ``map_sink_`` and ``mesh_``. A map over multiple dynamic lists
splits by position and takes its size from the lists. Captures bind as whole ports. Use
``compiled::switch_sink_`` and ``compiled::map_sink_`` for outputless children. Each direct call
owns its compiled graphs. The registered operators continue to intern calls
using their callable identity and arguments.

A switch branch may instead declare a ``SubGraphBoundary`` and a ``compose``
callback. ``compiled::map_`` and ``compiled::map_sink_`` accept the same
deferred form through ``DeferredSubGraph`` (both dictionary and dynamic list
collections). ``boundary_of<G>()`` supplies the boundary for an ordinary concrete
graph signature. A deferred child also requires an application-owned stable
``checkpoint_signature``; function-pointer or C++ type names are not recovery
identities. The callback runs only when a branch is selected or a map key/index
is created, receiving a ``Wiring`` whose ``global_state()`` is the running root
graph's live store. Its reads and writes therefore occur once in source order
before the new child starts, and may select different nodes on each activation
or raise an activation-time error only when that branch or key is entered. An
unselected branch or an empty collection does not compose. Every activation must
still match the declared input and output schemas. Deferred children cannot
capture outer ports or external services. Deferred ``switch_`` branches must
terminate at a child output rather than passing a boundary input straight
through; those cases retain the precompiled path. Aggregate ``GlobalState``
reads through ``size()``, ``as_value()``, ``is_prepared()`` or ``copy_from()``
are rejected during composition because recovery cannot capture their arbitrary
dependencies; use keyed reads instead. Set ``preserve_terminal`` when a
value-output deferred child requires forwarding terminal topology (or, in
``map_``, a pass-through parent-input result). A forwarding terminal without
that declaration is rejected rather than rebound into parent-owned storage.

An associative reduction combines live dictionary, list, or set elements (for
``TSS<K>``, each live element is exposed to the combiner as ``TS<K>``). An omitted
zero leaves an empty reduction invalid. A supplied zero is the empty result
and, under the default ``ReduceZeroPolicy::CombineSingleton``, participates in
the singleton combination; passing ``ReduceZeroPolicy::EmptyOnly`` to
``compiled::reduce_`` (``ReduceNodeSpec::combine_singleton_with_zero = false``)
uses a supplied zero only when no element is valid and forwards a singleton
directly without invoking the combiner or waiting for the zero to become valid.
An ordered reduction takes a zero and a child with accumulator and element
inputs; it supports integer-keyed dictionaries and lists (not sets). Integer-keyed
dictionaries and growing lists start with that zero. A
fixed list folds its positions from left to right, using the zero for each
invalid position. Both orders pass the combiner's captured ports after its two
explicit inputs. All live combiners share those ports. A captured input tick
schedules the combiners that read it, including when the collection and zero
stay unchanged. An associative reduction without zero, or with
``ReduceZeroPolicy::EmptyOnly``, forwards a singleton directly.

A compiled mesh takes a dictionary, optional broadcasts and an optional key
set with the same input order as a compiled map. In the child, use
``compiled::mesh_peer(w, key.erased(), schema_descriptor<Book>::ts_meta())``,
where ``Book`` is the mesh output dictionary type. The nearest enclosing mesh
creates and updates requested peers, including through nested child graphs.

``compiled::tsl_element`` (and the typed ``tsl_element`` wrapper) projects a
list element by constant position or live ``TS<Int>`` index without requiring
the standard library. A constant index on a direct fixed-size list projects at
wiring time and supports typed ports that carry no ``Wiring`` context.
Reference-backed fixed lists, growing lists, and live indices
wire a reference-designating projection node that emits an empty reference
while a growing position is outside the current extent and rebinds as the list
grows, shrinks, or retargets.

The model
---------

Three artifacts, one per phase:

- **Sub-graph definition** (authoring): an ordinary graph struct — a static
  ``compose(Wiring &, Port..., Scalar...)`` body. The same definition can be
  inlined by ``wire<G>`` (flattening) or compiled by ``compile_subgraph<G>``
  (non-flattening); nothing in the definition chooses.
- **``CompiledSubGraph``** (compile-time template;
  ``include/hgraph/types/subgraph_wiring.h``): the ranked child ``GraphBuilder``
  plus the **boundary binding specs** (``NestedGraphInputBinding`` /
  ``NestedGraphOutputBinding``) and boundary schemas. Produced once at wiring
  time; owned by the nested node's (interned, program-lifetime) context. This is
  the C++ realisation of the RFC's *child-graph template*.
- **Child graph instance** (runtime): a ``GraphValue``, constructed in one of
  two ways. The external-storage overload of ``make_nested_graph`` places it in
  memory that the operator owns: the one planned region of ``nested_``, the two
  fixed regions of ``switch_`` (one active and one stopped previous instance),
  or a stable dynamic slot of a keyed operator. The overload without external
  memory lets the ``GraphValue`` allocate and own its storage: ``switch_``
  branches that hold a nested graph, and deferred ``switch_`` and ``map_``
  children. There is no separate instance class — per-instance state is the
  operator's own storage struct.


Storage sizing and lifetime
---------------------------

``GraphBuilder::nested_storage_layout()`` returns the exact size and alignment
of one child graph, including its runtime header, nodes, node state, inputs and
outputs. Nested operators use that layout rather than allowing ``GraphValue``
to allocate its payload independently, except where noted below:

- ``nested_`` adds one raw child region to the node's ``StoragePlan``;
- ``switch_`` adds an array of two raw regions, each using the maximum size and
  alignment of the branches that hold no nested graph of their own (see
  "Nested switches" below);
- ``map_`` and ``mesh_`` compute one stable slot layout containing the entry
  header followed by an aligned child region. Capacity growth appends blocks,
  preserving every existing entry and graph address;
- dynamic ``reduce`` uses two such positional banks. Capacity growth builds the
  reshaped tree in the inactive bank while the stopped old bank remains alive
  through the engine cycle.

The fixed cases therefore contribute their full child memory to the parent
graph's up-front static storage plan. A keyed operator cannot know its eventual
key count at wiring time, but it knows the exact cost of each instance and
allocates capacity in blocks rather than once per entry and once per graph.
Vectors and hash indexes still grow dynamically; the pre-allocation guarantee
covers graph/node payloads and stable key slots, not an unbounded key set's
bookkeeping. A deferred ``switch_`` branch or deferred ``map_`` child is an
explicit exception: its node and endpoint layout is unknown until activation, so
its ``GraphValue`` owns that activation's storage. ``switch_`` still alternates
active and retired children through two slots, ``map_`` still keeps stable entry
slots mirroring its key set or dynamic list, and both stop a child before
destroying or replacing it. Precompiled ``map_`` children, and precompiled
``switch_`` branches that hold no nested graph, retain their fixed in-place
regions.

**Nested switches** (hgraph#2690). Two regions per switch, each as large as the
largest branch, double the plan with every switch inside a branch of a switch:
24 levels asked for 61 GB in one allocation. A branch whose graph contains a
node of kind ``Nested`` therefore takes no part in the fixed regions. Its
``GraphValue`` allocates the branch's storage when the branch starts and
releases it when the slot is reused, exactly as for a deferred branch. The
A/B protocol, and with it the readability of the retired branch, is unchanged.
``switch_node`` decides this once per branch
(``SwitchBranch::owns_graph_storage``). A plain branch is placed as before; a
branch that owns its storage pays one graph allocation and one release per
activation. Its bytes are reported as the switch's dynamic bytes, not in the
parent's plan.

This bounds the fixed memory that is asked for up front, and the memory of a
chain that has started once: both grow linearly with the nesting depth. It is
no such bound for every running graph. Each switch retains its stopped branch
until its next switch, and that branch retains what its own switches held. When
the switches of a chain change or reload independently, both slots of a level
can hold a populated subtree, so the retained memory can exceed one chain and
in the worst case doubles with each level that did so. Only branches that ran
are ever held.

No other nested node multiplies its child's layout in its own:

- ``nested_``, ``try_except_`` (with or without error capture) and the ordered
  fold over a fixed list embed one copy of one child per node, so their layouts
  add up. ``component`` is wired into its parent graph and has no region;
- ``map_``, ``mesh_``, the TSL map, ``reduce`` and the dynamic ordered reduce
  hold only their slot-store headers. The child layout is the stride of slot
  blocks that are allocated at run time for the keys or positions in use.

Logical removal and physical erase are deliberately separate. Logical removal
clears forwarding/output bindings and stops the child while all producers are
alive. The slot remains constructed for the rest of the engine cycle. A later
slot ``erase`` invokes the entry destructor, whose ``GraphValue`` destroys the
in-place child before the raw slot can be reused. ``switch_`` expresses the
same rule with its active/previous A/B slots; ``reduce`` expresses it with its
active/previous banks.

Stopping a child also retires its owned endpoints logically. The root header
keeps the nested graphs awaiting that expiry in an intrusive list threaded
through their own headers, so a stop links one entry and allocates nothing.
An entry is the header alone: the callback reaches the graph's nodes through
the header's ``GraphRuntimeContext`` and the memory that context's
``header_offset`` places the header in (see "A failed pass" below). Graph
storage never moves while its header can be linked, and the interned context
outlives every graph of its shape, so no second copy of either is kept.
The first stop under a root in a cycle queues one cycle-boundary callback for
the root; later stops in that cycle, and stops that land while the callback is
already waiting, only join the list. The callback invalidates subscriptions in
each retired graph's owned output, error and recordable trees before the next
engine cycle, even when physical slot reclamation is delayed. The stop cycle
remains readable. Disposing a retired header unlinks it, so a slot
reconstructed at the same address never meets a stale expiry, and a root
header detaches whatever is still linked when it is destroyed. The executor's
notification queue holds one erased callback per root per cycle at most; this
is not an allocation-free stop claim, only a per-cycle rather than per-graph
one. A stopped graph is terminal: reuse disposes and reconstructs it, following
the Spec's stopped-to-dispose transition; restarting the stopped object is not
supported. Ownership traversal does not follow REF values or captured input
links, so an exported reference to a parent producer keeps the parent's
lifetime. Endpoint kinds are prepared in the graph context, without a name or
schema lookup during expiry. Final root teardown does not queue future expiry
work. The C++ testing mock supports the same FIFO-before/LIFO-after
notifications through its manually evaluated root lifecycle, including the
root clock update at each cycle. Repeated manual or externally driven
evaluations at the stop timestamp retain the removal-cycle observation. The
callback alternates across the after and before queues until the root clock
advances past each entry's stop time, never re-enqueuing into the queue
currently being drained; entries stopped at different times expire at their
own boundaries from the same list. The callback holds a non-owning root view;
root stopping or already stopped drops it without leaving future callbacks.
This implements the removal-cycle readability and subsequent expiry in
``external/hgraph_spec/runtime/graph.md`` (GRF-25) and
``external/hgraph_spec/runtime/time_series.md`` (TS-23).

Map normally mirrors the authoritative key-set slots directly. If the bound
key-set handle itself is replaced, the replacement may reuse the same slot ids
before the old handle can emit erase callbacks. Map therefore alternates two
``InPlaceGraphSlotStore`` banks for that case: it stops the children whose key
left, retires the old bank, moves the children whose key stays into the inactive
bank, and destroys the retired bank only on a later evaluation time. After such
a move either bank can hold an entry in the other's memory, so the node destroys
the entries of both before it releases either. This is the dynamic counterpart of the
switch A/B protocol and does not introduce per-entry graph payload allocations.

Steady-state nested evaluation avoids temporary pointer bookkeeping. Boundary
paths are traversed as spans, forwarding-chain cycle detection uses constant
storage, mesh reuses its rank-order vector after capacity growth, and the
currently evaluated mesh key is a borrowed ``ValuePtr``. Event-driven key,
dependency, and capacity growth can still allocate; scanning an unchanged
nested graph does not.


Boundary compilation: placeholders, not stubs
---------------------------------------------

A sub-graph's time-series parameters are compiled as **boundary placeholder
sources** — a ``WiringPortRef`` source kind (``BoundarySource{arg_index, path}``)
alongside peered/structural/null. ``compile_subgraph<G>`` runs ``G::compose``
against a fresh ``Wiring`` whose ``Port`` parameters carry boundary sources;
``Wiring::finish_subgraph`` then runs the ordinary rank pass and converts every
boundary-sourced input edge into a ``NestedGraphInputBinding``
(``source_path = {arg_index} + path`` from the outer node's input root,
``target`` = the child node input endpoint). The returned output port becomes the
``NestedGraphOutputBinding`` (root forwarding).

**No stub nodes exist at any layer.** The 2603 RFC's Option B (keep wiring-stub
nodes, compile them away) assumed Python-side stub wiring nodes; since the C++
wiring core owns boundaries, we adopt the RFC's own "cleanest end state"
(Option C) directly: boundaries are wiring-only values, compiled into binding
specs at ``finish_subgraph``.

A boundary source composes with the rest of wiring uniformly: it can feed any
child node input directly or appear as a child of a structural source (the
binding target path is extended into the structural slot).

**Fresh internal REF observations.** Graph preparation records internal edges
that adapt an ordinary endpoint to a REF input. Instantiating the adaptation
creates its designation before the child starts; its construction timestamp
must not suppress the first observation when that child starts in a later
engine cycle. Activation samples these input positions once and schedules
their active consumers in rank order. This uses the existing sampled-input
contract (TS-14), without changing the scalar producer's timestamps or making
input activation itself schedule work (TS-8). Already REF-typed sources retain
their normal publication and equal-designation behavior (TS-16). The prepared
edge recipe avoids schema tests or name lookup during steady-state evaluation.
Checkpoint preparation uses ``clear_restored_schedule`` to suppress this fresh
sampling for each selected restored node before any start hook runs. A cold,
per-node bitmap, allocated only for graphs with ordinary-to-REF edges,
leaves unselected nodes' first observations intact and is
discarded after startup. Restored REF input clocks survive unchanged; real
publications at the restart boundary still schedule active consumers. The
coordinator's existing post-start activity and schedule restoration remains the
authority for those new events. Bitmap initialization and node marking keep
restore preparation linear in graph size, alongside the prepared edge pass.

Generic structural delta projection keeps each child's input-link facade.
Unwrapping directly to a producer would discard the sample timestamp when an
exported REF tree changes one retained child. TS/REF leaf delta callbacks are
selected during type preparation; a sampled leaf contributes its current
value at the sample time, while an unchanged child contributes only its
producer's actual delta. Sampling leaves producer clocks unchanged.

**Pass-through outputs (``alias_parent_input``).** A sub-graph ``compose`` may
return a boundary input directly. This compiles to the ``ParentInput`` output
binding kind: at runtime the outer node's forwarding output aliases whatever
upstream output the outer *input* is bound to (re-resolved each cycle, cleared
while the upstream is unbound). This is the RFC's ``alias_parent_input`` mode
and is what identity children of ``map_`` and component-style wrappers rely
on. ``switch_`` / ``dispatch_`` branches instead get a child terminal, so every
branch uses the same terminal protocol. That terminal is the structural-REF
node over the returned input (``graph_wiring_detail::reference_terminal_builder``).
It publishes a reference to whatever the input is bound to: the upstream output,
a composite over the upstream fields, or the upstream token when the input is
itself a ``REF``. The switch then republishes that reference (``RefCopy``, see
"``switch_`` output modes"). A value-copying terminal would give the passed-through
series a new identity. A consumer re-pointed between the switch and the input it
passed through would then see a different reference and re-tick a stale value;
hgraph sees the same reference and does not.

**Forwarding links are transparent parents.** Views projected THROUGH a
forwarding link (a nested map's output operating on its element, a child
reached by ``at_slot`` on a link-backed dictionary) stamp the accessing
link view as the child's ``TSParentLink``. A child-modification
notification arriving at a link therefore delegates to the TARGET: the
target's per-slot delta bits, its own tracking record, and its parent
chain all fire exactly as if the child had been reached through the
target directly, while the generic notify path separately records the
link's own tracking and continues the link's chain (node scheduling).
Without this delegation a nested container's writes join the outer
delta window structurally but never mark the inner modified surface -
the nested map-in-map case (TSD elements that are themselves TSDs,
enabled by the storage-stability ruling) depends on it.

**Outer-port capture (auto-import).** A sub-graph compose body - most
commonly a Python lambda handed to ``map_``/``switch_`` - may reference
ports of the ENCLOSING wiring (closure capture: ``map_(lambda x: x + c,
ts)`` where ``c`` is an outer port). During ``finish_subgraph``, a
peered source whose producing node does not belong to the sub-graph's
wiring is a CAPTURE: it converts to a fresh boundary argument appended
after the declared inputs (deduplicated by source identity), and the
compile result reports the captured outer ports in
``CompiledSubGraph::captured_inputs`` (parallel to the appended
boundary indices). The CALLER binds them: ``nested_`` / ``try_except_`` append
ordinary inputs, branch operators retarget them onto shared switch/dispatch
slots, and ``map_`` / ``mesh_`` append pass-through (broadcast, never
multiplexed) inputs. Captures are deduplicated against existing outer slots.
Named contexts use this same mechanism when a child lookup resolves a port
published by an enclosing ``Wiring``. Fixed structural captures preserve their
shape and cross leaf by leaf. A plain ``finish`` (root graphs) reports a
foreign source as an error - captures only make sense across a sub-graph boundary.
Captured producers contribute no rank edge inside the child (they rank
in the OUTER graph; the child sees them as boundary inputs).

A service implemented by an enclosing graph follows the same rule. Its endpoint
in the child is reported in ``CompiledSubGraph::external_service_inputs``, and
each projection of it that the child reads (one field of a bundle, a key set)
is a further entry with its own ``source_path`` and boundary index. The caller
projects it with an ordinary edge, which follows the endpoint's ``REF``.

**Structural boundary args.** An outer structural initializer
(``nested_<G>(w, {a, b})``, or named TSB form) is mirrored into the child
compile as a structural source whose **leaves are boundary refs**. The child
consumer's input endpoint therefore derives as non-peered with bindable leaf
slots, and ``finish_subgraph`` emits one leaf-wise input binding per peered
leaf (null leaves stay unbound) — the runtime binds each leaf position, which
is the only bindable granularity (``is_bindable`` = target-link position).

**REF adaptation uses endpoint negotiation, not another binding mode.** Input
and output schema compatibility is REF-transparent.  If an outer plain source
feeds a child ``REF`` parameter, the outer nested-node input requests the
declared ``REF`` schema and the normal to-REF output alternative supplies the
boundary handle.  The inverse path requests a plain schema from an outer
``REF`` source and receives the normal from-REF alternative.  Structural
initializers targeting a ``REF`` first compose into the same structural REF
node used by ordinary wiring.  Child-produced ``REF`` outputs are forwarded
unchanged; a plain outer consumer performs the inverse negotiation on that
forwarded endpoint.  Rebinding therefore retains the standard sampled,
EMPTY, and target-tick semantics without a nested-graph-specific reference
object or copy.

An idle child may still be on its previous evaluation time when a reference
retargets during a later parent cycle.  Nested schedule push delegation clamps
that notification to the parent's current time before recording it in either
graph.  This makes the newly sampled target visible in the current cycle and
prevents a stale child clock from attempting to schedule the parent in the
past.

A child gets one pass in a cycle. A notification for now can still reach a node
that this pass has already gone by: the child has completed, or it is paused and
the node is behind its cursor, or the child did not run and the graph of its host
has gone by the host. The notification is then recorded for the next
cycle, as feedback is (:doc:`mesh`, "pause / resume"). Recorded for now, it would
take the place of the child's later wake and be discarded with the parent's
completed pass, and an alarm set for a later cycle would never fire
(hgraph#2432). A node that is still ahead of the pause keeps its notification
for now, because the resumed pass reaches it. A child paused at its first node
has gone by none (hgraph#2613). That does not change the child's
next wake, which holds later times only.

Rejected explicitly at compilation, with a clear error:

- error / recordable-state roots as the sub-graph output;
- structural (non-port) sub-graph *outputs*;
- seeding ``GlobalState`` inside an isolated sub-graph ``compose`` — nested
  graphs delegate global state to the **root** graph at runtime, so a private
  sub-graph-seeded store would be silently discarded; seed it on the outer
  wiring instead. The explicit deferred ``Wiring::live_subgraph`` path used by
  deferred ``switch_`` and ``map_`` instead borrows the root's live store and
  permits those operations at activation.


``nested_<G>`` — the wiring entry
---------------------------------

``nested_<G>(w, ports..., scalars...)`` (compose-parameter order, same call
shape as ``wire<G>``, including ``{…}`` structural initializers) compiles ``G``
and adds **one** ``single_nested_graph_node`` that owns the child graph:

- outer node input schema = un-named TSB over the boundary arg schemas (field
  per arg, in order); output schema = the sub-graph output schema (forwarding
  at the output root, or the ``ParentInput`` alias for pass-through);
- scalar arguments are baked into the compiled child nodes (they configure the
  child graph), and additionally folded into the outer node's interning key —
  so two ``nested_<G>`` calls with equal inputs **and** equal scalars dedup to
  one nested node, distinct scalars do not. Interning is **lazy**: the child
  ``GraphBuilder`` and its program-lifetime node context are only created on an
  intern miss (the deferred-builder ``Wiring::add_node`` overload), so deduped
  calls leak nothing;
- a sink sub-graph (``compose`` returns ``void``) wires as a nested sink node
  (not interned, like every output-less node).

Scheduling follows the existing substrate: child start can schedule the parent
from the child's cached ``next_scheduled_time()``, and child evaluation
propagates the cached next time to the parent before the nested evaluation
block returns. A source-only sub-graph therefore drives the outer graph
(proven by ``tests/cpp/test_nested_wiring.cpp``). Child-driven **push**
propagation covers a child node scheduled by notification while the parent is
idle.

Tests: ``tests/cpp/test_nested_wiring.cpp``.


Higher-order constructs are operators
-------------------------------------

``reduce``, ``switch_`` and the current ``map_`` subset are **ordinary
operators**, not bespoke wiring functions. This mirrors the ``release/0.5``
direction (``map_`` is an ``@operator`` whose old implementation became the
default registered overload): the default implementation is one registry
candidate, the future dynamic kernels (e.g. ``reduce`` over ``TSD``) are
further overloads of the same name, and user specialisations — including ones
gated on the supplied function's identity via ``requires_`` — are selected by
the standard best-match machinery. The callable argument is the ``WiredFn``
scalar (``fn<X>()``; see *Operators > Higher-order operators*). Their markers
and default overloads live in their own ``lib/std`` family files
(``operators/higher_order.h`` + ``impl/higher_order_impl.h``) — there is
nothing special about them now that sub-graph compilation is standardised.


``reduce``
----------

``reduce(func, ts[, zero])`` reduces a time-series **collection** into one
time-series with the (associative) combiner — any wirable function: an
operator (``add_``), a node, or an ``(lhs, rhs)`` sub-graph (flattened at
every reduction node). The operator's contract covers any collection kind
(``TSL`` / ``TSD``; ``TSS`` once supported) — each kind is its own registered
overload selected by pattern rank. Fixed and dynamic ``TSL`` plus ``TSD`` use
the same native associative reduction model.

The associative forms have two arities. The number of **currently valid/live
values**, not a collection's capacity, determines the result:

- ``reduce(func, ts)`` supplies no zero. Empty input remains invalid, a
  singleton returns that value without evaluating ``func``, and two or more
  values are reduced with ``func``;
- ``reduce(func, ts, zero)`` wires the scalar as ``const(zero)`` at the element
  schema (a live time-series zero is also supported). Empty input publishes
  ``zero``; a singleton evaluates ``func(value, zero)``; with two or more live
  values, only those values are reduced and ``zero`` is not an operand.

.. note:: Compatibility deviation

   The previous Python implementation inferred an operation-specific zero when
   it was omitted and used zero/default leaves for unset fixed-``TSL`` slots.
   hg_cpp deliberately does neither. Omission means **no zero**, and unset list
   slots do not participate. Code that requires an empty value must supply one
   explicitly and account for its documented singleton application.

   The same valid-value rule applies to dynamic ``TSD`` inputs. A mapped key
   can be live before its child has produced a valid value (a phantom slot).
   hg_cpp reduces the valid subset and may therefore publish an intermediate
   aggregate; released hgraph can remain invalid until every live keyed slot
   has a value. Once those values are valid, the aggregates are identical.
   This avoids making results depend on keyed capacity or service latency and
   is an accepted deviation (issue #95), pinned by the mapped-service tests and
   the bounded ``valid-subset-reduce`` parity-family relation.

``reduce(func, ts, zero_ts, is_associative=false)`` selects the ordered form.
It requires a live time-series ``zero_ts`` and always lays out a left fold,
including for four or more elements. Invalid positions still use
``default(ts[i], zero_ts)``; once an element is valid, changes to ``zero_ts``
do not disturb that position.

Element access works on any source kind: a peered output path, a structural
child, or a **sub-graph boundary** (so ``reduce`` composes inside a sub-graph
``compose`` over a boundary TSL). Compatible scalar lifted kernels retain a
single-node fast path for fixed ``TSL`` inputs; all other associative forms use
the runtime tree below. The fast path is a **full O(N) recompute per tick**
(no modified gating) with O(1) retained state, whereas the tree is incremental
with up to N−1 live combiners — the fast path trades per-tick work for zero
nested-graph machinery, which wins at the fixed sizes it is selected for.

Tests: ``tests/cpp/test_reduce.cpp`` (including a user overload gated on the
wired function's identity, mirroring ``release/0.5``'s ``test_map_overload``).


Associative ``reduce`` runtime
------------------------------

The native kernel is one **runtime node** owning a balanced binary tree of
combiner child graphs over the live keys of a ``TSD`` or valid children of a
``TSL``. This section is derived from the earlier 2603 design record and
reconciled to the current substrate; where the two differ, this section is
authoritative.

**Vocabulary reconciliation** (2603 → current): ``ChildGraphTemplate`` /
``ChildGraphInstance`` → ``CompiledSubGraph`` (compiled once at wiring from
the ``WiredFn``, two boundary args ``(lhs, rhs)``) / ``GraphValue`` via
``make_nested_graph``; ``OutputLink`` root publication → the node's
**forwarding output** + ``bind_forwarding_output_to_source``;
``StablePayloadStore`` + per-graph slabs → two stable in-place combiner banks;
``MapViewDispatch`` slot observers → **current-key
reconciliation** when the TSD input modifies, re-points, becomes invalid, or
is first observed. Dense leaf positions intentionally do not mirror source key
slots: compacting the leaves is what keeps the live combiner count at ``n-1``.

**Core decisions kept from 2603** (the load-bearing ones):

- **Leaves are aliases, not child graphs.** A leaf position references a live
  source element output (``tsd.at(key)``); only **internal combine points**
  instantiate the combiner child graph, and only when **both** subtrees are
  non-empty, except for the singleton root described next. ``n`` live values
  normally cost at most ``n - 1`` live combiners.
- **``zero`` is only an empty/singleton input, never tree padding.** With no
  live values the output forwards to a supplied zero or remains unbound. With
  exactly one value and a supplied zero, the default policy
  (``combine_singleton_with_zero = true``) owns one root combiner bound as
  ``func(value, zero)``; when zero is omitted or empty-only
  (``ReduceZeroPolicy::EmptyOnly``), the output aliases the value directly and
  no combiner exists, so a late or invalid identity does not stall a valid
  singleton. With two or more values the zero is completely excluded from the
  tree. A zero tick therefore schedules work only in the combined-singleton
  state, with one exception: while the collection is empty the output *is*
  the zero, so a tick of the zero re-resolves the published output.
  A bundle or fixed-list zero behind a ``REF`` reaches the node as the from-``REF``
  alternative, whose root handle stays put while its fields follow the
  reference; the node therefore cannot tell a move from the root and re-binds
  the output leaf by leaf on every zero tick (hgraph#1928, the ordered form's
  rule in hgraph#1927). A bind to the producer a leaf already follows is a
  no-op, so a data tick of the zero publishes nothing extra. For both
  non-keyed and keyed (``TSD``/``TSS``) outputs, the published root is that
  endpoint (``ForwardingSourceMode::PreserveEndpoint``), not the producer it
  currently shows, so a designation that moves between outputs that have not
  published reaches the output through the link without a node tick, and the
  withdrawn target's later publication is not reachable (hgraph#1974,
  hgraph#1986; ``forwarding_chains.rst``, T3, R4-F2, TS-17, REF-WITHDRAWAL).
  Once a keyed root switches endpoints and activates the stable
  ``publication_snapshot``, the snapshot keeps the root endpoint and resolves
  the live producer on demand (reconciling fully whenever that producer
  changes), so post-snapshot quiet moves never publish from a withdrawn
  target either.
- **Dense leaves over a power-of-two capacity.** ``key ↔ dense leaf``
  mappings; erasing a key moves the **last** live leaf into the vacated
  position (bounded rebalancing). Internal nodes are heap-indexed
  (``0`` = root, children of ``i`` at ``2i+1`` / ``2i+2``), so deeper nodes
  have higher indices. Alongside ``dense leaf → source slot`` the storage
  keeps the inverse ``source slot → dense leaf`` array: a TSD slot is stable
  while its key lives and a TSL index is its own slot, so a modified source
  slot names its leaf without hashing its key (a key equality check guards a
  slot reused between visits; the key index remains the fallback). The
  per-tick reconcile walks the modified slots once, resolving each leaf
  through that array and recording it for the evaluation paths, where the
  position pass previously walked the same slots a second time with a hash
  lookup each; together those were two hash probes per ticking key per cycle
  (2026-10-10 profile). Beside the handle, each dense leaf of a lifted
  reduce records a **leaf route** (``LeafRoute``): the element's native
  value memory and tracking record when it is a direct native atomic of the
  kernel's operand type, and whether the slot output is that element itself
  (``direct``, no forwarding link in between). The modified-slot walk takes
  a direct, valid route as a value tick without building the slot view,
  resolving forwarding or walking the alive-at chain — a direct element
  cannot re-point while its key lives and its validity is its tracking
  record — and falls back to the full resolution for forwarding slots, new
  keys and elements that lost their value. The route is refreshed wherever
  the source handle is (adds, re-points, full reconciles, checkpoint
  restore) and moves with the leaf on compaction.
- **Aggregate resolution** (per position): empty leaf → ``Empty``; live leaf
  → ``Leaf``; internal: both children empty → ``Empty``, exactly one
  non-empty → alias that child's aggregate, both → ``Node`` (the combiner).
- **Kernel combiners.** When the combiner resolves to a binary lifted scalar
  kernel (every standard arithmetic/min/max/and/or operator over scalar
  elements), the internal combine points are **plain partial-sum cells**
  (RFC 0047): one value of the kernel's result type per position plus a
  live byte (the combiner inventory) and a valid byte (the cell holds a
  computed partial), and no combiner child graph is constructed, bound,
  started or scheduled — the combiner banks stay empty. A due cell reads
  its two child aggregates as values (a leaf's element through its leaf
  route — a validity test and a load — a child cell's partial, or the
  zero) and assigns the kernel's result into its own cell
  (``evaluate_lifted_cell`` → ``LiftedKernel::eval_assign``): no mutation
  scope, no tracking and no observers below the root. A dense tick (half
  the leaves or more modified) evaluates the full descending position list
  instead of marking each modified leaf's ancestors: an untouched cell
  recomputes the same partial, and an untouched graph combiner is gated by
  its own schedule, so the result is the same either way. The tree shape and
  the deepest-first order are exactly those of the child-graph form, so the
  kernel's own ``associative`` flag does not gate the selection: that flag
  only guards the re-associating single-node fixed-``TSL`` fast path above,
  while this tree is already the caller's ``is_associative=True`` contract.
  Before 2026-10-07 the gate also required the flag, which
  ``scalar_add``/``scalar_mul`` deliberately leave false for signed and
  floating types; a ``reduce(add_, tsd, 0)`` over ``TS[int]`` therefore ran
  one nested graph per combiner and cost the same as a user-written graph
  combiner (bake-off: 0.22 µs per key tick). Until 2026-10-10 each kernel
  combiner still owned an unstarted nested graph whose lifted output was
  the partial-sum cell, written through a mutation scope per evaluation.
- **Kernel root publication: one identity for every shape.** A lifted
  reduce publishes through the field-held ``publication_snapshot`` from its
  first publication on: the node's forwarding output targets the snapshot
  for the rest of its lifetime, and the tree root (its cell on the cell's
  write), the single element (on the element's tick) and the empty root
  (the zero on its tick, or an invalidation without one) are **copied** into
  it rather than aliased. A root whose identity changed — another element,
  a re-pointed zero, a tree in place of an element — publishes its current
  value at the end of that cycle even when nothing ticked, which is the
  sampled re-point contract the forwarding alias used to express. The
  store is the ``Out<TS<T>>::set`` commit (typed native store plus
  ``record_modified``) when the snapshot's representation matches, the
  erased copy otherwise. A consumer that resolves the forwarding chain (a
  nested binding, a reduce's own leaf tracking) therefore sees one source
  identity for a lifted reduce through every key count instead of a
  re-point per shape change, and the node itself has one publication path
  instead of the alias, the keyed transition and the stable output; the
  graph-combiner form keeps the direct aliasing described below.

**Binding discipline (the map_ lesson, restated):** value ticks normally flow
through standing bindings: a leaf tick notifies its combiner's child node
directly (the input is bound to the upstream element output), the combiner's
output tick notifies its parent combiner, and the cascade resolves within one
evaluation pass by processing combiners **deepest-first** (descending heap
index — a parent has a lower index than its children, so it evaluates after
them). When the TSD root modifies or re-points, v1 conservatively reconciles
the current key set and refreshes live combiner/root bindings; this covers
ordinary add/remove deltas and forwarding/REF retargets, including same-key
different-source retargets. When a combiner has captures, the child schedule
observer adds due combiners to the same deepest-first pass. A captured
reference's target can schedule a combiner while the collection or zero
also changes. Re-binding samples held values (``bind_output``
notifies on valid-source binds), and a root **re-point to an already-valid
source is a tick of the reduce output at the publication time** (the aliased
value changed without the target writing — ``mark_modified`` through the
forwarding link), per the sampled-runtime contract.

**v1 simplifications (recorded, with the refinement path):** structural
events recompute the internal bindings in one ``O(capacity)`` pass (per-path
dirty propagation is the refinement); ``leaf_capacity`` is monotonic
(conservative shrink is the refinement). Structural recompute is **three
phases ordered so a link is never bound to or unbound from a dead target**:
create needed combiners deepest-first (parents can reference fresh
children), bind every live combiner and publish the root while every old
target is still alive, then retire displaced combiners **root-first**
(ascending heap index — a doomed parent unbinds from its still-alive doomed
child; the same teardown-direction reasoning as the ``map_`` storage-plan
ordering, and also the explicit ``ReduceNodeStorage`` destructor order).
Retirement stops the displaced graphs but preserves one previous generation
through the current engine cycle; a later-time reduce evaluation destroys that
generation before reconciling again, after dynamic consumers have moved off the
old root. Capacity growth alternates between two stable banks, so both the new
tree and the stopped previous tree have fixed addresses without per-combiner
heap allocations. At final node disposal the previous generation is destroyed
before the active generation: a stopped retired parent can still retain a target
handle to a surviving current child output, so the retired subscriber must die
before that producer.
When a keyed root of a graph-combiner reduce first changes source, publication
moves to one stable output owned for the remaining lifetime of the reduce node
(a lifted reduce publishes through that output from the start, see *Kernel
root publication* above). The old root is copied
before stop and the stable value is reconciled after the new root evaluates.
This lifetime is required because downstream ``REF`` values can retain child
endpoint identities after the transition cycle; recycling a temporary
snapshot would leave those references pointing into freed slot storage.
Ordinary evaluations copy only the source's modified and removed TSD slots (or
added and removed TSS slots). A later root-identity change performs one full
reconciliation. Same-capacity changes publish only logical differences, while
capacity-bank changes preserve sampled-rebind behavior by marking every live
TSD child modified (a TSS publishes its structural sample).
The node's own output is a forwarding endpoint linking either into a live
combiner output or the field-held stable publication output, so the reduce
field uses the default *before-output* plan placement (the
``nested_``/``switch_`` direction). The forwarding output is destroyed before
the field and therefore detaches before the stable publication storage dies.

**Exception / unwind policy:** reduce rebuild failures are not intended to
recover and continue execution. If child construction, binding, starting, root
publication, or evaluation throws, the exception propagates to the graph
evaluator; an outer error-capture policy may catch it, but the graph is
considered failed and should be stopped. The nested node must still be safe to
stop and destroy after such an unwind: all link mutations and retired-child
handling must preserve pointer stability, keep old targets alive until
subscribers have moved off them, and use rollback/cleanup guards so no input
subscription or forwarding output is left pointing at dead child storage. Future
optimisations to the rebuild path must keep that stop-after-failure safety
property even if they make the key/combiner update more transactional.

**``TSS`` leaves:** a ``TSS<K>`` collection has no per-element child outputs, so
each live dense leaf owns a pointer-stable ``MappedKeySource`` presenting its
scalar key as ``TS<K>`` (bound at the cycle the element joined the set). When a
set element is removed or the set re-points/withdraws, its synthetic leaf source
moves into ``retired_set_leaves`` and stays alive through the retirement cycle
alongside ``previous_generation`` before being destroyed after retired combiners
unbind; on node teardown, all combiners destroy before live or retired set leaf
sources. Component checkpoints persist each set leaf's ``last_modified_time`` and
expose the synthetic leaf sources through ``visit_reduce_checkpoint_endpoints``
so restored singletons and combiners keep their exact modification history and
reference locators.

Runtime: ``runtime/reduce_node.{h,cpp}``. Tests: ``tests/cpp/test_reduce.cpp``,
``tests/cpp/test_compiled_reduce_mesh.cpp``, and
``tests/cpp/test_reduce_checkpoint.cpp`` (fixed/dynamic ``TSL``, ``TSD``, and
``TSS`` cases, including every zero cardinality and policy).


Ordered ``reduce`` over contiguous ``TSD[int, E]``
--------------------------------------------------

``reduce(func, ts, zero, is_associative=false)`` is a distinct native nested
node. ``zero`` is a live time-series initial accumulator ``A`` and ``func`` is
compiled once as ``(A, E) -> A``. This permits the accumulator/output schema
to differ from the collection element schema. Empty input forwards ``zero``;
otherwise child ``0`` consumes ``(zero, ts[0])`` and child ``i`` consumes the
previous child output and ``ts[i]``. Children evaluate from lowest to highest
index so a tick settles the complete suffix in one parent pass.

The current ordered kernel deliberately accepts only a self-contained binary
combiner with a real child output. Combiner captures and pass-through outputs
are rejected at wiring time; express those advanced cases in C++ or make the
additional inputs explicit before reducing.

The input key set must be exactly ``0..n-1``. Negative keys and holes are
wiring/runtime errors rather than an arbitrary dictionary ordering. Python
``TS[tuple[E, ...]]`` uses the existing native enumerated-TSD conversion and
then this same ordered kernel; it is not a second Python reduction runtime.

The chain is **extended and truncated at its tail, and nothing else is
touched** (corrected 2026-09-18). The input is an ordered list, so only its
tail can change: growing constructs, binds and starts the new links alone;
shrinking stops the removed links alone. No surviving link is rebuilt, rebound
or restarted, so its state survives a change of length. This is the contract
of the reference implementation
(hgraph 0.5, ``PythonTsdNonAssociativeReduceNodeImpl._extend_nodes_to`` /
``_erase_nodes_from``), of which this node is the native form.

An earlier version built a complete replacement chain in a second bank on
every change of length. That reset every link's state and made a list grown one
element at a time cost the square of its length -- growing to 4,000 elements
took 10.3 s and now takes 12 ms, at a flat ~3 µs per element. Four things keep
it linear, and each was separately quadratic before:

* **Links live in one ``InPlaceGraphSlotStore``**, slot = position. A truncated
  tail is stopped at once but destroyed only on a later evaluation, because the
  node's output and anything sampled this cycle may still read its last link;
  stop-before-destroy and tail-first teardown hold as before.
* **Each link caches what it publishes**, resolved when it is bound, so binding
  link *n* to link *n* - 1 never walks the chain.
* **A link is rebound only when what it is bound to has moved**: the collection
  or the zero re-pointed (every link, which is inherent), or an element was
  removed and put back in the same cycle (that link and everything after it,
  since they may publish something different). The collection is identified
  by its effective target, followed through forwarding endpoints, and elements
  are projected from that target. A rebound link samples its new sources and
  keeps its state, so the due links refold from the zero, in index order, in
  the cycle of the move. The first selection also samples already-published
  members when it builds the chain. A collection that merely ticks rebinds
  nothing. Value changes and live-zero ticks use the standing bindings.
* **Only due links are visited.** A link is scheduled by its element or by the
  link before it, and its graph reports that through the child-schedule
  observer; the node keeps a heap of due link indices and visits those in
  order, rather than asking every link whether it is due. Schedules a link makes
  while it is itself evaluating are not observed, so they are pulled after it
  runs, exactly as the keyed map does.

The output forwards to the last link, or to the zero while the chain is empty
(the *tail*). How it binds depends on what the tail is
(:doc:`data_structures/forwarding_chains`, T1 and T2):

* A zero, or the accumulator the combiner returns unchanged while every link
  before it does the same, is resolved: each output leaf binds to the producer
  behind any alias (a from-``REF`` alternative, an outer forwarding endpoint).
* Anything else the combiner returns is followed as the endpoint it is and
  never resolved, so a later move inside the link reaches the output. That is
  the combiner's own output, forwarding endpoint or ``REF`` included, and a
  member it returns: an element of the collection is an endpoint too, such as
  the output of a ``map_`` of ``if_then_else``. A combiner that returns its
  accumulator shows what the link before it shows.

When the output is bound, or moved, between outputs that have not published,
no data tick says so, and it is no modification, so no consumer wakes. The
output sends its observers ``designation_moved``, which ``Notifiable`` ignores
unless overridden; a reduce that takes this one as its zero overrides it and
leaves the old producer (T3).

Ordered reduce watches every forwarding leaf on the zero's alias chain, and
the reference that owns each, so a change of designation wakes it even when
the zero's targets have not published or a bundle or fixed-list zero has no
value tick (T3). Withdrawing a zero sends the notification a direct ``REF``
withdrawal sends, for every leaf kind (T4); a window or dynamic list then
reads invalid and unmodified (hgraph#1934). The previous published producer
remains bound until the fold selects its final tail for the cycle, so a
keyed transition compares against the keys that were actually published (T5).
After a collection re-point, each quiet valid leaf of an output that forwards
to an outer input is sampled, as when two empty collections forward the same
zero; a keyed leaf already following that producer is sampled in place
(``resample_forwarding_target``), because a rebind to the same endpoint is no
move (P6). The sample belongs to the cycle that makes it: a keyed link that
resamples shows every key added and none removed, and does not replay the
removals of an earlier cycle's move. A combiner's own output follows its usual publication rules,
including filtering and deduplication (T6).

The length and the ``0..n-1`` key contract are checked from the change, not by
walking every key: the keys are distinct and non-negative, so they are exactly
``0..n-1`` as soon as none is ``n`` or more, and only an added key or a key in
the removed tail can break that. A first bind or a re-point walks the keys once.

``InPlaceGraphSlotStore`` grows to exactly the capacity it is asked for,
copying its slot table and allocating one block each time. A node that grows an
element at a time must therefore request capacity geometrically; the ordered
chain and the list map both do.

Runtime: ``runtime/ordered_reduce_node.{h,cpp}``. Tests:
``tests/cpp/test_reduce.cpp`` -- including the link start/stop counts that tell
a kept link from a rebuilt one, and the ``[ordered-reduce-scaling]`` benchmark --
and ``python/tests/test_python_authoring.py``. Re-pointed collections and
zeros: ``tests/cpp/test_compiled_reduce_mesh.cpp``, whose re-point benchmark
carries the same tag.


Scheduling delegation
---------------------

The RFC's clock invariant — *the parent must wake no later than the child's
next scheduled work* — is realised as two halves folded into the existing
graph ops (no separate engine/clock object; see the recorded decision):

- **Pull** (nested graph evaluation in ``graph.cpp``): child graph evaluation
  maintains a cached ``next_scheduled_time()`` as it scans and evaluates child
  nodes. Before the nested evaluation block returns, it schedules the parent
  node at that cached time. ``single_nested_graph_propagate_schedule`` remains
  for the start path because child start can schedule work before any child
  evaluation block exists.
- **Push** (``nested_schedule_node_impl`` in ``graph.cpp``): any
  ``schedule_node`` recorded on a child graph **while it is idle**
  (``started && !evaluating``) immediately schedules the parent node at the
  same time — the path a notification or wall-clock alarm takes between
  parent evaluations, and the safety net the keyed operators (``switch_`` /
  ``map_``) rely on when a child is not evaluated every parent cycle. The
  push is deliberately gated off during child evaluation (pull covers it, and
  pushing mid-evaluate would schedule a spurious extra parent cycle) and
  while the child is stopped. The push resolves the parent's graph **once**
  per call (``NodeView::graph()`` goes through the node ops table); the
  2026-10-07 bake-off profile put this function at about 17% of a dense
  keyed-``map_`` run, and it used to resolve the parent graph twice (clamp,
  then schedule). The child-schedule observer receives, besides the time, a
  ``due_now`` flag that the push derives from the clamp it has already made
  (``when == parent evaluation time``). A keyed parent uses it to record a
  current-cycle child as a **bit in a due-now slot set** instead of a heap
  entry: on a keyed source write every element notifies its child while the
  map is idle, and the heap cost two ``O(log n)`` operations per child per
  cycle (plus a clock lookup per push in ``mesh``) for a set whose order is
  irrelevant. Future deadlines keep using the heap; the bit set is drained
  into the evaluation candidates at the start of the next map evaluation, and
  removal of an entry clears its bit. A bit raised while the map is evaluating
  names a child that this pass has not run (one that has run is due in the next
  cycle), so the map runs it before the pass ends (hgraph#2334).

The push tells a keyed parent *when* but not *which child*. For ``map_`` and
``mesh_`` that identity matters: both operators keep sparse child worklists,
and a child due purely by its own internal schedule (a service response
delivery, a scheduler alarm) must be merged with slots selected by an outer
tick. The push half therefore also invokes an optional per-child **schedule
observer** (``GraphView::set_child_schedule_observer``, installed at entry
creation with a stable per-entry ``(storage, slot)`` context), which feeds a
per-parent **schedule queue** — a min-heap of ``(when, slot)`` in the keyed
node's storage.

Every evaluation pops due slots into the candidate set; the evaluation loop's
own future child schedules push into the same queue (the pull half). At the end
of the evaluation the queue's minimum re-arms the parent once, including
deadlines belonging to children outside that cycle's sparse candidate set.
Repeated pull-side observations of the same child deadline are coalesced;
push-side observations remain distinct because different internal nodes may
schedule different times. Queue entries are otherwise lazy: a rescheduled,
stopped, or removed slot pops harmlessly because both the current per-child
deadline and the child's due-ness are re-checked. Current-cycle entries
observed after the initial queue drain are discarded before the parent is
re-armed, so they cannot hide a later deadline.

**A failed pass** (hgraph#2252). A captured failure ends a pass before the
nodes ranked after the failing one run, and those nodes may host nested graphs
with work due in that cycle. The capturing host (``try_except_``, or ``map_``
for a captured key) calls ``GraphView::finish_failed_evaluation`` on the graph
it evaluated. That cleanup (``retire_failed_pass`` in ``graph.cpp``) handles
each node in the graph in turn:

- it advances the node's scheduler and clears its notification, so a due alarm
  or input wake is retired without running the handler;
- it takes every child registration of that node due by the failed time out of
  the parent's ``child_wakes`` tree and applies the same cleanup to the child
  graph, then to that child's own due children at every depth;
- it registers each child again at the child's rebuilt next deadline, which is
  always later than the failed time.

Nothing in such a child runs, its state is untouched, it is neither stopped nor
restarted, and its later alarms (including any it replaced or cancelled
earlier) are exactly what remains. The graph's own next wake is rebuilt
from those registrations, and the host then publishes it as after a normal
pass. A nested header records its ``GraphRuntimeContext`` once, at
construction, so the cleanup can reach a child graph from its wake registration
alone. The graph's memory is the header's address less the context's
``header_offset`` (``nested_graph_memory`` in ``graph.cpp``). The retired-graph
expiry uses the same pair, so it is the single record of where a nested graph
lives. A node with no due child
costs nothing, because its cached earliest child deadline lies after the failed
time. Each due child costs one tree extraction and at most one reinsertion,
plus one walk of its graph. The work is therefore one walk of each graph
reached, the same order as evaluating it. Before this, the cleanup detached a
due child's registration without touching the child, so a child the pass never
reached kept a stale due alarm and never advertised its later one: the run
ended at the failed time.

The cleanup calls no child schedule observer. It runs ``noexcept``, and an
observer may allocate or throw. Each keyed host keeps its own record of which
child is due instead:

- A host the failed pass never reached still holds the due entries it was given
  (heap entries or due-now bits). Its next pass drains them and rechecks each
  child's deadline, as for any stale entry. Repeated skipped passes therefore
  add nothing to its queue.
- A host whose own pass the exception interrupted had already drained them.
  ``map_`` keeps that pass's candidate slots for its next pass instead of
  clearing them. ``mesh_`` clears its candidate bitmap only when a pass
  completes, so unreached children stay candidates. ``reduce`` scans every
  combiner on the pass after an unfinished one, because the interrupted pass
  had cleared its future-schedule flag. ``ordered_reduce`` re-admits the link
  that was evaluating, which had left its due heap. In every case a recheck of
  a child that is not due only queues it again at its deadline.

A retired wake also takes the cycle's deltas with it: a key added, a source
moved or a list resized in the abandoned cycle is not reported again. Before it
retires a node's wake, the cleanup therefore calls the node's optional
``NodeOps::pass_abandoned_impl`` if that node was still due, whether it raised,
was paused or was never reached. Every keyed host implements it by setting one
flag and dropping the position at which a paused pass would have resumed. The
hook runs ``noexcept`` and only sets plain state. The host's next pass consumes
the flag and compares whole state instead of deltas (hgraph#2376, hgraph#2377):

- ``map_`` and ``mesh_`` compare the key set with their children, rebind every
  child, and publish the removals they missed. ``map_`` also erases published
  elements whose key has left, because the source may since have erased the
  slot.
- ``reduce`` reconciles every leaf and rebuilds its structure. Ordered
  ``reduce`` checks its size again and rebinds from the first link.
- the dynamic-TSL ``map_`` rebinds every child.
- ``mesh_`` also ends every wait: a parked requester is offered again, and a
  link that was not answered is asked for again (:doc:`mesh`).

**A first evaluation is kept** (hgraph#2434, hgraph#2454). The first pass of a
nested graph after its start is the exception to all of this. A node that was due
in that cycle and that the failed pass did not reach has never observed anything,
and nothing would ask for it again. The cleanup makes it due one step (``MIN_TD``)
later instead, tagged alarms included, whatever made it due: the graph's start,
the sampling of its inputs, a tick from outside or an earlier node of the same
graph. The graph wakes its host then through its ordinary registration. The rule
applies at every depth and to every host, whether the pass never came to the graph
or stopped inside it:

- A node that ran, also one that raised, has had its evaluation and loses its wake
  as above. A paused node has not finished, so it is kept.
- A node that was not due gains nothing.
- Before the kept nodes run, their valid inputs are sampled in that cycle, so they
  read what they would if the graph had started then: ``modified`` is true, and a
  set or dictionary lists every member as added, also when its source has moved or
  is an earlier node of the graph.
- If that pass fails too, the nodes that no pass has reached are kept again.
- A graph that has completed a pass is not covered.
- Nor is a graph that started in an earlier cycle and that no pass has come to
  yet: what an alarm or a tick made due there is retired as above.

The graph header's ``first_pass_from`` holds the first node that no pass has
reached yet, taken from the evaluation cursor when a pass fails, and is cleared when
a pass completes.

That pass costs one walk of the host's children, once per abandoned pass. A
host that was not due keeps its incremental path. The flag is not part of a
component checkpoint.

Each keyed host also records the child it is evaluating, in one store before the
child runs and one clear after it returns or pauses (``evaluating_slot_plus_one``
in ``map_`` and ``mesh_``, the combiner and link records of ``reduce`` and
ordered ``reduce``, the index in the dynamic-TSL ``map_``). An exception leaves
it set, so it names the child that raised, never a sibling that ran healthily
at the same time. The host view's ``failed_child_graph()`` hands that graph to
``raising_node``, which a capture uses to report the throwing node rather than
the host, once the child holds a failure mark from the current pass
(``error_handling.rst``; hgraph#2259). The record is read only on the
failure path and costs the nesting depth, not a scan of the host's children.

``map_`` keeps a sparse list alongside each candidate/due-now bitmap and
clears only the touched bits. It orders sparse candidates by stable slot;
dense updates use bitmap enumeration instead of sorting. Ordinary broadcast
ticks and independent child schedules use the child-schedule observer, so
the parent does not poll unrelated children. For ``k`` affected children and
``n`` retained slots, candidate ordering costs at most ``O(k log k)`` for
sparse updates or ``O(n / word_bits + k)`` for dense updates. A single due
child takes constant candidate-selection work. The membership bitmaps and
retained worklists use ``O(n)`` storage.

A structural-only dictionary argument observes the dictionary's key set,
rather than its value-tick surface, when the source endpoint is stable. This
retains membership and source-lifetime notifications without notifying every
lookup input for an unrelated element update. Value and delta reads still
follow the shared source. Actual assembled collection parents retain eager
child-change tracking; the node's synthetic argument bundle does not require
that aggregate tracking. Movable forwarding targets retain their existing
tracking route. Whole-value consumers remain subscribed to all value ticks.
``benchmarks/repro_map_pass_through.py`` separates whole-run costs from
steady-state update costs; the diagnostic performance suite also includes
selected and unselected shared-dictionary updates.

Map and reduce first query the sparse removed-slot iterator when reconciling
dictionary membership. If it reports no removals, they must not begin the
filtered ``removed_keys()`` range: an empty range can still test every retained
slot before reaching its end. The range fallback is only for an actual sampled
forwarding removal whose previous-source slot is not a removed current-source
slot. This distinction preserves reference transitions without adding a
full-capacity scan to ordinary value-only updates.

``mesh_`` rematerializes
and sorts only its candidate slots by dependency rank on each settle pass;
newly created dependencies and same-cycle sibling notifications join that
worklist before the next pass. A source repoint or structured boundary
retarget retains the conservative all-child rebind path. ``tsl_map`` continues
to run per-child due checks over all fixed entries and needs neither observer
nor queue.

Multi-level nesting recurses up to the root naturally. The boundary *binding*
helpers shared by all nested node implementations
(``walk_ts_path`` / ``bind_input_to_source`` /
``bind_forwarding_output_to_source``) live in
``include/hgraph/runtime/nested_bindings.h`` — no bespoke bind/unbind logic
per operator.

An evaluating nested graph always has a parent node. Missing parent state is a
construction/test setup error, not a scheduling case to branch around in the
nested evaluation path.


``switch_``
-----------

``switch_(key, cases[, ts])`` routes through **one** child graph at a time,
selected by ``key`` — an operator like the rest of the family
(``wire<stdlib::switch_>(w, key, switch_cases({{k, fn<G>()}, …}[, fn<Default>]),
ts…)``).

- **Branches are ``WiredFn`` values** (graphs, nodes, or operators). Each is
  compiled into a ``SingleNestedGraphNodeSpec`` via the function's **compile
  thunk** (``WiredFn::compile`` — the same value either inlines via ``wire``
  or compiles into a child graph; the caller chooses). All branches must
  produce the same output schema after dereferencing. If branches differ only
  in root ``REF``-ness, the switch output takes the ``REF`` shape.
- A branch can return a plain ``TS<T>`` terminal through
  ``Port::as<TS<Optional<T>>>()``. The switch borrows the same read-only
  nullable view as an ordinary node input. The terminal retains its storage
  and the switch forwards to that view or publishes a reference to it.
  The payload type must match exactly. For a deferred branch under a value
  output, set ``boundary.preserve_terminal`` so wiring reserves a forwarding
  endpoint before the branch composes.
- **A branch that passes series through publishes their reference**
  (``switch_branch_published_schema``, shared by ``switch_`` and
  ``dispatch_``). This covers a boundary input returned unchanged, and a
  composed structure whose structural-REF adapter references its fields
  (``state.copy_with(done=True)``). Such a branch contributes ``REF<output>`` to
  the rule above, so the switch takes the ``REF`` shape and copies that token.
  This is the hgraph contract, where a ``switch_`` output is always
  ``as_reference(output)``. A field passed straight through keeps the identity
  of its upstream output, and a branch change ticks only the fields whose
  series changed. A switch whose branches all compute values in nodes they own
  keeps a value output (below), as does one whose branch ends in an
  operator-authored REF terminal under a value declaration: that output
  forwards to the terminal (the request/reply branch-flip contract, issues
  #105/#117/#119/#133/#145, depends on it). A value terminal that already owns
  forwarding topology, such as a ``map_`` result, keeps it under a REF-shaped
  switch, which publishes a reference to that endpoint.
- **The key is just a boundary input.** The outer switch node's inputs are
  ``[key, ts…]``. A branch consumes outer input ``0`` as the key only when its
  first parameter is named ``key``; non-key branch binding paths simply shift
  past that outer input. Source-style branches (arity 0) take no bindings at
  all.
- **Runtime** (``runtime/switch_node.{h,cpp}``, on the shared
  ``nested_bindings`` helpers): two caller-owned graph-memory slots are
  allocated once, each sized and aligned for the largest branch that holds no
  nested graph; a branch that holds one owns its storage while it occupies its
  slot (see "Nested switches" above). On a key
  change (or any key tick with ``reload_on_ticked`` exposed as
  ``switch_cases(...).reload()``), the inactive slot is reused for the new
  branch (else the default, else a runtime error), the active branch is stopped,
  and the new branch is bound and started. The stopped branch remains in the
  previous slot until the following switch, when it is destroyed before that
  slot is reused. At most one child is running.
- **A key with no value selects no branch** (hgraph#2464, from the owner's
  answer on hgl_spec#548). When the key loses its value, the active branch is
  stopped as a change of branch stops it, and the switch's result is withdrawn
  in that cycle: a value output becomes invalid, a forwarding output is
  unbound, and a ``RefCopy`` output publishes one empty reference. A reader
  that listens is woken once and sees an invalid, unmodified input. If the
  branch had published nothing, nothing is withdrawn. While the key has no
  value the branch inputs may tick, but nothing is evaluated. The next value
  selects as the first one did: a new child with new state samples its inputs,
  even when the value is the one the key had before. The new child replaces the
  retired one in its slot. Sink and deferred branches follow the same rule, and
  a checkpoint taken in between holds no child. ``reload()`` does not change
  this. A key that ticks with the value it has keeps its branch.
- **Output ownership**: the switch has one fixed node output. Ordinary branch
  terminals are peered into it. For a VALUE branch under a ``REF``-shaped
  switch, the branch terminal instead owns its value inside its A/B graph slot
  and the switch publishes a reference to that terminal. No secondary backing
  output is allocated.
- **switch_ output modes** (``SwitchOutputMode`` on ``SwitchNodeSpec``,
  decided once by ``switch_output_mode_for`` when the node is wired; the
  runtime never re-derives it from a schema kind):

  ``RefCopy``
     the output schema is a ``REF`` (some branch publishes a reference, see
     above): the switch copies the selected terminal's reference token (a
     VALUE terminal is published as a peered reference to it; whether a
     terminal is a reference is recorded on the branch as
     ``output_terminal_is_reference``).
  ``Forwarding``
     a value output where some branch needs its terminal preserved (a
     terminal at a sub-path): the switch output forwards to the active
     terminal.
  ``Local``
     a value output owned by the switch; the active terminal writes into it.
     Replacing a branch withdraws its old value and discards any window
     history in that storage. If the new branch is silent, readers are
     notified and see an invalid, unmodified output until it publishes.
     A retained window's next publication carries a replacement delta.
     A withdrawn set retains its retired slots and removal mask while invalid
     so its next publication removes dropped members. That publication adds
     every member it holds, those the old value also held among them: readers
     saw no value in between, and an enclosing dictionary withdrew the key, so
     a copy built from its deltas holds none of them (hgraph#2509). Publishing
     in the cycle of the replacement still omits surviving members from
     additions. A withdrawn dictionary similarly retains its retired
     slots and removal mask while invalid so its next publication withdraws
     unrewritten keys and propagates replacement state to reused window, set,
     and dictionary children. Fixed bundle fields and list positions that the
     new branch leaves unwritten do not carry field or position invalidations
     across a silent cycle in delta-carried copies.
     An active branch can also withdraw its own value and publish again.

  A ``RefCopy`` switch publishes **one token transition per cycle**. On a
  branch change the previous token stays published until the new branch's
  terminal is valid; only when it is still not valid at the end of that cycle
  is the token retired to an empty reference, so a stopped branch is never
  read through a stale token. The intermediate empty token that teardown used
  to publish stranded every consumer (a from-REF link refreshes on the first
  mutation of its source in a cycle and never saw the second), which was #650:
  any REF-output switch went silent after its first branch change.
- **Boundary source resolution** is one helper, ``effective_output_handle``
  in ``runtime/nested_bindings.h``, shared by ``map_``, ``mesh_``, ``reduce``
  and the TSL map: follow forwarding endpoints while the schema kind and the
  storage ops kind stay the same, and stop at a kind change so a projection
  (a TSD key set, a list element) never resolves to the root it was projected
  from. Four private copies had drifted; the one without the guard resolved a
  mesh's key set to the TSD root when the TSD arrived through a REF (#649).
- **Sampled semantics** (the sampled-runtime contract; the recorded
  divergence from Python's ``value = None`` reset): the freshly selected
  branch evaluates with the *current* upstream values even when they did not
  tick that cycle. ``switch_`` starts the branch to establish its declared and
  custom input activity, binds each already-valid boundary through an explicit
  sampled target link, then schedules the affected consumers once at the switch
  time. Nested ``TSD`` / ``TSS`` descendants expose their full current
  structure during that evaluation. Input activation itself only establishes
  subscriptions and never schedules or changes ``modified`` state. Passive
  held inputs remain silent. Pinned by tests for both the active and passive
  cases.
- **Lifecycle**: switching away stops the child ``GraphValue`` but preserves
  its storage as the previous instance. The next switch destroys that previous
  instance and constructs the new branch in the same slot. Switching back
  therefore creates fresh per-branch state (pinned by test); for a branch
  without a nested graph it allocates no graph block. Node stop stops the active child; normal node-storage
  disposal destroys both slots. The output resolver discovers the schema by
  compiling the first branch (``resolve_default_types`` on the overloads).
- ``switch_(key, cases, *ts, **kwargs)`` takes any number of positional
  and **keyword** time-series arguments (see *Operators > Variadic operator
  parameters* and *Named arguments…*). Branches bind positional args in
  order (optionally preceded by the key) and keyword args **per branch by
  the branch's own parameter names** (``NamedPort`` / ``In<"name">`` —
  branches may declare the same names in different orders, like Python).
- A switch whose branches are all sinks has no output endpoint or output
  resolver. It still owns and switches the active child graph with the same
  sampled-input and lifecycle rules. This outputless path is covered alongside
  value-producing switches in ``tests/cpp/test_switch.cpp``.
- **Checkpoint and recovery**: a switch image contains only its active child
  and selector key; a stopped previous child has no future semantic state.
  Restore selects and constructs that child, recursively imports its image,
  and starts it without sampling fresh inputs. ``Local`` and ``RefCopy``
  outputs use the coordinator's ordinary owned-endpoint capture. ``RefCopy``
  does not rebind during prepare or finalization; reference fixup restores its
  saved token and timestamp. ``Forwarding`` retains alias-based restoration.
  For a deferred branch, the image also contains the pre-composition value of
  every ``GlobalState`` key the branch read or wrote. Recovery composes against
  a temporary copy of those values, reproducing the activation's shape without
  counting as a new activation or applying its writes to the run's current
  store. Prepared-entry declarations are replayed onto the recovered live
  store. Ordinary re-entry after leaving a branch still composes against the
  live store. The image does not persist the run's whole ``GlobalState``;
  callers that restart in a fresh context must supply any live values needed
  after recovery separately.

Tests: ``tests/cpp/test_switch.cpp``, ``python/tests/test_switch_reference_identity.py``.


``map_``
--------

At runtime, ``map_(func, *args, **kwargs)`` owns **one child graph instance per
key or dynamic-list index** of its multiplexed ``TSD`` / dynamic ``TSL``
input(s) — an operator like the rest of the family
(``wire<stdlib::map_>(w, fn<G>(), tsd_port[, ts…])``).

- **Key lifecycle is driven by ``__keys__: TSS[K]``**. Wiring supplies either
  the explicit ``__keys__`` argument or an inferred key set from the
  multiplexed inputs. The runtime treats the key-set slot layout as
  authoritative: first bind builds from live key slots. When the source is
  re-pointed, a key that both sources hold keeps its child, with its state, its
  deadline and its output element, and the entry takes the slot the new source
  gives the key. The other children stop, and new keys get new children. The
  kept child's input reads the move (TS-15), so its result reports the net
  change (hgraph#2483);
  ordinary key ticks create or destroy children from ``slot_added`` /
  ``slot_removed``. Multiplexed TSD membership only affects element binding,
  not child existence. An invalid or unbound ``__keys__`` source stops all
  children and clears the owned output.
- **Per-key state** lives in an ``InPlaceGraphSlotStore`` indexed by the
  current ``__keys__`` slot id. Each stable slot contains the entry header and
  the aligned child graph payload; the entry owns the key ``Value``, an
  optional per-key ``TS<K>`` source output that reads that owned key directly,
  and the child ``GraphValue`` handle. Capacity callbacks reserve matching
  payload blocks before new source slots are used. The owned key is used for
  output erasure across removals and re-points. Entry member order is
  load-bearing: the child graph (subscriber) tears down before the key source
  it observes. A direct key-source handle replacement alternates two stores so
  the stopped old generation survives the replacement cycle even when the new
  source reuses its slot ids immediately. A kept entry moves back from the
  retired store by exchanging slot memory (``move_entry_to``), so neither it nor
  its graph is relocated. Schedules name children by slot, so the move drops
  them and the next evaluation looks at every child once. It binds them all to
  the new source before the first one runs. The move costs one key lookup per
  child.
- **Child boundary args** are sourced per ordinal (``MapArgSource``): the
  **element** binds to the parent TSD input's bound output child *at the
  entry's key*; if that key is absent from a multiplexed TSD, the child input
  is left unbound until the key appears there. The **key** (when ``func``'s
  first parameter is NAMED ``key`` — ``ndx`` on TSL maps; the Python rule,
  applied per branch on ``switch_`` too; ``arg<"__key_arg__">(Str{…})``
  renames it, ``""`` disables — arity detection is gone) binds to an
  entry-owned read-only ``TS<K>`` key source; **broadcast** args bind whole to
  the corresponding outer input. Any outer input re-point refreshes the
  existing child bindings through the shared ``nested_bindings`` helpers.
- **Output (write-through, no copy)**: the output is an *owned*
  ``TSD<K, OUT>`` — for every key a **real element is instantiated** in it
  (``TSDDataMutationView::operator[]`` at entry creation), and the child's
  terminal node is built with a **forwarding output endpoint**
  (``NodeBuilder::output_endpoint`` override, set by the operator on the
  compiled template's terminal) that the map node binds onto the parent's
  element. The child node then **writes the parent's storage directly**
  through the link (``target_link_copy_value_from`` resolves the target and
  runs the standard mutation path, so modified tracking and dict parent
  recording are exactly the owned-write path). Bindings are established at
  entry creation and refreshed when an outer input's bound output re-points
  (an upstream forwarding/REF retarget), detected with one handle compare per
  outer input per cycle. Output forwarding retargets mark the
  forwarding endpoint modified so active downstream consumers schedule for the
  retarget cycle, including retargets to an invalid source. Logical removal
  clears the output binding, stops the child, and erases the output element to
  publish the removed delta, but leaves the ``MapKeyEntry`` constructed in its
  stable slot. The key set's later ``on_erase`` callback runs the destructor;
  insertion before that callback resurrects the same stopped graph and slot.
  The entry also caches the **dict slot of its parent output element**
  (``MapKeyEntry::output_slot``, likewise ``MeshEntry``): the element is
  allocated once per key and ``KeySlotStore`` never moves a live key, so after
  the first lookup the per-tick finalisation of a child's output
  (``finalize_mapped_child_output``) reaches the element by slot plus one key
  equality check instead of a hash probe; a miss (the sentinel after a
  rebuild, or a slot that no longer holds the key) falls back to the lookup
  and refreshes the hint. This was about 10% of the dense keyed bake-off cells
  (2026-10-10 profile).
  On node stop, ``map_`` stops every child, erases the owned TSD elements, and
  clears the output, while entry destruction remains part of node-storage
  disposal after graph-wide subscriptions have been released.
- **Only valid child outputs are map elements.** If a live child's terminal
  becomes invalid — for example, ``switch_`` flips from an arithmetic branch
  to a request/reply-backed branch whose response is still in flight — the
  owned TSD publishes a removal for that key. The response adds the key again
  when the terminal validates. Released hgraph instead publishes an empty TSD
  delta during this switch flip and retains the stale element. hg_cpp's
  valid-child-set behavior is the accepted deviation for issues
  #105/#117/#119/#133/#145, pinned by the mapped request/reply tests and the
  bounded ``switch-flip-map-removal`` parity relation.
- **Storage-plan ordering is load-bearing**: the map field is placed *after*
  ``output`` in the node storage plan (``node_storage_plan_for``'s
  ``extra_fields_after_output``) so reverse-order destruction tears the
  children (whose links point INTO the output) down before the output —
  the mirror image of ``nested_``/``switch_``, whose outer forwarding output
  links INTO the field-held child and therefore destroys first.
- **Scheduling**: an evaluated child propagates its own next time to the map
  node (the graph-level pull); children left unevaluated this cycle pull
  their pending schedule up explicitly; out-of-band child schedules push
  through the nested-graph delegation as everywhere else.
- The output schema resolver discovers ``TSD<K, OUT>`` by compiling ``func``
  at the element schema (``resolve_default_types``, like ``switch_``).
- **Fixed TSL multiplexing is a wiring-time expansion**, not a runtime node —
  Python's ``_map_no_index``: the fixed-TSL overloads inline one application
  of ``func`` per index (key = ``const(i)`` at ``TS<Int>`` when ``func``
  takes it first, broadcasts passed whole), validate the per-index output
  schemas agree, and assemble a **structural TSL** output. Selected by the
  same ``map_`` name (``requires_`` gates on a fixed-size TSL input); the
  resolver discovers ``TSL<OUT, SIZE>`` by compiling ``func`` once.
- **Dynamic TSL multiplexing uses stable runtime child slots.** The maximum
  current length of every multiplexed dynamic TSL drives monotonic growth.
  Each index owns an ``InPlaceGraphSlotStore`` entry containing its ``Int``
  index value, optional read-only ``TS<Int>`` source, child handle, and the
  child's statically planned graph payload. Existing addresses never move and
  no separate per-child graph allocation occurs. A shorter peer list leaves that
  child's argument unbound until the peer grows to the index; scalar and
  ``pass_through`` inputs broadcast whole. The owned dynamic TSL output grows
  before binding each ordinary child terminal, which writes the real parent
  element directly. Index entries follow the list length in both directions:
  when the longest multiplexed source shrinks, the surplus children are stopped
  and destroyed in reverse index order and the owned output list is truncated
  to match (RFC 0031), and a later re-grow constructs a fresh child. There is
  still no keyed remove/erase protocol: truncation is a tail operation the node
  discovers by polling the source lengths, so no retired-child side channel is
  needed. Node stop stops and destroys all constructed children. Pass-through child outputs and
  terminals that already require forwarding/non-peered topology are rejected;
  this initial path supports ordinary owned whole-node outputs and sink
  functions.
- **The variadic tail is classified against the child signature**: a TSD is
  multiplexed when the corresponding child parameter accepts its element. A
  whole-time-series type variable (for example ``TIME_SERIES_TYPE`` or C++
  ``Port<void>``) multiplexes the first TSD in the argument list and establishes
  its key type. A later TSD supplied to such a variable multiplexes when its key
  type matches, and otherwise passes through whole. A parameter accepting the
  concrete whole TSD always receives it directly. Non-TSD values supplied to a
  whole-time-series variable also pass through. Unresolved operator element
  variables retain element-wise map behaviour. Later multiplexed TSDs must
  agree with the established key type. The live key set is the **union** of
  their key sets; a key absent from one dict leaves that
  child input unbound (invalid) until it appears there (the phantom-element
  behaviour), and the output entry is removed only when the key has left
  every multiplexed input. Non-TSD args broadcast whole; in the TSL form a
  tail arg with the same TSL shape (the same fixed size, or dynamic size zero)
  multiplexes per index.
  Positional arguments map onto ``func`` parameters in order (after the
  key) and **keyword arguments resolve by the function's parameter names**
  (``NamedPort`` on sub-graph ports, ``In<"name">`` on nodes — the
  ``WiredFn`` carries its parameter names); multiplexed-ness never reorders.
  There is no fixed anchor parameter (the Python shape): the call is
  ``map_(func, *args, **kwargs)``. Inputs are first resolved onto ``func``'s
  parameter order; the first collection in that ordered list selects the
  TSD/TSL kernel, and the first TSD provides the key type. Membership changes
  anywhere are structural events: they create/destroy children and re-bind
  surviving entries.
- **The lifecycle is always keys-driven.** The ``__keys__`` ``TSS[K]``
  outer input (``MapNodeSpec::keys_input_index``) alone creates and destroys
  children; there is no in-node union scan. When not supplied explicitly
  (``arg<"__keys__">(tss)``, Python's ``__keys__``), the wiring derives it —
  ``keys_(tsd)`` for one multiplexed input, ``union(keys_(tsd)…)`` for
  several — exactly Python's ``__keys__ = union(*key_sets)``. ``keys_`` is a
  **zero-copy projection**: ``TSDOutputView::key_set()`` exposes the dict's
  key set as a bindable ``TSS`` view over the same storage, addressed in
  edges/bindings by the ``ts_key_set_path_component`` path sentinel (no node
  is wired; works through forwarding links — the link layer carries its own
  key-set binding). The key-set surface is a **first-class time series**:
  it carries its own modified tracking AND its own observer set, recorded and
  notified only by membership changes in the dict slot storage — subscribers
  to the key set are never woken by the dictionary's value ticks, with no
  consumer- or link-side special-casing. The ``union`` node reads only the
  members its inputs added and removed in the cycle, so a tick costs the size
  of the change and not of the sets. It reconciles against the full current
  membership on its first evaluation and when an input is re-pointed, loses
  its value or gains one, so an input going invalid (a switched-away source)
  drops its exclusive members. It does so too when a ``passive`` input changed
  since the last evaluation: that change did not run the node, so it is in no
  delta the node reads. Which storage each input last read, and when, is
  derived node state: a restored node reconciles in full once. An explicit set is
  validated as a ``TSS`` of the mapped key type, split from the kwargs
  before ``func``-parameter binding (it is ``map_``'s argument, not
  ``func``'s), and rejected on TSL
  maps. Children for keys absent from a dict keep phantom/invalid element
  inputs, as before.
- **Argument tags — Python's ``pass_through`` / ``no_key`` wrappers.**
  ``stdlib::pass_through(port)`` and ``stdlib::no_key(port)`` return the same
  ``Port`` carrying a wiring-time tag (``WiringPortRef::ArgTag``), exactly how
  the Python wiring marks arguments — the tag is **never part of graph
  structure**: it rides through ``arg<"name">``, variadic and keyword
  arguments, is ignored by edge/source interning, and instead joins the map
  node's interning identity through the ``MapCallConfig`` scalar (function +
  ``__key_arg__`` + per-argument tags), so equal inputs with different tags
  never dedup to one node. Classification honours the tags: ``pass_through``
  forces the argument to bind **whole** (broadcast, whatever its kind — the
  only way a child can consume a full ``TSD``, or keep a same-size ``TSL``
  whole in the TSL form, and such an argument never anchors the kernel/size
  selection); ``no_key`` keeps a TSD multiplexed but **excludes it from
  key-set inference** (its key *type* still participates) — if every
  multiplexed input is ``no_key`` an explicit ``__keys__`` is required, and
  ``no_key`` is rejected on non-TSD arguments and on TSL maps.
- **Sink maps use the same keyed or indexed slot lifecycle without an output.**  A C++
  caller selects ``map_sink_``; Python infers it from an outputless graph or
  sink-node function.  Key observation, in-place child allocation,
  stop-on-remove, and destroy-on-erase are unchanged.  No parent ``TSD`` or
  per-key/index output element is allocated.  Key-only sink maps derive ``K``
  from their explicit ``__keys__: TSS[K]`` input.
- **Dynamic TSLs retain a native lifted-kernel fast path.**  A lifted scalar kernel
  (including a standard operator whose implementation exposes one) maps in a
  single native node.  It discovers the runtime length from its multiplexed
  inputs and grows — or truncates — its dynamic TSL output in place without
  child graphs. Arbitrary graph/node functions select the slot-backed indexed
  runtime above.  Per element, the kernel reruns only when an input element
  ticked or its output is not yet valid.  A multiplexed list input whose
  ``REF<TSL>`` source retargeted to another already-published list this cycle
  (``TSInputView::delta_is_sampled_rebind()``, true whether or not the new
  target also ticked) reruns every element: the new target's elements keep their
  earlier modified times, so they would otherwise read as unmodified
  (hgraph#1947).  The from-REF alternative records the retarget as a sampled
  rebind on its own link (``bind_current_value`` sets ``last_sample_time``), and
  the consumer's rebind query follows the forwarding chain to it.  The behavior
  contract is the sampled-bind rule (TS-14) and the ``LIST-MAP-RETARGET``
  scenario in ``external/hgraph_spec/runtime`` (``cases_growing_lists.md``,
  hgraph_spec#188).

Tests: ``tests/cpp/test_map.cpp`` and
``python/tests/test_python_authoring.py``. Keyed create/destroy churn is
ASan/UBSan-verified; indexed ownership is ASan-verified by the current
acceptance gate.


``mesh_``
---------

``mesh_(func, *args, **kwargs)`` has the same external call shape and
output model as ``map_`` over ``TSD`` inputs, but child instances may read
other instances' outputs by key from inside ``func`` via Python's
``mesh_(func)[key]`` / ``get_mesh(func)[key]`` or C++
``mesh_ref<OUT>(w, key)``. A mesh therefore owns one requested child graph
per live ``__keys__`` key, plus any on-demand child graph created because
another instance requested it.

- **Key and output ownership follow ``map_``.** Explicit or inferred
  ``__keys__: TSS<K>`` drives requested instance create/remove. Each instance
  owns its key value and key-source output. The mesh node owns the outer
  ``TSD<K, OUT>`` output; child terminals are forwarding outputs bound to
  real elements in that owned TSD, so branch/map/switch terminals inside the
  instance write through to the mesh element rather than copying values.
- **TSD argument classification follows ``map_``.** A whole-time-series type
  variable multiplexes the first TSD argument and establishes the key type;
  later matching-key TSDs multiplex, while later different-key TSDs and
  non-TSDs pass through. Concrete whole-TSD parameters pass through and
  element parameters multiplex. The first multiplexed input drives the
  signature. ``pass_through`` inputs do not contribute to inferred
  ``__keys__``; ``no_key`` inputs remain multiplexed but are excluded from the
  inferred union, so all-``no_key`` inputs require explicit ``__keys__``.
  TSL-specific ``map_`` rules do not apply because ``mesh_`` has no TSL
  kernel.
- **One internal key-slot store is authoritative.** Mesh instance membership
  is a superset of ``__keys__`` because dependency reads may create keys on
  demand. A mesh therefore cannot mirror only the external set's slot ids.
  Its own ``KeySlotStore`` assigns stable slots to both requested and on-demand
  keys and drives an ``InPlaceGraphSlotStore`` observer: ``on_remove`` stops
  the child, and the later ``on_erase`` destroys the entry and in-place graph.
  A key requested again between the two takes a new slot
  (``KeySlotStore::insert_fresh``), because a stopped graph is terminal.
  A separate observer on the external ``__keys__`` source pre-reserves capacity;
  source replacement performs a full membership reconciliation so shared keys
  survive even when the replacement uses a different slot layout.
- **Cross-instance reads are runtime forwarding nodes.** The Python
  ``MeshWiringPort.__getitem__`` and C++ ``mesh_ref`` wire a
  ``mesh_subscribe`` node in the child graph. At evaluation time it resolves
  the enclosing mesh, registers ``requester -> dependency``, binds its hidden
  value input to ``self[dependency]`` for future scheduling, and forwards the
  dependency element to its own output. If the dependency is not settled yet,
  the node pauses; the enclosing mesh is the pause boundary.
- **The settle loop is dependency-ranked.** A dependency request can create an
  on-demand instance and re-rank dependents so dependencies evaluate before
  requesters. The mesh scans instances by rank until no child pauses, allowing
  transitive chains to settle in one parent cycle. Cycles are runtime errors.
  The rank-order vector retains its grown capacity, and the current requester
  key is represented by a borrowed value pointer rather than an owning copy.
- **On-demand lifetime is reference-driven.** Requested keys are kept by
  ``__keys__`` membership. On-demand keys are kept only while they have
  dependents. Retargeting or removing a requester retracts its old dependency
  edge and removes now-unreferenced on-demand instances in the same mesh
  evaluation.
- **Mesh key-set access is forwarding too.** Using a Python
  ``MeshWiringPort`` as a collection or C++ ``mesh_keys_ref<K>(w[, name])``
  wires a ``mesh_key_set`` node that forwards the enclosing mesh output's
  ``TSD`` key-set projection. Named meshes use the same wiring-time mesh
  scope as sibling lookup.
- **Limitations match the current kernel.** ``mesh_`` is a TSD runtime
  operator; dynamic-TSL meshes are not implemented. The output restrictions
  mirror ``map_`` because the mesh output is an owned TSD whose elements are
  real storage targets.

Tests: ``tests/cpp/test_mesh.cpp`` and
``python/tests/test_mesh_map_classification.py``.


``dispatch_`` — runtime type dispatch (design record)
------------------------------------------------------

Ruling (2026-07-11): dispatch is **a small key utility feeding an
enumerated** ``switch_`` — no dedicated runtime machinery. The composition
(python frontend, ``dispatch_(op, *args, **kwargs)`` / the ``@dispatch``
decorator whose body registers as the most-generic overload):

1. The *dispatch arguments* are the operator signature's ``TS[cls]``
   parameters whose ``cls`` is a python class scalar (CompoundScalar or an
   object-kind class); ``on=("name", ...)`` restricts them explicitly.
2. ``type_(arg)`` reads each dispatch argument's DYNAMIC python type per
   tick; a small **key node** maps the type (tuple) onto the enumerated
   overload keys — ``issubclass`` filtering, most-derived (MRO-depth)
   specificity, ambiguity is an error. Multi-argument dispatch flattens
   the per-argument types through a ``TSL`` → ``TS[tuple]``.
3. ``switch_(key, {classes: overload, ...}, **call_args)`` instantiates
   the winning overload's graph; an unchanged key does not reload the
   branch (ordinary ``switch_`` semantics — a re-tick of the same concrete
   type does not re-emit).

The native selector retains one flattened type-pointer tuple per registered
case, or ``O(C*A)`` metadata for ``C`` cases and ``A`` dispatch arguments.  It
does not retain the pairwise ``C*C`` specificity relation: selection finds a
provisional greatest match and then verifies it against the other matches by
walking immutable Bundle parent links.  The child payload follows the ordinary
``switch_`` A/B protocol unchanged: exactly two in-place regions are reserved,
both sized and aligned for the largest compiled branch without a nested graph
(a branch that holds one owns its storage).  The stopped previous child remains
in one slot while the newly selected child occupies the other;
no child payload region is reserved per dispatch case.

``typing.Union[TS[A], TS[B]]`` overload parameters expand into two ordinary
registry candidates and two enumerated switch keys. A CompoundScalar branch
materializes the selected closed-union leaf through checked ``downcast_``
before re-entering the C++ operator registry, so normal overload ranking and
``requires=`` predicates still apply. Wiring-time scalar arguments are closed
over by the branch; only time-series ports cross the switch boundary. Object-
kind Python classes share one ``TS[object]`` schema, so their already-selected
Python overload is invoked directly after the key utility resolves the class.

Python-class scalars and ``CompoundScalar`` hierarchies both retain their
dynamic type. CompoundScalar uses the graph-scoped closed Bundle union
described in :doc:`data_structures/schemas/scalar`: the active
``TypeRecord*`` is available without inspecting erased payload bytes, while
the largest alternative is reserved once when the graph's type realization
is built. This gives ``type_`` and dispatch a stable concrete key without an
``Any`` allocation per tick. The closure is captured at top-level wiring
completion and inherited unchanged by nested graph instances.

Reconciliation with the 2603 RFC
--------------------------------

The earlier 2603 nested-graph RFC, implementation notes, and sampled-runtime
contract informed the design; where they conflict with decisions recorded for
this codebase, the current code wins:

- **No ``NestedEvaluationEngine`` / clock-delegate objects.** The separate
  engine/clock split was rejected for this runtime (run-level state folds into
  the executor ops). The RFC's clock invariant — the parent must wake no later
  than the child's next scheduled time — is realised as (a) pull-style
  propagation after child start/evaluate (exists) and (b) push propagation from
  the nested graph's ``schedule_node`` to the parent node.
- **No ``ChildGraphTemplate`` / ``ChildGraphInstance`` classes.** Template =
  ``CompiledSubGraph``; instance = ``GraphValue`` in node storage.
- **Binding modes.** Of the RFC's binding-mode catalogue only the modes the
  current milestone needs are implemented: direct input binding (exists,
  incl. leaf-wise for structural boundary args), root output forwarding
  (exists), ``alias_parent_input`` pass-through (exists, the ``ParentInput``
  output-binding kind), key-value injection (with ``switch_``/``map_`` /
  ``mesh_``), and keyed write-through forwarding for ``map_`` / ``mesh_``
  output. REF adaptation is ordinary endpoint negotiation around those modes,
  not a separate binding kind. Context import/export is ordinary outer-port
  capture; recordable-state pass-through remains rejected explicitly at wiring
  time until designed here.
- **Sampled semantics on rebind.** Per the sampled-runtime contract, when
  ``switch_`` retargets the active branch at time *t*, the new child samples any
  already-valid bound inputs at *t*. Branch construction records an explicit
  sampled target-link bind, including the current descendants of nested
  collections, and ``switch_`` schedules the relevant consumers as a separate
  branch-selection operation. Ordinary per-cycle rebinding is a no-op;
  ``make_active`` remains subscription-only and does not fabricate a
  modification. We deliberately diverge from Python's ``value = None`` reset.
  That no-op is only a no-op if the "already bound?" test compares what a bind
  *would record*, not what the child link currently observes: a ``REF`` source
  is transparent at an input boundary, so the link records and reports the
  referenced output, which never equals the ``REF`` output the boundary
  re-offers. ``TSInputView::bound_to_source`` applies the bind-time adaptation
  before comparing, which is why the boundary helpers use it instead of
  comparing ``bound_output()`` handles. Comparing the observation instead
  re-bound every reference-sourced boundary each cycle, and a re-bind notifies
  the consumer, so a branch reading such a boundary ticked whenever its owner
  evaluated with nothing changed upstream (issues #769-#779).
- **Stable payload storage is implemented.** Fixed nested graphs are part of
  the parent node's storage plan. ``map_`` mirrors ``__keys__`` slots into
  stable entry-plus-graph blocks; ``mesh_`` uses its own observed key-slot
  store for the requested/on-demand superset; dynamic ``reduce`` alternates
  two stable positional banks. In every case stop precedes destruction and a
  graph payload is destroyed before its slot is reused.


Roadmap (this milestone)
------------------------

1. **Done — sub-graph compilation.** ``BoundarySource`` +
   ``Wiring::finish_subgraph`` + ``compile_subgraph<G>`` + ``nested_<G>``
   (this page, above).
2. **Done — associative ``reduce`` over ``TSL`` / ``TSD``, as an operator** —
   the native live-value tree is the default registered overload of the
   ``reduce`` operator and the combiner is the ``WiredFn`` scalar (see its
   section above). Omitted and explicit zero arities follow the documented
   empty/singleton/multi-value rules. ``map_`` / ``switch_`` follow the same
   operator shape.
3. **Done — scheduling push delegation + shared binding helpers.** See
   *Scheduling delegation* above; helpers extracted to
   ``runtime/nested_bindings.h``.
4. **Done — ``switch_``** (see its section above): one active branch child,
   sampled retarget on key change, key consumption as an ordinary boundary
   input. ASAN/UBSAN-verified (branch teardown/rebuild churn).
5. **Done — ``map_`` over ``TSD``** (see its section above): keyed child
   instances driven by current-key reconciliation on mapped-source
   modification/repoint; child terminals write through forwarding outputs into
   the owned ``TSD``'s instantiated elements (no copy). ASAN/UBSAN-verified
   (keyed create/destroy churn). Explicit ``__keys__`` can be the sole
   lifecycle source when every child argument is broadcast. Nested map
   terminals retain their forwarding endpoint topology and concrete child
   storage type through TSD target-link traversal.
6. **Done — associative ``reduce`` over ``TSD``** (see its section above):
   the 2603 design ported/reconciled first, then the runtime kernel —
   alias leaves, minimal combiner tree, and the documented optional-zero
   empty/singleton/multi-value behavior.
   ASAN/UBSAN-verified.
7. **Done — ``mesh_`` over ``TSD``** (see its section above): map-compatible
   output ownership plus cross-instance forwarding, on-demand instance
   creation, dependency ranking, cycle detection, and key-set forwarding.

Non-goals for the milestone: services/contexts (since landed as their own
milestone — see :doc:`services`),
push sources inside nested graphs — a graph carrying a push prefix never gets a
nested graph type interned, so ``GraphBuilder::nested_type()`` rejects it. Note
this bounds nested *children* only: service and adaptor implementations are
inlined into the top-level graph, so an implementation may own a push source
(:doc:`services`, "Implementations are inlined, not nested").
(Non-associative reduction and dynamic-TSL
reduction have since landed. Explicit ``__keys__`` and the ``pass_through`` /
``no_key`` wrappers, originally deferred, landed within the milestone —
see the ``map_`` section. ``try_except_`` landed as its own follow-on
milestone — see :doc:`error_handling`.)
