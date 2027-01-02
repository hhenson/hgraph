# Component recovery implementation plan

This change implements a deliberately restricted first checkpoint capability
under RFC 0023, using the ownership boundary in RFC 0025. It targets deterministic
day-by-day simulation components whose external inputs are explicit ports.

## Contract

- A component checkpoint contains source baselines and boundary alias clocks, ordinary outputs,
  hidden recordable-state and error endpoints, independent pending node scheduler
  events, supported dynamic children,
  internal reference locators, and synthetic adapter recipes and clocks.
- Each external input owns a dedicated direct pull-source endpoint baseline.
  Restore imports this baseline before source start so collection deltas retain
  their meaning. The caller supplies future-only events; source cursor and
  scheduling state remain outside the image. Projected/computed ingress and
  sources shared with other consumers are refused. Boundary schemas contain
  values only, recursively; references neither enter nor escape the component.
- Internal references identify live component endpoints by graph/node/endpoint
  ordinals and structural integer paths. They retain empty, bound-invalid,
  peered, and non-peered distinctions. No process address is persisted.
- Restore constructs a fresh graph. Endpoint import is quiet and preserves
  validity and modification times. Recordable state is available before start.
  Restored input values are not new events and must not be evaluated again.
- Map membership and child state are recovered together. New and reinserted
  keys start fresh. Child identity is structural and never a diagnostic path.
- Sets, dictionaries, and mapped children retain integer slots, capacity, and
  free-slot allocation order, including the effect of pending erasures. Restore
  must not rebuild keyed state by unordered insertion or compact empty slots.
- Capture occurs after successful evaluation and deferred notifications, before
  teardown. Publication occurs only after normal completion and successful stop.
  An exception or an early stop cannot publish a completed day.
- One immutable checkpoint object is the publication unit. Applications name
  the completed day and its predecessor explicitly; this version makes no
  concurrent-writer, mutable-head, broker transaction, or exactly-once claim.
- Static graph identity, endpoint schemas, and execution bounds are validated
  before static import; each dynamic child is validated before its own import.
  Changed strategy code must use an explicit application
  revision; arbitrary function bodies cannot be identified by the runtime.
- A node that reads a checkpoint without a field it needs either refuses it,
  with a message that says what is missing, or keeps the restored output until
  its inputs decide it again. It never computes another value from what is left
  (hgraph#2572). So a field added to a node's image is written always, also when
  it holds nothing, and an absent field means "not known".
- Unsupported endpoint representations, semantic local State in compute nodes,
  sources inside the component, and unsupported dynamic owners fail closed.
  Stateless compute `schedule_on_start` bootstraps are discarded on resume.
  Pending `NodeScheduler` events have a dedicated checkpoint element; restore
  replaces bootstrap events and makes ordinary graph scheduling notifications.
  `SingleShotScheduler` requests are untagged events in the same element
  (hgraph#2001) and are recovered with it.
  Wall-clock recovery, references outside the boundary, and input-tail journals
  remain later RFC 0023 stages, not implicit fallbacks.

RecordableState already is the hidden output endpoint; there is no duplicate
internal state to synchronize through an additional observer.

## Architecture and lifecycle

`TSCheckpointOps` lives beside the representation's value/delta operations.
Each representation captures an owned image and validates a quiet import into
fresh storage. Keyed representations import keys at recorded integer slots and
restore the free-slot complement; map uses the same identities to reconstruct
live child graphs. Images contain no graph or node addresses.

REF operations require an explicit cold-path `TSCheckpointContext`. Capture
converts the runtime reference into an owned tree; import queues a fixup instead
of resolving it while topology is incomplete. The context is passed through
representation recursion, with no process-global or thread-local restore state.
A locator names nested graph ancestry as owning-node/child-slot pairs, then a
node ordinal, endpoint role, and integer child path. Custom endpoint ordinals
come from their semantic owner. A synthetic binding appends requested-schema
and projection steps; each saved adapter also has its own clock image. Empty
references retain their declared schema, and an explicitly adapted declaration
is kept separately from the target endpoint's actual schema.

Wiring assigns component-local identities and a canonical contract signature,
including scalar parameters, endpoint schemas, input policies, connections,
the component's returned producer and complete structural projection,
and child templates even when a map has no members. Unsupported ownership or
state is rejected while wiring where possible, with runtime validation before
import as a second guard. The application revision covers semantic code changes
that structural signatures cannot detect.

The graph-image mechanics live in `GraphCheckpointCoordinator`
(`hgraph/runtime/graph_checkpoint_coordinator.h`, RFC 0039): capture, static
validation, the prepare / fix-up / finalise restore, reference locators and the
restored-start observer. It has two clients. `ComponentRecoverySession` is the
completed-day client the executor owns: it selects one component
(`GraphCheckpointSelection::owned_by`), reads its configuration from
`GlobalState`, requires simulation with a finite end, wraps the image in a
`ComponentCheckpoint` envelope and publishes only after a successful stop. An
externally driven executor is the other: `start_external_restored` and
`capture_external` select the whole graph and carry no policy, which is what a
worker-hosted graph needs. Those verbs also take a selection: `dmap_` saves its
workers whole, while `spawn_` saves the component a stage hosts
(`GraphCheckpointSelection::hosted`) and stands in for it in the owner graph
(`worker_checkpoint::HostedComponentScope`): wired inside the component's scope,
so the session finds a member where it looks for one, with its inputs entering
through component input boundaries so their source baselines are restored.

A node needs no checkpoint operations when it is a compute node that holds
nothing beyond its endpoints and pending scheduler events, or a sink with recordable state
(`NodeTypeMetaData::checkpoints_without_ops`). A sink *without* recordable state
is transient (`checkpoint_transient`, `NodeCheckpointIdentity::transient`): wired
inside the scope with no id, selected by no image, signed into no contract. The
coordinator also leaves every such sink its schedule. The reason it is safe for
sinks alone is that a sink has no output (RFC 0039, ruling 2026-09-19).

A compute node that holds local state and no recordable state is refused unless
it declares operations, even where the state is only a cache. If `start` makes
the state again from the schema, or the first evaluation from the inputs, the
node declares `NodeCheckpointOps{.supported = true}` and saves nothing: the
comparison plan of `eq_` over two bundles (hgraph#2568) and the operand sources
of the `TSS` set operators are such state. A node with scalar arguments then also
supplies `signature_impl`, because the coordinator signs the scalars of nodes
without operations only.

Each member signs its input validity, and an image loads only where the
signature is the same byte for byte. A change to a node's `InputValidity` or to
`valid=` therefore makes every earlier image of the node unusable. A node that
has to see an input without a value, and still computes the same for the others,
keeps the signature it had (hgraph#2608):

- A native node declares the earlier selectors as `signature_args`. Its `eval`
  takes the input `Unchecked` and applies the gate itself.
- A Python node sets `__checkpoint_layout__` on its function to the layout
  markers that earlier releases signed. It must cover every marker change that
  keeps the state's meaning, such as an added `_output`.

A signature and the schema table of an image also name every bundle. A bundle
whose registered name changes declares the name earlier releases used
(`TypeRegistry::declare_released_name`, in Python
`__released_time_series_name__`). The generic results `TryExceptResult`,
`TryExceptTsdMapResult` and `BoolResult` do so: their type arguments became part
of the name with hgraph#2605.

`TypeRegistry::released_name(name)` is the one place that maps a present name to
the released one. It works on the text of a name, so it covers a renamed bundle
as an argument of any other name, at any depth. A generic bundle has the names of
its type arguments in its own name; the registry declares its released name when
it registers the bundle. Everything that stores a name uses this mapping:

- Descriptors write the released name, so signatures stay the same.
- `SchemaTableReader` and the reader of version 1 images find a bundle by its
  released name and its descriptor (`find_released_value`,
  `find_released_time_series`).
- A type held as a value, such as the `tp` of a `TableSchema`, is stored by name
  only (`parse_type_value`). It resolves by its released name if one schema of the
  process had that name, and is refused if several had it.
- The recipe of a bundle that `dmap_` or `spawn_` sends to a worker process holds
  both names. A worker need not import what declares the released one, and it
  compares descriptors with its owner.

Two bundles can share a released name and all their fields, such as two
specializations that do not use their argument. An image cannot tell them apart,
so a restore accepts a schema with the same descriptor.

An operator overload is part of this contract too: its nodes sign their number,
order, names, input types and, without checkpoint operations of their own, their
scalars. A change to a released overload keeps them, or its images are refused.
Two that did so for 0.9.41 (hgraph#2634):

- `divmod_` without a `divide_by_zero` policy is a node without a scalar. The
  overload with a policy is a separate node, so the policy is signed when given.
- `eq_` and `ne_` over two fixed lists of one declared type wire one comparison
  per element pair and `all_`, also when an element was assembled from another
  bundle type. An application's own `eq_` over the elements, or over a list
  inside the list, applies there as it does anywhere else. Where hgraph's
  `eq_tsb` would compare a pair of two bundle types, a node with its name and
  input types compares them by field name instead. Two bundles of different
  names that the lists declare as one unnamed bundle compare this way too. A
  list of `SIGNAL` can also hold unrelated bundles, which stay with `eq_tsb` and
  are unequal. The output of the comparison by name in the image is kept until
  an input ticks, so an unequal result that 0.9.41 gave for two such bundles
  lasts until then. Lists that 0.9.41 could not compare by element, such as
  `TS[T]` beside `TS[Optional[T]]`, compare whole in one node.

  Two `TS[float]` elements of a list that declares `TS[Optional[float]]` compare
  as `eq_` compares two `TS[float]`: within 1e-10, and infinity is not equal to
  infinity.

  Some images of such lists are still refused. 0.9.41 had one `eq_tsb` node for
  every comparison of the same two bundles in the same order. The comparison by
  name has another answer, so it needs a node of its own, and the graph has one
  node more, where the component also compares the two bundles

  - directly, with `eq_` or with `ne_`; or
  - in two lists that declare different types.

A node signs its scalars, so a change to how Python source is read as one also
changes the signature. Two readings changed after 0.9.41 (hgraph#2590): a
duration in float seconds is rounded, not truncated, and a position with nothing
but `None` under it is quiet, not an empty child. An unchanged graph still loads
an image of 0.9.41 (hgraph#2650):

- *Reading.* The code that reads changed scalars reports each difference to the
  `ReleasedReadingScope` around it. Every reading of a scalar at wiring goes
  through a `ReleasedReader`: the arguments of a call, those of a Python node,
  the defaults of an overload, the target of a `const`, and the constant key of
  a `mesh_`. Where something differed it reads the source again as 0.9.41 did,
  and signs each form under its own reading. It collects both forms in
  `manifest::ReleasedForms`, with each duration that differed, because the code of
  a graph can take a duration out of the scalar and wire it by itself.
- *Wiring.* `manifest::ReleasedFormsScope` keeps the forms active while the call
  resolves and wires, so also for a plain value that a `**kwargs` collector takes
  as a constant, for the body of an overload and for child graphs. `dmap_` and
  `spawn_` put the durations into the recipe of a worker, which wires its part
  with them.
- *Signing.* Only a node in a component is signed. Where forms are active it
  writes its contract twice, the second time in a released `ReleasedSigningScope`,
  where `encode_manifest_scalar` writes the released form of a scalar at any depth.
  Two nodes that differ in a released form only are not shared, as they were not
  in 0.9.41.
- *Kept objects.* A dataclass that is no `CompoundScalar` stays a Python object,
  whose fields are read when they are used. So they are read by the signing
  itself: the first contract notes a difference (`sign_as_released`), and the
  second one reads as 0.9.41 did.
- `NodeCheckpointIdentity::signature` has the scalars of 0.9.41. The owner of a
  child graph signs this one, so no other signature changes.
- `NodeCheckpointIdentity::present_signature` has the present scalars, where they
  differ. A new image records it.
- A restore accepts an image that has either. A constant has ticked, so its node
  keeps the value in the image. All else has the present scalar: a new child
  graph, such as one of a new key, and any other node when it next evaluates.

A new image so tells apart two scalars that 0.9.41 did not, such as `1.9e-6` and
one microsecond. These cases remain:

- An image that signs one microsecond also loads where the scalar is now
  `1.9e-6`, because an image of 0.9.41 for either is the same.
- Where one component has the same node with both, 0.9.41 had one node for them
  and there are two now, so its image is refused.
- Where one call has a duration in float seconds and, inside another scalar, the
  exact duration that it is rounded to, both can sign the released form. An image
  of 0.9.41 is then refused. The same holds for an exact duration in a call that
  an enclosing call wires, such as in the body of an overload, where the enclosing
  call has the one in float seconds.
- A case of a `switch_` selects by the present reading of its key. Where the key
  is, or has in it, a duration in float seconds that is read differently, the
  image of 0.9.41 is refused. No result may change silently.

`extensions/persistence/python/tests/test_released_checkpoints.py` holds images
that 0.9.41 and 0.8.27 wrote and loads them. The latter are in version 1. It has
one for each way that a scalar can reach a signature. There is none for a plain
value that a native operator takes by position, such as one in the tail of
`print_`: 0.9.41 refuses to checkpoint its `operator_auto_const` node.

### Equal scalar arguments in 0.9.45

A class registers when hgraph first sees it. In 0.9.43 and 0.9.44, registering
a class between two calls with equal scalar arguments could cause the calls to
produce two nodes. As of 0.9.45 those calls share one node. The graph signature
then changes, so recovery refuses a checkpoint that contains the extra node
(hgraph#2665). This applies to the following arguments when `Rate` has a subclass.

- A typed set or dictionary keyed by `Rate`, or by a holder or tuple containing
  it, including `const(..., TS[frozenset[RateHolder]])` and
  `const(..., TS[dict[RateHolder, int]])`.
- An object with a `frozenset[Rate]` or `dict[Rate, int]` field.
- A nested value such as `Env(Holder(Rate(3)))` where `Holder` also has a subclass.
- A dictionary or set directly containing an object whose container field holds
  a polymorphic class. Examples include `{"a": Row((Rate(3),))}` and an object
  with a `dict[str, Rate]` field.
- A plain dataclass with a polymorphic field, when two instances differ only in
  fields excluded by `compare=False` or ignored by the class's own `__eq__`.
  Python equality now applies across layouts. If either instance is unhashable
  or its `__hash__` raises, only the same object compares equal. When comparing
  tuples, two distinct such instances give an unordered result even if
  `__eq__` returns true. Comparison stops at that item.

### One detached scalar layout (hgraph#2665, #2653, #2660)

Detached scalars outside a running graph now use one fixed layout per declared
schema (`ValuePlanFactory::scalar_type_for`) rather than a snapshot-dependent
layout or flat fallback. Recovery also refuses `0.9.43`–`0.9.46` images whose
saved scalar signatures recorded corrupted or silently sliced values:

- A dictionary or set holding a `CompoundScalar` that has a subclass
  (`hgraph#2653`), where `0.9.43`–`0.9.46` copied realized union bytes into
  canonical flat storage and signed pointer bytes in place of field values.
- A tuple holding a `CompoundScalar` whose base-typed field held a subclass
  (`hgraph#2660`), where `0.9.43`–`0.9.46` re-converted the tuple into flat
  storage and signed the sliced base fields.
- A late subclass defined during wiring after its base was already used (for
  example `Holder(Late(4, 5))` typed `object` or `Holder`, or
  `(Holder(Late(4, 5)),)`), where `0.9.43`–`0.9.46` silently cut `Late(4, 5)`
  down to `Rate(4)` and signed that; detached scalars now preserve `Late(4, 5)`
  outside a running graph.

The check runs before restore. The error names the saved and target components
and points to the scalar class and relevant field, such as `Row.row`,
`RateHolder.rate`, or `Plain.note`. A custom equality method need not declare
which fields it ignores, and a top-level `CompoundScalar` has no enclosing
field, so the message can name just the class. To continue from empty state,
start without a previous checkpoint. This change leaves the image format,
schema descriptors, recordings and value stores unchanged.

`extensions/persistence/python/tests/test_released_class_checkpoints.py` checks
36 images written by the published 0.9.43 wheels, including 17 that still load
and 19 that are refused by name before restore.
The adjacent `compare_released_scalars.py` compares 7,476 scalar arguments
against a release. It runs each write, standalone execution and restore in a
fresh process so the intervening class registers on every trial.

Recovery uses these phases:

1. Load the explicitly selected predecessor and validate version, component,
   revision, static graph contracts, and interval bounds.
2. Prepare supported dynamic owners and their children at the saved slots,
   importing owned endpoint values and source baselines without starting graphs.
   Queue reference fixups while restoring their original endpoint clocks.
   Mark each selected node through the existing `clear_restored_schedule` cold
   seam so graph startup cannot overwrite a restored REF observation clock with
   fresh activation sampling. Unselected nodes still start fresh. This prevents
   replaying a pre-cut event into a stateful consumer; source events newly
   admitted at the restart boundary remain observable under the existing
   restored-start activity checks.
3. Allocate the recorded synthetic adapters without publishing or following
   unresolved references; every owning endpoint now has a stable address.
4. Resolve internal reference locators, then restore adapter bindings and clocks.
5. Finalize owner-specific aliases and derived topology without evaluating
   historical inputs.
6. Run ordinary start hooks and start the prepared nested graphs in owner order.
   Restore each node's saved input activity and discard historical bootstrap
   schedules, while preserving freshly admitted source events. Restore the
   dedicated scheduler element, rebuild its tag index, and notify the graph of
   the earliest pending event, including events exactly at the restart time.
   A restart after a saved deadline is refused before endpoint import.

Component input boundaries forward the original endpoint rather than copying
deltas: even an uninterrupted configured run must retain the source integer-slot
allocation and free-list order. Copying a removal delta can change the next
insertion order and thus an order-sensitive reduction. The existing lifecycle
observer seam coordinates preparation and start; it does not add a parallel
runtime lifecycle implemented in Python.

The boundary binds even an initially invalid value before consumers start, so
an internal reference keeps following the endpoint when its first value arrives.
If preparation or startup fails, the session detaches restored subscriptions
while all prepared graph storage is still alive, before ordinary rollback can
destroy children. Successful root startup releases that preparation inventory;
later dynamic-child failures cannot traverse retired graph allocations.

The image records value/structural input observation paths. Restore reinstates
these after each node's start hook so a passivated input stays passive. Static
input projections are supported, including Python argument bundles; per-element
activity inside a peered collection is explicitly refused.

At a completed root cycle, capture runs after deferred notifications and before
stop destroys nested graphs. Commit runs only after normal stop succeeds. Error
capture inside managed nodes is rejected so a swallowed exception cannot turn
a partial evaluation into a completed day. Encoding fails closed before
publication and every image carries a checksum verified on read; a full
decode-and-re-encode comparison is available on request (RFC 0039).

Core exposes owned images and load/commit callbacks through `GlobalState`; it
has no dependency on the persistence extension. Core also owns the canonical
image encoding (`hgraph/runtime/checkpoint_codec.h`, RFC 0039), because the same
bytes are what a worker-hosted graph returns to its owner. The extension owns
the durable envelope, storage configuration, predecessor selection, and
publication. Python adapts
user callables and configuration to these native paths.

Bulk endpoint import and storage are proportional to the complete retained image,
including reserved keyed capacity. Key import plans the free stack once, then
imports live slots in constant time apart from key hashing/copying. The coordinator
indexes child images and adapter cursors once instead of searching each inventory
for every restored child or reference. Its endpoint *position* index -- one
locator per dictionary child, bundle field and list element -- costs as much as
the state it describes and is consulted only by reference locators and adapter
inventories, so it is built on the first lookup; a component with no references
never builds it. Keyed validation claims slots in one bitmap pass and detects
duplicate keys through a flat set of borrowed keys, converting a key only when
it does not already carry the destination binding. Graph ordinal ordering and mesh dependency
ordering retain their ordered-container/sorting costs. Windows instead store one typed sequence
of live samples and their chronological timestamps, without ring spare capacity,
per-sample endpoint images, or transient removed/reset deltas. Their restore is
linear in live samples and does not replay pushes or expire retained samples.
This implementation trades keyed snapshot
size for exact slot reuse and straightforward validation. Checkpoint operations
do not run per tick; selected component input wrappers forward the source
endpoint and preserve its keyed storage.
Periodic snapshots with an input journal can reuse these image contracts once
source cursors, replay ordering, and effect suppression have explicit contracts.

## Delivery steps

1. Add representation-owned exact endpoint images and quiet import, with
   explicit eligibility and native round-trip tests.
2. Add component ownership/identity during wiring, automatic endpoint capture,
   restore before start, and successful-run capture/publication coordination.
3. Add map membership/child capture and restore without historical bootstrap
   evaluations. Reject dynamic owners without checkpoint operations.
4. Add an immutable durable checkpoint store in hgraph-persistence, native and
   Python configuration, and a process-restart example.
5. Prove uninterrupted-versus-restarted behavior, partial failure and changed
   schema rejection through public native and Python wiring.
6. Run fresh full native and Python 3.14 compatibility gates on macOS and Linux,
   installed-SDK consumers, appropriate sanitizer coverage, and Windows
   validation when a suitable host is available.

Steps 1–5 are implemented for the declared component subset. Acceptance includes
native and Python public-wiring restart tests, real process restart through the
durable example, malformed image refusal, and no publication after evaluation,
stop, or encoding failure. Full-graph, wall-clock scheduler recovery, references
outside the component boundary, and input-tail replay support remain outside
this implementation. Python component `recordable_id` and per-node
`__recordable_id__` remain optional; omitted IDs use the existing function-name
and structural defaults. The application revision remains an explicit semantic
compatibility contract.

The scenario expansion adds the following owner-specific recovery contracts:

- Dynamic list maps retain live child indices and index creation clocks. Shrunk
  children are retired; regrowth creates fresh state.
- Keyed maps record a bounded capacity/live/inactive-slot partition and validate
  it before allocating child graph storage. The inactive complement is validation
  metadata; the source endpoint remains responsible for exact free-stack order.
- Reductions retain dense leaf order, source slots, tree capacity, combiner
  state, and hidden publication endpoints. Ordered reductions preserve order.
  Restore checks that saved leaves exhaust the valid source membership before
  starting any child, as well as checking each individual leaf's slot and key.
- Owned-output meshes retain instance slots, dependencies, ranks, key clocks,
  and pending removals. Private sibling/key-set subscriptions rebind quietly.
- Forwarding endpoints use owner-selected sources and clock-only images.
  The first release includes ordinal locators for internal REF endpoints and
  records synthetic adapter recipes and clocks, including fixed-list ordered-reduce
  selection. Referring outside the closed component remains unsupported.
- Count and duration TSW retain values, timestamps, warmup and invalidation.
  Duration expiry keeps its existing incoming-sample semantics.

Validation compares uninterrupted traces with every individual split and repeated
single-cycle restarts, including empty/invalid state, quiet intervals, partial
structures, churn, nested maps, reductions, recursive meshes, and window resets.
Malformed images and failure publication remain separate negative tests.

The first-release implementation includes durable Python scenarios and
native coverage for its supported runtime paths. Reference scenarios include
retargeting, empty and bound-invalid targets, non-peered structures with partial
child validity, recordable-state references, mapped membership churn, moving recursive-mesh subscriptions, and
malformed locators and adapter inventories. Capture excludes cached adapters
whose source slots have retired; a saved reference to a retired endpoint is
still refused.

| Implementation acceptance gate | Result |
| --- | --- |
| Fresh native acceptance builds and final complete suites | 1,918 passed on each of macOS, Linux, and Windows (MSVC 19.51) |
| Python 3.12 stable-ABI wheel, fresh Python 3.14 non-WIP suite | 3,486 passed, 10 skipped on each of macOS, Linux, and Windows |
| Persistence Python suite, including separate-process example | macOS and Windows: 642 passed, 1 skipped; Linux: 643 passed |
| Installed core and persistence C++ SDK consumers | Passed on all three platforms, including durable window and internal-reference restarts |
| Linux AddressSanitizer | 1,813 core cases plus 14 checkpoint-store cases passed; leak detection disabled according to the documented retained-cache test convention |
| Documentation | Sphinx dummy build with warnings treated as errors passed |

The native durable integration uses the public component and evaluation APIs,
reopens a local store between runs, verifies quiet restore and continuation,
and confirms that a failed subsequent day leaves its predecessor intact.
Installed SDK consumers additionally compile and run window and internal-reference component restarts
through the installed C++ boundary and persistence APIs. The reproducible TSW
benchmark and measurement definitions are in
`extensions/persistence/benchmarks/README.md`; image size follows live samples,
not configured count capacity.

The native `[checkpoint-scaling]` filter selects opt-in benchmarks for planned
key import, a bulk adapter reverse index, and complete mapped-child runs. Run
`cmake-build-cpp/tests/cpp/hgraph_unit_tests '[checkpoint-scaling]'` after a
Release build. Normal correctness tests exclude these timing cases. Key/import
and adapter measurements include their one-time index/plan construction; mapped
measurements include wiring, evaluation, capture, and teardown, with a separate
quiet resumed run. They are scaling evidence, not wall-clock test thresholds.

The first release also refuses keyed interior adapters (for example, a `TSD` of
REF values observed as an ordinary `TSD`) and REF values inside custom hidden-owner
endpoint images whose owner does not supply reference-aware checkpointing.
Ordinary node recordable-state endpoints do receive the reference context.
Owner-specific forwarding-terminal restrictions still apply. A full graph
image, schedule-operator progress, online snapshot/suspend, and input journal
replay remain future work. Images use format version 5, recording keyed input
activity and its selected key. Version 4 added independent pending node scheduler
data to the profile/compression framing from version 3.
Core reads versions 2, 3 and 4; the persistence extension also reads the version 1
envelope published by hgraph 0.8.25-0.8.27. Older images have no scheduler data.
Unknown versions are rejected rather than migrated.
