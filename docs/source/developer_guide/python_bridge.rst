Python Bridge Internals
=======================

This page is the design record for the *implementation* of the Python bridge:
how the code is organised, and — more importantly — the non-obvious invariants
that make it correct. Its companion, :doc:`python_integration`, records the
*behavioural* contract (what the bridge supports and why); this page records
where things live and the "why is it like this?" answers that are otherwise
scattered across inline comments. If something in the bridge looks wrong,
check the table at the end before "fixing" it.

Two layers, one direction
-------------------------

The bridge is two artifacts:

- ``_hgraph`` — the nanobind extension module (sources in ``python/*.cpp`` /
  ``python/*.h``), a thin, *erased* projection of the C++ runtime: type
  handles, wiring verbs, runtime views, and the Python user-node trampolines.
- ``hgraph`` — the pure-Python package (``python/hgraph/``), which reproduces
  the hgraph authoring surface (decorators, type subscripts, operator sugar,
  the test harness) *over* ``_hgraph``.

Direction matters (ruling 2026-07-06, recorded in the memory corpus and
:doc:`parity_matrix`): **the C++ API is primary**. Anything exposed to Python
must be C++-clean first; the Python layer adapts calling conventions, it never
holds runtime state of its own beyond wiring-time bookkeeping. The erased
contract is the load-bearing idea: Python never sees templates, only
registry-resolved operators addressed by name and schema.

Module map — C++ side (``python/``)
-----------------------------------

``module.cpp`` is a thin orchestrator: module init (exception translator,
leak-warning policy, slot wiring, standard-operator registration), the
``bind_*`` calls, and the reset entry points. Everything else lives in domain
files:

============================ ==================================================
File                          Contents
============================ ==================================================
``module_internal.h``         ``PyObj`` (the object-scalar carrier) + the
                              value-conversion API shared with
                              ``value_conversion.cpp``.
``object_semantics.h``        The Python-object value contract
                              (``object_hash`` / ``object_equals`` /
                              ``object_compare`` / ``object_str``), the one
                              definition every ops table that stores a
                              ``PyObject`` delegates to; implemented behind
                              ``src/hgraph/python/impl/``.
``py_carriers.h``             Small cross-TU carrier structs handed to/from
                              Python (``PyTsType``, ``PyValueType``, patterns,
                              -- a ``TS[...]`` *argument* crosses as the core
                              ``TypeCarrier`` scalar, RFC 0033 --
                              ``PyPort``, ``PyNodeRef``/``PyNodeRecord``,
                              ``PySender``, ``PyServiceDesc``, switch/dispatch
                              cases, feedback) and their ``std::hash`` /
                              ``scalar_name`` specializations.
``py_runtime.h``              The runtime view structs user nodes touch during
                              evaluation (``PyTimeSeries``, ``PyOutput``,
                              ``PyStateRef``, ``PyScheduler``, ``PyEvalClock``,
                              ``PyRecordableState``, ``PyRuntimeGlobalState``).
``py_wiring.h/.cpp``          ``PyWiring``/``PyRun`` (wiring + run loop entry),
                              the leaked graph-fn/WiredFn/node registries, and
                              ``bind_wiring()`` (Wiring/Run classes, node_ref,
                              graph_fn, switch/dispatch/feedback, component).
``py_nodes.cpp``              The Python user-node machinery: call shape,
                              input activity, lifecycle assembly, the
                              compute/sink/generator trampolines, harness
                              replay/record, and ``register_python_overloads()``
                              (the single registration list used by module init
                              AND ``reset_registries`` — keep it single).
``py_type_system.cpp``        ``bind_type_system()``: type constructors and
                              introspection, patterns, ``ResolutionScope``,
                              generic-target resolution, and
                              ``register_python_overload``.
``py_ports.cpp``              ``bind_ports()``: ``Port``, port tags, the
                              TSB/TSL packing block (``tsb_port``/``tsl_port``/
                              ``bundle_port``), ``TimeSeriesRef``.
``py_state_services.cpp``     ``bind_state_and_services()``: ``_GlobalState``,
                              record/replay config, services/adaptors/context,
                              the runtime view bindings, Arrow in/out, enum and
                              sentinel slot setters.
``py_bindings.h``             The ``bind_*`` / ``register_python_overloads``
                              declarations ``module.cpp`` calls.
``value_conversion.cpp``      Value ↔ Python object conversion, bound onto the
                              ops tables (see *No kind-switches* below).
============================ ==================================================

All promoted types live in ``namespace hgraph::python_bridge``. Do **not**
move a type back into an anonymous namespace if it crosses a translation-unit
boundary: nanobind identifies bound types by ``std::type_index``, and
anonymous-namespace types have per-TU identity — the failure mode is
"type not registered" at *runtime*, not a link error.

Module map — Python side (``python/hgraph/``)
---------------------------------------------

The wiring layer lives in the ``_wiring/`` package (the historical
``_runtime.py`` module is gone; ``hgraph/__init__.py`` re-exports the public
surface, internal consumers — including the C++ side's import of the
global-state push/pop hooks — address ``hgraph._wiring`` directly):

============================ ==================================================
Module                        Contents
============================ ==================================================
``_wiring/_core.py``          The wiring stack (``_wiring_stack`` — THE single
                              list) and top-level wiring lock, ``WiringPort`` + all attached sugar,
                              ``wire()``, ``_OperatorFunction``, the wiring
                              error hierarchy, context publication.
``_wiring/_sentinels.py``     ``REMOVED``/``Removed``/``_SetDelta`` and delta
                              simplification (identities handed to C++ at
                              import — define once, only re-export).
``_wiring/_state.py``         ``GlobalState``/``GlobalContext``, record/replay
                              config and scopes, the runtime global-state
                              push/pop hooks called from C++.
``_wiring/_markers.py``       Injectable markers (``STATE``/``SCHEDULER``/
                              ``CLOCK``/``LOGGER``/``RECORDABLE_STATE``/
                              ``TS_OUT``/``TSB_OUT``) and the lazy type-kind
                              caches.
``_wiring/_operator.py``      ``@operator``, overload registration, the wire
                              trampoline, dispatch machinery.
``_wiring/_node.py``          ``_PyNode`` (signature binding + call
                              normalisation), ``@compute_node``/``@sink_node``,
                              ``lift``, ``@generator``, ``push_queue``.
                              Every node kind derives its native layout string
                              (``s`` scalar, ``Q``/``R`` state, injectable
                              markers, ``i`` stop-hook input, ``o`` the
                              stop hook's view of the output) through the one
                              ``_lifecycle_layout`` walk; the eval builder adds
                              the time-series codes on top. Six per-kind copies of
                              that walk existed until 2026-09-05; the
                              ``wiring-layout-scalar-appends`` ratchet keeps one.
``_wiring/_graph.py``         ``_GraphFn``/``@graph``, graph-fn wrapping,
                              auto-resolution, ``@component``.
``_wiring/_compose.py``       Higher-order wiring (``map_``/``reduce``/
                              ``switch_``/``mesh_``), ``combine``/``convert``/
                              ``collect``/``emit``, ``feedback``,
                              ``DebugContext``, casts.
``_wiring/_services.py``      Service/adaptor decorators and impl binding,
                              ``context``.
``_wiring/_runner.py``        ``run_graph``, ``evaluate_graph``, and the
                              ``eval_node`` test harness.
============================ ==================================================

The siblings are unchanged: ``_types.py`` (type expressions), ``_compat.py``
(upstream-parity shims + known-gap machinery), ``_signature.py``, ``_table.py``,
``nodes.py``, ``arrow.py``, and the thin ``test``/``stream``/``adaptors``
subpackages.

Two structural rules keep the package importable:

- The intra-``_wiring`` *top-level* import graph is acyclic
  (sentinels → state → markers → operator → node → graph → compose, with
  ``_core`` feeding everything); forward references are resolved by lazy
  in-function imports only.
- Cycles are broken by *lazy in-function imports* (there are ~55 of them, e.g.
  ``._types`` ↔ the wiring layer). When moving code, preserve the lazy edge —
  promoting one to module top is how import-order bugs are born.

**One result path for Python graph bodies.** A ``@graph`` function and a
Python graph registered as an operator overload (the wire trampoline) both
return through ``_graph_result_port`` in ``_graph.py``. A structural result
stays structural, so the C++ sub-graph finalization gives it the zero-copy
structural-REF terminal, and a projected result keeps its endpoint path. The
trampoline used to copy both shapes through a ``__materialize`` value node
instead. The copy gave every passed-through field a new identity, so a
``dispatch`` branch returning ``state.copy_with(done=True)`` re-ticked any
consumer later re-pointed back to ``state`` (:doc:`nested_graphs`,
"Pass-through outputs").

Teardown and immortality
------------------------

The single most misleading-looking property of the bridge: **many things leak
on purpose.**

The core registries (TypeRegistry, plan factories, OperatorRegistry) and the
bridge-side registries (graph-callable records, the WiredFn context table,
node records, the enum/bundle class maps, the slot objects in
``include/hgraph/python/bridge_state.h``) are immortal ``new``-leaked
singletons. The reason is recorded history, not sloppiness: in a shared
module, cross-TU static destruction order destroyed interned bindings *before*
the operator impls' default ``Value``\ s that referenced them — a segfault at
interpreter exit. The rule that fell out: **registries outlive everything**;
long-lived immutable artifacts are never destroyed, and Python objects held by
immortal records deliberately survive interpreter teardown.

Consequences you should expect rather than fix:

- ``nb::set_leak_warnings(false)`` in module init is intentional — nanobind
  would otherwise report the immortal records as leaks at exit.
- Leak tools (ASAN leak checker, valgrind) will report the registries and the
  ``bridge_state.h`` slots. That is the design.
- ``reset_registries()`` clears and re-seeds (bumping
  ``_registry_generation()``, which keys Python-side caches like the
  compound-type cache in ``_types.py``); it is the only sanctioned way to
  "free" registry state, and metadata handles must be re-looked-up afterwards.

A registry that finds a Python object by its **address** holds a reference to
that object for as long as the entry stands (hgraph#2538). CPython gives the
address of a freed class to a later one, which would then be taken for the
first: a plain class converted as an enum, or a new enum read as an ``int``.
This applies to the enum, native-scalar and opaque class maps, the classes
schema-free conversion has asked the DSL about, and the graph-callable and
node records. A class so registered therefore lives until
``reset_registries()``, also when a later class of its name has taken its type
over. The classes asked about are released by the first conversion after the
reset.

GIL boundaries
--------------

The runtime evaluates without the GIL: ``PyWiring::run`` releases it the
instant the native run loop is entered. The Python bridge configures the
executor's optional phase runner with one ordinary
``nanobind::gil_scoped_acquire``. That runner invokes the complete root start
phase, each complete root evaluation cycle, and the complete stop-and-cleanup
phase inside the guard. Evaluation notifications, lifecycle observers, nested
graphs, argument/result conversion, user calls, exception translation, and
Python-owned node teardown therefore share the phase's single acquisition.

The guard and phase invocation are nested on one C++ stack; no GIL ownership
state is handed between observers, callbacks, or nodes. An escaping exception
unwinds the evaluation guard normally, after which error cleanup enters the
stop phase under a fresh guard. A cycle containing any number of Python nodes
still performs exactly one acquire/release pair. The GIL is free during native
executor scheduling and while the real-time loop waits between cycles,
preserving the sender-liveness guarantee for Python feeder threads.

Runtime ``GlobalState`` access follows the normal injectable path. A Python
graph or node declares a ``GlobalState`` parameter; the bridge constructs its
guarded projection directly from the native ``GlobalStateView`` injected into
that callback. ``GlobalState.instance()`` is wiring/configuration convenience
only and raises during graph execution, preventing an ambient runtime-state
path from competing with injection. Nodes that do not request the injectable
perform no runtime-state lookup or wrapper construction. The fast compute path
does not accept injectable arguments and keeps its transient-view guard in its
node-owned cache, so evaluation uses neither C++ thread-local state nor a
process-global runtime context.

The phase runner is an optional, first-class C++ executor facility and is
unset for ordinary native C++ execution. Nodes that need an embedding context
declare ``requires_phase_runner``; Python nodes do so, and nested-node builders
propagate that property from their child plans. The Python bridge installs the
runner only when the finished root graph opts in (or when Python lifecycle
observers were supplied);
``lower`` applies the same rule. A pure-native graph authored through Python
therefore retains the native executor fast path, while dynamically-created
nested Python graphs remain covered without thread-local activation or
per-node fallbacks. Python work outside executor phases — wiring callbacks,
overload resolution, Python-owned values whose lifetime can escape a run, and
exceptional notification-callable destruction — retains a local guard.
Push-source senders still *release* the GIL around the blocking C++ send from
Python threads.

The lock-ordering rules live in :doc:`python_integration` (*GIL And Runtime
Locks*). Keep the phase guard around the complete executor phase; do not
extend it across native executor scheduling or waits.
The historical before/after record was consolidated into the final benchmark
cut. The current cross-platform performance record is
``benchmarks/results/baseline-summary-20260809.md``.

Consumer-selected Python value storage
--------------------------------------

Issue #204 avoids repeated Python-to-C++-to-Python conversion without a
run-global side table. During graph completion, wiring classifies every
ordinary ``TS`` output by its readers and asks ``ValuePlanFactory`` for one of
three physical representations:

* native-only outputs keep the canonical C++ value;
* outputs with both Python and native readers keep the canonical C++ value
  plus one inline, optional retained ``PyObject``;
* Python-produced outputs whose complete readership is Python retain the
  normalized Python value directly and do not construct the corresponding C++
  value.

The declared schema does not change. The value factory owns the representation
policy and may conservatively decline either Python-aware request; the Python
half of that policy is the bridge's registered ``PythonStorageProvider``
(below, "Python-object semantics"). The first
implementation retains standard scalar strings/bytes, Python-owned named
Bundles, fixed tuples, and dynamic lists or variadic tuples whose elements are
recursively retainable. It declines Python-aware storage for cheap
bool/int/float values, mutable set/map storage, shaped arrays, ``Any``, and
other schemas until measurement and a complete read-shape policy justify them.
Existing Python-owned named-Bundle bindings already provide the direct
representation.

Python-only storage requires a complete proof: the producer is a Python node,
every direct reader is a Python node, and the output does not cross a graph or
nested-graph boundary. Native readers, child projections, forwarding
endpoints, record/replay boundaries, and escaped graph outputs force native
storage. A mixed output leaves its ordinary value binding canonical so typed
C++ ``ValueView`` checks remain valid; its retained object is an adjacent field
in the same planned allocation.

Python-only writes validate and normalize the Python read shape before
retaining the object. For example, a list returned for ``TS[tuple[T, ...]]`` is
retained as a tuple.

**Mixed outputs read their source once.** A mixed write converts the source
into the native value, which is the one canonical value: both representations
come from it, so a source whose reads change cannot make Python and native
readers disagree, and the output accepts exactly what native storage accepts.
The write keeps the source object in the inline cache only when it already is
what the native value reads back (``is_canonical_python_value``): exact builtin
scalars, tuples and lists all the way down, checked without running user code,
or a Python-owned Bundle instance, kept by identity. Any other source leaves
the cache empty.

Native writes invalidate the inline cache, and a Python read lazily fills an
empty cache after converting the native value. The holder is destroyed with the
output's normal planned storage, so nested graph deletion, slot reuse, exceptions, and run teardown all follow the
existing output lifetime protocol; no TLS lookup, per-tick hash probe, or
node-stop cleanup hook is involved. Returning the same object is within
contract because output values are immutable by graph semantics (mutating one
from Python is UB) and matches upstream hgraph's reference-passing behaviour.

Python-owned Bundle bindings
----------------------------

RFC 0004 adds a second owning representation for named Bundles without adding
a value kind. ``src/hgraph/python/bridge_state.cpp`` owns the bridge-only
``PythonBundleValue`` and its binding registry. A value retains the exact
``PyObject *``, its active concrete schema, its realised binding, and a lazy
cache of projected fields. The public C++ surface remains
``ValueTypeRef``/``BundleView``; neither ``PyObject`` nor the carrier layout is
part of the SDK.

The binding is deliberately non-composite but supplies complete read-only
``IndexedValueOps``. ``element_at`` performs normal Python attribute lookup
under the GIL and converts only the requested field into its declared realised
binding. Generic Bundle code therefore selects on indexed capability, not on
Python ownership. Whole-object copy, move, conversion, equality, hashing,
formatting, and destruction acquire the GIL where Python is involved.

The named Bundle's anonymous structural twin remains the assembly format.
``TSB[PythonClass]`` stores that field-expanded shape, while
``BundleBuilder`` and ``as_scalar_ts`` erase the source and ask the owning
binding to construct the Python class. The optional
``ValueOps::can_materialize_source`` policy permits construction when every
required constructor field is valid, even if defaulted or ``init=False``
fields are absent. Bindings without that capability keep the normal
all-fields-valid rule.

Python-side schema extraction and generic specialisation live in
``hgraph._types``. Class identity, not rendered name or field shape, is the
registration key. A concrete generic alias is retained beside its shared
Python origin so ``Box[int]`` and ``Box[str]`` have distinct nominal schemas
and dispatcher tags. Runtime conversion first uses exact class/specialisation
information, then MRO and field-schema matching; ambiguous inference is an
error.

Registration records and owning bindings follow the bridge's immortality
rule. ``reset_registries`` clears the lookup maps and invalidates Python-side
generation-keyed caches, but already-published binding objects are never
destroyed during interpreter teardown.

Serialized wiring, concurrent execution
---------------------------------------

Wiring state is a module-level stack (``_wiring/_core.py::_wiring_stack``),
*not* a thread-local. Top-level ``run_graph`` / ``evaluate_graph`` /
``eval_node`` authoring is serialized by ``_wiring_lock`` because both that stack and native operator
registration are process-wide. The lock remains held through
``Wiring::finish()`` and service materialization, where C++ can re-enter Python
wiring, and is released as soon as the native executor has been constructed.
The executor run therefore does not hold the wiring lock: distinct native
executors can progress concurrently on different threads. Nothing in that
path is a C++ thread-local (``runtime-thread-locals`` is at zero): the seed
state is bound to the ``Wiring`` explicitly, and the wiring-time realization
policy is read from that binding (``Wiring::realization_options``).

C++ re-enters Python wiring through the *borrowed wiring* pattern: when the C++
side calls back into a Python graph function (graph-fn wrapper) or a Python
overload (wire trampoline), it hands over a borrowed ``PyWiring``; the Python
side pushes it onto ``_wiring_stack``, wires, and pops. Both re-entry sites
follow the same push/try/finally/pop shape — if you add a third, copy it exactly.

``_wiring_stack`` must remain the **same list object** everywhere it is
visible (``hgraph._wiring._core``, the ``hgraph._wiring`` aggregation, and
``arrow.py``'s import); nothing may ever rebind it.

Private submodules (``hgraph._wiring``, ``hgraph._types``, ``hgraph._compat``,
…) are **internal-only**: test code and anything outside the package import
from the ``hgraph`` root (which re-exports the full supported surface) or the
public subpackages. Test code that needs to intercept wiring uses the
sanctioned seam ``hgraph.test.use_wiring(stub)`` rather than touching the
stack; it and ``hgraph.test.wiring_context()`` hold ``_wiring_lock`` until they
close, as a top-level run does while it wires. (The one recorded exception: the compound-scalar hierarchy tests read
the interned value-type metadata via ``hgraph._types._value_type`` — there is
no public metadata-introspection surface, and adding one sits inside the
shelved CompoundScalar design space.)

The erased operator contract
----------------------------

Registry pattern-matching owns **all** dispatch. The bridge never selects an
overload by parameter *label*, operator *name* heuristics, or Python-side
type tests — that lesson recurred three times before it became a standing
ruling (see :doc:`operators` and the parity matrix). Calling-convention
questions (does a subscript name the output? does a scalar kwarg lift to
``const``?) are answered by registry introspection
(``operator_output_is_selective``, resolution retries), never by name.

**A type as a runtime value** (RFC 0042). The same ``TypeCarrier`` is an
ordinary scalar named ``type``, so a native schema can hold types (a
``TableSchema``'s ``tp`` and ``types``). Its Python conversion is a hook pair
installed by ``bind_type_system``, the mechanism ``WiredFn`` uses. To Python
a type is what a type argument crosses as, below. From Python it accepts
whatever a type-argument slot accepts (``_carrier_value``: a ``TS[...]``
expression, a class, a schema or a size). Conversion resolves through
Python-level caches and takes no type-system locks per tick. A type's text is
its name (``int``, ``TS[int]``); it serialises as its kind-tagged name
(``scalar:int``, ``ts:TS[int]``), see *Type values* in the scalar plans page. Python has no annotation of its own for the
scalar: ``type`` is the Python-object scalar, so a user meets a type value
through a native schema's field.

A ``TS[...]`` expression passed as an *argument* is a type argument
(RFC 0033): ``py_wiring.cpp`` mints the core ``TypeCarrier`` scalar for it,
the registry matches it against a ``TypeArg`` parameter's carried pattern
(``type_carrier_match``, exposed to Python as
``ResolutionScope.match_carrier``), and ``operator_scalar_to_py`` hands it
back to resolvers, ``requires`` and the wire trampoline as the type it
carries (a ``TsType``, the Python annotation of a scalar schema through
``python_type_for_value``, or a size). The Python side owns no carrier
rule of its own any more (``wiring-type-carrier-sites`` is at zero):

* ``_register_overload`` lowers a ``type[X]`` parameter to a
  ``_hgraph.type_arg_pattern(carried, default_pattern)`` entry --
  ``_carried_pattern`` turns ``X`` into the bridge ``TypePattern`` /
  ``ScalarPattern`` / ``SizePattern`` the one matcher takes, ``AUTO_RESOLVE``
  and a variable or ``TS[K]`` default become the deferred default pattern,
  and a concrete class default becomes a carrier value. The registry then
  matches, defers, materialises and ranks it like a C++ ``TypeArg``; the
  wire trampoline only re-spells the materialised value for the body
  (``_carrier_to_python``: a ``TsType`` as a ``TS[...]`` expression, a size
  as the ``Size``-like object with ``.SIZE``).
* A decorated node or graph called directly follows the same order in
  Python: a supplied ``type[...]`` value goes through
  ``ResolutionScope.match_carrier`` before the resolvers run
  (``_match_type_carrier``; a mismatch against the whole carried pattern is
  a ``WiringError``), and ``AUTO_RESOLVE`` / variable defaults materialise
  after them (``_materialise_type_carrier`` over
  ``ResolutionScope.materialise``). Both bridge calls are thin: a bare
  variable following the form the map binds (``type[OUT]``, ``type[SIZE]``,
  an unbounded ``TypeVar`` used as a size) is the core matcher's rule, not
  the bridge's. A ``None`` value or default is an absent optional type
  argument: nothing is matched and the body receives ``None``.
* Subscripts obey one rule for every decorator kind, ``_pin_type_arguments``
  (``_resolution.py``): ``fn[VAR: X]`` pins the named variable; bare items
  fill the ``DEFAULT[...]`` variable first, then the remaining variables in
  order of first appearance; ambiguity or excess is a ``WiringError``. The
  variables come from the one collector, ``_signature_type_variables`` over
  ``_type_variables_of``; a variable that appears only in a ``*args`` /
  ``**kwargs`` collector annotation binds from the supplied arguments and is
  not a bare-item target (``publish[Row]`` names ``SCHEMA``, not the
  ``**options: TSB[TS_SCHEMA]`` schema). Registry operators without a Python
  signature keep only ``_OperatorFunction``'s registry-driven bare-item rule
  (``operator_output_is_selective``). An overload whose own output is
  concrete still resolves its ``to: type[OUT] = OUT`` parameter: the
  registry binds a bare ``OUT`` default to the candidate's resolved output
  when nothing else bound it (``operators.rst``, "Type arguments").
* A Python resolver sees a supplied or already-materialised type argument
  as the type it carries and a still-deferred one as its declared default
  (``AUTO_RESOLVE`` or the variable), the upstream ``if tp is AUTO_RESOLVE``
  idiom; the wire trampoline always receives the materialised value.
* No operator-name branch decides a type. ``apply`` resolves its output in
  the registry from the callable's declared result type (a Python value
  callable reports its return annotation through
  ``ValueCallable::output_schema``); schema-free conversion asks the DSL for
  the schema of a class it has never seen through the annotation-schema
  resolver ``_types.py`` registers at import
  (``set_python_annotation_schema_resolver``), so ``const(Row(...))`` infers
  the nominal Bundle; ``with_columns[Row]`` is the one subscript rule over a
  public signature that declares ``DEFAULT[ROW_1]``; ``getattr_[SCALAR: X]``
  is an ordinary named pin. A pin on a variable the public return
  annotation mentions makes that annotation, resolved, the requested output
  (``_OperatorFunction._requested_output``: ``getattr_[SCALAR: str]`` asks
  for ``TS[str]``, ``with_columns[Row]`` for ``TS[Frame[Row]]``), the rule
  ``op[OUT: X]`` is one case of; it is how the descriptor overload of
  ``getattr_`` still wins over a native field read when the caller asks for
  a type the declared field does not have. The ``wiring-operator-name-branches`` ratchet is
  at four: the record/replay durability hooks and the ``getattr_`` /
  ``getitem_`` call fast paths, which belong to other families.
* Arrival is role-directed (``_core.wire`` → ``_apply_type_argument_roles``):
  the family's ``operator_carrier_parameters`` name the type-argument slots,
  and a class, ``TimeSeriesSchema`` or size handed to one crosses as the
  schema it names (``_carrier_value`` + ``_hgraph.type_carrier``), so
  ``cast_(float, ts)`` reaches the dispatcher as ``type[float]`` while
  ``const(OpaqueBase)`` stays the opaque value it is. ``AUTO_RESOLVE`` or a
  type variable at such a slot arrives as ``None``, which the dispatcher
  treats as deferred; a plain value (a ``str`` ``recordable_id`` in the slot
  a sibling overload declares as ``tp``) stays a value, for the sibling that
  takes it. A ``TS[...]`` expression is minted by the C++ arrival itself
  wherever it appears.
* ``const``'s target-directed value conversion (a leading Python scalar
  converts at the requested output's value schema) takes the family's
  positional type argument as the target when no output was requested, so
  ``const(1, TS[float])`` builds the float it always did without a
  Python-side name table promoting the type into ``output_type``.

**Reverse binding** (RFC 0033, PR C). ``python_type_for_value`` is the one
schema-to-Python-type authority. It consults the bridge's
``python_type_registry()`` first -- the annotation the DSL wrote for a
schema, recorded by ``_value_type`` through ``_hgraph.bind_python_type``
for every schema it produces, the most recent registration wins -- and only then the
opaque, native-scalar, Bundle, enum and builtin lookups, which cannot
rebuild a parameterised generic such as ``tuple[int, ...]`` or an alias.
The registry owns its reset entry point, ``clear_python_type_registry``,
which ``reset_registries`` calls beside the other bridge registries;
registration never resets anything as a side effect. This replaced the two
Python-side shadow dictionaries (``_TS_SCALAR_TYPES`` /
``_VALUE_SCALAR_TYPES``), which were keyed by native handles and never
cleared -- a handle recycled after a reset could alias a new schema to an
old annotation. A structural schema that no annotation produced -- a bound
variable inside ``tuple[K, ...]`` resolved by the matcher -- reads back as
the canonical spelling rebuilt from its elements (``tuple[T, ...]``,
``tuple[A, B]``, ``frozenset[T]``, ``dict[K, V]``), the spellings the
full-value projection already uses; an element the registries cannot name
keeps the schema handle. ``ResolutionScope.materialise(pattern)`` resolves
a deferred type argument's default in a scope -- a ``TypePattern``,
``ScalarPattern`` or ``SizePattern`` -- and projects it the same way.

Python-authored ``TimeSeriesSchema`` classes register their named TSB with the
semantic key ``(tsb, module, qualname)``, encoded as
``python::tsb::{module}::{qualname}``. The family component prevents its native
Bundle value schema from colliding with a same-named ``CompoundScalar``;
``::`` cannot occur in a Python identifier, so it also preserves the boundary
when the module and qualname both contain dots. The expression still displays
the short spelling, for example ``TSB[Pair]``.
Different modules may declare different shapes with the same short name;
redeclaring one qualified name with a changed shape fails until an explicit
test registry reset. An unchanged declaration reuses its nominal schema.
``CompoundScalar`` follows the same scoping rule through its native Bundle
namespace, placing the same ``::`` boundary before an enclosing scope. Native
extension schemas can explicitly opt into their C++ identity
with ``TimeSeriesSchema, namespace="extension.name"``, which binds
``extension.name::ClassName``. Do not infer a shared native identity from a
Python class's short name.

**A ``CompoundScalar`` binds to its native schema by name** (RFC 0042). When
a class declares ``namespace=`` and ``<namespace>::<ClassName>`` is already a
registered native schema, ``_compound_value_type`` binds the class to that
schema instead of registering one from its annotations
(``_native_schema_for`` / ``_bind_native_schema`` in ``_types.py``). The
native schema decides storage, so a field Python cannot spell -- a native
type value -- still has one representation. The binding is validated: the
field names, in order, equal the native schema's, and each annotation names
the native field's type exactly, position by position. Python spells a
native type value ``type`` (``tuple[type, ...]``): the annotation is
rewritten with a marker at each ``type`` leaf before its schema is computed,
because Python maps ``type`` and ``object`` to one scalar and the schema
alone cannot say which position is which (aliases are resolved first). The
rewrite is validation-only: nothing resolved there is recorded as a reverse
binding. A field naming the class itself or another face is a native owned
edge, ``Owned[<schema>]``, matched by the name it refers to without
materialising the target, so faces of mutually recursive native bundles
bind. An empty namespace is a
bare top-level name, as the registry spells it. A mismatch is the
registry's ``ValueError`` (*already registered with a different schema*,
as before binding existed), now naming the field. A generic specialisation has its own name
(``Name[int]``) and never binds; a class without an explicit namespace never
does either, and a namespaced class with no native twin registers from its
annotations as before. The native schema must be registered before its
Python face is first used: the core's register when ``_hgraph`` is imported,
an extension's when its native module is. Every class that bound before
still binds to the identical schema, because the registry already required
its annotation-derived fields to equal the native ones exactly.

Python-defined operators register under
``__pyop__{module}.{qualname}_{registration_id:x}``. The native bridge allocates
each registration ID from a process-lifetime sequence, never an object's
address. IDs are not recycled when a Python wrapper is collected, a Python
module is reloaded, or the test registries are reset. Existing delegates
therefore cannot bind a later declaration's overload family. Operator overloads
are durable registry entries: collecting the wrapper does not deregister them.
Repeated declarations remain isolated, including REPL and parametrised test
fixtures; this identity rule does not introduce automatic module unloading.
The registry name is identity only. The bridge records the operator's
declared name beside it (``OperatorRegistry::set_display_name``), so an error
names ``_only_int``, not ``__pyop__…``; a Python candidate is labelled with its
implementation's function name, as a C++ candidate is with its struct's.

The ``hgraph`` package exposes every registered operator as a module-level
attribute via PEP 562 (``__getattr__`` in ``__init__.py`` resolving through
``operator_function``): operator attributes *appear on first access* and are
then cached in module globals. ``dir(hgraph)`` before first access therefore
understates the surface; that is lazy resolution, not a missing export.

Value and reference crossings
-----------------------------

- **A Python ``Enum`` is a value type known by its class.** ``_value_type``
  asks the bridge (``enum_value_type_of``) for the type registered for that
  very class, and for hgraph's own ``CmpResult``, ``DivideByZero`` and
  ``ToTableMode`` is answered with their native types. A class the bridge has
  not seen registers under ``module.qualname``. A bare class name is never
  looked up, so two classes of one name in two modules are two types, and a
  user's ``CmpResult`` is not hgraph's. A class declared again under the same
  name with the same members takes over the type, and values then read back as
  its members.
- **``Optional[T]`` is its payload, or ``Null``** (RFC 0050). Directly under
  ``TS[...]``, ``Optional[T]`` and ``T | None`` become the value type
  ``optional_vt(T)``; ``_TSMeta.__getitem__`` makes that choice, so
  ``_value_type`` keeps dropping the ``None`` of a union for a field and an
  element, as before. The value's conversion gives the payload with no
  wrapper, and the ``Null`` sentinel (``null_sentinel_slot``, handed over at
  import as ``REMOVE`` is) for the unset state; it reads ``Null`` as unset
  and anything else as a payload.

  * A read splits the two meanings of ``None``. The atomic TSData *value*
    conversion turns ``Null`` into ``None``, so ``input.value`` is ``None``
    for a tick whose value is unset; the *delta* conversion keeps ``Null``,
    since ``None`` there is "not modified".
  * Where the current value stands in for a delta, a sampled rebind, the
    endpoint says how it reads: ``TSDataOps::value_as_delta_to_python_impl``,
    reached through ``value_as_delta_to_python``. An atomic TS on native
    storage installs it. So does each strategy with children, a fixed
    bundle or list, a dynamic list, a dictionary and its proxy, a
    non-peered input and a target link: its value body is written once for
    both forms (``ValueForm``) and exports each child through
    ``current_value_to_python``, so the form asked of an aggregate is the
    form every child below it is given in. A set (slot-backed or a proxy
    key set) installs it as ``{"added": <members>, "removed": <empty>}``,
    the C++ capture of the same state, which the shaper makes a
    ``SetDelta`` (hgraph#2152). A representation with no
    children and one form leaves the slot null. The facade asks the ops
    table and looks at no kind or schema. A window installs one that gives
    ``None``, which in the delta form means no update: a sampled window has
    no delta, even for a value arriving in that cycle (TYPE-11). An
    aggregate asks each child through ``sampled_child_update``: a child
    that holds a value but gives ``None`` has no update and is left out,
    so a sampled dictionary of windows exports only its removals. A child
    with no value still exports ``None``, so a ``CompoundScalar`` bundle
    keeps every field it constructs from. A position whose sample belongs
    to a link above it (``TSInputView::sampled_through_ancestor``) reads
    that form. A window that its own link re-points reads its arrival as a
    collection member (``TSInputView::is_collection_position``), and a link
    child of an aggregate does the same, so the aggregate's delta and the
    child's read agree; bound directly, it keeps its value
    (``sampled_endpoint_delta_to_python``). The view chooses that read from
    the endpoint's erased ``TSDataOps::sample_has_delta``, which a window
    sets false, so one delta read exports the value once. Both reads are
    the direct and per-key rebind contracts that hgraph keeps as
    documented differences from TYPE-11 (ruling on hgraph#2248;
    hgraph#2240).
  * A position whose link, or a link above it, re-pointed reads its delta
    against what the input showed there before (TS-15).
    ``sampled_move_delta_to_python`` takes the pair of views, prior and
    current. Data with no prior view, or with no set or dictionary in it,
    reads its sampled value as above. Everything else goes through the
    current endpoint's ``TSDataOps::moved_delta_to_python_impl``, which its
    factory selects once by shape, and each child goes back through its own
    pair and its own operation (hgraph#2620). A structural strategy that
    installs none throws; the bridge switches on no kind.
  * A PEP 695 alias that names an ``Optional`` is looked through before the
    annotation is read, so ``TS[Maybe]`` of ``type Maybe = int | None`` is
    ``TS[Optional[int]]``.
  * The payload uses the same scalar representation as ``TS[T]``.
    In particular, ``Optional[Callable]`` holds an evaluation-time
    ``ValueCallable``, including parameterized ``Callable`` annotations;
    it does not select the wiring-time ``WiredFn`` representation.
  * A write refuses ``Null`` wherever the value written is no ``Optional``
    (``require_null_admitted``), as a Python ``TypeError``, so one from a
    node's result is the cause of the node's failure.
  * An ``Optional`` keeps no retained Python object beside its value: each
    read converts through the value's own ops.

- **References are values** (ruling 2026-07-05): ``REF`` crosses the boundary
  as an opaque value; ``.output`` is deliberately not exposed. A non-REF
  parameter bound to a REF source receives the *dereferenced* value (binding
  inserts the from-REF adaptation); a REF parameter receives the reference
  itself — ``bundle_port``'s reference-shape handling implements this and
  carries the ruling comment.
- **A returned reference has its bundle fields paired by name.** A Python node
  can return the reference of a bundle whose fields are in another order than
  its ``REF`` output declares. Readers take the fields of a reference by their
  positions in the declared type, so the bridge stores
  ``TimeSeriesReference::with_fields_paired_by_name``: a peer is replaced by
  its adapter to the declared value type, and the children of a composite are
  put in the declared order (WIR-15, hgraph#2557). Both writers do this: the
  prepared output route in ``apply_py_result`` for a node's own output, and
  ``apply_ref_result`` for a reference inside a dictionary, list or bundle.
  Fields that cannot be paired are an error in the node that returned the
  reference. ``Out<REF<S>>::set`` in C++ refuses every other field order.
- **The bridge exposes the owners of REF transparency** (RFC 0036) so the
  wiring machinery never re-derives the rule: ``value_port(wiring, port,
  declared=None)`` is the port as a value consumer observes it -- the
  top-level reference followed, and a peered ``TSB`` / fixed ``TSL`` whose
  children hold references observed child by child as a structural port of
  per-field / per-element projections, so a consumer sees each child's own
  ticks; with a declared schema it is ``NamedPort::observed()``: the port
  as supplied when the declaration is a ``REF``, else adapted to the
  declaration (never the descent);
  ``value_ts(ts_type)`` is the schema a value consumer observes;
  ``value_element_ts(ts_type)`` the element of a ``TSD`` / ``TSL`` with
  every reference followed; ``contains_ref(ts_type)`` whether a declaration
  asks for references anywhere. ``is_ref`` and ``ref_target`` remain for
  authors who ask for a reference explicitly; the wiring package itself
  spells neither (ratchet ``wiring-ref-handling``, held at zero).
- **Set deltas are shaped by class identity**: a plain ``frozenset`` crossing
  into a TSS applies as the *full value*; a ``_SetDelta`` (registered with C++
  at import via ``_set_set_delta_class``) applies as a *delta*. Same duality
  for ``REMOVED``/``_Removed`` on TSD keys. This is why those classes must be
  defined exactly once and only re-exported.
- **Unwired optional ts inputs** cross as ``None`` (a never-ticking null
  source is wired under the hood) — a Python node seeing ``None`` for an
  unwired input is contract, not a lost value.
- **No kind-switches in conversion**: Value ↔ Python conversion binds onto the
  per-type *ops tables*, never a switch over value kinds in the bridge
  (ruling 2026-07-07). If a new value kind needs conversion, extend its ops,
  not ``value_conversion.cpp``.
- **The type layer converts through the registered ``PythonOps`` table**
  (RFC 0035, 2026-09-06): the Python slots of ``ValueOps``, ``TSDataOps`` and
  the TS input shape ops are typed on the opaque ``PyRef`` / ``PyNewRef``
  of ``include/hgraph/types/python_object.h`` (a forward-declared
  ``struct _object``: borrowed in, one new reference out) and hold
  Python-free *forwarders* from ``include/hgraph/types/python_ops.h``. A
  forwarder reads the provider the bridge registered
  (``python_bridge::register_python_ops``: at load from ``conversion.cpp``,
  the unit every conversion entry point lives in, so a static archive that
  links any entry links the registration; again from the module
  initializer; and from ``attach_embedded_interpreter`` in a host that
  embeds its own interpreter, *Python Integration > Standalone
  conversions*) when the slot is called and passes the arguments to
  its family's entry unchanged; scalars resolve ``typeid(T)`` through
  ``scalars.conversion_for`` on their first conversion and cache the hit
  (the bridge keys that registry by the mangled type name, because the
  forwarder and the registration live in different libraries and two
  libraries' ``type_info`` objects need not compare equal on macOS).
  Nothing reads the table when a table is constructed, so there is no
  ordering rule between constructing a type's ops and registering its
  conversion (the module registers the stdlib enums after
  ``register_standard_operators()`` has used them; an extension may register
  its scalars after its operators). A missing provider or entry throws
  ``no Python conversion is registered for ...`` where the compiled-in thunks
  used to throw *not available*. The former ``ValueOps::to_python``,
  ``ValueView::to_python`` / ``from_python`` / ``assign_from_python``,
  ``Value::to_python``, ``TSDataView::value_to_python`` /
  ``delta_value_to_python``, ``TSDataMutationView::from_python`` and
  ``TSInputView::value_to_python`` / ``delta_value_to_python`` are the free
  functions of ``include/hgraph/python/conversion.h``, which is also the one
  place that converts between the opaque references and nanobind
  (``borrow`` / ``give`` / ``take``) and holds the ``*_slot<&fn>`` adapters
  a family's conversion body uses until it moves to a bridge unit.
  ``python_conversion_traits<T>`` -- the scalar customisation point -- and
  ``register_python_scalar_conversion<T>()`` live in
  ``include/hgraph/python/native_scalar_registration.h``;
  ``register_native_scalar_type<T>`` registers the conversion before the
  schema, and the core scalars' specialisations (``Time``, ``Bytes``, the
  temporal types, the ``Frame`` / ``Series`` / ``TimeSeriesReference`` /
  ``ValueCallable`` / ``WiredFn`` hook pairs the module installs) are in
  ``include/hgraph/python/scalar_conversions.h``. The
  ``type-layer-python-conditionals`` and ``type-layer-nanobind`` ratchets
  hold both counts at zero: every conversion body lives in
  ``src/hgraph/python/impl/`` with its family, and the ``*_slot<&fn>``
  adapters are what a bridge unit installs into the provider table. The
  compact and mutable container conversions were the first to move
  (``src/hgraph/python/impl/container_conversions.cpp`` fills the
  ``Compact`` and ``Mutable`` sections; the bodies read only the public
  storage API and rebuild through the value builders, so no detail header
  was needed). The realized structural values followed
  (``realized_conversions.cpp`` fills the ``Realized`` section: composite
  Tuple / Bundle, fixed and bounded arrays, owned and shared entries, the
  closed Bundle and its pooled form). Those families read their private
  contexts and keep their allocation and validity logic in the type layer
  behind the seams of ``src/hgraph/types/metadata/detail/realized_value_seams.h``:
  an ``*_assign`` seam replaces or switches the allocation exception-safely
  and hands the bridge the payload to convert into, ``PolymorphicAlternatives``
  is what a Python source is resolved against, and the resolver a pooled
  closed Bundle holds is the provider's ``polymorphic_source_type``
  forwarder over that view. The type realization asks the storage
  provider's ``bundle_binding_for`` for a Python-owned Bundle binding
  instead of naming the bridge. The TS data families follow the same
  shape through ``src/hgraph/types/metadata/detail/ts_data_seams.h``
  (``ts_data_family_conversions.cpp`` fills the ``TSData`` and
  ``Retained`` sections): the atomic strategy's three value-storage
  variants are three provider entries a factory selects once, the
  retained-object cache of a ``NativeWithPythonCache`` output is dropped
  on a native write through ``PythonOps::Retained::invalidate`` (the type
  layer only locates the holder), and a window rebuilds through the
  ``window_replace`` / ``window_push`` seams, which construct each element
  and hand the bridge the payload. A factory records its Python-authoring
  family on ``TSDataOps::python_family`` and the bridge maps it to the
  table (``python_ts_data_ops_for``; ``none`` answers the throwing
  default, and the table pointer is gone from ``TSDataOps`` since ABI 15).
  The structured families --
  fixed TSB / TSL, dynamic TSL, slot-backed TSS / TSD and the TSD proxy --
  are in ``ts_data_structured_conversions.cpp``: children are reached
  through their own erased ``TSDataOps``, and the seams answer each
  strategy's shape (element types, ordinal keys, slot surfaces as
  ``Range<ValueView>`` / ``KeyValueRange``) and mutation protocol (touch,
  insert / remove key, child memory for write, record child modified);
  a per-surface value-ops slot (live / added / removed / modified) is a
  distinct provider entry selected at table construction, the proxy seams
  take the surface as a template argument, and the fixed TSB and TSL
  strategies select separate bundle / list entries, so the bridge never
  branches on the surface or the kind per call. The TS input facades are
  the last family (``ts_input_conversions.cpp``): a non-peered TSB / TSL
  input binding's endpoint-shape slots (``TSInputEndpointOps::to_python``
  / ``delta_to_python``), its value and delta projections and the bound
  target of a target link convert through the seams of
  ``src/hgraph/types/time_series/detail/ts_input_seams.h``; the facade's
  own ``TSDataOps`` slots stay in the type layer as Python-free dispatch
  to the endpoint table, and a target link's authoring table
  (``target_link_python_ts_data_ops``) canonicalises through the bound
  target's family. With every body moved, ``include/hgraph/config.h`` no
  longer forces the flag on for the IDE: the type layer compiles the same
  headers in every preset.
- **One set of Python-object value primitives** (2026-09-05):
  ``python_bridge::object_hash`` / ``object_equals`` / ``object_compare`` /
  ``object_str`` -- the contract in ``include/hgraph/python/object_semantics.h``,
  implemented in ``src/hgraph/python/impl/object_semantics.cpp`` so semantic
  owners depend on the contract and not on bridge state -- define what hashing, equality,
  ordering and rendering mean for a stored ``PyObject`` (address-hash
  fallback for unhashable objects, equality that keeps equal values on
  equal hashes, ordering that maps comparison errors to unordered). The
  Python-owned Bundle entry, the retained-value entry and the bridge's
  ``PyObj`` hash all delegate to them; the ``python-object-hash-units``
  ratchet pins ``PyObject_Hash`` to that one translation unit. The retained
  entry lives on the bridge (``src/hgraph/python/impl/retained_value.cpp``,
  ``include/hgraph/python/retained_value.h``) and reaches the plan factory
  only through the ``ValuePlanFactory::PythonStorageProvider`` table it
  registers when the unit is loaded (it is compiled in exactly when Python
  user nodes are enabled, so a standalone ``HGRAPH_ENABLE_PYTHON_USER_NODES``
  build without the ``_hgraph`` module has the policy too; the module
  initializer registers it again, idempotently): which schemas may retain, whether an
  inline cache pays, the retained and Python-owned-Bundle bindings, the
  holder's plan and the reset hook, as plain function pointers. The factory
  carries no Python type and no build-time conditional for that policy, and
  with no provider registered every Python-aware request downgrades to
  ``Native``.

Per-tick application is registry-free (ruling 2026-08-15)
---------------------------------------------------------

Type resolution is what wiring is for. When a Python node's result is applied
to a time-series output (``apply_python_result`` →
``PythonTSDataOps.apply_result_impl``), the per-kind implementation consumes
the Python object in a **single fused pass** against bindings that wiring
already resolved onto the TSData layout (``TSDataLayout.value_binding`` /
``delta_binding``, ``TSSDataLayout.key_binding``, the TSD layout's key and
element bindings), recursing through child kinds' ``apply_result_impl``. It
must not build an intermediate delta ``Value``, must not call the
schema-directed ``py_to_value_as`` hook, and must not consult
``TypeRegistry`` / ``ValuePlanFactory`` / ``TypeRealizationSnapshot`` — those
are wiring-time machinery behind mutexes (the 2026-07-02 lock-free ruling).
The 0.8.15 regression (2–3x on every TSD workload) was exactly this flaw:
routing the per-tick apply through the generic delta pipeline re-resolved
type bindings per key per tick under the registry mutexes.

``delta_from_python`` (the materialised delta-``Value`` pipeline) still
exists for consumers that need a delta *object* — record/replay ingest,
current-state transfer — and remains builder-based; it is not the per-tick
apply path.

**Delta capture is registry-free too** (2026-09-06). ``capture_delta`` is
per tick for every operator that queues deltas (``throttle``, ``batch``,
``gate``, ``lag``, the feedback and service nodes), and until this change
every ``capture_delta_*`` / ``empty_delta_*`` in ``ts_delta.cpp`` resolved
its bindings through the realization snapshot and re-interned its result
types through the builders' ``build()`` on every call (about twelve lock
acquisitions per cycle on a throttled ``TSS``). Each layout now records the
portable delta type it was built for (``TSDataLayout::canonical_delta_binding``,
ABI 16), and capture builds through it: the canonical bundle's field
bindings give the set / map types, ``compact_element_binding`` and
``compact_map_bindings`` read the element and key bindings off the compact
plans, an empty collection delta default-constructs its surfaces, and the
builders publish through ``build_storage()`` into the field bindings. The
``throttle_tss`` family of the lock matrix guards it.

The canonical binding is the *producer's* layout, and a storage category
(``Owned``, ``Shared``) is a layout detail: an input declared ``TS[X]`` may
bind an output laid out as ``TS[Owned[X]]`` (a recursive field), as
``time_series_schema_equivalent`` allows. Capture therefore accepts a
canonical binding that differs from the input's declared delta schema only
by storage, and then materialises the value in its own owning type -- the
type the consumer declared -- so a recorder or queue typed from the input
receives ``X``, not ``Owned[X]``. No registry lookup is involved.

**Enforcement**: every type-system mutex is a ``TypeSystemMutex``
(``types/utils/counted_mutex.h``), counted in ``type_system_lock_count()``
and surfaced as ``RuntimeRegistrySnapshot.type_system_lock_acquisitions``.
This includes the codec converter-interning mutexes (``json_codec.cpp``,
``table_codec.cpp``) — converter synthesis is type-system machinery, and an
uncounted mutex there hid the JSON operators' per-tick converter lookups from
the counter until the 2026-08-15 std-operator audit.
``python/tests/test_registry_snapshot.py`` asserts that warm runs of the same
generator-driven graph at different cycle counts acquire identical lock
counts, and extends the same N-vs-2N invariant across an **operator-family
lock matrix** (``test_operator_family_lock_matrix``): one graph per operator
group the audit found (or cleared of) acquiring locks per tick. Families that
still violate the ruling are marked ``xfail(strict=True)``, so fixing an
operator forces the marker's removal in the same change; passing families are
permanent regression guards. Known, deliberate exceptions the test does not
cover:

- ``eval_node``'s own harness (input injection and per-tick output recording)
  converts through delta values each tick — test tooling, not the production
  path.
- Keyed-collection *lifecycle* events (a ``map_`` child graph created or
  destroyed on key churn) run build machinery; the cost is per key event, not
  per cycle.
- ``apply_ref_result`` still converts through ``py_to_value_as`` when a
  Python node writes a ``REF`` value directly (rare; not observed on any
  benchmarked path).
- A Python node that returns the reference of a bundle in another field order
  than declared looks up the declared value type and the cached adapter each
  time it writes. A reference in the declared order takes no lock for this.
- A ``dmap_`` / ``spawn_`` boundary whose schema can hold an ``Any`` -- which
  is what a Python object is -- carries a codec session in each payload (RFC
  0040), and that session binds a converter the first time it meets a content
  schema, *per payload*. Such a boundary pickles or converts every value it
  carries, which dominates the bind; a boundary with a schema binds everything
  once, when it is wired, and takes no lock per cycle
  (``test_distributed_protocol.cpp`` holds that). The fix, if it is ever
  wanted, is a session the owning node keeps across cycles.

Two sanctioned cache patterns keep hot paths off the mutexes without
weakening reset semantics (the registry's ``reset()`` is test-only but
frees interned records): **start-resolved plans** — a node reads every
binding/converter its shape needs off its bound output in its ``start`` hook
and carries them in node ``State`` (``ResolvedBindings`` in
``lib/std/value_util.h``, which since 2026-09-06 resolves no realization:
the output's layout, its published owning type, the TSS set layout and the
compact plans answer every binding -- a start hook still interns a compact
result type where the output is not compact, which the ruling allows -- and
the ``stdlib-active-realization`` ratchet holds the std library at zero
realization lookups; the JSON operators' ``TsJsonPlan``); and
**generation-checked thread-local caches**
for process-wide helpers (``TypeRegistry::scalar_type<T>()`` behind
``Value{T}``, the JSON ``json_meta``/``json_value_binding`` accessors),
validated against the lock-free ``TypeRegistry::reset_generation()``
counter — the same invalidation discipline as the table codec's layout
cache.

**Attribute lookup on the runtime views is native.** ``TimeSeries`` exposes
``value`` / ``delta_value`` / ``modified`` / ``valid`` as raw ``tp_getset``
slots, and serves bundle-field access by name (and ``as_schema``) from a
``tp_getattro`` slot. It is deliberately **not** a Python-level
``__getattr__``: declaring one makes CPython route *every* attribute read on
the type through ``slot_tp_getattr_hook``, which cost about 7% of a Python
node tick on ``ts.value`` alone (2026-10-07 bake-off profile). The slot
decides **before** the generic lookup whether a name can only be a bundle
field: the four hot getset names short-circuit by interned identity, every
other name is probed against a frozenset of the type's MRO attribute names
(built per type and rebuilt when the length of the type's own ``__dict__``
changes, so an attribute added to or removed from ``TimeSeries`` after first
use is seen before the next lookup; instances carry no ``__dict__``, so a
name absent from the set can never be satisfied generically), and only then
is a bundle view asked for the field. Letting ``PyObject_GenericGetAttr`` fail first is not an option
in the limited API: the failure materialises an ``AttributeError`` with a
formatted message per read, which made ``bundle.field`` 1.7x slower than
the old hook (2026-10-10 micro-benchmark; CPython's own hook suppresses
that exception, and the suppressing lookup is public only from 3.13).
Semantics are unchanged: a type attribute still wins, and a missing bundle
field or any unknown attribute on a non-bundle view raises the generic
``AttributeError``.

**TS[object] accepts any payload, however it travels.** ``binding_matches``
compares the outer shape a value consumer observes, so a ``TS[object]`` input
takes ``REF[TS[float]]`` (``tsd[key]``, a pass-through ``switch_`` branch) as it
takes ``TS[float]``, and receives the values. ``REF[TSS[int]]`` is refused, as
``TSS[int]`` is. A class with no hgraph schema has the schema of ``object``, so
only a node knows that it was declared: an input ``TS[Order]`` takes through a
reference the class, a subclass or ``object``, and refuses ``REF[TS[int]]``.

**object is any type at any depth.** An input declared ``TSD[str, TS[object]]``
takes ``TSD[str, TS[int]]``; so do ``TSL``, ``TSS``, ``TSD`` keys and container
payloads. ``_accepted_pattern_of`` states what such an input accepts
as a native type pattern, with a variable of its own at each ``object``. The
rest of the type is matched as declared: ``Array[object, Size[2]]`` takes an
array of two of anything and no tuple, ``tuple[object, int]`` a pair that ends
in an ``int``, and ``dict[K, object]`` binds ``K``.
``binding_matches`` matches it for a direct call, and ``_wrap_graph_fn`` hands
it to native callers (``map_``, ``mesh_``, ``switch_``), so both ask one
question. It is a rule of the Python boundary, where the node reads whichever
representation it is given, and not of the native matcher. A native caller gets
no concrete schema for such an input, and builds the child's input from the
port; ``lower()`` has no port and keeps the declared schema. Two declarations
are not widened. A bundle is compared by its fields, so ``TSB[AnyFields]``
refuses ``TSB[IntFields]``. An input that observes a ``REF`` may hand the
reference on, and an output cannot bind a reference to another type, so
``REF[TS[object]]`` refuses ``TS[int]``.

**A window is compared by its element type.** ``TSW[int, ...]`` refuses a
window of floats, and accepts a window of ints of any size, direct or through
a reference: the producer sets the size, and ``min_size`` with it, and the
input reads the window it is given. The element follows the rules of a ``TS``
payload, so ``TSW[object, ...]`` takes any window and ``TSW[Base, ...]`` takes
a window of a subclass.

**A union input is one time-series input.** ``x: TS[int] | TS[str]`` on a
Python node, a ``None`` member aside, is validated, lifted and dereferenced as
any other time-series input. ``_union_member_shape`` picks the member that
accepts the port: the port's exact type, then the type a value consumer
observes there, then the first member ``binding_matches`` accepts. Its schema
is the packed input's shape, so a union that names no ``REF`` never observes
one (TS-18), and a port no member accepts is an ``IncorrectTypeBinding``. A
member that accepts a port without naming one type, such as a window of any
size, takes the port's observed shape. A
union with a scalar member (``TS[int] | int``) stays a scalar parameter that a
port may fill; a wired port picks its member in the same way.

**A graph's** ``AUTO_RESOLVE`` **reads what its inputs accept.** The type
variables come from the rules that accept the port, not from an exact match
alone: from the union member it takes, and from a declaration with ``object``
in it, so ``x: TS[tuple[object, K]]`` binds ``K`` from a ``TS[tuple[str,
int]]``. ``_bind_port_variables`` binds them and
``_check_graph_port_binding`` refuses the port. The widening of a
``tuple[E, ...]`` to other tuples of ``E`` is for that declaration only: an
array compares its container and its size.

**A graph parameter is held to its declaration, as a node input is.**
``_check_port_binding`` checks every port wired to a time-series parameter of a
``@graph`` or ``@component`` by ``binding_matches``, before the graph body runs:
``TS[int]`` refuses a ``TS[float]`` port with ``IncorrectTypeBinding``, whether
or not a node in the body would. Type variables bind across the parameters, so
``x: TS[SCALAR], y: TS[SCALAR]`` takes two ports of one type. A bundle that
travels field by field as references is compared by the field types a value
consumer observes, because that schema has a generated name; any other bundle,
direct or through one reference, is also compared by its schema's name. A graph
only passes a port on, so its ``REF`` parameter accepts what the referenced type
accepts: ``REF[TS[object]]`` takes any ``TS`` on a graph, where a node that
declares it takes ``TS[object]`` alone. The rule holds for each member of a
union: ``REF[TS[object]] | TSS[int]`` takes the same ``TS``.

**Wiring a Python node executes a per-definition plan.** ``_PyNode.__call__``
runs once per wired node, and in a 3,000-node Python graph its own bytecode
was the largest single cost of construction (about 11 µs per node of the
26 µs hgraph spent against csp's 16.6, 2026-10-10 profile) because it
re-derived per call what the signature fixes: the lifecycle code and state
factory of every parameter, the typing origin and arguments that mark a
``type[...]`` carrier or a ``Union`` input, whether a parameter is a
time-series input, the annotation's type pattern, the start/stop hooks'
signatures (``inspect.signature`` per call) and the layout string. The
decorator now builds a ``_ParamPlan`` per parameter and a
``_LifecyclePlan`` per hook at decoration, caches the type patterns per
registry generation, and, when the signature has no variadic group, no
context input and no wiring-time policy callable, precomputes the whole
layout string with its keyword tail, input-name suffix and input index map
(``_precompute_static_layout``). The registry's answers for a name's
type-argument and ``WiredFn`` parameters are cached in
``_core._operator_roles`` on the registry generation together with the
registry's registration generation (``OperatorRegistry::registration_generation``,
moved by every overload registered, erased or reset), so an overload added
later in the same process is seen; the REF-shape cache behind
``reference_shapes`` lives for one registry generation only, since a type
handle's identity does not survive its registry. ``binding_matches`` is unchanged as the one
assignability rule; it accepts the cached pattern so it is not rebuilt per
call. The call body keeps every decision that depends on the call's values
(binding, lifting, policies, scalars) and every error message; the
measured effect is 0.93 s → 0.56 s to wire 27,000 Python nodes on the same
native module.

**A Python node's scalar result is written through its prepared output
route.** ``apply_py_result`` receives the frame's ``Out`` carrying the node's
prepared output route (RFC 0008 stage 6, the route ``Out<TS<T>>::set`` uses;
the erased ``Out<TsVar>`` now carries it too). For a direct native atomic
the route holds the value memory, its binding and its value ops, so a
non-``None`` result is converted by the value ops' **registered**
``from_python`` strategy, the same slot the erased write reaches through
``apply_result`` → ``from_python`` → ``atomic_native_from_python``, and
committed with ``record_modified`` plus the parent bubble, which is what that
write does for the first modification of the cycle. The representation
policy therefore stays where the architecture puts it, in the concrete
``ValueOps`` strategy; what goes is the per-tick re-derivation of the output
view, the mutation scope and the two dispatch layers (15% of a Python
combiner's tick, 2026-10-10 profile). ``None`` and non-native outputs keep
the erased apply. A map child's terminal output, a forwarding endpoint into
the parent's keyed slot, counts as native when its target is: the route
resolves through the link (RFC 0008, *Forwarding terminals*), so a Python
child's result takes the same tier as a top-level node's. Reads are
unchanged: ``ts.value`` dispatches through the live endpoint's
``TSDataOps`` table as the export rule requires.

**An atomic element of a structured result takes the same tier.** A
dictionary, list or bundle result is applied element by element, and every
atomic element used to pay the resolving path again: an output view and a
mutation scope per element, the erased ``from_python`` dispatch to the
atomic strategy and the reported-modification commit — about half of a
200-key source node's cost after the generator itself (30% of the dense
keyed-reduce cell, 2026-10-10 profile). ``apply_native_atomic_result`` is
the per-element twin of the output route, resolved from the element's
**live** ``TSDataOps`` table rather than a stored route: when that table is
a direct native atomic (``direct_native_value`` without a whole-view
projection), the element's value binding's registered ``from_python``
strategy converts straight into the slot and the write commits with
``record_modified`` plus the parent bubble, exactly what
``atomic_native_from_python`` → ``record_reported_modification`` did for
the first modification of the cycle. ``apply_replacement_result`` takes
the tier for every atomic apply, and the dictionary apply calls it before
it would construct the per-element output view; python-cached storage,
``REF``, structural kinds, target links and a ``None`` result keep the
resolving path and its rules. The dictionary apply also converts each key
into one scratch payload through the key binding's strategy instead of
re-validating the scratch view per key.

**A failed conversion writes nothing.** The output route, the element tier
and the atomic ``from_python_impl`` strategies all convert into the
published slot and record the modification only after the conversion
returns. A ``ValueOps::from_python`` strategy therefore leaves its
destination unchanged when it throws, or a consumer would read a changed
value with an old modification time. A scalar or a compact container is
assigned only once it has been built. A Tuple, a Bundle and a fixed or
bounded array convert into a staged value of their own binding and
move-assign it on success (``convert_then_commit``,
``realized_conversions.cpp``). A closed Bundle changing alternative converts
before it destroys the one it holds. Owned entries and ``Optional`` inherit
the guarantee from their payload's strategy; shared and pooled entries
already built a fresh allocation. The cost is one staged value per composite
or array converted; scalar writes are unchanged. A new strategy that
converts more than one part owes the same guarantee. The guarantee is per
value: a dictionary, list or bundle *time series* applied child by child
keeps the children it had already written and recorded.

**One scalar layout outside a running graph.** Detached Python scalars — values
converted while ``active_type_realization() == nullptr`` (wiring-time scalar
arguments, ``py_to_value``, ``py_container_to_value``, and ``py_to_value_as``
outside a graph) — use one fixed layout per declared schema
(``ValuePlanFactory::scalar_type_for``), independent of
``bundle_hierarchy_generation`` (hgraph#2665). Every named native non-indirect
non-Python-owned Bundle becomes an 8-byte open-Bundle handle owning a heap
``OwnedAllocation`` of ``exact_scalar_type_for(C)`` outside
``shared_value_pool``; ``Owned[T]`` and ``Shared[T]`` use dedicated scalar
indirect entries targeting ``scalar_type_for(T)``; Python-owned dataclasses use
a single scalar ``PythonBundleBindingEntry`` outside a graph while retaining
per-snapshot entries inside a running graph; and containers compose recursively
over ``scalar_type_for`` in a single pass with no ``TypeRealizationSnapshot``
capture. Inside a running graph or graph construction
(``active_type_realization() != nullptr``), conversions keep the active graph
snapshot unchanged so running graphs add zero per-tick allocations or copies.
``ask_dsl_about`` suspends ``TypeRealizationScope{nullptr}`` while the DSL
registers an unseen class so DSL-internal helper conversions stay detached.
Whether a discriminator-free dict is accepted for a Bundle field is decided
from the classes known when the outermost detached conversion started
(``ScalarConversionGenerationScope`` and
``TypeRegistry::bundle_first_child_generation``), so field order cannot turn a
valid dict into an error. JSON serialization outside a realization-bound
converter decides type tags from the registered class hierarchy rather than
comparing bindings against canonical ``type_for``.

Platform notes
--------------

- **Run log capture**: Python graph runs install a native spdlog sink that
  forwards to ``GraphConfiguration.graph_logger``. Use ``caplog`` for mixed
  native/Python graph logs. ``_hgraph.reset_logger()`` remains only for tests
  that exercise the process-default C++ logger directly.
- **Where ``log_`` records go**: ``GraphConfiguration`` resolves the ``hgraph``
  logger and, when ``hasHandlers()`` is false, attaches a stdout handler and
  sets DEBUG. Without it a ``logging.Logger`` drops everything below WARNING
  and ``log_`` is a silent no-op, which it was until issue #813. The test is
  ``hasHandlers()`` rather than ``handlers``, so an application that
  configured logging through the root keeps its own destination and gets no
  duplicate; released hgraph tests ``handlers`` and would duplicate there.
  ``eval_node`` passes the same logger, having previously passed none.
- **Windows DLLs**: there is no rpath on Windows; the build copies Arrow (and
  pyarrow-support) DLLs beside the extension so ``import _hgraph`` works
  before ``pyarrow`` is imported (``python/CMakeLists.txt``).
- **Editable installs cache the native build**: after C++ edits, rebuild with
  ``uv pip install -e . --reinstall`` — a plain ``-e .`` silently reuses the
  cached extension, and the symptom is Python tests failing against *old*
  native behaviour.
- **Stable-ABI datetime conversion**: the wheel targets the limited API, so
  nanobind cannot use the ``datetime`` C-API macros and reads ``timedelta`` /
  ``datetime`` fields through attribute lookups. ``include/hgraph/python/chrono.h``
  therefore keeps the field names as interned ``str`` objects and uses
  ``PyObject_GetAttr`` (type method cache) instead of ``PyObject_GetAttrString``
  (UTF-8 decode, hash and a temporary ``str`` per field per call); the generator
  trampoline additionally caches the last yielded ``timedelta`` object and its
  value by identity, since generators overwhelmingly re-yield one module-level
  delta. Only an *exact* ``datetime.timedelta`` is cached: the caster also
  accepts subclasses, which can expose ``days`` / ``seconds`` /
  ``microseconds`` as properties over mutable instance state, so those are
  converted on every yield (``test_python_generator_timedelta_cache.py``).
  Profiles of a generator-driven tick showed the per-field string path at
  about a fifth of the tick before this change (bake-off, 2026-10-07).

When it looks wrong but isn't
-----------------------------

===================================================== =========================================================
Symptom                                               Intentional cause
===================================================== =========================================================
Leak reports for registries / records at exit         Immortality rule: registries outlive everything.
``nb::set_leak_warnings(false)``                      Same — silences the intentional immortal records.
Operator missing from ``dir(hgraph)``                 PEP 562 lazy surface; it appears on first access.
``log_`` output goes to stdout by default              ``GraphConfiguration`` installs a stdout handler when nothing else would receive the records.
Python node gets ``None`` for an input                Unwired optional input: the null-source contract.
``frozenset`` set-delta replaced the whole TSS        Full-value vs ``_SetDelta`` class-identity shaping.
Ugly ``__pyop__…_1f3a`` registry names                Durable registration IDs isolate overload families; errors show the declared name.
Two identical register_overload lists (historical)    Now single ``register_python_overloads()`` — keep it so.
Python tests fail right after C++ edits               Stale editable install; ``uv pip install -e . --reinstall``.
No ``hgraph._runtime`` module                         Split into ``hgraph._wiring/`` (2026-07); import from there.
===================================================== =========================================================
