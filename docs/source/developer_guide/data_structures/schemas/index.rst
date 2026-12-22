Schemas
=======

A *schema* is the runtime's concept-level description of a type. Schemas
answer the question *what is this thing?* — they record the kind, the
component types, capability flags, and the pre-computed properties used
during wiring and evaluation. They do **not** describe how that thing is
laid out in memory or how it behaves at runtime; those concerns live in
*Allocation, Plans and Ops*.

This chapter covers four schema families, each describing identity at a
different layer of the runtime:

- **Scalar schemas** describe the value-layer payload kinds (atomic,
  tuple, bundle, list, set, map, cyclic buffer, queue).
- **Time-series schemas** describe the runtime-side wrappers (TS, TSS,
  TSD, TSL, TSW, TSB, REF, SIGNAL) that participate in graph evaluation.
- **Node schemas** describe the contract of a single graph node — its
  inputs, output, optional error output, optional state, lifecycle
  hooks, and any injectable dependencies (clock, scheduler).
- **Graph schemas** describe a graph topology — the set of nodes, the
  wiring between them, the graph's boundary ports, and (for nested
  graphs) how those boundary ports bind into a parent graph.

The four families are separate types but share the same vocabulary
introduced in *Core Concepts*: a schema is a Plan-independent identity,
interned through the registry, and consulted everywhere a value, a
time-series, a node, or a graph flows through the system. Higher-layer
schemas reference lower-layer ones: a node schema names time-series
schemas for its inputs and outputs and a value schema for its state; a
graph schema names node schemas for its members and time-series schemas
for its boundary ports.

Responsibilities
----------------

The schema layer is responsible for:

- representing scalar and time-series type identity,
- validating node input and output schemas during wiring,
- supporting generic resolution (template-style schema variables),
- exposing enough metadata for Python wiring compatibility,
- keeping runtime evaluation independent of Python type objects.

Schemas are immutable once registered. Two structurally identical
schemas always resolve to the same interned pointer, so equality checks
on schemas are pointer comparisons.

Registries and Interning
------------------------

Schemas are kept alive — and de-duplicated — by registries that wrap the
generic ``InternTable<Key, Value>`` primitive introduced in
*Core Concepts*. Each registry exists only to expose a typed
convenience API on top of one ``InternTable`` instance, so the interning
contract is uniform: structurally equivalent inputs always resolve to
the same stable pointer, and any consumer can hold that pointer for the
artifact's lifetime without managing ownership.

The two relevant registries are:

``TypeRegistry``
    The single registry for scalar and time-series schemas. Internally
    it owns one ``InternTable<TypedKey, TypeMetaData>`` per composite
    shape (atomic, tuple, bundle, list, set, map, sized, TSD, TSL, TSW,
    TSB) and a flat name-keyed map for atomic scalar registrations.
    Calling ``ts(int_meta)`` or ``tsd(string_meta, ts_int_meta)``
    returns the same pointer no matter how the request was assembled.

``NodeRegistry`` / ``GraphRegistry``
    Companion registries for node and graph schemas, each layered on
    one ``InternTable``. Node schemas are interned by their structural
    key (input schema pointer, output schema pointer, state schema
    pointer, lifecycle flags, node kind); graph schemas are interned by
    their topology key. The exact key shapes are described in the
    per-layer pages.

``ValuePlanFactory`` / ``TSDataPlanFactory``
    Schema → plan mapping. Atomic value plans are paired with their
    schema at registration; composite value plans and time-series data
    plans are synthesised on first use and cached. ``TSDataPlanFactory``
    resolves the payload/delta memory component inside a time-series
    endpoint; the rest of the endpoint state is planned by the
    input/output builders. The factory is logically a registry of plans
    keyed by schema, so it is treated as part of the schema
    infrastructure even though plans themselves belong to the next
    chapter.

A schema's identity is its pointer. Two schemas with the same kind,
component types, and metadata fields produce the same key tuple, hash
to the same bucket, and resolve to the same ``TypeMetaData *``. This
holds for nested compositions: ``TSD<Str, TSL<TS<Float>>>`` is a
single interned schema, and the registry never re-synthesises any of
its components on subsequent lookups.

Registration probes
-------------------

A named schema is published when it is interned: ``bundle``, ``tsb``
and ``projected_bundle`` add the name to the registry's lookups, link a
child under its parents and advance ``bundle_hierarchy_generation``, and
each refuses a name already registered with another schema
(``std::invalid_argument``). Wiring-time code that must know whether such
a registration *would* succeed, without making it, runs the same
factories inside ``TypeRegistry::probe(fn)`` (hgraph#2251). There is one
set of rules; the probe changes only where a result is kept:

- A schema already registered is answered with itself.
- A new named ``Bundle``, named ``TSB`` or projected ``Bundle`` is
  *staged* in a probe table and never published: ``value_type``,
  ``time_series_type``, ``named_bundle``, ``named_tsb``, ``named_bundles``,
  the hierarchy snapshot and later registrations never see it. Its name is
  visible to the rest of the same probe only, so two requests in one probe
  conflict exactly as they would at wiring.
- A refusal is the same ``std::invalid_argument`` the factory throws
  outside a probe.
- No published hierarchy changes: no child is linked under a published
  parent and ``bundle_hierarchy_generation`` does not advance, so type
  realizations captured around a probe stay valid.
- Structural schemas are interned as usual; they carry no name.
- ``projected_bundle`` looks a staged projection up by its origin and held
  fields, as wiring does, so the same request answers with the same
  staged schema and other held parents are refused.
- ``dereference`` inside a probe may stage a ``<name>_deref`` TSB, so its
  result is kept for that probe only and never in the registry's
  dereference cache; a dereference asked after the probe computes and
  publishes its own.
- A scalar (``register_scalar``, and the synthetic atomics behind it, such
  as the ``TimeSeriesReference`` value schema the first ``REF`` builds) is
  published with its name even inside a probe: the schema is its C++
  type's identity and its plan is bound as it is registered, so there is
  nothing to stage. The memoized ``SIGNAL`` and ``JSON`` singletons are
  published the same way, since a name staged for them would never be
  registered again. A name the probe staged for another schema still
  refuses any of them.
- A probe table is keyed by everything its factory reads, so probing the
  same request again answers with the same staged schema, and memory grows
  only with the distinct requests probed. A schema registered after a
  probe is what the next probe answers.
- A registration the probe cannot stage without publishing it (an enum,
  an opaque Python type, a batch of recursive Bundles) throws
  ``RegistrationProbeUnsupported``, which is not a refusal.

The probe holds the registry lock for its duration, so no other thread
sees its staged names, and probes nest: an inner probe forgets only the
names it staged. A staged schema is a valid schema for comparison, but it
is not the schema the wiring will register, and must not be wired.

The operator dispatcher is the client: it runs a native candidate's
generated input resolvers in one probe while matching, so a candidate
whose wiring the registry would refuse steps aside and a candidate that
loses publishes nothing (``operators.rst``).

Out-of-scope topics
-------------------

The schema layer leaves a few related concerns to other chapters:

- the runtime *building* of a node or graph (allocators, lifecycle
  ops, view materialisation) — see *Allocation, Plans and Ops*;
- output-to-input link state machinery (TargetLink, RefLink,
  ForwardingLink) — see *Linking Strategies*;
- canonical Python type metadata conversion — covered separately
  under *Python Integration*;
- error messaging for failed resolution and serialisation/debug
  representation — open topics, see *Refinement Topics*.

Schema types
============

The four schema families covered in this chapter:

.. toctree::
   :maxdepth: 2

   scalar
   time_series
   node
   graph
   static_schema
