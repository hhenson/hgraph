# Changelog

## Unreleased

### Component recovery with hgraph 0.9.45

Equal scalar arguments now share a node across class registrations. A 0.9.43
or 0.9.44 checkpoint can contain an extra node if hgraph first saw a class
between two otherwise identical calls. Recovery refuses these images before
loading state. The affected arguments are

- typed sets or dictionaries keyed by a class with subclasses, or by a holder
  or tuple containing one,
- objects with a set or dictionary field keyed by such a class,
- nested objects such as `Env(Holder(Rate(3)))` when both inner classes have
  subclasses,
- dictionaries or sets directly holding objects with polymorphic container
  fields, such as `tuple[Rate, ...]` or `dict[str, Rate]`, and
- plain dataclasses with polymorphic fields whose instances differ only in
  fields ignored by `compare=False` or a custom `__eq__`. If either instance
  is unhashable or hashing raises, distinct instances stay separate.

The error identifies the two components and the scalar class and field where
available. Start without the previous checkpoint to continue from empty state.

### Detached scalar layout (hgraph 0.9.47)

Detached scalars outside a running graph now use one fixed layout per declared
schema. Recovery also refuses `0.9.43`–`0.9.46` checkpoints whose saved scalar
signatures recorded corrupted or silently sliced values:

- dictionaries or sets holding a `CompoundScalar` that has a subclass,
- tuples holding a `CompoundScalar` whose base-typed field held a subclass, and
- a late subclass defined during wiring after its base was already used (now
  preserved outside a running graph rather than sliced to its base).

As above, refusal happens before loading state and names the component, scalar
class, and field where available.

### Other changes

- `replay_const` returns the right value for a recording that its store returns
  in more than one Arrow chunk. It could return a value recorded after the
  requested time. A null value time in any row is now an error, and so is a null
  as-of in a row that is not later than the requested time. The as-of of a later
  row is not read.
- `record` refuses a `Frame` that holds no table. It dropped it silently before.
- `record` no longer stops on a `Frame` with no rows, alone or under a `TSD`
  key. The empty frame is not written, so a replay keeps the rows from before
  it. A warning says so once for each recording, with its name and the time.
- Requires hgraph 0.9.38 or newer: the extension calls two core functions that
  are new in that release, so it cannot load with an older core.

- Component checkpoint image format 4 saves pending native node scheduler
  deadlines and tags independently of recordable state. Restore re-arms graph
  notifications at the original deadlines. Single-shot schedules remain best
  effort and are excluded. Older images remain readable without scheduler
  recovery; rebuild extensions against the updated runtime operations ABI.

- **Breaking:** `ValueStore` defaults to the `binary` codec instead of `json`
  (RFC 0040, amending RFC 0030). `binary` is the binary value codec's Compact
  profile in a compression block; `binary-fast` is the Fast profile, never
  compressed, for a store used as a channel between processes. `json` stays
  registered for a store that is meant to hold JSON, and is never a default. An
  object says nothing about the codec that wrote it, so a store written with
  the old default must name `codec = "json"` to be read.
- Component checkpoint images are format version 3 (RFC 0040): compressed
  (zstd where the Arrow build provides it, LZ4 otherwise) and recording the
  binary profile and revision of their values. A 100,000-key
  `TSD[int, TS[float]]` image goes from 1.9 MB to 81 KB on regular test data;
  real floating-point state will compress less. Versions 1 and 2 remain readable.
- Component checkpoints are written in image format version 2 (RFC 0039):
  core's canonical checkpoint image inside the existing one-cell envelope.
  `Frame` and `Series` values -- untyped and typed -- are now ordinary component
  state, and floating-point values recover bit for bit, including NaN and
  infinities, which version 1 refused. A 100,000-key `TSD[int, TS[float]]`
  image shrinks from 26.3 MB to 1.9 MB, encodes in 2.6 ms instead of 306 ms and
  decodes in 7.4 ms instead of 144 ms. Version 1 images published by hgraph
  0.8.25-0.8.27 remain readable. Every image carries a checksum verified on
  read. `ComponentCheckpointStore::write` no longer decodes and deep-compares
  every image before publishing it -- encoding fails closed instead -- and takes
  `verify = true` to request a decode-and-re-encode comparison. **ABI:** `write`
  gained a parameter; rebuild consumers of the native store.

- Persistence wheels now publish a shared native SDK carrying the pinned curl
  implementation. Downstream extension wheels can consume S3 persistence
  without relinking against an older or ABI-incompatible system CURL/TLS SDK.

- Added the reusable C++ `ObjectStore` contract required by RFC 0023 and RFC
  0026: atomic immutable objects, typed absence and backend failures, ordered
  prefix paging, and conditional references across memory, local, and S3
  strategies. Immutable local/S3 `FrameStore` publication now uses the same
  atomic backend path.

- Extracted from hgraph core (RFC 0025, checkpoint 4): FrameStore and
  all store backends, the frame-backed record/replay/compare overloads,
  the segmented-recording protocol, the durable replay_const read, and
  the DataFrameStorage Python compatibility surface.
- Checkpoint 5: registered the durable overloads from the extension's own
  keyed installer; added the missing-extension diagnostics; the `dataframe`
  extra now installs this distribution; the 0.5 override-registry
  translation moved here behind core's wiring-adapter seam.
- Checkpoint 5 completion (audit 2026-08-19):
  - `RecordAsOf` / `RecordRemoves` are now extension-owned. The C++ enums
    live in `hgraph/persistence/recording_options.h`; the Python spellings
    are exported from `hgraph_persistence` and associated with the native
    scalars through the keyed installer. `hgraph.RecordAsOf` /
    `hgraph.RecordRemoves` remain deprecated aliases until checkpoint 8.
  - The `:data_frame:` recording path and override registry
    (`set_data_frame_record_path`, `set_data_frame_overrides`,
    `get_data_frame_record_overrides`) moved here from core, beside the
    translation that reads them. `hgraph.adaptors.data_frame` re-exports
    them lazily, so released import sites are unchanged.
  - Parquet and S3 detection, linkage and feature macros are this
    extension's alone: it no longer inherits a parent build's answers, and
    its macros are `HGRAPH_PERSISTENCE_WITH_PARQUET` / `_WITH_S3`.
