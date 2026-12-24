"""Architecture ratchets: layering leaks that must only ever shrink.

Design record: ``docs/source/developer_guide/testing.rst`` ("Architecture
ratchets"). Each entry below pins the number of occurrences of a pattern that
the 2026-09-04 fix-series retrospective identified as a rule applied at the
wrong layer (a consumer dereferencing a REF that binding should have
dereferenced, Python wiring matching type carriers by operator name, the
runtime probing a schema kind per tick, Python-object handling inside the
type layer, ...).

The test fails when a count moves in *either* direction:

* an increase means a new copy of a rule that already has an owner - fix it
  at the owning layer instead, or record the deliberate exception in the
  developer guide and raise the baseline in the same change;
* a decrease is the intended outcome of a consolidation - lower the baseline
  in the same change so the ratchet stays tight.

Run with ``HGRAPH_RATCHET_REPORT=1`` to print the current table instead of
asserting.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

_EXCLUDED_PARTS = {"tests", "_deps", "build", ".venv", "__pycache__"}


@dataclass(frozen=True)
class Ratchet:
    """One pinned occurrence count.

    ``mode`` is ``"matches"`` (total regex matches) or ``"files"`` (number of
    files containing at least one match).
    """

    id: str
    baseline: int
    roots: tuple[str, ...]
    suffixes: tuple[str, ...]
    pattern: str
    owner: str
    mode: str = "matches"


RATCHETS: tuple[Ratchet, ...] = (
    # --- REF transparency belongs to the binding (retrospective family 1) ---
    Ratchet(
        id="stdlib-ref-dereference",
        baseline=0,
        roots=("include/hgraph/lib/std", "src/hgraph/lib/std"),
        suffixes=(".h", ".cpp"),
        # The registry call; the ``dereference`` operator's own name (its
        # Python example in container.h) is not a copy of the rule.
        pattern=r"\b(?:registry|TypeRegistry::instance\(\))\.dereference\(",
        owner="binding observes an argument for the operator (the matcher binds "
        "the dereferenced schema, value_argument follows the reference); a std "
        "operator that reasons about a schema binding never rewrites asks the "
        "owner (RFC 0036): the argument helpers of operator_type_resolution.h / "
        "NamedPort::observed(), TypeRegistry::value_element_ts, "
        "time_series_value_equivalent, TSOutputView::through_reference(), "
        "TypeRegistry::ref (idempotent)",
    ),
    Ratchet(
        id="wiring-ref-handling",
        baseline=0,
        roots=("python/hgraph/_wiring",),
        suffixes=(".py",),
        pattern=r"\b(is_ref|dereferenced|ref_target)\b",
        owner="binding inserts the from-REF adaptation (python_bridge.rst, "
        "'Value and reference crossings'); the wiring machinery reads what a "
        "consumer observes through the bridge's owners -- value_port(wiring, "
        "port, declared), value_ts, value_element_ts, contains_ref (RFC 0036) "
        "-- and never dereferences or probes is_ref for itself",
    ),
    Ratchet(
        id="value-consumer-source-callers",
        baseline=4,
        roots=("src/hgraph", "include/hgraph", "python"),
        suffixes=(".cpp", ".h"),
        pattern=r"\bvalue_consumer_source\(",
        owner="value_argument (variadic tails), adapt_source_for_input "
        "(ordinary inputs) and NamedPort::observed (what a compose reads "
        "before binding, RFC 0036) are the three rule sites; declaration + "
        "those three is the floor",
    ),
    Ratchet(
        id="paired-dereference-comparisons",
        baseline=1,
        roots=("src/hgraph", "include/hgraph", "python"),
        suffixes=(".cpp", ".h"),
        pattern=r"time_series_schema_equivalent\(\s*(?:registry|TypeRegistry::instance\(\))\.dereference\(",
        owner="time_series_value_equivalent (endpoint_schema.h) is the one "
        "place that compares two schemas after following references (RFC "
        "0036); a comparison site calls it",
    ),
    # --- REF ownership at nested boundaries is a build-time property (family 2) ---
    Ratchet(
        id="runtime-ref-kind-probes",
        baseline=4,
        roots=("src/hgraph/runtime", "include/hgraph/runtime"),
        suffixes=(".cpp", ".h"),
        pattern=r"TSTypeKind::REF",
        owner="a node's REF handling mode is decided when the node is built "
        "(nested_graphs.rst), not by probing the schema per tick: a structural "
        "hop goes through TSOutputView::through_reference(), the shared-output "
        "capture reads the link's bind-time record "
        "(TSInputView::bound_target_is_reference()), a reference to a possibly "
        "referenced schema is TypeRegistry::ref (idempotent) -- RFC 0036. "
        "Cold exceptions are BoundaryTransfer::Plan codec validation and "
        "graph_runtime_context_for declared-view validation/initial-edge planning; "
        "testing.rst documents these construction boundaries",
    ),
    # --- Type carriers are resolved by the resolver (family 3) ---
    Ratchet(
        id="wiring-operator-name-branches",
        baseline=4,
        roots=("python/hgraph/_wiring",),
        suffixes=(".py",),
        pattern=r"self\.__name__\s*(==|in)\s",
        owner="which argument is a type carrier is a property of the "
        "signature (operators.rst), never of the operator name",
    ),
    Ratchet(
        id="types-shadow-schema-dicts",
        baseline=0,
        roots=("python/hgraph/_types.py",),
        suffixes=(".py",),
        pattern=r"_(TS|VALUE)_SCALAR_TYPES\b",
        owner="the registry is the single schema-to-Python-type authority",
    ),
    # --- Type carriers are matched by the resolver (family 3) ---
    Ratchet(
        id="wiring-type-carrier-sites",
        baseline=0,
        roots=("python/hgraph/_wiring", "python/hgraph/_types.py"),
        suffixes=(".py",),
        pattern=r"\b(_binding_for_type_value|_match_type_argument|apply_type_carriers|"
        r"_resolved_placeholder_value|_bind_native_resolution)\b",
        owner="type arguments are matched and materialised by the registry "
        "(RFC 0033); the Python side only lowers patterns and pins",
    ),
    # --- One ancestry walker (family 4) ---
    Ratchet(
        id="bundle-only-ancestry",
        baseline=0,
        roots=("src/hgraph", "include/hgraph", "python"),
        suffixes=(".cpp", ".h"),
        pattern=r"\bbundle_is_a\(",
        owner="TypeRegistry::value_is_a is the one nominal ancestry walk; the "
        "bundle-only API was removed on 2026-09-05",
    ),
    Ratchet(
        id="stdlib-ancestry-walker",
        baseline=0,
        roots=("include/hgraph/lib/std", "src/hgraph/lib/std"),
        suffixes=(".cpp", ".h"),
        pattern=r"\bdispatch_bundle_is_a\b",
        owner="the registry owns ancestry; value_is_a is lock-free over the "
        "immutable parent links, so no operator needs its own walker",
    ),
    # --- Operators read bindings from views (family 5) ---
    Ratchet(
        id="stdlib-active-realization",
        baseline=0,
        roots=("include/hgraph/lib/std",),
        suffixes=(".h",),
        pattern=r"\bvalue_type_for_active_realization\b",
        owner="a std operator reads its bindings off its bound output in "
        "start (output_value_binding / resolve_*_bindings in "
        "lib/std/value_util.h; writing_nodes.rst, 'Resolve once in start, "
        "read per tick') and never resolves a realization; the ratchet "
        "holds the library at zero",
    ),
    # --- Exception boundaries are named (AGENTS.md: prefer the scope.h guards) ---
    Ratchet(
        id="catch-all-sites",
        baseline=9,
        roots=("src/hgraph", "include/hgraph", "python"),
        suffixes=(".cpp", ".h"),
        pattern=r"catch\s*\(\s*\.\.\.\s*\)",
        owner="util/scope.h owns the catch-all forms (fallback_on_exception, "
        "annotate_on_exception, scope_exit<HideExceptions>, UnwindCleanupGuard, "
        "FirstExceptionRecorder); the only others are the documented "
        "translation boundaries (py_error_on_exception, retained_error_message, "
        "the node-phase error prefix). A new bare catch(...) is a boundary "
        "without a name: use a helper or document the boundary",
    ),
    # --- Python-object handling stays behind an ops table (family 6) ---
    Ratchet(
        id="python-object-hash-units",
        baseline=1,
        roots=("src/hgraph", "include/hgraph", "python"),
        suffixes=(".cpp", ".h"),
        pattern=r"\bPyObject_Hash\b",
        owner="python_bridge::object_hash/equals/compare/str "
        "(include/hgraph/python/object_semantics.h, implemented in "
        "src/hgraph/python/impl/object_semantics.cpp) are the one set of "
        "Python-object primitives; every ops table delegates to them",
        mode="files",
    ),
    Ratchet(
        id="type-layer-python-conditionals",
        baseline=0,
        roots=("src/hgraph/types", "include/hgraph/types"),
        suffixes=(".cpp", ".h"),
        pattern=r"HGRAPH_ENABLE_PYTHON_USER_NODES",
        owner="the type layer sees Python only through registered ops tables "
        "(python_bridge.rst, 'No kind-switches in conversion'); RFC 0035 "
        "took this to zero family by family and the ratchet holds it there",
    ),
    Ratchet(
        id="type-layer-nanobind",
        baseline=0,
        roots=("src/hgraph/types", "include/hgraph/types"),
        suffixes=(".cpp", ".h"),
        pattern=r"nanobind|\bnb::",
        owner="the type layer names Python only through the opaque PyRef / "
        "PyNewRef of python_object.h and the PythonOps provider of "
        "python_ops.h (RFC 0035); a conversion body that spells nanobind "
        "belongs in src/hgraph/python/impl/ with its family",
    ),
    # --- One lifecycle path per Python node kind (family 7) ---
    Ratchet(
        id="wiring-layout-scalar-appends",
        baseline=1,
        roots=("python/hgraph/_wiring/_node.py",),
        suffixes=(".py",),
        pattern=r'\.append\("s"\)',
        owner="_lifecycle_layout is the one walk from a signature to the "
        "native layout string; the node eval builder is the only other "
        "site that appends a scalar code",
    ),
    # --- Rulings (family 8) ---
    Ratchet(
        id="runtime-thread-locals",
        baseline=0,
        roots=("src/hgraph/runtime", "include/hgraph/runtime"),
        suffixes=(".cpp", ".h"),
        pattern=r"\bthread_local\b",
        owner="per-graph state binds to the running graph, never the thread "
        "(CLAUDE.md conventions)",
    ),
    # --- JSON is a representation, not a serialization format (RFC 0040) ------
    # State that is stored -- checkpoints, stores, journals, recordings -- and
    # hgraph's internal communication -- what crosses a dmap_ / spawn boundary
    # -- use the binary codecs. JSON got onto those paths twice (the ValueStore
    # default, the version 1 checkpoint store) because the rule was only ever
    # spoken; these two pin where it may still appear. An EXTERNAL boundary is
    # the opposite case: what hgraph encodes onto Kafka is JSON, Avro or
    # protobuf, because those are what the tools around a topic rely on.
    Ratchet(
        id="json-in-runtime",
        baseline=9,
        roots=("src/hgraph/runtime", "include/hgraph/runtime"),
        suffixes=(".h", ".cpp"),
        pattern=r"\b(?:to_json_string|from_json_string|bind_json_converter|BoundJsonConverter|JsonConverter|json_converter)\b",
        owner="graph_diagnostics.cpp renders values for a person to read in the "
        "inspector, and is the whole of the floor. Nothing the runtime stores, "
        "checkpoints or sends to another process is JSON: that is "
        "runtime/checkpoint_codec.h and types/value/binary_codec.h",
    ),
    Ratchet(
        id="json-in-persistence-and-kafka",
        baseline=9,
        roots=(
            "extensions/persistence/src",
            "extensions/persistence/include",
            "extensions/kafka/src",
            "extensions/kafka/include",
        ),
        suffixes=(".h", ".cpp"),
        pattern=r"\b(?:to_json_string|from_json_string|bind_json_converter|BoundJsonConverter|JsonConverter|json_converter|JSON_VALUE_CODEC)\b",
        owner="two things only: the named 'json' store codec (value_codec.h/.cpp), "
        "for a store that is MEANT to hold JSON and never a default; and the "
        "read-only version 1 checkpoint reader (component_checkpoint_store.cpp), "
        "for images hgraph 0.8.25-0.8.27 published. ValueStore defaults to the "
        "binary codecs. What hgraph encodes onto Kafka, an external boundary, "
        "is JSON, Avro or protobuf",
    ),
    Ratchet(
        id="spdlog-factory-templates",
        baseline=0,
        roots=("src/hgraph", "include/hgraph", "python", "extensions"),
        suffixes=(".h", ".cpp"),
        pattern=r"\bspdlog::(?:create(?:_async(?:_nb)?)?\s*<|\w+_(?:mt|st)\s*[<(])",
        owner="runtime/logger.cpp makes the logger and hands it to "
        "spdlog::initialize_logger. A spdlog factory is a template, so a weak "
        "symbol, which macOS may bind to the copy of another library in the "
        "process. That copy has a registry of its own, and spdlog::get and "
        "drop do not see the logger (#2632)",
    ),
)


def _files(ratchet: Ratchet):
    for root in ratchet.roots:
        path = REPO_ROOT / root
        if path.is_file():
            if path.suffix in ratchet.suffixes:
                yield path
            continue
        if not path.is_dir():
            continue
        for candidate in sorted(path.rglob("*")):
            if not candidate.is_file() or candidate.suffix not in ratchet.suffixes:
                continue
            relative = candidate.relative_to(REPO_ROOT)
            if _EXCLUDED_PARTS.intersection(relative.parts[:-1]):
                continue
            yield candidate


def measure(ratchet: Ratchet) -> tuple[int, dict[str, int]]:
    """Return the current count and a per-file breakdown."""
    expression = re.compile(ratchet.pattern)
    per_file: dict[str, int] = {}
    for path in _files(ratchet):
        hits = len(expression.findall(path.read_text(encoding="utf-8", errors="replace")))
        if hits:
            per_file[path.relative_to(REPO_ROOT).as_posix()] = hits
    if ratchet.mode == "files":
        return len(per_file), per_file
    return sum(per_file.values()), per_file


def _breakdown(per_file: dict[str, int]) -> str:
    return "\n".join(f"    {count:4d}  {path}" for path, count in sorted(per_file.items()))


_SOURCE_PRESENT = (REPO_ROOT / "src" / "hgraph").is_dir() and (
    REPO_ROOT / "python" / "hgraph"
).is_dir()


@pytest.mark.skipif(not _SOURCE_PRESENT, reason="ratchets read the source tree")
@pytest.mark.parametrize("ratchet", RATCHETS, ids=[r.id for r in RATCHETS])
def test_architecture_ratchet(ratchet: Ratchet, pytestconfig: pytest.Config):
    count, per_file = measure(ratchet)
    if os.environ.get("HGRAPH_RATCHET_REPORT"):
        reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
        reporter.write_line(
            f"{ratchet.id}: {count} (baseline {ratchet.baseline})\n{_breakdown(per_file)}"
        )
        return
    if count > ratchet.baseline:
        pytest.fail(
            f"{ratchet.id}: {count} occurrences, baseline {ratchet.baseline}.\n"
            f"  Owner of this rule: {ratchet.owner}.\n"
            "  A new copy of a rule that already has an owner is the layering leak "
            "this ratchet exists to catch. Fix it at the owning layer, or record the "
            "exception in the developer guide and raise the baseline in the same "
            "change.\n"
            f"{_breakdown(per_file)}"
        )
    if count < ratchet.baseline:
        pytest.fail(
            f"{ratchet.id}: {count} occurrences, baseline {ratchet.baseline}.\n"
            "  The count dropped - good. Lower the baseline in "
            "python/tests/test_architecture_ratchets.py in this change so the "
            "ratchet stays tight.\n"
            f"{_breakdown(per_file)}"
        )


def test_ratchet_ids_are_unique():
    ids = [ratchet.id for ratchet in RATCHETS]
    assert len(ids) == len(set(ids))


@pytest.mark.skipif(not _SOURCE_PRESENT, reason="ratchets read the source tree")
def test_runtime_ref_probe_is_boundary_plan_validation():
    # Keep the count exception tied to its owner and construction-time phase;
    # it must not become an allowance for a per-tick REF consumer elsewhere.
    source = (REPO_ROOT / "src/hgraph/runtime/distributed_boundary.cpp").read_text()
    constructor = source.split("explicit Plan(", 1)[1].split("void write(", 1)[0]
    assert re.search(
        r"case TSTypeKind::REF:\s*throw std::invalid_argument\(", constructor
    )


@pytest.mark.skipif(not _SOURCE_PRESENT, reason="ratchets read the source tree")
def test_runtime_ref_probes_in_graph_are_cold_context_planning():
    source = (REPO_ROOT / "src/hgraph/runtime/graph.cpp").read_text()
    context = source.split("GraphRuntimeContext graph_runtime_context_for(", 1)[1].split(
        "template <typename Header>", 1)[0]
    assert context.count("TSTypeKind::REF") == 3
    assert source.count("TSTypeKind::REF") == context.count("TSTypeKind::REF")
    assert "context.initial_reference_edges.push_back(edge)" in context
    assert "const auto schema_at_path" in context


_INCLUDE = re.compile(r'^\s*#\s*include\s*[<"]([^>"]+)[>"]', re.MULTILINE)


def _reached_includes(unit: Path, include_roots: tuple[Path, ...], cache: dict[Path, list[str]]) -> set[str]:
    """Every include name reached from ``unit`` through the project's headers."""
    names: set[str] = set()
    seen = {unit}
    pending = [unit]
    while pending:
        path = pending.pop()
        if path not in cache:
            cache[path] = _INCLUDE.findall(path.read_text(encoding="utf-8"))
        for name in cache[path]:
            names.add(name)
            for root in (path.parent, *include_roots):
                header = (root / name).resolve()
                if header.is_file():
                    if header not in seen:
                        seen.add(header)
                        pending.append(header)
                    break
    return names


def test_every_nanobind_unit_has_the_string_caster():
    """A unit that casts ``std::string`` without ``nanobind/stl/string.h``
    still compiles, with the caster for bound classes. The linker keeps one
    copy of the cast for the whole module, and which one depends on the
    compiler's inlining: the optimised wheel failed at import with
    ``std::bad_cast`` while the unoptimised build tree passed every test."""
    include_roots = (REPO_ROOT / "include", REPO_ROOT / "python",
                     *sorted(REPO_ROOT.glob("extensions/*/include")))
    units = [unit.resolve()
             for root in (REPO_ROOT / "src", REPO_ROOT / "python", *sorted(REPO_ROOT.glob("extensions/*/src")))
             for unit in sorted(root.rglob("*.cpp"))]
    cache: dict[Path, list[str]] = {}
    reached = {unit: _reached_includes(unit, include_roots, cache) for unit in units}
    nanobind_units = [unit for unit in units if "nanobind/nanobind.h" in reached[unit]]
    assert nanobind_units, "the scan found no nanobind unit"
    missing = [str(unit.relative_to(REPO_ROOT)) for unit in nanobind_units
               if "nanobind/stl/string.h" not in reached[unit]]
    assert not missing, (
        "include <nanobind/stl/string.h> in these units, or in the header that brings them nanobind "
        f"(see hgraph/python/conversion.h): {missing}")
