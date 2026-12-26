"""Tests for the model-free hgraph differential parity controller."""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from tools.artifact_fingerprint import hgraph_source_fingerprint
from tools.parity.campaign import render_campaign_markdown, run_campaign
from tools.parity.canonical import canonicalize
from tools.parity.catalog import validate_recipe
from tools.parity.cli import CAMPAIGN_PROFILES, _path
from tools.parity.compare import compare_outcomes
from tools.parity.coverage import coverage_report, recipe_features
from tools.parity.environments import (
    CANDIDATE_FROM_WORKING_TREE,
    ParityEnvironments,
    prepare_environments,
    other_interpreter_environments,
)
from tools.parity.issues import (
    failure_fingerprint,
    failure_origin,
    issue_body,
    publish_failures,
)
from tools.parity.known import is_known_family_failure
from tools.parity.model import Recipe, RecipeError, load_corpus
from tools.parity.reduce import reduce_recipe
from tools.parity.runner import _fallback_operator_names


CORPUS = Path(__file__).parents[2] / "tools" / "parity" / "corpus"

#: The templates that wire ONE operator named by the recipe's ``operation``
#: parameter (PR #808). Each is a whole released-operator family, so the
#: generator must draw them as well as the corpus pinning them.
OPERATOR_FAMILY_TEMPLATES = (
    "binary_operator",
    "compound_scalar_field",
    "data_frame_conversion",
    "flow_control",
    "json_round_trip",
    "set_operator",
    "sink_operator",
    "stream_shape",
    "string_operator",
    "table_round_trip",
    "temporal_component",
    "tsd_operator",
    "tsl_operator",
    "unary_operator",
)


def _scalar_recipe(ticks=None):
    ticks = ticks or [1, 2, 3, 4, 5, 6, 7, 8]
    return Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-scalar-recipe",
            "description": "test",
            "template": "scalar_expression",
            "inputs": {"value": ticks},
            "parameters": {
                "input_types": {"value": "int"},
                "output_type": "int",
                "expression": {"input": "value"},
            },
            "features": ["shape:TS"],
        }
    )


def _scalar_operator_recipe(**parameter_updates):
    parameters = {
        "operation": "div",
        "input_type": "int",
        "scalar_type": "int",
        "scalar_side": "rhs",
        "scalar_value": 0,
        "divide_by_zero": "ZERO",
    }
    parameters.update(parameter_updates)
    if parameters.get("divide_by_zero") is None:
        parameters.pop("divide_by_zero", None)
    return Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-scalar-operator-recipe",
            "description": "test",
            "template": "scalar_operator_arguments",
            "inputs": {"value": [1, None, -2, 3]},
            "parameters": parameters,
            "features": ["argument:scalar", "shape:TS"],
        }
    )


def test_committed_parity_corpus_is_valid_and_unique():
    recipes = load_corpus(CORPUS)
    assert len(recipes) >= 19
    for recipe in recipes:
        validate_recipe(recipe)
    assert len({recipe.fingerprint for recipe in recipes}) == len(recipes)


def test_recipe_rejects_unbounded_or_unsafe_shapes():
    raw = _scalar_recipe().to_dict()
    raw["id"] = "../../escape"
    with pytest.raises(RecipeError, match="id must"):
        Recipe.from_dict(raw)

    raw = _scalar_recipe().to_dict()
    raw["inputs"]["value"] = [1] * 257
    with pytest.raises(RecipeError, match="between 1 and 256"):
        Recipe.from_dict(raw)

    raw = _scalar_recipe().to_dict()
    raw["parameters"]["expression"] = {
        "op": "exec",
        "args": [{"input": "value"}],
    }
    with pytest.raises(RecipeError, match="unsupported expression"):
        validate_recipe(Recipe.from_dict(raw))


def test_scalar_operator_arguments_validate_reference_safe_public_overloads():
    validate_recipe(_scalar_operator_recipe())
    validate_recipe(_scalar_operator_recipe(
        operation="pow",
        scalar_value=3,
        divide_by_zero="ERROR",
    ))

    with pytest.raises(RecipeError, match="does not accept divide_by_zero"):
        validate_recipe(_scalar_operator_recipe(
            operation="add",
            divide_by_zero="ZERO",
        ))
    with pytest.raises(RecipeError, match="zero divisor requires"):
        validate_recipe(_scalar_operator_recipe(
            operation="floordiv",
            divide_by_zero="ONE",
        ))
    with pytest.raises(RecipeError, match="integer pow requires non-negative"):
        validate_recipe(_scalar_operator_recipe(
            operation="pow",
            scalar_value=-1,
            divide_by_zero="NONE",
        ))
    with pytest.raises(RecipeError, match="comparison operands must have matching"):
        validate_recipe(_scalar_operator_recipe(
            operation="ge",
            scalar_type="float",
            scalar_value=1.0,
            divide_by_zero=None,
        ))


def test_collection_size_rejects_reference_unsupported_string_is_empty():
    recipe = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-invalid-string-is-empty",
            "template": "collection_size",
            "inputs": {"ts": ["", "value"]},
            "parameters": {
                "shape": "str",
                "operation": "is_empty",
                "normalize_output": True,
            },
            "features": ["shape:TS"],
        }
    )
    with pytest.raises(RecipeError, match=r"is_empty.*TS\[str\]"):
        validate_recipe(recipe)


def test_compound_scalar_downcast_recipe_rejects_malformed_events():
    recipe = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-invalid-compound-scalar-downcast",
            "template": "compound_scalar_downcast",
            "inputs": {
                "event": [
                    {"event_id": "event-1", "order_id": "order-1"}
                ]
            },
            "parameters": {},
            "features": ["type:compound-scalar"],
        }
    )
    with pytest.raises(RecipeError, match="event_id, order_id, and quantity"):
        validate_recipe(recipe)


def test_enum_literal_selection_recipe_rejects_non_boolean_conditions():
    recipe = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-invalid-enum-literal-selection",
            "template": "enum_literal_selection",
            "inputs": {"condition": [True, 1, False]},
            "parameters": {"kind": "int"},
            "features": ["type:enum"],
        }
    )
    with pytest.raises(RecipeError, match="condition ticks must be bool or null"):
        validate_recipe(recipe)


def test_legacy_compound_scalar_json_recipe_rejects_unknown_mode():
    recipe = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-invalid-legacy-compound-scalar-json",
            "template": "legacy_compound_scalar_json",
            "inputs": {"value": [{"p1": 1, "p2": 2.0}]},
            "parameters": {"mode": "modern"},
            "features": ["type:compound-scalar"],
        }
    )
    with pytest.raises(RecipeError, match="mode must be default, custom, or field"):
        validate_recipe(recipe)


def test_legacy_compound_scalar_json_recipe_rejects_malformed_values():
    recipe = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-invalid-legacy-compound-scalar-json-value",
            "template": "legacy_compound_scalar_json",
            "inputs": {"value": [{"p1": 1}]},
            "parameters": {"mode": "field"},
            "features": ["type:compound-scalar"],
        }
    )
    with pytest.raises(RecipeError, match="values require p1 and p2"):
        validate_recipe(recipe)


def test_json_operator_contract_rejects_non_public_and_malformed_cases():
    raw = {
        "schema_version": 1,
        "id": "test-invalid-json-operator-contract",
        "template": "json_operator_contract",
        "inputs": {"value": ["[1, 2]"]},
        "parameters": {
            "operation": "from_json",
            "shape": "tss",
            "delta": True,
        },
        "features": ["conversion:json"],
    }
    recipe = Recipe.from_dict(raw)
    with pytest.raises(RecipeError, match="non-public delta argument"):
        validate_recipe(recipe)

    raw["parameters"]["delta"] = False
    raw["inputs"]["value"] = ["not-json"]
    recipe = Recipe.from_dict(raw)
    with pytest.raises(RecipeError, match="must contain valid JSON"):
        validate_recipe(recipe)

    raw["parameters"] = {
        "operation": "to_json",
        "shape": "tss",
        "delta": True,
    }
    raw["inputs"]["value"] = [
        {"$set_delta": {"added": [1], "removed": [1]}}
    ]
    recipe = Recipe.from_dict(raw)
    with pytest.raises(RecipeError, match="invalid input for tss"):
        validate_recipe(recipe)


def test_realtime_default_start_recipe_requires_one_boolean_probe():
    raw = {
        "schema_version": 1,
        "id": "test-realtime-default-start",
        "template": "realtime_default_start",
        "inputs": {"probe": [1]},
        "parameters": {},
        "features": ["execution:real-time"],
    }
    with pytest.raises(RecipeError, match="one boolean probe"):
        validate_recipe(Recipe.from_dict(raw))


def _type_argument_recipe(template, inputs, parameters):
    return Recipe.from_dict(
        {
            "schema_version": 1,
            "id": f"test-{template.replace('_', '-')}",
            "description": "test",
            "template": template,
            "inputs": inputs,
            "parameters": parameters,
            "features": ["compatibility:release-0.5"],
        }
    )


_TYPE_ARGUMENT_ACCEPTED = [
    # RFC 0033 fix shapes: each template accepts exactly its bounded space.
    ("type_argument_positional", {"value": [1, None, 2.5]}, {"mode": "nothing", "offset": 2}),
    ("type_argument_default_order", {"value": [1, None]}, {"pinned": "str", "inferred": "float"}),
    ("type_argument_size_pin", {"values": [[1, 2], None]}, {"mode": "subscript", "size": 2}),
    ("type_argument_collection", {"values": [[1, 2], None, []]}, {"collection": "frozenset"}),
]

_TYPE_ARGUMENT_REJECTED = [
    ("type_argument_positional", {"value": [1]}, {"mode": "replay"}, "mode must be one of"),
    ("type_argument_positional", {"value": [1]}, {"offset": 1000}, "offset must be an integer"),
    ("type_argument_positional", {"value": ["x"]}, {}, "value ticks must be numbers"),
    ("type_argument_default_order", {"value": [1]}, {"pinned": "complex"}, "pinned must be one of"),
    ("type_argument_size_pin", {"values": [[1, 2, 3]]}, {"size": 2}, "integer lists of the declared size"),
    ("type_argument_size_pin", {"values": [[1]]}, {"size": 9}, "size must be an integer in"),
    ("type_argument_collection", {"values": [[1]]}, {"collection": "list"}, "collection must be one of"),
    ("type_argument_collection", {"value": [[1]]}, {}, "requires inputs"),
]


@pytest.mark.parametrize("template,inputs,parameters", _TYPE_ARGUMENT_ACCEPTED)
def test_type_argument_templates_accept_bounded_parameters(template, inputs, parameters):
    validate_recipe(_type_argument_recipe(template, inputs, parameters))


@pytest.mark.parametrize("template,inputs,parameters,message", _TYPE_ARGUMENT_REJECTED)
def test_type_argument_templates_reject_unbounded_parameters(template, inputs, parameters, message):
    recipe = _type_argument_recipe(template, inputs, parameters)
    with pytest.raises(RecipeError, match=message):
        validate_recipe(recipe)


def test_value_consumer_reference_recipe_rejects_parameters():
    raw = {
        "schema_version": 1,
        "id": "test-value-consumer-reference",
        "template": "value_consumer_reference",
        "inputs": {"lhs": [1], "rhs": [2], "choose_rhs": [True]},
        "parameters": {"mode": "raw-reference"},
        "features": ["reference:REF"],
    }
    with pytest.raises(RecipeError, match="takes no parameters"):
        validate_recipe(Recipe.from_dict(raw))


def test_recipe_fingerprint_is_independent_of_json_key_order():
    first = _scalar_recipe()
    raw = first.to_dict()
    raw["parameters"] = {
        "expression": {"input": "value"},
        "output_type": "int",
        "input_types": {"value": "int"},
    }
    assert Recipe.from_dict(raw).fingerprint == first.fingerprint


def test_canonicalization_preserves_tick_sensitive_value_semantics():
    from enum import IntEnum, StrEnum

    class IntegerChoice(IntEnum):
        FIRST = 1

    class StringChoice(StrEnum):
        FIRST = "first"

    class Removed:
        def __init__(self, item):
            self.item = item

        def __repr__(self):
            return f"Removed({self.item!r})"

    class FakeSetDelta:
        @property
        def added(self):
            return {2, 1}

        @property
        def removed(self):
            return {3}

    Sentinel = type("Sentinel", (), {})
    remove = Sentinel()
    remove.name = "REMOVE"
    value = {
        "mapping": {"b": -0.0, "a": float("nan")},
        "tuple": (1, 2),
        "delta": FakeSetDelta(),
        "removed": Removed("old"),
        "remove": remove,
        "int_enum": IntegerChoice.FIRST,
        "str_enum": StringChoice.FIRST,
    }
    assert canonicalize(value) == {
        "$map": [
            ["delta", {"$set_delta": {"added": [1, 2], "removed": [3]}}],
            [
                "int_enum",
                {
                    "$enum": {
                        "type": "test_canonicalization_preserves_tick_sensitive_value_semantics.<locals>.IntegerChoice",
                        "name": "FIRST",
                        "value": 1,
                    }
                },
            ],
            [
                "mapping",
                {
                    "$map": [
                        ["a", {"$float": "nan"}],
                        ["b", {"$float": "-0x0.0p+0"}],
                    ]
                },
            ],
            ["remove", {"$remove": True}],
            ["removed", {"$set_removed": "old"}],
            [
                "str_enum",
                {
                    "$enum": {
                        "type": "test_canonicalization_preserves_tick_sensitive_value_semantics.<locals>.StringChoice",
                        "name": "FIRST",
                        "value": "first",
                    }
                },
            ],
            ["tuple", {"$tuple": [1, 2]}],
        ]
    }


def test_comparison_distinguishes_tick_values_and_supports_opt_in_float_tolerance():
    reference = {
        "status": "ok",
        "trace": [None, {"$float": float(1.0).hex()}],
    }
    candidate = {
        "status": "ok",
        "trace": [None, {"$float": float(1.0001).hex()}],
    }
    assert compare_outcomes(reference, candidate) is not None
    assert (
        compare_outcomes(reference, candidate, float_abs_tolerance=0.001)
        is None
    )

    candidate["status"] = "error"
    candidate["phase"] = "runtime"
    candidate["exception"] = {"category": "value"}
    assert compare_outcomes(reference, candidate).classification == "status"


def test_generated_recipes_are_deterministic_typed_and_multi_tick():
    pytest.importorskip("hypothesis")
    from tools.parity.generate import generate_recipes

    first = generate_recipes(12, seed=17)
    second = generate_recipes(12, seed=17)
    assert [recipe.canonical_json() for recipe in first] == [
        recipe.canonical_json() for recipe in second
    ]
    assert first
    assert all(recipe.tick_count >= 8 for recipe in first)
    for recipe in first:
        validate_recipe(recipe)


def test_generated_framework_recipes_prioritize_ref_and_non_peered_paths():
    pytest.importorskip("hypothesis")
    from tools.parity.generate import GENERATED_TEMPLATES, generate_recipes

    required_templates = {
        "service_reference",
        "service_request_reply",
        "service_subscription",
        "service_adaptor_roundtrip",
        "adaptor_loopback",
        "context_switch",
        "operator_pipeline",
        "tsd_key_set_pipeline",
        "mesh_key_set",
    }
    # Presence is a catalogue contract, not a probability assertion over one
    # mixed-strategy sample. Keep it stable when an existing strategy gains a
    # new draw while retaining the broad sample for the family coverage check.
    assert required_templates == {
        recipe.template
        for template in required_templates
        for recipe in generate_recipes(
            1, seed=29, templates=(template,),
        )
    }
    assert {
        recipe.template
        for recipe in generate_recipes(
            8, seed=31, templates=("service_adaptor_roundtrip",),
        )
    } == {"service_adaptor_roundtrip"}
    # The newly added Python-owned value and Arrow families deliberately do
    # not manufacture an unrelated REF merely to satisfy this metric.  Keep
    # the original reference-transparency requirement over the catalogue
    # families for which REF/non-peered input projection is the target.
    # polymorphic_field_projection joins them: its target is where a
    # base-declared field is READ, and routing that field through a TSL child
    # would test the projection rather than the binding.  polymorphic_tsd_key
    # is NOT excluded — issue #521 named target-link adaptors, so the
    # non-peered path is on-target there and it carries the features.
    # The operator-family templates (PR #808) join the same exclusion for the
    # same reason: each wires ONE named operator directly so the recipe
    # compares that operator's semantics, and routing its input through a
    # REF-producing source would test the projection instead. The REF
    # consumer sweep is the projecting templates' job, not theirs.
    reference_candidate_templates = {
        template for template in GENERATED_TEMPLATES
        if template not in {
            "polymorphic_event_flow",
            "polymorphic_event_map",
            "arrow_typed_projection",
            "polymorphic_field_projection",
            *OPERATOR_FAMILY_TEMPLATES,
        }
    }
    # Every recipe of a projecting template publishes a reference and says how
    # the consumer binds to it; the route's tags come from the recipe's source.
    # Each template answers for itself from its own restricted sample. A
    # mixed-strategy sample cannot carry this check: hypothesis feeds every
    # literal of every imported local module into its draws, so which
    # low-weight templates a 1200-draw sample reaches moved with unrelated
    # source edits elsewhere in the suite and tipped this ratio.
    reference_templates = {
        template for template in reference_candidate_templates
        if any(
            "reference:REF" in recipe.features
            and any(feature.startswith("binding:") for feature in recipe.features)
            for recipe in generate_recipes(24, seed=29, templates=(template,))
        )
    }
    assert len(reference_templates) >= len(reference_candidate_templates) * 0.8
    operator_pipelines = generate_recipes(
        32, seed=37, templates=("operator_pipeline",)
    )
    assert any(
        recipe.template == "operator_pipeline"
        and recipe.parameters["format_ref"]
        for recipe in operator_pipelines
    )
    # dedup_size=false is the ruled no-change space and is corpus-only now
    # (PR #67 review); generated recipes always dedup.
    assert all(
        recipe.parameters["dedup_size"] is True
        for recipe in generate_recipes(32, seed=29, templates=("tsd_key_set_pipeline",))
    )


def test_generator_covers_realistic_python_structural_and_polymorphic_workflows():
    pytest.importorskip("hypothesis")
    from tools.parity.generate import generate_recipes

    recipes = generate_recipes(
        1024,
        seed=139,
        templates=(
            "polymorphic_event_flow",
            "polymorphic_event_map",
            "structural_map_projection",
            "arrow_typed_projection",
        ),
    )
    assert {
        "polymorphic_event_flow",
        "polymorphic_event_map",
        "structural_map_projection",
        "arrow_typed_projection",
    } == {recipe.template for recipe in recipes}
    assert {
        "compute",
        "emit",
        "feedback",
        "feedback_default",
        "tuple",
        "fixed_tuple_frame",
        "set",
        "mapping",
        "collect_values",
        "batch",
        "window",
        "json_round_trip",
        "record_replay",
    } == {
        recipe.parameters["operation"]
        for recipe in recipes
        if recipe.template == "polymorphic_event_flow"
    }
    assert {
        "map_compute", "map_emit", "map_feedback", "map_emit_feedback_outer",
    } == {
        recipe.parameters["operation"]
        for recipe in recipes
        if recipe.template == "polymorphic_event_map"
    }
    assert {
        "lookup",
        "combine",
        "dispatch_combine",
        "dereference",
        "captured_combine",
    } == {
        recipe.parameters["projection"]
        for recipe in recipes
        if recipe.template == "structural_map_projection"
    }
    captured_maps = [
        recipe for recipe in recipes
        if recipe.template == "structural_map_projection"
        and recipe.parameters["projection"] == "captured_combine"
    ]
    assert all(
        recipe.inputs["lookups"][0].keys()
        <= recipe.inputs["rows"][0].keys()
        for recipe in captured_maps
    )
    arrows = [
        recipe for recipe in recipes
        if recipe.template == "arrow_typed_projection"
    ]
    assert {"pair", "first", "second"} == {
        recipe.parameters["projection"] for recipe in arrows
    }
    assert {"none", "direct", "configured"} == {
        recipe.parameters["debug"] for recipe in arrows
    }
    assert {"graph", "eval"} == {
        recipe.parameters["execution"] for recipe in arrows
    }


def test_generator_covers_scalar_operator_arguments_and_valid_reference_space():
    pytest.importorskip("hypothesis")
    from hypothesis import HealthCheck, Phase, find, settings

    from tools.parity.generate import (
        _recipe_from_payload,
        generate_recipes,
        recipe_payload_strategy,
    )

    # Every operation, side, divide-by-zero policy and the zero-divisor case
    # must be reachable. Each is searched for on its own rather than read off
    # one seeded sample: which values a fixed 256-draw sample reaches is a
    # property of the hypothesis release (6.171.0 drew no floordiv and no ZERO
    # policy from seed 41), not of the generator (#2084).
    scalar_payloads = recipe_payload_strategy(
        templates=("scalar_operator_arguments",),
    )
    reachability = settings(
        database=None,
        deadline=None,
        derandomize=True,
        max_examples=2_000,
        phases=(Phase.generate,),
        suppress_health_check=(HealthCheck.too_slow,),
    )

    def reachable(predicate):
        payload = find(scalar_payloads, predicate, settings=reachability)
        return _recipe_from_payload(payload, 0).parameters

    for operation in (
        "add", "sub", "mul", "div", "floordiv", "mod", "pow",
        "eq", "ne", "lt", "le", "gt", "ge",
    ):
        assert reachable(
            lambda payload, operation=operation:
                payload["parameters"]["operation"] == operation
        )["operation"] == operation
    for side in ("lhs", "rhs"):
        assert reachable(
            lambda payload, side=side:
                payload["parameters"]["scalar_side"] == side
        )["scalar_side"] == side
    for policy in ("ERROR", "NAN", "INF", "NONE", "ZERO", "ONE"):
        assert reachable(
            lambda payload, policy=policy:
                payload["parameters"].get("divide_by_zero") == policy
        )["divide_by_zero"] == policy
    zero_divisor = reachable(
        lambda payload: payload["parameters"]["operation"] in {
            "div", "floordiv", "mod",
        }
        and payload["parameters"]["scalar_value"] == 0
        and payload["parameters"]["scalar_side"] == "rhs"
    )
    assert zero_divisor["operation"] in {"div", "floordiv", "mod"}
    assert zero_divisor["scalar_value"] == 0
    assert zero_divisor["scalar_side"] == "rhs"

    # Universal properties hold for any sample, so a seeded one checks them.
    scalar_arguments = generate_recipes(
        256,
        seed=41,
        templates=("scalar_operator_arguments",),
    )
    assert all(
        "argument:scalar" in recipe.features
        for recipe in scalar_arguments
    )
    assert all(
        recipe.parameters["input_type"] == recipe.parameters["scalar_type"]
        for recipe in scalar_arguments
        if recipe.parameters["operation"] in {
            "eq", "ne", "lt", "le", "gt", "ge",
        }
    )

    collection_sizes = generate_recipes(
        256,
        seed=43,
        templates=("collection_size",),
    )
    assert not any(
        recipe.parameters["shape"] == "str"
        and recipe.parameters["operation"] == "is_empty"
        for recipe in collection_sizes
    )


def test_campaign_profiles_scale_nightly_breadth_and_tick_depth():
    assert CAMPAIGN_PROFILES["pr"]["examples"] == 96
    assert "scalar_operator_arguments" in CAMPAIGN_PROFILES["pr"]["templates"]
    assert {
        "polymorphic_event_flow",
        "polymorphic_event_map",
        "structural_map_projection",
        "arrow_typed_projection",
    } <= set(CAMPAIGN_PROFILES["pr"]["templates"])
    assert CAMPAIGN_PROFILES["nightly"]["examples"] == 5000
    assert CAMPAIGN_PROFILES["nightly"]["max_ticks"] == 64
    assert CAMPAIGN_PROFILES["nightly"]["time_budget"] == 3600.0


def test_external_environment_paths_preserve_virtualenv_symlinks(
    monkeypatch, tmp_path
):
    reference = tmp_path / "reference" / "bin" / "python"
    candidate = tmp_path / "candidate" / "bin" / "python"
    reference.parent.mkdir(parents=True)
    candidate.parent.mkdir(parents=True)
    try:
        reference.symlink_to(sys.executable)
        candidate.symlink_to(sys.executable)
    except OSError:
        pytest.skip("gap: interpreter symlinks are unavailable on this platform")
    identities = {
        reference: {"distribution": "hgraph"},
        candidate: {"distribution": "hgraph"},
    }

    monkeypatch.setattr(
        "tools.parity.environments.environment_identity",
        identities.__getitem__,
    )
    environments = prepare_environments(
        reference_python=reference,
        candidate_python=candidate,
    )

    assert _path(str(reference)) == reference
    assert environments.reference_python == reference
    assert environments.candidate_python == candidate


def test_reference_environment_stays_on_the_python_first_0_5_line(
    monkeypatch, tmp_path
):
    import tools.parity.environments as environments

    commands = []
    python = tmp_path / "reference-python"
    monkeypatch.setattr(environments, "PARITY_ROOT", tmp_path)
    monkeypatch.setattr(environments, "_environment_key", lambda _interpreter: "test")
    monkeypatch.setattr(environments, "_ensure_venv", lambda _path, _interpreter: python)
    monkeypatch.setattr(environments, "_run", commands.append)
    monkeypatch.setattr(
        environments,
        "environment_identity",
        lambda _interpreter: {"distribution": "hgraph", "version": "0.5.41"},
    )

    _python, identity = environments.ensure_reference_environment()

    assert _python == python
    assert identity["version"] == "0.5.41"
    assert commands == [
        [
            "uv",
            "pip",
            "install",
            "--python",
            str(python),
            "--upgrade",
            "hgraph==0.5.41",
        ]
    ]


def test_candidate_extra_wheels_install_beside_the_core_wheel(
    monkeypatch, tmp_path
):
    # First-party extension wheels (hgraph-persistence for the durable
    # record/replay scenarios, RFC 0025) ride the candidate environment and
    # its cache fingerprint.
    import tools.parity.environments as environments

    commands = []
    python = tmp_path / "candidate-python"
    core_wheel = tmp_path / "hgraph-0.0.0-cp312-abi3-test.whl"
    extra_wheel = tmp_path / "hgraph_persistence-0.0.0-cp312-abi3-test.whl"
    core_wheel.write_bytes(b"core")
    extra_wheel.write_bytes(b"persistence")
    (tmp_path / "envs" / "candidate-test").mkdir(parents=True)
    monkeypatch.setattr(environments, "PARITY_ROOT", tmp_path)
    monkeypatch.setattr(environments, "_environment_key", lambda _interpreter: "test")
    monkeypatch.setattr(environments, "_ensure_venv", lambda _path, _interpreter: python)
    monkeypatch.setattr(environments, "_run", commands.append)
    monkeypatch.setattr(
        environments, "environment_identity", lambda _interpreter: {}
    )

    _python, _identity, fingerprint = environments.ensure_candidate_environment(
        candidate_wheel=core_wheel,
        candidate_extra_wheels=(extra_wheel,),
    )

    assert commands == [
        [
            "uv",
            "pip",
            "install",
            "--python",
            str(python),
            "--reinstall",
            str(core_wheel.resolve()),
        ],
        [
            "uv",
            "pip",
            "install",
            "--python",
            str(python),
            "--reinstall",
            "--no-deps",
            str(extra_wheel.resolve()),
        ],
    ]
    # Without a supplied persistence wheel, setup builds one against the
    # core it just installed and installs it the same way.
    built_wheel = tmp_path / "built" / "hgraph_persistence-0.0.0-cp312-abi3-built.whl"
    built_wheel.parent.mkdir()
    built_wheel.write_bytes(b"built")
    monkeypatch.setattr(
        environments, "_built_extension_wheel",
        lambda name, core_fingerprint, python: built_wheel,
    )
    commands.clear()
    _core_only_python, _identity, core_only_fingerprint = (
        environments.ensure_candidate_environment(candidate_wheel=core_wheel)
    )
    assert fingerprint != core_only_fingerprint
    marker = tmp_path / "envs" / "candidate-test" / ".wheel-fingerprint"
    assert marker.read_text().strip() == core_only_fingerprint
    assert commands[-1] == [
        "uv", "pip", "install", "--python", str(python), "--reinstall", "--no-deps",
        str(built_wheel),
    ]
    # Opting out installs the core alone.
    commands.clear()
    marker.unlink()
    environments.ensure_candidate_environment(candidate_wheel=core_wheel, build_extensions=False)
    assert all("--no-deps" not in command for command in commands)


def test_stale_cached_parity_environment_is_rebuilt(monkeypatch, tmp_path):
    import tools.parity.environments as environments

    venv = tmp_path / "envs" / "reference-test"
    venv.mkdir(parents=True)
    commands = []
    monkeypatch.setattr(environments, "_run", commands.append)

    python = environments._ensure_venv(venv, sys.executable)

    assert python == venv / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    assert commands == [
        [
            "uv",
            "venv",
            "--clear",
            "--force",
            "--python",
            sys.executable,
            str(venv),
        ]
    ]


def test_other_interpreter_environments_excludes_the_one_in_use(tmp_path, monkeypatch):
    # The environment for the interpreter in use is never listed: its wheel is
    # content-addressed, so it rebuilds when the source moves. The others are
    # caches for other supported interpreters, not stale ones -- each is
    # rebuilt on demand if the campaign runs under its interpreter (issue #810
    # item 8.1 read a directory's date as proof of a stale run; it was not).
    envs = tmp_path / "envs"
    for name in (
        "candidate-3.14-darwin-arm64",
        "reference-3.14-darwin-arm64",
        "candidate-3.12-darwin-arm64",
        "reference-3.12-darwin-arm64",
    ):
        (envs / name).mkdir(parents=True)
    monkeypatch.setattr("tools.parity.environments.PARITY_ROOT", tmp_path)
    monkeypatch.setattr(
        "tools.parity.environments._environment_key",
        lambda _interpreter: "3.14-darwin-arm64",
    )
    named = {path.name for path, _description in other_interpreter_environments()}
    assert named == {"candidate-3.12-darwin-arm64", "reference-3.12-darwin-arm64"}


def test_prune_envs_reports_only_what_it_actually_removed(tmp_path, monkeypatch, capsys):
    """A failed removal must not be reported as freed, and must be visible.

    The size of a directory is known before the attempt, so summing it up
    front and printing it as "freed" would claim space back that is still on
    disk. Sonar flagged the always-zero exit code, and this is what was behind
    it: the command had only one outcome because it never noticed a failure.
    """
    from tools.parity import cli

    kept = tmp_path / "candidate-3.12-darwin-arm64"
    removed = tmp_path / "reference-3.12-darwin-arm64"
    # Large enough that "freed" and "reclaimable" round to different figures:
    # at a few hundred bytes each the old code's inflated total was invisible.
    for path in (kept, removed):
        path.mkdir()
        (path / "payload").write_bytes(b"x" * 3_000_000)

    monkeypatch.setattr(
        cli, "shutil",
        SimpleNamespace(rmtree=lambda path: (_ for _ in ()).throw(
            PermissionError("in use")) if Path(path) == kept else shutil.rmtree(path)),
    )
    monkeypatch.setattr(
        "tools.parity.environments.other_interpreter_environments",
        lambda **_kwargs: [(kept, "keyed to 3.12"), (removed, "keyed to 3.12")],
    )

    code = cli.command_prune_envs(SimpleNamespace(delete=True))
    out = capsys.readouterr().out

    assert code == 1, "a failed removal must not report success"
    assert "could not remove" in out
    assert "1 of 2 could not be removed" in out
    # Exactly one directory's worth, not both: the old code summed the sizes
    # before attempting removal and would have claimed 6 MB.
    assert "freed: 3 MB" in out
    assert kept.exists()
    assert not removed.exists()


def test_prune_envs_succeeds_when_every_removal_succeeds(tmp_path, monkeypatch, capsys):
    from tools.parity import cli

    target = tmp_path / "candidate-3.12-darwin-arm64"
    target.mkdir()
    (target / "payload").write_bytes(b"x" * 1000)
    monkeypatch.setattr(
        "tools.parity.environments.other_interpreter_environments",
        lambda **_kwargs: [(target, "keyed to 3.12")],
    )

    assert cli.command_prune_envs(SimpleNamespace(delete=True)) == 0
    assert not target.exists()
    assert "could not remove" not in capsys.readouterr().out


def test_prune_envs_listing_is_not_a_failure(tmp_path, monkeypatch, capsys):
    """The dry run is informational: finding caches is not an error."""
    from tools.parity import cli

    target = tmp_path / "candidate-3.12-darwin-arm64"
    target.mkdir()
    monkeypatch.setattr(
        "tools.parity.environments.other_interpreter_environments",
        lambda **_kwargs: [(target, "keyed to 3.12")],
    )

    assert cli.command_prune_envs(SimpleNamespace(delete=False)) == 0
    assert target.exists()
    assert "re-run with --delete" in capsys.readouterr().out


def test_other_interpreter_environments_is_empty_without_a_parity_root(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "tools.parity.environments.PARITY_ROOT", tmp_path / "absent"
    )
    assert other_interpreter_environments() == []


def test_campaign_reports_what_the_candidate_was_built_from(monkeypatch, tmp_path):
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _CANDIDATE_OK,
        _CANDIDATE_OK,
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["candidate_provenance"] == CANDIDATE_FROM_WORKING_TREE
    assert "candidate built from: working-tree" in render_campaign_markdown(report)


def test_operator_inventory_fallback_excludes_callable_types_and_helpers():
    operator_type = type("OperatorWiringNodeClass", (), {})
    namespace = SimpleNamespace(
        add_=operator_type(),
        TS=type("TS", (), {}),
        helper=lambda: None,
    )
    assert _fallback_operator_names(namespace) == {"add_"}


def test_reducer_shrinks_ticks_values_and_expression_while_preserving_failure():
    recipe = _scalar_recipe([10, 20, 30, 99, 40, 50, 60, 70])
    raw = recipe.to_dict()
    raw["parameters"]["expression"] = {
        "op": "add",
        "args": [{"input": "value"}, {"const": 0}],
    }
    recipe = Recipe.from_dict(raw)

    def failure(candidate):
        values = candidate.inputs["value"]
        return len(values) >= 2 and 99 in values

    reduced = reduce_recipe(recipe, failure, time_budget_seconds=10)
    assert failure(reduced.recipe)
    assert reduced.recipe.tick_count == 2
    assert reduced.accepted > 0
    assert reduced.recipe.parameters["expression"] == {"input": "value"}


def test_campaign_verifies_reduces_and_fingerprints_a_stable_mismatch(monkeypatch, tmp_path):
    recipe = _scalar_recipe()
    reference = {
        "status": "ok",
        "phase": "complete",
        "trace": [1],
        "implementation": {"distribution": "hgraph", "version": "1"},
    }
    candidate = {
        "status": "ok",
        "phase": "complete",
        "trace": [2],
        "implementation": {"distribution": "hgraph", "version": "1"},
    }

    class Cache:
        def __init__(self, *_args, **_kwargs):
            pass

        def run(self, *_args, **_kwargs):
            return reference, False

    monkeypatch.setattr("tools.parity.campaign.ReferenceTraceCache", Cache)
    monkeypatch.setattr(
        "tools.parity.campaign.run_recipe",
        lambda interpreter, *_args, **_kwargs: (
            reference if str(interpreter) == "reference" else candidate
        ),
    )
    environments = ParityEnvironments(
        reference_python=Path("reference"),
        candidate_python=Path("candidate"),
        reference_identity=reference["implementation"],
        candidate_identity=candidate["implementation"],
        candidate_fingerprint="candidate-sha",
    )
    report = run_campaign(
        [recipe],
        environments,
        verify_replays=3,
        reduce_failures=False,
        known_divergences_path=tmp_path / "missing.json",
        cache_path=tmp_path / "cache",
    )
    assert report["summary"]["verified_failures"] == 1
    assert report["summary"]["quarantined"] == 0
    failure = report["verified_failures"][0]
    assert failure["failure_fingerprint"] == failure_fingerprint(failure)


def _campaign_over(monkeypatch, tmp_path, recipe, reference, candidate, **kwargs):
    """Run a one-recipe campaign with both interpreters stubbed.

    ``reference`` is the outcome the cached first run returns. Pass an iterable
    of outcomes as ``reference_replays`` to make the verification replays differ from
    it, which is how the stability guards are exercised.
    """
    replays = iter(kwargs.pop("reference_replays", ()))

    class Cache:
        def __init__(self, *_args, **_kwargs):
            pass

        def run(self, *_args, **_kwargs):
            return reference, False

    monkeypatch.setattr("tools.parity.campaign.ReferenceTraceCache", Cache)
    monkeypatch.setattr(
        "tools.parity.campaign.run_recipe",
        lambda interpreter, *_args, **_kwargs: (
            next(replays, reference)
            if str(interpreter) == "reference"
            else candidate
        ),
    )
    environments = ParityEnvironments(
        reference_python=Path("reference"),
        candidate_python=Path("candidate"),
        reference_identity={"distribution": "hgraph", "version": "1"},
        candidate_identity={"distribution": "hgraph", "version": "1"},
        candidate_fingerprint="candidate-sha",
    )
    return run_campaign(
        [recipe],
        environments,
        verify_replays=3,
        reduce_failures=False,
        cache_path=tmp_path / "cache",
        **kwargs,
    )


_REFERENCE_RAISES = {
    "status": "error",
    "phase": "wiring",
    "exception": {"category": "WiringError"},
    "implementation": {"distribution": "hgraph", "version": "1"},
}
_CANDIDATE_OK = {
    "status": "ok",
    "phase": "complete",
    "trace": [1],
    "implementation": {"distribution": "hgraph", "version": "1"},
}


def test_campaign_reports_a_reference_failure_the_candidate_accepts(
    monkeypatch, tmp_path
):
    # A reference that raises where the candidate succeeds is an ordinary
    # divergence, not a quarantine. Quarantining it put the case past the
    # known-divergence check, so an accepted deviation of this shape had
    # nowhere to be recorded (issue #810 items 4.6 and 5.6).
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _REFERENCE_RAISES,
        _CANDIDATE_OK,
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["quarantined"] == 0
    assert report["summary"]["verified_failures"] == 1
    failure = report["verified_failures"][0]
    assert failure["difference"]["classification"] == "status"
    assert failure["failure_fingerprint"] == failure_fingerprint(failure)
    # No reduction is attempted: the reducer shrinks against a reference
    # trace and there is none.
    assert failure["reduction"]["attempts"] == 0


def test_campaign_suppresses_an_accepted_reference_failure(monkeypatch, tmp_path):
    known = tmp_path / "known.json"
    known.write_text(json.dumps({"schema_version": 1, "divergences": [], "families": []}))
    first = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _REFERENCE_RAISES,
        _CANDIDATE_OK,
        known_divergences_path=known,
    )
    fingerprint = first["verified_failures"][0]["failure_fingerprint"]
    known.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "divergences": [
                    {
                        "fingerprint": fingerprint,
                        "issue": "https://github.com/hhenson/hgraph/issues/810",
                        "reason": "test",
                        "review_after": "2027-09-09",
                    }
                ],
                "families": [],
            }
        )
    )
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _REFERENCE_RAISES,
        _CANDIDATE_OK,
        known_divergences_path=known,
    )
    assert report["summary"]["known_failures"] == 1
    assert report["summary"]["verified_failures"] == 0
    assert report["summary"]["quarantined"] == 0


def test_campaign_matches_when_both_implementations_reject_the_program(
    monkeypatch, tmp_path
):
    # The corpus can now assert that an invalid program stays invalid: two
    # failures agreeing on (phase, category) are a match, not a quarantine.
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _REFERENCE_RAISES,
        dict(_REFERENCE_RAISES),
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["matched"] == 1
    assert report["summary"]["quarantined"] == 0
    assert report["summary"]["verified_failures"] == 0


def test_campaign_quarantines_a_reference_that_failed_only_once(monkeypatch, tmp_path):
    # The first run is part of the stability evidence. Three replays agreeing
    # with each other while all three disagree with the run that got us here is
    # an intermittent reference, and minting a fingerprint from it would record
    # a divergence that only sometimes reproduces.
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _REFERENCE_RAISES,
        _CANDIDATE_OK,
        reference_replays=(_CANDIDATE_OK, _CANDIDATE_OK, _CANDIDATE_OK),
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["quarantined"] == 1
    assert report["quarantined"][0]["classification"] == "reference-failure"
    assert report["summary"]["verified_failures"] == 0
    assert report["summary"]["matched"] == 0


@pytest.mark.parametrize(
    "status", ["crash", "timeout", "harness-error", "infrastructure-error"]
)
def test_campaign_quarantines_a_reference_that_did_not_run(
    monkeypatch, tmp_path, status
):
    # Only ``error`` is the runner's report that the graph raised, and only
    # that is comparable. Every other non-ok status says the reference process
    # or its environment fell over, which is evidence about the harness.
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        {"status": status, "phase": "process", "process_returncode": -11},
        _CANDIDATE_OK,
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["verified_failures"] == 0
    assert report["quarantined"][0]["classification"] == "reference-failure"


# The candidate installation on 2026-09-23 could not import hgraph at all
# (its wheel needed a newer libc than the runner); every recipe was filed as
# a parity issue. Both the current and the pre-fix spelling must quarantine.
_CANDIDATE_UNIMPORTABLE = (
    {"status": "infrastructure-error", "phase": "import"},
    {"status": "error", "phase": "import", "exception": {"category": "runtime"}},
    {"status": "harness-error", "phase": "process"},
)


@pytest.mark.parametrize("candidate", _CANDIDATE_UNIMPORTABLE)
def test_campaign_quarantines_a_candidate_that_did_not_run(
    monkeypatch, tmp_path, candidate
):
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _CANDIDATE_OK,
        candidate,
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["verified_failures"] == 0
    assert report["quarantined"][0]["classification"] == "candidate-environment"


@pytest.mark.parametrize("candidate", _CANDIDATE_UNIMPORTABLE)
def test_campaign_quarantines_an_unimportable_candidate_beside_a_raising_reference(
    monkeypatch, tmp_path, candidate
):
    # A reference that raises is a comparable outcome, but not against a
    # candidate that never ran the graph.
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _REFERENCE_RAISES,
        candidate,
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["verified_failures"] == 0
    assert report["quarantined"][0]["classification"] == "candidate-environment"


def test_campaign_quarantines_a_candidate_that_breaks_during_verification(
    monkeypatch, tmp_path
):
    # Codex review on #1624: a real first-run mismatch whose verification
    # replays meet an unimportable candidate must not become a verified
    # failure -- three identical environment failures are "stable".
    outcomes = iter(
        [{"status": "ok", "phase": "complete", "trace": [2]}]
        + [{"status": "infrastructure-error", "phase": "import"}] * 10
    )

    class Cache:
        def __init__(self, *_args, **_kwargs):
            pass

        def run(self, *_args, **_kwargs):
            return _CANDIDATE_OK, False

    monkeypatch.setattr("tools.parity.campaign.ReferenceTraceCache", Cache)
    monkeypatch.setattr(
        "tools.parity.campaign.run_recipe",
        lambda interpreter, *_args, **_kwargs: (
            _CANDIDATE_OK if str(interpreter) == "reference" else next(outcomes)
        ),
    )
    environments = ParityEnvironments(
        reference_python=Path("reference"),
        candidate_python=Path("candidate"),
        reference_identity={"distribution": "hgraph", "version": "1"},
        candidate_identity={"distribution": "hgraph", "version": "1"},
        candidate_fingerprint="candidate-sha",
    )
    report = run_campaign(
        [_scalar_recipe()],
        environments,
        verify_replays=3,
        reduce_failures=False,
        cache_path=tmp_path / "cache",
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["verified_failures"] == 0
    assert report["quarantined"][0]["classification"] == "candidate-environment"


def test_campaign_still_reports_a_candidate_crash(monkeypatch, tmp_path):
    # A crash or timeout is the candidate's own behaviour on this graph, not
    # its environment, and stays a verified failure.
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _CANDIDATE_OK,
        {"status": "crash", "phase": "process", "process_returncode": -11},
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["verified_failures"] == 1
    assert report["summary"]["quarantined"] == 0


def test_runner_reports_an_unimportable_hgraph_as_an_environment_failure(
    monkeypatch,
):
    from tools.parity.process import is_environment_failure
    from tools.parity.runner import run_recipe as run_in_process

    monkeypatch.setitem(sys.modules, "hgraph", None)
    result = run_in_process(_scalar_recipe().to_dict())
    assert result["status"] == "infrastructure-error"
    assert result["phase"] == "import"
    assert is_environment_failure(result)


def test_campaign_command_refuses_an_unimportable_candidate(monkeypatch):
    from tools.parity import process

    monkeypatch.setattr(
        process,
        "_invoke",
        lambda *_args, **_kwargs: {
            "status": "crash",
            "phase": "process",
            "diagnostic": "ImportError: GLIBC_ABI_GNU2_TLS not found",
        },
    )
    with pytest.raises(RuntimeError, match="candidate environment cannot import"):
        process.require_importable("candidate", role="candidate")


def test_campaign_quarantines_an_unstable_reference_failure(monkeypatch, tmp_path):
    # Stability is still the gate: a reference that fails only sometimes must
    # not mint a fingerprint that only sometimes reproduces.
    report = _campaign_over(
        monkeypatch,
        tmp_path,
        _scalar_recipe(),
        _REFERENCE_RAISES,
        _CANDIDATE_OK,
        reference_replays=(_CANDIDATE_OK, _REFERENCE_RAISES, _REFERENCE_RAISES),
        known_divergences_path=tmp_path / "missing.json",
    )
    assert report["summary"]["quarantined"] == 1
    assert report["quarantined"][0]["classification"] == "reference-failure"


def test_campaign_classifies_known_family_without_verification(monkeypatch, tmp_path):
    # First-pass sanity check: a mismatch inside a documented deviation's
    # parameter space is a known failure and spends no verification replays
    # or reduction budget.
    recipe = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-tsd-reduce-family",
            "description": "test",
            "template": "tsd_map_reduce",
            "inputs": {"values": [None, None]},
            "parameters": {"increment": 1, "zero": -2},
            "features": ["shape:TSD"],
        }
    )
    reference = {
        "status": "ok",
        "phase": "complete",
        "trace": [-4, None],
        "implementation": {"distribution": "hgraph", "version": "1"},
    }
    candidate = {
        "status": "ok",
        "phase": "complete",
        "trace": [-2, None],
        "implementation": {"distribution": "hgraph", "version": "1"},
    }

    class Cache:
        def __init__(self, *_args, **_kwargs):
            pass

        def run(self, *_args, **_kwargs):
            return reference, False

    def no_verification(*_args, **_kwargs):
        raise AssertionError("family-known mismatch must not be re-verified")

    monkeypatch.setattr("tools.parity.campaign.ReferenceTraceCache", Cache)
    monkeypatch.setattr("tools.parity.campaign._verify_pair", no_verification)
    monkeypatch.setattr(
        "tools.parity.campaign.run_recipe",
        lambda interpreter, *_args, **_kwargs: candidate,
    )
    known_path = tmp_path / "known_divergences.json"
    known_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "divergences": [],
                "families": [
                    {
                            "family": "reduce-non-identity-zero",
                            "template": "tsd_map_reduce",
                            "parameters_not_equal": {"zero": 0},
                            "relation": "trace-value",
                        }
                ],
            }
        )
    )
    environments = ParityEnvironments(
        reference_python=Path("reference"),
        candidate_python=Path("candidate"),
        reference_identity=reference["implementation"],
        candidate_identity=candidate["implementation"],
        candidate_fingerprint="candidate-sha",
    )
    report = run_campaign(
        [recipe],
        environments,
        verify_replays=3,
        reduce_failures=True,
        known_divergences_path=known_path,
        cache_path=tmp_path / "cache",
    )
    assert report["summary"]["verified_failures"] == 0
    assert report["summary"]["known_failures"] == 1
    assert report["summary"]["quarantined"] == 0
    known = report["known_failures"][0]
    assert known["reduction"]["attempts"] == 0


def test_polymorphic_json_family_accepts_only_concrete_leaf_preservation():
    recipe = {
        "template": "polymorphic_event_flow",
        "inputs": {
            "events": [
                {"kind": "heartbeat", "event_id": "heartbeat-one"},
                {
                    "kind": "create",
                    "event_id": "create-one",
                    "order_id": "order-one",
                    "quantity": 10,
                },
                {
                    "kind": "cancel",
                    "event_id": "cancel-one",
                    "order_id": "order-one",
                    "reason": "risk",
                },
            ]
        },
        "parameters": {"operation": "json_round_trip"},
    }
    families = [
        {
            "template": "polymorphic_event_flow",
            "parameters_equal": {"operation": "json_round_trip"},
            "parameters_not_equal": {},
            "relation": "polymorphic-json-preserves-leaf",
        }
    ]
    reference = {
        "status": "ok",
        "trace": [
            {
                "$dataclass": {
                    "type": "model.Event",
                    "fields": [["event_id", "heartbeat-one"]],
                }
            },
            {
                "$dataclass": {
                    "type": "model.Event",
                    "fields": [["event_id", "create-one"]],
                }
            },
            {
                "$dataclass": {
                    "type": "model.Event",
                    "fields": [["event_id", "cancel-one"]],
                }
            },
        ],
    }
    candidate = {
        "status": "ok",
        "trace": [
            {
                "$dataclass": {
                    "type": "model.HeartbeatEvent",
                    "fields": [["event_id", "heartbeat-one"]],
                }
            },
            {
                "$dataclass": {
                    "type": "model.CreateEvent",
                    "fields": [
                        ["event_id", "create-one"],
                        ["order_id", "order-one"],
                        ["quantity", 10],
                    ],
                }
            },
            {
                "$dataclass": {
                    "type": "model.CancelEvent",
                    "fields": [
                        ["event_id", "cancel-one"],
                        ["order_id", "order-one"],
                        ["reason", "risk"],
                    ],
                }
            },
        ],
    }
    difference = compare_outcomes(reference, candidate)
    assert difference is not None
    assert is_known_family_failure(
        recipe,
        difference.to_dict(),
        reference,
        candidate,
        families,
    )

    corruptions = (
        (0, "type", "model.CreateEvent"),
        (0, "event_id", "wrong"),
        (1, "order_id", "wrong-order"),
        (1, "quantity", 11),
        (2, "reason", "wrong-reason"),
    )
    for index, field_name, value in corruptions:
        corrupted = json.loads(json.dumps(candidate))
        payload = corrupted["trace"][index]["$dataclass"]
        if field_name == "type":
            payload["type"] = value
        else:
            field = next(
                field for field in payload["fields"] if field[0] == field_name
            )
            field[1] = value
        corrupted_difference = compare_outcomes(reference, corrupted)
        assert corrupted_difference is not None
        assert not is_known_family_failure(
            recipe,
            corrupted_difference.to_dict(),
            reference,
            corrupted,
            families,
        )


def test_family_suppression_covers_only_the_documented_difference(
    monkeypatch, tmp_path
):
    # The reduce family's accepted deviation is a completed-run trace-value
    # difference. A candidate crash inside the same parameter space is NOT
    # the deviation and must continue through verification and publish as a
    # verified failure. Likewise a recipe that omits the parameter runs at
    # the template default (the identity), so it is outside the family.
    families = [
        {
            "family": "reduce-non-identity-zero",
            "template": "tsd_map_reduce",
            "parameters_not_equal": {"zero": 0},
        }
    ]
    known_path = tmp_path / "known_divergences.json"
    known_path.write_text(
        json.dumps(
            {"schema_version": 1, "divergences": [], "families": families}
        )
    )
    reference = {
        "status": "ok",
        "phase": "complete",
        "trace": [-4, None],
        "implementation": {"distribution": "hgraph", "version": "1"},
    }

    def campaign_for(recipe, candidate):
        class Cache:
            def __init__(self, *_args, **_kwargs):
                pass

            def run(self, *_args, **_kwargs):
                return reference, False

        monkeypatch.setattr("tools.parity.campaign.ReferenceTraceCache", Cache)
        monkeypatch.setattr(
            "tools.parity.campaign.run_recipe",
            lambda interpreter, *_args, **_kwargs: (
                reference if str(interpreter) == "reference" else candidate
            ),
        )
        environments = ParityEnvironments(
            reference_python=Path("reference"),
            candidate_python=Path("candidate"),
            reference_identity=reference["implementation"],
            candidate_identity={"distribution": "hgraph", "version": "1"},
            candidate_fingerprint="candidate-sha",
        )
        return run_campaign(
            [recipe],
            environments,
            verify_replays=3,
            reduce_failures=False,
            known_divergences_path=known_path,
            cache_path=tmp_path / "cache",
        )

    crashing_candidate = {
        "status": "error",
        "phase": "runtime",
        "exception": {"category": "runtime", "type": "AttributeError"},
        "implementation": {"distribution": "hgraph", "version": "1"},
    }
    in_family = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-family-crash",
            "description": "test",
            "template": "tsd_map_reduce",
            "inputs": {"values": [None, None]},
            "parameters": {"increment": 1, "zero": -2},
            "features": ["shape:TSD"],
        }
    )
    report = campaign_for(in_family, crashing_candidate)
    assert report["summary"]["verified_failures"] == 1
    assert report["summary"]["known_failures"] == 0

    value_candidate = {
        "status": "ok",
        "phase": "complete",
        "trace": [-2, None],
        "implementation": {"distribution": "hgraph", "version": "1"},
    }
    omitted_zero = Recipe.from_dict(
        {
            "schema_version": 1,
            "id": "test-family-omitted-zero",
            "description": "test",
            "template": "tsd_map_reduce",
            "inputs": {"values": [None, None]},
            "parameters": {"increment": 1},
            "features": ["shape:TSD"],
        }
    )
    report = campaign_for(omitted_zero, value_candidate)
    assert report["summary"]["verified_failures"] == 1
    assert report["summary"]["known_failures"] == 0


def test_generated_recipes_avoid_remaining_accepted_deviation_spaces():
    # Generated discovery must test the agreed contract rather than consume
    # examples rediscovering accepted deviations. Fixed corpus recipes retain
    # each ruled behavior as a permanent regression.
    from tools.parity.generate import generate_recipes

    def generated(template):
        recipes = generate_recipes(
            80, seed=11, templates=(template,),
        )
        assert recipes, f"expected generated {template} recipes"
        return recipes

    # Non-identity reduce zeros have capacity-history-dependent reference
    # behavior. Every generated reduce uses the explicit identity zero.
    assert all(
        recipe.parameters["zero"] == 0
        for recipe in generated("tsd_map_reduce")
    )

    # Equal derived values are normalized at the graph boundary so an
    # operator's value semantics are tested without the ruled re-tick policy.
    assert all(
        recipe.parameters["normalize_output"] is True
        for recipe in generated("collection_size")
    )

    subscriptions = generated("service_subscription")
    assert all(recipe.parameters["multiplier"] != 0 for recipe in subscriptions)
    assert any(
        len(symbols := [
            tick for tick in recipe.inputs["symbol"] if tick is not None
        ]) != len(set(symbols))
        for recipe in subscriptions
    )

    nested = generated("nested_higher_order")
    for recipe in nested:
        parameters = recipe.parameters
        assert parameters["reduce_output"] is True
        assert parameters["normalize_output"] is True
        assert parameters["inner"] in ("arithmetic", "adaptor")
        if parameters["inner"] == "adaptor":
            assert parameters["wrap_switch"] is False

    assert all(
        recipe.parameters["accessor"] in {
            "year", "month", "day", "hour", "minute", "second",
            "microsecond", "days", "seconds", "microseconds",
        }
        for recipe in generated("temporal_expression")
    )


def test_every_operator_family_template_is_drawn_by_the_generator():
    # A family template with no draw strategy is exercised only by its fixed
    # corpus recipes: the campaign can never vary its operator, its input
    # types, its options or its tick history. Each one is registered with
    # discovery and every drawn recipe stays inside the bounded language.
    pytest.importorskip("hypothesis")
    from tools.parity.generate import generate_recipes

    for template in OPERATOR_FAMILY_TEMPLATES:
        recipes = generate_recipes(48, seed=101, templates=(template,))
        assert recipes, f"expected generated {template} recipes"
        assert {recipe.template for recipe in recipes} == {template}
        for recipe in recipes:
            validate_recipe(recipe)
            assert recipe.tick_count >= 8
        # The whole point of a family template: one strategy varies the
        # operator, so a batch must reach more than a single one.
        assert len({
            recipe.parameters["operation"] for recipe in recipes
        }) > 1, template

    # The unrestricted profile the nightly runs draws them too.
    mixed = {
        recipe.template
        for recipe in generate_recipes(1400, seed=53, max_ticks=16)
    }
    assert set(OPERATOR_FAMILY_TEMPLATES) <= mixed


def test_operator_family_draws_avoid_the_recorded_divergence_spaces():
    # Every exclusion below names a difference the PR #808 report already
    # records. Discovery must test the agreed contract instead of spending
    # examples rediscovering one; the fixed corpus keeps each family covered
    # and a resolved divergence only needs its exclusion lifted.
    pytest.importorskip("hypothesis")
    from tools.parity.generate import generate_recipes

    def generated(template, seed=101):
        recipes = generate_recipes(120, seed=seed, templates=(template,))
        assert recipes, f"expected generated {template} recipes"
        return recipes

    for recipe in generated("unary_operator"):
        operation = recipe.parameters["operation"]
        input_type = recipe.parameters["input_type"]
        # D3 str_ of an emptied TSS; D4 cast_ from a string; D5 ln outside
        # the released positive domain. D1 (a bool), D2 (a TSD) and the tuple
        # brackets beside them were FIXED under issue #819, so they are drawn
        # again -- a regression to ``true``, to bare keys, or to square
        # brackets has to stay reportable. Only the TSS stays excluded: its
        # EMPTY case is the standing acceptance.
        if operation == "str_":
            assert input_type in (
                "bool", "int", "float", "date", "datetime", "timedelta",
                "tsd", "tuple_int", "tuple_str",
            )
        # D4 was the missing string parsing overload, registered under issue
        # #818 item 2.5, so a string source is drawn again.
        if operation == "cast_":
            assert input_type in ("int", "float", "str")
        if operation == "ln":
            assert all(
                tick is None or tick > 0 for tick in recipe.inputs["ts"]
            )

    for recipe in generated("binary_operator"):
        # D6/D7 a shift count of 64 or more.
        if recipe.parameters["operation"] in ("lshift_", "rshift_"):
            assert all(
                tick is None or 0 <= tick < 64
                for tick in recipe.inputs["rhs"]
            )

    for recipe in generated("string_operator"):
        parameters = recipe.parameters
        if parameters["operation"] == "replace":
            # D8 the candidate treats a group reference as literal text.
            assert "\\" not in parameters["replacement"]
        if parameters["operation"] == "split" and parameters["to"] == "tsl":
            # D9 a TSL target whose size does not match the parts.
            size = parameters["size"]
            separator = parameters["separator"]
            assert all(
                tick is None or len(tick.split(separator)) == size
                for tick in recipe.inputs["s"]
            )

    for recipe in generated("stream_shape"):
        parameters = recipe.parameters
        # N4 drop with a timedelta: released hgraph emits the buffered value
        # at the cycle the window expires even when nothing ticked there.
        # D10 (take with a timedelta) was the MISSING OVERLOAD and is fixed,
        # so take draws both spellings again (issue #818 item 2.4).
        if parameters["operation"] == "drop":
            assert "period_micros" not in parameters
        # D11 to_window withholding until min_count values are buffered.
        if parameters["operation"] == "to_window":
            assert parameters["min_count"] == 1

    for recipe in generated("flow_control"):
        # D12/D13 filter_ and route_by_index over a TSD.
        if recipe.parameters["operation"] in ("filter_", "route_by_index"):
            assert recipe.parameters["input_type"] != "tsd"

    for recipe in generated("set_operator"):
        # N1 a three-input intersection/symmetric_difference folds with a
        # zero the released package cannot resolve FOR A TSS. A dictionary
        # fold never reaches that zero and does work upstream, so the
        # restriction applies to the set shape only (issue #818 item 2.3).
        if len(recipe.inputs) > 2 and recipe.parameters.get("shape", "tss") == "tss":
            assert recipe.parameters["operation"] == "union"

    # index_of recomputes to the same index on most histories, which is the
    # ruled no-change space rather than the operator's semantics.
    assert all(
        recipe.parameters["operation"] != "index_of"
        for recipe in generated("tsl_operator")
    )

    for recipe in generated("sink_operator"):
        parameters = recipe.parameters
        if parameters["capture"] == "stdout":
            # D14 log_/debug_print write different (or no) records, and the
            # bool and integral-float renderings differ at the print
            # boundary.
            assert parameters["operation"] in ("assert_", "null_sink", "print_")
            assert parameters["input_type"] in ("int", "str")
        # N2 released hgraph has no gt_(TS[float], int) overload.
        if parameters["operation"] == "assert_":
            assert parameters["input_type"] == "int"


def test_reference_failure_is_quarantined_not_promoted(monkeypatch, tmp_path):
    recipe = _scalar_recipe()
    reference = {
        "status": "crash",
        "phase": "process",
        "process_returncode": -11,
    }
    candidate = {"status": "ok", "phase": "complete", "trace": [1]}

    class Cache:
        def __init__(self, *_args, **_kwargs):
            pass

        def run(self, *_args, **_kwargs):
            return reference, False

    monkeypatch.setattr("tools.parity.campaign.ReferenceTraceCache", Cache)
    monkeypatch.setattr(
        "tools.parity.campaign.run_recipe",
        lambda interpreter, *_args, **_kwargs: (
            reference if str(interpreter) == "reference" else candidate
        ),
    )
    environments = ParityEnvironments(
        reference_python=Path("reference"),
        candidate_python=Path("candidate"),
        reference_identity={"distribution": "hgraph"},
        candidate_identity={"distribution": "hgraph"},
        candidate_fingerprint="candidate-sha",
    )
    report = run_campaign(
        [recipe],
        environments,
        reduce_failures=False,
        known_divergences_path=tmp_path / "missing.json",
        cache_path=tmp_path / "cache",
    )
    assert report["summary"]["verified_failures"] == 0
    assert report["quarantined"][0]["classification"] == "reference-failure"


def test_issue_payload_is_deterministic_and_dry_run_has_no_github_write():
    failure = {
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace[0]",
            "reference": 1,
            "candidate": 2,
        },
        "reference": {"status": "ok", "trace": [1]},
        "candidate": {"status": "ok", "trace": [2]},
        "reduction": {"attempts": 3, "accepted": 2},
    }
    fingerprint = failure_fingerprint(failure)
    assert fingerprint in issue_body(failure)
    actions = publish_failures(
        [failure], repo="hhenson/hgraph", publish=False
    )
    assert actions == [
        {
            "action": "dry-run",
            "title": "[parity] scalar_expression differs from released hgraph",
            "fingerprint": fingerprint,
            "body": issue_body(failure),
        }
    ]


def test_issue_body_summary_shows_the_values_at_the_reported_path():
    """The summary bullets must answer the question the line above them asks.

    They used to print each side's ``implementation`` block -- distribution,
    platform, interpreter version -- directly beneath "Difference: `value` at
    `$.trace`". A reader takes the next two lines as the values at that path
    and gets a version string, so the summary has to be discarded and the
    embedded traces read in full. ``Difference`` has carried the real values
    all along; the fingerprint is even computed from them.
    """
    failure = {
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace",
            "reference": [None, {"$map": []}],
            "candidate": None,
        },
        "reference": {
            "status": "ok",
            "trace": [None, {"$map": []}],
            "implementation": {"version": "0.5.41", "platform": "Linux"},
        },
        "candidate": {
            "status": "ok",
            "trace": None,
            "implementation": {"version": "0.0.0", "platform": "Linux"},
        },
        "reduction": {"attempts": 7, "accepted": 4},
    }
    body = issue_body(failure)
    summary = [line for line in body.splitlines() if line.startswith("- ")]

    assert '- Reference value: `[null, {"$map": []}]`' in summary
    assert "- Candidate value: `null`" in summary

    # The version pair is still worth stating -- just not where the values go.
    assert "- Versions: reference `0.5.41`, candidate `0.0.0`" in summary

    # The platform block no longer masquerades as a value.
    assert not any(
        line.startswith("- Reference: ") or line.startswith("- Candidate: ")
        for line in summary
    )


def test_issue_body_truncates_a_large_value_rather_than_flooding_the_summary():
    failure = {
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace",
            "reference": list(range(500)),
            "candidate": None,
        },
        "reference": {"status": "ok", "trace": list(range(500))},
        "candidate": {"status": "ok", "trace": None},
        "reduction": {"attempts": 1, "accepted": 0},
    }
    body = issue_body(failure)
    line = next(
        line for line in body.splitlines()
        if line.startswith("- Reference value:")
    )
    assert len(line) < 400
    assert "truncated" in line
    # The full trace is still in the body, so nothing is actually lost.
    assert "499" in body


def test_the_fingerprint_ignores_what_the_summary_used_to_print():
    """The bullets that changed rendered ``implementation``; the fingerprint
    does not read it at all.

    That is what makes this a presentation-only change: an open parity issue
    is matched by fingerprint, so if the two were coupled every one of them
    would re-file under a new hash.
    """
    def failure(version, platform):
        return {
            "minimized_recipe": _scalar_recipe().to_dict(),
            "difference": {
                "classification": "value",
                "path": "$.trace[0]",
                "reference": 1,
                "candidate": 2,
            },
            "reference": {
                "status": "ok",
                "trace": [1],
                "implementation": {"version": version, "platform": platform},
            },
            "candidate": {
                "status": "ok",
                "trace": [2],
                "implementation": {"version": "0.0.0", "platform": platform},
            },
            "reduction": {"attempts": 3, "accepted": 2},
        }

    baseline = failure_fingerprint(failure("0.5.41", "Linux"))
    assert baseline == failure_fingerprint(failure("0.5.40", "Darwin"))
    assert baseline == failure_fingerprint(failure("0.5.41", "Linux"))

    # And it is still sensitive to what it should be: the values at the path.
    moved = failure("0.5.41", "Linux")
    moved["difference"]["candidate"] = "a string, not an int"
    assert failure_fingerprint(moved) != baseline


def test_issue_body_code_span_survives_a_backtick_in_the_value():
    """A recipe's string values are not restricted to a safe alphabet.

    A single-backtick span closes early on a value containing a backtick, so
    the reported value stops rendering as one code value and its suffix is
    read as Markdown (review). The span widens to outlast its content, and
    pads when the content itself starts or ends with a backtick, which is what
    CommonMark requires for those to survive.
    """
    from tools.parity.issues import _code_span

    assert _code_span("plain") == "`plain`"
    assert _code_span('"foo`bar"') == '``"foo`bar"``'
    assert _code_span("has``two") == "```has``two```"
    assert _code_span("`leading") == "`` `leading ``"
    assert _code_span("trailing`") == "`` trailing` ``"

    # And end to end, through the bullet the reader actually sees.
    failure = {
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace[0]",
            "reference": "a`b",
            "candidate": "c",
        },
        "reference": {"status": "ok", "trace": ["a`b"]},
        "candidate": {"status": "ok", "trace": ["c"]},
        "reduction": {"attempts": 0, "accepted": 0},
    }
    line = next(
        line for line in issue_body(failure).splitlines()
        if line.startswith("- Reference value:")
    )
    assert line == '- Reference value: ``"a`b"``'


def test_issue_publisher_refreshes_a_matched_issue_body(monkeypatch):
    """An issue filed before a change to issue_body would otherwise keep the
    old summary for ever: a recurrence only reopens or deduplicates it
    (review). It is rewritten when the rendered body differs, and left alone
    when it does not, so a campaign run cannot churn every open issue.
    """
    failure = {
        "failure_fingerprint": "known-fingerprint",
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace[0]",
            "reference": 1,
            "candidate": 2,
        },
        "reference": {"status": "ok", "trace": [1]},
        "candidate": {"status": "ok", "trace": [2]},
        "reduction": {"attempts": 0, "accepted": 0},
    }
    fresh = issue_body(failure)

    def run(existing_body):
        calls = []
        existing = {
            "number": 44,
            "state": "OPEN",
            "title": "[parity] scalar_expression differs from released hgraph",
            "body": existing_body,
            "url": "https://github.com/hhenson/hgraph/issues/44",
        }
        monkeypatch.setattr(
            "tools.parity.issues._existing_issues", lambda _repo: [existing]
        )

        def fake_gh(arguments, *, repo, capture=False):
            calls.append(arguments)
            return SimpleNamespace(stdout="")

        monkeypatch.setattr("tools.parity.issues._gh", fake_gh)
        result = publish_failures(
            [failure], repo="hhenson/hgraph", publish=True
        )
        return result, calls

    # A stale body -- the marker matches, the summary is the old shape.
    stale = "<!-- hgraph-parity:known-fingerprint -->\n- Reference: `{'version': '0.5.41'}`"
    result, calls = run(stale)
    assert result[0]["action"] == "deduplicated"
    edits = [c for c in calls if c[:2] == ["issue", "edit"]]
    assert len(edits) == 1 and edits[0][2] == "44"

    # The same body already current: no edit, so repeated runs are inert.
    _, calls = run(fresh)
    assert not [c for c in calls if c[:2] == ["issue", "edit"]]


def test_issue_publisher_does_not_deduplicate_distinct_same_template_failures(
    monkeypatch,
):
    failure = {
        "failure_fingerprint": "new-fingerprint",
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace[1]",
            "reference": 1,
            "candidate": 2,
        },
        "reference": {"status": "ok", "trace": [1]},
        "candidate": {"status": "ok", "trace": [2]},
        "reduction": {"attempts": 0, "accepted": 0},
    }
    existing = {
        "number": 44,
        "state": "OPEN",
        "title": "[parity] scalar_expression differs from released hgraph",
        "body": "<!-- hgraph-parity:other-fingerprint -->",
        "url": "https://github.com/hhenson/hgraph/issues/44",
    }
    calls = []

    monkeypatch.setattr(
        "tools.parity.issues._existing_issues", lambda _repo: [existing]
    )

    def fake_gh(arguments, *, repo, capture=False):
        calls.append((arguments, repo, capture))
        return SimpleNamespace(
            stdout="https://github.com/hhenson/hgraph/issues/45\n"
        )

    monkeypatch.setattr("tools.parity.issues._gh", fake_gh)

    assert publish_failures(
        [failure], repo="hhenson/hgraph", publish=True
    ) == [
        {
            "action": "created",
            "url": "https://github.com/hhenson/hgraph/issues/45",
            "fingerprint": "new-fingerprint",
        }
    ]
    assert any(arguments[:2] == ["issue", "create"] for arguments, _, _ in calls)


def test_issue_publisher_deduplicates_same_fingerprint_within_one_run(
    monkeypatch,
):
    failure = {
        "failure_fingerprint": "repeat-fingerprint",
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace[0]",
            "reference": 1,
            "candidate": 2,
        },
        "reference": {"status": "ok", "trace": [1]},
        "candidate": {"status": "ok", "trace": [2]},
        "reduction": {"attempts": 0, "accepted": 0},
    }
    calls = []

    monkeypatch.setattr(
        "tools.parity.issues._existing_issues", lambda _repo: []
    )

    def fake_gh(arguments, *, repo, capture=False):
        calls.append((arguments, repo, capture))
        return SimpleNamespace(
            stdout="https://github.com/hhenson/hgraph/issues/45\n"
        )

    monkeypatch.setattr("tools.parity.issues._gh", fake_gh)

    assert publish_failures(
        [failure, dict(failure), dict(failure)],
        repo="hhenson/hgraph",
        publish=True,
    ) == [
        {
            "action": "created",
            "url": "https://github.com/hhenson/hgraph/issues/45",
            "fingerprint": "repeat-fingerprint",
        },
        {
            "action": "deduplicated",
            "url": "https://github.com/hhenson/hgraph/issues/45",
            "fingerprint": "repeat-fingerprint",
        },
        {
            "action": "deduplicated",
            "url": "https://github.com/hhenson/hgraph/issues/45",
            "fingerprint": "repeat-fingerprint",
        },
    ]
    assert (
        sum(1 for arguments, _, _ in calls if arguments[:2] == ["issue", "create"])
        == 1
    )


def test_issue_publisher_folds_minimized_variants_of_one_case_into_one_issue(
    monkeypatch,
):
    # 2026-08-27: eight shards reduced one seeded failure to eight shapes and
    # filed 35 issues (#570-#604). The origin (the original generated case's
    # id) is what stays stable across variants, so it is the second dedup key.
    # The campaign seed is NOT the key: one nightly generates thousands of
    # cases from one seed, so two cases of one template must stay two issues.
    def variant(fingerprint, path, case_id, seed=18):
        original = _scalar_recipe().to_dict()
        original["id"] = case_id
        original["seed"] = seed
        minimized = dict(original, inputs={"x": (1,)})
        return {
            "failure_fingerprint": fingerprint,
            "original_recipe": original,
            "minimized_recipe": minimized,
            "difference": {
                "classification": "value",
                "path": path,
                "reference": 1,
                "candidate": 2,
            },
            "reference": {"status": "ok", "trace": [1]},
            "candidate": {"status": "ok", "trace": [2]},
            "reduction": {"attempts": 3, "accepted": 1},
        }

    calls = []
    monkeypatch.setattr(
        "tools.parity.issues._existing_issues", lambda _repo: []
    )

    def fake_gh(arguments, *, repo, capture=False):
        calls.append((arguments, repo, capture))
        number = 45 + sum(1 for a, _, _ in calls if a[:2] == ["issue", "create"])
        return SimpleNamespace(stdout=f"https://github.com/hhenson/hgraph/issues/{number}\n")

    monkeypatch.setattr("tools.parity.issues._gh", fake_gh)

    actions = publish_failures(
        [
            variant("shape-a", "$.trace[0]", "generated-scalar-expression-aaa111"),
            variant("shape-b", "$.trace[1]", "generated-scalar-expression-aaa111"),
            variant("shape-c", "$.trace[2]", "generated-scalar-expression-aaa111"),
            variant("other-case", "$.trace[0]", "generated-scalar-expression-bbb222"),
        ],
        repo="hhenson/hgraph",
        publish=True,
    )
    assert [a["action"] for a in actions] == [
        "created", "deduplicated", "deduplicated", "created"
    ]
    assert actions[1]["url"] == actions[0]["url"] == actions[2]["url"]
    assert actions[3]["url"] != actions[0]["url"]
    assert (
        sum(1 for arguments, _, _ in calls if arguments[:2] == ["issue", "create"])
        == 2
    )


def test_failure_origin_is_the_original_case_not_the_seed():
    original = _scalar_recipe().to_dict()
    original["id"] = "generated-scalar-expression-aaa111"
    original["seed"] = 18
    minimized = dict(original, id="generated-scalar-expression-min000")
    failure = {"original_recipe": original, "minimized_recipe": minimized}
    assert failure_origin(failure) == "generated-scalar-expression-aaa111"
    # A corpus recipe is not generated: no origin, fingerprint identity only.
    corpus = _scalar_recipe().to_dict()
    assert failure_origin({"minimized_recipe": corpus}) is None
    # A record without the original (older campaign output) falls back to
    # the minimized recipe, which still carries the seed and the template.
    assert failure_origin({"minimized_recipe": minimized}) == "generated-scalar-expression-min000"


@pytest.mark.parametrize("candidate", _CANDIDATE_UNIMPORTABLE)
def test_issue_publisher_never_files_an_environment_failure(monkeypatch, candidate):
    failure = {
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "status",
            "path": "$.status",
            "reference": "ok",
            "candidate": candidate["status"],
        },
        "reference": {"status": "ok", "trace": [1]},
        "candidate": candidate,
        "reduction": {"attempts": 0, "accepted": 0},
    }
    calls = []
    monkeypatch.setattr("tools.parity.issues._existing_issues", lambda _repo: [])
    monkeypatch.setattr(
        "tools.parity.issues._gh",
        lambda arguments, *, repo, capture=False: calls.append(arguments)
        or SimpleNamespace(stdout=""),
    )
    for publish in (False, True):
        [action] = publish_failures([failure], repo="hhenson/hgraph", publish=publish)
        assert action["action"] == "environment-failure"
    assert not any(a[:2] in (["issue", "create"], ["issue", "reopen"]) for a in calls)


def test_issue_publisher_finds_existing_issues_by_label(monkeypatch):
    from tools.parity import issues

    seen = []
    monkeypatch.setattr(
        issues,
        "_gh",
        lambda arguments, *, repo, capture=False: seen.append(arguments)
        or SimpleNamespace(stdout="[]"),
    )
    issues._existing_issues("hhenson/hgraph")
    [arguments] = seen
    assert arguments[arguments.index("--label") + 1] == "parity"
    assert int(arguments[arguments.index("--limit") + 1]) >= 100000


def test_issue_publisher_matches_an_existing_issue_by_origin(monkeypatch):
    # A later nightly reduces the same generated case to yet another shape:
    # the open issue for that origin is found by its origin marker, not
    # refiled.
    original = _scalar_recipe().to_dict()
    original["id"] = "generated-scalar-expression-aaa111"
    original["seed"] = 18
    failure = {
        "failure_fingerprint": "yet-another-shape",
        "original_recipe": original,
        "minimized_recipe": dict(original, inputs={"x": (1,)}),
        "difference": {
            "classification": "value",
            "path": "$.trace[3]",
            "reference": 1,
            "candidate": 2,
        },
        "reference": {"status": "ok", "trace": [1]},
        "candidate": {"status": "ok", "trace": [2]},
        "reduction": {"attempts": 0, "accepted": 0},
    }
    existing = {
        "number": 570,
        "state": "OPEN",
        "title": "[parity] scalar_expression differs from released hgraph",
        "body": "<!-- hgraph-parity:first-shape -->\n<!-- hgraph-parity-origin:generated-scalar-expression-aaa111 -->",
        "url": "https://github.com/hhenson/hgraph/issues/570",
    }
    calls = []
    monkeypatch.setattr(
        "tools.parity.issues._existing_issues", lambda _repo: [existing]
    )
    monkeypatch.setattr(
        "tools.parity.issues._gh",
        lambda arguments, *, repo, capture=False: calls.append(arguments) or SimpleNamespace(stdout=""),
    )

    assert publish_failures([failure], repo="hhenson/hgraph", publish=True) == [
        {
            "action": "deduplicated",
            "number": 570,
            "url": "https://github.com/hhenson/hgraph/issues/570",
            "fingerprint": "yet-another-shape",
        }
    ]
    assert not any(a[:2] == ["issue", "create"] for a in calls)


def test_publisher_consults_known_divergences_and_never_reopens(
    monkeypatch, tmp_path
):
    # The consolidation step takes the known-divergence records into account:
    # a failure whose fingerprint (or family) is known is reported as
    # "known-divergence" — it is neither created nor REOPENED, even when a
    # closed issue with the matching marker exists.
    failure = {
        "failure_fingerprint": "ruled-fingerprint",
        "minimized_recipe": _scalar_recipe().to_dict(),
        "difference": {
            "classification": "value",
            "path": "$.trace[0]",
            "reference": 1,
            "candidate": 2,
        },
        "reference": {"status": "ok", "trace": [1]},
        "candidate": {"status": "ok", "trace": [2]},
        "reduction": {"attempts": 0, "accepted": 0},
    }
    known_path = tmp_path / "known_divergences.json"
    known_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "divergences": [{"fingerprint": "ruled-fingerprint"}],
                "families": [],
            }
        )
    )
    closed = {
        "number": 99,
        "state": "CLOSED",
        "title": "[parity] scalar_expression differs from released hgraph",
        "body": "<!-- hgraph-parity:ruled-fingerprint -->",
        "url": "https://github.com/hhenson/hgraph/issues/99",
    }
    calls = []

    monkeypatch.setattr(
        "tools.parity.issues._existing_issues", lambda _repo: [closed]
    )

    def fake_gh(arguments, *, repo, capture=False):
        calls.append((arguments, repo, capture))
        return SimpleNamespace(stdout="")

    monkeypatch.setattr("tools.parity.issues._gh", fake_gh)

    actions = publish_failures(
        [failure],
        repo="hhenson/hgraph",
        publish=True,
        known_divergences_path=known_path,
    )
    assert actions == [
        {"action": "known-divergence", "fingerprint": "ruled-fingerprint"}
    ]
    assert not any(
        arguments[:2] in (["issue", "create"], ["issue", "reopen"])
        for arguments, _, _ in calls
    )

    # Dry-run reports the same classification.
    dry = publish_failures(
        [failure],
        repo="hhenson/hgraph",
        publish=False,
        known_divergences_path=known_path,
    )
    assert dry == [
        {"action": "known-divergence", "fingerprint": "ruled-fingerprint"}
    ]


def test_family_gate_requires_the_documented_trace_relation():
    # PR #67 review reproductions (base 0a6df5b7). Parameter membership
    # selects a possible deviation, but the complete traces must also satisfy
    # that family's relation so payload regressions remain differential.
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
    )

    _fingerprints, families = load_known_divergences()
    ok = lambda trace: {"status": "ok", "trace": trace}

    # tsd_key_set_pipeline dedup_size=false: the unchanged size field is
    # republished by the reference and omitted by the candidate. The float
    # difference is inside the template tolerance and is not a second defect.
    pipeline_recipe = {
        "template": "tsd_key_set_pipeline",
        "inputs": {"values": [None]},
        "parameters": {"dedup_size": False},
    }
    ref_tick = {
        "$map": [
            ["size", 4],
            ["total", -1],
            ["variance", {"$float": "0x1.caaaaaaaaaaabp+3"}],
        ]
    }
    cand_tick = {
        "$map": [
            ["total", -1],
            ["variance", {"$float": "0x1.caaaaaaaaaaaap+3"}],
        ]
    }
    difference = compare_outcomes(ok([ref_tick]), ok([cand_tick]))
    assert difference.to_dict()["classification"] == "length"
    assert difference.to_dict()["path"].startswith("$.trace")
    assert is_known_family_failure(
        pipeline_recipe,
        difference.to_dict(),
        ok([ref_tick]),
        ok([cand_tick]),
        families,
    )
    missing_payload = ok([{"$map": [["size", 4]]}])
    difference = compare_outcomes(ok([ref_tick]), missing_payload)
    assert not is_known_family_failure(
        pipeline_recipe,
        difference.to_dict(),
        ok([ref_tick]),
        missing_payload,
        families,
    )

    # The non-identity reduce ruling covers a value difference only. A
    # length difference in the same parameter space remains reportable.
    reduce_recipe = {
        "template": "tsd_map_reduce",
        "inputs": {"values": [None]},
        "parameters": {"zero": 2},
    }
    difference = compare_outcomes(ok([4]), ok([2]))
    assert is_known_family_failure(
        reduce_recipe,
        difference.to_dict(),
        ok([4]),
        ok([2]),
        families,
    )
    difference = compare_outcomes(ok([4]), ok([2, 2]))
    assert not is_known_family_failure(
        reduce_recipe,
        difference.to_dict(),
        ok([4]),
        ok([2, 2]),
        families,
    )

    # A candidate crash in the same parameter space is NOT the deviation.
    crash = {"status": "error", "phase": "runtime"}
    difference = compare_outcomes(ok([2]), crash)
    assert not is_known_family_failure(
        reduce_recipe, difference.to_dict(), ok([2]), crash, families
    )

    # index_of derives an index from a collection, so an unchanged index does
    # not re-tick (issue #917; the repeated MISS was pinned by fingerprint on
    # issue #810, which a repeated HIT showed does not generalise). Both
    # spellings are the family; a different index is still a defect, and the
    # rest of tsl_operator is outside it.
    index_of_recipe = {
        "template": "tsl_operator",
        "inputs": {},
        "parameters": {"operation": "index_of", "input_type": "int"},
    }
    for reference_trace in ([1, 1], [-1, -1]):
        elided = [reference_trace[0], None]
        difference = compare_outcomes(ok(reference_trace), ok(elided))
        assert is_known_family_failure(
            index_of_recipe,
            difference.to_dict(),
            ok(reference_trace),
            ok(elided),
            families,
        )
    difference = compare_outcomes(ok([1, 0]), ok([1, None]))
    assert not is_known_family_failure(
        index_of_recipe, difference.to_dict(), ok([1, 0]), ok([1, None]), families
    )
    other_tsl_recipe = dict(index_of_recipe)
    other_tsl_recipe["parameters"] = {"operation": "add_", "input_type": "int"}
    difference = compare_outcomes(ok([1, 1]), ok([1, None]))
    assert not is_known_family_failure(
        other_tsl_recipe, difference.to_dict(), ok([1, 1]), ok([1, None]), families
    )

    # if_ over a TSD: the off branch unbinds, and an already-empty dictionary
    # nets to no change, so upstream's empty delta has nothing behind it
    # (issue #926). The scalar spelling never diverged and stays outside the
    # family; a dropped payload stays reportable inside it.
    empty = {"$map": []}
    if_tsd_recipe = {
        "template": "flow_control",
        "inputs": {
            "condition": [None, False, True],
            "ts": [{"a": 1}, {"a": {"$remove": True}}, None],
        },
        "parameters": {"operation": "if_", "branch": "false", "input_type": "tsd"},
    }
    difference = compare_outcomes(
        ok([None, empty, empty]), ok([None, empty, None])
    )
    assert is_known_family_failure(
        if_tsd_recipe,
        difference.to_dict(),
        ok([None, empty, empty]),
        ok([None, empty, None]),
        families,
    )
    if_int_recipe = dict(if_tsd_recipe)
    if_int_recipe["parameters"] = {
        "operation": "if_",
        "branch": "false",
        "input_type": "int",
    }
    difference = compare_outcomes(ok([None, 5, 5]), ok([None, 5, None]))
    assert not is_known_family_failure(
        if_int_recipe,
        difference.to_dict(),
        ok([None, 5, 5]),
        ok([None, 5, None]),
        families,
    )
    payload = {"$map": [["a", 1]]}
    difference = compare_outcomes(
        ok([None, payload, payload]), ok([None, None, None])
    )
    assert not is_known_family_failure(
        if_tsd_recipe,
        difference.to_dict(),
        ok([None, payload, payload]),
        ok([None, None, None]),
        families,
    )
    # And the one that matters most (review): a dropped re-tick of a NON-EMPTY
    # entry write is the issue #909-#916 defect, not this deviation, so the
    # relation admits an elision only where the re-emitted value is the empty
    # map. The general no-change-elision relation would have suppressed it.
    difference = compare_outcomes(
        ok([None, payload, payload]), ok([None, payload, None])
    )
    assert not is_known_family_failure(
        if_tsd_recipe,
        difference.to_dict(),
        ok([None, payload, payload]),
        ok([None, payload, None]),
        families,
    )
    # Removing the last key empties the state, but the removal DELTA is not
    # empty. Looking only at the last delta missed #1676/#1677/#1699.
    removed = {"$map": [["a", {"$remove": True}]]}
    mixed_recipe = dict(if_tsd_recipe, inputs={
        "condition": [None, False, None, True],
        "ts": [None, {"a": 1}, {"a": {"$remove": True}}, None],
    })
    mixed_reference = ok([None, payload, removed, empty])
    mixed_candidate = ok([None, payload, removed, None])
    difference = compare_outcomes(mixed_reference, mixed_candidate)
    assert is_known_family_failure(
        mixed_recipe,
        difference.to_dict(),
        mixed_reference,
        mixed_candidate,
        families,
    )
    # Eliding both is not.
    both_reference = ok([None, empty, empty, payload, payload])
    both_candidate = ok([None, empty, None, payload, None])
    difference = compare_outcomes(both_reference, both_candidate)
    assert not is_known_family_failure(
        if_tsd_recipe,
        difference.to_dict(),
        both_reference,
        both_candidate,
        families,
    )

    # The one relation that reads a STATUS difference (issue #862; the
    # fingerprint it replaces stopped matching the moment a reduction moved
    # the operand). It is admitted only when the reference's own answer falls
    # outside the machine word, so a candidate crash beside an in-range trace
    # -- or at a different phase, or under another operation -- stays
    # reportable.
    runtime_crash = {
        "status": "error",
        "phase": "runtime",
        "exception": {"category": "runtime", "type": "RuntimeError"},
    }
    lshift_recipe = {
        "template": "binary_operator",
        "inputs": {},
        "parameters": {"operation": "lshift_", "input_type": "int"},
    }
    for reference_trace in (
        [-1180591620717411303424],
        [4611686018427387904, 1180591620717411303424],
    ):
        difference = compare_outcomes(ok(reference_trace), runtime_crash)
        assert is_known_family_failure(
            lshift_recipe,
            difference.to_dict(),
            ok(reference_trace),
            runtime_crash,
            families,
        )
    difference = compare_outcomes(ok([96]), runtime_crash)
    assert not is_known_family_failure(
        lshift_recipe, difference.to_dict(), ok([96]), runtime_crash, families
    )
    wiring_crash = dict(runtime_crash, phase="wiring")
    wide = ok([1180591620717411303424])
    difference = compare_outcomes(wide, wiring_crash)
    assert not is_known_family_failure(
        lshift_recipe, difference.to_dict(), wide, wiring_crash, families
    )
    rshift_recipe = dict(lshift_recipe)
    rshift_recipe["parameters"] = {"operation": "rshift_", "input_type": "int"}
    difference = compare_outcomes(wide, runtime_crash)
    assert not is_known_family_failure(
        rshift_recipe, difference.to_dict(), wide, runtime_crash, families
    )


def test_mesh_empty_initial_fingerprint_is_pinned_and_suppressed(monkeypatch):
    # 3. mesh_key_set minimized to one initial empty map: released hgraph
    # ticks an empty map, hg_cpp emits no tick (no-change ruling). The
    # committed fingerprint must equal the one computed from the real
    # comparator outcome so stale reports can never re-file it.
    from tools.parity.known import load_known_divergences

    fingerprints, _families = load_known_divergences()
    recipe = Recipe.load(CORPUS / "mesh-empty-initial-no-tick.json")
    reference = {"status": "ok", "trace": [{"$map": []}]}
    candidate = {"status": "ok", "trace": None}
    difference = compare_outcomes(reference, candidate)
    failure = {
        "minimized_recipe": recipe.to_dict(),
        "difference": difference.to_dict(),
        "reference": reference,
        "candidate": candidate,
        "reduction": {"attempts": 0, "accepted": 0},
    }
    fingerprint = failure_fingerprint(failure)
    assert fingerprint == (
        "7834fe8ecb1c87ca79cd6ef4229a20376622857e8b1b7b56b6a76d02e4613182"
    )
    assert fingerprint in fingerprints

    calls = []
    monkeypatch.setattr(
        "tools.parity.issues._existing_issues", lambda _repo: []
    )

    def fake_gh(arguments, *, repo, capture=False):
        calls.append(arguments)
        return SimpleNamespace(stdout="")

    monkeypatch.setattr("tools.parity.issues._gh", fake_gh)
    actions = publish_failures([failure], repo="hhenson/hgraph", publish=True)
    assert actions == [
        {"action": "known-divergence", "fingerprint": fingerprint}
    ]
    assert not any(arguments[:2] == ["issue", "create"] for arguments in calls)


def test_issue_175_rfc_14_timing_fingerprint_is_pinned():
    from tools.parity.known import load_known_divergences

    fingerprints, _families = load_known_divergences()
    recipe = Recipe.load(
        CORPUS / "issue-175-map-response-delivery-vs-new-key.json"
    )
    mapped = lambda entries: {"$map": entries}
    reference = {
        "status": "ok",
        "trace": [
            mapped([]),
            None,
            mapped([["k1", 8]]),
            None,
            mapped([["k2", -2]]),
        ],
    }
    candidate = {
        "status": "ok",
        "trace": [
            mapped([]),
            mapped([["k1", 8]]),
            mapped([]),
            mapped([["k2", -2]]),
        ],
    }
    difference = compare_outcomes(reference, candidate)
    failure = {
        "minimized_recipe": recipe.to_dict(),
        "difference": difference.to_dict(),
        "reference": reference,
        "candidate": candidate,
    }
    fingerprint = failure_fingerprint(failure)
    assert fingerprint == (
        "70b8f025dfa3f8d634861689a9bdf0ca1ec3c46b0dccb6d8153d340f57e66fa1"
    )
    assert fingerprint in fingerprints


def test_generated_key_set_recipes_avoid_ruled_no_tick_space():
    # The generator stays out of the ruled no-change space: dedup_size is
    # always true, the initial map is never empty, and no delta nets to no
    # entries (mesh_key_set inherits the same inputs).
    pytest.importorskip("hypothesis")
    from tools.parity.generate import generate_recipes

    recipes = generate_recipes(480, seed=29)
    keyed = [
        r
        for r in recipes
        if r.template in ("tsd_key_set_pipeline", "mesh_key_set")
    ]
    assert keyed, "expected generated key-set recipes"
    for recipe in keyed:
        if recipe.template == "tsd_key_set_pipeline":
            assert recipe.parameters["dedup_size"] is True
        values = recipe.inputs["values"]
        assert values[0]["$map"], "initial map must be non-empty"
        for tick in values:
            if tick is not None:
                assert tick["$map"], "no delta may net to no entries"


def test_empty_family_parameter_map_matches_the_whole_template():
    from tools.parity.known import (
        is_known_family_failure,
        matches_known_family,
    )

    families = [
        {
            "family": "whole-template",
            "template": "service_adaptor_roundtrip",
            "parameters_not_equal": {},
        }
    ]
    assert matches_known_family(
        {"template": "service_adaptor_roundtrip", "parameters": {"increment": 3}},
        families,
    )
    assert not matches_known_family(
        {"template": "service_subscription", "parameters": {}}, families
    )
    difference = {
        "classification": "value",
        "path": "$.trace[0]",
        "reference": 1,
        "candidate": 2,
    }
    assert not is_known_family_failure(
        {"template": "service_adaptor_roundtrip", "parameters": {}},
        difference,
        {"status": "ok", "trace": [1]},
        {"status": "ok", "trace": [2]},
        [{**families[0], "relation": "not-a-supported-relation"}],
    )


def test_valid_subset_reduce_relation_is_narrowly_bounded():
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
        matches_known_family,
    )

    _fingerprints, families = load_known_divergences()
    recipe = {
        "template": "nested_higher_order",
        "parameters": {
            "inner": "subscription",
            "outer": "map",
            "wrap_switch": False,
            "reduce_output": True,
            "increment": 2,
        },
    }
    ok = lambda trace: {"status": "ok", "trace": trace}

    # The valid-subset semantics apply only where an in-flight service
    # round trip opens an invalid window: subscription startup (the original
    # #95 shape) and a switch_ flip to a request-reply branch. A pure
    # arithmetic pipeline evaluates same-cycle under sampled semantics, so
    # its extra ticks stay reportable — the families are scoped to the
    # service-backed inners, and the relation stays extra-emissions-only.
    subset_families = [
        f for f in families
        if f["family"] in ("mapped-subscription-valid-subset-reduce",
                           "switch-flip-valid-subset-reduce")
    ]
    assert len(subset_families) == 2
    assert matches_known_family(recipe, subset_families)
    assert matches_known_family(
        {
            **recipe,
            "parameters": {**recipe["parameters"], "inner": "request_reply"},
        },
        subset_families,
    )
    assert not matches_known_family(
        {
            **recipe,
            "parameters": {**recipe["parameters"], "inner": "arithmetic"},
        },
        subset_families,
    )
    assert not matches_known_family(
        {
            **recipe,
            "parameters": {**recipe["parameters"], "reduce_output": False},
        },
        subset_families,
    )

    def classify(reference, candidate):
        difference = compare_outcomes(ok(reference), ok(candidate))
        assert difference is not None
        return is_known_family_failure(
            recipe, difference.to_dict(), ok(reference), ok(candidate), families
        )

    assert classify([None, None, 26, 14], [None, 9, 26, 14])
    assert not classify([None, None, 26, 14], [None, 9, 25, 14])
    assert not classify([None, None, 26, 14], [None, None, None, 14])
    assert not classify([None, None, 26, 14], [None, 9, 26])
    # CATCH-UP composition (issues #98/#102/#110/#150): upstream later
    # emits exactly the value the candidate published early; the candidate
    # elides the equal re-tick. The value must match exactly, and a missed
    # emission with nothing published stays reportable.
    assert classify([None, 0], [0, None])
    assert not classify([None, 7], [0, None])
    assert not classify([None, 0], [None, None])
    # The limiting case (issues #174/#176): released hgraph emitted NOTHING
    # for the whole run (a null trace) — the candidate's early emission is
    # still the ruled extra. A null CANDIDATE trace stays reportable.
    assert classify(None, [0])
    assert not classify([0], None)


def test_switch_flip_valid_subset_relation_is_windowed():
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
    )

    _fingerprints, families = load_known_divergences()
    ok = lambda trace: {"status": "ok", "trace": trace}
    # The issue #99 shape: beta at t0, flip to the request-reply alpha at
    # t1, response lands at t3.
    recipe = {
        "template": "nested_higher_order",
        "inputs": {
            "selector": ["beta", "alpha", None, None],
            "values": [{"k1": -1}, None, None, None],
        },
        "parameters": {
            "inner": "request_reply",
            "outer": "map",
            "wrap_switch": False,
            "reduce_output": True,
            "increment": -5,
        },
    }

    def classify(reference, candidate, with_recipe=None):
        difference = compare_outcomes(ok(reference), ok(candidate))
        assert difference is not None
        return is_known_family_failure(
            with_recipe or recipe, difference.to_dict(), ok(reference),
            ok(candidate), families,
        )

    # The flip-cycle valid-subset emission is inside the window.
    assert classify([3, None, None, -6], [3, 0, None, -6])
    # An extra tick AFTER the pipeline settled (no input tick since the
    # last agreeing reference emission) is NOT covered (PR #165 review).
    assert not classify([3, None, None, -6, None], [3, 0, None, -6, 99])
    # Payload mismatches and missing emissions stay reportable everywhere.
    assert not classify([3, None, None, -6], [3, 0, None, -7])
    assert not classify([3, None, None, -6], [3, None, None, None])
    # CATCH-UP composition: upstream's later emission of exactly the
    # candidate's in-window early value is the elided equal re-tick;
    # a different later value stays reportable.
    assert classify([None, 0], [0, None])
    assert not classify([None, 7], [0, None])

    # A spurious tick with the selector PARKED on the arithmetic branch —
    # the t0 emission closes the only window, so nothing later is covered.
    parked = {
        **recipe,
        "inputs": {
            "selector": ["beta", None, None, None],
            "values": [{"k1": -1}, None, None, None],
        },
    }
    assert not classify([3, None, None, None], [3, None, None, 99],
                        with_recipe=parked)


def test_switch_flip_map_removal_relation_is_narrowly_bounded():
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
        matches_known_family,
    )

    _fingerprints, families = load_known_divergences()
    removal_families = [
        family
        for family in families
        if family["family"] == "request-reply-switch-map-removal"
    ]
    assert len(removal_families) == 1
    recipe = {
        "template": "nested_higher_order",
        "inputs": {
            "selector": ["beta", "alpha", None, None],
            "values": [{"k1": 1, "k2": 2}, None, None, None],
        },
        "parameters": {
            "inner": "request_reply",
            "outer": "map",
            "wrap_switch": False,
            "reduce_output": False,
            "increment": 3,
        },
    }
    assert matches_known_family(recipe, removal_families)
    assert not matches_known_family(
        {
            **recipe,
            "parameters": {**recipe["parameters"], "reduce_output": True},
        },
        removal_families,
    )

    mapped = lambda entries: {"$map": entries}
    removed = lambda key: [key, {"$remove": True}]
    initial = mapped([["k1", -1], ["k2", 1]])
    response = mapped([["k1", 4], ["k2", 5]])
    reference = [initial, mapped([]), None, response]
    candidate = [
        initial,
        mapped([removed("k1"), removed("k2")]),
        None,
        response,
    ]
    ok = lambda trace: {"status": "ok", "trace": trace}

    def classify(ref, cand, with_recipe=None):
        difference = compare_outcomes(ok(ref), ok(cand))
        assert difference is not None
        return is_known_family_failure(
            with_recipe or recipe,
            difference.to_dict(),
            ok(ref),
            ok(cand),
            removal_families,
        )

    assert classify(reference, candidate)
    earlier_candidate = [initial, candidate[1], response]
    assert classify(reference, earlier_candidate)
    # Only the single silent feedback cycle immediately after the flip may be
    # removed; multiple-cycle shifts and altered earlier responses are defects.
    assert not classify(
        [initial, mapped([]), None, None, response],
        earlier_candidate,
    )
    assert not classify(
        reference,
        [initial, candidate[1], mapped([["k1", 4], ["k2", 6]])],
    )
    assert not classify(
        [initial, mapped([]), mapped([]), response],
        earlier_candidate,
    )
    # The removal must cover exactly every output live before the flip.
    assert not classify(
        reference,
        [initial, mapped([removed("k1")]), None, response],
    )
    # Non-removal payloads and a changed eventual response remain defects.
    assert not classify(
        reference,
        [initial, mapped([["k1", 99], removed("k2")]), None, response],
    )
    assert not classify(
        reference,
        [initial, candidate[1], None, mapped([["k1", 4], ["k2", 6]])],
    )
    # The released-hgraph side must be its canonical empty-map delta.
    assert not classify(
        [initial, None, None, response],
        candidate,
    )
    # The same removal one cycle before the beta-to-alpha flip is unrelated.
    delayed_flip = {
        **recipe,
        "inputs": {
            "selector": ["beta", None, "alpha", None],
            "values": recipe["inputs"]["values"],
        },
    }
    assert not classify(reference, candidate, with_recipe=delayed_flip)
    # Selecting alpha initially is startup, not a branch flip.
    initial_alpha = {
        **recipe,
        "inputs": {
            "selector": [None, "alpha", None, None],
            "values": recipe["inputs"]["values"],
        },
    }
    assert not classify(reference, candidate, with_recipe=initial_alpha)


def test_request_reply_one_cycle_earlier_relation_is_exact():
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
        matches_known_family,
    )

    _fingerprints, families = load_known_divergences()
    timing_families = [
        family
        for family in families
        if family["family"] == "self-coupled-request-reply-one-cycle-earlier"
    ]
    assert len(timing_families) == 1
    recipe = {
        "template": "service_request_reply",
        "inputs": {"value": [5, 7, None, 2]},
        "parameters": {"increment": 3, "path": "requests"},
    }
    assert matches_known_family(recipe, timing_families)
    ok = lambda trace: {"status": "ok", "trace": trace}

    def classify(reference, candidate):
        difference = compare_outcomes(ok(reference), ok(candidate))
        assert difference is not None
        return is_known_family_failure(
            recipe,
            difference.to_dict(),
            ok(reference),
            ok(candidate),
            timing_families,
        )

    reference = [None, None, 8, 10, None, 5]
    candidate = [None, 8, 10, None, 5]
    assert classify(reference, candidate)
    # Payload changes, interior-cycle removal, and multiple-cycle advances are
    # not the RFC 0014 timing difference.
    assert not classify(reference, [None, 8, 11, None, 5])
    assert not classify(reference, [None, 8, 10, 5, None])
    assert not classify(reference, [8, 10, None, 5])
    assert not classify(
        [None, None, 8, None, 10, None, 5],
        [None, None, 8, 10, None, 5],
    )
    # A trace without a response is not accepted merely because it is shorter.
    assert not classify([None, None], [None])


def test_nested_request_reply_one_cycle_earlier_preserves_structural_prefix():
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
        matches_known_family,
    )

    _fingerprints, families = load_known_divergences()
    timing_family_name = "nested-mapped-request-reply-one-cycle-earlier"
    timing_families = [
        family
        for family in families
        if family["family"] == timing_family_name
    ]
    assert len(timing_families) == 1
    recipe = {
        "template": "nested_higher_order",
        "inputs": {
            "selector": ["alpha"],
            "values": [{"k1": 8}],
        },
        "parameters": {
            "increment": 0,
            "inner": "request_reply",
            "outer": "map",
            "reduce_output": False,
            "wrap_switch": False,
        },
    }
    assert matches_known_family(recipe, timing_families)
    for name, value in (
        ("inner", "arithmetic"),
        ("outer", "mesh"),
        ("reduce_output", True),
        ("wrap_switch", True),
    ):
        assert not matches_known_family(
            {
                **recipe,
                "parameters": {**recipe["parameters"], name: value},
            },
            timing_families,
        )

    mapped = lambda entries: {"$map": entries}
    empty = mapped([])
    first = mapped([["k1", 8]])
    second = mapped([["k2", -2]])
    ok = lambda trace: {"status": "ok", "trace": trace}

    def classify(reference, candidate, *, with_recipe=recipe):
        difference = compare_outcomes(ok(reference), ok(candidate))
        assert difference is not None
        return is_known_family_failure(
            with_recipe,
            difference.to_dict(),
            ok(reference),
            ok(candidate),
            timing_families,
        )

    # Issue #274: reduction removed the later outer-key collision, leaving
    # exactly RFC 0014's one-cycle response advance after a stable map prefix.
    assert classify([empty, None, first], [empty, first])
    beta_prefix = {
        **recipe,
        "inputs": {
            **recipe["inputs"],
            "selector": ["beta", "alpha"],
            "values": [{"k1": 8}, None],
        },
    }
    beta_value = mapped([["k1", 16]])
    assert classify(
        [beta_value, empty, None, first],
        [beta_value, empty, first],
        with_recipe=beta_prefix,
    )
    # Payload changes, prefix loss, multiple removed cycles, and trailing
    # silence removal remain reportable.
    assert not classify(
        [empty, None, first],
        [empty, mapped([["k1", 9]])],
    )
    assert not classify([empty, None, first], [first])
    assert not classify([empty, None, None, first], [empty, first])
    assert not classify([empty, first, None], [empty, first])
    assert not classify(
        [empty, first, None, second],
        [empty, first, second],
    )
    assert not classify([empty, None, empty], [empty, empty])
    beta_only = {
        **recipe,
        "inputs": {**recipe["inputs"], "selector": ["beta"]},
    }
    assert matches_known_family(beta_only, timing_families)
    assert not classify(
        [empty, None, first],
        [empty, first],
        with_recipe=beta_only,
    )
    beta_at_removal = {
        **recipe,
        "inputs": {**recipe["inputs"], "selector": ["alpha", "beta"]},
    }
    assert not classify(
        [empty, None, first],
        [empty, first],
        with_recipe=beta_at_removal,
    )
    # The complete issue-175 collision also changes the map delta at the next
    # outer-key event, so its existing exact fingerprint remains necessary.
    assert not classify(
        [empty, None, first, None, second],
        [empty, first, empty, second],
    )


def test_nested_no_change_retick_family_is_elision_only():
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
    )

    _fingerprints, families = load_known_divergences()
    # Bound THIS family's relation in isolation — on a reduce_output
    # pipeline the widened mapped-valid-subset-reduce family separately
    # admits extra candidate emissions.
    elision_families = [
        f for f in families if f["family"] == "nested-no-change-retick"
    ]
    assert elision_families
    ok = lambda trace: {"status": "ok", "trace": trace}
    recipe = {
        "template": "nested_higher_order",
        "parameters": {
            "inner": "arithmetic",
            "outer": "map",
            "wrap_switch": True,
            "reduce_output": True,
            "increment": -2,
        },
    }

    def classify(reference, candidate):
        difference = compare_outcomes(ok(reference), ok(candidate))
        assert difference is not None
        return is_known_family_failure(
            recipe, difference.to_dict(), ok(reference), ok(candidate),
            elision_families,
        )

    # The off-branch len_*0 re-emits an equal 0 upstream; hg_cpp elides it.
    assert classify([0, 0], [0, None])
    # A FIRST emission the candidate missed is NOT elision.
    assert not classify([None, 0], [None, None])
    # An extra candidate tick is NOT elision.
    assert not classify([None, None], [None, 0])
    # A changed value is NOT elision.
    assert not classify([0, 0], [0, 1])


def test_generated_subscription_recipes_include_resubscriptions():
    # Re-subscribing a previously computed symbol is part of the parity
    # contract and must remain in randomized discovery.
    pytest.importorskip("hypothesis")
    from tools.parity.generate import generate_recipes

    subs = generate_recipes(
        240,
        seed=29,
        templates=("service_subscription",),
    )
    assert any(
        len(symbols := [s for s in recipe.inputs["symbol"] if s is not None])
        != len(set(symbols))
        for recipe in subs
    )


def test_coverage_reports_operator_frontier_and_semantic_pairs():
    recipe = _scalar_recipe()
    report = coverage_report(
        [recipe], operator_inventory=("add_", "uncovered_operator")
    )
    assert "uncovered_operator" in report["missing_operators"]
    assert "template:scalar_expression" in recipe_features(recipe)
    assert report["pair_counts"]


def test_wheel_fingerprint_excludes_parity_tooling(tmp_path):
    (tmp_path / "python" / "hgraph").mkdir(parents=True)
    (tmp_path / "src").mkdir()
    (tmp_path / "tools" / "parity").mkdir(parents=True)
    (tmp_path / "CMakeLists.txt").write_text("project(test)\n")
    (tmp_path / "pyproject.toml").write_text("[project]\nname='test'\n")
    (tmp_path / "src" / "runtime.cpp").write_text("int runtime;\n")
    before = hgraph_source_fingerprint(tmp_path, python_version="3.12")
    (tmp_path / "tools" / "parity" / "recipe.json").write_text(
        json.dumps({"changed": True})
    )
    after = hgraph_source_fingerprint(tmp_path, python_version="3.12")
    assert before == after


def test_generator_covers_the_2026_07_compat_issue_classes():
    # The nightly generator must keep producing recipes in the spaces where
    # the 2026-07 compatibility issues lived: temporal accessors (#82),
    # collection sizes (#81), lifecycle signature spellings (#79), the
    # recorded-frame surface and configured names (PR #92 and #417), and
    # postponed annotations (#83).
    from hypothesis import HealthCheck, Phase, find, settings

    from tools.parity.generate import (
        generate_recipes,
        recipe_payload_strategy,
    )

    required_templates = {
        "temporal_expression",
        "collection_size",
        "lifecycle_state",
        "data_frame_recording",
        "nested_higher_order",
    }
    generated_templates = {
        recipe.template
        for template in required_templates
        for recipe in generate_recipes(
            1, seed=29, templates=(template,)
        )
    }
    assert generated_templates == required_templates

    # Derandomized: a randomly seeded find could spend its budget without
    # meeting the predicate and fail an unchanged generator (#2105).
    reachability = settings(
        database=None,
        deadline=None,
        derandomize=True,
        max_examples=2_000,
        phases=(Phase.generate,),
        suppress_health_check=(HealthCheck.too_slow,),
    )

    postponed = find(
        recipe_payload_strategy(
            min_ticks=8,
            max_ticks=32,
            templates=("scalar_expression",),
        ),
        lambda payload: payload["parameters"].get(
            "postponed_annotations", False
        ),
        settings=reachability,
    )
    assert postponed["parameters"]["postponed_annotations"]

    configured_frame = find(
        recipe_payload_strategy(
            min_ticks=8,
            max_ticks=32,
            templates=("data_frame_recording",),
        ),
        lambda payload: payload["parameters"].get("column_names") == "configured",
        settings=reachability,
    )
    assert "configuration:custom-table-column-names" in configured_frame["features"]


def test_coverage_corpus_recipes_execute_on_the_candidate():
    from tools.parity.runner import run_recipe

    try:
        import hgraph_persistence  # noqa: F401
        durable = True
    except ModuleNotFoundError:
        durable = False
    for name in (
        "coverage-scalar-operator-arguments",
        "regression-integer-pow-result-type",
        "coverage-temporal-accessors",
        "coverage-collection-sizes",
        "coverage-lifecycle-spellings",
        "coverage-frame-recording",
        "coverage-frame-recording-custom-columns",
        "coverage-postponed-annotations",
        "coverage-nested-adaptor-pipeline",
        "coverage-nested-outer-switch",
        # One recipe per operator-family template (the 2026-09 frontier), so a
        # template that stops wiring on the candidate fails here, not only in
        # the nightly differential campaign.
        "coverage-unary-sign-int",
        "coverage-binary-divmod-int",
        "coverage-string-match-groups",
        "coverage-stream-to-window-sum",
        "coverage-flow-route-by-index",
        "coverage-set-union-three",
        "coverage-tsd-uncollapse-keys",
        "coverage-tsl-index-of",
        "coverage-temporal-explode",
        "coverage-table-round-trip-tsb",
        "coverage-json-round-trip",
        "coverage-data-frame-from",
        "coverage-compound-scalar-setattr",
        "coverage-sink-print-stdout",
    ):
        if name.startswith("coverage-frame-recording") and not durable:
            # Durable recording is hgraph-persistence's (RFC 0025); the wheel
            # CI legs install it and execute these recipes.
            continue
        raw = json.loads(
            (CORPUS / f"{name}.json").read_text(encoding="utf-8"))
        result = run_recipe(raw)
        assert result["status"] == "ok", (name, result)
    if not durable:
        return
    # The recorded-frame surface reports column timezone presentation: the
    # naive-UTC user boundary must hold (a tz-aware column is a trace diff).
    raw = json.loads(
        (CORPUS / "coverage-frame-recording.json").read_text(encoding="utf-8"))
    frame = dict(run_recipe(raw)["trace"]["$map"])["frame"]
    columns = dict(frame["$map"])["columns"]
    assert all(dict(column["$map"])["tz"] is None for column in columns)

    raw = json.loads(
        (CORPUS / "coverage-frame-recording-custom-columns.json").read_text(
            encoding="utf-8"
        )
    )
    frame = dict(run_recipe(raw)["trace"]["$map"])["frame"]
    columns = dict(frame["$map"])["columns"]
    assert [dict(column["$map"])["name"] for column in columns] == [
        "event_time", "observed_at", "value",
    ]


def test_no_change_elision_relation_bounds_the_ruled_deviation():
    from tools.parity.known import (
        is_known_family_failure,
        load_known_divergences,
    )

    _fingerprints, families = load_known_divergences()
    ok = lambda trace: {"status": "ok", "trace": trace}
    recipe = {
        "template": "collection_size",
        "inputs": {"ts": [None]},
        "parameters": {"shape": "tss", "operation": "len"},
    }

    def classify(reference, candidate):
        difference = compare_outcomes(ok(reference), ok(candidate))
        assert difference is not None
        return is_known_family_failure(
            recipe, difference.to_dict(), ok(reference), ok(candidate),
            families)

    # The ruled shape: upstream re-ticks the unchanged size, hg_cpp elides.
    assert classify([2, 2, 3], [2, None, 3])
    # A changed value is NOT elidable.
    assert not classify([2, 3, 3], [2, None, 3])
    assert not classify([2, 2, 3], [2, None, 4])
    # An extra candidate tick is reportable.
    assert not classify([2, None, 3], [2, 2, 3])
    # A first-tick difference is reportable (nothing emitted yet).
    assert not classify([2, 3], [None, 3])
    # Length differences remain reportable.
    difference = compare_outcomes(ok([2, 2]), ok([2]))
    assert not is_known_family_failure(
        recipe, difference.to_dict(), ok([2, 2]), ok([2]), families)


def test_binary_operator_validates_the_tss_ticks_it_wires():
    # ``input_type: tss_int`` wires TSS[int]: the ticks are set deltas over
    # integers. Skipping the check let an integer or a string tick pass
    # validation and fail later in decode/wiring, where the harness reports a
    # runtime *difference* instead of rejecting the recipe at the boundary.
    def binary(lhs, rhs=None):
        return Recipe.from_dict({
            "schema_version": 1,
            "id": "generated-tss-binary-check",
            "description": "validator check",
            "template": "binary_operator",
            "inputs": {"lhs": lhs, "rhs": rhs if rhs is not None else lhs},
            "parameters": {"operation": "bit_and", "input_type": "tss_int"},
        })

    delta = {"$set_delta": {"added": [1, 2], "removed": []}}
    validate_recipe(binary([delta, None]))

    # Each recipe is BUILT outside its raises block. Recipe.from_dict raises
    # RecipeError too, so constructing inside the block would let the test pass
    # on the construction failing rather than on the validator rejecting.
    not_a_set_delta = binary([1, 2])
    with pytest.raises(RecipeError, match="must be a .set_delta or null"):
        validate_recipe(not_a_set_delta)

    rhs_not_a_set_delta = binary([delta], ["a"])
    with pytest.raises(RecipeError, match="must be a .set_delta or null"):
        validate_recipe(rhs_not_a_set_delta)

    str_element = binary([{"$set_delta": {"added": ["a"], "removed": []}}])
    with pytest.raises(RecipeError, match="elements must be int"):
        validate_recipe(str_element)

    float_element = binary(
        [delta], [{"$set_delta": {"added": [], "removed": [1.5]}}]
    )
    with pytest.raises(RecipeError, match="elements must be int"):
        validate_recipe(float_element)

    # The set family checks its own declared element type the same way.
    declared_str_elements = Recipe.from_dict({
        "schema_version": 1,
        "id": "generated-tss-set-check",
        "description": "validator check",
        "template": "set_operator",
        "inputs": {"a": [delta], "b": [delta]},
        "parameters": {"operation": "union", "element_type": "str"},
    })
    with pytest.raises(RecipeError, match="elements must be str"):
        validate_recipe(declared_str_elements)


def test_sink_stdout_capture_keeps_user_output_and_drops_the_preamble():
    # Released hgraph writes its framework lifecycle records to stdout with a
    # wall-clock stamp no two runs share. Dropping every timestamped line also
    # dropped the reference's own ``log_`` records and any ``print_`` output
    # whose label began with such a stamp, so a real difference could collapse
    # into two identical empty traces.
    from tools.parity.catalog import _sink_user_output

    captured = "\n".join((
        "2026-09-09 07:59:58,749 [hgraph][DEBUG] Wiring graph: eval_node_graph()",
        "2026-09-09 07:59:58,750 [hgraph][DEBUG] Graph wiring completed",
        "2026-09-09 07:59:58,761 [hgraph.eval_node_graph.parity_graph][INFO]"
        " [1970-01-01 00:00:00.000001] v=1",
        "v=1",
        "2026-09-09 07:59:58,761 [hgraph][DEBUG] Finished running graph",
    ))
    assert _sink_user_output(captured) == [
        "<wall-clock> [hgraph.eval_node_graph.parity_graph][INFO]"
        " [1970-01-01 00:00:00.000001] v=1",
        "v=1",
    ]
    # A label that merely starts with a timestamp is user output, not a
    # logging record, and survives verbatim.
    assert _sink_user_output("2026-09-09 07:59:58,749 label=1") == [
        "2026-09-09 07:59:58,749 label=1"
    ]
    # A framework record at another level is not silently discarded.
    warning = "2026-09-09 07:59:58,749 [hgraph][WARNING] something happened"
    assert _sink_user_output(warning) == [
        "<wall-clock> [hgraph][WARNING] something happened"
    ]
    assert _sink_user_output("") == []


def test_new_template_validators_reject_malformed_recipes():
    def rejects(raw, match):
        with pytest.raises(RecipeError, match=match):
            validate_recipe(Recipe.from_dict({
                "schema_version": 1,
                "id": "generated-validator-check",
                "description": "validator check",
                **raw,
            }))

    rejects(
        {
            "template": "temporal_expression",
            "inputs": {"lhs": [None]},
            "parameters": {
                "input_type": "date", "target": "input", "accessor": "hour",
            },
        },
        "accessor",
    )
    # Malformed temporal tick encodings reject at the trusted boundary
    # (PR #93 review): never deferred to a runtime decode failure.
    rejects(
        {
            "template": "temporal_expression",
            "inputs": {"lhs": [{"$date": 123}]},
            "parameters": {
                "input_type": "date", "target": "input", "accessor": "year",
            },
        },
        "iso-string",
    )
    rejects(
        {
            "template": "temporal_expression",
            "inputs": {"lhs": [{"$datetime": "2026-07-27T12:00:00+02:00"}]},
            "parameters": {
                "input_type": "datetime", "target": "input", "accessor": "hour",
            },
        },
        "must be naive",
    )
    rejects(
        {
            "template": "temporal_expression",
            "inputs": {"lhs": [{"$date": "not-a-date"}]},
            "parameters": {
                "input_type": "date", "target": "input", "accessor": "year",
            },
        },
        "not a valid ISO",
    )
    rejects(
        {
            "template": "temporal_expression",
            "inputs": {"lhs": [{"$datetime": "2026-07-27T12:00:00"}]},
            "parameters": {
                "input_type": "date", "target": "input", "accessor": "year",
            },
        },
        "ticks must be",
    )
    rejects(
        {
            "template": "collection_size",
            "inputs": {"a": [1], "b": [2]},
            "parameters": {"shape": "tsl", "operation": "contains"},
        },
        "tsl covers len only",
    )
    rejects(
        {
            "template": "collection_size",
            "inputs": {"ts": ["abc"]},
            "parameters": {
                "shape": "str",
                "operation": "len",
                "normalize_output": "yes",
            },
        },
        "normalize_output must be a boolean",
    )
    rejects(
        {
            "template": "lifecycle_state",
            "inputs": {"value": [1]},
            "parameters": {"start_spelling": "banana"},
        },
        "start_spelling",
    )
    rejects(
        {
            "template": "lifecycle_state",
            "inputs": {"value": [1]},
            "parameters": {
                "start_spelling": "default",
                "state_access": "sequence",
            },
        },
        "state_access",
    )
    rejects(
        {
            "template": "data_frame_recording",
            "inputs": {"ts": [1]},
            "parameters": {"as_of_offset": 0},
        },
        "as_of_offset",
    )
    rejects(
        {
            "template": "data_frame_recording",
            "inputs": {"ts": [1]},
            "parameters": {"column_names": "custom"},
        },
        "column_names",
    )
    rejects(
        {
            "template": "nested_higher_order",
            "inputs": {"values": [{"k1": 1}], "selector": ["alpha"]},
            "parameters": {"inner": "adaptor", "outer": "map",
                           "wrap_switch": False, "reduce_output": False},
        },
        "adaptor inner requires reduce_output",
    )
    rejects(
        {
            "template": "nested_higher_order",
            "inputs": {"values": [{"k1": 1}], "selector": ["alpha"]},
            "parameters": {
                "inner": "arithmetic",
                "outer": "map",
                "wrap_switch": False,
                "reduce_output": False,
                "normalize_output": True,
            },
        },
        "normalize_output requires reduce_output",
    )
    rejects(
        {
            "template": "nested_higher_order",
            "inputs": {"values": [{"k1": 1}, {"k1": {"$remove": True}}, {"k1": 2}],
                       "selector": ["alpha", None, None]},
            "parameters": {"inner": "subscription", "outer": "map",
                           "wrap_switch": False, "reduce_output": True},
        },
        "must not re-add removed keys",
    )


def test_generated_projecting_recipes_draw_every_reference_source():
    pytest.importorskip("hypothesis")
    from tools.parity.catalog import REFERENCE_SOURCES, REFERENCE_SOURCE_TEMPLATES
    from tools.parity.generate import generate_recipes

    recipes = generate_recipes(
        200, seed=43,
        templates=("feedback_accumulate", "switch_arithmetic", "context_switch"),
    )
    assert {recipe.parameters["reference_source"] for recipe in recipes} == set(REFERENCE_SOURCES)
    for recipe in recipes:
        source = recipe.parameters["reference_source"]
        assert f"reference-source:{source}" in recipe.features
        assert recipe.template in REFERENCE_SOURCE_TEMPLATES
    # A template with a closed parameter set draws none.
    closed = generate_recipes(4, seed=43, templates=("polymorphic_tsd_key",))
    assert all("reference_source" not in recipe.parameters for recipe in closed)


def test_reference_source_parameter_is_validated():
    import json
    from tools.parity.catalog import validate_recipe
    from tools.parity.model import Recipe, RecipeError

    base = json.loads((CORPUS / "feedback-accumulate-sparse.json").read_text())
    for source in ("tsl_projection", "tsd_getitem", "map_element", "switch_branch", "if_true"):
        raw = {**base, "id": f"probe-{source}", "parameters": {**base["parameters"], "reference_source": source}}
        validate_recipe(Recipe.from_dict(raw))
    raw = {**base, "id": "probe-bogus", "parameters": {**base["parameters"], "reference_source": "bogus"}}
    with pytest.raises(RecipeError, match="reference_source must be one of"):
        validate_recipe(Recipe.from_dict(raw))
    # An explicit null is not an omission: the executor would read it back.
    raw = {**base, "id": "probe-null", "parameters": {**base["parameters"], "reference_source": None}}
    with pytest.raises(RecipeError, match="reference_source must be one of"):
        validate_recipe(Recipe.from_dict(raw))
    closed = json.loads((CORPUS / "regression-value-consumer-reference.json").read_text())
    raw = {**closed, "id": "probe-closed", "parameters": {**closed["parameters"], "reference_source": "if_true"}}
    with pytest.raises(RecipeError, match="does not take a reference_source"):
        validate_recipe(Recipe.from_dict(raw))


def test_parity_matrix_states_the_number_of_accepted_deviations_it_lists():
    """The matrix opens by counting its own accepted deviations.

    That count is easy to get wrong and impossible to notice: two branches that
    each remove one row and each decrement the count agree textually, so the
    merge is clean and the total is silently one too high. Deriving it here
    turns that into a failure instead of a wrong document.
    """
    import re
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[2]
    text = (
        repo_root
        / "docs"
        / "source"
        / "developer_guide"
        / "parity_matrix.rst"
    ).read_text()

    pinned_section = text[
        text.index("Pinned by a corpus recipe, bounded by a family or a"):
        text.index("Recorded but outside the corpus")
    ]
    # The first ``* -`` of a list-table is its header row, not an entry.
    pinned = [
        line for line in pinned_section.splitlines() if line.startswith("   * - ")
    ][1:]

    outside_section = text[
        text.index("Recorded but outside the corpus"):
        text.index("Operator catalogue")
    ]
    outside = re.findall(r"^- \*\*", outside_section, re.M)

    words = {
        "ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13,
        "fourteen": 14, "fifteen": 15, "sixteen": 16, "seventeen": 17,
        "eighteen": 18, "nineteen": 19, "twenty": 20, "twenty-one": 21,
        "twenty-two": 22, "twenty-three": 23, "twenty-four": 24,
        "twenty-five": 25, "twenty-six": 26, "twenty-seven": 27, "twenty-eight": 28,
        "twenty-nine": 29, "thirty": 30, "thirty-one": 31, "thirty-two": 32,
        "thirty-three": 33,
    }
    stated = re.search(r"The ([\w-]+) accepted here are", text)
    assert stated is not None, "the matrix no longer states a count"
    assert stated.group(1) in words, f"unhandled number word {stated.group(1)!r}"

    assert words[stated.group(1)] == len(pinned) + len(outside), (
        f"parity_matrix.rst says {stated.group(1)} accepted deviations but "
        f"lists {len(pinned)} pinned rows + {len(outside)} out-of-corpus "
        f"entries = {len(pinned) + len(outside)}"
    )


def test_setup_drops_extension_wheels_an_earlier_setup_installed(monkeypatch, tmp_path):
    # A stale hgraph-persistence beside a rebuilt core referenced a symbol the
    # new core no longer exported and every data-frame recipe failed to import
    # (2026-09-07): setup uninstalls the first-party extensions it does not
    # supply, and keeps the ones it does.
    import tools.parity.environments as environments

    commands = []
    venv = tmp_path / "envs" / "candidate-test"
    site = venv / "lib" / "python3.14" / "site-packages"
    (site / "hgraph_persistence-0.0.0.dist-info").mkdir(parents=True)
    (site / "hgraph-0.0.0.dist-info").mkdir()
    python = venv / "bin" / "python"
    python.parent.mkdir()
    try:
        # A venv's bin/python is a symlink to the base interpreter; the scan
        # must look in the venv, never in the resolved base installation.
        python.symlink_to(sys.executable)
    except OSError:
        python.write_bytes(b"")
    core_wheel = tmp_path / "hgraph-0.0.0-cp312-abi3-test.whl"
    core_wheel.write_bytes(b"core")
    monkeypatch.setattr(environments, "PARITY_ROOT", tmp_path)
    monkeypatch.setattr(environments, "_environment_key", lambda _interpreter: "test")
    monkeypatch.setattr(environments, "_ensure_venv", lambda _path, _interpreter: python)
    monkeypatch.setattr(environments, "_run", commands.append)
    monkeypatch.setattr(environments, "environment_identity", lambda _interpreter: {})

    environments.ensure_candidate_environment(
        candidate_wheel=core_wheel, build_extensions=False
    )
    assert ["uv", "pip", "uninstall", "--python", str(python), "hgraph-persistence"] in commands

    commands.clear()
    (venv / ".wheel-fingerprint").unlink()
    extra_wheel = tmp_path / "hgraph_persistence-0.0.0-cp312-abi3-test.whl"
    extra_wheel.write_bytes(b"persistence")
    monkeypatch.setattr(
        environments, "_built_extension_wheel",
        lambda *_args: pytest.fail("a supplied extension is never rebuilt"),
    )
    environments.ensure_candidate_environment(
        candidate_wheel=core_wheel, candidate_extra_wheels=(extra_wheel,)
    )
    assert not any(command[:3] == ["uv", "pip", "uninstall"] for command in commands)


def test_coverage_attributes_the_route_to_the_reference_source():
    from tools.parity.catalog import (DEFAULT_REFERENCE_SOURCE, REFERENCE_SOURCE_FEATURES,
                                      REFERENCE_SOURCES)
    from tools.parity.coverage import recipe_features
    from tools.parity.model import Recipe

    projection = set(recipe_features(Recipe.load(CORPUS / "feedback-accumulate-sparse.json")))
    assert set(REFERENCE_SOURCE_FEATURES[DEFAULT_REFERENCE_SOURCE]) <= projection
    via_if = set(recipe_features(Recipe.load(CORPUS / "feedback-accumulate-via-if-true.json")))
    assert set(REFERENCE_SOURCE_FEATURES["if_true"]) <= via_if
    # The TSL projection's tags are the projection's, not the template's.
    assert not {"shape:TSL", "binding:non-peered", "operator:getitem_"} & via_if
    assert "reference-source:if_true" in via_if
    for source in REFERENCE_SOURCES:
        assert "reference:REF" in REFERENCE_SOURCE_FEATURES[source]


def test_projecting_templates_are_the_ones_that_route_through_a_reference():
    import ast
    import inspect
    from tools.parity import catalog

    source = inspect.getsource(catalog)
    lines = source.splitlines()
    routing = set()
    for node in ast.parse(source).body:
        if not isinstance(node, ast.FunctionDef):
            continue
        body = "\n".join(lines[node.lineno - 1:node.end_lineno])
        if "_via_reference(" in body and node.name != "_via_reference":
            routing.add(node.name.lstrip("_"))
    assert routing == set(catalog.PROJECTING_TEMPLATES)
    # No projecting template carries the projection's tags statically.
    for name in catalog.PROJECTING_TEMPLATES:
        spec = catalog.CATALOG[name]
        assert not {"shape:TSL", "binding:non-peered"} & set(spec.features), name
        assert "getitem_" not in spec.operators, name


def test_empty_set_family_accepts_only_the_empty_set_rendering():
    """Issue #810 item 4.4 is an accepted deviation, but its suppression was a
    FINGERPRINT pin -- so it covered the one corpus recipe it was minted from
    and a regenerated recipe hitting the same accepted behaviour was filed as
    a new issue (#863). A family suppresses the behaviour rather than the
    instance; this pins how narrowly it does so.
    """
    from tools.parity.known import load_known_divergences

    _, families = load_known_divergences()
    families = [
        family
        for family in families
        if family.get("family") == "empty-set-renders-as-braces"
    ]
    assert families, "the empty-set family must be registered"

    recipe = {
        "template": "unary_operator",
        "parameters": {"input_type": "tss_int", "operation": "str_"},
    }

    def classify(reference_trace, candidate_trace):
        reference = {"status": "ok", "trace": reference_trace}
        candidate = {"status": "ok", "trace": candidate_trace}
        difference = compare_outcomes(reference, candidate)
        assert difference is not None, "expected a difference to classify"
        return is_known_family_failure(
            recipe, difference.to_dict(), reference, candidate, families
        )

    # The accepted deviation itself, alone and beside matching positions.
    assert classify(["set()"], ["{}"])
    assert classify(["{1}", "set()"], ["{1}", "{}"])

    # A NON-empty set renders identically on both sides, so a difference there
    # is a real one.
    assert not classify(["{1}"], ["{2}"])

    # The neighbouring renderings decided FIX on #810 (issue #819) must stay
    # reportable -- the family must not become a blanket str_ amnesty.
    assert not classify(["True"], ["true"])
    assert not classify(["{'a': 1}"], ["{a: 1}"])
    assert not classify(["3.0"], ["3"])

    # A payload regression sitting beside the accepted rendering is still a
    # regression.
    assert not classify(["set()", "{1}"], ["{}", "{2}"])

    # Extra or missing ticks are not this deviation.
    assert not classify(["set()"], ["{}", "{}"])
    assert not classify(["set()", None], ["{}", "{}"])

    # The reverse direction is not the documented deviation either.
    assert not classify(["{}"], ["set()"])


def _family_named(name):
    from tools.parity.known import load_known_divergences

    _, families = load_known_divergences()
    selected = [family for family in families if family.get("family") == name]
    assert selected, f"the {name} family must be registered"
    return selected


def _classify(recipe, reference, candidate, families):
    difference = compare_outcomes(reference, candidate)
    assert difference is not None, "expected a difference to classify"
    return is_known_family_failure(
        recipe, difference.to_dict(), reference, candidate, families
    )


def _floats(*values):
    from tools.parity.canonical import canonicalize

    return [canonicalize(value) for value in values]


def test_ieee_log_domain_family_admits_only_ieee_answers():
    """Issue #1116: runtime spec OP-10, accepted in parity_matrix.rst but
    pinned by no family."""
    families = _family_named("ieee-log-domain")
    recipe = {
        "template": "unary_operator",
        "parameters": {"input_type": "float", "operation": "ln"},
        "inputs": {"ts": [1.0, 0.0, -1.0]},
    }
    raised = {"status": "error", "phase": "runtime", "exception": {"category": "runtime"}}

    def candidate(*values):
        return {"status": "ok", "trace": _floats(*values)}

    import math

    assert _classify(recipe, raised, candidate(0.0, -math.inf, math.nan), families)
    # A wrong logarithm, a finite answer for zero, or a missing tick is a defect.
    assert not _classify(recipe, raised, candidate(0.5, -math.inf, math.nan), families)
    assert not _classify(recipe, raised, candidate(0.0, 0.0, math.nan), families)
    assert not _classify(recipe, raised, candidate(0.0, -math.inf), families)
    # Only a run-time raise is the documented reference outcome.
    wiring = dict(raised, phase="wiring")
    assert not _classify(recipe, wiring, candidate(0.0, -math.inf, math.nan), families)
    # Every input positive: a reference raise is not this deviation.
    positive = dict(recipe, inputs={"ts": [1.0, 2.0]})
    assert not _classify(
        positive, raised, candidate(0.0, math.log(2.0)), families
    )
    # Another operation is outside the family.
    other = dict(recipe, parameters={"input_type": "float", "operation": "abs_"})
    assert not _classify(other, raised, candidate(0.0, -math.inf, math.nan), families)


def test_n_ary_set_fold_family_admits_only_the_fold():
    """Issues #1428, #1478 and #978: runtime spec OP-7."""
    families = _family_named("n-ary-set-fold")

    def sets(*ticks):
        return [
            None if tick is None else {"$set_delta": {"added": sorted(tick), "removed": []}}
            for tick in ticks
        ]

    tss = {
        "template": "set_operator",
        "parameters": {"element_type": "int", "operation": "intersection"},
        "inputs": {"a": sets({1, 2}), "b": sets({2}), "c": sets({2, 3})},
    }
    rejected = {"status": "error", "phase": "wiring", "exception": {"category": "wiring"}}
    assert _classify(tss, rejected, {"status": "ok", "trace": sets({2})}, families)
    assert not _classify(tss, rejected, {"status": "ok", "trace": sets({2, 3})}, families)
    symmetric = dict(
        tss,
        parameters={"element_type": "int", "operation": "symmetric_difference"},
        inputs={"a": sets({1}), "b": sets({2}), "c": sets({3})},
    )
    assert _classify(symmetric, rejected, {"status": "ok", "trace": sets({1, 2, 3})}, families)
    # Two operands are not a fold, and union always wires in the reference.
    pair = dict(tss, inputs={"a": sets({1, 2}), "b": sets({2})})
    assert not _classify(pair, rejected, {"status": "ok", "trace": sets({2})}, families)
    union = dict(tss, parameters={"element_type": "int", "operation": "union"})
    assert not _classify(union, rejected, {"status": "ok", "trace": sets({1, 2, 3})}, families)

    tsd = {
        "template": "set_operator",
        "parameters": {"element_type": "int", "operation": "symmetric_difference", "shape": "tsd"},
        "inputs": {"a": [{"a": -11}], "b": [{"a": -19}], "c": [{"a": -19}]},
    }
    silent = {"status": "ok", "trace": None}
    assert _classify(tsd, silent, {"status": "ok", "trace": [{"$map": [["a", -19]]}]}, families)
    assert not _classify(tsd, silent, {"status": "ok", "trace": [{"$map": [["a", -11]]}]}, families)
    # OP-6: an operand that never ticks admits no fold, so publishing is a defect.
    unadmitted = dict(tsd, inputs={"a": [None, None], "b": [None, None], "c": [None, {"b": -17}]})
    assert not _classify(
        unadmitted, silent, {"status": "ok", "trace": [None, {"$map": [["b", -17]]}]}, families
    )
    # Codex review on #1625: every admitted cycle is checked, not only the
    # final value -- a transient wrong member corrected later is a defect.
    two_ticks = dict(tss, inputs={"a": sets({1, 2}, None), "b": sets({2}, None), "c": sets({2, 3}, None)})
    assert _classify(two_ticks, rejected, {"status": "ok", "trace": sets({2}, None)}, families)
    corrected = [
        {"$set_delta": {"added": [9], "removed": []}},
        {"$set_delta": {"added": [2], "removed": [9]}},
    ]
    assert not _classify(two_ticks, rejected, {"status": "ok", "trace": corrected}, families)
    # A fold that empties again is still the fold (it published, then removed).
    emptied = dict(
        tsd,
        inputs={"a": [{"x": 1}, {"x": {"$remove": True}}], "b": [{"y": 2}, None], "c": [{"y": 3}, None]},
    )
    assert _classify(
        emptied,
        silent,
        {"status": "ok", "trace": [{"$map": [["x", 1]]}, {"$map": [["x", {"$remove": True}]]}]},
        families,
    )
    # Publishing before the last operand's first tick is a defect too.
    late = dict(tsd, inputs={"a": [{"x": 1}, None], "b": [{"y": 2}, None], "c": [None, {"z": 3}]})
    assert not _classify(
        late,
        silent,
        {"status": "ok", "trace": [{"$map": [["x", 1], ["y", 2]]}, {"$map": [["z", 3]]}]},
        families,
    )


def test_key_set_reader_tick_family_admits_only_empty_set_answers():
    """Issues #1139, #1140, #1160, #1200, #1391, #1393: runtime spec OP-3."""
    families = _family_named("key-set-reader-tick")
    recipe = {
        "template": "tsd_key_set_pipeline",
        "parameters": {"dedup_size": True, "reference_source": "tsd_getitem"},
        "inputs": {"probe": [None], "values": [None]},
    }
    nan = {"$float": "nan"}
    reference = {
        "status": "ok",
        "trace": [
            {
                "$map": [
                    ["average", nan],
                    ["empty", True],
                    ["maximum", 0],
                    ["minimum", 0],
                    ["size", 0],
                    ["total", 0],
                ]
            }
        ],
    }

    def candidate(*entries):
        return {"status": "ok", "trace": [{"$map": [list(entry) for entry in entries]}]}

    # As observed today, and once the aggregates stop answering for an invalid set.
    assert _classify(
        recipe,
        reference,
        candidate(("average", nan), ("empty", True), ("maximum", 0), ("minimum", 0), ("total", 0)),
        families,
    )
    assert _classify(recipe, reference, candidate(("empty", True)), families)
    # A shared field that disagrees, an extra candidate field, or a
    # reference-only field that is not an empty-set answer is a defect.
    assert not _classify(recipe, reference, candidate(("empty", False)), families)
    assert not _classify(
        recipe, reference, candidate(("empty", True), ("contains", False)), families
    )
    wrong = {
        "status": "ok",
        "trace": [{"$map": [["empty", True], ["size", 1]]}],
    }
    assert not _classify(recipe, wrong, candidate(("empty", True)), families)
    # Codex review on #1625: a dictionary that ticked empty has a valid key
    # set, so its missing aggregates are defects even with no key.
    ticked_empty = dict(recipe, inputs={"probe": [None], "values": [{}]})
    assert not _classify(ticked_empty, reference, candidate(("empty", True)), families)
    # Once the dictionary holds a key, the key set really ticked: a missing
    # size is a defect.
    keyed = dict(recipe, inputs={"probe": [None], "values": [{"1": 5}]})
    assert not _classify(keyed, reference, candidate(("empty", True)), families)


def test_unordered_member_text_family_admits_only_a_reordering():
    """Owner ruling 2026-09-24 (#1082, #1083, #1086): a map's text has no
    member order."""
    families = _family_named("unordered-member-text")
    recipe = {"template": "unary_operator", "parameters": {"input_type": "tsd", "operation": "str_"}}

    def classify(reference_trace, candidate_trace):
        return _classify(
            recipe,
            {"status": "ok", "trace": reference_trace},
            {"status": "ok", "trace": candidate_trace},
            families,
        )

    assert classify(["{'a': 2}", "{'b': -19, 'a': -19}"], ["{'a': 2}", "{'a': -19, 'b': -19}"])
    assert classify(["({'b': 1, 'a': 2},)"], ["({'a': 2, 'b': 1},)"])
    assert classify(["{2, 1}"], ["{1, 2}"])
    # A different member or value, an extra member, or a tuple reordering is a defect.
    assert not classify(["{'b': -19, 'a': -19}"], ["{'a': -19, 'b': -18}"])
    assert not classify(["{'b': 1}"], ["{'a': 1, 'b': 1}"])
    assert not classify(["(1, 2)"], ["(2, 1)"])
    # Codex review on #1633: type-strict members and no duplicates.
    assert not classify(["{1}"], ["{True}"])
    assert not classify(["{1, 2}"], ["{2, 1, 1}"])
    assert not classify(["{'a': 1}"], ["{'a': 1.0}"])
    # The set() rendering is the separate empty-set family, not a reordering.
    assert not classify(["set()"], ["{}"])
    # Unparseable renderings stay reportable.
    assert not classify(["{'a': datetime.date(2020, 1, 1)}"], ["{'a': 2020-01-01}"])


def test_unpartition_removes_partition_keys_family_admits_only_the_owned_removal():
    """Owner ruling 2026-09-26 (runtime spec OP-12): removing a partition
    removes the keys it owns; released hgraph keeps them."""
    families = _family_named("unpartition-removes-partition-keys")
    recipe = {
        "template": "tsd_operator",
        "parameters": {"operation": "unpartition"},
        "inputs": {"ts": [
            {"x": {"a": 1}, "y": {"b": 2}},
            {"x": {"a": {"$remove": True}, "c": 3}},
            {"y": {"$remove": True}},
        ]},
    }

    def classify(reference_trace, candidate_trace, source=recipe):
        return _classify(
            source,
            {"status": "ok", "trace": reference_trace},
            {"status": "ok", "trace": candidate_trace},
            families,
        )

    remove = {"$remove": True}
    earlier = [{"$map": [["a", 1], ["b", 2]]}, {"$map": [["a", remove], ["c", 3]]}]
    # coverage-tsd-unpartition: y owned b, so b leaves with y.
    assert classify([*earlier, None], [*earlier, {"$map": [["b", remove]]}])
    # x still owns c: removing c, or anything but y's keys, is a defect.
    assert not classify([*earlier, None], [*earlier, {"$map": [["c", remove]]}])
    assert not classify([*earlier, None], [*earlier, {"$map": [["b", remove], ["c", remove]]}])
    # A difference at a tick that removes no partition is a defect.
    assert not classify([*earlier, None], [earlier[0], {"$map": [["c", 3]]}, {"$map": [["b", remove]]}])
    # Outside unpartition the family does not apply.
    other = dict(recipe, parameters={"operation": "flip"})
    assert not classify([*earlier, None], [*earlier, {"$map": [["b", remove]]}], source=other)
    # A key another partition republished in the same tick stays.
    moved = dict(recipe, inputs={"ts": [
        {"x": {"a": 1}, "y": {"b": 2}},
        {"y": {"$remove": True}, "x": {"b": 5}},
    ]})
    first = {"$map": [["a", 1], ["b", 2]]}
    assert not classify([first, {"$map": [["b", 5]]}], [first, {"$map": [["b", remove]]}], source=moved)
    # Two partitions removed at once: each partition's keys, and no others.
    both = dict(recipe, inputs={"ts": [
        {"x": {"a": 1}, "y": {"b": 2}, "z": {"d": 4}},
        {"x": {"$remove": True}, "y": {"$remove": True}},
    ]})
    start = {"$map": [["a", 1], ["b", 2], ["d", 4]]}
    assert classify([start, None], [start, {"$map": [["b", remove], ["a", remove]]}], source=both)
    assert not classify([start, None], [start, {"$map": [["a", remove]]}], source=both)
    assert not classify([start, None], [start, {"$map": [["a", remove], ["b", remove], ["d", remove]]}], source=both)


def test_first_empty_set_result_family_admits_only_the_validating_tick():
    """Owner ruling 2026-09-24 (#983, #984, #1004, #1008)."""
    families = _family_named("first-empty-set-result")
    recipe = {
        "template": "set_operator",
        "parameters": {"element_type": "int", "operation": "bit_xor", "shape": "tsd"},
        "inputs": {"a": [{"c": -9}, {"c": {"$remove": True}}, {"c": -19}],
                   "b": [{"c": -19}, {"a": -18}, {"c": {"$remove": True}}]},
    }

    def classify(reference_trace, candidate_trace, source=recipe):
        return _classify(
            source,
            {"status": "ok", "trace": reference_trace},
            {"status": "ok", "trace": candidate_trace},
            families,
        )

    later = [{"$map": [["a", -18], ["c", -19]]}, {"$map": [["c", -19]]}]
    assert classify([None, *later], [{"$map": []}, *later])
    assert classify(None, [{"$map": []}, None, None])
    # Not empty, not the first tick, or a later disagreement: a defect.
    assert not classify([None, *later], [{"$map": [["c", -9]]}, *later])
    assert not classify([None, None, None], [None, {"$map": []}, None])
    assert not classify([None, *later], [{"$map": []}, later[0], None])
    # Codex review on #1634: released difference and intersection already
    # publish the empty first result, so they are outside the family.
    for operation in ("difference", "intersection", "bit_and", "sub_"):
        other = dict(recipe, parameters=dict(recipe["parameters"], operation=operation))
        assert not classify([None, *later], [{"$map": []}, *later], source=other)
    # Before every operand of ^ is valid there is no admitted result.
    early = dict(recipe, inputs={"a": [{"c": 1}, None], "b": [None, {"c": 1}]})
    assert not classify([None, None], [{"$map": []}, None], source=early)


@pytest.mark.parametrize("key", ["a", "b", "c"])
@pytest.mark.parametrize("value", [None, 7])
def test_nested_convert_elision_requires_an_identical_key_only_tick(key, value):
    families = _family_named("nested-convert-key-only-no-retick")
    recipe = {
        "template": "declaration_shape",
        "parameters": {"declaration_shape": "nested_collection"},
        "inputs": {"key": [key, key], "value": [value, None]},
    }
    inner = {"$map": [] if value is None else [[key, value]]}
    payload = {"$map": [[key, inner]]}
    reference = {"status": "ok", "trace": [payload, payload]}
    candidate = {"status": "ok", "trace": [payload, None]}
    assert _classify(recipe, reference, candidate, families)
    for inputs in (
        {"key": [key, "new"], "value": [value, None]},
        {"key": [key, key], "value": [value, 7]},
        {"key": [key, None], "value": [value, None]},
    ):
        assert not _classify(dict(recipe, inputs=inputs), reference, candidate, families)
    assert not _classify(recipe, reference, {"status": "ok", "trace": [None, None]}, families)
    assert not _classify(recipe, reference, {"status": "error", "error": "crash"}, families)
    wrong = dict(recipe, parameters={"declaration_shape": "collection"})
    assert not _classify(wrong, reference, candidate, families)
    wrong_payload = {"status": "ok", "trace": [payload, {"$map": [["new", inner]]}]}
    assert not _classify(recipe, wrong_payload, candidate, families)


@pytest.mark.parametrize("branch", ["true", "false"])
def test_if_empty_withdrawal_relation_replays_membership(branch):
    families = _family_named("if-branch-empty-delta-no-retick")
    selected = branch == "true"
    recipe = {
        "template": "flow_control",
        "parameters": {"operation": "if_", "input_type": "tsd", "branch": branch},
        "inputs": {"condition": [selected, None, not selected],
                   "ts": [{"a": 1}, {"a": {"$remove": True}}, None]},
    }
    payload = {"$map": [["a", 1]]}
    removed = {"$map": [["a", {"$remove": True}]]}
    empty = {"$map": []}
    reference = {"status": "ok", "trace": [payload, removed, empty]}
    candidate = {"status": "ok", "trace": [payload, removed, None]}
    assert _classify(recipe, reference, candidate, families)
    # Empty deltas alone do not prove empty state or empty membership.
    nonempty = {"status": "ok", "trace": [payload, empty, empty]}
    assert not _classify(recipe, nonempty,
                         {"status": "ok", "trace": [payload, empty, None]}, families)
    invalid_child = dict(recipe, inputs=dict(recipe["inputs"],
                         ts=[{"a": 1, "invalid": None}, {"a": {"$remove": True}}, None]))
    assert not _classify(invalid_child, reference, candidate, families)
    still_bound = dict(recipe, inputs=dict(recipe["inputs"], condition=[selected, None, selected]))
    assert not _classify(still_bound, reference, candidate, families)
    assert not _classify(recipe, reference,
                         {"status": "ok", "trace": [payload, None, None]}, families)
    first = dict(recipe, inputs={"condition": [not selected], "ts": [{}]})
    assert not _classify(first, {"status": "ok", "trace": [empty]},
                         {"status": "ok", "trace": [None]}, families)


def test_tsd_merge_recipe_accepts_three_inputs_only_with_matching_arity():
    raw = json.loads((CORPUS / "merge-tsd-original-source-fallback.json").read_text())
    validate_recipe(Recipe.from_dict(raw))
    for arity in (1, 2, 4, True):
        changed = dict(raw, parameters={"operation": "merge", "arity": arity})
        recipe = Recipe.from_dict(changed)
        with pytest.raises(RecipeError):
            validate_recipe(recipe)
    recipe = Recipe.from_dict(dict(raw, parameters={"operation": "flip", "arity": 3}))
    with pytest.raises(RecipeError):
        validate_recipe(recipe)
