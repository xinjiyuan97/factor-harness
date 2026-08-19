from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker, ValidationError

from factor_harness import (
    SchemaDocument,
    builtin_data_schemas,
    canonicalize,
    content_hash,
    new_object_id,
    point_in_time_join,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCHEMAS = REPOSITORY_ROOT / "schemas"
FIXTURES = REPOSITORY_ROOT / "fixtures" / "contracts"

CONTRACTS = {
    "factor-spec.schema.json": "factor_spec.valid.json",
    "research-objective.schema.json": "research_objective.valid.json",
    "data-snapshot-manifest.schema.json": "data_snapshot_manifest.valid.json",
    "artifact-manifest.schema.json": "artifact_manifest.valid.json",
    "label-spec.schema.json": "label_spec.valid.json",
    "split-plan.schema.json": "split_plan.valid.json",
    "evaluation-plan.schema.json": "evaluation_plan.valid.json",
    "agent-tool-request.schema.json": "agent_tool_request.valid.json",
    "mining-plan.schema.json": "mining_plan.valid.json",
    "model-artifact.schema.json": "model_artifact.valid.json",
    "information-event.schema.json": "information_event.valid.json",
    "event-feature-plan.schema.json": "event_feature_plan.valid.json",
    "skill-manifest.schema.json": "skill_manifest.valid.json",
}


def load_json(path: Path) -> object:
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize(("schema_name", "fixture_name"), CONTRACTS.items())
def test_contract_schema_and_golden_fixture(schema_name: str, fixture_name: str) -> None:
    schema = load_json(SCHEMAS / schema_name)
    fixture = load_json(FIXTURES / fixture_name)
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(fixture)


def test_factor_spec_rejects_derived_identity_fields() -> None:
    schema = load_json(SCHEMAS / "factor-spec.schema.json")
    fixture = load_json(FIXTURES / "factor_spec.valid.json")
    assert isinstance(fixture, dict)
    fixture["factor_spec_hash"] = "blake3:" + "0" * 64

    with pytest.raises(ValidationError):
        Draft202012Validator(schema).validate(fixture)


def test_snapshot_rejects_absolute_artifact_path() -> None:
    schema = load_json(SCHEMAS / "data-snapshot-manifest.schema.json")
    fixture = load_json(FIXTURES / "data_snapshot_manifest.valid.json")
    assert isinstance(fixture, dict)
    partitions = fixture["partitions"]
    assert isinstance(partitions, list)
    partitions[0]["uri"] = "/private/locked-test/data.parquet"

    with pytest.raises(ValidationError):
        Draft202012Validator(schema).validate(fixture)


def test_event_feature_plan_requires_a_paired_signal_and_extractor() -> None:
    schema = load_json(SCHEMAS / "event-feature-plan.schema.json")
    fixture = load_json(FIXTURES / "event_feature_plan.valid.json")
    assert isinstance(fixture, dict)
    fixture["extractor_hash"] = None

    with pytest.raises(ValidationError):
        Draft202012Validator(schema).validate(fixture)


def test_python_and_rust_canonical_contract() -> None:
    left = {"z": [3, 2, 1], "a": {"value": 1.0, "name": "因子"}}
    right = {"a": {"name": "因子", "value": 1}, "z": [3, 2, 1]}

    assert canonicalize(left) == '{"a":{"name":"因子","value":1},"z":[3,2,1]}'
    assert canonicalize(left) == canonicalize(right)
    assert content_hash(left) == content_hash(right)
    assert content_hash(left).startswith("blake3:")


def test_schema_inspection_uses_canonical_fingerprint() -> None:
    raw = load_json(SCHEMAS / "factor-spec.schema.json")
    reversed_items = dict(reversed(list(raw.items())))

    left = SchemaDocument.parse(raw)
    right = SchemaDocument.parse(reversed_items)
    assert left.schema_id == "fh.factor-spec"
    assert left.version == "1.0.0"
    assert left.fingerprint == right.fingerprint


def test_object_id_is_uuid_v7() -> None:
    value = uuid.UUID(new_object_id())
    assert value.version == 7


def test_builtin_data_schemas_include_point_in_time_contracts() -> None:
    by_ref = {schema["dataset_ref"]: schema for schema in builtin_data_schemas()}
    assert "dataset:fundamentals_pit@v1" in by_ref
    assert "dataset:universe_membership@v1" in by_ref
    assert "dataset:corporate_actions@v1" in by_ref
    assert by_ref["dataset:fundamentals_pit@v1"]["fingerprint"].startswith("blake3:")


def test_python_point_in_time_join_uses_rust_leakage_rules() -> None:
    left = [
        {
            "key": "roe",
            "observation_time": "2026-01-02T08:00:00Z",
            "decision_time": "2026-01-02T09:00:00Z",
            "value": {"instrument_id": 1},
        }
    ]
    right = [
        {
            "key": "roe",
            "effective_at": "2026-01-01T00:00:00Z",
            "available_at": "2026-01-02T08:30:00Z",
            "revision_seq": 1,
            "value": 10,
        },
        {
            "key": "roe",
            "effective_at": "2026-01-01T00:00:00Z",
            "available_at": "2026-01-02T10:00:00Z",
            "revision_seq": 2,
            "value": 99,
        },
    ]

    joined = point_in_time_join(left, right)
    assert joined[0]["right"]["value"] == 10
