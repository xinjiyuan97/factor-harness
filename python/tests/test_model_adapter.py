from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from factor_harness import (
    AgentToolCatalog,
    CallableModelBackend,
    ModelAdapterError,
    ModelBackendUnavailableError,
    ModelRequest,
    ModelResponseError,
    ModelResult,
    ModelUnavailableError,
    OpenAICompatibleBackend,
    ResearchOrchestrator,
    SkillConflictError,
    SkillManifest,
    SkillRegistry,
    StructuredModelAdapter,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class RecordingBackend:
    def __init__(self, output: str | dict[str, Any]) -> None:
        self.output = output
        self.request: ModelRequest | None = None

    def complete(self, request: ModelRequest) -> ModelResult:
        self.request = request
        return ModelResult(
            self.output,
            provider="fixture",
            model="recording-model",
            response_id="response-1",
            usage={"input_tokens": 100, "output_tokens": 20},
        )


def tool_catalog() -> AgentToolCatalog:
    return AgentToolCatalog.from_path(REPOSITORY_ROOT / "schemas/agent-tool-request.schema.json")


def registry() -> SkillRegistry:
    return SkillRegistry.from_directory(REPOSITORY_ROOT / "skills")


def finish_output() -> dict[str, Any]:
    return {
        "tool": "research.finish",
        "request": {
            "state": "completed",
            "reason": "model research loop complete",
            "idempotency_key": "model-finish-1",
        },
    }


def test_skill_registry_loads_versions_selects_and_hashes_deterministically() -> None:
    first = registry()
    second = registry()

    assert first.references() == (
        "fundamental-value@1.0.0",
        "intraday-microstructure@1.0.0",
        "news-policy-event@1.0.0",
        "price-momentum@1.0.0",
    )
    selected = first.select(
        domains=["news"],
        mechanism_tags=["policy_shock"],
        required_tools=["information.summary"],
    )
    assert [skill.reference for skill in selected] == ["news-policy-event@1.0.0"]
    assert first.snapshot(["price-momentum"]).content_hash == second.snapshot(
        ["price-momentum@1.0.0"]
    ).content_hash


def test_skill_registry_rejects_same_version_with_different_content() -> None:
    skills = registry()
    original = skills.get("price-momentum")
    changed = original.to_dict()
    changed["description"] = "Different bytes under the same semantic version"

    with pytest.raises(SkillConflictError, match="different content"):
        skills.register(SkillManifest.from_dict(changed))


def test_structured_adapter_injects_contract_skills_and_trace_metadata() -> None:
    backend = RecordingBackend(json.dumps(finish_output()))
    skills = registry().snapshot(["price-momentum"])
    adapter = StructuredModelAdapter(backend, tool_catalog=tool_catalog(), skills=skills)

    action = adapter.next_action({"context_digest": "blake3:test"}, [])

    assert action.tool == "research.finish"
    assert action.request["state"] == "completed"
    assert action.metadata["model_provider"] == "fixture"
    assert action.metadata["skill_snapshot_hash"] == skills.content_hash
    assert action.metadata["skill_refs"] == ["price-momentum@1.0.0"]
    assert backend.request is not None
    assert "Skill price-momentum@1.0.0" in backend.request.system_prompt
    assert backend.request.payload["tool_contract"]["content_hash"] == tool_catalog().content_hash


@pytest.mark.parametrize(
    "output, message",
    [
        (
            {
                "tool": "hft.simulate",
                "request": {"idempotency_key": "outside-skill"},
            },
            "outside its allowlist",
        ),
        (
            {
                "tool": "research.finish",
                "request": {
                    "state": "completed",
                    "reason": "bad",
                    "idempotency_key": "bad-path",
                    "path": "/private/test.parquet",
                },
            },
            "forbidden fields",
        ),
    ],
)
def test_structured_adapter_rejects_skill_escape_and_path_injection(
    output: dict[str, Any], message: str
) -> None:
    adapter = StructuredModelAdapter(
        RecordingBackend(output),
        tool_catalog=tool_catalog(),
        skills=registry().snapshot(["price-momentum"]),
    )

    with pytest.raises(ModelResponseError, match=message):
        adapter.next_action({}, [])


def test_backend_unavailable_maps_to_orchestrator_pause_signal() -> None:
    def unavailable(request: ModelRequest) -> dict[str, Any]:
        del request
        raise ModelBackendUnavailableError("provider is temporarily unavailable")

    adapter = StructuredModelAdapter(
        CallableModelBackend(unavailable, provider="fixture", model="unavailable"),
        tool_catalog=tool_catalog(),
        allowed_tools=["research.finish"],
    )

    with pytest.raises(ModelUnavailableError, match="temporarily unavailable"):
        adapter.next_action({}, [])


def test_adapter_rejects_skill_when_gateway_capabilities_are_incomplete() -> None:
    with pytest.raises(ModelAdapterError, match="not granted"):
        StructuredModelAdapter(
            RecordingBackend(finish_output()),
            tool_catalog=tool_catalog(),
            skills=registry().snapshot(["intraday-microstructure"]),
            granted_capabilities=["research:get_context", "candidate:compile"],
        )


def test_openai_compatible_backend_posts_strict_schema_without_sdk_dependency() -> None:
    captured: dict[str, Any] = {}

    def transport(
        url: str,
        headers: dict[str, str],
        payload: bytes,
        timeout_seconds: float,
    ) -> dict[str, Any]:
        captured.update(
            {
                "url": url,
                "headers": headers,
                "payload": json.loads(payload),
                "timeout_seconds": timeout_seconds,
            }
        )
        return {
            "id": "chatcmpl-fixture",
            "choices": [{"message": {"content": json.dumps(finish_output())}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 20},
        }

    backend = OpenAICompatibleBackend(
        base_url="http://localhost:8000/v1",
        model="local-quant-model",
        api_key="secret-for-test",
        transport=transport,
    )
    result = backend.complete(
        ModelRequest(
            system_prompt="system",
            payload={"research_context": {}},
            response_schema={"type": "object"},
        )
    )

    assert result.response_id == "chatcmpl-fixture"
    assert captured["url"] == "http://localhost:8000/v1/chat/completions"
    assert captured["headers"]["Authorization"] == "Bearer secret-for-test"
    assert captured["payload"]["response_format"]["type"] == "json_schema"
    assert captured["payload"]["temperature"] == 0.0


def test_structured_model_adapter_runs_inside_research_orchestrator() -> None:
    class FakeGateway:
        def call(self, tool: str, request: dict[str, Any]) -> dict[str, Any]:
            if tool == "research.get_context":
                return {
                    "run": {"id": request["run_id"], "state": "running"},
                    "context_digest": "blake3:fixture-context",
                }
            if tool == "research.finish":
                return {"state": request["state"]}
            raise AssertionError(f"unexpected tool: {tool}")

    adapter = StructuredModelAdapter(
        RecordingBackend(finish_output()),
        tool_catalog=tool_catalog(),
        allowed_tools=["research.finish"],
    )
    outcome = ResearchOrchestrator(
        FakeGateway(),  # type: ignore[arg-type]
        adapter,
        "01900000-0000-7000-8000-000000000000",
        max_rounds=2,
        no_improvement_limit=1,
    ).run()

    assert outcome.state == "completed"
    assert outcome.rounds == 1
    assert outcome.events[0].agent_metadata["model"] == "recording-model"
