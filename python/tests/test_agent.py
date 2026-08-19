from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from factor_harness import (
    AgentAction,
    AgentGateway,
    ConflictError,
    ModelUnavailableError,
    OfflineScriptedAgent,
    ResearchClient,
    ResearchOrchestrator,
    content_hash,
    generate_research_report,
    new_object_id,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]

CAPABILITIES = [
    "research:get_context",
    "memory:search",
    "candidate:compile",
    "mining:optimize",
    "experiment:screen",
    "experiment:selection",
    "candidate:decide",
    "report:generate",
]


def create_run(client: ResearchClient) -> dict[str, Any]:
    snapshots = client.materialize_golden_snapshots(REPOSITORY_ROOT / "fixtures/market")
    return client.create_run(
        {
            "objective_hash": content_hash({"objective": "agent-test"}),
            "policy_hash": content_hash({"policy": "agent-test"}),
            "snapshot_id": snapshots["snapshot_set"]["manifest"]["snapshot_id"],
            "budget": {
                "experiments": 2,
                "candidates": 20,
                "scan_bytes": 1000,
                "cpu_seconds": 10,
                "wall_seconds": 60,
            },
            "actor": "pytest",
            "trace_id": "trace-agent-run",
            "idempotency_key": "agent-run",
        }
    )


def gateway(
    client: ResearchClient, run_id: str, *, executor_mode: str = "async"
) -> AgentGateway:
    policy_hash = content_hash({"policy": "agent-test"})
    return AgentGateway.local(
        client,
        run_id,
        policy_config={
            "policy_hash": policy_hash,
            "capabilities": CAPABILITIES,
            "selection": {"max_family_accesses": 1, "max_total_accesses": 2},
            "locked_test": {"max_family_accesses": 1, "max_total_accesses": 1},
        },
        screen_plans=[
            {
                "resource_ref": "screen:default@v1",
                "view": "exploration",
                "split_plan_hash": content_hash({"split": "test"}),
                "evaluation_plan_hash": content_hash({"evaluation": "test"}),
                "simulation_policy_hash": None,
                "engine_build_id": "python-agent-test",
                "reserve": {"experiments": 1, "scan_bytes": 100, "cpu_seconds": 1},
            },
            {
                "resource_ref": "selection:default@v1",
                "view": "selection",
                "split_plan_hash": content_hash({"split": "test"}),
                "evaluation_plan_hash": content_hash({"evaluation": "test"}),
                "simulation_policy_hash": None,
                "engine_build_id": "python-agent-test",
                "reserve": {"experiments": 1, "scan_bytes": 100, "cpu_seconds": 1},
            },
        ],
        capabilities=CAPABILITIES,
        executor_mode=executor_mode,
    )


def compile_action(run_id: str) -> AgentAction:
    factor_spec = json.loads(
        (REPOSITORY_ROOT / "fixtures/contracts/factor_spec.valid.json").read_text()
    )
    return AgentAction(
        "candidate.compile",
        {
            "run_id": run_id,
            "hypothesis": {
                "mechanism": "medium-term price continuation",
                "expected_sign": "positive",
                "horizon": "20d",
                "regime": ["liquid"],
                "falsification": "rank IC is non-positive",
                "mechanism_tags": ["momentum"],
            },
            "factor_spec": factor_spec,
            "idempotency_key": "compile-agent-1",
        },
    )


def test_agent_gateway_exposes_governed_parameter_optimizer(tmp_path) -> None:
    client = ResearchClient.local(tmp_path)
    run = create_run(client)
    tool_gateway = gateway(client, run["id"])
    factor = json.loads(
        (REPOSITORY_ROOT / "fixtures/contracts/factor_spec.valid.json").read_text()
    )
    result = tool_gateway.call(
        "mining.optimize",
        {
            "api_version": "1.0",
            "run_id": run["id"],
            "base_factor_spec": factor,
            "search_plan": {
                "schema_version": "1.0",
                "strategy": {"kind": "random", "seed": 42},
                "domains": {"periods": {"type": "int", "values": [5, 10, 20, 60]}},
                "max_trials": 2,
            },
            "screen_plan_ref": "screen:default@v1",
            "idempotency_key": "python-optimizer-study-1",
        },
    )
    assert isinstance(result, dict)
    assert len(result["trials"]) == 2
    assert {trial["trial"]["family_fingerprint"] for trial in result["trials"]} == {
        result["family_fingerprint"]
    }


def test_offline_agent_runs_reproducible_compile_and_finish_loop(tmp_path) -> None:
    client = ResearchClient.local(tmp_path)
    run = create_run(client)
    tool_gateway = gateway(client, run["id"], executor_mode="conformance")
    agent = OfflineScriptedAgent(
        [
            compile_action(run["id"]),
            AgentAction(
                "experiment.screen",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "screen_plan_ref": "screen:default@v1",
                    "idempotency_key": "screen-agent-1",
                },
            ),
            AgentAction(
                "candidate.decide",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "action": "request_selection",
                    "evidence_refs": ["$event[1].evidence_id"],
                    "reasoning_summary": "offline conformance Evidence passed",
                    "next_hypothesis_delta": None,
                    "confidence": "high",
                    "idempotency_key": "decision-agent-1",
                },
            ),
            AgentAction(
                "experiment.evaluate",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "level": "selection",
                    "evidence_refs": ["$event[1].evidence_id"],
                    "reason": "exploration Evidence passed",
                    "idempotency_key": "selection-agent-1",
                },
            ),
            AgentAction(
                "candidate.decide",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "action": "request_promotion",
                    "evidence_refs": ["$event[3].evidence_id"],
                    "reasoning_summary": "selection Evidence passed promotion gates",
                    "next_hypothesis_delta": None,
                    "confidence": "high",
                    "idempotency_key": "promotion-agent-1",
                },
            ),
            AgentAction(
                "research.finish",
                {
                    "state": "completed",
                    "reason": "offline conformance script complete",
                    "idempotency_key": "finish-agent-1",
                },
            ),
        ]
    )
    outcome = ResearchOrchestrator(
        tool_gateway,
        agent,
        run["id"],
        max_rounds=8,
        no_improvement_limit=3,
    ).run()
    assert outcome.state == "completed"
    assert outcome.rounds == 6
    report = tool_gateway.call(
        "report.generate", {"api_version": "1.0", "run_id": run["id"]}
    )
    assert isinstance(report, dict)
    assert report["run"]["state"] == "completed"
    assert report["memory"][0]["status"] == "request_promotion"
    assert report["budget"]["consumed"]["experiments"] == 2
    with pytest.raises(ConflictError) as bypass:
        client.decide(
            {
                "id": None,
                "run_id": run["id"],
                "candidate_id": report["candidates"][0]["id"],
                "action": "request_promotion",
                "evidence_refs": [report["evidence"][-1]["id"]],
                "reasoning_summary": "low-level promotion must be rejected",
                "next_hypothesis_delta": None,
                "confidence": "high",
                "actor": "pytest",
                "trace_id": "trace-python-promotion-bypass",
                "idempotency_key": "python-promotion-bypass",
                "created_at": None,
            }
        )
    assert bypass.value.code == "STATE_CONFLICT"
    artifacts = generate_research_report(
        tool_gateway, run["id"], tmp_path / "reports" / run["id"]
    )
    markdown = artifacts.research_report.read_text()
    assert "**Fact**" in markdown
    assert "**Interpretation**" in markdown
    assert "**Recommendation**" in markdown
    attempts = json.loads(artifacts.attempt_index.read_text())
    assert len(attempts["candidates"]) == 1
    assert len(attempts["experiments"]) == 2
    assert len(attempts["attempts"]) == 2
    frontier = json.loads(artifacts.pareto_frontier.read_text())
    assert frontier["policy"]["version"] == "promotion-pareto@1"
    assert frontier["candidate_ids"] == [report["candidates"][0]["id"]]
    assert frontier["candidates"][0]["candidate_id"] == report["candidates"][0]["id"]
    versions = client.factor_versions(run["id"])
    assert len(versions) == 1
    version_id = versions[0]["id"]
    assert client.factor_version(version_id)["state"] == "active"
    deprecated = client.transition_factor_version(
        version_id,
        state="deprecated",
        reason="Python lifecycle conformance",
        actor="pytest",
        trace_id="trace-python-factor-version",
        idempotency_key="python-factor-version-deprecate",
    )
    assert deprecated["state"] == "deprecated"
    archived = client.transition_factor_version(
        version_id,
        state="archived",
        reason="Python lifecycle conformance",
        actor="pytest",
        trace_id="trace-python-factor-version",
        idempotency_key="python-factor-version-archive",
    )
    assert archived["state"] == "archived"


class UnavailableAgent:
    def next_action(self, context: Any, history: Any) -> AgentAction:
        del context, history
        raise ModelUnavailableError("model endpoint unavailable")


def test_model_unavailable_pauses_and_fresh_gateway_resumes_from_checkpoint(tmp_path) -> None:
    client = ResearchClient.local(tmp_path)
    run = create_run(client)
    first_gateway = gateway(client, run["id"])
    paused = ResearchOrchestrator(
        first_gateway,
        UnavailableAgent(),
        run["id"],
        max_rounds=3,
        no_improvement_limit=2,
    ).run()
    assert paused.state == "paused"

    restarted_gateway = gateway(client, run["id"])
    finish_agent = OfflineScriptedAgent(
        [
            AgentAction(
                "research.finish",
                {
                    "state": "completed",
                    "reason": "model recovered",
                    "idempotency_key": "finish-after-restart",
                },
            )
        ]
    )
    resumed = ResearchOrchestrator(
        restarted_gateway,
        finish_agent,
        run["id"],
        max_rounds=3,
        no_improvement_limit=2,
    ).run()
    assert resumed.state == "completed"


def test_python_gateway_rejects_agent_path_injection(tmp_path) -> None:
    client = ResearchClient.local(tmp_path)
    run = create_run(client)
    tool_gateway = gateway(client, run["id"])
    with pytest.raises(ValueError, match="unknown field"):
        tool_gateway.call(
            "experiment.screen",
            {
                "api_version": "1.0",
                "run_id": run["id"],
                "candidate_id": new_object_id(),
                "screen_plan_ref": "screen:default@v1",
                "idempotency_key": "malicious",
                "path": "/private/locked-test.parquet",
            },
        )
