"""Run the deterministic v0.1 Agent conformance loop without an external LLM.

This script is a runnable construction example, not a market-valid backtest. The explicit
conformance executor uses a fixed in-memory daily-bar fixture while exercising the real Rust
compiler, batch engine, artifact commit, evaluator, policy, Evidence, Decision, and audit path.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from factor_harness import (
    AgentAction,
    AgentGateway,
    OfflineScriptedAgent,
    ResearchClient,
    ResearchOrchestrator,
    content_hash,
    generate_research_report,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    args = parser.parse_args()

    client = ResearchClient.local(args.workspace)
    snapshots = client.materialize_golden_snapshots(REPOSITORY_ROOT / "fixtures/market")
    policy_document = {
        "name": "offline_conformance",
        "selection_family_limit": 1,
        "locked_test_family_limit": 1,
    }
    run = client.create_run(
        {
            "objective_hash": content_hash({"objective": "offline-conformance"}),
            "policy_hash": content_hash(policy_document),
            "snapshot_id": snapshots["snapshot_set"]["manifest"]["snapshot_id"],
            "budget": {
                "experiments": 3,
                "candidates": 20,
                "scan_bytes": 1_000_000,
                "cpu_seconds": 60,
                "wall_seconds": 600,
            },
            "actor": "offline-script",
            "trace_id": "offline-agent-run",
            "idempotency_key": "offline-agent-run",
        }
    )
    capabilities = [
        "research:get_context",
        "memory:search",
        "candidate:compile",
        "mining:optimize",
        "experiment:screen",
        "experiment:selection",
        "candidate:decide",
        "report:generate",
    ]
    gateway = AgentGateway.local(
        client,
        run["id"],
        policy_config={
            "policy_hash": content_hash(policy_document),
            "capabilities": capabilities,
            "selection": {"max_family_accesses": 1, "max_total_accesses": 2},
            "locked_test": {"max_family_accesses": 1, "max_total_accesses": 1},
        },
        screen_plans=[
            {
                "resource_ref": "screen:offline_conformance@v1",
                "view": "exploration",
                "split_plan_hash": content_hash({"split": "offline-conformance"}),
                "evaluation_plan_hash": content_hash({"evaluation": "offline-conformance"}),
                "simulation_policy_hash": None,
                "engine_build_id": "offline-conformance-v1",
                "reserve": {"experiments": 1, "scan_bytes": 100_000, "cpu_seconds": 5},
            },
            {
                "resource_ref": "selection:offline_conformance@v1",
                "view": "selection",
                "split_plan_hash": content_hash({"split": "offline-conformance"}),
                "evaluation_plan_hash": content_hash({"evaluation": "offline-conformance"}),
                "simulation_policy_hash": None,
                "engine_build_id": "offline-conformance-v1",
                "reserve": {"experiments": 1, "scan_bytes": 100_000, "cpu_seconds": 5},
            },
        ],
        capabilities=capabilities,
        executor_mode="conformance",
    )
    factor_spec = json.loads(
        (REPOSITORY_ROOT / "fixtures/contracts/factor_spec.valid.json").read_text(
            encoding="utf-8"
        )
    )
    agent = OfflineScriptedAgent(
        [
            AgentAction(
                "candidate.compile",
                {
                    "hypothesis": {
                        "mechanism": "medium-term price continuation",
                        "expected_sign": "positive",
                        "horizon": "20d",
                        "regime": ["liquid"],
                        "falsification": "rank IC is non-positive",
                        "mechanism_tags": ["momentum"],
                    },
                    "factor_spec": factor_spec,
                    "idempotency_key": "offline-compile-1",
                },
            ),
            AgentAction(
                "experiment.screen",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "screen_plan_ref": "screen:offline_conformance@v1",
                    "idempotency_key": "offline-screen-1",
                },
            ),
            AgentAction(
                "candidate.decide",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "action": "request_selection",
                    "evidence_refs": ["$event[1].evidence_id"],
                    "reasoning_summary": "offline conformance predictive gates passed",
                    "next_hypothesis_delta": None,
                    "confidence": "high",
                    "idempotency_key": "offline-decision-1",
                },
            ),
            AgentAction(
                "experiment.evaluate",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "level": "selection",
                    "evidence_refs": ["$event[1].evidence_id"],
                    "reason": "exploration Evidence passed",
                    "idempotency_key": "offline-selection-1",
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
                    "idempotency_key": "offline-promotion-1",
                },
            ),
            AgentAction(
                "research.finish",
                {
                    "state": "completed",
                    "reason": "offline deterministic conformance loop complete",
                    "idempotency_key": "offline-finish-1",
                },
            ),
        ]
    )
    outcome = ResearchOrchestrator(
        gateway,
        agent,
        run["id"],
        max_rounds=8,
        no_improvement_limit=4,
    ).run()
    artifacts = generate_research_report(
        gateway,
        run["id"],
        args.workspace / "reports" / run["id"],
    )
    print(
        json.dumps(
            {
                "run_id": run["id"],
                "state": outcome.state,
                "rounds": outcome.rounds,
                "report": str(artifacts.research_report),
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
