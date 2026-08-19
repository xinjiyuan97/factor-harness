"""Run the persisted Evidence-driven multi-trial Agent conformance loop."""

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
    parser = argparse.ArgumentParser()
    parser.add_argument("--workspace", type=Path, required=True)
    args = parser.parse_args()
    args.workspace.mkdir(parents=True, exist_ok=True)

    client = ResearchClient.local(args.workspace)
    snapshots = client.materialize_golden_snapshots(REPOSITORY_ROOT / "fixtures/market")
    policy = {"name": "offline-mining", "version": "1.0"}
    run = client.create_run(
        {
            "objective_hash": content_hash({"objective": "offline-multi-factor-mining"}),
            "policy_hash": content_hash(policy),
            "snapshot_id": snapshots["snapshot_set"]["manifest"]["snapshot_id"],
            "budget": {
                "experiments": 10,
                "candidates": 20,
                "scan_bytes": 2_000_000,
                "cpu_seconds": 120,
                "wall_seconds": 600,
            },
            "actor": "offline-mining-script",
            "trace_id": "offline-mining-run",
            "idempotency_key": "offline-mining-run",
        }
    )
    capabilities = [
        "research:get_context",
        "memory:search",
        "candidate:compile",
        "mining:optimize",
        "mining:analyze",
        "mining:fit_model",
        "experiment:screen",
        "experiment:selection",
        "candidate:decide",
        "report:generate",
    ]
    gateway = AgentGateway.local(
        client,
        run["id"],
        policy_config={
            "policy_hash": content_hash(policy),
            "capabilities": capabilities,
            "selection": {"max_family_accesses": 1, "max_total_accesses": 2},
            "locked_test": {"max_family_accesses": 1, "max_total_accesses": 1},
        },
        screen_plans=[
            {
                "resource_ref": "screen:offline_mining@v1",
                "view": "exploration",
                "split_plan_hash": content_hash({"split": "offline-mining"}),
                "evaluation_plan_hash": content_hash({"evaluation": "offline-mining"}),
                "simulation_policy_hash": None,
                "engine_build_id": "offline-mining-v1",
                "reserve": {"experiments": 1, "scan_bytes": 100_000, "cpu_seconds": 5},
            },
            {
                "resource_ref": "selection:offline_mining@v1",
                "view": "selection",
                "split_plan_hash": content_hash({"split": "offline-mining"}),
                "evaluation_plan_hash": content_hash(
                    {"evaluation": "offline-mining-selection"}
                ),
                "simulation_policy_hash": None,
                "engine_build_id": "offline-mining-v1",
                "reserve": {"experiments": 1, "scan_bytes": 100_000, "cpu_seconds": 5},
            },
        ],
        capabilities=capabilities,
        executor_mode="conformance",
        novelty_plans=[
            {
                "resource_ref": "novelty:offline_mining@v1",
                "threshold": 0.8,
                "minimum_novelty": 0.0,
                "residual_ridge_lambda": 0.1,
                "evaluation_plan_hash": content_hash(
                    {"evaluation": "offline-mining-novelty"}
                ),
                "engine_build_id": "offline-mining-novelty-v1",
                "reserve": {"experiments": 1, "scan_bytes": 10_000, "cpu_seconds": 1},
            }
        ],
        model_plans=[
            {
                "resource_ref": "model:offline_ridge@v1",
                "method": {"kind": "ridge", "lambda": 0.1},
                "preprocessing": {
                    "zscore": True,
                    "clip_stddevs": 5.0,
                    "missing": "mean",
                },
                "cost_bps": 5.0,
                "maximum_turnover": 1_000_000_000_000.0,
                "maximum_cost": 1_000_000_000_000.0,
                "minimum_training_correlation": -1.0,
                "evaluation_plan_hash": content_hash(
                    {"evaluation": "offline-mining-model"}
                ),
                "engine_build_id": "offline-mining-model-v1",
                "reserve": {"experiments": 1, "scan_bytes": 10_000, "cpu_seconds": 1},
            }
        ],
    )
    factor_spec = json.loads(
        (REPOSITORY_ROOT / "fixtures/contracts/factor_spec.valid.json").read_text(
            encoding="utf-8"
        )
    )
    agent = OfflineScriptedAgent(
        [
            AgentAction(
                "mining.optimize",
                {
                    "base_factor_spec": factor_spec,
                    "search_plan": {
                        "schema_version": "1.0",
                        "strategy": {
                            "kind": "successive_halving",
                            "seed": 7,
                            "reduction_factor": 2,
                            "min_resource": 1,
                            "max_resource": 2,
                        },
                        "domains": {
                            "periods": {"type": "int", "values": [1, 2, 3, 5]}
                        },
                        "max_trials": 4,
                    },
                    "screen_plan_ref": "screen:offline_mining@v1",
                    "idempotency_key": "offline-mining-study-1",
                },
            ),
            AgentAction(
                "mining.advance",
                {
                    "study_id": "$event[0].study.id",
                    "expected_current_rung": 0,
                    "screen_plan_ref": "screen:offline_mining@v1",
                    "idempotency_key": "offline-mining-advance-0",
                },
            ),
            AgentAction(
                "mining.advance",
                {
                    "study_id": "$event[0].study.id",
                    "expected_current_rung": 1,
                    "screen_plan_ref": "screen:offline_mining@v1",
                    "idempotency_key": "offline-mining-advance-1",
                },
            ),
            AgentAction(
                "mining.analyze_novelty",
                {
                    "study_id": "$event[0].study.id",
                    "novelty_plan_ref": "novelty:offline_mining@v1",
                    "idempotency_key": "offline-mining-novelty-1",
                },
            ),
            AgentAction(
                "mining.fit_model",
                {
                    "study_id": "$event[0].study.id",
                    "model_plan_ref": "model:offline_ridge@v1",
                    "idempotency_key": "offline-mining-model-1",
                },
            ),
            AgentAction(
                "experiment.evaluate",
                {
                    "candidate_id": "$event[4].candidate_id",
                    "level": "selection",
                    "evidence_refs": ["$event[4].evidence_id"],
                    "reason": "verified novelty, model, turnover, and cost gates passed",
                    "idempotency_key": "offline-mining-model-selection-1",
                },
            ),
            AgentAction(
                "candidate.decide",
                {
                    "candidate_id": "$event[4].candidate_id",
                    "action": "request_promotion",
                    "evidence_refs": [
                        "$event[4].evidence_id",
                        "$event[5].evidence_id",
                    ],
                    "reasoning_summary": "combination passed governed model and selection gates",
                    "next_hypothesis_delta": None,
                    "confidence": "high",
                    "idempotency_key": "offline-mining-model-promotion-1",
                },
            ),
            AgentAction(
                "research.finish",
                {
                    "state": "completed",
                    "reason": "full multi-factor mining and promotion conformance complete",
                    "idempotency_key": "offline-mining-finish-1",
                },
            ),
        ]
    )
    outcome = ResearchOrchestrator(
        gateway,
        agent,
        run["id"],
        max_rounds=10,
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
