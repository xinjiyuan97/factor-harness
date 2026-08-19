"""Run the governed batch → L1 replay → execution simulation Agent flow."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from factor_harness import (
    AgentAction,
    AgentGateway,
    OfflineScriptedAgent,
    ResearchClient,
    ResearchOrchestrator,
    ResearchOutcome,
    content_hash,
    generate_research_report,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def timestamp(base: datetime, seconds: int, *, microseconds: int = 0) -> str:
    value = base + timedelta(seconds=seconds, microseconds=microseconds)
    return value.isoformat(timespec="auto").replace("+00:00", "Z")


def hft_plans() -> tuple[dict[str, object], dict[str, object]]:
    base = datetime(2020, 6, 1, tzinfo=UTC)
    session = {
        "venue": "XTEST",
        "trading_date": 18414,
        "session_id": 1,
        "phase": "continuous",
        "start": timestamp(base, 0),
        "end": timestamp(base, 20),
        "orders_allowed": True,
        "trades_expected": True,
    }
    events: list[dict[str, object]] = []
    for sequence in range(1, 11):
        bid = 10_000_000_000 + sequence * 100_000_000
        events.append(
            {
                "event_time": timestamp(base, sequence),
                "receive_time": timestamp(base, sequence, microseconds=1),
                "available_at": timestamp(base, sequence, microseconds=1),
                "trading_date": 18414,
                "venue": "XTEST",
                "instrument_id": 1,
                "channel_id": 1,
                "sequence": sequence,
                "source_id": "offline-hft-fixture",
                "source_record_id": f"quote-{sequence}",
                "quality_flags": 0,
                "event": {
                    "kind": "quote",
                    "payload": {
                        "bid_price_units": bid,
                        "bid_quantity_units": 100,
                        "ask_price_units": bid + 200_000_000,
                        "ask_quantity_units": 100,
                        "quote_condition": "normal",
                    },
                },
            }
        )
    replay_policy: dict[str, object] = {
        "schema_version": "1.0",
        "late_data_policy": "reject",
        "watermark_ns": None,
        "duplicate_policy": "reject",
        "gap_policy": "reject",
        "outside_session_policy": "reject",
        "feed_latency_ns": 2_000,
        "decision_latency_ns": 3_000,
        "stale_quote_ns": 5_000_000_000,
        "reset_on_session": True,
        "windows": {},
    }
    replay = {
        "resource_ref": "replay:offline_l1@v1",
        "replay_policy": replay_policy,
        "sessions": [session],
        "events": events,
        "label_spec": {
            "schema_version": "1.0",
            "name": "mid_return_1_event",
            "clock": {"kind": "event"},
            "observation_price": {"kind": "mid"},
            "horizon": {"kind": "event_count", "count": 1},
            "target_price": {"kind": "mid"},
            "return_kind": "simple",
            "session_crossing": "invalidate",
            "censor_policy": "mark_invalid",
            "minimum_quote_age": "0ns",
        },
        "label_direction": None,
        "minimum_label_coverage": 0.5,
        "minimum_absolute_correlation": 0.0,
        "minimum_quality_rate": 1.0,
        "split_plan_hash": content_hash({"split": "offline-hft"}),
        "engine_build_id": "offline-hft-replay-v1",
        "reserve": {"experiments": 1, "scan_bytes": 200_000, "cpu_seconds": 5},
    }
    replay_configuration_hash = content_hash(
        {"policy": replay_policy, "sessions": [session]}
    )
    simulation = {
        "resource_ref": "simulation:offline_l1@v1",
        "replay_plan_ref": replay["resource_ref"],
        "simulation_policy": {
            "schema_version": "1.0",
            "replay_configuration_hash": replay_configuration_hash,
            "order_entry_latency_ns": 1_000,
            "cancel_latency_ns": 1_000,
            "minimum_resting_ns": 0,
            "stale_quote_ns": 5_000_000_000,
            "fee_schedule": {
                "maker_numerator": 0,
                "taker_numerator": 1,
                "denominator": 10_000,
                "minimum_fee_units": 0,
            },
            "fill_model": "touch_conservative",
            "max_participation_bps": 10_000,
            "allow_partial_fills": True,
            "cancel_at_session_end": True,
            "lot_size_units": 1,
            "adverse_selection_horizon_ns": 1_000_000_000,
            "capital_base_notional_units": 1_000_000_000_000,
        },
        "signal_orders": {
            "absolute_signal_threshold": 0.0,
            "quantity_units": 10,
            "maximum_orders": 3,
            "time_in_force": "day",
        },
        "minimum_fill_ratio": 1.0,
        "maximum_turnover": 10.0,
        "maximum_fee_rate": 1.0,
        "maximum_slippage_bps": 10_000.0,
        "maximum_adverse_selection_bps": 10_000.0,
        "minimum_capacity_notional_units": 1,
        "split_plan_hash": replay["split_plan_hash"],
        "engine_build_id": "offline-hft-simulation-v1",
        "reserve": {"experiments": 1, "scan_bytes": 500_000, "cpu_seconds": 10},
    }
    return replay, simulation


def assert_golden_outcome(
    outcome: ResearchOutcome, facts: dict[str, object]
) -> tuple[dict[str, object], dict[str, object]]:
    """Fail the conformance run unless the full governed HFT chain is present."""

    expected_tools = [
        "candidate.compile",
        "experiment.screen",
        "hft.replay",
        "hft.simulate",
        "experiment.evaluate",
        "candidate.decide",
        "research.finish",
    ]
    if outcome.state != "completed" or outcome.rounds != 7:
        raise AssertionError("HFT Agent flow did not complete in exactly seven rounds")
    if [event.tool for event in outcome.events] != expected_tools:
        raise AssertionError("HFT Agent flow executed an unexpected tool sequence")

    replay = outcome.events[2].response
    simulation = outcome.events[3].response
    if not isinstance(replay, dict) or not isinstance(simulation, dict):
        raise AssertionError("HFT tools must return object summaries")
    if (
        replay.get("processed_events") != 10
        or replay.get("emission_count") != 10
        or replay.get("label_count") != 10
        or replay.get("valid_samples") != 9
    ):
        raise AssertionError("HFT replay did not produce the expected deterministic sample set")
    metrics = simulation.get("metrics")
    if (
        simulation.get("order_count") != 3
        or simulation.get("fill_count") != 3
        or not isinstance(metrics, dict)
        or metrics.get("fill_ratio") != 1.0
    ):
        raise AssertionError("HFT simulation did not produce the expected fills")

    experiments = facts.get("experiments")
    evidence = facts.get("evidence")
    decisions = facts.get("decisions")
    budget = facts.get("budget")
    if (
        not isinstance(experiments, list)
        or len(experiments) != 4
        or any(item.get("state") != "succeeded" for item in experiments)
        or not isinstance(evidence, list)
        or len(evidence) != 4
        or any(not item.get("healthy") for item in evidence)
        or not isinstance(decisions, list)
        or len(decisions) != 1
        or not isinstance(budget, dict)
    ):
        raise AssertionError("HFT report is missing healthy experiments, Evidence, or Decision")
    expected_evidence = {
        replay["evidence_id"],
        simulation["evidence_id"],
        outcome.events[4].response["evidence_id"],
    }
    decision = decisions[0]
    if (
        decision.get("action") != "request_promotion"
        or set(decision.get("evidence_refs", [])) != expected_evidence
        or budget.get("consumed", {}).get("experiments") != 4
        or any(budget.get("reserved", {}).values())
    ):
        raise AssertionError("HFT promotion or budget accounting is incomplete")
    return replay, simulation


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    args = parser.parse_args()
    args.workspace.mkdir(parents=True, exist_ok=True)

    client = ResearchClient.local(args.workspace)
    snapshots = client.materialize_golden_snapshots(REPOSITORY_ROOT / "fixtures/market")
    policy_document = {"name": "offline-hft", "version": "1.0"}
    run = client.create_run(
        {
            "objective_hash": content_hash({"objective": "offline-hft-agent"}),
            "policy_hash": content_hash(policy_document),
            "snapshot_id": snapshots["snapshot_set"]["manifest"]["snapshot_id"],
            "budget": {
                "experiments": 4,
                "candidates": 10,
                "scan_bytes": 2_000_000,
                "cpu_seconds": 60,
                "wall_seconds": 600,
            },
            "actor": "offline-hft-script",
            "trace_id": "offline-hft-run",
            "idempotency_key": "offline-hft-run",
        }
    )
    capabilities = [
        "research:get_context",
        "memory:search",
        "candidate:compile",
        "hft:replay",
        "hft:simulate",
        "experiment:screen",
        "experiment:selection",
        "candidate:decide",
        "report:generate",
    ]
    replay_plan, simulation_plan = hft_plans()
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
                "resource_ref": "screen:offline_hft@v1",
                "view": "exploration",
                "split_plan_hash": content_hash({"split": "offline-hft"}),
                "evaluation_plan_hash": content_hash({"evaluation": "offline-hft-proxy"}),
                "simulation_policy_hash": None,
                "engine_build_id": "offline-hft-proxy-v1",
                "reserve": {"experiments": 1, "scan_bytes": 100_000, "cpu_seconds": 2},
            },
            {
                "resource_ref": "selection:offline_hft@v1",
                "view": "selection",
                "split_plan_hash": content_hash({"split": "offline-hft"}),
                "evaluation_plan_hash": content_hash({"evaluation": "offline-hft-selection"}),
                "simulation_policy_hash": None,
                "engine_build_id": "offline-hft-selection-v1",
                "reserve": {"experiments": 1, "scan_bytes": 100_000, "cpu_seconds": 2},
            },
        ],
        capabilities=capabilities,
        executor_mode="conformance",
        hft_replay_plans=[replay_plan],
        hft_simulation_plans=[simulation_plan],
    )
    factor_spec = json.loads(
        (REPOSITORY_ROOT / "fixtures/contracts/factor_spec.hft_l1.valid.json").read_text(
            encoding="utf-8"
        )
    )
    agent = OfflineScriptedAgent(
        [
            AgentAction(
                "candidate.compile",
                {
                    "hypothesis": {
                        "mechanism": "L1 midpoint state predicts next-event return",
                        "expected_sign": "nonlinear",
                        "horizon": "1s",
                        "regime": ["continuous"],
                        "falsification": "replay or execution gate fails",
                        "mechanism_tags": ["hft", "l1"],
                    },
                    "factor_spec": factor_spec,
                    "idempotency_key": "offline-hft-compile",
                },
            ),
            AgentAction(
                "experiment.screen",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "screen_plan_ref": "screen:offline_hft@v1",
                    "idempotency_key": "offline-hft-batch-proxy",
                },
            ),
            AgentAction(
                "hft.replay",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "batch_evidence_id": "$event[1].evidence_id",
                    "replay_plan_ref": "replay:offline_l1@v1",
                    "idempotency_key": "offline-hft-replay",
                },
            ),
            AgentAction(
                "hft.simulate",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "replay_evidence_id": "$event[2].evidence_id",
                    "simulation_plan_ref": "simulation:offline_l1@v1",
                    "idempotency_key": "offline-hft-simulation",
                },
            ),
            AgentAction(
                "experiment.evaluate",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "level": "selection",
                    "evidence_refs": ["$event[1].evidence_id"],
                    "reason": "batch proxy, replay, and execution gates passed",
                    "idempotency_key": "offline-hft-selection",
                },
            ),
            AgentAction(
                "candidate.decide",
                {
                    "candidate_id": "$event[0].candidate_id",
                    "action": "request_promotion",
                    "evidence_refs": [
                        "$event[2].evidence_id",
                        "$event[3].evidence_id",
                        "$event[4].evidence_id",
                    ],
                    "reasoning_summary": "selection, replay, and execution Evidence passed",
                    "next_hypothesis_delta": None,
                    "confidence": "high",
                    "idempotency_key": "offline-hft-promotion",
                },
            ),
            AgentAction(
                "research.finish",
                {
                    "state": "completed",
                    "reason": "governed HFT conformance flow complete",
                    "idempotency_key": "offline-hft-finish",
                },
            ),
        ]
    )
    outcome = ResearchOrchestrator(
        gateway,
        agent,
        run["id"],
        max_rounds=9,
        no_improvement_limit=4,
    ).run()
    facts = gateway.call(
        "report.generate", {"api_version": "1.0", "run_id": run["id"]}
    )
    if not isinstance(facts, dict):
        raise TypeError("report.generate must return an object")
    replay, simulation = assert_golden_outcome(outcome, facts)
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
                "succeeded_experiments": len(facts["experiments"]),
                "evidence_records": len(facts["evidence"]),
                "replay_emissions": replay["emission_count"],
                "valid_replay_samples": replay["valid_samples"],
                "simulation_orders": simulation["order_count"],
                "simulation_fills": simulation["fill_count"],
                "fill_ratio": simulation["metrics"]["fill_ratio"],
                "budget": facts["budget"],
                "report": str(artifacts.research_report),
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
