from __future__ import annotations

from pathlib import Path

import pytest

from factor_harness import (
    BudgetExceededError,
    EvaluationPlanBuilder,
    LabelBuilder,
    ResearchClient,
    SplitPlanBuilder,
    content_hash,
    error_details,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


def test_label_split_and_evaluation_builders_use_rust_contracts() -> None:
    label = LabelBuilder(
        "forward_close",
        clock="bar",
        observation_price={"kind": "close"},
        horizon={"kind": "event_count", "count": 1},
        target_price={"kind": "close"},
    )
    validated_label = label.build()
    assert validated_label.content_hash.startswith("blake3:")
    values = label.compute(
        [
            {
                "instrument_id": 1,
                "event_time": "2026-08-14T01:30:00Z",
                "session_id": 1,
                "close": 10.0,
                "bid": 9.9,
                "ask": 10.1,
                "microprice": 10.0,
            },
            {
                "instrument_id": 1,
                "event_time": "2026-08-14T01:31:00Z",
                "session_id": 1,
                "close": 11.0,
                "bid": 10.9,
                "ask": 11.1,
                "microprice": 11.0,
            },
        ]
    )
    assert abs(values[0]["value_f64"] - 0.1) < 1e-12

    segment = lambda start, end, visibility: {  # noqa: E731
        "ranges": [{"start": start, "end": end}],
        "visibility": visibility,
    }
    split = SplitPlanBuilder(
        "walk_forward",
        calendar_ref="calendar:xshg@v1",
        segments={
            "exploration": segment("2020-01-01", "2021-01-01", "full_metrics"),
            "selection": segment("2021-01-01", "2022-01-01", "policy_filtered"),
            "locked_test": segment("2022-01-01", "2023-01-01", "release_summary"),
        },
        walk_forward={
            "enabled": True,
            "train_duration": "100trading_days",
            "validation_duration": "20trading_days",
            "step": "20trading_days",
        },
        purge="5trading_days",
        embargo="5trading_days",
    ).build()
    assert split.content_hash.startswith("blake3:")

    evaluation = EvaluationPlanBuilder(
        "screen",
        label_spec_ref="label:forward_close@v1",
        sample_policy={"minimum_coverage": 0.9, "minimum_samples": 100},
        metrics=[{"id": "rank_ic@1"}],
        hard_gates=[{"metric": "rank_ic@1", "op": ">", "value": 0.01}],
    ).build()
    assert evaluation.content_hash.startswith("blake3:")


def test_local_client_owns_idempotent_experiment_state(tmp_path) -> None:
    client = ResearchClient.local(tmp_path)
    snapshots = client.materialize_golden_snapshots(REPOSITORY_ROOT / "fixtures/market")
    snapshot_id = snapshots["snapshot_set"]["manifest"]["snapshot_id"]
    assert client.snapshot_set(snapshot_id)["state"] == "sealed"
    member_id = snapshots["snapshot_set"]["manifest"]["members"][0]["snapshot_id"]
    assert client.snapshot(member_id)["state"] == "sealed"
    run = client.create_run(
        {
            "objective_hash": content_hash({"objective": "test"}),
            "policy_hash": content_hash({"policy": "test"}),
            "snapshot_id": snapshot_id,
            "budget": {
                "experiments": 2,
                "candidates": 2,
                "scan_bytes": 1000,
                "cpu_seconds": 10,
                "wall_seconds": 60,
            },
            "actor": "pytest",
            "trace_id": "trace-run",
            "idempotency_key": "run-1",
        }
    )
    plan_hash = content_hash({"plan": "test"})
    candidate = client.create_candidate(
        {
            "run_id": run["id"],
            "factor_spec_hash": content_hash({"factor": "test"}),
            "family_fingerprint": content_hash({"family": "test"}),
            "plan_hash": plan_hash,
            "actor": "pytest",
            "trace_id": "trace-candidate",
            "idempotency_key": "candidate-1",
        }
    )
    request = {
        "descriptor": {
            "run_id": run["id"],
            "candidate_id": candidate["id"],
            "snapshot_id": snapshot_id,
            "split_plan_hash": content_hash({"split": "test"}),
            "evaluation_plan_hash": content_hash({"evaluation": "test"}),
            "simulation_policy_hash": None,
            "engine_build_id": "python-test",
            "plan_hash": plan_hash,
            "view": "exploration",
        },
        "reserve": {"experiments": 1, "scan_bytes": 100, "cpu_seconds": 1},
        "trace_id": "trace-experiment",
        "idempotency_key": "screen-1",
    }
    first = client.screen(request)
    second = client.screen(request)
    assert first.id == second.id
    assert client.status(first.id).state == "pending"
    assert client.report(first.id).data["budget"]["reserved"]["experiments"] == 1
    cancelled = client.cancel(
        first.id,
        reason="test complete",
        actor="pytest",
        idempotency_key="cancel-1",
    )
    assert cancelled.state == "cancelled"
    assert client.report(first.id).data["budget"]["reserved"]["experiments"] == 0
    client.create_candidate(
        {
            "run_id": run["id"],
            "factor_spec_hash": content_hash({"factor": "second"}),
            "family_fingerprint": content_hash({"family": "second"}),
            "plan_hash": content_hash({"plan": "second"}),
            "actor": "pytest",
            "trace_id": "trace-candidate-second",
            "idempotency_key": "candidate-2",
        }
    )
    with pytest.raises(BudgetExceededError) as captured:
        client.create_candidate(
            {
                "run_id": run["id"],
                "factor_spec_hash": content_hash({"factor": "third"}),
                "family_fingerprint": content_hash({"family": "third"}),
                "plan_hash": content_hash({"plan": "third"}),
                "actor": "pytest",
                "trace_id": "trace-candidate-third",
                "idempotency_key": "candidate-3",
            }
        )
    assert captured.value.code == "BUDGET_EXCEEDED"
    assert captured.value.category == "budget"
    assert captured.value.retryable is False
    assert len(captured.value.trace_id) == 36
    assert "next_step" in error_details(captured.value)
