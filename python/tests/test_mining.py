from __future__ import annotations

from factor_harness import FactorBuilder, MiningClient, content_hash


def factor_spec() -> dict[str, object]:
    builder = FactorBuilder(
        "parameter_search",
        "research.mining",
        clock={"kind": "bar", "interval": "1d", "phase": "close"},
    )
    bars = builder.input("bars", "dataset:bars_1d@v1", ["close_units"])
    window = builder.parameter("window", "int", 2)
    returns = builder.op("return@1", bars.field("close_units"), periods=window)
    return builder.build(returns, unit="return", warmup={"min_observations": 6})


def test_optimizer_and_typed_mutation_are_owned_by_rust() -> None:
    spec = factor_spec()
    batch = MiningClient.optimize(
        spec,
        {
            "schema_version": "1.0",
            "strategy": {"kind": "grid"},
            "domains": {"window": {"type": "int", "values": [1, 2, 3, 5]}},
            "max_trials": 3,
        },
    )
    assert len(batch["trials"]) == 3
    assert {trial["family_fingerprint"] for trial in batch["trials"]} == {
        batch["family_fingerprint"]
    }
    mutation = MiningClient.mutate(
        spec,
        {
            "schema_version": "1.0",
            "replacements": {"return@1": ["log_return@1"]},
            "max_variants": 1,
        },
    )
    assert mutation["accepted"][0]["to_operator"] == "log_return@1"


def test_novelty_graph_and_residualization() -> None:
    first = content_hash({"factor": "first"})
    duplicate = content_hash({"factor": "duplicate"})
    independent = content_hash({"factor": "independent"})
    series = [
        {"factor_id": first, "values": [1.0, 2.0, 3.0, 4.0]},
        {"factor_id": duplicate, "values": [2.0, 4.0, 6.0, 8.0]},
        {"factor_id": independent, "values": [1.0, -1.0, 1.0, -1.0]},
    ]
    report = MiningClient.analyze_novelty(series, threshold=0.95)
    assert len(report["edges"]) == 1
    assert len(report["clusters"]) == 2
    residual = MiningClient.residualize(
        series,
        target=duplicate,
        controls=[first],
        ridge_lambda=1.0e-9,
    )
    assert max(abs(value) for value in residual["values"]) < 1.0e-8


def test_walk_forward_model_does_not_fit_validation_rows() -> None:
    first = content_hash({"factor": "a"})
    second = content_hash({"factor": "b"})

    def row(day: int, label: float) -> dict[str, object]:
        return {
            "observation_time": f"2026-08-0{day}T00:00:00Z",
            "features": {first: float(day), second: float(day * 2)},
            "label": label,
        }

    request = {
        "schema_version": "1.0",
        "method": {"kind": "ridge", "lambda": 0.1},
        "preprocessing": {"zscore": True, "missing": "mean"},
        "dataset": {
            "source_artifact_hash": content_hash({"artifact": "factors"}),
            "split_plan_hash": content_hash({"split": "selection"}),
            "view": "selection",
            "rows": [row(1, 3.0), row(2, 6.0), row(3, 9.0), row(4, -999.0)],
        },
    }
    result = MiningClient.fit_walk_forward(
        request,
        [
            {
                "fold_id": "fold_1",
                "train_start": "2026-08-01T00:00:00Z",
                "train_end": "2026-08-04T00:00:00Z",
                "validation_start": "2026-08-04T00:00:00Z",
                "validation_end": "2026-08-05T00:00:00Z",
            }
        ],
    )
    assert result["models"]["fold_1"]["training_row_count"] == 3
    assert len(result["predictions"]["fold_1"]) == 1
