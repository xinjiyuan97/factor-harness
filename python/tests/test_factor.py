from __future__ import annotations

import pytest

from factor_harness import Expr, FactorBuilder, compile_factor


def momentum_builder() -> tuple[FactorBuilder, Expr]:
    builder = FactorBuilder(
        "momentum_20d",
        "research.equity",
        clock={"kind": "bar", "interval": "1d", "phase": "close"},
        universe_ref="universe:tradable@v1",
    )
    bars = builder.input("bars", "dataset:bars_1d@v1", ["close_units"])
    periods = builder.parameter("periods", "int", 20)
    returns = builder.op("return@1", bars.field("close_units"), periods=periods)
    return builder, builder.op("rank_cs@1", returns)


def test_builder_generates_a_rust_compilable_plan() -> None:
    builder, root = momentum_builder()
    spec = builder.build(
        root,
        domain="cross_section",
        warmup={"min_observations": 21},
    )
    plan = compile_factor(spec)
    assert plan["required_history"]["observations"] == 20
    assert plan["inferred_warmup_observations"] == 21
    assert plan["barriers"][0]["kind"] == "universe_cross_section"
    assert plan["plan_hash"].startswith("blake3:")


def test_builder_rejects_cross_builder_expression_mix() -> None:
    left, expression = momentum_builder()
    right = FactorBuilder(
        "other",
        "research.equity",
        clock={"kind": "bar", "interval": "1d", "phase": "close"},
    )
    with pytest.raises(ValueError, match="different builders"):
        right.op("abs@1", expression)

    assert left is not right
