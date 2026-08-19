# Factor Harness Python

Python research and Agent orchestration interface backed by the Factor Harness Rust core.

`FactorBuilder` only emits the constrained FactorSpec DSL. Type, unit, time, leakage,
history, resource, and plan-identity checks all run in Rust.

```python
from factor_harness import FactorBuilder, compile_factor

factor = FactorBuilder(
    "momentum_20d",
    "research.equity",
    clock={"kind": "bar", "interval": "1d", "phase": "close"},
    universe_ref="universe:tradable@v1",
)
bars = factor.input("bars", "dataset:bars_1d@v1", ["close_units"])
periods = factor.parameter("periods", "int", 20)
returns = factor.op("return@1", bars.field("close_units"), periods=periods)
rank = factor.op("rank_cs@1", returns)
plan = compile_factor(factor.build(rank, domain="cross_section"))
```

`ResearchClient` delegates state to Rust. Its snapshot APIs are `register_snapshot`,
`register_snapshot_set`, `snapshot`, and `snapshot_set`; `materialize_golden_snapshots` is a
fixture-only convenience. Promotion results are queryable with `factor_version` and
`factor_versions`, while `transition_factor_version` performs governed deprecate/archive changes
without altering semantic identity.

Rust failures surface as `FactorHarnessError` subclasses (`ValidationError`,
`AuthorizationError`, `BudgetExceededError`, `ConflictError`, `NotFoundError`,
`DataQualityError`, `ExecutionError`, `StorageError`, `InternalError`). Each carries a stable code,
category, retryability flag, trace ID, and safe JSON details with impact and next step.

`generate_research_report` formats Rust-owned facts into a complete attempt index, run-scoped
audit manifest, failure taxonomy, and the `promotion-pareto@1` frontier. Python does not recompute
metrics or omit dominated/failed attempts.

## Model adapters and Skills

`StructuredModelAdapter` supplies one exact Tool contract and an optional immutable Skill Snapshot
to a model, then accepts exactly one `{tool, request}` JSON action. The action still travels through
the Rust `AgentGateway`; a model or Skill never owns capabilities, budgets, Evidence, or promotion.

```python
import os

from factor_harness import (
    AgentToolCatalog,
    OpenAICompatibleBackend,
    SkillRegistry,
    StructuredModelAdapter,
)

catalog = AgentToolCatalog.from_path("../schemas/agent-tool-request.schema.json")
registry = SkillRegistry.from_directory("../skills")
snapshot = registry.snapshot(["price-momentum@1.0.0"])
backend = OpenAICompatibleBackend(
    base_url=os.environ["MODEL_BASE_URL"],
    model=os.environ["MODEL_NAME"],
    api_key_env="MODEL_API_KEY",
)
adapter = StructuredModelAdapter(
    backend,
    tool_catalog=catalog,
    skills=snapshot,
    granted_capabilities=gateway.capabilities,
)
```

Use `CallableModelBackend` to wrap Claude or another vendor SDK without introducing a second Agent
protocol. `SkillRegistry` loads strict `skill.json` manifests, rejects same-version content
conflicts, selects latest versions deterministically, and freezes selected Skills into a Rust-hashed
snapshot. Skills are prompt guidance plus model-side tool allowlists, not executable plugins.

Low-level `ResearchClient.decide` is intentionally limited to non-promotion decisions.
`request_promotion` must travel through the capability-gated `AgentGateway`, which obtains and
atomically consumes a Rust-owned promotion authorization.

News and policy preflight uses `information_store_hash`, `query_information_events`,
`summarize_information_events`, and `materialize_information_feature`. They are JSON conveniences around the Rust PIT store; production
history remains in sealed Arrow/Parquet snapshots. `AgentGateway.local` accepts optional
`information_summary_sources`, and the `information.summary` tool exposes only a policy-owned,
Snapshot-Set-bound aggregate rather than raw headlines or model signals.
