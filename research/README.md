# Research scripts

`run_offline_agent.py` executes the deterministic Agent conformance loop without a model or
network dependency. It is intended to validate orchestration and governance, not to claim a
market-valid factor result.

From `python/`:

```bash
uv run python ../research/run_offline_agent.py --workspace /tmp/factor-harness-offline
uv run python ../research/run_offline_mining_agent.py --workspace /tmp/factor-harness-mining
uv run python ../research/run_offline_hft_agent.py --workspace /tmp/factor-harness-hft
```

The workspace receives SQLite metadata/memory, verified Parquet artifacts, audit facts, and a
report directory. Production research should replace `executor_mode="conformance"` with the
normal async executor connected to sealed market snapshots.

The report directory includes `attempt_index.json` (all candidates, experiments, worker attempts,
optimizer trials, and experiment reuse), `pareto_frontier.json` (policy plus per-candidate
dimensions), Evidence/failure/audit indexes, and the fact-labelled Markdown summary.

Each example first asks Rust to materialize and byte-verify the checked-in datasets, registers the
four sealed manifests, and binds the Run to one immutable Data Snapshot Set. Every artifact records
that set's real manifest hash. A successful promotion also registers one immutable Factor Version
with Decision, Evidence, Experiment, snapshot-set, policy, engine, and artifact lineage.

`run_offline_mining_agent.py` exercises the full governed M5 flow: persisted typed parameter
search, Evidence-driven successive halving, verified-artifact novelty/clustering/residualization,
training-only Ridge fit, model/turnover/cost artifact publication, model selection, and promotion.
Every generated trial is retained; raw factor series, labels, feature matrices, scores, and model
coefficients never enter through an Agent request.

`run_offline_hft_agent.py` exercises the governed M6 path: batch proxy Evidence, deterministic L1
replay, high-frequency labels, replay-bound execution simulation, selection, and promotion. The
script is also an executable conformance gate: it requires exactly seven rounds, four succeeded
experiments/four healthy Evidence records, 10 replay emissions with 9 valid samples, 3/3 filled
orders, fill ratio 1.0, and zero reserved budget. Events, orders, latency, fees, fills, and scores
remain inside trusted Rust plans/executors and never enter an Agent tool request.
