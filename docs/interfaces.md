# 接口规范

## 1. 接口分层

系统暴露四类接口：

1. Rust domain/service traits：模块间稳定边界。
2. Python SDK：研究者和 Agent orchestrator 的主要客户端。
3. Agent Tool API：最小权限、JSON Schema 驱动的自动研究工具。
4. Worker Protocol：P1 远程执行器内部接口，不直接暴露给 Agent。

P0 的 Python 和 CLI 可以在进程内调用 Rust façade，但必须经过与远程模式相同的 application service 和 policy，不能建立本地旁路。

## 2. 通用约定

### IDs

- 状态对象使用 UUIDv7 字符串。
- 内容对象使用 `blake3:<hex>`。
- API 不接受调用方自造的 succeeded state、Evidence ID 或 Factor Version ID。

### Versioning

- 所有 request/response 含 `api_version`，P0 为 `1.0`。
- minor 版本只能增加 optional 字段或 enum 的可忽略扩展。
- major 不兼容；server 必须拒绝未知 major。
- JSON 中时间使用 RFC 3339 纳秒 UTC，duration 使用整数纳秒或规范 duration 字符串。

### Idempotency

有副作用的创建接口接受 `idempotency_key`。相同 key + 相同 canonical request 返回原对象；相同 key + 不同 request 返回 `CONFLICT_IDEMPOTENCY_KEY`。

### Pagination

列表接口使用 opaque `cursor` 和 `limit`，不使用 offset。默认 50，最大 500。

### Async states

长任务立即返回 `job_id`/`experiment_id`。不同对象使用各自的状态枚举，不能混用：

```text
ResearchRun = created | validating | running | awaiting_approval | paused |
              completed | budget_exhausted | cancelling | cancelled | failed
Experiment  = pending | running | succeeded | failed | cancelled
Job         = pending | running | succeeded | failed | cancelled
```

## 3. Rust Domain Traits

以下签名是边界示意；实现时可为 async trait、泛型或 object-safe façade，但语义不能改变。

### DatasetCatalog

```rust
pub trait DatasetCatalog: Send + Sync {
    fn describe(&self, dataset: &DatasetRef) -> Result<DatasetDescriptor>;
    fn snapshot(&self, id: SnapshotId) -> Result<DataSnapshot>;
    fn scan(&self, request: ScanRequest) -> Result<Box<dyn RecordBatchStream>>;
    fn validate_snapshot(&self, id: SnapshotId) -> Result<QualityReport>;
}
```

`ScanRequest` 只能由授权的 Experiment Planner 创建，不能接受 Agent 传入的文件 path。

### InformationEventStore

```rust
impl InformationEventStore {
    fn new(
        events: Vec<InformationEvent>,
        links: Vec<EventEntityLink>,
        signals: Vec<EventSignal>,
    ) -> Result<Self, InformationError>;
    fn content_hash(&self) -> ContentHash;
    fn query(&self, request: &EventQuery) -> Result<Vec<VisibleInformationEvent>, InformationError>;
    fn summarize(&self, request: &EventQuery) -> Result<EventSummary, InformationError>;
    fn materialize(
        &self,
        plan: &EventFeaturePlan,
        points: &[EventDecisionPoint],
    ) -> Result<Vec<MaterializedEventFeature>, InformationError>;
}
```

Store 在创建时验证连续修订、published/received/available 时钟、撤稿终态、实体关联延迟、信号
input content hash、extractor identity 和有限数值。`query` 总是先按 decision time 选择最新修订；
`materialize` 支持 count/sum/mean/max_abs/exponential_decay、政策 announced/effective timing，
并固化 plan hash。

### FactorCompiler

```rust
pub trait FactorCompiler: Send + Sync {
    fn compile(
        &self,
        spec: FactorSpec,
        registry: &OperatorRegistrySnapshot,
        limits: &CompileLimits,
    ) -> Result<CompiledFactor, CompileDiagnostics>;
}
```

### Executor

```rust
pub trait Executor: Send + Sync {
    fn submit(&self, descriptor: ExecutionDescriptor) -> Result<JobHandle>;
    fn status(&self, job: JobId) -> Result<JobStatus>;
    fn cancel(&self, job: JobId, reason: CancelReason) -> Result<CancelReceipt>;
    fn resume(&self, job: JobId) -> Result<JobHandle>;
}
```

Batch 与 Replay 分别实现该接口；descriptor 中的 execution domain 决定路由。

### Evaluator

```rust
pub trait Evaluator: Send + Sync {
    fn evaluate(
        &self,
        factor: ArtifactRef,
        labels: ArtifactRef,
        plan: EvaluationPlan,
    ) -> Result<EvidenceBundle>;
}
```

### Mining Engine

```rust
pub trait MiningEngine: Send + Sync {
    fn optimize(&self, base: FactorSpec, plan: SearchPlan) -> Result<SearchBatch>;
    fn mutate(&self, base: FactorSpec, plan: MutationPlan) -> Result<MutationBatch>;
    fn novelty(&self, factors: &[FactorSeries], threshold: f64) -> Result<NoveltyReport>;
    fn fit_model(&self, request: ModelFitRequest) -> Result<ModelArtifact>;
}
```

Optimizer 只生成不可变 trial；trial 必须在执行前登记，不能由 Agent 自己逐参数循环后只上报最优值。`locked_test` 不是合法训练 view；walk-forward 的 train/validation 半开范围由 Harness 明确传入。

### ExperimentStore

```rust
pub trait ExperimentStore: Send + Sync {
    fn register_data_snapshot(&self, request: RegisterDataSnapshot) -> Result<RegisteredDataSnapshot>;
    fn register_data_snapshot_set(&self, request: RegisterDataSnapshotSet) -> Result<RegisteredDataSnapshotSet>;
    fn create_run(&self, request: CreateRun) -> Result<ResearchRun>;
    fn budget_state(&self, run_id: ObjectId) -> Result<BudgetState>;
    fn create_experiment(&self, grant: AccessGrant, request: CreateExperiment) -> Result<Experiment>;
    fn begin_attempt(&self, request: BeginAttempt) -> Result<ExperimentAttempt>;
    fn commit_result(&self, request: CommitResult) -> Result<Experiment>;
    // Non-promotion decisions only; low-level promotion attempts are rejected.
    fn append_decision(&self, decision: Decision) -> Result<DecisionId>;
    // Trusted Rust Policy/Gateway call; not exposed as a CLI/Python request payload.
    fn append_promotion_decision(
        &self,
        decision: Decision,
        authorization: PromotionAuthorization,
    ) -> Result<DecisionId>;
    fn get_factor_version(&self, id: ObjectId) -> Result<FactorVersion>;
    fn transition_factor_version(&self, request: TransitionFactorVersion) -> Result<FactorVersion>;
}
```

预算 reserve、最终状态和审计记录需要事务一致性。`CreateRun.snapshot_id` 是已注册的 Data
Snapshot Set ID；创建 Run 或 Experiment 时都会重验 set health。`request_promotion` 的 Decision、
Factor Version、Candidate projection 和审计属于一个事务。
`PromotionAuthorization` 绑定 Run/Candidate、`promotion-pareto@1`、排序后的 frontier 和 promotion
state hash。Gateway 在计算前后读取 state hash，Experiment Service 在 `IMMEDIATE` transaction
内第三次校验；并发新增/失效 Evidence 或 Candidate/Model 变化会返回 `STATE_CONFLICT`。低层
`fh experiment decide` / `ResearchClient.decide` 不能提交 `request_promotion`。

### ArtifactStore

```rust
pub trait ArtifactStore: Send + Sync {
    fn put_staged(&self, meta: ArtifactMeta, bytes: ByteStream) -> Result<StagedArtifact>;
    fn commit(&self, staged: StagedArtifact, expected_hash: ContentHash) -> Result<ArtifactRef>;
    fn open(&self, reference: ArtifactRef) -> Result<ByteStream>;
    fn verify(&self, reference: ArtifactRef) -> Result<VerificationResult>;
}
```

## 4. Python SDK

### 4.1 安装与导入

Rust extension 由 maturin 构建，Python package 对研究者暴露稳定高层 API：

```python
from factor_harness import ResearchClient, ResearchObjective, FactorSpec
```

不建议用户直接导入 `_factor_harness_native`。

### 4.2 创建研究任务

```python
client = ResearchClient.local("./workspace")

objective = ResearchObjective.from_yaml("research/objectives/intraday_reversal.yaml")

run = client.research.start(
    objective=objective,
    agent=my_agent_adapter,
    idempotency_key="intraday-reversal-2026-08-14",
)

for event in run.events():
    print(event.kind, event.summary)

report = run.wait().report()
```

`agent` 是 Python 控制层的模型适配器；所有 tool call 仍由 Rust Tool Gateway 验证。

### 4.3 手工构造因子

```python
from factor_harness import factor, ops as f

spec = factor(
    name="momentum_20d",
    namespace="research.equity",
    clock="1d@close",
    universe="universe:tradable@v1",
    value=f.rank_cs(f.returns(f.input("bars.close"), periods=20)),
    decision_delay="0ns",
)

compiled = client.factors.compile(spec)
experiment = client.experiments.screen(
    run_id=run.id,
    candidate=compiled.candidate_id,
)
```

Python expression builder 只生成 FactorSpec，不在 Python 中执行数学。

### 4.4 查询结果

```python
evidence = client.evidence.get(experiment.evidence_id)
summary = evidence.metrics.to_pandas()       # 小型指标表
samples = evidence.open_arrow("deciles")    # Arrow 数据，按需读取
```

大型数据默认返回 Arrow reader 或 artifact reference，不自动转 pandas。

### 4.5 多因子挖掘

```python
from factor_harness import MiningClient

batch = MiningClient.optimize(factor_spec, mining_plan)
novelty = MiningClient.analyze_novelty(factor_series, threshold=0.85)
model = MiningClient.fit_walk_forward(model_request, folds)
```

`MiningClient` 只序列化任务级 JSON。family identity、随机种子、successive-halving 晋级、相关性、残差化、预处理和模型拟合全部在 Rust 中完成。当前公开方法为 `optimize`、`mutate`、`analyze_novelty`、`residualize`、`fit_model`、`fit_walk_forward`。

### 4.6 Snapshot、Run 与 Factor Version

当前本地 API 直接由 `ResearchClient` 暴露，所有验证和状态修改仍在 Rust：

```python
snap = client.register_snapshot(manifest, idempotency_key="snapshot-bars-v1")
snap_set = client.register_snapshot_set(set_manifest, idempotency_key="snapshot-set-v1")
run = client.create_run({
    "snapshot_id": snap_set["manifest"]["snapshot_id"],
    "budget": {
        "experiments": 250,
        "candidates": 100,
        "scan_bytes": 200_000_000_000,
        "cpu_seconds": 72_000,
        "wall_seconds": 21_600,
    },
    # objective/policy hashes and idempotency metadata omitted here
})

versions = client.factor_versions(run["id"])
version = client.factor_version(versions[0]["id"])
client.transition_factor_version(
    version["id"], state="deprecated", reason="superseded",
    actor="research-admin", trace_id="release-42", idempotency_key="deprecate-42",
)
```

`materialize_golden_snapshots(source_dir)` 只用于 checked-in fixture/conformance；生产入口是
manifest 注册，不允许 Agent 提交路径。

### 4.7 Exception hierarchy

```text
FactorHarnessError
├── ValidationError
├── AuthorizationError
├── BudgetExceededError
├── ConflictError
├── NotFoundError
├── DataQualityError
├── ExecutionError
├── StorageError
└── InternalError
```

这些 native exception 为兼容既有调用也继承 `ValueError`。每个 exception 暴露 `code`、
`category`、`trace_id`、`retryable`、`details_json` 和完整 `envelope_json`；
`factor_harness.error_details(error)` 将权限过滤后的 details 解码为 dict。CLI 失败时在 stderr
输出同结构 JSON，包含 `impact` 与 `next_step`，stdout 不混入错误文本。

### 4.8 新闻与政策事件

```python
visible = query_information_events(events, links, signals, request)
summary = summarize_information_events(events, links, signals, request)
store_hash = information_store_hash(events, links, signals)
features = materialize_information_feature(events, links, signals, plan, decision_points)
```

这三个 JSON API 用于小规模 preflight 和研究脚本，全部调用 Rust 语义。生产批量数据必须进入
sealed Snapshot/Arrow 执行链，不能经 Python 逐行重算。`AgentGateway.local(...)` 可接收
`information_summary_sources`；每个 source 包含 snapshot-bound `InformationSummaryPlan` 和
本地/conformance 事件事实，生产适配器应从该 Snapshot 构建同一内容身份。

### 4.9 模型 Adapter 与 Skill Registry

```python
import os

from factor_harness import (
    AgentToolCatalog,
    OpenAICompatibleBackend,
    SkillRegistry,
    StructuredModelAdapter,
)

catalog = AgentToolCatalog.from_path("schemas/agent-tool-request.schema.json")
registry = SkillRegistry.from_directory("skills")
skill_snapshot = registry.snapshot(["news-policy-event@1.0.0"])

backend = OpenAICompatibleBackend(
    base_url=os.environ["MODEL_BASE_URL"],
    model=os.environ["MODEL_NAME"],
    api_key_env="MODEL_API_KEY",
)
adapter = StructuredModelAdapter(
    backend,
    tool_catalog=catalog,
    skills=skill_snapshot,
    granted_capabilities=gateway.capabilities,
)
```

`AgentToolCatalog` 固化模型看到的 `fh.agent-tool-request` 契约及 hash；
`OpenAICompatibleBackend` 连接 hosted/local Chat Completions Endpoint，默认请求 strict JSON Schema
响应。Claude 或其他 SDK 使用 `CallableModelBackend` 包装成同一个 `ModelBackend` 协议。

`SkillRegistry.from_directory` 只由受信配置加载 `skill.json`，拒绝目录逃逸、未知字段、非法
version/capability 和同版本内容冲突。`SkillSnapshot` 是显式选择的一组不可变 manifest，向模型
提供 instructions、allowed tools 和 resource refs，但不能调用 Gateway 或授予 capability。

模型输出必须严格为一个 `{tool, request}`。Adapter 返回的 `AgentAction.metadata` 与随后
`ResearchEvent.agent_metadata` 包含 provider/model/response ID、Tool Contract hash 和 Skill Snapshot
hash；它们是 Python 控制层 trace，不能替代 Rust AuditEvent 或 Evidence lineage。

## 5. Agent Tool API

Agent tools 使用 transport-neutral JSON Schema 定义。P0 可作为 Python callable/in-process tools，P1 可以通过 JSON-RPC 2.0 或 MCP-compatible façade 暴露；无论 transport 如何，operation 名称和 schema 保持一致。

### 5.1 `research.get_context`

请求：

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "focus": ["budget", "frontier", "recent_failures", "operator_catalog"]
}
```

响应只包含授权摘要、剩余预算、context digest、近期结构化记忆，以及 Rust 根据当前 healthy、
passing selection Evidence 计算的 `pareto_frontier` / `pareto_candidates`。`pareto_policy.version`
固定为 `promotion-pareto@1`，同时公开指标优先级、缺失值策略和 maximize/minimize 方向；不返回
数据路径或 locked split 边界，也不接受 Agent 上传维度值或总分。

### 5.2 `catalog.describe`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "dataset_ref": "dataset:trades@v1",
  "include": ["schema", "quality_summary", "coverage_summary"]
}
```

原始样本预览是独立 capability，默认关闭；汇总结果按政策做行数和精度限制。

### 5.2a `information.summary`

Capability：`catalog:read_summary`。Agent 只能引用 policy-owned summary plan：

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "summary_plan_ref": "information-summary:earnings_and_policy@v1"
}
```

响应包含 `snapshot_set_id`、`event_store_hash` 和按 domain/category/source/status 聚合的 Event
Summary，不返回 headline、正文或单事件 signal。Plan 预先固定 decision time、publication range、
domain/category/source/entity filters、撤稿策略和 limit；request 中注入日期、实体、原始行、模型或
去重参数会因未知字段被拒绝。Plan 的 Snapshot Set 必须等于 Research Run 绑定的 set，事件 Store
的 canonical hash 必须等于 plan 中的 hash。

### 5.3 `memory.search`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "query": {
    "mechanism_tags": ["order-flow", "reversal"],
    "horizon": "30s",
    "inputs": ["trades", "quotes"]
  },
  "limit": 20
}
```

响应返回 hypothesis/candidate/evidence/decision 摘要和授权引用。

### 5.4 `candidate.compile`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "hypothesis": {
    "mechanism": "...",
    "expected_sign": "negative",
    "horizon": "30s",
    "regime": ["liquid"],
    "falsification": "selection IC sign is non-negative"
  },
  "factor_spec": {},
  "idempotency_key": "agent-turn-17-candidate-1"
}
```

响应：

```json
{
  "candidate_id": "0198...",
  "state": "compiled",
  "factor_spec_hash": "blake3:...",
  "family_fingerprint": "blake3:...",
  "plan_hash": "blake3:...",
  "diagnostics": [],
  "estimated_resources": {
    "scan_bytes": 1200000000,
    "state_bytes_per_instrument": 256
  },
  "similar_candidates": []
}
```

### 5.5 `mining.optimize`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "base_factor_spec": {},
  "search_plan": {
    "schema_version": "1.0",
    "strategy": {"kind": "successive_halving", "seed": 42, "reduction_factor": 3, "min_resource": 20, "max_resource": 180},
    "domains": {"window": {"type": "int", "values": [5, 10, 20, 60]}},
    "max_trials": 12
  },
  "screen_plan_ref": "screen:default_hf@v1",
  "idempotency_key": "study-family-a-1"
}
```

需要 `mining:optimize` capability。Tool 先原子登记 study 和全部 typed trials，再按预算创建
Candidate/Experiment；参数类型、family fingerprint、seed、trial identity 和 `rank_ic@1`
objective 均由 Rust 校验。request 拒绝 path、SQL、日期、inline split 和调用方分数。预算耗尽时
未调度 trial 仍保留为 `planned`/`candidate_ready`，study 进入 `budget_exhausted`。

### 5.6 `mining.advance`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "study_id": "0198...",
  "expected_current_rung": 0,
  "screen_plan_ref": "screen:default_hf@v1",
  "idempotency_key": "study-family-a-rung-0"
}
```

需要 `mining:optimize` capability。只有当前 rung 全部 terminal 后才会从 healthy Executor
Evidence 提取 objective 并晋级；`expected_current_rung` 与幂等键阻止重放导致重复 rung。

### 5.7 `mining.analyze_novelty`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "study_id": "0198...",
  "novelty_plan_ref": "novelty:default_hf@v1",
  "idempotency_key": "study-family-a-novelty"
}
```

需要 `mining:analyze` capability。只能分析 completed study；Harness 从 final-rung succeeded
Experiment 解析 attempt 和 deterministic manifest URI，重验所有输出，再按
`(instrument_id,event_time)` 对齐。Agent 不能上传 raw series、阈值或 residual 参数；这些来自
版本化 `NoveltyPlan`。响应只返回 cluster、score 和 Evidence/artifact ID，不返回原始因子行。

### 5.8 `mining.fit_model`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "study_id": "0198...",
  "model_plan_ref": "model:ridge_default@v1",
  "idempotency_key": "study-family-a-ridge"
}
```

需要 `mining:fit_model` capability。每个 final-rung component 必须已有 passing healthy novelty
Evidence。method、preprocessing、cost bps 和 hard gates 全部来自版本化 `ModelPlan`；Harness
内部读取 verified factor/label artifacts，注册不可变 `ModelCandidate`，并在一个 manifest 中
原子发布 `model_artifact` 与 `combination_evaluation`。响应只暴露 Candidate、Evidence、manifest、
model/component hash 和成本摘要。

### 5.9 `experiment.screen`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "candidate_id": "0198...",
  "screen_plan_ref": "screen:default_hf@v1",
  "idempotency_key": "screen-0198..."
}
```

Agent 不能传入日期、split、标签或 metric list；这些从 Research Objective 和 policy 解析。

响应返回 async Experiment handle：

```json
{
  "experiment_id": "0198...",
  "job_id": "0198...",
  "state": "pending",
  "reserved_budget": {"scan_bytes": 1200000000, "experiments": 1}
}
```

### 5.10 `hft.replay`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "candidate_id": "0198...",
  "batch_evidence_id": "0198...",
  "replay_plan_ref": "replay:conservative_l1@v1",
  "idempotency_key": "replay-0198..."
}
```

需要 `hft:replay` capability。候选必须恰好使用一个 `dataset:trades@v1` 或
`dataset:quotes@v1` 输入，并先有
同 run/candidate 的 passing batch proxy Evidence。`replay_plan_ref` 解析为 policy-owned
`HftReplayPlan`，其中固化 ReplayPolicy、sessions、normalized events、LabelSpec、split、engine build、
资源预留和 hard gates；Agent 不能内联或覆盖其中任何字段。

成功响应只返回事实摘要与不可变身份：

```json
{
  "experiment_id": "0198...",
  "evidence_id": "0198...",
  "artifact_manifest_hash": "blake3:...",
  "replay_configuration_hash": "blake3:...",
  "processed_events": 10,
  "emission_count": 10,
  "label_count": 10,
  "valid_samples": 9,
  "correlation": -0.99
}
```

同一 manifest 原子发布 `factor_values`、`replay_emissions`、`replay_diagnostics`、
`replay_checkpoint`、`high_frequency_labels`、`replay_lineage` 和 `replay_summary`。Replay
Evidence 至少包含 coverage、prediction correlation、quality rate 和 determinism 指标。

### 5.11 `hft.simulate`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "candidate_id": "0198...",
  "replay_evidence_id": "0198...",
  "simulation_plan_ref": "simulation:conservative_l1@v1",
  "idempotency_key": "simulate-0198..."
}
```

需要 `hft:simulate` capability。`replay_evidence_id` 必须来自同候选的 healthy replay
Experiment，且其 verified artifact 必须包含 checkpoint 与 factor values。Policy-owned
`HftSimulationPlan` 固化 replay plan binding、SimulationPolicy、signal-to-order policy、预算和
所有 execution gates；SimulationPolicy 的 `replay_configuration_hash` 必须与 checkpoint 完全一致。

```json
{
  "experiment_id": "0198...",
  "evidence_id": "0198...",
  "artifact_manifest_hash": "blake3:...",
  "replay_evidence_id": "0198...",
  "order_count": 3,
  "fill_count": 3,
  "metrics": {
    "fill_ratio": 1.0,
    "turnover": 0.315,
    "fee_rate": 0.0001,
    "mean_slippage_bps": 194.17,
    "adverse_selection_bps": 0.0,
    "capacity_notional_units": 315000000000
  }
}
```

完整响应中的 `metrics` 还包含 submitted/filled order 与 quantity、gross notional 和 fee units。
Artifact roles 为 `simulation_result`、`simulation_lineage`、`simulation_summary`；Evidence 包含
fill ratio、turnover、fee rate、slippage、adverse selection、capacity 和 replay binding。

`hft.replay`/`hft.simulate` 请求 schema 均 `additionalProperties: false`。特别禁止 Agent 传
event rows、orders、direction array、latency、fees、fill result、simulation score、path、SQL、
日期或 split；即使数值与计划一致也会因未知字段被拒绝。

### 5.12 `experiment.evaluate`

用于请求 selection 或 locked-test validation；高频 replay/simulation 使用上面的专用工具：

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "candidate_id": "0198...",
  "level": "selection | locked_test",
  "evidence_refs": ["0198..."],
  "reason": "screen gates passed",
  "idempotency_key": "selection-0198..."
}
```

Policy 可以返回 authorized job、denied decision 或 `awaiting_approval`。

### 5.13 `experiment.get`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "experiment_id": "0198...",
  "include": ["status", "evidence_summary", "warnings"]
}
```

响应中的 Evidence view 会根据 split capability 过滤。

### 5.14 `candidate.decide`

```json
{
  "api_version": "1.0",
  "run_id": "0198...",
  "candidate_id": "0198...",
  "action": "refine | reject | request_selection | request_promotion | stop",
  "evidence_refs": ["0198..."],
  "reasoning_summary": "...",
  "next_hypothesis_delta": "...",
  "confidence": "medium",
  "idempotency_key": "decision-turn-17"
}
```

服务端校验引用所有权、候选状态和 action 合法性。

`request_promotion` 必须引用 passing selection Evidence。对 `ModelCandidate`，还必须同时引用
同 Candidate 的 model-fit Evidence；后者包含有效 `training_correlation@1`、
`combination_turnover@1`、`combination_cost@1` 并通过全部 hard gates。组件 novelty Evidence
在 ModelCandidate 注册时逐项验证并固化为 lineage，Agent 不能用普通 Evidence 替换。

对 FactorSpec 输入含 `dataset:trades@v1`/`dataset:quotes@v1` 的 HFT Candidate（以及包含这类
component 的 ModelCandidate），`request_promotion` 还必须同时引用：

- passing replay Evidence，且其 verified manifest 含 `replay_checkpoint`；
- passing simulation Evidence，且其 verified manifest 含 `simulation_result`；
- passing selection Evidence。

三者必须属于同 run/candidate 的 succeeded Experiment 且保持 healthy。仅引用 batch proxy、
伪造同名 metric 或上传执行摘要都不能满足门禁。

上述硬门槛通过后，服务端还会按 `promotion-pareto@1` 重新读取当前 Run 的全部 eligible
Candidate，分别比较 predictive power、stability、turnover、cost、capacity、novelty 和
complexity。Candidate 不在当前非支配前沿时返回不可重试 `STATE_CONFLICT`，Decision 与 Factor
Version 均不提交。前沿不是 Agent 请求字段，也不使用可被隐藏的单一综合分。

### 5.15 `research.get_status` / `research.cancel`

Cancel 要求 reason，使用幂等键。Cancel 是协作式终止：不发布半写 artifact，不删除已经提交的 Evidence。

### 5.16 `report.generate`

根据已有事实生成 report job。响应包含全部 Candidate、Experiment、worker Attempt、Evidence、
Decision、Factor Version、mining trial、Run-scoped AuditEvent、幂等/语义缓存复用事件，以及带
各维度事实的当前 Pareto frontier。Agent 可以提供 narrative focus，但不能排除失败候选、测试
访问或预算摘要。

## 6. CLI Surface

CLI 名称为 `fh`，主要用于数据准备、调试和运行自动研究。命令默认输出人类可读摘要，`--output json` 返回与 service schema 兼容的结构化结果。

```text
fh data schema-list
fh data describe <dataset-ref>
fh data materialize-golden --source <fixture-dir> --workspace <workspace>
fh data validate <manifest> --root <workspace>
fh data scan <manifest> --root <workspace> --columns <a,b,...>

fh factor compile <factor-spec>
fh factor operators
fh label validate <label-spec>
fh label compute <label-spec> <observations>

fh experiment snapshot-register --database <db> --workspace <workspace> <request.json>
fh experiment snapshot-show --database <db> --workspace <workspace> <snapshot-id>
fh experiment snapshot-set-register --database <db> --workspace <workspace> <request.json>
fh experiment snapshot-set-show --database <db> --workspace <workspace> <snapshot-set-id>
fh experiment run-create --database <db> --workspace <workspace> <request.json>
fh experiment candidate-create --database <db> --workspace <workspace> <request.json>
fh experiment screen|begin|commit|status|cancel|decide|report ...
fh experiment factor-version-show --database <db> --workspace <workspace> <version-id>
fh experiment factor-version-transition --database <db> --workspace <workspace> <request.json>
```

规则：

- CLI 中 path 仅用于用户明确提供的本地配置/导入文件；传给 Agent Tool API 的 request 不包含这些 path。
- 状态变更命令必须支持 `--idempotency-key`；未提供时 CLI 生成并显示。
- `--dry-run` 用于 validate/compile/snapshot plan，不消耗实验预算。
- `--output json` 的 stderr 只写诊断，stdout 只写一个 JSON response。
- 高风险命令如 snapshot invalidation、locked-test approval 和 factor deprecate 进入独立子命令并要求 reason；P0 可先只通过受控 Python/service API 暴露。

## 7. Worker Protocol

P1 远程 worker 使用 protobuf/gRPC 或兼容二进制协议接收 `ExecutionDescriptor`：

```text
experiment_id
attempt_id
engine_build_id
plan_artifact_ref
data_snapshot_manifest_ref
split_plan_ref
evaluation_plan_ref
simulation_policy_ref
budget_lease
output_staging_prefix
trace_context
```

Worker 无权自行选择输入或提交 promotion，只能上传 staged artifacts 和执行回执。Scheduler 验证 lease、hash 和 manifest 后提交最终状态。

## 8. Error Model

所有外部接口统一返回：

```json
{
  "error": {
    "code": "FACTOR_TEMPORAL_LEAKAGE",
    "category": "validation",
    "message": "Factor input is not available at the declared decision time.",
    "retryable": false,
    "trace_id": "0198...",
    "details": {
      "node_id": "n7",
      "input_available_at": "bar_close+100ms",
      "decision_time": "bar_close"
    }
  }
}
```

稳定分类：

- `validation`
- `authorization`
- `budget`
- `conflict`
- `not_found`
- `data_quality`
- `execution`
- `storage`
- `internal`

`details` 必须经过权限过滤，不能泄漏测试区间或文件系统信息。

## 9. Event Subscription

本地使用 Python iterator，远程使用 server stream/SSE。事件 envelope：

```json
{
  "api_version": "1.0",
  "event_id": "0198...",
  "sequence": 42,
  "run_id": "0198...",
  "kind": "experiment.succeeded",
  "occurred_at": "2026-08-14T12:00:00.123456789Z",
  "payload": {},
  "trace_id": "0198..."
}
```

客户端用 `sequence`/cursor 恢复订阅。通知事件可以重复投递，客户端按 event ID 幂等处理。

## 10. 接口验收

- Python、CLI 和 Agent Tools 经由同一 policy/application service。
- 所有副作用操作具备 idempotency key 和审计记录。
- Agent API 不接受 path、SQL、任意 split 或时间区间。
- 大型数据以 Arrow stream/artifact 返回，不进入 JSON。
- Rust error 稳定映射 Python exception 与远程 error envelope。
- 远程 worker 无 promotion、policy 修改和 arbitrary input 权限。
