# Agent 自动研究协议

## 1. 设计目标

Agent 是受约束的研究决策者，不是计算引擎或数据库管理员。协议必须允许 Agent 展现研究创造性，同时不能让它改变实验事实、越过数据授权或无限消耗计算资源。

基本规则：

- Agent 提出假设和 FactorSpec；Executor 产生指标。
- Agent 可以请求实验；Policy Engine 决定是否授权。
- Agent 可以解释 Evidence；不能提交自称的指标替代 Evidence。
- 失败实验必须保留并进入后续上下文。
- 数值参数搜索交给确定性优化器；Agent 负责选择假设族和搜索方向。

## 2. Research Objective

每个 Research Run 从不可变目标开始：

```yaml
schema_version: "1.0"
name: "discover_intraday_reversal_v1"
market_scope:
  venues: ["XSHG", "XSHE"]
  universe_ref: "universe:liquid_a_share@v1"
data_scope:
  datasets: ["trades@v1", "quotes@v1"]
  snapshot_id: "0198..." # registered Data Snapshot Set ID
prediction:
  label_spec_id: "executable_return_30s@v1"
  expected_horizons: ["10s", "30s", "60s"]
constraints:
  max_turnover: 20.0
  max_pairwise_correlation: 0.70
  require_cost_adjusted: true
budget:
  max_candidates: 100
  max_experiments: 250
  max_scan_bytes: 200000000000
  max_cpu_seconds: 72000
  max_wall_seconds: 21600
  max_selection_accesses: 20
  max_locked_test_accesses: 1
stop_conditions:
  target_promoted_candidates: 5
  stop_when_no_improvement_rounds: 8
policy_ref: "promotion:hf_default@v1"
```

目标创建后，Agent 不能修改数据快照集、标签、主指标、切分、成本或预算。Snapshot Set 的每个
dataset member 必须已 sealed/verified，并覆盖编译计划声明的全部 inputs。允许修改的探索参数必须
显式列入 policy。

## 3. 研究对象

### 3.1 Hypothesis

假设不是因子公式，必须包含：

- `mechanism`：为什么某类可观测信息可能预测未来。
- `expected_sign`：正、负或条件方向。
- `horizon`：预期作用周期。
- `regime`：适用或失效的市场状态。
- `inputs`：需要的数据域。
- `falsification`：什么结果会否定假设。
- `prior_evidence_refs`：参考的历史证据，不允许只写自然语言“之前有效”。

### 3.2 Candidate

Candidate 是 Hypothesis 的一个可执行实例，引用 FactorSpec、参数域和 family fingerprint。生命周期：

```mermaid
stateDiagram-v2
    [*] --> Draft
    Draft --> Compiled: compile succeeds
    Draft --> Rejected: invalid or abandoned
    Compiled --> Screened: exploration evidence
    Compiled --> Rejected: static/quality gate fails
    Screened --> Evaluated: selection authorized
    Screened --> Rejected: screen gate fails
    Evaluated --> Promoted: promotion policy passes
    Evaluated --> Rejected: robust/novelty/cost gate fails
    Promoted --> Deprecated: superseded or invalidated
    Rejected --> Archived
    Deprecated --> Archived
```

Rejected 可以产生新的 sibling candidate，但不能原地修改 FactorSpec 后继续使用旧 ID。

### 3.3 Experiment 与 Evidence

Experiment 绑定不可变输入：candidate、snapshot、split、evaluation plan、simulation policy、engine build。一次 Experiment 可有多个 attempt，但只有一个最终事实状态。

Evidence 只能由 Rust Executor 发布，至少包括：

- metric values 与 metric version。
- sample count、coverage 和 invalid reasons。
- split/view 权限标签。
- artifact references 和 content hashes。
- warnings、quality flags 和 statistical uncertainty。
- producer engine build 和 trace ID。

### 3.4 Decision

Agent Decision 包含：

```json
{
  "action": "refine | reject | request_selection | request_promotion | stop",
  "candidate_id": "...",
  "evidence_refs": ["..."],
  "reasoning_summary": "...",
  "next_hypothesis_delta": "...",
  "confidence": "low | medium | high"
}
```

`reasoning_summary` 是推断，不是事实；Policy Engine 不应把 confidence 当作统计置信度。

## 4. Research Run 状态机

```mermaid
stateDiagram-v2
    [*] --> Created
    Created --> Validating
    Validating --> Running: objective/snapshot/policy valid
    Validating --> Failed: invalid configuration
    Running --> AwaitingApproval: restricted promotion requested
    AwaitingApproval --> Running: approved or denied
    Running --> Paused: model/dependency unavailable
    Paused --> Running: resume
    Paused --> Cancelling: cancel
    Paused --> Failed: non-recoverable timeout
    Running --> BudgetExhausted
    Running --> Completed: stop condition met
    Running --> Cancelling: user/policy cancel
    Cancelling --> Cancelled
    Running --> Failed: non-recoverable system error
    BudgetExhausted --> [*]
    Completed --> [*]
    Cancelled --> [*]
    Failed --> [*]
```

Run 恢复时重新构建授权上下文，不能复用过期 capability token。已提交的 Experiment 按幂等键恢复，不能重复扣预算。`paused` 只用于可恢复的模型或外部依赖不可用；执行预算和已提交事实保持不变。

## 5. 每轮 Agent 协议

### Step 1 — Observe

Agent 获取压缩上下文：目标、剩余预算、算子目录、数据摘要、当前 Pareto frontier、相关因子族和近期失败模式。新闻/政策只通过 snapshot-bound `information.summary` 返回覆盖、延迟、修订、去重和类别聚合，默认不返回原文或单事件信号。

### Step 2 — Propose

Agent 提交一个 Hypothesis 和一个或少量 Candidate。每个候选必须解释与已知候选的差异，禁止仅改变名称重复提交。

### Step 3 — Compile

Harness 编译并返回类型、时间、资源、相似度和泄漏诊断。只有成功注册的 compiled Candidate
原子消费 `max_candidates`；编译失败不消耗实验或 Candidate 事实预算，但仍受 Agent round/token
上限约束并进入失败记忆，不能靠删除历史隐藏。

### Step 4 — Screen

在 exploration split 上运行廉价指标：coverage、方向、基础 IC、稳定性预检、换手 proxy、family correlation。高频只运行批量 proxy。

### Step 5 — Analyze

Agent 必须基于 Evidence 选择：reject、refine 或 request_selection。Refine 必须描述变化原因，不能盲目枚举参数。

### Step 6 — Validate

Policy 授权的少量候选进入 selection，执行完整稳健性、新颖性、成本和容量评估。高频候选在此阶段进入事件回放。

### Step 7 — Promote Or Learn

通过硬门槛和 Pareto policy 的候选可 request_promotion；其余候选记录失败分类，并写入可检索 Research Memory。

### Step 8 — Stop

满足目标、预算耗尽、连续多轮无改进、用户取消或系统不可恢复时停止。结束报告必须包含成功、失败、未完成、预算、测试访问和数据质量摘要。

Candidate budget 在 SQLite `IMMEDIATE` 事务中直接消费；Experiment/scan/CPU 先 reserve，终态
consume/release；wall budget 从 Run `created_at` 计算，禁止到期后创建 Candidate、study、
Experiment 或新 attempt。并发请求不能超发。

## 6. 工具能力模型

Agent 只持有按 run 签发的 capabilities：

| Capability | 允许操作 | 默认 split |
| --- | --- | --- |
| `catalog:read_summary` | 查看 schema、质量和聚合摘要 | 无标签 |
| `information.summary` | 查看 policy-owned 新闻/政策聚合 | 需 `catalog:read_summary`；固定 plan/snapshot，不返回原文 |
| `memory:search` | 搜索历史假设、候选、失败模式 | 按权限过滤 |
| `candidate:compile` | 编译 FactorSpec | 不读样本 |
| `experiment:screen` | 廉价探索实验 | exploration |
| `experiment:selection` | 完整选择实验 | selection，限额 |
| `experiment:locked_test` | 最终测试 | locked-test，强审计 |
| `candidate:decide` | 提交引用 Evidence 的决策 | 当前 run |
| `report:generate` | 生成结构化报告 | 已授权 Evidence |

Tool Gateway 必须忽略/拒绝 Agent 传入的任意文件路径、SQL、日期区间或 split 名称。Agent 只能引用 policy 预先定义的 ID。

## 6.1 模型 Adapter 与 Skill Registry

模型层采用 provider-neutral 协议：`StructuredModelAdapter` 把 Rust 返回的 Research Context、最近
ResearchEvent、精确 Agent Tool Contract 和可选 Skill Snapshot 交给 Backend。Backend 每轮只能
返回一个对象：

```json
{
  "tool": "candidate.compile",
  "request": {}
}
```

Adapter 在进入 Gateway 前拒绝非 JSON、额外 envelope 字段、超限响应、Skill allowlist 外的 tool
以及明显的 path/SQL/raw-row 注入；这只是提前收紧输入，不能替代 Rust `deny_unknown_fields`、
capability、budget、Evidence 和 promotion 校验。Endpoint 暂时不可用映射成
`ModelUnavailableError`，Orchestrator 先 checkpoint 再 pause。

Skill 使用严格 `fh.skill-manifest@1.0.0`，至少包含：

- `name`、semantic `version`、description 和 Rust canonical content hash；
- domains、mechanism tags 与研究 instructions；
- 模型侧 `allowed_tools`；
- 运行所需的 Rust `required_capabilities`；
- 可选但必须版本化的 `resource_refs`。

`SkillRegistry` 对同一 `name@version` 的不同内容报冲突，按严格 semantic version 选择 latest，并把
显式选择的 Skills 固化成与顺序无关的 Skill Snapshot。Skill 不是插件：它不能执行代码、读取数据、
持有 token、创造 Evidence 或授权 tool。多个 Skill 的工具集合只是模型侧上限；Gateway capability
仍是最终权限集合。`AgentAction`/`ResearchEvent` 保存 provider/model、Tool Contract hash 和 Skill
Snapshot hash 作为 Python 控制层 trace，Rust 审计事实仍以实际 tool call 为准。

## 7. 数据切分治理

建议至少三层：

- `exploration`：Agent 高频访问，用于构造和淘汰。
- `selection`：限次访问，用于选择候选和稳健性验证。
- `locked-test`：一次或极少次访问，用于发布证据，默认只返回发布所需聚合。

时间序列切分必须支持 purge 和 embargo；交叉验证折叠由 Split Plan 固定。Agent 看不到未来折叠的具体表现时，可以接收 pass/fail 或经过 policy 过滤的聚合结果。

Family fingerprint 用于把语义接近的变体算作同一研究族，selection/locked-test 预算按族与候选同时计数，避免用细微变换绕过次数限制。

## 8. 搜索策略

### Hypothesis-first

优先从机制出发：风险补偿、行为偏差、信息扩散、流动性、订单流、库存和市场结构。Agent 必须指出预期失效条件。

### Typed grammar search

Harness 可以在有类型语法内自动变异：窗口、衰减、归一化、交互和条件。无效表达式在编译期淘汰。

### Parameter optimizer

窗口、half-life、阈值等数值空间交给网格、随机、贝叶斯或 successive halving。每次试验仍登记在 family attempt ledger 中。

### Multi-factor search

Agent 决定需要组合的因子族和约束；确定性优化器拟合权重。所有预处理、neutralization、特征选择和超参数只在授权训练样本拟合。

### HFT funnel

1. Batch proxy screen。
2. Replay without fills：验证状态和可用时间。
3. Replay with latency/cost。
4. Queue/fill simulation。
5. Regime、session 和容量稳定性。

每一级消耗不同预算，未通过上一级不能请求更昂贵级别。

## 9. 晋级政策

### Hard gates

- schema/type/time/leakage 检查通过。
- 最低 coverage 和样本数通过。
- train/selection 方向一致。
- 确定性和重放一致性通过。
- 数据质量没有未豁免严重错误。
- 成本后指标满足政策。
- 高频候选达到所声明的 validation level。

### Pareto dimensions

- predictive power：IC、Rank IC、AUC 或适合标签的指标。
- stability：时期、标的、行业、流动性和 regime 稳定性。
- tradability：turnover、cost、capacity、fill、adverse selection。
- novelty：相对现有库最大相关性、residual information。
- simplicity：节点数、状态大小、输入成本和可解释性。

`promotion-pareto@1` 将 predictive power、stability、capacity、novelty 作为 maximize 维度，将
turnover、cost、complexity 作为 minimize 维度，直接做非支配比较。缺失值在 scorecard 中为
`null`；比较时 turnover/cost 按最差有限值处理，capacity/novelty 按 0 处理；Agent 不能上传
维度值。Policy 只能选择当前
frontier 上候选，不能把所有维度私下合成一个 Agent 可游戏的单分数。若业务需要总分，其公式
必须预先版本化并同时保留各分量。

## 10. Research Memory

Memory 存储结构化摘要，不只存聊天文本：

- Hypothesis family 与机制标签。
- Factor IR family fingerprint。
- 参数域和已尝试区域。
- Evidence summary 和失败分类。
- 适用/失效 regime。
- Decision 及引用。
- 数据、市场和 engine 版本。

Agent 生成上下文时，优先检索同输入、同 horizon、同表达式族和高相关候选。Snapshot 或市场发生变化后，旧 Evidence 可以作为先验，但必须明显标注不可直接比较。

新闻/政策假设还必须引用 event feature plan、事件 domain/category、实体关系、去重策略和预期衰减
机制。原文、实体关联和 NLP signal 是不同版本对象；Agent 不能把自己的文本理解写回为 Event
Signal，也不能在看到 selection 后切换 extractor hash、lookback 或 half-life。完整协议见
[新闻与政策事件](./information-events.md)。

## 11. 防滥用与失败恢复

- Prompt 诱导绕过：Tool Gateway 不依赖 Agent 自述权限。
- 伪造 Evidence ID：Decision service 校验 ID 属于当前授权 run/candidate。
- 删除失败：Research API 不提供硬删除；archive 仍可检索和审计。
- 无限 refine：连续无改进轮数、family 尝试数和总预算共同停止。
- 并行超额：预算先原子 reserve，失败后按政策释放或记账。
- 模型超时：保存当前 context digest 和 last committed decision，再次启动从该点继续。
- Executor 崩溃：attempt 失败或从 checkpoint 恢复；成功 artifact 必须有完整 manifest。
- 部分报告：报告明确标记 incomplete 和缺失阶段，不能显示为 promoted。

## 12. 报告契约

每次 Research Run 至少输出：

```text
run_summary.json
objective.yaml
policy_snapshot.yaml
candidates.parquet
experiments.parquet
evidence_index.json
pareto_frontier.json
attempt_index.json
failure_taxonomy.json
audit_manifest.json
research_report.md
```

`research_report.md` 的每个结论使用下列标签：

- **Fact**：来自 Evidence，引用 ID。
- **Interpretation**：Agent 对事实的解释。
- **Recommendation**：下一步建议，不表达为已验证事实。

## 13. 协议验收

- Agent 在没有 capability 的情况下无法访问 selection 或 locked-test。
- Agent 不能通过参数传入任意 path、SQL、split 或时间范围。
- 所有 Decision 都引用有效 Evidence，所有 Evidence 都追溯到 succeeded Experiment。
- 重启 Agent 不会遗失 committed 状态或重复执行已缓存实验。
- 失败候选能被检索，并在重复 family 提交时返回相似性提示。
- 预算耗尽、取消、审批拒绝和执行失败均产生明确终态及完整报告。
