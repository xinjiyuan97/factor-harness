# 开发路线与发布门

## 1. 路线原则

开发顺序按“先可信、再自动、后高频、最后分布式”：

1. 先冻结时间、数据和版本协议。
2. 再实现确定性的单因子闭环。
3. 再让 Agent 自动调用闭环。
4. 然后增加多因子搜索和高频回放。
5. 性能核心经过 profiling 后再下沉或优化，避免提前构建分布式系统。

任何阶段都不能以跳过 point-in-time、泄漏、血缘或确定性测试来换取功能进度。

## 2. 版本地图

| 版本 | 优先级 | 核心结果 |
| --- | --- | --- |
| `v0.0` Contracts | P0 | 仓库、schema、golden data、IR 骨架 |
| `v0.1` Trusted Agent Loop | P0 | 日频/分钟 Agent 自动研究闭环 |
| `v0.2` Multi-factor Mining | P1 | 因子搜索、去冗余、组合与 walk-forward |
| `v0.3` HFT L1 Replay | P1 | Trade/Quote/L1 两阶段筛选与成本回放 |
| `v0.4` News / Policy Events | P1 | 新闻、政策、实体、NLP 信号与事件因子接口 |
| `v0.4.1` Model / Skill Integration | P1 | 结构化模型 Adapter、Skill Registry 与模型侧工具约束 |
| `v0.5` L2 / Distributed | P2 | L2、队列、WASM、远程 worker/对象存储 |

工期取决于数据质量和团队规模。下列相对估算按 2–3 名熟悉 Rust/Python/量化数据的工程师给出，不作为承诺。

## 3. Milestone 0 — Repository And Contracts

建议时长：1–2 周。

### Deliverables

- Cargo workspace 与 Python/maturin package 骨架。
- `fh-types`：UUIDv7、ContentHash、timestamp、duration、fixed-point、error code。
- `fh-schema`：schema registry、fingerprint、compatibility checker。
- JSON Schema：ResearchObjective、FactorSpec、Snapshot Manifest、Artifact Manifest。
- 小型日频、分钟、trade/quote golden fixtures。
- CI：format、lint、unit、schema compatibility、Python wheel build。
- 开发命令和贡献规范。

### Required tests

- Rust/Python 可在支持平台构建并导入。
- fixed-point、timestamp 和 JSON canonicalization round-trip。
- 同义 FactorSpec 得到相同 hash。
- 未知 schema major 被拒绝。
- fixture manifest hash 校验可发现篡改。

### Exit gate

架构中的公共 ID、时间、版本和 artifact commit 规则必须冻结为 v1；没有这些契约不得开始批处理引擎的业务实现。

## 4. Milestone 1 — Data Foundation

建议时长：2–3 周。

### Deliverables

- `fh-calendar`：venue/session/trading date。
- `fh-data`：DatasetCatalog、Parquet scan、projection/partition pruning。
- Instrument Master、Bar、Trade、Quote schema 与 adapter framework。
- Data Snapshot draft/validate/seal/invalid 生命周期。
- point-in-time as-of join 与 universe membership。
- Data Quality Report 和 CLI：`fh data validate|snapshot|describe`。

### Required tests

- bar close/available time、session boundary 和 DST（适用市场）。
- instrument symbol 有效区间与上市/退市。
- 财务修订不会回填到公告前。
- 乱序、重复、sequence gap 和非法 tick 被识别。
- sealed snapshot 不可修改；replacement 保留 supersedes 血缘。

### Exit gate

给定 decision time，所有 scan/join 均能证明只返回已可用信息；quality fatal 能阻止 snapshot seal。

## 5. Milestone 2 — Factor IR And Batch Engine

建议时长：3–4 周。

### Deliverables

- `fh-ir`：FactorSpec parse/canonicalize/hash、typed IR。
- `fh-operators`：P0 算术、时序、截面、采样和基础市场算子。
- `fh-compiler`：类型、单位、clock、available-at、history、resource inference。
- `fh-batch`：Arrow batch pipeline、rolling、cross-section barrier、artifact writer。
- Python Factor builder，仅生成 spec。
- Golden factors：momentum、reversal、volatility、turnover、quality、rank/neutralize。

### Required tests

- 类型、单位和 domain 非法组合拒绝。
- Factor IR 无法引用 Label namespace 或未来观测。
- rolling 在 chunk/partition 边界与单批结果一致。
- 截面 universe 缺失和 null policy 测试。
- 相同 experiment descriptor 重复运行命中缓存。
- golden factor 与手算结果一致。

### Performance baseline

记录而非提前承诺：rows/s、scan bandwidth、peak memory、rolling operator cost、cross-section barrier cost。后续性能优化必须与本基线比较。

### Exit gate

至少 10 个基准因子能在固定 snapshot 上确定性执行并生成带完整血缘的 factor artifact。

## 6. Milestone 3 — Labels, Evaluation And Experiment Service

建议时长：2–3 周。

### Deliverables

- LabelSpec 与 Label Engine。
- Split Plan：exploration/selection/locked-test、walk-forward、purge/embargo。
- Evaluation Plan 与 P0 指标：coverage、IC/Rank IC、分层、turnover proxy、subperiod、correlation。
- Research Run、Candidate、Experiment、Attempt、Evidence、Decision 状态。
- SQLite metadata、artifact commit、budget reserve 和幂等。
- CLI/Python：compile、screen、status、cancel、report。

### Required tests

- Label horizon 与 session crossing。
- 因子和标签只在 Evaluation 层对齐。
- 未授权 selection/locked-test 被拒绝并审计。
- 并发相同 idempotency key 只创建一个实验。
- crash 在 staged/commit 各阶段均不会产生半成功结果。
- invalid snapshot 能标记全部受影响 Evidence。

### Exit gate

研究员不用 Agent 也能通过 Python/CLI 完成 factor → experiment → evidence → decision 的确定性闭环。

## 7. Milestone 4 — Trusted Agent Loop (`v0.1`)

建议时长：2–3 周。

### Deliverables

- Agent Tool Gateway 与 JSON Schema tools。
- Python Agent adapter protocol，与模型供应商解耦。
- Context builder、Research Memory 和 failure taxonomy。
- Policy Engine：capability、budget、hard gates、Pareto frontier。
- 自动循环、无改进停止、取消/恢复和最终报告。
- 一套内置 research objective 和离线模型 stub，确保 CI 不依赖外部 LLM。

### Required tests

- 恶意/错误 tool 参数不能注入 path、SQL、日期和 split。
- 所有 Agent Decision 引用有效 Evidence。
- Agent 重启从 last committed decision 继续。
- budget exhaustion 原子且终止新实验。
- 重复 family 会看到历史失败提示。
- locked-test 访问次数不能通过 candidate 变体绕过。
- LLM 不可用时任务明确失败或暂停，不破坏在途实验。

### End-to-end acceptance scenario

1. 使用固定日频/分钟 fixture 和 Research Objective。
2. Agent/stub 产生多个合法与非法候选。
3. Compiler 拒绝泄漏/类型错误候选。
4. Screen 产生 Evidence，Agent refine/reject。
5. Policy 选择至少一个 candidate 进入 selection。
6. Run 以 completed 或 budget_exhausted 结束。
7. 报告列出全部 candidate、experiment、failure、budget 和 lineage。
8. 同一配置重放得到相同 Executor 事实。

该场景全部通过才发布 `v0.1`。

## 8. Milestone 5 — Multi-factor Mining (`v0.2`)

建议时长：3–4 周。

### Deliverables

- Typed grammar mutation 与 family fingerprint 增强。
- 参数优化器：grid/random/successive halving；Bayesian optimizer 可为后续。
- 因子相关性图、聚类、残差化和 novelty evidence。
- 组合模型：等权、IC 权重、Ridge；统一 ModelArtifact。
- 训练期预处理 pipeline、walk-forward 和组合成本。
- Multiple-testing ledger 和 selection attempt accounting。

### Required tests

- 数值搜索的全部 trial 进入 attempt ledger。
- 预处理/模型只在 fold train 拟合。
- 因子顺序变化不影响确定性组合结果。
- family 变体共享 selection access 限额。
- 多目标晋级不能被单一极端指标绕过。

### Exit gate

Agent 能围绕一个因子族调用优化器，而不是自己逐参数枚举；组合候选保留所有组件、训练和数据血缘。

## 9. Milestone 6 — HFT Trade/Quote/L1 (`v0.3`)

建议时长：4–6 周，强依赖真实数据。

状态：通用 L1 功能与 deterministic conformance exit gate 已于 2026-08-14 完成；首个真实市场
adapter 的吞吐/内存基线仍按下述 Performance gate 单独冻结，不改变已发布语义。

### Deliverables

- `fh-replay`：event ordering、state、checkpoint、session、late/gap policy。
- P1 微观结构算子和 event/time/volume/dollar windows。
- 高频 LabelSpec：mid/microprice/next executable return。
- SimulationPolicy：feed/decision/order latency、fees、basic fill。
- Batch proxy → replay → simulation 分级预算。
- 执行域 conformance：generic Factor IR 明确标记 stream unsupported；`fh-replay` 的 event-time
  kernels 通过连续/chunk/checkpoint restore golden conformance。未来算子只有提供第二套内核后
  才能把 registry support 改为 native。

### Required tests

- Golden event stream 上状态、window 和输出可手算。
- chunk/checkpoint 恢复与连续 replay 一致。
- 同 timestamp/tie-breaker 稳定。
- receive/decision delay 改变 available_at 和交易结果。
- stale/crossed quote、halt、auction、session end 行为明确。
- 高频候选未经过 replay 不能标记 execution-valid。

### Performance gate

在目标数据样本上定义 replay rows/s、峰值内存和 checkpoint 开销目标。Rust 优化以 profiling 结果为依据；性能提升不能改变语义 hash 之外的结果。

### 已验证 exit gate

- Golden L1 流的状态、四类 window、label、checkpoint restore 和 basic fill 均有手算断言。
- Canonical tie-break、late/duplicate/gap/session、stale/crossed/halt/auction 语义由 Rust 测试覆盖。
- `SimulationPolicy.replay_configuration_hash` 阻止跨 replay 配置复用执行结果。
- HFT Agent 走固定的 batch proxy → replay → simulation → selection 顺序；缺少 replay 或
  simulation Evidence 的 promotion 被拒绝。
- 7-round Python/Rust golden flow 完成，4/4 预算消费且不存在悬空 reservation。

## 9.1 Milestone 6.1 — News And Policy Events (`v0.4`)

### 已完成的框架交付

- `news_events`、`policy_events`、`event_entity_links`、`event_signals`、`event_features` 五个 Arrow
  契约与冻结 fingerprint。
- Rust `InformationEventStore`：连续修订、撤稿终态、三时间验证、late link/signal、content hash
  和 canonical store identity。
- policy-owned EventFeaturePlan：count/sum/mean/max_abs/exponential_decay、转载去重、minimum events
  和 source max available-at。
- Python query/summary/materialize API；Agent `information.summary` 只接受 snapshot-bound plan ref，
  不接受原始行、日期、实体或 extractor 注入。
- fixture tests 覆盖 correction/retraction、late link、signal hash、dedup、policy domain 和 raw-text-free
  Agent summary。

### 真实数据接入 gate

- 首个公告、政策和新闻供应商的字段/质量码/修订映射。
- 正文授权与 content-addressed object 存储；Snapshot 物化和生产 worker event-feature job。
- receive/available latency 审计、实体 linker 与 extractor 模型卡/版本冻结。
- 用真实样本验证覆盖、去重、修订、撤稿和 PIT leakage，再允许进入 selection。

## 9.2 Milestone 6.2 — Model Adapter And Skill Registry (`v0.4.1`)

### 已完成的框架交付

- `ModelBackend` provider-neutral 协议、`CallableModelBackend` 和依赖无关的
  `OpenAICompatibleBackend`。
- `StructuredModelAdapter` 注入 Tool Contract 与 Skill Snapshot，并只接受单个严格 JSON
  `{tool, request}`；模型侧先拒绝 Skill allowlist 逃逸、超限响应和明显 path/SQL/raw-row 注入。
- `SkillManifest` / `SkillRegistry` / `SkillSnapshot`：严格字段、语义版本、同版本冲突检测、确定性
  latest/select、Rust canonical content hash 和 capability 预检。
- 四个内置研究 Skill：价格动量、基本面价值、新闻政策事件、日内微观结构。
- `AgentAction` / `ResearchEvent` 记录 provider、model、response ID、Tool Contract hash、Skill
  Snapshot hash 和 refs；这些是研究控制层 trace，不替代 Rust Tool/Audit 事实。
- 冻结 `fh.skill-manifest@1.0.0` JSON Schema 与 golden fixture。

### Required tests

- 模型非 JSON、额外字段、越权 tool、path 注入和响应大小限制被拒绝。
- 同一 `name@version` 不允许不同内容，Skill Set 顺序不改变 Snapshot hash。
- Skill 所需 capability 必须是 Gateway grant 的子集；最终 action 再经 Rust Gateway 验证。
- HTTP retryable failure 映射为 `ModelUnavailableError`，由 Orchestrator checkpoint + pause。

## 10. Milestone 7 — L2, Queue And Distributed (`v0.5`)

建议时长：6 周以上，需按市场拆分。

### Deliverables

- L2 snapshot/delta rebuild、gap recovery、book validation。
- Queue position、partial fill、cancel/replace 和 adverse-selection 模型。
- 市场规则 adapter 与版本化 fee/tick/auction policy。
- 远程 scheduler/worker、PostgreSQL、对象存储。
- WASM custom operator sandbox。
- 在线/离线 FactorSpec conformance prototype。

### Required tests

- 供应商样本可重建并与 reference book checksum 对齐。
- sequence gap 后不使用污染 book。
- queue/fill model 的边界和市场特殊规则可回放。
- worker lease 过期、重复结果和网络分区不产生双提交。
- 本地/远程 artifact 和结果在容差内一致。
- WASM fuel/memory/network/path 限制不可绕过。

## 11. 横向测试策略

### Unit

类型、时间、算子、状态机、canonicalization、预算和错误映射。

### Golden-data

小而可手算的数据覆盖 session、bar、PIT revision、cross-section、trade/quote 和 L2。Golden 输出进入版本控制，变更必须说明语义原因。

### Metamorphic

- 向未来数据添加记录不应改变过去因子。
- 改变文件/partition 顺序不应改变结果。
- 等价 expression rewrite 结果一致。
- 重复输入记录在去重 policy 下结果不变。
- decision delay 增大不能让数据更早可用。

### Leakage

自动生成能诱发泄漏的输入：未来修订、未完成 bar、label overlap、截面未来成分和交易后可见字段，确认 Compiler/Planner 拒绝。

### Determinism

不同线程数、batch size、partition 切分和重启后结果满足 declared tolerance。

### Property/fuzz

FactorSpec parser、duration、schema evolution、event ordering 和 state serialization 使用 property-based/fuzz tests。

### Performance

固定硬件/数据记录 scan、operator、replay、memory 和 FFI 开销。性能回归阈值在初始 baseline 后冻结。

## 12. CI/CD 和发布

### 每次提交

- Rust format/clippy/test。
- Python format/type/test。
- JSON/Arrow schema validation。
- 小型 golden/conformance/leakage suite。
- Python wheel/import smoke test。

### 主分支/每日

- 全 golden suite。
- determinism matrix。
- property/fuzz 固定时长。
- benchmark smoke 和 artifact compatibility。

### Release candidate

- 全量 compatibility、migration、failure injection。
- 安全能力测试和 locked-test 权限测试。
- 目标数据性能基准。
- 文档/API/schema 版本一致性。
- 从空 workspace 执行 end-to-end tutorial。

## 13. Rollback 与兼容

- 每个实验记录 engine build；旧 build 和 reader 至少保留到 retention 到期。
- 新 build 可读取旧 minor schema；未知 major 明确拒绝。
- 发布失败时停止新任务调度，允许旧 worker 完成已签 lease，不原地重写结果。
- 数据修复创建 replacement snapshot，不修改 sealed snapshot。
- Operator 改义必须发布新 major；旧 Factor Version 仍可用旧 registry 重放。

## 14. 首批 Issue 建议

按依赖顺序创建：

1. Bootstrap Cargo workspace + maturin package。
2. Implement IDs/time/fixed-point/error types。
3. Add canonical JSON/CBOR + BLAKE3 hashing。
4. Define schema registry and compatibility tests。
5. Add golden daily/minute/trade/quote fixtures。
6. Implement snapshot manifest validate/seal。
7. Implement FactorSpec v1 parser and typed IR。
8. Implement initial operator registry。
9. Implement batch scan and rolling/cross-section stages。
10. Implement artifact staged commit。
11. Implement Experiment state and idempotency in SQLite。
12. Implement Label/Evaluation/Split Plan。
13. Expose Python SDK and CLI vertical slice。
14. Implement Agent Tool Gateway and offline Agent stub。
15. Add end-to-end trusted-agent-loop test。

## 15. 开始实现前必须确认

不会阻塞 M0–M2 的问题：目标市场、数据供应商、是否强制人工审批。

会阻塞对应 adapter/HFT release 的问题：

- 供应商字段和时间戳定义。
- 逐笔/L2 sequence 与 correction 协议。
- 市场 session、费用、tick、queue 和涨跌停规则。
- 真实研究数据的规模及允许部署环境。

这些答案不能改变核心 ID、FactorSpec、Experiment 或 Evidence 协议；如果需要改变，必须先更新 ADR 和 schema major。
