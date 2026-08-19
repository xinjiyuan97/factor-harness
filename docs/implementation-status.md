# 实施状态

- Last updated：2026-08-15
- Current milestone：Milestone 0–6.2 + single-machine P0/P1 contract closure complete；Milestone 7 is P2
- Requirement evidence matrix：[completion-audit.md](./completion-audit.md)

## 已完成：Milestone 0 — Repository And Contracts

- Cargo workspace、Python/maturin ABI3 package 和 CI 质量门。
- UUIDv7、BLAKE3、canonical JSON、UTC ns time、fixed-point 和统一 error envelope。
- JSON/Arrow schema registry、兼容性、固定 fingerprint 和 golden contract fixtures。

## 已完成：Milestone 1 — Data Foundation

- `fh-calendar`：严格 MIC、venue-local trading date、半开 session、phase、重叠检查。
- Instrument、Bar、Trade、Quote、Fundamental PIT、Universe Membership、Corporate Action，以及
  News/Policy/Event Link/Signal/Feature Arrow schema。
- 市场事实字段使用 timestamp、integer/fixed-point 和 Decimal，不使用浮点事实源。
- Data Snapshot 自哈希、lifecycle、分区 size/row/hash/schema 验证和本地 Dataset Catalog。
- CSV → ZSTD Parquet → quality report → sealed manifest 的 golden 链路。
- sealed Parquet scan、projection、partition/event-time pruning 和 `available_at <= decision_time` 过滤。
- Instrument effective interval/symbol lookup、上市退市边界和重叠映射拒绝。
- Universe PIT index、Fundamental revision store 和通用双时间 as-of join：
  `effective_at <= observation_time` 且 `available_at <= decision_time`。
- `fh data schema-list|describe|materialize-golden|validate|scan` CLI。
- Python schema inspection 与小规模 PIT preflight 接口。
- `InformationEventStore` 验证新闻/政策连续修订、更正/撤稿、published/received/available、实体
  link 和 extractor signal 血缘；query/summary/materialize 均为 Rust 事实语义。

## 已完成：Milestone 2 — Factor IR And Batch Engine

- 新增 `fh-ir`、`fh-operators`、`fh-compiler`、`fh-batch`。
- 严格 FactorSpec v1 typed model；拒绝未知字段/major、Label 输入、future `lead`、DAG cycle/dangling/unreachable node。
- duration 规范化、研究注释剥离、集合排序和 BLAKE3 semantic spec hash。
- P0 operator registry、registry fingerprint、type/unit/domain/clock/arity 推导。
- 编译器绑定 dataset schema，解析参数，推导 projection、history、warm-up、state、available-at delay、stage 和 cross-section barrier。
- Execution Plan 自哈希；任何字段改写都可检测。
- Operator Registry `1.1.0` 只声明真实执行域：通用 Factor IR 为 batch native / stream
  unsupported；HFT event-time kernels 属于 `fh-replay`，避免用不存在的 generic stream 实现
  通过 R13。
- Arrow batch engine：row-wise、rolling、cross-section、sampling 和基础市场 kernel；rolling state 按 instrument 隔离。
- chunk/partition 边界不改变 rolling 与 cross-section 结果。
- `factor_values@1` 输出包含 source max available-at、质量标志和 content-addressed factor version。
- staged ZSTD Parquet artifact、完整 manifest、自哈希验证、原子发布与持久 cache index。
- 10 个 checked-in golden FactorSpec 均可编译和执行；momentum/rank 有手算断言。
- 10 个 golden factor 均完成 sealed snapshot scan → execute → atomic artifact → verify exit-gate。
- Python `FactorBuilder` 只生成 DSL，Rust 负责 compile；CLI 增加 `fh factor compile`。
- 初始 operator registry fingerprint 已冻结；release baseline 约 15.14M rows/s（限定本机 workload）。

## 已完成：Milestone 3 — Labels, Evaluation And Experiment Service

- 新增 `fh-labels`、`fh-eval`、`fh-experiment`。
- 严格 LabelSpec 与 Factor runtime 物理隔离；支持 calendar/trading/event-count horizon、
  close/mid/microprice/next-executable price basis、session crossing 和 censor policy。
- Split Plan 固定 exploration/selection/locked-test、walk-forward、purge/embargo、visibility
  与访问上限；Evaluation Plan 固定 sample policy、metric version、robustness 和 hard gate。
- Rust evaluator 是 factor/label 唯一对齐边界；实现 coverage、IC、Rank IC、quantile return、
  turnover proxy、subperiod stability 和 evidence 自哈希。
- SQLite WAL Experiment Service 管理 Research Run、Candidate、Experiment、Attempt、Evidence、
  Decision、Budget、Split Access、Idempotency、Snapshot Impact 和 append-only AuditEvent。
- 创建实验时 capability 检查、split access、budget reserve、状态与审计同事务；相同幂等键并发
  请求只创建一个对象，相同键不同 canonical request 明确冲突。
- 只有 running attempt 的完整 artifact 与 evidence hash/lineage 校验通过后，才能原子发布
  succeeded Experiment/Evidence 并消费预算；失败或取消不会留下半成功事实。
- Decision 强制引用同 run/candidate 的 healthy Evidence，且 Evidence 必须来自 succeeded
  Experiment；snapshot invalidation 会传播为 Evidence unhealthy 并阻止后续决策引用。
- verified Data Snapshot 必须先注册；多输入 Run 绑定自哈希 Data Snapshot Set。Compiler 校验
  set 覆盖全部 dataset inputs，artifact 必须记录真实 set manifest hash；成员 invalid 会传播到
  set、Evidence 与 Factor Version。
- `request_promotion` 同事务创建不可变 Factor Version、append-only Evidence/Experiment/artifact/
  policy/engine/snapshot lineage，将 Candidate 置为 promoted 并写审计。版本只允许
  active → deprecated → archived，不原地改语义或重激活。
- Run budget 除 experiment/scan/CPU reserve-consume 外，新增原子 candidate 计数与从 Run
  `created_at` 计算的硬墙钟截止；旧 SQLite budget 表自动迁移并有兼容测试。
- 新增并冻结 LabelSpec、SplitPlan、EvaluationPlan JSON Schema 和 golden fixtures。
- CLI：`fh label validate|compute`，`fh experiment run-create|candidate-create|screen|begin|commit|status|cancel|decide|report`。
- Python：`LabelBuilder`、`SplitPlanBuilder`、`EvaluationPlanBuilder`、`ResearchClient.local()`；
  Python 不直接修改 SQLite 或重新实现核心状态/计算语义。
- Rust `ErrorEnvelope` 已贯通 Experiment/Agent/Python/CLI：稳定 code/category、trace ID、
  retryable、impact 与 next step；Python 使用分类异常，CLI stderr 输出结构化 JSON。
- M3 验收覆盖未授权 split 审计、8 路并发幂等、artifact commit 防半成功、完整
  factor/experiment/evidence/decision 主链和 snapshot invalidation。

## 已完成：Milestone 4 — Trusted Agent Loop

- 新增 `fh-policy`、`fh-agent-api`，Rust 继续作为 capability、工具边界、预算、
  Evidence 与晋级判断的唯一事实层。
- capability token 与 run、policy hash 和 capability subset 绑定并可检测篡改；
  Evidence visibility、promotion hard gates 和 `promotion-pareto@1` 由 Rust 执行。前沿从 healthy
  passing selection Evidence 构造，预测性、稳定性、换手、成本、容量、新颖性和复杂度保持独立；
  被支配 Candidate 的 promotion 在 Decision/Factor Version 提交前拒绝。
- Gateway 计算前后读取 promotion-state hash，Experiment Service 在原子 transaction 内第三次
  校验；并发 Candidate/Model/Evidence 变化不能用旧 frontier 晋级。CLI/Python 低层 Decision
  API 拒绝 `request_promotion`，不存在绕过 Gateway 的替代入口。
- Agent Tool Gateway 使用严格 path-free request；拒绝未知字段和 path、SQL、日期区间、
  inline split 注入，只暴露受控 research/candidate/experiment/decision/report 工具。
- SQLite WAL Research Memory 记录 family、机制、失败分类和证据摘要；checkpoint 按 round
  单调持久化，旧进程不能回退新进度。
- 编译计划可恢复；相同 family 的变体共享 selection/locked-test 访问限额，candidate
  重命名不能绕过预算或 split policy。
- Python 提供 `AgentGateway`、`AgentAdapter`、`ResearchOrchestrator` 和结构化 action；
  模型不可用时 checkpoint + pause，新进程重新签发 capability 后可从原轮次 resume。
- 自动循环实现 compile → exploration → selection → promotion，并支持 no-improvement、
  max-round、budget、finish/pause/resume 停止条件。
- deterministic conformance executor 在固定 Rust fixture 上执行真实 Execution Plan、
  Parquet artifact、Evaluator、Evidence、Experiment commit 和 Decision；它只用于离线协议
  验收，不宣称市场有效性。
- 幂等键复用与相同 experiment-key 语义缓存命中都写 append-only AuditEvent；Run 报告不会混入
  其他 Run 的审计事件。
- 报告生成 `run_summary.json`、`attempt_index.json`、`evidence_index.json`、
  `pareto_frontier.json`、`failure_taxonomy.json`、`audit_manifest.json`、`research_report.md`；完整
  保留 Candidate/Experiment/worker Attempt/mining trial/reuse 事实，并区分 Fact、Interpretation、
  Recommendation。
- 新增并冻结 Agent Tool Request JSON Schema；M4 golden run 在 6 轮内产生 exploration 与
  selection 两次实验、两份 healthy Evidence 和两个 evidence-backed decision，最终完成 run。

## 已完成：Milestone 5 — Multi-factor Mining (`v0.2`)

- 新增 `fh-mining`；结构化 family fingerprint 擦除 parameter value，但保留参数名/类型和
  因子结构，因此窗口等数值变体共享 selection/locked-test accounting。
- finite typed parameter domain 和 grid/random/successive-halving；random seed、trial/rung/
  resource identity 稳定，halving 使用 objective 排序与 trial ID tie-break。
- compiler-backed typed grammar mutation；只有通过真实 Rust Compiler 的变体进入 accepted，
  被类型/单位/输出约束拒绝的提案保留确定性 diagnostic。
- AttemptLedger 保留 planned/running/succeeded/failed/pruned trial，并计算 family-wise
  Bonferroni alpha/p-value；失败和裁剪 trial 不会从尝试历史消失。
- 因子 pairwise correlation graph、阈值 connected-component clustering、novelty score 和
  training-slice Ridge residualization。
- 等权、IC 权重和 Ridge 组合；training-only mean/zscore/clip/imputation；ModelArtifact
  固化 component、preprocessor、split/source/training lineage 并自哈希。
- walk-forward 使用显式半开 train/validation ranges；`locked_test` 在 Rust TrainingView
  类型中不可表示；组件按 content hash 排序，输入因子顺序不改变模型事实。
- Python `MiningClient` 暴露 optimize/mutate/novelty/residualize/model/walk-forward 任务级 API，
  不在 Python 重做数值语义。
- Agent Gateway 新增 capability-gated `mining.optimize`、`mining.advance`、
  `mining.analyze_novelty`、`mining.fit_model`；全部 request deny unknown fields，拒绝 raw
  series/features、path、SQL、日期和 inline split 注入。
- 新增并冻结 MiningPlan、ModelArtifact JSON Schema；Agent Tool Request 升级至兼容 minor
  `1.2.0`，加入完整 stateful mining contract。
- SearchBatch 在任何执行前原子写入 SQLite `mining_studies`/`mining_trials`；每个 trial 与
  Candidate、Experiment、artifact、Evidence 关联。compile reject、failure、cancel 和预算耗尽
  不删除 trial；successive-halving objective 固定从 healthy Rust `rank_ic@1` Evidence 读取。
- Artifact 层支持同一 manifest 的多 role Parquet/JSON 原子发布，以及按 role 重验 hash、size、
  row count 和 Arrow schema fingerprint 后回读。Experiment Store 从 succeeded attempt 身份解析
  确定路径，不扫描目录、不接受调用方路径。
- Conformance/生产执行产物可同时保留 `factor_values` 与内部 `labels`；Agent 永远看不到 raw
  训练 panel。Evidence 在持久化 JSON 表示上归一化后自哈希，跨 SQLite round-trip 保持身份稳定。
- Novelty tool 只接受 run/study/policy ref：内部重验 final-rung manifests，按
  `(instrument_id,event_time)` 精确对齐，生成 correlation graph、clusters、novelty 和 residual
  artifacts，并为每个组件提交 supplemental Evidence。
- Model tool 只接受 run/study/policy ref：要求每个组件已有 passing novelty Evidence，从 verified
  factor/label artifacts 构造训练集，拟合 ModelArtifact，并将模型、component lineage、training
  hash、turnover/cost evaluation 原子发布。
- 组合模型注册为持久 `ModelCandidate`；selection executor 从持久组件血缘重算组件与组合输出。
  promotion 同时要求 passing selection Evidence 和同 Candidate 的 training/turnover/cost Evidence；
  ModelCandidate 注册时已经强制验证所有组件 novelty Evidence。
- 离线完整 golden flow 覆盖 optimize → 两个 screen rungs → novelty/cluster/residual → model fit →
  selection → promotion；重复 analyze/fit/advance 幂等，SQLite 重开后 study/trial/model lineage 保留。

## 当前质量门

```text
cargo fmt --all --check                              PASS
cargo clippy --workspace --all-targets -- -D warnings PASS
cargo test --workspace                               PASS (103 tests)
Arrow schema fingerprint verification                PASS (12 logical schemas)
JSON contract schema fingerprint verification         PASS (17 schemas)
ruff                                                  PASS
pytest                                                PASS (43 tests)
Python 3.14 ABI3 build                                PASS
```

最新完整 M5 smoke run：8 个 Agent round，1 个 completed study、6/6 succeeded optimizer trials、
1 个持久 ModelCandidate、10 个 verified Experiment/Evidence、1 个同时引用 model-fit 与 selection
Evidence 的 promotion Decision；experiment budget 10/10，reserved 归零。

最新完整 M6 smoke run：7 个 Agent round、4/4 succeeded Experiment、4 份 healthy Evidence、
10 replay emissions/9 valid samples、3 orders/3 fills、fill ratio 1.0、1 个同时引用 replay、
simulation 与 selection Evidence 的 promotion Decision；experiment budget 4/4，reserved 归零。

Rust 测试总数包含 unit/integration tests，doc-tests 当前无用例。数量会随实现继续增长。

## 已完成：Milestone 6.1 — News And Policy Events (`v0.4`)

- 五个一等 Arrow 数据集：news events、policy events、event entity links、event signals 和按
  instrument/time 物化的 event features；schema fingerprint 已冻结。
- Rust Event Store 强制连续 revision、首版 published、后续 corrected/retracted、撤稿终态、
  `published <= received <= available`、policy effective range 和 canonical store hash。
- 实体关联和模型 signal 绑定精确 event revision；late derived data 不回填，signal 的
  `input_content_hash` 必须匹配原文，extractor/linker 配置进入 hash。
- EventFeaturePlan 支持 count/sum/mean/max_abs/exponential_decay、category/domain filter、转载簇
  去重、minimum events、source max available-at 和 plan hash。
- Python 暴露 query/summary/materialize 任务级 API，不重写 Rust 语义。
- Agent Gateway 新增 capability-gated `information.summary`：request 只能给 plan ref；plan 同时
  绑定 Run Snapshot Set 和 event store hash，响应只给聚合，不给 headline/正文/单事件 signal。
- Agent Tool Request Schema 升级至兼容 minor `1.4.0`，加入严格 `information.summary` request。
- Rust/Python 测试覆盖 correction/retraction、late link、signal hash、dedup、policy domain、
  schema/Python binding 和 raw-text-free strict Agent tool。
- 真实 provider adapter、正文授权/存储、Snapshot 批量物化和生产 worker job 仍属于市场接入，
  当前 fixture 不能解释为真实新闻或政策 alpha。

## 已完成：Milestone 6.2 — Model Adapter And Skill Registry (`v0.4.1`)

- Python 新增 `ModelBackend`、`ModelRequest`、`ModelResult` 与 `StructuredModelAdapter`；每轮只接受
  一个严格 `{tool, request}` JSON，并把精确 Tool Contract 交给模型。
- `OpenAICompatibleBackend` 使用标准库连接 hosted/local Chat Completions Endpoint；
  `CallableModelBackend` 可包装 Claude 或其他厂商 SDK，不把 Provider 语义带入 Agent 协议。
- 新增 `SkillManifest`、`SkillRegistry`、`SkillSnapshot`：严格 manifest、语义版本、同版本内容冲突
  检测、确定性选择、Rust canonical hash、模型侧工具 allowlist 和 Gateway capability 预检。
- 新增价格动量、基本面价值、新闻政策事件、日内微观结构四个内置 Skill；Skill 只提供研究指导，
  不执行代码、不读取原始数据，也不是 Rust capability 的授权来源。
- `AgentAction` / `ResearchEvent` 保留 model/provider/response、Tool Contract 与 Skill Snapshot trace；
  action 最终仍由 Rust Gateway 进行 schema、capability、预算、Evidence 与 promotion 验证。
- 冻结 Skill Manifest JSON Schema 和 golden fixture；测试覆盖注册冲突、选择/哈希、tool 逃逸、path
  注入、capability 缺失、Endpoint structured request、模型不可用暂停信号和 Orchestrator 集成。

## 已完成：Milestone 6 — HFT Trade/Quote/L1 (`v0.3`)

- 新增 `fh-replay`：Trade/Quote/L1 canonical total ordering、watermark、late/duplicate/gap/session
  policy、per-instrument L1 state、质量标志和结构化 diagnostic。
- 实现 mid、spread、microprice、book/order-flow imbalance、signed trade volume，以及
  event/time/volume/dollar 四类滚动窗口；价格、数量、成交额状态继续使用整数 storage units。
- Replay checkpoint 绑定完整 ReplayPolicy + session configuration hash，包含 cursor、pending、
  window/book/sequence/dedup state 并自哈希；连续执行与 restore 后执行等价。Checkpoint 通过通用
  Artifact Manifest 原子发布，篡改后 verified reader 明确拒绝。
- `fh-labels` 支持 event-count、calendar-time、排除 session 间断的 trading-time 和 volume
  horizon；支持 mid、microprice、buy/sell/signal-dependent/exit next-executable return、
  minimum quote age、session crossing censor 与 replay quality 传播。
- 新增 `fh-sim`：不可变 SimulationPolicy、replay hash 强绑定、order-entry/cancel/minimum-resting
  latency、精确 maker/taker fee fraction、market/limit、DAY/IOC、共享盘口容量、participation cap、
  partial fill、session-end cancel 和 touch-conservative L1 fill。
- 模拟只读取 `available_at <= decision_time` 的决策中点；同 timestamp 的 market event 先于
  cancel acknowledgement；输出 fill ratio、turnover、fee rate、slippage、capacity 和 adverse
  selection。M6 不虚构 L2 queue position，排队模型保留给 M7。
- Agent Gateway 新增 `hft:replay`/`hft:simulate` capability 和严格 `hft.replay`/
  `hft.simulate` tools。Agent 只能提交 run/candidate/Evidence/plan ref/idempotency key，不能提交
  event rows、orders、latency、fees、fill、score、path、SQL、日期或 split。
- HFT promotion 强制同时引用 passing selection、replay 和 simulation Evidence；replay artifact
  必须含 verified `replay_checkpoint`，simulation artifact 必须含 verified `simulation_result`。
  普通 batch proxy Evidence 不能冒充执行有效性。
- 新增并冻结 ReplayPolicy、SimulationPolicy Schema；LabelSpec 增加 volume horizon，Agent Tool
  Request 升级至 `1.3.0`。Experiment Store 继续从 succeeded attempt 解析 manifest，并支持按
  role 可信读取 JSON，不扫描目录。
- 7-round offline HFT golden flow 跑通 compile → batch proxy → replay → simulation → selection →
  promotion → finish：4/4 Experiment succeeded、4 份 healthy Evidence、10 个 replay emissions、
  9 个有效 label sample、3 orders/3 fills、fill ratio 1.0、预算 4/4 且 reserved 归零。

## 下一批：Milestone 7 — L2、Queue 与分布式执行 (`v0.5`)

1. L2 snapshot/delta book rebuild、合法 recovery point 与 venue-specific correction。
2. queue position、cancel/replace、撮合优先级和更细粒度 adverse-selection 模型。
3. 市场规则 adapter、版本化 tick/fee/auction policy 与首个真实市场验收集。
4. 远程 scheduler/worker、PostgreSQL metadata 和对象存储 adapter，同时保持本地/远程语义一致。

M2/M3 后续增强项（Arrow C Data/PyCapsule、流式低内存执行、完整 neutralization metamorphic
矩阵）继续保留，但不阻塞已完成的单机 deterministic exit gate。

## 市场适配 backlog（不阻塞通用 M1/M2）

- Corporate Action adjusted-view adapter；原始价格保持不可变。
- 首个目标市场的 snapshot replacement/supersedes 运维政策；通用 sealed 注册、set、health
  propagation 与 SQLite lifecycle 已实现。
- 首个目标市场的完整 session、供应商 adapter、sequence/correction 和更多质量规则。

## 仍未冻结的市场适配参数

目标市场、供应商字段、交易所 session、逐笔 sequence/correction 和费用/撮合规则尚未确认。这些不会阻塞通用框架开发，但会阻塞对应 adapter 和高频验收数据冻结。
