# Agent-driven Factor Harness PRD

- Product / feature：Factor Harness
- Document type：`new_prd`
- Document topology：`multi_document_bundle`
- Version：0.4
- Status：Implemented framework baseline; provider onboarding pending
- Owner：待指定
- Last updated：2026-08-15
- Source inputs：用户需求讨论；已实现仓库基线
- Companion checklist：[Checklist.md](./Checklist.md)

## 1. Executive Summary

Factor Harness 是一个由 Agent 驱动的自动因子研究环境。Agent 负责提出可证伪假设、选择研究方向、解释实验结果和决定下一轮探索；Rust 核心负责数据读取、因子编译、批处理、事件回放、标签、评估、回测、预算与审计；Python 提供研究 API、Agent 编排、Notebook 和报告分析。

本版本首先建立可信的离线自动研究闭环，并为日频多因子和高频因子共享同一套时间语义、Factor IR、实验血缘和晋级治理。P0 不尝试提供实盘下单、投资建议或完全无人监督的生产发布。

## 2. Input Summary And Baseline

- 输入一：需要覆盖多因子和高频因子挖掘。
- 输入二：核心目标是让 Agent 在 Harness 中自动分析和挖掘因子。
- 输入三：框架使用 Rust，研究脚本和 Agent 使用 Python。
- Baseline：无历史 PRD、代码或数据格式；当前设计为新建基线。
- Authority：用户明确的语言边界优先于早期 Python-first 假设。

## 3. Version Delta Summary

Not applicable：这是首版 PRD，没有历史基线。

## 4. Problem Statement

传统因子研究通常分散在 Notebook、脚本和临时回测中，容易产生未来函数、样本外污染、重复试验、口径漂移和不可复现。单纯让 Agent 写代码会进一步放大这些问题：Agent 可以不自觉地修改标签、切分、费用或参数，直到得到看似优秀的结果。

系统需要把自动研究变成受控的科学实验：Agent 只能提出假设并调用受约束工具，所有数值事实由确定性引擎产生，所有尝试包括失败尝试都被记录，并且锁定测试集、资源预算和晋级规则由 Harness 强制执行。

## 5. Goals

### Primary goal

建立一条可复现、可审计、可扩展的 Agent 自动因子研究闭环，能够从研究目标出发自动产生候选、执行评估、分析失败、继续迭代，并输出可晋级因子及完整证据包。

### Secondary goals

- 让日频/分钟多因子与逐笔/L1/L2 高频因子共享统一 FactorSpec 和实验治理。
- 用 Rust 提供确定性、高性能核心，用 Python 提供研究效率。
- 防止未来函数、测试集挖掘、数据版本漂移和指标伪造。
- 支持单机起步，并保留远程调度、对象存储和分布式执行边界。
- 让失败实验成为可检索研究记忆，减少重复搜索。

### Success outcomes

- 给定数据快照、研究目标和预算，系统能无人干预完成一次有限自动研究任务。
- 任意候选都能追溯到假设、FactorSpec、数据快照、引擎版本、评估计划和决策。
- 相同输入重复运行得到相同结果，或明确标出允许的数值容差。
- Agent 无法绕过数据切分、测试集授权或实验预算。

## 6. Non-Goals

- P0 不提供实盘下单、OMS、交易所连接和生产风控。
- 不承诺产生盈利因子，也不把统计相关性表达为投资建议。
- P0 不允许 Agent 自动执行任意本机代码或自行安装依赖。
- 不用 LLM 替代指标计算、统计检验、撮合或成本模拟。
- P0 不以图形化 Web 控制台为交付门；CLI、Python API 和结构化报告足够。
- 不在首版实现跨集群实时流计算。

## 7. Users / Scenarios

### Primary user

量化研究员或研究工程师：定义市场、频率、数据域、预测目标、约束和预算，启动自动研究任务，审核候选和证据。

### Secondary users

- 数据工程师：接入数据源、维护 schema、质量规则和快照。
- 平台工程师：维护执行器、存储、调度和可观测性。
- 风险/研究审核者：审批 locked-test 访问或候选晋级策略。

### Key scenarios

1. Agent 在日频股票池中寻找与现有因子低相关、成本后稳定的截面因子。
2. Agent 围绕某个微观结构假设搜索窗口和变换，并通过两阶段漏斗筛选高频因子。
3. 研究员复现过去一次候选晋级，验证当时使用的数据和引擎版本。
4. 数据快照被发现存在问题，平台标记失效并识别受影响的全部实验。
5. Agent 组合公告、新闻、政策、行情和基本面，按当时真实可用时间挖掘事件因子。

## 8. Scope

### In Scope

- `P0` Rust 类型、数据、IR、编译、批处理、标签、评估、实验与 CLI 核心。
- `P0` Python bindings、研究 API、Agent orchestrator 和报告接口。
- `P0` FactorSpec DSL、内置算子、静态检查与内容寻址版本。
- `P0` Research Run、Candidate、Experiment、Evidence、Decision 和审计模型。
- `P0` exploration/selection/locked-test 隔离、预算和晋级策略。
- `P0` 日频/分钟端到端自动研究闭环。
- `P1` 多因子组合、冗余聚类和参数优化器。
- `P1` Trade/Quote/L1 事件回放和执行成本模拟。
- `P1` 新闻/政策修订、实体关联、版本化 NLP 信号和 PIT 事件因子接口。
- `P2` L2 盘口、队列模型、WASM 自定义算子和分布式执行。

### Out of Scope

- 实盘订单路由和账户管理。
- 自动发布到生产交易系统。
- 未经沙箱和审核的任意代码执行。
- 面向非研究用户的投资产品界面。

## 9. Document Split Strategy

本版本采用多文档设计包。架构、Agent 治理、因子 IR、接口和数据格式分别需要独立深度，同时由不同实现模块负责；放在单一 PRD 会掩盖字段和生命周期缺口。

- PRD：范围、优先级、验收和风险。
- Architecture：组件和语言边界。
- Agent Protocol：自动研究行为与权限。
- Factor IR：表达式和执行语义。
- Interfaces：跨语言和外部调用契约。
- Data Formats：逻辑及物理数据模型。
- Roadmap：实现次序和发布门。

共享术语由 [README.md](./README.md) 定义，共享未决事项由 [Checklist.md](./Checklist.md) 管理。

## 10. Product / Workflow Overview

```mermaid
flowchart TD
    Goal["Research Objective + Budget"] --> Context["Build Authorized Context"]
    Context --> Hypothesis["Agent Proposes Hypothesis"]
    Hypothesis --> Spec["Generate FactorSpec"]
    Spec --> Compile["Rust Compile + Static Gates"]
    Compile --> Screen["Exploration Screening"]
    Screen --> Evaluate["Selection Evaluation"]
    Evaluate --> Robust["Robustness + Novelty + Cost"]
    Robust --> Decision{"Policy Decision"}
    Decision -->|reject/refine| Memory["Append Failure Evidence"]
    Decision -->|promote| Registry["Immutable Factor Version"]
    Memory --> Context
```

核心对象包括 Research Run、Hypothesis、Candidate、FactorSpec、Experiment、Evidence、Decision、Factor Version、Data Snapshot 和 Split Plan。详细生命周期见 [Agent 研究协议](./agent-research-protocol.md)。

重要假设：Agent 只能看到授权上下文和工具返回的统计摘要；它不拥有数据路径、任意 SQL、任意日期范围或 locked-test 密钥。

## 11. Interaction Design And User Flows

### Entry points

- Python：`ResearchClient.start_run(...)`。
- CLI：`fh research start --config objective.yaml`。
- P1：Agent Tool Gateway 的远程调用。

### Main flow

1. 用户提交目标、可用数据域、预测周期、约束、预算和晋级政策。
2. Harness 校验数据快照和 Split Plan，创建 Research Run。
3. Agent 循环提出假设和 FactorSpec。
4. Rust 执行器编译、筛选、评估并返回结构化 Evidence。
5. Agent 引用 Evidence 作出 refine/reject/request-promotion 决策。
6. Policy Engine 决定是否允许 selection 或 locked-test。
7. 任务以 completed、budget_exhausted、cancelled 或 failed 结束，并生成报告。

### Branch and recovery

- 编译错误：返回可定位节点和修正建议，Candidate 保持 draft 或进入 rejected。
- 数据质量门失败：暂停相关实验，不允许 Agent 修改门槛规避。
- 可重试执行错误：从分区检查点恢复，保持同一 experiment ID。
- 不可重试错误：记录失败证据，任务根据策略继续其他候选或终止。
- 用户取消：停止发放新工作，完成或安全中断在途分区，保留中间产物。
- 预算耗尽：不再发起实验，生成当前 Pareto frontier 和失败摘要。

### Visible states

所有入口必须显示 pending、running、paused、completed、failed、cancelled、budget_exhausted；错误必须包含 `trace_id`、是否可重试、影响范围和下一步。

### Handoff

P0 允许 Policy Engine 自动执行晋级。若配置要求人工审批，Research Run 进入 `awaiting_approval`，审批者只能授权测试访问，不能改写候选或既有证据。

## 11A. React Prototype Follow-On

不推荐。当前关键交互是机器可调用的研究状态机和 CLI/Python 工作流，Web UI 不影响 P0 架构有效性。待任务、候选和审批流稳定后再考虑控制台。

## 12. Requirements

### R1 — 可控自动研究循环

- Priority：`P0`
- Source：用户需求
- Requirement：系统能在固定预算内自动执行 context → hypothesis → candidate → experiment → evidence → decision 循环，并以明确终态停止。
- Rationale：这是 Harness 区别于普通因子库的核心能力。
- Acceptance：用固定样例启动任务后，至少能产生一个接受或拒绝的候选；全部 Agent 决策引用真实 evidence ID；预算耗尽时不再创建实验。

### R2 — Rust 事实执行层

- Priority：`P0`
- Source：用户需求
- Requirement：数据协议、Factor IR、编译、批处理、事件语义、标签、评估、实验状态和审计由 Rust 实现；Python 不复制核心语义。
- Rationale：保证性能、一致性和长期可维护性。
- Acceptance：Python 端通过稳定 binding/API 使用 Rust；同一规范不存在独立 Python 参考实现作为生产路径。

### R3 — Python 研究体验

- Priority：`P0`
- Source：用户需求
- Requirement：提供 Python API、Agent orchestrator、Notebook/脚本辅助和报告分析；数据交换优先使用 Arrow 零拷贝。
- Acceptance：研究脚本不需要了解 Rust 内部结构即可启动任务、查询状态、读取结果和生成报告。

### R4 — 声明式 FactorSpec 与有类型 IR

- Priority：`P0`
- Requirement：Agent 默认只能提交声明式 FactorSpec；编译器必须验证类型、时钟、输入、历史窗口、可用时间、跨截面边界和复杂度。
- Acceptance：非法未来引用、错误维度、流式不支持算子和超预算图在运行前被拒绝。

### R5 — Point-in-time 与无未来函数

- Priority：`P0`
- Requirement：所有数据和因子具有 `event_time` 与 `available_at` 语义；决策只能读取在决策时点已可用的数据。
- Acceptance：内置泄漏测试覆盖财务修订、bar close、标签 horizon、跨截面聚合和 replay delay。

### R6 — 不可变数据与实验血缘

- Priority：`P0`
- Requirement：实验必须引用 sealed Data Snapshot、Factor Version/候选 hash、Split Plan、Evaluation Plan、Simulation Policy 和 Engine Build。
- Acceptance：任意结果可以通过 manifest 解析完整输入；封存对象不能原地修改。

### R7 — 锁定测试集治理

- Priority：`P0`
- Requirement：Harness 服务端强制 exploration、selection 和 locked-test 的访问策略、次数和权限，Agent 不能选择任意时间区间绕过。
- Acceptance：未授权调用返回不可重试权限错误；所有测试访问进入审计日志。

### R8 — 实验预算和去重

- Priority：`P0`
- Requirement：Research Run 支持候选数、实验数、CPU 时间、扫描字节、墙钟时间和测试访问预算；语义相同的实验使用幂等键去重。
- Acceptance：并发重复提交只产生一个事实结果；预算扣减是原子的。

### R9 — 失败记忆与可审计决策

- Priority：`P0`
- Requirement：失败候选、编译错误、差指标和拒绝原因不可从研究历史中删除；Agent 后续上下文能按因子族检索这些记录。
- Acceptance：研究报告列出全部尝试、聚合失败模式和被缓存/去重的实验。

### R10 — 多目标晋级

- Priority：`P0`
- Requirement：晋级必须先通过硬门槛，再按预测性、稳定性、成本、换手、容量和新颖性组成 Pareto frontier；不能只优化单一 Sharpe/IC。
- Acceptance：门槛和指标版本化；Agent 不能在任务中修改 locked policy。

### R11 — 多因子研究

- Priority：`P1`
- Requirement：支持因子去冗余、残差化、组合模型、walk-forward、purge/embargo 和组合成本评估。
- Acceptance：组合训练只使用获授权切分，预处理参数仅在训练样本拟合。

### R12 — 高频两阶段漏斗

- Priority：`P1`
- Requirement：高频候选先批量进行廉价预测性筛选，再对少量候选进行事件回放、延迟、与其
  声明 validation level 相符的成交模型和成本验证。P1/L1 使用 conservative touch/basic-fill；
  L2 queue position 属于 P2/M7 的市场适配扩展，不得在 L1 结果中虚构。
- Acceptance：未通过 replay 与 simulation 的高频候选不能标记为 execution-validated；报告必须
  明示 L1/L2 validation level。

### R13 — 批量/流式一致性

- Priority：`P1`
- Requirement：同时支持两种执行模式的算子必须通过 golden stream 的一致性测试。
- Acceptance：结果在算子声明的绝对/相对容差内一致；不支持一致性的算子必须显式标记执行域。

### R14 — 自定义算子扩展

- Priority：`P2`
- Requirement：支持受签名和能力限制的 Rust/WASM 自定义算子；Python 自定义代码只用于沙箱探索，默认不能自动晋级。
- Acceptance：自定义算子声明资源上限、确定性和允许输入，不能访问网络或任意文件。

### R15 — 分布式与在线扩展

- Priority：`P2`
- Requirement：在不改变 FactorSpec、数据 manifest 和实验协议的前提下支持远程 worker、对象存储和在线 replay/feature serving。
- Acceptance：本地与远程执行产生兼容 artifact 和相同血缘字段。

### R16 — 新闻与政策事件研究

- Priority：`P1`
- Requirement：新闻、公告和政策必须以不可变修订、published/received/available 知识时间、撤稿、
  转载去重、实体关联和版本化 NLP/规则信号进入研究；Agent 只能引用 snapshot-bound 聚合计划，
  不能提交自称的情绪、实体或发布时间事实。
- Acceptance：Arrow 契约、Rust/Python query/summary/materialize 接口和 Agent summary tool 可用；
  测试覆盖更正/撤稿不回填、late entity link、signal content hash、转载去重和 Run Snapshot Set
  绑定。真实供应商接入必须另行冻结字段映射、内容授权和 latency 基线。

### R17 — 模型 Adapter 与 Skill Registry

- Priority：`P1`
- Requirement：提供 provider-neutral 的结构化模型 Adapter、OpenAI-compatible HTTP Backend 与
  任意厂商 SDK Callable Backend；研究 Skill 必须使用严格 manifest、语义版本、Rust canonical
  content hash、模型侧工具白名单和所需 capability 声明。模型每轮只能产生一个结构化
  `AgentAction`，Skill 不得执行代码或成为 Tool Gateway 的授权来源。
- Acceptance：同名同版本不同内容被拒绝；Skill tool/capability 越界、模型返回额外字段、path/SQL/
  raw rows 注入和非 JSON 输出在 Gateway 前失败；端点临时不可用触发 checkpoint + pause；所有合法
  action 仍必须经过 Rust Gateway、预算、Evidence 与 promotion policy。

## 13. Acceptance And Review Completion

本 PRD 可评审完成的条件：P0 范围、对象生命周期、Rust/Python 边界、Agent 权限、数据格式、API、发布阶段和主要风险均有明确权威文档；市场特定参数可以作为 pending 项保留。

P0 产品完成的最小条件：固定样例数据上的 Agent 研究闭环通过；泄漏、幂等、确定性、预算、测试隔离和血缘测试全部通过；失败和取消场景可恢复或可诊断。

负向验收：Agent 不得通过自定义日期、任意代码、修改 policy、直接读取测试文件或伪造 Evidence 绕过治理。

## 14. Success Metrics And Observability

### Research quality

- 重复候选率、失败原因复用率、selection/locked-test 转化率。
- 候选相对基线的新颖性、样本外稳定性和成本后存活率。
- Agent 决策引用有效 Evidence 的比例，目标 100%。

### Reliability

- 相同实验可重复率，目标 100%（数值容差内）。
- 实验成功率、重试率、缓存命中率、恢复成功率。
- 数据质量门失败率和受影响实验识别完整率。

### Cost

- 每个晋级候选的 CPU 时间、扫描字节、墙钟时间和 Agent token 消耗。
- 廉价筛选淘汰比例以及 full replay 的资源利用率。

### Observability

每个 Research Run、Experiment、artifact 都携带 trace ID；Rust 和 Python 使用结构化日志及 OpenTelemetry context。P0 可以输出本地 JSONL/OTLP，不绑定具体监控供应商。

## 15. Abuse / Misuse / Failure Modes

- 测试集挖掘：服务端隐藏路径和时间边界，限制访问次数，记录每次授权。
- 重复参数搜索：Factor IR canonicalization、family fingerprint 和实验幂等键去重。
- 指标挑选：Evaluation Plan 在 run 开始前锁定，新增指标不能追溯改变晋级结论。
- 任意代码执行：P0 Agent 仅提交 DSL；自定义代码进入隔离 worker，禁止网络和未声明文件。
- 资源失控：多维预算、执行超时、内存/输出上限和任务取消。
- 数据污染：sealed snapshot 文件 hash 校验；发现问题后标记 invalid 并传播影响。
- 半完成状态：实验结果仅在 manifest 原子提交后变为 succeeded。
- Agent 幻觉：任何数值结论必须引用系统 Evidence；报告区分事实、推断和建议。
- 高并发竞态：预算扣减、晋级和测试访问通过事务/compare-and-swap 保证一次性。

## 16. Data Model And Key Fields

主要研究对象及关键字段：

- ResearchRun：`id`、objective、policy、budget、authorized_scope、state、timestamps。
- Hypothesis：`id`、mechanism、expected_sign、horizon、regime、inputs、falsification。
- Candidate：`id`、hypothesis_id、factor_spec_hash、family_hash、state、origin。
- Experiment：`id`、experiment_key、candidate_id、snapshot_id、split_plan_id、evaluation_plan_id、engine_build_id、state。
- Evidence：`id`、experiment_id、metric_set、diagnostics、artifact_refs、producer。
- Decision：`id`、run_id、candidate_id、action、evidence_refs、reason、actor。
- FactorVersion：content hash、spec、operator registry version、status、lineage。
- DataSnapshot：manifest、schema fingerprints、quality report、state。

详细字段和物理类型见 [data-formats.md](./data-formats.md)。所有系统 ID 使用 UUIDv7；内容身份使用 BLAKE3 hash。

## 17. Notification / Audit / Traceability

P0 通知以 CLI/Python 状态事件和可选 Webhook 为主。以下事件必须形成不可变审计记录：run 创建/取消、policy 变更、预算调整、snapshot seal/invalid、selection/locked-test 授权、候选晋级/拒绝、factor deprecate 和自定义算子加载。

通知可以失败和重试，但不能影响事实状态；审计写入失败时，高风险状态变更必须拒绝提交。

## 18. Object Lifecycle And Interaction Review

- Research Run：created → validating → running ↔ awaiting_approval/paused → completed/budget_exhausted/cancelled/failed。
- Candidate：draft → compiled → screened → evaluated → promoted/rejected；随后可 deprecated/archived，不可修改原版本。
- Experiment：pending → running → succeeded/failed/cancelled；失败可在同一 ID 下创建 attempt，但不能覆盖历史 attempt。
- Data Snapshot：draft → validating → sealed；随后可 invalid/archived。invalid 不删除历史结果，但使其带受影响标记。
- Factor Version：registered → active → deprecated → archived；新语义必须创建新版本。

关键耦合：Experiment 只能引用 sealed snapshot；Evidence 只能由 succeeded experiment 产生；Decision 必须引用 Evidence；Promotion 创建不可变 Factor Version；snapshot invalidation 传播到 Evidence 和 Factor Version 的健康状态。

没有当前 review blocker。市场具体交易规则和人工审批策略保留为非阻塞开放问题。

## 19. Dependencies And Constraints

- Rust stable、Cargo workspace、Arrow/Parquet 生态、PyO3/maturin。
- Python 3.12+、PyArrow；Polars/DuckDB 只作为研究侧可选工具，不作为事实语义来源。
- P0 元数据 SQLite，artifact 本地文件/兼容对象存储目录。
- 需要至少一份带 point-in-time 时间语义的样例数据才能完成端到端验收。
- 市场交易日历、复权和撮合规则是市场适配器责任，不可硬编码进通用 IR。

## 20. Migration / Rollout / Compatibility

- Phase 0：冻结 schema v1、FactorSpec v1、golden data 和兼容测试。
- Phase 1/P0：单机离线日频/分钟自动研究闭环。
- Phase 2/P1：多因子搜索、Trade/Quote replay 与成本模拟。
- Phase 3/P2：L2、分布式、WASM 和在线一致性。

Schema 遵循向后读取兼容：增加 optional 字段为 minor，删除/改义为 major。Reader 必须拒绝未知 major。回滚通过保留旧 engine build 和不可变 artifact 实现，不原地迁移历史结果。

## 21. Content / Messaging Strategy

主要界面是 CLI、Python exception、研究报告和 Agent tool response。

- 错误信息必须说明发生了什么、影响什么、能否重试和下一步。
- 数据不足和零候选是合法空状态，不以系统失败表达。
- 报告必须区分：Executor Fact、Agent Interpretation、Recommendation。
- 对 leakage、locked-test 和 invalid snapshot 使用明确高风险措辞，不能静默降级。
- 当前无需视觉资产。

## 22. Prototype Recommendation

- Prototype recommended：no
- Why：需要验证的是执行和治理协议，不是页面布局。
- 下一步应实现 CLI/Python vertical slice 和 golden-data 验收，而非 React 原型。

## 23. Risks

- 数据时间语义错误会让整个研究闭环产生伪证据。缓解：point-in-time schema、golden data 和泄漏变形测试。
- Rust 与 Python 边界过细会产生频繁跨语言开销。缓解：以 Arrow RecordBatch 和任务级 API 交换，不逐行调用。
- Agent 反复适配 selection 指标仍会过拟合。缓解：family-level attempt ledger、访问预算和 locked-test。
- 高频模拟真实性不足。缓解：将 prediction-valid 与 execution-valid 状态分开，市场规则版本化。
- DSL 过窄限制创新，过宽破坏治理。缓解：P0 内置 DSL，P2 引入受能力限制的 WASM。
- 单一综合评分容易被 Agent 游戏。缓解：硬门槛加多目标 Pareto frontier。

## 24. Open Questions

非阻塞：

- 首个目标市场与数据供应商是什么？
- P0 首批数据是否包含分钟、逐笔成交或 L1？
- locked-test 是否强制人工审批？
- P1 是否要求在线因子服务，还是继续离线回放？
- 自定义算子的首选扩展格式是 Rust crate、WASM，还是两者都支持？

## 25. Acceptance Summary

本版本设计完成的标准是：实现者可以仅根据本设计包建立仓库、实现 P0 端到端链路、构造兼容数据、调用稳定接口，并判断每个阶段是否通过；未确认的市场参数不会改变核心对象和协议。

## 26. Completeness Check

- 已覆盖：摘要、问题、目标、非目标、用户、范围、工作流、需求、验收、指标、失败模式、数据模型、审计、生命周期、依赖、发布、消息、风险和开放问题。
- 使用假设：市场中立、离线/单机 P0、SQLite、本地或对象存储兼容目录、自动 policy 可完成 P0 晋级。
- Not applicable：历史版本差异、React 原型、视觉资产。
- 仍需跟进：目标市场、数据源、市场参数、人工审批和自定义算子隔离，均记录于 [Checklist.md](./Checklist.md)。
