# 系统架构

## 1. 架构结论

Factor Harness 采用 **Rust Core + Python Research**：

- Rust 是唯一事实执行层，负责类型、时间、数据、Factor IR、批处理、事件回放、标签、评估、模拟、实验状态、缓存和审计。
- Python 是研究控制层，负责 Agent 编排、研究 API、Notebook/脚本体验、可视化和报告，不重新定义核心计算语义。
- Rust/Python 之间以任务级调用和 Arrow RecordBatch 交换数据，避免逐行 FFI。
- Agent 只通过受约束 Tool Gateway 访问能力，不直接拥有数据存储、元数据库和 locked-test 路径。

```mermaid
flowchart TB
    subgraph PY["Python Research Plane"]
        SDK["Python SDK"]
        MODEL["Model Backend"]
        SKILL["Skill Registry"]
        ORCH["Agent Orchestrator"]
        NOTE["Research Scripts / Notebook"]
        REPORT["Report & Visualization"]
    end

    subgraph API["Stable Boundaries"]
        PYO3["PyO3 + Arrow C Data"]
        TOOLS["Agent Tool Gateway"]
        CLI["fh CLI"]
    end

    subgraph RS["Rust Control Plane"]
        POLICY["Policy / Budget"]
        EXP["Experiment Service"]
        REG["Registry / Lineage"]
        SCHED["Scheduler"]
    end

    subgraph RD["Rust Data Plane"]
        DATA["Data Catalog / Scan"]
        INFO["News / Policy Event PIT"]
        COMP["Factor Compiler"]
        BATCH["Batch Engine"]
        REPLAY["Event Replay"]
        LABEL["Label Engine"]
        EVAL["Evaluation"]
        SIM["Execution Simulator"]
    end

    subgraph STORE["Storage"]
        META["SQLite → PostgreSQL"]
        ART["Local FS → Object Store"]
        PQ["Arrow / Parquet"]
    end

    NOTE --> SDK
    MODEL --> ORCH
    SKILL --> ORCH
    ORCH --> SDK
    SDK --> PYO3
    ORCH --> TOOLS
    CLI --> EXP
    PYO3 --> EXP
    TOOLS --> POLICY
    POLICY --> EXP
    EXP --> SCHED
    EXP --> REG
    SCHED --> DATA
    SCHED --> INFO
    SCHED --> COMP
    SCHED --> BATCH
    INFO --> BATCH
    SCHED --> REPLAY
    BATCH --> LABEL
    REPLAY --> LABEL
    LABEL --> EVAL
    REPLAY --> SIM
    EXP --> META
    DATA --> PQ
    BATCH --> ART
    REPLAY --> ART
    EVAL --> ART
    REPORT --> SDK
```

## 2. 依赖原则

依赖只能向下，不允许循环：

```text
interfaces → application services → domain → execution/data → storage adapters
python SDK → Rust public API
agent orchestrator → public tool API
```

以下行为禁止：

- Python research package 直接读取元数据库并修改状态。
- Evaluation 模块反向调用 Agent。
- Operator 自行打开数据文件、网络或读取测试集。
- Simulation Policy 被因子表达式或 Agent 在实验中修改。
- Data adapter 把供应商股票代码当作永久 instrument identity。

## 3. Rust Workspace

建议根目录使用一个 Cargo workspace：

```text
factor-harness/
├── Cargo.toml
├── crates/
│   ├── fh-types/            # ID、时间、定点数、错误、版本
│   ├── fh-schema/           # Arrow schema 与兼容检查
│   ├── fh-calendar/         # 交易日历、session、clock
│   ├── fh-data/             # catalog、snapshot、scan、财务/新闻/政策 PIT join 与 event feature
│   ├── fh-ir/               # FactorSpec、typed IR、canonicalization
│   ├── fh-operators/        # 内置批量/流式算子
│   ├── fh-compiler/         # 类型/时间检查、DAG 优化、execution plan
│   ├── fh-batch/            # Arrow 批处理执行
│   ├── fh-replay/           # event-time replay、状态与 checkpoint
│   ├── fh-labels/           # 标签编译和计算
│   ├── fh-eval/             # IC、分层、稳健性、新颖性
│   ├── fh-sim/              # M6 L1 费用、延迟、basic fill；L2 queue 留给 M7
│   ├── fh-experiment/       # run、candidate、experiment、artifact
│   ├── fh-policy/           # 授权、预算、split、promotion
│   ├── fh-mining/           # typed mutation、参数搜索、去冗余、组合模型
│   ├── fh-store/            # metadata/artifact traits 与 adapters
│   ├── fh-agent-api/        # Agent tools 的 JSON schema/service
│   ├── fh-cli/              # `fh` 命令行
│   └── fh-python/           # PyO3/maturin binding
├── python/
│   ├── pyproject.toml
│   └── factor_harness/
│       ├── client.py
│       ├── factor.py
│       ├── objective.py
│       ├── agent/
│       │   ├── orchestrator.py
│       │   ├── context.py
│       │   ├── policy_client.py
│       │   └── prompts/
│       ├── analysis/
│       └── reporting/
├── skills/                  # 版本化研究指导、工具 allowlist 与 capability 声明
├── research/                # 用户研究脚本和示例，不参与核心发布
├── schemas/                 # JSON Schema / Arrow schema manifests
├── configs/                 # 示例 policy、calendar、objective
├── fixtures/                # 小型 golden data
├── tests/
│   ├── conformance/
│   ├── leakage/
│   ├── determinism/
│   └── performance/
└── docs/
```

### Crate 边界说明

`fh-types`、`fh-schema` 和 `fh-ir` 保持轻量、稳定，不依赖执行器。`fh-replay` 独立产生
canonical emissions/checkpoint；`fh-labels` 和 `fh-sim` 只消费这些受类型约束的输出，不重新排序
原始事件。`fh-agent-api` 拥有 policy-owned HFT plans，并把 replay/simulation 结果通过
`fh-experiment` 的通用 artifact/Evidence 事务提交。`fh-mining` 依赖 Factor IR/Compiler，但不读取
文件或实验数据库；它只产生确定性 trial、novelty/model facts。

## 4. 核心组件

### 4.1 Data Catalog 与 Snapshot Manager

职责：

- 注册逻辑数据集、schema、分区、统计信息和数据质量规则。
- 把一组文件和元数据封装为不可变 Data Snapshot。
- 把多输入 FactorSpec 所需的多个 sealed Data Snapshot 封装为自哈希 Data Snapshot Set；
  Research Run 只绑定 set ID，不接受未注册的裸 snapshot ID。
- 执行 point-in-time scan、as-of join 和 universe membership 查询。
- 验证新闻/政策修订与撤稿，绑定实体/NLP 模型血缘，并把事件物化为股票 × 决策时点特征。
- 解析交易日历、标的映射、复权和供应商字段。
- 对 sealed snapshot 做文件 hash 和 schema fingerprint 校验。

P0 使用 Parquet manifest；不要把目录当前内容直接当作快照，因为文件后来可能变化。

新闻/政策按 `news_events → event_entity_links → event_signals → event_features` 分层。原文和衍生
模型结果分别封存；`information.summary` 只能使用与 Run Snapshot Set 及 event store content
hash 同时绑定的 plan，不能接受 Agent 自定义时间范围。详见
[新闻与政策事件](./information-events.md)。

### 4.2 Factor Compiler

输入为 FactorSpec，输出不可变 Execution Plan。编译阶段依次执行：

1. JSON/schema validation。
2. 操作符解析和版本绑定。
3. 数据类型、单位和 shape 推导。
4. clock/domain 检查。
5. event-time/available-at 推导。
6. lookback、warm-up 和 state size 推导。
7. 复杂度和资源上限检查。
8. DAG canonicalization、公共子表达式消除和常量折叠。
9. 按注册表真实能力生成 batch/stream support；当前通用 Factor IR 为 batch native、generic
   stream unsupported，高频 event-time 执行由独立 `fh-replay` 内核承担。

编译结果必须包含 compiler version、operator registry hash 和 plan hash。

### 4.3 Batch Engine

用于日频、分钟和高频廉价筛选：

- 以 Arrow RecordBatch 为计算单元。
- 基于 snapshot manifest 做 partition pruning 和 projection pushdown。
- 支持时间序列窗口、截面 barrier、PIT join 和 cached subgraph。
- 结果写入临时 artifact，manifest 原子提交后才视为成功。
- 同一 `experiment_key` 重复执行优先复用已验证结果。

批处理引擎不要求使用 DataFrame 作为公共语义。内部可以使用 Arrow compute、DataFusion 或自研 kernel，但结果必须遵守 Factor IR。

### 4.4 Event Replay Engine

用于 Trade/Quote/L1/L2：

- 按 `(event_time, channel_id, sequence, source_record_id, event_kind, event_hash)` 确定全序；
  缺失 channel/sequence 使用 MAX，quote 在 trade 前，content hash 消除 arrival-order tie-break。
- 显式区分 exchange event time、receive time 和 decision available time。
- 支持 time/event/volume/dollar clock。
- 对乱序、重复、sequence gap、session boundary 和 halt 产生质量事件。
- 在分区边界持久化 operator/window state、L1 book state、cursor、pending、sequence/dedup state
  和 self-hash，并绑定 ReplayPolicy + sessions configuration hash。
- 只在 replay policy 允许时把 late event 合并进状态；默认研究重放以规范化顺序为准。

M6 回放输出是 `ReplayEmission`、structured diagnostic 和 checkpoint；factor snapshot 与 HFT label
由可信 executor 从 emission 构造，simulated order/fill 由 `fh-sim` 构造。这样 replay 不承担评估或
策略职责，且 checkpoint 可以作为普通 verified artifact 恢复。

### 4.5 Label Engine

LabelSpec 与 FactorSpec 分离，避免 Agent 在因子内部读取未来。标签引擎负责：

- horizon 解析：calendar time、trading time、event count、volume。
- price basis：mid、microprice、next executable、VWAP 等。
- purge/embargo 所需边界。
- censored/invalid 样本和 session crossing 规则。
- 标签版本及血缘。

Factor runtime 无法调用 Label Engine；只有 Experiment Planner 能在评估阶段进行受控对齐。

### 4.6 Evaluation 与 Simulation

Evaluation 计算预测性、覆盖、稳定性、成本、新颖性和容量。Simulation 把 replay binding、
手续费、order/cancel/resting latency、participation、L1 basic fill、session end 和 adverse-selection
horizon 封装为不可变 `SimulationPolicy`。M6 的 maker fill 只由 minimum-resting 后、方向明确且穿越
limit 的 trade print 触发；taker 只消费当时可用 quote。Queue position 需要 L2 事实，属于 M7。

指标必须带：metric ID/version、切分、样本数、置信区间/误差、有效性标记和 artifact 来源。Agent 返回的自然语言不能成为指标事实源。

### 4.7 Experiment Service

该服务是状态和幂等性的中心：

- 创建并验证 Research Run。
- 原子保留预算和生成 experiment key。
- 调度 compile/execute/evaluate job。
- 管理 attempt、checkpoint、artifact commit 和 retry。
- 发布 Evidence、Decision 和 Factor Version。
- 传播 invalid snapshot 或 deprecated operator 的影响。
- `request_promotion` 在同一事务内写 Decision、append-only promotion lineage、不可变 Factor
  Version、Candidate promoted 投影与审计；事务内重验 Policy/Gateway 签出的 promotion-state
  hash，并发新增/失效 Evidence 会使旧 authorization 失败，不会出现“过期前沿晋级”或“决策已
  晋级但版本未注册”的半状态。低层 Decision API 明确拒绝 promotion，防止绕过 Gateway。

### 4.8 Policy Engine

Policy Engine 位于 Agent 和 Experiment Service 之间：

- 根据 tool capability 授权操作。
- 固定 Split Plan 和 Evaluation Plan。
- 原子扣减候选、实验、扫描字节和 CPU 预算，并以 Run 创建时间强制墙钟截止；selection/
  locked-test 访问按 family 与全局计数。Agent token 限额属于模型适配器/编排层，不进入执行器事实。
- 执行硬门槛和版本化 `promotion-pareto@1`：从 healthy passing selection Evidence 构建
  predictive/stability/turnover/cost/capacity/novelty/complexity 独立维度，只有当前非支配
  Candidate 可进入原子 promotion transaction；Agent 不能提供维度或总分。
- 控制 selection/locked-test 可见字段。
- 审计人工或自动审批。

## 5. 两条执行路径

### 5.1 日频/分钟路径

```mermaid
sequenceDiagram
    participant A as Agent
    participant P as Policy
    participant E as Experiment Service
    participant C as Compiler
    participant B as Batch Engine
    participant V as Evaluator
    A->>P: compile_candidate(FactorSpec)
    P->>E: authorized compile
    E->>C: compile immutable spec
    C-->>E: plan hash + diagnostics
    A->>P: run_screen(candidate_id)
    P->>E: reserve budget
    E->>B: execute(snapshot, exploration split)
    B-->>E: factor artifact manifest
    E->>V: evaluate(locked EvaluationPlan)
    V-->>E: Evidence
    E-->>A: filtered evidence view
```

### 5.2 高频路径

高频候选先走 batch screen，达到阈值后才进入 replay 和 execution simulation：

```mermaid
flowchart LR
    A["Sealed Trade/Quote snapshot"] --> B["Batch proxy Experiment"]
    B -->|"passing batch Evidence"| C["hft.replay / ReplayPolicy"]
    C --> D["Replay artifact: emissions + labels + checkpoint"]
    D -->|"passing replay Evidence"| E["hft.simulate / SimulationPolicy"]
    E --> F["Simulation artifact: orders + fills + metrics"]
    F -->|"passing simulation Evidence"| G["Selection Experiment"]
    G -->|"selection Evidence"| H{"Promotion gate"}
    D --> H
    F --> H
```

每一箭头都传 Evidence/artifact identity，不传 raw rows。Replay 和 simulation 各消费一个独立
Experiment budget；失败、取消或 artifact 校验失败不会留下 passing Evidence。“预测有效”与
“执行有效”是两个状态；仅有 mid-price IC 或 batch proxy 的候选不能晋级。HFT promotion 必须
同时引用同候选的 healthy selection、replay 和 simulation Evidence。

## 6. Rust/Python 边界

### Rust 所有权

- Schema、ID、时间、定点数和错误码。
- FactorSpec 解析、canonicalization 和 hash。
- Operator 数学、状态和确定性。
- 数据 scan、join、replay、标签、评估和模拟。
- Experiment 状态、预算、幂等和 artifact commit。
- 审计与 capability enforcement。

### Python 所有权

- Research Objective 的便利构造器。
- Agent prompt/context 组装和模型适配器。
- Skill manifest 注册、版本选择、内容寻址 Snapshot 和模型侧工具白名单。
- 工具调用循环、停止策略的客户端呈现。
- 读取 Evidence 后的报告、图表和 Notebook 分析。
- 用户自有的研究脚本与二次分析。

### 跨边界规则

- 大数据：Arrow C Data Interface/Arrow PyCapsule，或 Arrow IPC 文件；不转成 Python 对象列表。
- 控制对象：版本化 JSON/MessagePack；公开协议以 JSON Schema 为准。
- 异步任务：返回 job/experiment ID，客户端轮询或订阅事件。
- Exception：Rust error code 稳定映射到 Python exception hierarchy。
- 不跨边界传递内部 trait object、裸文件句柄或数据库 transaction。
- Skill 只影响模型上下文，不能签发 capability、提交 Evidence 或改变 Rust Policy；模型产生的
  action 必须再次通过 Tool Gateway。

## 7. 存储架构

P0 分为三个事实域：

1. Metadata Store：对象状态、索引、权限、预算和引用；SQLite WAL。
2. Artifact Store：spec、plan、metrics、report、checkpoint；本地目录并遵守对象存储语义。
3. Columnar Store：市场数据、因子值、标签和样本；Parquet + Arrow。

物理目录和字段见 [data-formats.md](./data-formats.md)。所有 artifact 使用先写临时对象、校验 hash、再原子发布 manifest 的提交协议。消费者只读取 manifest 引用的对象。

## 8. 可观测性

### Trace

一次 tool call 到 Experiment/partition/operator error 共享 W3C trace context。关键 span：policy authorization、budget reserve、snapshot scan、compile、partition execute、artifact commit、evaluate、decision。

### Structured logs

最低字段：`timestamp`、`level`、`trace_id`、`run_id`、`experiment_id`、`component`、`event`、`error_code`。日志不能包含 locked-test 边界、密钥或未授权原始记录。

### Metrics

- queue/running jobs、吞吐、延迟、扫描字节、内存峰值。
- cache hit、retry、checkpoint recovery、artifact commit failure。
- candidate/experiment 预算使用和重复 family 比例。
- data quality violations 和 affected lineage 数量。

## 9. 安全与隔离

- Agent capability token 绑定 run、tool、dataset scope、split 和 expiry。
- 模型 Adapter 只接受单个严格 JSON Action；Skill Snapshot 绑定 manifest content hash，同一
  `name@version` 不允许静默替换内容。
- Rust operator 默认纯函数/受控状态机，不开放文件、网络和时钟。
- P0 禁止 Agent 自定义代码；手工 Python plugin 产物标记 `untrusted`，不能自动 promotion。
- P2 WASM runtime 设 fuel、memory、timeout、无网络、预打开只读 Arrow input。
- Artifact 路径由 ID 解析，API 不接受任意绝对路径。
- Audit store 追加写；高风险状态变更与 audit 同事务提交。

## 10. 本地与远程部署

### P0 Local Mode

Python process 加载 `fh-python`，Rust 内部线程池执行任务；SQLite 与 artifact/data 目录位于配置的 workspace。CLI 和 Python 共享同一个 Rust service façade。

### P1 Service Mode

`fh-agent-api`/Experiment Service 独立进程，远程 worker 从队列获取不可变 execution descriptor。元数据切换 PostgreSQL，artifact/data 使用对象存储。Agent Tool API 不变。

### Compatibility requirement

Execution descriptor、FactorSpec、Data Snapshot manifest 和 artifact manifest 必须在两种模式中完全一致。远程模式只是 transport/scheduler adapter，不能产生第二套语义。

## 11. 架构验收

- 依赖图不存在 Python → 数据库写入或 Operator → 外部 I/O 的旁路。
- 同一 FactorSpec 在 Python、CLI 和 Tool API 得到相同 spec hash 和 plan hash。
- 大批量结果跨语言传递不发生逐行 Python materialization。
- 本地执行产生的 artifact 可被未来远程 reader 读取。
- 任意实验都能解析完整血缘，任意 invalid snapshot 都能找到受影响结果。
- 取消、崩溃和重复提交不会产生两个 succeeded 事实结果或重复预算扣减。
