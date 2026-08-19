<div align="center">

# Factor Harness

### Agent-Driven Quantitative Factor Research

**让 Agent 提出假设，让 Rust 生成事实。**
一个面向多因子、日内与 L1 高频研究的可治理、可复现、可审计因子挖掘框架。

[![CI](https://github.com/xinjiyuan97/factor-harness/actions/workflows/ci.yml/badge.svg)](https://github.com/xinjiyuan97/factor-harness/actions/workflows/ci.yml)
![Rust 1.92](https://img.shields.io/badge/Rust-1.92.0-000000?logo=rust)
![Python 3.12+](https://img.shields.io/badge/Python-%E2%89%A53.12-3776AB?logo=python&logoColor=white)
![Status](https://img.shields.io/badge/status-Milestone%206.2-2F855A)

[快速开始](#快速开始) · [自动研究闭环](#自动研究闭环) · [能力地图](#能力地图) · [接入模型](#接入自己的模型) · [设计文档](./docs/README.md)

</div>

---

Factor Harness 把大模型放在“研究决策者”的位置，而不是让它直接读写数据库、计算指标或挑选测试集。Agent 负责提出可证伪假设、选择下一步实验和解释证据；Rust 核心负责数据时间语义、因子编译、执行、评估、预算、晋级与审计；Python 提供模型适配、研究编排和报告体验。

> [!IMPORTANT]
> 当前已经跑通单机、离线、内置 DSL 的自动研究闭环，但“接入一个模型”并不等于立刻获得真实市场 Alpha。开始真实挖掘前，还需要接入数据供应商、注册 sealed Snapshot Set，并配置真实执行计划与 Worker。仓库内示例使用固定 fixture 验证协议与实现，不代表真实收益。

## 为什么需要 Harness

普通的 LLM + 回测脚本很容易出现四类问题：未来数据泄漏、只保留最优结果、实验口径漂移，以及模型无限消耗数据和算力。Factor Harness 将这些问题变成系统约束：

- **事实不可伪造**：指标、Evidence、Factor Version 只能由 Rust 执行层发布。
- **时间不可穿越**：统一处理 event time、receive time、available time、基本面修订和事件更正。
- **实验不可失忆**：失败、裁剪、重试、缓存复用和预算消耗全部进入 append-only 审计事实。
- **选择不可偷看**：exploration、selection、locked-test 分层授权，并按因子族限制访问次数。
- **结果可复现**：FactorSpec、Snapshot、Plan、Artifact 和模型均使用版本化内容身份。
- **晋级不是单指标竞赛**：`promotion-pareto@1` 同时保留预测性、稳定性、交易性、容量、新颖性和复杂度。

## 自动研究闭环

```mermaid
flowchart LR
    O["Observe<br/>目标、预算、失败记忆、事件摘要"] --> H["Hypothesize<br/>提出机制与可证伪条件"]
    H --> C["Compile<br/>类型、时间、单位、泄漏检查"]
    C --> S["Screen<br/>探索集廉价筛选"]
    S --> A["Analyze<br/>读取 Rust Evidence"]
    A -->|refine| H
    A -->|reject| M["Memory<br/>记录失败模式"]
    M --> O
    A -->|validate| V["Validate<br/>选择集、回放、成本与稳健性"]
    V -->|未通过| H
    V -->|通过硬门槛| P["Promote<br/>Pareto 晋级与不可变版本"]
    P --> O
    O -->|预算、轮次或目标满足| R["Report<br/>完整报告与审计清单"]
```

循环由 `ResearchOrchestrator` 驱动，并支持：

- max-round、no-improvement、预算耗尽和显式完成等停止条件；
- 模型暂时不可用时 checkpoint + pause，恢复后从已提交轮次继续；
- typed grammar、网格/随机/successive halving 参数搜索；
- 因子相关性聚类、Ridge residualization、组合模型和 walk-forward；
- 基于失败分类与历史 Evidence 的下一轮上下文。

## 能力地图

| 模块 | 已实现能力 | 可信边界 |
| --- | --- | --- |
| Agent Loop | Hypothesis → Candidate → Experiment → Evidence → Decision → Report | Agent 只能调用受限 Tool Gateway，不能提交自造指标 |
| Model & Skill | Callable/OpenAI-compatible Backend、严格 JSON Action、版本化 Skill Registry | Skill 只提供研究指导和模型侧白名单，不拥有执行权限 |
| 多因子挖掘 | 参数优化、typed mutation、去冗余、残差化、等权/IC/Ridge 组合 | 所有 trial 均预先登记，训练数据不进入 Agent 请求 |
| 日频与分钟 | Arrow 批处理、滚动/截面算子、PIT join、标签与稳健性评估 | Rust 是唯一执行语义，Python 只构造 FactorSpec |
| L1 高频 | Trade/Quote 回放、checkpoint、事件标签、延迟/费用/basic fill 模拟 | 当前是 conservative L1 fill，不宣称 L2 queue-valid |
| 基本面 | Fundamental revision store、双时间 as-of join、Universe PIT | 同时约束 `effective_at` 与 `available_at` |
| 新闻与政策 | 修订/撤稿、实体关联、NLP signal 血缘、转载去重、事件特征 | `information.summary` 默认不向 Agent 暴露原文和单事件信号 |
| 数据治理 | sealed Snapshot Set、schema fingerprint、内容哈希、质量传播 | Snapshot 失效会传播到 Evidence 与 Factor Version |
| 实验治理 | 原子预算、幂等、split 权限、缓存复用、不可变版本、审计报告 | promotion 必须经过 Rust hard gates 与 Pareto frontier |

## Rust Core + Python Research

```mermaid
flowchart TB
    subgraph PY["Python · Research Plane"]
        MODEL["Model Backend"]
        SKILL["Skill Registry"]
        ADAPTER["Structured Model Adapter"]
        ORCH["Research Orchestrator"]
        SDK["Python SDK / Scripts"]
        REPORT["Reports"]
    end

    subgraph BOUNDARY["Governed Boundary"]
        TOOLS["Agent Tool Gateway"]
        PYO3["PyO3 Task API"]
        CLI["fh CLI"]
    end

    subgraph RS["Rust · Trusted Execution Plane"]
        POLICY["Policy / Budget / Audit"]
        EXP["Experiment Service"]
        DATA["Snapshot / PIT Data"]
        ENGINE["Compiler / Batch / Replay / Simulation"]
        EVIDENCE["Evidence / Factor Version"]
    end

    MODEL --> ADAPTER
    SKILL --> ADAPTER
    ADAPTER --> ORCH
    ORCH --> TOOLS
    SDK --> PYO3
    REPORT --> SDK
    TOOLS --> POLICY
    PYO3 --> EXP
    CLI --> EXP
    POLICY --> EXP
    EXP --> DATA
    EXP --> ENGINE
    ENGINE --> EVIDENCE
```

这条边界是项目最重要的约束：Python 可以生成版本化规格和选择工具调用，但不能重新实现因子、回测、时间、预算或晋级语义。

## 快速开始

### 环境要求

- Rust `1.92.0`（仓库已提供 `rust-toolchain.toml`）
- Python `3.12+`
- [uv](https://docs.astral.sh/uv/)

### 1. 验证 Rust 核心

```bash
cargo test --workspace
cargo run -p fh-cli -- data schema-list
```

### 2. 构建 Python 研究层

```bash
cd python
uv sync --group dev
uv run maturin develop
```

### 3. 跑通第一条闭环

```bash
uv run python ../research/run_offline_agent.py \
  --workspace /tmp/factor-harness-agent
```

成功后，命令会打印 `run_id`、最终状态、轮数和报告路径。Workspace 中包含 SQLite 元数据、已验证 Parquet artifact、审计事实，以及 `research_report.md`、`attempt_index.json`、`pareto_frontier.json` 等报告。

> [!NOTE]
> 离线脚本使用 `executor_mode="conformance"` 和仓库内固定数据，只用于验证编译、执行、Evidence、Decision、晋级和报告链路。

## 三条可运行 Demo

在 `python/` 目录完成安装后运行：

| 场景 | 命令 | 覆盖链路 |
| --- | --- | --- |
| 基础 Agent 闭环 | `uv run python ../research/run_offline_agent.py --workspace /tmp/fh-agent` | compile → screen → selection → promotion → report |
| 多因子挖掘 | `uv run python ../research/run_offline_mining_agent.py --workspace /tmp/fh-mining` | optimize → halving → novelty → Ridge model → promotion |
| L1 高频研究 | `uv run python ../research/run_offline_hft_agent.py --workspace /tmp/fh-hft` | batch proxy → replay → simulation → selection → promotion |

详细说明见 [research/README.md](./research/README.md)。

## 接入自己的模型

仓库已经提供结构化模型 Adapter 和 Skill Registry。OpenAI-compatible Endpoint 可以直接连接；Claude 或其他厂商 SDK 可以通过 `CallableModelBackend` 包装：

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
skills = registry.snapshot(["price-momentum@1.0.0"])

backend = OpenAICompatibleBackend(
    base_url=os.environ["MODEL_BASE_URL"],
    model=os.environ["MODEL_NAME"],
    api_key_env="MODEL_API_KEY",
)
agent = StructuredModelAdapter(
    backend,
    tool_catalog=catalog,
    skills=skills,
    granted_capabilities=gateway.capabilities,
)
```

然后把 `agent` 传给 `ResearchOrchestrator`。Adapter 会给模型注入精确 Tool Schema 与 Skill Snapshot，只接受一个 `{tool, request}` JSON；Gateway 继续验证 capability、请求结构、Run、预算和 Evidence 引用，因此模型和 Skill 都不能通过 prompt 绕过 Rust 事实层。

内置 Skill 位于 [`skills/`](./skills/)，当前包含价格动量、基本面价值、新闻政策事件和日内微观结构。每个 `skill.json` 都有版本、内容哈希、工具白名单和所需 capability；同一 `name@version` 内容变化会被拒绝。建议参考 [基础离线闭环](./research/run_offline_agent.py) 复用 Run、Gateway、Policy 和停止条件配置。

真实开挖还需要四项输入：

1. 供应商数据 Adapter 与字段/交易日历映射；
2. 已物化、校验并 sealed 的 Data Snapshot Set；
3. 目标、Label、Split、Evaluation、Simulation 与 Promotion Policy；
4. 正常执行器或生产 Worker，而非 conformance executor。

## 新闻与政策接口

新闻和政策使用统一的 point-in-time 事件模型，明确区分 `published_at`、`received_at`、`available_at` 和政策 `effective_from/effective_to`。更正、撤稿、实体链接与 NLP signal 都绑定精确 revision。

Python 研究层提供四个任务级接口：

```python
from factor_harness import (
    information_store_hash,
    materialize_information_feature,
    query_information_events,
    summarize_information_events,
)

store_hash = information_store_hash(events, links, signals)

summary = summarize_information_events(
    events,
    links,
    signals,
    {
        "decision_time": "2026-08-15T01:30:00Z",
        "published_start": None,
        "published_end": None,
        "domains": ["news", "policy"],
        "categories": [],
        "source_ids": [],
        "instrument_ids": [600000],
        "entity_refs": [],
        "include_retracted": False,
        "limit": 100,
    },
)
```

`query_information_events` 用于小规模 PIT 诊断，`summarize_information_events` 返回适合 Agent 的聚合，`materialize_information_feature` 将事件 signal 聚合为股票 × 决策时点特征。生产数据应通过 sealed Arrow/Parquet Snapshot 进入 Worker，不应把全量新闻历史经由 Python JSON 传输。完整字段与政策 announced/effective 规则见 [新闻与政策事件](./docs/information-events.md)。

## 数据粒度怎么选

| 研究目标 | 建议最低粒度 | 关键要求 |
| --- | --- | --- |
| 基本面、估值、中长期多因子 | 日频 + PIT 财务修订 | 公告可用时间、财报修订和历史成分股 |
| 新闻/政策的日内反应 | 分钟级行情 + 可审计事件时间 | 供应商 receive/available 延迟，不能用网页当前时间代替 |
| 分钟级量价/流动性 | 1m bars，必要时补 Trade/Quote | 分钟边界、停牌、集合竞价和 session 语义 |
| 秒级/高频订单流 | Trade/Quote/L1 逐笔事件 | sequence、乱序/丢包、feed/decision latency 与成本 |
| L2 排队与撮合 | L2 snapshot/delta | 当前尚未实现，属于 Milestone 7 |

“秒级数据”不是所有因子的默认要求：中低频研究更依赖正确的 PIT 和修订历史；只有假设作用周期进入秒级，才应支付逐笔数据、回放和仿真的复杂度成本。

## 当前实现状态

| 范围 | 状态 |
| --- | --- |
| Milestone 0–4：契约、数据、因子引擎、实验服务、Agent Loop | ✅ 完成 |
| Milestone 5：多因子挖掘与组合模型 | ✅ 完成 |
| Milestone 6：Trade/Quote/L1 回放与 conservative simulation | ✅ 完成 |
| Milestone 6.1：新闻与政策事件 | ✅ 完成 |
| Milestone 6.2：结构化模型 Adapter 与 Skill Registry | ✅ 完成 |
| OpenAI-compatible / 本地 HTTP 模型 | ✅ 内置 Adapter |
| Claude 等厂商 SDK | ✅ 通过 `CallableModelBackend` 接入 |
| 真实市场供应商 Adapter、生产 Snapshot 与 Worker | ⏳ 待接入 |
| Milestone 7：L2 queue、市场规则与分布式执行 | 🧭 Roadmap |

当前质量门：Rust `103` tests、Python `43` tests、`12` 个 Arrow logical schema fingerprints、`17` 个 JSON Schema fingerprints；fmt、Clippy、Ruff 与 Python ABI3 构建均通过。测试数量会随实现变化，权威进度以 [实施状态](./docs/implementation-status.md) 和 CI 为准。

## 仓库结构

```text
factor-harness/
├── crates/                 # Rust workspace：事实、执行、治理与 PyO3 binding
├── python/                 # Python SDK、Agent 编排与测试
├── research/               # 可运行的离线研究闭环
├── skills/                 # 版本化、内容寻址的研究 Skill manifests
├── schemas/                # JSON Schema 与 Arrow fingerprint 清单
├── fixtures/               # 合约、日频、分钟、Trade/Quote golden data
├── docs/                   # PRD、架构、接口、格式、协议与路线图
├── .github/workflows/      # Rust / Python CI 质量门
├── Cargo.toml
└── CONTRIBUTING.md
```

Rust workspace 当前包含 `fh-data`、`fh-ir`、`fh-compiler`、`fh-batch`、`fh-replay`、`fh-sim`、`fh-labels`、`fh-eval`、`fh-experiment`、`fh-policy`、`fh-mining`、`fh-agent-api`、`fh-cli` 和 `fh-python` 等 crate。

## 文档导航

| 文档 | 内容 |
| --- | --- |
| [设计文档首页](./docs/README.md) | 推荐阅读顺序与权威边界 |
| [PRD](./docs/PRD.md) | 产品目标、范围、优先级与验收 |
| [系统架构](./docs/architecture.md) | Rust/Python 边界、组件和依赖方向 |
| [Agent 研究协议](./docs/agent-research-protocol.md) | 自动循环、权限、预算、切分和晋级 |
| [因子 IR](./docs/factor-ir.md) | FactorSpec、类型系统、算子与版本规则 |
| [接口规范](./docs/interfaces.md) | Rust trait、Python SDK、Agent Tool API |
| [数据格式](./docs/data-formats.md) | 市场事实、研究对象和存储布局 |
| [新闻与政策](./docs/information-events.md) | 事件时间、修订、实体、信号与聚合 |
| [开发路线](./docs/development-roadmap.md) | 里程碑、交付物和验收门 |
| [实施状态](./docs/implementation-status.md) | 已落地能力与下一步 |
| [完成度审计](./docs/completion-audit.md) | 需求到代码/测试证据矩阵 |

## 边界与 Roadmap

当前适合：单机离线研究、框架协议验证、因子 DSL/执行器开发、多因子挖掘实验，以及 L1 高频与新闻/政策的 fixture/preflight。

当前不包含：实盘下单、OMS、生产数据授权与存储、首个真实市场的完整规则 Adapter、L2 queue position、远程 scheduler/worker，以及 PostgreSQL/object-store 部署。模型 Endpoint、密钥和厂商 SDK 由部署方配置，仓库不内置任何凭据。

下一阶段聚焦：

- L2 snapshot/delta book rebuild、queue position 与 venue-specific correction；
- tick/fee/auction 等市场规则版本化；
- 首个真实数据供应商和市场验收集；
- 远程 Worker、PostgreSQL metadata 与对象存储 Adapter；
- 保持本地与远程执行的 Factor/Evidence 语义一致。

## 参与贡献

项目采用 contract-first 规则：修改 ID、时间、定点存储、canonical hash、schema metadata、FactorSpec、manifest 或错误 wire name 时，必须同步更新设计文档、schema、fixture 与兼容性测试。

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

cd python
uv run ruff check .
uv run pytest
```

提交前请阅读 [CONTRIBUTING.md](./CONTRIBUTING.md)。

---

<div align="center">

**Factor Harness is a research harness, not an alpha promise.**

</div>
