# Factor Harness 完成度审计

- 审计日期：2026-08-15
- 审计范围：单机、离线、内置 DSL、模型/Skill 接入、日频/分钟、L1 高频与新闻/政策事件接口的 P0/P1
- 权威需求：[PRD](./PRD.md)
- 实施明细：[implementation-status.md](./implementation-status.md)

## 结论

R1–R13、R16 与 R17 的单机 P0/P1 契约已经落地；R14（受限自定义算子）和 R15（分布式/在线扩展）按 PRD
属于 P2，不作为当前完成条件。L2 book/queue、真实市场费用/撮合参数和远程 worker 同属 M7/P2，
当前 L1 报告不会把 conservative touch/basic-fill 宣称为 L2 queue-valid。

“完成”表示框架协议、事实层、自动研究闭环和 checked-in deterministic conformance gate 完成，
不表示任何示例因子具有真实市场 alpha。首个目标市场、供应商字段映射、真实费率和生产性能基线
仍需在接入数据后单独冻结。

## R1–R17 证据矩阵

| 需求 | 状态 | 主要实现证据 | 主要验收证据 |
| --- | --- | --- | --- |
| R1 自动研究闭环 | 完成 | `fh-agent-api`、Python `ResearchOrchestrator`、三条 `research/run_offline_*` flow | context → compile/optimize → Experiment → Evidence → Decision → promotion/finish；预算和无改进终止 |
| R2 Rust 事实执行层 | 完成 | `fh-data`、`fh-ir`、`fh-compiler`、`fh-batch`、`fh-labels`、`fh-eval`、`fh-experiment`、`fh-replay`、`fh-sim` | Python 只调用 PyO3 任务级 API；状态、指标、hash、budget 和 promotion 不在 Python 重算 |
| R3 Python 研究体验 | 完成 | `python/factor_harness` 的 builder、client、Agent gateway/orchestrator、reporting | Python tests 与三条可运行脚本覆盖创建 Run、查询、研究循环、报告和版本生命周期 |
| R4 typed Factor IR | 完成 | `fh-ir` / `fh-operators` / `fh-compiler` | 未知字段、future op、类型/单位/domain/clock、DAG、history、资源和 unsupported execution domain 负向测试 |
| R5 PIT / 无未来函数 | 完成 | Data Catalog、as-of/PIT scan、Label runtime 隔离、Evaluator、Replay available-at | 财务修订、bar close、horizon purge/embargo、cross-section barrier、delay 与 metamorphic tests |
| R6 不可变血缘 | 完成 | sealed Data Snapshot + Snapshot Set、self-hashing Artifact/Evidence、immutable Factor Version | manifest byte/schema/hash 重验；Snapshot invalidation 传播到 set、Evidence 与 Factor Version |
| R7 split 治理 | 完成 | Rust capability token、Policy Engine、Split Access ledger | selection/locked-test family + total ceiling、未授权不可重试错误、所有授权/拒绝进入审计 |
| R8 多维预算/去重 | 完成 | SQLite `IMMEDIATE` transaction、RunBudget、experiment key、idempotency ledger | candidate/experiment/scan/CPU/wall hard limit、并发不超发、旧库迁移、幂等与语义缓存复用留痕 |
| R9 失败记忆/审计 | 完成 | SQLite Research Memory、failure taxonomy、Run-scoped AuditEvent、完整 report facts | 报告保留 Candidate、Experiment、worker Attempt、mining trial、失败类别和 cache/dedup reuse，不允许选择性省略 |
| R10 多目标晋级 | 完成 | `promotion-pareto@1`、`fh_policy::pareto_frontier`、Gateway + transactional promotion authorization | healthy passing selection 才 eligible；七个维度独立比较；低层 API 不能绕过；被支配或并发状态已变化的候选不能提交 Decision/Factor Version |
| R11 多因子研究 | 完成 | `fh-mining`、novelty/cluster/residual、ModelArtifact、walk-forward | training-only preprocessing、授权 split、purge/embargo、组合 turnover/cost Evidence 与 immutable component lineage |
| R12 HFT 漏斗 | 完成（L1） | `fh-replay`、`fh-labels` event horizons、`fh-sim`、HFT Gateway tools | batch proxy → replay → simulation → selection；缺任一 replay/simulation Evidence 都不能 promotion；明确 L1 validation level |
| R13 batch/stream 一致性 | 完成 | Operator Registry `1.1.0`、Compiler support 聚合、`fh-replay` event-time kernels | 通用 Factor IR 真实声明 batch native / stream unsupported；Replay continuous/chunk/checkpoint restore conformance |
| R14 自定义算子 | P2 延期 | M7 的 signed/capability-limited WASM 设计边界 | 当前 Agent 只能提交内置 DSL，不能以 Python/Rust 任意代码自动晋级 |
| R15 分布式/在线 | P2 延期 | 稳定 FactorSpec、Snapshot/Artifact/Experiment 协议已预留 transport 边界 | PostgreSQL、对象存储、remote lease、online serving 与本地/远程 conformance 属 M7 |
| R16 新闻/政策事件 | 完成（框架） | `fh-data::InformationEventStore`、5 个 Arrow schema、Python information API、Gateway `information.summary` | correction/retraction、late link、signal content hash、dedup、policy domain、snapshot-bound/raw-text-free Agent tool；真实 provider 接入另行验收 |
| R17 模型/Skill 接入 | 完成（框架） | `StructuredModelAdapter`、Callable/OpenAI-compatible Backend、`SkillRegistry`、4 个内置 Skills | 严格 action JSON、Tool Contract、Skill hash/version/tool/capability、注入拒绝、不可用暂停与 Orchestrator integration tests |

## 关键不可绕过边界

- Run 只能绑定已注册、sealed、自哈希且成员可重验的 Data Snapshot Set。
- Agent 工具请求 `deny_unknown_fields`，不接受 path、SQL、自定义日期、raw series/features、inline
  split/policy 或调用方上传的指标。
- Skill 是内容寻址的模型指导和模型侧 allowlist，不执行代码、不授予 capability；模型 action 最终
  必须通过 Rust Tool Gateway，prompt 或同名 Skill 不能覆盖 policy。
- 新闻/政策 Agent 摘要只接受 policy-owned plan ref；plan 同时绑定 Run Snapshot Set 与 canonical
  event store hash，不返回正文、headline 或单事件 NLP signal。
- Evidence 只由 Rust executor commit；Decision 只能引用同 Run/Candidate 的 healthy succeeded
  Evidence。
- promotion 先验证 selection/model/HFT 硬门槛，再重算当前 Pareto frontier，最后在同一事务创建或
  复用不可变 Factor Version；计算前后和 transaction 内三次 promotion-state hash 关闭并发窗口。
- Candidate/wall 预算直接消费，Experiment/scan/CPU reserve → consume/release；并发和重试不能
  超发或双提交。
- generic stream 没有实现时明确 `unsupported`；L1 模拟不会冒充 L2 queue 模型。

## 当前非阻塞项

- 首个目标市场和数据供应商、真实交易日历/费率/tick/涨跌停/auction 参数。
- 首个公告/政策/新闻供应商的正文授权、字段/修订/质量码映射和 receive/available latency 基线。
- 真实供应商样本上的 replay 与 batch 性能基线。
- OTLP/metrics backend、Webhook/Slack/邮件通知适配器；当前完成的是 trace-bearing SQLite Audit、
  ErrorEnvelope、CLI JSON stderr 和确定性 JSON/Markdown 报告。
- 人工审批是否是 locked-test/release 的强制条件；当前由版本化 policy 自动授权。
- R14/R15 与 L2 queue 的 M7 实现。

## 发布复核门

2026-08-15 最终 clean verification：

| Gate | 结果 |
| --- | --- |
| Rust format | PASS |
| Rust workspace tests | PASS（103 tests） |
| Rust Clippy `-D warnings` | PASS |
| Arrow Schema fingerprints | PASS（12 logical schemas） |
| JSON Schema fingerprints | PASS（17 schemas） |
| Python 3.14 / ABI3 build | PASS |
| Ruff | PASS |
| Pytest | PASS（43 tests） |
| Model / Skill integration | PASS（strict JSON、Skill conflict/hash/select、tool/capability/path guards、pause） |
| News/policy interface | PASS（PIT revision/retraction/link/signal/dedup/materialize + Agent summary） |
| 普通 Agent golden flow | PASS（6 rounds，completed，1 Factor Version） |
| Multi-factor golden flow | PASS（8 rounds，completed，1 Factor Version） |
| HFT L1 golden flow | PASS（7 rounds，4/4 Experiment，10/9 replay samples，3/3 fills，1 Factor Version） |

```text
cargo fmt --all --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run -q -p fh-schema --example fingerprint -- schemas/*.schema.json

cd python
uv run maturin develop
uv run ruff check . ../research
uv run pytest
uv run python ../research/run_offline_agent.py --workspace <fresh-dir>
uv run python ../research/run_offline_mining_agent.py --workspace <fresh-dir>
uv run python ../research/run_offline_hft_agent.py --workspace <fresh-dir>
```

发布复核必须使用新 workspace；旧 workspace 的幂等事实不能替代一次完整 clean flow。
