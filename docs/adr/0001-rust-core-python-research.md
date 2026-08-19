# ADR-0001：Rust Core + Python Research

- Status：Accepted for v0.1 design
- Date：2026-08-14
- Decision owners：待指定

## Context

系统既需要高频事件回放、状态算子、精确时间和可控资源，也需要研究者熟悉的 Python、Notebook、Agent SDK 和分析生态。如果全部使用 Python，高频和确定性治理会逐渐依赖多套加速实现；如果全部使用 Rust，Agent 集成和研究迭代成本过高。

## Decision

采用 Rust Core + Python Research：

- Rust 实现全部事实语义和执行：数据、时间、Factor IR、算子、标签、评估、模拟、实验、预算、权限和审计。
- Python 实现便利构造器、Agent orchestrator、模型供应商 adapter、Notebook/脚本、报告和可视化。
- PyO3/maturin 提供本地 binding，Arrow C Data Interface 传递大数据。
- Python expression builder 只生成 FactorSpec，不执行另一套因子数学。
- 未来远程模式复用相同 Rust application service；Python API 不依赖本地文件或 SQLite 细节。

## Why

- Rust 适合对事件顺序、内存、并发、状态恢复和性能进行强约束。
- Python 保留 Agent/数据科学生态和较低研究门槛。
- FactorSpec 与 Arrow 形成稳定中间层，可避免语言绑定影响研究资产。
- 一套事实执行路径更容易验证无未来函数、确定性和批流一致性。

## Alternatives Considered

### Python-only

优点是起步快，缺点是全市场逐笔/L2 时容易形成 Python、Numba、C++/Rust plugin 多套语义；资源隔离和可恢复状态也更难统一。未选择作为核心架构。

### Rust-only

性能和一致性强，但研究脚本、Agent SDK、Notebook 和模型生态接入成本较高。未选择作为用户研究层。

### Python orchestration + SQL/DataFrame as canonical IR

适合批量低频，但难以完整表达 event state、available-at、checkpoint、queue 和批流一致性。SQL/DataFrame 可作为 adapter 或内部优化，不作为公共 Factor IR。

### Separate low-frequency and HFT frameworks

短期简单，但会造成时间语义、版本、数据切分和研究审计分裂。未选择；允许执行引擎不同，但共享协议和治理。

## Consequences

正面：

- 高性能路径和治理逻辑集中。
- 研究体验保留 Python 生态。
- 批量和流式能通过同一 OperatorDescriptor 做一致性测试。
- 本地到远程部署不要求修改研究资产。

代价：

- 需要维护 Rust/Python binding、wheel 构建和跨平台 CI。
- API 边界设计要避免细粒度 FFI。
- 团队需要同时具备 Rust 与 Python 能力。
- 自定义 Python 计算不能默认等同于可信核心算子。

## Boundary Rules

- 任何会改变指标数值、可用时间、实验状态或权限的逻辑必须在 Rust。
- Python 只能通过公开 API 获取/提交对象，不直接写 metadata store。
- 大数据按 batch/stream 交换，不逐行跨 FFI。
- Python research scripts 是客户端资产，不作为历史实验事实的唯一来源。
- 若未来需要第三种语言，必须通过 FactorSpec、Arrow 或 Worker Protocol 接入，不复制核心语义。

## Revisit Triggers

出现以下情况时复审，不代表自动推翻：

- PyO3/Arrow FFI 成为经过 profiling 证实的主要瓶颈。
- 目标部署禁止 native Python extension。
- 在线执行需要独立无 Python runtime 的服务形态。
- Rust Arrow/Parquet 生态无法满足所需格式兼容。
- 自定义研究算子需求证明 P0 DSL 长期过窄。

## Verification

- Python 与 CLI 对同一 spec 返回相同 hash/plan/result。
- 性能测试证明无逐行 FFI。
- Python 无法绕过 policy 直接写 succeeded Evidence。
- Rust service 可以在没有 Python runtime 的测试中完成完整确定性实验。
