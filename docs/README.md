# Factor Harness 设计文档

本文档集定义一个由 Agent 驱动、Rust 承载核心执行、Python 承载研究体验的股票因子研究 Harness。它的目标不是让大模型直接操作原始数据或随意编写回测，而是让 Agent 在受约束、可审计、可复现的实验协议中自动提出、验证和迭代因子。

## 文档状态

- 文档类型：新系统设计包
- 版本：0.4.1
- 状态：Milestone 0–6.2 与单机 P0/P1 契约收口已实现；Milestone 7 属于 P2
- 最后更新：2026-08-15
- 输入来源：当前仓库上下文与需求讨论
- 基线：Rust/Python 单机确定性实现；当前进度见 [实施状态](./implementation-status.md)

## 阅读顺序

1. [PRD](./PRD.md)：目标、范围、优先级、验收和风险。
2. [系统架构](./architecture.md)：Rust/Python 边界、组件、部署和仓库结构。
3. [Agent 研究协议](./agent-research-protocol.md)：自动研究状态机、工具权限、预算和晋级规则。
4. [因子 IR](./factor-ir.md)：FactorSpec、类型系统、算子协议和版本规则。
5. [接口规范](./interfaces.md)：Rust trait、Python API、Agent Tool API 和错误模型。
6. [数据格式](./data-formats.md)：市场数据、研究对象、Arrow/Parquet 与目录布局。
7. [新闻与政策事件](./information-events.md)：事件时间、修订、实体、模型信号和聚合协议。
8. [开发路线](./development-roadmap.md)：阶段、依赖、交付物和验收门。
9. [ADR-0001](./adr/0001-rust-core-python-research.md)：为什么采用 Rust Core + Python Research。
10. [Checklist](./Checklist.md)：仍需确认或实现的事项。
11. [实施状态](./implementation-status.md)：当前已经落地的里程碑与下一步。
12. [完成度审计](./completion-audit.md)：R1–R17 的代码、测试与延期证据矩阵。

## 权威边界

| 主题 | 权威文档 |
| --- | --- |
| 产品范围、优先级、验收 | `PRD.md` |
| 组件边界、依赖方向、部署 | `architecture.md` |
| Agent 行为和数据访问政策 | `agent-research-protocol.md` |
| 因子表达式和算子语义 | `factor-ir.md` |
| 调用方式和错误协议 | `interfaces.md` |
| 字段、物理类型和存储布局 | `data-formats.md` |
| 新闻/政策时间、修订、实体与 NLP 血缘 | `information-events.md` |
| 阶段计划和发布门 | `development-roadmap.md` |

若文档之间出现冲突，以表中的权威文档为准；跨域冲突必须记录到 `Checklist.md`，不能由实现自行选择。

## 已采用的设计假设

- 市场中立：核心协议不绑定 A 股，但第一批示例和交易日历可优先覆盖 A 股。
- 离线研究优先：P0 不包含实盘下单、OMS 或交易所连接。
- 单机优先：P0 使用本地/对象存储 Parquet、SQLite 元数据和单机 Rust 执行器；接口为后续 PostgreSQL、对象存储和分布式执行保留边界。
- Rust 是事实执行层；Python 不重复实现核心因子和回测语义。
- Agent 不能访问任意时间区间、锁定测试集或未授权原始数据；只能通过 Harness 工具执行研究。
- 所有市场时间统一保存为 UTC 纳秒；交易日和交易阶段另外带交易所日历语义。
- 规范化价格和数量不使用浮点作为事实源；因子值和指标可以使用浮点。

## 核心术语

- **Research Run**：一次有目标、预算和停止条件的 Agent 自动研究任务。
- **Hypothesis**：可证伪的研究假设，包含机制、方向、预测周期和适用状态。
- **Candidate**：某个假设下待验证的因子候选。
- **FactorSpec**：候选因子的声明式定义。
- **Factor IR**：由 FactorSpec 编译得到的有类型算子图。
- **Experiment**：对一个不可变候选、数据快照和评估计划执行的一次确定性计算。
- **Evidence**：执行器产生的指标、图表数据和诊断结论；Agent 不能伪造。
- **Factor Version**：通过内容寻址得到的不可变因子版本。
- **Data Snapshot**：封存后的不可变输入数据清单。
- **Split Plan**：由 Harness 管理的 exploration、selection 和 locked-test 切分策略。
- **Skill Snapshot**：一组版本化、内容寻址的研究指导和模型侧工具白名单；不拥有执行权限。
