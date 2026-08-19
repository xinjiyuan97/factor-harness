# Factor Harness 设计与实现 Checklist

- Product / feature：Agent-driven Factor Harness
- Version：0.1
- Linked PRD：[PRD.md](./PRD.md)
- Document topology：multi_document_bundle
- Owner：待指定
- Last updated：2026-08-15

## 1. Working Agreement

- [x] 确认当前仓库无历史设计基线。
- [x] 确认 Rust Core + Python Research 的总体技术边界。
- [x] 确认使用 P0/P1/P2 优先级。
- [x] 确认 P0 为离线、单机、Agent 自动研究闭环。
- [ ] [pending] 确认首个目标市场：A 股、港股、美股或多市场。
- [ ] [pending] 确认首批可用数据：日线、分钟、逐笔成交、L1、L2。
- [ ] [pending] 确认许可证、是否开源以及外部贡献者兼容要求。

## 2. Domain: Agent Research

### Object: Research Run

- [x] 定义创建、运行、预算耗尽、取消、完成和失败状态。
- [x] 定义目标、授权数据域、实验预算和停止条件。
- [x] 定义恢复语义和幂等执行要求。
- [ ] [follow-up] 确定默认模型供应商和模型路由策略；核心协议保持供应商无关。

### Object: Hypothesis / Candidate

- [x] 定义假设必须包含机制、预期方向、预测周期和适用状态。
- [x] 定义 Candidate 从 draft 到 promoted/rejected/archived 的生命周期。
- [x] 定义失败候选不能被删除或从 Agent 记忆中隐藏。
- [ ] [pending] 确定人工审核是否是 locked-test 解锁的强制条件。

### Object: Evidence / Decision

- [x] 定义指标只能由执行器产生。
- [x] 定义 Agent 决策必须引用 evidence ID。
- [x] 定义实验、证据和决策为追加写审计记录。
- [ ] [follow-up] 决定研究报告中默认暴露的统计置信度格式。

## 3. Domain: Factor Definition And Execution

### Object: FactorSpec / Factor IR

- [x] 定义 FactorSpec 顶层字段和 canonical hash。
- [x] 定义强类型值域、时钟、可用时间、空值和 warm-up 语义。
- [x] 定义批处理和流式算子双实现协议。
- [x] 定义跨截面算子不能在单标的流中隐式执行。
- [x] P0 Operator Registry `1.1.0` 已冻结精确清单、执行域和数值容差；未实现 generic stream 的
  算子明确为 `unsupported`。

### Object: Experiment

- [x] 定义 pending/running/succeeded/failed/cancelled 状态。
- [x] 定义相同实验键的幂等和缓存语义。
- [x] 定义失败恢复、检查点和不可变结果。
- [ ] [follow-up] 在性能基准后确定默认分区大小和并发度。

### Object: Factor Version

- [x] 定义内容寻址和不可变版本。
- [x] 定义 supersede、deprecate、archive，不允许原地修改。
- [x] 定义 factor version 与 data snapshot、engine build 的血缘关系。

## 4. Domain: Data And Evaluation

### Object: Data Snapshot

- [x] 定义 draft、validating、sealed、invalid、archived 生命周期。
- [x] 定义 manifest、文件 hash、schema fingerprint 和质量报告。
- [x] 定义封存后不可修改。
- [ ] [pending] 为首个数据供应商补充字段映射和异常码映射。

### Object: News / Policy Event

- [x] 定义 published/received/available、连续修订、更正和撤稿语义。
- [x] 定义原文、实体关联、单事件信号和聚合特征的分层身份。
- [x] 实现 Rust/Python query、summary、materialize 和 snapshot-bound Agent summary 接口。
- [x] 覆盖 late link、signal content hash、转载去重和政策事件 PIT 测试。
- [ ] [pending] 选择首个公告/政策/新闻供应商并冻结字段、授权和 latency 基线。

### Object: Split Plan

- [x] 定义 exploration、selection、locked-test 的权限边界。
- [x] 定义 purge、embargo 和测试访问次数审计。
- [ ] [pending] 确定首个市场和频率对应的默认切分长度。

### Object: Simulation Policy

- [x] 定义费用、延迟、可交易性和价格基准必须版本化。
- [x] 定义高频完整晋级必须经过事件回放。
- [ ] [pending] 获取目标市场真实费率、撮合和队列规则。

## 5. Lifecycle / Interaction Review

- [x] 检查 Research Run → Candidate → Experiment → Evidence → Decision 主链路。
- [x] 检查取消、超时、失败、重试和恢复路径。
- [x] 检查 Data Snapshot 失效对缓存结果的影响。
- [x] 检查 Factor Version 晋级和废弃不会覆盖历史结果。
- [x] 检查 selection/locked-test 的授权与审计副作用。
- [ ] [follow-up] 决定被发现存在坏数据的 sealed snapshot 是标记 invalid 还是发布 replacement snapshot；设计默认采用两者并行。

## 6. Interaction Design Review

- [x] 定义 Python API 和 CLI 为主要入口。
- [x] 定义 run 的 pending/running/completed/failed/budget_exhausted 可见状态。
- [x] 定义错误返回 trace ID、可重试性和恢复建议。
- [x] 定义 Agent 可以安全退出、取消或从检查点恢复。
- [x] 定义任务结束输出候选、失败摘要、预算和审计链接。
- [x] CLI 已为 snapshot/snapshot-set 注册查询、Factor Version 查询/迁移和实验主链提供帮助文本。

## 7. Supporting Review Passes

### Acceptance And Review Completion

- [x] 每个 P0 需求均有可验证验收说明。
- [x] 开发路线包含阶段级发布门。
- [x] 文档中的假设、开放问题与阻塞项分离。

### Metrics And Observability

- [x] 定义 Agent 研究质量、执行可靠性和资源成本指标。
- [x] 定义 trace、结构化日志、任务指标和数据质量报告。
- [x] P0 已实现 trace-bearing SQLite Audit、ErrorEnvelope、CLI JSON stderr 与确定性 JSON/Markdown
  报告。
- [ ] [follow-up] 确定 OTLP/metrics backend；当前未声明已实现 OpenTelemetry exporter。

### Abuse / Misuse / Failure Modes

- [x] 定义重复试验、测试集挖掘、指标伪造、资源失控和任意代码执行的防护。
- [x] 定义幂等键、预算、沙箱和权限域。
- [ ] [pending] 确定自定义 Python 因子的容器隔离等级；P0 默认不允许自动晋级。

### Data Model And Key Fields

- [x] 定义市场数据、研究对象和实验产物的关键字段。
- [x] 定义 ID、时间、定点数和 schema 版本规则。
- [ ] [follow-up] 通过真实样本验证 Decimal/定点尺度和盘口序号规则。

### Notification / Audit / Traceability

- [x] 定义晋级、失败、预算耗尽和 locked-test 访问审计事件。
- [x] 区分通知与不可变审计日志。
- [ ] [follow-up] P1 决定 Slack/邮件/Webhook 通知适配器。

### Migration / Rollout / Compatibility

- [x] 定义 schema compatibility 和 FactorSpec 版本策略。
- [x] 定义 P0-P2 分阶段路线和回滚策略。
- [x] SQLite 首次 schema migration 已覆盖旧 budget 表向 candidates/wall 列升级的兼容测试。
- [x] `promotion-pareto@1` 已接入 Agent context/report 与 state-hash guarded atomic promotion；
  被支配、状态过期或试图绕过 Gateway 的候选不能晋级。
- [x] 报告已保留完整 worker Attempt、optimizer trial、失败 taxonomy 与 experiment cache/dedup 复用事实。

### Content / Messaging

- [x] 定义面向研究者的错误信息必须包含原因、影响和下一步。
- [x] 定义 Agent 报告必须区分事实、推断和建议。
- [x] 确认当前阶段不需要 React 原型或视觉资产。

## 8. Open Questions And Blockers

- [ ] [pending] 首个市场和数据集未确认；不阻塞框架开发，但阻塞交易规则和默认切分参数冻结。
- [ ] [pending] 是否要求 P1 即支持实盘在线因子计算；当前按不要求处理。
- [ ] [pending] locked-test 是否必须由人工审批解锁；当前按 P0 自动策略可解锁、P1 支持人工审批处理。
- [ ] [pending] 是否允许 Agent 提交自定义 Rust/WASM 算子；当前 P0 仅允许内置 DSL。

## 9. Post-PRD Follow-Up

- [x] PRD 已覆盖目标、范围、优先级、风险、验收和完整性检查。
- [x] 架构、接口、数据格式和开发路线采用交叉链接而非重复定义。
- [x] 未解决事项保留为 unchecked 状态。
- [ ] 实现开始时把 P0 条目转化为仓库 Issue 或 milestone。
