# 新闻与政策事件

## 1. 范围与边界

新闻和政策不是模型可自由改写的文本上下文，而是一组有知识时间、版本、来源和内容身份的研究
事实。实现分为五个不可混淆的数据层：

```text
news_events / policy_events        原始发布、修订、撤稿
              ↓
event_entity_links                 实体/股票关联
              ↓
event_signals                      单事件 NLP/规则信号
              ↓
event_features                     股票 × 决策时点聚合特征
              ↓
FactorSpec → Experiment → Evidence 因子验证闭环
```

Rust 是这五层时间、身份、验证和聚合语义的唯一事实源。Python 只提供小规模诊断接口和研究编排；
生产数据通过 sealed Arrow/Parquet Snapshot Set 进入 Experiment。

## 2. 时间与修订

每个事件修订至少具有：

- `published_at`：来源声明的首次发布时间；同一事件的所有修订保持不变。
- `received_at`：该修订首次进入数据供应链的时间。
- `available_at`：解析完成、策略最早能读取的时间。
- `effective_from/effective_to`：政策生效区间；它不是知识时间，可以晚于发布时间。
- `revision_seq`：从 1 连续递增；第一版必须是 `published`，后续只能是 `corrected` 或
  `retracted`，撤稿后不能继续原事件 ID。

系统强制 `published_at <= received_at <= available_at`。任何查询先选择
`available_at <= decision_time` 的最新修订，再应用类别、来源、实体和撤稿过滤；不能因为查询
旧类别而回退到已被更正的版本。撤稿只影响撤稿可用时间之后的决策点。

## 3. 身份、去重与模型血缘

- `content_hash` 绑定精确原始内容；供应商 URL 或当前网页不是内容身份。
- `dedup_cluster_id` 表示转载/联合发布簇。聚合计划可要求每簇只保留最早可用的确定性代表。
- Entity Link 绑定精确 `(domain, event_id, revision_seq)`，保存 `instrument_id`、通用
  `entity_ref`、关系、百万分比置信度、linker resource ref/hash 和自身 `available_at`。
- Event Signal 同样绑定精确修订和 `input_content_hash`，保存 signal/extractor ref、extractor
  hash 与 `available_at`。输入 hash 不一致或信号早于原文可用都会被拒绝。
- 使用 LLM 抽取时，`extractor_hash` 必须覆盖供应商、模型版本、提示词/结构化输出契约、推理参数
  和预处理版本。模型响应不能覆盖原始新闻或政策事实。

## 4. 查询与特征接口

Rust `fh-data` 提供：

```rust
InformationEventStore::new(events, links, signals)
InformationEventStore::query(&EventQuery)
InformationEventStore::summarize(&EventQuery)
InformationEventStore::materialize(&EventFeaturePlan, &[EventDecisionPoint])
```

`query` 返回某个 decision time 可见的最新修订及当时可见的 Link/Signal；`summarize` 只返回
domain/category/source/status 计数和去重簇数量，适合作为 Agent 上下文；`materialize` 支持
`count`、`sum`、`mean`、`max_abs`、`exponential_decay`，并输出 `event_count`、
`source_max_available_at`、有效标志和 plan hash。

政策计划还必须固定 `policy_timing=announced|effective`：`announced` 研究市场获知政策后的反应；
`effective` 只在 `effective_from <= observation_time < effective_to` 时纳入。缺少生效时间的政策
不会进入 `effective` 视图，不能用发布时间猜测。

Python 提供同语义任务级 API：

```python
from factor_harness import (
    information_store_hash,
    materialize_information_feature,
    query_information_events,
    summarize_information_events,
)
```

`information_store_hash(events, links, signals)` 由 Rust 计算本地/conformance source 的 canonical
身份，用于配置 `InformationSummaryPlan.event_store_hash`；Python 不复制排序或 hash 规则。

这些 JSON 接口用于小规模 preflight、契约测试和研究脚本。生产执行不能把全量历史新闻序列化过
PyO3 JSON，而应扫描对应 sealed Snapshot，并由 Rust worker 物化 `dataset:event_features@v1`。

## 5. Agent 研究协议

Agent 可以：

- 从受控摘要观察某类事件的覆盖、延迟、修订率、去重率和实体关联质量。
- 提出结构化机制，例如“业绩预告负面情绪在高估值股票中衰减更慢”。
- 引用 policy-owned `EventFeaturePlan` 构造 FactorSpec，并与价格、成交、基本面交互。
- 基于 Rust Evidence 选择 reject、refine、selection 或 promotion。

Agent 不可以：

- 自行声明发布时间、实体、情绪值或政策影响为事实。
- 请求任意历史日期窗口、原始文件路径或 locked-test 文本。
- 在看到 selection/locked-test 结果后修改 extractor、去重、lookback 或 half-life。
- 把网页当前内容回填成历史版本，或忽略更正、撤稿和供应链延迟。

`EventFeaturePlan` 必须在 Experiment 前固化。数值窗口优化仍由确定性 optimizer 完成；LLM 负责
假设族与可证伪条件，不负责只上报最优参数。

## 6. 首批供应商接入顺序

1. 交易所公告、业绩预告、回购、增减持、停复牌等结构化事件。
2. 央行、财政、监管机构发布的政策原文及明确生效区间。
3. 可靠时间戳的财经新闻线源。
4. 通用网页、社交媒体和跨语言内容。

前两类更容易做稳定身份、修订和实体映射。没有首次接收时间的网页档案可用于日频探索，但不能
声明为低延迟事件验证；秒级事件策略需要供应商可审计的 receive/available latency。

## 7. 当前完成与接入缺口

已实现：五个 Arrow 数据契约、固定 fingerprint、Rust PIT store、新闻/政策统一查询、修订/撤稿、
late link、防信号内容错绑、转载去重、五种聚合和 Python API。

仍需随真实数据供应商完成：字段 adapter、原文存储/授权、Snapshot 物化、生产 worker 的批量事件
feature job、供应商质量码映射和真实延迟基线。这些缺口意味着接口可以立即用于 fixture/preflight，
但不能把当前测试结果解释为真实新闻 alpha。
