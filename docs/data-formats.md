# 数据格式规范

## 1. 设计原则

- 逻辑 schema 与物理文件分离；逻辑字段由版本化 schema registry 管理。
- 所有研究输入通过不可变 Data Snapshot manifest 引用，不通过“当前目录内容”引用。
- 市场事实使用精确类型；价格和数量不以 float 作为规范事实源。
- 每条可用于决策的数据都必须有 `event_time` 和 `available_at`，或能够由 schema 的确定性规则推导。
- 交易日和 session 由 venue calendar 解释；UTC timestamp 不替代交易所日历。
- 大表使用 Arrow schema + Parquet；控制对象使用 JSON/YAML；指标和索引可使用 Arrow/Parquet 或 JSON。
- 所有格式带 `schema_version` 和内容 hash。

## 2. 通用逻辑类型

| 逻辑类型 | Arrow/Parquet | 规则 |
| --- | --- | --- |
| `ObjectId` | `Utf8` | UUIDv7 标准字符串 |
| `ContentHash` | `Utf8` | `blake3:<lowercase hex>` |
| `InstrumentId` | `UInt64` | Instrument Master 分配，永久稳定 |
| `VenueId` | dictionary `Utf8` | 建议 ISO 10383 MIC，如 XSHG |
| `Timestamp` | `Timestamp(ns, UTC)` | i64 纳秒，必须 UTC |
| `TradingDate` | `Date32` | 按 venue calendar 的本地交易日 |
| `Duration` | `Duration(ns)` | 规范化纳秒 |
| `FixedI64(scale)` | `Int64` + field metadata | `logical = value / 10^scale` |
| `Decimal` | `Decimal128(38, scale)` | 金额或财务值，scale 由字段定义 |
| `Enum` | `Int8/Int16` + enum metadata | 未知值保留 `UNKNOWN=0` |
| `QualityFlags` | `UInt32` | 位标志，schema registry 定义 |

P0 股票价格建议使用 `FixedI64(scale=8)`，字段名以 `_units` 结尾；数量使用 `FixedI64(scale=0)` 或市场适配器声明的固定 scale。运行时可转为 tick integer，但转换规则和 tick table 必须来自 Instrument Master。

### 禁止值

- 规范市场数据禁止 NaN/Inf；缺失使用 Arrow null。
- Factor value 可以产生 NaN/Inf，但 writer 必须将其规范化为 null 并设置质量标志。
- 时间戳不能使用本地无时区字符串作为存储事实。
- `instrument_id=0`、`sequence=0` 是否允许由 schema 明确规定；默认保留为 unknown/not-sequenced，不表示有效标的或序号。

## 3. 通用事件字段

所有 tick/event 数据共享：

| 字段 | 类型 | 必填 | 含义/约束 |
| --- | --- | --- | --- |
| `event_time` | Timestamp | 是 | 交易所事件发生时间 |
| `receive_time` | Timestamp | 否 | 数据供应链首次接收时间；若缺失必须在 manifest 声明 |
| `available_at` | Timestamp | 是 | 研究策略最早可读取时间，且不早于已知 receive time |
| `trading_date` | Date32 | 是 | venue 日历下的交易日 |
| `venue` | VenueId | 是 | 交易场所 |
| `instrument_id` | UInt64 | 是 | 稳定标的 ID |
| `channel_id` | UInt32 | 否 | 行情通道 |
| `sequence` | UInt64 | 否 | 通道内序号；有序源必填 |
| `source_id` | dictionary Utf8 | 是 | 数据供应商/adapter 标识 |
| `source_record_id` | Utf8 | 否 | 供应商去重键 |
| `quality_flags` | UInt32 | 是 | 无异常为 0 |

事件排序不是简单按时间：adapter 必须在 DatasetDescriptor 声明 canonical ordering keys 和 tie-breaker。典型为 `(event_time, channel_id, sequence, source_record_id)`。

## 4. 市场数据 Schema

### 4.1 Instrument Master

表名：`instrument_master@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `instrument_id` | UInt64 | 是 | 永久 ID，主键 |
| `venue` | VenueId | 是 | 上市场所 |
| `symbol` | Utf8 | 是 | 当前有效区间内供应商无关代码 |
| `valid_from` | Timestamp | 是 | symbol/属性生效时间 |
| `valid_to` | Timestamp | 否 | 半开区间结束；null 表示仍有效 |
| `instrument_type` | Enum | 是 | equity/etf/index/future 等 |
| `currency` | Utf8 | 是 | ISO 4217 |
| `listing_date` | Date32 | 否 | 上市日 |
| `delisting_date` | Date32 | 否 | 退市日 |
| `price_scale` | UInt8 | 是 | `_units` 价格 scale |
| `quantity_scale` | UInt8 | 是 | `_units` 数量 scale |
| `lot_size_units` | Int64 | 是 | 最小交易单位 |
| `tick_table_ref` | Utf8 | 是 | 版本化最小价位表 |
| `available_at` | Timestamp | 是 | 该映射在研究中可知时间 |

同一 `(venue, symbol, t)` 只能映射到一个 instrument；代码变更新增有效区间，不复用 ID 表达不同证券。

### 4.2 Trading Calendar / Session

表名：`trading_sessions@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `venue` | VenueId | 是 | 场所 |
| `trading_date` | Date32 | 是 | 交易日 |
| `session_id` | UInt32 | 是 | 日内 session 唯一编号 |
| `phase` | Enum | 是 | auction/continuous/break/close 等 |
| `start_time` | Timestamp | 是 | UTC，左闭 |
| `end_time` | Timestamp | 是 | UTC，右开 |
| `orders_allowed` | Bool | 是 | 是否允许提交订单 |
| `trades_expected` | Bool | 是 | 是否预期成交 |
| `calendar_version` | Utf8 | 是 | 日历规则版本 |

### 4.3 Bar

表名：`bars@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| 通用 identity/time | 见下 | 是 | `instrument_id`、`venue`、`trading_date` |
| `bar_start` | Timestamp | 是 | 左闭 |
| `bar_end` | Timestamp | 是 | 右开边界 |
| `available_at` | Timestamp | 是 | bar 完成及供应延迟后的时间 |
| `interval_ns` | Int64 | 是 | 固定时间 bar；非时间 bar 可为 null |
| `bar_kind` | Enum | 是 | time/volume/dollar/imbalance |
| `open_units` | FixedI64 | 否 | 无成交时可 null |
| `high_units` | FixedI64 | 否 |  |
| `low_units` | FixedI64 | 否 |  |
| `close_units` | FixedI64 | 否 |  |
| `volume_units` | FixedI64 | 是 | 无成交为 0 |
| `turnover` | Decimal128 | 否 | 成交金额 |
| `trade_count` | UInt64 | 是 | 成交笔数 |
| `vwap_units` | FixedI64 | 否 | 由精确金额/数量计算 |
| `quality_flags` | UInt32 | 是 |  |

若包含复权字段，必须以单独 dataset/version 提供，并引用 Corporate Action snapshot；不能覆盖原始 OHLC。

### 4.4 Trade

表名：`trades@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| 通用事件字段 | 见第 3 节 | 是/按规则 |  |
| `trade_id` | Utf8 | 否 | venue/source 交易 ID |
| `price_units` | FixedI64 | 是 | 成交价 |
| `quantity_units` | FixedI64 | 是 | 严格大于 0 |
| `aggressor_side` | Enum | 否 | UNKNOWN/BUY/SELL |
| `trade_type` | Enum | 是 | regular/auction/cross/correction 等 |
| `is_cancelled` | Bool | 是 | 更正/撤销不能直接删除原记录 |

### 4.5 Quote L1

表名：`quotes@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| 通用事件字段 | 见第 3 节 | 是/按规则 |  |
| `bid_price_units` | FixedI64 | 否 | 无 bid 时 null |
| `bid_quantity_units` | FixedI64 | 否 | 与 bid 同时 null/非 null |
| `ask_price_units` | FixedI64 | 否 | 无 ask 时 null |
| `ask_quantity_units` | FixedI64 | 否 | 与 ask 同时 null/非 null |
| `quote_condition` | Enum | 是 | normal/halted/indicative 等 |

除特殊交易阶段外，正常 quote 应满足 `bid_price_units < ask_price_units`；违反时设置 crossed/locked flag，是否拒绝由质量政策决定。

### 4.6 L2 Book Delta

表名：`book_deltas@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| 通用事件字段 | 见第 3 节 | 是 | sequence 对可重建源必填 |
| `action` | Enum | 是 | ADD/MODIFY/DELETE/CLEAR/SNAPSHOT |
| `side` | Enum | 是 | BID/ASK |
| `level` | UInt16 | 否 | price-level feed 可用 |
| `price_units` | FixedI64 | 否 | CLEAR 可 null |
| `quantity_units` | FixedI64 | 否 | DELETE/CLEAR 按适配器规则 |
| `order_count` | UInt32 | 否 | 聚合盘口可用 |
| `order_id` | Utf8 | 否 | order-level feed 可用 |
| `priority_id` | UInt64 | 否 | 队列优先级可用 |

Snapshot 和 delta 必须声明重建协议。Sequence gap 后 book state 标记 invalid，直到下一个有效 snapshot；不允许静默沿用旧盘口。

### 4.7 Corporate Action

表名：`corporate_actions@1`

字段至少包括 `instrument_id`、`action_type`、`ex_date`、`record_date`、`pay_date`、`announced_at`、`available_at`、`cash_amount`、`ratio`、`currency`、`revision_seq`、`source_id`。所有调整因子必须能追溯到这些事件和具体 snapshot。

### 4.8 Point-in-time Fundamental

表名：`fundamentals_pit@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `instrument_id` | UInt64 | 是 |  |
| `field_id` | dictionary Utf8 | 是 | 版本化财务字段字典 |
| `period_start` | Date32 | 否 |  |
| `period_end` | Date32 | 是 | 报告期 |
| `fiscal_period` | Enum | 是 | Q1/H1/Q3/FY 等 |
| `announced_at` | Timestamp | 是 | 公司公告时间 |
| `available_at` | Timestamp | 是 | 数据源可用时间 |
| `revision_seq` | UInt32 | 是 | 同报告期/字段递增 |
| `value_decimal` | Decimal128 | 否 | 数值字段 |
| `value_text` | Utf8 | 否 | 枚举/文本字段，和 decimal 至多一个非 null |
| `currency` | Utf8 | 否 | 适用时必填 |
| `unit` | Utf8 | 是 | currency/shares/ratio 等 |
| `source_id` | dictionary Utf8 | 是 |  |
| `quality_flags` | UInt32 | 是 |  |

历史查询按 decision time 选择 `available_at <= decision_time` 且 revision_seq 最新的记录。

### 4.9 Universe Membership

表名：`universe_membership@1`

字段：`universe_id`、`instrument_id`、`effective_from`、`effective_to`、`available_at`、`membership_reason`、`weight`、`quality_flags`。Universe 必须 point-in-time，不能用今天的成分回填过去。

### 4.10 News Event

资源：`dataset:news_events@v1`；逻辑 schema：`fh.information.news-events@1.0.0`。

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `event_id` | Utf8 | 是 | Harness 内全局稳定事件 ID |
| `revision_seq` | UInt32 | 是 | 从 1 连续递增 |
| `source_id` / `source_record_id` | Utf8 | 是 | 供应商和供应商记录身份 |
| `event_time` | Timestamp | 是 | 原始 `published_at` |
| `receive_time` | Timestamp | 是 | 首次接收该修订的时间 |
| `available_at` | Timestamp | 是 | 解析完成、策略最早可读时间 |
| `status` | Enum | 是 | published/corrected/retracted |
| `category` | Utf8 | 是 | 版本化类别字典 |
| `language` | Utf8 | 是 | BCP-47 或供应商映射值 |
| `jurisdiction` | Utf8 | 否 | 涉及法域 |
| `headline` | Utf8 | 否 | 原始标题；正文由 content hash 管理 |
| `content_hash` | Utf8 | 是 | 精确原文内容 BLAKE3 身份 |
| `dedup_cluster_id` | Utf8 | 是 | 转载/联合发布去重簇 |
| `quality_flags` | UInt32 | 是 | 来源、时钟、解析质量 |

### 4.11 Policy Event

资源：`dataset:policy_events@v1`；逻辑 schema：`fh.information.policy-events@1.0.0`。公共字段与
News Event 相同，另含 `effective_from`、`effective_to`、`policy_type`、`jurisdiction`、
`authority` 和 `title`。政策生效时间是业务时间，不得替代 `available_at`：提前公布、未来生效的
政策在公布后可作为信息，但只有 FactorSpec 明确需要时才按生效区间过滤。

### 4.12 Event Entity Link

资源：`dataset:event_entity_links@v1`。

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `event_domain` | Enum | 是 | news/policy |
| `event_id` / `event_revision_seq` | Utf8/UInt32 | 是 | 精确原始事件修订 |
| `instrument_id` | UInt64 | 否 | 可直接物化股票特征时填写 |
| `entity_ref` | Utf8 | 是 | instrument/issuer/sector/macro 等稳定引用 |
| `relation` | Utf8 | 是 | subject/issuer/affected/mentioned 等 |
| `confidence_ppm` | UInt32 | 是 | 0–1,000,000，避免把置信度作为不稳定事实浮点 |
| `available_at` | Timestamp | 是 | 关联结果最早可用时间，不早于事件修订 |
| `linker_ref` / `linker_hash` | Utf8 | 是 | 实体模型和完整配置身份 |

### 4.13 Event Signal

资源：`dataset:event_signals@v1`。每行绑定精确事件修订，字段包括 `signal_ref`、`value_f64`、
`available_at`、`extractor_ref`、`extractor_hash`、`input_content_hash` 和 `quality_flags`。
`input_content_hash` 必须等于原始事件修订的 content hash；LLM/分类模型结果不得覆盖原文，模型、
提示词、预处理和结构化输出契约必须进入 extractor hash。

### 4.14 Materialized Event Feature

资源：`dataset:event_features@v1`。这是可以进入 Factor IR 的股票 × 决策时点数值视图：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `feature_ref` / `feature_plan_hash` | Utf8 | 是 | policy-owned 聚合语义及内容身份；包含 announced/effective timing |
| `instrument_id` | UInt64 | 是 | 与行情/标签对齐的永久标的 ID |
| `event_time` | Timestamp | 是 | 因子 observation time |
| `available_at` | Timestamp | 是 | 此特征最早可用于决策的时间 |
| `value_f64` | Float64 | 否 | count/sum/mean/max_abs/decay 输出 |
| `event_count` | UInt64 | 是 | 去重和过滤后样本数 |
| `source_max_available_at` | Timestamp | 否 | 事件、实体关联和信号的最大知识时间 |
| `is_valid` | Bool | 是 | 是否达到 minimum_events |
| `quality_flags` | UInt32 | 是 | 来源/聚合质量 |

修订、撤稿、去重和物化的权威语义见 [新闻与政策事件](./information-events.md)。

## 5. 因子与标签输出

### 5.1 Factor Values

表名：`factor_values@1`

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `factor_version_id` | Utf8 | 是 | content-addressed ID |
| `instrument_id` | UInt64 | 否 | global factor 可 null |
| `event_time` | Timestamp | 是 | 因子代表时点 |
| `available_at` | Timestamp | 是 | 可被策略读取时间 |
| `trading_date` | Date32 | 是 | 便于分区/截面 |
| `value_f64` | Float64 | 否 | P0 标量输出 |
| `is_valid` | Bool | 是 | null 与业务 invalid 分开 |
| `quality_flags` | UInt32 | 是 | 来源和计算质量 |
| `source_max_available_at` | Timestamp | 是 | 所有输入最大可用时间，便于泄漏审计 |

一个 dataset 通常只保存一个 factor version，因此 `factor_version_id` 也必须存在于 manifest，行级字段可在物理优化后省略，但逻辑 reader 必须恢复。

### 5.2 Labels

表名：`labels@1`

字段：`label_version_id`、`instrument_id`、`observation_time`、`horizon_end`、`value_f64`、`price_basis`、`is_censored`、`is_valid`、`quality_flags`。标签的 `available_at` 只用于构建研究样本，不代表 observation time 当时可读；Factor runtime 永远不能 scan labels dataset。

### 5.3 Evaluation Samples

对齐后的样本是受控临时 artifact：`candidate_id`、`instrument_id`、`observation_time`、`factor_value`、`label_value`、`fold_id`、`sample_weight`、`quality_flags`。默认不长期暴露给 Agent，避免反向推断 locked-test。

## 6. Research Metadata Schema

这些对象 P0 存 SQLite，同时序列化 JSON artifact；字段语义由 PRD 和接口规范控制。

### ResearchRun

```json
{
  "schema_version": "1.0",
  "id": "uuidv7",
  "objective_hash": "blake3:...",
  "policy_hash": "blake3:...",
  "snapshot_id": "uuidv7 Data Snapshot Set ID",
  "state": "running",
  "budget_total": {
    "experiments": 250,
    "candidates": 100,
    "scan_bytes": 200000000000,
    "cpu_seconds": 72000,
    "wall_seconds": 21600
  },
  "budget_reserved": {"experiments": 1, "scan_bytes": 1000000, "cpu_seconds": 5},
  "budget_consumed": {
    "experiments": 10,
    "candidates": 14,
    "scan_bytes": 9000000,
    "cpu_seconds": 50,
    "wall_seconds": 120
  },
  "authorized_scope": {},
  "created_at": "...Z",
  "updated_at": "...Z"
}
```

`candidates` 在 Candidate 注册事务中直接消费，不 reserve；`wall_seconds` 是从 Run
`created_at` 计算的实时时间，不由 worker 上报。SQLite 只持久化候选计数与总墙钟限额，读取
budget projection 时由 Rust 计算已用墙钟。

### FactorVersion

`request_promotion` 原子创建或复用由 compiled `plan_hash` 标识的不可变版本：

```json
{
  "id": "uuidv7 registry ID",
  "version_hash": "blake3:... compiled plan hash",
  "factor_spec_hash": "blake3:...",
  "plan_hash": "blake3:...",
  "state": "active",
  "healthy": true,
  "health_reason": null,
  "promotions": [{
    "run_id": "uuidv7",
    "candidate_id": "uuidv7",
    "decision_id": "uuidv7",
    "snapshot_id": "uuidv7 Data Snapshot Set ID",
    "evidence": [{
      "evidence_id": "uuidv7",
      "experiment_id": "uuidv7",
      "artifact_manifest_hash": "blake3:...",
      "split_plan_hash": "blake3:...",
      "evaluation_plan_hash": "blake3:...",
      "simulation_policy_hash": null,
      "engine_build_id": "engine-v1",
      "view": "selection"
    }],
    "created_at": "...Z"
  }],
  "created_at": "...Z",
  "updated_at": "...Z"
}
```

`active → deprecated → archived` 只改变 registry lifecycle projection；不会修改
`version_hash` 或历史 promotion lineage。成员 Data Snapshot 失效时，相关 Factor Version
变为 unhealthy，但历史版本和证据不删除。机器契约见
`schemas/factor-version.schema.json`。

### Experiment

关键字段：

```text
id, experiment_key, run_id, candidate_id, attempt_count,
snapshot_id, split_plan_id, evaluation_plan_id, simulation_policy_id,
engine_build_id, plan_hash, state, artifact_manifest_ref,
evidence_id, created_at, started_at, finished_at, trace_id
```

`experiment_key` 是 canonical experiment descriptor 的 BLAKE3 hash，用于事实去重；不包含 attempt ID、调度时间或 worker ID。

### Evidence

```json
{
  "schema_version": "1.0",
  "id": "uuidv7",
  "experiment_id": "uuidv7",
  "view": "exploration | selection | locked_test",
  "metrics": [
    {
      "metric_id": "rank_ic@1",
      "value": 0.031,
      "sample_count": 120000,
      "stderr": 0.004,
      "valid": true,
      "artifact_ref": "blake3:..."
    }
  ],
  "warnings": [],
  "producer": {"engine_build_id": "...", "trace_id": "..."},
  "created_at": "...Z"
}
```

### Decision / AuditEvent

Decision 引用 evidence IDs；AuditEvent 使用 append-only envelope：`event_id`、`sequence`、
`actor`、`action`、`object_type`、`object_id`、`reason`、`occurred_at`、`trace_id`。对象自身的
内容 hash/immutable lineage 保存在对应 Snapshot、Artifact、Evidence、Decision 或 Factor
Version 事实中，不在 AuditEvent 重复制造第二份状态源。

## 7. 研究计划配置

下列配置在 Research Run 创建时解析、canonicalize 并内容寻址。Agent 只引用 ID，不能在单次实验请求中内联修改。

### 7.1 LabelSpec

```yaml
schema_version: "1.0"
name: "executable_return_30s"
clock: {kind: "event"}
observation_price: {kind: "next_executable", side: "signal_dependent"}
horizon: {kind: "trading_time", duration: "30s"}
target_price: {kind: "next_executable", side: "exit"}
return_kind: "log"
session_crossing: "invalidate"
censor_policy: "mark_invalid"
minimum_quote_age: "0ns"
```

LabelSpec 不引用 FactorSpec，也不内联 SimulationPolicy。Experiment Planner 把它与同一 replay
clock、quote-age 规则和 policy-owned LabelDirection 配对；这样 next-executable label 与执行语义
一致，又不能为单一候选或 Agent 请求临时改写标签。

### 7.2 SplitPlan

```yaml
schema_version: "1.0"
name: "walk_forward_equity_v1"
calendar_ref: "calendar:XSHG_XSHE@2026.1"
segments:
  exploration:
    ranges:
      - {start: "2018-01-01", end: "2022-12-31"}
    visibility: "full_metrics"
  selection:
    ranges:
      - {start: "2023-01-01", end: "2024-12-31"}
    visibility: "policy_filtered"
    max_family_accesses: 5
  locked_test:
    ranges:
      - {start: "2025-01-01", end: "2025-12-31"}
    visibility: "release_summary"
    max_total_accesses: 1
walk_forward:
  enabled: true
  train_duration: "504trading_days"
  validation_duration: "63trading_days"
  step: "63trading_days"
purge: "5trading_days"
embargo: "5trading_days"
```

实际日期属于受限 policy 数据。Agent Context 可以只返回 segment 名称、访问余额和统计规模，不必暴露 locked-test 日期。

### 7.3 EvaluationPlan

```yaml
schema_version: "1.0"
name: "equity_cross_section_default"
label_spec_ref: "label:forward_return_5d@v1"
sample_policy:
  exclude_quality_flags: ["OUTSIDE_SESSION", "INVALID_PRICE"]
  minimum_coverage: 0.70
  minimum_samples: 10000
metrics:
  - {id: "rank_ic@1", group_by: ["trading_date"]}
  - {id: "quantile_return@1", args: {quantiles: 10}}
  - {id: "turnover@1"}
  - {id: "max_factor_correlation@1", args: {registry_ref: "active_factors"}}
robustness:
  slices: ["year", "industry", "liquidity_bucket", "volatility_regime"]
  parameter_perturbation: 0.20
hard_gates:
  - {metric: "coverage@1", op: ">=", value: 0.70}
  - {metric: "selection_sign_consistency@1", op: "==", value: true}
```

Metric ID 固定实现版本；新增事后指标可以形成补充 Evidence，但不能追溯改写既有 Promotion Decision。

### 7.4 ReplayPolicy

```yaml
schema_version: "1.0"
late_data_policy: "reorder_within_watermark"
watermark_ns: 1000000
duplicate_policy: "reject"
gap_policy: "flag_and_recover_on_quote"
outside_session_policy: "flag"
feed_latency_ns: 1000000
decision_latency_ns: 5000000
stale_quote_ns: 5000000000
reset_on_session: true
windows:
  last_100_events: {kind: "event_count", count: 100}
  last_5s: {kind: "time", duration_ns: 5000000000}
  last_10000_shares: {kind: "volume", quantity_units: 10000}
  last_1m_notional: {kind: "dollar", notional_units: 100000000}
```

`late_data_policy` 为 `reject | ignore | reorder_within_watermark`；只有最后一种必须提供正数
`watermark_ns`，其他策略必须为 null。Replay configuration identity 是 canonical
`{"policy": ReplayPolicy, "sessions": [ReplaySession...]}` 的 content hash；session 使用半开区间，
包含 venue、TradingDate、session ID、phase、start/end、orders/trades flags。Checkpoint restore 和
SimulationPolicy 都必须绑定这个 identity。

Replay 的总排序键为：

```text
(event_time, channel_id-or-MAX, sequence-or-MAX,
 source_record_id-or-empty, event_kind(quote-before-trade), event_hash)
```

最后的 event hash 消除到达顺序作为隐式 tie-breaker。L1 quote 是完整 top-of-book snapshot；
`flag_and_recover_on_quote` 可以在后续合法完整 quote 恢复 sequence validity。

### 7.5 SimulationPolicy

```yaml
schema_version: "1.0"
replay_configuration_hash: "blake3:..."
order_entry_latency_ns: 2000000
cancel_latency_ns: 2000000
minimum_resting_ns: 0
stale_quote_ns: 5000000000
fee_schedule:
  maker_numerator: 0
  taker_numerator: 1
  denominator: 10000
  minimum_fee_units: 0
fill_model: "touch_conservative"
max_participation_bps: 1000
allow_partial_fills: true
cancel_at_session_end: true
lot_size_units: 100
adverse_selection_horizon_ns: 1000000000
capital_base_notional_units: 1000000000000
```

费用是精确分数并以保守方向取整，负 numerator 表示 rebate。M6 的唯一 fill model 为
`touch_conservative`：taker 只消费可用 L1 quote snapshot；maker 只有在 minimum-resting 后由方向
明确且穿越 limit 的 trade print 触发。所有订单共享同一事件的盘口容量并受 participation cap
约束；不模拟 queue position。`replay_configuration_hash` 不一致时模拟在读取订单前即失败。

### 7.6 Policy-owned HFT plans

Agent 只引用 `resource_ref`，以下完整计划在可信 Gateway 构造时注册：

| 对象 | 固化字段 |
| --- | --- |
| `HftReplayPlan` | `resource_ref`、ReplayPolicy、sessions、normalized events、LabelSpec、LabelDirection、label coverage/correlation/quality gates、split plan hash、engine build ID、budget reserve |
| `HftSimulationPlan` | `resource_ref`、`replay_plan_ref`、SimulationPolicy、SignalOrderPolicy、fill/turnover/fee/slippage/adverse-selection/capacity gates、split plan hash、engine build ID、budget reserve |
| `SignalOrderPolicy` | `absolute_signal_threshold`、`quantity_units`、`maximum_orders`、`time_in_force(day|immediate_or_cancel)` |

计划本身 deny unknown fields 并内容寻址。订单方向由 Rust factor output 决定；
`signal_dependent`/`exit` label direction 由 Rust evaluation 层提供，Agent 不能传方向数组。

### 7.7 Replay runtime formats

`ReplayEmission` 每个 canonical event 最多产生一行：

| 字段 | 含义 |
| --- | --- |
| `replay_key`, `event_hash` | canonical total-order identity 与原事件 identity |
| `event_time`, `available_at` | 交易所事件时间与含 feed/decision latency 的最早决策时间 |
| `trading_date`, `venue`, `session_id`, `instrument_id` | session-aware identity |
| `quality_flags` | source 与 replay 派生质量标志的按位并集 |
| `state` | quote、last trade、累计 count/volume/notional/signed volume、sequence validity |
| `features` | mid、spread、microprice、book imbalance、OFI、signed trade volume |
| `windows` | 每个命名窗口的 completeness、count、volume、notional、signed volume、VWAP、return |

质量位覆盖 outside-session、invalid-price、sequence-gap、stale-quote、late-event、duplicate、
halted、auction 和 crossed/locked。`ReplayDiagnostic` 另存 code、event hash、instrument 和 detail，
不会用自然语言替代 quality flags。

`ReplayCheckpoint` 是自哈希 JSON，公开字段至少包括 `schema_version`、`configuration_hash`、
`max_event_time`、`last_emitted`、`pending`、`processed_events`、`ignored_events` 和
`checkpoint_hash`；其内部还持久化 instrument/window、channel sequence 与 dedup state。Reader
必须同时验证 Artifact Manifest 和 checkpoint self-hash，且只能在相同 configuration hash 下恢复。

### 7.8 High-frequency labels and simulation results

LabelSpec `1.1.0` 在原有 calendar/trading/event-count horizon 上增加：

```yaml
horizon: {kind: "volume", quantity_units: 10000}
```

Trading-time horizon 使用 replay-derived trading clock，排除 session 间断。相同 timestamp 的
多个 replay emission 按 replay key 收敛到最终状态后再生成唯一 `(instrument_id,
observation_time)` observation。`LabelValue` 字段为 `instrument_id`、`observation_time`、
`horizon_end`、nullable `value_f64`、`price_basis`、`is_censored`、`is_valid`、`quality_flags`；
故意没有策略可读的 `available_at`。

`SimulationResult`：

| 对象 | 关键字段 |
| --- | --- |
| `OrderResult` | client/instrument ID、status、requested/filled/remaining quantity、active/terminal time、rejection reason |
| `SimulatedFill` | order/instrument/side、trigger event hash/time、exact price/quantity/notional、maker/taker、fee、decision mid、slippage、adverse-selection return |
| `SimulationMetrics` | submitted/filled orders and quantity、gross notional、fees、fill ratio、turnover、fee rate、mean slippage bps、adverse-selection bps、capacity notional |
| `SimulationDiagnostic` | order rejection、partial fill、cancel/session-end cancel、IOC expiry、missing executable quote |

`SimulationResult` 顶层含 `schema_version`、`simulation_policy_hash`、
`replay_configuration_hash`、orders、fills、metrics、diagnostics。Market/limit 与 DAY/IOC 都使用同一
事件顺序；同 timestamp 的 market event 先于 cancel acknowledgement，避免乐观撤单。

### 7.9 PromotionPolicy

```yaml
schema_version: "1.0"
name: "default_factor_promotion"
policy_version: "promotion-pareto@1"
required_evidence_levels: ["exploration", "selection"]
hard_gates:
  - "no_temporal_leakage"
  - "deterministic"
  - "minimum_coverage"
pareto_dimensions:
  maximize: ["predictive_power", "stability", "novelty", "capacity"]
  minimize: ["turnover", "cost", "complexity"]
locked_test:
  required_for_release: true
  approval: "policy"
```

PromotionPolicy 只引用版本化 metric/gate 定义。`approval` 的 schema enum 为 `policy` 或 `human`，运行实例中只能选择一个。

当前 Rust policy 的非支配比较不生成总分，维度映射如下：predictive power 依次取
`rank_ic@1`、`ic@1`、`replay_prediction_correlation@1`；stability 取
`subperiod_stability@1`，缺失时使用 selection coverage；turnover、cost、capacity 和 novelty
分别来自版本化 batch/model/execution Evidence；complexity 为 execution-plan node 数或 model
coefficient 数。缺失维度在 scorecard 中保持 `null`；比较时 turnover/cost 按最差有限值处理，
capacity/novelty 按 0 处理。
`report.generate` 同时返回 `pareto_policy`、`pareto_candidates` 和 `pareto_frontier`，因此每个
非支配结论都可复核。

### 7.10 MiningPlan

```yaml
schema_version: "1.0"
strategy:
  kind: "successive_halving"
  seed: 42
  reduction_factor: 3
  min_resource: 20
  max_resource: 180
domains:
  window: {type: "int", values: [5, 10, 20, 60]}
  half_life: {type: "float", values: [2.0, 5.0, 10.0]}
max_trials: 12
```

参数域必须与 base FactorSpec 中同名 parameter 的类型一致。grid 使用稳定参数名/值顺序；random 与 successive halving 使用显式 seed。每个 `SearchTrial` 包含 `trial_id`、擦除参数值后的 `family_fingerprint`、完整参数、rung/resource 和生成的 FactorSpec。

### 7.11 ModelArtifact

```yaml
schema_version: "1.0"
method: {kind: "ridge", lambda: 0.1}
components: ["blake3:..."]
coefficients: [0.6]
intercept: 0.01
preprocessing:
  components: ["blake3:..."]
  means: [0.02]
  scales: [0.5]
  zscore: true
  clip_stddevs: 5.0
  missing: "mean"
source_artifact_hash: "blake3:..."
split_plan_hash: "blake3:..."
training_view: "selection"
training_data_hash: "blake3:..."
training_row_count: 10000
model_hash: "blake3:..."
```

`components` 按 content hash 排序，因此输入列顺序不影响组合结果。preprocessor 只能在 fold train 拟合并固化到 artifact；`training_view` 只允许 exploration/selection，不能表示 locked-test。ModelArtifact 自哈希，任何权重、预处理或血缘改写都会失效。

ModelArtifact 不是游离 JSON：Harness 为其创建 `ModelCandidate`，并持久化每个 component 的
factor/candidate/source Experiment/source Evidence/novelty Evidence/source manifest/output hash。
模型拟合 Experiment 的 manifest 至少包含两个 JSON role：`model_artifact` 与
`combination_evaluation`；后者记录 training correlation、turnover、cost bps、estimated cost 和
全部 source artifact facts。selection 执行器按这组持久组件重新执行并应用已验证模型，不接受
Python/Agent 上传 feature matrix 或 coefficient。

## 8. Data Snapshot Manifest

示例：

```json
{
  "schema_version": "1.0",
  "snapshot_id": "0198...",
  "dataset_ref": "dataset:trades@v1",
  "dataset_schema_fingerprint": "blake3:...",
  "state": "sealed",
  "created_at": "2026-08-14T10:00:00Z",
  "sealed_at": "2026-08-14T10:10:00Z",
  "calendar_ref": "calendar:XSHG_XSHE@2026.1",
  "instrument_master_snapshot_id": "0197...",
  "ordering": ["event_time", "channel_id", "sequence", "source_record_id"],
  "partitions": [
    {
      "uri": "data/trades/schema=1/venue=XSHG/trading_date=2026-08-13/part-0000.parquet",
      "content_hash": "blake3:...",
      "size_bytes": 123456789,
      "row_count": 1000000,
      "min_event_time": "2026-08-13T01:15:00Z",
      "max_event_time": "2026-08-13T07:00:00Z",
      "partition_values": {"venue": "XSHG", "trading_date": "2026-08-13"}
    }
  ],
  "quality_report_ref": "blake3:...",
  "manifest_hash": "blake3:..."
}
```

Manifest hash 计算时排除自身字段。URI 必须是 artifact/data root 下的规范相对 URI 或受支持对象存储 URI；Agent API 不直接返回它。

### 8.1 Data Snapshot Set Manifest

一个多输入 FactorSpec 可能同时依赖 bars、fundamentals、trades 和 quotes。Research Run 因此
绑定一个不可变 set，而不是让一个 `snapshot_id` 含糊地代表多个数据集：

```json
{
  "schema_version": "1.0",
  "snapshot_id": "0198... set ID",
  "members": [
    {
      "dataset_ref": "dataset:bars_1d@v1",
      "snapshot_id": "0197... member ID",
      "manifest_hash": "blake3:... member manifest hash"
    },
    {
      "dataset_ref": "dataset:fundamentals_pit@v1",
      "snapshot_id": "0197... member ID",
      "manifest_hash": "blake3:... member manifest hash"
    }
  ],
  "manifest_hash": "blake3:... set manifest hash"
}
```

成员按 `dataset_ref` 严格排序且 dataset/snapshot 均唯一。注册 set 时，Rust 要求每个成员已
注册、处于 sealed 状态，并逐项核对 dataset ref 与 manifest hash。Compiler 随后要求 set 覆盖
Execution Plan 的全部 input projection；Experiment artifact 的 `snapshot_manifest_hash` 必须
等于 set manifest hash。任一成员 invalid 会原子传播到包含它的 set、Evidence 和 Factor
Version。机器契约见 `schemas/data-snapshot-set-manifest.schema.json`。

## 9. Parquet 物理规范

- Compression：ZSTD，P0 默认 level 3，可配置但写入 manifest。
- Row group：目标未压缩 64–256 MiB；通过真实数据 benchmark 冻结。
- Dictionary：venue、source、enum 和低基数字符串启用。
- Statistics：开启 min/max/null count；敏感 locked-test metadata 对 Agent 隐藏。
- Sorting：每个 partition 按 DatasetDescriptor 的 ordering 排序。
- Partition：通常 `schema_major/venue/trading_date`；避免以 instrument 产生海量小分区。
- File size：目标 256 MiB–1 GiB，P0 fixtures 除外。
- Schema metadata：`fh.schema_id`、`fh.schema_version`、`fh.schema_fingerprint`、fixed scale、enum mapping。
- Writer：写临时文件，完成 footer/hash 校验后才进入 snapshot manifest。

## 10. 目录布局

P0 workspace：

```text
workspace/
├── metadata/
│   └── factor_harness.sqlite
├── data/
│   └── <dataset>/schema=<major>/venue=<mic>/trading_date=<date>/part-*.parquet
├── snapshots/
│   ├── datasets/<snapshot_id>/manifest.json
│   └── sets/<snapshot_set_id>/manifest.json
├── artifacts/
│   ├── factors/<factor_version_id>/<snapshot_id>/...
│   ├── labels/<label_version_id>/<snapshot_id>/...
│   ├── experiments/<experiment_id>/attempt=<n>/...
│   └── reports/<run_id>/...
├── checkpoints/
│   └── <job_id>/partition=<id>/...
├── audit/
│   └── audit-<date>.jsonl
└── staging/
    └── <attempt_id>/...
```

禁止把 workspace root、用户 HOME 或任意绝对路径作为 API 可删除目标。GC 只删除 manifest 不可达且超过 retention 的 staging/checkpoint；事实 artifact 默认只 archive，不硬删除。

## 11. Artifact Manifest

所有完整实验结果通过 manifest 发布：

```json
{
  "schema_version": "1.0",
  "artifact_type": "experiment_result",
  "experiment_id": "0198...",
  "attempt_id": "0198...",
  "inputs": {
    "snapshot_manifest_hash": "blake3:...",
    "plan_hash": "blake3:...",
    "split_plan_hash": "blake3:...",
    "evaluation_plan_hash": "blake3:...",
    "simulation_policy_hash": "blake3:...",
    "engine_build_id": "..."
  },
  "outputs": [
    {"role": "factor_values", "content_hash": "blake3:...", "uri": "...", "row_count": 1000}
  ],
  "complete": true,
  "manifest_hash": "blake3:..."
}
```

Experiment Service 只有在所有 output hash 验证、manifest 原子提交、审计成功后才能将状态改为 succeeded。

M6 HFT 产物沿用同一 manifest 协议，不创建旁路目录或第二套可信状态：

| Experiment | 必需 output roles |
| --- | --- |
| Replay | `factor_values`、`replay_emissions`、`replay_diagnostics`、`replay_checkpoint`、`high_frequency_labels`、`replay_lineage`、`replay_summary` |
| Simulation | `simulation_result`、`simulation_lineage`、`simulation_summary` |

`replay_lineage` 绑定 source batch Evidence/manifest 与 replay plan hash；`simulation_lineage` 绑定
source replay Evidence/manifest、factor-values hash、replay configuration hash 和 simulation plan
hash。按 role reader 先从 SQLite succeeded attempt 解析 manifest，再验证 manifest self-hash、
output hash/size/schema，绝不扫描目录或接受调用方提供的文件路径。

## 12. Schema 兼容与迁移

- `major`：字段删除、改义、类型不兼容或时间语义改变；reader 必须显式支持。
- `minor`：增加 optional 字段、质量 flag 或 enum value；旧 reader 可按 unknown/null 处理。
- `patch`：文档或约束澄清，不改变 bytes 解释。

每个 reader 提供 `can_read(schema_version, fingerprint)`。升级前以 golden fixtures 验证旧数据读取、旧 FactorSpec 编译和旧 artifact 重放。历史 snapshot 不原地重写；需要修复时创建 replacement snapshot 并记录 `supersedes`。

## 13. 数据质量规则

质量报告至少覆盖：

- schema/type/null/范围。
- 重复 source record、sequence gap 和乱序。
- event/receive/available 时间顺序。
- session 外事件、停牌和异常交易阶段。
- quote crossed/locked、负数量、非法 tick。
- bar OHLC 关系和聚合一致性。
- universe/instrument mapping 的时间重叠或空洞。
- fundamental revision 和公告时间一致性。

严重度：`info`、`warning`、`error`、`fatal`。Sealed 条件由 dataset policy 决定；`fatal` 默认阻止 seal。

## 14. 数据格式验收

- 所有市场事件可以在不读取供应商私有字段的情况下按规范重放。
- 价格/数量 round-trip 不损失精度。
- point-in-time 查询不会返回 `available_at > decision_time` 的记录。
- Snapshot 和 artifact 的任一 byte 变化都会被 hash 校验发现。
- Reader 能拒绝未知 major，接受兼容 minor。
- L2 sequence gap 会使 book invalid，直到合法恢复点。
- invalid/replacement snapshot 的血缘影响可以完整查询。
