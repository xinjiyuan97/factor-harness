# FactorSpec 与 Factor IR 规范

## 1. 目标

Factor IR 是 Agent、Python Research 和 Rust Executor 之间的语义边界。它必须：

- 足够受限，能静态检查时间、类型、资源和未来函数。
- 同时表达日频/分钟截面因子和高频状态因子。
- 能为批处理与流式执行生成一致计划。
- 内容可 canonicalize、hash、缓存和审计。
- 与数据文件路径、供应商字段和具体执行引擎解耦。

Factor IR 不包含标签、交易策略和晋级指标；这些分别属于 LabelSpec、SimulationPolicy 和 EvaluationPlan。

## 2. FactorSpec v1

### 2.1 顶层结构

```yaml
schema_version: "1.0"
name: "decayed_order_flow_reversal"
namespace: "research.microstructure"
description: "Decayed OFI with reversal sign"
origin:
  kind: "agent"
  research_run_id: "0198f..."
hypothesis_ref: "0198e..."

clock:
  kind: "event"
  event_types: ["trade", "quote"]
  emit:
    kind: "interval"
    every: "1s"

universe_ref: "universe:liquid_stocks@v1"
inputs:
  - alias: "trade"
    dataset_ref: "dataset:trades@v1"
    fields: ["event_time", "available_at", "instrument_id", "price_units", "quantity_units", "aggressor_side"]
  - alias: "quote"
    dataset_ref: "dataset:quotes@v1"
    fields: ["event_time", "available_at", "instrument_id", "bid_price_units", "ask_price_units"]

parameters:
  window: {type: "duration", value: "5s"}
  half_life: {type: "duration", value: "2s"}

expression:
  root: "n6"
  nodes:
    - id: "n1"
      op: "input@1"
      args: {source: "trade", field: "quantity_units"}
    - id: "n2"
      op: "input@1"
      args: {source: "trade", field: "aggressor_side"}
    - id: "n3"
      op: "signed_volume@1"
      inputs: ["n1", "n2"]
    - id: "n4"
      op: "rolling_sum@1"
      inputs: ["n3"]
      args: {window: "$window"}
    - id: "n5"
      op: "ewm@1"
      inputs: ["n4"]
      args: {half_life: "$half_life"}
    - id: "n6"
      op: "negate@1"
      inputs: ["n5"]

availability:
  decision_delay: "20ms"
  late_data_policy: "reject"
null_policy: "propagate"
warmup:
  min_observations: 30
output:
  name: "value"
  dtype: "float64"
  unit: "dimensionless"
  domain: "per_instrument"
resource_limits:
  max_nodes: 64
  max_state_bytes_per_instrument: 4096
tags: ["order-flow", "reversal", "hf"]
```

### 2.2 必填与派生字段

必填：`schema_version`、`name`、`namespace`、`clock`、`inputs`、`expression`、`availability`、`output`。

派生且不能由 Agent 指定：

- `factor_spec_hash`
- `factor_version_id`
- `operator_registry_hash`
- `required_history`
- `inferred_warmup`
- `inferred_available_at`
- `batch_supported` / `stream_supported`
- `estimated_complexity`
- `family_fingerprint`

Compiler 必须拒绝 spec 中试图覆盖这些派生字段的请求。

## 3. 类型系统

每个 IR value 同时具有五个维度：

```text
ValueType = ScalarType × Shape × Domain × Clock × Unit
```

### ScalarType

- `bool`
- `int32` / `int64` / `uint64`
- `float32` / `float64`
- `fixed_i64(scale)`
- `timestamp_ns_utc`
- `duration_ns`
- `category(enum_id)`

### Shape

- `scalar`
- `series`
- `struct`
- `vector[N]`，P1 用于盘口层级。

### Domain

- `global`
- `per_instrument`
- `cross_section`
- `per_venue`
- `per_channel`

### Clock

- `bar(interval, phase)`：例如 `1d@close`、`1m@end`。
- `event(types)`：trade、quote、book delta。
- `sample(kind)`：time、event-count、volume、dollar、imbalance。
- `snapshot(trigger)`：session open/close 或显式触发。

### Unit

- `price`
- `quantity`
- `currency`
- `return`
- `rate`
- `duration`
- `count`
- `dimensionless`

算子签名必须约束单位。例如 `log(price_a / price_b)` 合法，直接 `log(price)` 默认非法；`price + return` 非法。

## 4. 时间与可用性语义

### event_time

输出代表的市场时点。Rolling operator 的输出 event_time 等于触发观测的 event_time，不等于窗口开始时间。

### available_at

输出可以被策略读取的最早时间。默认传播规则：

```text
node.available_at = max(input.available_at) + operator_processing_delay
factor.available_at = root.available_at + declared_decision_delay
```

`operator_processing_delay` 由 OperatorDescriptor 或 SimulationPolicy 提供，Agent 不能填负值；FactorSpec 的 `decision_delay` 只在根输出应用一次。

### lag 与 delay 的区别

- `lag(x, n)`：选择当前 clock 的前 n 个已完成观测，改变引用的数据。
- `delay(x, d)`：不改变值，只推迟 available_at。
- `lead`：只存在于 Label IR，Factor IR 中禁止。
- Bar 的 close 值只在 bar 完成和供应商延迟后可用。

### point-in-time join

`asof_join(left, right)` 必须满足 `right.available_at <= left.decision_time`。财务数据按 `available_at` 和 `revision_seq` 选择当时最新版本，不能按当前数据库最终值回填历史。

## 5. Operator Descriptor

每个内置算子注册以下元数据：

```rust
pub struct OperatorDescriptor {
    pub id: OperatorId,               // e.g. "rolling_mean@1"
    pub signature: TypeSignature,
    pub domains: DomainSupport,
    pub clocks: ClockSupport,
    pub deterministic: bool,
    pub null_behavior: NullBehavior,
    pub history: HistoryRequirement,
    pub state_bound: StateBound,
    pub batch_support: SupportLevel,
    pub stream_support: SupportLevel,
    pub numeric_tolerance: NumericTolerance,
    pub semantic_version: Version,
}
```

算子实现不能：

- 访问全局文件系统、网络、系统时钟或随机源。
- 读取未声明字段。
- 根据 split 或标签改变行为。
- 静默跳过异常值或改变 null policy。
- 产生未声明的非确定性。

需要随机性的研究算子必须接收 Harness 提供的显式 seed，并将 seed 计入 spec hash。

## 6. 执行接口

逻辑上，一个算子可以提供两个 kernel：

```rust
pub trait BatchKernel: Send + Sync {
    fn evaluate(
        &self,
        ctx: &BatchContext,
        inputs: &[ArrayRef],
    ) -> Result<ArrayRef, ExecError>;
}

pub trait StreamKernel: Send {
    type State: OperatorState;

    fn update(
        &mut self,
        ctx: &EventContext,
        state: &mut Self::State,
        inputs: &EventValues,
        out: &mut OutputBuffer,
    ) -> Result<(), ExecError>;
}
```

公开 crate 中可以用 type-erased state 解决 object safety；这里表达的是语义而非最终 Rust 语法。

### 一致性要求

- `exact`：整数、布尔、枚举、计数和某些窗口操作必须完全一致。
- `tolerant`：浮点算子声明 `atol`/`rtol`。
- `domain_specific`：只支持 batch 或 stream，Compiler 明确标注，不能假装等价。

## 7. 算子分类

### P0 基础

- 算术：add/sub/mul/div/safe_div/negate/abs/log/exp/pow。
- 比较与条件：gt/ge/lt/le/eq/where/clip。
- 缺失：is_null/coalesce/drop_invalid。
- 时序：lag/diff/return/rolling_sum/mean/std/min/max/corr/ewm/zscore_ts。
- 截面：rank_cs/zscore_cs/winsorize_cs/group_demean/neutralize_linear。
- 采样：resample_bar/last/first/vwap/count。
- 市场基础：mid/spread/log_return/turnover。

### P1 微观结构

- book_imbalance/microprice/weighted_mid。
- signed_volume/order_flow_imbalance/trade_intensity。
- cancel_ratio/depth_slope/price_impact。
- event/volume/dollar/imbalance windows。

### P2 扩展

- 有界 vector/L2 算子。
- 受签名 WASM operator。
- 模型推理 operator；模型 artifact hash 必须纳入 Factor Version。

## 8. 截面与流式边界

`cross_section` 算子要求同一 decision time 的 universe barrier。Batch Engine 可以按截面分组执行；Stream Engine 必须显式配置 barrier/watermark 和缺失标的规则。

Compiler 禁止在没有 barrier policy 时把 `per_instrument` event stream 直接送入 `rank_cs`。允许的解决方式：

1. 先按 interval snapshot，再做截面操作。
2. 使用声明的 watermark/timeout 形成近似截面，输出必须标记 `approximate=true`。

## 9. Null、异常和质量标志

FactorSpec 的 null policy 可选：

- `propagate`：任一必要输入 null 则输出 null。
- `skip_window`：窗口聚合跳过 null，但必须达到 `min_valid`。
- `fill_constant`：显式常量，常量计入 hash。
- `fill_forward`：需要最大年龄，不能无限前填。
- `reject`：遇到 null 使当前样本 invalid。

输出同时携带 `quality_flags`；value 非 null 不代表高质量。严重标志如 sequence gap、stale quote、outside session 可以由 Evaluation Plan 排除，但排除规则必须预先锁定。

## 10. Canonicalization 与版本

Canonicalization 步骤：

1. 解析并补齐语义默认值。
2. 绑定 operator major version 和 exact implementation version。
3. 参数转为规范单位，如 duration 全部转 ns。
4. map key 排序，数值使用规范表示。
5. 对交换律算子的输入按 child hash 排序；非交换律保持顺序。
6. 去除 description、显示名称等非语义字段。
7. 生成 canonical CBOR/JSON bytes。
8. 使用 BLAKE3 产生 `factor_spec_hash`。

`factor_version_id` 至少包含：spec hash、operator registry hash、compiler semantic version，以及外部模型 artifact hash。Engine build 不改变 Factor Version 身份，但必须进入 Experiment 血缘；若 build 导致超容差结果，必须视为兼容性失败。

`family_fingerprint` 对窗口数值等可配置维度归一化，用于发现细微参数变体，不作为执行缓存键。

## 11. Execution Plan

编译产物包含：

```yaml
plan_version: "1.0"
factor_spec_hash: "blake3:..."
plan_hash: "blake3:..."
operator_registry_hash: "blake3:..."
input_projections: {}
required_history: {}
barriers: []
stages: []
cacheable_nodes: []
estimated_resources: {}
batch_support: "native"
stream_support: "unsupported"
diagnostics: []
```

Execution Plan 是 artifact，不是用户编辑配置。任何手工编辑都会导致 hash 校验失败。

## 12. 示例：日频截面因子

```yaml
schema_version: "1.0"
name: "quality_adjusted_momentum"
namespace: "research.equity"
clock: {kind: "bar", interval: "1d", phase: "close"}
universe_ref: "universe:tradable@v1"
inputs:
  - {alias: "bars", dataset_ref: "dataset:bars_1d@v1", fields: ["close_units", "available_at"]}
  - {alias: "fund", dataset_ref: "dataset:fundamentals_pit@v1", fields: ["roe", "available_at", "revision_seq"]}
expression:
  root: "rank"
  nodes:
    - {id: "close", op: "input@1", args: {source: "bars", field: "close_units"}}
    - {id: "mom", op: "return@1", inputs: ["close"], args: {periods: 20}}
    - {id: "roe", op: "input@1", args: {source: "fund", field: "roe"}}
    - {id: "raw", op: "mul@1", inputs: ["mom", "roe"]}
    - {id: "rank", op: "rank_cs@1", inputs: ["raw"], args: {method: "average"}}
availability: {decision_delay: "0ns", late_data_policy: "reject"}
null_policy: "propagate"
output: {name: "value", dtype: "float64", unit: "dimensionless", domain: "cross_section"}
```

编译器自动确定 20 日历史需求，并确保 `roe.available_at` 在每日决策时点前可用；Agent 无需用 `shift(1)` 猜测。

## 13. IR 验收

- 相同语义、不同字段顺序的 spec 得到同一 hash。
- 改变窗口、null policy、decision delay 或 operator version 会改变 hash。
- Factor IR 无法引用 Label namespace 或未来 observation。
- Compiler 能给出最小历史、warm-up、状态上限和支持执行域。
- 只有同时声明 batch/stream native 的算子才进入双实现 golden conformance；当前通用
  Factor IR 算子全部明确为 stream unsupported。HFT event/time/volume/dollar window 的流式
  语义由 `fh-replay` 的 golden event、chunk/checkpoint restore 测试覆盖，不能冒充通用算子内核。
- cross-section、PIT join、session boundary 和 late data 均有明确测试。
