# Batch Engine 初始性能基线

- Date：2026-08-14
- Purpose：Milestone 2 correctness-first baseline；不是生产吞吐承诺
- Build：`cargo run --release -p fh-batch --example baseline -- 1000000`
- Rust：1.92.0
- Host：Apple M4，16 GiB，Darwin arm64

## Workload

- 1,000,000 Arrow rows / 1,000 instruments。
- `return@1(periods=20) → rank_cs@1`。
- 包含 plan hash 校验、input normalization、per-instrument rolling、cross-section grouping、
  `factor_values@1` output construction。
- 1 次 warm-up，5 次计时，报告 median。

## Result

```json
{
  "rows": 1000000,
  "instruments": 1000,
  "iterations": 5,
  "median_seconds": 0.066033333,
  "median_rows_per_second": 15143866.810418308
}
```

## Interpretation

当前实现为单进程 correctness baseline，并会先拼接输入 chunks，以保证 rolling 和截面 barrier
不受分块方式影响。该数字只应与相同硬件、release profile 和 workload 比较。尚未冻结 peak
memory、Parquet scan bandwidth 和多输入 PIT join 成本；这些在 execution service 流式化后单独记录。
