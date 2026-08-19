use std::{collections::BTreeMap, env, error::Error, sync::Arc, time::Instant};

#[allow(clippy::cast_precision_loss)]
fn rows_per_second(rows: usize, seconds: f64) -> f64 {
    rows as f64 / seconds
}

use arrow_array::{
    Date32Array, Int64Array, RecordBatch, TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use fh_batch::{BatchChunk, BatchEngine};
use fh_compiler::FactorCompiler;

const SPEC: &str = r#"{
  "schema_version":"1.0","name":"baseline_momentum_rank","namespace":"benchmark",
  "clock":{"kind":"bar","interval":"1m","phase":"end"},
  "universe_ref":"universe:benchmark@v1",
  "inputs":[{"alias":"bars","dataset_ref":"dataset:bars_1m@v1","fields":["close_units"]}],
  "expression":{"root":"rank","nodes":[
    {"id":"close","op":"input@1","args":{"source":"bars","field":"close_units"}},
    {"id":"ret","op":"return@1","inputs":["close"],"args":{"periods":20}},
    {"id":"rank","op":"rank_cs@1","inputs":["ret"]}
  ]},
  "availability":{"decision_delay":"0ns","late_data_policy":"reject"},
  "null_policy":"propagate",
  "output":{"name":"value","dtype":"float64","unit":"dimensionless","domain":"cross_section"}
}"#;

fn main() -> Result<(), Box<dyn Error>> {
    let rows = env::args()
        .nth(1)
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(1_000_000);
    let instruments = 1_000_usize.min(rows.max(1));
    let batch = synthetic_batch(rows, instruments)?;
    let plan = FactorCompiler::builtins()?.compile_json(SPEC)?;
    let chunks = [BatchChunk {
        inputs: BTreeMap::from([("bars".to_owned(), batch)]),
    }];
    let engine = BatchEngine;
    engine.execute(&plan, &chunks)?;
    let mut samples = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        let output = engine.execute(&plan, &chunks)?;
        let elapsed = started.elapsed();
        assert_eq!(output.batch.num_rows(), rows);
        samples.push(elapsed.as_secs_f64());
    }
    samples.sort_by(f64::total_cmp);
    let median_seconds = samples[samples.len() / 2];
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "profile": "release",
            "workload": "return_20_then_rank_cs",
            "rows": rows,
            "instruments": instruments,
            "iterations": samples.len(),
            "median_seconds": median_seconds,
            "median_rows_per_second": rows_per_second(rows, median_seconds),
            "note": "Local baseline only; compare on the same hardware and build profile."
        }))?
    );
    Ok(())
}

fn synthetic_batch(
    rows: usize,
    instruments: usize,
) -> Result<RecordBatch, arrow_schema::ArrowError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("instrument_id", DataType::UInt64, false),
        timestamp_field("event_time"),
        timestamp_field("available_at"),
        Field::new("trading_date", DataType::Date32, false),
        Field::new("close_units", DataType::Int64, false),
        Field::new("quality_flags", DataType::UInt32, false),
    ]));
    let instrument_id = (0..rows)
        .map(|row| u64::try_from(row % instruments).unwrap_or_default() + 1)
        .collect::<Vec<_>>();
    let event_time = (0..rows)
        .map(|row| i64::try_from(row / instruments).unwrap_or_default() * 60_000_000_000)
        .collect::<Vec<_>>();
    let available_at = event_time
        .iter()
        .map(|event| event + 1_000_000)
        .collect::<Vec<_>>();
    let close_units = (0..rows)
        .map(|row| {
            1_000_000_000_i64
                + i64::try_from(row % 10_000).unwrap_or_default() * 10_000
                + i64::try_from(row / instruments).unwrap_or_default()
        })
        .collect::<Vec<_>>();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(instrument_id)),
            Arc::new(TimestampNanosecondArray::from(event_time).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from(available_at).with_timezone("UTC")),
            Arc::new(Date32Array::from(vec![0; rows])),
            Arc::new(Int64Array::from(close_units)),
            Arc::new(UInt32Array::from(vec![0; rows])),
        ],
    )
}

fn timestamp_field(name: &str) -> Field {
    Field::new(
        name,
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        false,
    )
}
